package relay

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type fakeRelayIDP struct {
	id           string
	redirectBase string

	mu    sync.Mutex
	users map[string]VerifiedIdentity
}

func (p *fakeRelayIDP) ID() string          { return p.id }
func (p *fakeRelayIDP) DisplayName() string { return "Mock IDP" }
func (p *fakeRelayIDP) Type() string        { return "oidc" }

func (p *fakeRelayIDP) AuthCodeURL(_ context.Context, state, _ string, _ string, redirectURI string) (string, error) {
	u, err := url.Parse(p.redirectBase)
	if err != nil {
		return "", err
	}
	q := u.Query()
	q.Set("state", state)
	q.Set("redirect_uri", redirectURI)
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func (p *fakeRelayIDP) ExchangeAndVerify(_ context.Context, code, _, _, _ string) (VerifiedIdentity, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if id, ok := p.users[code]; ok {
		return id, nil
	}
	return VerifiedIdentity{}, fmt.Errorf("unknown mock idp code %q", code)
}

type syncAuditBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncAuditBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncAuditBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type relayTestHarness struct {
	t          *testing.T
	store      *Store
	policy     *PolicyStore
	oauth      *OAuthHandler
	op         *fakeRemoteControlOperator
	upstream   *ComlinkUpstream
	srv        *Server
	ts         *httptest.Server
	httpClient *http.Client
	auditBuf   *syncAuditBuffer
	idp        *fakeRelayIDP
}

func newRelayTestHarness(t *testing.T, users []UserRule, trustedProxies []string, insecureLoopback bool, keepalive time.Duration) *relayTestHarness {
	t.Helper()
	store := openRelayTestStore(t)
	auditBuf := &syncAuditBuffer{}
	logger := NewAuditLogger(auditBuf)
	op := &fakeRemoteControlOperator{}
	upstream := NewComlinkUpstream(op, store, []string{"alpha", "beta"}, logger)
	t.Cleanup(func() { _ = upstream.Close() })

	idp := &fakeRelayIDP{
		id:           "mock-oidc",
		redirectBase: "https://idp.example.test/auth",
		users: map[string]VerifiedIdentity{
			"idp-alice": {Provider: "mock-oidc", Subject: "sub-alice", Email: "alice@example.com", EmailVerified: true},
			"idp-bob":   {Provider: "mock-oidc", Subject: "sub-bob", Email: "bob@example.com", EmailVerified: true},
		},
	}

	// Pre-bind an httptest unstarted server so PublicURL matches its exact URL
	// before NewStaticPolicyStore snapshots the immutable Config.
	ts := httptest.NewUnstartedServer(http.NotFoundHandler())
	scheme := "https"
	if insecureLoopback {
		scheme = "http"
	}
	publicURL := scheme + "://" + ts.Listener.Addr().String()

	placeholderCfg := &Config{
		PublicURL:           publicURL,
		InsecureDevLoopback: insecureLoopback,
		AllowedRedirectURIs: []string{"https://claude.ai/api/mcp/auth_callback", "https://claude.com/api/mcp/auth_callback"},
		TrustedProxies:      trustedProxies,
		Providers: ProvidersCfg{
			OIDC: []OIDCProviderCfg{{
				ID:           "mock-oidc",
				DisplayName:  "Mock OIDC",
				Issuer:       "https://idp.example.test",
				ClientID:     "idp-client",
				ClientSecret: "idp-secret",
			}},
		},
		Users: users,
	}
	if _, err := placeholderCfg.Validate(); err != nil {
		ts.Close()
		t.Fatalf("Validate placeholderCfg: %v", err)
	}
	policy, _, err := NewStaticPolicyStore(placeholderCfg)
	if err != nil {
		ts.Close()
		t.Fatalf("NewStaticPolicyStore: %v", err)
	}

	oauth, err := NewOAuthHandler(OAuthHandlerConfig{
		Policy:    policy,
		Store:     store,
		Providers: map[string]IdentityProvider{"mock-oidc": idp},
	})
	if err != nil {
		ts.Close()
		t.Fatalf("NewOAuthHandler: %v", err)
	}

	srv, err := NewServer(ServerConfig{
		TrustedProxies:    trustedProxies,
		Policy:            policy,
		Store:             store,
		OAuth:             oauth,
		Upstream:          upstream,
		Logger:            logger,
		KeepaliveInterval: keepalive,
	})
	if err != nil {
		ts.Close()
		t.Fatalf("NewServer: %v", err)
	}

	ts.Config.Handler = srv.Handler()
	if insecureLoopback {
		ts.Start()
	} else {
		ts.StartTLS()
	}
	client := ts.Client()
	t.Cleanup(ts.Close)

	return &relayTestHarness{
		t:          t,
		store:      store,
		policy:     policy,
		oauth:      oauth,
		op:         op,
		upstream:   upstream,
		srv:        srv,
		ts:         ts,
		httpClient: client,
		auditBuf:   auditBuf,
		idp:        idp,
	}
}

var (
	formInputRe  = regexp.MustCompile(`(?is)<input[^>]*name="([^"]+)"[^>]*value="([^"]*)"`)
	formActionRe = regexp.MustCompile(`(?is)<form[^>]*action="([^"]+)"`)
	loginHrefRe  = regexp.MustCompile(`href="(/oauth/login/[^"]+)"`)
)

func completeOAuthFlow(t *testing.T, baseClient *http.Client, baseURL, resource, scope, idpCode string) (token string, verifier string, clientSecret string) {
	t.Helper()
	if baseClient == nil {
		baseClient = http.DefaultClient
	}
	// 0. Discover RFC 8414 authorization server metadata.
	asMetaResp, err := baseClient.Get(baseURL + "/.well-known/oauth-authorization-server")
	if err != nil {
		t.Fatalf("GET /.well-known/oauth-authorization-server: %v", err)
	}
	asMetaBytes, _ := io.ReadAll(asMetaResp.Body)
	asMetaResp.Body.Close()
	if asMetaResp.StatusCode != http.StatusOK {
		t.Fatalf("AS metadata status %d: %s", asMetaResp.StatusCode, asMetaBytes)
	}
	var asMeta struct {
		AuthorizationEndpoint string `json:"authorization_endpoint"`
		TokenEndpoint         string `json:"token_endpoint"`
		RegistrationEndpoint  string `json:"registration_endpoint"`
	}
	if err := json.Unmarshal(asMetaBytes, &asMeta); err != nil {
		t.Fatalf("decode AS metadata: %v (%s)", err, asMetaBytes)
	}

	// 1. Dynamic client registration
	regBody, _ := json.Marshal(map[string]any{
		"client_name":                "claude-web-test",
		"redirect_uris":              []string{"https://claude.ai/api/mcp/auth_callback"},
		"token_endpoint_auth_method": "none",
	})
	regResp, err := baseClient.Post(asMeta.RegistrationEndpoint, "application/json", bytes.NewReader(regBody))
	if err != nil {
		t.Fatalf("POST %s: %v", asMeta.RegistrationEndpoint, err)
	}
	defer regResp.Body.Close()
	if regResp.StatusCode != http.StatusCreated && regResp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(regResp.Body)
		t.Fatalf("POST %s unexpected status %d: %s", asMeta.RegistrationEndpoint, regResp.StatusCode, b)
	}
	var regOut struct {
		ClientID     string `json:"client_id"`
		ClientSecret string `json:"client_secret"`
	}
	if err := json.NewDecoder(regResp.Body).Decode(&regOut); err != nil {
		t.Fatalf("decode /register: %v", err)
	}

	// 2. PKCE S256
	verifier = "test-pkce-verifier-with-sufficient-entropy-0123456789abcdef"
	sum := sha256.Sum256([]byte(verifier))
	challenge := base64.RawURLEncoding.EncodeToString(sum[:])
	redirectURI := "https://claude.ai/api/mcp/auth_callback"

	jar, _ := cookiejar.New(nil)
	noRedirClient := &http.Client{
		Transport: baseClient.Transport,
		Jar:       jar,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	authQ := url.Values{
		"response_type":         {"code"},
		"client_id":             {regOut.ClientID},
		"redirect_uri":          {redirectURI},
		"scope":                 {scope},
		"state":                 {"client-state-1"},
		"code_challenge":        {challenge},
		"code_challenge_method": {"S256"},
		"resource":              {resource},
	}
	authURL := asMeta.AuthorizationEndpoint + "?" + authQ.Encode()
	authResp, err := noRedirClient.Get(authURL)
	if err != nil {
		t.Fatalf("GET %s: %v", authURL, err)
	}
	authBody, _ := io.ReadAll(authResp.Body)
	authResp.Body.Close()

	var idpLoc string
	if authResp.StatusCode == http.StatusFound || authResp.StatusCode == http.StatusSeeOther {
		idpLoc = authResp.Header.Get("Location")
	} else if authResp.StatusCode == http.StatusOK {
		m := loginHrefRe.FindStringSubmatch(string(authBody))
		if len(m) != 2 {
			t.Fatalf("missing /oauth/login link in /oauth/authorize response:\n%s", authBody)
		}
		loginURL := resolveTestRelativeURL(baseURL, html.UnescapeString(m[1]))
		loginResp, err := noRedirClient.Get(loginURL)
		if err != nil {
			t.Fatalf("GET %s: %v", loginURL, err)
		}
		loginBody, _ := io.ReadAll(loginResp.Body)
		loginResp.Body.Close()
		if loginResp.StatusCode != http.StatusFound && loginResp.StatusCode != http.StatusSeeOther {
			t.Fatalf("GET %s returned %d: %s", loginURL, loginResp.StatusCode, loginBody)
		}
		idpLoc = loginResp.Header.Get("Location")
	} else {
		t.Fatalf("GET %s unexpected status %d: %s", authURL, authResp.StatusCode, authBody)
	}

	idpURL, err := url.Parse(idpLoc)
	if err != nil {
		t.Fatalf("parse IDP redirect %q: %v", idpLoc, err)
	}
	idpState := idpURL.Query().Get("state")
	idpCallbackBase := idpURL.Query().Get("redirect_uri")
	if idpCallbackBase == "" {
		idpCallbackBase = baseURL + "/oauth/callback"
	}

	// 3. Simulate IDP callback to OAuth callback endpoint
	cbResp, err := noRedirClient.Get(idpCallbackBase + "?code=" + url.QueryEscape(idpCode) + "&state=" + url.QueryEscape(idpState))
	if err != nil {
		t.Fatalf("GET %s: %v", idpCallbackBase, err)
	}
	cbBody, _ := io.ReadAll(cbResp.Body)
	cbResp.Body.Close()

	var finalLoc string
	if cbResp.StatusCode == http.StatusFound || cbResp.StatusCode == http.StatusSeeOther {
		finalLoc = cbResp.Header.Get("Location")
	} else if cbResp.StatusCode == http.StatusOK {
		formVals := url.Values{"decision": {"approve"}}
		for _, m := range formInputRe.FindAllStringSubmatch(string(cbBody), -1) {
			if m[1] != "decision" {
				formVals.Set(m[1], m[2])
			}
		}
		targetURL := idpCallbackBase
		if m := formActionRe.FindStringSubmatch(string(cbBody)); len(m) == 2 {
			targetURL = resolveTestRelativeURL(baseURL, m[1])
		}
		approveResp, err := noRedirClient.PostForm(targetURL, formVals)
		if err != nil {
			t.Fatalf("POST consent form %s: %v", targetURL, err)
		}
		approveBody, _ := io.ReadAll(approveResp.Body)
		approveResp.Body.Close()
		if approveResp.StatusCode != http.StatusFound && approveResp.StatusCode != http.StatusSeeOther {
			t.Fatalf("unexpected consent approve status %d: %s", approveResp.StatusCode, approveBody)
		}
		finalLoc = approveResp.Header.Get("Location")
	} else {
		t.Fatalf("GET callback %q (from idpLoc=%q) unexpected status %d: %s", idpCallbackBase, idpLoc, cbResp.StatusCode, cbBody)
	}

	finalURL, err := url.Parse(finalLoc)
	if err != nil || !strings.HasPrefix(finalLoc, redirectURI) {
		t.Fatalf("expected redirect to %s, got %q (err=%v)", redirectURI, finalLoc, err)
	}
	authCode := finalURL.Query().Get("code")
	if authCode == "" {
		t.Fatalf("missing auth code in %q", finalLoc)
	}

	// 4. Token exchange at discovered token endpoint
	tokForm := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {authCode},
		"redirect_uri":  {redirectURI},
		"client_id":     {regOut.ClientID},
		"code_verifier": {verifier},
		"resource":      {resource},
	}
	if regOut.ClientSecret != "" {
		tokForm.Set("client_secret", regOut.ClientSecret)
	}
	tokResp, err := baseClient.PostForm(asMeta.TokenEndpoint, tokForm)
	if err != nil {
		t.Fatalf("POST %s: %v", asMeta.TokenEndpoint, err)
	}
	defer tokResp.Body.Close()
	tokBody, _ := io.ReadAll(tokResp.Body)
	if tokResp.StatusCode != http.StatusOK {
		t.Fatalf("POST %s failed %d: %s", asMeta.TokenEndpoint, tokResp.StatusCode, tokBody)
	}
	var tokOut struct {
		AccessToken string `json:"access_token"`
		TokenType   string `json:"token_type"`
	}
	if err := json.Unmarshal(tokBody, &tokOut); err != nil || tokOut.AccessToken == "" {
		t.Fatalf("decode token response failed: %s (err=%v)", tokBody, err)
	}
	return tokOut.AccessToken, verifier, regOut.ClientSecret
}

func resolveTestRelativeURL(baseURL, target string) string {
	b, err := url.Parse(baseURL)
	if err != nil {
		return target
	}
	u, err := url.Parse(target)
	if err != nil {
		return target
	}
	return b.ResolveReference(u).String()
}

func doMCPPost(t *testing.T, client *http.Client, urlStr, token, sessionID, protoVer, origin string, body any) (*http.Response, []byte) {
	t.Helper()
	if client == nil {
		client = http.DefaultClient
	}
	var raw []byte
	switch v := body.(type) {
	case []byte:
		raw = v
	default:
		var err error
		raw, err = json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
	}
	req, err := http.NewRequest(http.MethodPost, urlStr, bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if sessionID != "" {
		req.Header.Set(headerMCPSessionID, sessionID)
	}
	if protoVer != "" {
		req.Header.Set(headerMCPProtocolVersion, protoVer)
	}
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", urlStr, err)
	}
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read POST response: %v", err)
	}
	return resp, respBytes
}

func TestEndToEndOAuthFlowAndMCPLifecycle(t *testing.T) {
	users := []UserRule{
		{
			ID:       "alice",
			Provider: "mock-oidc",
			Sub:      "sub-alice",
			Scopes:   []string{ScopeRead, ScopeCoord},
			Peers:    []string{"alpha"},
		},
	}
	h := newRelayTestHarness(t, users, nil, true, time.Second)

	// 1. /healthz without auth
	hResp, err := h.httpClient.Get(h.ts.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	hBody, _ := io.ReadAll(hResp.Body)
	hResp.Body.Close()
	if hResp.StatusCode != http.StatusOK || !strings.Contains(string(hBody), `"ok":true`) {
		t.Fatalf("unexpected /healthz: %d %s", hResp.StatusCode, hBody)
	}

	// 2. Unauthenticated /mcp -> 401 + RFC 9728 WWW-Authenticate
	unauthResp, _ := doMCPPost(t, h.httpClient, h.ts.URL+"/mcp", "", "", mcpProtocolVersion20250618, "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "ping",
	})
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauth /mcp, got %d", unauthResp.StatusCode)
	}
	wwwAuth := unauthResp.Header.Get("WWW-Authenticate")
	if !strings.Contains(wwwAuth, "resource_metadata=") || !strings.Contains(wwwAuth, "/.well-known/oauth-protected-resource") {
		t.Fatalf("expected RFC 9728 WWW-Authenticate, got %q", wwwAuth)
	}

	// 3. Full OAuth flow with read+coord scopes on /mcp
	coordToken, verifier, clientSecret := completeOAuthFlow(t, h.httpClient, h.ts.URL, h.ts.URL+"/mcp", "mcp:read mcp:coord", "idp-alice")
	readToken, _, _ := completeOAuthFlow(t, h.httpClient, h.ts.URL, h.ts.URL+"/mcp", "mcp:read", "idp-alice")

	// 4. initialize -> Mcp-Session-Id + MCP-Protocol-Version 2025-06-18
	initResp, initBytes := doMCPPost(t, h.httpClient, h.ts.URL+"/mcp", coordToken, "", "", "https://claude.ai", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": mcpProtocolVersion20250618},
	})
	if initResp.StatusCode != http.StatusOK {
		t.Fatalf("initialize status=%d body=%s", initResp.StatusCode, initBytes)
	}
	sessID := initResp.Header.Get(headerMCPSessionID)
	if sessID == "" || initResp.Header.Get(headerMCPProtocolVersion) != mcpProtocolVersion20250618 {
		t.Fatalf("missing session/protocol headers: sess=%q proto=%q", sessID, initResp.Header.Get(headerMCPProtocolVersion))
	}

	// 5. Scope-filtered tools/list (mcp:read vs mcp:coord)
	_, readListBytes := doMCPPost(t, h.httpClient, h.ts.URL+"/mcp", readToken, "", mcpProtocolVersion20250326, "", map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/list",
	})
	var readListRPC struct {
		Result struct {
			Tools []mcp.ToolDef `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(readListBytes, &readListRPC); err != nil {
		t.Fatal(err)
	}
	for _, tool := range readListRPC.Result.Tools {
		if tool.Name == "nex_work_report" || tool.Name == "nex_decision_eval" || tool.Name == "nex_compute" || tool.Name == "nex_dashboard_link" {
			t.Fatalf("tool %s should not be exposed to mcp:read", tool.Name)
		}
	}

	// 6. Insufficient scope on mcp:read calling nex_work_report -> 403 insufficient_scope
	forbResp, forbBytes := doMCPPost(t, h.httpClient, h.ts.URL+"/mcp", readToken, "", mcpProtocolVersion20250618, "", map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params":  map[string]any{"name": "nex_work_report", "arguments": map[string]any{"swarm_id": "swm-1"}},
	})
	if forbResp.StatusCode != http.StatusForbidden || !strings.Contains(forbResp.Header.Get("WWW-Authenticate"), "insufficient_scope") || !strings.Contains(string(forbBytes), "mcp:coord") {
		t.Fatalf("expected 403 insufficient_scope for mcp:read calling nex_work_report, got %d hdr=%q body=%s", forbResp.StatusCode, forbResp.Header.Get("WWW-Authenticate"), forbBytes)
	}

	// 7. Hard-blocked nex_decision_eval, nex_compute, and nex_dashboard_link -> 200 JSON-RPC isError:true without upstream call
	beforeCalls := len(h.op.recorded())
	for _, blocked := range []string{"nex_decision_eval", "nex_compute", mcp.DashboardLinkTool} {
		bResp, bBytes := doMCPPost(t, h.httpClient, h.ts.URL+"/mcp", coordToken, sessID, mcpProtocolVersion20250618, "", map[string]any{
			"jsonrpc": "2.0",
			"id":      4,
			"method":  "tools/call",
			"params":  map[string]any{"name": blocked, "arguments": map[string]any{}},
		})
		if bResp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 isError result for %s, got %d", blocked, bResp.StatusCode)
		}
		var out struct {
			Result mcp.CallResult `json:"result"`
		}
		if err := json.Unmarshal(bBytes, &out); err != nil || !out.Result.IsError {
			t.Fatalf("expected isError:true for %s, got %s", blocked, bBytes)
		}
	}
	if len(h.op.recorded()) != beforeCalls {
		t.Fatalf("hard-blocked tools must not call upstream")
	}

	// 8. Direct SEP-1865 resources/list & resources/read without upstream call
	resListResp, resListBytes := doMCPPost(t, h.httpClient, h.ts.URL+"/mcp", readToken, "", mcpProtocolVersion20250618, "", map[string]any{
		"jsonrpc": "2.0", "id": 5, "method": "resources/list",
	})
	if resListResp.StatusCode != http.StatusOK || !strings.Contains(string(resListBytes), mcp.MCPAppSwarmCardURI) {
		t.Fatalf("resources/list failed: %d %s", resListResp.StatusCode, resListBytes)
	}

	resReadResp, resReadBytes := doMCPPost(t, h.httpClient, h.ts.URL+"/mcp", readToken, "", mcpProtocolVersion20250618, "", map[string]any{
		"jsonrpc": "2.0",
		"id":      6,
		"method":  "resources/read",
		"params":  map[string]any{"uri": mcp.MCPAppSwarmCardURI},
	})
	var resReadRPC struct {
		Result struct {
			Contents []mcp.ResourceContent `json:"contents"`
		} `json:"result"`
	}
	if err := json.Unmarshal(resReadBytes, &resReadRPC); err != nil || resReadResp.StatusCode != http.StatusOK || len(resReadRPC.Result.Contents) != 1 || resReadRPC.Result.Contents[0].MimeType != mcp.MCPAppMimeType {
		t.Fatalf("resources/read failed: %d %s", resReadResp.StatusCode, resReadBytes)
	}
	if len(h.op.recorded()) != beforeCalls {
		t.Fatalf("resources/* must be handled directly without hitting upstream")
	}

	// 9. Call nex_swarm_join via /mcp and verify audit logs scrub all secrets
	joinResp, joinBytes := doMCPPost(t, h.httpClient, h.ts.URL+"/mcp", coordToken, sessID, mcpProtocolVersion20250618, "", map[string]any{
		"jsonrpc": "2.0",
		"id":      7,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "nex_swarm_join",
			"arguments": map[string]any{"swarm_id": "swm-joined"},
		},
	})
	if joinResp.StatusCode != http.StatusOK || !strings.Contains(string(joinBytes), "swm-joined") {
		t.Fatalf("nex_swarm_join via /mcp failed: %d %s", joinResp.StatusCode, joinBytes)
	}
	if strings.Contains(string(joinBytes), "sess-tok-join") || strings.Contains(strings.ToLower(string(joinBytes)), "session_token") {
		t.Fatalf("nex_swarm_join leaked SessionToken to MCP client: %s", joinBytes)
	}

	logs := h.auditBuf.String()
	for _, secret := range []string{coordToken, readToken, verifier, clientSecret, "sess-tok-join", "idp-alice"} {
		if secret != "" && strings.Contains(logs, secret) {
			t.Fatalf("audit log leaked raw secret %q:\n%s", secret, logs)
		}
	}
	if !strings.Contains(logs, `"event":"tool_call"`) || !strings.Contains(logs, `"tool":"nex_swarm_join"`) {
		t.Fatalf("expected structured tool_call audit event, got:\n%s", logs)
	}
}

func TestPeerMCPRoutingAndAudienceIsolation(t *testing.T) {
	users := []UserRule{
		{
			ID:       "alice",
			Provider: "mock-oidc",
			Sub:      "sub-alice",
			Scopes:   []string{ScopeRead, ScopeCoord},
			Peers:    []string{"alpha"},
		},
		{
			ID:       "bob",
			Provider: "mock-oidc",
			Sub:      "sub-bob",
			Scopes:   []string{ScopeRead, ScopeCoord},
			Peers:    []string{"alpha", "beta"},
		},
	}
	h := newRelayTestHarness(t, users, nil, true, time.Second)

	aliceAlphaToken, _, _ := completeOAuthFlow(t, h.httpClient, h.ts.URL, h.ts.URL+"/peers/alpha/mcp", "mcp:read mcp:coord", "idp-alice")
	bobBetaToken, _, _ := completeOAuthFlow(t, h.httpClient, h.ts.URL, h.ts.URL+"/peers/beta/mcp", "mcp:read mcp:coord", "idp-bob")
	bobAlphaToken, _, _ := completeOAuthFlow(t, h.httpClient, h.ts.URL, h.ts.URL+"/peers/alpha/mcp", "mcp:read mcp:coord", "idp-bob")

	// Token issued for /peers/alpha/mcp works on /peers/alpha/mcp.
	okResp, okBytes := doMCPPost(t, h.httpClient, h.ts.URL+"/peers/alpha/mcp", aliceAlphaToken, "", mcpProtocolVersion20250618, "", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params":  map[string]any{"protocolVersion": mcpProtocolVersion20250618},
	})
	if okResp.StatusCode != http.StatusOK {
		t.Fatalf("alice initialize on /peers/alpha/mcp failed: %d %s", okResp.StatusCode, okBytes)
	}
	alphaSession := okResp.Header.Get(headerMCPSessionID)

	// Audience isolation: /peers/alpha/mcp token rejected on /peers/beta/mcp and /mcp.
	for _, wrongPath := range []string{"/peers/beta/mcp", "/mcp"} {
		resp, _ := doMCPPost(t, h.httpClient, h.ts.URL+wrongPath, aliceAlphaToken, "", mcpProtocolVersion20250618, "", map[string]any{
			"jsonrpc": "2.0", "id": 2, "method": "ping",
		})
		if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
			t.Fatalf("expected 401/403 replaying alpha token against %s, got %d", wrongPath, resp.StatusCode)
		}
	}

	// Mcp-Session-Id binding: alice's /peers/alpha/mcp session rejected for bob on /peers/alpha/mcp.
	mismatchResp, _ := doMCPPost(t, h.httpClient, h.ts.URL+"/peers/alpha/mcp", bobAlphaToken, alphaSession, mcpProtocolVersion20250618, "", map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "ping",
	})
	if mismatchResp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 reusing alice's Mcp-Session-Id as bob, got %d", mismatchResp.StatusCode)
	}

	// bob's /peers/beta/mcp works with bob's beta token.
	betaResp, betaBytes := doMCPPost(t, h.httpClient, h.ts.URL+"/peers/beta/mcp", bobBetaToken, "", mcpProtocolVersion20250618, "", map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params":  map[string]any{"name": "nex_swarm_status", "arguments": map[string]any{}},
	})
	if betaResp.StatusCode != http.StatusOK || !strings.Contains(string(betaBytes), `"beta"`) {
		t.Fatalf("expected beta ListRemoteSwarms response, got %d %s", betaResp.StatusCode, betaBytes)
	}
}

func TestOriginAllowlistCORSPreflightAndProtocolNegotiation(t *testing.T) {
	users := []UserRule{{
		ID:       "alice",
		Provider: "mock-oidc",
		Sub:      "sub-alice",
		Scopes:   []string{ScopeRead, ScopeCoord},
		Peers:    []string{"alpha"},
	}}
	// Production non-loopback origin check: InsecureDevLoopback=false
	h := newRelayTestHarness(t, users, nil, false, time.Second)
	tok, _, _ := completeOAuthFlow(t, h.httpClient, h.ts.URL, h.ts.URL+"/mcp", "mcp:read", "idp-alice")

	// Allowed OPTIONS preflight exposes required MCP headers.
	req, _ := http.NewRequest(http.MethodOptions, h.ts.URL+"/mcp", nil)
	req.Header.Set("Origin", "https://claude.ai")
	preResp, err := h.httpClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	preResp.Body.Close()
	if preResp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 preflight, got %d", preResp.StatusCode)
	}
	expose := preResp.Header.Get("Access-Control-Expose-Headers")
	for _, hdr := range []string{"Mcp-Session-Id", "MCP-Protocol-Version", "WWW-Authenticate"} {
		if !strings.Contains(expose, hdr) {
			t.Fatalf("preflight missing exposed header %s in %q", hdr, expose)
		}
	}

	// Unlisted Origin -> 403 on OPTIONS and POST, even without or with token.
	for _, badOrigin := range []string{"https://evil.example", "null", "http://127.0.0.1:9000"} {
		reqOpt, _ := http.NewRequest(http.MethodOptions, h.ts.URL+"/mcp", nil)
		reqOpt.Header.Set("Origin", badOrigin)
		rOpt, err := h.httpClient.Do(reqOpt)
		if err != nil {
			t.Fatal(err)
		}
		rOpt.Body.Close()
		if rOpt.StatusCode != http.StatusForbidden {
			t.Fatalf("expected 403 OPTIONS for origin %q, got %d", badOrigin, rOpt.StatusCode)
		}

		rPost, _ := doMCPPost(t, h.httpClient, h.ts.URL+"/mcp", tok, "", mcpProtocolVersion20250618, badOrigin, map[string]any{
			"jsonrpc": "2.0", "id": 1, "method": "ping",
		})
		if rPost.StatusCode != http.StatusForbidden {
			t.Fatalf("expected 403 POST for origin %q, got %d", badOrigin, rPost.StatusCode)
		}
	}

	// Unsupported MCP-Protocol-Version header -> 400
	badProtoResp, _ := doMCPPost(t, h.httpClient, h.ts.URL+"/mcp", tok, "", "1999-01-01", "https://claude.com", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "ping",
	})
	if badProtoResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid MCP-Protocol-Version, got %d", badProtoResp.StatusCode)
	}
}

func TestBatchCausalOrderAnd16MiBBodyCap(t *testing.T) {
	users := []UserRule{{
		ID:       "alice",
		Provider: "mock-oidc",
		Sub:      "sub-alice",
		Scopes:   []string{ScopeRead, ScopeCoord},
		Peers:    []string{"alpha"},
	}}
	h := newRelayTestHarness(t, users, nil, true, time.Second)

	var orderMu sync.Mutex
	var events []string
	record := func(s string) {
		orderMu.Lock()
		events = append(events, s)
		orderMu.Unlock()
	}
	h.op.rpcFn = func(_ context.Context, _ string, req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
		record("start:" + req.Method)
		if req.Method == "nex_work_report" {
			time.Sleep(20 * time.Millisecond)
		}
		record("end:" + req.Method)
		return swarm.RemoteSwarmRPCResult{
			SwarmID: req.SwarmID,
			Method:  req.Method,
			OK:      true,
			Result:  json.RawMessage(`{"ok":true}`),
		}, nil
	}

	tok, _, _ := completeOAuthFlow(t, h.httpClient, h.ts.URL, h.ts.URL+"/peers/alpha/mcp", "mcp:read mcp:coord", "idp-alice")
	// Seed join attachment first so RPC executes.
	_, _ = doMCPPost(t, h.httpClient, h.ts.URL+"/peers/alpha/mcp", tok, "", mcpProtocolVersion20250618, "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": "nex_swarm_join", "arguments": map[string]any{"swarm_id": "swm-batch"}},
	})

	batchPayload := []map[string]any{
		{"jsonrpc": "2.0", "id": 10, "method": "tools/call", "params": map[string]any{"name": "nex_task_claim", "arguments": map[string]any{"swarm_id": "swm-batch", "task_name": "t1"}}},
		{"jsonrpc": "2.0", "id": 11, "method": "tools/call", "params": map[string]any{"name": "nex_work_report", "arguments": map[string]any{"swarm_id": "swm-batch", "task_name": "t1", "content": "done"}}},
		{"jsonrpc": "2.0", "id": 12, "method": "tools/call", "params": map[string]any{"name": "nex_wait", "arguments": map[string]any{"swarm_id": "swm-batch"}}},
		{"jsonrpc": "2.0", "method": "notifications/initialized"},
		{"jsonrpc": "2.0", "id": 13, "method": "ping"},
	}
	bResp, bBytes := doMCPPost(t, h.httpClient, h.ts.URL+"/peers/alpha/mcp", tok, "", mcpProtocolVersion20250618, "", batchPayload)
	if bResp.StatusCode != http.StatusOK {
		t.Fatalf("batch failed: %d %s", bResp.StatusCode, bBytes)
	}
	var batchOut []jsonRPCResponse
	if err := json.Unmarshal(bBytes, &batchOut); err != nil {
		t.Fatalf("decode batch response: %v (%s)", err, bBytes)
	}
	// 4 id-bearing requests, notification omitted
	if len(batchOut) != 4 {
		t.Fatalf("expected 4 batch responses, got %d: %s", len(batchOut), bBytes)
	}

	wantOrder := []string{
		"start:nex_task_claim", "end:nex_task_claim",
		"start:nex_work_report", "end:nex_work_report",
		"start:nex_wait", "end:nex_wait",
	}
	orderMu.Lock()
	got := strings.Join(events, ",")
	orderMu.Unlock()
	if got != strings.Join(wantOrder, ",") {
		t.Fatalf("batch causal order violated: got %s, want %s", got, strings.Join(wantOrder, ","))
	}

	// 16 MiB body cap -> 413 Request Entity Too Large
	oversize := bytes.Repeat([]byte("a"), MaxMCPRequestBodyBytes+128)
	overResp, _ := doMCPPost(t, h.httpClient, h.ts.URL+"/peers/alpha/mcp", tok, "", mcpProtocolVersion20250618, "", oversize)
	if overResp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for >16 MiB payload, got %d", overResp.StatusCode)
	}
}

func TestGETMCPSSEKeepaliveAndWakeNotifications(t *testing.T) {
	users := []UserRule{{
		ID:       "alice",
		Provider: "mock-oidc",
		Sub:      "sub-alice",
		Scopes:   []string{ScopeRead, ScopeCoord},
		Peers:    []string{"alpha"},
	}}
	// Use fast 25ms keepalive in tests; verify default is 20s separately.
	h := newRelayTestHarness(t, users, nil, true, 25*time.Millisecond)
	if h.srv.mcp.keepalive != 25*time.Millisecond {
		t.Fatalf("expected custom keepalive override")
	}
	defHandler, err := NewMCPHandler(MCPHandlerConfig{OAuth: h.oauth, Policy: h.policy})
	if err != nil || defHandler.keepalive != 20*time.Second {
		t.Fatalf("expected default keepalive 20s, got %v err=%v", defHandler, err)
	}

	tok, _, _ := completeOAuthFlow(t, h.httpClient, h.ts.URL, h.ts.URL+"/peers/alpha/mcp", "mcp:read mcp:coord", "idp-alice")
	initResp, _ := doMCPPost(t, h.httpClient, h.ts.URL+"/peers/alpha/mcp", tok, "", mcpProtocolVersion20250618, "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize",
	})
	sessID := initResp.Header.Get(headerMCPSessionID)
	expectedConv := RelayConvID("alice", sessID)

	sseReq, err := http.NewRequest(http.MethodGet, h.ts.URL+"/peers/alpha/mcp", nil)
	if err != nil {
		t.Fatal(err)
	}
	sseReq.Header.Set("Authorization", "Bearer "+tok)
	sseReq.Header.Set(headerMCPSessionID, sessID)
	sseReq.Header.Set("Accept", "text/event-stream")
	sseResp, err := h.httpClient.Do(sseReq)
	if err != nil {
		t.Fatalf("GET SSE failed: %v", err)
	}
	defer sseResp.Body.Close()
	if sseResp.StatusCode != http.StatusOK || !strings.Contains(sseResp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("unexpected SSE headers: status=%d ct=%q", sseResp.StatusCode, sseResp.Header.Get("Content-Type"))
	}

	lines := make(chan string, 32)
	scanErr := make(chan error, 1)
	go func() {
		sc := bufio.NewScanner(sseResp.Body)
		for sc.Scan() {
			lines <- sc.Text()
		}
		scanErr <- sc.Err()
	}()

	// Wait for keepalive comment.
	waitForLine := func(substr string) string {
		t.Helper()
		timeout := time.After(2 * time.Second)
		for {
			select {
			case line := <-lines:
				if strings.Contains(line, substr) {
					return line
				}
			case err := <-scanErr:
				t.Fatalf("SSE reader closed early (%v) before %q", err, substr)
			case <-timeout:
				t.Fatalf("timed out waiting for SSE line containing %q", substr)
			}
		}
	}
	waitForLine(": keepalive")

	// Deliver OpMemberWake and observe JSON-RPC notifications/message on SSE.
	if err := h.op.emitWake(context.Background(), "alpha", swarm.MemberWakeNotification{
		SwarmID:      "swm-wake",
		MemberName:   "alice",
		ConvID:       expectedConv,
		Peer:         "alpha",
		HostKind:     ComlinkHostKind,
		Seq:          42,
		Reason:       "review_requested",
		ActionPrompt: "check witness review",
		Urgent:       true,
	}); err != nil {
		t.Fatalf("emitWake: %v", err)
	}

	dataLine := waitForLine(`"notifications/message"`)
	if !strings.Contains(dataLine, `"swm-wake"`) || !strings.Contains(dataLine, `"check witness review"`) || !strings.Contains(dataLine, `"notice"`) {
		t.Fatalf("unexpected SSE wake notification: %s", dataLine)
	}

	// DELETE /peers/alpha/mcp terminates session and closes SSE stream.
	delReq, _ := http.NewRequest(http.MethodDelete, h.ts.URL+"/peers/alpha/mcp", nil)
	delReq.Header.Set("Authorization", "Bearer "+tok)
	delReq.Header.Set(headerMCPSessionID, sessID)
	delResp, err := h.httpClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	delResp.Body.Close()
	if delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 DELETE session, got %d", delResp.StatusCode)
	}

	// Reusing deleted session returns 404.
	afterDelResp, _ := doMCPPost(t, h.httpClient, h.ts.URL+"/peers/alpha/mcp", tok, sessID, mcpProtocolVersion20250618, "", map[string]any{
		"jsonrpc": "2.0", "id": 9, "method": "ping",
	})
	if afterDelResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 after session DELETE, got %d", afterDelResp.StatusCode)
	}
}

func TestTrustedProxyCIDRAndAuditLoggerScrubbing(t *testing.T) {
	users := []UserRule{{
		ID:       "alice",
		Provider: "mock-oidc",
		Sub:      "sub-alice",
		Scopes:   []string{ScopeRead},
		Peers:    []string{"alpha"},
	}}
	h := newRelayTestHarness(t, users, []string{"10.0.0.0/8"}, true, time.Second)
	tok, _, _ := completeOAuthFlow(t, h.httpClient, h.ts.URL, h.ts.URL+"/mcp", "mcp:read", "idp-alice")

	// Direct handler invocation from trusted proxy CIDR honors X-Forwarded-For.
	h.auditBuf.mu.Lock()
	h.auditBuf.buf.Reset()
	h.auditBuf.mu.Unlock()

	reqTrusted := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	reqTrusted.RemoteAddr = "10.2.3.4:5555"
	reqTrusted.Header.Set("Authorization", "Bearer "+tok)
	reqTrusted.Header.Set("Content-Type", "application/json")
	reqTrusted.Header.Set("X-Forwarded-For", "203.0.113.42")
	recTrusted := httptest.NewRecorder()
	h.srv.Handler().ServeHTTP(recTrusted, reqTrusted)
	if recTrusted.Code != http.StatusOK {
		t.Fatalf("trusted proxy request failed: %d", recTrusted.Code)
	}
	trustedLogs := h.auditBuf.String()
	if !strings.Contains(trustedLogs, `"client_ip":"203.0.113.42"`) {
		t.Fatalf("expected trusted proxy client_ip 203.0.113.42 in audit logs, got:\n%s", trustedLogs)
	}

	// Direct handler invocation from untrusted IP strips spoofed forwarding headers.
	h.auditBuf.mu.Lock()
	h.auditBuf.buf.Reset()
	h.auditBuf.mu.Unlock()

	reqUntrusted := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`))
	reqUntrusted.RemoteAddr = "198.51.100.99:5555"
	reqUntrusted.Header.Set("Authorization", "Bearer "+tok)
	reqUntrusted.Header.Set("Content-Type", "application/json")
	reqUntrusted.Header.Set("X-Forwarded-For", "192.0.2.250")
	reqUntrusted.Header.Set("X-Real-IP", "192.0.2.251")
	reqUntrusted.Header.Set("Forwarded", "for=192.0.2.252")
	recUntrusted := httptest.NewRecorder()
	h.srv.Handler().ServeHTTP(recUntrusted, reqUntrusted)
	if recUntrusted.Code != http.StatusOK {
		t.Fatalf("untrusted proxy request failed: %d", recUntrusted.Code)
	}
	untrustedLogs := h.auditBuf.String()
	if !strings.Contains(untrustedLogs, `"client_ip":"198.51.100.99"`) {
		t.Fatalf("expected untrusted proxy client_ip 198.51.100.99 in audit logs, got:\n%s", untrustedLogs)
	}
	for _, spoofed := range []string{"192.0.2.250", "192.0.2.251", "192.0.2.252"} {
		if strings.Contains(untrustedLogs, spoofed) {
			t.Fatalf("spoofed proxy header IP %s leaked into audit logs:\n%s", spoofed, untrustedLogs)
		}
	}

	// CLI-only --trust-proxy (absent from Config.TrustedProxies) must also work for
	// both /mcp and OAuth routes when RemoteAddr has an ip:port suffix.
	hCLI := newRelayTestHarness(t, users, nil, true, time.Second)
	cliSrv, err := NewServer(ServerConfig{
		TrustedProxies: []string{"10.0.0.0/8"},
		Policy:         hCLI.policy,
		Store:          hCLI.store,
		OAuth:          hCLI.oauth,
		Upstream:       hCLI.upstream,
		Logger:         NewAuditLogger(hCLI.auditBuf),
	})
	if err != nil {
		t.Fatalf("NewServer with CLI-only TrustedProxies: %v", err)
	}
	tokCLI, _, _ := completeOAuthFlow(t, hCLI.httpClient, hCLI.ts.URL, hCLI.ts.URL+"/mcp", "mcp:read", "idp-alice")
	hCLI.auditBuf.mu.Lock()
	hCLI.auditBuf.buf.Reset()
	hCLI.auditBuf.mu.Unlock()

	reqCLIMCP := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":3,"method":"tools/list"}`))
	reqCLIMCP.RemoteAddr = "10.20.30.40:4444"
	reqCLIMCP.Header.Set("Authorization", "Bearer "+tokCLI)
	reqCLIMCP.Header.Set("Content-Type", "application/json")
	reqCLIMCP.Header.Set("X-Forwarded-For", "203.0.113.77")
	recCLIMCP := httptest.NewRecorder()
	cliSrv.Handler().ServeHTTP(recCLIMCP, reqCLIMCP)
	if recCLIMCP.Code != http.StatusOK {
		t.Fatalf("CLI trusted proxy /mcp failed: %d", recCLIMCP.Code)
	}

	reqCLIOAuth := httptest.NewRequest(http.MethodGet, "/.well-known/oauth-authorization-server", nil)
	reqCLIOAuth.RemoteAddr = "10.20.30.40:4445"
	reqCLIOAuth.Header.Set("X-Forwarded-For", "203.0.113.78")
	recCLIOAuth := httptest.NewRecorder()
	cliSrv.Handler().ServeHTTP(recCLIOAuth, reqCLIOAuth)
	if recCLIOAuth.Code != http.StatusOK {
		t.Fatalf("CLI trusted proxy oauth metadata failed: %d", recCLIOAuth.Code)
	}
	cliLogs := hCLI.auditBuf.String()
	if !strings.Contains(cliLogs, `"client_ip":"203.0.113.77"`) || !strings.Contains(cliLogs, `"client_ip":"203.0.113.78"`) {
		t.Fatalf("expected CLI-only trusted proxy client_ips in audit logs, got:\n%s", cliLogs)
	}

	// Verify AuditLogger scrubs all sensitive keys and substrings directly.
	var buf bytes.Buffer
	al := NewAuditLogger(&buf)
	al.Log(AuditEvent{
		Event:  "oauth_token",
		Path:   "/callback?code=raw-auth-code&token=raw-tok&state=xyz&safe=1",
		Detail: "header Authorization Bearer super-secret-jwt-value and session_token=raw-sess",
		Extra: map[string]any{
			"client_secret": "raw-client-secret",
			"code_verifier": "raw-pkce-verifier",
			"session_token": "raw-session-token",
			"safe_count":    3,
		},
	})
	scrubbed := buf.String()
	for _, leaked := range []string{"raw-auth-code", "raw-tok", "super-secret-jwt-value", "raw-sess", "raw-client-secret", "raw-pkce-verifier", "raw-session-token"} {
		if strings.Contains(scrubbed, leaked) {
			t.Fatalf("AuditLogger failed to scrub %q in %s", leaked, scrubbed)
		}
	}
	if !strings.Contains(scrubbed, "[REDACTED]") || !strings.Contains(scrubbed, `"safe_count":3`) {
		t.Fatalf("unexpected scrubbed audit JSON: %s", scrubbed)
	}
}

func TestRelayMCPHandler_ProfileFilteringAndToolsListChangedSSE(t *testing.T) {
	t.Setenv(mcp.EnvMCPProfile, mcp.MCPProfileVerifier)
	users := []UserRule{{
		ID:       "alice",
		Provider: "mock-oidc",
		Sub:      "sub-alice",
		Scopes:   []string{ScopeRead, ScopeCoord},
		Peers:    []string{"alpha"},
	}}
	h := newRelayTestHarness(t, users, nil, true, time.Second)
	tok, _, _ := completeOAuthFlow(t, h.httpClient, h.ts.URL, h.ts.URL+"/mcp", "mcp:read mcp:coord", "idp-alice")

	// 1. Initialize creates session and advertises tools.listChanged=true.
	initReq, _ := http.NewRequest(http.MethodPost, h.ts.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"initialize"}`))
	initReq.Header.Set("Authorization", "Bearer "+tok)
	initReq.Header.Set("Content-Type", "application/json")
	initResp, err := h.httpClient.Do(initReq)
	if err != nil {
		t.Fatalf("initialize: %v", err)
	}
	initBody, _ := io.ReadAll(initResp.Body)
	initResp.Body.Close()
	if initResp.StatusCode != http.StatusOK || !strings.Contains(string(initBody), `"listChanged":true`) {
		t.Fatalf("initialize status=%d body=%s", initResp.StatusCode, initBody)
	}
	sessID := initResp.Header.Get(headerMCPSessionID)
	if sessID == "" {
		t.Fatalf("missing %s", headerMCPSessionID)
	}

	// 2. tools/list honors NECTERE_MCP_PROFILE=verifier on top of OAuth scopes.
	listReq, _ := http.NewRequest(http.MethodPost, h.ts.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`))
	listReq.Header.Set("Authorization", "Bearer "+tok)
	listReq.Header.Set("Content-Type", "application/json")
	listReq.Header.Set(headerMCPSessionID, sessID)
	listResp, err := h.httpClient.Do(listReq)
	if err != nil {
		t.Fatalf("tools/list: %v", err)
	}
	listBody, _ := io.ReadAll(listResp.Body)
	listResp.Body.Close()
	if listResp.StatusCode != http.StatusOK {
		t.Fatalf("tools/list status=%d body=%s", listResp.StatusCode, listBody)
	}
	if !strings.Contains(string(listBody), `"nex_witness_review"`) || strings.Contains(string(listBody), `"nex_work_report"`) {
		t.Fatalf("expected verifier profile filtered tools, got: %s", listBody)
	}

	// 3. Per-request X-Nectere-MCP-Profile=worker overrides env profile.
	wReq, _ := http.NewRequest(http.MethodPost, h.ts.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":3,"method":"tools/list"}`))
	wReq.Header.Set("Authorization", "Bearer "+tok)
	wReq.Header.Set("Content-Type", "application/json")
	wReq.Header.Set(headerMCPSessionID, sessID)
	wReq.Header.Set(headerMCPProfile, mcp.MCPProfileWorker)
	wResp, err := h.httpClient.Do(wReq)
	if err != nil {
		t.Fatalf("worker tools/list: %v", err)
	}
	wBody, _ := io.ReadAll(wResp.Body)
	wResp.Body.Close()
	if !strings.Contains(string(wBody), `"nex_work_report"`) || strings.Contains(string(wBody), `"nex_witness_review"`) {
		t.Fatalf("expected worker profile tools with header override, got: %s", wBody)
	}

	// 4. Open SSE stream and verify SetToolProfile emits notifications/tools/list_changed.
	sseCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, h.ts.URL+"/mcp", nil)
	sseReq.Header.Set("Authorization", "Bearer "+tok)
	sseReq.Header.Set("Accept", "text/event-stream")
	sseReq.Header.Set(headerMCPSessionID, sessID)
	sseResp, err := h.httpClient.Do(sseReq)
	if err != nil {
		t.Fatalf("GET /mcp SSE: %v", err)
	}
	defer sseResp.Body.Close()

	br := bufio.NewReader(sseResp.Body)
	if _, err := br.ReadString('\n'); err != nil {
		t.Fatalf("read initial SSE line: %v", err)
	}
	if !h.srv.mcp.SetToolProfile(mcp.MCPProfileWorker) {
		t.Fatalf("expected SetToolProfile(worker) to report changed=true")
	}

	foundNotif := false
	for i := 0; i < 10; i++ {
		line, rErr := br.ReadString('\n')
		if strings.Contains(line, `"method":"notifications/tools/list_changed"`) {
			foundNotif = true
			break
		}
		if rErr != nil {
			break
		}
	}
	if !foundNotif {
		t.Fatalf("expected notifications/tools/list_changed over relay SSE stream")
	}
}

func TestGETMCPSSEMonotonicIDsAndLastEventIDReplay(t *testing.T) {
	users := []UserRule{{
		ID:       "alice",
		Provider: "mock-oidc",
		Sub:      "sub-alice",
		Scopes:   []string{ScopeRead, ScopeCoord},
		Peers:    []string{"alpha"},
	}}
	h := newRelayTestHarness(t, users, nil, true, time.Second)

	tok, _, _ := completeOAuthFlow(t, h.httpClient, h.ts.URL, h.ts.URL+"/peers/alpha/mcp", "mcp:read mcp:coord", "idp-alice")
	initResp, _ := doMCPPost(t, h.httpClient, h.ts.URL+"/peers/alpha/mcp", tok, "", mcpProtocolVersion20250618, "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize",
	})
	sessID := initResp.Header.Get(headerMCPSessionID)
	expectedConv := RelayConvID("alice", sessID)

	type sseFrame struct {
		id   uint64
		data string
	}
	openSSE := func(lastEventID string) (*http.Response, <-chan sseFrame, context.CancelFunc) {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.ts.URL+"/peers/alpha/mcp", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set(headerMCPSessionID, sessID)
		req.Header.Set("Accept", "text/event-stream")
		if lastEventID != "" {
			req.Header.Set("Last-Event-ID", lastEventID)
		}
		resp, err := h.httpClient.Do(req)
		if err != nil {
			cancel()
			t.Fatalf("GET SSE failed: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			cancel()
			t.Fatalf("unexpected SSE status: %d", resp.StatusCode)
		}
		frames := make(chan sseFrame, 32)
		go func() {
			defer close(frames)
			sc := bufio.NewScanner(resp.Body)
			var curID uint64
			for sc.Scan() {
				line := sc.Text()
				if strings.HasPrefix(line, "id: ") {
					id, err := strconv.ParseUint(strings.TrimSpace(strings.TrimPrefix(line, "id: ")), 10, 64)
					if err == nil {
						curID = id
					}
				} else if strings.HasPrefix(line, "data: ") {
					frames <- sseFrame{id: curID, data: strings.TrimPrefix(line, "data: ")}
					curID = 0
				}
			}
		}()
		return resp, frames, cancel
	}
	nextFrame := func(ch <-chan sseFrame) sseFrame {
		t.Helper()
		select {
		case f, ok := <-ch:
			if !ok {
				t.Fatalf("SSE stream closed unexpectedly")
			}
			return f
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for SSE frame")
			return sseFrame{}
		}
	}

	// 1. Connect stream 1 and emit wake from swarm-A with high board seq (42).
	resp1, frames1, cancel1 := openSSE("")
	if err := h.op.emitWake(context.Background(), "alpha", swarm.MemberWakeNotification{
		SwarmID:      "swm-a",
		MemberName:   "alice",
		ConvID:       expectedConv,
		Peer:         "alpha",
		HostKind:     ComlinkHostKind,
		Seq:          42,
		Reason:       "board_post",
		ActionPrompt: "wake-1",
	}); err != nil {
		t.Fatalf("emitWake 1: %v", err)
	}
	f1 := nextFrame(frames1)
	if f1.id != 1 {
		t.Fatalf("expected monotonic SSE id=1 (not board seq 42), got id=%d data=%s", f1.id, f1.data)
	}
	if !strings.Contains(f1.data, `"swm-a"`) || !strings.Contains(f1.data, `"seq":42`) {
		t.Fatalf("expected board seq 42 preserved in payload, got: %s", f1.data)
	}

	// 2. Disconnect stream 1; emit wakes from swarm-B (seq 3) and swarm-C (seq 100)
	// plus a tools/list_changed notification during the disconnect gap.
	cancel1()
	resp1.Body.Close()

	if err := h.op.emitWake(context.Background(), "alpha", swarm.MemberWakeNotification{
		SwarmID:      "swm-b",
		MemberName:   "alice",
		ConvID:       expectedConv,
		Peer:         "alpha",
		HostKind:     ComlinkHostKind,
		Seq:          3,
		Reason:       "board_post",
		ActionPrompt: "wake-2",
	}); err != nil {
		t.Fatalf("emitWake 2: %v", err)
	}
	if err := h.op.emitWake(context.Background(), "alpha", swarm.MemberWakeNotification{
		SwarmID:      "swm-c",
		MemberName:   "alice",
		ConvID:       expectedConv,
		Peer:         "alpha",
		HostKind:     ComlinkHostKind,
		Seq:          100,
		Reason:       "board_post",
		ActionPrompt: "wake-3",
	}); err != nil {
		t.Fatalf("emitWake 3: %v", err)
	}
	// Wait briefly for the async Comlink wake frames to be pumped into the session replay buffer.
	deadline := time.Now().Add(2 * time.Second)
	for {
		h.srv.mcp.sessMu.RLock()
		s := h.srv.mcp.sessions[sessID]
		h.srv.mcp.sessMu.RUnlock()
		s.streamMu.Lock()
		n := len(s.replay)
		s.streamMu.Unlock()
		if n >= 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for session replay buffer to record 3 wakes, got %d", n)
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.srv.mcp.NotifyToolsListChanged()

	// 3. Reconnect with Last-Event-ID: 1 and verify events 2, 3, 4 are replayed in monotonic order.
	resp2, frames2, cancel2 := openSSE("1")
	defer func() {
		cancel2()
		resp2.Body.Close()
	}()

	f2 := nextFrame(frames2)
	f3 := nextFrame(frames2)
	f4 := nextFrame(frames2)
	if f2.id != 2 || f3.id != 3 || f4.id != 4 {
		t.Fatalf("expected strictly monotonic replayed SSE IDs 2,3,4; got %d,%d,%d", f2.id, f3.id, f4.id)
	}
	if !strings.Contains(f2.data, `"swm-b"`) || !strings.Contains(f2.data, `"seq":3`) {
		t.Fatalf("unexpected frame 2: %s", f2.data)
	}
	if !strings.Contains(f3.data, `"swm-c"`) || !strings.Contains(f3.data, `"seq":100`) {
		t.Fatalf("unexpected frame 3: %s", f3.data)
	}
	if !strings.Contains(f4.data, `"notifications/tools/list_changed"`) {
		t.Fatalf("unexpected frame 4: %s", f4.data)
	}

	// 4. Live wake after replay continues monotonic numbering at id=5.
	if err := h.op.emitWake(context.Background(), "alpha", swarm.MemberWakeNotification{
		SwarmID:      "swm-a",
		MemberName:   "alice",
		ConvID:       expectedConv,
		Peer:         "alpha",
		HostKind:     ComlinkHostKind,
		Seq:          1,
		Reason:       "board_post",
		ActionPrompt: "wake-5",
	}); err != nil {
		t.Fatalf("emitWake 5: %v", err)
	}
	f5 := nextFrame(frames2)
	if f5.id != 5 || !strings.Contains(f5.data, `"wake-5"`) || !strings.Contains(f5.data, `"seq":1`) {
		t.Fatalf("unexpected live frame 5: id=%d data=%s", f5.id, f5.data)
	}
}

func TestMCPSessionBoundedReplayEviction(t *testing.T) {
	sess := &mcpSession{ID: "sess-bound", maxReplay: 3}
	for i := uint64(1); i <= 5; i++ {
		sess.publishEvent(sseEvent{ID: i, Data: []byte(fmt.Sprintf(`{"n":%d}`, i))})
	}
	subID, _, replay, ok := sess.attachStream(func() {}, 1, true)
	if !ok {
		t.Fatalf("expected attachStream to succeed")
	}
	defer sess.detachStream(subID)
	if len(replay) != 3 {
		t.Fatalf("expected bounded replay of 3 events, got %d", len(replay))
	}
	for i, wantID := range []uint64{3, 4, 5} {
		if replay[i].ID != wantID {
			t.Fatalf("replay[%d].ID = %d, want %d", i, replay[i].ID, wantID)
		}
	}
	// Reconnecting at the latest ID replays nothing.
	subID2, _, none, ok := sess.attachStream(func() {}, 5, true)
	if !ok {
		t.Fatalf("expected attachStream 2 to succeed")
	}
	defer sess.detachStream(subID2)
	if len(none) != 0 {
		t.Fatalf("expected 0 replayed events after latest ID, got %d", len(none))
	}
}
