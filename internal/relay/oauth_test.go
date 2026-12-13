package relay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeIdentityProvider struct {
	id          string
	displayName string
	typ         string
	identityFn  func(code, nonce string) (VerifiedIdentity, error)
}

func (f *fakeIdentityProvider) ID() string          { return f.id }
func (f *fakeIdentityProvider) DisplayName() string { return f.displayName }
func (f *fakeIdentityProvider) Type() string        { return f.typ }
func (f *fakeIdentityProvider) AuthCodeURL(_ context.Context, state, nonce, _, redirectURI string) (string, error) {
	u := url.URL{Scheme: "https", Host: "idp.example.test", Path: "/auth"}
	q := u.Query()
	q.Set("state", state)
	q.Set("nonce", nonce)
	q.Set("redirect_uri", redirectURI)
	u.RawQuery = q.Encode()
	return u.String(), nil
}
func (f *fakeIdentityProvider) ExchangeAndVerify(_ context.Context, code, nonce, _, _ string) (VerifiedIdentity, error) {
	return f.identityFn(code, nonce)
}

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock(t time.Time) *testClock {
	return &testClock{now: t.UTC()}
}
func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}
func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func pkcePair(verifier string) (string, string) {
	sum := sha256.Sum256([]byte(verifier))
	return verifier, base64.RawURLEncoding.EncodeToString(sum[:])
}

func mustOpenTestStore(t *testing.T, clk *testClock) (*Store, string) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "relay.db")
	st, err := OpenStore(dbPath, WithStoreClock(clk.Now))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st, dbPath
}

func TestStore_WAL0600_LRU256_Attachments_AndPruning(t *testing.T) {
	clk := newTestClock(time.Unix(1750000000, 0))
	st, dbPath := mustOpenTestStore(t, clk)
	ctx := context.Background()

	info, err := os.Stat(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("sqlite file perm = %04o, want 0600", perm)
	}
	mode, err := st.JournalMode(ctx)
	if err != nil || mode != "wal" {
		t.Fatalf("journal_mode = %q err=%v, want wal", mode, err)
	}
	busyMS, err := st.BusyTimeout(ctx)
	if err != nil || busyMS != 5000 {
		t.Fatalf("busy_timeout = %d err=%v, want 5000", busyMS, err)
	}

	// 1. Verify 256-client cap with LRU eviction.
	for i := 1; i <= MaxOAuthClients; i++ {
		clk.Advance(time.Millisecond)
		if _, err := st.CreateClient(ctx, OAuthClient{
			ClientID:                fmt.Sprintf("cid-%03d", i),
			RedirectURIs:            []string{"https://claude.ai/api/mcp/auth_callback"},
			GrantTypes:              []string{"authorization_code"},
			ResponseTypes:           []string{"code"},
			TokenEndpointAuthMethod: "none",
		}); err != nil {
			t.Fatalf("CreateClient %d: %v", i, err)
		}
	}
	// Touch cid-001 so it becomes MRU and cid-002 becomes LRU.
	clk.Advance(time.Millisecond)
	if _, ok, err := st.GetClient(ctx, "cid-001", true); err != nil || !ok {
		t.Fatalf("GetClient cid-001 failed: ok=%v err=%v", ok, err)
	}
	// Insert 257th client -> cap remains 256, cid-001 survives, cid-002 evicted.
	clk.Advance(time.Millisecond)
	if _, err := st.CreateClient(ctx, OAuthClient{
		ClientID:                "cid-257",
		RedirectURIs:            []string{"https://claude.ai/api/mcp/auth_callback"},
		GrantTypes:              []string{"authorization_code"},
		ResponseTypes:           []string{"code"},
		TokenEndpointAuthMethod: "none",
	}); err != nil {
		t.Fatal(err)
	}
	cnt, err := st.CountClients(ctx)
	if err != nil || cnt != MaxOAuthClients {
		t.Fatalf("CountClients = %d err=%v, want %d", cnt, err, MaxOAuthClients)
	}
	if _, ok, _ := st.GetClient(ctx, "cid-001", false); !ok {
		t.Fatal("expected touched MRU client cid-001 to survive eviction")
	}
	if _, ok, _ := st.GetClient(ctx, "cid-002", false); ok {
		t.Fatal("expected LRU client cid-002 to be evicted")
	}

	// 2. Verify swarm_attachments CRUD & expiry.
	if err := st.UpsertSwarmAttachment(ctx, SwarmAttachment{
		UserID:       "u1",
		Peer:         "peer-a",
		SwarmID:      "swm-1",
		MemberName:   "ext-alice",
		Role:         "coordinator",
		ConvID:       "conv-1",
		SessionToken: "sess-abc",
		ExpiresAt:    clk.Now().Add(5 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	att, ok, err := st.GetSwarmAttachment(ctx, "u1", "peer-a", "swm-1")
	if err != nil || !ok || att.MemberName != "ext-alice" || att.SessionToken != "sess-abc" {
		t.Fatalf("unexpected attachment: ok=%v err=%v att=%+v", ok, err, att)
	}
	list, err := st.ListSwarmAttachments(ctx, "u1", "peer-a")
	if err != nil || len(list) != 1 {
		t.Fatalf("ListSwarmAttachments: len=%d err=%v", len(list), err)
	}

	// 3. Verify hashed storage (no raw tx/cookie/csrf/code/tokens in SQLite).
	txSec, err := st.CreateAuthTransaction(ctx, CreateAuthTxParams{
		ClientID:            "cid-001",
		RedirectURI:         "https://claude.ai/api/mcp/auth_callback",
		CodeChallenge:       "challenge_placeholder_01234567890123456789012",
		CodeChallengeMethod: "S256",
	})
	if err != nil {
		t.Fatal(err)
	}
	rawCode, _, err := st.IssueAuthCode(ctx, IssueAuthCodeParams{
		ClientID:            "cid-001",
		RedirectURI:         "https://claude.ai/api/mcp/auth_callback",
		Resource:            "https://relay.example.com/mcp",
		Scopes:              []string{ScopeRead},
		CodeChallenge:       "challenge_placeholder_01234567890123456789012",
		CodeChallengeMethod: "S256",
		UserID:              "u1",
		Identity:            VerifiedIdentity{Provider: "google", Subject: "s1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var rawRowDump string
	if err := st.readDB.QueryRowContext(ctx, `SELECT tx_hash || '|' || cookie_hash || '|' || csrf_hash FROM auth_transactions LIMIT 1`).Scan(&rawRowDump); err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{txSec.TxID, txSec.CookieToken, txSec.CSRFToken} {
		if strings.Contains(rawRowDump, secret) {
			t.Fatalf("plaintext secret leaked in auth_transactions")
		}
	}
	var dbCodeHash string
	if err := st.readDB.QueryRowContext(ctx, `SELECT code_hash FROM auth_codes LIMIT 1`).Scan(&dbCodeHash); err != nil {
		t.Fatal(err)
	}
	if dbCodeHash == rawCode || dbCodeHash != hashSecret(rawCode) {
		t.Fatalf("auth code must be stored as sha256 hash")
	}

	// 4. Expired-row pruning across tables.
	clk.Advance(15 * time.Minute)
	stats, err := st.PruneExpired(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stats.AuthTransactions != 1 || stats.AuthCodes != 1 || stats.SwarmAttachments != 1 {
		t.Fatalf("unexpected PruneStats: %+v", stats)
	}
	if _, ok, _ := st.GetSwarmAttachment(ctx, "u1", "peer-a", "swm-1"); ok {
		t.Fatal("expired attachment should no longer be returned")
	}
}

func newTestRelayEnv(t *testing.T, extraYAML string, rateLimit int) (*OAuthHandler, *PolicyStore, *Store, *testClock, *fakeIdentityProvider) {
	t.Helper()
	clk := newTestClock(time.Unix(1750000000, 0))
	st, _ := mustOpenTestStore(t, clk)

	dir := t.TempDir()
	cfgYAML := fmt.Sprintf(`
public_url: https://relay.example.com
%s
providers:
  oidc:
    - id: google
      display_name: Google
      issuer: https://accounts.google.com
      client_id: g-cid
      client_secret: g-sec
users:
  - id: alice
    provider: google
    sub: sub-alice
    email: alice@example.com
    scopes: [mcp:read, mcp:coord]
    peers: [peer-alpha]
  - id: bob-read
    provider: google
    sub: sub-bob
    scopes: [mcp:read]
    peers: [peer-beta]
`, extraYAML)
	cfgPath := writeTempConfigFile(t, dir, "relay.yaml", cfgYAML, 0o600)
	ps, _, err := NewPolicyStore(cfgPath)
	if err != nil {
		t.Fatalf("NewPolicyStore: %v", err)
	}

	fake := &fakeIdentityProvider{
		id:          "google",
		displayName: "Google",
		typ:         "oidc",
		identityFn: func(code, _ string) (VerifiedIdentity, error) {
			switch code {
			case "code-alice":
				return VerifiedIdentity{Provider: "google", Subject: "sub-alice", Email: "alice@example.com", EmailVerified: true}, nil
			case "code-bob":
				return VerifiedIdentity{Provider: "google", Subject: "sub-bob", Email: "bob@example.com", EmailVerified: true}, nil
			case "code-stranger":
				return VerifiedIdentity{Provider: "google", Subject: "sub-stranger", Email: "stranger@example.com", EmailVerified: true}, nil
			default:
				return VerifiedIdentity{}, errors.New("bad code")
			}
		},
	}

	h, err := NewOAuthHandler(OAuthHandlerConfig{
		Policy:             ps,
		Store:              st,
		Providers:          map[string]IdentityProvider{"google": fake},
		ProviderOrder:      []string{"google"},
		RegisterRateLimit:  rateLimit,
		RegisterRateWindow: time.Minute,
		Now:                clk.Now,
	})
	if err != nil {
		t.Fatalf("NewOAuthHandler: %v", err)
	}
	return h, ps, st, clk, fake
}

func doReq(h http.Handler, req *http.Request) *httptest.ResponseRecorder {
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func registerTestClient(t *testing.T, h *OAuthHandler, authMethod, redirectURI string) (clientID, clientSecret string) {
	t.Helper()
	payload, _ := json.Marshal(map[string]any{
		"client_name":                "Claude Desktop Test",
		"redirect_uris":              []string{redirectURI},
		"token_endpoint_auth_method": authMethod,
	})
	req := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/register", bytes.NewReader(payload))
	req.RemoteAddr = "198.51.100.10:42000"
	rr := doReq(h, req)
	if rr.Code != http.StatusCreated {
		t.Fatalf("POST /oauth/register status=%d body=%s", rr.Code, rr.Body.String())
	}
	var resp struct {
		ClientID     string `json:"client_id"`
		ClientSecret string `json:"client_secret"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	return resp.ClientID, resp.ClientSecret
}

func TestOAuth_MetadataAndDCRAndRateLimit(t *testing.T) {
	h, _, _, clk, _ := newTestRelayEnv(t, "allow_loopback_redirects: false", 2)

	// RFC 9728 endpoints.
	for _, tc := range []struct {
		path     string
		wantRes  string
		wantCode int
	}{
		{"/.well-known/oauth-protected-resource", "https://relay.example.com/mcp", http.StatusOK},
		{"/.well-known/oauth-protected-resource/mcp", "https://relay.example.com/mcp", http.StatusOK},
		{"/.well-known/oauth-protected-resource/peers/peer-alpha/mcp", "https://relay.example.com/peers/peer-alpha/mcp", http.StatusOK},
		{"/.well-known/oauth-protected-resource/peers/bad!peer/mcp", "", http.StatusBadRequest},
	} {
		rr := doReq(h, httptest.NewRequest(http.MethodGet, "https://relay.example.com"+tc.path, nil))
		if rr.Code != tc.wantCode {
			t.Fatalf("GET %s = %d, want %d (body=%s)", tc.path, rr.Code, tc.wantCode, rr.Body.String())
		}
		if tc.wantCode == http.StatusOK {
			var doc map[string]any
			if err := json.Unmarshal(rr.Body.Bytes(), &doc); err != nil {
				t.Fatal(err)
			}
			if doc["resource"] != tc.wantRes {
				t.Fatalf("GET %s resource=%v want %q", tc.path, doc["resource"], tc.wantRes)
			}
		}
	}

	// RFC 8414 metadata.
	rr := doReq(h, httptest.NewRequest(http.MethodGet, "https://relay.example.com/.well-known/oauth-authorization-server", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("RFC 8414 status=%d", rr.Code)
	}
	var asMeta map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &asMeta); err != nil {
		t.Fatal(err)
	}
	if v, ok := asMeta["client_id_metadata_document_supported"].(bool); !ok || v {
		t.Fatalf("expected client_id_metadata_document_supported=false, got %v", asMeta["client_id_metadata_document_supported"])
	}

	// DCR redirect allowlist rejections.
	for i, badRedir := range []string{
		"https://evil.example.com/cb",
		"https://claude.ai/api/mcp/auth_callback#frag",
		"http://127.0.0.1:8080/cb",
	} {
		body, _ := json.Marshal(map[string]any{"redirect_uris": []string{badRedir}, "token_endpoint_auth_method": "none"})
		req := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/register", bytes.NewReader(body))
		req.RemoteAddr = fmt.Sprintf("198.51.100.%d:1000", 20+i)
		if res := doReq(h, req); res.Code != http.StatusBadRequest {
			t.Fatalf("DCR should reject redirect %q, got %d", badRedir, res.Code)
		}
	}

	// Default Claude allowlist + IP rate limit (limit=2 per minute).
	for i := 0; i < 2; i++ {
		cid, sec := registerTestClient(t, h, "client_secret_post", "https://claude.com/api/mcp/auth_callback")
		if cid == "" || sec == "" {
			t.Fatal("expected client_id and client_secret")
		}
	}
	body, _ := json.Marshal(map[string]any{"redirect_uris": []string{"https://claude.ai/api/mcp/auth_callback"}, "token_endpoint_auth_method": "none"})
	rateReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/register", bytes.NewReader(body))
	rateReq.RemoteAddr = "198.51.100.10:42000"
	if res := doReq(h, rateReq); res.Code != http.StatusTooManyRequests || res.Header().Get("Retry-After") == "" {
		t.Fatalf("expected 429 Too Many Requests with Retry-After, got %d hdr=%q", res.Code, res.Header().Get("Retry-After"))
	}
	clk.Advance(61 * time.Second)
	_, _ = registerTestClient(t, h, "none", "https://claude.ai/api/mcp/auth_callback")
}

func TestOAuth_OptInLoopbackRedirectAndInsecureDevCookie(t *testing.T) {
	clk := newTestClock(time.Unix(1750000000, 0))
	st, _ := mustOpenTestStore(t, clk)
	ps, _, err := NewStaticPolicyStore(&Config{
		PublicURL:              "http://127.0.0.1:8443",
		InsecureDevLoopback:    true,
		AllowLoopbackRedirects: true,
		Providers: ProvidersCfg{
			GitHub: &GitHubProviderCfg{ClientID: "c", ClientSecret: "s"},
		},
		Users: []UserRule{{Sub: "1", Scopes: []string{ScopeRead}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	h, err := NewOAuthHandler(OAuthHandlerConfig{
		Policy:    ps,
		Store:     st,
		Providers: map[string]IdentityProvider{"github": &fakeIdentityProvider{id: "github", displayName: "GitHub", typ: "github"}},
		Now:       clk.Now,
	})
	if err != nil {
		t.Fatal(err)
	}

	cid, _ := registerTestClient(t, h, "none", "http://127.0.0.1:9999/cb")
	_, challenge := pkcePair("verifier-01234567890123456789012345678901234567890")
	authReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8443/oauth/authorize?"+url.Values{
		"response_type":         {"code"},
		"client_id":             {cid},
		"redirect_uri":          {"http://127.0.0.1:9999/cb"},
		"code_challenge":        {challenge},
		"code_challenge_method": {"S256"},
		"state":                 {"st1"},
	}.Encode(), nil)
	rr := doReq(h, authReq)
	if rr.Code != http.StatusOK {
		t.Fatalf("authorize status=%d body=%s", rr.Code, rr.Body.String())
	}
	cookies := rr.Result().Cookies()
	if len(cookies) != 1 || cookies[0].Name != devTxCookieName || cookies[0].Secure {
		t.Fatalf("expected non-Secure nectere_tx cookie in insecureDevLoopback, got %+v", cookies)
	}
}

var (
	reLoginHref  = regexp.MustCompile(`href="(/oauth/login/[^"]+)"`)
	reTxInput    = regexp.MustCompile(`<input type="hidden" name="tx" value="([^"]+)">`)
	reCSRFInput  = regexp.MustCompile(`<input type="hidden" name="csrf_token" value="([^"]+)">`)
	reScriptAttr = regexp.MustCompile(`(?i)<script|\son[a-z]+\s*=|javascript:`)
)

func runInteractiveAuthFlow(
	t *testing.T,
	h *OAuthHandler,
	clientID, redirectURI, resource, scope, verifier, upstreamCode string,
	consentScopes []string,
) (authCode string) {
	t.Helper()
	_, challenge := pkcePair(verifier)
	q := url.Values{
		"response_type":         {"code"},
		"client_id":             {clientID},
		"redirect_uri":          {redirectURI},
		"code_challenge":        {challenge},
		"code_challenge_method": {"S256"},
		"state":                 {"client-state-123"},
	}
	if resource != "" {
		q.Set("resource", resource)
	}
	if scope != "" {
		q.Set("scope", scope)
	}

	// 1. GET /oauth/authorize -> zero-JS strict-CSP picker + __Host-nectere_tx cookie.
	authRR := doReq(h, httptest.NewRequest(http.MethodGet, "https://relay.example.com/oauth/authorize?"+q.Encode(), nil))
	if authRR.Code != http.StatusOK {
		t.Fatalf("authorize status=%d body=%s", authRR.Code, authRR.Body.String())
	}
	csp := authRR.Header().Get("Content-Security-Policy")
	if !strings.Contains(csp, "script-src 'none'") || !strings.Contains(csp, "default-src 'none'") {
		t.Fatalf("expected strict CSP on picker, got %q", csp)
	}
	if reScriptAttr.MatchString(authRR.Body.String()) {
		t.Fatalf("picker HTML must contain zero JS: %s", authRR.Body.String())
	}
	cookies := authRR.Result().Cookies()
	if len(cookies) != 1 || cookies[0].Name != prodTxCookieName || !cookies[0].Secure || !cookies[0].HttpOnly || cookies[0].SameSite != http.SameSiteLaxMode {
		t.Fatalf("expected __Host-nectere_tx HttpOnly;Secure;SameSite=Lax cookie, got %+v", cookies)
	}
	txCookie := cookies[0]

	m := reLoginHref.FindStringSubmatch(authRR.Body.String())
	if len(m) != 2 {
		t.Fatalf("missing login link in picker HTML: %s", authRR.Body.String())
	}

	// 2. GET /oauth/login/google -> 302 to upstream IdP.
	loginReq := httptest.NewRequest(http.MethodGet, "https://relay.example.com"+m[1], nil)
	loginReq.AddCookie(txCookie)
	loginRR := doReq(h, loginReq)
	if loginRR.Code != http.StatusFound {
		t.Fatalf("login status=%d body=%s", loginRR.Code, loginRR.Body.String())
	}
	upURL, err := url.Parse(loginRR.Header().Get("Location"))
	if err != nil {
		t.Fatal(err)
	}
	upState := upURL.Query().Get("state")

	// 3. GET /oauth/callback/google -> zero-JS strict-CSP consent HTML.
	cbURL := "https://relay.example.com/oauth/callback/google?" + url.Values{"code": {upstreamCode}, "state": {upState}}.Encode()
	cbReq := httptest.NewRequest(http.MethodGet, cbURL, nil)
	cbReq.AddCookie(txCookie)
	cbRR := doReq(h, cbReq)
	if cbRR.Code != http.StatusOK {
		t.Fatalf("callback status=%d body=%s", cbRR.Code, cbRR.Body.String())
	}
	if csp := cbRR.Header().Get("Content-Security-Policy"); !strings.Contains(csp, "script-src 'none'") {
		t.Fatalf("expected strict CSP on consent HTML, got %q", csp)
	}
	if reScriptAttr.MatchString(cbRR.Body.String()) {
		t.Fatalf("consent HTML must contain zero JS")
	}

	txMatch := reTxInput.FindStringSubmatch(cbRR.Body.String())
	csrfMatch := reCSRFInput.FindStringSubmatch(cbRR.Body.String())
	if len(txMatch) != 2 || len(csrfMatch) != 2 {
		t.Fatalf("missing tx or csrf_token in consent HTML: %s", cbRR.Body.String())
	}

	// 4. POST /oauth/consent -> 302 to redirect_uri?code=...&state=...
	form := url.Values{
		"tx":         {txMatch[1]},
		"csrf_token": {csrfMatch[1]},
		"decision":   {"approve"},
	}
	for _, sc := range consentScopes {
		form.Add("scope", sc)
	}
	consentReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/consent", strings.NewReader(form.Encode()))
	consentReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	consentReq.AddCookie(txCookie)
	consentRR := doReq(h, consentReq)
	if consentRR.Code != http.StatusFound {
		t.Fatalf("consent status=%d body=%s", consentRR.Code, consentRR.Body.String())
	}
	redir, err := url.Parse(consentRR.Header().Get("Location"))
	if err != nil {
		t.Fatal(err)
	}
	if redir.Query().Get("state") != "client-state-123" {
		t.Fatalf("state mismatch on redirect: %s", redir.String())
	}
	return redir.Query().Get("code")
}

func TestOAuth_EndToEnd_ConsentDowngrade_Tokens_Replay_RefreshPolicy_Revoke_Bearer(t *testing.T) {
	h, ps, _, clk, _ := newTestRelayEnv(t, "", 100)

	// Test all 3 client auth methods: client_secret_basic, client_secret_post, none.
	cidBasic, secBasic := registerTestClient(t, h, "client_secret_basic", "https://claude.ai/api/mcp/auth_callback")
	cidPost, secPost := registerTestClient(t, h, "client_secret_post", "https://claude.ai/api/mcp/auth_callback")
	cidNone, _ := registerTestClient(t, h, "none", "https://claude.ai/api/mcp/auth_callback")

	verifier := "test-pkce-verifier-0123456789012345678901234567890123"
	resourceMCP := "https://relay.example.com/mcp"
	resourcePeer := "https://relay.example.com/peers/peer-alpha/mcp"

	// 1. Consent scope downgrade (mcp:coord -> mcp:read) with client_secret_basic.
	code1 := runInteractiveAuthFlow(t, h, cidBasic, "https://claude.ai/api/mcp/auth_callback", resourceMCP, "mcp:read mcp:coord", verifier, "code-alice", []string{ScopeRead})

	// Wrong RFC 8707 resource fails with invalid_target (does NOT consume auth code!).
	badResForm := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code1},
		"redirect_uri":  {"https://claude.ai/api/mcp/auth_callback"},
		"code_verifier": {verifier},
		"resource":      {"https://relay.example.com/peers/other/mcp"},
	}
	badResReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/token", strings.NewReader(badResForm.Encode()))
	badResReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	badResReq.SetBasicAuth(cidBasic, secBasic)
	if res := doReq(h, badResReq); res.Code != http.StatusBadRequest || !strings.Contains(res.Body.String(), "invalid_target") {
		t.Fatalf("expected invalid_target on resource mismatch, got %d %s", res.Code, res.Body.String())
	}

	// Wrong PKCE verifier fails.
	badPKCEForm := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code1},
		"redirect_uri":  {"https://claude.ai/api/mcp/auth_callback"},
		"code_verifier": {"wrong-pkce-verifier-0123456789012345678901234567890"},
		"resource":      {resourceMCP},
	}
	badPKCEReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/token", strings.NewReader(badPKCEForm.Encode()))
	badPKCEReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	badPKCEReq.SetBasicAuth(cidBasic, secBasic)
	if res := doReq(h, badPKCEReq); res.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on wrong PKCE verifier, got %d", res.Code)
	}

	// Valid exchange with exact resource & PKCE -> Cache-Control: no-store + opaque tokens.
	tokForm := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code1},
		"redirect_uri":  {"https://claude.ai/api/mcp/auth_callback"},
		"code_verifier": {verifier},
		"resource":      {resourceMCP},
	}
	tokReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/token", strings.NewReader(tokForm.Encode()))
	tokReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	tokReq.SetBasicAuth(cidBasic, secBasic)
	tokRR := doReq(h, tokReq)
	if tokRR.Code != http.StatusOK {
		t.Fatalf("token exchange status=%d body=%s", tokRR.Code, tokRR.Body.String())
	}
	if tokRR.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("expected Cache-Control: no-store, got %q", tokRR.Header().Get("Cache-Control"))
	}
	var tok1 struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		Scope        string `json:"scope"`
	}
	if err := json.Unmarshal(tokRR.Body.Bytes(), &tok1); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(tok1.AccessToken, AccessTokenPrefix) || !strings.HasPrefix(tok1.RefreshToken, RefreshTokenPrefix) {
		t.Fatalf("unexpected opaque token prefixes: at=%q rt=%q", tok1.AccessToken, tok1.RefreshToken)
	}
	if tok1.Scope != ScopeRead {
		t.Fatalf("expected downgraded scope mcp:read, got %q", tok1.Scope)
	}

	// AuthenticateBearer on /mcp succeeds, /peers/peer-alpha/mcp fails (resource mismatch!).
	mcpReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/mcp", nil)
	mcpReq.Header.Set("Authorization", "Bearer "+tok1.AccessToken)
	actx, aErr := h.AuthenticateBearer(mcpReq)
	if aErr != nil {
		t.Fatalf("AuthenticateBearer /mcp failed: %v", aErr)
	}
	if actx.UserID != "alice" || actx.HasScope(ScopeCoord) || !actx.HasScope(ScopeRead) {
		t.Fatalf("unexpected AuthContext: %+v", actx)
	}
	wrongPeerReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/peers/peer-alpha/mcp", nil)
	wrongPeerReq.Header.Set("Authorization", "Bearer "+tok1.AccessToken)
	if _, err := h.AuthenticateBearer(wrongPeerReq); err == nil {
		t.Fatal("token minted for /mcp must fail AuthenticateBearer on /peers/peer-alpha/mcp")
	}

	// Auth code REPLAY revokes the entire token family (invalidating AT1 and RT1!).
	replayReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/token", strings.NewReader(tokForm.Encode()))
	replayReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	replayReq.SetBasicAuth(cidBasic, secBasic)
	if res := doReq(h, replayReq); res.Code != http.StatusBadRequest {
		t.Fatalf("auth code replay must fail, got %d", res.Code)
	}
	if _, err := h.AuthenticateBearer(mcpReq); err == nil {
		t.Fatal("AT1 must be revoked after auth code replay")
	}
	rtAfterReplay := url.Values{"grant_type": {"refresh_token"}, "refresh_token": {tok1.RefreshToken}}
	rtReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/token", strings.NewReader(rtAfterReplay.Encode()))
	rtReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rtReq.SetBasicAuth(cidBasic, secBasic)
	if res := doReq(h, rtReq); res.Code != http.StatusBadRequest {
		t.Fatalf("RT1 must be revoked after auth code replay, got %d", res.Code)
	}

	// 2. Refresh rotation, replay family revocation, non-widening, and live PolicyStore re-check (client_secret_post).
	code2 := runInteractiveAuthFlow(t, h, cidPost, "https://claude.ai/api/mcp/auth_callback", resourcePeer, "mcp:read mcp:coord", verifier, "code-alice", []string{ScopeRead, ScopeCoord})
	form2 := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code2},
		"redirect_uri":  {"https://claude.ai/api/mcp/auth_callback"},
		"code_verifier": {verifier},
		"resource":      {resourcePeer},
		"client_id":     {cidPost},
		"client_secret": {secPost},
	}
	req2 := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/token", strings.NewReader(form2.Encode()))
	req2.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr2 := doReq(h, req2)
	if rr2.Code != http.StatusOK {
		t.Fatalf("client_secret_post token failed: %d %s", rr2.Code, rr2.Body.String())
	}
	var tok2 struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		Scope        string `json:"scope"`
	}
	_ = json.Unmarshal(rr2.Body.Bytes(), &tok2)

	// Peer authorization check on /peers/{peer}/mcp.
	peerReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/peers/peer-alpha/mcp", nil)
	peerReq.Header.Set("Authorization", "Bearer "+tok2.AccessToken)
	peerCtx, pErr := h.AuthenticateBearer(peerReq)
	if pErr != nil || peerCtx.Peer != "peer-alpha" {
		t.Fatalf("expected peer-alpha AuthContext, got %+v err=%v", peerCtx, pErr)
	}

	// Rotate refresh token once -> succeeds; replaying old RT revokes new AT & new RT!
	rotForm := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {tok2.RefreshToken},
		"client_id":     {cidPost},
		"client_secret": {secPost},
	}
	rotReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/token", strings.NewReader(rotForm.Encode()))
	rotReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rotRR := doReq(h, rotReq)
	if rotRR.Code != http.StatusOK {
		t.Fatalf("refresh rotation failed: %d %s", rotRR.Code, rotRR.Body.String())
	}
	var tok2Rotated struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.Unmarshal(rotRR.Body.Bytes(), &tok2Rotated)

	// Replay rotated RT -> revokes entire family!
	rotReplayReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/token", strings.NewReader(rotForm.Encode()))
	rotReplayReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if res := doReq(h, rotReplayReq); res.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on rotated RT replay, got %d", res.Code)
	}
	checkRevokedReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/peers/peer-alpha/mcp", nil)
	checkRevokedReq.Header.Set("Authorization", "Bearer "+tok2Rotated.AccessToken)
	if _, err := h.AuthenticateBearer(checkRevokedReq); err == nil {
		t.Fatal("rotated AT must be revoked after RT replay")
	}

	// 3. Public client ("none") + RFC 7009 /oauth/revoke + live PolicyStore removal blocks refresh.
	code3 := runInteractiveAuthFlow(t, h, cidNone, "https://claude.ai/api/mcp/auth_callback", resourceMCP, "mcp:read", verifier, "code-bob", []string{ScopeRead})
	form3 := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code3},
		"redirect_uri":  {"https://claude.ai/api/mcp/auth_callback"},
		"code_verifier": {verifier},
		"resource":      {resourceMCP},
		"client_id":     {cidNone},
	}
	req3 := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/token", strings.NewReader(form3.Encode()))
	req3.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr3 := doReq(h, req3)
	if rr3.Code != http.StatusOK {
		t.Fatalf("public client token failed: %d %s", rr3.Code, rr3.Body.String())
	}
	var tok3 struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.Unmarshal(rr3.Body.Bytes(), &tok3)

	// Non-widening scope check on refresh.
	widenForm := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {tok3.RefreshToken},
		"client_id":     {cidNone},
		"scope":         {"mcp:coord"},
	}
	widenReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/token", strings.NewReader(widenForm.Encode()))
	widenReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if res := doReq(h, widenReq); res.Code != http.StatusBadRequest || !strings.Contains(res.Body.String(), "invalid_scope") {
		t.Fatalf("expected invalid_scope on refresh widening, got %d %s", res.Code, res.Body.String())
	}

	// Live PolicyStore reload removing Bob -> refresh fails!
	cfgFile := ps.path
	rawCfg, _ := os.ReadFile(cfgFile)
	onlyAlice := strings.Split(string(rawCfg), "  - id: bob-read")[0]
	if err := os.WriteFile(cfgFile, []byte(onlyAlice), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ps.Reload(); err != nil {
		t.Fatalf("PolicyStore Reload: %v", err)
	}
	bobRefresh := url.Values{
		"grant_type":    {"refresh_token"},
		"refresh_token": {tok3.RefreshToken},
		"client_id":     {cidNone},
	}
	bobRefreshReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/token", strings.NewReader(bobRefresh.Encode()))
	bobRefreshReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if res := doReq(h, bobRefreshReq); res.Code != http.StatusBadRequest {
		t.Fatalf("expected refresh denied for removed user, got %d", res.Code)
	}

	// RFC 7009 revoke on active token + unknown token (returns 200 OK).
	code4 := runInteractiveAuthFlow(t, h, cidNone, "https://claude.ai/api/mcp/auth_callback", resourceMCP, "mcp:read", verifier, "code-alice", []string{ScopeRead})
	form4 := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code4},
		"redirect_uri":  {"https://claude.ai/api/mcp/auth_callback"},
		"code_verifier": {verifier},
		"resource":      {resourceMCP},
		"client_id":     {cidNone},
	}
	req4 := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/token", strings.NewReader(form4.Encode()))
	req4.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr4 := doReq(h, req4)
	var tok4 struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
	}
	_ = json.Unmarshal(rr4.Body.Bytes(), &tok4)

	revForm := url.Values{"token": {tok4.RefreshToken}, "token_type_hint": {"refresh_token"}, "client_id": {cidNone}}
	revReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/revoke", strings.NewReader(revForm.Encode()))
	revReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if res := doReq(h, revReq); res.Code != http.StatusOK {
		t.Fatalf("RFC 7009 revoke status=%d", res.Code)
	}
	at4Req := httptest.NewRequest(http.MethodPost, "https://relay.example.com/mcp", nil)
	at4Req.Header.Set("Authorization", "Bearer "+tok4.AccessToken)
	if _, err := h.AuthenticateBearer(at4Req); err == nil {
		t.Fatal("AT4 must be revoked when RT4 was revoked")
	}

	// Auth code 60s TTL expiration check.
	code5 := runInteractiveAuthFlow(t, h, cidNone, "https://claude.ai/api/mcp/auth_callback", resourceMCP, "mcp:read", verifier, "code-alice", []string{ScopeRead})
	clk.Advance(61 * time.Second)
	form5 := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code5},
		"redirect_uri":  {"https://claude.ai/api/mcp/auth_callback"},
		"code_verifier": {verifier},
		"resource":      {resourceMCP},
		"client_id":     {cidNone},
	}
	req5 := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/token", strings.NewReader(form5.Encode()))
	req5.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	if res := doReq(h, req5); res.Code != http.StatusBadRequest {
		t.Fatalf("expired 60s auth code must fail, got %d", res.Code)
	}

	// AuthenticateBearer missing token produces RFC 9728 WWW-Authenticate header.
	_, bErr := h.AuthenticateBearer(httptest.NewRequest(http.MethodPost, "https://relay.example.com/mcp", nil))
	var be *BearerAuthError
	if !errors.As(bErr, &be) || be.StatusCode != http.StatusUnauthorized || !strings.Contains(be.WWWAuthenticate, `resource_metadata="https://relay.example.com/.well-known/oauth-protected-resource/mcp"`) {
		t.Fatalf("unexpected BearerAuthError: %+v", bErr)
	}
}

func TestOAuth_SecurityChecks_CSRF_Unallowlisted_AndConcurrentReplayRace(t *testing.T) {
	h, _, _, _, _ := newTestRelayEnv(t, "", 100)
	cid, _ := registerTestClient(t, h, "none", "https://claude.ai/api/mcp/auth_callback")
	verifier := "concurrent-pkce-verifier-012345678901234567890123456789"
	_, challenge := pkcePair(verifier)

	// 1. Unregistered redirect_uri returns 400 directly (never 302 open redirect).
	badAuth := httptest.NewRequest(http.MethodGet, "https://relay.example.com/oauth/authorize?"+url.Values{
		"response_type":         {"code"},
		"client_id":             {cid},
		"redirect_uri":          {"https://evil.example.com/steal"},
		"code_challenge":        {challenge},
		"code_challenge_method": {"S256"},
	}.Encode(), nil)
	if res := doReq(h, badAuth); res.Code != http.StatusBadRequest {
		t.Fatalf("unregistered redirect_uri must return 400 (no redirect), got %d", res.Code)
	}

	// 2. Callback without __Host-nectere_tx cookie returns 403 Forbidden (Login CSRF protection).
	authRR := doReq(h, httptest.NewRequest(http.MethodGet, "https://relay.example.com/oauth/authorize?"+url.Values{
		"response_type":         {"code"},
		"client_id":             {cid},
		"redirect_uri":          {"https://claude.ai/api/mcp/auth_callback"},
		"code_challenge":        {challenge},
		"code_challenge_method": {"S256"},
	}.Encode(), nil))
	txCookie := authRR.Result().Cookies()[0]
	loginHref := reLoginHref.FindStringSubmatch(authRR.Body.String())[1]
	loginReq := httptest.NewRequest(http.MethodGet, "https://relay.example.com"+loginHref, nil)
	loginReq.AddCookie(txCookie)
	loginRR := doReq(h, loginReq)
	upURL, _ := url.Parse(loginRR.Header().Get("Location"))
	upState := upURL.Query().Get("state")

	// Callback WITHOUT cookie -> 403!
	noCookieCB := httptest.NewRequest(http.MethodGet, "https://relay.example.com/oauth/callback/google?code=code-alice&state="+url.QueryEscape(upState), nil)
	if res := doReq(h, noCookieCB); res.Code != http.StatusForbidden {
		t.Fatalf("callback without tx cookie must return 403, got %d", res.Code)
	}

	// 3. Un-allowlisted user gets 403 Forbidden on callback!
	cbStranger := httptest.NewRequest(http.MethodGet, "https://relay.example.com/oauth/callback/google?code=code-stranger&state="+url.QueryEscape(upState), nil)
	cbStranger.AddCookie(txCookie)
	if res := doReq(h, cbStranger); res.Code != http.StatusForbidden {
		t.Fatalf("un-allowlisted user must get 403 Forbidden, got %d", res.Code)
	}

	// 4. Concurrent auth-code replay race test: at most 1 succeeds and replay revokes family.
	code := runInteractiveAuthFlow(t, h, cid, "https://claude.ai/api/mcp/auth_callback", "https://relay.example.com/mcp", "mcp:read", verifier, "code-alice", []string{ScopeRead})
	var okCount atomic.Int32
	var tokensMu sync.Mutex
	var issuedAT string
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			form := url.Values{
				"grant_type":    {"authorization_code"},
				"code":          {code},
				"redirect_uri":  {"https://claude.ai/api/mcp/auth_callback"},
				"code_verifier": {verifier},
				"resource":      {"https://relay.example.com/mcp"},
				"client_id":     {cid},
			}
			req := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/token", strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			res := doReq(h, req)
			if res.Code == http.StatusOK {
				okCount.Add(1)
				var out struct {
					AccessToken string `json:"access_token"`
				}
				_ = json.Unmarshal(res.Body.Bytes(), &out)
				tokensMu.Lock()
				issuedAT = out.AccessToken
				tokensMu.Unlock()
			}
		}()
	}
	wg.Wait()
	if okCount.Load() != 1 {
		t.Fatalf("expected exactly 1 concurrent exchange to succeed, got %d", okCount.Load())
	}
	// Because 7 other goroutines replayed the consumed code, the issued token family MUST now be revoked!
	checkReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/mcp", nil)
	checkReq.Header.Set("Authorization", "Bearer "+issuedAT)
	if _, err := h.AuthenticateBearer(checkReq); err == nil {
		t.Fatal("expected issued AT to be revoked after concurrent replay")
	}
}

func TestOAuth_ConsentCSRF_Deny_Widening_AndPeerDenied(t *testing.T) {
	h, _, _, _, _ := newTestRelayEnv(t, "", 100)
	cid, _ := registerTestClient(t, h, "none", "https://claude.ai/api/mcp/auth_callback")
	verifier := "consent-check-verifier-012345678901234567890123456789"
	_, challenge := pkcePair(verifier)

	startToConsent := func(upstreamCode, reqScope, resource string) (*http.Cookie, string, string) {
		q := url.Values{
			"response_type":         {"code"},
			"client_id":             {cid},
			"redirect_uri":          {"https://claude.ai/api/mcp/auth_callback"},
			"code_challenge":        {challenge},
			"code_challenge_method": {"S256"},
			"state":                 {"st-consent"},
			"scope":                 {reqScope},
			"resource":              {resource},
		}
		authRR := doReq(h, httptest.NewRequest(http.MethodGet, "https://relay.example.com/oauth/authorize?"+q.Encode(), nil))
		txCookie := authRR.Result().Cookies()[0]
		loginHref := reLoginHref.FindStringSubmatch(authRR.Body.String())[1]
		loginReq := httptest.NewRequest(http.MethodGet, "https://relay.example.com"+loginHref, nil)
		loginReq.AddCookie(txCookie)
		loginRR := doReq(h, loginReq)
		upURL, _ := url.Parse(loginRR.Header().Get("Location"))
		cbReq := httptest.NewRequest(http.MethodGet, "https://relay.example.com/oauth/callback/google?code="+upstreamCode+"&state="+url.QueryEscape(upURL.Query().Get("state")), nil)
		cbReq.AddCookie(txCookie)
		cbRR := doReq(h, cbReq)
		if cbRR.Code != http.StatusOK {
			t.Fatalf("callback status=%d body=%s", cbRR.Code, cbRR.Body.String())
		}
		txVal := reTxInput.FindStringSubmatch(cbRR.Body.String())[1]
		csrfVal := reCSRFInput.FindStringSubmatch(cbRR.Body.String())[1]
		return txCookie, txVal, csrfVal
	}

	// 1. Tampered CSRF token -> 403 Forbidden.
	ck1, tx1, _ := startToConsent("code-alice", "mcp:read", "https://relay.example.com/mcp")
	f1 := url.Values{"tx": {tx1}, "csrf_token": {"tampered-csrf"}, "decision": {"approve"}, "scope": {ScopeRead}}
	r1 := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/consent", strings.NewReader(f1.Encode()))
	r1.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r1.AddCookie(ck1)
	if res := doReq(h, r1); res.Code != http.StatusForbidden {
		t.Fatalf("tampered CSRF token must return 403, got %d", res.Code)
	}

	// 2. Scope widening on consent (Bob only has mcp:read; POSTing mcp:coord fails 403).
	ck2, tx2, csrf2 := startToConsent("code-bob", "mcp:read", "https://relay.example.com/mcp")
	f2 := url.Values{"tx": {tx2}, "csrf_token": {csrf2}, "decision": {"approve"}, "scope": {ScopeCoord}}
	r2 := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/consent", strings.NewReader(f2.Encode()))
	r2.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r2.AddCookie(ck2)
	if res := doReq(h, r2); res.Code != http.StatusForbidden {
		t.Fatalf("consent scope widening must return 403, got %d", res.Code)
	}

	// 3. Explicit deny -> 302 error=access_denied.
	ck3, tx3, csrf3 := startToConsent("code-alice", "mcp:read", "https://relay.example.com/mcp")
	f3 := url.Values{"tx": {tx3}, "csrf_token": {csrf3}, "decision": {"deny"}}
	r3 := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/consent", strings.NewReader(f3.Encode()))
	r3.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	r3.AddCookie(ck3)
	res3 := doReq(h, r3)
	if res3.Code != http.StatusFound || !strings.Contains(res3.Header().Get("Location"), "error=access_denied") {
		t.Fatalf("expected 302 error=access_denied on deny, got %d %q", res3.Code, res3.Header().Get("Location"))
	}

	// 4. Token for peer-alpha cannot access /peers/peer-beta/mcp (and Bob only has peer-beta, so Alice cannot access peer-beta!).
	codeAliceBeta := runInteractiveAuthFlow(t, h, cid, "https://claude.ai/api/mcp/auth_callback", "https://relay.example.com/peers/peer-beta/mcp", "mcp:read", verifier, "code-alice", []string{ScopeRead})
	tokForm := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {codeAliceBeta},
		"redirect_uri":  {"https://claude.ai/api/mcp/auth_callback"},
		"code_verifier": {verifier},
		"resource":      {"https://relay.example.com/peers/peer-beta/mcp"},
		"client_id":     {cid},
	}
	tokReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/oauth/token", strings.NewReader(tokForm.Encode()))
	tokReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	tokRR := doReq(h, tokReq)
	var tok struct {
		AccessToken string `json:"access_token"`
	}
	_ = json.Unmarshal(tokRR.Body.Bytes(), &tok)

	peerBetaReq := httptest.NewRequest(http.MethodPost, "https://relay.example.com/peers/peer-beta/mcp", nil)
	peerBetaReq.Header.Set("Authorization", "Bearer "+tok.AccessToken)
	_, err := h.AuthenticateBearer(peerBetaReq)
	var bErr *BearerAuthError
	if !errors.As(err, &bErr) || bErr.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden for unauthorized peer-beta, got %v", err)
	}
}
