package relay

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

const (
	envSidecarToken         = "NECTERE_SIDECAR_TOKEN"
	envRelayUpstreamToken   = "NECTERE_RELAY_UPSTREAM_TOKEN"
	envConvHMACKey          = "NECTERE_CONV_HMAC_KEY"
	directHTTPConvToolScope = "mcp_conv_header"
	maxUpstreamRespBytes    = 16 << 20
)

// DirectHTTPConfig configures DirectHTTPUpstream for talking to a local or
// HTTPS Nectere daemon's /mcp endpoint.
type DirectHTTPConfig struct {
	UpstreamURL    string
	Token          string
	TokenFile      string
	HMACKey        string
	HMACKeyFile    string
	RequestTimeout time.Duration
	Logger         *AuditLogger
}

// DirectHTTPUpstream forwards MCP tools/call requests to a single upstream
// Nectere HTTP /mcp endpoint using X-Sidecar-Token and signed X-Nectere-Conv-*
// caller identity headers.
type DirectHTTPUpstream struct {
	mcpEndpoint string
	isLoopback  bool
	tokenFile   string
	hmacKeyFile string
	staticToken string
	staticHMAC  string
	client      *http.Client
	logger      *AuditLogger

	credMu  sync.RWMutex
	token   string
	hmacKey string

	reqSeq atomic.Uint64
	closed atomic.Bool

	subMu sync.Mutex
	subs  map[uint64]chan WakeEvent
	subID uint64
}

type jsonRPCRequestPayload struct {
	JSONRPC string `json:"jsonrpc"`
	ID      any    `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type jsonRPCResponseEnvelope struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

// NewDirectHTTPUpstream validates cfg and builds a hardened DirectHTTPUpstream.
// Non-loopback plain http:// upstream URLs are rejected fail closed.
func NewDirectHTTPUpstream(cfg DirectHTTPConfig) (*DirectHTTPUpstream, error) {
	endpoint, isLoopback, err := normalizeDirectUpstreamURL(cfg.UpstreamURL)
	if err != nil {
		return nil, err
	}

	timeout := cfg.RequestTimeout
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}

	transport := &http.Transport{
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
		},
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          16,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	if isLoopback {
		transport.Proxy = nil
	} else {
		transport.Proxy = http.ProxyFromEnvironment
	}

	client := &http.Client{
		Transport: transport,
		Timeout:   timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	u := &DirectHTTPUpstream{
		mcpEndpoint: endpoint,
		isLoopback:  isLoopback,
		tokenFile:   strings.TrimSpace(cfg.TokenFile),
		hmacKeyFile: strings.TrimSpace(cfg.HMACKeyFile),
		staticToken: strings.TrimSpace(cfg.Token),
		staticHMAC:  strings.TrimSpace(cfg.HMACKey),
		client:      client,
		logger:      cfg.Logger,
		subs:        make(map[uint64]chan WakeEvent),
	}
	if err := u.reloadCredentials(); err != nil {
		return nil, err
	}
	return u, nil
}

func normalizeDirectUpstreamURL(raw string) (endpoint string, isLoopback bool, err error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", false, fmt.Errorf("direct upstream URL must be non-empty")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", false, fmt.Errorf("invalid upstream URL: %w", err)
	}
	if parsed.User != nil {
		return "", false, fmt.Errorf("upstream URL must not contain userinfo")
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", false, fmt.Errorf("upstream URL must not contain query or fragment")
	}
	scheme := strings.ToLower(strings.TrimSpace(parsed.Scheme))
	host := strings.TrimSpace(parsed.Hostname())
	if host == "" {
		return "", false, fmt.Errorf("upstream URL must specify host")
	}
	switch scheme {
	case "https":
	case "http":
		if !activeconv.IsLoopbackURL(trimmed) {
			return "", false, fmt.Errorf("non-loopback http:// upstream URL %q is forbidden; use https://", trimmed)
		}
	default:
		return "", false, fmt.Errorf("unsupported upstream URL scheme %q (expected http or https)", parsed.Scheme)
	}

	isLoopback = activeconv.IsLoopbackURL(trimmed)
	cleanPath := strings.TrimRight(parsed.Path, "/")
	if !strings.HasSuffix(cleanPath, "/mcp") {
		cleanPath += "/mcp"
	}
	parsed.Path = cleanPath
	parsed.RawPath = ""
	return parsed.String(), isLoopback, nil
}

func (u *DirectHTTPUpstream) reloadCredentials() error {
	tok, err := resolveSecret(u.staticToken, u.tokenFile, envSidecarToken, envRelayUpstreamToken)
	if err != nil {
		return fmt.Errorf("load upstream token: %w", err)
	}
	hmacKey, err := resolveSecret(u.staticHMAC, u.hmacKeyFile, envConvHMACKey)
	if err != nil {
		return fmt.Errorf("load upstream HMAC key: %w", err)
	}

	if tok == "" || hmacKey == "" {
		if rt, rtPath, rtErr := activeconv.DiscoverRuntime(); rtErr == nil && rt != nil {
			if tok == "" {
				tok = strings.TrimSpace(rt.Token)
			}
			if hmacKey == "" {
				// SECURITY: prefer the persisted 0600 key file over the value
				// embedded in runtime.json, and never fall back to the sidecar
				// token as a caller-signing key.
				hmacKey = activeconv.LoadPersistedHMACKeyForRuntime(rtPath)
				if hmacKey == "" {
					hmacKey = activeconv.LoadHMACKeyFromSearchPaths()
				}
				if hmacKey == "" {
					hmacKey = activeconv.ResolveHMACKey(rt, "")
				}
			}
		}
	}

	u.credMu.Lock()
	u.token = tok
	u.hmacKey = hmacKey
	u.credMu.Unlock()
	return nil
}

func resolveSecret(explicitVal, filePath string, envNames ...string) (string, error) {
	if v := strings.TrimSpace(explicitVal); v != "" {
		return v, nil
	}
	if filePath != "" {
		raw, err := os.ReadFile(filePath)
		if err != nil {
			return "", fmt.Errorf("read secret file %q: %w", filePath, err)
		}
		if v := strings.TrimSpace(string(raw)); v != "" {
			return v, nil
		}
	}
	for _, envName := range envNames {
		if v := strings.TrimSpace(os.Getenv(envName)); v != "" {
			return v, nil
		}
	}
	return "", nil
}

func (u *DirectHTTPUpstream) currentCredentials() (token, signKey string) {
	u.credMu.RLock()
	token = u.token
	signKey = firstNonEmpty(u.hmacKey, u.token)
	u.credMu.RUnlock()
	return token, signKey
}

// CallTool strips _caller_* fields and forwards tools/call to <upstream>/mcp
// with X-Sidecar-Token, X-Nectere-Conv-ID, and X-Nectere-Conv-Sig headers.
func (u *DirectHTTPUpstream) CallTool(ctx context.Context, call CallContext, toolName string, args map[string]any) (mcp.CallResult, error) {
	if u == nil || u.closed.Load() {
		return mcp.CallResult{}, ErrUpstreamUnavailable
	}
	if peer := strings.TrimSpace(call.Peer); peer != "" {
		return mcp.CallResult{}, fmt.Errorf("%w: direct HTTP upstream does not route /peers/%s/mcp", ErrPeerDenied, peer)
	}

	normalizedTool := mcp.NormalizeToolName(toolName)
	if !u.isLoopback && mcp.LocalMemberOnly(normalizedTool, args) {
		return mcpErrorResult(normalizedTool + " operation is local-only"), nil
	}
	cleanArgs := StripCallerFields(args)
	if cleanArgs == nil {
		cleanArgs = map[string]any{}
	}
	convID := call.EffectiveConvID()

	reqID := u.reqSeq.Add(1)
	payload := jsonRPCRequestPayload{
		JSONRPC: "2.0",
		ID:      reqID,
		Method:  "tools/call",
		Params: map[string]any{
			"name":      normalizedTool,
			"arguments": cleanArgs,
		},
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return mcp.CallResult{}, fmt.Errorf("marshal tools/call: %w", err)
	}

	respBody, statusCode, err := u.doJSONRPC(ctx, convID, bodyBytes)
	if statusCode == http.StatusUnauthorized && u.canRefreshCredentials() {
		if reloadErr := u.reloadCredentials(); reloadErr == nil {
			respBody, statusCode, err = u.doJSONRPC(ctx, convID, bodyBytes)
		}
	}
	if err != nil {
		return mcp.CallResult{}, err
	}
	if statusCode >= 300 && statusCode < 400 {
		return mcp.CallResult{}, fmt.Errorf("upstream redirect (%d) refused", statusCode)
	}
	if statusCode < 200 || statusCode >= 300 {
		return mcp.CallResult{}, fmt.Errorf("upstream HTTP %d: %s", statusCode, strings.TrimSpace(string(respBody)))
	}

	var env jsonRPCResponseEnvelope
	if err := json.Unmarshal(respBody, &env); err != nil {
		return mcp.CallResult{}, fmt.Errorf("decode upstream JSON-RPC response: %w", err)
	}
	if env.Error != nil {
		return mcp.CallResult{}, &UpstreamRPCError{
			Code:    env.Error.Code,
			Message: env.Error.Message,
		}
	}
	return unpackRemoteCallResult(env.Result), nil
}

func (u *DirectHTTPUpstream) canRefreshCredentials() bool {
	return u.tokenFile != "" || u.hmacKeyFile != "" || strings.TrimSpace(os.Getenv("NECTERE_RUNTIME_FILE")) != ""
}

func (u *DirectHTTPUpstream) doJSONRPC(ctx context.Context, convID string, bodyBytes []byte) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.mcpEndpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, 0, fmt.Errorf("build upstream request: %w", err)
	}
	token, signKey := u.currentCredentials()
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if token != "" {
		req.Header.Set("X-Sidecar-Token", token)
	}
	req.Header.Set("X-Nectere-Conv-ID", convID)
	if signKey != "" {
		req.Header.Set("X-Nectere-Conv-Sig", activeconv.SignCaller(signKey, convID, 0, directHTTPConvToolScope))
	}

	resp, err := u.client.Do(req)
	if err != nil {
		if errors.Is(err, http.ErrUseLastResponse) {
			return nil, http.StatusFound, fmt.Errorf("upstream redirect refused: %w", err)
		}
		return nil, 0, fmt.Errorf("upstream POST %s: %w", u.mcpEndpoint, err)
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamRespBytes+1))
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("read upstream response: %w", err)
	}
	if len(respBytes) > maxUpstreamRespBytes {
		return nil, resp.StatusCode, fmt.Errorf("upstream response exceeded %d bytes", maxUpstreamRespBytes)
	}
	return respBytes, resp.StatusCode, nil
}

// SubscribeWakes provides a lifecycle-managed SSE wake channel for direct HTTP
// mode so GET /mcp SSE streams remain open with keepalives until closed.
func (u *DirectHTTPUpstream) SubscribeWakes(ctx context.Context, call CallContext) (<-chan WakeEvent, func(), error) {
	if u == nil || u.closed.Load() {
		return nil, nil, ErrUpstreamUnavailable
	}
	if peer := strings.TrimSpace(call.Peer); peer != "" {
		return nil, nil, fmt.Errorf("%w: direct HTTP upstream does not route /peers/%s/mcp", ErrPeerDenied, peer)
	}
	ch := make(chan WakeEvent, 8)
	u.subMu.Lock()
	u.subID++
	id := u.subID
	u.subs[id] = ch
	u.subMu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			u.subMu.Lock()
			if sub, ok := u.subs[id]; ok {
				delete(u.subs, id)
				close(sub)
			}
			u.subMu.Unlock()
		})
	}
	if ctx != nil {
		go func() {
			<-ctx.Done()
			cancel()
		}()
	}
	return ch, cancel, nil
}

// Close marks the DirectHTTPUpstream closed and shuts down idle connections and
// active wake subscriptions.
func (u *DirectHTTPUpstream) Close() error {
	if u == nil {
		return nil
	}
	u.closed.Store(true)
	u.subMu.Lock()
	for id, ch := range u.subs {
		delete(u.subs, id)
		close(ch)
	}
	u.subMu.Unlock()
	if u.client != nil && u.client.Transport != nil {
		if tr, ok := u.client.Transport.(interface{ CloseIdleConnections() }); ok {
			tr.CloseIdleConnections()
		}
	}
	return nil
}
