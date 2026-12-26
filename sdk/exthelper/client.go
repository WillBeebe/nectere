package exthelper

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	defaultHTTPTimeout    = 30 * time.Second
	maxSidecarResponseLen = 16 << 20
)

// MCPContentBlock mirrors the JSON text content block returned by POST /api/mcp/call.
type MCPContentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// MCPCallResult mirrors the JSON response of POST /api/mcp/call.
type MCPCallResult struct {
	Content           []MCPContentBlock `json:"content"`
	StructuredContent any               `json:"structuredContent,omitempty"`
	IsError           bool              `json:"isError,omitempty"`
}

// FirstText returns the first non-empty text block in the MCP result.
func (r *MCPCallResult) FirstText() string {
	if r != nil {
		for _, b := range r.Content {
			if t := strings.TrimSpace(b.Text); t != "" {
				return t
			}
		}
	}
	return ""
}

// SidecarClient defines the loopback authenticated interface used by Style #3 engines.
type SidecarClient interface {
	CallMCP(ctx context.Context, toolName string, args map[string]any) (*MCPCallResult, error)
	GetJSON(ctx context.Context, path string, out any) error
	PostJSON(ctx context.Context, path string, body any, out any) error
	UpdateToken(token string)
}

// HTTPClient is a strictly loopback-only HTTP client authenticating with a
// member-scoped NC-2 execauth bearer token.
type HTTPClient struct {
	baseURL    string
	httpClient *http.Client
	mu         sync.RWMutex
	token      string
}

// NewHTTPClient creates a loopback-only authenticated sidecar client, rejecting
// non-loopback or otherwise invalid envelopes.
func NewHTTPClient(env ExecAuthEnvelope) (*HTTPClient, error) {
	if err := ValidateExecAuthEnvelope(env); err != nil {
		return nil, err
	}
	n := env.Normalize()
	dialer := &net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	// Plain-HTTP loopback Transport: never clone http.DefaultTransport TLS/HTTP2
	// config, never honor HTTP_PROXY, and verify dialed remote IPs stay loopback.
	tr := &http.Transport{
		Proxy: nil,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, _, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, fmt.Errorf("execagents: invalid dial target %q: %w", addr, err)
			}
			if ip := net.ParseIP(host); ip != nil && !ip.IsLoopback() {
				return nil, fmt.Errorf("execagents: refusing non-loopback dial target %q", addr)
			}
			conn, err := dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			if tcpAddr, ok := conn.RemoteAddr().(*net.TCPAddr); ok && !tcpAddr.IP.IsLoopback() {
				_ = conn.Close()
				return nil, fmt.Errorf("execagents: refusing non-loopback resolved address %q", tcpAddr.IP.String())
			}
			return conn, nil
		},
		MaxIdleConns:        16,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     15 * time.Second,
		ForceAttemptHTTP2:   false,
	}
	return &HTTPClient{
		baseURL: n.SidecarURL,
		token:   n.ExecToken,
		httpClient: &http.Client{
			Transport: tr,
			Timeout:   defaultHTTPTimeout,
			// Never follow redirects so X-Nectere-Exec-Token / body cannot leak off-host.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// UpdateToken atomically replaces the member-scoped exec bearer token. Blank
// tokens or tokens containing ASCII control characters are ignored.
func (c *HTTPClient) UpdateToken(token string) {
	tok := strings.TrimSpace(token)
	if c == nil || tok == "" || hasControlChar(tok) {
		return
	}
	c.mu.Lock()
	c.token = tok
	c.mu.Unlock()
}

func (c *HTTPClient) currentToken() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.token
}

// CallMCP invokes POST /api/mcp/call on the local Nectere sidecar.
func (c *HTTPClient) CallMCP(ctx context.Context, toolName string, args map[string]any) (*MCPCallResult, error) {
	name := NormalizeToolName(toolName)
	if name == "" {
		return nil, errors.New("execagents: tool name is required")
	}
	if c == nil {
		return nil, errors.New("execagents: nil sidecar client")
	}
	argCopy := maps.Clone(args)
	if argCopy == nil {
		argCopy = make(map[string]any, 1)
	}
	argCopy[CallerExecTokenField] = c.currentToken()
	var res MCPCallResult
	if err := c.PostJSON(ctx, "/api/mcp/call", map[string]any{"name": name, "arguments": argCopy}, &res); err != nil {
		return nil, err
	}
	if res.IsError {
		return &res, fmt.Errorf("mcp %s error: %s", name, firstNonEmpty(res.FirstText(), "unknown MCP error"))
	}
	return &res, nil
}

// GetJSON executes an authenticated GET request against path on the loopback sidecar.
func (c *HTTPClient) GetJSON(ctx context.Context, path string, out any) error {
	return c.doJSON(ctx, http.MethodGet, path, nil, out)
}

// PostJSON executes an authenticated POST JSON request against path on the loopback sidecar.
func (c *HTTPClient) PostJSON(ctx context.Context, path string, body, out any) error {
	return c.doJSON(ctx, http.MethodPost, path, body, out)
}

func (c *HTTPClient) doJSON(ctx context.Context, method, path string, body, out any) error {
	if c == nil {
		return errors.New("execagents: nil sidecar client")
	}
	if !IsLoopbackURL(c.baseURL) {
		return fmt.Errorf("execagents: refusing non-loopback sidecar URL %q", c.baseURL)
	}
	tok := c.currentToken()
	if tok == "" {
		return errors.New("execagents: missing exec auth token")
	}
	if hasControlChar(tok) {
		return errors.New("execagents: invalid control character in exec auth token")
	}
	if hasControlChar(path) {
		return errors.New("execagents: invalid control character in request path")
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	var reqBody io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("execagents: marshal request body: %w", err)
		}
		reqBody = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reqBody)
	if err != nil {
		return fmt.Errorf("execagents: build request: %w", err)
	}
	if !IsLoopbackURL(req.URL.String()) {
		return fmt.Errorf("execagents: refusing non-loopback request URL %q", req.URL.String())
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set(HeaderExecToken, tok)
	req.Header.Set("Authorization", "Bearer "+tok)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("execagents: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if err != nil {
			return fmt.Errorf("execagents: read %s %s error response: %w", method, path, err)
		}
		return fmt.Errorf("execagents: %s %s returned HTTP %d: %s", method, path, resp.StatusCode, truncateString(strings.TrimSpace(string(errBody)), 259))
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil
	}
	lr := &io.LimitedReader{R: resp.Body, N: maxSidecarResponseLen + 1}
	if err := json.NewDecoder(lr).Decode(out); err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		if lr.N <= 0 {
			return fmt.Errorf("execagents: response from %s exceeds %d byte cap", path, maxSidecarResponseLen)
		}
		return fmt.Errorf("execagents: decode %s %s response: %w", method, path, err)
	}
	if lr.N <= 0 {
		return fmt.Errorf("execagents: response from %s exceeds %d byte cap", path, maxSidecarResponseLen)
	}
	if _, err := io.Copy(io.Discard, lr); err != nil {
		return fmt.Errorf("execagents: read %s %s response: %w", method, path, err)
	}
	if lr.N <= 0 {
		return fmt.Errorf("execagents: response from %s exceeds %d byte cap", path, maxSidecarResponseLen)
	}
	return nil
}
