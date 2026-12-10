// Package execagents implements the NC-2 Style #3 zero-LLM-token interactive
// executable agent runtime (stdin/stdout NDJSON init/turn loop + loopback
// authenticated MCP/HTTP client) and all 8 Core-20 deterministic engines:
// Wave 1 (5):
//   - zero-token-gate-witness (gate-witness)
//   - crypto-proof-verifier (proof-verifier)
//   - throughput-pacer-daemon (pacer)
//   - tree-budget-treasurer (budget-treasurer)
//   - liveness-deadlock-healer (liveness-detector)
// Wave 2 (3):
//   - binding-actuation-executor (nectere-actuator)
//   - comlink-mesh-broker (nectere-mesh-broker)
//   - comlink-event-sentinel (nectere-event-sentinel)
package execagents

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/execauth"
)

const (
	defaultHTTPTimeout    = 30 * time.Second
	maxSidecarResponseLen = 16 << 20 // 16 MiB cap on loopback sidecar responses
)

// MCPContentBlock mirrors mcp.ContentBlock without importing internal/mcp or internal/swarm.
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
	if r == nil {
		return ""
	}
	for _, b := range r.Content {
		if t := strings.TrimSpace(b.Text); t != "" {
			return t
		}
	}
	return ""
}

// SidecarClient defines the loopback authenticated interface used by Style #3
// executable engines to invoke Nectere MCP tools and read-only sidecar APIs.
type SidecarClient interface {
	CallMCP(ctx context.Context, toolName string, args map[string]any) (*MCPCallResult, error)
	GetJSON(ctx context.Context, path string, out any) error
	PostJSON(ctx context.Context, path string, body any, out any) error
	UpdateToken(token string)
}

// HTTPClient is a strictly loopback-only HTTP client authenticating with an
// NC-2 member-scoped execauth bearer token.
type HTTPClient struct {
	baseURL    string
	httpClient *http.Client

	mu    sync.RWMutex
	token string
}

// NewHTTPClient creates a loopback-only authenticated sidecar client from an
// activeconv.ExecAuthEnvelope. Rejects any non-loopback sidecar_url so tokens
// can never leak off-host.
func NewHTTPClient(env activeconv.ExecAuthEnvelope) (*HTTPClient, error) {
	if err := activeconv.ValidateExecAuthEnvelope(env); err != nil {
		return nil, err
	}
	n := env.Normalize()
	var tr *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil {
		tr = base.Clone()
	} else {
		tr = &http.Transport{}
	}
	// Strictly loopback sidecar calls must never traverse HTTP_PROXY/HTTPS_PROXY.
	tr.Proxy = nil
	tr.MaxIdleConns = 16
	tr.MaxIdleConnsPerHost = 16
	tr.IdleConnTimeout = 60 * time.Second

	return &HTTPClient{
		baseURL: n.SidecarURL,
		token:   n.ExecToken,
		httpClient: &http.Client{
			Transport: tr,
			Timeout:   defaultHTTPTimeout,
			// Never follow redirects: Go only strips Authorization/Cookie cross-host,
			// so following 307/308 redirects could leak X-Nectere-Exec-Token or the
			// _caller_exec_token JSON body to another host.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

// UpdateToken atomically replaces the member-scoped exec bearer token (e.g. on rotation).
func (c *HTTPClient) UpdateToken(token string) {
	if c == nil {
		return
	}
	tok := strings.TrimSpace(token)
	if tok == "" {
		return
	}
	c.mu.Lock()
	c.token = tok
	c.mu.Unlock()
}

func (c *HTTPClient) currentToken() string {
	c.mu.RLock()
	tok := c.token
	c.mu.RUnlock()
	return tok
}

// CallMCP invokes POST /api/mcp/call on the local Nectere sidecar using the
// NC-2 member-scoped exec token (in headers and _caller_exec_token arg).
func (c *HTTPClient) CallMCP(ctx context.Context, toolName string, args map[string]any) (*MCPCallResult, error) {
	if c == nil {
		return nil, errors.New("execagents: nil sidecar client")
	}
	name := activeconv.NormalizeToolName(toolName)
	if name == "" {
		return nil, errors.New("execagents: tool name is required")
	}
	tok := c.currentToken()
	if tok == "" {
		return nil, errors.New("execagents: missing exec auth token")
	}
	// Copy args so we never mutate caller maps and always strip/overwrite _caller_exec_token.
	argCopy := make(map[string]any, len(args)+1)
	for k, v := range args {
		argCopy[k] = v
	}
	argCopy[activeconv.CallerExecTokenField] = tok

	var res MCPCallResult
	if err := c.PostJSON(ctx, "/api/mcp/call", map[string]any{
		"name":      name,
		"arguments": argCopy,
	}, &res); err != nil {
		return nil, err
	}
	if res.IsError {
		msg := res.FirstText()
		if msg == "" {
			msg = "unknown MCP error"
		}
		return &res, fmt.Errorf("mcp %s error: %s", name, msg)
	}
	return &res, nil
}

// GetJSON executes an authenticated GET request against path on the loopback sidecar.
func (c *HTTPClient) GetJSON(ctx context.Context, path string, out any) error {
	return c.doJSON(ctx, http.MethodGet, path, nil, out)
}

// PostJSON executes an authenticated POST JSON request against path on the loopback sidecar.
func (c *HTTPClient) PostJSON(ctx context.Context, path string, body any, out any) error {
	return c.doJSON(ctx, http.MethodPost, path, body, out)
}

func (c *HTTPClient) doJSON(ctx context.Context, method, path string, body any, out any) error {
	if c == nil {
		return errors.New("execagents: nil sidecar client")
	}
	if !activeconv.IsLoopbackURL(c.baseURL) {
		return fmt.Errorf("execagents: refusing non-loopback sidecar URL %q", c.baseURL)
	}
	tok := c.currentToken()
	if tok == "" {
		return errors.New("execagents: missing exec auth token")
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	fullURL := c.baseURL + path

	var reqBody io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("execagents: marshal request body: %w", err)
		}
		reqBody = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, fullURL, reqBody)
	if err != nil {
		return fmt.Errorf("execagents: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set(execauth.HeaderExecToken, tok)
	req.Header.Set("Authorization", "Bearer "+tok)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("execagents: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, maxSidecarResponseLen+1))
	if err != nil {
		return fmt.Errorf("execagents: read %s %s response: %w", method, path, err)
	}
	if len(rawResp) > maxSidecarResponseLen {
		return fmt.Errorf("execagents: response from %s exceeds %d byte cap", path, maxSidecarResponseLen)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet := strings.TrimSpace(string(rawResp))
		if len(snippet) > 256 {
			snippet = snippet[:256] + "..."
		}
		return fmt.Errorf("execagents: %s %s returned HTTP %d: %s", method, path, resp.StatusCode, snippet)
	}
	if out != nil && len(bytes.TrimSpace(rawResp)) > 0 {
		if err := json.Unmarshal(rawResp, out); err != nil {
			return fmt.Errorf("execagents: decode %s %s response: %w", method, path, err)
		}
	}
	return nil
}
