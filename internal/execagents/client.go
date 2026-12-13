// Package execagents implements the NC-2 Style #3 zero-LLM-token interactive
// executable agent runtime and all 8 Core-20 deterministic engines.
package execagents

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
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/execauth"
)

const (
	defaultHTTPTimeout    = 30 * time.Second
	maxSidecarResponseLen = 16 << 20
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

// HTTPClient is a strictly loopback-only HTTP client authenticating with an NC-2 execauth bearer token.
type HTTPClient struct {
	baseURL    string
	httpClient *http.Client
	mu         sync.RWMutex
	token      string
}

// NewHTTPClient creates a loopback-only authenticated sidecar client, rejecting non-loopback URLs.
func NewHTTPClient(env activeconv.ExecAuthEnvelope) (*HTTPClient, error) {
	if err := activeconv.ValidateExecAuthEnvelope(env); err != nil {
		return nil, err
	}
	n := env.Normalize()
	// Plain-HTTP loopback Transport: never clone http.DefaultTransport TLS/HTTP2 config or use HTTP_PROXY.
	tr := &http.Transport{
		Proxy: nil,
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        16,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     15 * time.Second,
		ForceAttemptHTTP2:   false,
	}
	return &HTTPClient{
		baseURL: n.SidecarURL, token: n.ExecToken,
		httpClient: &http.Client{
			Transport: tr, Timeout: defaultHTTPTimeout,
			// Never follow redirects so X-Nectere-Exec-Token / body cannot leak off-host.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// UpdateToken atomically replaces the member-scoped exec bearer token.
func (c *HTTPClient) UpdateToken(token string) {
	if tok := strings.TrimSpace(token); c != nil && tok != "" {
		c.mu.Lock()
		c.token = tok
		c.mu.Unlock()
	}
}

func (c *HTTPClient) currentToken() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.token
}

// CallMCP invokes POST /api/mcp/call on the local Nectere sidecar.
func (c *HTTPClient) CallMCP(ctx context.Context, toolName string, args map[string]any) (*MCPCallResult, error) {
	name := activeconv.NormalizeToolName(toolName)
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
	argCopy[activeconv.CallerExecTokenField] = c.currentToken()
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
	req.Header.Set("Accept", "application/json")
	req.Header.Set(execauth.HeaderExecToken, tok)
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

type (
	scDep struct {
		TaskName string `json:"task_name"`
	}
	scGate struct {
		GateID string `json:"gate_id"`
	}
	scReview struct {
		Witness string `json:"witness"`
	}
	scBallot struct {
		Voter string `json:"voter"`
	}
)

type sidecarSwarmResp struct {
	Swarm struct {
		Budget *TreeBudgetSnapshot `json:"budget"`
		Tasks  map[string]struct {
			Name, Status, Assignee string
			RequiredWitnesses      []string   `json:"required_witnesses"`
			OwnedPaths             []string   `json:"owned_paths"`
			ChildSwarmIDs          []string   `json:"child_swarm_ids"`
			PendingDeps            []scDep    `json:"pending_deps"`
			GateDeps               []scGate   `json:"gate_deps"`
			Reviews                []scReview `json:"reviews"`
			UpdatedAt              time.Time  `json:"updated_at"`
		} `json:"tasks"`
		Members map[string]struct {
			Name, Role, State string
			LastActiveAt      time.Time `json:"last_active_at"`
		} `json:"members"`
		Accords map[string]struct {
			GateID        string `json:"gate_id"`
			Phase         string
			Voters        []string
			EvidenceTasks []string   `json:"evidence_tasks"`
			Ballots       []scBallot `json:"ballots"`
			UpdatedAt     time.Time  `json:"updated_at"`
		} `json:"accords"`
	} `json:"swarm"`
	ReadyTasks []string `json:"ready_tasks"`
}

func fetchSwarmState(ctx context.Context, client SidecarClient, swarmID string) (sidecarSwarmResp, error) {
	var resp sidecarSwarmResp
	return resp, client.GetJSON(ctx, "/api/swarms/"+url.PathEscape(swarmID), &resp)
}

func setIfNonEmpty(m map[string]any, k, v string) {
	if v != "" {
		m[k] = v
	}
}

func postBlackboardAdvisory(ctx context.Context, client SidecarClient, swarmID, kind, domain, title, body, notifyChannel string) (*MCPCallResult, error) {
	if client == nil || swarmID == "" {
		return nil, errors.New("execagents: client and swarm_id required for blackboard advisory")
	}
	args := map[string]any{"swarm_id": swarmID, "kind": kind, "domain": domain, "title": title, "body": body}
	setIfNonEmpty(args, "notify_channel", notifyChannel)
	return client.CallMCP(ctx, "nex_blackboard_put", args)
}

func tryPostAdvisory(ctx context.Context, client SidecarClient, swarmID, kind, domain, title, body, notifyChannel string, mcpCalls *int) bool {
	if _, err := postBlackboardAdvisory(ctx, client, swarmID, kind, domain, title, body, notifyChannel); err == nil {
		*mcpCalls++
		return true
	}
	return false
}

func postWitnessReview(ctx context.Context, client SidecarClient, swarmID, taskName string, dissent bool, assessment string, park bool, reportHash string) error {
	args := map[string]any{"task_name": taskName, "dissent": dissent, "assessment": assessment}
	setIfNonEmpty(args, "expected_report_hash", reportHash)
	setIfNonEmpty(args, "swarm_id", swarmID)
	if park {
		args["park"] = true
	}
	_, err := client.CallMCP(ctx, "nex_witness_review", args)
	return err
}
