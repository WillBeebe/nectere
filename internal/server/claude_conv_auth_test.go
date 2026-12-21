package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/harness/claude"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

type stubClaudeTurnStream struct {
	done bool
}

func (s *stubClaudeTurnStream) Next(context.Context) (claude.TurnEvent, error) {
	if s.done {
		return claude.TurnEvent{}, io.EOF
	}
	s.done = true
	return claude.TurnEvent{Type: "result", Text: "ok"}, nil
}

func (s *stubClaudeTurnStream) Close() error { return nil }

type captureClaudeTransport struct {
	mu      sync.Mutex
	seenReq chan claude.TurnRequest
	seenMCP []byte
}

func (c *captureClaudeTransport) Initialize(context.Context) error             { return nil }
func (c *captureClaudeTransport) CancelSession(context.Context, string) error  { return nil }
func (c *captureClaudeTransport) Close() error                                 { return nil }
func (c *captureClaudeTransport) StartTurn(_ context.Context, req claude.TurnRequest) (claude.TurnStream, error) {
	raw, _ := os.ReadFile(req.MCPConfigPath)
	c.mu.Lock()
	c.seenMCP = raw
	c.mu.Unlock()
	select {
	case c.seenReq <- req:
	default:
	}
	return &stubClaudeTurnStream{}, nil
}

// TestClaudeDashboardNewConversationAuthenticatesMCP exercises the real
// POST /_sidecar/new-conversation -> claude.Driver -> mcp.json env expansion ->
// POST /mcp path for a non-member dashboard session.
func TestClaudeDashboardNewConversationAuthenticatesMCP(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	const (
		sidecarTok = "tok-claude-dash-e2e"
		hmacKey    = "hmac-claude-dash-e2e"
	)

	tr := &captureClaudeTransport{seenReq: make(chan claude.TurnRequest, 1)}
	var drv harness.Driver
	var err error
	h := newServerTestHarness(t, true, func(c *Config) {
		c.Token = sidecarTok
		c.HMACKey = hmacKey
	})
	ts := mustLiveServer(t, h.Handler)

	drv, err = harness.Open(context.Background(), harness.Config{
		Host:              harness.HostClaude,
		DataDir:           t.TempDir(),
		MCPURL:            ts.URL + "/mcp",
		AuthToken:         sidecarTok,
		ExecTokenResolver: func(string) string { return "" },
		Options: map[string]any{
			"hmac_key":  hmacKey,
			"transport": tr,
		},
	})
	if err != nil {
		t.Fatalf("harness.Open(claude): %v", err)
	}
	t.Cleanup(func() { _ = drv.Close() })
	h.Srv.cfg.LS = drv
	h.Srv.cfg.MCP = &mcp.Executor{Swarms: h.Swarms, LS: drv, Token: sidecarTok, HMACKey: hmacKey}

	body, _ := json.Marshal(map[string]any{"message": "plan a refactor", "title": "Refactor"})
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/_sidecar/new-conversation", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Sidecar-Token", sidecarTok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /_sidecar/new-conversation: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("POST /_sidecar/new-conversation status=%d body=%s", resp.StatusCode, raw)
	}

	var turnReq claude.TurnRequest
	select {
	case turnReq = <-tr.seenReq:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for claude StartTurn")
	}

	tr.mu.Lock()
	rawMCP := append([]byte(nil), tr.seenMCP...)
	tr.mu.Unlock()
	if bytes.Contains(rawMCP, []byte(sidecarTok)) || bytes.Contains(rawMCP, []byte(hmacKey)) {
		t.Fatalf("secret leaked into mcp.json: %s", rawMCP)
	}

	var doc struct {
		MCPServers map[string]struct {
			Headers map[string]string `json:"headers"`
		} `json:"mcpServers"`
	}
	if err := json.Unmarshal(rawMCP, &doc); err != nil {
		t.Fatalf("unmarshal mcp.json: %v", err)
	}
	hdrTemplates := doc.MCPServers["nectere"].Headers
	if len(hdrTemplates) == 0 {
		t.Fatalf("expected conv auth headers in mcp.json, got none: %s", rawMCP)
	}
	expand := func(v string) string {
		if strings.HasPrefix(v, "${") && strings.HasSuffix(v, "}") {
			return turnReq.ExtraEnv[v[2:len(v)-1]]
		}
		return v
	}

	callInit := func(headers map[string]string) int {
		t.Helper()
		payload := []byte(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"claude-test","version":"0.0.1"}}}`)
		r, err := http.NewRequest(http.MethodPost, ts.URL+"/mcp", bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Accept", "application/json, text/event-stream")
		for k, v := range headers {
			r.Header.Set(k, v)
		}
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatalf("POST /mcp: %v", err)
		}
		defer res.Body.Close()
		_, _ = io.Copy(io.Discard, res.Body)
		return res.StatusCode
	}

	expanded := make(map[string]string, len(hdrTemplates))
	for k, v := range hdrTemplates {
		expanded[k] = expand(v)
	}
	if code := callInit(expanded); code != http.StatusOK {
		t.Fatalf("POST /mcp with expanded conv auth headers = %d, want 200", code)
	}
	tampered := make(map[string]string, len(expanded))
	for k, v := range expanded {
		tampered[k] = v
	}
	tampered[HeaderConvSig] = strings.Repeat("0", len(tampered[HeaderConvSig]))
	if code := callInit(tampered); code != http.StatusUnauthorized {
		t.Fatalf("POST /mcp with tampered conv sig = %d, want 401", code)
	}
	if code := callInit(nil); code != http.StatusUnauthorized {
		t.Fatalf("POST /mcp without headers = %d, want 401", code)
	}
}
