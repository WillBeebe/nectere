package claude

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/lsclient"
)

type convAuthMCPDoc struct {
	MCPServers map[string]struct {
		Type    string            `json:"type"`
		URL     string            `json:"url"`
		Headers map[string]string `json:"headers"`
	} `json:"mcpServers"`
}

// runConvAuthTurn sends one turn on a fresh session and returns the turn
// request and the mcp.json the transport saw.
func runConvAuthTurn(t *testing.T, cfg harness.Config) (TurnRequest, []byte) {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	var seenMCP []byte
	tr := &mockTransport{}
	tr.turnHandler = func(req TurnRequest) (TurnStream, error) {
		seenMCP, _ = os.ReadFile(req.MCPConfigPath)
		return newMockTurnStream(TurnEvent{Type: "result", Text: "ok"}), nil
	}
	cfg.Host = harness.HostClaude
	cfg.DataDir = t.TempDir()
	cfg.MCPURL = "http://127.0.0.1:44199/mcp"
	if cfg.Options == nil {
		cfg.Options = map[string]any{}
	}
	cfg.Options["transport"] = tr

	drvRaw, err := harness.Open(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Open err = %v", err)
	}
	drv := drvRaw.(*Driver)
	t.Cleanup(func() { _ = drv.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{})
	if err != nil {
		t.Fatalf("StartCascade err = %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "hello"}); err != nil {
		t.Fatalf("SendUserCascadeMessage err = %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, convID, true); err != nil {
		t.Fatalf("Wait err = %v", err)
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if len(tr.turnReqs) != 1 {
		t.Fatalf("turn requests = %d, want 1", len(tr.turnReqs))
	}
	return tr.turnReqs[0], seenMCP
}

// A conversation started from the dashboard is not a swarm member, so it has
// no exec token. It must still authenticate on /mcp, through the sidecar
// token and a signed conversation ID, without writing secrets to disk.
func TestNonMemberConversationUsesSignedConvHeaders(t *testing.T) {
	const sidecarToken = "sidecar-token-secret"
	const hmacKey = "hmac-key-secret"
	req, raw := runConvAuthTurn(t, harness.Config{
		AuthToken:         sidecarToken,
		ExecTokenResolver: func(string) string { return "" },
		Options:           map[string]any{"hmac_key": hmacKey},
	})

	if bytes.Contains(raw, []byte(sidecarToken)) || bytes.Contains(raw, []byte(hmacKey)) {
		t.Fatalf("secret leaked into mcp.json: %s", raw)
	}
	var doc convAuthMCPDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("invalid mcp.json %q: %v", raw, err)
	}
	srv := doc.MCPServers["nectere"]
	want := map[string]string{
		"X-Sidecar-Token":    "${NECTERE_SIDECAR_TOKEN}",
		"X-Nectere-Conv-ID":  "${NECTERE_CONV_ID}",
		"X-Nectere-Conv-Sig": "${NECTERE_CONV_SIG}",
	}
	if len(srv.Headers) != len(want) {
		t.Fatalf("headers = %v, want %v", srv.Headers, want)
	}
	for k, v := range want {
		if srv.Headers[k] != v {
			t.Fatalf("header %s = %q, want %q", k, srv.Headers[k], v)
		}
	}

	if req.ExecToken != "" {
		t.Fatalf("ExecToken = %q, want empty", req.ExecToken)
	}
	convID := req.ExtraEnv["NECTERE_CONV_ID"]
	if convID == "" {
		t.Fatalf("NECTERE_CONV_ID missing from env: %v", req.ExtraEnv)
	}
	if got := req.ExtraEnv["NECTERE_SIDECAR_TOKEN"]; got != sidecarToken {
		t.Fatalf("NECTERE_SIDECAR_TOKEN = %q, want sidecar token", got)
	}
	// The server checks this signature in verifyMCPConvHeaderSig.
	if got, wantSig := req.ExtraEnv["NECTERE_CONV_SIG"], activeconv.SignCaller(hmacKey, convID, 0, "mcp_conv_header"); got != wantSig {
		t.Fatalf("NECTERE_CONV_SIG = %q, want %q", got, wantSig)
	}
}

// Without a sidecar token the driver has nothing to authenticate with, so it
// keeps the previous header-less config.
func TestNonMemberConversationWithoutSidecarTokenHasNoHeaders(t *testing.T) {
	req, raw := runConvAuthTurn(t, harness.Config{
		ExecTokenResolver: func(string) string { return "" },
	})
	var doc convAuthMCPDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("invalid mcp.json %q: %v", raw, err)
	}
	if h := doc.MCPServers["nectere"].Headers; len(h) != 0 {
		t.Fatalf("headers = %v, want none", h)
	}
	if _, ok := req.ExtraEnv["NECTERE_CONV_SIG"]; ok {
		t.Fatalf("unexpected conv env: %v", req.ExtraEnv)
	}
}

// Swarm members keep their exec bearer token and never get conversation
// headers alongside it, which /mcp would reject.
func TestMemberConversationKeepsExecBearer(t *testing.T) {
	req, raw := runConvAuthTurn(t, harness.Config{
		AuthToken:         "sidecar-token-secret",
		ExecTokenResolver: func(string) string { return "nexexec1.member.token" },
	})
	var doc convAuthMCPDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("invalid mcp.json %q: %v", raw, err)
	}
	h := doc.MCPServers["nectere"].Headers
	if len(h) != 1 || h["Authorization"] != "Bearer ${NECTERE_EXEC_TOKEN}" {
		t.Fatalf("headers = %v, want only the exec bearer", h)
	}
	if _, ok := req.ExtraEnv["NECTERE_CONV_ID"]; ok {
		t.Fatalf("unexpected conv env for member: %v", req.ExtraEnv)
	}
}
