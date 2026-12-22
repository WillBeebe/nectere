package claude

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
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

// Scoped swarm members (including remote child coordinators and forked
// member sessions) and read-only sessions must fail closed without a sidecar
// bearer fallback when ExecTokenResolver returns "" (e.g. after KillMember).
func TestScopedMemberAndReadOnlyWithoutExecTokenFailClosed(t *testing.T) {
	const sidecarToken = "sidecar-token-secret"
	cases := []struct {
		name           string
		tags           []string
		approvalPolicy string
		forkChild      bool
	}{
		{name: "swarm_member_tags", tags: []string{"nectere", "nexum-swarm:swm-1", "member:w1"}},
		{name: "member_tag_only", tags: []string{"member:w2"}},
		{name: "remote_child_coordinator", tags: []string{"nectere", "comlink-remote-child-coordinator", "member:coordinator"}},
		{name: "forked_swarm_member", tags: []string{"nexum-swarm:swm-1", "member:w1"}, forkChild: true},
		{name: "read_only_tag", tags: []string{"read_only"}},
		{name: "verifier_role_tag", tags: []string{"role:verifier"}},
		{name: "strict_approval_policy", approvalPolicy: "plan"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			var seenMCP []byte
			tr := &mockTransport{}
			tr.turnHandler = func(req TurnRequest) (TurnStream, error) {
				seenMCP, _ = os.ReadFile(req.MCPConfigPath)
				return newMockTurnStream(TurnEvent{Type: "result", Text: "ok"}), nil
			}
			drvRaw, err := harness.Open(context.Background(), harness.Config{
				Host:              harness.HostClaude,
				DataDir:           t.TempDir(),
				MCPURL:            "http://127.0.0.1:44199/mcp",
				AuthToken:         sidecarToken,
				ApprovalPolicy:    tc.approvalPolicy,
				ExecTokenResolver: func(string) string { return "" },
				Options:           map[string]any{"hmac_key": "hmac-key-secret", "transport": tr},
			})
			if err != nil {
				t.Fatalf("Open err = %v", err)
			}
			drv := drvRaw.(*Driver)
			t.Cleanup(func() { _ = drv.Close() })

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: tc.tags})
			if err != nil {
				t.Fatalf("StartCascade err = %v", err)
			}
			if tc.forkChild {
				convID, err = drv.ForkCascade(ctx, convID, lsclient.StartCascadeParams{})
				if err != nil {
					t.Fatalf("ForkCascade err = %v", err)
				}
			}
			if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "hello"}); err != nil {
				t.Fatalf("SendUserCascadeMessage err = %v", err)
			}
			if _, err := drv.WaitForConversationFullyIdle(ctx, convID, true); err != nil {
				t.Fatalf("Wait err = %v", err)
			}
			tr.mu.Lock()
			req := tr.turnReqs[len(tr.turnReqs)-1]
			tr.mu.Unlock()

			if bytes.Contains(seenMCP, []byte(sidecarToken)) {
				t.Fatalf("sidecar token leaked into mcp.json: %s", seenMCP)
			}
			var doc convAuthMCPDoc
			if err := json.Unmarshal(seenMCP, &doc); err != nil {
				t.Fatalf("invalid mcp.json %q: %v", seenMCP, err)
			}
			if h := doc.MCPServers["nectere"].Headers; len(h) != 0 {
				t.Fatalf("headers = %v, want none (fail closed)", h)
			}
			for _, k := range []string{envSidecarToken, envConvID, envConvSig} {
				if _, ok := req.ExtraEnv[k]; ok {
					t.Fatalf("unexpected %s in ExtraEnv: %v", k, req.ExtraEnv)
				}
			}
		})
	}
}

func TestCLITransportBuildEnvPreservesConvAuth(t *testing.T) {
	req, _ := runConvAuthTurn(t, harness.Config{
		AuthToken:         "sidecar-token-secret",
		ExecTokenResolver: func(string) string { return "" },
		Options:           map[string]any{"hmac_key": "hmac-key-secret"},
	})
	env := (&CLITransport{}).buildEnv(req.ExtraEnv, req.ExecToken)
	got := make(map[string]string, len(env))
	for _, kv := range env {
		if k, v, ok := strings.Cut(kv, "="); ok {
			got[k] = v
		}
	}
	for _, k := range []string{envSidecarToken, envConvID, envConvSig} {
		if got[k] == "" || got[k] != req.ExtraEnv[k] {
			t.Fatalf("buildEnv[%s] = %q, want %q", k, got[k], req.ExtraEnv[k])
		}
	}
}
