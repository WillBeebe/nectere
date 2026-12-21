package mcp_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestNormalizeBridgeSessionID(t *testing.T) {
	for in, want := range map[string]string{
		"  019b-grok:session_1.x ":   "019b-grok:session_1.x",
		"mcp-bridge-claude-0123abcd": "mcp-bridge-claude-0123abcd",
		"":                           "",
		"comlink:+15550100":          "",
		"has space":                  "",
		"slash/inside":               "",
		strings.Repeat("a", 161):     "",
	} {
		if got := mcp.NormalizeBridgeSessionID(in); got != want {
			t.Errorf("NormalizeBridgeSessionID(%q) = %q, want %q", in, got, want)
		}
	}
}

// Hook-less hosts (Grok Build) reach the daemon only through the stdio bridge;
// the bridge session identity must unlock coordinator tools on sidecar-token
// calls, never on other calls, and must lose to hook tickets.
func TestBridgeSessionFallbackIdentity(t *testing.T) {
	now := time.Date(2026, 12, 13, 16, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	h := newMCPExtHarness(t, true, clock)
	h.Exec.CursorTickets = mcp.NewCursorTicketStore(30*time.Second, 64, clock)

	const sess = "mcp-bridge-claude-0123456789abcdef"
	sidecarCtx := mcp.WithSidecarTokenAuth(context.Background())
	bridgeCtx := mcp.WithBridgeSession(sidecarCtx, sess)
	initArgs := func(title string) map[string]any {
		return map[string]any{"title": title, "goal_purpose": "bridge session identity"}
	}

	// 1. Without sidecar-token auth the bridge identity is ignored.
	if res := h.Exec.Execute(mcp.WithBridgeSession(context.Background(), sess), "nex_swarm_init", initArgs("no-sidecar")); !res.IsError ||
		!strings.Contains(firstText(res), "unverified caller identity") {
		t.Fatalf("bridge session without sidecar auth must fail closed, got %+v", res)
	}
	// 2. Sidecar auth alone (no hooks, no bridge session) still fails closed.
	if res := h.Exec.Execute(sidecarCtx, "nex_swarm_init", initArgs("sidecar-only")); !res.IsError ||
		!strings.Contains(firstText(res), "unverified caller identity") {
		t.Fatalf("sidecar call without identity must fail closed, got %+v", res)
	}

	// 3. Sidecar + bridge session: coordinator tools work and anchor to the session.
	res := h.Exec.Execute(bridgeCtx, "nex_swarm_init", initArgs("bridge"))
	if res.IsError {
		t.Fatalf("bridge-session nex_swarm_init failed: %s", firstText(res))
	}
	snap, ok := res.StructuredContent.(*swarm.SwarmSnapshot)
	if !ok || snap == nil || snap.CoordinatorConvID != sess {
		t.Fatalf("expected coordinator %q, got ok=%t snap=%+v", sess, ok, snap)
	}
	if res := h.Exec.Execute(bridgeCtx, "nex_board_post", map[string]any{"swarm_id": snap.SwarmID, "text": "hello from a hook-less host"}); res.IsError {
		t.Fatalf("bridge-session nex_board_post failed: %s", firstText(res))
	}
	// nex_swarm_status without swarm_id resolves the swarm from the caller identity.
	if res := h.Exec.Execute(bridgeCtx, "nex_swarm_status", map[string]any{}); res.IsError {
		t.Fatalf("bridge-session nex_swarm_status without swarm_id failed: %s", firstText(res))
	}

	// 4. A hook ticket takes precedence over the bridge session.
	ticketArgs := initArgs("ticket-wins")
	if err := h.Exec.RegisterCursorTicket(mcp.CursorPreToolTicket{
		ConversationID: "hooked-conv-1",
		ToolName:       "nex_swarm_init",
		ArgsSHA256:     mcp.CanonicalArgsSHA256(ticketArgs),
	}); err != nil {
		t.Fatalf("RegisterCursorTicket: %v", err)
	}
	res = h.Exec.Execute(bridgeCtx, "nex_swarm_init", ticketArgs)
	if res.IsError {
		t.Fatalf("ticket nex_swarm_init failed: %s", firstText(res))
	}
	if snap2, _ := res.StructuredContent.(*swarm.SwarmSnapshot); snap2 == nil || snap2.CoordinatorConvID != "hooked-conv-1" {
		t.Fatalf("ticket identity must win over bridge session, got %+v", snap2)
	}
}
