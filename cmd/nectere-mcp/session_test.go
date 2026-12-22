package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

func TestResolveBridgeSessionID(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	t.Run("prefers host session id", func(t *testing.T) {
		t.Setenv(envMCPSessionIdentity, "")
		t.Setenv("GROK_SESSION_ID", "019b-grok-session")
		t.Setenv(envNectereHost, "cursor")
		mcpReq(t, resolveBridgeSessionID() == "019b-grok-session", "got %q", resolveBridgeSessionID())
	})

	t.Run("fresh per-process random default for claude without host session", func(t *testing.T) {
		t.Setenv("GROK_SESSION_ID", "")
		t.Setenv(envNectereHost, "claude")
		for _, mode := range []string{"", "auto", "on", "1"} {
			t.Setenv(envMCPSessionIdentity, mode)
			a, b := resolveBridgeSessionID(), resolveBridgeSessionID()
			mcpReq(t, a != b, "mode=%q: expected distinct per-process IDs, got identical %q", mode, a)
			for _, id := range []string{a, b} {
				mcpReq(t, strings.HasPrefix(id, "mcp-bridge-claude-") && mcp.NormalizeBridgeSessionID(id) == id, "mode=%q: got %q", mode, id)
				mcpReq(t, len(strings.TrimPrefix(id, "mcp-bridge-claude-")) == 32, "mode=%q: expected 32 hex chars in %q", mode, id)
			}
		}
	})

	t.Run("opt-in stable deterministic per-host fallback", func(t *testing.T) {
		t.Setenv("GROK_SESSION_ID", "")
		t.Setenv(envNectereHost, "claude")
		t.Setenv(envMCPSessionIdentity, "stable")
		a, b := resolveBridgeSessionID(), resolveBridgeSessionID()
		mcpReq(t, a == b && strings.HasPrefix(a, "mcp-bridge-claude-") && mcp.NormalizeBridgeSessionID(a) == a, "got %q / %q", a, b)
		mcpReq(t, len(strings.TrimPrefix(a, "mcp-bridge-claude-")) == 16, "expected 16 hex chars in %q", a)

		t.Setenv(envMCPSessionIdentity, "STABLE")
		mcpReq(t, resolveBridgeSessionID() == a, "stable mode should be case-insensitive")

		t.Setenv(envNectereHost, "cursor")
		c := resolveBridgeSessionID()
		mcpReq(t, c != a && strings.HasPrefix(c, "mcp-bridge-cursor-"), "per-host ids must differ: %q vs %q", a, c)
	})

	t.Run("odd host label falls back to auto", func(t *testing.T) {
		t.Setenv(envMCPSessionIdentity, "")
		t.Setenv("GROK_SESSION_ID", "")
		t.Setenv(envNectereHost, "we ird/host")
		got := resolveBridgeSessionID()
		mcpReq(t, strings.HasPrefix(got, "mcp-bridge-auto-") && mcp.NormalizeBridgeSessionID(got) == got, "got %q", got)

		t.Setenv(envMCPSessionIdentity, "stable")
		stableA, stableB := resolveBridgeSessionID(), resolveBridgeSessionID()
		mcpReq(t, stableA == stableB && strings.HasPrefix(stableA, "mcp-bridge-auto-") && mcp.NormalizeBridgeSessionID(stableA) == stableA, "got %q / %q", stableA, stableB)
	})

	t.Run("disabled", func(t *testing.T) {
		t.Setenv("GROK_SESSION_ID", "019b-grok-session")
		for _, v := range []string{"off", "0", "false", "none"} {
			t.Setenv(envMCPSessionIdentity, v)
			mcpReq(t, resolveBridgeSessionID() == "", "%s: got %q", v, resolveBridgeSessionID())
		}
	})

	t.Run("explicit id and invalid explicit id", func(t *testing.T) {
		t.Setenv(envMCPSessionIdentity, "my-team-coordinator")
		mcpReq(t, resolveBridgeSessionID() == "my-team-coordinator", "got %q", resolveBridgeSessionID())
		t.Setenv(envMCPSessionIdentity, "comlink:spoof")
		mcpReq(t, resolveBridgeSessionID() == "", "synthetic explicit id must be rejected, got %q", resolveBridgeSessionID())
	})
}

func TestForwardToolCallSendsBridgeSessionHeader(t *testing.T) {
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Header.Get(mcp.HeaderBridgeSession))
		_ = json.NewEncoder(w).Encode(mcp.CallResult{Content: []mcp.ContentBlock{{Type: "text", Text: "ok"}}})
	}))
	defer srv.Close()
	port := serverPort(t, srv)
	b := newTestBridge(func() (*mcp.RuntimeInfo, string, error) {
		return &mcp.RuntimeInfo{Port: port, Token: "tok"}, "", nil
	}, nil)

	b.sessionID = "mcp-bridge-claude-0123456789abcdef"
	res := b.forwardToolCall("nex_swarm_status", map[string]any{})
	mcpReq(t, !res.IsError, "res=%+v", res)
	b.sessionID = ""
	res = b.forwardToolCall("nex_swarm_status", map[string]any{})
	mcpReq(t, !res.IsError, "res=%+v", res)
	mcpReq(t, len(seen) == 2 && seen[0] == "mcp-bridge-claude-0123456789abcdef" && seen[1] == "", "seen=%q", seen)
}
