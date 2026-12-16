package mcp

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestCodexDispatchRequiresVerifiedLocalMembership(t *testing.T) {
	def := assertToolProps(t, "nex_codex", "swarm_id", "action", "writers", "session", "writer", "value")
	if !slices.Equal(def.InputSchema["required"].([]string), []string{"swarm_id", "action"}) {
		t.Fatal("Codex requires explicit swarm and action")
	}
	workspace := assertToolProps(t, "nex_workspace", "backend")
	backend := workspace.InputSchema["properties"].(map[string]any)["backend"].(map[string]any)
	if !slices.Equal(backend["enum"].([]string), []string{"codex"}) {
		t.Fatal("unexpected Scriptum backend schema")
	}
	const coord = "codex-scope-coordinator"
	h := newMCPTestHarness(t)
	sid := h.init(t, coord, "Codex access", "Enforce record privacy", nil).SwarmID
	h.assertErr(t, coord, "nex_codex", map[string]any{"action": "status"}, "swarm_id")
	for _, action := range []string{"open", "put", "get", "status", "close"} {
		args := map[string]any{"swarm_id": sid, "action": action}
		h.assertErr(t, "outsider", "nex_codex", args, "not authorized")
		for _, allow := range []bool{false, true} {
			h.Exec.AllowUnverified = allow
			res := h.unverified(coord, "mcp_nectere_nex_codex", args)
			if !res.IsError || !strings.Contains(firstTextBlock(res.Content), "unverified") {
				t.Fatalf("unsigned %s did not fail caller verification (allow_unverified=%v)", action, allow)
			}
		}
	}
	h.assertErr(t, coord, "nex_codex", map[string]any{"swarm_id": sid, "action": "open", "writers": []any{nil}}, "writers")
	h.assertErr(t, coord, "nex_workspace", map[string]any{"swarm_id": sid, "task_name": "task", "action": "scriptum_open", "backend": "other"}, "backend")
}

func TestCodexDispatchExactPrivateValue(t *testing.T) {
	const coord = "codex-wire-coordinator"
	h := newMCPTestHarness(t)
	sid, convs := h.initWithMembers(t, coord, "Codex arguments", "Keep record bytes intact", nil, []map[string]any{
		{"name": "writer", "role": "worker", "brief": "Write one record"},
	})
	writer := convs["writer"]
	res := h.mustCall(t, coord, "nex_codex", map[string]any{"swarm_id": sid, "action": "open", "writers": []string{"writer"}})
	session := res.StructuredContent.(*swarm.CodexResponse).Session
	put := map[string]any{"swarm_id": sid, "session": session, "action": "put"}
	for _, invalid := range []any{nil, "", 42, []any{"private"}, string([]byte{0xff}), strings.Repeat("π", 4097)} {
		r := h.call(writer, "nex_codex", mergeArgs(put, map[string]any{"value": invalid}))
		if !r.IsError || !strings.Contains(firstTextBlock(r.Content), "UTF-8") {
			t.Fatalf("did not reject invalid value of type %T", invalid)
		}
	}
	// Exactly 8192 bytes, including leading and trailing whitespace.
	value := " " + strings.Repeat("π", 4095) + "\n"
	for _, result := range []CallResult{
		h.mustCall(t, writer, "nex_codex", mergeArgs(put, map[string]any{"value": value})),
		h.mustCall(t, coord, "nex_codex", map[string]any{"swarm_id": sid, "action": "status"}),
	} {
		raw, err := json.Marshal(result)
		if err != nil || strings.Contains(string(raw), "π") || result.StructuredContent.(*swarm.CodexResponse).Records != 1 {
			t.Fatal("non-read result exposed a value or changed the record count")
		}
	}
	get := map[string]any{"swarm_id": sid, "session": session, "action": "get", "writer": "writer"}
	r := h.mustCall(t, coord, "nex_codex", get)
	var plain swarm.CodexResponse
	if err := json.Unmarshal([]byte(firstTextBlock(r.Content)), &plain); err != nil || plain.Value != value || r.StructuredContent.(*swarm.CodexResponse).Value != value {
		t.Fatal("authorized get did not preserve the exact value in both MCP representations")
	}
}

func TestLocalMemberOnlyWorkspaceBoundary(t *testing.T) {
	for _, action := range []string{"status", "join", "claim", "release", "note", "message", "read", "leave"} {
		if LocalMemberOnly("nex_workspace", map[string]any{"action": action}) {
			t.Fatalf("ordinary workspace action %q was restricted", action)
		}
	}
	h := newMCPTestHarness(t)
	h.Exec.AllowUnverified = true
	for _, args := range []map[string]any{
		{"action": "scriptum_open", "backend": "codex"},
		{"Action": " SCRIPTUM_READ "},
		{"action": "scriptum_edit", "Action": "status"},
		{"action": []any{"scriptum_report"}},
		{"action.0": "scriptum_apply"},
	} {
		if !LocalMemberOnly("mcp_nectere_nex_workspace", args) {
			t.Fatal("remote forwarding allowed for a Scriptum action")
		}
		if r := h.unverified("spoof", "nex_workspace", args); !r.IsError || !strings.Contains(firstTextBlock(r.Content), "unverified") {
			t.Fatal("unverified caller bypassed a Scriptum restriction")
		}
	}
}
