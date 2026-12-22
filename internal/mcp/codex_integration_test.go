package mcp

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/scriptum"
	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestCodexSwarmSession(t *testing.T) {
	const coord = "memory-owner"
	h := newMCPTestHarness(t)
	sid, convs := h.initWithMembers(t, coord, "Codex", "Share signed records", nil, []map[string]any{
		{"name": "alice", "role": "worker", "brief": "Write"},
		{"name": "bob", "role": "worker", "brief": "Read"},
		{"name": "other", "role": "worker", "brief": "Unrelated"},
	})
	alice, bob, other := convs["alice"], convs["bob"], convs["other"]
	call := func(who string, fields map[string]any) *swarm.CodexResponse {
		t.Helper()
		fields["swarm_id"] = sid
		return h.mustCall(t, who, "nex_codex", fields).StructuredContent.(*swarm.CodexResponse)
	}
	fail := func(who string, fields map[string]any, want string) {
		t.Helper()
		fields["swarm_id"] = sid
		h.assertErr(t, who, "nex_codex", fields, want)
	}
	open := map[string]any{"action": "open", "writers": []string{"alice", "bob"}}
	if call(coord, map[string]any{"action": "status"}).Active {
		t.Fatal("unexpected database")
	}
	fail(alice, open, "coordinator")
	fail(coord, map[string]any{"action": "open", "writers": []string{"alice", "alice"}}, "duplicate")
	opened := call(coord, open)
	if !opened.Active || opened.Session == "" || opened.Ring == "" || opened.Quorum != 2 || opened.Replicas != 3 || opened.Partitions != 4096 {
		t.Fatalf("missing database identity: %+v", opened)
	}
	fail(coord, open, "already open")
	id := opened.Session
	put := map[string]any{"action": "put", "session": id, "value": "private to participants ✓"}
	get := map[string]any{"action": "get", "session": id, "writer": "alice"}
	fail(coord, put, "enrolled")
	fail(bob, get, "not found")
	fail(other, get, "participant")
	fail(alice, mergeArgs(put, map[string]any{"writer": "bob"}), "only valid for get")
	fail(bob, map[string]any{"action": "get", "session": id}, "requires a writer")
	fail(coord, mergeArgs(get, map[string]any{"value": "unexpected"}), "only valid for put")
	fail(bob, map[string]any{"action": "put", "value": "stale", "session": "wrong"}, "session")
	fail(alice, map[string]any{"action": "put", "session": id, "value": strings.Repeat("α", 4097)}, "8192")
	first := call(alice, put)
	again := call(alice, put)
	if first.Certificate == nil || again.Certificate == nil || first.Certificate.Digest != again.Certificate.Digest || first.Records != 1 || again.Records != 1 || first.Value != "" {
		t.Fatal("bad write receipt or unsafe retry")
	}
	fail(alice, map[string]any{"action": "put", "session": id, "value": "replacement"}, "conflict")
	for _, reader := range []string{bob, coord} {
		got := call(reader, get)
		if got.Value != put["value"] || got.Certificate.Digest != first.Certificate.Digest {
			t.Fatal("read did not return certified value")
		}
	}
	status := call(bob, map[string]any{"action": "status"})
	if status.Records != 1 || status.Session != id || status.Value != "" {
		t.Fatal("unexpected status")
	}
	closeSession := map[string]any{"action": "close", "session": id}
	fail(bob, closeSession, "coordinator")
	if call(coord, closeSession).Active {
		t.Fatal("session stayed open")
	}
	next := call(coord, open)
	if next.Session == id || next.Records != 0 {
		t.Fatal("session replayed old records")
	}
	fail(bob, get, "session")
	fail(coord, closeSession, "session")
}

func TestCodexScriptumPublication(t *testing.T) {
	const coord, path, task, base = "codex-owner", "policy.go", "policy", "const delay = 5 * Second\n"
	root := t.TempDir()
	t.Setenv(swarm.EnvScriptumRoot, root)
	if err := os.WriteFile(filepath.Join(root, path), []byte(base), 0600); err != nil {
		t.Fatal(err)
	}
	h := newMCPTestHarness(t)
	sid, convs := h.initWithMembers(t, coord, "Codex and Scriptum", "Edit one file", map[string]any{"workspace_uris": []string{root}}, []map[string]any{
		{"name": "owner", "role": "worker", "brief": "Integrate"},
		{"name": "units", "role": "worker", "brief": "Units"},
		{"name": "review", "role": "verifier", "brief": "Review"},
	})
	owner, units, witness := convs["owner"], convs["units"], convs["review"]
	h.runAll(t, sid,
		stepMCP{coord, "nex_task_create", map[string]any{"name": task, "purpose": "Change interval", "owned_paths": []string{path}, "outputs": []string{"patch", "scriptum"}, "witnesses": []string{"review"}}},
		stepMCP{owner, "nex_task_claim", map[string]any{"task_name": task}},
	)
	ws := scriptumCalls{t, h, sid, task}
	open := map[string]any{"path": path, "backend": "codex", "contributors": []string{"units"}}
	ws.fail(coord, "open", mergeArgs(open, map[string]any{"replicated": true}), "choose")
	// A conflict must never let the integrator publish a partial round.
	old := ws.do(coord, "open", open)
	conflict := map[string]any{"revision": old.Revision, "offset": strings.Index(base, "5"), "before": "5", "after": "3", "reason": "Lower the delay"}
	ws.do(owner, "edit", conflict)
	ws.do(units, "edit", mergeArgs(conflict, map[string]any{"after": "4"}))
	disputed := ws.do(coord, "sync", nil)
	if len(disputed.Draft.Conflicts) != 2 || disputed.Draft.Text != base {
		t.Fatal("conflicting proposals were not withheld")
	}
	ws.fail(owner, "report", map[string]any{"revision": disputed.Revision}, "discard and reopen")
	ws.do(coord, "discard", nil)
	start := ws.do(coord, "open", open)
	if start.Backend != "codex" || start.Draft.Text != base || start.Revision == old.Revision {
		t.Fatal("Codex backend not selected")
	}
	ws.fail(owner, "edit", conflict, "conflict")
	first := map[string]any{"revision": start.Revision, "offset": strings.Index(base, "5"), "before": "5", "after": "250", "reason": "Use four equal intervals"}
	var frame string
	if link.Available {
		sent := h.mustCall(t, units, "nex_fari", map[string]any{"swarm_id": sid, "action": "send", "task_name": task, "peer": "owner", "kind": "say", "text": "private interval suggestion"}).StructuredContent.(*swarm.FariResponse)
		frame = sent.Frames[0].ID
		first["fari_id"] = frame
	}
	ws.do(owner, "edit", first)
	ws.do(owner, "edit", first)
	ws.fail(coord, "sync", nil, "1 of 2")
	ws.do(units, "edit", map[string]any{"revision": start.Revision, "offset": strings.Index(base, "Second"), "before": "Second", "after": "Millisecond", "reason": "Use milliseconds"})
	view := ws.do(coord, "sync", nil)
	if view.Draft.Text != "const delay = 250 * Millisecond\n" || view.Revision == start.Revision {
		t.Fatal("wrong merged result")
	}
	final := map[string]any{"revision": view.Revision}
	ws.fail(coord, "apply", final, "accepted")
	ws.do(owner, "report", final)
	sealed := ws.do(witness, "read", nil)
	if !sealed.Draft.Sealed || sealed.Revision != view.Revision {
		t.Fatal("witness could not replay the reported round")
	}
	proof := h.sc(t, witness, "nex_artifact_read", map[string]any{"swarm_id": sid, "task_name": task, "slot": "scriptum", "max_bytes": -1})["content"].(string)
	var evidence struct{ Plan scriptum.RingPlan }
	if err := json.Unmarshal([]byte(proof), &evidence); err != nil {
		t.Fatal(err)
	}
	replay, err := scriptum.ReplayRing(evidence.Plan, base, view.Revision, scriptum.Submission{Evidence: proof, Patch: view.Draft.Patch})
	if err != nil || replay.Text != view.Draft.Text || strings.Contains(proof, "private interval suggestion") {
		t.Fatalf("independent replay: %v", err)
	}
	if verified, err := scriptum.Replay(base, view.Revision, proof); err != nil || verified.Patch != view.Draft.Patch {
		t.Fatalf("workspace replay: %v", err)
	}
	if frame != "" {
		found := false
		for _, decision := range replay.Decisions {
			if decision.FariID == frame {
				found = true
			}
		}
		if !found {
			t.Fatal("lost verified Fari citation")
		}
	}
	if got, err := scriptum.ReadBase(root, path); err != nil || got != base {
		t.Fatal("wrote before acceptance")
	}
	h.runAll(t, sid,
		stepMCP{witness, "nex_witness_review", map[string]any{"task_name": task, "dissent": false, "assessment": "Replayed the Codex proof"}},
		stepMCP{coord, "nex_task_resolve", map[string]any{"task_name": task, "outcome": "accept", "reason": "Checked both edits"}},
	)
	ws.do(coord, "apply", final)
	if got, err := scriptum.ReadBase(root, path); err != nil || got != view.Draft.Text {
		t.Fatal("verified postimage not published")
	}
	ws.fail(coord, "apply", final, "no open")
}
