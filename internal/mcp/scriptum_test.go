package mcp

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/scriptum"
	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type scriptumCalls struct {
	t         *testing.T
	h         *mcpTestHarness
	sid, task string
}

func (s scriptumCalls) args(action string, fields map[string]any) map[string]any {
	return mergeArgs(map[string]any{"swarm_id": s.sid, "task_name": s.task, "action": "scriptum_" + action}, fields)
}

func (s scriptumCalls) do(conv, action string, fields map[string]any) *swarm.ScriptumResponse {
	s.t.Helper()
	return s.h.mustCall(s.t, conv, "nex_workspace", s.args(action, fields)).StructuredContent.(*swarm.ScriptumResponse)
}

func (s scriptumCalls) fail(conv, action string, fields map[string]any, want string) {
	s.t.Helper()
	s.h.assertErr(s.t, conv, "nex_workspace", s.args(action, fields), want)
}

func TestScriptumWorkspace(t *testing.T) {
	assertToolProps(t, "nex_scriptum", "task_name", "contributors", "replicated", "revision", "offset", "before", "after", "reason", "fari_id")
	const coord, task, path = "scriptum-coordinator", "change", "policy.go"
	const base = "package policy\n\nconst delay = 5 * Second\n"
	const result = "package policy\n\nconst delay = 250 * Millisecond\n"
	dir := t.TempDir()
	t.Setenv(swarm.EnvScriptumRoot, dir)
	file := filepath.Join(dir, path)
	write := func(text string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(text), 0644); err != nil {
			t.Fatal(err)
		}
	}
	check := func(text string) {
		t.Helper()
		got, err := os.ReadFile(file)
		if err != nil || string(got) != text {
			t.Fatalf("checkout %q, error %v, want %q", got, err, text)
		}
	}
	write(base)
	h := newMCPTestHarness(t)
	sid, convs := h.initWithMembers(t, coord, "Scriptum test", "Change a shared file", map[string]any{"workspace_uris": []string{dir}}, []map[string]any{
		{"name": "owner", "role": "worker", "brief": "Integrate"},
		{"name": "units", "role": "worker", "brief": "Set units"},
		{"name": "other", "role": "worker", "brief": "Unrelated"},
		{"name": "review", "role": "verifier", "brief": "Review changes"},
	})
	owner, units, witness := convs["owner"], convs["units"], convs["review"]
	h.runAll(t, sid,
		stepMCP{coord, "nex_task_create", map[string]any{"name": task, "purpose": "Update delay", "owned_paths": []string{path}, "outputs": []string{"patch", "scriptum"}, "witnesses": []string{"review"}}},
		stepMCP{owner, "nex_task_claim", map[string]any{"task_name": task}},
	)
	ws := scriptumCalls{t, h, sid, task}
	do, fail := ws.do, ws.fail
	open := map[string]any{"path": path, "contributors": []string{"units"}}
	if r := h.unverified(coord, "nex_workspace", ws.args("open", open)); !r.IsError {
		t.Fatal("unverified caller opened a draft")
	}
	fail(owner, "open", open, "coordinator")
	fail(coord, "open", map[string]any{"path": "elsewhere.go"}, "owned_paths")
	fail(coord, "open", map[string]any{"path": path, "contributors": []string{"review"}}, "distinct")
	t.Setenv(swarm.EnvScriptumRoot, t.TempDir())
	fail(coord, "open", open, "workspace")
	t.Setenv(swarm.EnvScriptumRoot, dir)
	start := do(coord, "open", open)
	if start.Draft.Text != base || start.Draft.Patch != "" || start.Draft.Sealed {
		t.Fatal("incorrect base")
	}
	fail(convs["other"], "read", nil, "participant")
	first := map[string]any{"revision": start.Revision, "offset": strings.Index(base, "5"), "before": "5", "after": "250", "reason": "Four intervals per second"}
	second := map[string]any{"revision": start.Revision, "offset": strings.Index(base, "Second"), "before": "Second", "after": "Millisecond", "reason": "Use milliseconds"}
	fail(coord, "sync", nil, "replicated")
	fail(owner, "resolve", first, "replicated")
	fail(witness, "edit", first, "invited")
	fail(convs["other"], "edit", first, "invited")
	do(owner, "edit", first)
	fail(units, "edit", first, "conflicting")
	edit := do(units, "edit", second)
	view := do(witness, "read", nil)
	if view.Draft.Text != result || view.Revision != edit.Revision || len(view.Draft.Decisions) != 2 || !strings.Contains(view.Draft.Patch, "+const delay = 250 * Millisecond") {
		t.Fatalf("wrong view: %+v", view.Draft)
	}
	check(base)
	final := map[string]any{"revision": view.Revision}
	h.assertErr(t, owner, "nex_work_report", map[string]any{"swarm_id": sid, "task_name": task, "content": view.Draft.Patch, "additional_slots": map[string]string{"scriptum": "unverified"}}, "scriptum_report")
	fail(units, "report", final, "leased worker")
	fail(owner, "report", map[string]any{"revision": start.Revision}, "conflicting")
	fail(coord, "apply", final, "accepted")
	do(owner, "report", final)
	if submitted := do(witness, "read", nil); !submitted.Draft.Sealed || submitted.Draft.Patch != view.Draft.Patch || submitted.Revision != view.Revision {
		t.Fatal("witness did not receive a replay of the submitted patch")
	}
	fail(owner, "edit", first, "active")
	fail(coord, "apply", final, "accepted")
	check(base)
	proof := h.sc(t, witness, "nex_artifact_read", map[string]any{"swarm_id": sid, "task_name": task, "slot": "scriptum", "max_bytes": -1})["content"].(string)
	patch := h.sc(t, witness, "nex_artifact_read", map[string]any{"swarm_id": sid, "task_name": task, "slot": "patch", "max_bytes": -1})["content"].(string)
	replayed, err := scriptum.Replay(base, view.Revision, proof)
	if err != nil || replayed.Text != result || replayed.Patch != patch {
		t.Fatalf("invalid sealed artifacts: %v", err)
	}
	h.runAll(t, sid,
		stepMCP{witness, "nex_witness_review", map[string]any{"task_name": task, "dissent": false, "assessment": "Checked both changes"}},
		stepMCP{coord, "nex_task_resolve", map[string]any{"task_name": task, "outcome": "accept", "reason": "Verified combined patch"}},
	)
	check(base)
	fail(owner, "apply", final, "coordinator")
	fail(coord, "apply", map[string]any{"revision": start.Revision}, "revision")
	// An accepted task has released its lease. A fresh writer must win
	// until that lease ends, even when the bytes still match the base.
	h.runAll(t, sid,
		stepMCP{coord, "nex_task_create", map[string]any{"name": "peer", "purpose": "Edit policy", "owned_paths": []string{path}, "witnesses": []string{"review"}}},
		stepMCP{convs["other"], "nex_task_claim", map[string]any{"task_name": "peer"}},
	)
	fail(coord, "apply", final, "leased by task")
	check(base)
	h.mustCall(t, coord, "nex_task_resolve", map[string]any{"swarm_id": sid, "task_name": "peer", "outcome": "cancel", "reason": "Release the test lease"})
	write("local changes\n")
	fail(coord, "apply", final, "differs from base")
	check("local changes\n")
	write(base)
	do(coord, "apply", final)
	check(result)
	fail(coord, "apply", final, "no open")
	check(result)
}

func TestScriptumRejectReclaim(t *testing.T) {
	const coord, path = "scriptum-rework", "sample"
	dir := t.TempDir()
	t.Setenv(swarm.EnvScriptumRoot, dir)
	if err := os.WriteFile(filepath.Join(dir, path), []byte("A\n"), 0600); err != nil {
		t.Fatal(err)
	}
	h := newMCPTestHarness(t)
	sid, convs := h.initWithMembers(t, coord, "Rework", "Discard an old revision", map[string]any{"workspace_uris": []string{dir}}, []map[string]any{
		{"name": "writer", "role": "worker", "brief": "Write"},
		{"name": "proof", "role": "verifier", "brief": "Review"},
	})
	writer, proof := convs["writer"], convs["proof"]
	h.runAll(t, sid,
		stepMCP{coord, "nex_task_create", map[string]any{"name": "work", "purpose": "Revise a line", "owned_paths": []string{path}, "outputs": []string{"patch", "scriptum"}, "witnesses": []string{"proof"}}},
		stepMCP{writer, "nex_task_claim", map[string]any{"task_name": "work"}},
	)
	ws := scriptumCalls{t, h, sid, "work"}
	open := func() string {
		return ws.do(coord, "open", map[string]any{"path": path}).Revision
	}
	base := open()
	edit := map[string]any{"revision": base, "offset": 1, "before": "", "after": "  ", "reason": "Pad with spaces"}
	head := ws.do(writer, "edit", edit).Revision
	rev := map[string]any{"revision": head}
	ws.do(writer, "report", rev)
	if got := ws.do(proof, "read", nil).Draft.Text; got != "A  \n" {
		t.Fatalf("whitespace lost: %q", got)
	}
	h.runAll(t, sid,
		stepMCP{proof, "nex_witness_review", map[string]any{"task_name": "work", "dissent": true, "assessment": "Remove trailing spaces"}},
		stepMCP{coord, "nex_task_resolve", map[string]any{"task_name": "work", "outcome": "reject", "auto_reclaim": true, "reason": "Try again"}},
	)
	ws.fail(coord, "apply", rev, "generation changed")
	ws.fail(writer, "edit", edit, "generation changed")
	ws.do(coord, "discard", nil)
	if next := open(); next == base {
		t.Fatal("reused old draft identity")
	}
	ws.fail(writer, "edit", edit, "conflicting")
	if got, err := os.ReadFile(filepath.Join(dir, path)); err != nil || string(got) != "A\n" {
		t.Fatal("rejected edit reached disk", err)
	}
}

func TestScriptumReplicatedWorkspace(t *testing.T) {
	if !link.Available {
		t.Skip("replication needs the in-memory Comlink handset")
	}
	const coord, path, task = "scriptum-replicas", "palette", "colors"
	const base = "green blue red\n"
	const merged = "Green Azure Orange\n"
	const final = "Green Aqua Orange\n"
	dir := t.TempDir()
	t.Setenv(swarm.EnvScriptumRoot, dir)
	file := filepath.Join(dir, path)
	if err := os.WriteFile(file, []byte(base), 0600); err != nil {
		t.Fatal(err)
	}
	checkout := func(want string) os.FileInfo {
		t.Helper()
		data, err := os.ReadFile(file)
		if err != nil || string(data) != want {
			t.Fatalf("checkout %q, want %q, error %v", data, want, err)
		}
		fi, err := os.Stat(file)
		if err != nil {
			t.Fatal(err)
		}
		return fi
	}
	original := checkout(base)
	h := newMCPTestHarness(t)
	sid, convs := h.initWithMembers(t, coord, "Replicas", "Edit a palette in memory", map[string]any{"workspace_uris": []string{dir}}, []map[string]any{
		{"name": "owner", "role": "worker", "brief": "Integrate"},
		{"name": "first", "role": "worker", "brief": "Choose blue"},
		{"name": "second", "role": "worker", "brief": "Choose red"},
		{"name": "review", "role": "verifier", "brief": "Review colors"},
	})
	owner, first, second, witness := convs["owner"], convs["first"], convs["second"], convs["review"]
	h.runAll(t, sid,
		stepMCP{coord, "nex_task_create", map[string]any{"name": task, "purpose": "Update colors", "owned_paths": []string{path}, "outputs": []string{"patch", "scriptum"}, "witnesses": []string{"review"}}},
		stepMCP{owner, "nex_task_claim", map[string]any{"task_name": task}},
	)
	ws := scriptumCalls{t, h, sid, task}
	do, fail := ws.do, ws.fail
	edit := func(revision string, offset int, before, after string) map[string]any {
		return map[string]any{"revision": revision, "offset": offset, "before": before, "after": after, "reason": "Choose " + after}
	}
	rev := func(id string) map[string]any { return map[string]any{"revision": id} }
	open := func(names ...string) map[string]any {
		return map[string]any{"path": path, "replicated": true, "contributors": names}
	}
	fail(coord, "open", open(), "1 or 2")
	fail(coord, "open", open("first", "second", "third"), "1 or 2")
	fail(coord, "open", open("first", "first"), "duplicate")
	fail(coord, "open", open("first", "review"), "distinct")
	start := do(coord, "open", open("first", "second")).Revision
	firstHead := do(owner, "edit", edit(start, 0, "green", "Green")).Revision
	do(first, "edit", edit(start, 6, "blue", "Azure"))
	do(second, "edit", edit(start, 11, "red", "Orange"))
	for who, want := range map[string]string{
		owner: "Green blue red\n", first: "green Azure red\n", second: "green blue Orange\n",
		coord: "Green blue red\n", witness: "Green blue red\n",
	} {
		if got := do(who, "read", nil).Draft.Text; got != want {
			t.Fatalf("%s saw %q, want own view %q", who, got, want)
		}
	}
	fail(witness, "sync", nil, "invited")
	fail(owner, "report", rev(firstHead), "sync")
	checkout(base)
	shared := do(first, "sync", nil)
	for _, who := range []string{owner, first, second} {
		got := do(who, "read", nil)
		if got.Revision != shared.Revision || got.Draft.Text != merged || len(got.Draft.Conflicts) != 0 {
			t.Fatalf("inconsistent sync on %s: %+v", who, got.Draft)
		}
	}

	// Withhold overlapping proposals until the lease owner reconciles them.
	do(first, "edit", edit(shared.Revision, 6, "Azure", "Cyan"))
	do(second, "edit", edit(shared.Revision, 6, "Azure", "Teal"))
	contested := do(coord, "sync", nil)
	if contested.Draft.Text != merged || len(contested.Draft.Conflicts) != 2 || len(contested.Draft.Pending) != 2 {
		t.Fatalf("expected both withheld proposals: %+v", contested.Draft)
	}
	fail(owner, "report", rev(contested.Revision), "conflicting")
	var proposal string
	for id, e := range contested.Draft.Pending {
		if e.After == "Cyan" {
			proposal = id
		}
	}
	if proposal == "" {
		t.Fatal("lost the first writer's proposal")
	}
	const explanation = "Aqua is an alias for Cyan in CSS and matches our palette."
	message := h.mustCall(t, first, "nex_fari", map[string]any{
		"swarm_id": sid, "task_name": task, "peer": "owner", "decision": proposal,
		"action": "send", "kind": "say", "text": explanation,
	}).StructuredContent.(*swarm.FariResponse)
	if len(message.Frames) == 0 || message.Frames[0].ID == "" {
		t.Fatal("missing signed Fari frame")
	}
	received := h.mustCall(t, owner, "nex_fari", map[string]any{
		"swarm_id": sid, "task_name": task, "peer": "first", "decision": proposal, "action": "read",
	}).StructuredContent.(*swarm.FariResponse)
	if len(received.Frames) != 1 || received.Frames[0].Text != explanation || received.Frames[0].ID != message.Frames[0].ID || received.Root != message.Root {
		t.Fatal("the owner's verified conversation differs from the sender's")
	}
	frame := received.Frames[0].ID
	resolution := edit(contested.Revision, 6, "Azure", "Aqua")
	fail(first, "resolve", resolution, "leased worker")
	fail(owner, "resolve", rev(contested.Revision), "offset")
	resolution["fari_id"] = strings.Repeat("0", 64)
	fail(owner, "resolve", resolution, "verified frame")
	resolution["fari_id"] = frame
	resolved := do(owner, "resolve", resolution)
	fail(owner, "report", rev(resolved.Revision), "sync")
	view := do(owner, "sync", nil)
	if view.Draft.Text != final || len(view.Draft.Conflicts) != 0 || len(view.Draft.Pending) != 0 {
		t.Fatalf("resolution did not converge: %+v", view.Draft)
	}
	do(owner, "report", rev(view.Revision))
	fail(coord, "sync", nil, "active")
	review := do(witness, "read", nil)
	if !review.Draft.Sealed || review.Draft.Text != final || review.Revision != view.Revision {
		t.Fatal("witness did not see the resolved revision")
	}
	proof := h.sc(t, witness, "nex_artifact_read", map[string]any{"swarm_id": sid, "task_name": task, "slot": "scriptum", "max_bytes": -1})["content"].(string)
	replayed, err := scriptum.Replay(base, view.Revision, proof)
	if err != nil || replayed.Text != final || replayed.Patch != review.Draft.Patch {
		t.Fatalf("could not independently replay replicated edits: %v", err)
	}
	// The final decision still cites both withheld proposals.
	var parents []string
	for _, d := range replayed.Decisions {
		if strings.Contains(d.Reason, explanation) {
			t.Fatal("private Fari message appeared in an edit reason")
		}
		if strings.Contains(d.Reason, "Choose Aqua") && strings.Contains(d.Reason, frame) && d.FariID == frame {
			parents = d.Parents
		}
	}
	if len(parents) == 0 {
		t.Fatal("replayed resolution lacks the Fari frame reference")
	}
	for _, id := range contested.Draft.Conflicts {
		if !slices.Contains(parents, id) || replayed.Decisions[id].Reason != contested.Draft.Pending[id].Reason {
			t.Fatalf("resolution lost the provenance of %q", id)
		}
	}
	h.runAll(t, sid,
		stepMCP{witness, "nex_witness_review", map[string]any{"task_name": task, "dissent": false, "assessment": "Verified the integrated palette"}},
		stepMCP{coord, "nex_task_resolve", map[string]any{"task_name": task, "outcome": "accept", "reason": "Approved combined result"}},
	)
	if !os.SameFile(original, checkout(base)) {
		t.Fatal("checkout replaced before publication")
	}
	do(coord, "apply", rev(view.Revision))
	published := checkout(final)
	fail(coord, "apply", rev(view.Revision), "no open")
	if os.SameFile(original, published) || !os.SameFile(published, checkout(final)) {
		t.Fatal("expected one file replacement")
	}
}

func TestScriptumReplicatedOneContributorMCP(t *testing.T) {
	if !link.Available {
		t.Skip("replication needs the in-memory Comlink handset")
	}
	const coord, path, task = "scriptum-rep-2w", "cfg.txt", "two-writers"
	const base = "a=1\nb=2\n"
	dir := t.TempDir()
	t.Setenv(swarm.EnvScriptumRoot, dir)
	if err := os.WriteFile(filepath.Join(dir, path), []byte(base), 0600); err != nil {
		t.Fatal(err)
	}
	h := newMCPTestHarness(t)
	sid, convs := h.initWithMembers(t, coord, "Rep2", "Two-writer replicated draft", map[string]any{"workspace_uris": []string{dir}}, []map[string]any{
		{"name": "owner", "role": "worker", "brief": "Owner"},
		{"name": "helper", "role": "worker", "brief": "Helper"},
		{"name": "review", "role": "verifier", "brief": "Review"},
	})
	h.runAll(t, sid,
		stepMCP{coord, "nex_task_create", map[string]any{"name": task, "purpose": "Edit cfg", "owned_paths": []string{path}, "outputs": []string{"patch", "scriptum"}, "witnesses": []string{"review"}}},
		stepMCP{convs["owner"], "nex_task_claim", map[string]any{"task_name": task}},
	)
	ws := scriptumCalls{t, h, sid, task}
	opened := ws.do(coord, "open", map[string]any{"path": path, "replicated": true, "contributors": []string{"helper"}})
	ws.do(convs["owner"], "edit", map[string]any{"revision": opened.Revision, "offset": 2, "before": "1", "after": "10", "reason": "bump a"})
	ws.do(convs["helper"], "edit", map[string]any{"revision": opened.Revision, "offset": 6, "before": "2", "after": "20", "reason": "bump b"})
	merged := ws.do(convs["helper"], "sync", nil)
	if merged.Draft == nil || merged.Draft.Text != "a=10\nb=20\n" {
		t.Fatalf("unexpected 1-contributor replicated merge: %+v", merged)
	}
}

func TestBlackboardSignedPutAndStatusFariUnreadMCP(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	assertToolProps(t, "nex_blackboard_put", "signed")
	assertToolProps(t, "nex_fari", "unread_only", "wait_seconds")

	h := newMCPTestHarness(t)
	sid, convs := h.initWithMembers(t, "mcp-bb-fari-coord", "Signed BB + Fari Unread", "Verify signed blackboard and status unread metadata", nil, []map[string]any{
		{"name": "alice", "role": "worker", "brief": "Sender"},
		{"name": "bob", "role": "worker", "brief": "Receiver"},
	})
	alice, bob := convs["alice"], convs["bob"]

	bbRes := h.mustCall(t, alice, "nex_blackboard_put", map[string]any{
		"swarm_id": sid, "kind": "contract", "domain": "api", "title": "Signed Contract", "body": "v1 immutable", "signed": true,
	})
	entry, ok := bbRes.StructuredContent.(*swarm.BlackboardEntry)
	if !ok || entry.SignerPublicID == "" || len(entry.Signature) == 0 {
		t.Fatalf("expected signed blackboard entry, got %#v", bbRes.StructuredContent)
	}

	const privateSecret = "PRIVATE-FARI-TEXT-MUST-NOT-LEAK-IN-STATUS"
	h.mustCall(t, alice, "nex_fari", map[string]any{
		"swarm_id": sid, "action": "send", "peer": "bob", "kind": "say", "text": privateSecret,
	})

	statusRes := h.mustCall(t, bob, "nex_swarm_status", map[string]any{"swarm_id": sid})
	statusMap := statusRes.StructuredContent.(map[string]any)
	unread, ok := statusMap["fari_unread_threads"].([]swarm.FariUnreadThread)
	if !ok || len(unread) != 1 || unread[0].Peer != "alice" || unread[0].UnreadCount != 1 {
		t.Fatalf("expected fari_unread_threads in nex_swarm_status, got %#v", statusMap["fari_unread_threads"])
	}
	if strings.Contains(firstTextBlock(statusRes.Content), privateSecret) {
		t.Fatal("nex_swarm_status leaked private Fari plaintext")
	}

	readRes := h.mustCall(t, bob, "nex_fari", map[string]any{
		"swarm_id": sid, "action": "read", "peer": "alice", "unread_only": true,
	}).StructuredContent.(*swarm.FariResponse)
	if len(readRes.Frames) != 1 || readRes.Frames[0].Text != privateSecret {
		t.Fatalf("unread_only read failed: %+v", readRes)
	}

	statusAfter := h.mustCall(t, bob, "nex_swarm_status", map[string]any{"swarm_id": sid}).StructuredContent.(map[string]any)
	if _, exists := statusAfter["fari_unread_threads"]; exists {
		t.Fatalf("expected fari_unread_threads cleared after unread_only read, got %#v", statusAfter["fari_unread_threads"])
	}
}
