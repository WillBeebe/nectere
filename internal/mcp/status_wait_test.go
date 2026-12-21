package mcp

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// Reproduce with a synthetic board, no model calls:
//
//	go test ./internal/mcp -run '^TestSwarmStatusDigestPoll$' -count=1 -v -artifacts -outputdir "$(mktemp -d)"
//
// Tokenize each artifact's content[0].text separately from its raw JSON (e.g.
// tiktoken 0.14.0, o200k_base). A client may expose either view. Count request
// arguments separately: the digest adds a field to each subsequent poll.
func TestSwarmStatusDigestPoll(t *testing.T) {
	assertToolProps(t, "nex_swarm_status", "status_digest", "after_seq")
	h := newMCPTestHarness(t)
	const coord = "coord"
	h.init(t, coord, "Poll", "Verify the source files", nil)
	tasks := make([]map[string]any, 100)
	for i := range tasks {
		tasks[i] = map[string]any{
			"name": fmt.Sprintf("check_%03d", i), "purpose": fmt.Sprintf("Review file %d", i),
			"acceptance_criteria": "Cite the relevant lines and verify the findings.", "read_only": true,
		}
	}
	h.mustCall(t, coord, "nex_task_create", map[string]any{"tasks": tasks})
	full := h.mustCall(t, coord, "nex_swarm_status", map[string]any{"status_digest": "start"})
	data := full.StructuredContent.(map[string]any)
	snap := data["swarm"].(*swarm.SwarmSnapshot)
	digest, _ := data["status_digest"].(string)
	if digest == "" || len(snap.Tasks) != len(tasks) || !strings.Contains(firstTextBlock(full.Content), digest) {
		t.Fatal("initial request must include full tasks and a digest in both response formats")
	}
	seq := int(snap.BoardSeq)
	h.Mgr.RecordMCPActivity(coord)
	args := map[string]any{"status_digest": digest, "after_seq": seq}
	short := h.mustCall(t, coord, "nex_swarm_status", mergeArgs(args, map[string]any{"wait_seconds": 1}))
	reply := short.StructuredContent.(map[string]any)
	if reply["unchanged"] != true || reply["status_digest"] != digest || !strings.Contains(firstTextBlock(short.Content), digest) {
		t.Fatalf("idle poll failed to reuse digest %q, got %v", digest, reply["status_digest"])
	}
	cursor := reply["swarm"].(map[string]any)
	if cursor["swarm_id"] != snap.SwarmID || cursor["board_seq"] != snap.BoardSeq || cursor["status"] != snap.Status {
		t.Fatalf("invalid cursor: %v", cursor)
	}
	legacy := h.mustCall(t, coord, "nex_swarm_status", map[string]any{"after_seq": seq})
	if legacy.StructuredContent.(map[string]any)["status_digest"] != nil || strings.Contains(firstTextBlock(legacy.Content), "status_digest=") {
		t.Fatal("default status unexpectedly opted into digest mode")
	}
	fullWire, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	shortWire, err := json.Marshal(short)
	if err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, filepath.Join(t.ArtifactDir(), "status-full.json"), fullWire, 0600)
	mustWriteFile(t, filepath.Join(t.ArtifactDir(), "status-unchanged.json"), shortWire, 0600)
	t.Logf("100 tasks: full/unchanged JSON %d/%d bytes, text %d/%d bytes", len(fullWire), len(shortWire), len(firstTextBlock(legacy.Content)), len(firstTextBlock(short.Content)))
	if len(shortWire)*10 >= len(fullWire) || len(firstTextBlock(short.Content))*10 >= len(firstTextBlock(legacy.Content)) {
		t.Fatal("unchanged reply should omit the repeated snapshot and task list")
	}
	for _, opts := range []map[string]any{
		{"status_digest": digest}, {"status_digest": "stale", "after_seq": seq},
		{"status_digest": digest, "after_seq": seq - 1}, mergeArgs(args, map[string]any{"include_quota": true}),
	} {
		got := h.sc(t, coord, "nex_swarm_status", opts)
		if _, ok := got["swarm"].(*swarm.SwarmSnapshot); !ok || got["unchanged"] != nil {
			t.Fatalf("expected full status for %v", opts)
		}
	}
	h.mustCall(t, coord, "nex_board_post", map[string]any{"text": "A new requirement"})
	changed := h.sc(t, coord, "nex_swarm_status", args)
	if changed["swarm"].(*swarm.SwarmSnapshot).BoardSeq == snap.BoardSeq || changed["status_digest"] == digest {
		t.Fatal("changed board must return a new full status")
	}
}

func TestSwarmStatusDigestPreservesAttention(t *testing.T) {
	h := newMCPTestHarness(t)
	const coord = "coord"
	snap := h.init(t, coord, "Poll", "Check the evidence", nil)
	if err := h.Mgr.EmitEscalation(snap.SwarmID, swarm.AttentionEvent{ID: "ask", Kind: "pending_permission", Summary: "Review destination"}); err != nil {
		t.Fatal(err)
	}
	status := h.sc(t, coord, "nex_swarm_status", map[string]any{"status_digest": "start"})
	seq := status["swarm"].(*swarm.SwarmSnapshot).BoardSeq
	h.mustText(t, coord, "nex_swarm_status", map[string]any{"status_digest": status["status_digest"], "after_seq": int(seq)}, "Pending Attention", "Review destination")
}

func TestCoordinationDigestSameBoard(t *testing.T) {
	snap := &swarm.SwarmSnapshot{BoardSeq: 42, Tasks: map[string]*swarm.TaskRecord{"task": {Status: "reported"}}}
	view := map[string]any{"outcome": swarm.Outcome{ViewToken: "first"}}
	digest := coordinationDigest(snap, view, "")
	view["outcome"] = swarm.Outcome{ViewToken: "new receipt"}
	if digest == "" || digest == coordinationDigest(snap, view, "") {
		t.Fatal("a new receipt must invalidate even when the board stays put")
	}
	view["outcome"] = swarm.Outcome{ViewToken: "first"}
	snap.Tasks["task"].Reviews = []swarm.ReviewRecord{{Assessment: "missing evidence", Dissent: true}}
	if digest == coordinationDigest(snap, view, "") {
		t.Fatal("review changed but still matches the cached view")
	}
}

func TestSwarmStatusWaitForChange(t *testing.T) {
	h := newMCPTestHarness(t)
	const coordinator = "coord"
	snap := h.init(t, coordinator, "Wait test", "Deliver results", nil)
	status := h.sc(t, coordinator, "nex_swarm_status", map[string]any{"after_seq": 0, "wait_seconds": 1})
	got := status["swarm"].(*swarm.SwarmSnapshot)
	if got.SwarmID != snap.SwarmID || got.BoardSeq == 0 || got.Members["coordinator"].WaitingExplicit {
		t.Fatal("status wait should return the current board without parking the coordinator")
	}
	h.assertErr(t, coordinator, "nex_swarm_status", map[string]any{"wait_seconds": 1}, "after_seq")
	h.assertErr(t, coordinator, "nex_swarm_status", map[string]any{"after_seq": -1}, "nonnegative")
	h.assertErr(t, coordinator, "nex_swarm_status", map[string]any{"after_seq": 0, "wait_seconds": 21}, "between 0 and 20")
}
