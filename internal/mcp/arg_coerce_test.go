package mcp

import (
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

func TestNC3_ArgCoerceAndActionableHints(t *testing.T) {
	h, coordConv := newMCPTestHarness(t), "conv-nc3-coord"
	sid := h.init(t, coordConv, "NC3 Coercion Swarm", "Verify coercions and hints", map[string]any{"auto_settle": "true", "auto_dispatch": "yes"}).SwarmID

	h.mustCall(t, coordConv, "nex_worker_spawn", map[string]any{"name": "  w  ", "role": " worker ", "n": "2", "brief": "Coercion worker"})
	snap, _ := h.Mgr.GetSwarm(sid)
	w1 := snap.Members["w-1"]
	if w1 == nil || snap.Members["w-2"] == nil {
		t.Fatalf("expected trimmed worker names w-1, w-2: %+v", snap.Members)
	}

	h.runAll(t, sid,
		stepMCP{coordConv, "nex_task_create", map[string]any{"tasks.0.name": "  t_dotted  ", "tasks.0.purpose": "Task from dotted .tasks.0 keys", "tasks.0.owned_paths": "pkg/a.go", "tasks.0.outputs": 0}},
		stepMCP{coordConv, "nex_task_create", map[string]any{"tasks": map[string]any{"0": map[string]any{"name": "  t_idx  ", "purpose": "Task from indexed map", "read_only": "true", "depends_on": "t_dotted", "outputs": []any{0, 2}}}}},
		stepMCP{coordConv, "nex_task_create", map[string]any{"tasks": `[{"name":"t_json","purpose":"Task from JSON string","read_only":"1"}]`}},
		stepMCP{w1.ConversationID, "nex_task_claim", map[string]any{"task_name": "  t_dotted  "}},
	)
	h.mustText(t, w1.ConversationID, "nex_work_report", map[string]any{"task_name": " t_dotted ", "slot": 0, "content": "hello numeric slot output", "summary": "done"}, "0->output")

	if sc0 := h.sc(t, coordConv, "nex_artifact_read", map[string]any{"task_name": " t_dotted ", "slot": 0, "max_bytes": "10"}); sc0["slot"] != "output" || sc0["content"] != "hello nume" || sc0["truncated"] != true {
		t.Fatalf("unexpected coerced artifact read: %+v", sc0)
	}

	_ = h.call(w1.ConversationID, "nex_task_claim", map[string]any{"task_name": "t_idx"})
	argsSlot2 := map[string]any{"task_name": "t_idx", "slot": 2}
	if notes, err := normalizeToolArgs("nex_artifact_read", argsSlot2); err != nil || argsSlot2["slot"] != "2" || len(notes) == 0 {
		t.Fatalf("expected numeric slot=2 -> \"2\", got slot=%#v notes=%v err=%v", argsSlot2["slot"], notes, err)
	}

	for _, tc := range []struct {
		tool      string
		args      map[string]any
		wantSub   []string
		wantHints bool
	}{
		{"nex_task_create", map[string]any{"tasks": []any{"not-an-object"}}, []string{".tasks.0", "object"}, true},
		{"nex_artifact_read", map[string]any{"task_name": "t_dotted", "max_bytes": "not-a-number"}, []string{".max_bytes", "65536"}, false},
		{"nex_witness_review", map[string]any{"task_name": "t_dotted", "dissent": "maybe", "assessment": "ok"}, []string{".dissent"}, false},
	} {
		res := h.call(coordConv, tc.tool, tc.args)
		if !res.IsError {
			t.Fatalf("%s expected error, got %+v", tc.tool, res)
		}
		assertHasText(t, tc.tool, res.Content[0].Text, tc.wantSub...)
		if sc, ok := res.StructuredContent.(map[string]any); tc.wantHints && (!ok || sc["schema_hints"] == nil) {
			t.Fatalf("expected structured schema_hints payload, got: %+v", res.StructuredContent)
		}
	}
}

func TestNC3_ArtifactReadAuthoritativeDefaultMaxBytes(t *testing.T) {
	h, coordConv := newMCPTestHarness(t), "conv-mb-coord"
	sid, convs := h.initWithMembers(t, coordConv, "MaxBytes Default Swarm", "Verify 65536 default max_bytes and -1 unbounded override", nil, []map[string]any{{"name": "w1", "role": "worker", "brief": "Write large artifact"}})
	const payloadSize = 70000
	h.runAll(t, sid,
		stepMCP{coordConv, "nex_task_create", map[string]any{"name": "big_task", "purpose": "Emit 70KB artifact"}},
		stepMCP{convs["w1"], "nex_task_claim", map[string]any{"task_name": "big_task"}},
		stepMCP{convs["w1"], "nex_work_report", map[string]any{"task_name": "big_task", "content": strings.Repeat("A", payloadSize), "summary": "70KB output"}},
	)

	for _, tc := range []struct {
		name      string
		args      map[string]any
		wantSize  int
		wantTrunc bool
	}{
		{"omitted", map[string]any{"task_name": "big_task"}, DefaultArtifactReadMaxBytes, true},
		{"zero", map[string]any{"task_name": "big_task", "max_bytes": 0}, DefaultArtifactReadMaxBytes, true},
		{"unbounded", map[string]any{"task_name": "big_task", "max_bytes": -1}, payloadSize, false},
	} {
		sc := h.mustCall(t, coordConv, "nex_artifact_read", tc.args).StructuredContent.(map[string]any)
		if sc["size"] != tc.wantSize || sc["truncated"] != tc.wantTrunc || (tc.name == "omitted" && sc["total_size"] != payloadSize) {
			t.Fatalf("%s max_bytes mismatch: %+v", tc.name, sc)
		}
	}

	items := h.mustCall(t, coordConv, "nex_artifact_read", map[string]any{
		"task_names": []string{"big_task"},
	}).StructuredContent.(map[string]any)["artifacts"].([]ArtifactReadItem)
	if len(items) != 1 || items[0].Size != DefaultArtifactReadMaxBytes || !items[0].Truncated {
		t.Fatalf("expected batch omitted max_bytes -> %d truncated=true, got %+v", DefaultArtifactReadMaxBytes, items)
	}
}
