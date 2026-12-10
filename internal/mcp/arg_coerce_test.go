package mcp

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm"
	_ "modernc.org/sqlite"
)

func TestNC3_ArgCoerceAndActionableHints(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	token := "nc3-coerce-token"
	exec := &Executor{Swarms: mgr, Token: token}
	call := newSignedHelper(t, exec, token)

	coordConv := "conv-nc3-coord"
	if res := call(coordConv, "nex_swarm_init", map[string]any{
		"title":        "NC3 Coercion Swarm",
		"goal_purpose": "Verify numeric slot, .tasks.0, scalar/array coercions, trimmed names, and actionable hints",
		"auto_settle":  "true",
		"auto_dispatch": "yes",
	}); res.IsError {
		t.Fatalf("nex_swarm_init with stringified bools failed: %+v", res)
	}
	sid, _ := mgr.SwarmIDForConversation(coordConv)

	// 1. Trimmed names + stringified integer `n` on nex_worker_spawn.
	if res := call(coordConv, "nex_worker_spawn", map[string]any{
		"name":  "  w  ",
		"role":  " worker ",
		"n":     "2",
		"brief": "Coercion worker",
	}); res.IsError {
		t.Fatalf("spawn with trimmed name + stringified n failed: %+v", res)
	}
	snap, _ := mgr.GetSwarm(sid)
	w1 := snap.Members["w-1"]
	if w1 == nil || snap.Members["w-2"] == nil {
		t.Fatalf("expected trimmed worker names w-1, w-2 in members: %+v", snap.Members)
	}

	// 2. Dotted `.tasks.0.*` keys + scalar-to-array + stringified bool + numeric output slot.
	if res := call(coordConv, "nex_task_create", map[string]any{
		"tasks.0.name":        "  t_dotted  ",
		"tasks.0.purpose":     "Task from dotted .tasks.0 keys",
		"tasks.0.owned_paths": "pkg/a.go",
		"tasks.0.outputs":     0,
	}); res.IsError {
		t.Fatalf("nex_task_create dotted .tasks.0 failed: %+v", res)
	}

	// 3. Indexed map `{"0": ...}` + stringified JSON array for tasks[].
	if res := call(coordConv, "nex_task_create", map[string]any{
		"tasks": map[string]any{
			"0": map[string]any{
				"name":       "  t_idx  ",
				"purpose":    "Task from indexed map",
				"read_only":  "true",
				"depends_on": "t_dotted",
				"outputs":    []any{0, 2},
			},
		},
	}); res.IsError {
		t.Fatalf("nex_task_create indexed map failed: %+v", res)
	}

	// 4. Stringified JSON array on nex_task_create.
	if res := call(coordConv, "nex_task_create", map[string]any{
		"tasks": `[{"name":"t_json","purpose":"Task from JSON string","read_only":"1"}]`,
	}); res.IsError {
		t.Fatalf("nex_task_create stringified JSON array failed: %+v", res)
	}

	// Claim and report t_dotted with numeric slot: 0 -> "output".
	if res := call(w1.ConversationID, "nex_task_claim", map[string]any{
		"task_name": "  t_dotted  ",
	}); res.IsError {
		t.Fatalf("nex_task_claim with trimmed task_name failed: %+v", res)
	}
	repRes := call(w1.ConversationID, "nex_work_report", map[string]any{
		"task_name": " t_dotted ",
		"slot":      0,
		"content":   "hello numeric slot output",
		"summary":   "done",
	})
	if repRes.IsError || !strings.Contains(repRes.Content[0].Text, "0->output") {
		t.Fatalf("expected numeric slot=0->output coercion on nex_work_report, got: %+v", repRes)
	}

	// Read with numeric slot: 0 -> "output", trimmed task_name, and stringified max_bytes: "10".
	read0 := call(coordConv, "nex_artifact_read", map[string]any{
		"task_name": " t_dotted ",
		"slot":      0,
		"max_bytes": "10",
	})
	if read0.IsError {
		t.Fatalf("nex_artifact_read numeric slot=0 + string max_bytes failed: %+v", read0)
	}
	sc0 := read0.StructuredContent.(map[string]any)
	if sc0["slot"] != "output" || sc0["content"] != "hello nume" || sc0["truncated"] != true {
		t.Fatalf("unexpected coerced artifact read: %+v", sc0)
	}

	// Numeric non-zero slot (2) coerces to string "2".
	if res := call(w1.ConversationID, "nex_task_claim", map[string]any{"task_name": "t_idx"}); res.IsError {
		// t_idx depends on t_dotted (not accepted yet); test numeric slot=2 directly via normalizeToolArgs.
		_ = res
	}
	argsSlot2 := map[string]any{"task_name": "t_idx", "slot": 2}
	notes, err := normalizeToolArgs("nex_artifact_read", argsSlot2)
	if err != nil || argsSlot2["slot"] != "2" || len(notes) == 0 {
		t.Fatalf("expected numeric slot=2 -> \"2\", got slot=%#v notes=%v err=%v", argsSlot2["slot"], notes, err)
	}

	// 5. Structured actionable error hints on invalid schema values.
	badTasks := call(coordConv, "nex_task_create", map[string]any{
		"tasks": []any{"not-an-object"},
	})
	if !badTasks.IsError || !strings.Contains(badTasks.Content[0].Text, ".tasks.0") || !strings.Contains(badTasks.Content[0].Text, "object") {
		t.Fatalf("expected structured .tasks.0 schema hint error, got: %+v", badTasks)
	}
	badSC, ok := badTasks.StructuredContent.(map[string]any)
	if !ok || badSC["schema_hints"] == nil {
		t.Fatalf("expected structured schema_hints payload on coercion error, got: %+v", badTasks.StructuredContent)
	}

	badMaxBytes := call(coordConv, "nex_artifact_read", map[string]any{
		"task_name": "t_dotted",
		"max_bytes": "not-a-number",
	})
	if !badMaxBytes.IsError || !strings.Contains(badMaxBytes.Content[0].Text, ".max_bytes") || !strings.Contains(badMaxBytes.Content[0].Text, "65536") {
		t.Fatalf("expected actionable .max_bytes hint mentioning 65536, got: %+v", badMaxBytes)
	}

	badBool := call(coordConv, "nex_witness_review", map[string]any{
		"task_name":  "t_dotted",
		"dissent":    "maybe",
		"assessment": "ok",
	})
	if !badBool.IsError || !strings.Contains(badBool.Content[0].Text, ".dissent") {
		t.Fatalf("expected actionable .dissent boolean hint, got: %+v", badBool)
	}
}

func TestNC3_ArtifactReadAuthoritativeDefaultMaxBytes(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	token := "nc3-maxbytes-token"
	exec := &Executor{Swarms: mgr, Token: token}
	call := newSignedHelper(t, exec, token)

	coordConv := "conv-mb-coord"
	if res := call(coordConv, "nex_swarm_init", map[string]any{
		"title":        "MaxBytes Default Swarm",
		"goal_purpose": "Verify 65536 default max_bytes and -1 unbounded override",
	}); res.IsError {
		t.Fatalf("init failed: %+v", res)
	}
	if res := call(coordConv, "nex_worker_spawn", map[string]any{
		"name":  "w1",
		"role":  "worker",
		"brief": "Write large artifact",
	}); res.IsError {
		t.Fatalf("spawn failed: %+v", res)
	}
	if res := call(coordConv, "nex_task_create", map[string]any{
		"name":    "big_task",
		"purpose": "Emit 70KB artifact",
	}); res.IsError {
		t.Fatalf("create failed: %+v", res)
	}
	sid, _ := mgr.SwarmIDForConversation(coordConv)
	snap, _ := mgr.GetSwarm(sid)
	w1Conv := snap.Members["w1"].ConversationID

	if res := call(w1Conv, "nex_task_claim", map[string]any{"task_name": "big_task"}); res.IsError {
		t.Fatalf("claim failed: %+v", res)
	}

	const payloadSize = 70000
	bigPayload := strings.Repeat("A", payloadSize)
	if res := call(w1Conv, "nex_work_report", map[string]any{
		"task_name": "big_task",
		"content":   bigPayload,
		"summary":   "70KB output",
	}); res.IsError {
		t.Fatalf("report failed: %+v", res)
	}

	// 1. Omitted max_bytes -> authoritative default 65536 (64 KiB) with truncated=true.
	rOmitted := call(coordConv, "nex_artifact_read", map[string]any{
		"task_name": "big_task",
	})
	if rOmitted.IsError {
		t.Fatalf("omitted max_bytes read failed: %+v", rOmitted)
	}
	scOmitted := rOmitted.StructuredContent.(map[string]any)
	if scOmitted["size"] != DefaultArtifactReadMaxBytes || scOmitted["total_size"] != payloadSize || scOmitted["truncated"] != true {
		t.Fatalf("expected default max_bytes=%d truncated=true, got %+v", DefaultArtifactReadMaxBytes, scOmitted)
	}

	// 2. Explicit max_bytes=0 -> ALSO enforces authoritative default 65536 (64 KiB).
	rZero := call(coordConv, "nex_artifact_read", map[string]any{
		"task_name": "big_task",
		"max_bytes": 0,
	})
	if rZero.IsError {
		t.Fatalf("max_bytes=0 read failed: %+v", rZero)
	}
	scZero := rZero.StructuredContent.(map[string]any)
	if scZero["size"] != DefaultArtifactReadMaxBytes || scZero["truncated"] != true {
		t.Fatalf("expected max_bytes=0 -> %d truncated=true, got %+v", DefaultArtifactReadMaxBytes, scZero)
	}

	// 3. Explicit max_bytes=-1 -> unbounded full 70000 bytes with truncated=false.
	rUnbounded := call(coordConv, "nex_artifact_read", map[string]any{
		"task_name": "big_task",
		"max_bytes": -1,
	})
	if rUnbounded.IsError {
		t.Fatalf("max_bytes=-1 read failed: %+v", rUnbounded)
	}
	scUnb := rUnbounded.StructuredContent.(map[string]any)
	if scUnb["size"] != payloadSize || scUnb["truncated"] != false {
		t.Fatalf("expected max_bytes=-1 -> full %d bytes truncated=false, got %+v", payloadSize, scUnb)
	}

	// 4. Batch task_names[] with omitted max_bytes -> also capped at 65536.
	rBatch := call(coordConv, "nex_artifact_read", map[string]any{
		"task_names": []string{"big_task"},
	})
	if rBatch.IsError {
		t.Fatalf("batch read failed: %+v", rBatch)
	}
	items := rBatch.StructuredContent.(map[string]any)["artifacts"].([]ArtifactReadItem)
	if len(items) != 1 || items[0].Size != DefaultArtifactReadMaxBytes || !items[0].Truncated {
		t.Fatalf("expected batch omitted max_bytes -> %d truncated=true, got %+v", DefaultArtifactReadMaxBytes, items)
	}
}
