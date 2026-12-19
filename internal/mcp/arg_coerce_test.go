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

func TestArgCoerce_UnknownKeysAndLevenshteinHints(t *testing.T) {
	argsTypo := map[string]any{
		"swarm_id": "swm-1",
		"wake_mde": "mentions",
	}
	if _, err := normalizeToolArgs("nex_wait", argsTypo); err == nil {
		t.Fatalf("expected error for unknown typo key")
	} else {
		ce, ok := err.(*ArgCoercionError)
		if !ok || len(ce.Issues) != 1 {
			t.Fatalf("expected *ArgCoercionError with 1 issue, got %T: %v", err, err)
		}
		if !strings.Contains(ce.Issues[0].Hint, `did you mean "wake_mode"?`) {
			t.Fatalf("expected Levenshtein hint for wake_mode, got %+v", ce.Issues[0])
		}
	}

	argsUnrelated := map[string]any{
		"swarm_id":   "swm-1",
		"zzzzzzzzzz": 1,
	}
	if _, err := normalizeToolArgs("nex_wait", argsUnrelated); err == nil {
		t.Fatalf("expected error for unrelated unknown key")
	} else if !strings.Contains(err.Error(), "allowed fields:") || strings.Contains(err.Error(), "did you mean") {
		t.Fatalf("expected allowed fields hint without bogus typo guess, got: %v", err)
	}

	// Nil-valued unknown keys must still be rejected.
	argsNilUnknown := map[string]any{
		"swarm_id":  "swm-1",
		"bogus_nil": nil,
	}
	if _, err := normalizeToolArgs("nex_wait", argsNilUnknown); err == nil || !strings.Contains(err.Error(), ".bogus_nil") {
		t.Fatalf("expected nil-valued unknown key rejection, got: %v", err)
	}

	// Internal _-prefixed keys and top-level routing / ui prefs remain allowed.
	argsAllowedExtra := map[string]any{
		"swarm_id":       "swm-1",
		"_caller_sig":    "sig",
		"caller_conv_id": "conv-1",
		"root_conv_id":   "conv-0",
		"set_ui_prefs":   map[string]any{"theme": "dark"},
	}
	if _, err := normalizeToolArgs("nex_swarm_status", argsAllowedExtra); err != nil {
		t.Fatalf("expected allowed extra keys to pass nex_swarm_status, got: %v", err)
	}

	// Handler/struct compatibility fields omitted from tools.go remain tolerated with type checks.
	argsTaskCreate := map[string]any{
		"swarm_id":      "swm-1",
		"name":          "t1",
		"purpose":       "mesh work",
		"witness_count": "2",
	}
	if _, err := normalizeToolArgs("nex_task_create", argsTaskCreate); err != nil || argsTaskCreate["witness_count"] != int64(2) {
		t.Fatalf("expected nex_task_create witness_count coerced & allowed, got %#v err=%v", argsTaskCreate["witness_count"], err)
	}
	if _, err := normalizeToolArgs("nex_task_create", map[string]any{"name": "t1", "purpose": "p", "witness_cnt": 2}); err == nil || !strings.Contains(err.Error(), ".witness_cnt") {
		t.Fatalf("expected typo witness_cnt rejected on nex_task_create, got: %v", err)
	}
}

func TestArgCoerce_AdditionalPropertiesFalseAndNestedObjects(t *testing.T) {
	// Nested additionalProperties: false (dynamic_model_policy on nex_swarm_init)
	argsPolicy := map[string]any{
		"title": "Swarm",
		"dynamic_model_policy": map[string]any{
			"expirement_id": "exp-1",
		},
	}
	if _, err := normalizeToolArgs("nex_swarm_init", argsPolicy); err == nil {
		t.Fatalf("expected rejection of unknown field inside dynamic_model_policy")
	} else if !strings.Contains(err.Error(), ".dynamic_model_policy.expirement_id") || !strings.Contains(err.Error(), `"experiment_id"`) {
		t.Fatalf("expected .dynamic_model_policy.expirement_id hint -> experiment_id, got: %v", err)
	}

	argsPolicyUnrelated := map[string]any{
		"title": "Swarm",
		"dynamic_model_policy": map[string]any{
			"bogus_knob": true,
		},
	}
	if _, err := normalizeToolArgs("nex_swarm_init", argsPolicyUnrelated); err == nil || !strings.Contains(err.Error(), "additionalProperties: false") {
		t.Fatalf("expected additionalProperties: false rejection for unrelated key in dynamic_model_policy, got: %v", err)
	}

	// Closed nested item schema in array (nex_task_create tasks[].items)
	argsTask := map[string]any{
		"tasks": []any{
			map[string]any{
				"name":     "t1",
				"purpose":  "work",
				"bad_fild": 123,
			},
		},
	}
	if _, err := normalizeToolArgs("nex_task_create", argsTask); err == nil || !strings.Contains(err.Error(), ".tasks.0.bad_fild") {
		t.Fatalf("expected .tasks.0.bad_fild rejection, got: %v", err)
	}

	// Free-form user map objects (choices on nex_accord_vote, weights on nex_accord_open) remain allowed.
	argsVote := map[string]any{
		"swarm_id":  "swm-1",
		"gate_id":   "g1",
		"option_id": "opt1",
		"choices":   map[string]any{"@alice": 1, "@bob": 2},
	}
	if _, err := normalizeToolArgs("nex_accord_vote", argsVote); err != nil {
		t.Fatalf("expected free-form map choices to pass, got: %v", err)
	}
	argsOpen := map[string]any{
		"swarm_id": "swm-1",
		"gate_id":  "g1",
		"weights":  map[string]any{"@alice": 2.0, "@bob": 1.0},
	}
	if _, err := normalizeToolArgs("nex_accord_open", argsOpen); err != nil {
		t.Fatalf("expected free-form map weights to pass on nex_accord_open, got: %v", err)
	}
}

func TestArgCoerce_PreservesNexWaitWrongToolCheck(t *testing.T) {
	h, coordConv := newMCPTestHarness(t), "conv-wait-wt"
	sid := h.init(t, coordConv, "Wait WrongTool Swarm", "Preserve nex_wait wrong-tool diagnostic", nil).SwarmID

	res1 := h.call(coordConv, "nex_wait", map[string]any{
		"swarm_id":  sid,
		"tool_name": "nex_work_report",
		"arguments": map[string]any{"task_name": "t1"},
	})
	if !res1.IsError {
		t.Fatalf("expected error from nex_wait wrong-tool check, got %+v", res1)
	}
	if strings.Contains(res1.Content[0].Text, "unknown key") {
		t.Fatalf("expected dispatchWait wrong-tool check instead of unknown-key rejection, got: %s", res1.Content[0].Text)
	}

	res2 := h.call(coordConv, "nex_wait", map[string]any{
		"swarm_id":  sid,
		"task_name": "t1",
		"content":   "done",
	})
	if !res2.IsError || strings.Contains(res2.Content[0].Text, "unknown key") {
		t.Fatalf("expected dispatchWait wrong-tool check on task_name/content, got: %+v", res2)
	}

	// Typo on nex_wait without wrong-tool payload must hit schema rejection.
	res3 := h.call(coordConv, "nex_wait", map[string]any{
		"swarm_id": sid,
		"wake_mde": "mentions",
	})
	if !res3.IsError || !strings.Contains(res3.Content[0].Text, `did you mean "wake_mode"?`) {
		t.Fatalf("expected Levenshtein unknown key rejection on nex_wait typo, got: %+v", res3)
	}

	// Empty tool_name does not trigger wrong-tool bypass and fails schema validation.
	res4 := h.call(coordConv, "nex_wait", map[string]any{
		"swarm_id":  sid,
		"tool_name": "",
	})
	if !res4.IsError || !strings.Contains(res4.Content[0].Text, ".tool_name") {
		t.Fatalf("expected empty tool_name on nex_wait to fail validation, got: %+v", res4)
	}
}
