package mcp

import (
	"slices"
	"strings"
	"testing"
)

func TestInstantiaTaskCreateSchemaAndDispatch(t *testing.T) {
	const field = "counterexample_sha256"
	def := assertToolProps(t, "nex_task_create", field, "tasks")
	props := def.InputSchema["properties"].(map[string]any)
	items := ResolveSchemaNode(def.InputSchema, props["tasks"].(map[string]any)["items"].(map[string]any))
	for _, fields := range []map[string]any{props, items["properties"].(map[string]any)} {
		if pin, ok := fields[field].(map[string]any); !ok || pin["type"] != "string" {
			t.Fatalf("missing string argument %s in %v", field, fields)
		}
	}

	h := newMCPTestHarness(t)
	const coord = "conv-calendar"
	sid, convs := h.initWithMembers(t, coord, "Calendar", "Verify behavior", nil, []map[string]any{
		{"name": "worker", "role": "worker", "brief": "W"},
		{"name": "reviewer", "role": "verifier", "brief": "V"},
	})
	pin := strings.Repeat("a", 64)
	h.assertErr(t, coord, "nex_task_create", map[string]any{
		"name": "bad", "purpose": "Reject malformed pin", field: strings.ToUpper(pin),
	}, field)
	h.assertErr(t, coord, "nex_task_create", map[string]any{
		field: pin, "tasks": []map[string]any{{"name": "bad", "purpose": "Do not drop a top-level pin"}},
	}, field)
	h.mustCall(t, coord, "nex_task_create", map[string]any{
		"name": "single", "purpose": "Check a claim", field: pin, "witnesses": []string{"reviewer"},
	})
	h.mustCall(t, coord, "nex_task_create", map[string]any{"tasks": []map[string]any{
		{"name": "batch", "purpose": "Check another claim", field: pin},
		{"name": "plain", "purpose": "Write notes", "witnesses": []string{"reviewer"}},
	}})
	snap, _ := h.Mgr.GetSwarm(sid)
	for _, name := range []string{"single", "batch"} {
		rec := snap.Tasks[name]
		if rec.CounterexampleSHA256 != pin || !slices.Equal(rec.Outputs, []string{"output", "counterexample"}) {
			t.Fatalf("binding lost on %s: %+v", name, rec)
		}
	}
	ordinary := snap.Tasks["plain"]
	if ordinary.CounterexampleSHA256 != "" || !slices.Equal(ordinary.Outputs, []string{"output"}) {
		t.Fatalf("ordinary task inherited gate: %+v", ordinary)
	}
	h.mustCall(t, convs["worker"], "nex_task_claim", map[string]any{"task_name": "single"})
	h.assertErr(t, convs["worker"], "nex_work_report", map[string]any{"task_name": "single", "content": "done"}, "verify counterexample")
	h.mustCall(t, convs["worker"], "nex_task_claim", map[string]any{"task_name": "plain", "allow_multi_lease": true})
	h.mustCall(t, convs["worker"], "nex_work_report", map[string]any{"task_name": "plain", "content": "done"})
}

func TestInstantiaExplicitEmptyPins(t *testing.T) {
	const coord = "conv-pins"
	const field = "counterexample_sha256"
	h := newMCPTestHarness(t)
	sid := h.init(t, coord, "Claim pins", "Distinguish omitted and invalid claims", nil).SwarmID
	for _, pin := range []any{"", " \t", nil} {
		task := map[string]any{"name": "bad", "purpose": "Check a claim", field: pin}
		h.assertErr(t, coord, "nex_task_create", task, field)
		h.assertErr(t, coord, "nex_task_create", map[string]any{
			"tasks": []map[string]any{{"name": "ordinary", "purpose": "Do not partially create this batch"}, task},
		}, "tasks[1]."+field)
	}
	h.assertErr(t, coord, "nex_task_create", map[string]any{
		"tasks": `[{"name":"bad","purpose":"Check a claim","counterexample_sha256":null}]`,
	}, "tasks[0]."+field)
	snap, _ := h.Mgr.GetSwarm(sid)
	if len(snap.Tasks) != 0 {
		t.Fatalf("invalid claim created tasks: %v", snap.Tasks)
	}
	h.mustCall(t, coord, "nex_task_create", map[string]any{"name": "ordinary", "purpose": "No gate requested"})
	h.assertErr(t, coord, "nex_task_mutate", map[string]any{
		"action": "split", "task_name": "ordinary", "reason": "Check claims",
		"subtasks": []any{map[string]any{"name": "bad", "purpose": "Check a claim", field: nil}},
	}, "subtasks[0]."+field)
}
