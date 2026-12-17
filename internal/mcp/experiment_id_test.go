package mcp

import (
	"strings"
	"testing"
)

func TestDynamicModelPolicy_ExperimentID_SchemaAndParsing(t *testing.T) {
	t.Parallel()

	var initDef *ToolDef
	for _, d := range ToolDefinitions() {
		if d.Name == "nex_swarm_init" {
			cp := d
			initDef = &cp
			break
		}
	}
	if initDef == nil {
		t.Fatal("nex_swarm_init tool definition not found")
	}
	props := initDef.InputSchema["properties"].(map[string]any)
	rawPolicy := props["dynamic_model_policy"].(map[string]any)
	policyProps := rawPolicy["properties"].(map[string]any)
	expProp, ok := policyProps["experiment_id"].(map[string]any)
	if !ok {
		t.Fatal("dynamic_model_policy schema missing experiment_id property")
	}
	if got := expProp["type"]; got != "string" {
		t.Fatalf("dynamic_model_policy.experiment_id type = %v, want string", got)
	}

	p, err := parseDynamicModelPolicyArg(map[string]any{"experiment_id": "  taper-exp-v2  "})
	if err != nil {
		t.Fatalf("parseDynamicModelPolicyArg valid: %v", err)
	}
	if p.ExperimentID != "taper-exp-v2" {
		t.Fatalf("ExperimentID = %q, want taper-exp-v2", p.ExperimentID)
	}

	pEmpty, err := parseDynamicModelPolicyArg(map[string]any{"experiment_id": "   "})
	if err != nil || pEmpty.ExperimentID != "" {
		t.Fatalf("parseDynamicModelPolicyArg empty: pol=%+v err=%v", pEmpty, err)
	}

	for _, bad := range []any{
		123,
		true,
		strings.Repeat("x", 129),
		"bad\nid",
		"bad\x00id",
	} {
		if got, err := parseDynamicModelPolicyArg(map[string]any{"experiment_id": bad}); err == nil {
			t.Fatalf("expected error for experiment_id=%v, got %+v", bad, got)
		}
	}

	h := newMCPTestHarness(t)
	coordConv := "conv-exp-id"
	res := h.mustCall(t, coordConv, "nex_swarm_init", map[string]any{
		"title":        "Experiment ID",
		"goal_purpose": "Verify dynamic_model_policy.experiment_id round-trip",
		"dynamic_model_policy": map[string]any{
			"mode":          "ab",
			"experiment_id": "taper-rollout-42",
		},
	})
	sid, ok := h.Mgr.SwarmIDForConversation(coordConv)
	if !ok {
		t.Fatal("expected swarm ID for coordinator conversation")
	}
	snap, ok := h.Mgr.GetSwarm(sid)
	if !ok || snap.DynamicModelPolicy == nil || snap.DynamicModelPolicy.ExperimentID != "taper-rollout-42" {
		t.Fatalf("unexpected snapshot DynamicModelPolicy: %+v", snap)
	}
	if !strings.Contains(res.Content[0].Text, "experiment_id=`taper-rollout-42`") {
		t.Fatalf("expected experiment_id in init summary, got:\n%s", res.Content[0].Text)
	}
}
