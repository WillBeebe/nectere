package mcp

import (
	"encoding/json"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestNexSwarmInitSchema_DynamicModelPolicy(t *testing.T) {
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

	props, ok := initDef.InputSchema["properties"].(map[string]any)
	if !ok {
		t.Fatal("nex_swarm_init InputSchema missing properties map")
	}
	rawPolicy, ok := props["dynamic_model_policy"].(map[string]any)
	if !ok {
		t.Fatal("nex_swarm_init schema missing dynamic_model_policy property")
	}
	if got := rawPolicy["type"]; got != "object" {
		t.Fatalf("dynamic_model_policy type = %v, want object", got)
	}
	if addProps, ok := rawPolicy["additionalProperties"].(bool); !ok || addProps {
		t.Fatalf("dynamic_model_policy additionalProperties = %v, want false", rawPolicy["additionalProperties"])
	}
	desc, _ := rawPolicy["description"].(string)
	if !strings.Contains(desc, "thinking_effort") || !strings.Contains(desc, "model_tier") {
		t.Fatalf("dynamic_model_policy description should note thinking_effort vs model_tier isolation, got %q", desc)
	}
	if !strings.Contains(strings.ToLower(desc), "parent-driven mid-task tapering") {
		t.Fatalf("dynamic_model_policy description should encourage parent-driven mid-task tapering by default, got %q", desc)
	}
	if !strings.Contains(strings.ToLower(initDef.Description), "parent-driven mid-task tapering") {
		t.Fatalf("nex_swarm_init description should mention parent-driven mid-task tapering, got %q", initDef.Description)
	}

	wantProps := map[string]string{
		"mode":                            "string",
		"experiment_id":                   "string",
		"min_conf_thinking":               "number",
		"min_conf_model":                  "number",
		"min_conf_escalate":               "number",
		"min_model_calls_before_taper":    "integer",
		"min_steps_before_taper":          "integer",
		"check_interval_calls":            "integer",
		"check_interval_steps":            "integer",
		"switch_cooldown_sec":             "integer",
		"max_switches_per_gen":            "integer",
		"sync_decision_timeout_ms":        "integer",
		"treatment_pct":                   "integer",
		"safe_step_gate":                  "boolean",
		"start_routing_enabled":           "boolean",
		"graph_propagation_enabled":       "boolean",
		"allow_lite_tail":                 "boolean",
		"parent_mid_task_comlink_enabled": "boolean",
		"cache_break_even_gate":           "boolean",
		"single_jump_on_cache_bust":       "boolean",
		"cross_tier_escalation":           "boolean",
		"escalation_all_roles":            "boolean",
	}

	policyProps, ok := rawPolicy["properties"].(map[string]any)
	if !ok {
		t.Fatal("dynamic_model_policy missing properties map")
	}
	if len(policyProps) != 22 {
		t.Fatalf("dynamic_model_policy property count = %d, want 22", len(policyProps))
	}
	// Verify schema properties match exact JSON tags of swarm.DynamicModelPolicy.
	rt := reflect.TypeOf(swarm.DynamicModelPolicy{})
	if rt.NumField() != len(wantProps) {
		t.Fatalf("swarm.DynamicModelPolicy field count changed to %d; update schema & test", rt.NumField())
	}
	for i := 0; i < rt.NumField(); i++ {
		tag := strings.Split(rt.Field(i).Tag.Get("json"), ",")[0]
		if _, exists := wantProps[tag]; !exists {
			t.Fatalf("swarm.DynamicModelPolicy field %q missing from wantProps", tag)
		}
	}

	for field, wantType := range wantProps {
		propSchema, ok := policyProps[field].(map[string]any)
		if !ok {
			t.Fatalf("dynamic_model_policy missing property %q", field)
		}
		if gotType := propSchema["type"]; gotType != wantType {
			t.Fatalf("dynamic_model_policy.%s type = %v, want %q", field, gotType, wantType)
		}
	}

	modeSchema := policyProps["mode"].(map[string]any)
	enumVals, ok := modeSchema["enum"].([]string)
	if !ok {
		t.Fatalf("dynamic_model_policy.mode enum has type %T, want []string", modeSchema["enum"])
	}
	wantEnum := []string{"off", "shadow", "ab", "active"}
	if !slices.Equal(enumVals, wantEnum) {
		t.Fatalf("dynamic_model_policy.mode enum = %v, want %v", enumVals, wantEnum)
	}
}

func TestNexSwarmInit_DynamicModelPolicy_OmittedStaysNil(t *testing.T) {
	t.Parallel()
	h := newMCPTestHarness(t)
	coordConv := "conv-dmp-omitted"

	res := h.mustCall(t, coordConv, "nex_swarm_init", map[string]any{
		"title":        "No Dynamic Model Policy",
		"goal_purpose": "Verify omitted dynamic_model_policy stays nil",
	})
	sid, ok := h.Mgr.SwarmIDForConversation(coordConv)
	if !ok {
		t.Fatal("expected swarm ID for coordinator conversation")
	}
	snap, ok := h.Mgr.GetSwarm(sid)
	if !ok {
		t.Fatalf("swarm %q not found", sid)
	}
	if snap.DynamicModelPolicy != nil {
		t.Fatalf("expected snap.DynamicModelPolicy == nil when omitted, got %+v", snap.DynamicModelPolicy)
	}
	if strings.Contains(res.Content[0].Text, "Dynamic Model Policy:") {
		t.Fatalf("expected no Dynamic Model Policy summary line when omitted, got:\n%s", res.Content[0].Text)
	}
}

func TestNexSwarmInit_DynamicModelPolicy_PartialPreservesDefaultsAndABMode(t *testing.T) {
	t.Parallel()
	h := newMCPTestHarness(t)
	coordConv := "conv-dmp-partial-ab"

	res := h.mustCall(t, coordConv, "nex_swarm_init", map[string]any{
		"title":        "Partial AB Policy",
		"goal_purpose": "Verify partial dynamic_model_policy preserves default-true bools and mode=ab",
		"dynamic_model_policy": map[string]any{
			"mode":          "ab",
			"treatment_pct": 50,
		},
	})
	sid, ok := h.Mgr.SwarmIDForConversation(coordConv)
	if !ok {
		t.Fatal("expected swarm ID for coordinator conversation")
	}
	snap, ok := h.Mgr.GetSwarm(sid)
	if !ok {
		t.Fatalf("swarm %q not found", sid)
	}
	dmp := snap.DynamicModelPolicy
	if dmp == nil {
		t.Fatal("expected non-nil snap.DynamicModelPolicy")
	}
	def := swarm.DefaultDynamicModelPolicy()
	if dmp.Mode != swarm.TaperModeAB {
		t.Fatalf("Mode = %q, want %q", dmp.Mode, swarm.TaperModeAB)
	}
	if dmp.TreatmentPct != 50 {
		t.Fatalf("TreatmentPct = %d, want 50", dmp.TreatmentPct)
	}
	if !dmp.SafeStepGate || !dmp.StartRoutingEnabled || !dmp.GraphPropagationEnabled || !dmp.ParentMidTaskComlinkEnabled ||
		!dmp.CacheBreakEvenGate || !dmp.SingleJumpOnCacheBust || !dmp.CrossTierEscalation || dmp.EscalationAllRoles {
		t.Fatalf("expected default bools preserved, got safe_step_gate=%t start_routing=%t graph_propagation=%t parent_mid_task_comlink=%t cache_break_even=%t single_jump=%t cross_tier=%t escalation_all_roles=%t",
			dmp.SafeStepGate, dmp.StartRoutingEnabled, dmp.GraphPropagationEnabled, dmp.ParentMidTaskComlinkEnabled,
			dmp.CacheBreakEvenGate, dmp.SingleJumpOnCacheBust, dmp.CrossTierEscalation, dmp.EscalationAllRoles)
	}
	if dmp.AllowLiteTail {
		t.Fatalf("expected allow_lite_tail=false by default, got true")
	}
	if dmp.MinConfThinking != def.MinConfThinking ||
		dmp.MinConfModel != def.MinConfModel ||
		dmp.MinConfEscalate != def.MinConfEscalate ||
		dmp.MinModelCallsBeforeTaper != def.MinModelCallsBeforeTaper ||
		dmp.MinStepsBeforeTaper != def.MinStepsBeforeTaper ||
		dmp.CheckIntervalCalls != def.CheckIntervalCalls ||
		dmp.CheckIntervalSteps != def.CheckIntervalSteps ||
		dmp.SwitchCooldownSec != def.SwitchCooldownSec ||
		dmp.MaxSwitchesPerGen != def.MaxSwitchesPerGen ||
		dmp.SyncDecisionTimeoutMs != def.SyncDecisionTimeoutMs {
		t.Fatalf("expected default thresholds/cadences preserved, got %+v vs default %+v", *dmp, def)
	}

	text := res.Content[0].Text
	if !strings.Contains(text, "- **Dynamic Model Policy:**") ||
		!strings.Contains(text, "mode=`ab`") ||
		!strings.Contains(text, "treatment_pct=50") ||
		!strings.Contains(text, "safe_step_gate=`true`") ||
		!strings.Contains(text, "parent_mid_task_comlink=`true`") {
		t.Fatalf("expected Dynamic Model Policy summary line in response, got:\n%s", text)
	}
}

func TestNexSwarmInit_DynamicModelPolicy_ExplicitBoolFalseAndBoundaryValues(t *testing.T) {
	t.Parallel()

	t.Run("explicit_false_and_treatment_pct_0", func(t *testing.T) {
		t.Parallel()
		h := newMCPTestHarness(t)
		coordConv := "conv-dmp-false-0"
		res := h.mustCall(t, coordConv, "nex_swarm_init", map[string]any{
			"title":        "Explicit False & 0%",
			"goal_purpose": "Verify explicit false overrides and treatment_pct=0",
			"dynamic_model_policy": map[string]any{
				"mode":                            "active",
				"min_conf_thinking":               0.55,
				"min_conf_model":                  0.8,
				"min_conf_escalate":               1.0,
				"min_model_calls_before_taper":    1,
				"min_steps_before_taper":          3,
				"check_interval_calls":            1,
				"check_interval_steps":            4,
				"switch_cooldown_sec":             15,
				"max_switches_per_gen":            3,
				"sync_decision_timeout_ms":        1200,
				"treatment_pct":                   0,
				"safe_step_gate":                  false,
				"start_routing_enabled":           false,
				"graph_propagation_enabled":       false,
				"allow_lite_tail":                 true,
				"parent_mid_task_comlink_enabled": false,
				"cache_break_even_gate":           false,
				"single_jump_on_cache_bust":       false,
				"cross_tier_escalation":           false,
				"escalation_all_roles":            true,
			},
		})
		sid, _ := h.Mgr.SwarmIDForConversation(coordConv)
		snap, _ := h.Mgr.GetSwarm(sid)
		dmp := snap.DynamicModelPolicy
		if dmp == nil {
			t.Fatal("expected non-nil DynamicModelPolicy")
		}
		if dmp.Mode != swarm.TaperModeActive || dmp.TreatmentPct != 0 ||
			dmp.SafeStepGate || dmp.StartRoutingEnabled || dmp.GraphPropagationEnabled || !dmp.AllowLiteTail || dmp.ParentMidTaskComlinkEnabled ||
			dmp.CacheBreakEvenGate || dmp.SingleJumpOnCacheBust || dmp.CrossTierEscalation || !dmp.EscalationAllRoles ||
			dmp.MinConfThinking != 0.55 || dmp.MinConfModel != 0.8 || dmp.MinConfEscalate != 1.0 ||
			dmp.MinModelCallsBeforeTaper != 1 || dmp.MinStepsBeforeTaper != 3 ||
			dmp.CheckIntervalCalls != 1 || dmp.CheckIntervalSteps != 4 ||
			dmp.SwitchCooldownSec != 15 || dmp.MaxSwitchesPerGen != 3 || dmp.SyncDecisionTimeoutMs != 1200 {
			t.Fatalf("unexpected policy values: %+v", *dmp)
		}
		if !strings.Contains(res.Content[0].Text, "treatment_pct=0") || !strings.Contains(res.Content[0].Text, "safe_step_gate=`false`") || !strings.Contains(res.Content[0].Text, "parent_mid_task_comlink=`false`") {
			t.Fatalf("summary line missing overridden values:\n%s", res.Content[0].Text)
		}
	})

	t.Run("treatment_pct_100", func(t *testing.T) {
		t.Parallel()
		h := newMCPTestHarness(t)
		coordConv := "conv-dmp-100"
		h.mustCall(t, coordConv, "nex_swarm_init", map[string]any{
			"title":        "Treatment 100%",
			"goal_purpose": "Verify treatment_pct=100",
			"dynamic_model_policy": map[string]any{
				"mode":          "ab",
				"treatment_pct": 100,
			},
		})
		sid, _ := h.Mgr.SwarmIDForConversation(coordConv)
		snap, _ := h.Mgr.GetSwarm(sid)
		if snap.DynamicModelPolicy == nil || snap.DynamicModelPolicy.TreatmentPct != 100 || snap.DynamicModelPolicy.Mode != swarm.TaperModeAB {
			t.Fatalf("unexpected policy: %+v", snap.DynamicModelPolicy)
		}
	})
}

func TestNexSwarmInit_DynamicModelPolicy_ValidModesCaseInsensitiveTrimmed(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		rawMode  string
		wantMode string
	}{
		{"off", "  OFF ", swarm.TaperModeOff},
		{"shadow", " Shadow\t", swarm.TaperModeShadow},
		{"ab", "  Ab ", swarm.TaperModeAB},
		{"active", "ACTIVE", swarm.TaperModeActive},
		{"empty_inherits_default_active", "   ", swarm.TaperModeActive},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newMCPTestHarness(t)
			coordConv := "conv-dmp-mode-" + tc.name
			h.mustCall(t, coordConv, "nex_swarm_init", map[string]any{
				"title":        "Mode " + tc.name,
				"goal_purpose": "Verify mode normalization",
				"dynamic_model_policy": map[string]any{
					"mode": tc.rawMode,
				},
			})
			sid, _ := h.Mgr.SwarmIDForConversation(coordConv)
			snap, _ := h.Mgr.GetSwarm(sid)
			if snap.DynamicModelPolicy == nil {
				t.Fatal("expected non-nil DynamicModelPolicy")
			}
			if snap.DynamicModelPolicy.Mode != tc.wantMode {
				t.Fatalf("mode = %q, want %q", snap.DynamicModelPolicy.Mode, tc.wantMode)
			}
		})
	}
}

func TestNexSwarmInit_DynamicModelPolicy_Rejections(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		policy any
	}{
		{"non_object_string", "active"},
		{"non_object_int", 42},
		{"non_object_array", []any{"active"}},
		{"non_object_bool", true},
		{"unknown_field", map[string]any{"mode": "ab", "unknown_knob": true}},
		{"unknown_extra_field", map[string]any{"extra_policy_flag": false}},
		{"invalid_mode", map[string]any{"mode": "turbo"}},
		{"invalid_mode_alias_not_in_enum", map[string]any{"mode": "dry-run"}},
		{"min_conf_thinking_zero", map[string]any{"min_conf_thinking": 0.0}},
		{"min_conf_thinking_neg", map[string]any{"min_conf_thinking": -0.1}},
		{"min_conf_thinking_gt1", map[string]any{"min_conf_thinking": 1.2}},
		{"min_conf_model_zero", map[string]any{"min_conf_model": 0}},
		{"min_conf_model_neg", map[string]any{"min_conf_model": -0.1}},
		{"min_conf_model_gt1", map[string]any{"min_conf_model": 1.2}},
		{"min_conf_escalate_zero", map[string]any{"min_conf_escalate": 0}},
		{"min_conf_escalate_neg", map[string]any{"min_conf_escalate": -0.1}},
		{"min_conf_escalate_gt1", map[string]any{"min_conf_escalate": 1.2}},
		{"min_conf_thinking_wrong_type_str", map[string]any{"min_conf_thinking": "0.7"}},
		{"min_conf_model_wrong_type_bool", map[string]any{"min_conf_model": true}},
		{"treatment_pct_neg", map[string]any{"treatment_pct": -1}},
		{"treatment_pct_gt100", map[string]any{"treatment_pct": 101}},
		{"treatment_pct_non_int_float", map[string]any{"treatment_pct": 50.5}},
		{"min_model_calls_zero", map[string]any{"min_model_calls_before_taper": 0}},
		{"min_model_calls_neg", map[string]any{"min_model_calls_before_taper": -2}},
		{"min_steps_zero", map[string]any{"min_steps_before_taper": 0}},
		{"check_interval_calls_zero", map[string]any{"check_interval_calls": 0}},
		{"check_interval_steps_neg", map[string]any{"check_interval_steps": -1}},
		{"switch_cooldown_sec_zero", map[string]any{"switch_cooldown_sec": 0}},
		{"max_switches_per_gen_zero", map[string]any{"max_switches_per_gen": 0}},
		{"sync_decision_timeout_ms_zero", map[string]any{"sync_decision_timeout_ms": 0}},
		{"sync_decision_timeout_ms_float", map[string]any{"sync_decision_timeout_ms": 2500.25}},
		{"int_field_wrong_type_str", map[string]any{"max_switches_per_gen": "two"}},
		{"int_field_wrong_type_bool", map[string]any{"check_interval_calls": true}},
		{"bool_field_wrong_type_str", map[string]any{"safe_step_gate": "maybe"}},
		{"bool_field_wrong_type_int", map[string]any{"start_routing_enabled": 2}},
		{"bool_field_wrong_type_obj", map[string]any{"graph_propagation_enabled": map[string]any{}}},
		{"allow_lite_tail_wrong_type", map[string]any{"allow_lite_tail": "nope"}},
		{"parent_mid_task_comlink_wrong_type", map[string]any{"parent_mid_task_comlink_enabled": "maybe"}},
		{"cache_break_even_wrong_type", map[string]any{"cache_break_even_gate": "maybe"}},
		{"single_jump_wrong_type", map[string]any{"single_jump_on_cache_bust": 2}},
		{"cross_tier_wrong_type", map[string]any{"cross_tier_escalation": "nope"}},
		{"escalation_all_roles_wrong_type", map[string]any{"escalation_all_roles": 2}},
	}

	h := newMCPTestHarness(t)
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			coordConv := "conv-dmp-reject-" + tc.name
			res := h.call(coordConv, "nex_swarm_init", map[string]any{
				"title":                "Reject " + tc.name,
				"goal_purpose":         "Should fail validation",
				"dynamic_model_policy": tc.policy,
			})
			if !res.IsError {
				t.Fatalf("case[%d] %s: expected error result, got success: %+v", i, tc.name, res.Content)
			}
		})
	}
}

func TestParseDynamicModelPolicyArg_StrictDirectValidation(t *testing.T) {
	t.Parallel()

	// nil stays nil
	if p, err := parseDynamicModelPolicyArg(nil); err != nil || p != nil {
		t.Fatalf("nil input: got (%+v, %v), want (nil, nil)", p, err)
	}

	// Whole float64 (as produced by json.Unmarshal) and json.Number work for int/float fields
	p, err := parseDynamicModelPolicyArg(map[string]any{
		"mode":                         "AB",
		"min_conf_thinking":            json.Number("0.72"),
		"min_model_calls_before_taper": float64(3),
		"treatment_pct":                json.Number("25"),
	})
	if err != nil {
		t.Fatalf("unexpected error on valid JSON-decoded numbers: %v", err)
	}
	if p.Mode != swarm.TaperModeAB || p.MinConfThinking != 0.72 || p.MinModelCallsBeforeTaper != 3 || p.TreatmentPct != 25 || !p.SafeStepGate {
		t.Fatalf("unexpected parsed policy: %+v", *p)
	}

	// Direct strict rejections (bypassing arg_coerce)
	strictRejects := []struct {
		name string
		raw  any
	}{
		{"nan_min_conf_thinking", map[string]any{"min_conf_thinking": math.NaN()}},
		{"pos_inf_min_conf_model", map[string]any{"min_conf_model": math.Inf(1)}},
		{"neg_inf_min_conf_escalate", map[string]any{"min_conf_escalate": math.Inf(-1)}},
		{"nan_int_field", map[string]any{"min_steps_before_taper": math.NaN()}},
		{"inf_int_field", map[string]any{"switch_cooldown_sec": math.Inf(1)}},
		{"non_int_json_number", map[string]any{"treatment_pct": json.Number("12.5")}},
		{"string_for_bool", map[string]any{"safe_step_gate": "true"}},
		{"string_for_parent_mid_task_comlink", map[string]any{"parent_mid_task_comlink_enabled": "false"}},
		{"string_for_cache_break_even", map[string]any{"cache_break_even_gate": "false"}},
		{"string_for_single_jump", map[string]any{"single_jump_on_cache_bust": "false"}},
		{"string_for_cross_tier", map[string]any{"cross_tier_escalation": "false"}},
		{"string_for_escalation_all_roles", map[string]any{"escalation_all_roles": "true"}},
		{"int_for_bool", map[string]any{"start_routing_enabled": 1}},
		{"string_for_int", map[string]any{"treatment_pct": "50"}},
		{"int_for_mode", map[string]any{"mode": 1}},
		{"nil_field_value", map[string]any{"safe_step_gate": nil}},
		{"unknown_camel_case_field", map[string]any{"SafeStepGate": false}},
	}
	for _, tc := range strictRejects {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := parseDynamicModelPolicyArg(tc.raw); err == nil {
				t.Fatalf("%s: expected error, got %+v", tc.name, got)
			}
		})
	}
}

func TestNexSwarmInit_TopLevelParentMidTaskComlinkShorthand(t *testing.T) {
	t.Parallel()
	h := newMCPTestHarness(t)

	// 1. Root swarm with top-level shorthand alone initializes default policy with override.
	rootFalseConv := "conv-pmt-top-false"
	h.mustCall(t, rootFalseConv, "nex_swarm_init", map[string]any{
		"title":                           "TopLevel PMT False",
		"goal_purpose":                    "Verify top-level parent_mid_task_comlink_enabled=false",
		"parent_mid_task_comlink_enabled": false,
	})
	sidFalse, _ := h.Mgr.SwarmIDForConversation(rootFalseConv)
	snapFalse, _ := h.Mgr.GetSwarm(sidFalse)
	if snapFalse.DynamicModelPolicy == nil || snapFalse.DynamicModelPolicy.ParentMidTaskComlinkEnabled {
		t.Fatalf("expected ParentMidTaskComlinkEnabled=false, got %+v", snapFalse.DynamicModelPolicy)
	}
	if snapFalse.DynamicModelPolicy.Mode != swarm.DefaultTaperMode {
		t.Fatalf("expected default mode %q, got %q", swarm.DefaultTaperMode, snapFalse.DynamicModelPolicy.Mode)
	}

	// 2. Top-level shorthand merges into dynamic_model_policy when nested field is omitted.
	mergeConv := "conv-pmt-merge"
	h.mustCall(t, mergeConv, "nex_swarm_init", map[string]any{
		"title":                           "TopLevel PMT Merge",
		"goal_purpose":                    "Merge top-level shorthand with dynamic_model_policy",
		"parent_mid_task_comlink_enabled": false,
		"dynamic_model_policy": map[string]any{
			"mode": "active",
		},
	})
	sidMerge, _ := h.Mgr.SwarmIDForConversation(mergeConv)
	snapMerge, _ := h.Mgr.GetSwarm(sidMerge)
	if snapMerge.DynamicModelPolicy == nil || snapMerge.DynamicModelPolicy.Mode != swarm.TaperModeActive || snapMerge.DynamicModelPolicy.ParentMidTaskComlinkEnabled {
		t.Fatalf("expected merged active policy with ParentMidTaskComlinkEnabled=false, got %+v", snapMerge.DynamicModelPolicy)
	}

	// 3. Conflicting top-level and nested values reject cleanly.
	conflictRes := h.call("conv-pmt-conflict", "nex_swarm_init", map[string]any{
		"title":                           "Conflict",
		"goal_purpose":                    "Reject conflicting parent_mid_task_comlink_enabled",
		"parent_mid_task_comlink_enabled": false,
		"dynamic_model_policy": map[string]any{
			"parent_mid_task_comlink_enabled": true,
		},
	})
	if !conflictRes.IsError || !strings.Contains(conflictRes.Content[0].Text, "conflicting") {
		t.Fatalf("expected conflict error, got %+v", conflictRes)
	}

	// 4. Nested child passing top-level parent_mid_task_comlink_enabled=true preserves parent mode=active.
	parentConv := "conv-pmt-parent"
	h.mustCall(t, parentConv, "nex_swarm_init", map[string]any{
		"title":        "Parent Active",
		"goal_purpose": "Verify child preserves inherited dynamic_model_policy mode",
		"dynamic_model_policy": map[string]any{
			"mode":                            "active",
			"parent_mid_task_comlink_enabled": false,
		},
	})
	parentSID, _ := h.Mgr.SwarmIDForConversation(parentConv)
	h.mustCall(t, parentConv, "nex_worker_spawn", map[string]any{
		"swarm_id": parentSID,
		"name":     "w1",
		"role":     "worker",
		"brief":    "sprout child",
	})
	h.mustCall(t, parentConv, "nex_task_create", map[string]any{
		"swarm_id": parentSID,
		"tasks": []any{
			map[string]any{"name": "parent_t1", "purpose": "sprout", "owned_paths": []any{"pkg/**"}},
		},
	})
	parentSnap, _ := h.Mgr.GetSwarm(parentSID)
	wConv := parentSnap.Members["w1"].ConversationID
	h.mustCall(t, wConv, "nex_task_claim", map[string]any{"swarm_id": parentSID, "task_name": "parent_t1"})

	childRes := h.mustCall(t, wConv, "nex_swarm_init", map[string]any{
		"parent_swarm_id":                 parentSID,
		"parent_task_name":                "parent_t1",
		"title":                           "Child Inherit",
		"goal_purpose":                    "Inherit parent active mode while enabling comlink taper",
		"parent_mid_task_comlink_enabled": true,
	})
	childSnap, ok := childRes.StructuredContent.(*swarm.SwarmSnapshot)
	if !ok || childSnap == nil || childSnap.DynamicModelPolicy == nil {
		t.Fatalf("expected child swarm with DynamicModelPolicy, got ok=%v snap=%+v", ok, childSnap)
	}
	if childSnap.DynamicModelPolicy.Mode != swarm.TaperModeActive || !childSnap.DynamicModelPolicy.ParentMidTaskComlinkEnabled {
		t.Fatalf("expected child to inherit mode=active and apply parent_mid_task_comlink_enabled=true, got %+v", childSnap.DynamicModelPolicy)
	}
}
