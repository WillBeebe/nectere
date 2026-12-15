package schema

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func req(t *testing.T, ok bool, msg string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(msg, args...)
	}
}

func TestParseAndValidate_Table(t *testing.T) {
	for _, tc := range []struct {
		name, yaml, wantErr, wantWarn string
		check                         func(*testing.T, *ValidatedPlan)
	}{
		{
			name: "continue_session_and_templates",
			yaml: "version: 1\nname: swarm-then-continue\ninputs:\n  topic:\n    type: string\n    required: true\nnodes:\n  - id: swarm_research\n    agent: swarm-researcher\n    model: Gemini Pro Max\n    swarm: true\n    goal: \"Complete verified multi-angle research\"\n    prompt: \"Investigate {{inputs.topic}}\"\n  - id: pro_continue\n    depends_on: [swarm_research]\n    session_mode: continue_session\n    session_from: swarm_research\n    model: Gemini Pro\n    prompt: \"Now synthesize {{inputs.topic}} using prior digest {{nodes.swarm_research.handoff_digest}}\"\n",
			check: func(t *testing.T, plan *ValidatedPlan) {
				req(t, strings.Join(plan.TopoOrder, ",") == "swarm_research,pro_continue" && plan.Pipeline.Coordinator.PermissionPolicy == PermissionPolicyYOLO, "unexpected plan: %+v", plan.TopoOrder)
			},
		},
		{"detects_cycles", "version: 1\nname: cyclic\nnodes:\n  - id: a\n    depends_on: [b]\n    prompt: a\n  - id: b\n    depends_on: [a]\n    prompt: b\n", "cycle", "", nil},
		{"rejects_concurrent_continue_session", "version: 1\nname: conflict\nnodes:\n  - id: root\n    prompt: start\n  - id: branch_a\n    depends_on: [root]\n    session_mode: continue_session\n    session_from: root\n    prompt: continue A\n  - id: branch_b\n    depends_on: [root]\n    session_mode: continue_session\n    session_from: root\n    prompt: continue B\n", "concurrent continue_session conflict", "", nil},
		{
			name: "allows_parallel_fork_session",
			yaml: "version: 1\nname: parallel-fork\nnodes:\n  - id: root\n    prompt: start\n  - id: branch_a\n    depends_on: [root]\n    session_mode: fork_session\n    session_from: root\n    model: Gemini Pro\n    prompt: fork A\n  - id: branch_b\n    depends_on: [root]\n    session_mode: fork_session\n    session_from: root\n    model: Claude Opus (High)\n    prompt: fork B\n  - id: join\n    depends_on: [branch_a, branch_b]\n    prompt: \"join {{nodes.branch_a.output}} and {{nodes.branch_b.output}}\"\n",
			check: func(t *testing.T, plan *ValidatedPlan) {
				req(t, len(plan.Layers) == 3, "expected 3 layers, got %d", len(plan.Layers))
			},
		},
		{"notify_comlink_templated", "version: 1\nname: notify-templated\ninputs:\n  comlink_contact:\n    default: \"\"\nnotify:\n  comlink_contact: \"{{inputs.comlink_contact}}\"\n  on_complete: true\nnodes:\n  - id: step_one\n    prompt: Run\n", "", "NONE", nil},
		{"notify_comlink_undeclared_input_warns", "version: 1\nname: notify-undeclared\nnotify:\n  comlink_contact: \"{{inputs.missing_contact}}\"\nnodes:\n  - id: step_one\n    prompt: Run\n", "", "missing_contact", nil},
		{"notify_comlink_bad_namespace", "version: 1\nname: notify-bad-ns\nnotify:\n  comlink_contact: \"{{nodes.step_one.output}}\"\nnodes:\n  - id: step_one\n    prompt: Run\n", "unsupported template namespace", "", nil},
		{
			name: "swarm_modes",
			yaml: "version: 1\nname: swarm-modes\nnodes:\n  - id: default_swarm_node\n    swarm: true\n    prompt: default nexum\n  - id: native_opt_in\n    swarm_mode: native\n    prompt: explicit native\n  - id: nexum_node\n    swarm_mode: nexum\n    prompt: nexum\n",
			check: func(t *testing.T, plan *ValidatedPlan) {
				for id, mode := range map[string]string{"default_swarm_node": SwarmModeNexum, "native_opt_in": SwarmModeNative, "nexum_node": SwarmModeNexum} {
					n := plan.NodesByID[id]
					req(t, n.Swarm && n.SwarmMode == mode, "node %s got %+v", id, n)
				}
			},
		},
		{"bad_swarm_mode", "version: 1\nname: bad-swarm-mode\nnodes:\n  - id: n1\n    swarm_mode: magic\n    prompt: bad\n", "invalid swarm_mode", "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := ParseAndValidate([]byte(tc.yaml), "")
			if tc.wantErr != "" {
				req(t, err != nil && strings.Contains(err.Error(), tc.wantErr), "expected %q, got %v", tc.wantErr, err)
				return
			}
			req(t, err == nil, "ParseAndValidate: %v", err)
			if tc.wantWarn == "NONE" {
				req(t, len(plan.Warnings) == 0, "expected 0 warnings, got %v", plan.Warnings)
			} else {
				req(t, tc.wantWarn == "" || (len(plan.Warnings) > 0 && strings.Contains(plan.Warnings[0], tc.wantWarn)), "expected warning %q, got %v", tc.wantWarn, plan.Warnings)
			}
			if tc.check != nil {
				tc.check(t, plan)
			}
		})
	}
}

func TestSubDAGExpansionAndCondition(t *testing.T) {
	dir := t.TempDir()
	req(t, os.WriteFile(filepath.Join(dir, "sub.yaml"), []byte("version: 1\nname: audit-sub\ninputs:\n  draft:\n    required: true\nnodes:\n  - id: audit\n    agent: red-team-auditor\n    prompt: \"Audit: {{inputs.draft}}\"\n  - id: polish\n    depends_on: [audit]\n    agent: synthesizer\n    prompt: \"Polish using {{nodes.audit.output}}\"\n"), 0o600) == nil, "write sub")
	parentPath := filepath.Join(dir, "parent.yaml")
	req(t, os.WriteFile(parentPath, []byte("version: 1\nname: composed-parent\ninputs:\n  topic:\n    required: true\nnodes:\n  - id: research\n    agent: swarm-researcher\n    swarm: true\n    prompt: \"Research {{inputs.topic}}\"\n  - id: review_flow\n    uses: ./sub.yaml\n    depends_on: [research]\n    with:\n      draft: \"{{nodes.research.output}}\"\n  - id: publish\n    depends_on: [review_flow]\n    prompt: \"Publish {{nodes.review_flow.output}}\"\n"), 0o600) == nil, "write parent")
	plan, err := LoadFile(parentPath)
	req(t, err == nil, "LoadFile: %v", err)
	req(t, strings.Join(plan.TopoOrder, ",") == "research,review_flow__audit,review_flow__polish,publish", "topo order=%v", plan.TopoOrder)
	req(t, strings.Contains(plan.NodesByID["review_flow__audit"].Prompt, "{{nodes.research.output}}"), "input rewrite failed")
	req(t, strings.Contains(plan.NodesByID["publish"].Prompt, "{{nodes.review_flow__polish.output}}"), "sink alias rewrite failed")

	ctx := NodeTemplateContext{Nodes: map[string]NodeOutputContext{"audit": {Output: "VERDICT: NEEDS_REVISION\nMissing data.", Outcome: OutcomeAccepted}}}
	for cond, want := range map[string]bool{
		`contains(nodes.audit.output, "NEEDS_REVISION")`:  true,
		`!contains(nodes.audit.output, "NEEDS_REVISION")`: false,
		`nodes.audit.outcome == "accepted"`:               true,
		`nodes.audit.outcome != "rejected"`:               true,
		"":                                                true,
	} {
		ok, err := EvaluateCondition(cond, ctx)
		req(t, err == nil && ok == want, "EvaluateCondition(%q) = (%v, %v)", cond, ok, err)
	}
}

func TestValidateConditionSyntax(t *testing.T) {
	makeYAML := func(cond string) []byte {
		return []byte("version: 1\nname: cond-test\nnodes:\n  - id: step_a\n    prompt: a\n  - id: step_b\n    depends_on: [step_a]\n    condition: " + cond + "\n    prompt: b\n")
	}
	for _, cond := range []string{
		`""`,
		`'contains(nodes.step_a.output, "ok")'`,
		`'!contains(nodes.step_a.output, "err")'`,
		`'nodes.step_a.outcome == "accepted"'`,
		`'nodes.step_a.outcome != "rejected"'`,
		`'!nodes.step_a.outcome == "accepted"'`,
	} {
		_, err := ParseAndValidate(makeYAML(cond), "")
		req(t, err == nil, "expected valid condition %s, got err: %v", cond, err)
	}

	for _, tc := range []struct {
		name, cond, wantSub string
	}{
		{"compound_and", `'nodes.step_a.outcome == "accepted" && contains(nodes.step_a.output, "ok")'`, "&&"},
		{"compound_or", `'nodes.step_a.outcome == "accepted" || nodes.step_a.outcome == "incomplete"'`, "||"},
		{"double_negate", `'!!contains(nodes.step_a.output, "ok")'`, "invalid condition"},
		{"bare_negate", `'!'`, "invalid condition"},
		{"unclosed_contains", `'contains(nodes.step_a.output, "ok"'`, "malformed contains()"},
		{"contains_missing_comma", `'contains(nodes.step_a.output)'`, "malformed contains()"},
		{"contains_empty_arg", `'contains(, "ok")'`, "malformed contains()"},
		{"malformed_eq", `'== "accepted"'`, "malformed comparison"},
		{"unknown_syntax", `'nodes.step_a.outcome'`, "unsupported condition syntax"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseAndValidate(makeYAML(tc.cond), "")
			req(t, err != nil, "expected error for %s, got nil", tc.name)
			req(t, strings.Contains(err.Error(), "step_b"), "expected node ID in error, got: %v", err)
			req(t, strings.Contains(err.Error(), tc.wantSub), "expected %q in error, got: %v", tc.wantSub, err)
		})
	}
}

func TestBuiltinPipelinesValidate(t *testing.T) {
	files, err := filepath.Glob("../../pipelines/*.yaml")
	req(t, err == nil && len(files) > 0, "glob pipelines: %v (count=%d)", err, len(files))
	for _, f := range files {
		t.Run(filepath.Base(f), func(t *testing.T) {
			_, err := LoadFile(f)
			req(t, err == nil, "LoadFile(%s): %v", f, err)
		})
	}
}
