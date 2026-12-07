package schema

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseAndValidate_ContinueSessionAndTemplates(t *testing.T) {
	raw := []byte(`
version: 1
name: swarm-then-continue
inputs:
  topic:
    type: string
    required: true
nodes:
  - id: swarm_research
    agent: swarm-researcher
    model: Gemini 4 Neon (XHigh)
    swarm: true
    goal: "Complete verified multi-angle research"
    prompt: "Investigate {{inputs.topic}}"
  - id: hydrogen_continue
    depends_on: [swarm_research]
    session_mode: continue_session
    session_from: swarm_research
    model: Gemini 4 Hydrogen (High)
    prompt: "Now synthesize {{inputs.topic}} using prior digest {{nodes.swarm_research.handoff_digest}}"
`)
	plan, err := ParseAndValidate(raw, "")
	if err != nil {
		t.Fatalf("ParseAndValidate failed: %v", err)
	}
	if got := strings.Join(plan.TopoOrder, ","); got != "swarm_research,hydrogen_continue" {
		t.Fatalf("unexpected topo order: %s", got)
	}
	if plan.Pipeline.Coordinator.PermissionPolicy != PermissionPolicyYOLO {
		t.Fatalf("expected default permission policy yolo, got %q", plan.Pipeline.Coordinator.PermissionPolicy)
	}
}

func TestValidate_DetectsCycles(t *testing.T) {
	raw := []byte(`
version: 1
name: cyclic
nodes:
  - id: a
    depends_on: [b]
    prompt: "a"
  - id: b
    depends_on: [a]
    prompt: "b"
`)
	_, err := ParseAndValidate(raw, "")
	if err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("expected cycle error, got %v", err)
	}
}

func TestValidate_RejectsConcurrentContinueSessionConflict(t *testing.T) {
	raw := []byte(`
version: 1
name: conflict
nodes:
  - id: root
    prompt: "start"
  - id: branch_a
    depends_on: [root]
    session_mode: continue_session
    session_from: root
    prompt: "continue A"
  - id: branch_b
    depends_on: [root]
    session_mode: continue_session
    session_from: root
    prompt: "continue B"
`)
	_, err := ParseAndValidate(raw, "")
	if err == nil || !strings.Contains(err.Error(), "concurrent continue_session conflict") {
		t.Fatalf("expected concurrent continue_session conflict error, got %v", err)
	}
}

func TestValidate_AllowsParallelForkSession(t *testing.T) {
	raw := []byte(`
version: 1
name: parallel-fork
nodes:
  - id: root
    prompt: "start"
  - id: branch_a
    depends_on: [root]
    session_mode: fork_session
    session_from: root
    model: Gemini 4 Hydrogen (High)
    prompt: "fork A"
  - id: branch_b
    depends_on: [root]
    session_mode: fork_session
    session_from: root
    model: Claude Opus 5.5 (High)
    prompt: "fork B"
  - id: join
    depends_on: [branch_a, branch_b]
    prompt: "join {{nodes.branch_a.output}} and {{nodes.branch_b.output}}"
`)
	plan, err := ParseAndValidate(raw, "")
	if err != nil {
		t.Fatalf("expected parallel fork_session to succeed, got %v", err)
	}
	if len(plan.Layers) != 3 {
		t.Fatalf("expected 3 layers, got %d (%v)", len(plan.Layers), plan.Layers)
	}
}

func TestSubDAGExpansionAndComposition(t *testing.T) {
	dir := t.TempDir()
	subPath := filepath.Join(dir, "sub.yaml")
	subYAML := `
version: 1
name: audit-sub
inputs:
  draft:
    required: true
nodes:
  - id: audit
    agent: red-team-auditor
    prompt: "Audit: {{inputs.draft}}"
  - id: polish
    depends_on: [audit]
    agent: synthesizer
    prompt: "Polish using {{nodes.audit.output}}"
`
	if err := os.WriteFile(subPath, []byte(subYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	parentPath := filepath.Join(dir, "parent.yaml")
	parentYAML := `
version: 1
name: composed-parent
inputs:
  topic:
    required: true
nodes:
  - id: research
    agent: swarm-researcher
    swarm: true
    prompt: "Research {{inputs.topic}}"
  - id: review_flow
    uses: ./sub.yaml
    depends_on: [research]
    with:
      draft: "{{nodes.research.output}}"
  - id: publish
    depends_on: [review_flow]
    prompt: "Publish {{nodes.review_flow.output}}"
`
	if err := os.WriteFile(parentPath, []byte(parentYAML), 0o600); err != nil {
		t.Fatal(err)
	}

	plan, err := LoadFile(parentPath)
	if err != nil {
		t.Fatalf("LoadFile sub-DAG failed: %v", err)
	}
	want := "research,review_flow__audit,review_flow__polish,publish"
	if got := strings.Join(plan.TopoOrder, ","); got != want {
		t.Fatalf("topo order got %q, want %q", got, want)
	}
	auditNode := plan.NodesByID["review_flow__audit"]
	if !strings.Contains(auditNode.Prompt, "{{nodes.research.output}}") {
		t.Fatalf("expected sub-DAG input rewrite, got prompt %q", auditNode.Prompt)
	}
	pubNode := plan.NodesByID["publish"]
	if !strings.Contains(pubNode.Prompt, "{{nodes.review_flow__polish.output}}") {
		t.Fatalf("expected downstream sink alias rewrite, got prompt %q", pubNode.Prompt)
	}
}

func TestEvaluateCondition(t *testing.T) {
	ctx := NodeTemplateContext{
		Nodes: map[string]NodeOutputContext{
			"audit": {Output: "VERDICT: NEEDS_REVISION\nMissing data.", Outcome: OutcomeAccepted},
		},
	}
	ok, err := EvaluateCondition(`contains(nodes.audit.output, "NEEDS_REVISION")`, ctx)
	if err != nil || !ok {
		t.Fatalf("expected contains true, got ok=%v err=%v", ok, err)
	}
	ok, err = EvaluateCondition(`!contains(nodes.audit.output, "NEEDS_REVISION")`, ctx)
	if err != nil || ok {
		t.Fatalf("expected negated contains false, got ok=%v err=%v", ok, err)
	}
	ok, err = EvaluateCondition(`nodes.audit.outcome == "accepted"`, ctx)
	if err != nil || !ok {
		t.Fatalf("expected outcome equality true, got ok=%v err=%v", ok, err)
	}
}

func TestValidate_NotifyComlinkTemplate(t *testing.T) {
	validYAML := []byte(`
version: 1
name: notify-templated
inputs:
  comlink_contact:
    default: ""
notify:
  comlink_contact: "{{inputs.comlink_contact}}"
  on_complete: true
nodes:
  - id: step_one
    prompt: "Run"
`)
	plan, err := ParseAndValidate(validYAML, "")
	if err != nil {
		t.Fatalf("expected templated comlink_contact to validate, got %v", err)
	}
	if len(plan.Warnings) != 0 {
		t.Fatalf("expected zero warnings, got %v", plan.Warnings)
	}

	warnYAML := []byte(`
version: 1
name: notify-undeclared
notify:
  comlink_contact: "{{inputs.missing_contact}}"
nodes:
  - id: step_one
    prompt: "Run"
`)
	plan, err = ParseAndValidate(warnYAML, "")
	if err != nil {
		t.Fatalf("expected warning (not error) for undeclared notify input, got %v", err)
	}
	if len(plan.Warnings) == 0 || !strings.Contains(plan.Warnings[0], "missing_contact") {
		t.Fatalf("expected warning about missing_contact, got %v", plan.Warnings)
	}

	badYAML := []byte(`
version: 1
name: notify-bad-ns
notify:
  comlink_contact: "{{nodes.step_one.output}}"
nodes:
  - id: step_one
    prompt: "Run"
`)
	if _, err := ParseAndValidate(badYAML, ""); err == nil || !strings.Contains(err.Error(), "unsupported template namespace") {
		t.Fatalf("expected unsupported template namespace error, got %v", err)
	}
}

func TestValidate_SwarmMode(t *testing.T) {
	plan, err := ParseAndValidate([]byte(`
version: 1
name: swarm-modes
nodes:
  - id: default_swarm_node
    swarm: true
    prompt: "default nexum"
  - id: native_opt_in
    swarm_mode: native
    prompt: "explicit native"
  - id: nexum_node
    swarm_mode: nexum
    prompt: "nexum"
`), "")
	if err != nil {
		t.Fatalf("ParseAndValidate failed: %v", err)
	}
	if !plan.NodesByID["default_swarm_node"].Swarm || plan.NodesByID["default_swarm_node"].SwarmMode != SwarmModeNexum {
		t.Fatalf("expected swarm=true default to swarm_mode=nexum, got %+v", plan.NodesByID["default_swarm_node"])
	}
	if !plan.NodesByID["native_opt_in"].Swarm || plan.NodesByID["native_opt_in"].SwarmMode != SwarmModeNative {
		t.Fatalf("expected explicit swarm_mode=native to preserve native, got %+v", plan.NodesByID["native_opt_in"])
	}
	if !plan.NodesByID["nexum_node"].Swarm || plan.NodesByID["nexum_node"].SwarmMode != SwarmModeNexum {
		t.Fatalf("expected nexum_node swarm=true & swarm_mode=nexum, got %+v", plan.NodesByID["nexum_node"])
	}

	if _, err := ParseAndValidate([]byte(`
version: 1
name: bad-swarm-mode
nodes:
  - id: n1
    swarm_mode: magic
    prompt: "bad"
`), ""); err == nil || !strings.Contains(err.Error(), "invalid swarm_mode") {
		t.Fatalf("expected invalid swarm_mode error, got %v", err)
	}
}
