package swarm

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/internal/schema"
)

func TestLoadAgentRegistry_ShippedAgents(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	reg, err := LoadAgentRegistry(filepath.Join(root, "agents"))
	if err != nil {
		t.Fatalf("LoadAgentRegistry: %v", err)
	}
	if reg.Len() != 38 {
		t.Fatalf("expected 38 shipped agents, got %d", reg.Len())
	}

	// Verify core Style #1 main_agent:true entries.
	nw, ok := reg.Get("nexum-worker")
	if !ok {
		t.Fatal("missing nexum-worker")
	}
	if !nw.MainAgent || !nw.Subagent || nw.Style != "main" || nw.DefaultRole != RoleWorker || nw.QuotaClass != QuotaClassWorker || filepath.Base(nw.Path) != "agent.md" {
		t.Fatalf("unexpected nexum-worker descriptor: %+v", nw)
	}

	nv, ok := reg.Get("nexum-verifier")
	if !ok {
		t.Fatal("missing nexum-verifier")
	}
	if !nv.MainAgent || !nv.ReadOnly || nv.DefaultRole != RoleVerifier || nv.QuotaClass != QuotaClassVerifier {
		t.Fatalf("unexpected nexum-verifier descriptor: %+v", nv)
	}

	// Verify Style #2 subagents with inferred attenuated sub-roles.
	arb, ok := reg.Get("workspace-conflict-arbiter")
	if !ok {
		t.Fatal("missing workspace-conflict-arbiter")
	}
	if arb.MainAgent || !arb.Subagent || !arb.Hidden || arb.Style != "subagent" || arb.DefaultRole != RoleBroker || arb.QuotaClass != QuotaClassStandard {
		t.Fatalf("unexpected workspace-conflict-arbiter descriptor: %+v", arb)
	}

	accArch, ok := reg.Get("accord-stage-architect")
	if !ok {
		t.Fatal("missing accord-stage-architect")
	}
	if accArch.DefaultRole != RoleAccordCompiler {
		t.Fatalf("expected accord-stage-architect default_role=%q, got %q", RoleAccordCompiler, accArch.DefaultRole)
	}

	salv, ok := reg.Get("breach-incomplete-salvager")
	if !ok {
		t.Fatal("missing breach-incomplete-salvager")
	}
	if salv.DefaultRole != RoleHealer {
		t.Fatalf("expected breach-incomplete-salvager default_role=%q, got %q", RoleHealer, salv.DefaultRole)
	}

	hw, ok := reg.Get("sandbox-hw-executor")
	if !ok {
		t.Fatal("missing sandbox-hw-executor")
	}
	if hw.DefaultRole != RoleActuator {
		t.Fatalf("expected sandbox-hw-executor default_role=%q, got %q", RoleActuator, hw.DefaultRole)
	}

	// Verify all 6 Wave-2 shipped descriptors (3 Style #3 + 3 Style #2).
	wave2Style3 := []struct {
		name string
		role string
		cmd  string
	}{
		{"binding-actuation-executor", RoleActuator, "bin/nectere-actuator"},
		{"comlink-mesh-broker", RoleBroker, "bin/nectere-mesh-broker"},
		{"comlink-event-sentinel", RoleOperator, "bin/nectere-event-sentinel"},
	}
	for _, tc := range wave2Style3 {
		d, ok := reg.Get(tc.name)
		if !ok {
			t.Fatalf("missing Wave-2 Style #3 agent %q", tc.name)
		}
		if d.MainAgent || !d.Subagent || !d.Hidden || d.Style != "executable" ||
			d.DefaultRole != tc.role || d.QuotaClass != QuotaClassZeroToken ||
			d.CommandSpec == nil || d.CommandSpec.EffectiveCommand() != tc.cmd {
			t.Fatalf("unexpected Wave-2 Style #3 descriptor for %s: %+v", tc.name, d)
		}
	}

	wave2Style2 := []struct {
		name     string
		role     string
		readOnly bool
	}{
		{"constitutional-invariant-guardian", RoleVerifier, true},
		{"capability-auction-dispatcher", RoleBroker, true},
		{"external-ci-incident-responder", RoleWorker, false},
	}
	for _, tc := range wave2Style2 {
		d, ok := reg.Get(tc.name)
		if !ok {
			t.Fatalf("missing Wave-2 Style #2 agent %q", tc.name)
		}
		if d.MainAgent || !d.Subagent || !d.Hidden || d.Style != "subagent" ||
			d.DefaultRole != tc.role || d.ReadOnly != tc.readOnly {
			t.Fatalf("unexpected Wave-2 Style #2 descriptor for %s: %+v", tc.name, d)
		}
	}

	// Verify InferDefaultRoleForAgent handles all Wave-2 keywords deterministically.
	inferCases := map[string]string{
		"binding-actuation-executor":        RoleActuator,
		"comlink-mesh-broker":               RoleBroker,
		"comlink-event-sentinel":            RoleOperator,
		"constitutional-invariant-guardian": RoleVerifier,
		"capability-auction-dispatcher":     RoleBroker,
		"external-ci-incident-responder":    RoleWorker,
		"custom-auction-agent":              RoleBroker,
		"custom-dispatcher-agent":           RoleBroker,
		"custom-incident-agent":             RoleWorker,
		"custom-responder-agent":            RoleWorker,
	}
	for slug, wantRole := range inferCases {
		if got := InferDefaultRoleForAgent(slug, nil); got != wantRole {
			t.Errorf("InferDefaultRoleForAgent(%q) = %q, want %q", slug, got, wantRole)
		}
	}

	// Verify List() returns sorted descriptors.
	list := reg.List()
	for i := 1; i < len(list); i++ {
		if list[i-1].Name >= list[i].Name {
			t.Fatalf("List() not strictly sorted: %q >= %q", list[i-1].Name, list[i].Name)
		}
	}
}

func TestLoadAgentRegistry_AllFieldsAndPrecedence(t *testing.T) {
	dir := t.TempDir()

	// 1. Style #2 with agent.json + config.yaml + agent.md precedence check.
	s2 := filepath.Join(dir, "custom-broker")
	if err := os.MkdirAll(s2, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s2, "agent.md"), []byte(`---
name: custom-broker
description: From markdown
mainAgent: false
subagent: true
model: MODEL_GEMINI_FLASH_LITE
quota_class: trivial
capability_tags:
  - md_tag
domain_roles:
  - md_domain
kickoff_template: MD kickoff
default_role: worker
default_permission_policy: yolo
tools:
  - read_file
---
Body
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s2, "config.yaml"), []byte(`agent_config:
  model: MODEL_GEMINI_4_HYDROGEN_MEDIUM
  quota_class: standard
  capability_tags:
    - yaml_tag
  domain_roles:
    - security
  kickoff_template: YAML kickoff
  default_role: operator
  default_permission_policy: bounded_research
  mixin_config:
    tools:
      - name: read_file
        builtin: true
      - name: update_focus
        builtin: true
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s2, "agent.json"), []byte(`{
		"name": "custom-broker",
		"description": "From agent.json",
		"main_agent": false,
		"subagent": true,
		"provider_name": "nectere",
		"quota_class": "complex",
		"capability_tags": ["json_tag"],
		"domain_roles": ["arbiter"],
		"kickoff_template": "JSON kickoff wins",
		"default_role": "broker",
		"default_permission_policy": "strict",
		"configPath": {"relativePathToConfig": "config.yaml"}
	}`), 0o644); err != nil {
		t.Fatal(err)
	}

	// 2. Style #3 executable command_spec agent.
	s3 := filepath.Join(dir, "zero-token-gate")
	if err := os.MkdirAll(s3, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s3, "agent.json"), []byte(`{
		"name": "zero-token-gate",
		"description": "Zero-token deterministic gate witness",
		"main_agent": false,
		"subagent": true,
		"default_role": "verifier",
		"command_spec": {
			"command": "nectere-gate-witness",
			"args": ["--mode", "ndjson"],
			"env": {"GATE_STRICT": "1"},
			"protocol": "ndjson",
			"timeout_seconds": 30
		}
	}`), 0o644); err != nil {
		t.Fatal(err)
	}

	// 3. Portable agent.md-only agent.
	mdOnly := filepath.Join(dir, "portable-scout")
	if err := os.MkdirAll(mdOnly, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(mdOnly, "agent.md"), []byte(`---
name: portable-scout
description: Portable markdown scout
mainAgent: false
subagent: true
quotaClass: trivial
defaultRole: worker
tools:
  - read_file
---
`), 0o644); err != nil {
		t.Fatal(err)
	}

	reg, err := LoadAgentRegistry(dir)
	if err != nil {
		t.Fatalf("LoadAgentRegistry: %v", err)
	}
	if reg.Len() != 3 {
		t.Fatalf("expected 3 agents, got %d", reg.Len())
	}

	cb, ok := reg.Get("custom-broker")
	if !ok {
		t.Fatal("missing custom-broker")
	}
	if cb.Description != "From agent.json" || cb.ProviderName != "nectere" ||
		cb.Model != "MODEL_GEMINI_4_HYDROGEN_MEDIUM" || cb.QuotaClass != QuotaClassComplex ||
		cb.DefaultRole != RoleBroker || cb.DefaultPermissionPolicy != schema.PermissionPolicyStrict ||
		cb.KickoffTemplate != "JSON kickoff wins" || !cb.ReadOnly || cb.Style != "subagent" {
		t.Fatalf("unexpected custom-broker descriptor: %+v", cb)
	}
	for _, wantTag := range []string{"md_tag", "yaml_tag", "json_tag"} {
		if !slices.Contains(cb.CapabilityTags, wantTag) {
			t.Fatalf("expected capability tag %q in %v", wantTag, cb.CapabilityTags)
		}
	}
	for _, wantDR := range []string{"md_domain", "security", "arbiter"} {
		if !slices.Contains(cb.DomainRoles, wantDR) {
			t.Fatalf("expected domain role %q in %v", wantDR, cb.DomainRoles)
		}
	}

	zt, ok := reg.Get("zero-token-gate")
	if !ok {
		t.Fatal("missing zero-token-gate")
	}
	if zt.Style != "executable" || zt.QuotaClass != QuotaClassZeroToken || zt.DefaultRole != RoleVerifier ||
		zt.CommandSpec == nil || zt.CommandSpec.EffectiveCommand() != "nectere-gate-witness" ||
		zt.CommandSpec.Protocol != "ndjson" || zt.CommandSpec.TimeoutSeconds != 30 {
		t.Fatalf("unexpected zero-token-gate descriptor: %+v", zt)
	}

	ps, ok := reg.Get("portable-scout")
	if !ok {
		t.Fatal("missing portable-scout")
	}
	if ps.QuotaClass != QuotaClassTrivial || ps.DefaultRole != RoleWorker || !ps.ReadOnly {
		t.Fatalf("unexpected portable-scout descriptor: %+v", ps)
	}
}
