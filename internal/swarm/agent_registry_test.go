package swarm

import (
	"path/filepath"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/schema"
)

func TestLoadAgentRegistry_ShippedAgents(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	noErr(t, err, "abs root")
	reg, err := LoadAgentRegistry(filepath.Join(root, "agents"))
	noErr(t, err, "LoadAgentRegistry")
	wantEq(t, reg.Len(), 43, "shipped agent count")

	for _, tc := range []struct {
		name, style, model, role, quota, cmd  string
		mainAgent, subagent, hidden, readOnly bool
	}{
		{"nexum-worker", "main", "", RoleWorker, "", "", true, true, false, false},
		{"nexum-verifier", "main", "", RoleVerifier, QuotaClassVerifier, "", true, false, false, true},
		{"workspace-conflict-arbiter", "subagent", "", RoleBroker, QuotaClassStandard, "", false, true, true, true},
		{"accord-stage-architect", "", "", RoleAccordCompiler, "", "", false, false, false, false},
		{"breach-incomplete-salvager", "", "", RoleHealer, "", "", false, false, false, false},
		{"sandbox-hw-executor", "", "", RoleActuator, "", "", false, false, false, false},
		{"binding-actuation-executor", "executable", "", RoleActuator, QuotaClassZeroToken, "bin/nectere-exec", false, true, true, false},
		{"comlink-mesh-broker", "executable", "", RoleBroker, QuotaClassZeroToken, "bin/nectere-exec", false, true, true, false},
		{"comlink-event-sentinel", "executable", "", RoleOperator, QuotaClassZeroToken, "bin/nectere-exec", false, true, true, false},
		{"constitutional-invariant-guardian", "subagent", "", RoleVerifier, "", "", false, true, true, true},
		{"capability-auction-dispatcher", "subagent", "", RoleBroker, "", "", false, true, true, true},
		{"external-ci-incident-responder", "subagent", "", RoleWorker, "", "", false, true, true, false},
		{"brokered-verify-worker", "executable", "", RoleWorker, QuotaClassZeroToken, "bin/nectere-exec", false, true, true, false},
		{"threshold-decrypt-custodian", "executable", "", RoleOperator, QuotaClassZeroToken, "bin/nectere-exec", false, true, true, false},
		{"bft-authority-node", "executable", "", RoleOperator, QuotaClassZeroToken, "bin/nectere-exec", false, true, true, false},
		{"dynamic-steering-controller", "subagent", "", RoleOperator, QuotaClassStandard, "", false, true, true, true},
		{"experimenter", "subagent", "", RoleOperator, QuotaClassStandard, "", false, true, true, false},
	} {
		d, ok := reg.Get(tc.name)
		wantTrue(t, ok, "missing agent %q", tc.name)
		if tc.style != "" {
			wantEq(t, d.Style, tc.style, tc.name, "style")
		}
		// Portable manifests inherit model routing instead of pinning the
		// model from the former internal-build config.yaml files.
		wantEq(t, d.Model, tc.model, tc.name, "model")
		wantEq(t, d.DefaultRole, tc.role, tc.name, "role")
		if tc.quota != "" {
			wantEq(t, d.QuotaClass, tc.quota, tc.name, "quota")
		}
		if tc.cmd != "" {
			wantTrue(t, d.CommandSpec != nil && d.CommandSpec.EffectiveCommand() == tc.cmd, "unexpected command for %s: %+v", tc.name, d.CommandSpec)
		}
		wantTrue(t, (!tc.mainAgent || d.MainAgent) && (!tc.subagent || d.Subagent) && (!tc.hidden || d.Hidden), "flags mismatch %s: %+v", tc.name, d)
		if tc.style == "subagent" {
			wantTrue(t, !d.MainAgent && d.ReadOnly == tc.readOnly, "subagent flags %s: %+v", tc.name, d)
		}
	}
	if nw, _ := reg.Get("nexum-worker"); !nw.MainAgent || !nw.Subagent {
		t.Fatalf("expected nexum-worker MainAgent && Subagent")
	}
	if nv, _ := reg.Get("nexum-verifier"); !nv.MainAgent || !nv.ReadOnly {
		t.Fatalf("expected nexum-verifier MainAgent && ReadOnly")
	}
	if arb, _ := reg.Get("workspace-conflict-arbiter"); arb.MainAgent || !arb.Subagent || !arb.Hidden {
		t.Fatalf("unexpected arbiter flags: %+v", arb)
	}

	for _, execTC := range []struct {
		name, roleArg, wantRole, wantTag string
	}{
		{"brokered-verify-worker", "verify-worker", RoleWorker, "verify_run"},
		{"threshold-decrypt-custodian", "threshold-custodian", RoleOperator, "threshold_paillier"},
		{"bft-authority-node", "bft-authority", RoleOperator, "bft_authority"},
	} {
		d, ok := reg.Get(execTC.name)
		wantTrue(t, ok && d.CommandSpec != nil, "missing executable spec for %s", execTC.name)
		wantEq(t, d.CommandSpec.EffectiveCommand(), "bin/nectere-exec", execTC.name, "cmd")
		wantEq(t, d.CommandSpec.Protocol, "ndjson", execTC.name, "protocol")
		wantTrue(t, slices.Equal(d.CommandSpec.Args, []string{"--role", execTC.roleArg}), "%s args=%v", execTC.name, d.CommandSpec.Args)
		wantTrue(t, slices.Contains(d.CapabilityTags, execTC.wantTag), "%s missing tag %q in %v", execTC.name, execTC.wantTag, d.CapabilityTags)
		resolvedRole, fromReg := reg.ResolveRole(execTC.name)
		wantTrue(t, fromReg && resolvedRole == execTC.wantRole, "%s ResolveRole=(%q,%v), want (%q,true)", execTC.name, resolvedRole, fromReg, execTC.wantRole)
	}
	if dsc, ok := reg.Get("dynamic-steering-controller"); !ok || !dsc.ReadOnly || dsc.MainAgent || !dsc.Subagent || !dsc.Hidden ||
		dsc.DefaultRole != RoleOperator || dsc.DefaultPermissionPolicy != schema.PermissionPolicyBoundedResearch ||
		!slices.Contains(dsc.CapabilityTags, "permit_steer") || !slices.Contains(dsc.CapabilityTags, "read_only") {
		t.Fatalf("unexpected dynamic-steering-controller descriptor: ok=%v %+v", ok, dsc)
	}

	for slug, wantRole := range map[string]string{
		"binding-actuation-executor": RoleActuator, "comlink-mesh-broker": RoleBroker,
		"comlink-event-sentinel": RoleOperator, "constitutional-invariant-guardian": RoleVerifier,
		"capability-auction-dispatcher": RoleBroker, "external-ci-incident-responder": RoleWorker,
		"brokered-verify-worker": RoleWorker, "threshold-decrypt-custodian": RoleOperator,
		"bft-authority-node": RoleOperator, "dynamic-steering-controller": RoleOperator,
		"custom-planner-agent": RolePlanner,
		"custom-auction-agent": RoleBroker, "custom-dispatcher-agent": RoleBroker,
		"custom-incident-agent": RoleWorker, "custom-responder-agent": RoleWorker,
	} {
		wantEq(t, InferDefaultRoleForAgent(slug, nil), wantRole, "infer role", slug)
	}

	list := reg.List()
	wantEq(t, len(list), 43, "List() count")
	for i := 1; i < len(list); i++ {
		wantTrue(t, list[i-1].Name < list[i].Name, "List() not sorted: %q >= %q", list[i-1].Name, list[i].Name)
	}
}

func TestLoadAgentRegistry_AllFieldsAndPrecedence(t *testing.T) {
	dir := t.TempDir()
	for path, body := range map[string]string{
		"custom-broker/agent.md":     "---\nname: custom-broker\ndescription: From markdown\nmainAgent: false\nsubagent: true\nmodel: MODEL_GEMINI_FLASH_LITE\nquota_class: trivial\ncapability_tags:\n  - md_tag\ndomain_roles:\n  - md_domain\nkickoff_template: MD kickoff\ndefault_role: worker\ndefault_permission_policy: yolo\ntools:\n  - read_file\n---\nBody\n",
		"custom-broker/config.yaml":  "agent_config:\n  model: MODEL_GEMINI_FLASH_NEXT\n  quota_class: standard\n  capability_tags: [yaml_tag]\n  domain_roles: [security]\n  kickoff_template: YAML kickoff\n  default_role: operator\n  default_permission_policy: bounded_research\n  mixin_config:\n    tools:\n      - {name: read_file, builtin: true}\n      - {name: update_focus, builtin: true}\n",
		"custom-broker/agent.json":   `{"name":"custom-broker","description":"From agent.json","main_agent":false,"subagent":true,"provider_name":"nectere","quota_class":"complex","capability_tags":["json_tag"],"domain_roles":["arbiter"],"kickoff_template":"JSON kickoff wins","default_role":"broker","default_permission_policy":"strict","configPath":{"relativePathToConfig":"config.yaml"}}`,
		"zero-token-gate/agent.json": `{"name":"zero-token-gate","description":"Zero-token","main_agent":false,"subagent":true,"default_role":"verifier","command_spec":{"command":"nectere-gate-witness","args":["--mode","ndjson"],"env":{"GATE_STRICT":"1"},"protocol":"ndjson","timeout_seconds":30}}`,
		"portable-scout/agent.md":    "---\nname: portable-scout\ndescription: Portable\nmainAgent: false\nsubagent: true\nquotaClass: trivial\ndefaultRole: worker\ntools:\n  - read_file\n---\n",
	} {
		writeTestFile(t, filepath.Join(dir, path), body)
	}

	reg, err := LoadAgentRegistry(dir)
	noErr(t, err, "LoadAgentRegistry")
	wantEq(t, reg.Len(), 3, "custom registry count")

	cb, ok := reg.Get("custom-broker")
	wantTrue(t, ok && cb.Description == "From agent.json" && cb.ProviderName == "nectere" &&
		cb.Model == "MODEL_GEMINI_FLASH_NEXT" && cb.QuotaClass == QuotaClassComplex &&
		cb.DefaultRole == RoleBroker && cb.DefaultPermissionPolicy == schema.PermissionPolicyStrict &&
		cb.KickoffTemplate == "JSON kickoff wins" && cb.ReadOnly && cb.Style == "subagent", "unexpected custom-broker: ok=%v %+v", ok, cb)
	for _, tag := range []string{"md_tag", "yaml_tag", "json_tag"} {
		wantTrue(t, slices.Contains(cb.CapabilityTags, tag), "missing tag %q in %v", tag, cb.CapabilityTags)
	}
	for _, dr := range []string{"md_domain", "security", "arbiter"} {
		wantTrue(t, slices.Contains(cb.DomainRoles, dr), "missing domain role %q in %v", dr, cb.DomainRoles)
	}

	zt, ok := reg.Get("zero-token-gate")
	wantTrue(t, ok && zt.Style == "executable" && zt.QuotaClass == QuotaClassZeroToken && zt.DefaultRole == RoleVerifier &&
		zt.CommandSpec != nil && zt.CommandSpec.EffectiveCommand() == "nectere-gate-witness" &&
		zt.CommandSpec.Protocol == "ndjson" && zt.CommandSpec.TimeoutSeconds == 30, "unexpected zero-token-gate: ok=%v %+v", ok, zt)
	ps, ok := reg.Get("portable-scout")
	wantTrue(t, ok && ps.QuotaClass == QuotaClassTrivial && ps.DefaultRole == RoleWorker && ps.ReadOnly, "unexpected portable-scout: ok=%v %+v", ok, ps)
}
