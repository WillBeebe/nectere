package swarm

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
	"github.com/WillBeebe/nectere/v2/internal/execruntime"
)

var staleNexumReleaseInDescriptorRe = regexp.MustCompile(`\bNexum\s+v[0-9]+\.[0-9]+(?:\.[0-9]+)?\b`)

func TestMigratedBuiltinExecutableDescriptors_LaunchSpecAndExtensionPreservation(t *testing.T) {
	repo, err := filepath.Abs(filepath.Join("..", ".."))
	noErr(t, err, "abs repo root")
	reg, err := LoadAgentRegistry(filepath.Join(repo, "agents"))
	noErr(t, err, "LoadAgentRegistry")

	migratedBuiltins := []struct {
		agent    string
		role     string
		wantRole execruntime.BuiltinRole
	}{
		{"bft-authority-node", RoleOperator, execruntime.RoleBFTAuthority},
		{"binding-actuation-executor", RoleActuator, execruntime.RoleActuator},
		{"brokered-verify-worker", RoleWorker, execruntime.RoleVerifyWorker},
		{"comlink-event-sentinel", RoleOperator, execruntime.RoleEventSentinel},
		{"comlink-mesh-broker", RoleBroker, execruntime.RoleMeshBroker},
		{"crypto-proof-verifier", RoleVerifier, execruntime.RoleProofVerifier},
		{"threshold-decrypt-custodian", RoleOperator, execruntime.RoleThresholdCustodian},
		{"tree-budget-treasurer", RoleOperator, execruntime.RoleBudgetTreasurer},
	}

	for _, tc := range migratedBuiltins {
		desc, ok := reg.Get(tc.agent)
		wantTrue(t, ok, "missing shipped builtin executable %s", tc.agent)
		wantEq(t, desc.Style, "executable", tc.agent, "style")
		wantEq(t, desc.DefaultRole, tc.role, tc.agent, "default role")
		wantEq(t, desc.QuotaClass, QuotaClassZeroToken, tc.agent, "quota class")
		wantTrue(t, desc.CommandSpec != nil, "%s missing command_spec", tc.agent)
		wantEq(t, desc.CommandSpec.Command, execruntime.MulticallCommand, tc.agent, "command")
		wantEq(t, desc.CommandSpec.Binary, "", tc.agent, "binary")
		wantEq(t, desc.CommandSpec.Protocol, execruntime.ProtocolNDJSON, tc.agent, "protocol")
		wantTrue(t, slices.Equal(desc.CommandSpec.Args, []string{"--role", string(tc.wantRole)}),
			"%s args = %v, want [--role %s]", tc.agent, desc.CommandSpec.Args, tc.wantRole)

		mem := &MemberRecord{Name: "m-" + tc.agent, Agent: tc.agent, Role: tc.role, Transport: TransportExec}
		got, err := executableLaunchSpec(mem, &desc, "file:///tmp/work")
		noErr(t, err, "executableLaunchSpec "+tc.agent)
		want := execruntime.LaunchSpec{
			Command:  execruntime.MulticallCommand,
			Role:     tc.wantRole,
			Protocol: execruntime.ProtocolNDJSON,
			Dir:      "/tmp/work",
		}
		if got != want {
			t.Fatalf("%s launch spec = %+v, want %+v", tc.agent, got, want)
		}

		raw, err := os.ReadFile(filepath.Join(repo, "agents", tc.agent, "agent.json"))
		noErr(t, err, "read migrated descriptor "+tc.agent)
		if match := staleNexumReleaseInDescriptorRe.FindString(string(raw)); match != "" {
			t.Fatalf("migrated descriptor %s contains stale Nexum version claim %q", tc.agent, match)
		}
	}

	// Signed extension pilot descriptors must remain standalone bin/nectere-* commands and never migrate to bin/nectere-exec.
	for _, tc := range []struct {
		agent   string
		role    string
		witness bool
		wantCmd string
	}{
		{"zero-token-gate-witness", RoleVerifier, true, "bin/nectere-gate-witness"},
		{"throughput-pacer-daemon", RoleOperator, false, "bin/nectere-pacer"},
	} {
		desc, ok := reg.Get(tc.agent)
		wantTrue(t, ok, "missing signed extension descriptor %s", tc.agent)
		wantTrue(t, desc.CommandSpec != nil, "%s missing command_spec", tc.agent)
		wantEq(t, desc.CommandSpec.Command, tc.wantCmd, tc.agent, "command")
		wantEq(t, desc.CommandSpec.Binary, "", tc.agent, "binary")
		wantEq(t, len(desc.CommandSpec.Args), 0, tc.agent, "args len")
		wantEq(t, desc.CommandSpec.Protocol, "", tc.agent, "protocol")

		wantTrue(t, desc.ExtensionHelper && desc.ExtensionWitness == tc.witness, "%s extension binding", tc.agent)
	}
}

func TestExecutableLaunchSpec_LegacyStandalonePathCompatibility(t *testing.T) {
	legacyCases := []struct {
		agent     string
		role      string
		legacyCmd string
	}{
		{"binding-actuation-executor", RoleActuator, "bin/nectere-actuator"},
		{"comlink-event-sentinel", RoleOperator, "bin/nectere-event-sentinel"},
		{"comlink-mesh-broker", RoleBroker, "bin/nectere-mesh-broker"},
		{"crypto-proof-verifier", RoleVerifier, "bin/nectere-proof-verifier"},
		{"tree-budget-treasurer", RoleOperator, "bin/nectere-budget-treasurer"},
		{"liveness-detector", RoleHealer, "bin/nectere-liveness-detector"},
	}

	for _, tc := range legacyCases {
		mem := &MemberRecord{Name: "legacy", Agent: tc.agent, Role: tc.role, Transport: TransportExec}

		// Legacy command_spec.command form remains supported.
		descCmd := &AgentDescriptor{
			Name:        tc.agent,
			DefaultRole: tc.role,
			CommandSpec: &CommandSpec{Command: tc.legacyCmd},
		}
		got, err := executableLaunchSpec(mem, descCmd, "file:///tmp/legacy")
		noErr(t, err, "legacy command "+tc.agent)
		want := execruntime.LaunchSpec{Command: tc.legacyCmd, Dir: "/tmp/legacy"}
		if got != want {
			t.Fatalf("%s legacy command launch spec = %+v, want %+v", tc.agent, got, want)
		}

		// Legacy command_spec.binary form remains supported for standalone binaries.
		descBin := &AgentDescriptor{
			Name:        tc.agent,
			DefaultRole: tc.role,
			CommandSpec: &CommandSpec{Binary: tc.legacyCmd},
		}
		gotBin, err := executableLaunchSpec(mem, descBin, "")
		noErr(t, err, "legacy binary "+tc.agent)
		wantBin := execruntime.LaunchSpec{Command: tc.legacyCmd}
		if gotBin != wantBin {
			t.Fatalf("%s legacy binary launch spec = %+v, want %+v", tc.agent, gotBin, wantBin)
		}
	}
}

func TestExecutableLaunchSpec_CanonicalIdentityAndPackagedNameRestrictions(t *testing.T) {
	// 1. Every builtinExecutableRoles entry maps to a valid canonical BuiltinRole and matches its in-tree engine identity.
	engineByAgent := map[string]execagents.Engine{
		"binding-actuation-executor":  execagents.NewActuatorEngine(),
		"bft-authority-node":          execagents.NewBFTAuthorityEngine(),
		"tree-budget-treasurer":       execagents.NewBudgetTreasurerEngine(),
		"custody-gate":                execagents.NewCustodyGateEngine(),
		"comlink-event-sentinel":      execagents.NewEventSentinelEngine(),
		"liveness-detector":           execagents.NewLivenessDetectorEngine(),
		"comlink-mesh-broker":         execagents.NewMeshBrokerEngine(),
		"crypto-proof-verifier":       execagents.NewProofVerifierEngine(),
		"threshold-decrypt-custodian": execagents.NewThresholdCustodianEngine(),
		"brokered-verify-worker":      execagents.NewVerifyWorkerEngine(),
	}
	wantEq(t, len(builtinExecutableRoles), len(engineByAgent), "builtinExecutableRoles count")

	for agent, role := range builtinExecutableRoles {
		wantTrue(t, role.Valid(), "builtin role %q for %s must be valid", role, agent)
		eng, ok := engineByAgent[agent]
		wantTrue(t, ok, "missing engine mapping for %s", agent)
		wantEq(t, eng.Name(), agent, agent, "engine canonical Name()")

		// Binary alias (--role nectere-<role>) must be rejected in favor of canonical role name.
		mem := &MemberRecord{Name: "m", Agent: agent, Role: RoleOperator, Transport: TransportExec}
		aliasDesc := &AgentDescriptor{
			Name: agent,
			CommandSpec: &CommandSpec{
				Command:  execruntime.MulticallCommand,
				Args:     []string{"--role", "nectere-" + string(role)},
				Protocol: execruntime.ProtocolNDJSON,
			},
		}
		if _, err := executableLaunchSpec(mem, aliasDesc, ""); err == nil || !strings.Contains(err.Error(), "mismatched executable role") {
			t.Fatalf("%s binary alias role must fail: %v", agent, err)
		}

		// Cross-role substitution must be rejected.
		wrongRole := execruntime.RoleVerifyWorker
		if role == execruntime.RoleVerifyWorker {
			wrongRole = execruntime.RoleActuator
		}
		mismatchDesc := &AgentDescriptor{
			Name: agent,
			CommandSpec: &CommandSpec{
				Command:  execruntime.MulticallCommand,
				Args:     []string{"--role", string(wrongRole)},
				Protocol: execruntime.ProtocolNDJSON,
			},
		}
		if _, err := executableLaunchSpec(mem, mismatchDesc, ""); err == nil || !strings.Contains(err.Error(), "mismatched executable role") {
			t.Fatalf("%s mismatched role %q must fail: %v", agent, wrongRole, err)
		}

		// Descriptor name mismatch must be rejected even when command_spec matches mem.Agent.
		otherAgent := "brokered-verify-worker"
		if agent == otherAgent {
			otherAgent = "binding-actuation-executor"
		}
		wrongNameDesc := &AgentDescriptor{
			Name: otherAgent,
			CommandSpec: &CommandSpec{
				Command:  execruntime.MulticallCommand,
				Args:     []string{"--role", string(role)},
				Protocol: execruntime.ProtocolNDJSON,
			},
		}
		if _, err := executableLaunchSpec(mem, wrongNameDesc, ""); err == nil || !strings.Contains(err.Error(), "does not match agent") {
			t.Fatalf("%s descriptor name mismatch must fail: %v", agent, err)
		}
	}

	// 2. Packaged binary name and path restrictions must reject non-packaged, uncleaned, traversal, and whitespace-padded paths.
	actMem := &MemberRecord{Name: "act", Agent: "binding-actuation-executor", Role: RoleActuator, Transport: TransportExec}
	for _, tc := range []struct {
		name string
		spec *CommandSpec
	}{
		{"bare_multicall_name", &CommandSpec{Command: "nectere-exec", Args: []string{"--role", "actuator"}, Protocol: "ndjson"}},
		{"bare_legacy_name", &CommandSpec{Command: "nectere-actuator"}},
		{"absolute_multicall", &CommandSpec{Command: "/usr/local/bin/nectere-exec", Args: []string{"--role", "actuator"}, Protocol: "ndjson"}},
		{"absolute_legacy", &CommandSpec{Command: "/bin/nectere-actuator"}},
		{"parent_traversal", &CommandSpec{Command: "../bin/nectere-exec", Args: []string{"--role", "actuator"}, Protocol: "ndjson"}},
		{"embedded_traversal", &CommandSpec{Command: "bin/../bin/nectere-actuator"}},
		{"dot_segment", &CommandSpec{Command: "bin/./nectere-actuator"}},
		{"nested_subdir", &CommandSpec{Command: "bin/sub/nectere-actuator"}},
		{"sidecar_dir_binary", &CommandSpec{Command: "sidecars/dag_runner/nectere-exec", Args: []string{"--role", "actuator"}, Protocol: "ndjson"}},
		{"padded_command", &CommandSpec{Command: " bin/nectere-exec ", Args: []string{"--role", "actuator"}, Protocol: "ndjson"}},
		{"padded_legacy_binary", &CommandSpec{Binary: " bin/nectere-actuator "}},
		{"bare_bin_dir", &CommandSpec{Command: "bin"}},
		{"empty_command", &CommandSpec{}},
	} {
		t.Run("packaged_path_"+tc.name, func(t *testing.T) {
			desc := &AgentDescriptor{Name: "binding-actuation-executor", CommandSpec: tc.spec}
			if _, err := executableLaunchSpec(actMem, desc, ""); err == nil {
				t.Fatalf("case %s: expected packaged path restriction error for %+v", tc.name, tc.spec)
			}
		})
	}

	// 3. Packaged sidecars/dag_runner/executable-agents/<slug>/agent.json discovery & duplicate/invalid rejection.
	repo, err := filepath.Abs(filepath.Join("..", ".."))
	noErr(t, err, "abs repo root")
	actManifest, err := os.ReadFile(filepath.Join(repo, "agents", "binding-actuation-executor", "agent.json"))
	noErr(t, err, "read shipped binding-actuation-executor manifest")

	pluginRoot := t.TempDir()
	noErr(t, os.MkdirAll(filepath.Join(pluginRoot, "agents"), 0o755), "mkdir agents")
	writeTestFile(t, filepath.Join(pluginRoot, "sidecars", "dag_runner", "executable-agents", "binding-actuation-executor", "agent.json"), string(actManifest))

	packagedReg, err := LoadAgentRegistry(filepath.Join(pluginRoot, "agents"))
	noErr(t, err, "LoadAgentRegistry packaged")
	desc, ok := packagedReg.Get("binding-actuation-executor")
	wantTrue(t, ok, "packaged descriptor not discovered from sidecars/dag_runner/executable-agents")
	launch, err := executableLaunchSpec(actMem, &desc, "")
	noErr(t, err, "packaged executableLaunchSpec")
	wantEq(t, launch, execruntime.LaunchSpec{
		Command:  execruntime.MulticallCommand,
		Role:     execruntime.RoleActuator,
		Protocol: execruntime.ProtocolNDJSON,
	}, "packaged launch spec")

	// Duplicating the same executable descriptor in both agents/ and sidecars/dag_runner/executable-agents/ must fail.
	writeTestFile(t, filepath.Join(pluginRoot, "agents", "binding-actuation-executor", "agent.json"), string(actManifest))
	if _, err := LoadAgentRegistry(filepath.Join(pluginRoot, "agents")); err == nil || !strings.Contains(err.Error(), "duplicate executable descriptor") {
		t.Fatalf("expected duplicate packaged executable descriptor error, got %v", err)
	}

	// Non-executable descriptor under sidecars/dag_runner/executable-agents/ must be rejected.
	badRoot := t.TempDir()
	noErr(t, os.MkdirAll(filepath.Join(badRoot, "agents"), 0o755), "mkdir bad agents")
	writeTestFile(t, filepath.Join(badRoot, "sidecars", "dag_runner", "executable-agents", "non-exec", "agent.json"),
		`{"name":"non-exec","description":"Missing command_spec","main_agent":false,"subagent":true}`)
	if _, err := LoadAgentRegistry(filepath.Join(badRoot, "agents")); err == nil || !strings.Contains(err.Error(), "invalid or duplicate executable descriptor") {
		t.Fatalf("expected invalid packaged executable descriptor error, got %v", err)
	}
}

func TestHybridLivenessKickoffPrompt_MulticallAndFileLimitIntact(t *testing.T) {
	t.Setenv("NECTERE_FILE_LENGTH_ADVISORIES", "")

	healerPrompt := formatRoleKickoff("healer-1", RoleHealer, "Swarm", "sw-1", "Recover stalled tasks", "Shared workspace", "", 1, RoleCoordinator, "Diagnose stall")
	wantTrue(t, strings.Contains(healerPrompt, "`bin/nectere-exec --role liveness-detector`"),
		"RoleHealer kickoff must reference bin/nectere-exec --role liveness-detector: %q", healerPrompt)
	wantTrue(t, !strings.Contains(healerPrompt, "bin/nectere-liveness-detector"),
		"RoleHealer kickoff must migrate away from legacy bin/nectere-liveness-detector: %q", healerPrompt)
	for _, required := range []string{"nex_swarm_status", "nex_board_read", "swap_stalled_witness", "break_review_pin_livelock", "nex_wait"} {
		wantTrue(t, strings.Contains(healerPrompt, required), "RoleHealer kickoff missing %q", required)
	}

	rule := activeconv.FileLengthAdvice()
	wantTrue(t, rule != "", "expected non-empty FileLengthAdvice")
	wantTrue(t, !strings.Contains(healerPrompt, rule), "RoleHealer should not receive worker file-length advice")

	workerPrompt := formatRoleKickoff("worker-1", RoleWorker, "Swarm", "sw-1", "Edit files", "Shared workspace", "", 1, RoleCoordinator, "Implement fix")
	wantTrue(t, strings.Contains(workerPrompt, rule), "RoleWorker must retain file-length advice")

	t.Setenv("NECTERE_FILE_LENGTH_ADVISORIES", "0")
	disabledWorkerPrompt := formatRoleKickoff("worker-1", RoleWorker, "Swarm", "sw-1", "Edit files", "Shared workspace", "", 1, RoleCoordinator, "Implement fix")
	wantTrue(t, !strings.Contains(disabledWorkerPrompt, rule), "RoleWorker must still honor NECTERE_FILE_LENGTH_ADVISORIES=0")
}
