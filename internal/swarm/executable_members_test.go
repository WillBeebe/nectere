package swarm

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/execagents"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/execruntime"
)

func TestExecutableLaunchSpec_ShippedAndNegative(t *testing.T) {
	repo, err := filepath.Abs(filepath.Join("..", ".."))
	noErr(t, err, "abs repo root")
	reg, err := LoadAgentRegistry(filepath.Join(repo, "agents"))
	noErr(t, err, "LoadAgentRegistry")

	// Extension helpers require signed extension metadata and preserve digest pinning.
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
		wantTrue(t, ok, "missing extension agent %s", tc.agent)
		mem := &MemberRecord{Name: "ext", Agent: tc.agent, Role: tc.role, Transport: TransportExec}
		signed := desc.Clone()
		wantTrue(t, signed.ExtensionHelper && signed.ExtensionWitness == tc.witness && len(signed.ExtensionSHA256) == 64, "%s must be bound to the installed signed extension", tc.agent)
		desc.ExtensionHelper, desc.ExtensionWitness, desc.ExtensionSHA256 = false, false, ""
		if _, err := executableLaunchSpec(mem, &desc, ""); err == nil || !strings.Contains(err.Error(), "missing signed extension approval") {
			t.Fatalf("%s unsigned must fail: %v", tc.agent, err)
		}
		tampered := desc.Clone()
		tampered.CommandSpec = &CommandSpec{
			Command:  execruntime.MulticallCommand,
			Args:     []string{"--role", strings.TrimPrefix(tc.wantCmd, "bin/nectere-")},
			Protocol: execruntime.ProtocolNDJSON,
		}
		if _, err := executableLaunchSpec(mem, &tampered, ""); err == nil || !strings.Contains(err.Error(), "missing signed extension approval") {
			t.Fatalf("%s unsigned multicall must fail: %v", tc.agent, err)
		}

		got, err := executableLaunchSpec(mem, &signed, "")
		noErr(t, err, "signed extension "+tc.agent)
		want := execruntime.LaunchSpec{Command: tc.wantCmd, Digest: signed.ExtensionSHA256}
		if got != want {
			t.Fatalf("signed %s launch spec = %+v, want %+v", tc.agent, got, want)
		}

		wrongRoleMem := &MemberRecord{Name: "ext", Agent: tc.agent, Role: RoleWorker, Transport: TransportExec}
		if tc.witness {
			if _, err := executableLaunchSpec(wrongRoleMem, &signed, ""); err == nil || !strings.Contains(err.Error(), "extension role is not approved") {
				t.Fatalf("witness with worker role must fail: %v", err)
			}
		}
		noDigest := signed.Clone()
		noDigest.ExtensionSHA256 = ""
		if _, err := executableLaunchSpec(mem, &noDigest, ""); err == nil || !strings.Contains(err.Error(), "extension role is not approved") {
			t.Fatalf("%s without digest must fail: %v", tc.agent, err)
		}
		extMulticall := signed.Clone()
		extMulticall.CommandSpec = tampered.CommandSpec
		if _, err := executableLaunchSpec(mem, &extMulticall, ""); err == nil {
			t.Fatalf("signed extension %s using bin/nectere-exec must fail", tc.agent)
		}
	}

	verifyDesc, ok := reg.Get("brokered-verify-worker")
	wantTrue(t, ok, "missing brokered-verify-worker")
	verifyMem := &MemberRecord{Name: "verify", Agent: "brokered-verify-worker", Role: RoleWorker, Transport: TransportExec}

	for _, tc := range []struct {
		name    string
		mem     *MemberRecord
		mutate  func(*AgentDescriptor)
		wantSub string
	}{
		{
			name:    "unknown_agent_on_nectere_exec",
			mem:     &MemberRecord{Name: "u", Agent: "custom-exec-agent", Role: RoleWorker, Transport: TransportExec},
			mutate:  func(d *AgentDescriptor) { d.Name = "custom-exec-agent" },
			wantSub: "no supported builtin executable role",
		},
		{
			name:    "mismatched_role",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.CommandSpec.Args = []string{"--role", "bft-authority"} },
			wantSub: "mismatched executable role",
		},
		{
			name:    "binary_alias_instead_of_canonical_role",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.CommandSpec.Args = []string{"--role", "nectere-verify-worker"} },
			wantSub: "mismatched executable role",
		},
		{
			name:    "missing_args",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.CommandSpec.Args = nil },
			wantSub: "arguments",
		},
		{
			name:    "truncated_role_flag",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.CommandSpec.Args = []string{"--role"} },
			wantSub: "arguments",
		},
		{
			name:    "equals_role_flag",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.CommandSpec.Args = []string{"--role=verify-worker"} },
			wantSub: "arguments",
		},
		{
			name:    "single_dash_role_flag",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.CommandSpec.Args = []string{"-role", "verify-worker"} },
			wantSub: "arguments",
		},
		{
			name:    "positional_role_arg",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.CommandSpec.Args = []string{"verify-worker"} },
			wantSub: "arguments",
		},
		{
			name:    "extra_flag",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.CommandSpec.Args = []string{"--role", "verify-worker", "--oneshot"} },
			wantSub: "arguments",
		},
		{
			name:    "missing_protocol",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.CommandSpec.Protocol = "" },
			wantSub: "protocol",
		},
		{
			name:    "unsupported_protocol",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.CommandSpec.Protocol = "stdio" },
			wantSub: "protocol",
		},
		{
			name:    "wrong_case_protocol",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.CommandSpec.Protocol = "NDJSON" },
			wantSub: "protocol",
		},
		{
			name:    "env_override",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.CommandSpec.Env = map[string]string{"EXTRA": "1"} },
			wantSub: "unsupported executable command configuration",
		},
		{
			name:    "workdir_override",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.CommandSpec.WorkDir = "/tmp" },
			wantSub: "unsupported executable command configuration",
		},
		{
			name:    "timeout_override",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.CommandSpec.TimeoutSeconds = 30 },
			wantSub: "unsupported executable command configuration",
		},
		{
			name: "binary_field_on_multicall",
			mem:  verifyMem,
			mutate: func(d *AgentDescriptor) {
				d.CommandSpec.Command = ""
				d.CommandSpec.Binary = execruntime.MulticallCommand
			},
			wantSub: "unsupported executable command configuration",
		},
		{
			name: "command_and_binary_both_set",
			mem:  verifyMem,
			mutate: func(d *AgentDescriptor) {
				d.CommandSpec.Binary = "bin/nectere-actuator"
			},
			wantSub: "unsupported executable command configuration",
		},
		{
			name: "standalone_with_args",
			mem:  &MemberRecord{Name: "act", Agent: "binding-actuation-executor", Role: RoleActuator, Transport: TransportExec},
			mutate: func(d *AgentDescriptor) {
				d.Name = "binding-actuation-executor"
				d.CommandSpec = &CommandSpec{Command: "bin/nectere-actuator", Args: []string{"--oneshot"}}
			},
			wantSub: "unsupported executable command configuration",
		},
		{
			name: "standalone_with_protocol",
			mem:  &MemberRecord{Name: "act", Agent: "binding-actuation-executor", Role: RoleActuator, Transport: TransportExec},
			mutate: func(d *AgentDescriptor) {
				d.Name = "binding-actuation-executor"
				d.CommandSpec = &CommandSpec{Command: "bin/nectere-actuator", Protocol: "ndjson"}
			},
			wantSub: "unsupported executable command configuration",
		},
		{
			name:    "descriptor_name_mismatch",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.Name = "bft-authority-node" },
			wantSub: "does not match agent",
		},
		{
			name:    "nil_command_spec",
			mem:     verifyMem,
			mutate:  func(d *AgentDescriptor) { d.CommandSpec = nil },
			wantSub: "no executable command configured",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := verifyDesc.Clone()
			tc.mutate(&d)
			_, err := executableLaunchSpec(tc.mem, &d, "")
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("case %s: got err=%v, want substring %q", tc.name, err, tc.wantSub)
			}
		})
	}
}

func waitForProcessReap(t *testing.T, pool *execruntime.Pool, key string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if pool.Get(key) == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("executable process %q did not exit and reap", key)
}

func TestManagedBrokeredVerifyWorker_RealProcessHandshakeMissingAndRestart(t *testing.T) {
	repo, err := filepath.Abs(filepath.Join("..", ".."))
	noErr(t, err, "abs repo root")

	pluginRoot := t.TempDir()
	execBin := filepath.Join(pluginRoot, "bin", "nectere-exec")
	noErr(t, os.MkdirAll(filepath.Dir(execBin), 0755), "mkdir bin")
	buildCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	buildCmd := exec.CommandContext(buildCtx, "go", "build", "-o", execBin, "./cmd/nectere-exec")
	buildCmd.Dir = repo
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build nectere-exec: %v\n%s", err, out)
	}

	shippedManifest, err := os.ReadFile(filepath.Join(repo, "agents", "brokered-verify-worker", "agent.json"))
	noErr(t, err, "read shipped brokered-verify-worker agent.json")
	stagedManifest := filepath.Join(pluginRoot, "sidecars", "dag_runner", "executable-agents", "brokered-verify-worker", "agent.json")
	noErr(t, os.MkdirAll(filepath.Dir(stagedManifest), 0755), "mkdir executable-agents")
	noErr(t, os.WriteFile(stagedManifest, shippedManifest, 0644), "write staged agent.json")

	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	iss, err := execauth.NewIssuer(strings.Repeat("v", execauth.MinKeyBytes))
	noErr(t, err, "NewIssuer")
	h.mgr.SetExecAuthIssuer(iss)
	noErr(t, h.mgr.SetSidecarURL("http://127.0.0.1:18080"), "SetSidecarURL")
	noErr(t, h.mgr.LoadAgentRegistry(pluginRoot), "LoadAgentRegistry")
	noErr(t, h.mgr.EnableExecutableRuntime(pluginRoot), "EnableExecutableRuntime")

	f := h.initSwarm("coord-verify-worker", "Brokered verify worker", "Launch and recover shipped verify-worker")

	// First launch path: real bin/nectere-exec --role verify-worker handshake + init.
	mem, err := h.mgr.SpawnMember(context.Background(), SpawnMemberRequest{
		SwarmID:      f.id,
		CallerConvID: "coord-verify-worker",
		Name:         "verify",
		Role:         RoleWorker,
		Agent:        "brokered-verify-worker",
		Brief:        "Run allowlisted verification commands",
		StartParked:  true,
	})
	noErr(t, err, "SpawnMember brokered-verify-worker")
	wantEq(t, mem.Transport, TransportExec, "transport")
	wantEq(t, mem.Agent, "brokered-verify-worker", "agent")
	wantEq(t, mem.Role, RoleWorker, "role")
	// A fresh enrollment starts at generation zero. A real issued credential
	// distinguishes that from the zero value of an uninitialized record.
	initialEnv, ok := h.mgr.ExecAuthEnvelope(f.id, mem.Name)
	wantTrue(t, ok, "initial exec auth envelope")
	initialClaims, err := iss.Verify(initialEnv.ExecToken)
	noErr(t, err, "verify initial token")
	wantEq(t, initialClaims.Generation, uint64(0), "initial token generation")
	wantEq(t, mem.ExecTokenGeneration, initialClaims.Generation, "enrolled token generation")
	wantEq(t, mem.ExecTokenID, initialClaims.TokenID, "enrolled token ID")
	wantEq(t, mem.PublicID, initialClaims.PublicID, "initial enrollment identity")

	pool := h.mgr.execProcesses.Load()
	key := execEnrollment(f.id, mem)
	proc := pool.Get(key)
	wantTrue(t, proc != nil, "expected live verify-worker process after spawn")

	pong, err := proc.Exchange(context.Background(), execagents.IncomingMessage{Type: "ping"}, "pong")
	noErr(t, err, "ping live verify-worker")
	wantTrue(t, pong.OK && pong.Agent == "brokered-verify-worker" && pong.ProtocolVersion == execagents.ProtocolVersion && len(pong.Capabilities) > 0,
		"unexpected verify-worker pong: %+v", pong)

	shutAck, err := proc.Exchange(context.Background(), execagents.IncomingMessage{Type: "shutdown"}, "shutdown_ack")
	noErr(t, err, "shutdown verify-worker")
	wantTrue(t, shutAck.OK && shutAck.Agent == "brokered-verify-worker", "unexpected shutdown_ack: %+v", shutAck)
	waitForProcessReap(t, pool, key)

	// Missing executable must fail both recovery and fresh spawn without enrolling.
	noErr(t, os.Rename(execBin, execBin+".disabled"), "disable nectere-exec")
	if _, err := h.mgr.executableForMember(context.Background(), f.id, mem); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected missing executable error on recovery, got %v", err)
	}
	wantTrue(t, pool.Get(key) == nil, "missing binary left process entry")

	if _, err := h.mgr.SpawnMember(context.Background(), SpawnMemberRequest{
		SwarmID:      f.id,
		CallerConvID: "coord-verify-worker",
		Name:         "verify-missing",
		Role:         RoleWorker,
		Agent:        "brokered-verify-worker",
		Brief:        "Must fail when binary is missing",
		StartParked:  true,
	}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected missing executable error on first launch, got %v", err)
	}
	live := f.live()
	live.mu.RLock()
	missingRec := live.aggregate.Member("verify-missing")
	live.mu.RUnlock()
	wantTrue(t, missingRec == nil, "failed spawn enrolled member")

	// Restoring bin/nectere-exec enables clean recovery with token rotation and handshake.
	noErr(t, os.Rename(execBin+".disabled", execBin), "restore nectere-exec")
	restarted, err := h.mgr.executableForMember(context.Background(), f.id, mem)
	noErr(t, err, "recover brokered-verify-worker")
	wantTrue(t, restarted != nil && restarted != proc, "expected fresh restarted process")

	envAfter, ok := h.mgr.ExecAuthEnvelope(f.id, mem.Name)
	wantTrue(t, ok, "rotated exec auth envelope")
	claims, err := iss.Verify(envAfter.ExecToken)
	noErr(t, err, "verify rotated token")
	wantEq(t, claims.Generation, initialClaims.Generation+1, "rotated token generation on restart")
	wantEq(t, claims.PublicID, mem.PublicID, "rotated token bound to same enrollment")
	wantTrue(t, claims.TokenID != initialClaims.TokenID, "restart reused original token ID")
	if _, err := iss.Verify(initialEnv.ExecToken); !errors.Is(err, execauth.ErrTokenRevoked) {
		t.Fatalf("original token still valid after restart: %v", err)
	}

	pong2, err := restarted.Exchange(context.Background(), execagents.IncomingMessage{Type: "ping"}, "pong")
	noErr(t, err, "ping restarted verify-worker")
	wantTrue(t, pong2.OK && pong2.Agent == "brokered-verify-worker" && pong2.ProtocolVersion == execagents.ProtocolVersion,
		"unexpected restarted pong: %+v", pong2)

	// A stale observation can have the same pool key as the live enrollment.
	stale := cloneMember(mem)
	stale.PublicID = "replaced-public-id"
	if got, err := h.mgr.executableForMember(context.Background(), f.id, stale); got != nil || err == nil || !strings.Contains(err.Error(), "enrollment changed") {
		t.Fatalf("cached process returned for stale enrollment: process=%v err=%v", got != nil, err)
	}
	cached, err := h.mgr.executableForMember(context.Background(), f.id, mem)
	noErr(t, err, "retrieve current cached enrollment")
	wantTrue(t, cached == restarted, "stale observation disturbed the live process")
	currentEnv, ok := h.mgr.ExecAuthEnvelope(f.id, mem.Name)
	wantTrue(t, ok && currentEnv.ExecToken == envAfter.ExecToken, "cache lookup rotated credentials")
	restarted.Stop()
	if _, err := h.mgr.executableForMember(context.Background(), f.id, stale); err == nil || !strings.Contains(err.Error(), "enrollment changed") {
		t.Fatalf("expected stale enrollment rejection, got %v", err)
	}
	wantTrue(t, pool.Get(execEnrollment(f.id, stale)) == nil, "stale enrollment started a process")
}

func TestManagedExecutable_HandshakeAndMinimalEnvOnLaunchAndRecovery(t *testing.T) {
	t.Setenv("CHECK_NO_INHERIT", "must-not-leak")
	repo, err := filepath.Abs(filepath.Join("..", ".."))
	noErr(t, err, "abs repo root")
	shippedManifest, err := os.ReadFile(filepath.Join(repo, "agents", "brokered-verify-worker", "agent.json"))
	noErr(t, err, "read shipped manifest")

	setup := func(t *testing.T, script string) (*testHarness, *swarmFixture, string) {
		t.Helper()
		pluginRoot := t.TempDir()
		execBin := filepath.Join(pluginRoot, "bin", "nectere-exec")
		noErr(t, os.MkdirAll(filepath.Dir(execBin), 0755), "mkdir bin")
		noErr(t, os.WriteFile(execBin, []byte(script), 0755), "write stub nectere-exec")
		staged := filepath.Join(pluginRoot, "sidecars", "dag_runner", "executable-agents", "brokered-verify-worker", "agent.json")
		noErr(t, os.MkdirAll(filepath.Dir(staged), 0755), "mkdir executable-agents")
		noErr(t, os.WriteFile(staged, shippedManifest, 0644), "write manifest")

		h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		iss, err := execauth.NewIssuer(strings.Repeat("h", execauth.MinKeyBytes))
		noErr(t, err, "NewIssuer")
		h.mgr.SetExecAuthIssuer(iss)
		noErr(t, h.mgr.SetSidecarURL("http://127.0.0.1:18080"), "SetSidecarURL")
		noErr(t, h.mgr.LoadAgentRegistry(pluginRoot), "LoadAgentRegistry")
		noErr(t, h.mgr.EnableExecutableRuntime(pluginRoot), "EnableExecutableRuntime")
		f := h.initSwarm("coord-handshake", "Handshake test", "Check handshake and env")
		return h, f, execBin
	}

	makeStub := func(pongAgent string, pongProto int, initAgent string, initProto int) string {
		return `#!/bin/sh
if [ "$#" -ne 2 ] || [ "$1" != "--role" ] || [ "$2" != "verify-worker" ]; then
  exit 11
fi
if [ -n "${CHECK_NO_INHERIT:-}" ] || [ "$PATH" != "/usr/bin:/bin" ] || [ "$LANG" != "C" ]; then
  exit 12
fi
while IFS= read -r frame; do
  id=$(printf '%s\n' "$frame" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')
  case "$frame" in
    *"\"type\":\"ping\""*)
      printf '{"id":"%s","type":"pong","ok":true,"agent":"` + pongAgent + `","protocol_version":` + strconv.Itoa(pongProto) + `,"zero_llm_tokens":true}\n' "$id"
      ;;
    *"\"type\":\"init\""*)
      printf '{"id":"%s","type":"init_ack","ok":true,"agent":"` + initAgent + `","protocol_version":` + strconv.Itoa(initProto) + `,"zero_llm_tokens":true}\n' "$id"
      ;;
    *)
      printf '{"id":"%s","type":"error","ok":false,"error":"unexpected"}\n' "$id"
      ;;
  esac
done
`
	}

	t.Run("mismatched_pong_agent_rejected", func(t *testing.T) {
		h, f, _ := setup(t, makeStub("bft-authority-node", execagents.ProtocolVersion, "brokered-verify-worker", execagents.ProtocolVersion))
		_, err := h.mgr.SpawnMember(context.Background(), SpawnMemberRequest{
			SwarmID: f.id, CallerConvID: "coord-handshake", Name: "bad-agent",
			Role: RoleWorker, Agent: "brokered-verify-worker", Brief: "Verify", StartParked: true,
		})
		if err == nil || !strings.Contains(err.Error(), "invalid executable handshake") {
			t.Fatalf("expected invalid handshake error, got %v", err)
		}
		live := f.live()
		live.mu.RLock()
		rec := live.aggregate.Member("bad-agent")
		live.mu.RUnlock()
		wantTrue(t, rec == nil, "mismatched handshake must not enroll member")
	})

	t.Run("mismatched_pong_protocol_rejected", func(t *testing.T) {
		h, f, _ := setup(t, makeStub("brokered-verify-worker", 99, "brokered-verify-worker", execagents.ProtocolVersion))
		_, err := h.mgr.SpawnMember(context.Background(), SpawnMemberRequest{
			SwarmID: f.id, CallerConvID: "coord-handshake", Name: "bad-proto",
			Role: RoleWorker, Agent: "brokered-verify-worker", Brief: "Verify", StartParked: true,
		})
		if err == nil || !strings.Contains(err.Error(), "invalid executable handshake") {
			t.Fatalf("expected invalid protocol handshake error, got %v", err)
		}
	})

	for _, tc := range []struct {
		name, agent string
		version     int
	}{
		{"wrong_agent", "bft-authority-node", execagents.ProtocolVersion},
		{"wrong_version", "brokered-verify-worker", execagents.ProtocolVersion + 1},
	} {
		t.Run("initial_init_ack_"+tc.name, func(t *testing.T) {
			h, f, _ := setup(t, makeStub("brokered-verify-worker", execagents.ProtocolVersion, tc.agent, tc.version))
			mem, err := h.mgr.SpawnMember(context.Background(), SpawnMemberRequest{
				SwarmID: f.id, CallerConvID: "coord-handshake", Name: "bad-init",
				Role: RoleWorker, Agent: "brokered-verify-worker", Brief: "Verify", StartParked: true,
			})
			if mem != nil || err == nil || !strings.Contains(err.Error(), "invalid executable init handshake") {
				t.Fatalf("expected invalid init handshake on first launch, got %v", err)
			}
			live := f.live()
			live.mu.RLock()
			rec := live.aggregate.Member("bad-init")
			live.mu.RUnlock()
			if rec != nil {
				wantEq(t, rec.State, MemberStateKilled, "failed initialization left an active member")
				wantTrue(t, h.mgr.execProcesses.Load().Get(execEnrollment(f.id, rec)) == nil, "rejected process still cached")
			}
		})
	}

	t.Run("recovery_rejects_mismatched_init_ack_and_checks_env", func(t *testing.T) {
		h, f, execBin := setup(t, makeStub("brokered-verify-worker", execagents.ProtocolVersion, "brokered-verify-worker", execagents.ProtocolVersion))
		mem, err := h.mgr.SpawnMember(context.Background(), SpawnMemberRequest{
			SwarmID: f.id, CallerConvID: "coord-handshake", Name: "verify",
			Role: RoleWorker, Agent: "brokered-verify-worker", Brief: "Verify", StartParked: true,
		})
		noErr(t, err, "initial spawn")
		pool := h.mgr.execProcesses.Load()
		key := execEnrollment(f.id, mem)
		pool.Stop(key)

		// Swap stub to return wrong agent on init_ack during recovery.
		noErr(t, os.WriteFile(execBin, []byte(makeStub("brokered-verify-worker", execagents.ProtocolVersion, "bft-authority-node", execagents.ProtocolVersion)), 0755), "rewrite stub")
		if _, err := h.mgr.executableForMember(context.Background(), f.id, mem); err == nil || !strings.Contains(err.Error(), "invalid executable init handshake") {
			t.Fatalf("expected invalid init handshake on recovery, got %v", err)
		}
		wantTrue(t, pool.Get(key) == nil, "rejected recovery process must be stopped")
	})
}
