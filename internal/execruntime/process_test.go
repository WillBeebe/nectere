package execruntime

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/execagents"
)

func TestProcessAcknowledgementAndEnrollmentLifetime(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "bin"), 0755); err != nil {
		t.Fatal(err)
	}
	// The last frame is consumed before the process loses its reply.
	script := "#!/bin/sh\nread -r frame || exit 1\nprintf '%s\\n' '{\"type\":\"init_ack\",\"id\":\"init\",\"ok\":true}'\nread -r frame || exit 1\nexit 0\n"
	if err := os.WriteFile(filepath.Join(root, "bin", "member"), []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	pool, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	start := func(key string) *Process {
		t.Helper()
		proc, err := pool.Start(key, "bin/member", "")
		if err != nil {
			t.Fatal(err)
		}
		return proc
	}
	first := start("swarm\x00old")
	successor := start("swarm\x00new")
	if _, err := pool.Start("swarm\x00old", "bin/member", ""); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatal("expected existing enrollment", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := first.Exchange(ctx, execagents.IncomingMessage{ID: "early", Type: "wake"}, "turn_result"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("turn was sent before init", err)
	}
	if _, err := first.Exchange(context.Background(), execagents.IncomingMessage{ID: "init", Type: "init"}, "init_ack"); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Exchange(context.Background(), execagents.IncomingMessage{ID: "report-1", Type: "wake"}, "turn_result"); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatal("lost acknowledgement must be unknown", err)
	}
	pool.Stop("swarm\x00old")
	if pool.Get("swarm\x00new") != successor {
		t.Fatal("old stop affected a successor")
	}
	pool.StopSwarm("swarm")
	if pool.Get("swarm\x00new") != nil {
		t.Fatal("swarm stop returned before reap")
	}
}

func TestLaunchSpecValidation(t *testing.T) {
	allBuiltinRoles := []BuiltinRole{
		RoleActuator,
		RoleBFTAuthority,
		RoleBudgetTreasurer,
		RoleCustodyGate,
		RoleEventSentinel,
		RoleLivenessDetector,
		RoleMeshBroker,
		RoleProofVerifier,
		RoleThresholdCustodian,
		RoleVerifyWorker,
	}
	for _, role := range allBuiltinRoles {
		spec := LaunchSpec{
			Command:  MulticallCommand,
			Role:     role,
			Protocol: ProtocolNDJSON,
		}
		argv, err := spec.argv()
		if err != nil {
			t.Fatalf("expected valid builtin role %q, got %v", role, err)
		}
		want := []string{"--role", string(role)}
		if !slices.Equal(argv, want) {
			t.Fatalf("role %q argv = %v, want %v", role, argv, want)
		}
	}

	if argv, err := (LaunchSpec{Command: "bin/nectere-actuator"}).argv(); err != nil || len(argv) != 0 {
		t.Fatalf("expected legacy standalone binary to validate with no args: argv=%v err=%v", argv, err)
	}
	if argv, err := (LaunchSpec{Command: "bin/nectere-gate-witness", Digest: strings.Repeat("a", 64)}).argv(); err != nil || len(argv) != 0 {
		t.Fatalf("expected signed extension binary to validate with no args: argv=%v err=%v", argv, err)
	}

	for _, tc := range []struct {
		name string
		spec LaunchSpec
	}{
		{"unsupported_role", LaunchSpec{Command: MulticallCommand, Role: "unknown-role", Protocol: ProtocolNDJSON}},
		{"binary_alias_role", LaunchSpec{Command: MulticallCommand, Role: "nectere-verify-worker", Protocol: ProtocolNDJSON}},
		{"extra_flag_in_role", LaunchSpec{Command: MulticallCommand, Role: "verify-worker --oneshot", Protocol: ProtocolNDJSON}},
		{"extension_gate_witness_role", LaunchSpec{Command: MulticallCommand, Role: "gate-witness", Protocol: ProtocolNDJSON}},
		{"extension_pacer_role", LaunchSpec{Command: MulticallCommand, Role: "pacer", Protocol: ProtocolNDJSON}},
		{"multicall_missing_role", LaunchSpec{Command: MulticallCommand, Protocol: ProtocolNDJSON}},
		{"multicall_bare", LaunchSpec{Command: MulticallCommand}},
		{"role_with_standalone_binary", LaunchSpec{Command: "bin/nectere-verify-worker", Role: RoleVerifyWorker, Protocol: ProtocolNDJSON}},
		{"multicall_missing_protocol", LaunchSpec{Command: MulticallCommand, Role: RoleVerifyWorker}},
		{"multicall_unsupported_protocol", LaunchSpec{Command: MulticallCommand, Role: RoleVerifyWorker, Protocol: "stdio"}},
		{"multicall_wrong_case_protocol", LaunchSpec{Command: MulticallCommand, Role: RoleVerifyWorker, Protocol: "NDJSON"}},
		{"standalone_protocol_override", LaunchSpec{Command: "bin/nectere-actuator", Protocol: ProtocolNDJSON}},
		{"multicall_with_extension_digest", LaunchSpec{Command: MulticallCommand, Role: RoleVerifyWorker, Protocol: ProtocolNDJSON, Digest: strings.Repeat("a", 64)}},
		{"path_traversal", LaunchSpec{Command: "../bin/nectere-exec", Role: RoleVerifyWorker, Protocol: ProtocolNDJSON}},
		{"unclean_bin_path", LaunchSpec{Command: "bin/./nectere-exec", Role: RoleVerifyWorker, Protocol: ProtocolNDJSON}},
		{"nested_bin_path", LaunchSpec{Command: "bin/sub/nectere-exec", Role: RoleVerifyWorker, Protocol: ProtocolNDJSON}},
		{"absolute_path", LaunchSpec{Command: "/bin/sh"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.spec.Validate(); err == nil {
				t.Fatalf("expected LaunchSpec %+v to fail validation", tc.spec)
			}
		})
	}
}

func TestStartSpecMulticallArgvMinimalEnvMissingAndRestart(t *testing.T) {
	t.Setenv("CHECK_NO_INHERIT", "sensitive")
	root := t.TempDir()
	binDir := filepath.Join(root, "bin")
	if err := os.Mkdir(binDir, 0755); err != nil {
		t.Fatal(err)
	}
	script := `#!/bin/sh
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
      printf '{"id":"%s","type":"pong","ok":true,"agent":"brokered-verify-worker","protocol_version":1,"zero_llm_tokens":true}\n' "$id"
      ;;
    *"\"type\":\"init\""*)
      printf '{"id":"%s","type":"init_ack","ok":true,"agent":"brokered-verify-worker","protocol_version":1,"zero_llm_tokens":true}\n' "$id"
      ;;
    *"\"type\":\"shutdown\""*)
      printf '{"id":"%s","type":"shutdown_ack","ok":true,"agent":"brokered-verify-worker","zero_llm_tokens":true}\n' "$id"
      exit 0
      ;;
    *)
      printf '{"id":"%s","type":"error","ok":false,"error":"unexpected"}\n' "$id"
      ;;
  esac
done
`
	execPath := filepath.Join(binDir, "nectere-exec")
	if err := os.WriteFile(execPath, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	pool, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	spec := LaunchSpec{
		Command:  MulticallCommand,
		Role:     RoleVerifyWorker,
		Protocol: ProtocolNDJSON,
	}
	proc, err := pool.StartSpec("swarm\x00verify\x00t1", spec)
	if err != nil {
		t.Fatalf("StartSpec multicall: %v", err)
	}
	ack, err := proc.Exchange(context.Background(), execagents.IncomingMessage{Type: "ping"}, "pong")
	if err != nil || ack.Agent != "brokered-verify-worker" || ack.ProtocolVersion != execagents.ProtocolVersion {
		t.Fatalf("unexpected ping reply: ack=%+v err=%v", ack, err)
	}
	if _, err := proc.Exchange(context.Background(), execagents.IncomingMessage{Type: "init"}, "init_ack"); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	if _, err := proc.Exchange(context.Background(), execagents.IncomingMessage{Type: "shutdown"}, "shutdown_ack"); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}
	select {
	case <-proc.done:
	case <-time.After(5 * time.Second):
		t.Fatal("process did not exit after shutdown")
	}
	if pool.Get("swarm\x00verify\x00t1") != nil {
		t.Fatal("exited process remained in pool")
	}

	// Missing binary must fail cleanly without poisoning later recovery.
	if err := os.Rename(execPath, execPath+".disabled"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.StartSpec("swarm\x00verify\x00t1", spec); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected missing executable error, got %v", err)
	}

	// Restoring the binary allows a clean restart for the same enrollment key.
	if err := os.Rename(execPath+".disabled", execPath); err != nil {
		t.Fatal(err)
	}
	restarted, err := pool.StartSpec("swarm\x00verify\x00t1", spec)
	if err != nil {
		t.Fatalf("restart StartSpec failed: %v", err)
	}
	defer restarted.Stop()
	if _, err := restarted.Exchange(context.Background(), execagents.IncomingMessage{Type: "ping"}, "pong"); err != nil {
		t.Fatalf("restarted ping failed: %v", err)
	}

	// Symlink escaping plugin bin must be rejected.
	outside := filepath.Join(t.TempDir(), "escape")
	if err := os.WriteFile(outside, []byte("#!/bin/sh\nexit 0\n"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(binDir, "escape")); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Start("swarm\x00escape", "bin/escape", ""); err == nil || !strings.Contains(err.Error(), "outside plugin bin") {
		t.Fatalf("expected outside-bin rejection, got %v", err)
	}
}

func TestStartVerifiedPreservesExtensionDigestCheck(t *testing.T) {
	root := t.TempDir()
	binDir := filepath.Join(root, "bin")
	if err := os.Mkdir(binDir, 0755); err != nil {
		t.Fatal(err)
	}
	script := []byte("#!/bin/sh\nread -r frame || exit 1\nprintf '%s\\n' '{\"id\":\"ping-1\",\"type\":\"pong\",\"ok\":true}'\nread -r frame || exit 1\n")
	helperPath := filepath.Join(binDir, "nectere-gate-witness")
	if err := os.WriteFile(helperPath, script, 0755); err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(script))
	pool, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	if _, err := pool.StartVerified("swarm\x00bad-digest", "bin/nectere-gate-witness", "", strings.Repeat("0", 64)); err == nil || !strings.Contains(err.Error(), "digest") {
		t.Fatalf("expected digest mismatch, got %v", err)
	}
	linkPath := filepath.Join(binDir, "nectere-link")
	if err := os.Symlink(helperPath, linkPath); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.StartVerified("swarm\x00link", "bin/nectere-link", "", digest); err == nil || !strings.Contains(err.Error(), "regular file") {
		t.Fatalf("expected regular file rejection for symlinked extension, got %v", err)
	}
	proc, err := pool.StartVerified("swarm\x00ok", "bin/nectere-gate-witness", "", digest)
	if err != nil {
		t.Fatalf("StartVerified with matching digest failed: %v", err)
	}
	defer proc.Stop()
	if _, err := proc.Exchange(context.Background(), execagents.IncomingMessage{ID: "ping-1", Type: "ping"}, "pong"); err != nil {
		t.Fatalf("verified extension ping failed: %v", err)
	}
}
