package bootstrap

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/admission"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/brokeradapter"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

func TestLinuxParentLimitsDetection_UsesMemTotalAndCgroupV2Quotas(t *testing.T) {
	tmp := t.TempDir()
	meminfo := filepath.Join(tmp, "meminfo")
	// Deliberately put low MemAvailable (512 MiB) vs high MemTotal (16384 MiB)
	// to prove we NEVER derive envelope from a single free-memory sample.
	if err := os.WriteFile(meminfo, []byte("MemTotal:       16777216 kB\nMemFree:          102400 kB\nMemAvailable:     524288 kB\n"), 0o600); err != nil {
		t.Fatalf("write meminfo: %v", err)
	}
	cgRoot := filepath.Join(tmp, "cgroup")
	leaf := filepath.Join(cgRoot, "user.slice", "app")
	if err := os.MkdirAll(leaf, 0o700); err != nil {
		t.Fatalf("mkdir cgroup: %v", err)
	}
	// Parent limits: 2000m CPU (200000/100000) and 4096 MiB memory.
	if err := os.WriteFile(filepath.Join(leaf, "cpu.max"), []byte("200000 100000\n"), 0o600); err != nil {
		t.Fatalf("write cpu.max: %v", err)
	}
	if err := os.WriteFile(filepath.Join(leaf, "memory.max"), []byte("4294967296\n"), 0o600); err != nil {
		t.Fatalf("write memory.max: %v", err)
	}
	selfCG := filepath.Join(tmp, "self_cgroup")
	if err := os.WriteFile(selfCG, []byte("0::/user.slice/app\n"), 0o600); err != nil {
		t.Fatalf("write self_cgroup: %v", err)
	}

	got, err := detectParentLimitsFromPaths(context.Background(), meminfo, selfCG, cgRoot)
	if err != nil {
		t.Fatalf("detectParentLimitsFromPaths: %v", err)
	}
	wantCPU := min(int64(runtime.NumCPU())*1000, 2000)
	if got.CPUMilli != wantCPU {
		t.Fatalf("CPUMilli=%d, want %d", got.CPUMilli, wantCPU)
	}
	if got.MemoryMiB != 4096 {
		t.Fatalf("MemoryMiB=%d, want 4096 (must intersect MemTotal with memory.max, ignoring MemAvailable)", got.MemoryMiB)
	}
	if len(got.Accelerators) != 0 {
		t.Fatalf("expected 0 accelerators, got %+v", got.Accelerators)
	}
}

func TestLinuxSystemdBackend_StrictCutoverRollbackAndFailClosedUnprovenCleanup(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	wsDir := t.TempDir()
	clk := testClock(t)

	// Fake isolated cgroup v2 directory (never touches live host /sys/fs/cgroup).
	fakeCG := t.TempDir()
	userSubtree := filepath.Join(fakeCG, "user.slice", "user-1000.slice")
	if err := os.MkdirAll(userSubtree, 0o700); err != nil {
		t.Fatalf("mkdir fake cgroup: %v", err)
	}
	if err := os.WriteFile(filepath.Join(userSubtree, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o600); err != nil {
		t.Fatalf("write cgroup.controllers: %v", err)
	}
	if err := os.WriteFile(filepath.Join(userSubtree, "cgroup.subtree_control"), []byte("cpu memory pids\n"), 0o600); err != nil {
		t.Fatalf("write cgroup.subtree_control: %v", err)
	}

	var (
		mu              sync.Mutex
		runWithGrantCnt int
		lastGrant       leaseworker.RuntimeGrant
		escapedUnit     string
	)
	linuxOps := &supervisor.LinuxSystemdOps{
		HostOS:         "linux",
		CgroupRoot:     fakeCG,
		GetEUID:        func() int { return 1000 },
		VerifyBinaries: func() error { return nil },
		VerifyCgroupV2: func() error { return nil },
		UserCgroupSubtree: func(context.Context) (string, error) {
			return userSubtree, nil
		},
		Probe: func(context.Context, leaseworker.Spec) error { return nil },
		RunWithGrant: func(_ context.Context, spec leaseworker.Spec, _ string, _ time.Time, grant leaseworker.RuntimeGrant) (string, error) {
			mu.Lock()
			runWithGrantCnt++
			lastGrant = grant
			mu.Unlock()
			if len(spec.Accelerators) != 0 || len(grant.VisibleDevices) != 0 {
				return "", errors.New("unexpected accelerator in CPU-only grant")
			}
			return "linux-strict-ok\n", nil
		},
		StopUnit: func(context.Context, string) error { return nil },
		ShowUnit: func(_ context.Context, unit string) (string, error) {
			mu.Lock()
			esc := escapedUnit
			mu.Unlock()
			if esc != "" && unit == esc {
				return "LoadState=loaded\nActiveState=active\nSubState=running\nMainPID=4242\n", nil
			}
			return "LoadState=not-found\nActiveState=inactive\nSubState=dead\nMainPID=0\n", nil
		},
		ListUnits: func(context.Context) ([]string, error) {
			mu.Lock()
			esc := escapedUnit
			mu.Unlock()
			if esc != "" {
				return []string{esc}, nil
			}
			return nil, nil
		},
	}

	// 1. Cutover preflight failure aborts BEFORE opening Commons or TurnLoop.
	sm := testSwarmManager(t, dataDir)
	badGate := &fakeLegacyGate{drainErr: errors.New("legacy scope busy")}
	_, _, err := Start(ctx, sm, Config{
		Enabled:                 true,
		DataDir:                 dataDir,
		PoolID:                  "pool-linux-strict",
		PoolIncarnation:         "inc-linux-1",
		RunnerID:                "runner-linux-1",
		OperatorPrincipal:       "local:tester",
		OperatorCaps:            contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
		ParentLimits:            contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
		EnforcementMode:         contract.EnforcementCgroupV2SystemdBwrap,
		HostOS:                  "linux",
		PermittedWorkspaceRoots: []string{wsDir},
		Clock:                   clk,
		LinuxOps:                linuxOps,
		LegacyGate:              badGate,
	})
	if !errors.Is(err, admission.ErrCutoverPreflightFailed) {
		t.Fatalf("failed preflight: got %v, want ErrCutoverPreflightFailed", err)
	}
	if sm.TurnLoop() != nil {
		t.Fatalf("failed cutover preflight must leave TurnLoop disabled")
	}

	// 2. Clean strict Linux cutover succeeds.
	legacyGate := &fakeLegacyGate{}
	stack, startRep, err := Start(ctx, sm, Config{
		Enabled:                 true,
		DataDir:                 dataDir,
		PoolID:                  "pool-linux-strict",
		PoolIncarnation:         "inc-linux-1",
		RunnerID:                "runner-linux-1",
		OperatorPrincipal:       "local:tester",
		OperatorCaps:            contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
		ParentLimits:            contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
		EnforcementMode:         contract.EnforcementCgroupV2SystemdBwrap,
		HostOS:                  "linux",
		PermittedWorkspaceRoots: []string{wsDir},
		Clock:                   clk,
		LinuxOps:                linuxOps,
		LegacyGate:              legacyGate,
		RollbackDrainTimeout:    2 * time.Second,
		BrokerConfig: buildbroker.Config{
			TreeHashProvider: func(context.Context, string) (string, string, error) {
				return "commit-linux", strings.Repeat("a", 64), nil
			},
			PkgClosureProvider: func(context.Context, string, []string) (string, error) {
				return strings.Repeat("b", 64), nil
			},
		},
	})
	if err != nil {
		t.Fatalf("strict Linux Start: %v", err)
	}
	defer func() { _ = stack.Close(context.Background()) }()

	assertRecoveryState(t, stack, mater.StateReady, 0)
	if startRep.EnforcementMode != contract.EnforcementCgroupV2SystemdBwrap || !startRep.Cutover.LegacyPaused || !startRep.Cutover.LegacyDrained {
		t.Fatalf("unexpected strict Linux StartReport: %+v", startRep)
	}

	validMeta := map[string]string{
		brokeradapter.MetaAuthKind:     string(contract.AuthBoundedLocalRun),
		brokeradapter.MetaLocalRunID:   "run-linux-1",
		brokeradapter.MetaAuthorizedBy: "local:tester",
		brokeradapter.MetaRunExpiresAt: clk.NowUTC().Add(time.Hour).Format(time.RFC3339Nano),
	}

	// 3. Strict Linux --clearenv rejects arbitrary caller env overrides fail-closed BEFORE admission.
	_, err = stack.Broker().Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "version"},
		Env:          map[string]string{"CGO_ENABLED": "0"},
		CallerMeta:   validMeta,
	})
	if !errors.Is(err, buildbroker.ErrUnsupportedManagedEnv) {
		t.Fatalf("unsupported Linux --clearenv override: got %v, want ErrUnsupportedManagedEnv", err)
	}

	// 4. Valid CPU-only managed execution passes through real LinuxSystemdBackend.
	res, err := stack.Broker().Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "version"},
		CallerMeta:   validMeta,
	})
	if err != nil {
		t.Fatalf("strict Linux managed broker.Run: %v", err)
	}
	if res.Receipt.ExitCode != 0 || !strings.Contains(res.Receipt.StdoutTail, "linux-strict-ok") {
		t.Fatalf("unexpected Linux strict receipt: %+v", res.Receipt)
	}
	mu.Lock()
	gotRuns := runWithGrantCnt
	gotGrant := lastGrant
	mu.Unlock()
	if gotRuns != 1 || gotGrant.Unit == "" || len(gotGrant.VisibleDevices) != 0 {
		t.Fatalf("unexpected LinuxSystemdBackend RunWithGrant invocation: runs=%d grant=%+v", gotRuns, gotGrant)
	}

	// 5. Rollback with unproven escaped scope MUST FAIL CLOSED:
	//    - returns ErrRollbackCleanupUnproven
	//    - pool stays PhaseCordoned
	//    - legacy gate is NOT restored (zero dual-gate coexistence)
	//    - Diagnostics remain inspectable!
	mu.Lock()
	escapedUnit = "nectere-lease-" + strings.Repeat("e", 32) + ".service"
	mu.Unlock()

	rbFail, err := stack.Rollback(ctx)
	if !errors.Is(err, admission.ErrRollbackCleanupUnproven) {
		t.Fatalf("unproven rollback: got err=%v, want ErrRollbackCleanupUnproven", err)
	}
	if rbFail.Admission.CleanupProven || rbFail.Admission.LegacyRestored || rbFail.Admission.Phase != admission.PhaseCordoned {
		t.Fatalf("unproven rollback must fail closed in PhaseCordoned: %+v", rbFail)
	}
	_, _, restoreCnt, paused := legacyGate.snapshot()
	if restoreCnt != 0 || !paused {
		t.Fatalf("legacy gate must remain paused on unproven rollback: restores=%d paused=%v", restoreCnt, paused)
	}
	if diag, dErr := stack.Diagnostics(ctx); dErr != nil || diag.Phase != admission.PhaseCordoned {
		t.Fatalf("diagnostics must stay available while cordoned: diag=%+v err=%v", diag, dErr)
	}

	assertRecoveryState(t, stack, mater.StateReady, 0)

	// New submission while cordoned MUST be refused.
	_, err = stack.Broker().Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "env", "GOARCH"},
		CallerMeta:   validMeta,
	})
	if err == nil {
		t.Fatalf("expected submission while cordoned to fail closed")
	}

	// 6. Once escaped unit is gone, Rollback proves empty, seals epoch, closes
	//    broker & TurnLoop, and restores LegacyGate atomically!
	mu.Lock()
	escapedUnit = ""
	mu.Unlock()

	rbOK, err := stack.Rollback(ctx)
	if err != nil {
		t.Fatalf("proven rollback failed: %v", err)
	}
	if !rbOK.Admission.CleanupProven || !rbOK.Admission.LegacyRestored || !rbOK.TurnLoopClosed || !rbOK.BrokerClosed || rbOK.Admission.Phase != admission.PhaseRolledBack {
		t.Fatalf("unexpected proven RollbackReport: %+v", rbOK)
	}
	_, _, restoreCnt, paused = legacyGate.snapshot()
	if restoreCnt != 1 || paused {
		t.Fatalf("expected legacy gate restored once after proven rollback: restores=%d paused=%v", restoreCnt, paused)
	}
	if sm.TurnLoop() != nil {
		t.Fatalf("expected TurnLoop detached after proven rollback")
	}

	assertRecoveryState(t, stack, mater.StateStopped, 1)

	// Repeat rollback is idempotent and does not double-restore legacy gate.
	rbDup, err := stack.Rollback(ctx)
	if err != nil || !rbDup.Admission.CleanupProven || !rbDup.Admission.LegacyRestored {
		t.Fatalf("idempotent rollback failed: rep=%+v err=%v", rbDup, err)
	}
	_, _, restoreCnt, _ = legacyGate.snapshot()
	if restoreCnt != 1 {
		t.Fatalf("idempotent rollback must not double-restore legacy gate: restores=%d", restoreCnt)
	}
}
