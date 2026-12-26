//go:build linux

package supervisor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

type fakeLinuxEnv struct {
	mu           sync.Mutex
	cgroupRoot   string
	userSubtree  string
	unitStates   map[string]string
	listedUnits  []string
	runCalls     int
	stopCalls    int
	failStop     error
	leaveEscaped bool
}

func newFakeLinuxEnv(t *testing.T) *fakeLinuxEnv {
	t.Helper()
	root := t.TempDir()
	subtree := filepath.Join(root, "user.slice", "user-1000.slice", "user@1000.service")
	if err := os.MkdirAll(filepath.Join(subtree, "app.slice"), 0o755); err != nil {
		t.Fatalf("mkdir fake cgroup subtree: %v", err)
	}
	if err := os.WriteFile(filepath.Join(subtree, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o644); err != nil {
		t.Fatalf("write cgroup.controllers: %v", err)
	}
	return &fakeLinuxEnv{
		cgroupRoot:  root,
		userSubtree: subtree,
		unitStates:  make(map[string]string),
	}
}

func (e *fakeLinuxEnv) unitDir(unit string) string {
	return filepath.Join(e.userSubtree, "app.slice", unit)
}

func (e *fakeLinuxEnv) createPopulatedUnit(t *testing.T, unit, procs string) {
	t.Helper()
	dir := e.unitDir(unit)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir unit cgroup dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte("populated 1\nfrozen 0\n"), 0o644); err != nil {
		t.Fatalf("write cgroup.events: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte(procs), 0o644); err != nil {
		t.Fatalf("write cgroup.procs: %v", err)
	}
}

func (e *fakeLinuxEnv) ops() *LinuxSystemdOps {
	return &LinuxSystemdOps{
		HostOS:         "linux",
		CgroupRoot:     e.cgroupRoot,
		GetEUID:        func() int { return 1000 },
		VerifyBinaries: func() error { return nil },
		VerifyCgroupV2: func() error { return nil },
		UserCgroupSubtree: func(_ context.Context) (string, error) {
			return e.userSubtree, nil
		},
		Probe: func(_ context.Context, _ leaseworker.Spec) error { return nil },
		RunWithGrant: func(_ context.Context, _ leaseworker.Spec, _ string, _ time.Time, grant leaseworker.RuntimeGrant) (string, error) {
			e.mu.Lock()
			e.runCalls++
			dir := e.unitDir(grant.Unit)
			e.unitStates[grant.Unit] = "LoadState=loaded\nActiveState=active\nSubState=running\nMainPID=4242\nExecMainPID=4242\n"
			e.mu.Unlock()

			if err := os.MkdirAll(dir, 0o755); err != nil {
				return "", err
			}
			_ = os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte("populated 1\nfrozen 0\n"), 0o644)
			_ = os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte("4242\n"), 0o644)
			_ = os.WriteFile(filepath.Join(dir, "cpu.stat"), []byte("usage_usec 125000\n"), 0o644)
			_ = os.WriteFile(filepath.Join(dir, "memory.peak"), []byte("67108864\n"), 0o644)
			return "isolated-leaseworker-ok", nil
		},
		StopUnit: func(_ context.Context, unit string) error {
			e.mu.Lock()
			e.stopCalls++
			failStop := e.failStop
			leaveEscaped := e.leaveEscaped
			e.mu.Unlock()
			if failStop != nil {
				return failStop
			}
			if !leaveEscaped {
				e.mu.Lock()
				e.unitStates[unit] = "LoadState=not-found\nActiveState=inactive\nSubState=dead\nMainPID=0\nExecMainPID=0\n"
				e.mu.Unlock()
				dir := e.unitDir(unit)
				if _, err := os.Stat(dir); err == nil {
					_ = os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte("populated 0\nfrozen 0\n"), 0o644)
					_ = os.WriteFile(filepath.Join(dir, "cgroup.procs"), []byte(""), 0o644)
				}
			}
			return nil
		},
		ShowUnit: func(_ context.Context, unit string) (string, error) {
			e.mu.Lock()
			defer e.mu.Unlock()
			if st, ok := e.unitStates[unit]; ok {
				return st, nil
			}
			return "LoadState=not-found\nActiveState=inactive\nSubState=dead\nMainPID=0\nExecMainPID=0\n", nil
		},
		ListUnits: func(_ context.Context) ([]string, error) {
			e.mu.Lock()
			defer e.mu.Unlock()
			return append([]string(nil), e.listedUnits...), nil
		},
	}
}

func validLeaseSpec(t *testing.T, grant contract.ComputeGrant) leaseworker.Spec {
	t.Helper()
	ws := t.TempDir()
	return leaseworker.Spec{
		Workspace:      ws,
		Command:        []string{"/usr/bin/true"},
		MemoryBytes:    grant.GrantedVector.MemoryMiB * 1024 * 1024,
		CPUPercent:     int(grant.GrantedVector.CPUMilli / 10),
		TimeoutSeconds: 60,
	}
}

func TestUnsupportedControlsFailClosed(t *testing.T) {
	ctx := context.Background()

	t.Run("non_linux_rejects_cgroup_v2_and_unopted_pgid", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementCgroupV2SystemdBwrap)
		env := newFakeLinuxEnv(t)
		ops := env.ops()
		ops.HostOS = "darwin"
		backend, err := NewLinuxSystemdBackend(clk, ops)
		if err != nil {
			t.Fatalf("NewLinuxSystemdBackend: %v", err)
		}
		sup, err := NewSupervisor(Config{
			Backend:           backend,
			Clock:             clk,
			HostOS:            "darwin",
			InitialOwnerEpoch: 1,
		})
		if err != nil {
			t.Fatalf("NewSupervisor: %v", err)
		}
		if _, err := sup.PrepareScope(ctx, g); !errors.Is(err, contract.ErrInvalidGrant) {
			t.Fatalf("expected ErrInvalidGrant on darwin cgroup_v2, got %v", err)
		}

		// PGID fallback without explicit opt-in fails closed on darwin and linux.
		if _, err := NewProcessGroupBackend(clk, "darwin", false); !errors.Is(err, ErrUnsupportedEnforcement) {
			t.Fatalf("expected ErrUnsupportedEnforcement for PGID without opt-in on darwin, got %v", err)
		}
		if _, err := NewProcessGroupBackend(clk, "linux", false); !errors.Is(err, ErrUnsupportedEnforcement) {
			t.Fatalf("expected ErrUnsupportedEnforcement for PGID without opt-in on linux, got %v", err)
		}
	})

	t.Run("root_euid_fails_closed", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementCgroupV2SystemdBwrap)
		env := newFakeLinuxEnv(t)
		ops := env.ops()
		ops.GetEUID = func() int { return 0 }
		backend, _ := NewLinuxSystemdBackend(clk, ops)
		sup, _ := NewSupervisor(Config{Backend: backend, Clock: clk, InitialOwnerEpoch: 1})
		if _, err := sup.PrepareScope(ctx, g); !errors.Is(err, ErrUnsupportedEnforcement) {
			t.Fatalf("expected ErrUnsupportedEnforcement for root euid, got %v", err)
		}
	})

	t.Run("missing_binaries_or_cgroup_v2_or_controllers_fail_closed", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementCgroupV2SystemdBwrap)

		// Missing binary.
		env1 := newFakeLinuxEnv(t)
		ops1 := env1.ops()
		ops1.VerifyBinaries = func() error { return errors.New("bwrap missing") }
		b1, _ := NewLinuxSystemdBackend(clk, ops1)
		s1, _ := NewSupervisor(Config{Backend: b1, Clock: clk, InitialOwnerEpoch: 1})
		if _, err := s1.PrepareScope(ctx, g); !errors.Is(err, ErrUnsupportedEnforcement) {
			t.Fatalf("expected ErrUnsupportedEnforcement for missing bwrap, got %v", err)
		}

		// Missing cgroup v2 mount.
		env2 := newFakeLinuxEnv(t)
		ops2 := env2.ops()
		ops2.VerifyCgroupV2 = func() error { return errors.New("not cgroup2fs") }
		b2, _ := NewLinuxSystemdBackend(clk, ops2)
		s2, _ := NewSupervisor(Config{Backend: b2, Clock: clk, InitialOwnerEpoch: 1})
		if _, err := s2.PrepareScope(ctx, g); !errors.Is(err, ErrUnsupportedEnforcement) {
			t.Fatalf("expected ErrUnsupportedEnforcement for missing cgroup2fs, got %v", err)
		}

		// Missing memory controller in cgroup.controllers.
		env3 := newFakeLinuxEnv(t)
		_ = os.WriteFile(filepath.Join(env3.userSubtree, "cgroup.controllers"), []byte("cpu pids\n"), 0o644)
		b3, _ := NewLinuxSystemdBackend(clk, env3.ops())
		s3, _ := NewSupervisor(Config{Backend: b3, Clock: clk, InitialOwnerEpoch: 1})
		if _, err := s3.PrepareScope(ctx, g); !errors.Is(err, ErrUnsupportedEnforcement) {
			t.Fatalf("expected ErrUnsupportedEnforcement for missing memory controller, got %v", err)
		}

		// leaseworker.Probe failure.
		env4 := newFakeLinuxEnv(t)
		ops4 := env4.ops()
		ops4.Probe = func(_ context.Context, _ leaseworker.Spec) error { return errors.New("bwrap userns blocked") }
		b4, _ := NewLinuxSystemdBackend(clk, ops4)
		s4, _ := NewSupervisor(Config{Backend: b4, Clock: clk, InitialOwnerEpoch: 1})
		spec := validLeaseSpec(t, g)
		if _, err := s4.PrepareScopeWithWorkload(ctx, g, WorkloadPayload{
			LeaseWorker: &LeaseWorkerPayload{Spec: spec, Workspace: spec.Workspace},
		}); !errors.Is(err, ErrUnsupportedEnforcement) {
			t.Fatalf("expected ErrUnsupportedEnforcement for failed leaseworker probe, got %v", err)
		}
	})

	t.Run("production_linux_rejects_custom_run_and_widened_limits", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementCgroupV2SystemdBwrap)
		env := newFakeLinuxEnv(t)
		backend, _ := NewLinuxSystemdBackend(clk, env.ops())
		sup, _ := NewSupervisor(Config{Backend: backend, Clock: clk, InitialOwnerEpoch: 1})

		// CustomRun rejected when AllowCustomRun is false.
		if _, err := sup.PrepareScopeWithWorkload(ctx, g, WorkloadPayload{
			CustomRun: func(_ context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (ExecutionOutcome, error) {
				return ExecutionOutcome{}, nil
			},
		}); !errors.Is(err, ErrUnsupportedEnforcement) {
			t.Fatalf("expected ErrUnsupportedEnforcement for CustomRun on Linux backend, got %v", err)
		}

		// Widened CPU fails closed.
		wideCPU := validLeaseSpec(t, g)
		wideCPU.CPUPercent = int(g.GrantedVector.CPUMilli/10) + 10
		if _, err := sup.PrepareScopeWithWorkload(ctx, g, WorkloadPayload{
			LeaseWorker: &LeaseWorkerPayload{Spec: wideCPU, Workspace: wideCPU.Workspace},
		}); !errors.Is(err, ErrWorkloadLimitExceeded) {
			t.Fatalf("expected ErrWorkloadLimitExceeded for widened CPU, got %v", err)
		}

		// Widened Memory fails closed.
		wideMem := validLeaseSpec(t, g)
		wideMem.MemoryBytes = (g.GrantedVector.MemoryMiB + 1) * 1024 * 1024
		if _, err := sup.PrepareScopeWithWorkload(ctx, g, WorkloadPayload{
			LeaseWorker: &LeaseWorkerPayload{Spec: wideMem, Workspace: wideMem.Workspace},
		}); !errors.Is(err, ErrWorkloadLimitExceeded) {
			t.Fatalf("expected ErrWorkloadLimitExceeded for widened Memory, got %v", err)
		}

		// Extra accelerator fails closed.
		wideAccel := validLeaseSpec(t, g)
		wideAccel.Accelerators = []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}}
		if _, err := sup.PrepareScopeWithWorkload(ctx, g, WorkloadPayload{
			LeaseWorker: &LeaseWorkerPayload{Spec: wideAccel, Workspace: wideAccel.Workspace},
		}); !errors.Is(err, ErrWorkloadLimitExceeded) {
			t.Fatalf("expected ErrWorkloadLimitExceeded for ungranted accelerator, got %v", err)
		}

		// Grant with <10m CPU cannot round up to 1% CPUQuota for CommandPayload.
		tinyGrant := g
		tinyGrant.GrantedVector.CPUMilli = 5
		if _, err := SpecFromCommandAndGrant(CommandPayload{
			Workspace: t.TempDir(),
			Command:   []string{"/usr/bin/true"},
		}, tinyGrant); !errors.Is(err, ErrWorkloadLimitExceeded) {
			t.Fatalf("expected ErrWorkloadLimitExceeded for <10m CPU grant, got %v", err)
		}
	})
}

func TestLinuxSystemdBackend_IsolatedCgroupOccupancyAndOrphanEnumeration(t *testing.T) {
	ctx := context.Background()

	t.Run("happy_path_usage_and_verified_cgroup_v2_drain", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementCgroupV2SystemdBwrap)
		owner := newInMemoryPoolOwner(clk, g.Key.Authority.PoolID, g.GrantedVector, contract.EnforcementCgroupV2SystemdBwrap)
		_ = owner.SeedHeldGrant(g)
		env := newFakeLinuxEnv(t)
		backend, err := NewLinuxSystemdBackend(clk, env.ops())
		if err != nil {
			t.Fatalf("NewLinuxSystemdBackend: %v", err)
		}
		sup, err := NewSupervisor(Config{
			Owner:             owner,
			Backend:           backend,
			Clock:             clk,
			InitialOwnerEpoch: 1,
		})
		if err != nil {
			t.Fatalf("NewSupervisor: %v", err)
		}
		spec := validLeaseSpec(t, g)
		res, runErr := sup.RunManaged(ctx, ManagedRunRequest{
			Grant: g,
			Workload: WorkloadPayload{
				LeaseWorker: &LeaseWorkerPayload{Spec: spec, Workspace: spec.Workspace},
			},
		})
		if runErr != nil {
			t.Fatalf("RunManaged Linux isolated fixture: %v", runErr)
		}
		if res.Output != "isolated-leaseworker-ok" {
			t.Fatalf("unexpected output %q", res.Output)
		}
		if !res.Launch.Usage.Known || res.Launch.Usage.CPUDuration != 125*time.Millisecond || res.Launch.Usage.PeakMemoryMiB != 64 {
			t.Fatalf("expected cgroup v2 usage (125ms, 64MiB), got %+v", res.Launch.Usage)
		}
		if res.ScopeEvidence == nil || !res.ScopeEvidence.ProvesSafeReuse() ||
			res.ScopeEvidence.VerificationMethod != "cgroup_v2_systemd_bwrap" ||
			res.ScopeEvidence.EvidenceDigest == "" {
			t.Fatalf("invalid Linux ScopeEmptyEvidence: %+v", res.ScopeEvidence)
		}
		if res.TerminalReceipt == nil || res.TerminalReceipt.FinalState != contract.ExecClosed {
			t.Fatalf("expected closed receipt, got %+v", res.TerminalReceipt)
		}
	})

	t.Run("escaped_descendant_in_nested_subcgroup_blocks_close", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementCgroupV2SystemdBwrap)
		env := newFakeLinuxEnv(t)
		env.leaveEscaped = true
		backend, _ := NewLinuxSystemdBackend(clk, env.ops())
		sup, _ := NewSupervisor(Config{Backend: backend, Clock: clk, InitialOwnerEpoch: 1})

		// Top-level cgroup.procs empty, populated=0, BUT nested child cgroup still holds PID 9999!
		unitDir := env.unitDir(g.ScopeName)
		childDir := filepath.Join(unitDir, "nested-worker")
		if err := os.MkdirAll(childDir, 0o755); err != nil {
			t.Fatalf("mkdir nested cgroup: %v", err)
		}
		_ = os.WriteFile(filepath.Join(unitDir, "cgroup.events"), []byte("populated 0\n"), 0o644)
		_ = os.WriteFile(filepath.Join(unitDir, "cgroup.procs"), []byte(""), 0o644)
		_ = os.WriteFile(filepath.Join(childDir, "cgroup.procs"), []byte("9999\n"), 0o644)

		ev, drainErr := sup.SealAndDrain(ctx, contract.PreparedScope{
			ScopeName:       g.ScopeName,
			PoolID:          g.Key.Authority.PoolID,
			BootID:          g.BootID,
			EnforcementMode: contract.EnforcementCgroupV2SystemdBwrap,
		}, contract.TerminationCancelled)
		if !errors.Is(drainErr, contract.ErrScopeNotEmpty) || ev.ProvesSafeReuse() || ev.RemainingProcs != 1 {
			t.Fatalf("expected nested descendant to fail drain with ErrScopeNotEmpty + 1 proc, got ev=%+v err=%v", ev, drainErr)
		}
	})

	t.Run("ambiguous_cgroup_dir_missing_events_and_procs_fails_closed", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementCgroupV2SystemdBwrap)
		env := newFakeLinuxEnv(t)
		env.leaveEscaped = true // Do not let mock StopUnit fabricate missing kernel cgroup files.
		backend, _ := NewLinuxSystemdBackend(clk, env.ops())
		sup, _ := NewSupervisor(Config{Backend: backend, Clock: clk, InitialOwnerEpoch: 1})

		// Directory exists without cgroup.events or cgroup.procs -> ambiguous visibility must fail closed!
		if err := os.MkdirAll(env.unitDir(g.ScopeName), 0o755); err != nil {
			t.Fatalf("mkdir empty unit dir: %v", err)
		}
		if _, err := sup.InspectScope(ctx, g.ScopeName); err == nil {
			t.Fatalf("expected InspectScope to fail closed on ambiguous unit cgroup dir")
		}
		if ev, err := sup.SealAndDrain(ctx, contract.PreparedScope{
			ScopeName:       g.ScopeName,
			EnforcementMode: contract.EnforcementCgroupV2SystemdBwrap,
		}, contract.TerminationCancelled); !errors.Is(err, contract.ErrScopeNotEmpty) || ev.ProvesSafeReuse() {
			t.Fatalf("expected SealAndDrain to fail closed on ambiguous cgroup dir, got ev=%+v err=%v", ev, err)
		}
	})

	t.Run("orphan_cgroup_discovered_even_when_systemd_unloaded_unit", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementCgroupV2SystemdBwrap)
		env := newFakeLinuxEnv(t)
		orphan := "nectere-lease-deadbeefdeadbeefdeadbeefdeadbeef.service"
		env.createPopulatedUnit(t, orphan, "7777\n")

		backend, _ := NewLinuxSystemdBackend(clk, env.ops())
		sup, _ := NewSupervisor(Config{Backend: backend, Clock: clk, InitialOwnerEpoch: 1})

		listed, err := sup.EnumerateScopes(ctx, g.Key.Authority.PoolID)
		if err != nil {
			t.Fatalf("EnumerateScopes: %v", err)
		}
		if len(listed) != 1 || listed[0].ScopeName != orphan || listed[0].OwnerKnown || !listed[0].Active || listed[0].RemainingProcs != 1 {
			t.Fatalf("expected 1 unrecognized orphan from cgroup walk, got %+v", listed)
		}
	})
}

func TestProcessGroupBackend_ExplicitOptInIsolatedProcess(t *testing.T) {
	ctx := context.Background()

	t.Run("non_exec_background_child_pipeline_killed_promptly", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementProcessGroupBounded)
		g.ScopeName = "pgid-isolated-child-01"

		backend, err := NewProcessGroupBackend(clk, "linux", true)
		if err != nil {
			t.Fatalf("NewProcessGroupBackend: %v", err)
		}
		sup, err := NewSupervisor(Config{
			Backend:           backend,
			Clock:             clk,
			AllowPGIDFallback: true,
			InitialOwnerEpoch: 1,
		})
		if err != nil {
			t.Fatalf("NewSupervisor: %v", err)
		}

		ws := t.TempDir()
		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		go func() {
			time.Sleep(50 * time.Millisecond)
			cancel()
		}()

		// "sleep 30 & wait" forks a child process that inherits stdout/stderr pipes
		// (unlike exec'd "sleep 30"). cmd.Cancel must kill -pgid and cmd.WaitDelay
		// prevents cmd.Wait() from hanging 30s on inherited pipes.
		start := time.Now()
		res, _ := sup.RunManaged(runCtx, ManagedRunRequest{
			Grant: g,
			Workload: WorkloadPayload{
				Command: &CommandPayload{
					Workspace: ws,
					Command:   []string{"/bin/sh", "-c", "sleep 30 & wait"},
					Timeout:   30 * time.Second,
				},
			},
		})
		elapsed := time.Since(start)
		if elapsed >= 5*time.Second {
			t.Fatalf("cancelled non-exec child pipeline hung for %v (expected prompt -pgid kill)", elapsed)
		}
		if res.ScopeEvidence == nil || !res.ScopeEvidence.ProvesSafeReuse() || res.ScopeEvidence.RemainingProcs != 0 {
			t.Fatalf("expected PGID process tree drained to 0 procs, got %+v", res.ScopeEvidence)
		}
		insp, err := sup.InspectScope(ctx, g.ScopeName)
		if err != nil || insp.Active || insp.RemainingProcs != 0 {
			t.Fatalf("expected inactive empty PGID scope after drain, got %+v err=%v", insp, err)
		}
	})

	t.Run("drain_with_cancelled_ctx_exits_promptly_without_spin", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementProcessGroupBounded)
		g.ScopeName = "pgid-drain-cancelled-ctx"
		backend, err := NewProcessGroupBackend(clk, "linux", true)
		if err != nil {
			t.Fatalf("NewProcessGroupBackend: %v", err)
		}

		// Launch a short-lived SIGTERM-ignoring process in its own PGID so Drain
		// enters termLoop, and ensure cleanup ALWAYS kills it.
		ws := t.TempDir()
		execCtx, cancelExec := context.WithCancel(ctx)
		defer cancelExec()
		t.Cleanup(func() {
			cancelExec()
			_, _ = backend.Drain(context.Background(), g.ScopeName)
		})

		scope := contract.PreparedScope{
			ScopeName:       g.ScopeName,
			PoolID:          g.Key.Authority.PoolID,
			BootID:          g.BootID,
			EnforcementMode: contract.EnforcementProcessGroupBounded,
			Grant:           g,
		}
		auth := contract.StartAuthorization{Authorized: true, Grant: g, Nonce: "pgid-cancel-test"}
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = backend.Execute(execCtx, scope, auth, WorkloadPayload{
				Command: &CommandPayload{
					Workspace: ws,
					Command:   []string{"/bin/sh", "-c", "trap '' TERM; sleep 30 & wait"},
					Timeout:   30 * time.Second,
				},
			})
		}()

		// Wait for PGID to be registered.
		waitDeadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(waitDeadline) {
			insp, _ := backend.Inspect(ctx, g.ScopeName)
			if insp.Active {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}

		// Drain with an already-cancelled ctx must exit termLoop/killLoop promptly
		// (well under the 2.2s combined SIGTERM+SIGKILL deadline) without busy-spinning.
		cancelledCtx, cancel := context.WithCancel(ctx)
		cancel()

		start := time.Now()
		_, _ = backend.Drain(cancelledCtx, g.ScopeName)
		if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
			t.Fatalf("Drain with cancelled ctx took %v (expected immediate labeled break without spinning)", elapsed)
		}

		// Cleanly drain with active ctx and confirm 0 surviving procs.
		cancelExec()
		<-done
		probe, drainErr := backend.Drain(ctx, g.ScopeName)
		if drainErr != nil || probe.Active || probe.RemainingProcs != 0 {
			t.Fatalf("final cleanup drain failed: probe=%+v err=%v", probe, drainErr)
		}
	})
}

func TestLinuxSystemdBackend_FariWireAndNonZeroDiagnosticOutput(t *testing.T) {
	ctx := context.Background()
	g, clk := fixtureGrant(t, contract.EnforcementCgroupV2SystemdBwrap)
	parent := t.TempDir()
	ws := filepath.Join(parent, "nectere")
	wire := filepath.Join(parent, "fari", "wire")
	for _, d := range []string{ws, wire} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	env := newFakeLinuxEnv(t)
	ops := env.ops()
	var (
		capturedSpec leaseworker.Spec
		nextOut      string
		nextErr      error
	)
	ops.RunWithGrant = func(_ context.Context, spec leaseworker.Spec, _ string, _ time.Time, _ leaseworker.RuntimeGrant) (string, error) {
		capturedSpec = spec
		return nextOut, nextErr
	}
	backend, err := NewLinuxSystemdBackend(clk, ops)
	if err != nil {
		t.Fatalf("NewLinuxSystemdBackend: %v", err)
	}
	scope := contract.PreparedScope{
		ScopeName:       g.ScopeName,
		PoolID:          g.Key.Authority.PoolID,
		BootID:          g.BootID,
		EnforcementMode: contract.EnforcementCgroupV2SystemdBwrap,
		Grant:           g,
		VerifiedLimits:  g.GrantedVector.Clone(),
	}
	auth := contract.StartAuthorization{Authorized: true, Grant: g, Nonce: "n4-wire-diag"}

	// 1. Valid FariWireDir threads cleanly into leaseworker.Spec.
	nextOut, nextErr = "ok-out\n", nil
	res, err := backend.Execute(ctx, scope, auth, WorkloadPayload{
		Command: &CommandPayload{
			Workspace:   ws,
			Command:     []string{"/usr/bin/go", "test", "."},
			FariWireDir: wire,
			Timeout:     10 * time.Second,
		},
	})
	if err != nil || capturedSpec.FariWireDir != wire || res.Output != "ok-out\n" {
		t.Fatalf("FariWireDir Execute failed: res=%+v spec=%+v err=%v", res, capturedSpec, err)
	}

	// 2. Non-zero exit with empty stdout surfaces bounded runErr diagnostic in Output.
	nextOut, nextErr = "", errors.New("exit status 1: \"worker command exited with status 1: \\\"stderr diagnostic\\\"\"")
	resErrOnly, execErr := backend.Execute(ctx, scope, auth, WorkloadPayload{
		Command: &CommandPayload{
			Workspace: ws,
			Command:   []string{"/usr/bin/go", "build", "."},
			Timeout:   10 * time.Second,
		},
	})
	if execErr == nil || resErrOnly.ExitCode == 0 || !strings.Contains(resErrOnly.Output, "stderr diagnostic") || resErrOnly.ExecutionReceiptRef == "" {
		t.Fatalf("expected non-zero outcome with bounded diagnostic output, got res=%+v err=%v", resErrOnly, execErr)
	}

	// 3. Non-zero exit with BOTH stdout and stderr preserves both.
	nextOut, nextErr = "step 1 ok\n", errors.New("exit status 1: \"stderr boom\"")
	resBoth, execErrBoth := backend.Execute(ctx, scope, auth, WorkloadPayload{
		Command: &CommandPayload{
			Workspace: ws,
			Command:   []string{"/usr/bin/go", "build", "."},
			Timeout:   10 * time.Second,
		},
	})
	if execErrBoth == nil || !strings.Contains(resBoth.Output, "step 1 ok") || !strings.Contains(resBoth.Output, "stderr boom") {
		t.Fatalf("expected both stdout and stderr diagnostic preserved, got res=%+v err=%v", resBoth, execErrBoth)
	}
}
