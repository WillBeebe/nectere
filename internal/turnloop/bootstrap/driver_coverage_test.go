package bootstrap

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/brokeradapter"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
)

func indexCoverageByKey(entries []swarm.RuntimeCoverageEntry) map[string]swarm.RuntimeCoverageEntry {
	out := make(map[string]swarm.RuntimeCoverageEntry, len(entries))
	for _, e := range entries {
		out[string(e.Runtime)+"|"+string(e.Role)] = e
	}
	return out
}

func TestProductionReasoningDefaultsAndFailClosedGuards(t *testing.T) {
	dataDir := t.TempDir()

	// 1a. Empty env on a confinement-ready Linux host activates the authoritative
	//     Revision 5 §8.4 production default with bounded CPU/RAM-only caps.
	if runtime.GOOS == "linux" {
		cfgLive, err := ConfigFromEnv(EnvOptions{
			DataDir:          dataDir,
			Getenv:           func(string) string { return "" },
			ProbeConfinement: func(context.Context) error { return nil },
		})
		if err != nil {
			t.Fatalf("ConfigFromEnv empty (confinement-ready): %v", err)
		}
		if !cfgLive.Enabled || cfgLive.ReasoningOnly || !cfgLive.Active() || !cfgLive.ManagedComputeEnrolled() {
			t.Fatalf("expected default-live config, got %+v", cfgLive)
		}
		if cfgLive.ShadowMode || cfgLive.EnforcementMode != contract.EnforcementCgroupV2SystemdBwrap || len(cfgLive.OperatorCaps.Accelerators) != 0 {
			t.Fatalf("unexpected default-live posture: %+v", cfgLive)
		}
		if cfgLive.OperatorCaps.CPUMilli <= 0 || cfgLive.OperatorCaps.CPUMilli > cfgLive.ParentLimits.CPUMilli ||
			cfgLive.OperatorCaps.MemoryMiB <= 0 || cfgLive.OperatorCaps.MemoryMiB > cfgLive.ParentLimits.MemoryMiB {
			t.Fatalf("expected bounded default caps within parent limits, got caps=%+v parent=%+v", cfgLive.OperatorCaps, cfgLive.ParentLimits)
		}
		if _, _, err := Validate(cfgLive); err != nil {
			t.Fatalf("Validate(default-live): %v", err)
		}
	}

	// 1b. Empty env on a host without Linux systemd/bwrap cgroup v2 confinement
	//     falls back to live reasoning-only without advertising a managed pool.
	cfgFallback, err := ConfigFromEnv(EnvOptions{
		DataDir:          dataDir,
		Getenv:           func(string) string { return "" },
		ProbeConfinement: func(context.Context) error { return errors.New("systemd-run unavailable") },
	})
	if err != nil {
		t.Fatalf("ConfigFromEnv empty (non-confined host): %v", err)
	}
	if cfgFallback.Enabled || !cfgFallback.ReasoningOnly || !cfgFallback.Active() || cfgFallback.ManagedComputeEnrolled() || cfgFallback.DefaultConfinementNote == "" {
		t.Fatalf("expected reasoning-only fallback config, got %+v", cfgFallback)
	}
	if _, _, err := Validate(cfgFallback); err != nil {
		t.Fatalf("Validate(reasoning-only fallback): %v", err)
	}

	// 1c. Explicit NECTERE_TURNLOOP_ENABLE=0 performs Revision 5 §8.4 emergency
	//     disable (completely inactive).
	cfgOff, err := ConfigFromEnv(EnvOptions{
		DataDir: dataDir,
		Getenv: func(k string) string {
			if k == EnvEnable {
				return "0"
			}
			return ""
		},
	})
	if err != nil {
		t.Fatalf("ConfigFromEnv disable: %v", err)
	}
	if cfgOff.Enabled || cfgOff.ReasoningOnly || cfgOff.Active() || cfgOff.ManagedComputeEnrolled() {
		t.Fatalf("expected inactive disabled config, got %+v", cfgOff)
	}
	if _, _, err := Validate(cfgOff); !errors.Is(err, ErrDisabled) {
		t.Fatalf("Validate(inactive): got %v, want ErrDisabled", err)
	}

	// 2. Explicit EnvReasoningEnable activates reasoning-only without requiring
	//    managed CPU/RAM pool caps or workspace roots.
	cfgReason, err := ConfigFromEnv(EnvOptions{
		DataDir:          dataDir,
		HostKind:         "claude",
		RunnerID:         "runner-reason-only",
		DriverHooksWired: true,
		Getenv: func(k string) string {
			if k == EnvReasoningEnable {
				return "true"
			}
			return ""
		},
	})
	if err != nil {
		t.Fatalf("ConfigFromEnv reasoning-only: %v", err)
	}
	if cfgReason.Enabled || !cfgReason.ReasoningOnly || !cfgReason.Active() || cfgReason.ManagedComputeEnrolled() {
		t.Fatalf("unexpected reasoning-only config flags: %+v", cfgReason)
	}
	if cfgReason.HostRuntime != contract.RuntimeClaude || !cfgReason.DriverHooksWired || cfgReason.DisableAutoHooks || cfgReason.ShadowMode {
		t.Fatalf("unexpected reasoning-only defaults: %+v", cfgReason)
	}
	if _, _, err := Validate(cfgReason); err != nil {
		t.Fatalf("Validate(reasoning-only): %v", err)
	}

	// 3. Fail-closed rejections in reasoning-only and invalid combinations.
	rejectCases := []struct {
		name    string
		env     map[string]string
		wantErr error
	}{
		{
			name:    "invalid reasoning bool",
			env:     map[string]string{EnvReasoningEnable: "maybe"},
			wantErr: ErrInvalidConfig,
		},
		{
			name:    "shadow mode forbidden in reasoning-only",
			env:     map[string]string{EnvReasoningEnable: "1", EnvShadowMode: "true"},
			wantErr: ErrShadowModeForbidden,
		},
		{
			name:    "gpu caps forbidden in reasoning-only",
			env:     map[string]string{EnvReasoningEnable: "1", EnvGPUCaps: "accel-x:1"},
			wantErr: ErrUnsupportedGPUAdvertising,
		},
		{
			name:    "accelerators forbidden in reasoning-only",
			env:     map[string]string{EnvReasoningEnable: "1", EnvAccelerators: "accel-x:1"},
			wantErr: ErrUnsupportedGPUAdvertising,
		},
		{
			name:    "test_double forbidden in reasoning-only",
			env:     map[string]string{EnvReasoningEnable: "1", EnvEnforcementMode: string(contract.EnforcementTestDouble)},
			wantErr: ErrProductionTestDoubleForbidden,
		},
	}
	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ConfigFromEnv(EnvOptions{
				DataDir:  dataDir,
				HostKind: "claude",
				Getenv:   func(k string) string { return tc.env[k] },
			})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got err=%v, want %v", err, tc.wantErr)
			}
		})
	}

	// 4. Programmatic Validate fail-closed checks on conflicting/ungrounded wiring.
	progRejects := []struct {
		name    string
		cfg     Config
		wantErr error
	}{
		{
			name: "mutually exclusive Enabled and ReasoningOnly",
			cfg: Config{
				Enabled:       true,
				ReasoningOnly: true,
				DataDir:       dataDir,
			},
			wantErr: ErrInvalidConfig,
		},
		{
			name: "DriverHooksWired without runtime",
			cfg: Config{
				ReasoningOnly:    true,
				DataDir:          dataDir,
				DriverHooksWired: true,
			},
			wantErr: ErrInvalidConfig,
		},
		{
			name: "WiredDriverRuntimes while DriverHooksWired=false",
			cfg: Config{
				ReasoningOnly:       true,
				DataDir:             dataDir,
				HostRuntime:         contract.RuntimeClaude,
				DriverHooksWired:    false,
				WiredDriverRuntimes: []contract.RuntimeKind{contract.RuntimeClaude},
			},
			wantErr: ErrInvalidConfig,
		},
		{
			name: "invalid HostRuntime",
			cfg: Config{
				ReasoningOnly: true,
				DataDir:       dataDir,
				HostRuntime:   contract.RuntimeKind("unknown-runtime"),
			},
			wantErr: ErrInvalidConfig,
		},
		{
			name: "invalid WiredDriverRuntimes entry",
			cfg: Config{
				ReasoningOnly:       true,
				DataDir:             dataDir,
				HostRuntime:         contract.RuntimeClaude,
				DriverHooksWired:    true,
				WiredDriverRuntimes: []contract.RuntimeKind{contract.RuntimeKind("bogus")},
			},
			wantErr: ErrInvalidConfig,
		},
		{
			name: "reasoning-only rejects GPU operator caps",
			cfg: Config{
				ReasoningOnly: true,
				DataDir:       dataDir,
				OperatorCaps: contract.ResourceVector{
					CPUMilli:     2000,
					MemoryMiB:    2048,
					Accelerators: []contract.AcceleratorReq{{Model: "gpu-sim", Count: 1}},
				},
			},
			wantErr: ErrUnsupportedGPUAdvertising,
		},
		{
			name: "reasoning-only rejects test_double enforcement",
			cfg: Config{
				ReasoningOnly:   true,
				DataDir:         dataDir,
				EnforcementMode: contract.EnforcementTestDouble,
			},
			wantErr: ErrProductionTestDoubleForbidden,
		},
	}
	for _, tc := range progRejects {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := Validate(tc.cfg); !errors.Is(err, tc.wantErr) {
				t.Fatalf("Validate(%s): got %v, want %v", tc.name, err, tc.wantErr)
			}
		})
	}
}

func TestTruthfulRoleCoverageMatrixAcrossAllRuntimes(t *testing.T) {
	ctx := context.Background()
	clk := testClock(t)

	t.Run("unwired_driver_keeps_all_model_runtimes_in_coverage_gap", func(t *testing.T) {
		dataDir := t.TempDir()
		sm := testSwarmManager(t, dataDir)
		stack, rep, err := Start(ctx, sm, Config{
			ReasoningOnly:    true,
			DataDir:          dataDir,
			HostRuntime:      contract.RuntimeClaude,
			DriverHooksWired: false,
			Clock:            clk,
		})
		if err != nil {
			t.Fatalf("Start unwired: %v", err)
		}
		defer func() { _ = stack.Close(context.Background()) }()

		if rep.DriverHooksWired || len(rep.WiredDriverRuntimes) != 0 {
			t.Fatalf("expected DriverHooksWired=false, got %+v", rep)
		}
		diag, err := stack.Diagnostics(ctx)
		if err != nil {
			t.Fatalf("Diagnostics: %v", err)
		}
		if len(diag.CoverageMatrix) != 7 {
			t.Fatalf("expected 7-row CoverageMatrix, got %d", len(diag.CoverageMatrix))
		}
		if len(diag.RoleCoverageMatrix) != 19 {
			t.Fatalf("expected 19-row RoleCoverageMatrix, got %d", len(diag.RoleCoverageMatrix))
		}
		for _, e := range diag.RoleCoverageMatrix {
			if e.Runtime == contract.RuntimeExec {
				if e.AdapterMode != cogito.ModeDriver || e.Status.CoverageGap {
					t.Fatalf("(exec, exec) expected ModeDriver CoverageGap=false, got %+v", e)
				}
				continue
			}
			if e.Runtime == contract.RuntimeOpenCode && e.Role == contract.RoleCoordinator {
				if e.AdapterMode != cogito.ModeHookInteractive || e.Status.CoverageGap {
					t.Fatalf("(opencode, coordinator) expected ModeHookInteractive CoverageGap=false, got %+v", e)
				}
				continue
			}
			if e.AdapterMode != cogito.ModeHookInteractive || !e.Status.CoverageGap {
				t.Fatalf("unwired (%s, %s) must stay ModeHookInteractive CoverageGap=true, got %+v", e.Runtime, e.Role, e)
			}
		}
	})

	modelRuntimes := []contract.RuntimeKind{
		contract.RuntimeClaude,
		contract.RuntimeCodex,
		contract.RuntimeCursor,
		contract.RuntimeOpenCode,
		contract.RuntimeVertexMaaS,
		contract.RuntimeAntigravity,
	}
	for _, hostRT := range modelRuntimes {
		t.Run("single_wired_host_"+string(hostRT), func(t *testing.T) {
			dataDir := t.TempDir()
			sm := testSwarmManager(t, dataDir)
			stack, rep, err := Start(ctx, sm, Config{
				ReasoningOnly:    true,
				DataDir:          dataDir,
				HostRuntime:      hostRT,
				DriverHooksWired: true,
				Clock:            clk,
			})
			if err != nil {
				t.Fatalf("Start(%s): %v", hostRT, err)
			}
			defer func() { _ = stack.Close(context.Background()) }()

			if !rep.DriverHooksWired || len(rep.WiredDriverRuntimes) != 1 || rep.WiredDriverRuntimes[0] != hostRT {
				t.Fatalf("unexpected wired runtimes for %s: %+v", hostRT, rep)
			}
			diag, err := stack.Diagnostics(ctx)
			if err != nil {
				t.Fatalf("Diagnostics: %v", err)
			}
			byKey := indexCoverageByKey(diag.RoleCoverageMatrix)
			if len(byKey) != 19 {
				t.Fatalf("expected 19 unique (runtime, role) rows, got %d", len(byKey))
			}

			// Interactive coordinator stays ModeHookInteractive on every model runtime;
			// OpenCode V2 plugin genuinely covers all 4 boundaries while all others retain honest CoverageGap=true.
			for _, rt := range modelRuntimes {
				coord := byKey[string(rt)+"|coordinator"]
				if rt == contract.RuntimeOpenCode {
					if coord.AdapterMode != cogito.ModeHookInteractive || coord.Status.CoverageGap || !cogito.IsFullTurnCovered(coord.Status) {
						t.Fatalf("interactive (opencode, coordinator) expected full ModeHookInteractive coverage, got %+v", coord)
					}
				} else if coord.AdapterMode != cogito.ModeHookInteractive || !coord.Status.CoverageGap {
					t.Fatalf("interactive (%s, coordinator) must stay ModeHookInteractive CoverageGap=true, got %+v", rt, coord)
				}
			}

			// Spawned worker/verifier on hostRT.
			for _, role := range []contract.MemberRole{contract.RoleWorker, contract.RoleVerifier} {
				e := byKey[string(hostRT)+"|"+string(role)]
				if e.AdapterMode != cogito.ModeDriver {
					t.Fatalf("wired (%s, %s) expected ModeDriver, got %+v", hostRT, role, e)
				}
				if hostRT == contract.RuntimeAntigravity {
					if e.Status.SupportsFailure || !e.Status.CoverageGap || e.Status.GapReason != contract.ReasonCoverageGap {
						t.Fatalf("antigravity (%s) must keep SupportsFailure=false CoverageGap=true, got %+v", role, e)
					}
					if !e.Status.SupportsPreTurn || !e.Status.SupportsPostTurn || !e.Status.SupportsCancel {
						t.Fatalf("antigravity (%s) expected pre/post/cancel true, got %+v", role, e)
					}
				} else {
					if e.Status.CoverageGap || !cogito.IsFullTurnCovered(e.Status) {
						t.Fatalf("wired (%s, %s) expected full coverage CoverageGap=false, got %+v", hostRT, role, e)
					}
				}
			}

			// All non-mounted model runtimes remain ModeHookInteractive + CoverageGap=true.
			for _, other := range modelRuntimes {
				if other == hostRT {
					continue
				}
				for _, role := range []contract.MemberRole{contract.RoleWorker, contract.RoleVerifier} {
					e := byKey[string(other)+"|"+string(role)]
					if e.AdapterMode != cogito.ModeHookInteractive || !e.Status.CoverageGap {
						t.Fatalf("non-mounted (%s, %s) must remain CoverageGap=true, got %+v", other, role, e)
					}
				}
			}

			// Exec is always ModeDriver + CoverageGap=false.
			execEntry := byKey["exec|exec"]
			if execEntry.AdapterMode != cogito.ModeDriver || execEntry.Status.CoverageGap || !cogito.IsFullTurnCovered(execEntry.Status) {
				t.Fatalf("(exec, exec) expected full ModeDriver coverage, got %+v", execEntry)
			}
		})
	}

	t.Run("all_five_drivers_wired_plus_dynamic_registration", func(t *testing.T) {
		dataDir := t.TempDir()
		sm := testSwarmManager(t, dataDir)
		stack, _, err := Start(ctx, sm, Config{
			ReasoningOnly:       true,
			DataDir:             dataDir,
			HostRuntime:         contract.RuntimeClaude,
			DriverHooksWired:    true,
			WiredDriverRuntimes: []contract.RuntimeKind{contract.RuntimeClaude, contract.RuntimeCodex},
			Clock:               clk,
		})
		if err != nil {
			t.Fatalf("Start multi-runtime: %v", err)
		}
		defer func() { _ = stack.Close(context.Background()) }()

		for _, rt := range []contract.RuntimeKind{contract.RuntimeCursor, contract.RuntimeOpenCode, contract.RuntimeVertexMaaS, contract.RuntimeAntigravity} {
			if err := stack.RegisterWiredDriver(rt); err != nil {
				t.Fatalf("RegisterWiredDriver(%s): %v", rt, err)
			}
		}
		if err := stack.RegisterWiredDriver(contract.RuntimeKind("invalid-rt")); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("RegisterWiredDriver(invalid): got %v, want ErrInvalidConfig", err)
		}

		roleMatrix := stack.RoleCoverageMatrix()
		if len(roleMatrix) != 19 {
			t.Fatalf("expected 19 role entries, got %d", len(roleMatrix))
		}
		fullCovered := 0
		gapCount := 0
		for _, e := range roleMatrix {
			wantDriverCovered := (e.Runtime == contract.RuntimeExec && e.Role == contract.RoleExec) ||
				(e.Role != contract.RoleCoordinator &&
					(e.Runtime == contract.RuntimeClaude ||
						e.Runtime == contract.RuntimeCodex ||
						e.Runtime == contract.RuntimeCursor ||
						e.Runtime == contract.RuntimeOpenCode ||
						e.Runtime == contract.RuntimeVertexMaaS))
			wantHookCovered := e.Runtime == contract.RuntimeOpenCode && e.Role == contract.RoleCoordinator
			if wantDriverCovered {
				if e.Status.CoverageGap || e.AdapterMode != cogito.ModeDriver {
					t.Fatalf("expected full ModeDriver coverage for (%s, %s), got %+v", e.Runtime, e.Role, e)
				}
				fullCovered++
			} else if wantHookCovered {
				if e.Status.CoverageGap || e.AdapterMode != cogito.ModeHookInteractive {
					t.Fatalf("expected full ModeHookInteractive coverage for (opencode, coordinator), got %+v", e)
				}
				fullCovered++
			} else {
				if !e.Status.CoverageGap {
					t.Fatalf("expected honest CoverageGap=true for (%s, %s), got %+v", e.Runtime, e.Role, e)
				}
				gapCount++
			}
		}
		// 5 full model runtimes x 2 spawned roles + 1 (opencode, coordinator) + 1 (exec, exec) = 12 covered;
		// 5 remaining interactive coordinators + 2 antigravity spawned roles = 7 honest gaps.
		if fullCovered != 12 || gapCount != 7 {
			t.Fatalf("unexpected coverage split: covered=%d gaps=%d (want 12/7)", fullCovered, gapCount)
		}

		if err := stack.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := stack.RegisterWiredDriver(contract.RuntimeClaude); !errors.Is(err, ErrStackClosed) {
			t.Fatalf("RegisterWiredDriver after Close: got %v, want ErrStackClosed", err)
		}
	})
}

func TestReasoningOnlyVsManagedComputeEnrollmentSeparation(t *testing.T) {
	ctx := context.Background()
	clk := testClock(t)

	t.Run("reasoning_only_evaluates_all_drivers_with_zero_compute_grants_or_commons_db", func(t *testing.T) {
		dataDir := t.TempDir()
		sm := testSwarmManager(t, dataDir)

		var decisions atomic.Int64
		stack, rep, err := Start(ctx, sm, Config{
			ReasoningOnly:       true,
			DataDir:             dataDir,
			HostRuntime:         contract.RuntimeClaude,
			DriverHooksWired:    true,
			WiredDriverRuntimes: []contract.RuntimeKind{contract.RuntimeClaude, contract.RuntimeCodex},
			Clock:               clk,
			OnDecision: func(_ string, detail evidence.TurnDetail) {
				if err := detail.Card.ValidatePublicSafe(); err == nil {
					decisions.Add(1)
				}
			},
		})
		if err != nil {
			t.Fatalf("Start reasoning-only: %v", err)
		}
		defer func() { _ = stack.Close(context.Background()) }()

		if !rep.ReasoningActive || rep.ManagedComputeEnrolled || !stack.ReasoningActive() || stack.ManagedComputeEnrolled() {
			t.Fatalf("unexpected reasoning-only flags: rep=%+v", rep)
		}
		if stack.Coordinator() != nil || stack.Broker() != nil || stack.BrokerAdapter() != nil {
			t.Fatalf("reasoning-only must not allocate Coordinator, Broker, or BrokerAdapter")
		}
		if !stack.AllowsExchangeServe() {
			t.Fatalf("reasoning-only must preserve unmanaged exchange serve path")
		}
		// Zero Fabrica Commons SQLite file created on disk.
		if _, err := os.Stat(filepath.Join(dataDir, "turnloop", "commons.sqlite")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("reasoning-only must not create commons.sqlite (stat err=%v)", err)
		}
		// SetPressure fails clearly because no managed pool is enrolled.
		if err := stack.SetPressure(ctx, contract.ResourcePressure{PauseStarts: true}); !errors.Is(err, ErrManagedComputeNotEnrolled) {
			t.Fatalf("SetPressure in reasoning-only: got %v, want ErrManagedComputeNotEnrolled", err)
		}

		// Real swarm init + driver turn observation produces committed decisions
		// with zero extra LLM calls and zero compute grants.
		swSnap, err := sm.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title:             "Reasoning Only Swarm",
			GoalPurpose:       "Verify every-turn reasoning without local pool enrollment",
			CoordinatorConvID: "conv-reason-coord",
		})
		if err != nil {
			t.Fatalf("InitSwarm: %v", err)
		}

		norm, cyc, err := stack.ObserveDriverEvent(ctx, cogito.StreamIdentity{
			Runtime:     contract.RuntimeClaude,
			Source:      contract.SourceDriver,
			Mode:        cogito.ModeDriver,
			SwarmID:     swSnap.SwarmID,
			RootSwarmID: swSnap.SwarmID,
			MemberName:  "worker-claude",
			MemberRole:  contract.RoleWorker,
		}, cogito.ClaudeRawEvent{
			RawMetadata: cogito.RawMetadata{
				NativeEventID: "reason-only-claude-1",
				LogicalTurnID: "turn-claude-1",
				ObservedAtUTC: clk.NowUTC(),
				BootElapsed:   clk.BootElapsed(),
				Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
			},
			Type: "result",
		})
		if err != nil || !norm.Emitted || cyc.Batch.DecisionID == "" {
			t.Fatalf("ObserveDriverEvent claude: norm=%+v cyc=%+v err=%v", norm, cyc, err)
		}

		diag, err := stack.Diagnostics(ctx)
		if err != nil {
			t.Fatalf("Diagnostics: %v", err)
		}
		if !diag.ReasoningActive || diag.ManagedComputeEnrolled {
			t.Fatalf("unexpected diagnostics posture: %+v", diag)
		}
		if diag.TurnLoopStats.ExtraInferenceCalls != 0 {
			t.Fatalf("ExtraInferenceCalls=%d, want 0", diag.TurnLoopStats.ExtraInferenceCalls)
		}
		if diag.AdapterStats.GrantsIssued != 0 || diag.BrokerStats.Executions != 0 {
			t.Fatalf("reasoning-only must issue 0 compute grants/executions: adapter=%+v broker=%+v", diag.AdapterStats, diag.BrokerStats)
		}
		if diag.UIRevision == 0 || decisions.Load() == 0 {
			t.Fatalf("expected committed UI decisions, rev=%d decisions=%d", diag.UIRevision, decisions.Load())
		}
		if err := stack.Evidence().AuditAllPublicViews(); err != nil {
			t.Fatalf("AuditAllPublicViews: %v", err)
		}

		// Recover reconciles durable outbox cleanly without Commons.
		if _, err := stack.Recover(ctx); err != nil {
			t.Fatalf("Recover reasoning-only: %v", err)
		}

		// Rollback cleanly detaches TurnLoop and is idempotent.
		rb, err := stack.Rollback(ctx)
		if err != nil || !rb.TurnLoopClosed || rb.BrokerClosed {
			t.Fatalf("Rollback reasoning-only: rep=%+v err=%v", rb, err)
		}
		if sm.TurnLoop() != nil || stack.ReasoningActive() {
			t.Fatalf("expected TurnLoop detached after reasoning-only Rollback")
		}
		if rb2, err := stack.Rollback(ctx); err != nil || !rb2.TurnLoopClosed {
			t.Fatalf("idempotent Rollback: rep=%+v err=%v", rb2, err)
		}
	})

	t.Run("managed_compute_separates_model_turns_from_enrolled_grants_with_zero_duplicates", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("unix PGID backend test")
		}
		dataDir := t.TempDir()
		wsDir := t.TempDir()
		sm := testSwarmManager(t, dataDir)

		var decisions atomic.Int64
		stack, rep, err := Start(ctx, sm, Config{
			Enabled:             true,
			DataDir:             dataDir,
			PoolID:              "pool-sep-check",
			PoolIncarnation:     "inc-sep-1",
			RunnerID:            "runner-sep-1",
			OperatorPrincipal:   "local:operator",
			HostRuntime:         contract.RuntimeCodex,
			DriverHooksWired:    true,
			WiredDriverRuntimes: []contract.RuntimeKind{contract.RuntimeClaude, contract.RuntimeCodex, contract.RuntimeCursor, contract.RuntimeOpenCode, contract.RuntimeAntigravity},
			OperatorCaps:        contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
			ParentLimits:        contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
			EnforcementMode:     contract.EnforcementProcessGroupBounded,
			HostOS:              runtime.GOOS,
			AllowPGIDFallback:   true,
			PermittedWorkspaceRoots: []string{wsDir},
			Clock:               clk,
			BrokerConfig: buildbroker.Config{
				TreeHashProvider: func(context.Context, string) (string, string, error) {
					return "commit-sep", strings.Repeat("5", 64), nil
				},
				PkgClosureProvider: func(context.Context, string, []string) (string, error) {
					return strings.Repeat("6", 64), nil
				},
			},
			OnDecision: func(_ string, _ evidence.TurnDetail) {
				decisions.Add(1)
			},
		})
		if err != nil {
			t.Fatalf("Start managed compute: %v", err)
		}
		defer func() { _ = stack.Close(context.Background()) }()

		if !rep.ReasoningActive || !rep.ManagedComputeEnrolled || !stack.ManagedComputeEnrolled() {
			t.Fatalf("expected managed compute + reasoning active: %+v", rep)
		}
		// Approved exchange safeguard preserved: absent exchange config -> AllowsExchangeServe=false.
		if rep.AllowsExchange || stack.AllowsExchangeServe() {
			t.Fatalf("managed compute without disjoint exchange config must keep AllowsExchangeServe=false")
		}

		swSnap, err := sm.InitSwarm(ctx, swarm.InitSwarmRequest{
			Title:             "Managed Separation Swarm",
			GoalPurpose:       "Prove model turns never consume compute grants and authorized broker runs consume one grant",
			CoordinatorConvID: "conv-sep-coord",
		})
		if err != nil {
			t.Fatalf("InitSwarm: %v", err)
		}

		// Deliver real driver turns + exact duplicate replay concurrently:
		// must produce decisions, suppress duplicates, and issue ZERO compute grants!
		id := cogito.StreamIdentity{
			Runtime:     contract.RuntimeCodex,
			Source:      contract.SourceDriver,
			Mode:        cogito.ModeDriver,
			SwarmID:     swSnap.SwarmID,
			RootSwarmID: swSnap.SwarmID,
			MemberName:  "worker-codex",
			MemberRole:  contract.RoleWorker,
		}
		rawEv := cogito.CodexRawEvent{
			RawMetadata: cogito.RawMetadata{
				NativeEventID: "codex-sep-dup-1",
				LogicalTurnID: "turn-codex-1",
				ObservedAtUTC: clk.NowUTC(),
				BootElapsed:   clk.BootElapsed(),
				Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
			},
			Method:     "turn/completed",
			TurnStatus: "completed",
		}
		var dupWG sync.WaitGroup
		dupErrs := make([]error, 4)
		for i := 0; i < 4; i++ {
			dupWG.Add(1)
			go func(idx int) {
				defer dupWG.Done()
				_, _, dupErrs[idx] = stack.ObserveDriverEvent(ctx, id, rawEv)
			}(i)
		}
		dupWG.Wait()
		for i, e := range dupErrs {
			if e != nil {
				t.Fatalf("concurrent duplicate ObserveDriverEvent[%d]: %v", i, e)
			}
		}

		if got := stack.BrokerAdapter().Stats().GrantsIssued; got != 0 {
			t.Fatalf("model driver turns must consume 0 local compute grants, got %d", got)
		}
		if decisions.Load() == 0 {
			t.Fatalf("expected model driver turns to produce decisions")
		}

		// Unauthenticated BuildBroker call MUST fail closed with 0 grants.
		_, err = stack.Broker().Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "version"},
		})
		if !errors.Is(err, contract.ErrAuthorityDenied) && !errors.Is(err, brokeradapter.ErrAuthFailed) {
			t.Fatalf("unauthenticated broker.Run: got %v, want authority denied", err)
		}
		if got := stack.BrokerAdapter().Stats().GrantsIssued; got != 0 {
			t.Fatalf("rejected unauthenticated broker call must issue 0 grants, got %d", got)
		}

		// Authorized BuildBroker execution + cached repeat must issue exactly 1 grant total.
		validMeta := map[string]string{
			brokeradapter.MetaAuthKind:     string(contract.AuthBoundedLocalRun),
			brokeradapter.MetaLocalRunID:   "run-sep-1",
			brokeradapter.MetaAuthorizedBy: "local:operator",
			brokeradapter.MetaRunExpiresAt: clk.NowUTC().Add(time.Hour).Format(time.RFC3339Nano),
			brokeradapter.MetaRootSwarmID:  swSnap.SwarmID,
		}
		res1, err := stack.Broker().Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "version"},
			CallerMeta:   validMeta,
		})
		if err != nil || res1.Receipt.ExitCode != 0 {
			t.Fatalf("authorized broker.Run #1: res=%+v err=%v", res1, err)
		}
		res2, err := stack.Broker().Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: wsDir,
			Argv:         []string{"go", "version"},
			CallerMeta:   validMeta,
		})
		if err != nil || !res2.CacheHit {
			t.Fatalf("cached broker.Run #2: cacheHit=%v err=%v", res2.CacheHit, err)
		}

		diag, err := stack.Diagnostics(ctx)
		if err != nil {
			t.Fatalf("Diagnostics: %v", err)
		}
		if diag.AdapterStats.GrantsIssued != 1 {
			t.Fatalf("expected exactly 1 compute grant across 1 authorized run + 1 cache hit + 4 model turns, got %d", diag.AdapterStats.GrantsIssued)
		}
		if diag.TurnLoopStats.DuplicatesSuppressed < 3 {
			t.Fatalf("expected >=3 suppressed duplicate driver events, got %+v", diag.TurnLoopStats)
		}
		if diag.TurnLoopStats.ExtraInferenceCalls != 0 {
			t.Fatalf("ExtraInferenceCalls=%d, want 0", diag.TurnLoopStats.ExtraInferenceCalls)
		}
		if len(diag.RoleCoverageMatrix) != 19 {
			t.Fatalf("expected 19 RoleCoverageMatrix entries, got %d", len(diag.RoleCoverageMatrix))
		}
	})
}

func TestReasoningOnlyVisibilityBoundaryFaultsAndRecovery(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	clk := testClock(t)
	sm := testSwarmManager(t, dataDir)

	// Interruption strictly BEFORE EnableTurnLoop becomes visible.
	_, _, err := Start(ctx, sm, Config{
		ReasoningOnly:    true,
		DataDir:          dataDir,
		HostRuntime:      contract.RuntimeCursor,
		DriverHooksWired: true,
		Clock:            clk,
		StartFaults: &StartFaultHooks{
			BeforeCutover: func(context.Context) error { return ErrStartupFaultInjected },
		},
	})
	if !errors.Is(err, ErrStartupFaultInjected) {
		t.Fatalf("BeforeCutover fault: got %v, want ErrStartupFaultInjected", err)
	}
	if sm.TurnLoop() != nil {
		t.Fatalf("BeforeCutover interruption must leave TurnLoop nil")
	}

	// Interruption strictly AFTER EnableTurnLoop and BEFORE Stack becomes visible.
	_, _, err = Start(ctx, sm, Config{
		ReasoningOnly:    true,
		DataDir:          dataDir,
		HostRuntime:      contract.RuntimeCursor,
		DriverHooksWired: true,
		Clock:            clk,
		StartFaults: &StartFaultHooks{
			AfterTurnLoopBeforeVisible: func(context.Context) error { return ErrStartupFaultInjected },
		},
	})
	if !errors.Is(err, ErrStartupFaultInjected) {
		t.Fatalf("AfterTurnLoopBeforeVisible fault: got %v, want ErrStartupFaultInjected", err)
	}
	if sm.TurnLoop() != nil {
		t.Fatalf("AfterTurnLoopBeforeVisible rollback must detach TurnLoop from Manager")
	}

	// Clean recovery Start leaves one consistent reasoning-only state.
	stack, rep, err := Start(ctx, sm, Config{
		ReasoningOnly:    true,
		DataDir:          dataDir,
		HostRuntime:      contract.RuntimeCursor,
		DriverHooksWired: true,
		Clock:            clk,
	})
	if err != nil {
		t.Fatalf("recovery Start: %v", err)
	}
	defer func() { _ = stack.Close(context.Background()) }()
	if !rep.ReasoningActive || rep.ManagedComputeEnrolled || !rep.DriverHooksWired || sm.TurnLoop() == nil {
		t.Fatalf("unexpected recovered reasoning-only state: %+v", rep)
	}
}

func TestConfigFromEnv_MutualExclusionMatchesDirectValidation(t *testing.T) {
	dataDir := t.TempDir()
	wsDir := t.TempDir()

	// 1. Simultaneous NECTERE_TURNLOOP_ENABLE and NECTERE_TURNLOOP_REASONING_ENABLE
	//    must fail closed with ErrInvalidConfig BEFORE envelope resolution,
	//    both without and with explicit resource limits, with zero enrollment.
	conflictCases := []struct {
		name    string
		env     map[string]string
		wantErr error
	}{
		{
			name: "both_true_without_limits_rejects_before_envelope",
			env: map[string]string{
				EnvEnable:          "1",
				EnvReasoningEnable: "1",
			},
			wantErr: ErrInvalidConfig,
		},
		{
			name: "both_true_mixed_case_whitespace_without_limits",
			env: map[string]string{
				EnvEnable:          "  TRUE\t",
				EnvReasoningEnable: " On ",
			},
			wantErr: ErrInvalidConfig,
		},
		{
			name: "both_true_with_full_managed_limits_no_enrollment",
			env: map[string]string{
				EnvEnable:            "1",
				EnvReasoningEnable:   "true",
				EnvCPUMilli:          "4000",
				EnvMemoryMiB:         "4096",
				EnvParentCPUMilli:    "8000",
				EnvParentMemoryMiB:   "8192",
				EnvWorkspaces:        wsDir,
				EnvEnforcementMode:   string(contract.EnforcementProcessGroupBounded),
				EnvAllowPGIDFallback: "true",
			},
			wantErr: ErrInvalidConfig,
		},
		{
			name: "both_true_with_invalid_limits_still_rejects_mutual_exclusion_first",
			env: map[string]string{
				EnvEnable:          "yes",
				EnvReasoningEnable: "yes",
				EnvCPUMilli:        "not-a-number",
				EnvMemoryMiB:       "-1",
			},
			wantErr: ErrInvalidConfig,
		},
		{
			name: "both_true_plus_shadow_mode_keeps_shadow_precedence",
			env: map[string]string{
				EnvEnable:          "1",
				EnvReasoningEnable: "1",
				EnvShadowMode:      "true",
			},
			wantErr: ErrShadowModeForbidden,
		},
	}

	for _, tc := range conflictCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := ConfigFromEnv(EnvOptions{
				DataDir:          dataDir,
				HostKind:         "claude-cli",
				RunnerID:         "runner-conflict",
				DriverHooksWired: true,
				Getenv:           func(k string) string { return tc.env[k] },
			})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ConfigFromEnv(%s): got err=%v, want %v", tc.name, err, tc.wantErr)
			}
			if tc.wantErr == ErrInvalidConfig && errors.Is(err, contract.ErrUnboundedEnvelope) {
				t.Fatalf("ConfigFromEnv(%s) fell through to envelope resolution: %v", tc.name, err)
			}
			if cfg.Enabled || cfg.ReasoningOnly || cfg.Active() || cfg.ManagedComputeEnrolled() {
				t.Fatalf("ConfigFromEnv(%s) must return inactive zero Config, got %+v", tc.name, cfg)
			}
			if _, statErr := os.Stat(filepath.Join(dataDir, "turnloop")); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("rejected ConfigFromEnv must not create turnloop dir on disk (stat=%v)", statErr)
			}
		})
	}

	// Parity with direct Validate on Config{Enabled: true, ReasoningOnly: true, ShadowMode: true}.
	if _, _, err := Validate(Config{
		Enabled:       true,
		ReasoningOnly: true,
		ShadowMode:    true,
		DataDir:       dataDir,
	}); !errors.Is(err, ErrShadowModeForbidden) {
		t.Fatalf("Validate(both+shadow): got %v, want ErrShadowModeForbidden", err)
	}

	// 2. Preserve disabled, reasoning-only, and managed-only postures.
	t.Run("disabled_explicit_false_preserved", func(t *testing.T) {
		cfg, err := ConfigFromEnv(EnvOptions{
			DataDir: dataDir,
			Getenv: func(k string) string {
				if k == EnvEnable || k == EnvReasoningEnable {
					return "false"
				}
				return ""
			},
		})
		if err != nil {
			t.Fatalf("ConfigFromEnv(disabled): %v", err)
		}
		if cfg.Enabled || cfg.ReasoningOnly || cfg.Active() || cfg.ManagedComputeEnrolled() {
			t.Fatalf("unexpected disabled cfg: %+v", cfg)
		}
		if _, _, err := Validate(cfg); !errors.Is(err, ErrDisabled) {
			t.Fatalf("Validate(disabled): got %v, want ErrDisabled", err)
		}
	})

	t.Run("reasoning_only_with_enable_false_preserved", func(t *testing.T) {
		cfg, err := ConfigFromEnv(EnvOptions{
			DataDir:          dataDir,
			HostKind:         "openai-codex",
			DriverHooksWired: true,
			Getenv: func(k string) string {
				switch k {
				case EnvEnable:
					return "0"
				case EnvReasoningEnable:
					return "1"
				default:
					return ""
				}
			},
		})
		if err != nil {
			t.Fatalf("ConfigFromEnv(reasoning-only): %v", err)
		}
		if cfg.Enabled || !cfg.ReasoningOnly || !cfg.Active() || cfg.ManagedComputeEnrolled() {
			t.Fatalf("unexpected reasoning-only cfg: %+v", cfg)
		}
		if _, _, err := Validate(cfg); err != nil {
			t.Fatalf("Validate(reasoning-only): %v", err)
		}
	})

	t.Run("managed_only_with_reasoning_false_preserved", func(t *testing.T) {
		env := map[string]string{
			EnvEnable:            "1",
			EnvReasoningEnable:   "false",
			EnvCPUMilli:          "2000",
			EnvMemoryMiB:         "2048",
			EnvParentCPUMilli:    "4000",
			EnvParentMemoryMiB:   "4096",
			EnvWorkspaces:        wsDir,
			EnvEnforcementMode:   string(contract.EnforcementProcessGroupBounded),
			EnvAllowPGIDFallback: "true",
		}
		cfg, err := ConfigFromEnv(EnvOptions{
			DataDir:          dataDir,
			HostKind:         "cursor-agent",
			DriverHooksWired: true,
			Getenv:           func(k string) string { return env[k] },
		})
		if err != nil {
			t.Fatalf("ConfigFromEnv(managed-only): %v", err)
		}
		if !cfg.Enabled || cfg.ReasoningOnly || !cfg.Active() || !cfg.ManagedComputeEnrolled() {
			t.Fatalf("unexpected managed-only cfg: %+v", cfg)
		}
		if _, _, err := Validate(cfg); err != nil {
			t.Fatalf("Validate(managed-only): %v", err)
		}
	})

	// 3. Recovery after rejected dual-flag parse converges cleanly to reasoning-only.
	t.Run("recovery_after_dual_flag_rejection_leaves_consistent_state", func(t *testing.T) {
		ctx := context.Background()
		clk := testClock(t)
		recDir := t.TempDir()
		sm := testSwarmManager(t, recDir)

		_, err := ConfigFromEnv(EnvOptions{
			DataDir:          recDir,
			HostKind:         "claude-cli",
			DriverHooksWired: true,
			Getenv: func(k string) string {
				if k == EnvEnable || k == EnvReasoningEnable {
					return "1"
				}
				return ""
			},
		})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig on dual flags, got %v", err)
		}

		cfg, err := ConfigFromEnv(EnvOptions{
			DataDir:          recDir,
			HostKind:         "claude-cli",
			DriverHooksWired: true,
			Getenv: func(k string) string {
				if k == EnvReasoningEnable {
					return "1"
				}
				return ""
			},
		})
		if err != nil {
			t.Fatalf("recovery ConfigFromEnv: %v", err)
		}
		cfg.Clock = clk
		stack, rep, err := Start(ctx, sm, cfg)
		if err != nil {
			t.Fatalf("recovery Start: %v", err)
		}
		defer func() { _ = stack.Close(context.Background()) }()
		if !rep.ReasoningActive || rep.ManagedComputeEnrolled || rep.HostRuntime != contract.RuntimeClaude || !rep.DriverHooksWired {
			t.Fatalf("unexpected recovery StartReport: %+v", rep)
		}
		if _, statErr := os.Stat(filepath.Join(recDir, "turnloop", "commons.sqlite")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("reasoning-only recovery must not create commons.sqlite (stat=%v)", statErr)
		}
	})
}

func TestDriverAliasParityAndUnsupportedHosts(t *testing.T) {
	ctx := context.Background()
	clk := testClock(t)

	// 1. All five harness-registry aliases plus whitespace/case variants resolve
	//    to their exact RuntimeKind and full ModeDriver worker/verifier coverage.
	aliasSpecs := []struct {
		alias      string
		variants   []string
		wantRT     contract.RuntimeKind
		fullCover  bool
	}{
		{
			alias:     "claude-cli",
			variants:  []string{"claude-cli", "  Claude-CLI\t", "CLAUDE-CLI", "claude-code", "claude_code", "claude"},
			wantRT:    contract.RuntimeClaude,
			fullCover: true,
		},
		{
			alias:     "openai-codex",
			variants:  []string{"openai-codex", "\n OpenAI-Codex ", "OPENAI-CODEX", "codex"},
			wantRT:    contract.RuntimeCodex,
			fullCover: true,
		},
		{
			alias:     "cursor-cli",
			variants:  []string{"cursor-cli", "  Cursor-CLI ", "CURSOR-CLI", "cursor"},
			wantRT:    contract.RuntimeCursor,
			fullCover: true,
		},
		{
			alias:     "cursor-agent",
			variants:  []string{"cursor-agent", "\tCursor-Agent ", "CURSOR-AGENT"},
			wantRT:    contract.RuntimeCursor,
			fullCover: true,
		},
		{
			alias:     "opencode-cli",
			variants:  []string{"opencode-cli", " OpenCode-CLI ", "OPENCODE-CLI", "opencode"},
			wantRT:    contract.RuntimeOpenCode,
			fullCover: true,
		},
		{
			alias:     "agy",
			variants:  []string{"agy", " AGY ", "antigravity"},
			wantRT:    contract.RuntimeAntigravity,
			fullCover: false,
		},
	}

	wsDir := t.TempDir()
	for _, sp := range aliasSpecs {
		t.Run("alias_"+sp.alias, func(t *testing.T) {
			for _, raw := range sp.variants {
				gotRT, ok := ParseRuntimeKind(raw)
				if !ok || gotRT != sp.wantRT {
					t.Fatalf("ParseRuntimeKind(%q) = (%q, %v), want (%q, true)", raw, gotRT, ok, sp.wantRT)
				}
				if hrt := HostKindToRuntime(raw); hrt != sp.wantRT {
					t.Fatalf("HostKindToRuntime(%q) = %q, want %q", raw, hrt, sp.wantRT)
				}

				// Managed-only ConfigFromEnv preserves alias runtime + wiring.
				managedEnv := map[string]string{
					EnvEnable:            "1",
					EnvCPUMilli:          "2000",
					EnvMemoryMiB:         "2048",
					EnvParentCPUMilli:    "4000",
					EnvParentMemoryMiB:   "4096",
					EnvWorkspaces:        wsDir,
					EnvEnforcementMode:   string(contract.EnforcementProcessGroupBounded),
					EnvAllowPGIDFallback: "true",
				}
				mcfg, err := ConfigFromEnv(EnvOptions{
					DataDir:          t.TempDir(),
					HostKind:         raw,
					DriverHooksWired: true,
					Getenv:           func(k string) string { return managedEnv[k] },
				})
				if err != nil {
					t.Fatalf("ConfigFromEnv(managed, %q): %v", raw, err)
				}
				if mcfg.HostRuntime != sp.wantRT || !mcfg.DriverHooksWired || len(mcfg.WiredDriverRuntimes) != 1 || mcfg.WiredDriverRuntimes[0] != sp.wantRT {
					t.Fatalf("ConfigFromEnv(managed, %q) wiring mismatch: %+v", raw, mcfg)
				}
			}

			// Start live reasoning-only Stack using mixed-case+whitespace alias variant.
			mixed := sp.variants[1]
			dataDir := t.TempDir()
			sm := testSwarmManager(t, dataDir)
			cfg, err := ConfigFromEnv(EnvOptions{
				DataDir:          dataDir,
				HostKind:         mixed,
				DriverHooksWired: true,
				Getenv: func(k string) string {
					if k == EnvReasoningEnable {
						return "1"
					}
					return ""
				},
			})
			if err != nil {
				t.Fatalf("ConfigFromEnv(reasoning, %q): %v", mixed, err)
			}
			cfg.Clock = clk
			stack, rep, err := Start(ctx, sm, cfg)
			if err != nil {
				t.Fatalf("Start(%q): %v", mixed, err)
			}
			defer func() { _ = stack.Close(context.Background()) }()

			if rep.HostRuntime != sp.wantRT || !rep.DriverHooksWired || len(rep.WiredDriverRuntimes) != 1 || rep.WiredDriverRuntimes[0] != sp.wantRT {
				t.Fatalf("StartReport(%q) mismatch: %+v", mixed, rep)
			}
			diag, err := stack.Diagnostics(ctx)
			if err != nil {
				t.Fatalf("Diagnostics(%q): %v", mixed, err)
			}
			byKey := indexCoverageByKey(diag.RoleCoverageMatrix)
			for _, role := range []contract.MemberRole{contract.RoleWorker, contract.RoleVerifier} {
				entry := byKey[string(sp.wantRT)+"|"+string(role)]
				if entry.AdapterMode != cogito.ModeDriver {
					t.Fatalf("(%s, %s) from %q expected ModeDriver, got %+v", sp.wantRT, role, mixed, entry)
				}
				if sp.fullCover {
					if entry.Status.CoverageGap || !entry.Status.SupportsFailure || !cogito.IsFullTurnCovered(entry.Status) {
						t.Fatalf("(%s, %s) from %q expected full coverage, got %+v", sp.wantRT, role, mixed, entry)
					}
				} else {
					if entry.Status.SupportsFailure || !entry.Status.CoverageGap {
						t.Fatalf("(%s, %s) from %q must preserve Antigravity failure gap, got %+v", sp.wantRT, role, mixed, entry)
					}
				}
			}
			coord := byKey[string(sp.wantRT)+"|coordinator"]
			if sp.wantRT == contract.RuntimeOpenCode {
				if coord.AdapterMode != cogito.ModeHookInteractive || coord.Status.CoverageGap {
					t.Fatalf("(opencode, coordinator) from %q expected full ModeHookInteractive coverage, got %+v", mixed, coord)
				}
			} else if coord.AdapterMode != cogito.ModeHookInteractive || !coord.Status.CoverageGap {
				t.Fatalf("(%s, coordinator) from %q must stay CoverageGap=true, got %+v", sp.wantRT, mixed, coord)
			}
		})
	}

	// 2. Concurrent parsing + ConfigFromEnv race check across all five aliases.
	t.Run("concurrent_alias_parsing_race_safe", func(t *testing.T) {
		inputs := []struct {
			raw  string
			want contract.RuntimeKind
		}{
			{"  Claude-CLI ", contract.RuntimeClaude},
			{" OpenAI-Codex ", contract.RuntimeCodex},
			{" CURSOR-CLI ", contract.RuntimeCursor},
			{" Cursor-Agent ", contract.RuntimeCursor},
			{" opencode-cli ", contract.RuntimeOpenCode},
		}
		var wg sync.WaitGroup
		errCh := make(chan error, len(inputs)*8)
		for i := 0; i < 8; i++ {
			for _, in := range inputs {
				wg.Add(1)
				go func(raw string, want contract.RuntimeKind) {
					defer wg.Done()
					rt, ok := ParseRuntimeKind(raw)
					if !ok || rt != want {
						errCh <- errors.New("alias parse mismatch for " + raw)
						return
					}
					cfg, err := ConfigFromEnv(EnvOptions{
						DataDir:          wsDir,
						HostKind:         raw,
						DriverHooksWired: true,
						Getenv: func(k string) string {
							if k == EnvReasoningEnable {
								return "1"
							}
							return ""
						},
					})
					if err != nil || cfg.HostRuntime != want || !cfg.DriverHooksWired {
						errCh <- errors.New("ConfigFromEnv alias mismatch for " + raw)
					}
				}(in.raw, in.want)
			}
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
	})

	// 3. VertexMaaS aliases now resolve to RuntimeVertexMaaS (wired ModeDriver
	//    for spawned worker/verifier; honest CoverageGap=true for headless
	//    interactive hooks), while unrecognized/meta hosts stay unwired.
	t.Run("vertexmaas_wired_and_unsupported_hosts_honest_gap", func(t *testing.T) {
		for _, raw := range []string{"vertex-maas", "vertexmaas", "vertex_maas", "vertex-ai-maas", "  Vertex-MaaS "} {
			if rt, ok := ParseRuntimeKind(raw); !ok || rt != contract.RuntimeVertexMaaS {
				t.Fatalf("ParseRuntimeKind(%q) = (%q, %v), want (vertexmaas, true)", raw, rt, ok)
			}
		}
		for _, role := range []contract.MemberRole{contract.RoleWorker, contract.RoleVerifier} {
			st := cogito.HonestCoverageStatus(contract.RuntimeVertexMaaS, role, cogito.ModeDriver)
			if !cogito.IsFullTurnCovered(st) {
				t.Fatalf("VertexMaaS (%s, ModeDriver) expected full coverage, got %+v", role, st)
			}
		}
		for _, role := range []contract.MemberRole{contract.RoleCoordinator, contract.RoleWorker, contract.RoleVerifier} {
			for _, mode := range []cogito.AdapterMode{cogito.ModeHookInteractive, cogito.ModeSpawnedWorkerBearerBypass} {
				st := cogito.HonestCoverageStatus(contract.RuntimeVertexMaaS, role, mode)
				if !st.CoverageGap || st.GapReason != contract.ReasonCoverageGap ||
					st.SupportsPreTurn || st.SupportsPostTurn || st.SupportsFailure || st.SupportsCancel {
					t.Fatalf("VertexMaaS (%s, %s) must report honest full CoverageGap, got %+v", role, mode, st)
				}
			}
		}

		unsupported := []string{
			"agent-plugins",
			"auto",
			"default",
			"",
			"unknown-custom-host",
		}
		for _, raw := range unsupported {
			if rt, ok := ParseRuntimeKind(raw); ok || rt != "" {
				t.Fatalf("ParseRuntimeKind(%q) = (%q, %v), want (\"\", false)", raw, rt, ok)
			}
			cfg, err := ConfigFromEnv(EnvOptions{
				DataDir:          t.TempDir(),
				HostKind:         raw,
				DriverHooksWired: true,
				Getenv: func(k string) string {
					if k == EnvReasoningEnable {
						return "1"
					}
					return ""
				},
			})
			if err != nil {
				t.Fatalf("ConfigFromEnv(unsupported %q): %v", raw, err)
			}
			if cfg.DriverHooksWired || len(cfg.WiredDriverRuntimes) != 0 {
				t.Fatalf("unsupported host %q must never fabricate DriverHooksWired=true, got %+v", raw, cfg)
			}
		}
	})
}
