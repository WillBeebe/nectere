package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/admission"
	turnloopbootstrap "github.com/WillBeebe/nectere/v2/internal/turnloop/bootstrap"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

type dagRunnerStrictLinuxFakeBackend struct{}

func (dagRunnerStrictLinuxFakeBackend) Mode() contract.EnforcementMode {
	return contract.EnforcementCgroupV2SystemdBwrap
}
func (dagRunnerStrictLinuxFakeBackend) HostOS() string { return "linux" }
func (dagRunnerStrictLinuxFakeBackend) VerifyControls(context.Context, contract.ComputeGrant, *supervisor.WorkloadPayload) error {
	return nil
}
func (dagRunnerStrictLinuxFakeBackend) Execute(context.Context, contract.PreparedScope, contract.StartAuthorization, supervisor.WorkloadPayload) (supervisor.ExecutionOutcome, error) {
	return supervisor.ExecutionOutcome{}, nil
}
func (dagRunnerStrictLinuxFakeBackend) Drain(_ context.Context, scopeName string) (supervisor.ScopeProbe, error) {
	return supervisor.ScopeProbe{ScopeName: scopeName, Active: false, Verification: string(contract.EnforcementCgroupV2SystemdBwrap)}, nil
}
func (dagRunnerStrictLinuxFakeBackend) Inspect(_ context.Context, scopeName string) (supervisor.ScopeProbe, error) {
	return supervisor.ScopeProbe{ScopeName: scopeName, Active: false, Verification: string(contract.EnforcementCgroupV2SystemdBwrap)}, nil
}
func (dagRunnerStrictLinuxFakeBackend) Enumerate(context.Context) ([]supervisor.ScopeProbe, error) {
	return nil, nil
}
func (dagRunnerStrictLinuxFakeBackend) ReadUsage(context.Context, string) contract.ObservedResourceUsage {
	return contract.ObservedResourceUsage{Known: false}
}

func assertExchangeStateDirClean(t *testing.T, exStateDir string) {
	t.Helper()
	for _, forbidden := range []string{"provider.sqlite", "compute.sock"} {
		if _, err := os.Stat(filepath.Join(exStateDir, forbidden)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("forbidden exchange artifact %s exists in %q (statErr=%v)", forbidden, exStateDir, err)
		}
	}
	entries, err := os.ReadDir(exStateDir)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		t.Fatalf("ReadDir(%q): %v", exStateDir, err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected %q empty (zero provider/DB/socket files), found %d entries", exStateDir, len(entries))
	}
}

func TestDagRunnerExchangeGuard_UnmanagedAndUnconfiguredPathsPreserved(t *testing.T) {
	ctx := context.Background()
	writeExCfg := makeDagRunnerExchangeConfigs(t)

	t.Run("explicitly_disabled_unconfigured_exchange_never_starts_serve", func(t *testing.T) {
		dataDir := t.TempDir()
		for _, rawPath := range []string{"", "   \t  "} {
			envMap := map[string]string{
				turnloopbootstrap.EnvEnable: "0",
				exchange.ConfigEnv:          rawPath,
			}
			cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-unmanaged-empty", func(k string) string { return envMap[k] })
			if err != nil {
				t.Fatalf("loadDagRunnerTurnLoopConfig: %v", err)
			}
			if cfg.Enabled {
				t.Fatalf("expected TurnLoop disabled when NECTERE_TURNLOOP_ENABLE=0")
			}

			sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
			if err != nil {
				t.Fatalf("swarm.NewManager: %v", err)
			}
			stack, _, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
			sm.Close()
			if err != nil || stack != nil {
				t.Fatalf("expected nil stack when disabled, got stack=%v err=%v", stack, err)
			}
			if !canStartDagRunnerExchangeServe(stack) {
				t.Fatalf("unmanaged nil stack must preserve legacy exchange gate")
			}

			lc := newComlinkLifecycle()
			lc.finishBoot()
			var calls atomic.Int32
			started := maybeStartDagRunnerExchangeServe(lc, nil, rawPath, stack, func(context.Context, *comlinkbridge.Bridge, string) error {
				calls.Add(1)
				return nil
			})
			lc.closeBridge()
			if started || lc.computeDone != nil || calls.Load() != 0 {
				t.Fatalf("unconfigured path=%q must not start Serve (started=%v computeDone=%v calls=%d)", rawPath, started, lc.computeDone != nil, calls.Load())
			}
		}
	})

	t.Run("unmanaged_configured_exchange_preserves_legacy_launch_and_clean_shutdown", func(t *testing.T) {
		dataDir := t.TempDir()
		exStateDir := filepath.Join(t.TempDir(), "unmanaged-ex-state")
		exPath := writeExCfg(true, 2000, 2048, exStateDir)

		envMap := map[string]string{
			turnloopbootstrap.EnvEnable: "false",
			exchange.ConfigEnv:          exPath,
		}
		cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-unmanaged-cfg", func(k string) string { return envMap[k] })
		if err != nil || cfg.Enabled {
			t.Fatalf("expected disabled TurnLoop config, got enabled=%v err=%v", cfg.Enabled, err)
		}

		sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
		if err != nil {
			t.Fatalf("swarm.NewManager: %v", err)
		}
		defer sm.Close()

		stack, _, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
		if err != nil || stack != nil {
			t.Fatalf("expected nil stack on unmanaged path, got stack=%v err=%v", stack, err)
		}
		if !canStartDagRunnerExchangeServe(stack) {
			t.Fatalf("unmanaged path must preserve exchange serve eligibility")
		}

		lc := newComlinkLifecycle()
		lc.finishBoot()
		entered := make(chan string, 1)
		var calls atomic.Int32
		started := maybeStartDagRunnerExchangeServe(lc, nil, exPath, stack, func(runCtx context.Context, _ *comlinkbridge.Bridge, p string) error {
			calls.Add(1)
			entered <- p
			<-runCtx.Done()
			return runCtx.Err()
		})
		if !started || lc.computeDone == nil {
			t.Fatalf("unmanaged configured exchange must invoke serveFn (started=%v computeDone=%v)", started, lc.computeDone != nil)
		}
		select {
		case gotPath := <-entered:
			if gotPath != exPath {
				t.Fatalf("serveFn path=%q, want %q", gotPath, exPath)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for unmanaged serveFn start")
		}

		// closeBridge cancels lc.ctx and blocks until lc.computeDone closes.
		closed := make(chan struct{})
		go func() {
			lc.closeBridge()
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(3 * time.Second):
			t.Fatalf("closeBridge did not drain computeDone cleanly")
		}
		if calls.Load() != 1 {
			t.Fatalf("expected exactly 1 serveFn call, got %d", calls.Load())
		}
		// Fake serveFn never starts live service or creates files.
		assertExchangeStateDirClean(t, exStateDir)
	})
}

func TestDagRunnerExchangeGuard_ManagedPolicyMatrixThroughDaemonGate(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix PGID backend integration test")
	}
	ctx := context.Background()
	clk, err := supervisor.NewExplicitBootClock("boot-dag-runner-ex-guard-matrix", time.Now().UTC().Add(-time.Hour))
	if err != nil {
		t.Fatalf("NewExplicitBootClock: %v", err)
	}
	writeExCfg := makeDagRunnerExchangeConfigs(t)

	pgidEnv := func(wsDir string, extra map[string]string) func(string) string {
		m := map[string]string{
			turnloopbootstrap.EnvEnable:            "1",
			turnloopbootstrap.EnvPoolID:            "pool-dag-ex-policy",
			turnloopbootstrap.EnvPoolIncarnation:   "inc-dag-ex-policy-1",
			turnloopbootstrap.EnvCPUMilli:          "4000",
			turnloopbootstrap.EnvMemoryMiB:         "4096",
			turnloopbootstrap.EnvParentCPUMilli:    "8000",
			turnloopbootstrap.EnvParentMemoryMiB:   "8192",
			turnloopbootstrap.EnvEnforcementMode:   string(contract.EnforcementProcessGroupBounded),
			turnloopbootstrap.EnvAllowPGIDFallback: "true",
			turnloopbootstrap.EnvWorkspaces:        wsDir,
			turnloopbootstrap.EnvOperatorPrincipal: "local:dag-runner-test",
		}
		for k, v := range extra {
			m[k] = v
		}
		return func(k string) string { return m[k] }
	}

	t.Run("absent_or_whitespace_exchange_blocks_even_with_opt_in_and_drifted_path", func(t *testing.T) {
		driftedStateDir := filepath.Join(t.TempDir(), "drifted-ex-state")
		driftedPath := writeExCfg(false, 2000, 2048, driftedStateDir)

		for _, envPath := range []string{"", "   \t "} {
			dataDir := t.TempDir()
			wsDir := t.TempDir()
			sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
			if err != nil {
				t.Fatalf("swarm.NewManager: %v", err)
			}
			cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-absent", pgidEnv(wsDir, map[string]string{
				turnloopbootstrap.EnvAllowDisjointExchange: "true",
				exchange.ConfigEnv:                         envPath,
			}))
			if err != nil {
				sm.Close()
				t.Fatalf("loadDagRunnerTurnLoopConfig(envPath=%q): %v", envPath, err)
			}
			cfg.Clock = clk
			stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
			if err != nil {
				sm.Close()
				t.Fatalf("startDagRunnerTurnLoop(envPath=%q): %v", envPath, err)
			}

			if rep.AllowsExchange || canStartDagRunnerExchangeServe(stack) {
				closeDagRunnerTurnLoop(stack, 5*time.Second)
				sm.Close()
				t.Fatalf("absent path=%q must disallow exchange serve", envPath)
			}

			lc := newComlinkLifecycle()
			lc.finishBoot()
			var calls atomic.Int32
			// Even if the process env later drifted to a non-empty config path,
			// the managed stack gate still refuses launch fail-closed.
			started := maybeStartDagRunnerExchangeServe(lc, nil, driftedPath, stack, func(context.Context, *comlinkbridge.Bridge, string) error {
				calls.Add(1)
				return nil
			})
			lc.closeBridge()
			closeDagRunnerTurnLoop(stack, 5*time.Second)
			sm.Close()

			if started || lc.computeDone != nil || calls.Load() != 0 {
				t.Fatalf("absent path=%q must never launch Serve even on drifted path (started=%v calls=%d)", envPath, started, calls.Load())
			}
			assertExchangeStateDirClean(t, driftedStateDir)
		}
	})

	t.Run("disabled_exchange_blocks_serve_across_pgid_optin_and_strict_linux", func(t *testing.T) {
		subcases := []struct {
			name         string
			strictLinux  bool
			allowDisjEnv string
		}{
			{name: "pgid_default", strictLinux: false, allowDisjEnv: ""},
			{name: "pgid_with_allow_disjoint_true", strictLinux: false, allowDisjEnv: "true"},
			{name: "strict_linux_systemd_bwrap", strictLinux: true, allowDisjEnv: "true"},
		}

		for _, sc := range subcases {
			t.Run(sc.name, func(t *testing.T) {
				if sc.strictLinux && runtime.GOOS != "linux" {
					t.Skip("linux-only strict systemd fixture")
				}
				dataDir := t.TempDir()
				wsDir := t.TempDir()
				exStateDir := filepath.Join(t.TempDir(), "disabled-state")
				disabledPath := writeExCfg(false, 2000, 2048, exStateDir)

				sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
				if err != nil {
					t.Fatalf("swarm.NewManager: %v", err)
				}
				defer sm.Close()

				extra := map[string]string{exchange.ConfigEnv: disabledPath}
				if sc.allowDisjEnv != "" {
					extra[turnloopbootstrap.EnvAllowDisjointExchange] = sc.allowDisjEnv
				}
				if sc.strictLinux {
					extra[turnloopbootstrap.EnvEnforcementMode] = string(contract.EnforcementCgroupV2SystemdBwrap)
					extra[turnloopbootstrap.EnvAllowPGIDFallback] = "false"
				}

				cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-disabled", pgidEnv(wsDir, extra))
				if err != nil {
					t.Fatalf("loadDagRunnerTurnLoopConfig: %v", err)
				}
				cfg.Clock = clk
				if sc.strictLinux {
					cfg.HostOS = "linux"
					cfg.Backend = dagRunnerStrictLinuxFakeBackend{}
				}

				stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
				if err != nil {
					t.Fatalf("startDagRunnerTurnLoop: %v", err)
				}
				defer closeDagRunnerTurnLoop(stack, 5*time.Second)

				if !rep.InventoryCheck.ExchangeConfigChecked || rep.InventoryCheck.ExchangeEnabled || rep.InventoryCheck.ExchangeDisjointProven {
					t.Fatalf("unexpected disabled inventory report: %+v", rep.InventoryCheck)
				}
				if rep.AllowsExchange || canStartDagRunnerExchangeServe(stack) {
					t.Fatalf("disabled exchange MUST disallow serve (rep=%v canStart=%v)", rep.AllowsExchange, canStartDagRunnerExchangeServe(stack))
				}

				lc := newComlinkLifecycle()
				lc.finishBoot()
				var calls atomic.Int32
				started := maybeStartDagRunnerExchangeServe(lc, nil, disabledPath, stack, func(context.Context, *comlinkbridge.Bridge, string) error {
					calls.Add(1)
					return errors.New("disabled exchange must never reach serveFn")
				})
				lc.closeBridge()
				if started || lc.computeDone != nil || calls.Load() != 0 {
					t.Fatalf("disabled exchange must never start Serve (started=%v computeDone=%v calls=%d)", started, lc.computeDone != nil, calls.Load())
				}
				assertExchangeStateDirClean(t, exStateDir)
			})
		}
	})

	t.Run("unproven_exchange_configs_fail_closed_at_daemon_gate", func(t *testing.T) {
		corruptPath := filepath.Join(t.TempDir(), "corrupt.json")
		if err := os.WriteFile(corruptPath, []byte("{corrupt"), 0o600); err != nil {
			t.Fatalf("write corrupt config: %v", err)
		}
		insecureStateDir := filepath.Join(t.TempDir(), "insecure-state")
		insecurePath := writeExCfg(false, 2000, 2048, insecureStateDir)
		if err := os.Chmod(insecurePath, 0o644); err != nil {
			t.Fatalf("chmod insecure config: %v", err)
		}
		cases := []struct {
			name       string
			cfgPath    string
			exStateDir string
		}{
			{name: "missing_file", cfgPath: filepath.Join(t.TempDir(), "missing.json")},
			{name: "corrupt_json", cfgPath: corruptPath},
			{name: "insecure_0644_permissions", cfgPath: insecurePath, exStateDir: insecureStateDir},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := t.TempDir()
				wsDir := t.TempDir()
				getenv := pgidEnv(wsDir, map[string]string{
					exchange.ConfigEnv: tc.cfgPath,
				})
				if _, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-unproven", getenv); !errors.Is(err, turnloopbootstrap.ErrInventoryOverlap) {
					t.Fatalf("loadDagRunnerTurnLoopConfig: got %v, want ErrInventoryOverlap", err)
				}

				// Defense in depth: direct startDagRunnerTurnLoop also fails closed
				// before creating TurnLoop/Commons state.
				sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
				if err != nil {
					t.Fatalf("swarm.NewManager: %v", err)
				}
				defer sm.Close()

				directCfg := turnloopbootstrap.Config{
					Enabled:                 true,
					DataDir:                 dataDir,
					PoolID:                  "pool-direct-unproven",
					PoolIncarnation:         "inc-1",
					RunnerID:                "runner-direct-unproven",
					OperatorPrincipal:       "local:dag-runner-test",
					OperatorCaps:            contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
					ParentLimits:            contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
					EnforcementMode:         contract.EnforcementProcessGroupBounded,
					HostOS:                  runtime.GOOS,
					AllowPGIDFallback:       true,
					PermittedWorkspaceRoots: []string{wsDir},
					ComputeConfigPath:       tc.cfgPath,
					Clock:                   clk,
				}
				stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, directCfg, nil)
				if !errors.Is(err, turnloopbootstrap.ErrInventoryOverlap) {
					if stack != nil {
						closeDagRunnerTurnLoop(stack, 5*time.Second)
					}
					t.Fatalf("direct startDagRunnerTurnLoop: got %v, want ErrInventoryOverlap", err)
				}
				if stack != nil || rep.AllowsExchange || sm.TurnLoop() != nil {
					t.Fatalf("failed start must leave nil stack, AllowsExchange=false, nil TurnLoop")
				}
				assertExchangeStateDirClean(t, filepath.Join(dataDir, "turnloop"))
				if tc.exStateDir != "" {
					assertExchangeStateDirClean(t, tc.exStateDir)
				}
			})
		}
	})

	t.Run("overlapping_exchange_state_dirs_fail_closed_at_daemon_gate", func(t *testing.T) {
		cases := []struct {
			name     string
			buildEnv func(t *testing.T, dataDir, wsDir string) (func(string) string, string)
		}{
			{
				name: "pgid_state_dir_overlaps_turnloop_dir",
				buildEnv: func(t *testing.T, dataDir, wsDir string) (func(string) string, string) {
					exDir := filepath.Join(dataDir, "turnloop", "exchange")
					p := writeExCfg(true, 2000, 2048, exDir)
					return pgidEnv(wsDir, map[string]string{
						exchange.ConfigEnv: p,
					}), exDir
				},
			},
			{
				name: "zero_machine_cpu_rejected",
				buildEnv: func(t *testing.T, _, wsDir string) (func(string) string, string) {
					exDir := filepath.Join(t.TempDir(), "zero-cpu")
					validPath := writeExCfg(true, 2000, 2048, exDir)
					raw, err := os.ReadFile(validPath)
					if err != nil {
						t.Fatalf("read valid exchange cfg: %v", err)
					}
					var doc map[string]any
					if err := json.Unmarshal(raw, &doc); err != nil {
						t.Fatalf("unmarshal exchange cfg: %v", err)
					}
					if mach, ok := doc["machine"].(map[string]any); ok {
						mach["cpu_milli"] = 0
					}
					zeroRaw, err := json.Marshal(doc)
					if err != nil {
						t.Fatalf("marshal zero-cpu exchange cfg: %v", err)
					}
					badPath := filepath.Join(t.TempDir(), "zero-cpu-compute.json")
					if err := os.WriteFile(badPath, zeroRaw, 0o600); err != nil {
						t.Fatalf("write zero-cpu exchange cfg: %v", err)
					}
					return pgidEnv(wsDir, map[string]string{
						exchange.ConfigEnv: badPath,
					}), exDir
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := t.TempDir()
				wsDir := t.TempDir()
				getenv, exDir := tc.buildEnv(t, dataDir, wsDir)
				if _, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-overlap", getenv); !errors.Is(err, turnloopbootstrap.ErrInventoryOverlap) {
					t.Fatalf("loadDagRunnerTurnLoopConfig: got %v, want ErrInventoryOverlap", err)
				}
				assertExchangeStateDirClean(t, exDir)
			})
		}
	})

	t.Run("unified_exchange_configs_allowed_through_daemon_gate", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			buildEnv func(t *testing.T, wsDir string) func(string) string
		}{
			{
				name: "strict_linux_systemd_bwrap",
				buildEnv: func(t *testing.T, wsDir string) func(string) string {
					p := writeExCfg(true, 2000, 2048, filepath.Join(t.TempDir(), "unified-strict"))
					return pgidEnv(wsDir, map[string]string{
						turnloopbootstrap.EnvEnforcementMode:   string(contract.EnforcementCgroupV2SystemdBwrap),
						turnloopbootstrap.EnvAllowPGIDFallback: "false",
						exchange.ConfigEnv:                     p,
					})
				},
			},
			{
				name: "pgid_without_allow_disjoint_opt_in",
				buildEnv: func(t *testing.T, wsDir string) func(string) string {
					p := writeExCfg(true, 2000, 2048, filepath.Join(t.TempDir(), "unified-noopt"))
					return pgidEnv(wsDir, map[string]string{
						exchange.ConfigEnv: p,
					})
				},
			},
			{
				name: "pgid_shared_pool_cpu",
				buildEnv: func(t *testing.T, wsDir string) func(string) string {
					p := writeExCfg(true, 5000, 2048, filepath.Join(t.TempDir(), "unified-cpu"))
					return pgidEnv(wsDir, map[string]string{
						exchange.ConfigEnv: p,
					})
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dataDir := t.TempDir()
				wsDir := t.TempDir()
				if _, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-unified", tc.buildEnv(t, wsDir)); err != nil {
					t.Fatalf("loadDagRunnerTurnLoopConfig (%s): %v", tc.name, err)
				}
			})
		}
	})

	t.Run("enabled_disjoint_exact_boundary_launches_once_and_drains_on_shutdown", func(t *testing.T) {
		dataDir := t.TempDir()
		wsDir := t.TempDir()
		exStateDir := filepath.Join(t.TempDir(), "disjoint-exact-state")
		// Commons(4000m, 4096MiB) + Exchange(4000m, 4096MiB) == Parent(8000m, 8192MiB).
		disjointPath := writeExCfg(true, 4000, 4096, exStateDir)

		sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
		if err != nil {
			t.Fatalf("swarm.NewManager: %v", err)
		}
		defer sm.Close()

		cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-disjoint-exact", pgidEnv(wsDir, map[string]string{
			turnloopbootstrap.EnvAllowDisjointExchange: "true",
			exchange.ConfigEnv:                         disjointPath,
		}))
		if err != nil {
			t.Fatalf("loadDagRunnerTurnLoopConfig: %v", err)
		}
		cfg.Clock = clk

		stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
		if err != nil {
			t.Fatalf("startDagRunnerTurnLoop: %v", err)
		}
		defer closeDagRunnerTurnLoop(stack, 5*time.Second)

		if !rep.InventoryCheck.ExchangeEnabled || !rep.InventoryCheck.ExchangeDisjointProven || !rep.AllowsExchange || !canStartDagRunnerExchangeServe(stack) {
			t.Fatalf("expected enabled exact-boundary disjoint exchange allowed: rep=%+v canStart=%v", rep, canStartDagRunnerExchangeServe(stack))
		}

		lc := newComlinkLifecycle()
		lc.finishBoot()
		startedPath := make(chan string, 1)
		var calls atomic.Int32
		started := maybeStartDagRunnerExchangeServe(lc, nil, disjointPath, stack, func(runCtx context.Context, _ *comlinkbridge.Bridge, p string) error {
			calls.Add(1)
			startedPath <- p
			<-runCtx.Done()
			return runCtx.Err()
		})
		if !started || lc.computeDone == nil {
			t.Fatalf("expected enabled disjoint exchange to launch serveFn (started=%v computeDone=%v)", started, lc.computeDone != nil)
		}
		select {
		case got := <-startedPath:
			if got != disjointPath {
				t.Fatalf("serveFn path=%q, want %q", got, disjointPath)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for enabled disjoint serveFn")
		}

		closed := make(chan struct{})
		go func() {
			lc.closeBridge()
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(3 * time.Second):
			t.Fatalf("closeBridge did not drain computeDone cleanly")
		}
		if calls.Load() != 1 {
			t.Fatalf("expected 1 serveFn invocation, got %d", calls.Load())
		}
		assertExchangeStateDirClean(t, exStateDir)
	})
}

func TestDagRunnerExchangeGuard_StartupInterruptionAndRecovery(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix PGID backend integration test")
	}
	ctx := context.Background()
	clk, err := supervisor.NewExplicitBootClock("boot-dag-runner-ex-recovery", time.Now().UTC().Add(-time.Hour))
	if err != nil {
		t.Fatalf("NewExplicitBootClock: %v", err)
	}
	writeExCfg := makeDagRunnerExchangeConfigs(t)

	for _, tc := range []struct {
		name           string
		enabled        bool
		wantStarted    bool
		wantServeCalls int32
	}{
		{name: "disabled_recovery_still_blocks_serve", enabled: false, wantStarted: false, wantServeCalls: 0},
		{name: "enabled_disjoint_recovery_allows_single_serve", enabled: true, wantStarted: true, wantServeCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			wsDir := t.TempDir()
			exStateDir := filepath.Join(t.TempDir(), "ex-recovery-state")
			exPath := writeExCfg(tc.enabled, 2000, 2048, exStateDir)

			sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
			if err != nil {
				t.Fatalf("swarm.NewManager: %v", err)
			}
			defer sm.Close()

			baseEnv := map[string]string{
				turnloopbootstrap.EnvEnable:                "1",
				turnloopbootstrap.EnvPoolID:                "pool-dag-ex-rec",
				turnloopbootstrap.EnvPoolIncarnation:       "inc-dag-ex-rec-1",
				turnloopbootstrap.EnvCPUMilli:              "4000",
				turnloopbootstrap.EnvMemoryMiB:             "4096",
				turnloopbootstrap.EnvParentCPUMilli:        "8000",
				turnloopbootstrap.EnvParentMemoryMiB:       "8192",
				turnloopbootstrap.EnvEnforcementMode:       string(contract.EnforcementProcessGroupBounded),
				turnloopbootstrap.EnvAllowPGIDFallback:     "true",
				turnloopbootstrap.EnvWorkspaces:            wsDir,
				turnloopbootstrap.EnvOperatorPrincipal:     "local:dag-runner-test",
				turnloopbootstrap.EnvAllowDisjointExchange: "true",
				exchange.ConfigEnv:                         exPath,
			}
			cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "antigravity", "runner-rec", func(k string) string { return baseEnv[k] })
			if err != nil {
				t.Fatalf("loadDagRunnerTurnLoopConfig: %v", err)
			}
			cfg.Clock = clk

			// Interrupt BEFORE cutover visibility boundary.
			beforeCfg := cfg
			beforeCfg.StartFaults = &turnloopbootstrap.StartFaultHooks{
				BeforeCutover: func(context.Context) error { return turnloopbootstrap.ErrStartupFaultInjected },
			}
			if st, _, err := startDagRunnerTurnLoop(ctx, sm, dataDir, beforeCfg, nil); !errors.Is(err, turnloopbootstrap.ErrStartupFaultInjected) || st != nil {
				t.Fatalf("BeforeCutover: got stack=%v err=%v, want nil+ErrStartupFaultInjected", st, err)
			}

			// Interrupt AFTER TurnLoop attachment and BEFORE BuildBroker visibility boundary.
			afterCfg := cfg
			afterCfg.StartFaults = &turnloopbootstrap.StartFaultHooks{
				AfterTurnLoopBeforeBroker: func(context.Context, *admission.Coordinator) error { return turnloopbootstrap.ErrStartupFaultInjected },
			}
			if st, _, err := startDagRunnerTurnLoop(ctx, sm, dataDir, afterCfg, nil); !errors.Is(err, turnloopbootstrap.ErrStartupFaultInjected) || st != nil || sm.TurnLoop() != nil {
				t.Fatalf("AfterTurnLoopBeforeBroker: got stack=%v tl=%v err=%v", st, sm.TurnLoop(), err)
			}
			assertExchangeStateDirClean(t, exStateDir)

			// Clean recovery start produces one consistent OwnerEpoch=2 state.
			stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
			if err != nil {
				t.Fatalf("recovery startDagRunnerTurnLoop: %v", err)
			}
			defer closeDagRunnerTurnLoop(stack, 5*time.Second)

			if rep.OwnerEpoch != 2 || rep.AllowsExchange != tc.wantStarted {
				t.Fatalf("recovery report mismatch: epoch=%d allows=%v wantAllows=%v", rep.OwnerEpoch, rep.AllowsExchange, tc.wantStarted)
			}

			lc := newComlinkLifecycle()
			lc.finishBoot()
			var calls atomic.Int32
			started := maybeStartDagRunnerExchangeServe(lc, nil, exPath, stack, func(_ context.Context, _ *comlinkbridge.Bridge, _ string) error {
				calls.Add(1)
				return nil
			})
			lc.closeBridge()
			if started != tc.wantStarted || calls.Load() != tc.wantServeCalls {
				t.Fatalf("post-recovery daemon gate: started=%v calls=%d, want started=%v calls=%d",
					started, calls.Load(), tc.wantStarted, tc.wantServeCalls)
			}
			assertExchangeStateDirClean(t, exStateDir)
		})
	}
}
