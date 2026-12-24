package bootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/admission"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

type strictLinuxFakeBackend struct{}

func (strictLinuxFakeBackend) Mode() contract.EnforcementMode {
	return contract.EnforcementCgroupV2SystemdBwrap
}
func (strictLinuxFakeBackend) HostOS() string { return "linux" }
func (strictLinuxFakeBackend) VerifyControls(context.Context, contract.ComputeGrant, *supervisor.WorkloadPayload) error {
	return nil
}
func (strictLinuxFakeBackend) Execute(context.Context, contract.PreparedScope, contract.StartAuthorization, supervisor.WorkloadPayload) (supervisor.ExecutionOutcome, error) {
	return supervisor.ExecutionOutcome{}, nil
}
func (strictLinuxFakeBackend) Drain(_ context.Context, scopeName string) (supervisor.ScopeProbe, error) {
	return supervisor.ScopeProbe{ScopeName: scopeName, Active: false, Verification: string(contract.EnforcementCgroupV2SystemdBwrap)}, nil
}
func (strictLinuxFakeBackend) Inspect(_ context.Context, scopeName string) (supervisor.ScopeProbe, error) {
	return supervisor.ScopeProbe{ScopeName: scopeName, Active: false, Verification: string(contract.EnforcementCgroupV2SystemdBwrap)}, nil
}
func (strictLinuxFakeBackend) Enumerate(context.Context) ([]supervisor.ScopeProbe, error) {
	return nil, nil
}
func (strictLinuxFakeBackend) ReadUsage(context.Context, string) contract.ObservedResourceUsage {
	return contract.ObservedResourceUsage{Known: false}
}

func assertDirEmptyOrAbsent(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil {
		t.Fatalf("ReadDir(%q): %v", dir, err)
	}
	if len(entries) != 0 {
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("expected %q empty, found %v", dir, names)
	}
}

func TestExchangeGuard_NilAndZeroValueStackInvariant(t *testing.T) {
	var nilStack *Stack
	if !nilStack.AllowsExchangeServe() {
		t.Fatalf("nil *Stack must preserve legacy unmanaged exchange serve gate")
	}
	zeroStack := &Stack{}
	if zeroStack.AllowsExchangeServe() {
		t.Fatalf("zero-value managed *Stack must fail closed (AllowsExchangeServe=false)")
	}
	if zeroStack.StartReport().AllowsExchange {
		t.Fatalf("zero-value StartReport must have AllowsExchange=false")
	}
}

func TestExchangeGuard_PolicyMatrixThroughStart(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix PGID backend test")
	}
	ctx := context.Background()
	clk := testClock(t)
	exFix := newExchangeTestFixture(t)

	newPGIDCfg := func(t *testing.T) (string, Config) {
		t.Helper()
		dataDir := t.TempDir()
		wsDir := t.TempDir()
		return dataDir, Config{
			Enabled:                 true,
			DataDir:                 dataDir,
			PoolID:                  "pool-ex-guard-matrix",
			PoolIncarnation:         "inc-ex-guard-1",
			RunnerID:                "runner-ex-guard-1",
			OperatorPrincipal:       "local:tester",
			OperatorCaps:            contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
			ParentLimits:            contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
			EnforcementMode:         contract.EnforcementProcessGroupBounded,
			HostOS:                  runtime.GOOS,
			AllowPGIDFallback:       true,
			PermittedWorkspaceRoots: []string{wsDir},
			Clock:                   clk,
		}
	}

	t.Run("absent_and_whitespace_with_disjoint_opt_in_still_disallow_serve", func(t *testing.T) {
		for _, rawPath := range []string{"", "   \t  "} {
			dataDir, cfg := newPGIDCfg(t)
			cfg.ComputeConfigPath = rawPath
			cfg.AllowDisjointExchange = true
			sm := testSwarmManager(t, dataDir)

			stack, rep, err := Start(ctx, sm, cfg)
			if err != nil {
				t.Fatalf("Start(path=%q): %v", rawPath, err)
			}
			defer func() { _ = stack.Close(context.Background()) }()

			if rep.InventoryCheck.ExchangeConfigChecked || rep.InventoryCheck.ExchangeEnabled || rep.InventoryCheck.ExchangeDisjointProven {
				t.Fatalf("path=%q unexpected inventory report: %+v", rawPath, rep.InventoryCheck)
			}
			if rep.AllowsExchange || stack.AllowsExchangeServe() {
				t.Fatalf("path=%q must disallow exchange serve even with AllowDisjointExchange=true", rawPath)
			}
		}
	})

	t.Run("disabled_exchange_with_allow_disjoint_opt_in_still_blocks_serve", func(t *testing.T) {
		dataDir, cfg := newPGIDCfg(t)
		exStateDir := filepath.Join(t.TempDir(), "disabled-with-optin")
		cfg.ComputeConfigPath = exFix.writeVariant(t, false, 2000, 2048, exStateDir)
		cfg.AllowDisjointExchange = true
		sm := testSwarmManager(t, dataDir)

		stack, rep, err := Start(ctx, sm, cfg)
		if err != nil {
			t.Fatalf("Start disabled+optin: %v", err)
		}
		defer func() { _ = stack.Close(context.Background()) }()

		if !rep.InventoryCheck.ExchangeConfigChecked || rep.InventoryCheck.ExchangeEnabled || rep.InventoryCheck.ExchangeDisjointProven {
			t.Fatalf("unexpected inventory report: %+v", rep.InventoryCheck)
		}
		if rep.AllowsExchange || stack.AllowsExchangeServe() {
			t.Fatalf("disabled exchange MUST yield AllowsExchange=false even when AllowDisjointExchange=true")
		}
		assertDirEmptyOrAbsent(t, exStateDir)
	})

	t.Run("disabled_exchange_under_strict_linux_systemd_allows_stack_but_blocks_serve", func(t *testing.T) {
		dataDir := t.TempDir()
		wsDir := t.TempDir()
		exStateDir := filepath.Join(t.TempDir(), "disabled-strict-linux")
		disabledPath := exFix.writeVariant(t, false, 2000, 2048, exStateDir)
		sm := testSwarmManager(t, dataDir)

		stack, rep, err := Start(ctx, sm, Config{
			Enabled:                 true,
			DataDir:                 dataDir,
			PoolID:                  "pool-ex-strict-disabled",
			PoolIncarnation:         "inc-ex-strict-1",
			RunnerID:                "runner-ex-strict-1",
			OperatorPrincipal:       "local:tester",
			OperatorCaps:            contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
			ParentLimits:            contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
			EnforcementMode:         contract.EnforcementCgroupV2SystemdBwrap,
			HostOS:                  "linux",
			PermittedWorkspaceRoots: []string{wsDir},
			ComputeConfigPath:       disabledPath,
			AllowDisjointExchange:   true,
			Clock:                   clk,
			Backend:                 strictLinuxFakeBackend{},
		})
		if err != nil {
			t.Fatalf("Start strict linux with disabled exchange: %v", err)
		}
		defer func() { _ = stack.Close(context.Background()) }()

		if rep.EnforcementMode != contract.EnforcementCgroupV2SystemdBwrap {
			t.Fatalf("mode=%s, want %s", rep.EnforcementMode, contract.EnforcementCgroupV2SystemdBwrap)
		}
		if !rep.InventoryCheck.ExchangeConfigChecked || rep.InventoryCheck.ExchangeEnabled || rep.InventoryCheck.ExchangeDisjointProven {
			t.Fatalf("unexpected inventory report: %+v", rep.InventoryCheck)
		}
		if rep.AllowsExchange || stack.AllowsExchangeServe() {
			t.Fatalf("strict Linux disabled exchange MUST block exchange serve")
		}
		assertDirEmptyOrAbsent(t, exStateDir)
	})

	t.Run("unproven_exchange_configs_fail_closed_before_opening_state", func(t *testing.T) {
		corruptPath := filepath.Join(t.TempDir(), "corrupt-compute.json")
		if err := os.WriteFile(corruptPath, []byte("{corrupt"), 0o600); err != nil {
			t.Fatalf("write corrupt config: %v", err)
		}

		insecureStateDir := filepath.Join(t.TempDir(), "insecure-state")
		insecurePath := exFix.writeVariant(t, false, 2000, 2048, insecureStateDir)
		if err := os.Chmod(insecurePath, 0o644); err != nil {
			t.Fatalf("chmod insecure config: %v", err)
		}

		cases := []struct {
			name       string
			path       string
			exStateDir string
		}{
			{
				name: "missing_file",
				path: filepath.Join(t.TempDir(), "missing-compute.json"),
			},
			{
				name: "corrupt_json",
				path: corruptPath,
			},
			{
				name:       "insecure_0644_permissions",
				path:       insecurePath,
				exStateDir: insecureStateDir,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dataDir, cfg := newPGIDCfg(t)
				cfg.ComputeConfigPath = tc.path
				sm := testSwarmManager(t, dataDir)

				stack, rep, err := Start(ctx, sm, cfg)
				if !errors.Is(err, ErrInventoryOverlap) {
					if stack != nil {
						_ = stack.Close(context.Background())
					}
					t.Fatalf("got err=%v, want ErrInventoryOverlap", err)
				}
				if stack != nil || rep.AllowsExchange {
					t.Fatalf("failed Start must return nil stack and AllowsExchange=false")
				}
				if sm.TurnLoop() != nil {
					t.Fatalf("rejected unproven exchange must leave TurnLoop nil")
				}
				assertDirEmptyOrAbsent(t, filepath.Join(dataDir, "turnloop"))
				if tc.exStateDir != "" {
					assertDirEmptyOrAbsent(t, tc.exStateDir)
				}
			})
		}
	})

	t.Run("overlapping_exchange_state_dirs_fail_closed_before_opening_state", func(t *testing.T) {
		cases := []struct {
			name      string
			configure func(t *testing.T, dataDir string, cfg *Config) string
		}{
			{
				name: "pgid_state_dir_overlaps_commons_dir",
				configure: func(t *testing.T, dataDir string, cfg *Config) string {
					exDir := filepath.Join(dataDir, "turnloop", "exchange")
					cfg.ComputeConfigPath = exFix.writeVariant(t, true, 2000, 2048, exDir)
					return exDir
				},
			},
			{
				name: "pgid_state_dir_overlaps_explicit_turnloop_db_dir",
				configure: func(t *testing.T, _ string, cfg *Config) string {
					tlRoot := filepath.Join(t.TempDir(), "custom-tl")
					exDir := filepath.Join(tlRoot, "exchange")
					cfg.TurnLoopDBPath = filepath.Join(tlRoot, "turnloop.sqlite")
					cfg.ComputeConfigPath = exFix.writeVariant(t, true, 2000, 2048, exDir)
					return exDir
				},
			},
			{
				name: "zero_machine_cpu_rejected",
				configure: func(t *testing.T, _ string, cfg *Config) string {
					exDir := filepath.Join(t.TempDir(), "zero-cpu")
					validPath := exFix.writeVariant(t, true, 2000, 2048, exDir)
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
					cfg.ComputeConfigPath = badPath
					return exDir
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dataDir, cfg := newPGIDCfg(t)
				exDir := tc.configure(t, dataDir, &cfg)
				sm := testSwarmManager(t, dataDir)

				stack, rep, err := Start(ctx, sm, cfg)
				if !errors.Is(err, ErrInventoryOverlap) {
					if stack != nil {
						_ = stack.Close(context.Background())
					}
					t.Fatalf("got err=%v, want ErrInventoryOverlap", err)
				}
				if stack != nil || rep.AllowsExchange {
					t.Fatalf("failed Start must return nil stack and AllowsExchange=false")
				}
				if sm.TurnLoop() != nil {
					t.Fatalf("rejected overlapping exchange must leave TurnLoop nil")
				}
				assertDirEmptyOrAbsent(t, exDir)
			})
		}
	})

	t.Run("unified_exchange_allows_serve_under_strict_and_shared_pool_configs", func(t *testing.T) {
		_, strictCfg := newPGIDCfg(t)
		strictExDir := filepath.Join(t.TempDir(), "strict-unified")
		strictCfg.EnforcementMode = contract.EnforcementCgroupV2SystemdBwrap
		strictCfg.HostOS = "linux"
		strictCfg.AllowPGIDFallback = false
		strictCfg.ComputeConfigPath = exFix.writeVariant(t, true, 2000, 2048, strictExDir)
		if _, invRep, err := Validate(strictCfg); err != nil {
			t.Fatalf("Validate strict systemd unified exchange: %v", err)
		} else if !invRep.ExchangeEnabled || !invRep.ExchangeDisjointProven {
			t.Fatalf("unexpected strict unified exchange report: %+v", invRep)
		}

		for _, tc := range []struct {
			name string
			cpu  int64
			mem  int64
		}{
			{name: "without_allow_disjoint_opt_in", cpu: 2000, mem: 2048},
			{name: "shared_cpu_beyond_static_split", cpu: 5000, mem: 2048},
			{name: "shared_mem_beyond_static_split", cpu: 2000, mem: 5120},
		} {
			t.Run(tc.name, func(t *testing.T) {
				d, cfg := newPGIDCfg(t)
				exDir := filepath.Join(t.TempDir(), tc.name)
				cfg.ComputeConfigPath = exFix.writeVariant(t, true, tc.cpu, tc.mem, exDir)
				sm := testSwarmManager(t, d)

				stack, rep, err := Start(ctx, sm, cfg)
				if err != nil {
					t.Fatalf("Start unified exchange (%s): %v", tc.name, err)
				}
				defer func() { _ = stack.Close(context.Background()) }()
				if !rep.AllowsExchange || !stack.AllowsExchangeServe() {
					t.Fatalf("unified exchange (%s) must yield AllowsExchange=true", tc.name)
				}
				assertDirEmptyOrAbsent(t, exDir)
			})
		}
	})

	t.Run("enabled_disjoint_exact_parent_limit_boundary_allows_serve_without_live_start", func(t *testing.T) {
		dataDir, cfg := newPGIDCfg(t)
		exStateDir := filepath.Join(t.TempDir(), "disjoint-exact-boundary")
		// Commons(4000m, 4096MiB) + Exchange(4000m, 4096MiB) == Parent(8000m, 8192MiB).
		cfg.ComputeConfigPath = exFix.writeVariant(t, true, 4000, 4096, exStateDir)
		cfg.AllowDisjointExchange = true
		sm := testSwarmManager(t, dataDir)

		stack, rep, err := Start(ctx, sm, cfg)
		if err != nil {
			t.Fatalf("Start exact-boundary disjoint exchange: %v", err)
		}
		defer func() { _ = stack.Close(context.Background()) }()

		if !rep.InventoryCheck.ExchangeConfigChecked || !rep.InventoryCheck.ExchangeEnabled || !rep.InventoryCheck.ExchangeDisjointProven {
			t.Fatalf("expected enabled+disjoint inventory check, got %+v", rep.InventoryCheck)
		}
		if rep.InventoryCheck.ExchangeCPUMilli != 4000 || rep.InventoryCheck.ExchangeMemoryMiB != 4096 {
			t.Fatalf("unexpected exchange bounds recorded: %+v", rep.InventoryCheck)
		}
		if !rep.AllowsExchange || !stack.AllowsExchangeServe() {
			t.Fatalf("exact-boundary enabled disjoint exchange must allow serve")
		}
		// bootstrap.Start itself never starts exchange.Serve or opens provider files.
		assertDirEmptyOrAbsent(t, exStateDir)
	})
}

func TestExchangeGuard_VisibilityBoundaryInterruptionAndRecovery(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix PGID backend test")
	}
	ctx := context.Background()
	clk := testClock(t)
	exFix := newExchangeTestFixture(t)

	for _, tc := range []struct {
		name              string
		exchangeEnabled   bool
		allowDisjoint     bool
		wantAllowsExAfter bool
	}{
		{
			name:              "disabled_exchange_recovery_keeps_serve_blocked",
			exchangeEnabled:   false,
			allowDisjoint:     true,
			wantAllowsExAfter: false,
		},
		{
			name:              "enabled_disjoint_recovery_restores_consistent_allow",
			exchangeEnabled:   true,
			allowDisjoint:     true,
			wantAllowsExAfter: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			wsDir := t.TempDir()
			exStateDir := filepath.Join(t.TempDir(), "ex-state")
			exPath := exFix.writeVariant(t, tc.exchangeEnabled, 2000, 2048, exStateDir)
			sm := testSwarmManager(t, dataDir)

			makeCfg := func(faults *StartFaultHooks) Config {
				return Config{
					Enabled:                 true,
					DataDir:                 dataDir,
					PoolID:                  "pool-ex-fault-recovery",
					PoolIncarnation:         "inc-ex-fault-1",
					RunnerID:                "runner-ex-fault-1",
					OperatorPrincipal:       "local:tester",
					OperatorCaps:            contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
					ParentLimits:            contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
					EnforcementMode:         contract.EnforcementProcessGroupBounded,
					HostOS:                  runtime.GOOS,
					AllowPGIDFallback:       true,
					PermittedWorkspaceRoots: []string{wsDir},
					ComputeConfigPath:       exPath,
					AllowDisjointExchange:   tc.allowDisjoint,
					Clock:                   clk,
					StartFaults:             faults,
				}
			}

			faultStages := []struct {
				name  string
				hooks *StartFaultHooks
			}{
				{
					name: "before_cutover",
					hooks: &StartFaultHooks{
						BeforeCutover: func(context.Context) error { return ErrStartupFaultInjected },
					},
				},
				{
					name: "after_cutover_before_turnloop",
					hooks: &StartFaultHooks{
						AfterCutoverBeforeTurnLoop: func(context.Context, *admission.Coordinator) error { return ErrStartupFaultInjected },
					},
				},
				{
					name: "after_turnloop_before_broker",
					hooks: &StartFaultHooks{
						AfterTurnLoopBeforeBroker: func(context.Context, *admission.Coordinator) error { return ErrStartupFaultInjected },
					},
				},
				{
					name: "after_broker_before_event_pump",
					hooks: &StartFaultHooks{
						AfterBrokerBeforeEventPump: func(context.Context, *admission.Coordinator) error { return ErrStartupFaultInjected },
					},
				},
			}

			for _, stage := range faultStages {
				stack, rep, err := Start(ctx, sm, makeCfg(stage.hooks))
				if !errors.Is(err, ErrStartupFaultInjected) {
					if stack != nil {
						_ = stack.Close(context.Background())
					}
					t.Fatalf("stage %s: got err=%v, want ErrStartupFaultInjected", stage.name, err)
				}
				if stack != nil || rep.AllowsExchange {
					t.Fatalf("stage %s: interrupted Start must return nil stack and AllowsExchange=false", stage.name)
				}
				if sm.TurnLoop() != nil {
					t.Fatalf("stage %s: interrupted Start left TurnLoop attached", stage.name)
				}
				assertDirEmptyOrAbsent(t, exStateDir)
			}

			// Recovery leaves one consistent state with monotonic OwnerEpoch=4
			// (3 post-cutover interruptions + 1 clean start).
			stack, rep, err := Start(ctx, sm, makeCfg(nil))
			if err != nil {
				t.Fatalf("recovery Start: %v", err)
			}
			defer func() { _ = stack.Close(context.Background()) }()

			if rep.OwnerEpoch != 4 || rep.Phase != admission.PhaseActive {
				t.Fatalf("unexpected recovery report: epoch=%d phase=%s", rep.OwnerEpoch, rep.Phase)
			}
			if rep.AllowsExchange != tc.wantAllowsExAfter || stack.AllowsExchangeServe() != tc.wantAllowsExAfter {
				t.Fatalf("recovery AllowsExchange=%v method=%v, want %v", rep.AllowsExchange, stack.AllowsExchangeServe(), tc.wantAllowsExAfter)
			}
			assertDirEmptyOrAbsent(t, exStateDir)
		})
	}
}
