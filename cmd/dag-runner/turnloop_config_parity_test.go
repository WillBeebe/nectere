package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	turnloopbootstrap "github.com/WillBeebe/nectere/v2/internal/turnloop/bootstrap"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// stubMetaDriver is a minimal connected harness.Driver used purely to exercise
// inspectDagRunnerDriverWiring with custom or aliased DriverMeta.Name strings
// without invoking live host processes or network calls.
type stubMetaDriver struct {
	*offlineDriver
	meta harness.Meta
}

func (s *stubMetaDriver) DriverMeta() harness.Meta { return s.meta }

func newStubConnectedDriver(metaName string) harness.Driver {
	return &stubMetaDriver{
		offlineDriver: newOfflineDriver(metaName),
		meta: harness.Meta{
			Name:      metaName,
			Connected: true,
		},
	}
}

func TestDagRunnerTurnLoopConfigParity_MutualExclusionAndValidPostures(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	wsDir := t.TempDir()

	// 1. Both flags true WITHOUT resource limits -> ErrInvalidConfig (before
	//    envelope resolution, never ErrUnboundedEnvelope) and zero enrollment.
	for _, tc := range []struct {
		name string
		env  map[string]string
	}{
		{
			name: "both_true_without_limits",
			env: map[string]string{
				turnloopbootstrap.EnvEnable:          "1",
				turnloopbootstrap.EnvReasoningEnable: "1",
			},
		},
		{
			name: "both_true_whitespace_case_without_limits",
			env: map[string]string{
				turnloopbootstrap.EnvEnable:          "  True\t",
				turnloopbootstrap.EnvReasoningEnable: "\n YES ",
			},
		},
		{
			name: "both_true_with_full_managed_limits",
			env: map[string]string{
				turnloopbootstrap.EnvEnable:            "1",
				turnloopbootstrap.EnvReasoningEnable:   "true",
				turnloopbootstrap.EnvCPUMilli:          "4000",
				turnloopbootstrap.EnvMemoryMiB:         "4096",
				turnloopbootstrap.EnvParentCPUMilli:    "8000",
				turnloopbootstrap.EnvParentMemoryMiB:   "8192",
				turnloopbootstrap.EnvWorkspaces:        wsDir,
				turnloopbootstrap.EnvEnforcementMode:   string(contract.EnforcementProcessGroupBounded),
				turnloopbootstrap.EnvAllowPGIDFallback: "true",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runDir := t.TempDir()
			cfg, err := loadDagRunnerTurnLoopConfig(runDir, runDir, "claude-cli", "runner-parity-conflict", func(k string) string {
				return tc.env[k]
			})
			if !errors.Is(err, turnloopbootstrap.ErrInvalidConfig) {
				t.Fatalf("loadDagRunnerTurnLoopConfig(%s): got err=%v, want ErrInvalidConfig", tc.name, err)
			}
			if errors.Is(err, contract.ErrUnboundedEnvelope) {
				t.Fatalf("loadDagRunnerTurnLoopConfig(%s) reached envelope resolution: %v", tc.name, err)
			}
			if cfg.Enabled || cfg.ReasoningOnly || cfg.Active() || cfg.ManagedComputeEnrolled() {
				t.Fatalf("rejected loadDagRunnerTurnLoopConfig(%s) returned active cfg: %+v", tc.name, cfg)
			}
			if _, statErr := os.Stat(filepath.Join(runDir, "turnloop")); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("rejected startup must not create turnloop state dir (stat=%v)", statErr)
			}

			// Even if caller passes returned zero cfg to startDagRunnerTurnLoop,
			// zero live activation or compute enrollment occurs.
			sm, err := swarm.NewManager(nil, runDir, runDir, nil)
			if err != nil {
				t.Fatalf("swarm.NewManager: %v", err)
			}
			defer sm.Close()
			stack, rep, err := startDagRunnerTurnLoop(ctx, sm, runDir, cfg, nil)
			if err != nil || stack != nil || rep.ReasoningActive || rep.ManagedComputeEnrolled || sm.TurnLoop() != nil {
				t.Fatalf("zero cfg from rejected load must stay inactive: stack=%v rep=%+v err=%v", stack, rep, err)
			}
		})
	}

	// 2. Preserved valid postures: default-live, explicit-disable rollback, reasoning-only, and managed-only.
	t.Run("default_live_and_explicit_disable_preserved", func(t *testing.T) {
		liveCfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "openai-codex", "runner-default-live", func(string) string { return "" })
		if err != nil {
			t.Fatalf("default-live load: %v", err)
		}
		if !liveCfg.Active() || liveCfg.ShadowMode {
			t.Fatalf("expected active default-live cfg, got %+v", liveCfg)
		}

		offCfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, "openai-codex", "runner-off", func(k string) string {
			if k == turnloopbootstrap.EnvEnable {
				return "0"
			}
			return ""
		})
		if err != nil {
			t.Fatalf("explicit disabled load: %v", err)
		}
		if offCfg.Active() || offCfg.ManagedComputeEnrolled() {
			t.Fatalf("expected disabled cfg for NECTERE_TURNLOOP_ENABLE=0, got %+v", offCfg)
		}
	})

	t.Run("reasoning_only_preserved_and_recovers_after_conflict", func(t *testing.T) {
		recDir := t.TempDir()
		// First fail on conflicting flags.
		if _, err := loadDagRunnerTurnLoopConfig(recDir, recDir, "openai-codex", "runner-rec", func(k string) string {
			if k == turnloopbootstrap.EnvEnable || k == turnloopbootstrap.EnvReasoningEnable {
				return "1"
			}
			return ""
		}); !errors.Is(err, turnloopbootstrap.ErrInvalidConfig) {
			t.Fatalf("expected conflict rejection before recovery, got %v", err)
		}

		// Recover with explicit reasoning-only posture on the same dataDir.
		cfg, err := loadDagRunnerTurnLoopConfig(recDir, recDir, "openai-codex", "runner-rec", func(k string) string {
			switch k {
			case turnloopbootstrap.EnvEnable:
				return "false"
			case turnloopbootstrap.EnvReasoningEnable:
				return "1"
			default:
				return ""
			}
		})
		if err != nil {
			t.Fatalf("reasoning-only recovery load: %v", err)
		}
		if cfg.Enabled || !cfg.ReasoningOnly || !cfg.Active() || cfg.ManagedComputeEnrolled() || cfg.HostRuntime != contract.RuntimeCodex {
			t.Fatalf("unexpected reasoning-only cfg: %+v", cfg)
		}

		clk, err := supervisor.NewExplicitBootClock("boot-parity-rec", time.Now().UTC().Add(-time.Minute))
		if err != nil {
			t.Fatalf("NewExplicitBootClock: %v", err)
		}
		cfg.Clock = clk
		sm, err := swarm.NewManager(nil, recDir, recDir, nil)
		if err != nil {
			t.Fatalf("swarm.NewManager: %v", err)
		}
		defer sm.Close()
		stack, rep, err := startDagRunnerTurnLoop(ctx, sm, recDir, cfg, nil)
		if err != nil {
			t.Fatalf("startDagRunnerTurnLoop(reasoning-only): %v", err)
		}
		defer closeDagRunnerTurnLoop(stack, 5*time.Second)

		if !rep.ReasoningActive || rep.ManagedComputeEnrolled || sm.TurnLoop() == nil {
			t.Fatalf("unexpected reasoning-only report: %+v", rep)
		}
		if _, statErr := os.Stat(filepath.Join(recDir, "turnloop", "commons.sqlite")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("reasoning-only must not create commons.sqlite (stat=%v)", statErr)
		}
	})

	t.Run("managed_only_preserved", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("unix PGID backend test")
		}
		mgDir := t.TempDir()
		env := map[string]string{
			turnloopbootstrap.EnvEnable:            "1",
			turnloopbootstrap.EnvReasoningEnable:   "0",
			turnloopbootstrap.EnvCPUMilli:          "2000",
			turnloopbootstrap.EnvMemoryMiB:         "2048",
			turnloopbootstrap.EnvParentCPUMilli:    "4000",
			turnloopbootstrap.EnvParentMemoryMiB:   "4096",
			turnloopbootstrap.EnvWorkspaces:        wsDir,
			turnloopbootstrap.EnvEnforcementMode:   string(contract.EnforcementProcessGroupBounded),
			turnloopbootstrap.EnvAllowPGIDFallback: "true",
		}
		cfg, err := loadDagRunnerTurnLoopConfig(mgDir, mgDir, "cursor-cli", "runner-mg", func(k string) string { return env[k] })
		if err != nil {
			t.Fatalf("managed-only load: %v", err)
		}
		if !cfg.Enabled || cfg.ReasoningOnly || !cfg.Active() || !cfg.ManagedComputeEnrolled() || cfg.HostRuntime != contract.RuntimeCursor {
			t.Fatalf("unexpected managed-only cfg: %+v", cfg)
		}
	})
}

func TestDagRunnerTurnLoopConfigParity_DriverAliasesStartupParsingAndCoverage(t *testing.T) {
	ctx := context.Background()

	type aliasCase struct {
		name          string
		rawAlias      string
		flagVariant   string
		wantHost      string
		wantRuntime   contract.RuntimeKind
		attachFakeTr  func(cfg *harness.Config)
	}

	cases := []aliasCase{
		{
			name:        "claude-cli",
			rawAlias:    "claude-cli",
			flagVariant: "  Claude-CLI\t",
			wantHost:    harness.HostClaude,
			wantRuntime: contract.RuntimeClaude,
			attachFakeTr: func(cfg *harness.Config) {
				cfg.Options["transport"] = &wireFakeClaudeTransport{}
			},
		},
		{
			name:        "openai-codex",
			rawAlias:    "openai-codex",
			flagVariant: "\n OpenAI-Codex ",
			wantHost:    harness.HostCodex,
			wantRuntime: contract.RuntimeCodex,
			attachFakeTr: func(cfg *harness.Config) {
				cfg.Options["transport"] = newWireFakeCodexRPCTransport()
			},
		},
		{
			name:        "cursor-cli",
			rawAlias:    "cursor-cli",
			flagVariant: "  CURSOR-CLI ",
			wantHost:    harness.HostCursor,
			wantRuntime: contract.RuntimeCursor,
			attachFakeTr: func(cfg *harness.Config) {
				cfg.Options["transport"] = &wireFakeCursorTransport{}
			},
		},
		{
			name:        "cursor-agent",
			rawAlias:    "cursor-agent",
			flagVariant: " Cursor-Agent ",
			wantHost:    harness.HostCursor,
			wantRuntime: contract.RuntimeCursor,
			attachFakeTr: func(cfg *harness.Config) {
				cfg.Options["transport"] = &wireFakeCursorTransport{}
			},
		},
		{
			name:        "opencode-cli",
			rawAlias:    "opencode-cli",
			flagVariant: " OpenCode-CLI ",
			wantHost:    harness.HostOpenCode,
			wantRuntime: contract.RuntimeOpenCode,
			attachFakeTr: func(cfg *harness.Config) {
				cfg.Options["transport"] = &wireFakeOpenCodeTransport{}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// 1. Real CLI flag startup parsing normalizes mixed-case + whitespace alias.
			opts, showVer, err := parseRunnerFlags([]string{"--host", tc.flagVariant})
			if err != nil || showVer || opts.Host != tc.wantHost {
				t.Fatalf("parseRunnerFlags(--host %q) = (host=%q, ver=%v, err=%v), want %q", tc.flagVariant, opts.Host, showVer, err, tc.wantHost)
			}

			// 2. Real NECTERE_HOST env resolution resolves alias identically.
			t.Setenv(harness.EnvHost, tc.flagVariant)
			if resolved := harness.ResolveHost(harness.HostAuto); resolved != tc.wantHost {
				t.Fatalf("ResolveHost(auto) with %s=%q = %q, want %q", harness.EnvHost, tc.flagVariant, resolved, tc.wantHost)
			}

			// 3. Direct alias passed into inspectDagRunnerDriverWiring and
			//    loadDagRunnerTurnLoopConfig (without prior NormalizeHost) maps to
			//    exact RuntimeKind and DriverHooksWired=true (never Antigravity fallback).
			aliasDrv := newStubConnectedDriver(tc.flagVariant)
			aliasWiring := inspectDagRunnerDriverWiring(tc.flagVariant, tc.flagVariant, aliasDrv, true)
			if aliasWiring.Runtime != tc.wantRuntime || !aliasWiring.DriverHooksWired ||
				len(aliasWiring.WiredRuntimes) != 1 || aliasWiring.WiredRuntimes[0] != tc.wantRuntime {
				t.Fatalf("inspectDagRunnerDriverWiring(%q) = %+v, want runtime=%s wired=true", tc.flagVariant, aliasWiring, tc.wantRuntime)
			}

			// 4. Full real startup pipeline with fake transport: buildDriverConfig ->
			//    openRuntimeDriver -> inspectDagRunnerDriverWiring ->
			//    loadDagRunnerTurnLoopConfig -> applyDagRunnerDriverWiring ->
			//    startDagRunnerTurnLoop -> Diagnostics().RoleCoverageMatrix.
			dataDir := t.TempDir()
			var smRef atomic.Pointer[swarm.Manager]
			drvCfg := buildDriverConfig(opts.Host, dataDir, dataDir, dataDir, "", "http://127.0.0.1:0/mcp", "tok", "hmac", &smRef)
			tc.attachFakeTr(&drvCfg)
			drv := openRuntimeDriver(ctx, drvCfg)
			defer func() { _ = drv.Close() }()

			wiring := inspectDagRunnerDriverWiring(tc.flagVariant, opts.Host, drv, drvCfg.TurnObserver != nil)
			if wiring.Runtime != tc.wantRuntime || !wiring.DriverHooksWired {
				t.Fatalf("opened driver wiring(%s) = %+v, want runtime=%s wired=true", tc.name, wiring, tc.wantRuntime)
			}

			cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, tc.flagVariant, "runner-"+tc.name, func(k string) string {
				if k == turnloopbootstrap.EnvReasoningEnable {
					return "1"
				}
				return ""
			})
			if err != nil {
				t.Fatalf("loadDagRunnerTurnLoopConfig(%q): %v", tc.flagVariant, err)
			}
			if cfg.HostRuntime != tc.wantRuntime {
				t.Fatalf("loadDagRunnerTurnLoopConfig(%q).HostRuntime = %q, want %q", tc.flagVariant, cfg.HostRuntime, tc.wantRuntime)
			}
			applyDagRunnerDriverWiring(&cfg, wiring)

			clk, err := supervisor.NewExplicitBootClock("boot-alias-"+tc.name, time.Now().UTC().Add(-time.Minute))
			if err != nil {
				t.Fatalf("NewExplicitBootClock: %v", err)
			}
			cfg.Clock = clk

			sm, err := swarm.NewManager(lsclient.API(drv), dataDir, dataDir, nil)
			if err != nil {
				t.Fatalf("swarm.NewManager: %v", err)
			}
			defer sm.Close()
			smRef.Store(sm)

			stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
			if err != nil {
				t.Fatalf("startDagRunnerTurnLoop(%s): %v", tc.name, err)
			}
			defer closeDagRunnerTurnLoop(stack, 5*time.Second)

			if rep.HostRuntime != tc.wantRuntime || !rep.DriverHooksWired || rep.ManagedComputeEnrolled {
				t.Fatalf("StartReport(%s) mismatch: %+v", tc.name, rep)
			}
			diag, err := stack.Diagnostics(ctx)
			if err != nil {
				t.Fatalf("Diagnostics(%s): %v", tc.name, err)
			}
			byKey := indexDagRoleCoverage(diag.RoleCoverageMatrix)
			for _, role := range []contract.MemberRole{contract.RoleWorker, contract.RoleVerifier} {
				e := byKey[string(tc.wantRuntime)+"|"+string(role)]
				if e.AdapterMode != cogito.ModeDriver || e.Status.CoverageGap || !e.Status.SupportsFailure || !cogito.IsFullTurnCovered(e.Status) {
					t.Fatalf("alias %q (%s, %s) expected full ModeDriver coverage, got %+v", tc.rawAlias, tc.wantRuntime, role, e)
				}
			}
			coord := byKey[string(tc.wantRuntime)+"|coordinator"]
			if tc.wantRuntime == contract.RuntimeOpenCode {
				if coord.AdapterMode != cogito.ModeHookInteractive || coord.Status.CoverageGap || !cogito.IsFullTurnCovered(coord.Status) {
					t.Fatalf("alias %q (opencode, coordinator) expected full ModeHookInteractive coverage, got %+v", tc.rawAlias, coord)
				}
			} else if coord.AdapterMode != cogito.ModeHookInteractive || !coord.Status.CoverageGap {
				t.Fatalf("alias %q (%s, coordinator) must stay ModeHookInteractive CoverageGap=true, got %+v", tc.rawAlias, tc.wantRuntime, coord)
			}
			agWorker := byKey[string(contract.RuntimeAntigravity)+"|worker"]
			if agWorker.AdapterMode != cogito.ModeHookInteractive || !agWorker.Status.CoverageGap {
				t.Fatalf("alias %q must not accidentally wire Antigravity worker, got %+v", tc.rawAlias, agWorker)
			}
		})
	}

	// 5. Concurrent race check across all five aliases in dag-runner helpers.
	t.Run("concurrent_alias_wiring_race_safe", func(t *testing.T) {
		baseDir := t.TempDir()
		var wg sync.WaitGroup
		errCh := make(chan error, len(cases)*6)
		for i := 0; i < 6; i++ {
			for _, tc := range cases {
				wg.Add(1)
				go func(c aliasCase) {
					defer wg.Done()
					drv := newStubConnectedDriver(c.flagVariant)
					w := inspectDagRunnerDriverWiring(c.flagVariant, c.flagVariant, drv, true)
					if w.Runtime != c.wantRuntime || !w.DriverHooksWired {
						errCh <- errors.New("concurrent wiring mismatch: " + c.name)
						return
					}
					cfg, err := loadDagRunnerTurnLoopConfig(baseDir, baseDir, c.flagVariant, "conc-"+c.name, func(k string) string {
						if k == turnloopbootstrap.EnvReasoningEnable {
							return "1"
						}
						return ""
					})
					if err != nil || cfg.HostRuntime != c.wantRuntime {
						errCh <- errors.New("concurrent config mismatch: " + c.name)
					}
				}(tc)
			}
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
	})
}

func TestDagRunnerTurnLoopConfigParity_VertexMaaSWiredDriverAndHeadlessCoordinatorGap(t *testing.T) {
	ctx := context.Background()

	// Confirm dag-runner registers vertex-maas now that TurnObserver is genuinely wired.
	if !slices.Contains(harness.Registered(), harness.HostVertexMaaS) {
		t.Fatalf("dag-runner expected %q registered with native TurnObserver wiring", harness.HostVertexMaaS)
	}

	vertexSpellings := []string{
		"vertex-maas",
		"vertexmaas",
		"vertex_maas",
		"vertex-ai-maas",
		"  Vertex-MaaS\t",
	}
	for _, raw := range vertexSpellings {
		if got := harness.NormalizeHost(raw); got != harness.HostVertexMaaS {
			t.Fatalf("harness.NormalizeHost(%q) = %q, want %q", raw, got, harness.HostVertexMaaS)
		}
		if opts, _, err := parseRunnerFlags([]string{"--host", raw}); err != nil || opts.Host != harness.HostVertexMaaS {
			t.Fatalf("parseRunnerFlags(--host %q) = (%+v, %v), want %q", raw, opts, err, harness.HostVertexMaaS)
		}
		vDrv := newStubConnectedDriver(raw)
		wiring := inspectDagRunnerDriverWiring(raw, raw, vDrv, true)
		if !wiring.DriverHooksWired || wiring.Runtime != contract.RuntimeVertexMaaS ||
			len(wiring.WiredRuntimes) != 1 || wiring.WiredRuntimes[0] != contract.RuntimeVertexMaaS {
			t.Fatalf("inspectDagRunnerDriverWiring(%q) = %+v, want wired vertexmaas", raw, wiring)
		}
	}

	// Booting TurnLoop reasoning-only with connected VertexMaaS wires ModeDriver
	// for (vertexmaas, worker/verifier) while keeping (vertexmaas, coordinator)
	// honestly in CoverageGap=true (headless API driver has no interactive CLI hooks).
	dataDir := t.TempDir()
	vWiring := inspectDagRunnerDriverWiring(harness.HostVertexMaaS, harness.HostVertexMaaS, newStubConnectedDriver(harness.HostVertexMaaS), true)
	cfg, err := loadDagRunnerTurnLoopConfig(dataDir, dataDir, vWiring.HostKind, "runner-vmaas-wired", func(k string) string {
		if k == turnloopbootstrap.EnvReasoningEnable {
			return "1"
		}
		return ""
	})
	if err != nil {
		t.Fatalf("loadDagRunnerTurnLoopConfig(vertex-maas): %v", err)
	}
	applyDagRunnerDriverWiring(&cfg, vWiring)

	clk, err := supervisor.NewExplicitBootClock("boot-vmaas-wired", time.Now().UTC().Add(-time.Minute))
	if err != nil {
		t.Fatalf("NewExplicitBootClock: %v", err)
	}
	cfg.Clock = clk

	sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer sm.Close()

	stack, rep, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
	if err != nil {
		t.Fatalf("startDagRunnerTurnLoop(vertex-maas): %v", err)
	}
	defer closeDagRunnerTurnLoop(stack, 5*time.Second)

	if !rep.DriverHooksWired || len(rep.WiredDriverRuntimes) != 1 || rep.WiredDriverRuntimes[0] != contract.RuntimeVertexMaaS || rep.ManagedComputeEnrolled {
		t.Fatalf("VertexMaaS wiring mismatch: %+v", rep)
	}
	diag, err := stack.Diagnostics(ctx)
	if err != nil {
		t.Fatalf("Diagnostics: %v", err)
	}
	for _, e := range diag.RoleCoverageMatrix {
		switch {
		case e.Runtime == contract.RuntimeExec:
			continue
		case e.Runtime == contract.RuntimeVertexMaaS && e.Role != contract.RoleCoordinator:
			if e.AdapterMode != cogito.ModeDriver || e.Status.CoverageGap || !cogito.IsFullTurnCovered(e.Status) {
				t.Fatalf("VertexMaaS (%s) expected full ModeDriver coverage, got %+v", e.Role, e)
			}
		case e.Runtime == contract.RuntimeOpenCode && e.Role == contract.RoleCoordinator:
			if e.AdapterMode != cogito.ModeHookInteractive || e.Status.CoverageGap {
				t.Fatalf("OpenCode coordinator expected full ModeHookInteractive coverage, got %+v", e)
			}
		default:
			if e.AdapterMode != cogito.ModeHookInteractive || !e.Status.CoverageGap {
				t.Fatalf("expected (%s, %s) in ModeHookInteractive CoverageGap=true, got %+v", e.Runtime, e.Role, e)
			}
		}
	}
}
