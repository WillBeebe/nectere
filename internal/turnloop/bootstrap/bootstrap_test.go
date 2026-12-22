package bootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/admission"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/brokeradapter"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

func testClock(t *testing.T) contract.Clock {
	t.Helper()
	clk, err := supervisor.NewExplicitBootClock("boot-test-bootstrap", time.Now().UTC().Add(-time.Hour))
	if err != nil {
		t.Fatalf("NewExplicitBootClock: %v", err)
	}
	return clk
}

func testSwarmManager(t *testing.T, dataDir string) *swarm.Manager {
	t.Helper()
	sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	t.Cleanup(func() { sm.Close() })
	return sm
}

func testMapGetenv(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func makeShortSocketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "tlbs-")
	if err != nil {
		t.Fatalf("MkdirTemp socket: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, "p.sock")
}

type exchangeTestFixture struct {
	baseCfg exchange.Config
}

func newExchangeTestFixture(t *testing.T) *exchangeTestFixture {
	t.Helper()
	root := t.TempDir()
	res, err := exchange.InitConfig(exchange.InitOptions{
		BaseDir:        root,
		MachineID:      "host-exchange",
		CPUMilli:       2000,
		MemoryMiB:      2048,
		ProfileName:    "verify",
		Command:        []string{"/bin/true"},
		TimeoutSeconds: 30,
	})
	if err != nil {
		t.Fatalf("exchange.InitConfig: %v", err)
	}
	peerRoot := t.TempDir()
	peerRes, err := exchange.InitConfig(exchange.InitOptions{
		BaseDir:        peerRoot,
		MachineID:      "peer-exchange",
		CPUMilli:       1000,
		MemoryMiB:      512,
		ProfileName:    "verify",
		Command:        []string{"/bin/true"},
		TimeoutSeconds: 30,
	})
	if err != nil {
		t.Fatalf("exchange.InitConfig peer: %v", err)
	}
	card, err := exchange.BuildPeerCard(peerRes.Config, strings.Repeat("a", 128), peerRes.DaemonID, peerRes.Pins)
	if err != nil {
		t.Fatalf("exchange.BuildPeerCard: %v", err)
	}
	paired, err := exchange.AddPeerToConfig(res.ConfigPath, card, nil)
	if err != nil {
		t.Fatalf("exchange.AddPeerToConfig: %v", err)
	}
	return &exchangeTestFixture{baseCfg: paired}
}

func (f *exchangeTestFixture) writeVariant(t *testing.T, enabled bool, cpuMilli, memMiB int64, stateDir string) string {
	t.Helper()
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatalf("mkdir exchange stateDir: %v", err)
	}
	if err := os.Chmod(stateDir, 0o700); err != nil {
		t.Fatalf("chmod exchange stateDir: %v", err)
	}
	if resolved, err := filepath.EvalSymlinks(stateDir); err == nil {
		stateDir = resolved
	}
	cfg := f.baseCfg
	cfg.Enabled = enabled
	cfg.Dir = stateDir
	cfg.Machine.CPUMilli = cpuMilli
	cfg.Machine.MemoryMiB = memMiB
	cfg.Profile.Spec.CPUPercent = int(cpuMilli / 10)
	cfg.Profile.Spec.MemoryBytes = memMiB << 20
	cfgPath := filepath.Join(t.TempDir(), "compute.json")
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		t.Fatalf("marshal exchange config: %v", err)
	}
	if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
		t.Fatalf("write exchange config: %v", err)
	}
	if _, err := exchange.Load(cfgPath); err != nil {
		t.Fatalf("exchange.Load verification failed: %v", err)
	}
	return cfgPath
}

type fakeLegacyGate struct {
	mu           sync.Mutex
	pauseCalls   int
	drainCalls   int
	restoreCalls int
	pauseErr     error
	drainErr     error
	restoreErr   error
	paused       bool
}

func (g *fakeLegacyGate) PauseLegacyStarts(context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.pauseCalls++
	if g.pauseErr != nil {
		return g.pauseErr
	}
	g.paused = true
	return nil
}

func (g *fakeLegacyGate) DrainAndVerifyEmpty(context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.drainCalls++
	return g.drainErr
}

func (g *fakeLegacyGate) RestoreLegacyGate(context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.restoreCalls++
	if g.restoreErr != nil {
		return g.restoreErr
	}
	g.paused = false
	return nil
}

func (g *fakeLegacyGate) snapshot() (pauseCalls, drainCalls, restoreCalls int, paused bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.pauseCalls, g.drainCalls, g.restoreCalls, g.paused
}

func TestConfigFromEnv_DefaultLiveAndFailClosedValidation(t *testing.T) {
	dataDir := t.TempDir()
	wsDir := t.TempDir()

	// 1a. Default posture on main (empty env) with available Linux confinement
	//     activates authoritative live managed compute with bounded CPU/RAM caps.
	if runtime.GOOS == "linux" {
		cfg, err := ConfigFromEnv(EnvOptions{
			DataDir:          dataDir,
			PluginDataDir:    dataDir,
			Getenv:           testMapGetenv(map[string]string{}),
			ProbeConfinement: func(context.Context) error { return nil },
		})
		if err != nil {
			t.Fatalf("ConfigFromEnv default-live (linux): %v", err)
		}
		if !cfg.Enabled || cfg.ReasoningOnly || cfg.ShadowMode {
			t.Fatalf("expected default-live Enabled=true on provisioned Linux, got %+v", cfg)
		}
		if cfg.OperatorCaps.CPUMilli <= 0 || cfg.OperatorCaps.MemoryMiB <= 0 ||
			cfg.OperatorCaps.CPUMilli > cfg.ParentLimits.CPUMilli || cfg.OperatorCaps.MemoryMiB > cfg.ParentLimits.MemoryMiB ||
			len(cfg.OperatorCaps.Accelerators) != 0 {
			t.Fatalf("default-live caps must be strictly bounded CPU/RAM-only: caps=%+v parent=%+v", cfg.OperatorCaps, cfg.ParentLimits)
		}
	}

	// 1b. Default posture on a host lacking strict Linux confinement activates
	//     authoritative every-turn reasoning-only (zero fake compute claims, no shadow mode).
	roCfg, err := ConfigFromEnv(EnvOptions{
		DataDir:          dataDir,
		Getenv:           testMapGetenv(map[string]string{}),
		ProbeConfinement: func(context.Context) error { return supervisor.ErrUnsupportedEnforcement },
	})
	if err != nil {
		t.Fatalf("ConfigFromEnv default-live (unconfined fallback): %v", err)
	}
	if roCfg.Enabled || !roCfg.ReasoningOnly || roCfg.ShadowMode || roCfg.DefaultConfinementNote == "" {
		t.Fatalf("expected default ReasoningOnly=true with confinement note when confinement unavailable, got %+v", roCfg)
	}

	// 1c. Explicit NECTERE_TURNLOOP_ENABLE=0 performs clean §8.4 rollback (disabled).
	offCfg, err := ConfigFromEnv(EnvOptions{
		DataDir: dataDir,
		Getenv:  testMapGetenv(map[string]string{EnvEnable: "0"}),
	})
	if err != nil {
		t.Fatalf("ConfigFromEnv explicit disable: %v", err)
	}
	if offCfg.Enabled || offCfg.ReasoningOnly || offCfg.Active() {
		t.Fatalf("expected explicit NECTERE_TURNLOOP_ENABLE=0 to disable TurnLoop, got %+v", offCfg)
	}

	// 2. Shadow mode rejected fail-closed in every posture (default, explicit disable, explicit enable).
	for _, en := range []string{"", "0", "true"} {
		_, err := ConfigFromEnv(EnvOptions{
			DataDir: dataDir,
			Getenv: testMapGetenv(map[string]string{
				EnvEnable:     en,
				EnvShadowMode: "true",
			}),
		})
		if !errors.Is(err, ErrShadowModeForbidden) {
			t.Fatalf("enable=%q shadow=true: got err=%v, want ErrShadowModeForbidden", en, err)
		}
	}

	// 3. Unbounded caps rejected fail-closed when enabled.
	uncapped := map[string]string{EnvEnable: "1"}
	if runtime.GOOS != "linux" {
		// Hosts without parent-limit detection must supply the parent
		// envelope before validation reaches the missing operator caps.
		uncapped[EnvParentCPUMilli] = "4000"
		uncapped[EnvParentMemoryMiB] = "4096"
	}
	_, err = ConfigFromEnv(EnvOptions{
		DataDir: dataDir,
		Getenv:  testMapGetenv(uncapped),
	})
	if !errors.Is(err, contract.ErrUnboundedEnvelope) {
		t.Fatalf("missing CPU/RAM caps: got %v, want ErrUnboundedEnvelope", err)
	}

	// 4. GPU/accelerator advertising rejected fail-closed via env vars.
	for _, k := range []string{EnvGPUCaps, EnvAccelerators} {
		_, err := ConfigFromEnv(EnvOptions{
			DataDir: dataDir,
			Getenv: testMapGetenv(map[string]string{
				EnvEnable:    "1",
				EnvCPUMilli:  "4000",
				EnvMemoryMiB: "4096",
				k:            "nvidia-l4:1",
			}),
		})
		if !errors.Is(err, ErrUnsupportedGPUAdvertising) {
			t.Fatalf("%s set: got %v, want ErrUnsupportedGPUAdvertising", k, err)
		}
	}

	// 5. Production test_double rejected via both EnforcementMode and Backend.
	baseCfg := Config{
		Enabled:                 true,
		DataDir:                 dataDir,
		OperatorCaps:            contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
		ParentLimits:            contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
		EnforcementMode:         contract.EnforcementTestDouble,
		HostOS:                  "linux",
		PermittedWorkspaceRoots: []string{wsDir},
	}
	if _, _, err := Validate(baseCfg); !errors.Is(err, ErrProductionTestDoubleForbidden) {
		t.Fatalf("EnforcementTestDouble mode: got %v, want ErrProductionTestDoubleForbidden", err)
	}
	tdCfg := baseCfg
	tdCfg.EnforcementMode = ""
	tdCfg.Backend = supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
	if _, _, err := Validate(tdCfg); !errors.Is(err, ErrProductionTestDoubleForbidden) {
		t.Fatalf("TestDoubleBackend: got %v, want ErrProductionTestDoubleForbidden", err)
	}

	// 6. GPU/accelerators in OperatorCaps, ParentLimits, or Profiles rejected fail-closed.
	gpuCapCfg := baseCfg
	gpuCapCfg.EnforcementMode = contract.EnforcementCgroupV2SystemdBwrap
	gpuCapCfg.OperatorCaps.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}}
	if _, _, err := Validate(gpuCapCfg); !errors.Is(err, ErrUnsupportedGPUAdvertising) {
		t.Fatalf("OperatorCaps GPU: got %v, want ErrUnsupportedGPUAdvertising", err)
	}

	gpuProfCfg := baseCfg
	gpuProfCfg.EnforcementMode = contract.EnforcementCgroupV2SystemdBwrap
	gpuProfCfg.Profiles = map[string]contract.ResourceProfile{
		"gpu-prof": {
			ProfileID:       "gpu-prof",
			ProfileRevision: 1,
			WorkClass:       contract.WorkClassTest,
			Vector: contract.ResourceVector{
				CPUMilli:     1000,
				MemoryMiB:    1024,
				Accelerators: []contract.AcceleratorReq{{Model: "nvidia-a100", Count: 1}},
			},
			MaxRuntime: time.Minute,
		},
	}
	if _, _, err := Validate(gpuProfCfg); !errors.Is(err, ErrUnsupportedGPUAdvertising) {
		t.Fatalf("Profile GPU: got %v, want ErrUnsupportedGPUAdvertising", err)
	}

	// 7. Profile exceeding effective pool envelope rejected fail-closed.
	bigProfCfg := baseCfg
	bigProfCfg.EnforcementMode = contract.EnforcementCgroupV2SystemdBwrap
	bigProfCfg.Profiles = map[string]contract.ResourceProfile{
		"too-big": {
			ProfileID:       "too-big",
			ProfileRevision: 1,
			WorkClass:       contract.WorkClassBuild,
			Vector:          contract.ResourceVector{CPUMilli: 5000, MemoryMiB: 1024},
			MaxRuntime:      time.Minute,
		},
	}
	if _, _, err := Validate(bigProfCfg); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("oversized profile: got %v, want ErrInvalidConfig", err)
	}

	// 8. Non-Linux without AllowPGIDFallback rejected fail-closed; with explicit opt-in succeeds.
	macCfg := baseCfg
	macCfg.HostOS = "darwin"
	macCfg.EnforcementMode = contract.EnforcementCgroupV2SystemdBwrap
	if _, _, err := Validate(macCfg); !errors.Is(err, supervisor.ErrUnsupportedEnforcement) {
		t.Fatalf("darwin strict mode: got %v, want ErrUnsupportedEnforcement", err)
	}
	macCfg.EnforcementMode = contract.EnforcementProcessGroupBounded
	macCfg.AllowPGIDFallback = false
	if _, _, err := Validate(macCfg); !errors.Is(err, supervisor.ErrUnsupportedEnforcement) {
		t.Fatalf("darwin pgid without opt-in: got %v, want ErrUnsupportedEnforcement", err)
	}
	macCfg.AllowPGIDFallback = true
	if env, _, err := Validate(macCfg); err != nil {
		t.Fatalf("darwin explicit pgid opt-in: %v", err)
	} else if env.Effective.CPUMilli != 4000 || env.Effective.MemoryMiB != 4096 || len(env.Effective.Accelerators) != 0 {
		t.Fatalf("unexpected effective envelope: %+v", env.Effective)
	}
}

func TestStartDefaultReasoningOnlyWithHostClock(t *testing.T) {
	opts := EnvOptions{DataDir: t.TempDir(), HostKind: "codex", Getenv: testMapGetenv(nil)}
	switch runtime.GOOS {
	case "linux":
		// Exercise the same default on a Linux host without confinement.
		opts.ProbeConfinement = func(context.Context) error { return supervisor.ErrUnsupportedEnforcement }
	case "darwin":
		// Use the real confinement probe and host clock on macOS.
	default:
		t.Skip("requires a supported host clock")
	}
	cfg, err := ConfigFromEnv(opts)
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.ReasoningOnly || cfg.Enabled || cfg.DefaultConfinementNote == "" {
		t.Fatalf("expected default reasoning-only configuration, got %+v", cfg)
	}
	sm := testSwarmManager(t, opts.DataDir)
	stack, report, err := Start(t.Context(), sm, cfg)
	if err != nil {
		t.Fatalf("Start with native host clock: %v", err)
	}
	defer func() { _ = stack.Close(context.Background()) }()
	if !report.ReasoningActive || report.ManagedComputeEnrolled || stack.Coordinator() != nil || stack.Broker() != nil {
		t.Fatalf("unexpected reasoning-only startup: %+v", report)
	}
	if _, err := sm.InitSwarm(t.Context(), swarm.InitSwarmRequest{
		Title:             "Default TurnLoop",
		GoalPurpose:       "Commit a startup decision using the native host clock",
		CoordinatorConvID: "default-clock-coordinator",
	}); err != nil {
		t.Fatal(err)
	}
	cards, _, _, ok := sm.TurnLoopCards(0, 0)
	if !ok || len(cards) == 0 || cards[0].Phase != contract.PhaseStartup || cards[0].DecisionID == "" {
		t.Fatalf("expected committed startup decision, got %+v", cards)
	}
}

func TestInventoryOverlap_FailClosedLegacyAndExchange(t *testing.T) {
	dataDir := t.TempDir()
	wsDir := t.TempDir()

	baseCfg := Config{
		Enabled:                 true,
		DataDir:                 dataDir,
		OperatorCaps:            contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
		ParentLimits:            contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
		EnforcementMode:         contract.EnforcementCgroupV2SystemdBwrap,
		HostOS:                  "linux",
		PermittedWorkspaceRoots: []string{wsDir},
	}

	// 1. Legacy fabricaadmit env var -> fail closed.
	c1 := baseCfg
	c1.LegacyFabricaInventoryPath = filepath.Join(dataDir, "inv.json")
	if _, _, err := Validate(c1); !errors.Is(err, ErrInventoryOverlap) {
		t.Fatalf("legacy inventory env: got %v, want ErrInventoryOverlap", err)
	}

	c2 := baseCfg
	c2.LegacyFabricaStateEnvPath = filepath.Join(dataDir, "fabrica.json")
	if _, _, err := Validate(c2); !errors.Is(err, ErrInventoryOverlap) {
		t.Fatalf("legacy state env: got %v, want ErrInventoryOverlap", err)
	}

	// 2. Leftover legacy fabrica/state.json with active reservation -> fail closed.
	legacyDir := filepath.Join(dataDir, "fabrica")
	if err := os.MkdirAll(legacyDir, 0o700); err != nil {
		t.Fatalf("mkdir legacyDir: %v", err)
	}
	legacyPath := filepath.Join(legacyDir, "state.json")
	activeState, _ := json.Marshal(fabrica.State{
		Reservations: []fabrica.Reservation{{ID: "res-legacy-1", Status: fabrica.StatusActive}},
	})
	if err := os.WriteFile(legacyPath, activeState, 0o600); err != nil {
		t.Fatalf("write active legacy state: %v", err)
	}
	if _, _, err := Validate(baseCfg); !errors.Is(err, ErrInventoryOverlap) {
		t.Fatalf("active legacy disk state: got %v, want ErrInventoryOverlap", err)
	}

	// Corrupt legacy state file -> fail closed.
	if err := os.WriteFile(legacyPath, []byte("{corrupt"), 0o600); err != nil {
		t.Fatalf("write corrupt legacy state: %v", err)
	}
	if _, _, err := Validate(baseCfg); !errors.Is(err, ErrInventoryOverlap) {
		t.Fatalf("corrupt legacy disk state: got %v, want ErrInventoryOverlap", err)
	}

	// Drained (released/expired only) legacy state file -> allowed.
	drainedState, _ := json.Marshal(fabrica.State{
		Reservations: []fabrica.Reservation{
			{ID: "res-legacy-1", Status: fabrica.StatusReleased},
			{ID: "res-legacy-2", Status: fabrica.StatusExpired},
		},
	})
	if err := os.WriteFile(legacyPath, drainedState, 0o600); err != nil {
		t.Fatalf("write drained legacy state: %v", err)
	}
	if _, rep, err := Validate(baseCfg); err != nil {
		t.Fatalf("drained legacy disk state should pass: %v", err)
	} else if !rep.LegacyFabricaChecked || !rep.CPUOnlyVerified {
		t.Fatalf("unexpected inventory report: %+v", rep)
	}

	// 3. Compute exchange provider checks.
	exFix := newExchangeTestFixture(t)

	// Disabled exchange config -> allowed.
	disabledExCfg := exFix.writeVariant(t, false, 2000, 2048, t.TempDir())
	cDis := baseCfg
	cDis.ComputeConfigPath = disabledExCfg
	if _, rep, err := Validate(cDis); err != nil {
		t.Fatalf("disabled exchange config should pass: %v", err)
	} else if !rep.ExchangeConfigChecked || rep.ExchangeEnabled {
		t.Fatalf("unexpected disabled exchange report: %+v", rep)
	}

	// Unreadable exchange config -> fail closed.
	cBadEx := baseCfg
	cBadEx.ComputeConfigPath = filepath.Join(t.TempDir(), "missing-compute.json")
	if _, _, err := Validate(cBadEx); !errors.Is(err, ErrInventoryOverlap) {
		t.Fatalf("missing exchange config: got %v, want ErrInventoryOverlap", err)
	}

	// Active exchange config under strict Linux systemd+bwrap -> rejected fail-closed
	// (shared nectere-lease-*.service systemd namespace & P2P disabled for cutover).
	activeExDir := t.TempDir()
	activeExCfg := exFix.writeVariant(t, true, 2000, 2048, activeExDir)
	cStrictEx := baseCfg
	cStrictEx.ComputeConfigPath = activeExCfg
	cStrictEx.AllowDisjointExchange = true
	if _, _, err := Validate(cStrictEx); !errors.Is(err, ErrInventoryOverlap) {
		t.Fatalf("active exchange under strict systemd: got %v, want ErrInventoryOverlap", err)
	}

	// Active exchange under PGID fallback:
	// - without AllowDisjointExchange -> rejected.
	cPGIDNoOpt := baseCfg
	cPGIDNoOpt.EnforcementMode = contract.EnforcementProcessGroupBounded
	cPGIDNoOpt.AllowPGIDFallback = true
	cPGIDNoOpt.ComputeConfigPath = activeExCfg
	if _, _, err := Validate(cPGIDNoOpt); !errors.Is(err, ErrInventoryOverlap) {
		t.Fatalf("active exchange without disjoint opt-in: got %v, want ErrInventoryOverlap", err)
	}

	// - with AllowDisjointExchange but overlapping CPU/RAM (> ParentLimits) -> rejected.
	oversizedExCfg := exFix.writeVariant(t, true, 5000, 2048, t.TempDir())
	cPGIDOver := cPGIDNoOpt
	cPGIDOver.AllowDisjointExchange = true
	cPGIDOver.ComputeConfigPath = oversizedExCfg
	if _, _, err := Validate(cPGIDOver); !errors.Is(err, ErrInventoryOverlap) {
		t.Fatalf("oversized exchange CPU overlap: got %v, want ErrInventoryOverlap", err)
	}

	// - with AllowDisjointExchange and overlapping state directory -> rejected.
	overlapDirExCfg := exFix.writeVariant(t, true, 2000, 2048, filepath.Join(dataDir, "turnloop", "exchange"))
	cPGIDDir := cPGIDNoOpt
	cPGIDDir.AllowDisjointExchange = true
	cPGIDDir.ComputeConfigPath = overlapDirExCfg
	if _, _, err := Validate(cPGIDDir); !errors.Is(err, ErrInventoryOverlap) {
		t.Fatalf("overlapping exchange state dir: got %v, want ErrInventoryOverlap", err)
	}

	// - with AllowDisjointExchange, disjoint dir, and Commons(4000m,4096MiB) + Exchange(2000m,2048MiB) <= Parent(8000m,8192MiB) -> ACCEPTED!
	cPGIDOK := cPGIDNoOpt
	cPGIDOK.AllowDisjointExchange = true
	cPGIDOK.ComputeConfigPath = activeExCfg
	if _, rep, err := Validate(cPGIDOK); err != nil {
		t.Fatalf("provably disjoint exchange partition should pass: %v", err)
	} else if !rep.ExchangeDisjointProven || rep.ExchangeCPUMilli != 2000 || rep.ExchangeMemoryMiB != 2048 {
		t.Fatalf("unexpected disjoint report: %+v", rep)
	}
}

func TestStartDispatchReceiptsDiagnosticsAndEventPump_ProcessGroupRealOS(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix PGID backend test")
	}
	ctx := context.Background()
	dataDir := t.TempDir()
	wsDir := t.TempDir()
	outsideDir := t.TempDir()
	sockPath := makeShortSocketPath(t)
	clk := testClock(t)
	sm := testSwarmManager(t, dataDir)

	var decisionCount atomic.Int64
	var lastDecisionSwarm atomic.Value

	cfg := Config{
		Enabled:                 true,
		DataDir:                 dataDir,
		SocketPath:              sockPath,
		PoolID:                  "pool-pgid-integ",
		PoolIncarnation:         "inc-pgid-1",
		RunnerID:                "runner-pgid-1",
		OperatorPrincipal:       "local:tester",
		HostRuntime:             contract.RuntimeAntigravity,
		OperatorCaps:            contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
		ParentLimits:            contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
		EnforcementMode:         contract.EnforcementProcessGroupBounded,
		HostOS:                  runtime.GOOS,
		AllowPGIDFallback:       true,
		PermittedWorkspaceRoots: []string{wsDir},
		Clock:                   clk,
		BrokerConfig: buildbroker.Config{
			TreeHashProvider: func(context.Context, string) (string, string, error) {
				return "commit-abc123", strings.Repeat("1", 64), nil
			},
			PkgClosureProvider: func(context.Context, string, []string) (string, error) {
				return strings.Repeat("2", 64), nil
			},
		},
		OnDecision: func(swarmID string, detail evidence.TurnDetail) {
			decisionCount.Add(1)
			lastDecisionSwarm.Store(swarmID)
		},
	}

	stack, startRep, err := Start(ctx, sm, cfg)
	if err != nil {
		t.Fatalf("bootstrap.Start: %v", err)
	}
	defer func() { _ = stack.Close(context.Background()) }()

	if startRep.Phase != admission.PhaseActive {
		t.Fatalf("StartReport.Phase=%s, want active", startRep.Phase)
	}
	if startRep.OwnerEpoch != 1 {
		t.Fatalf("StartReport.OwnerEpoch=%d, want 1", startRep.OwnerEpoch)
	}
	if startRep.SocketPath != sockPath {
		t.Fatalf("StartReport.SocketPath=%q, want %q", startRep.SocketPath, sockPath)
	}
	if sm.TurnLoop() == nil {
		t.Fatalf("expected swarm.Manager TurnLoop attached")
	}

	// Initialize a real swarm on swarm.Manager so TurnLoop startup & pool events
	// evaluate against live swarm state.
	swSnap, err := sm.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Bootstrap Integration Swarm",
		GoalPurpose:       "Verify end-to-end TurnLoop and Fabrica Commons dispatch",
		CoordinatorConvID: "conv-coord-integ",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	// 1. Unauthenticated BuildBroker call (no CallerMeta) MUST fail closed.
	_, err = stack.Broker().Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "version"},
	})
	if !errors.Is(err, contract.ErrAuthorityDenied) && !errors.Is(err, brokeradapter.ErrAuthFailed) {
		t.Fatalf("unauthenticated broker.Run: got %v, want authority denied", err)
	}

	// 2. Workspace outside PermittedWorkspaceRoots MUST fail closed.
	validMeta := map[string]string{
		brokeradapter.MetaAuthKind:     string(contract.AuthBoundedLocalRun),
		brokeradapter.MetaLocalRunID:   "run-pgid-1",
		brokeradapter.MetaAuthorizedBy: "local:tester",
		brokeradapter.MetaRunExpiresAt: clk.NowUTC().Add(time.Hour).Format(time.RFC3339Nano),
		brokeradapter.MetaRootSwarmID:  swSnap.SwarmID,
	}
	_, err = stack.Broker().Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: outsideDir,
		Argv:         []string{"go", "version"},
		CallerMeta:   validMeta,
	})
	if !errors.Is(err, contract.ErrAuthorityDenied) && !errors.Is(err, brokeradapter.ErrAuthFailed) {
		t.Fatalf("outside workspace broker.Run: got %v, want authority denied", err)
	}

	// 3. Authorized real OS execution through strict managed BuildBroker + PGID supervisor.
	runRes1, err := stack.Broker().Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "version"},
		CallerMeta:   validMeta,
	})
	if err != nil {
		t.Fatalf("authorized broker.Run #1: %v", err)
	}
	if runRes1.Receipt.ExitCode != 0 {
		t.Fatalf("expected exit 0, got %d (stdout=%q)", runRes1.Receipt.ExitCode, runRes1.Receipt.StdoutTail)
	}
	if err := buildbroker.VerifyExecutionReceipt(runRes1.Receipt, stack.Broker().PublicKey()); err != nil {
		t.Fatalf("VerifyReceipt failed: %v", err)
	}
	if runRes1.CacheHit {
		t.Fatalf("first run must be cache miss")
	}

	// 4. Repeat call serves from ReceiptCache with 0 extra pool grants!
	grantsBeforeCache := stack.BrokerAdapter().Stats().GrantsIssued
	runRes2, err := stack.Broker().Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "version"},
		CallerMeta:   validMeta,
	})
	if err != nil {
		t.Fatalf("cached broker.Run #2: %v", err)
	}
	if !runRes2.CacheHit {
		t.Fatalf("second identical run must be cache hit")
	}
	if got := stack.BrokerAdapter().Stats().GrantsIssued; got != grantsBeforeCache {
		t.Fatalf("cache hit must consume 0 extra grants: before=%d after=%d", grantsBeforeCache, got)
	}

	// 5. Concurrent single-flight coalescing on a fresh cache-bypassing command
	// issues at most 1 grant and 1 execution for 2 callers!
	grantsBeforeSF := stack.BrokerAdapter().Stats().GrantsIssued
	execsBeforeSF := stack.Broker().Stats().Executions
	var wg sync.WaitGroup
	sfErrs := make([]error, 2)
	sfRes := make([]buildbroker.RunResult, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sfRes[idx], sfErrs[idx] = stack.Broker().Run(ctx, buildbroker.RunRequest{
				WorkspaceDir: wsDir,
				Argv:         []string{"go", "env", "GOOS"},
				CallerMeta:   validMeta,
			})
		}(i)
	}
	wg.Wait()
	for i, e := range sfErrs {
		if e != nil {
			t.Fatalf("single-flight caller %d failed: %v", i, e)
		}
		if err := buildbroker.VerifyExecutionReceipt(sfRes[i].Receipt, stack.Broker().PublicKey()); err != nil {
			t.Fatalf("single-flight receipt %d invalid: %v", i, err)
		}
	}
	if stack.BrokerAdapter().Stats().GrantsIssued-grantsBeforeSF != 1 {
		t.Fatalf("expected exactly 1 grant for single-flight pair, got %d", stack.BrokerAdapter().Stats().GrantsIssued-grantsBeforeSF)
	}
	if stack.Broker().Stats().Executions-execsBeforeSF != 1 {
		t.Fatalf("expected exactly 1 execution for single-flight pair, got %d", stack.Broker().Stats().Executions-execsBeforeSF)
	}

	// 6. Driver event ingestion (noise ignored, real Exec event evaluated) + pressure update.
	normNoise, _, err := stack.ObserveDriverEvent(ctx, cogito.StreamIdentity{
		Runtime:            contract.RuntimeExec,
		Source:             contract.SourceExec,
		Mode:               cogito.ModeDriver,
		SwarmID:            swSnap.SwarmID,
		RootSwarmID:        swSnap.SwarmID,
		MemberName:         "exec-1",
		MemberRole:         contract.RoleExec,
	}, cogito.ExecRawEvent{
		Type: "heartbeat",
	})
	if err != nil {
		t.Fatalf("ObserveDriverEvent noise: %v", err)
	}
	if normNoise.Emitted {
		t.Fatalf("heartbeat noise must not emit turn event")
	}

	normReal, cyc, err := stack.ObserveDriverEvent(ctx, cogito.StreamIdentity{
		Runtime:     contract.RuntimeExec,
		Source:      contract.SourceExec,
		Mode:        cogito.ModeDriver,
		SwarmID:     swSnap.SwarmID,
		RootSwarmID: swSnap.SwarmID,
		MemberName:  "exec-1",
		MemberRole:  contract.RoleExec,
	}, cogito.ExecRawEvent{
		RawMetadata: cogito.RawMetadata{
			LogicalTurnID: "turn-exec-1",
			ObservedAtUTC: clk.NowUTC(),
			BootElapsed:   clk.BootElapsed(),
			Progress:      contract.ProgressDelta{VerifiedCheckpoints: 1},
		},
		Type:          "turn_result",
		OK:            true,
		ZeroLLMTokens: true,
	})
	if err != nil {
		t.Fatalf("ObserveDriverEvent real: %v", err)
	}
	if !normReal.Emitted || cyc.Batch.DecisionID == "" {
		t.Fatalf("expected emitted real exec turn decision, got emitted=%v decision=%q", normReal.Emitted, cyc.Batch.DecisionID)
	}

	if err := stack.SetPressure(ctx, contract.ResourcePressure{MemoryPressureHigh: true}); err != nil {
		t.Fatalf("SetPressure: %v", err)
	}

	// Wait briefly for non-polling event pump to observe pool release events.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		diag, dErr := stack.Diagnostics(ctx)
		if dErr == nil && diag.PumpCycles >= 2 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// 7. Verify operator DiagnosticsReport.
	diag, err := stack.Diagnostics(ctx)
	if err != nil {
		t.Fatalf("Diagnostics: %v", err)
	}
	if diag.PoolID != "pool-pgid-integ" || diag.OwnerEpoch != 1 || diag.Phase != admission.PhaseActive {
		t.Fatalf("unexpected diagnostics header: %+v", diag)
	}
	if diag.TurnLoopStats.ExtraInferenceCalls != 0 {
		t.Fatalf("ExtraInferenceCalls=%d, want 0", diag.TurnLoopStats.ExtraInferenceCalls)
	}
	if diag.UIRevision == 0 {
		t.Fatalf("expected positive UIRevision")
	}
	if len(diag.CoverageMatrix) != 7 {
		t.Fatalf("expected truthful 7-runtime coverage matrix, got %d", len(diag.CoverageMatrix))
	}
	if diag.PoolStatus.RunningCount != 0 || diag.PoolStatus.HeldCount != 0 || diag.PoolStatus.QuarantinedCount != 0 {
		t.Fatalf("expected all settled holds closed, got %+v", diag.PoolStatus)
	}
	if decisionCount.Load() == 0 {
		t.Fatalf("expected OnDecision callback fired")
	}

	// 8. Graceful Close releases exclusive lock so restart bumps OwnerEpoch cleanly.
	if err := stack.Close(ctx); err != nil {
		t.Fatalf("stack.Close: %v", err)
	}
	if err := stack.Close(ctx); err != nil {
		t.Fatalf("idempotent second Close: %v", err)
	}
	if sm.TurnLoop() != nil {
		t.Fatalf("expected TurnLoop detached after Close")
	}

	// Reopen on same durable dataDir -> OwnerEpoch must advance to 2 cleanly.
	stack2, startRep2, err := Start(ctx, sm, cfg)
	if err != nil {
		t.Fatalf("restart bootstrap.Start: %v", err)
	}
	defer func() { _ = stack2.Close(context.Background()) }()
	if startRep2.OwnerEpoch != 2 {
		t.Fatalf("restarted OwnerEpoch=%d, want 2", startRep2.OwnerEpoch)
	}
	recRep, err := stack2.Recover(ctx)
	if err != nil {
		t.Fatalf("stack2.Recover: %v", err)
	}
	if recRep.Admission.Phase != admission.PhaseActive || recRep.Admission.OwnerEpoch != 2 {
		t.Fatalf("unexpected RecoveryReport: %+v", recRep)
	}
}

func TestVisibilityBoundaryFaultsAndRestartRecovery(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix PGID backend test")
	}
	ctx := context.Background()
	dataDir := t.TempDir()
	wsDir := t.TempDir()
	clk := testClock(t)
	sm := testSwarmManager(t, dataDir)

	makeCfg := func(faults *StartFaultHooks) Config {
		return Config{
			Enabled:                 true,
			DataDir:                 dataDir,
			PoolID:                  "pool-fault-recovery",
			PoolIncarnation:         "inc-fault-1",
			RunnerID:                "runner-fault-1",
			OperatorPrincipal:       "local:tester",
			OperatorCaps:            contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
			ParentLimits:            contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 8192},
			EnforcementMode:         contract.EnforcementProcessGroupBounded,
			HostOS:                  runtime.GOOS,
			AllowPGIDFallback:       true,
			PermittedWorkspaceRoots: []string{wsDir},
			Clock:                   clk,
			StartFaults:             faults,
		}
	}

	// Boundary 1: Interruption strictly BEFORE Cutover -> zero lock, zero epoch bump.
	_, _, err := Start(ctx, sm, makeCfg(&StartFaultHooks{
		BeforeCutover: func(context.Context) error { return ErrStartupFaultInjected },
	}))
	if !errors.Is(err, ErrStartupFaultInjected) {
		t.Fatalf("BeforeCutover: got %v, want ErrStartupFaultInjected", err)
	}
	if sm.TurnLoop() != nil {
		t.Fatalf("BeforeCutover left TurnLoop attached")
	}

	// Boundary 2: Interruption AFTER Cutover (epoch=1 committed) and BEFORE TurnLoop.
	_, _, err = Start(ctx, sm, makeCfg(&StartFaultHooks{
		AfterCutoverBeforeTurnLoop: func(context.Context, *admission.Coordinator) error { return ErrStartupFaultInjected },
	}))
	if !errors.Is(err, ErrStartupFaultInjected) {
		t.Fatalf("AfterCutoverBeforeTurnLoop: got %v, want ErrStartupFaultInjected", err)
	}
	if sm.TurnLoop() != nil {
		t.Fatalf("AfterCutoverBeforeTurnLoop left TurnLoop attached")
	}

	// Boundary 3: Interruption AFTER TurnLoop (epoch=2 committed) and BEFORE ManagedBroker.
	_, _, err = Start(ctx, sm, makeCfg(&StartFaultHooks{
		AfterTurnLoopBeforeBroker: func(context.Context, *admission.Coordinator) error { return ErrStartupFaultInjected },
	}))
	if !errors.Is(err, ErrStartupFaultInjected) {
		t.Fatalf("AfterTurnLoopBeforeBroker: got %v, want ErrStartupFaultInjected", err)
	}
	if sm.TurnLoop() != nil {
		t.Fatalf("AfterTurnLoopBeforeBroker failed to roll back TurnLoop attachment")
	}

	// Boundary 4: Interruption AFTER ManagedBroker (epoch=3 committed) and BEFORE EventPump.
	_, _, err = Start(ctx, sm, makeCfg(&StartFaultHooks{
		AfterBrokerBeforeEventPump: func(context.Context, *admission.Coordinator) error { return ErrStartupFaultInjected },
	}))
	if !errors.Is(err, ErrStartupFaultInjected) {
		t.Fatalf("AfterBrokerBeforeEventPump: got %v, want ErrStartupFaultInjected", err)
	}
	if sm.TurnLoop() != nil {
		t.Fatalf("AfterBrokerBeforeEventPump failed to roll back TurnLoop attachment")
	}

	// Recovery: clean Start succeeds with zero lock leaks, consistent state, and monotonic OwnerEpoch=4!
	stack, rep, err := Start(ctx, sm, makeCfg(nil))
	if err != nil {
		t.Fatalf("clean recovery Start failed: %v", err)
	}
	defer func() { _ = stack.Close(context.Background()) }()
	if rep.OwnerEpoch != 4 {
		t.Fatalf("expected OwnerEpoch=4 after 3 post-cutover interruptions, got %d", rep.OwnerEpoch)
	}
	if rep.Phase != admission.PhaseActive || sm.TurnLoop() == nil {
		t.Fatalf("expected consistent active stack after recovery: phase=%s", rep.Phase)
	}
}

func TestStart_AllowsExchangeBooleanMatrix(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix PGID backend test")
	}
	ctx := context.Background()
	clk := testClock(t)
	exFix := newExchangeTestFixture(t)

	newBaseCfg := func(t *testing.T) (string, Config) {
		t.Helper()
		dataDir := t.TempDir()
		wsDir := t.TempDir()
		return dataDir, Config{
			Enabled:                 true,
			DataDir:                 dataDir,
			PoolID:                  "pool-exchange-matrix",
			PoolIncarnation:         "inc-ex-1",
			RunnerID:                "runner-ex-1",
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

	t.Run("absent_exchange_config_disallows_serve", func(t *testing.T) {
		dataDir, cfg := newBaseCfg(t)
		sm := testSwarmManager(t, dataDir)
		stack, rep, err := Start(ctx, sm, cfg)
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = stack.Close(context.Background()) }()
		if rep.AllowsExchange || stack.AllowsExchangeServe() {
			t.Fatalf("absent exchange config must yield AllowsExchange=false, got rep=%v method=%v", rep.AllowsExchange, stack.AllowsExchangeServe())
		}
		if rep.InventoryCheck.ExchangeConfigChecked || rep.InventoryCheck.ExchangeEnabled || rep.InventoryCheck.ExchangeDisjointProven {
			t.Fatalf("unexpected inventory check for absent exchange: %+v", rep.InventoryCheck)
		}
	})

	t.Run("disabled_exchange_config_never_allows_serve", func(t *testing.T) {
		dataDir, cfg := newBaseCfg(t)
		exStateDir := filepath.Join(t.TempDir(), "disabled-ex-state")
		cfg.ComputeConfigPath = exFix.writeVariant(t, false, 2000, 2048, exStateDir)
		sm := testSwarmManager(t, dataDir)

		stack, rep, err := Start(ctx, sm, cfg)
		if err != nil {
			t.Fatalf("Start with disabled exchange: %v", err)
		}
		defer func() { _ = stack.Close(context.Background()) }()

		if !rep.InventoryCheck.ExchangeConfigChecked || rep.InventoryCheck.ExchangeEnabled || rep.InventoryCheck.ExchangeDisjointProven {
			t.Fatalf("unexpected inventory check for disabled exchange: %+v", rep.InventoryCheck)
		}
		if rep.AllowsExchange || stack.AllowsExchangeServe() {
			t.Fatalf("disabled exchange config MUST yield AllowsExchange=false so exchange.Serve cannot open provider.sqlite/compute.sock (rep=%v method=%v)",
				rep.AllowsExchange, stack.AllowsExchangeServe())
		}
		entries, err := os.ReadDir(exStateDir)
		if err != nil {
			t.Fatalf("ReadDir disabled exchange state: %v", err)
		}
		if len(entries) != 0 {
			t.Fatalf("disabled exchange state dir must remain empty (no provider.sqlite/compute.sock), found %d entries", len(entries))
		}
	})

	t.Run("enabled_overlapping_exchange_refused_fail_closed", func(t *testing.T) {
		dataDir, cfg := newBaseCfg(t)
		cfg.AllowDisjointExchange = true
		cfg.ComputeConfigPath = exFix.writeVariant(t, true, 5000, 2048, filepath.Join(t.TempDir(), "overlap-ex-state"))
		sm := testSwarmManager(t, dataDir)

		stack, _, err := Start(ctx, sm, cfg)
		if !errors.Is(err, ErrInventoryOverlap) {
			if stack != nil {
				_ = stack.Close(context.Background())
			}
			t.Fatalf("overlapping exchange Start: got err=%v, want ErrInventoryOverlap", err)
		}
		if sm.TurnLoop() != nil {
			t.Fatalf("rejected overlapping startup must leave TurnLoop nil")
		}
	})

	t.Run("enabled_disjoint_exchange_allows_serve", func(t *testing.T) {
		dataDir, cfg := newBaseCfg(t)
		cfg.AllowDisjointExchange = true
		cfg.ComputeConfigPath = exFix.writeVariant(t, true, 2000, 2048, filepath.Join(t.TempDir(), "disjoint-ex-state"))
		sm := testSwarmManager(t, dataDir)

		stack, rep, err := Start(ctx, sm, cfg)
		if err != nil {
			t.Fatalf("Start with provably disjoint exchange: %v", err)
		}
		defer func() { _ = stack.Close(context.Background()) }()

		if !rep.InventoryCheck.ExchangeConfigChecked || !rep.InventoryCheck.ExchangeEnabled || !rep.InventoryCheck.ExchangeDisjointProven {
			t.Fatalf("expected enabled+disjoint inventory check, got %+v", rep.InventoryCheck)
		}
		if !rep.AllowsExchange || !stack.AllowsExchangeServe() {
			t.Fatalf("enabled provably-disjoint exchange must yield AllowsExchange=true (rep=%v method=%v)",
				rep.AllowsExchange, stack.AllowsExchangeServe())
		}
	})
}

func TestConfigFromEnvDeliberationAndStarterControls(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	// Invalid NECTERE_STARTER_MEMORIA fails closed.
	_, err := ConfigFromEnv(EnvOptions{
		DataDir: dataDir,
		Getenv: func(k string) string {
			switch k {
			case EnvReasoningEnable:
				return "1"
			case EnvStarterMemoria:
				return "maybe"
			default:
				return ""
			}
		},
	})
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for invalid NECTERE_STARTER_MEMORIA, got %v", err)
	}

	// Valid NECTERE_STARTER_MEMORIA=0 + NECTERE_TURNLOOP_DISABLE_DELIBERATION=1 propagate cleanly.
	cfg, err := ConfigFromEnv(EnvOptions{
		DataDir: dataDir,
		Getenv: func(k string) string {
			switch k {
			case EnvReasoningEnable:
				return "1"
			case EnvStarterMemoria:
				return "0"
			case EnvDisableDeliberation:
				return "1"
			default:
				return ""
			}
		},
	})
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	if cfg.StarterEnabled == nil || *cfg.StarterEnabled || !cfg.DisableDeliberation {
		t.Fatalf("expected StarterEnabled=false and DisableDeliberation=true, got %+v", cfg)
	}

	// Start in reasoning-only mode with defaults (StarterEnabled=nil -> active, Deliberation enabled)
	// and verify DeliberativeEvaluator + StarterMemoriaStatus are wired cleanly.
	cfgDefault, err := ConfigFromEnv(EnvOptions{
		DataDir: filepath.Join(t.TempDir(), "default"),
		Getenv: func(k string) string {
			if k == EnvReasoningEnable {
				return "1"
			}
			return ""
		},
	})
	if err != nil {
		t.Fatalf("ConfigFromEnv default: %v", err)
	}
	cfgDefault.Clock = testClock(t)
	sm := testSwarmManager(t, cfgDefault.DataDir)
	stack, _, err := Start(ctx, sm, cfgDefault)
	if err != nil {
		t.Fatalf("Start reasoning-only: %v", err)
	}
	defer func() { _ = stack.Close(context.Background()) }()

	if stack.TurnLoop() == nil || stack.TurnLoop().Service() == nil || stack.TurnLoop().Service().Deliberative() == nil {
		t.Fatalf("expected bootstrap Stack to wire DeliberativeEvaluator into runtime.Service")
	}
	if st, ok := stack.Evidence().StarterMemoriaStatus(); !ok || st.AdvisoryMode == "" {
		t.Fatalf("expected bootstrap Stack to record initial redacted StarterMemoriaStatus, got ok=%v st=%+v", ok, st)
	}
}
