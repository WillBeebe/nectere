package main

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nectere/v2/internal/fabricaadmit"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/harness/antigravity"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	turnloopbootstrap "github.com/WillBeebe/nectere/v2/internal/turnloop/bootstrap"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
)

// newDagRunnerTurnObserver returns the non-blocking harness.TurnEventSink
// attached to harness.Config.TurnObserver in buildDriverConfig. Events emitted
// before swarmMgrRef is populated, while TurnLoop is disabled, or after
// shutdown are ignored safely without blocking driver pumps.
func newDagRunnerTurnObserver(swarmMgrRef *atomic.Pointer[swarm.Manager]) harness.TurnEventSink {
	return func(ev harness.DriverTurnEvent) {
		if swarmMgrRef == nil {
			return
		}
		if sm := swarmMgrRef.Load(); sm != nil {
			sm.ObserveHarnessTurnEvent(ev)
		}
	}
}

// dagRunnerDriverWiring records the actual runtime identity and honest live
// TurnObserver capability of the driver mounted by dag-runner.
type dagRunnerDriverWiring struct {
	HostKind         string
	Runtime          contract.RuntimeKind
	DriverHooksWired bool
	WiredRuntimes    []contract.RuntimeKind
}

// inspectDagRunnerDriverWiring derives truthful host runtime and driver-hook
// coverage status from the actual opened driver. Offline fallback drivers,
// unconfigured nil-client Antigravity drivers, disconnected/closed drivers, and
// drivers opened without a TurnObserver never report DriverHooksWired=true.
func inspectDagRunnerDriverWiring(host, driverHost string, drv harness.Driver, observerWired bool) dagRunnerDriverWiring {
	effectiveHost := strings.TrimSpace(driverHost)
	if effectiveHost == "agent-plugins" {
		effectiveHost = ""
	}
	var drvMeta harness.Meta
	if drv != nil {
		drvMeta = drv.DriverMeta()
		if metaName := strings.TrimSpace(drvMeta.Name); metaName != "" && metaName != "agent-plugins" {
			effectiveHost = metaName
		}
	}
	if effectiveHost == "" {
		effectiveHost = strings.TrimSpace(host)
	}

	rt, known := turnloopbootstrap.ParseRuntimeKind(effectiveHost)
	if !known {
		rt = turnloopbootstrap.HostKindToRuntime(effectiveHost)
	}

	connected := false
	if drv != nil {
		if _, isOffline := drv.(*offlineDriver); !isOffline {
			connected = drvMeta.Connected
			if ag, ok := drv.(*antigravity.Driver); ok && ag.Client() == nil {
				connected = false
			}
		}
	}

	wired := connected && observerWired && known && rt != contract.RuntimeExec
	var wiredRuntimes []contract.RuntimeKind
	if wired {
		wiredRuntimes = []contract.RuntimeKind{rt}
	}
	return dagRunnerDriverWiring{
		HostKind:         effectiveHost,
		Runtime:          rt,
		DriverHooksWired: wired,
		WiredRuntimes:    wiredRuntimes,
	}
}

// applyDagRunnerDriverWiring applies honest mounted-driver runtime and
// TurnObserver wiring metadata to an active TurnLoop bootstrap Config.
func applyDagRunnerDriverWiring(cfg *turnloopbootstrap.Config, wiring dagRunnerDriverWiring) {
	if cfg == nil || !cfg.Active() {
		return
	}
	cfg.HostRuntime = wiring.Runtime
	cfg.DriverHooksWired = wiring.DriverHooksWired
	cfg.WiredDriverRuntimes = slices.Clone(wiring.WiredRuntimes)
}

// loadDagRunnerTurnLoopConfig resolves Revision 5 native TurnLoop & Fabrica
// Commons production bootstrap controls for dag-runner. Default posture on
// main is authoritative live activation (Revision 5 §8.4, NO shadow mode):
// full managed compute + every-turn reasoning on provisioned Linux hosts, or
// authoritative reasoning-only when Linux confinement is unavailable. Setting
// NECTERE_TURNLOOP_ENABLE=0 explicitly disables activation (emergency rollback).
// Complete preflight validation runs fail-closed BEFORE any daemon state opens.
func loadDagRunnerTurnLoopConfig(
	dataDir, pluginDataDir, host, runnerID string,
	getenv func(string) string,
) (turnloopbootstrap.Config, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	cfg, err := turnloopbootstrap.ConfigFromEnv(turnloopbootstrap.EnvOptions{
		DataDir:                    dataDir,
		PluginDataDir:              pluginDataDir,
		HostKind:                   host,
		RunnerID:                   runnerID,
		LegacyFabricaInventoryPath: getenv(fabricaadmit.InventoryEnv),
		LegacyFabricaStateEnvPath:  getenv(fabricaadmit.StateEnv),
		ComputeConfigPath:          getenv(exchange.ConfigEnv),
		Getenv:                     getenv,
	})
	if err != nil {
		return turnloopbootstrap.Config{}, err
	}
	if !cfg.Active() {
		return cfg, nil
	}
	if _, _, err := turnloopbootstrap.Validate(cfg); err != nil {
		return turnloopbootstrap.Config{}, err
	}
	return cfg, nil
}

// startDagRunnerTurnLoop boots the strict, authoritative Revision 5 stack on
// swarmMgr (either full managed-compute+reasoning when cfg.Enabled is true, or
// every-turn reasoning-only when cfg.ReasoningOnly is true). When inactive, it
// returns (nil, StartReport{}, nil) without live activation. Never falls back
// to unmanaged BuildBroker or shadow mode on error.
func startDagRunnerTurnLoop(
	ctx context.Context,
	swarmMgr *swarm.Manager,
	dataDir string,
	cfg turnloopbootstrap.Config,
	hostCap buildbroker.HostCapacityProvider,
) (*turnloopbootstrap.Stack, turnloopbootstrap.StartReport, error) {
	if !cfg.Active() {
		return nil, turnloopbootstrap.StartReport{}, nil
	}
	if cfg.Enabled {
		if cfg.BrokerConfig.CacheDBPath == "" && dataDir != "" {
			cfg.BrokerConfig.CacheDBPath = filepath.Join(dataDir, "build_broker_receipts.db")
		}
		if cfg.BrokerConfig.HostCapacityProvider == nil {
			cfg.BrokerConfig.HostCapacityProvider = hostCap
		}
		if cfg.BrokerConfig.Authorizer == nil {
			cfg.BrokerConfig.Authorizer = newBuildBrokerAuthorizer(swarmMgr)
		}
	}
	return turnloopbootstrap.Start(ctx, swarmMgr, cfg)
}

// wireDagRunnerTurnLoopServer binds committed TurnLoop decisions to AuxPane's
// coalesced read-only SSE refresh signal (GET /api/swarms/{id}/decision-cards).
func wireDagRunnerTurnLoopServer(stack *turnloopbootstrap.Stack, srv *server.Server) {
	if stack == nil || srv == nil {
		return
	}
	stack.SetDecisionNotifier(func(swarmID string, _ evidence.TurnDetail) {
		srv.NotifyDecisionCard(swarmID)
	})
}

// canStartDagRunnerExchangeServe guards exchange.Serve startup so a disabled,
// absent, or overlapping compute exchange provider never starts alongside an
// active Fabrica Commons Stack. Returns true when stack is nil (default-off
// legacy path) or when stack explicitly proved an enabled disjoint partition.
func canStartDagRunnerExchangeServe(stack *turnloopbootstrap.Stack) bool {
	if stack == nil {
		return true
	}
	return stack.AllowsExchangeServe()
}

// maybeStartDagRunnerExchangeServe executes the exact dag-runner Comlink
// callback guard for exchange.Serve. It starts serveFn (defaulting to
// exchange.Serve) ONLY when computeConfigPath is non-empty AND
// canStartDagRunnerExchangeServe(stack) is true.
func maybeStartDagRunnerExchangeServe(
	lc *comlinkLifecycle,
	cb *comlinkbridge.Bridge,
	computeConfigPath string,
	stack *turnloopbootstrap.Stack,
	serveFn func(context.Context, *comlinkbridge.Bridge, string) error,
) bool {
	path := strings.TrimSpace(computeConfigPath)
	if path == "" || !canStartDagRunnerExchangeServe(stack) {
		return false
	}
	if serveFn == nil {
		serveFn = exchange.Serve
	}
	var ctx context.Context
	if lc != nil {
		lc.computeDone = make(chan struct{})
		ctx = lc.ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	go func() {
		if lc != nil {
			defer close(lc.computeDone)
		}
		if err := serveFn(ctx, cb, path); err != nil {
			log.Printf("[dag-runner] compute provider unavailable: %v", err)
		}
	}()
	return true
}

// closeDagRunnerTurnLoop performs bounded graceful shutdown of the active
// TurnLoop and Fabrica Commons stack during daemon exit.
func closeDagRunnerTurnLoop(stack *turnloopbootstrap.Stack, timeout time.Duration) {
	if stack == nil {
		return
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := stack.Close(ctx); err != nil {
		log.Printf("[dag-runner] warning: turnloop shutdown error: %v", err)
	}
}
