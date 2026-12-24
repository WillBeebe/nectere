package main

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/harness/antigravity"
	"github.com/WillBeebe/nectere/v2/internal/reproduction"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	turnloopbootstrap "github.com/WillBeebe/nectere/v2/internal/turnloop/bootstrap"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/speculum"
	"github.com/WillBeebe/speculum/capsule"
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
		LegacyFabricaInventoryPath: getenv("NECTERE_FABRICA_INVENTORY"),
		LegacyFabricaStateEnvPath:  getenv("NECTERE_FABRICA_STATE"),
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
// callback guard for exchange startup. It starts serveFn ONLY when
// computeConfigPath is non-empty AND canStartDagRunnerExchangeServe(stack) is
// true. When serveFn is nil and stack has managed compute enrolled, it serves
// the exchange over the unified commons.Service ComputeStore instead of a
// separate SQLite ledger.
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
		if stack != nil && stack.ManagedComputeEnrolled() {
			if coord := stack.Coordinator(); coord != nil {
				if owner := coord.Owner(); owner != nil {
					serveFn = func(ctx context.Context, bridge *comlinkbridge.Bridge, cfgPath string) error {
						return exchange.ServeWithStore(ctx, bridge, cfgPath, func(openCtx context.Context, exCfg exchange.Config, grantKey ed25519.PrivateKey) (compute.Store, error) {
							iso := ""
							if profiles := exCfg.AllProfiles(); len(profiles) > 0 {
								iso = profiles[0].Isolation
							}
							cs, err := owner.ComputeStore(commons.ComputeStoreConfig{
								Key:       grantKey,
								Isolation: iso,
							})
							if err != nil {
								return nil, err
							}
							if err := cs.Ready(openCtx); err != nil {
								_ = cs.Close()
								return nil, err
							}
							return cs, nil
						})
					}
				}
			}
		}
		if serveFn == nil {
			serveFn = exchange.Serve
		}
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

func parseSpeculumPublicKey(raw string) (nex.Public, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nex.Public{}, false
	}
	if idx := strings.IndexByte(s, 0); idx >= 0 {
		s = s[idx+1:]
	}
	var pub nex.Public
	if err := json.Unmarshal([]byte(s), &pub); err != nil {
		return nex.Public{}, false
	}
	if err := speculum.ValidatePublicKey(pub); err != nil {
		return nex.Public{}, false
	}
	return pub, true
}

func resolveSwarmWorkspaceRoot(swarmMgr *swarm.Manager, swarmID string) string {
	if swarmMgr == nil || strings.TrimSpace(swarmID) == "" {
		return ""
	}
	snap, ok := swarmMgr.GetSwarmReadOnly(swarmID)
	if !ok || snap == nil {
		return ""
	}
	for _, rawURI := range snap.WorkspaceURIs {
		trimmed := strings.TrimSpace(rawURI)
		if trimmed == "" {
			continue
		}
		trimmed = strings.TrimPrefix(trimmed, "file://")
		if filepath.IsAbs(trimmed) {
			return trimmed
		}
	}
	return ""
}

func resolveSwarmTaskPackages(swarmMgr *swarm.Manager, swarmID, taskName string) []string {
	if swarmMgr == nil || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(taskName) == "" {
		return []string{"./..."}
	}
	snap, ok := swarmMgr.GetSwarmReadOnly(swarmID)
	if !ok || snap == nil {
		return []string{"./..."}
	}
	t := snap.Tasks[taskName]
	if t == nil {
		return []string{"./..."}
	}
	wsRoot := resolveSwarmWorkspaceRoot(swarmMgr, swarmID)
	seen := make(map[string]struct{})
	pkgs := make([]string, 0, len(t.OwnedPaths))
	for _, owned := range t.OwnedPaths {
		rel := strings.TrimSpace(owned)
		if rel == "" {
			continue
		}
		if filepath.IsAbs(rel) && wsRoot != "" {
			if r, err := filepath.Rel(wsRoot, rel); err == nil {
				rel = r
			}
		}
		if !strings.HasSuffix(rel, ".go") {
			continue
		}
		dir := filepath.ToSlash(filepath.Dir(rel))
		pkg := "./" + strings.TrimPrefix(dir, "./")
		if dir == "." {
			pkg = "."
		}
		if _, dup := seen[pkg]; !dup {
			seen[pkg] = struct{}{}
			pkgs = append(pkgs, pkg)
		}
	}
	if len(pkgs) == 0 {
		return []string{"./..."}
	}
	return pkgs
}

type comlinkSpeculumProvider struct {
	exec     swarm.RemoteSpeculumExecutor
	peerNum  string
	swarmID  string
	taskName string
}

func (p *comlinkSpeculumProvider) Name() string {
	return "comlink:" + p.peerNum
}

func (p *comlinkSpeculumProvider) Execute(ctx context.Context, req capsule.ExecutionRequest) (capsule.ExecutionResult, error) {
	if p == nil || p.exec == nil {
		return capsule.ExecutionResult{}, errors.New("comlink speculum provider unavailable")
	}
	reqRaw, err := json.Marshal(req)
	if err != nil {
		return capsule.ExecutionResult{}, fmt.Errorf("marshal capsule ExecutionRequest: %w", err)
	}
	res, err := p.exec.ExecuteSpeculumRemote(ctx, p.peerNum, swarm.RemoteSpeculumExecRequest{
		RequestID:       req.RequestID,
		SwarmID:         p.swarmID,
		TaskName:        p.taskName,
		SourceRevision:  req.SourceRevision,
		RecipeDigest:    req.RecipeDigest,
		ExecutionReqRaw: reqRaw,
	})
	if err != nil {
		return capsule.ExecutionResult{}, err
	}
	if len(res.ExecutionRespRaw) == 0 {
		return capsule.ExecutionResult{}, errors.New("empty execution_resp_raw from remote speculum host")
	}
	var out capsule.ExecutionResult
	if err := json.Unmarshal(res.ExecutionRespRaw, &out); err != nil {
		return capsule.ExecutionResult{}, fmt.Errorf("decode remote ExecutionResult: %w", err)
	}
	return out, nil
}

func newDagRunnerSpeculumQuorumHostResolver(
	swarmMgr *swarm.Manager,
	fedRef *atomic.Pointer[comlinkbridge.FederationBridge],
	broker *buildbroker.Broker,
	privKey ed25519.PrivateKey,
	hostLabel string,
	isolationDomain string,
) swarm.SpeculumQuorumHostResolver {
	return func(ctx context.Context, swarmID, taskName string, pkgs []string) []swarm.QualifiedSpeculumHost {
		if swarmMgr == nil || broker == nil || len(privKey) != ed25519.PrivateKeySize {
			return nil
		}
		var hosts []swarm.QualifiedSpeculumHost
		if wsRoot := resolveSwarmWorkspaceRoot(swarmMgr, swarmID); wsRoot != "" && len(pkgs) > 0 {
			argv := append([]string{"go", "test", "-count=1"}, pkgs...)
			prov, err := reproduction.NewBrokerExecutionProvider(reproduction.BrokerExecutionProviderConfig{
				ProviderID:      hostLabel,
				OperatorID:      hostLabel,
				HostID:          hostLabel,
				IsolationDomain: isolationDomain,
				WorkspaceDir:    wsRoot,
				Argv:            argv,
				Broker:          broker,
				SigningKey:      privKey,
			})
			if err == nil {
				hosts = append(hosts, swarm.QualifiedSpeculumHost{
					BuilderID:       hostLabel,
					Role:            "owner",
					OperatorID:      hostLabel,
					HostID:          hostLabel,
					IsolationDomain: isolationDomain,
					PublicKey:       prov.Public(),
					Provider:        prov,
				})
			}
		}
		if fedRef != nil {
			if fed := fedRef.Load(); fed != nil {
				peers, err := fed.ListFederationPeersForSwarm(ctx, swarm.FederationPeerQuery{RequireOnline: true})
				if err == nil {
					for _, p := range peers {
						if !p.Eligible || strings.TrimSpace(p.SpeculumOperatorID) == "" {
							continue
						}
						pub, ok := parseSpeculumPublicKey(p.SpeculumPublicKey)
						if !ok {
							continue
						}
						remoteHostID := strings.TrimSpace(p.HostLabel)
						if remoteHostID == "" {
							remoteHostID = p.PeerNumber
						}
						hosts = append(hosts, swarm.QualifiedSpeculumHost{
							BuilderID:  p.PeerNumber,
							Role:       "reproducer",
							OperatorID: strings.TrimSpace(p.SpeculumOperatorID),
							HostID:     remoteHostID,
							PublicKey:  pub,
							Provider: &comlinkSpeculumProvider{
								exec:     fed,
								peerNum:  p.PeerNumber,
								swarmID:  swarmID,
								taskName: taskName,
							},
						})
					}
				}
			}
		}
		return hosts
	}
}

func newDagRunnerSpeculumExecHandler(
	swarmMgr *swarm.Manager,
	broker *buildbroker.Broker,
	privKey ed25519.PrivateKey,
	hostLabel string,
	isolationDomain string,
) comlinkbridge.SpeculumExecHandler {
	return func(ctx context.Context, _ comlinkbridge.InboundMessageContext, req swarm.RemoteSpeculumExecRequest) (swarm.RemoteSpeculumExecResult, error) {
		if broker == nil || len(privKey) != ed25519.PrivateKeySize {
			return swarm.RemoteSpeculumExecResult{}, errors.New("dag-runner: speculum broker unavailable")
		}
		var execReq capsule.ExecutionRequest
		if err := json.Unmarshal(req.ExecutionReqRaw, &execReq); err != nil {
			return swarm.RemoteSpeculumExecResult{}, fmt.Errorf("decode speculum execution_req_raw: %w", err)
		}
		wsRoot := resolveSwarmWorkspaceRoot(swarmMgr, req.SwarmID)
		if wsRoot == "" {
			return swarm.RemoteSpeculumExecResult{}, fmt.Errorf("dag-runner: workspace root unavailable for swarm %q", req.SwarmID)
		}
		pkgs := resolveSwarmTaskPackages(swarmMgr, req.SwarmID, req.TaskName)
		argv := append([]string{"go", "test", "-count=1"}, pkgs...)
		prov, err := reproduction.NewBrokerExecutionProvider(reproduction.BrokerExecutionProviderConfig{
			ProviderID:      hostLabel,
			OperatorID:      hostLabel,
			HostID:          hostLabel,
			IsolationDomain: isolationDomain,
			WorkspaceDir:    wsRoot,
			Argv:            argv,
			Broker:          broker,
			SigningKey:      privKey,
		})
		if err != nil {
			return swarm.RemoteSpeculumExecResult{}, err
		}
		res, err := prov.Execute(ctx, execReq)
		if err != nil {
			return swarm.RemoteSpeculumExecResult{}, err
		}
		respRaw, err := json.Marshal(res)
		if err != nil {
			return swarm.RemoteSpeculumExecResult{}, fmt.Errorf("marshal capsule ExecutionResult: %w", err)
		}
		return swarm.RemoteSpeculumExecResult{
			RequestID:        req.RequestID,
			OperatorID:       hostLabel,
			PublicKey:        prov.Public().ID(),
			ExecutionRespRaw: respRaw,
		}, nil
	}
}
