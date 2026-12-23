package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/admission"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/brokeradapter"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// StartReport summarizes the verified, fail-closed startup state of a live
// bootstrap Stack.
type StartReport struct {
	ReasoningActive        bool                     `json:"reasoning_active"`
	ManagedComputeEnrolled bool                     `json:"managed_compute_enrolled"`
	HostRuntime            contract.RuntimeKind     `json:"host_runtime,omitempty"`
	DriverHooksWired       bool                     `json:"driver_hooks_wired"`
	WiredDriverRuntimes    []contract.RuntimeKind   `json:"wired_driver_runtimes,omitempty"`
	PoolID                 string                   `json:"pool_id"`
	PoolIncarnation        string                   `json:"pool_incarnation"`
	OwnerEpoch             uint64                   `json:"owner_epoch"`
	Phase                  admission.GatePhase      `json:"phase"`
	EnforcementMode        contract.EnforcementMode `json:"enforcement_mode"`
	HostOS                 string                   `json:"host_os"`
	SocketPath             string                   `json:"socket_path,omitempty"`
	Envelope               contract.PoolEnvelope    `json:"envelope"`
	Cutover                admission.CutoverReport  `json:"cutover"`
	InventoryCheck         InventoryCheckReport     `json:"inventory_check"`
	DefaultProfileID       string                   `json:"default_profile_id"`
	Profiles               []string                 `json:"profiles"`
	WorkspaceRoots         []string                 `json:"workspace_roots"`
	AllowsExchange         bool                     `json:"allows_exchange"`
}

// RecoveryReport summarizes unified F+G+outbox recovery.
type RecoveryReport struct {
	Admission admission.RecoveryReport        `json:"admission"`
	Outbox    turnloopruntime.RecoverySummary `json:"outbox"`
	PoolPoll  turnloopruntime.PoolPollResult  `json:"pool_poll"`
}

// RollbackReport summarizes deliberate Revision 5 §8.4 single-gate rollback.
type RollbackReport struct {
	Admission       admission.RollbackReport `json:"admission"`
	CancelledBroker int                      `json:"cancelled_broker"`
	TurnLoopClosed  bool                     `json:"turnloop_closed"`
	BrokerClosed    bool                     `json:"broker_closed"`
}

// DiagnosticsReport is the redacted, operator-safe live health & coverage
// snapshot combining reasoning posture, optional Commons pool state, storage
// bounds, managed BuildBroker counters, runtime.Service stats, UI evidence
// revision, and truthful 6-runtime + 16-(runtime,role) coverage matrices.
type DiagnosticsReport struct {
	ReasoningActive        bool                         `json:"reasoning_active"`
	ManagedComputeEnrolled bool                         `json:"managed_compute_enrolled"`
	HostRuntime            contract.RuntimeKind         `json:"host_runtime,omitempty"`
	DriverHooksWired       bool                         `json:"driver_hooks_wired"`
	WiredDriverRuntimes    []contract.RuntimeKind       `json:"wired_driver_runtimes,omitempty"`
	PoolID                 string                       `json:"pool_id"`
	PoolIncarnation        string                       `json:"pool_incarnation"`
	OwnerEpoch             uint64                       `json:"owner_epoch"`
	Phase                  admission.GatePhase          `json:"phase"`
	EnforcementMode        contract.EnforcementMode     `json:"enforcement_mode"`
	HostOS                 string                       `json:"host_os"`
	SocketPath             string                       `json:"socket_path,omitempty"`
	Envelope               contract.PoolEnvelope        `json:"envelope"`
	PoolStatus             contract.PoolStatusSnapshot  `json:"pool_status"`
	Storage                commons.StorageStats         `json:"storage"`
	BrokerStats            buildbroker.BrokerStats      `json:"broker_stats"`
	AdapterStats           brokeradapter.Stats          `json:"adapter_stats"`
	TurnLoopStats          turnloopruntime.ServiceStats `json:"turnloop_stats"`
	UIRevision             uint64                       `json:"ui_revision"`
	CoverageMatrix         []swarm.RuntimeCoverageEntry `json:"coverage_matrix"`
	RoleCoverageMatrix     []swarm.RuntimeCoverageEntry `json:"role_coverage_matrix"`
	InventoryCheck         InventoryCheckReport         `json:"inventory_check"`
	PumpCycles             uint64                       `json:"pump_cycles"`
	LastPumpError          string                       `json:"last_pump_error,omitempty"`
	RecoveryState          string                       `json:"recovery_state,omitempty"`
}

// forwardingTurnObserver breaks the circular construction boundary between
// admission.OpenAndCutover (which accepts contract.TurnObserver) and
// swarm.Manager.EnableTurnLoop (which accepts contract.PoolOwner and produces
// the live *turnloopruntime.Service TurnObserver).
type forwardingTurnObserver struct {
	target   atomic.Pointer[turnloopruntime.Service]
	recovery atomic.Pointer[turnloopruntime.MaterRecoveryAdapter]
}

func (f *forwardingTurnObserver) Bind(svc *turnloopruntime.Service) {
	f.target.Store(svc)
}

func (f *forwardingTurnObserver) ObserveTurn(ctx context.Context, ev contract.TurnEvent) error {
	svc := f.target.Load()
	if svc == nil {
		return nil
	}
	err := svc.ObserveTurn(ctx, ev)
	if err != nil {
		if recovery := f.recovery.Load(); recovery != nil {
			recovery.Signal()
		}
	}
	return err
}

func (f *forwardingTurnObserver) DriverCoverage() []contract.DriverCoverageStatus {
	svc := f.target.Load()
	if svc == nil {
		return nil
	}
	return svc.DriverCoverage()
}

// Stack owns the composed production native turn-loop, strict CPU/RAM Fabrica
// Commons admission coordinator, strict managed BuildBroker, shared redacted
// evidence store, and non-polling capacity-release event pump.
type Stack struct {
	managedCompute  bool
	swarmMgr        *swarm.Manager
	coord           *admission.Coordinator
	ctrl            *swarm.TurnLoopController
	adapter         *brokeradapter.Adapter
	broker          *buildbroker.Broker
	evidence        *evidence.Store
	forwardObserver *forwardingTurnObserver
	startReport     StartReport
	rollbackTimeout time.Duration
	drainTimeout    time.Duration

	notifierMu sync.RWMutex
	onDecision func(swarmID string, detail evidence.TurnDetail)

	lifecycleMu   sync.Mutex
	closed        bool
	rolledBack    bool
	lastRollback  RollbackReport
	wiredRuntimes []contract.RuntimeKind

	recovery       *turnloopruntime.MaterRecoveryAdapter
	cancelRecovery context.CancelFunc

	pumpCancel context.CancelFunc
	pumpDone   chan struct{}
	pumpCycles atomic.Uint64

	pumpErrMu   sync.Mutex
	lastPumpErr string
}

// Start performs atomic, all-or-nothing strict production bootstrap:
//  1. Validates explicit CPU/RAM-only caps, profiles, workspace roots, strict
//     enforcement mode (rejecting shadow mode, test doubles, and GPU
//     advertising), and non-overlapping legacy/exchange inventory.
//  2. Opens single-owner admission.Coordinator (legacy gate preflight +
//     exclusive SQLite WAL lock + monotonic OwnerEpoch + startup F+G Reconcile
//     + optional private 0600 UDS listener).
//  3. Attaches swarm.Manager.EnableTurnLoop wired to the live Coordinator and
//     shared Package H evidence.Store, running durable SQLite outbox recovery.
//  4. Builds strict fail-closed managed BuildBroker (RequireManagedLaunch=true,
//     RequireManagedAuth=true) bound to Coordinator via brokeradapter.
//  5. Starts the non-polling WaitForEvent -> TurnLoopController.PollPoolOnce
//     capacity-release pump.
//
// If any step fails or is interrupted, every previously initialized resource is
// torn down cleanly before Start returns, leaving zero leaked locks, sockets,
// goroutines, or partial TurnLoop state on swarmMgr.
func Start(ctx context.Context, swarmMgr *swarm.Manager, cfg Config) (*Stack, StartReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if swarmMgr == nil {
		return nil, StartReport{}, fmt.Errorf("%w: non-nil *swarm.Manager is required", ErrInvalidConfig)
	}
	if err := ctx.Err(); err != nil {
		return nil, StartReport{}, err
	}

	res, err := resolveAndValidate(cfg)
	if err != nil {
		return nil, StartReport{}, err
	}

	clk := res.cfg.Clock
	if clk == nil {
		clk, err = supervisor.NewHostClock()
		if err != nil {
			return nil, StartReport{}, fmt.Errorf("%w: host clock unavailable: %v", supervisor.ErrUnsupportedEnforcement, err)
		}
	}

	if !res.managedCompute {
		return startReasoningOnly(ctx, swarmMgr, res, clk)
	}

	backend := res.cfg.Backend
	if backend == nil {
		switch res.enforcementMode {
		case contract.EnforcementCgroupV2SystemdBwrap:
			backend, err = supervisor.NewLinuxSystemdBackend(clk, res.cfg.LinuxOps)
		case contract.EnforcementProcessGroupBounded:
			backend, err = supervisor.NewProcessGroupBackend(clk, res.hostOS, res.cfg.AllowPGIDFallback)
		default:
			err = fmt.Errorf("%w: unsupported enforcement mode %q", supervisor.ErrUnsupportedEnforcement, res.enforcementMode)
		}
		if err != nil {
			return nil, StartReport{}, err
		}
	}

	if res.cfg.StartFaults != nil && res.cfg.StartFaults.BeforeCutover != nil {
		if fErr := res.cfg.StartFaults.BeforeCutover(ctx); fErr != nil {
			return nil, StartReport{}, fErr
		}
	}

	evStore := evidence.NewStore(evidence.Config{Clock: clk})
	forwardObs := &forwardingTurnObserver{}

	stack := &Stack{
		managedCompute:  true,
		swarmMgr:        swarmMgr,
		evidence:        evStore,
		forwardObserver: forwardObs,
		onDecision:      res.cfg.OnDecision,
		rollbackTimeout: res.cfg.RollbackDrainTimeout,
		drainTimeout:    res.cfg.DrainTimeout,
		wiredRuntimes:   slices.Clone(res.wiredDriverRuntimes),
	}
	if stack.rollbackTimeout <= 0 {
		stack.rollbackTimeout = admission.DefaultRollbackDrainTimeout
	}
	if stack.drainTimeout <= 0 {
		stack.drainTimeout = admission.DefaultDrainTimeout
	}

	// Step 1: Open single-owner Fabrica Commons + Supervisor + Cutover preflight.
	coord, cutoverRep, err := admission.OpenAndCutover(ctx, admission.Config{
		DBPath:                   res.commonsDBPath,
		SocketPath:               res.socketPath,
		PoolID:                   res.cfg.PoolID,
		PoolIncarnation:          res.cfg.PoolIncarnation,
		AllowExistingIncarnation: true,
		PolicyRevision:           res.cfg.PolicyRevision,
		OperatorCaps:             res.cfg.OperatorCaps,
		ParentLimits:             res.cfg.ParentLimits,
		EnforcementMode:          res.enforcementMode,
		HostOS:                   res.hostOS,
		AllowPGIDFallback:        res.cfg.AllowPGIDFallback,
		Clock:                    clk,
		Backend:                  backend,
		Profiles:                 res.profiles,
		EvidenceSink:             evStore,
		TurnObserver:             forwardObs,
		LegacyGate:               res.cfg.LegacyGate,
		StartWindow:              res.cfg.StartWindow,
		DrainTimeout:             stack.drainTimeout,
		RollbackDrainTimeout:     stack.rollbackTimeout,
		WatchdogPollInterval:     res.cfg.WatchdogPollInterval,
		StorageLimits:            res.cfg.StorageLimits,
	})
	if err != nil {
		return nil, StartReport{}, err
	}

	var (
		turnLoopEnabled bool
		managedBroker   *buildbroker.Broker
	)
	rollbackPartial := func() {
		bgCtx, bgCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer bgCancel()
		if managedBroker != nil {
			_ = managedBroker.Close()
		}
		if turnLoopEnabled {
			forwardObs.Bind(nil)
			_ = swarmMgr.DisableTurnLoop()
		}
		_ = coord.Close(bgCtx)
	}

	if res.cfg.StartFaults != nil && res.cfg.StartFaults.AfterCutoverBeforeTurnLoop != nil {
		if fErr := res.cfg.StartFaults.AfterCutoverBeforeTurnLoop(ctx, coord); fErr != nil {
			rollbackPartial()
			return nil, StartReport{}, fErr
		}
	}

	// Step 2: Attach real swarm.Manager native TurnLoopController + outbox recovery.
	workerVec := res.profiles[res.defaultWorkerProfileID].Vector
	reviewVec := res.profiles[res.defaultReviewProfileID].Vector
	effEnv := res.envelope.Effective.Clone()

	sessionInc := res.cfg.SessionIncarnation
	if sessionInc == "" {
		sessionInc = fmt.Sprintf("%s-e%d", coord.Owner().PoolIncarnation(), coord.Owner().OwnerEpoch())
	}
	cogitoTurnCfg := resolveTurnLoopCogitoConfig(res.cfg)

	ctrl, err := swarmMgr.EnableTurnLoop(ctx, swarm.TurnLoopConfig{
		DBPath:                 res.turnloopDBPath,
		ActionLedgerPath:       res.actionLedgerDBPath,
		PoolOwner:              coord,
		PoolID:                 res.cfg.PoolID,
		SessionIncarnation:     sessionInc,
		HostRuntime:            res.cfg.HostRuntime,
		DriverHooksWired:       res.hostDriverWired,
		MaxMemberSlots:         res.cfg.MaxMemberSlots,
		MaxAutoSpawnPerBatch:   res.cfg.MaxAutoSpawnPerBatch,
		DefaultProfileID:       res.defaultWorkerProfileID,
		DefaultReviewProfileID: res.defaultReviewProfileID,
		DefaultTaskVector:      workerVec,
		DefaultReviewVector:    reviewVec,
		DefaultPoolEnvelope:    &effEnv,
		Clock:                  clk,
		Evidence:               evStore,
		OnDecision:             stack.dispatchDecision,
		PublishBoardDecisions:  res.cfg.PublishBoardDecisions,
		DisableAutoHooks:       res.cfg.DisableAutoHooks,
		StarterEnabled:         cogitoTurnCfg.starterEnabled,
		StarterBundle:          cogitoTurnCfg.starterBundle,
		StarterBlendConfig:     cogitoTurnCfg.starterBlend,
		ChallengeDeadline:      res.cfg.ChallengeDeadline,
		MaxDeliberationDepth:   cogitoTurnCfg.maxDeliberationDepth,
		DisableDeliberation:    cogitoTurnCfg.disableDeliberation,
		ProbeAllWakes:          res.cfg.ProbeAllWakes,
	})
	if err != nil {
		rollbackPartial()
		return nil, StartReport{}, fmt.Errorf("enable swarm turnloop: %w", err)
	}
	turnLoopEnabled = true
	registerWiredModelDriverCoverage(ctrl, res.wiredDriverRuntimes)
	forwardObs.Bind(ctrl.Service())

	if res.cfg.StartFaults != nil && res.cfg.StartFaults.AfterTurnLoopBeforeBroker != nil {
		if fErr := res.cfg.StartFaults.AfterTurnLoopBeforeBroker(ctx, coord); fErr != nil {
			rollbackPartial()
			return nil, StartReport{}, fErr
		}
	}

	// Step 3: Wire strict zero-internal-dep managed BuildBroker (zero fallback).
	authResolver, err := brokeradapter.NewLocalRunAuthResolver(brokeradapter.LocalRunAuthConfig{
		PoolID:                  res.cfg.PoolID,
		PoolIncarnation:         coord.Owner().PoolIncarnation(),
		ExpectedRunnerID:        res.cfg.RunnerID,
		OperatorPrincipal:       res.cfg.OperatorPrincipal,
		DefaultRootSwarmID:      "local-root-" + sanitizeToken(res.cfg.PoolID, 24),
		DefaultProfileID:        res.defaultProfileID,
		Profiles:                res.profiles,
		PermittedWorkspaceRoots: res.cfg.PermittedWorkspaceRoots,
		DefaultBoundedLocalRun:  res.cfg.DefaultBoundedLocalRun,
		StartWindow:             res.cfg.StartWindow,
	})
	if err != nil {
		rollbackPartial()
		return nil, StartReport{}, fmt.Errorf("build local run auth resolver: %w", err)
	}

	adapter, err := brokeradapter.NewCoordinatorAdapter(coord, brokeradapter.Config{
		Clock:           clk,
		AuthResolver:    authResolver,
		Strategy:        res.cfg.BrokerStrategy,
		EnforcementMode: res.enforcementMode,
		DrainTimeout:    stack.drainTimeout,
	})
	if err != nil {
		rollbackPartial()
		return nil, StartReport{}, fmt.Errorf("build broker coordinator adapter: %w", err)
	}

	baseBrokerCfg := res.cfg.BrokerConfig
	if baseBrokerCfg.RunnerID == "" {
		baseBrokerCfg.RunnerID = res.cfg.RunnerID
	}
	if baseBrokerCfg.SigningKey == nil {
		keyPath := filepath.Join(res.cfg.DataDir, "build_broker_ed25519.key")
		privKey, _, kErr := buildbroker.LoadOrCreateSigningKey(keyPath)
		if kErr != nil {
			rollbackPartial()
			return nil, StartReport{}, fmt.Errorf("load/create buildbroker signing key: %w", kErr)
		}
		baseBrokerCfg.SigningKey = privKey
	}
	if baseBrokerCfg.CacheDBPath == "" {
		baseBrokerCfg.CacheDBPath = filepath.Join(res.cfg.DataDir, "build_broker_receipts.db")
	}
	baseBrokerCfg.HostCapacityProvider = adapter.HostCapacityProvider(baseBrokerCfg.HostCapacityProvider)

	managedBroker, err = brokeradapter.NewManagedBroker(adapter, baseBrokerCfg)
	if err != nil {
		rollbackPartial()
		return nil, StartReport{}, fmt.Errorf("build managed buildbroker: %w", err)
	}

	if res.cfg.StartFaults != nil && res.cfg.StartFaults.AfterBrokerBeforeEventPump != nil {
		if fErr := res.cfg.StartFaults.AfterBrokerBeforeEventPump(ctx, coord); fErr != nil {
			rollbackPartial()
			return nil, StartReport{}, fErr
		}
	}

	// Step 4: Seed read-only pool status snapshot into evidence store so UI
	// projection immediately reports pool envelope/epoch before the first turn.
	if st, sErr := coord.Status(ctx); sErr == nil {
		_ = evStore.RecordPoolStatus(ctx, st)
	}

	profileNames := make([]string, 0, len(res.profiles))
	for name := range res.profiles {
		profileNames = append(profileNames, name)
	}
	slices.Sort(profileNames)

	report := StartReport{
		ReasoningActive:        true,
		ManagedComputeEnrolled: true,
		HostRuntime:            res.cfg.HostRuntime,
		DriverHooksWired:       len(res.wiredDriverRuntimes) > 0,
		WiredDriverRuntimes:    slices.Clone(res.wiredDriverRuntimes),
		PoolID:                 res.cfg.PoolID,
		PoolIncarnation:        coord.Owner().PoolIncarnation(),
		OwnerEpoch:             coord.Owner().OwnerEpoch(),
		Phase:                  coord.Phase(),
		EnforcementMode:        res.enforcementMode,
		HostOS:                 res.hostOS,
		SocketPath:             coord.SocketPath(),
		Envelope:               res.envelope,
		Cutover:                cutoverRep,
		InventoryCheck:         res.inventoryReport,
		DefaultProfileID:       res.defaultProfileID,
		Profiles:               profileNames,
		WorkspaceRoots:         append([]string(nil), res.cfg.PermittedWorkspaceRoots...),
		AllowsExchange:         res.inventoryReport.ExchangeEnabled && res.inventoryReport.ExchangeDisjointProven,
	}

	stack.coord = coord
	stack.ctrl = ctrl
	stack.adapter = adapter
	stack.broker = managedBroker
	stack.startReport = report

	if err := stack.startRecovery(ctx); err != nil {
		rollbackPartial()
		return nil, StartReport{}, fmt.Errorf("start turnloop recovery: %w", err)
	}

	// Step 5: Launch non-polling WaitForEvent -> TurnLoopController.PollPoolOnce
	// event pump tied strictly to Stack lifetime.
	pumpCtx, pumpCancel := context.WithCancel(context.Background())
	stack.pumpCancel = pumpCancel
	stack.pumpDone = make(chan struct{})
	go stack.runPoolEventPump(pumpCtx)

	return stack, report, nil
}

// startReasoningOnly activates every-turn Cogito/Cogitamus reasoning across
// supported drivers and interactive hooks WITHOUT enrolling local machine
// compute into Fabrica Commons (zero commons.sqlite, zero UDS socket, zero
// managed BuildBroker, zero compute grants).
func startReasoningOnly(ctx context.Context, swarmMgr *swarm.Manager, res resolvedConfig, clk contract.Clock) (*Stack, StartReport, error) {
	if res.cfg.StartFaults != nil && res.cfg.StartFaults.BeforeCutover != nil {
		if fErr := res.cfg.StartFaults.BeforeCutover(ctx); fErr != nil {
			return nil, StartReport{}, fErr
		}
	}

	evStore := evidence.NewStore(evidence.Config{Clock: clk})
	forwardObs := &forwardingTurnObserver{}
	stack := &Stack{
		managedCompute:  false,
		swarmMgr:        swarmMgr,
		evidence:        evStore,
		forwardObserver: forwardObs,
		onDecision:      res.cfg.OnDecision,
		rollbackTimeout: res.cfg.RollbackDrainTimeout,
		drainTimeout:    res.cfg.DrainTimeout,
		wiredRuntimes:   slices.Clone(res.wiredDriverRuntimes),
	}

	sessionInc := res.cfg.SessionIncarnation
	if sessionInc == "" {
		sessionInc = fmt.Sprintf("reasoning-%s-%d", sanitizeToken(res.cfg.RunnerID, 24), clk.NowUTC().UnixNano())
	}
	cogitoTurnCfg := resolveTurnLoopCogitoConfig(res.cfg)

	ctrl, err := swarmMgr.EnableTurnLoop(ctx, swarm.TurnLoopConfig{
		DBPath:                res.turnloopDBPath,
		ActionLedgerPath:      res.actionLedgerDBPath,
		PoolOwner:             nil,
		PoolID:                res.cfg.PoolID,
		SessionIncarnation:    sessionInc,
		HostRuntime:           res.cfg.HostRuntime,
		DriverHooksWired:      res.hostDriverWired,
		MaxMemberSlots:        res.cfg.MaxMemberSlots,
		MaxAutoSpawnPerBatch:  res.cfg.MaxAutoSpawnPerBatch,
		Clock:                 clk,
		Evidence:              evStore,
		OnDecision:            stack.dispatchDecision,
		PublishBoardDecisions: res.cfg.PublishBoardDecisions,
		DisableAutoHooks:      res.cfg.DisableAutoHooks,
		StarterEnabled:        cogitoTurnCfg.starterEnabled,
		StarterBundle:         cogitoTurnCfg.starterBundle,
		StarterBlendConfig:    cogitoTurnCfg.starterBlend,
		ChallengeDeadline:     res.cfg.ChallengeDeadline,
		MaxDeliberationDepth:  cogitoTurnCfg.maxDeliberationDepth,
		DisableDeliberation:   cogitoTurnCfg.disableDeliberation,
		ProbeAllWakes:         res.cfg.ProbeAllWakes,
	})
	if err != nil {
		return nil, StartReport{}, fmt.Errorf("enable swarm turnloop (reasoning-only): %w", err)
	}
	registerWiredModelDriverCoverage(ctrl, res.wiredDriverRuntimes)
	forwardObs.Bind(ctrl.Service())

	if res.cfg.StartFaults != nil && res.cfg.StartFaults.AfterTurnLoopBeforeVisible != nil {
		if fErr := res.cfg.StartFaults.AfterTurnLoopBeforeVisible(ctx); fErr != nil {
			forwardObs.Bind(nil)
			_ = swarmMgr.DisableTurnLoop()
			return nil, StartReport{}, fErr
		}
	}

	report := StartReport{
		ReasoningActive:        true,
		ManagedComputeEnrolled: false,
		HostRuntime:            res.cfg.HostRuntime,
		DriverHooksWired:       len(res.wiredDriverRuntimes) > 0,
		WiredDriverRuntimes:    slices.Clone(res.wiredDriverRuntimes),
		PoolID:                 res.cfg.PoolID,
		PoolIncarnation:        res.cfg.PoolIncarnation,
		HostOS:                 res.hostOS,
		InventoryCheck:         res.inventoryReport,
		AllowsExchange:         true,
	}
	stack.ctrl = ctrl
	stack.startReport = report
	if err := stack.startRecovery(ctx); err != nil {
		forwardObs.Bind(nil)
		_ = swarmMgr.DisableTurnLoop()
		return nil, StartReport{}, fmt.Errorf("start turnloop recovery (reasoning-only): %w", err)
	}
	return stack, report, nil
}

// startRecovery joins the initial SQLite ownership check before publishing the
// Stack. In particular, an immediate Close must never race Run's registration.
func (s *Stack) startRecovery(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ready := make(chan struct{})
	a, err := turnloopruntime.NewMaterRecoveryAdapter(s.ctrl.Service(), "nectere", "", mater.Limits{
		MaxItems: 64, MaxBytes: 256 << 10, PassTimeout: 10 * time.Second,
		Reconcile: 30 * time.Second, Yield: 100 * time.Millisecond, StaleRetries: 2,
	}, mater.Options{OnTransition: func(state mater.LifecycleState) {
		if state == mater.StateReady {
			close(ready)
		}
	}})
	if err != nil {
		return err
	}
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(runCtx) }()
	select {
	case <-ready:
		if ctx.Err() == nil {
			s.recovery, s.cancelRecovery = a, cancel
			s.forwardObserver.recovery.Store(a)
			return nil
		}
	case err := <-done:
		cancel()
		return err
	case <-ctx.Done():
	}
	cancel()
	<-done
	return ctx.Err()
}

// drainRecovery runs under lifecycleMu. A timed-out Drain does not revoke
// ownership: cancel host I/O and join Release before closing the SQLite store.
func (s *Stack) drainRecovery(ctx context.Context) error {
	if s.cancelRecovery == nil {
		return nil
	}
	s.forwardObserver.recovery.Store(nil)
	err := s.recovery.Drain(ctx)
	s.cancelRecovery()
	s.cancelRecovery = nil
	if ctx.Err() != nil {
		_ = s.recovery.Drain(context.Background())
	}
	return err
}

func (s *Stack) signalRecovery(result turnloopruntime.TurnCycleResult, err error) {
	if s.recovery != nil && (err != nil || result.Recovered || result.PartialFailure) {
		s.recovery.Signal()
	}
}

// registerWiredModelDriverCoverage registers truthful ModeDriver coverage ONLY
// for spawned RoleWorker and RoleVerifier sessions of live wired model drivers.
// Interactive RoleCoordinator sessions ALWAYS remain ModeHookInteractive
// (CoverageGap=true), RuntimeAntigravity ALWAYS keeps SupportsFailure=false and
// CoverageGap=true, and (RuntimeExec, RoleExec) stays ModeDriver via Manager.
func registerWiredModelDriverCoverage(ctrl *swarm.TurnLoopController, runtimes []contract.RuntimeKind) {
	if ctrl == nil || len(runtimes) == 0 {
		return
	}
	spawnedRoles := []contract.MemberRole{contract.RoleWorker, contract.RoleVerifier}
	for _, rt := range runtimes {
		if rt == "" || rt == contract.RuntimeExec || !rt.Valid() {
			continue
		}
		ctrl.RegisterDriverCoverage(rt, spawnedRoles, cogito.ModeDriver)
	}
}

// runPoolEventPump wakes immediately on durable PoolEvents via WaitForEvent
// (zero busy polling) and advances TurnLoopController.PollPoolOnce using its
// durable SQLite PoolCursor so capacity release, reconciliation, and demand
// updates re-evaluate active/parked swarms without spending LLM turns and push
// coalesced SSE decision notifications.
func (s *Stack) runPoolEventPump(ctx context.Context) {
	defer close(s.pumpDone)

	poolID := s.startReport.PoolID
	var sinceSeq uint64
	if svc := s.ctrl.Service(); svc != nil && svc.Outbox() != nil {
		if loaded, _, err := svc.Outbox().LoadPoolCursor(ctx, poolID); err == nil {
			sinceSeq = loaded
		}
	}

	// Drain any startup pool events (such as the initial "reconciled" event)
	// before blocking on WaitForEvent.
	if res, err := s.ctrl.PollPoolOnce(ctx); err == nil {
		if res.NextSeq > sinceSeq {
			sinceSeq = res.NextSeq
		}
		s.pumpCycles.Add(1)
	} else if ctx.Err() == nil && !isShutdownErr(err) {
		s.setLastPumpErr(err.Error())
	}

	backoff := 50 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}
		batch, err := s.coord.WaitForEvent(ctx, poolID, sinceSeq)
		if err != nil {
			if ctx.Err() != nil || isShutdownErr(err) {
				return
			}
			s.setLastPumpErr(err.Error())
			if !sleepContext(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, time.Second)
			continue
		}

		res, pErr := s.ctrl.PollPoolOnce(ctx)
		if pErr != nil {
			if ctx.Err() != nil || isShutdownErr(pErr) {
				return
			}
			s.setLastPumpErr(pErr.Error())
			if !sleepContext(ctx, backoff) {
				return
			}
			backoff = min(backoff*2, time.Second)
			continue
		}

		backoff = 50 * time.Millisecond
		s.setLastPumpErr("")
		if res.NextSeq > sinceSeq {
			sinceSeq = res.NextSeq
		} else if batch.NextSeq > sinceSeq {
			sinceSeq = batch.NextSeq
		}
		s.pumpCycles.Add(1)
	}
}

func (s *Stack) stopPump() {
	if s == nil || s.pumpCancel == nil {
		return
	}
	s.pumpCancel()
	if s.pumpDone != nil {
		<-s.pumpDone
	}
}

func (s *Stack) dispatchDecision(swarmID string, detail evidence.TurnDetail) {
	s.notifierMu.RLock()
	fn := s.onDecision
	s.notifierMu.RUnlock()
	if fn != nil {
		fn(swarmID, detail)
	}
}

// SetDecisionNotifier attaches or replaces the read-only SSE/UI notification
// callback invoked after every committed public-safe TurnLoop decision (for
// example, wiring server.Server.NotifyDecisionCard after server.New).
func (s *Stack) SetDecisionNotifier(fn func(swarmID string, detail evidence.TurnDetail)) {
	if s == nil {
		return
	}
	s.notifierMu.Lock()
	s.onDecision = fn
	s.notifierMu.Unlock()
}

// Broker returns the strict managed *buildbroker.Broker wired to Fabrica Commons.
func (s *Stack) Broker() *buildbroker.Broker {
	if s == nil {
		return nil
	}
	return s.broker
}

// BrokerAdapter returns the underlying *brokeradapter.Adapter for lease/run
// revocation and counter inspection.
func (s *Stack) BrokerAdapter() *brokeradapter.Adapter {
	if s == nil {
		return nil
	}
	return s.adapter
}

// Coordinator returns the live single-owner *admission.Coordinator.
func (s *Stack) Coordinator() *admission.Coordinator {
	if s == nil {
		return nil
	}
	return s.coord
}

// TurnLoop returns the live *swarm.TurnLoopController attached to swarm.Manager.
func (s *Stack) TurnLoop() *swarm.TurnLoopController {
	if s == nil {
		return nil
	}
	return s.ctrl
}

// Evidence returns the shared read-only Package H *evidence.Store.
func (s *Stack) Evidence() *evidence.Store {
	if s == nil {
		return nil
	}
	return s.evidence
}

// StartReport returns the verified startup report (with a defensive copy of
// live wired driver runtimes).
func (s *Stack) StartReport() StartReport {
	if s == nil {
		return StartReport{}
	}
	s.lifecycleMu.Lock()
	rep := s.startReport
	rep.WiredDriverRuntimes = slices.Clone(s.wiredRuntimes)
	rep.DriverHooksWired = len(s.wiredRuntimes) > 0
	s.lifecycleMu.Unlock()
	return rep
}

// ManagedComputeEnrolled reports whether this Stack enrolled local machine
// compute under Fabrica Commons (false in reasoning-only mode or when nil).
func (s *Stack) ManagedComputeEnrolled() bool {
	return s != nil && s.managedCompute
}

// ReasoningActive reports whether every-turn native reasoning is currently
// active on this Stack (true in both full managed and reasoning-only modes
// until closed or rolled back).
func (s *Stack) ReasoningActive() bool {
	if s == nil {
		return false
	}
	s.lifecycleMu.Lock()
	active := !s.closed && !s.rolledBack && s.ctrl != nil
	s.lifecycleMu.Unlock()
	return active
}

// RegisterWiredDriver records an additional live wired model driver runtime for
// spawned RoleWorker and RoleVerifier sessions (ModeDriver). Interactive
// RoleCoordinator sessions are never upgraded to ModeDriver, and Antigravity
// retains honest SupportsFailure=false / CoverageGap=true.
func (s *Stack) RegisterWiredDriver(rt contract.RuntimeKind) error {
	if s == nil {
		return ErrStackClosed
	}
	if !rt.Valid() {
		return fmt.Errorf("%w: invalid runtime %q", ErrInvalidConfig, rt)
	}
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.closed || s.rolledBack || s.ctrl == nil {
		return ErrStackClosed
	}
	if rt == contract.RuntimeExec {
		return nil
	}
	registerWiredModelDriverCoverage(s.ctrl, []contract.RuntimeKind{rt})
	if !slices.Contains(s.wiredRuntimes, rt) {
		s.wiredRuntimes = append(s.wiredRuntimes, rt)
		slices.Sort(s.wiredRuntimes)
	}
	return nil
}

// CoverageMatrix returns the canonical 6-runtime coverage summary from the
// attached swarm.Manager (or nil if unavailable).
func (s *Stack) CoverageMatrix() []swarm.RuntimeCoverageEntry {
	if s == nil || s.swarmMgr == nil {
		return nil
	}
	return s.swarmMgr.TurnLoopCoverageMatrix()
}

// RoleCoverageMatrix returns the truthful 16-row per-(runtime, role) coverage
// matrix from the attached swarm.Manager (or nil if unavailable).
func (s *Stack) RoleCoverageMatrix() []swarm.RuntimeCoverageEntry {
	if s == nil || s.swarmMgr == nil {
		return nil
	}
	return s.swarmMgr.TurnLoopRoleCoverageMatrix()
}

// AllowsExchangeServe reports whether dag-runner may launch exchange.Serve
// alongside this Stack. When a managed Fabrica Commons Stack is active
// (ManagedComputeEnrolled=true), this returns true ONLY when an exchange config
// is explicitly enabled AND provably disjoint from Fabrica Commons (never when
// exchange is absent or enabled=false, since exchange.Serve otherwise opens
// provider.sqlite and compute.sock regardless of Config.Enabled). A zero-value
// *Stack fails closed (returns false). When s is nil (default-off legacy path)
// or cleanly started in reasoning-only mode (no local compute pool enrolled),
// existing unmanaged compute exchange eligibility is preserved.
func (s *Stack) AllowsExchangeServe() bool {
	if s == nil {
		return true
	}
	return s.startReport.AllowsExchange
}

// ObserveDriverEvent adapts and submits one raw driver event (Antigravity,
// Claude, Codex, Cursor, OpenCode, or Exec) through the attached TurnLoop.
func (s *Stack) ObserveDriverEvent(ctx context.Context, id cogito.StreamIdentity, raw any) (cogito.NormalizeResult, turnloopruntime.TurnCycleResult, error) {
	if s == nil || s.ctrl == nil {
		return cogito.NormalizeResult{}, turnloopruntime.TurnCycleResult{}, ErrStackClosed
	}
	normalized, result, err := s.ctrl.ObserveDriverEvent(ctx, id, raw)
	s.signalRecovery(result, err)
	return normalized, result, err
}

// ObserveLogicalTurn evaluates one normalized logical turn event on the
// attached TurnLoop.
func (s *Stack) ObserveLogicalTurn(ctx context.Context, ev contract.TurnEvent) (turnloopruntime.TurnCycleResult, error) {
	if s == nil || s.ctrl == nil {
		return turnloopruntime.TurnCycleResult{}, ErrStackClosed
	}
	result, err := s.ctrl.ObserveLogicalTurn(ctx, ev)
	s.signalRecovery(result, err)
	return result, err
}

// TriggerBetweenTurnEvent evaluates one non-turn opportunity trigger (zero
// extra model turns).
func (s *Stack) TriggerBetweenTurnEvent(ctx context.Context, swarmID string, phase contract.TurnPhase, taskName string, taskGen uint64, refs []contract.EvidenceRef) (turnloopruntime.TurnCycleResult, error) {
	if s == nil || s.ctrl == nil {
		return turnloopruntime.TurnCycleResult{}, ErrStackClosed
	}
	result, err := s.ctrl.TriggerBetweenTurnEvent(ctx, swarmID, phase, taskName, taskGen, refs)
	s.signalRecovery(result, err)
	return result, err
}

// SetPressure updates live host pressure signals on Commons (may pause starts,
// never enlarges envelope) and notifies active swarms via PhasePressureChange.
// Returns ErrManagedComputeNotEnrolled when the Stack is in reasoning-only mode.
func (s *Stack) SetPressure(ctx context.Context, p contract.ResourcePressure) error {
	if s == nil {
		return ErrStackClosed
	}
	s.lifecycleMu.Lock()
	closed := s.closed || s.rolledBack
	s.lifecycleMu.Unlock()
	if closed {
		return ErrStackClosed
	}
	if !s.managedCompute || s.coord == nil {
		return ErrManagedComputeNotEnrolled
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.coord.SetPressure(ctx, p); err != nil {
		return err
	}
	if st, err := s.coord.Status(ctx); err == nil && s.evidence != nil {
		_ = s.evidence.RecordPoolStatus(ctx, st)
	}
	if s.ctrl != nil && s.swarmMgr != nil {
		for _, sum := range s.swarmMgr.ListSwarmSummaries() {
			if sum.Status == swarm.SwarmStatusActive && sum.SwarmID != "" {
				_, _ = s.TriggerBetweenTurnEvent(ctx, sum.SwarmID, contract.PhasePressureChange, "", 0, []contract.EvidenceRef{
					{Kind: "pool_pressure", RefID: fmt.Sprintf("pause-%t", p.PauseStarts)},
				})
			}
		}
	}
	return nil
}

// Recover runs unified crash recovery across Package F (Commons), Package G
// (Supervisor gate epoch alignment + scope reconciliation), and the TurnLoop
// durable SQLite outbox. In reasoning-only mode, it reconciles the TurnLoop
// outbox cleanly without touching Commons.
func (s *Stack) Recover(ctx context.Context) (RecoveryReport, error) {
	if s == nil || s.ctrl == nil {
		return RecoveryReport{}, ErrStackClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.lifecycleMu.Lock()
	if s.closed || s.rolledBack {
		s.lifecycleMu.Unlock()
		return RecoveryReport{}, ErrStackClosed
	}
	s.lifecycleMu.Unlock()

	// Preserve the synchronous recovery report, then rescan for outstanding work.
	if s.recovery != nil {
		defer s.recovery.Signal()
	}
	if !s.managedCompute || s.coord == nil {
		outboxRep, outboxErr := s.ctrl.Reconcile(ctx)
		return RecoveryReport{Outbox: outboxRep}, outboxErr
	}

	admRep, admErr := s.coord.Recover(ctx)
	outboxRep, outboxErr := s.ctrl.Reconcile(ctx)
	pollRep, pollErr := s.ctrl.PollPoolOnce(ctx)
	return RecoveryReport{
		Admission: admRep,
		Outbox:    outboxRep,
		PoolPoll:  pollRep,
	}, errors.Join(admErr, outboxErr, pollErr)
}

// Diagnostics returns a read-only, PII-free operator health and coverage
// snapshot across reasoning state, optional Commons/Supervisor/BuildBroker,
// TurnLoop, UI evidence, and both 6-runtime and 16-(runtime,role) matrices.
func (s *Stack) Diagnostics(ctx context.Context) (DiagnosticsReport, error) {
	if s == nil {
		return DiagnosticsReport{}, ErrStackClosed
	}
	s.lifecycleMu.Lock()
	closed := s.closed
	rolledBack := s.rolledBack
	wiredRuntimes := slices.Clone(s.wiredRuntimes)
	s.lifecycleMu.Unlock()
	if closed || s.ctrl == nil {
		return DiagnosticsReport{}, ErrStackClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var (
		poolInc      = s.startReport.PoolIncarnation
		ownerEpoch   uint64
		phase        admission.GatePhase
		socketPath   string
		poolStatus   contract.PoolStatusSnapshot
		storageStats commons.StorageStats
		brokerStats  buildbroker.BrokerStats
		adapterStats brokeradapter.Stats
	)
	if s.managedCompute && s.coord != nil {
		st, err := s.coord.Status(ctx)
		if err != nil {
			return DiagnosticsReport{}, err
		}
		poolStatus = st
		poolInc = st.PoolIncarnation
		ownerEpoch = st.OwnerEpoch
		phase = s.coord.Phase()
		socketPath = s.coord.SocketPath()
		storageStats, _ = s.coord.StorageStats(ctx)
		if s.broker != nil {
			brokerStats = s.broker.Stats()
		}
		if s.adapter != nil {
			adapterStats = s.adapter.Stats()
		}
	}

	var tlStats turnloopruntime.ServiceStats
	if s.swarmMgr != nil {
		if ts, ok := s.swarmMgr.TurnLoopStats(); ok {
			tlStats = ts
		}
	}
	var uiRev uint64
	if s.evidence != nil {
		uiRev = s.evidence.Revision()
	}
	var (
		matrix     []swarm.RuntimeCoverageEntry
		roleMatrix []swarm.RuntimeCoverageEntry
	)
	if s.swarmMgr != nil {
		matrix = s.swarmMgr.TurnLoopCoverageMatrix()
		roleMatrix = s.swarmMgr.TurnLoopRoleCoverageMatrix()
	}

	var recoveryState string
	if s.recovery != nil {
		recoveryState = s.recovery.State().String()
	}
	return DiagnosticsReport{
		RecoveryState:          recoveryState,
		ReasoningActive:        !rolledBack,
		ManagedComputeEnrolled: s.managedCompute,
		HostRuntime:            s.startReport.HostRuntime,
		DriverHooksWired:       len(wiredRuntimes) > 0,
		WiredDriverRuntimes:    wiredRuntimes,
		PoolID:                 s.startReport.PoolID,
		PoolIncarnation:        poolInc,
		OwnerEpoch:             ownerEpoch,
		Phase:                  phase,
		EnforcementMode:        s.startReport.EnforcementMode,
		HostOS:                 s.startReport.HostOS,
		SocketPath:             socketPath,
		Envelope:               s.startReport.Envelope,
		PoolStatus:             poolStatus,
		Storage:                storageStats,
		BrokerStats:            brokerStats,
		AdapterStats:           adapterStats,
		TurnLoopStats:          tlStats,
		UIRevision:             uiRev,
		CoverageMatrix:         matrix,
		RoleCoverageMatrix:     roleMatrix,
		InventoryCheck:         s.startReport.InventoryCheck,
		PumpCycles:             s.pumpCycles.Load(),
		LastPumpError:          s.getLastPumpErr(),
	}, nil
}

// Rollback executes Revision 5 §8.4 deliberate single-gate rollback:
//  1. Cordons Commons admission immediately so no new launches can enter.
//  2. Cancels all active managed BuildBroker flights and waits boundedly for
//     their supervised drain & CloseHold settlement.
//  3. Delegates to admission.Coordinator.Rollback, which reconciles and proves
//     zero remaining holds, zero queued work, and zero active OS scopes BEFORE
//     closing Commons and restoring LegacyGate.
//  4. If cleanup cannot be proven, keeps the pool cordoned, leaves TurnLoop &
//     Diagnostics inspectable, NEVER restores LegacyGate, and returns an error
//     wrapping admission.ErrRollbackCleanupUnproven.
//  5. Only after cleanup is conclusively proven does Rollback stop the pump,
//     close managed BuildBroker, and detach TurnLoopController.
func (s *Stack) Rollback(ctx context.Context) (RollbackReport, error) {
	if s == nil {
		return RollbackReport{}, ErrStackClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}

	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	if s.closed {
		return RollbackReport{}, ErrStackClosed
	}
	if s.rolledBack {
		return s.lastRollback, nil
	}

	if !s.managedCompute || s.coord == nil {
		var report RollbackReport
		drainErr := s.drainRecovery(ctx)
		if s.swarmMgr != nil {
			s.forwardObserver.Bind(nil)
			if err := s.swarmMgr.DisableTurnLoop(); err != nil {
				return report, errors.Join(drainErr, err)
			}
			report.TurnLoopClosed = true
		}
		s.rolledBack = true
		s.lastRollback = report
		return report, drainErr
	}

	var report RollbackReport

	// Step 1: Durably cordon admission before cancelling in-flight broker runs
	// so no concurrent request can enter between cancel and coordinator rollback.
	_ = s.coord.Owner().Cordon(ctx, contract.ReasonPoolCordoned)

	// Step 2: Cancel active managed BuildBroker flights and wait boundedly for
	// brokeradapter RunManaged drain/settlement before Coordinator verifies empty.
	if s.adapter != nil {
		report.CancelledBroker = s.adapter.CancelAll(ctx, contract.ReasonPoolCordoned)
	}
	s.waitBrokerFlightsDrained(ctx, s.rollbackTimeout)

	// Step 3: Strict single-gate rollback via admission.Coordinator.
	admRep, err := s.coord.Rollback(ctx)
	report.Admission = admRep
	if err != nil {
		// Fail closed: pool remains cordoned, legacy gate NOT restored, and
		// Stack remains open for operator inspection / recovery / retry.
		return report, err
	}

	// Step 4: Cleanup proven and Commons epoch sealed -> finalize shutdown of
	// pump, managed BuildBroker, and TurnLoopController.
	s.stopPump()
	drainErr := s.drainRecovery(ctx)
	if s.broker != nil {
		_ = s.broker.Close()
		report.BrokerClosed = true
	}
	if s.swarmMgr != nil {
		s.forwardObserver.Bind(nil)
		_ = s.swarmMgr.DisableTurnLoop()
		report.TurnLoopClosed = true
	}
	s.rolledBack = true
	s.lastRollback = report
	return report, drainErr
}

// Close performs ordered, idempotent graceful shutdown without restoring a
// legacy gate: stops the event pump, cancels active managed BuildBroker
// flights, closes managed BuildBroker, detaches TurnLoopController, and closes
// admission.Coordinator (releasing the UDS socket and exclusive SQLite lock).
func (s *Stack) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true

	s.stopPump()

	var errs []error
	if err := s.drainRecovery(ctx); err != nil {
		errs = append(errs, err)
	}
	if s.adapter != nil {
		s.adapter.CancelAll(ctx, contract.ReasonPoolCordoned)
	}
	if s.broker != nil {
		if err := s.broker.Close(); err != nil {
			errs = append(errs, err)
		}
		s.waitBrokerFlightsDrained(ctx, min(s.drainTimeout, 3*time.Second))
	}
	if s.swarmMgr != nil {
		s.forwardObserver.Bind(nil)
		if err := s.swarmMgr.DisableTurnLoop(); err != nil {
			errs = append(errs, err)
		}
	}
	if s.coord != nil {
		if err := s.coord.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (s *Stack) waitBrokerFlightsDrained(ctx context.Context, timeout time.Duration) {
	if s.broker == nil {
		return
	}
	if s.broker.Stats().ActiveFlights == 0 {
		return
	}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if s.broker.Stats().ActiveFlights == 0 {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-deadline.C:
			return
		case <-ticker.C:
		}
	}
}

func (s *Stack) setLastPumpErr(msg string) {
	if msg != "" && s.recovery != nil {
		s.recovery.Signal()
	}
	s.pumpErrMu.Lock()
	s.lastPumpErr = msg
	s.pumpErrMu.Unlock()
}

func (s *Stack) getLastPumpErr() string {
	s.pumpErrMu.Lock()
	defer s.pumpErrMu.Unlock()
	return s.lastPumpErr
}

func isShutdownErr(err error) bool {
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, commons.ErrOwnerClosed) ||
		errors.Is(err, admission.ErrCoordinatorClosed) ||
		errors.Is(err, swarm.ErrTurnLoopDisabled) ||
		errors.Is(err, contract.ErrOwnerUnavailable)
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

type resolvedTurnLoopCogito struct {
	starterEnabled       *bool
	starterBundle        *startermemoria.StarterBundle
	starterBlend         *startermemoria.BlendConfig
	maxDeliberationDepth int
	disableDeliberation  bool
}

func resolveTurnLoopCogitoConfig(cfg Config) resolvedTurnLoopCogito {
	cogitoCfg, cfgErr := decisions.LoadCogitoConfig()
	if cfgErr != nil {
		// Fail closed on broken taper overlays or malformed trust anchors: keep
		// bounded defaults/env overrides for mode knobs, but ignore private overlays.
		cogitoCfg = decisions.CogitoConfigWithGetenv(os.Getenv)
	}

	delibMode := cfg.DeliberationMode
	if delibMode == "" {
		delibMode = cogitoCfg.DeliberationMode
	}
	if delibMode == "" {
		delibMode = taperpolicy.ModelModeActive
	}
	disableDelib := cfg.DisableDeliberation || delibMode != taperpolicy.ModelModeActive

	maxDepth := cfg.MaxDeliberationDepth
	if maxDepth <= 0 {
		maxDepth = cogitoCfg.MaxDeliberationDepth
	}

	starterMode := cfg.StarterMemoriaMode
	if starterMode == "" {
		if cfg.StarterEnabled != nil {
			if *cfg.StarterEnabled {
				starterMode = taperpolicy.ModelModeActive
			} else {
				starterMode = taperpolicy.ModelModeOff
			}
		} else if cogitoCfg.StarterMemoriaMode != "" {
			starterMode = cogitoCfg.StarterMemoriaMode
		} else {
			starterMode = taperpolicy.ModelModeActive
		}
	}

	starterEnabled := cfg.StarterEnabled
	if starterMode != taperpolicy.ModelModeActive {
		f := false
		starterEnabled = &f
	} else if starterEnabled == nil && cfg.StarterMemoriaMode == taperpolicy.ModelModeActive {
		t := true
		starterEnabled = &t
	}

	starterBundle := cfg.StarterBundle
	starterBlend := cfg.StarterBlendConfig
	if starterMode == taperpolicy.ModelModeActive {
		priorWeight := cfg.StarterPriorWeight
		if priorWeight <= 0 {
			priorWeight = cogitoCfg.StarterPriorWeight
		}
		if starterBundle == nil && cfgErr == nil &&
			!strings.EqualFold(strings.TrimSpace(cogitoCfg.OverlayPinSHA256), "builtin") &&
			!overlay.IsForcedBuiltin() {
			if cat := overlay.Active(); cat != nil && cat.Status().UsingOverlay && cat.Status().HasStarterMemoria {
				if b := cat.StarterMemoria(); b != nil {
					starterBundle = b
					bc := startermemoria.DefaultBlendConfig()
					bc.Trust = cat.StarterTrustAnchor()
					if priorWeight > 0 {
						bc.PriorWeight = float64(priorWeight)
					}
					starterBlend = &bc
				}
			}
		}
		if starterBlend == nil && priorWeight > 0 {
			bc := startermemoria.DefaultBlendConfig()
			bc.PriorWeight = float64(priorWeight)
			starterBlend = &bc
		} else if starterBlend != nil && cfg.StarterPriorWeight > 0 {
			bc := *starterBlend
			bc.PriorWeight = float64(cfg.StarterPriorWeight)
			starterBlend = &bc
		}
	} else {
		starterBundle = nil
		starterBlend = nil
	}

	return resolvedTurnLoopCogito{
		starterEnabled:       starterEnabled,
		starterBundle:        starterBundle,
		starterBlend:         starterBlend,
		maxDeliberationDepth: maxDepth,
		disableDeliberation:  disableDelib,
	}
}
