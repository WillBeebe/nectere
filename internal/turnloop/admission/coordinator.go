package admission

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/elastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

var (
	_ contract.PoolOwner = (*Coordinator)(nil)
	_ EventWaiter        = (*Coordinator)(nil)
)

// localSocketRegistry links in-process RunnerClients attached to a Coordinator's
// local Unix-domain socket so Coordinator.Rollback cleanly cancels and drains
// same-host RunnerClient holds and queued requests (unregistered on Close).
var (
	localSocketMu      sync.Mutex
	localSocketRunners = make(map[string]map[*RunnerClient]struct{})
)

func registerSocketRunner(sockPath string, rc *RunnerClient) {
	key := filepath.Clean(strings.TrimSpace(sockPath))
	if key == "" || key == "." || rc == nil {
		return
	}
	localSocketMu.Lock()
	if localSocketRunners[key] == nil {
		localSocketRunners[key] = make(map[*RunnerClient]struct{})
	}
	localSocketRunners[key][rc] = struct{}{}
	localSocketMu.Unlock()
}

func unregisterSocketRunner(sockPath string, rc *RunnerClient) {
	key := filepath.Clean(strings.TrimSpace(sockPath))
	if key == "" || key == "." || rc == nil {
		return
	}
	localSocketMu.Lock()
	if m := localSocketRunners[key]; m != nil {
		delete(m, rc)
		if len(m) == 0 {
			delete(localSocketRunners, key)
		}
	}
	localSocketMu.Unlock()
}

func snapshotSocketRunners(sockPath string) []*RunnerClient {
	key := filepath.Clean(strings.TrimSpace(sockPath))
	if key == "" || key == "." {
		return nil
	}
	localSocketMu.Lock()
	defer localSocketMu.Unlock()
	m := localSocketRunners[key]
	if len(m) == 0 {
		return nil
	}
	out := make([]*RunnerClient, 0, len(m))
	for rc := range m {
		out = append(out, rc)
	}
	return out
}

func clearSocketRunners(sockPath string) {
	key := filepath.Clean(strings.TrimSpace(sockPath))
	if key == "" || key == "." {
		return
	}
	localSocketMu.Lock()
	delete(localSocketRunners, key)
	localSocketMu.Unlock()
}

// Coordinator composes one real single-owner Package F commons.Service (with
// optional private UDS LocalServer), one real Package G supervisor.Supervisor +
// OneUseLaunchGate + CoalescedBrokerAdapter, and one real Package E
// elastic.Arbitrator behind a unified strict-enforcement admission, recovery,
// cutover/rollback, and non-polling event bridge API.
type Coordinator struct {
	mu                   sync.Mutex
	rollbackMu           sync.Mutex
	phase                GatePhase
	poolID               string
	socketPath           string
	clock                contract.Clock
	legacyGate           LegacyGateController
	owner                *commons.Service
	server               *commons.LocalServer
	sup                  *supervisor.Supervisor
	arb                  contract.WorkforceArbitrator
	broker               *supervisor.CoalescedBrokerAdapter
	profiles             map[string]contract.ResourceProfile
	evidence             contract.EvidenceSink
	bridge               *EventBridge
	rollbackDrainTimeout time.Duration
	drainTimeout         time.Duration

	inFlightMu    sync.Mutex
	inFlight      map[string]inFlightRun
	trackedKeys   map[string]contract.ExecutionKey
	brokerCancels map[uint64]context.CancelFunc
	nextBrokerSeq uint64
	inFlightWG    sync.WaitGroup
}

type inFlightRun struct {
	key    contract.ExecutionKey
	cancel context.CancelFunc
}

// brokerTrackingOwner wraps *commons.Service for CoalescedBrokerAdapter so
// Coordinator.Rollback knows every broker-submitted ExecutionKey and preserves
// cordoned idempotent/conflict Submit semantics matching commons.Service.
type brokerTrackingOwner struct {
	*commons.Service
	coord *Coordinator
}

func (b *brokerTrackingOwner) Submit(ctx context.Context, req contract.ExecutionRequest) (contract.SubmitReceipt, error) {
	if b.coord != nil {
		return b.coord.submitTracked(ctx, req)
	}
	return b.Service.Submit(ctx, req)
}

func (b *brokerTrackingOwner) Cancel(ctx context.Context, auth contract.CallerAuthority, key contract.ExecutionKey, reason contract.ReasonCode) (contract.CancelReceipt, error) {
	rec, err := b.Service.Cancel(ctx, auth, key, reason)
	if err == nil && rec.State == contract.ExecClosed && b.coord != nil {
		b.coord.untrackKey(key)
	}
	return rec, err
}

func (b *brokerTrackingOwner) CloseHold(ctx context.Context, req contract.CloseHoldRequest) (contract.TerminalReceipt, error) {
	rcpt, err := b.Service.CloseHold(ctx, req)
	if err == nil && b.coord != nil {
		b.coord.untrackKey(req.Key)
		if b.coord.evidence != nil {
			_ = b.coord.evidence.RecordTerminalReceipt(ctx, rcpt)
		}
	}
	return rcpt, err
}

// OpenAndCutover performs the Revision 5 §8.4 strict cutover sequence:
//  1. Validates strict enforcement configuration (zero shadow/advisory modes).
//  2. If LegacyGate is configured, pauses new legacy starts and verifies legacy
//     execution scopes are empty BEFORE opening Commons admission.
//  3. Instantiates real Package E elastic.Arbitrator (when cfg.Arbitrator==nil).
//  4. Opens single-owner Package F commons.Service (exclusive lock + SQLite WAL
//     + staged pinned Fabrica state + monotonic OwnerEpoch bump).
//  5. Instantiates real Package G supervisor.Supervisor bound to the live
//     OwnerEpoch and Backend.
//  6. Runs startup crash reconciliation (commons.Service.Reconcile + epoch sync)
//     before transitioning to PhaseActive (or PhaseCordoned if unknown scopes
//     or accounting mismatches exist).
//  7. Optionally binds the private 0600 local Unix-domain socket (SO_PEERCRED).
func OpenAndCutover(ctx context.Context, cfg Config) (*Coordinator, CutoverReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	resolvedMode, resolvedHostOS, err := validateConfig(cfg)
	if err != nil {
		return nil, CutoverReport{Phase: PhaseUninitialized}, err
	}

	report := CutoverReport{
		PoolID: cfg.PoolID,
		Phase:  PhaseCutoverPreflight,
	}

	// Step 1: Legacy preflight (pause + drain + verify empty). Any failure
	// aborts cutover cleanly without ever entering mixed dual-gate operation.
	if cfg.LegacyGate != nil {
		if err := cfg.LegacyGate.PauseLegacyStarts(ctx); err != nil {
			return nil, report, fmt.Errorf("%w: pause legacy starts: %v", ErrCutoverPreflightFailed, err)
		}
		report.LegacyPaused = true
		if err := cfg.LegacyGate.DrainAndVerifyEmpty(ctx); err != nil {
			return nil, report, fmt.Errorf("%w: drain legacy scopes: %v", ErrCutoverPreflightFailed, err)
		}
		report.LegacyDrained = true
	}

	// Step 2: Real Package E WorkforceArbitrator (deterministic Go+Fari).
	arb := cfg.Arbitrator
	if arb == nil {
		arb = elastic.NewArbitrator(elastic.Config{
			StarvationThreshold: cfg.StarvationThreshold,
		})
	}

	// Step 3: Open real Package F single-owner service (without Supervisor yet
	// so we can bind Package G to the exact live OwnerEpoch and run unified
	// startup reconciliation atomically).
	ownerCfg := commons.Config{
		DBPath:                   cfg.DBPath,
		PoolID:                   cfg.PoolID,
		PoolIncarnation:          cfg.PoolIncarnation,
		AllowExistingIncarnation: cfg.AllowExistingIncarnation,
		PolicyRevision:           cfg.PolicyRevision,
		OperatorCaps:             cfg.OperatorCaps,
		ParentLimits:             cfg.ParentLimits,
		EnforcementMode:          resolvedMode,
		HostOS:                   resolvedHostOS,
		AllowPGIDFallback:        cfg.AllowPGIDFallback,
		Clock:                    cfg.Clock,
		Profiles:                 maps.Clone(cfg.Profiles),
		ContentionPolicy:         cfg.ContentionPolicy,
		Arbitrator:               arb,
		Supervisor:               nil,
		StartWindow:              cfg.StartWindow,
		ScopeNamer:               commons.ScopeNameForAttempt,
		CostModel:                cfg.CostModel,
		OwnerBudgets:             maps.Clone(cfg.OwnerBudgets),
		TotalBudget:              cfg.TotalBudget,
		StorageLimits:            cfg.StorageLimits,
		FaultHooks:               cfg.FaultHooks,
	}
	svc, err := commons.Open(ctx, ownerCfg)
	if err != nil {
		return nil, report, err
	}

	cleanupOnErr := func(srv *commons.LocalServer) {
		if srv != nil {
			_ = srv.Close(context.Background())
		}
		_ = svc.Close()
	}

	st, err := svc.Status(ctx)
	if err != nil {
		cleanupOnErr(nil)
		return nil, report, err
	}

	// Step 4: Real Package G Supervisor + OneUseLaunchGate bound to live OwnerEpoch.
	drainTimeout := cfg.DrainTimeout
	if drainTimeout <= 0 {
		drainTimeout = DefaultDrainTimeout
	}
	rollbackTimeout := cfg.RollbackDrainTimeout
	if rollbackTimeout <= 0 {
		rollbackTimeout = DefaultRollbackDrainTimeout
	}

	trackedOwner := &brokerTrackingOwner{Service: svc}

	sup, err := supervisor.NewSupervisor(supervisor.Config{
		Owner:                  trackedOwner,
		Backend:                cfg.Backend,
		Clock:                  cfg.Clock,
		InitialOwnerEpoch:      st.OwnerEpoch,
		HostOS:                 resolvedHostOS,
		AllowPGIDFallback:      cfg.AllowPGIDFallback,
		DrainTimeout:           drainTimeout,
		WatchdogPollInterval:   cfg.WatchdogPollInterval,
		OnBeforeAuthorizeStart: cfg.OnBeforeAuthorizeStart,
		PreExecHook:            cfg.PreExecHook,
	})
	if err != nil {
		cleanupOnErr(nil)
		return nil, report, err
	}

	// Step 5: Startup crash reconciliation BEFORE opening admission.
	recReport, recErr := reconcileWithVerify(ctx, svc, sup)
	if recErr != nil && errors.Is(recErr, commons.ErrStorageFailure) {
		cleanupOnErr(nil)
		return nil, report, recErr
	}

	// Step 6: Optional private 0600 Unix-domain socket for independent runners.
	var srv *commons.LocalServer
	if strings.TrimSpace(cfg.SocketPath) != "" {
		srv, err = commons.ListenLocal(cfg.SocketPath, svc, cfg.PeerAuthorizer)
		if err != nil {
			cleanupOnErr(nil)
			return nil, report, err
		}
		report.SocketPath = srv.SocketPath()
	}

	evRuntime := cfg.EventRuntime
	if evRuntime == "" {
		evRuntime = contract.RuntimeLeaseWorker
	}
	bridge := NewEventBridge(EventBridgeConfig{
		PoolID:       cfg.PoolID,
		Owner:        svc,
		Clock:        cfg.Clock,
		Runtime:      evRuntime,
		TurnObserver: cfg.TurnObserver,
		EvidenceSink: cfg.EvidenceSink,
	})

	phase := PhaseActive
	postSt, stErr := svc.Status(ctx)
	if stErr != nil || recReport.PoolCordoned || postSt.Capacity.Cordoned {
		phase = PhaseCordoned
	}

	var sockPath string
	if srv != nil {
		sockPath = srv.SocketPath()
	}

	coord := &Coordinator{
		phase:                phase,
		poolID:               cfg.PoolID,
		socketPath:           sockPath,
		clock:                cfg.Clock,
		legacyGate:           cfg.LegacyGate,
		owner:                svc,
		server:               srv,
		sup:                  sup,
		arb:                  arb,
		profiles:             maps.Clone(cfg.Profiles),
		evidence:             cfg.EvidenceSink,
		bridge:               bridge,
		rollbackDrainTimeout: rollbackTimeout,
		drainTimeout:         drainTimeout,
		inFlight:             make(map[string]inFlightRun),
		trackedKeys:          make(map[string]contract.ExecutionKey),
		brokerCancels:        make(map[uint64]context.CancelFunc),
	}

	// Step 7: BuildBroker coalescing-preserving adapter wired to real F + G + AwaitGrant.
	trackedOwner.coord = coord
	cache := cfg.Cache
	if cache == nil {
		cache = supervisor.NewMemoryBuildCache()
	}
	brokerAdapter, err := supervisor.NewCoalescedBrokerAdapter(supervisor.BrokerAdapterConfig{
		Owner:      trackedOwner,
		Supervisor: sup,
		Clock:      cfg.Clock,
		Cache:      cache,
		AwaitGrant: func(waitCtx context.Context, req contract.ExecutionRequest, sub contract.SubmitReceipt) (contract.ComputeGrant, error) {
			return AwaitGrant(waitCtx, trackedOwner, sup, req, sub)
		},
	})
	if err != nil {
		cleanupOnErr(srv)
		return nil, report, err
	}
	coord.broker = brokerAdapter

	report.PoolIncarnation = svc.PoolIncarnation()
	report.OwnerEpoch = svc.OwnerEpoch()
	report.Phase = phase
	report.Reconcile = recReport
	return coord, report, nil
}

func validateConfig(cfg Config) (contract.EnforcementMode, string, error) {
	if strings.TrimSpace(cfg.DBPath) == "" {
		return "", "", fmt.Errorf("%w: DBPath is required", ErrInvalidConfig)
	}
	if strings.TrimSpace(cfg.PoolID) == "" {
		return "", "", fmt.Errorf("%w: PoolID is required", ErrInvalidConfig)
	}
	if cfg.Clock == nil {
		return "", "", fmt.Errorf("%w: non-nil contract.Clock is required", ErrInvalidConfig)
	}
	if cfg.Backend == nil {
		return "", "", fmt.Errorf("%w: non-nil supervisor.Backend is required (strict enforcement only)", ErrInvalidConfig)
	}
	hostOS := strings.TrimSpace(cfg.HostOS)
	if hostOS == "" {
		hostOS = strings.TrimSpace(cfg.Backend.HostOS())
	}
	if hostOS == "" {
		hostOS = runtime.GOOS
	}
	mode := cfg.EnforcementMode
	if mode == "" {
		mode = cfg.Backend.Mode()
	}
	if err := contract.CheckEnforcementAllowed(mode, hostOS, cfg.AllowPGIDFallback); err != nil {
		return "", "", err
	}
	if mode != cfg.Backend.Mode() {
		return "", "", fmt.Errorf("%w: config EnforcementMode %s != backend mode %s", ErrInvalidConfig, mode, cfg.Backend.Mode())
	}
	probeInc := cfg.PoolIncarnation
	if probeInc == "" {
		probeInc = "inc-probe"
	}
	if _, err := contract.DerivePoolEnvelope(cfg.PoolID, probeInc, cfg.OperatorCaps, cfg.ParentLimits); err != nil {
		return "", "", err
	}
	return mode, hostOS, nil
}

// Phase returns the coordinator's current cutover/rollback gate phase.
func (c *Coordinator) Phase() GatePhase {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phase
}

// Owner returns the underlying single-owner Package F commons.Service.
func (c *Coordinator) Owner() *commons.Service {
	return c.owner
}

// Supervisor returns the underlying Package G supervisor.Supervisor.
func (c *Coordinator) Supervisor() *supervisor.Supervisor {
	return c.sup
}

// Arbitrator returns the active Package E WorkforceArbitrator.
func (c *Coordinator) Arbitrator() contract.WorkforceArbitrator {
	return c.arb
}

// BrokerAdapter returns the wired Package G CoalescedBrokerAdapter.
func (c *Coordinator) BrokerAdapter() *supervisor.CoalescedBrokerAdapter {
	return c.broker
}

// EventBridge returns the non-polling pool-to-turn event bridge.
func (c *Coordinator) EventBridge() *EventBridge {
	return c.bridge
}

// SocketPath returns the bound private local Unix socket path, or "" if in-process only.
func (c *Coordinator) SocketPath() string {
	if c.server == nil {
		return ""
	}
	return c.server.SocketPath()
}

// Recover executes unified crash recovery across Package F and Package G:
// aligns the supervisor launch gate epoch with the live owner epoch, runs
// lock-free scope enumeration and draining via commons.Service.Reconcile,
// updates GatePhase, and wakes blocked waiters if the pool is uncordoned.
func (c *Coordinator) Recover(ctx context.Context) (RecoveryReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	if c.phase == PhaseClosed || c.phase == PhaseRolledBack {
		c.mu.Unlock()
		return RecoveryReport{}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrCoordinatorClosed)
	}
	c.mu.Unlock()

	liveEpoch := c.owner.OwnerEpoch()
	if c.sup.Gate().OwnerEpoch() < liveEpoch {
		_ = c.sup.Gate().AdvanceOwnerEpoch(liveEpoch)
	}

	beforeSt, _ := c.owner.Status(ctx)
	rec, err := reconcileWithVerify(ctx, c.owner, c.sup)

	afterSt, stErr := c.owner.Status(ctx)
	clearedQ := 0
	if stErr == nil && beforeSt.QuarantinedCount > afterSt.QuarantinedCount {
		clearedQ = beforeSt.QuarantinedCount - afterSt.QuarantinedCount
	}

	c.mu.Lock()
	if c.phase != PhaseRollingBack && c.phase != PhaseRolledBack && c.phase != PhaseClosed {
		if err != nil || rec.PoolCordoned || (stErr == nil && afterSt.Capacity.Cordoned) {
			c.phase = PhaseCordoned
		} else {
			c.phase = PhaseActive
		}
	}
	phase := c.phase
	c.mu.Unlock()

	return RecoveryReport{
		PoolID:            c.poolID,
		PoolIncarnation:   c.owner.PoolIncarnation(),
		OwnerEpoch:        c.owner.OwnerEpoch(),
		GateEpoch:         c.sup.Gate().OwnerEpoch(),
		Phase:             phase,
		Reconcile:         rec,
		ClearedQuarantine: clearedQ,
	}, err
}

// Rollback implements Revision 5 §8.4 deliberate single-gate rollback:
//  1. Stops new Commons admissions immediately (PhaseRollingBack + Cordon).
//  2. Cancels all queued and active managed work and seals launch gates.
//  3. Waits for in-flight supervised executions to drain and settle.
//  4. Runs full F+G Reconcile and enumerates live OS scopes.
//  5. ONLY when zero unsettled/quarantined holds AND zero active OS scopes are
//     proven, closes the Commons owner/socket (sealing the epoch) and invokes
//     LegacyGate.RestoreLegacyGate. If cleanup cannot be proven (e.g., escaped
//     processes or timeout), keeps the pool cordoned and NEVER restores the
//     legacy gate so dual admission gates cannot coexist.
func (c *Coordinator) Rollback(ctx context.Context) (RollbackReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	// Serialize concurrent Rollback invocations so two callers cannot race on
	// drain/close/RestoreLegacyGate.
	c.rollbackMu.Lock()
	defer c.rollbackMu.Unlock()

	c.mu.Lock()
	if c.phase == PhaseClosed {
		c.mu.Unlock()
		return RollbackReport{PoolID: c.poolID, Phase: PhaseClosed}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrCoordinatorClosed)
	}
	if c.phase == PhaseRolledBack {
		c.mu.Unlock()
		return RollbackReport{
			PoolID:         c.poolID,
			Phase:          PhaseRolledBack,
			CleanupProven:  true,
			LegacyRestored: c.legacyGate != nil,
		}, nil
	}
	c.phase = PhaseRollingBack
	c.mu.Unlock()

	report := RollbackReport{
		PoolID:           c.poolID,
		PoolIncarnation:  c.owner.PoolIncarnation(),
		SealedOwnerEpoch: c.owner.OwnerEpoch(),
		Phase:            PhaseRollingBack,
	}

	// Step 1: Durably cordon pool AND pause starts so even if Step 4 Reconcile
	// transiently clears cordon while draining prior holds, commons.admitLoopLocked
	// can NEVER admit a queued request during Rollback!
	if err := c.owner.Cordon(ctx, contract.ReasonPoolCordoned); err != nil {
		c.setPhase(PhaseCordoned)
		report.Phase = PhaseCordoned
		return report, err
	}
	beforeSt, _ := c.owner.Status(ctx)
	prevPressure := beforeSt.Capacity.Pressure
	pausedPressure := prevPressure
	pausedPressure.PauseStarts = true
	_ = c.owner.SetPressure(ctx, pausedPressure)
	restorePressure := func() {
		_ = c.owner.SetPressure(ctx, prevPressure)
	}

	// Step 2: Cancel all tracked in-flight supervised runs, broker/direct
	// submitted keys, and attached UDS RunnerClient workloads, and seal gates.
	c.inFlightMu.Lock()
	activeRuns := make([]inFlightRun, 0, len(c.inFlight))
	for _, r := range c.inFlight {
		activeRuns = append(activeRuns, r)
	}
	trackedKeys := make([]contract.ExecutionKey, 0, len(c.trackedKeys))
	for _, k := range c.trackedKeys {
		trackedKeys = append(trackedKeys, k)
	}
	brokerCancels := make([]context.CancelFunc, 0, len(c.brokerCancels))
	for _, fn := range c.brokerCancels {
		brokerCancels = append(brokerCancels, fn)
	}
	c.inFlightMu.Unlock()

	for _, r := range activeRuns {
		_, _, _ = c.sup.Gate().CancelOrSeal(ctx, r.key, contract.TerminationRevoked)
		_, _ = c.owner.CancelAsOwner(ctx, contract.CallerPoolOwner, r.key, contract.ReasonPoolCordoned)
		if r.cancel != nil {
			r.cancel()
		}
	}
	for _, k := range trackedKeys {
		_, _, _ = c.sup.Gate().CancelOrSeal(ctx, k, contract.TerminationRevoked)
		rec, cErr := c.owner.CancelAsOwner(ctx, contract.CallerPoolOwner, k, contract.ReasonPoolCordoned)
		if cErr == nil && rec.State == contract.ExecClosed {
			c.untrackKey(k)
		}
	}
	for _, fn := range brokerCancels {
		if fn != nil {
			fn()
		}
	}

	attachedRunners := snapshotSocketRunners(c.socketPath)
	udsActiveCount := 0
	for _, rc := range attachedRunners {
		udsActiveCount += rc.CancelAll(ctx, contract.ReasonPoolCordoned)
	}

	// Step 3: Wait boundedly for in-flight RunManaged goroutines (both in-process
	// and attached UDS RunnerClients) to complete SealAndDrain + CloseHold.
	// A timeout alone NEVER authorizes dual gates.
	waitDone := make(chan struct{})
	go func() {
		c.inFlightWG.Wait()
		for _, rc := range attachedRunners {
			rc.inFlightWG.Wait()
		}
		close(waitDone)
	}()
	drainTimer := time.NewTimer(c.rollbackDrainTimeout)
	select {
	case <-waitDone:
		drainTimer.Stop()
	case <-drainTimer.C:
	case <-ctx.Done():
		drainTimer.Stop()
	}

	// Step 4: Reconcile any remaining draining/quarantined/prior-epoch holds
	// and check live status + OS scope enumeration.
	rec, recErr := reconcileWithVerify(ctx, c.owner, c.sup)
	report.Reconcile = rec
	report.DrainedActive = len(rec.SealedNoStart) + len(rec.DrainedAndClosed) + len(activeRuns) + udsActiveCount

	// Re-cordon explicitly because clean Reconcile clears cordon; during
	// rollback admission MUST stay shut until owner closes! Only restore
	// PauseStarts after cordon is re-established so admission stays blocked.
	_ = c.owner.Cordon(ctx, contract.ReasonPoolCordoned)
	restorePressure()

	afterSt, stErr := c.owner.Status(ctx)
	if stErr != nil {
		c.setPhase(PhaseCordoned)
		report.Phase = PhaseCordoned
		return report, fmt.Errorf("%w: %w: status check failed: %v", contract.ErrPoolCordoned, ErrRollbackCleanupUnproven, stErr)
	}
	if beforeSt.QueuedCount > afterSt.QueuedCount {
		report.CancelledQueued = beforeSt.QueuedCount - afterSt.QueuedCount
	}

	remainingHolds := afterSt.HeldCount + afterSt.StartingCount + afterSt.RunningCount + afterSt.DrainingCount + afterSt.QuarantinedCount
	report.RemainingHolds = remainingHolds
	report.RemainingQueued = afterSt.QueuedCount

	scopes, enumErr := c.sup.EnumerateScopes(ctx, c.poolID)
	remainingActiveScopes := 0
	if enumErr == nil {
		for _, sc := range scopes {
			if sc.Active || sc.RemainingProcs > 0 || !sc.OwnerKnown {
				remainingActiveScopes++
			}
		}
	}
	report.RemainingScopes = remainingActiveScopes

	// Step 5: Fail-closed gate check — NEVER restore legacy gate if ANY hold,
	// uncancelled queued work, escaped process, unknown scope, or reconciliation
	// error remains!
	if recErr != nil || enumErr != nil || remainingHolds > 0 || afterSt.QueuedCount > 0 || remainingActiveScopes > 0 || len(rec.UnknownScopes) > 0 || len(rec.AccountingMismatches) > 0 {
		c.setPhase(PhaseCordoned)
		report.Phase = PhaseCordoned
		report.CleanupProven = false
		report.LegacyRestored = false
		return report, fmt.Errorf(
			"%w: %w: %w (remaining_holds=%d remaining_queued=%d remaining_scopes=%d unknown_scopes=%d)",
			contract.ErrPoolCordoned, contract.ErrScopeNotEmpty, ErrRollbackCleanupUnproven,
			remainingHolds, afterSt.QueuedCount, remainingActiveScopes, len(rec.UnknownScopes),
		)
	}

	// Step 6: Cleanup conclusively proven -> seal epoch by closing server + owner
	// BEFORE restoring legacy gate (strict single-gate handoff).
	clearSocketRunners(c.socketPath)
	if c.server != nil {
		_ = c.server.Close(ctx)
	}
	if err := c.owner.Close(); err != nil {
		c.setPhase(PhaseCordoned)
		report.Phase = PhaseCordoned
		return report, fmt.Errorf("%w: close commons owner during rollback: %v", ErrRollbackCleanupUnproven, err)
	}

	report.CleanupProven = true
	if c.legacyGate != nil {
		if err := c.legacyGate.RestoreLegacyGate(ctx); err != nil {
			c.setPhase(PhaseClosed)
			report.Phase = PhaseClosed
			return report, fmt.Errorf("restore legacy gate after Commons close: %w", err)
		}
		report.LegacyRestored = true
	}

	c.setPhase(PhaseRolledBack)
	report.Phase = PhaseRolledBack
	return report, nil
}

// Close shuts down the UDS server and single-owner SQLite lock cleanly without
// restoring a legacy gate (used for orderly service stops and restart tests).
func (c *Coordinator) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	if c.phase == PhaseClosed || c.phase == PhaseRolledBack {
		c.mu.Unlock()
		return nil
	}
	c.phase = PhaseClosed
	c.mu.Unlock()

	clearSocketRunners(c.socketPath)
	var errs []error
	if c.server != nil {
		if err := c.server.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if c.owner != nil {
		if err := c.owner.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (c *Coordinator) setPhase(p GatePhase) {
	c.mu.Lock()
	c.phase = p
	c.mu.Unlock()
}

func (c *Coordinator) ensureAdmitting() error {
	c.mu.Lock()
	p := c.phase
	c.mu.Unlock()
	switch p {
	case PhaseActive:
		return nil
	case PhaseCordoned, PhaseRollingBack:
		return fmt.Errorf("%w: %w (phase=%s)", contract.ErrPoolCordoned, ErrNotActive, p)
	case PhaseClosed, PhaseRolledBack:
		return fmt.Errorf("%w: %w (phase=%s)", contract.ErrOwnerUnavailable, ErrCoordinatorClosed, p)
	default:
		return fmt.Errorf("%w: phase=%s", ErrNotActive, p)
	}
}

// --- contract.PoolOwner & EventWaiter delegation so Coordinator plugs directly into i_loop & AwaitGrant ---

func (c *Coordinator) submitTracked(ctx context.Context, req contract.ExecutionRequest) (contract.SubmitReceipt, error) {
	c.mu.Lock()
	p := c.phase
	c.mu.Unlock()

	if p == PhaseClosed || p == PhaseRolledBack {
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonOwnerUnavailable},
			fmt.Errorf("%w: %w (phase=%s)", contract.ErrOwnerUnavailable, ErrCoordinatorClosed, p)
	}
	if p != PhaseActive {
		// Match commons.Service.Submit: allow idempotent replay and conflict
		// detection for ALREADY-COMMITTED keys even while cordoned/rolling back,
		// while strictly refusing new submissions.
		if _, found, gErr := c.owner.GetExecution(ctx, req.Key); gErr == nil && found {
			return c.owner.Submit(ctx, req)
		}
		err := c.ensureAdmitting()
		return contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonPoolCordoned}, err
	}

	c.trackKey(req.Key)
	sub, err := c.owner.Submit(ctx, req)
	// A new ticket can commit before Submit's admission pass or final read
	// sees cancellation. The caller will return on error before AwaitGrant
	// can withdraw it. Never cancel a denied request or an existing replay.
	if err != nil && sub.Status == contract.SubmitPending && sub.TicketID != "" && ctx != nil && ctx.Err() != nil {
		// Keep tracking the key for recovery until cancellation or drain closes it.
		return sub, errors.Join(err, ctx.Err(), c.withdrawCanceledSubmit(req.Key))
	}
	if err != nil || sub.State == contract.ExecClosed {
		c.untrackKey(req.Key)
	}
	return sub, err
}

func (c *Coordinator) withdrawCanceledSubmit(key contract.ExecutionKey) error {
	ctx, cancel := context.WithTimeout(context.Background(), c.drainTimeout)
	defer cancel()
	rec, err := c.CancelExecution(ctx, key.Authority, key, contract.ReasonNoChange)
	if err != nil || rec.State != contract.ExecDraining || rec.WasStarted {
		return err
	}
	// A grant may already have committed even if Submit returned a queued
	// receipt. Use the durable grant to close the hold before a retry.
	row, found, err := c.owner.GetExecution(ctx, key)
	if err != nil {
		return err
	}
	if !found || row.Grant == nil {
		return fmt.Errorf("%w: missing grant while withdrawing canceled submission", ErrGrantWaitAborted)
	}
	_, _, _, err = settleUnstartedGrant(c.sup, *row.Grant, contract.TerminationCancelled, contract.ReasonNoChange)
	return err
}

func (c *Coordinator) Submit(ctx context.Context, req contract.ExecutionRequest) (contract.SubmitReceipt, error) {
	return c.submitTracked(ctx, req)
}

func (c *Coordinator) PublishDemand(ctx context.Context, spec contract.DemandSpec) (contract.DemandRevisionOutcome, error) {
	c.mu.Lock()
	p := c.phase
	c.mu.Unlock()
	if p == PhaseClosed || p == PhaseRolledBack {
		return contract.DemandRevisionOutcome{}, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrCoordinatorClosed)
	}
	return c.owner.PublishDemand(ctx, spec)
}

func (c *Coordinator) Watch(ctx context.Context, poolID string, sinceSeq uint64) (contract.WatchBatch, error) {
	return c.owner.Watch(ctx, poolID, sinceSeq)
}

// WaitForEvent delegates to commons.Service.WaitForEvent so *Coordinator
// satisfies EventWaiter directly for zero-polling AwaitGrant / EventBridge use.
func (c *Coordinator) WaitForEvent(ctx context.Context, poolID string, sinceSeq uint64) (contract.WatchBatch, error) {
	return c.owner.WaitForEvent(ctx, poolID, sinceSeq)
}

func (c *Coordinator) Cancel(ctx context.Context, auth contract.CallerAuthority, key contract.ExecutionKey, reason contract.ReasonCode) (contract.CancelReceipt, error) {
	return c.CancelExecution(ctx, auth, key, reason)
}

func (c *Coordinator) AuthorizeStart(ctx context.Context, req contract.StartAuthorizationRequest) (contract.StartAuthorization, error) {
	if err := c.ensureAdmitting(); err != nil {
		return contract.StartAuthorization{Authorized: false, Reason: contract.ReasonPoolCordoned}, err
	}
	return c.owner.AuthorizeStart(ctx, req)
}

func (c *Coordinator) ReportScopeState(ctx context.Context, update contract.ScopeStateUpdate) error {
	return c.owner.ReportScopeState(ctx, update)
}

func (c *Coordinator) CloseHold(ctx context.Context, req contract.CloseHoldRequest) (contract.TerminalReceipt, error) {
	rcpt, err := c.owner.CloseHold(ctx, req)
	if err == nil {
		c.untrackKey(req.Key)
		if c.evidence != nil {
			_ = c.evidence.RecordTerminalReceipt(ctx, rcpt)
		}
	}
	return rcpt, err
}

func (c *Coordinator) Status(ctx context.Context) (contract.PoolStatusSnapshot, error) {
	return c.owner.Status(ctx)
}

// StorageStats exposes bounded storage telemetry from Package F.
func (c *Coordinator) StorageStats(ctx context.Context) (commons.StorageStats, error) {
	return c.owner.StorageStats(ctx)
}

// SetPressure updates host pressure signals (may pause starts, never enlarge envelope)
// and emits a non-turn PhasePressureChange notification through EventBridge.
func (c *Coordinator) SetPressure(ctx context.Context, p contract.ResourcePressure) error {
	if err := c.owner.SetPressure(ctx, p); err != nil {
		return err
	}
	if c.bridge != nil {
		_ = c.bridge.NotifyPressureChange(ctx, p)
	}
	return nil
}

// reconcileWithVerify runs Package F + Package G reconciliation. If pass 1
// drained known prior-epoch scopes whose live handles predated a freshly
// restarted Supervisor instance (making EnumerateScopes report OwnerKnown=false
// prior to drain), it runs one verification pass to confirm zero unknown live
// scopes remain before leaving the pool cordoned. Genuine orphan/foreign scopes
// and quarantined escaped-process scopes remain live on pass 2 and keep the
// pool strictly cordoned.
func reconcileWithVerify(ctx context.Context, svc *commons.Service, sup *supervisor.Supervisor) (commons.ReconcileReport, error) {
	rec, err := svc.Reconcile(ctx, sup)
	if err != nil {
		return rec, err
	}
	if rec.PoolCordoned && len(rec.UnknownScopes) > 0 &&
		(len(rec.DrainedAndClosed) > 0 || len(rec.SealedNoStart) > 0) &&
		len(rec.AccountingMismatches) == 0 {
		rec2, err2 := svc.Reconcile(ctx, sup)
		if err2 != nil {
			return rec, err2
		}
		rec.UnknownScopes = rec2.UnknownScopes
		rec.AccountingMismatches = rec2.AccountingMismatches
		rec.PoolCordoned = rec2.PoolCordoned
		rec.CordonReason = rec2.CordonReason
		rec.Quarantined = append(rec.Quarantined, rec2.Quarantined...)
		rec.DrainedAndClosed = append(rec.DrainedAndClosed, rec2.DrainedAndClosed...)
		rec.SealedNoStart = append(rec.SealedNoStart, rec2.SealedNoStart...)
	}
	return rec, nil
}

// AdmitNext explicitly invokes the Package F + Package E admission pump.
func (c *Coordinator) AdmitNext(ctx context.Context) ([]contract.ComputeGrant, error) {
	if err := c.ensureAdmitting(); err != nil {
		return nil, err
	}
	return c.owner.AdmitNext(ctx)
}

// RotateIncarnation archives the sealed Fabrica state at a fully drained
// boundary and advances PoolIncarnation + OwnerEpoch + supervisor gate epoch.
func (c *Coordinator) RotateIncarnation(ctx context.Context, newIncarnation string) (commons.RotationResult, error) {
	res, err := c.owner.RotateIncarnation(ctx, newIncarnation)
	if err != nil {
		return res, err
	}
	if c.sup.Gate().OwnerEpoch() < res.NewOwnerEpoch {
		_ = c.sup.Gate().AdvanceOwnerEpoch(res.NewOwnerEpoch)
	}
	return res, nil
}
