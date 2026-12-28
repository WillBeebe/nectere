package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	evapply "github.com/WillBeebe/eventum/adapter/vestigium/apply"
	evobserve "github.com/WillBeebe/eventum/adapter/vestigium/observe"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/mater/activity"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/vestigium"
)

const (
	defaultEventumReviewPrincipal         = "eventum-reconciler"
	defaultEventumSweepInterval           = 15 * time.Second
	defaultEventumMaxDecisionLogsPerSwarm = 500
)

type decisionLogPruner interface {
	PruneDecisionLogs(ctx context.Context, maxPerSwarm int) (int64, error)
}

type eventumReviewConfig struct {
	DataDir         string
	DBPath          string
	BaseURL         string
	BearerToken     string
	CallerPrincipal string
	HTTPClient      *http.Client
	Port            evnectere.ReviewPort // optional override for in-process testing
	Clock           contract.Clock
	LoopClock       activity.Clock // optional deterministic ticker clock for testing
	SweepInterval   time.Duration
	SwarmMgr        *swarm.Manager
	Mode            eventumReviewMode         // disabled ("") by default; opt-in "shadow" or "eventum_scheduler"
	Wake            *eventumReviewWakeOptions // optional WakePort / shadow / handoff settings
}

// eventumReviewReconciler runs Eventum's durable reviewwatch observer & conditional
// repair reconciler inside dag-runner against Nectere's authenticated Watch & Repair Port.
// Standard Nectere review submission and settlement never block on this reconciler and
// continue working cleanly when it is stopped.
type eventumReviewReconciler struct {
	// Serialize live observation and historical upserts without blocking NotifySwarm.
	reconcileMu   sync.Mutex
	recovered     map[string]bool
	port          evnectere.ReviewPort
	clock         contract.Clock
	store         *reviewwatch.SQLiteStore
	reconciler    *reviewwatch.Reconciler
	probeHook     func(ctx context.Context, ob reviewwatch.ReviewObligation, probeID string) error
	swarmMgr      *swarm.Manager
	principal     string
	sweepInterval time.Duration

	mode                            eventumReviewMode
	autoHandoff                     bool
	defaultLegacyOwner              string
	explicitLegacyOwner             bool
	legacyLeasesMu                  sync.Mutex
	legacyLeases                    map[string]reviewScopeLease
	metrics                         *eventumReviewMetrics
	wakeBridge                      *eventumReviewWakeBridge
	shadow                          *eventumReviewShadowRunner
	beforeDispatchLockHook          func(swarmID string)     // optional unexported test hook after Eventum admission pre-check, before lock
	beforeLegacyLockHook            func(swarmID string)     // optional unexported test hook after legacy admission pre-check, before lock
	afterFreezeHook                 func(swarmID, op string) // optional unexported test hook after FreezeSchedulerAdmission, before lock
	afterRollbackLookupNotFoundHook func(swarmID string)     // optional unexported test hook after !found lookup, before EnsureSchedulerState

	lastAttMu           sync.Mutex
	lastLoggedAttention map[string]int

	mu       sync.Mutex
	started  bool
	stopped  bool
	pending  map[string]struct{}
	loop     *activity.Loop
	cancelFn context.CancelFunc
	doneCh   chan struct{}
}

func startEventumReviewReconciler(cfg eventumReviewConfig) (*eventumReviewReconciler, error) {
	rec, err := newEventumReviewReconciler(cfg)
	if err != nil {
		return nil, err
	}
	rec.Start()
	return rec, nil
}

func newEventumReviewReconciler(cfg eventumReviewConfig) (*eventumReviewReconciler, error) {
	dbPath, err := resolveLegacyReviewDBPath(cfg)
	if err != nil {
		return nil, err
	}
	if err := validateEventumReviewDBIsolation(cfg); err != nil {
		return nil, err
	}
	principal := strings.TrimSpace(cfg.CallerPrincipal)
	if principal == "" {
		principal = defaultEventumReviewPrincipal
	}
	clk := cfg.Clock
	if clk == nil {
		clk = contract.SystemClock{}
	}
	sweep := cfg.SweepInterval
	if sweep <= 0 {
		sweep = defaultEventumSweepInterval
	}

	port := cfg.Port
	if port == nil {
		client, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
			BaseURL:         cfg.BaseURL,
			BearerToken:     cfg.BearerToken,
			CallerPrincipal: principal,
			HTTPClient:      cfg.HTTPClient,
			RequestTimeout:  10 * time.Second,
		})
		if err != nil {
			return nil, fmt.Errorf("init eventum HTTPReviewClient: %w", err)
		}
		port = client
	}

	store, err := reviewwatch.OpenSQLite(context.Background(), dbPath, reviewwatch.SQLiteOptions{
		Clock: clk,
	})
	if err != nil {
		return nil, fmt.Errorf("open eventum reviewwatch SQLite (%s): %w", dbPath, err)
	}
	if pruner, ok := any(store).(decisionLogPruner); ok {
		pCtx, pCancel := context.WithTimeout(context.Background(), 30*time.Second)
		if deleted, pErr := pruner.PruneDecisionLogs(pCtx, defaultEventumMaxDecisionLogsPerSwarm); pErr != nil {
			log.Printf("[dag-runner] warning: prune eventum decision_logs: %v", pErr)
		} else if deleted > 0 {
			log.Printf("[dag-runner] eventum_reviewwatch pruned %d historical decision_logs row(s)", deleted)
		}
		pCancel()
	}
	var probeHook func(ctx context.Context, ob reviewwatch.ReviewObligation, probeID string) error
	if cfg.SwarmMgr != nil {
		mgr := cfg.SwarmMgr
		probeHook = func(ctx context.Context, ob reviewwatch.ReviewObligation, probeID string) error {
			reviewer := ob.Slot.PinnedReviewer
			if ob.CurrentAssignment != nil && ob.CurrentAssignment.Reviewer.MemberName != "" {
				reviewer = ob.CurrentAssignment.Reviewer.MemberName
			}
			res, pErr := mgr.ProbeSilentReviewSlot(
				ctx,
				ob.Subject.SwarmID,
				ob.Subject.TaskName,
				ob.Slot.SlotID,
				reviewer,
				ob.Subject.Generation,
				ob.Epoch,
				probeID,
			)
			if pErr != nil {
				log.Printf("[dag-runner] eventum_probe swarm=%s task=%s slot=%s reviewer=%s probe=%s err=%v",
					ob.Subject.SwarmID, ob.Subject.TaskName, ob.Slot.SlotID, reviewer, probeID, pErr)
				return pErr
			}
			if res.Action != "" && res.Action != "noop_not_pending" && res.Action != "running_ok" {
				log.Printf("[dag-runner] eventum_probe swarm=%s task=%s slot=%s reviewer=%s probe=%s action=%s",
					ob.Subject.SwarmID, ob.Subject.TaskName, ob.Slot.SlotID, res.Reviewer, probeID, res.Action)
			}
			return nil
		}
	}
	reconciler, err := reviewwatch.NewReconciler(reviewwatch.Config{
		Clock:     clk,
		Store:     store,
		Port:      port,
		ProbeHook: probeHook,
	})
	if err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("init eventum reviewwatch reconciler: %w", err)
	}

	loop := activity.New()
	if cfg.LoopClock != nil {
		loop = activity.NewWithClock(cfg.LoopClock)
	}

	rec := &eventumReviewReconciler{
		port:                port,
		clock:               clk,
		recovered:           make(map[string]bool),
		store:               store,
		reconciler:          reconciler,
		probeHook:           probeHook,
		swarmMgr:            cfg.SwarmMgr,
		principal:           principal,
		sweepInterval:       sweep,
		legacyLeases:        make(map[string]reviewScopeLease),
		lastLoggedAttention: make(map[string]int),
		pending:             make(map[string]struct{}),
		loop:                loop,
	}
	if err := rec.initEventumReviewModes(cfg, dbPath, probeHook); err != nil {
		_ = store.Close()
		return nil, err
	}
	return rec, nil
}

func (r *eventumReviewReconciler) Start() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.started || r.stopped {
		r.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.started = true
	r.cancelFn = cancel
	r.doneCh = make(chan struct{})
	r.mu.Unlock()

	if r.swarmMgr != nil {
		r.swarmMgr.SetOnReviewPortEvent(r.NotifySwarm)
	}
	go r.run(ctx)
}

func (r *eventumReviewReconciler) NotifySwarm(swarmID string) {
	if r == nil {
		return
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return
	}
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return
	}
	r.pending[sid] = struct{}{}
	r.mu.Unlock()

	r.loop.Signal()
}

// ReconcileSwarm runs one synchronous reconciliation pass for swarmID against
// Nectere's authenticated Watch & Repair Port and returns the Eventum report.
// When an active WakePort scheduler holds ownership for swarmID, it dispatches
// through the WakePort path while fencing the legacy path for that scope.
func (r *eventumReviewReconciler) ReconcileSwarm(ctx context.Context, swarmID string) (reviewwatch.ReconcileReport, error) {
	if r == nil || r.reconciler == nil {
		return reviewwatch.ReconcileReport{}, fmt.Errorf("eventum review reconciler unavailable")
	}
	return r.dispatchSwarmReconcile(ctx, strings.TrimSpace(swarmID))
}

// ReconcileLegacySwarm executes the legacy single-sweep reconciler pass for swarmID
// and refuses to run when the scope is frozen, owned by Eventum, or bound to a
// different legacy owner/epoch. When the review host store is active, it holds
// the cross-instance scopeSchedulerLock through reconciliation and settled fill.
func (r *eventumReviewReconciler) ReconcileLegacySwarm(ctx context.Context, swarmID string) (reviewwatch.ReconcileReport, error) {
	if r == nil || r.reconciler == nil {
		return reviewwatch.ReconcileReport{}, fmt.Errorf("eventum review reconciler unavailable")
	}
	sid := strings.TrimSpace(swarmID)
	scope := evnectere.ReviewScope{
		SwarmID:         sid,
		CallerPrincipal: r.principal,
	}
	if r.beforeLegacyLockHook != nil && r.wakeBridge != nil && r.wakeBridge.hostStore != nil {
		r.reconcileMu.Lock()
		_, preErr := r.verifyActiveScheduler(ctx, sid, "legacy", 0)
		r.reconcileMu.Unlock()
		if preErr != nil {
			return reviewwatch.ReconcileReport{}, preErr
		}
		r.beforeLegacyLockHook(sid)
	}
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
	if err := r.preCheckActiveSchedulerReadOnly(ctx, sid, "legacy"); err != nil {
		return reviewwatch.ReconcileReport{}, err
	}
	if sid != "" {
		lock, lErr := r.acquireScopeSchedulerLock(ctx, sid)
		if lErr != nil {
			return reviewwatch.ReconcileReport{}, lErr
		}
		if lock != nil {
			defer func() { _ = lock.Release() }()
		}
	}
	st, err := r.verifyActiveScheduler(ctx, sid, "legacy", 0)
	if err != nil {
		return reviewwatch.ReconcileReport{}, err
	}
	activeRec := r.reconciler
	activePort := r.port
	var epoch uint64
	if r.wakeBridge != nil && r.wakeBridge.hostStore != nil {
		epoch = st.SchedulerEpoch
		checkOwner := func(cCtx context.Context) error {
			_, vErr := r.verifyActiveScheduler(cCtx, sid, "legacy", epoch)
			return vErr
		}
		activePort = wrapFencedReviewPort(r.port, checkOwner)
		fencedRec, recErr := reviewwatch.NewReconciler(reviewwatch.Config{
			Clock:     r.clock,
			Store:     r.store,
			Port:      activePort,
			ProbeHook: wrapFencedProbeHook(r.probeHook, checkOwner),
		})
		if recErr != nil {
			return reviewwatch.ReconcileReport{}, recErr
		}
		activeRec = fencedRec
	}
	report, err := activeRec.ReconcileScope(ctx, scope)
	if err != nil || report.SnapshotUsed {
		delete(r.recovered, scope.SwarmID)
	}
	if err == nil && !r.recovered[scope.SwarmID] {
		if epoch > 0 {
			if _, vErr := r.verifyActiveScheduler(ctx, sid, "legacy", epoch); vErr != nil {
				return report, vErr
			}
		}
		err = recoverSettledReviewsInto(ctx, activePort, r.store, r.clock, scope)
		r.recovered[scope.SwarmID] = err == nil
	}
	return report, err
}

func (r *eventumReviewReconciler) Stop() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return
	}
	r.stopped = true
	cancel := r.cancelFn
	done := r.doneCh
	started := r.started
	r.mu.Unlock()

	if r.swarmMgr != nil {
		r.swarmMgr.SetOnReviewPortEvent(nil)
	}
	if cancel != nil {
		cancel()
	}
	if started && done != nil {
		<-done
	}
	r.closeReviewModes()
	if r.store != nil {
		if err := r.store.Close(); err != nil {
			log.Printf("[dag-runner] warning: close eventum reviewwatch store: %v", err)
		}
	}
}

func (r *eventumReviewReconciler) run(ctx context.Context) {
	defer close(r.doneCh)
	r.recoverPendingWakeAcks(ctx)
	_ = r.loop.Run(ctx, r.sweepInterval, func(ctx context.Context, cause activity.Cause) {
		if cause == activity.Reconcile {
			r.sweepActiveSwarms(ctx)
		} else {
			r.drainPending(ctx)
		}
	})
}

func (r *eventumReviewReconciler) drainPending(ctx context.Context) {
	// New arrivals queue a follow-up pass. Return to the loop between batches
	// so a steady stream of notifications cannot starve periodic sweeps.
	r.mu.Lock()
	batch := r.pending
	r.pending = make(map[string]struct{})
	r.mu.Unlock()
	for sid := range batch {
		if ctx.Err() != nil {
			return
		}
		r.reconcileOne(ctx, sid)
	}
}

func (r *eventumReviewReconciler) sweepActiveSwarms(ctx context.Context) {
	active := map[string]bool{}
	if r.swarmMgr != nil {
		active = collectActiveSwarmIDs(r.swarmMgr)
	}
	// When WakePort scheduler is active, also discover any persisted scopes with lost
	// wakes or unacknowledged completions even if an in-memory notification was missed.
	if r.mode == eventumReviewModeEventumScheduler && r.wakeBridge != nil && r.wakeBridge.hostStore != nil {
		if known, err := r.wakeBridge.hostStore.ListKnownSwarms(ctx); err == nil {
			for _, sid := range known {
				if sid != "" {
					active[sid] = true
				}
			}
		}
	}
	for sid := range active {
		if ctx.Err() != nil {
			return
		}
		r.reconcileOne(ctx, sid)
	}
	r.lastAttMu.Lock()
	for sid := range r.lastLoggedAttention {
		if !active[sid] {
			delete(r.lastLoggedAttention, sid)
		}
	}
	r.lastAttMu.Unlock()
	r.reconcileMu.Lock()
	for sid := range r.recovered {
		if !active[sid] {
			delete(r.recovered, sid)
		}
	}
	r.reconcileMu.Unlock()

	if r.swarmMgr != nil {
		recCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		r.swarmMgr.RecoverQuotaAndGhostMembers(recCtx, r.clock.Now().UTC())
		cancel()
	}
}

func (r *eventumReviewReconciler) reconcileOne(ctx context.Context, swarmID string) {
	reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	rep, err := r.ReconcileSwarm(reqCtx, swarmID)
	if err != nil {
		if ctx.Err() == nil && !errors.Is(err, errReviewSchedulerFenced) && !strings.Contains(err.Error(), "not found") {
			log.Printf("[dag-runner] eventum_reviewwatch swarm=%s err=%v", swarmID, err)
		}
		return
	}
	surfaced := 0
	if r.swarmMgr != nil && len(rep.AttentionRows) > 0 {
		reviewerBySlot := make(map[string]string, len(rep.Obligations))
		for _, ob := range rep.Obligations {
			if ob.CurrentAssignment != nil && ob.CurrentAssignment.Reviewer.MemberName != "" {
				k := fmt.Sprintf("%s|%s|%d|%d", ob.Subject.TaskName, ob.Slot.SlotID, ob.Subject.Generation, ob.Epoch)
				reviewerBySlot[k] = ob.CurrentAssignment.Reviewer.MemberName
			}
		}
		items := make([]swarm.EventumAttentionItem, 0, len(rep.AttentionRows))
		for _, row := range rep.AttentionRows {
			k := fmt.Sprintf("%s|%s|%d|%d", row.TaskName, row.SlotID, row.ExpectedSubject.Generation, row.Epoch)
			reviewer := row.Pins.PinnedReviewer
			if assigned := reviewerBySlot[k]; assigned != "" {
				reviewer = assigned
			}
			items = append(items, swarm.EventumAttentionItem{
				TaskName:      row.TaskName,
				SlotID:        row.SlotID,
				Generation:    row.ExpectedSubject.Generation,
				Epoch:         row.Epoch,
				State:         string(row.State),
				ReviewerName:  reviewer,
				BlockedReason: row.BlockedReason,
				NextAction:    row.NextSafeAction,
			})
		}
		surfaced = r.swarmMgr.SurfaceEventumAttention(reqCtx, swarmID, items)
	}

	attCount := len(rep.AttentionRows)
	r.lastAttMu.Lock()
	prevAtt, seen := r.lastLoggedAttention[swarmID]
	attChanged := (!seen && attCount > 0) || (seen && prevAtt != attCount)
	if attCount > 0 || seen {
		r.lastLoggedAttention[swarmID] = attCount
	}
	r.lastAttMu.Unlock()

	if rep.RepairsApplied > 0 || rep.ProbesSent > 0 || surfaced > 0 || attChanged || (rep.EventsConsumed > 0 && attCount > 0) {
		log.Printf("[dag-runner] eventum_reviewwatch swarm=%s events=%d snapshot=%v probes=%d repairs_applied=%d attention=%d surfaced=%d",
			swarmID, rep.EventsConsumed, rep.SnapshotUsed, rep.ProbesSent, rep.RepairsApplied, attCount, surfaced)
	}
	if r.shadow != nil {
		r.logShadowParity(ctx, swarmID)
	}
}

func eventumReconcilerDisabled() bool {
	v := strings.TrimSpace(os.Getenv("NECTERE_DISABLE_EVENTUM_RECONCILER"))
	return v == "1" || strings.EqualFold(v, "true")
}

const (
	defaultProvenanceNamespace     = "nectere"
	defaultProvenanceSweepInterval = 30 * time.Second
	defaultProvenanceTTLSeconds    = int64(24 * 3600)
	defaultProvenancePolicyVersion = "nectere-provenance-recheck/v1"
)

type provenanceAutoVerifyResult struct {
	Verified           bool
	EvidenceSHA256     string
	CapsuleSHA256      string
	VerificationMethod string
	CompletedAt        time.Time
	ReceiptRef         string
	Summary            string
}

type provenanceAutoVerifyFunc func(ctx context.Context, swarmID string, ref swarm.ProvenanceTaskRef, claim contract.ClaimView) (provenanceAutoVerifyResult, error)

type eventumProvenanceConfig struct {
	DataDir       string
	DBPath        string
	Namespace     string
	Clock         contract.Clock
	LoopClock     activity.Clock // optional deterministic ticker clock for testing
	SweepInterval time.Duration
	DefaultTTLS   int64
	SwarmMgr      *swarm.Manager
	BuildBroker   *buildbroker.Broker
	AutoVerify    provenanceAutoVerifyFunc
	Faults        contract.CrashHook
	OnRescan      func(swarmID string, outcome contract.ApplyOutcome)
	Mode          eventumProvenanceMode         // disabled ("") by default; opt-in "shadow" or "eventum_scheduler"
	Wake          *eventumProvenanceWakeOptions // optional WakePort / shadow / handoff settings
	OnPassDone    func(cause activity.Cause, remainingPending int)
	OnObserve     func(swarmID string)
}

type provenanceReconcileReport struct {
	SwarmID             string
	GraphPath           string
	ObservedClaims      int
	AffectedClaims      int
	WaitingDependencies int
	RecoveredApplied    int
	RecoveredPostimage  int
	Applied             int
	Superseded          int
	Quarantined         int
	Unknown             int
	AttentionSurfaced   int
}

// eventumProvenanceReconciler closes the Vestigium -> Eventum -> Nectere
// selective recheck loop inside dag-runner. It wakes on Manager.onProvenanceEvent
// (plus periodic sweeps), acquires `<graph>.recheck.lock`, runs idempotent
// Applier.Recover on any unresolved two-store intents, evaluates Vestigium's
// selective BuildReproPlan, applies automated BuildBroker or settled LLM rework
// evidence in place via Applier.VerifyAndApply CAS, and surfaces unresolved
// drift or revocations via Manager.SurfaceProvenanceAttention.
type eventumProvenanceReconciler struct {
	reconcileMu      sync.Mutex
	namespace        string
	clock            contract.Clock
	store            *evapply.SQLiteStore
	observer         *evobserve.Observer
	applier          *evapply.Applier
	swarmMgr         *swarm.Manager
	autoVerify       provenanceAutoVerifyFunc
	customAutoVerify bool
	sweepInterval    time.Duration
	defaultTTLS      int64
	policyDigest     contract.Digest
	onRescanHook     func(swarmID string, outcome contract.ApplyOutcome)
	onPassDoneHook   func(cause activity.Cause, remainingPending int)
	onObserveHook    func(swarmID string)
	beforeLockHook   func(swarmID string) // optional test hook invoked right before AcquireSchedulerLock

	mode                eventumProvenanceMode
	autoHandoff         bool
	defaultLegacyOwner  string
	explicitLegacyOwner bool
	useWallExpiryTimer  bool
	expiryWakeCh        chan struct{}
	legacyLeasesMu      sync.Mutex
	legacyLeases        map[string]provenanceScopeLease
	metrics             *eventumProvenanceMetrics
	wakeBridge          *eventumProvenanceWakeBridge
	shadow              *shadowProvenanceRunner

	mu               sync.Mutex
	started          bool
	stopped          bool
	pending          map[string]struct{}
	graphIDToSwarmID map[string]string
	loop             *activity.Loop
	cancelFn         context.CancelFunc
	doneCh           chan struct{}
}

func startEventumProvenanceReconciler(cfg eventumProvenanceConfig) (*eventumProvenanceReconciler, error) {
	rec, err := newEventumProvenanceReconciler(cfg)
	if err != nil {
		return nil, err
	}
	rec.Start()
	return rec, nil
}

func newEventumProvenanceReconciler(cfg eventumProvenanceConfig) (*eventumProvenanceReconciler, error) {
	dbPath, err := resolveLegacyProvenanceDBPath(cfg)
	if err != nil {
		return nil, err
	}
	if err := validateEventumProvenanceDBIsolation(cfg); err != nil {
		return nil, err
	}
	ns := strings.TrimSpace(cfg.Namespace)
	if ns == "" {
		ns = defaultProvenanceNamespace
	}
	if err := contract.ValidateID(ns); err != nil {
		return nil, fmt.Errorf("invalid provenance namespace %q: %w", ns, err)
	}
	clk := cfg.Clock
	if clk == nil {
		clk = contract.SystemClock{}
	}
	sweep := cfg.SweepInterval
	if sweep <= 0 {
		sweep = defaultProvenanceSweepInterval
	}
	ttls := cfg.DefaultTTLS
	if ttls <= 0 {
		ttls = defaultProvenanceTTLSeconds
	}
	policyDigest, err := provenancePolicyDigest(ns, ttls)
	if err != nil {
		return nil, fmt.Errorf("compute provenance policy digest: %w", err)
	}

	st, err := evapply.OpenSQLite(context.Background(), dbPath, evapply.SQLiteOptions{
		Clock:     clk,
		CrashHook: cfg.Faults,
	})
	if err != nil {
		return nil, fmt.Errorf("open eventum provenance SQLite (%s): %w", dbPath, err)
	}

	autoVerify := cfg.AutoVerify
	customAutoVerify := autoVerify != nil
	if autoVerify == nil && cfg.BuildBroker != nil {
		autoVerify = buildBrokerProvenanceVerifier(cfg.BuildBroker)
	}

	loop := activity.New()
	if cfg.LoopClock != nil {
		loop = activity.NewWithClock(cfg.LoopClock)
	}

	rec := &eventumProvenanceReconciler{
		namespace:          ns,
		clock:              clk,
		store:              st,
		observer:           evobserve.New(evobserve.Config{ConditionalApplySupported: true}),
		swarmMgr:           cfg.SwarmMgr,
		autoVerify:         autoVerify,
		customAutoVerify:   customAutoVerify,
		sweepInterval:      sweep,
		defaultTTLS:        ttls,
		policyDigest:       policyDigest,
		onRescanHook:       cfg.OnRescan,
		onPassDoneHook:     cfg.OnPassDone,
		onObserveHook:      cfg.OnObserve,
		useWallExpiryTimer: cfg.LoopClock == nil && cfg.Clock == nil,
		expiryWakeCh:       make(chan struct{}, 1),
		legacyLeases:       make(map[string]provenanceScopeLease),
		pending:            make(map[string]struct{}),
		graphIDToSwarmID:   make(map[string]string),
		loop:               loop,
	}

	applier, err := evapply.New(evapply.Config{
		Store:  st,
		Clock:  clk,
		Faults: cfg.Faults,
		OnRescan: func(_ context.Context, ref contract.GraphRef, outcome contract.ApplyOutcome) {
			if rec.onRescanHook != nil {
				rec.onRescanHook(ref.GraphID, outcome)
			}
			// Re-queue swarm so downstream claims invalidated or unblocked by an
			// apply/conflict/recovery pass converge promptly.
			if outcome.Status == contract.ApplySuperseded || outcome.Status == contract.ApplyObsolete || outcome.Status == contract.ApplyApplied || outcome.Status == contract.ApplyPostimageObserved {
				rec.NotifySwarm(rec.resolveSwarmIDForGraph(ref.GraphID))
			}
		},
	})
	if err != nil {
		_ = st.Close()
		return nil, fmt.Errorf("init eventum vestigium applier: %w", err)
	}
	rec.applier = applier
	if err := rec.initEventumProvenanceModes(cfg, dbPath); err != nil {
		_ = st.Close()
		return nil, err
	}
	return rec, nil
}

func (r *eventumProvenanceReconciler) Start() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.started || r.stopped {
		r.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	r.started = true
	r.cancelFn = cancel
	r.doneCh = make(chan struct{})
	r.mu.Unlock()

	if r.swarmMgr != nil {
		r.swarmMgr.SetOnProvenanceEvent(r.NotifySwarm)
	}
	go r.run(ctx)
}

func (r *eventumProvenanceReconciler) NotifySwarm(swarmID string) {
	if r == nil {
		return
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return
	}
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return
	}
	r.pending[sid] = struct{}{}
	r.mu.Unlock()

	r.loop.Signal()
}

func (r *eventumProvenanceReconciler) Stop() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return
	}
	r.stopped = true
	cancel := r.cancelFn
	done := r.doneCh
	started := r.started
	r.mu.Unlock()

	if r.swarmMgr != nil {
		r.swarmMgr.SetOnProvenanceEvent(nil)
	}
	if cancel != nil {
		cancel()
	}
	if started && done != nil {
		<-done
	}
	r.closeProvenanceModes()
	if r.store != nil {
		if err := r.store.Close(); err != nil {
			log.Printf("[dag-runner] warning: close eventum provenance store: %v", err)
		}
	}
}

func (r *eventumProvenanceReconciler) run(ctx context.Context) {
	defer close(r.doneCh)
	r.recoverPendingWakeAcks(ctx)
	r.enqueueDurablePendingWork(ctx)
	if r.useWallExpiryTimer && r.wakeBridge != nil {
		expiryDone := make(chan struct{})
		go r.runExpiryTimer(ctx, expiryDone)
		defer func() { <-expiryDone }()
	}
	_ = r.loop.Run(ctx, r.sweepInterval, func(ctx context.Context, cause activity.Cause) {
		if cause == activity.Reconcile {
			r.sweepActiveSwarms(ctx)
		} else {
			r.drainPending(ctx)
		}
		if r.onPassDoneHook != nil {
			r.mu.Lock()
			remaining := len(r.pending)
			r.mu.Unlock()
			r.onPassDoneHook(cause, remaining)
		}
	})
}

func (r *eventumProvenanceReconciler) drainPending(ctx context.Context) {
	r.mu.Lock()
	batch := make([]string, 0, len(r.pending))
	for sid := range r.pending {
		batch = append(batch, sid)
	}
	r.pending = make(map[string]struct{})
	r.mu.Unlock()
	slices.Sort(batch)
	for _, sid := range batch {
		if ctx.Err() != nil {
			return
		}
		r.reconcileOne(ctx, sid, false)
	}
}

func (r *eventumProvenanceReconciler) sweepActiveSwarms(ctx context.Context) {
	active := map[string]bool{}
	if r.swarmMgr != nil {
		active = collectActiveSwarmIDs(r.swarmMgr)
	}
	if r.mode == eventumProvenanceModeEventumScheduler && r.wakeBridge != nil && r.wakeBridge.hostStore != nil {
		if known, err := r.wakeBridge.hostStore.ListKnownSwarms(ctx); err == nil {
			for _, sid := range known {
				if sid != "" {
					active[sid] = true
				}
			}
		}
	}
	sids := make([]string, 0, len(active))
	for sid := range active {
		sids = append(sids, sid)
	}
	slices.Sort(sids)
	for _, sid := range sids {
		if ctx.Err() != nil {
			return
		}
		if r.mode == eventumProvenanceModeEventumScheduler && r.wakeBridge != nil && r.wakeBridge.hostStore != nil {
			st, found, err := r.wakeBridge.hostStore.GetSchedulerState(ctx, sid)
			if err != nil {
				log.Printf("[dag-runner] eventum_provenance_scheduler_state swarm=%s err=%v", sid, err)
				continue
			}
			if !found && r.autoHandoff {
				st, err = r.wakeBridge.hostStore.EnsureSchedulerState(ctx, sid, "eventum", r.wakeBridge.defaultWriterID)
				if err != nil {
					log.Printf("[dag-runner] eventum_provenance_scheduler_state swarm=%s err=%v", sid, err)
					continue
				}
			}
			if st.AdmissionFrozen {
				continue
			}
			if st.ActiveScheduler == "eventum" {
				// Competing normal 30s sweep is disabled for Eventum-owned scopes;
				// run only the lightweight bounded recovery check.
				r.boundedRecoveryOne(ctx, sid)
				continue
			}
		}
		r.reconcileOne(ctx, sid, true)
	}
	r.mu.Lock()
	for gid, sid := range r.graphIDToSwarmID {
		if !active[sid] {
			delete(r.graphIDToSwarmID, gid)
		}
	}
	r.mu.Unlock()
}

func (r *eventumProvenanceReconciler) reconcileOne(ctx context.Context, swarmID string, isPeriodic bool) {
	reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	rep, err := r.ReconcileSwarm(reqCtx, swarmID)
	if err != nil {
		if ctx.Err() == nil && !strings.Contains(err.Error(), "not found") {
			log.Printf("[dag-runner] eventum_provenance swarm=%s err=%v", swarmID, err)
		}
		return
	}
	if isPeriodic && r.metrics != nil && rep.AffectedClaims == 0 && rep.Applied == 0 && rep.RecoveredApplied == 0 && rep.RecoveredPostimage == 0 {
		r.metrics.IdleScans.Add(1)
	}
	if rep.Applied > 0 || rep.RecoveredApplied > 0 || rep.RecoveredPostimage > 0 || rep.Quarantined > 0 || rep.Unknown > 0 || rep.AttentionSurfaced > 0 {
		log.Printf("[dag-runner] eventum_provenance swarm=%s claims=%d affected=%d applied=%d recovered_applied=%d recovered_postimage=%d quarantined=%d unknown=%d attention=%d",
			swarmID, rep.ObservedClaims, rep.AffectedClaims, rep.Applied, rep.RecoveredApplied, rep.RecoveredPostimage, rep.Quarantined, rep.Unknown, rep.AttentionSurfaced)
	}
	if r.shadow != nil {
		r.logShadowParity(ctx, swarmID)
	}
}

// ReconcileSwarm runs one serialized selective provenance recheck pass for
// swarmID under `<graph>.recheck.lock`:
//  1. Applier.Recover settles or retries any unresolved two-store intents.
//  2. Applier.Observe + Observer.BuildReproPlan + ProjectReproPlan identify the
//     affected selective frontier without mutating unaffected claims.
//  3. Ready claims are revised in place via Applier.VerifyAndApply CAS using
//     either a settled RecheckCandidate (LLM rework) or automated BuildBroker
//     verification; revoked, quarantined, or manual claims surface deduplicated
//     eventum_provenance_drift attention.
func (r *eventumProvenanceReconciler) ReconcileSwarm(ctx context.Context, swarmID string) (provenanceReconcileReport, error) {
	if r == nil || r.applier == nil || r.observer == nil || r.store == nil {
		return provenanceReconcileReport{}, fmt.Errorf("eventum provenance reconciler unavailable")
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return provenanceReconcileReport{}, fmt.Errorf("swarm_id must not be empty")
	}
	return r.dispatchProvenanceReconcile(ctx, sid)
}

func (r *eventumProvenanceReconciler) reconcileSwarmDomainLocked(
	ctx context.Context,
	sid, expectedScheduler string,
	expectedEpoch uint64,
	needPostDigest bool,
) (provenanceConsumeResult, error) {
	target, ok := r.swarmMgr.ProvenanceGraphTarget(sid)
	if !ok {
		return provenanceConsumeResult{Report: provenanceReconcileReport{SwarmID: sid}}, nil
	}
	rep := provenanceReconcileReport{
		SwarmID:   sid,
		GraphPath: target.GraphPath,
	}
	if _, statErr := os.Lstat(target.GraphPath); os.IsNotExist(statErr) {
		return provenanceConsumeResult{Report: rep, UpdateNextExpiry: needPostDigest}, nil
	}

	graphID := sanitizeProvenanceGraphID(sid)
	r.recordGraphSwarmMapping(graphID, sid)
	ref := contract.GraphRef{
		Namespace:    r.namespace,
		GraphID:      graphID,
		Epoch:        1,
		StorageAlias: "vestigium",
		ResolvedPath: target.GraphPath,
	}

	if r.beforeLockHook != nil {
		r.beforeLockHook(sid)
	}
	lock, err := r.applier.AcquireSchedulerLock(ctx, target.GraphPath)
	if err != nil {
		return provenanceConsumeResult{Report: rep}, fmt.Errorf("acquire provenance scheduler lock (%s): %w", target.GraphPath, err)
	}
	defer func() { _ = lock.Release() }()
	if expectedEpoch > 0 {
		if _, fErr := r.verifyActiveScheduler(ctx, sid, expectedScheduler, expectedEpoch); fErr != nil {
			return provenanceConsumeResult{Report: rep}, fErr
		}
	}

	now := r.clock.Now().UTC()
	var attention []swarm.ProvenanceAttentionItem

	// Step 1: Crash recovery FIRST before any new observation/apply decisions.
	recOutcomes, recErr := r.applier.Recover(ctx, ref, evapply.RecoveryOptions{
		Now:                 now,
		ExpectedEpoch:       ref.Epoch,
		CurrentPolicyDigest: r.policyDigest,
	})
	for _, ro := range recOutcomes {
		switch ro.Outcome.Status {
		case contract.ApplyApplied:
			rep.RecoveredApplied++
		case contract.ApplyPostimageObserved:
			rep.RecoveredPostimage++
		case contract.ApplySuperseded, contract.ApplyObsolete:
			rep.Superseded++
		case contract.ApplyQuarantined:
			rep.Quarantined++
			attention = append(attention, swarm.ProvenanceAttentionItem{
				TaskName:   provenanceTaskNameForClaim(target, ro.ClaimID),
				ClaimID:    ro.ClaimID,
				RepairKey:  string(ro.ApplyKey),
				Reason:     string(ro.Outcome.Reason),
				Severity:   "quarantined",
				Summary:    fmt.Sprintf("Vestigium recovery quarantined claim %s (%s)", ro.ClaimID, ro.Outcome.Reason),
				NextAction: ro.Outcome.Message,
			})
		case contract.ApplyUnknown:
			rep.Unknown++
			attention = append(attention, swarm.ProvenanceAttentionItem{
				TaskName:   provenanceTaskNameForClaim(target, ro.ClaimID),
				ClaimID:    ro.ClaimID,
				RepairKey:  string(ro.ApplyKey),
				Reason:     string(ro.Outcome.Reason),
				Severity:   "incident",
				Summary:    fmt.Sprintf("Vestigium recovery left claim %s in apply_unknown", ro.ClaimID),
				NextAction: ro.Outcome.Message,
			})
		}
	}
	if recErr != nil {
		if len(attention) > 0 {
			rep.AttentionSurfaced = r.swarmMgr.SurfaceProvenanceAttention(ctx, sid, attention)
		}
		return provenanceConsumeResult{Report: rep}, recErr
	}

	// Capture the exact pre-observe graph snapshot so any post-apply digest is
	// derived strictly from proven processed state + our own applied intents
	// (never re-sampled from disk or swarmMgr, which could mask unrelated drift
	// introduced concurrently during Verify).
	var (
		preGraph             *vestigium.Graph
		preGraphSHA          string
		preObsDigest         contract.Digest
		preRepro             vestigium.ReproPlan
		preGraphReady        bool
		preGraphMatched      bool
		expectedGraph        *vestigium.Graph
		expectedGraphMutated bool
	)
	if needPostDigest {
		if raw, shaHex, present, rErr := readRegularFileBytesNoFollow(target.GraphPath); rErr == nil && present {
			if parsed, uErr := vestigium.UnmarshalJSONGraph(raw); uErr == nil {
				if preSnap, oErr := evobserve.ObserveGraph(parsed, ref, now, defaultProvenanceClaimCapabilities()); oErr == nil {
					if pr, pErr := evobserve.BuildReproPlan(parsed, now, vestigium.ReproPlanOptions{}); pErr == nil {
						preGraph = parsed
						preGraphSHA = shaHex
						preObsDigest = preSnap.GraphDigest
						preRepro = pr
						preGraphReady = true
					}
				}
			}
		}
	}

	// Step 2: Authoritative read-only observation + selective BuildReproPlan.
	if expectedEpoch > 0 {
		if _, fErr := r.verifyActiveScheduler(ctx, sid, expectedScheduler, expectedEpoch); fErr != nil {
			return provenanceConsumeResult{Report: rep}, fErr
		}
	}
	if r.metrics != nil {
		r.metrics.ObserveCalls.Add(1)
	}
	if r.onObserveHook != nil {
		r.onObserveHook(sid)
	}
	snap, err := r.applier.Observe(ctx, ref, now)
	if err != nil {
		return provenanceConsumeResult{Report: rep}, err
	}
	rep.ObservedClaims = len(snap.Claims)
	for _, cv := range snap.Claims {
		if uErr := r.store.UpsertObservation(ctx, ref.Namespace, ref.GraphID, ref.Epoch, cv, now); uErr != nil {
			return provenanceConsumeResult{Report: rep}, fmt.Errorf("persist provenance observation (%s): %w", cv.ID, uErr)
		}
	}
	reproPlan, err := r.observer.BuildReproPlan(ctx, ref, now, vestigium.ReproPlanOptions{})
	if err != nil {
		return provenanceConsumeResult{Report: rep}, err
	}
	rep.AffectedClaims = reproPlan.AffectedCount
	if preGraphReady && snap.GraphDigest == preObsDigest && reproPlansMatch(preRepro, reproPlan) {
		preGraphMatched = true
		expectedGraph = preGraph.Clone()
	}

	candidatesByClaim := indexLatestRecheckCandidates(target.RecheckCandidates)
	bindings := make(map[string]contract.MaintenanceSpec, len(reproPlan.Queue))
	for _, item := range reproPlan.Queue {
		if cand, ok := candidatesByClaim[item.ClaimID]; ok {
			bindings[item.ClaimID] = contract.MaintenanceSpec{
				Graph:  ref.GraphID,
				Claim:  item.ClaimID,
				Target: "nectere-recheck-task",
				Node:   cand.TaskName,
				TTLS:   r.defaultTTLS,
			}
			continue
		}
		if r.autoVerify != nil {
			if refTask, ok := target.AcceptedTasksByClaimID[item.ClaimID]; ok && !refTask.ReadOnly && (len(refTask.VerifyPackages) > 0 || r.customAutoVerify) {
				bindings[item.ClaimID] = contract.MaintenanceSpec{
					Graph:  ref.GraphID,
					Claim:  item.ClaimID,
					Target: "nectere-buildbroker",
					Node:   refTask.TaskName,
					TTLS:   r.defaultTTLS,
				}
			}
		}
	}

	planReport, err := evobserve.ProjectReproPlan(snap, reproPlan, bindings)
	if err != nil {
		return provenanceConsumeResult{Report: rep}, err
	}

	var vg *vestigium.Graph
	loadGraph := func() (*vestigium.Graph, error) {
		if vg != nil {
			return vg, nil
		}
		loaded, lErr := vestigium.Load(target.GraphPath)
		if lErr != nil {
			return nil, lErr
		}
		vg = loaded
		return vg, nil
	}

	// Step 3: Process selective frontier in topological order.
	for _, pc := range planReport.Claims {
		cv := snap.Claims[pc.ClaimID]
		taskName := provenanceTaskNameForClaim(target, pc.ClaimID)
		switch pc.Status {
		case "quarantined":
			rep.Quarantined++
			attention = append(attention, swarm.ProvenanceAttentionItem{
				TaskName:   taskName,
				ClaimID:    pc.ClaimID,
				RepairKey:  string(pc.RepairKey),
				Reason:     nonEmptyStr(string(pc.Reason), string(contract.ReasonClaimRevoked)),
				Severity:   "quarantined",
				Summary:    fmt.Sprintf("Claim %s quarantined (%s)", pc.ClaimID, nonEmptyStr(cv.RevokedReason, string(pc.Reason))),
				NextAction: "Inspect revocation/quarantine evidence before scheduling replacement work.",
			})
		case "waiting_dependency":
			rep.WaitingDependencies++
			continue
		case "manual":
			attention = append(attention, swarm.ProvenanceAttentionItem{
				TaskName:   taskName,
				ClaimID:    pc.ClaimID,
				RepairKey:  string(pc.RepairKey),
				Reason:     staleReasonCodeForClaim(cv),
				Severity:   "drift",
				Summary:    fmt.Sprintf("Settled claim %s requires selective recheck (%s)", pc.ClaimID, staleReasonCodeForClaim(cv)),
				NextAction: fmt.Sprintf("Schedule rework task bound with BindTaskRecheckTarget(%q, <rework_task>, %q, <repair_key>) to revise claim in place.", sid, pc.ClaimID),
			})
		case "ready":
			g, gErr := loadGraph()
			if gErr != nil {
				return provenanceConsumeResult{Report: rep}, gErr
			}
			prePin, ancPins, pinErr := evobserve.BuildClaimPins(g, pc.ClaimID, now)
			if pinErr != nil {
				return provenanceConsumeResult{Report: rep}, pinErr
			}
			binding := bindings[pc.ClaimID]
			bindingDigest, bErr := contract.CanonicalDigest(binding)
			if bErr != nil {
				return provenanceConsumeResult{Report: rep}, bErr
			}

			var (
				applyReq evapply.ApplyRequest
				skip     bool
			)
			if cand, hasCand := candidatesByClaim[pc.ClaimID]; hasCand {
				applyReq, err = r.buildCandidateApplyRequest(ref, pc, cv, prePin, ancPins, binding, bindingDigest, cand, now)
				if err != nil {
					return provenanceConsumeResult{Report: rep}, err
				}
			} else if refTask, hasTask := target.AcceptedTasksByClaimID[pc.ClaimID]; hasTask && r.autoVerify != nil {
				autoRes, aErr := r.autoVerify(ctx, sid, refTask, cv)
				if aErr != nil || !autoRes.Verified || !isHex64Str(autoRes.EvidenceSHA256) {
					detail := "automated BuildBroker recheck failed"
					if aErr != nil {
						detail = aErr.Error()
					} else if strings.TrimSpace(autoRes.Summary) != "" {
						detail = autoRes.Summary
					}
					attention = append(attention, swarm.ProvenanceAttentionItem{
						TaskName:   refTask.TaskName,
						ClaimID:    pc.ClaimID,
						RepairKey:  string(pc.RepairKey),
						Reason:     "auto_recheck_failed",
						Severity:   "drift",
						Summary:    fmt.Sprintf("Automated BuildBroker recheck failed for %s (%s)", refTask.TaskName, pc.ClaimID),
						NextAction: fmt.Sprintf("%s; schedule rework task bound to %s", detail, pc.ClaimID),
					})
					skip = true
				} else {
					applyReq, err = r.buildAutoVerifyApplyRequest(ref, pc, cv, prePin, ancPins, binding, bindingDigest, refTask, autoRes, now)
					if err != nil {
						return provenanceConsumeResult{Report: rep}, err
					}
				}
			} else {
				skip = true
			}
			if skip {
				continue
			}

			if expectedEpoch > 0 {
				if _, fErr := r.verifyActiveScheduler(ctx, sid, expectedScheduler, expectedEpoch); fErr != nil {
					return provenanceConsumeResult{Report: rep}, fErr
				}
			}
			applyRes, applyErr := r.applier.VerifyAndApply(ctx, applyReq)
			switch applyRes.Outcome.Status {
			case contract.ApplyApplied:
				rep.Applied++
				vg = nil // reload on any subsequent ready claim in the same pass
				if expectedGraph != nil {
					if applyIntentToExpectedGraph(expectedGraph, applyRes.Intent) {
						expectedGraphMutated = true
					} else {
						expectedGraph = nil
					}
				}
			case contract.ApplyPostimageObserved:
				rep.RecoveredPostimage++
				vg = nil
				if expectedGraph != nil {
					okPost, mutated := applyOrVerifyPostimageOnExpectedGraph(expectedGraph, applyRes.Intent)
					if !okPost {
						expectedGraph = nil
					} else if mutated {
						expectedGraphMutated = true
					}
				}
			case contract.ApplySuperseded, contract.ApplyObsolete:
				rep.Superseded++
			case contract.ApplyQuarantined:
				rep.Quarantined++
				attention = append(attention, swarm.ProvenanceAttentionItem{
					TaskName:   taskName,
					ClaimID:    pc.ClaimID,
					RepairKey:  string(applyReq.RepairKey),
					Reason:     string(applyRes.Outcome.Reason),
					Severity:   "quarantined",
					Summary:    fmt.Sprintf("Selective recheck apply quarantined claim %s (%s)", pc.ClaimID, applyRes.Outcome.Reason),
					NextAction: applyRes.Outcome.Message,
				})
			case contract.ApplyUnknown:
				rep.Unknown++
				attention = append(attention, swarm.ProvenanceAttentionItem{
					TaskName:   taskName,
					ClaimID:    pc.ClaimID,
					RepairKey:  string(applyReq.RepairKey),
					Reason:     string(applyRes.Outcome.Reason),
					Severity:   "incident",
					Summary:    fmt.Sprintf("Selective recheck apply left claim %s in apply_unknown", pc.ClaimID),
					NextAction: applyRes.Outcome.Message,
				})
			}
			if applyErr != nil {
				if len(attention) > 0 {
					rep.AttentionSurfaced = r.swarmMgr.SurfaceProvenanceAttention(ctx, sid, attention)
				}
				return provenanceConsumeResult{Report: rep}, applyErr
			}
		}
	}

	if len(attention) > 0 {
		rep.AttentionSurfaced = r.swarmMgr.SurfaceProvenanceAttention(ctx, sid, attention)
	}
	res := provenanceConsumeResult{Report: rep}
	if needPostDigest && preGraphMatched && expectedGraph != nil {
		res.NextExpiryAt = earliestFutureExpiry(expectedGraph, now)
		res.UpdateNextExpiry = true
		if (rep.Applied > 0 || rep.RecoveredApplied > 0 || rep.RecoveredPostimage > 0) && rep.WaitingDependencies == 0 && rep.Superseded == 0 {
			var (
				provenGraphSHA string
				shaOK          bool
			)
			if expectedGraphMutated {
				if marshaled, mErr := vestigium.MarshalJSONGraph(expectedGraph); mErr == nil {
					sum := sha256.Sum256(marshaled)
					provenGraphSHA = hex.EncodeToString(sum[:])
					shaOK = true
				}
			} else {
				provenGraphSHA = preGraphSHA
				shaOK = true
			}
			if shaOK {
				if sd, _, hasState, dErr := computeProvenanceStateDigestFromGraph(true, provenGraphSHA, target); dErr == nil && hasState {
					res.PostDigest = string(sd)
				}
			}
		}
	}
	return res, nil
}
