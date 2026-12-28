package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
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
	"github.com/WillBeebe/nectere/v2/internal/provenance"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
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
	swarmMgr      *swarm.Manager
	principal     string
	sweepInterval time.Duration

	mode        eventumReviewMode
	autoHandoff bool
	metrics     *eventumReviewMetrics
	wakeBridge  *eventumReviewWakeBridge
	shadow      *eventumReviewShadowRunner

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

	metrics, wakeBridge, shadow, autoHandoff, err := initEventumReviewModes(cfg, dbPath, port, store, probeHook)
	if err != nil {
		_ = store.Close()
		return nil, err
	}

	loop := activity.New()
	if cfg.LoopClock != nil {
		loop = activity.NewWithClock(cfg.LoopClock)
	}

	return &eventumReviewReconciler{
		port:                port,
		clock:               clk,
		recovered:           make(map[string]bool),
		store:               store,
		reconciler:          reconciler,
		swarmMgr:            cfg.SwarmMgr,
		principal:           principal,
		sweepInterval:       sweep,
		mode:                cfg.Mode,
		autoHandoff:         autoHandoff,
		metrics:             metrics,
		wakeBridge:          wakeBridge,
		shadow:              shadow,
		lastLoggedAttention: make(map[string]int),
		pending:             make(map[string]struct{}),
		loop:                loop,
	}, nil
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
// and refuses to run when the scope has handed off to Eventum's WakePort scheduler.
func (r *eventumReviewReconciler) ReconcileLegacySwarm(ctx context.Context, swarmID string) (reviewwatch.ReconcileReport, error) {
	if r == nil || r.reconciler == nil {
		return reviewwatch.ReconcileReport{}, fmt.Errorf("eventum review reconciler unavailable")
	}
	scope := evnectere.ReviewScope{
		SwarmID:         strings.TrimSpace(swarmID),
		CallerPrincipal: r.principal,
	}
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
	if _, err := r.verifyActiveSchedulerLocked(ctx, scope.SwarmID, "legacy"); err != nil {
		return reviewwatch.ReconcileReport{}, err
	}
	report, err := r.reconciler.ReconcileScope(ctx, scope)
	if err != nil || report.SnapshotUsed {
		delete(r.recovered, scope.SwarmID)
	}
	if err == nil && !r.recovered[scope.SwarmID] {
		err = r.recoverSettledReviews(ctx, scope)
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
		if ctx.Err() == nil && !strings.Contains(err.Error(), "not found") {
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
	SweepInterval time.Duration
	DefaultTTLS   int64
	SwarmMgr      *swarm.Manager
	BuildBroker   *buildbroker.Broker
	AutoVerify    provenanceAutoVerifyFunc
	Faults        contract.CrashHook
	OnRescan      func(swarmID string, outcome contract.ApplyOutcome)
}

type provenanceReconcileReport struct {
	SwarmID            string
	GraphPath          string
	ObservedClaims     int
	AffectedClaims     int
	RecoveredApplied   int
	RecoveredPostimage int
	Applied            int
	Superseded         int
	Quarantined        int
	Unknown            int
	AttentionSurfaced  int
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

	mu       sync.Mutex
	started  bool
	stopped  bool
	pending  map[string]struct{}
	loop     *activity.Loop
	cancelFn context.CancelFunc
	doneCh   chan struct{}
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
	dbPath := strings.TrimSpace(cfg.DBPath)
	if dbPath == "" {
		if strings.TrimSpace(cfg.DataDir) == "" {
			return nil, fmt.Errorf("eventum provenance reconciler requires DataDir or DBPath")
		}
		dbPath = filepath.Join(cfg.DataDir, "eventum", "provenance_recheck.db")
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

	rec := &eventumProvenanceReconciler{
		namespace:        ns,
		clock:            clk,
		store:            st,
		observer:         evobserve.New(evobserve.Config{ConditionalApplySupported: true}),
		swarmMgr:         cfg.SwarmMgr,
		autoVerify:       autoVerify,
		customAutoVerify: customAutoVerify,
		sweepInterval:    sweep,
		defaultTTLS:      ttls,
		policyDigest:     policyDigest,
		onRescanHook:     cfg.OnRescan,
		pending:          make(map[string]struct{}),
		loop:             activity.New(),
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
				rec.NotifySwarm(ref.GraphID)
			}
		},
	})
	if err != nil {
		_ = st.Close()
		return nil, fmt.Errorf("init eventum vestigium applier: %w", err)
	}
	rec.applier = applier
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
	if r.store != nil {
		if err := r.store.Close(); err != nil {
			log.Printf("[dag-runner] warning: close eventum provenance store: %v", err)
		}
	}
}

func (r *eventumProvenanceReconciler) run(ctx context.Context) {
	defer close(r.doneCh)
	_ = r.loop.Run(ctx, r.sweepInterval, func(ctx context.Context, cause activity.Cause) {
		if cause == activity.Reconcile {
			r.sweepActiveSwarms(ctx)
		} else {
			r.drainPending(ctx)
		}
	})
}

func (r *eventumProvenanceReconciler) drainPending(ctx context.Context) {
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

func (r *eventumProvenanceReconciler) sweepActiveSwarms(ctx context.Context) {
	if r.swarmMgr == nil {
		return
	}
	for sid := range collectActiveSwarmIDs(r.swarmMgr) {
		if ctx.Err() != nil {
			return
		}
		r.reconcileOne(ctx, sid)
	}
}

func (r *eventumProvenanceReconciler) reconcileOne(ctx context.Context, swarmID string) {
	reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	rep, err := r.ReconcileSwarm(reqCtx, swarmID)
	if err != nil {
		if ctx.Err() == nil && !strings.Contains(err.Error(), "not found") {
			log.Printf("[dag-runner] eventum_provenance swarm=%s err=%v", swarmID, err)
		}
		return
	}
	if rep.Applied > 0 || rep.RecoveredApplied > 0 || rep.RecoveredPostimage > 0 || rep.Quarantined > 0 || rep.Unknown > 0 || rep.AttentionSurfaced > 0 {
		log.Printf("[dag-runner] eventum_provenance swarm=%s claims=%d affected=%d applied=%d recovered_applied=%d recovered_postimage=%d quarantined=%d unknown=%d attention=%d",
			swarmID, rep.ObservedClaims, rep.AffectedClaims, rep.Applied, rep.RecoveredApplied, rep.RecoveredPostimage, rep.Quarantined, rep.Unknown, rep.AttentionSurfaced)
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
	if r.swarmMgr == nil {
		return provenanceReconcileReport{SwarmID: sid}, nil
	}

	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()

	target, ok := r.swarmMgr.ProvenanceGraphTarget(sid)
	if !ok {
		return provenanceReconcileReport{SwarmID: sid}, nil
	}
	rep := provenanceReconcileReport{
		SwarmID:   sid,
		GraphPath: target.GraphPath,
	}
	if _, statErr := os.Lstat(target.GraphPath); os.IsNotExist(statErr) {
		return rep, nil
	}

	graphID := sanitizeProvenanceGraphID(sid)
	ref := contract.GraphRef{
		Namespace:    r.namespace,
		GraphID:      graphID,
		Epoch:        1,
		StorageAlias: "vestigium",
		ResolvedPath: target.GraphPath,
	}

	lock, err := r.applier.AcquireSchedulerLock(ctx, target.GraphPath)
	if err != nil {
		return rep, fmt.Errorf("acquire provenance scheduler lock (%s): %w", target.GraphPath, err)
	}
	defer func() { _ = lock.Release() }()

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
		return rep, recErr
	}

	// Step 2: Authoritative read-only observation + selective BuildReproPlan.
	snap, err := r.applier.Observe(ctx, ref, now)
	if err != nil {
		return rep, err
	}
	rep.ObservedClaims = len(snap.Claims)
	for _, cv := range snap.Claims {
		if uErr := r.store.UpsertObservation(ctx, ref.Namespace, ref.GraphID, ref.Epoch, cv, now); uErr != nil {
			return rep, fmt.Errorf("persist provenance observation (%s): %w", cv.ID, uErr)
		}
	}
	reproPlan, err := r.observer.BuildReproPlan(ctx, ref, now, vestigium.ReproPlanOptions{})
	if err != nil {
		return rep, err
	}
	rep.AffectedClaims = reproPlan.AffectedCount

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
		return rep, err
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
				return rep, gErr
			}
			prePin, ancPins, pinErr := evobserve.BuildClaimPins(g, pc.ClaimID, now)
			if pinErr != nil {
				return rep, pinErr
			}
			binding := bindings[pc.ClaimID]
			bindingDigest, bErr := contract.CanonicalDigest(binding)
			if bErr != nil {
				return rep, bErr
			}

			var (
				applyReq evapply.ApplyRequest
				skip     bool
			)
			if cand, hasCand := candidatesByClaim[pc.ClaimID]; hasCand {
				applyReq, err = r.buildCandidateApplyRequest(ref, pc, cv, prePin, ancPins, binding, bindingDigest, cand, now)
				if err != nil {
					return rep, err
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
						return rep, err
					}
				}
			} else {
				skip = true
			}
			if skip {
				continue
			}

			applyRes, applyErr := r.applier.VerifyAndApply(ctx, applyReq)
			switch applyRes.Outcome.Status {
			case contract.ApplyApplied:
				rep.Applied++
				vg = nil // reload on any subsequent ready claim in the same pass
			case contract.ApplyPostimageObserved:
				rep.RecoveredPostimage++
				vg = nil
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
				return rep, applyErr
			}
		}
	}

	if len(attention) > 0 {
		rep.AttentionSurfaced = r.swarmMgr.SurfaceProvenanceAttention(ctx, sid, attention)
	}
	return rep, nil
}

type provenanceApplyInput struct {
	repairKey     contract.Key
	evidenceSHA   string
	taskID        string
	protocolID    string
	head          string
	generation    uint64
	artifacts     []nex.TaskArtifact
	completedAt   time.Time
	handlePrefix  string
	handleSubject string
	stepID        string
	runDomain     string
	effectDomain  string
	receiptRef    string
}

func (r *eventumProvenanceReconciler) buildCandidateApplyRequest(
	ref contract.GraphRef,
	pc contract.PlannedClaim,
	cv contract.ClaimView,
	prePin contract.ClaimPinEntry,
	ancPins []contract.ClaimPinEntry,
	binding contract.MaintenanceSpec,
	bindingDigest contract.Digest,
	cand swarm.ProvenanceRecheckCandidate,
	now time.Time,
) (evapply.ApplyRequest, error) {
	repairKey := pc.RepairKey
	if cand.RecheckRepairKey != "" {
		if err := contract.ValidateKey(contract.Key(cand.RecheckRepairKey)); err == nil {
			repairKey = contract.Key(cand.RecheckRepairKey)
		}
	}
	return r.buildProvenanceApplyRequest(ref, pc, cv, prePin, ancPins, binding, bindingDigest, provenanceApplyInput{
		repairKey:     repairKey,
		evidenceSHA:   cand.ResultHash,
		taskID:        cand.TaskID,
		protocolID:    cand.ProtocolID,
		head:          cand.Head,
		generation:    cand.Generation,
		artifacts:     cand.Artifacts,
		completedAt:   cand.CompletedAt,
		handlePrefix:  "recheck:",
		handleSubject: cand.TaskName,
		stepID:        "recheck",
		runDomain:     "provenance_recheck_run",
		effectDomain:  "provenance_recheck_effect",
		receiptRef:    "nectere-recheck:" + cand.TaskName + ":" + cand.ResultHash[:16],
	}, now)
}

func (r *eventumProvenanceReconciler) buildAutoVerifyApplyRequest(
	ref contract.GraphRef,
	pc contract.PlannedClaim,
	cv contract.ClaimView,
	prePin contract.ClaimPinEntry,
	ancPins []contract.ClaimPinEntry,
	binding contract.MaintenanceSpec,
	bindingDigest contract.Digest,
	refTask swarm.ProvenanceTaskRef,
	autoRes provenanceAutoVerifyResult,
	now time.Time,
) (evapply.ApplyRequest, error) {
	receiptRef := strings.TrimSpace(autoRes.ReceiptRef)
	if receiptRef == "" {
		receiptRef = "buildbroker:" + autoRes.EvidenceSHA256[:16]
	}
	return r.buildProvenanceApplyRequest(ref, pc, cv, prePin, ancPins, binding, bindingDigest, provenanceApplyInput{
		repairKey:     pc.RepairKey,
		evidenceSHA:   autoRes.EvidenceSHA256,
		taskID:        refTask.TaskID,
		completedAt:   autoRes.CompletedAt,
		handlePrefix:  "buildbroker:",
		handleSubject: refTask.TaskName,
		stepID:        "auto-verify",
		runDomain:     "provenance_auto_run",
		effectDomain:  "provenance_auto_effect",
		receiptRef:    receiptRef,
	}, now)
}

func (r *eventumProvenanceReconciler) buildProvenanceApplyRequest(
	ref contract.GraphRef,
	pc contract.PlannedClaim,
	cv contract.ClaimView,
	prePin contract.ClaimPinEntry,
	ancPins []contract.ClaimPinEntry,
	binding contract.MaintenanceSpec,
	bindingDigest contract.Digest,
	in provenanceApplyInput,
	now time.Time,
) (evapply.ApplyRequest, error) {
	if err := contract.ValidateKey(in.repairKey); err != nil {
		return evapply.ApplyRequest{}, fmt.Errorf("invalid repair key for %s: %w", pc.ClaimID, err)
	}
	completedAt := in.completedAt.UTC()
	if completedAt.IsZero() {
		completedAt = now
	}
	proposedStmt, err := buildInPlaceRevisedStatement(cv.Statement, in.evidenceSHA, in.protocolID, in.head, in.generation, in.artifacts)
	if err != nil {
		return evapply.ApplyRequest{}, err
	}
	handle := contract.Handle(sanitizeProvenanceToken(in.handlePrefix+in.handleSubject, true, "recheck:handle"))
	runKey, err := contract.CanonicalDigest([]any{in.runDomain, ref.Namespace, ref.GraphID, pc.ClaimID, string(in.repairKey)})
	if err != nil {
		return evapply.ApplyRequest{}, err
	}
	effectKey, err := contract.CanonicalDigest([]any{in.effectDomain, string(in.repairKey), in.taskID, in.evidenceSHA})
	if err != nil {
		return evapply.ApplyRequest{}, err
	}
	exec := &nectereProvenanceExecutor{
		clock:          r.clock,
		expectedHandle: handle,
		expectedOutput: contract.Digest(in.evidenceSHA),
		expectedTaskID: in.taskID,
		expectedFP:     pc.InputFingerprint,
		policyDigest:   r.policyDigest,
		completedAt:    completedAt,
		receiptRef:     in.receiptRef,
	}
	return evapply.ApplyRequest{
		Executor:       exec,
		RecordedHandle: handle,
		Pins: contract.Pins{
			Namespace:        ref.Namespace,
			RunKey:           contract.Key(runKey),
			EffectKey:        contract.Key(effectKey),
			StepID:           in.stepID,
			Attempt:          1,
			Handle:           handle,
			TargetID:         binding.Target,
			Pipeline:         "vestigium-recheck",
			EvidenceNode:     binding.Node,
			RequiredLevel:    contract.VerifyAccepted,
			InputFingerprint: pc.InputFingerprint,
			PolicyDigest:     r.policyDigest,
		},
		Observation: contract.Observation{
			Handle:       handle,
			EffectKey:    contract.Key(effectKey),
			Status:       contract.EffectCompleted,
			ObservedAt:   now,
			CompletedAt:  &completedAt,
			NodeID:       binding.Node,
			TaskID:       in.taskID,
			ProtocolID:   in.protocolID,
			ResultHash:   contract.Digest(in.evidenceSHA),
			OutputDigest: contract.Digest(in.evidenceSHA),
		},
		RepairKey:                  in.repairKey,
		Attempt:                    1,
		Graph:                      ref,
		ClaimID:                    pc.ClaimID,
		ExpectedPreimage:           prePin,
		ExpectedAncestors:          ancPins,
		ExpectedFingerprint:        pc.InputFingerprint,
		TargetWasExpiredAtDispatch: cv.Expired,
		Binding:                    binding,
		BindingDigest:              bindingDigest,
		PolicyDigest:               r.policyDigest,
		ProposedStatement:          proposedStmt,
		ProposedAuthor:             nonEmptyStr(cv.Author, "nectere/nexum"),
		WriteTime:                  now,
	}, nil
}

// buildInPlaceRevisedStatement updates a recorded provenance.HandoffEvidence
// JSON statement in place while preserving original TaskID, bounded TaskName,
// and uncompacted ArtifactPins within Vestigium's 4096-byte limit. Non-JSON
// statements are preserved verbatim (returning nil).
func buildInPlaceRevisedStatement(
	existingStatement, newEvidenceSHA, newProtocolID, newHead string,
	newGeneration uint64,
	newArtifacts []nex.TaskArtifact,
) (*string, error) {
	prev, err := provenance.ParseHandoffEvidence(existingStatement)
	if err != nil || prev.TaskID == "" {
		return nil, nil
	}
	prev.ResultHash = newEvidenceSHA
	if newProtocolID != "" {
		prev.ProtocolID = newProtocolID
	}
	if newHead != "" {
		prev.Head = newHead
	}
	if newGeneration > prev.Generation {
		prev.Generation = newGeneration
	} else {
		prev.Generation++
	}
	if len(newArtifacts) > 0 {
		pins := make([]string, 0, len(newArtifacts))
		for _, a := range newArtifacts {
			pins = append(pins, nex.Hash(a))
		}
		prev.ArtifactPins = pins
	}
	raw, err := json.Marshal(prev)
	if err != nil {
		return nil, fmt.Errorf("encode revised handoff evidence: %w", err)
	}
	if len(raw) > provenance.MaxStatementBytes {
		return nil, fmt.Errorf("revised handoff evidence (%d bytes) exceeds Vestigium %d-byte limit", len(raw), provenance.MaxStatementBytes)
	}
	s := string(raw)
	return &s, nil
}

// nectereProvenanceExecutor implements Eventum's contract.Executor.Verify gate
// for verified Nectere BuildBroker receipts and settled Nexum recheck tasks.
type nectereProvenanceExecutor struct {
	clock          contract.Clock
	expectedHandle contract.Handle
	expectedOutput contract.Digest
	expectedTaskID string
	expectedFP     contract.Digest
	policyDigest   contract.Digest
	completedAt    time.Time
	receiptRef     string
}

func (e *nectereProvenanceExecutor) Capabilities(_ context.Context) (contract.ExecutorCapabilities, error) {
	return contract.ExecutorCapabilities{
		Adapter:      "nectere-provenance-recheck",
		Version:      defaultProvenancePolicyVersion,
		VerifyLevels: []contract.VerifyLevel{contract.VerifyAccepted},
	}, nil
}

func (e *nectereProvenanceExecutor) Start(_ context.Context, _ contract.Command) (contract.Handle, error) {
	return "", contract.NewError(contract.ErrKindUnsupported, contract.ReasonCapabilityMissing, "verify-only provenance executor does not start jobs")
}

func (e *nectereProvenanceExecutor) Lookup(_ context.Context, _ contract.Key) (contract.Observation, error) {
	return contract.Observation{}, contract.NewError(contract.ErrKindUnsupported, contract.ReasonCapabilityMissing, "verify-only provenance executor does not support lookup")
}

func (e *nectereProvenanceExecutor) Inspect(_ context.Context, _ contract.Handle) (contract.Observation, error) {
	return contract.Observation{}, contract.NewError(contract.ErrKindUnsupported, contract.ReasonCapabilityMissing, "verify-only provenance executor does not support inspect")
}

func (e *nectereProvenanceExecutor) Cancel(_ context.Context, _ contract.Handle) (contract.Observation, error) {
	return contract.Observation{}, contract.NewError(contract.ErrKindUnsupported, contract.ReasonCapabilityMissing, "verify-only provenance executor does not support cancel")
}

func (e *nectereProvenanceExecutor) Verify(_ context.Context, expected contract.Pins, obs contract.Observation) (contract.Evidence, error) {
	if obs.Status != contract.EffectCompleted {
		return contract.Evidence{}, contract.NewError(contract.ErrKindPermanent, contract.ReasonProofInvalid,
			fmt.Sprintf("provenance verify requires completed observation, got %q", obs.Status))
	}
	if obs.Handle != e.expectedHandle || expected.Handle != e.expectedHandle {
		return contract.Evidence{}, contract.NewError(contract.ErrKindPermanent, contract.ReasonReceiptMismatch, "observation handle mismatch")
	}
	if obs.OutputDigest != e.expectedOutput {
		return contract.Evidence{}, contract.NewError(contract.ErrKindPermanent, contract.ReasonReceiptMismatch, "observation output digest mismatch")
	}
	if e.expectedTaskID != "" && obs.TaskID != e.expectedTaskID {
		return contract.Evidence{}, contract.NewError(contract.ErrKindPermanent, contract.ReasonReceiptMismatch, "observation task_id mismatch")
	}
	if expected.PolicyDigest != e.policyDigest {
		return contract.Evidence{}, contract.NewError(contract.ErrKindPermanent, contract.ReasonReceiptMismatch, "policy digest mismatch")
	}
	if e.expectedFP != "" && expected.InputFingerprint != e.expectedFP {
		return contract.Evidence{}, contract.NewError(contract.ErrKindPermanent, contract.ReasonReceiptMismatch, "input fingerprint mismatch")
	}
	now := time.Now().UTC()
	if e.clock != nil {
		now = e.clock.Now().UTC()
	}
	return contract.Evidence{
		Verified:         true,
		Level:            contract.VerifyAccepted,
		ReceiptRef:       e.receiptRef,
		Handle:           e.expectedHandle,
		EffectKey:        expected.EffectKey,
		RunKey:           expected.RunKey,
		NodeID:           expected.EvidenceNode,
		TaskID:           obs.TaskID,
		ResultHash:       obs.ResultHash,
		OutputDigest:     e.expectedOutput,
		CompletedAt:      e.completedAt.UTC(),
		VerifiedAt:       now,
		PolicyVersion:    defaultProvenancePolicyVersion,
		PolicyDigest:     expected.PolicyDigest,
		InputFingerprint: expected.InputFingerprint,
	}, nil
}

func buildBrokerProvenanceVerifier(broker *buildbroker.Broker) provenanceAutoVerifyFunc {
	return func(ctx context.Context, swarmID string, ref swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
		if broker == nil || strings.TrimSpace(ref.WorkspaceRoot) == "" || len(ref.VerifyPackages) == 0 {
			return provenanceAutoVerifyResult{}, nil
		}
		argv := append([]string{"go", "test", "-count=1", "-short"}, ref.VerifyPackages...)
		res, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: ref.WorkspaceRoot,
			Argv:         argv,
			Scope:        "provenance-recheck:" + swarmID + ":" + ref.TaskName,
			Principal:    defaultEventumReviewPrincipal,
		})
		if err != nil {
			return provenanceAutoVerifyResult{}, err
		}
		if res.Receipt.ExitCode != 0 {
			return provenanceAutoVerifyResult{
				Verified: false,
				Summary:  fmt.Sprintf("buildbroker exit_code=%d", res.Receipt.ExitCode),
			}, nil
		}
		if err := buildbroker.VerifyExecutionReceipt(res.Receipt, broker.PublicKey()); err != nil {
			return provenanceAutoVerifyResult{}, err
		}
		receiptDigest := nex.Hash(res.Receipt)
		completedAt := res.Receipt.TimestampUTC.UTC()
		if completedAt.IsZero() {
			completedAt = time.Now().UTC()
		}
		return provenanceAutoVerifyResult{
			Verified:           true,
			EvidenceSHA256:     receiptDigest,
			VerificationMethod: "provenance",
			CompletedAt:        completedAt,
			ReceiptRef:         "buildbroker:" + receiptDigest[:16],
			Summary:            fmt.Sprintf("buildbroker passed %d package(s)", len(ref.VerifyPackages)),
		}, nil
	}
}

func indexLatestRecheckCandidates(cands []swarm.ProvenanceRecheckCandidate) map[string]swarm.ProvenanceRecheckCandidate {
	out := make(map[string]swarm.ProvenanceRecheckCandidate, len(cands))
	sorted := slices.Clone(cands)
	slices.SortFunc(sorted, func(a, b swarm.ProvenanceRecheckCandidate) int {
		if a.RecheckTargetClaimID != b.RecheckTargetClaimID {
			return strings.Compare(a.RecheckTargetClaimID, b.RecheckTargetClaimID)
		}
		if !a.CompletedAt.Equal(b.CompletedAt) {
			if a.CompletedAt.Before(b.CompletedAt) {
				return -1
			}
			return 1
		}
		if a.Generation != b.Generation {
			if a.Generation < b.Generation {
				return -1
			}
			return 1
		}
		return strings.Compare(a.TaskName, b.TaskName)
	})
	for _, c := range sorted {
		out[c.RecheckTargetClaimID] = c
	}
	return out
}

func provenancePolicyDigest(namespace string, ttls int64) (contract.Digest, error) {
	return contract.CanonicalDigest(map[string]any{
		"policy_version": defaultProvenancePolicyVersion,
		"namespace":      namespace,
		"default_ttls":   ttls,
	})
}

func sanitizeProvenanceGraphID(swarmID string) string {
	return sanitizeProvenanceToken(swarmID, false, "swarm-graph")
}

func sanitizeProvenanceToken(raw string, allowColon bool, fallback string) string {
	var b strings.Builder
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' || (allowColon && r == ':') {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
		if b.Len() >= 120 {
			break
		}
	}
	s := strings.Trim(b.String(), "-:")
	if s == "" {
		return fallback
	}
	return s
}

func provenanceTaskNameForClaim(target swarm.SwarmProvenanceTarget, claimID string) string {
	if ref, ok := target.AcceptedTasksByClaimID[claimID]; ok && ref.TaskName != "" {
		return ref.TaskName
	}
	return ""
}

func staleReasonCodeForClaim(cv contract.ClaimView) string {
	if cv.Revoked {
		return string(contract.ReasonClaimRevoked)
	}
	if cv.Expired {
		return string(contract.ReasonClaimExpired)
	}
	if len(cv.StaleReasons) > 0 && cv.StaleReasons[0].Kind != "" {
		return "claim_" + cv.StaleReasons[0].Kind
	}
	return "claim_stale"
}

func nonEmptyStr(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return a
	}
	return b
}

func isHex64Str(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}
