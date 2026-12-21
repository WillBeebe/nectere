package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

const (
	defaultEventumReviewPrincipal = "eventum-reconciler"
	defaultEventumSweepInterval   = 15 * time.Second
)

type eventumReviewConfig struct {
	DataDir         string
	DBPath          string
	BaseURL         string
	BearerToken     string
	CallerPrincipal string
	HTTPClient      *http.Client
	Port            evnectere.ReviewPort // optional override for in-process testing
	Clock           contract.Clock
	SweepInterval   time.Duration
	SwarmMgr        *swarm.Manager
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

	mu       sync.Mutex
	started  bool
	stopped  bool
	pending  map[string]struct{}
	wakeCh   chan struct{}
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
	dbPath := strings.TrimSpace(cfg.DBPath)
	if dbPath == "" {
		if strings.TrimSpace(cfg.DataDir) == "" {
			return nil, fmt.Errorf("eventum reviewwatch requires DataDir or DBPath")
		}
		dbPath = filepath.Join(cfg.DataDir, "eventum", "reviewwatch.db")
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
	reconciler, err := reviewwatch.NewReconciler(reviewwatch.Config{
		Clock: clk,
		Store: store,
		Port:  port,
	})
	if err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("init eventum reviewwatch reconciler: %w", err)
	}

	return &eventumReviewReconciler{
		port:          port,
		clock:         clk,
		recovered:     make(map[string]bool),
		store:         store,
		reconciler:    reconciler,
		swarmMgr:      cfg.SwarmMgr,
		principal:     principal,
		sweepInterval: sweep,
		pending:       make(map[string]struct{}),
		wakeCh:        make(chan struct{}, 1),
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

	select {
	case r.wakeCh <- struct{}{}:
	default:
	}
}

// ReconcileSwarm runs one synchronous reconciliation pass for swarmID against
// Nectere's authenticated Watch & Repair Port and returns the Eventum report.
func (r *eventumReviewReconciler) ReconcileSwarm(ctx context.Context, swarmID string) (reviewwatch.ReconcileReport, error) {
	if r == nil || r.reconciler == nil {
		return reviewwatch.ReconcileReport{}, fmt.Errorf("eventum review reconciler unavailable")
	}
	scope := evnectere.ReviewScope{
		SwarmID:         strings.TrimSpace(swarmID),
		CallerPrincipal: r.principal,
	}
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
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
	if r.store != nil {
		if err := r.store.Close(); err != nil {
			log.Printf("[dag-runner] warning: close eventum reviewwatch store: %v", err)
		}
	}
}

func (r *eventumReviewReconciler) run(ctx context.Context) {
	defer close(r.doneCh)
	ticker := time.NewTicker(r.sweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-r.wakeCh:
			r.drainPending(ctx)
		case <-ticker.C:
			r.sweepActiveSwarms(ctx)
		}
	}
}

func (r *eventumReviewReconciler) drainPending(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		r.mu.Lock()
		if len(r.pending) == 0 {
			r.mu.Unlock()
			return
		}
		batch := make([]string, 0, len(r.pending))
		for sid := range r.pending {
			batch = append(batch, sid)
			delete(r.pending, sid)
		}
		r.mu.Unlock()

		for _, sid := range batch {
			if ctx.Err() != nil {
				return
			}
			r.reconcileOne(ctx, sid)
		}
	}
}

func (r *eventumReviewReconciler) sweepActiveSwarms(ctx context.Context) {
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

func (r *eventumReviewReconciler) reconcileOne(ctx context.Context, swarmID string) {
	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rep, err := r.ReconcileSwarm(reqCtx, swarmID)
	if err != nil {
		if ctx.Err() == nil && !strings.Contains(err.Error(), "not found") {
			log.Printf("[dag-runner] eventum_reviewwatch swarm=%s err=%v", swarmID, err)
		}
		return
	}
	if rep.RepairsApplied > 0 || len(rep.AttentionRows) > 0 {
		log.Printf("[dag-runner] eventum_reviewwatch swarm=%s events=%d snapshot=%v repairs_applied=%d attention=%d",
			swarmID, rep.EventsConsumed, rep.SnapshotUsed, rep.RepairsApplied, len(rep.AttentionRows))
	}
}

func eventumReconcilerDisabled() bool {
	v := strings.TrimSpace(os.Getenv("NECTERE_DISABLE_EVENTUM_RECONCILER"))
	return v == "1" || strings.EqualFold(v, "true")
}
