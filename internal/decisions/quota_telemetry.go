package decisions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const quotaTelemetrySchema = `
CREATE TABLE IF NOT EXISTS jev_routing_events (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	member_name TEXT NOT NULL DEFAULT '',
	role TEXT NOT NULL DEFAULT '',
	cost_tier TEXT NOT NULL DEFAULT '',
	requested_model TEXT NOT NULL DEFAULT '',
	chosen_model TEXT NOT NULL DEFAULT '',
	bucket_id TEXT NOT NULL DEFAULT '',
	bucket_pct REAL NOT NULL DEFAULT -1,
	hours_to_reset REAL NOT NULL DEFAULT 0,
	target_pace_pct REAL NOT NULL DEFAULT 0,
	wtu_weight REAL NOT NULL DEFAULT 0,
	wtu_avoided_est REAL NOT NULL DEFAULT 0,
	reason TEXT NOT NULL DEFAULT '',
	experiment_id TEXT NOT NULL DEFAULT '',
	arm TEXT NOT NULL DEFAULT '',
	created_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_routing_events_swarm ON jev_routing_events(swarm_id, created_at_ns DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_jev_routing_events_ts ON jev_routing_events(created_at_ns);
CREATE INDEX IF NOT EXISTS idx_jev_routing_events_bucket_reason_ts ON jev_routing_events(bucket_id, reason, created_at_ns);

CREATE TABLE IF NOT EXISTS jev_quota_overshoots (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	bucket_id TEXT NOT NULL DEFAULT '',
	family TEXT NOT NULL DEFAULT '',
	bucket_pct REAL NOT NULL DEFAULT 0,
	freeze_floor_pct REAL NOT NULL DEFAULT 0,
	origin TEXT NOT NULL DEFAULT '',
	stale_poll_age_sec REAL NOT NULL DEFAULT 0,
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	member_name TEXT NOT NULL DEFAULT '',
	model_id TEXT NOT NULL DEFAULT '',
	wtu_est REAL NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_quota_overshoots_bucket_ts ON jev_quota_overshoots(bucket_id, created_at_ns);

CREATE TABLE IF NOT EXISTS jev_quota_cycle_summaries (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	bucket_id TEXT NOT NULL DEFAULT '',
	family TEXT NOT NULL DEFAULT '',
	scope_key TEXT NOT NULL DEFAULT '',
	cycle_start_ns INTEGER NOT NULL DEFAULT 0,
	cycle_end_ns INTEGER NOT NULL DEFAULT 0,
	prev_reset_at_ns INTEGER NOT NULL DEFAULT 0,
	observed_rollover_ns INTEGER NOT NULL DEFAULT 0,
	evidence_source TEXT NOT NULL DEFAULT '',
	confidence TEXT NOT NULL DEFAULT '',
	unit TEXT NOT NULL DEFAULT '',
	capacity REAL NOT NULL DEFAULT 0,
	coverage_pct REAL NOT NULL DEFAULT 0,
	sample_age_sec REAL NOT NULL DEFAULT 0,
	epoch_key TEXT NOT NULL DEFAULT '',
	skipped_epochs INTEGER NOT NULL DEFAULT 0,
	expired_unused_pct REAL NOT NULL DEFAULT 0,
	reset_to_pct REAL NOT NULL DEFAULT 0,
	minutes_at_or_below_soft REAL NOT NULL DEFAULT 0,
	minutes_frozen REAL NOT NULL DEFAULT 0,
	peak_5m_burn_pct REAL NOT NULL DEFAULT 0,
	peak_1h_burn_pct REAL NOT NULL DEFAULT 0,
	time_to_first_floor_hr REAL NOT NULL DEFAULT 0,
	pace_area_error REAL NOT NULL DEFAULT 0,
	sample_count INTEGER NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_quota_cycles_bucket_end ON jev_quota_cycle_summaries(bucket_id, cycle_end_ns);

CREATE TABLE IF NOT EXISTS jev_quota_burn_ticks (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	bucket_id TEXT NOT NULL DEFAULT '',
	ts_ns INTEGER NOT NULL,
	remaining_pct REAL NOT NULL DEFAULT 0,
	total_delta_pct REAL NOT NULL DEFAULT 0,
	total_delta_wtu_est REAL NOT NULL DEFAULT 0,
	nectere_worker_wtu_delta REAL NOT NULL DEFAULT 0,
	nectere_verifier_wtu_delta REAL NOT NULL DEFAULT 0,
	nectere_coordinator_wtu_delta REAL NOT NULL DEFAULT 0,
	unattributed_external_delta REAL NOT NULL DEFAULT 0,
	unit TEXT NOT NULL DEFAULT '',
	known_local_delta REAL NOT NULL DEFAULT 0,
	signed_residual REAL NOT NULL DEFAULT 0,
	pending_members INTEGER NOT NULL DEFAULT 0,
	executing_members INTEGER NOT NULL DEFAULT 0,
	invalidity_reason TEXT NOT NULL DEFAULT '',
	coverage_pct REAL NOT NULL DEFAULT 0,
	active_workers INTEGER NOT NULL DEFAULT 0,
	active_verifiers INTEGER NOT NULL DEFAULT 0,
	active_coordinators INTEGER NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_quota_burn_bucket_ts ON jev_quota_burn_ticks(bucket_id, ts_ns);

CREATE TABLE IF NOT EXISTS jev_fari_candidates (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	member_name TEXT NOT NULL DEFAULT '',
	file_path TEXT NOT NULL DEFAULT '',
	func_name TEXT NOT NULL DEFAULT '',
	line INTEGER NOT NULL DEFAULT 0,
	branch_count INTEGER NOT NULL DEFAULT 0,
	param_count INTEGER NOT NULL DEFAULT 0,
	score INTEGER NOT NULL DEFAULT 0,
	reasons_json TEXT NOT NULL DEFAULT '[]',
	experiment_id TEXT NOT NULL DEFAULT '',
	arm TEXT NOT NULL DEFAULT '',
	created_at_ns INTEGER NOT NULL,
	UNIQUE(swarm_id, task_name, file_path, func_name)
);
CREATE INDEX IF NOT EXISTS idx_jev_fari_candidates_score_ts ON jev_fari_candidates(score DESC, created_at_ns DESC);
`

const quotaTelemetryPostMigrationIndexes = `
CREATE INDEX IF NOT EXISTS idx_jev_quota_cycles_epoch ON jev_quota_cycle_summaries(epoch_key);
CREATE INDEX IF NOT EXISTS idx_jev_quota_cycles_scope_bucket ON jev_quota_cycle_summaries(scope_key, bucket_id, cycle_end_ns);
CREATE INDEX IF NOT EXISTS idx_jev_quota_cycles_scope_bucket_epoch ON jev_quota_cycle_summaries(scope_key, bucket_id, epoch_key);
`

var quotaCycleSummaryMigratedCols = []struct{ name, def string }{
	{"scope_key", "TEXT NOT NULL DEFAULT ''"},
	{"prev_reset_at_ns", "INTEGER NOT NULL DEFAULT 0"},
	{"observed_rollover_ns", "INTEGER NOT NULL DEFAULT 0"},
	{"evidence_source", "TEXT NOT NULL DEFAULT ''"},
	{"confidence", "TEXT NOT NULL DEFAULT ''"},
	{"unit", "TEXT NOT NULL DEFAULT ''"},
	{"capacity", "REAL NOT NULL DEFAULT 0"},
	{"coverage_pct", "REAL NOT NULL DEFAULT 0"},
	{"sample_age_sec", "REAL NOT NULL DEFAULT 0"},
	{"epoch_key", "TEXT NOT NULL DEFAULT ''"},
	{"skipped_epochs", "INTEGER NOT NULL DEFAULT 0"},
}

var quotaBurnTickMigratedCols = []struct{ name, def string }{
	{"unit", "TEXT NOT NULL DEFAULT ''"},
	{"known_local_delta", "REAL NOT NULL DEFAULT 0"},
	{"signed_residual", "REAL NOT NULL DEFAULT 0"},
	{"pending_members", "INTEGER NOT NULL DEFAULT 0"},
	{"executing_members", "INTEGER NOT NULL DEFAULT 0"},
	{"invalidity_reason", "TEXT NOT NULL DEFAULT ''"},
	{"coverage_pct", "REAL NOT NULL DEFAULT 0"},
}

var (
	quotaTelemetrySchemaReady sync.Map // map[string]struct{} keyed by fmt.Sprintf("%p|%s", writeDB, dbPath)
	quotaTelemetryWriteErrors sync.Map // map[string]*atomic.Uint64 keyed by storeCounterKey(s)
)

// RoutingEvent records a single model routing, pacing, verifier tiering, or
// pre-check decision in jev_routing_events.
// Pointer-containing fields precede scalar fields for GC efficiency.
type RoutingEvent struct {
	SwarmID        string  `json:"swarm_id,omitempty"`
	TaskName       string  `json:"task_name,omitempty"`
	MemberName     string  `json:"member_name,omitempty"`
	Role           string  `json:"role,omitempty"`
	CostTier       string  `json:"cost_tier,omitempty"`
	RequestedModel string  `json:"requested_model,omitempty"`
	ChosenModel    string  `json:"chosen_model,omitempty"`
	BucketID       string  `json:"bucket_id,omitempty"`
	Reason         string  `json:"reason,omitempty"`
	ExperimentID   string  `json:"experiment_id,omitempty"`
	Arm            string  `json:"arm,omitempty"`
	BucketPct      float64 `json:"bucket_pct"`
	HoursToReset   float64 `json:"hours_to_reset,omitempty"`
	TargetPacePct  float64 `json:"target_pace_pct,omitempty"`
	WTUWeight      float64 `json:"wtu_weight,omitempty"`
	WTUAvoidedEst  float64 `json:"wtu_avoided_est,omitempty"`
	ID             int64   `json:"id"`
	CreatedAtNs    int64   `json:"created_at_ns"`
}

// RoutingEventFilter scopes ListRoutingEvents and SummarizeRoutingEvents queries.
type RoutingEventFilter struct {
	BucketID     string `json:"bucket_id,omitempty"`
	Reason       string `json:"reason,omitempty"`
	ExperimentID string `json:"experiment_id,omitempty"`
	SwarmID      string `json:"swarm_id,omitempty"`
	SinceNs      int64  `json:"since_ns,omitempty"`
	Limit        int    `json:"limit,omitempty"`
}

// RoutingEventSummary aggregates counts and WTU savings across routing events.
// Pointer-containing fields precede scalar fields for GC efficiency.
type RoutingEventSummary struct {
	ByReason            map[string]int `json:"by_reason"`
	ByBucket            map[string]int `json:"by_bucket"`
	ByModel             map[string]int `json:"by_model"`
	TotalWTUAvoidedEst  float64        `json:"total_wtu_avoided_est"`
	Total               int            `json:"total"`
	FlashPrecheckCaught int            `json:"flash_precheck_caught"`
}

// QuotaOvershoot records a dispatch or execution event on a quota bucket at or
// below its freeze floor in jev_quota_overshoots.
// Pointer-containing fields precede scalar fields for GC efficiency.
type QuotaOvershoot struct {
	BucketID        string  `json:"bucket_id"`
	Family          string  `json:"family,omitempty"`
	Origin          string  `json:"origin,omitempty"`
	SwarmID         string  `json:"swarm_id,omitempty"`
	TaskName        string  `json:"task_name,omitempty"`
	MemberName      string  `json:"member_name,omitempty"`
	ModelID         string  `json:"model_id,omitempty"`
	BucketPct       float64 `json:"bucket_pct"`
	FreezeFloorPct  float64 `json:"freeze_floor_pct"`
	StalePollAgeSec float64 `json:"stale_poll_age_sec,omitempty"`
	WTUEst          float64 `json:"wtu_est,omitempty"`
	ID              int64   `json:"id"`
	CreatedAtNs     int64   `json:"created_at_ns"`
}

// QuotaOvershootFilter scopes ListQuotaOvershoots and SummarizeQuotaOvershoots.
type QuotaOvershootFilter struct {
	BucketID string `json:"bucket_id,omitempty"`
	Origin   string `json:"origin,omitempty"`
	Family   string `json:"family,omitempty"`
	SwarmID  string `json:"swarm_id,omitempty"`
	SinceNs  int64  `json:"since_ns,omitempty"`
	Limit    int    `json:"limit,omitempty"`
}

// QuotaOvershootSummary aggregates overshoot counts and estimated WTU impact.
// Pointer-containing fields precede scalar fields for GC efficiency.
type QuotaOvershootSummary struct {
	ByOrigin    map[string]int `json:"by_origin"`
	ByBucket    map[string]int `json:"by_bucket"`
	TotalWTUEst float64        `json:"total_wtu_est"`
	Total       int            `json:"total"`
}

// QuotaCycleSummary records end-of-cycle quota utilization, burn peaks, floor
// timing, and pacing error emitted upon quota reset in jev_quota_cycle_summaries.
// Pointer-containing fields precede scalar fields for GC efficiency.
type QuotaCycleSummary struct {
	BucketID             string  `json:"bucket_id"`
	Family               string  `json:"family,omitempty"`
	ScopeKey             string  `json:"scope_key,omitempty"`
	EvidenceSource       string  `json:"evidence_source,omitempty"`
	Confidence           string  `json:"confidence,omitempty"`
	Unit                 string  `json:"unit,omitempty"`
	EpochKey             string  `json:"epoch_key,omitempty"`
	ExpiredUnusedPct     float64 `json:"expired_unused_pct"`
	ResetToPct           float64 `json:"reset_to_pct"`
	MinutesAtOrBelowSoft float64 `json:"minutes_at_or_below_soft"`
	MinutesFrozen        float64 `json:"minutes_frozen"`
	Peak5mBurnPct        float64 `json:"peak_5m_burn_pct"`
	Peak1hBurnPct        float64 `json:"peak_1h_burn_pct"`
	TimeToFirstFloorHr   float64 `json:"time_to_first_floor_hr"`
	PaceAreaError        float64 `json:"pace_area_error"`
	Capacity             float64 `json:"capacity,omitempty"`
	CoveragePct          float64 `json:"coverage_pct,omitempty"`
	SampleAgeSec         float64 `json:"sample_age_sec,omitempty"`
	ID                   int64   `json:"id"`
	CycleStartNs         int64   `json:"cycle_start_ns"`
	CycleEndNs           int64   `json:"cycle_end_ns"`
	PrevResetAtNs        int64   `json:"prev_reset_at_ns,omitempty"`
	ObservedRolloverNs   int64   `json:"observed_rollover_ns,omitempty"`
	CreatedAtNs          int64   `json:"created_at_ns"`
	SampleCount          int     `json:"sample_count"`
	SkippedEpochs        int     `json:"skipped_epochs,omitempty"`
}

// QuotaCycleFilter scopes ListQuotaCycleSummaries queries.
type QuotaCycleFilter struct {
	BucketID       string `json:"bucket_id,omitempty"`
	Family         string `json:"family,omitempty"`
	ScopeKey       string `json:"scope_key,omitempty"`
	EvidenceSource string `json:"evidence_source,omitempty"`
	Confidence     string `json:"confidence,omitempty"`
	SinceNs        int64  `json:"since_ns,omitempty"`
	Limit          int    `json:"limit,omitempty"`
}

// QuotaBurnTick records a periodic quota-burn attribution sample breaking total
// WTU delta down by worker, verifier, coordinator, and external demand.
// Pointer-containing fields precede scalar fields for GC efficiency.
type QuotaBurnTick struct {
	BucketID                   string  `json:"bucket_id"`
	Unit                       string  `json:"unit,omitempty"`
	InvalidityReason           string  `json:"invalidity_reason,omitempty"`
	RemainingPct               float64 `json:"remaining_pct"`
	TotalDeltaPct              float64 `json:"total_delta_pct"`
	TotalDeltaWTUEst           float64 `json:"total_delta_wtu_est"`
	NectereWorkerWTUDelta      float64 `json:"nectere_worker_wtu_delta"`
	NectereVerifierWTUDelta    float64 `json:"nectere_verifier_wtu_delta"`
	NectereCoordinatorWTUDelta float64 `json:"nectere_coordinator_wtu_delta"`
	UnattributedExternalDelta  float64 `json:"unattributed_external_delta"`
	KnownLocalDelta            float64 `json:"known_local_delta,omitempty"`
	SignedResidual             float64 `json:"signed_residual,omitempty"`
	CoveragePct                float64 `json:"coverage_pct,omitempty"`
	ID                         int64   `json:"id"`
	TsNs                       int64   `json:"ts_ns"`
	CreatedAtNs                int64   `json:"created_at_ns"`
	ActiveWorkers              int     `json:"active_workers"`
	ActiveVerifiers            int     `json:"active_verifiers"`
	ActiveCoordinators         int     `json:"active_coordinators"`
	PendingMembers             int     `json:"pending_members,omitempty"`
	ExecutingMembers           int     `json:"executing_members,omitempty"`
}

// QuotaBurnFilter scopes ListQuotaBurnTicks queries.
type QuotaBurnFilter struct {
	BucketID string `json:"bucket_id,omitempty"`
	SinceNs  int64  `json:"since_ns,omitempty"`
	Limit    int    `json:"limit,omitempty"`
}

// FariCandidate records a pure Go decision function scored for migration into
// a Fari 2 policy program in jev_fari_candidates.
// Pointer-containing fields precede scalar fields for GC efficiency.
type FariCandidate struct {
	Reasons      []string `json:"reasons,omitempty"`
	SwarmID      string   `json:"swarm_id,omitempty"`
	TaskName     string   `json:"task_name,omitempty"`
	MemberName   string   `json:"member_name,omitempty"`
	FilePath     string   `json:"file_path"`
	FuncName     string   `json:"func_name"`
	ExperimentID string   `json:"experiment_id,omitempty"`
	Arm          string   `json:"arm,omitempty"`
	ID           int64    `json:"id"`
	CreatedAtNs  int64    `json:"created_at_ns"`
	Line         int      `json:"line"`
	BranchCount  int      `json:"branch_count"`
	ParamCount   int      `json:"param_count"`
	Score        int      `json:"score"`
}

// FariCandidateFilter scopes ListFariCandidates queries.
type FariCandidateFilter struct {
	SwarmID      string `json:"swarm_id,omitempty"`
	TaskName     string `json:"task_name,omitempty"`
	FilePath     string `json:"file_path,omitempty"`
	ExperimentID string `json:"experiment_id,omitempty"`
	SinceNs      int64  `json:"since_ns,omitempty"`
	MinScore     int    `json:"min_score,omitempty"`
	Limit        int    `json:"limit,omitempty"`
}

func sanitizeFiniteFloat(v, fallback float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return fallback
	}
	return v
}

func sanitizeNonNegFloat(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0
	}
	return v
}

func storeCounterKey(s *Store) string {
	return fmt.Sprintf("%p|%p|%s", s, s.writeDB, s.dbPath)
}

func (s *Store) quotaWriteErrCounter() *atomic.Uint64 {
	if s == nil {
		return nil
	}
	key := storeCounterKey(s)
	if v, ok := quotaTelemetryWriteErrors.Load(key); ok {
		return v.(*atomic.Uint64)
	}
	ctr := &atomic.Uint64{}
	actual, _ := quotaTelemetryWriteErrors.LoadOrStore(key, ctr)
	return actual.(*atomic.Uint64)
}

func (s *Store) recordQuotaTelemetryWriteErr() {
	if ctr := s.quotaWriteErrCounter(); ctr != nil {
		ctr.Add(1)
	}
}

func (s *Store) ensureQuotaTelemetryColumns(ctx context.Context) error {
	if err := s.ensureExperimentColumns(ctx, "jev_quota_cycle_summaries", quotaCycleSummaryMigratedCols); err != nil {
		return err
	}
	if err := s.ensureExperimentColumns(ctx, "jev_quota_burn_ticks", quotaBurnTickMigratedCols); err != nil {
		return err
	}
	return retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, quotaTelemetryPostMigrationIndexes)
		return execErr
	})
}

func (s *Store) ensureQuotaTelemetrySchema(ctx context.Context) error {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key := fmt.Sprintf("%p|%s", s.writeDB, s.dbPath)
	if _, ok := quotaTelemetrySchemaReady.Load(key); ok {
		return nil
	}
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, quotaTelemetrySchema)
		return execErr
	}); err != nil {
		return fmt.Errorf("decisions: init quota telemetry schema: %w", err)
	}
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, quotaTelemetryV2Schema)
		return execErr
	}); err != nil {
		return fmt.Errorf("decisions: init quota telemetry v2 schema: %w", err)
	}
	if err := s.ensureQuotaTelemetryColumns(ctx); err != nil {
		return err
	}
	quotaTelemetrySchemaReady.Store(key, struct{}{})
	return nil
}

func (s *Store) prepareQuotaTelemetryOp(ctx context.Context, needRead bool) (context.Context, error) {
	if s == nil || s.closed.Load() || s.writeDB == nil || (needRead && s.readDB == nil) {
		if !needRead && s != nil {
			s.recordQuotaTelemetryWriteErr()
		}
		return ctx, errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.ensureQuotaTelemetrySchema(ctx); err != nil {
		if !needRead {
			s.recordQuotaTelemetryWriteErr()
		}
		return ctx, err
	}
	return ctx, nil
}

// RecordRoutingEvent appends a routing event row to jev_routing_events.
func (s *Store) RecordRoutingEvent(ctx context.Context, ev RoutingEvent) error {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, false)
	if err != nil {
		return err
	}
	ev.SwarmID = strings.TrimSpace(ev.SwarmID)
	ev.TaskName = strings.TrimSpace(ev.TaskName)
	ev.MemberName = strings.TrimSpace(ev.MemberName)
	ev.Role = strings.TrimSpace(ev.Role)
	ev.CostTier = strings.TrimSpace(ev.CostTier)
	ev.RequestedModel = strings.TrimSpace(ev.RequestedModel)
	ev.ChosenModel = strings.TrimSpace(ev.ChosenModel)
	ev.BucketID = strings.TrimSpace(ev.BucketID)
	ev.Reason = strings.TrimSpace(ev.Reason)
	ev.ExperimentID = strings.TrimSpace(ev.ExperimentID)
	ev.Arm = strings.ToLower(strings.TrimSpace(ev.Arm))
	ev.BucketPct = sanitizeFiniteFloat(ev.BucketPct, -1)
	ev.HoursToReset = sanitizeNonNegFloat(ev.HoursToReset)
	ev.TargetPacePct = sanitizeNonNegFloat(ev.TargetPacePct)
	ev.WTUWeight = sanitizeNonNegFloat(ev.WTUWeight)
	ev.WTUAvoidedEst = sanitizeNonNegFloat(ev.WTUAvoidedEst)
	if ev.CreatedAtNs <= 0 {
		ev.CreatedAtNs = time.Now().UTC().UnixNano()
	}

	const q = `INSERT INTO jev_routing_events (
		swarm_id, task_name, member_name, role, cost_tier,
		requested_model, chosen_model, bucket_id, bucket_pct, hours_to_reset,
		target_pace_pct, wtu_weight, wtu_avoided_est, reason, experiment_id,
		arm, created_at_ns
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, q,
			ev.SwarmID, ev.TaskName, ev.MemberName, ev.Role, ev.CostTier,
			ev.RequestedModel, ev.ChosenModel, ev.BucketID, ev.BucketPct, ev.HoursToReset,
			ev.TargetPacePct, ev.WTUWeight, ev.WTUAvoidedEst, ev.Reason, ev.ExperimentID,
			ev.Arm, ev.CreatedAtNs,
		)
		return execErr
	}); err != nil {
		s.recordQuotaTelemetryWriteErr()
		return fmt.Errorf("decisions: record routing event: %w", err)
	}
	s.maybeMaintain(ctx)
	return nil
}

func buildRoutingEventWhere(filter RoutingEventFilter) (string, []any) {
	var (
		where []string
		args  []any
	)
	if b := strings.TrimSpace(filter.BucketID); b != "" {
		where, args = append(where, "bucket_id = ?"), append(args, b)
	}
	if r := strings.TrimSpace(filter.Reason); r != "" {
		where, args = append(where, "reason = ?"), append(args, r)
	}
	if e := strings.TrimSpace(filter.ExperimentID); e != "" {
		where, args = append(where, "experiment_id = ?"), append(args, e)
	}
	if sw := strings.TrimSpace(filter.SwarmID); sw != "" {
		where, args = append(where, "swarm_id = ?"), append(args, sw)
	}
	if filter.SinceNs > 0 {
		where, args = append(where, "created_at_ns >= ?"), append(args, filter.SinceNs)
	}
	if len(where) == 0 {
		return "", nil
	}
	return " WHERE " + strings.Join(where, " AND "), args
}

// ListRoutingEvents returns routing events matching filter, ordered newest first.
func (s *Store) ListRoutingEvents(ctx context.Context, filter RoutingEventFilter) ([]RoutingEvent, error) {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, true)
	if err != nil {
		return nil, err
	}
	whereClause, args := buildRoutingEventWhere(filter)
	q := `SELECT id, swarm_id, task_name, member_name, role, cost_tier,
		requested_model, chosen_model, bucket_id, bucket_pct, hours_to_reset,
		target_pace_pct, wtu_weight, wtu_avoided_est, reason, experiment_id,
		arm, created_at_ns
		FROM jev_routing_events` + whereClause + ` ORDER BY created_at_ns DESC, id DESC`
	if filter.Limit > 0 {
		q += ` LIMIT ?`
		args = append(args, filter.Limit)
	}
	var rows *sql.Rows
	if err := retrySQLiteBusy(ctx, func() error {
		var qErr error
		rows, qErr = s.readDB.QueryContext(ctx, q, args...)
		return qErr
	}); err != nil {
		return nil, fmt.Errorf("decisions: list routing events: %w", err)
	}
	defer rows.Close()

	out := []RoutingEvent{}
	for rows.Next() {
		var ev RoutingEvent
		if err := rows.Scan(
			&ev.ID, &ev.SwarmID, &ev.TaskName, &ev.MemberName, &ev.Role, &ev.CostTier,
			&ev.RequestedModel, &ev.ChosenModel, &ev.BucketID, &ev.BucketPct, &ev.HoursToReset,
			&ev.TargetPacePct, &ev.WTUWeight, &ev.WTUAvoidedEst, &ev.Reason, &ev.ExperimentID,
			&ev.Arm, &ev.CreatedAtNs,
		); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate routing events: %w", err)
	}
	return out, nil
}

// SummarizeRoutingEvents aggregates routing event counts and WTU savings across
// all rows matching filter (ignoring Limit).
func (s *Store) SummarizeRoutingEvents(ctx context.Context, filter RoutingEventFilter) (RoutingEventSummary, error) {
	sum := RoutingEventSummary{
		ByReason: map[string]int{},
		ByBucket: map[string]int{},
		ByModel:  map[string]int{},
	}
	ctx, err := s.prepareQuotaTelemetryOp(ctx, true)
	if err != nil {
		return sum, err
	}
	whereClause, args := buildRoutingEventWhere(filter)
	q := `SELECT reason, bucket_id, chosen_model, wtu_avoided_est FROM jev_routing_events` + whereClause
	var rows *sql.Rows
	if err := retrySQLiteBusy(ctx, func() error {
		var qErr error
		rows, qErr = s.readDB.QueryContext(ctx, q, args...)
		return qErr
	}); err != nil {
		return sum, fmt.Errorf("decisions: summarize routing events: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			reason, bucketID, chosenModel string
			wtuAvoided                    float64
		)
		if err := rows.Scan(&reason, &bucketID, &chosenModel, &wtuAvoided); err != nil {
			return sum, err
		}
		sum.Total++
		if r := strings.TrimSpace(reason); r != "" {
			sum.ByReason[r]++
			if strings.EqualFold(r, "flash_precheck_caught") {
				sum.FlashPrecheckCaught++
			}
		}
		if b := strings.TrimSpace(bucketID); b != "" {
			sum.ByBucket[b]++
		}
		if m := strings.TrimSpace(chosenModel); m != "" {
			sum.ByModel[m]++
		}
		if !math.IsNaN(wtuAvoided) && !math.IsInf(wtuAvoided, 0) && wtuAvoided > 0 {
			sum.TotalWTUAvoidedEst += wtuAvoided
		}
	}
	if err := rows.Err(); err != nil {
		return sum, fmt.Errorf("decisions: iterate routing event summary: %w", err)
	}
	return sum, nil
}

// RecordQuotaOvershoot appends a quota-floor overshoot row to jev_quota_overshoots.
func (s *Store) RecordQuotaOvershoot(ctx context.Context, ov QuotaOvershoot) error {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, false)
	if err != nil {
		return err
	}
	ov.BucketID = strings.TrimSpace(ov.BucketID)
	ov.Family = strings.TrimSpace(ov.Family)
	ov.Origin = strings.TrimSpace(ov.Origin)
	ov.SwarmID = strings.TrimSpace(ov.SwarmID)
	ov.TaskName = strings.TrimSpace(ov.TaskName)
	ov.MemberName = strings.TrimSpace(ov.MemberName)
	ov.ModelID = strings.TrimSpace(ov.ModelID)
	ov.BucketPct = sanitizeFiniteFloat(ov.BucketPct, 0)
	ov.FreezeFloorPct = sanitizeFiniteFloat(ov.FreezeFloorPct, 0)
	ov.StalePollAgeSec = sanitizeNonNegFloat(ov.StalePollAgeSec)
	ov.WTUEst = sanitizeNonNegFloat(ov.WTUEst)
	if ov.CreatedAtNs <= 0 {
		ov.CreatedAtNs = time.Now().UTC().UnixNano()
	}

	const q = `INSERT INTO jev_quota_overshoots (
		bucket_id, family, bucket_pct, freeze_floor_pct, origin,
		stale_poll_age_sec, swarm_id, task_name, member_name, model_id,
		wtu_est, created_at_ns
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, q,
			ov.BucketID, ov.Family, ov.BucketPct, ov.FreezeFloorPct, ov.Origin,
			ov.StalePollAgeSec, ov.SwarmID, ov.TaskName, ov.MemberName, ov.ModelID,
			ov.WTUEst, ov.CreatedAtNs,
		)
		return execErr
	}); err != nil {
		s.recordQuotaTelemetryWriteErr()
		return fmt.Errorf("decisions: record quota overshoot: %w", err)
	}
	s.maybeMaintain(ctx)
	return nil
}

func buildQuotaOvershootWhere(filter QuotaOvershootFilter) (string, []any) {
	var (
		where []string
		args  []any
	)
	if b := strings.TrimSpace(filter.BucketID); b != "" {
		where, args = append(where, "bucket_id = ?"), append(args, b)
	}
	if o := strings.TrimSpace(filter.Origin); o != "" {
		where, args = append(where, "origin = ?"), append(args, o)
	}
	if f := strings.TrimSpace(filter.Family); f != "" {
		where, args = append(where, "family = ?"), append(args, f)
	}
	if sw := strings.TrimSpace(filter.SwarmID); sw != "" {
		where, args = append(where, "swarm_id = ?"), append(args, sw)
	}
	if filter.SinceNs > 0 {
		where, args = append(where, "created_at_ns >= ?"), append(args, filter.SinceNs)
	}
	if len(where) == 0 {
		return "", nil
	}
	return " WHERE " + strings.Join(where, " AND "), args
}

// ListQuotaOvershoots returns overshoot rows matching filter, ordered newest first.
func (s *Store) ListQuotaOvershoots(ctx context.Context, filter QuotaOvershootFilter) ([]QuotaOvershoot, error) {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, true)
	if err != nil {
		return nil, err
	}
	whereClause, args := buildQuotaOvershootWhere(filter)
	q := `SELECT id, bucket_id, family, bucket_pct, freeze_floor_pct, origin,
		stale_poll_age_sec, swarm_id, task_name, member_name, model_id,
		wtu_est, created_at_ns
		FROM jev_quota_overshoots` + whereClause + ` ORDER BY created_at_ns DESC, id DESC`
	if filter.Limit > 0 {
		q += ` LIMIT ?`
		args = append(args, filter.Limit)
	}
	var rows *sql.Rows
	if err := retrySQLiteBusy(ctx, func() error {
		var qErr error
		rows, qErr = s.readDB.QueryContext(ctx, q, args...)
		return qErr
	}); err != nil {
		return nil, fmt.Errorf("decisions: list quota overshoots: %w", err)
	}
	defer rows.Close()

	out := []QuotaOvershoot{}
	for rows.Next() {
		var ov QuotaOvershoot
		if err := rows.Scan(
			&ov.ID, &ov.BucketID, &ov.Family, &ov.BucketPct, &ov.FreezeFloorPct, &ov.Origin,
			&ov.StalePollAgeSec, &ov.SwarmID, &ov.TaskName, &ov.MemberName, &ov.ModelID,
			&ov.WTUEst, &ov.CreatedAtNs,
		); err != nil {
			return nil, err
		}
		out = append(out, ov)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate quota overshoots: %w", err)
	}
	return out, nil
}

// SummarizeQuotaOvershoots aggregates overshoot counts and WTU impact across
// all rows matching filter (ignoring Limit).
func (s *Store) SummarizeQuotaOvershoots(ctx context.Context, filter QuotaOvershootFilter) (QuotaOvershootSummary, error) {
	sum := QuotaOvershootSummary{
		ByOrigin: map[string]int{},
		ByBucket: map[string]int{},
	}
	ctx, err := s.prepareQuotaTelemetryOp(ctx, true)
	if err != nil {
		return sum, err
	}
	whereClause, args := buildQuotaOvershootWhere(filter)
	q := `SELECT origin, bucket_id, wtu_est FROM jev_quota_overshoots` + whereClause
	var rows *sql.Rows
	if err := retrySQLiteBusy(ctx, func() error {
		var qErr error
		rows, qErr = s.readDB.QueryContext(ctx, q, args...)
		return qErr
	}); err != nil {
		return sum, fmt.Errorf("decisions: summarize quota overshoots: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			origin, bucketID string
			wtuEst           float64
		)
		if err := rows.Scan(&origin, &bucketID, &wtuEst); err != nil {
			return sum, err
		}
		sum.Total++
		if o := strings.TrimSpace(origin); o != "" {
			sum.ByOrigin[o]++
		}
		if b := strings.TrimSpace(bucketID); b != "" {
			sum.ByBucket[b]++
		}
		if !math.IsNaN(wtuEst) && !math.IsInf(wtuEst, 0) && wtuEst > 0 {
			sum.TotalWTUEst += wtuEst
		}
	}
	if err := rows.Err(); err != nil {
		return sum, fmt.Errorf("decisions: iterate quota overshoot summary: %w", err)
	}
	return sum, nil
}

func normalizeQuotaCycleSummary(cs QuotaCycleSummary) QuotaCycleSummary {
	cs.BucketID = strings.TrimSpace(cs.BucketID)
	cs.Family = strings.TrimSpace(cs.Family)
	cs.ScopeKey = strings.TrimSpace(cs.ScopeKey)
	cs.EvidenceSource = strings.TrimSpace(cs.EvidenceSource)
	cs.Confidence = strings.TrimSpace(cs.Confidence)
	cs.Unit = strings.TrimSpace(cs.Unit)
	cs.EpochKey = strings.TrimSpace(cs.EpochKey)
	cs.Capacity = sanitizeNonNegFloat(cs.Capacity)
	cs.CoveragePct = sanitizeNonNegFloat(cs.CoveragePct)
	cs.SampleAgeSec = sanitizeNonNegFloat(cs.SampleAgeSec)
	cs.ExpiredUnusedPct = sanitizeNonNegFloat(cs.ExpiredUnusedPct)
	cs.ResetToPct = sanitizeNonNegFloat(cs.ResetToPct)
	cs.MinutesAtOrBelowSoft = sanitizeNonNegFloat(cs.MinutesAtOrBelowSoft)
	cs.MinutesFrozen = sanitizeNonNegFloat(cs.MinutesFrozen)
	cs.Peak5mBurnPct = sanitizeNonNegFloat(cs.Peak5mBurnPct)
	cs.Peak1hBurnPct = sanitizeNonNegFloat(cs.Peak1hBurnPct)
	cs.TimeToFirstFloorHr = sanitizeFiniteFloat(cs.TimeToFirstFloorHr, 0)
	cs.PaceAreaError = sanitizeNonNegFloat(cs.PaceAreaError)
	if cs.SampleCount < 0 {
		cs.SampleCount = 0
	}
	if cs.SkippedEpochs < 0 {
		cs.SkippedEpochs = 0
	}
	if cs.CreatedAtNs <= 0 {
		cs.CreatedAtNs = time.Now().UTC().UnixNano()
	}
	if cs.CycleEndNs <= 0 {
		cs.CycleEndNs = cs.CreatedAtNs
	}
	return cs
}

// RecordQuotaCycleSummary appends a completed quota cycle summary to
// jev_quota_cycle_summaries.
func (s *Store) RecordQuotaCycleSummary(ctx context.Context, cs QuotaCycleSummary) error {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, false)
	if err != nil {
		return err
	}
	cs = normalizeQuotaCycleSummary(cs)

	const q = `INSERT INTO jev_quota_cycle_summaries (
		bucket_id, family, scope_key, cycle_start_ns, cycle_end_ns,
		prev_reset_at_ns, observed_rollover_ns, evidence_source, confidence, unit,
		capacity, coverage_pct, sample_age_sec, epoch_key, skipped_epochs,
		expired_unused_pct, reset_to_pct, minutes_at_or_below_soft, minutes_frozen, peak_5m_burn_pct,
		peak_1h_burn_pct, time_to_first_floor_hr, pace_area_error, sample_count,
		created_at_ns
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, q,
			cs.BucketID, cs.Family, cs.ScopeKey, cs.CycleStartNs, cs.CycleEndNs,
			cs.PrevResetAtNs, cs.ObservedRolloverNs, cs.EvidenceSource, cs.Confidence, cs.Unit,
			cs.Capacity, cs.CoveragePct, cs.SampleAgeSec, cs.EpochKey, cs.SkippedEpochs,
			cs.ExpiredUnusedPct, cs.ResetToPct, cs.MinutesAtOrBelowSoft, cs.MinutesFrozen, cs.Peak5mBurnPct,
			cs.Peak1hBurnPct, cs.TimeToFirstFloorHr, cs.PaceAreaError, cs.SampleCount,
			cs.CreatedAtNs,
		)
		return execErr
	}); err != nil {
		s.recordQuotaTelemetryWriteErr()
		return fmt.Errorf("decisions: record quota cycle summary: %w", err)
	}
	s.maybeMaintain(ctx)
	return nil
}

// ListQuotaCycleSummaries returns cycle summaries matching filter, ordered newest
// cycle_end_ns first.
func (s *Store) ListQuotaCycleSummaries(ctx context.Context, filter QuotaCycleFilter) ([]QuotaCycleSummary, error) {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, true)
	if err != nil {
		return nil, err
	}
	var (
		where []string
		args  []any
	)
	if b := strings.TrimSpace(filter.BucketID); b != "" {
		where, args = append(where, "bucket_id = ?"), append(args, b)
	}
	if f := strings.TrimSpace(filter.Family); f != "" {
		where, args = append(where, "family = ?"), append(args, f)
	}
	if sk := strings.TrimSpace(filter.ScopeKey); sk != "" {
		where, args = append(where, "scope_key = ?"), append(args, sk)
	}
	if es := strings.TrimSpace(filter.EvidenceSource); es != "" {
		where, args = append(where, "evidence_source = ?"), append(args, es)
	}
	if cf := strings.TrimSpace(filter.Confidence); cf != "" {
		where, args = append(where, "confidence = ?"), append(args, cf)
	}
	if filter.SinceNs > 0 {
		where, args = append(where, "cycle_end_ns >= ?"), append(args, filter.SinceNs)
	}
	q := `SELECT id, bucket_id, family, scope_key, cycle_start_ns, cycle_end_ns,
		prev_reset_at_ns, observed_rollover_ns, evidence_source, confidence, unit,
		capacity, coverage_pct, sample_age_sec, epoch_key, skipped_epochs,
		expired_unused_pct, reset_to_pct, minutes_at_or_below_soft, minutes_frozen, peak_5m_burn_pct,
		peak_1h_burn_pct, time_to_first_floor_hr, pace_area_error, sample_count,
		created_at_ns
		FROM jev_quota_cycle_summaries`
	if len(where) > 0 {
		q += ` WHERE ` + strings.Join(where, " AND ")
	}
	q += ` ORDER BY cycle_end_ns DESC, id DESC`
	if filter.Limit > 0 {
		q += ` LIMIT ?`
		args = append(args, filter.Limit)
	}
	var rows *sql.Rows
	if err := retrySQLiteBusy(ctx, func() error {
		var qErr error
		rows, qErr = s.readDB.QueryContext(ctx, q, args...)
		return qErr
	}); err != nil {
		return nil, fmt.Errorf("decisions: list quota cycle summaries: %w", err)
	}
	defer rows.Close()

	out := []QuotaCycleSummary{}
	for rows.Next() {
		var cs QuotaCycleSummary
		if err := rows.Scan(
			&cs.ID, &cs.BucketID, &cs.Family, &cs.ScopeKey, &cs.CycleStartNs, &cs.CycleEndNs,
			&cs.PrevResetAtNs, &cs.ObservedRolloverNs, &cs.EvidenceSource, &cs.Confidence, &cs.Unit,
			&cs.Capacity, &cs.CoveragePct, &cs.SampleAgeSec, &cs.EpochKey, &cs.SkippedEpochs,
			&cs.ExpiredUnusedPct, &cs.ResetToPct, &cs.MinutesAtOrBelowSoft, &cs.MinutesFrozen, &cs.Peak5mBurnPct,
			&cs.Peak1hBurnPct, &cs.TimeToFirstFloorHr, &cs.PaceAreaError, &cs.SampleCount,
			&cs.CreatedAtNs,
		); err != nil {
			return nil, err
		}
		out = append(out, cs)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate quota cycle summaries: %w", err)
	}
	return out, nil
}

// RecordQuotaBurnTick appends a burn-attribution sample to jev_quota_burn_ticks.
func (s *Store) RecordQuotaBurnTick(ctx context.Context, tick QuotaBurnTick) error {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, false)
	if err != nil {
		return err
	}
	tick.BucketID = strings.TrimSpace(tick.BucketID)
	tick.Unit = strings.TrimSpace(tick.Unit)
	tick.InvalidityReason = strings.TrimSpace(tick.InvalidityReason)
	tick.RemainingPct = sanitizeFiniteFloat(tick.RemainingPct, 0)
	tick.TotalDeltaPct = sanitizeFiniteFloat(tick.TotalDeltaPct, 0)
	tick.TotalDeltaWTUEst = sanitizeFiniteFloat(tick.TotalDeltaWTUEst, 0)
	tick.NectereWorkerWTUDelta = sanitizeNonNegFloat(tick.NectereWorkerWTUDelta)
	tick.NectereVerifierWTUDelta = sanitizeNonNegFloat(tick.NectereVerifierWTUDelta)
	tick.NectereCoordinatorWTUDelta = sanitizeNonNegFloat(tick.NectereCoordinatorWTUDelta)
	tick.UnattributedExternalDelta = sanitizeFiniteFloat(tick.UnattributedExternalDelta, 0)
	tick.KnownLocalDelta = sanitizeFiniteFloat(tick.KnownLocalDelta, 0)
	tick.SignedResidual = sanitizeFiniteFloat(tick.SignedResidual, 0)
	tick.CoveragePct = sanitizeNonNegFloat(tick.CoveragePct)
	if tick.ActiveWorkers < 0 {
		tick.ActiveWorkers = 0
	}
	if tick.ActiveVerifiers < 0 {
		tick.ActiveVerifiers = 0
	}
	if tick.ActiveCoordinators < 0 {
		tick.ActiveCoordinators = 0
	}
	if tick.PendingMembers < 0 {
		tick.PendingMembers = 0
	}
	if tick.ExecutingMembers < 0 {
		tick.ExecutingMembers = 0
	}
	if tick.CreatedAtNs <= 0 {
		tick.CreatedAtNs = time.Now().UTC().UnixNano()
	}
	if tick.TsNs <= 0 {
		tick.TsNs = tick.CreatedAtNs
	}

	const q = `INSERT INTO jev_quota_burn_ticks (
		bucket_id, ts_ns, remaining_pct, total_delta_pct, total_delta_wtu_est,
		nectere_worker_wtu_delta, nectere_verifier_wtu_delta, nectere_coordinator_wtu_delta,
		unattributed_external_delta, unit, known_local_delta, signed_residual,
		pending_members, executing_members, invalidity_reason, coverage_pct,
		active_workers, active_verifiers, active_coordinators,
		created_at_ns
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, q,
			tick.BucketID, tick.TsNs, tick.RemainingPct, tick.TotalDeltaPct, tick.TotalDeltaWTUEst,
			tick.NectereWorkerWTUDelta, tick.NectereVerifierWTUDelta, tick.NectereCoordinatorWTUDelta,
			tick.UnattributedExternalDelta, tick.Unit, tick.KnownLocalDelta, tick.SignedResidual,
			tick.PendingMembers, tick.ExecutingMembers, tick.InvalidityReason, tick.CoveragePct,
			tick.ActiveWorkers, tick.ActiveVerifiers, tick.ActiveCoordinators,
			tick.CreatedAtNs,
		)
		return execErr
	}); err != nil {
		s.recordQuotaTelemetryWriteErr()
		return fmt.Errorf("decisions: record quota burn tick: %w", err)
	}
	s.maybeMaintain(ctx)
	return nil
}

// ListQuotaBurnTicks returns burn ticks matching filter, ordered newest ts_ns first.
func (s *Store) ListQuotaBurnTicks(ctx context.Context, filter QuotaBurnFilter) ([]QuotaBurnTick, error) {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, true)
	if err != nil {
		return nil, err
	}
	var (
		where []string
		args  []any
	)
	if b := strings.TrimSpace(filter.BucketID); b != "" {
		where, args = append(where, "bucket_id = ?"), append(args, b)
	}
	if filter.SinceNs > 0 {
		where, args = append(where, "ts_ns >= ?"), append(args, filter.SinceNs)
	}
	q := `SELECT id, bucket_id, ts_ns, remaining_pct, total_delta_pct, total_delta_wtu_est,
		nectere_worker_wtu_delta, nectere_verifier_wtu_delta, nectere_coordinator_wtu_delta,
		unattributed_external_delta, unit, known_local_delta, signed_residual,
		pending_members, executing_members, invalidity_reason, coverage_pct,
		active_workers, active_verifiers, active_coordinators,
		created_at_ns
		FROM jev_quota_burn_ticks`
	if len(where) > 0 {
		q += ` WHERE ` + strings.Join(where, " AND ")
	}
	q += ` ORDER BY ts_ns DESC, id DESC`
	if filter.Limit > 0 {
		q += ` LIMIT ?`
		args = append(args, filter.Limit)
	}
	var rows *sql.Rows
	if err := retrySQLiteBusy(ctx, func() error {
		var qErr error
		rows, qErr = s.readDB.QueryContext(ctx, q, args...)
		return qErr
	}); err != nil {
		return nil, fmt.Errorf("decisions: list quota burn ticks: %w", err)
	}
	defer rows.Close()

	out := []QuotaBurnTick{}
	for rows.Next() {
		var tick QuotaBurnTick
		if err := rows.Scan(
			&tick.ID, &tick.BucketID, &tick.TsNs, &tick.RemainingPct, &tick.TotalDeltaPct, &tick.TotalDeltaWTUEst,
			&tick.NectereWorkerWTUDelta, &tick.NectereVerifierWTUDelta, &tick.NectereCoordinatorWTUDelta,
			&tick.UnattributedExternalDelta, &tick.Unit, &tick.KnownLocalDelta, &tick.SignedResidual,
			&tick.PendingMembers, &tick.ExecutingMembers, &tick.InvalidityReason, &tick.CoveragePct,
			&tick.ActiveWorkers, &tick.ActiveVerifiers, &tick.ActiveCoordinators,
			&tick.CreatedAtNs,
		); err != nil {
			return nil, err
		}
		out = append(out, tick)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate quota burn ticks: %w", err)
	}
	return out, nil
}

// RecordFariCandidate upserts a Fari migration candidate row in
// jev_fari_candidates keyed by (swarm_id, task_name, file_path, func_name).
func (s *Store) RecordFariCandidate(ctx context.Context, cand FariCandidate) error {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, false)
	if err != nil {
		return err
	}
	cand.SwarmID = strings.TrimSpace(cand.SwarmID)
	cand.TaskName = strings.TrimSpace(cand.TaskName)
	cand.MemberName = strings.TrimSpace(cand.MemberName)
	cand.FilePath = strings.TrimSpace(cand.FilePath)
	cand.FuncName = strings.TrimSpace(cand.FuncName)
	cand.ExperimentID = strings.TrimSpace(cand.ExperimentID)
	cand.Arm = strings.ToLower(strings.TrimSpace(cand.Arm))
	if cand.FilePath == "" || cand.FuncName == "" {
		return errors.New("decisions: fari candidate requires file_path and func_name")
	}
	if cand.Line < 0 {
		cand.Line = 0
	}
	if cand.BranchCount < 0 {
		cand.BranchCount = 0
	}
	if cand.ParamCount < 0 {
		cand.ParamCount = 0
	}
	if cand.Score < 0 {
		cand.Score = 0
	} else if cand.Score > 100 {
		cand.Score = 100
	}
	if cand.CreatedAtNs <= 0 {
		cand.CreatedAtNs = time.Now().UTC().UnixNano()
	}
	reasonsJSON := "[]"
	if len(cand.Reasons) > 0 {
		b, mErr := json.Marshal(cand.Reasons)
		if mErr != nil {
			return fmt.Errorf("decisions: marshal fari candidate reasons: %w", mErr)
		}
		reasonsJSON = string(b)
	}

	const q = `INSERT INTO jev_fari_candidates (
		swarm_id, task_name, member_name, file_path, func_name,
		line, branch_count, param_count, score, reasons_json,
		experiment_id, arm, created_at_ns
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(swarm_id, task_name, file_path, func_name) DO UPDATE SET
		member_name=excluded.member_name,
		line=excluded.line,
		branch_count=excluded.branch_count,
		param_count=excluded.param_count,
		score=excluded.score,
		reasons_json=excluded.reasons_json,
		experiment_id=excluded.experiment_id,
		arm=excluded.arm,
		created_at_ns=excluded.created_at_ns`
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, q,
			cand.SwarmID, cand.TaskName, cand.MemberName, cand.FilePath, cand.FuncName,
			cand.Line, cand.BranchCount, cand.ParamCount, cand.Score, reasonsJSON,
			cand.ExperimentID, cand.Arm, cand.CreatedAtNs,
		)
		return execErr
	}); err != nil {
		s.recordQuotaTelemetryWriteErr()
		return fmt.Errorf("decisions: record fari candidate: %w", err)
	}
	s.maybeMaintain(ctx)
	return nil
}

// ListFariCandidates returns persisted Fari candidates matching filter, ordered
// by score descending, then created_at_ns descending.
func (s *Store) ListFariCandidates(ctx context.Context, filter FariCandidateFilter) ([]FariCandidate, error) {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, true)
	if err != nil {
		return nil, err
	}
	var (
		where []string
		args  []any
	)
	if sw := strings.TrimSpace(filter.SwarmID); sw != "" {
		where, args = append(where, "swarm_id = ?"), append(args, sw)
	}
	if tn := strings.TrimSpace(filter.TaskName); tn != "" {
		where, args = append(where, "task_name = ?"), append(args, tn)
	}
	if fp := strings.TrimSpace(filter.FilePath); fp != "" {
		where, args = append(where, "file_path = ?"), append(args, fp)
	}
	if exp := strings.TrimSpace(filter.ExperimentID); exp != "" {
		where, args = append(where, "experiment_id = ?"), append(args, exp)
	}
	if filter.SinceNs > 0 {
		where, args = append(where, "created_at_ns >= ?"), append(args, filter.SinceNs)
	}
	if filter.MinScore > 0 {
		where, args = append(where, "score >= ?"), append(args, filter.MinScore)
	}
	q := `SELECT id, swarm_id, task_name, member_name, file_path, func_name,
		line, branch_count, param_count, score, reasons_json,
		experiment_id, arm, created_at_ns
		FROM jev_fari_candidates`
	if len(where) > 0 {
		q += ` WHERE ` + strings.Join(where, " AND ")
	}
	q += ` ORDER BY score DESC, created_at_ns DESC, id DESC`
	if filter.Limit > 0 {
		q += ` LIMIT ?`
		args = append(args, filter.Limit)
	}
	var rows *sql.Rows
	if err := retrySQLiteBusy(ctx, func() error {
		var qErr error
		rows, qErr = s.readDB.QueryContext(ctx, q, args...)
		return qErr
	}); err != nil {
		return nil, fmt.Errorf("decisions: list fari candidates: %w", err)
	}
	defer rows.Close()

	out := []FariCandidate{}
	for rows.Next() {
		var (
			cand        FariCandidate
			reasonsJSON string
		)
		if err := rows.Scan(
			&cand.ID, &cand.SwarmID, &cand.TaskName, &cand.MemberName, &cand.FilePath, &cand.FuncName,
			&cand.Line, &cand.BranchCount, &cand.ParamCount, &cand.Score, &reasonsJSON,
			&cand.ExperimentID, &cand.Arm, &cand.CreatedAtNs,
		); err != nil {
			return nil, err
		}
		if trimmed := strings.TrimSpace(reasonsJSON); trimmed != "" && trimmed != "[]" {
			_ = json.Unmarshal([]byte(trimmed), &cand.Reasons)
		}
		out = append(out, cand)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate fari candidates: %w", err)
	}
	return out, nil
}
