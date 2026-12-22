package decisions

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"
)

const quotaTelemetryV2Schema = `
CREATE TABLE IF NOT EXISTS jev_quota_cycle_cursors (
	scope_key TEXT NOT NULL DEFAULT '',
	bucket_id TEXT NOT NULL,
	last_closed_epoch_key TEXT NOT NULL DEFAULT '',
	last_closed_reset_ns INTEGER NOT NULL DEFAULT 0,
	last_reliable_rem_pct REAL NOT NULL DEFAULT 0,
	last_reliable_reset_ns INTEGER NOT NULL DEFAULT 0,
	last_provider_epoch TEXT NOT NULL DEFAULT '',
	last_observed_ns INTEGER NOT NULL DEFAULT 0,
	updated_at_ns INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (scope_key, bucket_id)
);

CREATE TABLE IF NOT EXISTS jev_quota_usage_segments (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	segment_id TEXT NOT NULL UNIQUE,
	schema_version INTEGER NOT NULL DEFAULT 1,
	scope_key TEXT NOT NULL DEFAULT '',
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	member_name TEXT NOT NULL DEFAULT '',
	role_group TEXT NOT NULL DEFAULT '',
	conv_id TEXT NOT NULL DEFAULT '',
	usage_epoch INTEGER NOT NULL DEFAULT 0,
	attempt_gen INTEGER NOT NULL DEFAULT 0,
	model_enum TEXT NOT NULL DEFAULT '',
	model_label TEXT NOT NULL DEFAULT '',
	bucket_id TEXT NOT NULL DEFAULT '',
	unit TEXT NOT NULL DEFAULT '',
	started_at_ns INTEGER NOT NULL DEFAULT 0,
	ended_at_ns INTEGER NOT NULL DEFAULT 0,
	close_reason TEXT NOT NULL DEFAULT '',
	input_tokens INTEGER NOT NULL DEFAULT 0,
	output_tokens INTEGER NOT NULL DEFAULT 0,
	cache_read_tokens INTEGER NOT NULL DEFAULT 0,
	model_calls INTEGER NOT NULL DEFAULT 0,
	calls_valid INTEGER NOT NULL DEFAULT 0,
	wtu_weight REAL NOT NULL DEFAULT 0,
	wtu_est REAL NOT NULL DEFAULT 0,
	wtu_valid INTEGER NOT NULL DEFAULT 0,
	crosses_reset INTEGER NOT NULL DEFAULT 0,
	invalidity_reason TEXT NOT NULL DEFAULT '',
	created_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_usage_seg_bucket_ts ON jev_quota_usage_segments(bucket_id, ended_at_ns, created_at_ns);
CREATE INDEX IF NOT EXISTS idx_jev_usage_seg_swarm_task ON jev_quota_usage_segments(swarm_id, task_name, created_at_ns);
CREATE INDEX IF NOT EXISTS idx_jev_usage_seg_conv ON jev_quota_usage_segments(conv_id, usage_epoch, created_at_ns);

CREATE TABLE IF NOT EXISTS jev_quota_route_traces (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	decision_id TEXT NOT NULL UNIQUE,
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	member_name TEXT NOT NULL DEFAULT '',
	entry_point TEXT NOT NULL DEFAULT '',
	provisional INTEGER NOT NULL DEFAULT 0,
	role TEXT NOT NULL DEFAULT '',
	declared_cost_tier TEXT NOT NULL DEFAULT '',
	effective_cost_tier TEXT NOT NULL DEFAULT '',
	member_rank INTEGER NOT NULL DEFAULT 0,
	read_only INTEGER NOT NULL DEFAULT 0,
	owned_paths_count INTEGER NOT NULL DEFAULT 0,
	distinct_pkgs INTEGER NOT NULL DEFAULT 0,
	generation INTEGER NOT NULL DEFAULT 0,
	worker_width INTEGER NOT NULL DEFAULT 0,
	graph_difficulty_prior INTEGER NOT NULL DEFAULT 0,
	pre_arbiter_profile TEXT NOT NULL DEFAULT '',
	post_arbiter_profile TEXT NOT NULL DEFAULT '',
	post_rule_profile TEXT NOT NULL DEFAULT '',
	effective_rank_floor INTEGER NOT NULL DEFAULT 0,
	rank_floor_reason TEXT NOT NULL DEFAULT '',
	current_model TEXT NOT NULL DEFAULT '',
	baseline_model TEXT NOT NULL DEFAULT '',
	baseline_bucket TEXT NOT NULL DEFAULT '',
	baseline_operator TEXT NOT NULL DEFAULT '',
	shadow_model TEXT NOT NULL DEFAULT '',
	shadow_bucket TEXT NOT NULL DEFAULT '',
	shadow_reason TEXT NOT NULL DEFAULT '',
	shadow_differs INTEGER NOT NULL DEFAULT 0,
	eligible_candidates_json TEXT NOT NULL DEFAULT '',
	rejected_candidates_json TEXT NOT NULL DEFAULT '',
	buckets_json TEXT NOT NULL DEFAULT '',
	queue_ready INTEGER NOT NULL DEFAULT 0,
	queue_blocked INTEGER NOT NULL DEFAULT 0,
	queue_stalled INTEGER NOT NULL DEFAULT 0,
	queue_ineligible INTEGER NOT NULL DEFAULT 0,
	experiment_id TEXT NOT NULL DEFAULT '',
	assigned_arm TEXT NOT NULL DEFAULT '',
	flag_actually_read INTEGER NOT NULL DEFAULT 0,
	runtime_rev TEXT NOT NULL DEFAULT '',
	profile_sha256 TEXT NOT NULL DEFAULT '',
	schedule_sha256 TEXT NOT NULL DEFAULT '',
	specialist_ids TEXT NOT NULL DEFAULT '',
	optimizer_seq INTEGER NOT NULL DEFAULT 0,
	resolved_flags_json TEXT NOT NULL DEFAULT '',
	first_call_model TEXT NOT NULL DEFAULT '',
	first_call_bucket TEXT NOT NULL DEFAULT '',
	outcome_status TEXT NOT NULL DEFAULT '',
	created_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_route_traces_swarm_task ON jev_quota_route_traces(swarm_id, task_name, created_at_ns);
CREATE INDEX IF NOT EXISTS idx_jev_route_traces_entry_ts ON jev_quota_route_traces(entry_point, created_at_ns);
CREATE INDEX IF NOT EXISTS idx_jev_route_traces_exp ON jev_quota_route_traces(experiment_id, assigned_arm, created_at_ns);

CREATE TABLE IF NOT EXISTS jev_quota_429_events (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	bucket_id TEXT NOT NULL DEFAULT '',
	family TEXT NOT NULL DEFAULT '',
	bucket_pct REAL NOT NULL DEFAULT -1,
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	member_name TEXT NOT NULL DEFAULT '',
	model_id TEXT NOT NULL DEFAULT '',
	created_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_quota_429_bucket_ts ON jev_quota_429_events(bucket_id, created_at_ns);
CREATE INDEX IF NOT EXISTS idx_jev_quota_429_swarm_ts ON jev_quota_429_events(swarm_id, created_at_ns);
`

// QuotaTelemetryStoreStats reports atomic operational counters for quota telemetry SQLite writes.
type QuotaTelemetryStoreStats struct {
	WriteErrors uint64 `json:"write_errors"`
}

// QuotaCycleCursor persists per-(scope_key, bucket_id) quota window anchors and
// the last closed cycle epoch key so rollover closes remain idempotent across restarts.
// Pointer-containing fields precede scalar fields for GC efficiency.
type QuotaCycleCursor struct {
	ScopeKey            string  `json:"scope_key"`
	BucketID            string  `json:"bucket_id"`
	LastClosedEpochKey  string  `json:"last_closed_epoch_key,omitempty"`
	LastProviderEpoch   string  `json:"last_provider_epoch,omitempty"`
	LastReliableRemPct  float64 `json:"last_reliable_rem_pct"`
	LastClosedResetNs   int64   `json:"last_closed_reset_ns,omitempty"`
	LastReliableResetNs int64   `json:"last_reliable_reset_ns,omitempty"`
	LastObservedNs      int64   `json:"last_observed_ns,omitempty"`
	UpdatedAtNs         int64   `json:"updated_at_ns"`
}

// UsageSegment records an immutable, append-only native usage segment scoped to a
// single member conversation epoch and model assignment in jev_quota_usage_segments.
// Pointer-containing fields precede scalar fields for GC efficiency.
type UsageSegment struct {
	SegmentID        string  `json:"segment_id"`
	ScopeKey         string  `json:"scope_key,omitempty"`
	SwarmID          string  `json:"swarm_id,omitempty"`
	TaskName         string  `json:"task_name,omitempty"`
	MemberName       string  `json:"member_name,omitempty"`
	RoleGroup        string  `json:"role_group,omitempty"`
	ConvID           string  `json:"conv_id,omitempty"`
	ModelEnum        string  `json:"model_enum,omitempty"`
	ModelLabel       string  `json:"model_label,omitempty"`
	BucketID         string  `json:"bucket_id,omitempty"`
	Unit             string  `json:"unit,omitempty"`
	CloseReason      string  `json:"close_reason,omitempty"`
	InvalidityReason string  `json:"invalidity_reason,omitempty"`
	WTUWeight        float64 `json:"wtu_weight"`
	WTUEst           float64 `json:"wtu_est"`
	ID               int64   `json:"id,omitempty"`
	UsageEpoch       int64   `json:"usage_epoch,omitempty"`
	StartedAtNs      int64   `json:"started_at_ns"`
	EndedAtNs        int64   `json:"ended_at_ns"`
	CreatedAtNs      int64   `json:"created_at_ns"`
	AttemptGen       uint64  `json:"attempt_gen,omitempty"`
	InputTokens      uint64  `json:"input_tokens"`
	OutputTokens     uint64  `json:"output_tokens"`
	CacheReadTokens  uint64  `json:"cache_read_tokens,omitempty"`
	SchemaVersion    int     `json:"schema_version"`
	ModelCalls       int     `json:"model_calls"`
	CallsValid       bool    `json:"calls_valid"`
	WTUValid         bool    `json:"wtu_valid"`
	CrossesReset     bool    `json:"crosses_reset,omitempty"`
}

// UsageSegmentFilter scopes ListUsageSegments queries.
// Pointer-containing fields precede scalar fields for GC efficiency.
type UsageSegmentFilter struct {
	ScopeKey    string `json:"scope_key,omitempty"`
	SwarmID     string `json:"swarm_id,omitempty"`
	TaskName    string `json:"task_name,omitempty"`
	MemberName  string `json:"member_name,omitempty"`
	RoleGroup   string `json:"role_group,omitempty"`
	ConvID      string `json:"conv_id,omitempty"`
	BucketID    string `json:"bucket_id,omitempty"`
	Unit        string `json:"unit,omitempty"`
	CloseReason string `json:"close_reason,omitempty"`
	SinceNs     int64  `json:"since_ns,omitempty"`
	UntilNs     int64  `json:"until_ns,omitempty"`
	Limit       int    `json:"limit,omitempty"`
}

// RouteTrace records an immutable routing decision and optional shadow window policy
// recommendation across dispatch entry points (NO prompts, raw file paths, credentials,
// or work products).
// Pointer-containing fields precede scalar fields for GC efficiency.
type RouteTrace struct {
	DecisionID             string `json:"decision_id"`
	SwarmID                string `json:"swarm_id,omitempty"`
	TaskName               string `json:"task_name,omitempty"`
	MemberName             string `json:"member_name,omitempty"`
	EntryPoint             string `json:"entry_point"`
	Role                   string `json:"role,omitempty"`
	DeclaredCostTier       string `json:"declared_cost_tier,omitempty"`
	EffectiveCostTier      string `json:"effective_cost_tier,omitempty"`
	PreArbiterProfile      string `json:"pre_arbiter_profile,omitempty"`
	PostArbiterProfile     string `json:"post_arbiter_profile,omitempty"`
	PostRuleProfile        string `json:"post_rule_profile,omitempty"`
	RankFloorReason        string `json:"rank_floor_reason,omitempty"`
	CurrentModel           string `json:"current_model,omitempty"`
	BaselineModel          string `json:"baseline_model,omitempty"`
	BaselineBucket         string `json:"baseline_bucket,omitempty"`
	BaselineOperator       string `json:"baseline_operator,omitempty"`
	ShadowModel            string `json:"shadow_model,omitempty"`
	ShadowBucket           string `json:"shadow_bucket,omitempty"`
	ShadowReason           string `json:"shadow_reason,omitempty"`
	EligibleCandidatesJSON string `json:"eligible_candidates_json,omitempty"`
	RejectedCandidatesJSON string `json:"rejected_candidates_json,omitempty"`
	BucketsJSON            string `json:"buckets_json,omitempty"`
	ExperimentID           string `json:"experiment_id,omitempty"`
	AssignedArm            string `json:"assigned_arm,omitempty"`
	RuntimeRev             string `json:"runtime_rev,omitempty"`
	ProfileSHA256          string `json:"profile_sha256,omitempty"`
	ScheduleSHA256         string `json:"schedule_sha256,omitempty"`
	SpecialistIDs          string `json:"specialist_ids,omitempty"`
	ResolvedFlagsJSON      string `json:"resolved_flags_json,omitempty"`
	FirstCallModel         string `json:"first_call_model,omitempty"`
	FirstCallBucket        string `json:"first_call_bucket,omitempty"`
	OutcomeStatus          string `json:"outcome_status,omitempty"`
	ID                     int64  `json:"id,omitempty"`
	CreatedAtNs            int64  `json:"created_at_ns"`
	Generation             uint64 `json:"generation,omitempty"`
	OptimizerSeq           uint64 `json:"optimizer_seq,omitempty"`
	MemberRank             int    `json:"member_rank,omitempty"`
	OwnedPathsCount        int    `json:"owned_paths_count,omitempty"`
	DistinctPkgs           int    `json:"distinct_pkgs,omitempty"`
	WorkerWidth            int    `json:"worker_width,omitempty"`
	GraphDifficultyPrior   int    `json:"graph_difficulty_prior,omitempty"`
	EffectiveRankFloor     int    `json:"effective_rank_floor,omitempty"`
	QueueReady             int    `json:"queue_ready,omitempty"`
	QueueBlocked           int    `json:"queue_blocked,omitempty"`
	QueueStalled           int    `json:"queue_stalled,omitempty"`
	QueueIneligible        int    `json:"queue_ineligible,omitempty"`
	Provisional            bool   `json:"provisional,omitempty"`
	ReadOnly               bool   `json:"read_only,omitempty"`
	ShadowDiffers          bool   `json:"shadow_differs,omitempty"`
	FlagActuallyRead       bool   `json:"flag_actually_read,omitempty"`
}

// RouteTraceFilter scopes ListRouteTraces queries.
// Pointer-containing fields precede scalar fields for GC efficiency.
type RouteTraceFilter struct {
	DecisionID        string `json:"decision_id,omitempty"`
	SwarmID           string `json:"swarm_id,omitempty"`
	TaskName          string `json:"task_name,omitempty"`
	MemberName        string `json:"member_name,omitempty"`
	EntryPoint        string `json:"entry_point,omitempty"`
	BaselineModel     string `json:"baseline_model,omitempty"`
	ShadowModel       string `json:"shadow_model,omitempty"`
	ExperimentID      string `json:"experiment_id,omitempty"`
	OutcomeStatus     string `json:"outcome_status,omitempty"`
	SinceNs           int64  `json:"since_ns,omitempty"`
	UntilNs           int64  `json:"until_ns,omitempty"`
	Limit             int    `json:"limit,omitempty"`
	ShadowDiffersOnly bool   `json:"shadow_differs_only,omitempty"`
}

// Quota429Event records an individual HTTP 429 rate-limit event in jev_quota_429_events.
// Pointer-containing fields precede scalar fields for GC efficiency.
type Quota429Event struct {
	BucketID    string  `json:"bucket_id"`
	Family      string  `json:"family,omitempty"`
	SwarmID     string  `json:"swarm_id,omitempty"`
	TaskName    string  `json:"task_name,omitempty"`
	MemberName  string  `json:"member_name,omitempty"`
	ModelID     string  `json:"model_id,omitempty"`
	BucketPct   float64 `json:"bucket_pct"`
	ID          int64   `json:"id"`
	CreatedAtNs int64   `json:"created_at_ns"`
}

// Quota429Filter scopes ListQuota429Events queries.
// Pointer-containing fields precede scalar fields for GC efficiency.
type Quota429Filter struct {
	BucketID string `json:"bucket_id,omitempty"`
	Family   string `json:"family,omitempty"`
	SwarmID  string `json:"swarm_id,omitempty"`
	ModelID  string `json:"model_id,omitempty"`
	SinceNs  int64  `json:"since_ns,omitempty"`
	UntilNs  int64  `json:"until_ns,omitempty"`
	Limit    int    `json:"limit,omitempty"`
}

// QuotaTelemetryStoreStats returns atomic operational counters for quota telemetry persistence.
func (s *Store) QuotaTelemetryStoreStats() QuotaTelemetryStoreStats {
	if s == nil {
		return QuotaTelemetryStoreStats{}
	}
	if v, ok := quotaTelemetryWriteErrors.Load(storeCounterKey(s)); ok {
		return QuotaTelemetryStoreStats{WriteErrors: v.(*atomic.Uint64).Load()}
	}
	return QuotaTelemetryStoreStats{}
}

// encodeUint64ToInt64 losslessly packs all 2^64 uint64 bit patterns into SQLite's
// signed 64-bit INTEGER type (values in [0, math.MaxInt64] are stored verbatim;
// values >= 1<<63 map bijectively onto [math.MinInt64, -1]).
func encodeUint64ToInt64(v uint64) int64 {
	return int64(v)
}

// decodeInt64ToUint64 reverses encodeUint64ToInt64 losslessly across all 2^64 bit patterns.
func decodeInt64ToUint64(v int64) uint64 {
	return uint64(v)
}

func canonicalCycleEpochKey(cs QuotaCycleSummary) string {
	if ek := strings.TrimSpace(cs.EpochKey); ek != "" {
		return ek
	}
	scope := strings.TrimSpace(cs.ScopeKey)
	bucket := strings.TrimSpace(cs.BucketID)
	if cs.PrevResetAtNs > 0 {
		return fmt.Sprintf("%s|%s|%d", scope, bucket, cs.PrevResetAtNs)
	}
	if cs.CycleStartNs > 0 || cs.CycleEndNs > 0 {
		return fmt.Sprintf("%s|%s|%d:%d", scope, bucket, cs.CycleStartNs, cs.CycleEndNs)
	}
	return fmt.Sprintf("%s|%s|0", scope, bucket)
}

func (s *Store) withQuotaWriteTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	return retrySQLiteBusy(ctx, func() error {
		tx, err := s.writeDB.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		if err := fn(tx); err != nil {
			_ = tx.Rollback()
			return err
		}
		return tx.Commit()
	})
}

// RecordQuotaCycleSummaryIdempotent atomically checks jev_quota_cycle_cursors and
// jev_quota_cycle_summaries by (scope_key, bucket_id, epoch_key) and inserts cs
// at most once, updating the closed cursor atomically in the same transaction.
func (s *Store) RecordQuotaCycleSummaryIdempotent(ctx context.Context, cs QuotaCycleSummary) (bool, error) {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, false)
	if err != nil {
		return false, err
	}
	cs = normalizeQuotaCycleSummary(cs)
	if cs.BucketID == "" {
		return false, errors.New("decisions: quota cycle summary requires bucket_id")
	}
	cs.EpochKey = canonicalCycleEpochKey(cs)

	var inserted bool
	txErr := s.withQuotaWriteTx(ctx, func(tx *sql.Tx) error {
		inserted = false
		var (
			prevEpochKey string
			prevResetNs  int64
		)
		qErr := tx.QueryRowContext(ctx,
			`SELECT last_closed_epoch_key, last_closed_reset_ns FROM jev_quota_cycle_cursors WHERE scope_key = ? AND bucket_id = ?`,
			cs.ScopeKey, cs.BucketID,
		).Scan(&prevEpochKey, &prevResetNs)
		if qErr == nil {
			if prevEpochKey != "" && prevEpochKey == cs.EpochKey {
				return nil
			}
			if cs.PrevResetAtNs > 0 && prevResetNs > 0 && cs.PrevResetAtNs <= prevResetNs {
				return nil
			}
		} else if !errors.Is(qErr, sql.ErrNoRows) {
			return qErr
		}

		var dup int
		dupErr := tx.QueryRowContext(ctx,
			`SELECT 1 FROM jev_quota_cycle_summaries WHERE scope_key = ? AND bucket_id = ? AND epoch_key = ? LIMIT 1`,
			cs.ScopeKey, cs.BucketID, cs.EpochKey,
		).Scan(&dup)
		if dupErr == nil {
			return nil
		} else if !errors.Is(dupErr, sql.ErrNoRows) {
			return dupErr
		}

		const insertSummary = `INSERT INTO jev_quota_cycle_summaries (
			bucket_id, family, scope_key, cycle_start_ns, cycle_end_ns,
			prev_reset_at_ns, observed_rollover_ns, evidence_source, confidence, unit,
			capacity, coverage_pct, sample_age_sec, epoch_key, skipped_epochs,
			expired_unused_pct, reset_to_pct, minutes_at_or_below_soft, minutes_frozen, peak_5m_burn_pct,
			peak_1h_burn_pct, time_to_first_floor_hr, pace_area_error, sample_count,
			created_at_ns
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
		if _, err := tx.ExecContext(ctx, insertSummary,
			cs.BucketID, cs.Family, cs.ScopeKey, cs.CycleStartNs, cs.CycleEndNs,
			cs.PrevResetAtNs, cs.ObservedRolloverNs, cs.EvidenceSource, cs.Confidence, cs.Unit,
			cs.Capacity, cs.CoveragePct, cs.SampleAgeSec, cs.EpochKey, cs.SkippedEpochs,
			cs.ExpiredUnusedPct, cs.ResetToPct, cs.MinutesAtOrBelowSoft, cs.MinutesFrozen, cs.Peak5mBurnPct,
			cs.Peak1hBurnPct, cs.TimeToFirstFloorHr, cs.PaceAreaError, cs.SampleCount,
			cs.CreatedAtNs,
		); err != nil {
			return err
		}

		const upsertCursor = `INSERT INTO jev_quota_cycle_cursors (
			scope_key, bucket_id, last_closed_epoch_key, last_closed_reset_ns,
			last_reliable_rem_pct, last_reliable_reset_ns, last_provider_epoch,
			last_observed_ns, updated_at_ns
		) VALUES (?, ?, ?, ?, 0, 0, '', ?, ?)
		ON CONFLICT(scope_key, bucket_id) DO UPDATE SET
			last_closed_epoch_key = excluded.last_closed_epoch_key,
			last_closed_reset_ns = CASE
				WHEN excluded.last_closed_reset_ns > jev_quota_cycle_cursors.last_closed_reset_ns THEN excluded.last_closed_reset_ns
				ELSE jev_quota_cycle_cursors.last_closed_reset_ns
			END,
			last_observed_ns = CASE
				WHEN excluded.last_observed_ns > jev_quota_cycle_cursors.last_observed_ns THEN excluded.last_observed_ns
				ELSE jev_quota_cycle_cursors.last_observed_ns
			END,
			updated_at_ns = excluded.updated_at_ns`
		if _, err := tx.ExecContext(ctx, upsertCursor,
			cs.ScopeKey, cs.BucketID, cs.EpochKey, cs.PrevResetAtNs,
			cs.ObservedRolloverNs, cs.CreatedAtNs,
		); err != nil {
			return err
		}
		inserted = true
		return nil
	})
	if txErr != nil {
		s.recordQuotaTelemetryWriteErr()
		return false, fmt.Errorf("decisions: record quota cycle summary idempotent: %w", txErr)
	}
	if inserted {
		s.maybeMaintain(ctx)
	}
	return inserted, nil
}

// UpsertQuotaCycleCursor saves or updates the persistent window anchor / closed-epoch
// cursor for (scope_key, bucket_id).
func (s *Store) UpsertQuotaCycleCursor(ctx context.Context, cur QuotaCycleCursor) error {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, false)
	if err != nil {
		return err
	}
	cur.ScopeKey = strings.TrimSpace(cur.ScopeKey)
	cur.BucketID = strings.TrimSpace(cur.BucketID)
	if cur.BucketID == "" {
		return errors.New("decisions: quota cycle cursor requires bucket_id")
	}
	cur.LastClosedEpochKey = strings.TrimSpace(cur.LastClosedEpochKey)
	cur.LastProviderEpoch = strings.TrimSpace(cur.LastProviderEpoch)
	cur.LastReliableRemPct = sanitizeFiniteFloat(cur.LastReliableRemPct, 0)
	if cur.UpdatedAtNs <= 0 {
		cur.UpdatedAtNs = time.Now().UTC().UnixNano()
	}

	const q = `INSERT INTO jev_quota_cycle_cursors (
		scope_key, bucket_id, last_closed_epoch_key, last_closed_reset_ns,
		last_reliable_rem_pct, last_reliable_reset_ns, last_provider_epoch,
		last_observed_ns, updated_at_ns
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(scope_key, bucket_id) DO UPDATE SET
		last_closed_epoch_key = COALESCE(NULLIF(excluded.last_closed_epoch_key, ''), jev_quota_cycle_cursors.last_closed_epoch_key),
		last_closed_reset_ns = CASE
			WHEN excluded.last_closed_reset_ns > 0 THEN excluded.last_closed_reset_ns
			ELSE jev_quota_cycle_cursors.last_closed_reset_ns
		END,
		last_reliable_rem_pct = CASE
			WHEN excluded.last_reliable_reset_ns > 0 OR excluded.last_observed_ns > 0 OR excluded.last_closed_epoch_key = '' THEN excluded.last_reliable_rem_pct
			ELSE jev_quota_cycle_cursors.last_reliable_rem_pct
		END,
		last_reliable_reset_ns = CASE
			WHEN excluded.last_reliable_reset_ns > 0 THEN excluded.last_reliable_reset_ns
			ELSE jev_quota_cycle_cursors.last_reliable_reset_ns
		END,
		last_provider_epoch = COALESCE(NULLIF(excluded.last_provider_epoch, ''), jev_quota_cycle_cursors.last_provider_epoch),
		last_observed_ns = CASE
			WHEN excluded.last_observed_ns > 0 THEN excluded.last_observed_ns
			ELSE jev_quota_cycle_cursors.last_observed_ns
		END,
		updated_at_ns = excluded.updated_at_ns`
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, q,
			cur.ScopeKey, cur.BucketID, cur.LastClosedEpochKey, cur.LastClosedResetNs,
			cur.LastReliableRemPct, cur.LastReliableResetNs, cur.LastProviderEpoch,
			cur.LastObservedNs, cur.UpdatedAtNs,
		)
		return execErr
	}); err != nil {
		s.recordQuotaTelemetryWriteErr()
		return fmt.Errorf("decisions: upsert quota cycle cursor: %w", err)
	}
	s.maybeMaintain(ctx)
	return nil
}

// LoadQuotaCycleCursors returns saved cycle cursors, filtered by scopeKey when non-empty.
func (s *Store) LoadQuotaCycleCursors(ctx context.Context, scopeKey string) ([]QuotaCycleCursor, error) {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, true)
	if err != nil {
		return nil, err
	}
	var args []any
	q := `SELECT scope_key, bucket_id, last_closed_epoch_key, last_closed_reset_ns,
		last_reliable_rem_pct, last_reliable_reset_ns, last_provider_epoch,
		last_observed_ns, updated_at_ns
		FROM jev_quota_cycle_cursors`
	if sk := strings.TrimSpace(scopeKey); sk != "" {
		q += ` WHERE scope_key = ?`
		args = append(args, sk)
	}
	q += ` ORDER BY scope_key ASC, bucket_id ASC`

	var rows *sql.Rows
	if err := retrySQLiteBusy(ctx, func() error {
		var qErr error
		rows, qErr = s.readDB.QueryContext(ctx, q, args...)
		return qErr
	}); err != nil {
		return nil, fmt.Errorf("decisions: load quota cycle cursors: %w", err)
	}
	defer rows.Close()

	out := []QuotaCycleCursor{}
	for rows.Next() {
		var cur QuotaCycleCursor
		if err := rows.Scan(
			&cur.ScopeKey, &cur.BucketID, &cur.LastClosedEpochKey, &cur.LastClosedResetNs,
			&cur.LastReliableRemPct, &cur.LastReliableResetNs, &cur.LastProviderEpoch,
			&cur.LastObservedNs, &cur.UpdatedAtNs,
		); err != nil {
			return nil, err
		}
		out = append(out, cur)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate quota cycle cursors: %w", err)
	}
	return out, nil
}

// RecordUsageSegment inserts an immutable usage segment using INSERT OR IGNORE on segment_id.
func (s *Store) RecordUsageSegment(ctx context.Context, seg UsageSegment) error {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, false)
	if err != nil {
		return err
	}
	seg.SegmentID = strings.TrimSpace(seg.SegmentID)
	if seg.SegmentID == "" {
		return errors.New("decisions: usage segment requires segment_id")
	}
	if seg.SchemaVersion <= 0 {
		seg.SchemaVersion = 1
	}
	seg.ScopeKey = strings.TrimSpace(seg.ScopeKey)
	seg.SwarmID = strings.TrimSpace(seg.SwarmID)
	seg.TaskName = strings.TrimSpace(seg.TaskName)
	seg.MemberName = strings.TrimSpace(seg.MemberName)
	seg.RoleGroup = strings.TrimSpace(seg.RoleGroup)
	seg.ConvID = strings.TrimSpace(seg.ConvID)
	seg.ModelEnum = strings.TrimSpace(seg.ModelEnum)
	seg.ModelLabel = strings.TrimSpace(seg.ModelLabel)
	seg.BucketID = strings.TrimSpace(seg.BucketID)
	seg.Unit = strings.TrimSpace(seg.Unit)
	seg.CloseReason = strings.TrimSpace(seg.CloseReason)
	seg.InvalidityReason = strings.TrimSpace(seg.InvalidityReason)
	if seg.ModelCalls < 0 {
		seg.ModelCalls = 0
	}
	seg.WTUWeight = sanitizeNonNegFloat(seg.WTUWeight)
	seg.WTUEst = sanitizeNonNegFloat(seg.WTUEst)
	if seg.CreatedAtNs <= 0 {
		seg.CreatedAtNs = time.Now().UTC().UnixNano()
	}

	const q = `INSERT OR IGNORE INTO jev_quota_usage_segments (
		segment_id, schema_version, scope_key, swarm_id, task_name, member_name, role_group,
		conv_id, usage_epoch, attempt_gen, model_enum, model_label, bucket_id, unit,
		started_at_ns, ended_at_ns, close_reason, input_tokens, output_tokens, cache_read_tokens,
		model_calls, calls_valid, wtu_weight, wtu_est, wtu_valid, crosses_reset,
		invalidity_reason, created_at_ns
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, q,
			seg.SegmentID, seg.SchemaVersion, seg.ScopeKey, seg.SwarmID, seg.TaskName, seg.MemberName, seg.RoleGroup,
			seg.ConvID, seg.UsageEpoch, encodeUint64ToInt64(seg.AttemptGen), seg.ModelEnum, seg.ModelLabel, seg.BucketID, seg.Unit,
			seg.StartedAtNs, seg.EndedAtNs, seg.CloseReason,
			encodeUint64ToInt64(seg.InputTokens), encodeUint64ToInt64(seg.OutputTokens), encodeUint64ToInt64(seg.CacheReadTokens),
			seg.ModelCalls, boolToInt(seg.CallsValid), seg.WTUWeight, seg.WTUEst, boolToInt(seg.WTUValid), boolToInt(seg.CrossesReset),
			seg.InvalidityReason, seg.CreatedAtNs,
		)
		return execErr
	}); err != nil {
		s.recordQuotaTelemetryWriteErr()
		return fmt.Errorf("decisions: record usage segment: %w", err)
	}
	s.maybeMaintain(ctx)
	return nil
}

// ListUsageSegments returns usage segments matching filter, ordered newest first.
func (s *Store) ListUsageSegments(ctx context.Context, filter UsageSegmentFilter) ([]UsageSegment, error) {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, true)
	if err != nil {
		return nil, err
	}
	var (
		where []string
		args  []any
	)
	if v := strings.TrimSpace(filter.ScopeKey); v != "" {
		where, args = append(where, "scope_key = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.SwarmID); v != "" {
		where, args = append(where, "swarm_id = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.TaskName); v != "" {
		where, args = append(where, "task_name = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.MemberName); v != "" {
		where, args = append(where, "member_name = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.RoleGroup); v != "" {
		where, args = append(where, "role_group = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.ConvID); v != "" {
		where, args = append(where, "conv_id = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.BucketID); v != "" {
		where, args = append(where, "bucket_id = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.Unit); v != "" {
		where, args = append(where, "unit = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.CloseReason); v != "" {
		where, args = append(where, "close_reason = ?"), append(args, v)
	}
	if filter.SinceNs > 0 {
		where, args = append(where, "created_at_ns >= ?"), append(args, filter.SinceNs)
	}
	if filter.UntilNs > 0 {
		where, args = append(where, "created_at_ns <= ?"), append(args, filter.UntilNs)
	}
	q := `SELECT id, segment_id, schema_version, scope_key, swarm_id, task_name, member_name, role_group,
		conv_id, usage_epoch, attempt_gen, model_enum, model_label, bucket_id, unit,
		started_at_ns, ended_at_ns, close_reason, input_tokens, output_tokens, cache_read_tokens,
		model_calls, calls_valid, wtu_weight, wtu_est, wtu_valid, crosses_reset,
		invalidity_reason, created_at_ns
		FROM jev_quota_usage_segments`
	if len(where) > 0 {
		q += ` WHERE ` + strings.Join(where, " AND ")
	}
	q += ` ORDER BY created_at_ns DESC, id DESC`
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
		return nil, fmt.Errorf("decisions: list usage segments: %w", err)
	}
	defer rows.Close()

	out := []UsageSegment{}
	for rows.Next() {
		var (
			seg                                    UsageSegment
			attemptGen, inTok, outTok, cacheTok    int64
			callsValidInt, wtuValidInt, crossesInt int
		)
		if err := rows.Scan(
			&seg.ID, &seg.SegmentID, &seg.SchemaVersion, &seg.ScopeKey, &seg.SwarmID, &seg.TaskName, &seg.MemberName, &seg.RoleGroup,
			&seg.ConvID, &seg.UsageEpoch, &attemptGen, &seg.ModelEnum, &seg.ModelLabel, &seg.BucketID, &seg.Unit,
			&seg.StartedAtNs, &seg.EndedAtNs, &seg.CloseReason, &inTok, &outTok, &cacheTok,
			&seg.ModelCalls, &callsValidInt, &seg.WTUWeight, &seg.WTUEst, &wtuValidInt, &crossesInt,
			&seg.InvalidityReason, &seg.CreatedAtNs,
		); err != nil {
			return nil, err
		}
		seg.AttemptGen = decodeInt64ToUint64(attemptGen)
		seg.InputTokens = decodeInt64ToUint64(inTok)
		seg.OutputTokens = decodeInt64ToUint64(outTok)
		seg.CacheReadTokens = decodeInt64ToUint64(cacheTok)
		seg.CallsValid = callsValidInt != 0
		seg.WTUValid = wtuValidInt != 0
		seg.CrossesReset = crossesInt != 0
		out = append(out, seg)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate usage segments: %w", err)
	}
	return out, nil
}

// RecordRouteTrace inserts an immutable route decision trace into jev_quota_route_traces
// using INSERT OR IGNORE on decision_id.
func (s *Store) RecordRouteTrace(ctx context.Context, tr RouteTrace) error {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, false)
	if err != nil {
		return err
	}
	tr.DecisionID = strings.TrimSpace(tr.DecisionID)
	if tr.DecisionID == "" {
		return errors.New("decisions: route trace requires decision_id")
	}
	tr.SwarmID = strings.TrimSpace(tr.SwarmID)
	tr.TaskName = strings.TrimSpace(tr.TaskName)
	tr.MemberName = strings.TrimSpace(tr.MemberName)
	tr.EntryPoint = strings.TrimSpace(tr.EntryPoint)
	tr.Role = strings.TrimSpace(tr.Role)
	tr.DeclaredCostTier = strings.TrimSpace(tr.DeclaredCostTier)
	tr.EffectiveCostTier = strings.TrimSpace(tr.EffectiveCostTier)
	tr.PreArbiterProfile = strings.TrimSpace(tr.PreArbiterProfile)
	tr.PostArbiterProfile = strings.TrimSpace(tr.PostArbiterProfile)
	tr.PostRuleProfile = strings.TrimSpace(tr.PostRuleProfile)
	tr.RankFloorReason = strings.TrimSpace(tr.RankFloorReason)
	tr.CurrentModel = strings.TrimSpace(tr.CurrentModel)
	tr.BaselineModel = strings.TrimSpace(tr.BaselineModel)
	tr.BaselineBucket = strings.TrimSpace(tr.BaselineBucket)
	tr.BaselineOperator = strings.TrimSpace(tr.BaselineOperator)
	tr.ShadowModel = strings.TrimSpace(tr.ShadowModel)
	tr.ShadowBucket = strings.TrimSpace(tr.ShadowBucket)
	tr.ShadowReason = strings.TrimSpace(tr.ShadowReason)
	tr.EligibleCandidatesJSON = strings.TrimSpace(tr.EligibleCandidatesJSON)
	tr.RejectedCandidatesJSON = strings.TrimSpace(tr.RejectedCandidatesJSON)
	tr.BucketsJSON = strings.TrimSpace(tr.BucketsJSON)
	tr.ExperimentID = strings.TrimSpace(tr.ExperimentID)
	tr.AssignedArm = strings.TrimSpace(tr.AssignedArm)
	tr.RuntimeRev = strings.TrimSpace(tr.RuntimeRev)
	tr.ProfileSHA256 = strings.TrimSpace(tr.ProfileSHA256)
	tr.ScheduleSHA256 = strings.TrimSpace(tr.ScheduleSHA256)
	tr.SpecialistIDs = strings.TrimSpace(tr.SpecialistIDs)
	tr.ResolvedFlagsJSON = strings.TrimSpace(tr.ResolvedFlagsJSON)
	tr.FirstCallModel = strings.TrimSpace(tr.FirstCallModel)
	tr.FirstCallBucket = strings.TrimSpace(tr.FirstCallBucket)
	tr.OutcomeStatus = strings.TrimSpace(tr.OutcomeStatus)
	if tr.CreatedAtNs <= 0 {
		tr.CreatedAtNs = time.Now().UTC().UnixNano()
	}

	const q = `INSERT OR IGNORE INTO jev_quota_route_traces (
		decision_id, swarm_id, task_name, member_name, entry_point, provisional, role,
		declared_cost_tier, effective_cost_tier, member_rank, read_only, owned_paths_count, distinct_pkgs,
		generation, worker_width, graph_difficulty_prior, pre_arbiter_profile, post_arbiter_profile, post_rule_profile,
		effective_rank_floor, rank_floor_reason, current_model, baseline_model, baseline_bucket, baseline_operator,
		shadow_model, shadow_bucket, shadow_reason, shadow_differs,
		eligible_candidates_json, rejected_candidates_json, buckets_json,
		queue_ready, queue_blocked, queue_stalled, queue_ineligible,
		experiment_id, assigned_arm, flag_actually_read, runtime_rev, profile_sha256, schedule_sha256,
		specialist_ids, optimizer_seq, resolved_flags_json, first_call_model, first_call_bucket, outcome_status,
		created_at_ns
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, q,
			tr.DecisionID, tr.SwarmID, tr.TaskName, tr.MemberName, tr.EntryPoint, boolToInt(tr.Provisional), tr.Role,
			tr.DeclaredCostTier, tr.EffectiveCostTier, tr.MemberRank, boolToInt(tr.ReadOnly), tr.OwnedPathsCount, tr.DistinctPkgs,
			encodeUint64ToInt64(tr.Generation), tr.WorkerWidth, tr.GraphDifficultyPrior, tr.PreArbiterProfile, tr.PostArbiterProfile, tr.PostRuleProfile,
			tr.EffectiveRankFloor, tr.RankFloorReason, tr.CurrentModel, tr.BaselineModel, tr.BaselineBucket, tr.BaselineOperator,
			tr.ShadowModel, tr.ShadowBucket, tr.ShadowReason, boolToInt(tr.ShadowDiffers),
			tr.EligibleCandidatesJSON, tr.RejectedCandidatesJSON, tr.BucketsJSON,
			tr.QueueReady, tr.QueueBlocked, tr.QueueStalled, tr.QueueIneligible,
			tr.ExperimentID, tr.AssignedArm, boolToInt(tr.FlagActuallyRead), tr.RuntimeRev, tr.ProfileSHA256, tr.ScheduleSHA256,
			tr.SpecialistIDs, encodeUint64ToInt64(tr.OptimizerSeq), tr.ResolvedFlagsJSON, tr.FirstCallModel, tr.FirstCallBucket, tr.OutcomeStatus,
			tr.CreatedAtNs,
		)
		return execErr
	}); err != nil {
		s.recordQuotaTelemetryWriteErr()
		return fmt.Errorf("decisions: record route trace: %w", err)
	}
	s.maybeMaintain(ctx)
	return nil
}

// UpdateRouteTraceOutcome updates only the late-arriving execution outcome fields
// (first_call_model, first_call_bucket, outcome_status) on an existing RouteTrace,
// preserving previously recorded non-empty fields when an argument is empty.
func (s *Store) UpdateRouteTraceOutcome(ctx context.Context, decisionID, firstCallModel, firstCallBucket, outcomeStatus string) error {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, false)
	if err != nil {
		return err
	}
	decisionID = strings.TrimSpace(decisionID)
	if decisionID == "" {
		return errors.New("decisions: route trace outcome requires decision_id")
	}
	firstCallModel = strings.TrimSpace(firstCallModel)
	firstCallBucket = strings.TrimSpace(firstCallBucket)
	outcomeStatus = strings.TrimSpace(outcomeStatus)

	const q = `UPDATE jev_quota_route_traces
		SET first_call_model = COALESCE(NULLIF(?, ''), first_call_model),
		    first_call_bucket = COALESCE(NULLIF(?, ''), first_call_bucket),
		    outcome_status = COALESCE(NULLIF(?, ''), outcome_status)
		WHERE decision_id = ?`
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, q, firstCallModel, firstCallBucket, outcomeStatus, decisionID)
		return execErr
	}); err != nil {
		s.recordQuotaTelemetryWriteErr()
		return fmt.Errorf("decisions: update route trace outcome: %w", err)
	}
	s.maybeMaintain(ctx)
	return nil
}

// ListRouteTraces returns route traces matching filter, ordered newest first.
func (s *Store) ListRouteTraces(ctx context.Context, filter RouteTraceFilter) ([]RouteTrace, error) {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, true)
	if err != nil {
		return nil, err
	}
	var (
		where []string
		args  []any
	)
	if v := strings.TrimSpace(filter.DecisionID); v != "" {
		where, args = append(where, "decision_id = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.SwarmID); v != "" {
		where, args = append(where, "swarm_id = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.TaskName); v != "" {
		where, args = append(where, "task_name = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.MemberName); v != "" {
		where, args = append(where, "member_name = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.EntryPoint); v != "" {
		where, args = append(where, "entry_point = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.BaselineModel); v != "" {
		where, args = append(where, "baseline_model = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.ShadowModel); v != "" {
		where, args = append(where, "shadow_model = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.ExperimentID); v != "" {
		where, args = append(where, "experiment_id = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.OutcomeStatus); v != "" {
		where, args = append(where, "outcome_status = ?"), append(args, v)
	}
	if filter.ShadowDiffersOnly {
		where = append(where, "shadow_differs = 1")
	}
	if filter.SinceNs > 0 {
		where, args = append(where, "created_at_ns >= ?"), append(args, filter.SinceNs)
	}
	if filter.UntilNs > 0 {
		where, args = append(where, "created_at_ns <= ?"), append(args, filter.UntilNs)
	}

	q := `SELECT id, decision_id, swarm_id, task_name, member_name, entry_point, provisional, role,
		declared_cost_tier, effective_cost_tier, member_rank, read_only, owned_paths_count, distinct_pkgs,
		generation, worker_width, graph_difficulty_prior, pre_arbiter_profile, post_arbiter_profile, post_rule_profile,
		effective_rank_floor, rank_floor_reason, current_model, baseline_model, baseline_bucket, baseline_operator,
		shadow_model, shadow_bucket, shadow_reason, shadow_differs,
		eligible_candidates_json, rejected_candidates_json, buckets_json,
		queue_ready, queue_blocked, queue_stalled, queue_ineligible,
		experiment_id, assigned_arm, flag_actually_read, runtime_rev, profile_sha256, schedule_sha256,
		specialist_ids, optimizer_seq, resolved_flags_json, first_call_model, first_call_bucket, outcome_status,
		created_at_ns
		FROM jev_quota_route_traces`
	if len(where) > 0 {
		q += ` WHERE ` + strings.Join(where, " AND ")
	}
	q += ` ORDER BY created_at_ns DESC, id DESC`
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
		return nil, fmt.Errorf("decisions: list route traces: %w", err)
	}
	defer rows.Close()

	out := []RouteTrace{}
	for rows.Next() {
		var (
			tr                                           RouteTrace
			gen, optSeq                                  int64
			provInt, readOnlyInt, shadowDiffInt, flagInt int
		)
		if err := rows.Scan(
			&tr.ID, &tr.DecisionID, &tr.SwarmID, &tr.TaskName, &tr.MemberName, &tr.EntryPoint, &provInt, &tr.Role,
			&tr.DeclaredCostTier, &tr.EffectiveCostTier, &tr.MemberRank, &readOnlyInt, &tr.OwnedPathsCount, &tr.DistinctPkgs,
			&gen, &tr.WorkerWidth, &tr.GraphDifficultyPrior, &tr.PreArbiterProfile, &tr.PostArbiterProfile, &tr.PostRuleProfile,
			&tr.EffectiveRankFloor, &tr.RankFloorReason, &tr.CurrentModel, &tr.BaselineModel, &tr.BaselineBucket, &tr.BaselineOperator,
			&tr.ShadowModel, &tr.ShadowBucket, &tr.ShadowReason, &shadowDiffInt,
			&tr.EligibleCandidatesJSON, &tr.RejectedCandidatesJSON, &tr.BucketsJSON,
			&tr.QueueReady, &tr.QueueBlocked, &tr.QueueStalled, &tr.QueueIneligible,
			&tr.ExperimentID, &tr.AssignedArm, &flagInt, &tr.RuntimeRev, &tr.ProfileSHA256, &tr.ScheduleSHA256,
			&tr.SpecialistIDs, &optSeq, &tr.ResolvedFlagsJSON, &tr.FirstCallModel, &tr.FirstCallBucket, &tr.OutcomeStatus,
			&tr.CreatedAtNs,
		); err != nil {
			return nil, err
		}
		tr.Provisional = provInt != 0
		tr.ReadOnly = readOnlyInt != 0
		tr.ShadowDiffers = shadowDiffInt != 0
		tr.FlagActuallyRead = flagInt != 0
		tr.Generation = decodeInt64ToUint64(gen)
		tr.OptimizerSeq = decodeInt64ToUint64(optSeq)
		out = append(out, tr)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate route traces: %w", err)
	}
	return out, nil
}

// RecordQuota429Event appends an HTTP 429 rate-limit event to jev_quota_429_events.
func (s *Store) RecordQuota429Event(ctx context.Context, ev Quota429Event) error {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, false)
	if err != nil {
		return err
	}
	ev.BucketID = strings.TrimSpace(ev.BucketID)
	ev.Family = strings.TrimSpace(ev.Family)
	ev.SwarmID = strings.TrimSpace(ev.SwarmID)
	ev.TaskName = strings.TrimSpace(ev.TaskName)
	ev.MemberName = strings.TrimSpace(ev.MemberName)
	ev.ModelID = strings.TrimSpace(ev.ModelID)
	ev.BucketPct = sanitizeFiniteFloat(ev.BucketPct, -1)
	if ev.CreatedAtNs <= 0 {
		ev.CreatedAtNs = time.Now().UTC().UnixNano()
	}

	const q = `INSERT INTO jev_quota_429_events (
		bucket_id, family, bucket_pct, swarm_id, task_name, member_name, model_id, created_at_ns
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, q,
			ev.BucketID, ev.Family, ev.BucketPct, ev.SwarmID, ev.TaskName, ev.MemberName, ev.ModelID, ev.CreatedAtNs,
		)
		return execErr
	}); err != nil {
		s.recordQuotaTelemetryWriteErr()
		return fmt.Errorf("decisions: record quota 429 event: %w", err)
	}
	s.maybeMaintain(ctx)
	return nil
}

// ListQuota429Events returns HTTP 429 events matching filter, ordered newest first.
func (s *Store) ListQuota429Events(ctx context.Context, filter Quota429Filter) ([]Quota429Event, error) {
	ctx, err := s.prepareQuotaTelemetryOp(ctx, true)
	if err != nil {
		return nil, err
	}
	var (
		where []string
		args  []any
	)
	if v := strings.TrimSpace(filter.BucketID); v != "" {
		where, args = append(where, "bucket_id = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.Family); v != "" {
		where, args = append(where, "family = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.SwarmID); v != "" {
		where, args = append(where, "swarm_id = ?"), append(args, v)
	}
	if v := strings.TrimSpace(filter.ModelID); v != "" {
		where, args = append(where, "model_id = ?"), append(args, v)
	}
	if filter.SinceNs > 0 {
		where, args = append(where, "created_at_ns >= ?"), append(args, filter.SinceNs)
	}
	if filter.UntilNs > 0 {
		where, args = append(where, "created_at_ns <= ?"), append(args, filter.UntilNs)
	}

	q := `SELECT id, bucket_id, family, bucket_pct, swarm_id, task_name, member_name, model_id, created_at_ns
		FROM jev_quota_429_events`
	if len(where) > 0 {
		q += ` WHERE ` + strings.Join(where, " AND ")
	}
	q += ` ORDER BY created_at_ns DESC, id DESC`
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
		return nil, fmt.Errorf("decisions: list quota 429 events: %w", err)
	}
	defer rows.Close()

	out := []Quota429Event{}
	for rows.Next() {
		var ev Quota429Event
		if err := rows.Scan(
			&ev.ID, &ev.BucketID, &ev.Family, &ev.BucketPct, &ev.SwarmID, &ev.TaskName, &ev.MemberName, &ev.ModelID, &ev.CreatedAtNs,
		); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate quota 429 events: %w", err)
	}
	return out, nil
}
