package decisions

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const experimentScheduleHistorySchema = `
CREATE TABLE IF NOT EXISTS jev_experiment_schedule_history (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	schedule_sha256 TEXT NOT NULL,
	prev_entry_sha256 TEXT NOT NULL,
	entry_sha256 TEXT NOT NULL,
	runtime_epoch INTEGER NOT NULL,
	applied_count INTEGER NOT NULL,
	snapshot_json TEXT NOT NULL,
	actor TEXT NOT NULL DEFAULT 'fari-schedule',
	applied_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_exp_sched_hist_sha ON jev_experiment_schedule_history(schedule_sha256, seq);
`

const (
	experimentScheduleGenesisHash  = "genesis"
	experimentScheduleHashDomainV1 = "nectere.exp.schedule.v1\x00"
	experimentScheduleDefaultActor = "fari-schedule"
	experimentScheduleSyncAction   = "schedule_sync"

	// ScheduleReplayMatch indicates the compiled Fari schedule SHA matches and
	// the replayed decision is consistent.
	ScheduleReplayMatch = "match"
	// ScheduleReplayChanged indicates the compiled Fari schedule SHA matches
	// but the evaluated state or treatment percentage differs from the recorded decision.
	ScheduleReplayChanged = "changed"
	// ScheduleReplayDifferentSource indicates the recorded schedule SHA does not
	// match the currently compiled Fari schedule source.
	ScheduleReplayDifferentSource = "different_source"
	// ScheduleReplayUnavailable indicates no recorded schedule SHA was supplied.
	ScheduleReplayUnavailable = "unavailable"
	// ScheduleReplayUnknown indicates the requested experiment ID is not defined
	// by the compiled Fari schedule or failed evaluation.
	ScheduleReplayUnknown = "unknown"
)

var (
	experimentScheduleSchemaReady sync.Map // map[string]struct{} keyed by fmt.Sprintf("%p|%s", writeDB, dbPath)

	// Canonical sorted IDs for all 7 experiments defined in experiment_schedule.fari.
	scheduledExperimentIDs = []string{
		"exp-3p-pace-envelope",
		"exp-3p-verifier-tiering",
		"exp-dual-google-verify-std",
		"exp-fari-candidate-emit",
		"exp-free-flash-precheck",
		"exp-gemini-call-balance",
		"exp-wtu-ver-rotate-2",
	}

	scheduledExperimentDescriptions = map[string]string{
		"exp-3p-verifier-tiering":    "Tier 3P anthropic verifier models by task cost_tier (trivial->google/opus-low, standard->opus-low, complex->opus-medium, critical/retry->opus-high)",
		"exp-wtu-ver-rotate-2":       "Rotate WTU-metered verifiers after 2 reviews or >=64k estimated context tokens",
		"exp-3p-pace-envelope":       "Shed non-critical 3P traffic when remaining quota falls below target pace envelope or 30m burn exceeds 2.5x sustainable pace",
		"exp-gemini-call-balance":    "Scale down Gemini cross-rung cascade penalties when secondary buckets have higher remaining call capacity",
		"exp-dual-google-verify-std": "Use two checkpoint-diverse Google verifiers for standard-tier cross-family verification (exclusive verification layer [0,100))",
		"exp-free-flash-precheck":    "Run non-3P flash verifier pre-check before waking 3P anthropic witness on gen-1 tasks",
		"exp-fari-candidate-emit":    "Scan worker-owned Go files for pure decision functions suitable for Fari 2 compilation",
	}
)

// ScheduledExperimentEntry represents one experiment evaluated from the compiled
// Fari 2 schedule at a specific timestamp.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ScheduledExperimentEntry struct {
	ExperimentID   string `json:"experiment_id"`
	FlagKey        string `json:"flag_key"`
	Layer          string `json:"layer"`
	LayerMode      string `json:"layer_mode"`
	State          string `json:"state"`
	PrimaryMetric  string `json:"primary_metric"`
	Reason         string `json:"reason"`
	ScheduleSHA256 string `json:"schedule_sha256"`
	Description    string `json:"description"`
	WindowStartSec uint64 `json:"window_start_sec"`
	WindowEndSec   uint64 `json:"window_end_sec"`
	TreatmentPct   int    `json:"treatment_pct"`
	BucketStart    int    `json:"bucket_start"`
	BucketEnd      int    `json:"bucket_end"`
}

// ExperimentScheduleHistoryEntry represents one row in the append-only,
// SHA-256 hash-chained jev_experiment_schedule_history audit table.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentScheduleHistoryEntry struct {
	ScheduleSHA256  string `json:"schedule_sha256"`
	PrevEntrySHA256 string `json:"prev_entry_sha256"`
	EntrySHA256     string `json:"entry_sha256"`
	SnapshotJSON    string `json:"snapshot_json"`
	Actor           string `json:"actor"`
	Seq             int64  `json:"seq"`
	RuntimeEpoch    int64  `json:"runtime_epoch"`
	AppliedAtNs     int64  `json:"applied_at_ns"`
	AppliedCount    int    `json:"applied_count"`
}

// ExperimentScheduleSyncResult summarizes one SyncExperimentScheduleFromFari run.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentScheduleSyncResult struct {
	ScheduleSHA256  string                     `json:"schedule_sha256"`
	EntrySHA256     string                     `json:"entry_sha256,omitempty"`
	Applied         []string                   `json:"applied,omitempty"`
	Skipped         []string                   `json:"skipped,omitempty"`
	Entries         []ScheduledExperimentEntry `json:"entries,omitempty"`
	HistorySeq      int64                      `json:"history_seq,omitempty"`
	RuntimeEpoch    int64                      `json:"runtime_epoch"`
	AppliedAtNs     int64                      `json:"applied_at_ns"`
	AppliedCount    int                        `json:"applied_count"`
	SkippedCount    int                        `json:"skipped_count"`
	HistoryAppended bool                       `json:"history_appended"`
}

// ExperimentScheduleSHA256 returns the lowercase hex SHA-256 digest of the Fari 2
// schedule source compiled into experiment_schedule_gen.go.
func ExperimentScheduleSHA256() string {
	return (ExperimentScheduleStateForResult{}).SourceSHA256()
}

// ScheduledExperimentIDs returns a fresh clone of the canonical sorted IDs of
// all experiments defined in the compiled Fari 2 schedule.
func ScheduledExperimentIDs() []string {
	return slices.Clone(scheduledExperimentIDs)
}

func unixSecNonNegative(t time.Time) uint64 {
	if t.IsZero() {
		t = time.Now().UTC()
	}
	sec := t.UTC().Unix()
	if sec < 0 {
		return 0
	}
	return uint64(sec)
}

func parseFariGrantInt(decision, id, ruling, val, reason string) (int, error) {
	if ruling != "grant" {
		return 0, fmt.Errorf("%w: %s denied for %q: %s", ErrExperimentNotFound, decision, id, reason)
	}
	n, err := strconv.Atoi(strings.TrimSpace(val))
	if err != nil {
		return 0, fmt.Errorf("decisions: %s invalid integer %q for %q: %w", decision, val, id, err)
	}
	return n, nil
}

func parseFariGrantUint64(decision, id, ruling, val, reason string) (uint64, error) {
	if ruling != "grant" {
		return 0, fmt.Errorf("%w: %s denied for %q: %s", ErrExperimentNotFound, decision, id, reason)
	}
	n, err := strconv.ParseUint(strings.TrimSpace(val), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("decisions: %s invalid uint64 %q for %q: %w", decision, val, id, err)
	}
	return n, nil
}

func parseFariGrantString(decision, id, ruling, val, reason string) (string, error) {
	if ruling != "grant" {
		return "", fmt.Errorf("%w: %s denied for %q: %s", ErrExperimentNotFound, decision, id, reason)
	}
	return strings.TrimSpace(val), nil
}

func evaluateScheduledExperimentAt(experimentID string, nowSec uint64) (ScheduledExperimentEntry, error) {
	id := strings.TrimSpace(experimentID)
	if id == "" {
		return ScheduledExperimentEntry{}, fmt.Errorf("%w: empty experiment_id", ErrExperimentNotFound)
	}

	stateRes, err := ExperimentScheduleStateFor(ExperimentScheduleStateForInput{ExperimentId: id, NowSec: nowSec})
	if err != nil {
		return ScheduledExperimentEntry{}, fmt.Errorf("decisions: state_for(%q): %w", id, err)
	}
	state, err := parseFariGrantString("state_for", id, stateRes.Ruling, stateRes.Value, stateRes.Reason)
	if err != nil {
		return ScheduledExperimentEntry{}, err
	}
	if !IsValidExperimentState(state) {
		return ScheduledExperimentEntry{}, fmt.Errorf("%w: schedule state_for(%q) returned invalid state %q", ErrInvalidExperiment, id, state)
	}

	pctRes, err := ExperimentSchedulePctFor(ExperimentSchedulePctForInput{ExperimentId: id, NowSec: nowSec})
	if err != nil {
		return ScheduledExperimentEntry{}, fmt.Errorf("decisions: pct_for(%q): %w", id, err)
	}
	pct, err := parseFariGrantInt("pct_for", id, pctRes.Ruling, pctRes.Value, pctRes.Reason)
	if err != nil {
		return ScheduledExperimentEntry{}, err
	}
	if pct < 0 || pct > 100 {
		return ScheduledExperimentEntry{}, fmt.Errorf("%w: schedule pct_for(%q) out of range: %d", ErrInvalidExperiment, id, pct)
	}

	winStartRes, err := ExperimentScheduleWindowStart(ExperimentScheduleWindowStartInput{ExperimentId: id})
	if err != nil {
		return ScheduledExperimentEntry{}, fmt.Errorf("decisions: window_start(%q): %w", id, err)
	}
	winStart, err := parseFariGrantUint64("window_start", id, winStartRes.Ruling, winStartRes.Value, winStartRes.Reason)
	if err != nil {
		return ScheduledExperimentEntry{}, err
	}

	winEndRes, err := ExperimentScheduleWindowEnd(ExperimentScheduleWindowEndInput{ExperimentId: id})
	if err != nil {
		return ScheduledExperimentEntry{}, fmt.Errorf("decisions: window_end(%q): %w", id, err)
	}
	winEnd, err := parseFariGrantUint64("window_end", id, winEndRes.Ruling, winEndRes.Value, winEndRes.Reason)
	if err != nil {
		return ScheduledExperimentEntry{}, err
	}

	flagRes, err := ExperimentScheduleFlagKeyFor(ExperimentScheduleFlagKeyForInput{ExperimentId: id})
	if err != nil {
		return ScheduledExperimentEntry{}, fmt.Errorf("decisions: flag_key_for(%q): %w", id, err)
	}
	flagKey, err := parseFariGrantString("flag_key_for", id, flagRes.Ruling, flagRes.Value, flagRes.Reason)
	if err != nil {
		return ScheduledExperimentEntry{}, err
	}

	layerRes, err := ExperimentScheduleLayerFor(ExperimentScheduleLayerForInput{ExperimentId: id})
	if err != nil {
		return ScheduledExperimentEntry{}, fmt.Errorf("decisions: layer_for(%q): %w", id, err)
	}
	layer, err := parseFariGrantString("layer_for", id, layerRes.Ruling, layerRes.Value, layerRes.Reason)
	if err != nil {
		return ScheduledExperimentEntry{}, err
	}

	modeRes, err := ExperimentScheduleLayerModeFor(ExperimentScheduleLayerModeForInput{ExperimentId: id})
	if err != nil {
		return ScheduledExperimentEntry{}, fmt.Errorf("decisions: layer_mode_for(%q): %w", id, err)
	}
	layerMode, err := parseFariGrantString("layer_mode_for", id, modeRes.Ruling, modeRes.Value, modeRes.Reason)
	if err != nil {
		return ScheduledExperimentEntry{}, err
	}
	if !IsValidLayerMode(layerMode) {
		return ScheduledExperimentEntry{}, fmt.Errorf("%w: schedule layer_mode_for(%q) returned invalid mode %q", ErrInvalidExperiment, id, layerMode)
	}

	bStartRes, err := ExperimentScheduleBucketStartFor(ExperimentScheduleBucketStartForInput{ExperimentId: id})
	if err != nil {
		return ScheduledExperimentEntry{}, fmt.Errorf("decisions: bucket_start_for(%q): %w", id, err)
	}
	bucketStart, err := parseFariGrantInt("bucket_start_for", id, bStartRes.Ruling, bStartRes.Value, bStartRes.Reason)
	if err != nil {
		return ScheduledExperimentEntry{}, err
	}

	bEndRes, err := ExperimentScheduleBucketEndFor(ExperimentScheduleBucketEndForInput{ExperimentId: id})
	if err != nil {
		return ScheduledExperimentEntry{}, fmt.Errorf("decisions: bucket_end_for(%q): %w", id, err)
	}
	bucketEnd, err := parseFariGrantInt("bucket_end_for", id, bEndRes.Ruling, bEndRes.Value, bEndRes.Reason)
	if err != nil {
		return ScheduledExperimentEntry{}, err
	}
	if bucketStart < 0 || bucketEnd > 100 || bucketStart > bucketEnd {
		return ScheduledExperimentEntry{}, fmt.Errorf("%w: schedule bucket range [%d, %d) invalid for %q", ErrInvalidExperiment, bucketStart, bucketEnd, id)
	}

	metricRes, err := ExperimentSchedulePrimaryMetricFor(ExperimentSchedulePrimaryMetricForInput{ExperimentId: id})
	if err != nil {
		return ScheduledExperimentEntry{}, fmt.Errorf("decisions: primary_metric_for(%q): %w", id, err)
	}
	primaryMetric, err := parseFariGrantString("primary_metric_for", id, metricRes.Ruling, metricRes.Value, metricRes.Reason)
	if err != nil {
		return ScheduledExperimentEntry{}, err
	}

	return ScheduledExperimentEntry{
		ExperimentID:   id,
		FlagKey:        flagKey,
		Layer:          layer,
		LayerMode:      layerMode,
		State:          state,
		PrimaryMetric:  primaryMetric,
		Reason:         stateRes.Reason,
		ScheduleSHA256: stateRes.SourceSHA256(),
		Description:    scheduledExperimentDescriptions[id],
		WindowStartSec: winStart,
		WindowEndSec:   winEnd,
		TreatmentPct:   pct,
		BucketStart:    bucketStart,
		BucketEnd:      bucketEnd,
	}, nil
}

// EvaluateExperimentSchedule evaluates every experiment declared in the compiled
// Fari 2 schedule at now (defaulting to time.Now().UTC() when zero).
func EvaluateExperimentSchedule(now time.Time) ([]ScheduledExperimentEntry, error) {
	nowSec := unixSecNonNegative(now)
	out := make([]ScheduledExperimentEntry, 0, len(scheduledExperimentIDs))
	for _, id := range scheduledExperimentIDs {
		entry, err := evaluateScheduledExperimentAt(id, nowSec)
		if err != nil {
			return nil, err
		}
		out = append(out, entry)
	}
	return out, nil
}

// ReplayExperimentSchedule deterministically replays a historical experiment
// schedule evaluation at nowSec against wantSHA256 without consulting SQLite or
// live state. Returns:
//   - "unavailable" when wantSHA256 is empty
//   - "different_source" when wantSHA256 != ExperimentScheduleSHA256()
//   - "unknown" (with a non-nil error) when experimentID is not in the schedule
//   - "match" with the evaluated ScheduledExperimentEntry otherwise
func ReplayExperimentSchedule(experimentID string, nowSec uint64, wantSHA256 string) (status string, entry ScheduledExperimentEntry, err error) {
	want := strings.TrimSpace(wantSHA256)
	if want == "" {
		return ScheduleReplayUnavailable, ScheduledExperimentEntry{}, nil
	}
	if want != ExperimentScheduleSHA256() {
		return ScheduleReplayDifferentSource, ScheduledExperimentEntry{}, nil
	}
	entry, err = evaluateScheduledExperimentAt(experimentID, nowSec)
	if err != nil {
		return ScheduleReplayUnknown, ScheduledExperimentEntry{}, err
	}
	return ScheduleReplayMatch, entry, nil
}

// ReplayExperimentScheduleDecision replays a historical experiment schedule
// decision at nowSec and verifies that the evaluated state and treatment
// percentage match wantState and wantPct, returning "changed" on mismatch.
func ReplayExperimentScheduleDecision(experimentID string, nowSec uint64, wantSHA256, wantState string, wantPct int) (status string, entry ScheduledExperimentEntry, err error) {
	status, entry, err = ReplayExperimentSchedule(experimentID, nowSec, wantSHA256)
	if err != nil || status != ScheduleReplayMatch {
		return status, entry, err
	}
	if entry.State != strings.ToLower(strings.TrimSpace(wantState)) || entry.TreatmentPct != wantPct {
		return ScheduleReplayChanged, entry, nil
	}
	return ScheduleReplayMatch, entry, nil
}

func computeScheduleHistoryEntrySHA256(prevEntrySHA256, scheduleSHA256, snapshotJSON string, appliedAtNs, runtimeEpoch int64) string {
	payload := experimentScheduleHashDomainV1 +
		prevEntrySHA256 + "\x00" +
		scheduleSHA256 + "\x00" +
		snapshotJSON + "\x00" +
		strconv.FormatInt(appliedAtNs, 10) + "\x00" +
		strconv.FormatInt(runtimeEpoch, 10)
	sum := sha256.Sum256([]byte(payload))
	return hex.EncodeToString(sum[:])
}

func (s *Store) ensureExperimentScheduleSchema(ctx context.Context) error {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key := fmt.Sprintf("%p|%s", s.writeDB, s.dbPath)
	if _, ok := experimentScheduleSchemaReady.Load(key); ok {
		return nil
	}
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, experimentScheduleHistorySchema)
		return execErr
	}); err != nil {
		return fmt.Errorf("decisions: init experiment schedule history schema: %w", err)
	}
	experimentScheduleSchemaReady.Store(key, struct{}{})
	return nil
}

func (s *Store) prepareExperimentScheduleOp(ctx context.Context, needRead bool) (context.Context, error) {
	if s == nil || s.closed.Load() || s.writeDB == nil || (needRead && s.readDB == nil) {
		return ctx, errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return ctx, s.ensureExperimentScheduleSchema(ctx)
}

func scanScheduleHistoryEntry(sc experimentRowScanner) (ExperimentScheduleHistoryEntry, error) {
	var e ExperimentScheduleHistoryEntry
	err := sc.Scan(
		&e.Seq, &e.ScheduleSHA256, &e.PrevEntrySHA256, &e.EntrySHA256,
		&e.RuntimeEpoch, &e.AppliedCount, &e.SnapshotJSON, &e.Actor, &e.AppliedAtNs,
	)
	return e, err
}

func isProtectedTerminalScheduleState(state ExperimentState) bool {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case ExperimentStateKilled, ExperimentStateRolledBack, ExperimentStateGraduated:
		return true
	default:
		return false
	}
}

func isProtectedManualScheduleState(state ExperimentState) bool {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case ExperimentStateBaking, ExperimentStateAwaitingGraduationApproval, ExperimentStatePaused:
		return true
	default:
		return false
	}
}

func experimentDiffersFromSchedule(existing ExperimentSpec, entry ScheduledExperimentEntry) bool {
	return existing.State != entry.State ||
		existing.TreatmentPct != entry.TreatmentPct ||
		existing.BucketStart != entry.BucketStart ||
		existing.BucketEnd != entry.BucketEnd ||
		existing.Layer != entry.Layer ||
		existing.LayerMode != entry.LayerMode ||
		existing.FlagKey != entry.FlagKey ||
		existing.PrimaryMetric != entry.PrimaryMetric
}

func upsertExperimentInTx(ctx context.Context, tx *sql.Tx, spec ExperimentSpec) error {
	cfgBytes, err := json.Marshal(spec.Config)
	if err != nil {
		return fmt.Errorf("decisions: marshal experiment config: %w", err)
	}
	const q = `INSERT INTO jev_experiments (
		` + experimentSelectCols + `
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(experiment_id) DO UPDATE SET
		flag_key=excluded.flag_key, layer=excluded.layer, layer_mode=excluded.layer_mode,
		salt=excluded.salt, bucket_start=excluded.bucket_start, bucket_end=excluded.bucket_end,
		treatment_pct=excluded.treatment_pct, state=excluded.state, description=excluded.description,
		owner=excluded.owner, primary_metric=excluded.primary_metric, config_json=excluded.config_json,
		runtime_epoch=excluded.runtime_epoch, bake_started_at_ns=excluded.bake_started_at_ns,
		last_transition_at_ns=excluded.last_transition_at_ns, updated_at_ns=excluded.updated_at_ns`
	_, err = tx.ExecContext(ctx, q,
		spec.ID, spec.FlagKey, spec.Layer, spec.LayerMode, spec.Salt,
		spec.BucketStart, spec.BucketEnd, spec.TreatmentPct,
		spec.State, spec.Description, spec.Owner, spec.PrimaryMetric,
		string(cfgBytes), spec.RuntimeEpoch,
		spec.BakeStartedAtNs, spec.LastTransitionAtNs, spec.CreatedAtNs, spec.UpdatedAtNs,
	)
	return err
}

// SyncExperimentScheduleFromFari evaluates the compiled Fari 2 experiment
// schedule at now, reconciles jev_experiments idempotently, records transition
// audit rows for existing experiment state/pct changes, and appends a
// SHA-256 hash-chained row to jev_experiment_schedule_history whenever any
// change was applied, the compiled schedule SHA changed, or force is true.
//
// When force is false:
//   - killed, rolled_back, and graduated experiments are never silently revived.
//   - baking, awaiting_graduation_approval, and paused experiments are preserved
//     while the latest history row already records the current schedule SHA.
//   - manually resumed running experiments, as well as the running percentage
//     and slice, survive an unchanged schedule SHA and unchanged scheduled window.
func (s *Store) SyncExperimentScheduleFromFari(ctx context.Context, now time.Time, force bool) (ExperimentScheduleSyncResult, error) {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return ExperimentScheduleSyncResult{}, errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if err := s.ensureExperimentSchema(ctx); err != nil {
		return ExperimentScheduleSyncResult{}, err
	}
	if err := s.ensureExperimentEvalSchema(ctx); err != nil {
		return ExperimentScheduleSyncResult{}, err
	}
	if err := s.ensureExperimentFeedSchema(ctx); err != nil {
		return ExperimentScheduleSyncResult{}, err
	}
	if err := s.ensureExperimentScheduleSchema(ctx); err != nil {
		return ExperimentScheduleSyncResult{}, err
	}

	entries, err := EvaluateExperimentSchedule(now)
	if err != nil {
		return ExperimentScheduleSyncResult{}, err
	}
	snapshotBytes, err := json.Marshal(entries)
	if err != nil {
		return ExperimentScheduleSyncResult{}, fmt.Errorf("decisions: marshal schedule snapshot: %w", err)
	}
	snapshotJSON := string(snapshotBytes)
	sha := ExperimentScheduleSHA256()
	shortSHA := sha
	if len(shortSHA) > 12 {
		shortSHA = shortSHA[:12]
	}
	transitionActor := experimentScheduleDefaultActor + ":" + shortSHA
	nowNs := now.UTC().UnixNano()

	// Apply non-occupying target states (e.g., draft) before occupying states
	// (e.g., running) so exclusive-layer handoffs under force=true never hit a
	// transient overlap conflict inside the transaction.
	ordered := make([]ScheduledExperimentEntry, 0, len(entries))
	for _, e := range entries {
		if !IsOccupyingExperimentState(e.State) {
			ordered = append(ordered, e)
		}
	}
	for _, e := range entries {
		if IsOccupyingExperimentState(e.State) {
			ordered = append(ordered, e)
		}
	}

	evalMetaBytes, _ := json.Marshal(map[string]any{
		"schedule_sha256": sha,
		"force":           force,
	})
	evalMetaJSON := string(evalMetaBytes)

	var result ExperimentScheduleSyncResult
	if err := s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		applied := []string{}
		skipped := []string{}

		var (
			hasHistory      bool
			lastScheduleSHA string
			prevEntrySHA    = experimentScheduleGenesisHash
		)
		var lastSeq int64
		var rowSchedSHA, rowEntrySHA, lastSnapshot string
		histErr := tx.QueryRowContext(ctx, `
			SELECT seq, schedule_sha256, entry_sha256, snapshot_json
			FROM jev_experiment_schedule_history
			ORDER BY seq DESC LIMIT 1
		`).Scan(&lastSeq, &rowSchedSHA, &rowEntrySHA, &lastSnapshot)
		if histErr == nil {
			hasHistory = true
			lastScheduleSHA = rowSchedSHA
			prevEntrySHA = rowEntrySHA
		} else if !errors.Is(histErr, sql.ErrNoRows) {
			return fmt.Errorf("decisions: read latest schedule history: %w", histErr)
		}

		epoch, err := currentRuntimeEpochNumTx(ctx, tx)
		if err != nil {
			return fmt.Errorf("decisions: read runtime epoch: %w", err)
		}

		var previous []ScheduledExperimentEntry
		if !force && hasHistory && lastScheduleSHA == sha {
			if err := json.Unmarshal([]byte(lastSnapshot), &previous); err != nil {
				return fmt.Errorf("decisions: decode latest schedule snapshot: %w", err)
			}
		}
		for _, entry := range ordered {
			existing, err := getExperimentTx(ctx, tx, entry.ExperimentID)
			if err != nil {
				return fmt.Errorf("decisions: lookup experiment %q: %w", entry.ExperimentID, err)
			}
			pol, pErr := getExperimentPolicyTx(ctx, tx, entry.ExperimentID)
			if pErr != nil {
				return fmt.Errorf("decisions: lookup experiment policy %q: %w", entry.ExperimentID, pErr)
			}
			if existing == nil {
				if pol != nil && pol.ManagedBy == ExperimentManagedByTatrix {
					skipped = append(skipped, entry.ExperimentID)
					continue
				}
				spec, err := normalizeAndValidateExperimentSpec(ExperimentSpec{
					ID:            entry.ExperimentID,
					FlagKey:       entry.FlagKey,
					Layer:         entry.Layer,
					LayerMode:     entry.LayerMode,
					BucketStart:   entry.BucketStart,
					BucketEnd:     entry.BucketEnd,
					TreatmentPct:  entry.TreatmentPct,
					State:         entry.State,
					Description:   entry.Description,
					Owner:         experimentScheduleDefaultActor,
					PrimaryMetric: entry.PrimaryMetric,
					RuntimeEpoch:  epoch,
					CreatedAtNs:   nowNs,
					UpdatedAtNs:   nowNs,
				})
				if err != nil {
					return err
				}
				if spec.State == ExperimentStateBaking {
					spec.BakeStartedAtNs = nowNs
				}
				if err := validateLayerConstraintsTx(ctx, tx, spec); err != nil {
					return err
				}
				if err := upsertExperimentInTx(ctx, tx, spec); err != nil {
					return fmt.Errorf("decisions: insert scheduled experiment %q: %w", entry.ExperimentID, err)
				}
				applied = append(applied, entry.ExperimentID)
				continue
			}

			if !experimentDiffersFromSchedule(*existing, entry) {
				continue
			}

			if pol != nil && pol.ManagedBy == ExperimentManagedByTatrix {
				skipped = append(skipped, entry.ExperimentID)
				continue
			}

			if !force {
				if isProtectedTerminalScheduleState(existing.State) {
					skipped = append(skipped, entry.ExperimentID)
					continue
				}
				// The schedule specifies initial state and traffic. Respect manual
				// resumes and subsequent ramp decisions until the source SHA or this
				// entry's scheduled window changes.
				if existing.State == ExperimentStateRunning && slices.Contains(previous, entry) {
					if entry.State == ExperimentStateRunning {
						entry.TreatmentPct = existing.TreatmentPct
						entry.BucketStart, entry.BucketEnd = existing.BucketStart, existing.BucketEnd
						if !experimentDiffersFromSchedule(*existing, entry) {
							continue
						}
					} else {
						skipped = append(skipped, entry.ExperimentID)
						continue
					}
				}
				if isProtectedManualScheduleState(existing.State) && hasHistory && lastScheduleSHA == sha {
					skipped = append(skipped, entry.ExperimentID)
					continue
				}
			}

			next := *existing
			next.FlagKey = entry.FlagKey
			next.Layer = entry.Layer
			next.LayerMode = entry.LayerMode
			next.BucketStart = entry.BucketStart
			next.BucketEnd = entry.BucketEnd
			next.TreatmentPct = entry.TreatmentPct
			next.State = entry.State
			next.PrimaryMetric = entry.PrimaryMetric
			if strings.TrimSpace(next.Description) == "" {
				next.Description = entry.Description
			}
			if strings.TrimSpace(next.Owner) == "" {
				next.Owner = experimentScheduleDefaultActor
			}

			norm, err := normalizeAndValidateExperimentSpec(next)
			if err != nil {
				return err
			}
			norm.CreatedAtNs = existing.CreatedAtNs
			if norm.RuntimeEpoch <= 0 {
				norm.RuntimeEpoch = epoch
			}
			if norm.State == ExperimentStateBaking && existing.State != ExperimentStateBaking {
				norm.BakeStartedAtNs = nowNs
			} else {
				norm.BakeStartedAtNs = existing.BakeStartedAtNs
			}
			nextUpdatedAtNs := nowNs
			if nextUpdatedAtNs <= existing.UpdatedAtNs {
				nextUpdatedAtNs = existing.UpdatedAtNs + 1
			}
			norm.UpdatedAtNs = nextUpdatedAtNs

			stateOrPctChanged := norm.State != existing.State || norm.TreatmentPct != existing.TreatmentPct
			if stateOrPctChanged {
				norm.LastTransitionAtNs = nowNs
			} else {
				norm.LastTransitionAtNs = existing.LastTransitionAtNs
			}

			if err := validateLayerConstraintsTx(ctx, tx, norm); err != nil {
				return err
			}
			if err := upsertExperimentInTx(ctx, tx, norm); err != nil {
				return fmt.Errorf("decisions: update scheduled experiment %q: %w", entry.ExperimentID, err)
			}
			if stateOrPctChanged {
				reason := entry.Reason
				if force {
					reason += " (force)"
				}
				if _, err := insertExperimentTransitionTx(ctx, tx, ExperimentTransition{
					ExperimentID:   norm.ID,
					Action:         experimentScheduleSyncAction,
					FromState:      existing.State,
					ToState:        norm.State,
					FromPct:        existing.TreatmentPct,
					ToPct:          norm.TreatmentPct,
					RuntimeEpoch:   epoch,
					Actor:          transitionActor,
					Reason:         reason,
					EvaluationJSON: evalMetaJSON,
					CreatedAtNs:    nowNs,
				}); err != nil {
					return fmt.Errorf("decisions: record schedule sync transition for %q: %w", norm.ID, err)
				}
			}
			applied = append(applied, entry.ExperimentID)
		}

		slices.Sort(applied)
		slices.Sort(skipped)

		res := ExperimentScheduleSyncResult{
			ScheduleSHA256: sha,
			Applied:        applied,
			Skipped:        skipped,
			Entries:        entries,
			RuntimeEpoch:   epoch,
			AppliedAtNs:    nowNs,
			AppliedCount:   len(applied),
			SkippedCount:   len(skipped),
		}

		shouldAppend := len(applied) > 0 || !hasHistory || lastScheduleSHA != sha || force
		if shouldAppend {
			entrySHA := computeScheduleHistoryEntrySHA256(prevEntrySHA, sha, snapshotJSON, nowNs, epoch)
			execRes, err := tx.ExecContext(ctx, `
				INSERT INTO jev_experiment_schedule_history (
					schedule_sha256, prev_entry_sha256, entry_sha256,
					runtime_epoch, applied_count, snapshot_json, actor, applied_at_ns
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
			`, sha, prevEntrySHA, entrySHA, epoch, len(applied), snapshotJSON, experimentScheduleDefaultActor, nowNs)
			if err != nil {
				return fmt.Errorf("decisions: append schedule history: %w", err)
			}
			seq, err := execRes.LastInsertId()
			if err != nil {
				return fmt.Errorf("decisions: read schedule history seq: %w", err)
			}
			res.HistorySeq = seq
			res.EntrySHA256 = entrySHA
			res.HistoryAppended = true
		}

		result = res
		return nil
	}); err != nil {
		return ExperimentScheduleSyncResult{}, err
	}

	if result.AppliedCount > 0 || result.HistoryAppended {
		s.maybeMaintain(ctx)
	}
	return result, nil
}

// ListExperimentScheduleHistory returns rows from jev_experiment_schedule_history
// ordered newest first (seq DESC). When limit <= 0, all rows are returned.
func (s *Store) ListExperimentScheduleHistory(ctx context.Context, limit int) ([]ExperimentScheduleHistoryEntry, error) {
	ctx, err := s.prepareExperimentScheduleOp(ctx, true)
	if err != nil {
		return nil, err
	}
	q := `SELECT seq, schedule_sha256, prev_entry_sha256, entry_sha256,
		runtime_epoch, applied_count, snapshot_json, actor, applied_at_ns
		FROM jev_experiment_schedule_history ORDER BY seq DESC`
	var args []any
	if limit > 0 {
		q += ` LIMIT ?`
		args = append(args, limit)
	}
	var rows *sql.Rows
	if err := retrySQLiteBusy(ctx, func() error {
		var qErr error
		rows, qErr = s.readDB.QueryContext(ctx, q, args...)
		return qErr
	}); err != nil {
		return nil, fmt.Errorf("decisions: list experiment schedule history: %w", err)
	}
	defer rows.Close()

	out := []ExperimentScheduleHistoryEntry{}
	for rows.Next() {
		entry, err := scanScheduleHistoryEntry(rows)
		if err != nil {
			return nil, fmt.Errorf("decisions: scan experiment schedule history: %w", err)
		}
		out = append(out, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate experiment schedule history: %w", err)
	}
	return out, nil
}

// VerifyExperimentScheduleHistory walks all rows of jev_experiment_schedule_history
// in seq ASC order, verifying both prev_entry_sha256 chain linkage (starting from
// "genesis") and each row's recomputed SHA-256 entry digest.
// Returns (true, 0, nil) when the history table is empty.
func (s *Store) VerifyExperimentScheduleHistory(ctx context.Context) (ok bool, count int, err error) {
	ctx, err = s.prepareExperimentScheduleOp(ctx, true)
	if err != nil {
		return false, 0, err
	}
	var rows *sql.Rows
	if err := retrySQLiteBusy(ctx, func() error {
		var qErr error
		rows, qErr = s.readDB.QueryContext(ctx, `
			SELECT seq, schedule_sha256, prev_entry_sha256, entry_sha256,
				runtime_epoch, applied_count, snapshot_json, actor, applied_at_ns
			FROM jev_experiment_schedule_history
			ORDER BY seq ASC
		`)
		return qErr
	}); err != nil {
		return false, 0, fmt.Errorf("decisions: verify experiment schedule history: %w", err)
	}
	defer rows.Close()

	expectedPrev := experimentScheduleGenesisHash
	for rows.Next() {
		entry, scanErr := scanScheduleHistoryEntry(rows)
		if scanErr != nil {
			return false, count, fmt.Errorf("decisions: scan schedule history for verify: %w", scanErr)
		}
		count++
		if entry.PrevEntrySHA256 != expectedPrev {
			return false, count, fmt.Errorf("decisions: schedule history chain break at seq %d: prev_entry_sha256=%q, want %q",
				entry.Seq, entry.PrevEntrySHA256, expectedPrev)
		}
		wantSHA := computeScheduleHistoryEntrySHA256(
			entry.PrevEntrySHA256,
			entry.ScheduleSHA256,
			entry.SnapshotJSON,
			entry.AppliedAtNs,
			entry.RuntimeEpoch,
		)
		if entry.EntrySHA256 != wantSHA {
			return false, count, fmt.Errorf("decisions: schedule history tamper detected at seq %d: entry_sha256=%q, want %q",
				entry.Seq, entry.EntrySHA256, wantSHA)
		}
		expectedPrev = entry.EntrySHA256
	}
	if err := rows.Err(); err != nil {
		return false, count, fmt.Errorf("decisions: iterate schedule history for verify: %w", err)
	}
	return true, count, nil
}

// SyncExperimentScheduleFromFari delegates to Store.SyncExperimentScheduleFromFari.
func (r *ExperimentRegistry) SyncExperimentScheduleFromFari(ctx context.Context, now time.Time, force bool) (ExperimentScheduleSyncResult, error) {
	st, err := r.requireStore()
	if err != nil {
		return ExperimentScheduleSyncResult{}, err
	}
	return st.SyncExperimentScheduleFromFari(ctx, now, force)
}

// ListExperimentScheduleHistory delegates to Store.ListExperimentScheduleHistory.
func (r *ExperimentRegistry) ListExperimentScheduleHistory(ctx context.Context, limit int) ([]ExperimentScheduleHistoryEntry, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.ListExperimentScheduleHistory(ctx, limit)
}

// VerifyExperimentScheduleHistory delegates to Store.VerifyExperimentScheduleHistory.
func (r *ExperimentRegistry) VerifyExperimentScheduleHistory(ctx context.Context) (bool, int, error) {
	st, err := r.requireStore()
	if err != nil {
		return false, 0, err
	}
	return st.VerifyExperimentScheduleHistory(ctx)
}
