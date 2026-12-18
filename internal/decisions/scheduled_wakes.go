package decisions

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const scheduledWakesSchema = `
CREATE TABLE IF NOT EXISTS jev_scheduled_wakes (
	schedule_id TEXT PRIMARY KEY,
	swarm_id TEXT NOT NULL,
	member_name TEXT NOT NULL DEFAULT 'coordinator',
	trigger_kind TEXT NOT NULL,
	trigger_expr TEXT NOT NULL DEFAULT '',
	bucket_id TEXT NOT NULL DEFAULT '*',
	action_kind TEXT NOT NULL DEFAULT 'wake_member',
	prompt TEXT NOT NULL DEFAULT '',
	always_wake INTEGER NOT NULL DEFAULT 0,
	apply_eval INTEGER NOT NULL DEFAULT 0,
	min_fari_candidates INTEGER NOT NULL DEFAULT 3,
	enabled INTEGER NOT NULL DEFAULT 1,
	next_fire_at_ns INTEGER NOT NULL DEFAULT 0,
	last_fired_at_ns INTEGER NOT NULL DEFAULT 0,
	last_fired_reset_at_ns INTEGER NOT NULL DEFAULT 0,
	fire_count INTEGER NOT NULL DEFAULT 0,
	last_status TEXT NOT NULL DEFAULT '',
	created_at_ns INTEGER NOT NULL,
	updated_at_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jev_sched_wakes_due ON jev_scheduled_wakes(enabled, trigger_kind, next_fire_at_ns);
CREATE INDEX IF NOT EXISTS idx_jev_sched_wakes_swarm ON jev_scheduled_wakes(swarm_id);

CREATE TABLE IF NOT EXISTS jev_scheduled_wake_fires (
	schedule_id TEXT NOT NULL,
	fire_key TEXT NOT NULL,
	fired_at_ns INTEGER NOT NULL,
	PRIMARY KEY (schedule_id, fire_key)
);
`

const scheduledWakeSelectCols = `schedule_id, swarm_id, member_name, trigger_kind, trigger_expr, bucket_id, action_kind, prompt, always_wake, apply_eval, min_fari_candidates, enabled, next_fire_at_ns, last_fired_at_ns, last_fired_reset_at_ns, fire_count, last_status, created_at_ns, updated_at_ns`

// Scheduled wake trigger kinds, action kinds, and defaults.
const (
	WakeTriggerOnceAt       = "once_at"
	WakeTriggerCron         = "cron"
	WakeTriggerOnQuotaReset = "on_quota_reset"

	WakeActionWakeMember             = "wake_member"
	WakeActionEvaluateAndRetrain     = "evaluate_and_retrain"
	WakeActionEvaluateRetrainAndWake = "evaluate_retrain_and_wake"

	DefaultWakeMemberName        = "coordinator"
	DefaultWakeBucketID          = "*"
	DefaultWakeMinFariCandidates = 3

	maxScheduledWakePromptBytes = 4096
	maxScheduledWakeStatusBytes = 1024
)

// Sentinel errors returned by scheduled wake operations.
var (
	ErrScheduledWakeNotFound = errors.New("decisions: scheduled wake not found")
	ErrInvalidScheduledWake  = errors.New("decisions: invalid scheduled wake")

	scheduledWakesSchemaReady sync.Map // map[string]struct{} keyed by fmt.Sprintf("%p|%s", writeDB, dbPath)
)

// ScheduledWake defines a durable scheduled swarm wake stored in jev_scheduled_wakes.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ScheduledWake struct {
	ScheduleID         string `json:"schedule_id"`
	SwarmID            string `json:"swarm_id"`
	MemberName         string `json:"member_name"`
	TriggerKind        string `json:"trigger_kind"`
	TriggerExpr        string `json:"trigger_expr,omitempty"`
	BucketID           string `json:"bucket_id,omitempty"`
	ActionKind         string `json:"action_kind"`
	Prompt             string `json:"prompt,omitempty"`
	LastStatus         string `json:"last_status,omitempty"`
	NextFireAtNs       int64  `json:"next_fire_at_ns,omitempty"`
	LastFiredAtNs      int64  `json:"last_fired_at_ns,omitempty"`
	LastFiredResetAtNs int64  `json:"last_fired_reset_at_ns,omitempty"`
	CreatedAtNs        int64  `json:"created_at_ns"`
	UpdatedAtNs        int64  `json:"updated_at_ns"`
	MinFariCandidates  int    `json:"min_fari_candidates"`
	FireCount          int    `json:"fire_count"`
	AlwaysWake         bool   `json:"always_wake"`
	ApplyEval          bool   `json:"apply_eval"`
	Enabled            bool   `json:"enabled"`
}

// IsValidWakeTriggerKind reports whether kind is a supported scheduled wake trigger.
func IsValidWakeTriggerKind(kind string) bool {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case WakeTriggerOnceAt, WakeTriggerCron, WakeTriggerOnQuotaReset:
		return true
	default:
		return false
	}
}

// IsValidWakeActionKind reports whether kind is a supported scheduled wake action.
func IsValidWakeActionKind(kind string) bool {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case WakeActionWakeMember, WakeActionEvaluateAndRetrain, WakeActionEvaluateRetrainAndWake:
		return true
	default:
		return false
	}
}

type cronSchedule struct {
	minMask   uint64
	hourMask  uint64
	domMask   uint64
	monthMask uint64
	dowMask   uint64
	domWild   bool
	dowWild   bool
}

func (c cronSchedule) dayMatch(day, weekday int) bool {
	domOK := (c.domMask & (uint64(1) << uint(day))) != 0
	dowOK := (c.dowMask & (uint64(1) << uint(weekday))) != 0
	if c.domWild && c.dowWild {
		return true
	}
	if c.domWild {
		return dowOK
	}
	if c.dowWild {
		return domOK
	}
	// Standard POSIX/Vixie cron semantics: when both dom and dow are restricted,
	// a day matches if either dom OR dow matches.
	return domOK || dowOK
}

func parseCronField(raw string, minVal, maxVal int, wrapSevenToZero bool) (uint64, error) {
	if raw == "" {
		return 0, errors.New("empty cron field")
	}
	var mask uint64
	parts := strings.Split(raw, ",")
	for _, part := range parts {
		if part == "" {
			return 0, fmt.Errorf("empty list item in %q", raw)
		}
		base := part
		step := 1
		hasStep := false
		if idx := strings.IndexByte(part, '/'); idx >= 0 {
			if strings.IndexByte(part[idx+1:], '/') >= 0 {
				return 0, fmt.Errorf("multiple '/' in %q", part)
			}
			stepStr := part[idx+1:]
			if stepStr == "" {
				return 0, fmt.Errorf("missing step in %q", part)
			}
			s, err := strconv.Atoi(stepStr)
			if err != nil || s <= 0 {
				return 0, fmt.Errorf("invalid step %q in %q", stepStr, part)
			}
			step = s
			base = part[:idx]
			hasStep = true
		}

		var start, end int
		switch {
		case base == "*":
			start, end = minVal, maxVal
		case strings.ContainsRune(base, '-'):
			dash := strings.IndexByte(base, '-')
			if strings.IndexByte(base[dash+1:], '-') >= 0 {
				return 0, fmt.Errorf("invalid range %q", base)
			}
			a, errA := strconv.Atoi(base[:dash])
			b, errB := strconv.Atoi(base[dash+1:])
			if errA != nil || errB != nil {
				return 0, fmt.Errorf("non-numeric range %q", base)
			}
			if a < minVal || a > maxVal || b < minVal || b > maxVal || a > b {
				return 0, fmt.Errorf("range %q out of bounds [%d..%d]", base, minVal, maxVal)
			}
			start, end = a, b
		default:
			v, err := strconv.Atoi(base)
			if err != nil {
				return 0, fmt.Errorf("non-numeric value %q", base)
			}
			if v < minVal || v > maxVal {
				return 0, fmt.Errorf("value %d out of bounds [%d..%d]", v, minVal, maxVal)
			}
			start = v
			if hasStep {
				end = maxVal
			} else {
				end = v
			}
		}

		for v := start; v <= end; v += step {
			bit := v
			if wrapSevenToZero && bit == 7 {
				bit = 0
			}
			mask |= uint64(1) << uint(bit)
		}
	}
	if mask == 0 {
		return 0, fmt.Errorf("cron field %q matches no values", raw)
	}
	return mask, nil
}

func parseCronExpr(expr string) (cronSchedule, error) {
	fields := strings.Fields(strings.TrimSpace(expr))
	if len(fields) != 5 {
		return cronSchedule{}, fmt.Errorf("expected 5 cron fields (min hour dom month dow), got %d", len(fields))
	}
	minMask, err := parseCronField(fields[0], 0, 59, false)
	if err != nil {
		return cronSchedule{}, fmt.Errorf("minute field: %w", err)
	}
	hourMask, err := parseCronField(fields[1], 0, 23, false)
	if err != nil {
		return cronSchedule{}, fmt.Errorf("hour field: %w", err)
	}
	domMask, err := parseCronField(fields[2], 1, 31, false)
	if err != nil {
		return cronSchedule{}, fmt.Errorf("day-of-month field: %w", err)
	}
	monthMask, err := parseCronField(fields[3], 1, 12, false)
	if err != nil {
		return cronSchedule{}, fmt.Errorf("month field: %w", err)
	}
	dowMask, err := parseCronField(fields[4], 0, 7, true)
	if err != nil {
		return cronSchedule{}, fmt.Errorf("day-of-week field: %w", err)
	}
	return cronSchedule{
		minMask:   minMask,
		hourMask:  hourMask,
		domMask:   domMask,
		monthMask: monthMask,
		dowMask:   dowMask,
		domWild:   fields[2] == "*",
		dowWild:   fields[4] == "*",
	}, nil
}

// ComputeNextCronTime parses a 5-field UTC cron expression ("min hour dom month dow")
// supporting '*', '*/n', 'a', 'a-b', 'a-b/n', 'a/n', and comma-separated lists
// (with dow 7 == 0 for Sunday), and returns the next matching UTC time strictly
// after `after` within a bounded 4-year horizon.
func ComputeNextCronTime(expr string, after time.Time) (time.Time, error) {
	sched, err := parseCronExpr(expr)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: invalid cron %q: %v", ErrInvalidScheduledWake, expr, err)
	}
	if after.IsZero() {
		after = time.Now().UTC()
	} else {
		after = after.UTC()
	}

	t := after.Truncate(time.Minute).Add(time.Minute)
	// Allow 4 years + 1 day so an exact 4-year leap-day rollover (Feb 29 -> next Feb 29)
	// succeeds while impossible dates (e.g. Feb 30, Apr 31) terminate quickly.
	limit := after.AddDate(4, 0, 1)

	for !t.After(limit) {
		if (sched.monthMask & (uint64(1) << uint(t.Month()))) == 0 {
			t = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if !sched.dayMatch(t.Day(), int(t.Weekday())) {
			t = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if (sched.hourMask & (uint64(1) << uint(t.Hour()))) == 0 {
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour()+1, 0, 0, 0, time.UTC)
			continue
		}
		if (sched.minMask & (uint64(1) << uint(t.Minute()))) == 0 {
			t = t.Add(time.Minute)
			continue
		}
		return t, nil
	}
	return time.Time{}, fmt.Errorf("%w: cron %q has no matching UTC time within 4 years", ErrInvalidScheduledWake, expr)
}

func (s *Store) ensureScheduledWakesSchema(ctx context.Context) error {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key := fmt.Sprintf("%p|%s", s.writeDB, s.dbPath)
	if _, ok := scheduledWakesSchemaReady.Load(key); ok {
		return nil
	}
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := s.writeDB.ExecContext(ctx, scheduledWakesSchema)
		return execErr
	}); err != nil {
		return fmt.Errorf("decisions: init jev_scheduled_wakes schema: %w", err)
	}
	scheduledWakesSchemaReady.Store(key, struct{}{})
	return nil
}

func (s *Store) prepareScheduledWakesOp(ctx context.Context, needRead bool) (context.Context, error) {
	if s == nil || s.closed.Load() || s.writeDB == nil || (needRead && s.readDB == nil) {
		return ctx, errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return ctx, s.ensureScheduledWakesSchema(ctx)
}

func (s *Store) withScheduledWakesWriteTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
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

func truncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}

func newScheduledWakeID() string {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Sprintf("swk-%d", time.Now().UTC().UnixNano())
	}
	return "swk-" + hex.EncodeToString(raw[:])
}

func scanScheduledWake(sc experimentRowScanner) (ScheduledWake, error) {
	var (
		w                                 ScheduledWake
		alwaysInt, applyEvalInt, enablInt int
	)
	if err := sc.Scan(
		&w.ScheduleID, &w.SwarmID, &w.MemberName, &w.TriggerKind, &w.TriggerExpr, &w.BucketID,
		&w.ActionKind, &w.Prompt, &alwaysInt, &applyEvalInt, &w.MinFariCandidates, &enablInt,
		&w.NextFireAtNs, &w.LastFiredAtNs, &w.LastFiredResetAtNs, &w.FireCount, &w.LastStatus,
		&w.CreatedAtNs, &w.UpdatedAtNs,
	); err != nil {
		return ScheduledWake{}, err
	}
	w.AlwaysWake = alwaysInt != 0
	w.ApplyEval = applyEvalInt != 0
	w.Enabled = enablInt != 0
	return w, nil
}

func getScheduledWakeTx(ctx context.Context, tx *sql.Tx, scheduleID string) (*ScheduledWake, error) {
	w, err := scanScheduledWake(tx.QueryRowContext(ctx,
		`SELECT `+scheduledWakeSelectCols+` FROM jev_scheduled_wakes WHERE schedule_id = ?`, scheduleID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &w, nil
}

func normalizeNewScheduledWake(in ScheduledWake, now time.Time) (ScheduledWake, error) {
	out := in
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	if strings.TrimSpace(out.ScheduleID) == "" {
		out.ScheduleID = newScheduledWakeID()
	} else {
		cleanID, err := ValidateOptionalExperimentID(out.ScheduleID)
		if err != nil {
			return ScheduledWake{}, fmt.Errorf("%w: schedule_id %s", ErrInvalidScheduledWake, err.Error())
		}
		out.ScheduleID = cleanID
	}

	swarmID, err := ValidateOptionalExperimentID(out.SwarmID)
	if err != nil || swarmID == "" {
		if err != nil {
			return ScheduledWake{}, fmt.Errorf("%w: swarm_id %s", ErrInvalidScheduledWake, err.Error())
		}
		return ScheduledWake{}, fmt.Errorf("%w: swarm_id is required", ErrInvalidScheduledWake)
	}
	out.SwarmID = swarmID

	if strings.TrimSpace(out.MemberName) == "" {
		out.MemberName = DefaultWakeMemberName
	} else {
		member, err := ValidateOptionalExperimentID(out.MemberName)
		if err != nil {
			return ScheduledWake{}, fmt.Errorf("%w: member_name %s", ErrInvalidScheduledWake, err.Error())
		}
		out.MemberName = member
	}

	out.TriggerKind = strings.ToLower(strings.TrimSpace(out.TriggerKind))
	if !IsValidWakeTriggerKind(out.TriggerKind) {
		return ScheduledWake{}, fmt.Errorf("%w: invalid trigger_kind %q", ErrInvalidScheduledWake, in.TriggerKind)
	}

	out.ActionKind = strings.ToLower(strings.TrimSpace(out.ActionKind))
	if out.ActionKind == "" {
		out.ActionKind = WakeActionWakeMember
	}
	if !IsValidWakeActionKind(out.ActionKind) {
		return ScheduledWake{}, fmt.Errorf("%w: invalid action_kind %q", ErrInvalidScheduledWake, in.ActionKind)
	}

	out.TriggerExpr = strings.TrimSpace(out.TriggerExpr)
	out.BucketID = strings.TrimSpace(out.BucketID)
	if out.BucketID != "" {
		cleanBucket, err := ValidateOptionalExperimentID(out.BucketID)
		if err != nil {
			return ScheduledWake{}, fmt.Errorf("%w: bucket_id %s", ErrInvalidScheduledWake, err.Error())
		}
		out.BucketID = cleanBucket
	}

	out.Prompt = strings.TrimSpace(out.Prompt)
	if len(out.Prompt) > maxScheduledWakePromptBytes {
		return ScheduledWake{}, fmt.Errorf("%w: prompt exceeds %d bytes", ErrInvalidScheduledWake, maxScheduledWakePromptBytes)
	}
	if out.MinFariCandidates <= 0 {
		out.MinFariCandidates = DefaultWakeMinFariCandidates
	}

	switch out.TriggerKind {
	case WakeTriggerOnceAt:
		if out.TriggerExpr == "" {
			if out.NextFireAtNs <= 0 {
				return ScheduledWake{}, fmt.Errorf("%w: once_at requires RFC3339 trigger_expr or positive next_fire_at_ns", ErrInvalidScheduledWake)
			}
			out.TriggerExpr = time.Unix(0, out.NextFireAtNs).UTC().Format(time.RFC3339Nano)
		} else {
			parsed, err := time.Parse(time.RFC3339Nano, out.TriggerExpr)
			if err != nil {
				return ScheduledWake{}, fmt.Errorf("%w: invalid once_at RFC3339 trigger_expr %q: %v", ErrInvalidScheduledWake, out.TriggerExpr, err)
			}
			out.NextFireAtNs = parsed.UTC().UnixNano()
		}
		if out.BucketID == "" {
			out.BucketID = DefaultWakeBucketID
		}
	case WakeTriggerCron:
		if out.TriggerExpr == "" {
			return ScheduledWake{}, fmt.Errorf("%w: cron requires 5-field UTC trigger_expr", ErrInvalidScheduledWake)
		}
		nextFire, err := ComputeNextCronTime(out.TriggerExpr, now)
		if err != nil {
			return ScheduledWake{}, err
		}
		if out.NextFireAtNs <= 0 {
			out.NextFireAtNs = nextFire.UnixNano()
		}
		if out.BucketID == "" {
			out.BucketID = DefaultWakeBucketID
		}
	case WakeTriggerOnQuotaReset:
		if out.TriggerExpr != "" {
			return ScheduledWake{}, fmt.Errorf("%w: on_quota_reset must have empty trigger_expr (got %q)", ErrInvalidScheduledWake, out.TriggerExpr)
		}
		if out.BucketID == "" {
			out.BucketID = DefaultWakeBucketID
		}
		if out.NextFireAtNs < 0 {
			out.NextFireAtNs = 0
		}
	}

	nowNs := now.UnixNano()
	if out.CreatedAtNs <= 0 {
		out.CreatedAtNs = nowNs
	}
	if out.UpdatedAtNs <= 0 {
		out.UpdatedAtNs = out.CreatedAtNs
	}
	// Newly created scheduled wakes always start enabled; callers disable via DisableScheduledWake.
	out.Enabled = true
	out.LastStatus = strings.TrimSpace(out.LastStatus)
	return out, nil
}

// CreateScheduledWake validates, normalizes, and inserts a new scheduled wake
// into jev_scheduled_wakes. Newly created schedules always start enabled.
func (s *Store) CreateScheduledWake(ctx context.Context, w ScheduledWake) (ScheduledWake, error) {
	ctx, err := s.prepareScheduledWakesOp(ctx, false)
	if err != nil {
		return ScheduledWake{}, err
	}
	refNow := time.Now().UTC()
	if w.CreatedAtNs > 0 {
		refNow = time.Unix(0, w.CreatedAtNs).UTC()
	}
	norm, err := normalizeNewScheduledWake(w, refNow)
	if err != nil {
		return ScheduledWake{}, err
	}

	const q = `INSERT INTO jev_scheduled_wakes (
		` + scheduledWakeSelectCols + `
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`

	if err := s.withScheduledWakesWriteTx(ctx, func(tx *sql.Tx) error {
		_, execErr := tx.ExecContext(ctx, q,
			norm.ScheduleID, norm.SwarmID, norm.MemberName, norm.TriggerKind, norm.TriggerExpr,
			norm.BucketID, norm.ActionKind, norm.Prompt, boolToInt(norm.AlwaysWake), boolToInt(norm.ApplyEval),
			norm.MinFariCandidates, boolToInt(norm.Enabled), norm.NextFireAtNs, norm.LastFiredAtNs,
			norm.LastFiredResetAtNs, norm.FireCount, norm.LastStatus, norm.CreatedAtNs, norm.UpdatedAtNs,
		)
		return execErr
	}); err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "unique constraint") {
			return ScheduledWake{}, fmt.Errorf("%w: schedule_id %q already exists", ErrInvalidScheduledWake, norm.ScheduleID)
		}
		return ScheduledWake{}, fmt.Errorf("decisions: create scheduled wake: %w", err)
	}
	s.maybeMaintain(ctx)
	return norm, nil
}

// GetScheduledWake returns the scheduled wake matching scheduleID, or
// ErrScheduledWakeNotFound if no matching row exists.
func (s *Store) GetScheduledWake(ctx context.Context, scheduleID string) (ScheduledWake, error) {
	ctx, err := s.prepareScheduledWakesOp(ctx, true)
	if err != nil {
		return ScheduledWake{}, err
	}
	id := strings.TrimSpace(scheduleID)
	if id == "" {
		return ScheduledWake{}, ErrScheduledWakeNotFound
	}
	var out ScheduledWake
	if err := retrySQLiteBusy(ctx, func() error {
		w, scanErr := scanScheduledWake(s.readDB.QueryRowContext(ctx,
			`SELECT `+scheduledWakeSelectCols+` FROM jev_scheduled_wakes WHERE schedule_id = ?`, id))
		if scanErr != nil {
			return scanErr
		}
		out = w
		return nil
	}); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ScheduledWake{}, fmt.Errorf("%w: %s", ErrScheduledWakeNotFound, id)
		}
		return ScheduledWake{}, fmt.Errorf("decisions: get scheduled wake %q: %w", id, err)
	}
	return out, nil
}

// ListScheduledWakes returns scheduled wakes filtered by optional swarmID (empty
// matches all swarms) and enabledOnly, ordered by next_fire_at_ns ascending,
// created_at_ns ascending, and schedule_id ascending.
func (s *Store) ListScheduledWakes(ctx context.Context, swarmID string, enabledOnly bool) ([]ScheduledWake, error) {
	ctx, err := s.prepareScheduledWakesOp(ctx, true)
	if err != nil {
		return nil, err
	}
	var (
		where []string
		args  []any
	)
	if sid := strings.TrimSpace(swarmID); sid != "" {
		where = append(where, "swarm_id = ?")
		args = append(args, sid)
	}
	if enabledOnly {
		where = append(where, "enabled = 1")
	}
	q := `SELECT ` + scheduledWakeSelectCols + ` FROM jev_scheduled_wakes`
	if len(where) > 0 {
		q += ` WHERE ` + strings.Join(where, " AND ")
	}
	q += ` ORDER BY next_fire_at_ns ASC, created_at_ns ASC, schedule_id ASC`

	var rows *sql.Rows
	if err := retrySQLiteBusy(ctx, func() error {
		var qErr error
		rows, qErr = s.readDB.QueryContext(ctx, q, args...)
		return qErr
	}); err != nil {
		return nil, fmt.Errorf("decisions: list scheduled wakes: %w", err)
	}
	defer rows.Close()

	out := []ScheduledWake{}
	for rows.Next() {
		w, scanErr := scanScheduledWake(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, w)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("decisions: iterate scheduled wakes: %w", err)
	}
	return out, nil
}

// DeleteScheduledWake removes scheduleID from jev_scheduled_wakes and any
// associated dedup records from jev_scheduled_wake_fires.
func (s *Store) DeleteScheduledWake(ctx context.Context, scheduleID string) error {
	ctx, err := s.prepareScheduledWakesOp(ctx, false)
	if err != nil {
		return err
	}
	id := strings.TrimSpace(scheduleID)
	if id == "" {
		return ErrScheduledWakeNotFound
	}
	var deleted bool
	if err := s.withScheduledWakesWriteTx(ctx, func(tx *sql.Tx) error {
		deleted = false
		res, execErr := tx.ExecContext(ctx, `DELETE FROM jev_scheduled_wakes WHERE schedule_id = ?`, id)
		if execErr != nil {
			return execErr
		}
		n, _ := res.RowsAffected()
		if n == 0 {
			return fmt.Errorf("%w: %s", ErrScheduledWakeNotFound, id)
		}
		if _, execErr := tx.ExecContext(ctx, `DELETE FROM jev_scheduled_wake_fires WHERE schedule_id = ?`, id); execErr != nil {
			return execErr
		}
		deleted = true
		return nil
	}); err != nil {
		return err
	}
	if deleted {
		s.maybeMaintain(ctx)
	}
	return nil
}

// DisableScheduledWake sets enabled = 0 for scheduleID.
func (s *Store) DisableScheduledWake(ctx context.Context, scheduleID string) error {
	ctx, err := s.prepareScheduledWakesOp(ctx, false)
	if err != nil {
		return err
	}
	id := strings.TrimSpace(scheduleID)
	if id == "" {
		return ErrScheduledWakeNotFound
	}
	nowNs := time.Now().UTC().UnixNano()
	if err := s.withScheduledWakesWriteTx(ctx, func(tx *sql.Tx) error {
		res, execErr := tx.ExecContext(ctx, `
			UPDATE jev_scheduled_wakes SET enabled = 0, updated_at_ns = ? WHERE schedule_id = ?
		`, nowNs, id)
		if execErr != nil {
			return execErr
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return fmt.Errorf("%w: %s", ErrScheduledWakeNotFound, id)
		}
		return nil
	}); err != nil {
		return err
	}
	s.maybeMaintain(ctx)
	return nil
}

// UpdateScheduledWakeNextFire updates next_fire_at_ns for scheduleID.
func (s *Store) UpdateScheduledWakeNextFire(ctx context.Context, scheduleID string, nextFireAt time.Time) error {
	ctx, err := s.prepareScheduledWakesOp(ctx, false)
	if err != nil {
		return err
	}
	id := strings.TrimSpace(scheduleID)
	if id == "" {
		return ErrScheduledWakeNotFound
	}
	var nextNs int64
	if !nextFireAt.IsZero() {
		nextNs = nextFireAt.UTC().UnixNano()
	}
	nowNs := time.Now().UTC().UnixNano()
	if err := s.withScheduledWakesWriteTx(ctx, func(tx *sql.Tx) error {
		res, execErr := tx.ExecContext(ctx, `
			UPDATE jev_scheduled_wakes SET next_fire_at_ns = ?, updated_at_ns = ? WHERE schedule_id = ?
		`, nextNs, nowNs, id)
		if execErr != nil {
			return execErr
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return fmt.Errorf("%w: %s", ErrScheduledWakeNotFound, id)
		}
		return nil
	}); err != nil {
		return err
	}
	s.maybeMaintain(ctx)
	return nil
}

// ClaimDueWake atomically claims scheduleID for execution inside a single SQLite
// write transaction, preventing duplicate fires across concurrent goroutines or
// process restarts:
//   - Disabled schedules are rejected (claimed=false, err=nil).
//   - For on_quota_reset: rejects non-matching fireBucket when schedule bucket_id != "*";
//     when resetAtNs > 0, deduplicates via jev_scheduled_wake_fires on
//     (schedule_id, effectiveBucket + ":" + strconv.FormatInt(resetAtNs, 10)) so
//     wildcard "*" schedules fire once per (schedule_id, bucket_id, resetAtNs)
//     without blocking simultaneous resets of other buckets, and single-bucket
//     schedules also check last_fired_reset_at_ns == resetAtNs.
//   - For once_at: rejects when not yet due (now < next_fire_at_ns) or already
//     fired at >= next_fire_at_ns; automatically disables (enabled = 0) on claim.
//   - For cron: rejects when not yet due (now < next_fire_at_ns) or already
//     fired at >= next_fire_at_ns; advances next_fire_at_ns via ComputeNextCronTime.
//
// Every successful claim increments fire_count and updates last_fired_at_ns = now.UnixNano().
func (s *Store) ClaimDueWake(ctx context.Context, scheduleID string, now time.Time, resetAtNs int64, fireBucket string) (claimed bool, wake ScheduledWake, err error) {
	ctx, err = s.prepareScheduledWakesOp(ctx, false)
	if err != nil {
		return false, ScheduledWake{}, err
	}
	id := strings.TrimSpace(scheduleID)
	if id == "" {
		return false, ScheduledWake{}, ErrScheduledWakeNotFound
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	nowNs := now.UnixNano()
	fb := strings.TrimSpace(fireBucket)

	err = s.withScheduledWakesWriteTx(ctx, func(tx *sql.Tx) error {
		claimed = false
		wake = ScheduledWake{}

		cur, err := getScheduledWakeTx(ctx, tx, id)
		if err != nil {
			return err
		}
		if cur == nil {
			return fmt.Errorf("%w: %s", ErrScheduledWakeNotFound, id)
		}
		wake = *cur
		if !cur.Enabled {
			return nil
		}

		next := *cur
		switch cur.TriggerKind {
		case WakeTriggerOnQuotaReset:
			if cur.BucketID != DefaultWakeBucketID && fb != "" && fb != cur.BucketID {
				return nil
			}
			if resetAtNs > 0 {
				if cur.BucketID != DefaultWakeBucketID && cur.LastFiredResetAtNs == resetAtNs {
					return nil
				}
				effBucket := fb
				if effBucket == "" {
					effBucket = cur.BucketID
				}
				fireKey := effBucket + ":" + strconv.FormatInt(resetAtNs, 10)
				res, execErr := tx.ExecContext(ctx, `
					INSERT OR IGNORE INTO jev_scheduled_wake_fires (schedule_id, fire_key, fired_at_ns)
					VALUES (?, ?, ?)
				`, cur.ScheduleID, fireKey, nowNs)
				if execErr != nil {
					return execErr
				}
				if n, _ := res.RowsAffected(); n == 0 {
					return nil
				}
				next.LastFiredResetAtNs = resetAtNs
			}
		case WakeTriggerOnceAt:
			if cur.NextFireAtNs > 0 && nowNs < cur.NextFireAtNs {
				return nil
			}
			if cur.LastFiredAtNs > 0 && (cur.NextFireAtNs == 0 || cur.LastFiredAtNs >= cur.NextFireAtNs) {
				return nil
			}
			next.Enabled = false
		case WakeTriggerCron:
			if cur.NextFireAtNs > 0 && nowNs < cur.NextFireAtNs {
				return nil
			}
			if cur.LastFiredAtNs > 0 && cur.NextFireAtNs > 0 && cur.LastFiredAtNs >= cur.NextFireAtNs {
				return nil
			}
			nextFire, cronErr := ComputeNextCronTime(cur.TriggerExpr, now)
			if cronErr != nil {
				return cronErr
			}
			next.NextFireAtNs = nextFire.UnixNano()
		default:
			return fmt.Errorf("%w: unsupported trigger_kind %q", ErrInvalidScheduledWake, cur.TriggerKind)
		}

		next.FireCount = cur.FireCount + 1
		next.LastFiredAtNs = nowNs
		next.UpdatedAtNs = nowNs

		res, execErr := tx.ExecContext(ctx, `
			UPDATE jev_scheduled_wakes
			SET enabled = ?, next_fire_at_ns = ?, last_fired_at_ns = ?, last_fired_reset_at_ns = ?,
			    fire_count = ?, updated_at_ns = ?
			WHERE schedule_id = ? AND enabled = 1 AND fire_count = ?
		`, boolToInt(next.Enabled), next.NextFireAtNs, next.LastFiredAtNs, next.LastFiredResetAtNs,
			next.FireCount, next.UpdatedAtNs, cur.ScheduleID, cur.FireCount)
		if execErr != nil {
			return execErr
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return nil
		}
		claimed = true
		wake = next
		return nil
	})
	if err != nil {
		return false, ScheduledWake{}, err
	}
	if claimed {
		s.maybeMaintain(ctx)
	}
	return claimed, wake, nil
}

// RecordScheduledWakeOutcome persists the latest execution status string for
// scheduleID along with its updated timestamp.
func (s *Store) RecordScheduledWakeOutcome(ctx context.Context, scheduleID, status string, now time.Time) error {
	ctx, err := s.prepareScheduledWakesOp(ctx, false)
	if err != nil {
		return err
	}
	id := strings.TrimSpace(scheduleID)
	if id == "" {
		return ErrScheduledWakeNotFound
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	cleanStatus := truncateUTF8Bytes(strings.TrimSpace(status), maxScheduledWakeStatusBytes)
	nowNs := now.UnixNano()

	if err := s.withScheduledWakesWriteTx(ctx, func(tx *sql.Tx) error {
		res, execErr := tx.ExecContext(ctx, `
			UPDATE jev_scheduled_wakes SET last_status = ?, updated_at_ns = ? WHERE schedule_id = ?
		`, cleanStatus, nowNs, id)
		if execErr != nil {
			return execErr
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return fmt.Errorf("%w: %s", ErrScheduledWakeNotFound, id)
		}
		return nil
	}); err != nil {
		return err
	}
	s.maybeMaintain(ctx)
	return nil
}
