package decisions

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
)

const experimentFeedSchema = `
CREATE TABLE IF NOT EXISTS jev_experiment_completions (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	event_id TEXT NOT NULL UNIQUE,
	job_id TEXT NOT NULL,
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	source_kind TEXT NOT NULL,
	terminal_status TEXT NOT NULL,
	terminal_gen INTEGER NOT NULL DEFAULT 0,
	runtime_epoch INTEGER NOT NULL DEFAULT 1,
	runtime_revision TEXT NOT NULL DEFAULT '',
	cohort TEXT NOT NULL DEFAULT 'ordinary',
	primary_experiment_id TEXT NOT NULL DEFAULT '',
	primary_flag_key TEXT NOT NULL DEFAULT '',
	primary_arm TEXT NOT NULL DEFAULT '',
	experiment_ids_json TEXT NOT NULL DEFAULT '[]',
	arm_vector_json TEXT NOT NULL DEFAULT '{}',
	bucket_id TEXT NOT NULL DEFAULT '',
	model_id TEXT NOT NULL DEFAULT '',
	cost_tier TEXT NOT NULL DEFAULT '',
	unit_key TEXT NOT NULL DEFAULT '',
	trace_digest TEXT NOT NULL DEFAULT '',
	has_exposure INTEGER NOT NULL DEFAULT 0,
	exposure_pct INTEGER NOT NULL DEFAULT 0,
	accepted INTEGER NOT NULL DEFAULT 0,
	first_pass_accepted INTEGER NOT NULL DEFAULT 0,
	quality_score REAL NOT NULL DEFAULT 0,
	rework_count INTEGER NOT NULL DEFAULT 0,
	dissent_count INTEGER NOT NULL DEFAULT 0,
	escalation_count INTEGER NOT NULL DEFAULT 0,
	error_count INTEGER NOT NULL DEFAULT 0,
	duration_ms INTEGER NOT NULL DEFAULT 0,
	total_tokens INTEGER NOT NULL DEFAULT 0,
	input_tokens INTEGER NOT NULL DEFAULT 0,
	output_tokens INTEGER NOT NULL DEFAULT 0,
	peak_ctx_tokens INTEGER NOT NULL DEFAULT 0,
	cost_usd REAL NOT NULL DEFAULT 0,
	cost_valid INTEGER NOT NULL DEFAULT 0,
	wtu_consumed_est REAL NOT NULL DEFAULT 0,
	wtu_valid INTEGER NOT NULL DEFAULT 0,
	telemetry_complete INTEGER NOT NULL DEFAULT 1,
	planning_event INTEGER NOT NULL DEFAULT 1,
	missing_data_flags_json TEXT NOT NULL DEFAULT '[]',
	completed_at_ns INTEGER NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL,
	UNIQUE(job_id, terminal_gen)
);
CREATE INDEX IF NOT EXISTS idx_jev_exp_comp_source_seq ON jev_experiment_completions(source_kind, seq);
CREATE INDEX IF NOT EXISTS idx_jev_exp_comp_exp_seq ON jev_experiment_completions(primary_experiment_id, seq);

CREATE TABLE IF NOT EXISTS jev_experiment_feed_cursors (
	cursor_name TEXT PRIMARY KEY,
	last_seq INTEGER NOT NULL DEFAULT 0,
	updated_at_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS jev_experiment_gaps (
	gap_id TEXT PRIMARY KEY,
	job_id TEXT NOT NULL,
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	experiment_id TEXT NOT NULL DEFAULT '',
	stage TEXT NOT NULL,
	terminal_gen INTEGER NOT NULL DEFAULT 0,
	attempt_count INTEGER NOT NULL DEFAULT 1,
	resolved INTEGER NOT NULL DEFAULT 0,
	last_error TEXT NOT NULL DEFAULT '',
	payload_json TEXT NOT NULL DEFAULT '',
	created_at_ns INTEGER NOT NULL,
	updated_at_ns INTEGER NOT NULL,
	resolved_at_ns INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_jev_exp_gaps_open ON jev_experiment_gaps(resolved, experiment_id, updated_at_ns);
CREATE INDEX IF NOT EXISTS idx_jev_exp_gaps_job ON jev_experiment_gaps(resolved, job_id, terminal_gen);
CREATE INDEX IF NOT EXISTS idx_jev_exp_gaps_job_keyset ON jev_experiment_gaps(resolved, job_id, terminal_gen, gap_id);

CREATE TABLE IF NOT EXISTS jev_experiment_terminal_intents (
	intent_key TEXT PRIMARY KEY,
	job_id TEXT NOT NULL,
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	terminal_gen INTEGER NOT NULL DEFAULT 0,
	outcome TEXT NOT NULL DEFAULT '',
	experiment_ids_json TEXT NOT NULL DEFAULT '[]',
	payload_json TEXT NOT NULL DEFAULT '',
	acknowledged INTEGER NOT NULL DEFAULT 0,
	attempt_count INTEGER NOT NULL DEFAULT 0,
	last_error TEXT NOT NULL DEFAULT '',
	created_at_ns INTEGER NOT NULL,
	updated_at_ns INTEGER NOT NULL,
	acked_at_ns INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_jev_exp_intents_pending ON jev_experiment_terminal_intents(acknowledged, created_at_ns);
CREATE INDEX IF NOT EXISTS idx_jev_exp_intents_keyset ON jev_experiment_terminal_intents(acknowledged, created_at_ns, intent_key);
CREATE INDEX IF NOT EXISTS idx_jev_exp_intents_job ON jev_experiment_terminal_intents(job_id, terminal_gen);

CREATE TABLE IF NOT EXISTS jev_experiment_policies (
	experiment_id TEXT PRIMARY KEY,
	managed_by TEXT NOT NULL DEFAULT '',
	creator TEXT NOT NULL DEFAULT '',
	policy_rev TEXT NOT NULL DEFAULT '',
	allowed_source_kind TEXT NOT NULL DEFAULT '',
	rollout_stage TEXT NOT NULL DEFAULT '',
	outcome_classification TEXT NOT NULL DEFAULT '',
	expiry_reason TEXT NOT NULL DEFAULT '',
	rollout_stages_json TEXT NOT NULL DEFAULT '{}',
	max_trials INTEGER NOT NULL DEFAULT 0,
	max_cost_usd REAL NOT NULL DEFAULT 0,
	max_duration_sec INTEGER NOT NULL DEFAULT 0,
	auto_graduate_enabled INTEGER NOT NULL DEFAULT 0,
	updated_at_ns INTEGER NOT NULL
);
`

const experimentFeedUniqueTupleIndexSQL = `CREATE UNIQUE INDEX IF NOT EXISTS idx_jev_exp_comp_job_unique ON jev_experiment_completions(job_id, terminal_gen);`

const experimentCompletionSelectCols = `seq, event_id, job_id, swarm_id, task_name, source_kind, terminal_status, terminal_gen, runtime_epoch, runtime_revision, cohort, primary_experiment_id, primary_flag_key, primary_arm, experiment_ids_json, arm_vector_json, bucket_id, model_id, cost_tier, unit_key, trace_digest, has_exposure, exposure_pct, accepted, first_pass_accepted, quality_score, rework_count, dissent_count, escalation_count, error_count, duration_ms, total_tokens, input_tokens, output_tokens, peak_ctx_tokens, cost_usd, cost_valid, wtu_consumed_est, wtu_valid, telemetry_complete, planning_event, missing_data_flags_json, completed_at_ns, created_at_ns`

const experimentPolicySelectCols = `experiment_id, managed_by, creator, policy_rev, allowed_source_kind, rollout_stage, outcome_classification, expiry_reason, rollout_stages_json, max_trials, max_cost_usd, max_duration_sec, auto_graduate_enabled, updated_at_ns`

// Valid completion feed source_kind values, separating product outcomes from coding/eval/doc/self jobs.
const (
	CompletionSourceProduct    = "product"
	CompletionSourceCoding     = "coding"
	CompletionSourceEval       = "eval"
	CompletionSourceDoc        = "doc"
	CompletionSourceTatrixSelf = "tatrix_self"
)

// Management & outcome classification constants for bounded no-win expiry and Tatrix rollouts.
const (
	ExperimentManagedByTatrix = "tatrix"

	ExperimentOutcomeWin          = "win"
	ExperimentOutcomeHarm         = "harm"
	ExperimentOutcomeInconclusive = "inconclusive"

	ExperimentStageRegistration   = "registration"
	ExperimentStageTrafficRamp    = "traffic_ramp"
	ExperimentStageBakeGraduation = "bake_graduation"
	ExperimentStageCodeFold       = "code_fold"
	ExperimentStageFlagCleanup    = "flag_cleanup"
	ExperimentStageInconclusive   = "inconclusive"

	GapStageTrialWrite  = "trial_write"
	GapStageFeedPublish = "feed_publish"

	defaultFeedCursorName = "default"
	defaultFeedPageLimit  = 100
	maxFeedPageLimit      = 1000
	maxFeedRetryPayload   = 16384
)

var experimentFeedSchemaReady sync.Map // map[string]struct{} keyed by fmt.Sprintf("%p|%s", writeDB, dbPath)

// ErrUnrepairedTrialGap is returned when atomic completion publication is attempted
// while one or more open trial_write gaps for the same (job_id, terminal_gen) remain
// unrepaired or uncovered by the caller's repaired gap set.
var ErrUnrepairedTrialGap = errors.New("decisions: unrepaired trial gap blocks completion publication")

// ExperimentGapJobKey uniquely identifies one (job_id, terminal_gen) pair with open gaps
// for stable keyset pagination during startup and recovery replay.
type ExperimentGapJobKey struct {
	JobID       string `json:"job_id"`
	TerminalGen int    `json:"terminal_gen"`
}

// ExperimentCompletionEvent represents a single durable completion record in jev_experiment_completions.
// It contains structured identifiers, normalized outcomes, resource metrics, and missing-data flags only
// (zero raw user content). Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentCompletionEvent struct {
	ArmVector           map[string]string `json:"arm_vector,omitempty"`
	ExperimentIDs       []string          `json:"experiment_ids,omitempty"`
	MissingDataFlags    []string          `json:"missing_data_flags,omitempty"`
	EventID             string            `json:"event_id"`
	JobID               string            `json:"job_id"`
	SwarmID             string            `json:"swarm_id,omitempty"`
	TaskName            string            `json:"task_name,omitempty"`
	SourceKind          string            `json:"source_kind"`
	TerminalStatus      string            `json:"terminal_status"`
	RuntimeRevision     string            `json:"runtime_revision,omitempty"`
	Cohort              string            `json:"cohort,omitempty"`
	PrimaryExperimentID string            `json:"primary_experiment_id,omitempty"`
	PrimaryFlagKey      string            `json:"primary_flag_key,omitempty"`
	PrimaryArm          string            `json:"primary_arm,omitempty"`
	BucketID            string            `json:"bucket_id,omitempty"`
	ModelID             string            `json:"model_id,omitempty"`
	CostTier            string            `json:"cost_tier,omitempty"`
	UnitKey             string            `json:"unit_key,omitempty"`
	TraceDigest         string            `json:"trace_digest,omitempty"`
	Seq                 int64             `json:"seq"`
	RuntimeEpoch        int64             `json:"runtime_epoch"`
	DurationMs          int64             `json:"duration_ms"`
	TotalTokens         int64             `json:"total_tokens"`
	InputTokens         int64             `json:"input_tokens"`
	OutputTokens        int64             `json:"output_tokens"`
	PeakCtxTokens       int64             `json:"peak_ctx_tokens"`
	CompletedAtNs       int64             `json:"completed_at_ns,omitempty"`
	CreatedAtNs         int64             `json:"created_at_ns"`
	CostUSD             float64           `json:"cost_usd"`
	WTUConsumedEst      float64           `json:"wtu_consumed_est"`
	QualityScore        float64           `json:"quality_score"`
	TerminalGen         int               `json:"terminal_gen"`
	ExposurePct         int               `json:"exposure_pct"`
	ReworkCount         int               `json:"rework_count"`
	DissentCount        int               `json:"dissent_count"`
	EscalationCount     int               `json:"escalation_count"`
	ErrorCount          int               `json:"error_count"`
	HasExposure         bool              `json:"has_exposure"`
	Accepted            bool              `json:"accepted"`
	FirstPassAccepted   bool              `json:"first_pass_accepted"`
	CostValid           bool              `json:"cost_valid"`
	WTUValid            bool              `json:"wtu_valid"`
	TelemetryComplete   bool              `json:"telemetry_complete"`
	PlanningEvent       bool              `json:"planning_event"`
}

// ExperimentCompletionFilter scopes completion feed replay queries.
type ExperimentCompletionFilter struct {
	SourceKind   string `json:"source_kind,omitempty"`
	ExperimentID string `json:"experiment_id,omitempty"`
	CursorName   string `json:"cursor_name,omitempty"`
	SinceSeq     int64  `json:"since_seq,omitempty"`
	Limit        int    `json:"limit,omitempty"`
	UseCursor    bool   `json:"use_cursor,omitempty"`
}

// ExperimentCompletionFeedPage returns ordered completion events with replay cursor and gap state.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentCompletionFeedPage struct {
	Events     []ExperimentCompletionEvent `json:"events"`
	CursorName string                      `json:"cursor_name,omitempty"`
	SourceKind string                      `json:"source_kind,omitempty"`
	SinceSeq   int64                       `json:"since_seq"`
	NextSeq    int64                       `json:"next_seq"`
	LatestSeq  int64                       `json:"latest_seq"`
	CursorSeq  int64                       `json:"cursor_seq"`
	OpenGaps   int                         `json:"open_gaps"`
}

// ExperimentFeedGap captures a retained partial-write failure or missing telemetry record for retry.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentFeedGap struct {
	GapID        string `json:"gap_id"`
	JobID        string `json:"job_id"`
	SwarmID      string `json:"swarm_id,omitempty"`
	TaskName     string `json:"task_name,omitempty"`
	ExperimentID string `json:"experiment_id,omitempty"`
	Stage        string `json:"stage"`
	LastError    string `json:"last_error,omitempty"`
	PayloadJSON  string `json:"payload_json,omitempty"`
	CreatedAtNs  int64  `json:"created_at_ns"`
	UpdatedAtNs  int64  `json:"updated_at_ns"`
	ResolvedAtNs int64  `json:"resolved_at_ns,omitempty"`
	TerminalGen  int    `json:"terminal_gen"`
	AttemptCount int    `json:"attempt_count"`
	Resolved     bool   `json:"resolved"`
}

// ExperimentTerminalIntent persists a replayable terminal job intent keyed by
// (job_id, terminal_gen) before best-effort asynchronous notification so saturated
// queues or crashes never lose completion events.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentTerminalIntent struct {
	ExperimentIDs []string `json:"experiment_ids,omitempty"`
	IntentKey     string   `json:"intent_key"`
	JobID         string   `json:"job_id"`
	SwarmID       string   `json:"swarm_id,omitempty"`
	TaskName      string   `json:"task_name,omitempty"`
	Outcome       string   `json:"outcome,omitempty"`
	LastError     string   `json:"last_error,omitempty"`
	PayloadJSON   string   `json:"payload_json,omitempty"`
	CreatedAtNs   int64    `json:"created_at_ns"`
	UpdatedAtNs   int64    `json:"updated_at_ns"`
	AckedAtNs     int64    `json:"acked_at_ns,omitempty"`
	TerminalGen   int      `json:"terminal_gen"`
	AttemptCount  int      `json:"attempt_count"`
	Acknowledged  bool     `json:"acknowledged"`
}

// ExperimentRolloutReceipt records independent confirmation for one lifecycle phase
// (registration, traffic_ramp, bake_graduation, code_fold, flag_cleanup).
type ExperimentRolloutReceipt struct {
	Stage         string `json:"stage"`
	Status        string `json:"status"`
	Actor         string `json:"actor,omitempty"`
	Reference     string `json:"reference,omitempty"`
	Notes         string `json:"notes,omitempty"`
	ConfirmedAtNs int64  `json:"confirmed_at_ns"`
	TreatmentPct  int    `json:"treatment_pct,omitempty"`
	RuntimeEpoch  int64  `json:"runtime_epoch,omitempty"`
}

// ExperimentManagementPolicy holds Tatrix audit metadata, bounded no-win expiry limits,
// source_kind isolation, and independent confirmation receipts for rollout stages.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ExperimentManagementPolicy struct {
	RolloutStages         map[string]ExperimentRolloutReceipt `json:"rollout_stages,omitempty"`
	ExperimentID          string                              `json:"experiment_id"`
	ManagedBy             string                              `json:"managed_by,omitempty"`
	Creator               string                              `json:"creator,omitempty"`
	PolicyRev             string                              `json:"policy_rev,omitempty"`
	AllowedSourceKind     string                              `json:"allowed_source_kind,omitempty"`
	RolloutStage          string                              `json:"rollout_stage,omitempty"`
	OutcomeClassification string                              `json:"outcome_classification,omitempty"`
	ExpiryReason          string                              `json:"expiry_reason,omitempty"`
	MaxCostUSD            float64                             `json:"max_cost_usd,omitempty"`
	MaxDurationSec        int64                               `json:"max_duration_sec,omitempty"`
	UpdatedAtNs           int64                               `json:"updated_at_ns"`
	MaxTrials             int                                 `json:"max_trials,omitempty"`
	AutoGraduateEnabled   bool                                `json:"auto_graduate_enabled"`
}

type gapRetryPayload struct {
	Trial *ExperimentTrial           `json:"trial,omitempty"`
	Event *ExperimentCompletionEvent `json:"event,omitempty"`
}

func (s *Store) ensureExperimentFeedSchema(ctx context.Context) error {
	if s == nil || s.closed.Load() || s.writeDB == nil {
		return errNilStore
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key := fmt.Sprintf("%p|%s", s.writeDB, s.dbPath)
	if _, ok := experimentFeedSchemaReady.Load(key); ok {
		return nil
	}
	if err := retrySQLiteBusy(ctx, func() error {
		if _, execErr := s.writeDB.ExecContext(ctx, experimentFeedSchema); execErr != nil {
			return execErr
		}
		// Explicitly fail closed if a legacy database already holds duplicate
		// (job_id, terminal_gen) completion receipts rather than silently
		// dropping rows or skipping tuple uniqueness enforcement.
		var dupJobID string
		var dupGen int
		var dupCount int
		dupErr := s.writeDB.QueryRowContext(ctx, `
			SELECT job_id, terminal_gen, COUNT(*)
			FROM jev_experiment_completions
			GROUP BY job_id, terminal_gen
			HAVING COUNT(*) > 1
			ORDER BY job_id, terminal_gen
			LIMIT 1
		`).Scan(&dupJobID, &dupGen, &dupCount)
		if dupErr == nil {
			return fmt.Errorf("legacy duplicate completion rows for (%s, g%d) count=%d block unique index creation: %w",
				dupJobID, dupGen, dupCount, ErrInvalidExperiment)
		}
		if !errors.Is(dupErr, sql.ErrNoRows) {
			return dupErr
		}
		_, execErr := s.writeDB.ExecContext(ctx, experimentFeedUniqueTupleIndexSQL)
		return execErr
	}); err != nil {
		return fmt.Errorf("decisions: init experiment feed schema: %w", err)
	}
	experimentFeedSchemaReady.Store(key, struct{}{})
	return nil
}

func (s *Store) prepareExperimentFeedOp(ctx context.Context, needRead bool) (context.Context, error) {
	ctx, err := s.prepareExperimentOp(ctx, needRead)
	if err != nil {
		return ctx, err
	}
	if err := s.ensureExperimentTrialsSchema(ctx); err != nil {
		return ctx, err
	}
	return ctx, s.ensureExperimentFeedSchema(ctx)
}

// NormalizeCompletionSourceKind normalizes recognized completion source kinds.
func NormalizeCompletionSourceKind(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case CompletionSourceProduct, "prod", "ada_product", "runtime":
		return CompletionSourceProduct, true
	case CompletionSourceCoding, "code", "dev", "patch":
		return CompletionSourceCoding, true
	case CompletionSourceEval, "evaluation", "benchmark", "replay", "test":
		return CompletionSourceEval, true
	case CompletionSourceDoc, "docs", "documentation", "markdown":
		return CompletionSourceDoc, true
	case CompletionSourceTatrixSelf, "tatrix-self", "tatrix-delegation", "tatrix_delegation":
		return CompletionSourceTatrixSelf, true
	default:
		return "", false
	}
}

// ClassifyCompletionSourceKind infers product vs coding/eval/doc/tatrix_self without retaining raw text.
func ClassifyCompletionSourceKind(explicit, flagHint, roleOrGoalHint string, ownedPaths []string) string {
	if norm, ok := NormalizeCompletionSourceKind(explicit); ok {
		return norm
	}
	joined := strings.ToLower(strings.TrimSpace(flagHint + " " + roleOrGoalHint))
	if strings.Contains(joined, "tatrix_self") || strings.Contains(joined, "tatrix-self") ||
		strings.Contains(joined, "tatrix-delegation") || strings.Contains(joined, "tatrix_delegation") {
		return CompletionSourceTatrixSelf
	}
	for _, p := range ownedPaths {
		lp := strings.ToLower(strings.TrimSpace(p))
		switch {
		case strings.HasSuffix(lp, ".md") || strings.Contains(lp, "/docs/") || strings.HasPrefix(lp, "docs/"):
			return CompletionSourceDoc
		case strings.HasSuffix(lp, ".go") || strings.HasSuffix(lp, ".fari") || strings.HasSuffix(lp, ".yaml") ||
			strings.HasSuffix(lp, ".yml") || strings.HasSuffix(lp, ".ts") || strings.HasSuffix(lp, ".js"):
			return CompletionSourceCoding
		}
	}
	switch {
	case strings.Contains(joined, "eval") || strings.Contains(joined, "benchmark") || strings.Contains(joined, "replay"):
		return CompletionSourceEval
	case strings.Contains(joined, "doc") || strings.Contains(joined, "markdown"):
		return CompletionSourceDoc
	case strings.Contains(joined, "product") || strings.Contains(joined, "ada.") || strings.Contains(joined, "voice.") || strings.Contains(joined, "conversation"):
		return CompletionSourceProduct
	default:
		return CompletionSourceCoding
	}
}

// NormalizeCompletionEventID computes a stable deterministic ID per terminal job + generation.
func NormalizeCompletionEventID(jobID string, terminalGen int, _ string) string {
	normJob := strings.TrimSpace(jobID)
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|g%d", normJob, max(0, terminalGen))))
	return "comp-" + hex.EncodeToString(sum[:12])
}

// TerminalIntentKey computes the stable key for a durable terminal job intent.
func TerminalIntentKey(jobID string, terminalGen int) string {
	return fmt.Sprintf("%s:g%d", sanitizeFeedToken(jobID, 256), max(0, terminalGen))
}

func freshExperimentFeedWriteCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 5*time.Second)
}

func sanitizeFeedToken(s string, maxLen int) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, s)
	if maxLen > 0 && len(s) > maxLen {
		s = s[:maxLen]
	}
	return s
}

func sanitizeTraceDigest(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.HasPrefix(raw, "sha256:") && len(raw) <= 80 {
		return sanitizeFeedToken(raw, 80)
	}
	isHex := len(raw) >= 16 && len(raw) <= 64
	if isHex {
		for _, r := range raw {
			if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')) {
				isHex = false
				break
			}
		}
	}
	if isHex {
		return "sha256:" + strings.ToLower(raw)
	}
	sum := sha256.Sum256([]byte(raw))
	return "sha256:" + hex.EncodeToString(sum[:16])
}

func sanitizeTerminalStatus(raw string, accepted bool) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "accept", "accepted", "completed", "ok":
		return "accepted"
	case "cancel", "cancelled", "canceled":
		return "cancelled"
	case "timeout", "timed_out", "ttl_expired", "idle_ttl_expired", "expired":
		return "timed_out"
	case "fail", "failed", "failed_safely", "breach", "error":
		return "failed"
	case "reject", "rejected":
		return "rejected"
	case "incomplete":
		return "incomplete"
	case "superseded":
		return "superseded"
	case "skipped", "bypassed":
		return strings.ToLower(strings.TrimSpace(raw))
	default:
		if accepted {
			return "accepted"
		}
		return "failed"
	}
}

func computeCompletionQuality(accepted, firstPass bool, reworkCount int) float64 {
	if !accepted {
		return 0
	}
	if firstPass && reworkCount == 0 {
		return 1.0
	}
	q := 1.0 / float64(1+max(1, reworkCount))
	if q < 0.2 {
		q = 0.2
	}
	return math.Round(q*1000) / 1000
}

func normalizeCompletionEvent(ev ExperimentCompletionEvent) (ExperimentCompletionEvent, error) {
	ev.JobID = sanitizeFeedToken(ev.JobID, 256)
	ev.SwarmID = sanitizeFeedToken(ev.SwarmID, 128)
	ev.TaskName = sanitizeFeedToken(ev.TaskName, 128)
	if ev.JobID == "" {
		if ev.SwarmID != "" && ev.TaskName != "" {
			ev.JobID = ev.SwarmID + ":" + ev.TaskName
		} else if ev.SwarmID != "" {
			ev.JobID = ev.SwarmID
		}
	}
	if ev.JobID == "" {
		return ExperimentCompletionEvent{}, fmt.Errorf("%w: completion event requires job_id", ErrInvalidExperiment)
	}
	normSource, ok := NormalizeCompletionSourceKind(ev.SourceKind)
	if !ok {
		if strings.TrimSpace(ev.SourceKind) != "" {
			return ExperimentCompletionEvent{}, fmt.Errorf("%w: invalid source_kind %q", ErrInvalidExperiment, ev.SourceKind)
		}
		normSource = ClassifyCompletionSourceKind("", ev.PrimaryFlagKey, ev.TaskName, nil)
	}
	ev.SourceKind = normSource
	ev.TerminalGen = max(0, ev.TerminalGen)
	ev.TerminalStatus = sanitizeTerminalStatus(ev.TerminalStatus, ev.Accepted)
	canonicalID := NormalizeCompletionEventID(ev.JobID, ev.TerminalGen, ev.SourceKind)
	ev.EventID = sanitizeFeedToken(ev.EventID, 128)
	if ev.EventID == "" {
		ev.EventID = canonicalID
	} else if ev.EventID != canonicalID {
		return ExperimentCompletionEvent{}, fmt.Errorf("%w: event_id %q does not match canonical completion id %q for (%s, g%d)", ErrInvalidExperiment, ev.EventID, canonicalID, ev.JobID, ev.TerminalGen)
	}
	ev.RuntimeRevision = sanitizeFeedToken(ev.RuntimeRevision, 128)
	ev.PrimaryExperimentID = sanitizeFeedToken(ev.PrimaryExperimentID, 128)
	ev.PrimaryFlagKey = sanitizeFeedToken(ev.PrimaryFlagKey, 128)
	ev.PrimaryArm = strings.ToLower(sanitizeFeedToken(ev.PrimaryArm, 32))
	ev.BucketID = sanitizeFeedToken(ev.BucketID, 128)
	ev.ModelID = sanitizeFeedToken(ev.ModelID, 128)
	ev.CostTier = sanitizeFeedToken(ev.CostTier, 64)
	ev.UnitKey = sanitizeFeedToken(ev.UnitKey, 256)
	ev.TraceDigest = sanitizeTraceDigest(ev.TraceDigest)
	if ev.RuntimeEpoch <= 0 {
		ev.RuntimeEpoch = 1
	}
	if ev.CreatedAtNs <= 0 {
		ev.CreatedAtNs = time.Now().UTC().UnixNano()
	}

	expSet := make(map[string]struct{}, len(ev.ExperimentIDs)+len(ev.ArmVector)+1)
	if ev.PrimaryExperimentID != "" {
		expSet[ev.PrimaryExperimentID] = struct{}{}
	}
	cleanVec := make(map[string]string, len(ev.ArmVector))
	for k, v := range ev.ArmVector {
		ck := sanitizeFeedToken(k, 128)
		cv := strings.ToLower(sanitizeFeedToken(v, 32))
		if ck != "" && cv != "" {
			cleanVec[ck] = cv
			expSet[ck] = struct{}{}
		}
	}
	for _, eid := range ev.ExperimentIDs {
		ce := sanitizeFeedToken(eid, 128)
		if ce != "" {
			expSet[ce] = struct{}{}
		}
	}
	ev.ExperimentIDs = make([]string, 0, len(expSet))
	for eid := range expSet {
		ev.ExperimentIDs = append(ev.ExperimentIDs, eid)
	}
	slices.Sort(ev.ExperimentIDs)
	if len(cleanVec) > 0 {
		ev.ArmVector = cleanVec
	} else {
		ev.ArmVector = nil
	}
	if ev.PrimaryExperimentID == "" && len(ev.ExperimentIDs) > 0 {
		ev.PrimaryExperimentID = ev.ExperimentIDs[0]
		if ev.PrimaryArm == "" && ev.ArmVector != nil {
			ev.PrimaryArm = ev.ArmVector[ev.PrimaryExperimentID]
		}
	}

	ev.Cohort = strings.ToLower(sanitizeFeedToken(ev.Cohort, 64))
	if ev.Cohort == "" {
		switch {
		case len(ev.ExperimentIDs) == 0:
			ev.Cohort = "ordinary"
		case ev.PrimaryArm != "":
			ev.Cohort = ev.PrimaryArm
		default:
			ev.Cohort = "enrolled"
		}
	}
	ev.HasExposure = ev.HasExposure || len(ev.ExperimentIDs) > 0
	ev.PlanningEvent = true
	if math.IsNaN(ev.CostUSD) || math.IsInf(ev.CostUSD, 0) || ev.CostUSD < 0 {
		ev.CostUSD = 0
		ev.CostValid = false
	}
	if math.IsNaN(ev.WTUConsumedEst) || math.IsInf(ev.WTUConsumedEst, 0) || ev.WTUConsumedEst < 0 {
		ev.WTUConsumedEst = 0
		ev.WTUValid = false
	}
	if math.IsNaN(ev.QualityScore) || math.IsInf(ev.QualityScore, 0) || ev.QualityScore <= 0 {
		ev.QualityScore = computeCompletionQuality(ev.Accepted, ev.FirstPassAccepted, ev.ReworkCount)
	}
	if ev.ExposurePct < 0 {
		ev.ExposurePct = 0
	} else if ev.ExposurePct > 100 {
		ev.ExposurePct = 100
	}

	flagSet := make(map[string]struct{}, len(ev.MissingDataFlags)+3)
	for _, f := range ev.MissingDataFlags {
		cf := sanitizeFeedToken(f, 64)
		if cf != "" {
			flagSet[cf] = struct{}{}
		}
	}
	if !ev.CostValid {
		flagSet["cost_invalid"] = struct{}{}
	}
	if !ev.WTUValid {
		flagSet["wtu_invalid"] = struct{}{}
	}
	if !ev.TelemetryComplete {
		flagSet["incomplete_telemetry"] = struct{}{}
	}
	ev.MissingDataFlags = make([]string, 0, len(flagSet))
	for f := range flagSet {
		ev.MissingDataFlags = append(ev.MissingDataFlags, f)
	}
	slices.Sort(ev.MissingDataFlags)
	return ev, nil
}

func marshalStringSliceJSON(items []string) string {
	if len(items) == 0 {
		return "[]"
	}
	b, err := json.Marshal(items)
	if err != nil {
		return "[]"
	}
	return string(b)
}

func marshalArmVectorJSON(vec map[string]string) string {
	if len(vec) == 0 {
		return "{}"
	}
	b, err := json.Marshal(vec)
	if err != nil {
		return "{}"
	}
	return string(b)
}

func insertExperimentCompletionTx(ctx context.Context, tx *sql.Tx, ev ExperimentCompletionEvent) (ExperimentCompletionEvent, error) {
	norm, err := normalizeCompletionEvent(ev)
	if err != nil {
		return ExperimentCompletionEvent{}, err
	}
	expJSON := marshalStringSliceJSON(norm.ExperimentIDs)
	vecJSON := marshalArmVectorJSON(norm.ArmVector)
	flagsJSON := marshalStringSliceJSON(norm.MissingDataFlags)
	const q = `INSERT OR IGNORE INTO jev_experiment_completions (
		event_id, job_id, swarm_id, task_name, source_kind, terminal_status, terminal_gen, runtime_epoch,
		runtime_revision, cohort, primary_experiment_id, primary_flag_key, primary_arm,
		experiment_ids_json, arm_vector_json, bucket_id, model_id, cost_tier, unit_key, trace_digest,
		has_exposure, exposure_pct, accepted, first_pass_accepted, quality_score, rework_count,
		dissent_count, escalation_count, error_count, duration_ms, total_tokens, input_tokens,
		output_tokens, peak_ctx_tokens, cost_usd, cost_valid, wtu_consumed_est, wtu_valid,
		telemetry_complete, planning_event, missing_data_flags_json, completed_at_ns, created_at_ns
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`
	if _, err := tx.ExecContext(ctx, q,
		norm.EventID, norm.JobID, norm.SwarmID, norm.TaskName, norm.SourceKind, norm.TerminalStatus, norm.TerminalGen, norm.RuntimeEpoch,
		norm.RuntimeRevision, norm.Cohort, norm.PrimaryExperimentID, norm.PrimaryFlagKey, norm.PrimaryArm,
		expJSON, vecJSON, norm.BucketID, norm.ModelID, norm.CostTier, norm.UnitKey, norm.TraceDigest,
		boolToInt(norm.HasExposure), norm.ExposurePct, boolToInt(norm.Accepted), boolToInt(norm.FirstPassAccepted), norm.QualityScore, norm.ReworkCount,
		norm.DissentCount, norm.EscalationCount, norm.ErrorCount, norm.DurationMs, norm.TotalTokens, norm.InputTokens,
		norm.OutputTokens, norm.PeakCtxTokens, norm.CostUSD, boolToInt(norm.CostValid), norm.WTUConsumedEst, boolToInt(norm.WTUValid),
		boolToInt(norm.TelemetryComplete), boolToInt(norm.PlanningEvent), flagsJSON, norm.CompletedAtNs, norm.CreatedAtNs,
	); err != nil {
		return ExperimentCompletionEvent{}, fmt.Errorf("decisions: insert completion event: %w", err)
	}
	stored, err := scanExperimentCompletionEvent(tx.QueryRowContext(ctx,
		`SELECT `+experimentCompletionSelectCols+` FROM jev_experiment_completions WHERE event_id = ?`, norm.EventID))
	if errors.Is(err, sql.ErrNoRows) {
		existing, tupleErr := scanExperimentCompletionEvent(tx.QueryRowContext(ctx,
			`SELECT `+experimentCompletionSelectCols+` FROM jev_experiment_completions WHERE job_id = ? AND terminal_gen = ?`,
			norm.JobID, norm.TerminalGen))
		if tupleErr == nil {
			return ExperimentCompletionEvent{}, fmt.Errorf("%w: completion tuple (%s, g%d) already persisted under non-canonical event_id %q (want %q)",
				ErrInvalidExperiment, norm.JobID, norm.TerminalGen, existing.EventID, norm.EventID)
		}
		return ExperimentCompletionEvent{}, fmt.Errorf("decisions: load inserted completion event: %w", err)
	}
	if err != nil {
		return ExperimentCompletionEvent{}, fmt.Errorf("decisions: load inserted completion event: %w", err)
	}
	if stored.JobID != norm.JobID || stored.TerminalGen != norm.TerminalGen || stored.EventID != norm.EventID {
		return ExperimentCompletionEvent{}, fmt.Errorf("%w: completion identity mismatch: stored=(%s,%s,g%d) want=(%s,%s,g%d)",
			ErrInvalidExperiment, stored.EventID, stored.JobID, stored.TerminalGen, norm.EventID, norm.JobID, norm.TerminalGen)
	}
	return stored, nil
}

func insertExperimentTrialTx(ctx context.Context, tx *sql.Tx, tr ExperimentTrial) error {
	tr.ExperimentID = strings.TrimSpace(tr.ExperimentID)
	tr.UnitKey = strings.TrimSpace(tr.UnitKey)
	tr.Arm = strings.ToLower(strings.TrimSpace(tr.Arm))
	tr.Mode = strings.ToLower(strings.TrimSpace(tr.Mode))
	tr.SwarmID = strings.TrimSpace(tr.SwarmID)
	tr.TaskName = strings.TrimSpace(tr.TaskName)
	tr.MemberName = strings.TrimSpace(tr.MemberName)
	tr.Role = strings.TrimSpace(tr.Role)
	tr.CostTier = strings.TrimSpace(tr.CostTier)
	tr.ModelID = strings.TrimSpace(tr.ModelID)
	tr.Notes = strings.TrimSpace(tr.Notes)
	tr.BucketID = strings.TrimSpace(tr.BucketID)
	tr.FariScheduleSHA256 = strings.TrimSpace(tr.FariScheduleSHA256)
	if tr.ExperimentID == "" || tr.Arm == "" || tr.SwarmID == "" || tr.TaskName == "" {
		return fmt.Errorf("%w: trial requires experiment_id, arm, swarm_id, and task_name", ErrInvalidExperiment)
	}
	if tr.TrialID = strings.TrimSpace(tr.TrialID); tr.TrialID == "" {
		tr.TrialID = tr.ExperimentID + ":" + tr.SwarmID + ":" + tr.TaskName
	}
	if tr.RuntimeEpoch <= 0 {
		tr.RuntimeEpoch = 1
	}
	if tr.CreatedAtNs <= 0 {
		tr.CreatedAtNs = time.Now().UTC().UnixNano()
	}
	if math.IsNaN(tr.CostUSD) || math.IsInf(tr.CostUSD, 0) || tr.CostUSD < 0 {
		tr.CostUSD = 0
		tr.CostValid = false
	}
	// A caller supplying a role split (WorkerWTU/VerifierWTU) owns WTUValid so partial
	// role measurements with VerifierValid=false are never promoted to WTUValid=true.
	// Standalone feed inputs without a role split still infer WTUValid=true on WTUConsumedEst > 0.
	tr.WTUVersion = ExperimentWTUVersion
	if tr.WorkerWTU != 0 || tr.VerifierWTU != 0 {
		tr.WTUConsumedEst = tr.WorkerWTU + tr.VerifierWTU
	} else if tr.WTUConsumedEst > 0 {
		tr.WTUValid = true
	}
	for _, n := range []float64{tr.WorkerWTU, tr.VerifierWTU, tr.WTUConsumedEst} {
		if math.IsNaN(n) || math.IsInf(n, 0) || n < 0 {
			tr.WorkerWTU, tr.VerifierWTU, tr.WTUConsumedEst, tr.WTUValid = 0, 0, 0, false
			break
		}
	}
	if math.IsNaN(tr.QuotaPctAtClaim) || math.IsInf(tr.QuotaPctAtClaim, 0) {
		tr.QuotaPctAtClaim = -1
	}
	if math.IsNaN(tr.WTUAvoidedEst) || math.IsInf(tr.WTUAvoidedEst, 0) || tr.WTUAvoidedEst < 0 {
		tr.WTUAvoidedEst = 0
	}
	if tr.Bucket429Count < 0 {
		tr.Bucket429Count = 0
	}
	armVecJSON := marshalArmVectorJSON(tr.ArmVector)
	const q = `INSERT OR IGNORE INTO jev_experiment_trials (
		` + experimentTrialSelectCols + `
	) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`
	_, err := tx.ExecContext(ctx, q,
		tr.TrialID, tr.ExperimentID, tr.Arm, tr.Mode, tr.SwarmID, tr.TaskName,
		tr.MemberName, tr.Role, tr.CostTier, tr.ModelID, tr.RuntimeEpoch, armVecJSON,
		boolToInt(tr.Accepted), boolToInt(tr.Gen1Accepted), tr.CostUSD, boolToInt(tr.CostValid),
		tr.DurationMs, tr.TotalTokens, tr.InputTokens, tr.CacheReadTokens, tr.OutputTokens,
		tr.PeakCtxTokens, tr.DissentCount, tr.ReworkCount, tr.EscalationCount, tr.ErrorCount,
		tr.StartedAtNs, tr.CompletedAtNs, tr.CreatedAtNs, tr.Notes,
		tr.BucketID, tr.WTUConsumedEst, tr.QuotaPctAtClaim, tr.Bucket429Count,
		tr.FariScheduleSHA256, boolToInt(tr.FlashPrecheckCaught), tr.WTUAvoidedEst,
		tr.WorkerWTU, tr.VerifierWTU, boolToInt(tr.WTUValid), tr.WTUVersion, tr.StageAtNs, tr.TreatmentPct, tr.UnitKey,
	)
	return err
}

func scanExperimentCompletionEvent(sc experimentRowScanner) (ExperimentCompletionEvent, error) {
	var (
		ev                                                                ExperimentCompletionEvent
		expJSON, vecJSON, flagsJSON                                       string
		hasExp, acc, firstPass, costValid, wtuValid, telComplete, planEvt int
	)
	if err := sc.Scan(
		&ev.Seq, &ev.EventID, &ev.JobID, &ev.SwarmID, &ev.TaskName, &ev.SourceKind, &ev.TerminalStatus, &ev.TerminalGen, &ev.RuntimeEpoch,
		&ev.RuntimeRevision, &ev.Cohort, &ev.PrimaryExperimentID, &ev.PrimaryFlagKey, &ev.PrimaryArm,
		&expJSON, &vecJSON, &ev.BucketID, &ev.ModelID, &ev.CostTier, &ev.UnitKey, &ev.TraceDigest,
		&hasExp, &ev.ExposurePct, &acc, &firstPass, &ev.QualityScore, &ev.ReworkCount,
		&ev.DissentCount, &ev.EscalationCount, &ev.ErrorCount, &ev.DurationMs, &ev.TotalTokens, &ev.InputTokens,
		&ev.OutputTokens, &ev.PeakCtxTokens, &ev.CostUSD, &costValid, &ev.WTUConsumedEst, &wtuValid,
		&telComplete, &planEvt, &flagsJSON, &ev.CompletedAtNs, &ev.CreatedAtNs,
	); err != nil {
		return ExperimentCompletionEvent{}, err
	}
	ev.HasExposure = hasExp != 0
	ev.Accepted = acc != 0
	ev.FirstPassAccepted = firstPass != 0
	ev.CostValid = costValid != 0
	ev.WTUValid = wtuValid != 0
	ev.TelemetryComplete = telComplete != 0
	ev.PlanningEvent = planEvt != 0
	if trimmed := strings.TrimSpace(expJSON); trimmed != "" && trimmed != "[]" {
		_ = json.Unmarshal([]byte(trimmed), &ev.ExperimentIDs)
	}
	if trimmed := strings.TrimSpace(vecJSON); trimmed != "" && trimmed != "{}" {
		_ = json.Unmarshal([]byte(trimmed), &ev.ArmVector)
	}
	if trimmed := strings.TrimSpace(flagsJSON); trimmed != "" && trimmed != "[]" {
		_ = json.Unmarshal([]byte(trimmed), &ev.MissingDataFlags)
	}
	return ev, nil
}

// RecordExperimentCompletion idempotently persists a single terminal job completion event
// into jev_experiment_completions and assigns a monotonic sequence number.
func (s *Store) RecordExperimentCompletion(ctx context.Context, ev ExperimentCompletionEvent) (*ExperimentCompletionEvent, error) {
	ctx, err := s.prepareExperimentFeedOp(ctx, false)
	if err != nil {
		return nil, err
	}
	var saved ExperimentCompletionEvent
	if err := s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		st, iErr := insertExperimentCompletionTx(ctx, tx, ev)
		if iErr != nil {
			return iErr
		}
		saved = st
		return nil
	}); err != nil {
		return nil, err
	}
	return &saved, nil
}

// PublishExperimentCompletionAtomic persists trial rows and the terminal completion event in one
// transaction. If any write fails, no completion event is published and a durable gap is retained.
func (s *Store) PublishExperimentCompletionAtomic(ctx context.Context, ev ExperimentCompletionEvent, trials []ExperimentTrial) (*ExperimentCompletionEvent, error) {
	ctx, err := s.prepareExperimentFeedOp(ctx, false)
	if err != nil {
		return nil, err
	}
	norm, err := normalizeCompletionEvent(ev)
	if err != nil {
		return nil, err
	}
	var saved ExperimentCompletionEvent
	txErr := s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		for _, tr := range trials {
			if err := insertExperimentTrialTx(ctx, tx, tr); err != nil {
				return err
			}
		}
		if err := verifyNoUnrepairedTrialGapsTx(ctx, tx, norm.JobID, norm.TerminalGen, nil); err != nil {
			return err
		}
		st, err := insertExperimentCompletionTx(ctx, tx, norm)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE jev_experiment_gaps
			SET resolved = 1, resolved_at_ns = ?, updated_at_ns = ?
			WHERE resolved = 0 AND job_id = ? AND terminal_gen = ?
		`, norm.CreatedAtNs, norm.CreatedAtNs, norm.JobID, norm.TerminalGen); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE jev_experiment_terminal_intents
			SET acknowledged = 1, acked_at_ns = ?, updated_at_ns = ?
			WHERE acknowledged = 0 AND job_id = ? AND terminal_gen = ?
		`, norm.CreatedAtNs, norm.CreatedAtNs, norm.JobID, norm.TerminalGen); err != nil {
			return err
		}
		saved = st
		return nil
	})
	if txErr != nil {
		gapCtx, gapCancel := freshExperimentFeedWriteCtx()
		defer gapCancel()
		var gapErrs []error
		if len(trials) == 0 {
			if gErr := s.RecordExperimentGap(gapCtx, ExperimentFeedGap{
				GapID:        fmt.Sprintf("gap:%s:g%d:%s", norm.JobID, norm.TerminalGen, GapStageFeedPublish),
				JobID:        norm.JobID,
				SwarmID:      norm.SwarmID,
				TaskName:     norm.TaskName,
				ExperimentID: norm.PrimaryExperimentID,
				Stage:        GapStageFeedPublish,
				TerminalGen:  norm.TerminalGen,
				LastError:    txErr.Error(),
				PayloadJSON:  marshalGapRetryPayload(nil, &norm),
			}); gErr != nil {
				gapErrs = append(gapErrs, fmt.Errorf("record feed_publish gap: %w", gErr))
			}
		} else {
			for _, tr := range trials {
				if gErr := s.RecordExperimentGap(gapCtx, ExperimentFeedGap{
					GapID:        fmt.Sprintf("gap:%s:g%d:%s", norm.JobID, norm.TerminalGen, sanitizeFeedToken(tr.ExperimentID, 128)),
					JobID:        norm.JobID,
					SwarmID:      norm.SwarmID,
					TaskName:     norm.TaskName,
					ExperimentID: tr.ExperimentID,
					Stage:        GapStageTrialWrite,
					TerminalGen:  norm.TerminalGen,
					LastError:    txErr.Error(),
					PayloadJSON:  marshalGapRetryPayload(&tr, &norm),
				}); gErr != nil {
					gapErrs = append(gapErrs, fmt.Errorf("record trial_write gap %s: %w", tr.ExperimentID, gErr))
				}
			}
		}
		if len(gapErrs) > 0 {
			return nil, errors.Join(append([]error{txErr}, gapErrs...)...)
		}
		return nil, txErr
	}
	return &saved, nil
}

func verifyNoUnrepairedTrialGapsTx(ctx context.Context, tx *sql.Tx, jobID string, terminalGen int, resolvedGapIDs []string) error {
	rows, err := tx.QueryContext(ctx, `
		SELECT gap_id, swarm_id, task_name, experiment_id, payload_json
		FROM jev_experiment_gaps
		WHERE resolved = 0 AND job_id = ? AND terminal_gen = ? AND stage = ?
		ORDER BY gap_id ASC
	`, jobID, terminalGen, GapStageTrialWrite)
	if err != nil {
		return err
	}
	type openTrialGap struct {
		gapID        string
		swarmID      string
		taskName     string
		experimentID string
		payloadJSON  string
	}
	var open []openTrialGap
	for rows.Next() {
		var g openTrialGap
		if sErr := rows.Scan(&g.gapID, &g.swarmID, &g.taskName, &g.experimentID, &g.payloadJSON); sErr != nil {
			_ = rows.Close()
			return sErr
		}
		open = append(open, g)
	}
	rErr := rows.Err()
	_ = rows.Close()
	if rErr != nil {
		return rErr
	}
	if len(open) == 0 {
		return nil
	}
	var allowed map[string]struct{}
	if len(resolvedGapIDs) > 0 {
		allowed = make(map[string]struct{}, len(resolvedGapIDs))
		for _, raw := range resolvedGapIDs {
			if gid := sanitizeFeedToken(raw, 256); gid != "" {
				allowed[gid] = struct{}{}
			}
		}
	}
	for _, g := range open {
		if allowed != nil {
			if _, ok := allowed[g.gapID]; !ok {
				return fmt.Errorf("%w: gap %s (experiment=%s) not in repaired gap set", ErrUnrepairedTrialGap, g.gapID, g.experimentID)
			}
		}
		var trialID string
		expID := strings.TrimSpace(g.experimentID)
		swarmID := strings.TrimSpace(g.swarmID)
		taskName := strings.TrimSpace(g.taskName)
		unitKey := strings.TrimSpace(jobID)
		if tr, _, ok := DecodeGapRetryPayload(g.payloadJSON); ok && tr != nil {
			trialID = strings.TrimSpace(tr.TrialID)
			if expID == "" {
				expID = strings.TrimSpace(tr.ExperimentID)
			}
			if swarmID == "" {
				swarmID = strings.TrimSpace(tr.SwarmID)
			}
			if taskName == "" {
				taskName = strings.TrimSpace(tr.TaskName)
			}
			if strings.TrimSpace(tr.UnitKey) != "" {
				unitKey = strings.TrimSpace(tr.UnitKey)
			}
		}
		if trialID == "" && expID != "" && swarmID != "" && taskName != "" {
			trialID = expID + ":" + swarmID + ":" + taskName
		}
		if expID == "" && trialID == "" {
			return fmt.Errorf("%w: gap %s lacks identifiable trial metadata", ErrUnrepairedTrialGap, g.gapID)
		}
		var exists int
		if trialID != "" {
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM jev_experiment_trials WHERE trial_id = ?`, trialID).Scan(&exists); err != nil {
				return err
			}
		}
		if exists == 0 && expID != "" {
			if err := tx.QueryRowContext(ctx, `
				SELECT COUNT(*) FROM jev_experiment_trials
				WHERE experiment_id = ? AND ((unit_key != '' AND unit_key = ?) OR (swarm_id = ? AND task_name = ? AND swarm_id != '' AND task_name != ''))
			`, expID, unitKey, swarmID, taskName).Scan(&exists); err != nil {
				return err
			}
		}
		if exists == 0 && expID != "" {
			var expState string
			sErr := tx.QueryRowContext(ctx, `SELECT state FROM jev_experiments WHERE experiment_id = ?`, expID).Scan(&expState)
			if sErr == nil && !IsOccupyingExperimentState(expState) {
				continue
			}
		}
		if exists == 0 {
			return fmt.Errorf("%w: missing repaired trial for gap %s (experiment=%s job=%s)", ErrUnrepairedTrialGap, g.gapID, expID, jobID)
		}
	}
	return nil
}

func validateScopedAckTargetsTx(ctx context.Context, tx *sql.Tx, jobID string, terminalGen int, resolvedGapIDs []string, intentKey string) error {
	cleanKey := sanitizeFeedToken(intentKey, 300)
	if cleanKey != "" {
		var rowJob string
		var rowGen int
		err := tx.QueryRowContext(ctx, `
			SELECT job_id, terminal_gen
			FROM jev_experiment_terminal_intents
			WHERE intent_key = ?
		`, cleanKey).Scan(&rowJob, &rowGen)
		if err == nil {
			if rowJob != jobID || rowGen != terminalGen {
				return fmt.Errorf("%w: intent_key %q belongs to (%s, g%d), not (%s, g%d)",
					ErrInvalidExperiment, cleanKey, rowJob, rowGen, jobID, terminalGen)
			}
		} else if errors.Is(err, sql.ErrNoRows) {
			expectedKey := TerminalIntentKey(jobID, terminalGen)
			if cleanKey != expectedKey {
				return fmt.Errorf("%w: intent_key %q does not match expected key %q for (%s, g%d)",
					ErrInvalidExperiment, cleanKey, expectedKey, jobID, terminalGen)
			}
		} else {
			return err
		}
	}
	for _, rawGID := range resolvedGapIDs {
		gid := sanitizeFeedToken(rawGID, 256)
		if gid == "" {
			continue
		}
		var rowJob string
		var rowGen int
		err := tx.QueryRowContext(ctx, `
			SELECT job_id, terminal_gen
			FROM jev_experiment_gaps
			WHERE gap_id = ?
		`, gid).Scan(&rowJob, &rowGen)
		if err == nil {
			if rowJob != jobID || rowGen != terminalGen {
				return fmt.Errorf("%w: gap_id %q belongs to (%s, g%d), not (%s, g%d)",
					ErrInvalidExperiment, gid, rowJob, rowGen, jobID, terminalGen)
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	return nil
}

// PublishCompletionAndAckAtomic commits the completion event, resolves open gaps
// strictly scoped to (job_id, terminal_gen), and acknowledges the matching durable
// terminal intent in a single atomic SQLite transaction. Any supplied gap_id or
// intent_key belonging to another job or generation, or any unrepaired/uncovered
// open trial_write gap for (job_id, terminal_gen), atomically rejects and rolls back.
func (s *Store) PublishCompletionAndAckAtomic(ctx context.Context, ev ExperimentCompletionEvent, resolvedGapIDs []string, intentKey string, now time.Time) (*ExperimentCompletionEvent, error) {
	ctx, err := s.prepareExperimentFeedOp(ctx, false)
	if err != nil {
		return nil, err
	}
	norm, err := normalizeCompletionEvent(ev)
	if err != nil {
		return nil, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowNs := now.UTC().UnixNano()
	var saved ExperimentCompletionEvent
	if err := s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		if err := validateScopedAckTargetsTx(ctx, tx, norm.JobID, norm.TerminalGen, resolvedGapIDs, intentKey); err != nil {
			return err
		}
		if err := verifyNoUnrepairedTrialGapsTx(ctx, tx, norm.JobID, norm.TerminalGen, resolvedGapIDs); err != nil {
			return err
		}
		st, iErr := insertExperimentCompletionTx(ctx, tx, norm)
		if iErr != nil {
			return iErr
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE jev_experiment_gaps
			SET resolved = 1, resolved_at_ns = ?, updated_at_ns = ?
			WHERE resolved = 0 AND job_id = ? AND terminal_gen = ?
		`, nowNs, nowNs, norm.JobID, norm.TerminalGen); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE jev_experiment_terminal_intents
			SET acknowledged = 1, acked_at_ns = ?, updated_at_ns = ?
			WHERE acknowledged = 0 AND job_id = ? AND terminal_gen = ?
		`, nowNs, nowNs, norm.JobID, norm.TerminalGen); err != nil {
			return err
		}
		saved = st
		return nil
	}); err != nil {
		return nil, err
	}
	return &saved, nil
}

// EncodeGapRetryPayload serializes a replayable trial and/or completion payload
// for durable gap recovery across retries or process restarts.
func EncodeGapRetryPayload(tr *ExperimentTrial, ev *ExperimentCompletionEvent) string {
	return marshalGapRetryPayload(tr, ev)
}

// DecodeGapRetryPayload parses a serialized gap retry payload back into its trial
// and/or completion event components.
func DecodeGapRetryPayload(raw string) (*ExperimentTrial, *ExperimentCompletionEvent, bool) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil, false
	}
	var payload gapRetryPayload
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		return nil, nil, false
	}
	if payload.Trial == nil && payload.Event == nil {
		return nil, nil, false
	}
	return payload.Trial, payload.Event, true
}

func marshalGapRetryPayload(tr *ExperimentTrial, ev *ExperimentCompletionEvent) string {
	b, err := json.Marshal(gapRetryPayload{Trial: tr, Event: ev})
	if err != nil || len(b) > maxFeedRetryPayload {
		return ""
	}
	return string(b)
}

// ListExperimentCompletions returns completion events with seq > SinceSeq ordered ascending,
// strictly filtering by source_kind and experiment_id when specified.
func (s *Store) ListExperimentCompletions(ctx context.Context, filter ExperimentCompletionFilter) (ExperimentCompletionFeedPage, error) {
	cursorName := sanitizeFeedToken(filter.CursorName, 128)
	if cursorName == "" {
		cursorName = defaultFeedCursorName
	}
	sinceSeq := max(0, filter.SinceSeq)
	page := ExperimentCompletionFeedPage{
		Events:     []ExperimentCompletionEvent{},
		CursorName: cursorName,
		SinceSeq:   sinceSeq,
		NextSeq:    sinceSeq,
	}
	if filter.SourceKind != "" {
		normKind, ok := NormalizeCompletionSourceKind(filter.SourceKind)
		if !ok {
			return page, fmt.Errorf("%w: invalid source_kind %q", ErrInvalidExperiment, filter.SourceKind)
		}
		page.SourceKind = normKind
	}
	ctx, err := s.prepareExperimentFeedOp(ctx, true)
	if err != nil {
		return page, err
	}
	curSeq, err := s.GetExperimentFeedCursor(ctx, cursorName)
	if err != nil {
		return page, err
	}
	page.CursorSeq = curSeq
	if filter.UseCursor && filter.SinceSeq <= 0 && curSeq > 0 {
		sinceSeq = curSeq
		page.SinceSeq = sinceSeq
		page.NextSeq = sinceSeq
	}

	limit := filter.Limit
	if limit <= 0 {
		limit = defaultFeedPageLimit
	} else if limit > maxFeedPageLimit {
		limit = maxFeedPageLimit
	}
	expID := sanitizeFeedToken(filter.ExperimentID, 128)
	queryLimit := limit
	if expID != "" {
		queryLimit = maxFeedPageLimit
	}

	var (
		where = []string{"seq > ?"}
		args  = []any{sinceSeq}
	)
	if page.SourceKind != "" {
		where = append(where, "source_kind = ?")
		args = append(args, page.SourceKind)
	}
	if expID != "" {
		quotedExpID, _ := json.Marshal(expID)
		where = append(where, "(primary_experiment_id = ? OR instr(experiment_ids_json, ?) > 0)")
		args = append(args, expID, string(quotedExpID))
	}
	args = append(args, queryLimit)
	q := `SELECT ` + experimentCompletionSelectCols + ` FROM jev_experiment_completions WHERE ` + strings.Join(where, " AND ") + ` ORDER BY seq ASC LIMIT ?`

	var (
		latestSeq int64
		openGaps  int
		events    = make([]ExperimentCompletionEvent, 0, min(limit, 32))
	)
	if err := retrySQLiteBusy(ctx, func() error {
		if err := s.readDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq), 0) FROM jev_experiment_completions`).Scan(&latestSeq); err != nil {
			return err
		}
		if err := s.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM jev_experiment_gaps WHERE resolved = 0`).Scan(&openGaps); err != nil {
			return err
		}
		rows, err := s.readDB.QueryContext(ctx, q, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		events = events[:0]
		for rows.Next() {
			ev, scanErr := scanExperimentCompletionEvent(rows)
			if scanErr != nil {
				return scanErr
			}
			if expID != "" && ev.PrimaryExperimentID != expID && !slices.Contains(ev.ExperimentIDs, expID) {
				continue
			}
			events = append(events, ev)
			if len(events) >= limit {
				break
			}
		}
		return rows.Err()
	}); err != nil {
		return page, fmt.Errorf("decisions: list experiment completions: %w", err)
	}

	page.LatestSeq = latestSeq
	page.OpenGaps = openGaps
	page.Events = events
	if len(events) > 0 {
		page.NextSeq = events[len(events)-1].Seq
	}
	return page, nil
}

// GetExperimentFeedCursor returns the committed replay cursor sequence for cursorName.
func (s *Store) GetExperimentFeedCursor(ctx context.Context, cursorName string) (int64, error) {
	ctx, err := s.prepareExperimentFeedOp(ctx, true)
	if err != nil {
		return 0, err
	}
	name := sanitizeFeedToken(cursorName, 128)
	if name == "" {
		name = defaultFeedCursorName
	}
	var seq int64
	if err := retrySQLiteBusy(ctx, func() error {
		err := s.readDB.QueryRowContext(ctx, `SELECT last_seq FROM jev_experiment_feed_cursors WHERE cursor_name = ?`, name).Scan(&seq)
		if errors.Is(err, sql.ErrNoRows) {
			seq = 0
			return nil
		}
		return err
	}); err != nil {
		return 0, fmt.Errorf("decisions: get feed cursor %q: %w", name, err)
	}
	return seq, nil
}

// CommitExperimentFeedCursor advances the named replay cursor monotonically.
func (s *Store) CommitExperimentFeedCursor(ctx context.Context, cursorName string, seq int64) (int64, error) {
	ctx, err := s.prepareExperimentFeedOp(ctx, false)
	if err != nil {
		return 0, err
	}
	name := sanitizeFeedToken(cursorName, 128)
	if name == "" {
		name = defaultFeedCursorName
	}
	if seq < 0 {
		seq = 0
	}
	nowNs := time.Now().UTC().UnixNano()
	var saved int64
	if err := s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO jev_experiment_feed_cursors (cursor_name, last_seq, updated_at_ns)
			VALUES (?, ?, ?)
			ON CONFLICT(cursor_name) DO UPDATE SET
				last_seq = MAX(jev_experiment_feed_cursors.last_seq, excluded.last_seq),
				updated_at_ns = excluded.updated_at_ns
		`, name, seq, nowNs); err != nil {
			return err
		}
		return tx.QueryRowContext(ctx, `SELECT last_seq FROM jev_experiment_feed_cursors WHERE cursor_name = ?`, name).Scan(&saved)
	}); err != nil {
		return 0, fmt.Errorf("decisions: commit feed cursor %q: %w", name, err)
	}
	return saved, nil
}

// RecordExperimentGap persists or updates an unresolved telemetry gap for later retry.
func (s *Store) RecordExperimentGap(ctx context.Context, gap ExperimentFeedGap) error {
	ctx, err := s.prepareExperimentFeedOp(ctx, false)
	if err != nil {
		return err
	}
	gap.JobID = sanitizeFeedToken(gap.JobID, 256)
	gap.SwarmID = sanitizeFeedToken(gap.SwarmID, 128)
	gap.TaskName = sanitizeFeedToken(gap.TaskName, 128)
	gap.ExperimentID = sanitizeFeedToken(gap.ExperimentID, 128)
	gap.Stage = sanitizeFeedToken(gap.Stage, 64)
	if gap.Stage == "" {
		gap.Stage = GapStageTrialWrite
	}
	gap.TerminalGen = max(0, gap.TerminalGen)
	gap.GapID = sanitizeFeedToken(gap.GapID, 256)
	if gap.GapID == "" {
		gap.GapID = fmt.Sprintf("gap:%s:g%d:%s:%s", gap.JobID, gap.TerminalGen, gap.Stage, gap.ExperimentID)
	}
	gap.LastError = sanitizeFeedToken(gap.LastError, 256)
	nowNs := time.Now().UTC().UnixNano()
	if gap.CreatedAtNs <= 0 {
		gap.CreatedAtNs = nowNs
	}
	if gap.UpdatedAtNs <= 0 {
		gap.UpdatedAtNs = nowNs
	}
	return s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			INSERT INTO jev_experiment_gaps (
				gap_id, job_id, swarm_id, task_name, experiment_id, stage, terminal_gen,
				attempt_count, resolved, last_error, payload_json, created_at_ns, updated_at_ns, resolved_at_ns
			) VALUES (?, ?, ?, ?, ?, ?, ?, 1, 0, ?, ?, ?, ?, 0)
			ON CONFLICT(gap_id) DO UPDATE SET
				attempt_count = jev_experiment_gaps.attempt_count + 1,
				resolved = 0,
				last_error = excluded.last_error,
				payload_json = CASE WHEN excluded.payload_json != '' THEN excluded.payload_json ELSE jev_experiment_gaps.payload_json END,
				updated_at_ns = excluded.updated_at_ns,
				resolved_at_ns = 0
		`, gap.GapID, gap.JobID, gap.SwarmID, gap.TaskName, gap.ExperimentID, gap.Stage, gap.TerminalGen,
			gap.LastError, gap.PayloadJSON, gap.CreatedAtNs, gap.UpdatedAtNs)
		return err
	})
}

// ResolveExperimentGap marks gapID as resolved so promotions are no longer blocked by it.
func (s *Store) ResolveExperimentGap(ctx context.Context, gapID string, now time.Time) error {
	ctx, err := s.prepareExperimentFeedOp(ctx, false)
	if err != nil {
		return err
	}
	id := sanitizeFeedToken(gapID, 256)
	if id == "" {
		return nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowNs := now.UTC().UnixNano()
	return s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			UPDATE jev_experiment_gaps
			SET resolved = 1, resolved_at_ns = ?, updated_at_ns = ?
			WHERE gap_id = ? AND resolved = 0
		`, nowNs, nowNs, id)
		return err
	})
}

// ListOpenExperimentGaps lists unresolved gaps optionally scoped to experimentID.
func (s *Store) ListOpenExperimentGaps(ctx context.Context, experimentID string, limit int) ([]ExperimentFeedGap, error) {
	ctx, err := s.prepareExperimentFeedOp(ctx, true)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 100
	} else if limit > maxFeedPageLimit {
		limit = maxFeedPageLimit
	}
	var (
		where = "resolved = 0"
		args  = []any{}
	)
	if eid := sanitizeFeedToken(experimentID, 128); eid != "" {
		where += " AND experiment_id = ?"
		args = append(args, eid)
	}
	args = append(args, limit)
	q := `SELECT gap_id, job_id, swarm_id, task_name, experiment_id, stage, terminal_gen, attempt_count, resolved, last_error, payload_json, created_at_ns, updated_at_ns, resolved_at_ns
		FROM jev_experiment_gaps WHERE ` + where + ` ORDER BY updated_at_ns ASC LIMIT ?`

	out := make([]ExperimentFeedGap, 0)
	if err := retrySQLiteBusy(ctx, func() error {
		rows, qErr := s.readDB.QueryContext(ctx, q, args...)
		if qErr != nil {
			return qErr
		}
		defer rows.Close()
		out = out[:0]
		for rows.Next() {
			var (
				g   ExperimentFeedGap
				res int
			)
			if err := rows.Scan(&g.GapID, &g.JobID, &g.SwarmID, &g.TaskName, &g.ExperimentID, &g.Stage,
				&g.TerminalGen, &g.AttemptCount, &res, &g.LastError, &g.PayloadJSON, &g.CreatedAtNs, &g.UpdatedAtNs, &g.ResolvedAtNs); err != nil {
				return err
			}
			g.Resolved = res != 0
			out = append(out, g)
		}
		return rows.Err()
	}); err != nil {
		return nil, fmt.Errorf("decisions: list open experiment gaps: %w", err)
	}
	return out, nil
}

// RecordTerminalIntent durably persists a replayable terminal job intent keyed by
// (job_id, terminal_gen) before best-effort asynchronous notification. Idempotent:
// never resurrects an already-acknowledged intent or already-published completion.
func (s *Store) RecordTerminalIntent(ctx context.Context, intent ExperimentTerminalIntent) error {
	ctx, err := s.prepareExperimentFeedOp(ctx, false)
	if err != nil {
		return err
	}
	intent.JobID = sanitizeFeedToken(intent.JobID, 256)
	if intent.JobID == "" {
		return fmt.Errorf("%w: terminal intent requires job_id", ErrInvalidExperiment)
	}
	intent.SwarmID = sanitizeFeedToken(intent.SwarmID, 128)
	intent.TaskName = sanitizeFeedToken(intent.TaskName, 128)
	intent.Outcome = sanitizeFeedToken(intent.Outcome, 64)
	intent.LastError = sanitizeFeedToken(intent.LastError, 256)
	intent.TerminalGen = max(0, intent.TerminalGen)
	intent.IntentKey = sanitizeFeedToken(intent.IntentKey, 300)
	if intent.IntentKey == "" {
		intent.IntentKey = TerminalIntentKey(intent.JobID, intent.TerminalGen)
	}
	if len(intent.PayloadJSON) > maxFeedRetryPayload {
		return fmt.Errorf("%w: terminal intent payload exceeds %d bytes", ErrInvalidExperiment, maxFeedRetryPayload)
	}
	nowNs := time.Now().UTC().UnixNano()
	if intent.CreatedAtNs <= 0 {
		intent.CreatedAtNs = nowNs
	}
	if intent.UpdatedAtNs <= 0 {
		intent.UpdatedAtNs = nowNs
	}
	expIDs := normalizeExperimentIDList(intent.ExperimentIDs)
	return s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		if err := validateScopedAckTargetsTx(ctx, tx, intent.JobID, intent.TerminalGen, nil, intent.IntentKey); err != nil {
			return err
		}
		var alreadyPublished int
		canonicalID := NormalizeCompletionEventID(intent.JobID, intent.TerminalGen, "")
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM jev_experiment_completions
			WHERE job_id = ? AND terminal_gen = ? AND event_id = ?
		`, intent.JobID, intent.TerminalGen, canonicalID).Scan(&alreadyPublished); err != nil {
			return err
		}
		if alreadyPublished > 0 {
			if _, err := tx.ExecContext(ctx, `
				UPDATE jev_experiment_terminal_intents
				SET acknowledged = 1, acked_at_ns = CASE WHEN acked_at_ns = 0 THEN ? ELSE acked_at_ns END, updated_at_ns = ?
				WHERE acknowledged = 0 AND job_id = ? AND terminal_gen = ?
			`, nowNs, nowNs, intent.JobID, intent.TerminalGen); err != nil {
				return err
			}
			return nil
		}
		if len(expIDs) == 0 {
			rows, qErr := tx.QueryContext(ctx, `
				SELECT a.experiment_id, e.state
				FROM jev_experiment_assignments a
				INNER JOIN jev_experiments e ON e.experiment_id = a.experiment_id
				WHERE a.unit_key = ?
			`, intent.JobID)
			if qErr != nil {
				return qErr
			}
			for rows.Next() {
				var eid, state string
				if sErr := rows.Scan(&eid, &state); sErr != nil {
					_ = rows.Close()
					return sErr
				}
				if IsOccupyingExperimentState(state) {
					expIDs = append(expIDs, eid)
				}
			}
			rErr := rows.Err()
			_ = rows.Close()
			if rErr != nil {
				return rErr
			}
			expIDs = normalizeExperimentIDList(expIDs)
		}
		expJSON := marshalStringSliceJSON(expIDs)
		if _, err := tx.ExecContext(ctx, `
			INSERT OR IGNORE INTO jev_experiment_terminal_intents (
				intent_key, job_id, swarm_id, task_name, terminal_gen, outcome,
				experiment_ids_json, payload_json, acknowledged, attempt_count,
				last_error, created_at_ns, updated_at_ns, acked_at_ns
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?, ?, 0)
		`, intent.IntentKey, intent.JobID, intent.SwarmID, intent.TaskName, intent.TerminalGen, intent.Outcome,
			expJSON, intent.PayloadJSON, intent.LastError, intent.CreatedAtNs, intent.UpdatedAtNs); err != nil {
			return err
		}
		if len(expIDs) > 0 {
			if _, err := tx.ExecContext(ctx, `
				UPDATE jev_experiment_terminal_intents
				SET experiment_ids_json = ?, updated_at_ns = ?
				WHERE intent_key = ? AND job_id = ? AND terminal_gen = ? AND acknowledged = 0 AND (experiment_ids_json = '' OR experiment_ids_json = '[]')
			`, expJSON, nowNs, intent.IntentKey, intent.JobID, intent.TerminalGen); err != nil {
				return err
			}
		}
		return nil
	})
}

// UpdateTerminalIntentError records a failed replay attempt and optionally backfills
// discovered experiment IDs on an unacknowledged terminal intent.
func (s *Store) UpdateTerminalIntentError(ctx context.Context, intentKey string, expIDs []string, lastErr string) error {
	ctx, err := s.prepareExperimentFeedOp(ctx, false)
	if err != nil {
		return err
	}
	cleanKey := sanitizeFeedToken(intentKey, 300)
	if cleanKey == "" {
		return nil
	}
	cleanErr := sanitizeFeedToken(lastErr, 256)
	normIDs := normalizeExperimentIDList(expIDs)
	expJSON := ""
	if len(normIDs) > 0 {
		expJSON = marshalStringSliceJSON(normIDs)
	}
	nowNs := time.Now().UTC().UnixNano()
	return s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			UPDATE jev_experiment_terminal_intents
			SET attempt_count = attempt_count + 1,
				last_error = CASE WHEN ? != '' THEN ? ELSE last_error END,
				experiment_ids_json = CASE WHEN ? != '' THEN ? ELSE experiment_ids_json END,
				updated_at_ns = ?
			WHERE intent_key = ? AND acknowledged = 0
		`, cleanErr, cleanErr, expJSON, expJSON, nowNs, cleanKey)
		return err
	})
}

// ListPendingTerminalIntents returns unacknowledged terminal intents ordered oldest-first for replay.
func (s *Store) ListPendingTerminalIntents(ctx context.Context, limit int) ([]ExperimentTerminalIntent, error) {
	return s.ListPendingTerminalIntentsPage(ctx, -1, "", limit)
}

// ListPendingTerminalIntentsPage returns up to limit unacknowledged terminal intents
// strictly after the (afterCreatedAtNs, afterIntentKey) keyset cursor ordered by
// (created_at_ns ASC, intent_key ASC) for stable pagination across all pending jobs.
func (s *Store) ListPendingTerminalIntentsPage(ctx context.Context, afterCreatedAtNs int64, afterIntentKey string, limit int) ([]ExperimentTerminalIntent, error) {
	ctx, err := s.prepareExperimentFeedOp(ctx, true)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 100
	} else if limit > maxFeedPageLimit {
		limit = maxFeedPageLimit
	}
	out := make([]ExperimentTerminalIntent, 0)
	if err := retrySQLiteBusy(ctx, func() error {
		rows, qErr := s.readDB.QueryContext(ctx, `
			SELECT intent_key, job_id, swarm_id, task_name, terminal_gen, outcome,
				experiment_ids_json, payload_json, acknowledged, attempt_count,
				last_error, created_at_ns, updated_at_ns, acked_at_ns
			FROM jev_experiment_terminal_intents
			WHERE acknowledged = 0
				AND (created_at_ns > ? OR (created_at_ns = ? AND intent_key > ?))
			ORDER BY created_at_ns ASC, intent_key ASC
			LIMIT ?
		`, afterCreatedAtNs, afterCreatedAtNs, afterIntentKey, limit)
		if qErr != nil {
			return qErr
		}
		defer rows.Close()
		out = out[:0]
		for rows.Next() {
			var (
				it      ExperimentTerminalIntent
				expJSON string
				acked   int
			)
			if err := rows.Scan(&it.IntentKey, &it.JobID, &it.SwarmID, &it.TaskName, &it.TerminalGen, &it.Outcome,
				&expJSON, &it.PayloadJSON, &acked, &it.AttemptCount, &it.LastError,
				&it.CreatedAtNs, &it.UpdatedAtNs, &it.AckedAtNs); err != nil {
				return err
			}
			it.Acknowledged = acked != 0
			if trimmed := strings.TrimSpace(expJSON); trimmed != "" && trimmed != "[]" {
				_ = json.Unmarshal([]byte(trimmed), &it.ExperimentIDs)
			}
			out = append(out, it)
		}
		return rows.Err()
	}); err != nil {
		return nil, fmt.Errorf("decisions: list pending terminal intents: %w", err)
	}
	return out, nil
}

// ListOpenExperimentGapJobsPage returns up to limit distinct (job_id, terminal_gen)
// keys with unresolved gaps strictly after (afterJobID, afterTerminalGen), ordered
// stably by (job_id ASC, terminal_gen ASC).
func (s *Store) ListOpenExperimentGapJobsPage(ctx context.Context, afterJobID string, afterTerminalGen int, limit int) ([]ExperimentGapJobKey, error) {
	ctx, err := s.prepareExperimentFeedOp(ctx, true)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 100
	} else if limit > maxFeedPageLimit {
		limit = maxFeedPageLimit
	}
	out := make([]ExperimentGapJobKey, 0)
	if err := retrySQLiteBusy(ctx, func() error {
		rows, qErr := s.readDB.QueryContext(ctx, `
			SELECT DISTINCT job_id, terminal_gen
			FROM jev_experiment_gaps
			WHERE resolved = 0
				AND (job_id > ? OR (job_id = ? AND terminal_gen > ?))
			ORDER BY job_id ASC, terminal_gen ASC
			LIMIT ?
		`, afterJobID, afterJobID, afterTerminalGen, limit)
		if qErr != nil {
			return qErr
		}
		defer rows.Close()
		out = out[:0]
		for rows.Next() {
			var k ExperimentGapJobKey
			if sErr := rows.Scan(&k.JobID, &k.TerminalGen); sErr != nil {
				return sErr
			}
			out = append(out, k)
		}
		return rows.Err()
	}); err != nil {
		return nil, fmt.Errorf("decisions: list open experiment gap jobs: %w", err)
	}
	return out, nil
}

// ListOpenExperimentGapsForJob returns EVERY unresolved gap for a specific
// (job_id, terminal_gen) ordered by gap_id ASC with no artificial page cap, so
// multi-trial jobs are never partially grouped or partially repaired.
func (s *Store) ListOpenExperimentGapsForJob(ctx context.Context, jobID string, terminalGen int) ([]ExperimentFeedGap, error) {
	ctx, err := s.prepareExperimentFeedOp(ctx, true)
	if err != nil {
		return nil, err
	}
	cleanJob := sanitizeFeedToken(jobID, 256)
	cleanGen := max(0, terminalGen)
	out := make([]ExperimentFeedGap, 0)
	if err := retrySQLiteBusy(ctx, func() error {
		rows, qErr := s.readDB.QueryContext(ctx, `
			SELECT gap_id, job_id, swarm_id, task_name, experiment_id, stage, terminal_gen,
				attempt_count, resolved, last_error, payload_json, created_at_ns, updated_at_ns, resolved_at_ns
			FROM jev_experiment_gaps
			WHERE resolved = 0 AND job_id = ? AND terminal_gen = ?
			ORDER BY gap_id ASC
		`, cleanJob, cleanGen)
		if qErr != nil {
			return qErr
		}
		defer rows.Close()
		out = out[:0]
		for rows.Next() {
			var (
				g   ExperimentFeedGap
				res int
			)
			if sErr := rows.Scan(&g.GapID, &g.JobID, &g.SwarmID, &g.TaskName, &g.ExperimentID, &g.Stage,
				&g.TerminalGen, &g.AttemptCount, &res, &g.LastError, &g.PayloadJSON, &g.CreatedAtNs, &g.UpdatedAtNs, &g.ResolvedAtNs); sErr != nil {
				return sErr
			}
			g.Resolved = res != 0
			out = append(out, g)
		}
		return rows.Err()
	}); err != nil {
		return nil, fmt.Errorf("decisions: list open experiment gaps for job %q: %w", cleanJob, err)
	}
	return out, nil
}

// HasPendingDurableWork reports whether SQLite holds any unacknowledged terminal
// intents or unresolved telemetry gaps requiring replay on startup.
func (s *Store) HasPendingDurableWork(ctx context.Context) (bool, error) {
	ctx, err := s.prepareExperimentFeedOp(ctx, true)
	if err != nil {
		return false, err
	}
	var pending int
	if err := retrySQLiteBusy(ctx, func() error {
		return s.readDB.QueryRowContext(ctx, `
			SELECT CASE WHEN
				EXISTS(SELECT 1 FROM jev_experiment_terminal_intents WHERE acknowledged = 0)
				OR EXISTS(SELECT 1 FROM jev_experiment_gaps WHERE resolved = 0)
			THEN 1 ELSE 0 END
		`).Scan(&pending)
	}); err != nil {
		return false, fmt.Errorf("decisions: check pending durable work: %w", err)
	}
	return pending != 0, nil
}

func normalizeExperimentIDList(ids []string) []string {
	if len(ids) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(ids))
	out := make([]string, 0, len(ids))
	for _, raw := range ids {
		id := sanitizeFeedToken(raw, 128)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

// HasOpenTelemetryGaps reports whether unresolved telemetry gaps or unacknowledged
// terminal intents block promotion/evaluation for experimentID.
func (s *Store) HasOpenTelemetryGaps(ctx context.Context, experimentID string) (bool, int, error) {
	ctx, err := s.prepareExperimentFeedOp(ctx, true)
	if err != nil {
		return false, 0, err
	}
	eid := sanitizeFeedToken(experimentID, 128)
	var count int
	if err := retrySQLiteBusy(ctx, func() error {
		if eid == "" {
			var gapCount, intentCount int
			if err := s.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM jev_experiment_gaps WHERE resolved = 0`).Scan(&gapCount); err != nil {
				return err
			}
			if err := s.readDB.QueryRowContext(ctx, `
				SELECT COUNT(*) FROM jev_experiment_terminal_intents ti
				WHERE ti.acknowledged = 0
					AND NOT EXISTS (
						SELECT 1 FROM jev_experiment_gaps g
						WHERE g.resolved = 0 AND g.job_id = ti.job_id AND g.terminal_gen = ti.terminal_gen
					)
			`).Scan(&intentCount); err != nil {
				return err
			}
			count = gapCount + intentCount
			return nil
		}
		var gapCount int
		if err := s.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM jev_experiment_gaps WHERE resolved = 0 AND experiment_id = ?`, eid).Scan(&gapCount); err != nil {
			return err
		}
		quotedExpID, _ := json.Marshal(eid)
		rows, qErr := s.readDB.QueryContext(ctx, `
			SELECT ti.experiment_ids_json
			FROM jev_experiment_terminal_intents ti
			WHERE ti.acknowledged = 0
				AND instr(ti.experiment_ids_json, ?) > 0
				AND NOT EXISTS (
					SELECT 1 FROM jev_experiment_gaps g
					WHERE g.resolved = 0 AND g.experiment_id = ? AND g.job_id = ti.job_id AND g.terminal_gen = ti.terminal_gen
				)
		`, string(quotedExpID), eid)
		if qErr != nil {
			return qErr
		}
		defer rows.Close()
		intentCount := 0
		for rows.Next() {
			var expJSON string
			if sErr := rows.Scan(&expJSON); sErr != nil {
				return sErr
			}
			var ids []string
			if uErr := json.Unmarshal([]byte(expJSON), &ids); uErr == nil && slices.Contains(ids, eid) {
				intentCount++
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		count = gapCount + intentCount
		return nil
	}); err != nil {
		return false, 0, fmt.Errorf("decisions: check open telemetry gaps: %w", err)
	}
	return count > 0, count, nil
}

// RetryOpenExperimentGaps replays stored payloads for unresolved gaps, resolving those that commit cleanly.
func (s *Store) RetryOpenExperimentGaps(ctx context.Context, limit int) (resolved int, remaining int, err error) {
	gaps, err := s.ListOpenExperimentGaps(ctx, "", limit)
	if err != nil {
		return 0, 0, err
	}
	now := time.Now().UTC()
	var gapWriteErrs []error
	for _, g := range gaps {
		if strings.TrimSpace(g.PayloadJSON) == "" {
			remaining++
			continue
		}
		var payload gapRetryPayload
		if uErr := json.Unmarshal([]byte(g.PayloadJSON), &payload); uErr != nil {
			remaining++
			continue
		}
		if wErr := s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
			if payload.Trial != nil {
				if err := insertExperimentTrialTx(ctx, tx, *payload.Trial); err != nil {
					return err
				}
			}
			nowNs := now.UnixNano()
			if _, err := tx.ExecContext(ctx, `
				UPDATE jev_experiment_gaps SET resolved = 1, resolved_at_ns = ?, updated_at_ns = ? WHERE gap_id = ?
			`, nowNs, nowNs, g.GapID); err != nil {
				return err
			}
			if payload.Event != nil {
				var otherOpen int
				if err := tx.QueryRowContext(ctx, `
					SELECT COUNT(*) FROM jev_experiment_gaps
					WHERE resolved = 0 AND job_id = ? AND terminal_gen = ?
				`, g.JobID, g.TerminalGen).Scan(&otherOpen); err != nil {
					return err
				}
				if otherOpen == 0 {
					evCopy := *payload.Event
					evCopy.TelemetryComplete = true
					if len(evCopy.MissingDataFlags) > 0 {
						filtered := make([]string, 0, len(evCopy.MissingDataFlags))
						for _, f := range evCopy.MissingDataFlags {
							if f != "incomplete_telemetry" {
								filtered = append(filtered, f)
							}
						}
						evCopy.MissingDataFlags = filtered
					}
					st, err := insertExperimentCompletionTx(ctx, tx, evCopy)
					if err != nil {
						return err
					}
					if st.JobID != g.JobID || st.TerminalGen != g.TerminalGen {
						return fmt.Errorf("%w: replayed gap completion (%s, g%d) does not match gap (%s, g%d)",
							ErrInvalidExperiment, st.JobID, st.TerminalGen, g.JobID, g.TerminalGen)
					}
					if _, err := tx.ExecContext(ctx, `
						UPDATE jev_experiment_terminal_intents
						SET acknowledged = 1, acked_at_ns = ?, updated_at_ns = ?
						WHERE acknowledged = 0 AND job_id = ? AND terminal_gen = ?
					`, nowNs, nowNs, g.JobID, g.TerminalGen); err != nil {
						return err
					}
				}
			}
			return nil
		}); wErr != nil {
			gapCtx, gapCancel := freshExperimentFeedWriteCtx()
			if gErr := s.RecordExperimentGap(gapCtx, ExperimentFeedGap{
				GapID:        g.GapID,
				JobID:        g.JobID,
				SwarmID:      g.SwarmID,
				TaskName:     g.TaskName,
				ExperimentID: g.ExperimentID,
				Stage:        g.Stage,
				TerminalGen:  g.TerminalGen,
				LastError:    wErr.Error(),
				PayloadJSON:  g.PayloadJSON,
			}); gErr != nil {
				gapWriteErrs = append(gapWriteErrs, fmt.Errorf("record gap %s: %w", g.GapID, gErr))
			}
			gapCancel()
			remaining++
			continue
		}
		resolved++
	}
	if len(gapWriteErrs) > 0 {
		return resolved, remaining, errors.Join(gapWriteErrs...)
	}
	return resolved, remaining, nil
}

func validateAndNormalizePolicy(p ExperimentManagementPolicy) (ExperimentManagementPolicy, error) {
	p.ExperimentID = sanitizeFeedToken(p.ExperimentID, 128)
	if p.ExperimentID == "" {
		return ExperimentManagementPolicy{}, fmt.Errorf("%w: policy requires experiment_id", ErrInvalidExperiment)
	}
	p.ManagedBy = strings.ToLower(sanitizeFeedToken(p.ManagedBy, 64))
	p.Creator = sanitizeFeedToken(p.Creator, 128)
	p.PolicyRev = sanitizeFeedToken(p.PolicyRev, 128)
	p.RolloutStage = strings.ToLower(sanitizeFeedToken(p.RolloutStage, 64))
	p.OutcomeClassification = strings.ToLower(sanitizeFeedToken(p.OutcomeClassification, 64))
	p.ExpiryReason = sanitizeFeedToken(p.ExpiryReason, 128)
	if p.AllowedSourceKind != "" {
		norm, ok := NormalizeCompletionSourceKind(p.AllowedSourceKind)
		if !ok || (norm != CompletionSourceProduct && norm != CompletionSourceCoding) {
			return ExperimentManagementPolicy{}, fmt.Errorf("%w: invalid allowed_source_kind %q", ErrInvalidExperiment, p.AllowedSourceKind)
		}
		p.AllowedSourceKind = norm
	} else if p.ManagedBy == ExperimentManagedByTatrix {
		p.AllowedSourceKind = CompletionSourceProduct
	}
	if p.ManagedBy == ExperimentManagedByTatrix {
		if p.Creator == "" || p.PolicyRev == "" {
			return ExperimentManagementPolicy{}, fmt.Errorf("%w: managed_by=%s requires audit creator and policy_rev", ErrInvalidExperiment, ExperimentManagedByTatrix)
		}
		p.AutoGraduateEnabled = true
	} else {
		p.AutoGraduateEnabled = false
	}
	if p.MaxTrials < 0 {
		p.MaxTrials = 0
	}
	if math.IsNaN(p.MaxCostUSD) || math.IsInf(p.MaxCostUSD, 0) || p.MaxCostUSD < 0 {
		p.MaxCostUSD = 0
	}
	if p.MaxDurationSec < 0 {
		p.MaxDurationSec = 0
	}
	if p.UpdatedAtNs <= 0 {
		p.UpdatedAtNs = time.Now().UTC().UnixNano()
	}
	return p, nil
}

func upsertExperimentPolicyTx(ctx context.Context, tx *sql.Tx, p ExperimentManagementPolicy) (ExperimentManagementPolicy, error) {
	norm, err := validateAndNormalizePolicy(p)
	if err != nil {
		return ExperimentManagementPolicy{}, err
	}
	stagesJSON := "{}"
	if len(norm.RolloutStages) > 0 {
		b, mErr := json.Marshal(norm.RolloutStages)
		if mErr != nil {
			return ExperimentManagementPolicy{}, fmt.Errorf("decisions: marshal rollout_stages: %w", mErr)
		}
		stagesJSON = string(b)
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO jev_experiment_policies (
			experiment_id, managed_by, creator, policy_rev, allowed_source_kind, rollout_stage,
			outcome_classification, expiry_reason, rollout_stages_json, max_trials, max_cost_usd,
			max_duration_sec, auto_graduate_enabled, updated_at_ns
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(experiment_id) DO UPDATE SET
			managed_by = excluded.managed_by,
			creator = excluded.creator,
			policy_rev = excluded.policy_rev,
			allowed_source_kind = excluded.allowed_source_kind,
			rollout_stage = CASE WHEN excluded.rollout_stage != '' THEN excluded.rollout_stage ELSE jev_experiment_policies.rollout_stage END,
			outcome_classification = CASE WHEN excluded.outcome_classification != '' THEN excluded.outcome_classification ELSE jev_experiment_policies.outcome_classification END,
			expiry_reason = CASE WHEN excluded.expiry_reason != '' THEN excluded.expiry_reason ELSE jev_experiment_policies.expiry_reason END,
			rollout_stages_json = CASE WHEN excluded.rollout_stages_json != '{}' THEN excluded.rollout_stages_json ELSE jev_experiment_policies.rollout_stages_json END,
			max_trials = excluded.max_trials,
			max_cost_usd = excluded.max_cost_usd,
			max_duration_sec = excluded.max_duration_sec,
			auto_graduate_enabled = excluded.auto_graduate_enabled,
			updated_at_ns = excluded.updated_at_ns
	`, norm.ExperimentID, norm.ManagedBy, norm.Creator, norm.PolicyRev, norm.AllowedSourceKind, norm.RolloutStage,
		norm.OutcomeClassification, norm.ExpiryReason, stagesJSON, norm.MaxTrials, norm.MaxCostUSD,
		norm.MaxDurationSec, boolToInt(norm.AutoGraduateEnabled), norm.UpdatedAtNs)
	if err != nil {
		return ExperimentManagementPolicy{}, err
	}
	saved, err := getExperimentPolicyTx(ctx, tx, norm.ExperimentID)
	if err != nil {
		return ExperimentManagementPolicy{}, err
	}
	if saved == nil {
		return norm, nil
	}
	return *saved, nil
}

func scanExperimentPolicy(sc experimentRowScanner) (ExperimentManagementPolicy, error) {
	var (
		p          ExperimentManagementPolicy
		stagesJSON string
		autoGrad   int
	)
	if err := sc.Scan(
		&p.ExperimentID, &p.ManagedBy, &p.Creator, &p.PolicyRev, &p.AllowedSourceKind, &p.RolloutStage,
		&p.OutcomeClassification, &p.ExpiryReason, &stagesJSON, &p.MaxTrials, &p.MaxCostUSD,
		&p.MaxDurationSec, &autoGrad, &p.UpdatedAtNs,
	); err != nil {
		return ExperimentManagementPolicy{}, err
	}
	p.AutoGraduateEnabled = autoGrad != 0
	if trimmed := strings.TrimSpace(stagesJSON); trimmed != "" && trimmed != "{}" {
		_ = json.Unmarshal([]byte(trimmed), &p.RolloutStages)
	}
	return p, nil
}

func getExperimentPolicyTx(ctx context.Context, tx *sql.Tx, experimentID string) (*ExperimentManagementPolicy, error) {
	p, err := scanExperimentPolicy(tx.QueryRowContext(ctx, `SELECT `+experimentPolicySelectCols+` FROM jev_experiment_policies WHERE experiment_id = ?`, strings.TrimSpace(experimentID)))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "no such table") {
			return nil, nil
		}
		return nil, err
	}
	return &p, nil
}

// SetExperimentPolicy saves Tatrix audit metadata, bounded expiry ceilings, and source_kind policy.
func (s *Store) SetExperimentPolicy(ctx context.Context, policy ExperimentManagementPolicy) (*ExperimentManagementPolicy, error) {
	ctx, err := s.prepareExperimentFeedOp(ctx, false)
	if err != nil {
		return nil, err
	}
	var saved ExperimentManagementPolicy
	if err := s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		st, err := upsertExperimentPolicyTx(ctx, tx, policy)
		if err != nil {
			return err
		}
		saved = st
		return nil
	}); err != nil {
		return nil, err
	}
	return &saved, nil
}

// GetExperimentPolicy loads the persisted management policy for experimentID, returning (nil, nil) if unset.
func (s *Store) GetExperimentPolicy(ctx context.Context, experimentID string) (*ExperimentManagementPolicy, error) {
	ctx, err := s.prepareExperimentFeedOp(ctx, true)
	if err != nil {
		return nil, err
	}
	id := strings.TrimSpace(experimentID)
	if id == "" {
		return nil, nil
	}
	var out *ExperimentManagementPolicy
	if err := retrySQLiteBusy(ctx, func() error {
		p, err := scanExperimentPolicy(s.readDB.QueryRowContext(ctx, `SELECT `+experimentPolicySelectCols+` FROM jev_experiment_policies WHERE experiment_id = ?`, id))
		if errors.Is(err, sql.ErrNoRows) {
			out = nil
			return nil
		}
		if err != nil {
			return err
		}
		out = &p
		return nil
	}); err != nil {
		return nil, fmt.Errorf("decisions: get experiment policy %q: %w", id, err)
	}
	return out, nil
}

// ListExperimentPolicies returns all persisted management policies keyed by experiment_id.
func (s *Store) ListExperimentPolicies(ctx context.Context) (map[string]ExperimentManagementPolicy, error) {
	ctx, err := s.prepareExperimentFeedOp(ctx, true)
	if err != nil {
		return nil, err
	}
	out := make(map[string]ExperimentManagementPolicy)
	if err := retrySQLiteBusy(ctx, func() error {
		rows, err := s.readDB.QueryContext(ctx, `SELECT `+experimentPolicySelectCols+` FROM jev_experiment_policies`)
		if err != nil {
			return err
		}
		defer rows.Close()
		out = make(map[string]ExperimentManagementPolicy)
		for rows.Next() {
			p, scanErr := scanExperimentPolicy(rows)
			if scanErr != nil {
				return scanErr
			}
			out[p.ExperimentID] = p
		}
		return rows.Err()
	}); err != nil {
		return nil, fmt.Errorf("decisions: list experiment policies: %w", err)
	}
	return out, nil
}

// RecordExperimentRolloutStage confirms an independent rollout phase receipt (registration,
// traffic_ramp, bake_graduation, code_fold, or flag_cleanup).
func (s *Store) RecordExperimentRolloutStage(ctx context.Context, experimentID string, receipt ExperimentRolloutReceipt) (*ExperimentManagementPolicy, error) {
	ctx, err := s.prepareExperimentFeedOp(ctx, false)
	if err != nil {
		return nil, err
	}
	id := strings.TrimSpace(experimentID)
	stage := strings.ToLower(sanitizeFeedToken(receipt.Stage, 64))
	if id == "" || stage == "" {
		return nil, fmt.Errorf("%w: rollout receipt requires experiment_id and stage", ErrInvalidExperiment)
	}
	if receipt.ConfirmedAtNs <= 0 {
		receipt.ConfirmedAtNs = time.Now().UTC().UnixNano()
	}
	receipt.Stage = stage
	if receipt.Status == "" {
		receipt.Status = "confirmed"
	}
	var saved *ExperimentManagementPolicy
	if err := s.withExperimentWriteTx(ctx, func(tx *sql.Tx) error {
		cur, err := getExperimentPolicyTx(ctx, tx, id)
		if err != nil {
			return err
		}
		if cur == nil {
			cur = &ExperimentManagementPolicy{ExperimentID: id}
		}
		if cur.RolloutStages == nil {
			cur.RolloutStages = make(map[string]ExperimentRolloutReceipt)
		}
		cur.RolloutStages[stage] = receipt
		cur.RolloutStage = stage
		cur.UpdatedAtNs = receipt.ConfirmedAtNs
		st, err := upsertExperimentPolicyTx(ctx, tx, *cur)
		if err != nil {
			return err
		}
		saved = &st
		return nil
	}); err != nil {
		return nil, err
	}
	return saved, nil
}

// UpsertManagedExperiment registers spec alongside a management policy.
// Only Tatrix-managed experiments (managed_by=tatrix with audit creator & policy_rev)
// default require_approval_for_graduate=false when unspecified; unrelated experiments
// preserve the global default require_approval_for_graduate=true unchanged.
// Updating an existing managed experiment preserves previously confirmed rollout stages.
func (s *Store) UpsertManagedExperiment(ctx context.Context, spec ExperimentSpec, policy ExperimentManagementPolicy) (*ExperimentSpec, *ExperimentManagementPolicy, error) {
	policy.ExperimentID = strings.TrimSpace(spec.ID)
	var existing *ExperimentManagementPolicy
	if policy.ExperimentID != "" {
		if ex, gErr := s.GetExperimentPolicy(ctx, policy.ExperimentID); gErr == nil {
			existing = ex
		}
	}
	if existing != nil {
		if strings.TrimSpace(policy.ManagedBy) == "" && existing.ManagedBy != "" {
			policy.ManagedBy = existing.ManagedBy
			if strings.TrimSpace(policy.Creator) == "" {
				policy.Creator = existing.Creator
			}
			if strings.TrimSpace(policy.PolicyRev) == "" {
				policy.PolicyRev = existing.PolicyRev
			}
		}
		if strings.TrimSpace(policy.AllowedSourceKind) == "" {
			policy.AllowedSourceKind = existing.AllowedSourceKind
		}
		if policy.MaxTrials == 0 {
			policy.MaxTrials = existing.MaxTrials
		}
		if policy.MaxCostUSD == 0 {
			policy.MaxCostUSD = existing.MaxCostUSD
		}
		if policy.MaxDurationSec == 0 {
			policy.MaxDurationSec = existing.MaxDurationSec
		}
		if strings.TrimSpace(policy.OutcomeClassification) == "" {
			policy.OutcomeClassification = existing.OutcomeClassification
		}
		if strings.TrimSpace(policy.ExpiryReason) == "" {
			policy.ExpiryReason = existing.ExpiryReason
		}
	}
	normPolicy, err := validateAndNormalizePolicy(policy)
	if err != nil {
		return nil, nil, err
	}
	if normPolicy.ManagedBy == ExperimentManagedByTatrix {
		if spec.Config.RequireApprovalForGraduate == nil {
			reqFalse := false
			spec.Config.RequireApprovalForGraduate = &reqFalse
		}
		if strings.TrimSpace(spec.Owner) == "" {
			spec.Owner = normPolicy.Creator
		}
		if normPolicy.AllowedSourceKind == "" {
			normPolicy.AllowedSourceKind = CompletionSourceProduct
		}
	}
	mergedStages := make(map[string]ExperimentRolloutReceipt)
	if existing != nil && len(existing.RolloutStages) > 0 {
		maps.Copy(mergedStages, existing.RolloutStages)
	}
	if len(normPolicy.RolloutStages) > 0 {
		maps.Copy(mergedStages, normPolicy.RolloutStages)
	}
	normPolicy.RolloutStages = mergedStages
	if _, exists := normPolicy.RolloutStages[ExperimentStageRegistration]; !exists {
		nowNs := time.Now().UTC().UnixNano()
		normPolicy.RolloutStages[ExperimentStageRegistration] = ExperimentRolloutReceipt{
			Stage:         ExperimentStageRegistration,
			Status:        "confirmed",
			Actor:         normPolicy.Creator,
			Reference:     normPolicy.PolicyRev,
			TreatmentPct:  spec.TreatmentPct,
			ConfirmedAtNs: nowNs,
		}
		if normPolicy.RolloutStage == "" {
			normPolicy.RolloutStage = ExperimentStageRegistration
		}
	}
	savedSpec, err := s.UpsertExperiment(ctx, spec)
	if err != nil {
		return nil, nil, err
	}
	savedPolicy, err := s.SetExperimentPolicy(ctx, normPolicy)
	if err != nil {
		return nil, nil, err
	}
	return savedSpec, savedPolicy, nil
}

// ExperimentRegistry delegation methods for feed, gaps, cursors, and management policies.

func (r *ExperimentRegistry) RecordExperimentCompletion(ctx context.Context, ev ExperimentCompletionEvent) (*ExperimentCompletionEvent, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.RecordExperimentCompletion(ctx, ev)
}

func (r *ExperimentRegistry) PublishExperimentCompletionAtomic(ctx context.Context, ev ExperimentCompletionEvent, trials []ExperimentTrial) (*ExperimentCompletionEvent, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.PublishExperimentCompletionAtomic(ctx, ev, trials)
}

func (r *ExperimentRegistry) PublishCompletionAndAckAtomic(ctx context.Context, ev ExperimentCompletionEvent, resolvedGapIDs []string, intentKey string, now time.Time) (*ExperimentCompletionEvent, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.PublishCompletionAndAckAtomic(ctx, ev, resolvedGapIDs, intentKey, now)
}

func (r *ExperimentRegistry) RecordTerminalIntent(ctx context.Context, intent ExperimentTerminalIntent) error {
	st, err := r.requireStore()
	if err != nil {
		return err
	}
	return st.RecordTerminalIntent(ctx, intent)
}

func (r *ExperimentRegistry) UpdateTerminalIntentError(ctx context.Context, intentKey string, expIDs []string, lastErr string) error {
	st, err := r.requireStore()
	if err != nil {
		return err
	}
	return st.UpdateTerminalIntentError(ctx, intentKey, expIDs, lastErr)
}

func (r *ExperimentRegistry) ListPendingTerminalIntents(ctx context.Context, limit int) ([]ExperimentTerminalIntent, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.ListPendingTerminalIntents(ctx, limit)
}

func (r *ExperimentRegistry) ListPendingTerminalIntentsPage(ctx context.Context, afterCreatedAtNs int64, afterIntentKey string, limit int) ([]ExperimentTerminalIntent, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.ListPendingTerminalIntentsPage(ctx, afterCreatedAtNs, afterIntentKey, limit)
}

func (r *ExperimentRegistry) ListOpenExperimentGapJobsPage(ctx context.Context, afterJobID string, afterTerminalGen int, limit int) ([]ExperimentGapJobKey, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.ListOpenExperimentGapJobsPage(ctx, afterJobID, afterTerminalGen, limit)
}

func (r *ExperimentRegistry) ListOpenExperimentGapsForJob(ctx context.Context, jobID string, terminalGen int) ([]ExperimentFeedGap, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.ListOpenExperimentGapsForJob(ctx, jobID, terminalGen)
}

func (r *ExperimentRegistry) HasPendingDurableWork(ctx context.Context) (bool, error) {
	st, err := r.requireStore()
	if err != nil {
		return false, err
	}
	return st.HasPendingDurableWork(ctx)
}

func (r *ExperimentRegistry) ListExperimentCompletions(ctx context.Context, filter ExperimentCompletionFilter) (ExperimentCompletionFeedPage, error) {
	st, err := r.requireStore()
	if err != nil {
		return ExperimentCompletionFeedPage{}, err
	}
	return st.ListExperimentCompletions(ctx, filter)
}

func (r *ExperimentRegistry) GetExperimentFeedCursor(ctx context.Context, cursorName string) (int64, error) {
	st, err := r.requireStore()
	if err != nil {
		return 0, err
	}
	return st.GetExperimentFeedCursor(ctx, cursorName)
}

func (r *ExperimentRegistry) CommitExperimentFeedCursor(ctx context.Context, cursorName string, seq int64) (int64, error) {
	st, err := r.requireStore()
	if err != nil {
		return 0, err
	}
	return st.CommitExperimentFeedCursor(ctx, cursorName, seq)
}

func (r *ExperimentRegistry) RecordExperimentGap(ctx context.Context, gap ExperimentFeedGap) error {
	st, err := r.requireStore()
	if err != nil {
		return err
	}
	return st.RecordExperimentGap(ctx, gap)
}

func (r *ExperimentRegistry) ResolveExperimentGap(ctx context.Context, gapID string, now time.Time) error {
	st, err := r.requireStore()
	if err != nil {
		return err
	}
	return st.ResolveExperimentGap(ctx, gapID, now)
}

func (r *ExperimentRegistry) ListOpenExperimentGaps(ctx context.Context, experimentID string, limit int) ([]ExperimentFeedGap, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.ListOpenExperimentGaps(ctx, experimentID, limit)
}

func (r *ExperimentRegistry) HasOpenTelemetryGaps(ctx context.Context, experimentID string) (bool, int, error) {
	st, err := r.requireStore()
	if err != nil {
		return false, 0, err
	}
	return st.HasOpenTelemetryGaps(ctx, experimentID)
}

func (r *ExperimentRegistry) RetryOpenExperimentGaps(ctx context.Context, limit int) (int, int, error) {
	st, err := r.requireStore()
	if err != nil {
		return 0, 0, err
	}
	return st.RetryOpenExperimentGaps(ctx, limit)
}

func (r *ExperimentRegistry) SetExperimentPolicy(ctx context.Context, policy ExperimentManagementPolicy) (*ExperimentManagementPolicy, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.SetExperimentPolicy(ctx, policy)
}

func (r *ExperimentRegistry) GetExperimentPolicy(ctx context.Context, experimentID string) (*ExperimentManagementPolicy, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.GetExperimentPolicy(ctx, experimentID)
}

func (r *ExperimentRegistry) ListExperimentPolicies(ctx context.Context) (map[string]ExperimentManagementPolicy, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.ListExperimentPolicies(ctx)
}

func (r *ExperimentRegistry) RecordExperimentRolloutStage(ctx context.Context, experimentID string, receipt ExperimentRolloutReceipt) (*ExperimentManagementPolicy, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, err
	}
	return st.RecordExperimentRolloutStage(ctx, experimentID, receipt)
}

func (r *ExperimentRegistry) UpsertManagedExperiment(ctx context.Context, spec ExperimentSpec, policy ExperimentManagementPolicy) (*ExperimentSpec, *ExperimentManagementPolicy, error) {
	st, err := r.requireStore()
	if err != nil {
		return nil, nil, err
	}
	return st.UpsertManagedExperiment(ctx, spec, policy)
}
