// Package decisions implements a typed Beyond Decisions API client
// (Stubby textproto and optional HTTP keep-alive transports), bounded fail-open
// async shadow evaluation runner, SQLite WAL observation/outcome store,
// Keep/Tune/Toss scorecard calibration engine, and contrastive prompt builders.
package decisions

import (
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// DefaultModel is the primary Beyond Decisions V5-XS recipe.
	DefaultModel = "models/gemini-v5xs-decision"
	// FallbackModel is the GA Beyond Decisions V4-XS fallback & A/B baseline recipe.
	FallbackModel = "models/gemini-v4xs-decisions"
	// DefaultABModel is the baseline model used for 10% A/B shadow sampling.
	DefaultABModel = FallbackModel
	// DefaultABSampleRate is the fraction of shadow calls routed to DefaultABModel.
	DefaultABSampleRate = 0.10
	// DefaultStubbyMethod is the Beyond Decisions unary RPC method.
	DefaultStubbyMethod = "genai.DecisionService.CreateDecision"

	// DefaultHTTPBaseURL is the default REST endpoint for optional HTTP keep-alive transport.
	DefaultHTTPBaseURL = "https://generativelanguage.googleapis.com/v1beta/decisions"
	// DefaultLocalProxyProbeTimeout bounds localhost /health probing during auto transport selection.
	DefaultLocalProxyProbeTimeout = 150 * time.Millisecond
	// DefaultLocalProxyProbeCooldown limits retry probing when the local proxy is unreachable.
	DefaultLocalProxyProbeCooldown = 30 * time.Second
	// DefaultCostRouterTimeout bounds synchronous active cost_router evaluation before fail-open.
	DefaultCostRouterTimeout = 1500 * time.Millisecond
	// DefaultCostRouterGateWindow is the trailing live-outcome window checked before activating cost_router.
	DefaultCostRouterGateWindow = 48 * time.Hour
	// DefaultCostRouterMinAccuracyPct is the minimum trailing live accuracy (%) required to keep cost_router active.
	DefaultCostRouterMinAccuracyPct = 75.0
	// DefaultCostRouterMinSamples is the minimum labeled live outcomes in the gate window before holding cost_router in shadow.
	DefaultCostRouterMinSamples = 20
	// DefaultAdvisoryTimeout bounds asynchronous live dag_reflex and opt-in dissent_triage evaluations.
	DefaultAdvisoryTimeout = 3 * time.Second
	// DefaultDAGReflexMinConf gates live dag_reflex coordinator graph-edit advisories.
	DefaultDAGReflexMinConf = 0.70
	// DefaultDissentRejectMinConf gates opt-in live dissent_triage reject_or_abort escalation advisories.
	DefaultDissentRejectMinConf = 0.50
	// DefaultCircuitBreakerFailures is the consecutive transport error threshold that opens the breaker.
	DefaultCircuitBreakerFailures = 3
	// DefaultCircuitBreakerCooldown is how long the breaker fails open before allowing a half-open probe.
	DefaultCircuitBreakerCooldown = 60 * time.Second

	// DefaultMaxQPS caps outgoing shadow RPC rate at 2.0 queries/sec.
	DefaultMaxQPS = 2.0
	// DefaultMaxConcurrency caps concurrent shadow workers at 4.
	DefaultMaxConcurrency = 4
	// DefaultQueueCap caps buffered async shadow requests at 15 (drop-newest; ~56s < 60s breaker window).
	DefaultQueueCap = 15
	// DefaultCallTimeout bounds each transport invocation.
	DefaultCallTimeout = 15 * time.Second

	// MaxOptionIDLen bounds sanitized Choice option IDs (1..128 ASCII chars).
	MaxOptionIDLen = 128
	// MaxChoiceOptions strictly caps Choice questions at <64 options (63 max).
	MaxChoiceOptions = 63
	// MaxQuestionIDLen bounds Beyond question keys ([A-Za-z0-9_-]{1,64}).
	MaxQuestionIDLen = 64
	// MaxQuestions bounds questions per CreateDecisionRequest per Beyond spec.
	MaxQuestions = 1000
	// DefaultCompactInputBytes bounds compacted/redacted prompt input bytes.
	DefaultCompactInputBytes = 4096

	// ModeOff disables the async ShadowRunner (the public default when neither the
	// active ModelProfile nor NECTERE_JEV_MODE/NECTERE_DECISIONS_MODE enables shadow mode).
	ModeOff = "off"
	// ModeShadow runs async non-blocking shadow evaluations.
	ModeShadow = "shadow"

	// TransportAuto prefers a configured local persistent proxy when healthy,
	// falls back to Stubby CLI when both StubbyTarget and the binary are available,
	// and otherwise fails open immediately with ErrDecisionsUnavailable.
	TransportAuto = "auto"
	// TransportStubby invokes Beyond DecisionService via Stubby CLI textproto.
	TransportStubby = "stubby"
	// TransportHTTP invokes Decisions REST API via HTTP/1.1+2 keep-alive client.
	TransportHTTP = "http"

	// EnvActiveHooks selects comma-separated hooks allowed to actuate or emit live advisories
	// (default: empty/shadow-only; dag_reflex, branch_prune, wake_router, and external
	// cost_router are retired from defaults). Set to "none" or "shadow" to keep
	// every hook strictly in shadow mode.
	EnvActiveHooks = "NECTERE_JEV_ACTIVE_HOOKS"
	// EnvDAGReflexMinConf overrides DefaultDAGReflexMinConf in (0, 1].
	EnvDAGReflexMinConf = "NECTERE_JEV_DAG_REFLEX_MIN_CONF"
	// EnvDissentRejectMinConf overrides DefaultDissentRejectMinConf in (0, 1].
	EnvDissentRejectMinConf = "NECTERE_JEV_DISSENT_REJECT_MIN_CONF"
	// EnvCostRouterMinAccuracyPct overrides DefaultCostRouterMinAccuracyPct in [0, 100] (0 disables the gate).
	EnvCostRouterMinAccuracyPct = "NECTERE_JEV_COST_ROUTER_MIN_ACCURACY_PCT"
	// EnvCostRouterGateWindowHours overrides DefaultCostRouterGateWindow in positive hours.
	EnvCostRouterGateWindowHours = "NECTERE_JEV_COST_ROUTER_GATE_WINDOW_HOURS"
	// EnvCostRouterGateMinSamples overrides DefaultCostRouterMinSamples (positive int).
	EnvCostRouterGateMinSamples = "NECTERE_JEV_COST_ROUTER_GATE_MIN_SAMPLES"

	// Canonical hook names for all 8 prompt builders.
	HookDAGReflex       = "dag_reflex"
	HookPlanLint        = "plan_lint"
	HookCostRouter      = "cost_router"
	HookDissentTriage   = "dissent_triage"
	HookBranchPrune     = "branch_prune"
	HookTaskStartRouter = "task_start_router"
	HookModelTaper      = "model_taper"
	HookContextCompact  = "context_compact"

	// Strictly isolated dynamic model tapering experiment categories.
	// thinking_effort and model_tier trials MUST NEVER be mixed or compared across categories.
	CategoryThinkingEffort = "thinking_effort"
	CategoryModelTier      = "model_tier"

	// Scorecard verdicts.
	VerdictKeep             = "KEEP"
	VerdictTune             = "TUNE"
	VerdictToss             = "TOSS"
	VerdictInsufficientData = "INSUFFICIENT_DATA"

	// ShadowDBFileName is the SQLite WAL database file name.
	ShadowDBFileName = "jev_shadow.db"
)

// AllHooks lists all 8 supported Jev shadow decision hooks in canonical order.
var AllHooks = []string{
	HookDAGReflex,
	HookPlanLint,
	HookCostRouter,
	HookDissentTriage,
	HookBranchPrune,
	HookTaskStartRouter,
	HookModelTaper,
	HookContextCompact,
}

// QuestionType identifies the Beyond Decisions question primitive.
type QuestionType string

const (
	QuestionTypeNoul   QuestionType = "noul"
	QuestionTypeChoice QuestionType = "choice"
	QuestionTypeScore  QuestionType = "score"
)

// TextContent mirrors genai.TextContent in Beyond Decisions protos.
type TextContent struct {
	Text string `json:"text"`
}

// Content mirrors genai.Content with text payload.
type Content struct {
	Text *TextContent `json:"text,omitempty"`
}

// NewTextContent constructs a Content block carrying plain text.
func NewTextContent(text string) Content {
	return Content{Text: &TextContent{Text: text}}
}

// NoulCriteria provides explicit contrastive descriptions for true/false outcomes.
type NoulCriteria struct {
	TrueDescription  string `json:"true_description,omitempty"`
	FalseDescription string `json:"false_description,omitempty"`
}

// NoulQuestion evaluates a binary true/false proposition with calibrated probability.
type NoulQuestion struct {
	Criteria *NoulCriteria `json:"criteria,omitempty"`
}

// ChoiceQuestion picks the best match from 2..63 mutually exclusive options.
type ChoiceQuestion struct {
	Criteria           map[string]string `json:"criteria"`
	OrderedIDs         []string          `json:"-"`
	IncludeNoneOfAbove bool              `json:"include_none_of_above,omitempty"`
}

// ScoreQuestion grades input on a 0-based ordered discrete rubric (0..N-1).
type ScoreQuestion struct {
	Criteria []string `json:"criteria"`
}

// Question specifies one named Beyond Decisions question.
// Pointer fields are grouped first to keep scalar tail compact.
type Question struct {
	Noul         *NoulQuestion   `json:"noul,omitempty"`
	Choice       *ChoiceQuestion `json:"choice,omitempty"`
	Score        *ScoreQuestion  `json:"score,omitempty"`
	Instructions []Content       `json:"instructions,omitempty"`
}

// Type returns QuestionTypeNoul, QuestionTypeChoice, or QuestionTypeScore.
func (q Question) Type() QuestionType {
	v, _ := TryF5QuestionType(q.Noul != nil, q.Choice != nil, q.Score != nil)
	return QuestionType(v)
}

// CreateDecisionRequest mirrors genai.DecisionService.CreateDecisionRequest.
type CreateDecisionRequest struct {
	Questions     map[string]Question `json:"questions"`
	QuestionOrder []string            `json:"-"`
	Input         []Content           `json:"input"`
	Model         string              `json:"model"`
	ExecutionMode string              `json:"execution_mode,omitempty"`
	Temperature   float64             `json:"temperature,omitempty"`
}

// NoulAnswer carries calibrated boolean output from NoulQuestion.
type NoulAnswer struct {
	Value              bool    `json:"value"`
	Noul               float64 `json:"noul"`
	TrueProbability    float64 `json:"true_probability"`
	FalseProbability   float64 `json:"false_probability"`
	TrueLogLikelihood  float64 `json:"true_log_likelihood,omitempty"`
	FalseLogLikelihood float64 `json:"false_log_likelihood,omitempty"`
}

// ChoiceAnswer carries the winning option ID and per-option distribution.
type ChoiceAnswer struct {
	Probabilities  map[string]float64 `json:"probabilities,omitempty"`
	LogLikelihoods map[string]float64 `json:"log_likelihoods,omitempty"`
	Choice         string             `json:"choice"`
}

// ScoreAnswer carries expected score, most likely level, variance, and distribution.
type ScoreAnswer struct {
	Probabilities   map[int]float64 `json:"probabilities,omitempty"`
	Legend          map[int]string  `json:"legend,omitempty"`
	LogLikelihoods  map[int]float64 `json:"log_likelihoods,omitempty"`
	Score           float64         `json:"score"`
	Variance        float64         `json:"variance,omitempty"`
	MostLikelyLevel int             `json:"most_likely_level"`
}

// Answer holds one calibrated response entry for a question ID.
type Answer struct {
	Noul                    *NoulAnswer   `json:"noul,omitempty"`
	Choice                  *ChoiceAnswer `json:"choice,omitempty"`
	Score                   *ScoreAnswer  `json:"score,omitempty"`
	Confidence              float64       `json:"confidence"`
	Applicability           float64       `json:"applicability"`
	AbstentionLogLikelihood float64       `json:"abstention_log_likelihood,omitempty"`
}

// PromptFeedback mirrors Beyond's input safety policy feedback.
type PromptFeedback struct {
	BlockReason        string `json:"block_reason,omitempty"`
	BlockReasonMessage string `json:"block_reason_message,omitempty"`
}

// IsBlocked reports true if an input safety filter blocked scoring.
func (pf *PromptFeedback) IsBlocked() bool {
	if pf == nil {
		return false
	}
	r := strings.TrimSpace(strings.ToUpper(pf.BlockReason))
	return r != "" && r != "BLOCK_REASON_UNSPECIFIED" && r != "0"
}

// Usage mirrors Interaction.Usage token accounting.
type Usage struct {
	InputTokensByModality map[string]int64 `json:"input_tokens_by_modality,omitempty"`
	TotalInputTokens      int64            `json:"total_input_tokens"`
	TotalOutputTokens     int64            `json:"total_output_tokens"`
	TotalTokens           int64            `json:"total_tokens"`
}

// CreateDecisionResponse mirrors genai.DecisionService.CreateDecisionResponse.
type CreateDecisionResponse struct {
	Answers        map[string]Answer `json:"answers,omitempty"`
	PromptFeedback *PromptFeedback   `json:"prompt_feedback,omitempty"`
	Usage          *Usage            `json:"usage,omitempty"`
}

// PromptSpec bundles a constructed CreateDecisionRequest with hook metadata.
type PromptSpec struct {
	Hook              string
	PrimaryQuestionID string
	InputDigest       string
	Request           CreateDecisionRequest
}

// ShadowMeta attaches correlation context to an async shadow evaluation.
type ShadowMeta struct {
	DecisionID    string
	SwarmID       string
	TaskName      string
	RunID         string
	NodeID        string
	BaselineLabel string
	BaselineBool  *bool
}

// ShadowRequest submits a prompt evaluation to ShadowRunner.
type ShadowRequest struct {
	Meta ShadowMeta
	Spec PromptSpec
}

// Observation records a single shadow decision evaluation persisted in jev_observations.
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type Observation struct {
	PredictedBool  *bool              `json:"predicted_bool,omitempty"`
	PredictedScore *float64           `json:"predicted_score,omitempty"`
	Probabilities  map[string]float64 `json:"probabilities,omitempty"`
	CreatedAt      time.Time          `json:"created_at"`
	DecisionID     string             `json:"decision_id"`
	Hook           string             `json:"hook"`
	QuestionID     string             `json:"question_id"`
	QuestionType   string             `json:"question_type"`
	Model          string             `json:"model"`
	ABGroup        string             `json:"ab_group"`
	SwarmID        string             `json:"swarm_id,omitempty"`
	TaskName       string             `json:"task_name,omitempty"`
	RunID          string             `json:"run_id,omitempty"`
	NodeID         string             `json:"node_id,omitempty"`
	PredictedLabel string             `json:"predicted_label"`
	BlockReason    string             `json:"block_reason,omitempty"`
	ErrorText      string             `json:"error_text,omitempty"`
	InputDigest    string             `json:"input_digest,omitempty"`
	PredictedProb  float64            `json:"predicted_prob"`
	Confidence     float64            `json:"confidence"`
	Applicability  float64            `json:"applicability"`
	LatencyMs      int64              `json:"latency_ms"`
	InputTokens    int64              `json:"input_tokens"`
	FallbackUsed   bool               `json:"fallback_used"`
	Blocked        bool               `json:"blocked"`
}

// Outcome records baseline decision and/or later ground-truth outcome in jev_outcomes.
type Outcome struct {
	BaselineBool   *bool     `json:"baseline_bool,omitempty"`
	ActualBool     *bool     `json:"actual_bool,omitempty"`
	OutcomeSuccess *bool     `json:"outcome_success,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	DecisionID     string    `json:"decision_id"`
	Hook           string    `json:"hook,omitempty"`
	BaselineLabel  string    `json:"baseline_label,omitempty"`
	ActualLabel    string    `json:"actual_label,omitempty"`
	Notes          string    `json:"notes,omitempty"`
}

// JoinedEvaluation pairs an Observation with its optional Outcome row.
type JoinedEvaluation struct {
	Outcome     *Outcome
	Observation Observation
}

// DisagreementRecord captures a prediction that diverged from baseline or actual outcome.
type DisagreementRecord struct {
	CreatedAt      time.Time `json:"created_at"`
	DecisionID     string    `json:"decision_id"`
	Hook           string    `json:"hook"`
	Model          string    `json:"model"`
	QuestionType   string    `json:"question_type"`
	PredictedLabel string    `json:"predicted_label"`
	BaselineLabel  string    `json:"baseline_label,omitempty"`
	ActualLabel    string    `json:"actual_label,omitempty"`
	TargetLabel    string    `json:"target_label"`
	SwarmID        string    `json:"swarm_id,omitempty"`
	TaskName       string    `json:"task_name,omitempty"`
	Confidence     float64   `json:"confidence"`
}

// ABArmStats summarizes performance and calibration for one A/B model cohort.
type ABArmStats struct {
	Model              string  `json:"model"`
	N                  int     `json:"n"`
	ErrorCount         int     `json:"error_count"`
	ErrorRate          float64 `json:"error_rate"`
	P50LatencyMs       float64 `json:"p50_latency_ms"`
	P95LatencyMs       float64 `json:"p95_latency_ms"`
	P50Tokens          float64 `json:"p50_tokens"`
	P95Tokens          float64 `json:"p95_tokens"`
	AgreementPct       float64 `json:"agreement_pct"`
	OutcomeAccuracyPct float64 `json:"outcome_accuracy_pct"`
	PrecisionHiConf    float64 `json:"precision_hi_conf"`
	Brier              float64 `json:"brier"`
	ECE                float64 `json:"ece"`
}

// ABDelta reports V5-XS minus V4-XS metric deltas.
type ABDelta struct {
	AgreementPct       float64 `json:"agreement_pct"`
	OutcomeAccuracyPct float64 `json:"outcome_accuracy_pct"`
	PrecisionHiConf    float64 `json:"precision_hi_conf"`
	P50LatencyMs       float64 `json:"p50_latency_ms"`
	P95LatencyMs       float64 `json:"p95_latency_ms"`
	P50Tokens          float64 `json:"p50_tokens"`
	Brier              float64 `json:"brier"`
	ECE                float64 `json:"ece"`
	ErrorRate          float64 `json:"error_rate"`
}

// ABComparison compares gemini-v5xs-decision against gemini-v4xs-decisions.
type ABComparison struct {
	V5XS  ABArmStats `json:"v5xs"`
	V4XS  ABArmStats `json:"v4xs"`
	Delta ABDelta    `json:"delta"`
}

// ECEBin captures statistics for one uniform calibration bin in [0, 1].
type ECEBin struct {
	BinIndex      int     `json:"bin_index"`
	Lower         float64 `json:"lower"`
	Upper         float64 `json:"upper"`
	Count         int     `json:"count"`
	AvgConfidence float64 `json:"avg_confidence"`
	Accuracy      float64 `json:"accuracy"`
}

// Scorecard aggregates shadow telemetry, calibration, A/B comparison, and verdict.
type Scorecard struct {
	RecentDisagreements  []DisagreementRecord `json:"recent_disagreements,omitempty"`
	ECEBins              []ECEBin             `json:"ece_bins,omitempty"`
	Hook                 string               `json:"hook,omitempty"`
	Verdict              string               `json:"verdict"`
	VerdictReason        string               `json:"verdict_reason,omitempty"`
	AB                   ABComparison         `json:"ab"`
	N                    int                  `json:"n"`
	ErrorCount           int                  `json:"error_count"`
	BlockedCount         int                  `json:"blocked_count"`
	MatchedBaselineCount int                  `json:"matched_baseline_count"`
	AgreementCount       int                  `json:"agreement_count"`
	MatchedOutcomeCount  int                  `json:"matched_outcome_count"`
	OutcomeCorrectCount  int                  `json:"outcome_correct_count"`
	HiConfCount          int                  `json:"hi_conf_count"`
	HiConfCorrectCount   int                  `json:"hi_conf_correct_count"`
	FalseAcceptCount     int                  `json:"false_accept_count"`
	FalseDenyCount       int                  `json:"false_deny_count"`
	ErrorRate            float64              `json:"error_rate"`
	ErrorRatePct         float64              `json:"error_rate_pct"`
	P50LatencyMs         float64              `json:"p50_latency_ms"`
	P95LatencyMs         float64              `json:"p95_latency_ms"`
	P50Tokens            float64              `json:"p50_tokens"`
	P95Tokens            float64              `json:"p95_tokens"`
	AgreementPct         float64              `json:"agreement_pct"`
	OutcomeAccuracyPct   float64              `json:"outcome_accuracy_pct"`
	HiConfThreshold      float64              `json:"hi_conf_threshold"`
	PrecisionHiConf      float64              `json:"precision_hi_conf"`
	PrecisionHiConfPct   float64              `json:"precision_hi_conf_pct"`
	FalseAcceptRate      float64              `json:"false_accept_rate"`
	FalseDenyRate        float64              `json:"false_deny_rate"`
	Brier                float64              `json:"brier"`
	ECE                  float64              `json:"ece"`
}

// ScorecardFilter scopes queries in Store and ComputeScorecard.
// Pointer-containing fields are grouped before scalar fields for GC efficiency.
type ScorecardFilter struct {
	ExcludeRunIDs           []string
	Since                   time.Time
	Hook                    string
	Model                   string
	HiConfThreshold         float64
	DisagreementLimit       int
	IncludeBaselineFallback bool
}

// ScorecardThresholds configures KEEP / TUNE / TOSS / INSUFFICIENT_DATA decisions.
type ScorecardThresholds struct {
	MinSamples          int
	MaxErrorRateForKeep float64
	MaxErrorRateForTune float64
	MinAccuracyForKeep  float64
	MinAccuracyForToss  float64
	MinHiConfPrecKeep   float64
	MaxBrierForKeep     float64
	MaxBrierForToss     float64
	MaxECEForKeep       float64
	MaxFalseAcceptKeep  float64
	MaxFalseAcceptToss  float64
	MaxP95LatencyMsToss float64
}

// DefaultScorecardThresholds returns standard production promotion thresholds.
func DefaultScorecardThresholds() ScorecardThresholds {
	d, err := TryF5DefaultScorecardThresholds()
	if err != nil {
		return ScorecardThresholds{MinSamples: 10, MaxErrorRateForKeep: 0.05, MaxErrorRateForTune: 0.25, MinAccuracyForKeep: 85.0, MinAccuracyForToss: 55.0, MinHiConfPrecKeep: 0.90, MaxBrierForKeep: 0.15, MaxBrierForToss: 0.35, MaxECEForKeep: 0.08, MaxFalseAcceptKeep: 0.10, MaxFalseAcceptToss: 0.30, MaxP95LatencyMsToss: 5000.0}
	}
	return ScorecardThresholds{
		MinSamples: int(d.MinSamples), MaxErrorRateForKeep: d.MaxErrorRateForKeep, MaxErrorRateForTune: d.MaxErrorRateForTune,
		MinAccuracyForKeep: d.MinAccuracyForKeep, MinAccuracyForToss: d.MinAccuracyForToss, MinHiConfPrecKeep: d.MinHiConfPrecKeep,
		MaxBrierForKeep: d.MaxBrierForKeep, MaxBrierForToss: d.MaxBrierForToss, MaxECEForKeep: d.MaxEceForKeep,
		MaxFalseAcceptKeep: d.MaxFalseAcceptKeep, MaxFalseAcceptToss: d.MaxFalseAcceptToss, MaxP95LatencyMsToss: d.MaxP95LatencyMsToss,
	}
}

// SanitizeQuestionID normalizes a Beyond question key to ^[A-Za-z0-9_-]{1,64}$.
func SanitizeQuestionID(raw string) string {
	s := strings.TrimSpace(raw)
	if !utf8.ValidString(s) {
		var b strings.Builder
		for i := 0; i < len(s) && i < MaxQuestionIDLen; i++ {
			if c := s[i]; (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
				b.WriteByte(c)
			} else {
				b.WriteByte('_')
			}
		}
		if b.Len() == 0 {
			return "q"
		}
		return b.String()
	}
	if out, err := TryF5SanitizeQuestionId(decFariUtf8(s, 256)); err == nil {
		return out
	}
	return "q"
}

// SanitizeOptionID normalizes a Choice option ID to 1..128 safe ASCII bytes.
func SanitizeOptionID(raw string) string {
	s := strings.TrimSpace(raw)
	if len(s) > 512 || !utf8.ValidString(s) {
		buf := make([]byte, 0, min(len(s), MaxOptionIDLen))
		for i := 0; i < len(s) && len(buf) < MaxOptionIDLen; i++ {
			if s[i] < 0x80 {
				buf = append(buf, s[i])
			}
		}
		s = string(buf)
	}
	if out, err := TryF5SanitizeOptionId(s); err == nil {
		return out
	}
	return "opt"
}

// SanitizeChoiceCriteria normalizes option IDs to unique 1..128 ASCII chars,
// strictly caps total options at <64 (MaxChoiceOptions=63), and guarantees
// non-empty option descriptions. Returns sanitized map, deterministic key order,
// and reverse map from sanitized ID -> original option ID.
func SanitizeChoiceCriteria(criteria map[string]string, preferredOrder []string) (map[string]string, []string, map[string]string) {
	if len(criteria) == 0 {
		return nil, nil, nil
	}
	rawOrder := make([]string, 0, len(criteria))
	seenRaw := make(map[string]bool, len(criteria))
	for _, k := range preferredOrder {
		if _, ok := criteria[k]; ok && !seenRaw[k] {
			seenRaw[k] = true
			rawOrder = append(rawOrder, k)
		}
	}
	var extra []string
	for k := range criteria {
		if !seenRaw[k] {
			extra = append(extra, k)
		}
	}
	slices.Sort(extra)
	rawOrder = append(rawOrder, extra...)
	if len(rawOrder) > MaxChoiceOptions {
		rawOrder = rawOrder[:MaxChoiceOptions]
	}
	inKeys := make([]string, len(rawOrder))
	for i, orig := range rawOrder {
		inKeys[i] = SanitizeOptionID(orig)
	}
	order, _ := TryF5DedupeSanitizedOptionIds(inKeys)
	sanitized := make(map[string]string, len(order))
	reverse := make(map[string]string, len(order))
	for i, cand := range order {
		orig := rawOrder[i]
		desc := strings.TrimSpace(criteria[orig])
		if desc == "" {
			desc = cand
		}
		sanitized[cand] = desc
		reverse[cand] = orig
	}
	return sanitized, order, reverse
}

var (
	rePrivateKeyBlock = regexp.MustCompile(`(?s)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----`)
	reAuthHeader      = regexp.MustCompile(`(?i)(authorization\s*[:=]\s*(?:bearer|basic|token)\s+)\S+`)
	reBearerToken     = regexp.MustCompile(`(?i)\b(bearer\s+)[A-Za-z0-9._~+/=-]{8,}`)
	reNexExecToken    = regexp.MustCompile(`nexexec1\.[A-Za-z0-9._-]+`)
	reGoogleAPIKey    = regexp.MustCompile(`AIza[0-9A-Za-z_-]{16,}`)
	reKnownPrefixTok  = regexp.MustCompile(`\b(?:sk|pk|rk)-[A-Za-z0-9_-]{16,}|\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{16,}|\bxox[baprs]-[A-Za-z0-9-]{10,}|\bya29\.[A-Za-z0-9._-]{16,}`)
	reKVSecret        = regexp.MustCompile(`(?i)(\b(?:password|passwd|secret|api_key|apikey|access_token|auth_token|refresh_token|csrf_token|private_key|client_secret|bearer_token)\b\s*[:=]\s*)(?:"[^"]*"|'[^']*'|[^\s,;}\]]+)`)
	reMultiBlankLines = regexp.MustCompile(`\n{3,}`)
)

// RedactAndCompact strips credentials/secrets, removes control characters,
// and bounds text length to maxBytes while preserving head and tail context.
func RedactAndCompact(input string, maxBytes int) string {
	if maxBytes <= 0 {
		maxBytes = DefaultCompactInputBytes
	}
	s := strings.ReplaceAll(input, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	s = rePrivateKeyBlock.ReplaceAllString(s, "[REDACTED_PRIVATE_KEY]")
	s = reAuthHeader.ReplaceAllString(s, "$1[REDACTED]")
	s = reBearerToken.ReplaceAllString(s, "$1[REDACTED]")
	s = reNexExecToken.ReplaceAllString(s, "nexexec1.[REDACTED]")
	s = reGoogleAPIKey.ReplaceAllString(s, "[REDACTED_API_KEY]")
	s = reKnownPrefixTok.ReplaceAllString(s, "[REDACTED_TOKEN]")
	s = reKVSecret.ReplaceAllString(s, "$1[REDACTED]")

	var clean strings.Builder
	clean.Grow(len(s))
	for _, r := range s {
		if r == '\n' || r == '\t' || (r >= 0x20 && r != 0x7f) {
			clean.WriteRune(r)
		}
	}
	out := strings.TrimSpace(reMultiBlankLines.ReplaceAllString(clean.String(), "\n\n"))
	if len(out) <= maxBytes {
		return out
	}
	const marker = "\n...[truncated]...\n"
	if maxBytes <= len(marker)+16 {
		return trimUTF8Prefix(out, maxBytes)
	}
	remain := maxBytes - len(marker)
	headLen := (remain * 2) / 3
	tailLen := remain - headLen
	head := trimUTF8Prefix(out, headLen)
	tail := trimUTF8Suffix(out, tailLen)
	return head + marker + tail
}

func trimUTF8Prefix(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && !utf8.RuneStart(s[maxBytes]) {
		maxBytes--
	}
	return s[:maxBytes]
}

func trimUTF8Suffix(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	start := len(s) - maxBytes
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	return s[start:]
}

func digestText(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

func cloneProbMap(in map[string]float64) map[string]float64 {
	if len(in) == 0 {
		return nil
	}
	return maps.Clone(in)
}
