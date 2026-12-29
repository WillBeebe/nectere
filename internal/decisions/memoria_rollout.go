package decisions

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/decisions/internal/rolloutf5"
)

const (
	// MemoriaRolloutSchemaVersion identifies the D3 opt-in rollout config schema.
	MemoriaRolloutSchemaVersion = "memoria-duration-up-rollout-v1"

	// EnvMemoriaMode selects the explicit daemon Memoria duration mode.
	// Any non-empty explicit value overrides an opt-in rollout config.
	// When unset and no valid opt-in rollout is configured, the default is forecast.
	EnvMemoriaMode = "NECTERE_COGITAMUS_MEMORIA"

	// EnvMemoriaRolloutConfig points to an optional regular JSON file containing a
	// MemoriaRolloutConfig. Unset, missing, or invalid configs fail closed to forecast.
	EnvMemoriaRolloutConfig = "NECTERE_COGITAMUS_MEMORIA_ROLLOUT_CONFIG"

	// MemoriaRolloutDefaultMode is the unpromoted baseline mode.
	MemoriaRolloutDefaultMode = "forecast"

	// MemoriaRolloutModeActive labels an actively treated rollout root (one-sided upward only).
	MemoriaRolloutModeActive = "duration-up-rollout"

	// MemoriaRolloutPolicyDurationUp is the sole policy kind eligible for this rollout.
	// Two-sided, rework, taper, partner, and dispatch policies cannot graduate by association.
	MemoriaRolloutPolicyDurationUp = "duration-up"

	// MemoriaRolloutMinStageDurationSeconds is the minimum 24-hour soak per canary stage.
	MemoriaRolloutMinStageDurationSeconds int64 = rolloutf5.MinElapsedSeconds

	// MemoriaRolloutMinNewTreatedRoots is the minimum new treated roots per canary stage.
	MemoriaRolloutMinNewTreatedRoots = rolloutf5.MinTreatedRoots

	// MemoriaRolloutMinHoldbackRoots is the minimum matched holdback roots monitored per canary stage.
	MemoriaRolloutMinHoldbackRoots = rolloutf5.MinHoldbackRoots

	// maxMemoriaRolloutConfigBytes caps rollout config file reads at 1 MiB.
	maxMemoriaRolloutConfigBytes = 1 << 20

	// emptyRolloutCatalogSHA256 is SHA-256("[]"); rejected to match D1 protocol validation.
	emptyRolloutCatalogSHA256 = "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945"
)

// MemoriaRolloutStage enumerates the discrete 0 -> 5 -> 25 -> 100 canary stages.
type MemoriaRolloutStage string

const (
	MemoriaRolloutStageOff        MemoriaRolloutStage = "off"
	MemoriaRolloutStageCanary5    MemoriaRolloutStage = "canary_5"
	MemoriaRolloutStageCanary25   MemoriaRolloutStage = "canary_25"
	MemoriaRolloutStageFull100    MemoriaRolloutStage = "full_100"
	MemoriaRolloutStageRolledBack MemoriaRolloutStage = "rolled_back"
)

// Valid reports whether s is a recognized rollout stage.
func (s MemoriaRolloutStage) Valid() bool {
	switch s {
	case MemoriaRolloutStageOff, MemoriaRolloutStageCanary5, MemoriaRolloutStageCanary25, MemoriaRolloutStageFull100, MemoriaRolloutStageRolledBack:
		return true
	default:
		return false
	}
}

// IsActive reports whether s permits treating roots in [0, Percent()).
func (s MemoriaRolloutStage) IsActive() bool {
	return s == MemoriaRolloutStageCanary5 || s == MemoriaRolloutStageCanary25 || s == MemoriaRolloutStageFull100
}

// Percent returns the treatment bucket percentage for s (0, 5, 25, or 100).
func (s MemoriaRolloutStage) Percent() int {
	switch s {
	case MemoriaRolloutStageCanary5:
		return 5
	case MemoriaRolloutStageCanary25:
		return 25
	case MemoriaRolloutStageFull100:
		return 100
	default:
		return 0
	}
}

// Next returns the sole permitted next forward canary stage via the compiled
// Fari rollout transition policy. Rolled-back and full_100 stages cannot advance.
func (s MemoriaRolloutStage) Next() (MemoriaRolloutStage, bool) {
	next, ok := rolloutf5.NextStage(string(s))
	if !ok {
		return "", false
	}
	return MemoriaRolloutStage(next), true
}

// MemoriaRolloutRole classifies a root's rollout bucket outcome.
type MemoriaRolloutRole string

const (
	MemoriaRolloutRoleForecast         MemoriaRolloutRole = "forecast"
	MemoriaRolloutRoleHoldback         MemoriaRolloutRole = "holdback"
	MemoriaRolloutRoleTreatment        MemoriaRolloutRole = "treatment"
	MemoriaRolloutRoleExplicitOverride MemoriaRolloutRole = "explicit_override"
)

var (
	// ErrInvalidMemoriaRollout indicates a malformed, unapproved, or out-of-policy rollout config.
	ErrInvalidMemoriaRollout = errors.New("decisions: invalid memoria rollout config")
	// ErrMemoriaRolloutTransition indicates a blocked or unacknowledged stage transition.
	ErrMemoriaRolloutTransition = errors.New("decisions: memoria rollout transition blocked")
)

// MemoriaRolloutReview records the independent human review required alongside a D2 report.
// Reviewer and ReviewRef are omitted from MemoriaRolloutSummary.
type MemoriaRolloutReview struct {
	Reviewer       string `json:"reviewer"`
	ReviewRef      string `json:"review_ref"`
	CostSource     string `json:"cost_source"`
	ApprovedAtUnix int64  `json:"approved_at_unix"`
	Independent    bool   `json:"independent"`
}

// MemoriaRolloutAck records explicit operator acknowledgment of a single forward transition.
type MemoriaRolloutAck struct {
	RolloutID      string              `json:"rollout_id"`
	ProtocolDigest string              `json:"protocol_digest"`
	Operator       string              `json:"operator"`
	Note           string              `json:"note,omitempty"`
	FromStage      MemoriaRolloutStage `json:"from_stage"`
	ToStage        MemoriaRolloutStage `json:"to_stage"`
	AckAtUnix      int64               `json:"ack_at_unix"`
	Acknowledged   bool                `json:"acknowledged"`
	FinalApproval  bool                `json:"final_approval,omitempty"`
}

// MemoriaRolloutStageEvidence records the monitoring floor evidence checked before advancing.
// These floors monitor canary health and do not replace a D2 controlled trial.
type MemoriaRolloutStageEvidence struct {
	ElapsedSeconds         int64 `json:"elapsed_seconds"`
	NewTreatedRoots        int   `json:"new_treated_roots"`
	HoldbackRootsMonitored int   `json:"holdback_roots_monitored,omitempty"`
	HoldbackMonitored      bool  `json:"holdback_monitored"`
	MetricsComplete        bool  `json:"metrics_complete"`
	SafetyFault            bool  `json:"safety_fault,omitempty"`
	GuardrailBreach        bool  `json:"guardrail_breach,omitempty"`
}

// MemoriaRolloutTransition appends one acknowledged forward step to the audit log.
type MemoriaRolloutTransition struct {
	Ack      MemoriaRolloutAck           `json:"ack"`
	Evidence MemoriaRolloutStageEvidence `json:"evidence"`
}

// MemoriaRolloutRollback records why and when a rollout stopped new treatments.
type MemoriaRolloutRollback struct {
	Reason           string              `json:"reason"`
	Actor            string              `json:"actor,omitempty"`
	FromStage        MemoriaRolloutStage `json:"from_stage"`
	RolledBackAtUnix int64               `json:"rolled_back_at_unix"`
	SafetyFault      bool                `json:"safety_fault,omitempty"`
	GuardrailBreach  bool                `json:"guardrail_breach,omitempty"`
}

// MemoriaRolloutConfig pins an opt-in 5% -> 25% -> 100% canary for the single
// tested one-sided duration-up policy after an eligible_for_review D2 report
// and independent review. Defaults remain disabled / forecast.
// LocalRoomSHA256 records the trial baseline room digest for provenance while
// live local observations continue accumulating normally.
type MemoriaRolloutConfig struct {
	SchemaVersion       string                     `json:"schema_version"`
	RolloutID           string                     `json:"rollout_id"`
	PolicyKind          string                     `json:"policy_kind"`
	ProtocolID          string                     `json:"protocol_id"`
	ProtocolDigest      string                     `json:"protocol_digest"`
	PolicyDigest        string                     `json:"policy_digest"`
	D2ReportSHA256      string                     `json:"d2_report_sha256"`
	D2Verdict           string                     `json:"d2_verdict"`
	HostCohort          string                     `json:"host_cohort"`
	BinaryCohort        string                     `json:"binary_cohort"`
	ModelCatalogDigest  string                     `json:"model_catalog_digest"`
	StarterMode         string                     `json:"starter_mode"`
	StarterBundleSHA256 string                     `json:"starter_bundle_sha256,omitempty"`
	LocalRoomSHA256     string                     `json:"local_room_sha256,omitempty"`
	BucketSalt          string                     `json:"bucket_salt,omitempty"`
	Stage               MemoriaRolloutStage        `json:"stage"`
	IndependentReview   *MemoriaRolloutReview      `json:"independent_review,omitempty"`
	RollbackInfo        *MemoriaRolloutRollback    `json:"rollback,omitempty"`
	Transitions         []MemoriaRolloutTransition `json:"transitions,omitempty"`
	StageEnteredAtUnix  int64                      `json:"stage_entered_at_unix,omitempty"`
	HoldbackPct         int                        `json:"holdback_pct,omitempty"`
	Enabled             bool                       `json:"enabled"`
	D2EligibleForReview bool                       `json:"d2_eligible_for_review"`
	D2FixtureOnly       bool                       `json:"d2_fixture_only,omitempty"`
	D2PilotOnly         bool                       `json:"d2_pilot_only,omitempty"`
	FinalApproved       bool                       `json:"final_approved,omitempty"`
}

// MemoriaRolloutContext describes the live daemon/cohort environment evaluated at root registration.
type MemoriaRolloutContext struct {
	HostCohort          string `json:"host_cohort"`
	BinaryCohort        string `json:"binary_cohort"`
	ModelCatalogDigest  string `json:"model_catalog_digest"`
	PolicyDigest        string `json:"policy_digest"`
	StarterMode         string `json:"starter_mode"`
	StarterBundleSHA256 string `json:"starter_bundle_sha256,omitempty"`
	NowUnix             int64  `json:"now_unix,omitempty"`
	SafetyFault         bool   `json:"safety_fault,omitempty"`
	GuardrailBreach     bool   `json:"guardrail_breach,omitempty"`
}

// MemoriaRolloutDecision is the deterministic root-level evaluation outcome.
type MemoriaRolloutDecision struct {
	Mode                     string              `json:"mode"`
	Reason                   string              `json:"reason"`
	RolloutID                string              `json:"rollout_id,omitempty"`
	Stage                    MemoriaRolloutStage `json:"stage"`
	Role                     MemoriaRolloutRole  `json:"role"`
	Bucket                   int                 `json:"bucket"`
	Treat                    bool                `json:"treat"`
	Holdback                 bool                `json:"holdback"`
	OverriddenByExplicitMode bool                `json:"overridden_by_explicit_mode,omitempty"`
}

// MemoriaRolloutSummary is a privacy-preserving status snapshot omitting
// reviewer, operator, and actor identities, notes, and local filesystem paths.
type MemoriaRolloutSummary struct {
	RolloutID          string              `json:"rollout_id,omitempty"`
	PolicyKind         string              `json:"policy_kind,omitempty"`
	ProtocolID         string              `json:"protocol_id,omitempty"`
	ProtocolDigest     string              `json:"protocol_digest,omitempty"`
	D2ReportSHA256     string              `json:"d2_report_sha256,omitempty"`
	HostCohort         string              `json:"host_cohort,omitempty"`
	BinaryCohort       string              `json:"binary_cohort,omitempty"`
	StarterMode        string              `json:"starter_mode,omitempty"`
	Stage              MemoriaRolloutStage `json:"stage"`
	RollbackReason     string              `json:"rollback_reason,omitempty"`
	StageEnteredAtUnix int64               `json:"stage_entered_at_unix,omitempty"`
	RolledBackAtUnix   int64               `json:"rolled_back_at_unix,omitempty"`
	TreatmentPct       int                 `json:"treatment_pct"`
	HoldbackPct        int                 `json:"holdback_pct"`
	TransitionCount    int                 `json:"transition_count"`
	Enabled            bool                `json:"enabled"`
	FinalApproved      bool                `json:"final_approved"`
	DefaultRemainsSafe bool                `json:"default_remains_forecast"`
}

// DefaultMemoriaRolloutConfig returns the disabled, fail-closed forecast config.
func DefaultMemoriaRolloutConfig() MemoriaRolloutConfig {
	return MemoriaRolloutConfig{
		SchemaVersion: MemoriaRolloutSchemaVersion,
		PolicyKind:    MemoriaRolloutPolicyDurationUp,
		Stage:         MemoriaRolloutStageOff,
		Enabled:       false,
	}
}

// EffectiveBucketSalt returns the deterministic salt used by HashExperimentBucket.
func (c MemoriaRolloutConfig) EffectiveBucketSalt() string {
	if s := strings.TrimSpace(c.BucketSalt); s != "" {
		return s
	}
	return "memoria-rollout:" + strings.TrimSpace(c.ProtocolID) + ":" + strings.TrimSpace(c.ProtocolDigest)
}

// RedactedSummary returns a status summary without operator/reviewer names or paths.
func (c *MemoriaRolloutConfig) RedactedSummary() MemoriaRolloutSummary {
	if c == nil {
		return MemoriaRolloutSummary{
			Stage:              MemoriaRolloutStageOff,
			DefaultRemainsSafe: true,
		}
	}
	sum := MemoriaRolloutSummary{
		RolloutID:          c.RolloutID,
		PolicyKind:         c.PolicyKind,
		ProtocolID:         c.ProtocolID,
		ProtocolDigest:     c.ProtocolDigest,
		D2ReportSHA256:     c.D2ReportSHA256,
		HostCohort:         c.HostCohort,
		BinaryCohort:       c.BinaryCohort,
		StarterMode:        c.StarterMode,
		Stage:              c.Stage,
		StageEnteredAtUnix: c.StageEnteredAtUnix,
		TreatmentPct:       c.Stage.Percent(),
		HoldbackPct:        c.HoldbackPct,
		TransitionCount:    len(c.Transitions),
		Enabled:            c.Enabled && c.Stage.IsActive(),
		FinalApproved:      c.FinalApproved,
		DefaultRemainsSafe: true,
	}
	if c.RollbackInfo != nil {
		sum.RollbackReason = c.RollbackInfo.Reason
		sum.RolledBackAtUnix = c.RollbackInfo.RolledBackAtUnix
	}
	return sum
}

// NewMemoriaRolloutFromD2Report constructs an initially disabled (stage=off,
// enabled=false) rollout config bound strictly to a verified eligible_for_review
// D2 report and an independent review. Activation still requires explicit
// Advance acknowledgment and setting Enabled=true.
func NewMemoriaRolloutFromD2Report(rolloutID string, rep experience.TrialEvaluationReport, review MemoriaRolloutReview) (MemoriaRolloutConfig, error) {
	if err := rep.Validate(); err != nil {
		return MemoriaRolloutConfig{}, fmt.Errorf("%w: invalid D2 report: %v", ErrInvalidMemoriaRollout, err)
	}
	if rep.Verdict != experience.TrialVerdictEligibleForReview || !rep.EligibleForReview ||
		rep.FixtureOnly || rep.PilotOnly || !rep.FrozenAnalysis || !rep.ProtocolReceipt.ReceiptVerified {
		return MemoriaRolloutConfig{}, fmt.Errorf("%w: D2 report is not eligible_for_review", ErrInvalidMemoriaRollout)
	}
	rev := review
	rev.Reviewer = strings.TrimSpace(rev.Reviewer)
	rev.ReviewRef = strings.TrimSpace(rev.ReviewRef)
	rev.CostSource = strings.TrimSpace(rev.CostSource)
	if rev.CostSource == "" {
		rev.CostSource = strings.TrimSpace(rep.Coverage.CostSource)
	}
	if rev.CostSource != strings.TrimSpace(rep.Coverage.CostSource) {
		return MemoriaRolloutConfig{}, fmt.Errorf("%w: review cost_source does not match D2 report", ErrInvalidMemoriaRollout)
	}
	cfg := MemoriaRolloutConfig{
		SchemaVersion:       MemoriaRolloutSchemaVersion,
		RolloutID:           strings.TrimSpace(rolloutID),
		PolicyKind:          MemoriaRolloutPolicyDurationUp,
		ProtocolID:          rep.ProtocolID,
		ProtocolDigest:      rep.ProtocolReceipt.ProtocolDigest,
		PolicyDigest:        rep.ProtocolReceipt.PolicyDigest,
		D2ReportSHA256:      rep.ReportSHA256,
		D2Verdict:           rep.Verdict,
		D2EligibleForReview: rep.EligibleForReview,
		D2FixtureOnly:       rep.FixtureOnly,
		D2PilotOnly:         rep.PilotOnly,
		HostCohort:          rep.ProtocolReceipt.HostCohort,
		BinaryCohort:        rep.ProtocolReceipt.BinaryCohort,
		ModelCatalogDigest:  rep.ProtocolReceipt.ModelCatalogDigest,
		StarterMode:         rep.ProtocolReceipt.StarterMode,
		StarterBundleSHA256: rep.ProtocolReceipt.StarterBundleSHA256,
		LocalRoomSHA256:     rep.ProtocolReceipt.LocalRoomSHA256,
		Stage:               MemoriaRolloutStageOff,
		IndependentReview:   &rev,
		Enabled:             false,
	}
	if err := cfg.Validate(); err != nil {
		return MemoriaRolloutConfig{}, err
	}
	return cfg, nil
}

// BindD2Report verifies that c matches an independently loaded, verified D2 report.
func (c MemoriaRolloutConfig) BindD2Report(rep experience.TrialEvaluationReport) error {
	if err := rep.Validate(); err != nil {
		return fmt.Errorf("%w: invalid D2 report: %v", ErrInvalidMemoriaRollout, err)
	}
	if rep.Verdict != experience.TrialVerdictEligibleForReview || !rep.EligibleForReview ||
		rep.FixtureOnly || rep.PilotOnly || !rep.FrozenAnalysis {
		return fmt.Errorf("%w: D2 report is not eligible_for_review", ErrInvalidMemoriaRollout)
	}
	if !constTimeEqualHex64(c.D2ReportSHA256, rep.ReportSHA256) ||
		!constTimeEqualHex64(c.ProtocolDigest, rep.ProtocolReceipt.ProtocolDigest) ||
		c.ProtocolID != rep.ProtocolID ||
		c.PolicyDigest != rep.ProtocolReceipt.PolicyDigest ||
		c.HostCohort != rep.ProtocolReceipt.HostCohort ||
		c.BinaryCohort != rep.ProtocolReceipt.BinaryCohort ||
		c.ModelCatalogDigest != rep.ProtocolReceipt.ModelCatalogDigest ||
		c.StarterMode != rep.ProtocolReceipt.StarterMode ||
		c.StarterBundleSHA256 != rep.ProtocolReceipt.StarterBundleSHA256 {
		return fmt.Errorf("%w: rollout config disagrees with D2 report receipt", ErrInvalidMemoriaRollout)
	}
	if c.IndependentReview != nil && strings.TrimSpace(c.IndependentReview.CostSource) != strings.TrimSpace(rep.Coverage.CostSource) {
		return fmt.Errorf("%w: review cost_source disagrees with D2 report", ErrInvalidMemoriaRollout)
	}
	return nil
}

// Validate enforces fail-closed structural, policy-kind, D2-eligibility, cohort,
// holdback, rollback, and transition-chain invariants.
func (c MemoriaRolloutConfig) Validate() error {
	if c.SchemaVersion != MemoriaRolloutSchemaVersion {
		return fmt.Errorf("%w: unsupported schema_version %q", ErrInvalidMemoriaRollout, c.SchemaVersion)
	}
	if c.PolicyKind != MemoriaRolloutPolicyDurationUp {
		return fmt.Errorf("%w: only policy_kind %q may graduate (got %q)", ErrInvalidMemoriaRollout, MemoriaRolloutPolicyDurationUp, c.PolicyKind)
	}
	if !c.Stage.Valid() {
		return fmt.Errorf("%w: invalid stage %q", ErrInvalidMemoriaRollout, c.Stage)
	}
	if _, err := validateRequiredIdentifier("rollout_id", c.RolloutID); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidMemoriaRollout, err)
	}
	if _, err := validateBoundedNoControl(c.BucketSalt, MaxExperimentSaltLen); err != nil {
		return fmt.Errorf("%w: bucket_salt %v", ErrInvalidMemoriaRollout, err)
	}
	if err := experience.ValidateDurationUpProtocolID(c.ProtocolID); err != nil {
		return fmt.Errorf("%w: invalid protocol_id: %v", ErrInvalidMemoriaRollout, err)
	}
	if !isLowerHex64String(c.ProtocolDigest) {
		return fmt.Errorf("%w: protocol_digest must be 64 lowercase hex chars", ErrInvalidMemoriaRollout)
	}
	if !isLowerHex64String(c.D2ReportSHA256) {
		return fmt.Errorf("%w: d2_report_sha256 must be 64 lowercase hex chars", ErrInvalidMemoriaRollout)
	}
	if c.D2Verdict != experience.TrialVerdictEligibleForReview || !c.D2EligibleForReview || c.D2FixtureOnly || c.D2PilotOnly {
		return fmt.Errorf("%w: D2 eligibility required (non-fixture, non-pilot eligible_for_review)", ErrInvalidMemoriaRollout)
	}
	if strings.TrimSpace(c.PolicyDigest) == "" {
		return fmt.Errorf("%w: policy_digest is required", ErrInvalidMemoriaRollout)
	}
	if experience.IsUnknownCohort(c.HostCohort) || experience.IsUnknownCohort(c.BinaryCohort) {
		return fmt.Errorf("%w: concrete host_cohort and binary_cohort are required", ErrInvalidMemoriaRollout)
	}
	cat := strings.TrimSpace(c.ModelCatalogDigest)
	if cat == "" || strings.EqualFold(cat, emptyRolloutCatalogSHA256) {
		return fmt.Errorf("%w: non-empty model_catalog_digest is required", ErrInvalidMemoriaRollout)
	}
	switch c.StarterMode {
	case "off":
		if strings.TrimSpace(c.StarterBundleSHA256) != "" {
			return fmt.Errorf("%w: starter_bundle_sha256 must be empty when starter_mode is off", ErrInvalidMemoriaRollout)
		}
	case "active", "shadow":
		if strings.TrimSpace(c.StarterBundleSHA256) == "" {
			return fmt.Errorf("%w: starter_bundle_sha256 is required when starter_mode is %s", ErrInvalidMemoriaRollout, c.StarterMode)
		}
	default:
		return fmt.Errorf("%w: invalid starter_mode %q", ErrInvalidMemoriaRollout, c.StarterMode)
	}
	if c.LocalRoomSHA256 != "" && !isLowerHex64String(c.LocalRoomSHA256) {
		return fmt.Errorf("%w: invalid local_room_sha256", ErrInvalidMemoriaRollout)
	}
	if err := validateRolloutReview(c.IndependentReview); err != nil {
		return err
	}
	// Holdback & final approval bounds.
	treatPct := c.Stage.Percent()
	switch c.Stage {
	case MemoriaRolloutStageOff, MemoriaRolloutStageRolledBack:
		if c.HoldbackPct != 0 || c.FinalApproved {
			return fmt.Errorf("%w: %s stage must have holdback_pct=0 and final_approved=false", ErrInvalidMemoriaRollout, c.Stage)
		}
		if c.Stage == MemoriaRolloutStageRolledBack {
			if c.Enabled {
				return fmt.Errorf("%w: rolled_back config cannot be enabled", ErrInvalidMemoriaRollout)
			}
			if c.RollbackInfo == nil || strings.TrimSpace(c.RollbackInfo.Reason) == "" || c.RollbackInfo.RolledBackAtUnix <= 0 {
				return fmt.Errorf("%w: rolled_back stage requires rollback metadata with reason and timestamp", ErrInvalidMemoriaRollout)
			}
		}
	case MemoriaRolloutStageCanary5, MemoriaRolloutStageCanary25:
		if c.HoldbackPct < treatPct || treatPct+c.HoldbackPct > 100 {
			return fmt.Errorf("%w: %s requires matched holdback_pct in [%d, %d] (got %d)", ErrInvalidMemoriaRollout, c.Stage, treatPct, 100-treatPct, c.HoldbackPct)
		}
		if c.FinalApproved {
			return fmt.Errorf("%w: %s cannot set final_approved", ErrInvalidMemoriaRollout, c.Stage)
		}
	case MemoriaRolloutStageFull100:
		if !c.FinalApproved || c.HoldbackPct != 0 {
			return fmt.Errorf("%w: full_100 requires final_approved=true and holdback_pct=0", ErrInvalidMemoriaRollout)
		}
	}
	if c.Stage != MemoriaRolloutStageRolledBack && c.RollbackInfo != nil {
		return fmt.Errorf("%w: rollback metadata permitted only in rolled_back stage", ErrInvalidMemoriaRollout)
	}
	return c.validateTransitions(0)
}

// ValidateAt runs Validate and rejects any review, transition, stage-entry, or
// rollback timestamp strictly later than now (preventing future-dated chains
// from bypassing the 24-hour stage soak).
func (c MemoriaRolloutConfig) ValidateAt(now time.Time) error {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowUnix := now.UTC().Unix()
	if err := c.Validate(); err != nil {
		return err
	}
	if c.IndependentReview != nil && c.IndependentReview.ApprovedAtUnix > nowUnix {
		return fmt.Errorf("%w: independent_review approved_at_unix is in the future", ErrInvalidMemoriaRollout)
	}
	if c.StageEnteredAtUnix > nowUnix {
		return fmt.Errorf("%w: stage_entered_at_unix is in the future", ErrInvalidMemoriaRollout)
	}
	if c.RollbackInfo != nil && c.RollbackInfo.RolledBackAtUnix > nowUnix {
		return fmt.Errorf("%w: rollback timestamp is in the future", ErrInvalidMemoriaRollout)
	}
	return c.validateTransitions(nowUnix)
}

func validateRolloutReview(rev *MemoriaRolloutReview) error {
	if rev == nil {
		return fmt.Errorf("%w: independent_review is required", ErrInvalidMemoriaRollout)
	}
	if !rev.Independent || strings.TrimSpace(rev.Reviewer) == "" || strings.TrimSpace(rev.ReviewRef) == "" || rev.ApprovedAtUnix <= 0 {
		return fmt.Errorf("%w: independent_review must specify independent reviewer, review_ref, and approved_at_unix", ErrInvalidMemoriaRollout)
	}
	if isMissingRolloutCostSource(rev.CostSource) {
		return fmt.Errorf("%w: independent_review cost_source is required", ErrInvalidMemoriaRollout)
	}
	return nil
}

func (c MemoriaRolloutConfig) validateTransitions(nowUnix int64) error {
	cur := MemoriaRolloutStageOff
	var enteredAt int64
	for i, tr := range c.Transitions {
		if _, err := validateTransitionStep(c.RolloutID, c.ProtocolDigest, cur, enteredAt, c.IndependentReview.ApprovedAtUnix, nowUnix, tr.Ack, tr.Evidence); err != nil {
			return fmt.Errorf("%w: transition[%d]: %v", ErrInvalidMemoriaRollout, i, err)
		}
		cur = tr.Ack.ToStage
		enteredAt = tr.Ack.AckAtUnix
	}
	if c.Stage == MemoriaRolloutStageRolledBack {
		if c.RollbackInfo.FromStage != "" && !c.RollbackInfo.FromStage.Valid() {
			return fmt.Errorf("%w: invalid rollback from_stage %q", ErrInvalidMemoriaRollout, c.RollbackInfo.FromStage)
		}
		return nil
	}
	if cur != c.Stage {
		return fmt.Errorf("%w: transition history reaches %q, disagrees with stage %q", ErrInvalidMemoriaRollout, cur, c.Stage)
	}
	if c.Stage.IsActive() && c.StageEnteredAtUnix != enteredAt {
		return fmt.Errorf("%w: stage_entered_at_unix (%d) disagrees with last transition ack (%d)", ErrInvalidMemoriaRollout, c.StageEnteredAtUnix, enteredAt)
	}
	return nil
}

func validateTransitionStep(rolloutID, protoDigest string, cur MemoriaRolloutStage, enteredAt, reviewApprovedAt, nowUnix int64, ack MemoriaRolloutAck, ev MemoriaRolloutStageEvidence) (rolloutf5.Decision, error) {
	if ack.FromStage != cur {
		return rolloutf5.Decision{}, fmt.Errorf("%w: from_stage mismatch (want %s, got %s)", ErrMemoriaRolloutTransition, cur, ack.FromStage)
	}
	if strings.TrimSpace(ack.RolloutID) != rolloutID || !constTimeEqualHex64(ack.ProtocolDigest, protoDigest) {
		return rolloutf5.Decision{}, fmt.Errorf("%w: ack rollout_id or protocol_digest mismatch", ErrMemoriaRolloutTransition)
	}
	effectiveElapsed := ev.ElapsedSeconds
	if cur.IsActive() {
		if delta := ack.AckAtUnix - enteredAt; delta < effectiveElapsed {
			effectiveElapsed = delta
		}
	}
	dec := rolloutf5.Evaluate(rolloutf5.Input{
		CurrentStage:      string(cur),
		RequestedStage:    string(ack.ToStage),
		AckOK:             ack.Acknowledged && strings.TrimSpace(ack.Operator) != "" && ack.AckAtUnix > 0,
		ReviewOK:          ack.AckAtUnix >= reviewApprovedAt,
		NotFuture:         nowUnix <= 0 || ack.AckAtUnix <= nowUnix,
		SafetyOK:          !ev.SafetyFault && !ev.GuardrailBreach,
		ElapsedSec:        effectiveElapsed,
		TreatedRoots:      ev.NewTreatedRoots,
		HoldbackRoots:     ev.HoldbackRootsMonitored,
		HoldbackMonitored: ev.HoldbackMonitored,
		MetricsComplete:   ev.MetricsComplete,
		FinalApproval:     ack.FinalApproval,
	})
	if !dec.Allow {
		return dec, fmt.Errorf("%w: %s (%s -> %s)", ErrMemoriaRolloutTransition, dec.Reason, cur, ack.ToStage)
	}
	return dec, nil
}

// Advance returns a new MemoriaRolloutConfig at the next forward canary stage
// without mutating c, enforcing explicit operator acknowledgment, clock bounds
// (no timestamps after now), and the compiled Fari stage monitoring floors.
// Caller controls Enabled separately.
func (c MemoriaRolloutConfig) Advance(ack MemoriaRolloutAck, ev MemoriaRolloutStageEvidence, now time.Time) (MemoriaRolloutConfig, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if err := c.ValidateAt(now); err != nil {
		return MemoriaRolloutConfig{}, err
	}
	dec, err := validateTransitionStep(c.RolloutID, c.ProtocolDigest, c.Stage, c.StageEnteredAtUnix, c.IndependentReview.ApprovedAtUnix, now.UTC().Unix(), ack, ev)
	if err != nil {
		return MemoriaRolloutConfig{}, err
	}
	next := c
	next.Stage = MemoriaRolloutStage(dec.NextStage)
	next.StageEnteredAtUnix = ack.AckAtUnix
	next.HoldbackPct = dec.MinHoldbackPct
	next.FinalApproved = next.Stage == MemoriaRolloutStageFull100
	next.Transitions = append(slices.Clone(c.Transitions), MemoriaRolloutTransition{Ack: ack, Evidence: ev})
	if err := next.ValidateAt(now); err != nil {
		return MemoriaRolloutConfig{}, err
	}
	return next, nil
}

// Rollback returns a disabled, rolled-back copy of c while preserving protocol
// provenance and historical transitions. Calling Rollback on an already
// rolled-back config is idempotent and preserves the original rollback metadata.
// A rolled-back config cannot advance again.
func (c MemoriaRolloutConfig) Rollback(actor, reason string, at time.Time, safetyFault, guardrailBreach bool) MemoriaRolloutConfig {
	next := c
	next.Transitions = slices.Clone(c.Transitions)
	next.Enabled = false
	next.Stage = MemoriaRolloutStageRolledBack
	next.HoldbackPct = 0
	next.FinalApproved = false
	if c.Stage == MemoriaRolloutStageRolledBack && c.RollbackInfo != nil {
		cp := *c.RollbackInfo
		next.RollbackInfo = &cp
		return next
	}
	if at.IsZero() {
		at = time.Now().UTC()
	}
	cleanReason := strings.TrimSpace(reason)
	if cleanReason == "" {
		cleanReason = "operator_rollback"
	}
	next.RollbackInfo = &MemoriaRolloutRollback{
		Reason:           cleanReason,
		Actor:            strings.TrimSpace(actor),
		FromStage:        c.Stage,
		RolledBackAtUnix: at.UTC().Unix(),
		SafetyFault:      safetyFault,
		GuardrailBreach:  guardrailBreach,
	}
	return next
}

// EvaluateRoot deterministically assigns rootID inside the tested cohort using
// stable monotonic bucketing via HashExperimentBucket:
//   - [0, treatPct)                -> treatment (one-sided upward duration assist)
//   - [100-holdbackPct, 100)       -> holdback (executes forecast; monitored control)
//   - [treatPct, 100-holdbackPct)  -> forecast (baseline)
//
// Any nil, disabled, rolled-back, invalid, faulted, or cohort-mismatched config
// fails closed to forecast.
func (c *MemoriaRolloutConfig) EvaluateRoot(ctx MemoriaRolloutContext, rootID string) MemoriaRolloutDecision {
	base := MemoriaRolloutDecision{
		Mode:   MemoriaRolloutDefaultMode,
		Stage:  MemoriaRolloutStageOff,
		Role:   MemoriaRolloutRoleForecast,
		Bucket: -1,
	}
	if c == nil {
		base.Reason = "default_forecast"
		return base
	}
	base.RolloutID = c.RolloutID
	base.Stage = c.Stage
	if c.Stage == MemoriaRolloutStageRolledBack {
		base.Reason = "rolled_back"
		return base
	}
	if !c.Enabled {
		base.Reason = "rollout_disabled"
		return base
	}
	if c.Stage == MemoriaRolloutStageOff {
		base.Reason = "stage_off"
		return base
	}
	if ctx.NowUnix < 0 {
		base.Reason = "invalid_rollout_config"
		return base
	}
	evalNow := time.Now().UTC()
	if ctx.NowUnix > 0 {
		evalNow = time.Unix(ctx.NowUnix, 0).UTC()
	}
	if err := c.ValidateAt(evalNow); err != nil {
		base.Reason = "invalid_rollout_config"
		return base
	}
	if ctx.SafetyFault {
		base.Reason = "safety_fault"
		return base
	}
	if ctx.GuardrailBreach {
		base.Reason = "guardrail_breach"
		return base
	}
	if strings.TrimSpace(ctx.HostCohort) != c.HostCohort {
		base.Reason = "host_cohort_mismatch"
		return base
	}
	if strings.TrimSpace(ctx.BinaryCohort) != c.BinaryCohort {
		base.Reason = "binary_cohort_mismatch"
		return base
	}
	if strings.TrimSpace(ctx.ModelCatalogDigest) != c.ModelCatalogDigest {
		base.Reason = "model_catalog_mismatch"
		return base
	}
	if strings.TrimSpace(ctx.PolicyDigest) != c.PolicyDigest {
		base.Reason = "policy_digest_mismatch"
		return base
	}
	if strings.TrimSpace(ctx.StarterMode) != c.StarterMode {
		base.Reason = "starter_mode_mismatch"
		return base
	}
	if c.StarterMode != "off" && strings.TrimSpace(ctx.StarterBundleSHA256) != c.StarterBundleSHA256 {
		base.Reason = "starter_bundle_mismatch"
		return base
	}
	if strings.TrimSpace(rootID) == "" {
		base.Reason = "empty_root_id"
		return base
	}
	bucket := HashExperimentBucket(c.EffectiveBucketSalt(), rootID)
	base.Bucket = bucket
	treatPct := c.Stage.Percent()
	if bucket < treatPct {
		base.Mode = MemoriaRolloutModeActive
		base.Role = MemoriaRolloutRoleTreatment
		base.Treat = true
		base.Reason = "canary_treatment"
		return base
	}
	if c.HoldbackPct > 0 && bucket >= 100-c.HoldbackPct {
		base.Role = MemoriaRolloutRoleHoldback
		base.Holdback = true
		base.Reason = "matched_holdback"
		return base
	}
	base.Reason = "canary_baseline"
	return base
}

// ResolveMemoriaMode resolves the effective mode with strict precedence:
// any non-empty explicitEnvMode overrides cfg; otherwise cfg is evaluated;
// otherwise the default is strictly forecast.
func ResolveMemoriaMode(explicitEnvMode string, cfg *MemoriaRolloutConfig, ctx MemoriaRolloutContext, rootID string) MemoriaRolloutDecision {
	if trimmed := strings.TrimSpace(explicitEnvMode); trimmed != "" {
		return MemoriaRolloutDecision{
			Mode:                     trimmed,
			Stage:                    MemoriaRolloutStageOff,
			Role:                     MemoriaRolloutRoleExplicitOverride,
			Bucket:                   -1,
			OverriddenByExplicitMode: true,
			Reason:                   "explicit_mode_override",
		}
	}
	return cfg.EvaluateRoot(ctx, rootID)
}

// ParseMemoriaRolloutConfigJSON strictly decodes and validates a single JSON
// object against time.Now().UTC().
func ParseMemoriaRolloutConfigJSON(raw []byte) (MemoriaRolloutConfig, error) {
	return ParseMemoriaRolloutConfigJSONAt(raw, time.Now().UTC())
}

// ParseMemoriaRolloutConfigJSONAt strictly decodes and validates a single JSON
// object against now, rejecting non-objects, duplicate object keys, unknown
// fields, trailing tokens, and future timestamps.
func ParseMemoriaRolloutConfigJSONAt(raw []byte, now time.Time) (MemoriaRolloutConfig, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return MemoriaRolloutConfig{}, fmt.Errorf("%w: expected JSON object", ErrInvalidMemoriaRollout)
	}
	if dup, err := HasDuplicateJSONKey(trimmed); err != nil {
		return MemoriaRolloutConfig{}, fmt.Errorf("%w: %v", ErrInvalidMemoriaRollout, err)
	} else if dup {
		return MemoriaRolloutConfig{}, fmt.Errorf("%w: duplicate JSON object key", ErrInvalidMemoriaRollout)
	}
	var cfg MemoriaRolloutConfig
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return MemoriaRolloutConfig{}, fmt.Errorf("%w: %v", ErrInvalidMemoriaRollout, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return MemoriaRolloutConfig{}, fmt.Errorf("%w: unexpected trailing JSON data", ErrInvalidMemoriaRollout)
	}
	if err := cfg.ValidateAt(now); err != nil {
		return MemoriaRolloutConfig{}, err
	}
	return cfg, nil
}

// LoadMemoriaRolloutConfigFile reads and validates a regular rollout config file
// against time.Now().UTC() (rejecting symlinks and files exceeding 1 MiB).
func LoadMemoriaRolloutConfigFile(path string) (MemoriaRolloutConfig, error) {
	return LoadMemoriaRolloutConfigFileAt(path, time.Now().UTC())
}

// LoadMemoriaRolloutConfigFileAt reads and validates a regular rollout config
// file against now (rejecting symlinks, files exceeding 1 MiB, and future timestamps).
func LoadMemoriaRolloutConfigFileAt(path string, now time.Time) (MemoriaRolloutConfig, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return MemoriaRolloutConfig{}, fmt.Errorf("%w: %v", ErrInvalidMemoriaRollout, err)
	}
	if !info.Mode().IsRegular() {
		return MemoriaRolloutConfig{}, fmt.Errorf("%w: config must be a regular file", ErrInvalidMemoriaRollout)
	}
	f, err := os.Open(path)
	if err != nil {
		return MemoriaRolloutConfig{}, fmt.Errorf("%w: %v", ErrInvalidMemoriaRollout, err)
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || !os.SameFile(info, fi) || !fi.Mode().IsRegular() {
		return MemoriaRolloutConfig{}, fmt.Errorf("%w: config must remain a regular file", ErrInvalidMemoriaRollout)
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxMemoriaRolloutConfigBytes+1))
	if err != nil {
		return MemoriaRolloutConfig{}, fmt.Errorf("%w: %v", ErrInvalidMemoriaRollout, err)
	}
	if len(raw) > maxMemoriaRolloutConfigBytes {
		return MemoriaRolloutConfig{}, fmt.Errorf("%w: config exceeds 1 MiB limit", ErrInvalidMemoriaRollout)
	}
	return ParseMemoriaRolloutConfigJSONAt(raw, now)
}

// LoadMemoriaRolloutConfigFromEnv loads the optional rollout config referenced
// by EnvMemoriaRolloutConfig against time.Now().UTC(). Returns (nil, nil) when unset.
func LoadMemoriaRolloutConfigFromEnv(getenv func(string) string) (*MemoriaRolloutConfig, error) {
	return LoadMemoriaRolloutConfigFromEnvAt(getenv, time.Now().UTC())
}

// LoadMemoriaRolloutConfigFromEnvAt loads the optional rollout config referenced
// by EnvMemoriaRolloutConfig against now. Returns (nil, nil) when unset.
func LoadMemoriaRolloutConfigFromEnvAt(getenv func(string) string, now time.Time) (*MemoriaRolloutConfig, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	path := strings.TrimSpace(getenv(EnvMemoriaRolloutConfig))
	if path == "" {
		return nil, nil
	}
	cfg, err := LoadMemoriaRolloutConfigFileAt(path, now)
	if err != nil {
		return nil, err
	}
	return &cfg, nil
}

// HashMemoriaRolloutRoot returns the 64-char lowercase SHA-256 hex pseudonym
// for a root swarm identifier so persisted assignment records never store raw IDs.
func HashMemoriaRolloutRoot(rootID string) string {
	sum := sha256.Sum256([]byte(rootID))
	return hex.EncodeToString(sum[:])
}

func isLowerHex64String(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range len(s) {
		ch := s[i]
		if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')) {
			return false
		}
	}
	return true
}

func constTimeEqualHex64(a, b string) bool {
	return isLowerHex64String(a) && isLowerHex64String(b) && subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func isMissingRolloutCostSource(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "unspecified", "unknown", "none":
		return true
	default:
		return false
	}
}

// HasDuplicateJSONKey reports whether any JSON object within raw repeats a key.
func HasDuplicateJSONKey(raw []byte) (bool, error) {
	type frame struct {
		isObj, expectKey bool
		keys             map[string]struct{}
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var stack []frame
	consume := func() {
		if n := len(stack); n > 0 && stack[n-1].isObj && !stack[n-1].expectKey {
			stack[n-1].expectKey = true
		}
	}
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		switch v := tok.(type) {
		case json.Delim:
			switch v {
			case '{':
				consume()
				stack = append(stack, frame{isObj: true, expectKey: true, keys: make(map[string]struct{})})
			case '[':
				consume()
				stack = append(stack, frame{})
			case '}', ']':
				if len(stack) > 0 {
					stack = stack[:len(stack)-1]
				}
			}
		case string:
			if n := len(stack); n > 0 && stack[n-1].isObj && stack[n-1].expectKey {
				top := &stack[n-1]
				if _, dup := top.keys[v]; dup {
					return true, nil
				}
				top.keys[v] = struct{}{}
				top.expectKey = false
			} else {
				consume()
			}
		default:
			consume()
		}
	}
}
