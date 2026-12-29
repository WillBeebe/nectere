package experience

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience/internal/trialevalf5"
)

const (
	// TrialEvalSchemaVersion identifies the D2 aggregate paired evaluation wire schema.
	TrialEvalSchemaVersion = "memoria-trial-eval-v1"

	// TrialEvalDefaultHorizonSeconds is the canonical one-hour outcome horizon.
	TrialEvalDefaultHorizonSeconds = 3600
	// TrialEvalMinPairs is the pre-registered minimum mature pair count for a confirmatory run.
	TrialEvalMinPairs = 100
	// TrialEvalDefaultResamples is the fixed paired bootstrap resample count.
	TrialEvalDefaultResamples = 5000
	// TrialEvalDefaultSeed is the fallback deterministic SplitMix64 seed.
	TrialEvalDefaultSeed uint64 = 0x5d2e7a19c4b30861

	// TrialEvalFamilyAlpha is the simultaneous one-sided family-wise error rate.
	TrialEvalFamilyAlpha = 0.05
	// TrialEvalNumGatedTests counts the 1 primary + 4 guardrail Bonferroni tests.
	TrialEvalNumGatedTests = 5
	// TrialEvalPerTestAlpha is FamilyAlpha / NumGatedTests (0.01).
	TrialEvalPerTestAlpha = TrialEvalFamilyAlpha / TrialEvalNumGatedTests
	// TrialEvalBonferroniLowerQuantile is the one-sided lower quantile (0.01).
	TrialEvalBonferroniLowerQuantile = TrialEvalPerTestAlpha
	// TrialEvalBonferroniUpperQuantile is the one-sided upper quantile (0.99).
	TrialEvalBonferroniUpperQuantile = 1.0 - TrialEvalPerTestAlpha

	// TrialEvalMinPrimaryReductionPct requires >= 5% point reduction in capped seconds (and CI_hi < 0).
	TrialEvalMinPrimaryReductionPct = 5.0
	// TrialEvalMinCompletionDelta requires 1h completion lower bound >= -2 percentage points.
	TrialEvalMinCompletionDelta = -0.02
	// TrialEvalMinFirstPassDelta requires first-pass fraction lower bound >= -2 percentage points.
	TrialEvalMinFirstPassDelta = -0.02
	// TrialEvalMaxReworkDelta requires additional rework upper bound <= 0.10 per root.
	TrialEvalMaxReworkDelta = 0.10
	// TrialEvalMaxCostRelDelta requires relative cost increase upper bound <= +3%.
	TrialEvalMaxCostRelDelta = 0.03
	// trialEvalFloatEps guards inclusive margin checks against IEEE-754 decimal rounding (strict <0 never uses it).
	trialEvalFloatEps = 1e-12
)

const (
	// TrialVerdictInsufficient indicates underpowered, incomplete, pilot-only, or unapproved evidence.
	TrialVerdictInsufficient = trialevalf5.VerdictInsufficient
	// TrialVerdictReject indicates safety failure, protocol/ledger drift, regression, or failed gate.
	TrialVerdictReject = trialevalf5.VerdictReject
	// TrialVerdictEligibleForReview indicates all statistical and governance gates passed (never changes defaults).
	TrialVerdictEligibleForReview = trialevalf5.VerdictEligibleForReview
)

var (
	// ErrTrialEvalInvalid indicates malformed caller options, protocol ID, or sign-off metadata.
	ErrTrialEvalInvalid = errors.New("experience: invalid trial evaluation input")
	// ErrTrialEvalDigest indicates a corrupt or mismatched evaluation report or protocol digest.
	ErrTrialEvalDigest = errors.New("experience: trial evaluation digest mismatch")
)

// TrialSignOff records independent pre-start governance sign-off bound to a frozen protocol digest.
type TrialSignOff struct {
	ProtocolID             string `json:"protocol_id"`
	ProtocolDigest         string `json:"protocol_digest"`
	Reviewer               string `json:"reviewer"`
	SignedAtUnix           int64  `json:"signed_at_unix"`
	CohortApproved         bool   `json:"cohort_approved"`
	BudgetApproved         bool   `json:"budget_approved"`
	MeterCoverageApproved  bool   `json:"meter_coverage_approved"`
	FrozenAnalysisApproved bool   `json:"frozen_analysis_approved"`
	Independent            bool   `json:"independent"`
	CostSource             string `json:"cost_source,omitempty"`
	Note                   string `json:"note,omitempty"`
}

// TrialSignOffSummary is the privacy-preserving aggregate sign-off status emitted in reports.
// Raw reviewer identities and free-text notes are never emitted.
type TrialSignOffSummary struct {
	Present                bool     `json:"present"`
	Valid                  bool     `json:"valid"`
	DigestSHA256           string   `json:"digest_sha256,omitempty"`
	SignedAtUnix           int64    `json:"signed_at_unix,omitempty"`
	BeforeStart            bool     `json:"before_start"`
	Independent            bool     `json:"independent"`
	CohortApproved         bool     `json:"cohort_approved"`
	BudgetApproved         bool     `json:"budget_approved"`
	MeterCoverageApproved  bool     `json:"meter_coverage_approved"`
	FrozenAnalysisApproved bool     `json:"frozen_analysis_approved"`
	CostSource             string   `json:"cost_source,omitempty"`
	Reasons                []string `json:"reasons,omitempty"`
}

// TrialEvalOptions configures offline read-only paired evaluation of an isolated D1 protocol.
type TrialEvalOptions struct {
	Now                    time.Time
	Resamples              int
	Seed                   uint64
	ExpectedProtocolDigest string
	SignOff                *TrialSignOff
	CostSource             string
	PilotOnly              bool
	FixtureOnly            bool
	SafetyStop             bool
}

// TrialProtocolReceipt summarizes the verified immutable protocol metadata without raw IDs or paths.
type TrialProtocolReceipt struct {
	ProtocolID          string `json:"protocol_id"`
	ProtocolDigest      string `json:"protocol_digest"`
	PolicyDigest        string `json:"policy_digest"`
	BinaryCohort        string `json:"binary_cohort"`
	HostCohort          string `json:"host_cohort"`
	ModelCatalogDigest  string `json:"model_catalog_digest"`
	LocalRoomSHA256     string `json:"local_room_sha256"`
	StarterMode         string `json:"starter_mode"`
	StarterBundleSHA256 string `json:"starter_bundle_sha256,omitempty"`
	StarterDisabled     bool   `json:"starter_disabled,omitempty"`
	HorizonSeconds      int    `json:"horizon_seconds"`
	TargetSampleSize    int    `json:"target_sample_size"`
	LockedPairs         int    `json:"locked_pairs"`
	FrozenAtUnix        int64  `json:"frozen_at_unix"`
	Stopped             bool   `json:"stopped"`
	StoppedAtUnix       int64  `json:"stopped_at_unix,omitempty"`
	StopReason          string `json:"stop_reason,omitempty"`
	ReceiptVerified     bool   `json:"receipt_verified"`
}

// TrialEnrollmentSummary reports aggregate enrollment counts across arms.
type TrialEnrollmentSummary struct {
	TotalRoots            int `json:"total_roots"`
	ForecastRoots         int `json:"forecast_roots"`
	AssistRoots           int `json:"assist_roots"`
	CompletePairsEnrolled int `json:"complete_pairs_enrolled"`
	UnpairedRoots         int `json:"unpaired_roots"`
}

// TrialExclusionsSummary counts rows/pairs excluded from paired comparisons for integrity or missingness.
type TrialExclusionsSummary struct {
	InconsistentArmPairs         int  `json:"inconsistent_arm_pairs"`
	DuplicateRootRows            int  `json:"duplicate_root_rows"`
	InvalidNumericRoots          int  `json:"invalid_numeric_roots"`
	FutureEnrollmentPairs        int  `json:"future_enrollment_pairs"`
	DuplicateMemberKeyDetected   bool `json:"duplicate_member_key_detected"`
	UnresolvedPairsExcludedQual  int  `json:"unresolved_pairs_excluded_quality"`
	MissingCostPairsExcludedCost int  `json:"missing_cost_pairs_excluded_cost"`
	MixedCostUnitPairsExcluded   int  `json:"mixed_cost_unit_pairs_excluded"`
}

// TrialCoverageSummary reports terminal outcome and metered cost coverage across mature pairs.
type TrialCoverageSummary struct {
	MatureRoots                 int     `json:"mature_roots"`
	ResolvedOutcomeRoots        int     `json:"resolved_outcome_roots"`
	CompletedRoots              int     `json:"completed_roots"`
	CompletedWithinHorizonRoots int     `json:"completed_within_horizon_roots"`
	FailedOrCancelledRoots      int     `json:"failed_or_cancelled_roots"`
	OpenUnresolvedRoots         int     `json:"open_unresolved_roots"`
	MissingBoardRoots           int     `json:"missing_board_roots"`
	OutcomeCoverage             float64 `json:"outcome_coverage"`
	CostKnownRoots              int     `json:"cost_known_roots"`
	CostUnknownRoots            int     `json:"cost_unknown_roots"`
	InvalidCostUnitRoots        int     `json:"invalid_cost_unit_roots"`
	CostCoverage                float64 `json:"cost_coverage"`
	CostUnit                    string  `json:"cost_unit,omitempty"`
	CostSource                  string  `json:"cost_source"`
	CostMixedUnits              bool    `json:"cost_mixed_units"`
}

// TrialArmExposure summarizes exposure counts without ever reclassifying randomized arms.
type TrialArmExposure struct {
	Evaluated           int `json:"evaluated"`
	WouldRaise          int `json:"would_raise"`
	Raised              int `json:"raised"`
	Lowered             int `json:"lowered"`
	Switched            int `json:"switched"`
	MissingBoard        int `json:"missing_board"`
	Unknown             int `json:"unknown"`
	RootsWithWouldRaise int `json:"roots_with_would_raise"`
	RootsWithRaised     int `json:"roots_with_raised"`
	RootsWithSwitched   int `json:"roots_with_switched"`
}

// TrialExposureSummary compares treatment/control exposure across mature pairs.
type TrialExposureSummary struct {
	Forecast                    TrialArmExposure `json:"forecast"`
	Assist                      TrialArmExposure `json:"assist"`
	AssistMinusForecastRaised   int              `json:"assist_minus_forecast_raised"`
	AssistMinusForecastSwitched int              `json:"assist_minus_forecast_switched"`
	AssistRaisedRate            *float64         `json:"assist_raised_rate"`
	AssistSwitchedRate          *float64         `json:"assist_switched_rate"`
	ForecastWouldRaiseRate      *float64         `json:"forecast_would_raise_rate"`
}

// TrialPairedMetric summarizes one paired root-level bootstrap comparison (assist - forecast).
type TrialPairedMetric struct {
	Pairs               int      `json:"pairs"`
	ForecastMean        float64  `json:"forecast_mean"`
	AssistMean          float64  `json:"assist_mean"`
	AssistMinusForecast float64  `json:"assist_minus_forecast"`
	ReductionPct        *float64 `json:"reduction_pct,omitempty"`
	StdError            float64  `json:"std_error"`
	CILow               float64  `json:"ci_low"`
	CIHigh              float64  `json:"ci_high"`
	Finite              bool     `json:"finite"`
	ZeroBaseline        bool     `json:"zero_baseline"`
}

// TrialCostMetric summarizes absolute and relative paired metered cost per root on one unit.
type TrialCostMetric struct {
	Unit                string   `json:"unit"`
	Pairs               int      `json:"pairs"`
	ForecastMean        float64  `json:"forecast_mean"`
	AssistMean          float64  `json:"assist_mean"`
	AssistMinusForecast float64  `json:"assist_minus_forecast"`
	StdError            float64  `json:"std_error"`
	CILow               float64  `json:"ci_low"`
	CIHigh              float64  `json:"ci_high"`
	RelativeIncrease    *float64 `json:"relative_increase"`
	RelativeCILow       *float64 `json:"relative_ci_low"`
	RelativeCIHigh      *float64 `json:"relative_ci_high"`
	Finite              bool     `json:"finite"`
	ZeroBaseline        bool     `json:"zero_baseline"`
}

// TrialPairedEffects groups the primary endpoint and four guardrails.
type TrialPairedEffects struct {
	PrimaryCappedSeconds *TrialPairedMetric `json:"primary_capped_seconds"`
	Completion1h         *TrialPairedMetric `json:"completion_1h"`
	FirstPassFraction    *TrialPairedMetric `json:"first_pass_fraction"`
	ReworksPerRoot       *TrialPairedMetric `json:"reworks_per_root"`
	CostPerRoot          *TrialCostMetric   `json:"cost_per_root"`
}

// TrialExploratoryCompletedOnly holds descriptive completed-only wall-clock numbers.
// It is never used for promotion decisions.
type TrialExploratoryCompletedOnly struct {
	ExploratoryOnly            bool     `json:"exploratory_only"`
	Label                      string   `json:"label"`
	CompletedPairs             int      `json:"completed_pairs"`
	ForecastMeanSeconds        *float64 `json:"forecast_mean_seconds"`
	AssistMeanSeconds          *float64 `json:"assist_mean_seconds"`
	AssistMinusForecastSeconds *float64 `json:"assist_minus_forecast_seconds"`
	ReductionPct               *float64 `json:"reduction_pct"`
}

// TrialGatedTest captures one of the five Bonferroni-adjusted pre-registered tests.
type TrialGatedTest struct {
	ID        string   `json:"id"`
	Role      string   `json:"role"`
	Operator  string   `json:"operator"`
	Threshold float64  `json:"threshold"`
	Point     *float64 `json:"point"`
	Bound     *float64 `json:"bound"`
	Pairs     int      `json:"pairs"`
	Finite    bool     `json:"finite"`
	Passed    bool     `json:"passed"`
}

// TrialEvaluationReport is the aggregate, privacy-preserving D2 evaluation output.
// No raw root IDs, member IDs, task names, prompts, paths, or reviewer identities appear here.
type TrialEvaluationReport struct {
	SchemaVersion            string                        `json:"schema_version"`
	ProtocolID               string                        `json:"protocol_id"`
	EvaluatedAtUnix          int64                         `json:"evaluated_at_unix"`
	HorizonSeconds           int                           `json:"horizon_seconds"`
	AnalysisStatus           string                        `json:"analysis_status"`
	PilotOnly                bool                          `json:"pilot_only"`
	FixtureOnly              bool                          `json:"fixture_only"`
	EarlyInspection          bool                          `json:"early_inspection"`
	RequiredPairs            int                           `json:"required_pairs"`
	LockedPairs              int                           `json:"locked_pairs"`
	MissingPairs             int                           `json:"missing_pairs"`
	Resamples                int                           `json:"resamples"`
	Seed                     uint64                        `json:"seed"`
	ExpectedSeed             uint64                        `json:"expected_seed"`
	FrozenAnalysis           bool                          `json:"frozen_analysis"`
	FamilyAlpha              float64                       `json:"family_alpha"`
	NumGatedTests            int                           `json:"num_gated_tests"`
	PerTestAlpha             float64                       `json:"per_test_alpha"`
	BonferroniLowerQuantile  float64                       `json:"bonferroni_lower_quantile"`
	BonferroniUpperQuantile  float64                       `json:"bonferroni_upper_quantile"`
	ProtocolReceipt          TrialProtocolReceipt          `json:"protocol_receipt"`
	SignOff                  TrialSignOffSummary           `json:"sign_off"`
	Enrolled                 TrialEnrollmentSummary        `json:"enrolled"`
	MaturedPairs             int                           `json:"matured_pairs"`
	IncompletePairs          int                           `json:"incomplete_pairs"`
	ImmaturePairs            int                           `json:"immature_pairs"`
	Exclusions               TrialExclusionsSummary        `json:"exclusions"`
	Coverage                 TrialCoverageSummary          `json:"coverage"`
	Exposure                 TrialExposureSummary          `json:"exposure"`
	PairedEffects            TrialPairedEffects            `json:"paired_effects"`
	ExploratoryCompletedOnly TrialExploratoryCompletedOnly `json:"exploratory_completed_only"`
	GatedTests               []TrialGatedTest              `json:"gated_tests"`
	IntegrityOK              bool                          `json:"integrity_ok"`
	SafetyOK                 bool                          `json:"safety_ok"`
	HasGuardrailBreach       bool                          `json:"has_guardrail_breach"`
	SupportOK                bool                          `json:"support_ok"`
	PrimaryOK                bool                          `json:"primary_ok"`
	GuardrailsOK             bool                          `json:"guardrails_ok"`
	GovernanceOK             bool                          `json:"governance_ok"`
	Verdict                  string                        `json:"verdict"`
	EligibleForReview        bool                          `json:"eligible_for_review"`
	PolicyBasis              string                        `json:"policy_basis"`
	Reasons                  []string                      `json:"reasons"`
	DefaultUnchanged         bool                          `json:"default_unchanged"`
	CanChangeDefaults        bool                          `json:"can_change_defaults"`
	ReportSHA256             string                        `json:"report_sha256"`
}

// ComputeDigest returns the deterministic SHA-256 hex digest of r with ReportSHA256 cleared.
func (r TrialEvaluationReport) ComputeDigest() (string, error) {
	cp := r
	cp.ReportSHA256 = ""
	raw, err := json.Marshal(cp)
	if err != nil {
		return "", err
	}
	return digest(raw), nil
}

// Validate checks structural invariants, fail-closed eligibility consistency, and ReportSHA256.
func (r TrialEvaluationReport) Validate() error {
	if r.SchemaVersion != TrialEvalSchemaVersion {
		return fmt.Errorf("%w: unsupported schema_version %q", ErrTrialEvalInvalid, r.SchemaVersion)
	}
	if err := ValidateDurationUpProtocolID(r.ProtocolID); err != nil {
		return fmt.Errorf("%w: invalid protocol_id: %v", ErrTrialEvalInvalid, err)
	}
	if r.ProtocolReceipt.ProtocolID != r.ProtocolID {
		return fmt.Errorf("%w: protocol_receipt.protocol_id mismatch", ErrTrialEvalInvalid)
	}
	if r.Verdict != TrialVerdictInsufficient && r.Verdict != TrialVerdictReject && r.Verdict != TrialVerdictEligibleForReview {
		return fmt.Errorf("%w: invalid verdict %q", ErrTrialEvalInvalid, r.Verdict)
	}
	if r.CanChangeDefaults || !r.DefaultUnchanged {
		return fmt.Errorf("%w: report cannot claim default change", ErrTrialEvalInvalid)
	}
	if !r.ExploratoryCompletedOnly.ExploratoryOnly {
		return fmt.Errorf("%w: exploratory block must be marked exploratory_only", ErrTrialEvalInvalid)
	}
	expected := trialevalf5.Evaluate(trialevalf5.Input{
		IntegrityOK: r.IntegrityOK, SafetyOK: r.SafetyOK, HasGuardrailBreach: r.HasGuardrailBreach,
		SupportOK: r.SupportOK, PrimaryOK: r.PrimaryOK, GuardrailsOK: r.GuardrailsOK,
		GovernanceOK: r.GovernanceOK, FixtureOnly: r.FixtureOnly,
	})
	if r.Verdict != expected.Verdict || r.EligibleForReview != expected.Eligible {
		return fmt.Errorf("%w: verdict disagrees with Fari policy predicates", ErrTrialEvalInvalid)
	}
	if r.FrozenAnalysis && (r.Resamples != TrialEvalDefaultResamples || r.Seed == 0 || r.Seed != r.ExpectedSeed) {
		return fmt.Errorf("%w: frozen_analysis invariant violated", ErrTrialEvalInvalid)
	}
	if r.Verdict == TrialVerdictEligibleForReview || r.EligibleForReview {
		allPassed := len(r.GatedTests) == TrialEvalNumGatedTests
		for _, gt := range r.GatedTests {
			if !gt.Passed || !gt.Finite || gt.Pairs != r.MaturedPairs || gt.Pairs < TrialEvalMinPairs {
				allPassed = false
				break
			}
		}
		if r.Verdict != TrialVerdictEligibleForReview || !r.EligibleForReview || !allPassed ||
			r.PilotOnly || r.FixtureOnly || r.EarlyInspection ||
			r.HorizonSeconds != TrialEvalDefaultHorizonSeconds ||
			r.NumGatedTests != TrialEvalNumGatedTests ||
			!r.FrozenAnalysis || r.Resamples != TrialEvalDefaultResamples || r.Seed == 0 || r.Seed != r.ExpectedSeed ||
			r.LockedPairs < TrialEvalMinPairs || r.RequiredPairs < TrialEvalMinPairs ||
			r.MaturedPairs < r.RequiredPairs || r.MissingPairs != 0 ||
			r.ImmaturePairs != 0 || r.IncompletePairs != 0 || r.Enrolled.UnpairedRoots != 0 ||
			r.Coverage.MatureRoots == 0 || r.Coverage.OutcomeCoverage != 1.0 || r.Coverage.CostCoverage != 1.0 ||
			r.Coverage.OpenUnresolvedRoots != 0 || r.Coverage.MissingBoardRoots != 0 ||
			r.Coverage.CostUnknownRoots != 0 || r.Coverage.CostMixedUnits || r.Coverage.CostUnit == "" ||
			isMissingCostSource(r.Coverage.CostSource) || isMissingCostSource(r.SignOff.CostSource) ||
			strings.TrimSpace(r.Coverage.CostSource) != strings.TrimSpace(r.SignOff.CostSource) ||
			r.Exposure.Assist.Raised <= 0 || r.Exposure.Assist.Lowered != 0 ||
			r.Exposure.Forecast.Raised != 0 || r.Exposure.Forecast.Lowered != 0 ||
			!r.ProtocolReceipt.ReceiptVerified || !isLowerHex64(r.ProtocolReceipt.ProtocolDigest) ||
			r.ProtocolReceipt.FrozenAtUnix <= 0 ||
			(r.ProtocolReceipt.Stopped && r.ProtocolReceipt.StopReason != "target_sample_size_reached") ||
			!r.SignOff.Present || !r.SignOff.Valid || !r.SignOff.BeforeStart || !r.SignOff.Independent ||
			!r.SignOff.CohortApproved || !r.SignOff.BudgetApproved ||
			!r.SignOff.MeterCoverageApproved || !r.SignOff.FrozenAnalysisApproved ||
			!isLowerHex64(r.SignOff.DigestSHA256) {
			return fmt.Errorf("%w: eligible_for_review invariant violated", ErrTrialEvalInvalid)
		}
	}
	if !isLowerHex64(r.ReportSHA256) {
		return fmt.Errorf("%w: invalid report_sha256", ErrTrialEvalDigest)
	}
	want, err := r.ComputeDigest()
	if err != nil {
		return err
	}
	if subtle.ConstantTimeCompare([]byte(r.ReportSHA256), []byte(want)) != 1 {
		return fmt.Errorf("%w: report_sha256 mismatch", ErrTrialEvalDigest)
	}
	return nil
}

func decodeSingleStrictJSONObject(raw []byte, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return fmt.Errorf("%w: expected JSON object", ErrTrialEvalInvalid)
	}
	if dup, err := hasDuplicateJSONObjectKey(trimmed); err != nil {
		return fmt.Errorf("%w: %v", ErrTrialEvalInvalid, err)
	} else if dup {
		return fmt.Errorf("%w: duplicate JSON object key", ErrTrialEvalInvalid)
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: %v", ErrTrialEvalInvalid, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: unexpected trailing JSON data", ErrTrialEvalInvalid)
	}
	return nil
}

// ParseTrialSignOffJSON parses a single strict JSON object into TrialSignOff,
// rejecting unknown fields, duplicate object keys, non-objects, and trailing tokens.
func ParseTrialSignOffJSON(raw []byte) (TrialSignOff, error) {
	var so TrialSignOff
	if err := decodeSingleStrictJSONObject(raw, &so); err != nil {
		return TrialSignOff{}, err
	}
	return so, nil
}

// ParseTrialEvaluationReportJSON parses and verifies a sealed TrialEvaluationReport.
func ParseTrialEvaluationReportJSON(raw []byte) (TrialEvaluationReport, error) {
	var rep TrialEvaluationReport
	if err := decodeSingleStrictJSONObject(raw, &rep); err != nil {
		return TrialEvaluationReport{}, err
	}
	if err := rep.Validate(); err != nil {
		return TrialEvaluationReport{}, err
	}
	return rep, nil
}

// EvaluateTrial performs read-only paired root-level analysis for an isolated D1 protocol.
// Legacy TrialID ("memoria-start-v1") is intentionally rejected here; use Report instead.
func (s *Store) EvaluateTrial(protocolID string, opts TrialEvalOptions) (TrialEvaluationReport, error) {
	if s == nil || s.dir == "" {
		return TrialEvaluationReport{}, fmt.Errorf("%w: missing store directory", ErrTrialEvalInvalid)
	}
	if err := ValidateDurationUpProtocolID(protocolID); err != nil {
		return TrialEvaluationReport{}, fmt.Errorf("%w: %v", ErrTrialEvalInvalid, err)
	}
	if opts.ExpectedProtocolDigest != "" && !isLowerHex64(opts.ExpectedProtocolDigest) {
		return TrialEvaluationReport{}, fmt.Errorf("%w: expected_protocol_digest must be 64 lowercase hex chars", ErrTrialEvalInvalid)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	protoRaw, err := os.ReadFile(s.protocolPath(protocolID))
	if err != nil {
		return TrialEvaluationReport{}, err
	}
	if dup, dErr := hasDuplicateJSONObjectKey(protoRaw); dErr != nil {
		return TrialEvaluationReport{}, fmt.Errorf("%w: invalid protocol JSON: %v", ErrTrialEvalInvalid, dErr)
	} else if dup {
		return TrialEvaluationReport{}, fmt.Errorf("%w: duplicate JSON key in protocol receipt", ErrTrialEvalInvalid)
	}
	var protoCheck ProtocolState
	if pDec := json.NewDecoder(bytes.NewReader(protoRaw)); pDec.Decode(&protoCheck) != nil {
		return TrialEvaluationReport{}, fmt.Errorf("%w: invalid protocol JSON", ErrTrialEvalInvalid)
	} else if varTrailing := (any)(nil); !errors.Is(pDec.Decode(&varTrailing), io.EOF) {
		return TrialEvaluationReport{}, fmt.Errorf("%w: trailing data in protocol receipt", ErrTrialEvalInvalid)
	}
	protoState, err := s.readProtocolStateLocked(protocolID)
	if err != nil {
		return TrialEvaluationReport{}, err
	}
	raw, err := os.ReadFile(filepath.Join(s.dir, protocolID+".json"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return TrialEvaluationReport{}, err
	}
	var rows []enrollment
	var dupJSONKey bool
	if len(raw) > 0 {
		dupJSONKey, err = hasDuplicateJSONObjectKey(raw)
		if err != nil {
			return TrialEvaluationReport{}, fmt.Errorf("%w: invalid ledger JSON: %v", ErrTrialEvalInvalid, err)
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		if err := dec.Decode(&rows); err != nil || rows == nil {
			return TrialEvaluationReport{}, fmt.Errorf("%w: invalid ledger JSON", ErrTrialEvalInvalid)
		}
		var trailing any
		if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
			return TrialEvaluationReport{}, fmt.Errorf("%w: trailing data in ledger JSON", ErrTrialEvalInvalid)
		}
	}
	return evaluateTrialState(*protoState, rows, dupJSONKey, opts)
}

func evaluateTrialState(protoState ProtocolState, rows []enrollment, dupJSONKey bool, opts TrialEvalOptions) (TrialEvaluationReport, error) {
	now := opts.Now.UTC()
	if opts.Now.IsZero() {
		now = time.Now().UTC()
	}
	resamples := opts.Resamples
	if resamples == 0 {
		resamples = TrialEvalDefaultResamples
	}
	if resamples < 0 {
		return TrialEvaluationReport{}, fmt.Errorf("%w: negative resamples", ErrTrialEvalInvalid)
	}
	frozenSeed := deriveTrialEvalSeed(protoState.Protocol.ExperimentSeed, protoState.Protocol.Digest)
	seed := opts.Seed
	if seed == 0 {
		seed = frozenSeed
	}
	frozenAnalysis := resamples == TrialEvalDefaultResamples && seed == frozenSeed

	horizonSec := protoState.Protocol.HorizonSeconds
	if horizonSec <= 0 {
		horizonSec = TrialEvalDefaultHorizonSeconds
	}
	horizon := time.Duration(horizonSec) * time.Second
	lockedPairs := protoState.Protocol.TargetSampleSize / 2
	requiredPairs := max(TrialEvalMinPairs, lockedPairs)

	var reasons []string
	addReason := func(r string) {
		if r != "" {
			reasons = append(reasons, r)
		}
	}

	integrityOK := true
	safetyOK := !opts.SafetyStop
	if opts.SafetyStop {
		addReason("safety_stop_flagged")
	}

	receiptVerified := protoState.Protocol.Digest != "" &&
		protoState.Protocol.Digest == protoState.Protocol.CanonicalDigest() &&
		protoState.Protocol.Validate() == nil &&
		protoState.FrozenAtUnix > 0
	if !receiptVerified {
		integrityOK = false
		addReason("invalid_protocol_receipt")
	}
	if opts.ExpectedProtocolDigest != "" && subtle.ConstantTimeCompare([]byte(opts.ExpectedProtocolDigest), []byte(protoState.Protocol.Digest)) != 1 {
		receiptVerified = false
		integrityOK = false
		addReason("protocol_digest_mismatch")
	}
	if horizonSec != TrialEvalDefaultHorizonSeconds {
		integrityOK = false
		addReason("horizon_not_3600s")
	}
	if dupJSONKey {
		integrityOK = false
		addReason("duplicate_json_event_key")
	}
	if protoState.Stopped {
		sr := strings.TrimSpace(protoState.StopReason)
		if sr == "target_sample_size_reached" {
			// Normal terminal enrollment stop.
		} else if sr == "safety_failure" || strings.HasPrefix(sr, "safety") {
			safetyOK = false
			addReason("safety_stop:" + sr)
		} else {
			integrityOK = false
			if sr == "" {
				sr = "unknown"
			}
			addReason("protocol_drift:" + sr)
		}
	}

	pilotOnly := opts.PilotOnly || lockedPairs < TrialEvalMinPairs
	if lockedPairs < TrialEvalMinPairs {
		addReason("pilot_only_locked_pairs_below_100")
	} else if opts.PilotOnly {
		addReason("pilot_only_flagged")
	}
	if protoState.Protocol.TargetSampleSize%2 != 0 {
		addReason("odd_target_sample_size")
	}
	if opts.FixtureOnly {
		addReason("fixture_only_not_eligible")
	}

	var enrolled TrialEnrollmentSummary
	var exclusions TrialExclusionsSummary
	exclusions.DuplicateMemberKeyDetected = dupJSONKey
	var coverage TrialCoverageSummary
	var exposure TrialExposureSummary
	requestedCostSource := strings.TrimSpace(opts.CostSource)
	costSource := requestedCostSource
	if costSource == "" && opts.SignOff != nil {
		costSource = strings.TrimSpace(opts.SignOff.CostSource)
	}
	if costSource == "" {
		costSource = "unspecified"
	}
	coverage.CostSource = costSource

	if len(rows) > protoState.Protocol.TargetSampleSize {
		integrityOK = false
		addReason("enrollment_exceeds_locked_target")
	}
	seenKeys := make(map[string]bool, len(rows))
	dupKey := make(map[string]bool)
	var earliestStart time.Time
	hasEarliest := false
	for _, r := range rows {
		enrolled.TotalRoots++
		switch r.Arm {
		case ForecastArm:
			enrolled.ForecastRoots++
		case AssistArm:
			enrolled.AssistRoots++
		default:
			integrityOK = false
			addReason("invalid_arm_value")
		}
		if !isLowerHex64(r.Key) || r.Started.IsZero() || r.Samples < 0 || r.Members == nil {
			integrityOK = false
			addReason("invalid_enrollment_row")
		}
		if !r.Started.IsZero() && protoState.FrozenAtUnix > 0 && r.Started.UTC().Unix() < protoState.FrozenAtUnix {
			integrityOK = false
			addReason("root_started_before_protocol_freeze")
		}
		// Detect safety/actuation guard violations immediately across all enrolled rows (including immature/unpaired).
		for _, m := range r.Members {
			if r.Arm == AssistArm && m.Lowered > 0 {
				safetyOK = false
				addReason("assist_arm_lowered_guard_violation")
			}
			if r.Arm == ForecastArm && (m.Raised > 0 || m.Lowered > 0) {
				integrityOK = false
				addReason("forecast_arm_actuated")
			}
		}
		if r.Key != "" {
			if seenKeys[r.Key] {
				exclusions.DuplicateRootRows++
				dupKey[r.Key] = true
				integrityOK = false
				addReason("duplicate_root_key")
			}
			seenKeys[r.Key] = true
		}
		if !r.Started.IsZero() && (!hasEarliest || r.Started.Before(earliestStart)) {
			earliestStart = r.Started.UTC()
			hasEarliest = true
		}
	}

	type rootEval struct {
		hasRoot      bool
		completed    bool
		elapsedSec   float64
		cappedSec    float64
		completed1h  float64
		firstPass    float64
		reworks      float64
		costKnown    bool
		costUnit     string
		costValue    float64
		missingBoard bool
		invalidNum   bool
		invalidUnit  bool
		guardLowered bool
		guardRaised  bool
	}
	evalRoot := func(r enrollment, isAssist bool, exp *TrialArmExposure) rootEval {
		var re rootEval
		re.cappedSec = horizon.Seconds()
		rootOut, ok := r.Members[r.Key]
		re.hasRoot = ok
		if ok && (rootOut.Finished.IsZero() || rootOut.Finished.Before(r.Started)) {
			re.invalidNum = true
		}
		var tasks, accepted, firstPass, reworks int
		var evaluated, wouldRaise, raised, lowered, switched, missingBoard, unknown int
		for _, m := range r.Members {
			if m.Tasks < 0 || m.Accepted < 0 || m.FirstPass < 0 || m.InfraRetries < 0 ||
				m.CodeReworks < 0 || m.Reworked < 0 || m.Reworks < 0 ||
				m.Evaluated < 0 || m.Raised < 0 || m.Lowered < 0 || m.Switched < 0 ||
				m.EffortRequested < 0 || m.MissingBoard < 0 || m.WouldRaise < 0 || m.Unknown < 0 ||
				m.Accepted > m.Tasks || m.FirstPass > m.Tasks || m.FirstPass > m.Accepted {
				re.invalidNum = true
			}
			tasks += m.Tasks
			accepted += m.Accepted
			firstPass += m.FirstPass
			reworks += m.Reworks
			evaluated += m.Evaluated
			wouldRaise += m.WouldRaise
			raised += m.Raised
			lowered += m.Lowered
			switched += m.Switched
			missingBoard += m.MissingBoard
			unknown += m.Unknown
		}
		exp.Evaluated += evaluated
		exp.WouldRaise += wouldRaise
		exp.Raised += raised
		exp.Lowered += lowered
		exp.Switched += switched
		exp.MissingBoard += missingBoard
		exp.Unknown += unknown
		if wouldRaise > 0 {
			exp.RootsWithWouldRaise++
		}
		if raised > 0 {
			exp.RootsWithRaised++
		}
		if switched > 0 {
			exp.RootsWithSwitched++
		}
		if missingBoard > 0 {
			re.missingBoard = true
		}
		if isAssist && lowered > 0 {
			re.guardLowered = true
		}
		if !isAssist && (raised > 0 || lowered > 0) {
			re.guardRaised = true
		}
		if ok && rootOut.Completed && !re.invalidNum {
			re.completed = true
			re.elapsedSec = rootOut.Finished.Sub(r.Started).Seconds()
			if re.elapsedSec <= horizon.Seconds() {
				re.cappedSec = re.elapsedSec
				re.completed1h = 1.0
			}
		}
		if tasks > 0 && firstPass > 0 {
			re.firstPass = float64(firstPass) / float64(tasks)
		}
		re.reworks = float64(reworks)
		if ok && rootOut.CostKnown {
			unit := strings.TrimSpace(rootOut.CostUnit)
			low := strings.ToLower(unit)
			if unit == "" || low == "tier" || low == "model_tier" || low == "rank" {
				re.invalidUnit = true
			} else if math.IsNaN(rootOut.CostValue) || math.IsInf(rootOut.CostValue, 0) || rootOut.CostValue < 0 {
				re.invalidNum = true
			} else {
				re.costKnown = true
				re.costUnit = unit
				re.costValue = rootOut.CostValue
			}
		}
		return re
	}

	var primaryPairs, compPairs, fpPairs, rwPairs, costPairs, explCompPairs [][2]float64
	var costUnit string
	var maturedPairs, immaturePairs, unpairedRoots int

	for i := 0; i < len(rows); i += 2 {
		if i+1 >= len(rows) {
			unpairedRoots++
			break
		}
		enrolled.CompletePairsEnrolled++
		f, a := rows[i], rows[i+1]
		if dupKey[f.Key] || dupKey[a.Key] {
			continue
		}
		if (f.Arm != ForecastArm && f.Arm != AssistArm) || (a.Arm != ForecastArm && a.Arm != AssistArm) || f.Arm == a.Arm {
			exclusions.InconsistentArmPairs++
			integrityOK = false
			addReason("inconsistent_arms")
			continue
		}
		if f.Arm == AssistArm {
			f, a = a, f
		}
		if f.Started.IsZero() || a.Started.IsZero() || now.Before(f.Started) || now.Before(a.Started) {
			exclusions.FutureEnrollmentPairs++
			immaturePairs++
			continue
		}
		if now.Sub(f.Started) < horizon || now.Sub(a.Started) < horizon {
			immaturePairs++
			continue
		}
		maturedPairs++
		rf := evalRoot(f, false, &exposure.Forecast)
		ra := evalRoot(a, true, &exposure.Assist)
		for _, re := range []rootEval{rf, ra} {
			coverage.MatureRoots++
			if re.invalidNum {
				exclusions.InvalidNumericRoots++
				integrityOK = false
				addReason("invalid_numerics")
			}
			if re.invalidUnit {
				coverage.InvalidCostUnitRoots++
				coverage.CostUnknownRoots++
				integrityOK = false
				addReason("invalid_cost_unit")
			}
			if re.guardLowered {
				safetyOK = false
				addReason("assist_arm_lowered_guard_violation")
			}
			if re.guardRaised {
				integrityOK = false
				addReason("forecast_arm_actuated")
			}
			if re.missingBoard {
				coverage.MissingBoardRoots++
			}
			if re.hasRoot {
				coverage.ResolvedOutcomeRoots++
				if re.completed {
					coverage.CompletedRoots++
					if re.completed1h == 1.0 {
						coverage.CompletedWithinHorizonRoots++
					}
				} else {
					coverage.FailedOrCancelledRoots++
				}
			} else {
				coverage.OpenUnresolvedRoots++
			}
			if re.costKnown {
				coverage.CostKnownRoots++
				if !coverage.CostMixedUnits {
					if costUnit == "" {
						costUnit = re.costUnit
					} else if costUnit != re.costUnit {
						coverage.CostMixedUnits = true
						costUnit = ""
					}
				}
			} else if !re.invalidUnit {
				coverage.CostUnknownRoots++
			}
		}

		primaryPairs = append(primaryPairs, [2]float64{rf.cappedSec, ra.cappedSec})
		compPairs = append(compPairs, [2]float64{rf.completed1h, ra.completed1h})
		if rf.hasRoot && ra.hasRoot {
			fpPairs = append(fpPairs, [2]float64{rf.firstPass, ra.firstPass})
			rwPairs = append(rwPairs, [2]float64{rf.reworks, ra.reworks})
		} else {
			exclusions.UnresolvedPairsExcludedQual++
		}
		if rf.costKnown && ra.costKnown {
			if rf.costUnit == ra.costUnit && !coverage.CostMixedUnits {
				costPairs = append(costPairs, [2]float64{rf.costValue, ra.costValue})
			} else {
				exclusions.MixedCostUnitPairsExcluded++
			}
		} else {
			exclusions.MissingCostPairsExcludedCost++
		}
		if rf.completed && ra.completed {
			explCompPairs = append(explCompPairs, [2]float64{rf.elapsedSec, ra.elapsedSec})
		}
	}
	if coverage.CostMixedUnits {
		exclusions.MixedCostUnitPairsExcluded += len(costPairs)
		costPairs = nil
		addReason("cost_mixed_units")
	}
	coverage.CostUnit = costUnit
	enrolled.UnpairedRoots = unpairedRoots
	if coverage.MatureRoots > 0 {
		coverage.OutcomeCoverage = float64(coverage.ResolvedOutcomeRoots) / float64(coverage.MatureRoots)
		coverage.CostCoverage = float64(coverage.CostKnownRoots) / float64(coverage.MatureRoots)
	}

	exposure.AssistMinusForecastRaised = exposure.Assist.Raised - exposure.Forecast.Raised
	exposure.AssistMinusForecastSwitched = exposure.Assist.Switched - exposure.Forecast.Switched
	if maturedPairs > 0 {
		n := float64(maturedPairs)
		exposure.AssistRaisedRate = floatPtr(float64(exposure.Assist.RootsWithRaised) / n)
		exposure.AssistSwitchedRate = floatPtr(float64(exposure.Assist.RootsWithSwitched) / n)
		exposure.ForecastWouldRaiseRate = floatPtr(float64(exposure.Forecast.RootsWithWouldRaise) / n)
	}

	rng := splitMix64(seed)
	var effects TrialPairedEffects
	if len(primaryPairs) > 0 && resamples > 0 {
		effects.PrimaryCappedSeconds = bootstrapPairedDiff(primaryPairs, resamples, &rng, true)
		effects.Completion1h = bootstrapPairedDiff(compPairs, resamples, &rng, false)
	}
	if len(fpPairs) > 0 && resamples > 0 {
		effects.FirstPassFraction = bootstrapPairedDiff(fpPairs, resamples, &rng, false)
		effects.ReworksPerRoot = bootstrapPairedDiff(rwPairs, resamples, &rng, false)
	}
	if len(costPairs) > 0 && resamples > 0 && !coverage.CostMixedUnits {
		effects.CostPerRoot = bootstrapPairedCost(costPairs, costUnit, resamples, &rng)
	}

	expl := TrialExploratoryCompletedOnly{
		ExploratoryOnly: true,
		Label:           "exploratory_completed_only_not_for_decision",
		CompletedPairs:  len(explCompPairs),
	}
	if len(explCompPairs) > 0 {
		var sf, sa float64
		for _, p := range explCompPairs {
			sf += p[0]
			sa += p[1]
		}
		mf, ma := sf/float64(len(explCompPairs)), sa/float64(len(explCompPairs))
		expl.ForecastMeanSeconds = floatPtr(mf)
		expl.AssistMeanSeconds = floatPtr(ma)
		expl.AssistMinusForecastSeconds = floatPtr(ma - mf)
		if mf > 0 {
			expl.ReductionPct = floatPtr(-100.0 * (ma - mf) / mf)
		}
	}

	incompletePairs := max(0, enrolled.CompletePairsEnrolled-maturedPairs)
	missingPairs := max(0, requiredPairs-maturedPairs)
	earlyInspection := (!protoState.Stopped && enrolled.TotalRoots < protoState.Protocol.TargetSampleSize) ||
		immaturePairs > 0 || maturedPairs < requiredPairs

	supportOK := !pilotOnly && protoState.Protocol.TargetSampleSize%2 == 0
	failSupport := func(cond bool, reason string) {
		if cond {
			supportOK = false
			addReason(reason)
		}
	}
	failSupport(resamples < TrialEvalDefaultResamples, "insufficient_resamples")
	failSupport(!frozenAnalysis, "nonfrozen_analysis")
	failSupport(earlyInspection, "early_inspection")
	failSupport(immaturePairs > 0, "immature_pairs")
	failSupport(unpairedRoots > 0, "unpaired_roots")
	failSupport(maturedPairs < requiredPairs, "insufficient_mature_pairs")
	failSupport(protoState.Stopped && protoState.StopReason == "target_sample_size_reached" && maturedPairs < lockedPairs, "missing_pairs_at_final_analysis")
	failSupport(coverage.OpenUnresolvedRoots > 0 || coverage.MatureRoots == 0 || coverage.OutcomeCoverage < 1.0, "unresolved_outcome_coverage")
	failSupport(coverage.MissingBoardRoots > 0, "missing_board_measurement_gap")
	failSupport(coverage.CostMixedUnits || coverage.CostUnknownRoots > 0 || coverage.MatureRoots == 0 || coverage.CostCoverage < 1.0, "missing_cost_coverage")
	failSupport(exposure.Assist.Raised == 0, "no_raised_inputs")
	failSupport(effects.PrimaryCappedSeconds != nil && effects.PrimaryCappedSeconds.ZeroBaseline, "zero_primary_baseline")
	failSupport(effects.CostPerRoot != nil && effects.CostPerRoot.ZeroBaseline, "zero_cost_baseline")

	// Evaluate the 5 pre-registered Bonferroni-adjusted tests.
	gated := make([]TrialGatedTest, 5)
	primaryOK := false
	{
		t0 := TrialGatedTest{ID: "primary:capped_seconds", Role: "primary", Operator: "<", Threshold: 0.0}
		if pm := effects.PrimaryCappedSeconds; pm != nil {
			t0.Pairs = pm.Pairs
			t0.Finite = pm.Finite
			t0.Point = pm.ReductionPct
			t0.Bound = floatPtr(pm.CIHigh)
			if pm.Finite && !pm.ZeroBaseline && pm.ReductionPct != nil && *pm.ReductionPct >= TrialEvalMinPrimaryReductionPct-trialEvalFloatEps && pm.CIHigh < 0.0 {
				t0.Passed = true
				primaryOK = true
			} else if pm.Finite && !pm.ZeroBaseline && pm.ReductionPct != nil && *pm.ReductionPct >= TrialEvalMinPrimaryReductionPct-trialEvalFloatEps {
				// Point reduction meets >=5% but the upper CI bound has not excluded 0s: inconclusive, not a rejection.
				supportOK = false
				addReason("primary_ci_hi_not_negative")
				addReason("primary_inconclusive")
			} else if pm.Finite && !pm.ZeroBaseline {
				addReason("primary_reduction_below_5pct")
				if pm.CIHigh >= 0.0 {
					addReason("primary_ci_hi_not_negative")
				}
			}
			if !pm.Finite {
				supportOK = false
				addReason("primary_non_finite")
			}
		}
		gated[0] = t0
	}

	sufficientForBreach := !pilotOnly && maturedPairs >= requiredPairs && resamples >= TrialEvalDefaultResamples
	hasGuardrailBreach := false
	guardrailsOK := true

	evalGuardrail := func(idx int, id string, isLower bool, thresh float64, pm *TrialPairedMetric, failReason, inconclusiveReason string) {
		op := "<="
		if isLower {
			op = ">="
		}
		gt := TrialGatedTest{ID: id, Role: "guardrail", Operator: op, Threshold: thresh}
		if pm == nil {
			guardrailsOK = false
			gated[idx] = gt
			return
		}
		gt.Pairs, gt.Finite, gt.Point = pm.Pairs, pm.Finite, floatPtr(pm.AssistMinusForecast)
		bound := pm.CIHigh
		if isLower {
			bound = pm.CILow
		}
		gt.Bound = floatPtr(bound)
		harmDemonstrated := (isLower && pm.CIHigh < thresh-trialEvalFloatEps) || (!isLower && pm.CILow > thresh+trialEvalFloatEps)
		switch {
		case !pm.Finite:
			supportOK, guardrailsOK = false, false
			addReason(failReason + "_non_finite")
		case (isLower && bound >= thresh-trialEvalFloatEps) || (!isLower && bound <= thresh+trialEvalFloatEps):
			gt.Passed = true
		case sufficientForBreach && pm.Pairs >= requiredPairs && harmDemonstrated:
			guardrailsOK, hasGuardrailBreach = false, true
			addReason(failReason)
		default:
			guardrailsOK = false
			addReason(inconclusiveReason)
		}
		gated[idx] = gt
	}
	evalGuardrail(1, "guardrail:completion_1h", true, TrialEvalMinCompletionDelta, effects.Completion1h, "guardrail_completion_failed", "guardrail_completion_inconclusive")
	evalGuardrail(2, "guardrail:first_pass_fraction", true, TrialEvalMinFirstPassDelta, effects.FirstPassFraction, "guardrail_first_pass_failed", "guardrail_first_pass_inconclusive")
	evalGuardrail(3, "guardrail:reworks_per_root", false, TrialEvalMaxReworkDelta, effects.ReworksPerRoot, "guardrail_rework_failed", "guardrail_rework_inconclusive")

	{
		gt := TrialGatedTest{ID: "guardrail:cost_relative_increase", Role: "guardrail", Operator: "<=", Threshold: TrialEvalMaxCostRelDelta}
		if cm := effects.CostPerRoot; cm != nil && !coverage.CostMixedUnits {
			gt.Pairs = cm.Pairs
			gt.Finite = cm.Finite
			gt.Point = cm.RelativeIncrease
			gt.Bound = cm.RelativeCIHigh
			if !cm.Finite || cm.RelativeCIHigh == nil {
				supportOK = false
				guardrailsOK = false
				if !cm.ZeroBaseline {
					addReason("guardrail_cost_non_finite")
				}
			} else if *cm.RelativeCIHigh <= TrialEvalMaxCostRelDelta+trialEvalFloatEps {
				gt.Passed = true
			} else if sufficientForBreach && cm.Pairs >= requiredPairs && cm.RelativeCILow != nil && *cm.RelativeCILow > TrialEvalMaxCostRelDelta+trialEvalFloatEps {
				guardrailsOK, hasGuardrailBreach = false, true
				addReason("guardrail_cost_failed")
			} else {
				guardrailsOK = false
				addReason("guardrail_cost_inconclusive")
			}
		} else {
			guardrailsOK = false
		}
		gated[4] = gt
	}

	signOffSummary := validateTrialSignOff(opts.SignOff, protoState, earliestStart, hasEarliest, requestedCostSource)
	for _, r := range signOffSummary.Reasons {
		addReason(r)
	}
	governanceOK := receiptVerified && signOffSummary.Valid && signOffSummary.BeforeStart

	dec := trialevalf5.Evaluate(trialevalf5.Input{
		IntegrityOK:        integrityOK,
		SafetyOK:           safetyOK,
		HasGuardrailBreach: hasGuardrailBreach,
		SupportOK:          supportOK,
		PrimaryOK:          primaryOK,
		GuardrailsOK:       guardrailsOK,
		GovernanceOK:       governanceOK,
		FixtureOnly:        opts.FixtureOnly,
	})
	addReason(dec.Reason)
	slices.Sort(reasons)
	reasons = slices.Compact(reasons)

	status := "final"
	switch {
	case !safetyOK:
		status = "safety_stopped"
	case !integrityOK:
		status = "integrity_failed"
	case pilotOnly:
		status = "pilot_only"
	case earlyInspection:
		status = "early_inspection"
	}

	rep := TrialEvaluationReport{
		SchemaVersion:           TrialEvalSchemaVersion,
		ProtocolID:              protoState.Protocol.ProtocolID,
		EvaluatedAtUnix:         now.Unix(),
		HorizonSeconds:          horizonSec,
		AnalysisStatus:          status,
		PilotOnly:               pilotOnly,
		FixtureOnly:             opts.FixtureOnly,
		EarlyInspection:         earlyInspection,
		RequiredPairs:           requiredPairs,
		LockedPairs:             lockedPairs,
		MissingPairs:            missingPairs,
		Resamples:               resamples,
		Seed:                    seed,
		ExpectedSeed:            frozenSeed,
		FrozenAnalysis:          frozenAnalysis,
		FamilyAlpha:             TrialEvalFamilyAlpha,
		NumGatedTests:           TrialEvalNumGatedTests,
		PerTestAlpha:            TrialEvalPerTestAlpha,
		BonferroniLowerQuantile: TrialEvalBonferroniLowerQuantile,
		BonferroniUpperQuantile: TrialEvalBonferroniUpperQuantile,
		ProtocolReceipt: TrialProtocolReceipt{
			ProtocolID:          protoState.Protocol.ProtocolID,
			ProtocolDigest:      protoState.Protocol.Digest,
			PolicyDigest:        protoState.Protocol.PolicyDigest,
			BinaryCohort:        protoState.Protocol.BinaryCohort,
			HostCohort:          protoState.Protocol.HostCohort,
			ModelCatalogDigest:  protoState.Protocol.ModelCatalogDigest,
			LocalRoomSHA256:     protoState.Protocol.LocalRoomSHA256,
			StarterMode:         protoState.Protocol.StarterMode,
			StarterBundleSHA256: protoState.Protocol.StarterBundleSHA256,
			StarterDisabled:     protoState.Protocol.StarterDisabled,
			HorizonSeconds:      horizonSec,
			TargetSampleSize:    protoState.Protocol.TargetSampleSize,
			LockedPairs:         lockedPairs,
			FrozenAtUnix:        protoState.FrozenAtUnix,
			Stopped:             protoState.Stopped,
			StoppedAtUnix:       protoState.StoppedAtUnix,
			StopReason:          protoState.StopReason,
			ReceiptVerified:     receiptVerified,
		},
		SignOff:                  signOffSummary,
		Enrolled:                 enrolled,
		MaturedPairs:             maturedPairs,
		IncompletePairs:          incompletePairs,
		ImmaturePairs:            immaturePairs,
		Exclusions:               exclusions,
		Coverage:                 coverage,
		Exposure:                 exposure,
		PairedEffects:            effects,
		ExploratoryCompletedOnly: expl,
		GatedTests:               gated,
		IntegrityOK:              integrityOK,
		SafetyOK:                 safetyOK,
		HasGuardrailBreach:       hasGuardrailBreach,
		SupportOK:                supportOK,
		PrimaryOK:                primaryOK,
		GuardrailsOK:             guardrailsOK,
		GovernanceOK:             governanceOK,
		Verdict:                  dec.Verdict,
		EligibleForReview:        dec.Eligible,
		PolicyBasis:              dec.Reason,
		Reasons:                  reasons,
		DefaultUnchanged:         true,
		CanChangeDefaults:        false,
	}
	d, err := rep.ComputeDigest()
	if err != nil {
		return TrialEvaluationReport{}, err
	}
	rep.ReportSHA256 = d
	return rep, nil
}

func isMissingCostSource(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "unspecified", "unknown", "none":
		return true
	default:
		return false
	}
}

func validateTrialSignOff(so *TrialSignOff, protoState ProtocolState, earliestStart time.Time, hasEarliest bool, requestedCostSource string) TrialSignOffSummary {
	if so == nil {
		return TrialSignOffSummary{Present: false, Reasons: []string{"missing_signoff"}}
	}
	raw, _ := json.Marshal(so)
	signedCS := strings.TrimSpace(so.CostSource)
	sum := TrialSignOffSummary{
		Present:                true,
		DigestSHA256:           digest(raw),
		SignedAtUnix:           so.SignedAtUnix,
		Independent:            so.Independent,
		CohortApproved:         so.CohortApproved,
		BudgetApproved:         so.BudgetApproved,
		MeterCoverageApproved:  so.MeterCoverageApproved,
		FrozenAnalysisApproved: so.FrozenAnalysisApproved,
		CostSource:             signedCS,
	}
	ok := true
	if so.ProtocolID != protoState.Protocol.ProtocolID {
		ok = false
		sum.Reasons = append(sum.Reasons, "signoff_protocol_id_mismatch")
	}
	if !isLowerHex64(so.ProtocolDigest) || !isLowerHex64(protoState.Protocol.Digest) ||
		subtle.ConstantTimeCompare([]byte(so.ProtocolDigest), []byte(protoState.Protocol.Digest)) != 1 {
		ok = false
		sum.Reasons = append(sum.Reasons, "signoff_protocol_digest_mismatch")
	}
	if strings.TrimSpace(so.Reviewer) == "" {
		ok = false
		sum.Reasons = append(sum.Reasons, "signoff_missing_reviewer")
	}
	if !so.Independent {
		ok = false
		sum.Reasons = append(sum.Reasons, "signoff_not_independent")
	}
	if !so.CohortApproved || !so.BudgetApproved || !so.MeterCoverageApproved || !so.FrozenAnalysisApproved {
		ok = false
		sum.Reasons = append(sum.Reasons, "signoff_incomplete_approvals")
	}
	if isMissingCostSource(signedCS) {
		ok = false
		sum.Reasons = append(sum.Reasons, "signoff_missing_cost_source")
	} else if reqCS := strings.TrimSpace(requestedCostSource); reqCS != "" && reqCS != signedCS {
		ok = false
		sum.Reasons = append(sum.Reasons, "signoff_cost_source_mismatch")
	}
	before := so.SignedAtUnix > 0 && protoState.FrozenAtUnix > 0 && so.SignedAtUnix <= protoState.FrozenAtUnix
	if hasEarliest && so.SignedAtUnix > earliestStart.Unix() {
		before = false
	}
	sum.BeforeStart = before
	if !before {
		ok = false
		sum.Reasons = append(sum.Reasons, "signoff_not_before_start")
	}
	sum.Valid = ok
	return sum
}

func deriveTrialEvalSeed(expSeed, protoDigest string) uint64 {
	h := sha256.Sum256([]byte(expSeed + "\x00" + protoDigest))
	s := binary.LittleEndian.Uint64(h[:8])
	if s == 0 {
		return TrialEvalDefaultSeed
	}
	return s
}

func splitMix64(seed uint64) func() uint64 {
	state := seed
	if state == 0 {
		state = TrialEvalDefaultSeed
	}
	return func() uint64 {
		state += 0x9e3779b97f4a7c15
		z := state
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		return z ^ (z >> 31)
	}
}

func percentileType7(sorted []float64, q float64) float64 {
	n := len(sorted)
	if n == 0 {
		return math.NaN()
	}
	if n == 1 {
		return sorted[0]
	}
	pos := q * float64(n-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return sorted[lo]
	}
	frac := pos - float64(lo)
	return sorted[lo] + frac*(sorted[hi]-sorted[lo])
}

func isFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

func pairMeans(pairs [][2]float64) (mf, ma, obs float64, finite, zeroBase bool) {
	var sf, sa float64
	for _, p := range pairs {
		sf += p[0]
		sa += p[1]
	}
	nf := float64(len(pairs))
	mf, ma = sf/nf, sa/nf
	obs = ma - mf
	finite = isFinite(mf) && isFinite(ma) && isFinite(obs)
	zeroBase = mf <= 0
	if !finite {
		mf, ma, obs = 0, 0, 0
	}
	return mf, ma, obs, finite, zeroBase
}

func sampleStdDev(samples []float64, sum float64) float64 {
	if len(samples) <= 1 {
		return 0
	}
	mean := sum / float64(len(samples))
	var ss float64
	for _, v := range samples {
		z := v - mean
		ss += z * z
	}
	return math.Sqrt(ss / float64(len(samples)-1))
}

func bootstrapPairedDiff(pairs [][2]float64, resamples int, rng *func() uint64, withReduction bool) *TrialPairedMetric {
	n := len(pairs)
	if n == 0 || resamples <= 0 {
		return nil
	}
	mf, ma, obs, finite, zeroBase := pairMeans(pairs)
	out := &TrialPairedMetric{
		Pairs: n, ForecastMean: mf, AssistMean: ma, AssistMinusForecast: obs,
		Finite: finite, ZeroBaseline: zeroBase,
	}
	if withReduction && finite && !zeroBase {
		out.ReductionPct = floatPtr(-100.0 * obs / mf)
	}
	if !finite {
		return out
	}
	next, nf, un := *rng, float64(n), uint64(n)
	samples := make([]float64, resamples)
	var sumB float64
	for b := range resamples {
		var bf, ba float64
		for range n {
			p := pairs[next()%un]
			bf += p[0]
			ba += p[1]
		}
		d := (ba - bf) / nf
		if !isFinite(d) {
			out.Finite = false
			return out
		}
		samples[b] = d
		sumB += d
	}
	out.StdError = sampleStdDev(samples, sumB)
	slices.Sort(samples)
	out.CILow = percentileType7(samples, TrialEvalBonferroniLowerQuantile)
	out.CIHigh = percentileType7(samples, TrialEvalBonferroniUpperQuantile)
	out.Finite = isFinite(out.CILow) && isFinite(out.CIHigh) && isFinite(out.StdError)
	if !out.Finite {
		out.CILow, out.CIHigh, out.StdError = 0, 0, 0
	}
	return out
}

func bootstrapPairedCost(pairs [][2]float64, unit string, resamples int, rng *func() uint64) *TrialCostMetric {
	n := len(pairs)
	if n == 0 || resamples <= 0 {
		return nil
	}
	mf, ma, obs, finite, zeroBase := pairMeans(pairs)
	out := &TrialCostMetric{
		Unit: unit, Pairs: n, ForecastMean: mf, AssistMean: ma, AssistMinusForecast: obs,
		Finite: finite, ZeroBaseline: zeroBase,
	}
	if !finite || zeroBase {
		return out
	}
	out.RelativeIncrease = floatPtr(obs / mf)
	next, nf, un := *rng, float64(n), uint64(n)
	absSamples, relSamples := make([]float64, resamples), make([]float64, resamples)
	var sumAbs float64
	relFinite := true
	for b := range resamples {
		var bf, ba float64
		for range n {
			p := pairs[next()%un]
			bf += p[0]
			ba += p[1]
		}
		d := (ba - bf) / nf
		if !isFinite(d) {
			out.Finite = false
			return out
		}
		absSamples[b] = d
		sumAbs += d
		if bf <= 0 {
			relFinite = false
		} else {
			r := (ba - bf) / bf
			if !isFinite(r) {
				relFinite = false
			}
			relSamples[b] = r
		}
	}
	out.StdError = sampleStdDev(absSamples, sumAbs)
	slices.Sort(absSamples)
	out.CILow = percentileType7(absSamples, TrialEvalBonferroniLowerQuantile)
	out.CIHigh = percentileType7(absSamples, TrialEvalBonferroniUpperQuantile)
	if !relFinite {
		out.Finite = false
		return out
	}
	slices.Sort(relSamples)
	rLo := percentileType7(relSamples, TrialEvalBonferroniLowerQuantile)
	rHi := percentileType7(relSamples, TrialEvalBonferroniUpperQuantile)
	out.RelativeCILow, out.RelativeCIHigh = floatPtr(rLo), floatPtr(rHi)
	out.Finite = isFinite(out.CILow) && isFinite(out.CIHigh) && isFinite(out.StdError) && isFinite(rLo) && isFinite(rHi)
	if !out.Finite {
		out.CILow, out.CIHigh, out.StdError = 0, 0, 0
		out.RelativeCILow, out.RelativeCIHigh = nil, nil
	}
	return out
}

func floatPtr(v float64) *float64 {
	return &v
}

func hasDuplicateJSONObjectKey(raw []byte) (bool, error) {
	type frame struct {
		isObj     bool
		expectKey bool
		keys      map[string]struct{}
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var stack []frame
	consumeVal := func() {
		if len(stack) > 0 && stack[len(stack)-1].isObj && !stack[len(stack)-1].expectKey {
			stack[len(stack)-1].expectKey = true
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
				consumeVal()
				stack = append(stack, frame{isObj: true, expectKey: true, keys: make(map[string]struct{})})
			case '[':
				consumeVal()
				stack = append(stack, frame{isObj: false})
			case '}', ']':
				if len(stack) > 0 {
					stack = stack[:len(stack)-1]
				}
			}
		case string:
			if len(stack) > 0 && stack[len(stack)-1].isObj && stack[len(stack)-1].expectKey {
				top := &stack[len(stack)-1]
				if _, dup := top.keys[v]; dup {
					return true, nil
				}
				top.keys[v] = struct{}{}
				top.expectKey = false
			} else {
				consumeVal()
			}
		default:
			consumeVal()
		}
	}
}
