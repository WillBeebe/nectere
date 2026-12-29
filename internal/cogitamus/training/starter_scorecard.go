package training

import (
	"bytes"
	"cmp"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training/internal/trainingf5"
)

const (
	// StarterScorecardSchemaVersion identifies the sealed B3 held-out scorecard JSON schema.
	StarterScorecardSchemaVersion = "nectere/starter-scorecard/v1"

	// StarterScorecardFamilyAlpha is the simultaneous one-sided 95% family-wise error rate.
	StarterScorecardFamilyAlpha = 0.05

	// Proposed B3 release gate floors (stricter than the generic 10-root/30-task floor).
	StarterScorecardMinTestRoots       = 50
	StarterScorecardMinTestTasks       = 150
	StarterScorecardMinChangedRowRoots = 5
	StarterScorecardMinWarmGE24Roots   = 20

	// Release gate upper confidence bound thresholds (candidate minus incumbent; lower is better).
	StarterScorecardMaxColdBrierUB = 0.005
	StarterScorecardMaxWarmLLUB    = 0.005

	// Shifted synthetic invariant limits aligned with internal/turnloop/replay/ablation/starter.go.
	starterShiftProbeCount   = 48.0
	starterShiftMaxTakeover  = 0.25
	starterShiftMaxGuard     = 0.50
	maxStarterScorecardBytes = 8 << 20 // 8 MiB

	// Warm replay prior-count strata labels.
	WarmStratumZero = "0"
	WarmStratumMid  = "1-23"
	WarmStratumHigh = ">=24"
)

// StarterScorecardVerdict is the bounded release-gate decision for a frozen candidate.
type StarterScorecardVerdict string

const (
	StarterVerdictPass         StarterScorecardVerdict = "pass"
	StarterVerdictReject       StarterScorecardVerdict = "reject"
	StarterVerdictInsufficient StarterScorecardVerdict = "insufficient"
	StarterVerdictUnchanged    StarterScorecardVerdict = "unchanged"
)

// Valid reports whether v is a recognized B3 scorecard verdict.
func (v StarterScorecardVerdict) Valid() bool {
	switch v {
	case StarterVerdictPass, StarterVerdictReject, StarterVerdictInsufficient, StarterVerdictUnchanged:
		return true
	default:
		return false
	}
}

var (
	// ErrStarterScorecardInvalid indicates invalid scorecard inputs, trust anchor, or config.
	ErrStarterScorecardInvalid = errors.New("cogitamus/training: invalid starter scorecard input")
	// ErrStarterScorecardConflict indicates provenance, digest, split, or carried-forward mismatch.
	ErrStarterScorecardConflict = errors.New("cogitamus/training: starter scorecard provenance or split conflict")
	// ErrStarterScorecardDigest indicates corrupt, non-canonical, or mismatched scorecard JSON.
	ErrStarterScorecardDigest = errors.New("cogitamus/training: starter scorecard digest mismatch")
	// ErrBaselineExportNotPromotion indicates --allow-baseline-export cannot serve as promotion evidence.
	ErrBaselineExportNotPromotion = errors.New("cogitamus/training: --allow-baseline-export is not promotion evidence")
)

// StarterScorecardOptions configures isolated offline B3 scoring of a frozen B2 candidate.
type StarterScorecardOptions struct {
	// Incumbent optionally supplies an already-loaded incumbent StarterBundle.
	// When nil, startermemoria.LoadEmbeddedStarterBundle() is loaded without mutation.
	Incumbent *startermemoria.StarterBundle

	// CandidateTrust is the explicit test-only TrustAnchor (Ed25519 key(s) or canonical
	// digest pin) used to verify the candidate bundle in isolation without altering
	// startermemoria.EmbeddedBundleSHA256. Required for all non-embedded candidates.
	CandidateTrust startermemoria.TrustAnchor

	// IncumbentTrust optionally supplies a TrustAnchor when evaluating a custom non-embedded incumbent.
	IncumbentTrust startermemoria.TrustAnchor

	// EvalUTC is the fixed UTC timestamp used when calling startermemoria.BlendPosterior.
	// When zero, provenance.AsOfUTC is used.
	EvalUTC time.Time

	// CompatEnv overrides the compatibility environment (defaults to startermemoria.DefaultCompatEnv()).
	CompatEnv *startermemoria.CompatEnv

	// Bootstrap configures root-pair resampling (defaults via DefaultBootstrapConfig: 5000 resamples).
	Bootstrap BootstrapConfig

	// SeedWarmFromPriorSplits controls whether pre-test Train+Validation real integer counts
	// seed the initial warm replay history before Test roots are scored. Defaults to true when nil.
	SeedWarmFromPriorSplits *bool

	// FixtureOnly marks a run performed on synthetic/fixture inputs (never public release approval).
	FixtureOnly bool

	// AllowBaselineExport records that the caller supplied --allow-baseline-export; when true,
	// the scorecard refuses release promotion (reject:baseline_export_not_promotion).
	AllowBaselineExport bool
}

// PairedRootInterval summarizes a paired root-clustered bootstrap comparison (candidate - incumbent).
type PairedRootInterval struct {
	Metric               string  `json:"metric"`
	IncumbentEstimate    float64 `json:"incumbent_estimate"`
	CandidateEstimate    float64 `json:"candidate_estimate"`
	ObservedDelta        float64 `json:"observed_delta"`
	MeanDelta            float64 `json:"mean_delta"`
	StdError             float64 `json:"std_error"`
	CI95Low              float64 `json:"ci95_low"`
	CI95High             float64 `json:"ci95_high"`
	OneSided95High       float64 `json:"one_sided_95_high"`
	BonferroniAlpha      float64 `json:"bonferroni_alpha"`
	BonferroniQuantile   float64 `json:"bonferroni_quantile"`
	BonferroniOneSidedUB float64 `json:"bonferroni_one_sided_ub"`
	TwoSidedPValue       float64 `json:"two_sided_p_value"`
	FracCandidateLess    float64 `json:"frac_candidate_less"`
	FracCandidateMore    float64 `json:"frac_candidate_more"`
	Resamples            int     `json:"resamples"`
	RootClusters         int     `json:"root_clusters"`
	TaskCount            int     `json:"task_count"`
	Seed                 uint64  `json:"seed"`
	Finite               bool    `json:"finite"`
}

// CohortArmMetrics holds root-averaged multiclass metrics for a single prediction arm.
type CohortArmMetrics struct {
	LogLoss float64 `json:"log_loss"`
	Brier   float64 `json:"brier"`
	ECE     float64 `json:"ece"`
}

// StarterCohortScore records support, coverage, arm metrics, point deltas, and paired intervals.
type StarterCohortScore struct {
	Name                    string             `json:"name"`
	DistinctRoots           int                `json:"distinct_roots"`
	TaskCount               int                `json:"task_count"`
	EvaluatedTasks          int                `json:"evaluated_tasks"`
	CandidateAbstained      int                `json:"candidate_abstained"`
	IncumbentAbstained      int                `json:"incumbent_abstained"`
	Coverage                float64            `json:"coverage"`
	Incumbent               CohortArmMetrics   `json:"incumbent"`
	Candidate               CohortArmMetrics   `json:"candidate"`
	LocalOnly               CohortArmMetrics   `json:"local_only"`
	LogLoss                 PairedRootInterval `json:"log_loss"`
	Brier                   PairedRootInterval `json:"brier"`
	ECE                     PairedRootInterval `json:"ece"`
	CandidateVsLocalLogLoss float64            `json:"candidate_vs_local_log_loss_delta"`
	CandidateVsLocalBrier   float64            `json:"candidate_vs_local_brier_delta"`
	IncumbentVsLocalLogLoss float64            `json:"incumbent_vs_local_log_loss_delta"`
	IncumbentVsLocalBrier   float64            `json:"incumbent_vs_local_brier_delta"`
	DeltaLogLoss            float64            `json:"delta_log_loss"`
	DeltaBrier              float64            `json:"delta_brier"`
	DeltaECE                float64            `json:"delta_ece"`
}

// StarterWarmScore holds overall warm replay metrics plus strata by prior real context count.
type StarterWarmScore struct {
	Overall     StarterCohortScore `json:"overall"`
	StratumZero StarterCohortScore `json:"stratum_0"`
	StratumMid  StarterCohortScore `json:"stratum_1_23"`
	StratumHigh StarterCohortScore `json:"stratum_ge_24"`
}

// StarterRowSupport tracks held-out test root/task representation for one specialist row.
type StarterRowSupport struct {
	Context       int  `json:"context"`
	Changed       bool `json:"changed"`
	FittedInBuild bool `json:"fitted_in_build"`
	TestRoots     int  `json:"test_roots"`
	TestTasks     int  `json:"test_tasks"`
	MeetsFloor    bool `json:"meets_floor"`
}

// StarterGateComparison records one declared Bonferroni-corrected one-sided release-gate test.
type StarterGateComparison struct {
	ID            string  `json:"id"`
	Specialist    string  `json:"specialist"`
	Cohort        string  `json:"cohort"`
	Metric        string  `json:"metric"`
	Operator      string  `json:"operator"` // "<" or "<="
	Threshold     float64 `json:"threshold"`
	ObservedDelta float64 `json:"observed_delta"`
	UpperBound    float64 `json:"upper_bound"`
	Alpha         float64 `json:"alpha"`
	Quantile      float64 `json:"quantile"`
	RootClusters  int     `json:"root_clusters"`
	TaskCount     int     `json:"task_count"`
	Finite        bool    `json:"finite"`
	Passed        bool    `json:"passed"`
}

// StarterSpecialistScore holds cold/warm/strata results and gate checks for one specialist.
type StarterSpecialistScore struct {
	Specialist           startermemoria.SpecialistID `json:"specialist"`
	CarriedForward       bool                        `json:"carried_forward"`
	CarriedForwardReason string                      `json:"carried_forward_reason,omitempty"`
	Changed              bool                        `json:"changed"`
	ChangedRowCount      int                         `json:"changed_row_count"`
	ChangedRows          []int                       `json:"changed_rows,omitempty"`
	RowSupport           []StarterRowSupport         `json:"row_support"`
	Cold                 StarterCohortScore          `json:"cold"`
	Warm                 StarterWarmScore            `json:"warm"`
	SupportOK            bool                        `json:"support_ok"`
	MetricsOK            bool                        `json:"metrics_ok"`
	Reasons              []string                    `json:"reasons,omitempty"`
}

// StarterShiftedSpecialistCheck reports separate shifted synthetic takeover behavior (not holdout).
type StarterShiftedSpecialistCheck struct {
	Specialist              startermemoria.SpecialistID `json:"specialist"`
	MeanTakeoverDecay       float64                     `json:"mean_takeover_decay"`
	MeanOpposingShiftGuard  float64                     `json:"mean_opposing_shift_guard"`
	OpposingContextsChecked int                         `json:"opposing_contexts_checked"`
	AbstainedContexts       int                         `json:"abstained_contexts"`
	Passed                  bool                        `json:"passed"`
}

// StarterShiftedInvariantReport captures the separate shifted synthetic invariant check
// (non-holdout evidence, mirroring internal/turnloop/replay/ablation/starter.go).
type StarterShiftedInvariantReport struct {
	IsHoldoutEvidence       bool                             `json:"is_holdout_evidence"`
	ProbeLocalCount         float64                          `json:"probe_local_count"`
	LocalEvidenceAt23999    int                              `json:"local_evidence_at_23_999"`
	PrematureUnlockAt23999  bool                             `json:"premature_unlock_at_23_999"`
	DurationFixedShiftGuard float64                          `json:"duration_fixed_2_6_40_mean_shift_guard"`
	DurationFixedTakeover   float64                          `json:"duration_fixed_2_6_40_mean_takeover_decay"`
	Specialists             [4]StarterShiftedSpecialistCheck `json:"specialists"`
	Passed                  bool                             `json:"passed"`
}

// StarterScorecard is the sealed, privacy-preserving B3 held-out evaluation and release-gate report.
// It contains zero row-level keys, raw IDs, filesystem paths, or signing keys.
type StarterScorecard struct {
	SchemaVersion             string                        `json:"schema_version"`
	PolicyRevision            string                        `json:"policy_revision"`
	DatasetID                 string                        `json:"dataset_id"`
	SourceClass               StarterSourceClass            `json:"source_class"`
	ReleaseEligible           bool                          `json:"release_eligible"`
	FixtureOnly               bool                          `json:"fixture_only"`
	BaselineExportFlagPresent bool                          `json:"baseline_export_flag_present"`
	SeedWarmFromPriorSplits   bool                          `json:"seed_warm_from_prior_splits"`
	EvalUTC                   time.Time                     `json:"eval_utc"`
	ManifestSHA256            string                        `json:"manifest_sha256"`
	InputDigest               string                        `json:"input_digest"`
	ProvenanceSHA256          string                        `json:"provenance_sha256"`
	IncumbentBundleSHA256     string                        `json:"incumbent_bundle_sha256"`
	IncumbentPayloadSHA256    string                        `json:"incumbent_payload_sha256"`
	CandidateBundleSHA256     string                        `json:"candidate_bundle_sha256"`
	CandidatePayloadSHA256    string                        `json:"candidate_payload_sha256"`
	CandidateSource           string                        `json:"candidate_source"`
	CandidateBundleVersion    string                        `json:"candidate_bundle_version"`
	Bootstrap                 BootstrapConfig               `json:"bootstrap"`
	FamilyAlpha               float64                       `json:"family_alpha"`
	DeclaredComparisonCount   int                           `json:"declared_comparison_count"`
	PerComparisonAlpha        float64                       `json:"per_comparison_alpha"`
	BonferroniQuantile        float64                       `json:"bonferroni_quantile"`
	DeclaredComparisons       []string                      `json:"declared_comparisons,omitempty"`
	GateComparisons           []StarterGateComparison       `json:"gate_comparisons,omitempty"`
	ChangedSpecialists        []string                      `json:"changed_specialists,omitempty"`
	PassedSpecialists         []string                      `json:"passed_specialists,omitempty"`
	FailedSpecialists         []string                      `json:"failed_specialists,omitempty"`
	Specialists               [4]StarterSpecialistScore     `json:"specialists"`
	ShiftedSynthetic          StarterShiftedInvariantReport `json:"shifted_synthetic"`
	AllGatedMetricsPassed     bool                          `json:"all_gated_metrics_passed"`
	AllSupportFloorsMet       bool                          `json:"all_support_floors_met"`
	CanPromoteRelease         bool                          `json:"can_promote_release"`
	Verdict                   StarterScorecardVerdict       `json:"verdict"`
	Reasons                   []string                      `json:"reasons"`
	AdvisoryNote              string                        `json:"advisory_note"`
	ScorecardSHA256           string                        `json:"scorecard_sha256"`
}

// ComputeDigest returns the deterministic SHA-256 hex digest of s with ScorecardSHA256 cleared.
func (s StarterScorecard) ComputeDigest() (string, error) {
	cp := s
	cp.ScorecardSHA256 = ""
	raw, err := json.Marshal(cp)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// Seal validates structural invariants and stamps ScorecardSHA256.
func (s *StarterScorecard) Seal() error {
	if s == nil {
		return fmt.Errorf("%w: nil scorecard", ErrStarterScorecardDigest)
	}
	if err := s.validateUnsigned(); err != nil {
		return err
	}
	d, err := s.ComputeDigest()
	if err != nil {
		return err
	}
	s.ScorecardSHA256 = d
	return nil
}

// Validate checks schema, verdict, clean-text labels, digests, and ScorecardSHA256.
func (s StarterScorecard) Validate() error {
	if err := s.validateUnsigned(); err != nil {
		return err
	}
	if !isHexDigest64(s.ScorecardSHA256) {
		return fmt.Errorf("%w: invalid scorecard_sha256", ErrStarterScorecardDigest)
	}
	want, err := s.ComputeDigest()
	if err != nil {
		return err
	}
	if subtle.ConstantTimeCompare([]byte(s.ScorecardSHA256), []byte(want)) != 1 {
		return fmt.Errorf("%w: scorecard_sha256 %q != computed %q", ErrStarterScorecardDigest, s.ScorecardSHA256, want)
	}
	return nil
}

// CanonicalBytes returns verified canonical JSON bytes for s.
func (s StarterScorecard) CanonicalBytes() ([]byte, error) {
	if err := s.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(s)
}

func (s StarterScorecard) validateUnsigned() error {
	if s.SchemaVersion != StarterScorecardSchemaVersion {
		return fmt.Errorf("%w: unsupported schema_version %q", ErrStarterScorecardInvalid, s.SchemaVersion)
	}
	if s.PolicyRevision != PolicySourceSHA256() {
		return fmt.Errorf("%w: policy_revision mismatch", ErrStarterScorecardConflict)
	}
	if !s.SourceClass.Valid() {
		return fmt.Errorf("%w: invalid source_class %q", ErrStarterScorecardInvalid, s.SourceClass)
	}
	if s.SourceClass == StarterSourceLocalOnly && (s.ReleaseEligible || s.CanPromoteRelease) {
		return fmt.Errorf("%w: local-only scorecard cannot be release-eligible or promotable", ErrLocalOnlyReleaseRejected)
	}
	if s.BaselineExportFlagPresent && s.CanPromoteRelease {
		return ErrBaselineExportNotPromotion
	}
	if s.FixtureOnly && s.CanPromoteRelease {
		return fmt.Errorf("%w: fixture-only scorecard cannot be promotable for release", ErrStarterScorecardInvalid)
	}
	if !s.Verdict.Valid() {
		return fmt.Errorf("%w: invalid verdict %q", ErrStarterScorecardInvalid, s.Verdict)
	}
	if s.Verdict == StarterVerdictPass && (!s.ReleaseEligible || s.BaselineExportFlagPresent || (!s.FixtureOnly && !s.CanPromoteRelease)) {
		return fmt.Errorf("%w: pass verdict requires release_eligible and promotable state", ErrStarterScorecardInvalid)
	}
	if s.ShiftedSynthetic.IsHoldoutEvidence {
		return fmt.Errorf("%w: shifted_synthetic must never be marked as holdout evidence", ErrStarterScorecardInvalid)
	}
	for _, tf := range []struct{ name, val string }{
		{"dataset_id", s.DatasetID},
		{"candidate_bundle_version", s.CandidateBundleVersion},
	} {
		if err := ValidateCleanText("scorecard."+tf.name, tf.val); err != nil {
			return err
		}
	}
	for _, d := range []struct{ name, val string }{
		{"manifest_sha256", s.ManifestSHA256},
		{"input_digest", s.InputDigest},
		{"provenance_sha256", s.ProvenanceSHA256},
		{"incumbent_bundle_sha256", s.IncumbentBundleSHA256},
		{"incumbent_payload_sha256", s.IncumbentPayloadSHA256},
		{"candidate_bundle_sha256", s.CandidateBundleSHA256},
		{"candidate_payload_sha256", s.CandidatePayloadSHA256},
	} {
		if !isHexDigest64(d.val) {
			return fmt.Errorf("%w: invalid %s", ErrStarterScorecardDigest, d.name)
		}
	}
	return nil
}

// ParseStarterScorecardJSON parses canonical scorecard JSON and verifies its digest.
func ParseStarterScorecardJSON(raw []byte) (StarterScorecard, error) {
	if len(raw) == 0 || len(raw) > maxStarterScorecardBytes {
		return StarterScorecard{}, fmt.Errorf("%w: scorecard length %d out of bounds", ErrStarterScorecardDigest, len(raw))
	}
	var s StarterScorecard
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&s); err != nil {
		return StarterScorecard{}, fmt.Errorf("%w: decode scorecard: %v", ErrStarterScorecardDigest, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return StarterScorecard{}, fmt.Errorf("%w: unexpected trailing JSON data", ErrStarterScorecardDigest)
	}
	if err := s.Validate(); err != nil {
		return StarterScorecard{}, err
	}
	canon, err := json.Marshal(s)
	if err != nil {
		return StarterScorecard{}, err
	}
	if !bytes.Equal(canon, raw) {
		return StarterScorecard{}, fmt.Errorf("%w: scorecard JSON is not canonical", ErrStarterScorecardDigest)
	}
	return s, nil
}

var allStarterSpecialists = [4]startermemoria.SpecialistID{
	startermemoria.SpecialistDuration,
	startermemoria.SpecialistReworkRisk,
	startermemoria.SpecialistEligibilityWake,
	startermemoria.SpecialistTaperCache,
}

// ScoreStarterCandidate evaluates a frozen B2 candidate against the incumbent on a
// verified B1 StarterSplitResult using isolated test-only trust anchors, multiclass
// root-averaged log loss / Brier / ECE, 5,000-resample paired root-pair bootstraps,
// cold/warm (0, 1-23, >=24) cohorts, shifted synthetic invariance, and Bonferroni
// simultaneous one-sided 95% release gating.
func ScoreStarterCandidate(
	split StarterSplitResult,
	candidate *startermemoria.StarterBundle,
	provenance StarterCandidateProvenance,
	opts StarterScorecardOptions,
) (StarterScorecard, error) {
	if candidate == nil {
		return StarterScorecard{}, fmt.Errorf("%w: nil candidate bundle", ErrStarterScorecardInvalid)
	}
	if err := provenance.Validate(); err != nil {
		return StarterScorecard{}, fmt.Errorf("%w: %v", ErrStarterScorecardConflict, err)
	}
	if err := validateScorecardSplit(&split); err != nil {
		return StarterScorecard{}, err
	}

	// Check digest equality helper.
	checkEq := func(label, a, b string) error {
		if subtle.ConstantTimeCompare([]byte(a), []byte(b)) != 1 {
			return fmt.Errorf("%w: provenance %s mismatch", ErrStarterScorecardConflict, label)
		}
		return nil
	}
	if err := checkEq("manifest_sha256", provenance.ManifestSHA256, split.Manifest.ManifestSHA256); err != nil {
		return StarterScorecard{}, err
	}
	if err := checkEq("input_digest", provenance.InputDigest, split.Manifest.InputDigest); err != nil {
		return StarterScorecard{}, err
	}
	if provenance.SourceClass != split.Manifest.SourceClass || provenance.ReleaseEligible != split.Manifest.ReleaseEligible || provenance.DatasetID != split.Manifest.DatasetID || !provenance.CandidateFrozenBeforeTest {
		return StarterScorecard{}, fmt.Errorf("%w: provenance metadata or frozen flag mismatch", ErrStarterScorecardConflict)
	}

	inc, incBundleSHA, cand, candBundleSHA, err := verifyScorecardBundles(candidate, provenance, opts)
	if err != nil {
		return StarterScorecard{}, err
	}

	// Verify row-level diffs against B2 provenance before inspecting Test split.
	changedMap, fittedMap, err := inspectAndVerifyTableDiff(&inc, &cand, provenance)
	if err != nil {
		return StarterScorecard{}, err
	}

	var changedSpecs []string
	var declared []string
	for _, sp := range allStarterSpecialists {
		if len(changedMap[sp]) > 0 {
			changedSpecs = append(changedSpecs, string(sp))
			declared = append(declared,
				fmt.Sprintf("%s:cold:log_loss", sp),
				fmt.Sprintf("%s:cold:brier", sp),
				fmt.Sprintf("%s:warm_ge24:log_loss", sp),
			)
		}
	}
	numComp := len(declared)
	perAlpha := StarterScorecardFamilyAlpha
	if numComp > 0 {
		perAlpha = StarterScorecardFamilyAlpha / float64(numComp)
	}
	bonfQuantile := 1.0 - perAlpha

	bootCfg := opts.Bootstrap
	if bootCfg.Resamples == 0 {
		bootCfg.Resamples = DefaultBootstrapResamples
	}
	if bootCfg.Resamples < 0 {
		return StarterScorecard{}, fmt.Errorf("%w: bootstrap resamples must be >= 1", ErrStarterScorecardInvalid)
	}
	if bootCfg.Seed == 0 {
		bootCfg.Seed = DefaultBootstrapSeed
	}
	bootCfg.Metric = MetricMeanDiff

	evalUTC := opts.EvalUTC.UTC()
	if evalUTC.IsZero() {
		evalUTC = provenance.AsOfUTC.UTC()
	}
	evalUnix := evalUTC.Unix()

	evalEnv := startermemoria.DefaultCompatEnv()
	if opts.CompatEnv != nil {
		evalEnv = *opts.CompatEnv
	}

	seedWarm := true
	if opts.SeedWarmFromPriorSplits != nil {
		seedWarm = *opts.SeedWarmFromPriorSplits
	}

	candBlendCfg := startermemoria.DefaultBlendConfig()
	candBlendCfg.Trust = cloneTrustAnchor(opts.CandidateTrust)
	incBlendCfg := startermemoria.DefaultBlendConfig()
	incBlendCfg.Trust = cloneTrustAnchor(opts.IncumbentTrust)

	// Build private chronological history state (Train + Validation) when enabled.
	// Never mutate caller slices/cohorts or record held-out labels into artifacts.
	history := newPrivateCountHistory()
	if seedWarm {
		addRowsToHistory(history, split.Train.Rows)
		addRowsToHistory(history, split.Validation.Rows)
	}

	// Group Test rows by root in chronological (RootStartedUTC, RootKey) order.
	testRoots := groupTestRowsByRoot(split.Test.Rows)

	// Accumulators per specialist.
	coldAcc := make(map[startermemoria.SpecialistID]*cohortAccumulator, 4)
	warmAllAcc := make(map[startermemoria.SpecialistID]*cohortAccumulator, 4)
	warmZeroAcc := make(map[startermemoria.SpecialistID]*cohortAccumulator, 4)
	warmMidAcc := make(map[startermemoria.SpecialistID]*cohortAccumulator, 4)
	warmHighAcc := make(map[startermemoria.SpecialistID]*cohortAccumulator, 4)
	rowRoots := make(map[startermemoria.SpecialistID][]map[string]struct{}, 4)
	rowTasks := make(map[startermemoria.SpecialistID][]int, 4)

	for _, sp := range allStarterSpecialists {
		nCtx, _ := specialistDims(sp)
		coldAcc[sp] = newCohortAccumulator("cold")
		warmAllAcc[sp] = newCohortAccumulator("warm_overall")
		warmZeroAcc[sp] = newCohortAccumulator(WarmStratumZero)
		warmMidAcc[sp] = newCohortAccumulator(WarmStratumMid)
		warmHighAcc[sp] = newCohortAccumulator(WarmStratumHigh)
		rr := make([]map[string]struct{}, nCtx)
		for i := range rr {
			rr[i] = make(map[string]struct{})
		}
		rowRoots[sp] = rr
		rowTasks[sp] = make([]int, nCtx)
	}

	// Score every Test root using IDENTICAL pre-root history for both arms BEFORE advancing state.
	for _, rt := range testRoots {
		preRoot := clonePrivateCountHistory(history)
		for _, wr := range rt.rows {
			r := wr.Row
			sp := r.Specialist
			_, nCls := specialistDims(sp)
			rowRoots[sp][r.Context][r.RootKey] = struct{}{}
			rowTasks[sp][r.Context]++

			// 1. Cold start (zero local counts).
			candCold := startermemoria.BlendPosterior(&cand, sp, r.Context, nil, evalEnv, evalUnix, candBlendCfg)
			incCold := startermemoria.BlendPosterior(&inc, sp, r.Context, nil, evalEnv, evalUnix, incBlendCfg)
			localCold := uniformDist(nCls)
			coldAcc[sp].add(r.RootKey, r.TaskKey, r.Outcome, candCold, incCold, localCold, nCls)

			// 2. Warm replay (identical pre-root real integer counts).
			priorVec := slices.Clone(preRoot[sp][r.Context])
			priorCount := sumIntCounts(priorVec)
			candWarm := startermemoria.BlendPosterior(&cand, sp, r.Context, priorVec, evalEnv, evalUnix, candBlendCfg)
			incWarm := startermemoria.BlendPosterior(&inc, sp, r.Context, priorVec, evalEnv, evalUnix, incBlendCfg)
			localWarm := localOnlyDist(priorVec, nCls)

			warmAllAcc[sp].add(r.RootKey, r.TaskKey, r.Outcome, candWarm, incWarm, localWarm, nCls)
			switch {
			case priorCount == 0:
				warmZeroAcc[sp].add(r.RootKey, r.TaskKey, r.Outcome, candWarm, incWarm, localWarm, nCls)
			case priorCount <= 23:
				warmMidAcc[sp].add(r.RootKey, r.TaskKey, r.Outcome, candWarm, incWarm, localWarm, nCls)
			default:
				warmHighAcc[sp].add(r.RootKey, r.TaskKey, r.Outcome, candWarm, incWarm, localWarm, nCls)
			}
		}
		// Advance private replay history strictly AFTER scoring all tasks of rt.
		addRowsToHistory(history, rt.rows)
	}

	// Finalize per-specialist scores and evaluate declared gate comparisons.
	var specScores [4]StarterSpecialistScore
	var gateComps []StarterGateComparison
	var passedSpecs, failedSpecs []string
	var allReasons []string
	allSupportOK := true
	allMetricsOK := true
	hasSupportedFailure := false
	hasCandAbstain := false

	for idx, sp := range allStarterSpecialists {
		sup := manifestSpecSupport(split.Manifest, sp)
		nCtx, _ := specialistDims(sp)
		changedRows := changedMap[sp]
		changed := len(changedRows) > 0
		changedSet := make(map[int]bool, len(changedRows))
		for _, c := range changedRows {
			changedSet[c] = true
		}

		rs := make([]StarterRowSupport, nCtx)
		for c := 0; c < nCtx; c++ {
			tr := len(rowRoots[sp][c])
			meets := !changedSet[c] || tr >= StarterScorecardMinChangedRowRoots
			rs[c] = StarterRowSupport{
				Context:       c,
				Changed:       changedSet[c],
				FittedInBuild: fittedMap[sp][c],
				TestRoots:     tr,
				TestTasks:     rowTasks[sp][c],
				MeetsFloor:    meets,
			}
		}

		coldScore := coldAcc[sp].finalize(bootCfg, perAlpha, bonfQuantile)
		warmScore := StarterWarmScore{
			Overall:     warmAllAcc[sp].finalize(bootCfg, perAlpha, bonfQuantile),
			StratumZero: warmZeroAcc[sp].finalize(bootCfg, perAlpha, bonfQuantile),
			StratumMid:  warmMidAcc[sp].finalize(bootCfg, perAlpha, bonfQuantile),
			StratumHigh: warmHighAcc[sp].finalize(bootCfg, perAlpha, bonfQuantile),
		}

		supportOK := true
		metricsOK := true
		var spReasons []string

		if changed {
			if coldScore.DistinctRoots < StarterScorecardMinTestRoots {
				supportOK = false
				spReasons = append(spReasons, fmt.Sprintf("insufficient:%s:test_roots_%d_below_%d", sp, coldScore.DistinctRoots, StarterScorecardMinTestRoots))
			}
			if coldScore.TaskCount < StarterScorecardMinTestTasks {
				supportOK = false
				spReasons = append(spReasons, fmt.Sprintf("insufficient:%s:test_tasks_%d_below_%d", sp, coldScore.TaskCount, StarterScorecardMinTestTasks))
			}
			for _, r := range rs {
				if r.Changed && !r.MeetsFloor {
					supportOK = false
					spReasons = append(spReasons, fmt.Sprintf("insufficient:%s:row_%d_roots_%d_below_%d", sp, r.Context, r.TestRoots, StarterScorecardMinChangedRowRoots))
				}
			}
			if warmScore.StratumHigh.DistinctRoots < StarterScorecardMinWarmGE24Roots {
				supportOK = false
				spReasons = append(spReasons, fmt.Sprintf("insufficient:%s:warm_ge24_roots_%d_below_%d", sp, warmScore.StratumHigh.DistinctRoots, StarterScorecardMinWarmGE24Roots))
			}
			if coldScore.CandidateAbstained > 0 || warmScore.StratumHigh.CandidateAbstained > 0 {
				metricsOK = false
				hasCandAbstain = true
				spReasons = append(spReasons, fmt.Sprintf("reject:%s:candidate_abstained", sp))
			}
			if coldScore.IncumbentAbstained > 0 || warmScore.StratumHigh.IncumbentAbstained > 0 {
				supportOK = false
				spReasons = append(spReasons, fmt.Sprintf("insufficient:%s:incumbent_abstained_missing_slice", sp))
			}

			addGate := func(cohort, metric, op string, thresh float64, iv PairedRootInterval, reasonTag string) {
				passed := iv.Finite && iv.RootClusters > 0
				if passed {
					if op == "<" {
						passed = iv.BonferroniOneSidedUB < thresh
					} else {
						passed = iv.BonferroniOneSidedUB <= thresh
					}
				}
				gateComps = append(gateComps, StarterGateComparison{
					ID:            fmt.Sprintf("%s:%s:%s", sp, cohort, metric),
					Specialist:    string(sp),
					Cohort:        cohort,
					Metric:        metric,
					Operator:      op,
					Threshold:     thresh,
					ObservedDelta: iv.ObservedDelta,
					UpperBound:    iv.BonferroniOneSidedUB,
					Alpha:         perAlpha,
					Quantile:      bonfQuantile,
					RootClusters:  iv.RootClusters,
					TaskCount:     iv.TaskCount,
					Finite:        iv.Finite,
					Passed:        passed,
				})
				if !iv.Finite {
					supportOK = false
					spReasons = append(spReasons, fmt.Sprintf("insufficient:%s:%s_non_finite_interval", sp, reasonTag))
				} else if !passed {
					metricsOK = false
					spReasons = append(spReasons, fmt.Sprintf("reject:%s:%s_gate_failed", sp, reasonTag))
				}
			}

			addGate("cold", "log_loss", "<", 0.0, coldScore.LogLoss, "cold_log_loss")
			addGate("cold", "brier", "<=", StarterScorecardMaxColdBrierUB, coldScore.Brier, "cold_brier")
			addGate("warm_ge24", "log_loss", "<=", StarterScorecardMaxWarmLLUB, warmScore.StratumHigh.LogLoss, "warm_ge24_log_loss")

			if !supportOK {
				allSupportOK = false
			}
			if !metricsOK {
				allMetricsOK = false
				if supportOK {
					hasSupportedFailure = true
				}
			}
			if supportOK && metricsOK {
				passedSpecs = append(passedSpecs, string(sp))
			} else {
				failedSpecs = append(failedSpecs, string(sp))
			}
			allReasons = append(allReasons, spReasons...)
		} else if sup.CarriedForward {
			spReasons = append(spReasons, sup.CarriedForwardReason)
		}

		specScores[idx] = StarterSpecialistScore{
			Specialist:           sp,
			CarriedForward:       sup.CarriedForward,
			CarriedForwardReason: sup.CarriedForwardReason,
			Changed:              changed,
			ChangedRowCount:      len(changedRows),
			ChangedRows:          changedRows,
			RowSupport:           rs,
			Cold:                 coldScore,
			Warm:                 warmScore,
			SupportOK:            supportOK,
			MetricsOK:            metricsOK,
			Reasons:              spReasons,
		}
	}

	// Separate shifted synthetic invariant check (never holdout evidence).
	shifted := runShiftedSyntheticInvariant(&cand, evalEnv, evalUnix, candBlendCfg)
	if !shifted.Passed && numComp > 0 {
		allReasons = append(allReasons, "reject:shifted_synthetic_invariant_failed")
	}
	if bootCfg.Resamples < DefaultBootstrapResamples && numComp > 0 {
		allSupportOK = false
		hasSupportedFailure = false
		allReasons = append(allReasons, fmt.Sprintf("insufficient:bootstrap_resamples_%d_below_%d", bootCfg.Resamples, DefaultBootstrapResamples))
	}

	// Determine final bounded verdict (reject entire frozen candidate if any changed table fails).
	var verdict StarterScorecardVerdict
	canPromote := false
	switch {
	case opts.AllowBaselineExport:
		verdict = StarterVerdictReject
		allReasons = append(allReasons, "reject:baseline_export_not_promotion")
	case numComp == 0:
		verdict = StarterVerdictUnchanged
		allReasons = append(allReasons, "unchanged:no_candidate_rows_differ_from_incumbent")
	case !split.Manifest.ReleaseEligible || split.Manifest.SourceClass == StarterSourceLocalOnly:
		verdict = StarterVerdictReject
		allReasons = append(allReasons, "reject:local_only_not_release_eligible")
	case hasCandAbstain || hasSupportedFailure:
		verdict = StarterVerdictReject
	case !allSupportOK:
		verdict = StarterVerdictInsufficient
	case !allMetricsOK || !shifted.Passed:
		verdict = StarterVerdictReject
	default:
		verdict = StarterVerdictPass
		canPromote = !opts.FixtureOnly
		allReasons = append(allReasons, "pass:all_changed_specialists_cleared_bonferroni_gate")
		if opts.FixtureOnly {
			allReasons = append(allReasons, "advisory:fixture_only_not_release_approval")
		}
	}

	if len(allReasons) == 0 {
		allReasons = []string{"unchanged:no_changes"}
	}
	slices.Sort(allReasons)
	allReasons = slices.Compact(allReasons)

	note := "offline scorecard; fixture-only success never becomes a public release approval"
	if opts.FixtureOnly {
		note = "fixture-only scorecard run; fixture-only success never becomes a public release approval"
	}

	sc := StarterScorecard{
		SchemaVersion:             StarterScorecardSchemaVersion,
		PolicyRevision:            PolicySourceSHA256(),
		DatasetID:                 split.Manifest.DatasetID,
		SourceClass:               split.Manifest.SourceClass,
		ReleaseEligible:           split.Manifest.ReleaseEligible,
		FixtureOnly:               opts.FixtureOnly,
		BaselineExportFlagPresent: opts.AllowBaselineExport,
		SeedWarmFromPriorSplits:   seedWarm,
		EvalUTC:                   evalUTC,
		ManifestSHA256:            split.Manifest.ManifestSHA256,
		InputDigest:               split.Manifest.InputDigest,
		ProvenanceSHA256:          provenance.ProvenanceSHA256,
		IncumbentBundleSHA256:     incBundleSHA,
		IncumbentPayloadSHA256:    inc.BundleSHA256,
		CandidateBundleSHA256:     candBundleSHA,
		CandidatePayloadSHA256:    cand.BundleSHA256,
		CandidateSource:           cand.Source,
		CandidateBundleVersion:    cand.BundleVersion,
		Bootstrap:                 bootCfg,
		FamilyAlpha:               StarterScorecardFamilyAlpha,
		DeclaredComparisonCount:   numComp,
		PerComparisonAlpha:        perAlpha,
		BonferroniQuantile:        bonfQuantile,
		DeclaredComparisons:       declared,
		GateComparisons:           gateComps,
		ChangedSpecialists:        changedSpecs,
		PassedSpecialists:         passedSpecs,
		FailedSpecialists:         failedSpecs,
		Specialists:               specScores,
		ShiftedSynthetic:          shifted,
		AllGatedMetricsPassed:     allMetricsOK,
		AllSupportFloorsMet:       allSupportOK,
		CanPromoteRelease:         canPromote,
		Verdict:                   verdict,
		Reasons:                   allReasons,
		AdvisoryNote:              note,
	}
	if err := sc.Seal(); err != nil {
		return StarterScorecard{}, err
	}
	return sc, nil
}

func verifyScorecardBundles(
	candidate *startermemoria.StarterBundle,
	prov StarterCandidateProvenance,
	opts StarterScorecardOptions,
) (inc startermemoria.StarterBundle, incSHA string, cand startermemoria.StarterBundle, candSHA string, err error) {
	if opts.Incumbent != nil {
		inc = *opts.Incumbent
	} else {
		loaded, lErr := startermemoria.LoadEmbeddedStarterBundle()
		if lErr != nil {
			return inc, "", cand, "", fmt.Errorf("%w: load embedded incumbent: %v", ErrStarterScorecardInvalid, lErr)
		}
		inc = *loaded
	}
	if !inc.VerifyDigest() || inc.ValidateSchema() != nil {
		return inc, "", cand, "", fmt.Errorf("%w: incumbent digest or schema invalid", ErrStarterScorecardConflict)
	}
	if trusted, _, pErr := inc.VerifyProvenance(opts.IncumbentTrust); !trusted {
		return inc, "", cand, "", fmt.Errorf("%w: incumbent provenance untrusted: %v", ErrStarterScorecardConflict, pErr)
	}
	if incSHA, err = inc.CanonicalBundleSHA256(); err != nil {
		return inc, "", cand, "", fmt.Errorf("%w: incumbent canonical digest: %v", ErrStarterScorecardInvalid, err)
	}
	if subtle.ConstantTimeCompare([]byte(prov.IncumbentBundleSHA256), []byte(incSHA)) != 1 ||
		subtle.ConstantTimeCompare([]byte(prov.IncumbentPayloadSHA256), []byte(inc.BundleSHA256)) != 1 {
		return inc, "", cand, "", fmt.Errorf("%w: provenance incumbent digest mismatch", ErrStarterScorecardConflict)
	}
	cand = *candidate
	if cand.Source == startermemoria.SourceEmbeddedPinned {
		return inc, "", cand, "", fmt.Errorf("%w: candidate source cannot be embedded-pinned", ErrStarterScorecardInvalid)
	}
	if !hasTrustAnchor(opts.CandidateTrust) {
		return inc, "", cand, "", fmt.Errorf("%w: explicit test-only CandidateTrust anchor is required", ErrStarterScorecardInvalid)
	}
	if !cand.VerifyDigest() || cand.ValidateSchema() != nil {
		return inc, "", cand, "", fmt.Errorf("%w: candidate digest or schema invalid", ErrStarterScorecardConflict)
	}
	if trusted, _, pErr := cand.VerifyProvenance(opts.CandidateTrust); !trusted {
		return inc, "", cand, "", fmt.Errorf("%w: candidate provenance untrusted under test-only anchor: %v", ErrStarterScorecardConflict, pErr)
	}
	if candSHA, err = cand.CanonicalBundleSHA256(); err != nil {
		return inc, "", cand, "", fmt.Errorf("%w: candidate canonical digest: %v", ErrStarterScorecardInvalid, err)
	}
	if subtle.ConstantTimeCompare([]byte(prov.CandidateBundleSHA256), []byte(candSHA)) != 1 ||
		subtle.ConstantTimeCompare([]byte(prov.CandidatePayloadSHA256), []byte(cand.BundleSHA256)) != 1 ||
		cand.Source != prov.CandidateSource || cand.BundleVersion != prov.BundleVersion {
		return inc, "", cand, "", fmt.Errorf("%w: provenance candidate digest or metadata mismatch", ErrStarterScorecardConflict)
	}
	return inc, incSHA, cand, candSHA, nil
}

func validateScorecardSplit(split *StarterSplitResult) error {
	if err := split.Manifest.Validate(); err != nil {
		return err
	}
	checkCohort := func(c StarterSplitCohort, want StarterSplitName, wantWin StarterCohortWindow) error {
		if c.Split != "" && c.Split != want {
			return fmt.Errorf("%w: %s cohort has unexpected split %q", ErrStarterScorecardInvalid, want, c.Split)
		}
		if c.SourceClass != "" && c.SourceClass != split.Manifest.SourceClass {
			return fmt.Errorf("%w: %s cohort source_class mismatch", ErrStarterScorecardConflict, want)
		}
		if c.DistinctRoots != wantWin.DistinctRoots {
			return fmt.Errorf("%w: %s distinct_roots %d != manifest %d", ErrStarterScorecardConflict, want, c.DistinctRoots, wantWin.DistinctRoots)
		}
		if len(c.Rows) != wantWin.TaskCount {
			return fmt.Errorf("%w: %s row count %d != manifest %d", ErrStarterScorecardConflict, want, len(c.Rows), wantWin.TaskCount)
		}
		if err := checkCohortCountsFinite(c.Counts); err != nil {
			return err
		}
		if err := validateWeightedRows(c.Rows, want, split.Manifest); err != nil {
			return err
		}
		return verifyCohortRowsAgainstManifest(split.Manifest, want, &c, wantWin)
	}
	if err := checkCohort(split.Train, StarterSplitTrain, split.Manifest.CohortBoundaries.Train); err != nil {
		return err
	}
	if err := checkCohort(split.Validation, StarterSplitValidation, split.Manifest.CohortBoundaries.Validation); err != nil {
		return err
	}
	if err := checkCohort(split.Test, StarterSplitTest, split.Manifest.CohortBoundaries.Test); err != nil {
		return err
	}

	// Enforce root-disjointness across Train, Validation, and Test.
	seen := make(map[string]StarterSplitName)
	for _, pair := range []struct {
		name StarterSplitName
		rows []StarterWeightedRow
	}{
		{StarterSplitTrain, split.Train.Rows},
		{StarterSplitValidation, split.Validation.Rows},
		{StarterSplitTest, split.Test.Rows},
	} {
		for _, wr := range pair.rows {
			if prev, exists := seen[wr.Row.RootKey]; exists && prev != pair.name {
				return fmt.Errorf("%w: root leaks across %s and %s splits", ErrStarterScorecardConflict, prev, pair.name)
			}
			seen[wr.Row.RootKey] = pair.name
		}
	}
	return nil
}

func verifyCohortRowsAgainstManifest(m StarterSplitManifest, splitName StarterSplitName, c *StarterSplitCohort, wantWin StarterCohortWindow) error {
	const countTol = 1e-9
	cohortRoots := make(map[string]struct{}, len(c.Rows))
	for _, wr := range c.Rows {
		cohortRoots[wr.Row.RootKey] = struct{}{}
	}
	if len(cohortRoots) != wantWin.DistinctRoots {
		return fmt.Errorf("%w: %s row distinct_roots %d != manifest %d", ErrStarterScorecardConflict, splitName, len(cohortRoots), wantWin.DistinctRoots)
	}
	for _, sp := range allStarterSpecialists {
		sup := manifestSpecSupport(m, sp)
		var want StarterCohortStats
		switch splitName {
		case StarterSplitTrain:
			want = sup.Train
		case StarterSplitValidation:
			want = sup.Validation
		case StarterSplitTest:
			want = sup.Test
		}
		got := buildCohortStats(m.SourceClass, sp, c)
		nCtx, nCls := specialistDims(sp)
		ctxRootSets := make([]map[string]struct{}, nCtx)
		for _, wr := range c.Rows {
			if wr.Row.Specialist != sp {
				continue
			}
			if ctxRootSets[wr.Row.Context] == nil {
				ctxRootSets[wr.Row.Context] = make(map[string]struct{})
			}
			ctxRootSets[wr.Row.Context][wr.Row.RootKey] = struct{}{}
		}
		rowCtxSupport := make([]int, nCtx)
		for ctx := 0; ctx < nCtx; ctx++ {
			rowCtxSupport[ctx] = len(ctxRootSets[ctx])
		}
		if got.DistinctRoots != want.DistinctRoots || got.TaskCount != want.TaskCount {
			return fmt.Errorf("%w: %s/%s row roots/tasks (%d,%d) != manifest (%d,%d)", ErrStarterScorecardConflict, splitName, sp, got.DistinctRoots, got.TaskCount, want.DistinctRoots, want.TaskCount)
		}
		if !slices.Equal(got.ContextTasks, want.ContextTasks) || !slices.Equal(rowCtxSupport, want.ContextSupport) {
			return fmt.Errorf("%w: %s/%s row context tasks/support mismatch manifest", ErrStarterScorecardConflict, splitName, sp)
		}
		massTol := countTol * math.Max(1.0, math.Abs(want.WeightedMass))
		if math.IsNaN(want.WeightedMass) || math.Abs(got.WeightedMass-want.WeightedMass) > massTol {
			return fmt.Errorf("%w: %s/%s weighted_mass mismatch manifest", ErrStarterScorecardConflict, splitName, sp)
		}
		if len(want.WeightedCounts) != nCtx {
			return fmt.Errorf("%w: %s/%s manifest weighted_counts rows %d != %d", ErrStarterScorecardConflict, splitName, sp, len(want.WeightedCounts), nCtx)
		}
		for ctx := 0; ctx < nCtx; ctx++ {
			if len(want.WeightedCounts[ctx]) != nCls {
				return fmt.Errorf("%w: %s/%s manifest weighted_counts[%d] cols %d != %d", ErrStarterScorecardConflict, splitName, sp, ctx, len(want.WeightedCounts[ctx]), nCls)
			}
			for cls := 0; cls < nCls; cls++ {
				wVal := want.WeightedCounts[ctx][cls]
				gVal := got.WeightedCounts[ctx][cls]
				tol := countTol * math.Max(1.0, math.Abs(wVal))
				if math.IsNaN(wVal) || math.Abs(gVal-wVal) > tol {
					return fmt.Errorf("%w: %s/%s weighted_counts[%d][%d] %.12g != manifest %.12g", ErrStarterScorecardConflict, splitName, sp, ctx, cls, gVal, wVal)
				}
			}
		}
	}
	return nil
}

func inspectAndVerifyTableDiff(
	inc, cand *startermemoria.StarterBundle,
	prov StarterCandidateProvenance,
) (changed map[startermemoria.SpecialistID][]int, fitted map[startermemoria.SpecialistID][]bool, err error) {
	changed = make(map[startermemoria.SpecialistID][]int, 4)
	fitted = make(map[startermemoria.SpecialistID][]bool, 4)
	decByKey := make(map[string]StarterRowDecision, len(prov.RowDecisions))
	for _, rd := range prov.RowDecisions {
		decByKey[fmt.Sprintf("%s:%d", rd.Specialist, rd.Context)] = rd
	}
	specByID := make(map[startermemoria.SpecialistID]StarterSpecialistSummary, 4)
	for _, ss := range prov.Specialists {
		specByID[ss.Specialist] = ss
	}

	for _, sp := range allStarterSpecialists {
		nCtx, _ := specialistDims(sp)
		fitted[sp] = make([]bool, nCtx)
		ss := specByID[sp]
		for c := 0; c < nCtx; c++ {
			ir, okI := inc.Row(sp, c)
			cr, okC := cand.Row(sp, c)
			if !okI || !okC || len(ir) != len(cr) {
				return nil, nil, fmt.Errorf("%w: missing row %s[%d]", ErrStarterScorecardInvalid, sp, c)
			}
			rd, hasRD := decByKey[fmt.Sprintf("%s:%d", sp, c)]
			if !hasRD {
				return nil, nil, fmt.Errorf("%w: provenance missing row decision for %s[%d]", ErrStarterScorecardConflict, sp, c)
			}
			differs := !slices.Equal(ir, cr)
			if ss.CarriedForward && differs {
				return nil, nil, fmt.Errorf("%w: carried-forward specialist %s[%d] differs from incumbent", ErrStarterScorecardConflict, sp, c)
			}
			if rd.Decision != StarterRowFitted && differs {
				return nil, nil, fmt.Errorf("%w: non-fitted row %s[%d] (%s) differs from incumbent", ErrStarterScorecardConflict, sp, c, rd.Decision)
			}
			if rd.Decision == StarterRowFitted {
				fitted[sp][c] = true
			}
			if differs {
				changed[sp] = append(changed[sp], c)
			}
		}
	}
	return changed, fitted, nil
}

type privateCountHistory map[startermemoria.SpecialistID][][]float64

func newPrivateCountHistory() privateCountHistory {
	h := make(privateCountHistory, 4)
	for _, sp := range allStarterSpecialists {
		nCtx, nCls := specialistDims(sp)
		mat := make([][]float64, nCtx)
		for c := 0; c < nCtx; c++ {
			mat[c] = make([]float64, nCls)
		}
		h[sp] = mat
	}
	return h
}

func clonePrivateCountHistory(src privateCountHistory) privateCountHistory {
	dst := make(privateCountHistory, len(src))
	for sp, mat := range src {
		cp := make([][]float64, len(mat))
		for c, row := range mat {
			cp[c] = slices.Clone(row)
		}
		dst[sp] = cp
	}
	return dst
}

func addRowsToHistory(h privateCountHistory, rows []StarterWeightedRow) {
	for _, wr := range rows {
		r := wr.Row
		if !r.LabelKnown {
			continue
		}
		h[r.Specialist][r.Context][r.Outcome] += 1.0
	}
}

func sumIntCounts(v []float64) int {
	var total int
	for _, x := range v {
		total += int(x)
	}
	return total
}

type groupedTestRoot struct {
	rootKey    string
	startedUTC time.Time
	rows       []StarterWeightedRow
}

func groupTestRowsByRoot(rows []StarterWeightedRow) []groupedTestRoot {
	byRoot := make(map[string]*groupedTestRoot)
	for _, wr := range rows {
		g, ok := byRoot[wr.Row.RootKey]
		if !ok {
			g = &groupedTestRoot{
				rootKey:    wr.Row.RootKey,
				startedUTC: wr.Row.RootStartedUTC.UTC(),
			}
			byRoot[wr.Row.RootKey] = g
		}
		g.rows = append(g.rows, wr)
	}
	out := make([]groupedTestRoot, 0, len(byRoot))
	for _, g := range byRoot {
		slices.SortFunc(g.rows, func(a, b StarterWeightedRow) int {
			return compareObservationRows(a.Row, b.Row)
		})
		out = append(out, *g)
	}
	slices.SortFunc(out, func(a, b groupedTestRoot) int {
		if c := a.startedUTC.Compare(b.startedUTC); c != 0 {
			return c
		}
		return cmp.Compare(a.rootKey, b.rootKey)
	})
	return out
}

type rootTaskScore struct {
	taskKey   string
	candLL    float64
	incLL     float64
	locLL     float64
	candBrier float64
	incBrier  float64
	locBrier  float64
	candConf  float64
	candAcc   float64
	incConf   float64
	incAcc    float64
	locConf   float64
	locAcc    float64
}

type cohortAccumulator struct {
	name          string
	totalTasks    int
	evalTasks     int
	candAbstained int
	incAbstained  int
	byRoot        map[string][]rootTaskScore
}

func newCohortAccumulator(name string) *cohortAccumulator {
	return &cohortAccumulator{
		name:   name,
		byRoot: make(map[string][]rootTaskScore),
	}
}

func (a *cohortAccumulator) add(
	rootKey, taskKey string,
	outcome int,
	candRes, incRes startermemoria.BlendResult,
	localProbs []float64,
	nCls int,
) {
	a.totalTasks++
	if candRes.Abstained || len(candRes.Probabilities) != nCls {
		a.candAbstained++
		return
	}
	if incRes.Abstained || len(incRes.Probabilities) != nCls {
		a.incAbstained++
		return
	}
	a.evalTasks++
	cc, ca := topLabelConfAcc(candRes.Probabilities, outcome)
	ic, ia := topLabelConfAcc(incRes.Probabilities, outcome)
	lc, la := topLabelConfAcc(localProbs, outcome)
	a.byRoot[rootKey] = append(a.byRoot[rootKey], rootTaskScore{
		taskKey:   taskKey,
		candLL:    scorecardLogLoss(candRes.Probabilities, outcome),
		incLL:     scorecardLogLoss(incRes.Probabilities, outcome),
		locLL:     scorecardLogLoss(localProbs, outcome),
		candBrier: categoricalBrier(candRes.Probabilities, outcome),
		incBrier:  categoricalBrier(incRes.Probabilities, outcome),
		locBrier:  categoricalBrier(localProbs, outcome),
		candConf:  cc,
		candAcc:   ca,
		incConf:   ic,
		incAcc:    ia,
		locConf:   lc,
		locAcc:    la,
	})
}

type eceBins struct {
	weight [eceNumBins]float64
	conf   [eceNumBins]float64
	acc    [eceNumBins]float64
}

func (b *eceBins) add(w, conf, acc float64) {
	idx := int(conf * float64(eceNumBins))
	if idx < 0 {
		idx = 0
	}
	if idx >= eceNumBins {
		idx = eceNumBins - 1
	}
	b.weight[idx] += w
	b.conf[idx] += w * conf
	b.acc[idx] += w * acc
}

func computeECEFromBins(b eceBins) float64 {
	var totalW, sum float64
	for i := 0; i < eceNumBins; i++ {
		totalW += b.weight[i]
		sum += math.Abs(b.acc[i] - b.conf[i])
	}
	if totalW <= 0 {
		return 0
	}
	return sum / totalW
}

func (a *cohortAccumulator) finalize(cfg BootstrapConfig, bonfAlpha, bonfQ float64) StarterCohortScore {
	out := StarterCohortScore{
		Name:               a.name,
		TaskCount:          a.totalTasks,
		EvaluatedTasks:     a.evalTasks,
		CandidateAbstained: a.candAbstained,
		IncumbentAbstained: a.incAbstained,
	}
	if a.totalTasks > 0 {
		out.Coverage = float64(a.evalTasks) / float64(a.totalTasks)
	}
	if len(a.byRoot) == 0 {
		return out
	}

	rootKeys := make([]string, 0, len(a.byRoot))
	for rk := range a.byRoot {
		rootKeys = append(rootKeys, rk)
	}
	slices.Sort(rootKeys)
	nRoots := len(rootKeys)
	out.DistinctRoots = nRoots

	candLL := make([]float64, nRoots)
	incLL := make([]float64, nRoots)
	locLL := make([]float64, nRoots)
	diffLL := make([]float64, nRoots)

	candBrier := make([]float64, nRoots)
	incBrier := make([]float64, nRoots)
	locBrier := make([]float64, nRoots)
	diffBrier := make([]float64, nRoots)

	candBins := make([]eceBins, nRoots)
	incBins := make([]eceBins, nRoots)
	var totalCandBins, totalIncBins, totalLocBins eceBins

	for i, rk := range rootKeys {
		tasks := a.byRoot[rk]
		slices.SortFunc(tasks, func(x, y rootTaskScore) int {
			return cmp.Compare(x.taskKey, y.taskKey)
		})
		invN := 1.0 / float64(len(tasks))
		cLL := make([]float64, len(tasks))
		iLL := make([]float64, len(tasks))
		lLL := make([]float64, len(tasks))
		cBr := make([]float64, len(tasks))
		iBr := make([]float64, len(tasks))
		lBr := make([]float64, len(tasks))
		for j, ts := range tasks {
			cLL[j] = ts.candLL
			iLL[j] = ts.incLL
			lLL[j] = ts.locLL
			cBr[j] = ts.candBrier
			iBr[j] = ts.incBrier
			lBr[j] = ts.locBrier
			candBins[i].add(invN, ts.candConf, ts.candAcc)
			incBins[i].add(invN, ts.incConf, ts.incAcc)
			totalCandBins.add(invN, ts.candConf, ts.candAcc)
			totalIncBins.add(invN, ts.incConf, ts.incAcc)
			totalLocBins.add(invN, ts.locConf, ts.locAcc)
		}
		// Average within each root, then compute paired per-root difference first.
		candLL[i] = compensatedSum(cLL) * invN
		incLL[i] = compensatedSum(iLL) * invN
		locLL[i] = compensatedSum(lLL) * invN
		diffLL[i] = candLL[i] - incLL[i]

		candBrier[i] = compensatedSum(cBr) * invN
		incBrier[i] = compensatedSum(iBr) * invN
		locBrier[i] = compensatedSum(lBr) * invN
		diffBrier[i] = candBrier[i] - incBrier[i]
	}

	invR := 1.0 / float64(nRoots)
	out.Candidate = CohortArmMetrics{
		LogLoss: compensatedSum(candLL) * invR,
		Brier:   compensatedSum(candBrier) * invR,
		ECE:     computeECEFromBins(totalCandBins),
	}
	out.Incumbent = CohortArmMetrics{
		LogLoss: compensatedSum(incLL) * invR,
		Brier:   compensatedSum(incBrier) * invR,
		ECE:     computeECEFromBins(totalIncBins),
	}
	out.LocalOnly = CohortArmMetrics{
		LogLoss: compensatedSum(locLL) * invR,
		Brier:   compensatedSum(locBrier) * invR,
		ECE:     computeECEFromBins(totalLocBins),
	}
	out.DeltaLogLoss = compensatedSum(diffLL) * invR
	out.DeltaBrier = compensatedSum(diffBrier) * invR
	out.DeltaECE = out.Candidate.ECE - out.Incumbent.ECE
	out.CandidateVsLocalLogLoss = out.Candidate.LogLoss - out.LocalOnly.LogLoss
	out.CandidateVsLocalBrier = out.Candidate.Brier - out.LocalOnly.Brier
	out.IncumbentVsLocalLogLoss = out.Incumbent.LogLoss - out.LocalOnly.LogLoss
	out.IncumbentVsLocalBrier = out.Incumbent.Brier - out.LocalOnly.Brier

	out.LogLoss = bootstrapPairedRootMeanDiff("log_loss", out.Incumbent.LogLoss, out.Candidate.LogLoss, out.DeltaLogLoss, diffLL, a.evalTasks, cfg, bonfAlpha, bonfQ)
	out.Brier = bootstrapPairedRootMeanDiff("brier", out.Incumbent.Brier, out.Candidate.Brier, out.DeltaBrier, diffBrier, a.evalTasks, cfg, bonfAlpha, bonfQ)
	out.ECE = bootstrapPairedRootECE(out.Incumbent.ECE, out.Candidate.ECE, out.DeltaECE, candBins, incBins, a.evalTasks, cfg, bonfAlpha, bonfQ)
	return out
}

func splitMix64Next(st uint64) (uint64, uint64) {
	st += 11400714819323198485
	z := (st ^ (st >> 30)) * 13787848793156543929
	z = (z ^ (z >> 27)) * 10723151780598845931
	return st, z ^ (z >> 31)
}

func sortedQuantile(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	qw := trainingf5.QuantileWeights(int64(len(sorted)), q)
	lo := sorted[qw.Lo]
	hi := sorted[qw.Hi]
	return lo + qw.Frac*(hi-lo)
}

func summarizeBootstrapInterval(
	metric string,
	incEst, candEst, obsDelta float64,
	deltas []float64,
	nRoots, nTasks int,
	cfg BootstrapConfig,
	bonfAlpha, bonfQ float64,
) PairedRootInterval {
	if len(deltas) == 0 || nRoots == 0 {
		return PairedRootInterval{Metric: metric, Resamples: cfg.Resamples, RootClusters: nRoots, TaskCount: nTasks, Seed: cfg.Seed}
	}
	var sum, sumSq float64
	var lessCnt, moreCnt, leqZero, geqZero int64
	for _, d := range deltas {
		if isInvalidFloat(d) {
			return PairedRootInterval{Metric: metric, Resamples: cfg.Resamples, RootClusters: nRoots, TaskCount: nTasks, Seed: cfg.Seed}
		}
		sum += d
		sumSq += d * d
		if d < 0 {
			lessCnt++
		}
		if d > 0 {
			moreCnt++
		}
		if d <= 0 {
			leqZero++
		}
		if d >= 0 {
			geqZero++
		}
	}
	stats := trainingf5.SummarizeBootstrapStats(int64(len(deltas)), sum, sumSq, lessCnt, moreCnt, leqZero, geqZero)
	slices.Sort(deltas)
	ciLow := sortedQuantile(deltas, 0.025)
	ciHigh := sortedQuantile(deltas, 0.975)
	one95 := sortedQuantile(deltas, 0.95)
	bonfUB := sortedQuantile(deltas, bonfQ)
	stdErr := math.Sqrt(stats.Variance)
	finite := !isInvalidFloat(incEst) && !isInvalidFloat(candEst) && !isInvalidFloat(obsDelta) &&
		!isInvalidFloat(stats.MeanDelta) && !isInvalidFloat(stdErr) &&
		!isInvalidFloat(ciLow) && !isInvalidFloat(ciHigh) && !isInvalidFloat(one95) && !isInvalidFloat(bonfUB)
	if !finite {
		return PairedRootInterval{Metric: metric, Resamples: len(deltas), RootClusters: nRoots, TaskCount: nTasks, Seed: cfg.Seed}
	}
	return PairedRootInterval{
		Metric:               metric,
		IncumbentEstimate:    incEst,
		CandidateEstimate:    candEst,
		ObservedDelta:        obsDelta,
		MeanDelta:            stats.MeanDelta,
		StdError:             stdErr,
		CI95Low:              ciLow,
		CI95High:             ciHigh,
		OneSided95High:       one95,
		BonferroniAlpha:      bonfAlpha,
		BonferroniQuantile:   bonfQ,
		BonferroniOneSidedUB: bonfUB,
		TwoSidedPValue:       stats.PVal,
		FracCandidateLess:    stats.FracLess,
		FracCandidateMore:    stats.FracMore,
		Resamples:            len(deltas),
		RootClusters:         nRoots,
		TaskCount:            nTasks,
		Seed:                 cfg.Seed,
		Finite:               true,
	}
}

func bootstrapPairedRootMeanDiff(
	metric string,
	incEst, candEst, obsDelta float64,
	rootDiffs []float64,
	nTasks int,
	cfg BootstrapConfig,
	bonfAlpha, bonfQ float64,
) PairedRootInterval {
	nRoots := len(rootDiffs)
	if nRoots == 0 || cfg.Resamples <= 0 {
		return PairedRootInterval{Metric: metric, Resamples: cfg.Resamples, RootClusters: nRoots, TaskCount: nTasks, Seed: cfg.Seed}
	}
	deltas := make([]float64, cfg.Resamples)
	st := cfg.Seed
	invR := 1.0 / float64(nRoots)
	uR := uint64(nRoots)
	for b := 0; b < cfg.Resamples; b++ {
		var acc float64
		var draw uint64
		for j := 0; j < nRoots; j++ {
			st, draw = splitMix64Next(st)
			acc += rootDiffs[draw%uR]
		}
		deltas[b] = acc * invR
	}
	return summarizeBootstrapInterval(metric, incEst, candEst, obsDelta, deltas, nRoots, nTasks, cfg, bonfAlpha, bonfQ)
}

func bootstrapPairedRootECE(
	incEst, candEst, obsDelta float64,
	candBins, incBins []eceBins,
	nTasks int,
	cfg BootstrapConfig,
	bonfAlpha, bonfQ float64,
) PairedRootInterval {
	nRoots := len(candBins)
	if nRoots == 0 || cfg.Resamples <= 0 {
		return PairedRootInterval{Metric: "ece", Resamples: cfg.Resamples, RootClusters: nRoots, TaskCount: nTasks, Seed: cfg.Seed}
	}
	deltas := make([]float64, cfg.Resamples)
	st := cfg.Seed
	uR := uint64(nRoots)
	for b := 0; b < cfg.Resamples; b++ {
		var cb, ib eceBins
		var draw uint64
		for j := 0; j < nRoots; j++ {
			st, draw = splitMix64Next(st)
			idx := draw % uR
			for k := 0; k < eceNumBins; k++ {
				cb.weight[k] += candBins[idx].weight[k]
				cb.conf[k] += candBins[idx].conf[k]
				cb.acc[k] += candBins[idx].acc[k]
				ib.weight[k] += incBins[idx].weight[k]
				ib.conf[k] += incBins[idx].conf[k]
				ib.acc[k] += incBins[idx].acc[k]
			}
		}
		deltas[b] = computeECEFromBins(cb) - computeECEFromBins(ib)
	}
	return summarizeBootstrapInterval("ece", incEst, candEst, obsDelta, deltas, nRoots, nTasks, cfg, bonfAlpha, bonfQ)
}

func runShiftedSyntheticInvariant(
	cand *startermemoria.StarterBundle,
	env startermemoria.CompatEnv,
	evalUnix int64,
	cfg startermemoria.BlendConfig,
) StarterShiftedInvariantReport {
	probe := startermemoria.BlendPosterior(cand, startermemoria.SpecialistDuration, 0, []float64{23.999, 0, 0}, env, evalUnix, cfg)
	premature := !probe.UsedStarter || probe.MeetsMinEvidence(24) || probe.LocalEvidenceCount != 23

	// Parity diagnostic with internal/turnloop/replay/ablation/starter.go fixed [2, 6, 40].
	var fixedSG, fixedTK float64
	fixedVec := []float64{2.0, 6.0, 40.0}
	for c := 0; c < startermemoria.DurationContexts; c++ {
		res := startermemoria.BlendPosterior(cand, startermemoria.SpecialistDuration, c, fixedVec, env, evalUnix, cfg)
		fixedSG += res.ShiftGuardFactor
		fixedTK += res.LocalTakeoverDecay
	}
	fixedSG /= float64(startermemoria.DurationContexts)
	fixedTK /= float64(startermemoria.DurationContexts)

	rep := StarterShiftedInvariantReport{
		IsHoldoutEvidence:       false,
		ProbeLocalCount:         starterShiftProbeCount,
		LocalEvidenceAt23999:    probe.LocalEvidenceCount,
		PrematureUnlockAt23999:  premature,
		DurationFixedShiftGuard: fixedSG,
		DurationFixedTakeover:   fixedTK,
		Passed:                  !premature,
	}

	for i, sp := range allStarterSpecialists {
		nCtx, nCls := specialistDims(sp)
		var tkSum, sgSum float64
		var oppCnt, abstCnt int
		for c := 0; c < nCtx; c++ {
			row, ok := cand.Row(sp, c)
			if !ok {
				abstCnt++
				continue
			}
			// Concentrate n=48 local counts on the lowest-probability class of the prior
			// so shift-guard damping is genuinely tested regardless of prior argmax.
			minCls := 0
			for k := 1; k < nCls; k++ {
				if row[k] < row[minCls] {
					minCls = k
				}
			}
			shifted := make([]float64, nCls)
			if nCls == 3 {
				shifted[0], shifted[1], shifted[2] = 2.0, 2.0, 2.0
				shifted[minCls] = 44.0
			} else {
				shifted[0], shifted[1] = 2.0, 2.0
				shifted[minCls] = 46.0
			}
			res := startermemoria.BlendPosterior(cand, sp, c, shifted, env, evalUnix, cfg)
			if res.Abstained {
				abstCnt++
				continue
			}
			tkSum += res.LocalTakeoverDecay
			if res.TotalVariation > 0.25 {
				sgSum += res.ShiftGuardFactor
				oppCnt++
			}
		}
		validCtx := nCtx - abstCnt
		meanTK := 1.0
		if validCtx > 0 {
			meanTK = tkSum / float64(validCtx)
		}
		meanSG := 0.0
		if oppCnt > 0 {
			meanSG = sgSum / float64(oppCnt)
		}
		spOK := abstCnt == 0 && meanTK < starterShiftMaxTakeover && (oppCnt == 0 || meanSG < starterShiftMaxGuard)
		rep.Specialists[i] = StarterShiftedSpecialistCheck{
			Specialist:              sp,
			MeanTakeoverDecay:       meanTK,
			MeanOpposingShiftGuard:  meanSG,
			OpposingContextsChecked: oppCnt,
			AbstainedContexts:       abstCnt,
			Passed:                  spOK,
		}
		if !spOK {
			rep.Passed = false
		}
	}
	return rep
}

func scorecardLogLoss(probs []float64, target int) float64 {
	p := probs[target]
	if p < probClampEps {
		p = probClampEps
	}
	if p > 1.0 {
		p = 1.0
	}
	return -math.Log(p)
}

func topLabelConfAcc(probs []float64, target int) (conf, acc float64) {
	best := 0
	for k := 1; k < len(probs); k++ {
		if probs[k] > probs[best] {
			best = k
		}
	}
	conf = probs[best]
	if best == target {
		acc = 1.0
	}
	return conf, acc
}

func uniformDist(nCls int) []float64 {
	out := make([]float64, nCls)
	p := 1.0 / float64(nCls)
	for i := range out {
		out[i] = p
	}
	return out
}

func localOnlyDist(counts []float64, nCls int) []float64 {
	var total float64
	for _, c := range counts {
		total += c
	}
	if total <= 0 {
		return uniformDist(nCls)
	}
	out := make([]float64, nCls)
	for i, c := range counts {
		out[i] = c / total
	}
	return out
}

func hasTrustAnchor(t startermemoria.TrustAnchor) bool {
	return len(t.PinnedDigests) > 0 || len(t.TrustedKeys) > 0 || len(t.TrustedPublicKeys) > 0
}

func cloneTrustAnchor(src startermemoria.TrustAnchor) startermemoria.TrustAnchor {
	dst := startermemoria.TrustAnchor{
		PinnedDigests: slices.Clone(src.PinnedDigests),
	}
	if len(src.TrustedKeys) > 0 {
		dst.TrustedKeys = make(map[string]ed25519.PublicKey, len(src.TrustedKeys))
		for k, pk := range src.TrustedKeys {
			dst.TrustedKeys[k] = slices.Clone(pk)
		}
	}
	for _, pk := range src.TrustedPublicKeys {
		dst.TrustedPublicKeys = append(dst.TrustedPublicKeys, slices.Clone(pk))
	}
	return dst
}
