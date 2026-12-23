package rework

import (
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework/internal/reworkf5"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

const (
	// ActionNormal leaves task execution unchanged (no extra checklist or effort boost).
	ActionNormal = "normal"
	// ActionChecklist attaches a lightweight pre-submission verification checklist.
	ActionChecklist = "checklist"
	// ActionChecklistAndEffort attaches a checklist and recommends raising reasoning effort.
	ActionChecklistAndEffort = "checklist_and_effort"

	// DefaultChecklistThresholdBPS is the default calibrated rework risk threshold
	// in basis points [0, 10000] for ActionChecklist.
	DefaultChecklistThresholdBPS uint64 = 4200
	// DefaultEffortThresholdBPS is the default calibrated rework risk threshold
	// in basis points [0, 10000] for ActionChecklistAndEffort.
	DefaultEffortThresholdBPS uint64 = 6800

	// MaxBriefBytes caps pre-claim text scanning to keep extraction bounded and fast.
	MaxBriefBytes = 65536
	// StarterContextCount matches starter memoria's [12][2]float64 rework_risk table.
	StarterContextCount = startermemoria.ReworkRiskContexts
	// FeatureCountV2 is the fixed pre-claim feature vector dimension for Rework Predictor v2.
	FeatureCountV2 = 17
	// SchemaVersionV2 identifies the ModelV2 JSON schema.
	SchemaVersionV2 = 2

	// EmbeddedWeightsV2SHA256 pins the exact SHA-256 digest of the embedded frozen weights_v2.json.
	EmbeddedWeightsV2SHA256 = "1ed38c3b79a1024845080af43fb15958ca5931b1db702c00c44dc0c0d7a2f5d8"
)

//go:embed weights_v2.json
var weightsV2 []byte

var versionV2 = fmt.Sprintf("%x", sha256.Sum256(weightsV2))

var frozenV2 = func() ModelV2 {
	if versionV2 != EmbeddedWeightsV2SHA256 {
		panic(fmt.Sprintf("rework v2: embedded weights_v2.json SHA-256 mismatch: got %s, want %s", versionV2, EmbeddedWeightsV2SHA256))
	}
	var m ModelV2
	if err := json.Unmarshal(weightsV2, &m); err != nil {
		panic(err)
	}
	if err := m.Validate(); err != nil {
		panic(err)
	}
	return m
}()

var featureNamesV2 = [FeatureCountV2]string{
	"bias",
	"cost_tier_norm",
	"read_only",
	"owned_scope_norm",
	"cross_file_coupling",
	"dep_fan_norm",
	"brief_length_norm",
	"missing_criteria",
	"criteria_density",
	"code_logic_complexity",
	"verification_gate_strictness",
	"prior_rework_norm",
	"graph_difficulty_prior",
	"is_repair_or_bugfix",
	"is_narrow_docs_or_recon",
	"interaction_mutating_high_tier",
	"dag_depth_norm",
}

// FeaturesV2 holds the bounded strictly pre-claim feature vector for Rework Predictor v2.
type FeaturesV2 [FeatureCountV2]float64

// FeatureNamesV2 returns the ordered feature names corresponding to FeaturesV2 indices.
func FeatureNamesV2() [FeatureCountV2]string {
	return featureNamesV2
}

// StarterPrior represents an optional pre-claim base-rate prior from starter memoria.
// When Valid is false (or context/values fail validation), the predictor fails closed
// on the prior and leaves the baseline calibrated model prediction unchanged.
// LocalEvidenceCount tracks ONLY real local observations and is never inflated by
// starter prior weight.
type StarterPrior struct {
	BaseRate           float64 `json:"base_rate"`
	Weight             float64 `json:"weight"`
	Context            int     `json:"context"`
	LocalEvidenceCount int     `json:"local_evidence_count"`
	Valid              bool    `json:"valid"`
}

// TaskBriefFeatures captures strictly pre-claim task metadata and brief text for
// Rework Predictor v2. Post-claim execution telemetry must never populate this struct.
type TaskBriefFeatures struct {
	// Pointer-containing fields first for compact GC pointer bitmaps.
	Purpose            string
	AcceptanceCriteria string
	CostTier           string
	RequiredAgent      string
	CapabilityTags     []string

	// Scalar fields (all strictly pre-claim).
	StarterPrior         StarterPrior
	GraphDifficultyPrior float64
	ChecklistBPS         uint64
	EffortBPS            uint64
	OwnedPathCount       int
	ReadPathCount        int
	UpstreamDeps         int
	DownstreamDeps       int
	DAGDepth             int
	ContextRefCount      int
	PriorReworkCount     int
	ReadOnly             bool
	CanRaiseEffort       bool
	HasGraphPrior        bool
	Abstain              bool
}

// ModelV2 stores calibrated logistic parameters and Fari routing thresholds for
// generalized pre-claim rework prediction.
type ModelV2 struct {
	Weights         FeaturesV2 `json:"weights"`
	Temperature     float64    `json:"temperature"`
	CalibrationBias float64    `json:"calibration_bias"`
	BaseRate        float64    `json:"base_rate"`
	PriorScale      float64    `json:"prior_scale"`
	ChecklistBPS    uint64     `json:"checklist_bps"`
	EffortBPS       uint64     `json:"effort_bps"`
	Samples         int        `json:"samples"`
	Revisions       int        `json:"revisions"`
	SchemaVersion   int        `json:"schema_version"`
}

// ResultV2 reports calibrated rework risk and the compiled Fari 2 policy ruling.
type ResultV2 struct {
	// Pointer-containing fields first for compact GC pointer bitmaps.
	Action       string
	Basis        string
	ModelVersion string
	PolicySHA256 string

	// Scalar fields.
	RawProbability        float64
	CalibratedProbability float64
	PriorDeltaLogit       float64
	RiskBPS               uint64
	ChecklistBPS          uint64
	EffortBPS             uint64
	StarterContext        int
	LocalEvidenceCount    int
	ChecklistRecommended  bool
	EffortRecommended     bool
	PriorApplied          bool
	PriorAbstained        bool
	Abstained             bool
}

// VersionV2 returns the SHA-256 hex digest of the embedded weights_v2.json artifact.
func VersionV2() string { return versionV2 }

// PolicySHA256V2 returns the compiled Fari 2 source digest for v2_policy.fari.
func PolicySHA256V2() string { return (DecideV2RouteResult{}).SourceSHA256() }

// DefaultModelV2 returns a copy of the frozen calibrated v2 model.
func DefaultModelV2() ModelV2 { return frozenV2 }

// CanonicalModelV2JSON encodes m in canonical deterministic indented JSON.
func CanonicalModelV2JSON(m ModelV2) ([]byte, error) {
	if err := m.Validate(); err != nil {
		return nil, err
	}
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}

// ModelV2Digest returns the SHA-256 hex digest of CanonicalModelV2JSON(m).
func ModelV2Digest(m ModelV2) (string, error) {
	b, err := CanonicalModelV2JSON(m)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(b)), nil
}

// CostRank maps a pre-claim cost tier string onto a canonical rank in [0, 4].
func CostRank(tier string) uint64 {
	return reworkf5.CostRank(capValidUTF8(strings.ToLower(strings.TrimSpace(tier)), 64))
}

// StarterContext12 maps pre-claim task features to a deterministic 0..11 context index
// matching starter memoria's [12][2]float64 rework_risk table.
func StarterContext12(f TaskBriefFeatures) int {
	return int(reworkf5.StarterContext12(
		f.ReadOnly, int64(f.OwnedPathCount), CostRank(f.CostTier),
		int64(f.UpstreamDeps), int64(f.DownstreamDeps), int64(f.DAGDepth),
		int64(f.PriorReworkCount), f.HasGraphPrior, f.GraphDifficultyPrior,
	))
}

// StarterPriorFromCounts converts a [noRework, rework] evidence pair for a valid
// contextIdx in [0, StarterContextCount) into a bounded StarterPrior.
func StarterPriorFromCounts(contextIdx int, noRework, rework, minEvidence float64) StarterPrior {
	out := reworkf5.StarterPriorFromCounts(int64(contextIdx), noRework, rework, minEvidence)
	return StarterPrior{
		BaseRate: out.BaseRate,
		Weight:   out.Weight,
		Context:  int(out.ContextIdx),
		Valid:    out.Valid,
	}
}

// StarterPriorFromTable resolves the task's StarterContext12 row from a [12][2]float64
// starter memoria rework_risk table ([no_rework, rework]) with fail-closed abstention.
func StarterPriorFromTable(f TaskBriefFeatures, table [StarterContextCount][2]float64, minEvidence float64) StarterPrior {
	ctx := StarterContext12(f)
	row := table[ctx]
	return StarterPriorFromCounts(ctx, row[0], row[1], minEvidence)
}

// StarterPriorFromBundle resolves an optional startermemoria.StarterBundle prior for
// f's StarterContext12 using startermemoria.BlendPosterior.
//
// Invariants:
//   - Nil-safe: nil bundle fails closed with Valid=false (and preserves real LocalEvidenceCount).
//   - Fail-closed: any Fari starter_advisory_gate abstention (digest/schema/env/staleness/
//     untrusted_source/tied_posterior) returns Valid=false so baseline risk is unchanged.
//   - Never inflates LocalEvidenceCount with starter PriorWeight or EffectivePriorWeight.
func StarterPriorFromBundle(
	f TaskBriefFeatures,
	bundle *startermemoria.StarterBundle,
	localCounts []float64,
	env startermemoria.CompatEnv,
	nowUnix int64,
	cfg startermemoria.BlendConfig,
) StarterPrior {
	ctx := StarterContext12(f)
	if bundle == nil && len(localCounts) == 0 {
		return StarterPrior{Context: -1}
	}
	blend := startermemoria.BlendPosterior(
		bundle,
		startermemoria.SpecialistReworkRisk,
		ctx,
		localCounts,
		env,
		nowUnix,
		cfg,
	)
	localEv := blend.LocalEvidenceCount
	var reworkProb float64
	if len(blend.Probabilities) == startermemoria.ReworkRiskClasses {
		reworkProb = blend.Probabilities[1]
	}
	out := reworkf5.StarterPriorFromBlend(int64(ctx), blend.Abstained, int64(len(blend.Probabilities)), reworkProb, int64(localEv), blend.EffectivePriorWeight)
	return StarterPrior{
		BaseRate:           out.BaseRate,
		Weight:             out.Weight,
		Context:            int(out.ContextIdx),
		LocalEvidenceCount: localEv,
		Valid:              out.Valid,
	}
}

// Validate checks that ModelV2 parameters are finite and well-formed.
func (m ModelV2) Validate() error {
	chk := reworkf5.ValidateModelV2(
		int64(m.SchemaVersion), m.Weights[:], m.Temperature, m.CalibrationBias,
		m.BaseRate, m.PriorScale, m.ChecklistBPS, m.EffortBPS,
	)
	switch chk.Code {
	case 0:
		return nil
	case 1:
		return fmt.Errorf("rework v2: unsupported schema_version %d (want %d)", m.SchemaVersion, SchemaVersionV2)
	case 2:
		return fmt.Errorf("rework v2: weight[%d] is not finite", chk.BadWeightIdx)
	case 3:
		return errors.New("rework v2: temperature must be finite and > 0")
	case 4:
		return errors.New("rework v2: calibration_bias must be finite")
	case 5:
		return errors.New("rework v2: base_rate must be finite and in (0, 1)")
	case 6:
		return errors.New("rework v2: prior_scale must be finite and in [0, 1]")
	case 7:
		return errors.New("rework v2: checklist_bps must be in [1, 10000]")
	default:
		return errors.New("rework v2: effort_bps must be >= checklist_bps")
	}
}

// ExtractV2 extracts strictly pre-claim bounded features from any task brief and
// structural metadata without requiring v1's snippet prefix.
func ExtractV2(f TaskBriefFeatures) FeaturesV2 {
	purpose := capValidUTF8(strings.TrimSpace(f.Purpose), MaxBriefBytes)
	criteria := capValidUTF8(strings.TrimSpace(f.AcceptanceCriteria), MaxBriefBytes)
	combined := strings.ToLower(purpose)
	if criteria != "" {
		if combined != "" {
			combined += "\n"
		}
		combined += strings.ToLower(criteria)
	}
	combined = capValidUTF8(combined, 131072)
	tagJoined := strings.ToLower(strings.Join(f.CapabilityTags, " "))
	clauses := 0
	if criteria != "" {
		clauses = 1 + strings.Count(criteria, ";") + strings.Count(criteria, "\n- ") + strings.Count(criteria, "\n* ")
	}
	vec := reworkf5.ExtractV2Features(
		purpose, combined, capValidUTF8(tagJoined, 4096), capValidUTF8(tagJoined, 131072),
		capValidUTF8(strings.ToLower(strings.TrimSpace(f.RequiredAgent)), 128),
		capValidUTF8(strings.ToLower(strings.TrimSpace(f.CostTier)), 64),
		strings.HasPrefix(f.Purpose, Prefix), criteria != "",
		int64(len(purpose)+len(criteria)), int64(clauses), int64(strings.Count(purpose, "\n")),
		int64(f.OwnedPathCount), int64(f.ReadPathCount), int64(f.ContextRefCount),
		int64(f.UpstreamDeps), int64(f.DownstreamDeps), int64(f.DAGDepth), int64(f.PriorReworkCount),
		f.ReadOnly, f.HasGraphPrior, f.GraphDifficultyPrior,
	)
	var out FeaturesV2
	copy(out[:], vec)
	return out
}

// RawProbability returns the uncalibrated logistic probability for x.
func (m ModelV2) RawProbability(x FeaturesV2) float64 {
	return sigmoid(dotV2(m.Weights, x))
}

// CalibratedProbability applies temperature + Platt scaling and optional fail-closed
// log-odds shrinkage from a StarterPrior whose Context is valid in [0, StarterContextCount).
// Prefer CalibratedProbabilityForContext when the task's StarterContext12 is known.
func (m ModelV2) CalibratedProbability(x FeaturesV2, prior StarterPrior) (prob float64, deltaLogit float64, priorApplied bool, priorAbstained bool) {
	if !prior.Valid {
		return m.CalibratedProbabilityForContext(x, -1, prior)
	}
	if prior.Context < 0 || prior.Context >= StarterContextCount {
		return m.CalibratedProbabilityForContext(x, -1, prior)
	}
	return m.CalibratedProbabilityForContext(x, prior.Context, prior)
}

// CalibratedProbabilityForContext applies temperature + Platt scaling and optional
// fail-closed log-odds shrinkage from prior ONLY when prior.Context is valid and
// strictly matches expectedContext. Invalid, mismatched, or non-finite priors fail
// closed with PriorApplied=false, PriorAbstained=true, and unchanged baseline risk.
func (m ModelV2) CalibratedProbabilityForContext(
	x FeaturesV2,
	expectedContext int,
	prior StarterPrior,
) (prob float64, deltaLogit float64, priorApplied bool, priorAbstained bool) {
	if err := m.Validate(); err != nil {
		return 0, 0, false, prior.Valid
	}
	zRaw := dotV2(m.Weights, x)
	zCal := (zRaw / m.Temperature) + m.CalibrationBias
	baseProb := sigmoid(zCal)

	if !prior.Valid {
		return baseProb, 0, false, false
	}
	if !isValidStarterPriorForContext(prior, expectedContext) {
		return baseProb, 0, false, true
	}
	if prior.Weight == 0 || m.PriorScale == 0 {
		return baseProb, 0, false, false
	}

	w := prior.Weight
	if w > 1 {
		w = 1
	}
	w *= m.PriorScale
	delta := w * (logit(clampProb(prior.BaseRate)) - logit(clampProb(m.BaseRate)))
	if isInvalidFloat(delta) {
		return baseProb, 0, false, true
	}
	zFinal := zCal + delta
	if isInvalidFloat(zFinal) {
		return baseProb, 0, false, true
	}
	return sigmoid(zFinal), delta, true, false
}

func isValidStarterPriorForContext(prior StarterPrior, expectedContext int) bool {
	return reworkf5.IsValidStarterPriorForContext(
		prior.Valid, int64(expectedContext), int64(prior.Context),
		int64(prior.LocalEvidenceCount), prior.BaseRate, prior.Weight,
	)
}

// Predict evaluates pre-claim features with m and routes the calibrated risk through
// the compiled Fari 2 policy (DecideV2Route).
func (m ModelV2) Predict(f TaskBriefFeatures) ResultV2 {
	return PredictV2WithModel(m, "", f)
}

// PredictV2 evaluates pre-claim features using the frozen calibrated v2 model and
// compiled Fari 2 policy.
func PredictV2(f TaskBriefFeatures) ResultV2 {
	return PredictV2WithModel(frozenV2, versionV2, f)
}

// PredictV2WithModel evaluates pre-claim features with an explicit ModelV2 (for offline
// replay, calibration sweeps, or freshly trained weights) and Fari 2 routing policy.
func PredictV2WithModel(m ModelV2, modelVersion string, f TaskBriefFeatures) ResultV2 {
	ctx := StarterContext12(f)
	policySHA := PolicySHA256V2()
	localEv := maxInt(f.StarterPrior.LocalEvidenceCount, 0)

	checklistBPS := m.ChecklistBPS
	if f.ChecklistBPS > 0 {
		checklistBPS = f.ChecklistBPS
	}
	effortBPS := m.EffortBPS
	if f.EffortBPS > 0 {
		effortBPS = f.EffortBPS
	}

	failClosed := f.Abstain || m.Validate() != nil || !hasValidPreClaimInput(f)
	if failClosed {
		routeIn := DecideV2RouteInput{
			RiskBps:        0,
			ChecklistBps:   checklistBPS,
			EffortBps:      effortBPS,
			CostRank:       CostRank(f.CostTier),
			ReadOnly:       f.ReadOnly,
			CanRaiseEffort: f.CanRaiseEffort,
			FailClosed:     true,
		}
		decision, _ := DecideV2Route(routeIn)
		action := decision.Action
		basis := decision.Basis
		if action == "" {
			action = ActionNormal
		}
		if basis == "" {
			basis = "abstain_fail_closed"
		}
		return ResultV2{
			Action:             action,
			Basis:              basis,
			ModelVersion:       modelVersion,
			PolicySHA256:       policySHA,
			ChecklistBPS:       checklistBPS,
			EffortBPS:          effortBPS,
			StarterContext:     ctx,
			LocalEvidenceCount: localEv,
			PriorAbstained:     f.StarterPrior.Valid && !isValidStarterPriorForContext(f.StarterPrior, ctx),
			Abstained:          true,
		}
	}

	x := ExtractV2(f)
	rawProb := m.RawProbability(x)
	calProb, deltaLogit, priorApplied, priorAbstained := m.CalibratedProbabilityForContext(x, ctx, f.StarterPrior)
	riskBPS := probToBPS(calProb)

	routeIn := DecideV2RouteInput{
		RiskBps:        riskBPS,
		ChecklistBps:   checklistBPS,
		EffortBps:      effortBPS,
		CostRank:       CostRank(f.CostTier),
		ReadOnly:       f.ReadOnly,
		CanRaiseEffort: f.CanRaiseEffort,
		FailClosed:     false,
	}
	decision, err := DecideV2Route(routeIn)
	if err != nil || decision.Action == "" {
		return ResultV2{
			Action:                ActionNormal,
			Basis:                 "policy_error_fail_closed",
			ModelVersion:          modelVersion,
			PolicySHA256:          policySHA,
			RawProbability:        rawProb,
			CalibratedProbability: calProb,
			PriorDeltaLogit:       deltaLogit,
			RiskBPS:               riskBPS,
			ChecklistBPS:          checklistBPS,
			EffortBPS:             effortBPS,
			StarterContext:        ctx,
			LocalEvidenceCount:    localEv,
			PriorApplied:          priorApplied,
			PriorAbstained:        priorAbstained,
			Abstained:             true,
		}
	}

	checklistRec := decision.Action == ActionChecklist || decision.Action == ActionChecklistAndEffort
	effortRec := decision.Action == ActionChecklistAndEffort
	abstained := decision.Basis == "abstain_fail_closed" ||
		decision.Basis == "invalid_thresholds" ||
		decision.Basis == "invalid_risk_bps"
	return ResultV2{
		Action:                decision.Action,
		Basis:                 decision.Basis,
		ModelVersion:          modelVersion,
		PolicySHA256:          decision.SourceSHA256(),
		RawProbability:        rawProb,
		CalibratedProbability: calProb,
		PriorDeltaLogit:       deltaLogit,
		RiskBPS:               riskBPS,
		ChecklistBPS:          checklistBPS,
		EffortBPS:             effortBPS,
		StarterContext:        ctx,
		LocalEvidenceCount:    localEv,
		ChecklistRecommended:  checklistRec,
		EffortRecommended:     effortRec,
		PriorApplied:          priorApplied,
		PriorAbstained:        priorAbstained,
		Abstained:             abstained,
	}
}

func hasValidPreClaimInput(f TaskBriefFeatures) bool {
	ctx := StarterContext12(f)
	return reworkf5.HasValidPreClaimInput(
		int64(f.OwnedPathCount), int64(f.ReadPathCount), int64(f.UpstreamDeps), int64(f.DownstreamDeps),
		int64(f.DAGDepth), int64(f.ContextRefCount), int64(f.PriorReworkCount),
		f.HasGraphPrior, f.GraphDifficultyPrior,
		strings.TrimSpace(f.Purpose) != "", strings.TrimSpace(f.AcceptanceCriteria) != "",
		CostRank(f.CostTier), strings.TrimSpace(f.RequiredAgent) != "",
		len(f.CapabilityTags) > 0, f.ReadOnly,
		isValidStarterPriorForContext(f.StarterPrior, ctx) && f.StarterPrior.Weight > 0,
	)
}

func capText(s string, maxBytes int) string {
	return capValidUTF8(s, maxBytes)
}

func capValidUTF8(s string, maxBytes int) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "\uFFFD")
	}
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	limit := max(0, maxBytes-4)
	for end > limit && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}

func dotV2(w, x FeaturesV2) float64 {
	return reworkf5.DotF64Seq(w[:], x[:])
}

func sigmoid(z float64) float64 {
	if z >= 0 {
		e := math.Exp(-z)
		return 1.0 / (1.0 + e)
	}
	e := math.Exp(z)
	return e / (1.0 + e)
}

func logit(p float64) float64 {
	return math.Log(p / (1.0 - p))
}

func clamp01(v float64) float64     { return reworkf5.Clamp01(v) }
func clampProb(p float64) float64   { return reworkf5.ClampProb(p) }
func probToBPS(p float64) uint64    { return reworkf5.ProbToBps(p) }
func isInvalidFloat(v float64) bool { return reworkf5.IsInvalidFloat(v) }
func maxInt(a, b int) int           { return max(a, b) }
