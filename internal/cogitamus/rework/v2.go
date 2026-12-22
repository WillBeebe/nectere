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
	switch strings.ToLower(strings.TrimSpace(tier)) {
	case "trivial":
		return 1
	case "standard":
		return 2
	case "complex":
		return 3
	case "critical":
		return 4
	default:
		return 0
	}
}

// StarterContext12 maps pre-claim task features to a deterministic 0..11 context index
// matching starter memoria's [12][2]float64 rework_risk table:
//   - 0..3:  read-only   (trivial, standard, complex, critical)
//   - 4..7:  narrow write (<=1 owned path; trivial, standard, complex, critical)
//   - 8..11: multi write  (>=2 owned paths; trivial, standard, complex, critical)
func StarterContext12(f TaskBriefFeatures) int {
	scopeBucket := 1
	if f.ReadOnly {
		scopeBucket = 0
	} else if f.OwnedPathCount >= 2 {
		scopeBucket = 2
	}

	var tierBucket int
	switch CostRank(f.CostTier) {
	case 1:
		tierBucket = 0
	case 2:
		tierBucket = 1
	case 3:
		tierBucket = 2
	case 4:
		tierBucket = 3
	default:
		if f.OwnedPathCount >= 3 || f.UpstreamDeps+f.DownstreamDeps >= 4 || f.DAGDepth >= 3 || f.PriorReworkCount > 0 || (f.HasGraphPrior && f.GraphDifficultyPrior >= 0.65) {
			tierBucket = 2
		} else {
			tierBucket = 1
		}
	}
	return scopeBucket*4 + tierBucket
}

// StarterPriorFromCounts converts a [noRework, rework] evidence pair for a valid
// contextIdx in [0, StarterContextCount) into a bounded StarterPrior.
// Fails closed (Valid=false, Context=-1) if contextIdx is out of range, inputs or
// summed totals are non-finite or negative, or total < minEvidence.
// LocalEvidenceCount remains 0 so starter prior counts never inflate local evidence.
func StarterPriorFromCounts(contextIdx int, noRework, rework, minEvidence float64) StarterPrior {
	if contextIdx < 0 || contextIdx >= StarterContextCount {
		return StarterPrior{Context: -1}
	}
	if isInvalidFloat(noRework) || isInvalidFloat(rework) || isInvalidFloat(minEvidence) {
		return StarterPrior{Context: -1}
	}
	if noRework < 0 || rework < 0 || minEvidence < 0 {
		return StarterPrior{Context: -1}
	}
	total := noRework + rework
	if isInvalidFloat(total) || total <= 0 || total < minEvidence {
		return StarterPrior{Context: -1}
	}
	rateRaw := rework / total
	denom := total + 8.0
	if isInvalidFloat(rateRaw) || isInvalidFloat(denom) || denom <= 0 {
		return StarterPrior{Context: -1}
	}
	weight := total / denom
	if isInvalidFloat(weight) || weight <= 0 {
		return StarterPrior{Context: -1}
	}
	if weight > 0.75 {
		weight = 0.75
	}
	return StarterPrior{
		BaseRate: clampProb(rateRaw),
		Weight:   weight,
		Context:  contextIdx,
		Valid:    true,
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
	if blend.Abstained || len(blend.Probabilities) != startermemoria.ReworkRiskClasses {
		return StarterPrior{Context: -1, LocalEvidenceCount: localEv}
	}
	reworkProb := blend.Probabilities[1]
	if isInvalidFloat(reworkProb) || reworkProb < 0 || reworkProb > 1 {
		return StarterPrior{Context: -1, LocalEvidenceCount: localEv}
	}
	effMass := float64(localEv) + blend.EffectivePriorWeight
	if isInvalidFloat(effMass) || effMass <= 0 {
		return StarterPrior{Context: -1, LocalEvidenceCount: localEv}
	}
	denom := effMass + 8.0
	if isInvalidFloat(denom) || denom <= 0 {
		return StarterPrior{Context: -1, LocalEvidenceCount: localEv}
	}
	weight := effMass / denom
	if isInvalidFloat(weight) || weight <= 0 {
		return StarterPrior{Context: -1, LocalEvidenceCount: localEv}
	}
	if weight > 0.75 {
		weight = 0.75
	}
	return StarterPrior{
		BaseRate:           clampProb(reworkProb),
		Weight:             weight,
		Context:            ctx,
		LocalEvidenceCount: localEv,
		Valid:              true,
	}
}

// Validate checks that ModelV2 parameters are finite and well-formed.
func (m ModelV2) Validate() error {
	if m.SchemaVersion != SchemaVersionV2 {
		return fmt.Errorf("rework v2: unsupported schema_version %d (want %d)", m.SchemaVersion, SchemaVersionV2)
	}
	for i, w := range m.Weights {
		if isInvalidFloat(w) {
			return fmt.Errorf("rework v2: weight[%d] is not finite", i)
		}
	}
	if isInvalidFloat(m.Temperature) || m.Temperature <= 0 {
		return errors.New("rework v2: temperature must be finite and > 0")
	}
	if isInvalidFloat(m.CalibrationBias) {
		return errors.New("rework v2: calibration_bias must be finite")
	}
	if isInvalidFloat(m.BaseRate) || m.BaseRate <= 0 || m.BaseRate >= 1 {
		return errors.New("rework v2: base_rate must be finite and in (0, 1)")
	}
	if isInvalidFloat(m.PriorScale) || m.PriorScale < 0 || m.PriorScale > 1 {
		return errors.New("rework v2: prior_scale must be finite and in [0, 1]")
	}
	if m.ChecklistBPS == 0 || m.ChecklistBPS > 10000 {
		return errors.New("rework v2: checklist_bps must be in [1, 10000]")
	}
	if m.EffortBPS < m.ChecklistBPS {
		return errors.New("rework v2: effort_bps must be >= checklist_bps")
	}
	return nil
}

// ExtractV2 extracts strictly pre-claim bounded features from any task brief and
// structural metadata without requiring v1's snippet prefix.
func ExtractV2(f TaskBriefFeatures) FeaturesV2 {
	purpose := capText(strings.TrimSpace(f.Purpose), MaxBriefBytes)
	criteria := capText(strings.TrimSpace(f.AcceptanceCriteria), MaxBriefBytes)
	combined := strings.ToLower(purpose)
	if criteria != "" {
		if combined != "" {
			combined += "\n"
		}
		combined += strings.ToLower(criteria)
	}
	tagText := strings.ToLower(strings.Join(f.CapabilityTags, " "))
	agentLower := strings.ToLower(strings.TrimSpace(f.RequiredAgent))

	rank := CostRank(f.CostTier)
	costNorm := 0.35
	switch rank {
	case 1:
		costNorm = 0.15
	case 2:
		costNorm = 0.40
	case 3:
		costNorm = 0.75
	case 4:
		costNorm = 1.00
	}

	readOnly := 0.0
	if f.ReadOnly {
		readOnly = 1.0
	}

	owned := maxInt(f.OwnedPathCount, 0)
	if f.ReadOnly {
		owned = 0
	}
	reads := maxInt(f.ReadPathCount, 0)
	ctxRefs := maxInt(f.ContextRefCount, 0)
	upDeps := maxInt(f.UpstreamDeps, 0)
	downDeps := maxInt(f.DownstreamDeps, 0)
	dagDepth := maxInt(f.DAGDepth, 0)
	priorRework := maxInt(f.PriorReworkCount, 0)

	ownedNorm := clamp01(float64(owned) / 6.0)
	couplingNorm := clamp01(float64(owned+reads+ctxRefs) / 12.0)
	depNorm := clamp01(float64(upDeps+downDeps) / 8.0)
	dagDepthNorm := clamp01(float64(dagDepth) / 6.0)

	briefLenNorm := clamp01(float64(len(purpose)+len(criteria)) / 1600.0)

	missingCriteria := 0.0
	if !f.ReadOnly && criteria == "" {
		missingCriteria = 1.0
	}

	criteriaDensity := extractCriteriaDensity(purpose, criteria, combined)
	complexity := extractComplexitySignal(purpose, combined, tagText)
	gateStrictness := extractVerificationStrictness(combined, tagText)

	priorReworkNorm := clamp01(float64(priorRework) / 3.0)

	graphPrior := 0.0
	if f.HasGraphPrior && !isInvalidFloat(f.GraphDifficultyPrior) {
		graphPrior = clamp01(f.GraphDifficultyPrior)
	}

	repairSignal := 0.0
	if strings.HasPrefix(f.Purpose, Prefix) || containsAnyKeyword(combined, tagText, repairKeywords) {
		repairSignal = 1.0
	}

	narrowDocsOrRecon := 0.0
	if f.ReadOnly || strings.Contains(agentLower, "scout") ||
		(owned <= 1 && rank <= 2 && containsAnyKeyword(combined, tagText, narrowDocsKeywords) && complexity < 0.35) {
		narrowDocsOrRecon = 1.0
	}

	highTierMutating := 0.0
	if !f.ReadOnly && (rank >= 3 || owned >= 3) {
		highTierMutating = 1.0
	}

	return FeaturesV2{
		1.0,
		costNorm,
		readOnly,
		ownedNorm,
		couplingNorm,
		depNorm,
		briefLenNorm,
		missingCriteria,
		criteriaDensity,
		complexity,
		gateStrictness,
		priorReworkNorm,
		graphPrior,
		repairSignal,
		narrowDocsOrRecon,
		highTierMutating,
		dagDepthNorm,
	}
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
	if !prior.Valid {
		return false
	}
	if expectedContext < 0 || expectedContext >= StarterContextCount {
		return false
	}
	if prior.Context < 0 || prior.Context >= StarterContextCount || prior.Context != expectedContext {
		return false
	}
	if prior.LocalEvidenceCount < 0 {
		return false
	}
	if isInvalidFloat(prior.BaseRate) || prior.BaseRate <= 0 || prior.BaseRate >= 1 {
		return false
	}
	if isInvalidFloat(prior.Weight) || prior.Weight < 0 {
		return false
	}
	return true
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
	if f.OwnedPathCount < 0 || f.ReadPathCount < 0 ||
		f.UpstreamDeps < 0 || f.DownstreamDeps < 0 ||
		f.DAGDepth < 0 || f.ContextRefCount < 0 || f.PriorReworkCount < 0 {
		return false
	}
	if f.HasGraphPrior && (isInvalidFloat(f.GraphDifficultyPrior) || f.GraphDifficultyPrior < 0 || f.GraphDifficultyPrior > 1) {
		return false
	}
	ctx := StarterContext12(f)
	hasSignal := strings.TrimSpace(f.Purpose) != "" ||
		strings.TrimSpace(f.AcceptanceCriteria) != "" ||
		CostRank(f.CostTier) > 0 ||
		strings.TrimSpace(f.RequiredAgent) != "" ||
		len(f.CapabilityTags) > 0 ||
		f.OwnedPathCount > 0 ||
		f.ReadPathCount > 0 ||
		f.UpstreamDeps > 0 ||
		f.DownstreamDeps > 0 ||
		f.DAGDepth > 0 ||
		f.ContextRefCount > 0 ||
		f.PriorReworkCount > 0 ||
		f.ReadOnly ||
		f.HasGraphPrior ||
		(isValidStarterPriorForContext(f.StarterPrior, ctx) && f.StarterPrior.Weight > 0)
	return hasSignal
}

var criteriaKeywords = []string{
	"must",
	"never",
	"verify",
	"parity",
	"exact",
	"invariant",
	"schema",
	"sha256",
	"json",
	"fail-closed",
	"fail closed",
	"round-trip",
	"roundtrip",
	"backwards compat",
	"backward compat",
	"regression",
}

var complexityKeywords = []string{
	"race",
	"concurren",
	"mutex",
	"lock",
	"deadlock",
	"atomic",
	"state machine",
	"migration",
	"protocol",
	"crypto",
	"signature",
	"fari",
	"compiler",
	"parser",
	"calibrat",
	"replay",
	"boundary",
	"rollback",
	"edge case",
	"nil",
	"overflow",
	"leak",
	"retry",
	"consensus",
	"accord",
	"scheduler",
	"lease",
}

var verificationKeywords = []string{
	"-race",
	"go test",
	"farigen",
	"benchmark",
	"determinis",
	"ablation",
	"witness",
	"digest",
	"audit",
	"security",
	"integration test",
	"unit test",
}

var repairKeywords = []string{
	"fix",
	"repair",
	"bug",
	"regression",
	"broken",
	"flaky",
	"patch",
	"hotfix",
	"panic",
	"crash",
}

var narrowDocsKeywords = []string{
	"readme",
	"doc",
	"docs",
	"documentation",
	"comment",
	"typo",
	"spelling",
	"rename",
	"inventory",
	"summarize",
	"summary",
	"inspect",
	"list ",
	"changelog",
}

func extractCriteriaDensity(purpose, criteria, combined string) float64 {
	hits := 0
	for _, kw := range criteriaKeywords {
		if strings.Contains(combined, kw) {
			hits++
		}
	}
	if criteria != "" {
		clauses := 1 + strings.Count(criteria, ";") + strings.Count(criteria, "\n- ") + strings.Count(criteria, "\n* ")
		if clauses > 4 {
			clauses = 4
		}
		hits += clauses - 1
	}
	if strings.Contains(purpose, "1)") || strings.Contains(purpose, "2)") {
		hits++
	}
	return clamp01(float64(hits) / 10.0)
}

func extractComplexitySignal(purpose, combined, tagText string) float64 {
	hits := 0
	for _, kw := range complexityKeywords {
		if strings.Contains(combined, kw) || strings.Contains(tagText, kw) {
			hits++
		}
	}
	if strings.Contains(purpose, "func ") || strings.Contains(purpose, "if ") || strings.Contains(purpose, "for ") {
		if strings.Contains(purpose, "if ") {
			hits++
		}
		if strings.Contains(purpose, "for ") {
			hits++
		}
		if strings.Contains(purpose, "err") || strings.Contains(purpose, "error") {
			hits++
		}
		if strings.Contains(purpose, "return") && strings.Count(purpose, "\n") >= 4 {
			hits++
		}
	}
	return clamp01(float64(hits) / 6.0)
}

func extractVerificationStrictness(combined, tagText string) float64 {
	hits := 0
	for _, kw := range verificationKeywords {
		if strings.Contains(combined, kw) || strings.Contains(tagText, kw) {
			hits++
		}
	}
	return clamp01(float64(hits) / 5.0)
}

func containsAnyKeyword(combined, tagText string, keywords []string) bool {
	for _, kw := range keywords {
		if containsTokenOrPhrase(combined, kw) || containsTokenOrPhrase(tagText, kw) {
			return true
		}
	}
	return false
}

func containsTokenOrPhrase(haystack, needle string) bool {
	if haystack == "" || needle == "" {
		return false
	}
	if strings.ContainsAny(needle, " -_") || len(needle) >= 6 {
		return strings.Contains(haystack, needle)
	}
	start := 0
	for {
		idx := strings.Index(haystack[start:], needle)
		if idx < 0 {
			return false
		}
		pos := start + idx
		end := pos + len(needle)
		leftOK := pos == 0 || !isASCIILetter(haystack[pos-1])
		rightOK := end == len(haystack) || !isASCIILetter(haystack[end])
		if leftOK && rightOK {
			return true
		}
		start = pos + 1
	}
}

func isASCIILetter(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func capText(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	limit := maxBytes - 4
	if limit < 0 {
		limit = 0
	}
	for end > limit && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}

func dotV2(w, x FeaturesV2) float64 {
	var sum float64
	for i := range w {
		sum += w[i] * x[i]
	}
	return sum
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

func clamp01(v float64) float64 {
	if isInvalidFloat(v) || v <= 0 {
		return 0
	}
	if v >= 1 {
		return 1
	}
	return v
}

func clampProb(p float64) float64 {
	const eps = 0.01
	if isInvalidFloat(p) || p < eps {
		return eps
	}
	if p > 1-eps {
		return 1 - eps
	}
	return p
}

func probToBPS(p float64) uint64 {
	if isInvalidFloat(p) || p <= 0 {
		return 0
	}
	if p >= 1 {
		return 10000
	}
	bps := math.Round(p * 10000.0)
	if bps < 0 {
		return 0
	}
	if bps > 10000 {
		return 10000
	}
	return uint64(bps)
}

func isInvalidFloat(v float64) bool {
	return math.IsNaN(v) || math.IsInf(v, 0)
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
