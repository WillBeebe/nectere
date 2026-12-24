package training

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training/internal/trainingf5"
)

//go:embed targeted_cogitos_v1.json
var embeddedTargetedArtifactJSON []byte

const (
	defaultTrainRootCount = 36
	defaultTasksPerRoot   = 7
	defaultLogisticFolds  = 6
	defaultL2Lambda       = 0.65
	defaultTieBreakerL2   = 1.15
	defaultCalibrationL2  = 0.08
	defaultMaxIRLS        = 35
	defaultMaxCalIters    = 60
	defaultSyntheticSeed  = DefaultBootstrapSeed
	maxArtifactBytes      = 1024 * 1024
	calibrationTempMin    = 0.50
	calibrationTempMax    = 4.00
	calibrationBiasMin    = -3.00
	calibrationBiasMax    = 3.00
	starterSmoothLaplace  = 1.0
	starterMinProb        = 1e-4
)

// LogisticSample represents one weighted supervised training item derived from
// a validated clean ExposureRecord.
type LogisticSample struct {
	RootID   string    `json:"root_id"`
	TaskID   string    `json:"task_id"`
	Features []float64 `json:"features"`

	Target float64 `json:"target"`
	Weight float64 `json:"weight"`
}

// LogisticFitConfig configures deterministic pure-Go L2-regularized logistic
// regression and held-out temperature + Platt calibration.
type LogisticFitConfig struct {
	FeatureMask []bool  `json:"feature_mask,omitempty"`
	L2Lambda    float64 `json:"l2_lambda"`
	CalL2       float64 `json:"cal_l2"`
	CVFolds     int     `json:"cv_folds"`
	MaxIRLS     int     `json:"max_irls"`
	MaxCalIters int     `json:"max_cal_iters"`
}

// DefaultLogisticFitConfig returns deterministic regularized fitting defaults.
func DefaultLogisticFitConfig() LogisticFitConfig {
	return LogisticFitConfig{
		L2Lambda:    defaultL2Lambda,
		CalL2:       defaultCalibrationL2,
		CVFolds:     defaultLogisticFolds,
		MaxIRLS:     defaultMaxIRLS,
		MaxCalIters: defaultMaxCalIters,
	}
}

// CalibratedLogisticResult captures fitted weights, Platt/temperature
// calibration, out-of-fold root-CV predictions, and convergence info.
type CalibratedLogisticResult struct {
	Weights         []float64           `json:"weights"`
	OOFObservations []PairedObservation `json:"oof_observations,omitempty"`

	Temperature     float64 `json:"temperature"`
	CalibrationBias float64 `json:"calibration_bias"`
	BaseRate        float64 `json:"base_rate"`
	FeatureDim      int     `json:"feature_dim"`
	UniqueRoots     int     `json:"unique_roots"`
	Iterations      int     `json:"iterations"`
	Converged       bool    `json:"converged"`
}

// StarterCountTables collects root-weighted contingency counts from exposure
// records for each of the four Starter Memoria specialists.
type StarterCountTables struct {
	Duration        [startermemoria.DurationContexts][startermemoria.DurationClasses]float64               `json:"duration"`
	ReworkRisk      [startermemoria.ReworkRiskContexts][startermemoria.ReworkRiskClasses]float64           `json:"rework_risk"`
	EligibilityWake [startermemoria.EligibilityWakeContexts][startermemoria.EligibilityWakeClasses]float64 `json:"eligibility_wake"`
	TaperCache      [startermemoria.TaperCacheContexts][startermemoria.TaperCacheClasses]float64           `json:"taper_cache"`
}

// StarterProbabilityTables holds normalized stochastic starter prior matrices.
type StarterProbabilityTables struct {
	Duration        [startermemoria.DurationContexts][startermemoria.DurationClasses]float64               `json:"duration"`
	ReworkRisk      [startermemoria.ReworkRiskContexts][startermemoria.ReworkRiskClasses]float64           `json:"rework_risk"`
	EligibilityWake [startermemoria.EligibilityWakeContexts][startermemoria.EligibilityWakeClasses]float64 `json:"eligibility_wake"`
	TaperCache      [startermemoria.TaperCacheContexts][startermemoria.TaperCacheClasses]float64           `json:"taper_cache"`
}

// DatasetStats summarizes clean dataset composition, including explicit
// operational/infra retry separation.
type DatasetStats struct {
	DatasetID          string           `json:"dataset_id"`
	PolicySHA256       string           `json:"policy_sha256"`
	WeightScheme       RootWeightScheme `json:"weight_scheme"`
	RootClusters       int              `json:"root_clusters"`
	GradedTasks        int              `json:"graded_tasks"`
	WitnessDefects     int              `json:"witness_defects"`
	OperationalRetries int              `json:"operational_retries"`
	TotalWeight        float64          `json:"total_weight"`
	WeightedDefectRate float64          `json:"weighted_defect_rate"`
}

// ExternalEvaluation summarizes clean validation, L2+Platt fitting, and
// root-clustered paired bootstrap results on any user-supplied Dataset.
type ExternalEvaluation struct {
	DatasetDigest     string                   `json:"dataset_digest"`
	Stats             DatasetStats             `json:"stats"`
	Fit               CalibratedLogisticResult `json:"fit"`
	BaselineBootstrap BootstrapSuite           `json:"baseline_bootstrap"`
}

// TargetedCogitosArtifact bundles the deterministic, reproducibly trained
// parameters and 5,000-resample root-clustered paired bootstrap evaluations for
// Pillar 3 targeted Cogitos and clean Starter Memoria priors.
type TargetedCogitosArtifact struct {
	TrainingSchema string                   `json:"training_schema"`
	PolicySHA256   string                   `json:"policy_sha256"`
	DatasetDigest  string                   `json:"dataset_digest"`
	ArtifactSHA256 string                   `json:"artifact_sha256"`
	ReworkStats    DatasetStats             `json:"rework_stats"`
	CriticStats    DatasetStats             `json:"critic_stats"`
	StarterStats   DatasetStats             `json:"starter_stats"`
	StarterTables  StarterProbabilityTables `json:"starter_tables"`
	ReworkV2       rework.ModelV2           `json:"rework_v2"`
	CriticPanel    critic.PanelModel        `json:"critic_panel"`

	ReworkBootstrap  BootstrapSuite        `json:"rework_bootstrap"`
	CriticBootstrap  BootstrapSuite        `json:"critic_bootstrap"`
	StarterBootstrap PairedBootstrapResult `json:"starter_bootstrap"`

	SchemaVersion      int    `json:"schema_version"`
	GeneratorSeed      uint64 `json:"generator_seed"`
	BootstrapResamples int    `json:"bootstrap_resamples"`
}

// ComputeDigest computes the canonical SHA-256 hex digest of a with
// ArtifactSHA256 cleared.
func (a TargetedCogitosArtifact) ComputeDigest() (string, error) {
	cp := a
	cp.ArtifactSHA256 = ""
	raw, err := json.Marshal(cp)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// CanonicalBytes returns the deterministic canonical JSON representation of a
// after stamping ArtifactSHA256.
func (a *TargetedCogitosArtifact) CanonicalBytes() ([]byte, error) {
	if a == nil {
		return nil, fmt.Errorf("%w: nil artifact", ErrArtifactDigest)
	}
	digest, err := a.ComputeDigest()
	if err != nil {
		return nil, err
	}
	a.ArtifactSHA256 = digest
	return json.Marshal(*a)
}

// Validate checks schema bounds, digest integrity, model invariants, and
// clean stochastic starter tables.
func (a TargetedCogitosArtifact) Validate() error {
	if a.SchemaVersion != ArtifactSchemaVersion {
		return fmt.Errorf("%w: unsupported artifact schema_version %d", ErrInvalidRecord, a.SchemaVersion)
	}
	if a.TrainingSchema != SchemaVersion {
		return fmt.Errorf("%w: unsupported training_schema %q", ErrInvalidRecord, a.TrainingSchema)
	}
	if a.PolicySHA256 != PolicySourceSHA256() {
		return fmt.Errorf("%w: policy_sha256 %q != compiled %q", ErrArtifactDigest, a.PolicySHA256, PolicySourceSHA256())
	}
	wantDigest, err := a.ComputeDigest()
	if err != nil {
		return err
	}
	if a.ArtifactSHA256 != wantDigest {
		return fmt.Errorf("%w: artifact_sha256 %q != computed %q", ErrArtifactDigest, a.ArtifactSHA256, wantDigest)
	}
	if err := a.ReworkV2.Validate(); err != nil {
		return fmt.Errorf("rework_v2: %w", err)
	}
	if err := a.CriticPanel.Validate(); err != nil {
		return fmt.Errorf("critic_panel: %w", err)
	}
	b := startermemoria.StarterBundle{
		StarterPayload: startermemoria.StarterPayload{
			SchemaVersion:   startermemoria.SchemaVersion,
			Duration:        a.StarterTables.Duration,
			ReworkRisk:      a.StarterTables.ReworkRisk,
			EligibilityWake: a.StarterTables.EligibilityWake,
			TaperCache:      a.StarterTables.TaperCache,
		},
	}
	if err := b.ValidateSchema(); err != nil {
		return fmt.Errorf("starter_tables: %w", err)
	}
	return nil
}

// LoadEmbeddedArtifact parses and validates the embedded targeted_cogitos_v1.json bytes.
func LoadEmbeddedArtifact() (*TargetedCogitosArtifact, error) {
	return ParseArtifactJSON(embeddedTargetedArtifactJSON)
}

// ParseArtifactJSON parses canonical JSON bytes and verifies all invariants.
func ParseArtifactJSON(raw []byte) (*TargetedCogitosArtifact, error) {
	if len(raw) == 0 || len(raw) > maxArtifactBytes {
		return nil, fmt.Errorf("%w: artifact byte length %d out of bounds", ErrArtifactDigest, len(raw))
	}
	var a TargetedCogitosArtifact
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&a); err != nil {
		return nil, fmt.Errorf("%w: decode failed: %v", ErrArtifactDigest, err)
	}
	if err := a.Validate(); err != nil {
		return nil, err
	}
	canon, err := json.Marshal(a)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(canon, raw) {
		return nil, fmt.Errorf("%w: artifact JSON is not canonical", ErrArtifactDigest)
	}
	return &a, nil
}

// VerifyEmbeddedArtifact re-runs deterministic clean synthetic training and
// compares bit-for-bit against embeddedTargetedArtifactJSON.
func VerifyEmbeddedArtifact(bootstrapResamples int, seed uint64) (*TargetedCogitosArtifact, error) {
	if bootstrapResamples <= 0 {
		bootstrapResamples = DefaultBootstrapResamples
	}
	if seed == 0 {
		seed = defaultSyntheticSeed
	}
	art, err := TrainCleanTargetedCogitos(bootstrapResamples, seed)
	if err != nil {
		return nil, err
	}
	canon, err := art.CanonicalBytes()
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(canon, embeddedTargetedArtifactJSON) {
		embSum := sha256.Sum256(embeddedTargetedArtifactJSON)
		newSum := sha256.Sum256(canon)
		return nil, fmt.Errorf("%w: embedded targeted_cogitos_v1.json (%x) differs from deterministic refit (%x)",
			ErrArtifactDigest, embSum[:], newSum[:])
	}
	return art, nil
}

// EmbeddedArtifactJSON returns a copy of the embedded targeted_cogitos_v1.json bytes.
func EmbeddedArtifactJSON() []byte {
	out := make([]byte, len(embeddedTargetedArtifactJSON))
	copy(out, embeddedTargetedArtifactJSON)
	return out
}

// ExtractLogisticSamples projects a validated TrainingSet into canonical,
// finite supervised LogisticSamples sorted lexicographically by (RootID, TaskID).
func ExtractLogisticSamples(ts TrainingSet, expectedDim int) ([]LogisticSample, error) {
	if len(ts.Records) == 0 {
		return nil, fmt.Errorf("%w: training set has zero records", ErrInvalidRecord)
	}
	dim := expectedDim
	out := make([]LogisticSample, 0, len(ts.Records))
	for i, wr := range ts.Records {
		feat := wr.Record.Proposal.Features
		if dim == 0 {
			dim = len(feat)
		}
		if len(feat) != dim || dim <= 0 || dim > MaxFeatureDim {
			return nil, fmt.Errorf("%w: record[%d] feature dim %d != %d", ErrInvalidRecord, i, len(feat), dim)
		}
		out = append(out, LogisticSample{
			RootID:   wr.Record.RootID,
			TaskID:   wr.Record.TaskID,
			Features: slices.Clone(feat),
			Target:   wr.DefectTarget,
			Weight:   wr.TaskWeight,
		})
	}
	slices.SortFunc(out, func(a, b LogisticSample) int {
		if c := strings.Compare(a.RootID, b.RootID); c != 0 {
			return c
		}
		return strings.Compare(a.TaskID, b.TaskID)
	})
	return out, nil
}

// FitCalibratedLogistic fits deterministic L2-regularized logistic weights via
// weighted IRLS, splits roots cleanly across CV folds to obtain leak-free
// out-of-fold logits, fits temperature + Platt bias on out-of-fold logits, and
// returns paired out-of-fold predictions against the constant weighted base rate.
func FitCalibratedLogistic(samples []LogisticSample, cfg LogisticFitConfig) (CalibratedLogisticResult, error) {
	n := len(samples)
	if n == 0 {
		return CalibratedLogisticResult{}, fmt.Errorf("%w: zero samples", ErrInvalidRecord)
	}
	dim := len(samples[0].Features)
	if dim == 0 || dim > MaxFeatureDim {
		return CalibratedLogisticResult{}, fmt.Errorf("%w: invalid feature dimension %d", ErrInvalidRecord, dim)
	}
	rootIDs := make([]string, n)
	taskIDs := make([]string, n)
	xsFlat := make([]float64, n*dim)
	targets := make([]float64, n)
	weights := make([]float64, n)
	for i, s := range samples {
		if len(s.Features) != dim {
			return CalibratedLogisticResult{}, fmt.Errorf("%w: sample[%d] feature dim mismatch (%d vs %d)", ErrInvalidRecord, i, len(s.Features), dim)
		}
		rootIDs[i] = s.RootID
		taskIDs[i] = s.TaskID
		copy(xsFlat[i*dim:(i+1)*dim], s.Features)
		targets[i] = s.Target
		weights[i] = s.Weight
	}
	res, err := trainingf5.TryFitCalibratedLogistic(
		rootIDs, taskIDs, xsFlat, int64(dim), targets, weights, cfg.FeatureMask,
		cfg.L2Lambda, cfg.CalL2, int64(cfg.CVFolds), int64(cfg.MaxIRLS), int64(cfg.MaxCalIters),
	)
	if err != nil {
		return CalibratedLogisticResult{}, fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if res.ErrCode != 0 {
		return CalibratedLogisticResult{}, wrapF5Err(res.ErrCode, res.ErrMsg)
	}
	return CalibratedLogisticResult{
		Weights:         res.Weights,
		OOFObservations: pairedObsFromF5(res.Oof),
		Temperature:     res.Temperature,
		CalibrationBias: res.CalibrationBias,
		BaseRate:        res.BaseRate,
		FeatureDim:      int(res.FeatureDim),
		UniqueRoots:     int(res.UniqueRoots),
		Iterations:      int(res.Iterations),
		Converged:       res.Converged,
	}, nil
}

// FitStarterTables turns root-weighted empirical contingency counts into valid
// stochastic probability tables matching StarterBundle schema invariants.
func FitStarterTables(counts StarterCountTables) StarterProbabilityTables {
	var rw [startermemoria.ReworkRiskContexts][startermemoria.ReworkRiskClasses]float64
	normalizeBinaryRows(rw[:], counts.ReworkRisk[:])
	var wake [startermemoria.EligibilityWakeContexts][startermemoria.EligibilityWakeClasses]float64
	normalizeBinaryRows(wake[:], counts.EligibilityWake[:])
	var taper [startermemoria.TaperCacheContexts][startermemoria.TaperCacheClasses]float64
	normalizeBinaryRows(taper[:], counts.TaperCache[:])
	return StarterProbabilityTables{
		Duration:        startermemoria.FitAdditiveSoftmaxDuration(counts.Duration),
		ReworkRisk:      rw,
		EligibilityWake: wake,
		TaperCache:      taper,
	}
}

func normalizeBinaryRows(dst, src [][2]float64) {
	for i := range src {
		dst[i] = smoothBinaryRow(src[i])
	}
}

func smoothBinaryRow(c [2]float64) [2]float64 {
	pair := trainingf5.SmoothBinaryRow(c[0], c[1])
	return [2]float64{pair.A, pair.B}
}

// EvaluateExternalDataset validates an arbitrary external Dataset via PrepareTrainingSet
// (rejecting hindsight labels, duplicate grades, infra mislabels, and leaks),
// fits L2+Platt logistic parameters, and runs root-clustered paired bootstrap evaluation.
func EvaluateExternalDataset(ds Dataset, resamples int, seed uint64) (ExternalEvaluation, error) {
	if resamples <= 0 {
		resamples = DefaultBootstrapResamples
	}
	if seed == 0 {
		seed = defaultSyntheticSeed
	}
	ts, err := PrepareTrainingSet(ds)
	if err != nil {
		return ExternalEvaluation{}, err
	}
	samples, err := ExtractLogisticSamples(ts, 0)
	if err != nil {
		return ExternalEvaluation{}, err
	}
	fit, err := FitCalibratedLogistic(samples, DefaultLogisticFitConfig())
	if err != nil {
		return ExternalEvaluation{}, err
	}
	boot, err := EvaluateBootstrapSuite(fit.OOFObservations, resamples, seed)
	if err != nil {
		return ExternalEvaluation{}, err
	}
	dsDigest, err := computeDatasetsDigest(ds)
	if err != nil {
		return ExternalEvaluation{}, err
	}
	return ExternalEvaluation{
		DatasetDigest:     dsDigest,
		Stats:             statsFromTrainingSet(ts),
		Fit:               fit,
		BaselineBootstrap: boot,
	}, nil
}

// TrainCleanTargetedCogitos deterministically builds clean synthetic/public
// exposure-graded cohorts for Rework Predictor v2, Evidence Critic panel, and
// Starter Memoria tables, validates them through PrepareTrainingSet, fits all
// models in pure Go, and evaluates 5,000-resample root-clustered paired
// bootstraps. Zero external deps, zero private transcripts.
func TrainCleanTargetedCogitos(bootstrapResamples int, seed uint64) (*TargetedCogitosArtifact, error) {
	if bootstrapResamples <= 0 {
		bootstrapResamples = DefaultBootstrapResamples
	}
	if seed == 0 {
		seed = defaultSyntheticSeed
	}

	reworkDS := BuildCleanSyntheticReworkDataset(seed)
	criticDS := BuildCleanSyntheticCriticDataset(seed ^ 0x9e3779b97f4a7c15)
	starterDS, starterCounts := BuildCleanSyntheticStarterDataset(seed ^ 0xbf58476d1ce4e5b9)

	reworkTS, err := PrepareTrainingSet(reworkDS)
	if err != nil {
		return nil, fmt.Errorf("prepare rework dataset: %w", err)
	}
	criticTS, err := PrepareTrainingSet(criticDS)
	if err != nil {
		return nil, fmt.Errorf("prepare critic dataset: %w", err)
	}
	starterTS, err := PrepareTrainingSet(starterDS)
	if err != nil {
		return nil, fmt.Errorf("prepare starter dataset: %w", err)
	}

	// 1. Fit Rework Predictor v2 + root-clustered 5,000-resample paired bootstrap.
	reworkSamples, err := ExtractLogisticSamples(reworkTS, rework.FeatureCountV2)
	if err != nil {
		return nil, err
	}
	rwFit, err := FitCalibratedLogistic(reworkSamples, LogisticFitConfig{
		L2Lambda: 0.55,
		CalL2:    0.05,
		CVFolds:  defaultLogisticFolds,
	})
	if err != nil {
		return nil, err
	}
	var rwWeights rework.FeaturesV2
	copy(rwWeights[:], rwFit.Weights)
	reworkModel := rework.ModelV2{
		Weights:         rwWeights,
		Temperature:     rwFit.Temperature,
		CalibrationBias: rwFit.CalibrationBias,
		BaseRate:        rwFit.BaseRate,
		PriorScale:      1.0,
		ChecklistBPS:    rework.DefaultChecklistThresholdBPS,
		EffortBPS:       rework.DefaultEffortThresholdBPS,
		Samples:         len(reworkSamples),
		Revisions:       reworkTS.TotalWitnessDefects,
		SchemaVersion:   rework.SchemaVersionV2,
	}
	if err := reworkModel.Validate(); err != nil {
		return nil, err
	}
	reworkBoot, err := EvaluateBootstrapSuite(rwFit.OOFObservations, bootstrapResamples, seed)
	if err != nil {
		return nil, err
	}

	// 2. Fit Evidence Critic Primary + diverse TieBreaker heads + paired bootstrap.
	criticSamples, err := ExtractLogisticSamples(criticTS, critic.FeatureCount)
	if err != nil {
		return nil, err
	}
	crPrimaryFit, err := FitCalibratedLogistic(criticSamples, LogisticFitConfig{
		L2Lambda: 0.50,
		CalL2:    0.05,
		CVFolds:  defaultLogisticFolds,
	})
	if err != nil {
		return nil, err
	}
	// TieBreaker uses a disjoint mask hiding structural mutating/prior cues
	// so it emphasizes pure receipt/evidence integrity verification signals.
	tieMask := make([]bool, critic.FeatureCount)
	for i := range tieMask {
		tieMask[i] = i != 12 && i != 13 && i != 15
	}
	crTieFit, err := FitCalibratedLogistic(criticSamples, LogisticFitConfig{
		FeatureMask: tieMask,
		L2Lambda:    defaultTieBreakerL2,
		CalL2:       0.08,
		CVFolds:     defaultLogisticFolds,
	})
	if err != nil {
		return nil, err
	}
	var crW0, crW1 critic.Features
	copy(crW0[:], crPrimaryFit.Weights)
	copy(crW1[:], crTieFit.Weights)
	criticPanel := critic.PanelModel{
		Primary: critic.HeadModel{
			Name:              "targeted_critic_primary_v1",
			Weights:           crW0,
			Temperature:       crPrimaryFit.Temperature,
			CalibrationBias:   crPrimaryFit.CalibrationBias,
			CheckThresholdBPS: critic.DefaultCheckThresholdBPS,
			Samples:           len(criticSamples),
			Defects:           criticTS.TotalWitnessDefects,
		},
		TieBreaker: critic.HeadModel{
			Name:              "targeted_critic_tiebreaker_v1",
			Weights:           crW1,
			Temperature:       crTieFit.Temperature,
			CalibrationBias:   crTieFit.CalibrationBias,
			CheckThresholdBPS: 5000,
			Samples:           len(criticSamples),
			Defects:           criticTS.TotalWitnessDefects,
		},
		DisagreeDeltaBPS: critic.DefaultDisagreeDeltaBPS,
		SchemaVersion:    critic.SchemaVersion,
	}
	if err := criticPanel.Validate(); err != nil {
		return nil, err
	}
	criticBoot, err := EvaluateBootstrapSuite(crPrimaryFit.OOFObservations, bootstrapResamples, seed)
	if err != nil {
		return nil, err
	}

	// 3. Fit clean Starter Memoria probability tables + duration OOF root-bootstrap.
	starterTables := FitStarterTables(starterCounts)
	starterBoot, err := evaluateStarterDurationBootstrap(starterTS, starterCounts.Duration, bootstrapResamples, seed)
	if err != nil {
		return nil, err
	}

	dsDigest, err := computeDatasetsDigest(reworkDS, criticDS, starterDS)
	if err != nil {
		return nil, err
	}

	art := &TargetedCogitosArtifact{
		TrainingSchema:     SchemaVersion,
		PolicySHA256:       PolicySourceSHA256(),
		DatasetDigest:      dsDigest,
		ReworkStats:        statsFromTrainingSet(reworkTS),
		CriticStats:        statsFromTrainingSet(criticTS),
		StarterStats:       statsFromTrainingSet(starterTS),
		StarterTables:      starterTables,
		ReworkV2:           reworkModel,
		CriticPanel:        criticPanel,
		ReworkBootstrap:    reworkBoot,
		CriticBootstrap:    criticBoot,
		StarterBootstrap:   starterBoot,
		SchemaVersion:      ArtifactSchemaVersion,
		GeneratorSeed:      seed,
		BootstrapResamples: bootstrapResamples,
	}
	if _, err := art.CanonicalBytes(); err != nil {
		return nil, err
	}
	if err := art.Validate(); err != nil {
		return nil, err
	}
	return art, nil
}

func evaluateStarterDurationBootstrap(ts TrainingSet, counts [9][3]float64, resamples int, seed uint64) (PairedBootstrapResult, error) {
	obs := make([]PairedObservation, 0, len(ts.Records))
	uniformLoss := math.Log(3.0)
	for _, wr := range ts.Records {
		ctxIdx := wr.Record.Proposal.ContextIndex
		actualBucket := wr.Record.Outcome.ActualDurationBucket
		if ctxIdx < 0 || ctxIdx >= startermemoria.DurationContexts || actualBucket < 0 || actualBucket >= startermemoria.DurationClasses {
			continue
		}
		looCounts := counts
		looCounts[ctxIdx][actualBucket] = math.Max(0, looCounts[ctxIdx][actualBucket]-wr.TaskWeight)
		mat := startermemoria.FitAdditiveSoftmaxDuration(looCounts)
		pActual := clampProbEps(mat[ctxIdx][actualBucket])
		candLoss := -math.Log(pActual)

		obs = append(obs, PairedObservation{
			RootID:    wr.Record.RootID,
			TaskID:    wr.Record.TaskID,
			Target:    1.0,
			Weight:    wr.TaskWeight,
			Control:   uniformLoss,
			Candidate: candLoss,
		})
	}
	return EvaluatePairedBootstrap(obs, BootstrapConfig{
		Metric:    MetricMeanDiff,
		Resamples: resamples,
		Seed:      seed,
	})
}

func statsFromTrainingSet(ts TrainingSet) DatasetStats {
	return DatasetStats{
		DatasetID:          ts.DatasetID,
		PolicySHA256:       ts.PolicySHA256,
		WeightScheme:       ts.WeightScheme,
		RootClusters:       len(ts.RootSummaries),
		GradedTasks:        len(ts.Records),
		WitnessDefects:     ts.TotalWitnessDefects,
		OperationalRetries: ts.TotalOperationalRetries,
		TotalWeight:        ts.TotalWeight,
		WeightedDefectRate: trainingf5.WeightedDefectRate(ts.TotalDefectWeight, ts.TotalWeight),
	}
}

func computeDatasetsDigest(datasets ...Dataset) (string, error) {
	raw, err := json.Marshal(datasets)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func clampFloat(v, lo, hi float64) float64 {
	return trainingf5.ClampFloat(v, lo, hi)
}
