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
	cfg = normalizeLogisticConfig(cfg)
	if len(samples) == 0 {
		return CalibratedLogisticResult{}, fmt.Errorf("%w: zero samples", ErrInvalidRecord)
	}
	ordered := slices.Clone(samples)
	for i := range ordered {
		ordered[i].Features = slices.Clone(ordered[i].Features)
	}
	slices.SortFunc(ordered, func(a, b LogisticSample) int {
		if c := strings.Compare(a.RootID, b.RootID); c != 0 {
			return c
		}
		return strings.Compare(a.TaskID, b.TaskID)
	})

	dim := len(ordered[0].Features)
	if dim == 0 || dim > MaxFeatureDim {
		return CalibratedLogisticResult{}, fmt.Errorf("%w: invalid feature dimension %d", ErrInvalidRecord, dim)
	}
	if len(cfg.FeatureMask) > 0 && len(cfg.FeatureMask) != dim {
		return CalibratedLogisticResult{}, fmt.Errorf("%w: feature_mask length %d != dim %d", ErrInvalidRecord, len(cfg.FeatureMask), dim)
	}

	seen := make(map[TaskKey]struct{}, len(ordered))
	rootSet := make(map[string]struct{})
	var totalW, posW float64
	for i, s := range ordered {
		if strings.TrimSpace(s.RootID) == "" || strings.TrimSpace(s.TaskID) == "" {
			return CalibratedLogisticResult{}, fmt.Errorf("%w: sample[%d] missing root_id or task_id", ErrInvalidRecord, i)
		}
		if len(s.Features) != dim {
			return CalibratedLogisticResult{}, fmt.Errorf("%w: sample[%d] feature dim mismatch (%d vs %d)", ErrInvalidRecord, i, len(s.Features), dim)
		}
		k := TaskKey{RootID: s.RootID, TaskID: s.TaskID}
		if _, dup := seen[k]; dup {
			return CalibratedLogisticResult{}, fmt.Errorf("%w: duplicate task (%s/%s)", ErrDuplicateTaskGrade, s.RootID, s.TaskID)
		}
		seen[k] = struct{}{}
		rootSet[s.RootID] = struct{}{}

		if isInvalidFloat(s.Weight) || s.Weight <= 0 {
			return CalibratedLogisticResult{}, fmt.Errorf("%w: sample[%d] invalid weight %v", ErrInvalidRootWeight, i, s.Weight)
		}
		if isInvalidFloat(s.Target) || s.Target < 0 || s.Target > 1 {
			return CalibratedLogisticResult{}, fmt.Errorf("%w: sample[%d] invalid target %v", ErrInvalidRecord, i, s.Target)
		}
		for j, v := range s.Features {
			if isInvalidFloat(v) {
				return CalibratedLogisticResult{}, fmt.Errorf("%w: sample[%d] non-finite feature[%d]", ErrInvalidRecord, i, j)
			}
			if len(cfg.FeatureMask) > 0 && !cfg.FeatureMask[j] {
				ordered[i].Features[j] = 0
			}
		}
		totalW += s.Weight
		posW += s.Weight * s.Target
	}

	baseRate := clampProbEps(posW / totalW)
	roots := make([]string, 0, len(rootSet))
	for r := range rootSet {
		roots = append(roots, r)
	}
	slices.Sort(roots)

	fullWeights, iters, conv, err := fitWeightedIRLS(ordered, dim, cfg)
	if err != nil {
		return CalibratedLogisticResult{}, err
	}

	rootFold := make(map[string]int, len(roots))
	folds := min(cfg.CVFolds, len(roots))
	if folds < 2 {
		folds = 1
	}
	for idx, r := range roots {
		rootFold[r] = idx % folds
	}

	rawOOF := make([]float64, len(ordered))
	foldBase := make([]float64, len(ordered))
	if folds == 1 {
		for i, s := range ordered {
			rawOOF[i] = dotSlice(fullWeights, s.Features)
			foldBase[i] = baseRate
		}
	} else {
		for f := 0; f < folds; f++ {
			var trainFold []LogisticSample
			var valIdx []int
			var trW, trPos float64
			for i, s := range ordered {
				if rootFold[s.RootID] == f {
					valIdx = append(valIdx, i)
				} else {
					trainFold = append(trainFold, s)
					trW += s.Weight
					trPos += s.Weight * s.Target
				}
			}
			foldW, _, _, fErr := fitWeightedIRLS(trainFold, dim, cfg)
			if fErr != nil {
				return CalibratedLogisticResult{}, fErr
			}
			foldBR := clampProbEps(trPos / trW)
			for _, idx := range valIdx {
				rawOOF[idx] = dotSlice(foldW, ordered[idx].Features)
				foldBase[idx] = foldBR
			}
		}
	}

	temp, calBias := fitPlattCalibration(ordered, rawOOF, cfg)

	obs := make([]PairedObservation, len(ordered))
	for i, s := range ordered {
		zCal := (rawOOF[i] / temp) + calBias
		obs[i] = PairedObservation{
			RootID:    s.RootID,
			TaskID:    s.TaskID,
			Target:    s.Target,
			Weight:    s.Weight,
			Control:   foldBase[i],
			Candidate: sigmoid(zCal),
		}
	}

	return CalibratedLogisticResult{
		Weights:         fullWeights,
		OOFObservations: obs,
		Temperature:     temp,
		CalibrationBias: calBias,
		BaseRate:        baseRate,
		FeatureDim:      dim,
		UniqueRoots:     len(roots),
		Iterations:      iters,
		Converged:       conv,
	}, nil
}

func normalizeLogisticConfig(cfg LogisticFitConfig) LogisticFitConfig {
	def := DefaultLogisticFitConfig()
	if cfg.L2Lambda <= 0 {
		cfg.L2Lambda = def.L2Lambda
	}
	if cfg.CalL2 <= 0 {
		cfg.CalL2 = def.CalL2
	}
	if cfg.CVFolds <= 0 {
		cfg.CVFolds = def.CVFolds
	}
	if cfg.MaxIRLS <= 0 {
		cfg.MaxIRLS = def.MaxIRLS
	}
	if cfg.MaxCalIters <= 0 {
		cfg.MaxCalIters = def.MaxCalIters
	}
	return cfg
}

func fitWeightedIRLS(samples []LogisticSample, dim int, cfg LogisticFitConfig) ([]float64, int, bool, error) {
	w := make([]float64, dim)
	hess := make([][]float64, dim)
	for i := range hess {
		hess[i] = make([]float64, dim)
	}
	grad := make([]float64, dim)

	converged := false
	iters := 0
	for iter := 0; iter < cfg.MaxIRLS; iter++ {
		iters = iter + 1
		for i := 0; i < dim; i++ {
			grad[i] = 0
			for j := 0; j < dim; j++ {
				hess[i][j] = 0
			}
		}

		for _, s := range samples {
			z := dotSlice(w, s.Features)
			p := sigmoid(z)
			diff := s.Weight * (p - s.Target)
			hv := s.Weight * math.Max(1e-6, p*(1.0-p))
			for i := 0; i < dim; i++ {
				xi := s.Features[i]
				if xi == 0 {
					continue
				}
				grad[i] += diff * xi
				for j := i; j < dim; j++ {
					xj := s.Features[j]
					if xj == 0 {
						continue
					}
					hess[i][j] += hv * xi * xj
				}
			}
		}

		for i := 0; i < dim; i++ {
			for j := 0; j < i; j++ {
				hess[i][j] = hess[j][i]
			}
			pen := cfg.L2Lambda
			if i == 0 {
				pen = min(cfg.L2Lambda, 0.05)
			}
			if len(cfg.FeatureMask) > 0 && !cfg.FeatureMask[i] {
				hess[i][i] = 1.0
				grad[i] = w[i]
				continue
			}
			grad[i] += pen * w[i]
			hess[i][i] += pen + 1e-6
		}

		step, err := solveLinearSystem(hess, grad)
		if err != nil {
			return nil, iters, false, fmt.Errorf("%w: IRLS solver failed: %v", ErrInvalidRecord, err)
		}
		maxStep := 0.0
		for i := 0; i < dim; i++ {
			if len(cfg.FeatureMask) > 0 && !cfg.FeatureMask[i] {
				w[i] = 0
				continue
			}
			w[i] -= step[i]
			if math.Abs(step[i]) > maxStep {
				maxStep = math.Abs(step[i])
			}
		}
		if maxStep < 1e-8 {
			converged = true
			break
		}
	}
	return w, iters, converged, nil
}

func fitPlattCalibration(samples []LogisticSample, rawLogits []float64, cfg LogisticFitConfig) (temp, bias float64) {
	a := 1.0
	b := 0.0
	for iter := 0; iter < cfg.MaxCalIters; iter++ {
		var gA, gB, hAA, hAB, hBB float64
		for i, s := range samples {
			z := a*rawLogits[i] + b
			p := sigmoid(z)
			errDiff := s.Weight * (p - s.Target)
			hv := s.Weight * math.Max(1e-6, p*(1.0-p))
			gA += errDiff * rawLogits[i]
			gB += errDiff
			hAA += hv * rawLogits[i] * rawLogits[i]
			hAB += hv * rawLogits[i]
			hBB += hv
		}
		gA += cfg.CalL2 * (a - 1.0)
		gB += cfg.CalL2 * b
		hAA += cfg.CalL2 + 1e-4
		hBB += cfg.CalL2 + 1e-4

		det := hAA*hBB - hAB*hAB
		if math.Abs(det) < 1e-12 {
			break
		}
		dA := (hBB*gA - hAB*gB) / det
		dB := (hAA*gB - hAB*gA) / det
		a -= 0.75 * dA
		b -= 0.75 * dB
		if a < 1.0/calibrationTempMax {
			a = 1.0 / calibrationTempMax
		}
		if a > 1.0/calibrationTempMin {
			a = 1.0 / calibrationTempMin
		}
		if b < calibrationBiasMin {
			b = calibrationBiasMin
		}
		if b > calibrationBiasMax {
			b = calibrationBiasMax
		}
		if math.Abs(dA) < 1e-8 && math.Abs(dB) < 1e-8 {
			break
		}
	}
	return clampFloat(1.0/a, calibrationTempMin, calibrationTempMax), clampFloat(b, calibrationBiasMin, calibrationBiasMax)
}

func solveLinearSystem(a [][]float64, b []float64) ([]float64, error) {
	n := len(b)
	aug := make([][]float64, n)
	for i := 0; i < n; i++ {
		aug[i] = make([]float64, n+1)
		copy(aug[i][:n], a[i])
		aug[i][n] = b[i]
	}

	for col := 0; col < n; col++ {
		pivot := col
		maxAbs := math.Abs(aug[col][col])
		for row := col + 1; row < n; row++ {
			if v := math.Abs(aug[row][col]); v > maxAbs {
				maxAbs = v
				pivot = row
			}
		}
		if maxAbs < 1e-14 {
			return nil, fmt.Errorf("singular matrix at column %d", col)
		}
		if pivot != col {
			aug[col], aug[pivot] = aug[pivot], aug[col]
		}
		diag := aug[col][col]
		for row := col + 1; row < n; row++ {
			factor := aug[row][col] / diag
			if factor == 0 {
				continue
			}
			for k := col; k <= n; k++ {
				aug[row][k] -= factor * aug[col][k]
			}
		}
	}

	x := make([]float64, n)
	for i := n - 1; i >= 0; i-- {
		sum := aug[i][n]
		for j := i + 1; j < n; j++ {
			sum -= aug[i][j] * x[j]
		}
		x[i] = sum / aug[i][i]
	}
	return x, nil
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
	c0 := math.Max(0, c[0]) + starterSmoothLaplace
	c1 := math.Max(0, c[1]) + starterSmoothLaplace
	p0 := c0 / (c0 + c1)
	if p0 < starterMinProb {
		p0 = starterMinProb
	}
	if p0 > 1.0-starterMinProb {
		p0 = 1.0 - starterMinProb
	}
	return [2]float64{p0, 1.0 - p0}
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
	rate := 0.0
	if ts.TotalWeight > 0 {
		rate = ts.TotalDefectWeight / ts.TotalWeight
	}
	return DatasetStats{
		DatasetID:          ts.DatasetID,
		PolicySHA256:       ts.PolicySHA256,
		WeightScheme:       ts.WeightScheme,
		RootClusters:       len(ts.RootSummaries),
		GradedTasks:        len(ts.Records),
		WitnessDefects:     ts.TotalWitnessDefects,
		OperationalRetries: ts.TotalOperationalRetries,
		TotalWeight:        ts.TotalWeight,
		WeightedDefectRate: rate,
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

func dotSlice(w, x []float64) float64 {
	var sum float64
	for i := 0; i < len(w) && i < len(x); i++ {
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

func clampFloat(v, lo, hi float64) float64 {
	if isInvalidFloat(v) {
		return lo
	}
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
