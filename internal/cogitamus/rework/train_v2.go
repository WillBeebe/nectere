package rework

import (
	"errors"
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework/internal/trainf5"
)

const (
	// CalibrationModePlatt fits both temperature scaling (1/a) and intercept bias (b).
	CalibrationModePlatt = "platt"
	// CalibrationModeTemperature fits temperature scaling (1/a) with zero bias.
	CalibrationModeTemperature = "temperature"

	defaultL2Lambda   = 0.05
	defaultMaxIter    = 200
	defaultTolerance  = 1e-10
	defaultCVFolds    = 6
	defaultECEBins    = 10
	minCalTemperature = 0.25
	maxCalTemperature = 4.0
)

// TrainingExample binds a strictly pre-claim task brief and structural feature set to
// its binary rework outcome and RootID cluster for leak-free root-disjoint CV.
type TrainingExample struct {
	RootID   string
	TaskID   string
	Features TaskBriefFeatures

	Weight float64
	Rework bool
}

// TrainConfig configures deterministic Fari-verified L2-regularized logistic fitting,
// root-clustered cross-validation, and Platt/temperature calibration.
type TrainConfig struct {
	CalibrationMode string
	FixedFolds      [][]int

	L2Lambda     float64
	Tolerance    float64
	PriorScale   float64
	ChecklistBPS uint64
	EffortBPS    uint64
	MaxIter      int
	CVFolds      int
	ECEBins      int
}

// CalibrationMetrics reports probabilistic accuracy and calibration metrics.
type CalibrationMetrics struct {
	BrierScore      float64 `json:"brier_score"`
	ECE             float64 `json:"ece"`
	LogLoss         float64 `json:"log_loss"`
	BaseRateBrier   float64 `json:"base_rate_brier"`
	BaseRateLogLoss float64 `json:"base_rate_log_loss"`
	PositiveRate    float64 `json:"positive_rate"`
	MeanPredicted   float64 `json:"mean_predicted"`
	Samples         int     `json:"samples"`
	Positives       int     `json:"positives"`
	ECEBins         int     `json:"ece_bins"`
}

// FoldResult summarizes one strictly root-disjoint cross-validation fold.
type FoldResult struct {
	ValidationRoots []string

	Metrics         CalibrationMetrics
	RawMetrics      CalibrationMetrics
	Temperature     float64
	CalibrationBias float64
	FoldIndex       int
	TrainSamples    int
	ValSamples      int
	TrainPositives  int
	ValPositives    int
}

// TrainResult bundles the trained calibrated ModelV2, its canonical SHA-256 digest,
// strictly root-disjoint out-of-fold CV metrics, and per-fold diagnostics.
type TrainResult struct {
	ModelSHA256        string
	Folds              []FoldResult
	CalibratedOOFProbs []float64
	RawOOFProbs        []float64

	Model         ModelV2
	RawOOFMetrics CalibrationMetrics
	CVMetrics     CalibrationMetrics
	TrainMetrics  CalibrationMetrics
	UniqueRoots   int
	Iterations    int
	Converged     bool
}

// DefaultTrainConfig returns deterministic defaults for Rework Predictor v2 training.
func DefaultTrainConfig() TrainConfig {
	return TrainConfig{
		CalibrationMode: CalibrationModePlatt,
		L2Lambda:        defaultL2Lambda,
		Tolerance:       defaultTolerance,
		PriorScale:      1.0,
		ChecklistBPS:    DefaultChecklistThresholdBPS,
		EffortBPS:       DefaultEffortThresholdBPS,
		MaxIter:         defaultMaxIter,
		CVFolds:         defaultCVFolds,
		ECEBins:         defaultECEBins,
	}
}

func calMetricsFromF5(m trainf5.EvalCalOut) CalibrationMetrics {
	return CalibrationMetrics{
		BrierScore:      m.BrierScore,
		ECE:             m.Ece,
		LogLoss:         m.LogLoss,
		BaseRateBrier:   m.BaseRateBrier,
		BaseRateLogLoss: m.BaseRateLogLoss,
		PositiveRate:    m.PositiveRate,
		MeanPredicted:   m.MeanPredicted,
		Samples:         int(m.Samples),
		Positives:       int(m.Positives),
		ECEBins:         int(m.EceBins),
	}
}

// EvaluateCalibration computes weighted Brier score, Expected Calibration Error (ECE),
// binary LogLoss, and constant-base-rate reference baselines.
func EvaluateCalibration(probs []float64, labels []bool, weights []float64, bins int) (CalibrationMetrics, error) {
	out, err := trainf5.TryEvaluateCalibration(probs, labels, weights, int64(bins))
	if err != nil {
		return CalibrationMetrics{}, err
	}
	if !out.Ok {
		return CalibrationMetrics{}, errors.New(out.ErrMsg)
	}
	return calMetricsFromF5(out), nil
}

// BuildRootDisjointFolds deterministically partitions examples into strictly
// root-disjoint folds so no RootID ever appears in both training and validation.
func BuildRootDisjointFolds(examples []TrainingExample, requestedFolds int) ([][]int, [][]string, error) {
	roots := make([]string, len(examples))
	labels := make([]bool, len(examples))
	for i, ex := range examples {
		roots[i] = ex.RootID
		labels[i] = ex.Rework
	}
	out, err := trainf5.TryBuildRootDisjointFolds(roots, labels, int64(requestedFolds))
	if err != nil {
		return nil, nil, err
	}
	if !out.Ok {
		return nil, nil, errors.New(out.ErrMsg)
	}
	folds := make([][]int, len(out.Folds))
	for f, idxs := range out.Folds {
		folds[f] = make([]int, len(idxs))
		for j, v := range idxs {
			folds[f][j] = int(v)
		}
	}
	return folds, out.FoldRoots, nil
}

// FitL2Logistic fits L2-regularized binary logistic regression using deterministic
// damped Newton-Raphson with exact Cholesky SPD linear solves and Armijo backtracking.
func FitL2Logistic(
	xs []FeaturesV2,
	labels []bool,
	weights []float64,
	l2Lambda float64,
	maxIter int,
	tol float64,
) (FeaturesV2, int, bool, error) {
	var zero FeaturesV2
	xsFlat := make([]float64, len(xs)*FeatureCountV2)
	for i, x := range xs {
		copy(xsFlat[i*FeatureCountV2:(i+1)*FeatureCountV2], x[:])
	}
	out, err := trainf5.TryFitL2Logistic(xsFlat, labels, weights, l2Lambda, int64(maxIter), tol)
	if err != nil {
		return zero, 0, false, err
	}
	if !out.Ok {
		return zero, 0, false, errors.New(out.ErrMsg)
	}
	var w FeaturesV2
	copy(w[:], out.W)
	return w, int(out.Iters), out.Converged, nil
}

// FitCalibration fits deterministic Platt (temperature + intercept bias) or pure
// temperature scaling (bias = 0) on out-of-fold logits.
func FitCalibration(logits []float64, labels []bool, weights []float64, mode string) (temperature float64, bias float64, err error) {
	out, callErr := trainf5.TryFitCalibration(logits, labels, weights, mode)
	if callErr != nil {
		return 1.0, 0.0, callErr
	}
	if !out.Ok {
		return 1.0, 0.0, errors.New(out.ErrMsg)
	}
	return out.Temperature, out.Bias, nil
}

// TrainModelV2 runs deterministic L2-regularized logistic fitting with strictly
// root-disjoint cross-validation, nested fold-calibrated CV evaluation, and final
// out-of-fold Platt/temperature calibration.
func TrainModelV2(examples []TrainingExample, cfg TrainConfig) (TrainResult, error) {
	n := len(examples)
	rootIDs := make([]string, n)
	xsFlat := make([]float64, n*FeatureCountV2)
	labels := make([]bool, n)
	ws := make([]float64, n)
	for i, ex := range examples {
		if strings.TrimSpace(ex.RootID) == "" {
			return TrainResult{}, fmt.Errorf("rework v2 train: example[%d] missing RootID", i)
		}
		if ex.Features.Abstain || !hasValidPreClaimInput(ex.Features) {
			return TrainResult{}, fmt.Errorf("rework v2 train: example[%d] has invalid or abstained pre-claim features", i)
		}
		rootIDs[i] = ex.RootID
		x := ExtractV2(ex.Features)
		copy(xsFlat[i*FeatureCountV2:(i+1)*FeatureCountV2], x[:])
		labels[i] = ex.Rework
		ws[i] = ex.Weight
	}
	var fixedFolds [][]int64
	if len(cfg.FixedFolds) > 0 {
		fixedFolds = make([][]int64, len(cfg.FixedFolds))
		for f, idxs := range cfg.FixedFolds {
			fixedFolds[f] = make([]int64, len(idxs))
			for j, idx := range idxs {
				fixedFolds[f][j] = int64(idx)
			}
		}
	}
	out, err := trainf5.TryTrainModelV2(
		rootIDs, xsFlat, labels, ws,
		cfg.CalibrationMode, cfg.L2Lambda, cfg.Tolerance, cfg.PriorScale,
		cfg.ChecklistBPS, cfg.EffortBPS, int64(cfg.MaxIter), int64(cfg.CVFolds), int64(cfg.ECEBins),
		fixedFolds,
	)
	if err != nil {
		return TrainResult{}, err
	}
	if !out.Ok {
		return TrainResult{}, errors.New(out.ErrMsg)
	}
	var modelW FeaturesV2
	copy(modelW[:], out.Weights)
	model := ModelV2{
		Weights:         modelW,
		Temperature:     out.Temperature,
		CalibrationBias: out.CalibrationBias,
		BaseRate:        out.BaseRate,
		PriorScale:      out.PriorScale,
		ChecklistBPS:    out.ChecklistBps,
		EffortBPS:       out.EffortBps,
		Samples:         int(out.Samples),
		Revisions:       int(out.Revisions),
		SchemaVersion:   SchemaVersionV2,
	}
	if err := model.Validate(); err != nil {
		return TrainResult{}, err
	}
	digest, err := ModelV2Digest(model)
	if err != nil {
		return TrainResult{}, err
	}
	folds := make([]FoldResult, len(out.Folds))
	for i, fs := range out.Folds {
		folds[i] = FoldResult{
			ValidationRoots: fs.ValidationRoots,
			Metrics:         calMetricsFromF5(fs.Metrics),
			RawMetrics:      calMetricsFromF5(fs.RawMetrics),
			Temperature:     fs.Temperature,
			CalibrationBias: fs.CalibrationBias,
			FoldIndex:       int(fs.FoldIndex),
			TrainSamples:    int(fs.TrainSamples),
			ValSamples:      int(fs.ValSamples),
			TrainPositives:  int(fs.TrainPositives),
			ValPositives:    int(fs.ValPositives),
		}
	}
	return TrainResult{
		ModelSHA256:        digest,
		Folds:              folds,
		CalibratedOOFProbs: out.CalOofProbs,
		RawOOFProbs:        out.RawOofProbs,
		Model:              model,
		RawOOFMetrics:      calMetricsFromF5(out.RawOofMetrics),
		CVMetrics:          calMetricsFromF5(out.CvMetrics),
		TrainMetrics:       calMetricsFromF5(out.TrainMetrics),
		UniqueRoots:        int(out.UniqueRoots),
		Iterations:         int(out.Iterations),
		Converged:          out.Converged,
	}, nil
}
