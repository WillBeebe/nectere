package training

import (
	"fmt"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training/internal/trainingf5"
)

const (
	eceNumBins   = 10
	probClampEps = 1e-6
)

// BootstrapMetric selects which weighted summary statistic is evaluated on each
// root-clustered paired bootstrap resample.
type BootstrapMetric string

const (
	MetricLogLoss  BootstrapMetric = "log_loss"
	MetricBrier    BootstrapMetric = "brier"
	MetricECE      BootstrapMetric = "ece"
	MetricAccuracy BootstrapMetric = "accuracy"
	MetricMeanDiff BootstrapMetric = "mean_diff"
)

// Valid reports whether m is a supported bootstrap metric.
func (m BootstrapMetric) Valid() bool {
	if len(m) > 32 || !utf8.ValidString(string(m)) {
		return false
	}
	return trainingf5.BootstrapMetricValid(string(m))
}

// BootstrapConfig configures deterministic root-clustered paired resampling.
type BootstrapConfig struct {
	Metric    BootstrapMetric `json:"metric"`
	Resamples int             `json:"resamples"`
	Seed      uint64          `json:"seed"`
}

// DefaultBootstrapConfig returns the canonical 5,000-resample root-clustered configuration.
func DefaultBootstrapConfig(metric BootstrapMetric) BootstrapConfig {
	return BootstrapConfig{
		Metric:    metric,
		Resamples: DefaultBootstrapResamples,
		Seed:      DefaultBootstrapSeed,
	}
}

// PairedObservation holds one task's matched Control vs. Candidate predictions
// together with its independent target and explicit root-allocated weight.
type PairedObservation struct {
	RootID    string  `json:"root_id"`
	TaskID    string  `json:"task_id"`
	Target    float64 `json:"target"`
	Weight    float64 `json:"weight"`
	Control   float64 `json:"control"`
	Candidate float64 `json:"candidate"`
}

// ArmPrediction holds one arm's prediction for a graded task, used when pairing
// two separately logged arm prediction slices.
type ArmPrediction struct {
	RootID string  `json:"root_id"`
	TaskID string  `json:"task_id"`
	Target float64 `json:"target"`
	Weight float64 `json:"weight"`
	Value  float64 `json:"value"`
}

// PairedBootstrapResult summarizes paired root-clustered bootstrap uncertainty:
// Delta = Candidate - Control on the observed cohort, plus percentile 95% CI,
// standard error, and two-sided paired permutation-style bootstrap p-value.
type PairedBootstrapResult struct {
	Metric BootstrapMetric `json:"metric"`

	ControlEstimate   float64 `json:"control_estimate"`
	CandidateEstimate float64 `json:"candidate_estimate"`
	ObservedDelta     float64 `json:"observed_delta"`
	MeanDelta         float64 `json:"mean_delta"`
	StdError          float64 `json:"std_error"`
	CI95Low           float64 `json:"ci95_low"`
	CI95High          float64 `json:"ci95_high"`
	TwoSidedPValue    float64 `json:"two_sided_p_value"`
	FracCandidateLess float64 `json:"frac_candidate_less"`
	FracCandidateMore float64 `json:"frac_candidate_more"`
	Resamples         int     `json:"resamples"`
	RootClusters      int     `json:"root_clusters"`
	TaskCount         int     `json:"task_count"`
	Seed              uint64  `json:"seed"`
}

// BootstrapSuite bundles paired bootstrap results across LogLoss, Brier, ECE, and Accuracy.
type BootstrapSuite struct {
	LogLoss  PairedBootstrapResult `json:"log_loss"`
	Brier    PairedBootstrapResult `json:"brier"`
	ECE      PairedBootstrapResult `json:"ece"`
	Accuracy PairedBootstrapResult `json:"accuracy"`
}

// ScalarMetrics captures weighted cohort metrics for a single prediction arm.
type ScalarMetrics struct {
	LogLoss  float64 `json:"log_loss"`
	Brier    float64 `json:"brier"`
	ECE      float64 `json:"ece"`
	Accuracy float64 `json:"accuracy"`
}

func wrapF5Err(code int64, msg string) error {
	switch code {
	case 2:
		return fmt.Errorf("%w: %s", ErrDuplicateTaskGrade, msg)
	case 3:
		return fmt.Errorf("%w: %s", ErrInvalidRootWeight, msg)
	case 4:
		return fmt.Errorf("%w: %s", ErrBootstrapMismatch, msg)
	default:
		return fmt.Errorf("%w: %s", ErrInvalidRecord, msg)
	}
}

func pairedObsFromF5(in []trainingf5.PairedObsOut) []PairedObservation {
	out := make([]PairedObservation, len(in))
	for i, o := range in {
		out[i] = PairedObservation{
			RootID:    o.RootId,
			TaskID:    o.TaskId,
			Target:    o.Target,
			Weight:    o.Weight,
			Control:   o.Control,
			Candidate: o.Candidate,
		}
	}
	return out
}

func pairedObsToCols(obs []PairedObservation) (roots, tasks []string, targets, weights, controls, candidates []float64) {
	n := len(obs)
	roots = make([]string, n)
	tasks = make([]string, n)
	targets = make([]float64, n)
	weights = make([]float64, n)
	controls = make([]float64, n)
	candidates = make([]float64, n)
	for i, o := range obs {
		roots[i] = o.RootID
		tasks[i] = o.TaskID
		targets[i] = o.Target
		weights[i] = o.Weight
		controls[i] = o.Control
		candidates[i] = o.Candidate
	}
	return roots, tasks, targets, weights, controls, candidates
}

func bootResultFromF5(r trainingf5.PairedBootOut) PairedBootstrapResult {
	return PairedBootstrapResult{
		Metric:            BootstrapMetric(r.Metric),
		ControlEstimate:   r.ControlEstimate,
		CandidateEstimate: r.CandidateEstimate,
		ObservedDelta:     r.ObservedDelta,
		MeanDelta:         r.MeanDelta,
		StdError:          r.StdError,
		CI95Low:           r.Ci95Low,
		CI95High:          r.Ci95High,
		TwoSidedPValue:    r.TwoSidedPValue,
		FracCandidateLess: r.FracCandidateLess,
		FracCandidateMore: r.FracCandidateMore,
		Resamples:         int(r.Resamples),
		RootClusters:      int(r.RootClusters),
		TaskCount:         int(r.TaskCount),
		Seed:              r.Seed,
	}
}

// PairArmPredictions matches control and candidate predictions strictly by (RootID, TaskID),
// rejecting duplicate task keys, mismatched lengths, or conflicting targets/weights.
func PairArmPredictions(control, candidate []ArmPrediction) ([]PairedObservation, error) {
	nc, nb := len(control), len(candidate)
	if nc == 0 || nc != nb {
		return nil, fmt.Errorf("%w: arm sizes differ (%d vs %d)", ErrBootstrapMismatch, nc, nb)
	}
	cRoots, cTasks := make([]string, nc), make([]string, nc)
	cTargets, cWeights, cVals := make([]float64, nc), make([]float64, nc), make([]float64, nc)
	for i, c := range control {
		cRoots[i], cTasks[i], cTargets[i], cWeights[i], cVals[i] = c.RootID, c.TaskID, c.Target, c.Weight, c.Value
	}
	bRoots, bTasks := make([]string, nb), make([]string, nb)
	bTargets, bWeights, bVals := make([]float64, nb), make([]float64, nb), make([]float64, nb)
	for i, c := range candidate {
		bRoots[i], bTasks[i], bTargets[i], bWeights[i], bVals[i] = c.RootID, c.TaskID, c.Target, c.Weight, c.Value
	}
	res, err := trainingf5.TryPairArmPredictions(cRoots, cTasks, cTargets, cWeights, cVals, bRoots, bTasks, bTargets, bWeights, bVals)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if res.ErrCode != 0 {
		return nil, wrapF5Err(res.ErrCode, res.ErrMsg)
	}
	return pairedObsFromF5(res.Obs), nil
}

// ComputeScalarMetrics evaluates weighted LogLoss, Brier, ECE, and Accuracy for both arms.
func ComputeScalarMetrics(obs []PairedObservation) (control, candidate ScalarMetrics, err error) {
	roots, tasks, targets, weights, controls, candidates := pairedObsToCols(obs)
	res, callErr := trainingf5.TryComputeScalarMetricsF5(roots, tasks, targets, weights, controls, candidates)
	if callErr != nil {
		return ScalarMetrics{}, ScalarMetrics{}, fmt.Errorf("%w: %v", ErrInvalidRecord, callErr)
	}
	if res.ErrCode != 0 {
		return ScalarMetrics{}, ScalarMetrics{}, wrapF5Err(res.ErrCode, res.ErrMsg)
	}
	return ScalarMetrics{
			LogLoss:  res.CtrlLogLoss,
			Brier:    res.CtrlBrier,
			ECE:      res.CtrlEce,
			Accuracy: res.CtrlAccuracy,
		}, ScalarMetrics{
			LogLoss:  res.CandLogLoss,
			Brier:    res.CandBrier,
			ECE:      res.CandEce,
			Accuracy: res.CandAccuracy,
		}, nil
}

// EvaluatePairedBootstrap performs deterministic root-clustered paired bootstrap
// resampling over obs (defaulting to 5,000 resamples and DefaultBootstrapSeed).
func EvaluatePairedBootstrap(obs []PairedObservation, cfg BootstrapConfig) (PairedBootstrapResult, error) {
	if !cfg.Metric.Valid() {
		return PairedBootstrapResult{}, fmt.Errorf("%w: unknown bootstrap metric %q", ErrInvalidRecord, cfg.Metric)
	}
	roots, tasks, targets, weights, controls, candidates := pairedObsToCols(obs)
	res, err := trainingf5.TryEvaluatePairedBootstrapF5(roots, tasks, targets, weights, controls, candidates, string(cfg.Metric), int64(cfg.Resamples), cfg.Seed)
	if err != nil {
		return PairedBootstrapResult{}, fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if res.ErrCode != 0 {
		return PairedBootstrapResult{}, wrapF5Err(res.ErrCode, res.ErrMsg)
	}
	return bootResultFromF5(res), nil
}

// EvaluateBootstrapSuite runs LogLoss, Brier, ECE, and Accuracy root-clustered
// paired bootstraps over obs with consistent resamples.
func EvaluateBootstrapSuite(obs []PairedObservation, resamples int, seed uint64) (BootstrapSuite, error) {
	roots, tasks, targets, weights, controls, candidates := pairedObsToCols(obs)
	res, err := trainingf5.TryEvaluateBootstrapSuiteF5(roots, tasks, targets, weights, controls, candidates, int64(resamples), seed)
	if err != nil {
		return BootstrapSuite{}, fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if res.ErrCode != 0 {
		return BootstrapSuite{}, wrapF5Err(res.ErrCode, res.ErrMsg)
	}
	return BootstrapSuite{
		LogLoss:  bootResultFromF5(res.LogLoss),
		Brier:    bootResultFromF5(res.Brier),
		ECE:      bootResultFromF5(res.Ece),
		Accuracy: bootResultFromF5(res.Accuracy),
	}, nil
}

func clampProbEps(p float64) float64 {
	return trainingf5.ClampProbEps(p)
}
