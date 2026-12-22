package training

import (
	"fmt"
	"math"
	"slices"
	"strings"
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
	switch m {
	case MetricLogLoss, MetricBrier, MetricECE, MetricAccuracy, MetricMeanDiff:
		return true
	default:
		return false
	}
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

// PairArmPredictions matches control and candidate predictions strictly by (RootID, TaskID),
// rejecting duplicate task keys, mismatched lengths, or conflicting targets/weights.
func PairArmPredictions(control, candidate []ArmPrediction) ([]PairedObservation, error) {
	if len(control) == 0 || len(control) != len(candidate) {
		return nil, fmt.Errorf("%w: arm sizes differ (%d vs %d)", ErrBootstrapMismatch, len(control), len(candidate))
	}
	ctrlMap := make(map[TaskKey]ArmPrediction, len(control))
	keys := make([]TaskKey, 0, len(control))
	for i, c := range control {
		r := strings.TrimSpace(c.RootID)
		t := strings.TrimSpace(c.TaskID)
		if r == "" || t == "" {
			return nil, fmt.Errorf("%w: control[%d] requires root_id and task_id", ErrInvalidRecord, i)
		}
		k := TaskKey{RootID: r, TaskID: t}
		if _, dup := ctrlMap[k]; dup {
			return nil, fmt.Errorf("%w: duplicate task (%s/%s) in control arm", ErrDuplicateTaskGrade, r, t)
		}
		ctrlMap[k] = c
		keys = append(keys, k)
	}

	candMap := make(map[TaskKey]ArmPrediction, len(candidate))
	for i, c := range candidate {
		r := strings.TrimSpace(c.RootID)
		t := strings.TrimSpace(c.TaskID)
		if r == "" || t == "" {
			return nil, fmt.Errorf("%w: candidate[%d] requires root_id and task_id", ErrInvalidRecord, i)
		}
		k := TaskKey{RootID: r, TaskID: t}
		if _, dup := candMap[k]; dup {
			return nil, fmt.Errorf("%w: duplicate task (%s/%s) in candidate arm", ErrDuplicateTaskGrade, r, t)
		}
		candMap[k] = c
	}

	slices.SortFunc(keys, compareTaskKey)
	out := make([]PairedObservation, 0, len(keys))
	for _, k := range keys {
		ctrl, ok1 := ctrlMap[k]
		cand, ok2 := candMap[k]
		if !ok1 || !ok2 {
			return nil, fmt.Errorf("%w: candidate arm missing task (%s/%s)", ErrBootstrapMismatch, k.RootID, k.TaskID)
		}
		if isInvalidFloat(ctrl.Target) || isInvalidFloat(cand.Target) || math.Abs(ctrl.Target-cand.Target) > 1e-12 {
			return nil, fmt.Errorf("%w: target mismatch on task (%s/%s)", ErrBootstrapMismatch, k.RootID, k.TaskID)
		}
		if isInvalidFloat(ctrl.Weight) || isInvalidFloat(cand.Weight) || math.Abs(ctrl.Weight-cand.Weight) > 1e-12 || ctrl.Weight <= 0 {
			return nil, fmt.Errorf("%w: weight mismatch or invalid weight on task (%s/%s)", ErrInvalidRootWeight, k.RootID, k.TaskID)
		}
		if isInvalidFloat(ctrl.Value) || isInvalidFloat(cand.Value) {
			return nil, fmt.Errorf("%w: non-finite prediction on task (%s/%s)", ErrInvalidRecord, k.RootID, k.TaskID)
		}
		out = append(out, PairedObservation{
			RootID:    k.RootID,
			TaskID:    k.TaskID,
			Target:    ctrl.Target,
			Weight:    ctrl.Weight,
			Control:   ctrl.Value,
			Candidate: cand.Value,
		})
	}
	return out, nil
}

// ComputeScalarMetrics evaluates weighted LogLoss, Brier, ECE, and Accuracy for both arms.
func ComputeScalarMetrics(obs []PairedObservation) (control, candidate ScalarMetrics, err error) {
	clusters, err := buildRootClusters(obs)
	if err != nil {
		return ScalarMetrics{}, ScalarMetrics{}, err
	}
	allIdx := make([]int, len(clusters))
	for i := range clusters {
		allIdx[i] = i
	}
	ctrlLoss, candLoss := evalClusterPair(clusters, allIdx, MetricLogLoss)
	ctrlBrier, candBrier := evalClusterPair(clusters, allIdx, MetricBrier)
	ctrlECE, candECE := evalClusterPair(clusters, allIdx, MetricECE)
	ctrlAcc, candAcc := evalClusterPair(clusters, allIdx, MetricAccuracy)
	return ScalarMetrics{
			LogLoss:  ctrlLoss,
			Brier:    ctrlBrier,
			ECE:      ctrlECE,
			Accuracy: ctrlAcc,
		}, ScalarMetrics{
			LogLoss:  candLoss,
			Brier:    candBrier,
			ECE:      candECE,
			Accuracy: candAcc,
		}, nil
}

// EvaluatePairedBootstrap performs deterministic root-clustered paired bootstrap
// resampling over obs (defaulting to 5,000 resamples and DefaultBootstrapSeed).
func EvaluatePairedBootstrap(obs []PairedObservation, cfg BootstrapConfig) (PairedBootstrapResult, error) {
	if !cfg.Metric.Valid() {
		return PairedBootstrapResult{}, fmt.Errorf("%w: unknown bootstrap metric %q", ErrInvalidRecord, cfg.Metric)
	}
	if cfg.Resamples <= 0 {
		cfg.Resamples = DefaultBootstrapResamples
	}
	if cfg.Seed == 0 {
		cfg.Seed = DefaultBootstrapSeed
	}
	clusters, err := buildRootClusters(obs)
	if err != nil {
		return PairedBootstrapResult{}, err
	}
	return runClusterBootstrap(clusters, len(obs), cfg), nil
}

// EvaluateBootstrapSuite runs LogLoss, Brier, ECE, and Accuracy root-clustered
// paired bootstraps over obs with consistent resamples.
func EvaluateBootstrapSuite(obs []PairedObservation, resamples int, seed uint64) (BootstrapSuite, error) {
	if resamples <= 0 {
		resamples = DefaultBootstrapResamples
	}
	if seed == 0 {
		seed = DefaultBootstrapSeed
	}
	clusters, err := buildRootClusters(obs)
	if err != nil {
		return BootstrapSuite{}, err
	}
	n := len(obs)
	return BootstrapSuite{
		LogLoss:  runClusterBootstrap(clusters, n, BootstrapConfig{Metric: MetricLogLoss, Resamples: resamples, Seed: seed}),
		Brier:    runClusterBootstrap(clusters, n, BootstrapConfig{Metric: MetricBrier, Resamples: resamples, Seed: seed}),
		ECE:      runClusterBootstrap(clusters, n, BootstrapConfig{Metric: MetricECE, Resamples: resamples, Seed: seed}),
		Accuracy: runClusterBootstrap(clusters, n, BootstrapConfig{Metric: MetricAccuracy, Resamples: resamples, Seed: seed}),
	}, nil
}

type eceBinStat struct {
	sumWP float64
	sumWY float64
}

type rootCluster struct {
	rootID      string
	sumW        float64
	ctrlLogLoss float64
	candLogLoss float64
	ctrlBrier   float64
	candBrier   float64
	ctrlAcc     float64
	candAcc     float64
	ctrlVal     float64
	candVal     float64
	ctrlBins    [eceNumBins]eceBinStat
	candBins    [eceNumBins]eceBinStat
}

func buildRootClusters(obs []PairedObservation) ([]rootCluster, error) {
	if len(obs) == 0 {
		return nil, fmt.Errorf("%w: bootstrap requires at least 1 observation", ErrBootstrapMismatch)
	}
	seenTasks := make(map[TaskKey]struct{}, len(obs))
	clusterMap := make(map[string]*rootCluster)
	for i, o := range obs {
		rootID := strings.TrimSpace(o.RootID)
		taskID := strings.TrimSpace(o.TaskID)
		if rootID == "" || taskID == "" {
			return nil, fmt.Errorf("%w: obs[%d] missing root_id or task_id", ErrInvalidRecord, i)
		}
		key := TaskKey{RootID: rootID, TaskID: taskID}
		if _, dup := seenTasks[key]; dup {
			return nil, fmt.Errorf("%w: duplicate task (%s/%s) in bootstrap observations", ErrDuplicateTaskGrade, rootID, taskID)
		}
		seenTasks[key] = struct{}{}

		if isInvalidFloat(o.Weight) || o.Weight <= 0 ||
			isInvalidFloat(o.Target) || isInvalidFloat(o.Control) || isInvalidFloat(o.Candidate) {
			return nil, fmt.Errorf("%w: non-finite value or invalid weight on obs[%d] (%s/%s)", ErrInvalidRecord, i, rootID, taskID)
		}

		rc, ok := clusterMap[rootID]
		if !ok {
			rc = &rootCluster{rootID: rootID}
			clusterMap[rootID] = rc
		}
		w := o.Weight
		y := o.Target
		pA := clampProbEps(o.Control)
		pB := clampProbEps(o.Candidate)

		rc.sumW += w
		rc.ctrlLogLoss += w * binaryLogLoss(y, pA)
		rc.candLogLoss += w * binaryLogLoss(y, pB)
		rc.ctrlBrier += w * (pA - y) * (pA - y)
		rc.candBrier += w * (pB - y) * (pB - y)
		if (pA >= 0.5) == (y >= 0.5) {
			rc.ctrlAcc += w
		}
		if (pB >= 0.5) == (y >= 0.5) {
			rc.candAcc += w
		}
		rc.ctrlVal += w * o.Control
		rc.candVal += w * o.Candidate

		bA := eceBinIndex(pA)
		rc.ctrlBins[bA].sumWP += w * pA
		rc.ctrlBins[bA].sumWY += w * y
		bB := eceBinIndex(pB)
		rc.candBins[bB].sumWP += w * pB
		rc.candBins[bB].sumWY += w * y
	}

	clusters := make([]rootCluster, 0, len(clusterMap))
	for _, rc := range clusterMap {
		if rc.sumW <= 0 {
			return nil, fmt.Errorf("%w: root %q has zero weight", ErrInvalidRootWeight, rc.rootID)
		}
		clusters = append(clusters, *rc)
	}
	slices.SortFunc(clusters, func(a, b rootCluster) int {
		return strings.Compare(a.rootID, b.rootID)
	})
	return clusters, nil
}

func runClusterBootstrap(clusters []rootCluster, taskCount int, cfg BootstrapConfig) PairedBootstrapResult {
	rCount := len(clusters)
	allIdx := make([]int, rCount)
	for i := range clusters {
		allIdx[i] = i
	}
	obsCtrl, obsCand := evalClusterPair(clusters, allIdx, cfg.Metric)
	obsDelta := obsCand - obsCtrl

	prng := newSplitMix64(cfg.Seed)
	drawIdx := make([]int, rCount)
	deltas := make([]float64, cfg.Resamples)
	var sumDelta, sumSqDelta float64
	lessCount, moreCount, leqZeroCount, geqZeroCount := 0, 0, 0, 0

	for b := 0; b < cfg.Resamples; b++ {
		for k := 0; k < rCount; k++ {
			drawIdx[k] = prng.intn(rCount)
		}
		cA, cB := evalClusterPair(clusters, drawIdx, cfg.Metric)
		d := cB - cA
		deltas[b] = d
		sumDelta += d
		sumSqDelta += d * d
		if d < 0 {
			lessCount++
		}
		if d > 0 {
			moreCount++
		}
		if d <= 0 {
			leqZeroCount++
		}
		if d >= 0 {
			geqZeroCount++
		}
	}

	nFloat := float64(cfg.Resamples)
	meanDelta := sumDelta / nFloat
	variance := 0.0
	if cfg.Resamples > 1 {
		v := (sumSqDelta - nFloat*meanDelta*meanDelta) / float64(cfg.Resamples-1)
		if v > 0 {
			variance = v
		}
	}
	stdErr := math.Sqrt(variance)

	slices.Sort(deltas)
	ciLow := quantileSorted(deltas, 0.025)
	ciHigh := quantileSorted(deltas, 0.975)

	minSide := min(leqZeroCount, geqZeroCount)
	pVal := 2.0 * float64(minSide) / nFloat
	if pVal > 1.0 {
		pVal = 1.0
	}

	return PairedBootstrapResult{
		Metric:            cfg.Metric,
		ControlEstimate:   obsCtrl,
		CandidateEstimate: obsCand,
		ObservedDelta:     obsDelta,
		MeanDelta:         meanDelta,
		StdError:          stdErr,
		CI95Low:           ciLow,
		CI95High:          ciHigh,
		TwoSidedPValue:    pVal,
		FracCandidateLess: float64(lessCount) / nFloat,
		FracCandidateMore: float64(moreCount) / nFloat,
		Resamples:         cfg.Resamples,
		RootClusters:      rCount,
		TaskCount:         taskCount,
		Seed:              cfg.Seed,
	}
}

func evalClusterPair(clusters []rootCluster, indices []int, metric BootstrapMetric) (float64, float64) {
	var totalW float64
	if metric == MetricECE {
		var ctrlBins, candBins [eceNumBins]eceBinStat
		for _, idx := range indices {
			c := &clusters[idx]
			totalW += c.sumW
			for b := 0; b < eceNumBins; b++ {
				ctrlBins[b].sumWP += c.ctrlBins[b].sumWP
				ctrlBins[b].sumWY += c.ctrlBins[b].sumWY
				candBins[b].sumWP += c.candBins[b].sumWP
				candBins[b].sumWY += c.candBins[b].sumWY
			}
		}
		if totalW <= 0 {
			return 0, 0
		}
		var eA, eB float64
		for b := 0; b < eceNumBins; b++ {
			eA += math.Abs(ctrlBins[b].sumWP - ctrlBins[b].sumWY)
			eB += math.Abs(candBins[b].sumWP - candBins[b].sumWY)
		}
		return eA / totalW, eB / totalW
	}

	var sumA, sumB float64
	for _, idx := range indices {
		c := &clusters[idx]
		totalW += c.sumW
		switch metric {
		case MetricLogLoss:
			sumA += c.ctrlLogLoss
			sumB += c.candLogLoss
		case MetricBrier:
			sumA += c.ctrlBrier
			sumB += c.candBrier
		case MetricAccuracy:
			sumA += c.ctrlAcc
			sumB += c.candAcc
		case MetricMeanDiff:
			sumA += c.ctrlVal
			sumB += c.candVal
		}
	}
	if totalW <= 0 {
		return 0, 0
	}
	return sumA / totalW, sumB / totalW
}

func eceBinIndex(p float64) int {
	b := int(p * float64(eceNumBins))
	if b < 0 {
		return 0
	}
	if b >= eceNumBins {
		return eceNumBins - 1
	}
	return b
}

func quantileSorted(sorted []float64, q float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	if n == 1 {
		return sorted[0]
	}
	pos := q * float64(n-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo < 0 {
		lo = 0
	}
	if hi >= n {
		hi = n - 1
	}
	if lo == hi {
		return sorted[lo]
	}
	frac := pos - float64(lo)
	return sorted[lo]*(1.0-frac) + sorted[hi]*frac
}

func binaryLogLoss(y, p float64) float64 {
	p = clampProbEps(p)
	return -(y*math.Log(p) + (1.0-y)*math.Log(1.0-p))
}

func clampProbEps(p float64) float64 {
	if isInvalidFloat(p) || p < probClampEps {
		return probClampEps
	}
	if p > 1.0-probClampEps {
		return 1.0 - probClampEps
	}
	return p
}

func compareTaskKey(a, b TaskKey) int {
	if c := strings.Compare(a.RootID, b.RootID); c != 0 {
		return c
	}
	return strings.Compare(a.TaskID, b.TaskID)
}

// splitMix64 gives bit-for-bit reproducible PRNG draws across architectures.
type splitMix64 struct {
	state uint64
}

func newSplitMix64(seed uint64) *splitMix64 {
	return &splitMix64{state: seed}
}

func (r *splitMix64) nextU64() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (r *splitMix64) float64() float64 {
	return float64(r.nextU64()>>11) / (1 << 53)
}

func (r *splitMix64) intn(n int) int {
	return int(r.nextU64() % uint64(n))
}
