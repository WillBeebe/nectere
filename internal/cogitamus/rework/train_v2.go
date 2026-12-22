package rework

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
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
	// Pointer-containing fields first for compact GC pointer bitmaps.
	RootID   string
	TaskID   string
	Features TaskBriefFeatures

	// Scalar fields.
	Weight float64
	Rework bool
}

// TrainConfig configures deterministic pure-Go L2-regularized logistic fitting,
// root-clustered cross-validation, and Platt/temperature calibration.
type TrainConfig struct {
	// Pointer-containing fields first.
	CalibrationMode string
	FixedFolds      [][]int

	// Scalar fields.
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
	// Pointer-containing fields first.
	ValidationRoots []string

	// Scalar fields.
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
	// Pointer-containing fields first.
	ModelSHA256        string
	Folds              []FoldResult
	CalibratedOOFProbs []float64
	RawOOFProbs        []float64

	// Scalar fields.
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

func normalizeTrainConfig(cfg TrainConfig) (TrainConfig, error) {
	def := DefaultTrainConfig()
	if strings.TrimSpace(cfg.CalibrationMode) == "" {
		cfg.CalibrationMode = def.CalibrationMode
	}
	switch cfg.CalibrationMode {
	case CalibrationModePlatt, CalibrationModeTemperature:
	default:
		return TrainConfig{}, fmt.Errorf("rework v2 train: unsupported calibration mode %q", cfg.CalibrationMode)
	}
	if cfg.L2Lambda == 0 {
		cfg.L2Lambda = def.L2Lambda
	}
	if isInvalidFloat(cfg.L2Lambda) || cfg.L2Lambda < 0 {
		return TrainConfig{}, errors.New("rework v2 train: l2_lambda must be finite and >= 0")
	}
	if cfg.Tolerance == 0 {
		cfg.Tolerance = def.Tolerance
	}
	if isInvalidFloat(cfg.Tolerance) || cfg.Tolerance <= 0 {
		return TrainConfig{}, errors.New("rework v2 train: tolerance must be finite and > 0")
	}
	if cfg.PriorScale == 0 {
		cfg.PriorScale = def.PriorScale
	}
	if isInvalidFloat(cfg.PriorScale) || cfg.PriorScale < 0 || cfg.PriorScale > 1 {
		return TrainConfig{}, errors.New("rework v2 train: prior_scale must be finite and in [0, 1]")
	}
	if cfg.ChecklistBPS == 0 {
		cfg.ChecklistBPS = def.ChecklistBPS
	}
	if cfg.EffortBPS == 0 {
		cfg.EffortBPS = def.EffortBPS
	}
	if cfg.ChecklistBPS > 10000 || cfg.EffortBPS < cfg.ChecklistBPS {
		return TrainConfig{}, errors.New("rework v2 train: invalid policy thresholds")
	}
	if cfg.MaxIter == 0 {
		cfg.MaxIter = def.MaxIter
	}
	if cfg.MaxIter < 1 {
		return TrainConfig{}, errors.New("rework v2 train: max_iter must be >= 1")
	}
	if cfg.CVFolds == 0 {
		cfg.CVFolds = def.CVFolds
	}
	if cfg.CVFolds < 2 {
		return TrainConfig{}, errors.New("rework v2 train: cv_folds must be >= 2")
	}
	if cfg.ECEBins == 0 {
		cfg.ECEBins = def.ECEBins
	}
	if cfg.ECEBins < 1 {
		return TrainConfig{}, errors.New("rework v2 train: ece_bins must be >= 1")
	}
	return cfg, nil
}

// EvaluateCalibration computes weighted Brier score, Expected Calibration Error (ECE),
// binary LogLoss, and constant-base-rate reference baselines.
func EvaluateCalibration(probs []float64, labels []bool, weights []float64, bins int) (CalibrationMetrics, error) {
	n := len(probs)
	if n == 0 {
		return CalibrationMetrics{}, errors.New("rework v2 metrics: empty input")
	}
	if len(labels) != n {
		return CalibrationMetrics{}, errors.New("rework v2 metrics: labels length mismatch")
	}
	if len(weights) != 0 && len(weights) != n {
		return CalibrationMetrics{}, errors.New("rework v2 metrics: weights length mismatch")
	}
	if bins <= 0 {
		bins = defaultECEBins
	}

	binWeight := make([]float64, bins)
	binPredSum := make([]float64, bins)
	binLabelSum := make([]float64, bins)

	var totalW, posW, predW, brierSum, logLossSum float64
	positives := 0

	const eps = 1e-12
	for i := 0; i < n; i++ {
		p := probs[i]
		if isInvalidFloat(p) || p < 0 || p > 1 {
			return CalibrationMetrics{}, fmt.Errorf("rework v2 metrics: invalid probability at index %d: %v", i, p)
		}
		w := 1.0
		if len(weights) == n {
			w = weights[i]
		}
		if isInvalidFloat(w) || w <= 0 {
			return CalibrationMetrics{}, fmt.Errorf("rework v2 metrics: invalid sample weight at index %d: %v", i, w)
		}
		y := 0.0
		if labels[i] {
			y = 1.0
			positives++
		}
		totalW += w
		posW += w * y
		predW += w * p

		diff := p - y
		brierSum += w * diff * diff

		pc := p
		if pc < eps {
			pc = eps
		} else if pc > 1-eps {
			pc = 1 - eps
		}
		if labels[i] {
			logLossSum -= w * math.Log(pc)
		} else {
			logLossSum -= w * math.Log(1-pc)
		}

		b := int(math.Floor(p * float64(bins)))
		if b >= bins {
			b = bins - 1
		}
		if b < 0 {
			b = 0
		}
		binWeight[b] += w
		binPredSum[b] += w * p
		binLabelSum[b] += w * y
	}
	if isInvalidFloat(totalW) || totalW <= 0 {
		return CalibrationMetrics{}, errors.New("rework v2 metrics: non-positive total weight")
	}

	var ece float64
	for b := 0; b < bins; b++ {
		if binWeight[b] <= 0 {
			continue
		}
		meanP := binPredSum[b] / binWeight[b]
		meanY := binLabelSum[b] / binWeight[b]
		ece += (binWeight[b] / totalW) * math.Abs(meanP-meanY)
	}

	posRate := posW / totalW
	baseBrier := posRate * (1 - posRate)
	baseP := posRate
	if baseP < eps {
		baseP = eps
	} else if baseP > 1-eps {
		baseP = 1 - eps
	}
	baseLogLoss := -(posRate*math.Log(baseP) + (1-posRate)*math.Log(1-baseP))

	return CalibrationMetrics{
		BrierScore:      brierSum / totalW,
		ECE:             ece,
		LogLoss:         logLossSum / totalW,
		BaseRateBrier:   baseBrier,
		BaseRateLogLoss: baseLogLoss,
		PositiveRate:    posRate,
		MeanPredicted:   predW / totalW,
		Samples:         n,
		Positives:       positives,
		ECEBins:         bins,
	}, nil
}

type rootCluster struct {
	rootID    string
	indices   []int
	positives int
}

// BuildRootDisjointFolds deterministically partitions examples into strictly
// root-disjoint folds so no RootID ever appears in both training and validation.
func BuildRootDisjointFolds(examples []TrainingExample, requestedFolds int) ([][]int, [][]string, error) {
	if len(examples) < 2 {
		return nil, nil, errors.New("rework v2 cv: need at least 2 examples")
	}
	if requestedFolds < 2 {
		return nil, nil, errors.New("rework v2 cv: requestedFolds must be >= 2")
	}

	byRoot := make(map[string]*rootCluster)
	for i, ex := range examples {
		rid := strings.TrimSpace(ex.RootID)
		if rid == "" {
			return nil, nil, fmt.Errorf("rework v2 cv: example[%d] missing RootID", i)
		}
		c, ok := byRoot[rid]
		if !ok {
			c = &rootCluster{rootID: rid}
			byRoot[rid] = c
		}
		c.indices = append(c.indices, i)
		if ex.Rework {
			c.positives++
		}
	}
	if len(byRoot) < 2 {
		return nil, nil, fmt.Errorf("rework v2 cv: need at least 2 unique RootIDs, got %d", len(byRoot))
	}

	clusters := make([]*rootCluster, 0, len(byRoot))
	for _, c := range byRoot {
		clusters = append(clusters, c)
	}
	// Deterministic LPT ordering: largest clusters first, tie-broken by positives then RootID.
	sort.Slice(clusters, func(i, j int) bool {
		if len(clusters[i].indices) != len(clusters[j].indices) {
			return len(clusters[i].indices) > len(clusters[j].indices)
		}
		if clusters[i].positives != clusters[j].positives {
			return clusters[i].positives > clusters[j].positives
		}
		return clusters[i].rootID < clusters[j].rootID
	})

	k := requestedFolds
	if k > len(clusters) {
		k = len(clusters)
	}

	folds := make([][]int, k)
	foldRoots := make([][]string, k)
	foldSamples := make([]int, k)
	foldPositives := make([]int, k)

	for _, c := range clusters {
		best := 0
		for f := 1; f < k; f++ {
			if foldSamples[f] < foldSamples[best] ||
				(foldSamples[f] == foldSamples[best] && foldPositives[f] < foldPositives[best]) {
				best = f
			}
		}
		folds[best] = append(folds[best], c.indices...)
		foldRoots[best] = append(foldRoots[best], c.rootID)
		foldSamples[best] += len(c.indices)
		foldPositives[best] += c.positives
	}

	for f := 0; f < k; f++ {
		if len(folds[f]) == 0 {
			return nil, nil, fmt.Errorf("rework v2 cv: empty fold %d", f)
		}
		sort.Ints(folds[f])
		sort.Strings(foldRoots[f])
	}
	return folds, foldRoots, nil
}

// FitL2Logistic fits L2-regularized binary logistic regression using deterministic
// damped Newton-Raphson with exact Cholesky SPD linear solves and Armijo backtracking.
// Bias weight w[0] is unpenalized; weights w[1:] receive L2 penalty l2Lambda/2 * ||w[1:]||^2.
func FitL2Logistic(
	xs []FeaturesV2,
	labels []bool,
	weights []float64,
	l2Lambda float64,
	maxIter int,
	tol float64,
) (FeaturesV2, int, bool, error) {
	var zero FeaturesV2
	n := len(xs)
	if n == 0 || len(labels) != n {
		return zero, 0, false, errors.New("rework v2 fit: invalid sample/label slice lengths")
	}
	if len(weights) != 0 && len(weights) != n {
		return zero, 0, false, errors.New("rework v2 fit: weights length mismatch")
	}
	if isInvalidFloat(l2Lambda) || l2Lambda < 0 {
		return zero, 0, false, errors.New("rework v2 fit: l2Lambda must be finite and >= 0")
	}
	if maxIter < 1 {
		maxIter = defaultMaxIter
	}
	if isInvalidFloat(tol) || tol <= 0 {
		tol = defaultTolerance
	}

	ws := make([]float64, n)
	var totalW, posW float64
	for i := 0; i < n; i++ {
		for j := 0; j < FeatureCountV2; j++ {
			if isInvalidFloat(xs[i][j]) {
				return zero, 0, false, fmt.Errorf("rework v2 fit: non-finite feature[%d][%d]", i, j)
			}
		}
		wi := 1.0
		if len(weights) == n {
			wi = weights[i]
		}
		if isInvalidFloat(wi) || wi <= 0 {
			return zero, 0, false, fmt.Errorf("rework v2 fit: invalid weight[%d]=%v", i, wi)
		}
		ws[i] = wi
		totalW += wi
		if labels[i] {
			posW += wi
		}
	}
	if isInvalidFloat(totalW) || totalW <= 0 {
		return zero, 0, false, errors.New("rework v2 fit: non-positive total weight")
	}

	var w FeaturesV2
	w[0] = logit(clampProb(posW / totalW))

	lossFn := func(cand FeaturesV2) float64 {
		var sum float64
		for i := 0; i < n; i++ {
			z := dotV2(cand, xs[i])
			y := 0.0
			if labels[i] {
				y = 1.0
			}
			sum += ws[i] * (softplus(z) - y*z)
		}
		loss := sum / totalW
		var reg float64
		for j := 1; j < FeatureCountV2; j++ {
			reg += cand[j] * cand[j]
		}
		return loss + 0.5*l2Lambda*reg
	}

	curLoss := lossFn(w)
	const diagRidge = 1e-8

	for iter := 1; iter <= maxIter; iter++ {
		var grad [FeatureCountV2]float64
		var hess [FeatureCountV2][FeatureCountV2]float64

		for i := 0; i < n; i++ {
			z := dotV2(w, xs[i])
			p := sigmoid(z)
			y := 0.0
			if labels[i] {
				y = 1.0
			}
			r := (ws[i] / totalW) * (p - y)
			v := (ws[i] / totalW) * p * (1.0 - p)
			xi := xs[i]
			for j := 0; j < FeatureCountV2; j++ {
				xj := xi[j]
				if xj == 0 {
					continue
				}
				grad[j] += r * xj
				vxj := v * xj
				for k := j; k < FeatureCountV2; k++ {
					hess[j][k] += vxj * xi[k]
				}
			}
		}
		for j := 0; j < FeatureCountV2; j++ {
			if j > 0 {
				grad[j] += l2Lambda * w[j]
				hess[j][j] += l2Lambda
			}
			hess[j][j] += diagRidge
			for k := j + 1; k < FeatureCountV2; k++ {
				hess[k][j] = hess[j][k]
			}
		}

		if maxAbsSlice(grad[:]) <= tol {
			return w, iter - 1, true, nil
		}

		var negGrad [FeatureCountV2]float64
		for j := 0; j < FeatureCountV2; j++ {
			negGrad[j] = -grad[j]
		}
		step, ok := solveSPD17(hess, negGrad)
		var gDotStep float64
		if ok {
			for j := 0; j < FeatureCountV2; j++ {
				gDotStep += grad[j] * step[j]
			}
		}
		if !ok || isInvalidFloat(gDotStep) || gDotStep >= 0 {
			// Safe fallback to steepest descent if numerical conditioning degrades.
			step = negGrad
			gDotStep = 0
			for j := 0; j < FeatureCountV2; j++ {
				gDotStep += grad[j] * step[j]
			}
		}

		alpha := 1.0
		accepted := false
		var nextW FeaturesV2
		var nextLoss float64
		for ls := 0; ls < 32; ls++ {
			for j := 0; j < FeatureCountV2; j++ {
				nextW[j] = w[j] + alpha*step[j]
			}
			nextLoss = lossFn(nextW)
			if !isInvalidFloat(nextLoss) && nextLoss <= curLoss+1e-4*alpha*gDotStep {
				accepted = true
				break
			}
			alpha *= 0.5
		}
		if !accepted {
			return w, iter, false, nil
		}

		maxDelta := 0.0
		for j := 0; j < FeatureCountV2; j++ {
			d := math.Abs(nextW[j] - w[j])
			if d > maxDelta {
				maxDelta = d
			}
		}
		w = nextW
		curLoss = nextLoss
		if maxDelta <= tol {
			return w, iter, true, nil
		}
	}
	return w, maxIter, false, nil
}

// FitCalibration fits deterministic Platt (temperature + intercept bias) or pure
// temperature scaling (bias = 0) on out-of-fold logits.
// Guarantees finite Temperature in [0.25, 4.0] and finite CalibrationBias.
func FitCalibration(logits []float64, labels []bool, weights []float64, mode string) (temperature float64, bias float64, err error) {
	n := len(logits)
	if n == 0 || len(labels) != n {
		return 1.0, 0.0, errors.New("rework v2 cal: invalid logits/labels length")
	}
	if len(weights) != 0 && len(weights) != n {
		return 1.0, 0.0, errors.New("rework v2 cal: weights length mismatch")
	}
	if mode == "" {
		mode = CalibrationModePlatt
	}
	if mode != CalibrationModePlatt && mode != CalibrationModeTemperature {
		return 1.0, 0.0, fmt.Errorf("rework v2 cal: unsupported calibration mode %q", mode)
	}

	ws := make([]float64, n)
	var totalW float64
	for i := 0; i < n; i++ {
		if isInvalidFloat(logits[i]) {
			return 1.0, 0.0, fmt.Errorf("rework v2 cal: non-finite logit[%d]", i)
		}
		wi := 1.0
		if len(weights) == n {
			wi = weights[i]
		}
		if isInvalidFloat(wi) || wi <= 0 {
			return 1.0, 0.0, fmt.Errorf("rework v2 cal: invalid weight[%d]", i)
		}
		ws[i] = wi
		totalW += wi
	}
	if isInvalidFloat(totalW) || totalW <= 0 {
		return 1.0, 0.0, errors.New("rework v2 cal: non-positive total weight")
	}

	// Parameterize scale a = exp(tau) so temperature T = 1/a = exp(-tau) > 0 always.
	minTau := -math.Log(maxCalTemperature)
	maxTau := -math.Log(minCalTemperature)
	const calReg = 1e-3

	clampTau := func(v float64) float64 {
		if v < minTau {
			return minTau
		}
		if v > maxTau {
			return maxTau
		}
		return v
	}

	obj := func(tau, b float64) float64 {
		a := math.Exp(tau)
		var sum float64
		for i := 0; i < n; i++ {
			u := a*logits[i] + b
			y := 0.0
			if labels[i] {
				y = 1.0
			}
			sum += ws[i] * (softplus(u) - y*u)
		}
		return (sum / totalW) + 0.5*calReg*(tau*tau+b*b)
	}

	tau := 0.0
	b := 0.0
	curObj := obj(tau, b)

	for iter := 0; iter < 120; iter++ {
		a := math.Exp(tau)
		var gTau, gB, hTT, hTB, hBB float64
		for i := 0; i < n; i++ {
			az := a * logits[i]
			u := az + b
			p := sigmoid(u)
			y := 0.0
			if labels[i] {
				y = 1.0
			}
			wn := ws[i] / totalW
			r := wn * (p - y)
			v := wn * p * (1.0 - p)
			gTau += r * az
			hTT += v * az * az
			if mode == CalibrationModePlatt {
				gB += r
				hTB += v * az
				hBB += v
			}
		}
		gTau += calReg * tau
		hTT += calReg + 1e-8

		var dTau, dB float64
		if mode == CalibrationModeTemperature {
			if math.Abs(gTau) <= 1e-10 {
				break
			}
			dTau = -gTau / hTT
		} else {
			gB += calReg * b
			hBB += calReg + 1e-8
			if math.Abs(gTau) <= 1e-10 && math.Abs(gB) <= 1e-10 {
				break
			}
			det := hTT*hBB - hTB*hTB
			if det <= 1e-15 || isInvalidFloat(det) {
				dTau = -gTau / hTT
				dB = -gB / hBB
			} else {
				dTau = -(hBB*gTau - hTB*gB) / det
				dB = -(-hTB*gTau + hTT*gB) / det
			}
		}

		alpha := 1.0
		improved := false
		for ls := 0; ls < 30; ls++ {
			nextTau := clampTau(tau + alpha*dTau)
			nextB := b
			if mode == CalibrationModePlatt {
				nextB = b + alpha*dB
			}
			nextObj := obj(nextTau, nextB)
			if !isInvalidFloat(nextObj) && nextObj < curObj {
				deltaTau := math.Abs(nextTau - tau)
				deltaB := math.Abs(nextB - b)
				tau = nextTau
				b = nextB
				curObj = nextObj
				improved = true
				if deltaTau <= 1e-10 && deltaB <= 1e-10 {
					return math.Exp(-tau), b, nil
				}
				break
			}
			alpha *= 0.5
		}
		if !improved {
			break
		}
	}

	temp := math.Exp(-tau)
	if temp < minCalTemperature {
		temp = minCalTemperature
	}
	if temp > maxCalTemperature {
		temp = maxCalTemperature
	}
	if mode == CalibrationModeTemperature {
		b = 0.0
	}
	return temp, b, nil
}

// TrainModelV2 runs deterministic L2-regularized logistic fitting with strictly
// root-disjoint cross-validation, nested fold-calibrated CV evaluation (Brier, ECE,
// LogLoss), and final out-of-fold Platt/temperature calibration.
func TrainModelV2(examples []TrainingExample, cfg TrainConfig) (TrainResult, error) {
	cfg, err := normalizeTrainConfig(cfg)
	if err != nil {
		return TrainResult{}, err
	}
	n := len(examples)
	if n < 4 {
		return TrainResult{}, errors.New("rework v2 train: need at least 4 examples")
	}

	xs := make([]FeaturesV2, n)
	labels := make([]bool, n)
	ws := make([]float64, n)
	var totalW, posW float64
	positives := 0

	for i, ex := range examples {
		if strings.TrimSpace(ex.RootID) == "" {
			return TrainResult{}, fmt.Errorf("rework v2 train: example[%d] missing RootID", i)
		}
		if ex.Features.Abstain || !hasValidPreClaimInput(ex.Features) {
			return TrainResult{}, fmt.Errorf("rework v2 train: example[%d] has invalid or abstained pre-claim features", i)
		}
		wi := ex.Weight
		if wi == 0 {
			wi = 1.0
		}
		if isInvalidFloat(wi) || wi <= 0 {
			return TrainResult{}, fmt.Errorf("rework v2 train: example[%d] invalid weight %v", i, wi)
		}
		xs[i] = ExtractV2(ex.Features)
		labels[i] = ex.Rework
		ws[i] = wi
		totalW += wi
		if ex.Rework {
			positives++
			posW += wi
		}
	}
	if positives == 0 || positives == n {
		return TrainResult{}, errors.New("rework v2 train: dataset must contain both positive and negative outcomes")
	}

	var folds [][]int
	var foldRoots [][]string
	if len(cfg.FixedFolds) > 0 {
		if len(cfg.FixedFolds) < 2 {
			return TrainResult{}, errors.New("rework v2 cv: fixed_folds must have at least 2 folds")
		}
		for f, idxs := range cfg.FixedFolds {
			if len(idxs) == 0 {
				return TrainResult{}, fmt.Errorf("rework v2 cv: fixed fold %d is empty", f)
			}
		}
		if err := verifyRootDisjointFolds(examples, cfg.FixedFolds); err != nil {
			return TrainResult{}, err
		}
		folds = make([][]int, len(cfg.FixedFolds))
		for f, idxs := range cfg.FixedFolds {
			folds[f] = append([]int(nil), idxs...)
			sort.Ints(folds[f])
		}
		foldRoots = foldRootsFromIndices(examples, folds)
	} else {
		folds, foldRoots, err = BuildRootDisjointFolds(examples, cfg.CVFolds)
		if err != nil {
			return TrainResult{}, err
		}
		if err := verifyRootDisjointFolds(examples, folds); err != nil {
			return TrainResult{}, err
		}
	}

	uniqueRootSet := make(map[string]struct{})
	for _, roots := range foldRoots {
		for _, r := range roots {
			uniqueRootSet[r] = struct{}{}
		}
	}

	// Stage 1 & 2: Strictly nested root-disjoint CV.
	//
	// For each outer held-out fold f (validation fold A):
	//   1) Fit outer model strictly on O_f = all samples outside folds[f] -> raw OOF logits for A.
	//   2) Fit calibration (tempK, biasK) strictly on inner out-of-fold logits computed
	//      entirely inside O_f (excluding BOTH A and each inner fold), so labels in A NEVER
	//      influence inner logits, calibration parameters, or calibrated predictions on A.
	//
	// Global OOF logits are retained ONLY for Stage 3 final deployment calibration.
	oofLogits := make([]float64, n)
	oofRawProbs := make([]float64, n)
	oofCalProbs := make([]float64, n)
	k := len(folds)
	foldResults := make([]FoldResult, k)

	for f := 0; f < k; f++ {
		valSet := make([]bool, n)
		for _, idx := range folds[f] {
			valSet[idx] = true
		}

		outerTrainIdx := make([]int, 0, n-len(folds[f]))
		trainX := make([]FeaturesV2, 0, n-len(folds[f]))
		trainY := make([]bool, 0, n-len(folds[f]))
		trainW := make([]float64, 0, n-len(folds[f]))
		trainPos := 0
		for i := 0; i < n; i++ {
			if valSet[i] {
				continue
			}
			outerTrainIdx = append(outerTrainIdx, i)
			trainX = append(trainX, xs[i])
			trainY = append(trainY, labels[i])
			trainW = append(trainW, ws[i])
			if labels[i] {
				trainPos++
			}
		}

		outerWeights, _, _, fitErr := FitL2Logistic(trainX, trainY, trainW, cfg.L2Lambda, cfg.MaxIter, cfg.Tolerance)
		if fitErr != nil {
			return TrainResult{}, fmt.Errorf("rework v2 train: outer fold %d fit failed: %w", f, fitErr)
		}

		tempK, biasK, calErr := fitNestedOuterFoldCalibration(examples, xs, labels, ws, folds, f, outerTrainIdx, cfg)
		if calErr != nil {
			return TrainResult{}, fmt.Errorf("rework v2 train: outer fold %d nested calibration failed: %w", f, calErr)
		}

		valRaw := make([]float64, len(folds[f]))
		valCal := make([]float64, len(folds[f]))
		valY := make([]bool, len(folds[f]))
		valW := make([]float64, len(folds[f]))
		valPos := 0
		for j, idx := range folds[f] {
			z := dotV2(outerWeights, xs[idx])
			pRaw := sigmoid(z)
			pCal := sigmoid((z / tempK) + biasK)
			oofLogits[idx] = z
			oofRawProbs[idx] = pRaw
			oofCalProbs[idx] = pCal
			valRaw[j] = pRaw
			valCal[j] = pCal
			valY[j] = labels[idx]
			valW[j] = ws[idx]
			if labels[idx] {
				valPos++
			}
		}
		foldRawMetrics, err := EvaluateCalibration(valRaw, valY, valW, cfg.ECEBins)
		if err != nil {
			return TrainResult{}, err
		}
		foldCalMetrics, err := EvaluateCalibration(valCal, valY, valW, cfg.ECEBins)
		if err != nil {
			return TrainResult{}, err
		}

		foldResults[f] = FoldResult{
			ValidationRoots: foldRoots[f],
			Metrics:         foldCalMetrics,
			RawMetrics:      foldRawMetrics,
			Temperature:     tempK,
			CalibrationBias: biasK,
			FoldIndex:       f,
			TrainSamples:    len(outerTrainIdx),
			ValSamples:      len(folds[f]),
			TrainPositives:  trainPos,
			ValPositives:    valPos,
		}
	}

	rawOOFMetrics, err := EvaluateCalibration(oofRawProbs, labels, ws, cfg.ECEBins)
	if err != nil {
		return TrainResult{}, err
	}

	cvMetrics, err := EvaluateCalibration(oofCalProbs, labels, ws, cfg.ECEBins)
	if err != nil {
		return TrainResult{}, err
	}

	// Stage 3: Fit final L2 weights on full dataset and calibrate on global OOF logits.
	finalW, iters, converged, err := FitL2Logistic(xs, labels, ws, cfg.L2Lambda, cfg.MaxIter, cfg.Tolerance)
	if err != nil {
		return TrainResult{}, err
	}
	finalTemp, finalBias, err := FitCalibration(oofLogits, labels, ws, cfg.CalibrationMode)
	if err != nil {
		return TrainResult{}, err
	}

	var roundedW FeaturesV2
	for j := 0; j < FeatureCountV2; j++ {
		roundedW[j] = round6(finalW[j])
	}
	model := ModelV2{
		Weights:         roundedW,
		Temperature:     round6(finalTemp),
		CalibrationBias: round6(finalBias),
		BaseRate:        round6(clampProb(posW / totalW)),
		PriorScale:      round6(cfg.PriorScale),
		ChecklistBPS:    cfg.ChecklistBPS,
		EffortBPS:       cfg.EffortBPS,
		Samples:         n,
		Revisions:       positives,
		SchemaVersion:   SchemaVersionV2,
	}
	if err := model.Validate(); err != nil {
		return TrainResult{}, err
	}
	digest, err := ModelV2Digest(model)
	if err != nil {
		return TrainResult{}, err
	}

	trainProbs := make([]float64, n)
	for i := 0; i < n; i++ {
		p, _, _, _ := model.CalibratedProbability(xs[i], StarterPrior{})
		trainProbs[i] = p
	}
	trainMetrics, err := EvaluateCalibration(trainProbs, labels, ws, cfg.ECEBins)
	if err != nil {
		return TrainResult{}, err
	}

	return TrainResult{
		ModelSHA256:        digest,
		Folds:              foldResults,
		CalibratedOOFProbs: oofCalProbs,
		RawOOFProbs:        oofRawProbs,
		Model:              model,
		RawOOFMetrics:      rawOOFMetrics,
		CVMetrics:          cvMetrics,
		TrainMetrics:       trainMetrics,
		UniqueRoots:        len(uniqueRootSet),
		Iterations:         iters,
		Converged:          converged,
	}, nil
}

// fitNestedOuterFoldCalibration computes inner out-of-fold logits strictly within the
// outer training set O_f (never using any example or label from outer validation fold
// folds[outerFold]), and fits Platt/temperature calibration on those inner OOF logits.
func fitNestedOuterFoldCalibration(
	examples []TrainingExample,
	xs []FeaturesV2,
	labels []bool,
	ws []float64,
	outerFolds [][]int,
	outerFold int,
	outerTrainIdx []int,
	cfg TrainConfig,
) (float64, float64, error) {
	k := len(outerFolds)
	var innerFolds [][]int
	if k >= 3 {
		innerFolds = make([][]int, 0, k-1)
		for g := 0; g < k; g++ {
			if g == outerFold {
				continue
			}
			innerFolds = append(innerFolds, outerFolds[g])
		}
	} else {
		// When only 2 outer folds exist, partition O_f internally if it has >=2 unique roots.
		outerEx := make([]TrainingExample, len(outerTrainIdx))
		rootSet := make(map[string]struct{})
		for j, globalIdx := range outerTrainIdx {
			outerEx[j] = examples[globalIdx]
			rootSet[strings.TrimSpace(examples[globalIdx].RootID)] = struct{}{}
		}
		if len(rootSet) < 2 {
			// Single-root outer training set cannot form root-disjoint inner folds; fail safe
			// with identity calibration (no outer label leakage and no in-sample overfit).
			return 1.0, 0.0, nil
		}
		innerReq := cfg.CVFolds
		if innerReq > len(rootSet) {
			innerReq = len(rootSet)
		}
		if innerReq < 2 {
			innerReq = 2
		}
		localInner, _, err := BuildRootDisjointFolds(outerEx, innerReq)
		if err != nil {
			return 1.0, 0.0, err
		}
		innerFolds = make([][]int, len(localInner))
		for g, localIdxs := range localInner {
			innerFolds[g] = make([]int, len(localIdxs))
			for j, li := range localIdxs {
				innerFolds[g][j] = outerTrainIdx[li]
			}
		}
	}

	outerTrainMask := make([]bool, len(xs))
	for _, idx := range outerTrainIdx {
		outerTrainMask[idx] = true
	}

	innerOOFLogits := make([]float64, 0, len(outerTrainIdx))
	innerOOFLabels := make([]bool, 0, len(outerTrainIdx))
	innerOOFWeights := make([]float64, 0, len(outerTrainIdx))

	for g, innerVal := range innerFolds {
		innerValMask := make([]bool, len(xs))
		for _, idx := range innerVal {
			innerValMask[idx] = true
		}
		inX := make([]FeaturesV2, 0, len(outerTrainIdx)-len(innerVal))
		inY := make([]bool, 0, len(outerTrainIdx)-len(innerVal))
		inW := make([]float64, 0, len(outerTrainIdx)-len(innerVal))
		for _, idx := range outerTrainIdx {
			if !outerTrainMask[idx] || innerValMask[idx] {
				continue
			}
			inX = append(inX, xs[idx])
			inY = append(inY, labels[idx])
			inW = append(inW, ws[idx])
		}
		innerWeights, _, _, fitErr := FitL2Logistic(inX, inY, inW, cfg.L2Lambda, cfg.MaxIter, cfg.Tolerance)
		if fitErr != nil {
			return 1.0, 0.0, fmt.Errorf("inner fold %d fit: %w", g, fitErr)
		}
		for _, idx := range innerVal {
			innerOOFLogits = append(innerOOFLogits, dotV2(innerWeights, xs[idx]))
			innerOOFLabels = append(innerOOFLabels, labels[idx])
			innerOOFWeights = append(innerOOFWeights, ws[idx])
		}
	}
	return FitCalibration(innerOOFLogits, innerOOFLabels, innerOOFWeights, cfg.CalibrationMode)
}

func foldRootsFromIndices(examples []TrainingExample, folds [][]int) [][]string {
	foldRoots := make([][]string, len(folds))
	for f, idxs := range folds {
		seen := make(map[string]struct{})
		var roots []string
		for _, idx := range idxs {
			rid := strings.TrimSpace(examples[idx].RootID)
			if _, ok := seen[rid]; !ok {
				seen[rid] = struct{}{}
				roots = append(roots, rid)
			}
		}
		sort.Strings(roots)
		foldRoots[f] = roots
	}
	return foldRoots
}

func verifyRootDisjointFolds(examples []TrainingExample, folds [][]int) error {
	seenRootFold := make(map[string]int)
	seenIdx := make([]bool, len(examples))
	for f, idxs := range folds {
		for _, idx := range idxs {
			if idx < 0 || idx >= len(examples) || seenIdx[idx] {
				return fmt.Errorf("rework v2 cv: invalid or duplicate sample index %d", idx)
			}
			seenIdx[idx] = true
			rid := strings.TrimSpace(examples[idx].RootID)
			if prev, ok := seenRootFold[rid]; ok && prev != f {
				return fmt.Errorf("rework v2 cv: root %q spans folds %d and %d", rid, prev, f)
			}
			seenRootFold[rid] = f
		}
	}
	for i, ok := range seenIdx {
		if !ok {
			return fmt.Errorf("rework v2 cv: sample %d unassigned", i)
		}
	}
	return nil
}

func softplus(z float64) float64 {
	if z > 0 {
		return z + math.Log1p(math.Exp(-z))
	}
	return math.Log1p(math.Exp(z))
}

func round6(v float64) float64 {
	r := math.Round(v*1e6) / 1e6
	if r == 0 {
		return 0
	}
	return r
}

func maxAbsSlice(xs []float64) float64 {
	m := 0.0
	for _, x := range xs {
		if a := math.Abs(x); a > m {
			m = a
		}
	}
	return m
}

// solveSPD17 solves A*x = b for symmetric positive-definite A via Cholesky factorization.
func solveSPD17(a [FeatureCountV2][FeatureCountV2]float64, b [FeatureCountV2]float64) ([FeatureCountV2]float64, bool) {
	var l [FeatureCountV2][FeatureCountV2]float64
	var x [FeatureCountV2]float64

	for i := 0; i < FeatureCountV2; i++ {
		for j := 0; j <= i; j++ {
			sum := a[i][j]
			for k := 0; k < j; k++ {
				sum -= l[i][k] * l[j][k]
			}
			if i == j {
				if sum <= 1e-15 || isInvalidFloat(sum) {
					return x, false
				}
				l[i][j] = math.Sqrt(sum)
			} else {
				l[i][j] = sum / l[j][j]
			}
		}
	}

	var y [FeatureCountV2]float64
	for i := 0; i < FeatureCountV2; i++ {
		sum := b[i]
		for k := 0; k < i; k++ {
			sum -= l[i][k] * y[k]
		}
		y[i] = sum / l[i][i]
	}

	for i := FeatureCountV2 - 1; i >= 0; i-- {
		sum := y[i]
		for k := i + 1; k < FeatureCountV2; k++ {
			sum -= l[k][i] * x[k]
		}
		x[i] = sum / l[i][i]
		if isInvalidFloat(x[i]) {
			return x, false
		}
	}
	return x, true
}
