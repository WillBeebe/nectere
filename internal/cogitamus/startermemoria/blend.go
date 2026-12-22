package startermemoria

import (
	"math"
)

// ClampPriorWeight normalizes a caller-provided weight into [MinPriorWeight, MaxPriorWeight].
// Zero or non-finite values resolve to DefaultPriorWeight (12.0).
func ClampPriorWeight(w float64) float64 {
	if w == 0 || math.IsNaN(w) || math.IsInf(w, 0) {
		return DefaultPriorWeight
	}
	if w < MinPriorWeight {
		return MinPriorWeight
	}
	if w > MaxPriorWeight {
		return MaxPriorWeight
	}
	return w
}

func normalizeConfig(cfg BlendConfig) BlendConfig {
	def := DefaultBlendConfig()
	cfg.PriorWeight = ClampPriorWeight(cfg.PriorWeight)
	if cfg.MaxAge == 0 {
		cfg.MaxAge = def.MaxAge
	}
	if cfg.ShiftTVThreshold <= 0 || math.IsNaN(cfg.ShiftTVThreshold) || math.IsInf(cfg.ShiftTVThreshold, 0) {
		cfg.ShiftTVThreshold = def.ShiftTVThreshold
	}
	if cfg.ShiftKLThreshold <= 0 || math.IsNaN(cfg.ShiftKLThreshold) || math.IsInf(cfg.ShiftKLThreshold, 0) {
		cfg.ShiftKLThreshold = def.ShiftKLThreshold
	}
	if cfg.ShiftDecayRate <= 0 || math.IsNaN(cfg.ShiftDecayRate) || math.IsInf(cfg.ShiftDecayRate, 0) {
		cfg.ShiftDecayRate = def.ShiftDecayRate
	}
	if cfg.ShiftConfidenceHalfLife <= 0 || math.IsNaN(cfg.ShiftConfidenceHalfLife) || math.IsInf(cfg.ShiftConfidenceHalfLife, 0) {
		cfg.ShiftConfidenceHalfLife = def.ShiftConfidenceHalfLife
	}
	if cfg.TieEpsilon <= 0 || math.IsNaN(cfg.TieEpsilon) || math.IsInf(cfg.TieEpsilon, 0) {
		cfg.TieEpsilon = def.TieEpsilon
	}
	return cfg
}

// BlendPosterior blends a verified StarterBundle prior with local empirical counts.
//
// Invariants:
//   - LocalEvidenceCount reflects ONLY real local observations and is NEVER inflated
//     by PriorWeight or EffectivePriorWeight.
//   - All validity checks run fail-closed through Fari starter_advisory_gate.
//   - Under regime shift, KL/TV shift-guard damping decays effective starter mass
//     exponentially as shifted local sample confidence grows.
func BlendPosterior(
	bundle *StarterBundle,
	spec SpecialistID,
	contextIdx int,
	localCounts []float64,
	env CompatEnv,
	nowUnix int64,
	cfg BlendConfig,
) BlendResult {
	cfg = normalizeConfig(cfg)

	cleanLocal, nLocal, localOnly, localValid := summarizeLocal(spec, localCounts)
	localEvCount := floorLocalEvidence(nLocal)

	res := BlendResult{
		Specialist:             spec,
		ContextIdx:             contextIdx,
		LocalEvidenceCount:     localEvCount,
		RequestedPriorWeight:   cfg.PriorWeight,
		ShiftGuardFactor:       1.0,
		LocalTakeoverDecay:     0,
		LocalOnlyProbabilities: localOnly,
		PredictionIndex:        -1,
		AdvisoryMode:           ModeAbstain,
	}

	digestOK := false
	schemaErr := error(ErrSchemaMismatch)
	var starterRow []float64
	rowOK := false
	schemaOK := false
	sourceTrusted := false
	envOK := false
	freshOK := false

	if bundle != nil {
		digestOK = bundle.VerifyDigest() && bundle.hasValidSignatureEncoding()
		schemaErr = bundle.ValidateSchema()
		if schemaErr == nil {
			starterRow, rowOK = bundle.Row(spec, contextIdx)
		}
		schemaOK = schemaErr == nil && rowOK && localValid

		prov := bundle.evaluateProvenance(cfg.Trust)
		if prov.DigestFailure {
			digestOK = false
		}
		sourceTrusted = prov.Trusted
		envOK = bundle.CompatEnv.Matches(env)
		freshOK = bundle.IsFresh(nowUnix, cfg.MaxAge)
	}

	var tv, kl float64
	shiftGuard := 1.0
	if len(starterRow) > 0 && len(cleanLocal) == len(starterRow) && nLocal > 0 && localValid {
		tv, kl = ComputeDivergence(localOnly, starterRow)
		shiftGuard = computeShiftGuard(tv, kl, nLocal, cfg)
	} else if len(starterRow) > 0 && len(cleanLocal) != 0 && len(cleanLocal) != len(starterRow) {
		schemaOK = false
	}

	res.TotalVariation = tv
	res.KLDivergence = kl
	res.ShiftGuardFactor = shiftGuard

	wEff := cfg.PriorWeight * shiftGuard
	takeoverDecay := 0.0
	if wEff+nLocal > 0 {
		takeoverDecay = wEff / (wEff + nLocal)
	}
	res.LocalTakeoverDecay = takeoverDecay

	var candidateBlended []float64
	tied := false
	if schemaOK {
		candidateBlended = mixPriorAndLocal(starterRow, cleanLocal, wEff, nLocal)
		tied = CheckTie(starterRow, cfg.TieEpsilon) || CheckTie(candidateBlended, cfg.TieEpsilon)
	}

	shiftBps := uint64(0)
	if shiftGuard < 1.0 {
		shiftBps = uint64(math.Round((1.0 - shiftGuard) * 10000.0))
	}

	gateIn := EvalStarterAdvisoryGateInput{
		DigestOk:      digestOK,
		SchemaOk:      schemaOK,
		SourceTrusted: sourceTrusted,
		EnvOk:         envOK,
		FreshOk:       freshOK,
		TiedPosterior: tied,
		ShiftBps:      shiftBps,
		LocalEvidence: uint64(max(0, localEvCount)),
	}
	gateDec, err := EvaluateAdvisoryGate(gateIn)
	if err != nil || !gateDec.Allow {
		res.Abstained = true
		res.AbstainReason = gateDec.AbstainReason
		if res.AbstainReason == AbstainNone {
			res.AbstainReason = AbstainDigestMismatch
		}
		res.AdvisoryMode = ModeAbstain
		res.UsedStarter = false
		res.EffectivePriorWeight = 0
		res.LocalTakeoverDecay = 0
		if len(localOnly) > 0 && localValid {
			res.Probabilities = make([]float64, len(localOnly))
			copy(res.Probabilities, localOnly)
			if !tied {
				idx, localTied := ArgMax(res.Probabilities, cfg.TieEpsilon)
				if !localTied {
					res.PredictionIndex = idx
				}
			}
		}
		return res
	}

	res.Abstained = false
	res.AbstainReason = AbstainNone
	res.AdvisoryMode = gateDec.AdvisoryMode
	res.UsedStarter = true
	res.EffectivePriorWeight = wEff
	res.StarterProbabilities = make([]float64, len(starterRow))
	copy(res.StarterProbabilities, starterRow)
	res.Probabilities = candidateBlended
	idx, _ := ArgMax(candidateBlended, cfg.TieEpsilon)
	res.PredictionIndex = idx
	return res
}

func floorLocalEvidence(nLocal float64) int {
	if nLocal <= 0 || math.IsNaN(nLocal) || math.IsInf(nLocal, 0) {
		return 0
	}
	f := math.Floor(nLocal)
	if f >= float64(math.MaxInt) {
		return 0
	}
	return int(f)
}

func expectedClasses(spec SpecialistID) (int, bool) {
	switch spec {
	case SpecialistDuration:
		return DurationClasses, true
	case SpecialistReworkRisk:
		return ReworkRiskClasses, true
	case SpecialistEligibilityWake:
		return EligibilityWakeClasses, true
	case SpecialistTaperCache:
		return TaperCacheClasses, true
	default:
		return 0, false
	}
}

func summarizeLocal(spec SpecialistID, localCounts []float64) (clean []float64, total float64, probs []float64, valid bool) {
	wantClasses, specOK := expectedClasses(spec)
	if !specOK {
		return nil, 0, nil, false
	}
	if len(localCounts) == 0 {
		return nil, 0, nil, true
	}
	if len(localCounts) != wantClasses {
		return nil, 0, nil, false
	}
	clean = make([]float64, len(localCounts))
	for i, c := range localCounts {
		if math.IsNaN(c) || math.IsInf(c, 0) || c < 0 {
			return nil, 0, nil, false
		}
		if c > 0 {
			clean[i] = c
			total += c
			if math.IsNaN(total) || math.IsInf(total, 0) || total >= float64(math.MaxInt) {
				return nil, 0, nil, false
			}
		}
	}
	if total <= 0 {
		return clean, 0, nil, true
	}
	probs = make([]float64, len(clean))
	var probSum float64
	for i, c := range clean {
		p := c / total
		if math.IsNaN(p) || math.IsInf(p, 0) {
			return nil, 0, nil, false
		}
		probs[i] = p
		probSum += p
	}
	if math.IsNaN(probSum) || math.IsInf(probSum, 0) || math.Abs(probSum-1.0) > rowSumEps {
		return nil, 0, nil, false
	}
	return clean, total, probs, true
}

func mixPriorAndLocal(starter []float64, localCounts []float64, wEff, nLocal float64) []float64 {
	out := make([]float64, len(starter))
	denom := wEff + nLocal
	if denom <= 0 {
		copy(out, starter)
		return out
	}
	for i, p := range starter {
		var loc float64
		if i < len(localCounts) {
			loc = localCounts[i]
		}
		out[i] = (loc + wEff*p) / denom
	}
	return out
}

// ComputeDivergence computes Total Variation distance TV(local || prior) in [0, 1]
// and KL divergence KL(local || prior) >= 0.
func ComputeDivergence(localProbs, priorProbs []float64) (tv, kl float64) {
	if len(localProbs) == 0 || len(localProbs) != len(priorProbs) {
		return 0, 0
	}
	var sumAbs float64
	for i, q := range localProbs {
		p := priorProbs[i]
		sumAbs += math.Abs(q - p)
		if q > 0 && p > 0 {
			kl += q * math.Log(q/p)
		}
	}
	if kl < 0 {
		kl = 0
	}
	return 0.5 * sumAbs, kl
}

func computeShiftGuard(tv, kl, nLocal float64, cfg BlendConfig) float64 {
	if nLocal <= 0 {
		return 1.0
	}
	excess := 0.0
	if tv > cfg.ShiftTVThreshold {
		excess += tv - cfg.ShiftTVThreshold
	}
	if kl > cfg.ShiftKLThreshold {
		excess += kl - cfg.ShiftKLThreshold
	}
	if excess <= 0 {
		return 1.0
	}
	conf := nLocal / (nLocal + cfg.ShiftConfidenceHalfLife)
	guard := math.Exp(-cfg.ShiftDecayRate * conf * excess)
	if guard < 0 {
		return 0
	}
	if guard > 1 {
		return 1
	}
	return guard
}

// FitAdditiveSoftmaxDuration fits a 9x3 additive-softmax duration probability
// table from empirical counts in the 3x3 context grid (a in [0..2], b in [0..2]).
func FitAdditiveSoftmaxDuration(counts [DurationContexts][DurationClasses]float64) [DurationContexts][DurationClasses]float64 {
	// Cap effective total count mass at maxStableMass so fixed-step (lr=0.04)
	// gradient ascent stays strictly contractive (lr*H < 2) on large real-world
	// telemetry corpora without saturating softmax3 to {0, 1}, while staying
	// bit-for-bit identical on <=40-mass root-weighted benchmark corpora.
	const maxStableMass = 40.0
	var grandTotal float64
	for ctx := 0; ctx < DurationContexts; ctx++ {
		for k := 0; k < DurationClasses; k++ {
			v := counts[ctx][k]
			if v > 0 && !math.IsNaN(v) && !math.IsInf(v, 0) {
				grandTotal += v
			}
		}
	}
	if grandTotal > maxStableMass {
		scale := maxStableMass / grandTotal
		for ctx := 0; ctx < DurationContexts; ctx++ {
			for k := 0; k < DurationClasses; k++ {
				if counts[ctx][k] > 0 && !math.IsNaN(counts[ctx][k]) && !math.IsInf(counts[ctx][k], 0) {
					counts[ctx][k] *= scale
				} else {
					counts[ctx][k] = 0
				}
			}
		}
	}

	var rowEff [3][3]float64
	var colEff [3][3]float64
	var bias [3]float64

	const (
		steps = 600
		lr    = 0.04
		l2    = 1e-2
	)
	for step := 0; step < steps; step++ {
		var gRow [3][3]float64
		var gCol [3][3]float64
		var gBias [3]float64
		for a := 0; a < 3; a++ {
			for b := 0; b < 3; b++ {
				ctx := 3*a + b
				var total float64
				for k := 0; k < 3; k++ {
					if counts[ctx][k] > 0 {
						total += counts[ctx][k]
					}
				}
				if total <= 0 {
					continue
				}
				probs := softmax3(
					bias[0]+rowEff[a][0]+colEff[b][0],
					bias[1]+rowEff[a][1]+colEff[b][1],
					bias[2]+rowEff[a][2]+colEff[b][2],
				)
				for k := 0; k < 3; k++ {
					diff := counts[ctx][k] - total*probs[k]
					gBias[k] += diff
					gRow[a][k] += diff
					gCol[b][k] += diff
				}
			}
		}
		for k := 0; k < 3; k++ {
			bias[k] += lr * (gBias[k] - l2*bias[k])
			for i := 0; i < 3; i++ {
				rowEff[i][k] += lr * (gRow[i][k] - l2*rowEff[i][k])
				colEff[i][k] += lr * (gCol[i][k] - l2*colEff[i][k])
			}
		}
	}

	var out [DurationContexts][DurationClasses]float64
	for a := 0; a < 3; a++ {
		for b := 0; b < 3; b++ {
			ctx := 3*a + b
			out[ctx] = softmax3(
				bias[0]+rowEff[a][0]+colEff[b][0],
				bias[1]+rowEff[a][1]+colEff[b][1],
				bias[2]+rowEff[a][2]+colEff[b][2],
			)
		}
	}
	return out
}

func softmax3(l0, l1, l2 float64) [3]float64 {
	m := math.Max(l0, math.Max(l1, l2))
	e0 := math.Exp(l0 - m)
	e1 := math.Exp(l1 - m)
	e2 := math.Exp(l2 - m)
	s := e0 + e1 + e2
	return [3]float64{e0 / s, e1 / s, e2 / s}
}
