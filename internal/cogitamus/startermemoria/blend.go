package startermemoria

import (
	"math"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria/internal/starterf5"
)

// ClampPriorWeight normalizes a caller-provided weight into [MinPriorWeight, MaxPriorWeight].
// Zero or non-finite values resolve to DefaultPriorWeight (12.0).
func ClampPriorWeight(w float64) float64 {
	return starterf5.ClampPriorWeight(w)
}

func normalizeConfig(cfg BlendConfig) BlendConfig {
	out := starterf5.NormalizeBlendConfig(
		cfg.PriorWeight, int64(cfg.MaxAge),
		cfg.ShiftTVThreshold, cfg.ShiftKLThreshold,
		cfg.ShiftDecayRate, cfg.ShiftConfidenceHalfLife, cfg.TieEpsilon,
	)
	cfg.PriorWeight = out.PriorWeight
	cfg.MaxAge = time.Duration(out.MaxAgeNs)
	cfg.ShiftTVThreshold = out.ShiftTvThreshold
	cfg.ShiftKLThreshold = out.ShiftKlThreshold
	cfg.ShiftDecayRate = out.ShiftDecayRate
	cfg.ShiftConfidenceHalfLife = out.ShiftConfidenceHalfLife
	cfg.TieEpsilon = out.TieEpsilon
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
	res.LocalTakeoverDecay = starterf5.ComputeTakeoverDecay(wEff, nLocal)

	var candidateBlended []float64
	tied := false
	if schemaOK {
		candidateBlended = mixPriorAndLocal(starterRow, cleanLocal, wEff, nLocal)
		tied = CheckTie(starterRow, cfg.TieEpsilon) || CheckTie(candidateBlended, cfg.TieEpsilon)
	}

	shiftBps := starterf5.ComputeShiftBps(shiftGuard)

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
	return int(starterf5.FloorLocalEvidence(nLocal))
}

func expectedClasses(spec SpecialistID) (int, bool) {
	if len(spec) > 32 || !utf8.ValidString(string(spec)) {
		return 0, false
	}
	n := int(starterf5.ExpectedClasses(string(spec)))
	return n, n > 0
}

func summarizeLocal(spec SpecialistID, localCounts []float64) (clean []float64, total float64, probs []float64, valid bool) {
	if len(spec) > 32 || !utf8.ValidString(string(spec)) || len(localCounts) > 16 {
		return nil, 0, nil, false
	}
	out := starterf5.SummarizeLocal(string(spec), localCounts)
	if !out.Valid {
		return nil, 0, nil, false
	}
	if len(out.Clean) == 0 {
		out.Clean = nil
	}
	if len(out.Probs) == 0 {
		out.Probs = nil
	}
	return out.Clean, out.Total, out.Probs, true
}

func mixPriorAndLocal(starter []float64, localCounts []float64, wEff, nLocal float64) []float64 {
	return starterf5.MixPriorAndLocal(starter, localCounts, wEff, nLocal)
}

// ComputeDivergence computes Total Variation distance TV(local || prior) in [0, 1]
// and KL divergence KL(local || prior) >= 0.
func ComputeDivergence(localProbs, priorProbs []float64) (tv, kl float64) {
	if len(localProbs) == 0 || len(localProbs) != len(priorProbs) {
		return 0, 0
	}
	if len(localProbs) <= 16 {
		tv = starterf5.ComputeTvDistance(localProbs, priorProbs)
	} else {
		var sumAbs float64
		for i, q := range localProbs {
			sumAbs += math.Abs(q - priorProbs[i])
		}
		tv = 0.5 * sumAbs
	}
	for i, q := range localProbs {
		p := priorProbs[i]
		if q > 0 && p > 0 {
			kl += q * math.Log(q/p)
		}
	}
	if kl < 0 {
		kl = 0
	}
	return tv, kl
}

func computeShiftGuard(tv, kl, nLocal float64, cfg BlendConfig) float64 {
	expArg := starterf5.ComputeShiftExponent(
		tv, kl, nLocal,
		cfg.ShiftTVThreshold, cfg.ShiftKLThreshold,
		cfg.ShiftDecayRate, cfg.ShiftConfidenceHalfLife,
	)
	if expArg <= 0 {
		return 1.0
	}
	return starterf5.ClampUnitFloat(math.Exp(-expArg))
}

// FitAdditiveSoftmaxDuration fits a 9x3 additive-softmax duration probability
// table from empirical counts in the 3x3 context grid (a in [0..2], b in [0..2]).
func FitAdditiveSoftmaxDuration(counts [DurationContexts][DurationClasses]float64) [DurationContexts][DurationClasses]float64 {
	flat := make([]float64, 0, DurationContexts*DurationClasses)
	for ctx := 0; ctx < DurationContexts; ctx++ {
		flat = append(flat, counts[ctx][:]...)
	}
	scaled := starterf5.ScaleDurationCounts(flat)
	for ctx := 0; ctx < DurationContexts; ctx++ {
		copy(counts[ctx][:], scaled[ctx*DurationClasses:(ctx+1)*DurationClasses])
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
