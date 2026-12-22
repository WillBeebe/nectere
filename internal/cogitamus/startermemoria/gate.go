package startermemoria

import "math"

// AdvisoryGateDecision represents the fail-closed outcome of the compiled
// Fari 2 starter_advisory_gate policy.
type AdvisoryGateDecision struct {
	Allow         bool
	AbstainReason AbstainReason
	AdvisoryMode  AdvisoryMode
	RawResult     EvalStarterAdvisoryGateResult
}

// EvaluateAdvisoryGate runs the compiled Fari 2 starter_advisory_gate decision
// and enforces fail-closed fallback if an error or unexpected token occurs.
func EvaluateAdvisoryGate(in EvalStarterAdvisoryGateInput) (AdvisoryGateDecision, error) {
	res, err := EvalStarterAdvisoryGate(in)
	if err != nil {
		return AdvisoryGateDecision{
			Allow:         false,
			AbstainReason: AbstainDigestMismatch,
			AdvisoryMode:  ModeAbstain,
			RawResult:     res,
		}, err
	}

	reason := parseAbstainReason(res.AbstainReason)
	mode := parseAdvisoryMode(res.AdvisoryMode)
	allow := res.Allow == "true" && reason == AbstainNone
	if !allow {
		if reason == AbstainNone {
			reason = AbstainDigestMismatch
		}
		mode = ModeAbstain
	}

	return AdvisoryGateDecision{
		Allow:         allow,
		AbstainReason: reason,
		AdvisoryMode:  mode,
		RawResult:     res,
	}, nil
}

func parseAbstainReason(s string) AbstainReason {
	switch s {
	case "none", "":
		return AbstainNone
	case string(AbstainDigestMismatch):
		return AbstainDigestMismatch
	case string(AbstainSchemaMismatch):
		return AbstainSchemaMismatch
	case string(AbstainUntrustedSource):
		return AbstainUntrustedSource
	case string(AbstainEnvMismatch):
		return AbstainEnvMismatch
	case string(AbstainExpiredOrStale):
		return AbstainExpiredOrStale
	case string(AbstainTiedPosterior):
		return AbstainTiedPosterior
	default:
		return AbstainDigestMismatch
	}
}

func parseAdvisoryMode(s string) AdvisoryMode {
	switch AdvisoryMode(s) {
	case ModeStarterActive, ModeShiftDamped, ModeLocalTakeover:
		return AdvisoryMode(s)
	default:
		return ModeAbstain
	}
}

// CheckTie reports whether probs has a top-2 probability gap within eps,
// or contains empty / non-finite entries (failing closed as tied).
func CheckTie(probs []float64, eps float64) bool {
	_, tied := ArgMax(probs, eps)
	return tied
}

// ArgMax returns the winning class index, or (-1, true) when empty, non-finite,
// or tied within eps.
func ArgMax(probs []float64, eps float64) (int, bool) {
	if len(probs) == 0 {
		return -1, true
	}
	if eps <= 0 || math.IsNaN(eps) || math.IsInf(eps, 0) {
		eps = TieEpsilon
	}
	bestIdx := -1
	top1 := math.Inf(-1)
	top2 := math.Inf(-1)
	for i, p := range probs {
		if math.IsNaN(p) || math.IsInf(p, 0) {
			return -1, true
		}
		if p > top1 {
			top2 = top1
			top1 = p
			bestIdx = i
		} else if p > top2 {
			top2 = p
		}
	}
	if len(probs) > 1 && top1-top2 <= eps {
		return -1, true
	}
	return bestIdx, false
}
