package startermemoria

import (
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria/internal/starterf5"
)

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
	if len(s) > 64 || !utf8.ValidString(s) {
		return AbstainDigestMismatch
	}
	return AbstainReason(starterf5.ParseAbstainReason(s))
}

func parseAdvisoryMode(s string) AdvisoryMode {
	if len(s) > 64 || !utf8.ValidString(s) {
		return ModeAbstain
	}
	return AdvisoryMode(starterf5.ParseAdvisoryMode(s))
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
	if len(probs) == 0 || len(probs) > 16 {
		return -1, true
	}
	out := starterf5.ArgMax(probs, eps)
	return int(out.Idx), out.Tied
}
