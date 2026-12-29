package trialevalf5

// Verdict strings emitted by the compiled Fari promotion policy.
const (
	VerdictInsufficient      = "insufficient"
	VerdictReject            = "reject"
	VerdictEligibleForReview = "eligible_for_review"
)

// Input carries the pre-validated boolean predicates for trial_promotion_verdict.
// Its zero value fails closed to reject/non-eligible.
type Input struct {
	IntegrityOK        bool
	SafetyOK           bool
	HasGuardrailBreach bool
	SupportOK          bool
	PrimaryOK          bool
	GuardrailsOK       bool
	GovernanceOK       bool
	FixtureOnly        bool
}

// Decision holds the fail-closed output of trial_promotion_verdict.
type Decision struct {
	Verdict  string
	Eligible bool
	Reason   string
}

// Evaluate executes the compiled Fari trial_promotion_verdict policy and fails
// closed on any runtime error or unexpected token.
func Evaluate(in Input) Decision {
	res, err := EvalTrialVerdictTrialPromotionVerdict(EvalTrialVerdictTrialPromotionVerdictInput{
		IntegrityOk:        in.IntegrityOK,
		SafetyOk:           in.SafetyOK,
		HasGuardrailBreach: in.HasGuardrailBreach,
		SupportOk:          in.SupportOK,
		PrimaryOk:          in.PrimaryOK,
		GuardrailsOk:       in.GuardrailsOK,
		GovernanceOk:       in.GovernanceOK,
		FixtureOnly:        in.FixtureOnly,
	})
	if err != nil {
		return Decision{
			Verdict:  VerdictInsufficient,
			Eligible: false,
			Reason:   "policy_eval_error",
		}
	}
	verdict := res.Verdict
	switch verdict {
	case VerdictInsufficient, VerdictReject, VerdictEligibleForReview:
	default:
		verdict = VerdictInsufficient
	}
	reason := res.Basis
	if reason == "" {
		reason = "policy_eval_error"
	}
	eligible := res.Eligible == "true" && verdict == VerdictEligibleForReview
	return Decision{
		Verdict:  verdict,
		Eligible: eligible,
		Reason:   reason,
	}
}
