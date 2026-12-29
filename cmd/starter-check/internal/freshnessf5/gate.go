package freshnessf5

import "fmt"

// Decision represents the fail-closed verdict of the compiled Fari policy.
type Decision struct {
	Allow    bool
	Severity string
	Verdict  string
	Reason   string
}

// Input configures evaluation of starter_freshness_policy.
type Input struct {
	Mode          string
	DigestOK      bool
	SchemaOK      bool
	ProvenanceOK  bool
	EnvOK         bool
	FutureCreated bool
	FreshOK       bool
	RemainingSec  uint64
}

// Evaluate runs the compiled Fari starter_freshness_policy and fails closed on
// any error or unexpected token.
func Evaluate(in Input) Decision {
	res, err := EvalFreshnessStarterFreshnessPolicy(EvalFreshnessStarterFreshnessPolicyInput{
		Mode:          in.Mode,
		DigestOk:      in.DigestOK,
		SchemaOk:      in.SchemaOK,
		ProvenanceOk:  in.ProvenanceOK,
		EnvOk:         in.EnvOK,
		FutureCreated: in.FutureCreated,
		FreshOk:       in.FreshOK,
		RemainingSec:  in.RemainingSec,
	})
	if err != nil {
		return Decision{
			Allow:    false,
			Severity: "critical",
			Verdict:  failVerdictForMode(in.Mode),
			Reason:   "policy_eval_error",
		}
	}

	severity := res.Severity
	switch severity {
	case "ok", "warn", "escalate", "critical":
	default:
		severity = "critical"
	}

	verdict := res.Verdict
	switch verdict {
	case "allow", "warn", "block", "fail":
	default:
		verdict = failVerdictForMode(in.Mode)
	}

	reason := res.Basis
	if reason == "" {
		reason = "policy_eval_error"
	}

	allow := res.Allow == "true" && (verdict == "allow" || verdict == "warn")
	return Decision{
		Allow:    allow,
		Severity: severity,
		Verdict:  verdict,
		Reason:   reason,
	}
}

func failVerdictForMode(mode string) string {
	if mode == "release" {
		return "block"
	}
	return "fail"
}

// CheckReproducibleHeader verifies that the generated policy code carries a valid
// faric header; used in tests alongside farigen -check.
func ValidatePolicyConstants() error {
	res := Evaluate(Input{})
	if res.Allow {
		return fmt.Errorf("zero input unexpectedly allowed: %+v", res)
	}
	return nil
}
