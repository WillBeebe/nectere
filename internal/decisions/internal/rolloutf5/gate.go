package rolloutf5

import "strconv"

// Canonical stage identifiers matching decisions.MemoriaRolloutStage.
const (
	StageOff        = "off"
	StageCanary5    = "canary_5"
	StageCanary25   = "canary_25"
	StageFull100    = "full_100"
	StageRolledBack = "rolled_back"
)

// Monitoring floor constants mirrored by the compiled Fari policy table.
const (
	MinElapsedSeconds int64 = 86400
	MinTreatedRoots         = 30
	MinHoldbackRoots        = 30
)

// Input carries the pre-validated stage transition facts for rollout_transition_policy.
// Its zero value fails closed (Allow=false).
type Input struct {
	CurrentStage      string
	RequestedStage    string
	AckOK             bool
	ReviewOK          bool
	NotFuture         bool
	SafetyOK          bool
	ElapsedSec        int64
	TreatedRoots      int
	HoldbackRoots     int
	HoldbackMonitored bool
	MetricsComplete   bool
	FinalApproval     bool
}

// Decision holds the fail-closed output of rollout_transition_policy.
type Decision struct {
	NextStage      string
	TargetPct      int
	MinHoldbackPct int
	Allow          bool
	Reason         string
}

func clampNonNeg64(v int64) uint64 {
	if v <= 0 {
		return 0
	}
	return uint64(v)
}

func clampNonNegInt(v int) uint64 {
	if v <= 0 {
		return 0
	}
	return uint64(v)
}

func parsePct(s string) (int, bool) {
	v, err := strconv.Atoi(s)
	if err != nil || v < 0 || v > 100 {
		return 0, false
	}
	return v, true
}

// Evaluate executes the compiled Fari rollout_transition_policy and fails closed
// on any runtime error, negative counter, or unexpected output token.
func Evaluate(in Input) Decision {
	res, err := EvalRolloutPolicyRolloutTransitionPolicy(EvalRolloutPolicyRolloutTransitionPolicyInput{
		CurrentStage:      in.CurrentStage,
		RequestedStage:    in.RequestedStage,
		AckOk:             in.AckOK,
		ReviewOk:          in.ReviewOK,
		NotFuture:         in.NotFuture,
		SafetyOk:          in.SafetyOK,
		ElapsedSec:        clampNonNeg64(in.ElapsedSec),
		TreatedRoots:      clampNonNegInt(in.TreatedRoots),
		HoldbackRoots:     clampNonNegInt(in.HoldbackRoots),
		HoldbackMonitored: in.HoldbackMonitored,
		MetricsComplete:   in.MetricsComplete,
		FinalApproval:     in.FinalApproval,
	})
	if err != nil {
		return Decision{NextStage: "none", Allow: false, Reason: "policy_eval_error"}
	}
	next := res.Next
	switch next {
	case StageCanary5, StageCanary25, StageFull100, "none":
	default:
		next = "none"
	}
	targetPct, okPct := parsePct(res.TargetPct)
	minHB, okHB := parsePct(res.MinHoldbackPct)
	reason := res.Basis
	if reason == "" {
		reason = "policy_eval_error"
	}
	allow := res.Allow == "true" && okPct && okHB && next != "none" && next == in.RequestedStage && targetPct+minHB <= 100
	return Decision{
		NextStage:      next,
		TargetPct:      targetPct,
		MinHoldbackPct: minHB,
		Allow:          allow,
		Reason:         reason,
	}
}

// NextStage queries the compiled Fari policy for the sole permitted next stage
// after current. Returns ("", false) for terminal or unknown stages.
func NextStage(current string) (string, bool) {
	d := Evaluate(Input{CurrentStage: current})
	if d.NextStage == "" || d.NextStage == "none" {
		return "", false
	}
	return d.NextStage, true
}
