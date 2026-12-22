// Package paired scores verified paired Go repairs without any task execution.
// It consumes coding/score observations, ignoring all precomputed summaries.
package paired

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/WillBeebe/nectere/v2/cogitamus/forgetting"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
)

const (
	pairs   = 50
	block   = 10
	horizon = 3600
)

type row struct {
	Pair                                           int
	Case, Arm                                      string
	Completed, FirstPass                           *bool
	Prior, Reworks, InfraRetries                   *int
	Generations, SignedChecks                      int
	FailedTests, EffortRequests, Lowered, Switches int
	Predicted                                      []float64
	Wall, Worker                                   float64
	ReworkDecision                                 *struct{ Flag, Check, Effort bool }
	AdaptiveDecision                               *adaptive
}

type adaptive struct {
	Lane, Mode                            string
	Checks, RiskPPM, FourBPS, AdaptiveBPS int
}

func (a adaptive) valid() bool {
	switch a.Mode {
	case "guard", "economize", "review", "steady":
		return (a.Lane == "ordinary" || a.Lane == "guarded") &&
			a.Checks >= 0 && a.Checks <= forgetting.Window &&
			a.RiskPPM >= 0 && a.RiskPPM <= 1_000_000 &&
			a.FourBPS >= 0 && a.FourBPS <= 10_000 &&
			a.AdaptiveBPS >= 0 && a.AdaptiveBPS <= 10_000
	}
	return false
}

func (x row) valid() bool {
	if x.Pair < 1 || x.Pair > pairs || strings.TrimSpace(x.Case) == "" ||
		x.Completed == nil || x.FirstPass == nil || x.Prior == nil || *x.Prior < 0 ||
		x.Reworks == nil || *x.Reworks < 0 || *x.Reworks > 2 || x.InfraRetries == nil || *x.InfraRetries < 0 ||
		x.Generations < 1 || *x.InfraRetries != x.Generations-1-*x.Reworks ||
		x.SignedChecks <= 0 || x.Wall <= 0 || x.Worker < 0 ||
		x.FailedTests < 0 || x.FailedTests > x.Generations || x.EffortRequests < 0 || x.Lowered < 0 || x.Switches < 0 ||
		*x.FirstPass != (*x.Completed && x.Generations == 1) ||
		(*x.Completed && (x.Worker <= 0 || x.Worker > x.Wall+1 || x.FailedTests >= x.Generations)) ||
		len(x.Predicted) != 3 {
		return false
	}
	var sum float64
	for _, p := range x.Predicted {
		if p < 0 || p > 1 {
			return false
		}
		sum += p
	}
	return math.Abs(1-sum) <= 2e-6
}

type pair struct{ f, a *row }

// Analyze scores all 50 assigned pairs, preserving failed starts. If cases is
// non-nil, each case ID must also match the supplied launch manifest in order.
// A positive SignedChecks count is a receipt from the upstream verifier.
// This function does not authenticate signatures from aggregate records.
func Analyze(results, cases []byte) (Report, error) {
	var data struct{ Observations []row }
	if err := json.Unmarshal(results, &data); err != nil {
		return Report{}, err
	}
	if n := len(data.Observations); n != 2*pairs {
		return Report{}, fmt.Errorf("need %d verified assignments, got %d", 2*pairs, n)
	}
	var plan []struct{ ID string }
	if cases != nil {
		if err := json.Unmarshal(cases, &plan); err != nil {
			return Report{}, err
		}
		if len(plan) != pairs {
			return Report{}, fmt.Errorf("expected %d planned cases", pairs)
		}
	}
	var slots [pairs]pair
	for i := range data.Observations {
		x := &data.Observations[i]
		if !x.valid() {
			return Report{}, fmt.Errorf("observation %d invalid or unverified", i+1)
		}
		p := &slots[x.Pair-1]
		switch {
		case x.Arm == experience.ForecastArm && p.f == nil:
			p.f = x
		case x.Arm == experience.AssistArm && p.a == nil:
			p.a = x
		default:
			return Report{}, fmt.Errorf("duplicate or unknown arm at pair %d", x.Pair)
		}
	}
	seen := map[string]bool{}
	active := data.Observations[0].AdaptiveDecision != nil
	for i, p := range slots {
		if p.f == nil || p.a == nil || p.f.Case != p.a.Case || *p.f.Prior != *p.a.Prior ||
			seen[p.f.Case] || (cases != nil && plan[i].ID != p.f.Case) {
			return Report{}, fmt.Errorf("unmatched, reused or unplanned case at pair %d", i+1)
		}
		for j, v := range p.f.Predicted {
			if p.a.Predicted[j] != v {
				return Report{}, fmt.Errorf("unmatched duration prior at pair %d", i+1)
			}
		}
		if active != (p.f.AdaptiveDecision != nil) || active != (p.a.AdaptiveDecision != nil) {
			return Report{}, fmt.Errorf("partial adaptive receipts at pair %d", i+1)
		}
		if active && (!p.f.AdaptiveDecision.valid() || *p.f.AdaptiveDecision != *p.a.AdaptiveDecision || p.f.ReworkDecision == nil || p.a.ReworkDecision == nil) {
			return Report{}, fmt.Errorf("missing or inconsistent decision at pair %d", i+1)
		}
		seen[p.f.Case] = true
	}
	r := Report{Assignments: 2 * pairs, HorizonSeconds: horizon, PlanChecked: cases != nil, Adaptive: active, Overall: compare(slots[:])}
	for i := range r.Batches {
		r.Batches[i] = compare(slots[i*block : (i+1)*block])
	}
	return r, nil
}
