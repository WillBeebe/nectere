package search

import (
	"errors"
	"math"

	"github.com/WillBeebe/nectere/v2/cogitamus/search/internal/rules"
)

// Outcomes records one independently assigned action per game and context.
// Slot zero is the fallback and slot one is the candidate.
type Outcomes struct {
	N, Won [2]int
}

func (o Outcomes) support() int { return min(o.N[0], o.N[1]) }
func (o Outcomes) delta() float64 {
	if o.support() == 0 {
		return 0
	}
	return float64(o.Won[1])/float64(o.N[1]) - float64(o.Won[0])/float64(o.N[0])
}

// Lesson encodes the trust experiment's provisional and retained states.
// Weight is the discovery uplift in millionths. A nonzero weight alone
// never authorizes overriding a fallback.
type Lesson struct {
	Weight   int
	Retained bool
}

// Publish validates one frozen peer rule on fresh randomized returns.
// Slot zero is the one-move fallback. A retained change=false rule explicitly
// selects that fallback. A rejected rule leaves the recipient undisturbed.
func Publish(change bool, counts [2]int, rewards [2]float64) (bool, error) {
	for i, n := range counts {
		if n < 0 || n > 1_000_000_000 || math.IsNaN(rewards[i]) || math.IsInf(rewards[i], 0) || n == 0 && rewards[i] != 0 {
			return false, errors.New("invalid peer returns")
		}
	}
	n := min(counts[0], counts[1])
	if n == 0 {
		return false, nil
	}
	delta := rewards[1]/float64(counts[1]) - rewards[0]/float64(counts[0])
	return rules.Publish(uint64(n), (delta > 0) == change, math.Abs(delta) >= .01)
}

// Screen evaluates the frozen checkers criteria on independent discovery
// and pruning panels. This heuristic must not consume final test outcomes.
func Screen(discovery, pruning Outcomes) (Lesson, error) {
	var pooled Outcomes
	for i := range 2 {
		for _, o := range []Outcomes{discovery, pruning} {
			if o.Won[i] < 0 || o.Won[i] > o.N[i] || o.N[i] > 1_000_000_000 {
				return Lesson{}, errors.New("invalid game counts")
			}
			pooled.N[i] += o.N[i]
			pooled.Won[i] += o.Won[i]
		}
	}
	uplift := discovery.delta()
	draft, err := rules.Draft(uint64(discovery.support()), uplift > 0)
	if err != nil || !draft {
		return Lesson{}, err
	}
	p := (float64(pooled.Won[0]) + float64(pooled.Won[1])) / (float64(pooled.N[0]) + float64(pooled.N[1]))
	se := math.Sqrt(p * (1 - p) * (1/float64(pooled.N[0]) + 1/float64(pooled.N[1])))
	keep, err := rules.Keep(uint64(pruning.support()), pruning.delta() > 0, pooled.delta() > 1.5*se)
	return Lesson{Weight: max(1, int(math.Round(uplift*1e6))), Retained: keep}, err
}

// Pairs counts opposite win indicators on matched openings, seats and opponents.
// Draws, stops and losses all count as non-wins for this particular protocol.
type Pairs struct{ Total, Gained, Lost int }

func (p Pairs) valid() bool {
	return p.Total > 0 && p.Total <= 1_000_000_000 && p.Gained >= 0 && p.Lost >= 0 && p.Lost <= p.Total && p.Gained <= p.Total-p.Lost
}
func (p Pairs) net() int     { return p.Gained - p.Lost }
func (p Pairs) changed() int { return p.Gained + p.Lost }

// Nominate screens an individual situation. Its evidence is distinct from
// the fresh whole-packet games passed to Adopt.
func (p Pairs) Nominate() (bool, error) {
	if !p.valid() {
		return false, errors.New("invalid discovery pairs")
	}
	return rules.Nominate(uint64(p.changed()), float64(p.net()) > math.Sqrt(float64(p.changed())))
}

// Adopt applies the whole-game retention trial's two independent opponent
// panels. The absolute 20-win loss guard was specified for 4,000 pairs each.
func Adopt(fixed, champion Pairs) (bool, error) {
	if !fixed.valid() || !champion.valid() || fixed.Total != 4000 || champion.Total != 4000 {
		return false, errors.New("expected 4,000 matched validation pairs per opponent")
	}
	margin := float64(fixed.net()+champion.net()) > math.Sqrt(float64(fixed.changed()+champion.changed()))
	return rules.Adopt(uint64(max(0, -fixed.net())), uint64(max(0, -champion.net())), margin)
}

// Interval is a signed effect with uncertainty bounds for the candidate minus
// a given control. Set the comparisons and adjust for multiplicity beforehand.
type Interval [2]float64

type Verdict string

const (
	Insufficient Verdict = "insufficient"
	Unresolved   Verdict = "unresolved"
	Supported    Verdict = "supported"
	Contradicted Verdict = "contradicted"
)

// Evaluate implements the replication rule: all required lower bounds must
// be positive. A single negative upper bound rules out a universal claim.
// Check domains separately before drawing any cross-domain conclusion.
func Evaluate(adequate bool, checks ...Interval) (Verdict, error) {
	all, negative := true, false
	for _, c := range checks {
		if !(c[0] <= c[1]) || math.IsInf(c[0], 0) || math.IsInf(c[1], 0) {
			return Insufficient, errors.New("invalid paired bounds")
		}
		all = all && c[0] > 0
		negative = negative || c[1] < 0
	}
	v, err := rules.Replicate(adequate && len(checks) > 0, negative, all)
	if err != nil {
		return Insufficient, err
	}
	switch v {
	case rules.VerdictInsufficient:
		return Insufficient, nil
	case rules.VerdictContradicted:
		return Contradicted, nil
	case rules.VerdictSupported:
		return Supported, nil
	default:
		return Unresolved, nil
	}
}
