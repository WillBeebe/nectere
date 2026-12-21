// Package draft applies a frozen eight-choice controller to an observed
// sequence of answer probes. It never calls a model or executes the answer.
package draft

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/WillBeebe/nectere/v2/cogitamus/draft/internal/policy"
)

var caps = [...]int{1024, 2048, 4096, 8192, 16384, 32768}

// Checkpoint contains only quantities available to the local reader at a
// milestone or earlier stop. Mark is an optional explicit answer, numbered 0..7.
type Checkpoint struct {
	P          []float64 `json:"p"`
	Tokens     int       `json:"n"`
	Active     bool      `json:"active"`
	Open       bool      `json:"open"`
	Mark       *int      `json:"mark"`
	Repetition float64   `json:"rep"`
}

type model struct {
	Mean, Scale, Bias []float64
	Weights           [][]float64
}

type config struct {
	History bool
	Models  map[int]model
	Prices  struct{ Price, Fee *float64 }
}

type Router struct{ c config }

// Load reads a named policy from the study's weights file, without outcomes.
// Callers are responsible for pinning the file to their chosen experiment.
func Load(weights []byte, name string) (*Router, error) {
	var file struct{ Policies map[string]config }
	if err := json.Unmarshal(weights, &file); err != nil {
		return nil, err
	}
	c, ok := file.Policies[name]
	if !ok || c.Prices.Price == nil || c.Prices.Fee == nil || *c.Prices.Price < 0 || *c.Prices.Fee < 0 || len(c.Models) != 4 {
		return nil, errors.New("draft: missing or invalid policy")
	}
	size := 9
	if c.History {
		size = 23
	}
	for _, cap := range caps[2:] {
		m := c.Models[cap]
		if len(m.Mean) != size || len(m.Scale) != size || slices.Min(m.Scale) <= 0 || len(m.Bias) != 6 || len(m.Weights) != 6 {
			return nil, fmt.Errorf("draft: invalid fit at %d", cap)
		}
		for _, w := range m.Weights {
			if len(w) != size {
				return nil, fmt.Errorf("draft: wrong feature count at %d", cap)
			}
		}
	}
	return &Router{c}, nil
}

func top(c Checkpoint) int { return slices.Index(c.P, slices.Max(c.P)) }

func features(checks []Checkpoint, cap int, history bool) []float64 {
	c := checks[len(checks)-1]
	best := top(c)
	hi := c.P[best]
	var second, entropy float64
	for i, p := range c.P {
		if i != best {
			second = max(second, p)
		}
		if p > 0 {
			entropy -= p * math.Log(p)
		}
	}
	bit := func(b bool) float64 {
		if b {
			return 1
		}
		return 0
	}
	raw := []float64{hi, hi - second, entropy / math.Log(8), -math.Log(max(1-hi, 1e-7)) / 16, bit(c.Active), bit(c.Open), bit(c.Mark != nil), float64(c.Tokens) / float64(cap), c.Repetition}
	if !history {
		return raw
	}
	prev, first := checks[max(0, len(checks)-2)], checks[0]
	var sum, rep, changes, lastChange, shift, lastShift, peak float64
	low := 1.0
	seen := [8]bool{}
	distinct := 0
	for i, x := range checks {
		j := top(x)
		if !seen[j] {
			seen[j] = true
			distinct++
		}
		rep = max(rep, x.Repetition)
		low = min(low, x.P[j])
		sum += x.P[j]
		if i > 0 {
			earlier := checks[i-1]
			lastChange = bit(top(earlier) != j)
			changes += lastChange
			lastShift = 0
			for k, p := range x.P {
				lastShift += math.Abs(earlier.P[k] - p)
			}
			lastShift /= 2
			shift += lastShift
			peak = max(peak, lastShift)
		}
	}
	n := float64(len(checks))
	pairs := max(n-1, 1)
	return append(raw, slices.Max(prev.P), slices.Max(first.P), prev.P[best], first.P[best], c.Repetition-prev.Repetition, rep, low, sum/n, changes/pairs, lastChange, lastShift, shift/pairs, peak, float64(distinct)/n)
}

type Decision struct {
	Action string
	// WaitUntil is the next local milestone, zero for finish or call.
	WaitUntil          int
	WaitGain, CallGain float64
}

// Step takes a causal prefix starting at the 1K probe. The first decision
// occurs at 4K or an earlier terminal probe. Stop passing data after a
// finish or call. Finish means stop spending compute, not approve an answer.
func (r *Router) Step(checks []Checkpoint) (Decision, error) {
	if r == nil || len(r.c.Models) != 4 || len(checks) == 0 || len(checks) > len(caps) {
		return Decision{}, errors.New("draft: invalid router or prefix")
	}
	for i, x := range checks {
		// A stop can arrive without emitting a visible token at this probe.
		if len(x.P) != 8 || x.Tokens < 0 || x.Tokens > caps[i] || x.Active && x.Tokens != caps[i] ||
			!x.Active && i < len(checks)-1 || i > 0 && x.Tokens < caps[i-1] ||
			x.Tokens == 0 && !x.Open || i > 0 && !checks[i-1].Open && x.Open ||
			x.Mark != nil && (x.Open || uint(*x.Mark) > 7) || !(x.Repetition >= 0 && x.Repetition < 1) ||
			x.Tokens < 6 && x.Repetition != 0 {
			return Decision{}, fmt.Errorf("draft: invalid checkpoint %d", i)
		}
		var sum float64
		for _, p := range x.P {
			if !(p >= 0 && p <= 1) {
				return Decision{}, errors.New("draft: invalid probability")
			}
			sum += p
		}
		if math.Abs(sum-1) > 1e-5 {
			return Decision{}, errors.New("draft: unnormalized probabilities")
		}
	}
	c := checks[len(checks)-1]
	if c.Active && len(checks) < 3 {
		return Decision{}, errors.New("draft: next active probe must reach 4096 tokens")
	}
	i := max(2, len(checks)-1)
	m := r.c.Models[caps[i]]
	x := features(checks, caps[i], r.c.History)
	for j, v := range x {
		x[j] = max(-4, min(4, (v-m.Mean[j])/m.Scale[j]))
	}
	var gains [4]float64
	for j := range gains {
		for k, v := range x {
			gains[j] += v * m.Weights[j][k]
		}
		gains[j] += m.Bias[j]
	}
	price := *r.c.Prices.Price
	d := Decision{WaitGain: gains[0] - price*max(0, gains[2]), CallGain: gains[1] - price*(14.0/8)*max(0, gains[3]) - *r.c.Prices.Fee}
	if math.IsNaN(d.WaitGain) || math.IsNaN(d.CallGain) || math.IsInf(d.WaitGain, 0) || math.IsInf(d.CallGain, 0) {
		return Decision{}, errors.New("draft: invalid prediction")
	}
	a, err := policy.Next(c.Active, i+1 < len(caps), d.WaitGain > 0, d.CallGain > 0, d.CallGain > d.WaitGain)
	if err != nil {
		return Decision{}, err
	}
	switch a {
	case policy.ActionCall:
		d.Action = "call"
	case policy.ActionWait:
		d.Action = "wait"
		d.WaitUntil = caps[i+1]
	case policy.ActionFinish:
		d.Action = "finish"
	}
	return d, nil
}
