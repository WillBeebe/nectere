package search

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/WillBeebe/nectere/v2/cogitamus/search/internal/rules"
)

// Probe holds home-player measurements available before asking for advice
// or drawing the action coin. Turn and Disagreements include this decision.
type Probe struct {
	Stage, Urgency      int // each 0..2
	Disagree            bool
	Regret, Legal       int
	Tactical            bool
	Turn, Disagreements int
}

type Extension int

const (
	Stay    Extension = iota // keep the two-ply choice
	Deepen                   // search three plies
	Forcing                  // search two plies and at most two forcing plies
)

type fork struct {
	feature, threshold, left, right int
	value                           float64
}
type tree []fork

func (t tree) predict(x [9]int) float64 {
	n := t[0]
	for n.feature >= 0 {
		if x[n.feature] <= n.threshold {
			n = t[n.left]
		} else {
			n = t[n.right]
		}
	}
	return n.value
}

// Selector is an immutable set of five regression trees for one game. Keep
// each set with its own domain. The trees do not pool or update observations.
type Selector struct {
	trees [5]tree
	price float64
}

// ParseSelector reads the transfer study's frozen JSON exports. The caller
// selects a trusted file for the intended domain. Edges must point forwards.
func ParseSelector(data []byte) (*Selector, error) {
	var p struct {
		Models   [][][]*float64
		Price    *float64
		Features []string
	}
	if err := json.Unmarshal(data, &p); err != nil {
		return nil, err
	}
	expected := []string{"context", "stage", "urgency", "disagree", "regret", "legal", "tactical", "turn", "disagreements"}
	if p.Price == nil || *p.Price < 0 || len(p.Models) != 5 || !slices.Equal(p.Features, expected) {
		return nil, errors.New("invalid selector layout")
	}
	s := &Selector{price: *p.Price}
	for i, t := range p.Models {
		if len(t) == 0 || len(t) >= 1000 {
			return nil, errors.New("invalid tree size")
		}
		for j, v := range t {
			if len(v) != 5 || slices.Contains(v, nil) {
				return nil, errors.New("invalid tree row")
			}
			for _, x := range v[:4] {
				if *x != math.Trunc(*x) || *x < math.MinInt32 || *x > math.MaxInt32 {
					return nil, errors.New("invalid split")
				}
			}
			n := fork{int(*v[0]), int(*v[1]), int(*v[2]), int(*v[3]), *v[4]}
			if n.feature < -1 || n.feature >= len(expected) || n.feature >= 0 && (n.left <= j || n.right <= j || n.left >= len(t) || n.right >= len(t) || n.left == n.right) {
				return nil, fmt.Errorf("invalid branch in tree %d row %d", i, j)
			}
			if n.feature == -1 {
				if i < 3 && math.Abs(n.value) > 1 || i >= 3 && (n.value <= 0 || math.IsInf(s.price*n.value, 0)) {
					return nil, errors.New("invalid leaf forecast")
				}
			}
			s.trees[i] = append(s.trees[i], n)
		}
	}
	return s, nil
}

// Decide returns the choices for two separate experimental arms. The first
// decides whether to ask a peer. The second prices deeper search against
// expected extra visits. Do not count both as a single tested policy.
func (s *Selector) Decide(p Probe) (ask bool, extension Extension, err error) {
	if s == nil || len(s.trees[0]) == 0 || uint(p.Stage) > 2 || uint(p.Urgency) > 2 || p.Regret < 0 || p.Legal < 2 ||
		p.Turn < 1 || p.Disagreements < 0 || p.Disagreements > p.Turn || (p.Disagree && p.Disagreements == 0) {
		return false, Stay, errors.New("invalid selector or probe")
	}
	x := [9]int{3*p.Stage + p.Urgency, p.Stage, p.Urgency, 0, min(1500, p.Regret), p.Legal, 0, p.Turn, p.Disagreements}
	if p.Disagree {
		x[3] = 1
	}
	if p.Tactical {
		x[6] = 1
	}
	ask, err = rules.Ask(p.Disagree, s.trees[0].predict(x) > 0)
	if err != nil {
		return false, Stay, err
	}
	// Round the products as in calibration. Fusing multiply-subtract on
	// arm64 turns exact ties at the calibrated price into positive gains.
	deep := s.trees[1].predict(x) - float64(s.price*s.trees[3].predict(x))
	force := s.trees[2].predict(x) - float64(s.price*s.trees[4].predict(x))
	k, err := rules.Extension(deep > 0, force > 0, deep > force)
	return ask, Extension(k), err
}
