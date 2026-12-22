// Package search provides bounded adversarial lookahead, independent game
// budgets and evidence checks for reusing advice. It makes no model calls.
package search

import (
	"errors"
	"math"

	"github.com/WillBeebe/nectere/v2/cogitamus/search/internal/rules"
)

// Limits are in visits. Each turn receives at most Grant new visits plus any
// unspent balance, subject to Capacity and Reserve per future turn.
type Limits struct {
	Total, Turns, Grant, Capacity, Reserve int
}

// Bank is one sequential game. Use a separate bank per game, even in a batch.
type Bank struct {
	limits              Limits
	spent, carry, turns int
}

func NewBank(l Limits) (*Bank, error) {
	if l.Total <= 0 || l.Turns <= 0 || l.Grant <= 0 || l.Capacity <= 0 ||
		l.Reserve < 0 || l.Reserve > min(l.Total/l.Turns, l.Grant, l.Capacity) {
		return nil, errors.New("invalid or unfunded search limits")
	}
	return &Bank{limits: l}, nil
}

// Available returns the hard limit for the next turn, or zero after the last.
func (b Bank) Available() int {
	l := b.limits
	if b.turns >= l.Turns {
		return 0
	}
	remaining := l.Total - b.spent - l.Reserve*(l.Turns-b.turns-1)
	return min(remaining, b.carry+min(l.Grant, l.Capacity-b.carry))
}

// Charge settles a turn exactly once, including all interrupted work. Grants
// clipped by capacity stay unissued, available for later turns.
func (b *Bank) Charge(used int) error {
	cap := b.Available()
	if b.turns >= b.limits.Turns || used < 0 || used > cap {
		return errors.New("search outside turn budget")
	}
	b.spent += used
	b.turns++
	b.carry = cap - used
	return nil
}

func (b Bank) Spent() int { return b.spent }

// ChessLimits returns the defense trial's horizon after a six-ply opening.
func ChessLimits() Limits {
	return Limits{Total: 1682997, Turns: 253, Grant: 32768, Capacity: 196608, Reserve: 256}
}

// Defense contains forecasts from the optional chess defender after a
// completed three-ply probe. These inputs must never be resolved outcomes.
type Defense struct{ Gain, Harm, Points float64 }

func probability(p float64) bool { return p >= 0 && p <= 1 }

// ChessWake decides whether to consult the defender, once per turn. Turn is
// zero-based. Supply the frozen calibration threshold for this selector.
func ChessWake(turn int, probed bool, score, threshold float64) (bool, error) {
	if math.IsNaN(score) || math.IsInf(score, 0) || math.IsNaN(threshold) || math.IsInf(threshold, 0) {
		return false, errors.New("invalid defender gate")
	}
	return rules.Wake(uint64(turn), probed, score >= threshold)
}

// ChessTarget computes the optional soft cap for iteration admission. A nil
// forecast gives simple pacing. The bank alone limits in-progress iterations.
func (b Bank) ChessTarget(probeScore int, d *Defense) (int, error) {
	if b.limits != ChessLimits() || b.turns >= b.limits.Turns {
		return 0, errors.New("expected an active defense trial bank")
	}
	cap := b.Available()
	if b.turns < 42 {
		if d != nil {
			return 0, errors.New("early defender call")
		}
		return cap, nil
	}
	scale := 1.
	if d != nil {
		if !probability(d.Gain) || !probability(d.Harm) || !probability(d.Points) {
			return 0, errors.New("invalid defense forecast")
		}
		switch {
		case d.Points >= .8 && probeScore > 100 && b.turns < 55:
			return cap, nil
		case d.Gain-d.Harm >= .02:
			scale = 2.25
		case d.Gain-d.Harm >= .007:
			scale = 1.55
		case d.Gain <= d.Harm || d.Points < .025 || d.Points > .975:
			scale = .68
		}
	}
	l := b.limits
	left := max(0, l.Total-b.spent-l.Reserve*(l.Turns-b.turns))
	target := (float64(l.Reserve) + float64(left)/float64(max(34, 152-b.turns))) * 2.15 * scale
	return min(cap, int(math.RoundToEven(target))), nil
}

// ChessAdmit applies the original iteration rule to a completed probe's
// predicted next-iteration cost, gain and chance of a positive result.
func ChessAdmit(target, used int, cost, gain, chance float64) (bool, error) {
	if target < 0 || target > ChessLimits().Capacity || used < 0 || !(cost > 0) || math.IsInf(cost, 0) || !(gain >= -1 && gain <= 1) || !probability(chance) {
		return false, errors.New("invalid iteration forecast")
	}
	hundredths, err := rules.PassMargin(gain >= .0145, gain >= .004, gain < 0 || chance < .03)
	if err != nil {
		return false, err
	}
	fullness := max(0., float64(target-65536)/131072)
	margin := 1 + (float64(hundredths)/100-1)*(1-.8*fullness)
	return float64(target-used) >= margin*cost, nil
}
