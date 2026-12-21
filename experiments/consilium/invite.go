package main

import (
	"context"
	"errors"
	"fmt"

	n "github.com/WillBeebe/memoria/neighborhood"
	p "github.com/WillBeebe/memoria/neighborhood/partners"
	"github.com/WillBeebe/nectere/v2/internal/consilium"
)

type invitationTurn struct {
	Tick         uint64
	Peer         int
	Call, Cached bool
}
type gatedReport struct {
	Strategy                          string
	Windows, Searches, Calls, Matches int
	Trace                             []invitationTurn
}

// Same six states as the original fixture, repeated to give the local
// strategies multiple opportunities to change which order they choose.
func compare(ctx context.Context, dir string) (out []gatedReport, err error) {
	m, err := fixtureModel()
	if err != nil {
		return nil, err
	}
	ids, err := fixture(m)
	if err != nil {
		return nil, err
	}
	pair, err := consilium.New(ctx, dir)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, pair.Close()) }()
	modes := []p.Strategy{p.Responsive, p.ResponsiveCouncil, p.CachedCouncil, p.LearnedCouncil, p.ConfirmedCouncil}
	names := []string{"solo", "always", "cached", "first-reply", "confirmed"}
	for j, mode := range modes {
		r, err := p.New(m, 37, mode)
		if err != nil {
			return nil, err
		}
		result := gatedReport{Strategy: names[j]}
		for range 3 {
			for _, state := range []int{0, 1, 0, 1, 2, 1} {
				for range 20 {
					tick := r.Last() + 1
					peer, decision, err := pair.Choose(ctx, r, 0)
					if err != nil {
						return nil, err
					}
					contact, err := r.Next(0)
					if err != nil || contact.Peer != peer {
						return nil, fmt.Errorf("unbound plan at %d", tick)
					}
					if contact.Confidence == 0 {
						result.Searches++
						result.Trace = append(result.Trace, invitationTurn{tick, peer, decision.Consult, decision.Cached})
					}
					if decision.Consult {
						result.Calls++
					}
					var late [n.Leaves]uint8
					target := ids[state]
					late[0], late[n.Branch*target] = n.Nodes, n.Nodes
					x, err := r.Practice(tick, late[:], nil)
					if err != nil {
						return nil, err
					}
					if x.PeerQuestions != 2 {
						return nil, fmt.Errorf("unexpected question count at %d", tick)
					}
					result.Windows++
					if peer == target {
						result.Matches++
					}
				}
			}
		}
		if mode >= p.CachedCouncil {
			_, hist, err := r.Advice(0)
			if err != nil {
				return nil, err
			}
			if _, calls := hist.Totals(); int(calls) != result.Calls {
				return nil, errors.New("consultation mismatch")
			}
		}
		out = append(out, result)
	}
	return out, nil
}
