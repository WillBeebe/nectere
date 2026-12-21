package parallel

import (
	"context"
	"slices"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
	"github.com/WillBeebe/nectere/v2/cogitamus/reconsider"
)

// Panel shares frozen weights across independent requests. The two
// specialized classifiers get the first votes. Empty votes count as
// abstentions and two abstentions veto a location search.
type Panel struct {
	Experts  reconsider.Experts
	Original reconsider.Gate
}

type Ballot Votes[string]

func (b Ballot) Winner(unanimous bool) string {
	item, _ := Votes[string](b).Winner(unanimous)
	return item
}

// Vote may defer the third classifier until a disagreement. With
// concurrent=true the initial votes run in parallel. The caller must
// supply an already authorized vocabulary of interchangeable kinds.
func (p Panel) Vote(words, names []string, allowed, deferThird, concurrent bool) Ballot {
	b, _ := Collect(context.Background(), allowed && len(words) > 0 && len(words) <= 32 && len(names) > 0, deferThird, concurrent, func(i int) (string, error) {
		var item string
		if i == 2 {
			item = p.Original.Decide(reconsider.Hearing{Words: words}, names, true, false).Item
		} else {
			item = p.Experts.Decide(i, words, names).Item
		}
		if !slices.Contains(names, item) {
			return "", nil
		}
		return item, nil
	})
	return Ballot(b)
}

type Response struct {
	Item   string
	Calls  int
	Rounds int
	Route  lookahead.Result
}

// Locate evaluates one agreed kind only. A dead end never licenses a
// second search with a different item or a fresh budget.
func (p Panel) Locate(words, names []string, anyAllowed bool, c lookahead.Catalog, budget int, lanes lookahead.Lanes, deferThird, concurrent bool) Response {
	if !anyAllowed || budget <= 0 || len(c) == 0 {
		return Response{}
	}
	b := p.Vote(words, names, anyAllowed, deferThird, concurrent)
	r := Response{Item: b.Winner(false), Calls: b.Calls}
	if r.Item == "" {
		return r
	}
	problem, ok := c[r.Item]
	if !ok {
		return Response{Calls: b.Calls}
	}
	r.Route, r.Rounds = lanes.Search(problem, budget)
	return r
}
