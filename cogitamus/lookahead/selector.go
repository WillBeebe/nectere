package lookahead

import "github.com/WillBeebe/nectere/v2/cogitamus/lookahead/internal/policy"

type outcome struct{ arm, hit int }

// Selector adapts only to the rate of verified answers in one stream at
// one budget. It never observes the results of a second, unchosen search.
// Use one instance per authorized scope and serialize calls in arrival order.
type Selector struct {
	history        [384]outcome
	turn           int
	wins, attempts [2]int
}

// Next reserves one attempt per arm every eight requests. Ties favor DFS.
func (s *Selector) Next() bool {
	better := (s.wins[1]+1)*(s.attempts[0]+2) > (s.wins[0]+1)*(s.attempts[1]+2)
	use, err := policy.UseModel(uint64(s.turn%8), better)
	return err == nil && use
}

// Search issues one bounded attempt and feeds back whether a proof arrived.
// Rejected input and zero budget convey no information about the planner.
func (s *Selector) Search(p Problem, budget int, n *Network) (Result, bool) {
	use := s.Next() && n != nil
	var rank Rank = DepthFirst
	var entry outcome
	if use {
		rank = n.Rank
		entry.arm = 1
	}
	result := p.FindAny(budget, rank)
	if result.Reads == 0 {
		return result, use
	}
	if len(result.Proof) > 0 {
		entry.hit = 1
	}
	i := s.turn % len(s.history)
	if s.turn >= len(s.history) {
		old := s.history[i]
		s.attempts[old.arm]--
		s.wins[old.arm] -= old.hit
	}
	s.history[i] = entry
	s.attempts[entry.arm]++
	s.wins[entry.arm] += entry.hit
	s.turn++
	return result, use
}
