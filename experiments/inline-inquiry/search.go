package main

import "github.com/WillBeebe/nectere/v2/experiments/inline-inquiry/internal/panel"

// The search sees rankings, observed lanes and the next opaque clue. The
// environment keeps target addresses and other readers' observations private.
type graph interface {
	Candidate(wording, key, rank int) (int, int64, bool)
	Lane(id int) int
	Next(id, direction int) int
}

// Costs are rounded log probabilities in millionths of a nat, higher is better.
// With 7/8 lane reliability a particular mismatch costs log(49).
const mismatch int64 = 3891820

type branch struct {
	path, lanes  [3]int
	depth, seq   int
	prior, score int64
}

func (a branch) ahead(b branch) bool {
	return a.score > b.score || (a.score == b.score && a.seq < b.seq)
}

type result struct {
	Path          [3]int
	Completed     [][3]int
	Reads, Rounds int
	Unresolved    bool
	Grants        [9]int
}

type search struct {
	g       graph
	q       panel.Query
	wording int
	pending []branch
	serial  int
	batch   [12]branch
	best    branch
	out     result
}

func start(g graph, q panel.Query, wording int) *search {
	s := &search{g: g, q: q, wording: wording}
	s.expand(branch{}, q.Start)
	return s
}

func (s *search) expand(prefix branch, key int) {
	for rank := range 24 {
		id, cost, ok := s.g.Candidate(s.wording, key, rank)
		if !ok {
			break
		}
		node := prefix
		node.path[node.depth] = id
		node.depth++
		node.seq = s.serial
		s.serial++
		node.prior += cost
		s.pending = append(s.pending, node)
	}
}

// The first check arrives after the second round and the rest after the
// third. Only cards that have actually been opened have observed lanes.
func (s *search) bound(node branch, opened int) int64 {
	visible := 0
	if s.out.Rounds == 2 {
		visible = 1
	}
	if s.out.Rounds >= 3 {
		visible = 3
	}
	v := node.prior
	for i := range min(visible, opened) {
		if hint := s.q.Hints[i]; hint >= 0 && node.lanes[i] != hint {
			v -= mismatch
		}
	}
	return v
}

// Offer ranks unopened prefixes by their optimistic score. Unknown evidence
// and future log probabilities can only lower it. Ties remain competitive.
func (s *search) Offer(width int, blind bool) int {
	n := 0
	for _, node := range s.pending {
		if s.out.Rounds < 3 && node.depth != s.out.Rounds+1 {
			continue
		}
		node.score = s.bound(node, node.depth-1)
		if !blind && s.best.depth != 0 && node.score < s.best.score {
			continue
		}
		if n == width && !node.ahead(s.batch[n-1]) {
			continue
		}
		i := min(n, width-1)
		for i > 0 && node.ahead(s.batch[i-1]) {
			s.batch[i] = s.batch[i-1]
			i--
		}
		s.batch[i] = node
		n = min(n+1, width)
	}
	return n
}

func (s *search) Open(grant int) {
	batch := s.batch[:grant]
	keep := s.pending[:0]
unopened:
	for _, node := range s.pending {
		for _, opened := range batch {
			if node.seq == opened.seq {
				continue unopened
			}
		}
		keep = append(keep, node)
	}
	s.pending = keep
	s.out.Grants[s.out.Rounds] = grant
	s.out.Rounds++
	s.out.Reads += grant
	for _, node := range batch {
		k := node.depth - 1
		id := node.path[k]
		node.lanes[k] = s.g.Lane(id)
		if node.depth < 3 {
			s.expand(node, s.g.Next(id, s.q.Direction))
			continue
		}
		node.score = s.bound(node, node.depth)
		s.out.Completed = append(s.out.Completed, node.path)
		if s.best.depth == 0 || node.ahead(s.best) {
			s.best = node
		}
	}
}

func (s *search) finish() result {
	s.out.Path = s.best.path
	s.out.Unresolved = s.Offer(1, false) > 0
	return s.out
}

func replayOne(p *panel.Panel, q panel.Query, wording, width, rounds int) result {
	s := start(p, q, wording)
	for range rounds {
		n := s.Offer(width, false)
		if n == 0 {
			break
		}
		s.Open(n)
	}
	return s.finish()
}
