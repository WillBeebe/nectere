// Package panel reconstructs Memoria's three-card searches from frozen
// Qwen3 8B field scores. Clue handles and card addresses use different spaces.
package panel

import (
	"cmp"
	"slices"
	"sync"
)

const cards = 4096

type Query struct {
	Start, Direction int
	Hints            [3]int
}

type choice struct {
	id   int
	cost int64
}

type graph struct {
	ranks [2][cards][24]choice
	next  [2][cards]int
	lanes [cards]int
}

type Panel struct {
	*graph
	queries []Query
	truth   [][3]int
}

var frozen = sync.OnceValues(build)

// New returns the shared read-only panel.
func New() *Panel { p, _ := frozen(); return p }

// Holdout shares the immutable graph but excludes all five earlier sets of targets.
func Holdout() *Panel { _, p := frozen(); return p }

func (p *Panel) Queries() []Query           { return slices.Clone(p.queries) }
func (p *Panel) Next(id, direction int) int { return p.next[direction][id] }
func (p *Panel) Lane(id int) int            { return p.lanes[id] }

// Truth is available to the observation generator and the independent scorer.
func (p *Panel) Truth(i int) [3]int { return p.truth[i] }

// Candidate returns a card and its log probability in millionths of a nat,
// highest first. Wording zero uses the original clues, one the paraphrases.
func (p *Panel) Candidate(wording, key, rank int) (id int, cost int64, ok bool) {
	if uint(wording) >= 2 || uint(key) >= cards || uint(rank) >= 24 {
		return 0, 0, false
	}
	c := p.ranks[wording][key][rank]
	return c.id, c.cost, true
}

// Retain the best 24 prefixes after each field. A discarded prefix cannot
// overtake the retained ones when all have the same suffix choices.
func rankFields(wording, clue int) [24]choice {
	var top [24]choice
	var work [24 * 16]choice
	n := 1
	for axis := range 3 {
		term := (clue >> (8 - 4*axis)) & 15
		for j, prefix := range top[:n] {
			for digit, value := range scores[wording][axis][term] {
				work[16*j+digit] = choice{16*prefix.id + digit, prefix.cost + value}
			}
		}
		slices.SortFunc(work[:n*16], func(a, b choice) int {
			if a.cost != b.cost {
				return cmp.Compare(b.cost, a.cost)
			}
			return cmp.Compare(a.id, b.id)
		})
		n = copy(top[:], work[:n*16])
	}
	return top
}

// Same MINSTD streams and descending Fisher-Yates swaps as Memoria.
type rng int64

func (r *rng) draw(n int) int {
	*r = (*r * 16807) % 2147483647
	return int(int64(*r) * int64(n) / 2147483647)
}

func (r *rng) permutation() []int {
	values := make([]int, cards)
	for i := range values {
		values[i] = i
	}
	for i := cards - 1; i > 0; i-- {
		j := r.draw(i + 1)
		values[i], values[j] = values[j], values[i]
	}
	return values
}

func build() (*Panel, *Panel) {
	p := &Panel{graph: new(graph)}
	holdout := &Panel{graph: p.graph}
	links, lanes, noise, handles := rng(844319), rng(1480261), rng(1073337), rng(319807)
	// All four recorded direction prompts selected the requested relation.
	next := [2][]int{links.permutation(), links.permutation()}
	handle := handles.permutation()
	for id := range cards {
		p.lanes[id] = lanes.draw(8)
		for d := range 2 {
			p.next[d][id] = handle[next[d][id]]
			p.ranks[d][handle[id]] = rankFields(d, id)
		}
	}
	// Exclude the four earlier retrieval panels. The first allowed overlap
	// between roots, but each individual pair had to contain five cards.
	var used [cards]bool
	for phase, seed := range []rng{78347, 829035, 655313, 512983, 927119, 834709} {
		dst, goal := p, 64
		if phase == 5 {
			dst, goal = holdout, 128
		}
		count := 0
		for _, start := range seed.permutation() {
			var paths [2][3]int
			union := map[int]bool{start: true}
			for d, link := range next {
				x, y := link[start], link[link[start]]
				paths[d] = [3]int{start, x, y}
				union[x], union[y] = true, true
			}
			valid := len(union) == 5
			for id := range union {
				if phase > 0 && used[id] {
					valid = false
				}
			}
			if !valid {
				continue
			}
			for id := range union {
				used[id] = true
			}
			if phase >= 4 {
				for d, path := range paths {
					q := Query{Start: handle[start], Direction: d}
					for i, id := range path {
						q.Hints[i] = p.lanes[id]
						if noise.draw(8) == 0 {
							q.Hints[i] = (q.Hints[i] + 1 + noise.draw(7)) % 8
						}
					}
					dst.queries = append(dst.queries, q)
					dst.truth = append(dst.truth, path)
				}
			}
			count++
			if count == goal {
				break
			}
		}
		if count != goal {
			panic("not enough distinct targets")
		}
	}
	return p, holdout
}
