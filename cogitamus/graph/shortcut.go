package graph

import (
	"errors"
	"slices"
	"sync"

	"github.com/WillBeebe/nectere/v2/cogitamus/graph/internal/shortcut"
)

//go:generate sh -c "faric go -package shortcut shortcut.fari > internal/shortcut/shortcut_gen.go"

const (
	ShortcutRoots    = 128
	ShortcutCapacity = 8
	shortcutLags     = 8
)

// ShortcutMethod identifies a demand predictor. Pattern, Keep and Selector
// were proposed after the original experiment and are exploratory controls.
type ShortcutMethod uint8

const (
	ShortcutDecay ShortcutMethod = iota
	ShortcutLearned
	ShortcutPattern
	ShortcutKeep
	ShortcutSelector
	ShortcutLRU
	ShortcutLFU
	ShortcutFrozen
	shortcutMethods
)

type shortcutSet struct {
	ids [ShortcutCapacity]byte
	n   int
}

func (s *shortcutSet) has(id byte) bool { return slices.Contains(s.ids[:s.n], id) }

// ShortcutPlan is a detached prediction made before this round's requests.
// Choice is the strategy used by ShortcutSelector. The cold start favors decay.
type ShortcutPlan struct {
	Round  uint64
	Choice ShortcutMethod
	sets   [shortcutMethods]shortcutSet
}

// Keys returns a private copy of the chosen local route IDs. No paths or
// destinations are stored here. For a Snapshot, map each ID to a start
// and relations, then call Lookup on the current snapshot to warm it.
// Snapshot's own FIFO eviction and revision invalidation still apply.
func (p ShortcutPlan) Keys(method ShortcutMethod) []byte {
	if method >= shortcutMethods {
		return nil
	}
	s := p.sets[method]
	return s.ids[:s.n:s.n]
}

// ShortcutCost models a dedicated cache per method. Each new or changed
// retained route costs one traversal. These are counts, not measured latency.
type ShortcutCost struct{ Queries, Hits, Builds, Pruned, Refreshed int }

// ShortcutReport compares strategies on the same observed requests.
// Index by ShortcutMethod. Net traversals saved are Hits minus Builds.
type ShortcutReport [shortcutMethods]ShortcutCost

// ShortcutLearner predicts demand one round ahead for one agent and a
// stable vocabulary of 128 local route IDs. The zero value is ready.
// Start a new learner if IDs are reassigned. Do not copy after first use.
type ShortcutLearner struct {
	mu       sync.Mutex
	plan     ShortcutPlan
	old      [shortcutMethods]shortcutSet
	pay      [4]float64
	profiles [9]shortcutSet
	requests uint64
	demand   [ShortcutRoots]struct {
		last, total uint64
		decay       float64
		lag         shortcutVector
	}
	gram          [shortcutLags]shortcutVector
	cross, frozen shortcutVector
}

// Plan returns the next prediction without observing any new requests.
func (l *ShortcutLearner) Plan() ShortcutPlan {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.plan
}

// Observe closes a planned round exactly once, in request order. Changed
// must include retained paths affected by intermediate writes. It only
// affects accounting and future choices. Invalidate changed paths before
// serving reads, independently of this predictor. An empty round is valid.
func (l *ShortcutLearner) Observe(round uint64, requests []byte, changed [ShortcutRoots]bool) (ShortcutReport, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var costs ShortcutReport
	if round != l.plan.Round {
		return costs, errors.New("graph: unexpected shortcut round")
	}
	var counts [ShortcutRoots]int
	var first [ShortcutRoots]int
	for i, id := range requests {
		if id >= ShortcutRoots {
			return costs, errors.New("graph: invalid local shortcut ID")
		}
		if counts[id] == 0 {
			first[id] = i
		}
		counts[id]++
	}
	for method, cur := range l.plan.sets {
		prev := l.old[method]
		if method == int(ShortcutKeep) {
			prev = l.old[ShortcutSelector]
		}
		v := ShortcutCost{Queries: len(requests), Pruned: prev.n, Builds: cur.n}
		for _, id := range cur.ids[:cur.n] {
			v.Hits += counts[id]
			if prev.has(id) {
				v.Pruned--
				if changed[id] {
					v.Refreshed++
				} else {
					v.Builds--
				}
			}
		}
		costs[method] = v
		if method < len(l.pay) {
			l.pay[method] = .65*l.pay[method] + float64(v.Hits) - float64(v.Builds)
		}
	}
	l.old = l.plan.sets
	for _, id := range requests {
		l.requests++
		l.demand[id].last = l.requests
	}
	w := l.fit(&counts)
	if round < 25 {
		l.frozen = w
	}
	var ranks [shortcutMethods]shortcutRank
	for i, h := range l.demand {
		if h.total == 0 {
			continue
		}
		id := byte(i)
		ranks[ShortcutLRU].offer(id, float64(h.last), h.last)
		ranks[ShortcutLFU].offer(id, float64(h.total), h.last)
		ranks[ShortcutDecay].offer(id, h.decay, h.last)
		ranks[ShortcutFrozen].offer(id, l.frozen.dot(h.lag), h.last)
		ranks[ShortcutLearned].offer(id, w.dot(h.lag), h.last)
		if counts[i] > 0 {
			// Frequency ties in a round favor the first occurrence.
			ranks[ShortcutPattern].offer(id, float64(counts[i]), uint64(len(requests)-first[i]))
		}
	}
	l.plan.Round++
	for m := range ranks {
		l.plan.sets[m] = ranks[m].set
	}
	l.controls()
	return costs, nil
}

// Each comparator pays admission costs against its own previous set.
// Keep is different. It reuses the selector's actual previous set.
func (l *ShortcutLearner) controls() {
	p := &l.plan
	p.sets[ShortcutKeep] = l.old[ShortcutSelector]
	recent := p.sets[ShortcutPattern]
	copy(l.profiles[1:], l.profiles[:len(l.profiles)-1])
	l.profiles[0] = recent
	for i := 1; i < len(l.profiles); i++ {
		common := uint64(0)
		for _, id := range recent.ids[:recent.n] {
			if l.profiles[i].has(id) {
				common++
			}
		}
		if ok, err := shortcut.Similar(common); err == nil && ok {
			p.sets[ShortcutPattern] = l.profiles[i-1]
			break
		}
	}
	best := slices.Max(l.pay[:])
	winner, err := shortcut.Choose(l.pay[ShortcutDecay] == best, l.pay[ShortcutLearned] == best, l.pay[ShortcutPattern] == best)
	p.Choice = ShortcutKeep
	if err == nil {
		switch winner {
		case shortcut.StrategyDecay:
			p.Choice = ShortcutDecay
		case shortcut.StrategyLearned:
			p.Choice = ShortcutLearned
		case shortcut.StrategyPattern:
			p.Choice = ShortcutPattern
		}
	}
	p.sets[ShortcutSelector] = p.sets[p.Choice]
}

type shortcutRank struct {
	set   shortcutSet
	score [ShortcutCapacity]float64
	tie   [ShortcutCapacity]uint64
}

// Keep only the best eight seen routes. Ties in demand favor recency.
func (r *shortcutRank) offer(id byte, score float64, tie uint64) {
	i := r.set.n
	for i > 0 && (score > r.score[i-1] || score == r.score[i-1] && tie > r.tie[i-1]) {
		if i < ShortcutCapacity {
			r.set.ids[i], r.score[i], r.tie[i] = r.set.ids[i-1], r.score[i-1], r.tie[i-1]
		}
		i--
	}
	if i < ShortcutCapacity {
		r.set.ids[i], r.score[i], r.tie[i] = id, score, tie
		r.set.n = min(ShortcutCapacity, r.set.n+1)
	}
}

type shortcutVector [shortcutLags]float64

func (a shortcutVector) dot(b shortcutVector) float64 {
	var s float64
	for i, x := range a {
		s += x * b[i]
	}
	return s
}

// One exponentially discounted ridge fit per agent. Predict this round
// from its preceding eight counts before shifting the new observation in.
func (l *ShortcutLearner) fit(counts *[ShortcutRoots]int) shortcutVector {
	for i := range shortcutLags {
		l.cross[i] *= .8
		for j := range shortcutLags {
			l.gram[i][j] *= .8
		}
	}
	for k, n := range counts {
		h := &l.demand[k]
		for i, x := range h.lag {
			l.cross[i] += x * float64(n)
			for j, y := range h.lag {
				l.gram[i][j] += x * y
			}
		}
		h.total += uint64(n)
		h.decay = .5*h.decay + float64(n)
		copy(h.lag[1:], h.lag[:shortcutLags-1])
		h.lag[0] = float64(n)
	}
	// Solve on copies so regularization never accumulates in the history.
	a, b := l.gram, l.cross
	for i := range shortcutLags {
		a[i][i] += 8
	}
	for i := range shortcutLags {
		v := a[i][i]
		for j := i; j < shortcutLags; j++ {
			a[i][j] /= v
		}
		b[i] /= v
		for k := range shortcutLags {
			if k == i {
				continue
			}
			f := a[k][i]
			for j := i; j < shortcutLags; j++ {
				a[k][j] -= f * a[i][j]
			}
			b[k] -= f * b[i]
		}
	}
	return b
}
