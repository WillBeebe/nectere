package lookahead

import (
	"slices"
	"sync"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead/internal/policy"
	"github.com/WillBeebe/nectere/v2/cogitamus/recall"
)

// Lanes schedules independent paths on one immutable, authorized snapshot.
// Width limits the reads committed together (at most 24). Workers limits
// concurrency inside a wave. Use one worker to measure the schedule alone.
// A frozen model and the same Lanes value can be shared by concurrent callers.
type Lanes struct {
	Width   int
	Workers int
	Model   *Network
}

type lane struct {
	path
	score   float64
	horizon int
	step    policy.Decision
	done    bool
}

// Limit reusable workspaces to the common 24-path case. Each caller
// exclusively owns one workspace until all workers join. Clear references
// before returning it, and copy any proof that escapes the call.
type workspace struct {
	paths [MaxLanes]lane
	facts [MaxLanes][MaxHops]recall.Fact
}

var workspaces = sync.Pool{New: func() any { return new(workspace) }}

func (w *workspace) release() {
	for i := range w.paths {
		clear(w.paths[i].facts)
	}
	clear(w.paths[:])
	workspaces.Put(w)
}

// Search is for requests where any one eligible root is acceptable. It
// returns the result and number of sequential waves. All reads in a wave are
// charged, even when several return proofs. A proof cancels all later waves.
func (l Lanes) Search(p Problem, budget int) (Result, int) {
	width := min(l.Width, MaxLanes, budget)
	if width <= 0 || l.Workers <= 0 || l.Model == nil || p.Window <= 0 || len(p.Roots) == 0 || len(p.Places) == 0 {
		return Result{}, 0
	}
	places := p.targets()
	var paths []lane
	var work *workspace
	if len(p.Roots) <= MaxLanes {
		work = workspaces.Get().(*workspace)
		defer work.release()
		paths = work.paths[:len(p.Roots)]
	} else {
		paths = make([]lane, len(p.Roots))
	}
	active := make([]*lane, 0, len(paths))
	seen := make(map[string]bool)
	for i, root := range p.Roots {
		key := norm(root)
		// A serial replay preserves FindAny's treatment of repeated inputs.
		if key == "" || width > 1 && seen[key] {
			continue
		}
		if width > 1 {
			seen[key] = true
		}
		paths[i].root, paths[i].head = root, root
		if work != nil {
			paths[i].facts = work.facts[i][:0]
		}
		active = append(active, &paths[i])
	}

	var wave [MaxLanes]*lane
	var before [MaxLanes]Observed
	var out Result
	rounds := 0
	for out.Reads < budget && len(active) != 0 {
		left := budget - out.Reads
		selected := wave[:min(width, left, len(active))]
		all := len(active) == len(selected)
		if all {
			// Every remaining path gets a read. Only simultaneous answers
			// require priority comparison, using their pre-read information.
			copy(selected, active)
			for i, r := range selected {
				before[i] = r.stats
			}
		} else {
			l.selectWave(active, selected, left)
		}
		l.readWave(p, places, selected)
		rounds++
		out.Reads += len(selected)
		winner := -1
		for i, r := range selected {
			if r.step == policy.DecisionAnswer {
				if winner < 0 || (all && l.Model.Rank(before[i], left) > l.Model.Rank(before[winner], left)) {
					winner = i
				}
				continue
			}
			r.done = r.step != policy.DecisionExtend || len(r.facts) >= MaxHops
			r.horizon = 0 // prefix changed
		}
		if winner >= 0 {
			r := selected[winner]
			out.Root, out.Place, out.Proof = r.root, r.head, slices.Clone(r.facts)
			return out, rounds
		}
		keep := active[:0]
		for _, r := range active {
			if !r.done {
				keep = append(keep, r)
			}
		}
		active = keep
	}
	return out, rounds
}

// Keep the top paths in descending priority. Stable insertion preserves
// original root order for ties. Unread prefixes have identical features.
func (l Lanes) selectWave(active, selected []*lane, left int) {
	horizon := min(left, 8) // same saturation as encode
	var initial float64
	haveInitial := false
	size := 0
	for _, r := range active {
		if r.horizon != horizon {
			if r.stats.Depth == 0 {
				if !haveInitial {
					initial = l.Model.Rank(Observed{}, left)
					haveInitial = true
				}
				r.score = initial
			} else {
				r.score = l.Model.Rank(r.stats, left)
			}
			r.horizon = horizon
		}
		if size == len(selected) && r.score <= selected[size-1].score {
			continue
		}
		size = min(size+1, len(selected))
		at := size - 1
		for at > 0 && r.score > selected[at-1].score {
			selected[at] = selected[at-1]
			at--
		}
		selected[at] = r
	}
}

// Partition selected paths into disjoint stripes. Readers only share the
// immutable index and destinations. Resolve results after all workers join.
func (l Lanes) readWave(p Problem, places map[string]bool, selected []*lane) {

	Wave(len(selected), l.Workers, func(i int) {
		r := selected[i]
		r.step = p.read(&r.path, places)
	})
}
