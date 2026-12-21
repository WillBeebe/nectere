// Package worlds generates private synthetic journals for bounded retrieval.
// The requested answer is any named item with evidence through to a known place.
// Only the harness sees Answers. It must never reach the search policy.
package worlds

import (
	"math/rand/v2"
	"slices"

	"github.com/WillBeebe/nectere/v2/cogitamus/recall"
)

type Episode struct {
	Kind    string
	Roots   []string
	Places  []string
	Bank    recall.Bank
	Answers map[string][]uint64
}

type vocabulary struct {
	kinds, colors, carriers, places, layers, peers []string
}

var training = vocabulary{
	[]string{"charger", "notebook", "key", "wallet", "flashlight", "ticket"},
	[]string{"amber", "red", "blue", "jade", "white", "tan", "grey", "pink", "black", "green"},
	[]string{"fern", "izzy", "omar", "lucas", "jin", "sara", "theo", "cora"},
	[]string{"garage", "library", "studio", "kitchen", "station", "hotel"},
	[]string{"sleeve", "pouch", "pack", "locker", "trunk", "crate", "van"},
	[]string{"morgan", "keith", "lisa"},
}
var held = vocabulary{
	[]string{"adapter", "camera", "radio", "badge", "pen", "compass"},
	[]string{"violet", "silver", "navy", "gold", "coral", "purple", "orange", "ivory", "teal", "olive"},
	[]string{"dana", "luis", "esme", "ravi", "grace", "simon", "aya", "joel"},
	[]string{"airport", "office", "cabin", "docks", "museum", "workshop"},
	[]string{"case", "bag", "satchel", "basket", "chest", "cart", "truck"},
	[]string{"nora", "maya", "lee"},
}

func pick(r *rand.Rand, names []string) string { return names[r.IntN(len(names))] }

type event struct {
	fact             recall.Fact
	current, retract bool
}
type journal struct {
	r      *rand.Rand
	vocab  vocabulary
	events []event
}

// A reliability tendency belongs to a route, not to an observed feature.
// Its effects are probabilistic at each step. No flag enters the trace.
func (j *journal) observation(stable bool, edge recall.Edge, retract bool) {
	r, v := j.r, j.vocab
	recent, peer, revisions := 32, 68, 69
	if stable {
		recent, peer, revisions = 68, 32, 31
	}
	f := recall.Fact{Edge: edge}
	if r.IntN(100) < peer {
		f.From = pick(r, v.peers)
		f.Proof = "simulated"
	}
	f.At = int64(100 + r.IntN(450))
	if r.IntN(100) < recent {
		f.At += 425
	}
	if r.IntN(100) < revisions || retract {
		// Prior visits to real destinations are especially tempting shortcuts.
		prev := f
		for k := 1 + r.IntN(3); k > 0; k-- {
			prev.At -= int64(1 + r.IntN(30))
			next := pick(r, v.places)
			for next == prev.Object {
				next = pick(r, v.places)
			}
			prev.Verb, prev.Object = "at", next
			j.events = append(j.events, event{fact: prev})
		}
	}
	j.events = append(j.events, event{fact: f, current: true, retract: retract})
}

func (j *journal) plan(item string) {
	r, v := j.r, j.vocab
	a, b := pick(r, v.carriers), pick(r, v.carriers)
	for a == b {
		b = pick(r, v.carriers)
	}
	j.events = append(j.events, event{fact: recall.Fact{Edge: recall.Edge{
		Subject: item, Verb: "plan", Object: b, Detail: a, When: "tomorrow",
	}, At: int64(10 + r.IntN(965))}})
}

// Emit by time rather than branch order. Capture IDs directly at emission so
// the oracle is independent of Bank.Current and of the search implementation.
func (j *journal) publish(e *Episode, proofs [][]string) {
	j.r.Shuffle(len(j.events), func(i, k int) { j.events[i], j.events[k] = j.events[k], j.events[i] })
	slices.SortStableFunc(j.events, func(a, b event) int { return int(a.fact.At - b.fact.At) })
	ids := make(map[string]uint64)
	var retract []uint64
	var t int64
	for _, update := range j.events {
		f := update.fact
		e.Bank.Next++
		f.ID = e.Bank.Next
		t = max(t+1, f.At)
		f.At = t
		e.Bank.Log = append(e.Bank.Log, f)
		if update.current {
			ids[f.Subject] = f.ID
		}
		if update.retract {
			retract = append(retract, f.ID)
		}
	}
	for _, id := range retract {
		if !e.Bank.Forget(id) {
			panic("invalid retraction")
		}
	}
	for _, path := range proofs {
		chain := make([]uint64, len(path))
		for i, node := range path {
			chain[i] = ids[node]
		}
		e.Answers[path[0]] = chain
	}
}

const branches = 6

// Reserve the first pair for an optional shared tail before permuting roots.
// For paired worlds, P(pair succeeds) = .25*.70 = .175. The four singles
// each have (.55 + 2*.25*.30)/4 = .175 too, avoiding a pairing shortcut.
func choose(r *rand.Rand, paired bool) [branches]bool {
	var good [branches]bool
	n := r.IntN(100)
	if n < 20 {
		return good
	}
	start := 0
	if paired {
		if n >= 75 && r.IntN(100) < 70 {
			good[0], good[1] = true, true
			return good
		}
		start = 2
	}
	order := r.Perm(branches - start)
	good[start+order[0]] = true
	if n >= 75 {
		good[start+order[1]] = true
	}
	return good
}

// Generate is pure for a fixed seed, index and split. Use train for fitting,
// test for unseen vocabulary, deep for longer chains, shift for the opposite
// observation bias and neutral for an uninformative reliability tendency.
func Generate(seed int64, index int, split string) Episode {
	code := slices.Index([]string{"train", "test", "deep", "shift", "neutral"}, split)
	if code < 0 || index < 0 {
		panic("unknown split or negative world index")
	}
	r := rand.New(rand.NewPCG(uint64(seed), 8*uint64(index)+uint64(code)))
	v := held
	if split == "train" {
		v = training
	}
	e := Episode{Kind: pick(r, v.kinds), Places: slices.Clone(v.places), Answers: make(map[string][]uint64)}
	j := journal{r: r, vocab: v}
	paired := r.IntN(4) != 0
	good := choose(r, paired)
	people := r.Perm(len(v.carriers))
	// A fresh color permutation per layer yields unique names even in deep worlds.
	names := make([][]int, 1+len(v.layers))
	for k := range names {
		names[k] = r.Perm(len(v.colors))
	}
	var proofs [][]string
	var previous string
	var previousHops int
	var carried bool
	for b, success := range good {
		root := v.colors[names[0][b]] + " " + e.Kind
		e.Roots = append(e.Roots, root)
		hops := 2 + r.IntN(4)
		if split == "deep" {
			hops = 4 + r.IntN(5)
		}
		p := 20
		if success {
			p = 80
		}
		if split == "shift" {
			p = 100 - p
		}
		if split == "neutral" {
			p = 50
		}
		stable := r.IntN(100) < p
		// Place, object names and chain lengths carry no viability flags.
		path := []string{root}
		shared := paired && b == 1
		if !shared {
			previousHops = hops
			carried = r.IntN(2) == 0
		} else {
			// Siblings occupy the same size of container at the merge.
			hops = previousHops
		}
		for k := 1; k < hops; k++ {
			node := v.colors[names[k][b]] + " " + v.layers[k-1]
			verb := "in"
			toss := r.IntN(100)
			if toss < 20 {
				verb = "inside"
			} else if toss >= 80 || (!stable && toss >= 55) {
				verb = "on"
			}
			if k == hops-1 {
				if carried {
					node = v.carriers[people[b]]
					verb = "with"
				}
				if shared {
					node = previous
				}
			}
			j.observation(stable, recall.Edge{Subject: path[k-1], Verb: verb, Object: node}, false)
			path = append(path, node)
		}
		previous = path[len(path)-1]
		if r.IntN(4) == 0 {
			j.plan(root)
		}
		if success {
			proofs = append(proofs, path)
		}
		if shared {
			continue
		}
		end := recall.Edge{Subject: previous, Verb: "at", Object: pick(r, e.Places)}
		if success {
			j.observation(stable, end, false)
			continue
		}
		switch r.IntN(4) {
		case 0:
			end.Verb = "near"
			j.observation(stable, end, false)
		case 1:
			j.observation(stable, end, true)
		case 2:
			if carried {
				// A separate planned transfer distracts from the missing
				// carrier location. A person is never a transferable object.
				j.plan(v.colors[names[0][b]] + " parcel")
			} else {
				j.plan(previous)
			}
		case 3:
			// No location was shared with this recipient.
		}
	}
	r.Shuffle(len(e.Roots), func(a, b int) { e.Roots[a], e.Roots[b] = e.Roots[b], e.Roots[a] })
	j.publish(&e, proofs)
	return e
}
