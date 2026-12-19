// Package lookahead ranks alternative routes through an authorized memory
// snapshot. Only use FindAny for requests where any one item suffices.
// The caller, not the network, specifies the eligible roots and destination set.
package lookahead

import (
	"strings"

	"github.com/WillBeebe/nectere/cogitamus/lookahead/internal/policy"
	"github.com/WillBeebe/nectere/cogitamus/recall"
)

const MaxHops = 16

// Problem is immutable. Clock and Window use the journal's timestamp units.
// The index is built once at publication, outside the per-query read budget.
type Problem struct {
	Index         recall.LocationIndex
	Roots, Places []string
	Clock, Window int64
}

type Result struct {
	Root  string        `json:"root,omitempty"`
	Place string        `json:"place,omitempty"`
	Proof []recall.Fact `json:"proof,omitempty"`
	Reads int           `json:"reads"`
}

type path struct {
	root, head string
	facts      []recall.Fact
	stats      Observed
}

// Observed contains only features of edges already read. All sums are
// normalized by Depth at scoring time. Labels, names and endpoints stay hidden.
type Observed struct {
	Depth                                    int
	Recency, Revised, Peer, On, With, Inside float64
	LastRecency                              float64
}

type Rank func(Observed, int) float64

func DepthFirst(o Observed, _ int) float64   { return float64(o.Depth) }
func BreadthFirst(o Observed, _ int) float64 { return -float64(o.Depth) }
func Recent(o Observed, _ int) float64 {
	if o.Depth == 0 {
		return 0.5
	}
	return o.LastRecency
}

// Evidence is a nonlearned control using the same stability cues as the model.
func Evidence(o Observed, _ int) float64 {
	if o.Depth == 0 {
		return 0
	}
	return 2*o.Recency - o.Revised - o.Peer - 0.5*o.On + 0.15*float64(o.Depth)
}

func norm(s string) string {
	return strings.Join(strings.Fields(strings.ToLower(strings.ReplaceAll(s, "’", "'"))), " ")
}
func (p Problem) targets() map[string]bool {
	s := map[string]bool{}
	for _, x := range p.Places {
		if k := norm(x); k != "" {
			s[k] = true
		}
	}
	return s
}

// read spends exactly one lookup even for absent edges and cycles.
func (p Problem) read(r *path, places map[string]bool) policy.Decision {
	item, ok := p.Index.Lookup(r.head)
	f := item.Fact
	dest := norm(f.Object)
	loop := dest == norm(r.root)
	for _, prev := range r.facts {
		if dest == norm(prev.Object) {
			loop = true
			break
		}
	}
	valid := ok && f.Traceable() && f.At <= p.Clock && p.Window > 0 && len(r.facts) < MaxHops
	action, err := policy.Step(valid, loop, places[dest], f.Verb == "at")
	if err != nil || action == policy.DecisionDiscard {
		return policy.DecisionDiscard
	}
	r.facts = append(r.facts, f)
	r.head = f.Object
	o := &r.stats
	o.Depth++
	o.LastRecency = max(0, 1-(float64(p.Clock)-float64(f.At))/float64(p.Window))
	o.Recency += o.LastRecency
	if item.Revisions > 0 {
		o.Revised++
	}
	if f.From != "" {
		o.Peer++
	}
	switch f.Verb {
	case "on":
		o.On++
	case "with":
		o.With++
	case "inside":
		o.Inside++
	}
	return action
}

func (p Problem) FindAny(budget int, rank Rank) Result {
	if budget <= 0 || len(p.Roots) == 0 || len(p.Places) == 0 || p.Window <= 0 || rank == nil {
		return Result{}
	}
	places := p.targets()
	frontier := make([]path, 0, len(p.Roots))
	for _, id := range p.Roots {
		if norm(id) != "" {
			frontier = append(frontier, path{root: id, head: id})
		}
	}
	var out Result
	for out.Reads < budget && len(frontier) > 0 {
		best := 0
		score := rank(frontier[0].stats, budget-out.Reads)
		for i := 1; i < len(frontier); i++ {
			if v := rank(frontier[i].stats, budget-out.Reads); v > score {
				best, score = i, v
			}
		}
		r := &frontier[best]
		out.Reads++
		switch p.read(r, places) {
		case policy.DecisionAnswer:
			out.Root, out.Place, out.Proof = r.root, r.head, r.facts
			return out
		case policy.DecisionExtend:
			if len(r.facts) < MaxHops {
				continue
			}
		}
		frontier = append(frontier[:best], frontier[best+1:]...)
	}
	return out
}
