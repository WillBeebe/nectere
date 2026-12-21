package lookahead

import (
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead/internal/policy"
	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
	"github.com/WillBeebe/nectere/v2/cogitamus/recall"
)

func journal(edges ...recall.Edge) recall.Bank {
	var b recall.Bank
	for i, e := range edges {
		b.Next++
		b.Log = append(b.Log, recall.Fact{ID: b.Next, At: int64(i + 1), Edge: e})
	}
	return b
}
func place(s, v, o string) recall.Edge { return recall.Edge{Subject: s, Verb: v, Object: o} }
func setup(b recall.Bank) Problem {
	return Problem{Index: b.Locations(), Roots: []string{"spare key"}, Places: []string{"hall", "kitchen"}, Clock: 8, Window: 8}
}

func TestNoShortcutToStaleData(t *testing.T) {
	b := journal(place("spare key", "in", "bag"), place("bag", "at", "kitchen"), place("bag", "with", "lee"), place("lee", "at", "hall"), place("bag", "plan", "dana"))
	before := b.Clone()
	p := setup(b)
	if x, ok := p.Index.Lookup("Bag"); !ok || x.Revisions != 1 || x.ID != 3 {
		t.Fatal(x)
	}
	if r := p.FindAny(2, DepthFirst); r.Reads != 2 || r.Place != "" || r.Proof != nil {
		t.Fatal(r)
	}
	r := p.FindAny(3, DepthFirst)
	if r.Reads != 3 || r.Place != "hall" || len(r.Proof) != 3 || r.Proof[1].ID != 3 || !reflect.DeepEqual(before, b) {
		t.Fatal(r)
	}
	for i, o := range p.Rollouts() {
		if o.Distance != 3-i || o.Prefix.Depth != i {
			t.Fatal(i, o)
		}
	}
	if !b.Forget(3) || setup(b).FindAny(4, DepthFirst).Place != "" {
		t.Fatal("forgotten address reused")
	}
	if p.FindAny(3, DepthFirst).Place != "hall" {
		t.Fatal("published view changed")
	}
}

func TestFailClosed(t *testing.T) {
	for _, b := range []recall.Bank{
		journal(place("spare key", "near", "kitchen")),
		journal(place("spare key", "plan", "hall")),
		journal(place("spare key", "in", "bag"), place("bag", "on", "spare key")),
		journal(place("spare key", "in", "bag")),
		journal(place("spare key", "at", "unlisted")),
	} {
		p := setup(b)
		if r := p.FindAny(3, DepthFirst); r.Place != "" || r.Reads == 0 || r.Reads > 3 {
			t.Fatal(r)
		}
		for _, o := range p.Rollouts() {
			if o.Distance != 0 {
				t.Fatal(o)
			}
		}
	}
	b := journal(place("spare key", "at", "hall"))
	b.Log[0].From = "peer"
	if r := setup(b).FindAny(1, DepthFirst); r.Place != "" {
		t.Fatal("unverified peer", r)
	}
	b.Log[0].Proof = "verified"
	b.Log[0].At = 9
	if r := setup(b).FindAny(1, DepthFirst); r.Place != "" {
		t.Fatal("future fact", r)
	}
}
func TestAnyMustBeExplicit(t *testing.T) {
	c := Catalog{"key": setup(journal(place("spare key", "at", "hall")))}
	f := meaning.Frame{Op: "where", Subject: "key"}
	if c.Locate(f, false, 2, DepthFirst).Reads != 0 {
		t.Fatal("missing permission")
	}
	if c.Locate(f, true, 2, DepthFirst).Place != "hall" {
		t.Fatal("valid request")
	}
	f.Uncertain = true
	if c.Locate(f, true, 2, DepthFirst).Reads != 0 {
		t.Fatal("uncertain")
	}
	f.Uncertain = false
	f.Op = "forget"
	if c.Locate(f, true, 2, DepthFirst).Reads != 0 {
		t.Fatal("mutation")
	}
}
func TestFariAndSelector(t *testing.T) {
	for i := 0; i < 16; i++ {
		valid, loop, known, at := i&1 != 0, i&2 != 0, i&4 != 0, i&8 != 0
		want := policy.DecisionExtend
		if !valid || loop || known && !at {
			want = policy.DecisionDiscard
		} else if known {
			want = policy.DecisionAnswer
		}
		got, err := policy.Step(valid, loop, known, at)
		if got != want || err != nil {
			t.Fatal(i, got, err)
		}
	}
	var s Selector
	var n Network
	p := setup(journal(place("spare key", "at", "hall")))
	for i := 0; i < 800; i++ {
		r, used := s.Search(p, 1, &n)
		if r.Place != "hall" || r.Reads != 1 || used != (i%8 == 1) {
			t.Fatal(i, r, used)
		}
	}
	if s.attempts[0]+s.attempts[1] != len(s.history) {
		t.Fatal("window size")
	}
	s.Search(p, 0, &n)
	if s.turn != 800 {
		t.Fatal("zero budget was scored")
	}
}
func TestLearnedContinuation(t *testing.T) {
	var data []Outcome
	for range 200 {
		data = append(data, Outcome{Observed{Depth: 1, LastRecency: 1, Recency: 1}, 3}, Outcome{Observed{Depth: 1}, 0})
	}
	n := Fit(data, 13, false)
	a, b := data[0].Prefix, data[1].Prefix
	if n.Rank(a, 5) <= n.Rank(b, 5) || n.Rank(a, 5) <= n.Rank(a, 1) {
		t.Fatal("discounted success was not learned")
	}
}
