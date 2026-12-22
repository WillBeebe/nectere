package lookahead

import (
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/recall"
)

func laneFixture() Problem {
	var roots []string
	var edges []recall.Edge
	for i := range 24 {
		name := fmt.Sprintf("object %d", i)
		roots = append(roots, name)
		for depth := range 2 + i%6 {
			next := fmt.Sprintf("layer %d of %d", depth, i)
			edges = append(edges, place(name, "in", next))
			name = next
		}
		if i == 19 || i == 22 {
			edges = append(edges, place(name, "at", "hall"))
		} else if i%3 == 0 {
			edges = append(edges, place(name, "in", roots[i]))
		}
	}
	return Problem{Index: journal(edges...).Locations(), Roots: roots, Places: []string{"hall"}, Clock: 200, Window: 200}
}

func TestLaneSerialParity(t *testing.T) {
	p := laneFixture()
	p.Roots = append([]string{" ", "object 0"}, p.Roots...)
	// Score depends on depth, age and remaining budget, including the
	// transition from a saturated horizon to the final seven reads.
	n := &Network{}
	n.W[0][0], n.W[0][1], n.W[0][3] = -2, 2, -1
	n.W[1][1], n.W[1][3] = -1, 1
	n.Head[0], n.Head[1] = 1, 0.75
	for budget := 0; budget <= 140; budget++ {
		got, rounds := (Lanes{Width: 1, Workers: 6, Model: n}).Search(p, budget)
		want := p.FindAny(budget, n.Rank)
		if !reflect.DeepEqual(got, want) || rounds != want.Reads {
			t.Fatalf("budget %d, got %+v in %d rounds, want %+v", budget, got, rounds, want)
		}
	}
}

func TestLaneChargeAndOrder(t *testing.T) {
	p := setup(journal(
		place("a", "in", "box"), place("b", "in", "bag"),
		place("box", "at", "hall"), place("bag", "at", "kitchen"),
		place("loop", "in", "loop2"), place("loop2", "in", "loop"),
		place("c", "in", "d"), place("d", "in", "coat"), place("coat", "at", "hall"),
	))
	p.Clock = 9
	p.Roots = []string{"a", " A ", "b", "loop", "missing", "c"}
	n := &Network{}
	for _, workers := range []int{1, 2, 24, 100} {
		l := Lanes{Width: 24, Workers: workers, Model: n}
		// Five distinct first reads, then the first live root receives the
		// sole remaining read. Full waves pay for concurrent work on c, too.
		if got, rounds := l.Search(p, 6); got.Reads != 6 || rounds != 2 || got.Root != "a" || got.Place != "hall" {
			t.Fatal(workers, got, rounds)
		}
		if got, rounds := l.Search(p, 32); got.Reads != 9 || rounds != 2 || got.Root != "a" || len(got.Proof) != 2 {
			t.Fatal(workers, got, rounds)
		}
		// Simultaneous valid proofs use the pre-wave priority, even if a
		// lower-priority worker finishes first.
		n.W[0][3], n.Head[0] = 1, 1
		if got, rounds := l.Search(p, 32); got.Root != "b" || got.Place != "kitchen" || got.Reads != 9 || rounds != 2 {
			t.Fatal(workers, got, rounds)
		}
		n.Head[0] = 0
	}
	p.Roots = []string{"missing", "loop"}
	if got, rounds := (Lanes{Width: 4, Workers: 2, Model: n}).Search(p, 32); got.Reads != 3 || rounds != 2 || got.Place != "" || len(got.Proof) != 0 {
		t.Fatal(got, rounds)
	}
}

func TestLaneLimits(t *testing.T) {
	p := laneFixture()
	n := &Network{}
	for _, l := range []Lanes{{0, 4, n}, {4, 0, n}, {4, 4, nil}} {
		if r, rounds := l.Search(p, 64); r.Reads != 0 || rounds != 0 {
			t.Fatal(l, r, rounds)
		}
	}
	p.Roots = append(p.Roots, "missing")
	if got, rounds := (Lanes{100, 100, n}).Search(p, 25); got.Reads != 25 || rounds != 2 || got.Place != "" {
		t.Fatal(got, rounds)
	}
}

func TestLaneWorkerParity(t *testing.T) {
	p := laneFixture()
	n := &Network{}
	n.Head[0], n.W[0][1], n.W[0][3] = 1, -1, 1.5
	var all sync.WaitGroup
	for _, width := range []int{4, 8, 24} {
		for _, budget := range []int{1, 7, 32, 64, 127, 192} {
			want, waves := (Lanes{width, 1, n}).Search(p, budget)
			if want.Reads > budget || waves > want.Reads || want.Reads > width*waves {
				t.Fatal(width, budget, want, waves)
			}
			for _, workers := range []int{2, 4, 24} {
				all.Go(func() {
					got, rounds := (Lanes{width, workers, n}).Search(p, budget)
					if rounds != waves || !reflect.DeepEqual(got, want) {
						t.Errorf("width %d budget %d workers %d got %+v in %d rounds, want %+v in %d", width, budget, workers, got, rounds, want, waves)
					}
				})
			}
		}
	}
	all.Wait()
}

func TestLaneProofOwnership(t *testing.T) {
	p := laneFixture()
	l := Lanes{Width: 24, Workers: 1, Model: &Network{}}
	first, _ := l.Search(p, 192)
	if len(first.Proof) == 0 {
		t.Fatal("no proof")
	}
	snapshot := first.Proof[0]
	for i := 0; i < 50; i++ {
		got, _ := l.Search(p, 192)
		if got.Proof[0] != snapshot {
			t.Fatal("workspace leaked")
		}
		got.Proof[0].Subject = "altered by caller"
	}
	if first.Proof[0] != snapshot {
		t.Fatal("previous proof changed")
	}
}
