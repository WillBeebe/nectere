package main

import (
	"bytes"
	"os"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/experiments/inline-inquiry/inquiry"
	"github.com/WillBeebe/nectere/v2/experiments/inline-inquiry/internal/panel"
)

func TestReplay(t *testing.T) {
	for _, file := range []string{"results.csv", "holdout.csv"} {
		var got bytes.Buffer
		if err := report(&got, file == "holdout.csv"); err != nil {
			t.Fatal(err)
		}
		want, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Bytes(), want) {
			t.Fatal("unexpected change to", file)
		}
	}
}

func TestEnvironment(t *testing.T) {
	p := panel.New()
	for draw := 0; draw <= 16; draw++ {
		qs, batches := environment(p, draw, "matched")
		shift, again := environment(p, draw, "shifted")
		if !slices.Equal(batches, again) {
			t.Fatal("changed grouping")
		}
		seen := make(map[int]bool)
		for _, group := range batches {
			for i, id := range group {
				if seen[id] || id%2 != i%2 || group[i^1] != (id^1) {
					t.Fatal("root pairing", group)
				}
				seen[id] = true
				if shift[id].Hints != qs[(id+2)%len(qs)].Hints || shift[id].Start != qs[id].Start {
					t.Fatal("shift leaked to task")
				}
			}
		}
		if len(seen) != len(qs) {
			t.Fatal("lost a query")
		}
	}
}

func TestSameWork(t *testing.T) {
	p := panel.New()
	queries, batches := environment(p, 1, "matched")
	for _, ids := range batches {
		var qs [siblings]panel.Query
		for i, id := range ids {
			qs[i] = queries[id]
		}
		b := inquiry.Budget{Reads: 48, Rounds: 9}
		control, err := run(p, qs, 1, b, inquiry.Shared, nil)
		if err != nil {
			t.Fatal(err)
		}
		shift, err := run(p, qs, 1, b, inquiry.Shared, &control)
		if err != nil {
			t.Fatal(err)
		}
		for i, r := range shift.children {
			if r.Grants != control.children[(i+2)%siblings].Grants {
				t.Fatal("schedule mismatch")
			}
		}
		if control.usage.Reads != shift.usage.Reads || control.usage.Rounds != shift.usage.Rounds || control.usage.ChildRounds != shift.usage.ChildRounds {
			t.Fatal("cost mismatch")
		}
	}
}

func TestDecisionBoundary(t *testing.T) {
	s := search{q: panel.Query{Hints: [3]int{1, 2, 3}}}
	n := branch{lanes: [3]int{0, 0, 0}}
	for round, want := range []int64{0, 0, -mismatch, -3 * mismatch} {
		s.out.Rounds = round
		if got := s.bound(n, 3); got != want {
			t.Fatal(round, got, want)
		}
	}
	if s.bound(n, 1) != -mismatch {
		t.Fatal("unseen lane changed ranking")
	}
	s.best = branch{depth: 3, score: 0}
	s.pending = []branch{{depth: 1, seq: 1}, {depth: 1, seq: 2, prior: -1}}
	if s.Offer(3, false) != 1 || s.batch[0].seq != 1 {
		t.Fatal("must retain exactly the tied prefix")
	}
	if s.Offer(3, true) != 2 {
		t.Fatal("blind control gated on score")
	}
	s.best.score = 1
	if s.Offer(3, false) != 0 {
		t.Fatal("unnecessary probe")
	}
}
