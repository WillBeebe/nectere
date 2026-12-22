package panel

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"
)

func TestMemoriaPanel(t *testing.T) {
	p := New()
	queries := p.Queries()
	if len(queries) != 128 {
		t.Fatalf("got %d queries", len(queries))
	}
	var exact [2]int
	wrongLanes := 0
	var targets [][3]int
	for i, q := range queries {
		truth := p.Truth(i)
		targets = append(targets, truth)
		for j, id := range truth {
			if q.Hints[j] != p.Lane(id) {
				wrongLanes++
			}
		}
		for w := range 2 {
			key := q.Start
			var path [3]int
			for j := range path {
				id, _, ok := p.Candidate(w, key, 0)
				if !ok {
					t.Fatal("missing candidate")
				}
				path[j] = id
				key = p.Next(id, q.Direction)
			}
			if path == truth {
				exact[w]++
			}
		}
	}
	// Exact target digest and measured controls from Memoria beam/results/summary.json.
	b, err := json.Marshal(targets)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprintf("%x", sha256.Sum256(append(b, '\n'))) != "bbeeab6b496fbc15b3fd552ab8dfb50095666965937af642d369f7465312236b" {
		t.Fatal("target order drifted")
	}
	if exact != [2]int{32, 62} || wrongLanes != 43 {
		t.Fatalf("greedy=%v lane errors=%d", exact, wrongLanes)
	}
}

func TestRanks(t *testing.T) {
	p := New()
	for w := range 2 {
		for key := range cards {
			var previous int64
			for rank := range 24 {
				id, score, ok := p.Candidate(w, key, rank)
				if !ok || id < 0 || id >= cards || score > previous {
					t.Fatal(w, key, rank, id, score)
				}
				previous = score
			}
		}
	}
	if _, _, ok := p.Candidate(0, 0, 24); ok {
		t.Fatal("accepted rank outside frontier")
	}
}

func TestDisjointHoldout(t *testing.T) {
	seen := make(map[int]bool)
	p := New()
	for i := range p.Queries() {
		for _, id := range p.Truth(i) {
			seen[id] = true
		}
	}
	h := Holdout()
	if len(h.Queries()) != 256 {
		t.Fatal("incomplete holdout")
	}
	for i := 0; i < 256; i += 2 {
		a, b := h.Truth(i), h.Truth(i+1)
		if a[0] != b[0] {
			t.Fatal("directions lost their shared root")
		}
		for _, id := range []int{a[0], a[1], a[2], b[1], b[2]} {
			if seen[id] {
				t.Fatal("target overlap", id)
			}
			seen[id] = true
		}
	}
}
