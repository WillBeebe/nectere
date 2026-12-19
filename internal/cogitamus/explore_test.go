package cogitamus

import (
	"fmt"
	"slices"
	"testing"
)

func TestFariReadersUseTrimmedMemory(t *testing.T) {
	// A high-degree but already explored branch has less to teach. There is
	// evidence of rework only there; three useful fresh probes exclude it.
	branches := []Branch{
		{Name: "old", Neighbors: []string{"a", "b", "c", "d", "e", "f"}, Reworked: true},
		{Name: "x", Neighbors: []string{"g", "h", "i"}},
		{Name: "y", Neighbors: []string{"j", "k", "l"}},
		{Name: "z", Neighbors: []string{"m", "n", "o"}},
	}
	cold, found, err := Explore(branches, Memory{})
	if err != nil || !found || !slices.Contains(cold.Seen, "a") {
		t.Fatalf("cold memory %v rework %t, err %v", cold, found, err)
	}
	prior := slices.Clone(branches[0].Neighbors)
	for len(prior) < maxRemembered {
		prior = append(prior, fmt.Sprint(len(prior)))
	}
	got, found, err := Explore(branches, Memory{Seen: prior})
	if err != nil || found || len(got.Seen) != maxRemembered || !slices.Contains(got.Seen, "o") || slices.Contains(got.Seen, "a") {
		t.Fatalf("warm memory %v rework %t, err %v", got, found, err)
	}
	got, found, err = Explore(branches, Memory{Seen: prior, Reworked: cold.Reworked})
	if err != nil || !found || !slices.Contains(got.Reworked, "old") {
		t.Fatalf("forgot verified rework: %+v %v", got, err)
	}
	branches[0].Reworked = false
	got, found, err = Explore(branches, got)
	if err != nil || found || len(got.Reworked) > 0 {
		t.Fatalf("retained stale rework: %+v %v", got, err)
	}
	if prior[0] != "a" || branches[0].Name != "old" {
		t.Fatal("mutated caller's snapshot")
	}
}

func TestFariControllerFrames(t *testing.T) {
	peers, err := participants()
	if err != nil {
		t.Fatal(err)
	}
	for reader := 0; reader <= 3; reader++ {
		query := []uint16{exploreOp, 1, 0, 6, 0}
		if reader == 0 {
			query = []uint16{taperOp, 1, 4}
		}
		f, err := consult(reader, query)
		if err != nil || f.Kind != "say" || f.Sender != peers[reader+1].pub.ID() || f.Seq != 2 || f.Root == "" || f.ID == "" {
			t.Fatalf("reader %d frame %+v err %v", reader, f, err)
		}
		if reader > 0 && !slices.Equal(f.Tokens, []uint16{exploreOp, 1}) {
			t.Fatalf("unexpected branch %v", f.Tokens)
		}
	}
}

func BenchmarkFariGraphDecision(b *testing.B) {
	branches := make([]Branch, MaxBranches)
	for i := range branches {
		for j := range MaxNeighbors {
			branches[i].Neighbors = append(branches[i].Neighbors, fmt.Sprint(i+j))
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := Explore(branches, Memory{}); err != nil {
			b.Fatal(err)
		}
		if _, _, _, err := Taper(4, 3); err != nil {
			b.Fatal(err)
		}
	}
}
