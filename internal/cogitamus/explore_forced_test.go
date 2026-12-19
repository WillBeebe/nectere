package cogitamus

import (
	"fmt"
	"slices"
	"testing"
)

func TestExploreForcedBranch(t *testing.T) {
	branches := []Branch{
		{Name: "a", Neighbors: []string{"aa"}, Reworked: true},
		{Name: "b", Neighbors: []string{"ba", "bb", "bc"}, Reworked: true},
		{Name: "c", Neighbors: []string{"ca", "cb"}, Reworked: true},
		{Name: "d", Neighbors: []string{"da", "db", "dc", "dd"}, Reworked: true},
	}
	for n := 1; n <= len(branches); n++ {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			// Reproduce the original all-signed traversal. Disjoint neighborhoods
			// mean each remaining branch always has zero known neighbors.
			frontier := slices.Clone(branches[:n])
			want := Memory{Seen: []string{"prior"}}
			for range min(3, n) {
				req := []uint16{exploreOp}
				for _, b := range frontier {
					req = append(req, uint16(len(b.Neighbors)), 0)
				}
				i, err := chooseBranch(req, len(frontier))
				if err != nil {
					t.Fatal(err)
				}
				want.Seen = append(want.Seen, frontier[i].Neighbors...)
				want.Reworked = append(want.Reworked, frontier[i].Name)
				frontier = slices.Delete(frontier, i, i+1)
			}

			before := Stats()
			got, found, err := Explore(branches[:n], Memory{Seen: []string{"prior"}})
			after := Stats()
			if err != nil || !found || !slices.Equal(got.Seen, want.Seen) || !slices.Equal(got.Reworked, want.Reworked) {
				t.Fatalf("got %+v found=%t err=%v, signed traversal %+v", got, found, err, want)
			}
			rounds := uint64(n - 1)
			a, b := after.Operations["explore"], before.Operations["explore"]
			if after.VoteRounds-before.VoteRounds != rounds || a.Inference.Count-b.Inference.Count != 3*rounds ||
				a.SignedRoundTrip.Count-b.SignedRoundTrip.Count != 3*rounds || a.Errors != b.Errors {
				t.Fatalf("votes=%d inference=%d signed=%d errors=%d, want %d three-reader rounds",
					after.VoteRounds-before.VoteRounds, a.Inference.Count-b.Inference.Count,
					a.SignedRoundTrip.Count-b.SignedRoundTrip.Count, a.Errors-b.Errors, rounds)
			}
		})
	}
}

func TestExploreForcedBranchValidation(t *testing.T) {
	bad := Branch{Name: "bad", Neighbors: make([]string, MaxNeighbors+1)}
	if _, _, err := Explore([]Branch{bad}, Memory{}); err == nil {
		t.Fatal("accepted oversized singleton neighborhood")
	}
}
