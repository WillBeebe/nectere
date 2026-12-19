package cogitamus

import (
	"fmt"
	"reflect"
	"testing"
)

// Compare against the signed, all-reader control on identical snapshots.
// This is a parity check, not an estimate of worker quality.
func TestSwarmGraphParity(t *testing.T) {
	var rounds, pairs, retries, signed uint64
	for seed := range 128 {
		n := 1 + seed%MaxBranches
		branches := make([]Branch, n)
		for i := range branches {
			b := Branch{Name: fmt.Sprint(i), Reworked: (seed+i)%4 == 0}
			for j := range (seed/MaxBranches + 3*i) % 7 {
				b.Neighbors = append(b.Neighbors, fmt.Sprint((i*seed+j)%11))
			}
			branches[i] = b
		}
		prior := Memory{Seen: []string{"2", "3", "5"}, Reworked: []string{"1", "4"}}
		want, rework, err := Explore(branches, prior)
		if err != nil {
			t.Fatal(err)
		}
		before := Stats()
		got, observed, err := ExploreSwarm(t.Context(), branches, prior)
		after := Stats()
		if err != nil || !reflect.DeepEqual(got, want) || observed != rework {
			t.Fatalf("case %d: %v %t %v, want %v %t", seed, got, observed, err, want, rework)
		}
		rounds += uint64(min(3, n-1))
		pairs += after.SwarmGraph.SettledPairs - before.SwarmGraph.SettledPairs
		retries += after.SwarmGraph.ThirdReads - before.SwarmGraph.ThirdReads
		signed += after.Operations["explore"].SignedRoundTrip.Count - before.Operations["explore"].SignedRoundTrip.Count
	}
	if pairs != 286 || retries != 2 || rounds != pairs+retries || signed != 2*rounds+retries {
		t.Fatalf("rounds %d pairs %d third %d signed %d", rounds, pairs, retries, signed)
	}
	t.Logf("128 matched traversals, %d votes, %d pairs, %d third reads, %d vs %d signed calls", rounds, pairs, retries, signed, 3*rounds)
}

func TestSwarmGraphReaderBounds(t *testing.T) {
	if _, _, err := ExploreSwarm(t.Context(), make([]Branch, MaxSwarmBranches+1), Memory{}); err == nil {
		t.Fatal("accepted oversized snapshot")
	}
	if _, err := rankBranches(0, make([]uint16, 2*(MaxSwarmBranches+1))); err == nil {
		t.Fatal("accepted oversized frame")
	}
	if _, _, err := Explore(make([]Branch, MaxBranches+1), Memory{}); err == nil {
		t.Fatal("expanded historical control")
	}
}
