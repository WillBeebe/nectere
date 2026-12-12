package placement

import (
	"reflect"
	"testing"
)

func TestFairOrderRotatesRootsAndPreservesDepth(t *testing.T) {
	facts := []Candidate{{"a0", "a", 0}, {"b0", "b", 0}, {"a1", "a", 1}, {"a2", "a", 2}, {"b1", "b", 1}}
	before := append([]Candidate(nil), facts...)
	for _, tc := range []struct {
		cursor uint64
		deep   bool
		want   []int
	}{{0, false, []int{0, 1, 2, 4, 3}}, {1, false, []int{1, 0, 4, 2, 3}}, {0, true, []int{3, 4, 2, 1, 0}}} {
		if got := FairOrder(facts, tc.cursor, tc.deep); !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("order=%v want=%v", got, tc.want)
		}
	}
	if !reflect.DeepEqual(facts, before) {
		t.Fatal("mutated observations")
	}
}
func TestPlacementPolicyPrecedenceAndPressure(t *testing.T) {
	if ResolvePolicy(" mesh_only ", "local_only", "prefer_mesh") != "mesh_only" || ResolvePolicy("", "local_only", "prefer_mesh") != "local_only" || ResolvePolicy("", "", "prefer_mesh") != "prefer_mesh" {
		t.Fatal("precedence changed")
	}
	if LocalUnderPressure(PressureFacts{LocalActive: 1, LocalLimit: 2, TreeActive: 2, TreeLimit: 3}) {
		t.Fatal("spurious pressure")
	}
	if !LocalUnderPressure(PressureFacts{BucketFamilyFrozen: true}) || !LocalUnderPressure(PressureFacts{TreeActive: 3, TreeLimit: 3}) {
		t.Fatal("capacity pressure omitted")
	}
}
