package scoring

import (
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/freeform"
)

func TestCompareRepeatedRoles(t *testing.T) {
	ref := []freeform.Task{
		{ID: "a", Role: "survey", Purpose: "café"},
		{ID: "b", Role: "survey", Purpose: "bakery"},
		{ID: "c", Role: "design", Purpose: "menu", Depends: []string{"a"}},
	}
	pred := []freeform.Task{
		{ID: "1", Role: "survey", Purpose: "Café, bakery"},
		{ID: "2", Role: "survey", Purpose: "CAFÉ café"},
		{ID: "3", Role: "design", Purpose: "options", Depends: []string{"1"}},
	}
	// Globally optimal overlap leaves a for prediction 2 even though
	// matching a to prediction 1 would make the dependency correct.
	m, ids := Compare(pred, ref)
	if !slices.Equal(ids, []int{2, 1, 3}) || m.RoleF1 != 1 || m.EdgeF1 != 0 || m.Exact != 0 || m.Score != .5 {
		t.Fatalf("wrong dependency: %+v %v", m, ids)
	}
	pred[2].Depends[0] = "2"
	fixed, fixedIDs := Compare(pred, ref)
	if !slices.Equal(ids, fixedIDs) || fixed.Links != 1 || fixed.Exact != 1 || fixed.Score != 1 {
		t.Fatalf("correct dependency: %+v %v", fixed, fixedIDs)
	}
}

func TestCompareCountsAllUnmatchedNodesAndEdges(t *testing.T) {
	ref := []freeform.Task{
		{ID: "a", Role: "survey", Purpose: "oak"},
		{ID: "b", Role: "design", Purpose: "layout", Depends: []string{"a"}},
	}
	pred := []freeform.Task{
		{ID: "1", Role: "survey", Purpose: "pine"},
		{ID: "2", Role: "survey", Purpose: "oak"},
		{ID: "3", Role: "measure", Purpose: "layout"},
		{ID: "4", Role: "design", Purpose: "plan", Depends: []string{"1", "2", "3"}},
	}
	m, ids := Compare(pred, ref)
	want := Metrics{Expected: 2, Predicted: 4, Roles: 2, WantEdges: 1, GotEdges: 3, Links: 1, RoleF1: 2.0 / 3, EdgeF1: .5}
	want.Score = (want.RoleF1 + want.EdgeF1) / 2
	if !slices.Equal(ids, []int{0, 1, 0, 2}) || m != want {
		t.Fatalf("extra predictions: %+v %v", m, ids)
	}
	reverse, ids := Compare(ref, pred)
	want.Expected, want.Predicted = want.Predicted, want.Expected
	want.WantEdges, want.GotEdges = want.GotEdges, want.WantEdges
	if !slices.Equal(ids, []int{2, 4}) || reverse != want {
		t.Fatalf("missing predictions: %+v %v", reverse, ids)
	}
}

func TestCompareCountsOnlyDirectLinks(t *testing.T) {
	ref := []freeform.Task{
		{ID: "a", Role: "scope", Purpose: "budget"},
		{ID: "b", Role: "survey", Purpose: "costs", Depends: []string{"a"}},
		{ID: "c", Role: "design", Purpose: "itinerary", Depends: []string{"b"}},
	}
	pred := slices.Clone(ref)
	pred[2].Depends = []string{"a"}
	m, _ := Compare(pred, ref)
	if m.Links != 1 || m.EdgeF1 != .5 || m.Score != .75 || m.Exact != 0 {
		t.Fatalf("credited an indirect link: %+v", m)
	}
}

func TestPoolSumsCountsBeforeScoring(t *testing.T) {
	tasks := []freeform.Task{{ID: "a", Role: "scope", Purpose: "budget"}, {ID: "b", Role: "survey", Purpose: "costs"}}
	perfect, _ := Compare(tasks, tasks)
	if perfect.Score != 1 || perfect.WantEdges != 0 || perfect.GotEdges != 0 {
		t.Fatalf("edgeless pair: %+v", perfect)
	}
	miss := Metrics{Expected: 4, Predicted: 4, Roles: 2, WantEdges: 3, GotEdges: 3, Links: 1}
	got := Pool([]Metrics{perfect, miss, perfect})
	want := Metrics{Expected: 8, Predicted: 8, Roles: 6, Exact: 2, WantEdges: 3, GotEdges: 3, Links: 1, RoleF1: .75, EdgeF1: 1.0 / 3}
	want.Score = (want.RoleF1 + want.EdgeF1) / 2
	if got != want {
		t.Fatalf("pooled metrics: %+v", got)
	}
}

func TestBootstrapPairedPromptScores(t *testing.T) {
	high := Metrics{Expected: 2, Predicted: 2, Roles: 2, WantEdges: 1, GotEdges: 1, Links: 1}
	low := Metrics{Expected: 3, Predicted: 3, Roles: 0, WantEdges: 2, GotEdges: 2, Links: 0}
	panel := []Metrics{high, low}
	ci, delta := Bootstrap(panel, panel)
	if ci != [2]float64{0, 1} || delta != [2]float64{0, 0} {
		t.Fatalf("identical panels: %v %v", ci, delta)
	}
	ci, delta = Bootstrap([]Metrics{low}, []Metrics{high})
	if ci != [2]float64{0, 0} || delta != [2]float64{-1, -1} {
		t.Fatalf("student minus baseline: %v %v", ci, delta)
	}
}
