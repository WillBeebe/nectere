package cogitamus

import (
	"slices"
	"testing"
)

func TestCoverageShadow(t *testing.T) {
	b := []Branch{{Name: "a", Neighbors: []string{"one", "two"}}, {Name: "b", Neighbors: []string{"three"}}, {Name: "c", Neighbors: []string{"one", "two"}}, {Name: "d", Neighbors: []string{"four"}}}
	f := []string{"a", "b", "c"}
	_, r, ok := ReviewShadow(b, f)
	if !ok || r.Before != 3 || r.After != 4 || !slices.Equal(f, []string{"a", "b", "c"}) {
		t.Fatal(r)
	}
	for _, invalid := range [][]string{nil, {"a", "b"}, {"a", "a", "b"}, {"a", "b", "missing"}} {
		if _, _, ok := ReviewShadow(b, invalid); ok {
			t.Fatal(invalid)
		}
	}
}
