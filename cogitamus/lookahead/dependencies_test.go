package lookahead

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func TestDependenciesReconsiderAfterVisit(t *testing.T) {
	graph := []Branch{
		{Name: "first", Neighbors: []string{"one", "two"}},
		{Name: "repeat", Neighbors: []string{"one"}},
		{Name: "last", Neighbors: []string{"two", "three"}},
	}
	n := 0
	got, err := Dependencies(t.Context(), graph, Memory{}, func(pairs []uint16) (int, error) {
		n++
		if n == 1 && !slices.Equal(pairs, []uint16{2, 0, 1, 0, 2, 0}) || n == 2 && !slices.Equal(pairs, []uint16{1, 1, 2, 1}) {
			t.Fatalf("incorrect snapshot for vote %d: %v", n, pairs)
		}
		return n - 1, nil
	})
	if err != nil || n != 2 || !slices.Equal(got.Focus, []string{"first", "last"}) || len(got.Memory.Seen) != 3 {
		t.Fatalf("got %+v after %d rounds: %v", got, n, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	got, err = Dependencies(ctx, graph, Memory{}, func(pairs []uint16) (int, error) { cancel(); return 0, nil })
	if !errors.Is(err, context.Canceled) || len(got.Memory.Seen) > 0 || len(got.Focus) > 0 {
		t.Fatalf("partial recall: %+v %v", got, err)
	}
	if _, err = Dependencies(t.Context(), graph, Memory{}, func([]uint16) (int, error) { return len(graph), nil }); err == nil {
		t.Fatal("invalid reader accepted")
	}
}

func TestWaveBounds(t *testing.T) {
	var visits [MaxLanes]int
	read := func(i int) { visits[i]++ }
	if Wave(0, 1, read) || Wave(1, 0, read) || Wave(MaxLanes+1, 3, read) || !Wave(MaxLanes, 5, read) {
		t.Fatal("incorrect wave bounds")
	}
	for _, n := range visits {
		if n != 1 {
			t.Fatal(visits)
		}
	}
}
