package main

import (
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

// Record observations only after forecasts are fixed and scored. The
// ternary outcome is under, equal or over the reference count.
func publish(dir string, dev bool, r *result) {
	r.Room = "freeform-heldout"
	if dev {
		r.Room = "freeform-dev"
	}
	var batches []memoria.Batch
	var counts [3][3][3]int
	for i, c := range r.Cases {
		b := memoria.Batch{ID: fmt.Sprintf("request-%03d", i+1)}
		observe := func(j, a, q, x, y int) {
			k := cmp.Compare(x, y) + 1
			b.Events[j] = memoria.Event{A: a, B: q, Outcome: k}
			counts[a][q][k]++
		}
		n := func(tasks []task, role string) int {
			count := 0
			for _, t := range tasks {
				if t.Role == role {
					count++
				}
			}
			return count
		}
		for j, role := range []string{"scope", "survey", "measure", "diagnose", "design", "repair", "validate", "compare", "explain", "synthesize"} {
			group := 0
			if j >= 4 {
				group++
			}
			if j >= 7 {
				group++
			}
			observe(j, group, 0, n(c.Student, role), n(c.Reference, role))
		}
		m := c.Scores["student"]
		observe(10, 0, 1, m.Predicted, m.Expected)
		observe(11, 1, 1, m.GotEdges, m.WantEdges)
		batches = append(batches, b)
	}
	path := filepath.Join(dir, "rooms")
	r.Version = must(memoria.Current(path, r.Room))
	if r.Version == "" {
		r.Version = must(memoria.Publish(path, r.Room, "", batches))
	}
	reader := must(memoria.Open(os.DirFS(path), r.Room, r.Version))
	for i, a := range counts {
		for j, row := range a {
			q := must(reader.Query(i, j))
			if q.Writers != len(batches) || !slices.Equal(q.Counts[:], row[:]) {
				panic("room differs from verified evidence")
			}
		}
	}
}
