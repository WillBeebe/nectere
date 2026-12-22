package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/experiments/inline-inquiry/internal/panel"
)

// The baseline charges a full restart and keeps both sets of completed paths.
// The winner and unresolved flag come only from the final search.
func TestMemoriaControls(t *testing.T) {
	// WillBeebe/memoria@9e3f37e7c65404e649cb95715be3ed46c4cfa02c
	// beam/conditional/results.csv, including the original header and row order.
	want, err := os.ReadFile("testdata/conditional.csv")
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprintf("%x", sha256.Sum256(want)) != "46756c9e8e449e13c87d0f70363f46d6adb165ddc21c5146dcd5bf888ce9a88b" {
		t.Fatal("Memoria control fixture changed")
	}
	var got bytes.Buffer
	fmt.Fprintln(&got, "wording,checks,policy,queries,exact,covered,reads,rounds,maxReads,maxRounds,restarts,unresolved,differentFromTwelve")
	p := panel.New()
	queries := p.Queries()
	for wording, name := range []string{"original", "reworded"} {
		for _, checks := range []string{"absent", "matched", "shifted"} {
			type totals struct {
				exact, covered, reads, rounds, maxReads, maxRounds int
				restarts, unresolved, different                    int
			}
			var rows [5]totals
			for i, q := range queries {
				switch checks {
				case "absent":
					q.Hints = [3]int{-1, -1, -1}
				case "shifted":
					q.Hints = queries[(i+2)%len(queries)].Hints
				}
				fixed := replayOne(p, q, wording, 1, 3)
				one := replayOne(p, q, wording, 1, 6)
				three := replayOne(p, q, wording, 3, 6)
				twelve := replayOne(p, q, wording, 12, 6)
				conditional := one
				if one.Unresolved {
					conditional = three
					conditional.Reads += one.Reads
					conditional.Rounds += one.Rounds
					conditional.Completed = slices.Concat(one.Completed, three.Completed)
					rows[4].restarts++
				}
				truth := p.Truth(i)
				for j, r := range [...]result{fixed, one, three, twelve, conditional} {
					row := &rows[j]
					if r.Path == truth {
						row.exact++
					}
					if slices.Contains(r.Completed, truth) {
						row.covered++
					}
					if r.Unresolved {
						row.unresolved++
					}
					if r.Path != twelve.Path {
						row.different++
					}
					row.reads += r.Reads
					row.rounds += r.Rounds
					row.maxReads = max(row.maxReads, r.Reads)
					row.maxRounds = max(row.maxRounds, r.Rounds)
				}
			}
			for j, label := range []string{"fixed", "one", "three", "twelve", "conditional"} {
				x := rows[j]
				fmt.Fprintf(&got, "%s,%s,%s,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d\n", name, checks, label, len(queries), x.exact, x.covered, x.reads, x.rounds, x.maxReads, x.maxRounds, x.restarts, x.unresolved, x.different)
			}
		}
	}
	if !bytes.Equal(got.Bytes(), want) {
		t.Fatalf("Go replay differs from testdata/conditional.csv:\n%s", got.Bytes())
	}
}
