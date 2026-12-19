//go:build ignore

package main

import (
	"fmt"
	"maps"
	"os"
	"slices"
)

type ablation struct {
	Removed       int
	Wins          int
	BySeed        []int
	Gains, Losses int
}

func ablate(g *gpu, book book, b bank) {
	rules := table{}
	for k, v := range loadRules("draft") {
		if k/1000 == 1 {
			rules[k] = v
		}
	}
	require(len(rules) == 30)
	must(os.Mkdir("selection", 0700))
	var summary []ablation
	active := table{}
	var control [4][games]bool
	for _, k := range append([]int{0}, slices.Sorted(maps.Keys(rules))...) {
		b.Live = maps.Clone(rules)
		delete(b.Live, k)
		r := ablation{Removed: k}
		for i := range 4 {
			var won [games]bool
			m := run(g, book, b, "trust", 140001+uint64(i), nil, &won)
			if k == 0 {
				control[i] = won
			}
			r.Wins += m.Wins
			r.BySeed = append(r.BySeed, m.Wins)
			for j, v := range won {
				if v && !control[i][j] {
					r.Losses++
				}
				if !v && control[i][j] {
					r.Gains++
				}
			}
		}
		if k != 0 {
			require(r.Gains-r.Losses == summary[0].Wins-r.Wins)
			if r.Gains > r.Losses {
				active[k] = rules[k]
			}
		}
		fmt.Println("rule", k, "gain", r.Gains-r.Losses)
		summary = append(summary, r)
	}
	dump("selection/ablations.json", summary)
	dump("selection/paired.json", active)
	if len(active) > 0 {
		persist("selection", "paired", active)
	}
}
func loadSelection() table {
	actual := reopen("selection", "paired")
	var expected table
	read("selection/paired.json", &expected)
	require(maps.Equal(actual, expected))
	return actual
}
func follow(g *gpu, book book, b bank) {
	b.Live = loadRules("active")
	b.Draft = loadRules("draft")
	b.Paired = loadSelection()
	must(os.Mkdir("results", 0700))
	arms := []string{"exact", "trust", "draft", "blind", "exchange", "paired", "route", "local"}
	var stats []metrics
	for i := range 10 {
		for j := range arms {
			arm := arms[(i*3+j)%len(arms)]
			stats = append(stats, run(g, book, b, arm, 150001+uint64(i), nil, nil))
		}
	}
	dump("results/batches.json", stats)
}
