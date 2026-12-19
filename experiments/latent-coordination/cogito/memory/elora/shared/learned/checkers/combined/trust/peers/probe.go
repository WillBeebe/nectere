//go:build ignore

package main

import (
	"fmt"
	"math"
	"os"
)

// Exact same rule as the previous local arm. Its key order is relative
// to the selected one-ply fallback, independent of candidate presentation.
func priorChoice(m [2]move, base int, tab table) int {
	a, b := assess(m[base], true), assess(m[1-base], true)
	if math.Abs(b.exchange-a.exchange) >= .12 {
		if b.exchange > a.exchange {
			return 1 - base
		}
		return base
	}
	if tab[contextKey(3, a, b)] != 0 {
		return 1 - base
	}
	return base
}
func probe(g *gpu, b book, cmd string) {
	must(os.Mkdir("results", 0700))
	var stats []logRow
	if cmd == "coldA" || cmd == "coldB" {
		i := int(cmd[4] - 'A')
		s := settings{arm: cmd[4:] + "_taught", stage: "eval", seed: 240001, focus: i}
		s.nets[i] = new(head)
		read("own.json", s.nets[i])
		s.rules = receive("inbox", 1-i, false)
		stats = append(stats, batch(g, b, s, nil))
	} else {
		policy := bank{Live: reopen("reference", "active")}
		var nets [2]*head
		var lessons [2][]rule
		for i, dir := range []string{"A", "B"} {
			nets[i] = new(head)
			read(dir+"/refine.json", nets[i])
			lessons[i] = receive(dir, i, false)
		}
		arms := []string{"A", "B", "A_taught", "B_taught"}
		for j := range 10 {
			for k := range arms {
				arm := arms[(j+k)%len(arms)]
				i := int(arm[0] - 'A')
				s := settings{arm: arm, stage: "eval", seed: 240001 + uint64(j), focus: i, reference: policy}
				s.nets[i] = nets[i]
				if len(arm) > 1 {
					s.rules = lessons[1-i]
				}
				r := batch(g, b, s, nil)
				fmt.Println(s.seed, arm, r.Wins, r.Accept, r.MS)
				stats = append(stats, r)
			}
		}
	}
	dump("results/batches.json", stats)
}
