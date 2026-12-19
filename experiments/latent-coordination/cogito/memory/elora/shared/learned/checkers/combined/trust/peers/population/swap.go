//go:build ignore

package main

import (
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
)

// Additional control. Preserve the total number of lessons for each model
// and the number of teachers in each cluster, but disrupt the assignments.
func reassign() {
	var ids preferences
	read("ranking/teachers.json", &ids)
	type slot struct{ k, j int }
	var slots []slot
	var before [games]int
	var original [groups][games]bool
	for k, row := range ids {
		for j, id := range row {
			slots = append(slots, slot{k, j})
			before[id]++
			original[k][id] = true
		}
	}
	rng := rand.New(rand.NewPCG(7719, 6430))
	for range 100 * len(slots) {
		a, b := slots[rng.IntN(len(slots))], slots[rng.IntN(len(slots))]
		i, j := ids[a.k][a.j], ids[b.k][b.j]
		if slices.Contains(ids[b.k], i) || slices.Contains(ids[a.k], j) {
			continue
		}
		ids[a.k][a.j], ids[b.k][b.j] = j, i
	}
	var after [games]int
	common := 0
	for k, row := range ids {
		for _, id := range row {
			after[id]++
			if original[k][id] {
				common++
			}
		}
	}
	require(before == after)
	fmt.Println("degree-preserving control", len(slots), "assignments", common, "unchanged")
	must(os.Mkdir("reassigned", 0700))
	must(os.Mkdir("reassigned/ranking", 0700))
	dump("reassigned/ranking/teachers.json", ids)
}
func swapGames(g *gpu, b book) {
	nets := new(population)
	unpack("models/refined.json.gz", nets)
	decisions := receiveCouncil("teachers", false)
	must(os.Mkdir("results", 0700))
	var rows []logRow
	for i := range 50 {
		cfg := playMode{tag: "reassigned", nets: nets, seed: uint64(350001 + i), decide: decisions.decision}
		rows = append(rows, playOne(g, b, cfg, nil))
	}
	dump("results/batches.json", rows)
}
func init() {
	commands["reassign"] = reassign
	commands["swap"] = func() { useGPU(swapGames) }
}
