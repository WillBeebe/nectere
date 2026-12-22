package main

import (
	"fmt"
	"os"
	"sync"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
	mux "github.com/WillBeebe/nectere/v2/cogitamus/parallel"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/lookahead/worlds"
)

var limits = []int{32, 64, 128, 192}
var widths = []int{1, 2, 4, 8, 12, 24}

const laneFitSeed = 830157
const laneTestSeed = 579231
const laneFitSize = 512
const laneTestSize = 1024

type widthEval struct {
	Width int          `json:"selected"`
	Fit   []mux.Sample `json:"calibration"`
	Test  []mux.Sample `json:"test"`
}
type widthTable map[int]widthEval

func pathSweep(model *lookahead.Network, seed int64, n int) map[int][]mux.Sample {
	rows := make(map[int][]mux.Sample)
	for _, cap := range limits {
		for _, w := range widths {
			rows[cap] = append(rows[cap], mux.Sample{Width: w})
		}
	}
	for i := range n {
		e := worlds.Wide(seed, i)
		p := lookahead.Problem{Index: e.Bank.Locations(), Roots: e.Roots, Places: e.Places, Clock: 1100, Window: 1100}
		for _, cap := range limits {
			for j, w := range widths {
				a := &rows[cap][j]
				got, rounds := (lookahead.Lanes{Width: w, Workers: 1, Model: model}).Search(p, cap)
				if got.Reads > cap || got.Reads > rounds*w {
					panic("budget exceeded")
				}
				if len(e.Answers) > 0 {
					a.Solvable++
				}
				if got.Place != "" {
					reviewProof(e, got)
					a.Verified++
				}
				a.Reads += got.Reads
				a.Rounds += rounds
			}
		}
	}
	return rows
}

// Accumulate integer totals by partition. Parallelize across requests here.
// The separate benchmark measures concurrent reads inside each request.
func laneTotals(model *lookahead.Network, seed int64, size int) map[int][]mux.Sample {
	const parts = 4
	if size%parts != 0 {
		panic("incomplete partition")
	}
	var wg sync.WaitGroup
	var batches [parts]map[int][]mux.Sample
	for k := range parts {
		wg.Go(func() { batches[k] = pathSweep(model, seed+int64(k), size/parts) })
	}
	wg.Wait()
	sum := batches[0]
	for _, b := range batches[1:] {
		for _, cap := range limits {
			for j, s := range b[cap] {
				r := &sum[cap][j]
				r.Solvable += s.Solvable
				r.Verified += s.Verified
				r.Reads += s.Reads
				r.Rounds += s.Rounds
			}
		}
	}
	return sum
}
func laneStudy(dir string) widthTable {
	must(os.MkdirAll(dir, 0700))
	var model lookahead.Network
	read("../lookahead/future.json", &model)
	fit := laneTotals(&model, laneFitSeed, laneFitSize)
	table := widthTable{}
	for _, cap := range limits {
		width := mux.Calibrate(fit[cap])
		if width == 0 {
			panic("invalid width")
		}
		table[cap] = widthEval{Width: width, Fit: fit[cap]}
	}
	test := laneTotals(&model, laneTestSeed, laneTestSize)
	for _, cap := range limits {
		row := table[cap]
		row.Test = test[cap]
		table[cap] = row
		fmt.Println("limit", cap, "selected", row.Width, "held-out", row.Test)
	}
	save(dir+"/widths.json", table)
	return table
}
