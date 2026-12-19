//go:build ignore

package main

import (
	"fmt"
	"os"
)

// Exploratory packet replacement. Keep G10's private heads and the opening
// streams fixed. Compare the selected rules with all final candidates and
// with the frozen founder library. No new neural training.
func comparePackets(g *gpu, b book) {
	l := newLeague(g, b)
	end := l.entrant(10)
	dir := "replacement"
	must(os.Mkdir(dir, 0700))
	var selectionLog selection
	unpack(folder(10)+"/selection.json.gz", &selectionLog)
	all := table{}
	for k, rules := range selectionLog.Rules {
		for _, r := range rules {
			for j, v := range r.Coef {
				all[1+(k*11000+r.ID)*fields+j] = quantize(v)
			}
		}
	}
	require(len(all) == (groups*retain+2*games)*fields)
	persist(dir, "teachers", all)
	unpruned := decodeLessons(dir, &l.champ.router, 10)
	founder := decodeLessons("lessons", &l.champ.router, -1)
	for _, panel := range panels[:2] {
		dst := dir + "/" + panel.dir
		must(os.MkdirAll(dst+"/results", 0700))
		var batches, ref []logRow
		read("tests/"+panel.dir+"/results/batches.json", &ref)
		for _, r := range ref {
			if r.Arm != "g10" {
				continue
			}
			name := fmt.Sprintf("/results/%d-g10.json.gz", r.Seed)
			must(os.Link("tests/"+panel.dir+name, dst+name))
			batches = append(batches, r)
		}
		require(len(batches) == 12)
		for i := range 2 {
			for j := range 2 {
				name, packet := "founder", founder
				if (i+j)%2 == 1 {
					name, packet = "unpruned", unpruned
				}
				f := fixture{name: name, seed: panel.start + uint64(i*packs), dir: dst, level: panel.level, student: contender{nets: end.nets, prior: packet}}
				r := l.packed(f)
				batches = append(batches, r...)
			}
		}
		dump(dst+"/results/batches.json", batches)
	}
}
func init() { commands["compare"] = func() { useGPU(comparePackets) } }
