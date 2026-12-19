//go:build ignore

package main

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"os"
)

func unpack(file string, dst any) {
	f, e := os.Open(file)
	must(e)
	z, e := gzip.NewReader(f)
	must(e)
	must(json.NewDecoder(z).Decode(dst))
	must(z.Close())
	must(f.Close())
}
func collect(g *gpu, b book) {
	must(os.Mkdir("probe", 0700))
	var history []logRow
	for group, name := range []string{"map", "discover", "validate", "audit"} {
		data := new(bankData)
		for j := range 5 {
			s := playMode{training: true, seed: uint64(310001 + group*100 + j), tag: name}
			history = append(history, playOne(g, b, s, data))
		}
		var rows []sample
		for i := range games {
			rows = append(rows, data[i]...)
		}
		dump("probe/"+name+".gz", rows)
	}
	dump("probe/history.json", history)
}
func prior(g *gpu, b book, seed uint64) logRow {
	var n head
	read("reference/B.json", &n)
	s := settings{arm: "prior", stage: "eval", seed: seed, focus: 1, rules: receive("reference", 0, false)}
	s.nets[1] = &n
	r := batch(g, b, s, nil)
	fmt.Println("prior", seed, r.Wins, r.MS)
	return r
}
func demo(g *gpu, b book) {
	nets := new(population)
	unpack("models/refined.json.gz", nets)
	must(os.Mkdir("results", 0700))
	var rows []logRow
	for i := range 3 {
		seed := uint64(330001 + i)
		rows = append(rows, prior(g, b, seed))
		for _, tag := range []string{"alone", "tactical", "committee"} {
			cfg := playMode{tag: tag, nets: nets, seed: seed}
			cfg.decide = func(id int, x vector, own float64) (bool, bool) {
				switch tag {
				case "tactical":
					return x[1] > 0, false
				case "committee":
					sum := 0.
					for n := range 24 {
						sum += nets[(id+1+41*n)%games].predict(&x)
					}
					return sum > 0, false
				}
				return own > 0, false
			}
			rows = append(rows, playOne(g, b, cfg, nil))
		}
	}
	dump("results/batches.json", rows)
}
func init() {
	commands["collect"] = func() { useGPU(collect) }
	commands["demo"] = func() { useGPU(demo) }
}
