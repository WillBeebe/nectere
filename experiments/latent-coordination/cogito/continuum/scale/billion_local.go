package main

import (
	"fmt"
	"math"
	"slices"
	"time"
)

// Test the COG1 weights against FP32 CUDA on the actual Mac without
// loading the checkpoint into the voice server. Synchronize no other work.
func billionLocal(dir string) {
	t := time.Now()
	e := loadEngine(dir, "billion")
	startup := time.Since(t)
	n := e.parity(dir + "/billion.parity.json")
	var gpu map[string][]gpuReply
	read(dir+"/gpu.json", &gpu)
	panel := probes("heldout.jsonl")
	type sample struct {
		Index  int   `json:"index"`
		Words  int   `json:"words"`
		Micros int64 `json:"us"`
	}
	var times []int64
	var cases []sample
	// Every eighth row spans all five groups without selecting for success.
	for i := 0; i < len(panel); i += 8 {
		start := time.Now()
		ws := tokens(panel[i].Text)
		op, tags, p, err := e.model.Predict(e.v.ids(ws))
		must(err)
		_, _ = decode(ws, op, tags, p)
		us := time.Since(start).Microseconds()
		q := gpu["billion"][i]
		if q.Op == nil || q.Confidence == nil || op != *q.Op || !slices.Equal(tags, q.Tags) || math.Abs(p-*q.Confidence) > 1e-4 {
			panic(fmt.Sprintf("GPU disagreement on panel row %d", i))
		}
		cases = append(cases, sample{i, len(ws), us})
		times = append(times, us)
		fmt.Printf("input %d, %d words, %d us\n", i, len(ws), us)
	}
	slices.Sort(times)
	save(dir+"/local.json", map[string]any{"load_including_digest_us": startup.Microseconds(), "training_parity": n, "heldout_parity": len(times), "probes": cases, "p50_us": times[(len(times)-1)/2], "p95_us": times[(len(times)*95-1)/100]})
}
