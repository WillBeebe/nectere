package main

import (
	"fmt"
	"os"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
	mux "github.com/WillBeebe/nectere/v2/cogitamus/parallel"
	rc "github.com/WillBeebe/nectere/v2/cogitamus/reconsider"
)

type elapsed struct {
	Requests int     `json:"requests"`
	Workers  int     `json:"request_workers"`
	Proved   int     `json:"proofs"`
	Correct  int     `json:"correct"`
	Reads    int     `json:"reads"`
	Rounds   int     `json:"rounds"`
	MedianUS float64 `json:"burst_median_us"`
	P95US    float64 `json:"burst_p95_us"`
	Bytes    uint64  `json:"allocated_bytes_per_request"`
	Samples  []int64 `json:"burst_ns"`
}

type workFn func(int) mux.Response

// Every burst launches workers together. Durations include dispatch, joining
// and returning each result to its original slot, with fresh search state.
func timedCalls(size, workers, runs int, call workFn, grade func(int, mux.Response) bool) elapsed {
	dst := make([]mux.Response, size)
	run := func() {
		if workers == 1 {
			for i := range dst {
				dst[i] = call(i)
			}
			return
		}
		var wg sync.WaitGroup
		for w := range workers {
			wg.Go(func() {
				for i := w; i < size; i += workers {
					dst[i] = call(i)
				}
			})
		}
		wg.Wait()
	}
	run()
	expected := slices.Clone(dst)
	var out elapsed
	out.Requests = size
	out.Workers = workers
	for i, r := range dst {
		out.Reads += r.Route.Reads
		out.Rounds += r.Rounds
		if r.Route.Place != "" {
			out.Proved++
		}
		if grade != nil && grade(i, r) {
			out.Correct++
		}
	}
	runtime.GC()
	var a, b runtime.MemStats
	runtime.ReadMemStats(&a)
	samples := make([]int64, 0, runs)
	for range runs {
		start := time.Now()
		run()
		samples = append(samples, time.Since(start).Nanoseconds())
		for i, r := range dst {
			x := expected[i]
			if r.Item != x.Item || r.Calls != x.Calls || r.Route.Place != x.Route.Place || r.Route.Reads != x.Route.Reads || r.Route.Root != x.Route.Root || r.Rounds != x.Rounds || !slices.Equal(r.Route.Proof, x.Route.Proof) {
				panic("changed output in concurrent burst")
			}
		}
	}
	runtime.ReadMemStats(&b)
	out.Bytes = (b.TotalAlloc - a.TotalAlloc) / uint64(runs*size)
	out.Samples = slices.Clone(samples)
	slices.Sort(samples)
	out.MedianUS = float64(samples[(len(samples)-1)/2]) / 1000
	out.P95US = float64(samples[(len(samples)*95-1)/100]) / 1000
	return out
}

func timePanel(dir string) {
	must(os.MkdirAll(dir, 0700))
	var p mux.Panel
	var model lookahead.Network
	read("reconsider/text.json", &p.Original)
	read(parallelDir+"experts.json", &p.Experts)
	read("../lookahead/future.json", &model)
	bank := reviewRooms(roomsPerUtterance, "wide", newWideSeed)
	fresh := probes(parallelDir + "fresh_kokoro.jsonl")
	prior := probes("experience/routes_kokoro.jsonl")[6:]
	results := map[string]elapsed{}
	record := func(key string, v elapsed) {
		results[key] = v
		fmt.Printf("%s n=%d workers=%d p50=%.1f us p95=%.1f us %d B/request %d proofs %d correct\n", key, v.Requests, v.Workers, v.MedianUS, v.P95US, v.Bytes, v.Proved, v.Correct)
	}
	// Always bill tokenization. Record the full sweep over the same 96
	// mixed requests, including negative and unparseable transcripts.
	for _, k := range []string{"original", "context", "contrast", "all_serial", "all_concurrent", "conditional_serial", "conditional_concurrent"} {
		call := func(i int) mux.Response {
			w := tokens(fresh[i].Text)
			switch k {
			case "original":
				return mux.Response{Item: p.Original.Decide(rc.Hearing{Words: w}, reviewKinds, true, false).Item}
			case "context":
				return mux.Response{Item: p.Experts.Decide(0, w, reviewKinds).Item}
			case "contrast":
				return mux.Response{Item: p.Experts.Decide(1, w, reviewKinds).Item}
			}
			b := p.Vote(w, reviewKinds, true, k == "conditional_serial" || k == "conditional_concurrent", k == "all_concurrent" || k == "conditional_concurrent")
			return mux.Response{Calls: b.Calls, Item: b.Winner(false)}
		}
		record("parse_"+k, timedCalls(len(fresh), 1, 51, call, nil))
	}
	// Exactly 32 snapshots times six item kinds, irrespective of how often
	// the parser would request each item. This isolates graph costs.
	for _, spec := range [][2]int{{0, 1}, {1, 1}, {4, 1}, {4, 4}, {24, 1}, {24, 6}, {24, 24}} {
		w, workers := spec[0], spec[1]
		call := func(i int) mux.Response {
			kind := reviewKinds[i%6]
			problem := bank[i/6].choices[kind]
			if w == 0 {
				r := problem.FindAny(192, model.Rank)
				return mux.Response{Item: kind, Route: r, Rounds: r.Reads}
			}
			route, rounds := (lookahead.Lanes{Model: &model, Width: w, Workers: workers}).Search(problem, 192)
			return mux.Response{Item: kind, Route: route, Rounds: rounds}
		}
		grade := func(i int, r mux.Response) bool {
			e := bank[i/6].truth[r.Item]
			if r.Route.Place != "" {
				reviewProof(e, r.Route)
				return true
			}
			if len(e.Answers) > 0 {
				panic("incomplete exhaustive search")
			}
			return false
		}
		record(fmt.Sprintf("search_w%d_p%d", w, workers), timedCalls(192, 1, 21, call, grade))
	}
	// Each input has an independent slot. Repeated snapshot/wording pairs
	// are recomputed. No transcript cache, graph memo or network is involved.
	for _, n := range []int{100, 1000} {
		for _, spec := range []struct {
			key                      string
			width, workers, requests int
			all                      bool
		}{
			{"baseline", 0, 1, 1, false},
			{"serial", 1, 1, 1, false},
			{"across", 1, 1, 6, false},
			{"contrast24", 24, 1, 6, false},
			{"batch24", 24, 1, 6, false},
			{"inside24", 24, 24, 1, true},
			{"both", 24, 6, 6, true},
		} {
			call := func(i int) mux.Response {
				words := tokens(prior[i%len(prior)].Text)
				catalog := bank[(i%32+i/len(prior))%32].choices
				if spec.width == 0 {
					item := p.Original.Decide(rc.Hearing{Words: words}, reviewKinds, true, false).Item
					got := catalog[item].FindAny(192, model.Rank)
					return mux.Response{Item: item, Route: got, Rounds: got.Reads, Calls: 1}
				}
				l := lookahead.Lanes{Model: &model, Width: spec.width, Workers: spec.workers}
				if spec.key == "contrast24" {
					item := p.Experts.Decide(1, words, reviewKinds).Item
					got, rds := l.Search(catalog[item], 192)
					return mux.Response{Item: item, Calls: 1, Route: got, Rounds: rds}
				}
				return p.Locate(words, reviewKinds, true, catalog, 192, l, !spec.all, spec.all)
			}
			grade := func(i int, r mux.Response) bool {
				if r.Route.Place == "" {
					return false
				}
				reviewProof(bank[(i%32+i/len(prior))%32].truth[r.Item], r.Route)
				return r.Item == prior[i%len(prior)].Subject
			}
			record(fmt.Sprintf("burst_%d_%s", n, spec.key), timedCalls(n, spec.requests, 21, call, grade))
		}
	}
	save(dir+"/timing.json", map[string]any{"arch": runtime.GOARCH, "os": runtime.GOOS, "go": runtime.Version(), "gomaxprocs": runtime.GOMAXPROCS(0), "results": results})
}
