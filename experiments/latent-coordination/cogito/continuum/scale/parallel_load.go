package main

import (
	"fmt"
	"os"
	"runtime"

	"github.com/WillBeebe/nectere/v2/cogitamus/lookahead"
	mux "github.com/WillBeebe/nectere/v2/cogitamus/parallel"
)

// Large, mixed burst. A full cycle covers every pairing exactly once.
// Stride is coprime to 96*128, spreading both negative and positive requests.
func loadPanel(dir string) {
	must(os.MkdirAll(dir, 0700))
	const seed = 399817
	const size = 10000
	const roomCount = 128
	var model lookahead.Network
	var p mux.Panel
	read("../lookahead/future.json", &model)
	read("reconsider/text.json", &p.Original)
	read(parallelDir+"experts.json", &p.Experts)
	fresh := probes(parallelDir + "fresh_kokoro.jsonl")
	if len(fresh) != 96 {
		panic("unexpected voice population")
	}
	bank := reviewRooms(roomCount, "wide", seed)
	type request struct{ prompt, room int }
	var req [size]request
	seen := map[request]bool{}
	positive, possible := 0, 0
	for i := range size {
		k := (i*4999 + 967) % (len(fresh) * roomCount)
		req[i] = request{k % len(fresh), k / len(fresh)}
		if seen[req[i]] {
			panic("repeated request")
		}
		seen[req[i]] = true
		item := fresh[req[i].prompt].Subject
		if item != "" {
			positive++
			if len(bank[req[i].room].truth[item].Answers) > 0 {
				possible++
			}
		}
	}
	times := map[string]elapsed{}
	type errors struct {
		Wrong int `json:"wrong_item"`
		False int `json:"false_replies"`
	}
	bad := map[string]errors{}
	for _, opt := range []struct {
		name           string
		width, workers int
		contrast, all  bool
	}{
		{"majority1", 1, 1, false, false},
		{"majority24", 24, 1, false, false},
		{"contrast24", 24, 1, true, false},
		{"all24", 24, 6, false, true},
	} {
		lanes := lookahead.Lanes{Model: &model, Width: opt.width, Workers: opt.workers}
		call := func(i int) mux.Response {
			q := req[i]
			w := tokens(fresh[q.prompt].Text)
			c := bank[q.room].choices
			if opt.contrast {
				item := p.Experts.Decide(1, w, reviewKinds).Item
				got, r := lanes.Search(c[item], 192)
				return mux.Response{Item: item, Route: got, Calls: 1, Rounds: r}
			}
			return p.Locate(w, reviewKinds, true, c, 192, lanes, !opt.all, opt.all)
		}
		var errorsFound errors
		grade := func(i int, r mux.Response) bool {
			q := req[i]
			want := fresh[q.prompt].Subject
			proof := r.Route.Place != ""
			if r.Route.Reads > 192 || proof != (len(bank[q.room].truth[r.Item].Answers) > 0) {
				panic("incomplete search")
			}
			if !proof {
				return false
			}
			reviewProof(bank[q.room].truth[r.Item], r.Route)
			if r.Item == want {
				return true
			}
			if want == "" {
				errorsFound.False++
			} else {
				errorsFound.Wrong++
			}
			return false
		}
		v := timedCalls(size, 6, 21, call, grade)
		times[opt.name] = v
		bad[opt.name] = errorsFound
		fmt.Println(opt.name, "us", v.MedianUS, v.P95US, "bytes/request", v.Bytes, "verified", v.Correct, "of", possible, "errors", errorsFound)
	}
	save(dir+"/load.json", map[string]any{"seed": seed, "positive": positive, "possible": possible, "n": size, "rooms": roomCount, "gomaxprocs": runtime.GOMAXPROCS(0), "timings": times, "errors": bad})
}
