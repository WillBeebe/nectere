//go:build ignore

package main

import (
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"github.com/WillBeebe/fari/wire/timeline"
	"math/rand/v2"
	"os"
	"slices"
	"time"
)

type tally struct {
	Arm                                                                          string
	Seed                                                                         uint64
	Plies, Consultations, Overrides, Hits, Queries, Batches, Wins, Losses, Stops int
	MS, CallMS                                                                   float64
}

func window(dir, seat string) *timeline.Window {
	w, e := (timeline.Store{Dir: dir, Seat: seat}).Window(timeline.MaxIndexRows)
	must(e)
	require(w.Head.Events > 0)
	return w
}
func update(prev *timeline.Window, panel *result) *timeline.Window {
	additions := map[int]uint64{}
	for _, c := range panel.Cases {
		if c.Ready && !c.Hit {
			k, v := pair(c), uint64(1+c.Pick)
			old, seen := additions[k]
			require(!seen || old == v)
			additions[k] = v
		}
	}
	require(len(additions) == panel.Questions)
	var ids []int
	for k := range additions {
		ids = append(ids, k)
	}
	slices.Sort(ids)
	var batch []timeline.Event
	for i, k := range ids {
		batch = append(batch, timeline.Event{Time: prev.Head.Last + uint64(i+1), Observation: uint64(k), Decision: additions[k], Confidence: 1})
	}
	h, e := (timeline.Store{Dir: "roll", Seat: "answers"}).AppendIndexedV1(prev.Head.Digest, batch, 32)
	must(e)
	w := window("roll", "answers")
	require(w.Head == h)
	return w
}
func series(g *gpu, book book, arm string, seed uint64, risks, lessons *timeline.Window) tally {
	out := tally{Arm: arm, Seed: seed}
	list := make([]match, games)
	var active []int
	for i := range list {
		list[i] = match{record: record{Game: i}, p: start(), seen: map[position]int{}, rng: rand.New(rand.NewPCG(seed, uint64(i)))}
		active = append(active, i)
	}
	policy := arm
	if arm == "early" || arm == "frozen" || arm == "guard" {
		policy = "cached"
	}
	panel := result{Arm: policy, Seed: seed, Precision: 16, Cases: make([]Case, games)}
	var rows []candidate
	cards := make([]uint32, games)
	t := time.Now()
	for ply := 0; len(active) > 0; ply++ {
		pool(len(active), func(i int) { list[active[i]].prepare(book) })
		offsets := []uint32{0}
		next := active[:0]
		rows = rows[:0]
		for _, id := range active {
			a := &list[id]
			if a.Outcome != "" {
				continue
			}
			rows = append(rows, a.rows...)
			next = append(next, id)
			offsets = append(offsets, uint32(len(rows)))
		}
		active = next
		if len(active) == 0 {
			break
		}
		choices, _ := g.evaluate(16, offsets, rows)
		out.Plies += len(active)
		clear(panel.Cases)
		panel.Questions = 0
		panel.Hits = 0
		ready := 0
		for i, id := range active {
			a := &list[id]
			c := &panel.Cases[id]
			c.Game = id
			c.Side = 1 - 2*int8(id%2)
			cards[id] = choices[i].Sampled
			if checkpoint(a, c, int(cards[id]), seed+uint64(ply)*10000) {
				ready++
				if arm == "exact" {
					label(a, c)
				}
			}
		}
		if ready > 0 {
			before := time.Now()
			consult(&panel, risks, lessons)
			out.Consultations += ready
			out.Hits += panel.Hits
			if panel.Questions > 0 {
				require(arm == "hybrid")
				out.Queries += panel.Questions
				out.Batches++
				lessons = update(lessons, &panel)
			}
			out.CallMS += ms(before)
		}
		for _, id := range active {
			a, c := &list[id], &panel.Cases[id]
			m := a.legal[cards[id]]
			if c.Ready && c.Pick != c.Base {
				if arm == "guard" {
					label(a, c)
					if !c.Options[c.Base].Unsafe || c.Options[c.Pick].Unsafe {
						a.advance(m)
						continue
					}
				}
				out.Overrides++
				m = find(a, c.Options[c.Pick].Move)
			}
			a.advance(m)
		}
	}
	out.MS = ms(t)
	var traces []record
	for id, a := range list {
		require(a.Outcome != "" && a.Outcome != "ply_cap")
		if a.Outcome == "first_wins" || a.Outcome == "second_wins" {
			if (a.Outcome == "first_wins") == (id%2 == 0) {
				out.Wins++
			} else {
				out.Losses++
			}
		} else {
			out.Stops++
		}
		traces = append(traces, a.record)
	}
	dump(fmt.Sprintf("roll/%d-%s.json.gz", seed, arm), traces)
	fmt.Fprintf(os.Stderr, "%d %s %d/%d won %d stops %d consultations %d questions %.1f ms\n", seed, arm, out.Wins, games, out.Stops, out.Consultations, out.Queries, out.MS)
	return out
}
func verifyMany(file string, expected int) {
	var data []tally
	read(file, &data)
	require(len(data) == expected)
	for _, r := range data {
		var traces []record
		f, e := os.Open(fmt.Sprintf("roll/%d-%s.json.gz", r.Seed, r.Arm))
		must(e)
		z, e := gzip.NewReader(f)
		must(e)
		must(json.NewDecoder(z).Decode(&traces))
		must(z.Close())
		must(f.Close())
		require(len(traces) == games)
		n := 0
		for i, game := range traces {
			require(i == game.Game)
			a := match{p: start(), seen: map[position]int{}}
			for _, m := range game.Moves {
				a.prepare(nil)
				require(a.Outcome == "")
				a.advance(find(&a, m))
				n++
			}
			a.prepare(nil)
			require(a.Outcome != "" && a.Outcome == game.Outcome)
		}
		require(n == r.Plies)
	}
	fmt.Println("Replayed", len(data)*games, "games")
}
func main() {
	if len(os.Args) > 1 && os.Args[1] == "verify" {
		verifyMany("roll/results.json", 17)
		if len(os.Args) > 2 {
			verifyMany("roll/safeguard.json", 12)
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "guard" {
		frozen := window("roll", "answers")
		var w weights
		f, e := os.Open("weights.f32")
		must(e)
		must(binary.Read(f, binary.LittleEndian, &w))
		must(f.Close())
		g := launch(w)
		b := make(book)
		b.add(start(), 4)
		g.evaluate(16, []uint32{0, 1}, []candidate{{}})
		var results []tally
		arms := []string{"baseline", "guard", "frozen", "exact"}
		for i := range 3 {
			for j := range arms {
				a := arms[(i+j)%len(arms)]
				results = append(results, series(g, b, a, 96101+uint64(i), nil, frozen))
			}
		}
		must(g.in.Close())
		must(g.proc.Wait())
		dump("roll/safeguard.json", results)
		return
	}
	must(os.Mkdir("roll", 0700))
	risks, early := window("memory", "risks"), window("memory", "lessons")
	var startAnswers map[int]uint64
	read("memory/lessons.json", &startAnswers)
	for k, v := range startAnswers {
		x, ok := lookup(early, k)
		require(ok && x == v)
	}
	rolling := persist("roll", "answers", startAnswers)
	var w weights
	f, e := os.Open("weights.f32")
	must(e)
	must(binary.Read(f, binary.LittleEndian, &w))
	must(f.Close())
	g := launch(w)
	b := make(book)
	b.add(start(), 4)
	g.evaluate(16, []uint32{0, 1}, []candidate{{}})
	live := series(g, b, "hybrid", 95101, risks, rolling)
	frozen := window("roll", "answers")
	require(int(frozen.Head.Events) == len(startAnswers)+live.Queries)
	results := []tally{live, series(g, b, "frozen", 95101, risks, frozen)}
	arms := []string{"baseline", "early", "frozen", "rule", "exact"}
	for i := range 3 {
		for j := range arms {
			a := arms[(2*i+j)%len(arms)]
			cache := frozen
			if a == "early" {
				cache = early
			}
			results = append(results, series(g, b, a, 95102+uint64(i), risks, cache))
		}
	}
	must(g.in.Close())
	must(g.proc.Wait())
	dump("roll/results.json", results)
}
