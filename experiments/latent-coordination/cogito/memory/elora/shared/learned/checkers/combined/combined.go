//go:build ignore

// Compile with the named checkers files using build.sh.
package main

import (
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/WillBeebe/fari/wire/timeline"
)

type Option struct {
	Move            string
	Key, Rate       int
	Exposed, Unsafe bool
}
type Case struct {
	Game, Ply, Base, Pick int
	Side                  int8
	Ready, Hit            bool
	Options               [2]Option
}
type result struct {
	Arm                               string
	Seed                              uint64
	Precision, Questions, Hits, Plies int
	WallMS, ConsultMS, KernelMS       float64
	Cases                             []Case
}

func ms(t time.Time) float64 { return float64(time.Since(t).Nanoseconds()) / 1e6 }
func dump(path string, v any) {
	f, e := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	must(e)
	if filepath.Ext(path) == ".gz" {
		z := gzip.NewWriter(f)
		must(json.NewEncoder(z).Encode(v))
		must(z.Close())
	} else {
		must(json.NewEncoder(f).Encode(v))
	}
	must(f.Close())
}
func read(path string, v any) {
	raw, e := os.ReadFile(path)
	must(e)
	must(json.Unmarshal(raw, v))
}
func adjacent(p position, i int, side int8) (own, other int) {
	for _, dy := range []int{-1, 1} {
		for _, dx := range []int{-1, 1} {
			x, y := i%8+dx, i/8+dy
			if x < 0 || x > 7 || y < 0 || y > 7 {
				continue
			}
			v := p.b[y*8+x] * side
			if v > 0 {
				own++
			} else if v < 0 {
				other++
			}
		}
	}
	return min(own, 2), min(other, 2)
}
func regular(p position, m move) bool {
	return !m.crown && m.jumps == 0 && p.b[m.path[0]] == p.side
}
func key(p position, m move) int {
	dst := int(m.path[1])
	f, e := adjacent(m.next, dst, p.side)
	_, from := adjacent(p, int(m.path[0]), p.side)
	v := f*100 + e*10 + min(1, from)
	if dst%8 == 0 || dst%8 == 7 {
		v += 1000
	}
	return v
}
func persist(dir, seat string, entries map[int]uint64) *timeline.Window {
	var ids []int
	for k := range entries {
		ids = append(ids, k)
	}
	slices.Sort(ids)
	events := make([]timeline.Event, len(ids))
	for i, k := range ids {
		events[i] = timeline.Event{Time: uint64(i + 1), Observation: uint64(k), Decision: entries[k], Confidence: 1}
	}
	s := timeline.Store{Dir: dir, Seat: seat}
	h, e := s.AppendIndexedV1("", events, 32)
	must(e)
	w, e := s.Window(timeline.MaxIndexRows)
	must(e)
	require(w.Head == h && int(h.Events) == len(ids))
	for _, k := range ids {
		v, ok := lookup(w, k)
		require(ok && v == entries[k])
	}
	return w
}
func lookup(w *timeline.Window, k int) (uint64, bool) {
	x, ok, e := w.Latest(uint64(k))
	must(e)
	if ok {
		require(x.Observation == uint64(k))
	}
	return x.Decision, ok
}
func historical(dir string) *timeline.Window {
	// The top 32 bits count actual replies and the low word counts captures.
	counts := map[int]uint64{}
	for _, r := range replay(32) {
		p := start()
		for i, code := range r.Moves {
			found := false
			for _, m := range legal(p) {
				if turn(m) != code {
					continue
				}
				if regular(p, m) && i+1 < len(r.Moves) {
					k := key(p, m)
					counts[k] += 1 << 32
					reply := r.Moves[i+1]
					a, b := slices.Index([]byte(alphabet), reply[0]), slices.Index([]byte(alphabet), reply[1])
					if abs(a/8-b/8) == 2 {
						counts[k]++
					}
				}
				p = m.next
				found = true
				break
			}
			require(found)
		}
	}
	dump(filepath.Join(dir, "counts.json"), counts)
	return persist(dir, "risks", counts)
}
func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}
func rate(w *timeline.Window, k int) int {
	d, _ := lookup(w, k)
	denom := int(d>>32) + 2
	return (100*(int(uint32(d))+1) + denom/2) / denom
}
func pair(c Case) int { return 1 + c.Options[0].Key*2048 + c.Options[1].Key }
func teach(dir string, r result) *timeline.Window {
	// Withhold ambiguous keys rather than letting the last response win.
	choices := map[int]uint64{}
	for _, c := range r.Cases {
		if !c.Ready {
			continue
		}
		k, v := pair(c), uint64(1+c.Pick)
		if old, ok := choices[k]; ok && old != v {
			v = 0
		}
		choices[k] = v
	}
	for k, v := range choices {
		if v == 0 {
			delete(choices, k)
		}
	}
	dump(filepath.Join(dir, "lessons.json"), choices)
	return persist(dir, "lessons", choices)
}
func checkpoint(a *match, c *Case, base int, seed uint64) bool {
	id := c.Game
	ply := len(a.Moves)
	if ply < 4+2*((id/2)%4) || a.p.side != c.Side || !regular(a.p, a.legal[base]) {
		return false
	}
	k := key(a.p, a.legal[base])
	var alt []int
	for i, m := range a.legal {
		if regular(a.p, m) && key(a.p, m) != k {
			alt = append(alt, i)
		}
	}
	if len(alt) == 0 {
		return false
	}
	g := rand.New(rand.NewPCG(seed+31337, uint64(id)))
	other := alt[g.IntN(len(alt))]
	c.Ready, c.Ply, c.Base = true, ply, g.IntN(2)
	c.Pick = c.Base
	for j, i := range []int{base, other} {
		m := a.legal[i]
		c.Options[c.Base^j] = Option{Move: turn(m), Key: key(a.p, m)}
	}
	return true
}
func label(a *match, c *Case) {
	for j, o := range c.Options {
		m := find(a, o.Move)
		replies := legal(m.next)
		c.Options[j].Unsafe = len(replies) > 0 && replies[0].jumps > 0
		c.Options[j].Exposed = features(m)[11] > 0
	}
}
func find(a *match, token string) move {
	for _, m := range a.legal {
		if turn(m) == token {
			return m
		}
	}
	panic("missing move")
}
func pool(n int, f func(int)) {
	var wg sync.WaitGroup
	wg.Add(n)
	for i := range n {
		go func() { defer wg.Done(); f(i) }()
	}
	wg.Wait()
}

type question struct {
	Game        int
	Keys, Rates [2]int
}

var inputJSON = json.NewDecoder(os.Stdin)

func consult(r *result, risks, lessons *timeline.Window) {
	var qs []question
	ref := map[int]int{}
	index := make([]int, games)
	for i := range index {
		index[i] = -1
	}
	pool(games, func(i int) {
		c := &r.Cases[i]
		if !c.Ready {
			return
		}
		if r.Arm == "cached" || r.Arm == "hybrid" {
			view := *lessons
			if v, ok := lookup(&view, pair(*c)); ok {
				require(v == 1 || v == 2)
				c.Hit, c.Pick = true, int(v-1)
				return
			}
		}
		if r.Arm == "full" || r.Arm == "rule" || r.Arm == "hybrid" {
			view := *risks
			for j := range 2 {
				c.Options[j].Rate = rate(&view, c.Options[j].Key)
			}
		}
	})
	for i, c := range r.Cases {
		if !c.Ready {
			continue
		}
		if c.Hit {
			r.Hits++
			continue
		}
		a, b := c.Options[c.Base], c.Options[1-c.Base]
		switch r.Arm {
		case "baseline", "cached":
		case "rule", "bit", "exact":
			if r.Arm == "rule" && b.Rate < a.Rate || r.Arm == "bit" && a.Exposed && !b.Exposed || r.Arm == "exact" && a.Unsafe && !b.Unsafe {
				r.Cases[i].Pick = 1 - c.Base
			}
		case "blind", "full", "hybrid":
			k := pair(c)
			if j, ok := ref[k]; ok && r.Arm == "hybrid" {
				index[i] = j
				continue
			}
			ref[k], index[i] = len(qs), len(qs)
			q := question{Game: i}
			for j, o := range c.Options {
				q.Keys[j] = o.Key
				q.Rates[j] = o.Rate
			}
			qs = append(qs, q)
		default:
			panic(r.Arm)
		}
	}
	r.Questions = len(qs)
	if len(qs) == 0 {
		return
	}
	must(json.NewEncoder(os.Stdout).Encode(map[string]any{"arm": r.Arm, "seed": r.Seed, "fp": r.Precision, "items": qs}))
	var picks []int
	must(inputJSON.Decode(&picks))
	require(len(picks) == len(qs))
	for i, j := range index {
		if j >= 0 {
			require(picks[j] == 0 || picks[j] == 1)
			r.Cases[i].Pick = picks[j]
		}
	}
}
func play(g *gpu, opening book, dir, arm string, seed uint64, fp int, risks, lessons *timeline.Window) result {
	r := result{Arm: arm, Seed: seed, Precision: fp, Cases: make([]Case, games)}
	all := make([]match, games)
	var active, waiting []int
	for i := range games {
		all[i] = match{record: record{Game: i}, p: start(), seen: map[position]int{}, rng: rand.New(rand.NewPCG(seed, uint64(i)))}
		r.Cases[i] = Case{Game: i, Side: 1 - 2*int8(i%2)}
		active = append(active, i)
	}
	started := time.Now()
	var rows []candidate
	for phase := range 2 {
		for len(active) > 0 {
			pool(len(active), func(i int) { all[active[i]].prepare(opening) })
			next := active[:0]
			offsets := []uint32{0}
			rows = rows[:0]
			for _, id := range active {
				a := &all[id]
				if a.Outcome != "" {
					continue
				}
				rows = append(rows, a.rows...)
				offsets = append(offsets, uint32(len(rows)))
				next = append(next, id)
			}
			active = next
			if len(active) == 0 {
				break
			}
			choices, elapsed := g.evaluate(fp, offsets, rows)
			r.Plies += len(choices)
			r.KernelMS += elapsed
			next = active[:0]
			for i, id := range active {
				a := &all[id]
				j := int(choices[i].Sampled)
				if phase == 0 && checkpoint(a, &r.Cases[id], j, seed) {
					waiting = append(waiting, id)
				} else {
					a.advance(a.legal[j])
					next = append(next, id)
				}
			}
			active = next
		}
		if phase == 0 {
			// Only the board controls see legal-reply flags before choosing.
			t := time.Now()
			if arm == "exact" || arm == "bit" {
				for _, id := range waiting {
					label(&all[id], &r.Cases[id])
				}
			}
			consult(&r, risks, lessons)
			r.ConsultMS = ms(t)
			active = waiting
			for _, id := range waiting {
				a, c := &all[id], r.Cases[id]
				a.advance(find(a, c.Options[c.Pick].Move))
			}
		}
	}
	r.WallMS = ms(started)
	traces := make([]record, games)
	for i, a := range all {
		require(a.Outcome != "")
		traces[i] = a.record
		c := &r.Cases[i]
		if !c.Ready {
			continue
		}
		// Post-game annotations for the audit, excluded from inference and clocks.
		p := start()
		for _, code := range a.Moves[:c.Ply] {
			p = find(&match{legal: legal(p)}, code).next
		}
		label(&match{legal: legal(p)}, c)
		view := *risks
		for j, o := range c.Options {
			c.Options[j].Rate = rate(&view, o.Key)
		}
	}
	dump(filepath.Join(dir, arm+".json.gz"), traces)
	dump(filepath.Join(dir, arm+".json"), r)
	fmt.Fprintf(os.Stderr, "%s/%s %.2f ms, %d paused, %d questions, %d hits\n", dir, arm, r.WallMS, len(waiting), r.Questions, r.Hits)
	return r
}
func verify(path string) {
	f, e := os.Open(path + ".json.gz")
	must(e)
	z, e := gzip.NewReader(f)
	must(e)
	var records []record
	must(json.NewDecoder(z).Decode(&records))
	must(z.Close())
	must(f.Close())
	var r result
	read(path+".json", &r)
	require(len(records) == games && len(r.Cases) == games)
	n := 0
	for i, rec := range records {
		require(rec.Game == i)
		a := match{p: start(), seen: map[position]int{}}
		c := r.Cases[i]
		for j, s := range rec.Moves {
			a.prepare(nil)
			require(a.Outcome == "")
			if c.Ready && j == c.Ply {
				require(a.p.side == c.Side && s == c.Options[c.Pick].Move)
				for _, o := range c.Options {
					m := find(&a, o.Move)
					require(regular(a.p, m) && key(a.p, m) == o.Key)
				}
				copy := c
				label(&a, &copy)
				require(c == copy)
			}
			a.advance(find(&a, s))
			n++
		}
		a.prepare(nil)
		require(a.Outcome != "" && a.Outcome == rec.Outcome && (!c.Ready || len(rec.Moves) > c.Ply))
	}
	require(n == r.Plies)
	fmt.Println(path, len(records), n)
}
func main() {
	if len(os.Args) > 1 && os.Args[1] == "verify" {
		for _, file := range os.Args[2:] {
			verify(file[:len(file)-len(".json.gz")])
		}
		return
	}
	must(os.Mkdir("memory", 0700))
	risks := historical("memory")
	var w weights
	f, e := os.Open("weights.f32")
	must(e)
	must(binary.Read(f, binary.LittleEndian, &w))
	must(f.Close())
	g := launch(w)
	b := make(book)
	b.add(start(), 4)
	for _, mode := range []int{16, 32} {
		g.evaluate(mode, []uint32{0, 1}, []candidate{{}})
	}
	var lessons *timeline.Window
	for _, spec := range []struct {
		name string
		seed uint64
		fp   int
	}{
		{"trial16", 94101, 16}, {"fresh16", 94102, 16}, {"trial32", 94101, 32},
	} {
		dir := spec.name
		must(os.Mkdir(dir, 0700))
		arms := []string{"baseline", "rule", "bit", "exact"}
		switch dir {
		case "trial16":
			arms = append(arms, "full", "blind")
		case "fresh16":
			arms = append(arms, "cached", "hybrid", "blind", "full")
		case "trial32":
			arms = append(arms, "cached", "full")
		}
		for _, arm := range arms {
			r := play(g, b, dir, arm, spec.seed, spec.fp, risks, lessons)
			if dir == "trial16" && arm == "full" {
				lessons = teach("memory", r)
			}
		}
	}
	must(g.in.Close())
	must(g.proc.Wait())
}
