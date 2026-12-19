//go:build ignore

// Compile with the original checkers and FARI routines using build.sh.
package main

import (
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"time"

	"github.com/WillBeebe/fari/wire/timeline"
)

type table map[int]uint64
type count struct{ N, Won [2]int } // index zero = keep fallback
type split map[int]*count
type bank struct{ Advice, Draft, Live, Paired table }
type metrics struct {
	Arm                                                                  string
	Seed                                                                 uint64
	Plies, Eligible, Hits, Disagree, Accept, Switch, Wins, Losses, Stops int
	MS                                                                   float64
}
type opinion struct {
	danger   bool
	exchange float64
	rank     int
}
type signal struct {
	key      int
	switched bool
}
type player struct {
	match
	samples                                    []signal
	eligible, hits, disagree, accept, switched int
}

func reopen(dir, seat string) table {
	w, e := (timeline.Store{Dir: dir, Seat: seat}).Window(timeline.MaxIndexRows)
	must(e)
	rows, e := w.Recent(timeline.MaxIndexRows)
	must(e)
	out := table{}
	for _, row := range rows {
		k := int(row.Observation)
		require(out[k] == 0 && row.Decision > 0)
		out[k] = row.Decision
	}
	require(len(out) == int(w.Head.Events))
	return out
}
func advice() table {
	out := reopen("prior", "answers")
	require(len(out) == 414)
	for _, v := range out {
		require(v == 1 || v == 2)
	}
	return out
}
func rankOf(m move) int {
	r := int(m.path[1]) / 8
	if m.next.side == 1 {
		return 7 - r
	}
	return r
}

// Captured kings are worth 1.6, matching the parent heuristic.
func swing(p position, m move) float64 {
	v := float64(m.jumps)
	for i := 0; i < m.jumps; i++ {
		mid := (int(m.path[i]) + int(m.path[i+1])) / 2
		if p.b[mid] == -2*p.side {
			v += .6
		}
	}
	if m.crown {
		v += .6
	}
	return v
}
func assess(m move, deep bool) opinion {
	replies := legal(m.next)
	op := opinion{rank: rankOf(m)}
	if len(replies) == 0 {
		op.exchange = 4
		return op
	}
	op.danger = replies[0].jumps != 0
	if !deep {
		return op
	}
	// Estimate the opponent's distribution with the same heuristic used
	// to train the small model. No future random draws enter a decision.
	var sum, den float64
	for _, reply := range replies {
		moves := legal(reply.next)
		best := 0.
		if len(moves) == 0 {
			best = -4
		}
		for _, answer := range moves {
			best = max(best, swing(reply.next, answer))
		}
		w := math.Exp(10 * float64(teacher(features(reply))))
		sum += w * (best - swing(m.next, reply))
		den += w
	}
	op.exchange = sum / den
	return op
}
func signInt(x int) int {
	if x < 0 {
		return -1
	}
	if x > 0 {
		return 1
	}
	return 0
}
func bucket(x float64) int {
	for i, b := range [...]float64{.015, .12, .55} {
		if math.Abs(x) < b {
			if x < 0 {
				return -i
			}
			return i
		}
	}
	if x < 0 {
		return -3
	}
	return 3
}

// Describe a change from fallback a to challenger b. Mirrored colors align.
func contextKey(kind int, a, b opinion) int {
	d := 0
	if a.danger {
		d++
	}
	if b.danger {
		d--
	}
	pos := 0
	if a.rank != b.rank {
		switch {
		case a.rank == 6 || b.rank == 6:
			pos = 3 * signInt(b.rank-a.rank)
		case a.rank == 1 || b.rank == 1:
			pos = 2 * signInt(b.rank-a.rank)
		case abs(b.rank-a.rank) >= 2:
			pos = signInt(b.rank - a.rank)
		}
	}
	return 1000*kind + 100*(1+d) + 10*(bucket(b.exchange-a.exchange)+3) + pos + 3
}

func (p *player) act(seed uint64, id, ply, base int, arm string, b bank) {
	m := p.legal[base]
	c := Case{Game: id, Side: 1 - 2*int8(id%2)}
	if !checkpoint(&p.match, &c, base, seed+uint64(ply)*10000) {
		p.advance(m)
		return
	}
	p.eligible++
	if arm == "tiny" {
		p.advance(m)
		return
	}
	moves := [2]move{m, find(&p.match, c.Options[1-c.Base].Move)}
	// Index 0 is always the sampled move, irrespective of presentation order.
	adv := -1
	if arm != "blind" && arm != "local" && arm != "exchange" && arm != "exact" {
		if v, ok := b.Advice[pair(c)]; ok {
			adv = int(v-1) ^ c.Base
			p.hits++
		}
	}
	choice := 0
	if arm == "raw" {
		if adv == 1 {
			choice = 1
			p.disagree++
			p.accept++
		}
	} else {
		deep := arm != "exact"
		info := [2]opinion{assess(moves[0], deep), assess(moves[1], deep)}
		exact := 0
		if info[0].danger && !info[1].danger {
			exact = 1
		}
		choice = exact
		switch arm {
		case "train", "prune":
			// Counter-based assignment independent of sampling and pairing.
			rng := rand.New(rand.NewPCG(seed+8800000, uint64(ply)*games+uint64(id)))
			choice = rng.IntN(2)
			for kind := 1; kind <= 3; kind++ {
				fallback, other := exact, adv
				if kind == 2 {
					fallback = 0
				}
				if kind == 3 {
					other = 1 - exact
				}
				if other < 0 || other == fallback {
					continue
				}
				k := contextKey(kind, info[fallback], info[other])
				p.samples = append(p.samples, signal{k, choice == other})
			}
		case "trust", "draft", "solo", "blind", "paired", "route", "local":
			if (arm == "route" || arm == "local") && math.Abs(info[1].exchange-info[0].exchange) >= .12 {
				choice = 0
				if info[1].exchange > info[0].exchange {
					choice = 1
				}
				break
			}
			kind := 1
			if arm == "solo" {
				kind = 2
				choice = 0
			}
			if arm == "blind" || arm == "local" {
				kind = 3
				adv = 1 - choice
			}
			if adv >= 0 && adv != choice {
				p.disagree++
				rules := b.Live
				if arm == "paired" || arm == "route" {
					rules = b.Paired
				}
				if arm == "draft" {
					rules = b.Draft
				}
				k := contextKey(kind, info[choice], info[adv])
				if rules[k] != 0 {
					choice = adv
					p.accept++
				}
			}
		case "exchange":
			if info[1].exchange > info[0].exchange+1e-9 {
				choice = 1
			}
			if info[0].exchange > info[1].exchange+1e-9 {
				choice = 0
			}
		case "exact":
		default:
			panic(arm)
		}
	}
	p.switched += choice
	p.advance(moves[choice])
}

func recordVotes(s split, a *player, won bool) {
	seen := map[int]bool{}
	for _, q := range a.samples {
		if seen[q.key] {
			continue
		}
		seen[q.key] = true
		i := 0
		if q.switched {
			i = 1
		}
		if s[q.key] == nil {
			s[q.key] = new(count)
		}
		r := s[q.key]
		r.N[i]++
		if won {
			r.Won[i]++
		}
	}
}
func run(g *gpu, book book, b bank, arm string, seed uint64, s split, outcomes *[games]bool) metrics {
	r := metrics{Arm: arm, Seed: seed}
	list := make([]player, games)
	var active []int
	for i := range list {
		list[i].match = match{record: record{Game: i}, p: start(), seen: map[position]int{}, rng: rand.New(rand.NewPCG(seed, uint64(i)))}
		active = append(active, i)
	}
	var rows []candidate
	t := time.Now()
	for ply := 0; len(active) > 0; ply++ {
		pool(len(active), func(i int) { list[active[i]].prepare(book) })
		rows = rows[:0]
		offsets := []uint32{0}
		next := active[:0]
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
		r.Plies += len(active)
		pool(len(active), func(i int) {
			id := active[i]
			list[id].act(seed, id, ply, int(choices[i].Sampled), arm, b)
		})
	}
	r.MS = ms(t)
	var traces []record
	for id := range list {
		a := &list[id]
		require(a.Outcome != "" && (a.Outcome != "ply_cap" || len(a.Moves) == limit))
		won := false
		if a.Outcome == "first_wins" || a.Outcome == "second_wins" {
			won = (a.Outcome == "first_wins") == (id%2 == 0)
			if won {
				r.Wins++
			} else {
				r.Losses++
			}
		} else {
			r.Stops++
		}
		r.Eligible += a.eligible
		r.Hits += a.hits
		r.Disagree += a.disagree
		r.Accept += a.accept
		r.Switch += a.switched
		if outcomes != nil {
			outcomes[id] = won
		} else if s != nil {
			recordVotes(s, a, won)
		} else {
			traces = append(traces, a.record)
		}
	}
	if s == nil && outcomes == nil {
		dump(fmt.Sprintf("results/%d-%s.json.gz", seed, arm), traces)
	}
	fmt.Printf("%s %d %d wins, %d stops, %d eligible, %d accepted, %.1f ms\n", arm, seed, r.Wins, r.Stops, r.Eligible, r.Accept, r.MS)
	return r
}
func delta(r *count) float64 {
	return float64(r.Won[1])/float64(r.N[1]) - float64(r.Won[0])/float64(r.N[0])
}
func score(a, b *count) float64 {
	var r count
	for j := range 2 {
		r.N[j] = a.N[j] + b.N[j]
		r.Won[j] = a.Won[j] + b.Won[j]
	}
	p := float64(r.Won[0]+r.Won[1]) / float64(r.N[0]+r.N[1])
	return delta(&r) / math.Sqrt(p*(1-p)*(1/float64(r.N[0])+1/float64(r.N[1])))
}

// Each active context authorizes the challenger. The FARI decision stores
// its estimated improvement in millionths, with one as the minimum.
func saveRules(train, prune split) {
	draft, live := table{}, table{}
	for k, r := range train {
		if min(r.N[0], r.N[1]) < 120 || delta(r) <= 0 {
			continue
		}
		draft[k] = uint64(max(1., math.Round(delta(r)*1e6)))
		s := prune[k]
		if s != nil && min(s.N[0], s.N[1]) >= 60 && delta(s) > 0 && score(r, s) > 1.5 {
			live[k] = draft[k]
		}
	}
	for name, tab := range map[string]table{"draft": draft, "active": live} {
		if len(tab) > 0 {
			persist("memory", name, tab)
		}
		dump("memory/"+name+".json", tab)
		fmt.Println(name, len(tab))
	}
}
func fitTrust(g *gpu, book book, b bank) {
	must(os.Mkdir("memory", 0700))
	train, prune := split{}, split{}
	var stats []metrics
	for i := range 64 {
		stats = append(stats, run(g, book, b, "train", 110001+uint64(i), train, nil))
	}
	dump("memory/train.json", train)
	for i := range 32 {
		stats = append(stats, run(g, book, b, "prune", 120001+uint64(i), prune, nil))
	}
	dump("memory/prune.json", prune)
	dump("memory/stats.json", stats)
	saveRules(train, prune)
}
func loadRules(name string) table {
	var expected table
	read("memory/"+name+".json", &expected)
	actual := reopen("memory", name)
	require(len(expected) == len(actual))
	for k, v := range expected {
		require(actual[k] == v)
	}
	return actual
}
func test(g *gpu, book book, b bank) {
	b.Live = loadRules("active")
	b.Draft = loadRules("draft")
	must(os.Mkdir("results", 0700))
	arms := []string{"tiny", "exact", "raw", "trust", "draft", "solo", "blind", "exchange"}
	var stats []metrics
	for i := range 10 {
		for j := range arms {
			arm := arms[(i*3+j)%len(arms)]
			stats = append(stats, run(g, book, b, arm, 130001+uint64(i), nil, nil))
		}
	}
	dump("results/batches.json", stats)
}
func verifyTrust() {
	if _, err := os.Stat("selection/paired.json"); err == nil {
		loadSelection()
	} else {
		loadRules("active")
		loadRules("draft")
	}
	var data []metrics
	read("results/batches.json", &data)
	require(len(data) == 80)
	n := 0
	for _, r := range data {
		var traces []record
		path := fmt.Sprintf("results/%d-%s.json.gz", r.Seed, r.Arm)
		f, e := os.Open(path)
		must(e)
		z, e := gzip.NewReader(f)
		must(e)
		must(json.NewDecoder(z).Decode(&traces))
		must(z.Close())
		must(f.Close())
		require(len(traces) == games)
		pool(games, func(i int) {
			game := traces[i]
			require(game.Game == i)
			a := match{p: start(), seen: map[position]int{}}
			for _, code := range game.Moves {
				a.prepare(nil)
				require(a.Outcome == "")
				a.advance(find(&a, code))
			}
			a.prepare(nil)
			require(a.Outcome != "" && a.Outcome == game.Outcome)
		})
		plies := 0
		for _, g := range traces {
			plies += len(g.Moves)
		}
		require(plies == r.Plies)
		n += plies
	}
	fmt.Println("verified", games*len(data), "games and", n, "plies")
}
func main() {
	require(len(os.Args) == 2)
	if os.Args[1] == "verify" {
		verifyTrust()
		return
	}
	b := bank{Advice: advice()}
	f, e := os.Open("weights.f32")
	must(e)
	var w weights
	must(binary.Read(f, binary.LittleEndian, &w))
	must(f.Close())
	g := launch(w)
	book := make(book)
	book.add(start(), 4)
	g.evaluate(16, []uint32{0, 1}, []candidate{{}})
	switch os.Args[1] {
	case "ablate":
		ablate(g, book, b)
	case "follow":
		follow(g, book, b)
	case "fit":
		fitTrust(g, book, b)
	case "test":
		test(g, book, b)
	case "reproduce":
		must(os.Mkdir("results", 0700))
		for _, arm := range []string{"tiny", "exact", "raw"} {
			run(g, book, b, arm, 96101, nil, nil)
		}
	default:
		panic("expected fit, test, reproduce, ablate, follow or verify")
	}
	must(g.in.Close())
	must(g.proc.Wait())
}
