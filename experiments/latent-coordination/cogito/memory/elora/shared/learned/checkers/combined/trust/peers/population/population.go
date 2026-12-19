//go:build ignore

package main

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"time"
)

type population [games]head
type bankData [games][]sample
type playMode struct {
	training, refine bool
	seed             uint64
	tag              string
	nets             *population
	// The callback receives only current features, never a future reply.
	decide func(id int, x vector, own float64) (bool, bool)
}
type individual struct {
	boardGame
	changed int
}

// Score forced exchanges only. Each call is from the side-to-move perspective.
// Only generate complete capture turns, never expand quiet continuations here.
func forced(p position, depth int) float64 {
	if depth == 0 {
		return 0
	}
	var jumps []move
	for i, v := range p.b {
		if v*p.side <= 0 {
			continue
		}
		x, y := i%8, i/8
		found := false
		for _, dy := range [...]int{-1, 1} {
			if (v == p.side && dy != int(p.side)) || y+2*dy < 0 || y+2*dy >= 8 {
				continue
			}
			if (x >= 2 && p.b[i+dy*8-1]*p.side < 0 && p.b[i+dy*16-2] == 0) ||
				(x <= 5 && p.b[i+dy*8+1]*p.side < 0 && p.b[i+dy*16+2] == 0) {
				found = true
				break
			}
		}
		if found {
			m := move{}
			m.path[0] = byte(i)
			expand(p, i, m, true, &jumps)
		}
	}
	if len(jumps) == 0 {
		return 0
	}
	if len(jumps) == 1 {
		return swing(p, jumps[0]) - forced(jumps[0].next, depth-1)
	}
	total, den := 0., 0.
	for _, a := range jumps {
		w := math.Exp(10 * float64(teacher(features(a))))
		total += w * (swing(p, a) - forced(a.next, depth-1))
		den += w
	}
	return total / den
}

// Feature 0 uses the old soft forecast, feature 1 extends the forced exchanges.
// Both learners and controls pay the same search cost.
func forecast(m move) vector {
	r := rankOf(m)
	x := features(m)
	op := legal(m.next)
	v := vector{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, float64(r) / 5, bit(r == 1), bit(r == 6), float64(x[4]), float64(x[5]), float64(x[10]) * 2, float64(x[11]), 0}
	if len(op) == 0 {
		v[0] = 3
		v[1] = 3
		return v
	}
	v[2] = bit(op[0].jumps > 0)
	v[3] = math.Min(1.5, float64(len(op))/8)
	den := 0.
	for _, q := range op {
		w := math.Exp(10 * float64(teacher(features(q))))
		loss := swing(m.next, q)
		next := legal(q.next)
		soft, deep, crown, exposed, sum := 0., 0., 0., 0., 0.
		for _, a := range next {
			value := swing(q.next, a)
			f := features(a)
			u := math.Exp(10 * float64(teacher(f)))
			soft += u * value
			deep += u * (value - forced(a.next, 4))
			exposed += u * float64(f[11])
			crown += u * bit(a.crown)
			sum += u
		}
		if sum == 0 {
			deep = -4
			soft = -4
			sum = 1
		}
		den += w
		v[0] += w * (soft/sum - loss)
		v[1] += w * (deep/sum - loss)
		v[4] += w * loss
		v[5] += w * bit(q.crown)
		v[6] += w * bit(len(next) > 0 && next[0].jumps > 0)
		v[7] += w * crown / sum
		v[8] += w * exposed / sum
		v[9] += w * math.Min(1.5, float64(len(next))/8)
		v[10] += w * bit(len(next) <= 1)
		v[11] += w * bit(len(next) == 0)
	}
	for _, j := range []int{0, 1, 4, 5, 6, 7, 8, 9, 10, 11} {
		v[j] /= den
	}
	return v
}
func inputs(m, n move, base int) vector {
	a, b := forecast(m), forecast(n)
	var x vector
	for j := range x {
		x[j] = max(-2., min(2., b[j]-a[j]))
	}
	x[19] = float64(base*2 - 1)
	return x
}
func (g *individual) chooseOne(cfg *playMode, id, ply, sampled int) {
	// During fitting, id is the permanent owner. Rotate for balanced test colors.
	owner := id
	if !cfg.training {
		owner = (id + int(cfg.seed%1000)*37) % games
	}
	m := g.legal[sampled]
	if cfg.training {
		balance, _ := material(g.p)
		g.history = append(g.history, balance)
	} else if g.p.side != 1-2*int8(id%2) {
		g.advance(m)
		return
	}
	c := Case{Game: id, Side: g.p.side}
	if !checkpoint(&g.match, &c, sampled, cfg.seed+uint64(ply)*10000) {
		g.advance(m)
		return
	}
	g.eligible++
	pair := [2]move{m, find(&g.match, c.Options[1-c.Base].Move)}
	base := 0
	if assess(pair[0], false).danger && !assess(pair[1], false).danger {
		base = 1
	}
	x := inputs(pair[base], pair[1-base], base)
	take := false
	if cfg.training {
		coin := rand.New(rand.NewPCG(cfg.seed+19000000, uint64(ply)*games+uint64(id)))
		if !cfg.refine || coin.IntN(2) == 0 {
			take = coin.IntN(2) == 1
			g.learn = append(g.learn, experience{sample: sample{X: x, Took: take}, ply: ply, side: g.p.side, balance: g.history[ply]})
		} else {
			take = cfg.nets[owner].predict(&x) > 0
		}
	} else {
		own := cfg.nets[owner].predict(&x)
		var hit bool
		take, hit = cfg.decide(owner, x, own)
		if hit {
			g.hits++
		}
		if take != (own > 0) {
			g.changed++
		}
	}
	if take {
		base = 1 - base
	}
	g.switched += base
	g.advance(pair[base])
}
func playOne(g *gpu, b book, cfg playMode, data *bankData) logRow {
	r := logRow{Arm: cfg.tag, Seed: cfg.seed}
	list := make([]individual, games)
	var active []int
	for i := range list {
		list[i].match = match{record: record{Game: i}, p: start(), seen: map[position]int{}, rng: rand.New(rand.NewPCG(cfg.seed, uint64(i)))}
		active = append(active, i)
	}
	var rows []candidate
	t := time.Now()
	for ply := 0; len(active) > 0; ply++ {
		pool(len(active), func(i int) { list[active[i]].prepare(b) })
		next := active[:0]
		rows = rows[:0]
		offsets := []uint32{0}
		for _, id := range active {
			a := &list[id]
			if a.Outcome != "" {
				continue
			}
			next = append(next, id)
			rows = append(rows, a.rows...)
			offsets = append(offsets, uint32(len(rows)))
		}
		active = next
		if len(active) == 0 {
			break
		}
		ch, _ := g.evaluate(16, offsets, rows)
		r.Plies += len(ch)
		pool(len(active), func(i int) { id := active[i]; list[id].chooseOne(&cfg, id, ply, int(ch[i].Sampled)) })
	}
	r.MS = ms(t)
	var traces []record
	for i := range list {
		a := &list[i]
		r.Eligible += a.eligible
		r.Hits += a.hits
		r.Accept += a.changed
		r.Switch += a.switched
		score := 0.
		switch a.Outcome {
		case "first_wins":
			score = 1
		case "second_wins":
			score = -1
		case "repetition_stop", "quiet_stop", "ply_cap":
		default:
			panic(a.Outcome)
		}
		if score == 0 {
			r.Stops++
		} else if (score > 0) == (i%2 == 0) {
			r.Wins++
		} else {
			r.Losses++
		}
		if !cfg.training {
			traces = append(traces, a.record)
			continue
		}
		final, _ := material(a.p)
		a.history = append(a.history, final)
		for _, e := range a.learn {
			after := a.history[min(e.ply+8, len(a.history)-1)]
			reward := float64(e.side) * (.55*min(3., max(-3., after-e.balance)) + .45*score)
			if !e.Took {
				reward = -reward
			}
			e.Target = reward
			data[i] = append(data[i], e.sample)
			r.Samples++
		}
	}
	if !cfg.training {
		dump(fmt.Sprintf("results/%d-%s.json.gz", cfg.seed, cfg.tag), traces)
	}
	fmt.Println(cfg.tag, cfg.seed, r.Wins, r.Samples, r.MS)
	return r
}
func fitPopulation(g *gpu, b book) {
	must(os.Mkdir("models", 0700))
	data := new(bankData)
	nets := new(population)
	for i := range games {
		data[i] = make([]sample, 0, 6600)
	}
	var stats []logRow
	for stage, tag := range []string{"initial", "refined"} {
		for j := range 96 {
			cfg := playMode{training: true, refine: stage == 1, seed: uint64(300001 + 96*stage + j), tag: tag, nets: nets}
			stats = append(stats, playOne(g, b, cfg, data))
		}
		var counts [games]int
		pool(games, func(id int) {
			counts[id] = len(data[id])
			require(counts[id] > 0)
			nets[id] = fitHead(data[id], uint64(400001+stage*games+id))
		})
		dump("models/"+tag+".json.gz", nets)
		dump("models/"+tag+"-counts.json", counts)
		fmt.Println("frozen", tag, fileHash("models/"+tag+".json.gz"))
	}
	dump("models/train.json", stats)
}
func useGPU(fn func(*gpu, book)) {
	var w weights
	f, e := os.Open("weights.f32")
	must(e)
	must(binary.Read(f, binary.LittleEndian, &w))
	must(f.Close())
	g := launch(w)
	b := make(book)
	b.add(start(), 4)
	g.evaluate(16, []uint32{0, 1}, []candidate{{}})
	fn(g, b)
	must(g.in.Close())
	must(g.proc.Wait())
}

var commands = map[string]func(){"fit": func() { useGPU(fitPopulation) }, "verify": verifyRecords}

func main() { require(len(os.Args) == 2); fn := commands[os.Args[1]]; require(fn != nil); fn() }
