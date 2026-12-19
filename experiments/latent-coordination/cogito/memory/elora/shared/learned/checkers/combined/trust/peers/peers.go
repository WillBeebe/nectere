//go:build ignore

package main

import (
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"time"
)

// Features always describe the other move relative to the one-ply fallback.
// Both colors use the same forward orientation.
const width, hidden = 20, 12

type vector [width]float64
type head struct {
	Linear vector
	In     [hidden]vector
	Out    [hidden]float64
}
type sample struct {
	X      vector
	Target float64
	Took   bool
}
type experience struct {
	sample
	ply     int
	side    int8
	balance float64
}
type boardGame struct {
	match
	history                                []float64
	learn                                  []experience
	eligible, hits, peer, accept, switched int
}
type settings struct {
	stage, arm string
	seed       uint64
	focus      int
	nets       [2]*head
	rules      []rule
	reference  bank
}
type logRow struct {
	Arm                                                                           string
	Seed                                                                          uint64
	Plies, Eligible, Hits, Disagree, Accept, Switch, Wins, Losses, Stops, Samples int
	MS                                                                            float64
}

func dot(a, b *vector) float64 {
	s := 0.
	for i := range a {
		s += a[i] * b[i]
	}
	return s
}
func (n *head) predict(x *vector) float64 {
	y := dot(x, &n.Linear)
	for h := range hidden {
		y += n.Out[h] * math.Tanh(dot(x, &n.In[h]))
	}
	return y
}
func fitHead(data []sample, seed uint64) head {
	rng := rand.New(rand.NewPCG(seed, 633))
	var n, avg head
	for h := range hidden {
		for j := range width {
			n.In[h][j] = .16 * rng.NormFloat64()
		}
		n.Out[h] = .08 * rng.NormFloat64()
	}
	// Average iterates over the final two shuffled passes.
	weight := 0.
	for epoch := range 5 {
		rng.Shuffle(len(data), func(i, j int) { data[i], data[j] = data[j], data[i] })
		step := .0015 / float64(1+2*epoch)
		for i := range data {
			d := &data[i]
			x := &d.X
			y := dot(x, &n.Linear)
			var a [hidden]float64
			for h := range hidden {
				a[h] = math.Tanh(dot(x, &n.In[h]))
				y += a[h] * n.Out[h]
			}
			err := step * (y - d.Target)
			for j := range x {
				n.Linear[j] -= err * x[j]
			}
			for h, v := range a {
				grad := err * n.Out[h] * (1 - v*v)
				n.Out[h] -= err * v
				for j := range x {
					n.In[h][j] -= grad * x[j]
				}
			}
			if epoch >= 3 && i%512 == 0 {
				weight++
				for j := range width {
					avg.Linear[j] += (n.Linear[j] - avg.Linear[j]) / weight
				}
				for h := range hidden {
					avg.Out[h] += (n.Out[h] - avg.Out[h]) / weight
					for j := range width {
						avg.In[h][j] += (n.In[h][j] - avg.In[h][j]) / weight
					}
				}
			}
		}
	}
	require(weight > 0)
	return avg
}
func bit(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
func material(p position) (float64, int) {
	v := 0.
	count := 0
	for _, a := range p.b {
		if a == 0 {
			continue
		}
		count++
		if a == 1 || a == -1 {
			v += float64(a)
		} else {
			v += .8 * float64(a)
		}
	}
	return v, count
}

// For both candidate moves consider all opponent replies and our response.
// Soft weights model the stochastic proposal policy rather than perfect play.
func describe(m move) vector {
	r := rankOf(m)
	x := features(m)
	op := legal(m.next)
	v := vector{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
		float64(r) / 5, bit(r == 1), bit(r == 6), float64(x[4]), float64(x[5]), float64(x[10]) * 2, float64(x[11]), 0}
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
		best, soft, crown, exposed, sum := 0., 0., 0., 0., 0.
		for _, a := range next {
			value := swing(q.next, a)
			f := features(a)
			u := math.Exp(10 * float64(teacher(f)))
			best = max(best, value)
			soft += u * value
			exposed += u * float64(f[11])
			crown += u * bit(a.crown)
			sum += u
		}
		if sum == 0 {
			best = -4
			soft = -4
			sum = 1
		}
		den += w
		v[0] += w * (best - loss)
		v[1] += w * (soft/sum - loss)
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
func contrast(m, n move, baseline int) vector {
	a, b := describe(m), describe(n)
	var d vector
	for j := range a {
		d[j] = max(-2., min(2., b[j]-a[j]))
	}
	// The proposer has a weak prior preference for the sampled move.
	d[19] = float64(2*baseline - 1)
	return d
}
func (a *boardGame) choose(s *settings, id, ply, sampled int) {
	balance, pieces := material(a.p)
	train := s.stage != "eval"
	if train {
		a.history = append(a.history, balance)
	}
	m := a.legal[sampled]
	if !train && a.p.side != 1-2*int8(id%2) {
		a.advance(m)
		return
	}
	c := Case{Game: id, Side: a.p.side}
	if !checkpoint(&a.match, &c, sampled, s.seed+uint64(ply)*10000) {
		a.advance(m)
		return
	}
	a.eligible++
	moves := [2]move{m, find(&a.match, c.Options[1-c.Base].Move)}
	phase := 0
	if pieces < 15 {
		phase = 1
	}
	first, second := assess(moves[0], false), assess(moves[1], false)
	base := 0
	if first.danger && !second.danger {
		base = 1
	}
	pick := base
	if phase == s.focus || s.arm == "both" {
		x := contrast(moves[base], moves[1-base], base)
		if train {
			rng := rand.New(rand.NewPCG(9300000+s.seed, uint64(ply)*games+uint64(id)))
			if s.stage != "refine" || rng.IntN(2) == 0 {
				took := rng.IntN(2) == 1
				if took {
					pick = 1 - base
				}
				a.learn = append(a.learn, experience{sample: sample{X: x, Took: took}, ply: ply, side: a.p.side, balance: balance})
			} else if s.nets[phase].predict(&x) > 0 {
				pick = 1 - base
			}
		} else if s.nets[phase].predict(&x) > 0 {
			pick = 1 - base
		}
	} else if !train {
		a.peer++
		if s.reference.Live != nil {
			pick = priorChoice(moves, base, s.reference.Live)
		}
		original := pick
		if len(s.rules) > 0 {
			x := contrast(moves[base], moves[1-base], base)
			for _, r := range s.rules {
				if matches(r, &x) {
					a.hits++
					pick = base
					if r.Change {
						pick = 1 - base
					}
					if pick != original {
						a.accept++
					}
					break
				}
			}
		}
	}
	a.switched += pick
	a.advance(moves[pick])
}

func batch(g *gpu, b book, s settings, examples *[]sample) logRow {
	row := logRow{Arm: s.arm, Seed: s.seed}
	train := s.stage != "eval"
	list := make([]boardGame, games)
	var active []int
	for i := range list {
		list[i].match = match{record: record{Game: i}, p: start(), seen: map[position]int{}, rng: rand.New(rand.NewPCG(s.seed, uint64(i)))}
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
		row.Plies += len(ch)
		pool(len(active), func(i int) {
			id := active[i]
			list[id].choose(&s, id, ply, int(ch[i].Sampled))
		})
	}
	row.MS = ms(t)
	var traces []record
	for i := range list {
		a := &list[i]
		row.Eligible += a.eligible
		row.Hits += a.hits
		row.Disagree += a.peer
		row.Accept += a.accept
		row.Switch += a.switched
		score := 0.
		switch a.Outcome {
		case "first_wins":
			score = 1
		case "second_wins":
			score = -1
		case "quiet_stop", "repetition_stop", "ply_cap":
		default:
			panic(a.Outcome)
		}
		if score == 0 {
			row.Stops++
		} else if (score > 0) == (i%2 == 0) {
			row.Wins++
		} else {
			row.Losses++
		}
		if !train {
			traces = append(traces, a.record)
			continue
		}
		final, _ := material(a.p)
		a.history = append(a.history, final)
		for _, e := range a.learn {
			after := a.history[min(e.ply+8, len(a.history)-1)]
			gain := min(3., max(-3., after-e.balance))
			reward := float64(e.side) * (.55*gain + .45*score)
			if !e.Took {
				reward = -reward
			}
			e.Target = reward
			*examples = append(*examples, e.sample)
			row.Samples++
		}
	}
	if !train {
		dump(fmt.Sprintf("results/%d-%s.json.gz", s.seed, s.arm), traces)
	}
	return row
}
func learn(g *gpu, b book, name string) {
	must(os.Mkdir(name, 0700))
	id := map[string]int{"A": 0, "B": 1}[name]
	start := uint64(210001 + 10000*id)
	var stats []logRow
	var samples []sample
	var n head
	for _, stage := range []struct {
		tag  string
		size int
	}{{"initial", 24}, {"refine", 16}, {"distill", 8}, {"validate", 8}} {
		s := settings{stage: stage.tag, arm: stage.tag, focus: id}
		s.nets[id] = &n
		if stage.tag == "distill" || stage.tag == "validate" {
			samples = nil
		}
		for range stage.size {
			s.seed = start + uint64(len(stats))
			r := batch(g, b, s, &samples)
			stats = append(stats, r)
			fmt.Println(name, stage.tag, s.seed, r.Samples, r.MS)
		}
		switch stage.tag {
		case "initial", "refine":
			n = fitHead(samples, s.seed)
			dump(name+"/"+stage.tag+".json", n)
		case "distill":
			tree := distill(&n, samples)
			dump(name+"/tree.json", tree)
		case "validate":
			var tree []rule
			read(name+"/tree.json", &tree)
			publishLesson(name, id, tree, samples)
		}
	}
	dump(name+"/stats.json", stats)
}
func fileHash(path string) string {
	data, e := os.ReadFile(path)
	must(e)
	return fmt.Sprintf("%x", sha256.Sum256(data))
}
func main() {
	require(len(os.Args) == 2)
	cmd := os.Args[1]
	if cmd == "verify" {
		verifyRecords()
		return
	}
	var w weights
	f, e := os.Open("weights.f32")
	must(e)
	must(binary.Read(f, binary.LittleEndian, &w))
	must(f.Close())
	g := launch(w)
	b := make(book)
	b.add(start(), 4)
	g.evaluate(16, []uint32{0, 1}, []candidate{{}})
	switch cmd {
	case "A", "B":
		learn(g, b, cmd)
	case "strong", "coldA", "coldB":
		probe(g, b, cmd)
	case "test", "reproduce", "confirm":
		evaluate(g, b, cmd)
	default:
		panic(cmd)
	}
	must(g.in.Close())
	must(g.proc.Wait())
}

func verifyRecords() {
	var stats []logRow
	read("results/batches.json", &stats)
	require(len(stats) > 0)
	total := 0
	for _, r := range stats {
		file := fmt.Sprintf("results/%d-%s.json.gz", r.Seed, r.Arm)
		f, e := os.Open(file)
		must(e)
		z, e := gzip.NewReader(f)
		must(e)
		var records []record
		must(json.NewDecoder(z).Decode(&records))
		must(z.Close())
		must(f.Close())
		require(len(records) == games)
		pool(games, func(i int) {
			a := match{p: start(), seen: map[position]int{}}
			require(records[i].Game == i)
			for _, code := range records[i].Moves {
				a.prepare(nil)
				require(a.Outcome == "")
				a.advance(find(&a, code))
			}
			a.prepare(nil)
			require(a.Outcome == records[i].Outcome && a.Outcome != "")
		})
		n := 0
		for _, rec := range records {
			n += len(rec.Moves)
		}
		require(n == r.Plies)
		total += n
	}
	fmt.Printf("Replayed %d games, %d plies\n", len(stats)*games, total)
}
