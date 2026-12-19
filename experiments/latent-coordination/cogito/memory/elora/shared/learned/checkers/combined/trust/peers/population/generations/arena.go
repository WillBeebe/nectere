//go:build ignore

package main

import (
	"fmt"
	"math/rand/v2"
	"time"
)

// Level 0 is the historical proposer. Level 9 is the complete previous
// champion. Intermediate levels give it control on level/9 of its turns.
type league struct {
	gpu      *gpu
	book     book
	original *population
	champ    *council
}
type contender struct {
	nets  *population
	prior *library
	// Only the extra search experiments install a different choice policy.
	extra func(a *individual, who, ply, sampled int, seed uint64) int
}
type fixture struct {
	name      string
	seed      uint64
	level     int
	student   contender
	self      bool
	explore   int // percent randomized on eligible turns, zero in all tests
	dir       string
	calibrate bool
}

func (l *league) opponent(a *individual, id, owner, ply, sampled, level int, seed uint64) int {
	if level == 0 {
		return sampled
	}
	if level < 9 {
		draw := rand.New(rand.NewPCG(47000000+seed, uint64(ply*games+id)))
		if draw.IntN(9) >= level {
			return sampled
		}
	}
	j, x, ok := pairFeatures(a, id, ply, sampled, seed)
	if !ok {
		return sampled
	}
	own := l.original[owner].predict(&x)
	take, _ := l.champ.decision(owner, x, own)
	if take {
		return j[1]
	}
	return j[0]
}
func pairFeatures(a *individual, id, ply, sampled int, seed uint64) ([2]int, vector, bool) {
	c := Case{Game: id, Side: a.p.side}
	if !checkpoint(&a.match, &c, sampled, seed+uint64(ply)*10000) {
		return [2]int{}, vector{}, false
	}
	alt := -1
	for i, m := range a.legal {
		if turn(m) == c.Options[1-c.Base].Move {
			alt = i
			break
		}
	}
	require(alt >= 0 && alt != sampled)
	indices := [2]int{sampled, alt}
	base := 0
	if assess(a.legal[sampled], false).danger && !assess(a.legal[alt], false).danger {
		indices = [2]int{alt, sampled}
		base = 1
	}
	return indices, inputs(a.legal[indices[0]], a.legal[indices[1]], base), true
}

func (l *league) choose(a *individual, id, ply, sampled int, f *fixture) int {
	owner := (id + int(f.seed%games)*37) % games
	if f.explore > 0 {
		owner = id
		v, _ := material(a.p)
		a.history = append(a.history, v)
	}
	first := a.p.side == 1-2*int8(firstSeat(f, id))
	if f.calibrate {
		if !first {
			return sampled
		}
		return l.opponent(a, id, owner, ply, sampled, f.level, f.seed)
	}
	if !first && !f.self {
		return l.opponent(a, id, owner, ply, sampled, f.level, f.seed)
	}
	s := &f.student
	if s.extra != nil {
		require(f.explore == 0)
		return s.extra(a, owner, ply, sampled, f.seed)
	}
	pair, x, ok := pairFeatures(a, id, ply, sampled, f.seed)
	if !ok {
		return sampled
	}
	a.eligible++
	own := 0.
	if s.nets != nil {
		own = s.nets[owner].predict(&x)
	}
	take := own > 0
	if s.prior != nil {
		take = s.prior.prefer(owner, x, own)
		a.hits++
		if take != (own > 0) {
			a.changed++
		}
	}
	if f.explore > 0 {
		coin := rand.New(rand.NewPCG(f.seed+19000000, uint64(ply*games+id)))
		if coin.IntN(100) < f.explore {
			take = coin.IntN(2) == 1
			a.learn = append(a.learn, experience{sample: sample{X: x, Took: take}, ply: ply, side: a.p.side, balance: a.history[ply]})
		}
	}
	if take {
		return pair[1]
	}
	return pair[0]
}
func (l *league) play(f fixture, data *bankData) logRow {
	require(f.level >= 0 && f.level <= 9 && (data != nil) == (f.explore > 0))
	r := logRow{Arm: f.name, Seed: f.seed}
	list := make([]individual, games)
	active := make([]int, games)
	for i := range list {
		list[i].match = match{record: record{Game: i}, p: start(), seen: map[position]int{}, rng: rand.New(rand.NewPCG(f.seed, uint64(i)))}
		active[i] = i
	}
	var rows []candidate
	t := time.Now()
	for ply := 0; len(active) > 0; ply++ {
		pool(len(active), func(i int) { list[active[i]].prepare(l.book) })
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
		ch, _ := l.gpu.evaluate(16, offsets, rows)
		r.Plies += len(ch)
		pool(len(active), func(i int) {
			id := active[i]
			a := &list[id]
			index := l.choose(a, id, ply, int(ch[i].Sampled), &f)
			if index != int(ch[i].Sampled) {
				a.switched++
			}
			a.advance(a.legal[index])
		})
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
		} else if (score > 0) == (firstSeat(&f, i) == 0) {
			r.Wins++
		} else {
			r.Losses++
		}
		if f.dir != "" {
			traces = append(traces, a.record)
		}
		if data == nil {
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
	if f.dir != "" {
		dump(fmt.Sprintf("%s/results/%d-%s.json.gz", f.dir, f.seed, f.name), traces)
	}
	return r
}
func newLeague(g *gpu, b book) *league {
	l := &league{gpu: g, book: b, original: new(population), champ: receiveCouncil("teachers", false)}
	unpack("models/refined.json.gz", l.original)
	return l
}

func firstSeat(f *fixture, id int) int {
	if f.explore > 0 {
		return (id + int(f.seed)) % 2
	}
	return id % 2
}
