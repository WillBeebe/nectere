//go:build ignore

package main

import (
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"slices"
)

type contest struct {
	Old, New          int
	Plus, Minus, Seen int
	Advance           bool
}
type slate [groups][]contest
type duel struct {
	Slot               [groups]int
	NewOnLeft, Visited uint32
	LeftWin, RightWin  bool
}
type trialLog struct {
	Gen                               int
	Choices                           slate
	Proposed, Accepted                int
	Discovery, Validation             []logRow
	Gate                              [2][2]int // by opponent, gain and loss
	Parent, Challenger, Draft, Winner string
}
type packet [groups]map[int]linearRule

func writePacket(dir string, entries packet) {
	must(os.MkdirAll(dir, 0700))
	raw := table{}
	for k, m := range entries {
		for id, r := range m {
			for j, v := range r {
				raw[1+(k*11000+id)*fields+j] = quantize(v)
			}
		}
	}
	require(len(raw) == 1470*fields)
	persist(dir, "teachers", raw)
}
func sortedTeachers(m map[int]linearRule) []int {
	var ids []int
	for id := range m {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}
func nominations(d *distiller, g int, nets *population, prev *library, t *trialLog) packet {
	rng := rand.New(rand.NewPCG(71001, uint64(g)))
	order := rng.Perm(games)
	pos := 0
	for k, group := range prev.entries {
		ids := sortedTeachers(group)
		rng.Shuffle(len(ids), func(a, b int) { ids[a], ids[b] = ids[b], ids[a] })
		for _, old := range ids {
			t.Choices[k] = append(t.Choices[k], contest{Old: old, New: g*games + order[pos%games]})
			pos++
		}
	}
	var entries packet
	chunks(groups, func(k int) {
		entries[k] = make(map[int]linearRule)
		for _, c := range t.Choices[k] {
			entries[k][c.New] = d.distill(c.New, k, &nets[c.New%games]).Coef
		}
	})
	return entries
}
func (l *league) screen(t *trialLog, prev, fresh *library, nets *population, dir string) {
	var pairs [12000]duel
	for batch := 0; batch < 12; batch += 3 {
		var schedule []fixture
		for j := batch; j < batch+3; j++ {
			seed := startSeed(t.Gen) + uint64(301+j)
			row := pairs[j*games : (j+1)*games]
			for lane := range games {
				rng := rand.New(rand.NewPCG(seed+57000000, uint64(lane)))
				owner := (lane + int(seed%games)*37) % games
				r := &row[lane]
				for k, options := range t.Choices {
					idx := rng.IntN(len(options))
					for options[idx].New%games == owner {
						idx = rng.IntN(len(options))
					}
					r.Slot[k] = idx
					if rng.IntN(2) == 1 {
						r.NewOnLeft |= 1 << k
					}
				}
			}
			for side := range 2 {
				f := fixture{name: []string{"left", "right"}[side], seed: seed, level: 9 * (j % 2)}
				f.student.extra = func(a *individual, id, ply, pick int, s uint64) int {
					pair, x, ok := pairFeatures(a, a.Game, ply, pick, s)
					if !ok {
						return pick
					}
					a.eligible++
					a.hits++
					k := prev.router.route(&x)
					r := &row[a.Game]
					// Both arms may reach the situation in parallel. Record visits per
					// arm with the game's private counter, never mutate a shared mask.
					a.peer |= 1 << k
					c := t.Choices[k][r.Slot[k]]
					rule := prev.entries[k][c.Old]
					if (r.NewOnLeft&(1<<k) != 0) == (side == 0) {
						rule = fresh.entries[k][c.New]
					}
					own := nets[id].predict(&x)
					take := own+margin(&rule, &x) > 0
					if take != (own > 0) {
						a.changed++
					}
					if take {
						return pair[1]
					}
					return pair[0]
				}
				schedule = append(schedule, f)
			}
		}
		outcomes := l.playSeries(schedule, nil)
		for i, q := range outcomes {
			t.Discovery = append(t.Discovery, q.Row)
			for lane, w := range q.Wins {
				r := &pairs[(batch+i/2)*games+lane]
				r.Visited |= q.Visits[lane]
				if i%2 == 0 {
					r.LeftWin = w
				} else {
					r.RightWin = w
				}
			}
		}
	}
	for _, p := range pairs {
		for k, idx := range p.Slot {
			if p.Visited&(1<<k) == 0 {
				continue
			}
			c := &t.Choices[k][idx]
			c.Seen++
			if p.LeftWin == p.RightWin {
				continue
			}
			if p.LeftWin == (p.NewOnLeft&(1<<k) != 0) {
				c.Plus++
			} else {
				c.Minus++
			}
		}
	}
	dump(dir+"/duels.json.gz", &pairs)
}
func mix(t *trialLog, prev, fresh *library) packet {
	var entries packet
	for k, options := range t.Choices {
		entries[k] = make(map[int]linearRule)
		for i := range options {
			c := &options[i]
			n := c.Plus + c.Minus
			c.Advance = n >= 10 && float64(c.Plus-c.Minus) > math.Sqrt(float64(n))
			if c.Advance {
				entries[k][c.New] = fresh.entries[k][c.New]
				t.Proposed++
			} else {
				entries[k][c.Old] = prev.entries[k][c.Old]
			}
		}
	}
	return entries
}
func (l *league) validate(t *trialLog, dir string, prev, draft *library, nets *population) bool {
	var matched [8000][2]bool
	for batch := 0; batch < 8; batch += 2 {
		var schedule []fixture
		for j := batch; j < batch+2; j++ {
			for side, m := range []*library{prev, draft} {
				schedule = append(schedule, fixture{name: []string{"keep", "draft"}[side], seed: startSeed(t.Gen) + uint64(401+j), level: 9 * (j % 2), student: contender{nets: nets, prior: m}})
			}
		}
		for i, q := range l.playSeries(schedule, nil) {
			t.Validation = append(t.Validation, q.Row)
			for lane, w := range q.Wins {
				matched[(batch+i/2)*games+lane][i%2] = w
			}
		}
	}
	dump(dir+"/validation.json.gz", &matched)
	net, discord := 0, 0
	for i, p := range matched {
		if p[0] == p[1] {
			continue
		}
		discord++
		if p[1] {
			net++
			t.Gate[(i/games)%2][0]++
		} else {
			net--
			t.Gate[(i/games)%2][1]++
		}
	}
	for _, v := range t.Gate {
		if v[0]-v[1] < -20 {
			return false
		}
	}
	return float64(net) > math.Sqrt(float64(discord))
}
func loadHeads(g int) *population {
	dir := winDir(g)
	var log school
	read(dir+"/fit.json", &log)
	require(log.Generation == g && len(log.Batches) == 192 && fileHash(dir+"/heads.json.gz") == log.Checkpoint && log.Inherited == fileHash(winDir(g-1)+"/teachers.ftm"))
	n := new(population)
	unpack(dir+"/heads.json.gz", n)
	return n
}
func selectLessons(l *league, d *distiller, g int) {
	dir := winDir(g)
	t := &trialLog{Gen: g, Parent: fileHash(winDir(g-1) + "/teachers.ftm")}
	nets := loadHeads(g)
	prev := decodeLessons(winDir(g-1), &l.champ.router, -1)
	writePacket(dir+"/challengers", nominations(d, g, nets, prev, t))
	fresh := decodeLessons(dir+"/challengers", &l.champ.router, g)
	t.Challenger = fileHash(dir + "/challengers/teachers.ftm")
	l.screen(t, prev, fresh, nets, dir)
	entries := mix(t, prev, fresh)
	writePacket(dir+"/draft", entries)
	t.Draft = fileHash(dir + "/draft/teachers.ftm")
	draft := decodeLessons(dir+"/draft", &l.champ.router, g)
	if l.validate(t, dir, prev, draft, nets) {
		t.Accepted = t.Proposed
	} else {
		entries = prev.entries
	}
	writePacket(dir, entries)
	t.Winner = fileHash(dir + "/teachers.ftm")
	dump(dir+"/selection.json", t)
	fmt.Println("generation", g, "proposed", t.Proposed, "gate", t.Gate, "accepted", t.Accepted)
}
func cycle(gpu *gpu, b book) {
	l := newLeague(gpu, b)
	d := newDistiller(&l.champ.router)
	for g := 1; g <= 10; g++ {
		dir := winDir(g)
		if _, err := os.Stat(dir + "/fit.json"); os.IsNotExist(err) {
			fitGeneration(l, g)
		}
		if _, err := os.Stat(dir + "/selection.json"); os.IsNotExist(err) {
			selectLessons(l, d, g)
		}
		var log trialLog
		read(dir+"/selection.json", &log)
		require(log.Gen == g && log.Winner == fileHash(dir+"/teachers.ftm") && log.Parent == fileHash(winDir(g-1)+"/teachers.ftm"))
	}
}
func init() { commands["cycle"] = func() { useGPU(cycle) } }
