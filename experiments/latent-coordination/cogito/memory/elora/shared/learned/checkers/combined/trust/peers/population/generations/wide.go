//go:build ignore

package main

import (
	"fmt"
	"os"
)

// The extra search arm considers every turn after the same unassisted opening.
// Only closely scored ordinary moves are passed to the neural tiebreaker.
func widePolicy(s contender, depth int) contender {
	require(depth > 0)
	s.extra = func(a *individual, owner, ply, sampled int, seed uint64) int {
		id := a.Game
		if ply < 4+2*((id/2)%4) || len(a.legal) < 2 {
			return sampled
		}
		var score [128]float64
		evaluateTurns(a.p, a.legal, depth, score[:])
		best, alt := -1, -1
		for j, m := range a.legal {
			if n := a.seen[m.next]; n == 2 {
				score[j] = 0
			} else if n == 1 && score[j] > 0 {
				score[j] -= .18
			}
			if best < 0 || score[j] > score[best] {
				best, alt = j, best
			} else if alt < 0 || score[j] > score[alt] {
				alt = j
			}
		}
		gap := score[best] - score[alt]
		if s.nets == nil || gap > .18 || !regular(a.p, a.legal[best]) || !regular(a.p, a.legal[alt]) {
			return best
		}
		a.eligible++
		pair := [2]int{best, alt}
		base := 0
		if assess(a.legal[best], false).danger && !assess(a.legal[alt], false).danger {
			pair = [2]int{alt, best}
			base = 1
		}
		x := inputs(a.legal[pair[0]], a.legal[pair[1]], base)
		own := s.nets[owner].predict(&x)
		v := own
		if s.prior != nil {
			v = s.prior.strength(owner, x, own)
			a.hits++
		}
		if base == 1 {
			v = -v
			own = -own
		}
		if (.5*v > gap) != (.5*own > gap) {
			a.changed++
		}
		if .5*v > gap {
			return alt
		}
		return best
	}
	return s
}
func (l *league) entrant(gen int) contender {
	n := new(population)
	dir := folder(gen)
	var s generationLog
	read(dir+"/summary.json", &s)
	require(s.Gen == gen && s.Checkpoint == fileHash(dir+"/heads.json.gz") && s.Packet == fileHash(dir+"/teachers.ftm"))
	unpack(dir+"/heads.json.gz", n)
	return contender{nets: n, prior: decodeLessons(dir, &l.champ.router, gen)}
}
func preview(g *gpu, b book) {
	l := newLeague(g, b)
	first := l.entrant(1)
	dir := "preview"
	must(os.MkdirAll(dir+"/results", 0700))
	var rows []logRow
	for j := range 2 {
		for _, level := range []int{0, 9} {
			for depth := 1; depth <= 3; depth++ {
				f := fixture{name: fmt.Sprintf("depth%d_level%d", depth, level), seed: uint64(620001 + j), student: widePolicy(first, depth), level: level, dir: dir}
				r := l.play(f, nil)
				rows = append(rows, r)
				fmt.Println(r.Arm, r.Seed, r.Wins, r.Losses, r.Stops, r.Eligible, r.Accept, r.MS)
			}
		}
	}
	dump(dir+"/results/batches.json", rows)
}
func init() { commands["preview"] = func() { useGPU(preview) } }
