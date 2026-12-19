//go:build ignore

package main

import (
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"sort"
)

const groups = 24

type partition struct {
	Scale, Mean vector
	Centers     [groups]vector
}

func (p *partition) route(x *vector) int {
	best, dist := 0, math.Inf(1)
	for k := range p.Centers {
		d := 0.
		for j, v := range x {
			t := (v - p.Centers[k][j]) * p.Scale[j]
			d += t * t
		}
		if d < dist {
			best, dist = k, d
		}
	}
	return best
}
func learnGroups(rows []sample) *partition {
	p := new(partition)
	for i := range rows {
		for j, v := range rows[i].X {
			p.Mean[j] += v
			p.Scale[j] += v * v
		}
	}
	n := float64(len(rows))
	for j := range p.Mean {
		p.Mean[j] /= n
		p.Scale[j] = 1 / math.Sqrt(max(.04, p.Scale[j]/n-p.Mean[j]*p.Mean[j]))
	}
	order := rand.New(rand.NewPCG(101, 204)).Perm(len(rows))
	for k := range groups {
		p.Centers[k] = rows[order[k]].X
	}
	for iter := range 12 {
		var next [groups]vector
		var counts [groups]int
		for i := range rows {
			k := p.route(&rows[i].X)
			counts[k]++
			for j, v := range rows[i].X {
				next[k][j] += v
			}
		}
		for k, n := range counts {
			if n == 0 {
				next[k] = rows[order[groups*(iter+1)+k]].X
				continue
			}
			for j := range width {
				next[k][j] /= float64(n)
			}
		}
		p.Centers = next
	}
	return p
}

type preferences [groups][]int
type marks struct {
	N      [groups]int
	Global [games]float64
	Edge   [games][groups]float64
}

func scorePanel(p *partition, nets *population, name string) *marks {
	var rows []sample
	unpack("probe/"+name+".gz", &rows)
	ids := make([]int, len(rows))
	m := new(marks)
	for i := range rows {
		k := p.route(&rows[i].X)
		ids[i] = k
		m.N[k]++
	}
	for _, n := range m.N {
		require(n > 0)
	}
	pool(games, func(id int) {
		for i, k := range ids {
			v := rows[i].Target
			if nets[id].predict(&rows[i].X) <= 0 {
				v = -v
			}
			m.Edge[id][k] += v
		}
		for k, n := range m.N {
			m.Global[id] += m.Edge[id][k]
			m.Edge[id][k] /= float64(n)
		}
		m.Global[id] /= float64(len(rows))
	})
	var avg float64
	var local [groups]float64
	for id := range games {
		avg += m.Global[id] / games
		for k := range groups {
			local[k] += m.Edge[id][k] / games
		}
	}
	for id := range games {
		m.Global[id] -= avg
		for k := range groups {
			m.Edge[id][k] -= local[k]
		}
	}
	dump("ranking/"+name+".json", m)
	fmt.Println(name, len(rows), m.N)
	return m
}
func (m *marks) specialty(i, k int) float64 {
	if m.Edge[i][k] <= 0 {
		return 0
	}
	return max(0., m.Edge[i][k]-m.Global[i]) * float64(m.N[k]) / float64(m.N[k]+256)
}
func nominate(a, b *marks) (preferences, preferences) {
	var chosen, random preferences
	var quality [games][groups]float64
	var best [games]int
	for i := range games {
		for k := range groups {
			quality[i][k] = math.Sqrt(a.specialty(i, k) * b.specialty(i, k))
			if quality[i][k] > quality[i][best[i]] {
				best[i] = k
			}
		}
	}
	rng := rand.New(rand.NewPCG(6464, 511))
	var senders [games]bool
	total := 0
	for k := range groups {
		var ids []int
		for i := range games {
			if quality[i][k] > 0 {
				ids = append(ids, i)
			}
		}
		sort.SliceStable(ids, func(i, j int) bool { return quality[ids[i]][k] > quality[ids[j]][k] })
		for rank, i := range ids {
			if rank < 32 || best[i] == k {
				chosen[k] = append(chosen[k], i)
				senders[i] = true
				total++
			}
		}
		random[k] = rng.Perm(games)[:len(chosen[k])]
	}
	active := 0
	for _, v := range senders {
		if v {
			active++
		}
	}
	fmt.Println("teachers", active, "lessons", total)
	return chosen, random
}
func discover() {
	must(os.Mkdir("ranking", 0700))
	var rows []sample
	unpack("probe/map.gz", &rows)
	p := learnGroups(rows)
	dump("ranking/dictionary.json", p)
	nets := new(population)
	unpack("models/refined.json.gz", nets)
	a := scorePanel(p, nets, "discover")
	b := scorePanel(p, nets, "validate")
	chosen, random := nominate(a, b)
	dump("ranking/teachers.json", chosen)
	dump("ranking/random.json", random)
	scorePanel(p, nets, "audit")
}
func init() { commands["discover"] = discover }
