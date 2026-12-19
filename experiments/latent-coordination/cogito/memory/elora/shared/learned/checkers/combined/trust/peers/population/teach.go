//go:build ignore

package main

import (
	"fmt"
	"math"
	"math/rand/v2"
	"os"
)

const fields = width + 1

type linearRule [fields]float64
type gram [fields]linearRule

// Ridge regression on public, unlabelled inputs and private neural responses.
// Cholesky factorization works here because the diagonal penalty is positive.
func (a *gram) factor() {
	for i := range fields {
		a[i][i] += .5
		for j := 0; j <= i; j++ {
			v := a[i][j]
			for k := range j {
				v -= a[i][k] * a[j][k]
			}
			if i == j {
				require(v > 0)
				a[i][j] = math.Sqrt(v)
			} else {
				a[i][j] = v / a[j][j]
			}
		}
	}
}
func (a *gram) solve(b linearRule) linearRule {
	for j := range b {
		for k := range j {
			b[j] -= b[k] * a[j][k]
		}
		b[j] /= a[j][j]
	}
	for j := width; j >= 0; j-- {
		for k := j + 1; k < fields; k++ {
			b[j] -= b[k] * a[k][j]
		}
		b[j] /= a[j][j]
	}
	return b
}
func augmented(x vector) linearRule {
	var z linearRule
	copy(z[:], x[:])
	z[width] = 1
	return z
}
func packetKey(k, i, j int) int { return 1 + (k*games+i)*fields + j }
func quantize(v float64) uint64 {
	return uint64(32768 + math.Round(max(-32767., min(32767., 8192*v))))
}
func teachPopulation() {
	var rows []sample
	var p partition
	nets := new(population)
	unpack("models/refined.json.gz", nets)
	read("ranking/dictionary.json", &p)
	unpack("probe/map.gz", &rows)
	must(os.Mkdir("lessons", 0700))
	routing := table{}
	for k := 0; k <= groups; k++ {
		x := p.Scale
		if k < groups {
			x = p.Centers[k]
		}
		for j, v := range x {
			routing[k*width+j+1] = math.Float64bits(v) + 1
		}
	}
	persist("lessons", "routing", routing)
	var byGroup [groups][]vector
	for i := range rows {
		x := rows[i].X
		k := p.route(&x)
		byGroup[k] = append(byGroup[k], x)
	}
	for _, seat := range []string{"teachers", "random"} {
		var ids preferences
		read("ranking/"+seat+".json", &ids)
		var parts [groups]table
		pool(groups, func(k int) {
			var a gram
			for _, x := range byGroup[k] {
				z := augmented(x)
				for j, u := range z {
					for h := 0; h <= j; h++ {
						a[j][h] += u * z[h]
					}
				}
			}
			a.factor()
			parts[k] = table{}
			for _, id := range ids[k] {
				var b linearRule
				for _, x := range byGroup[k] {
					y := nets[id].predict(&x)
					for j, u := range x {
						b[j] += y * u
					}
					b[width] += y
				}
				for j, v := range a.solve(b) {
					parts[k][packetKey(k, id, j)] = quantize(v)
				}
			}
		})
		all := table{}
		for _, part := range parts {
			for key, v := range part {
				all[key] = v
			}
		}
		persist("lessons", seat, all)
		fmt.Println(seat, len(all), "events")
	}
}

// Precompute the sum of all received rules excluding the recipient's own.
// The decision path needs no network other than the learner's private head.
type council struct {
	router partition
	sum    [groups][games]linearRule
	votes  [groups][games]int
}

func receiveCouncil(seat string, sham bool) *council {
	c := new(council)
	routing := reopen("lessons", "routing")
	require(len(routing) == (groups+1)*width)
	for k := 0; k <= groups; k++ {
		x := &c.router.Scale
		if k < groups {
			x = &c.router.Centers[k]
		}
		for j := range x {
			raw := routing[k*width+j+1]
			require(raw != 0)
			x[j] = math.Float64frombits(raw - 1)
			require(!math.IsInf(x[j], 0) && !math.IsNaN(x[j]) && (k != groups || x[j] > 0))
		}
	}
	rng := rand.New(rand.NewPCG(9993, 901))
	raw := reopen("lessons", seat)
	count := 0
	for k := range groups {
		var total linearRule
		var emitted [games]bool
		n := 0
		for id := range games {
			if raw[packetKey(k, id, 0)] == 0 {
				continue
			}
			emitted[id] = true
			n++
			perm := rng.Perm(width)
			for j := range fields {
				word := raw[packetKey(k, id, j)]
				require(word > 0 && word <= 65535)
				v := (float64(word) - 32768) / 8192
				dst := j
				if sham && j < width {
					dst = perm[j]
				}
				total[dst] += v
				c.sum[k][id][dst] = -v
				count++
			}
		}
		for id := range games {
			for j, v := range total {
				c.sum[k][id][j] += v
			}
			c.votes[k][id] = n
			if emitted[id] {
				c.votes[k][id]--
			}
		}
	}
	require(count == len(raw))
	return c
}
func (c *council) decision(id int, x vector, own float64) (bool, bool) {
	k := c.router.route(&x)
	if c.votes[k][id] == 0 {
		return own > 0, false
	}
	r := &c.sum[k][id]
	s := own + r[width]
	for j, v := range x {
		s += v * r[j]
	}
	return s > 0, true
}

func trial(g *gpu, b book, startSeed, count int, arms []string) {
	nets := new(population)
	unpack("models/refined.json.gz", nets)
	councils := map[string]*council{
		"taught": receiveCouncil("teachers", false),
		"random": receiveCouncil("random", false),
		"sham":   receiveCouncil("teachers", true),
	}
	must(os.Mkdir("results", 0700))
	var rows []logRow
	for i := range count {
		seed := uint64(startSeed + i)
		for j := range arms {
			tag := arms[(i+j)%len(arms)]
			if tag == "prior" {
				rows = append(rows, prior(g, b, seed))
				continue
			}
			cfg := playMode{tag: tag, nets: nets, seed: seed}
			switch tag {
			case "alone":
				cfg.decide = func(id int, x vector, own float64) (bool, bool) { return own > 0, false }
			case "tactical":
				cfg.decide = func(id int, x vector, own float64) (bool, bool) { return x[1] > 0, false }
			case "ensemble":
				cfg.decide = func(id int, x vector, own float64) (bool, bool) {
					sum := 0.
					for n := range 24 {
						sum += nets[(id+1+41*n)%games].predict(&x)
					}
					return sum > 0, false
				}
			default:
				require(councils[tag] != nil)
				cfg.decide = councils[tag].decision
			}
			rows = append(rows, playOne(g, b, cfg, nil))
		}
	}
	dump("results/batches.json", rows)
}
func init() {
	commands["teach"] = teachPopulation
	commands["test"] = func() {
		useGPU(func(g *gpu, b book) {
			trial(g, b, 340001, 20, []string{"prior", "alone", "taught", "random", "sham", "tactical", "ensemble"})
		})
	}
	commands["confirm"] = func() {
		useGPU(func(g *gpu, b book) {
			trial(g, b, 350001, 50, []string{"prior", "alone", "taught", "random", "tactical", "ensemble"})
		})
	}
}
