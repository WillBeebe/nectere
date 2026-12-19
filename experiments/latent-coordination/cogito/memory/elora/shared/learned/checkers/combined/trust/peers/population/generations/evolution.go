//go:build ignore

package main

import (
	"fmt"
	"math"
	"os"
	"sort"
)

const retain = 24

type proposed struct {
	ID            int
	Coef          linearRule
	A, B, Quality float64
	Retain        bool
}
type selection struct {
	Gen, Inherited, Offered, Survived, Added, Pruned int
	PanelA, PanelB                                   [groups]int
	ByBirth                                          [11]int
	Rules                                            [groups][]proposed
}
type examples [groups][]sample
type distiller struct {
	rows examples
	xx   [groups]gram
}

func partitionRows(data *bankData, p *partition) examples {
	var out examples
	for _, rows := range data {
		for _, s := range rows {
			k := p.route(&s.X)
			out[k] = append(out[k], s)
		}
	}
	return out
}
func newDistiller(p *partition) *distiller {
	var src []sample
	unpack("probe/map.gz", &src)
	d := new(distiller)
	for _, s := range src {
		k := p.route(&s.X)
		if len(d.rows[k]) >= 512 {
			continue
		}
		d.rows[k] = append(d.rows[k], sample{X: s.X})
		z := augmented(s.X)
		for j, v := range z {
			for h := 0; h <= j; h++ {
				d.xx[k][j][h] += v * z[h]
			}
		}
	}
	for k := range groups {
		require(len(d.rows[k]) > 100)
		d.xx[k].factor()
	}
	return d
}
func (d *distiller) distill(id, k int, n *head) proposed {
	var b linearRule
	for _, sample := range d.rows[k] {
		y := n.predict(&sample.X)
		for j, v := range sample.X {
			b[j] += y * v
		}
		b[width] += y
	}
	out := proposed{ID: id, Coef: d.xx[k].solve(b)}
	for j, v := range out.Coef {
		out.Coef[j] = (float64(quantize(v)) - 32768) / 8192
	}
	return out
}
func testPreference(r *linearRule, rows []sample) float64 {
	require(len(rows) > 0)
	v := 0.
	for i := range rows {
		y := rows[i].Target
		if margin(r, &rows[i].X) > 0 {
			v += y
		} else {
			v -= y
		}
	}
	return v / float64(len(rows))
}
func folder(gen int) string {
	if gen == 0 {
		return "lessons"
	}
	return fmt.Sprintf("lineage/g%02d", gen)
}
func (d *distiller) prune(dir string, gen int, old *library, nets *population, data *bankData, a, b examples) *selection {
	report := &selection{Gen: gen}
	// Each player nominates its strongest well-sampled situation in its
	// own experience. A second, rotating nomination keeps every group covered.
	var nominations [games][2]int
	pool(games, func(id int) {
		var support [groups]int
		var scores [groups]float64
		for j := range data[id] {
			row := &data[id][j]
			k := old.router.route(&row.X)
			support[k]++
			if nets[id].predict(&row.X) > 0 {
				scores[k] += row.Target
			} else {
				scores[k] -= row.Target
			}
		}
		best := math.Inf(-1)
		for k, n := range support {
			v := scores[k] / float64(n+12)
			if n >= 4 && v > best {
				best = v
				nominations[id][0] = k
			}
		}
		k := (id + 7*gen) % groups
		if k == nominations[id][0] {
			k = (k + 1) % groups
		}
		nominations[id][1] = k
	})
	pool(groups, func(k int) {
		report.PanelA[k], report.PanelB[k] = len(a[k]), len(b[k])
		var offers []proposed
		for id, r := range old.entries[k] {
			offers = append(offers, proposed{ID: id, Coef: r})
		}
		for id, q := range nominations {
			if q[0] == k || q[1] == k {
				offers = append(offers, d.distill(gen*games+id, k, &nets[id]))
			}
		}
		require(len(offers) >= retain)
		for j := range offers {
			r := &offers[j]
			r.A = testPreference(&r.Coef, a[k])
			r.B = testPreference(&r.Coef, b[k])
			r.Quality = .5*(r.A+r.B) - .25*math.Abs(r.A-r.B)
		}
		sort.Slice(offers, func(i, j int) bool {
			if offers[i].Quality == offers[j].Quality {
				return offers[i].ID < offers[j].ID
			}
			return offers[i].Quality > offers[j].Quality
		})
		report.Rules[k] = offers
	})
	words := table{}
	for k, rs := range report.Rules {
		report.Inherited += len(old.entries[k])
		report.Offered += len(rs) - len(old.entries[k])
		for j := range retain {
			r := &rs[j]
			r.Retain = true
			birth := r.ID / games
			report.ByBirth[birth]++
			if birth < gen {
				report.Survived++
			} else {
				report.Added++
			}
			for h, v := range r.Coef {
				words[1+(k*11000+r.ID)*fields+h] = quantize(v)
			}
		}
	}
	report.Pruned = report.Inherited - report.Survived
	require(report.Offered == 2000 && report.Survived+report.Added == groups*retain && len(words) == groups*retain*fields)
	dump(dir+"/selection.json.gz", report)
	persist(dir, "teachers", words)
	return report
}

type generationLog struct {
	Gen, Level                         int
	Training, Validation, Diagnostic   []logRow
	Samples                            [games]int
	Checkpoint, Packet                 string
	ByBirth                            [11]int
	Inherited, Pruned, Added, Survived int
}

func (l *league) evolve(d *distiller, gen int, cold bool) {
	dir := folder(gen)
	if cold {
		dir = "lineage/cold"
	}
	must(os.MkdirAll(dir, 0700))
	old := decodeLessons(folder(gen-1), &l.champ.router, -1)
	seed := uint64(500000 + 1000*gen)
	cfg := contender{prior: old}
	if cold {
		cfg.prior = nil
	}
	data := new(bankData)
	out := generationLog{Gen: gen, Level: gen - 1}
	for phase := range 2 {
		for j := range 12 {
			f := fixture{name: "self", seed: seed + uint64(phase*12+j+1), level: gen - 1, student: cfg, self: true, explore: 65}
			if phase == 1 {
				f.explore = 45
				if j >= 4 {
					f.self = false
					f.name = "ladder"
				}
			}
			out.Training = append(out.Training, l.play(f, data))
		}
		nets := new(population)
		pool(games, func(i int) {
			out.Samples[i] = len(data[i])
			require(len(data[i]) > 0)
			nets[i] = fitHead(data[i], uint64(710000+2000*gen+phase*1000+i))
		})
		cfg.nets = nets
		fmt.Println("fit", dir, phase)
	}
	dump(dir+"/heads.json.gz", cfg.nets)
	out.Checkpoint = fileHash(dir + "/heads.json.gz")
	if cold {
		dump(dir+"/summary.json", out)
		return
	}
	var probes [2]examples
	for block := range 2 {
		sampleBank := new(bankData)
		for j := range 3 {
			f := fixture{name: "probe", seed: seed + uint64(101+10*block+j), level: gen - 1, explore: 100}
			out.Validation = append(out.Validation, l.play(f, sampleBank))
		}
		probes[block] = partitionRows(sampleBank, old.router)
	}
	report := d.prune(dir, gen, old, cfg.nets, data, probes[0], probes[1])
	out.Inherited, out.Added, out.Survived, out.Pruned = report.Inherited, report.Added, report.Survived, report.Pruned
	out.ByBirth = report.ByBirth
	out.Packet = fileHash(dir + "/teachers.ftm")
	cfg.prior = decodeLessons(dir, &l.champ.router, gen)
	for j := range 2 {
		for i, name := range []string{"fixed", "ladder"} {
			f := fixture{name: name, seed: seed + 201 + uint64(j), level: i * (gen - 1), student: cfg}
			out.Diagnostic = append(out.Diagnostic, l.play(f, nil))
		}
	}
	dump(dir+"/summary.json", out)
	fmt.Println(dir, "retained", out.Survived, "new", out.Added, "fixed wins", out.Diagnostic[0].Wins+out.Diagnostic[2].Wins, "ladder wins", out.Diagnostic[1].Wins+out.Diagnostic[3].Wins)
}
func evolve(g *gpu, b book) {
	l := newLeague(g, b)
	d := newDistiller(&l.champ.router)
	for i := 1; i <= 10; i++ {
		var prev generationLog
		if _, err := os.Stat(folder(i) + "/summary.json"); err == nil {
			read(folder(i)+"/summary.json", &prev)
			require(prev.Gen == i && prev.Packet == fileHash(folder(i)+"/teachers.ftm") && prev.Checkpoint == fileHash(folder(i)+"/heads.json.gz"))
			continue
		}
		l.evolve(d, i, false)
	}
	l.evolve(d, 10, true)
}
func init() { commands["evolve"] = func() { useGPU(evolve) } }
