//go:build ignore

package main

import (
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"sort"
)

var thresholds = []float64{-.8, -.44, -.25, -.125, -.06, -.025, -.005, 0, .005, .025, .06, .125, .25, .44, .8}

type rule struct {
	Path    []int
	Change  bool
	Count   [2]int
	Reward  [2]float64
	Support int
	Margin  float64
	Keep    bool
}

func testTerm(t int, x *vector) bool {
	i := abs(t) - 1
	return (x[i/len(thresholds)] <= thresholds[i%len(thresholds)]) == (t > 0)
}
func matches(r rule, x *vector) bool {
	for _, t := range r.Path {
		if !testTerm(t, x) {
			return false
		}
	}
	return true
}

type labelRow struct {
	index  int
	margin float64
}
type sums struct {
	n    int
	w, y float64
}

func (s *sums) add(d labelRow) {
	s.n++
	s.w += math.Abs(d.margin)
	s.y += d.margin
}
func (s sums) quality() float64 { return s.y * s.y / (s.w + 1e-9) }
func distill(n *head, data []sample) []rule {
	rows := make([]labelRow, len(data))
	for i := range data {
		rows[i] = labelRow{i, n.predict(&data[i].X)}
	}
	var build func([]labelRow, []int)
	var leaves []rule
	build = func(rows []labelRow, path []int) {
		var all sums
		for _, r := range rows {
			all.add(r)
		}
		best, gain := 0, 1e-6
		if len(path) < 5 && len(rows) >= 256 {
			for j := range width {
				bins := [16]sums{}
				for _, r := range rows {
					idx := sort.SearchFloat64s(thresholds, data[r.index].X[j])
					bins[idx].add(r)
				}
				var l sums
				for k := range thresholds {
					v := bins[k]
					l.n += v.n
					l.w += v.w
					l.y += v.y
					b := sums{all.n - l.n, all.w - l.w, all.y - l.y}
					if l.n < 128 || b.n < 128 {
						continue
					}
					g := l.quality() + b.quality() - all.quality()
					if g > gain {
						best = j*len(thresholds) + k + 1
						gain = g
					}
				}
			}
		}
		if best == 0 {
			leaves = append(leaves, rule{Path: append([]int{}, path...), Change: all.y > 0, Support: all.n, Margin: all.y / float64(all.n)})
			return
		}
		var l, r []labelRow
		for _, d := range rows {
			if testTerm(best, &data[d.index].X) {
				l = append(l, d)
			} else {
				r = append(r, d)
			}
		}
		build(l, append(path, best))
		build(r, append(path, -best))
	}
	build(rows, nil)
	return leaves
}

// One bounded, typed predicate path per FARI observation. No board IDs.
func encode(id int, path []int) int {
	require(len(path) <= 5)
	key := (8 + id) << 50
	for i, t := range path {
		require(t != 0 && abs(t) <= width*len(thresholds))
		q := abs(t)
		if t < 0 {
			q += 512
		}
		key |= q << (10 * i)
	}
	return key
}
func decode(id, key int, value uint64) rule {
	require(key>>50 == 8+id && (value == 1 || value == 2))
	out := rule{Change: value == 2}
	for i := range 5 {
		q := key >> (10 * i) & 1023
		if q == 0 {
			break
		}
		if q > 512 {
			q = 512 - q
		}
		out.Path = append(out.Path, q)
	}
	require(encode(id, out.Path) == key)
	return out
}
func publishLesson(name string, id int, rules []rule, data []sample) {
	for i := range data {
		d := &data[i]
		j := 0
		value := -d.Target
		if d.Took {
			j = 1
			value = d.Target
		}
		found := 0
		for k := range rules {
			r := &rules[k]
			if matches(*r, &d.X) {
				r.Count[j]++
				r.Reward[j] += value
				found++
			}
		}
		require(found == 1)
	}
	pack := map[int]uint64{}
	for i := range rules {
		r := &rules[i]
		if min(r.Count[0], r.Count[1]) < 40 {
			continue
		}
		diff := r.Reward[1]/float64(r.Count[1]) - r.Reward[0]/float64(r.Count[0])
		if (diff > 0) != r.Change || math.Abs(diff) < .01 {
			continue
		}
		r.Keep = true
		v := uint64(1)
		if r.Change {
			v = 2
		}
		pack[encode(id, r.Path)] = v
	}
	dump(name+"/validation.json", rules)
	require(len(pack) > 1)
	persist(name, "lesson", pack)
	fmt.Println(name, "rules", len(pack), "of", len(rules), fileHash(name+"/lesson.ftm"))
}
func receive(name string, id int, shuffle bool) []rule {
	rows := reopen(name, "lesson")
	require(len(rows) <= 32 && len(rows) > 0)
	var keys []int
	for k := range rows {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	var out []rule
	for _, k := range keys {
		out = append(out, decode(id, k, rows[k]))
	}
	if shuffle {
		rng := rand.New(rand.NewPCG(84194, uint64(id)))
		rng.Shuffle(len(out), func(i, j int) { out[i].Change, out[j].Change = out[j].Change, out[i].Change })
	}
	return out
}
func evaluate(g *gpu, b book, cmd string) {
	must(os.Mkdir("results", 0700))
	old := bank{Live: reopen("reference", "active")}
	if cmd == "reproduce" {
		run(g, b, old, "local", 150001, nil, nil)
		return
	}
	var nets [2]*head
	var messages, sham [2][]rule
	sealed := map[string]string{}
	for i, dir := range []string{"A", "B"} {
		for _, file := range []string{dir + "/refine.json", dir + "/lesson.ftm"} {
			sealed[file] = fileHash(file)
		}
		nets[i] = new(head)
		read(dir+"/refine.json", nets[i])
		messages[i] = receive(dir, i, false)
		sham[i] = receive(dir, i, true)
	}
	dump("results/inputs.json", sealed)
	arms := []string{"prior", "A", "B", "A_taught", "B_taught", "A_sham", "B_sham", "both"}
	var logs []logRow
	start, n, step := 240001, 10, 3
	if cmd == "confirm" {
		arms = []string{"prior", "A_taught", "B_taught"}
		start, n, step = 250001, 50, 1
	}
	for t := range n {
		seed := uint64(start + t)
		for j := range arms {
			arm := arms[(step*t+j)%len(arms)]
			if arm == "prior" {
				r := run(g, b, old, "local", seed, nil, nil)
				must(os.Rename(fmt.Sprintf("results/%d-local.json.gz", seed), fmt.Sprintf("results/%d-prior.json.gz", seed)))
				logs = append(logs, logRow{Arm: arm, Seed: seed, Plies: r.Plies, Eligible: r.Eligible, Switch: r.Switch, Wins: r.Wins, Losses: r.Losses, Stops: r.Stops, MS: r.MS})
				continue
			}
			s := settings{arm: arm, stage: "eval", seed: seed}
			if arm == "both" {
				s.nets = nets
			} else {
				if arm[0] == 'B' {
					s.focus = 1
				}
				s.nets[s.focus] = nets[s.focus]
				switch arm[1:] {
				case "_taught":
					s.rules = messages[1-s.focus]
				case "_sham":
					s.rules = sham[1-s.focus]
				case "":
				default:
					panic(arm)
				}
			}
			r := batch(g, b, s, nil)
			logs = append(logs, r)
			fmt.Println(seed, arm, r.Wins, r.Accept, r.MS)
		}
	}
	for file, h := range sealed {
		require(fileHash(file) == h)
	}
	for i, dir := range []string{"A", "B"} {
		var n head
		read(dir+"/refine.json", &n)
		require(n == *nets[i])
	}
	dump("results/batches.json", logs)
}
