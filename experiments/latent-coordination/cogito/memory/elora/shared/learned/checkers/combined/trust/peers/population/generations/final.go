//go:build ignore

package main

import (
	"fmt"
	"math/rand/v2"
	"os"
	"time"
)

const packs = 6

// Advance six matched 1,000-game batches with a single GPU call per ply.
// Preserve the original lane, seed, player, random stream and color per match.
func (l *league) packed(f fixture) []logRow {
	var metrics [packs]logRow
	list := make([]individual, games*packs)
	active := make([]int, len(list))
	var configs [packs]fixture
	for i := range packs {
		configs[i] = f
		configs[i].seed += uint64(i)
		metrics[i] = logRow{Arm: f.name, Seed: configs[i].seed}
	}
	for i := range list {
		id := i % games
		list[i].match = match{record: record{Game: id}, p: start(), seen: map[position]int{}, rng: rand.New(rand.NewPCG(configs[i/games].seed, uint64(id)))}
		active[i] = i
	}
	var rows []candidate
	equal := widePolicy(contender{}, 3)
	t := time.Now()
	for ply := 0; len(active) > 0; ply++ {
		pool(len(active), func(i int) { list[active[i]].prepare(l.book) })
		next := active[:0]
		rows = rows[:0]
		offsets := []uint32{0}
		for _, slot := range active {
			a := &list[slot]
			if a.Outcome != "" {
				continue
			}
			next = append(next, slot)
			rows = append(rows, a.rows...)
			offsets = append(offsets, uint32(len(rows)))
		}
		active = next
		if len(active) == 0 {
			break
		}
		ch, _ := l.gpu.evaluate(16, offsets, rows)
		pool(len(active), func(i int) {
			slot := active[i]
			a := &list[slot]
			id := slot % games
			cfg := &configs[slot/games]
			sampled := int(ch[i].Sampled)
			var index int
			if cfg.level == 10 && a.p.side != 1-2*int8(id%2) {
				index = equal.extra(a, id, ply, sampled, cfg.seed)
			} else {
				index = l.choose(a, id, ply, sampled, cfg)
			}
			if index != sampled {
				a.switched++
			}
			a.advance(a.legal[index])
		})
	}
	elapsed := ms(t) / packs
	for q := range packs {
		r := &metrics[q]
		r.MS = elapsed
		traces := make([]record, games)
		for id := range games {
			a := &list[q*games+id]
			r.Eligible += a.eligible
			r.Hits += a.hits
			r.Accept += a.changed
			r.Switch += a.switched
			r.Plies += len(a.Moves)
			switch a.Outcome {
			case "first_wins", "second_wins":
				if (a.Outcome == "first_wins") == (id%2 == 0) {
					r.Wins++
				} else {
					r.Losses++
				}
			case "repetition_stop", "quiet_stop", "ply_cap":
				r.Stops++
			default:
				panic(a.Outcome)
			}
			traces[id] = a.record
		}
		dump(fmt.Sprintf("%s/results/%d-%s.json.gz", f.dir, r.Seed, r.Arm), traces)
	}
	return metrics[:]
}

type testPanel struct {
	dir      string
	start    uint64
	level    int
	expanded bool
}

var panels = []testPanel{
	{"fixed", 640001, 0, false}, {"champion", 650001, 9, false},
	{"wide_fixed", 640001, 0, true}, {"wide_champion", 650001, 9, true},
	{"equal", 660001, 10, true},
}

func (l *league) stage(before bool) {
	for _, panel := range panels {
		dir := "tests/" + panel.dir
		must(os.MkdirAll(dir+"/results", 0700))
		var arms []string
		policies := map[string]contender{}
		file := dir + "/early.json"
		if before {
			arms = []string{"g1", "previous"}
			policies["g1"] = l.entrant(1)
			if panel.expanded {
				arms[1] = "search"
				policies["search"] = contender{}
			} else {
				policies["previous"] = contender{nets: l.original, prior: decodeLessons("lessons", &l.champ.router, 0)}
			}
		} else {
			arms = []string{"g10", "alone"}
			last := l.entrant(10)
			policies["g10"] = last
			policies["alone"] = contender{nets: last.nets}
			if !panel.expanded {
				arms = append(arms, "cold")
				cold := new(population)
				unpack("lineage/cold/heads.json.gz", cold)
				policies["cold"] = contender{nets: cold}
			}
		}
		if panel.expanded {
			for key, c := range policies {
				policies[key] = widePolicy(c, 3)
			}
		}
		var all []logRow
		if !before {
			read(file, &all)
			file = dir + "/results/batches.json"
		}
		for i := range 2 {
			for j := range arms {
				tag := arms[(i+j)%len(arms)]
				f := fixture{name: tag, seed: panel.start + uint64(i*packs), level: panel.level, student: policies[tag], dir: dir}
				batch := l.packed(f)
				wins := 0
				for _, r := range batch {
					wins += r.Wins
				}
				fmt.Println(dir, tag, f.seed, wins, batch[0].MS)
				all = append(all, batch...)
			}
		}
		dump(file, all)
	}
}
func init() {
	commands["early"] = func() {
		useGPU(func(g *gpu, b book) {
			l := newLeague(g, b)
			must(os.MkdirAll("parity/results", 0700))
			l.packed(fixture{name: "level9", dir: "parity", seed: 610001, calibrate: true, level: 9})
			for q := range packs {
				path := fmt.Sprintf("/results/%d-level9.json.gz", 610001+q)
				require(fileHash("parity"+path) == fileHash("calibration"+path))
			}
			fmt.Println("6,000 games reproduced")
			l.stage(true)
		})
	}
	commands["late"] = func() { useGPU(func(g *gpu, b book) { newLeague(g, b).stage(false) }) }
}
