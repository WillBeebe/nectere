//go:build ignore

package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"runtime"
	"time"
	"unsafe"
)

// The existing private CUDA process reads packed little-endian arrays. Avoid
// traversing millions of float fields through reflection on the host.
func propose(g *gpu, offsets []uint32, rows []candidate) []choice {
	n := len(offsets) - 1
	require(runtime.GOARCH == "amd64" && unsafe.Sizeof(candidate{}) == 52 && unsafe.Sizeof(choice{}) == 8 && n > 0 && n <= 6000 && len(rows) > 0)
	header := append([]uint32{16, uint32(n)}, offsets...)
	must(binary.Write(g.in, binary.LittleEndian, header))
	bytes := unsafe.Slice((*byte)(unsafe.Pointer(&rows[0])), len(rows)*52)
	written, e := g.in.Write(bytes)
	must(e)
	require(written == len(bytes))
	var ms [4]byte
	_, e = io.ReadFull(g.out, ms[:])
	must(e)
	choices := make([]choice, n)
	_, e = io.ReadFull(g.out, unsafe.Slice((*byte)(unsafe.Pointer(&choices[0])), n*8))
	must(e)
	for j, c := range choices {
		require(max(c.Greedy, c.Sampled) < offsets[j+1]-offsets[j])
	}
	return choices
}
func chunks(n int, run func(int)) {
	workers := min(n, runtime.GOMAXPROCS(0)*2)
	pool(workers, func(w int) {
		for i := w; i < n; i += workers {
			run(i)
		}
	})
}

type outcomeSet struct {
	Visits [games]uint32
	Row    logRow
	Wins   [games]bool
}

func (l *league) playSeries(fixtures []fixture, data *bankData) []outcomeSet {
	require(len(fixtures) >= 1 && len(fixtures) <= 6)
	list := make([]individual, len(fixtures)*games)
	active := make([]int, len(list))
	for i := range list {
		id := i % games
		a := &list[i]
		a.match = match{record: record{Game: id, Moves: make([]string, 0, 160)}, p: start(), seen: make(map[position]int, 140), rng: rand.New(rand.NewPCG(fixtures[i/games].seed, uint64(id)))}
		if data != nil {
			a.history = make([]float64, 0, 160)
			a.learn = make([]experience, 0, 26)
		}
		active[i] = i
	}
	var rows []candidate
	t := time.Now()
	for ply := 0; len(active) > 0; ply++ {
		chunks(len(active), func(i int) { list[active[i]].prepare(l.book) })
		next := active[:0]
		rows = rows[:0]
		offs := make([]uint32, 1, len(active)+1)
		for _, slot := range active {
			a := &list[slot]
			if a.Outcome != "" {
				continue
			}
			next = append(next, slot)
			rows = append(rows, a.rows...)
			offs = append(offs, uint32(len(rows)))
		}
		active = next
		if len(active) == 0 {
			break
		}
		picks := propose(l.gpu, offs, rows)
		chunks(len(active), func(i int) {
			slot := active[i]
			a := &list[slot]
			pick := int(picks[i].Sampled)
			j := l.choose(a, slot%games, ply, pick, &fixtures[slot/games])
			if pick != j {
				a.switched++
			}
			a.advance(a.legal[j])
		})
	}
	elapsed := ms(t) / float64(len(fixtures))
	out := make([]outcomeSet, len(fixtures))
	for q, f := range fixtures {
		r := logRow{Arm: f.name, Seed: f.seed, MS: elapsed}
		var traces []record
		for id := range games {
			a := &list[q*games+id]
			out[q].Visits[id] = uint32(a.peer)
			r.Plies += len(a.Moves)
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
			} else if (score > 0) == (firstSeat(&f, id) == 0) {
				r.Wins++
				out[q].Wins[id] = true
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
				data[id] = append(data[id], e.sample)
				r.Samples++
			}
		}
		if f.dir != "" {
			dump(fmt.Sprintf("%s/results/%d-%s.json.gz", f.dir, f.seed, f.name), traces)
		}
		out[q].Row = r
	}
	return out
}
func parity(g *gpu, b book) {
	l := newLeague(g, b)
	must(os.MkdirAll("parity/results", 0700))
	var batch []fixture
	for j := range 6 {
		batch = append(batch, fixture{name: "level9", dir: "parity", level: 9, seed: uint64(610001 + j), calibrate: true})
	}
	for _, s := range l.playSeries(batch, nil) {
		name := fmt.Sprintf("/results/%d-level9.json.gz", s.Row.Seed)
		require(fileHash("parity"+name) == fileHash("../calibration"+name))
	}
	fmt.Println("6000 champion traces matched")
}
func init() { commands["parity"] = func() { useGPU(parity) } }
