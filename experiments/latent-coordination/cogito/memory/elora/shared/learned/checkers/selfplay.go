package main

import (
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"os/exec"
	"sync"
	"time"
)

type gpu struct {
	in   io.WriteCloser
	out  io.Reader
	proc *exec.Cmd
}

func must(e error) {
	if e != nil {
		panic(e)
	}
}
func require(ok bool) {
	if !ok {
		panic("self-play invariant failed")
	}
}
func launch(w weights) *gpu {
	c := exec.Command("./policy")
	c.Stderr = os.Stderr
	writer, e := c.StdinPipe()
	must(e)
	reader, e := c.StdoutPipe()
	must(e)
	must(c.Start())
	must(binary.Write(writer, binary.LittleEndian, w))
	return &gpu{writer, reader, c}
}

type choice struct{ Sampled, Greedy uint32 }
type candidate struct {
	X     input
	Noise float32
}

func (g *gpu) evaluate(mode int, offsets []uint32, rows []candidate) ([]choice, float64) {
	n := len(offsets) - 1
	header := []uint32{uint32(mode), uint32(n)}
	header = append(header, offsets...)
	must(binary.Write(g.in, binary.LittleEndian, header))
	must(binary.Write(g.in, binary.LittleEndian, rows))
	var ms float32
	out := make([]choice, n)
	must(binary.Read(g.out, binary.LittleEndian, &ms))
	must(binary.Read(g.out, binary.LittleEndian, out))
	for i, k := range out {
		require(max(k.Sampled, k.Greedy) < offsets[i+1]-offsets[i])
	}
	return out, float64(ms)
}

type record struct {
	Game    int
	Outcome string
	Moves   []string
}
type match struct {
	record
	p     position
	seen  map[position]int
	quiet int
	rng   *rand.Rand
	legal []move
	rows  []candidate
}

func (a *match) prepare(b book) {
	p := a.p
	ms, ok := b[p]
	if !ok {
		ms = legal(p)
	}
	a.seen[p]++
	switch {
	case len(ms) == 0:
		if p.side == 1 {
			a.Outcome = "second_wins"
		} else {
			a.Outcome = "first_wins"
		}
	case a.seen[p] >= 3:
		a.Outcome = "repetition_stop"
	case a.quiet >= 80:
		a.Outcome = "quiet_stop"
	case len(a.Moves) == limit:
		a.Outcome = "ply_cap"
	default:
		a.legal = ms
		if a.rng != nil {
			a.rows = a.rows[:0]
			for _, m := range ms {
				u := max(1e-12, a.rng.Float64())
				noise := -.1 * math.Log(-math.Log(u))
				a.rows = append(a.rows, candidate{features(m), float32(noise)})
			}
		}
	}
}

// Single characters encode board indices 0..63. A string is one complete turn.
const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

func turn(m move) string {
	var buf [13]byte
	n := max(1, m.jumps) + 1
	for i := range n {
		buf[i] = alphabet[m.path[i]]
	}
	return string(buf[:n])
}
func (a *match) advance(m move) {
	if m.jumps == 0 && a.p.b[m.path[0]] == 2*a.p.side {
		a.quiet++
	} else {
		a.quiet = 0
	}
	a.p = m.next
	a.Moves = append(a.Moves, turn(m))
}

type stats struct {
	Precision                                                                        int
	Games, Plies, Candidates, MultiJumps, Captures, Crowns, Decisive, DistinctTraces int
	Outcome                                                                          map[string]int
	WallMS, KernelMS, PolicyMS                                                       float64
	KernelUS                                                                         []float64
	Active                                                                           []int
	Digest                                                                           string
}
type Agreement struct {
	Positions, NonForced, SampledAgree, GreedyAgree int
	FP32ms, FP16ms                                  float64
}

func simulate(g *gpu, b book, mode int, compare *Agreement) (stats, []record) {
	r := stats{Precision: mode, Games: games, Outcome: make(map[string]int)}
	list := make([]match, games)
	active := make([]int, games)
	for i := range list {
		list[i] = match{record: record{Game: i}, p: start(), seen: map[position]int{}, rng: rand.New(rand.NewPCG(82100, uint64(i)))}
		active[i] = i
	}
	t := time.Now()
	var rows []candidate
	for len(active) > 0 {
		var wg sync.WaitGroup
		var gate chan struct{}
		var ready sync.WaitGroup
		if r.Plies == 0 {
			gate = make(chan struct{})
			ready.Add(games)
		}
		wg.Add(len(active))
		// Each game gets its own private board and random stream. A turn barrier
		// makes every active game share one GPU launch.
		for _, id := range active {
			go func() {
				if gate != nil {
					ready.Done()
					<-gate
				}
				list[id].prepare(b)
				wg.Done()
			}()
		}
		if gate != nil {
			ready.Wait()
			t = time.Now()
			close(gate)
		}
		wg.Wait()
		rows = rows[:0]
		next := active[:0]
		offsets := []uint32{0}
		for _, id := range active {
			a := &list[id]
			if a.Outcome != "" {
				r.Outcome[a.Outcome]++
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
		r.Active = append(r.Active, len(active))
		r.Plies += len(active)
		r.Candidates += len(rows)
		startPolicy := time.Now()
		decisions, ms := g.evaluate(mode, offsets, rows)
		r.PolicyMS += float64(time.Since(startPolicy).Nanoseconds()) / 1e6
		r.KernelMS += ms
		r.KernelUS = append(r.KernelUS, ms*1000)
		if compare != nil {
			require(mode == 32)
			half, halfMS := g.evaluate(16, offsets, rows)
			compare.FP32ms += ms
			compare.FP16ms += halfMS
			for i, k := range decisions {
				compare.Positions++
				if offsets[i+1]-offsets[i] > 1 {
					compare.NonForced++
				}
				if half[i].Sampled == k.Sampled {
					compare.SampledAgree++
				}
				if half[i].Greedy == k.Greedy {
					compare.GreedyAgree++
				}
			}
		}
		for i, id := range active {
			a := &list[id]
			m := a.legal[decisions[i].Sampled]
			r.Captures += m.jumps
			if m.crown {
				r.Crowns++
			}
			if m.jumps > 1 {
				r.MultiJumps++
			}
			a.advance(m)
		}
	}
	r.WallMS = float64(time.Since(t).Nanoseconds()) / 1e6
	r.Decisive = r.Outcome["first_wins"] + r.Outcome["second_wins"]
	out := make([]record, games)
	seen := map[string]bool{}
	for i, a := range list {
		out[i] = a.record
		seq, e := json.Marshal(a.Moves)
		must(e)
		seen[string(seq)] = true
	}
	r.DistinctTraces = len(seen)
	data, e := json.Marshal(out)
	must(e)
	r.Digest = fmt.Sprintf("%x", sha256.Sum256(data))
	return r, out
}

func traceFile(mode int) string { return fmt.Sprintf("games%d.json.gz", mode) }
func save(mode int, results []record) {
	f, e := os.Create(traceFile(mode))
	must(e)
	z := gzip.NewWriter(f)
	must(json.NewEncoder(z).Encode(results))
	must(z.Close())
	must(f.Close())
}
func replay(mode int) []record {
	f, e := os.Open(traceFile(mode))
	must(e)
	defer f.Close()
	z, e := gzip.NewReader(f)
	must(e)
	data, e := io.ReadAll(z)
	must(e)
	must(z.Close())
	var gameset []record
	must(json.Unmarshal(data, &gameset))
	require(len(gameset) == games)
	for i, game := range gameset {
		require(i == game.Game)
		a := match{p: start(), seen: map[position]int{}}
		for _, token := range game.Moves {
			a.prepare(nil)
			require(a.Outcome == "")
			found := false
			for _, m := range a.legal {
				if turn(m) == token {
					a.advance(m)
					found = true
					break
				}
			}
			require(found)
		}
		a.prepare(nil)
		require(a.Outcome == game.Outcome && a.Outcome != "")
	}
	return gameset
}
func main() {
	if len(os.Args) > 1 && os.Args[1] == "verify" {
		for _, mode := range []int{16, 32} {
			records := replay(mode)
			data, e := json.Marshal(records)
			must(e)
			fmt.Printf("FP%d replayed %d games, SHA256 %x\n", mode, len(records), sha256.Sum256(data))
		}
		return
	}
	w, training := fit()
	b := make(book)
	b.add(start(), 4)
	g := launch(w)
	// Warm both kernels before timing.
	for _, mode := range []int{32, 16} {
		g.evaluate(mode, []uint32{0, 1}, []candidate{{}})
	}
	var runs []stats
	digests := map[int]string{}
	for _, mode := range []int{32, 16, 16, 32, 32, 16} {
		r, traces := simulate(g, b, mode, nil)
		if prior, ok := digests[mode]; ok {
			require(prior == r.Digest)
		} else {
			save(mode, traces)
			digests[mode] = r.Digest
		}
		runs = append(runs, r)
		fmt.Fprintf(os.Stderr, "FP%d games=%d turns=%d wins=%d wall=%.3fms CUDA=%.3fms\n", mode, r.Games, r.Plies, r.Decisive, r.WallMS, r.KernelMS)
	}
	var paired Agreement
	pairedRun, _ := simulate(g, b, 32, &paired)
	require(pairedRun.Digest == digests[32])
	must(g.in.Close())
	must(g.proc.Wait())
	a, c := replay(16), replay(32)
	sameGame, sameOutcome := 0, 0
	for i := range a {
		if a[i].Outcome == c[i].Outcome {
			sameOutcome++
		}
		x, _ := json.Marshal(a[i])
		y, _ := json.Marshal(c[i])
		if string(x) == string(y) {
			sameGame++
		}
	}
	must(json.NewEncoder(os.Stdout).Encode(map[string]any{
		"training": training, "runs": runs, "same_position": paired, "same_trajectory": sameGame, "same_outcome": sameOutcome,
		"replayed": len(a) + len(c), "max_plies": limit, "book_positions": len(b),
	}))
}
