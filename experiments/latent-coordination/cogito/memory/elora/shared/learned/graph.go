//go:build ignore

// Build the named Go files from the FARI wire module. All keys are synthetic.
package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"github.com/WillBeebe/fari/wire/timeline"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	agents  = 100
	roots   = 128
	readers = 1000
	events  = 547
	base    = 100000
	size    = 800000
	room    = 910001
	rounds  = 100
)

type M = map[string]any
type Edge [2]uint32
type Path [3]uint32
type Table [size]uint32
type Revision struct {
	number  int
	windows [10]*timeline.Window
	state   *Table
}
type Reader struct {
	local [10]timeline.Window
	owner *Revision
}

func check(ok bool) {
	if !ok {
		panic("invariant failed")
	}
}
func must(err error) {
	if err != nil {
		panic(err)
	}
}
func ns(t time.Time) int64 { return time.Since(t).Nanoseconds() }
func root(a, j int) uint32 { return uint32((a%8+1)*100000 + (a/8)*5000 + j) }
func valid(k uint32) bool  { return base <= k && k < base+size }
func (table *Table) walk(k uint32) (p Path) {
	for i := range p {
		if !valid(k) {
			break
		}
		k = table[k-base]
		p[i] = k
	}
	return
}
func terminal(p Path) uint32 {
	for _, v := range p {
		if v >= room {
			return v
		}
	}
	return 0
}
func (r *Reader) walk(rev *Revision, k uint32) (p Path) {
	if r.owner != rev {
		r.owner = rev
		for i, w := range rev.windows {
			if w != nil {
				r.local[i] = *w
			}
		}
	}
	for i := range p {
		if !valid(k) {
			break
		}
		var next uint32
		for j := (rev.number - 1) / 10; j >= 0; j-- {
			v, ok, err := r.local[j].Latest(uint64(k))
			must(err)
			if ok {
				check(v.Observation == uint64(k))
				next = uint32(v.Decision)
				break
			}
		}
		p[i] = next
		k = next
	}
	return
}

func parallel(n int, fn func(int)) int64 {
	var ready, done sync.WaitGroup
	ready.Add(n)
	done.Add(n)
	start := make(chan struct{})
	for i := range n {
		go func() { defer done.Done(); ready.Done(); <-start; fn(i) }()
	}
	ready.Wait()
	t := time.Now()
	close(start)
	done.Wait()
	return ns(t)
}

func fillerIDs() []uint32 {
	var reserved [size]bool
	for a := range agents {
		reserved[190000+a-base] = true
		for j := range roots {
			for h := range 3 {
				reserved[root(a, j)+uint32(h)*1000-base] = true
			}
		}
	}
	reserved[199999-base] = true
	// A permutation spreads the first writes across the whole ID space.
	out := make([]uint32, 0, size)
	for i := range size {
		k := (i*723473 + 727) % size
		if !reserved[k] {
			out = append(out, uint32(k+base))
		}
	}
	return out
}

// Each chain joins up to three agents. Terminals are updated by a peer.
// Every thirteenth update retracts the terminal. A later update restores it.
func feed(t, a int, ids []uint32, choice uint32) []Edge {
	b := make([]Edge, 0, events)
	b = append(b, Edge{199999, room + uint32((t+a)%7)})
	if t == 0 {
		b = append(b, Edge{190000 + uint32(a), choice})
	}
	for h := range 3 {
		owner := (a + agents - h) % agents
		for j := range roots {
			hops := 1 + j%3
			if j == 0 {
				if h == 0 && t == 0 {
					b = append(b, Edge{root(owner, j), uint32(190000 + owner)})
				}
				continue
			}
			if h >= hops {
				continue
			}
			src := root(owner, j) + uint32(h)*1000
			if h+1 < hops {
				if t == 0 {
					b = append(b, Edge{src, src + 1000})
				}
				continue
			}
			if t != 0 && (j*17+owner*3+t)%19 != 0 {
				continue
			}
			dst := room + uint32((j*31+t+owner)%7)
			if t != 0 && (j+t+owner)%13 == 0 {
				dst = 0
			}
			b = append(b, Edge{src, dst})
		}
	}
	// The first 54,700 slots also have dedicated edges. Offset each block
	// by its own size so all filler keys get multiple revisions.
	first := (t*agents + a) * events
	for len(b) < events {
		i := first + len(b)
		k := ids[i%len(ids)]
		dst := room + uint32((i*23+t+a)%7)
		if i%41 == 0 {
			dst = 0
		}
		b = append(b, Edge{k, dst})
	}
	check(len(b) == events)
	return b
}

func segment(dir string, idx int) timeline.Store {
	return timeline.Store{Dir: dir, Seat: fmt.Sprintf("history-%02d", idx)}
}
func appendRound(dir string, old *Revision, b []Edge) (*Revision, M) {
	t := time.Now()
	idx := old.number / 10
	var prev timeline.Head
	if w := old.windows[idx]; w != nil {
		prev = w.Head
	}
	list := make([]timeline.Event, len(b))
	for i, e := range b {
		list[i] = timeline.Event{Time: uint64(old.number*agents*events + i + 1), Observation: uint64(e[0]), Decision: uint64(e[1]), Confidence: 1}
	}
	store := segment(dir, idx)
	h, err := store.AppendIndexedV1(prev.Digest, list, 32)
	must(err)
	w, err := store.Window(timeline.MaxIndexRows)
	must(err)
	check(w.Head == h && h.Events <= timeline.MaxIndexRows)
	start := time.Now()
	cur := &Revision{number: old.number + 1, windows: old.windows, state: new(Table)}
	cur.windows[idx] = w
	*cur.state = *old.state
	for _, e := range b {
		cur.state[e[0]-base] = e[1]
	}
	project := ns(start)
	return cur, M{"head": h, "segment": idx, "project_ns": project, "commit_ns": ns(t)}
}

type Mixed struct{ Old, New, Changed, Crossed, Bad int }

func publish(dir string, old *Revision, b []Edge) (*Revision, M) {
	if old.number == 0 {
		return appendRound(dir, old, b)
	}
	// Include paths changing in this round, unaffected roots and contended writes.
	keys := make([]uint32, 0, readers)
	for _, e := range b {
		s := e[0]
		if s == 199999 {
			keys = append(keys, s)
			continue
		}
		if s%100000 < 65000 && s%5000 < 3000 && s%1000 < roots {
			k := s - s%5000 + s%1000
			if old.state.walk(k) != (Path{}) {
				keys = append(keys, k)
			}
		}
	}
	for len(keys) < readers {
		n := len(keys)
		keys = append(keys, root(n%agents, n/agents))
	}
	var head atomic.Pointer[Revision]
	head.Store(old)
	var started sync.WaitGroup
	started.Add(readers)
	ch := make(chan M, 1)
	go func() { started.Wait(); next, metrics := appendRound(dir, old, b); head.Store(next); ch <- metrics }()
	checks := make([]Mixed, readers)
	elapsed := parallel(readers, func(i int) {
		var s Mixed
		var reader Reader
		// Sample FARI directly, pinning one complete revision even for long chains.
		for j := 0; s.New < 3; j++ {
			k := keys[(i+j*331)%len(keys)]
			v := head.Load()
			p := reader.walk(v, k)
			if head.Load() != v {
				s.Crossed++
			}
			if p != v.state.walk(k) {
				s.Bad++
			}
			if v == old {
				s.Old++
				check(s.New == 0)
			} else {
				s.New++
				if p != old.state.walk(k) {
					s.Changed++
				}
			}
			if j == 0 {
				started.Done()
			}
			if j%4 == 3 {
				time.Sleep(150 * time.Microsecond)
			}
		}
		checks[i] = s
	})
	result := <-ch
	var all Mixed
	for _, s := range checks {
		check(s.Old > 0 && s.New == 3 && s.Bad == 0)
		all.Old += s.Old
		all.New += s.New
		all.Changed += s.Changed
		all.Crossed += s.Crossed
		all.Bad += s.Bad
	}
	result["mixed"] = all
	result["elapsed_ns"] = elapsed
	return head.Load(), result
}

func audit(rev *Revision) M {
	t := time.Now()
	digest := sha256.New()
	must(binary.Write(digest, binary.LittleEndian, rev.state[:]))
	var count int
	for _, v := range rev.state {
		if v != 0 {
			count++
		}
	}
	// Every key including deleted and untouched sources, from the actual timeline.
	elapsed := parallel(readers, func(i int) {
		var reader Reader
		for j := i; j < size; j += readers {
			k := uint32(j + base)
			check(reader.walk(rev, k) == rev.state.walk(k))
		}
	})
	return M{"sha256": fmt.Sprintf("%x", digest.Sum(nil)), "live": count, "ns": ns(t), "read_ns": elapsed, "checked": size}
}

func reopen(dir string, n int) *Revision {
	rev := &Revision{number: n, state: new(Table)}
	var seq uint64
	for idx := 0; idx <= (n-1)/10; idx++ {
		s := segment(dir, idx)
		w, err := s.Window(timeline.MaxIndexRows)
		must(err)
		rev.windows[idx] = w
		copy := *w
		rows, err := copy.Recent(int(w.Head.Events))
		must(err)
		for _, e := range rows {
			seq++
			check(e.Time == seq)
			rev.state[e.Observation-base] = uint32(e.Decision)
		}
	}
	check(int(seq) == n*agents*events)
	return rev
}

func readFile(path string, out any) {
	f, err := os.Open(path)
	must(err)
	defer f.Close()
	must(binary.Read(f, binary.LittleEndian, out))
	var tmp [1]byte
	n, err := f.Read(tmp[:])
	check(n == 0 && err == io.EOF)
}
func save(file string, data any) {
	blob, err := json.Marshal(data)
	must(err)
	must(os.WriteFile(file+".tmp", blob, 0600))
	must(os.Rename(file+".tmp", file))
}
func age(r *Revision) M {
	var out []M
	for _, direct := range []bool{false, true} {
		// The first vertices of three-link chains were created only in round 0.
		const total = 100000
		samples := make([]int64, total)
		wall := parallel(readers, func(i int) {
			var reader Reader
			for j := i; j < total; j += readers {
				a := (j + 17*(j/readers)) % 100
				target := root(a, 2+3*((j*7+j/readers)%42))
				t := time.Now()
				var p Path
				if direct {
					p = r.state.walk(target)
				} else {
					p = reader.walk(r, target)
				}
				samples[j] = ns(t)
				check(p == r.state.walk(target))
			}
		})
		slices.Sort(samples)
		out = append(out, M{"direct": direct, "count": total, "wall_ns": wall, "p50": samples[49999], "p95": samples[94999], "p99": samples[98999]})
	}
	return M{"round": r.number, "results": out}
}
func resolve(rev *Revision, file string) M {
	var pairs [readers]Edge
	readFile(file, &pairs)
	results := make([]Path, readers)
	elapsed := parallel(readers, func(i int) {
		var reader Reader
		results[i] = reader.walk(rev, pairs[i][1])
	})
	correct, exact, missing := 0, 0, 0
	for i, p := range results {
		target, got := pairs[i][0], pairs[i][1]
		check(rev.state.walk(got) == p)
		truth := terminal(rev.state.walk(target))
		if truth == 0 {
			missing++
		}
		if terminal(p) == truth {
			correct++
		}
		if got == target {
			exact++
		}
	}
	return M{"correct": correct, "selected": exact, "unknown": missing, "paths": results, "burst_ns": elapsed}
}
func generate(dir string, n int) {
	must(os.Mkdir(dir, 0700))
	var choices [agents]uint32
	readFile("choices.bin", &choices)
	ids := fillerIDs()
	f, err := os.OpenFile(filepath.Join(dir, "feed.bin"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	must(err)
	digest := sha256.New()
	start := time.Now()
	writer := io.MultiWriter(f, digest)
	rev := &Revision{state: new(Table)}
	var rows []M
	var costs []M
	for t := range n {
		var groups [agents][]Edge
		ingest := parallel(agents, func(a int) { groups[a] = feed(t, a, ids, choices[a]) })
		batch := make([]Edge, 0, events*agents)
		for i := range agents {
			batch = append(batch, groups[(i+t)%agents]...)
		}
		must(binary.Write(writer, binary.LittleEndian, batch))
		var report M
		rev, report = publish(dir, rev, batch)
		report["ingest_ns"] = ingest
		rows = append(rows, report)
		if t == 0 || t == 9 || t == n-1 {
			costs = append(costs, age(rev))
		}
		if (t+1)%10 == 0 || t == 0 {
			fmt.Println("round", t+1, "seconds", time.Since(start).Seconds())
		}
	}
	must(f.Close())
	check(n > 0)
	out := M{"history": rows, "age": costs, "feed_sha256": fmt.Sprintf("%x", digest.Sum(nil)), "cores": runtime.GOMAXPROCS(0), "go": runtime.Version(), "generation_ns": ns(start)}
	out["audit"] = audit(rev)
	out["queries"] = resolve(rev, "queries.bin")
	save(filepath.Join(dir, "graph.json"), out)
}
func graphMain() {
	check(len(os.Args) >= 3)
	mode, dir := os.Args[1], os.Args[2]
	switch mode {
	case "generate":
		generate(dir, rounds)
	case "small":
		generate(dir, 2)
	case "verify", "verify-small":
		n := rounds
		if mode == "verify-small" {
			n = 2
		}
		t := time.Now()
		r := reopen(dir, n)
		out := M{"open_ns": ns(t)}
		out["audit"] = audit(r)
		out["queries"] = resolve(r, "queries.bin")
		save(filepath.Join(dir, "restart.json"), out)
	case "resolve":
		r := reopen(dir, rounds)
		save(os.Args[4], resolve(r, os.Args[3]))
	default:
		panic("unknown mode")
	}
}
