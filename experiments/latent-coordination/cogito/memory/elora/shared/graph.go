//go:build ignore

// Build this named file in the sibling FARI wire module. One sequencer,
// immutable published FARI frames, and one private page cache per reader.
package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/fari/wire/timeline"
)

type Edge [2]uint64
type Path [3]uint64
type Probe struct {
	ID            uint64
	Group         string
	Before, After Path
}
type Request struct {
	Op                     string
	Bundles                [][]Edge
	Probes                 []Probe
	Readers, Count         int
	IDs                    []uint64
	Shortcut, Memo, Direct bool
	Dir                    string
}
type Map = map[string]any

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func check(b bool) {
	if !b {
		panic("benchmark invariant failed")
	}
}
func since(t time.Time) int64 { return time.Since(t).Nanoseconds() }

type View = timeline.Window

// The optional direct projection is a dense table, valid only for this
// experiment's five-digit key space. Each version is immutable after publish.
type Revision struct {
	*View
	links Directory
}

func (r *Revision) walk(id uint64) (p Path) {
	for i := range p {
		if id < 10000 || id >= 90000 {
			break
		}
		id = uint64(r.links[id-10000])
		p[i] = id
	}
	return
}

type Graph struct {
	store timeline.Store
	head  atomic.Pointer[Revision]
}

func open(s timeline.Store) *View {
	v, err := s.Window(timeline.MaxIndexRows)
	must(err)
	check(v.Head.Events <= timeline.MaxIndexRows)
	return v
}
func (g *Graph) commit(bundles [][]Edge) Map {
	start := time.Now()
	base := g.head.Load()
	prev := base.Head
	check(len(bundles) == 10)
	events := make([]timeline.Event, 0, 63100)
	for _, edges := range bundles {
		check(len(edges) > 0)
		for _, e := range edges {
			check(e[0] >= 10000 && e[0] < 90000 && (e[1] == 0 || (e[1] >= 10000 && e[1] < 90000) || (e[1] >= 91001 && e[1] <= 91007)))
			events = append(events, timeline.Event{Time: prev.Last + uint64(len(events)) + 1, Observation: e[0], Decision: e[1], Confidence: 1})
		}
	}
	check(len(events) <= timeline.MaxBlockV1 && int(prev.Events)+len(events) <= timeline.MaxIndexRows)
	h, err := g.store.AppendIndexedV1(prev.Digest, events, 32)
	must(err)
	written := since(start)
	next := open(g.store)
	check(next.Head == h)
	copyStart := time.Now()
	rev := &Revision{View: next, links: base.links}
	for _, e := range events {
		rev.links[e.Observation-10000] = uint32(e.Decision)
	}
	cost := since(copyStart)
	g.head.Store(rev)
	return Map{"project_ns": cost, "append_ns": written, "publish_ns": since(start), "head": h, "previous": prev.Digest}
}

// Read up to three links. A zero or absent edge ends the path.
func follow(w *View, id uint64) (p Path) {
	for i := range p {
		if id < 10000 || id >= 90000 {
			break
		}
		v, ok, err := w.Latest(id)
		must(err)
		if !ok {
			break
		}
		check(v.Observation == id)
		p[i] = v.Decision
		id = v.Decision
	}
	return
}

func burst(n int, fn func(int)) int64 {
	check(n >= 1 && n <= 100)
	var ready, done sync.WaitGroup
	ready.Add(n)
	done.Add(n)
	gate := make(chan struct{})
	for i := range n {
		go func() {
			defer done.Done()
			ready.Done()
			<-gate
			fn(i)
		}()
	}
	ready.Wait()
	t := time.Now()
	close(gate)
	done.Wait()
	return since(t)
}

func (g *Graph) fetch(ids []uint64) Map {
	paths := make([]Path, len(ids))
	ns := burst(len(ids), func(i int) {
		v := *g.head.Load().View
		paths[i] = follow(&v, ids[i])
	})
	return Map{"paths": paths, "burst_ns": ns}
}

// A memo belongs to one immutable snapshot. The first traversal fills
// one entry. Updates always use a fresh memo, even for unchanged roots.
type Memo [80000]atomic.Pointer[Path]

func (m *Memo) lookup(v *View, id uint64, d *Directory, hits *int) Path {
	if m == nil {
		return indexed(v, id, d)
	}
	slot := &m[id-10000]
	if result := slot.Load(); result != nil {
		*hits++
		return *result
	}
	value := indexed(v, id, d)
	slot.Store(&value)
	return value
}

type Mixed struct{ Hits, ChangedNew, Old, New, Crossed, BadOld, BadNew, Regressed int }

func (g *Graph) mixed(r Request) Map {
	// Every reader has completed at least one old request when the writer
	// starts. Readers continue until each has made 128 post-publication calls.
	n := r.Readers
	check(n == 100 && len(r.Probes) > 0)
	old := g.head.Load()
	var pre, post *Memo
	if r.Memo {
		pre = new(Memo)
		post = new(Memo)
	}
	results := make([]Mixed, n)
	var started sync.WaitGroup
	started.Add(n)
	published := make(chan Map, 1)
	go func() { started.Wait(); published <- g.commit(r.Bundles) }()
	elapsed := burst(n, func(i int) {
		var s Mixed
		seen := old
		view := *old.View
		for j := 0; s.New < 128; j++ {
			q := r.Probes[(i+j*n)%len(r.Probes)]
			pin := g.head.Load()
			if seen != pin {
				view = *pin.View
				seen = pin
			}
			memo := pre
			if pin != old {
				memo = post
			}
			var p Path
			if r.Direct {
				p = pin.walk(q.ID)
			} else {
				p = memo.lookup(&view, q.ID, nil, &s.Hits)
			}
			if g.head.Load() != pin {
				s.Crossed++
			}
			if pin == old {
				s.Old++
				if s.New > 0 {
					s.Regressed++
				}
				if p != q.Before {
					s.BadOld++
				}
			} else {
				s.New++
				if q.Before != q.After {
					s.ChangedNew++
				}
				if p != q.After {
					s.BadNew++
				}
			}
			if j == 0 {
				started.Done()
			}
			if j%16 == 15 {
				runtime.Gosched()
			}
		}
		results[i] = s
	})
	out := <-published
	out["elapsed_ns"] = elapsed
	out["clients"] = results
	return out
}

func quantiles(x []int64) Map {
	slices.Sort(x)
	at := func(n int) int64 { return x[(len(x)*n+99)/100-1] }
	return Map{"n": len(x), "p50": at(50), "p95": at(95), "p99": at(99), "max": x[len(x)-1]}
}

func (g *Graph) measure(r Request) Map {
	// Same sequence and same amount of work at all widths. Times are
	// individual lookups, including snapshot pin, not RPC response times.
	n := r.Readers
	check(r.Count > 0 && r.Count <= 2000000 && len(r.Probes) > 0)
	var d *Directory
	var buildNS int64
	if r.Shortcut {
		d, buildNS = build(g.head.Load().View)
	}
	var memo *Memo
	if r.Memo {
		memo = new(Memo)
	}
	hits := make([]int, n)
	samples := make([]int64, r.Count)
	fails := make([]int, n)
	elapsed := burst(n, func(i int) {
		var last *Revision
		var v View
		bad, hit := 0, 0
		for j := i; j < r.Count; j += n {
			q := r.Probes[j%len(r.Probes)]
			t := time.Now()
			cur := g.head.Load()
			if last != cur {
				v = *cur.View
				last = cur
			}
			var p Path
			if r.Direct {
				p = cur.walk(q.ID)
			} else {
				p = memo.lookup(&v, q.ID, d, &hit)
			}
			samples[j] = since(t)
			if p != q.After {
				bad++
			}
		}
		fails[i] = bad
		hits[i] = hit
	})
	totalHits := 0
	for _, h := range hits {
		totalHits += h
	}
	groups := map[string][]int64{}
	for i, ns := range samples {
		k := r.Probes[i%len(r.Probes)].Group
		groups[k] = append(groups[k], ns)
	}
	by := Map{}
	for k, ns := range groups {
		by[k] = quantiles(ns)
	}
	return Map{"hits": totalHits, "directory_ns": buildNS, "readers": n, "wall_ns": elapsed, "latency_ns": quantiles(samples), "groups": by, "failures": fails}
}

// Optional accelerator. Only store row positions. Values still come from
// FARI's indexed pages. Rebuild the directory from a single immutable revision.
type Directory [80000]uint32

func build(w *View) (*Directory, int64) {
	t := time.Now()
	v := *w
	rows, err := v.Recent(int(v.Head.Events))
	must(err)
	d := new(Directory)
	for j, row := range rows {
		d[row.Observation-10000] = uint32(len(rows) - j)
	}
	return d, since(t)
}
func indexed(w *View, id uint64, d *Directory) (p Path) {
	if d == nil {
		return follow(w, id)
	}
	for i := range p {
		if id < 10000 || id >= 90000 {
			break
		}
		pos := d[id-10000]
		if pos == 0 {
			break
		}
		v, err := w.AtFromEnd(int(pos) - 1)
		must(err)
		check(v.Observation == id)
		p[i] = v.Decision
		id = v.Decision
	}
	return
}

// Hash all 80,000 possible source IDs in numeric order. The Python
// reference never reads the FARI file and uses its own event replay.
func (g *Graph) audit() Map {
	t := time.Now()
	w := *g.head.Load().View
	d, ns := build(&w)
	hash := sha256.New()
	live := 0
	for id := uint64(10000); id < 90000; id++ {
		p := follow(&w, id)
		check(p == indexed(&w, id, d) && p == g.head.Load().walk(id))
		if p[0] != 0 {
			live++
		}
		var buf [4]byte
		binary.LittleEndian.PutUint32(buf[:], uint32(p[0]))
		hash.Write(buf[:])
	}
	return Map{"head": w.Head, "sha256": fmt.Sprintf("%x", hash.Sum(nil)), "live": live, "ns": since(t), "directory_ns": ns}
}

func (g *Graph) compact(dir string) Map {
	t := time.Now()
	w := *g.head.Load().View
	rows, err := w.Recent(int(w.Head.Events))
	must(err)
	last := map[uint64]int{}
	for i, e := range rows {
		last[e.Observation] = i
	}
	live := rows[:0]
	for i, e := range rows {
		if e.Decision != 0 && last[e.Observation] == i {
			live = append(live, e)
		}
	}
	// Keep the source for this experiment. The new checkpoint is accepted
	// only after a full verify. Its chain is separate from the source.
	must(os.Mkdir(dir, 0700))
	dst := timeline.Store{Dir: dir, Seat: "graph"}
	var h timeline.Head
	for block := range slices.Chunk(live, timeline.MaxBlockV1) {
		h, err = dst.AppendIndexedV1(h.Digest, block, 32)
		must(err)
	}
	v := open(dst)
	copyRows, err := v.Recent(len(live))
	must(err)
	check(h == v.Head && slices.Equal(copyRows, live))
	return Map{"from": w.Head, "head": h, "ns": since(t)}
}

func main() {
	check(len(os.Args) == 2)
	t := time.Now()
	g := Graph{store: timeline.Store{Dir: os.Args[1], Seat: "graph"}}
	rev := &Revision{View: open(g.store)}
	if rev.Head.Events > 0 {
		v := *rev.View
		rows, err := v.Recent(int(v.Head.Events))
		must(err)
		for _, row := range rows {
			rev.links[row.Observation-10000] = uint32(row.Decision)
		}
	}
	g.head.Store(rev)
	enc := json.NewEncoder(os.Stdout)
	must(enc.Encode(Map{"head": g.head.Load().Head, "open_ns": since(t), "cores": runtime.GOMAXPROCS(0), "go": runtime.Version()}))
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 65536), 8<<20)
	for sc.Scan() {
		var r Request
		must(json.Unmarshal(sc.Bytes(), &r))
		var out Map
		switch r.Op {
		case "commit":
			out = g.commit(r.Bundles)
		case "mixed":
			out = g.mixed(r)
		case "fetch":
			out = g.fetch(r.IDs)
		case "audit":
			out = g.audit()
		case "compact":
			out = g.compact(r.Dir)
		case "measure":
			out = g.measure(r)
		default:
			panic("invalid op")
		}
		must(enc.Encode(out))
	}
	must(sc.Err())
}
