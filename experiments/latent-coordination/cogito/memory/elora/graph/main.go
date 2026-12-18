//go:build ignore

// Build this named file from the FARI wire module. One process owns one
// disposable graph directory. Each observation is a source, each decision
// its latest outgoing destination. A zero decision retracts the edge.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"time"

	"github.com/WillBeebe/fari/wire/timeline"
)

const (
	seat  = "graph"
	page  = 32
	limit = 100_000_000
)

type command struct {
	Op    string      `json:"op"`
	Edges [][]*uint64 `json:"edges"`
	IDs   []uint64    `json:"ids"`
	Depth int         `json:"depth"`
}

type edge [2]uint64

type response struct {
	NS     int64  `json:"ns"`
	OpenNS int64  `json:"open_ns,omitempty"`
	Bytes  uint64 `json:"bytes"`
	Rows   uint64 `json:"rows"`
	Head   string `json:"head"`
	Edges  []edge `json:"edges"`
	Error  string `json:"error,omitempty"`
}

type graph struct {
	store  timeline.Store
	window *timeline.Window
}

func snapshot(s timeline.Store) (*timeline.Window, error) {
	w, err := s.Window(timeline.MaxIndexRows)
	if err == nil && w.Head.Events > timeline.MaxIndexRows {
		return nil, errors.New("timeline exceeds retention limit")
	}
	return w, err
}

func write(s timeline.Store, head timeline.Head, events []timeline.Event) error {
	for block := range slices.Chunk(events, timeline.MaxBlockV1) {
		var err error
		head, err = s.AppendIndexedV1(head.Digest, block, page)
		if err != nil {
			return err
		}
	}
	return nil
}

func (g *graph) append(events []timeline.Event) error {
	if err := write(g.store, g.window.Head, events); err != nil {
		return err
	}
	w, err := snapshot(g.store)
	if err != nil {
		return err
	}
	g.window = w
	return nil
}

// Each root gets the full requested depth. Suppress duplicate output without
// truncating a second path that enters the first path near its depth limit.
func (g *graph) get(ids []uint64, depth int) ([]edge, error) {
	seen := make(map[uint64]bool)
	out := []edge{}
	for _, id := range ids {
		for i := 0; i < depth && id != 0; i++ {
			v, ok, err := g.window.Latest(id)
			if err != nil {
				return nil, err
			}
			if !ok {
				break
			}
			if !seen[id] {
				out = append(out, edge{id, v.Decision})
				seen[id] = true
			}
			id = v.Decision
		}
	}
	return out, nil
}

// Rewrite and verify a second FARI file on the same filesystem, retaining
// the newest live edge per source in commit order. Only the final rename
// changes the graph that a new process will open.
func (g *graph) compact() error {
	all, err := g.window.Recent(int(g.window.Head.Events))
	if err != nil {
		return err
	}
	last := make(map[uint64]int)
	for i, v := range all {
		last[v.Observation] = i
	}
	live := all[:0]
	for i, v := range all {
		if v.Decision != 0 && last[v.Observation] == i {
			live = append(live, v)
		}
	}
	tmp, err := os.MkdirTemp(g.store.Dir, ".rewrite-")
	if err != nil {
		return err
	}
	name := seat + ".ftm"
	path := filepath.Join(tmp, name)
	defer os.Remove(tmp)
	defer os.Remove(path)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = f.Sync()
	closeErr := f.Close()
	if err = errors.Join(err, closeErr); err != nil {
		return err
	}
	replacement := timeline.Store{Dir: tmp, Seat: seat}
	if err := write(replacement, timeline.Head{}, live); err != nil {
		return err
	}
	w, err := snapshot(replacement)
	if err != nil {
		return err
	}
	reread, err := w.Recent(len(live))
	if err != nil {
		return err
	}
	if int(w.Head.Events) != len(live) || !slices.Equal(live, reread) {
		return errors.New("rewrite verification failed")
	}
	dir, err := os.Open(g.store.Dir)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := os.Rename(path, filepath.Join(g.store.Dir, name)); err != nil {
		return err
	}
	g.window = w
	return dir.Sync()
}

func (g *graph) apply(c command) ([]edge, error) {
	switch c.Op {
	case "append":
		head := g.window.Head
		if len(c.Edges) > timeline.MaxIndexRows-int(head.Events) {
			return nil, errors.New("compact first or split this graph into separate stores")
		}
		events := make([]timeline.Event, len(c.Edges))
		for i, p := range c.Edges {
			if len(p) != 2 || p[0] == nil || p[1] == nil || *p[0] == 0 || *p[0] >= limit || *p[1] >= limit {
				return nil, fmt.Errorf("invalid edge %d", i)
			}
			events[i] = timeline.Event{Time: head.Last + uint64(i) + 1, Observation: *p[0], Decision: *p[1], Confidence: 1}
		}
		return nil, g.append(events)
	case "get":
		if c.Depth < 0 || c.Depth > 1024 {
			return nil, errors.New("invalid depth")
		}
		for _, id := range c.IDs {
			if id == 0 || id >= limit {
				return nil, errors.New("invalid root")
			}
		}
		return g.get(c.IDs, c.Depth)
	case "compact":
		return nil, g.compact()
	default:
		return nil, errors.New("unknown command")
	}
}

func serve(path string) error {
	start := time.Now()
	if err := os.MkdirAll(path, 0700); err != nil {
		return err
	}
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return err
	}
	s := timeline.Store{Dir: path, Seat: seat}
	w, err := snapshot(s)
	if err != nil {
		return err
	}
	g := graph{s, w}
	openNS := time.Since(start).Nanoseconds()
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 65536), 64<<20)
	enc := json.NewEncoder(os.Stdout)
	for scanner.Scan() {
		var c command
		err := json.Unmarshal(scanner.Bytes(), &c)
		start := time.Now()
		var edges []edge
		if err == nil {
			edges, err = g.apply(c)
		}
		head := g.window.Head
		r := response{NS: time.Since(start).Nanoseconds(), OpenNS: openNS, Bytes: head.FileBytes, Rows: head.Events, Head: head.Digest, Edges: edges}
		openNS = 0
		if err != nil {
			r.Error = err.Error()
		}
		if e := enc.Encode(r); e != nil {
			return e
		}
		// An I/O failure may leave a committed prefix of a multi-frame
		// request. Stop rather than serve from a stale snapshot.
		if err != nil {
			return err
		}
	}
	return scanner.Err()
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: graph PRIVATE_DIRECTORY")
		os.Exit(2)
	}
	if err := serve(os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
