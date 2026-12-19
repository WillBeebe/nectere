//go:build ignore

// Predict demand one round ahead. Predictors never receive a regime, key ID,
// agent ID, future requests, event timestamps, or ground truth destinations.
package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/WillBeebe/fari/wire/timeline"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"time"
)

const (
	capacity = 8
	lags     = 8
	perAgent = 100
)
const (
	native = iota
	recent
	frequent
	decay
	frozen
	online
	direct
	numPolicies
)

var names = [numPolicies]string{"native", "LRU", "LFU", "decay", "frozen", "learned", "direct"}
var phases = [4]string{"steady", "cyclic", "shifting", "uniform"}

type Vector [lags]float64
type History struct {
	lag         Vector
	total, last int
	ewma        float64
}
type Learner struct {
	gram            [lags]Vector
	cross, w, fixed Vector
	history         [roots]History
}

func dot(a, b Vector) float64 {
	var s float64
	for i, v := range a {
		s += v * b[i]
	}
	return s
}

// Online ridge regression. Exponential forgetting of old training examples
// allows new temporal patterns to replace those learned earlier.
func (l *Learner) update(now int, requests []byte) {
	var count [roots]int
	for j, k := range requests {
		count[k]++
		l.history[k].last = 1 + now*perAgent + j
	}
	for i := range lags {
		l.cross[i] *= .8
		for j := range lags {
			l.gram[i][j] *= .8
		}
	}
	for k, n := range count {
		h := &l.history[k]
		for i, x := range h.lag {
			l.cross[i] += x * float64(n)
			for j, y := range h.lag {
				l.gram[i][j] += x * y
			}
		}
		h.total += n
		h.ewma = .5*h.ewma + float64(n)
		copy(h.lag[1:], h.lag[:lags-1])
		h.lag[0] = float64(n)
	}
	a, b := l.gram, l.cross
	for i := range lags {
		a[i][i] += 8
	}
	// Positive definite Gram matrix plus ridge penalty.
	for i := range lags {
		v := a[i][i]
		check(v > 0)
		for j := i; j < lags; j++ {
			a[i][j] /= v
		}
		b[i] /= v
		for k := range lags {
			if k == i {
				continue
			}
			f := a[k][i]
			for j := i; j < lags; j++ {
				a[k][j] -= f * a[i][j]
			}
			b[k] -= f * b[i]
		}
	}
	l.w = b
	if now < 25 {
		l.fixed = b
	}
}

type Slot struct {
	j     int
	score float64
	path  Path
}
type Cache struct {
	slots [capacity]Slot
	n     int
}

func (c *Cache) find(j int) (Path, bool) {
	for _, s := range c.slots[:c.n] {
		if s.j == j {
			return s.path, true
		}
	}
	return Path{}, false
}

type Stats struct{ Hits, Correct, Builds, Invalid, Added, Pruned, Kept, Cost, Skipped int }

func (s *Stats) merge(v Stats) {
	s.Hits += v.Hits
	s.Correct += v.Correct
	s.Builds += v.Builds
	s.Invalid += v.Invalid
	s.Added += v.Added
	s.Pruned += v.Pruned
	s.Kept += v.Kept
	s.Cost += v.Cost
	s.Skipped += v.Skipped
}
func dirty(id uint32, p Path, written *[size]bool) bool {
	for i := 0; i < len(p) && valid(id); i++ {
		if written[id-base] {
			return true
		}
		id = p[i]
	}
	return false
}
func hops(id uint32, p Path) int {
	n := 0
	for n < len(p) && valid(id) {
		id = p[n]
		n++
	}
	return n
}

// Cache choice is made strictly before the requests. Only already seen
// routes qualify. A changed AND retained route pays for a full refill.
func plan(rev *Revision, written *[size]bool, a, mode int, l *Learner, c *Cache) (stats Stats) {
	var top Cache
	for j, h := range l.history {
		if h.total == 0 {
			continue
		}
		var x float64
		switch mode {
		case recent:
			x = float64(h.last)
		case frequent:
			x = float64(h.total)
		case decay:
			x = h.ewma
		case frozen:
			x = dot(l.fixed, h.lag)
		case online:
			x = dot(l.w, h.lag)
		default:
			panic("policy")
		}
		at := top.n
		for at > 0 {
			prev := top.slots[at-1]
			if x < prev.score || x == prev.score && h.last <= l.history[prev.j].last {
				break
			}
			at--
		}
		if at == capacity {
			continue
		}
		if top.n < capacity {
			top.n++
		}
		copy(top.slots[at+1:top.n], top.slots[at:top.n-1])
		top.slots[at] = Slot{j: j, score: x}
	}
	var reader Reader
	for i := range top.n {
		slot := &top.slots[i]
		k := root(a, slot.j)
		p, ok := c.find(slot.j)
		if ok && dirty(k, p, written) {
			stats.Invalid++
			ok = false
		} else if !ok {
			stats.Added++
		}
		if ok {
			stats.Kept++
		} else {
			p = reader.walk(rev, k)
			stats.Builds++
			stats.Cost += hops(k, p)
		}
		check(p == rev.state.walk(k))
		slot.path = p
	}
	stats.Pruned = c.n - stats.Invalid - stats.Kept
	*c = top
	return
}

type Trace [agents][perAgent]byte
type Trial struct {
	agents [agents]Learner
	caches [numPolicies][agents]Cache
}

func workload(seed, t int) *Trace {
	var q Trace
	for a := range agents {
		// Each agent has a separate stream. The hidden period is 2,3,4 or 5.
		group := 0
		switch t / 25 {
		case 1:
			group = 1 + (t-25)%(2+a%4)
		case 2:
			group = 6 + (t-50)/5
		}
		perm := rand.New(rand.NewPCG(uint64(seed), uint64(a+97))).Perm(roots)
		rng := rand.New(rand.NewPCG(uint64(101*seed+t), uint64(a*331+17)))
		for i := range perAgent {
			j := rng.IntN(roots)
			if t < 75 && rng.IntN(4) != 0 {
				j = perm[group*capacity+rng.IntN(capacity)]
			}
			q[a][i] = byte(j)
		}
	}
	return &q
}

type Panel struct {
	Name string
	Stats
	PrepareNS, WallNS, P50NS, P95NS, P99NS int64
}

func test(rev *Revision, p *Trial, mode int, q *Trace, prep int64, stats Stats) Panel {
	const n = agents * perAgent
	var counters [readers]Stats
	elapsed := make([]int64, n)
	wall := parallel(readers, func(i int) {
		a := i % agents
		var r Reader
		var s Stats
		for j := range n / readers {
			key := int(q[a][(i/agents)*(n/readers)+j])
			id := root(a, key)
			var path Path
			var hit bool
			t := time.Now()
			if mode == direct {
				path = rev.state.walk(id)
			} else {
				if mode != native {
					path, hit = p.caches[mode][a].find(key)
				}
				if !hit {
					path = r.walk(rev, id)
				}
			}
			elapsed[i*(n/readers)+j] = ns(t)
			if hit {
				s.Hits++
				s.Skipped += hops(id, path)
			}
			if path == rev.state.walk(id) {
				s.Correct++
			}
		}
		counters[i] = s
	})
	for _, s := range counters {
		stats.merge(s)
	}
	check(stats.Correct == n)
	slices.Sort(elapsed)
	return Panel{names[mode], stats, prep, wall, elapsed[n/2-1], elapsed[n*95/100-1], elapsed[n*99/100-1]}
}

// Reopen the exact immutable byte prefix committed in each round. Only
// the current segment changes. Match its head before exposing that revision.
func advance(dir, tmp string, t int, h timeline.Head, r *Revision) *[size]bool {
	idx := t / 10
	name := fmt.Sprintf("history-%02d.ftm", idx)
	in, err := os.Open(filepath.Join(dir, name))
	must(err)
	out, err := os.OpenFile(filepath.Join(tmp, name), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	must(err)
	_, err = io.CopyN(out, in, int64(h.FileBytes))
	must(err)
	must(out.Close())
	must(in.Close())
	w, err := segment(tmp, idx).Window(timeline.MaxIndexRows)
	must(err)
	check(w.Head == h)
	r.windows[idx] = w
	r.number = t + 1
	work := *w
	batch, err := work.Recent(agents * events)
	must(err)
	writes := new([size]bool)
	for _, e := range batch {
		r.state[e.Observation-base] = uint32(e.Decision)
		writes[e.Observation-base] = true
	}
	return writes
}

type Replay struct {
	Round, Seed int
	Phase       string
	Calls       [numPolicies]Panel
	FitNS       int64
	Weights     [4]Vector
}

func play(rev *Revision, writes *[size]bool, p *Trial, t, seed int, trace io.Writer) Replay {
	row := Replay{Round: t + 1, Seed: seed, Phase: phases[t/25]}
	// Lock in all choices before generating any requests from this round.
	for mode := recent; mode <= online; mode++ {
		var counters [agents]Stats
		row.Calls[mode].PrepareNS = parallel(agents, func(a int) {
			counters[a] = plan(rev, writes, a, mode, &p.agents[a], &p.caches[mode][a])
		})
		for _, s := range counters {
			row.Calls[mode].Stats.merge(s)
		}
	}
	q := workload(seed, t)
	data := make([]byte, 0, agents*(perAgent+capacity*5))
	for a := range agents {
		for mode := recent; mode <= online; mode++ {
			c := &p.caches[mode][a]
			for i := range capacity {
				if i < c.n {
					data = append(data, byte(c.slots[i].j))
				} else {
					data = append(data, 255)
				}
			}
		}
		data = append(data, q[a][:]...)
	}
	_, err := trace.Write(data)
	must(err)
	for i := range numPolicies {
		mode := (i + t + seed) % numPolicies
		saved := row.Calls[mode]
		row.Calls[mode] = test(rev, p, mode, q, saved.PrepareNS, saved.Stats)
	}
	row.FitNS = parallel(agents, func(a int) { p.agents[a].update(t, q[a][:]) })
	for a := range row.Weights {
		row.Weights[a] = p.agents[a].w
	}
	return row
}
func main() {
	check(len(os.Args) == 3)
	dir, out := os.Args[1], os.Args[2]
	must(os.Mkdir(out, 0700))
	tmp, err := os.MkdirTemp(out, "versions-")
	must(err)
	defer os.RemoveAll(tmp)
	blob, err := os.ReadFile(filepath.Join(dir, "graph.json"))
	must(err)
	var log struct {
		History []struct{ Head timeline.Head }
	}
	must(json.Unmarshal(blob, &log))
	n := len(log.History)
	check(n == rounds || n == 2)
	trace, err := os.Create(filepath.Join(out, "decisions.bin"))
	must(err)
	h := sha256.New()
	writer := io.MultiWriter(trace, h)
	start := time.Now()
	var panels []Replay
	rev := &Revision{state: new(Table)}
	trials := new([3]Trial)
	for t := range n {
		written := advance(dir, tmp, t, log.History[t].Head, rev)
		for i, seed := range []int{873, 1337, 1907} {
			panels = append(panels, play(rev, written, &trials[i], t, seed, writer))
		}
		if (t+1)%5 == 0 || t == 0 {
			fmt.Println("round", t+1, "seconds", time.Since(start).Seconds())
		}
	}
	must(trace.Close())
	hash := sha256.Sum256(blob)
	outData := M{"rounds": panels, "wall_ns": ns(start), "trace": fmt.Sprintf("%x", h.Sum(nil)), "graph": fmt.Sprintf("%x", hash)}
	save(filepath.Join(out, "policies.json"), outData)
}
