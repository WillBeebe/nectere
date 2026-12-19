//go:build ignore

package main

import (
	"fmt"
	"os"
)

type library struct {
	router  *partition
	entries [groups]map[int]linearRule
	sum     [groups]linearRule
	// Generation g only excludes its own messages if consuming the new packet.
	exclude int
}

func decodeLessons(dir string, p *partition, exclude int) *library {
	raw := reopen(dir, "teachers")
	l := &library{router: p, exclude: exclude}
	for k := range groups {
		l.entries[k] = make(map[int]linearRule)
	}
	for key := range raw {
		if (key-1)%fields != 0 {
			continue
		}
		// Source packets use 1000 identities. In subsequent packets an identity
		// includes its birth generation, so old rules can survive multiple rounds.
		stride := 11000
		if dir == "lessons" {
			stride = 1000
		}
		n := (key - 1) / fields
		k, id := n/stride, n%stride
		require(k >= 0 && k < groups)
		var r linearRule
		for j := range fields {
			v := raw[key+j]
			require(v > 0 && v <= 65535)
			r[j] = (float64(v) - 32768) / 8192
			l.sum[k][j] += r[j]
		}
		l.entries[k][id] = r
	}
	n := 0
	for _, m := range l.entries {
		require(len(m) > 1)
		n += len(m)
	}
	require(n*fields == len(raw))
	return l
}
func margin(r *linearRule, x *vector) float64 {
	v := r[width]
	for j, t := range x {
		v += r[j] * t
	}
	return v
}
func (m *library) strength(owner int, x vector, own float64) float64 {
	k := m.router.route(&x)
	n := len(m.entries[k])
	v := margin(&m.sum[k], &x)
	if m.exclude >= 0 {
		if self, ok := m.entries[k][m.exclude*games+owner]; ok {
			v -= margin(&self, &x)
			n--
		}
	}
	return (v + own) / float64(n+1)
}
func (m *library) prefer(owner int, x vector, own float64) bool { return m.strength(owner, x, own) > 0 }

func calibration(g *gpu, b book) {
	l := newLeague(g, b)
	var batches []logRow
	must(os.MkdirAll("calibration/results", 0700))
	// Reproduce one prior batch under the same challenger logic.
	original := contender{l.original, decodeLessons("lessons", &l.champ.router, 0), nil}
	prev := l.play(fixture{name: "taught", seed: 350001, student: original, dir: "calibration"}, nil)
	require(fileHash("calibration/results/350001-taught.json.gz") == fileHash("../confirmation/results/350001-taught.json.gz"))
	fmt.Println("verified earlier champion", prev.Wins)
	for j := range 6 {
		for t := range 10 {
			level := (j + t) % 10
			f := fixture{name: fmt.Sprintf("level%d", level), seed: uint64(610001 + j), level: level, calibrate: true, dir: "calibration"}
			r := l.play(f, nil)
			fmt.Println(r.Arm, r.Seed, r.Wins, r.Losses, r.Stops, r.MS)
			batches = append(batches, r)
		}
	}
	dump("calibration/results/batches.json", batches)
}
func init() { commands["calibrate"] = func() { useGPU(calibration) } }
