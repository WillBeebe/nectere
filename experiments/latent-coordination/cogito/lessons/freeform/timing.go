package main

import (
	"math"
	"math/rand"
	"reflect"
	"runtime"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/lessons/freeform/training"
	ff "github.com/WillBeebe/nectere/v2/internal/cogitamus/freeform"
)

type distribution struct {
	N       int       `json:"n"`
	P50     float64   `json:"p50"`
	P95     float64   `json:"p95"`
	Samples []float64 `json:"samples"`
	Order   []int     `json:"case_indices"`
}
type benchmark struct {
	OS    string       `json:"os"`
	Arch  string       `json:"arch"`
	Go    string       `json:"go"`
	Fit   float64      `json:"fit_ms"`
	First float64      `json:"first_ms"`
	Local distribution `json:"local"`
}

func elapsed(start time.Time) float64 { return float64(time.Since(start)) / float64(time.Millisecond) }
func timePlans(rows []ff.Lesson) benchmark {
	b := benchmark{OS: runtime.GOOS, Arch: runtime.GOARCH, Go: runtime.Version()}
	begin := time.Now()
	m := must(training.Full())
	b.Fit = elapsed(begin)
	begin = time.Now()
	first := must(m.Plan(rows[0].Goal, rows[0].Constraints))
	b.First = elapsed(begin)
	expect := make([][]task, len(rows))
	expect[0] = ff.Convert(first)
	rng := rand.New(rand.NewSource(4819))
	for range 20 {
		for _, i := range rng.Perm(len(rows)) {
			r := rows[i]
			start := time.Now()
			answer, err := m.Plan(r.Goal, r.Constraints)
			ms := elapsed(start)
			check(err)
			b.Local.Samples = append(b.Local.Samples, ms)
			b.Local.Order = append(b.Local.Order, i)
			if got := ff.Convert(answer); expect[i] == nil {
				expect[i] = got
			} else if !reflect.DeepEqual(expect[i], got) {
				panic("unstable assignments")
			}
		}
	}
	d := &b.Local
	d.N = len(d.Samples)
	sorted := slices.Sorted(slices.Values(d.Samples))
	rank := func(p float64) float64 { return sorted[int(math.Ceil(p*float64(d.N)))-1] }
	d.P50, d.P95 = rank(.50), rank(.95)
	return b
}
