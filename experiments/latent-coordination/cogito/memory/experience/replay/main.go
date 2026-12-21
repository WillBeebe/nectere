// Command replay scores task-duration forecasts on completed root swarms.
// Each argument names an independent directory of historical swarms.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	_ "modernc.org/sqlite"
)

type root struct {
	id         string
	start, end time.Time
	events     []memoria.Event
}

type score struct {
	Accuracy float64 `json:"accuracy"`
	Brier    float64 `json:"brier"`
}

func evaluate(p [3]float64, outcome int) score {
	var s score
	best := 0
	for i, v := range p {
		if v > p[best] {
			best = i
		}
		if i == outcome {
			v--
		}
		s.Brier += v * v
	}
	if best == outcome {
		s.Accuracy = 1
	}
	return s
}

func (s *score) add(v score) {
	s.Accuracy += v.Accuracy
	s.Brier += v.Brier
}

func (s score) mean(n int) score {
	return score{s.Accuracy / float64(n), s.Brier / float64(n)}
}

const (
	warm = iota
	global
	uniform
	frozen
	neuralArm
)

var names = [...]string{"warm", "global", "uniform", "frozen", "neural"}

type cluster struct {
	tasks             int
	bins              [3]int
	samples, evidence int
	sums              [len(names)]score
}

type results struct {
	before                               time.Time
	all, early, middle, late, postFreeze []cluster
}

// replay uses one temporary store per population. Only anonymous ordinals and
// the projected numeric events ever reach that store.
func (r *results) replay(roots []root) error {
	slices.SortFunc(roots, func(a, b root) int {
		if d := a.start.Compare(b.start); d != 0 {
			return d
		}
		return cmp.Compare(a.id, b.id)
	})
	seen := make(map[string]bool)
	ordered := roots[:0]
	for _, x := range roots {
		if !r.before.IsZero() && !x.end.Before(r.before) {
			continue
		}
		if x.id == "" || x.start.IsZero() || x.end.Before(x.start) || len(x.events) == 0 || seen[x.id] {
			continue
		}
		seen[x.id] = true
		x.id = fmt.Sprintf("root-%d", len(ordered))
		ordered = append(ordered, x)
	}
	if len(ordered) == 0 {
		return nil
	}
	finishes := slices.Clone(ordered)
	slices.SortStableFunc(finishes, func(a, b root) int { return a.end.Compare(b.end) })
	dir, err := os.MkdirTemp("", "memoria-replay-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	store := experience.NewStore(dir)
	var snapshot *experience.Model
	for i, x := range ordered {
		// Completion order can differ from creation order. Tied timestamps
		// never give a starter the benefit of a just-completed swarm.
		for len(finishes) > 0 && finishes[0].end.Before(x.start) {
			y := finishes[0]
			if err := store.Learn(y.id, y.events); err != nil {
				return err
			}
			finishes = finishes[1:]
		}
		model, err := store.Pin(x.id)
		if err != nil {
			return err
		}
		predict := fitNeural(model)
		if i == len(ordered)/3 {
			snapshot = model
		}

		c := cluster{tasks: len(x.events)}
		for _, e := range x.events {
			f := model.Forecast(e.A, e.B)
			p := predict(e.A, e.B)
			c.bins[e.Outcome]++
			c.samples += f.Samples
			c.evidence += f.Evidence
			c.sums[warm].add(evaluate(f.Probabilities, e.Outcome))
			c.sums[global].add(evaluate(f.Global, e.Outcome))
			c.sums[uniform].add(evaluate([3]float64{1.0 / 3, 1.0 / 3, 1.0 / 3}, e.Outcome))
			c.sums[neuralArm].add(evaluate(p, e.Outcome))
			if snapshot != nil {
				c.sums[frozen].add(evaluate(snapshot.Forecast(e.A, e.B).Probabilities, e.Outcome))
			}
		}
		r.all = append(r.all, c)
		if snapshot == nil {
			r.early = append(r.early, c)
		} else {
			r.postFreeze = append(r.postFreeze, c)
			if i < 2*len(ordered)/3 {
				r.middle = append(r.middle, c)
			} else {
				r.late = append(r.late, c)
			}
		}
	}
	return nil
}

type comparison struct {
	Delta score  `json:"delta"`
	SE    *score `json:"cluster_se"`
}

type summary struct {
	Roots        int                   `json:"roots"`
	Tasks        int                   `json:"tasks"`
	Bins         [3]int                `json:"bins"`
	MeanSamples  float64               `json:"mean_samples"`
	MeanEvidence float64               `json:"mean_evidence"`
	Forecasts    map[string]score      `json:"forecasts,omitempty"`
	Paired       map[string]comparison `json:"warm_minus,omitempty"`
}

func summarize(group []cluster, includeFrozen bool) summary {
	s := summary{Roots: len(group)}
	if len(group) == 0 {
		return s
	}
	var totals [len(names)]score
	for _, c := range group {
		s.Tasks += c.tasks
		for i, n := range c.bins {
			s.Bins[i] += n
		}
		s.MeanSamples += float64(c.samples)
		s.MeanEvidence += float64(c.evidence)
		for j, v := range c.sums {
			totals[j].add(v)
		}
	}
	s.MeanSamples /= float64(s.Tasks)
	s.MeanEvidence /= float64(s.Tasks)
	s.Forecasts = make(map[string]score)
	s.Paired = make(map[string]comparison)
	for j, name := range names {
		if j == frozen && !includeFrozen {
			continue
		}
		v := totals[j].mean(s.Tasks)
		s.Forecasts[name] = v
		if j == warm {
			continue
		}
		w := s.Forecasts[names[warm]]
		d := score{w.Accuracy - v.Accuracy, w.Brier - v.Brier}
		pair := comparison{Delta: d}
		// Cluster sandwich SE for a task-weighted mean paired difference.
		if s.Roots > 1 {
			var ss score
			for _, c := range group {
				a := c.sums[warm].Accuracy - c.sums[j].Accuracy - float64(c.tasks)*d.Accuracy
				b := c.sums[warm].Brier - c.sums[j].Brier - float64(c.tasks)*d.Brier
				ss.add(score{a * a, b * b})
			}
			scale := math.Sqrt(float64(s.Roots)/float64(s.Roots-1)) / float64(s.Tasks)
			pair.SE = &score{scale * math.Sqrt(ss.Accuracy), scale * math.Sqrt(ss.Brier)}
		}
		s.Paired[name] = pair
	}
	return s
}

func (r *results) report(populations int) any {
	return map[string]any{
		"populations": populations,
		"all":         summarize(r.all, false),
		"early":       summarize(r.early, false),
		"middle":      summarize(r.middle, true),
		"late":        summarize(r.late, true),
		"post_freeze": summarize(r.postFreeze, true),
		"notes": []string{
			"Accepted tasks in eligible completed roots only. Bins in seconds are [0,60), [60,300), [300,infinity).",
			"Scores are task-weighted. Ties favor the earliest bin. Brier sums squared errors over all three classes before averaging over tasks.",
			"Independent populations split by root start order at floor(N/3) and floor(2N/3). Frozen pins at the first start after the early period.",
			"Only strictly earlier completions contribute. Partial 12-event batches remain unpublished.",
			"Positive accuracy and negative Brier differences favor warm. Root-clustered standard errors omit cross-root time dependence and are null for one root.",
		},
	}
}

func run(dirs []string, before time.Time) error {
	if len(dirs) == 0 {
		return errors.New("missing directories")
	}
	r := results{before: before}
	var seen []os.FileInfo
	for _, dir := range dirs {
		info, err := os.Stat(dir)
		if err != nil {
			return err
		}
		if slices.ContainsFunc(seen, func(x os.FileInfo) bool { return os.SameFile(x, info) }) {
			continue
		}
		seen = append(seen, info)
		history, err := swarm.ReadMemoriaHistory(context.Background(), dir)
		if err != nil {
			return err
		}
		var roots []root
		for _, s := range history {
			if events := swarm.MemoriaEvents(s); len(events) > 0 {
				roots = append(roots, root{s.SwarmID, s.CreatedAt, s.UpdatedAt, events})
			}
		}
		if err := r.replay(roots); err != nil {
			return err
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(r.report(len(seen)))
}

func main() {
	var before time.Time
	flag.Func("before", "include only roots last updated strictly before this RFC3339 time", func(value string) error {
		at, err := time.Parse(time.RFC3339, value)
		if err != nil || at.IsZero() {
			return errors.New("invalid cutoff time")
		}
		before = at
		return nil
	})
	flag.Parse()
	if err := run(flag.Args(), before); err != nil {
		// Never print filesystem paths, identifiers or database errors.
		fmt.Fprintln(os.Stderr, "Replay failed. Supply readable swarm directories.")
		os.Exit(1)
	}
}
