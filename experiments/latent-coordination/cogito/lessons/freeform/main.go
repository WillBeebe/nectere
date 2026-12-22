// Command freeform freezes forecasts before using any held-out graph for scoring.
// Run in this directory. See README.md for reproducible invocations.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/lessons/freeform/scoring"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/lessons/freeform/training"
	cg "github.com/WillBeebe/nectere/v2/internal/cogitamus"
	ff "github.com/WillBeebe/nectere/v2/internal/cogitamus/freeform"
)

type task = ff.Task
type metric = scoring.Metrics
type planCase struct {
	Goal        string            `json:"goal"`
	Constraints string            `json:"constraints"`
	Reference   []task            `json:"reference"`
	Baseline    []task            `json:"baseline"`
	Prior       []task            `json:"prior"`
	School      []task            `json:"school"`
	Student     []task            `json:"student"`
	Scores      map[string]metric `json:"scores"`
	Alignment   map[string][]int  `json:"alignment"`
	Nearest     float64           `json:"max_training_word_jaccard"`
}
type result struct {
	Summary    map[string]metric `json:"summary"`
	Cases      []planCase        `json:"cases"`
	CI         [2]float64        `json:"ci"`
	DeltaCI    [2]float64        `json:"delta_ci"`
	AblationCI [2]float64        `json:"correction_delta_ci"`
	GapClosed  float64           `json:"gap_closed"`
	Room       string            `json:"room,omitempty"`
	Version    string            `json:"version,omitempty"`
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
func check(err error) {
	if err != nil {
		panic(err)
	}
}
func load(path string) []byte { return must(os.ReadFile(path)) }
func save(path string, v any) {
	check(os.MkdirAll(filepath.Dir(path), 0755))
	check(os.WriteFile(path, append(must(json.MarshalIndent(v, "", "  ")), '\n'), 0644))
}

const seal = "9851efecf680d2580f50f498f29be4cfcd52f5244153ba31bc5990c1a2449216"

func panel(dev bool) []ff.Lesson {
	if !dev {
		raw := load("holdout.json")
		if fmt.Sprintf("%x", sha256.Sum256(raw)) != seal {
			panic("sealed panel checksum mismatch")
		}
		rows := must(ff.Decode(bytes.NewReader(raw)))
		if len(rows) != 32 {
			panic("expected 32 cases")
		}
		return rows
	}
	var all []ff.Lesson
	for _, name := range []string{"dev", "test", "replication"} {
		raw := load("../planquality/testdata/teacher-" + name + ".json")
		all = append(all, must(ff.Decode(bytes.NewReader(raw)))...)
	}
	return all
}

func normalize(s string) string {
	return strings.Join(strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }), " ")
}
func nearest(goal string, train []ff.Lesson) float64 {
	a := map[string]bool{}
	for _, w := range strings.Fields(goal) {
		a[w] = true
	}
	var best float64
	for _, l := range train {
		b := map[string]bool{}
		num := 0
		for _, w := range strings.Fields(normalize(l.Goal)) {
			if !b[w] && a[w] {
				num++
			}
			b[w] = true
		}
		best = max(best, float64(num)/float64(len(a)+len(b)-num))
	}
	return best
}

func evaluate(rows []ff.Lesson) result {
	full := must(training.Examples(true))
	school := must(training.Examples(false))
	m := must(ff.Train(full))
	s := must(ff.Train(school))
	seen := map[string]bool{}
	for _, l := range full {
		seen[normalize(l.Goal)] = true
	}
	out := result{Summary: map[string]metric{}}
	for _, r := range rows {
		key := normalize(r.Goal)
		if seen[key] {
			panic("repeated evaluation or training goal")
		}
		seen[key] = true
		g, c := r.Goal, r.Constraints
		out.Cases = append(out.Cases, planCase{Goal: g, Constraints: c, Nearest: nearest(key, full),
			Baseline: ff.Convert(must(cg.PlanWithConstraints(g, c))), Prior: ff.Convert(must(m.Prior(g, c))),
			School: ff.Convert(must(s.Plan(g, c))), Student: ff.Convert(must(m.Plan(g, c)))})
	}
	series := map[string][]metric{}
	for i, r := range rows {
		c := &out.Cases[i]
		c.Reference = r.Tasks
		c.Scores = map[string]metric{}
		c.Alignment = map[string][]int{}
		for name, tasks := range map[string][]task{"student": c.Student, "baseline": c.Baseline, "school": c.School, "prior": c.Prior} {
			c.Scores[name], c.Alignment[name] = scoring.Compare(tasks, r.Tasks)
			series[name] = append(series[name], c.Scores[name])
		}
	}
	for name, scores := range series {
		a := scoring.Pool(scores)
		out.Summary[name] = a
		fmt.Printf("%-9s %6.2f%%   roles %3d/%3d/%3d (%5.1f%%)   edges %3d/%3d/%3d (%5.1f%%)   exact %d/%d\n", name, 100*a.Score, a.Roles, a.Predicted, a.Expected, a.RoleF1*100, a.Links, a.GotEdges, a.WantEdges, a.EdgeF1*100, a.Exact, len(rows))
	}
	out.CI, out.DeltaCI = scoring.Bootstrap(series["student"], series["baseline"])
	_, out.AblationCI = scoring.Bootstrap(series["student"], series["school"])
	if base := out.Summary["baseline"].Score; base < 1 {
		out.GapClosed = (out.Summary["student"].Score - base) / (1 - base)
	}
	fmt.Printf("95%% intervals     score %.3f    delta %.3f    correction delta %.3f\n", out.CI, out.DeltaCI, out.AblationCI)
	return out
}

func main() {
	render := flag.Bool("report", false, "render the held-out report from saved evidence")
	timing := flag.Bool("time", false, "measure local planner in a fresh process")
	read := flag.String("blind", "", "optional directory for separate review packets")
	dev := flag.Bool("dev", false, "use previous public examples for development")
	out := flag.String("out", "run", "output directory")
	flag.Parse()
	if flag.NArg() != 0 {
		panic("unexpected arguments")
	}
	if *render {
		report(*out)
		return
	}
	rows := panel(*dev)
	if *timing {
		save(filepath.Join(*out, "local.json"), timePlans(rows))
		return
	}
	r := evaluate(rows)
	publish(*out, *dev, &r)
	if *read != "" {
		blind(*read, r.Cases)
	}
	name := "results.json"
	if *dev {
		name = "development.json"
	}
	save(filepath.Join(*out, name), r)
}
