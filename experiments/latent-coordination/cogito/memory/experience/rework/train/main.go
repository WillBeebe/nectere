// Fit a frozen, regularized logistic predictor, or score a new corpus
// without reading its reference implementations, tests or outcomes.
package main

import (
	"encoding/json"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"math"
	"os"
	"strings"
)

type input struct {
	ID, Brief, Broken string
	Imports           []string
}

func (x input) purpose() string {
	return rework.Prefix + x.Brief + "\nImports already supplied in the implementation file: " + strings.Join(x.Imports, ", ") + ". Preserve all declarations, signatures and import use. Keep unrelated behavior.\n" + x.Broken
}

type row struct {
	Case      string
	Reworks   int
	Completed bool
}
type prediction struct {
	ID   string  `json:"id"`
	Risk float64 `json:"risk"`
	Flag bool    `json:"flag"`
}

func read(p string, out any) {
	b, e := os.ReadFile(p)
	if e != nil {
		panic(e)
	}
	if e = json.Unmarshal(b, out); e != nil {
		panic(e)
	}
}
func fit(xs map[string]rework.Features, rows []row) rework.Model {
	m := rework.Model{Samples: len(rows)}
	for _, r := range rows {
		if _, ok := xs[r.Case]; !ok || !r.Completed {
			panic("missing input or incomplete history")
		}
		if r.Reworks > 0 {
			m.Revisions++
		}
	}
	if m.Revisions == 0 || m.Revisions == m.Samples {
		panic("need both labels")
	}
	m.Weights[0] = math.Log(float64(m.Revisions) / float64(m.Samples-m.Revisions))
	// Full-batch cross-entropy with L2 penalty on slopes. Fixed settings
	// avoid selecting hyperparameters from a handful of positive cases.
	for range 800 {
		var grad rework.Features
		for _, r := range rows {
			x := xs[r.Case]
			d := m.Probability(x)
			if r.Reworks > 0 {
				d--
			}
			for i, xj := range x {
				grad[i] += d * xj
			}
		}
		for i, g := range grad {
			if i > 0 {
				g += 4 * m.Weights[i]
			}
			m.Weights[i] -= 0.01 * g
		}
	}
	return m
}
func main() {
	if len(os.Args) != 4 {
		panic("train fit CASES HISTORY or train predict CASES MODEL")
	}
	var cases []input
	read(os.Args[2], &cases)
	features := map[string]rework.Features{}
	for _, c := range cases {
		if c.ID == "" || c.Broken == "" || features[c.ID][0] != 0 {
			panic("invalid or duplicate case")
		}
		features[c.ID] = rework.Extract(c.purpose())
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	var out any
	switch os.Args[1] {
	case "fit":
		var data struct{ Observations []row }
		read(os.Args[3], &data)
		out = fit(features, data.Observations)
	case "predict":
		var m rework.Model
		read(os.Args[3], &m)
		var predictions []prediction
		for _, c := range cases {
			bps, flag := m.Score(c.purpose())
			predictions = append(predictions, prediction{c.ID, float64(bps) / 10000, flag})
		}
		out = predictions
	default:
		panic(fmt.Sprintf("unknown command %q", os.Args[1]))
	}
	if err := enc.Encode(out); err != nil {
		panic(err)
	}
}
