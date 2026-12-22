package main

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/lessons/freeform/scoring"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/lessons/freeform/training"
	ff "github.com/WillBeebe/nectere/v2/internal/cogitamus/freeform"
)

// Exploratory only. These paraphrases came after opening the holdout.
// Keep their predictions and comparisons separate from the locked report.
type sensitivity struct {
	Summary  metric       `json:"summary"`
	DeltaCI  [2]float64   `json:"delta_ci"`
	Shortest int          `json:"shortest"`
	Longest  int          `json:"longest"`
	Cases    []comparison `json:"cases"`
}

func paraphrase(dir string, cases []planCase) sensitivity {
	rows := read[[]request](filepath.Join(dir, "short.json"))
	if len(rows) != len(cases) {
		panic("missing rewrites")
	}
	m := must(training.Full())
	out := sensitivity{Shortest: 4096}
	var scores, original []metric
	for i, c := range cases {
		r := rows[i]
		if r.Constraints != c.Constraints || r.Goal == c.Goal {
			panic(fmt.Sprintf("unexpected rewrite at %d", i+1))
		}
		n := len(strings.Fields(normalize(r.Goal)))
		out.Shortest = min(out.Shortest, n)
		out.Longest = max(out.Longest, n)
		tasks := ff.Convert(must(m.Plan(r.Goal, r.Constraints)))
		score, a := scoring.Compare(tasks, c.Reference)
		scores = append(scores, score)
		original = append(original, c.Scores["student"])
		out.Cases = append(out.Cases, comparison{tasks, score, a})
	}
	out.Summary = scoring.Pool(scores)
	_, out.DeltaCI = scoring.Bootstrap(scores, original)
	return out
}
