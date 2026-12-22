package main

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/lessons/freeform/scoring"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/lessons/freeform/training"
	cg "github.com/WillBeebe/nectere/v2/internal/cogitamus"
	ff "github.com/WillBeebe/nectere/v2/internal/cogitamus/freeform"
)

// Eight interleaved development folds. Related prompts can occur in
// different folds here, so this is only a training diagnostic.
func TestDevelopmentFolds(t *testing.T) {
	all := must(training.Examples(true))
	split := len(must(training.Examples(false)))
	if split != 64 || len(all) != 108 {
		t.Fatal("unexpected training population")
	}
	var corrected, original [2][]metric
	for k := 0; k < 8; k++ {
		var train []ff.Lesson
		for i, l := range all {
			if i%8 != k {
				train = append(train, l)
			}
		}
		m := must(ff.Train(train))
		for i := k; i < len(all); i += 8 {
			row := all[i]
			selectGroup := 0
			if i >= split {
				selectGroup = 1
			}
			for _, run := range []struct {
				fn      func(string, string) ([]cg.PlanTask, error)
				results *[2][]metric
			}{{cg.PlanWithConstraints, &original}, {m.Plan, &corrected}} {
				v := ff.Convert(must(run.fn(row.Goal, row.Constraints)))
				a, _ := scoring.Compare(v, row.Tasks)
				run.results[selectGroup] = append(run.results[selectGroup], a)
			}
		}
	}
	for i, name := range []string{"teacher demonstrations", "corrected drafts"} {
		a, b := scoring.Pool(original[i]), scoring.Pool(corrected[i])
		t.Logf("%s   baseline %.4f   student %.4f  role %.4f  edge %.4f", name, a.Score, b.Score, b.RoleF1, b.EdgeF1)
	}
}
