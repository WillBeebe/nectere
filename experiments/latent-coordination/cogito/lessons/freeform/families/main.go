// Command families is a post-hoc diagnostic on the development teachers only.
// Run "CGO_ENABLED=0 go run ./families" from the freeform experiment directory.
package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/lessons/freeform/scoring"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/lessons/freeform/training"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/freeform"
)

type label struct {
	Goal   string `json:"goal"`
	Family string `json:"family"`
}

// Join on the exact original prompt. Each correction must have one label,
// and no school example can be among the scored prompts.
func join(school, corrections []freeform.Lesson, labels []label) (map[string]string, error) {
	family := map[string]string{}
	for _, row := range labels {
		if row.Goal == "" || row.Family == "" || family[row.Goal] != "" {
			return nil, fmt.Errorf("missing or duplicate label for %q", row.Goal)
		}
		family[row.Goal] = row.Family
	}
	for _, row := range school {
		if family[row.Goal] != "" {
			return nil, fmt.Errorf("correction in school: %q", row.Goal)
		}
	}
	seen := map[string]bool{}
	for _, row := range corrections {
		if family[row.Goal] == "" || seen[row.Goal] {
			return nil, fmt.Errorf("unmatched or duplicate correction: %q", row.Goal)
		}
		seen[row.Goal] = true
	}
	if len(seen) != len(family) {
		return nil, fmt.Errorf("%d labels without corrections", len(family)-len(seen))
	}
	return family, nil
}

// Preserve teacher order across folds. Only the correction rows have labels.
func fold(all []freeform.Lesson, family map[string]string, goal string, wholeFamily bool) []freeform.Lesson {
	return slices.DeleteFunc(slices.Clone(all), func(row freeform.Lesson) bool {
		return row.Goal == goal || wholeFamily && family[row.Goal] == family[goal]
	})
}

type panel struct {
	school, otherFamilies, otherPrompts []scoring.Metrics
}

type summary struct {
	Prompts       int             `json:"prompts"`
	School        scoring.Metrics `json:"school_only"`
	OtherFamilies scoring.Metrics `json:"leave_one_family_out"`
	OtherPrompts  scoring.Metrics `json:"leave_one_prompt_out"`
}

func (p panel) pool() summary {
	return summary{len(p.school), scoring.Pool(p.school), scoring.Pool(p.otherFamilies), scoring.Pool(p.otherPrompts)}
}

func score(m *freeform.Model, row freeform.Lesson) scoring.Metrics {
	plan := must(m.Plan(row.Goal, row.Constraints))
	result, _ := scoring.Compare(freeform.Convert(plan), row.Tasks)
	return result
}

func must[T any](value T, err error) T {
	if err != nil {
		panic(err)
	}
	return value
}

func main() {
	school := must(training.Examples(false))
	all := must(training.Examples(true))
	if len(school) != 64 || len(all) != 64+44 {
		panic("expected 64 school lessons and 44 corrections")
	}
	corrections := all[len(school):]
	var labels []label
	for _, path := range []string{"../corrections/challenge.json", "../corrections/blind.json"} {
		var rows []label
		if err := json.Unmarshal(must(os.ReadFile(path)), &rows); err != nil {
			panic(err)
		}
		labels = append(labels, rows...)
	}
	family := must(join(school, corrections, labels))
	sizes := map[string]int{}
	for _, f := range family {
		sizes[f]++
	}
	if !maps.Equal(sizes, map[string]int{"compare": 8, "design": 8, "research": 8, "review": 8, "unrelated": 12}) {
		panic(fmt.Sprintf("unexpected family sizes: %v", sizes))
	}

	base := must(freeform.Train(school))
	models := map[string]*freeform.Model{}
	groups := map[string]*panel{}
	var pooled panel
	for _, row := range corrections {
		f := family[row.Goal]
		if models[f] == nil {
			models[f] = must(freeform.Train(fold(all, family, row.Goal, true)))
			groups[f] = &panel{}
		}
		single := must(freeform.Train(fold(all, family, row.Goal, false)))
		a, b, c := score(base, row), score(models[f], row), score(single, row)
		for _, p := range []*panel{&pooled, groups[f]} {
			p.school = append(p.school, a)
			p.otherFamilies = append(p.otherFamilies, b)
			p.otherPrompts = append(p.otherPrompts, c)
		}
	}
	byFamily := map[string]summary{}
	for f, p := range groups {
		byFamily[f] = p.pool()
	}
	_, across := scoring.Bootstrap(pooled.otherFamilies, pooled.school)
	_, within := scoring.Bootstrap(pooled.otherPrompts, pooled.otherFamilies)
	output := must(json.MarshalIndent(map[string]any{
		"scope":  "Post-hoc development diagnostic on training data only. Each prediction excludes its own correction.",
		"folds":  "All fits include 64 school lessons. Omit all 44 corrections, the target family, or the target prompt. The unrelated group is heterogeneous.",
		"pooled": pooled.pool(), "by_family": byFamily,
		"paired_score_delta_95": map[string]any{
			"method":                            "Descriptive paired prompt bootstrap conditional on fitted folds. Training sets overlap and family folds have fewer examples.",
			"leave_one_family_out_minus_school": across,
			"leave_one_prompt_out_minus_leave_one_family_out": within,
		},
	}, "", "  "))
	if err := os.WriteFile("evidence/families.json", append(output, '\n'), 0644); err != nil {
		panic(err)
	}
	fmt.Printf("%s\n", must(json.Marshal(pooled.pool())))
}
