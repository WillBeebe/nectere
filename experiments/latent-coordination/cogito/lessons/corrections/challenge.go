package main

import (
	_ "embed"
	"encoding/json"
	"strings"

	cg "github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

//go:embed challenge.json
var panel []byte

//go:embed blind.json
var blind []byte

type probe struct {
	Family  string `json:"family"`
	Goal    string `json:"goal"`
	Step    string `json:"step"`
	Reason  string `json:"reason"`
	Shipped string `json:"shipped"`
	Added   string `json:"added"`
}

// Score the new assignment in isolation. Existing incidental mentions of
// measurements, review or validation are not new evidence contracts.
func challenge(panel []byte, lessons []cg.GraphLesson) []probe {
	var data []probe
	if err := json.Unmarshal(panel, &data); err != nil {
		panic(err)
	}
	var records []review
	if err := json.Unmarshal(reviews, &records); err != nil {
		panic(err)
	}
	allowed := map[string]bool{}
	for i, r := range records {
		if i%6 == 0 {
			label, d := addedStep(r.Goal, lessons)
			if d == cg.Applied {
				allowed[label] = true
			}
		}
	}
	for i, c := range data {
		label, d := addedStep(c.Goal, lessons)
		data[i].Shipped = label
		if d == cg.NoMatch {
			label = proposedEvidence(c.Goal, len(plan(c.Goal, "")), allowed)
		}
		data[i].Added = label
	}
	return data
}

func addedStep(goal string, lessons []cg.GraphLesson) (string, cg.LessonDecision) {
	before := plan(goal, "")
	after, d, err := cg.PlanWithLessons(goal, "", nil, lessons)
	if err != nil {
		panic(err)
	}
	seen := map[string]bool{}
	for _, t := range before {
		seen[t.Purpose] = true
	}
	added := "none"
	for _, t := range after {
		if seen[t.Purpose] {
			continue
		}
		added = "other"
		for key, brief := range map[string]string{"field": "Quantify observed performance in the field", "load": "Compare observed performance under matched loads", "incident": "Reconstruct reported incidents from trace evidence", "energy": "Check energy use against the available power budget"} {
			if strings.HasPrefix(t.Purpose, "Read only. "+brief+" for “") {
				added = key
			}
		}
	}

	return added, d
}
