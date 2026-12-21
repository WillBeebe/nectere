// Command corrections replays fixed coordinator reviews against the local
// planner. It touches neither a live swarm nor its persistent lesson store.
package main

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"

	cg "github.com/WillBeebe/nectere/v2/internal/cogitamus"
)

//go:embed reviews.json
var reviews []byte

type review struct {
	Goal       string `json:"goal"`
	Role       string `json:"role"`
	Purpose    string `json:"purpose"`
	Acceptance string `json:"acceptance"`
	Inputs     []int  `json:"inputs"`
	Consumer   int    `json:"consumer"`
}

type trial struct {
	Goal        string            `json:"goal"`
	Constraints string            `json:"constraints"`
	Kind        string            `json:"kind"`
	Before      []cg.PlanTask     `json:"before"`
	After       []cg.PlanTask     `json:"after"`
	Teacher     []cg.PlanTask     `json:"teacher"`
	Decision    cg.LessonDecision `json:"decision"`
	BeforeExact bool              `json:"before_exact"`
	AfterExact  bool              `json:"after_exact"`
}
type report struct {
	Blind     []probe `json:"blind"`
	Challenge []probe `json:"challenge"`
	Train     int     `json:"train"`
	HeldOut   int     `json:"heldout"`
	Cases     []trial `json:"cases"`
}

func plan(goal, limits string) []cg.PlanTask {
	tasks, err := cg.PlanWithConstraints(goal, limits)
	if err != nil {
		panic(err)
	}
	return tasks
}

// Each review refers to the original draft by one-based position. Keep
// the independent reviewer's choice of role separate from the local model.
func (r review) apply(before []cg.PlanTask) []cg.PlanTask {
	if r.Role == "" {
		return before
	}
	added := cg.PlanTask{Name: "reference_" + r.Role, Purpose: r.Purpose, Acceptance: r.Acceptance}
	for _, idx := range r.Inputs {
		if idx < 1 || idx >= r.Consumer {
			panic("invalid reference input")
		}
		added.DependsOn = append(added.DependsOn, before[idx-1].Name)
	}
	i := r.Consumer - 1
	teacher := slices.Insert(slices.Clone(before), i, added)
	teacher[i+1].DependsOn = append(slices.Clone(teacher[i+1].DependsOn), added.Name)
	return teacher
}

// Score the ordered role sequence and every direct prerequisite by index.
// IDs, prerequisite order, purpose and acceptance text carry no credit.
func signature(tasks []cg.PlanTask) string {
	pos := map[string]int{}
	var rows []string
	for i, t := range tasks {
		args := []int{}
		for _, dep := range t.DependsOn {
			if pos[dep] == 0 {
				panic("not a topological order")
			}
			args = append(args, pos[dep])
		}
		slices.Sort(args)
		rows = append(rows, fmt.Sprint(t.Name[strings.LastIndexByte(t.Name, '_')+1:], args))
		pos[t.Name] = i + 1
	}
	return strings.Join(rows, "/")
}

func replay() report {
	var records []review
	if err := json.Unmarshal(reviews, &records); err != nil {
		panic(err)
	}
	var lessons []cg.GraphLesson
	learn := func(r review, workspace ...string) {
		before := plan(r.Goal, "")
		l, ok := cg.MakeLesson(r.Goal, r.Goal, "", workspace, before, r.apply(before))
		if !ok {
			panic("rejected lesson " + r.Goal)
		}
		lessons = append(lessons, l)
	}
	for i, r := range records {
		if i%6 < 2 {
			learn(r)
		}
	}
	// These two authored, contradictory demonstrations are separate controls.
	learn(review{"Research Nacre", "measure", "Measure latency", "Determine the median", nil, 4}, "conflicting team")
	learn(review{"Research Sable", "validate", "Validate the assumptions", "Find a counterexample", nil, 4}, "conflicting team")
	out := report{Train: len(lessons), Challenge: challenge(panel, lessons), Blind: challenge(blind, lessons)}
	test := func(kind, limits string, r review) {
		before := plan(r.Goal, limits)
		var workspace []string
		if kind == "conflict" {
			workspace = []string{"conflicting team"}
		}
		after, d, err := cg.PlanWithLessons(r.Goal, limits, workspace, lessons)
		if err != nil {
			panic(err)
		}
		teacher := r.apply(before)
		gold := signature(teacher)
		out.Cases = append(out.Cases, trial{r.Goal, limits, kind, before, after, teacher, d, signature(before) == gold, signature(after) == gold})
	}
	for i, r := range records {
		if i%6 >= 2 {
			test("transfer", "", r)
		}
	}
	for _, r := range []review{{Goal: "Compare Pavo and Helix without load tests"}, {Goal: "Review the Violet queue then explain its risks"}, {Goal: "Design a desert recorder"}, {Goal: "Use three workers to research thermal storage"}} {
		limits := ""
		if r.Goal == "Design a desert recorder" {
			limits = "Restrict the review to microphone placement"
		}
		test("changed", limits, r)
	}
	for _, g := range []string{"Research Fennel", "Research Rill"} {
		test("conflict", "", review{Goal: g})
	}
	for _, g := range []string{"Explain lunar tides", "Benchmark inventory reconciliation", "Draft an exhibition guide", "Diagnose image drift"} {
		test("cold", "", review{Goal: g})
	}
	out.HeldOut = len(out.Cases)
	return out
}

func main() {
	out := replay()
	for _, c := range out.Cases {
		fmt.Printf("%-9s %-10s %t -> %t  %s\n", c.Kind, c.Decision, c.BeforeExact, c.AfterExact, c.Goal)
	}
	raw, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		panic(err)
	}
	if err := os.WriteFile("results.json", append(raw, '\n'), 0644); err != nil {
		panic(err)
	}
}
