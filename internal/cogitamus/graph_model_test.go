package cogitamus

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestGraphResearchBudget(t *testing.T) {
	for _, tc := range []struct {
		goal  string
		roots int
	}{
		{"Use ten workers for research on tidal power", 10},
		{"Please use 3 agents to research sleep quality", 3},
		{"Use 7 workers for research on load forecasting then summarize results", 7},
		{"Ask 99 researchers to investigate shoreline retreat", 11},
	} {
		checkPlan(t, tc.goal)
		tasks, err := Plan(tc.goal)
		if err != nil || len(tasks) != tc.roots+1 {
			t.Fatalf("%q: %d tasks, %v", tc.goal, len(tasks), err)
		}
		last := tasks[tc.roots]
		seen := map[string]bool{}
		for _, task := range tasks[:tc.roots] {
			if len(task.DependsOn) != 0 || seen[task.Acceptance] || !slices.Contains(last.DependsOn, task.Name) {
				t.Fatalf("redundant or disconnected assignment: %+v", task)
			}
			seen[task.Acceptance] = true
		}
	}
	for _, goal := range []string{"Use ten workers for research", "Use a local team for research", "Research"} {
		tasks, err := Plan(goal)
		if err != nil || len(tasks) != 2 || !strings.Contains(tasks[1].Acceptance, "clarification") {
			t.Fatalf("missing topic: %v %v", tasks, err)
		}
	}
	for _, goal := range []string{"Use 10 minutes to research rainfall", "Review 10 studies on wind power", "Use 7 papers for research on reliability"} {
		if ctx := interpret(goal, survey); ctx.team != 0 {
			t.Fatalf("number treated as agents: %+v", ctx)
		}
	}
}

func TestGraphActionsAndConstraints(t *testing.T) {
	for _, tc := range []struct {
		goal     string
		includes []string
	}{
		{"Design a migration from XML to JSON without downtime", []string{"transition", "coexistence", "rollback"}},
		{"Compare rail and air for freight", []string{"rail —", "air —", "Rank viable options"}},
		{"Review the queue for correctness, duplicate deliveries and retries", []string{"correctness —", "duplicate deliveries —", "retries —"}},
		{"Summarize how the assembler works", []string{"representative example", "explanation"}},
	} {
		checkPlan(t, tc.goal)
		tasks, err := PlanWithConstraints(tc.goal, "Keep records local")
		if err != nil {
			t.Fatal(err)
		}
		for _, wanted := range tc.includes {
			if !slices.ContainsFunc(tasks, func(task PlanTask) bool { return strings.Contains(task.Purpose, wanted) }) {
				t.Fatalf("missing %q: %v", wanted, tasks)
			}
		}
		for _, task := range tasks {
			if !strings.Contains(task.Acceptance, "Keep records local") || len(task.Acceptance) >= 230 {
				t.Errorf("%+v", task)
			}
		}
	}
	if _, err := PlanWithConstraints("Check traffic", "\xff"); err == nil {
		t.Error("invalid UTF-8 accepted")
	}
	tasks, err := PlanWithConstraints("Compare e-bikes and scooters", strings.Repeat("⏰", 100))
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range tasks {
		if !utf8.ValidString(task.Acceptance) || len(task.Acceptance) >= 230 {
			t.Errorf("unbounded %q", task.Acceptance)
		}
	}
}

func TestGraphModelConditionsOnText(t *testing.T) {
	n := graphDecoder()
	// Hold the role prior constant. The learned decoder must
	// still distinguish evidence, design and operational work.
	shapes := map[string]bool{}
	for _, topic := range []string{"migration", "offline", "research", "design", "latency", "explain", "incident", "review"} {
		actions := n.decode(graphContext{role: scope, topic: topic}, "")
		shapes[fmt.Sprint(actions)] = true
	}
	if len(shapes) < 6 {
		t.Fatalf("collapsed graph repertoire: %v", shapes)
	}
	for _, goal := range []string{"Inspect ballast and measure pressure and compare them", "Inspect apples and inspect pears and compare results"} {
		tasks, err := Plan(goal)
		if err != nil || len(tasks) != 3 || len(tasks[2].DependsOn) != 2 {
			t.Fatalf("missing collective inputs: %v %v", tasks, err)
		}
	}
}
