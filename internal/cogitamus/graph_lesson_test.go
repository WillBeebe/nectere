package cogitamus

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func correctionPair(t *testing.T, goal, action string) (before, after []PlanTask) {
	t.Helper()
	before, err := PlanWithConstraints(goal, "Local sources")
	if err != nil {
		t.Fatal(err)
	}
	n := len(before)
	check := PlanTask{Name: "teacher_private", Purpose: action, Acceptance: "Only for client-private", DependsOn: []string{before[0].Name}}
	end := before[n-1]
	end.DependsOn = append(slices.Clone(end.DependsOn), check.Name)
	after = append(slices.Clone(before[:n-1]), check, end)
	return
}

var lessonDirs = []string{"private-b", "private-a"}

func teachCorrection(t *testing.T, goal, action string) GraphLesson {
	t.Helper()
	before, after := correctionPair(t, goal, action)
	l, ok := MakeLesson(goal+action, goal, "Local sources", lessonDirs, CaptureDraft(before), after)
	if !ok {
		t.Fatal("rejected", goal)
	}
	return l
}

func TestCorrectionEvidence(t *testing.T) {
	const goal = "Research Orthis"
	a := teachCorrection(t, "Research Zelor", "Measure latency under peak loads")
	b := teachCorrection(t, "Research Dorell", "Measure latency under peak loads")
	c := teachCorrection(t, "Research Nyra", "Validate recovery after rollback")
	same := teachCorrection(t, "Research ZELOR!", "Measure latency under peak loads")
	repeated := b
	repeated.ID = a.ID
	base, _ := PlanWithConstraints(goal, "Local sources")
	run := func(want LessonDecision, ls ...GraphLesson) []PlanTask {
		t.Helper()
		got, d, err := PlanWithLessons(goal, "Local sources", []string{"private-a", "private-b"}, ls)
		if err != nil || d != want {
			t.Fatalf("want %s, got %s, %v", want, d, err)
		}
		if d != Applied && !reflect.DeepEqual(got, base) {
			t.Fatal("fallback changed the graph")
		}
		return got
	}
	run(NoMatch)
	run(Abstain, a)
	run(Abstain, a, a, repeated, same)
	run(Abstain, a, b, c)
	proposed := run(Applied, a, b)
	if len(proposed) != len(base)+1 || !strings.Contains(proposed[len(base)-1].Purpose, "matched loads") {
		t.Fatal(proposed)
	}
	for _, t1 := range proposed {
		if !strings.Contains(t1.Purpose, goal) || !strings.Contains(t1.Acceptance, "Local sources") {
			t.Fatal("missing current bindings", t1)
		}
	}
	data, _ := json.Marshal([]any{a, b, proposed})
	for _, private := range []string{"Zelor", "Dorell", "private", "Measure latency"} {
		if strings.Contains(string(data), private) {
			t.Fatal("copied private source text: ", private)
		}
	}
	if _, ok := MakeLesson("self", goal, "Local sources", lessonDirs, proposed, proposed); ok {
		t.Fatal("learned from self")
	}
	restated := slices.Clone(proposed)
	restated[len(restated)-2].Acceptance = "Use a finer reporting interval"
	if _, ok := MakeLesson("rephrased", goal, "Local sources", lessonDirs, CaptureDraft(proposed), restated); ok {
		t.Fatal("relearned the planner's own structure")
	}
	for _, negation := range []string{"Do not measure latency under peak loads", "Avoid measuring latency", "Don't measure latency", "Never measure latency"} {
		prev, patched := correctionPair(t, goal, negation)
		if _, ok := MakeLesson("negative", goal, "Local sources", lessonDirs, prev, patched); ok {
			t.Fatalf("negated correction: %q", negation)
		}
	}
	undo, ok := MakeLesson("undo", goal, "Local sources", lessonDirs, proposed, base)
	if !ok || !undo.Edit.Veto {
		t.Fatal("could not retract")
	}
	run(Abstain, a, b, undo)
	for _, q := range []string{"Research", "Research Orthis without measurement", "Research Orthis excluding loads", "Research Orthis omitting tests", "Research Orthis avoiding benchmarks", "Research Orthis don’t measure latency", "Research Orthis then write a report", "Research two options for Orthis", "Use 6 workers to research Orthis", "Compare Orthis and Opal", "Research Orthis 2025"} {
		plan, d, err := PlanWithLessons(q, "Local sources", lessonDirs, []GraphLesson{a, b})
		plain, _ := PlanWithConstraints(q, "Local sources")
		if err != nil || d == Applied || !reflect.DeepEqual(plan, plain) {
			t.Fatalf("crossed intent: %q", q)
		}
	}
	for _, pair := range []struct {
		limits string
		dirs   []string
	}{{"", lessonDirs}, {"Local sources", nil}, {"Local sources", []string{"private-b"}}} {
		if _, d, _ := PlanWithLessons(goal, pair.limits, pair.dirs, []GraphLesson{a, b}); d != NoMatch {
			t.Fatal("crossed context")
		}
	}
}

func TestCorrectionIntegrity(t *testing.T) {
	const goal = "Research Orthis"
	before, after := correctionPair(t, goal, "Measure latency")
	learn := func(final []PlanTask) (GraphLesson, bool) {
		return MakeLesson("swarm", goal, "Local sources", nil, before, final)
	}
	good, ok := learn(after)
	if !ok {
		t.Fatal("valid edit")
	}
	slices.Reverse(after)
	if reversed, ok := learn(after); !ok || reversed != good {
		t.Fatal("sensitive to declaration order")
	}
	for _, mutate := range []func(*GraphLesson){
		func(l *GraphLesson) { l.ID = "raw" },
		func(l *GraphLesson) { l.Edit.Nodes[0].Inputs = 1 },
		func(l *GraphLesson) { l.Edit.Nodes[0].Action = "write" },
		func(l *GraphLesson) { l.Edit.Nodes[1].Source = 1 },
		func(l *GraphLesson) { l.Edit.Nodes[l.Edit.Count].Source = 1 },
		func(l *GraphLesson) { l.Edit.Nodes[l.Edit.Count-2].Action = "new-untrusted-contract" },
		func(l *GraphLesson) { l.Edit.Count = 27 },
		func(l *GraphLesson) { l.Edit.Nodes[l.Edit.Count-1].Inputs = 0 },
	} {
		bad := good
		mutate(&bad)
		if bad.Valid() {
			t.Fatal("invalid transfer candidate accepted", bad.Edit)
		}
	}
	for _, deps := range [][]string{{"absent"}, {after[0].Name}, {after[1].Name, after[1].Name}} {
		broken := slices.Clone(after)
		broken[0].DependsOn = deps
		if _, ok := learn(broken); ok {
			t.Fatal("invalid deps", deps)
		}
	}
	if _, ok := learn(after[:len(after)-1]); ok {
		t.Fatal("silently dropped base task")
	}
}

func TestCorrectionRewireAndSideBranch(t *testing.T) {
	const goal = "Research Nyra"
	before, after := correctionPair(t, goal, "Measure latency")
	learn := func(final []PlanTask) GraphLesson {
		t.Helper()
		l, ok := MakeLesson("s", goal, "Local sources", nil, before, final)
		if !ok {
			t.Fatal("rejected valid graph")
		}
		return l
	}
	detached := append(slices.Clone(before), after[len(after)-2])
	e := learn(detached).Edit
	if e.Nodes[e.Count-1].Action != "synthesize" {
		t.Fatal("no reconciliation")
	}
	changed := slices.Clone(before)
	changed[2].DependsOn = []string{changed[1].Name}
	e = learn(changed).Edit
	if e.Veto || e.Nodes[2].Inputs != 2 {
		t.Fatal("missed direct edge change")
	}
}
