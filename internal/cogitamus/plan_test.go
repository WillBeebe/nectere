package cogitamus

import (
	"fmt"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestPlanInference(t *testing.T) {
	// Phrases and objects absent from the lessons. Keep scope, intent and
	// edge prediction separate from the correctness of the signed host path.
	for _, tc := range []struct {
		goal  string
		graph string
	}{
		{"Please prototype a frost alarm for a vineyard", "survey validate design(1,2)"},
		{"Compare monorails and gondolas", "scope survey(1) survey(1) compare(2,3) synthesize(4)"},
		{"Reproduce intermittent subtitle jitter and fix the timestamp drift", "diagnose repair(1)"},
		{"Inspect the timetable and measure station occupancy", "survey measure synthesize(1,2)"},
		{"Inspect the timetable and measure its readability", "survey measure(1)"},
		{"Inspect the timetable and in parallel design a map", "survey design synthesize(1,2)"},
		{"Measure the tides and inspect the rigging, then rank moorings", "measure survey compare(1,2)"},
		{"Collect traces then design a remedy and test it", "survey design(1) validate(2)"},
		{"Measure the tides then inspect buoys and collect samples, then summarize results", "measure survey(1) survey(1) synthesize(2,3)"},
		{"Audit 3.14/alpha.go; inspect X.Y; summarize findings", "survey survey synthesize(1,2)"},
		{"Fix the port 2222 timeout", "scope survey(1) measure(1) validate(1) diagnose(2,3,4) repair(5)"},
		{"Review “collect parts then deploy”, then draft a memo", "validate explain(1)"},
		{"今朝の空を彩る鳥の歌", "scope synthesize(1)"},
	} {
		t.Run(tc.goal, func(t *testing.T) {
			t.Parallel()
			tasks, err := Plan(tc.goal)
			if err != nil {
				t.Fatal(err)
			}
			var result []string
			for _, task := range tasks {
				role := task.Name[6:]
				var deps []string
				for _, name := range task.DependsOn {
					deps = append(deps, strings.TrimPrefix(name[3:5], "0"))
				}
				if len(deps) > 0 {
					role += "(" + strings.Join(deps, ",") + ")"
				}
				result = append(result, role)
			}
			if got := strings.Join(result, " "); got != tc.graph {
				t.Fatalf("graph %q, want %q\n%+v", got, tc.graph, tasks)
			}
		})
	}
}

var planName = regexp.MustCompile("^cg_[0-9]{2}_[a-z]+$")

func checkPlan(t *testing.T, goal string) {
	t.Helper()
	tasks, err := Plan(goal)
	if err != nil {
		if tasks != nil {
			t.Fatal("partial plan returned on error")
		}
		return
	}
	again, err := Plan(goal)
	if err != nil || !reflect.DeepEqual(tasks, again) {
		t.Fatal("unstable plan")
	}
	if len(tasks) < 2 || len(tasks) > 12 {
		t.Fatalf("size %d", len(tasks))
	}
	seen := map[string]bool{}
	leaves := map[string]bool{}
	for _, task := range tasks {
		if seen[task.Name] || !planName.MatchString(task.Name) || task.Acceptance == "" ||
			len(task.Purpose) >= 230 || !utf8.ValidString(task.Purpose) || !strings.HasPrefix(task.Purpose, "Read only.") {
			t.Fatalf("invalid task %q", task.Name)
		}
		for i, name := range task.DependsOn {
			if !seen[name] || slices.Contains(task.DependsOn[:i], name) {
				t.Fatalf("invalid dependency %q", name)
			}
			delete(leaves, name)
		}
		seen[task.Name] = true
		leaves[task.Name] = true
	}
	if len(leaves) != 1 {
		t.Fatalf("unconnected graph %v", leaves)
	}
}

func TestPlanBounds(t *testing.T) {
	for _, goal := range []string{"", " \r\n\t", "\x00", "\xff", strings.Repeat("x", 4097)} {
		if tasks, err := Plan(goal); err == nil || tasks != nil {
			t.Fatalf("accepted invalid %d-byte goal", len(goal))
		}
	}
	for _, tc := range []struct{ goal, first string }{
		{strings.Repeat("🎼", 1024), "🎼…"},
		{strings.Repeat("inspect boxes and ", 100) + "design a cart", "inspect boxes"},
		{"Inspect apples and pears   and apples and pears, then write a note", "Inspect apples and pears and apples and pears"},
		{"Design and test a sensor", "Design and test a sensor"},
	} {
		if tasks, err := Plan(tc.goal); err != nil || len(tasks) == 0 || !strings.Contains(tasks[0].Purpose, tc.first) {
			t.Fatalf("lost subject %v: %v", tasks, err)
		}
		checkPlan(t, tc.goal)
	}
}

func TestPlanWithComputeBudget(t *testing.T) {
	base, err := PlanWithConstraints("Design an offline field recorder for bird calls", "Support battery loss")
	if err != nil {
		t.Fatal(err)
	}
	expanded, err := PlanWithComputeBudget("Design an offline field recorder for bird calls", "Support battery loss", 8)
	if err != nil {
		t.Fatal(err)
	}
	if len(expanded) <= len(base) || len(expanded) > 12 {
		t.Fatalf("expected expanded plan between %d and 12 tasks, got %d", len(base)+1, len(expanded))
	}
	roots := 0
	seen := map[string]bool{}
	leaves := map[string]bool{}
	for _, task := range expanded {
		if seen[task.Name] || !planName.MatchString(task.Name) || task.Acceptance == "" ||
			len(task.Purpose) >= 230 || !utf8.ValidString(task.Purpose) || !strings.HasPrefix(task.Purpose, "Read only.") {
			t.Fatalf("invalid expanded task %+v", task)
		}
		if len(task.DependsOn) == 0 {
			roots++
		}
		for i, dep := range task.DependsOn {
			if !seen[dep] || slices.Contains(task.DependsOn[:i], dep) {
				t.Fatalf("invalid dependency %q on %q", dep, task.Name)
			}
			delete(leaves, dep)
		}
		seen[task.Name] = true
		leaves[task.Name] = true
	}
	if roots < 8 {
		t.Fatalf("expected >=8 parallel root tasks, got %d", roots)
	}
	if len(leaves) != 1 {
		t.Fatalf("expected connected DAG with 1 terminal leaf, got %v", leaves)
	}

	// Unscoped research must still ask for clarification without synthetic fan-out.
	unscoped, err := PlanWithComputeBudget("do research", "", 8)
	if err != nil {
		t.Fatal(err)
	}
	baseUnscoped, err := PlanWithConstraints("do research", "")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(unscoped, baseUnscoped) {
		t.Fatalf("unscoped research should not expand: got %+v want %+v", unscoped, baseUnscoped)
	}
}

func FuzzPlan(f *testing.F) {
	for _, goal := range []string{"measure fog and fog", "inspect \"sample and explain\" then compare options", "🫖 ;;; tea", "資料", strings.Repeat("and then ", 220), "verify it\n\n", "invalid\xff"} {
		f.Add(goal)
	}
	f.Fuzz(checkPlan)
}

func BenchmarkPlan(b *testing.B) {
	for i, goal := range []string{"Design a weekly transit pass", "Inspect stations and measure utilization, then compare costs and summarize findings", strings.Repeat("inspect and then ", 240)} {
		b.Run(fmt.Sprint(i), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := Plan(goal); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
