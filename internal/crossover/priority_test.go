package crossover

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestPrioritiesMatchedCounts(t *testing.T) {
	// Swapping model and row order must not affect pairing. The second
	// model's target starts wrong, so its exact revision earns no pair.
	raw := `{"rows":[
{"model":"m2","subject":"target","scenario":"q","variant":"private","expected":"B","choice":"B","run":"r1"},
{"model":"m1","subject":"target","scenario":"q","variant":"base","expected":"A","choice":"A","run":"r2"},
{"model":"m2","subject":"target","scenario":"q","variant":"base","expected":"A","choice":"B","run":"r3"},
{"model":"m1","subject":"target","scenario":"q","variant":"private","expected":"B","choice":"B","run":"r4"},
{"model":"m1","subject":"target","scenario":"q","variant":"same","expected":"A","choice":"A","run":"r5"},
{"model":"m2","subject":"target","scenario":"q","variant":"same","expected":"A","choice":"-","run":"r6"},
{"model":"m1","subject":"control","scenario":"q","variant":"base","expected":"-","choice":"A","run":"r7"},
{"model":"m2","subject":"control","scenario":"q","variant":"base","expected":"-","choice":"-","run":"r8"},
{"model":"m1","subject":"control","scenario":"q","variant":"private","expected":"-","choice":"B","run":"r9"},
{"model":"m2","subject":"control","scenario":"q","variant":"private","expected":"-","choice":"A","run":"r10"},
{"model":"m1","subject":"control","scenario":"q","variant":"same","expected":"-","choice":"A","run":"r11"},
{"model":"m2","subject":"control","scenario":"q","variant":"same","expected":"-","choice":"-","run":"r12"}],
"models":["m1","m2"],"subjects":["control","target"],"variants":["private","base","same"],"scenarios":["q"]}`
	got, err := Priorities(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	want := PriorityCounts{Rows: 12, Targets: 6, Exact: 4, Controls: 6, Invalid: 3, Unchanged: 2, UnchangedBothCorrect: 1, Changed: 2, ChangedBothCorrect: 1, ControlPairs: 4, ControlValidPairs: 2, ControlFlips: 1}
	if got.Total != want || len(got.Variants) != 3 {
		t.Fatal(got)
	}
	if got.Variants[0].ChangedBothCorrect != 1 || got.Variants[0].Exact != 2 || got.Variants[0].ControlFlips != 1 ||
		got.Variants[1] != (PriorityCounts{Rows: 4, Targets: 2, Exact: 1, Invalid: 1, Controls: 2}) ||
		got.Variants[2].UnchangedBothCorrect != 1 || got.Variants[2].Invalid != 2 {
		t.Fatal(got.Variants)
	}
	out, _ := json.Marshal(got)
	for _, label := range []string{"private", "m1", "r12", `"target"`, `"q"`} {
		if strings.Contains(string(out), label) {
			t.Fatal("leaked label")
		}
	}
}

func TestPrioritiesRejectsInvalidPanel(t *testing.T) {
	const raw = `{"models":["m"],"subjects":["s"],"scenarios":["q"],"variants":["base","v"],"rows":[
{"model":"m","subject":"s","scenario":"q","variant":"base","expected":"A","choice":"-","run":"private"},
{"model":"m","subject":"s","scenario":"q","variant":"v","expected":"A","choice":"B","run":"other"}]}`
	if r, err := Priorities(strings.NewReader(raw)); err != nil || r.Total.Exact != 0 || r.Total.Unchanged != 1 || r.Total.UnchangedBothCorrect != 0 {
		t.Fatal(r, err)
	}
	for _, edit := range [][2]string{
		{`"v","expected"`, `"base","expected"`},
		{`"other"`, `"private"`},
		{`"scenario":"q"`, `"scenario":"x"`},
		{`"models":["m"]`, `"models":["m","m"]`},
		{`"models":["m"]`, `"models":["m","missing"]`},
		{`"models":["m"],`, `"models":["m"],"models":["m"],`},
		{`"models":["m"],`, ``},
		{`"subjects"`, `"Subjects"`},
		{`"scenarios":["q"]`, `"scenarios":null`},
		{`"base"`, `"none"`},
		{`"private"`, `" private"`},
		{`"private"`, `"bad\nlabel"`},
		{`"private"`, `"\ud800"`},
		{`"private"`, `"` + strings.Repeat("x", 257) + `"`},
		{`"private"`, `null`},
		{`"choice":"-"`, `"choice":"A","choice":"-"`},
		{`"choice":"-"`, `"Choice":"-"`},
		{`"choice":"-"`, `"choice":"C"`},
		{`"choice":"-",`, ``},
		{`"expected":"A"`, `"expected":"-"`},
		{`"expected":"A"`, `"expected":"X"`},
		{`"rows":`, `"extra":{},"rows":`},
		{`"run":"private"`, `"text":"secret","run":"private"`},
		{`"rows":[`, `"rows":[null,`},
		{`}]}`, `}]}` + " null"},
	} {
		bad := strings.Replace(raw, edit[0], edit[1], 1)
		if r, err := Priorities(strings.NewReader(bad)); err == nil || strings.Contains(err.Error(), "private") || r.Variants != nil || r.Total.Rows != 0 {
			t.Fatalf("accepted or leaked edit %q", edit[0])
		}
	}
}
