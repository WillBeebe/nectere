package main

import (
	"fmt"
	"math"
	"slices"
	"testing"
)

func val[T any](x T) *T { return &x }
func TestCountSwap(t *testing.T) {
	for _, tc := range []struct {
		d    []int
		want float64
	}{
		{[]int{0, 0}, 1},
		{[]int{-1, 1}, 1},
		{[]int{-1, -1, 0, -1, -1}, 0.125},
		{[]int{1, 2}, 0.5},
	} {
		if got := countSwap(tc.d); got != tc.want {
			t.Fatalf("%v: got %v, want %v", tc.d, got, tc.want)
		}
	}
}
func synthetic() ([]observation, []prediction) {
	var rows []observation
	var forecasts []prediction
	for n := 1; n <= pairs; n++ {
		id := fmt.Sprintf("c%02d", n)
		forecasts = append(forecasts, prediction{id, val(.08), val(n <= 10)})
		for _, arm := range []string{"assist", "forecast"} {
			rows = append(rows, observation{Pair: n, Case: id, Arm: arm, Completed: val(true), FirstPass: val(true), Reworks: val(0), Wall: val(20.0)})
		}
	}
	return rows, forecasts
}

func testReport(t *testing.T, rows []observation, p []prediction) report {
	t.Helper()
	out, err := analyze(rows, p)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestAssignedAndTarget(t *testing.T) {
	rows, p := synthetic()
	for i := range rows {
		x := &rows[i]
		if x.Pair <= 4 && x.Arm == "forecast" {
			x.Reworks = val(2)
			x.FirstPass = val(false)
		}
		if x.Pair <= 4 && x.Arm == "assist" {
			x.Reworks = val(1)
			x.FirstPass = val(false)
			x.EffortRequests = 1
		}
	}
	slices.Reverse(rows)
	s := testReport(t, rows, p)
	e := s.Overall
	if !s.Complete || s.Unpaired != 0 || s.Flagged.Pairs != 10 || s.Batches[0].Flagged.Pairs != 10 || s.Batches[4].Overall.Pairs != 10 || !*e.TargetReached || *e.ReworkDifference != -.08 || *e.ReworkReductionPct != 50 || *e.McNemarP != 1 || *e.Forecast.FirstPassRate != .92 || *e.Assist.ReworksPerAssigned != .08 || e.Assist.EffortRequests != 4 || e.ReworkDifference95 == nil {
		t.Fatal(e)
	}
	// A cancellation is part of the denominator, even without a repair.
	rows[1].Completed = val(false)
	rows[1].FirstPass = val(false)
	s = testReport(t, rows, p)
	e = s.Overall
	if *e.TargetReached || e.Assist.Completed != 49 || e.Assist.FirstPass != 45 || *e.Assist.FirstPassRate != .9 || *e.CappedSecondsDifference != 71.6 {
		t.Fatal(e)
	}
}

func TestRiskAndDiscordance(t *testing.T) {
	rows, p := synthetic()
	for i, v := range []float64{.9, .2, .2, .1} {
		p[i].Risk = val(v)
		p[i].Flag = val(i == 0 || i == 2)
		if i < 2 {
			rows[i*2+1].Reworks = val(1)
			rows[i*2+1].FirstPass = val(false)
		}
	}
	r := testReport(t, rows[:8], p)
	a := r.Controls
	if a.N != 4 || *a.AUC != .875 || a.AUC95 == nil || *a.Precision != .5 || *a.Recall != .5 || *a.FalsePositiveRate != .5 || math.Abs(*a.Brier-.175) > 1e-9 || math.Abs(*a.FrozenBrier-.4264) > 1e-9 {
		t.Fatal(a)
	}
	if r.Overall.ForecastOnlyReworked != 2 || *r.Overall.McNemarP != .5 || mcnemar(0, 6) != .03125 || mcnemar(1, 5) != .21875 || r.Overall.TargetReached != nil {
		t.Fatal(r.Overall)
	}
}

func TestIncompleteAndNoPositiveControls(t *testing.T) {
	rows, p := synthetic()
	for i := range p {
		p[i].Flag = val(false)
	}
	s := testReport(t, rows[1:4], p)
	if s.Complete || s.Unpaired != 1 || s.Overall.Pairs != 1 || s.Controls.N != 2 || s.Controls.AUC != nil || s.Controls.Recall != nil || s.Controls.Precision != nil || s.Overall.ReworkDifference95 != nil || s.Flagged.Assist.FirstPassRate != nil || s.Overall.TargetReached != nil {
		t.Fatal(s)
	}
	s = testReport(t, rows, p)
	if *s.Overall.TargetReached || s.Overall.ReworkReductionPct != nil || s.Flagged.TargetReached != nil {
		t.Fatal(s)
	}
}

func TestRejectBadInputs(t *testing.T) {
	for name, mutate := range map[string]func([]observation, []prediction){
		"duplicate prediction": func(_ []observation, p []prediction) { p[1] = p[0] },
		"risk":                 func(_ []observation, p []prediction) { p[0].Risk = val(1.01) },
		"duplicate arm":        func(o []observation, _ []prediction) { o[0].Arm = o[1].Arm },
		"unmatched":            func(o []observation, _ []prediction) { o[0].Case = "c02" },
		"unknown":              func(o []observation, _ []prediction) { o[0].Case = "bad" },
		"missing count":        func(o []observation, _ []prediction) { o[0].Reworks = nil },
	} {
		rows, p := synthetic()
		mutate(rows, p)
		if _, err := analyze(rows, p); err == nil {
			t.Error("accepted", name)
		}
	}
}
