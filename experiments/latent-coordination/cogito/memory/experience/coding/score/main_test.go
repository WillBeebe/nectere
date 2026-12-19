package main

import (
	"math"
	"testing"
)

func TestPairOrderingAndCancelledRoots(t *testing.T) {
	rows := []obs{
		{Arm: "assist", Case: "one", Completed: true, Wall: 20, Worker: 9, Reworks: 1},
		{Arm: "forecast", Case: "one", Completed: true, Wall: 25, Worker: 12},
		{Arm: "forecast", Case: "two", Completed: true, Wall: 35, Worker: 15},
		{Arm: "assist", Case: "two", Wall: 1},
	}
	s := paired(rows)
	if s.Matched != 1 || s.Wins != 1 || s.Assist.N != 2 || s.Assist.Completed != 1 || s.Assist.Reworks != 1 || s.Forecast.MedianSeconds != 30 || s.ReductionPct != 20 || s.WorkerReductionPct != 25 || s.CappedDifferenceSeconds != 1780 {
		t.Fatalf("%+v", s)
	}
	if capped(obs{Completed: true, Wall: 4000}) != 3600 {
		t.Fatal("missing observation horizon")
	}
}
func TestUnequalPinsFail(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("accepted mismatched input")
		}
	}()
	paired([]obs{{Arm: "forecast", Case: "one", Prior: 12}, {Arm: "assist", Case: "one", Prior: 24}})
}
func TestForecastScore(t *testing.T) {
	p := [3]float64{0.8, 0.1, 0.1}
	if math.Abs(brier(p, 0)-0.06) > 1e-9 || math.Abs(brier(p, 1)-1.46) > 1e-9 {
		t.Fatal("incorrect multiclass score")
	}
}
