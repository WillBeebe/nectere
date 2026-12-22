package main

import (
	"encoding/json"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"math"
	"testing"
)

func TestDecisionReceipts(t *testing.T) {
	var files struct{ Observations []json.RawMessage }
	var predictions []prediction
	if err := read("../predictions.json", &predictions); err != nil {
		t.Fatal(err)
	}
	if err := read("../results.json", &files); err != nil {
		t.Fatal(err)
	}
	if len(predictions) != pairs || len(files.Observations) != 2*pairs {
		t.Fatal("missing cases or observations")
	}
	var observations []observation
	for i, b := range files.Observations {
		var o struct {
			observation
			ReworkDecision struct {
				Version             string
				BasisPoints         int
				Flag, Check, Effort bool
			}
			Generations, SignedChecks, Lowered, Switches int
		}
		if err := json.Unmarshal(b, &o); err != nil {
			t.Fatal(err)
		}
		p, d := predictions[i/2], o.ReworkDecision
		if o.Completed == nil || o.Reworks == nil || p.Flag == nil || p.Risk == nil {
			t.Fatalf("missing outcome or prediction for %s", o.Case)
		}
		if o.Pair != i/2+1 || p.ID != o.Case || d.Version != rework.Version() || *p.Flag != d.Flag || math.Abs(float64(d.BasisPoints)/10000-*p.Risk) > 1e-10 {
			t.Fatalf("different live prediction for %s", o.Case)
		}
		if d.Check != (o.Arm == "assist" && d.Flag) || d.Effort && !d.Check || d.Effort != (o.EffortRequests == 1) || o.Lowered != 0 || o.Switches != 0 {
			t.Fatalf("unexpected exposure for %s %s", o.Case, o.Arm)
		}
		if o.SignedChecks == 0 || o.Generations != 1+*o.Reworks+o.InfraRetries || o.FailedTests > o.Generations || (*o.Completed && o.FailedTests > *o.Reworks) {
			t.Fatalf("inconsistent verification or rework for %s %s", o.Case, o.Arm)
		}
		observations = append(observations, o.observation)
	}
	actual, err := analyze(observations, predictions)
	if err != nil {
		t.Fatal(err)
	}
	var saved report
	if err := read("../report.json", &saved); err != nil {
		t.Fatal(err)
	}
	got, err := json.Marshal(actual)
	if err != nil {
		t.Fatal(err)
	}
	want, err := json.Marshal(saved)
	if err != nil {
		t.Fatal(err)
	}
	if !actual.Complete || string(got) != string(want) {
		t.Fatal("published summary differs from verified observations")
	}
}
