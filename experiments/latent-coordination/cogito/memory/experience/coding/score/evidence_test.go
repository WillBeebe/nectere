package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"testing"
)

// Replay the publication using the anonymous records alone. This check
// doesn't start a daemon, spend model quota or execute a submission.
func TestPublishedTrial(t *testing.T) {
	raw, err := os.ReadFile("../cases.json")
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprintf("%x", sha256.Sum256(raw)) != "10ce60d7d0c220e11dd4b15c204c2cfb598662cf3b647a49226e26b5408dd56b" {
		t.Fatal("case selection changed")
	}
	var cases []struct{ ID string }
	if err := json.Unmarshal(raw, &cases); err != nil || len(cases) != 50 {
		t.Fatal("wrong case count", err)
	}
	var report struct {
		Observations                             []obs
		Batches                                  []summaryPair
		Overall, AfterSetupWave, AfterSetupBatch summaryPair
		WithoutLastWave, MiddleWaves             summaryPair
	}
	read("../results.json", &report)
	rows := report.Observations
	if len(rows) != 100 || len(report.Batches) != 5 {
		t.Fatal("incomplete trial")
	}
	seen := make(map[string]bool)
	for i, c := range cases {
		if c.ID == "" || seen[c.ID] {
			t.Fatal("duplicate case", i)
		}
		seen[c.ID] = true
		for _, o := range rows[2*i : 2*i+2] {
			if o.Pair != i+1 || o.Case != c.ID || o.Wall <= 0 {
				t.Fatal("inconsistent provenance", i)
			}
			if !o.Completed {
				continue
			}
			if o.SignedChecks < 1 || o.FirstPass != (o.Generations == 1) || o.FirstReport <= 0 || o.Worker < o.FirstReport-1 || o.Worker+o.Review > o.Wall+1 {
				t.Fatal("inconsistent completion", i)
			}
			class := 0
			if o.Worker >= 60 {
				class++
			}
			if o.Worker >= 300 {
				class++
			}
			if math.Abs(brier(o.Predicted, class)-o.RollingBrier) > 1e-9 || math.Abs(brier(rows[0].Predicted, class)-o.FrozenBrier) > 1e-9 {
				t.Fatal("forecast drift", i)
			}
		}
	}
	for i, s := range report.Batches {
		if paired(rows[20*i:20*i+20]) != s {
			t.Fatal("block changed", i)
		}
	}
	if paired(rows) != report.Overall || paired(rows[10:]) != report.AfterSetupWave || paired(rows[20:]) != report.AfterSetupBatch {
		t.Fatal("unreproducible estimate")
	}
	if paired(rows[:90]) != report.WithoutLastWave || paired(rows[10:90]) != report.MiddleWaves {
		t.Fatal("unreproducible sensitivity analysis")
	}
}
