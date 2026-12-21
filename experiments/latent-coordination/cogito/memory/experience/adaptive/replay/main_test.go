package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/forgetting"
)

func TestEarlierGrades(t *testing.T) {
	var prior results
	read("../../rework/results.json", &prior)
	var expected map[string][]bool
	read("../seed.json", &expected)
	got := make(map[string][]bool)
	for _, r := range prior.Observations {
		if graded(r) {
			key := lane(r.ReworkDecision.Flag)
			got[key] = append(got[key], r.Reworks > 0)
		}
	}
	for _, name := range []string{"ordinary", "guarded"} {
		history := got[name]
		if len(history) < forgetting.Window || !slices.Equal(history[len(history)-forgetting.Window:], expected[name]) {
			t.Fatal("different seed", name)
		}
	}
}

func TestReceipts(t *testing.T) {
	var seed map[string][]bool
	var p []prediction
	var data results
	read("../seed.json", &seed)
	read("../predictions.json", &p)
	read("../results.json", &data)
	a, err := replay(seed, p, data.Observations)
	if err != nil || a.MatchedClaims != 100 || a.Pairs != 50 {
		t.Fatal(a, err)
	}
	got, err := json.MarshalIndent(a, "", "  ")
	want, e := os.ReadFile("../replay.json")
	if err != nil || e != nil || !bytes.Equal(got, bytes.TrimSpace(want)) {
		t.Fatal("archived replay differs", err, e)
	}
	// The end of a later wave cannot supply a forecast to the first pair.
	data.Observations[0].AdaptiveDecision.RiskPPM++
	if _, err = replay(seed, p, data.Observations); err == nil {
		t.Fatal("tampered forecast accepted")
	}
}

func TestFrozenPredictions(t *testing.T) {
	cmd := exec.Command("go", "run", "-mod=readonly", "../../rework/train", "predict", "../cases.json", "../../../../../../../internal/cogitamus/rework/weights.json")
	cmd.Env = append(os.Environ(), "GOPROXY=off", "CGO_ENABLED=0")
	got, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("regenerate predictions: %s %v", got, err)
	}
	want, e := os.ReadFile("../predictions.json")
	if e != nil || !bytes.Equal(got, want) {
		t.Fatal("predictions differ", e)
	}
}
