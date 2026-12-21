package main

import (
	"crypto/sha256"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"math"
	"os"
	"testing"
)

func TestReplayTrainingAndPredictions(t *testing.T) {
	var prior []input
	var history struct{ Observations []row }
	read("../../coding/cases.json", &prior)
	read("../../coding/results.json", &history)
	features := map[string]rework.Features{}
	for _, c := range prior {
		features[c.ID] = rework.Extract(c.purpose())
	}
	training := fit(features, history.Observations)
	if len(features) != 50 || training.Samples != 100 || training.Revisions != 8 {
		t.Fatal("training population changed")
	}
	if rework.Version() != "690b95c9cfa0e9aa8831b08cc8cdd03dd7b3eb3fef452cc5dac114588b5ffe05" {
		t.Fatal("frozen model changed")
	}
	for name, want := range map[string]string{
		"cases":       "63a2e8883782eb0243f23137a05bd2f8b3fb7d57cbabcf9f3b2e99fc8967cb9f",
		"predictions": "cc557a8d03f18190caccb2ce4908c9e930ead8d002bdd0924f397f869c593ac8",
	} {
		raw, err := os.ReadFile("../" + name + ".json")
		if err != nil || fmt.Sprintf("%x", sha256.Sum256(raw)) != want {
			t.Fatal("held-out input changed", name, err)
		}
	}
	var cases []input
	var predictions []prediction
	read("../cases.json", &cases)
	read("../predictions.json", &predictions)
	if len(cases) != 50 || len(predictions) != 50 {
		t.Fatal("incomplete validation set")
	}
	flags := 0
	for i, c := range cases {
		if features[c.ID][0] != 0 {
			t.Fatal("case ID overlaps training", c.ID)
		}
		features[c.ID] = rework.Extract(c.purpose())
		bps, check := training.Score(c.purpose())
		frozen, decision := rework.Predict(c.purpose())
		p := predictions[i]
		if p.ID != c.ID || check != p.Flag || math.Abs(p.Risk*10000-float64(bps)) > 1e-6 || bps != frozen || check != decision {
			t.Fatalf("prediction drift %s", c.ID)
		}
		if check {
			flags++
		}
	}
	if flags != 17 {
		t.Fatal("flagged", flags)
	}
}
