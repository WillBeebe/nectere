package main

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/memory/experience/adaptive/analyze/paired"
)

func TestPublishedReport(t *testing.T) {
	load := func(name string) []byte {
		t.Helper()
		b, err := os.ReadFile("../" + name + ".json")
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	r, err := paired.Analyze(load("results"), load("cases"))
	if err != nil || !r.Adaptive || !r.PlanChecked {
		t.Fatal("missing paired evidence", err)
	}
	got, err := json.MarshalIndent(r, "", "  ")
	if err != nil || !bytes.Equal(got, bytes.TrimSpace(load("report"))) {
		t.Fatal("published summary differs", err)
	}
}
