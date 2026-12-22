package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/reproduction"
	"github.com/WillBeebe/nexum/v3/nex"
	specwitness "github.com/WillBeebe/speculum/witness"
)

func TestCooperationReproduce(t *testing.T) {
	now := time.Now().UTC()
	a, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	b, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	ap, err := a.Public()
	if err != nil {
		t.Fatal(err)
	}
	bp, err := b.Public()
	if err != nil {
		t.Fatal(err)
	}
	pair := specwitness.Pair{Schema: "tessera/pair/v1", Owner: ap, Witness: bp}
	inputs := specwitness.Inputs{Source: strings.Repeat("a", 64), Recipe: strings.Repeat("b", 64)}
	req, err := specwitness.Issue(pair, inputs, a, now)
	if err != nil {
		t.Fatal(err)
	}
	policy := reproduction.Policy{Pair: pair, Inputs: inputs, Request: req, OwnerID: ap.ID(), WitnessID: bp.ID()}
	dir := t.TempDir()
	path := filepath.Join(dir, "policy.json")
	data, err := json.Marshal(policy)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := runCooperation("reproduce", []string{"--policy", path, "--dir", filepath.Join(dir, "staged")}, &out); err != nil {
		t.Fatal(err)
	}
	var report struct {
		Schema, Status string
		Result         reproduction.StageResult
	}
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.Schema != "agent-report/v1" || report.Status != "ok" || report.Result.ReproductionSHA256 == "" {
		t.Fatalf("report: %s", out.String())
	}
	if err := reproduction.CheckPolicy(filepath.Join(dir, "staged"), report.Result.ReproductionSHA256, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := runCooperation("reproduce", []string{"--policy", path, "--dir", ""}, &out); err == nil {
		t.Fatal("missing dir accepted")
	}
	if err := runCooperation("unknown", nil, &out); err == nil {
		t.Fatal("unknown command accepted")
	}
}
