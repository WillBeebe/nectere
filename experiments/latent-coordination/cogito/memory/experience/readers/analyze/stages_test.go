package main

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/memory/experience/readers/evidence"
)

func TestStagesSeparateEarlierRework(t *testing.T) {
	b, _ := json.Marshal(cases())
	var rows []row
	if err := json.Unmarshal(b, &rows); err != nil {
		t.Fatal(err)
	}
	var details []evidence.Detail
	var probes []evidence.Probes
	for i, x := range rows {
		d := evidence.Detail{Dissent: []bool{false}, Arm: x.Arm, Pair: x.Pair, RepairSeconds: 4, FirstGradePassed: true}
		p := evidence.Probes{Arm: x.Arm, Pair: x.Pair, Primary: []bool{true}, Extended: []bool{true}}
		switch i {
		case 0:
			d.UpstreamRetries = 1
			*rows[i].Reworks = 1
			*rows[i].FirstPass = false
		case 1:
			d.RepairRetries = 1
			d.Dissent = []bool{true, false}
			d.RepairSeconds = 6
			*rows[i].Reworks = 1
			*rows[i].FirstPass = false
			p.Primary = append(p.Primary, true)
			p.Extended = []bool{false, true}
		}
		details = append(details, d)
		probes = append(probes, p)
	}
	s, err := stageReport(rows, details, probes)
	if err != nil {
		t.Fatal(err)
	}
	if s.New.UpstreamRetries != 1 || s.New.RepairRetries != 0 || s.Old.RepairRetries != 1 ||
		s.Old.WitnessOnly != 1 || s.Old.FirstExtendedPassed != 49 || s.Old.AcceptedExtendedPassed != 50 ||
		s.UnchangedAdvice.RepairSeconds.OldMinusNew != 2.0/25 || s.ChangedAdvice.RepairSeconds.Pairs != 25 {
		t.Fatalf("incorrect attribution %+v", s)
	}
	probes[1].Extended = nil
	if _, err := stageReport(rows, details, probes); err == nil {
		t.Fatal("lost grade accepted")
	}
}

func TestStudyReport(t *testing.T) {
	var d []evidence.Detail
	var q []evidence.Probes
	if err := readJSON("../details.json", &d); err != nil {
		t.Fatal(err)
	}
	if err := readJSON("../secondary.json", &q); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("../rows.json")
	if err != nil {
		t.Fatal(err)
	}
	r, err := evaluate(bytes.NewReader(raw), d, q)
	if err != nil {
		t.Fatal(err)
	}
	got, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile("../report.json")
	if err != nil {
		t.Fatal(err)
	}
	if !r.AllVerified || !bytes.Equal(got, bytes.TrimSpace(want)) {
		t.Fatal("signed handoffs or paired report changed")
	}
}
