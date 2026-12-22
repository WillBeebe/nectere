package main

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
)

func TestExpMemoriaTrial(t *testing.T) {
	dir := t.TempDir()
	s := experience.NewStore(filepath.Join(dir, "memoria", experience.Room))
	start := time.Now().Add(-2 * time.Hour)
	for i, id := range []string{"private-first", "private-second"} {
		if _, err := s.Assign(id, start, 24, false); err != nil {
			t.Fatal(err)
		}
		if err := s.Record(id, id, experience.Outcome{Finished: start.Add(time.Duration(2-i) * time.Minute), Completed: true, Tasks: 1, Reworks: 1 - i}); err != nil {
			t.Fatal(err)
		}
	}
	var buf bytes.Buffer
	if err := runExp([]string{"memoria-trial", "--data-dir", dir}, &buf, jevDeps{}); err != nil {
		t.Fatal(err)
	}
	var r experience.TrialReport
	if err := json.Unmarshal(buf.Bytes(), &r); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), "private") || strings.Contains(buf.String(), dir) ||
		r.Overall.CappedSeconds == nil || *r.Overall.CappedSeconds.ReductionPct != 50 ||
		r.Overall.ReworksPerRoot == nil || *r.Overall.ReworksPerRoot.ReductionPct != 100 {
		t.Fatalf("bad trial report: %+v", r)
	}
}

func TestExpMemoriaOffline(t *testing.T) {
	const pin = "7cd14ecc0c8ea67696f491fdfcd4a08654ec0b91e50cb087bff6e51477417dbf"
	args := []string{"memoria", "--dir", "../../internal/cogitamus/memoria/testdata", "--room", "test", "--history", "AABC"}
	var buf bytes.Buffer
	if err := runExp(append(args, "--version", pin), &buf, jevDeps{}); err != nil {
		t.Fatal(err)
	}
	var got struct {
		Group, Version, Prediction string
		Evidence                   int
		Counts                     [3]int
	}
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Group != "test" || got.Version != pin || got.Prediction != "C" || got.Evidence != 12 || got.Counts != [3]int{0, 0, 12} {
		t.Fatal(got)
	}
	for _, tail := range [][]string{nil, {"--version", "current"}, {"--version", pin, "--history", "B"}, {"--version", pin, "--history", "DAB"}, {"--version", pin, "--history", "ABCABCA"}, {"--version", strings.Repeat("0", 64)}} {
		buf.Reset()
		if err := runExp(append(args, tail...), &buf, jevDeps{}); err == nil || buf.Len() != 0 {
			t.Fatalf("accepted invalid args %v", tail)
		}
	}
}
