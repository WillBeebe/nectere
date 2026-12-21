package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
)

func TestCLI_RequiresOutDir(t *testing.T) {
	for _, sub := range []string{"replay", "factorial", "power", "report"} {
		var out, errBuf bytes.Buffer
		code := run([]string{sub}, &out, &errBuf)
		if code == 0 {
			t.Fatalf("subcommand %s without -out must fail closed, got exit 0", sub)
		}
		if !strings.Contains(errBuf.String(), "-out") {
			t.Fatalf("subcommand %s stderr missing -out hint: %q", sub, errBuf.String())
		}
	}
}

func assertPublicHygiene(t *testing.T, label string, raw []byte) {
	t.Helper()
	text := string(raw)
	if contextelastic.ContainsRawPath(text) || contextelastic.ContainsEmail(text) || contextelastic.ContainsSecret(text) {
		t.Fatalf("hygiene violation (path/email/secret) in %s", label)
	}
	mCodePat := regexp.MustCompile(`\bM[0-9]{2,4}\b`)
	if loc := mCodePat.FindString(text); loc != "" {
		t.Fatalf("hygiene violation (M-code %q) in %s", loc, label)
	}
}

func TestCLI_AllSubcommandsEndToEnd(t *testing.T) {
	tmp := t.TempDir()

	// 1) replay
	replayDir := filepath.Join(tmp, "replay")
	var out, errBuf bytes.Buffer
	if code := run([]string{"replay", "-out", replayDir, "-mode", "shadow", "-arm", "A"}, &out, &errBuf); code != 0 {
		t.Fatalf("replay failed (%d): %s", code, errBuf.String())
	}
	for _, f := range []string{"replay_report.json", "replay_summary.md"} {
		raw, err := os.ReadFile(filepath.Join(replayDir, f))
		if err != nil || len(raw) == 0 {
			t.Fatalf("expected non-empty %s: %v", f, err)
		}
		assertPublicHygiene(t, f, raw)
	}

	// 1b) replay from explicit JSONL -in file
	fixtures, _ := contextelastic.BuildSyntheticFixturePanel(20261220, 1)
	jsonlPath := filepath.Join(tmp, "trace.jsonl")
	var jbuf bytes.Buffer
	for _, ev := range contextelastic.BuildReplayEventsForFixture(fixtures[0]) {
		line, err := json.Marshal(ev)
		if err != nil {
			t.Fatalf("marshal replay event: %v", err)
		}
		jbuf.Write(line)
		jbuf.WriteByte('\n')
	}
	if err := os.WriteFile(jsonlPath, jbuf.Bytes(), 0o644); err != nil {
		t.Fatalf("write jsonl: %v", err)
	}
	replayInDir := filepath.Join(tmp, "replay_in")
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"replay", "-out", replayInDir, "-in", jsonlPath, "-mode", "off", "-arm", "A"}, &out, &errBuf); code != 0 {
		t.Fatalf("replay -in failed (%d): %s", code, errBuf.String())
	}
	if _, err := os.Stat(filepath.Join(replayInDir, "replay_report.json")); err != nil {
		t.Fatalf("expected replay_report.json from -in run: %v", err)
	}

	// 2) factorial (with real in-process resident cogitamus .f32 specialists)
	factDir := filepath.Join(tmp, "factorial")
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"factorial", "-out", factDir, "-blocks", "1", "-bootstrap", "100", "-ablations=true", "-resident-specialists=true"}, &out, &errBuf); code != 0 {
		t.Fatalf("factorial failed (%d): %s", code, errBuf.String())
	}
	var factRep contextelastic.FactorialExperimentReport
	factBytes, err := os.ReadFile(filepath.Join(factDir, "factorial_report.json"))
	if err != nil {
		t.Fatalf("read factorial_report.json: %v", err)
	}
	if err := json.Unmarshal(factBytes, &factRep); err != nil {
		t.Fatalf("unmarshal factorial_report.json: %v", err)
	}
	if factRep.LiveProviderCalls != 0 || !factRep.SyntheticQualification {
		t.Fatalf("factorial output must record synthetic qualification and 0 live calls")
	}
	if len(factRep.Cells) != len(contextelastic.AllArmIDs()) {
		t.Fatalf("factorial cells = %d, want %d", len(factRep.Cells), len(contextelastic.AllArmIDs()))
	}
	for _, f := range []string{"manifest.json", "factorial_report.json", "scorecard.md"} {
		raw, err := os.ReadFile(filepath.Join(factDir, f))
		if err != nil || len(raw) == 0 {
			t.Fatalf("expected non-empty %s: %v", f, err)
		}
		assertPublicHygiene(t, f, raw)
	}

	// 3) power
	powDir := filepath.Join(tmp, "power")
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"power", "-out", powDir, "-sims", "300", "-target-power", "0.90"}, &out, &errBuf); code != 0 {
		t.Fatalf("power failed (%d): %s", code, errBuf.String())
	}
	powBytes, err := os.ReadFile(filepath.Join(powDir, "power_report.json"))
	if err != nil {
		t.Fatalf("read power_report.json: %v", err)
	}
	var powRes contextelastic.PowerAnalysisResult
	if err := json.Unmarshal(powBytes, &powRes); err != nil {
		t.Fatalf("unmarshal power_report.json: %v", err)
	}
	if powRes.AchievedJointPower < 0.90 || powRes.RequiredRootsPerArm <= 0 {
		t.Fatalf("unexpected power result: %+v", powRes)
	}
	assertPublicHygiene(t, "power_report.json", powBytes)

	// 4) report
	repDir := filepath.Join(tmp, "report")
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"report", "-out", repDir, "-in", filepath.Join(factDir, "factorial_report.json")}, &out, &errBuf); code != 0 {
		t.Fatalf("report failed (%d): %s", code, errBuf.String())
	}
	for _, f := range []string{"decision_report.json", "decision_report.md"} {
		raw, err := os.ReadFile(filepath.Join(repDir, f))
		if err != nil || len(raw) == 0 {
			t.Fatalf("expected non-empty %s: %v", f, err)
		}
		assertPublicHygiene(t, f, raw)
	}
}
