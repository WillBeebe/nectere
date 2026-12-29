package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
)

func seedCLIDurationUpTrial(t *testing.T, dataDir, protoID string, pairs int, frozenAt time.Time) experience.ProtocolState {
	t.Helper()
	store := experience.NewStore(filepath.Join(dataDir, "memoria", experience.Room))
	spec := experience.ProtocolSpec{
		ProtocolID:         protoID,
		PolicyDigest:       "policy-cli-test",
		BinaryCohort:       "2.6.2+clitest01",
		HostCohort:         "test-host",
		ModelCatalogDigest: "catalog-cli-test",
		StarterMode:        "off",
		StarterDisabled:    true,
		ExperimentSeed:     protoID,
		HorizonSeconds:     experience.TrialEvalDefaultHorizonSeconds,
		TargetSampleSize:   pairs * 2,
		RolloutScope:       "resident_live_roots",
	}
	st, _, _, err := store.EnsureProtocol(spec, experience.StarterOptions{DisableStarter: true}, frozenAt)
	if err != nil {
		t.Fatalf("EnsureProtocol: %v", err)
	}
	start := frozenAt.Add(time.Minute)
	for i := range pairs {
		ts := start.Add(time.Duration(i) * time.Second)
		r1 := fmt.Sprintf("cli-secret-root-%03d-a", i)
		r2 := fmt.Sprintf("cli-secret-root-%03d-b", i)
		a1, err := store.AssignForProtocol(protoID, r1, ts, 30, i%2 == 0, ts)
		if err != nil {
			t.Fatal(err)
		}
		a2, err := store.AssignForProtocol(protoID, r2, ts, 30, false, ts)
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range []struct{ id, arm string }{{r1, a1}, {r2, a2}} {
			sec := 1000
			if item.arm == experience.AssistArm {
				sec = 900
			}
			out := experience.Outcome{
				Finished:  ts.Add(time.Duration(sec) * time.Second),
				Completed: true,
				Tasks:     4,
				Accepted:  4,
				FirstPass: 4,
				Evaluated: 1,
				CostKnown: true,
				CostUnit:  "usd",
				CostValue: 1.0,
			}
			if item.arm == experience.AssistArm {
				out.Raised = 1
			}
			if err := store.RecordForTrial(protoID, item.id, item.id, out); err != nil {
				t.Fatal(err)
			}
		}
	}
	return st
}

func TestExpMemoriaTrialProtocolSelectorAndLegacyIsolation(t *testing.T) {
	dataDir := t.TempDir()
	frozenAt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	asOf := frozenAt.Add(3 * time.Hour).Format(time.RFC3339)

	// Populate legacy memoria-start-v1 ledger.
	store := experience.NewStore(filepath.Join(dataDir, "memoria", experience.Room))
	legacyStart := time.Now().Add(-2 * time.Hour)
	for i, id := range []string{"legacy-one", "legacy-two"} {
		if _, err := store.Assign(id, legacyStart, 24, false); err != nil {
			t.Fatal(err)
		}
		if err := store.Record(id, id, experience.Outcome{
			Finished:  legacyStart.Add(time.Duration(2-i) * time.Minute),
			Completed: true,
			Tasks:     1,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Populate isolated duration-up protocol alongside legacy.
	st := seedCLIDurationUpTrial(t, dataDir, experience.DurationUpTrialID, 100, frozenAt)

	// Absent --protocol reads legacy only.
	var buf bytes.Buffer
	if err := runExp([]string{"memoria-trial", "--data-dir", dataDir}, &buf, jevDeps{}); err != nil {
		t.Fatalf("legacy run failed: %v", err)
	}
	var legacy experience.TrialReport
	if err := json.Unmarshal(buf.Bytes(), &legacy); err != nil {
		t.Fatalf("decode legacy report: %v", err)
	}
	if legacy.Trial != experience.TrialID || legacy.Overall.Forecast.Assigned != 1 || legacy.Overall.Assist.Assigned != 1 {
		t.Fatalf("legacy report unexpectedly saw protocol rows: %+v", legacy)
	}

	// Reject legacy protocol ID, empty --protocol, and D2-only flags without --protocol (including default values).
	badArgs := [][]string{
		{"memoria-trial", "--data-dir", dataDir, "--protocol", experience.TrialID},
		{"memoria-trial", "--data-dir", dataDir, "--protocol", ""},
		{"memoria-trial", "--data-dir", dataDir, "--pilot-only"},
		{"memoria-trial", "--data-dir", dataDir, "--fixture-only"},
		{"memoria-trial", "--data-dir", dataDir, "--as-of", asOf},
		{"memoria-trial", "--data-dir", dataDir, "--resamples", "5000"},
		{"memoria-trial", "--data-dir", dataDir, "--seed", "0"},
		{"memoria-trial", "--data-dir", dataDir, "--cost-source", "meter"},
		{"memoria-trial", "--data-dir", dataDir, "--protocol-digest", st.Protocol.Digest},
		{"memoria-trial", "--data-dir", dataDir, "--protocol", experience.DurationUpTrialID, "--as-of", time.Now().UTC().Add(3 * time.Hour).Format(time.RFC3339)},
	}
	for _, args := range badArgs {
		buf.Reset()
		if err := runExp(args, &buf, jevDeps{}); err == nil {
			t.Fatalf("expected error for args %v", args)
		}
	}

	// Valid sign-off file -> eligible_for_review.
	soPath := filepath.Join(t.TempDir(), "signoff.json")
	so := experience.TrialSignOff{
		ProtocolID:             st.Protocol.ProtocolID,
		ProtocolDigest:         st.Protocol.Digest,
		Reviewer:               "cli-secret-reviewer",
		SignedAtUnix:           frozenAt.Unix(),
		CohortApproved:         true,
		BudgetApproved:         true,
		MeterCoverageApproved:  true,
		FrozenAnalysisApproved: true,
		Independent:            true,
		CostSource:             "cli-meter-v1",
		Note:                   "cli-secret-note",
	}
	soRaw, _ := json.Marshal(so)
	if err := os.WriteFile(soPath, soRaw, 0600); err != nil {
		t.Fatal(err)
	}

	buf.Reset()
	if err := runExp([]string{
		"memoria-trial", "--data-dir", dataDir,
		"--protocol", experience.DurationUpTrialID,
		"--sign-off", soPath,
		"--protocol-digest", st.Protocol.Digest,
		"--as-of", asOf,
		"--cost-source", "cli-meter-v1",
	}, &buf, jevDeps{}); err != nil {
		t.Fatalf("protocol eval failed: %v", err)
	}
	rep, err := experience.ParseTrialEvaluationReportJSON(buf.Bytes())
	if err != nil {
		t.Fatalf("ParseTrialEvaluationReportJSON: %v", err)
	}
	if rep.Verdict != experience.TrialVerdictEligibleForReview || !rep.EligibleForReview || rep.Coverage.CostSource != "cli-meter-v1" {
		t.Fatalf("unexpected CLI report: verdict=%s eligible=%v cost_source=%s reasons=%v",
			rep.Verdict, rep.EligibleForReview, rep.Coverage.CostSource, rep.Reasons)
	}
	outStr := buf.String()
	for _, secret := range []string{"cli-secret-root", "cli-secret-reviewer", "cli-secret-note", dataDir, soPath} {
		if strings.Contains(outStr, secret) {
			t.Fatalf("CLI report leaked %q", secret)
		}
	}

	// --cost-source omitted uses signed CostSource and stays eligible.
	buf.Reset()
	if err := runExp([]string{
		"memoria-trial", "--data-dir", dataDir,
		"--protocol", experience.DurationUpTrialID,
		"--sign-off", soPath,
		"--as-of", asOf,
	}, &buf, jevDeps{}); err != nil {
		t.Fatalf("omitted cost-source eval failed: %v", err)
	}
	if omRep, err := experience.ParseTrialEvaluationReportJSON(buf.Bytes()); err != nil || omRep.Verdict != experience.TrialVerdictEligibleForReview || omRep.Coverage.CostSource != "cli-meter-v1" {
		t.Fatalf("expected eligible with signed cost source, err=%v rep=%+v", err, omRep)
	}

	// Mismatched --cost-source blocks eligibility.
	buf.Reset()
	if err := runExp([]string{
		"memoria-trial", "--data-dir", dataDir,
		"--protocol", experience.DurationUpTrialID,
		"--sign-off", soPath,
		"--as-of", asOf,
		"--cost-source", "other-meter",
	}, &buf, jevDeps{}); err != nil {
		t.Fatalf("mismatched cost-source eval failed: %v", err)
	}
	if mmRep, err := experience.ParseTrialEvaluationReportJSON(buf.Bytes()); err != nil || mmRep.Verdict != experience.TrialVerdictInsufficient || !strings.Contains(strings.Join(mmRep.Reasons, ","), "signoff_cost_source_mismatch") {
		t.Fatalf("expected mismatch insufficient, err=%v verdict=%s reasons=%v", err, mmRep.Verdict, mmRep.Reasons)
	}

	// Missing signed CostSource blocks eligibility even if CLI supplies --cost-source.
	noCS := so
	noCS.CostSource = ""
	noCSRaw, _ := json.Marshal(noCS)
	noCSPath := filepath.Join(t.TempDir(), "nocs.json")
	_ = os.WriteFile(noCSPath, noCSRaw, 0600)
	buf.Reset()
	if err := runExp([]string{
		"memoria-trial", "--data-dir", dataDir,
		"--protocol", experience.DurationUpTrialID,
		"--sign-off", noCSPath,
		"--as-of", asOf,
		"--cost-source", "cli-meter-v1",
	}, &buf, jevDeps{}); err != nil {
		t.Fatalf("missing signed cost-source eval failed: %v", err)
	}
	if ncRep, err := experience.ParseTrialEvaluationReportJSON(buf.Bytes()); err != nil || ncRep.Verdict != experience.TrialVerdictInsufficient || !strings.Contains(strings.Join(ncRep.Reasons, ","), "signoff_missing_cost_source") {
		t.Fatalf("expected missing signed cost source insufficient, err=%v verdict=%s reasons=%v", err, ncRep.Verdict, ncRep.Reasons)
	}

	// --seed override and --resamples 6000 mark nonfrozen_analysis and block eligibility.
	for _, extra := range [][]string{{"--seed", fmt.Sprintf("%d", rep.ExpectedSeed^1)}, {"--resamples", "6000"}} {
		buf.Reset()
		args := append([]string{
			"memoria-trial", "--data-dir", dataDir,
			"--protocol", experience.DurationUpTrialID,
			"--sign-off", soPath,
			"--as-of", asOf,
		}, extra...)
		if err := runExp(args, &buf, jevDeps{}); err != nil {
			t.Fatalf("nonfrozen %v failed: %v", extra, err)
		}
		if nfRep, err := experience.ParseTrialEvaluationReportJSON(buf.Bytes()); err != nil || nfRep.Verdict != experience.TrialVerdictInsufficient || nfRep.FrozenAnalysis || !strings.Contains(strings.Join(nfRep.Reasons, ","), "nonfrozen_analysis") {
			t.Fatalf("expected nonfrozen insufficient for %v, err=%v verdict=%s frozen=%v reasons=%v", extra, err, nfRep.Verdict, nfRep.FrozenAnalysis, nfRep.Reasons)
		}
	}

	// --fixture-only forces insufficient.
	buf.Reset()
	if err := runExp([]string{
		"memoria-trial", "--data-dir", dataDir,
		"--protocol", experience.DurationUpTrialID,
		"--sign-off", soPath,
		"--as-of", asOf,
		"--fixture-only",
	}, &buf, jevDeps{}); err != nil {
		t.Fatalf("fixture-only eval failed: %v", err)
	}
	fixRep, err := experience.ParseTrialEvaluationReportJSON(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if fixRep.Verdict != experience.TrialVerdictInsufficient || fixRep.EligibleForReview || !fixRep.FixtureOnly {
		t.Fatalf("expected fixture-only insufficient, got %+v", fixRep)
	}

	// Reject symlink, unknown field, duplicate key, and trailing garbage in --sign-off.
	linkPath := filepath.Join(t.TempDir(), "link.json")
	if err := os.Symlink(soPath, linkPath); err != nil {
		t.Fatal(err)
	}
	unkPath := filepath.Join(t.TempDir(), "unk.json")
	_ = os.WriteFile(unkPath, []byte(`{"protocol_id":"x","extra":1}`), 0600)
	dupPath := filepath.Join(t.TempDir(), "dup.json")
	_ = os.WriteFile(dupPath, []byte(`{"independent":true,"independent":false}`), 0600)
	trailPath := filepath.Join(t.TempDir(), "trail.json")
	_ = os.WriteFile(trailPath, append(soRaw, []byte(" {}")...), 0600)
	for _, p := range []string{linkPath, unkPath, dupPath, trailPath} {
		buf.Reset()
		if err := runExp([]string{"memoria-trial", "--data-dir", dataDir, "--protocol", experience.DurationUpTrialID, "--sign-off", p}, &buf, jevDeps{}); err == nil {
			t.Fatalf("expected error for sign-off file %s", p)
		}
	}
}
