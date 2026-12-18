package decisions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func approxEq(t *testing.T, got, want, tol float64, label string) {
	t.Helper()
	if math.Abs(got-want) > tol {
		t.Fatalf("%s = %.8f, want %.8f (tol=%.8f)", label, got, want, tol)
	}
}

func TestExperimentTrialsAndEval_NoSQLiteImportAndStructLayout(t *testing.T) {
	fset := token.NewFileSet()
	for _, name := range []string{"experiment_trials.go", "experiment_eval.go"} {
		file, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range file.Imports {
			p := strings.ToLower(strings.Trim(imp.Path.Value, `"`))
			if strings.Contains(p, "sqlite") {
				t.Fatalf("production file %s must not import sqlite driver %q", name, p)
			}
		}
	}

	var hasPtr func(reflect.Type) bool
	hasPtr = func(rt reflect.Type) bool {
		switch rt.Kind() {
		case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
			return true
		case reflect.Array:
			return rt.Len() > 0 && hasPtr(rt.Elem())
		case reflect.Struct:
			for i := range rt.NumField() {
				if hasPtr(rt.Field(i).Type) {
					return true
				}
			}
		}
		return false
	}

	for _, tc := range []struct {
		name string
		typ  reflect.Type
	}{
		{"ExperimentTrial", reflect.TypeOf(ExperimentTrial{})},
		{"ExperimentTrialFilter", reflect.TypeOf(ExperimentTrialFilter{})},
		{"ExperimentArmStats", reflect.TypeOf(ExperimentArmStats{})},
		{"ExperimentStats", reflect.TypeOf(ExperimentStats{})},
		{"SRMResult", reflect.TypeOf(SRMResult{})},
		{"ExperimentPValues", reflect.TypeOf(ExperimentPValues{})},
		{"ExperimentEvaluation", reflect.TypeOf(ExperimentEvaluation{})},
		{"ExperimentTransition", reflect.TypeOf(ExperimentTransition{})},
	} {
		seenScalar := false
		for i := range tc.typ.NumField() {
			f := tc.typ.Field(i)
			if !hasPtr(f.Type) {
				seenScalar = true
			} else if seenScalar {
				t.Fatalf("struct %s has pointer-containing field %s (%s) after scalar field", tc.name, f.Name, f.Type)
			}
		}
	}
}

func TestExperimentTrials_RecordListAndIdempotency(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	// Empty list returns non-nil slice.
	empty, err := st.ListExperimentTrials(ctx, ExperimentTrialFilter{})
	if err != nil || empty == nil || len(empty) != 0 {
		t.Fatalf("empty ListExperimentTrials = %v err=%v", empty, err)
	}

	// Required field validation.
	for i, bad := range []ExperimentTrial{
		{Arm: ArmControl, SwarmID: "s1", TaskName: "t1"},
		{ExperimentID: "e1", SwarmID: "s1", TaskName: "t1"},
		{ExperimentID: "e1", Arm: ArmControl, TaskName: "t1"},
		{ExperimentID: "e1", Arm: ArmControl, SwarmID: "s1"},
	} {
		if err := st.RecordExperimentTrial(ctx, bad); !errors.Is(err, ErrInvalidExperiment) {
			t.Fatalf("case %d: expected ErrInvalidExperiment, got %v", i, err)
		}
	}

	// Auto-generated TrialID + idempotent INSERT OR IGNORE + ArmVector round-trip.
	first := ExperimentTrial{
		ExperimentID:        "exp-1",
		Arm:                 " TREATMENT ",
		Mode:                "ACTIVE",
		SwarmID:             "swm-1",
		TaskName:            "t-a",
		MemberName:          "w-1",
		Role:                "worker",
		CostTier:            "standard",
		ModelID:             "flash-next",
		ArmVector:           map[string]string{"exp-1": ArmTreatment, "exp-other": ArmControl},
		Accepted:            true,
		Gen1Accepted:        true,
		CostUSD:             0.25,
		CostValid:           true,
		DurationMs:          1500,
		TotalTokens:         12000,
		InputTokens:         8000,
		CacheReadTokens:     2000,
		OutputTokens:        2000,
		PeakCtxTokens:       9000,
		DissentCount:        1,
		ReworkCount:         0,
		EscalationCount:     0,
		ErrorCount:          0,
		StartedAtNs:         100,
		CompletedAtNs:       200,
		CreatedAtNs:         1000,
		Notes:               "ok",
		BucketID:            "anthropic_opus",
		WTUConsumedEst:      1.25,
		QuotaPctAtClaim:     64.5,
		Bucket429Count:      2,
		FariScheduleSHA256:  "abc123def456",
		FlashPrecheckCaught: true,
		WTUAvoidedEst:       0.75,
	}
	if err := st.RecordExperimentTrial(ctx, first); err != nil {
		t.Fatalf("RecordExperimentTrial first: %v", err)
	}
	// Duplicate auto-ID must be ignored (not overwrite CostUSD).
	dup := first
	dup.CostUSD = 99.0
	if err := st.RecordExperimentTrial(ctx, dup); err != nil {
		t.Fatalf("RecordExperimentTrial dup: %v", err)
	}
	// Invalid/negative cost and NaN telemetry fields sanitized cleanly.
	if err := st.RecordExperimentTrial(ctx, ExperimentTrial{
		TrialID:         "tr-nan",
		ExperimentID:    "exp-1",
		Arm:             ArmControl,
		SwarmID:         "swm-1",
		TaskName:        "t-b",
		RuntimeEpoch:    2,
		CostUSD:         math.NaN(),
		CostValid:       true,
		WTUConsumedEst:  math.NaN(),
		QuotaPctAtClaim: math.NaN(),
		WTUAvoidedEst:   -3.0,
		Bucket429Count:  -5,
		CreatedAtNs:     2000,
	}); err != nil {
		t.Fatalf("RecordExperimentTrial nan: %v", err)
	}

	all, err := st.ListExperimentTrials(ctx, ExperimentTrialFilter{ExperimentID: "exp-1"})
	if err != nil || len(all) != 2 {
		t.Fatalf("ListExperimentTrials len=%d err=%v", len(all), err)
	}
	// Ordered newest first.
	if all[0].TrialID != "tr-nan" || all[0].CostValid || all[0].CostUSD != 0 || all[0].RuntimeEpoch != 2 ||
		all[0].WTUConsumedEst != 0 || all[0].QuotaPctAtClaim != -1 || all[0].WTUAvoidedEst != 0 || all[0].Bucket429Count != 0 {
		t.Fatalf("unexpected newest trial: %+v", all[0])
	}
	if all[1].TrialID != "exp-1:swm-1:t-a" || all[1].Arm != ArmTreatment || all[1].Mode != "active" ||
		all[1].CostUSD != 0.25 || all[1].RuntimeEpoch != 1 || all[1].ArmVector["exp-other"] != ArmControl ||
		all[1].BucketID != "anthropic_opus" || all[1].WTUConsumedEst != 1.25 || all[1].QuotaPctAtClaim != 64.5 ||
		all[1].Bucket429Count != 2 || all[1].FariScheduleSHA256 != "abc123def456" ||
		!all[1].FlashPrecheckCaught || all[1].WTUAvoidedEst != 0.75 {
		t.Fatalf("unexpected first trial: %+v", all[1])
	}

	// Filters: Arm, BucketID, SinceNs, RuntimeEpoch, Limit.
	if f, err := st.ListExperimentTrials(ctx, ExperimentTrialFilter{Arm: ArmTreatment}); err != nil || len(f) != 1 {
		t.Fatalf("filter arm: %+v err=%v", f, err)
	}
	if f, err := st.ListExperimentTrials(ctx, ExperimentTrialFilter{BucketID: "anthropic_opus"}); err != nil || len(f) != 1 || f[0].TrialID != "exp-1:swm-1:t-a" {
		t.Fatalf("filter bucket_id: %+v err=%v", f, err)
	}
	if f, err := st.ListExperimentTrials(ctx, ExperimentTrialFilter{SinceNs: 1500}); err != nil || len(f) != 1 || f[0].TrialID != "tr-nan" {
		t.Fatalf("filter since: %+v err=%v", f, err)
	}
	if f, err := st.ListExperimentTrials(ctx, ExperimentTrialFilter{RuntimeEpoch: 1}); err != nil || len(f) != 1 || f[0].TrialID != "exp-1:swm-1:t-a" {
		t.Fatalf("filter epoch: %+v err=%v", f, err)
	}
	if f, err := st.ListExperimentTrials(ctx, ExperimentTrialFilter{Limit: 1}); err != nil || len(f) != 1 {
		t.Fatalf("filter limit: %+v err=%v", f, err)
	}

	// Concurrent duplicate insert leaves exactly one row.
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = st.RecordExperimentTrial(ctx, ExperimentTrial{
				ExperimentID: "exp-race",
				Arm:          ArmControl,
				SwarmID:      "swm-r",
				TaskName:     "t-r",
			})
		}()
	}
	wg.Wait()
	raced, err := st.ListExperimentTrials(ctx, ExperimentTrialFilter{ExperimentID: "exp-race"})
	if err != nil || len(raced) != 1 {
		t.Fatalf("expected 1 raced trial, got %d err=%v", len(raced), err)
	}
}

func TestAggregateExperimentStats(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	// Empty stats serialize EpochCounts as {} and MultiEpoch=false.
	empty, err := st.AggregateExperimentStats(ctx, "exp-none", 0)
	if err != nil || empty.TotalTrials != 0 || empty.MultiEpoch || empty.EpochCounts == nil {
		t.Fatalf("empty stats: %+v err=%v", empty, err)
	}
	raw, _ := json.Marshal(empty.EpochCounts)
	if string(raw) != "{}" {
		t.Fatalf("empty epoch_counts JSON = %s", raw)
	}

	// Control arm: 4 cost-valid trials (< 10 -> TrimmedMeanCostUSD == MeanCostUSD) + 1 invalid-cost trial.
	ctrlCosts := []float64{1, 1, 1, 97} // mean=25, median=1
	for i, c := range ctrlCosts {
		if err := st.RecordExperimentTrial(ctx, ExperimentTrial{
			TrialID:         fmt.Sprintf("c-%d", i),
			ExperimentID:    "exp-agg",
			Arm:             ArmControl,
			SwarmID:         "s1",
			TaskName:        fmt.Sprintf("ct-%d", i),
			RuntimeEpoch:    1,
			Accepted:        i < 3,
			Gen1Accepted:    i < 2,
			CostUSD:         c,
			CostValid:       true,
			DurationMs:      int64((i + 1) * 100),
			PeakCtxTokens:   1000,
			DissentCount:    1,
			ReworkCount:     1,
			EscalationCount: 0,
			ErrorCount:      0,
			CreatedAtNs:     int64(1000 + i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Invalid-cost control trial with ErrorCount=5 (counts as 1 ErrorTask).
	if err := st.RecordExperimentTrial(ctx, ExperimentTrial{
		TrialID:         "c-invalid",
		ExperimentID:    "exp-agg",
		Arm:             ArmControl,
		SwarmID:         "s1",
		TaskName:        "ct-inv",
		RuntimeEpoch:    1,
		Accepted:        false,
		CostUSD:         500,
		CostValid:       false,
		DurationMs:      500,
		PeakCtxTokens:   2000,
		EscalationCount: 2,
		ErrorCount:      5,
		CreatedAtNs:     1004,
	}); err != nil {
		t.Fatal(err)
	}

	// Treatment arm: 10 cost-valid trials (>= 10 -> drops 1 low and 1 high).
	// Values: 0, 2, 2, 2, 2, 2, 2, 2, 2, 1000 -> trimmed mean = 2.0, mean = 101.6, median = 2.0.
	treatCosts := []float64{0, 2, 2, 2, 2, 2, 2, 2, 2, 1000}
	for i, c := range treatCosts {
		if err := st.RecordExperimentTrial(ctx, ExperimentTrial{
			TrialID:      fmt.Sprintf("t-%d", i),
			ExperimentID: "exp-agg",
			Arm:          ArmTreatment,
			SwarmID:      "s1",
			TaskName:     fmt.Sprintf("tt-%d", i),
			RuntimeEpoch: 2,
			Accepted:     true,
			Gen1Accepted: true,
			CostUSD:      c,
			CostValid:    true,
			DurationMs:   int64((i + 1) * 100),
			CreatedAtNs:  int64(2000 + i),
		}); err != nil {
			t.Fatal(err)
		}
	}

	stats, err := st.AggregateExperimentStats(ctx, "exp-agg", 0)
	if err != nil {
		t.Fatalf("AggregateExperimentStats: %v", err)
	}
	if stats.TotalTrials != 15 || !stats.MultiEpoch || stats.EpochCounts[1] != 5 || stats.EpochCounts[2] != 10 {
		t.Fatalf("unexpected top-level stats: %+v", stats)
	}
	c := stats.Control
	if c.N != 5 || c.Accepted != 3 || c.Gen1Accepted != 2 || c.ErrorTasks != 1 || c.CostValidN != 4 ||
		c.TotalDissent != 4 || c.TotalRework != 4 || c.TotalEscalations != 2 {
		t.Fatalf("unexpected control counts: %+v", c)
	}
	approxEq(t, c.AcceptRate, 0.6, 1e-9, "control accept rate")
	approxEq(t, c.Gen1AcceptRate, 0.4, 1e-9, "control gen1 rate")
	approxEq(t, c.ErrorRate, 0.2, 1e-9, "control error rate")
	approxEq(t, c.MeanCostUSD, 25.0, 1e-9, "control mean cost")
	approxEq(t, c.MedianCostUSD, 1.0, 1e-9, "control median cost")
	approxEq(t, c.TrimmedMeanCostUSD, 25.0, 1e-9, "control trimmed mean (<10 uses mean)")
	approxEq(t, c.CostStdDevUSD, 48.0, 1e-9, "control cost sample stddev")
	approxEq(t, c.MeanDurationMs, 300.0, 1e-9, "control mean duration")
	approxEq(t, c.P95DurationMs, 480.0, 1e-9, "control p95 duration")
	approxEq(t, c.AvgPeakCtxTokens, 1200.0, 1e-9, "control avg peak ctx")

	tr := stats.Treatment
	approxEq(t, tr.MeanCostUSD, 101.6, 1e-9, "treatment mean cost")
	approxEq(t, tr.TrimmedMeanCostUSD, 2.0, 1e-9, "treatment 10% trimmed mean")
	approxEq(t, tr.MedianCostUSD, 2.0, 1e-9, "treatment median cost")

	// sinceNs filter sees only epoch 2 treatment trials -> MultiEpoch=false.
	since, err := st.AggregateExperimentStats(ctx, "exp-agg", 2000)
	if err != nil || since.TotalTrials != 10 || since.Control.N != 0 || since.Treatment.N != 10 || since.MultiEpoch {
		t.Fatalf("unexpected sinceNs stats: %+v err=%v", since, err)
	}

	// Registry facade delegation + nil receiver.
	reg := NewExperimentRegistry(st)
	rStats, err := reg.AggregateExperimentStats(ctx, "exp-agg", 0)
	if err != nil || rStats.TotalTrials != 15 {
		t.Fatalf("registry AggregateExperimentStats: %+v err=%v", rStats, err)
	}
	var nilReg *ExperimentRegistry
	if err := nilReg.RecordExperimentTrial(ctx, ExperimentTrial{}); err == nil {
		t.Fatal("expected error on nil registry RecordExperimentTrial")
	}
}

func TestExperimentTrials_OldSchemaMigrationAndWTUAggregation(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	// Simulate a pre-migration database with only the legacy 30 columns.
	const legacyDDL = `
CREATE TABLE jev_experiment_trials (
	trial_id TEXT PRIMARY KEY,
	experiment_id TEXT NOT NULL,
	arm TEXT NOT NULL,
	mode TEXT NOT NULL DEFAULT '',
	swarm_id TEXT NOT NULL,
	task_name TEXT NOT NULL,
	member_name TEXT NOT NULL DEFAULT '',
	role TEXT NOT NULL DEFAULT '',
	cost_tier TEXT NOT NULL DEFAULT '',
	model_id TEXT NOT NULL DEFAULT '',
	runtime_epoch INTEGER NOT NULL DEFAULT 1,
	arm_vector_json TEXT NOT NULL DEFAULT '{}',
	accepted INTEGER NOT NULL DEFAULT 0,
	gen1_accepted INTEGER NOT NULL DEFAULT 0,
	cost_usd REAL NOT NULL DEFAULT 0,
	cost_valid INTEGER NOT NULL DEFAULT 0,
	duration_ms INTEGER NOT NULL DEFAULT 0,
	total_tokens INTEGER NOT NULL DEFAULT 0,
	input_tokens INTEGER NOT NULL DEFAULT 0,
	cache_read_tokens INTEGER NOT NULL DEFAULT 0,
	output_tokens INTEGER NOT NULL DEFAULT 0,
	peak_ctx_tokens INTEGER NOT NULL DEFAULT 0,
	dissent_count INTEGER NOT NULL DEFAULT 0,
	rework_count INTEGER NOT NULL DEFAULT 0,
	escalation_count INTEGER NOT NULL DEFAULT 0,
	error_count INTEGER NOT NULL DEFAULT 0,
	started_at_ns INTEGER NOT NULL DEFAULT 0,
	completed_at_ns INTEGER NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL,
	notes TEXT NOT NULL DEFAULT ''
);`
	if _, err := st.writeDB.ExecContext(ctx, legacyDDL); err != nil {
		t.Fatalf("create legacy table: %v", err)
	}
	if _, err := st.writeDB.ExecContext(ctx, `
		INSERT INTO jev_experiment_trials (
			trial_id, experiment_id, arm, swarm_id, task_name, accepted, gen1_accepted, cost_usd, cost_valid, created_at_ns
		) VALUES ('legacy-1', 'exp-mig', 'control', 'swm-old', 't-old', 1, 1, 0.5, 1, 1000)
	`); err != nil {
		t.Fatalf("insert legacy row: %v", err)
	}

	// First operation triggers PRAGMA table_info + ALTER TABLE migration.
	got, err := st.ListExperimentTrials(ctx, ExperimentTrialFilter{ExperimentID: "exp-mig"})
	if err != nil || len(got) != 1 {
		t.Fatalf("post-migration ListExperimentTrials: len=%d err=%v", len(got), err)
	}
	if got[0].TrialID != "legacy-1" || got[0].QuotaPctAtClaim != -1 || got[0].BucketID != "" ||
		got[0].WTUConsumedEst != 0 || got[0].Bucket429Count != 0 || got[0].FariScheduleSHA256 != "" ||
		got[0].FlashPrecheckCaught || got[0].WTUAvoidedEst != 0 {
		t.Fatalf("unexpected migrated defaults on legacy row: %+v", got[0])
	}

	// Re-running migration directly (bypassing sync.Map cache) must be idempotent.
	if err := st.ensureExperimentTrialsColumns(ctx); err != nil {
		t.Fatalf("idempotent re-migration failed: %v", err)
	}

	// Record new WTU/bucket/precheck trials on top of the migrated schema.
	for _, tr := range []ExperimentTrial{
		{
			TrialID: "c-wtu-1", ExperimentID: "exp-mig", Arm: ArmControl, SwarmID: "s1", TaskName: "t1",
			Accepted: true, Gen1Accepted: true, BucketID: "anthropic_opus", WTUConsumedEst: 2.0,
			QuotaPctAtClaim: 55.0, Bucket429Count: 1, FariScheduleSHA256: "sha-v1", CreatedAtNs: 2001,
		},
		{
			TrialID: "c-wtu-2", ExperimentID: "exp-mig", Arm: ArmControl, SwarmID: "s1", TaskName: "t2",
			Accepted: true, Gen1Accepted: true, BucketID: "anthropic_opus", WTUConsumedEst: 4.0,
			QuotaPctAtClaim: 50.0, Bucket429Count: 2, FariScheduleSHA256: "sha-v1", CreatedAtNs: 2002,
		},
		{
			TrialID: "t-wtu-1", ExperimentID: "exp-mig", Arm: ArmTreatment, SwarmID: "s1", TaskName: "t3",
			Accepted: true, Gen1Accepted: true, BucketID: "google_flash", WTUConsumedEst: 0.0, WTUValid: true,
			QuotaPctAtClaim: 92.0, FlashPrecheckCaught: true, WTUAvoidedEst: 1.5, CreatedAtNs: 2003,
		},
		{
			TrialID: "t-wtu-2", ExperimentID: "exp-mig", Arm: ArmTreatment, SwarmID: "s1", TaskName: "t4",
			Accepted: true, Gen1Accepted: true, BucketID: "anthropic_opus", WTUConsumedEst: 1.0,
			QuotaPctAtClaim: 48.0, Bucket429Count: 1, WTUAvoidedEst: 0.5, CreatedAtNs: 2004,
		},
	} {
		if err := st.RecordExperimentTrial(ctx, tr); err != nil {
			t.Fatalf("RecordExperimentTrial %s: %v", tr.TrialID, err)
		}
	}

	stats, err := st.AggregateExperimentStats(ctx, "exp-mig", 0)
	if err != nil {
		t.Fatalf("AggregateExperimentStats: %v", err)
	}
	// Legacy control row has N=3 total, but WTUValidN=2 (legacy row had no WTU/bucket/precheck data).
	if stats.Control.N != 3 || stats.Control.WTUValidN != 2 || stats.Control.TotalBucket429s != 3 ||
		stats.Control.BucketCounts["anthropic_opus"] != 2 {
		t.Fatalf("unexpected control WTU stats: %+v", stats.Control)
	}
	approxEq(t, stats.Control.TotalWTUConsumed, 6.0, 1e-9, "control total wtu")
	approxEq(t, stats.Control.MeanWTUConsumed, 3.0, 1e-9, "control mean wtu")
	approxEq(t, stats.Control.WTUStdDev, math.Sqrt(2.0), 1e-9, "control wtu stddev")

	// Treatment includes a zero-WTU precheck-caught trial plus a 1.0-WTU trial.
	if stats.Treatment.N != 2 || stats.Treatment.WTUValidN != 2 || stats.Treatment.FlashPrecheckCaught != 1 ||
		stats.Treatment.TotalBucket429s != 1 || stats.Treatment.BucketCounts["google_flash"] != 1 ||
		stats.Treatment.BucketCounts["anthropic_opus"] != 1 {
		t.Fatalf("unexpected treatment WTU stats: %+v", stats.Treatment)
	}
	approxEq(t, stats.Treatment.TotalWTUConsumed, 1.0, 1e-9, "treatment total wtu")
	approxEq(t, stats.Treatment.MeanWTUConsumed, 0.5, 1e-9, "treatment mean wtu")
	approxEq(t, stats.Treatment.TotalWTUAvoidedEst, 2.0, 1e-9, "treatment total wtu avoided")
}
