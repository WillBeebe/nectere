package taperreplay

import (
	"database/sql"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
)

const testShadowSchema = `
CREATE TABLE IF NOT EXISTS jev_observations (
	decision_id TEXT PRIMARY KEY,
	hook TEXT NOT NULL,
	question_id TEXT NOT NULL DEFAULT '',
	question_type TEXT NOT NULL DEFAULT '',
	model TEXT NOT NULL DEFAULT '',
	ab_group TEXT NOT NULL DEFAULT '',
	fallback_used INTEGER NOT NULL DEFAULT 0,
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	run_id TEXT NOT NULL DEFAULT '',
	node_id TEXT NOT NULL DEFAULT '',
	predicted_label TEXT NOT NULL DEFAULT '',
	predicted_bool INTEGER,
	predicted_prob REAL NOT NULL DEFAULT 0,
	confidence REAL NOT NULL DEFAULT 0,
	applicability REAL NOT NULL DEFAULT 1,
	predicted_score REAL,
	probabilities_json TEXT NOT NULL DEFAULT '',
	latency_ms INTEGER NOT NULL DEFAULT 0,
	input_tokens INTEGER NOT NULL DEFAULT 0,
	blocked INTEGER NOT NULL DEFAULT 0,
	block_reason TEXT NOT NULL DEFAULT '',
	error_text TEXT NOT NULL DEFAULT '',
	input_digest TEXT NOT NULL DEFAULT '',
	created_at_ns INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS jev_outcomes (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	decision_id TEXT NOT NULL UNIQUE,
	hook TEXT NOT NULL DEFAULT '',
	baseline_label TEXT NOT NULL DEFAULT '',
	baseline_bool INTEGER,
	actual_label TEXT NOT NULL DEFAULT '',
	actual_bool INTEGER,
	outcome_success INTEGER,
	notes TEXT NOT NULL DEFAULT '',
	created_at_ns INTEGER NOT NULL
);
`

const testTaperSchema = `
CREATE TABLE IF NOT EXISTS jev_taper_trials (
	trial_id TEXT PRIMARY KEY,
	experiment_id TEXT NOT NULL,
	category TEXT NOT NULL,
	checkpoint_group TEXT NOT NULL,
	arm TEXT NOT NULL,
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	mode TEXT NOT NULL DEFAULT '',
	strategy TEXT NOT NULL DEFAULT '',
	start_profile TEXT NOT NULL DEFAULT '',
	initial_model TEXT NOT NULL DEFAULT '',
	final_model TEXT NOT NULL DEFAULT '',
	start_decision_id TEXT NOT NULL DEFAULT '',
	outcome_status TEXT NOT NULL DEFAULT '',
	notes TEXT NOT NULL DEFAULT '',
	switches_json TEXT NOT NULL DEFAULT '',
	cost_estimate_usd REAL NOT NULL DEFAULT 0,
	interrupt_overhead_ms INTEGER NOT NULL DEFAULT 0,
	duration_ms INTEGER NOT NULL DEFAULT 0,
	total_tokens INTEGER NOT NULL DEFAULT 0,
	input_tokens INTEGER NOT NULL DEFAULT 0,
	output_tokens INTEGER NOT NULL DEFAULT 0,
	thinking_tokens INTEGER NOT NULL DEFAULT 0,
	total_model_calls INTEGER NOT NULL DEFAULT 0,
	heavy_model_calls INTEGER NOT NULL DEFAULT 0,
	light_model_calls INTEGER NOT NULL DEFAULT 0,
	switch_count INTEGER NOT NULL DEFAULT 0,
	shadow_switch_count INTEGER NOT NULL DEFAULT 0,
	escalation_count INTEGER NOT NULL DEFAULT 0,
	generation INTEGER NOT NULL DEFAULT 0,
	dissent_count INTEGER NOT NULL DEFAULT 0,
	rework_count INTEGER NOT NULL DEFAULT 0,
	graph_difficulty_prior INTEGER NOT NULL DEFAULT 0,
	initial_difficulty REAL NOT NULL DEFAULT 0,
	accepted INTEGER NOT NULL DEFAULT 0,
	gen1_accepted INTEGER NOT NULL DEFAULT 0,
	cost_valid INTEGER,
	started_at_ns INTEGER NOT NULL DEFAULT 0,
	completed_at_ns INTEGER NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL
);
`

const testTaperSchemaPreMigration = `
CREATE TABLE IF NOT EXISTS jev_taper_trials (
	trial_id TEXT PRIMARY KEY,
	experiment_id TEXT NOT NULL,
	category TEXT NOT NULL,
	checkpoint_group TEXT NOT NULL,
	arm TEXT NOT NULL,
	swarm_id TEXT NOT NULL DEFAULT '',
	task_name TEXT NOT NULL DEFAULT '',
	mode TEXT NOT NULL DEFAULT '',
	initial_model TEXT NOT NULL DEFAULT '',
	final_model TEXT NOT NULL DEFAULT '',
	notes TEXT NOT NULL DEFAULT '',
	switches_json TEXT NOT NULL DEFAULT '',
	cost_estimate_usd REAL NOT NULL DEFAULT 0,
	total_tokens INTEGER NOT NULL DEFAULT 0,
	total_model_calls INTEGER NOT NULL DEFAULT 0,
	generation INTEGER NOT NULL DEFAULT 0,
	dissent_count INTEGER NOT NULL DEFAULT 0,
	rework_count INTEGER NOT NULL DEFAULT 0,
	accepted INTEGER NOT NULL DEFAULT 0,
	gen1_accepted INTEGER NOT NULL DEFAULT 0,
	created_at_ns INTEGER NOT NULL
);
`

func createTestDB(t *testing.T, schemas ...string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "jev_shadow.db")
	db, err := sql.Open("sqlite", p)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range schemas {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("exec schema: %v", err)
		}
	}
	_ = db.Close()
	return p
}

func TestSchemaPreAndPostCostValidMigration(t *testing.T) {
	preDB := createTestDB(t, testShadowSchema, testTaperSchemaPreMigration)
	db, _ := sql.Open("sqlite", preDB)
	_, err := db.Exec(`INSERT INTO jev_taper_trials (trial_id, experiment_id, category, checkpoint_group, arm, initial_model, final_model, cost_estimate_usd, generation, accepted, gen1_accepted, created_at_ns)
		VALUES ('t1', 'exp1', 'cross_model', 'next', 'treatment', 'pro', 'flash', 0.25, 1, 1, 1, 100)`)
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	repPre, err := AnalyzeDB(Options{DBPath: preDB})
	if err != nil {
		t.Fatal(err)
	}
	if repPre.HasCostValidCol || !repPre.HasTaperTrials || len(repPre.Cohorts) != 1 {
		t.Fatalf("unexpected pre-migration report: %+v", repPre)
	}
	if repPre.Cohorts[0].CohortType != "model_tier" || repPre.Cohorts[0].Arms["treatment"].NCostValid != 1 {
		t.Fatalf("unexpected pre-migration cohort: %+v", repPre.Cohorts[0])
	}

	postDB := createTestDB(t, testShadowSchema, testTaperSchema)
	repPost, err := AnalyzeDB(Options{DBPath: postDB})
	if err != nil {
		t.Fatal(err)
	}
	if !repPost.HasCostValidCol {
		t.Fatal("expected HasCostValidCol=true for post-migration schema")
	}
}

func TestMissingTaperTableHandledGracefully(t *testing.T) {
	obsOnly := createTestDB(t, testShadowSchema)
	rep, err := AnalyzeDB(Options{DBPath: obsOnly})
	if err != nil {
		t.Fatal(err)
	}
	if rep.HasTaperTrials || len(rep.Cohorts) != 0 {
		t.Fatalf("expected HasTaperTrials=false and 0 cohorts, got %+v", rep)
	}
}

func TestCohortIsolationDissentAwareGen1AndCostExclusions(t *testing.T) {
	dbPath := createTestDB(t, testShadowSchema, testTaperSchema)
	db, _ := sql.Open("sqlite", dbPath)
	_, err := db.Exec(`
		INSERT INTO jev_taper_trials (trial_id, experiment_id, category, checkpoint_group, arm, initial_model, final_model, switches_json, notes, cost_estimate_usd, generation, dissent_count, rework_count, accepted, gen1_accepted, cost_valid, created_at_ns) VALUES
		('c1', 'exp_a', 'cross_model', 'next', 'control',   'pro', 'pro',   '', '', 1.00, 1, 0, 0, 1, 1, 1, 100),
		('t1', 'exp_a', 'cross_model', 'next', 'treatment', 'pro', 'flash', '[{"from_model":"pro","to_model":"flash"}]', '', 0.40, 1, 0, 0, 1, 1, 1, 101),
		('t2', 'exp_a', 'cross_model', 'next', 'treatment', 'pro', 'flash', '', 'cost_unavailable', 0.00, 1, 1, 0, 1, 1, 0, 102),
		('th1','exp_b', 'thinking',    'pro',  'treatment', 'pro', 'flash', '[{"from_model":"pro","to_model":"flash"}]', '', 0.50, 1, 0, 0, 1, 1, 1, 103)
	`)
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	rep, err := AnalyzeDB(Options{DBPath: dbPath})
	if err != nil {
		t.Fatal(err)
	}
	if rep.IsolationViolations == 0 {
		t.Fatal("expected thinking category crossing model ranks (pro->flash) to flag isolation violation")
	}
	var expA *CohortGroupReport
	for i := range rep.Cohorts {
		if rep.Cohorts[i].ExperimentID == "exp_a" {
			expA = &rep.Cohorts[i]
		}
	}
	if expA == nil {
		t.Fatal("missing exp_a cohort")
	}
	tr := expA.Arms["treatment"]
	if tr.NGen1Accepted != 2 || tr.NDissentAwareGen1Accepted != 1 {
		t.Fatalf("expected gen1_accepted=2 but dissent_aware_gen1=1, got %+v", tr)
	}
	if tr.NCostValid != 1 || tr.NCostExcluded != 1 {
		t.Fatalf("expected 1 cost_valid and 1 excluded, got %+v", tr)
	}
}

func TestSRMDetectionErfc(t *testing.T) {
	dbPath := createTestDB(t, testShadowSchema, testTaperSchema)
	db, _ := sql.Open("sqlite", dbPath)
	for i := 0; i < 90; i++ {
		_, _ = db.Exec(`INSERT INTO jev_taper_trials (trial_id, experiment_id, category, checkpoint_group, arm, cost_estimate_usd, accepted, created_at_ns) VALUES (?, 'srm_exp', 'cross_model', 'next', 'control', 0.5, 1, ?)`,
			"c_"+string(rune('0'+i/10))+string(rune('0'+i%10)), i)
	}
	for i := 0; i < 10; i++ {
		_, _ = db.Exec(`INSERT INTO jev_taper_trials (trial_id, experiment_id, category, checkpoint_group, arm, cost_estimate_usd, accepted, created_at_ns) VALUES (?, 'srm_exp', 'cross_model', 'next', 'treatment', 0.3, 1, ?)`,
			"t_"+string(rune('0'+i)), 100+i)
	}
	_ = db.Close()

	rep, err := AnalyzeDB(Options{DBPath: dbPath, ExpectedTreatmentPct: 50.0})
	if err != nil {
		t.Fatal(err)
	}
	srm := rep.Cohorts[0].SRM
	if srm == nil || !srm.SRMDetected || srm.PValue >= SRMAlpha || math.Abs(srm.Chi2-64.0) > 1e-6 {
		t.Fatalf("unexpected SRM result: %+v", srm)
	}
}

func TestHookCalibrationNoSilentBaselineFallbackAndV4XSFallbackSplit(t *testing.T) {
	dbPath := createTestDB(t, testShadowSchema)
	db, _ := sql.Open("sqlite", dbPath)
	_, err := db.Exec(`
		INSERT INTO jev_observations (decision_id, hook, model, ab_group, fallback_used, swarm_id, predicted_bool, confidence, created_at_ns) VALUES
		('d1', 'gate_check', 'flash', 'v4xs', 0, 's1', 1, 0.9, 10),
		('d2', 'gate_check', 'flash', 'v4xs', 1, 's1', 1, 0.8, 20),
		('d3', 'gate_check', 'flash', '',     0, 's2', 1, 0.6, 30);
		INSERT INTO jev_outcomes (decision_id, hook, baseline_bool, actual_bool, created_at_ns) VALUES
		('d1', 'gate_check', 1, 1, 11),
		('d2', 'gate_check', 1, 0, 21),
		('d3', 'gate_check', 1, NULL, 31);
	`)
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	rep, err := AnalyzeDB(Options{DBPath: dbPath})
	if err != nil {
		t.Fatal(err)
	}
	arms := make(map[string]HookGroupSummary)
	for _, g := range rep.HookCalibration.Groups {
		arms[g.SwarmID+":"+g.ModelArm] = g
	}
	if _, ok := arms["s1:v4xs"]; !ok {
		t.Fatalf("missing s1:v4xs group: %+v", rep.HookCalibration.Groups)
	}
	if _, ok := arms["s1:v4xs_fallback"]; !ok {
		t.Fatalf("missing s1:v4xs_fallback group: %+v", rep.HookCalibration.Groups)
	}
	baseOnly := arms["s2:primary"]
	if baseOnly.NActualLabeled != 0 || baseOnly.NBaselineOnly != 1 || baseOnly.ActualAccuracyPct != nil {
		t.Fatalf("baseline-only row must not silently populate ActualAccuracyPct: %+v", baseOnly)
	}
}

func TestRuleOfThreeThresholdsAt10_75_305(t *testing.T) {
	makeRows := func(n int) []map[string]any {
		rows := make([]map[string]any, n)
		for i := 0; i < n; i++ {
			rows[i] = map[string]any{"accepted": int64(1), "generation": int64(1)}
		}
		return rows
	}
	b10 := SummarizeCheapTierBucket("lite-10", makeRows(10))
	if b10.RuleOfThreeStatus != "insufficient_under_60" || len(b10.Warnings) == 0 || *b10.RuleOfThreeUpper95FailPct != 30.0 {
		t.Fatalf("n=10 unexpected: %+v", b10)
	}
	b75 := SummarizeCheapTierBucket("lite-75", makeRows(75))
	if b75.RuleOfThreeStatus != "warn_60_to_299" || len(b75.Warnings) == 0 {
		t.Fatalf("n=75 unexpected: %+v", b75)
	}
	b305 := SummarizeCheapTierBucket("lite-305", makeRows(305))
	if b305.RuleOfThreeStatus != "supported_300_plus" || len(b305.Warnings) != 0 {
		t.Fatalf("n=305 unexpected: %+v", b305)
	}
}

func TestReadOnlyChmod0444OpaqueProfileAndStrictCostValid(t *testing.T) {
	dbPath := createTestDB(t, testShadowSchema, testTaperSchema)
	db, _ := sql.Open("sqlite", dbPath)
	_, err := db.Exec(`INSERT INTO jev_taper_trials (trial_id, experiment_id, category, checkpoint_group, arm, initial_model, final_model, cost_estimate_usd, cost_valid, generation, accepted, created_at_ns) VALUES
		('o1', 'opaque_exp', 'cross_model', 'next', 'treatment', 'opaque-tier-a', 'opaque-tier-b', 0.5, NULL, 1, 1, 10)`)
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	if err := os.Chmod(dbPath, 0o444); err != nil {
		t.Fatal(err)
	}
	profilePath := filepath.Join(t.TempDir(), "profile.json")
	prof := map[string]any{
		"buckets": []map[string]any{
			{"id": "opaque-tier-a", "pricing_rank": 3, "checkpoint": "opaque-a"},
			{"id": "opaque-tier-b", "pricing_rank": 1, "checkpoint": "opaque-b"},
		},
	}
	b, _ := json.Marshal(prof)
	_ = os.WriteFile(profilePath, b, 0o644)

	repNonStrict, err := AnalyzeDB(Options{DBPath: dbPath, ProfilePath: profilePath, StrictCostValid: false})
	if err != nil {
		t.Fatal(err)
	}
	if repNonStrict.Cohorts[0].Arms["treatment"].NCostValid != 1 {
		t.Fatalf("non-strict should include cost_valid NULL row: %+v", repNonStrict.Cohorts[0].Arms["treatment"])
	}

	repStrict, err := AnalyzeDB(Options{DBPath: dbPath, ProfilePath: profilePath, StrictCostValid: true})
	if err != nil {
		t.Fatal(err)
	}
	tr := repStrict.Cohorts[0].Arms["treatment"]
	if tr.NCostValid != 0 || tr.NCostExcluded != 1 {
		t.Fatalf("strict-cost-valid must exclude cost_valid NULL row: %+v", tr)
	}
	if len(repStrict.CheapTierBaseline.Buckets["opaque-b"].Warnings) == 0 && len(repStrict.CheapTierBaseline.Buckets) != 0 {
		t.Logf("cheap tier buckets: %+v", repStrict.CheapTierBaseline.Buckets)
	}
}
