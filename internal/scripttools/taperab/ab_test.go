package taperab

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/scripttools/taperpolicy"
)

const abTaperSchema = `
CREATE TABLE IF NOT EXISTS jev_taper_trials (
	trial_id TEXT PRIMARY KEY,
	experiment_id TEXT NOT NULL,
	category TEXT NOT NULL,
	checkpoint_group TEXT NOT NULL,
	arm TEXT NOT NULL,
	mode TEXT NOT NULL DEFAULT 'ab',
	initial_model TEXT NOT NULL DEFAULT '',
	final_model TEXT NOT NULL DEFAULT '',
	notes TEXT NOT NULL DEFAULT '',
	switches_json TEXT NOT NULL DEFAULT '',
	cost_estimate_usd REAL NOT NULL DEFAULT 0,
	generation INTEGER NOT NULL DEFAULT 1,
	escalation_count INTEGER NOT NULL DEFAULT 0,
	accepted INTEGER NOT NULL DEFAULT 1,
	gen1_accepted INTEGER NOT NULL DEFAULT 1,
	cost_valid INTEGER,
	created_at_ns INTEGER NOT NULL
);
`

func TestEvaluateCacheBreakEvenAndEscalationNeverBlocked(t *testing.T) {
	idx := taperpolicy.LoadProfileIndex("")
	// Rank 3 -> 2 downgrade with 150k context and 8 calls should break even cleanly.
	down := EvaluateCacheBreakEven("pro", "flash", 150000, 8, idx)
	if !down.Allow || down.Verdict != "cache_break_even_passed" || down.FromRank != 3 || down.ToRank != 2 {
		t.Fatalf("unexpected pro->flash break-even: %+v", down)
	}
	// Rank 4 -> 3 (opus -> pro)
	opusDown := EvaluateCacheBreakEven("opus", "pro", 150000, 8, idx)
	if !opusDown.Allow || opusDown.FromRank != 4 || opusDown.ToRank != 3 || opusDown.ExpectedSavingsUSD <= 0 {
		t.Fatalf("unexpected opus->pro break-even: %+v", opusDown)
	}
	// Escalation rank 1 -> 3 must never be blocked.
	esc := EvaluateCacheBreakEven("flash-lite", "pro", 150000, 1, idx)
	if !esc.Allow || !esc.IsEscalation || esc.Verdict != "escalation_never_blocked" {
		t.Fatalf("escalation must never be blocked: %+v", esc)
	}
	// Single remaining call of huge pro->flash downgrade may fail break-even if bust > savings.
	tinyRem := EvaluateCacheBreakEven("pro", "flash", 150000, 0, idx)
	if tinyRem.Allow || tinyRem.Verdict != "no_expected_savings" {
		t.Fatalf("0 remaining calls should yield no_expected_savings: %+v", tinyRem)
	}
}

func TestRunKVAuditAndTranscriptTransitions(t *testing.T) {
	dir := t.TempDir()
	trPath := filepath.Join(dir, "transcript.jsonl")
	lines := []string{
		`{"model":"pro","input_tokens":1000,"cache_read_input_tokens":9000}`,
		`{"model":"flash","input_tokens":2000,"cache_read_input_tokens":8000}`,
		`{"model":"opus","input_tokens":9500,"cache_read_input_tokens":500}`,
	}
	_ = os.WriteFile(trPath, []byte(strings.Join(lines, "\n")+"\n"), 0o644)

	res, err := RunKVAudit(KVAuditOptions{
		TranscriptsGlob: filepath.Join(dir, "*.jsonl"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if res["total_transitions"] != 2 {
		t.Fatalf("expected 2 transitions, got %v", res["total_transitions"])
	}
	md := FormatKVAuditMarkdown(res)
	if !strings.Contains(md, "Taper v2 KV-Cache Audit") {
		t.Fatalf("unexpected markdown:\n%s", md)
	}
}

func TestCrossModelABPromotionVerdictsViaFari(t *testing.T) {
	seedCohort := func(t *testing.T, ctrlN, treatN int, ctrlGen1, treatGen1 float64, ctrlCost, treatCost float64) string {
		t.Helper()
		dbPath := filepath.Join(t.TempDir(), "ab.db")
		db, _ := sql.Open("sqlite", dbPath)
		_, _ = db.Exec(abTaperSchema)
		insertArm := func(arm string, n int, gen1Frac, cost float64) {
			nGen1 := int(float64(n) * gen1Frac)
			for i := 0; i < n; i++ {
				g := 0
				if i < nGen1 {
					g = 1
				}
				_, _ = db.Exec(`INSERT INTO jev_taper_trials (trial_id, experiment_id, category, checkpoint_group, arm, mode, cost_estimate_usd, generation, accepted, gen1_accepted, cost_valid, created_at_ns)
					VALUES (?, 'ab_test', 'cross_model', 'next', ?, 'ab', ?, 1, 1, ?, 1, ?)`,
					fmt.Sprintf("%s_%d", arm, i), arm, cost, g, 100+i)
			}
		}
		insertArm("control", ctrlN, ctrlGen1, ctrlCost)
		insertArm("treatment", treatN, treatGen1, treatCost)
		_ = db.Close()
		return dbPath
	}

	// KEEP: 35 per arm, same 80% gen1, 20% cost saved.
	keepDB := seedCohort(t, 35, 35, 0.80, 0.80, 1.00, 0.80)
	resKeep, err := RunCrossModelAB(CrossModelABOptions{DBPath: keepDB, MinTrials: 30})
	if err != nil {
		t.Fatal(err)
	}
	if ev := resKeep["evaluation"].(map[string]any); ev["verdict"] != "KEEP" {
		t.Fatalf("expected KEEP, got %+v", ev)
	}

	// TOSS on SRM (70 vs 30 at 50%: chi2=16, p<0.0001).
	srmDB := seedCohort(t, 70, 30, 0.80, 0.80, 1.00, 0.80)
	resSRM, _ := RunCrossModelAB(CrossModelABOptions{DBPath: srmDB, MinTrials: 30, TreatmentPct: 50})
	if ev := resSRM["evaluation"].(map[string]any); ev["verdict"] != "TOSS" {
		t.Fatalf("expected TOSS on SRM (70 vs 30 at 50%%), got %+v", ev)
	}

	// INSUFFICIENT_DATA (< min trials).
	insDB := seedCohort(t, 10, 10, 0.80, 0.80, 1.00, 0.80)
	resIns, _ := RunCrossModelAB(CrossModelABOptions{DBPath: insDB, MinTrials: 30})
	if ev := resIns["evaluation"].(map[string]any); ev["verdict"] != "INSUFFICIENT_DATA" {
		t.Fatalf("expected INSUFFICIENT_DATA, got %+v", ev)
	}
}

func TestEscalationProbeOscillationAudit(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "esc.db")
	db, _ := sql.Open("sqlite", dbPath)
	_, _ = db.Exec(abTaperSchema)
	_, err := db.Exec(`INSERT INTO jev_taper_trials (trial_id, experiment_id, category, checkpoint_group, arm, escalation_count, accepted, switches_json, created_at_ns) VALUES
		('e1', 'exp', 'cross_model', 'next', 'treatment', 1, 1, '[{"action":"taper_model","from_model":"pro","to_model":"flash"},{"action":"escalate","from_model":"flash","to_model":"pro"}]', 100)`)
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	res, err := RunEscalationProbe(EscalationProbeOptions{DBPath: dbPath, StartModel: "flash-lite"})
	if err != nil {
		t.Fatal(err)
	}
	hist := res["historical_escalation_audit"].(map[string]any)
	if hist["taper_then_escalated_trials"] != 1 || hist["switch_oscillations_detected"] != 1 {
		t.Fatalf("expected 1 taper_then_escalated and 1 oscillation, got %+v", hist)
	}
}

func TestCrossModelABCostUSDFallbackConsistency(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "ab_cost_usd_only.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
CREATE TABLE jev_taper_trials (
	trial_id TEXT PRIMARY KEY,
	experiment_id TEXT NOT NULL,
	category TEXT NOT NULL,
	checkpoint_group TEXT NOT NULL,
	arm TEXT NOT NULL,
	mode TEXT NOT NULL DEFAULT 'ab',
	notes TEXT NOT NULL DEFAULT '',
	cost_usd REAL NOT NULL DEFAULT 0,
	generation INTEGER NOT NULL DEFAULT 1,
	accepted INTEGER NOT NULL DEFAULT 1,
	gen1_accepted INTEGER NOT NULL DEFAULT 1,
	cost_valid INTEGER,
	created_at_ns INTEGER NOT NULL
);`)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 30; i++ {
		_, err = db.Exec(`INSERT INTO jev_taper_trials (trial_id, experiment_id, category, checkpoint_group, arm, mode, cost_usd, generation, accepted, gen1_accepted, cost_valid, created_at_ns) VALUES (?, 'legacy_cost', 'cross_model', 'next', 'control', 'ab', 1.00, 1, 1, 1, 1, ?)`,
			fmt.Sprintf("c_%d", i), 100+i)
		if err != nil {
			t.Fatal(err)
		}
		_, err = db.Exec(`INSERT INTO jev_taper_trials (trial_id, experiment_id, category, checkpoint_group, arm, mode, cost_usd, generation, accepted, gen1_accepted, cost_valid, created_at_ns) VALUES (?, 'legacy_cost', 'cross_model', 'next', 'treatment', 'ab', 0.70, 1, 1, 1, 1, ?)`,
			fmt.Sprintf("t_%d", i), 200+i)
		if err != nil {
			t.Fatal(err)
		}
	}
	_ = db.Close()

	res, err := RunCrossModelAB(CrossModelABOptions{DBPath: dbPath, MinTrials: 30})
	if err != nil {
		t.Fatal(err)
	}
	ev := res["evaluation"].(map[string]any)
	if ev["verdict"] != "KEEP" {
		t.Fatalf("expected KEEP for cost_usd-only schema with 30%% savings, got %+v", ev)
	}
	ctrl := ev["control"].(map[string]any)
	treat := ev["treatment"].(map[string]any)
	if ctrl["cost_valid_n"] != 30 || treat["cost_valid_n"] != 30 {
		t.Fatalf("expected cost_valid_n=30 for both arms on cost_usd fallback, got ctrl=%v treat=%v", ctrl["cost_valid_n"], treat["cost_valid_n"])
	}
	if ctrl["mean_cost_usd"] == nil || treat["mean_cost_usd"] == nil || ctrl["median_cost_usd"] == nil || treat["median_cost_usd"] == nil {
		t.Fatalf("expected non-nil mean/median cost_usd for both arms, got ctrl=%+v treat=%+v", ctrl, treat)
	}
}
