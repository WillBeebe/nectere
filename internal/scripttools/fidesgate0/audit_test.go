package fidesgate0

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const testGate0ShadowSchema = `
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
	initial_difficulty REAL NOT NULL DEFAULT 0.5,
	accepted INTEGER NOT NULL DEFAULT 0,
	gen1_accepted INTEGER NOT NULL DEFAULT 0,
	cost_valid INTEGER,
	created_at_ns INTEGER NOT NULL
);
`

func TestBlankAndEmptySchemaDBInsufficientData(t *testing.T) {
	dir := t.TempDir()
	blankDB := filepath.Join(dir, "blank.db")
	db, _ := sql.Open("sqlite", blankDB)
	_, _ = db.Exec("CREATE TABLE dummy (x INTEGER)")
	_ = db.Close()

	repBlank, err := RunAudit(AuditOptions{DBPath: blankDB})
	if err != nil {
		t.Fatal(err)
	}
	if repBlank.Verdict != VerdictInsufficient || repBlank.Counts.TotalRowsScanned != 0 {
		t.Fatalf("blank DB unexpected: %+v", repBlank)
	}

	emptyDB := filepath.Join(dir, "empty.db")
	db2, _ := sql.Open("sqlite", emptyDB)
	_, _ = db2.Exec(testGate0ShadowSchema)
	_ = db2.Close()

	repEmpty, err := RunAudit(AuditOptions{DBPath: emptyDB})
	if err != nil {
		t.Fatal(err)
	}
	if repEmpty.Verdict != VerdictInsufficient || repEmpty.Counts.EligibleCells != 0 {
		t.Fatalf("empty schema DB unexpected: %+v", repEmpty)
	}
}

func TestReadOnlyChmod0444LinkedObservationDedupAndHappyPath(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "jev_shadow.db")
	db, _ := sql.Open("sqlite", dbPath)
	_, err := db.Exec(testGate0ShadowSchema)
	if err != nil {
		t.Fatal(err)
	}
	// 32 trials in one cell + 1 linked observation per trial (must deduplicate and not double count)
	for i := 0; i < 32; i++ {
		tid := fmt.Sprintf("trial_%02d", i)
		did := fmt.Sprintf("dec_%02d", i)
		acc := 1
		if i%3 == 0 {
			acc = 0
		}
		_, err := db.Exec(`INSERT INTO jev_taper_trials (trial_id, experiment_id, category, checkpoint_group, arm, swarm_id, task_name, mode, strategy, initial_model, start_decision_id, accepted, initial_difficulty, created_at_ns)
			VALUES (?, 'exp1', 'cat1', 'grp1', 'treatment', 's1', ?, 'ab', 'default_strat', 'flash', ?, ?, 0.8, ?)`,
			tid, fmt.Sprintf("task_%02d", i), did, acc, 1000+i)
		if err != nil {
			t.Fatal(err)
		}
		_, err = db.Exec(`INSERT INTO jev_observations (decision_id, hook, swarm_id, task_name, predicted_bool, confidence, created_at_ns)
			VALUES (?, 'start_taper', 's1', ?, 1, 0.8, ?)`,
			did, fmt.Sprintf("task_%02d", i), 1000+i)
		if err != nil {
			t.Fatal(err)
		}
		_, err = db.Exec(`INSERT INTO jev_outcomes (decision_id, hook, actual_bool, created_at_ns) VALUES (?, 'start_taper', 1, ?)`,
			did, 1005+i)
		if err != nil {
			t.Fatal(err)
		}
	}
	_ = db.Close()

	if err := os.Chmod(dbPath, 0o444); err != nil {
		t.Fatal(err)
	}
	rep, err := RunAudit(AuditOptions{DBPath: dbPath})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Counts.TotalRowsScanned != 32 || rep.Verdict != VerdictPass {
		t.Fatalf("expected 32 deduplicated trials and PASS_TO_E_T08_1, got scanned=%d verdict=%s reasons=%v",
			rep.Counts.TotalRowsScanned, rep.Verdict, rep.KillReasons)
	}
}

func TestJSONLF1SparsityKillAndMinCellAttempts(t *testing.T) {
	jsonlPath := filepath.Join(t.TempDir(), "attempts.jsonl")
	var lines []string
	for i := 0; i < 20; i++ {
		dom := "seen_domain"
		conf := 0.8
		if i >= 14 {
			dom = fmt.Sprintf("unseen_domain_%d", i)
			conf = 0.1
		}
		row := map[string]any{
			"attempt_id": fmt.Sprintf("a_%02d", i),
			"hook":       "route_hook",
			"task_kind":  "worker_task",
			"domain":     dom,
			"confidence": conf,
			"accepted":   true,
			"timestamp_ns": 1000 + i,
		}
		b, _ := json.Marshal(row)
		lines = append(lines, string(b))
	}
	_ = os.WriteFile(jsonlPath, []byte(strings.Join(lines, "\n")+"\n"), 0o644)

	// Default min_cell_attempts=30 -> INSUFFICIENT_DATA
	repIns, err := RunAudit(AuditOptions{JSONLPath: jsonlPath})
	if err != nil {
		t.Fatal(err)
	}
	if repIns.Verdict != VerdictInsufficient {
		t.Fatalf("expected INSUFFICIENT_DATA with default min=30, got %+v", repIns)
	}

	// Custom min_cell_attempts=20 -> F1 KILL_EARLY
	repKill, err := RunAudit(AuditOptions{JSONLPath: jsonlPath, MinCellAttempts: 20})
	if err != nil {
		t.Fatal(err)
	}
	if repKill.Verdict != VerdictKill || repKill.Gates.F1Sparsity.Passed {
		t.Fatalf("expected F1 KILL_EARLY, got verdict=%s f1=%+v", repKill.Verdict, repKill.Gates.F1Sparsity)
	}
}

func TestJSONLF5StabilityKillAndExactBoundaries(t *testing.T) {
	jsonlPath := filepath.Join(t.TempDir(), "boundary.jsonl")
	// 20 attempts total, 14 train / 6 heldout (3/10=0.30 boundary if 10 heldout -> let's use 30 total with trainFrac 0.666 -> 20 train, 10 heldout; 3 covered = 0.30 exact!)
	// Plus 20 multi-record keys with 1 flipped = 1/20 = 0.05 exact!
	var lines []string
	for k := 0; k < 20; k++ {
		lbl1 := "accepted"
		lbl2 := "accepted"
		if k == 0 {
			lbl2 = "rejected" // 1/20 = 0.05 exact boundary -> should PASS
		}
		dom := "shared_dom"
		if k >= 10 && k < 17 {
			dom = fmt.Sprintf("novel_%d", k) // 7 unseen in heldout out of 10 -> 3/10 = 0.30 exact boundary!
		}
		for repIdx, lbl := range []string{lbl1, lbl2} {
			row := map[string]any{
				"attempt_id":   fmt.Sprintf("b_%02d_%d", k, repIdx),
				"attempt_key":  fmt.Sprintf("key_%02d", k),
				"hook":         "h1",
				"task_kind":    "tk1",
				"domain":       dom,
				"confidence":   0.85,
				"outcome":      lbl,
				"timestamp_ns": 100 + k*10 + repIdx,
			}
			b, _ := json.Marshal(row)
			lines = append(lines, string(b))
		}
	}
	_ = os.WriteFile(jsonlPath, []byte(strings.Join(lines, "\n")+"\n"), 0o644)

	rep, err := RunAudit(AuditOptions{JSONLPath: jsonlPath, MinCellAttempts: 10, TrainFrac: 0.50})
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(rep.Gates.F1Sparsity.HeldoutCoverage-0.30) > 1e-9 {
		t.Fatalf("expected exact 0.30 heldout coverage, got %v", rep.Gates.F1Sparsity.HeldoutCoverage)
	}
	if math.Abs(rep.Gates.F5LabelStability.MaxLabelFlipRate-0.05) > 1e-9 {
		t.Fatalf("expected exact 0.05 flip rate, got %v", rep.Gates.F5LabelStability.MaxLabelFlipRate)
	}
	if rep.Verdict != VerdictPass {
		t.Fatalf("exact 0.30 F1 and 0.05 F5 boundaries must PASS_TO_E_T08_1, got %s (%v)", rep.Verdict, rep.KillReasons)
	}
}

func TestWALModeObservationsOnlyF5FlipKill(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "wal.db")
	db, _ := sql.Open("sqlite", dbPath)
	_, err := db.Exec("PRAGMA journal_mode=WAL; " + testGate0ShadowSchema)
	if err != nil {
		t.Fatal(err)
	}
	// 32 paired observations across 16 tasks where 2 tasks flip outcomes (2/16 = 12.5% > 0.05)
	for i := 0; i < 16; i++ {
		for rev := 0; rev < 2; rev++ {
			did := fmt.Sprintf("obs_%02d_%d", i, rev)
			tname := fmt.Sprintf("task_%02d", i)
			actual := 1
			if i < 2 && rev == 1 {
				actual = 0
			}
			_, _ = db.Exec(`INSERT INTO jev_observations (decision_id, hook, question_type, swarm_id, task_name, predicted_bool, confidence, created_at_ns)
				VALUES (?, 'review_gate', 'code_review', 'sw1', ?, 1, 0.85, ?)`,
				did, tname, 1000+i*10+rev)
			_, _ = db.Exec(`INSERT INTO jev_outcomes (decision_id, hook, actual_bool, created_at_ns) VALUES (?, 'review_gate', ?, ?)`,
				did, actual, 1000+i*10+rev)
		}
	}
	// Leave DB open in WAL mode (don't truncate WAL) to test read-only WAL reading!
	defer db.Close()

	rep, err := RunAudit(AuditOptions{DBPath: dbPath, MinCellAttempts: 10})
	if err != nil {
		t.Fatalf("WAL audit error: %v", err)
	}
	if rep.Verdict != VerdictKill || rep.Gates.F5LabelStability.Passed {
		t.Fatalf("expected WAL F5 KILL_EARLY, got verdict=%s f5=%+v", rep.Verdict, rep.Gates.F5LabelStability)
	}
}

func TestTextDisclaimerAndMissingDBError(t *testing.T) {
	if _, err := RunAudit(AuditOptions{DBPath: filepath.Join(t.TempDir(), "missing.db")}); err == nil {
		t.Fatal("expected error for missing DB")
	}
	txt := FormatTextReport(AuditReport{
		SchemaVersion: SchemaVersion,
		Disclaimer:    TextDisclaimer,
		Verdict:       VerdictInsufficient,
	})
	if !strings.Contains(txt, "DISCLAIMER") || !strings.Contains(txt, "NOT causal") {
		t.Fatalf("text report missing observational disclaimer:\n%s", txt)
	}
}
