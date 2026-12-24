package difficultytrain

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"

	_ "modernc.org/sqlite"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/difficulty"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training"
)

func TestDifficultyTrainerReproducibleAndMatchesEmbeddedV1(t *testing.T) {
	t.Parallel()
	samples := DefaultDifficultyBootstrapSamples()
	if len(samples) < 500 {
		t.Fatalf("expected >=500 bootstrap samples, got %d", len(samples))
	}

	cfg := DifficultyTrainConfig{
		Seed:   DefaultDifficultyTrainSeed,
		Epochs: DefaultDifficultyTrainEpochs,
	}
	b1, rep1, err := TrainDifficultyModel(samples, cfg)
	if err != nil {
		t.Fatalf("TrainDifficultyModel run 1: %v", err)
	}
	b2, rep2, err := TrainDifficultyModel(samples, cfg)
	if err != nil {
		t.Fatalf("TrainDifficultyModel run 2: %v", err)
	}
	if !bytes.Equal(b1, b2) || rep1.ModelSHA256 != rep2.ModelSHA256 {
		t.Fatalf("non-deterministic training output: %s != %s", rep1.ModelSHA256, rep2.ModelSHA256)
	}
	if len(b1) >= 64*1024 || len(b1) < 1024 {
		t.Fatalf("unexpected model byte size %d", len(b1))
	}
	if rep1.TierAccuracy < 0.90 || rep1.CompileHeavyAccuracy < 0.95 || rep1.SplitAccuracy < 0.95 || rep1.SplitRecall < 0.85 || rep1.ScoreMAE > 5.0 {
		t.Fatalf("training accuracy below expectations: %+v", rep1)
	}

	// Verify the checked-in difficulty_v1.f32 artifact decodes cleanly, meets size
	// bounds, and matches the embedded ModelSHA256 (pre-release retrains may include
	// real settled run-history observations in addition to bootstrap priors).
	embeddedPath := filepath.Join("..", "..", "difficulty", "difficulty_v1.f32")
	onDisk, err := os.ReadFile(embeddedPath)
	if err != nil {
		t.Fatalf("read %s: %v", embeddedPath, err)
	}
	if len(onDisk) >= 64*1024 || len(onDisk) < 1024 {
		t.Fatalf("unexpected on-disk difficulty_v1.f32 byte size %d", len(onDisk))
	}
	if _, err := difficulty.DecodeModel(onDisk); err != nil {
		t.Fatalf("on-disk difficulty_v1.f32 failed DecodeModel: %v", err)
	}
	if hex.EncodeToString(sha256Sum(onDisk)) != difficulty.ModelSHA256() {
		t.Fatalf("difficulty.ModelSHA256 mismatch")
	}
}

func sha256Sum(b []byte) []byte {
	s := sha256.Sum256(b)
	return s[:]
}

func TestLoadDifficultySamplesFromJSONAndNDJSON(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// JSON array (routing-observations-v1.json format + features + settled/unsettled mix).
	arrPath := filepath.Join(dir, "routing-observations-v1.json")
	arrPayload := `[
		{
			"id": "obs-1",
			"state": "completed",
			"reported": true,
			"turns": 6,
			"rework": 1,
			"dissent": true,
			"compile_ms": 42000,
			"peak_rss_mb": 780,
			"owned_paths": ["internal/swarm/a.go", "internal/swarm/a_test.go", "internal/decisions/b.go", "go.mod"]
		},
		{
			"id": "obs-unsettled",
			"state": "running",
			"reported": false
		},
		{
			"id": "obs-ro",
			"state": "settled",
			"reported": true,
			"turns": 2,
			"work_ms": 1200,
			"features": {
				"OwnedPathsCount": 2,
				"DistinctSubreposCount": 1,
				"ReadOnly": true
			}
		}
	]`
	if err := os.WriteFile(arrPath, []byte(arrPayload), 0o600); err != nil {
		t.Fatalf("write json array: %v", err)
	}
	arrSamples, err := LoadDifficultySamplesFromJSON(arrPath)
	if err != nil {
		t.Fatalf("LoadDifficultySamplesFromJSON array: %v", err)
	}
	if len(arrSamples) != 2 {
		t.Fatalf("expected 2 settled samples (skipping unsettled), got %d", len(arrSamples))
	}
	if !arrSamples[0].PredictedCompileHeavy || !arrSamples[0].Features.TouchesGoModOrCI || arrSamples[0].DifficultyScore < 65 {
		t.Fatalf("unexpected heavy sample from json observation: %+v", arrSamples[0])
	}
	if arrSamples[1].PredictedCompileHeavy || arrSamples[1].SplitCandidate {
		t.Fatalf("read_only invariant violated on json sample: %+v", arrSamples[1])
	}

	// NDJSON stream.
	ndPath := filepath.Join(dir, "obs.ndjson")
	ndPayload := `{"turns":1,"compile_ms":500,"read_only":true,"owned_paths_count":1}
{"turns":9,"rework":2,"witness_dissents":1,"compile_ms":65000,"peak_rss_mb":950,"owned_paths_count":6,"distinct_subrepos_count":3,"touches_go_files":true,"touches_fari_files":true}
`
	if err := os.WriteFile(ndPath, []byte(ndPayload), 0o600); err != nil {
		t.Fatalf("write ndjson: %v", err)
	}
	ndSamples, err := LoadDifficultySamplesFromJSON(ndPath)
	if err != nil {
		t.Fatalf("LoadDifficultySamplesFromJSON ndjson: %v", err)
	}
	if len(ndSamples) != 2 {
		t.Fatalf("expected 2 ndjson samples, got %d", len(ndSamples))
	}

	// Symlink rejection.
	linkPath := filepath.Join(dir, "link.json")
	if err := os.Symlink(arrPath, linkPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := LoadDifficultySamplesFromJSON(linkPath); !errors.Is(err, training.ErrSymlinkRejected) {
		t.Fatalf("expected training.ErrSymlinkRejected, got %v", err)
	}
}

func TestLoadDifficultySamplesFromSQLiteTolerantIntrospection(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	// 1. DB with unrelated table only (missing expected tables -> clean empty skip, no error/panic).
	emptyDBPath := filepath.Join(dir, "unrelated.db")
	dbEmpty, err := sql.Open("sqlite", emptyDBPath)
	if err != nil {
		t.Fatalf("open empty sqlite: %v", err)
	}
	if _, err := dbEmpty.Exec(`CREATE TABLE other_table (id TEXT PRIMARY KEY, val TEXT);`); err != nil {
		t.Fatalf("create unrelated table: %v", err)
	}
	_ = dbEmpty.Close()

	skipSamples, err := LoadDifficultySamplesFromSQLite(emptyDBPath)
	if err != nil || len(skipSamples) != 0 {
		t.Fatalf("expected clean skip on missing tables, got samples=%d err=%v", len(skipSamples), err)
	}

	// 2. Real run_history.db schema: history_runs.summary_json + partial task_runs columns.
	histDBPath := filepath.Join(dir, "run_history.db")
	dbHist, err := sql.Open("sqlite", histDBPath)
	if err != nil {
		t.Fatalf("open history sqlite: %v", err)
	}
	_, err = dbHist.Exec(`
		CREATE TABLE history_runs (
			swarm_id TEXT PRIMARY KEY,
			status TEXT NOT NULL,
			summary_json BLOB NOT NULL
		);
		INSERT INTO history_runs (swarm_id, status, summary_json) VALUES
			('swm-1', 'completed', '{"tasks":[{"turns":7,"rework":1,"compile_ms":52000,"owned_paths_count":5,"distinct_subrepos_count":3,"touches_go_files":true}]}'),
			('swm-bad', 'completed', 'not-valid-json');
		CREATE TABLE task_runs (
			task_id TEXT PRIMARY KEY,
			turns INTEGER,
			rework INTEGER,
			compile_ms INTEGER,
			owned_paths_count INTEGER,
			read_only INTEGER
		);
		INSERT INTO task_runs (task_id, turns, rework, compile_ms, owned_paths_count, read_only) VALUES
			('t-1', 2, 0, 800, 1, 1),
			('t-2', 8, 2, 70000, 6, 0);
	`)
	if err != nil {
		t.Fatalf("populate sqlite db: %v", err)
	}
	_ = dbHist.Close()

	got, err := LoadDifficultySamplesFromSQLite(histDBPath)
	if err != nil {
		t.Fatalf("LoadDifficultySamplesFromSQLite: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 tolerant samples from history_runs + task_runs, got %d", len(got))
	}
	var sawReadOnly, sawSplitCandidate bool
	for _, s := range got {
		if s.Features.ReadOnly {
			sawReadOnly = true
			if s.PredictedCompileHeavy || s.SplitCandidate {
				t.Fatalf("read_only invariant violated in sqlite sample: %+v", s)
			}
		} else if s.SplitCandidate {
			sawSplitCandidate = true
		}
	}
	if !sawReadOnly || !sawSplitCandidate {
		t.Fatalf("expected both read_only and split_candidate sqlite samples, got %+v", got)
	}

	// 3. Invalid non-sqlite file returns error cleanly without panic.
	badFile := filepath.Join(dir, "corrupt.db")
	if err := os.WriteFile(badFile, []byte("not a sqlite header"), 0o600); err != nil {
		t.Fatalf("write corrupt file: %v", err)
	}
	if _, err := LoadDifficultySamplesFromSQLite(badFile); err == nil {
		t.Fatal("expected error for invalid sqlite file")
	}

	// 4. Symlink rejection on SQLite path.
	linkDB := filepath.Join(dir, "link.db")
	if err := os.Symlink(histDBPath, linkDB); err != nil {
		t.Fatalf("symlink db: %v", err)
	}
	if _, err := LoadDifficultySamplesFromSQLite(linkDB); !errors.Is(err, training.ErrSymlinkRejected) {
		t.Fatalf("expected training.ErrSymlinkRejected, got %v", err)
	}
}
