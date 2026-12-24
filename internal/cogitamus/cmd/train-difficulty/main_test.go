package main

import (
	"database/sql"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

func TestTrainDifficultyCLIWithBootstrapJSONAndSQLite(t *testing.T) {
	dir := t.TempDir()
	outF32 := filepath.Join(dir, "difficulty_test.f32")
	jsonPath := filepath.Join(dir, "obs.json")
	dbPath := filepath.Join(dir, "run_history.db")

	if err := os.WriteFile(jsonPath, []byte(`[{"turns":5,"rework":1,"compile_ms":32000,"owned_paths":["a.go","b.go"]}]`), 0o600); err != nil {
		t.Fatalf("write json: %v", err)
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE task_runs (turns INTEGER, compile_ms INTEGER, read_only INTEGER); INSERT INTO task_runs VALUES (1, 400, 1);`); err != nil {
		t.Fatalf("seed sqlite: %v", err)
	}
	_ = db.Close()

	cmd := exec.Command("go", "run", ".",
		"-bootstrap",
		"-json", jsonPath,
		"-db", dbPath,
		"-seed", "42",
		"-epochs", "25",
		"-out", outF32,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("train-difficulty CLI failed: %v\n%s", err, string(out))
	}
	if !strings.Contains(string(out), `"model_sha256"`) || !strings.Contains(string(out), `"samples": 742`) {
		t.Fatalf("unexpected CLI output:\n%s", string(out))
	}

	fi, err := os.Stat(outF32)
	if err != nil || fi.Size() != 4128 {
		t.Fatalf("expected 4128-byte .f32 artifact, got stat=%v err=%v", fi, err)
	}

	verifyCmd := exec.Command("go", "run", ".",
		"-bootstrap",
		"-json", jsonPath,
		"-db", dbPath,
		"-seed", "42",
		"-epochs", "25",
		"-out", outF32,
		"-verify",
	)
	if vOut, vErr := verifyCmd.CombinedOutput(); vErr != nil {
		t.Fatalf("train-difficulty -verify failed: %v\n%s", vErr, string(vOut))
	}
}
