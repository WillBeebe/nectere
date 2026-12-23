package main

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"
)

func TestCLITaperToolsSubcommands(t *testing.T) {
	if code := run([]string{}); code != 2 {
		t.Fatalf("expected exit 2 when no subcommand/mode given, got %d", code)
	}
	if code := run([]string{"kv-probe", "--dry-run", "--json"}); code != 0 {
		t.Fatalf("kv-probe --dry-run exit %d, want 0", code)
	}
	if code := run([]string{"escalation-probe", "--dry-run", "--json"}); code != 0 {
		t.Fatalf("escalation-probe --dry-run exit %d, want 0", code)
	}

	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "empty.db")
	db, _ := sql.Open("sqlite", dbPath)
	_, _ = db.Exec("CREATE TABLE dummy (id INT)")
	_ = db.Close()

	if code := run([]string{"replay", "--db", dbPath, "--json"}); code != 0 {
		t.Fatalf("replay CLI exit %d, want 0", code)
	}
	if code := run([]string{"--mode", "replay", "--db", dbPath, "--json"}); code != 0 {
		t.Fatalf("--mode replay CLI exit %d, want 0", code)
	}
	if code := run([]string{"--mode=replay", "--db", dbPath, "--strict-cost-valid", "--expected-treatment-pct", "50", "--json"}); code != 0 {
		t.Fatalf("--mode=replay with replay flags exit %d, want 0", code)
	}

	// Happy path --out and --out-md write
	outJSON := filepath.Join(tmpDir, "out", "audit.json")
	outMD := filepath.Join(tmpDir, "out", "audit.md")
	if code := run([]string{"--mode", "kv-audit", "--out", outJSON, "--out-md", outMD, "--json"}); code != 0 {
		t.Fatalf("kv-audit with --out/--out-md exit %d, want 0", code)
	}
	if _, err := os.Stat(outJSON); err != nil {
		t.Fatalf("expected --out file written: %v", err)
	}
	if _, err := os.Stat(outMD); err != nil {
		t.Fatalf("expected --out-md file written: %v", err)
	}

	// Propagated write errors when --out or --out-md points at a directory
	badDir := filepath.Join(tmpDir, "existing_dir")
	if err := os.MkdirAll(badDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if code := run([]string{"--mode", "kv-audit", "--out", badDir, "--json"}); code == 0 {
		t.Fatalf("expected non-zero exit when --out fails to write to directory, got 0")
	}
	if code := run([]string{"--mode", "kv-audit", "--out-md", badDir, "--json"}); code == 0 {
		t.Fatalf("expected non-zero exit when --out-md fails to write to directory, got 0")
	}
}
