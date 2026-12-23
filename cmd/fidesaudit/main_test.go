package main

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func TestCLIFidesAuditMissingAndEmptyDB(t *testing.T) {
	if code := run([]string{"--db", filepath.Join(t.TempDir(), "nonexistent.db")}); code == 0 {
		t.Fatalf("expected non-zero exit for missing DB, got 0")
	}
	dbPath := filepath.Join(t.TempDir(), "empty.db")
	db, _ := sql.Open("sqlite", dbPath)
	_, _ = db.Exec("CREATE TABLE dummy (id INT)")
	_ = db.Close()

	if code := run([]string{"--db", dbPath, "--json"}); code != 0 {
		t.Fatalf("fidesaudit CLI on valid blank DB returned exit %d, want 0", code)
	}
}
