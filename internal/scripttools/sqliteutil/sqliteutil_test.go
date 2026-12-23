package sqliteutil

import (
	"database/sql"
	"math"
	"os"
	"path/filepath"
	"testing"
)

func TestOpenReadOnlyAndHelpers(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "sample.db")

	rw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open rw sqlite: %v", err)
	}
	if _, err := rw.Exec(`CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, score REAL);
		INSERT INTO items (id, name, score) VALUES (1, 'alpha', 0.75);`); err != nil {
		t.Fatalf("seed db: %v", err)
	}
	_ = rw.Close()

	if err := os.Chmod(dbPath, 0o444); err != nil {
		t.Fatalf("chmod 0444: %v", err)
	}

	ro, err := OpenReadOnly(dbPath)
	if err != nil {
		t.Fatalf("OpenReadOnly(0444): %v", err)
	}
	defer ro.Close()

	ok, err := HasTable(ro, "items")
	if err != nil || !ok {
		t.Fatalf("HasTable(items) = %v, %v; want true, nil", ok, err)
	}
	cols, err := TableColumns(ro, "items")
	if err != nil || !HasColumn(cols, "score") {
		t.Fatalf("TableColumns = %v, err=%v", cols, err)
	}
	rows, err := QueryMaps(ro, "SELECT id, name, score FROM items")
	if err != nil || len(rows) != 1 {
		t.Fatalf("QueryMaps = %v, err=%v", rows, err)
	}
	if Str(rows[0], "name") != "alpha" || Float(rows[0], "score", 0) != 0.75 {
		t.Fatalf("unexpected decoded row: %v", rows[0])
	}
	if _, err := ro.Exec("INSERT INTO items (id, name, score) VALUES (2, 'beta', 0.5)"); err == nil {
		t.Fatal("expected read-only query_only database to reject write")
	}
}

func TestComputeTwoArmSRM(t *testing.T) {
	_, pBal, detBal := ComputeTwoArmSRM(50, 50, 50.0, 0.001)
	if detBal || math.Abs(pBal-1.0) > 1e-9 {
		t.Fatalf("balanced 50/50 got p=%v det=%v", pBal, detBal)
	}
	chi2, pSkew, detSkew := ComputeTwoArmSRM(90, 10, 50.0, 0.001)
	if !detSkew || pSkew >= 0.001 || chi2 <= 10 {
		t.Fatalf("skewed 90/10 expected SRM detection, got chi2=%v p=%v det=%v", chi2, pSkew, detSkew)
	}
}
