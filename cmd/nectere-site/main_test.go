package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func testRepoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func TestNectereSiteCLI(t *testing.T) {
	repo := testRepoRoot(t)
	outDir := filepath.Join(t.TempDir(), "dist")

	var out, errBuf bytes.Buffer
	rc := runMain([]string{"build", "--repo", repo, "--out", outDir}, repo, &out, &errBuf)
	if rc != 0 {
		t.Fatalf("build rc=%d stderr=%s", rc, errBuf.String())
	}
	if !strings.Contains(out.String(), "Built "+outDir) {
		t.Errorf("unexpected build output: %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	rc = runMain([]string{"audit", "--repo", repo, outDir}, repo, &out, &errBuf)
	if rc != 0 {
		t.Fatalf("audit rc=%d stderr=%s", rc, errBuf.String())
	}
	if !strings.Contains(out.String(), "Checked public pages, links and README plates.") {
		t.Errorf("unexpected audit output: %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	rc = runMain([]string{"fides", "--check"}, filepath.Join(repo, "site", "fides"), &out, &errBuf)
	if rc != 0 {
		t.Fatalf("fides --check rc=%d stderr=%s", rc, errBuf.String())
	}
	if !strings.Contains(out.String(), "OK (14 files verified)") {
		t.Errorf("unexpected fides output: %q", out.String())
	}

	if rc := runMain([]string{"unknown-cmd"}, repo, &out, &errBuf); rc != 2 {
		t.Fatalf("expected exit 2 for unknown subcommand, got %d", rc)
	}
	_ = os.Getenv
}
