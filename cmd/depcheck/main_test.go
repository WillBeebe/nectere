package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/scripttools/depcheck"
)

func TestCLIDepcheckStaticAndBadMode(t *testing.T) {
	if code := run([]string{"--mode", "invalid"}); code != 2 {
		t.Fatalf("expected exit 2 on invalid mode, got %d", code)
	}
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoRoot := depcheck.DiscoverRepoRoot(wd)
	outDir := filepath.Join(t.TempDir(), "deps-out")
	code := run([]string{"--repo-root", repoRoot, "--mode", "static", "--compare-base", "HEAD", "--out-dir", outDir, "--json"})
	if code != 0 {
		t.Fatalf("depcheck static CLI returned exit %d, want 0", code)
	}
	if _, err := os.Stat(filepath.Join(outDir, "SHA256SUMS")); err != nil {
		t.Fatalf("expected SHA256SUMS artifact written: %v", err)
	}
}
