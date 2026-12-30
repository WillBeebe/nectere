package main

import (
	"bytes"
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

func TestNectereCIDispatch(t *testing.T) {
	repo := testRepoRoot(t)

	var out, errBuf bytes.Buffer
	if rc := runMain([]string{"bump-version", "--check"}, repo, &out, &errBuf); rc != 0 {
		t.Fatalf("bump-version --check rc=%d stderr=%s", rc, errBuf.String())
	}
	if !strings.Contains(out.String(), "version-check: OK") {
		t.Errorf("unexpected bump-version output: %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if rc := runMain([]string{"swarm-timing", "--dry-run", "--mode", "non-race", "--runs", "1"}, repo, &out, &errBuf); rc != 0 {
		t.Fatalf("swarm-timing --dry-run rc=%d stderr=%s", rc, errBuf.String())
	}
	if !strings.Contains(out.String(), "[dry-run] swarm/non-race warm:") {
		t.Errorf("unexpected dry-run output: %q", out.String())
	}

	for _, sub := range []string{"voice-manifest", "assemble-enhanced"} {
		out.Reset()
		errBuf.Reset()
		if rc := runMain([]string{sub, "--help"}, repo, &out, &errBuf); rc != 0 {
			t.Fatalf("%s --help rc=%d stderr=%s", sub, rc, errBuf.String())
		}
		if rc := runMain([]string{sub}, repo, &out, &errBuf); rc != 2 {
			t.Fatalf("%s missing args rc=%d, want 2", sub, rc)
		}
	}

	if rc := runMain([]string{"bogus"}, repo, &out, &errBuf); rc != 2 {
		t.Fatalf("expected exit 2 for unknown subcommand, got %d", rc)
	}
}
