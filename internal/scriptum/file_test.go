package scriptum

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWorkspacePath(t *testing.T) {
	for _, name := range []string{"file", ".gitignore", "pkg/π and spaces.go", "test/.github/test"} {
		if err := validatePath(name); err != nil {
			t.Errorf("%q: %v", name, err)
		}
	}
	for _, name := range []string{"", ".", "..", "/etc/passwd", "../file", "a/../file", "file/",
		"a/./file", "pkg//file", ".git", "repo/.GiT/config", ".git./foo", ".git /foo", ".g\u200bit/config",
		"C:/file", `pkg\file`, "foo\x00", "foo\tbar", "bad\n", "\x7f", "\u009f", "\xff"} {
		if err := validatePath(name); err == nil {
			t.Errorf("accepted %q", name)
		}
	}
}

func TestWorkspaceReadAndReplace(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "pkg")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	const path, base, result = "pkg/test.go", "π\r\n", "changed\n"
	target := filepath.Join(root, path)
	if err := os.WriteFile(target, []byte(base), 0700); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	if text, err := ReadBase(root, path); err != nil || text != base {
		t.Fatalf("read %q: %v", text, err)
	}
	if err := replaceBase(root, path, base, base); err != nil {
		t.Fatal(err)
	}
	if err := replaceBase(root, path, "stale", result); err == nil {
		t.Fatal("replaced stale base")
	}
	if current, err := os.Stat(target); err != nil || !os.SameFile(before, current) {
		t.Fatal("read, no-op or stale edit replaced original file")
	}
	if err := replaceBase(root, path, base, result); err != nil {
		t.Fatal(err)
	}
	if err := replaceBase(root, path, base, result); err == nil {
		t.Fatal("reapplied stale edit")
	}
	after, err := os.Stat(target)
	if err != nil || before.Mode() != after.Mode() || os.SameFile(before, after) {
		t.Fatalf("expected atomic replacement preserving mode: %v", err)
	}
	if text, err := ReadBase(root, path); err != nil || text != result {
		t.Fatalf("read %q: %v", text, err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
		t.Fatalf("unexpected staging files: %v (%v)", entries, err)
	}
}

func TestWorkspaceRefusesAliases(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "pkg"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "pkg", "src"), []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	for link, dest := range map[string]string{"alias": "pkg", "link": "pkg/src", "loop": "loop", "outside": t.TempDir()} {
		if err := os.Symlink(dest, filepath.Join(root, link)); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{"alias/src", "link", "loop", "outside/new", "pkg", "missing"} {
		if _, err := ReadBase(root, path); err == nil {
			t.Errorf("read %q", path)
		}
		if err := replaceBase(root, path, "old", "new"); err == nil {
			t.Errorf("replaced %q", path)
		}
	}
	if _, err := ReadBase(".", "src"); err == nil {
		t.Fatal("accepted relative root")
	}
	if text, err := ReadBase(root, "pkg/src"); err != nil || text != "old" {
		t.Fatalf("source changed: %q (%v)", text, err)
	}
}

func TestWorkspaceTextLimits(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "src")
	valid := strings.Repeat("x", maxFileBytes)
	if err := os.WriteFile(target, []byte(valid), 0600); err != nil {
		t.Fatal(err)
	}
	if text, err := ReadBase(root, "src"); err != nil || text != valid {
		t.Fatalf("limit: read %d bytes (%v)", len(text), err)
	}
	for _, invalid := range []string{"x\x00y", "\xff", valid + "x"} {
		if err := replaceBase(root, "src", valid, invalid); err == nil {
			t.Error("wrote invalid text")
		}
	}
	for _, invalid := range []string{"x\x00y", "\xff", valid + "x"} {
		if err := os.WriteFile(target, []byte(invalid), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadBase(root, "src"); err == nil {
			t.Error("read invalid text")
		}
	}
}

func TestWorkspaceConcurrentPublishers(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "src"), []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	const n = 12
	start := make(chan struct{})
	done := make(chan string, n)
	for i := range n {
		go func() {
			<-start
			next := fmt.Sprintf("new %d", i)
			if err := replaceBase(root, "src", "old", next); err != nil {
				next = ""
			}
			done <- next
		}()
	}
	close(start)
	var winner string
	for range n {
		if s := <-done; s != "" {
			if winner != "" {
				t.Errorf("multiple publications: %q and %q", winner, s)
			}
			winner = s
		}
	}
	if text, err := ReadBase(root, "src"); err != nil || winner == "" || text != winner {
		t.Fatalf("read %q, expected %q: %v", text, winner, err)
	}
}

func TestWorkspaceExistingStage(t *testing.T) {
	root := t.TempDir()
	tmp := stagingName("src")
	for name, text := range map[string]string{"src": "old", tmp: "other writer"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := replaceBase(root, "src", "old", "new"); err == nil {
		t.Fatal("published over another writer's stage")
	}
	for name, expected := range map[string]string{"src": "old", tmp: "other writer"} {
		if text, err := ReadBase(root, name); err != nil || text != expected {
			t.Errorf("read %q = %q, expected %q: %v", name, text, expected, err)
		}
	}
}

func TestWorkspaceGenerationReclaimsStaleStage(t *testing.T) {
	root := t.TempDir()
	srcPath := filepath.Join(root, "src")
	if err := os.WriteFile(srcPath, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	legacyTmp := stagingName("src")
	staleGenTmp := stagingNameForGeneration("src", 1)
	for name, text := range map[string]string{legacyTmp: "legacy crash", staleGenTmp: "gen 1 crash"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	// Generation 2 reclaims both gen 0 (legacy) and gen 1 stale stages.
	if err := replaceBaseWithGeneration(root, "src", "old", "gen2", 2); err != nil {
		t.Fatalf("expected gen 2 to reclaim stale stages: %v", err)
	}
	if got, err := ReadBase(root, "src"); err != nil || got != "gen2" {
		t.Fatalf("read src = %q, err = %v", got, err)
	}
	for _, name := range []string{legacyTmp, staleGenTmp} {
		if _, err := os.Stat(filepath.Join(root, name)); !os.IsNotExist(err) {
			t.Fatalf("stale stage %q was not reclaimed (err=%v)", name, err)
		}
	}

	// Same-generation and newer-generation stages MUST NOT be reclaimed.
	for _, blockingGen := range []uint64{2, 3} {
		stage := stagingNameForGeneration("src", blockingGen)
		if err := os.WriteFile(filepath.Join(root, stage), []byte("active"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := replaceBaseWithGeneration(root, "src", "gen2", "gen2-overwrite", 2); err == nil {
			t.Fatalf("reclaimed active/newer stage gen %d from gen 2", blockingGen)
		}
		if got, err := ReadBase(root, stage); err != nil || got != "active" {
			t.Fatalf("blocking stage gen %d modified: %q (%v)", blockingGen, got, err)
		}
		_ = os.Remove(filepath.Join(root, stage))
	}

	// A symlink masquerading as a stale stage must fail closed.
	if err := os.Symlink("src", filepath.Join(root, staleGenTmp)); err != nil {
		t.Fatal(err)
	}
	if err := replaceBaseWithGeneration(root, "src", "gen2", "gen2-symlink", 2); err == nil {
		t.Fatal("accepted non-regular symlink staging entry")
	}
	if got, err := ReadBase(root, "src"); err != nil || got != "gen2" {
		t.Fatalf("source modified despite symlink stage: %q (%v)", got, err)
	}
}
