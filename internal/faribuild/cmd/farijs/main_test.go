package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return filepath.Clean(filepath.Join("..", "..", "..", ".."))
		}
		dir = parent
	}
}

func TestCheckedInFariuiESMDigestsAndBarrelMatchRepo(t *testing.T) {
	t.Setenv("FARIC", "")
	t.Setenv("PATH", "")

	root := repoRoot(t)
	var out bytes.Buffer
	if err := run([]string{"-repo", root, "-check", "-v"}, &out); err != nil {
		t.Fatalf("farijs -check failed: %v", err)
	}
	text := out.String()
	for _, want := range []string{
		"archive_examples_shell.mjs",
		"archive_explorer_shell.mjs",
		"bg_theme.mjs",
		"example_card.mjs",
		"showcase_aurora.mjs",
		"style_picker.mjs",
		"theme_picker.mjs",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("expected %q in farijs -check output:\n%s", want, text)
		}
	}

	idxJS, err := os.ReadFile(filepath.Join(root, defaultOutDir, "index.mjs"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(idxJS), `from "./host.mjs"`) {
		t.Errorf("expected index.mjs to re-export ./host.mjs")
	}
	idxDTS, err := os.ReadFile(filepath.Join(root, defaultOutDir, "index.d.ts"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(idxDTS), `from "./host"`) {
		t.Errorf("expected index.d.ts to re-export ./host")
	}
}

func TestFariuiESMWithBuiltCompilerAndStaleDetection(t *testing.T) {
	if _, err := faribuild.ResolveFariWireDir(""); err != nil {
		t.Skipf("sibling fari/wire unavailable: %v", err)
	}
	root := repoRoot(t)
	tmpOut := t.TempDir()

	var out bytes.Buffer
	if err := run([]string{"-repo", root, "-out", tmpOut, "-v"}, &out); err != nil {
		t.Fatalf("farijs generate into temp outdir failed: %v", err)
	}
	if err := run([]string{"-repo", root, "-out", tmpOut, "-check"}, &out); err != nil {
		t.Fatalf("farijs -check after generation failed: %v", err)
	}

	// Mutate generated .mjs and verify both compiler check and offline check catch drift.
	bgPath := filepath.Join(tmpOut, "bg_theme.mjs")
	orig, err := os.ReadFile(bgPath)
	if err != nil {
		t.Fatal(err)
	}
	// Verify checked-in host runtime is preserved untouched by farijs -out.
	sentinelPath := filepath.Join(tmpOut, "host.mjs")
	if err := os.WriteFile(sentinelPath, []byte("// sentinel host\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"-repo", root, "-out", tmpOut}, &bytes.Buffer{}); err != nil {
		t.Fatalf("second farijs generate failed: %v", err)
	}
	sentinelGot, err := os.ReadFile(sentinelPath)
	if err != nil || string(sentinelGot) != "// sentinel host\n" {
		t.Fatalf("farijs overwrote host.mjs: got %q, err=%v", sentinelGot, err)
	}
	corrupt := bytes.Replace(orig, []byte("// Source SHA256: "), []byte("// Source SHA256: 0"), 1)
	if bytes.Equal(corrupt, orig) {
		t.Fatal("failed to corrupt Source SHA256 line")
	}
	if err := os.WriteFile(bgPath, corrupt, 0644); err != nil {
		t.Fatal(err)
	}

	t.Setenv("FARIC", "")
	t.Setenv("PATH", "")
	if err := run([]string{"-repo", root, "-out", tmpOut, "-check"}, &bytes.Buffer{}); err == nil {
		t.Fatal("expected offline farijs -check to reject stale Source SHA256")
	}
}
