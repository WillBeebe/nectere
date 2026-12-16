package scriptum

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestUnifiedDiff(t *testing.T) {
	if got := unifiedDiff("f", "same", "same"); got != "" {
		t.Fatalf("unchanged file produced %q", got)
	}
	want := "--- a/f\n+++ b/f\n@@ -1,3 +1,3 @@\n start\n-before\n+after\n end\n\\ No newline at end of file\n"
	if got := unifiedDiff("f", "start\nbefore\nend", "start\nafter\nend"); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestUnifiedDiffGitApply(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	gap := strings.Repeat("unchanged\n", 10_000)
	for _, tc := range []struct {
		name, path, before, after string
		hunks                     int
	}{
		{"empty base", "empty", "", "first", 1},
		{"empty result", "empty", "last\n", "", 1},
		{"CRLF", "f", "a\r\nb\r\nc\r\n", "a\r\nnew\r\nc\r\n", 1},
		{"final LF", "f", "same", "same\n", 1},
		{"context without LF", "f", "a\nlast", "x\ny\nlast", 1},
		{"quoted path", `some dir/α "β".txt`, "a\n", "β", 1},
		{"mixed edits", "mixed", "a\nb\nc\nd\ne\nf\n", "b\na\nb\nd\nf\ng\n", 1},
		{"distant edits", "large", "a\n" + gap + "b\n", "x\ny\n" + gap + "z\n", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			file := filepath.Join(dir, tc.path)
			if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(file, []byte(tc.before), 0600); err != nil {
				t.Fatal(err)
			}
			patch := unifiedDiff(tc.path, tc.before, tc.after)
			if strings.Count(patch, "\n@@ -") != tc.hunks || len(patch) > 512 {
				t.Fatalf("expected %d compact hunks, got %d bytes", tc.hunks, len(patch))
			}
			cmd := exec.Command("git", "apply", "--whitespace=nowarn", "-")
			cmd.Dir, cmd.Stdin = dir, strings.NewReader(patch)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("git apply failed: %v\n%s\n%s", err, out, patch)
			}
			got, err := os.ReadFile(file)
			if err != nil || string(got) != tc.after {
				t.Fatalf("applied content mismatch (%v)\n%s", err, patch)
			}
		})
	}
}
