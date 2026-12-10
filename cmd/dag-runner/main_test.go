package main

import (
	"bytes"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadNectereEnvFiles(t *testing.T) {
	dir := t.TempDir()
	primary := filepath.Join(dir, "nectere.env")
	fallback := filepath.Join(dir, "hub.env")

	if err := os.WriteFile(primary, []byte(`
# comment line
NECTERE_TEST_PRIMARY="origin"
export NECTERE_TEST_EXPORT='256'
NECTERE_TEST_EXISTING=from-file
NON_NECTERE_SECRET=should-not-load
NECTERE_TEST_EMPTY=
bad-key=ignored
`), 0o600); err != nil {
		t.Fatalf("write primary: %v", err)
	}
	if err := os.WriteFile(fallback, []byte(`
NECTERE_TEST_PRIMARY=from-fallback
NECTERE_TEST_FALLBACK=upstream
`), 0o600); err != nil {
		t.Fatalf("write fallback: %v", err)
	}

	// Ensure clean test isolation.
	for _, k := range []string{"NECTERE_TEST_PRIMARY", "NECTERE_TEST_EXPORT", "NECTERE_TEST_FALLBACK", "NON_NECTERE_SECRET", "NECTERE_TEST_EMPTY"} {
		t.Setenv(k, "")
		_ = os.Unsetenv(k)
	}
	t.Setenv("NECTERE_TEST_EXISTING", "from-process")

	loadNectereEnvFiles([]string{filepath.Join(dir, "missing.env"), primary, fallback})

	if got := os.Getenv("NECTERE_TEST_PRIMARY"); got != "origin" {
		t.Fatalf("NECTERE_TEST_PRIMARY = %q, want %q", got, "origin")
	}
	if got := os.Getenv("NECTERE_TEST_EXPORT"); got != "256" {
		t.Fatalf("NECTERE_TEST_EXPORT = %q, want %q", got, "256")
	}
	if got := os.Getenv("NECTERE_TEST_FALLBACK"); got != "upstream" {
		t.Fatalf("NECTERE_TEST_FALLBACK = %q, want %q", got, "upstream")
	}
	if got := os.Getenv("NECTERE_TEST_EXISTING"); got != "from-process" {
		t.Fatalf("NECTERE_TEST_EXISTING = %q, want process env to win (%q)", got, "from-process")
	}
	if _, ok := os.LookupEnv("NON_NECTERE_SECRET"); ok {
		t.Fatalf("NON_NECTERE_SECRET must never be loaded")
	}
	if _, ok := os.LookupEnv("NECTERE_TEST_EMPTY"); ok {
		t.Fatalf("NECTERE_TEST_EMPTY should not be set when value is empty")
	}
}

func TestNectereEnvCandidatePathsOrder(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	pluginData := filepath.Join(t.TempDir(), "plugin-data")
	dataDir := filepath.Join(t.TempDir(), "data-dir")

	got := nectereEnvCandidatePaths(pluginData, dataDir)
	want := []string{
		filepath.Join(pluginData, "nectere.env"),
		filepath.Join(dataDir, "nectere.env"),
		filepath.Join(home, ".config", "antigravity", "hub.env"),
	}
	if len(got) != len(want) {
		t.Fatalf("len(paths) = %d (%v), want %d (%v)", len(got), got, len(want), want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("paths[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestLoadNectereEnvFilesPermissionDeniedLogsHint(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("cannot reliably trigger EACCES with chmod 0000 as root")
	}
	dir := t.TempDir()
	primary := filepath.Join(dir, "nectere.env")
	denied := filepath.Join(dir, "hub.env")

	if err := os.WriteFile(primary, []byte("NECTERE_TEST_SANDBOX_FALLBACK=from-plugin-data\n"), 0o600); err != nil {
		t.Fatalf("write primary: %v", err)
	}
	if err := os.WriteFile(denied, []byte("NECTERE_TEST_SANDBOX_DENIED=should-not-read\n"), 0o000); err != nil {
		t.Fatalf("write denied: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(denied, 0o600) })

	for _, k := range []string{"NECTERE_TEST_SANDBOX_FALLBACK", "NECTERE_TEST_SANDBOX_DENIED"} {
		t.Setenv(k, "")
		_ = os.Unsetenv(k)
	}

	var logBuf bytes.Buffer
	origOut := log.Writer()
	log.SetOutput(&logBuf)
	t.Cleanup(func() { log.SetOutput(origOut) })

	loadNectereEnvFiles([]string{primary, denied})

	if got := os.Getenv("NECTERE_TEST_SANDBOX_FALLBACK"); got != "from-plugin-data" {
		t.Fatalf("NECTERE_TEST_SANDBOX_FALLBACK = %q, want %q", got, "from-plugin-data")
	}
	if _, ok := os.LookupEnv("NECTERE_TEST_SANDBOX_DENIED"); ok {
		t.Fatalf("NECTERE_TEST_SANDBOX_DENIED should not be loaded from unreadable file")
	}
	logs := logBuf.String()
	if !strings.Contains(logs, "[dag-runner] sandbox_hint:") ||
		!strings.Contains(logs, denied) ||
		!strings.Contains(logs, primary) {
		t.Fatalf("expected sandbox_hint log mentioning %q and %q, got:\n%s", denied, primary, logs)
	}
}
