package main

import (
	"bytes"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func drReq(t *testing.T, ok bool, msg string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(msg, args...)
	}
}

func unsetTestEnvs(t *testing.T, keys ...string) {
	t.Helper()
	for _, k := range keys {
		t.Setenv(k, "")
		_ = os.Unsetenv(k)
	}
}

func TestLoadNectereEnvFiles(t *testing.T) {
	dir := t.TempDir()
	primary, fallback := filepath.Join(dir, "nectere.env"), filepath.Join(dir, "hub.env")
	drReq(t, os.WriteFile(primary, []byte("# comment\nNECTERE_TEST_PRIMARY=\"origin\"\nexport NECTERE_TEST_EXPORT='256'\nNECTERE_TEST_EXISTING=from-file\nNON_NECTERE_SECRET=should-not-load\nNECTERE_TEST_EMPTY=\nbad-key=ignored\n"), 0o600) == nil, "write primary")
	drReq(t, os.WriteFile(fallback, []byte("NECTERE_TEST_PRIMARY=from-fallback\nNECTERE_TEST_FALLBACK=upstream\n"), 0o600) == nil, "write fallback")

	unsetTestEnvs(t, "NECTERE_TEST_PRIMARY", "NECTERE_TEST_EXPORT", "NECTERE_TEST_FALLBACK", "NON_NECTERE_SECRET", "NECTERE_TEST_EMPTY")
	t.Setenv("NECTERE_TEST_EXISTING", "from-process")
	loadNectereEnvFiles([]string{filepath.Join(dir, "missing.env"), primary, fallback})

	for k, want := range map[string]string{
		"NECTERE_TEST_PRIMARY": "origin", "NECTERE_TEST_EXPORT": "256",
		"NECTERE_TEST_FALLBACK": "upstream", "NECTERE_TEST_EXISTING": "from-process",
	} {
		drReq(t, os.Getenv(k) == want, "%s = %q, want %q", k, os.Getenv(k), want)
	}
	for _, unset := range []string{"NON_NECTERE_SECRET", "NECTERE_TEST_EMPTY"} {
		_, ok := os.LookupEnv(unset)
		drReq(t, !ok, "%s must not be set", unset)
	}
}

func TestNectereEnvCandidatePathsOrder(t *testing.T) {
	home, pluginData, dataDir := t.TempDir(), filepath.Join(t.TempDir(), "plugin-data"), filepath.Join(t.TempDir(), "data-dir")
	t.Setenv("HOME", home)
	got := nectereEnvCandidatePaths(pluginData, dataDir)
	want := []string{filepath.Join(pluginData, "nectere.env"), filepath.Join(dataDir, "nectere.env"), filepath.Join(home, ".config", "antigravity", "hub.env")}
	drReq(t, slices.Equal(got, want), "got=%v want=%v", got, want)
}

func TestLoadNectereEnvFilesPermissionDeniedLogsHint(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("cannot trigger EACCES with chmod 0000 as root")
	}
	dir := t.TempDir()
	primary, denied := filepath.Join(dir, "nectere.env"), filepath.Join(dir, "hub.env")
	drReq(t, os.WriteFile(primary, []byte("NECTERE_TEST_SANDBOX_FALLBACK=from-plugin-data\n"), 0o600) == nil, "write primary")
	drReq(t, os.WriteFile(denied, []byte("NECTERE_TEST_SANDBOX_DENIED=should-not-read\n"), 0o000) == nil, "write denied")
	t.Cleanup(func() { _ = os.Chmod(denied, 0o600) })

	unsetTestEnvs(t, "NECTERE_TEST_SANDBOX_FALLBACK", "NECTERE_TEST_SANDBOX_DENIED")
	var logBuf bytes.Buffer
	origOut := log.Writer()
	log.SetOutput(&logBuf)
	t.Cleanup(func() { log.SetOutput(origOut) })

	loadNectereEnvFiles([]string{primary, denied})
	drReq(t, os.Getenv("NECTERE_TEST_SANDBOX_FALLBACK") == "from-plugin-data", "fallback=%q", os.Getenv("NECTERE_TEST_SANDBOX_FALLBACK"))
	_, deniedSet := os.LookupEnv("NECTERE_TEST_SANDBOX_DENIED")
	logs := logBuf.String()
	drReq(t, !deniedSet && strings.Contains(logs, "[dag-runner] sandbox_hint:") && strings.Contains(logs, denied) && strings.Contains(logs, primary), "logs=%s", logs)
}
