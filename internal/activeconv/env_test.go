package activeconv

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestSanitizedSubprocessEnv(t *testing.T) {
	base := []string{
		"PATH=/usr/bin:/bin",
		"HTTPS_PROXY=http://127.0.0.1:8888",
		"NO_PROXY=127.0.0.1,localhost",
		"ANTIGRAVITY_SIDECAR_UI_TOKEN=super-secret-ui",
		"antigravity_csrf_token=super-secret-csrf",
		"ANTIGRAVITY_LS_ADDRESS=127.0.0.1:5387",
		"NECTERE_RUNTIME_FILE=/tmp/rt.json",
		"GIT_TERMINAL_PROMPT=1",
	}
	extra := []string{"GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0"}
	got := SanitizedSubprocessEnv(base, extra)

	for _, forbidden := range []string{
		"ANTIGRAVITY_SIDECAR_UI_TOKEN=super-secret-ui",
		"antigravity_csrf_token=super-secret-csrf",
		"ANTIGRAVITY_LS_ADDRESS=127.0.0.1:5387",
		"NECTERE_RUNTIME_FILE=/tmp/rt.json",
		"GIT_TERMINAL_PROMPT=1",
	} {
		if slices.Contains(got, forbidden) {
			t.Errorf("expected %q stripped from env, got %v", forbidden, got)
		}
	}
	for _, want := range []string{
		"PATH=/usr/bin:/bin",
		"HTTPS_PROXY=http://127.0.0.1:8888",
		"NO_PROXY=127.0.0.1,localhost",
		"GIT_TERMINAL_PROMPT=0",
		"GIT_OPTIONAL_LOCKS=0",
	} {
		if !slices.Contains(got, want) {
			t.Errorf("expected %q preserved in env, got %v", want, got)
		}
	}
}

func TestIsLoopbackURL(t *testing.T) {
	cases := []struct {
		raw  string
		want bool
	}{
		{"http://127.0.0.1:5387", true},
		{"http://127.0.1.1:8080/api", true},
		{"http://[::1]:5387", true},
		{"http://localhost:5387", true},
		{"http://LOCALHOST:5387", true},
		{"https://api.example.com/mcp", false},
		{"http://10.0.0.1:5387", false},
		{"", false},
		{"://bad", false},
	}
	for _, tc := range cases {
		if got := IsLoopbackURL(tc.raw); got != tc.want {
			t.Errorf("IsLoopbackURL(%q) = %v, want %v", tc.raw, got, tc.want)
		}
	}
}

func TestDiscoverRuntimePrefersNewerNamespacedPID(t *testing.T) {
	t.Setenv("NECTERE_RUNTIME_FILE", "")
	oldDir := t.TempDir()
	newDir := t.TempDir()
	t.Setenv("ANTIGRAVITY_EXECUTABLE_DATA_DIR", oldDir)
	t.Setenv("PLUGIN_DATA", newDir)

	now := time.Now().UTC()
	oldRT := RuntimeInfo{Port: 41001, Token: "old", PID: os.Getpid(), StartedAt: now.Add(-time.Minute)}
	newRT := RuntimeInfo{Port: 41002, Token: "new", PID: 1, PIDNamespaced: true, StartedAt: now}
	oldRaw, _ := json.Marshal(oldRT)
	newRaw, _ := json.Marshal(newRT)
	if err := os.WriteFile(filepath.Join(oldDir, "runtime.json"), oldRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(newDir, "runtime.json"), newRaw, 0o600); err != nil {
		t.Fatal(err)
	}

	got, _, err := DiscoverRuntime()
	if err != nil {
		t.Fatalf("DiscoverRuntime: %v", err)
	}
	if got.Port != 41002 || got.Token != "new" {
		t.Fatalf("DiscoverRuntime picked port=%d token=%q, want newer namespaced sidecar port=41002", got.Port, got.Token)
	}
}
