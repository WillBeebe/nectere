package codexinstall

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func installTestRepoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func TestInstallAndRefresh(t *testing.T) {
	repoRoot := installTestRepoRoot(t)
	tmp := t.TempDir()
	codexHome := filepath.Join(tmp, "codex home")
	t.Setenv("CODEX_HOME", codexHome)

	market := filepath.Join(codexHome, "plugins", "nectere-local")
	indexPath := filepath.Join(market, ".agents", "plugins", "marketplace.json")
	bundle := filepath.Join(tmp, "bundle")
	if err := os.MkdirAll(bundle, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bundle, "hooks.json"), []byte("first"), 0o644); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(market, "codex-nectere")

	var calls [][]string
	runner := func(args []string) error {
		calls = append(calls, append([]string(nil), args...))
		return nil
	}

	var out bytes.Buffer
	if err := Install(repoRoot, bundle, "", runner, &out); err != nil {
		t.Fatalf("first Install: %v", err)
	}
	if !strings.Contains(out.String(), "Review the five Nectere hooks") {
		t.Errorf("missing hooks notice: %q", out.String())
	}

	raw, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatal(err)
	}
	var idx map[string]any
	if err := json.Unmarshal(raw, &idx); err != nil {
		t.Fatal(err)
	}
	if idx["name"] != "nectere-local" {
		t.Fatalf("name = %v", idx["name"])
	}
	plugins := idx["plugins"].([]any)
	first := plugins[0].(map[string]any)
	if first["name"] != "codex-nectere" {
		t.Fatalf("first plugin = %v", first)
	}
	srcObj := first["source"].(map[string]any)
	if filepath.Clean(filepath.Join(market, srcObj["path"].(string))) != dest {
		t.Fatalf("path = %v", srcObj["path"])
	}

	idx["plugins"] = append(plugins, map[string]any{"name": "unrelated"})
	updatedIdx, _ := json.Marshal(idx)
	if err := os.WriteFile(indexPath, updatedIdx, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bundle, "hooks.json"), []byte("second"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := Install(repoRoot, bundle, "", runner, &out); err != nil {
		t.Fatalf("second Install: %v", err)
	}
	gotIdx, _ := os.ReadFile(indexPath)
	if string(gotIdx) != string(updatedIdx) {
		t.Fatalf("index modified during refresh: got %s, want %s", gotIdx, updatedIdx)
	}
	gotHooks, _ := os.ReadFile(filepath.Join(dest, "hooks.json"))
	if string(gotHooks) != "second" {
		t.Fatalf("hooks.json = %q, want second", gotHooks)
	}

	wantCalls := [][]string{
		{"codex", "plugin", "marketplace", "add", market},
		{"codex", "plugin", "add", "codex-nectere@nectere-local"},
		{"codex", "plugin", "marketplace", "add", market},
		{"codex", "plugin", "add", "codex-nectere@nectere-local"},
	}
	if len(calls) != len(wantCalls) {
		t.Fatalf("calls = %v, want %v", calls, wantCalls)
	}
	for i := range wantCalls {
		if !slices.Equal(calls[i], wantCalls[i]) {
			t.Errorf("call %d = %v, want %v", i, calls[i], wantCalls[i])
		}
	}
}

func TestFailedRefreshKeepsPreviousSource(t *testing.T) {
	repoRoot := installTestRepoRoot(t)
	tmp := t.TempDir()
	codexHome := filepath.Join(tmp, "codex home")
	t.Setenv("CODEX_HOME", codexHome)

	bundle := filepath.Join(tmp, "bundle")
	if err := os.MkdirAll(bundle, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bundle, "hooks.json"), []byte("first"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := Install(repoRoot, bundle, "", func(args []string) error { return nil }, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(filepath.Join(bundle, "hooks.json"), []byte("second"), 0o644); err != nil {
		t.Fatal(err)
	}
	callIdx := 0
	err := Install(repoRoot, bundle, "", func(args []string) error {
		callIdx++
		if callIdx == 2 {
			return errors.New("codex plugin add failed")
		}
		return nil
	}, &bytes.Buffer{})
	if err == nil {
		t.Fatal("expected error from failed codex plugin add")
	}
	dest := filepath.Join(codexHome, "plugins", "nectere-local", "codex-nectere")
	gotHooks, err := os.ReadFile(filepath.Join(dest, "hooks.json"))
	if err != nil {
		t.Fatal(err)
	}
	if string(gotHooks) != "first" {
		t.Fatalf("rollback failed: got %q, want first", gotHooks)
	}
}

func TestCopyOnlyAndConflictingSource(t *testing.T) {
	repoRoot := installTestRepoRoot(t)
	tmp := t.TempDir()
	codexHome := filepath.Join(tmp, "codex home")
	t.Setenv("CODEX_HOME", codexHome)

	bundle := filepath.Join(tmp, "bundle")
	if err := os.MkdirAll(bundle, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bundle, "hooks.json"), []byte("first"), 0o644); err != nil {
		t.Fatal(err)
	}

	custom := filepath.Join(tmp, "custom")
	called := false
	runner := func(args []string) error {
		called = true
		return nil
	}
	var out bytes.Buffer
	if err := Install(repoRoot, bundle, custom, runner, &out); err != nil {
		t.Fatalf("copy-only Install: %v", err)
	}
	if _, err := os.Stat(filepath.Join(custom, "hooks.json")); err != nil {
		t.Errorf("expected copied hooks.json: %v", err)
	}
	if _, err := os.Stat(codexHome); !os.IsNotExist(err) {
		t.Errorf("copy-only should not create CODEX_HOME")
	}
	if strings.Contains(out.String(), "Review the five Nectere hooks") {
		t.Errorf("copy-only should not print hooks message")
	}

	indexPath := filepath.Join(codexHome, "plugins", "nectere-local", ".agents", "plugins", "marketplace.json")
	if err := os.MkdirAll(filepath.Dir(indexPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(indexPath, []byte(`{"name": "nectere-local", "plugins": []}`), 0o644); err != nil {
		t.Fatal(err)
	}
	err := Install(repoRoot, bundle, "", runner, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "Conflicting") {
		t.Fatalf("expected conflict error, got %v", err)
	}
	dest := filepath.Join(codexHome, "plugins", "nectere-local", "codex-nectere")
	if _, statErr := os.Stat(dest); !os.IsNotExist(statErr) {
		t.Errorf("dest should not exist on conflict")
	}
	if called {
		t.Errorf("runner should not have been called")
	}
}
