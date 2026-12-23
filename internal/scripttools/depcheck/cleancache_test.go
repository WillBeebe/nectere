package depcheck

import (
	"archive/zip"
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

func writeTestFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// publishTestModule writes version v1.0.0 of a module into a GOPROXY=file:// tree.
func publishTestModule(t *testing.T, proxy, mod string, files map[string]string) {
	t.Helper()
	dir := filepath.Join(proxy, mod, "@v")
	writeTestFile(t, filepath.Join(dir, "list"), "v1.0.0\n")
	writeTestFile(t, filepath.Join(dir, "v1.0.0.info"), `{"Version":"v1.0.0","Time":"2026-01-01T00:00:00Z"}`)
	writeTestFile(t, filepath.Join(dir, "v1.0.0.mod"), files["go.mod"])
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, content := range files {
		w, err := zw.Create(mod + "@v1.0.0/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, filepath.Join(dir, "v1.0.0.zip"), buf.String())
}

// A tidy module must stay tidy through the clean-cache check. The fixture's
// graph holds a module (unused) that no package needs, whose checksum
// "go mod download all" would add to go.sum.
func TestCleanCacheKeepsTidyModuleTidy(t *testing.T) {
	proxy, repo := t.TempDir(), t.TempDir()
	publishTestModule(t, proxy, "example.test/unused", map[string]string{
		"go.mod":    "module example.test/unused\n\ngo 1.25\n",
		"unused.go": "package unused\n",
	})
	publishTestModule(t, proxy, "example.test/used", map[string]string{
		"go.mod":         "module example.test/used\n\ngo 1.25\n\nrequire example.test/unused v1.0.0\n",
		"used.go":        "package used\n",
		"extra/extra.go": "package extra\n\nimport _ \"example.test/unused\"\n",
	})
	writeTestFile(t, filepath.Join(repo, "go.mod"), "module example.test/main\n\ngo 1.25\n\nrequire example.test/used v1.0.0\n")
	writeTestFile(t, filepath.Join(repo, "main.go"), "package main\n\nimport _ \"example.test/used\"\n\nfunc main() {}\n")

	cache := filepath.Join(t.TempDir(), "modcache")
	env := mergeEnv(os.Environ(), map[string]string{
		"GOFLAGS": "", "GOMODCACHE": cache, "GONOPROXY": "none", "GONOSUMDB": "", "GOPRIVATE": "",
		"GOPROXY": "file://" + filepath.ToSlash(proxy), "GOSUMDB": "off", "GOTOOLCHAIN": "local", "GOWORK": "off",
	})
	t.Cleanup(func() { _ = removeModCache(cache) })
	if _, err := runGoCmd(repo, env, "mod", "tidy"); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(filepath.Join(repo, "go.sum"))
	if err != nil {
		t.Fatal(err)
	}
	if err := removeModCache(cache); err != nil {
		t.Fatalf("remove the module cache: %v", err)
	}
	if _, err := os.Stat(cache); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("module cache still present after removeModCache: %v", err)
	}

	summary, err := VerifyModule(repo, ".", "example.test/main", ModeCleanCache, env)
	if err != nil || !summary.Verified || !summary.TidyClean {
		t.Fatalf("clean-cache check of a tidy module: summary=%+v err=%v", summary, err)
	}
	after, err := os.ReadFile(filepath.Join(repo, "go.sum"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatalf("clean-cache check changed go.sum:\n%s\nwant:\n%s", after, before)
	}
}
