package version

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestValidateSemver(t *testing.T) {
	for _, valid := range []string{"0.0.1", "2.2.0", "1.4.0-rc.1", "2.0.0-alpha.beta.1"} {
		if _, err := ValidateSemver(valid); err != nil {
			t.Errorf("ValidateSemver(%q) error = %v", valid, err)
		}
	}
	for _, invalid := range []string{"", "v2.2.0", "2.2", "02.2.0", "2.2.0+build", "2.2.0-"} {
		if _, err := ValidateSemver(invalid); err == nil {
			t.Errorf("ValidateSemver(%q) expected error", invalid)
		}
	}
}

func TestLiveRepoVersionCheck(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	var out, errBuf bytes.Buffer
	rc := RunCLI([]string{"--check", "--repo", repoRoot}, repoRoot, &out, &errBuf)
	if rc != 0 {
		t.Fatalf("rc=%d stderr=%s", rc, errBuf.String())
	}
	if !strings.Contains(out.String(), "version-check: OK (") || !strings.Contains(out.String(), "across 13 tracked manifests)") {
		t.Errorf("unexpected output: %q", out.String())
	}
}

func makeFakeRepo(t *testing.T, ver string) string {
	t.Helper()
	repo := t.TempDir()
	write := func(rel, content string) {
		p := filepath.Join(repo, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	write(RuntimeVersionFile, ver+"\n")
	write(BinaryVersionGoFile, "package activeconv\n\nvar BinaryVersion = \""+ver+"\"\n")
	write(SidecarManifestFile, "{\n  \"name\": \"dag_runner\",\n  \"description\": \"Nectere v"+ver+" runner\"\n}\n")
	for _, spec := range TrackedJSONManifests {
		if spec.HasPluginsArray {
			write(spec.RelPath, "{\n  \"name\": \"nectere\",\n  \"version\": \""+ver+"\",\n  \"description\": \"Nectere v"+ver+" marketplace\",\n  \"plugins\": [\n    {\n      \"name\": \"claude-nectere\",\n      \"version\": \""+ver+"\",\n      \"description\": \"Nectere v"+ver+" plugin\"\n    }\n  ]\n}\n")
		} else {
			write(spec.RelPath, "{\n  \"zeta\": true,\n  \"version\": \""+ver+"\",\n  \"alpha\": \"keep-order\",\n  \"description\": \"Nectere v"+ver+" manifest\"\n}\n")
		}
	}
	for _, rel := range TrackedMarkdownGuides {
		write(rel, "# Guide — Nectere v"+ver+"\n\nDetails.\n")
	}
	return repo
}

func TestBumpAndCheckPreservesKeyOrderAndHandlesOverlay(t *testing.T) {
	repo := makeFakeRepo(t, "1.2.3")
	overlay := filepath.Join(t.TempDir(), "overlay")
	if err := os.MkdirAll(filepath.Join(overlay, "sidecars/dag_runner"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(overlay, "plugin.json"), []byte("{\n  \"z\": 1,\n  \"version\": \"1.2.3\",\n  \"a\": \"b\"\n}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(overlay, SidecarManifestFile), []byte("{\n  \"description\": \"Nectere v1.2.3 overlay\"\n}\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var out, errBuf bytes.Buffer
	if rc := RunCLI([]string{"--check", "--overlay-dir", overlay, "--repo", repo}, repo, &out, &errBuf); rc != 0 {
		t.Fatalf("initial check rc=%d stderr=%s", rc, errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	if rc := RunCLI([]string{"--version", "2.3.4-rc.1", "--overlay-dir", overlay, "--repo", repo}, repo, &out, &errBuf); rc != 0 {
		t.Fatalf("bump rc=%d stderr=%s", rc, errBuf.String())
	}
	if !strings.Contains(out.String(), "set 2.3.4-rc.1") {
		t.Errorf("unexpected bump output: %q", out.String())
	}

	// Verify key order is preserved ("zeta" still precedes "version" and "alpha").
	pluginBytes, err := os.ReadFile(filepath.Join(repo, "plugin.json"))
	if err != nil {
		t.Fatal(err)
	}
	zIdx := strings.Index(string(pluginBytes), `"zeta"`)
	vIdx := strings.Index(string(pluginBytes), `"version"`)
	aIdx := strings.Index(string(pluginBytes), `"alpha"`)
	if !(zIdx >= 0 && zIdx < vIdx && vIdx < aIdx) {
		t.Errorf("key ordering scrambled:\n%s", string(pluginBytes))
	}

	// Verify --check passes on 14 manifests now.
	out.Reset()
	errBuf.Reset()
	if rc := RunCLI([]string{"--check", "--overlay-dir", overlay, "--repo", repo}, repo, &out, &errBuf); rc != 0 {
		t.Fatalf("post-bump check rc=%d stderr=%s", rc, errBuf.String())
	}
	if !strings.Contains(out.String(), "across 14 tracked manifests") {
		t.Errorf("unexpected check output: %q", out.String())
	}

	// Introduce drift and confirm fail-closed exit 1.
	codexRaw, err := os.ReadFile(filepath.Join(repo, "codex/AGENTS.md"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "codex/AGENTS.md"), bytes.ReplaceAll(codexRaw, []byte("2.3.4-rc.1"), []byte("1.0.0")), 0o644); err != nil {
		t.Fatal(err)
	}
	_, errs := CheckVersions(repo, overlay)
	if len(errs) == 0 || !slices.ContainsFunc(errs, func(s string) bool { return strings.Contains(s, "codex/AGENTS.md") }) {
		t.Fatalf("expected codex/AGENTS.md drift error, got %v", errs)
	}
}
