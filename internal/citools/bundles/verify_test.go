package bundles

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func setupFakeBundleRepo(t *testing.T) (string, []ExtManifest, []string) {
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

	write("internal/modelguide/guides/catalog.json", `{"testguide": ["tg"]}`)
	write("internal/modelguide/guides/testguide.fari", "fari 4\n")
	write("internal/modeltaper/tapers/catalog.json", `{"testtaper": ["tt"]}`)
	write("internal/modeltaper/tapers/testtaper.fari", "fari 4\n")
	write("extensions.lock.json", `{"packages":[{"name":"ext-a","manifest_sha256":"sha-ext-a"}]}`)
	write("extensions/objects/sha-ext-a", `{
  "name": "ext-a",
  "revision": "deadbeef1234",
  "capabilities": ["agent"],
  "files": [
    {"path": "bin/nectere-pacer"},
    {"path": "bin/nectere-gate-witness"}
  ]
}`)
	for _, host := range []string{"codex", "cursor", "claude", "opencode"} {
		ext := ".md"
		if host == "codex" {
			ext = ".toml"
		}
		write(host+"/agents/ext-a"+ext, "agent "+host+"\n")
	}

	docs, err := LoadBundleDocs(repo)
	if err != nil {
		t.Fatalf("LoadBundleDocs: %v", err)
	}
	manifests, err := PinnedManifests(repo)
	if err != nil {
		t.Fatalf("PinnedManifests: %v", err)
	}
	return repo, manifests, docs
}

func hostFilesMap(t *testing.T, repo, host string, docs []string, extraOverrides map[string]string) map[string][]byte {
	t.Helper()
	files := make(map[string][]byte)
	files[".runtime_version"] = []byte("2.2.0\n")
	for _, d := range docs {
		switch d {
		case "extensions.lock.json":
			b, err := os.ReadFile(filepath.Join(repo, d))
			if err != nil {
				t.Fatal(err)
			}
			files[d] = b
		default:
			files[d] = []byte("doc:" + d + "\n")
		}
	}
	for _, cmd := range Commands {
		files["bin/"+cmd] = []byte("bin:" + cmd)
	}
	switch host {
	case "nectere":
		files["sidecars/dag_runner/dag-runner"] = []byte("bin:dag-runner")
		files["plugin.json"] = []byte(`{}`)
		files["hooks.json"] = []byte(`{}`)
		files["mcp_config.json"] = []byte(`{}`)
		files["sidecars/dag_runner/sidecar.json"] = []byte(`{}`)
	case "codex-nectere":
		files["bin/dag-runner"] = []byte("bin:dag-runner")
		files["plugin.json"] = []byte(`{}`)
		files[".codex-plugin/plugin.json"] = []byte(`{"hooks":"./hooks.json"}`)
		files["hooks.json"] = []byte(`{}`)
		files[".mcp.json"] = []byte(`{}`)
		files["AGENTS.md"] = []byte("# codex")
		files["docs/CODEX_DRIVER.md"] = []byte("# doc")
		files["agents/ext-a.toml"] = []byte("agent codex\n")
	case "agent-plugins-nectere":
		files["bin/dag-runner"] = []byte("bin:dag-runner")
		files["plugin.json"] = []byte(`{"$schema":"https://agent-plugins.org/schemas/1.1.0/plugin.schema.json","name":"nectere"}`)
		files["mcp.json"] = []byte(`{"$schema":"https://agent-plugins.org/schemas/1.1.0/mcp.schema.json","mcpServers":{"nectere":{"type":"stdio","command":"./bin/nectere-mcp"}}}`)
		files["hooks.json"] = []byte(`{"$schema":"https://agent-plugins.org/schemas/1.1.0/hooks.schema.json","hooks":{` +
			`"SessionStart":[{"command":"./bin/nectere-hook"}],` +
			`"UserPromptSubmit":[{"command":"./bin/nectere-hook"}],` +
			`"PreToolUse":[{"command":"./bin/nectere-hook"}],` +
			`"PostToolUse":[{"command":"./bin/nectere-hook"}],` +
			`"Stop":[{"command":"./bin/nectere-hook"}]}}`)
		files["skills/nectere/SKILL.md"] = []byte("# skill")
		files["docs/AGENT_PLUGINS.md"] = []byte("# doc")
	case "claude-mcpb":
		files["bin/dag-runner"] = []byte("bin:dag-runner")
		files["manifest.json"] = []byte(`{"manifest_version":"0.3","server":{"entry_point":"bin/nectere-mcp"}}`)
		files["agents/ext-a.md"] = []byte("agent claude\n")
	}
	for k, v := range extraOverrides {
		if v == "" {
			delete(files, k)
		} else {
			files[k] = []byte(v)
		}
	}
	return files
}

func writeTarGz(t *testing.T, outPath, root string, files map[string][]byte, modeOverride map[string]int64) {
	t.Helper()
	f, err := os.Create(outPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gw := gzip.NewWriter(f)
	tw := tar.NewWriter(gw)
	for rel, data := range files {
		mode := int64(0o644)
		if strings.HasPrefix(rel, "bin/") || strings.HasSuffix(rel, "/dag-runner") {
			mode = 0o755
		}
		if m, ok := modeOverride[rel]; ok {
			mode = m
		}
		if err := tw.WriteHeader(&tar.Header{
			Name:     root + "/" + rel,
			Mode:     mode,
			Size:     int64(len(data)),
			Typeflag: tar.TypeReg,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
}

func writeMCPB(t *testing.T, outPath string, files map[string][]byte) {
	t.Helper()
	f, err := os.Create(outPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zw := zip.NewWriter(f)
	for rel, data := range files {
		hdr := &zip.FileHeader{Name: rel, Method: zip.Deflate}
		if strings.HasPrefix(rel, "bin/") {
			hdr.SetMode(0o755)
		} else {
			hdr.SetMode(0o644)
		}
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
}

func fakeBundleDeps(t *testing.T) Deps {
	t.Helper()
	return Deps{
		BuildExtBin: func(repoRoot, tempDir string) (string, error) {
			return filepath.Join(tempDir, "fake-ext"), nil
		},
		VerifyExt: func(rootDir, targetOS, arch, extBin string) error {
			return nil
		},
		InspectBinary: func(binPath string) (BuildInfoJSON, error) {
			raw, err := os.ReadFile(binPath)
			if err != nil {
				return BuildInfoJSON{}, err
			}
			cmd := strings.TrimPrefix(string(raw), "bin:")
			mod := "nectere/v2"
			rev := ""
			if cmd == "nectere-pacer" || cmd == "nectere-gate-witness" {
				mod = "nectere-extensions"
				rev = "deadbeef1234"
			} else if cmd == "nectere-tui" {
				mod = "nectere/claude/tui"
			}
			info := BuildInfoJSON{
				Path: "github.com/WillBeebe/" + mod + "/cmd/" + cmd,
				Settings: []BuildSetting{
					{Key: "GOOS", Value: "linux"},
					{Key: "GOARCH", Value: "amd64"},
					{Key: "CGO_ENABLED", Value: "0"},
				},
			}
			if rev != "" {
				info.Settings = append(info.Settings,
					BuildSetting{Key: "vcs.revision", Value: rev},
					BuildSetting{Key: "vcs.modified", Value: "false"},
				)
			}
			if cmd == "dag-runner" {
				for _, p := range reviewedDeps {
					info.Deps = append(info.Deps, BuildDep{Path: "github.com/WillBeebe/" + p.name, Version: p.version})
				}
			}
			return info, nil
		},
	}
}

func TestVerifyBundlesCoreAndFailureCases(t *testing.T) {
	// GitHub sets GITHUB_SHA on every job, but this fake repository has no commits.
	t.Setenv("GITHUB_SHA", "")
	repo, _, docs := setupFakeBundleRepo(t)
	dist := t.TempDir()
	deps := fakeBundleDeps(t)

	// Happy path --only core
	files := hostFilesMap(t, repo, "nectere", docs, nil)
	writeTarGz(t, filepath.Join(dist, "nectere-linux-amd64.tar.gz"), "nectere", files, nil)

	var out, errBuf bytes.Buffer
	if rc := RunCLI([]string{dist, "linux", "amd64", "--only", "core"}, repo, deps, &out, &errBuf); rc != 0 {
		t.Fatalf("core verify failed rc=%d stderr=%s", rc, errBuf.String())
	}
	if !strings.Contains(out.String(), "Verified nectere-linux-amd64.tar.gz (21 executables)") {
		t.Errorf("unexpected output: %q", out.String())
	}

	// Binary lacking execute permission fails
	badDist := t.TempDir()
	writeTarGz(t, filepath.Join(badDist, "nectere-linux-amd64.tar.gz"), "nectere", files, map[string]int64{"bin/fides": 0o644})
	out.Reset()
	errBuf.Reset()
	if rc := RunCLI([]string{badDist, "linux", "amd64", "--only", "core"}, repo, deps, &out, &errBuf); rc == 0 || !strings.Contains(errBuf.String(), "lacks execute permission") {
		t.Fatalf("expected execute permission error, rc=%d stderr=%s", rc, errBuf.String())
	}
}

func TestVerifyCodexAgentPluginsAndMCPB(t *testing.T) {
	repo, manifests, docs := setupFakeBundleRepo(t)
	dist := t.TempDir()
	deps := fakeBundleDeps(t)

	codexFiles := hostFilesMap(t, repo, "codex-nectere", docs, nil)
	writeTarGz(t, filepath.Join(dist, "codex-nectere-linux-amd64.tar.gz"), "codex-nectere", codexFiles, nil)

	apFiles := hostFilesMap(t, repo, "agent-plugins-nectere", docs, nil)
	writeTarGz(t, filepath.Join(dist, "agent-plugins-nectere-linux-amd64.tar.gz"), "agent-plugins-nectere", apFiles, nil)

	mcpbFiles := hostFilesMap(t, repo, "claude-mcpb", docs, nil)
	writeMCPB(t, filepath.Join(dist, "claude-nectere-linux-amd64.mcpb"), mcpbFiles)

	var out bytes.Buffer
	var mu sync.Mutex
	for _, host := range []string{"codex-nectere", "agent-plugins-nectere"} {
		if err := VerifyArchive(repo, dist, host, "linux", "amd64", "", "", 2, docs, manifests, deps, &mu, &out); err != nil {
			t.Fatalf("VerifyArchive(%s): %v", host, err)
		}
	}
	if err := VerifyMCPB(repo, dist, "linux", "amd64", "", "", 2, docs, manifests, deps, &mu, &out); err != nil {
		t.Fatalf("VerifyMCPB: %v", err)
	}

	// Bad codex hooks declaration fails
	badCodex := hostFilesMap(t, repo, "codex-nectere", docs, map[string]string{".codex-plugin/plugin.json": `{"hooks":"./wrong.json"}`})
	writeTarGz(t, filepath.Join(dist, "codex-nectere-linux-amd64.tar.gz"), "codex-nectere", badCodex, nil)
	if err := VerifyArchive(repo, dist, "codex-nectere", "linux", "amd64", "", "", 2, docs, manifests, deps, &mu, &out); err == nil || !strings.Contains(err.Error(), "must declare ./hooks.json") {
		t.Fatalf("expected codex hooks error, got %v", err)
	}

	// Replaced pinned dep in dag-runner fails
	badDeps := deps
	badDeps.InspectBinary = func(binPath string) (BuildInfoJSON, error) {
		info, err := deps.InspectBinary(binPath)
		if err != nil {
			return info, err
		}
		if strings.HasSuffix(info.Path, "/dag-runner") {
			info.Deps[0].Version = "v1.5.0"
		}
		return info, nil
	}
	writeTarGz(t, filepath.Join(dist, "codex-nectere-linux-amd64.tar.gz"), "codex-nectere", codexFiles, nil)
	if err := VerifyArchive(repo, dist, "codex-nectere", "linux", "amd64", "", "", 2, docs, manifests, badDeps, &mu, &out); err == nil || !strings.Contains(err.Error(), "reviewed comlink v1.6.0") {
		t.Fatalf("expected pinned dep error, got %v", err)
	}
}

// A version bump that misses reviewedDeps otherwise only shows up after every
// bundle has been built, as "dag-runner must link the reviewed ...".
func TestReviewedDepsMatchGoMod(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "go.mod"))
	if err != nil {
		t.Fatal(err)
	}
	selected := map[string]string{}
	for line := range strings.Lines(string(raw)) {
		fields := strings.Fields(strings.TrimPrefix(strings.TrimSpace(line), "require "))
		if len(fields) >= 2 && strings.HasPrefix(fields[1], "v") {
			selected[fields[0]] = fields[1]
		}
	}
	for _, p := range reviewedDeps {
		if got := selected["github.com/WillBeebe/"+p.name]; got != p.version {
			t.Errorf("%s: go.mod selects %q, reviewedDeps pins %q", p.name, got, p.version)
		}
	}
}
