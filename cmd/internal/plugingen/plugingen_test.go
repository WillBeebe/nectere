package plugingen

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	return root
}

func TestResolveMetaAndVersionAndLoadAgents(t *testing.T) {
	root := repoRoot(t)
	meta, version, err := ResolveMetaAndVersion(root, "")
	if err != nil {
		t.Fatalf("ResolveMetaAndVersion err = %v", err)
	}
	if version == "" || meta.Author == "" || meta.Homepage == "" || meta.Repository == "" {
		t.Fatalf("unexpected meta=%+v version=%q", meta, version)
	}
	_, overrideVer, err := ResolveMetaAndVersion(root, "9.9.9-test")
	if err != nil || overrideVer != "9.9.9-test" {
		t.Fatalf("override version = %q err=%v", overrideVer, err)
	}

	agents, err := LoadAgents(root)
	if err != nil {
		t.Fatalf("LoadAgents err = %v", err)
	}
	llmCount, execCount := CountAgentKinds(agents)
	if llmCount == 0 || execCount == 0 {
		t.Fatalf("expected both LLM and exec agents, got llm=%d exec=%d", llmCount, execCount)
	}
	for _, a := range agents {
		if a.Slug == "" || a.Name == "" || a.DefaultRole == "" {
			t.Fatalf("agent missing required fields: %+v", a)
		}
		if !a.IsExecutable && len(a.RawAgentMD) == 0 {
			t.Fatalf("LLM agent %q missing RawAgentMD", a.Slug)
		}
		if a.IsExecutable && len(a.RawAgentJSON) == 0 {
			t.Fatalf("exec agent %q missing RawAgentJSON", a.Slug)
		}
	}
}

func TestCursorAndCodexManifestsAndBundleHelpers(t *testing.T) {
	meta := RootPluginMeta{
		Author:     "Will Beebe <will@example.com>",
		Homepage:   "https://github.com/WillBeebe/nectere",
		Repository: "https://github.com/WillBeebe/nectere",
		Version:    "1.2.3",
	}

	codexFiles, err := CodexManifests(meta)
	if err != nil {
		t.Fatalf("CodexManifests err = %v", err)
	}
	for _, want := range []string{"plugin.json", ".codex-plugin/plugin.json", ".mcp.json", "hooks.json"} {
		if len(codexFiles[want]) == 0 {
			t.Fatalf("CodexManifests missing %q", want)
		}
	}

	cursorFiles, err := CursorManifests(meta, "nectere")
	if err != nil {
		t.Fatalf("CursorManifests err = %v", err)
	}
	var hc CursorHooksConfig
	if err := json.Unmarshal(cursorFiles["hooks/hooks.json"], &hc); err != nil {
		t.Fatalf("unmarshal Cursor hooks.json: %v", err)
	}
	if len(hc.Hooks["preToolUse"]) != 1 || hc.Hooks["preToolUse"][0].Matcher != "MCP:.*|.*nectere.*|.*nex_.*" {
		t.Fatalf("preToolUse hook missing MCP matcher: %+v", hc.Hooks["preToolUse"])
	}

	// RenderMarkdownFrontmatter + SplitYAMLFrontmatter round-trip.
	rendered, err := RenderMarkdownFrontmatter(CursorAgentFrontmatter{
		Name:        "test-agent",
		Description: "Test agent",
		Model:       "fast",
		Readonly:    true,
	}, "Hello body")
	if err != nil {
		t.Fatalf("RenderMarkdownFrontmatter err = %v", err)
	}
	fm, body := SplitYAMLFrontmatter(string(rendered))
	if !strings.Contains(fm, "name: test-agent") || strings.TrimSpace(body) != "Hello body" {
		t.Fatalf("unexpected rendered frontmatter=%q body=%q", fm, body)
	}

	// SanitizeSVGComments removes XML comments cleanly.
	svg := SanitizeSVGComments([]byte("<!-- secret comment -->\n<svg></svg>\n"))
	if !bytes.Equal(svg, []byte("<svg></svg>")) {
		t.Fatalf("SanitizeSVGComments = %q", svg)
	}

	// FormatTOML helpers escape control chars and triple quotes.
	if got := FormatTOMLBasicString("a\"b\nc"); got != `"a\"b\nc"` {
		t.Fatalf("FormatTOMLBasicString = %q", got)
	}
	if got := FormatTOMLMultilineBasicString(`hello """ world"`); !strings.Contains(got, `""\"`) || !strings.HasSuffix(got, "\\\n\"\"\"") {
		t.Fatalf("FormatTOMLMultilineBasicString = %q", got)
	}

	// SyncBundleDir write -> check -> drift -> stale prune round-trip.
	outDir := filepath.Join(t.TempDir(), "bundle")
	files := map[string][]byte{
		"agents/a.md": []byte("hello\n"),
		"meta.json":   []byte("{}\n"),
	}
	if err := SyncBundleDir(outDir, files, []string{"agents"}, false); err != nil {
		t.Fatalf("SyncBundleDir(write) err = %v", err)
	}
	if err := SyncBundleDir(outDir, files, []string{"agents"}, true); err != nil {
		t.Fatalf("SyncBundleDir(check) err = %v", err)
	}
	if err := os.WriteFile(filepath.Join(outDir, "agents", "stale.md"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := SyncBundleDir(outDir, files, []string{"agents"}, true); err == nil || !strings.Contains(err.Error(), "stale agents/stale.md") {
		t.Fatalf("expected stale error, got %v", err)
	}
	if err := SyncBundleDir(outDir, files, []string{"agents"}, false); err != nil {
		t.Fatalf("SyncBundleDir(prune) err = %v", err)
	}
	if err := SyncBundleDir(outDir, files, []string{"agents"}, true); err != nil {
		t.Fatalf("SyncBundleDir(check after prune) err = %v", err)
	}

	// AddTreeFiles skips dotfiles and copies nested files deterministically.
	treeSrc := t.TempDir()
	if err := os.MkdirAll(filepath.Join(treeSrc, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(treeSrc, ".hidden"), []byte("skip"), 0o644)
	_ = os.WriteFile(filepath.Join(treeSrc, "sub", "doc.md"), []byte("ok\n"), 0o644)
	dst := map[string][]byte{}
	if err := AddTreeFiles(dst, treeSrc, "docs"); err != nil {
		t.Fatalf("AddTreeFiles err = %v", err)
	}
	if len(dst) != 1 || string(dst["docs/sub/doc.md"]) != "ok\n" {
		t.Fatalf("AddTreeFiles unexpected map: %v", dst)
	}
}
