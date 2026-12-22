package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/cmd/internal/plugingen"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"gopkg.in/yaml.v3"
)

var claudeBarePluginRootRe = regexp.MustCompile(`\$\{PLUGIN_ROOT\}`)

func testRepoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	return root
}

func assertNoClaudeLeaks(t *testing.T, label, text string) {
	t.Helper()
	if leaks := plugingen.FindHostLeaks(text, claudeBarePluginRootRe); len(leaks) > 0 {
		t.Fatalf("%s leaked host or bare ${PLUGIN_ROOT} tokens: %v", label, leaks)
	}
	for _, forbidden := range []string{"sidecar://", "AuxPane", "nectere_nectere", "(../../docs/", "codex/AGENTS.md", "${CURSOR_PLUGIN_ROOT}"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("%s must not contain forbidden reference %q", label, forbidden)
		}
	}
}

func TestGenerateClaudeBundle_DeterministicAndCheckMode(t *testing.T) {
	root := testRepoRoot(t)
	first, err := Generate(root, "")
	if err != nil {
		t.Fatalf("first Generate: %v", err)
	}
	second, err := Generate(root, "")
	if err != nil {
		t.Fatalf("second Generate: %v", err)
	}
	if len(first) != len(second) {
		t.Fatalf("file count mismatch: %d vs %d", len(first), len(second))
	}
	for k, want := range first {
		got, ok := second[k]
		if !ok {
			t.Fatalf("second Generate missing %q", k)
		}
		if !bytes.Equal(want, got) {
			t.Fatalf("non-deterministic output for %s", k)
		}
	}

	mpFirst, err := GenerateMarketplace(root, "")
	if err != nil {
		t.Fatalf("first GenerateMarketplace: %v", err)
	}
	mpSecond, err := GenerateMarketplace(root, "")
	if err != nil {
		t.Fatalf("second GenerateMarketplace: %v", err)
	}
	if !bytes.Equal(mpFirst, mpSecond) {
		t.Fatalf("non-deterministic GenerateMarketplace output")
	}

	tmpRoot := t.TempDir()
	tmpOut := filepath.Join(tmpRoot, "claude")
	tmpMPDir := filepath.Join(tmpRoot, ".claude-plugin")
	mpMap := map[string][]byte{"marketplace.json": mpFirst}

	if err := plugingen.WriteDir(tmpOut, first, claudeManagedDirs); err != nil {
		t.Fatalf("WriteDir claude: %v", err)
	}
	if err := plugingen.WriteDir(tmpMPDir, mpMap, nil); err != nil {
		t.Fatalf("WriteDir marketplace: %v", err)
	}
	if err := plugingen.CheckDir(tmpOut, first, claudeManagedDirs); err != nil {
		t.Fatalf("CheckDir claude after WriteDir: %v", err)
	}
	if err := plugingen.CheckDir(tmpMPDir, mpMap, nil); err != nil {
		t.Fatalf("CheckDir marketplace after WriteDir: %v", err)
	}

	// Drift detection must fail on modified files.
	pluginPath := filepath.Join(tmpOut, ".claude-plugin", "plugin.json")
	origPlugin := mustReadFile(t, pluginPath)
	if err := os.WriteFile(pluginPath, append(slices.Clone(origPlugin), '\n'), 0o644); err != nil {
		t.Fatalf("drift temp plugin.json: %v", err)
	}
	if err := plugingen.CheckDir(tmpOut, first, claudeManagedDirs); err == nil || !strings.Contains(err.Error(), "drift .claude-plugin/plugin.json") {
		t.Fatalf("expected drift error for .claude-plugin/plugin.json, got: %v", err)
	}
	if err := plugingen.WriteDir(tmpOut, first, claudeManagedDirs); err != nil {
		t.Fatalf("repair WriteDir claude: %v", err)
	}

	mpPath := filepath.Join(tmpMPDir, "marketplace.json")
	if err := os.WriteFile(mpPath, append(slices.Clone(mpFirst), '\n'), 0o644); err != nil {
		t.Fatalf("drift temp marketplace.json: %v", err)
	}
	if err := plugingen.CheckDir(tmpMPDir, mpMap, nil); err == nil || !strings.Contains(err.Error(), "drift marketplace.json") {
		t.Fatalf("expected drift error for marketplace.json, got: %v", err)
	}
	if err := plugingen.WriteDir(tmpMPDir, mpMap, nil); err != nil {
		t.Fatalf("repair WriteDir marketplace: %v", err)
	}

	// Stale agent MD, stale exec dir, stale skill reference, and stale mcpb file pruning.
	staleAgent := filepath.Join(tmpOut, "agents", "stale-agent.md")
	if err := os.WriteFile(staleAgent, []byte("---\nname: stale-agent\n---\n"), 0o644); err != nil {
		t.Fatalf("write stale agent: %v", err)
	}
	staleDir := filepath.Join(tmpOut, "agents", "stale-exec-dir")
	if err := os.MkdirAll(staleDir, 0o755); err != nil {
		t.Fatalf("mkdir stale exec dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(staleDir, "agent.json"), []byte("{}"), 0o644); err != nil {
		t.Fatalf("write stale exec agent.json: %v", err)
	}
	staleRef := filepath.Join(tmpOut, "skills", "nectere", "references", "stale.md")
	if err := os.WriteFile(staleRef, []byte("# stale\n"), 0o644); err != nil {
		t.Fatalf("write stale reference: %v", err)
	}
	staleMCPB := filepath.Join(tmpOut, "mcpb", "stale.json")
	if err := os.WriteFile(staleMCPB, []byte("{}\n"), 0o644); err != nil {
		t.Fatalf("write stale mcpb file: %v", err)
	}

	err = plugingen.CheckDir(tmpOut, first, claudeManagedDirs)
	if err == nil ||
		!strings.Contains(err.Error(), "stale agents/stale-agent.md") ||
		!strings.Contains(err.Error(), "stale agents/stale-exec-dir") ||
		!strings.Contains(err.Error(), "stale skills/nectere/references/stale.md") ||
		!strings.Contains(err.Error(), "stale mcpb/stale.json") {
		t.Fatalf("expected stale file & dir errors, got: %v", err)
	}
	if err := plugingen.WriteDir(tmpOut, first, claudeManagedDirs); err != nil {
		t.Fatalf("prune WriteDir: %v", err)
	}
	for _, p := range []string{staleAgent, staleDir, staleRef, staleMCPB} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be pruned, stat err=%v", p, err)
		}
	}
	if err := plugingen.CheckDir(tmpOut, first, claudeManagedDirs); err != nil {
		t.Fatalf("CheckDir after pruning stale entries: %v", err)
	}
}

func TestCheckedInClaudeBundleInSync(t *testing.T) {
	root := testRepoRoot(t)
	files, err := Generate(root, "")
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if err := plugingen.CheckDir(filepath.Join(root, "claude"), files, claudeManagedDirs); err != nil {
		t.Fatalf("checked-in claude/ is out of sync (run `go run ./cmd/claude-gen`): %v", err)
	}
	mpBytes, err := GenerateMarketplace(root, "")
	if err != nil {
		t.Fatalf("GenerateMarketplace: %v", err)
	}
	if err := plugingen.CheckDir(filepath.Join(root, ".claude-plugin"), map[string][]byte{"marketplace.json": mpBytes}, nil); err != nil {
		t.Fatalf("checked-in .claude-plugin/marketplace.json is out of sync (run `go run ./cmd/claude-gen`): %v", err)
	}
}

func TestGeneratedClaudeManifestsAndSchemas(t *testing.T) {
	root := testRepoRoot(t)
	claudeDir := filepath.Join(root, "claude")

	rvRaw := mustReadFile(t, filepath.Join(root, ".runtime_version"))
	wantVer := strings.TrimSpace(string(rvRaw))

	// Ensure no AGENTS.md or Cursor rules/ directory is emitted in claude/.
	for _, disallowed := range []string{"AGENTS.md", "rules"} {
		if _, err := os.Stat(filepath.Join(claudeDir, disallowed)); !os.IsNotExist(err) {
			t.Fatalf("claude/ must NOT include %s", disallowed)
		}
	}

	// 1. Validate claude/.claude-plugin/plugin.json.
	pluginRaw := mustReadFile(t, filepath.Join(claudeDir, ".claude-plugin", "plugin.json"))
	if bytes.Contains(pluginRaw, []byte(`\u0026`)) {
		t.Fatalf("claude/.claude-plugin/plugin.json should not HTML-escape '&'")
	}
	assertNoClaudeLeaks(t, "claude/.claude-plugin/plugin.json", string(pluginRaw))
	var rawMap map[string]any
	if err := json.Unmarshal(pluginRaw, &rawMap); err != nil {
		t.Fatalf("parse raw plugin.json: %v", err)
	}
	authorObj, ok := rawMap["author"].(map[string]any)
	authorName, _ := authorObj["name"].(string)
	if !ok || strings.TrimSpace(authorName) == "" {
		t.Fatalf("plugin.json author must be an object with non-empty name, got: %#v", rawMap["author"])
	}
	var pm claudePluginManifest
	if err := json.Unmarshal(pluginRaw, &pm); err != nil {
		t.Fatalf("parse claudePluginManifest: %v", err)
	}
	if pm.Name != "claude-nectere" || pm.Version != wantVer {
		t.Fatalf("unexpected plugin name/version: %+v want version %q", pm, wantVer)
	}
	for label, rel := range map[string]string{
		"skills":     pm.Skills,
		"hooks":      pm.Hooks,
		"mcpServers": pm.MCPServers,
	} {
		if !strings.HasPrefix(rel, "./") || strings.Contains(rel, "..") {
			t.Fatalf("plugin.json %s=%q must be ./-prefixed without '..'", label, rel)
		}
		target := filepath.Join(claudeDir, filepath.FromSlash(strings.TrimPrefix(rel, "./")))
		if _, err := os.Stat(target); err != nil {
			t.Fatalf("plugin.json %s target %s missing: %v", label, target, err)
		}
	}

	// Claude Code 2.1+ requires plugin.json "agents" to list ./-relative .md
	// files; a directory string is rejected ("must end with .md").
	if _, isList := rawMap["agents"].([]any); !isList {
		t.Fatalf("plugin.json agents must be a JSON array of .md paths, got: %#v", rawMap["agents"])
	}
	if len(pm.Agents) == 0 {
		t.Fatalf("plugin.json agents must not be empty")
	}
	if !slices.IsSorted(pm.Agents) {
		t.Fatalf("plugin.json agents must be sorted: %v", pm.Agents)
	}
	for _, rel := range pm.Agents {
		if !strings.HasPrefix(rel, "./agents/") || !strings.HasSuffix(rel, ".md") || strings.Contains(rel, "..") {
			t.Fatalf("plugin.json agents entry %q must be ./agents/<name>.md without '..'", rel)
		}
		target := filepath.Join(claudeDir, filepath.FromSlash(strings.TrimPrefix(rel, "./")))
		if _, err := os.Stat(target); err != nil {
			t.Fatalf("plugin.json agents target %s missing: %v", target, err)
		}
	}
	mdOnDisk, err := filepath.Glob(filepath.Join(claudeDir, "agents", "*.md"))
	if err != nil {
		t.Fatalf("glob claude/agents/*.md: %v", err)
	}
	if len(mdOnDisk) != len(pm.Agents) {
		t.Fatalf("plugin.json lists %d agents, claude/agents has %d .md files", len(pm.Agents), len(mdOnDisk))
	}

	// 2. Validate claude/.mcp.json.
	mcpRaw := mustReadFile(t, filepath.Join(claudeDir, ".mcp.json"))
	assertNoClaudeLeaks(t, "claude/.mcp.json", string(mcpRaw))
	var mc claudeMCPConfig
	if err := json.Unmarshal(mcpRaw, &mc); err != nil {
		t.Fatalf("parse claude/.mcp.json: %v", err)
	}
	srv, ok := mc.MCPServers["nectere"]
	if !ok {
		t.Fatalf("claude/.mcp.json missing mcpServers.nectere")
	}
	if srv.Type != "stdio" ||
		srv.Command != "${CLAUDE_PLUGIN_ROOT}/bin/nectere-mcp" ||
		srv.Env["NECTERE_AUTO_DAEMON"] != "1" ||
		srv.Env["NECTERE_HOST"] != "claude" ||
		srv.Env["PLUGIN_ROOT"] != "${CLAUDE_PLUGIN_ROOT}" {
		t.Fatalf("unexpected nectere MCP server config: %+v", srv)
	}

	// 3. Validate claude/hooks/hooks.json (nested Claude format across 6 events, single PreToolUse matcher).
	hooksRaw := mustReadFile(t, filepath.Join(claudeDir, "hooks", "hooks.json"))
	assertNoClaudeLeaks(t, "claude/hooks/hooks.json", string(hooksRaw))
	var rawHooks struct {
		Hooks map[string][]struct {
			Matcher string `json:"matcher"`
			Hooks   []struct {
				Type    string `json:"type"`
				Command string `json:"command"`
				Timeout int    `json:"timeout"`
			} `json:"hooks"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal(hooksRaw, &rawHooks); err != nil {
		t.Fatalf("parse claude/hooks/hooks.json: %v", err)
	}
	wantEvents := []string{
		"SessionStart",
		"UserPromptSubmit",
		"PreToolUse",
		"PostToolUse",
		"PostToolUseFailure",
		"Stop",
	}
	if len(rawHooks.Hooks) != len(wantEvents) {
		t.Fatalf("hooks.json event count = %d, want %d", len(rawHooks.Hooks), len(wantEvents))
	}
	for _, ev := range wantEvents {
		groups, ok := rawHooks.Hooks[ev]
		if !ok || len(groups) == 0 {
			t.Fatalf("hooks.json missing entries for event %q", ev)
		}
		if ev == "PreToolUse" {
			if len(groups) != 1 || len(groups[0].Hooks) != 1 || groups[0].Matcher != claudePreToolMatcher {
				t.Fatalf("PreToolUse must have a single matcher group with 1 hook matching %q, got %+v", claudePreToolMatcher, groups)
			}
		}
		if ev == "PostToolUse" || ev == "PostToolUseFailure" {
			if len(groups) != 1 || len(groups[0].Hooks) != 1 || groups[0].Matcher != claudePostToolMatcher {
				t.Fatalf("%s must have a single matcher group with 1 hook matching %q, got %+v", ev, claudePostToolMatcher, groups)
			}
		}
		for gIdx, grp := range groups {
			if len(grp.Hooks) == 0 {
				t.Fatalf("hooks.json %s[%d].hooks is empty", ev, gIdx)
			}
			for hIdx, h := range grp.Hooks {
				if h.Type != "command" {
					t.Fatalf("hooks.json %s[%d].hooks[%d].type = %q, want command", ev, gIdx, hIdx, h.Type)
				}
				wantCmd := `"` + `${CLAUDE_PLUGIN_ROOT}/bin/nectere-hook` + `" --format=claude ` + ev
				if h.Command != wantCmd {
					t.Fatalf("hooks.json %s[%d].hooks[%d].command = %q, want %q", ev, gIdx, hIdx, h.Command, wantCmd)
				}
				if h.Timeout <= 0 {
					t.Fatalf("hooks.json %s[%d].hooks[%d].timeout = %d, want > 0", ev, gIdx, hIdx, h.Timeout)
				}
			}
		}
	}

	// 4. Validate claude/skills/nectere/{SKILL.md,references/*.md}.
	skillFiles := []string{
		filepath.Join(claudeDir, "skills", "nectere", "SKILL.md"),
		filepath.Join(claudeDir, "skills", "nectere", "references", "routing-and-cascades.md"),
		filepath.Join(claudeDir, "skills", "nectere", "references", "specialist-agents-and-scale.md"),
		filepath.Join(claudeDir, "skills", "nectere", "references", "workspace-bus-and-accords.md"),
	}
	for _, sf := range skillFiles {
		txt := string(mustReadFile(t, sf))
		assertNoClaudeLeaks(t, sf, txt)
		if strings.TrimSpace(txt) == "" {
			t.Fatalf("%s is empty", sf)
		}
	}
	skillRaw := string(mustReadFile(t, skillFiles[0]))
	fmStr, bodyStr := plugingen.SplitYAMLFrontmatter(skillRaw)
	var skillFM struct {
		Name        string `yaml:"name"`
		Description string `yaml:"description"`
	}
	if err := yaml.Unmarshal([]byte(fmStr), &skillFM); err != nil || skillFM.Name != "nectere" || strings.TrimSpace(skillFM.Description) == "" {
		t.Fatalf("invalid claude SKILL.md frontmatter: %v (%+v)", err, skillFM)
	}
	if len(bodyStr) == 0 || len(bodyStr) > 28000 {
		t.Fatalf("claude SKILL.md body length %d out of bounds", len(bodyStr))
	}
	for _, wantPhrase := range []string{"DefaultClaudeEscalationLadder", "opus", "Claude-Anchored", "Antigravity-Anchored", "preferred_host_kind", "required_host_kind"} {
		if !strings.Contains(skillRaw, wantPhrase) {
			t.Fatalf("claude/skills/nectere/SKILL.md missing %q", wantPhrase)
		}
	}
	routingRaw := string(mustReadFile(t, skillFiles[1]))
	for _, wantPhrase := range []string{"DefaultClaudeEscalationLadder", "Recipe 1: Claude-Anchored", "Recipe 2: Antigravity-Anchored", "preferred_host_kind", "required_host_kind"} {
		if !strings.Contains(routingRaw, wantPhrase) {
			t.Fatalf("claude/skills/nectere/references/routing-and-cascades.md missing %q", wantPhrase)
		}
	}

	// 5. Validate claude/assets/logo.svg matches root assets/logo.svg.
	wantLogo := plugingen.NormalizeTrailingNewline(mustReadFile(t, filepath.Join(root, "assets", "logo.svg")))
	gotLogo := mustReadFile(t, filepath.Join(claudeDir, "assets", "logo.svg"))
	if !bytes.Equal(gotLogo, wantLogo) {
		t.Fatalf("claude/assets/logo.svg differs from assets/logo.svg")
	}

	// 6. Validate claude/claude_desktop_config.example.json.
	desktopRaw := mustReadFile(t, filepath.Join(claudeDir, "claude_desktop_config.example.json"))
	assertNoClaudeLeaks(t, "claude/claude_desktop_config.example.json", string(desktopRaw))
	if strings.Contains(string(desktopRaw), "${CLAUDE_PLUGIN_ROOT}") {
		t.Fatalf("claude_desktop_config.example.json must not contain unexpanded ${CLAUDE_PLUGIN_ROOT}")
	}
	var dc claudeDesktopConfig
	if err := json.Unmarshal(desktopRaw, &dc); err != nil {
		t.Fatalf("parse claude_desktop_config.example.json: %v", err)
	}
	dSrv, ok := dc.MCPServers["nectere"]
	if !ok {
		t.Fatalf("claude_desktop_config.example.json missing mcpServers.nectere")
	}
	if !strings.HasSuffix(dSrv.Command, "/bin/nectere-mcp") ||
		dSrv.Env["NECTERE_HOST"] != "claude" ||
		dSrv.Env["NECTERE_AUTO_DAEMON"] != "1" ||
		strings.TrimSpace(dSrv.Env["PLUGIN_ROOT"]) == "" {
		t.Fatalf("unexpected claude_desktop_config.example.json nectere server: %+v", dSrv)
	}

	// 7. Validate claude/mcpb/manifest.json (v0.3 binary server).
	mcpbRaw := mustReadFile(t, filepath.Join(claudeDir, "mcpb", "manifest.json"))
	assertNoClaudeLeaks(t, "claude/mcpb/manifest.json", string(mcpbRaw))
	var mcpb claudeMCPBManifest
	if err := json.Unmarshal(mcpbRaw, &mcpb); err != nil {
		t.Fatalf("parse claude/mcpb/manifest.json: %v", err)
	}
	if mcpb.ManifestVersion != "0.3" ||
		mcpb.Name != "claude-nectere" ||
		mcpb.Version != wantVer ||
		mcpb.Author.Name == "" ||
		mcpb.Server.Type != "binary" ||
		mcpb.Server.EntryPoint != "bin/nectere-mcp" ||
		mcpb.Server.MCPConfig.Command != "${__dirname}/bin/nectere-mcp" ||
		mcpb.Server.MCPConfig.Env["NECTERE_HOST"] != "claude" ||
		mcpb.Server.MCPConfig.Env["NECTERE_AUTO_DAEMON"] != "1" ||
		mcpb.Server.MCPConfig.Env["PLUGIN_ROOT"] != "${__dirname}" {
		t.Fatalf("unexpected claude/mcpb/manifest.json: %+v", mcpb)
	}
	if win, ok := mcpb.Server.MCPConfig.PlatformOverrides["win32"]; !ok || win.Command != "${__dirname}/bin/nectere-mcp.exe" {
		t.Fatalf("unexpected mcpb win32 platform_overrides: %+v", mcpb.Server.MCPConfig.PlatformOverrides)
	}

	// 8. Validate root .claude-plugin/marketplace.json.
	mpRaw := mustReadFile(t, filepath.Join(root, ".claude-plugin", "marketplace.json"))
	assertNoClaudeLeaks(t, ".claude-plugin/marketplace.json", string(mpRaw))
	var mp claudeMarketplaceManifest
	if err := json.Unmarshal(mpRaw, &mp); err != nil {
		t.Fatalf("parse .claude-plugin/marketplace.json: %v", err)
	}
	if mp.Name != "nectere" || mp.Version != wantVer || mp.Owner.Name == "" {
		t.Fatalf("unexpected marketplace metadata: %+v", mp)
	}
	if len(mp.Plugins) != 1 || mp.Plugins[0].Name != "claude-nectere" || mp.Plugins[0].Source != "./claude" || mp.Plugins[0].Version != wantVer {
		t.Fatalf("unexpected marketplace plugins: %+v", mp.Plugins)
	}
	if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(strings.TrimPrefix(mp.Plugins[0].Source, "./")))); err != nil {
		t.Fatalf("marketplace plugin source %q missing: %v", mp.Plugins[0].Source, err)
	}
}

func TestGeneratedClaudeAgents_MDsAndExecRegistry(t *testing.T) {
	root := testRepoRoot(t)
	agentDirs, err := os.ReadDir(filepath.Join(root, "agents"))
	if err != nil {
		t.Fatalf("read agents/: %v", err)
	}
	var llmSlugs, execSlugs []string
	for _, d := range agentDirs {
		if !d.IsDir() || strings.HasPrefix(d.Name(), ".") {
			continue
		}
		if rawJSON, err := os.ReadFile(filepath.Join(root, "agents", d.Name(), "agent.json")); err == nil {
			var aj plugingen.RawAgentJSON
			if err := json.Unmarshal(rawJSON, &aj); err != nil {
				t.Fatalf("parse agents/%s/agent.json: %v", d.Name(), err)
			}
			if aj.CommandSpec != nil {
				execSlugs = append(execSlugs, d.Name())
				continue
			}
		}
		llmSlugs = append(llmSlugs, d.Name())
	}
	slices.Sort(llmSlugs)
	slices.Sort(execSlugs)
	if len(llmSlugs) != 33 || len(execSlugs) != 10 || len(llmSlugs)+len(execSlugs) != 43 {
		t.Fatalf("unexpected agent split: llm=%d exec=%d (want 33+10=43)", len(llmSlugs), len(execSlugs))
	}

	claudeAgentsDir := filepath.Join(root, "claude", "agents")
	entries, err := os.ReadDir(claudeAgentsDir)
	if err != nil {
		t.Fatalf("read claude/agents/: %v", err)
	}
	var actualMDs, actualDirs []string
	for _, e := range entries {
		if e.IsDir() {
			actualDirs = append(actualDirs, e.Name())
		} else {
			actualMDs = append(actualMDs, e.Name())
		}
	}
	slices.Sort(actualMDs)
	slices.Sort(actualDirs)
	if len(actualMDs) != len(llmSlugs) {
		t.Fatalf("expected %d LLM .md agents, got %d (%v)", len(llmSlugs), len(actualMDs), actualMDs)
	}
	if !slices.Equal(actualDirs, execSlugs) {
		t.Fatalf("exec agent dirs = %v, want %v", actualDirs, execSlugs)
	}

	// Verify all 10 Style #3 exec agents load cleanly via swarm.LoadAgentRegistry
	// while flat .md files are skipped cleanly.
	reg, err := swarm.LoadAgentRegistry(claudeAgentsDir)
	if err != nil {
		t.Fatalf("swarm.LoadAgentRegistry(claude/agents): %v", err)
	}
	if reg.Len() != len(execSlugs) {
		t.Fatalf("swarm.LoadAgentRegistry(claude/agents).Len() = %d, want %d", reg.Len(), len(execSlugs))
	}
	for _, slug := range execSlugs {
		if _, err := os.Stat(filepath.Join(claudeAgentsDir, slug+".md")); !os.IsNotExist(err) {
			t.Fatalf("Style #3 exec agent %s must NOT have a .md file", slug)
		}
		wantJSON := plugingen.NormalizeTrailingNewline(mustReadFile(t, filepath.Join(root, "agents", slug, "agent.json")))
		gotJSON := mustReadFile(t, filepath.Join(claudeAgentsDir, slug, "agent.json"))
		if !bytes.Equal(gotJSON, wantJSON) {
			t.Fatalf("claude/agents/%s/agent.json differs from agents/%s/agent.json", slug, slug)
		}
		desc, ok := reg.Get(slug)
		if !ok || desc.Style != "executable" || desc.CommandSpec == nil {
			t.Fatalf("LoadAgentRegistry missing valid executable descriptor for %s: ok=%v %+v", slug, ok, desc)
		}
	}

	// Verify all 33 LLM .md agents have strict frontmatter keys:
	// {name, description, model, effort} + {disallowedTools} for 24 RO roles.
	allowedKeys := map[string]bool{
		"name":            true,
		"description":     true,
		"model":           true,
		"effort":          true,
		"permissionMode":  true,
		"disallowedTools": true,
	}
	var haikuCount, inheritCount, roCount, rwCount int
	effortCounts := map[string]int{}
	bySlug := make(map[string]claudeAgentFrontmatter, len(llmSlugs))
	for _, slug := range llmSlugs {
		path := filepath.Join(claudeAgentsDir, slug+".md")
		raw := string(mustReadFile(t, path))
		fmStr, body := plugingen.SplitYAMLFrontmatter(raw)
		if strings.TrimSpace(fmStr) == "" || strings.TrimSpace(body) == "" {
			t.Fatalf("%s missing frontmatter or body", path)
		}
		var fmMap map[string]any
		if err := yaml.Unmarshal([]byte(fmStr), &fmMap); err != nil {
			t.Fatalf("unmarshal map %s: %v", path, err)
		}
		for k := range fmMap {
			if !allowedKeys[k] {
				t.Fatalf("%s has unexpected frontmatter key %q", path, k)
			}
		}
		var fm claudeAgentFrontmatter
		if err := yaml.Unmarshal([]byte(fmStr), &fm); err != nil {
			t.Fatalf("unmarshal struct %s: %v", path, err)
		}
		if fm.Name != slug || strings.TrimSpace(fm.Description) == "" {
			t.Fatalf("%s invalid name/description: %+v", path, fm)
		}
		switch fm.Model {
		case "haiku":
			haikuCount++
		case "inherit":
			inheritCount++
		default:
			t.Fatalf("%s unexpected model %q (want haiku|inherit)", path, fm.Model)
		}
		switch fm.Effort {
		case "low", "medium", "high":
			effortCounts[fm.Effort]++
		default:
			t.Fatalf("%s unexpected effort %q (want low|medium|high)", path, fm.Effort)
		}
		if fm.DisallowedTools != "" {
			if fm.PermissionMode != "" || fm.DisallowedTools != claudeReadOnlyDisallowList || len(fmMap) != 5 {
				t.Fatalf("%s invalid RO frontmatter: %+v (%v)", path, fm, fmMap)
			}
			roCount++
		} else {
			if fm.PermissionMode != "" || len(fmMap) != 4 {
				t.Fatalf("%s invalid RW frontmatter: %+v (%v)", path, fm, fmMap)
			}
			rwCount++
		}
		assertNoClaudeLeaks(t, path, fm.Description+"\n"+body)
		bySlug[slug] = fm
	}

	if haikuCount != 2 || inheritCount != 31 {
		t.Fatalf("model distribution haiku=%d inherit=%d, want 2/31", haikuCount, inheritCount)
	}
	if roCount != 24 || rwCount != 9 {
		t.Fatalf("permission distribution ro=%d rw=%d, want 24/9", roCount, rwCount)
	}
	if effortCounts["low"] != 2 || effortCounts["medium"] != 23 || effortCounts["high"] != 8 {
		t.Fatalf("effort distribution = %v, want low=2 medium=23 high=8", effortCounts)
	}
	if bySlug["micro-shard-scout"].Model != "haiku" || bySlug["context-compactor-reducer"].Model != "haiku" {
		t.Fatalf("expected micro-shard-scout and context-compactor-reducer to use model: haiku")
	}
	if bySlug["nexum-verifier"].PermissionMode != "" || bySlug["nexum-verifier"].DisallowedTools != claudeReadOnlyDisallowList {
		t.Fatalf("unexpected nexum-verifier frontmatter: %+v", bySlug["nexum-verifier"])
	}
	if bySlug["nexum-worker"].PermissionMode != "" || bySlug["nexum-worker"].DisallowedTools != "" {
		t.Fatalf("unexpected nexum-worker frontmatter: %+v", bySlug["nexum-worker"])
	}
	if !strings.Contains(string(mustReadFile(t, filepath.Join(claudeAgentsDir, "nexum-worker.md"))), "## Peer Workspace Bus") {
		t.Fatalf("nexum-worker.md missing Peer Workspace Bus section from agents_portable")
	}
}

func TestConcurrentGenerateRace(t *testing.T) {
	root := testRepoRoot(t)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			files, err := Generate(root, "")
			if err != nil {
				errs <- err
				return
			}
			mpBytes, err := GenerateMarketplace(root, "")
			if err != nil {
				errs <- err
				return
			}
			tmpRoot := t.TempDir()
			tmpOut := filepath.Join(tmpRoot, "claude")
			tmpMP := filepath.Join(tmpRoot, ".claude-plugin")
			mpMap := map[string][]byte{"marketplace.json": mpBytes}
			if err := plugingen.WriteDir(tmpOut, files, claudeManagedDirs); err != nil {
				errs <- err
				return
			}
			if err := plugingen.WriteDir(tmpMP, mpMap, nil); err != nil {
				errs <- err
				return
			}
			if err := plugingen.CheckDir(tmpOut, files, claudeManagedDirs); err != nil {
				errs <- err
				return
			}
			if err := plugingen.CheckDir(tmpMP, mpMap, nil); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent generate error: %v", err)
		}
	}
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return b
}

func TestClaudeHooks_FailureMatcherParityAndSemantics(t *testing.T) {
	root := testRepoRoot(t)
	hooksRaw := mustReadFile(t, filepath.Join(root, "claude", "hooks", "hooks.json"))
	var cfg claudeHooksConfig
	if err := json.Unmarshal(hooksRaw, &cfg); err != nil {
		t.Fatalf("unmarshal claude/hooks/hooks.json: %v", err)
	}

	pre := cfg.Hooks["PreToolUse"]
	post := cfg.Hooks["PostToolUse"]
	fail := cfg.Hooks["PostToolUseFailure"]
	if len(pre) != 1 || len(post) != 1 || len(fail) != 1 {
		t.Fatalf("expected 1 matcher group each for PreToolUse/PostToolUse/PostToolUseFailure, got %d/%d/%d", len(pre), len(post), len(fail))
	}
	// PreToolUse auth matcher must stay narrow MCP-only (no widening, no new privileges).
	if pre[0].Matcher != claudePreToolMatcher {
		t.Fatalf("PreToolUse matcher = %q, want %q", pre[0].Matcher, claudePreToolMatcher)
	}
	// PostToolUseFailure must match PostToolUse for built-in mutating tools + MCP.
	if fail[0].Matcher != post[0].Matcher || fail[0].Matcher != claudePostToolMatcher {
		t.Fatalf("PostToolUseFailure matcher = %q, want parity with PostToolUse %q", fail[0].Matcher, post[0].Matcher)
	}
	if len(fail[0].Hooks) != 1 || fail[0].Hooks[0].Command != claudeHookCommand("PostToolUseFailure") || fail[0].Hooks[0].Timeout != 3 {
		t.Fatalf("unexpected PostToolUseFailure hook entry: %+v", fail[0].Hooks)
	}

	preExact := regexp.MustCompile("^(?:" + pre[0].Matcher + ")$")
	failExact := regexp.MustCompile("^(?:" + fail[0].Matcher + ")$")
	failSub := regexp.MustCompile(fail[0].Matcher)

	for _, tool := range []string{
		"Write", "Edit", "MultiEdit", "NotebookEdit", "Bash",
		"mcp__nectere__nex_work_report", "mcp__custom-nectere__nex_task_claim",
		"nex_board_post", "mcp__plugin_nectere_nectere__nex_wait",
	} {
		if !failExact.MatchString(tool) || !failSub.MatchString(tool) {
			t.Fatalf("PostToolUseFailure matcher %q must match %q", fail[0].Matcher, tool)
		}
	}
	for _, tool := range []string{"Write", "Edit", "MultiEdit", "NotebookEdit", "Bash", "Read", "Grep", "Glob", "mcp__github__list_issues", "mcp__fs__annex_delete"} {
		if preExact.MatchString(tool) {
			t.Fatalf("PreToolUse matcher %q must exclude %q", pre[0].Matcher, tool)
		}
	}
	for _, skip := range []string{
		"Read", "Grep", "Glob", "LS", "WebSearch", "WebFetch", "Agent",
		"mcp__github__list_issues", "mcp__slack__post_message", "mcp__fs__annex_delete",
	} {
		if failExact.MatchString(skip) || failSub.MatchString(skip) {
			t.Fatalf("PostToolUseFailure matcher %q must exclude %q", fail[0].Matcher, skip)
		}
	}
	for _, exactSkip := range []string{"BashOutput", "WriteFile", "TodoWrite"} {
		if failExact.MatchString(exactSkip) {
			t.Fatalf("anchored PostToolUseFailure matcher %q must exclude %q", fail[0].Matcher, exactSkip)
		}
	}

	// Verify real ClaudeAdapter + Observer + Evaluator semantics for built-in tool failures:
	// opaque classification, no invented terminal turn (SafeHandoffPoint=false),
	// no duplicate events across retries, and clean visibility-boundary recovery on both sides.
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 22, 0, 0, 0, time.UTC), "claude-fail-sem")
	var failBeforeOnce, failAfterOnce bool
	obs := cogito.NewObserver(cogito.ObserverConfig{
		Clock:     clk,
		Evaluator: cogito.NewEvaluator(cogito.EvaluatorConfig{}),
		BeforeVisibleHook: func(_ context.Context, _ contract.TurnEvent) error {
			if failBeforeOnce {
				failBeforeOnce = false
				return errors.New("injected pre-visibility abort")
			}
			return nil
		},
		AfterVisibleHook: func(_ context.Context, _ cogito.CommittedObservation) error {
			if failAfterOnce {
				failAfterOnce = false
				return errors.New("injected post-visibility ack loss")
			}
			return nil
		},
	})
	id := cogito.StreamIdentity{
		Runtime:            contract.RuntimeClaude,
		Source:             contract.SourceHook,
		Mode:               cogito.ModeHookInteractive,
		SessionIncarnation: "inc-claude-fm",
		SwarmID:            "swm-claude-fm",
		RootSwarmID:        "swm-claude-fm",
		MemberName:         swarm.RoleCoordinator,
		MemberRole:         contract.RoleCoordinator,
	}
	adapter := cogito.NewClaudeAdapter(id, clk)
	ctx := context.Background()

	// 1. UserPromptSubmit -> PhasePreTurn (seq 1).
	preRes, err := adapter.AdaptAndObserve(ctx, obs, cogito.ClaudeRawEvent{
		RawMetadata: cogito.RawMetadata{
			NativeEventID: swarm.HookNativeEventID(contract.RuntimeClaude, id.SwarmID, id.MemberName, "conv-c1", "hook_user_prompt_submit", "inv-1"),
			LogicalTurnID: "gen-1",
		},
		Type: "hook_user_prompt_submit",
	})
	if err != nil || !preRes.Emitted || preRes.Event.Phase != contract.PhasePreTurn || preRes.Event.MonotonicSeq != 1 {
		t.Fatalf("unexpected pre_turn result: res=%+v err=%v", preRes, err)
	}

	// 2. Non-error PostToolUse produces zero turn event (cannot duplicate PostToolUseFailure).
	okToolRes, err := adapter.AdaptAndObserve(ctx, obs, cogito.ClaudeRawEvent{
		RawMetadata: cogito.RawMetadata{LogicalTurnID: "gen-1"},
		Type:        "hook_post_tool_use",
	})
	if err != nil || okToolRes.Emitted || okToolRes.IgnoreReason != cogito.IgnoreStatusNoise {
		t.Fatalf("expected non-error PostToolUse ignored as noise, got res=%+v err=%v", okToolRes, err)
	}

	// 3. Built-in Bash PostToolUseFailure with pre-visibility abort -> 0 visible state; retry commits once.
	bashRaw := cogito.ClaudeRawEvent{
		RawMetadata: cogito.RawMetadata{
			NativeEventID:   swarm.HookNativeEventID(contract.RuntimeClaude, id.SwarmID, id.MemberName, "conv-c1", "hook_post_tool_use_failure", "toolu-bash-1"),
			LogicalTurnID:   "gen-1",
			RawErrorMessage: "timeout",
		},
		Type:    "hook_post_tool_use_failure",
		IsError: true,
	}
	bashNorm, err := adapter.Normalize(bashRaw)
	if err != nil || !bashNorm.Emitted || bashNorm.Event.Phase != contract.PhaseFailed || bashNorm.Event.MonotonicSeq != 2 {
		t.Fatalf("unexpected bash failure normalize: res=%+v err=%v", bashNorm, err)
	}
	failBeforeOnce = true
	if err := obs.ObserveTurn(ctx, bashNorm.Event); !errors.Is(err, cogito.ErrInterruptedPreCommit) {
		t.Fatalf("expected pre-commit interruption error, got %v", err)
	}
	if _, visible := obs.Committed(contract.SourceHook, bashNorm.Event.EventID); visible {
		t.Fatalf("pre-visibility abort must not leave event visible")
	}
	if err := obs.ObserveTurn(ctx, bashNorm.Event); err != nil {
		t.Fatalf("retry after pre-visibility abort failed: %v", err)
	}
	bashRec, ok := obs.Committed(contract.SourceHook, bashNorm.Event.EventID)
	if !ok || bashRec.Event.Cogito == nil {
		t.Fatalf("expected committed bash failure observation")
	}
	if bashRec.Event.Cogito.SafeHandoffPoint {
		t.Fatalf("built-in tool failure must NOT invent a terminal turn (SafeHandoffPoint=true): %+v", bashRec.Event.Cogito)
	}
	if !bashRec.Event.MissingHook || bashRec.Event.CoverageGapReason != contract.ReasonCoverageGap {
		t.Fatalf("expected honest interactive coverage gap metadata on hook failure: %+v", bashRec.Event)
	}
	if err := cogito.ValidateTurnEventPrivacy(bashRec.Event); err != nil {
		t.Fatalf("privacy violation on bash failure event: %v", err)
	}
	if err := cogito.ValidateObservationPrivacy(*bashRec.Event.Cogito); err != nil {
		t.Fatalf("privacy violation on bash failure observation: %v", err)
	}

	// 4. Distinct Edit failure with post-visibility ack loss -> retry deduplicates cleanly.
	editRaw := cogito.ClaudeRawEvent{
		RawMetadata: cogito.RawMetadata{
			NativeEventID:   swarm.HookNativeEventID(contract.RuntimeClaude, id.SwarmID, id.MemberName, "conv-c1", "hook_post_tool_use_failure", "toolu-edit-2"),
			LogicalTurnID:   "gen-1",
			RawErrorMessage: "permission denied",
		},
		Type:    "hook_post_tool_use_failure",
		IsError: true,
	}
	editNorm, err := adapter.Normalize(editRaw)
	if err != nil || !editNorm.Emitted || editNorm.Event.Phase != contract.PhaseFailed || editNorm.Event.MonotonicSeq != 3 {
		t.Fatalf("unexpected edit failure normalize: res=%+v err=%v", editNorm, err)
	}
	failAfterOnce = true
	if err := obs.ObserveTurn(ctx, editNorm.Event); !errors.Is(err, cogito.ErrInterruptedPostCommit) {
		t.Fatalf("expected post-commit interruption error, got %v", err)
	}
	if err := obs.ObserveTurn(ctx, editNorm.Event); err != nil {
		t.Fatalf("retry after post-visibility abort should dedupe cleanly, got %v", err)
	}
	editRec, ok := obs.Committed(contract.SourceHook, editNorm.Event.EventID)
	if !ok || editRec.Event.Cogito == nil || editRec.Event.Cogito.Blocker != contract.BlockerPermission || editRec.Event.Cogito.SafeHandoffPoint {
		t.Fatalf("unexpected edit failure observation: %+v", editRec.Event.Cogito)
	}

	// 5. Real Stop -> PhasePostTurn (seq 4, SafeHandoffPoint=true), zero sequence gaps.
	stopRes, err := adapter.AdaptAndObserve(ctx, obs, cogito.ClaudeRawEvent{
		RawMetadata: cogito.RawMetadata{
			NativeEventID: swarm.HookNativeEventID(contract.RuntimeClaude, id.SwarmID, id.MemberName, "conv-c1", "hook_stop", "stop-1"),
			LogicalTurnID: "gen-1",
		},
		Type: "hook_stop",
	})
	if err != nil || !stopRes.Emitted || stopRes.Event.Phase != contract.PhasePostTurn || stopRes.Event.MonotonicSeq != 4 {
		t.Fatalf("unexpected stop result: res=%+v err=%v", stopRes, err)
	}
	stopRec, _ := obs.Committed(contract.SourceHook, stopRes.Event.EventID)
	if stopRec.Event.Cogito == nil || !stopRec.Event.Cogito.SafeHandoffPoint {
		t.Fatalf("expected Stop to mark real terminal handoff point: %+v", stopRec.Event.Cogito)
	}
	stats := obs.Stats()
	if stats.CommittedEvents != 4 || stats.DuplicatesSuppressed != 1 || stats.GapsDetected != 0 || obs.TotalMissingEvents() != 0 {
		t.Fatalf("unexpected observer stats: %+v missing=%d", stats, obs.TotalMissingEvents())
	}
}
