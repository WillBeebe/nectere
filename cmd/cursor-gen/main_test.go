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

var (
	cursorBarePluginRootRe = regexp.MustCompile(`\$\{PLUGIN_ROOT\}`)
	cursorValidModelIDRe   = regexp.MustCompile(`\bclaude-[0-9.]+-opus-(?:low|medium|high|max)\b`)
	hostLeakPattern        = regexp.MustCompile(strings.Join([]string{
		`\b(?:flash-lite|flash-next|pro-next|pro-high|pro-max|opus-(?:low|medium|high|max)|anthropic-3p|google-flash-lite|google-flash|google-pro)\b`,
		`\b(?:read_file|write_file|edit_file|replace_file_content|multi_replace_file_content|write_to_file|run_command|search_web|skill_search|send_message|invoke_subagent|define_subagent|manage_subagents|ask_question|update_focus|update_steps|manage_task|call_mcp_tool|swarm_manage)\b`,
		`nectere_nectere`,
		`\.gemini/antigravity`,
		`sidecar://`,
		`\bNexum\s+v[0-9]+\.[0-9]+(?:\.[0-9]+)?\b`,
	}, `|`))
)

func testRepoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	return root
}

func findHostLeaks(text string) []string {
	scrubbed := cursorValidModelIDRe.ReplaceAllString(text, "")
	matches := hostLeakPattern.FindAllString(scrubbed, -1)
	if cursorBarePluginRootRe.MatchString(text) {
		matches = append(matches, "${PLUGIN_ROOT}")
	}
	if len(matches) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(matches))
	var out []string
	for _, m := range matches {
		if !seen[m] {
			seen[m] = true
			out = append(out, m)
		}
	}
	slices.Sort(out)
	return out
}

func assertNoCursorLeaks(t *testing.T, label, text string) {
	t.Helper()
	if leaks := findHostLeaks(text); len(leaks) > 0 {
		t.Fatalf("%s leaked host or bare ${PLUGIN_ROOT} tokens: %v", label, leaks)
	}
	for _, forbidden := range []string{"sidecar://", "AuxPane", "nectere_nectere", "(../../docs/", "codex/AGENTS.md", "claude-4.6-cross-family"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("%s must not contain forbidden reference %q", label, forbidden)
		}
	}
}

func TestGenerateCursorBundle_DeterministicAndCheckMode(t *testing.T) {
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

	tmpOut := filepath.Join(t.TempDir(), "cursor")
	if err := writeDir(tmpOut, first, cursorManagedDirs); err != nil {
		t.Fatalf("writeDir: %v", err)
	}
	if err := checkDir(tmpOut, first, cursorManagedDirs); err != nil {
		t.Fatalf("checkDir after writeDir: %v", err)
	}

	// Drift detection must fail on modified files.
	pluginPath := filepath.Join(tmpOut, ".cursor-plugin", "plugin.json")
	origPlugin := mustReadFile(t, pluginPath)
	if err := os.WriteFile(pluginPath, append(slices.Clone(origPlugin), '\n'), 0o644); err != nil {
		t.Fatalf("drift temp plugin.json: %v", err)
	}
	if err := checkDir(tmpOut, first, cursorManagedDirs); err == nil || !strings.Contains(err.Error(), "drift .cursor-plugin/plugin.json") {
		t.Fatalf("expected drift error for .cursor-plugin/plugin.json, got: %v", err)
	}
	if err := writeDir(tmpOut, first, cursorManagedDirs); err != nil {
		t.Fatalf("repair writeDir: %v", err)
	}

	// Stale agent MD, stale exec dir, and stale skill reference pruning.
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

	err = checkDir(tmpOut, first, cursorManagedDirs)
	if err == nil ||
		!strings.Contains(err.Error(), "stale agents/stale-agent.md") ||
		!strings.Contains(err.Error(), "stale agents/stale-exec-dir") ||
		!strings.Contains(err.Error(), "stale skills/nectere/references/stale.md") {
		t.Fatalf("expected stale file & dir errors, got: %v", err)
	}
	if err := writeDir(tmpOut, first, cursorManagedDirs); err != nil {
		t.Fatalf("prune writeDir: %v", err)
	}
	for _, p := range []string{staleAgent, staleDir, staleRef} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be pruned, stat err=%v", p, err)
		}
	}
	if err := checkDir(tmpOut, first, cursorManagedDirs); err != nil {
		t.Fatalf("checkDir after pruning stale entries: %v", err)
	}
}

func TestCheckedInCursorBundleInSync(t *testing.T) {
	root := testRepoRoot(t)
	files, err := Generate(root, "")
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if err := checkDir(filepath.Join(root, "cursor"), files, cursorManagedDirs); err != nil {
		t.Fatalf("checked-in cursor/ is out of sync (run `go run ./cmd/cursor-gen`): %v", err)
	}
}

func TestGeneratedCursorManifestsAndSchemas(t *testing.T) {
	root := testRepoRoot(t)
	cursorDir := filepath.Join(root, "cursor")

	rvRaw := mustReadFile(t, filepath.Join(root, ".runtime_version"))
	wantVer := strings.TrimSpace(string(rvRaw))

	// 1. Validate cursor/.cursor-plugin/plugin.json.
	pluginRaw := mustReadFile(t, filepath.Join(cursorDir, ".cursor-plugin", "plugin.json"))
	if bytes.Contains(pluginRaw, []byte(`\u0026`)) {
		t.Fatalf("plugin.json should not HTML-escape '&'")
	}
	var pm cursorPluginManifest
	if err := json.Unmarshal(pluginRaw, &pm); err != nil {
		t.Fatalf("parse cursor/.cursor-plugin/plugin.json: %v", err)
	}
	if pm.Name != "cursor-nectere" || pm.Version != wantVer || strings.TrimSpace(pm.Author.Name) == "" {
		t.Fatalf("unexpected cursor plugin manifest: %+v want version %q", pm, wantVer)
	}
	if strings.TrimSpace(pm.Description) == "" || !strings.Contains(pm.Description, "Cursor") {
		t.Fatalf("cursor/.cursor-plugin/plugin.json description unexpected: %q", pm.Description)
	}
	for label, rel := range map[string]string{
		"logo":       pm.Logo,
		"rules":      pm.Rules,
		"skills":     pm.Skills,
		"agents":     pm.Agents,
		"hooks":      pm.Hooks,
		"mcpServers": pm.MCPServers,
	} {
		if !strings.HasPrefix(rel, "./") || strings.Contains(rel, "..") {
			t.Fatalf("plugin.json %s=%q must be ./-prefixed without '..'", label, rel)
		}
		target := filepath.Join(cursorDir, filepath.FromSlash(strings.TrimPrefix(rel, "./")))
		if _, err := os.Stat(target); err != nil {
			t.Fatalf("plugin.json %s target %s missing: %v", label, target, err)
		}
	}

	// 2. Validate cursor/.mcp.json.
	mcpRaw := mustReadFile(t, filepath.Join(cursorDir, ".mcp.json"))
	assertNoCursorLeaks(t, "cursor/.mcp.json", string(mcpRaw))
	var mc cursorMCPConfig
	if err := json.Unmarshal(mcpRaw, &mc); err != nil {
		t.Fatalf("parse cursor/.mcp.json: %v", err)
	}
	srv, ok := mc.MCPServers["nectere"]
	if !ok {
		t.Fatalf("cursor/.mcp.json missing mcpServers.nectere")
	}
	if srv.Type != "stdio" || srv.Command != "${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp" ||
		srv.Env["NECTERE_HOST"] != "cursor" || srv.Env["NECTERE_AUTO_DAEMON"] != "1" ||
		srv.Env["PLUGIN_ROOT"] != "${CURSOR_PLUGIN_ROOT}" {
		t.Fatalf("unexpected cursor MCP server config: %+v", srv)
	}

	// 3. Validate cursor/hooks/hooks.json (strictly flat v1 schema across all 8 events).
	hooksRaw := mustReadFile(t, filepath.Join(cursorDir, "hooks", "hooks.json"))
	assertNoCursorLeaks(t, "cursor/hooks/hooks.json", string(hooksRaw))
	var hc cursorHooksConfig
	if err := json.Unmarshal(hooksRaw, &hc); err != nil {
		t.Fatalf("parse cursor/hooks/hooks.json: %v", err)
	}
	if hc.Version != 1 {
		t.Fatalf("cursor/hooks/hooks.json version = %d, want 1", hc.Version)
	}
	wantEvents := []string{
		"sessionStart",
		"beforeSubmitPrompt",
		"preToolUse",
		"beforeMCPExecution",
		"postToolUse",
		"afterFileEdit",
		"postToolUseFailure",
		"stop",
	}
	if len(hc.Hooks) != len(wantEvents) {
		t.Fatalf("hooks count = %d, want %d", len(hc.Hooks), len(wantEvents))
	}
	for _, ev := range wantEvents {
		items := hc.Hooks[ev]
		if len(items) != 1 {
			t.Fatalf("hooks[%s] len = %d, want 1", ev, len(items))
		}
		wantCmd := "${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor " + ev
		if items[0].Command != wantCmd || items[0].Timeout <= 0 {
			t.Fatalf("hooks[%s] = %+v, want command %q", ev, items[0], wantCmd)
		}
	}
	// Verify no nested "hooks" array wrappers inside individual event items.
	var rawHooksDoc struct {
		Hooks map[string][]map[string]any `json:"hooks"`
	}
	if err := json.Unmarshal(hooksRaw, &rawHooksDoc); err != nil {
		t.Fatalf("unmarshal raw hooks: %v", err)
	}
	for ev, items := range rawHooksDoc.Hooks {
		for _, item := range items {
			if _, nested := item["hooks"]; nested {
				t.Fatalf("hooks[%s] must be flat Cursor v1 format (found nested hooks[] wrapper): %v", ev, item)
			}
		}
	}

	// 4. Validate cursor/rules/nectere-routing.mdc.
	ruleRaw := string(mustReadFile(t, filepath.Join(cursorDir, "rules", "nectere-routing.mdc")))
	ruleFM, ruleBody := splitYAMLFrontmatter(ruleRaw)
	var ruleMap map[string]any
	if err := yaml.Unmarshal([]byte(ruleFM), &ruleMap); err != nil {
		t.Fatalf("parse cursor rule frontmatter: %v", err)
	}
	if _, hasTrigger := ruleMap["trigger"]; hasTrigger {
		t.Fatalf("Cursor .mdc rule must not use Antigravity trigger key: %v", ruleMap)
	}
	if alwaysApply, ok := ruleMap["alwaysApply"].(bool); !ok || alwaysApply {
		t.Fatalf("Cursor .mdc rule expected alwaysApply: false, got %v", ruleMap["alwaysApply"])
	}
	assertNoCursorLeaks(t, "cursor/rules/nectere-routing.mdc", ruleRaw)
	if strings.TrimSpace(ruleBody) == "" {
		t.Fatalf("cursor/rules/nectere-routing.mdc empty body")
	}

	// 5. Validate cursor/skills/nectere/SKILL.md and references/*.md.
	skillRaw := string(mustReadFile(t, filepath.Join(cursorDir, "skills", "nectere", "SKILL.md")))
	skillFM, skillBody := splitYAMLFrontmatter(skillRaw)
	var parsedSkillFM struct {
		Name        string `yaml:"name"`
		Description string `yaml:"description"`
	}
	if err := yaml.Unmarshal([]byte(skillFM), &parsedSkillFM); err != nil || parsedSkillFM.Name != "nectere" || strings.TrimSpace(parsedSkillFM.Description) == "" {
		t.Fatalf("invalid cursor SKILL.md frontmatter: %v (%+v)", err, parsedSkillFM)
	}
	if len(skillBody) == 0 || len(skillBody) > 23500 {
		t.Fatalf("cursor SKILL.md body length %d out of bounds", len(skillBody))
	}
	assertNoCursorLeaks(t, "cursor/skills/nectere/SKILL.md", skillRaw)
	if !strings.Contains(skillRaw, "Full 43-agent catalog (`33` LLM `.md` subagents + `10` Style #3 `agent.json` exec manifests)") {
		t.Fatalf("cursor SKILL.md missing 43-agent catalog summary")
	}
	for _, refName := range []string{"routing-and-cascades.md", "specialist-agents-and-scale.md", "workspace-bus-and-accords.md"} {
		refRaw := string(mustReadFile(t, filepath.Join(cursorDir, "skills", "nectere", "references", refName)))
		assertNoCursorLeaks(t, "cursor/skills/nectere/references/"+refName, refRaw)
	}
}

func TestGeneratedCursorAgents_MDsAndExecJSONs(t *testing.T) {
	root := testRepoRoot(t)
	cursorAgentsDir := filepath.Join(root, "cursor", "agents")

	agentDirs, err := os.ReadDir(filepath.Join(root, "agents"))
	if err != nil {
		t.Fatalf("read agents/: %v", err)
	}
	var llmSlugs, execSlugs []string
	for _, e := range agentDirs {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		if raw, err := os.ReadFile(filepath.Join(root, "agents", e.Name(), "agent.json")); err == nil && bytes.Contains(raw, []byte(`"command_spec"`)) {
			execSlugs = append(execSlugs, e.Name())
		} else {
			llmSlugs = append(llmSlugs, e.Name())
		}
	}
	slices.Sort(llmSlugs)
	slices.Sort(execSlugs)
	if len(llmSlugs) != 33 || len(execSlugs) != 10 {
		t.Fatalf("unexpected repo agent counts: llm=%d exec=%d (want 33 LLM and 10 exec)", len(llmSlugs), len(execSlugs))
	}

	entries, err := os.ReadDir(cursorAgentsDir)
	if err != nil {
		t.Fatalf("read cursor/agents/: %v", err)
	}
	var actualMDs, actualDirs []string
	for _, e := range entries {
		if e.IsDir() {
			actualDirs = append(actualDirs, e.Name())
		} else if strings.HasSuffix(e.Name(), ".md") {
			actualMDs = append(actualMDs, strings.TrimSuffix(e.Name(), ".md"))
		}
	}
	slices.Sort(actualMDs)
	slices.Sort(actualDirs)
	if !slices.Equal(actualMDs, llmSlugs) {
		t.Fatalf("LLM agent .md files = %d, want %d", len(actualMDs), len(llmSlugs))
	}
	if !slices.Equal(actualDirs, execSlugs) {
		t.Fatalf("exec agent dirs = %v, want %v", actualDirs, execSlugs)
	}

	// Verify all Style #3 exec agents load cleanly via swarm.LoadAgentRegistry
	// while flat .md files are skipped cleanly.
	reg, err := swarm.LoadAgentRegistry(cursorAgentsDir)
	if err != nil {
		t.Fatalf("swarm.LoadAgentRegistry(cursor/agents): %v", err)
	}
	if reg.Len() != len(execSlugs) {
		t.Fatalf("swarm.LoadAgentRegistry(cursor/agents).Len() = %d, want %d", reg.Len(), len(execSlugs))
	}
	for _, slug := range execSlugs {
		if _, err := os.Stat(filepath.Join(cursorAgentsDir, slug+".md")); !os.IsNotExist(err) {
			t.Fatalf("Style #3 exec agent %s must NOT have a .md file", slug)
		}
		wantJSON := normalizeTrailingNewline(mustReadFile(t, filepath.Join(root, "agents", slug, "agent.json")))
		gotJSON := mustReadFile(t, filepath.Join(cursorAgentsDir, slug, "agent.json"))
		if !bytes.Equal(gotJSON, wantJSON) {
			t.Fatalf("cursor/agents/%s/agent.json differs from agents/%s/agent.json", slug, slug)
		}
		desc, ok := reg.Get(slug)
		if !ok || desc.Style != "executable" || desc.CommandSpec == nil {
			t.Fatalf("LoadAgentRegistry missing valid executable descriptor for %s: ok=%v %+v", slug, ok, desc)
		}
	}

	// Verify all LLM .md agents have strict frontmatter keys {name, description, model, readonly, is_background}.
	allowedKeys := map[string]bool{
		"name":          true,
		"description":   true,
		"model":         true,
		"readonly":      true,
		"is_background": true,
	}
	var fastCount, inheritCount, roCount, rwCount int
	bySlug := make(map[string]cursorAgentFrontmatter, len(llmSlugs))
	for _, slug := range llmSlugs {
		p := filepath.Join(cursorAgentsDir, slug+".md")
		raw := string(mustReadFile(t, p))
		fmStr, body := splitYAMLFrontmatter(raw)
		if strings.TrimSpace(fmStr) == "" || strings.TrimSpace(body) == "" {
			t.Fatalf("%s missing frontmatter or body", p)
		}
		var fmMap map[string]any
		if err := yaml.Unmarshal([]byte(fmStr), &fmMap); err != nil {
			t.Fatalf("unmarshal map %s: %v", p, err)
		}
		if len(fmMap) != len(allowedKeys) {
			t.Fatalf("%s frontmatter key count = %d, want %d (%v)", p, len(fmMap), len(allowedKeys), fmMap)
		}
		for k := range fmMap {
			if !allowedKeys[k] {
				t.Fatalf("%s has unexpected frontmatter key %q", p, k)
			}
		}
		var fm cursorAgentFrontmatter
		if err := yaml.Unmarshal([]byte(fmStr), &fm); err != nil {
			t.Fatalf("unmarshal struct %s: %v", p, err)
		}
		if fm.Name != slug || strings.TrimSpace(fm.Description) == "" {
			t.Fatalf("%s invalid name/description: %+v", p, fm)
		}
		switch fm.Model {
		case "fast":
			fastCount++
		case "inherit":
			inheritCount++
		default:
			t.Fatalf("%s unexpected model %q (want fast|inherit)", p, fm.Model)
		}
		if fm.Readonly {
			roCount++
		} else {
			rwCount++
		}
		if fm.IsBackground {
			t.Fatalf("%s expected is_background: false", p)
		}
		assertNoCursorLeaks(t, p, fm.Description+"\n"+body)
		bySlug[slug] = fm
	}

	if fastCount != 2 || inheritCount != len(llmSlugs)-2 {
		t.Fatalf("model distribution fast=%d inherit=%d, want 2/%d", fastCount, inheritCount, len(llmSlugs)-2)
	}
	if rwCount != 9 || roCount != len(llmSlugs)-9 {
		t.Fatalf("readonly distribution ro=%d rw=%d, want %d/9", roCount, rwCount, len(llmSlugs)-9)
	}
	if bySlug["micro-shard-scout"].Model != "fast" || bySlug["context-compactor-reducer"].Model != "fast" {
		t.Fatalf("expected micro-shard-scout and context-compactor-reducer to use model: fast")
	}
	if bySlug["dynamic-steering-controller"].Model != "inherit" || !bySlug["dynamic-steering-controller"].Readonly {
		t.Fatalf("expected dynamic-steering-controller to use model: inherit, readonly: true, got %+v", bySlug["dynamic-steering-controller"])
	}
	if !strings.Contains(string(mustReadFile(t, filepath.Join(cursorAgentsDir, "dynamic-steering-controller.md"))), `default_role = "operator"`) {
		t.Fatalf("dynamic-steering-controller.md missing default_role = \"operator\"")
	}
	for slug, wantRole := range map[string]string{
		"bft-authority-node":          "operator",
		"brokered-verify-worker":      "worker",
		"threshold-decrypt-custodian": "operator",
	} {
		desc, ok := reg.Get(slug)
		if !ok || desc.DefaultRole != wantRole {
			t.Fatalf("%s DefaultRole=%q ok=%v, want %q", slug, desc.DefaultRole, ok, wantRole)
		}
	}
	if !bySlug["nexum-verifier"].Readonly || bySlug["nexum-worker"].Readonly {
		t.Fatalf("unexpected readonly flags: verifier=%v worker=%v", bySlug["nexum-verifier"].Readonly, bySlug["nexum-worker"].Readonly)
	}
	if !strings.Contains(string(mustReadFile(t, filepath.Join(cursorAgentsDir, "nexum-worker.md"))), "## Peer Workspace Bus") {
		t.Fatalf("nexum-worker.md missing Peer Workspace Bus section")
	}
}

func TestConcurrentGenerateRace(t *testing.T) {
	root := testRepoRoot(t)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			files, err := Generate(root, "")
			if err != nil {
				errs <- err
				return
			}
			tmp := filepath.Join(t.TempDir(), "cursor")
			if err := writeDir(tmp, files, cursorManagedDirs); err != nil {
				errs <- err
				return
			}
			if err := checkDir(tmp, files, cursorManagedDirs); err != nil {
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

func TestInferDefaultRole(t *testing.T) {
	for _, tc := range []struct {
		name     string
		wantRole string
	}{
		{"dynamic-steering-controller", "operator"},
		{"bft-authority-node", "operator"},
		{"threshold-decrypt-custodian", "operator"},
		{"brokered-verify-worker", "worker"},
		{"comlink-mesh-broker", "broker"},
		{"throughput-pacer-daemon", "operator"},
		{"tree-budget-treasurer", "operator"},
		{"comlink-event-sentinel", "operator"},
		{"constitutional-invariant-guardian", "verifier"},
		{"capability-auction-dispatcher", "broker"},
	} {
		if got := inferDefaultRole(agentSpec{Name: tc.name}); got != tc.wantRole {
			t.Errorf("inferDefaultRole(%q) = %q, want %q", tc.name, got, tc.wantRole)
		}
	}
}

func mustReadFile(t *testing.T, p string) []byte {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	return b
}

func TestCursorHooks_FailureMatcherParityAndSemantics(t *testing.T) {
	root := testRepoRoot(t)
	hooksRaw := mustReadFile(t, filepath.Join(root, "cursor", "hooks", "hooks.json"))
	var hc cursorHooksConfig
	if err := json.Unmarshal(hooksRaw, &hc); err != nil {
		t.Fatalf("unmarshal cursor/hooks/hooks.json: %v", err)
	}

	pre := hc.Hooks["preToolUse"]
	beforeMCP := hc.Hooks["beforeMCPExecution"]
	post := hc.Hooks["postToolUse"]
	fail := hc.Hooks["postToolUseFailure"]
	if len(pre) != 1 || len(beforeMCP) != 1 || len(post) != 1 || len(fail) != 1 {
		t.Fatalf("expected 1 entry each for preToolUse/beforeMCPExecution/postToolUse/postToolUseFailure, got %d/%d/%d/%d",
			len(pre), len(beforeMCP), len(post), len(fail))
	}

	// Pre-tool auth matchers must remain narrow MCP-only (no widening, no new privileges).
	const wantPreMatcher = "MCP:.*|.*nectere.*|.*nex_.*"
	const wantBeforeMCPMatcher = ".*nectere.*|.*nex_.*"
	const wantPostMatcher = "Write|Edit|StrReplace|MultiEdit|Delete|Shell|Bash|apply_patch|MCP:.*|.*nectere.*|.*nex_.*"
	if pre[0].Matcher != wantPreMatcher {
		t.Fatalf("preToolUse matcher = %q, want %q", pre[0].Matcher, wantPreMatcher)
	}
	if beforeMCP[0].Matcher != wantBeforeMCPMatcher {
		t.Fatalf("beforeMCPExecution matcher = %q, want %q", beforeMCP[0].Matcher, wantBeforeMCPMatcher)
	}
	// postToolUseFailure must align exactly with postToolUse for built-in mutating tools + MCP.
	if fail[0].Matcher != post[0].Matcher || fail[0].Matcher != wantPostMatcher {
		t.Fatalf("postToolUseFailure matcher = %q, want parity with postToolUse %q", fail[0].Matcher, wantPostMatcher)
	}
	if fail[0].Command != "${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor postToolUseFailure" || fail[0].Timeout != 3 {
		t.Fatalf("unexpected postToolUseFailure item: %+v", fail[0])
	}

	// Confirm shared plugingen.CursorManifests (used by both cursor-gen and plugin-gen --target=cursor) matches byte-for-byte.
	meta, ver, err := plugingen.ResolveMetaAndVersion(root, "")
	if err != nil {
		t.Fatalf("ResolveMetaAndVersion: %v", err)
	}
	meta.Version = ver
	shared, err := plugingen.CursorManifests(meta, "nectere")
	if err != nil {
		t.Fatalf("CursorManifests: %v", err)
	}
	if !bytes.Equal(shared["hooks/hooks.json"], hooksRaw) {
		t.Fatalf("plugingen.CursorManifests hooks/hooks.json out of sync with checked-in cursor/hooks/hooks.json")
	}

	preExact := regexp.MustCompile("^(?:" + pre[0].Matcher + ")$")
	beforeMCPExact := regexp.MustCompile("^(?:" + beforeMCP[0].Matcher + ")$")
	failExact := regexp.MustCompile("^(?:" + fail[0].Matcher + ")$")
	failSub := regexp.MustCompile(fail[0].Matcher)

	for _, tool := range []string{
		"Write", "Edit", "StrReplace", "MultiEdit", "Delete", "Shell", "Bash", "apply_patch",
		"MCP:nex_workspace", "MCP:external_tool", "mcp__nectere__nex_work_report", "nex_task_claim", "nectere_nex_wait",
	} {
		if !failExact.MatchString(tool) || !failSub.MatchString(tool) {
			t.Fatalf("postToolUseFailure matcher %q must match %q", fail[0].Matcher, tool)
		}
	}
	for _, tool := range []string{"Write", "Edit", "StrReplace", "MultiEdit", "Delete", "Shell", "Bash", "apply_patch", "Read", "Grep", "Glob"} {
		if preExact.MatchString(tool) {
			t.Fatalf("preToolUse matcher %q must exclude built-in tool %q", pre[0].Matcher, tool)
		}
		if beforeMCPExact.MatchString(tool) {
			t.Fatalf("beforeMCPExecution matcher %q must exclude built-in tool %q", beforeMCP[0].Matcher, tool)
		}
	}
	for _, skip := range []string{"Read", "ReadFile", "Grep", "Glob", "LS", "SemanticSearch", "WebSearch", "Task"} {
		if failExact.MatchString(skip) || failSub.MatchString(skip) {
			t.Fatalf("postToolUseFailure matcher %q must exclude %q", fail[0].Matcher, skip)
		}
	}
	for _, exactSkip := range []string{"ShellOutput", "DeleteLine", "TodoWrite"} {
		if failExact.MatchString(exactSkip) {
			t.Fatalf("anchored postToolUseFailure matcher %q must exclude %q", fail[0].Matcher, exactSkip)
		}
	}

	// Verify real CursorAdapter + Observer + Evaluator semantics for built-in tool failures:
	// opaque classification, no invented terminal turn (SafeHandoffPoint=false),
	// no duplicate events across retries, and clean visibility-boundary recovery on both sides.
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 22, 5, 0, 0, time.UTC), "cursor-fail-sem")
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
		Runtime:            contract.RuntimeCursor,
		Source:             contract.SourceHook,
		Mode:               cogito.ModeHookInteractive,
		SessionIncarnation: "inc-cursor-fm",
		SwarmID:            "swm-cursor-fm",
		RootSwarmID:        "swm-cursor-fm",
		MemberName:         swarm.RoleCoordinator,
		MemberRole:         contract.RoleCoordinator,
	}
	adapter := cogito.NewCursorAdapter(id, clk)
	ctx := context.Background()

	// 1. beforeSubmitPrompt -> PhasePreTurn (seq 1).
	preRes, err := adapter.AdaptAndObserve(ctx, obs, cogito.CursorRawEvent{
		RawMetadata: cogito.RawMetadata{
			NativeEventID: swarm.HookNativeEventID(contract.RuntimeCursor, id.SwarmID, id.MemberName, "conv-cur-1", "hook_before_submit_prompt", "gen-cur-1"),
			LogicalTurnID: "gen-cur-1",
		},
		Type: "hook_before_submit_prompt",
	})
	if err != nil || !preRes.Emitted || preRes.Event.Phase != contract.PhasePreTurn || preRes.Event.MonotonicSeq != 1 {
		t.Fatalf("unexpected pre_turn result: res=%+v err=%v", preRes, err)
	}

	// 2. Non-error postToolUse produces zero turn event (cannot duplicate postToolUseFailure).
	okToolRes, err := adapter.AdaptAndObserve(ctx, obs, cogito.CursorRawEvent{
		RawMetadata: cogito.RawMetadata{LogicalTurnID: "gen-cur-1"},
		Type:        "hook_post_tool_use",
	})
	if err != nil || okToolRes.Emitted || okToolRes.IgnoreReason != cogito.IgnoreStatusNoise {
		t.Fatalf("expected non-error postToolUse ignored as noise, got res=%+v err=%v", okToolRes, err)
	}

	// 3. Built-in Shell postToolUseFailure with pre-visibility abort -> 0 visible state; retry commits once.
	shellNorm, err := adapter.Normalize(cogito.CursorRawEvent{
		RawMetadata: cogito.RawMetadata{
			NativeEventID:   swarm.HookNativeEventID(contract.RuntimeCursor, id.SwarmID, id.MemberName, "conv-cur-1", "hook_post_tool_use_failure", "toolu-shell-1"),
			LogicalTurnID:   "gen-cur-1",
			RawErrorMessage: "timeout",
		},
		Type:    "hook_post_tool_use_failure",
		IsError: true,
	})
	if err != nil || !shellNorm.Emitted || shellNorm.Event.Phase != contract.PhaseFailed || shellNorm.Event.MonotonicSeq != 2 {
		t.Fatalf("unexpected shell failure normalize: res=%+v err=%v", shellNorm, err)
	}
	failBeforeOnce = true
	if err := obs.ObserveTurn(ctx, shellNorm.Event); !errors.Is(err, cogito.ErrInterruptedPreCommit) {
		t.Fatalf("expected pre-commit interruption error, got %v", err)
	}
	if _, visible := obs.Committed(contract.SourceHook, shellNorm.Event.EventID); visible {
		t.Fatalf("pre-visibility abort must not leave event visible")
	}
	if err := obs.ObserveTurn(ctx, shellNorm.Event); err != nil {
		t.Fatalf("retry after pre-visibility abort failed: %v", err)
	}
	shellRec, ok := obs.Committed(contract.SourceHook, shellNorm.Event.EventID)
	if !ok || shellRec.Event.Cogito == nil {
		t.Fatalf("expected committed shell failure observation")
	}
	if shellRec.Event.Cogito.SafeHandoffPoint {
		t.Fatalf("built-in tool failure must NOT invent a terminal turn (SafeHandoffPoint=true): %+v", shellRec.Event.Cogito)
	}
	if !shellRec.Event.MissingHook || shellRec.Event.CoverageGapReason != contract.ReasonCoverageGap {
		t.Fatalf("expected honest interactive coverage gap metadata on hook failure: %+v", shellRec.Event)
	}
	if err := cogito.ValidateTurnEventPrivacy(shellRec.Event); err != nil {
		t.Fatalf("privacy violation on shell failure event: %v", err)
	}
	if err := cogito.ValidateObservationPrivacy(*shellRec.Event.Cogito); err != nil {
		t.Fatalf("privacy violation on shell failure observation: %v", err)
	}

	// 4. Distinct StrReplace failure with post-visibility ack loss -> retry deduplicates cleanly.
	editNorm, err := adapter.Normalize(cogito.CursorRawEvent{
		RawMetadata: cogito.RawMetadata{
			NativeEventID:   swarm.HookNativeEventID(contract.RuntimeCursor, id.SwarmID, id.MemberName, "conv-cur-1", "hook_post_tool_use_failure", "toolu-sr-2"),
			LogicalTurnID:   "gen-cur-1",
			RawErrorMessage: "permission denied",
		},
		Type:    "hook_post_tool_use_failure",
		IsError: true,
	})
	if err != nil || !editNorm.Emitted || editNorm.Event.Phase != contract.PhaseFailed || editNorm.Event.MonotonicSeq != 3 {
		t.Fatalf("unexpected StrReplace failure normalize: res=%+v err=%v", editNorm, err)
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
		t.Fatalf("unexpected StrReplace failure observation: %+v", editRec.Event.Cogito)
	}

	// 5. Real stop -> PhasePostTurn (seq 4, SafeHandoffPoint=true), zero sequence gaps.
	stopRes, err := adapter.AdaptAndObserve(ctx, obs, cogito.CursorRawEvent{
		RawMetadata: cogito.RawMetadata{
			NativeEventID: swarm.HookNativeEventID(contract.RuntimeCursor, id.SwarmID, id.MemberName, "conv-cur-1", "hook_stop", "stop-cur-1"),
			LogicalTurnID: "gen-cur-1",
		},
		Type: "hook_stop",
	})
	if err != nil || !stopRes.Emitted || stopRes.Event.Phase != contract.PhasePostTurn || stopRes.Event.MonotonicSeq != 4 {
		t.Fatalf("unexpected stop result: res=%+v err=%v", stopRes, err)
	}
	stopRec, _ := obs.Committed(contract.SourceHook, stopRes.Event.EventID)
	if stopRec.Event.Cogito == nil || !stopRec.Event.Cogito.SafeHandoffPoint {
		t.Fatalf("expected stop to mark real terminal handoff point: %+v", stopRec.Event.Cogito)
	}
	stats := obs.Stats()
	if stats.CommittedEvents != 4 || stats.DuplicatesSuppressed != 1 || stats.GapsDetected != 0 || obs.TotalMissingEvents() != 0 {
		t.Fatalf("unexpected observer stats: %+v missing=%d", stats, obs.TotalMissingEvents())
	}
}
