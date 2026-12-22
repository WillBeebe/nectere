package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/cmd/internal/plugingen"
	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"gopkg.in/yaml.v3"
)

func testRepoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	return root
}

func TestLegacyHostManifestTranslation(t *testing.T) {
	schemaPath := "~/.gemini/" + activeconv.AntigravityHostID + "/mcp/*.json"
	model := "pro-max"
	if got := rewriteModelAndToolTokens(schemaPath + " " + model); got != "MCP schema files auto:critical" {
		t.Errorf("unexpected translated prompt %q", got)
	}
	if got := codexReasoningEffort(agentSpec{ConfiguredModel: model}); got != "xhigh" {
		t.Errorf("unexpected reasoning effort %q", got)
	}
}

func TestGenerateCodexBundle_DeterministicAndCheckMode(t *testing.T) {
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

	tmpOut := filepath.Join(t.TempDir(), "codex")
	if err := WriteDir(tmpOut, first); err != nil {
		t.Fatalf("WriteDir: %v", err)
	}
	if err := CheckDir(tmpOut, first); err != nil {
		t.Fatalf("CheckDir after WriteDir: %v", err)
	}

	// Drift detection must fail on modified files.
	pluginPath := filepath.Join(tmpOut, "plugin.json")
	origPlugin, err := os.ReadFile(pluginPath)
	if err != nil {
		t.Fatalf("read temp plugin.json: %v", err)
	}
	if err := os.WriteFile(pluginPath, append(slices.Clone(origPlugin), '\n'), 0o644); err != nil {
		t.Fatalf("drift temp plugin.json: %v", err)
	}
	if err := CheckDir(tmpOut, first); err == nil || !strings.Contains(err.Error(), "drift plugin.json") {
		t.Fatalf("expected drift error for plugin.json, got: %v", err)
	}
	if err := WriteDir(tmpOut, first); err != nil {
		t.Fatalf("repair WriteDir: %v", err)
	}

	// Stale agent TOML and stale exec subdirectory detection + pruning.
	stalePath := filepath.Join(tmpOut, "agents", "stale-agent.toml")
	if err := os.WriteFile(stalePath, []byte("name = \"stale-agent\"\n"), 0o644); err != nil {
		t.Fatalf("write stale agent: %v", err)
	}
	staleDir := filepath.Join(tmpOut, "agents", "stale-exec-dir")
	if err := os.MkdirAll(staleDir, 0o755); err != nil {
		t.Fatalf("mkdir stale exec dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(staleDir, "agent.json"), []byte("{}"), 0o644); err != nil {
		t.Fatalf("write stale exec agent.json: %v", err)
	}
	if err := CheckDir(tmpOut, first); err == nil ||
		!strings.Contains(err.Error(), "stale agents/stale-agent.toml") ||
		!strings.Contains(err.Error(), "stale agents/stale-exec-dir") {
		t.Fatalf("expected stale file & dir errors, got: %v", err)
	}
	if err := WriteDir(tmpOut, first); err != nil {
		t.Fatalf("prune WriteDir: %v", err)
	}
	if _, err := os.Stat(stalePath); !os.IsNotExist(err) {
		t.Fatalf("expected stale file to be pruned, stat err=%v", err)
	}
	if _, err := os.Stat(staleDir); !os.IsNotExist(err) {
		t.Fatalf("expected stale dir to be pruned, stat err=%v", err)
	}
	if err := CheckDir(tmpOut, first); err != nil {
		t.Fatalf("CheckDir after pruning stale entries: %v", err)
	}
}

func TestCheckedInCodexBundleInSync(t *testing.T) {
	root := testRepoRoot(t)
	files, err := Generate(root, "")
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if err := CheckDir(filepath.Join(root, "codex"), files); err != nil {
		t.Fatalf("checked-in codex/ is out of sync (run `go run ./cmd/codex-gen`): %v", err)
	}
}

func TestGeneratedCodexManifestsAndSchemas(t *testing.T) {
	root := testRepoRoot(t)
	codexDir := filepath.Join(root, "codex")

	rvRaw, err := os.ReadFile(filepath.Join(root, ".runtime_version"))
	if err != nil {
		t.Fatalf("read .runtime_version: %v", err)
	}
	wantVer := strings.TrimSpace(string(rvRaw))

	// 1. Validate codex/plugin.json (Agent Plugins 1.0.0 + OpenAI extension).
	pluginRaw, err := os.ReadFile(filepath.Join(codexDir, "plugin.json"))
	if err != nil {
		t.Fatalf("read codex/plugin.json: %v", err)
	}
	if bytes.Contains(pluginRaw, []byte(`\u0026`)) {
		t.Fatalf("codex/plugin.json should not HTML-escape '&'")
	}
	native, err := os.ReadFile(filepath.Join(codexDir, ".codex-plugin", "plugin.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(native, pluginRaw) {
		t.Fatal("Codex and Agent Plugins manifests differ")
	}
	var pm plugingen.CodexPluginManifest
	if err := json.Unmarshal(pluginRaw, &pm); err != nil {
		t.Fatalf("parse codex/plugin.json: %v", err)
	}
	if pm.Name != "codex-nectere" || pm.Version != wantVer {
		t.Fatalf("unexpected plugin name/version: %+v want version %q", pm, wantVer)
	}
	if strings.TrimSpace(pm.Description) == "" || !strings.Contains(pm.Description, "OpenAI Codex") {
		t.Fatalf("codex/plugin.json description unexpected: %q", pm.Description)
	}
	for label, rel := range map[string]string{
		"skills":       pm.Skills,
		"mcpServers":   pm.MCPServers,
		"hooks":        pm.Hooks,
		"agents":       pm.Agents,
		"instructions": pm.Instructions,
	} {
		if !strings.HasPrefix(rel, "./") || strings.Contains(rel, "..") {
			t.Fatalf("plugin.json %s=%q must be ./-prefixed without '..'", label, rel)
		}
		target := filepath.Join(codexDir, filepath.FromSlash(strings.TrimPrefix(rel, "./")))
		if _, err := os.Stat(target); err != nil {
			t.Fatalf("plugin.json %s target %s missing: %v", label, target, err)
		}
	}
	ext, ok := pm.Extensions["com.openai"]
	if !ok || ext.Schema != "agent-plugins/1.0.0" || len(ext.DefaultPrompt) == 0 {
		t.Fatalf("plugin.json missing valid extensions.com.openai block: %+v", pm.Extensions)
	}

	if pm.Hooks != "./hooks.json" {
		t.Fatalf("native Codex manifest hooks = %q, want ./hooks.json", pm.Hooks)
	}

	// 2. Validate codex/.mcp.json.
	mcpRaw, err := os.ReadFile(filepath.Join(codexDir, ".mcp.json"))
	if err != nil {
		t.Fatalf("read codex/.mcp.json: %v", err)
	}
	var mc plugingen.CodexMCPConfig
	if err := json.Unmarshal(mcpRaw, &mc); err != nil {
		t.Fatalf("parse codex/.mcp.json: %v", err)
	}
	srv, ok := mc.MCPServers["nectere"]
	if !ok {
		t.Fatalf("codex/.mcp.json missing mcpServers.nectere")
	}
	if srv.Type != "stdio" || srv.Cwd != "." || srv.Command != "./bin/nectere-mcp" || len(srv.Args) != 0 ||
		srv.Env["NECTERE_HOST"] != "codex" || srv.Env["NECTERE_AUTO_DAEMON"] != "1" {
		t.Fatalf("unexpected nectere MCP server config: %+v", srv)
	}

	// 3. Validate codex/hooks.json (all 5 Codex lifecycle events).
	hooksRaw, err := os.ReadFile(filepath.Join(codexDir, "hooks.json"))
	if err != nil {
		t.Fatalf("read codex/hooks.json: %v", err)
	}
	var hc plugingen.CodexHooksConfig
	if err := json.Unmarshal(hooksRaw, &hc); err != nil {
		t.Fatalf("parse codex/hooks.json: %v", err)
	}
	wantHooks := map[string]string{
		"SessionStart":     "session-start",
		"UserPromptSubmit": "user-prompt-submit",
		"PreToolUse":       "pre-tool-use",
		"PostToolUse":      "post-tool-use",
		"Stop":             "stop",
	}
	for eventKey, subcmd := range wantHooks {
		groups := hc.Hooks[eventKey]
		if len(groups) == 0 || len(groups[0].Hooks) == 0 {
			t.Fatalf("codex/hooks.json missing hook group for %s", eventKey)
		}
		h := groups[0].Hooks[0]
		wantCmd := `"${PLUGIN_ROOT}/bin/nectere-hook" --format=codex ` + subcmd
		if h.Type != "command" || h.Command != wantCmd || h.Timeout <= 0 {
			t.Fatalf("hooks[%s] = %+v, want command %q", eventKey, h, wantCmd)
		}
	}

	// 4. Validate codex/AGENTS.md & codex/skills/nectere/SKILL.md.
	agentsMD, err := os.ReadFile(filepath.Join(codexDir, "AGENTS.md"))
	if err != nil {
		t.Fatalf("read codex/AGENTS.md: %v", err)
	}
	if leaks := findHostLeaks(string(agentsMD)); len(leaks) > 0 {
		t.Fatalf("codex/AGENTS.md leaked host or stale release references: %v", leaks)
	}
	for _, tok := range []string{
		"dag-ctl daemon", "POST|GET|DELETE http://127.0.0.1:<port>/mcp",
		"Authorization: Bearer nexexec1.*", "nectere-hook --format=codex",
		"nex_work_report", "nex_wait",
		"33 Total", "10 Total",
		"agents/zero-token-gate-witness/agent.json", "agents/nexum-worker.toml",
		"agents/dynamic-steering-controller.toml",
		"agents/bft-authority-node/agent.json",
		"agents/brokered-verify-worker/agent.json",
		"agents/threshold-decrypt-custodian/agent.json",
	} {
		if !strings.Contains(string(agentsMD), tok) {
			t.Fatalf("codex/AGENTS.md missing %q", tok)
		}
	}

	skillRaw, err := os.ReadFile(filepath.Join(codexDir, "skills", "nectere", "SKILL.md"))
	if err != nil {
		t.Fatalf("read codex/skills/nectere/SKILL.md: %v", err)
	}
	fmStr, bodyStr := splitYAMLFrontmatter(string(skillRaw))
	var skillFM struct {
		Name        string `yaml:"name"`
		Description string `yaml:"description"`
	}
	if err := yaml.Unmarshal([]byte(fmStr), &skillFM); err != nil || skillFM.Name != "nectere" || strings.TrimSpace(skillFM.Description) == "" {
		t.Fatalf("invalid codex SKILL.md frontmatter: %v (%+v)", err, skillFM)
	}
	if len(bodyStr) == 0 || len(bodyStr) > 23500 {
		t.Fatalf("codex SKILL.md body length %d out of bounds", len(bodyStr))
	}
	for _, forbidden := range []string{"sidecar://", "(references/", "(../../docs/", "AuxPane", "nectere_nectere"} {
		if strings.Contains(string(skillRaw), forbidden) {
			t.Fatalf("codex SKILL.md must not contain host-only or broken link %q", forbidden)
		}
	}
	for _, want := range []string{"dag-ctl daemon url --host codex", "nex_worker_manage(action=\"models\")", "Luna", "Terra", "Sol", "Astra", "xhigh",
		"nex_swarm_init(host_peer=...)", "nex_worker_spawn(swarm_id=remote_id, transport=\"local\""} {
		if !strings.Contains(bodyStr, want) {
			t.Fatalf("generated skill missing Codex routing guidance %q", want)
		}
	}
	if strings.Contains(bodyStr, "gpt-5.") {
		t.Fatal("generated skill pins an older Codex model")
	}
	if leaks := findHostLeaks(string(skillRaw)); len(leaks) > 0 {
		t.Fatalf("codex SKILL.md leaked host tool/model references: %v", leaks)
	}
	if !strings.Contains(string(skillRaw), "Full 43-agent catalog (`33` LLM `.toml` profiles + `10` Style #3 `agent.json` exec manifests)") {
		t.Fatalf("codex SKILL.md missing 43-agent catalog summary")
	}
	for _, want := range []string{"after_seq", "wait_seconds=20", "Remove merged scratch worktrees immediately", "Deliver the final report in the initiating chat", "nex_artifact_read(task_names=[...])"} {
		if !strings.Contains(bodyStr, want) {
			t.Fatalf("generated skill missing coordinator closeout guidance %q", want)
		}
	}
}

func TestGeneratedCodexAgents_TOMLsAndExecJSONs(t *testing.T) {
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
		rawJSON, err := os.ReadFile(filepath.Join(root, "agents", d.Name(), "agent.json"))
		if err != nil {
			if os.IsNotExist(err) {
				if _, mdErr := os.Stat(filepath.Join(root, "agents", d.Name(), "agent.md")); mdErr == nil {
					llmSlugs = append(llmSlugs, d.Name())
					continue
				}
			}
			t.Fatalf("read agents/%s/agent.json: %v", d.Name(), err)
		}
		var aj rawAgentJSON
		if err := json.Unmarshal(rawJSON, &aj); err != nil {
			t.Fatalf("parse agents/%s/agent.json: %v", d.Name(), err)
		}
		if aj.CommandSpec != nil {
			execSlugs = append(execSlugs, d.Name())
		} else {
			llmSlugs = append(llmSlugs, d.Name())
		}
	}
	slices.Sort(llmSlugs)
	slices.Sort(execSlugs)
	if len(llmSlugs) != 33 || len(execSlugs) != 10 {
		t.Fatalf("unexpected agent split: llm=%d exec=%d (want 33 LLM and 10 exec)", len(llmSlugs), len(execSlugs))
	}

	codexAgentsDir := filepath.Join(root, "codex", "agents")
	entries, err := os.ReadDir(codexAgentsDir)
	if err != nil {
		t.Fatalf("read codex/agents/: %v", err)
	}
	var actualTOMLs, actualDirs []string
	for _, e := range entries {
		if e.IsDir() {
			actualDirs = append(actualDirs, e.Name())
		} else {
			actualTOMLs = append(actualTOMLs, e.Name())
		}
	}
	slices.Sort(actualTOMLs)
	slices.Sort(actualDirs)

	if len(actualTOMLs) != len(llmSlugs) {
		t.Fatalf("expected %d LLM TOMLs, got %d (%v)", len(llmSlugs), len(actualTOMLs), actualTOMLs)
	}
	if !slices.Equal(actualDirs, execSlugs) {
		t.Fatalf("exec agent dirs = %v, want %v", actualDirs, execSlugs)
	}

	// Verify all 10 Style #3 exec agents have exact copied agent.json and NO .toml.
	for _, slug := range execSlugs {
		if _, err := os.Stat(filepath.Join(codexAgentsDir, slug+".toml")); !os.IsNotExist(err) {
			t.Fatalf("Style #3 exec agent %s must NOT have a .toml file", slug)
		}
		wantJSON := normalizeTrailingNewline(mustReadFile(t, filepath.Join(root, "agents", slug, "agent.json")))
		gotJSON := mustReadFile(t, filepath.Join(codexAgentsDir, slug, "agent.json"))
		if !bytes.Equal(gotJSON, wantJSON) {
			t.Fatalf("codex/agents/%s/agent.json differs from agents/%s/agent.json", slug, slug)
		}
		var aj rawAgentJSON
		if err := json.Unmarshal(gotJSON, &aj); err != nil || aj.CommandSpec == nil {
			t.Fatalf("codex/agents/%s/agent.json invalid command_spec: %v", slug, err)
		}
	}

	// Verify all 33 LLM agents have strictly valid TOMLs with rewritten tool/model refs.
	allowedKeys := map[string]bool{
		"name":                   true,
		"description":            true,
		"model_reasoning_effort": true,
		"sandbox_mode":           true,
		"developer_instructions": true,
	}
	validEfforts := map[string]bool{"low": true, "medium": true, "high": true, "xhigh": true}
	validSandboxes := map[string]bool{"read-only": true, "workspace-write": true}

	parsed := make(map[string]map[string]string, len(llmSlugs))
	for _, slug := range llmSlugs {
		path := filepath.Join(codexAgentsDir, slug+".toml")
		raw := mustReadFile(t, path)
		kv, err := parseStrictAgentTOML(string(raw))
		if err != nil {
			t.Fatalf("strict TOML parse %s: %v", path, err)
		}
		for k := range kv {
			if !allowedKeys[k] {
				t.Fatalf("%s has unknown key %q", path, k)
			}
		}
		for k := range allowedKeys {
			if strings.TrimSpace(kv[k]) == "" {
				t.Fatalf("%s missing required key %q", path, k)
			}
		}
		if kv["name"] != slug {
			t.Fatalf("%s name=%q want %q", path, kv["name"], slug)
		}
		if !validEfforts[kv["model_reasoning_effort"]] {
			t.Fatalf("%s invalid model_reasoning_effort=%q", path, kv["model_reasoning_effort"])
		}
		if !validSandboxes[kv["sandbox_mode"]] {
			t.Fatalf("%s invalid sandbox_mode=%q", path, kv["sandbox_mode"])
		}
		if leaks := findHostLeaks(kv["description"] + "\n" + kv["developer_instructions"]); len(leaks) > 0 {
			t.Fatalf("%s leaked host tool/model references: %v", path, leaks)
		}
		for _, stale := range []string{"gpt-5.", "gemini-wtu", "Gemini 4", "pinned to Gemini", "gemini-next-v2"} {
			if strings.Contains(kv["developer_instructions"]+kv["description"], stale) {
				t.Fatalf("%s contains host-specific model pin or routing guidance %q", path, stale)
			}
		}
		parsed[slug] = kv
	}

	readOnlyExpected := []string{
		"dag-coordinator",
		"nexum-verifier",
		"red-team-auditor",
		"micro-shard-scout",
		"constitutional-invariant-guardian",
		"dynamic-steering-controller",
	}
	for _, slug := range readOnlyExpected {
		if got := parsed[slug]["sandbox_mode"]; got != "read-only" {
			t.Fatalf("%s sandbox_mode=%q want read-only", slug, got)
		}
	}

	writeExpected := []string{
		"nexum-worker",
		"worktree-merge-train",
		"comlink-remote-executor",
		"swarm-researcher",
		"synthesizer",
	}
	for _, slug := range writeExpected {
		if got := parsed[slug]["sandbox_mode"]; got != "workspace-write" {
			t.Fatalf("%s sandbox_mode=%q want workspace-write", slug, got)
		}
	}

	if parsed["micro-shard-scout"]["model_reasoning_effort"] != "low" {
		t.Fatalf("micro-shard-scout effort=%q want low", parsed["micro-shard-scout"]["model_reasoning_effort"])
	}
	if parsed["dag-coordinator"]["model_reasoning_effort"] != "medium" {
		t.Fatalf("dag-coordinator effort=%q want medium", parsed["dag-coordinator"]["model_reasoning_effort"])
	}
	if parsed["nexum-worker"]["model_reasoning_effort"] != "high" {
		t.Fatalf("nexum-worker effort=%q want high", parsed["nexum-worker"]["model_reasoning_effort"])
	}
	if parsed["dynamic-steering-controller"]["model_reasoning_effort"] != "medium" {
		t.Fatalf("dynamic-steering-controller effort=%q want medium", parsed["dynamic-steering-controller"]["model_reasoning_effort"])
	}
	if !bytes.Contains(mustReadFile(t, filepath.Join(codexAgentsDir, "dynamic-steering-controller.toml")), []byte("# Role: operator | Sandbox: read-only")) {
		t.Fatalf("dynamic-steering-controller.toml missing operator role header")
	}
	if !strings.Contains(parsed["nexum-worker"]["developer_instructions"], "## Peer Workspace Bus") {
		t.Fatalf("nexum-worker.toml missing Peer Workspace Bus section from agents_portable")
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
			tmp := filepath.Join(t.TempDir(), "codex")
			if err := WriteDir(tmp, files); err != nil {
				errs <- err
				return
			}
			if err := CheckDir(tmp, files); err != nil {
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

var hostLeakPattern = regexp.MustCompile(strings.Join([]string{
	`\b(?:flash-lite|flash-next|pro-next|pro-high|pro-max|opus-(?:low|medium|high|max)|anthropic-3p|google-flash-lite|google-flash|google-pro)\b`,
	`\b(?:read_file|write_file|edit_file|replace_file_content|multi_replace_file_content|write_to_file|run_command|search_web|skill_search|send_message|invoke_subagent|define_subagent|manage_subagents|ask_question|update_focus|update_steps|manage_task|call_mcp_tool|swarm_manage)\b`,
	regexp.QuoteMeta(activeconv.AntigravityHostID) + `[-_]nectere`,
	`nectere_nectere`,
	`\.gemini/` + regexp.QuoteMeta(activeconv.AntigravityHostID),
	`\.gemini/antigravity`,
	`sidecar://`,
	`\bNexum\s+v[0-9]+\.[0-9]+(?:\.[0-9]+)?\b`,
}, `|`))

func findHostLeaks(text string) []string {
	matches := hostLeakPattern.FindAllString(text, -1)
	if len(matches) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(matches))
	var uniq []string
	for _, m := range matches {
		if !seen[m] {
			seen[m] = true
			uniq = append(uniq, m)
		}
	}
	slices.Sort(uniq)
	return uniq
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return b
}

// parseStrictAgentTOML implements a strict TOML subset parser for flat key/value
// agent files supporting basic strings and multiline basic strings.
func parseStrictAgentTOML(src string) (map[string]string, error) {
	out := make(map[string]string)
	i := 0
	n := len(src)
	skipSpace := func() {
		for i < n && (src[i] == ' ' || src[i] == '\t') {
			i++
		}
	}
	for i < n {
		for i < n {
			skipSpace()
			if i >= n {
				break
			}
			if src[i] == '\n' || src[i] == '\r' {
				i++
				continue
			}
			if src[i] == '#' {
				for i < n && src[i] != '\n' {
					i++
				}
				continue
			}
			break
		}
		if i >= n {
			break
		}
		keyStart := i
		for i < n && (src[i] == '_' || src[i] == '-' || (src[i] >= 'a' && src[i] <= 'z') || (src[i] >= 'A' && src[i] <= 'Z') || (src[i] >= '0' && src[i] <= '9')) {
			i++
		}
		key := src[keyStart:i]
		if key == "" {
			return nil, os.ErrInvalid
		}
		if _, dup := out[key]; dup {
			return nil, os.ErrExist
		}
		skipSpace()
		if i >= n || src[i] != '=' {
			return nil, os.ErrInvalid
		}
		i++
		skipSpace()

		var val string
		var err error
		if strings.HasPrefix(src[i:], "\"\"\"") {
			i += 3
			if i < n && src[i] == '\n' {
				i++
			}
			val, i, err = scanTOMLString(src, i, true)
		} else if i < n && src[i] == '"' {
			i++
			val, i, err = scanTOMLString(src, i, false)
		} else {
			return nil, os.ErrInvalid
		}
		if err != nil {
			return nil, err
		}
		out[key] = val

		skipSpace()
		if i < n && src[i] == '#' {
			for i < n && src[i] != '\n' {
				i++
			}
		}
		if i < n {
			if src[i] == '\r' {
				i++
			}
			if i < n && src[i] != '\n' {
				return nil, os.ErrInvalid
			}
			if i < n {
				i++
			}
		}
	}
	return out, nil
}

func scanTOMLString(src string, i int, multiline bool) (string, int, error) {
	var b strings.Builder
	n := len(src)
	for i < n {
		if multiline && strings.HasPrefix(src[i:], "\"\"\"") {
			return b.String(), i + 3, nil
		}
		if !multiline && src[i] == '"' {
			return b.String(), i + 1, nil
		}
		if !multiline && (src[i] == '\n' || src[i] == '\r') {
			return "", i, os.ErrInvalid
		}
		if src[i] == '\\' {
			i++
			if i >= n {
				return "", i, os.ErrInvalid
			}
			switch src[i] {
			case 'n':
				b.WriteByte('\n')
				i++
			case 'r':
				b.WriteByte('\r')
				i++
			case 't':
				b.WriteByte('\t')
				i++
			case '\\':
				b.WriteByte('\\')
				i++
			case '"':
				b.WriteByte('"')
				i++
			case 'u':
				if i+5 > n {
					return "", i, os.ErrInvalid
				}
				code, err := strconv.ParseUint(src[i+1:i+5], 16, 32)
				if err != nil {
					return "", i, err
				}
				b.WriteRune(rune(code))
				i += 5
			case '\n', '\r':
				if !multiline {
					return "", i, os.ErrInvalid
				}
				for i < n && (src[i] == '\n' || src[i] == '\r' || src[i] == ' ' || src[i] == '\t') {
					i++
				}
			default:
				return "", i, os.ErrInvalid
			}
			continue
		}
		r, w := utf8.DecodeRuneInString(src[i:])
		b.WriteRune(r)
		i += w
	}
	return "", i, os.ErrInvalid
}
