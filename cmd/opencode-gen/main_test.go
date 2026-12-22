package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/cmd/internal/plugingen"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"gopkg.in/yaml.v3"
)

var (
	opencodeForbiddenPluginRootRe = regexp.MustCompile(`\$\{(?:CURSOR_)?PLUGIN_ROOT\}`)
	tsImportRe                    = regexp.MustCompile(`(?m)^\s*import\s+(?:type\s+)?[\s\S]*?\s+from\s+["']([^"']+)["']`)
	tsRequireRe                   = regexp.MustCompile(`\brequire\(\s*["']([^"']+)["']\s*\)`)
)

func testRepoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	return root
}

func assertNoOpenCodeLeaks(t *testing.T, label, text string) {
	t.Helper()
	if leaks := plugingen.FindHostLeaks(text, opencodeForbiddenPluginRootRe); len(leaks) > 0 {
		t.Fatalf("%s leaked host or ${PLUGIN_ROOT}/${CURSOR_PLUGIN_ROOT} tokens: %v", label, leaks)
	}
	for _, forbidden := range []string{
		"sidecar://",
		"AuxPane",
		"nectere_nectere",
		"(../../docs/",
		"codex/AGENTS.md",
		"cursor-nectere",
		"CURSOR_CONFIG_DIR",
	} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("%s must not contain forbidden reference %q", label, forbidden)
		}
	}
}

func TestGenerateOpenCodeBundle_DeterministicAndCheckMode(t *testing.T) {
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

	tmpOut := filepath.Join(t.TempDir(), "opencode")
	if err := plugingen.WriteDir(tmpOut, first, opencodeManagedDirs); err != nil {
		t.Fatalf("WriteDir: %v", err)
	}
	if err := plugingen.CheckDir(tmpOut, first, opencodeManagedDirs); err != nil {
		t.Fatalf("CheckDir after WriteDir: %v", err)
	}

	// Drift detection must fail on modified files.
	cfgPath := filepath.Join(tmpOut, "opencode.json")
	origCfg := mustReadFile(t, cfgPath)
	if err := os.WriteFile(cfgPath, append(slices.Clone(origCfg), '\n'), 0o644); err != nil {
		t.Fatalf("drift temp opencode.json: %v", err)
	}
	if err := plugingen.CheckDir(tmpOut, first, opencodeManagedDirs); err == nil || !strings.Contains(err.Error(), "drift opencode.json") {
		t.Fatalf("expected drift error for opencode.json, got: %v", err)
	}
	if err := plugingen.WriteDir(tmpOut, first, opencodeManagedDirs); err != nil {
		t.Fatalf("repair WriteDir: %v", err)
	}

	// Stale agent MD, stale exec dir, stale skill reference, stale plugin, and stale command pruning.
	staleAgent := filepath.Join(tmpOut, "agents", "stale-agent.md")
	if err := os.WriteFile(staleAgent, []byte("---\nmode: subagent\n---\n"), 0o644); err != nil {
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
	stalePlugin := filepath.Join(tmpOut, "plugins", "stale.ts")
	if err := os.WriteFile(stalePlugin, []byte("export {};\n"), 0o644); err != nil {
		t.Fatalf("write stale plugin: %v", err)
	}
	staleCmd := filepath.Join(tmpOut, "commands", "stale.md")
	if err := os.WriteFile(staleCmd, []byte("---\ndescription: stale\n---\n"), 0o644); err != nil {
		t.Fatalf("write stale command: %v", err)
	}

	err = plugingen.CheckDir(tmpOut, first, opencodeManagedDirs)
	if err == nil ||
		!strings.Contains(err.Error(), "stale agents/stale-agent.md") ||
		!strings.Contains(err.Error(), "stale agents/stale-exec-dir") ||
		!strings.Contains(err.Error(), "stale skills/nectere/references/stale.md") ||
		!strings.Contains(err.Error(), "stale plugins/stale.ts") ||
		!strings.Contains(err.Error(), "stale commands/stale.md") {
		t.Fatalf("expected stale file & dir errors, got: %v", err)
	}
	if err := plugingen.WriteDir(tmpOut, first, opencodeManagedDirs); err != nil {
		t.Fatalf("prune WriteDir: %v", err)
	}
	for _, p := range []string{staleAgent, staleDir, staleRef, stalePlugin, staleCmd} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be pruned, stat err=%v", p, err)
		}
	}
	if err := plugingen.CheckDir(tmpOut, first, opencodeManagedDirs); err != nil {
		t.Fatalf("CheckDir after pruning stale entries: %v", err)
	}
}

func TestCheckedInOpenCodeBundleInSync(t *testing.T) {
	root := testRepoRoot(t)
	files, err := Generate(root, "")
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if err := plugingen.CheckDir(filepath.Join(root, "opencode"), files, opencodeManagedDirs); err != nil {
		t.Fatalf("checked-in opencode/ is out of sync (run `go run ./cmd/opencode-gen`): %v", err)
	}
}

func TestGeneratedOpenCodeManifestsAndSchemas(t *testing.T) {
	root := testRepoRoot(t)
	opencodeDir := filepath.Join(root, "opencode")

	rvRaw := mustReadFile(t, filepath.Join(root, ".runtime_version"))
	wantVer := strings.TrimSpace(string(rvRaw))

	// 1. Validate opencode/opencode.json (OpenCode V2 mcp.servers.nectere, NOT legacy top-level mcp.nectere / mcpServers).
	cfgRaw := mustReadFile(t, filepath.Join(opencodeDir, "opencode.json"))
	if bytes.Contains(cfgRaw, []byte(`\u0026`)) {
		t.Fatalf("opencode/opencode.json should not HTML-escape '&'")
	}
	assertNoOpenCodeLeaks(t, "opencode/opencode.json", string(cfgRaw))

	var rawMap map[string]any
	if err := json.Unmarshal(cfgRaw, &rawMap); err != nil {
		t.Fatalf("parse raw opencode.json: %v", err)
	}
	if _, hasLegacy := rawMap["mcpServers"]; hasLegacy {
		t.Fatalf("opencode/opencode.json must NOT use mcpServers; expected mcp.servers.nectere")
	}
	mcpMap, ok := rawMap["mcp"].(map[string]any)
	if !ok {
		t.Fatalf("opencode/opencode.json missing top-level mcp object: %#v", rawMap)
	}
	if _, hasLegacyFlat := mcpMap["nectere"]; hasLegacyFlat {
		t.Fatalf("opencode/opencode.json must NOT place nectere directly under mcp; expected V2 mcp.servers.nectere")
	}
	serversMap, ok := mcpMap["servers"].(map[string]any)
	if !ok {
		t.Fatalf("opencode/opencode.json missing V2 mcp.servers object: %#v", mcpMap)
	}
	rawNectere, ok := serversMap["nectere"].(map[string]any)
	if !ok {
		t.Fatalf("opencode/opencode.json missing mcp.servers.nectere: %#v", serversMap)
	}
	if _, hasLegacyEnabled := rawNectere["enabled"]; hasLegacyEnabled {
		t.Fatalf("opencode/opencode.json mcp.servers.nectere must NOT use V1 enabled; use V2 disabled")
	}

	var cfg opencodeConfig
	if err := json.Unmarshal(cfgRaw, &cfg); err != nil {
		t.Fatalf("parse opencodeConfig: %v", err)
	}
	if cfg.Schema != "https://opencode.ai/config.json" {
		t.Fatalf("unexpected $schema %q", cfg.Schema)
	}
	srv, ok := cfg.MCP.Servers["nectere"]
	if !ok {
		t.Fatalf("opencode/opencode.json missing mcp.servers.nectere")
	}
	if srv.Type != "local" ||
		srv.Disabled ||
		!slices.Equal(srv.Command, []string{"{env:OPENCODE_NECTERE_ROOT}/bin/nectere-mcp"}) ||
		srv.Environment["NECTERE_HOST"] != "opencode" ||
		srv.Environment["NECTERE_AUTO_DAEMON"] != "1" ||
		srv.Environment["PLUGIN_ROOT"] != "{env:OPENCODE_NECTERE_ROOT}" {
		t.Fatalf("unexpected mcp.servers.nectere entry: %+v", srv)
	}

	// 2. Validate opencode/plugins/nectere.ts.
	pluginRaw := string(mustReadFile(t, filepath.Join(opencodeDir, "plugins", "nectere.ts")))
	assertNoOpenCodeLeaks(t, "opencode/plugins/nectere.ts", pluginRaw)
	assertValidOpenCodePluginTS(t, pluginRaw)

	// 3. Validate opencode/commands/nectere.md.
	cmdRaw := string(mustReadFile(t, filepath.Join(opencodeDir, "commands", "nectere.md")))
	assertNoOpenCodeLeaks(t, "opencode/commands/nectere.md", cmdRaw)
	cmdFM, cmdBody := plugingen.SplitYAMLFrontmatter(cmdRaw)
	var cmdMeta opencodeCommandFrontmatter
	if err := yaml.Unmarshal([]byte(cmdFM), &cmdMeta); err != nil || strings.TrimSpace(cmdMeta.Description) == "" {
		t.Fatalf("invalid opencode/commands/nectere.md frontmatter: %v (%+v)", err, cmdMeta)
	}
	if !strings.Contains(cmdBody, "$ARGUMENTS") || !strings.Contains(cmdBody, "anthropic/claude-opus-5-5") {
		t.Fatalf("opencode/commands/nectere.md missing $ARGUMENTS or escalation ladder")
	}

	// 4. Validate opencode/AGENTS.md.
	agentsMD := string(mustReadFile(t, filepath.Join(opencodeDir, "AGENTS.md")))
	assertNoOpenCodeLeaks(t, "opencode/AGENTS.md", agentsMD)
	for _, want := range []string{
		"Nectere v" + wantVer,
		"mcp.servers.nectere",
		"NECTERE_HOST=opencode",
		"NECTERE_WORKER_BEARER=1",
		"DefaultOpenCodeEscalationLadder",
		"anthropic/claude-opus-5-5",
		"nexum-worker",
		"zero-token-gate-witness",
	} {
		if !strings.Contains(agentsMD, want) {
			t.Fatalf("opencode/AGENTS.md missing %q", want)
		}
	}

	// 5. Validate opencode/skills/nectere/{SKILL.md,references/*.md}.
	skillFiles := []string{
		filepath.Join(opencodeDir, "skills", "nectere", "SKILL.md"),
		filepath.Join(opencodeDir, "skills", "nectere", "references", "routing-and-cascades.md"),
		filepath.Join(opencodeDir, "skills", "nectere", "references", "specialist-agents-and-scale.md"),
		filepath.Join(opencodeDir, "skills", "nectere", "references", "workspace-bus-and-accords.md"),
	}
	for _, sf := range skillFiles {
		txt := string(mustReadFile(t, sf))
		assertNoOpenCodeLeaks(t, sf, txt)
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
		t.Fatalf("invalid opencode SKILL.md frontmatter: %v (%+v)", err, skillFM)
	}
	if len(bodyStr) == 0 || len(bodyStr) > 25000 {
		t.Fatalf("opencode SKILL.md body length %d out of bounds", len(bodyStr))
	}
	for _, text := range []string{bodyStr, string(mustReadFile(t, filepath.Join(opencodeDir, "commands", "nectere.md")))} {
		if !strings.Contains(text, openCodeStatusGuidance) {
			t.Fatal("missing OpenCode timer and status guidance")
		}
	}
	routingRef := string(mustReadFile(t, skillFiles[1]))
	for _, want := range []string{
		"Catalog Isolation",
		"anthropic/claude-opus-5-5",
		"preferred_host_kind",
		"required_host_kind",
		"nex_federation_peers",
	} {
		if !strings.Contains(routingRef, want) {
			t.Fatalf("routing-and-cascades.md missing %q", want)
		}
	}

	// 6. Validate opencode/assets/logo.svg matches root assets/logo.svg.
	wantLogo := plugingen.NormalizeTrailingNewline(mustReadFile(t, filepath.Join(root, "assets", "logo.svg")))
	gotLogo := mustReadFile(t, filepath.Join(opencodeDir, "assets", "logo.svg"))
	if !bytes.Equal(gotLogo, wantLogo) {
		t.Fatalf("opencode/assets/logo.svg differs from assets/logo.svg")
	}
}

func assertValidOpenCodePluginTS(t *testing.T, ts string) {
	t.Helper()

	// Runtime imports are Node built-ins and OpenCode's host-provided @opencode/plugin only.
	for _, m := range tsImportRe.FindAllStringSubmatch(ts, -1) {
		spec := strings.TrimSpace(m[1])
		if strings.HasPrefix(spec, "node:") || spec == "@opencode/plugin" {
			continue
		}
		t.Fatalf("opencode/plugins/nectere.ts must not import external dependency %q", spec)
	}
	if !strings.Contains(ts, `import { Plugin } from "@opencode/plugin"`) {
		t.Fatalf("opencode/plugins/nectere.ts must import Plugin from @opencode/plugin")
	}
	if !strings.Contains(ts, "export default Plugin.define({") {
		t.Fatalf("opencode/plugins/nectere.ts must export default Plugin.define({...})")
	}
	for _, m := range tsRequireRe.FindAllStringSubmatch(ts, -1) {
		spec := strings.TrimSpace(m[1])
		if !strings.HasPrefix(spec, "node:") {
			t.Fatalf("opencode/plugins/nectere.ts must not require external dependency %q", spec)
		}
	}

	// Zero raw secrets or credential leaks.
	for _, forbiddenSecret := range []string{
		"nexexec1.",
		"NECTERE_EXEC_TOKEN",
		"sk-ant-",
		"sk-proj-",
		"AIza",
	} {
		if strings.Contains(ts, forbiddenSecret) {
			t.Fatalf("opencode/plugins/nectere.ts must not contain raw secret or token reference %q", forbiddenSecret)
		}
	}

	// Required hooks, handlers, and behavioral invariants.
	requiredSnippets := []string{
		"import.meta.url",
		"NECTERE_WORKER_BEARER",
		`editor.get("nectere")`,
		"isRecord(event.data)",
		`"execute.before"`,
		`"execute.after"`,
		`session.hook("context"`,
		"pushSystemContext",
		"updatedInput",
		"additionalContext",
		"nectere-hook",
		"--format=opencode",
		"pre-tool-use",
		"post-tool-use",
		"session-start",
		"pre-invocation",
		`"stop"`,
		"session.created",
		"session.deleted",
		"session.execution.started",
		"session.execution.failed",
		"session.execution.interrupted",
		"session.idle",
		"ctx.session.prompt",
		"MAX_STOP_LOOPS = 5",
		`=== "deny"`,
		`=== "block"`,
		"abortedOrErrored",
		"nectere_nex_",
		`startsWith("mcp__")`,
		`startsWith("nex_")`,
		`"edit"`,
		`"write"`,
		`"patch"`,
		`"bash"`,
		`"shell"`,
	}
	for _, snippet := range requiredSnippets {
		if !strings.Contains(ts, snippet) {
			t.Fatalf("opencode/plugins/nectere.ts missing required hook/behavior snippet %q", snippet)
		}
	}
}

func TestGeneratedOpenCodeAgents_MDsAndExecRegistry(t *testing.T) {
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

	opencodeAgentsDir := filepath.Join(root, "opencode", "agents")
	entries, err := os.ReadDir(opencodeAgentsDir)
	if err != nil {
		t.Fatalf("read opencode/agents/: %v", err)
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
	reg, err := swarm.LoadAgentRegistry(opencodeAgentsDir)
	if err != nil {
		t.Fatalf("swarm.LoadAgentRegistry(opencode/agents): %v", err)
	}
	if reg.Len() != len(execSlugs) {
		t.Fatalf("swarm.LoadAgentRegistry(opencode/agents).Len() = %d, want %d", reg.Len(), len(execSlugs))
	}
	for _, slug := range execSlugs {
		if _, err := os.Stat(filepath.Join(opencodeAgentsDir, slug+".md")); !os.IsNotExist(err) {
			t.Fatalf("Style #3 exec agent %s must NOT have a .md file", slug)
		}
		wantJSON := plugingen.NormalizeTrailingNewline(mustReadFile(t, filepath.Join(root, "agents", slug, "agent.json")))
		gotJSON := mustReadFile(t, filepath.Join(opencodeAgentsDir, slug, "agent.json"))
		if !bytes.Equal(gotJSON, wantJSON) {
			t.Fatalf("opencode/agents/%s/agent.json differs from agents/%s/agent.json", slug, slug)
		}
		desc, ok := reg.Get(slug)
		if !ok || desc.Style != "executable" || desc.CommandSpec == nil {
			t.Fatalf("LoadAgentRegistry missing valid executable descriptor for %s: ok=%v %+v", slug, ok, desc)
		}
	}

	// Verify all 33 LLM .md agents have strict OpenCode V2 frontmatter keys {description, mode, permissions}.
	allowedKeys := map[string]bool{
		"description": true,
		"mode":        true,
		"permissions": true,
	}
	var roCount, rwCount int
	bySlug := make(map[string]opencodeAgentFrontmatter, len(llmSlugs))
	for _, slug := range llmSlugs {
		path := filepath.Join(opencodeAgentsDir, slug+".md")
		raw := string(mustReadFile(t, path))
		fmStr, body := plugingen.SplitYAMLFrontmatter(raw)
		if strings.TrimSpace(fmStr) == "" || strings.TrimSpace(body) == "" {
			t.Fatalf("%s missing frontmatter or body", path)
		}
		var fmMap map[string]any
		if err := yaml.Unmarshal([]byte(fmStr), &fmMap); err != nil {
			t.Fatalf("unmarshal map %s: %v", path, err)
		}
		if len(fmMap) != len(allowedKeys) {
			t.Fatalf("%s frontmatter key count = %d, want %d (%v)", path, len(fmMap), len(allowedKeys), fmMap)
		}
		for k := range fmMap {
			if !allowedKeys[k] {
				t.Fatalf("%s has unexpected frontmatter key %q", path, k)
			}
		}
		var fm opencodeAgentFrontmatter
		if err := yaml.Unmarshal([]byte(fmStr), &fm); err != nil {
			t.Fatalf("unmarshal struct %s: %v", path, err)
		}
		if strings.TrimSpace(fm.Description) == "" || fm.Mode != "subagent" {
			t.Fatalf("%s invalid description/mode: %+v", path, fm)
		}
		effects := make(map[string]string, len(fm.Permissions))
		for _, rule := range fm.Permissions {
			if rule.Resource != "*" {
				t.Fatalf("%s unexpected permission resource %+v", path, rule)
			}
			effects[rule.Action] = rule.Effect
		}
		if len(fm.Permissions) != 2 || effects["edit"] == "" || effects["shell"] == "" || effects["edit"] != effects["shell"] {
			t.Fatalf("%s inconsistent V2 permissions ruleset: %+v", path, fm.Permissions)
		}
		switch effects["edit"] {
		case "deny":
			roCount++
		case "allow":
			rwCount++
		default:
			t.Fatalf("%s unexpected V2 permission effect %q", path, effects["edit"])
		}
		assertNoOpenCodeLeaks(t, path, fm.Description+"\n"+body)
		bySlug[slug] = fm
	}

	if roCount != 24 || rwCount != 9 {
		t.Fatalf("readonly distribution ro=%d rw=%d, want 24/9", roCount, rwCount)
	}
	if bySlug["nexum-verifier"].Permissions[0].Effect != "deny" || bySlug["nexum-worker"].Permissions[0].Effect != "allow" {
		t.Fatalf("unexpected permissions: verifier=%+v worker=%+v", bySlug["nexum-verifier"].Permissions, bySlug["nexum-worker"].Permissions)
	}
	if !strings.Contains(string(mustReadFile(t, filepath.Join(opencodeAgentsDir, "nexum-worker.md"))), "## Peer Workspace Bus") {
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
			tmp := filepath.Join(t.TempDir(), "opencode")
			if err := plugingen.WriteDir(tmp, files, opencodeManagedDirs); err != nil {
				errs <- err
				return
			}
			if err := plugingen.CheckDir(tmp, files, opencodeManagedDirs); err != nil {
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
