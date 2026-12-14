package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/WillBeebe/nectere/internal/swarm/modelprofile"
	"gopkg.in/yaml.v3"
)

var (
	rePublicModelAlias = regexp.MustCompile(`\b(?:claude-[0-9.]+-opus-(?:low|medium|high|max)|flash-lite|flash-next|pro-next|pro-high|pro-max|opus-(?:low|medium|high|max)|anthropic-3p|google-flash-lite|google-flash|google-pro)\b`)
	reSVGComment       = regexp.MustCompile(`(?s)[ \t]*<!--.*?-->[ \t]*\n?`)
)

// generateAntigravity renders a clean Antigravity plugin bundle from the
// canonical repository manifests, optionally rewriting MCP references per
// profile.
func generateAntigravity(repoRoot, version string, agents []canonicalAgent, profile modelprofile.Profile) (map[string][]byte, error) {
	files := make(map[string][]byte, 64+len(agents))

	for _, name := range []string{"plugin.json", "mcp_config.json", "hooks.json", "README.md", "docs/first-swarm.md"} {
		raw, err := os.ReadFile(filepath.Join(repoRoot, name))
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		files[name] = raw
	}
	files[".runtime_version"] = []byte(strings.TrimSpace(version) + "\n")

	for _, dir := range []string{"rules", "skills", "pipelines", "docs/images"} {
		if err := addTreeFiles(files, filepath.Join(repoRoot, dir), dir); err != nil {
			return nil, fmt.Errorf("collect %s: %w", dir, err)
		}
	}

	for _, a := range agents {
		if a.IsExecutable {
			norm := normalizeTrailingNewline(a.RawAgentJSON)
			files[filepath.ToSlash(filepath.Join("agents", a.Slug, "agent.json"))] = norm
			files[filepath.ToSlash(filepath.Join("sidecars", "dag_runner", "executable-agents", a.Slug, "agent.json"))] = norm
			continue
		}
		rendered := rewriteOverlayText(string(a.RawAgentMD), profile)
		files[filepath.ToSlash(filepath.Join("agents", a.Slug, "agent.md"))] = normalizeTrailingNewline([]byte(rendered))
	}

	return files, nil
}

type codexPluginManifest struct {
	Name         string                        `json:"name"`
	DisplayName  string                        `json:"displayName"`
	Version      string                        `json:"version"`
	Category     string                        `json:"category"`
	Author       string                        `json:"author"`
	Homepage     string                        `json:"homepage"`
	Repository   string                        `json:"repository"`
	Description  string                        `json:"description"`
	Keywords     []string                      `json:"keywords"`
	Skills       string                        `json:"skills"`
	MCPServers   string                        `json:"mcpServers"`
	Hooks        string                        `json:"hooks"`
	Agents       string                        `json:"agents"`
	Instructions string                        `json:"instructions"`
	Extensions   map[string]openAIPluginExtend `json:"extensions"`
}

type openAIPluginExtend struct {
	Schema        string   `json:"schema"`
	Category      string   `json:"category"`
	Skills        string   `json:"skills"`
	MCPServers    string   `json:"mcpServers"`
	Hooks         string   `json:"hooks"`
	Agents        string   `json:"agents"`
	Instructions  string   `json:"instructions"`
	DefaultPrompt []string `json:"defaultPrompt"`
}

type hostMCPConfig struct {
	MCPServers map[string]hostMCPServer `json:"mcpServers"`
}

type hostMCPServer struct {
	Type    string            `json:"type,omitempty"`
	Command string            `json:"command"`
	Args    []string          `json:"args"`
	Env     map[string]string `json:"env,omitempty"`
}

type codexHooksConfig struct {
	Hooks map[string][]codexHookMatcherGroup `json:"hooks"`
}

type codexHookMatcherGroup struct {
	Matcher string             `json:"matcher"`
	Hooks   []codexHookCommand `json:"hooks"`
}

type codexHookCommand struct {
	Type    string `json:"type"`
	Command string `json:"command"`
	Timeout int    `json:"timeout"`
}

// generateCodex renders the Codex Agent Plugins 1.0.0 bundle.
func generateCodex(repoRoot, version string, meta rootPluginMeta, agents []canonicalAgent, profile modelprofile.Profile) (map[string][]byte, error) {
	rawSkill, err := os.ReadFile(filepath.Join(repoRoot, "skills", "nectere", "SKILL.md"))
	if err != nil {
		return nil, fmt.Errorf("read skills/nectere/SKILL.md: %w", err)
	}

	files := make(map[string][]byte, 5+len(agents))

	pm := codexPluginManifest{
		Name:         "codex-nectere",
		DisplayName:  "Nectere",
		Version:      version,
		Category:     "agents",
		Author:       meta.Author,
		Homepage:     meta.Homepage,
		Repository:   meta.Repository,
		Description:  "Run coordinated multi-agent swarms and dynamic workflows in OpenAI Codex. Fan out parallel specialist agents on one shared codebase, share single-flight builds and tests, gate merges on independent reviewers, connect locally to sibling hosts, and inspect live graphs in your browser.",
		Keywords:     []string{"codex", "swarm", "multi-agent", "nexum", "dag", "accords", "verification", "orchestration", "mcp"},
		Skills:       "./skills/",
		MCPServers:   "./.mcp.json",
		Hooks:        "./hooks.json",
		Agents:       "./agents/",
		Instructions: "./AGENTS.md",
		Extensions: map[string]openAIPluginExtend{
			"com.openai": {
				Schema:       "agent-plugins/1.0.0",
				Category:     "Developer Tools",
				Skills:       "./skills/",
				MCPServers:   "./.mcp.json",
				Hooks:        "./hooks.json",
				Agents:       "./agents/",
				Instructions: "./AGENTS.md",
				DefaultPrompt: []string{
					"/nectere — spin up a coordinated multi-agent swarm with parallel workers and independent review",
					"Inspect live Nectere swarm graphs, board updates, and verified handoffs",
				},
			},
		},
	}
	if files["plugin.json"], err = marshalCanonicalJSON(pm); err != nil {
		return nil, err
	}

	mcpCfg := hostMCPConfig{
		MCPServers: map[string]hostMCPServer{
			"nectere": {
				Type:    "stdio",
				Command: "${PLUGIN_ROOT}/bin/nectere-mcp",
				Args:    []string{},
				Env: map[string]string{
					"NECTERE_AUTO_DAEMON": "1",
					"NECTERE_HOST":        "codex",
				},
			},
		},
	}
	if files[".mcp.json"], err = marshalCanonicalJSON(mcpCfg); err != nil {
		return nil, err
	}

	hooksCfg := codexHooksConfig{
		Hooks: map[string][]codexHookMatcherGroup{
			"SessionStart":     {{Matcher: "", Hooks: []codexHookCommand{{Type: "command", Command: "./bin/nectere-hook --format=codex session-start", Timeout: 5}}}},
			"UserPromptSubmit": {{Matcher: "", Hooks: []codexHookCommand{{Type: "command", Command: "./bin/nectere-hook --format=codex user-prompt-submit", Timeout: 5}}}},
			"PreToolUse":       {{Matcher: ".*nectere.*|nex_.*|call_mcp_tool", Hooks: []codexHookCommand{{Type: "command", Command: "./bin/nectere-hook --format=codex pre-tool-use", Timeout: 5}}}},
			"PostToolUse":      {{Matcher: "apply_patch|edit_file|write_file|write_to_file|replace_file_content|multi_replace_file_content|Edit|Write", Hooks: []codexHookCommand{{Type: "command", Command: "./bin/nectere-hook --format=codex post-tool-use", Timeout: 3}}}},
			"Stop":             {{Matcher: "", Hooks: []codexHookCommand{{Type: "command", Command: "./bin/nectere-hook --format=codex stop", Timeout: 5}}}},
		},
	}
	if files["hooks.json"], err = marshalCanonicalJSON(hooksCfg); err != nil {
		return nil, err
	}

	files["AGENTS.md"] = []byte(buildCodexAgentsMarkdown(version, agents, profile))
	files[filepath.ToSlash(filepath.Join("skills", "nectere", "SKILL.md"))] = []byte(rewriteForGenericHost(string(rawSkill), "codex"))

	for _, a := range agents {
		if a.IsExecutable {
			files[filepath.ToSlash(filepath.Join("agents", a.Slug, "agent.json"))] = normalizeTrailingNewline(a.RawAgentJSON)
			continue
		}
		files[filepath.ToSlash(filepath.Join("agents", a.Slug+".toml"))] = []byte(renderCodexAgentTOML(a, profile))
	}

	return files, nil
}

type cursorAuthorInfo struct {
	Name  string `json:"name"`
	Email string `json:"email,omitempty"`
}

type cursorPluginManifest struct {
	Name        string           `json:"name"`
	DisplayName string           `json:"displayName"`
	Version     string           `json:"version"`
	Description string           `json:"description"`
	Author      cursorAuthorInfo `json:"author"`
	Homepage    string           `json:"homepage"`
	Repository  string           `json:"repository"`
	Keywords    []string         `json:"keywords"`
	Logo        string           `json:"logo"`
	Rules       string           `json:"rules"`
	Skills      string           `json:"skills"`
	Agents      string           `json:"agents"`
	Hooks       string           `json:"hooks"`
	MCPServers  string           `json:"mcpServers"`
}

// cursorHooksConfig models Cursor's strictly flat v1 hooks.json format
// (without nested hooks[] wrapper arrays).
type cursorHooksConfig struct {
	Version int                         `json:"version"`
	Hooks   map[string][]cursorHookItem `json:"hooks"`
}

type cursorHookItem struct {
	Command string `json:"command"`
	Matcher string `json:"matcher,omitempty"`
	Timeout int    `json:"timeout,omitempty"`
}

type cursorAgentFrontmatter struct {
	Name         string `yaml:"name"`
	Description  string `yaml:"description"`
	Model        string `yaml:"model"`
	Readonly     bool   `yaml:"readonly"`
	IsBackground bool   `yaml:"is_background"`
}

// generateCursor renders the full Cursor plugin bundle (.cursor-plugin/plugin.json,
// .mcp.json, flat v1 hooks/hooks.json, rules/nectere-routing.mdc, assets/logo.svg,
// Cursor-adapted skills/nectere/**, 5-key agents/*.md subagent specs, and Style #3
// agents/<exec>/agent.json manifests) while honoring ModelProfile overrides.
func generateCursor(repoRoot, version string, meta rootPluginMeta, agents []canonicalAgent, profile modelprofile.Profile) (map[string][]byte, error) {
	files := make(map[string][]byte, 12+len(agents))

	author := cursorAuthorInfo{
		Name:  firstNonEmpty(meta.Author, "Will Beebe"),
		Email: strings.TrimSpace(meta.AuthorEmail),
	}
	if author.Email == "" {
		if lt := strings.IndexByte(author.Name, '<'); lt >= 0 {
			if gt := strings.IndexByte(author.Name[lt:], '>'); gt > 1 {
				author.Email = strings.TrimSpace(author.Name[lt+1 : lt+gt])
				author.Name = strings.TrimSpace(author.Name[:lt])
				if author.Name == "" {
					author.Name = author.Email
				}
			}
		}
	}

	manifest := cursorPluginManifest{
		Name:        "cursor-nectere",
		DisplayName: "Nectere",
		Version:     version,
		Description: "Run coordinated multi-agent swarms directly inside Cursor. Launch parallel specialist agents in one shared codebase without worktree sprawl, share single-flight builds and tests, adapt graphs mid-flight, and verify deliverables with independent cross-family reviewers.",
		Author:      author,
		Homepage:    meta.Homepage,
		Repository:  meta.Repository,
		Keywords:    []string{"cursor", "swarm", "multi-agent", "nexum", "dag", "accords", "verification", "orchestration", "mcp"},
		Logo:        "./assets/logo.svg",
		Rules:       "./rules/",
		Skills:      "./skills/",
		Agents:      "./agents/",
		Hooks:       "./hooks/hooks.json",
		MCPServers:  "./.mcp.json",
	}
	var err error
	if files[".cursor-plugin/plugin.json"], err = marshalCanonicalJSON(manifest); err != nil {
		return nil, err
	}

	serverName := cursorMCPServerName(profile)
	mcpCfg := hostMCPConfig{
		MCPServers: map[string]hostMCPServer{
			serverName: {
				Type:    "stdio",
				Command: "${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp",
				Args:    []string{},
				Env: map[string]string{
					"NECTERE_AUTO_DAEMON": "1",
					"NECTERE_HOST":        "cursor",
					"PLUGIN_ROOT":         "${CURSOR_PLUGIN_ROOT}",
				},
			},
		},
	}
	if files[".mcp.json"], err = marshalCanonicalJSON(mcpCfg); err != nil {
		return nil, err
	}

	hooksCfg := cursorHooksConfig{
		Version: 1,
		Hooks: map[string][]cursorHookItem{
			"sessionStart": {{
				Command: "${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor sessionStart",
				Timeout: 5,
			}},
			"beforeSubmitPrompt": {{
				Command: "${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor beforeSubmitPrompt",
				Timeout: 5,
			}},
			"preToolUse": {{
				Command: "${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor preToolUse",
				Timeout: 5,
			}},
			"beforeMCPExecution": {{
				Command: "${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor beforeMCPExecution",
				Matcher: ".*nectere.*|.*nex_.*",
				Timeout: 5,
			}},
			"postToolUse": {{
				Command: "${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor postToolUse",
				Matcher: "Write|Edit|StrReplace|MultiEdit|Delete|Shell|Bash|apply_patch|MCP:.*|.*nectere.*|.*nex_.*",
				Timeout: 3,
			}},
			"afterFileEdit": {{
				Command: "${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor afterFileEdit",
				Timeout: 3,
			}},
			"postToolUseFailure": {{
				Command: "${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor postToolUseFailure",
				Matcher: "MCP:.*|.*nectere.*|.*nex_.*",
				Timeout: 3,
			}},
			"stop": {{
				Command: "${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor stop",
				Timeout: 5,
			}},
		},
	}
	if files["hooks/hooks.json"], err = marshalCanonicalJSON(hooksCfg); err != nil {
		return nil, err
	}

	if rawRule, err := os.ReadFile(filepath.Join(repoRoot, "rules", "nectere-routing.md")); err == nil {
		ruleBytes, rErr := adaptRuleForCursorTarget(string(rawRule), serverName)
		if rErr != nil {
			return nil, rErr
		}
		files["rules/nectere-routing.mdc"] = ruleBytes
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("read rules/nectere-routing.md: %w", err)
	}

	if rawLogo, err := os.ReadFile(filepath.Join(repoRoot, "assets", "logo.svg")); err == nil {
		cleaned := bytes.TrimSpace(reSVGComment.ReplaceAll(rawLogo, nil))
		files["assets/logo.svg"] = normalizeTrailingNewline(cleaned)
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("read assets/logo.svg: %w", err)
	}

	if rawSkill, err := os.ReadFile(filepath.Join(repoRoot, "skills", "nectere", "SKILL.md")); err == nil {
		files["skills/nectere/SKILL.md"] = []byte(adaptSkillForCursorTarget(string(rawSkill), agents, serverName))
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("read skills/nectere/SKILL.md: %w", err)
	}

	refDir := filepath.Join(repoRoot, "skills", "nectere", "references")
	if entries, err := os.ReadDir(refDir); err == nil {
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".md") {
				continue
			}
			rawRef, rErr := os.ReadFile(filepath.Join(refDir, e.Name()))
			if rErr != nil {
				return nil, fmt.Errorf("read skills/nectere/references/%s: %w", e.Name(), rErr)
			}
			files[filepath.ToSlash(filepath.Join("skills", "nectere", "references", e.Name()))] = []byte(adaptSkillRefForCursorTarget(e.Name(), string(rawRef), agents, serverName))
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("read skills/nectere/references: %w", err)
	}

	for _, a := range agents {
		if a.IsExecutable {
			files[filepath.ToSlash(filepath.Join("agents", a.Slug, "agent.json"))] = normalizeTrailingNewline(a.RawAgentJSON)
			continue
		}
		rendered, rErr := renderCursorAgentMarkdown(a, profile, serverName)
		if rErr != nil {
			return nil, fmt.Errorf("render agents/%s.md: %w", a.Slug, rErr)
		}
		files[filepath.ToSlash(filepath.Join("agents", a.Slug+".md"))] = rendered
	}

	return files, nil
}

func cursorMCPServerName(profile modelprofile.Profile) string {
	s := strings.TrimSpace(profile.MCPServerName)
	if s == "" || s == "nectere_nectere" {
		return "nectere"
	}
	return s
}

func cursorModelForAgent(a canonicalAgent, profile modelprofile.Profile) string {
	if override, ok := lookupCaseInsensitive(profile.AgentModelOverrides, a.Slug); ok {
		if spec, found := profile.FindModel(override); found && spec.Rank == 1 {
			return "fast"
		}
		if strings.EqualFold(override, "fast") || strings.EqualFold(override, "composer-2-fast") {
			return "fast"
		}
	}
	if inferAgentTier(a) == "trivial" {
		return "fast"
	}
	return "inherit"
}

func renderCursorAgentMarkdown(a canonicalAgent, profile modelprofile.Profile, serverName string) ([]byte, error) {
	model := cursorModelForAgent(a, profile)
	fm := cursorAgentFrontmatter{
		Name:         a.Name,
		Description:  rewriteDescriptionForCursorTarget(a.Description, serverName),
		Model:        model,
		Readonly:     !a.HasMutatingTool,
		IsBackground: false,
	}
	var fmBuf bytes.Buffer
	enc := yaml.NewEncoder(&fmBuf)
	enc.SetIndent(2)
	if err := enc.Encode(fm); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}

	body := translatePromptForCursorTarget(a.Name, a.Body, serverName)
	var b strings.Builder
	b.WriteString(body)
	b.WriteString("\n\n## Cursor Harness Runtime Note\n\n")
	fmt.Fprintf(&b, "- **Subagent Profile & Role:** `model = %q`, `readonly = %t`, `is_background = false`, `default_role = %q`",
		model, !a.HasMutatingTool, a.DefaultRole)
	if a.QuotaClass != "" {
		fmt.Fprintf(&b, ", `quota_class = %q`", a.QuotaClass)
	}
	b.WriteString(".\n")
	fmt.Fprintf(&b, "- **MCP Transport:** Invoke `nex_*` tools directly on the `%s` MCP server (stdio via `${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp` with `nectere-hook --format=cursor` signing and 30s single-use `args_sha256` ticket fallback for interactive Cursor sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `CURSOR_CONFIG_DIR/mcp.json` when spawned by `internal/harness/cursor`).\n", serverName)

	var out bytes.Buffer
	out.WriteString("---\n")
	out.Write(bytes.TrimRight(fmBuf.Bytes(), "\n"))
	out.WriteString("\n---\n\n")
	out.WriteString(strings.TrimSpace(b.String()))
	out.WriteByte('\n')
	return out.Bytes(), nil
}

func rewriteDescriptionForCursorTarget(desc, serverName string) string {
	r := strings.NewReplacer(
		"pinned by default to Gemini Pro (pro)", "configured for Cursor complex/critical execution (claude-4.6-opus-max / inherit tier)",
		"pinned by default to Gemini Pro Max", "configured for Cursor complex/critical execution (claude-4.6-opus-max / inherit tier)",
		"pinned by default to Gemini Pro Next", "configured for Cursor complex/critical execution (claude-4.6-opus-max / inherit tier)",
		"pinned to Gemini Pro (pro-high)", "configured for Cursor complex/critical execution (claude-4.6-opus-max / inherit tier)",
		"pinned to Gemini Pro (pro)", "configured for Cursor complex/critical execution (claude-4.6-opus-max / inherit tier)",
		"pinned by default to Gemini Flash Next", "configured for Cursor standard verification (gemini-3-flash / inherit tier)",
		"pinned to Gemini Flash Next", "configured for Cursor standard execution (gemini-3-flash / inherit tier)",
		"pinned by default to Gemini Flash", "configured for Cursor standard verification (gemini-3-flash / inherit tier)",
		"pinned to Gemini Flash", "configured for Cursor standard execution (gemini-3-flash / inherit tier)",
		"up to pro-max", "up to claude-4.6-opus-max",
		"Antigravity", "host",
	)
	out := r.Replace(desc)
	out = rewriteForCursor(out, serverName)
	return normalizeSingleLine(out)
}

func translatePromptForCursorTarget(agentName, text, serverName string) string {
	if agentName == "dag-coordinator" {
		if idx := strings.Index(text, "4. **Parallel Sharding & Dynamic Model Steering (Swarm / Nexum Nodes)**:"); idx >= 0 {
			text = strings.TrimRight(text[:idx], "\n") + "\n" +
				"4. **Parallel Sharding & Dynamic Model Steering (Swarm / Nexum Nodes)**:\n" +
				"   When answering intercepted questions or sending `verdict: \"CONTINUE\"`\n" +
				"   guidance to a swarm coordinator or worker, steer toward orthogonal\n" +
				"   2–5 minute shards, minimal `depends_on` wave barriers, `1:2–4`\n" +
				"   independent verifier scaling with `start_parked: true` verifiers,\n" +
				"   concise `<=200 lines` work reports, batch Nexum primitives\n" +
				"   (`nex_task_create(tasks=[...])`, `nex_worker_spawn(members=[...])`,\n" +
				"   `nex_task_resolve(tasks=[...])`), and zero-token `nex_wait` parking\n" +
				"   (`wake_mode: \"mentions\"|\"events\"|\"any\"`) without polling loops.\n" +
				"   Apply `host_models.go` Cursor tier routing (`annealing_mode: \"balanced\"`,\n" +
				"   `auto_depth_decay: true`): route atomic read-only `<=3`-file `trivial`\n" +
				"   leaves to `micro-shard-scout` (`composer-2-fast`, `model: fast`);\n" +
				"   `standard` shards to `gemini-3-flash`; `complex` shards to\n" +
				"   `claude-4.6-sonnet`; and `critical` bottlenecks to `claude-4.6-opus-max`.\n" +
				"   Enforce cross-family witness separation (`DefaultCursorEscalationLadder`,\n" +
				"   `CrossFamilyNative: true`, `RequireStrictCrossFamily`, Comlink\n" +
				"   `verifier_farm` when configured); see `docs/CURSOR_DRIVER.md` and\n" +
				"   `skills/nectere/references/routing-and-cascades.md`."
		} else if idx := strings.Index(text, "   Apply `BucketQuotaController`"); idx >= 0 {
			text = strings.TrimRight(text[:idx], "\n") + "\n" +
				"   Apply `host_models.go` Cursor tier routing (`annealing_mode: \"balanced\"`, `auto_depth_decay: true`): route atomic read-only `<=3`-file `trivial` leaves to `micro-shard-scout` (`composer-2-fast`, `model: fast`); `standard` shards to `gemini-3-flash`; `complex` shards to `claude-4.6-sonnet`; and `critical` bottlenecks to `claude-4.6-opus-max`. Enforce cross-family witness separation (`DefaultCursorEscalationLadder`, `CrossFamilyNative: true`, `RequireStrictCrossFamily`, Comlink `verifier_farm` when configured); see `docs/CURSOR_DRIVER.md` and `skills/nectere/references/routing-and-cascades.md`."
		}
	}
	if agentName == "swarm-researcher" {
		for _, pair := range [][2]string{
			{"   - Split the research objective into orthogonal", "\n2. **Primary-Source Rigor**:"},
			{"   - Batch-declare orthogonal", "\n2. **Primary-Source Rigor:**"},
		} {
			if sIdx := strings.Index(text, pair[0]); sIdx >= 0 {
				if eIdx := strings.Index(text[sIdx:], pair[1]); eIdx >= 0 {
					replacement := "   - Batch-declare orthogonal 2–5 min tasks (`nex_task_create(tasks=[...])` with `cost_tier`: `trivial`, `standard`, `complex`, `critical`, `depends_on`, `read_only`, crisp `acceptance_criteria`). Spawn tier-matched cross-family read-only verifiers FIRST (`start_parked: true`), then cost-tiered Cursor workers (`micro-shard-scout` on `composer-2-fast` for `<=3`-file `trivial` recon; `gemini-3-flash` for `standard`; `claude-4.6-sonnet` for `complex`; `claude-4.6-opus-max` for `critical`). Honor `RequireStrictCrossFamily` / Comlink `verifier_farm` routing (`docs/CURSOR_DRIVER.md`). Give workers `<=200 lines` budget on `nex_work_report` with `park: true`."
					text = text[:sIdx] + replacement + text[sIdx+eIdx:]
					break
				}
			}
		}
	}
	return rewriteForCursor(text, serverName)
}

func rewriteForCursor(text, serverName string) string {
	out := strings.NewReplacer(
		"Nexum v2.4.0", "Nexum v3.1.0",
		// MCP schema and server identifiers
		"   - Do NOT waste a turn calling `read_file` on `~/.gemini/antigravity/mcp/nectere_nectere/*.json` schema files -- all exact tool signatures are listed below. Call `call_mcp_tool` directly in parallel with your work.",
		"   - Invoke the `"+serverName+"` MCP tools (`nex_*`) directly; do NOT search for external MCP schema files.",
		"Do NOT read `~/.gemini/antigravity/mcp/nectere_nectere/*.json` schemas -- invoke `call_mcp_tool` directly.",
		"Invoke `nex_*` MCP tools directly on the `"+serverName+"` MCP server.",
		"`~/.gemini/antigravity/mcp/nectere_nectere/*.json` schema files", "MCP schema files",
		"`~/.gemini/antigravity/mcp/nectere_nectere/*.json` schemas", "MCP schema files",
		"`~/.gemini/antigravity/mcp/nectere_nectere/*.json`", "MCP schema files",
		"~/.gemini/antigravity/mcp/nectere_nectere/*.json", "MCP schema files",
		"~/.gemini/antigravity/mcp", "MCP configuration",
		"`ServerName=\"nectere_nectere\"`", "`"+serverName+"` MCP",
		"ServerName=\"nectere_nectere\"", serverName+" MCP",
		"`nectere_nectere`", "`"+serverName+"`",
		"nectere_nectere", serverName,
		"call `call_mcp_tool` directly", "invoke `nex_*` MCP tools directly",
		"Call `call_mcp_tool` directly", "Invoke `nex_*` MCP tools directly",
		"invoke `call_mcp_tool` directly", "invoke `nex_*` MCP tools directly",
		"`call_mcp_tool`", "the `"+serverName+"` MCP tools (`nex_*`)",
		"call_mcp_tool", serverName+" MCP tools",

		// Built-in Antigravity tool names -> Cursor-native equivalents
		"`write_file` / `edit_file`", "file editing tools (`Edit` / `Write`)",
		"`write_file`/`edit_file`", "file editing tools (`Edit` / `Write`)",
		"`edit_file` / `write_file`", "file editing tools (`Edit` / `Write`)",
		"`write_file`, `edit_file`, `run_command`", "file editing or shell tools (`Write`, `Edit`, `Shell`)",
		"`write_file`, `edit_file`, or `run_command`", "file editing or shell tools (`Write`, `Edit`, `Shell`)",
		"`write_file`", "`Write`",
		"`edit_file`", "`Edit`",
		"`replace_file_content`", "`Edit`",
		"`multi_replace_file_content`", "`MultiEdit`",
		"`write_to_file`", "`Write`",
		"`read_file`", "file reading tools (`Read`)",
		"`run_command`", "shell command tools (`Shell`)",
		"`search_web`", "web search",
		"`skill_search`", "skill lookup",
		"`invoke_subagent`", "subagent delegation",
		"`define_subagent`", "subagent definition",
		"`manage_subagents`", "subagent management",
		"`send_message`", "agent messaging",
		"`ask_question`", "user clarification",
		"`update_focus`", "status updates",
		"`update_steps`", "step checklists",
		"`manage_task`", "background task management",
		"`swarm_manage`", "native swarm tooling",
		"read_file", "file reading tools",
		"write_file", "file writing tools",
		"edit_file", "file editing tools",
		"replace_file_content", "file editing tools",
		"multi_replace_file_content", "file editing tools",
		"write_to_file", "file writing tools",
		"run_command", "shell execution",
		"search_web", "web search",
		"skill_search", "skill lookup",
		"invoke_subagent", "subagent delegation",
		"define_subagent", "subagent definition",
		"manage_subagents", "subagent management",
		"send_message", "agent messaging",
		"ask_question", "user clarification",
		"update_focus", "status updates",
		"update_steps", "step checklists",
		"manage_task", "background task management",
		"swarm_manage", "native swarm tooling",

		// Antigravity host UI / links -> Cursor browser dashboard + SEP-1865 MCP Apps
		"sidecar://nectere/dag_runner/?view=aux", "http://127.0.0.1:<port>/?token=<token>",
		"AuxPane", "browser dashboard",
		"Antigravity Hub", "Cursor / browser dashboard",
		"solo Antigravity chats", "solo Cursor chats",
		"Antigravity", "Cursor",

		// Compound model phrases
		"`flash-lite` -> `flash-next`", "`composer-2-fast` -> `gemini-3-flash`",
		"`flash-next` -> `pro-next`", "`gemini-3-flash` -> `claude-4.6-opus-max`",
		"`pro` (`pro-high`) -> `pro-max` / `pro-next`", "`claude-4.6-sonnet` -> `claude-4.6-opus-max`",
		"`pro` (`pro-high`)", "`claude-4.6-sonnet`",
		"`pro` / `pro-next`", "`claude-4.6-sonnet` / `claude-4.6-opus-max`",
		"`pro-max` / `pro-next`", "`claude-4.6-opus-max`",
		"`flash` / `flash-next`", "`gemini-3-flash`",
		"`flash` / `flash-lite`", "`gemini-3-flash` / `composer-2-fast`",
		"`flash-next` (`flash` Op A spillover; `flash-lite` eligible)", "`gemini-3-flash` (`composer-2-fast` eligible for trivial reads)",
		"(`pro`)", "(`claude-4.6-sonnet`)",
		"(`flash`)", "(`gemini-3-flash`)",
		"`pro`", "`claude-4.6-sonnet`",
	).Replace(text)

	out = rePublicModelAlias.ReplaceAllStringFunc(out, func(tok string) string {
		switch tok {
		case "flash-lite", "google-flash-lite":
			return "composer-2-fast"
		case "flash-next", "google-flash":
			return "gemini-3-flash"
		case "pro-high", "google-pro":
			return "claude-4.6-sonnet"
		case "pro-next", "pro-max":
			return "claude-4.6-opus-max"
		case "opus-low", "opus-medium", "opus-high", "opus-max":
			return "cross-family verifier"
		case "anthropic-3p":
			return "cross-family verifier quota"
		default:
			return tok
		}
	})
	return strings.TrimSpace(out)
}

func adaptRuleForCursorTarget(raw, serverName string) ([]byte, error) {
	fmRaw, body := splitYAMLFrontmatter(raw)
	var parsed struct {
		Description string `yaml:"description"`
	}
	if err := yaml.Unmarshal([]byte(fmRaw), &parsed); err != nil {
		return nil, fmt.Errorf("parse rules/nectere-routing.md frontmatter: %w", err)
	}
	cursorFM := struct {
		Description string `yaml:"description"`
		AlwaysApply bool   `yaml:"alwaysApply"`
	}{
		Description: strings.TrimSpace(parsed.Description),
		AlwaysApply: false,
	}
	var fmBuf bytes.Buffer
	enc := yaml.NewEncoder(&fmBuf)
	enc.SetIndent(2)
	if err := enc.Encode(cursorFM); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}

	body = strings.ReplaceAll(body, "\r\n", "\n")
	body = strings.ReplaceAll(body, "verified Comlink v2 peers", "verified Comlink v3 peers")
	body = rewriteForCursor(body, serverName)

	var out bytes.Buffer
	out.WriteString("---\n")
	out.Write(bytes.TrimRight(fmBuf.Bytes(), "\n"))
	out.WriteString("\n---\n\n")
	out.WriteString(strings.TrimSpace(body))
	out.WriteByte('\n')
	return out.Bytes(), nil
}

func adaptSkillForCursorTarget(raw string, agents []canonicalAgent, serverName string) string {
	fm, body := splitYAMLFrontmatter(raw)
	fm = strings.ReplaceAll(fm, "live AuxPane visualization", "SEP-1865 MCP Apps, standalone browser dashboard & transcript visualization")
	body = strings.ReplaceAll(body, "\r\n", "\n")

	llmCount, execCount := countAgentKinds(agents)
	catalogSummary := fmt.Sprintf("Full %d-agent catalog (`%d` LLM `.md` subagents + `%d` Style #3 `agent.json` exec manifests): [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · repo docs: `docs/WAVE0_SCALE_PROFILES.md` · `docs/WAVE1_SUMMARY.md` · `docs/WAVE2_SUMMARY.md`.", len(agents), llmCount, execCount)

	body = strings.NewReplacer(
		"via the `nectere_nectere` MCP server (**`27` `nex_*` MCP tools**):",
		"via the `"+serverName+"` MCP server (**`31` `nex_*` MCP tools** — stdio `${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=cursor` and `NECTERE_AUTO_DAEMON=1` for interactive Cursor sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `CURSOR_CONFIG_DIR/mcp.json` for spawned headless Cursor CLI workers):",
		"via the `nectere_nectere` MCP server (**`29` `nex_*` MCP tools**):",
		"via the `"+serverName+"` MCP server (**`31` `nex_*` MCP tools** — stdio `${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=cursor` and `NECTERE_AUTO_DAEMON=1` for interactive Cursor sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `CURSOR_CONFIG_DIR/mcp.json` for spawned headless Cursor CLI workers):",
		"via the `nectere_nectere` MCP server (**`31` `nex_*` MCP tools**):",
		"via the `"+serverName+"` MCP server (**`31` `nex_*` MCP tools** — stdio `${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=cursor` and `NECTERE_AUTO_DAEMON=1` for interactive Cursor sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `CURSOR_CONFIG_DIR/mcp.json` for spawned headless Cursor CLI workers):",
		"waking idle members via debounced Language Server notifications.",
		"waking idle members via Cursor CLI driver wake notifications (or Comlink v3 peer notifications).",
		"> **Do NOT invoke Antigravity's built-in `swarm` tool** during a `/nectere` session. Use only `nex_*` tools.",
		"> **Do NOT bypass Nexum with ad-hoc subagent loops** during a `/nectere` session. Use only `nex_*` MCP tools.",
		"> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
		"> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · repo docs: `docs/CURSOR_DRIVER.md` · `docs/WAVE0_SCALE_PROFILES.md` · `docs/WAVE1_SUMMARY.md` · `docs/WAVE2_SUMMARY.md`.",
		"   - `PreToolUse` automatically signs caller identity and attaches active `workspace_uris`.",
		"   - `preToolUse` / `beforeMCPExecution` (`${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor`) automatically signs caller identity (`updated_input` HMAC signing + 30s single-use `args_sha256` ticket fallback via `POST /api/hooks/cursor-pre-tool`) and attaches `workspace_uris`; spawned headless Cursor workers authenticate directly with `Authorization: Bearer nexexec1.*` on `/mcp`.",
		"2. **Immediately share the clickable AuxPane link:**\n   - `[Open Nectere Board](sidecar://nectere/dag_runner/?view=aux)` — AuxPane distinguishes `↩ superseded` and `bypassed` tasks cleanly from active failures.",
		"2. **Surface the live standalone Board & Transcript Viewer URL (`dag-ctl daemon url --host cursor`):**\n   - Share `http://127.0.0.1:<port>/?token=<token>[&swarm=<swarm_id>]` alongside inline SEP-1865 MCP Apps (`ui://nectere/*`) cards (`GET /api/driver` and `GET /api/transcripts/{conv_id}` power the browser transcript viewer modal; distinguishes `↩ superseded` and `bypassed` tasks cleanly from active failures).",
		"3. **Final report:** Summarize verified deliverables, Accord outcomes, and offline verification via AuxPane **Proofs** or `dag-ctl swarm verify --recursive <swarm_id>` (`swarm tree`, `swarm prune`).",
		"3. **Final report:** Summarize verified deliverables, Accord outcomes, and offline verification via the browser dashboard **Proofs** tab or `dag-ctl swarm verify --recursive <swarm_id>` (`swarm tree`, `swarm prune`).",
		"- Run `>=2` reviewers spanning Anthropic + Google (`default_witness_strategy: \"cross_family\"`, `default_witness_count: 2`), `1:2–4` verifier-to-worker ratio, tier-matched by task cost (`opus-low` + `flash-next` for `trivial`/`standard`, `opus-medium` + `flash-next` for `complex`, `opus-high` + `pro-next` for `critical`, optional `opus-max`).",
		"- Run `>=2` reviewers spanning distinct model families (`default_witness_strategy: \"cross_family\"`, `default_witness_count: 2`, enabled natively by Cursor's multi-vendor catalog via `CrossFamilyNative: true`), `1:2–4` verifier-to-worker ratio, tier-matched by task cost (`gemini-3-flash` + `claude-4.6-sonnet` / `claude-4.6-opus-max` across `composer`, `google`, `anthropic`, `openai` families).",
		"Full 42-agent catalog and scale profiles: [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
		catalogSummary,
		"Full 38-agent catalog and scale profiles: [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
		catalogSummary,
	).Replace(body)

	const step24Start = "### 4. Multi-Bucket Cascade, Next-First Pacing & Reversible Annealing (`model: \"auto\"`)"
	const step25Start = "### 5. Output-Size Budget (`<=200 lines`)"
	if sIdx := strings.Index(body, step24Start); sIdx >= 0 {
		if eIdx := strings.Index(body[sIdx:], step25Start); eIdx >= 0 {
			cursorStep24 := `### 4. Cursor Multi-Vendor Model & Cost-Tier Routing (` + "`model: \"auto\"`" + `)
Coordinators spawn workers with ` + "`model`" + ` omitted, ` + "`model: \"auto\"`" + `, or ` + "`model: \"auto:<tier>\"`" + ` and reserve concrete ` + "`model`" + ` + ` + "`strict_model_pin: true`" + ` (or ` + "`allow_spillover: false`" + `; ` + "`strict_model_pin: true`" + ` + ` + "`allow_spillover: true`" + ` is rejected) for exact-model experiments; a bare concrete worker ` + "`model`" + ` is a soft starting hint (` + "`allow_spillover: true`" + ` implied), while concrete verifier models stay fixed. When running under Cursor (` + "`internal/swarm/host_models.go`" + ` with ` + "`ModelProfile: \"cursor\"`" + ` and ` + "`CrossFamilyNative: true`" + `), Nectere routes ` + "`DefaultCursorEscalationLadder`" + ` across Cursor's multi-vendor catalog:
- **Stage 1 Warm Recon (` + "`trivial`" + `):** ` + "`micro-shard-scout`" + ` (` + "`composer-2-fast`" + `, ` + "`model: fast`" + `, ` + "`readonly: true`" + `) for ` + "`<=3`" + `-file read-only shards.
- **Stage 2 Standard Execution (` + "`standard`" + `):** ` + "`gemini-3-flash`" + ` (` + "`model: inherit`" + ` on Cursor subagent profiles).
- **Stage 3 Complex Build & Synthesis (` + "`complex`" + `):** ` + "`claude-4.6-sonnet`" + ` (` + "`annealing_mode: \"balanced\"`" + ` and ` + "`auto_depth_decay: true`" + ` step down child ranks cleanly at ` + "`depth >= 3`" + `).
- **Stage 4 Critical & Native Cross-Family Verification (` + "`critical`" + ` / verifiers):** ` + "`claude-4.6-opus-max`" + ` for critical workers; independent verifiers route via ` + "`default_witness_strategy: \"cross_family\"`" + ` across distinct concrete Cursor families (` + "`google`" + `, ` + "`anthropic`" + `, ` + "`openai`" + `, ` + "`composer`" + `; ` + "`\"auto\"`" + ` is excluded from ` + "`cross_family`" + ` witness pairing) and Comlink v3 ` + "`verifier_farm`" + ` peers when configured. Enterprise policies restricted to ` + "`gpt-*`" + ` alone stay scoped to ` + "`ModelProfile: \"cursor\"`" + ` rather than misclassifying as Codex.
- **Read-only verifier / mid-session switch:** Use ` + "`agent: \"synthesizer\"`" + ` + ` + "`permission_policy: \"bounded_research\"`" + ` while keeping ` + "`role: \"verifier\"`" + `; switch waiting models via ` + "`nex_worker_manage(action=\"switch_model\", name=..., model=...)`" + `.

`
			body = body[:sIdx] + cursorStep24 + body[sIdx+eIdx:]
		}
	}

	body = rewriteForCursor(body, serverName)
	return "---\n" + strings.TrimSpace(fm) + "\n---\n\n" + strings.TrimSpace(body) + "\n"
}

func adaptSkillRefForCursorTarget(name, raw string, agents []canonicalAgent, serverName string) string {
	body := strings.ReplaceAll(raw, "\r\n", "\n")
	switch name {
	case "routing-and-cascades.md":
		return buildCursorRoutingReferenceTarget()
	case "specialist-agents-and-scale.md":
		llmCount, execCount := countAgentKinds(agents)
		body = strings.NewReplacer(
			"[WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md)", "`docs/WAVE0_SCALE_PROFILES.md`",
			"[WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md)", "`docs/WAVE1_SUMMARY.md`",
			"[WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md)", "`docs/WAVE2_SUMMARY.md`",
			"`PROCEED_IN_SANDBOX`", "`approval / sandbox` policy",
			"PROCEED_IN_SANDBOX", "sandboxed execution",
			"no `agents/<slug>/agent.md` duplicates; portable docs stay in `agents_portable/`", fmt.Sprintf("%d flat `agents/<slug>.md` subagent profiles alongside %d Style #3 `agents/<slug>/agent.json` manifests", llmCount, execCount),
		).Replace(body)
	case "workspace-bus-and-accords.md":
		body = strings.NewReplacer(
			"# Peer Workspace Bus & Governance Reference (Antigravity)", "# Peer Workspace Bus & Governance Reference (Cursor)",
			"**Comlink v2**", "**Comlink v3**",
			"Comlink v2 federation peers", "Comlink v3 federation peers",
			"`SessionStart` / `PreInvocation`", "`sessionStart` / `beforeSubmitPrompt` / `preToolUse`",
			"`PostToolUse`", "`postToolUse` / `afterFileEdit`",
		).Replace(body)
	}
	return rewriteForCursor(body, serverName) + "\n"
}

func buildCursorRoutingReferenceTarget() string {
	return `# Cursor Multi-Vendor Model & Cost-Tier Routing Reference

Detailed routing reference supporting [SKILL.md](../SKILL.md) Step 2.4 for Cursor (` + "`ModelProfile: \"cursor\"`" + `, ` + "`CrossFamilyNative: true`" + `). Default workers to omitted ` + "`model`" + `, ` + "`model: \"auto\"`" + `, or ` + "`model: \"auto:<tier>\"`" + ` on ` + "`nex_worker_spawn`" + ` to route ` + "`DefaultCursorEscalationLadder`" + ` automatically via ` + "`internal/swarm/host_models.go`" + `; a bare concrete worker ` + "`model`" + ` is a soft starting hint (` + "`allow_spillover: true`" + ` implied), so pass ` + "`strict_model_pin: true`" + ` (or ` + "`allow_spillover: false`" + `) to hard-pin exact-model runs while concrete verifier models stay fixed.

## Default Cursor Escalation Ladder (` + "`DefaultCursorEscalationLadder`" + `)

1. **Stage 1 Warm Recon (` + "`trivial`" + `):** ` + "`composer-2-fast`" + ` (` + "`micro-shard-scout`" + ` / ` + "`context-compactor-reducer`" + ` use ` + "`model: fast`" + ` in ` + "`agents/*.md`" + `, ` + "`readonly: true`" + `) — atomic ` + "`<=3`" + `-file read-only extraction shards, symbol/URL inventories, JSON/YAML parsing, and single-check smoke validations. Never route multi-file refactors, concurrency/crypto reasoning, or witness verification here.
2. **Stage 2 Standard Execution (` + "`standard`" + ` & untagged non-read-only):** ` + "`gemini-3-flash`" + ` (` + "`model: inherit`" + ` in ` + "`agents/*.md`" + `).
3. **Stage 3 Complex Build & Synthesis (` + "`complex`" + `):** ` + "`claude-4.6-sonnet`" + ` (` + "`annealing_mode: \"balanced\"`" + ` and ` + "`auto_depth_decay: true`" + ` step child swarms down cleanly at ` + "`depth >= 3`" + `).
4. **Stage 4 Critical & Native Cross-Family Verification (` + "`critical`" + ` / verifiers):** ` + "`claude-4.6-opus-max`" + ` for critical workers; tier-matched independent verifiers span distinct model families (` + "`google`" + `, ` + "`anthropic`" + `, ` + "`openai`" + `, ` + "`composer`" + `).

## Cursor Catalog Detection, ` + "`auto`" + ` Exclusion & Enterprise Policy Isolation

- **Profile-Gated Catalog Detection:** ` + "`IsCursorModelCatalog(models, profile)`" + ` respects ` + "`ModelProfile == \"cursor\"`" + ` (` + "`internal/swarm/host_models.go`" + ` and ` + "`internal/swarm/cost.go`" + `) so Cursor enterprise policies restricted to ` + "`gpt-*`" + ` models never misclassify as OpenAI Codex.
- **Concrete Cross-Family Pairing:** ` + "`inferModelFamily`" + ` recognizes ` + "`composer`" + `, ` + "`google`" + `, ` + "`anthropic`" + `, and ` + "`openai`" + ` while excluding ` + "`\"auto\"`" + ` from ` + "`cross_family`" + ` witness selection so Cursor's ` + "`\"auto\"`" + ` router never satisfies a cross-family requirement without a concrete distinct family.
- **Comlink v3 Federation Fallback:** When local vendor families are policy-restricted, ` + "`require_strict_cross_family: true`" + ` routes witness tasks onto verified Comlink v3 ` + "`verifier_farm`" + ` peers (` + "`PreferredHostKind`" + ` / ` + "`RequiredHostKind`" + `).
- **Read-only CLI verifier / mid-session switch:** Use ` + "`agent: \"synthesizer\"`" + ` with ` + "`permission_policy: \"bounded_research\"`" + ` while keeping ` + "`role: \"verifier\"`" + `; switch waiting models via ` + "`nex_worker_manage(action=\"switch_model\", name=..., model=...)`" + `.

## Single-Call Task Declaration & Multi-Pool Spawn Example

` + "```json" + `
nex_swarm_init(
  title="Feature Swarm",
  auto_settle=true,
  auto_dispatch=true,
  auto_escalate=true,
  annealing_mode="balanced",
  auto_depth_decay=true
)
nex_task_create(tasks=[
  {"name": "t0_map", "purpose": "Map target files", "acceptance_criteria": "<=80 line inventory", "cost_tier": "trivial", "read_only": true, "required_agent": "micro-shard-scout", "witnesses": ["ver-claude", "ver-gemini"]},
  {"name": "t1_impl", "purpose": "Implement scoped fix", "acceptance_criteria": "Clean diff & checks", "cost_tier": "standard", "depends_on": ["t0_map"], "witnesses": ["ver-claude", "ver-gemini"]},
  {"name": "t2_arch", "purpose": "Integrate & harden", "acceptance_criteria": "Verified cross-module invariants", "cost_tier": "complex", "depends_on": ["t1_impl"], "witnesses": ["ver-claude-max", "ver-gemini-complex"]}
])
nex_worker_spawn(pools=[
  {"name": "ver-claude", "role": "verifier", "model": "claude-4.6-sonnet", "n": 1, "start_parked": true, "brief": "Cross-family Anthropic witness (trivial/standard)"},
  {"name": "ver-gemini", "role": "verifier", "model": "gemini-3-flash", "n": 1, "start_parked": true, "brief": "Cross-family Google witness (trivial/standard)"},
  {"name": "ver-claude-max", "role": "verifier", "model": "claude-4.6-opus-max", "n": 1, "start_parked": true, "brief": "Cross-family Anthropic witness (complex)"},
  {"name": "ver-gemini-complex", "role": "verifier", "model": "gemini-3-flash", "n": 1, "start_parked": true, "brief": "Cross-family Google witness (complex)"},
  {"name": "scout", "role": "worker", "agent": "micro-shard-scout", "model": "composer-2-fast", "n": 2, "task_prefix": "t0_", "brief": "Atomic <=3-file / single-check read-only trivial shards"},
  {"name": "std", "role": "worker", "model": "gemini-3-flash", "n": 2, "task_prefix": "t1_", "brief": "Standard Cursor execution worker pool"},
  {"name": "builder", "role": "worker", "model": "auto", "n": 1, "task_prefix": "t2_", "brief": "Complex Cursor lane with Reversible Annealing"}
])
` + "```" + `
`
}

func countAgentKinds(agents []canonicalAgent) (llm, exec int) {
	for _, a := range agents {
		if a.IsExecutable {
			exec++
		} else {
			llm++
		}
	}
	return llm, exec
}

func codexEffortForAgent(a canonicalAgent, profile modelprofile.Profile) string {
	if a.IsExecutable || strings.EqualFold(a.QuotaClass, "zero_token") || a.Name == "micro-shard-scout" {
		return "low"
	}
	if override, ok := lookupCaseInsensitive(profile.AgentModelOverrides, a.Slug); ok {
		if spec, found := profile.FindModel(override); found {
			switch spec.Rank {
			case 1:
				return "low"
			case 2:
				return "medium"
			case 3:
				return "high"
			case 4:
				return "xhigh"
			}
		}
	}
	switch inferAgentTier(a) {
	case "trivial":
		return "low"
	case "complex":
		return "high"
	case "critical":
		return "xhigh"
	default:
		return "medium"
	}
}

func codexSandboxForAgent(a canonicalAgent) string {
	if a.HasMutatingTool {
		return "workspace-write"
	}
	return "read-only"
}

func buildCodexAgentsMarkdown(version string, agents []canonicalAgent, profile modelprofile.Profile) string {
	llmCount, execCount := countAgentKinds(agents)
	var b strings.Builder
	fmt.Fprintf(&b, "# Nectere v%s — Codex Agent Plugins 1.0.0 Guide\n\n", version)
	b.WriteString("Generated by `cmd/plugin-gen --target=codex`.\n\n")
	fmt.Fprintf(&b, "## Bundled LLM Agent Profiles (`agents/*.toml`, %d Total)\n\n", llmCount)
	b.WriteString("| Agent | Default Role | Effort | Sandbox | Artifact |\n")
	b.WriteString("| --- | --- | --- | --- | --- |\n")
	for _, a := range agents {
		if a.IsExecutable {
			continue
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | `%s` | `agents/%s.toml` |\n",
			a.Name, a.DefaultRole, codexEffortForAgent(a, profile), codexSandboxForAgent(a), a.Slug)
	}
	fmt.Fprintf(&b, "\n## Bundled Zero-Token Style #3 Exec Manifests (`agents/*/agent.json`, %d Total)\n\n", execCount)
	b.WriteString("| Agent | Default Role | Binary Command | Artifact |\n")
	b.WriteString("| --- | --- | --- | --- |\n")
	for _, a := range agents {
		if !a.IsExecutable {
			continue
		}
		cmdLine := a.ExecCommand
		if len(a.ExecArgs) > 0 {
			cmdLine += " " + strings.Join(a.ExecArgs, " ")
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | `agents/%s/agent.json` |\n",
			a.Name, a.DefaultRole, cmdLine, a.Slug)
	}
	return b.String()
}

func renderCodexAgentTOML(a canonicalAgent, profile modelprofile.Profile) string {
	var b strings.Builder
	b.WriteString("# Generated by cmd/plugin-gen. Do not edit manually.\n")
	fmt.Fprintf(&b, "# Source: agents/%s\n", a.Slug)
	fmt.Fprintf(&b, "# Role: %s | Sandbox: %s\n\n", a.DefaultRole, codexSandboxForAgent(a))
	fmt.Fprintf(&b, "name = %s\n", formatTOMLBasicString(a.Name))
	fmt.Fprintf(&b, "description = %s\n", formatTOMLBasicString(rewriteForGenericHost(a.Description, "codex")))
	fmt.Fprintf(&b, "model_reasoning_effort = %s\n", formatTOMLBasicString(codexEffortForAgent(a, profile)))
	fmt.Fprintf(&b, "sandbox_mode = %s\n", formatTOMLBasicString(codexSandboxForAgent(a)))
	fmt.Fprintf(&b, "developer_instructions = %s\n", formatTOMLMultilineBasicString(rewriteForGenericHost(a.Body, "codex")))
	return b.String()
}

func rewriteForGenericHost(text, host string) string {
	replacer := strings.NewReplacer(
		"`~/.gemini/antigravity/mcp/nectere_nectere/*.json` schema files", "MCP schema files",
		"`~/.gemini/antigravity/mcp/nectere_nectere/*.json` schemas", "MCP schema files",
		"`~/.gemini/antigravity/mcp/nectere_nectere/*.json`", "MCP schema files",
		"~/.gemini/antigravity/mcp/nectere_nectere/*.json", "MCP schema files",
		"`ServerName=\"nectere_nectere\"`", "`nectere` MCP",
		"ServerName=\"nectere_nectere\"", "nectere MCP",
		"`nectere_nectere`", "`nectere`",
		"nectere_nectere", "nectere",
		"(Nexum v2.4.0)", "(Nexum v3.1.0)",
		"Nexum v2.4.0", "Nexum v3.1.0",
		"`call_mcp_tool`", "the `nectere` MCP tools (`nex_*`)",
		"call_mcp_tool", "nectere MCP tools",
		"sidecar://nectere/dag_runner/?view=aux", "http://127.0.0.1:<port>/?token=<token>",
		"AuxPane", "browser dashboard",
		"Antigravity Hub", "browser dashboard",
		"Antigravity", host,
		"Language Server", "host driver",
	)
	out := replacer.Replace(text)
	if host == "codex" {
		out = rePublicModelAlias.ReplaceAllStringFunc(out, func(tok string) string {
			switch tok {
			case "flash-lite", "google-flash-lite":
				return "gpt-5.1-codex-mini"
			case "flash-next", "google-flash":
				return "gpt-5.2-codex"
			case "pro-high", "google-pro":
				return "gpt-5.3-codex"
			case "pro-next", "pro-max":
				return "gpt-5.4"
			case "opus-low", "opus-medium", "opus-high", "opus-max":
				return "cross-family verifier"
			case "anthropic-3p":
				return "cross-family verifier quota"
			default:
				return tok
			}
		})
	}
	return strings.TrimSpace(out)
}

func formatTOMLBasicString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 0x20 || r == 0x7f {
				fmt.Fprintf(&b, `\u%04X`, r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}

func formatTOMLMultilineBasicString(s string) string {
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.ReplaceAll(s, "\r", "\n")
	var b strings.Builder
	b.WriteString("\"\"\"\n")
	runQuotes := 0
	for _, r := range s {
		if r == '"' {
			runQuotes++
			if runQuotes == 3 {
				b.WriteString(`\"`)
				runQuotes = 0
				continue
			}
			b.WriteByte('"')
			continue
		}
		runQuotes = 0
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteByte('\n')
		case '\t':
			b.WriteByte('\t')
		default:
			if r < 0x20 || r == 0x7f {
				fmt.Fprintf(&b, `\u%04X`, r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	if !strings.HasSuffix(s, "\n") {
		b.WriteByte('\n')
	}
	if strings.HasSuffix(s, "\"") {
		b.WriteString("\\\n")
	}
	b.WriteString("\"\"\"")
	return b.String()
}
