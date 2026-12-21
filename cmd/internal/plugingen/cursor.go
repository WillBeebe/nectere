package plugingen

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

var reCursorPublicModelAlias = regexp.MustCompile(`\b(?:claude-[0-9.]+-opus-(?:low|medium|high|max)|flash-lite|flash-next|pro-next|pro-high|pro-max|opus-(?:low|medium|high|max)|anthropic-3p|google-flash-lite|google-flash|google-pro)\b`)

// CursorPluginManifest models Cursor's .cursor-plugin/plugin.json manifest.
type CursorPluginManifest struct {
	Name        string     `json:"name"`
	DisplayName string     `json:"displayName"`
	Version     string     `json:"version"`
	Description string     `json:"description"`
	Author      AuthorInfo `json:"author"`
	Homepage    string     `json:"homepage"`
	Repository  string     `json:"repository"`
	Keywords    []string   `json:"keywords"`
	Logo        string     `json:"logo"`
	Rules       string     `json:"rules"`
	Skills      string     `json:"skills"`
	Agents      string     `json:"agents"`
	Hooks       string     `json:"hooks"`
	MCPServers  string     `json:"mcpServers"`
}

// CursorMCPConfig models Cursor's .mcp.json configuration.
type CursorMCPConfig struct {
	MCPServers map[string]CursorMCPServer `json:"mcpServers"`
}

// CursorMCPServer describes a single MCP server entry in Cursor's .mcp.json.
type CursorMCPServer struct {
	Type    string            `json:"type"`
	Command string            `json:"command"`
	Args    []string          `json:"args"`
	Env     map[string]string `json:"env"`
}

// CursorHooksConfig models Cursor's strictly flat v1 hooks.json format
// (without nested hooks[] wrapper arrays).
type CursorHooksConfig struct {
	Version int                         `json:"version"`
	Hooks   map[string][]CursorHookItem `json:"hooks"`
}

// CursorHookItem represents one flat hook command entry in Cursor's hooks.json.
type CursorHookItem struct {
	Command string `json:"command"`
	Matcher string `json:"matcher,omitempty"`
	Timeout int    `json:"timeout,omitempty"`
}

// CursorAgentFrontmatter is Cursor's 5-key subagent Markdown frontmatter.
type CursorAgentFrontmatter struct {
	Name         string `yaml:"name"`
	Description  string `yaml:"description"`
	Model        string `yaml:"model"`
	Readonly     bool   `yaml:"readonly"`
	IsBackground bool   `yaml:"is_background"`
}

const (
	cursorPreToolMatcher     = "MCP:.*|.*nectere.*|.*nex_.*"
	cursorBeforeMCPMatcher   = ".*nectere.*|.*nex_.*"
	cursorPostToolMatcher    = "Write|Edit|StrReplace|MultiEdit|Delete|Shell|Bash|apply_patch|MCP:.*|.*nectere.*|.*nex_.*"
	cursorPostFailureMatcher = cursorPostToolMatcher
)

// CursorManifests emits the canonical Cursor plugin manifest, MCP config, and
// flat v1 hooks config so cmd/cursor-gen and cmd/plugin-gen --target=cursor
// stay 100% aligned.
func CursorManifests(meta RootPluginMeta, serverName string) (map[string][]byte, error) {
	serverName = FirstNonEmpty(serverName, "nectere")
	manifest := CursorPluginManifest{
		Name:        "cursor-nectere",
		DisplayName: "Nectere",
		Version:     meta.Version,
		Description: "Run coordinated multi-agent swarms directly inside Cursor. Launch parallel specialist agents in one shared codebase without worktree sprawl, share single-flight builds and tests, adapt graphs mid-flight, and verify deliverables with independent cross-family reviewers.",
		Author:      ParseAuthor(meta.Author),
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
	pluginBytes, err := MarshalCanonicalJSON(manifest)
	if err != nil {
		return nil, err
	}

	mcpCfg := CursorMCPConfig{
		MCPServers: map[string]CursorMCPServer{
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
	mcpBytes, err := MarshalCanonicalJSON(mcpCfg)
	if err != nil {
		return nil, err
	}

	hooksCfg := CursorHooksConfig{
		Version: 1,
		Hooks: map[string][]CursorHookItem{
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
				Matcher: cursorPreToolMatcher,
				Timeout: 5,
			}},
			"beforeMCPExecution": {{
				Command: "${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor beforeMCPExecution",
				Matcher: cursorBeforeMCPMatcher,
				Timeout: 5,
			}},
			"postToolUse": {{
				Command: "${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor postToolUse",
				Matcher: cursorPostToolMatcher,
				Timeout: 3,
			}},
			"afterFileEdit": {{
				Command: "${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor afterFileEdit",
				Timeout: 3,
			}},
			"postToolUseFailure": {{
				Command: "${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor postToolUseFailure",
				Matcher: cursorPostFailureMatcher,
				Timeout: 3,
			}},
			"stop": {{
				Command: "${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor stop",
				Timeout: 5,
			}},
		},
	}
	hooksBytes, err := MarshalCanonicalJSON(hooksCfg)
	if err != nil {
		return nil, err
	}

	return map[string][]byte{
		".cursor-plugin/plugin.json": pluginBytes,
		".mcp.json":                  mcpBytes,
		"hooks/hooks.json":           hooksBytes,
	}, nil
}

// CursorDefaultModel returns the default Cursor subagent model ("fast" or "inherit").
func CursorDefaultModel(spec AgentSpec) string {
	if strings.EqualFold(strings.TrimSpace(spec.ConfiguredModel), "flash-lite") ||
		strings.EqualFold(strings.TrimSpace(spec.QuotaClass), "trivial") ||
		spec.Name == "micro-shard-scout" || spec.Name == "context-compactor-reducer" {
		return "fast"
	}
	return "inherit"
}

// GenerateCursorBundle renders the complete Cursor plugin bundle from repoRoot
// and agents, allowing callers to override MCP serverName and per-agent model
// selection (for profile-driven builds).
func GenerateCursorBundle(repoRoot, version string, meta RootPluginMeta, agents []AgentSpec, serverName string, modelForAgent func(AgentSpec) string) (map[string][]byte, error) {
	serverName = FirstNonEmpty(serverName, "nectere")
	if modelForAgent == nil {
		modelForAgent = CursorDefaultModel
	}
	meta.Version = version

	files, err := CursorManifests(meta, serverName)
	if err != nil {
		return nil, err
	}

	if rawRule, err := os.ReadFile(filepath.Join(repoRoot, "rules", "nectere-routing.md")); err == nil {
		ruleBytes, rErr := AdaptRuleForCursor(string(rawRule), serverName)
		if rErr != nil {
			return nil, rErr
		}
		files["rules/nectere-routing.mdc"] = ruleBytes
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("read rules/nectere-routing.md: %w", err)
	}

	if rawLogo, err := os.ReadFile(filepath.Join(repoRoot, "assets", "logo.svg")); err == nil {
		files["assets/logo.svg"] = NormalizeTrailingNewline(SanitizeSVGComments(rawLogo))
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("read assets/logo.svg: %w", err)
	}

	if rawSkill, err := os.ReadFile(filepath.Join(repoRoot, "skills", "nectere", "SKILL.md")); err == nil {
		files["skills/nectere/SKILL.md"] = []byte(AdaptSkillForCursor(string(rawSkill), agents, serverName))
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("read skills/nectere/SKILL.md: %w", err)
	}

	if err := AddAdaptedSkillReferences(repoRoot, files, func(name, raw string) string {
		return AdaptSkillRefForCursor(name, raw, agents, serverName)
	}); err != nil {
		return nil, err
	}

	for _, a := range agents {
		slug := FirstNonEmpty(a.Slug, a.Name)
		if a.IsExecutable {
			files[filepath.ToSlash(filepath.Join("agents", slug, "agent.json"))] = NormalizeTrailingNewline(a.RawAgentJSON)
			continue
		}
		rendered, rErr := RenderCursorAgentMD(a, modelForAgent(a), serverName)
		if rErr != nil {
			return nil, fmt.Errorf("render agents/%s.md: %w", slug, rErr)
		}
		files[filepath.ToSlash(filepath.Join("agents", slug+".md"))] = rendered
	}

	return files, nil
}

// RenderCursorAgentMD renders a 5-key Cursor subagent Markdown file.
func RenderCursorAgentMD(spec AgentSpec, model, serverName string) ([]byte, error) {
	serverName = FirstNonEmpty(serverName, "nectere")
	model = FirstNonEmpty(model, CursorDefaultModel(spec))
	fm := CursorAgentFrontmatter{
		Name:         spec.Name,
		Description:  RewriteDescriptionForCursor(spec.Description, serverName),
		Model:        model,
		Readonly:     !spec.HasMutatingTool,
		IsBackground: false,
	}

	sections := spec.RenderSections(func(agentName, text string) string {
		return TranslatePromptForCursor(agentName, text, serverName)
	})
	if len(sections) == 0 && strings.TrimSpace(spec.Body) != "" {
		sections = []string{TranslatePromptForCursor(spec.Name, spec.Body, serverName)}
	}
	var b strings.Builder
	for i, sec := range sections {
		if i > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString(sec)
	}
	b.WriteString("\n\n## Cursor Harness Runtime Note\n\n")
	fmt.Fprintf(&b, "- **Subagent Profile & Role:** `model = %q`, `readonly = %t`, `is_background = false`, `default_role = %q`",
		model, !spec.HasMutatingTool, spec.DefaultRole)
	if spec.QuotaClass != "" {
		fmt.Fprintf(&b, ", `quota_class = %q`", spec.QuotaClass)
	}
	b.WriteString(".\n")
	fmt.Fprintf(&b, "- **MCP Transport:** Invoke `nex_*` tools directly on the `%s` MCP server (stdio via `${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp` with `nectere-hook --format=cursor` signing and 30s single-use `args_sha256` ticket fallback for interactive Cursor sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `CURSOR_CONFIG_DIR/mcp.json` when spawned by `internal/harness/cursor`).\n", serverName)

	return RenderMarkdownFrontmatter(fm, b.String())
}

// RewriteDescriptionForCursor adapts an agent description for Cursor.
func RewriteDescriptionForCursor(desc, serverName string) string {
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
	out = RewriteForCursor(out, serverName)
	return NormalizeSingleLine(out)
}

// TranslatePromptForCursor adapts agent prompt sections for Cursor.
func TranslatePromptForCursor(agentName, text, serverName string) string {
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
	return strings.TrimSpace(RewriteForCursor(text, serverName))
}

// RewriteForCursor rewrites Antigravity tool names, MCP schema references, and
// model aliases to Cursor-native equivalents.
func RewriteForCursor(text, serverName string) string {
	serverName = FirstNonEmpty(serverName, "nectere")
	out := strings.NewReplacer(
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

		"sidecar://nectere/dag_runner/?view=aux", "http://127.0.0.1:<port>/?token=<token>",
		"AuxPane", "browser dashboard",
		"Antigravity Hub", "Cursor / browser dashboard",
		"solo Antigravity chats", "solo Cursor chats",
		"Antigravity", "Cursor",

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

	return reCursorPublicModelAlias.ReplaceAllStringFunc(out, func(tok string) string {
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
}

// AdaptRuleForCursor converts rules/nectere-routing.md into Cursor's .mdc format.
func AdaptRuleForCursor(raw, serverName string) ([]byte, error) {
	fmRaw, body := SplitYAMLFrontmatter(raw)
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
	body = strings.ReplaceAll(body, "\r\n", "\n")
	body = strings.ReplaceAll(body, "verified Comlink v2 peers", "verified Comlink v3 peers")
	body = RewriteForCursor(body, serverName)
	return RenderMarkdownFrontmatter(cursorFM, body)
}

// AdaptSkillForCursor adapts skills/nectere/SKILL.md for Cursor.
func AdaptSkillForCursor(raw string, agents []AgentSpec, serverName string) string {
	fm, body := SplitYAMLFrontmatter(raw)
	fm = strings.ReplaceAll(fm, "live AuxPane visualization", "SEP-1865 MCP Apps, standalone browser dashboard & transcript visualization")
	body = strings.ReplaceAll(body, "\r\n", "\n")

	llmCount, execCount := CountAgentKinds(agents)
	catalogSummary := fmt.Sprintf("Full %d-agent catalog (`%d` LLM `.md` subagents + `%d` Style #3 `agent.json` exec manifests): [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · repo docs: `docs/WAVE0_SCALE_PROFILES.md` · `docs/WAVE1_SUMMARY.md` · `docs/WAVE2_SUMMARY.md`.", len(agents), llmCount, execCount)

	body = strings.NewReplacer(
		"`nex_*` MCP tools**):",
		"`nex_*` MCP tools** — stdio `${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=cursor` and `NECTERE_AUTO_DAEMON=1` for interactive Cursor sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `CURSOR_CONFIG_DIR/mcp.json` for spawned headless Cursor CLI workers):",
		"waking idle members via debounced Language Server notifications.",
		"waking idle members via Cursor CLI driver wake notifications (or Comlink v3 peer notifications).",
		"> **Do NOT invoke Antigravity's built-in `swarm` tool** during a `/nectere` session. Use only `nex_*` tools.",
		"> **Do NOT bypass Nexum with ad-hoc subagent loops** during a `/nectere` session. Use only `nex_*` MCP tools.",
		"> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
		"> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · repo docs: `docs/CURSOR_DRIVER.md` · `docs/WAVE0_SCALE_PROFILES.md` · `docs/WAVE1_SUMMARY.md` · `docs/WAVE2_SUMMARY.md`.",
		"   - `PreToolUse` automatically signs caller identity and attaches active `workspace_uris`.",
		"   - `preToolUse` / `beforeMCPExecution` (`${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor`) automatically signs caller identity (`updated_input` HMAC signing + 30s single-use `args_sha256` ticket fallback via `POST /api/hooks/cursor-pre-tool`) and attaches `workspace_uris`; spawned headless Cursor workers authenticate directly with `Authorization: Bearer nexexec1.*` on `/mcp`.",
		"2. **Immediately share the clickable AuxPane link:**\n   - `[Open Nectere graph](sidecar://nectere/dag_runner/?view=aux)` — AuxPane distinguishes `↩ superseded` and `bypassed` tasks cleanly from active failures.",
		"2. **Surface the live standalone graph and chat URL (`dag-ctl daemon url --host cursor`):**\n   - Share `http://127.0.0.1:<port>/?token=<token>[&swarm=<swarm_id>]` alongside inline SEP-1865 MCP Apps (`ui://nectere/*`) cards (`GET /api/driver` and `GET /api/transcripts/{conv_id}` power the browser transcript viewer modal; distinguishes `↩ superseded` and `bypassed` tasks cleanly from active failures).",
		"- Start with 1 independent verifier (`nexum-verifier`, `start_parked: true`), scaling to `>=2` cross-family reviewers spanning Anthropic + Google (`default_witness_strategy: \"cross_family\"`, `default_witness_count: 2`, `1:2–4` ratio, `opus-low`/`opus-medium`/`opus-high` + `flash-next`/`pro-next`, optional `opus-max`; `model: \"auto\"`, rotate past `>10` reviews).",
		"- Start with 1 independent verifier (`nexum-verifier`, `start_parked: true`), scaling to `>=2` cross-family reviewers spanning distinct model families (`default_witness_strategy: \"cross_family\"`, `default_witness_count: 2`, enabled natively by Cursor's multi-vendor catalog via `CrossFamilyNative: true`, `1:2–4` ratio, `gemini-3-flash` + `claude-4.6-sonnet` / `claude-4.6-opus-max` across `composer`, `google`, `anthropic`, `openai` families; `model: \"auto\"`, rotate past `>10` reviews).",
		"Full 43-agent catalog and scale profiles: [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
		catalogSummary,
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

	body = RewriteForCursor(body, serverName)
	return "---\n" + strings.TrimSpace(fm) + "\n---\n\n" + strings.TrimSpace(body) + "\n"
}

// AdaptSkillRefForCursor adapts a single skills/nectere/references/*.md file for Cursor.
func AdaptSkillRefForCursor(name, raw string, agents []AgentSpec, serverName string) string {
	body := strings.ReplaceAll(raw, "\r\n", "\n")
	switch name {
	case "routing-and-cascades.md":
		return BuildCursorRoutingReference()
	case "specialist-agents-and-scale.md":
		llmCount, execCount := CountAgentKinds(agents)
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
	return strings.TrimSpace(RewriteForCursor(body, serverName)) + "\n"
}

// BuildCursorRoutingReference emits Cursor's routing-and-cascades.md reference.
func BuildCursorRoutingReference() string {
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
  goal_purpose="Design, implement and verify a scoped module change",
  planner="manual",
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
