package main

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/WillBeebe/nectere/internal/swarm/modelprofile"
	"gopkg.in/yaml.v3"
)

var rePublicModelAlias = regexp.MustCompile(`\b(?:flash-lite|flash-next|pro-next|pro-high|pro-max|opus-(?:low|medium|high|max)|anthropic-3p|google-flash-lite|google-flash|google-pro)\b`)

// generateAntigravity renders a clean Antigravity plugin bundle from the
// canonical repository manifests, optionally rewriting MCP references per
// profile.
func generateAntigravity(repoRoot, version string, agents []canonicalAgent, profile modelprofile.Profile) (map[string][]byte, error) {
	files := make(map[string][]byte, 64+len(agents))

	for _, name := range []string{"plugin.json", "mcp_config.json", "hooks.json", "README.md"} {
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

	for _, dir := range []string{"rules", "skills", "pipelines"} {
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

	llmCount, execCount := countAgentKinds(agents)
	pm := codexPluginManifest{
		Name:         "codex-nectere",
		DisplayName:  "Nectere",
		Version:      version,
		Category:     "agents",
		Author:       meta.Author,
		Homepage:     meta.Homepage,
		Repository:   meta.Repository,
		Description:  fmt.Sprintf("Nectere v%s for OpenAI Codex — interactive Nexum v3.1.0 multi-agent Swarm orchestration (%d LLM subagent TOMLs + %d zero-token Style #3 exec manifests = %d shipped agents).", version, llmCount, execCount, len(agents)),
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
					"/nectere — launch an interactive Nexum v3.1.0 Swarm with separated workers and independent verifiers",
					"Inspect active Nexum Swarms, Two-Plane Board deltas, and browser transcript/proof dashboards",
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

type cursorPluginManifest struct {
	Name        string   `json:"name"`
	DisplayName string   `json:"displayName"`
	Target      string   `json:"target"`
	Version     string   `json:"version"`
	Author      string   `json:"author"`
	Homepage    string   `json:"homepage"`
	Repository  string   `json:"repository"`
	Description string   `json:"description"`
	MCPConfig   string   `json:"mcpConfig"`
	RulesDir    string   `json:"rulesDir"`
	AgentsDir   string   `json:"agentsDir"`
	ExecAgents  []string `json:"execAgents"`
}

// generateCursor renders a clean Cursor rules + MCP + agents bundle.
func generateCursor(repoRoot, version string, meta rootPluginMeta, agents []canonicalAgent, profile modelprofile.Profile) (map[string][]byte, error) {
	files := make(map[string][]byte, 8+len(agents))

	llmCount, execCount := countAgentKinds(agents)
	var execSlugs []string
	for _, a := range agents {
		if a.IsExecutable {
			execSlugs = append(execSlugs, a.Slug)
		}
	}

	manifest := cursorPluginManifest{
		Name:        "cursor-nectere",
		DisplayName: "Nectere",
		Target:      TargetCursor,
		Version:     version,
		Author:      meta.Author,
		Homepage:    meta.Homepage,
		Repository:  meta.Repository,
		Description: fmt.Sprintf("Nectere v%s for Cursor — interactive Nexum v3.1.0 multi-agent Swarm orchestration (%d LLM agent specs + %d zero-token Style #3 exec manifests).", version, llmCount, execCount),
		MCPConfig:   ".cursor/mcp.json",
		RulesDir:    ".cursor/rules",
		AgentsDir:   ".cursor/agents",
		ExecAgents:  execSlugs,
	}
	var err error
	if files["plugin.json"], err = marshalCanonicalJSON(manifest); err != nil {
		return nil, err
	}

	serverName := firstNonEmpty(profile.MCPServerName, "nectere")
	mcpCfg := hostMCPConfig{
		MCPServers: map[string]hostMCPServer{
			serverName: {
				Command: "${workspaceFolder}/bin/nectere-mcp",
				Args:    []string{},
				Env: map[string]string{
					"NECTERE_AUTO_DAEMON": "1",
					"NECTERE_HOST":        "cursor",
				},
			},
		},
	}
	if files[".cursor/mcp.json"], err = marshalCanonicalJSON(mcpCfg); err != nil {
		return nil, err
	}

	if rawRule, err := os.ReadFile(filepath.Join(repoRoot, "rules", "nectere-routing.md")); err == nil {
		files[".cursor/rules/nectere-routing.mdc"] = []byte(convertRuleToCursorMDC(string(rawRule), false))
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("read rules/nectere-routing.md: %w", err)
	}

	if rawSkill, err := os.ReadFile(filepath.Join(repoRoot, "skills", "nectere", "SKILL.md")); err == nil {
		files[".cursor/rules/nectere-playbook.mdc"] = []byte(convertRuleToCursorMDC(rewriteForGenericHost(string(rawSkill), "cursor"), false))
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("read skills/nectere/SKILL.md: %w", err)
	}

	for _, a := range agents {
		if a.IsExecutable {
			files[filepath.ToSlash(filepath.Join("agents", a.Slug, "agent.json"))] = normalizeTrailingNewline(a.RawAgentJSON)
			continue
		}
		rendered := rewriteForGenericHost(string(a.RawAgentMD), "cursor")
		if serverName != "nectere" {
			rendered = strings.ReplaceAll(rendered, "`nectere`", "`"+serverName+"`")
		}
		files[filepath.ToSlash(filepath.Join(".cursor", "agents", a.Slug+".md"))] = normalizeTrailingNewline([]byte(rendered))
	}

	return files, nil
}

func convertRuleToCursorMDC(raw string, alwaysApply bool) string {
	fmStr, body := splitYAMLFrontmatter(raw)
	var fm struct {
		Description string `yaml:"description"`
	}
	_ = yaml.Unmarshal([]byte(fmStr), &fm)
	desc := normalizeSingleLine(fm.Description)
	if desc == "" {
		desc = "Nectere multi-agent swarm orchestration guidance."
	}
	var b strings.Builder
	b.WriteString("---\n")
	fmt.Fprintf(&b, "description: %q\n", desc)
	fmt.Fprintf(&b, "alwaysApply: %t\n", alwaysApply)
	b.WriteString("---\n\n")
	b.WriteString(strings.TrimSpace(body))
	b.WriteByte('\n')
	return b.String()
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
