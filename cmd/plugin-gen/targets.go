package main

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/WillBeebe/nectere/v2/cmd/internal/plugingen"
	"github.com/WillBeebe/nectere/v2/cmd/plugin-gen/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

var rePublicModelAlias = regexp.MustCompile(`\b(?:claude-[0-9.]+-opus-(?:low|medium|high|max)|flash-lite|flash-next|pro-next|pro-high|pro-max|opus-(?:low|medium|high|max)|anthropic-3p|google-flash-lite|google-flash|google-pro)\b`)

type (
	cursorPluginManifest   = plugingen.CursorPluginManifest
	hostMCPConfig          = plugingen.CursorMCPConfig
	cursorHooksConfig      = plugingen.CursorHooksConfig
	cursorAgentFrontmatter = plugingen.CursorAgentFrontmatter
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

// generateCodex renders the Codex Agent Plugins 1.0.0 bundle.
func generateCodex(repoRoot, version string, meta rootPluginMeta, agents []canonicalAgent, profile modelprofile.Profile) (map[string][]byte, error) {
	rawSkill, err := os.ReadFile(filepath.Join(repoRoot, "skills", "nectere", "SKILL.md"))
	if err != nil {
		return nil, fmt.Errorf("read skills/nectere/SKILL.md: %w", err)
	}

	meta.Version = version
	files, err := plugingen.CodexManifests(meta)
	if err != nil {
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

// generateCursor renders the full Cursor plugin bundle via the shared
// plugingen.GenerateCursorBundle helper while honoring ModelProfile overrides.
func generateCursor(repoRoot, version string, meta rootPluginMeta, agents []canonicalAgent, profile modelprofile.Profile) (map[string][]byte, error) {
	serverName := cursorMCPServerName(profile)
	return plugingen.GenerateCursorBundle(repoRoot, version, meta, agents, serverName, func(a plugingen.AgentSpec) string {
		return cursorModelForAgent(a, profile)
	})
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
	res, err := decisions.PluginGenSandbox(decisions.PluginGenSandboxInput{HasMutatingTool: a.HasMutatingTool})
	if err != nil {
		return "read-only"
	}
	return res.Sandbox
}

func buildCodexAgentsMarkdown(version string, agents []canonicalAgent, profile modelprofile.Profile) string {
	llmCount, execCount := plugingen.CountAgentKinds(agents)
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
	fmt.Fprintf(&b, "name = %s\n", plugingen.FormatTOMLBasicString(a.Name))
	fmt.Fprintf(&b, "description = %s\n", plugingen.FormatTOMLBasicString(rewriteForGenericHost(a.Description, "codex")))
	fmt.Fprintf(&b, "model_reasoning_effort = %s\n", plugingen.FormatTOMLBasicString(codexEffortForAgent(a, profile)))
	fmt.Fprintf(&b, "sandbox_mode = %s\n", plugingen.FormatTOMLBasicString(codexSandboxForAgent(a)))
	fmt.Fprintf(&b, "developer_instructions = %s\n", plugingen.FormatTOMLMultilineBasicString(rewriteForGenericHost(a.Body, "codex")))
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
