// Package plugingen provides self-contained deterministic plugin bundle
// generation, manifest loading, token rewriting, and leak detection helpers
// for Nectere host plugin generators.
package plugingen

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

// AuthorInfo represents a structured plugin author object.
type AuthorInfo struct {
	Name  string `json:"name"`
	Email string `json:"email,omitempty"`
}

// RootPluginMeta holds normalized metadata loaded from root plugin.json and .runtime_version.
type RootPluginMeta struct {
	Author     string
	Homepage   string
	Repository string
	Version    string
}

// RawAgentJSON models the schema of agents/<slug>/agent.json.
type RawAgentJSON struct {
	Name                    string   `json:"name"`
	Description             string   `json:"description"`
	MainAgent               bool     `json:"main_agent"`
	Subagent                bool     `json:"subagent"`
	Hidden                  bool     `json:"hidden"`
	DefaultRole             string   `json:"default_role"`
	QuotaClass              string   `json:"quota_class"`
	DefaultPermissionPolicy string   `json:"default_permission_policy"`
	CapabilityTags          []string `json:"capability_tags"`
	ConfigPath              struct {
		RelativePath string `json:"relative_path"`
	} `json:"config_path"`
	CommandSpec *struct {
		Command        string            `json:"command"`
		Binary         string            `json:"binary"`
		Args           []string          `json:"args"`
		Env            map[string]string `json:"env,omitempty"`
		Protocol       string            `json:"protocol"`
		TimeoutSeconds int               `json:"timeout_seconds,omitempty"`
	} `json:"command_spec"`
}

type rawAgentFrontmatter struct {
	Name                    string   `yaml:"name"`
	Description             string   `yaml:"description"`
	Tools                   []string `yaml:"tools"`
	MainAgent               bool     `yaml:"mainAgent"`
	Subagent                bool     `yaml:"subagent"`
	Hidden                  bool     `yaml:"hidden"`
	CommandExecutionPolicy  string   `yaml:"commandExecutionPolicy"`
	InheritCustomizations   bool     `yaml:"inheritCustomizations"`
	InheritMCP              bool     `yaml:"inheritMcp"`
	DefaultRole             string   `yaml:"default_role"`
	QuotaClass              string   `yaml:"quota_class"`
	DefaultPermissionPolicy string   `yaml:"default_permission_policy"`
	CapabilityTags          []string `yaml:"capability_tags"`
	Model                   string   `yaml:"model"`
}

type rawAgentConfigYAML struct {
	AgentConfig struct {
		Model       string `yaml:"model"`
		MixinConfig struct {
			Tools []struct {
				Name string `yaml:"name"`
			} `yaml:"tools"`
			PromptSections []struct {
				Custom *struct {
					Title   string `yaml:"title"`
					Content string `yaml:"content"`
				} `yaml:"custom"`
			} `yaml:"prompt_sections"`
		} `yaml:"mixin_config"`
	} `yaml:"agent_config"`
}

// PromptSection holds an optional section heading and body text for an agent prompt.
type PromptSection struct {
	Title   string
	Content string
}

// AgentSpec describes a discovered LLM or executable agent under agents/.
type AgentSpec struct {
	Slug                    string
	Name                    string
	Description             string
	RawAgentJSON            []byte
	RawAgentMD              []byte
	Body                    string
	ConfiguredModel         string
	MainAgent               bool
	Subagent                bool
	Hidden                  bool
	CommandExecutionPolicy  string
	InheritCustomizations   bool
	InheritMCP              bool
	IsExecutable            bool
	ExecCommand             string
	ExecArgs                []string
	ExecEnv                 map[string]string
	ExecProtocol            string
	ExecTimeoutSeconds      int
	DefaultRole             string
	QuotaClass              string
	DefaultPermissionPolicy string
	CapabilityTags          []string
	Tools                   []string
	HasMutatingTool         bool
	PromptSections          []PromptSection
}

// RenderSections translates and formats each prompt section for the agent.
func (a AgentSpec) RenderSections(translate func(agentName, text string) string) []string {
	sections := make([]string, 0, len(a.PromptSections))
	for _, sec := range a.PromptSections {
		block := sec.Content
		if translate != nil {
			block = translate(a.Name, block)
		}
		block = strings.TrimSpace(block)
		if block == "" {
			continue
		}
		if sec.Title != "" {
			sections = append(sections, "## "+sec.Title+"\n\n"+block)
		} else {
			sections = append(sections, block)
		}
	}
	return sections
}

// RewriteProfile parameterizes host-specific model and tool token rewriting.
type RewriteProfile struct {
	WriteEditToolsPhrase string
	MutatingToolsPhrase  string
	EditToolPhrase       string
	EditToolPlain        string
	MiniTierPhrase       string
	ComplexTierPhrase    string
	DefaultModelFallback string
	TrivialModel         string
	StandardModel        string
	ComplexModel         string
	CriticalModel        string
	VerifierModel        string
	VerifierQuotaPhrase  string
	CompoundPairs        []string
	ExtraPostPairs       []string
}

var (
	rePublicGoogleModel = regexp.MustCompile(`\b(?:flash-lite|flash-next|pro-next|pro-high|pro-max|opus-(?:low|medium|high|max)|anthropic-3p|3p-wtu-daily|google-flash-lite|google-flash|google-pro)\b`)
	reXMLComment        = regexp.MustCompile(`(?s)[ \t]*<!--.*?-->[ \t]*\n?`)
	hostLeakPattern     = regexp.MustCompile(strings.Join([]string{
		`\b(?:flash-lite|flash-next|pro-next|pro-high|pro-max|opus-(?:low|medium|high|max)|anthropic-3p|3p-wtu-daily|google-flash-lite|google-flash|google-pro)\b`,
		`\b(?:read_file|write_file|edit_file|replace_file_content|multi_replace_file_content|write_to_file|run_command|search_web|skill_search|send_message|invoke_subagent|define_subagent|manage_subagents|ask_question|update_focus|update_steps|manage_task|call_mcp_tool|swarm_manage)\b`,
		`nectere_nectere`,
		`\.gemini/antigravity`,
		`sidecar://`,
		`\bNexum\s+v[0-9]+\.[0-9]+(?:\.[0-9]+)?\b`,
	}, `|`))
)

// LoadRootPluginMeta reads root plugin.json and .runtime_version metadata.
func LoadRootPluginMeta(repoRoot string) (RootPluginMeta, error) {
	var meta RootPluginMeta
	if raw, err := os.ReadFile(filepath.Join(repoRoot, "plugin.json")); err == nil {
		var rawMeta struct {
			Author     json.RawMessage `json:"author"`
			Homepage   string          `json:"homepage"`
			Repository json.RawMessage `json:"repository"`
			Version    string          `json:"version"`
		}
		if err := json.Unmarshal(raw, &rawMeta); err != nil {
			return meta, fmt.Errorf("parse plugin.json: %w", err)
		}
		meta.Homepage = strings.TrimSpace(rawMeta.Homepage)
		meta.Version = strings.TrimSpace(rawMeta.Version)
		if len(rawMeta.Author) > 0 {
			var s string
			if err := json.Unmarshal(rawMeta.Author, &s); err == nil {
				meta.Author = strings.TrimSpace(s)
			} else {
				var obj struct {
					Name  string `json:"name"`
					Email string `json:"email"`
				}
				if err := json.Unmarshal(rawMeta.Author, &obj); err == nil {
					if strings.TrimSpace(obj.Email) != "" {
						meta.Author = fmt.Sprintf("%s <%s>", strings.TrimSpace(obj.Name), strings.TrimSpace(obj.Email))
					} else {
						meta.Author = strings.TrimSpace(obj.Name)
					}
				}
			}
		}
		if len(rawMeta.Repository) > 0 {
			var s string
			if err := json.Unmarshal(rawMeta.Repository, &s); err == nil {
				meta.Repository = strings.TrimSpace(s)
			} else {
				var obj struct {
					URL string `json:"url"`
				}
				if err := json.Unmarshal(rawMeta.Repository, &obj); err == nil {
					meta.Repository = strings.TrimSpace(obj.URL)
				}
			}
		}
	} else if !os.IsNotExist(err) {
		return meta, fmt.Errorf("read plugin.json: %w", err)
	}
	if rv, err := os.ReadFile(filepath.Join(repoRoot, ".runtime_version")); err == nil {
		if v := strings.TrimSpace(string(rv)); v != "" {
			meta.Version = v
		}
	}
	if meta.Author == "" {
		meta.Author = "Will Beebe"
	}
	if meta.Homepage == "" {
		meta.Homepage = "https://github.com/WillBeebe/nectere"
	}
	if meta.Repository == "" {
		meta.Repository = meta.Homepage
	}
	return meta, nil
}

// ParseAuthor parses "Name <email>" or plain "Name" into AuthorInfo.
func ParseAuthor(raw string) AuthorInfo {
	s := strings.TrimSpace(raw)
	if s == "" {
		return AuthorInfo{Name: "Will Beebe"}
	}
	if lt := strings.IndexByte(s, '<'); lt >= 0 {
		if gt := strings.IndexByte(s[lt:], '>'); gt > 1 {
			name := strings.TrimSpace(s[:lt])
			email := strings.TrimSpace(s[lt+1 : lt+gt])
			if name == "" {
				name = email
			}
			return AuthorInfo{Name: name, Email: email}
		}
	}
	return AuthorInfo{Name: s}
}

// LoadAgents discovers and parses all agent definitions under <repoRoot>/agents/.
func LoadAgents(repoRoot string) ([]AgentSpec, error) {
	agentsDir := filepath.Join(repoRoot, "agents")
	entries, err := os.ReadDir(agentsDir)
	if err != nil {
		return nil, fmt.Errorf("read agents dir: %w", err)
	}
	var slugs []string
	for _, e := range entries {
		if e.IsDir() && !strings.HasPrefix(e.Name(), ".") {
			slugs = append(slugs, e.Name())
		}
	}
	slices.Sort(slugs)

	out := make([]AgentSpec, 0, len(slugs))
	for _, slug := range slugs {
		spec, err := loadSingleAgent(repoRoot, slug)
		if err != nil {
			return nil, err
		}
		out = append(out, spec)
	}
	return out, nil
}

func loadSingleAgent(repoRoot, slug string) (AgentSpec, error) {
	agentDir := filepath.Join(repoRoot, "agents", slug)
	rawJSON, jsonErr := os.ReadFile(filepath.Join(agentDir, "agent.json"))
	if jsonErr != nil {
		if !os.IsNotExist(jsonErr) {
			return AgentSpec{}, fmt.Errorf("read agents/%s/agent.json: %w", slug, jsonErr)
		}
		rawMD, mdErr := os.ReadFile(filepath.Join(agentDir, "agent.md"))
		if mdErr != nil {
			return AgentSpec{}, fmt.Errorf("read agents/%s/agent.md: %w", slug, mdErr)
		}
		fmStr, body := SplitYAMLFrontmatter(string(rawMD))
		var fm rawAgentFrontmatter
		if err := yaml.Unmarshal([]byte(fmStr), &fm); err != nil {
			return AgentSpec{}, fmt.Errorf("parse agents/%s/agent.md frontmatter: %w", slug, err)
		}
		name := strings.TrimSpace(fm.Name)
		if name == "" {
			name = slug
		}
		spec := AgentSpec{
			Slug:                    slug,
			Name:                    name,
			Description:             NormalizeSingleLine(fm.Description),
			RawAgentMD:              rawMD,
			Body:                    strings.TrimSpace(body),
			ConfiguredModel:         strings.TrimSpace(fm.Model),
			MainAgent:               fm.MainAgent,
			Subagent:                fm.Subagent,
			Hidden:                  fm.Hidden,
			CommandExecutionPolicy:  strings.ToLower(strings.TrimSpace(fm.CommandExecutionPolicy)),
			InheritCustomizations:   fm.InheritCustomizations,
			InheritMCP:              fm.InheritMCP,
			DefaultRole:             strings.TrimSpace(fm.DefaultRole),
			QuotaClass:              strings.TrimSpace(fm.QuotaClass),
			DefaultPermissionPolicy: strings.TrimSpace(fm.DefaultPermissionPolicy),
			CapabilityTags:          slices.Clone(fm.CapabilityTags),
		}
		for _, tn := range fm.Tools {
			tn = strings.TrimSpace(tn)
			if tn == "" {
				continue
			}
			spec.Tools = append(spec.Tools, tn)
			if isMutatingBuiltinTool(tn) {
				spec.HasMutatingTool = true
			}
		}
		if spec.DefaultRole == "" {
			spec.DefaultRole = inferDefaultRole(spec)
		}
		if spec.Body != "" {
			spec.PromptSections = append(spec.PromptSections, PromptSection{Content: spec.Body})
		}
		return spec, nil
	}

	var aj RawAgentJSON
	if err := json.Unmarshal(rawJSON, &aj); err != nil {
		return AgentSpec{}, fmt.Errorf("parse agents/%s/agent.json: %w", slug, err)
	}
	name := strings.TrimSpace(aj.Name)
	if name == "" {
		name = slug
	}
	spec := AgentSpec{
		Slug:                    slug,
		Name:                    name,
		Description:             NormalizeSingleLine(aj.Description),
		RawAgentJSON:            rawJSON,
		MainAgent:               aj.MainAgent,
		Subagent:                aj.Subagent,
		Hidden:                  aj.Hidden,
		DefaultRole:             strings.TrimSpace(aj.DefaultRole),
		QuotaClass:              strings.TrimSpace(aj.QuotaClass),
		DefaultPermissionPolicy: strings.TrimSpace(aj.DefaultPermissionPolicy),
		CapabilityTags:          slices.Clone(aj.CapabilityTags),
	}
	if aj.CommandSpec != nil {
		spec.IsExecutable = true
		spec.ExecCommand = firstNonEmpty(aj.CommandSpec.Command, aj.CommandSpec.Binary)
		spec.ExecArgs = slices.Clone(aj.CommandSpec.Args)
		if len(aj.CommandSpec.Env) > 0 {
			spec.ExecEnv = make(map[string]string, len(aj.CommandSpec.Env))
			for k, v := range aj.CommandSpec.Env {
				spec.ExecEnv[k] = v
			}
		}
		spec.ExecProtocol = strings.TrimSpace(aj.CommandSpec.Protocol)
		spec.ExecTimeoutSeconds = aj.CommandSpec.TimeoutSeconds
		if spec.DefaultRole == "" {
			spec.DefaultRole = inferDefaultRole(spec)
		}
		return spec, nil
	}

	cfgRel := strings.TrimSpace(aj.ConfigPath.RelativePath)
	if cfgRel == "" {
		cfgRel = "config.yaml"
	}
	if rawYAML, err := os.ReadFile(filepath.Join(agentDir, cfgRel)); err == nil {
		var cy rawAgentConfigYAML
		if err := yaml.Unmarshal(rawYAML, &cy); err != nil {
			return AgentSpec{}, fmt.Errorf("parse agents/%s/%s: %w", slug, cfgRel, err)
		}
		spec.ConfiguredModel = strings.TrimSpace(cy.AgentConfig.Model)
		for _, t := range cy.AgentConfig.MixinConfig.Tools {
			tn := strings.TrimSpace(t.Name)
			if tn == "" {
				continue
			}
			spec.Tools = append(spec.Tools, tn)
			if isMutatingBuiltinTool(tn) {
				spec.HasMutatingTool = true
			}
		}
		for _, ps := range cy.AgentConfig.MixinConfig.PromptSections {
			if ps.Custom == nil || strings.TrimSpace(ps.Custom.Content) == "" {
				continue
			}
			spec.PromptSections = append(spec.PromptSections, PromptSection{
				Title:   strings.TrimSpace(ps.Custom.Title),
				Content: strings.TrimSpace(ps.Custom.Content),
			})
		}
	}
	if len(spec.PromptSections) == 0 {
		for _, cand := range []string{
			filepath.Join(agentDir, "agent.md"),
			filepath.Join(repoRoot, "agents_portable", slug, "agent.md"),
		} {
			if rawMD, err := os.ReadFile(cand); err == nil {
				_, body := SplitYAMLFrontmatter(string(rawMD))
				if body = strings.TrimSpace(body); body != "" {
					spec.PromptSections = append(spec.PromptSections, PromptSection{Content: body})
					break
				}
			}
		}
	} else {
		// Incorporate supplemental Peer Workspace Bus section from agents_portable if present.
		if rawMD, err := os.ReadFile(filepath.Join(repoRoot, "agents_portable", slug, "agent.md")); err == nil {
			_, portableBody := SplitYAMLFrontmatter(string(rawMD))
			if extra := ExtractSupplementalPortableSections(strings.TrimSpace(portableBody), spec.RenderSections(nil)); extra != "" {
				spec.PromptSections = append(spec.PromptSections, PromptSection{Content: extra})
			}
		}
	}
	if spec.Body == "" && len(spec.PromptSections) > 0 {
		spec.Body = strings.Join(spec.RenderSections(nil), "\n\n")
	}
	if spec.DefaultRole == "" {
		spec.DefaultRole = inferDefaultRole(spec)
	}
	return spec, nil
}

// ExtractSupplementalPortableSections extracts the Peer Workspace Bus section
// from a portable agent.md when not already present in existing prompt sections.
func ExtractSupplementalPortableSections(portableBody string, existing []string) string {
	const marker = "## Peer Workspace Bus"
	idx := strings.Index(portableBody, marker)
	if idx < 0 {
		return ""
	}
	if strings.Contains(strings.Join(existing, "\n"), marker) {
		return ""
	}
	return strings.TrimSpace(portableBody[idx:])
}

// IsMutatingBuiltinTool reports whether a built-in tool name can modify files or run commands.
func IsMutatingBuiltinTool(name string) bool {
	return isMutatingBuiltinTool(name)
}

func isMutatingBuiltinTool(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "write_file", "edit_file", "run_command", "write_to_file", "replace_file_content", "multi_replace_file_content":
		return true
	default:
		return false
	}
}

func inferDefaultRole(a AgentSpec) string {
	switch {
	case a.Name == "dag-coordinator":
		return "coordinator"
	case strings.Contains(a.Name, "verifier") || strings.Contains(a.Name, "witness") ||
		a.Name == "red-team-auditor" || a.Name == "sealed-veto-councilor" ||
		a.Name == "split-verdict-mediator" || a.Name == "constitutional-invariant-guardian":
		return "verifier"
	case strings.Contains(a.Name, "healer"):
		return "healer"
	case a.Name == "brokered-verify-worker" || strings.Contains(a.Name, "verify-worker"):
		return "worker"
	case strings.Contains(a.Name, "broker") || a.Name == "capability-auction-dispatcher":
		return "broker"
	case strings.Contains(a.Name, "actuator") || a.Name == "binding-actuation-executor":
		return "actuator"
	case strings.Contains(a.Name, "pacer") || strings.Contains(a.Name, "treasurer") ||
		strings.Contains(a.Name, "sentinel") || strings.Contains(a.Name, "steering") ||
		strings.Contains(a.Name, "authority") || strings.Contains(a.Name, "custodian") ||
		strings.Contains(a.Name, "operator"):
		return "operator"
	case strings.Contains(a.Name, "planner") || a.Name == "accord-stage-architect" ||
		a.Name == "workspace-conflict-arbiter" || a.Name == "topology-dag-refactorer" ||
		a.Name == "spec-defect-renegotiator" || a.Name == "cross-repo-conductor":
		return "planner"
	default:
		return "worker"
	}
}

// AddExecAgentManifests adds all Style #3 executable agent.json files into files.
func AddExecAgentManifests(files map[string][]byte, agents []AgentSpec) {
	for _, a := range agents {
		if !a.IsExecutable || len(a.RawAgentJSON) == 0 {
			continue
		}
		files[filepath.ToSlash(filepath.Join("agents", a.Name, "agent.json"))] = NormalizeTrailingNewline(a.RawAgentJSON)
	}
}

// RewriteModelAndToolTokens rewrites Antigravity host tool names, MCP
// schema references, and model tier identifiers according to prof.
func RewriteModelAndToolTokens(text string, prof RewriteProfile) string {
	out := text
	if len(prof.CompoundPairs) >= 2 {
		out = strings.NewReplacer(prof.CompoundPairs...).Replace(out)
	}

	writeEdit := firstNonEmpty(prof.WriteEditToolsPhrase, "`Edit` / `Write`")
	mutating := firstNonEmpty(prof.MutatingToolsPhrase, "`Write`, `Edit`, `Bash`")
	editPhrase := firstNonEmpty(prof.EditToolPhrase, "`Edit`")
	editPlain := firstNonEmpty(prof.EditToolPlain, "file edits")
	trivial := firstNonEmpty(prof.TrivialModel, prof.DefaultModelFallback, "trivial")
	standard := firstNonEmpty(prof.StandardModel, prof.DefaultModelFallback, "standard")
	complexM := firstNonEmpty(prof.ComplexModel, prof.DefaultModelFallback, "complex")
	critical := firstNonEmpty(prof.CriticalModel, complexM, "critical")
	verifier := firstNonEmpty(prof.VerifierModel, "cross-family verifier")
	verifierQuota := firstNonEmpty(prof.VerifierQuotaPhrase, "cross-family verifier quota")

	phraseReplacer := strings.NewReplacer(
		// MCP schema and server identifiers
		"   - Do NOT waste a turn calling `read_file` on `~/.gemini/antigravity/mcp/nectere_nectere/*.json` schema files -- all exact tool signatures are listed below. Call `call_mcp_tool` directly in parallel with your work.",
		"   - Invoke the `nectere` MCP tools (`nex_*`) directly; do NOT search for external MCP schema files.",
		"Do NOT read `~/.gemini/antigravity/mcp/nectere_nectere/*.json` schemas -- invoke `call_mcp_tool` directly.",
		"Invoke `nex_*` MCP tools directly on the `nectere` MCP server.",
		"Do NOT waste a turn reading `~/.gemini/antigravity/mcp/nectere_nectere/*.json`.",
		"Invoke `nex_*` MCP tools directly on the `nectere` MCP server.",
		"`~/.gemini/antigravity/mcp/nectere_nectere/*.json` schema files", "MCP schema files",
		"`~/.gemini/antigravity/mcp/nectere_nectere/*.json` schemas", "MCP schema files",
		"`~/.gemini/antigravity/mcp/nectere_nectere/*.json`", "MCP schema files",
		"~/.gemini/antigravity/mcp/nectere_nectere/*.json", "MCP schema files",
		"~/.gemini/antigravity/mcp", "MCP configuration",
		"`ServerName=\"nectere_nectere\"`", "`nectere` MCP",
		"ServerName=\"nectere_nectere\"", "nectere MCP",
		"`nectere_nectere`", "`nectere`",
		"nectere_nectere", "nectere",
		"call `call_mcp_tool` directly", "invoke `nex_*` MCP tools directly",
		"Call `call_mcp_tool` directly", "Invoke `nex_*` MCP tools directly",
		"invoke `call_mcp_tool` directly", "invoke `nex_*` MCP tools directly",
		"`call_mcp_tool`", "the `nectere` MCP tools (`nex_*`)",
		"call_mcp_tool", "nectere MCP tools",

		// Built-in host tool names
		"`write_file` / `edit_file`", writeEdit,
		"`write_file`/`edit_file`", writeEdit,
		"`edit_file` / `write_file`", writeEdit,
		"`write_file`, `edit_file`, `run_command`", mutating,
		"`write_file`, `edit_file`, or `run_command`", mutating,
		"`write_file`", writeEdit,
		"`edit_file`", editPhrase,
		"`replace_file_content`", editPhrase,
		"`multi_replace_file_content`", editPhrase,
		"`write_to_file`", writeEdit,
		"`read_file`", "read-only file inspection",
		"`run_command`", "shell command execution",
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
		"read_file", "file inspection",
		"write_file", "file writing tools",
		"edit_file", editPlain,
		"replace_file_content", editPlain,
		"multi_replace_file_content", editPlain,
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

		// Host UI links
		"sidecar://nectere/dag_runner/?view=aux", "http://127.0.0.1:<port>/?token=<token>",
		"AuxPane", "browser dashboard",
		"Antigravity Hub", "browser dashboard",
		"solo Antigravity chats", "solo host chats",
		"Antigravity", "host",

		// Compound model phrases
		"`flash-lite` -> `flash-next`", "`"+trivial+"` -> `"+standard+"`",
		"`flash-next` -> `pro-next`", "`"+standard+"` -> `"+critical+"`",
		"`pro` (`pro-high`) -> `pro-max` / `pro-next`", "`"+complexM+"` -> `"+critical+"`",
		"`pro` (`pro-high`)", "`"+complexM+"`",
		"`pro` / `pro-next`", "`"+complexM+"` / `"+critical+"`",
		"`pro-max` / `pro-next`", "`"+critical+"`",
		"`flash` / `flash-next`", "`"+standard+"`",
		"`flash` / `flash-lite`", "`"+standard+"` / `"+trivial+"`",
		"`flash-next` (`flash` Op A spillover; `flash-lite` eligible)", "`"+standard+"` (`"+trivial+"` eligible for trivial reads)",
		"(`pro`)", "(`"+complexM+"`)",
		"(`flash`)", "(`"+standard+"`)",
		"`pro`", "`"+complexM+"`",
	)
	out = phraseReplacer.Replace(out)

	out = rePublicGoogleModel.ReplaceAllStringFunc(out, func(tok string) string {
		switch tok {
		case "flash-lite", "google-flash-lite":
			return trivial
		case "flash-next", "google-flash":
			return standard
		case "pro-high", "google-pro":
			return complexM
		case "pro-next", "pro-max":
			return critical
		case "opus-low", "opus-medium", "opus-high", "opus-max":
			return verifier
		case "anthropic-3p", "3p-wtu-daily":
			return verifierQuota
		default:
			return tok
		}
	})

	if len(prof.ExtraPostPairs) >= 2 {
		out = strings.NewReplacer(prof.ExtraPostPairs...).Replace(out)
	}
	return out
}

// FindHostLeaks scans text for leaked Antigravity model tokens,
// built-in tool names, or extra forbidden regex matches.
func FindHostLeaks(text string, extra ...*regexp.Regexp) []string {
	matches := hostLeakPattern.FindAllString(text, -1)
	for _, re := range extra {
		if re == nil {
			continue
		}
		matches = append(matches, re.FindAllString(text, -1)...)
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

func buildExpectedTree(files map[string][]byte) (expectedFiles, expectedDirs map[string]bool) {
	expectedFiles = make(map[string]bool, len(files))
	expectedDirs = make(map[string]bool)
	for rel := range files {
		norm := strings.TrimPrefix(path.Clean(filepath.ToSlash(rel)), "./")
		expectedFiles[norm] = true
		for dir := path.Dir(norm); dir != "." && dir != "" && dir != "/"; dir = path.Dir(dir) {
			expectedDirs[dir] = true
		}
	}
	return expectedFiles, expectedDirs
}

func normalizeManagedDirs(managedDirs []string) []string {
	var out []string
	seen := make(map[string]bool, len(managedDirs))
	for _, d := range managedDirs {
		norm := strings.Trim(path.Clean(filepath.ToSlash(strings.TrimSpace(d))), "/")
		if norm == "" || norm == "." || seen[norm] {
			continue
		}
		seen[norm] = true
		out = append(out, norm)
	}
	slices.Sort(out)
	return out
}

// WriteDir writes files deterministically under outDir and prunes stale entries
// inside managedDirs.
func WriteDir(outDir string, files map[string][]byte, managedDirs []string) error {
	keys := sortedKeys(files)
	expectedFiles, expectedDirs := buildExpectedTree(files)

	for _, rel := range keys {
		target := filepath.Join(outDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return fmt.Errorf("mkdir %s: %w", filepath.Dir(target), err)
		}
		if info, err := os.Lstat(target); err == nil && (info.IsDir() || info.Mode()&os.ModeSymlink != 0) {
			if rmErr := os.RemoveAll(target); rmErr != nil {
				return fmt.Errorf("remove conflicting %s: %w", target, rmErr)
			}
		}
		if existing, err := os.ReadFile(target); err == nil && bytes.Equal(existing, files[rel]) {
			continue
		}
		if err := os.WriteFile(target, files[rel], 0o644); err != nil {
			return fmt.Errorf("write %s: %w", target, err)
		}
	}

	var pruneManaged func(relDir string) error
	pruneManaged = func(relDir string) error {
		absDir := filepath.Join(outDir, filepath.FromSlash(relDir))
		entries, err := os.ReadDir(absDir)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return fmt.Errorf("read %s: %w", relDir, err)
		}
		for _, e := range entries {
			childRel := relDir + "/" + e.Name()
			childAbs := filepath.Join(absDir, e.Name())
			if e.IsDir() {
				if !expectedDirs[childRel] {
					if rmErr := os.RemoveAll(childAbs); rmErr != nil {
						return fmt.Errorf("remove stale dir %s: %w", childRel, rmErr)
					}
					continue
				}
				if err := pruneManaged(childRel); err != nil {
					return err
				}
			} else if !expectedFiles[childRel] {
				if rmErr := os.Remove(childAbs); rmErr != nil {
					return fmt.Errorf("remove stale %s: %w", childRel, rmErr)
				}
			}
		}
		return nil
	}

	for _, dir := range normalizeManagedDirs(managedDirs) {
		if !expectedDirs[dir] {
			absDir := filepath.Join(outDir, filepath.FromSlash(dir))
			if err := os.RemoveAll(absDir); err != nil {
				return fmt.Errorf("remove stale managed dir %s: %w", dir, err)
			}
			continue
		}
		if err := pruneManaged(dir); err != nil {
			return err
		}
	}
	return nil
}

// CheckDir verifies outDir matches files byte-for-byte with no stale entries in managedDirs.
func CheckDir(outDir string, files map[string][]byte, managedDirs []string) error {
	var diffs []string
	expectedFiles, expectedDirs := buildExpectedTree(files)

	for _, rel := range sortedKeys(files) {
		target := filepath.Join(outDir, filepath.FromSlash(rel))
		got, err := os.ReadFile(target)
		if err != nil {
			diffs = append(diffs, fmt.Sprintf("missing %s (%v)", rel, err))
			continue
		}
		if !bytes.Equal(got, files[rel]) {
			gotSum := sha256.Sum256(got)
			wantSum := sha256.Sum256(files[rel])
			diffs = append(diffs, fmt.Sprintf("drift %s (got=%x want=%x)", rel, gotSum[:6], wantSum[:6]))
		}
	}

	var checkManaged func(relDir string)
	checkManaged = func(relDir string) {
		absDir := filepath.Join(outDir, filepath.FromSlash(relDir))
		entries, err := os.ReadDir(absDir)
		if err != nil {
			if !os.IsNotExist(err) {
				diffs = append(diffs, fmt.Sprintf("read %s (%v)", relDir, err))
			}
			return
		}
		for _, e := range entries {
			childRel := relDir + "/" + e.Name()
			if e.IsDir() {
				if !expectedDirs[childRel] {
					diffs = append(diffs, fmt.Sprintf("stale %s", childRel))
					continue
				}
				checkManaged(childRel)
			} else if !expectedFiles[childRel] {
				diffs = append(diffs, fmt.Sprintf("stale %s", childRel))
			}
		}
	}

	for _, dir := range normalizeManagedDirs(managedDirs) {
		if !expectedDirs[dir] {
			if _, err := os.Stat(filepath.Join(outDir, filepath.FromSlash(dir))); err == nil {
				diffs = append(diffs, fmt.Sprintf("stale dir %s", dir))
			}
			continue
		}
		checkManaged(dir)
	}

	if len(diffs) > 0 {
		return fmt.Errorf("bundle %s out of sync:\n  - %s", outDir, strings.Join(diffs, "\n  - "))
	}
	return nil
}

// SplitYAMLFrontmatter splits leading --- YAML frontmatter from markdown body.
func SplitYAMLFrontmatter(raw string) (string, string) {
	norm := strings.ReplaceAll(raw, "\r\n", "\n")
	if !strings.HasPrefix(norm, "---\n") {
		return "", raw
	}
	parts := strings.SplitN(norm, "---\n", 3)
	if len(parts) < 3 {
		return "", raw
	}
	return parts[1], parts[2]
}

// MarshalCanonicalJSON encodes v as 2-space-indented JSON without HTML escaping.
func MarshalCanonicalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// NormalizeTrailingNewline trims trailing CR/LF and appends a single LF.
func NormalizeTrailingNewline(raw []byte) []byte {
	trimmed := bytes.TrimRight(raw, "\r\n")
	out := make([]byte, len(trimmed)+1)
	copy(out, trimmed)
	out[len(trimmed)] = '\n'
	return out
}

// NormalizeSingleLine collapses whitespace into single spaces.
func NormalizeSingleLine(s string) string {
	return strings.Join(strings.Fields(strings.TrimSpace(s)), " ")
}

// ResolveMetaAndVersion loads root plugin.json / .runtime_version metadata and
// resolves the effective version (preferring versionOverride when non-empty).
func ResolveMetaAndVersion(repoRoot, versionOverride string) (RootPluginMeta, string, error) {
	meta, err := LoadRootPluginMeta(repoRoot)
	if err != nil {
		return RootPluginMeta{}, "", err
	}
	version := strings.TrimSpace(versionOverride)
	if version == "" {
		version = meta.Version
	}
	if version == "" {
		return RootPluginMeta{}, "", errors.New("missing plugin version in .runtime_version and plugin.json")
	}
	return meta, version, nil
}

// CountAgentKinds counts LLM agents vs Style #3 executable agents.
func CountAgentKinds(agents []AgentSpec) (llmCount, execCount int) {
	for _, a := range agents {
		if a.IsExecutable {
			execCount++
		} else {
			llmCount++
		}
	}
	return llmCount, execCount
}

// SanitizeSVGComments strips XML comments from raw SVG bytes and trims outer whitespace.
func SanitizeSVGComments(raw []byte) []byte {
	return bytes.TrimSpace(reXMLComment.ReplaceAll(raw, nil))
}

// AddAdaptedSkillReferences reads every *.md file under
// <repoRoot>/skills/nectere/references/, transforms its content via adapt, and
// writes it into files under skills/nectere/references/<name>.
func AddAdaptedSkillReferences(repoRoot string, files map[string][]byte, adapt func(name, raw string) string) error {
	refDir := filepath.Join(repoRoot, "skills", "nectere", "references")
	entries, err := os.ReadDir(refDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read skills/nectere/references: %w", err)
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".md") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(refDir, e.Name()))
		if err != nil {
			return fmt.Errorf("read skills/nectere/references/%s: %w", e.Name(), err)
		}
		adapted := string(raw)
		if adapt != nil {
			adapted = adapt(e.Name(), adapted)
		}
		files[filepath.ToSlash(filepath.Join("skills", "nectere", "references", e.Name()))] = []byte(adapted)
	}
	return nil
}

// AddTreeFiles walks srcRoot deterministically and copies every regular file
// into dst under dstPrefix/<rel>. Missing srcRoot is ignored cleanly.
func AddTreeFiles(dst map[string][]byte, srcRoot, dstPrefix string) error {
	if _, err := os.Stat(srcRoot); os.IsNotExist(err) {
		return nil
	}
	return filepath.WalkDir(srcRoot, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if strings.HasPrefix(d.Name(), ".") {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasPrefix(d.Name(), ".") {
			return nil
		}
		rel, err := filepath.Rel(srcRoot, p)
		if err != nil {
			return err
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		dst[filepath.ToSlash(filepath.Join(dstPrefix, rel))] = raw
		return nil
	})
}

// RenderMarkdownFrontmatter encodes frontmatter as 2-space-indented YAML
// delimited by --- lines followed by trimmed body and a single trailing newline.
func RenderMarkdownFrontmatter(frontmatter any, body string) ([]byte, error) {
	var fmBuf bytes.Buffer
	enc := yaml.NewEncoder(&fmBuf)
	enc.SetIndent(2)
	if err := enc.Encode(frontmatter); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	var out bytes.Buffer
	out.WriteString("---\n")
	out.Write(bytes.TrimRight(fmBuf.Bytes(), "\n"))
	out.WriteString("\n---\n\n")
	out.WriteString(strings.TrimSpace(body))
	out.WriteByte('\n')
	return out.Bytes(), nil
}

// SyncBundleDir either checks outDir against files (when check is true) or
// writes files and prunes stale managed entries (when check is false).
func SyncBundleDir(outDir string, files map[string][]byte, managedDirs []string, check bool) error {
	if check {
		return CheckDir(outDir, files, managedDirs)
	}
	return WriteDir(outDir, files, managedDirs)
}

// SortedKeys returns the sorted keys of a generated file map.
func SortedKeys(m map[string][]byte) []string {
	return sortedKeys(m)
}

// FirstNonEmpty returns the first trimmed non-empty string in vals.
func FirstNonEmpty(vals ...string) string {
	return firstNonEmpty(vals...)
}

// FormatTOMLBasicString encodes s as a double-quoted single-line TOML basic string.
func FormatTOMLBasicString(s string) string {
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

// FormatTOMLMultilineBasicString encodes s as a triple-quoted TOML multiline basic string.
func FormatTOMLMultilineBasicString(s string) string {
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

func sortedKeys(m map[string][]byte) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}
