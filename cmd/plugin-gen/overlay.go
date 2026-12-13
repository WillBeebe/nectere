package main

import (
	"bytes"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/internal/swarm/modelprofile"
	"gopkg.in/yaml.v3"
)

type legacyAgentManifest struct {
	Name        string                `json:"name"`
	Description string                `json:"description"`
	MainAgent   bool                  `json:"main_agent"`
	Subagent    bool                  `json:"subagent"`
	Hidden      bool                  `json:"hidden,omitempty"`
	ConfigPath  legacyAgentConfigPath `json:"configPath"`
}

type legacyAgentConfigPath struct {
	RelativePathToConfig string `json:"relativePathToConfig"`
}

type legacyAgentConfigYAML struct {
	AgentConfig legacyAgentConfigBody `yaml:"agent_config"`
}

type legacyAgentConfigBody struct {
	Model                  string                        `yaml:"model"`
	MixinConfig            legacyMixinConfig             `yaml:"mixin_config"`
	CustomizationDiscovery legacyCustomizationDiscovery  `yaml:"customization_discovery"`
	CascadeConfig          *legacyCascadeConfig          `yaml:"cascade_config,omitempty"`
}

type legacyMixinConfig struct {
	PromptSections      []legacyPromptSection `yaml:"prompt_sections"`
	Tools               []legacyBuiltinRef    `yaml:"tools"`
	PostInvocationHooks []legacyBuiltinRef    `yaml:"post_invocation_hooks"`
	StopHooks           []legacyBuiltinRef    `yaml:"stop_hooks,omitempty"`
}

type legacyPromptSection struct {
	BuiltinName string              `yaml:"builtin_name,omitempty"`
	Custom      *legacyCustomPrompt `yaml:"custom,omitempty"`
}

type legacyCustomPrompt struct {
	Title   string `yaml:"title"`
	Content string `yaml:"content"`
}

type legacyBuiltinRef struct {
	Name    string `yaml:"name"`
	Builtin bool   `yaml:"builtin"`
}

type legacyCustomizationDiscovery struct {
	Skills legacyInheritFlag `yaml:"skills"`
	Rules  legacyInheritFlag `yaml:"rules"`
	Agents legacyInheritFlag `yaml:"agents"`
	MCP    legacyInheritFlag `yaml:"mcp"`
}

type legacyInheritFlag struct {
	InheritUser bool `yaml:"inherit_user"`
}

type legacyCascadeConfig struct {
	PlannerConfig legacyPlannerConfig `yaml:"planner_config"`
}

type legacyPlannerConfig struct {
	ToolConfig legacyToolConfig `yaml:"tool_config"`
}

type legacyToolConfig struct {
	RunCommand legacyRunCommandConfig `yaml:"run_command"`
}

type legacyRunCommandConfig struct {
	AutoCommandConfig legacyAutoCommandConfig `yaml:"auto_command_config"`
}

type legacyAutoCommandConfig struct {
	AutoExecutionPolicy string `yaml:"auto_execution_policy"`
}

// generateOverlay renders legacy agents/<slug>/{agent.json,config.yaml} for
// canonical LLM agents (from agents/<slug>/agent.md) and copies Style #3
// executable agent.json manifests, applying ModelProfile overlay fields
// (mcp_server_name, mcp_schema_dir, prompt_mixins, extra_builtin_tools,
// tier_defaults, agent_model_overrides).
func generateOverlay(agents []canonicalAgent, profile modelprofile.Profile) (map[string][]byte, error) {
	files := make(map[string][]byte, len(agents)*2)
	for _, a := range agents {
		if a.IsExecutable {
			rel := filepath.ToSlash(filepath.Join(a.Slug, "agent.json"))
			files[rel] = normalizeTrailingNewline(a.RawAgentJSON)
			continue
		}

		manifest := legacyAgentManifest{
			Name:        a.Name,
			Description: rewriteOverlayText(a.Description, profile),
			MainAgent:   a.MainAgent,
			Subagent:    a.Subagent,
			Hidden:      a.Hidden,
			ConfigPath: legacyAgentConfigPath{
				RelativePathToConfig: "config.yaml",
			},
		}
		manifestBytes, err := marshalCanonicalJSON(manifest)
		if err != nil {
			return nil, fmt.Errorf("marshal overlay agent.json for %s: %w", a.Slug, err)
		}
		files[filepath.ToSlash(filepath.Join(a.Slug, "agent.json"))] = manifestBytes

		cfgYAML, err := renderOverlayConfigYAML(a, profile)
		if err != nil {
			return nil, fmt.Errorf("render overlay config.yaml for %s: %w", a.Slug, err)
		}
		files[filepath.ToSlash(filepath.Join(a.Slug, "config.yaml"))] = cfgYAML
	}
	return files, nil
}

func renderOverlayConfigYAML(a canonicalAgent, profile modelprofile.Profile) ([]byte, error) {
	title, content := extractMarkdownHeading(a.Body, a.Name)
	content = rewriteOverlayText(content, profile)
	if !strings.HasSuffix(content, "\n") {
		content += "\n"
	}

	var sections []legacyPromptSection
	for _, mixin := range selectOverlayPreambleMixins(a, profile.PromptMixins) {
		sections = append(sections, legacyPromptSection{BuiltinName: mixin})
	}
	sections = append(sections, legacyPromptSection{
		Custom: &legacyCustomPrompt{
			Title:   title,
			Content: content,
		},
	})
	for _, post := range standardPostPromptSections(a) {
		sections = append(sections, legacyPromptSection{BuiltinName: post})
	}

	tools := buildOverlayTools(a, profile)
	postHooks := []legacyBuiltinRef{
		{Name: "terminal_step_check", Builtin: true},
		{Name: "max_generator_invocations_check", Builtin: true},
		{Name: "empty_output_continuation_check", Builtin: true},
		{Name: "force_invocation", Builtin: true},
	}

	var stopHooks []legacyBuiltinRef
	if a.CommandExecutionPolicy != "" || slices.Contains(a.Tools, "invoke_subagent") {
		stopHooks = []legacyBuiltinRef{
			{Name: "goal_stop", Builtin: true},
			{Name: "idle_subagent_guard", Builtin: true},
		}
	}

	cfg := legacyAgentConfigYAML{
		AgentConfig: legacyAgentConfigBody{
			Model: resolveOverlayModel(a, profile),
			MixinConfig: legacyMixinConfig{
				PromptSections:      sections,
				Tools:               tools,
				PostInvocationHooks: postHooks,
				StopHooks:           stopHooks,
			},
			CustomizationDiscovery: legacyCustomizationDiscovery{
				Skills: legacyInheritFlag{InheritUser: a.InheritCustomizations},
				Rules:  legacyInheritFlag{InheritUser: true},
				Agents: legacyInheritFlag{InheritUser: a.InheritCustomizations},
				MCP:    legacyInheritFlag{InheritUser: a.InheritMCP},
			},
		},
	}

	if policy := mapCommandExecutionPolicy(a.CommandExecutionPolicy); policy != "" {
		cfg.AgentConfig.CascadeConfig = &legacyCascadeConfig{
			PlannerConfig: legacyPlannerConfig{
				ToolConfig: legacyToolConfig{
					RunCommand: legacyRunCommandConfig{
						AutoCommandConfig: legacyAutoCommandConfig{
							AutoExecutionPolicy: policy,
						},
					},
				},
			},
		}
	}

	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(&cfg); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	return normalizeTrailingNewline(buf.Bytes()), nil
}

func resolveOverlayModel(a canonicalAgent, profile modelprofile.Profile) string {
	if override, ok := lookupCaseInsensitive(profile.AgentModelOverrides, a.Slug); ok {
		return resolveProfileModelCode(override, profile)
	}
	if override, ok := lookupCaseInsensitive(profile.AgentModelOverrides, a.Name); ok {
		return resolveProfileModelCode(override, profile)
	}
	tier := inferAgentTier(a)
	if tierModel := profile.ModelForTier(tier); tierModel != "" {
		return resolveProfileModelCode(tierModel, profile)
	}
	if fallback := profile.ModelForTier("standard"); fallback != "" {
		return resolveProfileModelCode(fallback, profile)
	}
	if fallback := profile.ModelForTier("complex"); fallback != "" {
		return resolveProfileModelCode(fallback, profile)
	}
	return "flash"
}

func resolveProfileModelCode(ref string, profile modelprofile.Profile) string {
	trimmed := strings.TrimSpace(ref)
	if trimmed == "" {
		return ""
	}
	if spec, ok := profile.FindModel(trimmed); ok && strings.TrimSpace(spec.Code) != "" {
		return strings.TrimSpace(spec.Code)
	}
	return trimmed
}

func lookupCaseInsensitive(m map[string]string, key string) (string, bool) {
	if len(m) == 0 {
		return "", false
	}
	if v, ok := m[key]; ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v), true
	}
	for k, v := range m {
		if strings.EqualFold(strings.TrimSpace(k), key) && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v), true
		}
	}
	return "", false
}

func selectOverlayPreambleMixins(a canonicalAgent, mixins []string) []string {
	if len(mixins) == 0 {
		return nil
	}
	if a.MainAgent && a.InheritCustomizations {
		return slices.Clone(mixins)
	}
	if a.MainAgent {
		n := min(2, len(mixins))
		return slices.Clone(mixins[:n])
	}
	return slices.Clone(mixins[:1])
}

func standardPostPromptSections(a canonicalAgent) []string {
	out := []string{"user_rules"}
	if a.MainAgent && a.InheritCustomizations {
		out = append(out, "conversation_transcript")
	}
	if a.InheritMCP {
		out = append(out, "mcp_servers")
	}
	if a.InheritCustomizations {
		out = append(out, "skills")
	}
	if slices.Contains(a.Tools, "invoke_subagent") {
		out = append(out, "subagents")
	}
	out = append(out, "messaging")
	if a.MainAgent && a.InheritCustomizations {
		out = append(out, "artifacts")
	}
	out = append(out, "guidelines", "communication_style")
	return out
}

func buildOverlayTools(a canonicalAgent, profile modelprofile.Profile) []legacyBuiltinRef {
	seen := make(map[string]bool, len(a.Tools)+len(profile.ExtraBuiltinTools))
	out := make([]legacyBuiltinRef, 0, len(a.Tools)+len(profile.ExtraBuiltinTools))
	addTool := func(name string) {
		n := strings.TrimSpace(name)
		if n == "" || seen[n] {
			return
		}
		seen[n] = true
		out = append(out, legacyBuiltinRef{Name: n, Builtin: true})
	}

	for _, t := range a.Tools {
		addTool(t)
	}
	if a.MainAgent {
		for _, extra := range profile.ExtraBuiltinTools {
			addTool(extra)
		}
	}
	return out
}

func mapCommandExecutionPolicy(policy string) string {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "eager":
		return "CASCADE_COMMANDS_AUTO_EXECUTION_EAGER"
	case "sandbox":
		return "CASCADE_COMMANDS_AUTO_EXECUTION_PROCEED_IN_SANDBOX"
	case "auto":
		return "CASCADE_COMMANDS_AUTO_EXECUTION_AUTO"
	case "off":
		return "CASCADE_COMMANDS_AUTO_EXECUTION_OFF"
	default:
		return ""
	}
}

func extractMarkdownHeading(body, fallbackTitle string) (string, string) {
	norm := strings.ReplaceAll(strings.TrimSpace(body), "\r\n", "\n")
	if norm == "" {
		return fallbackTitle, ""
	}
	lines := strings.Split(norm, "\n")
	first := strings.TrimSpace(lines[0])
	if title, ok := strings.CutPrefix(first, "# "); ok && strings.TrimSpace(title) != "" {
		rest := strings.TrimSpace(strings.Join(lines[1:], "\n"))
		return strings.TrimSpace(title), rest
	}
	return fallbackTitle, norm
}

func rewriteOverlayText(text string, profile modelprofile.Profile) string {
	schemaDir := strings.TrimSpace(profile.MCPSchemaDir)
	mcpServer := strings.TrimSpace(profile.MCPServerName)
	hostBrand := strings.TrimSpace(profile.HostBrand)

	var pairs []string
	if schemaDir != "" {
		trimmed := strings.TrimSuffix(strings.TrimRight(schemaDir, "/"), "/*.json")
		pairs = append(pairs,
			"~/.gemini/antigravity/mcp/nectere_nectere", trimmed,
			"~/.gemini/antigravity/mcp", filepath.ToSlash(filepath.Dir(trimmed)),
		)
	} else if hostBrand != "" {
		targetServer := mcpServer
		if targetServer == "" {
			targetServer = "nectere_nectere"
		}
		pairs = append(pairs,
			"~/.gemini/antigravity/mcp/nectere_nectere", "~/.gemini/"+hostBrand+"/mcp/"+targetServer,
			"~/.gemini/antigravity/mcp", "~/.gemini/"+hostBrand+"/mcp",
		)
	} else if mcpServer != "" && mcpServer != "nectere_nectere" {
		pairs = append(pairs,
			"~/.gemini/antigravity/mcp/nectere_nectere", "~/.gemini/antigravity/mcp/"+mcpServer,
		)
	}

	if mcpServer != "" && mcpServer != "nectere_nectere" {
		pairs = append(pairs, "nectere_nectere", mcpServer)
	}
	if len(pairs) == 0 {
		return text
	}
	return strings.NewReplacer(pairs...).Replace(text)
}
