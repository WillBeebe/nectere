// Command codex-gen deterministically generates the Agent Plugins 1.0.0 Codex
// plugin bundle under codex/ from the shipped Nectere manifests in agents/,
// agents_portable/, skills/nectere/SKILL.md, plugin.json, and .runtime_version.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/profiletext"
	"gopkg.in/yaml.v3"
)

type options struct {
	RepoRoot string
	OutDir   string
	Version  string
	Check    bool
}

type rawAgentJSON struct {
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
		RelativePath string `json:"relativePathToConfig"`
	} `json:"configPath"`
	CommandSpec *struct {
		Command        string            `json:"command"`
		Binary         string            `json:"binary"`
		Args           []string          `json:"args"`
		Env            map[string]string `json:"env"`
		Protocol       string            `json:"protocol"`
		TimeoutSeconds int               `json:"timeout_seconds"`
	} `json:"command_spec"`
}

type rawAgentConfigYAML struct {
	AgentConfig struct {
		Model       string `yaml:"model"`
		MixinConfig struct {
			PromptSections []struct {
				BuiltinName string `yaml:"builtin_name"`
				Custom      *struct {
					Title   string `yaml:"title"`
					Content string `yaml:"content"`
				} `yaml:"custom"`
			} `yaml:"prompt_sections"`
			Tools []struct {
				Name         string `yaml:"name"`
				Builtin      bool   `yaml:"builtin"`
				ProviderName string `yaml:"provider_name"`
			} `yaml:"tools"`
		} `yaml:"mixin_config"`
	} `yaml:"agent_config"`
}

type rawPortableFrontmatter struct {
	Name        string   `yaml:"name"`
	Description string   `yaml:"description"`
	Tools       []string `yaml:"tools"`
}

type agentSpec struct {
	Name                    string
	Description             string
	RawAgentJSON            []byte
	MainAgent               bool
	Subagent                bool
	DefaultRole             string
	QuotaClass              string
	DefaultPermissionPolicy string
	CapabilityTags          []string
	ConfiguredModel         string
	Tools                   []string
	HasMutatingTool         bool
	IsExecutable            bool
	ExecCommand             string
	ExecArgs                []string
	ExecProtocol            string
	Instructions            string
}

type rootPluginMeta struct {
	Author     string `json:"author"`
	Homepage   string `json:"homepage"`
	Repository string `json:"repository"`
	Version    string `json:"version"`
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

type codexMCPConfig struct {
	MCPServers map[string]codexMCPServer `json:"mcpServers"`
}

type codexMCPServer struct {
	Cwd     string            `json:"cwd"`
	Type    string            `json:"type"`
	Command string            `json:"command"`
	Args    []string          `json:"args"`
	Env     map[string]string `json:"env"`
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

var (
	reLegacyHostName    = regexp.MustCompile(`(?i)` + regexp.QuoteMeta(activeconv.AntigravityHostID))
	rePublicGoogleModel = regexp.MustCompile(`\b(?:flash-lite|flash-next|pro-next|pro-high|pro-max|opus-(?:low|medium|high|max)|anthropic-3p|google-flash-lite|google-flash|google-pro)\b`)
)

func main() {
	opts := parseFlags()
	if err := run(opts); err != nil {
		fmt.Fprintf(os.Stderr, "codex-gen: %v\n", err)
		os.Exit(1)
	}
}

func parseFlags() options {
	var opts options
	flag.StringVar(&opts.RepoRoot, "repo", ".", "path to nectere repository root")
	flag.StringVar(&opts.OutDir, "out", "", "output codex plugin directory (defaults to <repo>/codex)")
	flag.StringVar(&opts.Version, "version", "", "plugin version override (defaults to .runtime_version)")
	flag.BoolVar(&opts.Check, "check", false, "verify generated files on disk match deterministic output without modifying files")
	flag.Parse()
	if strings.TrimSpace(opts.RepoRoot) == "" {
		opts.RepoRoot = "."
	}
	return opts
}

func run(opts options) error {
	repoRoot, err := filepath.Abs(opts.RepoRoot)
	if err != nil {
		return fmt.Errorf("resolve repo root: %w", err)
	}
	outDir := opts.OutDir
	if strings.TrimSpace(outDir) == "" {
		outDir = filepath.Join(repoRoot, "codex")
	} else if outDir, err = filepath.Abs(outDir); err != nil {
		return fmt.Errorf("resolve out dir: %w", err)
	}

	files, err := Generate(repoRoot, opts.Version)
	if err != nil {
		return err
	}
	if opts.Check {
		return CheckDir(outDir, files)
	}
	if err := WriteDir(outDir, files); err != nil {
		return err
	}
	fmt.Printf("codex-gen: wrote %d files to %s\n", len(files), outDir)
	return nil
}

// Generate computes the deterministic map of relative-path -> file contents for
// the Codex Agent Plugins 1.0.0 bundle.
func Generate(repoRoot, versionOverride string) (map[string][]byte, error) {
	meta, err := loadRootPluginMeta(repoRoot)
	if err != nil {
		return nil, err
	}
	version := strings.TrimSpace(versionOverride)
	if version == "" {
		version = meta.Version
	}
	if version == "" {
		return nil, errors.New("missing plugin version in .runtime_version and plugin.json")
	}

	agents, err := loadAgents(repoRoot)
	if err != nil {
		return nil, err
	}
	if len(agents) == 0 {
		return nil, fmt.Errorf("no agents discovered under %s", filepath.Join(repoRoot, "agents"))
	}

	rawSkill, err := os.ReadFile(filepath.Join(repoRoot, "skills", "nectere", "SKILL.md"))
	if err != nil {
		return nil, fmt.Errorf("read skills/nectere/SKILL.md: %w", err)
	}

	files := make(map[string][]byte, 6+len(agents))

	pluginBytes, err := marshalCanonicalJSON(buildPluginManifest(version, meta, agents))
	if err != nil {
		return nil, err
	}
	files["plugin.json"] = pluginBytes

	mcpBytes, err := marshalCanonicalJSON(buildMCPConfig())
	if err != nil {
		return nil, err
	}
	files[".mcp.json"] = mcpBytes

	hooksBytes, err := marshalCanonicalJSON(buildHooksConfig())
	if err != nil {
		return nil, err
	}
	files["hooks.json"] = hooksBytes

	files["AGENTS.md"] = []byte(buildAgentsMarkdown(version, agents))
	files[filepath.ToSlash(filepath.Join("skills", "nectere", "SKILL.md"))] = []byte(adaptSkillForCodex(string(rawSkill), agents))
	files["skills/nectere/agents/openai.yaml"] = []byte("interface:\n  display_name: Nectere\n")

	for _, a := range agents {
		if a.IsExecutable {
			// Style #3 exec agents keep raw command_spec agent.json so Config.AgentsDir
			// resolves bin/nectere-exec without exposing them as Codex LLM subagents.
			rel := filepath.ToSlash(filepath.Join("agents", a.Name, "agent.json"))
			files[rel] = normalizeTrailingNewline(a.RawAgentJSON)
			continue
		}
		rel := filepath.ToSlash(filepath.Join("agents", a.Name+".toml"))
		files[rel] = []byte(renderAgentTOML(a))
	}

	return files, nil
}

// WriteDir writes the generated bundle atomically per file and prunes stale
// files or subdirectories under agents/ so the output matches files exactly.
func WriteDir(outDir string, files map[string][]byte) error {
	keys := sortedKeys(files)
	expectedTop := make(map[string]bool)
	expectedSub := make(map[string]map[string]bool)
	for _, rel := range keys {
		if sub, ok := strings.CutPrefix(rel, "agents/"); ok {
			parts := strings.Split(sub, "/")
			if len(parts) == 1 {
				expectedTop[parts[0]] = true
			} else if len(parts) == 2 {
				expectedTop[parts[0]] = true
				if expectedSub[parts[0]] == nil {
					expectedSub[parts[0]] = make(map[string]bool)
				}
				expectedSub[parts[0]][parts[1]] = true
			}
		}
		target := filepath.Join(outDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return fmt.Errorf("mkdir %s: %w", filepath.Dir(target), err)
		}
		if existing, err := os.ReadFile(target); err == nil && bytes.Equal(existing, files[rel]) {
			continue
		}
		if err := os.WriteFile(target, files[rel], 0o644); err != nil {
			return fmt.Errorf("write %s: %w", target, err)
		}
	}

	agentsOut := filepath.Join(outDir, "agents")
	entries, err := os.ReadDir(agentsOut)
	if err == nil {
		for _, e := range entries {
			name := e.Name()
			if !expectedTop[name] {
				if rmErr := os.RemoveAll(filepath.Join(agentsOut, name)); rmErr != nil {
					return fmt.Errorf("remove stale agents/%s: %w", name, rmErr)
				}
				continue
			}
			if e.IsDir() {
				allowedFiles := expectedSub[name]
				if len(allowedFiles) == 0 {
					if rmErr := os.RemoveAll(filepath.Join(agentsOut, name)); rmErr != nil {
						return fmt.Errorf("remove stale dir agents/%s: %w", name, rmErr)
					}
					continue
				}
				subEntries, sErr := os.ReadDir(filepath.Join(agentsOut, name))
				if sErr == nil {
					for _, se := range subEntries {
						if se.IsDir() || !allowedFiles[se.Name()] {
							if rmErr := os.RemoveAll(filepath.Join(agentsOut, name, se.Name())); rmErr != nil {
								return fmt.Errorf("remove stale agents/%s/%s: %w", name, se.Name(), rmErr)
							}
						}
					}
				}
			} else if len(expectedSub[name]) > 0 {
				if rmErr := os.Remove(filepath.Join(agentsOut, name)); rmErr != nil {
					return fmt.Errorf("remove stale file agents/%s: %w", name, rmErr)
				}
			}
		}
	}
	return nil
}

// CheckDir verifies that outDir matches the generated file map byte-for-byte
// with zero missing, drifted, or stale agent files or directories.
func CheckDir(outDir string, files map[string][]byte) error {
	var diffs []string
	expectedTop := make(map[string]bool)
	expectedSub := make(map[string]map[string]bool)
	for _, rel := range sortedKeys(files) {
		if sub, ok := strings.CutPrefix(rel, "agents/"); ok {
			parts := strings.Split(sub, "/")
			if len(parts) == 1 {
				expectedTop[parts[0]] = true
			} else if len(parts) == 2 {
				expectedTop[parts[0]] = true
				if expectedSub[parts[0]] == nil {
					expectedSub[parts[0]] = make(map[string]bool)
				}
				expectedSub[parts[0]][parts[1]] = true
			}
		}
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

	agentsOut := filepath.Join(outDir, "agents")
	if entries, err := os.ReadDir(agentsOut); err == nil {
		for _, e := range entries {
			name := e.Name()
			if !expectedTop[name] {
				diffs = append(diffs, fmt.Sprintf("stale agents/%s", name))
				continue
			}
			if e.IsDir() {
				allowedFiles := expectedSub[name]
				if len(allowedFiles) == 0 {
					diffs = append(diffs, fmt.Sprintf("stale dir agents/%s", name))
					continue
				}
				if subEntries, sErr := os.ReadDir(filepath.Join(agentsOut, name)); sErr == nil {
					for _, se := range subEntries {
						if se.IsDir() || !allowedFiles[se.Name()] {
							diffs = append(diffs, fmt.Sprintf("stale agents/%s/%s", name, se.Name()))
						}
					}
				}
			}
		}
	}
	if len(diffs) > 0 {
		return fmt.Errorf("codex bundle out of sync:\n  - %s", strings.Join(diffs, "\n  - "))
	}
	return nil
}

func loadRootPluginMeta(repoRoot string) (rootPluginMeta, error) {
	var meta rootPluginMeta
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
					Name string `json:"name"`
					URL  string `json:"url"`
				}
				if err := json.Unmarshal(rawMeta.Author, &obj); err == nil {
					meta.Author = strings.TrimSpace(obj.Name)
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
	}
	if rv, err := os.ReadFile(filepath.Join(repoRoot, ".runtime_version")); err == nil {
		if v := strings.TrimSpace(string(rv)); v != "" {
			meta.Version = v
		}
	}
	if strings.TrimSpace(meta.Author) == "" {
		meta.Author = "Will Beebe"
	}
	if strings.TrimSpace(meta.Homepage) == "" {
		meta.Homepage = "https://github.com/WillBeebe/nectere"
	}
	if strings.TrimSpace(meta.Repository) == "" {
		meta.Repository = meta.Homepage
	}
	return meta, nil
}

func loadAgents(repoRoot string) ([]agentSpec, error) {
	agentsDir := filepath.Join(repoRoot, "agents")
	entries, err := os.ReadDir(agentsDir)
	if err != nil {
		return nil, fmt.Errorf("read agents dir: %w", err)
	}
	var dirs []string
	for _, e := range entries {
		if e.IsDir() && !strings.HasPrefix(e.Name(), ".") {
			dirs = append(dirs, e.Name())
		}
	}
	slices.Sort(dirs)

	out := make([]agentSpec, 0, len(dirs))
	for _, slug := range dirs {
		spec, err := loadSingleAgent(repoRoot, slug)
		if err != nil {
			return nil, err
		}
		out = append(out, spec)
	}
	return out, nil
}

func loadSingleAgent(repoRoot, slug string) (agentSpec, error) {
	dir := filepath.Join(repoRoot, "agents", slug)
	rawJSON, err := os.ReadFile(filepath.Join(dir, "agent.json"))
	if err != nil {
		if !os.IsNotExist(err) {
			return agentSpec{}, fmt.Errorf("read agents/%s/agent.json: %w", slug, err)
		}
		rawMD, mdErr := os.ReadFile(filepath.Join(dir, "agent.md"))
		if mdErr != nil {
			return agentSpec{}, fmt.Errorf("read agents/%s/agent.md: %w", slug, mdErr)
		}
		rawMD = profiletext.ForHostRender(slug, rawMD)
		fm, body := splitYAMLFrontmatter(string(rawMD))
		var pfm struct {
			Name                    string   `yaml:"name"`
			Description             string   `yaml:"description"`
			Tools                   []string `yaml:"tools"`
			MainAgent               bool     `yaml:"mainAgent"`
			Subagent                bool     `yaml:"subagent"`
			DefaultRole             string   `yaml:"default_role"`
			QuotaClass              string   `yaml:"quota_class"`
			DefaultPermissionPolicy string   `yaml:"default_permission_policy"`
			CapabilityTags          []string `yaml:"capability_tags"`
		}
		_ = yaml.Unmarshal([]byte(fm), &pfm)
		name := strings.TrimSpace(pfm.Name)
		if name == "" {
			name = slug
		}
		spec := agentSpec{
			Name:                    name,
			Description:             rewriteDescriptionForCodex(normalizeSingleLine(pfm.Description)),
			MainAgent:               pfm.MainAgent,
			Subagent:                pfm.Subagent,
			DefaultRole:             strings.TrimSpace(pfm.DefaultRole),
			QuotaClass:              strings.TrimSpace(pfm.QuotaClass),
			DefaultPermissionPolicy: strings.TrimSpace(pfm.DefaultPermissionPolicy),
			CapabilityTags:          slices.Clone(pfm.CapabilityTags),
		}
		for _, tn := range pfm.Tools {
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
		body = strings.TrimSpace(body)
		if body != "" {
			spec.Instructions = translatePromptForCodex(name, body)
		}
		if spec.Instructions == "" {
			spec.Instructions = spec.Description
		}
		return spec, nil
	}
	var aj rawAgentJSON
	if err := json.Unmarshal(rawJSON, &aj); err != nil {
		return agentSpec{}, fmt.Errorf("parse agents/%s/agent.json: %w", slug, err)
	}
	name := strings.TrimSpace(aj.Name)
	if name == "" {
		name = slug
	}

	spec := agentSpec{
		Name:                    name,
		Description:             rewriteDescriptionForCodex(normalizeSingleLine(aj.Description)),
		RawAgentJSON:            rawJSON,
		MainAgent:               aj.MainAgent,
		Subagent:                aj.Subagent,
		DefaultRole:             strings.TrimSpace(aj.DefaultRole),
		QuotaClass:              strings.TrimSpace(aj.QuotaClass),
		DefaultPermissionPolicy: strings.TrimSpace(aj.DefaultPermissionPolicy),
		CapabilityTags:          slices.Clone(aj.CapabilityTags),
	}

	if aj.CommandSpec != nil {
		spec.IsExecutable = true
		spec.ExecCommand = firstNonEmpty(aj.CommandSpec.Command, aj.CommandSpec.Binary)
		spec.ExecArgs = slices.Clone(aj.CommandSpec.Args)
		spec.ExecProtocol = strings.TrimSpace(aj.CommandSpec.Protocol)
	}

	var sections []string
	if cfgRel := strings.TrimSpace(aj.ConfigPath.RelativePath); cfgRel != "" {
		cfgPath := filepath.Join(dir, cfgRel)
		rawYAML, err := os.ReadFile(cfgPath)
		if err != nil {
			return agentSpec{}, fmt.Errorf("read agents/%s/%s: %w", slug, cfgRel, err)
		}
		var cy rawAgentConfigYAML
		if err := yaml.Unmarshal(rawYAML, &cy); err != nil {
			return agentSpec{}, fmt.Errorf("parse agents/%s/%s: %w", slug, cfgRel, err)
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
			if ps.Custom != nil && strings.TrimSpace(ps.Custom.Content) != "" {
				block := translatePromptForCodex(name, strings.TrimSpace(ps.Custom.Content))
				if title := strings.TrimSpace(ps.Custom.Title); title != "" {
					sections = append(sections, "## "+title+"\n\n"+block)
				} else {
					sections = append(sections, block)
				}
			}
		}
	}

	// Incorporate agents_portable/<slug>/agent.md tools and any supplemental
	// sections (such as Peer Workspace Bus etiquette on nexum-worker).
	portablePath := filepath.Join(repoRoot, "agents_portable", slug, "agent.md")
	if rawMD, err := os.ReadFile(portablePath); err == nil {
		rawMD = profiletext.ForHostRender(slug, rawMD)
		fm, body := splitYAMLFrontmatter(string(rawMD))
		if len(spec.Tools) == 0 {
			var pfm rawPortableFrontmatter
			if yaml.Unmarshal([]byte(fm), &pfm) == nil {
				for _, tn := range pfm.Tools {
					tn = strings.TrimSpace(tn)
					if tn != "" {
						spec.Tools = append(spec.Tools, tn)
						if isMutatingBuiltinTool(tn) {
							spec.HasMutatingTool = true
						}
					}
				}
			}
		}
		if trimmedBody := strings.TrimSpace(body); trimmedBody != "" {
			if len(sections) == 0 {
				sections = append(sections, translatePromptForCodex(name, trimmedBody))
			} else if extra := extractSupplementalPortableSections(trimmedBody, sections); extra != "" {
				sections = append(sections, translatePromptForCodex(name, extra))
			}
		}
	}

	if spec.DefaultRole == "" {
		spec.DefaultRole = inferDefaultRole(spec)
	}
	if !spec.IsExecutable {
		spec.Instructions = buildAgentInstructions(spec, sections)
	}
	return spec, nil
}

func extractSupplementalPortableSections(portableBody string, existing []string) string {
	const marker = "## Peer Workspace Bus"
	idx := strings.Index(portableBody, marker)
	if idx < 0 {
		return ""
	}
	joined := strings.Join(existing, "\n")
	if strings.Contains(joined, marker) {
		return ""
	}
	return strings.TrimSpace(portableBody[idx:])
}

func isMutatingBuiltinTool(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "write_file", "edit_file", "run_command", "write_to_file", "replace_file_content", "multi_replace_file_content":
		return true
	default:
		return false
	}
}

func inferDefaultRole(spec agentSpec) string {
	switch {
	case spec.Name == "dag-coordinator":
		return "coordinator"
	case strings.Contains(spec.Name, "verifier") || strings.Contains(spec.Name, "witness") ||
		spec.Name == "red-team-auditor" || spec.Name == "sealed-veto-councilor" ||
		spec.Name == "split-verdict-mediator" || spec.Name == "constitutional-invariant-guardian":
		return "verifier"
	case strings.Contains(spec.Name, "healer"):
		return "healer"
	case spec.Name == "brokered-verify-worker" || strings.Contains(spec.Name, "verify-worker"):
		return "worker"
	case strings.Contains(spec.Name, "broker") || spec.Name == "capability-auction-dispatcher":
		return "broker"
	case strings.Contains(spec.Name, "actuator") || spec.Name == "binding-actuation-executor":
		return "actuator"
	case strings.Contains(spec.Name, "pacer") || strings.Contains(spec.Name, "treasurer") ||
		strings.Contains(spec.Name, "sentinel") || strings.Contains(spec.Name, "steering") ||
		strings.Contains(spec.Name, "authority") || strings.Contains(spec.Name, "custodian") ||
		strings.Contains(spec.Name, "operator"):
		return "operator"
	case strings.Contains(spec.Name, "planner") || spec.Name == "accord-stage-architect" ||
		spec.Name == "workspace-conflict-arbiter" || spec.Name == "topology-dag-refactorer" ||
		spec.Name == "spec-defect-renegotiator" || spec.Name == "cross-repo-conductor":
		return "planner"
	default:
		return "worker"
	}
}

func countAgentKinds(agents []agentSpec) (llmCount, execCount int) {
	for _, a := range agents {
		if a.IsExecutable {
			execCount++
		} else {
			llmCount++
		}
	}
	return llmCount, execCount
}

func codexSandboxMode(spec agentSpec) string {
	if spec.HasMutatingTool {
		return "workspace-write"
	}
	return "read-only"
}

func codexReasoningEffort(spec agentSpec) string {
	if spec.IsExecutable || spec.QuotaClass == "zero_token" || spec.Name == "micro-shard-scout" {
		return "low"
	}
	switch strings.ToLower(strings.TrimSpace(spec.ConfiguredModel)) {
	case "flash-lite":
		return "low"
	case "flash", "flash-next":
		return "medium"
	case "pro", "pro-high", "opus-medium":
		return "high"
	case "pro-max", "pro-next", "opus-high", "opus-max":
		return "xhigh"
	}
	switch strings.ToLower(spec.QuotaClass) {
	case "trivial":
		return "low"
	case "standard", "verifier":
		return "medium"
	case "complex":
		return "high"
	case "critical":
		return "xhigh"
	}
	switch spec.Name {
	case "nexum-worker", "swarm-researcher", "red-team-auditor", "synthesizer",
		"fractal-subswarm-architect", "cross-repo-conductor", "accord-stage-architect",
		"hypothesis-tournament-director":
		return "high"
	default:
		return "medium"
	}
}

func rewriteDescriptionForCodex(desc string) string {
	r := strings.NewReplacer(
		" pinned to Gemini Flash Next (Tier 0: Full)", " (Tier 0: Full)",
		"pinned by default to Gemini Pro (pro)", "configured for Codex complex/critical execution (high reasoning effort)",
		"pinned by default to Gemini Pro Max", "configured for Codex complex/critical execution (high reasoning effort)",
		"pinned by default to Gemini Pro Next", "configured for Codex complex/critical execution (high reasoning effort)",
		"pinned to Gemini Pro (pro-high)", "configured for Codex complex/critical execution (high reasoning effort)",
		"pinned to Gemini Pro (pro)", "configured for Codex complex/critical execution (high reasoning effort)",
		"pinned by default to Gemini Flash Next", "configured for Codex standard verification (medium reasoning effort)",
		"pinned to Gemini Flash Next", "configured for Codex standard execution (medium reasoning effort)",
		"pinned by default to Gemini Flash", "configured for Codex standard verification (medium reasoning effort)",
		"pinned to Gemini Flash", "configured for Codex standard execution (medium reasoning effort)",
		"Antigravity", "host",
	)
	out := r.Replace(desc)
	out = rewriteModelAndToolTokens(out)
	return normalizeSingleLine(out)
}

func translatePromptForCodex(agentName, text string) string {
	// Replace dense coordinator/researcher multi-bucket routing paragraphs with
	// Codex-native tier routing before generic token rewrites.
	if agentName == "dag-coordinator" {
		const start = "   dynamic model tiering per task"
		const end = "concise `<=200 lines` work reports,"
		if before, rest, ok := strings.Cut(text, start); ok {
			if _, after, ok := strings.Cut(rest, end); ok {
				text = before + "   task-based Codex model selection (`model: \"auto\"`), and " + end + after
			}
		}
	}
	if agentName == "swarm-researcher" {
		const start = "   - Split the research objective"
		const end = "   - Give workers"
		if before, rest, ok := strings.Cut(text, start); ok {
			if _, after, ok := strings.Cut(rest, end); ok {
				text = before + "   - Batch-declare orthogonal 2–5 minute tasks with explicit `cost_tier`, `depends_on`, `read_only` and `acceptance_criteria`. Use `micro-shard-scout` for small read-only tasks.\n" +
					"   - Spawn independent read-only verifiers first with `start_parked: true`, then workers with `model: \"auto\"`. Use `nex_worker_manage(action=\"models\")` to inspect the live Codex catalog and supported efforts.\n" + end + after
			}
		}
	}

	out := rewriteModelAndToolTokens(text)
	return strings.TrimSpace(out)
}

func normalizeSourceHost(text string) string {
	return reLegacyHostName.ReplaceAllStringFunc(text, func(name string) string {
		if name == activeconv.AntigravityHostID {
			return "antigravity"
		}
		return "Antigravity"
	})
}

func rewriteModelAndToolTokens(text string) string {
	// 1. Exact phrase and host-specific tool/harness rewrites.
	phraseReplacer := strings.NewReplacer(
		"`~/.gemini/antigravity/mcp/nectere_nectere/*.json` schema files", "MCP schema files",
		"`~/.gemini/antigravity/mcp/nectere_nectere/*.json` schemas", "MCP schema files",
		"`~/.gemini/antigravity/mcp/nectere_nectere/*.json`", "MCP schema files",
		"~/.gemini/antigravity/mcp/nectere_nectere/*.json", "MCP schema files",
		"`~/.gemini/antigravity/mcp/*.json` schemas", "MCP schema files",
		"`~/.gemini/antigravity/mcp/*.json`", "MCP schema files",
		"~/.gemini/antigravity/mcp/*.json", "MCP schema files",
		"`ServerName=\"nectere_nectere\"`", "`nectere` MCP",
		"ServerName=\"nectere_nectere\"", "nectere MCP",
		"`nectere_nectere`", "`nectere`",
		"nectere_nectere", "nectere",
		"`call_mcp_tool`", "the `nectere` MCP tools (`nex_*`)",
		"call_mcp_tool", "nectere MCP tools",
		"solo Antigravity chats", "solo sessions",
		"Antigravity CLI", "host CLI",
		"Antigravity Hub", "browser dashboard",
		"Antigravity", "host",
		"AuxPane", "browser dashboard",
		"Language Server", "host driver",
		// Built-in host tool names -> Codex-equivalent capabilities/tools.
		"`read_file`, `search_web`", "read-only file inspection and web/docs search",
		"`read_file`, `update_focus`", "read-only file inspection and status updates",
		"`read_file`+`update_focus`", "read-only file inspection + status updates",
		"`write_file`/`edit_file`", "`apply_patch` / file edits",
		"`write_file`, `edit_file`, `run_command`", "`apply_patch`, file writes, or shell execution",
		"`read_file`", "read-only file inspection",
		"`write_file`", "file writes",
		"`edit_file`", "`apply_patch`",
		"`run_command`", "shell execution",
		"`skill_search`", "skill lookup",
		"`search_web`", "web search",
		"`update_focus`", "status updates",
		"`update_steps`", "step updates",
		"`ask_question`", "user prompts",
		"`invoke_subagent`", "subagent invocation",
		"`define_subagent`", "subagent definition",
		"`manage_subagents`", "subagent management",
		"`send_message`", "agent messaging",
		"`manage_task`", "task management",
		"`swarm_manage`", "native `swarm` tools",
		"skill_search, ", "",
		", skill_search", "",
		"skill_search", "skill lookup",
		"read_file", "file inspection",
		"write_file", "file write",
		"edit_file", "apply_patch",
		"run_command", "shell execution",
		"search_web", "web search",
		"update_focus", "status updates",
		"update_steps", "step updates",
		"ask_question", "user prompts",
		"invoke_subagent", "subagent invocation",
		"define_subagent", "subagent definition",
		"manage_subagents", "subagent management",
		"send_message", "agent messaging",
		"manage_task", "task management",
		// Generic routing & public model label rewrites for live Codex catalog bundles.
		"BucketQuotaController", "host_models.go",
		"`pro`/`pro-max`", "`auto:complex`/`auto:critical`",
		"`pro-max` / `pro`", "`auto:critical` / `auto:complex`",
		"`flash-next` / `flash`", "`auto:standard`",
		"Gemini Flash Lite", "auto:trivial",
		"Gemini Flash Next", "auto:standard",
		"Gemini Flash", "auto:standard",
		"Gemini Pro Max", "auto:critical",
		"Gemini Pro Next", "auto:critical",
		"Gemini Pro", "auto:complex",
	)
	out := phraseReplacer.Replace(normalizeSourceHost(text))

	// 2. Remaining public Google/Anthropic tier aliases -> Codex live auto tiers.
	out = rePublicGoogleModel.ReplaceAllStringFunc(out, func(tok string) string {
		switch tok {
		case "flash-lite", "google-flash-lite":
			return "auto:trivial"
		case "flash-next", "google-flash":
			return "auto:standard"
		case "pro-high", "google-pro":
			return "auto:complex"
		case "pro-next", "pro-max":
			return "auto:critical"
		case "opus-low", "opus-medium", "opus-high", "opus-max":
			return "cross-family verifier"
		case "anthropic-3p":
			return "cross-family verifier quota"
		default:
			return tok
		}
	})
	return out
}

func buildAgentInstructions(spec agentSpec, sections []string) string {
	var b strings.Builder
	for i, sec := range sections {
		if i > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString(sec)
	}
	b.WriteString("\n\n## Codex Harness Runtime Note\n\n")
	fmt.Fprintf(&b, "- **Sandbox & Role:** `sandbox_mode = %q`, `default_role = %q`", codexSandboxMode(spec), spec.DefaultRole)
	if spec.QuotaClass != "" {
		fmt.Fprintf(&b, ", `quota_class = %q`", spec.QuotaClass)
	}
	b.WriteString(".\n")
	b.WriteString("- **MCP Transport:** Invoke `nex_*` tools directly on the `nectere` MCP server (stdio via `nectere-mcp` with `nectere-hook --format=codex` caller signing, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` when spawned by `codex app-server`).\n")
	return strings.TrimSpace(b.String())
}

func renderAgentTOML(spec agentSpec) string {
	var b strings.Builder
	b.WriteString("# Generated by cmd/codex-gen. Do not edit manually.\n")
	fmt.Fprintf(&b, "# Source: agents/%s\n", spec.Name)
	fmt.Fprintf(&b, "# Role: %s | Sandbox: %s", spec.DefaultRole, codexSandboxMode(spec))
	if spec.QuotaClass != "" {
		fmt.Fprintf(&b, " | QuotaClass: %s", spec.QuotaClass)
	}
	b.WriteString("\n\n")

	fmt.Fprintf(&b, "name = %s\n", formatTOMLBasicString(spec.Name))
	fmt.Fprintf(&b, "description = %s\n", formatTOMLBasicString(spec.Description))
	fmt.Fprintf(&b, "model_reasoning_effort = %s\n", formatTOMLBasicString(codexReasoningEffort(spec)))
	fmt.Fprintf(&b, "sandbox_mode = %s\n", formatTOMLBasicString(codexSandboxMode(spec)))
	fmt.Fprintf(&b, "developer_instructions = %s\n", formatTOMLMultilineBasicString(spec.Instructions))
	return b.String()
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

func buildPluginManifest(version string, meta rootPluginMeta, _ []agentSpec) codexPluginManifest {
	desc := "Run coordinated multi-agent swarms and dynamic workflows in OpenAI Codex. Fan out parallel specialist agents on one shared codebase, share single-flight builds and tests, gate merges on independent reviewers, connect locally to sibling hosts, and inspect live graphs in your browser."
	prompts := []string{
		"/nectere — spin up a coordinated multi-agent swarm with parallel workers and independent review",
		"Inspect live Nectere swarm graphs, board updates, and verified handoffs",
	}
	return codexPluginManifest{
		Name:         "codex-nectere",
		DisplayName:  "Nectere",
		Version:      version,
		Category:     "agents",
		Author:       meta.Author,
		Homepage:     meta.Homepage,
		Repository:   meta.Repository,
		Description:  desc,
		Keywords:     []string{"codex", "swarm", "multi-agent", "nexum", "dag", "accords", "verification", "orchestration", "mcp"},
		Skills:       "./skills/",
		MCPServers:   "./.mcp.json",
		Hooks:        "./hooks.json",
		Agents:       "./agents/",
		Instructions: "./AGENTS.md",
		Extensions: map[string]openAIPluginExtend{
			"com.openai": {
				Schema:        "agent-plugins/1.0.0",
				Category:      "Developer Tools",
				Skills:        "./skills/",
				MCPServers:    "./.mcp.json",
				Hooks:         "./hooks.json",
				Agents:        "./agents/",
				Instructions:  "./AGENTS.md",
				DefaultPrompt: prompts,
			},
		},
	}
}

func buildMCPConfig() codexMCPConfig {
	return codexMCPConfig{
		MCPServers: map[string]codexMCPServer{
			"nectere": {
				Type: "stdio",
				// Codex resolves a relative MCP cwd against the installed bundle.
				// The command itself is literal, unlike a hook command.
				Cwd:     ".",
				Command: "./bin/nectere-mcp",
				Args:    []string{},
				Env: map[string]string{
					"NECTERE_AUTO_DAEMON": "1",
					"NECTERE_HOST":        "codex",
				},
			},
		},
	}
}

func buildHooksConfig() codexHooksConfig {
	const command = `"${PLUGIN_ROOT}/bin/nectere-hook" --format=codex `
	return codexHooksConfig{
		Hooks: map[string][]codexHookMatcherGroup{
			"SessionStart": {{
				Matcher: "",
				Hooks: []codexHookCommand{{
					Type:    "command",
					Command: command + "session-start",
					Timeout: 5,
				}},
			}},
			"UserPromptSubmit": {{
				Matcher: "",
				Hooks: []codexHookCommand{{
					Type:    "command",
					Command: command + "user-prompt-submit",
					Timeout: 5,
				}},
			}},
			"PreToolUse": {{
				Matcher: ".*nectere.*|nex_.*|call_mcp_tool",
				Hooks: []codexHookCommand{{
					Type:    "command",
					Command: command + "pre-tool-use",
					Timeout: 15,
				}},
			}},
			"PostToolUse": {{
				Matcher: "apply_patch|edit_file|write_file|write_to_file|replace_file_content|multi_replace_file_content|Edit|Write",
				Hooks: []codexHookCommand{{
					Type:    "command",
					Command: command + "post-tool-use",
					Timeout: 3,
				}},
			}},
			"Stop": {{
				Matcher: "",
				Hooks: []codexHookCommand{{
					Type:    "command",
					Command: command + "stop",
					Timeout: 5,
				}},
			}},
		},
	}
}

func buildAgentsMarkdown(version string, agents []agentSpec) string {
	llmCount, execCount := countAgentKinds(agents)
	var b strings.Builder
	fmt.Fprintf(&b, "# Nectere v%s — Codex Agent Plugins 1.0.0 Guide\n\n", version)
	b.WriteString("You are operating inside **Nectere**, an embedded **Nexum** multi-agent swarm orchestration plugin running on OpenAI Codex CLI/Desktop.\n\n")
	b.WriteString("## When to Use `/nectere` vs. Direct Execution\n\n")
	b.WriteString("- **Skip Nectere (do directly or use 1 subagent):** `<= 2` file edits, sequential steps with tight dependencies (`< 3` tracks), or `< 25%` remaining budget.\n")
	b.WriteString("- **Use Nectere (`nex_*` MCP tools):** `3+` parallel tracks, independent read-only verification (`workers ∩ (reviewers ∪ deciders) = ∅`), multi-agent Accords (`public`, `sealed_paillier`, `two_phase_sealed`, `threshold_paillier`), competing hypothesis races (`prune`), or dirty multi-session repo contention (`nex_workspace`).\n")
	b.WriteString("- **Small-swarm cap:** On swarms with `<= 6` tasks or `< 8` members, cap active archetypes at `<= 4` and omit standing daemons.\n\n")
	b.WriteString("## Codex Runtime Architecture\n\n")
	b.WriteString("- **MCP Transport (Interactive vs. Spawned Workers):**\n")
	b.WriteString("  - Interactive Codex sessions connect via stdio `./bin/nectere-mcp` (`NECTERE_HOST=codex`, `NECTERE_AUTO_DAEMON=1`) with `nectere-hook --format=codex` HMAC caller signing.\n")
	b.WriteString("  - Spawned `codex app-server` workers and verifiers connect directly to **Streamable HTTP MCP** (`POST|GET|DELETE http://127.0.0.1:<port>/mcp`) carrying member-scoped `Authorization: Bearer nexexec1.*` (`execauth`) identity.\n")
	b.WriteString("- **Self-Managed Daemon (`dag-ctl daemon`):**\n")
	b.WriteString("  - Commands: `dag-ctl daemon start|status|stop|url [--host codex|antigravity] [--json]` (`ensure` is accepted as an alias for `start`).\n")
	b.WriteString("  - Data directory: `$CODEX_HOME/plugin_data/codex-nectere` (fallback `~/.codex/plugin_data/codex-nectere`), overridden by `NECTERE_DATA_DIR`.\n")
	b.WriteString("- **Standalone Browser Dashboard & Transcript Viewer:**\n")
	b.WriteString("  - Use **Open** on the Nectere card for the live Two-Plane Swarm Board, DAG inspector, proofs, and browser transcript viewer modal (`GET /api/driver`, `GET /api/transcripts/{conv_id}`).\n")
	b.WriteString("- **Dual-Format Lifecycle Hooks (`codex/hooks.json`):**\n")
	b.WriteString("  - `./bin/nectere-hook --format=codex` handles `session-start`, `user-prompt-submit`, `pre-tool-use`, `post-tool-use`, and `stop` using Codex snake_case JSON stdin and structured `hookSpecificOutput` / `{\"decision\":\"block\",\"reason\":\"...\"}` outputs.\n")
	b.WriteString("- **Codex Model & Tier Routing (`internal/swarm/host_models.go`):**\n")
	b.WriteString("  - Set `cost_tier` on tasks and pass `model: \"auto\"` on worker spawn. Nectere chooses an eligible model and reasoning effort from the live Codex `model/list`. The preferred families for trivial, standard, complex and critical tasks are Luna, Terra, Sol and Astra respectively. Inspect the current catalog with `nex_worker_manage(action=\"models\")`.\n\n")
	b.WriteString("## Core Nexum Protocol Rules\n\n")
	b.WriteString("1. **Work Reports (`nex_work_report`):** Keep `content` `<= 200 lines` with cited `file:line` and test evidence; use `outcome=\"specification_defect_reported\"` when criteria contradict repo reality.\n")
	b.WriteString("2. **Return results to the user.** In the chat that launched a swarm, follow its tasks with `nex_swarm_status`. While work is in flight, pass the last `swarm.board_seq` as `after_seq` and `wait_seconds=20`. Read the report artifacts, complete the configured reviews, and summarize findings, file changes, and verification in that chat. Background members may park with `nex_wait`.\n")
	b.WriteString("3. **Dirty Workspace Etiquette (`nex_workspace`):** Never revert peer dirty files, run `git add -A`, or run `git checkout -- .` when sibling sessions are active.\n\n")
	fmt.Fprintf(&b, "## Bundled LLM Agent Profiles (`codex/agents/*.toml`, %d Total)\n\n", llmCount)
	b.WriteString("| Agent | Default Role | Effort | Sandbox | Artifact |\n")
	b.WriteString("| --- | --- | --- | --- | --- |\n")
	for _, a := range agents {
		if a.IsExecutable {
			continue
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | `%s` | `agents/%s.toml` |\n", a.Name, a.DefaultRole, codexReasoningEffort(a), codexSandboxMode(a), a.Name)
	}
	fmt.Fprintf(&b, "\n## Bundled Zero-Token Style #3 Exec Manifests (`codex/agents/*/agent.json`, %d Total)\n\n", execCount)
	b.WriteString("Executed deterministically by the daemon over `Authorization: Bearer nexexec1.*` (`0` LLM tokens; intentionally omitted from LLM subagent `.toml` discovery):\n\n")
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
		fmt.Fprintf(&b, "| `%s` | `%s` | `%s` | `agents/%s/agent.json` |\n", a.Name, a.DefaultRole, cmdLine, a.Name)
	}
	return b.String()
}

func adaptSkillForCodex(raw string, agents []agentSpec) string {
	fm, body := splitYAMLFrontmatter(normalizeSourceHost(raw))
	fm = strings.ReplaceAll(fm, "live AuxPane visualization", "standalone browser dashboard & transcript visualization")
	body = strings.ReplaceAll(body, "\r\n", "\n")

	llmCount, execCount := countAgentKinds(agents)
	catalogSummary := fmt.Sprintf("Full %d-agent catalog (`%d` LLM `.toml` profiles + `%d` Style #3 `agent.json` exec manifests): `codex/AGENTS.md` and `skills/nectere/references/specialist-agents-and-scale.md`.", len(agents), llmCount, execCount)

	replacements := []struct {
		old string
		new string
	}{
		{
			"via the `nectere_nectere` MCP server (**`27` `nex_*` MCP tools**):",
			"via the `nectere` MCP server (**`31` `nex_*` MCP tools** — stdio `./bin/nectere-mcp` with `NECTERE_HOST=codex` and `NECTERE_AUTO_DAEMON=1` for interactive Codex sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` for spawned `codex app-server` workers):",
		},
		{
			"via the `nectere` MCP server (**`29` `nex_*` MCP tools**):",
			"via the `nectere` MCP server (**`31` `nex_*` MCP tools** — stdio `./bin/nectere-mcp` with `NECTERE_HOST=codex` and `NECTERE_AUTO_DAEMON=1` for interactive Codex sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` for spawned `codex app-server` workers):",
		},
		{
			"via the `nectere_nectere` MCP server (**`31` `nex_*` MCP tools**):",
			"via the `nectere` MCP server (**`31` `nex_*` MCP tools** — stdio `./bin/nectere-mcp` with `NECTERE_HOST=codex` and `NECTERE_AUTO_DAEMON=1` for interactive Codex sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` for spawned `codex app-server` workers):",
		},
		{
			"via the `nectere` MCP server (**`31` `nex_*` MCP tools**):",
			"via the `nectere` MCP server (**`31` `nex_*` MCP tools** — stdio `./bin/nectere-mcp` with `NECTERE_HOST=codex` and `NECTERE_AUTO_DAEMON=1` for interactive Codex sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` for spawned `codex app-server` workers):",
		},
		{
			"waking idle members via debounced Language Server notifications.",
			"waking idle members via `codex app-server` notifications (or host driver wake notifications across Comlink peers).",
		},
		{
			"> **Do NOT invoke Antigravity's built-in `swarm` tool** during a `/nectere` session. Use only `nex_*` tools.",
			"> **Do NOT bypass Nexum with ad-hoc subagent loops** during a `/nectere` session. Use only `nex_*` MCP tools.",
		},
		{
			"> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
			"> Repo references: `docs/CODEX_DRIVER.md` · `codex/AGENTS.md` · `skills/nectere/references/{routing-and-cascades,workspace-bus-and-accords,specialist-agents-and-scale}.md` · `docs/NEXUM_V3_SUMMARY.md`.",
		},
		{
			"   - `PreToolUse` automatically signs caller identity and attaches active `workspace_uris`.",
			"   - `PreToolUse` (`./bin/nectere-hook --format=codex pre-tool-use`) automatically signs stdio caller identity and attaches `workspace_uris`; spawned `codex app-server` workers authenticate directly with `Authorization: Bearer nexexec1.*` on `/mcp`.",
		},
		{
			"2. **Immediately share the clickable AuxPane link:**\n   - `[Open Nectere Board](sidecar://nectere/dag_runner/?view=aux)` — AuxPane distinguishes `↩ superseded` and `bypassed` tasks cleanly from active failures.",
			"2. **Open the standalone board.**\n   - Select **Open** on the swarm card to view this swarm, its proofs, and worker transcripts. For CLI sessions, run `dag-ctl daemon url --host codex` locally.",
		},
		{
			"2. **Park with `nex_wait` (never poll via `schedule` or `sleep`):**\n   - Call `nex_wait(swarm_id=\"all\", wake_mode=\"events\")` (modes: `\"mentions\"`, `\"events\"`, `\"any\"`) and **end your turn**. Pass explicit `swarm_id` on single-swarm calls when enrolled in `>1` swarm.",
			"2. **Follow the swarm in the initiating chat.**\n   - Give launch updates as progress messages. Call `nex_swarm_status(swarm_id=...)` and act on reviews, blockers, or completed tasks. While workers are running, call it again with `after_seq` set to the last `swarm.board_seq` and `wait_seconds=20`. A timeout returns a fresh status. Continue in this turn until the outcome is ready or the user needs to act.\n   - Background workers, verifiers, and child coordinators may park with `nex_wait` and end their turn.",
		},
		{
			"3. **Final report:** Summarize verified deliverables, Accord outcomes, and offline verification via AuxPane **Proofs** or `dag-ctl swarm verify --recursive <swarm_id>` (`swarm tree`, `swarm prune`).",
			"3. **Deliver the final report in the initiating chat.** Read the workers’ outputs with `nex_artifact_read(task_names=[...])` before closeout. For exploration, give the concrete findings and supporting file paths. For edits, identify the changed files, what changed, and the checks run with their results. Mention unresolved items and distinguish a submitted report from an accepted one. For a read-only run, say whether files changed or checks ran.",
		},
		{
			"- Run `>=2` reviewers spanning Anthropic + Google (`default_witness_strategy: \"cross_family\"`, `default_witness_count: 2`), `1:2–4` verifier-to-worker ratio, tier-matched by task cost (`opus-low` + `flash-next` for `trivial`/`standard`, `opus-medium` + `flash-next` for `complex`, `opus-high` + `pro-next` for `critical`, optional `opus-max`).",
			"- Run `>=2` reviewers spanning distinct model families or checkpoints (`default_witness_strategy: \"cross_family\"`, `default_witness_count: 2`), `1:2–4` verifier-to-worker ratio, matched to the task cost tier with `model: \"auto\"`.",
		},
		{
			"Full 42-agent catalog and scale profiles: [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
			catalogSummary,
		},
		{
			"Full 38-agent catalog and scale profiles: [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
			catalogSummary,
		},
		{
			"(full fields: [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md)):",
			"(full fields in `skills/nectere/references/workspace-bus-and-accords.md`):",
		},
		{
			"details: [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md)).",
			"details in `skills/nectere/references/workspace-bus-and-accords.md`).",
		},
		{
			"> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md).",
			"> Repo references: `docs/CODEX_DRIVER.md` · `codex/AGENTS.md` · `skills/nectere/references/{routing-and-cascades,workspace-bus-and-accords,specialist-agents-and-scale}.md`.",
		},
		{
			"Full 42-agent catalog (`32` LLM `.md` subagents + `10` Style #3 `agent.json` exec manifests): [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md).",
			catalogSummary,
		},
	}

	for _, r := range replacements {
		body = strings.ReplaceAll(body, r.old, r.new)
	}

	// Replace Step 2.4 Antigravity quota-bucket narrative with Codex CLI/Desktop tier routing.
	const step24Start = "### 4. Multi-Bucket Cascade, Next-First Pacing & Reversible Annealing (`model: \"auto\"`)"
	const step25Start = "### 5. Output-Size Budget (`<=200 lines`)"
	if sIdx := strings.Index(body, step24Start); sIdx >= 0 {
		if eIdx := strings.Index(body[sIdx:], step25Start); eIdx >= 0 {
			codexStep24 := strings.Join([]string{
				"### 4. Codex Model & Cost-Tier Routing (`model: \"auto\"`)",
				"",
				"Call `nex_worker_manage(action=\"models\")` to see available models and supported reasoning efforts. Set the task's `cost_tier` and spawn with `model: \"auto\"`. The scheduler chooses an eligible model from the live Codex catalog.",
				"",
				"| Task tier | Preferred model family | Target reasoning effort |",
				"| --- | --- | --- |",
				"| `trivial` | Luna, mini, nano or spark | low |",
				"| `standard` | Terra | medium |",
				"| `complex` | Sol | high |",
				"| `critical` | Astra, pro or max | xhigh |",
				"",
				"If a tier is unavailable, Nectere selects another eligible catalog model and uses a supported effort. An unavailable quota means Codex did not report a percentage.",
				"",
				"",
			}, "\n")
			body = body[:sIdx] + codexStep24 + body[sIdx+eIdx:]
		}
	}

	body = rewriteModelAndToolTokens(body)
	const remoteGuide = "### Driving Antigravity from Codex over Comlink\n\n" +
		"Use `nex_swarm_init(host_peer=...)` to create the swarm on Antigravity. Pass the **returned remote swarm ID** to every worker and task call. " +
		"Keep any local coordination swarm ID separate. Omitting the ID can target the local swarm.\n\n" +
		"1. Check the paired number with `nex_swarm_join(action=\"list\", peer=...)`. An empty list is a valid reply.\n" +
		"2. Initialize with `host_peer` and `placement_policy=\"local_only\"`. Confirm `attached=true` and save `swarm_id` as `remote_id`.\n" +
		"3. Read `nex_worker_manage(action=\"models\", swarm_id=remote_id)`, create the task there, then call `nex_worker_spawn(swarm_id=remote_id, transport=\"local\", ...)`. Local here means the Antigravity host. For a requested model, pin its catalog ID and disable spillover.\n" +
		"4. Use `remote_id` for status, artifact reads, review, resolution and finish. Detach with `nex_swarm_join(action=\"leave\", swarm_id=remote_id)`. Close any local swarm separately.\n\n"
	body = strings.Replace(body, "## Step 3 —", remoteGuide+"## Step 3 —", 1)

	// Update Step 3 pool spawn example to Codex models instead of flash-lite/flash-next.
	body = strings.ReplaceAll(body, `{"name": "ver-opus-low", "role": "verifier", "model": "cross-family verifier", "n": 1, "start_parked": true, "brief": "Tier-matched Anthropic witness (trivial/standard)"},`, `{"name": "ver-primary", "role": "verifier", "model": "auto", "n": 1, "start_parked": true, "brief": "Cross-family / distinct-checkpoint witness (trivial/standard)"},`)
	body = strings.ReplaceAll(body, `{"name": "ver-flash", "role": "verifier", "model": "auto:standard", "n": 1, "start_parked": true, "brief": "Tier-matched Google witness (trivial/standard)"},`, `{"name": "ver-codex", "role": "verifier", "model": "auto:standard", "n": 1, "start_parked": true, "brief": "Tier-matched Codex witness (trivial/standard)"},`)

	return "---\n" + strings.TrimSpace(fm) + "\n---\n\n" + strings.TrimSpace(body) + "\n"
}

func splitYAMLFrontmatter(raw string) (string, string) {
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

func marshalCanonicalJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func normalizeTrailingNewline(raw []byte) []byte {
	trimmed := bytes.TrimRight(raw, "\r\n")
	out := make([]byte, len(trimmed)+1)
	copy(out, trimmed)
	out[len(trimmed)] = '\n'
	return out
}

func sortedKeys(m map[string][]byte) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func normalizeSingleLine(s string) string {
	return strings.Join(strings.Fields(strings.TrimSpace(s)), " ")
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}
