// Command cursor-gen deterministically generates the Cursor plugin bundle under
// cursor/ from the shipped Nectere manifests in agents/, skills/nectere/,
// rules/nectere-routing.md, assets/logo.svg, plugin.json, and .runtime_version.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/internal/profiletext"
	"gopkg.in/yaml.v3"
)

var cursorManagedDirs = []string{".cursor-plugin", "agents", "assets", "hooks", "rules", "skills"}

var (
	rePublicGoogleModel = regexp.MustCompile(`\b(?:claude-[0-9.]+-opus-(?:low|medium|high|max)|flash-lite|flash-next|pro-next|pro-high|pro-max|opus-(?:low|medium|high|max)|anthropic-3p|google-flash-lite|google-flash|google-pro)\b`)
	reXMLComment        = regexp.MustCompile(`(?s)[ \t]*<!--.*?-->[ \t]*\n?`)
)

type options struct {
	RepoRoot string
	OutDir   string
	Version  string
	Check    bool
}

type authorInfo struct {
	Name  string `json:"name"`
	Email string `json:"email,omitempty"`
}

type rootPluginMeta struct {
	Author     string
	Homepage   string
	Repository string
	Version    string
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

type rawAgentFrontmatter struct {
	Name                    string   `yaml:"name"`
	Description             string   `yaml:"description"`
	Tools                   []string `yaml:"tools"`
	MainAgent               bool     `yaml:"mainAgent"`
	Subagent                bool     `yaml:"subagent"`
	Hidden                  bool     `yaml:"hidden"`
	DefaultRole             string   `yaml:"default_role"`
	QuotaClass              string   `yaml:"quota_class"`
	DefaultPermissionPolicy string   `yaml:"default_permission_policy"`
	CapabilityTags          []string `yaml:"capability_tags"`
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
				Name string `yaml:"name"`
			} `yaml:"tools"`
		} `yaml:"mixin_config"`
	} `yaml:"agent_config"`
}

type promptSection struct {
	Title   string
	Content string
}

type agentSpec struct {
	Name                    string
	Description             string
	RawAgentJSON            []byte
	MainAgent               bool
	Subagent                bool
	Hidden                  bool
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
	PromptSections          []promptSection
}

type cursorPluginManifest struct {
	Name        string     `json:"name"`
	DisplayName string     `json:"displayName"`
	Version     string     `json:"version"`
	Description string     `json:"description"`
	Author      authorInfo `json:"author"`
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

type cursorMCPConfig struct {
	MCPServers map[string]cursorMCPServer `json:"mcpServers"`
}

type cursorMCPServer struct {
	Type    string            `json:"type"`
	Command string            `json:"command"`
	Args    []string          `json:"args"`
	Env     map[string]string `json:"env"`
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

func main() {
	opts := parseFlags()
	if err := run(opts); err != nil {
		fmt.Fprintf(os.Stderr, "cursor-gen: %v\n", err)
		os.Exit(1)
	}
}

func parseFlags() options {
	var opts options
	flag.StringVar(&opts.RepoRoot, "repo", ".", "path to nectere repository root")
	flag.StringVar(&opts.OutDir, "out", "", "output cursor plugin directory (defaults to <repo>/cursor)")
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
		outDir = filepath.Join(repoRoot, "cursor")
	} else if outDir, err = filepath.Abs(outDir); err != nil {
		return fmt.Errorf("resolve out dir: %w", err)
	}

	files, err := Generate(repoRoot, opts.Version)
	if err != nil {
		return err
	}
	if opts.Check {
		return checkDir(outDir, files, cursorManagedDirs)
	}
	if err := writeDir(outDir, files, cursorManagedDirs); err != nil {
		return err
	}
	fmt.Printf("cursor-gen: wrote %d files to %s\n", len(files), outDir)
	return nil
}

// Generate computes the deterministic map of relative-path -> file contents for
// the Cursor plugin bundle under cursor/.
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
	for i := range agents {
		agents[i].Description = rewriteDescriptionForCursor(agents[i].Description)
	}

	rawSkill, err := os.ReadFile(filepath.Join(repoRoot, "skills", "nectere", "SKILL.md"))
	if err != nil {
		return nil, fmt.Errorf("read skills/nectere/SKILL.md: %w", err)
	}
	rawRule, err := os.ReadFile(filepath.Join(repoRoot, "rules", "nectere-routing.md"))
	if err != nil {
		return nil, fmt.Errorf("read rules/nectere-routing.md: %w", err)
	}
	logoSVG, err := os.ReadFile(filepath.Join(repoRoot, "assets", "logo.svg"))
	if err != nil {
		return nil, fmt.Errorf("read assets/logo.svg: %w", err)
	}

	files := make(map[string][]byte, 10+len(agents))

	pluginBytes, err := marshalCanonicalJSON(buildPluginManifest(version, meta, agents))
	if err != nil {
		return nil, err
	}
	files[".cursor-plugin/plugin.json"] = pluginBytes

	mcpBytes, err := marshalCanonicalJSON(buildMCPConfig())
	if err != nil {
		return nil, err
	}
	files[".mcp.json"] = mcpBytes

	hooksBytes, err := marshalCanonicalJSON(buildHooksConfig())
	if err != nil {
		return nil, err
	}
	files["hooks/hooks.json"] = hooksBytes

	ruleBytes, err := adaptRuleForCursor(string(rawRule))
	if err != nil {
		return nil, err
	}
	files["rules/nectere-routing.mdc"] = ruleBytes
	files["assets/logo.svg"] = normalizeTrailingNewline(sanitizeSVGComments(logoSVG))

	files["skills/nectere/SKILL.md"] = []byte(adaptSkillForCursor(string(rawSkill), agents))
	if err := addAdaptedSkillReferences(repoRoot, files, agents); err != nil {
		return nil, err
	}

	// Style #3 exec agents keep raw command_spec agent.json so Config.AgentsDir /
	// swarm.LoadAgentRegistry resolves executable binaries without exposing exec
	// roles as Cursor LLM subagents.
	for _, a := range agents {
		if a.IsExecutable {
			files[filepath.ToSlash(filepath.Join("agents", a.Name, "agent.json"))] = normalizeTrailingNewline(a.RawAgentJSON)
			continue
		}
		rendered, err := renderCursorAgentMD(a)
		if err != nil {
			return nil, fmt.Errorf("render agents/%s.md: %w", a.Name, err)
		}
		files[filepath.ToSlash(filepath.Join("agents", a.Name+".md"))] = rendered
	}

	return files, nil
}

func sanitizeSVGComments(raw []byte) []byte {
	cleaned := reXMLComment.ReplaceAll(raw, nil)
	return bytes.TrimSpace(cleaned)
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

func parseAuthor(raw string) authorInfo {
	s := strings.TrimSpace(raw)
	if s == "" {
		return authorInfo{Name: "Will Beebe"}
	}
	if lt := strings.IndexByte(s, '<'); lt >= 0 {
		if gt := strings.IndexByte(s[lt:], '>'); gt > 1 {
			name := strings.TrimSpace(s[:lt])
			email := strings.TrimSpace(s[lt+1 : lt+gt])
			if name == "" {
				name = email
			}
			return authorInfo{Name: name, Email: email}
		}
	}
	return authorInfo{Name: s}
}

func loadAgents(repoRoot string) ([]agentSpec, error) {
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

	out := make([]agentSpec, 0, len(slugs))
	for _, slug := range slugs {
		spec, err := loadSingleAgent(repoRoot, slug)
		if err != nil {
			return nil, err
		}
		out = append(out, spec)
	}
	return out, nil
}

func loadSingleAgent(repoRoot, slug string) (agentSpec, error) {
	agentDir := filepath.Join(repoRoot, "agents", slug)
	rawJSON, jsonErr := os.ReadFile(filepath.Join(agentDir, "agent.json"))
	if jsonErr != nil {
		if !os.IsNotExist(jsonErr) {
			return agentSpec{}, fmt.Errorf("read agents/%s/agent.json: %w", slug, jsonErr)
		}
		rawMD, mdErr := os.ReadFile(filepath.Join(agentDir, "agent.md"))
		if mdErr != nil {
			return agentSpec{}, fmt.Errorf("read agents/%s/agent.md: %w", slug, mdErr)
		}
		rawMD = profiletext.ForHostRender(slug, rawMD)
		fmStr, body := splitYAMLFrontmatter(string(rawMD))
		var fm rawAgentFrontmatter
		if err := yaml.Unmarshal([]byte(fmStr), &fm); err != nil {
			return agentSpec{}, fmt.Errorf("parse agents/%s/agent.md frontmatter: %w", slug, err)
		}
		name := strings.TrimSpace(fm.Name)
		if name == "" {
			name = slug
		}
		spec := agentSpec{
			Name:                    name,
			Description:             normalizeSingleLine(fm.Description),
			MainAgent:               fm.MainAgent,
			Subagent:                fm.Subagent,
			Hidden:                  fm.Hidden,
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
		if body = strings.TrimSpace(body); body != "" {
			spec.PromptSections = append(spec.PromptSections, promptSection{Content: body})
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
		Description:             normalizeSingleLine(aj.Description),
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
		spec.ExecProtocol = strings.TrimSpace(aj.CommandSpec.Protocol)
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
			if ps.Custom == nil || strings.TrimSpace(ps.Custom.Content) == "" {
				continue
			}
			spec.PromptSections = append(spec.PromptSections, promptSection{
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
				rawMD = profiletext.ForHostRender(slug, rawMD)
				_, body := splitYAMLFrontmatter(string(rawMD))
				if body = strings.TrimSpace(body); body != "" {
					spec.PromptSections = append(spec.PromptSections, promptSection{Content: body})
					break
				}
			}
		}
	}
	if spec.DefaultRole == "" {
		spec.DefaultRole = inferDefaultRole(spec)
	}
	return spec, nil
}

func isMutatingBuiltinTool(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "write_file", "edit_file", "run_command", "write_to_file", "replace_file_content", "multi_replace_file_content":
		return true
	default:
		return false
	}
}

func inferDefaultRole(a agentSpec) string {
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

func cursorAgentModel(spec agentSpec) string {
	if strings.EqualFold(strings.TrimSpace(spec.ConfiguredModel), "flash-lite") ||
		strings.EqualFold(strings.TrimSpace(spec.QuotaClass), "trivial") ||
		spec.Name == "micro-shard-scout" || spec.Name == "context-compactor-reducer" {
		return "fast"
	}
	return "inherit"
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

func rewriteDescriptionForCursor(desc string) string {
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
	out = rewriteModelAndToolTokensForCursor(out)
	return normalizeSingleLine(out)
}

func translatePromptForCursor(agentName, text string) string {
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

	out := rewriteModelAndToolTokensForCursor(text)
	return strings.TrimSpace(out)
}

func rewriteModelAndToolTokensForCursor(text string) string {
	phraseReplacer := strings.NewReplacer(
		// MCP schema and server identifiers
		"   - Do NOT waste a turn calling `read_file` on `~/.gemini/antigravity/mcp/nectere_nectere/*.json` schema files -- all exact tool signatures are listed below. Call `call_mcp_tool` directly in parallel with your work.",
		"   - Invoke the `nectere` MCP tools (`nex_*`) directly; do NOT search for external MCP schema files.",
		"Do NOT read `~/.gemini/antigravity/mcp/nectere_nectere/*.json` schemas -- invoke `call_mcp_tool` directly.",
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
		"(`nectere` MCP server)", "(`nectere` MCP server)",
		"call `call_mcp_tool` directly", "invoke `nex_*` MCP tools directly",
		"Call `call_mcp_tool` directly", "Invoke `nex_*` MCP tools directly",
		"invoke `call_mcp_tool` directly", "invoke `nex_*` MCP tools directly",
		"`call_mcp_tool`", "the `nectere` MCP tools (`nex_*`)",
		"call_mcp_tool", "nectere MCP tools",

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
	)
	out := phraseReplacer.Replace(text)

	out = rePublicGoogleModel.ReplaceAllStringFunc(out, func(tok string) string {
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
	return out
}

func buildCursorAgentBody(spec agentSpec, sections []string) string {
	var b strings.Builder
	for i, sec := range sections {
		if i > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString(sec)
	}
	b.WriteString("\n\n## Cursor Harness Runtime Note\n\n")
	fmt.Fprintf(&b, "- **Subagent Profile & Role:** `model = %q`, `readonly = %t`, `is_background = false`, `default_role = %q`",
		cursorAgentModel(spec), !spec.HasMutatingTool, spec.DefaultRole)
	if spec.QuotaClass != "" {
		fmt.Fprintf(&b, ", `quota_class = %q`", spec.QuotaClass)
	}
	b.WriteString(".\n")
	b.WriteString("- **MCP Transport:** Invoke `nex_*` tools directly on the `nectere` MCP server (stdio via `${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp` with `nectere-hook --format=cursor` signing and 30s single-use `args_sha256` ticket fallback for interactive Cursor sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `CURSOR_CONFIG_DIR/mcp.json` when spawned by `internal/harness/cursor`).\n")
	return strings.TrimSpace(b.String())
}

func renderCursorAgentMD(spec agentSpec) ([]byte, error) {
	fm := cursorAgentFrontmatter{
		Name:         spec.Name,
		Description:  spec.Description,
		Model:        cursorAgentModel(spec),
		Readonly:     !spec.HasMutatingTool,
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

	sections := make([]string, 0, len(spec.PromptSections))
	for _, sec := range spec.PromptSections {
		block := translatePromptForCursor(spec.Name, sec.Content)
		if block == "" {
			continue
		}
		if sec.Title != "" {
			sections = append(sections, "## "+sec.Title+"\n\n"+block)
		} else {
			sections = append(sections, block)
		}
	}
	body := buildCursorAgentBody(spec, sections)

	var out bytes.Buffer
	out.WriteString("---\n")
	out.Write(bytes.TrimRight(fmBuf.Bytes(), "\n"))
	out.WriteString("\n---\n\n")
	out.WriteString(body)
	out.WriteByte('\n')
	return out.Bytes(), nil
}

func buildPluginManifest(version string, meta rootPluginMeta, _ []agentSpec) cursorPluginManifest {
	desc := "Run coordinated multi-agent swarms directly inside Cursor. Launch parallel specialist agents in one shared codebase without worktree sprawl, share single-flight builds and tests, adapt graphs mid-flight, and verify deliverables with independent cross-family reviewers."
	return cursorPluginManifest{
		Name:        "cursor-nectere",
		DisplayName: "Nectere",
		Version:     version,
		Description: desc,
		Author:      parseAuthor(meta.Author),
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
}

func buildMCPConfig() cursorMCPConfig {
	return cursorMCPConfig{
		MCPServers: map[string]cursorMCPServer{
			"nectere": {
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
}

func buildHooksConfig() cursorHooksConfig {
	return cursorHooksConfig{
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
}

func adaptRuleForCursor(raw string) ([]byte, error) {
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
	body = rewriteModelAndToolTokensForCursor(body)

	var out bytes.Buffer
	out.WriteString("---\n")
	out.Write(bytes.TrimRight(fmBuf.Bytes(), "\n"))
	out.WriteString("\n---\n\n")
	out.WriteString(strings.TrimSpace(body))
	out.WriteByte('\n')
	return out.Bytes(), nil
}

func adaptSkillForCursor(raw string, agents []agentSpec) string {
	fm, body := splitYAMLFrontmatter(raw)
	fm = strings.ReplaceAll(fm, "live AuxPane visualization", "SEP-1865 MCP Apps, standalone browser dashboard & transcript visualization")
	body = strings.ReplaceAll(body, "\r\n", "\n")

	llmCount, execCount := countAgentKinds(agents)
	catalogSummary := fmt.Sprintf("Full %d-agent catalog (`%d` LLM `.md` subagents + `%d` Style #3 `agent.json` exec manifests): [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · repo docs: `docs/WAVE0_SCALE_PROFILES.md` · `docs/WAVE1_SUMMARY.md` · `docs/WAVE2_SUMMARY.md`.", len(agents), llmCount, execCount)

	replacements := []struct {
		old string
		new string
	}{
		{
			"via the `nectere_nectere` MCP server (**`27` `nex_*` MCP tools**):",
			"via the `nectere` MCP server (**`31` `nex_*` MCP tools** — stdio `${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=cursor` and `NECTERE_AUTO_DAEMON=1` for interactive Cursor sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `CURSOR_CONFIG_DIR/mcp.json` for spawned headless Cursor CLI workers):",
		},
		{
			"via the `nectere_nectere` MCP server (**`29` `nex_*` MCP tools**):",
			"via the `nectere` MCP server (**`31` `nex_*` MCP tools** — stdio `${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=cursor` and `NECTERE_AUTO_DAEMON=1` for interactive Cursor sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `CURSOR_CONFIG_DIR/mcp.json` for spawned headless Cursor CLI workers):",
		},
		{
			"via the `nectere_nectere` MCP server (**`31` `nex_*` MCP tools**):",
			"via the `nectere` MCP server (**`31` `nex_*` MCP tools** — stdio `${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=cursor` and `NECTERE_AUTO_DAEMON=1` for interactive Cursor sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `CURSOR_CONFIG_DIR/mcp.json` for spawned headless Cursor CLI workers):",
		},
		{
			"waking idle members via debounced Language Server notifications.",
			"waking idle members via Cursor CLI driver wake notifications (or Comlink v3 peer notifications).",
		},
		{
			"> **Do NOT invoke Antigravity's built-in `swarm` tool** during a `/nectere` session. Use only `nex_*` tools.",
			"> **Do NOT bypass Nexum with ad-hoc subagent loops** during a `/nectere` session. Use only `nex_*` MCP tools.",
		},
		{
			"> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
			"> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · repo docs: `docs/CURSOR_DRIVER.md` · `docs/WAVE0_SCALE_PROFILES.md` · `docs/WAVE1_SUMMARY.md` · `docs/WAVE2_SUMMARY.md`.",
		},
		{
			"   - `PreToolUse` automatically signs caller identity and attaches active `workspace_uris`.",
			"   - `preToolUse` / `beforeMCPExecution` (`${CURSOR_PLUGIN_ROOT}/bin/nectere-hook --format=cursor`) automatically signs caller identity (`updated_input` HMAC signing + 30s single-use `args_sha256` ticket fallback via `POST /api/hooks/cursor-pre-tool`) and attaches `workspace_uris`; spawned headless Cursor workers authenticate directly with `Authorization: Bearer nexexec1.*` on `/mcp`.",
		},
		{
			"2. **Immediately share the clickable AuxPane link:**\n   - `[Open Nectere Board](sidecar://nectere/dag_runner/?view=aux)` — AuxPane distinguishes `↩ superseded` and `bypassed` tasks cleanly from active failures.",
			"2. **Surface the live standalone Board & Transcript Viewer URL (`dag-ctl daemon url --host cursor`):**\n   - Share `http://127.0.0.1:<port>/?token=<token>[&swarm=<swarm_id>]` alongside inline SEP-1865 MCP Apps (`ui://nectere/*`) cards (`GET /api/driver` and `GET /api/transcripts/{conv_id}` power the browser transcript viewer modal; distinguishes `↩ superseded` and `bypassed` tasks cleanly from active failures).",
		},
		{
			"3. **Final report:** Summarize verified deliverables, Accord outcomes, and offline verification via AuxPane **Proofs** or `dag-ctl swarm verify --recursive <swarm_id>` (`swarm tree`, `swarm prune`).",
			"3. **Final report:** Summarize verified deliverables, Accord outcomes, and offline verification via the browser dashboard **Proofs** tab or `dag-ctl swarm verify --recursive <swarm_id>` (`swarm tree`, `swarm prune`).",
		},
		{
			"- Run `>=2` reviewers spanning Anthropic + Google (`default_witness_strategy: \"cross_family\"`, `default_witness_count: 2`), `1:2–4` verifier-to-worker ratio, tier-matched by task cost (`opus-low` + `flash-next` for `trivial`/`standard`, `opus-medium` + `flash-next` for `complex`, `opus-high` + `pro-next` for `critical`, optional `opus-max`).",
			"- Run `>=2` reviewers spanning distinct model families (`default_witness_strategy: \"cross_family\"`, `default_witness_count: 2`, enabled natively by Cursor's multi-vendor catalog via `CrossFamilyNative: true`), `1:2–4` verifier-to-worker ratio, tier-matched by task cost (`gemini-3-flash` + `claude-4.6-sonnet` / `claude-4.6-opus-max` across `composer`, `google`, `anthropic`, `openai` families).",
		},
		{
			"Full 42-agent catalog and scale profiles: [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
			catalogSummary,
		},
		{
			"Full 38-agent catalog and scale profiles: [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
			catalogSummary,
		},
	}
	for _, r := range replacements {
		body = strings.ReplaceAll(body, r.old, r.new)
	}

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

	body = rewriteModelAndToolTokensForCursor(body)
	return "---\n" + strings.TrimSpace(fm) + "\n---\n\n" + strings.TrimSpace(body) + "\n"
}

func addAdaptedSkillReferences(repoRoot string, files map[string][]byte, agents []agentSpec) error {
	refDir := filepath.Join(repoRoot, "skills", "nectere", "references")
	entries, err := os.ReadDir(refDir)
	if err != nil {
		return fmt.Errorf("read skills/nectere/references: %w", err)
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".md") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(refDir, e.Name()))
		if err != nil {
			return fmt.Errorf("read reference %s: %w", e.Name(), err)
		}
		adapted := adaptSkillReferenceForCursor(e.Name(), string(raw), agents)
		files[filepath.ToSlash(filepath.Join("skills", "nectere", "references", e.Name()))] = []byte(adapted)
	}
	return nil
}

func adaptSkillReferenceForCursor(name, raw string, agents []agentSpec) string {
	body := strings.ReplaceAll(raw, "\r\n", "\n")
	switch name {
	case "routing-and-cascades.md":
		return buildCursorRoutingReference()
	case "specialist-agents-and-scale.md":
		llmCount, execCount := countAgentKinds(agents)
		replacer := strings.NewReplacer(
			"[WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md)", "`docs/WAVE0_SCALE_PROFILES.md`",
			"[WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md)", "`docs/WAVE1_SUMMARY.md`",
			"[WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md)", "`docs/WAVE2_SUMMARY.md`",
			"`PROCEED_IN_SANDBOX`", "`approval / sandbox` policy",
			"PROCEED_IN_SANDBOX", "sandboxed execution",
			"no `agents/<slug>/agent.md` duplicates; portable docs stay in `agents_portable/`", fmt.Sprintf("%d flat `agents/<slug>.md` subagent profiles alongside %d Style #3 `agents/<slug>/agent.json` manifests", llmCount, execCount),
		)
		body = replacer.Replace(body)
	case "workspace-bus-and-accords.md":
		replacer := strings.NewReplacer(
			"# Peer Workspace Bus & Governance Reference (Antigravity)", "# Peer Workspace Bus & Governance Reference (Cursor)",
			"**Comlink v2**", "**Comlink v3**",
			"Comlink v2 federation peers", "Comlink v3 federation peers",
			"`SessionStart` / `PreInvocation`", "`sessionStart` / `beforeSubmitPrompt` / `preToolUse`",
			"`PostToolUse`", "`postToolUse` / `afterFileEdit`",
		)
		body = replacer.Replace(body)
	}
	body = rewriteModelAndToolTokensForCursor(body)
	return strings.TrimSpace(body) + "\n"
}

func buildCursorRoutingReference() string {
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

func writeDir(outDir string, files map[string][]byte, managedDirs []string) error {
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

func checkDir(outDir string, files map[string][]byte, managedDirs []string) error {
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
