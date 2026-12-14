// Command claude-gen deterministically generates the Claude plugin bundle under
// claude/ (Claude Code CLI, Desktop, VS Code, .mcpb v0.3 manifest, and Desktop
// config example) plus root .claude-plugin/marketplace.json from the shipped
// Nectere manifests in agents/, agents_portable/, skills/nectere/,
// assets/logo.svg, plugin.json, and .runtime_version.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/WillBeebe/nectere/cmd/claude-gen/internal/plugingen"
	"gopkg.in/yaml.v3"
)

var claudeManagedDirs = []string{".claude-plugin", "agents", "assets", "hooks", "mcpb", "skills"}

const (
	claudePreToolMatcher       = `mcp__.*nectere.*|.*nex_.*`
	claudePostToolMatcher      = `Write|Edit|MultiEdit|NotebookEdit|Bash|mcp__.*nectere.*|.*nex_.*`
	claudePostFailureMatcher   = `mcp__.*nectere.*|.*nex_.*`
	claudeReadOnlyDisallowList = "Edit, Write, NotebookEdit"
)

type options struct {
	RepoRoot       string
	OutDir         string
	MarketplaceOut string
	Version        string
	Check          bool
}

type claudePluginManifest struct {
	Name        string               `json:"name"`
	Version     string               `json:"version"`
	Description string               `json:"description"`
	Author      plugingen.AuthorInfo `json:"author"`
	Homepage    string               `json:"homepage"`
	Repository  string               `json:"repository"`
	Keywords    []string             `json:"keywords"`
	Skills      string               `json:"skills"`
	Agents      []string             `json:"agents"`
	Hooks       string               `json:"hooks"`
	MCPServers  string               `json:"mcpServers"`
}

type claudeMarketplaceManifest struct {
	Name        string                   `json:"name"`
	Version     string                   `json:"version"`
	Description string                   `json:"description"`
	Owner       plugingen.AuthorInfo     `json:"owner"`
	Plugins     []claudeMarketplaceEntry `json:"plugins"`
}

type claudeMarketplaceEntry struct {
	Name        string               `json:"name"`
	Source      string               `json:"source"`
	Description string               `json:"description"`
	Version     string               `json:"version"`
	Author      plugingen.AuthorInfo `json:"author"`
	Homepage    string               `json:"homepage"`
	Repository  string               `json:"repository"`
	Category    string               `json:"category"`
	Keywords    []string             `json:"keywords"`
}

type claudeMCPConfig struct {
	MCPServers map[string]claudeMCPServer `json:"mcpServers"`
}

type claudeMCPServer struct {
	Type    string            `json:"type"`
	Command string            `json:"command"`
	Args    []string          `json:"args"`
	Env     map[string]string `json:"env"`
}

type claudeDesktopConfig struct {
	MCPServers map[string]claudeDesktopMCPServer `json:"mcpServers"`
}

type claudeDesktopMCPServer struct {
	Command string            `json:"command"`
	Args    []string          `json:"args"`
	Env     map[string]string `json:"env"`
}

type claudeMCPBManifest struct {
	ManifestVersion string               `json:"manifest_version"`
	Name            string               `json:"name"`
	DisplayName     string               `json:"display_name"`
	Version         string               `json:"version"`
	Description     string               `json:"description"`
	Author          plugingen.AuthorInfo `json:"author"`
	Homepage        string               `json:"homepage"`
	Repository      claudeMCPBRepository `json:"repository"`
	Keywords        []string             `json:"keywords"`
	Compatibility   claudeMCPBCompat     `json:"compatibility"`
	Server          claudeMCPBServer     `json:"server"`
}

type claudeMCPBRepository struct {
	Type string `json:"type"`
	URL  string `json:"url"`
}

type claudeMCPBCompat struct {
	Platforms []string `json:"platforms"`
}

type claudeMCPBServer struct {
	Type       string              `json:"type"`
	EntryPoint string              `json:"entry_point"`
	MCPConfig  claudeMCPBMCPConfig `json:"mcp_config"`
}

type claudeMCPBMCPConfig struct {
	Command           string                           `json:"command"`
	Args              []string                         `json:"args"`
	Env               map[string]string                `json:"env"`
	PlatformOverrides map[string]claudeMCPBMCPConfigOS `json:"platform_overrides,omitempty"`
}

type claudeMCPBMCPConfigOS struct {
	Command string            `json:"command,omitempty"`
	Args    []string          `json:"args,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
}

// claudeHooksConfig models Claude Code's nested hooks.json format where each
// event maps to matcher groups wrapping hooks[] entries.
type claudeHooksConfig struct {
	Description string                              `json:"description,omitempty"`
	Hooks       map[string][]claudeHookMatcherGroup `json:"hooks"`
}

type claudeHookMatcherGroup struct {
	Matcher string            `json:"matcher,omitempty"`
	Hooks   []claudeHookEntry `json:"hooks"`
}

type claudeHookEntry struct {
	Type    string `json:"type"`
	Command string `json:"command"`
	Timeout int    `json:"timeout,omitempty"`
}

type claudeAgentFrontmatter struct {
	Name            string `yaml:"name"`
	Description     string `yaml:"description"`
	Model           string `yaml:"model"`
	Effort          string `yaml:"effort"`
	PermissionMode  string `yaml:"permissionMode,omitempty"`
	DisallowedTools string `yaml:"disallowedTools,omitempty"`
}

func main() {
	opts := parseFlags()
	if err := run(opts); err != nil {
		fmt.Fprintf(os.Stderr, "claude-gen: %v\n", err)
		os.Exit(1)
	}
}

func parseFlags() options {
	var opts options
	flag.StringVar(&opts.RepoRoot, "repo", ".", "path to nectere repository root")
	flag.StringVar(&opts.OutDir, "out", "", "output claude plugin directory (defaults to <repo>/claude)")
	flag.StringVar(&opts.MarketplaceOut, "marketplace", "", "output marketplace.json path (defaults to <repo>/.claude-plugin/marketplace.json when -out is default)")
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
	defaultOut := strings.TrimSpace(opts.OutDir) == ""
	outDir := opts.OutDir
	if defaultOut {
		outDir = filepath.Join(repoRoot, "claude")
	} else if outDir, err = filepath.Abs(outDir); err != nil {
		return fmt.Errorf("resolve out dir: %w", err)
	}

	marketplacePath := strings.TrimSpace(opts.MarketplaceOut)
	if marketplacePath != "" {
		if marketplacePath, err = filepath.Abs(marketplacePath); err != nil {
			return fmt.Errorf("resolve marketplace path: %w", err)
		}
	} else if defaultOut {
		marketplacePath = filepath.Join(repoRoot, ".claude-plugin", "marketplace.json")
	}

	files, err := Generate(repoRoot, opts.Version)
	if err != nil {
		return err
	}

	var mpFiles map[string][]byte
	if marketplacePath != "" {
		mpBytes, err := GenerateMarketplace(repoRoot, opts.Version)
		if err != nil {
			return err
		}
		mpFiles = map[string][]byte{filepath.Base(marketplacePath): mpBytes}
	}

	if opts.Check {
		if err := plugingen.CheckDir(outDir, files, claudeManagedDirs); err != nil {
			return err
		}
		if marketplacePath != "" {
			if err := plugingen.CheckDir(filepath.Dir(marketplacePath), mpFiles, nil); err != nil {
				return err
			}
		}
		return nil
	}

	if err := plugingen.WriteDir(outDir, files, claudeManagedDirs); err != nil {
		return err
	}
	if marketplacePath != "" {
		if err := plugingen.WriteDir(filepath.Dir(marketplacePath), mpFiles, nil); err != nil {
			return err
		}
		fmt.Printf("claude-gen: wrote %d files to %s and %s\n", len(files), outDir, marketplacePath)
		return nil
	}
	fmt.Printf("claude-gen: wrote %d files to %s\n", len(files), outDir)
	return nil
}

func resolveMetaAndVersion(repoRoot, versionOverride string) (plugingen.RootPluginMeta, string, error) {
	meta, err := plugingen.LoadRootPluginMeta(repoRoot)
	if err != nil {
		return plugingen.RootPluginMeta{}, "", err
	}
	version := strings.TrimSpace(versionOverride)
	if version == "" {
		version = meta.Version
	}
	if version == "" {
		return plugingen.RootPluginMeta{}, "", errors.New("missing plugin version in .runtime_version and plugin.json")
	}
	return meta, version, nil
}

// GenerateMarketplace computes the deterministic root .claude-plugin/marketplace.json
// bytes indexing claude-nectere with source "./claude".
func GenerateMarketplace(repoRoot, versionOverride string) ([]byte, error) {
	meta, version, err := resolveMetaAndVersion(repoRoot, versionOverride)
	if err != nil {
		return nil, err
	}
	agents, err := plugingen.LoadAgents(repoRoot)
	if err != nil {
		return nil, err
	}
	if len(agents) == 0 {
		return nil, fmt.Errorf("no agents discovered under %s", filepath.Join(repoRoot, "agents"))
	}
	return plugingen.MarshalCanonicalJSON(buildMarketplaceManifest(version, meta, agents))
}

// Generate computes the deterministic map of relative-path -> file contents for
// the Claude plugin bundle under claude/.
func Generate(repoRoot, versionOverride string) (map[string][]byte, error) {
	meta, version, err := resolveMetaAndVersion(repoRoot, versionOverride)
	if err != nil {
		return nil, err
	}

	agents, err := plugingen.LoadAgents(repoRoot)
	if err != nil {
		return nil, err
	}
	if len(agents) == 0 {
		return nil, fmt.Errorf("no agents discovered under %s", filepath.Join(repoRoot, "agents"))
	}
	for i := range agents {
		agents[i].Description = rewriteDescriptionForClaude(agents[i].Description)
	}

	rawSkill, err := os.ReadFile(filepath.Join(repoRoot, "skills", "nectere", "SKILL.md"))
	if err != nil {
		return nil, fmt.Errorf("read skills/nectere/SKILL.md: %w", err)
	}
	logoSVG, err := os.ReadFile(filepath.Join(repoRoot, "assets", "logo.svg"))
	if err != nil {
		return nil, fmt.Errorf("read assets/logo.svg: %w", err)
	}

	files := make(map[string][]byte, 12+len(agents))

	pluginBytes, err := plugingen.MarshalCanonicalJSON(buildPluginManifest(version, meta, agents))
	if err != nil {
		return nil, err
	}
	files[".claude-plugin/plugin.json"] = pluginBytes

	mcpBytes, err := plugingen.MarshalCanonicalJSON(buildMCPConfig())
	if err != nil {
		return nil, err
	}
	files[".mcp.json"] = mcpBytes

	desktopBytes, err := plugingen.MarshalCanonicalJSON(buildDesktopConfigExample())
	if err != nil {
		return nil, err
	}
	files["claude_desktop_config.example.json"] = desktopBytes

	mcpbBytes, err := plugingen.MarshalCanonicalJSON(buildMCPBManifest(version, meta))
	if err != nil {
		return nil, err
	}
	files["mcpb/manifest.json"] = mcpbBytes

	hooksBytes, err := plugingen.MarshalCanonicalJSON(buildHooksConfig())
	if err != nil {
		return nil, err
	}
	files["hooks/hooks.json"] = hooksBytes

	files["assets/logo.svg"] = plugingen.NormalizeTrailingNewline(logoSVG)
	files["skills/nectere/SKILL.md"] = []byte(adaptSkillForClaude(string(rawSkill)))
	if err := addAdaptedSkillReferences(repoRoot, files); err != nil {
		return nil, err
	}

	// Style #3 exec agents keep raw command_spec agent.json so Config.AgentsDir /
	// swarm.LoadAgentRegistry resolves bin/nectere-exec without exposing exec roles
	// as Claude LLM subagents.
	plugingen.AddExecAgentManifests(files, agents)
	for _, a := range agents {
		if a.IsExecutable {
			continue
		}
		rendered, err := renderClaudeAgentMD(a)
		if err != nil {
			return nil, fmt.Errorf("render agents/%s.md: %w", a.Name, err)
		}
		files[filepath.ToSlash(filepath.Join("agents", a.Name+".md"))] = rendered
	}

	return files, nil
}

func addAdaptedSkillReferences(repoRoot string, files map[string][]byte) error {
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
		adapted := adaptSkillReferenceForClaude(e.Name(), string(raw))
		files[filepath.ToSlash(filepath.Join("skills", "nectere", "references", e.Name()))] = []byte(adapted)
	}
	return nil
}

func claudeRewriteProfile() plugingen.RewriteProfile {
	return plugingen.RewriteProfile{
		WriteEditToolsPhrase: "`Write`/`Edit`",
		MutatingToolsPhrase:  "`Write`, `Edit`, `Bash`",
		EditToolPhrase:       "`Edit`",
		EditToolPlain:        "Edit",
		MiniTierPhrase:       "Claude Haiku tier",
		ComplexTierPhrase:    "Claude Opus complex tier",
		DefaultModelFallback: "sonnet",
		TrivialModel:         "haiku",
		StandardModel:        "sonnet",
		ComplexModel:         "opus",
		CriticalModel:        "opus",
		VerifierModel:        "distinct-checkpoint or cross-family verifier",
		VerifierQuotaPhrase:  "cross-family verifier quota",
		CompoundPairs: []string{
			"opus-low/med/high", "distinct-checkpoint / cross-family verifiers",
			"opus-low/medium/high", "distinct-checkpoint / cross-family verifiers",
			"`replace_file_content`", "`Edit`",
			"`multi_replace_file_content`", "`Edit`/`MultiEdit`",
			"`write_to_file`", "`Write`",
			"replace_file_content", "Edit",
			"multi_replace_file_content", "Edit/MultiEdit",
			"write_to_file", "Write",
			"swarm_manage", "native subagent tools",
		},
		ExtraPostPairs: []string{
			"${PLUGIN_ROOT}", "${CLAUDE_PLUGIN_ROOT}",
			"`read_file`", "`Read`",
			"read-only file inspection", "`Read`/`Grep`/`Glob`",
			"file inspection", "Read/Grep/Glob",
		},
	}
}

func claudeAgentModel(spec plugingen.AgentSpec) string {
	if strings.EqualFold(strings.TrimSpace(spec.ConfiguredModel), "flash-lite") ||
		strings.EqualFold(strings.TrimSpace(spec.QuotaClass), "trivial") ||
		spec.Name == "micro-shard-scout" || spec.Name == "context-compactor-reducer" {
		return "haiku"
	}
	return "inherit"
}

func claudeAgentEffort(spec plugingen.AgentSpec) string {
	if spec.IsExecutable || spec.QuotaClass == "zero_token" {
		return "low"
	}
	if claudeAgentModel(spec) == "haiku" {
		return "low"
	}
	switch strings.ToLower(strings.TrimSpace(spec.ConfiguredModel)) {
	case "flash-lite":
		return "low"
	case "flash", "flash-next":
		return "medium"
	case "pro", "pro-high", "pro-max", "pro-next", "opus", "opus-high", "opus-max":
		return "high"
	}
	switch strings.ToLower(spec.QuotaClass) {
	case "trivial":
		return "low"
	case "standard", "verifier":
		return "medium"
	case "complex", "critical":
		return "high"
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

func rewriteDescriptionForClaude(desc string) string {
	r := strings.NewReplacer(
		"pinned by default to Gemini Pro (pro)", "configured for Claude complex/critical execution (opus / inherit tier)",
		"pinned by default to Gemini Pro Max", "configured for Claude complex/critical execution (opus / inherit tier)",
		"pinned by default to Gemini Pro Next", "configured for Claude complex/critical execution (opus / inherit tier)",
		"pinned to Gemini Pro (pro-high)", "configured for Claude complex/critical execution (opus / inherit tier)",
		"pinned to Gemini Pro (pro)", "configured for Claude complex/critical execution (opus / inherit tier)",
		"pinned by default to Gemini Flash Next", "configured for Claude standard verification (sonnet / inherit tier)",
		"pinned to Gemini Flash Next", "configured for Claude standard execution (sonnet / inherit tier)",
		"pinned by default to Gemini Flash", "configured for Claude standard verification (sonnet / inherit tier)",
		"pinned to Gemini Flash", "configured for Claude standard execution (sonnet / inherit tier)",
		"up to pro-max", "up to opus",
		"Antigravity", "host",
	)
	out := r.Replace(desc)
	out = plugingen.RewriteModelAndToolTokens(out, claudeRewriteProfile())
	return plugingen.NormalizeSingleLine(out)
}

func translatePromptForClaude(agentName, text string) string {
	if agentName == "dag-coordinator" {
		if idx := strings.Index(text, "   Apply `BucketQuotaController`"); idx >= 0 {
			text = strings.TrimRight(text[:idx], "\n") + "\n" +
				"   Apply `host_models.go` Claude tier routing (`annealing_mode: \"balanced\"`, `auto_depth_decay: true`): route atomic read-only `<=3`-file `trivial` leaves to `micro-shard-scout` (`haiku`, `effort: low`); `standard` shards to `sonnet` (`effort: medium`); `complex` shards to `opus` (`effort: medium`); and `critical` bottlenecks to `opus` (`effort: high`). Enforce distinct-checkpoint / cross-family witness separation (`DefaultClaudeEscalationLadder`, `InferClaudeCheckpoint`, `RequireStrictCrossFamily`, Comlink v3 `verifier_farm` when configured); see `docs/CLAUDE_DRIVER.md` and `skills/nectere/references/routing-and-cascades.md`."
		}
	}
	if agentName == "swarm-researcher" {
		const startMarker = "   - Batch-declare orthogonal"
		const endMarker = "\n2. **Primary-Source Rigor:**"
		if sIdx := strings.Index(text, startMarker); sIdx >= 0 {
			if eIdx := strings.Index(text[sIdx:], endMarker); eIdx >= 0 {
				replacement := "   - Batch-declare orthogonal 2–5 min tasks (`nex_task_create(tasks=[...])` with `cost_tier`: `trivial`, `standard`, `complex`, `critical`, `depends_on`, `read_only`, crisp `acceptance_criteria`). Spawn tier-matched distinct-checkpoint or cross-family read-only verifiers FIRST (`start_parked: true`), then cost-tiered Claude workers (`micro-shard-scout` on `haiku` for `<=3`-file `trivial` recon; `sonnet` for `standard`; `opus` for `complex`/`critical`). Honor `RequireStrictCrossFamily` / Comlink v3 `verifier_farm` routing (`docs/CLAUDE_DRIVER.md`). Give workers `<=200 lines` budget on `nex_work_report` with `park: true`."
				text = text[:sIdx] + replacement + text[sIdx+eIdx:]
			}
		}
	}

	out := plugingen.RewriteModelAndToolTokens(text, claudeRewriteProfile())
	return strings.TrimSpace(out)
}

func buildClaudeAgentBody(spec plugingen.AgentSpec, sections []string) string {
	var b strings.Builder
	for i, sec := range sections {
		if i > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString(sec)
	}
	b.WriteString("\n\n## Claude Harness Runtime Note\n\n")
	if !spec.HasMutatingTool {
		fmt.Fprintf(&b, "- **Subagent Profile & Role:** `model = %q`, `effort = %q`, `permissionMode = \"plan\"`, `disallowedTools = %q`, `default_role = %q`",
			claudeAgentModel(spec), claudeAgentEffort(spec), claudeReadOnlyDisallowList, spec.DefaultRole)
	} else {
		fmt.Fprintf(&b, "- **Subagent Profile & Role:** `model = %q`, `effort = %q`, `readonly = false`, `default_role = %q`",
			claudeAgentModel(spec), claudeAgentEffort(spec), spec.DefaultRole)
	}
	if spec.QuotaClass != "" {
		fmt.Fprintf(&b, ", `quota_class = %q`", spec.QuotaClass)
	}
	b.WriteString(".\n")
	b.WriteString("- **MCP Transport:** Invoke `nex_*` tools directly on the `nectere` MCP server (stdio via `${CLAUDE_PLUGIN_ROOT}/bin/nectere-mcp` with `nectere-hook --format=claude PreToolUse` HMAC signing and 30s single-use `args_sha256` ticket fallback via `POST /api/hooks/pre-tool-ticket` for interactive Claude Code sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `--strict-mcp-config` `mcp.json` and `disableAllHooks: true` `settings.json` when spawned by `internal/harness/claude`).\n")
	return strings.TrimSpace(b.String())
}

func renderClaudeAgentMD(spec plugingen.AgentSpec) ([]byte, error) {
	fm := claudeAgentFrontmatter{
		Name:        spec.Name,
		Description: spec.Description,
		Model:       claudeAgentModel(spec),
		Effort:      claudeAgentEffort(spec),
	}
	if !spec.HasMutatingTool {
		fm.PermissionMode = "plan"
		fm.DisallowedTools = claudeReadOnlyDisallowList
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

	sections := spec.RenderSections(translatePromptForClaude)
	body := buildClaudeAgentBody(spec, sections)

	var out bytes.Buffer
	out.WriteString("---\n")
	out.Write(bytes.TrimRight(fmBuf.Bytes(), "\n"))
	out.WriteString("\n---\n\n")
	out.WriteString(body)
	out.WriteByte('\n')
	return out.Bytes(), nil
}

func buildPluginDescription(_ string, _ []plugingen.AgentSpec) string {
	return "Run coordinated multi-agent swarms directly from Claude Code, Claude Desktop, or VS Code. Fan out parallel specialist agents in one shared codebase with exclusive file locks, share single-flight builds and tests, watch live progress in inline cards or the interactive terminal TUI, and gate work on independent reviewers."
}

func claudeKeywords() []string {
	return []string{
		"claude",
		"claude-code",
		"claude-desktop",
		"swarm",
		"multi-agent",
		"nexum",
		"dag",
		"accords",
		"verification",
		"orchestration",
		"mcp",
		"mcp-apps",
	}
}

// claudeAgentPaths lists the rendered LLM subagent files. Claude Code 2.1+
// rejects a directory string for plugin.json "agents"; each entry must be a
// ./-relative path ending in ".md". Style #3 exec manifests (agents/<slug>/agent.json)
// are not Claude subagents and are resolved by the sidecar instead.
func claudeAgentPaths(agents []plugingen.AgentSpec) []string {
	paths := make([]string, 0, len(agents))
	for _, a := range agents {
		if a.IsExecutable {
			continue
		}
		paths = append(paths, "./agents/"+a.Name+".md")
	}
	sort.Strings(paths)
	return paths
}

func buildPluginManifest(version string, meta plugingen.RootPluginMeta, agents []plugingen.AgentSpec) claudePluginManifest {
	return claudePluginManifest{
		Name:        "claude-nectere",
		Version:     version,
		Description: buildPluginDescription(version, agents),
		Author:      plugingen.ParseAuthor(meta.Author),
		Homepage:    meta.Homepage,
		Repository:  meta.Repository,
		Keywords:    claudeKeywords(),
		Skills:      "./skills/",
		Agents:      claudeAgentPaths(agents),
		Hooks:       "./hooks/hooks.json",
		MCPServers:  "./.mcp.json",
	}
}

func buildMarketplaceManifest(version string, meta plugingen.RootPluginMeta, agents []plugingen.AgentSpec) claudeMarketplaceManifest {
	author := plugingen.ParseAuthor(meta.Author)
	desc := buildPluginDescription(version, agents)
	return claudeMarketplaceManifest{
		Name:        "nectere",
		Version:     version,
		Description: "Nectere — multi-agent swarm orchestration and independent code verification plugin for Claude Code, Claude Desktop, and VS Code.",
		Owner:       author,
		Plugins: []claudeMarketplaceEntry{{
			Name:        "claude-nectere",
			Source:      "./claude",
			Description: desc,
			Version:     version,
			Author:      author,
			Homepage:    meta.Homepage,
			Repository:  meta.Repository,
			Category:    "development",
			Keywords:    claudeKeywords(),
		}},
	}
}

func buildMCPConfig() claudeMCPConfig {
	return claudeMCPConfig{
		MCPServers: map[string]claudeMCPServer{
			"nectere": {
				Type:    "stdio",
				Command: "${CLAUDE_PLUGIN_ROOT}/bin/nectere-mcp",
				Args:    []string{},
				Env: map[string]string{
					"NECTERE_AUTO_DAEMON": "1",
					"NECTERE_HOST":        "claude",
					"PLUGIN_ROOT":         "${CLAUDE_PLUGIN_ROOT}",
				},
			},
		},
	}
}

func buildDesktopConfigExample() claudeDesktopConfig {
	return claudeDesktopConfig{
		MCPServers: map[string]claudeDesktopMCPServer{
			"nectere": {
				Command: "/ABSOLUTE/PATH/TO/claude-nectere/bin/nectere-mcp",
				Args:    []string{},
				Env: map[string]string{
					"NECTERE_AUTO_DAEMON": "1",
					"NECTERE_HOST":        "claude",
					"PLUGIN_ROOT":         "/ABSOLUTE/PATH/TO/claude-nectere",
				},
			},
		},
	}
}

func buildMCPBManifest(version string, meta plugingen.RootPluginMeta) claudeMCPBManifest {
	return claudeMCPBManifest{
		ManifestVersion: "0.3",
		Name:            "claude-nectere",
		DisplayName:     "Nectere",
		Version:         version,
		Description:     "Run coordinated multi-agent swarms in Claude Desktop with inline swarm cards, shared-codebase coordination, independent verification, and opt-in multi-machine routing.",
		Author:          plugingen.ParseAuthor(meta.Author),
		Homepage:        meta.Homepage,
		Repository: claudeMCPBRepository{
			Type: "git",
			URL:  meta.Repository,
		},
		Keywords: claudeKeywords(),
		Compatibility: claudeMCPBCompat{
			Platforms: []string{"darwin", "linux", "win32"},
		},
		Server: claudeMCPBServer{
			Type:       "binary",
			EntryPoint: "bin/nectere-mcp",
			MCPConfig: claudeMCPBMCPConfig{
				Command: "${__dirname}/bin/nectere-mcp",
				Args:    []string{},
				Env: map[string]string{
					"NECTERE_AUTO_DAEMON": "1",
					"NECTERE_HOST":        "claude",
					"PLUGIN_ROOT":         "${__dirname}",
				},
				PlatformOverrides: map[string]claudeMCPBMCPConfigOS{
					"win32": {
						Command: "${__dirname}/bin/nectere-mcp.exe",
					},
				},
			},
		},
	}
}

func claudeHookCommand(event string) string {
	return fmt.Sprintf(`"${CLAUDE_PLUGIN_ROOT}/bin/nectere-hook" --format=claude %s`, event)
}

func buildHooksConfig() claudeHooksConfig {
	return claudeHooksConfig{
		Description: "Nectere Nexum Swarm lifecycle hooks for Claude Code (CLI, Desktop Code tab, VS Code)",
		Hooks: map[string][]claudeHookMatcherGroup{
			"SessionStart": {{
				Hooks: []claudeHookEntry{{
					Type:    "command",
					Command: claudeHookCommand("SessionStart"),
					Timeout: 5,
				}},
			}},
			"UserPromptSubmit": {{
				Hooks: []claudeHookEntry{{
					Type:    "command",
					Command: claudeHookCommand("UserPromptSubmit"),
					Timeout: 5,
				}},
			}},
			// Single PreToolUse entry avoids Claude Code's multi-hook updatedInput overwrite quirk.
			"PreToolUse": {{
				Matcher: claudePreToolMatcher,
				Hooks: []claudeHookEntry{{
					Type:    "command",
					Command: claudeHookCommand("PreToolUse"),
					Timeout: 5,
				}},
			}},
			"PostToolUse": {{
				Matcher: claudePostToolMatcher,
				Hooks: []claudeHookEntry{{
					Type:    "command",
					Command: claudeHookCommand("PostToolUse"),
					Timeout: 3,
				}},
			}},
			"PostToolUseFailure": {{
				Matcher: claudePostFailureMatcher,
				Hooks: []claudeHookEntry{{
					Type:    "command",
					Command: claudeHookCommand("PostToolUseFailure"),
					Timeout: 3,
				}},
			}},
			"Stop": {{
				Hooks: []claudeHookEntry{{
					Type:    "command",
					Command: claudeHookCommand("Stop"),
					Timeout: 5,
				}},
			}},
		},
	}
}

func adaptSkillForClaude(raw string) string {
	fm, body := plugingen.SplitYAMLFrontmatter(raw)
	fm = strings.ReplaceAll(fm, "live AuxPane visualization", "SEP-1865 MCP Apps, standalone browser dashboard & transcript visualization")
	body = strings.ReplaceAll(body, "\r\n", "\n")

	replacements := []struct {
		old string
		new string
	}{
		{
			"via the `nectere_nectere` MCP server (**`31` `nex_*` MCP tools**):",
			"via the `nectere` MCP server (**`31` `nex_*` MCP tools** — stdio `${CLAUDE_PLUGIN_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=claude` and `NECTERE_AUTO_DAEMON=1` for interactive Claude Code / Desktop / VS Code sessions, `.mcpb` / `claude_desktop_config.json` for Claude Desktop Chat inline `ui://` cards, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `--strict-mcp-config` `mcp.json` for spawned headless `claude -p` workers):",
		},
		{
			"via the `nectere_nectere` MCP server (**`29` `nex_*` MCP tools**):",
			"via the `nectere` MCP server (**`31` `nex_*` MCP tools** — stdio `${CLAUDE_PLUGIN_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=claude` and `NECTERE_AUTO_DAEMON=1` for interactive Claude Code / Desktop / VS Code sessions, `.mcpb` / `claude_desktop_config.json` for Claude Desktop Chat inline `ui://` cards, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `--strict-mcp-config` `mcp.json` for spawned headless `claude -p` workers):",
		},
		{
			"via the `nectere_nectere` MCP server (**`31` `nex_*` MCP tools**):",
			"via the `nectere` MCP server (**`31` `nex_*` MCP tools** — stdio `${CLAUDE_PLUGIN_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=claude` and `NECTERE_AUTO_DAEMON=1` for interactive Claude Code / Desktop / VS Code sessions, `.mcpb` / `claude_desktop_config.json` for Claude Desktop Chat inline `ui://` cards, or Streamable HTTP `POST /mcp` with `Authorization: Bearer nexexec1.*` via per-worker `--strict-mcp-config` `mcp.json` for spawned headless `claude -p` workers):",
		},
		{
			"waking idle members via debounced Language Server notifications.",
			"waking idle spawned `claude -p --resume <session_id>` workers via driver resume turns (note: interactive Claude Code REPL sessions cannot be push-woken while idle — pass `auto_settle: true, auto_dispatch: true` on Claude-anchored swarms, or anchor on an `antigravity` peer over Comlink v3).",
		},
		{
			"Assigns >=1 Anthropic + >=1 Google least-loaded verifier; cascades to checkpoint-diverse Google models when `anthropic-3p <= 2%` (`require_strict_cross_family: true` to block instead).",
			"Assigns distinct Claude checkpoints locally or cross-family Comlink v3 `verifier_farm` peers (`antigravity`, `opencode`, `cursor`, `codex`) when connected (`require_strict_cross_family: true` to require remote cross-family peers).",
		},
		{
			"Assigns >=1 Anthropic + >=1 Google least-loaded verifier; cascades to checkpoint-diverse Google models when `3p-wtu-daily <= 2%` (`require_strict_cross_family: true` to block instead).",
			"Assigns distinct Claude checkpoints locally or cross-family Comlink v3 `verifier_farm` peers (`antigravity`, `opencode`, `cursor`, `codex`) when connected (`require_strict_cross_family: true` to require remote cross-family peers).",
		},
		{
			"> **Do NOT invoke Antigravity's built-in `swarm` tool** during a `/nectere` session. Use only `nex_*` tools.",
			"> **Do NOT bypass Nexum with ad-hoc `Agent` loops** during a `/nectere` session. Use only `nex_*` MCP tools.",
		},
		{
			"> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
			"> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · repo docs: `docs/CLAUDE_DRIVER.md` · `docs/WAVE0_SCALE_PROFILES.md` · `docs/WAVE1_SUMMARY.md` · `docs/WAVE2_SUMMARY.md` · `docs/NEXUM_V3_SUMMARY.md`.",
		},
		{
			"   - `PreToolUse` automatically signs caller identity and attaches active `workspace_uris`.",
			"   - `PreToolUse` (`\"${CLAUDE_PLUGIN_ROOT}/bin/nectere-hook\" --format=claude PreToolUse`) automatically signs caller identity (`updatedInput` HMAC signing + 30s single-use `args_sha256` ticket fallback via `POST /api/hooks/pre-tool-ticket`) and attaches `workspace_uris`; spawned headless `claude -p` workers authenticate directly with `Authorization: Bearer nexexec1.*` on `/mcp` (with `disableAllHooks: true`).",
		},
		{
			"2. **Immediately share the clickable AuxPane link:**\n   - `[Open Nectere Board](sidecar://nectere/dag_runner/?view=aux)` — AuxPane distinguishes `↩ superseded` and `bypassed` tasks cleanly from active failures.",
			"2. **Surface the live standalone Board & Transcript Viewer URL (`dag-ctl daemon url --host claude`):**\n   - Share `http://127.0.0.1:<port>/?token=<token>[&swarm=<swarm_id>]` alongside inline SEP-1865 MCP Apps (`ui://nectere/*`) cards in Claude Desktop Chat (tokenless `_meta.dashboard_url` opens the browser dashboard; `GET /api/driver` and `GET /api/transcripts/{conv_id}` power the transcript viewer modal and distinguish `↩ superseded` and `bypassed` tasks cleanly from active failures).",
		},
		{
			"3. **Final report:** Summarize verified deliverables, Accord outcomes, and offline verification via AuxPane **Proofs** or `dag-ctl swarm verify --recursive <swarm_id>` (`swarm tree`, `swarm prune`).",
			"3. **Final report:** Summarize verified deliverables, Accord outcomes, and offline verification via the browser dashboard **Proofs** tab or `dag-ctl swarm verify --recursive <swarm_id>` (`swarm tree`, `swarm prune`).",
		},
		{
			"- Run `>=2` reviewers spanning Anthropic + Google (`default_witness_strategy: \"cross_family\"`, `default_witness_count: 2`), `1:2–4` verifier-to-worker ratio, tier-matched by task cost (`opus-low` + `flash-next` for `trivial`/`standard`, `opus-medium` + `flash-next` for `complex`, `opus-high` + `pro-next` for `critical`, optional `opus-max`).",
			"- Run `>=2` reviewers spanning distinct Claude checkpoints (`haiku`/`sonnet`/`opus` via `InferClaudeCheckpoint`) or true cross-family Comlink v3 `verifier_farm` peers (`antigravity`, `opencode`, `cursor`, `codex` when `require_strict_cross_family: true`), `default_witness_strategy: \"cross_family\"`, `default_witness_count: 2`, `1:2–4` verifier-to-worker ratio, tier-matched by task cost.",
		},
		{
			"Full 38-agent catalog and scale profiles: [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
			"Full 42-agent catalog (`32` LLM `.md` subagents + `10` Style #3 `agent.json` exec manifests): [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · repo docs: `docs/WAVE0_SCALE_PROFILES.md` · `docs/WAVE1_SUMMARY.md` · `docs/WAVE2_SUMMARY.md`.",
		},
		{
			"Full 42-agent catalog and scale profiles: [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
			"Full 42-agent catalog (`32` LLM `.md` subagents + `10` Style #3 `agent.json` exec manifests): [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · repo docs: `docs/WAVE0_SCALE_PROFILES.md` · `docs/WAVE1_SUMMARY.md` · `docs/WAVE2_SUMMARY.md`.",
		},
	}
	for _, r := range replacements {
		body = strings.ReplaceAll(body, r.old, r.new)
	}

	body = plugingen.RewriteModelAndToolTokens(body, claudeRewriteProfile())

	// Replace Step 2.4 after token rewriting so "Antigravity" in Comlink v3
	// cross-host recipes is preserved intentionally.
	const step24Start = "### 4. Multi-Bucket Cascade, Next-First Pacing & Reversible Annealing (`model: \"auto\"`)"
	const step25Start = "### 5. Output-Size Budget (`<=200 lines`)"
	if sIdx := strings.Index(body, step24Start); sIdx >= 0 {
		if eIdx := strings.Index(body[sIdx:], step25Start); eIdx >= 0 {
			claudeStep24 := `### 4. Claude Model Tiering & Comlink v3 Routing (` + "`model: \"auto\"`" + `)
Coordinators spawn workers with ` + "`model`" + ` omitted, ` + "`model: \"auto\"`" + `, or ` + "`model: \"auto:<tier>\"`" + ` and reserve concrete ` + "`model`" + ` + ` + "`strict_model_pin: true`" + ` (or ` + "`allow_spillover: false`" + `; ` + "`strict_model_pin: true`" + ` + ` + "`allow_spillover: true`" + ` is rejected) for exact-model experiments; a bare concrete worker ` + "`model`" + ` is a soft starting hint (` + "`allow_spillover: true`" + ` implied), while concrete verifier models stay fixed. When running under Claude (` + "`internal/swarm/host_models.go`" + ` with ` + "`ModelProfile: \"claude\"`" + `, ` + "`CrossFamilyNative: false`" + `, ` + "`SupportsThreadFork: true`" + `), Nectere routes ` + "`DefaultClaudeEscalationLadder`" + ` (` + "`[\"haiku\", \"sonnet\", \"opus\"]`" + `) cleanly:
- **Stage 1 Warm Recon (` + "`trivial`" + `):** ` + "`micro-shard-scout`" + ` (` + "`haiku`" + `, ` + "`effort: low`" + `, ` + "`permissionMode: plan`" + `, ` + "`disallowedTools: Edit, Write, NotebookEdit`" + `) for ` + "`<=3`" + `-file read-only shards.
- **Stage 2 Standard Execution (` + "`standard`" + `):** ` + "`sonnet`" + ` (` + "`effort: medium`" + `, ` + "`model: inherit`" + ` on subagent profiles).
- **Stage 3 Complex Build & Synthesis (` + "`complex`" + `):** ` + "`opus`" + ` (` + "`effort: medium`" + `; ` + "`annealing_mode: \"balanced\"`" + ` and ` + "`auto_depth_decay: true`" + ` step child swarms down cleanly at ` + "`depth >= 3`" + `).
- **Stage 4 Critical & Verification (` + "`critical`" + ` / verifiers):** ` + "`opus`" + ` (` + "`effort: high`" + `) for critical workers; standalone verifiers select distinct Claude checkpoints (` + "`haiku`" + ` / ` + "`sonnet`" + ` / ` + "`opus`" + ` via ` + "`InferClaudeCheckpoint`" + `) or route to Comlink v3 ` + "`verifier_farm`" + ` peers (` + "`antigravity`" + `, ` + "`opencode`" + `, ` + "`cursor`" + `, ` + "`codex`" + `) when ` + "`require_strict_cross_family: true`" + `.
- **Native Session Forking & Verifier Policy:** ` + "`kv-prefix-primer`" + ` (` + "`role: \"worker\"`" + ` only) uses ` + "`claude -p --resume <id> --fork-session`" + ` (` + "`ForkCascade`" + `). For a read-only CLI verifier use ` + "`agent: \"synthesizer\"`" + ` + ` + "`permission_policy: \"bounded_research\"`" + ` + ` + "`role: \"verifier\"`" + `; switch waiting models via ` + "`nex_worker_manage(action=\"switch_model\", name=..., model=...)`" + `.
- **Comlink v3 Cross-Host Recipes (` + "`preferred_host_kind`" + ` / ` + "`required_host_kind`" + `):**
  1. **Claude-Anchored (Opus plans, Antigravity codes):** Claude (` + "`opus`" + `) coordinates on ` + "`dag-runner --host claude`" + ` with ` + "`auto_settle: true, auto_dispatch: true`" + ` and delegates coding shards via ` + "`preferred_host_kind: \"antigravity\"`" + ` (` + "`transport: \"auto\"`" + `, ` + "`comlink_peer: \"auto\"`" + `) to a paired Antigravity Comlink v3 peer running Gemini Pro/Flash workers + cross-family verification.
  2. **Antigravity-Anchored (Antigravity codes, Claude Opus plans):** Interactive Antigravity coordinator runs Gemini Pro/Flash coding workers locally and delegates deep architecture, planning, or red-team tasks via ` + "`required_host_kind: \"claude\"`" + `, ` + "`model: \"opus\"`" + ` (` + "`accord-stage-architect`" + ` / ` + "`red-team-auditor`" + `) to a paired Claude peer (see [routing-and-cascades.md](references/routing-and-cascades.md)).

`
			body = body[:sIdx] + claudeStep24 + body[sIdx+eIdx:]
		}
	}

	return "---\n" + strings.TrimSpace(fm) + "\n---\n\n" + strings.TrimSpace(body) + "\n"
}

func adaptSkillReferenceForClaude(name, raw string) string {
	body := strings.ReplaceAll(raw, "\r\n", "\n")
	switch name {
	case "routing-and-cascades.md":
		return buildClaudeRoutingReference()
	case "specialist-agents-and-scale.md":
		replacer := strings.NewReplacer(
			"[WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md)", "`docs/WAVE0_SCALE_PROFILES.md`",
			"[WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md)", "`docs/WAVE1_SUMMARY.md`",
			"[WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md)", "`docs/WAVE2_SUMMARY.md`",
			"`PROCEED_IN_SANDBOX`", "`permissionMode` policy",
			"PROCEED_IN_SANDBOX", "sandboxed execution",
			"no `agents/<slug>/agent.md` duplicates; portable docs stay in `agents_portable/`", "32 flat `agents/<slug>.md` subagent profiles alongside 10 Style #3 `agents/<slug>/agent.json` manifests",
		)
		body = replacer.Replace(body)
	case "workspace-bus-and-accords.md":
		replacer := strings.NewReplacer(
			"# Peer Workspace Bus & Governance Reference (Antigravity)", "# Peer Workspace Bus & Governance Reference (Claude)",
			"**Comlink v2**", "**Comlink v3**",
			"Comlink v2 federation peers", "Comlink v3 federation peers",
			"`SessionStart` / `PreInvocation`", "`SessionStart` / `UserPromptSubmit` / `PreToolUse`",
			"`PostToolUse`", "`PostToolUse` / `PostToolUseFailure`",
		)
		body = replacer.Replace(body)
	}
	body = plugingen.RewriteModelAndToolTokens(body, claudeRewriteProfile())
	return strings.TrimSpace(body) + "\n"
}

func buildClaudeRoutingReference() string {
	return `# Claude Model Tiering & Comlink v3 Routing Reference

Detailed routing reference supporting [SKILL.md](../SKILL.md) Step 2.4 for Claude (` + "`ModelProfile: \"claude\"`" + `, ` + "`CrossFamilyNative: false`" + `, ` + "`SupportsThreadFork: true`" + `). Default workers to omitted ` + "`model`" + `, ` + "`model: \"auto\"`" + `, or ` + "`model: \"auto:<tier>\"`" + ` on ` + "`nex_worker_spawn`" + ` to route ` + "`DefaultClaudeEscalationLadder`" + ` automatically via ` + "`internal/swarm/host_models.go`" + `; a bare concrete worker ` + "`model`" + ` is a soft starting hint (` + "`allow_spillover: true`" + ` implied), so pass ` + "`strict_model_pin: true`" + ` (or ` + "`allow_spillover: false`" + `) to hard-pin exact-model runs while concrete verifier models stay fixed.

## Default Claude Escalation Ladder (` + "`DefaultClaudeEscalationLadder`" + `)

` + "`DefaultClaudeEscalationLadder = [\"haiku\", \"sonnet\", \"opus\"]`" + `:

1. **Stage 1 Warm Recon (` + "`trivial`" + `):** ` + "`haiku`" + ` (` + "`micro-shard-scout`" + ` / ` + "`context-compactor-reducer`" + ` use ` + "`model: haiku`" + `, ` + "`effort: low`" + `, ` + "`permissionMode: plan`" + `, ` + "`disallowedTools: Edit, Write, NotebookEdit`" + `) — atomic ` + "`<=3`" + `-file read-only extraction shards, symbol/URL inventories, JSON/YAML parsing, and single-check smoke validations. Never route multi-file refactors, concurrency/crypto reasoning, or critical witness verification here.
2. **Stage 2 Standard Execution (` + "`standard`" + ` & untagged non-read-only):** ` + "`sonnet`" + ` (` + "`effort: medium`" + `, ` + "`model: inherit`" + ` on ` + "`agents/*.md`" + `).
3. **Stage 3 Complex Build & Synthesis (` + "`complex`" + `):** ` + "`opus`" + ` (` + "`effort: medium`" + `; ` + "`annealing_mode: \"balanced\"`" + ` and ` + "`auto_depth_decay: true`" + ` step child swarms down cleanly at ` + "`depth >= 3`" + `).
4. **Stage 4 Critical & Verification (` + "`critical`" + ` / verifiers):** ` + "`opus`" + ` (` + "`effort: high`" + `) for critical workers; standalone verifiers pick distinct Claude checkpoints (` + "`haiku`" + ` / ` + "`sonnet`" + ` / ` + "`opus`" + ` via ` + "`InferClaudeCheckpoint`" + `) or escalate to remote cross-family Comlink v3 ` + "`verifier_farm`" + ` peers (` + "`antigravity`" + `, ` + "`opencode`" + `, ` + "`cursor`" + `, ` + "`codex`" + `) when ` + "`require_strict_cross_family: true`" + `.

## Comlink v3 Cross-Host Recipes (` + "`preferred_host_kind`" + ` / ` + "`required_host_kind`" + `)

### Recipe 1: Claude-Anchored ("Opus plans, Antigravity codes")

Interactive Claude Code (` + "`opus`" + `) runs ` + "`dag-runner --host claude`" + ` with ` + "`auto_settle: true, auto_dispatch: true`" + `, plans architecture locally, and delegates coding shards onto a paired ` + "`antigravity`" + ` Comlink v3 peer running Gemini Pro/Flash coding workers with cross-family witnesses:

` + "```json" + `
nex_swarm_init(
  title="Claude Opus + Antigravity Swarm",
  auto_settle=true,
  auto_dispatch=true,
  default_witness_strategy="cross_family",
  default_witness_count=2
)
nex_task_create(tasks=[
  {"name": "t0_plan", "purpose": "Design module contract", "cost_tier": "critical", "read_only": true, "required_agent": "accord-stage-architect", "witnesses": ["ver-claude", "ver-antigravity"]},
  {"name": "t1_impl_a", "purpose": "Implement engine patch", "cost_tier": "complex", "depends_on": ["t0_plan"], "owned_paths": ["internal/a"], "witnesses": ["ver-claude", "ver-antigravity"]},
  {"name": "t2_impl_b", "purpose": "Implement tests & wiring", "cost_tier": "standard", "depends_on": ["t0_plan"], "owned_paths": ["internal/b"], "witnesses": ["ver-claude", "ver-antigravity"]}
])
nex_worker_spawn(pools=[
  {"name": "ver-claude", "role": "verifier", "model": "opus", "n": 1, "start_parked": true, "preferred_host_kind": "claude"},
  {"name": "ver-antigravity", "role": "verifier", "model": "auto", "n": 1, "start_parked": true, "transport": "auto", "comlink_peer": "auto", "required_host_kind": "antigravity"},
  {"name": "planner", "role": "planner", "agent": "accord-stage-architect", "model": "opus", "n": 1, "task_prefix": "t0_", "required_host_kind": "claude"},
  {"name": "coders", "role": "worker", "model": "auto", "n": 2, "task_prefix": "t1_|t2_", "transport": "auto", "comlink_peer": "auto", "preferred_host_kind": "antigravity"}
])
` + "```" + `

### Recipe 2: Antigravity-Anchored ("Antigravity codes, Claude Opus plans")

Interactive Antigravity host runs ` + "`dag-runner --host antigravity`" + ` with reactive coordinator wakeup, executes Gemini Pro/Flash coding workers locally, and dispatches planning/architecture/red-team leaves onto a paired ` + "`claude`" + ` Comlink v3 peer pinned explicitly to ` + "`model: \"opus\"`" + `:

` + "```json" + `
nex_swarm_init(
  title="Antigravity + Claude Opus Swarm",
  auto_settle=true,
  auto_dispatch=true,
  default_witness_strategy="cross_family",
  default_witness_count=2
)
nex_task_create(tasks=[
  {"name": "t0_arch", "purpose": "Author architecture & edge-case spec", "cost_tier": "critical", "read_only": true, "required_agent": "accord-stage-architect", "witnesses": ["ver-claude", "ver-antigravity"]},
  {"name": "t1_code", "purpose": "Implement & test core module", "cost_tier": "complex", "depends_on": ["t0_arch"], "owned_paths": ["internal/core"], "witnesses": ["ver-claude", "ver-antigravity"]},
  {"name": "t2_redteam", "purpose": "Adversarial Opus review", "cost_tier": "critical", "read_only": true, "depends_on": ["t1_code"], "required_agent": "red-team-auditor", "witnesses": ["ver-claude", "ver-antigravity"]}
])
nex_worker_spawn(pools=[
  {"name": "ver-claude", "role": "verifier", "model": "sonnet", "n": 1, "start_parked": true, "transport": "auto", "comlink_peer": "auto", "required_host_kind": "claude"},
  {"name": "ver-antigravity", "role": "verifier", "model": "auto", "n": 1, "start_parked": true, "preferred_host_kind": "antigravity"},
  {"name": "opus-leads", "role": "worker", "agent": "red-team-auditor", "model": "opus", "n": 1, "task_prefix": "t0_|t2_", "transport": "auto", "comlink_peer": "auto", "required_host_kind": "claude"},
  {"name": "coders", "role": "worker", "model": "auto", "n": 2, "task_prefix": "t1_", "preferred_host_kind": "antigravity"}
])
` + "```" + `

## Standalone Claude Single-Call Spawn Example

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
  {"name": "t0_map", "purpose": "Map target files", "acceptance_criteria": "<=80 line inventory", "cost_tier": "trivial", "read_only": true, "required_agent": "micro-shard-scout", "witnesses": ["ver-sonnet", "ver-opus"]},
  {"name": "t1_impl", "purpose": "Implement scoped fix", "acceptance_criteria": "Clean diff & checks", "cost_tier": "standard", "depends_on": ["t0_map"], "witnesses": ["ver-sonnet", "ver-opus"]},
  {"name": "t2_arch", "purpose": "Integrate & harden", "acceptance_criteria": "Verified cross-module invariants", "cost_tier": "complex", "depends_on": ["t1_impl"], "witnesses": ["ver-sonnet", "ver-opus"]}
])
nex_worker_spawn(pools=[
  {"name": "ver-sonnet", "role": "verifier", "model": "sonnet", "n": 1, "start_parked": true, "brief": "Distinct-checkpoint Sonnet witness"},
  {"name": "ver-opus", "role": "verifier", "model": "opus", "n": 1, "start_parked": true, "brief": "Distinct-checkpoint Opus witness"},
  {"name": "scout", "role": "worker", "agent": "micro-shard-scout", "model": "haiku", "n": 2, "task_prefix": "t0_", "brief": "Atomic <=3-file / single-check read-only trivial shards"},
  {"name": "std", "role": "worker", "model": "sonnet", "n": 2, "task_prefix": "t1_", "brief": "Standard Claude Sonnet execution worker pool"},
  {"name": "builder", "role": "worker", "model": "auto", "n": 1, "task_prefix": "t2_", "brief": "Complex Claude Opus lane with Reversible Annealing"}
])
` + "```" + `
`
}
