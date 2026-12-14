// Command opencode-gen deterministically generates the OpenCode plugin bundle
// under opencode/ from the shipped Nectere manifests in agents/,
// agents_portable/, skills/nectere/, rules/nectere-routing.md, assets/logo.svg,
// plugin.json, and .runtime_version.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/cmd/opencode-gen/internal/plugingen"
	"gopkg.in/yaml.v3"
)

var opencodeManagedDirs = []string{"plugins", "agents", "skills", "commands", "assets"}

type options struct {
	RepoRoot string
	OutDir   string
	Version  string
	Check    bool
}

type opencodeConfig struct {
	Schema string                       `json:"$schema"`
	MCP    map[string]opencodeMCPServer `json:"mcp"`
}

type opencodeMCPServer struct {
	Type        string            `json:"type"`
	Command     []string          `json:"command"`
	Enabled     bool              `json:"enabled"`
	Environment map[string]string `json:"environment"`
}

type opencodeToolAccess struct {
	Write bool `yaml:"write"`
	Edit  bool `yaml:"edit"`
	Bash  bool `yaml:"bash"`
}

type opencodePermission struct {
	Edit string `yaml:"edit"`
	Bash string `yaml:"bash"`
}

type opencodeAgentFrontmatter struct {
	Description string             `yaml:"description"`
	Mode        string             `yaml:"mode"`
	Tools       opencodeToolAccess `yaml:"tools"`
	Permission  opencodePermission `yaml:"permission"`
}

type opencodeCommandFrontmatter struct {
	Description string `yaml:"description"`
}

func main() {
	opts := parseFlags()
	if err := run(opts); err != nil {
		fmt.Fprintf(os.Stderr, "opencode-gen: %v\n", err)
		os.Exit(1)
	}
}

func parseFlags() options {
	var opts options
	flag.StringVar(&opts.RepoRoot, "repo", ".", "path to nectere repository root")
	flag.StringVar(&opts.OutDir, "out", "", "output opencode plugin directory (defaults to <repo>/opencode)")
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
		outDir = filepath.Join(repoRoot, "opencode")
	} else if outDir, err = filepath.Abs(outDir); err != nil {
		return fmt.Errorf("resolve out dir: %w", err)
	}

	files, err := Generate(repoRoot, opts.Version)
	if err != nil {
		return err
	}
	if opts.Check {
		return plugingen.CheckDir(outDir, files, opencodeManagedDirs)
	}
	if err := plugingen.WriteDir(outDir, files, opencodeManagedDirs); err != nil {
		return err
	}
	fmt.Printf("opencode-gen: wrote %d files to %s\n", len(files), outDir)
	return nil
}

// Generate computes the deterministic map of relative-path -> file contents for
// the OpenCode plugin bundle under opencode/.
func Generate(repoRoot, versionOverride string) (map[string][]byte, error) {
	meta, err := plugingen.LoadRootPluginMeta(repoRoot)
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

	agents, err := plugingen.LoadAgents(repoRoot)
	if err != nil {
		return nil, err
	}
	if len(agents) == 0 {
		return nil, fmt.Errorf("no agents discovered under %s", filepath.Join(repoRoot, "agents"))
	}
	for i := range agents {
		agents[i].Description = rewriteDescriptionForOpenCode(agents[i].Description)
	}

	rawSkill, err := os.ReadFile(filepath.Join(repoRoot, "skills", "nectere", "SKILL.md"))
	if err != nil {
		return nil, fmt.Errorf("read skills/nectere/SKILL.md: %w", err)
	}
	logoSVG, err := os.ReadFile(filepath.Join(repoRoot, "assets", "logo.svg"))
	if err != nil {
		return nil, fmt.Errorf("read assets/logo.svg: %w", err)
	}

	files := make(map[string][]byte, 10+len(agents))

	cfgBytes, err := plugingen.MarshalCanonicalJSON(buildOpenCodeConfig())
	if err != nil {
		return nil, err
	}
	files["opencode.json"] = cfgBytes
	files["plugins/nectere.ts"] = []byte(buildOpenCodePluginTS())

	cmdBytes, err := buildOpenCodeCommandMD()
	if err != nil {
		return nil, err
	}
	files["commands/nectere.md"] = cmdBytes
	files["AGENTS.md"] = []byte(buildOpenCodeAgentsMarkdown(version, agents))
	files["assets/logo.svg"] = plugingen.NormalizeTrailingNewline(logoSVG)

	files["skills/nectere/SKILL.md"] = []byte(adaptSkillForOpenCode(string(rawSkill)))
	if err := addAdaptedSkillReferences(repoRoot, files); err != nil {
		return nil, err
	}

	// Style #3 exec agents keep raw command_spec agent.json so Config.AgentsDir /
	// swarm.LoadAgentRegistry resolves bin/nectere-exec without exposing exec roles
	// as OpenCode LLM subagents.
	plugingen.AddExecAgentManifests(files, agents)
	for _, a := range agents {
		if a.IsExecutable {
			continue
		}
		rendered, err := renderOpenCodeAgentMD(a)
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
		adapted := adaptSkillReferenceForOpenCode(e.Name(), string(raw))
		files[filepath.ToSlash(filepath.Join("skills", "nectere", "references", e.Name()))] = []byte(adapted)
	}
	return nil
}

func opencodeRewriteProfile() plugingen.RewriteProfile {
	return plugingen.RewriteProfile{
		WriteEditToolsPhrase: "file writes (`write`) / file edits (`edit`, `patch`)",
		MutatingToolsPhrase:  "file writes (`write`), file edits (`edit`, `patch`), or shell execution (`bash`)",
		EditToolPhrase:       "`edit` / `patch`",
		EditToolPlain:        "file edits",
		MiniTierPhrase:       "OpenCode trivial tier",
		ComplexTierPhrase:    "OpenCode complex tier",
		DefaultModelFallback: "opencode-tier-model",
		TrivialModel:         "anthropic/claude-haiku-5-5",
		StandardModel:        "google/gemini-3-flash",
		ComplexModel:         "anthropic/claude-sonnet-5-5",
		CriticalModel:        "anthropic/claude-opus-5-5",
		VerifierModel:        "cross-family verifier",
		VerifierQuotaPhrase:  "cross-family verifier quota",
		CompoundPairs: []string{
			"opus-low/med/high", "cross-family verifiers",
			"opus-low/medium/high", "cross-family verifiers",
			"`replace_file_content`", "file edits",
			"`multi_replace_file_content`", "file edits",
			"`write_to_file`", "file writes",
			"replace_file_content", "file edits",
			"multi_replace_file_content", "file edits",
			"write_to_file", "file writes",
			"swarm_manage", "native swarm tools",
		},
		ExtraPostPairs: []string{
			"${PLUGIN_ROOT}", "{env:OPENCODE_NECTERE_ROOT}",
		},
	}
}

func buildOpenCodeConfig() opencodeConfig {
	return opencodeConfig{
		Schema: "https://opencode.ai/config.json",
		MCP: map[string]opencodeMCPServer{
			"nectere": {
				Type:    "local",
				Command: []string{"{env:OPENCODE_NECTERE_ROOT}/bin/nectere-mcp"},
				Enabled: true,
				Environment: map[string]string{
					"NECTERE_AUTO_DAEMON": "1",
					"NECTERE_HOST":        "opencode",
					"PLUGIN_ROOT":         "{env:OPENCODE_NECTERE_ROOT}",
				},
			},
		},
	}
}

func rewriteDescriptionForOpenCode(desc string) string {
	r := strings.NewReplacer(
		"pinned by default to Gemini Pro (pro)", "configured for OpenCode complex/critical execution (anthropic/claude-sonnet-5-5 / anthropic/claude-opus-5-5 tier)",
		"pinned by default to Gemini Pro Max", "configured for OpenCode complex/critical execution (anthropic/claude-sonnet-5-5 / anthropic/claude-opus-5-5 tier)",
		"pinned by default to Gemini Pro Next", "configured for OpenCode complex/critical execution (anthropic/claude-sonnet-5-5 / anthropic/claude-opus-5-5 tier)",
		"pinned to Gemini Pro (pro-high)", "configured for OpenCode complex/critical execution (anthropic/claude-sonnet-5-5 / anthropic/claude-opus-5-5 tier)",
		"pinned to Gemini Pro (pro)", "configured for OpenCode complex/critical execution (anthropic/claude-sonnet-5-5 / anthropic/claude-opus-5-5 tier)",
		"pinned by default to Gemini Flash Next", "configured for OpenCode standard verification (google/gemini-3-flash tier)",
		"pinned to Gemini Flash Next", "configured for OpenCode standard execution (google/gemini-3-flash tier)",
		"pinned by default to Gemini Flash", "configured for OpenCode standard verification (google/gemini-3-flash tier)",
		"pinned to Gemini Flash", "configured for OpenCode standard execution (google/gemini-3-flash tier)",
		"up to pro-max", "up to anthropic/claude-opus-5-5",
		"Antigravity", "host",
	)
	out := r.Replace(desc)
	out = plugingen.RewriteModelAndToolTokens(out, opencodeRewriteProfile())
	return plugingen.NormalizeSingleLine(out)
}

func translatePromptForOpenCode(agentName, text string) string {
	if agentName == "dag-coordinator" {
		if idx := strings.Index(text, "   Apply `BucketQuotaController`"); idx >= 0 {
			text = strings.TrimRight(text[:idx], "\n") + "\n" +
				"   Apply `host_models.go` OpenCode tier routing (`annealing_mode: \"balanced\"`, `auto_depth_decay: true`): route atomic read-only `<=3`-file `trivial` leaves to `micro-shard-scout` (`anthropic/claude-haiku-5-5`); `standard` shards to `google/gemini-3-flash`; `complex` shards to `anthropic/claude-sonnet-5-5`; and `critical` bottlenecks to `anthropic/claude-opus-5-5`. Enforce cross-family witness separation (`DefaultOpenCodeEscalationLadder`, `CrossFamilyNative: true`, `RequireStrictCrossFamily`, Comlink `verifier_farm` / `preferred_host_kind` when configured); see `docs/OPENCODE_DRIVER.md` and `skills/nectere/references/routing-and-cascades.md`."
		}
	}
	if agentName == "swarm-researcher" {
		const startMarker = "   - Batch-declare orthogonal"
		const endMarker = "\n2. **Primary-Source Rigor:**"
		if sIdx := strings.Index(text, startMarker); sIdx >= 0 {
			if eIdx := strings.Index(text[sIdx:], endMarker); eIdx >= 0 {
				replacement := "   - Batch-declare orthogonal 2–5 min tasks (`nex_task_create(tasks=[...])` with `cost_tier`: `trivial`, `standard`, `complex`, `critical`, `depends_on`, `read_only`, crisp `acceptance_criteria`). Spawn tier-matched cross-family read-only verifiers FIRST (`start_parked: true`), then cost-tiered OpenCode workers (`micro-shard-scout` on `anthropic/claude-haiku-5-5` for `<=3`-file `trivial` recon; `google/gemini-3-flash` for `standard`; `anthropic/claude-sonnet-5-5` for `complex`; `anthropic/claude-opus-5-5` for `critical`). Honor `RequireStrictCrossFamily` / Comlink `verifier_farm` / `preferred_host_kind` routing (`docs/OPENCODE_DRIVER.md`). Give workers `<=200 lines` budget on `nex_work_report` with `park: true`."
				text = text[:sIdx] + replacement + text[sIdx+eIdx:]
			}
		}
	}

	out := plugingen.RewriteModelAndToolTokens(text, opencodeRewriteProfile())
	return strings.TrimSpace(out)
}

func buildOpenCodeAgentBody(spec plugingen.AgentSpec, sections []string) string {
	var b strings.Builder
	for i, sec := range sections {
		if i > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString(sec)
	}
	b.WriteString("\n\n## OpenCode Harness Runtime Note\n\n")
	fmt.Fprintf(&b, "- **Subagent Profile & Role:** `mode = \"subagent\"`, `read_only = %t`, `default_role = %q`",
		!spec.HasMutatingTool, spec.DefaultRole)
	if spec.QuotaClass != "" {
		fmt.Fprintf(&b, ", `quota_class = %q`", spec.QuotaClass)
	}
	b.WriteString(".\n")
	b.WriteString("- **MCP Transport:** Invoke `nex_*` tools directly on the `nectere` MCP server (local stdio `{env:OPENCODE_NECTERE_ROOT}/bin/nectere-mcp` via `opencode.json` or `plugins/nectere.ts` with `nectere-hook --format=opencode` signing and 30s single-use `args_sha256` ticket fallback for interactive OpenCode sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer {env:NECTERE_EXEC_TOKEN}` via per-worker `OPENCODE_CONFIG` when spawned by `internal/harness/opencode` with `NECTERE_WORKER_BEARER=1`).\n")
	return strings.TrimSpace(b.String())
}

func renderOpenCodeAgentMD(spec plugingen.AgentSpec) ([]byte, error) {
	readOnly := !spec.HasMutatingTool
	tools := opencodeToolAccess{
		Write: !readOnly,
		Edit:  !readOnly,
		Bash:  !readOnly,
	}
	perms := opencodePermission{
		Edit: "allow",
		Bash: "allow",
	}
	if readOnly {
		perms.Edit = "deny"
		perms.Bash = "deny"
	}

	fm := opencodeAgentFrontmatter{
		Description: spec.Description,
		Mode:        "subagent",
		Tools:       tools,
		Permission:  perms,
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

	sections := spec.RenderSections(translatePromptForOpenCode)
	body := buildOpenCodeAgentBody(spec, sections)

	var out bytes.Buffer
	out.WriteString("---\n")
	out.Write(bytes.TrimRight(fmBuf.Bytes(), "\n"))
	out.WriteString("\n---\n\n")
	out.WriteString(body)
	out.WriteByte('\n')
	return out.Bytes(), nil
}

func buildOpenCodeCommandMD() ([]byte, error) {
	fm := opencodeCommandFrontmatter{
		Description: "Spin up or steer a coordinated multi-agent swarm in your shared codebase with independent cross-family verification",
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

	body := strings.ReplaceAll(`# /nectere — Launch Nectere Nexum Swarm

Load and follow the **nectere** skill (~bt~skills/nectere/SKILL.md~bt~) to evaluate and orchestrate this request over the ~bt~nectere~bt~ MCP server (~bt~nex_*~bt~ tools):

1. **Apply the Escalation Ladder:**
   - **Skip Nectere (handle directly or with 1 subagent):** ~bt~<= 2~bt~ file edits, ~bt~< 3~bt~ sequential steps, or ~bt~< 25%~bt~ remaining budget.
   - **Use Nectere (~bt~nex_*~bt~):** ~bt~3+~bt~ parallel tracks, independent read-only verification (~bt~workers ∩ (reviewers ∪ deciders) = ∅~bt~), Accords (~bt~public~bt~, ~bt~sealed_paillier~bt~, ~bt~two_phase_sealed~bt~, ~bt~threshold_paillier~bt~), competing hypothesis races (~bt~prune~bt~), Comlink v3 federation (~bt~preferred_host_kind~bt~ / ~bt~required_host_kind~bt~), or dirty multi-session repo coordination (~bt~nex_workspace~bt~).
   - **Small-Swarm Floor:** On ~bt~<= 6~bt~-task or ~bt~< 8~bt~-member swarms, cap active archetypes at ~bt~<= 4~bt~.
2. **Initialize & Surface Dashboard:**
   - Call ~bt~nex_swarm_init~bt~ (~bt~auto_settle: true~bt~, ~bt~auto_dispatch: true~bt~, ~bt~default_witness_strategy: "cross_family"~bt~, ~bt~default_witness_count: 2~bt~) and share ~bt~dag-ctl daemon url --host opencode~bt~ alongside inline SEP-1865 ~bt~ui://nectere/*~bt~ cards when supported.
3. **Route Cost-Tiered Workers & Verifiers (~bt~model: "auto"~bt~):**
   - Pass ~bt~model: "auto"~bt~ on ~bt~nex_worker_spawn~bt~ (~bt~anthropic/claude-haiku-5-5~bt~ -> ~bt~google/gemini-3-flash~bt~ -> ~bt~anthropic/claude-sonnet-5-5~bt~ -> ~bt~anthropic/claude-opus-5-5~bt~).

## Task Request

$ARGUMENTS
`, "~bt~", "`")
	var out bytes.Buffer
	out.WriteString("---\n")
	out.Write(bytes.TrimRight(fmBuf.Bytes(), "\n"))
	out.WriteString("\n---\n\n")
	out.WriteString(body)
	return out.Bytes(), nil
}

func buildOpenCodeAgentsMarkdown(version string, agents []plugingen.AgentSpec) string {
	llmCount, execCount := 0, 0
	for _, a := range agents {
		if a.IsExecutable {
			execCount++
		} else {
			llmCount++
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# Nectere v%s — OpenCode Plugin Guide\n\n", version)
	b.WriteString("You are operating inside **Nectere**, an embedded **Nexum v3.1.0** multi-agent swarm orchestration plugin running on OpenCode CLI, Desktop, and Web.\n\n")
	b.WriteString("## When to Use `/nectere` vs. Direct Execution\n\n")
	b.WriteString("- **Skip Nectere (do directly or use 1 subagent):** `<= 2` file edits, sequential steps with tight dependencies (`< 3` tracks), or `< 25%` remaining budget.\n")
	b.WriteString("- **Use Nectere (`nex_*` MCP tools):** `3+` parallel tracks, independent read-only verification (`workers ∩ (reviewers ∪ deciders) = ∅`), multi-agent Accords (`public`, `sealed_paillier`, `two_phase_sealed`, `threshold_paillier`), competing hypothesis races (`prune`), Comlink v3 multi-host execution (`preferred_host_kind` / `required_host_kind`), or dirty multi-session repo contention (`nex_workspace`).\n")
	b.WriteString("- **Small-swarm cap:** On swarms with `<= 6` tasks or `< 8` members, cap active archetypes at `<= 4` and omit standing daemons.\n\n")
	b.WriteString("## OpenCode Runtime Architecture\n\n")
	b.WriteString("- **MCP Transport (Interactive vs. Spawned Workers):**\n")
	b.WriteString("  - Interactive OpenCode sessions connect via top-level `mcp.nectere` (`type: \"local\"`, `command: [\"{env:OPENCODE_NECTERE_ROOT}/bin/nectere-mcp\"]`, `NECTERE_HOST=opencode`, `NECTERE_AUTO_DAEMON=1`) in `opencode.json` or dynamically registered relative to `import.meta.url` by `plugins/nectere.ts`.\n")
	b.WriteString("  - Spawned headless `opencode run --format json` (and opt-in `opencode acp` via `NECTERE_OPENCODE_TRANSPORT=acp`) workers connect directly to **Streamable HTTP MCP** (`POST|GET|DELETE http://127.0.0.1:<port>/mcp`) via per-worker `OPENCODE_CONFIG` (`type: \"remote\"`, `oauth: false`, `Authorization: Bearer {env:NECTERE_EXEC_TOKEN}`) with `NECTERE_WORKER_BEARER=1` bypassing `plugins/nectere.ts`.\n")
	b.WriteString("- **Zero-Build TypeScript Plugin (`opencode/plugins/nectere.ts`):**\n")
	b.WriteString("  - OpenCode V2 `Plugin.define` (`id: \"nectere\"`) with a type-only `@opencode/plugin` import. `ctx.mcp.transform` registers `mcp.servers.nectere` when absent; `ctx.tool.hook(\"execute.before\"|\"execute.after\")`, `ctx.session.hook(\"context\")`, and `ctx.event.subscribe` cover the old V1 `config` / `tool.execute.*` / `experimental.chat.system.transform` / `event` surface. `session.idle` stop nudges (max 5) continue via `ctx.session.prompt`. Delegates to `./bin/nectere-hook --format=opencode` with single-use `args_sha256` ticket registration via `POST /api/hooks/pre-tool-ticket`.\n")
	b.WriteString("- **Self-Managed Daemon (`dag-ctl daemon`):**\n")
	b.WriteString("  - Commands: `dag-ctl daemon start|status|stop|url [--host opencode|antigravity] [--json]` (`ensure` is accepted as an alias for `start`).\n")
	b.WriteString("  - Data directory: `$OPENCODE_CONFIG_DIR/plugin_data/opencode-nectere`, `$XDG_DATA_HOME/opencode/plugin_data/opencode-nectere` (fallback `~/.local/share/opencode/plugin_data/opencode-nectere`), overridden by `NECTERE_DATA_DIR`.\n")
	b.WriteString("- **Browser Dashboard, Transcript Viewer & SEP-1865 MCP Apps:**\n")
	b.WriteString("  - Open `dag-ctl daemon url --host opencode` (`http://127.0.0.1:<port>/?token=<token>[&swarm=<swarm_id>]`) for the live Two-Plane Swarm Board, DAG inspector, proofs, and browser transcript viewer modal (`GET /api/driver`, `GET /api/transcripts/{conv_id}`), alongside inline `ui://nectere/*` cards where supported.\n")
	b.WriteString("- **OpenCode Multi-Provider Routing (`internal/swarm/host_models.go`):**\n")
	b.WriteString("  - Pass `model: \"auto\"` on `nex_worker_spawn`. Nectere discovers live `provider/model` slugs via `opencode models` (`ModelProfile: \"opencode\"`, `CrossFamilyNative: true`) and routes `DefaultOpenCodeEscalationLadder`: `trivial` -> `anthropic/claude-haiku-5-5`, `standard` -> `google/gemini-3-flash`, `complex` -> `anthropic/claude-sonnet-5-5`, and `critical` -> `anthropic/claude-opus-5-5`.\n\n")
	b.WriteString("## Core Nexum Protocol Rules\n\n")
	b.WriteString("1. **Work Reports (`nex_work_report`):** Keep `content` `<= 200 lines` with cited `file:line` and test evidence; use `outcome=\"specification_defect_reported\"` when criteria contradict repo reality.\n")
	b.WriteString("2. **Zero-Token Parking (`nex_wait`):** Park via `nex_wait(swarm_id=\"all\", wake_mode=\"mentions\"|\"events\"|\"any\")` and end your turn cleanly; never poll with `sleep` or timers.\n")
	b.WriteString("3. **Dirty Workspace Etiquette (`nex_workspace`):** Never revert peer dirty files, run `git add -A`, or run `git checkout -- .` when sibling sessions are active.\n\n")
	fmt.Fprintf(&b, "## Bundled LLM Agent Profiles (`opencode/agents/*.md`, %d Total)\n\n", llmCount)
	b.WriteString("| Agent | Default Role | Mode | Permissions | Artifact |\n")
	b.WriteString("| --- | --- | --- | --- | --- |\n")
	for _, a := range agents {
		if a.IsExecutable {
			continue
		}
		permLabel := "read-only (`edit: deny`, `bash: deny`)"
		if a.HasMutatingTool {
			permLabel = "workspace-write (`edit: allow`, `bash: allow`)"
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | `subagent` | %s | `agents/%s.md` |\n", a.Name, a.DefaultRole, permLabel, a.Name)
	}
	fmt.Fprintf(&b, "\n## Bundled Zero-Token Style #3 Exec Manifests (`opencode/agents/*/agent.json`, %d Total)\n\n", execCount)
	b.WriteString("Executed deterministically by the daemon over `Authorization: Bearer nexexec1.*` (`0` LLM tokens; intentionally omitted from LLM subagent `.md` discovery):\n\n")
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

func adaptSkillForOpenCode(raw string) string {
	fm, body := plugingen.SplitYAMLFrontmatter(raw)
	fm = strings.ReplaceAll(fm, "live AuxPane visualization", "SEP-1865 MCP Apps, standalone browser dashboard & transcript visualization")
	body = strings.ReplaceAll(body, "\r\n", "\n")

	replacements := []struct {
		old string
		new string
	}{
		{
			"via the `nectere_nectere` MCP server (**`31` `nex_*` MCP tools**):",
			"via the `nectere` MCP server (**`31` `nex_*` MCP tools** — local stdio `{env:OPENCODE_NECTERE_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=opencode` and `NECTERE_AUTO_DAEMON=1` configured via `opencode.json` / `plugins/nectere.ts` for interactive OpenCode sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer {env:NECTERE_EXEC_TOKEN}` via per-worker `OPENCODE_CONFIG` for spawned headless `opencode run` / `opencode acp` workers):",
		},
		{
			"via the `nectere_nectere` MCP server (**`29` `nex_*` MCP tools**):",
			"via the `nectere` MCP server (**`31` `nex_*` MCP tools** — local stdio `{env:OPENCODE_NECTERE_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=opencode` and `NECTERE_AUTO_DAEMON=1` configured via `opencode.json` / `plugins/nectere.ts` for interactive OpenCode sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer {env:NECTERE_EXEC_TOKEN}` via per-worker `OPENCODE_CONFIG` for spawned headless `opencode run` / `opencode acp` workers):",
		},
		{
			"via the `nectere_nectere` MCP server (**`31` `nex_*` MCP tools**):",
			"via the `nectere` MCP server (**`31` `nex_*` MCP tools** — local stdio `{env:OPENCODE_NECTERE_ROOT}/bin/nectere-mcp` with `NECTERE_HOST=opencode` and `NECTERE_AUTO_DAEMON=1` configured via `opencode.json` / `plugins/nectere.ts` for interactive OpenCode sessions, or Streamable HTTP `POST /mcp` with `Authorization: Bearer {env:NECTERE_EXEC_TOKEN}` via per-worker `OPENCODE_CONFIG` for spawned headless `opencode run` / `opencode acp` workers):",
		},
		{
			"waking idle members via debounced Language Server notifications.",
			"waking idle members via OpenCode CLI/ACP driver wake notifications (or Comlink v3 peer notifications).",
		},
		{
			"> **Do NOT invoke Antigravity's built-in `swarm` tool** during a `/nectere` session. Use only `nex_*` tools.",
			"> **Do NOT bypass Nexum with ad-hoc subagent loops** during a `/nectere` session. Use only `nex_*` MCP tools.",
		},
		{
			"> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
			"> Extended references: [routing-and-cascades.md](references/routing-and-cascades.md) · [workspace-bus-and-accords.md](references/workspace-bus-and-accords.md) · [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · repo docs: `docs/OPENCODE_DRIVER.md` · `opencode/AGENTS.md`.",
		},
		{
			"   - `PreToolUse` automatically signs caller identity and attaches active `workspace_uris`.",
			"   - `ctx.tool.hook(\"execute.before\")` in `plugins/nectere.ts` (`nectere-hook --format=opencode pre-tool-use`) automatically signs caller identity (`updatedInput` HMAC signing + 30s single-use `args_sha256` ticket fallback via `POST /api/hooks/pre-tool-ticket`) and attaches `workspace_uris`; spawned headless OpenCode workers authenticate directly with `Authorization: Bearer nexexec1.*` on `/mcp` (`NECTERE_WORKER_BEARER=1`).",
		},
		{
			"2. **Immediately share the clickable AuxPane link:**\n   - `[Open Nectere Board](sidecar://nectere/dag_runner/?view=aux)` — AuxPane distinguishes `↩ superseded` and `bypassed` tasks cleanly from active failures.",
			"2. **Surface the live standalone Board & Transcript Viewer URL (`dag-ctl daemon url --host opencode`):**\n   - Share `http://127.0.0.1:<port>/?token=<token>[&swarm=<swarm_id>]` alongside inline SEP-1865 MCP Apps (`ui://nectere/*`) cards where supported (`GET /api/driver` and `GET /api/transcripts/{conv_id}` power the browser transcript viewer modal; distinguishes `↩ superseded` and `bypassed` tasks cleanly from active failures).",
		},
		{
			"3. **Final report:** Summarize verified deliverables, Accord outcomes, and offline verification via AuxPane **Proofs** or `dag-ctl swarm verify --recursive <swarm_id>` (`swarm tree`, `swarm prune`).",
			"3. **Final report:** Summarize verified deliverables, Accord outcomes, and offline verification via the browser dashboard **Proofs** tab or `dag-ctl swarm verify --recursive <swarm_id>` (`swarm tree`, `swarm prune`).",
		},
		{
			"- Run `>=2` reviewers spanning Anthropic + Google (`default_witness_strategy: \"cross_family\"`, `default_witness_count: 2`), `1:2–4` verifier-to-worker ratio, tier-matched by task cost (`opus-low` + `flash-next` for `trivial`/`standard`, `opus-medium` + `flash-next` for `complex`, `opus-high` + `pro-next` for `critical`, optional `opus-max`).",
			"- Run `>=2` reviewers spanning distinct model families (`default_witness_strategy: \"cross_family\"`, `default_witness_count: 2`, enabled natively by OpenCode's multi-provider catalog via `CrossFamilyNative: true`), `1:2–4` verifier-to-worker ratio, tier-matched by task cost (`google/gemini-3-flash` + `anthropic/claude-sonnet-5-5` / `anthropic/claude-opus-5-5` across `anthropic`, `google`, `openai` families).",
		},
		{
			"Full 38-agent catalog and scale profiles: [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
			"Full 42-agent catalog (`32` LLM `.md` subagents + `10` Style #3 `agent.json` exec manifests): [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · `opencode/AGENTS.md`.",
		},
		{
			"Full 42-agent catalog and scale profiles: [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · [WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md) · [WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md) · [WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md).",
			"Full 42-agent catalog (`32` LLM `.md` subagents + `10` Style #3 `agent.json` exec manifests): [specialist-agents-and-scale.md](references/specialist-agents-and-scale.md) · `opencode/AGENTS.md`.",
		},
	}
	for _, r := range replacements {
		body = strings.ReplaceAll(body, r.old, r.new)
	}

	const step24Start = "### 4. Multi-Bucket Cascade, Next-First Pacing & Reversible Annealing (`model: \"auto\"`)"
	const step25Start = "### 5. Output-Size Budget (`<=200 lines`)"
	if sIdx := strings.Index(body, step24Start); sIdx >= 0 {
		if eIdx := strings.Index(body[sIdx:], step25Start); eIdx >= 0 {
			opencodeStep24 := `### 4. OpenCode Multi-Provider Routing (` + "`model: \"auto\"`" + `)
Coordinators spawn workers with ` + "`model`" + ` omitted, ` + "`model: \"auto\"`" + `, or ` + "`model: \"auto:<tier>\"`" + ` and reserve concrete ` + "`model`" + ` + ` + "`strict_model_pin: true`" + ` (or ` + "`allow_spillover: false`" + `; ` + "`strict_model_pin: true`" + ` + ` + "`allow_spillover: true`" + ` is rejected) for exact-model experiments; a bare concrete worker ` + "`model`" + ` is a soft starting hint (` + "`allow_spillover: true`" + ` implied), while concrete verifier models stay fixed. When running under OpenCode (` + "`internal/swarm/host_models.go`" + ` with ` + "`ModelProfile: \"opencode\"`" + ` and ` + "`CrossFamilyNative: true`" + `), Nectere discovers live ` + "`provider/model`" + ` slugs via ` + "`opencode models`" + ` and routes ` + "`DefaultOpenCodeEscalationLadder`" + ` without host placeholder IDs:
- **Stage 1 Warm Recon (` + "`trivial`" + `):** ` + "`micro-shard-scout`" + ` (` + "`anthropic/claude-haiku-5-5`" + `, ` + "`tools: {write: false, edit: false, bash: false}`" + `) for ` + "`<=3`" + `-file read-only shards.
- **Stage 2 Standard Execution (` + "`standard`" + `):** ` + "`google/gemini-3-flash`" + `.
- **Stage 3 Complex Build & Synthesis (` + "`complex`" + `):** ` + "`anthropic/claude-sonnet-5-5`" + ` (` + "`annealing_mode: \"balanced\"`" + ` and ` + "`auto_depth_decay: true`" + ` step down child ranks cleanly at ` + "`depth >= 3`" + `).
- **Stage 4 Critical & Native Cross-Family Verification (` + "`critical`" + ` / verifiers):** ` + "`anthropic/claude-opus-5-5`" + ` for critical workers; independent verifiers route via ` + "`default_witness_strategy: \"cross_family\"`" + ` across distinct concrete vendor families (` + "`google`" + `, ` + "`anthropic`" + `, ` + "`openai`" + `; ` + "`\"auto\"`" + ` is excluded from ` + "`cross_family`" + ` witness pairing) and Comlink v3 ` + "`verifier_farm`" + ` / ` + "`preferred_host_kind`" + ` peers when configured.
- **Read-only verifier / mid-session switch:** Use ` + "`agent: \"synthesizer\"`" + ` + ` + "`permission_policy: \"bounded_research\"`" + ` while keeping ` + "`role: \"verifier\"`" + `; switch waiting models via ` + "`nex_worker_manage(action=\"switch_model\", name=..., model=...)`" + `.

`
			body = body[:sIdx] + opencodeStep24 + body[sIdx+eIdx:]
		}
	}

	body = plugingen.RewriteModelAndToolTokens(body, opencodeRewriteProfile())

	exampleReplacer := strings.NewReplacer(
		`{"name": "ver-opus-low", "role": "verifier", "model": "cross-family verifier", "n": 1, "start_parked": true, "brief": "Tier-matched Anthropic witness (trivial/standard)"},`,
		`{"name": "ver-claude", "role": "verifier", "model": "anthropic/claude-sonnet-5-5", "n": 1, "start_parked": true, "brief": "Cross-family Anthropic witness (trivial/standard)"},`,
		`{"name": "ver-flash", "role": "verifier", "model": "google/gemini-3-flash", "n": 1, "start_parked": true, "brief": "Tier-matched Google witness (trivial/standard)"},`,
		`{"name": "ver-gemini", "role": "verifier", "model": "google/gemini-3-flash", "n": 1, "start_parked": true, "brief": "Cross-family Google witness (trivial/standard)"},`,
		`{"name": "ver-opus-med", "role": "verifier", "model": "cross-family verifier", "n": 1, "start_parked": true, "brief": "Tier-matched Anthropic witness (complex)"},`,
		`{"name": "ver-claude-max", "role": "verifier", "model": "anthropic/claude-opus-5-5", "n": 1, "start_parked": true, "brief": "Tier-matched Anthropic witness (complex)"},`,
		`{"name": "ver-hydro", "role": "verifier", "model": "google/gemini-3-flash", "n": 1, "start_parked": true, "brief": "Tier-matched Google witness (complex)"},`,
		`{"name": "ver-gemini-complex", "role": "verifier", "model": "google/gemini-3-flash", "n": 1, "start_parked": true, "brief": "Tier-matched Google witness (complex)"},`,
		`"ver-opus-low"`, `"ver-claude"`,
		`"ver-flash"`, `"ver-gemini"`,
		`"ver-opus-med"`, `"ver-claude-max"`,
		`"ver-hydro"`, `"ver-gemini-complex"`,
	)
	body = exampleReplacer.Replace(body)

	return "---\n" + strings.TrimSpace(fm) + "\n---\n\n" + strings.TrimSpace(body) + "\n"
}

func adaptSkillReferenceForOpenCode(name, raw string) string {
	body := strings.ReplaceAll(raw, "\r\n", "\n")
	switch name {
	case "routing-and-cascades.md":
		return buildOpenCodeRoutingReference()
	case "specialist-agents-and-scale.md":
		replacer := strings.NewReplacer(
			"[WAVE0_SCALE_PROFILES.md](../../docs/WAVE0_SCALE_PROFILES.md)", "`docs/WAVE0_SCALE_PROFILES.md`",
			"[WAVE1_SUMMARY.md](../../docs/WAVE1_SUMMARY.md)", "`docs/WAVE1_SUMMARY.md`",
			"[WAVE2_SUMMARY.md](../../docs/WAVE2_SUMMARY.md)", "`docs/WAVE2_SUMMARY.md`",
			"`PROCEED_IN_SANDBOX`", "`approval / permission` policy",
			"PROCEED_IN_SANDBOX", "sandboxed execution",
			"no `agents/<slug>/agent.md` duplicates; portable docs stay in `agents_portable/`", "32 flat `agents/<slug>.md` subagent profiles alongside 10 Style #3 `agents/<slug>/agent.json` manifests",
		)
		body = replacer.Replace(body)
	case "workspace-bus-and-accords.md":
		replacer := strings.NewReplacer(
			"# Peer Workspace Bus & Governance Reference (Antigravity)", "# Peer Workspace Bus & Governance Reference (OpenCode)",
			"**Comlink v2**", "**Comlink v3**",
			"Comlink v2 federation peers", "Comlink v3 federation peers",
			"`SessionStart` / `PreInvocation`", "`ctx.session.hook(\"context\")` (`session-start` / `pre-invocation`) / `ctx.tool.hook(\"execute.before\")`",
			"`PostToolUse`", "`tool.execute.after`",
			"`include_offline`, `refresh_profiles`, `limit`", "`preferred_host_kind`, `required_host_kind`, `include_offline`, `refresh_profiles`, `limit`",
		)
		body = replacer.Replace(body)
	}
	body = plugingen.RewriteModelAndToolTokens(body, opencodeRewriteProfile())
	return strings.TrimSpace(body) + "\n"
}

func buildOpenCodeRoutingReference() string {
	return strings.ReplaceAll(`# OpenCode Multi-Provider Model Routing & Comlink v3 Reference

Detailed routing reference supporting [SKILL.md](../SKILL.md) Step 2.4 for OpenCode (~bt~ModelProfile: "opencode"~bt~, ~bt~CrossFamilyNative: true~bt~). Default workers to omitted ~bt~model~bt~, ~bt~model: "auto"~bt~, or ~bt~model: "auto:<tier>"~bt~ on ~bt~nex_worker_spawn~bt~ to route ~bt~DefaultOpenCodeEscalationLadder~bt~ automatically via ~bt~internal/swarm/host_models.go~bt~; a bare concrete worker ~bt~model~bt~ is a soft starting hint (~bt~allow_spillover: true~bt~ implied), so pass ~bt~strict_model_pin: true~bt~ (or ~bt~allow_spillover: false~bt~) to hard-pin exact-model runs while concrete verifier models stay fixed.

## Default OpenCode Escalation Ladder (~bt~DefaultOpenCodeEscalationLadder~bt~)

1. **Stage 1 Warm Recon (~bt~trivial~bt~):** ~bt~anthropic/claude-haiku-5-5~bt~ (~bt~micro-shard-scout~bt~ / ~bt~context-compactor-reducer~bt~, ~bt~tools: {write: false, edit: false, bash: false}~bt~, ~bt~permission: {edit: deny, bash: deny}~bt~) — atomic ~bt~<=3~bt~-file read-only extraction shards, symbol/URL inventories, JSON/YAML parsing, and single-check smoke validations. Never route multi-file refactors, concurrency/crypto reasoning, or witness verification here.
2. **Stage 2 Standard Execution (~bt~standard~bt~ & untagged non-read-only):** ~bt~google/gemini-3-flash~bt~.
3. **Stage 3 Complex Build & Synthesis (~bt~complex~bt~):** ~bt~anthropic/claude-sonnet-5-5~bt~ (~bt~annealing_mode: "balanced"~bt~ and ~bt~auto_depth_decay: true~bt~ step child swarms down cleanly at ~bt~depth >= 3~bt~).
4. **Stage 4 Critical & Native Cross-Family Verification (~bt~critical~bt~ / verifiers):** ~bt~anthropic/claude-opus-5-5~bt~ for critical workers; tier-matched independent verifiers span distinct concrete vendor families (~bt~google~bt~, ~bt~anthropic~bt~, ~bt~openai~bt~).

## Catalog Isolation

- **OpenCode Catalog Isolation:** ~bt~IsOpenCodeModelCatalog(models, profile)~bt~ (~bt~internal/swarm/host_models.go~bt~ & ~bt~internal/swarm/cost.go~bt~) runs ahead of ~bt~IsCursorModelCatalog~bt~ across all 5 dispatch gates, recognizing ~bt~<provider>/<model>~bt~ slugs from ~bt~opencode models~bt~ (~bt~NECTERE_OPENCODE_MODELS~bt~ fallback) while rejecting host placeholder IDs.

## Single-Call OpenCode Multi-Pool Spawn Example

~bt~~bt~~bt~json
nex_swarm_init(
  title="OpenCode Feature Swarm",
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
  {"name": "ver-claude", "role": "verifier", "model": "anthropic/claude-sonnet-5-5", "n": 1, "start_parked": true, "brief": "Cross-family Anthropic witness (trivial/standard)"},
  {"name": "ver-gemini", "role": "verifier", "model": "google/gemini-3-flash", "n": 1, "start_parked": true, "brief": "Cross-family Google witness (trivial/standard)"},
  {"name": "ver-claude-max", "role": "verifier", "model": "anthropic/claude-opus-5-5", "n": 1, "start_parked": true, "brief": "Cross-family Anthropic witness (complex)"},
  {"name": "ver-gemini-complex", "role": "verifier", "model": "google/gemini-3-flash", "n": 1, "start_parked": true, "brief": "Cross-family Google witness (complex)"},
  {"name": "scout", "role": "worker", "agent": "micro-shard-scout", "model": "anthropic/claude-haiku-5-5", "n": 2, "task_prefix": "t0_", "brief": "Atomic <=3-file / single-check read-only trivial shards"},
  {"name": "std", "role": "worker", "model": "google/gemini-3-flash", "n": 2, "task_prefix": "t1_", "brief": "Standard OpenCode execution worker pool"},
  {"name": "builder", "role": "worker", "model": "auto", "n": 1, "task_prefix": "t2_", "brief": "Complex OpenCode lane with Reversible Annealing"}
])
~bt~~bt~~bt~

## Comlink v3 Multi-Host Recipes ("Opus Plans, OpenCode / Antigravity Codes")

Use ~bt~preferred_host_kind~bt~ and ~bt~required_host_kind~bt~ on ~bt~nex_federation_peers~bt~ and ~bt~nex_worker_spawn~bt~ (~bt~"claude"~bt~, ~bt~"opencode"~bt~, ~bt~"cursor"~bt~, ~bt~"codex"~bt~, ~bt~"antigravity"~bt~) to pair Claude Opus planners with OpenCode, Codex, or Antigravity execution lanes and cross-family witnesses:

### Recipe 1 — OpenCode Coordinator Offloading Planning to Claude (~bt~required_host_kind: "claude"~bt~)

~bt~~bt~~bt~json
nex_federation_peers(require_online=true, require_verified_profile=true)
nex_worker_spawn(members=[
  {"name": "opus-architect", "role": "worker", "agent": "accord-stage-architect", "model": "opus", "required_host_kind": "claude", "brief": "Architecture planner on Claude peer"},
  {"name": "opencode-coder", "role": "worker", "agent": "nexum-worker", "model": "google/gemini-3-flash", "preferred_host_kind": "opencode", "brief": "Standard OpenCode implementation lane"},
  {"name": "ver-anthropic", "role": "verifier", "model": "anthropic/claude-sonnet-5-5", "start_parked": true},
  {"name": "ver-openai", "role": "verifier", "model": "openai/gpt-5.3-codex", "preferred_host_kind": "opencode", "start_parked": true}
])
~bt~~bt~~bt~

### Recipe 2 — Multi-Host Cross-Fleet Execution (OpenCode + Antigravity/Codex Peers)

~bt~~bt~~bt~json
nex_worker_spawn(pools=[
  {"name": "planner-opus", "role": "worker", "model": "anthropic/claude-opus-5-5", "preferred_host_kind": "opencode", "n": 1, "task_prefix": "t0_plan_", "brief": "Opus contract author"},
  {"name": "exec-opencode", "role": "worker", "model": "auto", "preferred_host_kind": "opencode", "n": 2, "task_prefix": "t1_oc_", "brief": "OpenCode standard/complex pool"},
  {"name": "exec-codex", "role": "worker", "model": "auto", "required_host_kind": "codex", "n": 1, "task_prefix": "t1_cx_", "brief": "Codex execution peer"},
  {"name": "ver-farm", "role": "verifier", "model": "auto", "preferred_host_kind": "opencode", "n": 2, "start_parked": true, "brief": "Cross-family remote verifier pool"}
])
~bt~~bt~~bt~

- **Read-only CLI verifier / mid-session switch:** Use ~bt~agent: "synthesizer"~bt~ with ~bt~permission_policy: "bounded_research"~bt~ while keeping ~bt~role: "verifier"~bt~; switch waiting models via ~bt~nex_worker_manage(action="switch_model", name=..., model=...)~bt~.
`, "~bt~", "`")
}
