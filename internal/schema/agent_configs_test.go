package schema_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/profiletext"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/swarm/modelprofile"
	"gopkg.in/yaml.v3"
)

var validBuiltinTools = []string{
	"read_file", "write_file", "edit_file", "search_web",
	"run_command", "manage_task", "send_message", "schedule",
	"invoke_subagent", "define_subagent", "manage_subagents", "ask_question",
	"update_focus", "update_steps",
	"swarm_manage", "swarm_post_message", "swarm_read_board", "swarm_wait",
}

var (
	forbiddenNativeSwarm   = []string{"swarm_manage", "swarm_post_message", "swarm_read_board", "swarm_wait"}
	readOnlyForbiddenTools = []string{"write_file", "edit_file", "run_command", "swarm_manage"}
	mutatingLLMAgents      = []string{
		"comlink-remote-executor",
		"external-ci-incident-responder",
		"nexum-worker",
		"sandbox-hw-executor",
		"speculative-hedge-racer",
		"swarm-researcher",
		"synthesizer",
		"worktree-merge-train",
	}

	staleNexumReleaseRe       = regexp.MustCompile(`\bNexum\s+v[0-9]+\.[0-9]+(?:\.[0-9]+)?\b`)
	nexToolMentionRe          = regexp.MustCompile(`\b(nex_[a-z_]+)\b`)
	mcpToolDefNameRe          = regexp.MustCompile(`Name:\s*"(nex_[a-z_]+)"`)
	codexSandboxModeRe        = regexp.MustCompile(`(?m)^sandbox_mode\s*=\s*"([^"]+)"`)
	conciergeForbiddenStrings = []string{
		"handset.Native",
		"handset",
		"4,096",
		"4096",
		"3,500",
		"3500",
		"chan(64)",
	}
)

func TestShippedAgentConfigsAndPipelines(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	// 1. Validate all 42 shipped agents: 32 portable LLM agents (agent.md-only) + 10 Style #3 executable agents (agent.json).
	coreMainAgents := []string{
		"dag-coordinator",
		"swarm-researcher",
		"red-team-auditor",
		"synthesizer",
		"nexum-worker",
		"nexum-verifier",
	}
	style3Agents := []string{
		"bft-authority-node",
		"binding-actuation-executor",
		"brokered-verify-worker",
		"comlink-event-sentinel",
		"comlink-mesh-broker",
		"crypto-proof-verifier",
		"threshold-decrypt-custodian",
		"throughput-pacer-daemon",
		"tree-budget-treasurer",
		"zero-token-gate-witness",
	}
	agentsRoot := filepath.Join(root, "agents")
	entries, err := os.ReadDir(agentsRoot)
	if err != nil {
		t.Fatalf("read agents dir %s: %v", agentsRoot, err)
	}
	discovered := make(map[string]bool, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		name := entry.Name()
		discovered[name] = true
		dir := filepath.Join(agentsRoot, name)

		if slices.Contains(style3Agents, name) {
			rawJSON, err := os.ReadFile(filepath.Join(dir, "agent.json"))
			if err != nil {
				t.Fatalf("missing Style #3 agent.json for %s: %v", name, err)
			}
			var manifest struct {
				Name        string `json:"name"`
				Description string `json:"description"`
				MainAgent   bool   `json:"main_agent"`
				Subagent    bool   `json:"subagent"`
				CommandSpec *struct {
					Command string `json:"command"`
					Binary  string `json:"binary"`
				} `json:"command_spec"`
			}
			if err := json.Unmarshal(rawJSON, &manifest); err != nil {
				t.Fatalf("invalid agent.json for %s: %v", name, err)
			}
			if manifest.Name != name || strings.TrimSpace(manifest.Description) == "" || manifest.CommandSpec == nil {
				t.Fatalf("invalid Style #3 manifest for %s: %+v", name, manifest)
			}
			if strings.TrimSpace(manifest.CommandSpec.Command) == "" && strings.TrimSpace(manifest.CommandSpec.Binary) == "" {
				t.Fatalf("Style #3 agent %s missing command_spec.command/binary", name)
			}
			if !manifest.MainAgent && !manifest.Subagent {
				t.Fatalf("Style #3 agent %s must set subagent:true or main_agent:true", name)
			}
			continue
		}

		for _, legacy := range []string{"agent.json", "config.yaml"} {
			p := filepath.Join(dir, legacy)
			if _, statErr := os.Stat(p); statErr == nil {
				t.Fatalf("LLM agent %s must use agent.md-only layout; unexpected file %s", name, legacy)
			} else if !os.IsNotExist(statErr) {
				t.Fatalf("stat %s for %s: %v", legacy, name, statErr)
			}
		}

		rawMD, err := os.ReadFile(filepath.Join(dir, "agent.md"))
		if err != nil {
			t.Fatalf("missing portable agent.md for %s: %v", name, err)
		}
		mdText := strings.ReplaceAll(string(rawMD), "\r\n", "\n")
		parts := strings.SplitN(mdText, "---\n", 3)
		if len(parts) < 3 || parts[0] != "" {
			t.Fatalf("agent.md for %s missing YAML frontmatter delimiters", name)
		}
		var fm struct {
			Name                   string   `yaml:"name"`
			Description            string   `yaml:"description"`
			Tools                  []string `yaml:"tools"`
			MainAgent              bool     `yaml:"mainAgent"`
			Subagent               bool     `yaml:"subagent"`
			CommandExecutionPolicy string   `yaml:"commandExecutionPolicy"`
		}
		if err := yaml.Unmarshal([]byte(parts[1]), &fm); err != nil {
			t.Fatalf("invalid frontmatter in agent.md for %s: %v", name, err)
		}
		if fm.Name != name || strings.TrimSpace(fm.Description) == "" {
			t.Fatalf("unexpected agent.md frontmatter for %s: %+v", name, fm)
		}
		if slices.Contains(coreMainAgents, name) && !fm.MainAgent {
			t.Fatalf("core agent.md for %s must set mainAgent:true", name)
		}
		if !slices.Contains(coreMainAgents, name) && fm.MainAgent {
			t.Fatalf("subagent agent.md for %s must set mainAgent:false", name)
		}
		if fm.CommandExecutionPolicy != "" && !slices.Contains([]string{"off", "auto", "eager", "sandbox"}, fm.CommandExecutionPolicy) {
			t.Fatalf("agent.md for %s has invalid commandExecutionPolicy %q", name, fm.CommandExecutionPolicy)
		}
		for _, tool := range fm.Tools {
			if !slices.Contains(validBuiltinTools, tool) {
				t.Fatalf("agent.md for %s declares unrecognized or non-portable tool %q", name, tool)
			}
		}
		if slices.Contains(mutatingLLMAgents, name) {
			hasMutating := slices.Contains(fm.Tools, "write_file") ||
				slices.Contains(fm.Tools, "edit_file") ||
				slices.Contains(fm.Tools, "run_command")
			if !hasMutating {
				t.Fatalf("mutating agent.md %s must mount at least one mutating tool", name)
			}
		} else {
			for _, forbidden := range readOnlyForbiddenTools {
				if slices.Contains(fm.Tools, forbidden) {
					t.Fatalf("read-only agent.md %s must not mount %s", name, forbidden)
				}
			}
		}
		for _, forbidden := range forbiddenNativeSwarm {
			if slices.Contains(fm.Tools, forbidden) {
				t.Fatalf("agent.md %s must not mount native swarm tool %s (Nectere-first)", name, forbidden)
			}
		}
		if renderedMD := profiletext.ForHostRender(name, rawMD); !bytes.Equal(renderedMD, rawMD) {
			assertIdenticalAgentRoleAndPermissions(t, "agents/"+name+"/agent.md", string(rawMD), string(renderedMD))
		}
	}
	for _, core := range coreMainAgents {
		if !discovered[core] {
			t.Fatalf("missing required core shipped agent %q", core)
		}
	}
	for _, s3 := range style3Agents {
		if !discovered[s3] {
			t.Fatalf("missing required Style #3 agent %q", s3)
		}
	}
	if !discovered["dynamic-steering-controller"] {
		t.Fatalf("missing required shipped agent %q", "dynamic-steering-controller")
	}
	if len(discovered) != 42 {
		t.Fatalf("expected 42 shipped agents, got %d", len(discovered))
	}

	// 2. Validate plugin manifests (plugin.json, mcp_config.json, hooks.json, sidecar.json).
	for _, rel := range []string{"plugin.json", "mcp_config.json", "hooks.json", "sidecars/dag_runner/sidecar.json"} {
		raw, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatalf("missing manifest %s: %v", rel, err)
		}
		var parsed map[string]any
		if err := json.Unmarshal(raw, &parsed); err != nil {
			t.Fatalf("invalid JSON in %s: %v", rel, err)
		}
		if rel == "plugin.json" {
			if gotName, _ := parsed["name"].(string); gotName != "nectere" {
				t.Fatalf("plugin.json name = %q, want %q", gotName, "nectere")
			}
		}
	}

	// 3. Validate every shipped starter pipeline (including `uses:` sub-DAG composition and `swarm_mode: nexum`).
	pipelines := []string{
		"pipelines/nexum_swarm_sealed_accord.yaml",
		"pipelines/specialist_tier0_swarm.yaml",
		"pipelines/swarm_then_continue.yaml",
		"pipelines/research_audit_synthesize.yaml",
		"pipelines/swarm_fork_accord.yaml",
		"pipelines/components/audit_and_synthesize.yaml",
	}
	for _, rel := range pipelines {
		plan, err := schema.LoadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatalf("pipeline %s failed validation: %v", rel, err)
		}
		if len(plan.TopoOrder) == 0 {
			t.Fatalf("pipeline %s has empty topological order", rel)
		}
		if rel == "pipelines/swarm_then_continue.yaml" || rel == "pipelines/research_audit_synthesize.yaml" || rel == "pipelines/swarm_fork_accord.yaml" {
			n, ok := plan.NodesByID["swarm_research"]
			if !ok || n.SwarmMode != schema.SwarmModeNexum {
				t.Fatalf("%s swarm_research expected swarm_mode=nexum, got %+v", rel, n)
			}
		}
	}
}

func loadShippedMCPToolNames(t *testing.T, root string) map[string]bool {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(root, "internal", "mcp", "tools.go"))
	if err != nil {
		t.Fatalf("read internal/mcp/tools.go: %v", err)
	}
	matches := mcpToolDefNameRe.FindAllStringSubmatch(string(raw), -1)
	tools := make(map[string]bool, len(matches))
	for _, m := range matches {
		tools[m[1]] = true
	}
	if len(tools) < 30 {
		t.Fatalf("expected >=30 shipped MCP tools in internal/mcp/tools.go, found %d", len(tools))
	}
	return tools
}

func assertNoStaleNexumRelease(t *testing.T, label, text string) {
	t.Helper()
	if match := staleNexumReleaseRe.FindString(text); match != "" {
		t.Errorf("%s contains obsolete Nexum release string %q (describe supported behavior or protocol versions instead)", label, match)
	}
}

func assertValidNexToolRefs(t *testing.T, label, text string, validTools map[string]bool) {
	t.Helper()
	for _, loc := range nexToolMentionRe.FindAllStringSubmatchIndex(text, -1) {
		end := loc[1]
		if end < len(text) && text[end] == '*' {
			continue
		}
		tok := text[loc[2]:loc[3]]
		if !validTools[tok] {
			t.Errorf("%s references unknown MCP tool %q", label, tok)
		}
	}
}

func assertMobileConciergeContracts(t *testing.T, label, text string) {
	t.Helper()
	lower := strings.ToLower(text)
	for _, forbidden := range conciergeForbiddenStrings {
		if strings.Contains(lower, strings.ToLower(forbidden)) {
			t.Errorf("%s must not duplicate handset/transport constant %q", label, forbidden)
		}
	}
	if !strings.Contains(lower, "read-only") || !strings.Contains(text, "ZERO autonomous") {
		t.Errorf("%s must preserve strictly read-only, zero-autonomous-override role", label)
	}
}

func splitPromptFrontmatter(t *testing.T, label, raw string) (string, string) {
	t.Helper()
	norm := strings.ReplaceAll(raw, "\r\n", "\n")
	parts := strings.SplitN(norm, "---\n", 3)
	if len(parts) < 3 || parts[0] != "" {
		t.Fatalf("%s missing YAML frontmatter delimiters", label)
	}
	return parts[1], parts[2]
}

func assertIdenticalAgentRoleAndPermissions(t *testing.T, label, signedRaw, rendered string) {
	t.Helper()
	type frontmatterMeta struct {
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
	origFMText, _ := splitPromptFrontmatter(t, label+" (signed mirror)", signedRaw)
	rendFMText, _ := splitPromptFrontmatter(t, label+" (rendered)", rendered)
	var origFM, rendFM frontmatterMeta
	if err := yaml.Unmarshal([]byte(origFMText), &origFM); err != nil {
		t.Fatalf("parse %s signed frontmatter: %v", label, err)
	}
	if err := yaml.Unmarshal([]byte(rendFMText), &rendFM); err != nil {
		t.Fatalf("parse %s rendered frontmatter: %v", label, err)
	}
	if strings.TrimSpace(rendFM.Description) == "" {
		t.Errorf("%s rendered profile has empty description", label)
	}
	if origFM.Name != rendFM.Name ||
		!slices.Equal(origFM.Tools, rendFM.Tools) ||
		origFM.MainAgent != rendFM.MainAgent ||
		origFM.Subagent != rendFM.Subagent ||
		origFM.Hidden != rendFM.Hidden ||
		origFM.CommandExecutionPolicy != rendFM.CommandExecutionPolicy ||
		origFM.InheritCustomizations != rendFM.InheritCustomizations ||
		origFM.InheritMCP != rendFM.InheritMCP ||
		origFM.DefaultRole != rendFM.DefaultRole ||
		origFM.QuotaClass != rendFM.QuotaClass ||
		origFM.DefaultPermissionPolicy != rendFM.DefaultPermissionPolicy ||
		!slices.Equal(origFM.CapabilityTags, rendFM.CapabilityTags) ||
		origFM.Model != rendFM.Model {
		t.Errorf("%s rendered profile changed tool/role/permission metadata:\n  signed:   %+v\n  rendered: %+v", label, origFM, rendFM)
	}
}

func TestPromptAndSkillSchemaContracts(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	validMCPTools := loadShippedMCPToolNames(t, root)

	canonicalAgentMDs, err := filepath.Glob(filepath.Join(root, "agents", "*", "agent.md"))
	if err != nil {
		t.Fatalf("glob canonical agent.md: %v", err)
	}
	slices.Sort(canonicalAgentMDs)
	if len(canonicalAgentMDs) != 32 {
		t.Fatalf("expected 32 canonical agents/*/agent.md files, got %d", len(canonicalAgentMDs))
	}
	canonicalSlugs := make([]string, 0, len(canonicalAgentMDs))
	for _, abs := range canonicalAgentMDs {
		canonicalSlugs = append(canonicalSlugs, filepath.Base(filepath.Dir(abs)))
	}

	nectereRefPaths, err := filepath.Glob(filepath.Join(root, "skills", "nectere", "references", "*.md"))
	if err != nil {
		t.Fatalf("glob skills/nectere/references/*.md: %v", err)
	}
	slices.Sort(nectereRefPaths)

	promptFiles := []string{
		"skills/nectere/SKILL.md",
		"skills/dag/SKILL.md",
	}
	for _, abs := range nectereRefPaths {
		rel, relErr := filepath.Rel(root, abs)
		if relErr != nil {
			t.Fatal(relErr)
		}
		promptFiles = append(promptFiles, filepath.ToSlash(rel))
	}
	for _, slug := range canonicalSlugs {
		promptFiles = append(promptFiles, "agents/"+slug+"/agent.md")
	}

	forbiddenPatterns := []struct {
		name string
		re   *regexp.Regexp
	}{
		{name: `wake_mode="all"`, re: regexp.MustCompile(`wake_mode\s*[:=]\s*["']?all["']?`)},
		{name: `required_witnesses`, re: regexp.MustCompile(`\brequired_witnesses\b`)},
		{name: `verdict approve/dissent`, re: regexp.MustCompile(`verdict\s*[:=]\s*["'](approve|dissent)["']`)},
		{name: `bare veto_option`, re: regexp.MustCompile(`\bveto_option\b`)},
		{name: `option_guards`, re: regexp.MustCompile(`\boption_guards\b`)},
		{name: `work_report full output`, re: regexp.MustCompile("full `output`")},
		{name: `work_report artifacts map`, re: regexp.MustCompile("`artifacts` map")},
	}
	checkForbidden := func(t *testing.T, label, text string) {
		t.Helper()
		for _, fp := range forbiddenPatterns {
			if loc := fp.re.FindString(text); loc != "" {
				t.Errorf("%s contains forbidden schema-drift pattern %s (matched %q)", label, fp.name, loc)
			}
		}
	}

	// Signed pilot extension agent mirrors remain byte-identical on disk and are
	// verified independently by internal/extension (TestPilotMirrors). Validate
	// the host-rendered profile text returned by profiletext.ForHostRender here
	// while ensuring signed mirrors retain unchanged permissions and valid tools.
	contents := make(map[string]string, len(promptFiles))
	for _, rel := range promptFiles {
		raw, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		effective := raw
		if strings.HasPrefix(rel, "agents/") && strings.HasSuffix(rel, "/agent.md") {
			slug := strings.TrimSuffix(strings.TrimPrefix(rel, "agents/"), "/agent.md")
			effective = profiletext.ForHostRender(slug, raw)
			if !bytes.Equal(effective, raw) {
				checkForbidden(t, rel+" (signed mirror)", string(raw))
				assertValidNexToolRefs(t, rel+" (signed mirror)", string(raw), validMCPTools)
				assertIdenticalAgentRoleAndPermissions(t, rel, string(raw), string(effective))
			}
		}
		text := string(effective)
		contents[rel] = text
		checkForbidden(t, rel, text)
		assertValidNexToolRefs(t, rel, text, validMCPTools)
		assertNoStaleNexumRelease(t, rel, text)
	}
	assertMobileConciergeContracts(t, "agents/mobile-accord-concierge/agent.md", contents["agents/mobile-accord-concierge/agent.md"])

	requiredByFile := map[string][]string{
		"skills/nectere/SKILL.md": {
			`docs/first-swarm.md`,
			`nectere_nectere`, `sidecar://nectere/dag_runner/?view=aux`,
			`"mentions"`, `"events"`, `"any"`,
			`reason`, `auto_reclaim`, `accept_all_reviewed`,
			`evidence_tasks`, `voter_roles`, `mandatory_roles`,
			`content`, `summary`, `outcome`, `claim_next_ready`,
			`dissent`, `assessment`, `reviews`,
			`gate_id`, `option_id`, `veto_option_id`, `veto_evidence_ids`, `rationale`,
			`text`, `silent`, `notify`,
			`unread_only`, `kinds`, `format`,
			`next_ready`, `witnesses`, `claims`,
			`members`, `start_parked`, `witness_pool`, `kill_members`,
			`flash-lite`, `flash-next`, "`pro`", `pro-next`, `pro-max`, `opus-high`,
			`1:2–4`, `<=200 lines`, `auto_settle`, `cross_family`, `owned_paths`, `task_prefix`,
			`goal_store_mode`, `consensus_mode`, `freeze_proposals`, `prepare_threshold_snapshot`, `contribute_partial`, `include_v3_proofs`,
		},
		"skills/nectere/references/workspace-bus-and-accords.md": {
			`require_evidence_tasks`, `require_accepted`, `require_no_witness_dissent`, `extra_mandatory_roles`,
			`veto_overridable`, `override_weight`, `veto_allowed_roles`, `min_approval_margin_weight`,
			`reveal_rationale_authors`, `NECTERE_NEXUM_CACHE_MB`, `NECTERE_NEXUM_TOTAL_CACHE_MB`, `CacheBytes`,
		},
		"skills/dag/SKILL.md": {
			`nectere_nectere`, `sidecar://nectere/dag_runner/?view=aux`,
			`witnesses`, `flash-lite`, `pro-next`, `pro-high`, `annealing_mode`, `auto_depth_decay`,
			`start_parked`, `<=200 lines`, `auto_reclaim`, `kill_members`,
		},
		"agents/nexum-worker/agent.md": {
			`nectere_nectere`, `nex_work_report`, `content`, `summary`, `outcome`, `claim_next_ready`, `park`,
			`nex_board_post`, `text`, `silent`, `notify`,
			`nex_task_claim`, `next_ready`,
			`nex_accord_vote`, `gate_id`, `option_id`, `veto_option_id`, `veto_evidence_ids`,
			`nex_wait`, `<=200 lines`,
		},
		"agents/nexum-verifier/agent.md": {
			`nectere_nectere`, `nex_witness_review`, `dissent`, `assessment`, `reviews`,
			`nex_accord_vote`, `gate_id`, `option_id`, `veto_option_id`, `veto_evidence_ids`, `rationale`,
			`nex_artifact_read`, `nex_board_post`, `nex_wait`,
		},
		"agents/swarm-researcher/agent.md": {
			`nectere_nectere`, `flash-lite`, `pro-next`, `flash-next`,
			`<=200 lines`, `nex_work_report`, `nex_wait`,
		},
		"agents/synthesizer/agent.md": {
			`nex_artifact_read`, `nex_witness_review`, `dissent`, `assessment`, `nex_accord_vote`, `veto_option_id`, `nex_wait`,
		},
		"agents/red-team-auditor/agent.md": {
			`nex_artifact_read`, `nex_witness_review`, `dissent`, `assessment`, `nex_accord_vote`, `veto_option_id`, `nex_wait`,
		},
		"agents/dag-coordinator/agent.md": {
			`flash-lite`, `pro-next`, `start_parked`, `<=200 lines`, `nex_wait`,
		},
	}

	for rel, tokens := range requiredByFile {
		text := contents[rel]
		for _, tok := range tokens {
			if !strings.Contains(text, tok) {
				t.Errorf("%s missing required canonical token %q", rel, tok)
			}
		}
	}

	t.Run("generated_host_bundles", func(t *testing.T) {
		for _, slug := range canonicalSlugs {
			isMutating := slices.Contains(mutatingLLMAgents, slug)

			// Claude agent prompt
			claudeRel := "claude/agents/" + slug + ".md"
			claudeRaw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(claudeRel)))
			if err != nil {
				t.Fatalf("read %s: %v", claudeRel, err)
			}
			claudeText := string(claudeRaw)
			checkForbidden(t, claudeRel, claudeText)
			assertNoStaleNexumRelease(t, claudeRel, claudeText)
			assertValidNexToolRefs(t, claudeRel, claudeText, validMCPTools)
			claudeFMText, _ := splitPromptFrontmatter(t, claudeRel, claudeText)
			var claudeFM struct {
				PermissionMode  string `yaml:"permissionMode"`
				DisallowedTools string `yaml:"disallowedTools"`
			}
			if err := yaml.Unmarshal([]byte(claudeFMText), &claudeFM); err != nil {
				t.Fatalf("parse %s frontmatter: %v", claudeRel, err)
			}
			if !isMutating {
				if claudeFM.PermissionMode != "plan" || !strings.Contains(claudeFM.DisallowedTools, "Edit") || !strings.Contains(claudeFM.DisallowedTools, "Write") {
					t.Errorf("%s read-only agent lost Claude read-only permissions: %+v", claudeRel, claudeFM)
				}
			} else if claudeFM.PermissionMode == "plan" {
				t.Errorf("%s mutating agent unexpectedly set permissionMode=plan", claudeRel)
			}
			if slug == "mobile-accord-concierge" {
				assertMobileConciergeContracts(t, claudeRel, claudeText)
			}

			// OpenCode agent prompt
			opencodeRel := "opencode/agents/" + slug + ".md"
			opencodeRaw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(opencodeRel)))
			if err != nil {
				t.Fatalf("read %s: %v", opencodeRel, err)
			}
			opencodeText := string(opencodeRaw)
			checkForbidden(t, opencodeRel, opencodeText)
			assertNoStaleNexumRelease(t, opencodeRel, opencodeText)
			assertValidNexToolRefs(t, opencodeRel, opencodeText, validMCPTools)
			opencodeFMText, _ := splitPromptFrontmatter(t, opencodeRel, opencodeText)
			var opencodeFM struct {
				Tools struct {
					Write bool `yaml:"write"`
					Edit  bool `yaml:"edit"`
					Bash  bool `yaml:"bash"`
				} `yaml:"tools"`
				Permission struct {
					Edit string `yaml:"edit"`
					Bash string `yaml:"bash"`
				} `yaml:"permission"`
			}
			if err := yaml.Unmarshal([]byte(opencodeFMText), &opencodeFM); err != nil {
				t.Fatalf("parse %s frontmatter: %v", opencodeRel, err)
			}
			if !isMutating {
				if opencodeFM.Tools.Write || opencodeFM.Tools.Edit || opencodeFM.Tools.Bash ||
					opencodeFM.Permission.Edit != "deny" || opencodeFM.Permission.Bash != "deny" {
					t.Errorf("%s read-only agent lost OpenCode read-only permissions: %+v", opencodeRel, opencodeFM)
				}
			} else if opencodeFM.Permission.Edit != "allow" {
				t.Errorf("%s mutating agent lost OpenCode edit permission: %+v", opencodeRel, opencodeFM)
			}
			if slug == "mobile-accord-concierge" {
				assertMobileConciergeContracts(t, opencodeRel, opencodeText)
			}

			// Codex agent prompt
			codexRel := "codex/agents/" + slug + ".toml"
			codexRaw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(codexRel)))
			if err != nil {
				t.Fatalf("read %s: %v", codexRel, err)
			}
			codexText := string(codexRaw)
			checkForbidden(t, codexRel, codexText)
			assertNoStaleNexumRelease(t, codexRel, codexText)
			assertValidNexToolRefs(t, codexRel, codexText, validMCPTools)
			sandboxMatch := codexSandboxModeRe.FindStringSubmatch(codexText)
			wantSandbox := "read-only"
			if isMutating {
				wantSandbox = "workspace-write"
			}
			if len(sandboxMatch) < 2 || sandboxMatch[1] != wantSandbox {
				t.Errorf("%s sandbox_mode = %v, want %q", codexRel, sandboxMatch, wantSandbox)
			}
			if slug == "mobile-accord-concierge" {
				assertMobileConciergeContracts(t, codexRel, codexText)
			}

			// Cursor agent prompt
			cursorRel := "cursor/agents/" + slug + ".md"
			cursorRaw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(cursorRel)))
			if err != nil {
				t.Fatalf("read %s: %v", cursorRel, err)
			}
			cursorText := string(cursorRaw)
			checkForbidden(t, cursorRel, cursorText)
			assertNoStaleNexumRelease(t, cursorRel, cursorText)
			assertValidNexToolRefs(t, cursorRel, cursorText, validMCPTools)
			cursorFMText, _ := splitPromptFrontmatter(t, cursorRel, cursorText)
			var cursorFM struct {
				Readonly bool `yaml:"readonly"`
			}
			if err := yaml.Unmarshal([]byte(cursorFMText), &cursorFM); err != nil {
				t.Fatalf("parse %s frontmatter: %v", cursorRel, err)
			}
			if cursorFM.Readonly != !isMutating {
				t.Errorf("%s readonly = %v, want %v", cursorRel, cursorFM.Readonly, !isMutating)
			}
			if slug == "mobile-accord-concierge" {
				assertMobileConciergeContracts(t, cursorRel, cursorText)
			}
		}

		hostDocFiles := []string{
			"claude/skills/nectere/SKILL.md",
			"claude/skills/nectere/references/routing-and-cascades.md",
			"claude/skills/nectere/references/specialist-agents-and-scale.md",
			"claude/skills/nectere/references/workspace-bus-and-accords.md",
			"opencode/AGENTS.md",
			"opencode/skills/nectere/SKILL.md",
			"opencode/skills/nectere/references/routing-and-cascades.md",
			"opencode/skills/nectere/references/specialist-agents-and-scale.md",
			"opencode/skills/nectere/references/workspace-bus-and-accords.md",
			"codex/AGENTS.md",
			"codex/skills/nectere/SKILL.md",
			"cursor/skills/nectere/SKILL.md",
			"cursor/skills/nectere/references/routing-and-cascades.md",
			"cursor/skills/nectere/references/specialist-agents-and-scale.md",
			"cursor/skills/nectere/references/workspace-bus-and-accords.md",
			"cursor/rules/nectere-routing.mdc",
		}
		for _, rel := range hostDocFiles {
			raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
			if err != nil {
				t.Fatalf("read %s: %v", rel, err)
			}
			text := string(raw)
			checkForbidden(t, rel, text)
			assertNoStaleNexumRelease(t, rel, text)
			assertValidNexToolRefs(t, rel, text, validMCPTools)
		}
	})

	t.Run("overlay_fixture", func(t *testing.T) {
		const overlayProfileJSON = `{
  "name": "acme-overlay-fixture",
  "host_brand": "acme",
  "mcp_server_name": "acme_nectere",
  "mcp_schema_dir": "~/.config/acme/mcp/acme_nectere",
  "prompt_mixins": ["org_identity", "org_workspace_rules"],
  "extra_builtin_tools": ["org_doc_search"],
  "tier_defaults": {
    "trivial": "acme-lite",
    "standard": "acme-std",
    "complex": "acme-pro",
    "critical": "acme-max"
  },
  "models": [
    {"code": "MODEL_ACME_LITE", "alias": "acme-lite", "label": "Acme Lite", "family": "acme", "rank": 1},
    {"code": "MODEL_ACME_STD", "alias": "acme-std", "label": "Acme Standard", "family": "acme", "rank": 2},
    {"code": "MODEL_ACME_PRO", "alias": "acme-pro", "label": "Acme Pro", "family": "acme", "rank": 3},
    {"code": "MODEL_ACME_MAX", "alias": "acme-max", "label": "Acme Max", "family": "acme", "rank": 4}
  ]
}`
		prof, err := modelprofile.Parse([]byte(overlayProfileJSON))
		if err != nil {
			t.Fatalf("parse overlay fixture profile: %v", err)
		}
		trimmedSchemaDir := strings.TrimSuffix(strings.TrimRight(prof.MCPSchemaDir, "/"), "/*.json")
		overlayReplacer := strings.NewReplacer(
			"~/.gemini/antigravity/mcp/nectere_nectere", trimmedSchemaDir,
			"~/.gemini/antigravity/mcp", filepath.ToSlash(filepath.Dir(trimmedSchemaDir)),
			"nectere_nectere", prof.MCPServerName,
		)

		for _, slug := range canonicalSlugs {
			rel := "agents/" + slug + "/agent.md"
			fmText, body := splitPromptFrontmatter(t, rel, contents[rel])
			var fm struct {
				Name        string   `yaml:"name"`
				Description string   `yaml:"description"`
				Tools       []string `yaml:"tools"`
				MainAgent   bool     `yaml:"mainAgent"`
			}
			if err := yaml.Unmarshal([]byte(fmText), &fm); err != nil {
				t.Fatalf("parse %s frontmatter: %v", rel, err)
			}

			renderedDesc := overlayReplacer.Replace(fm.Description)
			renderedBody := overlayReplacer.Replace(body)
			rendered := renderedDesc + "\n" + renderedBody
			label := "overlay(" + slug + ")"
			checkForbidden(t, label, rendered)
			assertNoStaleNexumRelease(t, label, rendered)
			assertValidNexToolRefs(t, label, rendered, validMCPTools)
			if strings.Contains(rendered, "nectere_nectere") || strings.Contains(rendered, "~/.gemini/antigravity/mcp") {
				t.Errorf("%s left unrewritten default MCP identifier or schema path", label)
			}

			// Mirror overlay tool merging: only main agents receive extra_builtin_tools;
			// read-only agents must never acquire mutating tools.
			effectiveTools := slices.Clone(fm.Tools)
			if fm.MainAgent {
				effectiveTools = append(effectiveTools, prof.ExtraBuiltinTools...)
			}
			if !slices.Contains(mutatingLLMAgents, slug) {
				for _, forbidden := range readOnlyForbiddenTools {
					if slices.Contains(effectiveTools, forbidden) {
						t.Errorf("%s read-only agent acquired forbidden tool %q", label, forbidden)
					}
				}
			}
			if slug == "mobile-accord-concierge" {
				assertMobileConciergeContracts(t, label, rendered)
				if slices.Contains(effectiveTools, "org_doc_search") {
					t.Errorf("%s subagent unexpectedly received main-agent extra_builtin_tools", label)
				}
			}
		}
	})
}

func TestNativeAntigravityPluginContracts(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	// 1. skills/nectere/SKILL.md body must stay strictly <= 23,500 bytes.
	rawSkill, err := os.ReadFile(filepath.Join(root, "skills/nectere/SKILL.md"))
	if err != nil {
		t.Fatalf("read skills/nectere/SKILL.md: %v", err)
	}
	skillText := strings.ReplaceAll(string(rawSkill), "\r\n", "\n")
	skillParts := strings.SplitN(skillText, "---\n", 3)
	if len(skillParts) < 3 || skillParts[0] != "" {
		t.Fatalf("skills/nectere/SKILL.md missing valid YAML frontmatter delimiters")
	}
	const maxSkillBodyBytes = 23500
	if bodyLen := len(skillParts[2]); bodyLen == 0 || bodyLen > maxSkillBodyBytes {
		t.Fatalf("skills/nectere/SKILL.md body is %d bytes (want 1..%d)", bodyLen, maxSkillBodyBytes)
	}

	// 2. rules/nectere-routing.md must exist with trigger: model_decision, non-empty description, <= 24,000 bytes.
	rawRule, err := os.ReadFile(filepath.Join(root, "rules/nectere-routing.md"))
	if err != nil {
		t.Fatalf("read rules/nectere-routing.md: %v", err)
	}
	const maxRuleBytes = 24000
	if len(rawRule) > maxRuleBytes {
		t.Fatalf("rules/nectere-routing.md is %d bytes (want <= %d)", len(rawRule), maxRuleBytes)
	}
	ruleText := strings.ReplaceAll(string(rawRule), "\r\n", "\n")
	ruleParts := strings.SplitN(ruleText, "---\n", 3)
	if len(ruleParts) < 3 || ruleParts[0] != "" {
		t.Fatalf("rules/nectere-routing.md missing valid YAML frontmatter delimiters")
	}
	var ruleFM struct {
		Trigger     string `yaml:"trigger"`
		Description string `yaml:"description"`
	}
	if err := yaml.Unmarshal([]byte(ruleParts[1]), &ruleFM); err != nil {
		t.Fatalf("unmarshal rules/nectere-routing.md frontmatter: %v", err)
	}
	if ruleFM.Trigger != "model_decision" || strings.TrimSpace(ruleFM.Description) == "" || strings.TrimSpace(ruleParts[2]) == "" {
		t.Fatalf("rules/nectere-routing.md invalid frontmatter/body: %+v", ruleFM)
	}

	// 3. plugin.json must declare extensions["com.google.antigravity"].contextProviders.nectere and match .runtime_version & BinaryVersion.
	rawPlugin, err := os.ReadFile(filepath.Join(root, "plugin.json"))
	if err != nil {
		t.Fatalf("read plugin.json: %v", err)
	}
	var pluginManifest struct {
		Version     string `json:"version"`
		Description string `json:"description"`
		Extensions  map[string]struct {
			ContextProviders map[string]struct {
				Trigger string   `json:"trigger"`
				Label   string   `json:"label"`
				Command []string `json:"command"`
			} `json:"contextProviders"`
		} `json:"extensions"`
	}
	if err := json.Unmarshal(rawPlugin, &pluginManifest); err != nil {
		t.Fatalf("invalid JSON in plugin.json: %v", err)
	}
	agExt, ok := pluginManifest.Extensions["com.google.antigravity"]
	if !ok {
		t.Fatalf("plugin.json missing extensions[\"com.google.antigravity\"]")
	}
	nectereProvider, ok := agExt.ContextProviders["nectere"]
	if !ok || nectereProvider.Trigger != "nectere" || strings.TrimSpace(nectereProvider.Label) == "" || len(nectereProvider.Command) == 0 {
		t.Fatalf("plugin.json contextProviders.nectere incomplete: %+v", nectereProvider)
	}
	rawRuntimeVer, err := os.ReadFile(filepath.Join(root, ".runtime_version"))
	if err != nil {
		t.Fatalf("read .runtime_version: %v", err)
	}
	runtimeVer := strings.TrimSpace(string(rawRuntimeVer))
	if pluginManifest.Version == "" || pluginManifest.Version != runtimeVer || pluginManifest.Version != activeconv.BinaryVersion {
		t.Fatalf("release version mismatch: plugin.json=%q .runtime_version=%q activeconv.BinaryVersion=%q",
			pluginManifest.Version, runtimeVer, activeconv.BinaryVersion)
	}
	if strings.Contains(pluginManifest.Description, "Nexum v2.") {
		t.Fatalf("plugin.json description still references stale Nexum v2.x: %q", pluginManifest.Description)
	}

	// 4. sidecars/dag_runner/sidecar.json must set hide_floating_composer: true on SIDECAR_UI_ENTRYPOINT_AUX_PANE.
	rawSidecar, err := os.ReadFile(filepath.Join(root, "sidecars/dag_runner/sidecar.json"))
	if err != nil {
		t.Fatalf("read sidecars/dag_runner/sidecar.json: %v", err)
	}
	var sidecarManifest struct {
		UIConfig struct {
			Views []struct {
				Entrypoint           string `json:"entrypoint"`
				HideFloatingComposer bool   `json:"hide_floating_composer"`
			} `json:"views"`
		} `json:"ui_config"`
	}
	if err := json.Unmarshal(rawSidecar, &sidecarManifest); err != nil {
		t.Fatalf("invalid JSON in sidecars/dag_runner/sidecar.json: %v", err)
	}
	foundAuxPane := false
	for _, v := range sidecarManifest.UIConfig.Views {
		if v.Entrypoint == "SIDECAR_UI_ENTRYPOINT_AUX_PANE" {
			foundAuxPane = true
			if !v.HideFloatingComposer {
				t.Fatalf("sidecars/dag_runner/sidecar.json SIDECAR_UI_ENTRYPOINT_AUX_PANE must set hide_floating_composer: true")
			}
		}
	}
	if !foundAuxPane {
		t.Fatalf("sidecars/dag_runner/sidecar.json missing SIDECAR_UI_ENTRYPOINT_AUX_PANE view")
	}
}
