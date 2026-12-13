package schema_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/schema"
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
		if name == "red-team-auditor" || name == "dag-coordinator" || name == "nexum-verifier" ||
			name == "constitutional-invariant-guardian" || name == "capability-auction-dispatcher" ||
			name == "dynamic-steering-controller" {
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

func TestPromptAndSkillSchemaContracts(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	promptFiles := []string{
		"skills/nectere/SKILL.md",
		"skills/nectere/references/workspace-bus-and-accords.md",
		"skills/dag/SKILL.md",
		"agents/nexum-worker/agent.md",
		"agents/nexum-verifier/agent.md",
		"agents/swarm-researcher/agent.md",
		"agents/synthesizer/agent.md",
		"agents/red-team-auditor/agent.md",
		"agents/dag-coordinator/agent.md",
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

	contents := make(map[string]string, len(promptFiles))
	for _, rel := range promptFiles {
		raw, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		text := string(raw)
		contents[rel] = text
		for _, fp := range forbiddenPatterns {
			if loc := fp.re.FindString(text); loc != "" {
				t.Errorf("%s contains forbidden schema-drift pattern %s (matched %q)", rel, fp.name, loc)
			}
		}
	}

	requiredByFile := map[string][]string{
		"skills/nectere/SKILL.md": {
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
