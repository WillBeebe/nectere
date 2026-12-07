package schema_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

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

func TestShippedAgentConfigsAndPipelines(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	// 1. Validate all 6 first-class agents (4 DAG + 2 Nexum Swarm) in strict agent.md-only layout.
	expectedAgents := []string{
		"dag-coordinator",
		"swarm-researcher",
		"red-team-auditor",
		"synthesizer",
		"nexum-worker",
		"nexum-verifier",
	}
	for _, name := range expectedAgents {
		dir := filepath.Join(root, "agents", name)
		for _, legacy := range []string{"agent.json", "config.yaml"} {
			p := filepath.Join(dir, legacy)
			if _, statErr := os.Stat(p); statErr == nil {
				t.Fatalf("agent %s must use agent.md-only layout; unexpected legacy file %s", name, legacy)
			} else if !os.IsNotExist(statErr) {
				t.Fatalf("stat %s for %s: %v", legacy, name, statErr)
			}
		}

		rawMD, err := os.ReadFile(filepath.Join(dir, "agent.md"))
		if err != nil {
			t.Fatalf("missing portable agent.md for %s: %v", name, err)
		}
		mdText := string(rawMD)
		parts := strings.SplitN(mdText, "---\n", 3)
		if len(parts) < 3 || parts[0] != "" {
			t.Fatalf("agent.md for %s missing YAML frontmatter delimiters", name)
		}
		var fm struct {
			Name                   string   `yaml:"name"`
			Description            string   `yaml:"description"`
			Tools                  []string `yaml:"tools"`
			MainAgent              bool     `yaml:"mainAgent"`
			CommandExecutionPolicy string   `yaml:"commandExecutionPolicy"`
		}
		if err := yaml.Unmarshal([]byte(parts[1]), &fm); err != nil {
			t.Fatalf("invalid frontmatter in agent.md for %s: %v", name, err)
		}
		if fm.Name != name || strings.TrimSpace(fm.Description) == "" || !fm.MainAgent {
			t.Fatalf("unexpected agent.md frontmatter for %s: %+v", name, fm)
		}
		if fm.CommandExecutionPolicy != "" && !slices.Contains([]string{"off", "auto", "eager", "sandbox"}, fm.CommandExecutionPolicy) {
			t.Fatalf("agent.md for %s has invalid commandExecutionPolicy %q", name, fm.CommandExecutionPolicy)
		}
		for _, tool := range fm.Tools {
			if !slices.Contains(validBuiltinTools, tool) {
				t.Fatalf("agent.md for %s declares unrecognized or non-portable tool %q", name, tool)
			}
		}
		if name == "red-team-auditor" || name == "dag-coordinator" || name == "nexum-verifier" {
			for _, forbidden := range []string{"write_file", "edit_file", "run_command", "swarm_manage"} {
				if slices.Contains(fm.Tools, forbidden) {
					t.Fatalf("read-only agent.md %s must not mount %s", name, forbidden)
				}
			}
		}
		if name == "nexum-worker" || name == "swarm-researcher" {
			for _, forbidden := range []string{"swarm_manage", "swarm_post_message", "swarm_read_board", "swarm_wait"} {
				if slices.Contains(fm.Tools, forbidden) {
					t.Fatalf("%s agent.md must not mount native swarm tool %s (Nectere-first)", name, forbidden)
				}
			}
		}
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
		"skills/dag/SKILL.md",
		"agents/nexum-worker/agent.md",
		"agents/nexum-verifier/agent.md",
		"agents/swarm-researcher/agent.md",
		"agents/synthesizer/agent.md",
		"agents/red-team-auditor/agent.md",
		"agents/dag-coordinator/agent.md",
	}

	// Forbidden legacy/contradictory parameter patterns that cause runtime MCP errors or witness clobbering.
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

	// Required canonical parameter names, public model-tiering guidance, and playbook contracts.
	requiredByFile := map[string][]string{
		"skills/nectere/SKILL.md": {
			`nectere_nectere`, `sidecar://nectere/dag_runner/?view=aux`, `Nexum v2.4.0`,
			`"mentions"`, `"events"`, `"any"`,
			`reason`, `auto_reclaim`, `accept_all_reviewed`,
			`evidence_tasks`, `require_evidence_tasks`, `require_accepted`, `require_no_witness_dissent`,
			`voter_roles`, `mandatory_roles`, `extra_mandatory_roles`,
			`veto_overridable`, `override_weight`, `veto_allowed_roles`, `min_approval_margin_weight`,
			`content`, `summary`, `outcome`, `claim_next_ready`,
			`dissent`, `assessment`, `reviews`,
			`gate_id`, `option_id`, `veto_option_id`, `veto_evidence_ids`, `rationale`,
			`text`, `silent`, `notify`,
			`unread_only`, `kinds`, `format`,
			`next_ready`, `witnesses`, `claims`,
			`members`, `start_parked`, `witness_pool`, `kill_members`,
			`flash-lite`, `hydrogen-medium`, `hydrogen-high`, `neon-high`, `neon-xhigh`,
			`carbon-high`, `opus-high`, `sonnet-high`,
			`1:2–4`, `<=200 lines`, `auto_settle`, `cross_family`, `owned_paths`, `task_prefix`,
		},
		"skills/dag/SKILL.md": {
			`nectere_nectere`, `sidecar://nectere/dag_runner/?view=aux`, `Nexum v2.4.0`,
			`witnesses`, `flash-lite`, `hydrogen-medium`, `hydrogen-high`, `neon-high`, `neon-xhigh`,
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
			`nectere_nectere`, `flash-lite`, `hydrogen-medium`, `hydrogen-high`, `neon-high`, `neon-xhigh`,
			`<=200 lines`, `nex_work_report`, `nex_wait`,
		},
		"agents/synthesizer/agent.md": {
			`nex_artifact_read`, `nex_witness_review`, `dissent`, `assessment`, `nex_accord_vote`, `veto_option_id`, `nex_wait`,
		},
		"agents/red-team-auditor/agent.md": {
			`nex_artifact_read`, `nex_witness_review`, `dissent`, `assessment`, `nex_accord_vote`, `veto_option_id`, `nex_wait`,
		},
		"agents/dag-coordinator/agent.md": {
			`flash-lite`, `hydrogen-medium`, `hydrogen-high`, `neon-high`, `neon-xhigh`,
			`start_parked`, `<=200 lines`, `nex_wait`,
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
