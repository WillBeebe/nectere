package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"gopkg.in/yaml.v3"
)

func testRepoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	return root
}

func writeSyntheticProfile(t *testing.T) string {
	t.Helper()
	profileJSON := `{
  "name": "acme-overlay",
  "host_brand": "acme",
  "mcp_server_name": "acme-nectere_nectere",
  "mcp_schema_dir": "~/.config/acme/mcp/acme-nectere_nectere",
  "prompt_mixins": [
    "org_identity",
    "org_user_context",
    "org_workspace_rules"
  ],
  "extra_builtin_tools": [
    "org_doc_search",
    "org_skill_lookup"
  ],
  "tier_defaults": {
    "trivial": "acme-lite",
    "standard": "acme-std",
    "complex": "acme-pro",
    "critical": "acme-max"
  },
  "agent_model_overrides": {
    "nexum-worker": "MODEL_ACME_PRO_CUSTOM",
    "micro-shard-scout": "MODEL_ACME_LITE_CUSTOM"
  },
  "models": [
    {"code": "MODEL_ACME_LITE", "alias": "acme-lite", "label": "Acme Lite", "family": "acme", "rank": 1},
    {"code": "MODEL_ACME_STD", "alias": "acme-std", "label": "Acme Standard", "family": "acme", "rank": 2},
    {"code": "MODEL_ACME_PRO", "alias": "acme-pro", "label": "Acme Pro", "family": "acme", "rank": 3},
    {"code": "MODEL_ACME_MAX", "alias": "acme-max", "label": "Acme Max", "family": "acme", "rank": 4}
  ]
}
`
	path := filepath.Join(t.TempDir(), "profile.json")
	if err := os.WriteFile(path, []byte(profileJSON), 0o644); err != nil {
		t.Fatalf("write synthetic profile: %v", err)
	}
	return path
}

func TestGenerateOverlay_ProfileDrivenRendering(t *testing.T) {
	root := testRepoRoot(t)
	profilePath := writeSyntheticProfile(t)

	files, err := Generate(Config{
		Target:      TargetOverlay,
		ProfilePath: profilePath,
		RepoRoot:    root,
	})
	if err != nil {
		t.Fatalf("Generate(overlay): %v", err)
	}

	// Expect 33 LLM agents * 2 files (agent.json + config.yaml) + 10 Style #3 exec agents * 1 file = 76 files.
	if len(files) != 76 {
		t.Fatalf("expected 76 overlay files (33*2 + 10), got %d", len(files))
	}

	// 1. Validate nexum-worker (main agent with explicit agent_model_overrides, mixins, extra_builtin_tools, MCP rewrite).
	workerJSONRaw, ok := files["nexum-worker/agent.json"]
	if !ok {
		t.Fatalf("missing nexum-worker/agent.json")
	}
	var workerManifest legacyAgentManifest
	if err := json.Unmarshal(workerJSONRaw, &workerManifest); err != nil {
		t.Fatalf("parse nexum-worker/agent.json: %v", err)
	}
	if workerManifest.Name != "nexum-worker" || !workerManifest.MainAgent || !workerManifest.Subagent ||
		workerManifest.ConfigPath.RelativePathToConfig != "config.yaml" {
		t.Fatalf("unexpected nexum-worker manifest: %+v", workerManifest)
	}

	workerYAMLRaw, ok := files["nexum-worker/config.yaml"]
	if !ok {
		t.Fatalf("missing nexum-worker/config.yaml")
	}
	var workerCfg legacyAgentConfigYAML
	if err := yaml.Unmarshal(workerYAMLRaw, &workerCfg); err != nil {
		t.Fatalf("parse nexum-worker/config.yaml: %v", err)
	}
	if workerCfg.AgentConfig.Model != "MODEL_ACME_PRO_CUSTOM" {
		t.Fatalf("nexum-worker model = %q, want MODEL_ACME_PRO_CUSTOM", workerCfg.AgentConfig.Model)
	}

	// Verify preamble mixins injected before custom prompt section, and MCP server/schema rewritten.
	var preamble []string
	var customBody string
	seenCustom := false
	for _, ps := range workerCfg.AgentConfig.MixinConfig.PromptSections {
		if ps.Custom != nil {
			seenCustom = true
			customBody = ps.Custom.Content
			if ps.Custom.Title != "Nexum Swarm Worker Protocol" {
				t.Fatalf("nexum-worker custom title = %q", ps.Custom.Title)
			}
			continue
		}
		if !seenCustom {
			preamble = append(preamble, ps.BuiltinName)
		}
	}
	if !slices.Equal(preamble, []string{"org_identity", "org_user_context", "org_workspace_rules"}) {
		t.Fatalf("nexum-worker preamble mixins = %v, want all 3 profile mixins", preamble)
	}
	if !strings.Contains(customBody, "acme-nectere_nectere") {
		t.Fatalf("nexum-worker prompt did not rewrite mcp_server_name")
	}
	if strings.Contains(customBody, "acme-acme-nectere_nectere") {
		t.Fatalf("nexum-worker prompt double-rewrote mcp_server_name")
	}
	if !strings.Contains(customBody, "~/.config/acme/mcp/acme-nectere_nectere/*.json") {
		t.Fatalf("nexum-worker prompt did not rewrite mcp_schema_dir: %s", customBody[:min(400, len(customBody))])
	}

	var toolNames []string
	for _, tl := range workerCfg.AgentConfig.MixinConfig.Tools {
		toolNames = append(toolNames, tl.Name)
	}
	for _, wantTool := range []string{"read_file", "write_file", "edit_file", "org_doc_search", "org_skill_lookup"} {
		if !slices.Contains(toolNames, wantTool) {
			t.Fatalf("nexum-worker tools missing %q (got %v)", wantTool, toolNames)
		}
	}
	if workerCfg.AgentConfig.CascadeConfig == nil ||
		workerCfg.AgentConfig.CascadeConfig.PlannerConfig.ToolConfig.RunCommand.AutoCommandConfig.AutoExecutionPolicy != "CASCADE_COMMANDS_AUTO_EXECUTION_EAGER" {
		t.Fatalf("nexum-worker missing eager cascade_config: %+v", workerCfg.AgentConfig.CascadeConfig)
	}

	// 2. Validate micro-shard-scout (stripped read-only hidden subagent: single preamble mixin, no extra_builtin_tools, override model).
	scoutYAMLRaw, ok := files["micro-shard-scout/config.yaml"]
	if !ok {
		t.Fatalf("missing micro-shard-scout/config.yaml")
	}
	var scoutCfg legacyAgentConfigYAML
	if err := yaml.Unmarshal(scoutYAMLRaw, &scoutCfg); err != nil {
		t.Fatalf("parse micro-shard-scout/config.yaml: %v", err)
	}
	if scoutCfg.AgentConfig.Model != "MODEL_ACME_LITE_CUSTOM" {
		t.Fatalf("micro-shard-scout model = %q, want MODEL_ACME_LITE_CUSTOM", scoutCfg.AgentConfig.Model)
	}
	if len(scoutCfg.AgentConfig.MixinConfig.PromptSections) < 2 ||
		scoutCfg.AgentConfig.MixinConfig.PromptSections[0].BuiltinName != "org_identity" ||
		scoutCfg.AgentConfig.MixinConfig.PromptSections[1].Custom == nil {
		t.Fatalf("micro-shard-scout expected single preamble mixin before custom section, got %+v", scoutCfg.AgentConfig.MixinConfig.PromptSections)
	}
	for _, tl := range scoutCfg.AgentConfig.MixinConfig.Tools {
		if tl.Name == "org_doc_search" || tl.Name == "write_file" {
			t.Fatalf("stripped subagent micro-shard-scout must not receive %q", tl.Name)
		}
	}

	// 3. Validate tier_defaults resolution via profile.Models code lookup on an agent without agent_model_overrides.
	coordYAMLRaw, ok := files["dag-coordinator/config.yaml"]
	if !ok {
		t.Fatalf("missing dag-coordinator/config.yaml")
	}
	var coordCfg legacyAgentConfigYAML
	if err := yaml.Unmarshal(coordYAMLRaw, &coordCfg); err != nil {
		t.Fatalf("parse dag-coordinator/config.yaml: %v", err)
	}
	if coordCfg.AgentConfig.Model != "MODEL_ACME_STD" {
		t.Fatalf("dag-coordinator model = %q, want tier_defaults standard code MODEL_ACME_STD", coordCfg.AgentConfig.Model)
	}

	// 4. Validate Style #3 executable agent copied cleanly without config.yaml.
	execRaw, ok := files["zero-token-gate-witness/agent.json"]
	if !ok {
		t.Fatalf("missing Style #3 zero-token-gate-witness/agent.json")
	}
	if _, hasYAML := files["zero-token-gate-witness/config.yaml"]; hasYAML {
		t.Fatalf("Style #3 exec agent must not emit config.yaml")
	}
	if !bytes.Contains(execRaw, []byte(`"command_spec"`)) {
		t.Fatalf("zero-token-gate-witness/agent.json missing command_spec")
	}
	for _, slug := range []string{"bft-authority-node", "brokered-verify-worker", "threshold-decrypt-custodian"} {
		if raw, ok := files[slug+"/agent.json"]; !ok || !bytes.Contains(raw, []byte(`"command_spec"`)) {
			t.Fatalf("missing Style #3 %s/agent.json", slug)
		}
		if _, hasYAML := files[slug+"/config.yaml"]; hasYAML {
			t.Fatalf("Style #3 exec agent %s must not emit config.yaml", slug)
		}
	}
	if _, ok := files["dynamic-steering-controller/agent.json"]; !ok {
		t.Fatalf("missing dynamic-steering-controller/agent.json")
	}
	if _, ok := files["dynamic-steering-controller/config.yaml"]; !ok {
		t.Fatalf("missing dynamic-steering-controller/config.yaml")
	}

	// 4b. Verify all overlay LLM agent manifests and configs omit stale Nexum release strings,
	// preserve read-only permissions across all 24 read-only agents, and keep mobile-accord-concierge
	// free of copied handset/transport constants.
	staleNexumVerRe := regexp.MustCompile(`\bNexum\s+v[0-9]+\.[0-9]+(?:\.[0-9]+)?\b`)
	mutatingOverlayAgents := []string{
		"comlink-remote-executor",
		"experimenter",
		"external-ci-incident-responder",
		"nexum-worker",
		"sandbox-hw-executor",
		"speculative-hedge-racer",
		"swarm-researcher",
		"synthesizer",
		"worktree-merge-train",
	}
	for rel, raw := range files {
		if strings.HasSuffix(rel, "/agent.json") && bytes.Contains(raw, []byte(`"command_spec"`)) {
			continue
		}
		if match := staleNexumVerRe.FindString(string(raw)); match != "" {
			t.Fatalf("overlay output %s contains stale Nexum release string %q", rel, match)
		}
		if strings.HasSuffix(rel, "/config.yaml") {
			slug := strings.TrimSuffix(rel, "/config.yaml")
			var cfg legacyAgentConfigYAML
			if err := yaml.Unmarshal(raw, &cfg); err != nil {
				t.Fatalf("parse %s: %v", rel, err)
			}
			if !slices.Contains(mutatingOverlayAgents, slug) {
				for _, tl := range cfg.AgentConfig.MixinConfig.Tools {
					if tl.Name == "write_file" || tl.Name == "edit_file" || tl.Name == "run_command" || tl.Name == "swarm_manage" {
						t.Fatalf("overlay read-only agent %s unexpectedly mounted tool %q", slug, tl.Name)
					}
				}
			}
		}
	}
	conciergeYAML := string(files["mobile-accord-concierge/config.yaml"])
	conciergeJSON := string(files["mobile-accord-concierge/agent.json"])
	for _, forbidden := range []string{"handset.Native", "handset", "4,096", "4096", "3,500", "3500", "chan(64)"} {
		if strings.Contains(strings.ToLower(conciergeYAML), strings.ToLower(forbidden)) ||
			strings.Contains(strings.ToLower(conciergeJSON), strings.ToLower(forbidden)) {
			t.Fatalf("overlay mobile-accord-concierge output must not duplicate transport/handset constant %q", forbidden)
		}
	}

	// 5. WriteDir + CheckDir round-trip & drift detection.
	outDir := filepath.Join(t.TempDir(), "overlay-agents")
	if err := WriteDir(outDir, files); err != nil {
		t.Fatalf("WriteDir: %v", err)
	}
	if err := CheckDir(outDir, files); err != nil {
		t.Fatalf("CheckDir after WriteDir: %v", err)
	}
	drifted := filepath.Join(outDir, "nexum-worker", "agent.json")
	if err := os.WriteFile(drifted, append(slices.Clone(workerJSONRaw), '\n'), 0o644); err != nil {
		t.Fatalf("drift file: %v", err)
	}
	if err := CheckDir(outDir, files); err == nil || !strings.Contains(err.Error(), "drift nexum-worker/agent.json") {
		t.Fatalf("expected drift detection on nexum-worker/agent.json, got: %v", err)
	}
}

func TestGenerateAllTargets_AntigravityCodexCursor(t *testing.T) {
	root := testRepoRoot(t)

	for _, target := range []string{TargetAntigravity, TargetCodex, TargetCursor} {
		t.Run(target, func(t *testing.T) {
			files, err := Generate(Config{
				Target:   target,
				RepoRoot: root,
			})
			if err != nil {
				t.Fatalf("Generate(%s): %v", target, err)
			}
			if len(files) < 47 {
				t.Fatalf("Generate(%s) produced too few files: %d", target, len(files))
			}

			// Determinism check.
			again, err := Generate(Config{
				Target:   target,
				RepoRoot: root,
			})
			if err != nil {
				t.Fatalf("second Generate(%s): %v", target, err)
			}
			if len(files) != len(again) {
				t.Fatalf("non-deterministic file count for %s: %d vs %d", target, len(files), len(again))
			}
			for k, want := range files {
				if !bytes.Equal(want, again[k]) {
					t.Fatalf("non-deterministic output for %s:%s", target, k)
				}
			}

			outDir := filepath.Join(t.TempDir(), target)
			if err := WriteDir(outDir, files); err != nil {
				t.Fatalf("WriteDir(%s): %v", target, err)
			}
			if err := CheckDir(outDir, files); err != nil {
				t.Fatalf("CheckDir(%s): %v", target, err)
			}

			switch target {
			case TargetAntigravity:
				for _, want := range []string{
					"plugin.json", "agents/nexum-worker/agent.md",
					"README.md", "docs/first-swarm.md",
					"docs/images/swarm.svg", "docs/images/task-review.svg", "docs/images/plugin.svg",
					"agents/dynamic-steering-controller/agent.md",
					"agents/zero-token-gate-witness/agent.json",
					"agents/bft-authority-node/agent.json",
					"agents/brokered-verify-worker/agent.json",
					"agents/threshold-decrypt-custodian/agent.json",
					"sidecars/dag_runner/executable-agents/zero-token-gate-witness/agent.json",
					"sidecars/dag_runner/executable-agents/bft-authority-node/agent.json",
					"rules/nectere-routing.md", "skills/nectere/SKILL.md",
				} {
					if _, ok := files[want]; !ok {
						t.Fatalf("antigravity bundle missing %s", want)
					}
				}
			case TargetCodex:
				staleNexumRe := regexp.MustCompile(`\bNexum\s+v[0-9]+\.[0-9]+(?:\.[0-9]+)?\b`)
				for _, want := range []string{
					"plugin.json", ".codex-plugin/plugin.json", ".mcp.json", "hooks.json", "AGENTS.md", "skills/nectere/SKILL.md",
					"agents/nexum-worker.toml", "agents/dynamic-steering-controller.toml",
					"agents/zero-token-gate-witness/agent.json",
					"agents/bft-authority-node/agent.json",
					"agents/brokered-verify-worker/agent.json",
					"agents/threshold-decrypt-custodian/agent.json",
				} {
					if _, ok := files[want]; !ok {
						t.Fatalf("codex bundle missing %s", want)
					}
				}
				for rel, raw := range files {
					if strings.HasSuffix(rel, "/agent.json") && bytes.Contains(raw, []byte(`"command_spec"`)) {
						continue
					}
					if match := staleNexumRe.FindString(string(raw)); match != "" {
						t.Fatalf("codex bundle %s contains stale Nexum release string %q", rel, match)
					}
				}
				conciergeTOML := string(files["agents/mobile-accord-concierge.toml"])
				if !strings.Contains(conciergeTOML, `sandbox_mode = "read-only"`) {
					t.Fatalf("codex mobile-accord-concierge.toml must remain read-only")
				}
				for _, forbidden := range []string{"handset", "4,096", "4096", "3,500", "3500", "chan(64)"} {
					if strings.Contains(strings.ToLower(conciergeTOML), forbidden) {
						t.Fatalf("codex mobile-accord-concierge.toml must not contain %q", forbidden)
					}
				}
			case TargetCursor:
				staleNexumRe := regexp.MustCompile(`\bNexum\s+v[0-9]+\.[0-9]+(?:\.[0-9]+)?\b`)
				for _, want := range []string{
					".cursor-plugin/plugin.json",
					".mcp.json",
					"hooks/hooks.json",
					"rules/nectere-routing.mdc",
					"assets/logo.svg",
					"skills/nectere/SKILL.md",
					"skills/nectere/references/routing-and-cascades.md",
					"agents/nexum-worker.md",
					"agents/dynamic-steering-controller.md",
					"agents/zero-token-gate-witness/agent.json",
					"agents/bft-authority-node/agent.json",
					"agents/brokered-verify-worker/agent.json",
					"agents/threshold-decrypt-custodian/agent.json",
				} {
					if _, ok := files[want]; !ok {
						t.Fatalf("cursor bundle missing %s", want)
					}
				}
				for rel, raw := range files {
					if strings.HasSuffix(rel, "/agent.json") && bytes.Contains(raw, []byte(`"command_spec"`)) {
						continue
					}
					if match := staleNexumRe.FindString(string(raw)); match != "" {
						t.Fatalf("cursor bundle %s contains stale Nexum release string %q", rel, match)
					}
				}
				conciergeMD := string(files["agents/mobile-accord-concierge.md"])
				if !strings.Contains(conciergeMD, "readonly: true") {
					t.Fatalf("cursor mobile-accord-concierge.md must remain readonly: true")
				}
				for _, forbidden := range []string{"handset", "4,096", "4096", "3,500", "3500", "chan(64)"} {
					if strings.Contains(strings.ToLower(conciergeMD), forbidden) {
						t.Fatalf("cursor mobile-accord-concierge.md must not contain %q", forbidden)
					}
				}
			}
		})
	}
}

func TestGenerateCursor_FullBundleAndProfileSeam(t *testing.T) {
	root := testRepoRoot(t)

	// 1. Default public profile produces a Cursor plugin bundle with canonical nectere MCP server.
	files, err := Generate(Config{
		Target:   TargetCursor,
		RepoRoot: root,
	})
	if err != nil {
		t.Fatalf("Generate(cursor): %v", err)
	}

	var pm cursorPluginManifest
	if err := json.Unmarshal(files[".cursor-plugin/plugin.json"], &pm); err != nil {
		t.Fatalf("unmarshal .cursor-plugin/plugin.json: %v", err)
	}
	if pm.Name != "cursor-nectere" || pm.Author.Name == "" || pm.Hooks != "./hooks/hooks.json" || pm.MCPServers != "./.mcp.json" {
		t.Fatalf("unexpected cursor plugin manifest: %+v", pm)
	}
	if strings.TrimSpace(pm.Description) == "" || !strings.Contains(pm.Description, "Cursor") {
		t.Fatalf("cursor plugin manifest description unexpected: %q", pm.Description)
	}

	var mcpCfg hostMCPConfig
	if err := json.Unmarshal(files[".mcp.json"], &mcpCfg); err != nil {
		t.Fatalf("unmarshal .mcp.json: %v", err)
	}
	srv, ok := mcpCfg.MCPServers["nectere"]
	if !ok || srv.Type != "stdio" || srv.Command != "${CURSOR_PLUGIN_ROOT}/bin/nectere-mcp" || srv.Env["NECTERE_HOST"] != "cursor" {
		t.Fatalf("unexpected cursor .mcp.json: %+v", mcpCfg)
	}

	var hooksCfg cursorHooksConfig
	if err := json.Unmarshal(files["hooks/hooks.json"], &hooksCfg); err != nil {
		t.Fatalf("unmarshal hooks/hooks.json: %v", err)
	}
	if hooksCfg.Version != 1 || len(hooksCfg.Hooks) != 8 {
		t.Fatalf("unexpected cursor hooks/hooks.json: version=%d count=%d", hooksCfg.Version, len(hooksCfg.Hooks))
	}

	// Verify 5-key YAML frontmatter on agents/nexum-worker.md and agents/micro-shard-scout.md.
	for _, tc := range []struct {
		slug    string
		wantMod string
		wantRO  bool
	}{
		{"micro-shard-scout", "fast", true},
		{"nexum-verifier", "inherit", true},
		{"dynamic-steering-controller", "inherit", true},
		{"nexum-worker", "inherit", false},
	} {
		fmStr, body := splitYAMLFrontmatter(string(files["agents/"+tc.slug+".md"]))
		var fm cursorAgentFrontmatter
		if err := yaml.Unmarshal([]byte(fmStr), &fm); err != nil {
			t.Fatalf("unmarshal %s frontmatter: %v", tc.slug, err)
		}
		if fm.Name != tc.slug || fm.Model != tc.wantMod || fm.Readonly != tc.wantRO || fm.IsBackground {
			t.Fatalf("%s frontmatter = %+v, want model=%q readonly=%v is_background=false", tc.slug, fm, tc.wantMod, tc.wantRO)
		}
		if strings.Contains(body, "sidecar://") || strings.Contains(body, "AuxPane") || strings.Contains(body, "${PLUGIN_ROOT}") {
			t.Fatalf("%s body leaked host/bare PLUGIN_ROOT tokens", tc.slug)
		}
	}

	// Verify committed cursor/ bundle matches plugin-gen --target=cursor byte-for-byte.
	if err := CheckDir(filepath.Join(root, "cursor"), files); err != nil {
		t.Fatalf("committed cursor/ bundle drifted from plugin-gen --target=cursor: %v", err)
	}

	// 2. Custom ModelProfile seam applies mcp_server_name cleanly without leaking defaults.
	profilePath := writeSyntheticProfile(t)
	overlayFiles, err := Generate(Config{
		Target:      TargetCursor,
		ProfilePath: profilePath,
		RepoRoot:    root,
	})
	if err != nil {
		t.Fatalf("Generate(cursor, overlay profile): %v", err)
	}
	var overlayMCP hostMCPConfig
	if err := json.Unmarshal(overlayFiles[".mcp.json"], &overlayMCP); err != nil {
		t.Fatalf("unmarshal overlay .mcp.json: %v", err)
	}
	if _, ok := overlayMCP.MCPServers["acme-nectere_nectere"]; !ok {
		t.Fatalf("expected custom profile MCP server name in .mcp.json, got %+v", overlayMCP.MCPServers)
	}
}

func TestGenerate_RejectsInvalidTarget(t *testing.T) {
	root := testRepoRoot(t)
	if _, err := Generate(Config{Target: "unknown-host", RepoRoot: root}); err == nil {
		t.Fatalf("expected error for unsupported target")
	}
}

func TestConcurrentGenerateRace(t *testing.T) {
	root := testRepoRoot(t)
	profilePath := writeSyntheticProfile(t)
	targets := []string{TargetAntigravity, TargetCodex, TargetCursor, TargetOverlay}

	var wg sync.WaitGroup
	errs := make(chan error, len(targets)*2)
	for _, target := range targets {
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(tgt string) {
				defer wg.Done()
				cfg := Config{Target: tgt, RepoRoot: root}
				if tgt == TargetOverlay {
					cfg.ProfilePath = profilePath
				}
				files, err := Generate(cfg)
				if err != nil {
					errs <- err
					return
				}
				out := filepath.Join(t.TempDir(), tgt)
				if err := WriteDir(out, files); err != nil {
					errs <- err
					return
				}
				if err := CheckDir(out, files); err != nil {
					errs <- err
				}
			}(target)
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent generate error: %v", err)
		}
	}
}

func TestInferDefaultRole(t *testing.T) {
	for _, tc := range []struct {
		name     string
		wantRole string
	}{
		{"dynamic-steering-controller", "operator"},
		{"bft-authority-node", "operator"},
		{"threshold-decrypt-custodian", "operator"},
		{"brokered-verify-worker", "worker"},
		{"comlink-mesh-broker", "broker"},
		{"throughput-pacer-daemon", "operator"},
		{"tree-budget-treasurer", "operator"},
		{"comlink-event-sentinel", "operator"},
		{"constitutional-invariant-guardian", "verifier"},
		{"capability-auction-dispatcher", "broker"},
	} {
		if got := inferDefaultRole(canonicalAgent{Name: tc.name}); got != tc.wantRole {
			t.Errorf("inferDefaultRole(%q) = %q, want %q", tc.name, got, tc.wantRole)
		}
	}
}

func TestGenerate_TargetAgentPlugins_EmitsAgentsAndMatchesCommitted(t *testing.T) {
	root := testRepoRoot(t)
	files, err := Generate(Config{Target: TargetAgentPlugins, RepoRoot: root})
	if err != nil {
		t.Fatalf("Generate(agent-plugins): %v", err)
	}
	for _, want := range []string{
		"plugin.json",
		"mcp.json",
		"hooks.json",
		"agents/nexum-worker/agent.md",
		"agents/zero-token-gate-witness/agent.json",
	} {
		if len(files[want]) == 0 {
			t.Fatalf("missing or empty generated agent-plugins artifact %q", want)
		}
	}
	if _, both := files["agents/zero-token-gate-witness/agent.md"]; both {
		t.Fatalf("executable agent zero-token-gate-witness must not also emit agent.md")
	}
	if err := CheckDir(filepath.Join(root, "agent-plugins"), files); err != nil {
		t.Fatalf("committed agent-plugins/ drifted from plugin-gen --target=agent-plugins: %v", err)
	}
}
