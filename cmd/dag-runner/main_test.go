package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/daemon"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func drReq(t *testing.T, ok bool, msg string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(msg, args...)
	}
}

func unsetTestEnvs(t *testing.T, keys ...string) {
	t.Helper()
	for _, k := range keys {
		t.Setenv(k, "")
		_ = os.Unsetenv(k)
	}
}

func TestLoadNectereEnvFiles(t *testing.T) {
	dir := t.TempDir()
	primary, fallback := filepath.Join(dir, "nectere.env"), filepath.Join(dir, "hub.env")
	drReq(t, os.WriteFile(primary, []byte("# comment\nNECTERE_TEST_PRIMARY=\"origin\"\nexport NECTERE_TEST_EXPORT='256'\nNECTERE_TEST_EXISTING=from-file\nNON_NECTERE_SECRET=should-not-load\nNECTERE_TEST_EMPTY=\nbad-key=ignored\n"), 0o600) == nil, "write primary")
	drReq(t, os.WriteFile(fallback, []byte("NECTERE_TEST_PRIMARY=from-fallback\nNECTERE_TEST_FALLBACK=upstream\n"), 0o600) == nil, "write fallback")

	unsetTestEnvs(t, "NECTERE_TEST_PRIMARY", "NECTERE_TEST_EXPORT", "NECTERE_TEST_FALLBACK", "NON_NECTERE_SECRET", "NECTERE_TEST_EMPTY")
	t.Setenv("NECTERE_TEST_EXISTING", "from-process")
	loadNectereEnvFiles([]string{filepath.Join(dir, "missing.env"), primary, fallback})

	for k, want := range map[string]string{
		"NECTERE_TEST_PRIMARY": "origin", "NECTERE_TEST_EXPORT": "256",
		"NECTERE_TEST_FALLBACK": "upstream", "NECTERE_TEST_EXISTING": "from-process",
	} {
		drReq(t, os.Getenv(k) == want, "%s = %q, want %q", k, os.Getenv(k), want)
	}
	for _, unset := range []string{"NON_NECTERE_SECRET", "NECTERE_TEST_EMPTY"} {
		_, ok := os.LookupEnv(unset)
		drReq(t, !ok, "%s must not be set", unset)
	}
}

func TestNectereEnvCandidatePathsOrder(t *testing.T) {
	home, pluginData, dataDir := t.TempDir(), filepath.Join(t.TempDir(), "plugin-data"), filepath.Join(t.TempDir(), "data-dir")
	t.Setenv("HOME", home)
	got := nectereEnvCandidatePaths(pluginData, dataDir)
	want := []string{filepath.Join(pluginData, "nectere.env"), filepath.Join(dataDir, "nectere.env"), filepath.Join(home, ".config", "antigravity", "hub.env")}
	drReq(t, slices.Equal(got, want), "got=%v want=%v", got, want)
}

func TestLoadNectereEnvFilesPermissionDeniedLogsHint(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("cannot trigger EACCES with chmod 0000 as root")
	}
	dir := t.TempDir()
	primary, denied := filepath.Join(dir, "nectere.env"), filepath.Join(dir, "hub.env")
	drReq(t, os.WriteFile(primary, []byte("NECTERE_TEST_SANDBOX_FALLBACK=from-plugin-data\n"), 0o600) == nil, "write primary")
	drReq(t, os.WriteFile(denied, []byte("NECTERE_TEST_SANDBOX_DENIED=should-not-read\n"), 0o000) == nil, "write denied")
	t.Cleanup(func() { _ = os.Chmod(denied, 0o600) })

	unsetTestEnvs(t, "NECTERE_TEST_SANDBOX_FALLBACK", "NECTERE_TEST_SANDBOX_DENIED")
	var logBuf bytes.Buffer
	origOut := log.Writer()
	log.SetOutput(&logBuf)
	t.Cleanup(func() { log.SetOutput(origOut) })

	loadNectereEnvFiles([]string{primary, denied})
	drReq(t, os.Getenv("NECTERE_TEST_SANDBOX_FALLBACK") == "from-plugin-data", "fallback=%q", os.Getenv("NECTERE_TEST_SANDBOX_FALLBACK"))
	_, deniedSet := os.LookupEnv("NECTERE_TEST_SANDBOX_DENIED")
	logs := logBuf.String()
	drReq(t, !deniedSet && strings.Contains(logs, "[dag-runner] sandbox_hint:") && strings.Contains(logs, denied) && strings.Contains(logs, primary), "logs=%s", logs)
}

func TestWireDynamicModelPolicy_FromEnv(t *testing.T) {
	dataDir := t.TempDir()
	swarmMgr, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	drReq(t, err == nil, "swarm.NewManager: %v", err)
	defer swarmMgr.Close()

	t.Setenv(swarm.EnvTaperMode, swarm.TaperModeActive)
	t.Setenv(swarm.EnvTaperTreatmentPct, "75")
	t.Setenv(swarm.EnvTaperMinConfThinking, "0.82")
	t.Setenv(swarm.EnvTaperAllowLiteTail, "true")

	wired := wireDynamicModelPolicy(swarmMgr)
	got := swarmMgr.DynamicModelPolicy()
	drReq(t, got != nil, "expected non-nil DynamicModelPolicy")
	drReq(t, wired.Mode == swarm.TaperModeActive && got.Mode == swarm.TaperModeActive, "mode wired=%q got=%q", wired.Mode, got.Mode)
	drReq(t, got.TreatmentPct == 75 && got.MinConfThinking == 0.82 && got.AllowLiteTail, "unexpected policy: %+v", *got)

	// Nil manager must be safe.
	nilPol := wireDynamicModelPolicy(nil)
	drReq(t, nilPol.Mode == swarm.TaperModeActive, "nil manager policy mode=%q", nilPol.Mode)
}

func TestWireRuntimePolicies_PersistedOverrideAndCorruptFallback(t *testing.T) {
	dataDir := t.TempDir()
	swarmMgr, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	drReq(t, err == nil, "swarm.NewManager: %v", err)
	defer swarmMgr.Close()

	t.Setenv(swarm.EnvTaperMode, swarm.TaperModeAB)
	t.Setenv(swarm.EnvTaperTreatmentPct, "50")
	t.Setenv(swarm.EnvTaperStartRoutingEnabled, "true")
	t.Setenv(swarm.EnvCompactMode, swarm.TaperModeOff)

	modeActive := swarm.TaperModeActive
	pct100 := 100
	startFalse := false
	compactShadow := swarm.TaperModeShadow
	pctZero := 0
	err = swarm.SaveRuntimePolicyOverride(dataDir, &swarm.RuntimePolicyOverride{
		Taper: &swarm.DynamicModelPolicyPatch{
			Mode:                &modeActive,
			TreatmentPct:        &pct100,
			StartRoutingEnabled: &startFalse,
		},
		Compact: &swarm.ContextCompactPolicyPatch{
			Mode:         &compactShadow,
			TreatmentPct: &pctZero,
		},
	})
	drReq(t, err == nil, "SaveRuntimePolicyOverride: %v", err)

	taper, compact := wireRuntimePolicies(swarmMgr, dataDir)
	drReq(t, taper.Mode == swarm.TaperModeActive && taper.TreatmentPct == 100 && !taper.StartRoutingEnabled, "unexpected taper=%+v", taper)
	drReq(t, compact.Mode == swarm.TaperModeShadow && compact.TreatmentPct == 0, "unexpected compact=%+v", compact)
	drReq(t, swarmMgr.DynamicModelPolicy().Mode == swarm.TaperModeActive && !swarmMgr.DynamicModelPolicy().StartRoutingEnabled, "swarmMgr taper not updated")
	drReq(t, swarmMgr.ContextCompactPolicy().Mode == swarm.TaperModeShadow, "swarmMgr compact not updated")

	// Corrupt file must warn and safely fall back to env defaults.
	drReq(t, os.WriteFile(swarm.RuntimePolicyOverridePath(dataDir), []byte("{corrupt"), 0o600) == nil, "write corrupt policy")
	var logBuf bytes.Buffer
	origOut := log.Writer()
	log.SetOutput(&logBuf)
	t.Cleanup(func() { log.SetOutput(origOut) })

	taperFallback, compactFallback := wireRuntimePolicies(swarmMgr, dataDir)
	drReq(t, taperFallback.Mode == swarm.TaperModeAB && taperFallback.TreatmentPct == 50 && taperFallback.StartRoutingEnabled, "corrupt fallback taper=%+v", taperFallback)
	drReq(t, compactFallback.Mode == swarm.TaperModeOff, "corrupt fallback compact=%+v", compactFallback)
	drReq(t, strings.Contains(logBuf.String(), "warning: load runtime policy override"), "expected warning log, got: %s", logBuf.String())
}

func TestParseRunnerFlags_JevExperimentsMutualExclusionAndValidation(t *testing.T) {
	sinceStr := "2026-12-13T01:02:03Z"
	opts, ver, err := parseRunnerFlags([]string{
		"--jev-experiments",
		"--experiment", "exp-taper-1",
		"--category", "thinking_effort",
		"--checkpoint-group", "Alpha",
		"--since", sinceStr,
		"--limit", "25",
		"--data-dir", "/tmp/data",
	})
	drReq(t, err == nil && !ver && opts.JevExperiments && opts.isOfflineJevMode(), "opts=%+v err=%v", opts, err)
	drReq(t, opts.Experiment == "exp-taper-1" && opts.Category == decisions.CategoryThinkingEffort &&
		opts.CheckpointGroup == "alpha" && opts.Limit == 25 && opts.SinceTime.Format(time.RFC3339) == sinceStr,
		"unexpected parsed filter opts: %+v", opts)

	// --experiment-id alias also maps to opts.Experiment.
	optsAlias, _, err := parseRunnerFlags([]string{"--jev-experiments", "--experiment-id", "exp-alias"})
	drReq(t, err == nil && optsAlias.Experiment == "exp-alias", "alias opts=%+v err=%v", optsAlias, err)

	for _, bad := range [][]string{
		{"--jev-experiments", "--swarm-graphs"},
		{"--jev-experiments", "--jev-report"},
		{"--jev-experiments", "--jev-replay"},
		{"--jev-experiments", "--category", "invalid"},
		{"--jev-experiments", "--since", "not-a-timestamp"},
		{"--jev-experiments", "--limit", "-5"},
		{"--jev-experiments", "--experiment", "a", "--experiment-id", "b"},
		{"--jev-experiments", "extra-arg"},
	} {
		if _, _, err := parseRunnerFlags(bad); err == nil {
			t.Fatalf("expected parseRunnerFlags(%v) error", bad)
		}
	}
}

func TestOfflineJevExperimentsCLI_EmptyAndPopulatedFilters(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	dataDir := t.TempDir()
	ctx := context.Background()

	// 1. Empty dataDir without jev_shadow.db succeeds cleanly and does not create DB.
	optsEmpty, _, err := parseRunnerFlags([]string{"--jev-experiments", "--data-dir", dataDir})
	drReq(t, err == nil, "parseRunnerFlags empty: %v", err)
	var emptyOut bytes.Buffer
	drReq(t, runOfflineJevCLI(ctx, optsEmpty, "", &emptyOut) == nil, "runOfflineJevCLI empty")
	var emptyRep decisions.TaperExperimentReport
	drReq(t, json.Unmarshal(emptyOut.Bytes(), &emptyRep) == nil, "unmarshal empty report: %s", emptyOut.String())
	drReq(t, emptyRep.CategoryIsolated && emptyRep.Cohorts != nil && len(emptyRep.Cohorts) == 0 && emptyRep.TotalTrials == 0,
		"unexpected empty report: %+v", emptyRep)
	_, statErr := os.Stat(decisions.ResolveShadowDBPath(dataDir))
	drReq(t, os.IsNotExist(statErr), "offline --jev-experiments must not create missing DB: %v", statErr)

	// 2. Seed jev_shadow.db with both thinking_effort and model_tier trials.
	st, err := decisions.OpenStore(dataDir)
	drReq(t, err == nil, "OpenStore: %v", err)
	base := time.Date(2026, 12, 13, 2, 0, 0, 0, time.UTC)
	drReq(t, st.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID:         "cli-te-1",
		ExperimentID:    "exp-te",
		Category:        decisions.CategoryThinkingEffort,
		CheckpointGroup: "alpha",
		Arm:             "control",
		InitialModel:    "MODEL_SYNTH_ALPHA_XHIGH",
		FinalModel:      "MODEL_SYNTH_ALPHA_XHIGH",
		CostEstimateUSD: 0.10,
		Accepted:        true,
		Gen1Accepted:    true,
		CreatedAt:       base,
	}) == nil, "RecordTaperTrial cli-te-1")
	drReq(t, st.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID:         "cli-te-2",
		ExperimentID:    "exp-te",
		Category:        decisions.CategoryThinkingEffort,
		CheckpointGroup: "alpha",
		Arm:             "treatment",
		InitialModel:    "MODEL_SYNTH_ALPHA_XHIGH",
		FinalModel:      "MODEL_SYNTH_ALPHA_MED",
		CostEstimateUSD: 0.06,
		Accepted:        true,
		Gen1Accepted:    true,
		CreatedAt:       base.Add(10 * time.Minute),
	}) == nil, "RecordTaperTrial cli-te-2")
	drReq(t, st.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID:         "cli-mt-1",
		ExperimentID:    "exp-mt",
		Category:        decisions.CategoryModelTier,
		CheckpointGroup: "next-tier",
		Arm:             "control",
		InitialModel:    "MODEL_SYNTH_PRO_NEXT",
		FinalModel:      "MODEL_SYNTH_PRO_NEXT",
		CostEstimateUSD: 0.08,
		Accepted:        true,
		Gen1Accepted:    true,
		CreatedAt:       base.Add(20 * time.Minute),
	}) == nil, "RecordTaperTrial cli-mt-1")
	drReq(t, st.Close() == nil, "Store.Close")

	// Unfiltered returns both strictly isolated cohorts.
	var allOut bytes.Buffer
	drReq(t, runOfflineJevCLI(ctx, optsEmpty, "", &allOut) == nil, "runOfflineJevCLI all")
	var allRep decisions.TaperExperimentReport
	drReq(t, json.Unmarshal(allOut.Bytes(), &allRep) == nil, "unmarshal allRep")
	drReq(t, allRep.CategoryIsolated && allRep.TotalTrials == 3 && len(allRep.Cohorts) == 2, "unexpected allRep: %+v", allRep)

	// Filtered by category, checkpoint-group, experiment, and since.
	optsFilt, _, err := parseRunnerFlags([]string{
		"--jev-experiments",
		"--data-dir", dataDir,
		"--experiment", "exp-te",
		"--category", "thinking_effort",
		"--checkpoint-group", "alpha",
		"--since", base.Add(5 * time.Minute).Format(time.RFC3339),
	})
	drReq(t, err == nil, "parseRunnerFlags filtered: %v", err)
	var filtOut bytes.Buffer
	drReq(t, runOfflineJevCLI(ctx, optsFilt, "", &filtOut) == nil, "runOfflineJevCLI filtered")
	var filtRep decisions.TaperExperimentReport
	drReq(t, json.Unmarshal(filtOut.Bytes(), &filtRep) == nil, "unmarshal filtRep")
	drReq(t, filtRep.CategoryIsolated && filtRep.TotalTrials == 1 && len(filtRep.Cohorts) == 1 &&
		filtRep.Cohorts[0].Category == decisions.CategoryThinkingEffort &&
		filtRep.Cohorts[0].CheckpointGroup == "alpha" &&
		len(filtRep.Cohorts[0].Treatments) == 1 && filtRep.Cohorts[0].Treatments[0].N == 1,
		"unexpected filtRep: %+v", filtRep)
}

func TestParseRunnerFlags_HostOptions(t *testing.T) {
	cases := []struct {
		arg  string
		want string
	}{
		{"auto", harness.HostAuto},
		{"antigravity", harness.HostAntigravity},
		{"codex", harness.HostCodex},
		{"cursor", harness.HostCursor},
		{"cursor-cli", harness.HostCursor},
		{"claude", harness.HostClaude},
		{"claude-code", harness.HostClaude},
		{"opencode", harness.HostOpenCode},
		{"opencode-cli", harness.HostOpenCode},
	}
	for _, tc := range cases {
		opts, ver, err := parseRunnerFlags([]string{"--host", tc.arg})
		drReq(t, err == nil && !ver && opts.Host == tc.want, "parseRunnerFlags(--host %q) = (%+v, %v, %v), want host %q", tc.arg, opts, ver, err, tc.want)
	}

	_, _, err := parseRunnerFlags([]string{"--host", "bogus-host"})
	drReq(t, err != nil, "expected error for unsupported --host")
	for _, token := range []string{"auto", "antigravity", "codex", "cursor", "claude", "opencode"} {
		drReq(t, strings.Contains(err.Error(), token), "error %q missing supported host %q", err.Error(), token)
	}
}

func TestInferPluginRoot_EnvAndMarkers(t *testing.T) {
	unsetTestEnvs(t, "PLUGIN_ROOT", "CURSOR_PLUGIN_ROOT", "CLAUDE_PLUGIN_ROOT", "OPENCODE_NECTERE_ROOT")

	// Host-prioritized env precedence: PLUGIN_ROOT > host-specific var > sibling vars.
	t.Setenv("CLAUDE_PLUGIN_ROOT", "/tmp/claude-root")
	drReq(t, inferPluginRoot(harness.HostClaude, "") == "/tmp/claude-root", "got %q", inferPluginRoot(harness.HostClaude, ""))

	// Stale CURSOR_PLUGIN_ROOT must not override CLAUDE_PLUGIN_ROOT on Claude,
	// while Cursor prioritizes CURSOR_PLUGIN_ROOT over CLAUDE_PLUGIN_ROOT.
	t.Setenv("CURSOR_PLUGIN_ROOT", "/tmp/cursor-root")
	drReq(t, inferPluginRoot(harness.HostClaude, "") == "/tmp/claude-root", "claude got %q", inferPluginRoot(harness.HostClaude, ""))
	drReq(t, inferPluginRoot(harness.HostCursor, "") == "/tmp/cursor-root", "cursor got %q", inferPluginRoot(harness.HostCursor, ""))

	t.Setenv("OPENCODE_NECTERE_ROOT", "/tmp/opencode-root")
	drReq(t, inferPluginRoot(harness.HostOpenCode, "") == "/tmp/opencode-root", "opencode got %q", inferPluginRoot(harness.HostOpenCode, ""))

	t.Setenv("PLUGIN_ROOT", "/tmp/generic-root")
	drReq(t, inferPluginRoot(harness.HostClaude, "") == "/tmp/generic-root", "generic got %q", inferPluginRoot(harness.HostClaude, ""))

	unsetTestEnvs(t, "PLUGIN_ROOT", "CURSOR_PLUGIN_ROOT", "CLAUDE_PLUGIN_ROOT", "OPENCODE_NECTERE_ROOT")

	// Marker-based discovery from binary path under <root>/bin/dag-runner.
	markers := []string{
		"plugin.json",
		filepath.Join(".codex-plugin", "plugin.json"),
		filepath.Join("codex", "plugin.json"),
		filepath.Join(".cursor-plugin", "plugin.json"),
		filepath.Join("cursor", ".cursor-plugin", "plugin.json"),
		filepath.Join(".claude-plugin", "plugin.json"),
		filepath.Join("claude", ".claude-plugin", "plugin.json"),
		filepath.Join("opencode", "opencode.json"),
		"opencode.json",
		"agents",
	}
	for _, marker := range markers {
		root := t.TempDir()
		target := filepath.Join(root, marker)
		if marker == "agents" {
			drReq(t, os.MkdirAll(target, 0o755) == nil, "mkdir %s", target)
		} else {
			drReq(t, os.MkdirAll(filepath.Dir(target), 0o755) == nil, "mkdir parent %s", target)
			drReq(t, os.WriteFile(target, []byte("{}\n"), 0o644) == nil, "write %s", target)
		}
		exePath := filepath.Join(root, "bin", "dag-runner")
		got := inferPluginRoot(harness.HostAuto, exePath)
		drReq(t, got == root, "marker %q: inferPluginRoot(%q) = %q, want %q", marker, exePath, got, root)
	}
}

func TestResolveRunnerPaths_PerHostDataAndAgents(t *testing.T) {
	home := t.TempDir()
	root := t.TempDir()
	unsetTestEnvs(t,
		"PLUGIN_ROOT", "CURSOR_PLUGIN_ROOT", "CLAUDE_PLUGIN_ROOT", "OPENCODE_NECTERE_ROOT",
		"PLUGIN_DATA", "NECTERE_DATA_DIR", "ANTIGRAVITY_EXECUTABLE_DATA_DIR",
		"CODEX_HOME", "CURSOR_CONFIG_DIR", "CLAUDE_CONFIG_DIR", "CLAUDE_PLUGIN_DATA", "OPENCODE_CONFIG_DIR",
		"XDG_DATA_HOME", "NECTERE_HOST",
	)
	t.Setenv("HOME", home)
	t.Setenv("PLUGIN_ROOT", root)

	for _, sub := range []string{"codex/agents", "cursor/agents", "claude/agents", "opencode/agents", "agents"} {
		drReq(t, os.MkdirAll(filepath.Join(root, sub), 0o755) == nil, "mkdir %s", sub)
	}

	// Default home-based paths.
	_, gotData, gotPD, gotAgents := resolveRunnerPaths(harness.HostCursor, "")
	drReq(t, gotData == activeconv.DefaultCursorDataDir(home) && gotPD == gotData && gotAgents == filepath.Join(root, "cursor", "agents"),
		"cursor default: data=%q pd=%q agents=%q", gotData, gotPD, gotAgents)

	_, gotData, gotPD, gotAgents = resolveRunnerPaths(harness.HostClaude, "")
	drReq(t, gotData == activeconv.DefaultClaudeDataDir(home) && gotPD == gotData && gotAgents == filepath.Join(root, "claude", "agents"),
		"claude default: data=%q pd=%q agents=%q", gotData, gotPD, gotAgents)

	_, gotData, gotPD, gotAgents = resolveRunnerPaths(harness.HostOpenCode, "")
	drReq(t, gotData == activeconv.DefaultOpenCodeDataDir(home) && gotPD == gotData && gotAgents == filepath.Join(root, "opencode", "agents"),
		"opencode default: data=%q pd=%q agents=%q", gotData, gotPD, gotAgents)

	// Per-host *_CONFIG_DIR overrides.
	cursorCfg := filepath.Join(t.TempDir(), "cursor-cfg")
	claudeCfg := filepath.Join(t.TempDir(), "claude-cfg")
	openCodeCfg := filepath.Join(t.TempDir(), "opencode-cfg")
	t.Setenv("CURSOR_CONFIG_DIR", cursorCfg)
	t.Setenv("CLAUDE_CONFIG_DIR", claudeCfg)
	t.Setenv("OPENCODE_CONFIG_DIR", openCodeCfg)

	_, gotData, _, _ = resolveRunnerPaths(harness.HostCursor, "")
	drReq(t, gotData == filepath.Join(cursorCfg, "plugin_data", "cursor-nectere"), "cursor cfg data=%q", gotData)

	_, gotData, _, _ = resolveRunnerPaths(harness.HostClaude, "")
	drReq(t, gotData == filepath.Join(claudeCfg, "plugin_data", "claude-nectere"), "claude cfg data=%q", gotData)

	_, gotData, _, _ = resolveRunnerPaths(harness.HostOpenCode, "")
	drReq(t, gotData == filepath.Join(openCodeCfg, "plugin_data", "opencode-nectere"), "opencode cfg data=%q", gotData)

	// Fallback to <root>/agents when host-specific agents dir does not exist.
	plainRoot := t.TempDir()
	t.Setenv("PLUGIN_ROOT", plainRoot)
	_, _, _, gotAgents = resolveRunnerPaths(harness.HostClaude, "")
	drReq(t, gotAgents == filepath.Join(plainRoot, "agents"), "fallback agents=%q", gotAgents)
}

func TestClaudeDataDirResolverConsistency(t *testing.T) {
	home := t.TempDir()
	unsetTestEnvs(t,
		"PLUGIN_DATA", "NECTERE_DATA_DIR", "ANTIGRAVITY_EXECUTABLE_DATA_DIR",
		"CLAUDE_PLUGIN_DATA", "CLAUDE_CONFIG_DIR", "NECTERE_HOST",
	)
	t.Setenv("HOME", home)

	checkConsistent := func(label, want string) {
		t.Helper()
		_, runnerData, runnerPD, _ := resolveRunnerPaths(harness.HostClaude, "")
		daemonData := daemon.ResolveDataDir(daemon.Options{Host: daemon.HostClaude})
		acData := activeconv.ClaudeDataDir()
		drReq(t, runnerData == want && runnerPD == want, "%s: resolveRunnerPaths=(%q, %q), want %q", label, runnerData, runnerPD, want)
		drReq(t, daemonData == want, "%s: daemon.ResolveDataDir=%q, want %q", label, daemonData, want)
		drReq(t, acData == want, "%s: activeconv.ClaudeDataDir=%q, want %q", label, acData, want)
	}

	// 1. Default ~/.claude/plugin_data/claude-nectere.
	checkConsistent("default", filepath.Join(home, ".claude", "plugin_data", "claude-nectere"))

	// 2. CLAUDE_CONFIG_DIR fallback.
	claudeCfg := filepath.Join(t.TempDir(), "claude-cfg")
	t.Setenv("CLAUDE_CONFIG_DIR", claudeCfg)
	checkConsistent("claude_config_dir", filepath.Join(claudeCfg, "plugin_data", "claude-nectere"))

	// 3. CLAUDE_PLUGIN_DATA takes precedence over CLAUDE_CONFIG_DIR across all resolvers.
	claudePluginData := filepath.Join(t.TempDir(), "claude-plugin-data")
	t.Setenv("CLAUDE_PLUGIN_DATA", claudePluginData)
	checkConsistent("claude_plugin_data", claudePluginData)
}

func TestBuildDriverConfig_ApprovalPolicyOptionsAndExecTokenResolver(t *testing.T) {
	unsetTestEnvs(t,
		"NECTERE_CODEX_APPROVAL_POLICY",
		"NECTERE_CURSOR_APPROVAL_POLICY",
		"NECTERE_CLAUDE_APPROVAL_POLICY",
		"NECTERE_OPENCODE_APPROVAL_POLICY",
		"NECTERE_CURSOR_BIN",
		"NECTERE_CLAUDE_BIN",
		"NECTERE_CLAUDE_EFFORT",
		"NECTERE_OPENCODE_BIN",
		"NECTERE_OPENCODE_TRANSPORT",
		"NECTERE_OPENCODE_URL",
		"NECTERE_OPENCODE_ATTACH",
	)

	// Empty env leaves Options with only hmac_key (no empty entries).
	emptyOpts := buildDriverOptions("hmac-test")
	drReq(t, len(emptyOpts) == 1 && emptyOpts["hmac_key"] == "hmac-test", "unexpected emptyOpts: %#v", emptyOpts)

	// Per-host approval policies do not bleed across hosts.
	t.Setenv("NECTERE_CODEX_APPROVAL_POLICY", "on-request")
	t.Setenv("NECTERE_CURSOR_APPROVAL_POLICY", "force")
	t.Setenv("NECTERE_CLAUDE_APPROVAL_POLICY", "acceptEdits")
	t.Setenv("NECTERE_OPENCODE_APPROVAL_POLICY", "allow")
	drReq(t, resolveApprovalPolicy(harness.HostCodex) == "on-request", "codex policy")
	drReq(t, resolveApprovalPolicy(harness.HostCursor) == "force", "cursor policy")
	drReq(t, resolveApprovalPolicy(harness.HostClaude) == "acceptEdits", "claude policy")
	drReq(t, resolveApprovalPolicy(harness.HostOpenCode) == "allow", "opencode policy")
	drReq(t, resolveApprovalPolicy(harness.HostAntigravity) == "", "antigravity policy must be empty")

	// NECTERE_OPENCODE_ATTACH falls back to NECTERE_OPENCODE_URL when unset.
	t.Setenv("NECTERE_CURSOR_BIN", "/usr/local/bin/agent")
	t.Setenv("NECTERE_CLAUDE_BIN", "/usr/local/bin/claude")
	t.Setenv("NECTERE_CLAUDE_EFFORT", "high")
	t.Setenv("NECTERE_OPENCODE_BIN", "/usr/local/bin/opencode")
	t.Setenv("NECTERE_OPENCODE_TRANSPORT", "acp")
	t.Setenv("NECTERE_OPENCODE_URL", "http://127.0.0.1:4096")

	var smRef atomic.Pointer[swarm.Manager]
	cfg := buildDriverConfig(harness.HostOpenCode, "/root", "/data", "/pdata", "/agents", "http://127.0.0.1:18080/mcp", "tok-1", "hmac-1", &smRef)
	drReq(t, cfg.CursorBin == "/usr/local/bin/agent", "CursorBin=%q", cfg.CursorBin)
	drReq(t, cfg.ClaudeBin == "/usr/local/bin/claude", "ClaudeBin=%q", cfg.ClaudeBin)
	drReq(t, cfg.OpenCodeBin == "/usr/local/bin/opencode", "OpenCodeBin=%q", cfg.OpenCodeBin)
	drReq(t, cfg.ApprovalPolicy == "allow", "ApprovalPolicy=%q", cfg.ApprovalPolicy)
	drReq(t, cfg.AuthToken == "", "non-codex/claude AuthToken should be empty, got %q", cfg.AuthToken)
	drReq(t, cfg.Options["hmac_key"] == "hmac-1" &&
		cfg.Options["claude_bin"] == "/usr/local/bin/claude" &&
		cfg.Options["claude_effort"] == "high" &&
		cfg.Options["opencode_bin"] == "/usr/local/bin/opencode" &&
		cfg.Options["opencode_transport"] == "acp" &&
		cfg.Options["opencode_url"] == "http://127.0.0.1:4096" &&
		cfg.Options["opencode_attach"] == "http://127.0.0.1:4096",
		"unexpected cfg.Options: %#v", cfg.Options)

	// Explicit NECTERE_OPENCODE_ATTACH overrides NECTERE_OPENCODE_URL fallback.
	t.Setenv("NECTERE_OPENCODE_ATTACH", "http://127.0.0.1:4097")
	attachOpts := buildDriverOptions("hmac-1")
	drReq(t, attachOpts["opencode_url"] == "http://127.0.0.1:4096" && attachOpts["opencode_attach"] == "http://127.0.0.1:4097",
		"attach override opts: %#v", attachOpts)

	// Codex and Claude receive bearer AuthToken (Claude uses it only for
	// non-member conversation auth when ExecTokenResolver returns "").
	codexCfg := buildDriverConfig(harness.HostCodex, "/root", "/data", "/pdata", "/agents", "http://127.0.0.1:18080/mcp", "tok-codex", "hmac-1", &smRef)
	drReq(t, codexCfg.AuthToken == "tok-codex", "codex AuthToken=%q", codexCfg.AuthToken)
	claudeCfg := buildDriverConfig(harness.HostClaude, "/root", "/data", "/pdata", "/agents", "http://127.0.0.1:18080/mcp", "tok-claude", "hmac-1", &smRef)
	drReq(t, claudeCfg.AuthToken == "tok-claude", "claude AuthToken=%q", claudeCfg.AuthToken)
	drReq(t, claudeCfg.Options["hmac_key"] == "hmac-1", "claude hmac_key=%v", claudeCfg.Options["hmac_key"])
	drReq(t, cfg.ExecTokenResolver != nil && cfg.ExecTokenResolver("conv-missing") == "", "ExecTokenResolver before store")

	dataDir := t.TempDir()
	sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	drReq(t, err == nil, "swarm.NewManager: %v", err)
	defer sm.Close()
	smRef.Store(sm)
	drReq(t, cfg.ExecTokenResolver("conv-missing") == "", "ExecTokenResolver for unknown conv")
}

func TestReadPortableAgentMarkdownBody_BOMAndFrontmatter(t *testing.T) {
	dir := t.TempDir()

	// UTF-8 BOM + CRLF frontmatter + body.
	bomPath := filepath.Join(dir, "worker.md")
	drReq(t, os.WriteFile(bomPath, []byte("\xef\xbb\xbf---\r\nname: worker\r\ndescription: test\r\n---\r\n\r\nYou are a worker.\r\n"), 0o644) == nil, "write bomPath")
	drReq(t, readPortableAgentMarkdownBody(bomPath) == "You are a worker.", "got %q", readPortableAgentMarkdownBody(bomPath))

	// Frontmatter-only file ending with trailing "\n---" returns empty string.
	emptyBodyPath := filepath.Join(dir, "empty.md")
	drReq(t, os.WriteFile(emptyBodyPath, []byte("---\nname: empty\n---"), 0o644) == nil, "write emptyBodyPath")
	drReq(t, readPortableAgentMarkdownBody(emptyBodyPath) == "", "got %q", readPortableAgentMarkdownBody(emptyBodyPath))

	// Plain markdown without frontmatter returns trimmed body.
	plainPath := filepath.Join(dir, "plain.md")
	drReq(t, os.WriteFile(plainPath, []byte("\xef\xbb\xbf  Plain body  \r\n"), 0o644) == nil, "write plainPath")
	drReq(t, readPortableAgentMarkdownBody(plainPath) == "Plain body", "got %q", readPortableAgentMarkdownBody(plainPath))

	// resolveAgentPrompt uses <agentsDir>/<name>.md fallback when no .toml is present.
	drReq(t, resolveAgentPrompt(nil, "", dir, "worker") == "You are a worker.", "resolveAgentPrompt md fallback")

	// When <agentsDir>/<name>.toml exists, Codex TOML takes precedence and returns "".
	drReq(t, os.WriteFile(filepath.Join(dir, "worker.toml"), []byte("developer_instructions = 'hi'\n"), 0o644) == nil, "write toml")
	drReq(t, resolveAgentPrompt(nil, "", dir, "worker") == "", "resolveAgentPrompt toml precedence")
}

func TestOfflineDriverMeta_AllHosts(t *testing.T) {
	cases := []struct {
		host        string
		display     string
		auxPane     bool
		proactive   bool
		streamHTTP  bool
		threadFork  bool
		crossFamily bool
	}{
		{harness.HostAntigravity, "Antigravity (offline)", true, true, false, true, true},
		{harness.HostCodex, "OpenAI Codex (offline)", false, false, true, true, false},
		{harness.HostCursor, "Cursor Agent (offline)", false, false, true, true, true},
		{harness.HostClaude, "Claude Code (offline)", false, false, true, true, false},
		{harness.HostOpenCode, "OpenCode (offline)", false, false, true, true, true},
	}
	for _, tc := range cases {
		meta := newOfflineDriver(tc.host).DriverMeta()
		drReq(t, meta.Name == tc.host && meta.DisplayName == tc.display && !meta.Connected,
			"host=%s meta=%+v", tc.host, meta)
		c := meta.Capabilities
		drReq(t, c.SupportsAuxPane == tc.auxPane &&
			c.SupportsProactiveQuota == tc.proactive &&
			c.SupportsStreamableHTTPMCP == tc.streamHTTP &&
			c.SupportsThreadFork == tc.threadFork &&
			c.SupportsTranscriptRead &&
			c.CrossFamilyNative == tc.crossFamily &&
			c.ModelProfile == tc.host,
			"host=%s caps=%+v", tc.host, c)
	}
}

func TestHarnessDriversRegistered(t *testing.T) {
	registered := harness.Registered()
	for _, host := range []string{
		harness.HostAntigravity,
		harness.HostCodex,
		harness.HostCursor,
		harness.HostClaude,
		harness.HostOpenCode,
	} {
		drReq(t, slices.Contains(registered, host), "expected host %q in harness.Registered()=%v", host, registered)
	}
}

func TestInitBuildBroker_AuthorizerAndReviewPortAllowlist(t *testing.T) {
	allow := defaultReviewPortAllowedPrincipals()
	drReq(t, len(allow[defaultEventumReviewPrincipal]) > 0, "defaultReviewPortAllowedPrincipals missing %q", defaultEventumReviewPrincipal)
	drReq(t, len(allow["local-operator"]) > 0, "defaultReviewPortAllowedPrincipals missing local-operator")

	dataDir := t.TempDir()
	swarmMgr, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	drReq(t, err == nil, "swarm.NewManager: %v", err)
	defer swarmMgr.Close()

	ctx := context.Background()
	sw, err := swarmMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title: "Broker Auth Swarm", GoalPurpose: "Verify BuildBroker Authorizer", CoordinatorConvID: "conv-coord-ba",
	})
	drReq(t, err == nil, "InitSwarm: %v", err)
	_, err = swarmMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID: sw.SwarmID, CallerConvID: "conv-coord-ba", Name: "w1", Role: swarm.RoleWorker, Brief: "worker",
	})
	drReq(t, err == nil, "SpawnMember(w1): %v", err)

	broker, err := initBuildBroker(dataDir, nil, swarmMgr)
	drReq(t, err == nil, "initBuildBroker: %v", err)
	defer broker.Close()

	wsDir := t.TempDir()
	// 1. Verified swarm member succeeds within its verified swarm scope.
	memberCtx := buildbroker.WithVerifiedCaller(ctx, buildbroker.VerifiedCaller{
		Principal:    "member:" + sw.SwarmID + "/w1",
		SwarmID:      sw.SwarmID,
		MemberName:   "w1",
		Role:         swarm.RoleWorker,
		RequireScope: true,
	})
	if _, err := broker.Run(memberCtx, buildbroker.RunRequest{
		WorkspaceDir: wsDir,
		Argv:         []string{"go", "version"},
		RunClass:     buildbroker.RunClassPurePinned,
		Scope:        sw.SwarmID,
		Principal:    "member:" + sw.SwarmID + "/w1",
	}); err != nil {
		t.Fatalf("authorized member Run failed: %v", err)
	}

	// 2. Empty scope or mismatched scope fails closed with ErrUnauthorized.
	for name, req := range map[string]buildbroker.RunRequest{
		"member_empty_scope": {
			WorkspaceDir: wsDir, Argv: []string{"go", "version"}, RunClass: buildbroker.RunClassPurePinned,
			Scope: "", Principal: "member:" + sw.SwarmID + "/w1",
		},
		"member_mismatched_scope": {
			WorkspaceDir: wsDir, Argv: []string{"go", "version"}, RunClass: buildbroker.RunClassPurePinned,
			Scope: "swm-wrong", Principal: "member:" + sw.SwarmID + "/w1",
		},
		"member_spoofed_principal": {
			WorkspaceDir: wsDir, Argv: []string{"go", "version"}, RunClass: buildbroker.RunClassPurePinned,
			Scope: sw.SwarmID, Principal: "local-operator",
		},
	} {
		if _, rErr := broker.Run(memberCtx, req); !errors.Is(rErr, buildbroker.ErrUnauthorized) {
			t.Fatalf("%s expected ErrUnauthorized, got %v", name, rErr)
		}
	}

	// 3. Operator without scope fails closed for pure_pinned, succeeds with explicit scope or unclassified.
	opCtx := buildbroker.WithVerifiedCaller(ctx, buildbroker.VerifiedCaller{Principal: "local-operator", IsOperator: true})
	if _, err := broker.Run(opCtx, buildbroker.RunRequest{
		WorkspaceDir: wsDir, Argv: []string{"go", "version"}, RunClass: buildbroker.RunClassPurePinned,
		Principal: "local-operator",
	}); !errors.Is(err, buildbroker.ErrUnauthorized) {
		t.Fatalf("operator pure_pinned with empty scope expected ErrUnauthorized, got %v", err)
	}
	if _, err := broker.Run(opCtx, buildbroker.RunRequest{
		WorkspaceDir: wsDir, Argv: []string{"go", "version"}, RunClass: buildbroker.RunClassPurePinned,
		Scope: "op-scope", Principal: "local-operator",
	}); err != nil {
		t.Fatalf("operator pure_pinned with explicit scope failed: %v", err)
	}

	// 4. Internal unclassified daemon call (empty scope/principal) still succeeds.
	if _, err := broker.Run(ctx, buildbroker.RunRequest{
		WorkspaceDir: wsDir, Argv: []string{"go", "version"},
	}); err != nil {
		t.Fatalf("internal unclassified daemon call failed: %v", err)
	}

	// 5. Killed member is rejected fail-closed by Authorizer.
	_, err = swarmMgr.KillMember(ctx, sw.SwarmID, "conv-coord-ba", "w1", false)
	drReq(t, err == nil, "KillMember(w1): %v", err)
	if _, err := broker.Run(memberCtx, buildbroker.RunRequest{
		WorkspaceDir: wsDir, Argv: []string{"go", "version"}, RunClass: buildbroker.RunClassPurePinned,
		Scope: sw.SwarmID, Principal: "member:" + sw.SwarmID + "/w1",
	}); !errors.Is(err, buildbroker.ErrUnauthorized) {
		t.Fatalf("killed member expected ErrUnauthorized, got %v", err)
	}
}
