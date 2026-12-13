package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/swarm"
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
