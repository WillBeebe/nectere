package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestParseRunnerFlags_JevOfflineModesAndValidation(t *testing.T) {
	opts, ver, err := parseRunnerFlags([]string{"--swarm-graphs", "--top", "5", "--mutations", "--data-dir", "/tmp/data", "--json"})
	drReq(t, err == nil && !ver && opts.SwarmGraphs && opts.Top == 5 && opts.Mutations && opts.MutationsSet && opts.DataDir == "/tmp/data" && opts.JSON,
		"unexpected swarm-graphs opts=%+v err=%v", opts, err)

	opts, ver, err = parseRunnerFlags([]string{"--jev-report", "--experiment", "cost_router", "--disagreements", "0", "--source", "replay", "--data-dir", "/tmp/data"})
	drReq(t, err == nil && !ver && opts.JevReport && opts.Experiment == "cost_router" && opts.Disagreements == 0 && opts.DisagreementsSet && opts.Source == "replay",
		"unexpected jev-report opts=%+v err=%v", opts, err)

	opts, ver, err = parseRunnerFlags([]string{"--jev-replay", "--swarms-dir", "/tmp/swarms", "--experiments", "dag_reflex,cost_router", "--limit", "40", "--model", "models/gemini-v5xs-decision", "--ab-model", "models/gemini-v4xs-decisions", "--dry-run"})
	drReq(t, err == nil && !ver && opts.JevReplay && opts.SwarmsDir == "/tmp/swarms" && opts.Experiments == "dag_reflex,cost_router" && opts.Limit == 40 && opts.DryRun,
		"unexpected jev-replay opts=%+v err=%v", opts, err)

	for _, bad := range [][]string{
		{"--swarm-graphs", "--jev-report"},
		{"--jev-report", "--jev-replay"},
		{"--swarm-graphs", "--top", "-1"},
		{"--jev-report", "--disagreements", "-2"},
		{"--jev-replay", "--limit", "-3"},
		{"--jev-report", "--source", "bogus"},
		{"--swarm-graphs", "unexpected-arg"},
	} {
		if _, _, err := parseRunnerFlags(bad); err == nil {
			t.Fatalf("expected parseRunnerFlags(%v) error", bad)
		}
	}
}

func TestWireAndCloseJevShadowRunner_Lifecycle(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	dataDir := t.TempDir()
	swarmMgr, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	drReq(t, err == nil, "swarm.NewManager: %v", err)
	defer swarmMgr.Close()

	drv := newOfflineDriver("antigravity")
	engineMgr, err := engine.NewManager(drv, dataDir)
	drReq(t, err == nil, "engine.NewManager: %v", err)

	// Mode off returns nil and leaves JevRunner nil.
	t.Setenv("NECTERE_JEV_MODE", "off")
	t.Setenv("NECTERE_DECISIONS_MODE", "")
	offRunner := wireJevShadowRunner(dataDir, swarmMgr, engineMgr)
	drReq(t, offRunner == nil && swarmMgr.JevRunner() == nil, "expected nil JevRunner when NECTERE_JEV_MODE=off")
	closeJevShadowRunner(nil)

	// Mode shadow wires ShadowRunner into SwarmManager, EngineManager, and Server.
	t.Setenv("NECTERE_JEV_MODE", "shadow")
	onRunner := wireJevShadowRunner(dataDir, swarmMgr, engineMgr)
	drReq(t, onRunner != nil && swarmMgr.JevRunner() == onRunner, "expected active JevRunner wired into swarmMgr")

	srv := server.New(server.Config{
		DataDir: dataDir,
		Token:   "tok-jev-wire",
		Manager: engineMgr,
		Swarms:  swarmMgr,
		Jev:     onRunner,
	})
	defer srv.Close()

	req := httptest.NewRequest(http.MethodGet, "/api/telemetry/jev", nil)
	req.Header.Set("X-Sidecar-Token", "tok-jev-wire")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	drReq(t, rec.Code == http.StatusOK, "GET /api/telemetry/jev status=%d body=%s", rec.Code, rec.Body.String())

	var rep server.JevReportResponse
	drReq(t, json.Unmarshal(rec.Body.Bytes(), &rep) == nil, "decode /api/telemetry/jev response")
	drReq(t, rep.Source == "all" && len(rep.Experiments) == len(decisions.AllHooks), "unexpected JevReportResponse: %+v", rep)

	swarmMgr.Close()
	engineMgr.SetJevRunner(nil)
	closeJevShadowRunner(onRunner)
}

func seedOfflineTestSwarm(t *testing.T, swarmsDir, swarmID string) {
	t.Helper()
	dir := filepath.Join(swarmsDir, swarmID)
	drReq(t, os.MkdirAll(dir, 0o700) == nil, "mkdir %s", dir)

	baseT := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	snap := &swarm.SwarmSnapshot{
		SwarmID:           swarmID,
		Title:             "Offline Jev Test Swarm",
		GoalPurpose:       "Verify offline graph metrics and Jev historical replay",
		Status:            swarm.SwarmStatusCompleted,
		PermissionPolicy:  "bounded_research",
		CoordinatorConvID: "conv-coord-1",
		CreatedAt:         baseT,
		UpdatedAt:         baseT.Add(time.Minute),
		TaskOrder:         []string{"t_core", "t_follow"},
		Members: map[string]*swarm.MemberRecord{
			"coordinator": {Name: "coordinator", Role: swarm.RoleCoordinator},
			"w1":          {Name: "w1", Role: swarm.RoleWorker, CostTier: swarm.CostTierStandard},
		},
		Tasks: map[string]*swarm.TaskRecord{
			"t_core": {
				Name: "t_core", Purpose: "Inspect symbols", AcceptanceCriteria: "Report findings",
				Status: swarm.TaskStatusAccepted, Assignee: "w1", Generation: 1, ReadOnly: true,
				CostTier: swarm.CostTierTrivial, RequiredWitnesses: []string{"v1"},
			},
			"t_follow": {
				Name: "t_follow", Purpose: "Follow-on task added mid-flight", AcceptanceCriteria: "go test passes",
				Status: swarm.TaskStatusRejected, Assignee: "w1", Generation: 2,
				OwnedPaths: []string{"internal/core/app.go"}, RequiredWitnesses: []string{"v1"},
			},
		},
	}
	rawSnap, err := json.Marshal(snap)
	drReq(t, err == nil, "marshal snap: %v", err)
	drReq(t, os.WriteFile(filepath.Join(dir, "state.json"), rawSnap, 0o600) == nil, "write state.json")

	board := []swarm.BoardEntry{
		{Seq: 1, Kind: swarm.BoardKindCommitment, Action: "tasks_batch_created", Author: swarm.RoleCoordinator, Head: "h1", Meta: map[string]string{"count": "1"}, Timestamp: baseT},
		{Seq: 2, Kind: swarm.BoardKindCommitment, Action: "task_created", Author: swarm.RoleCoordinator, TaskName: "t_follow", Timestamp: baseT.Add(time.Second)},
		{Seq: 3, Kind: swarm.BoardKindCommitment, Action: "task_finalized", Author: swarm.RoleCoordinator, TaskName: "t_core", Timestamp: baseT.Add(2 * time.Second)},
		{Seq: 4, Kind: swarm.BoardKindCommitment, Action: "task_finalized", Author: swarm.RoleCoordinator, TaskName: "t_follow", Timestamp: baseT.Add(3 * time.Second)},
	}
	var boardBuf strings.Builder
	for _, e := range board {
		b, mErr := json.Marshal(e)
		drReq(t, mErr == nil, "marshal board entry: %v", mErr)
		boardBuf.Write(b)
		boardBuf.WriteByte('\n')
	}
	drReq(t, os.WriteFile(filepath.Join(dir, "board.jsonl"), []byte(boardBuf.String()), 0o600) == nil, "write board.jsonl")
}

func TestOfflineSwarmGraphsCLI_EmptyAndPopulated(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	dataDir := t.TempDir()

	// Empty dataDir without swarms/ still succeeds cleanly.
	opts, _, err := parseRunnerFlags([]string{"--swarm-graphs", "--top", "5", "--mutations", "--data-dir", dataDir})
	drReq(t, err == nil, "parseRunnerFlags: %v", err)
	var emptyOut bytes.Buffer
	drReq(t, runOfflineJevCLI(context.Background(), opts, "", &emptyOut) == nil, "runOfflineJevCLI empty")
	var emptyLB swarm.GraphMetricsLeaderboard
	drReq(t, json.Unmarshal(emptyOut.Bytes(), &emptyLB) == nil, "unmarshal empty leaderboard")
	drReq(t, emptyLB.SwarmCount == 0 && emptyLB.TopLargest != nil && emptyLB.TopMostMutated != nil, "unexpected empty lb: %+v", emptyLB)

	// Populated swarms/ returns topology & respects --mutations=false.
	swarmsDir := filepath.Join(dataDir, "swarms")
	seedOfflineTestSwarm(t, swarmsDir, "swm-offline-graph-1")

	var popOut bytes.Buffer
	drReq(t, runOfflineJevCLI(context.Background(), opts, "", &popOut) == nil, "runOfflineJevCLI populated")
	var popLB swarm.GraphMetricsLeaderboard
	drReq(t, json.Unmarshal(popOut.Bytes(), &popLB) == nil, "unmarshal populated leaderboard")
	drReq(t, popLB.SwarmCount == 1 && len(popLB.TopLargest) == 1 && popLB.TopLargest[0].Topology.FinalNodes == 2, "unexpected populated lb: %+v", popLB)

	optsNoMut, _, err := parseRunnerFlags([]string{"--swarm-graphs", "--mutations=false", "--data-dir", dataDir})
	drReq(t, err == nil, "parseRunnerFlags mutations=false: %v", err)
	var noMutOut bytes.Buffer
	drReq(t, runOfflineJevCLI(context.Background(), optsNoMut, "", &noMutOut) == nil, "runOfflineJevCLI mutations=false")
	var noMutLB swarm.GraphMetricsLeaderboard
	drReq(t, json.Unmarshal(noMutOut.Bytes(), &noMutLB) == nil, "unmarshal noMut leaderboard")
	drReq(t, len(noMutLB.TopMostMutated) == 0, "expected TopMostMutated empty with --mutations=false, got %d", len(noMutLB.TopMostMutated))
}

func TestOfflineJevReportCLI_StoreAndFilters(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	dataDir := t.TempDir()

	st, err := decisions.OpenStore(dataDir)
	drReq(t, err == nil, "OpenStore: %v", err)
	now := time.Now().UTC()

	ctx := context.Background()
	drReq(t, st.RecordObservation(ctx, decisions.Observation{
		DecisionID:     "live-dec-1",
		Hook:           decisions.HookDAGReflex,
		QuestionID:     "action",
		QuestionType:   string(decisions.QuestionTypeChoice),
		Model:          decisions.DefaultModel,
		ABGroup:        "v5xs",
		SwarmID:        "swm-1",
		TaskName:       "t1",
		PredictedLabel: "retry",
		Confidence:     0.91,
		Applicability:  1.0,
		LatencyMs:      42,
		CreatedAt:      now,
	}) == nil, "RecordObservation live")
	drReq(t, st.RecordOutcome(ctx, decisions.Outcome{
		DecisionID:    "live-dec-1",
		Hook:          decisions.HookDAGReflex,
		BaselineLabel: "retry",
		CreatedAt:     now,
	}) == nil, "RecordOutcome live")

	drReq(t, st.RecordObservation(ctx, decisions.Observation{
		DecisionID:     "replay-dec-1",
		Hook:           decisions.HookCostRouter,
		QuestionID:     "cost_tier",
		QuestionType:   string(decisions.QuestionTypeChoice),
		Model:          decisions.FallbackModel,
		ABGroup:        "v4xs",
		SwarmID:        "swm-2",
		TaskName:       "t2",
		RunID:          "replay:test",
		PredictedLabel: "standard",
		Confidence:     0.85,
		Applicability:  1.0,
		LatencyMs:      55,
		CreatedAt:      now.Add(time.Second),
	}) == nil, "RecordObservation replay")
	drReq(t, st.RecordOutcome(ctx, decisions.Outcome{
		DecisionID:    "replay-dec-1",
		Hook:          decisions.HookCostRouter,
		BaselineLabel: "standard",
		ActualLabel:   "complex",
		Notes:         "source=replay",
		CreatedAt:     now.Add(time.Second),
	}) == nil, "RecordOutcome replay")
	drReq(t, st.Close() == nil, "Store.Close")

	// All sources report.
	optsAll, _, err := parseRunnerFlags([]string{"--jev-report", "--source", "all", "--data-dir", dataDir})
	drReq(t, err == nil, "parseRunnerFlags jev-report all: %v", err)
	var allOut bytes.Buffer
	drReq(t, runOfflineJevCLI(ctx, optsAll, "", &allOut) == nil, "runOfflineJevCLI all")
	var repAll server.JevReportResponse
	drReq(t, json.Unmarshal(allOut.Bytes(), &repAll) == nil, "unmarshal repAll")
	drReq(t, repAll.Scorecard.N == 2 && len(repAll.Disagreements) == 1 && repAll.Disagreements[0].DecisionID == "replay-dec-1",
		"unexpected repAll: n=%d dis=%+v", repAll.Scorecard.N, repAll.Disagreements)

	// Replay-only + experiment filter + disagreements=0 hides disagreements.
	optsRep, _, err := parseRunnerFlags([]string{"--jev-report", "--source", "replay", "--experiment", "cost_router", "--disagreements", "0", "--data-dir", dataDir})
	drReq(t, err == nil, "parseRunnerFlags jev-report replay: %v", err)
	var repOut bytes.Buffer
	drReq(t, runOfflineJevCLI(ctx, optsRep, "", &repOut) == nil, "runOfflineJevCLI replay")
	var repFiltered server.JevReportResponse
	drReq(t, json.Unmarshal(repOut.Bytes(), &repFiltered) == nil, "unmarshal repFiltered")
	drReq(t, repFiltered.Source == "replay" && repFiltered.Experiment == "cost_router" && repFiltered.Scorecard.N == 1 && len(repFiltered.Disagreements) == 0,
		"unexpected repFiltered: %+v", repFiltered)
}

func TestOfflineJevReplayCLI_EmptyAndDryRunPopulated(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	dataDir := t.TempDir()

	// Empty dataDir without swarms/ returns zeroed ReplayResult cleanly.
	optsEmpty, _, err := parseRunnerFlags([]string{"--jev-replay", "--dry-run", "--data-dir", dataDir})
	drReq(t, err == nil, "parseRunnerFlags empty replay: %v", err)
	var emptyOut bytes.Buffer
	drReq(t, runOfflineJevCLI(context.Background(), optsEmpty, "", &emptyOut) == nil, "runOfflineJevCLI empty replay")
	var emptyRes server.ReplayResult
	drReq(t, json.Unmarshal(emptyOut.Bytes(), &emptyRes) == nil, "unmarshal empty replay")
	drReq(t, emptyRes.DryRun && emptyRes.SwarmsScanned == 0 && len(emptyRes.Experiments) == len(server.DefaultReplayHooks),
		"empty replay: dry-run=%t scanned=%d experiments=%d", emptyRes.DryRun, emptyRes.SwarmsScanned, len(emptyRes.Experiments))
	for i, hook := range server.DefaultReplayHooks {
		drReq(t, emptyRes.Experiments[i].Hook == hook, "experiment %d: got %q, want %q", i, emptyRes.Experiments[i].Hook, hook)
	}
	for _, pruned := range []string{"wake_router", "ask_question", "goal_gate", "perm_triage"} {
		optsPruned, _, err := parseRunnerFlags([]string{"--jev-replay", "--experiments", pruned, "--dry-run", "--data-dir", dataDir})
		drReq(t, err == nil, "parseRunnerFlags pruned %s: %v", pruned, err)
		var prunedOut bytes.Buffer
		drReq(t, runOfflineJevCLI(context.Background(), optsPruned, "", &prunedOut) != nil, "expected error for pruned replay experiment %s", pruned)
	}

	// Populated swarms/ runs dry-run replay over historical swarm records.
	swarmsDir := filepath.Join(dataDir, "swarms")
	seedOfflineTestSwarm(t, swarmsDir, "swm-offline-replay-1")
	_ = os.MkdirAll(swarmsDir, 0o700)

	optsPop, _, err := parseRunnerFlags([]string{"--jev-replay", "--swarms-dir", swarmsDir, "--experiments", "dag_reflex,cost_router", "--limit", "40", "--dry-run", "--data-dir", dataDir})
	drReq(t, err == nil, "parseRunnerFlags populated replay: %v", err)
	var popOut bytes.Buffer
	drReq(t, runOfflineJevCLI(context.Background(), optsPop, "", &popOut) == nil, "runOfflineJevCLI populated replay")
	var popRes server.ReplayResult
	drReq(t, json.Unmarshal(popOut.Bytes(), &popRes) == nil, "unmarshal populated replay")
	drReq(t, popRes.DryRun && popRes.SwarmsScanned == 1 && popRes.SwarmsReplayed == 1 && popRes.DecisionsEvaluated > 0 && len(popRes.Experiments) == 2,
		"unexpected popRes: scanned=%d replayed=%d eval=%d exps=%d raw=%s",
		popRes.SwarmsScanned, popRes.SwarmsReplayed, popRes.DecisionsEvaluated, len(popRes.Experiments), strings.TrimSpace(popOut.String()))
}
