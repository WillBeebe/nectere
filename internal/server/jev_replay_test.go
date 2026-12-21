package server

import (
	"context"
	"encoding/json"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestJevReplay_ProductionServerFilesZeroModerncSQLiteImports(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, ent := range entries {
		name := ent.Name()
		if ent.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile(%s): %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(p, "modernc.org/sqlite") {
				t.Fatalf("production server file %s MUST NOT import %q", name, p)
			}
		}
	}
}

func writeReplayTestFlatSwarm(t *testing.T, swarmsDir, id string, snap *swarm.SwarmSnapshot, board []swarm.BoardEntry, bb []swarm.BlackboardEntry) {
	t.Helper()
	dir := filepath.Join(swarmsDir, id)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal snap %s: %v", id, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "state.json"), raw, 0o600); err != nil {
		t.Fatalf("write state.json %s: %v", id, err)
	}
	if len(board) > 0 {
		var buf strings.Builder
		for _, e := range board {
			b, mErr := json.Marshal(e)
			if mErr != nil {
				t.Fatalf("marshal board entry: %v", mErr)
			}
			buf.Write(b)
			buf.WriteByte('\n')
		}
		if err := os.WriteFile(filepath.Join(dir, "board.jsonl"), []byte(buf.String()), 0o600); err != nil {
			t.Fatalf("write board.jsonl %s: %v", id, err)
		}
	}
	if len(bb) > 0 {
		var buf strings.Builder
		for _, e := range bb {
			b, mErr := json.Marshal(e)
			if mErr != nil {
				t.Fatalf("marshal bb entry: %v", mErr)
			}
			buf.Write(b)
			buf.WriteByte('\n')
		}
		if err := os.WriteFile(filepath.Join(dir, "blackboard.jsonl"), []byte(buf.String()), 0o600); err != nil {
			t.Fatalf("write blackboard.jsonl %s: %v", id, err)
		}
	}
}

func seed45StratifiedSwarms(t *testing.T, swarmsDir string) {
	t.Helper()
	baseT := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

	// 1) 15 real_engineering swarms (clean gen-1 tasks, read-only trivial + owned paths + blackboard file overlaps).
	for i := range 15 {
		id := fmt.Sprintf("swm-real-%02d", i)
		snap := &swarm.SwarmSnapshot{
			SwarmID:           id,
			Title:             fmt.Sprintf("Engineering Feature %d", i),
			GoalPurpose:       "Implement feature cleanly with tests",
			Status:            swarm.SwarmStatusCompleted,
			PermissionPolicy:  "bounded_research",
			CoordinatorConvID: fmt.Sprintf("coord-real-%02d", i),
			CreatedAt:         baseT.Add(time.Duration(i) * time.Minute),
			UpdatedAt:         baseT.Add(time.Duration(i+1) * time.Minute),
			TaskOrder:         []string{"scout", "impl"},
			Members: map[string]*swarm.MemberRecord{
				"coordinator": {Name: "coordinator", Role: swarm.RoleCoordinator},
				"w1":          {Name: "w1", Role: swarm.RoleWorker, CostTier: swarm.CostTierStandard},
			},
			Tasks: map[string]*swarm.TaskRecord{
				"scout": {
					Name: "scout", Purpose: "Inspect symbols", AcceptanceCriteria: "Report findings",
					Status: swarm.TaskStatusAccepted, Assignee: "w1", Generation: 1, ReadOnly: true,
					CostTier: swarm.CostTierTrivial, RequiredWitnesses: []string{"v1"},
				},
				"impl": {
					Name: "impl", Purpose: "Implement module update", AcceptanceCriteria: "go test passes",
					Status: swarm.TaskStatusAccepted, Assignee: "w1", Generation: 1,
					OwnedPaths: []string{"internal/server/telemetry.go"}, RequiredWitnesses: []string{"v1"},
				},
			},
		}
		board := []swarm.BoardEntry{
			{Seq: 1, Kind: swarm.BoardKindCommitment, Action: "tasks_batch_created", Author: swarm.RoleCoordinator, Head: "h1", Meta: map[string]string{"count": "2"}, Timestamp: baseT},
			{Seq: 2, Kind: swarm.BoardKindCommitment, Action: "task_claimed", Author: swarm.RoleCoordinator, TaskName: "scout", Timestamp: baseT.Add(time.Second)},
			{Seq: 3, Kind: swarm.BoardKindChat, Action: "post", Intent: swarm.BoardIntentFYI, Author: "w1", Text: "starting recon", Timestamp: baseT.Add(2 * time.Second)},
			{Seq: 4, Kind: swarm.BoardKindCommitment, Action: "work_reported", Author: "w1", TaskName: "scout", Timestamp: baseT.Add(3 * time.Second)},
			{Seq: 5, Kind: swarm.BoardKindCommitment, Action: "task_finalized", Author: swarm.RoleCoordinator, TaskName: "impl", Timestamp: baseT.Add(4 * time.Second)},
		}
		var bb []swarm.BlackboardEntry
		if i%2 == 0 {
			// Blackboard file overlap triggers complex ground truth for impl task.
			bb = append(bb, swarm.BlackboardEntry{
				SwarmID: id, Seq: 1, ID: fmt.Sprintf("bb-overlap-%d", i),
				Kind: swarm.BlackboardKindHazard, Domain: "server",
				Files: []string{"internal/server/telemetry.go"}, Title: "Shared telemetry lock",
				Body: "Coordinate telemetry.go changes", Status: swarm.BlackboardStatusOpen, Author: "w1",
			})
		}
		writeReplayTestFlatSwarm(t, swarmsDir, id, snap, board, bb)
	}

	// 2) 10 surgery_mutation swarms (mid-flight adds, splits, skips, multi-wave revisions).
	for i := range 10 {
		id := fmt.Sprintf("swm-surg-%02d", i)
		snap := &swarm.SwarmSnapshot{
			SwarmID:           id,
			Title:             fmt.Sprintf("Surgery Plan %d", i),
			GoalPurpose:       "Mid-flight DAG mutation recovery",
			Status:            swarm.SwarmStatusCompleted,
			CoordinatorConvID: fmt.Sprintf("coord-surg-%02d", i),
			CreatedAt:         baseT.Add(time.Duration(20+i) * time.Minute),
			UpdatedAt:         baseT.Add(time.Duration(21+i) * time.Minute),
			TaskOrder:         []string{"t1", "t2", "t3"},
			Members: map[string]*swarm.MemberRecord{
				"coordinator": {Name: "coordinator", Role: swarm.RoleCoordinator},
				"w1":          {Name: "w1", Role: swarm.RoleWorker, EscalationRung: 1, InitialModel: "flash-next", ModelLabel: "pro-high"},
			},
			Tasks: map[string]*swarm.TaskRecord{
				"t1": {Name: "t1", Status: swarm.TaskStatusAccepted, Assignee: "w1", Generation: 1, AcceptanceCriteria: "ok", SpeculativeGroup: func() string {
					if i == 0 {
						return "spec-surg-0"
					}
					return ""
				}(), SpeculativeWinner: i == 0},
				"t2": {Name: "t2", Status: swarm.TaskStatusSkipped, Assignee: "w1", Generation: 1, AcceptanceCriteria: "ok", PendingDeps: []swarm.PendingTaskDep{{TaskName: "t1"}}, DelegatedChildSwarmID: func() string {
					if i == 0 {
						return "swm-surg-child-0"
					}
					return ""
				}()},
				"t3": {Name: "t3", Status: swarm.TaskStatusAccepted, Assignee: "w1", Generation: 1, AcceptanceCriteria: "ok", PendingDeps: []swarm.PendingTaskDep{{TaskName: "t1"}}},
			},
		}
		board := []swarm.BoardEntry{
			{Seq: 1, Kind: swarm.BoardKindCommitment, Action: "tasks_batch_created", Author: swarm.RoleCoordinator, Head: "hs1", Meta: map[string]string{"count": "2"}, Timestamp: baseT},
			{Seq: 2, Kind: swarm.BoardKindCommitment, Action: "task_claimed", Author: swarm.RoleCoordinator, TaskName: "t1", Timestamp: baseT.Add(time.Second)},
			{Seq: 3, Kind: swarm.BoardKindCommitment, Action: "task_created", Author: swarm.RoleCoordinator, TaskName: "t3", Head: "hs2", Timestamp: baseT.Add(2 * time.Second)},
			{Seq: 4, Kind: swarm.BoardKindCommitment, Action: "task_skipped", Author: swarm.RoleCoordinator, TaskName: "t2", Timestamp: baseT.Add(3 * time.Second)},
			{Seq: 5, Kind: swarm.BoardKindSystem, Action: "model_cascaded", Author: swarm.RoleCoordinator, Mentions: []string{"w1"}, Timestamp: baseT.Add(4 * time.Second)},
			{Seq: 6, Kind: swarm.BoardKindSystem, Action: "swarm_completed", Author: swarm.RoleCoordinator, Timestamp: baseT.Add(5 * time.Second)},
		}
		writeReplayTestFlatSwarm(t, swarmsDir, id, snap, board, nil)
	}

	// 3) 10 dissent_heavy swarms (both active ReviewRecord dissents and gen-1 board dissents reworked to gen-2).
	for i := range 10 {
		id := fmt.Sprintf("swm-diss-%02d", i)
		snap := &swarm.SwarmSnapshot{
			SwarmID:           id,
			Title:             fmt.Sprintf("Dissent Triage Swarm %d", i),
			GoalPurpose:       "Verify witness dissent triage and rework ground truth",
			Status:            swarm.SwarmStatusCompleted,
			CoordinatorConvID: fmt.Sprintf("coord-diss-%02d", i),
			CreatedAt:         baseT.Add(time.Duration(40+i) * time.Minute),
			UpdatedAt:         baseT.Add(time.Duration(41+i) * time.Minute),
			TaskOrder:         []string{"t_rework", "t_override"},
			Members: map[string]*swarm.MemberRecord{
				"coordinator": {Name: "coordinator", Role: swarm.RoleCoordinator},
				"w1":          {Name: "w1", Role: swarm.RoleWorker},
				"v1":          {Name: "v1", Role: swarm.RoleVerifier},
			},
			Tasks: map[string]*swarm.TaskRecord{
				"t_rework": {
					Name: "t_rework", Purpose: "Fix subtle concurrency race", AcceptanceCriteria: "race passes",
					Status: swarm.TaskStatusAccepted, Assignee: "w1", Generation: 2, DissentPolicy: "block_fast",
					RequiredWitnesses: []string{"v1"},
					// Gen-2 approval cleared Reviews, while gen-1 dissent lives on board!
					Reviews: []swarm.ReviewRecord{{Witness: "v1", Dissent: false, Assessment: "gen-2 fixed"}},
				},
				"t_override": {
					Name: "t_override", Purpose: "Doc polish", AcceptanceCriteria: "clean",
					Status: swarm.TaskStatusAccepted, Assignee: "w1", Generation: 1, DissentPolicy: "record",
					RequiredWitnesses: []string{"v1"},
					Reviews:           []swarm.ReviewRecord{{Witness: "v1", Dissent: true, ReviewSeverity: nex.SeverityMinor, Assessment: "style nit"}},
				},
			},
		}
		board := []swarm.BoardEntry{
			{Seq: 1, Kind: swarm.BoardKindCommitment, Action: "tasks_batch_created", Author: swarm.RoleCoordinator, Head: "hd1", Meta: map[string]string{"count": "2"}, Timestamp: baseT},
			{Seq: 2, Kind: swarm.BoardKindCommitment, Action: "task_claimed", Author: swarm.RoleCoordinator, TaskName: "t_rework", Timestamp: baseT.Add(time.Second)},
			{Seq: 3, Kind: swarm.BoardKindCommitment, Action: "work_reported", Author: "w1", TaskName: "t_rework", Timestamp: baseT.Add(2 * time.Second)},
			{Seq: 4, Kind: swarm.BoardKindCommitment, Action: "work_reported", Author: "w1", TaskName: "t_override", Timestamp: baseT.Add(3 * time.Second)},
			{Seq: 5, Kind: swarm.BoardKindCommitment, Action: "witness_reviewed", Author: "v1", TaskName: "t_rework", Text: "Witness @v1 DISSENTED (block_fast): missing mutex", Meta: map[string]string{"dissent": "true", "review_severity": "blocking"}, Timestamp: baseT.Add(4 * time.Second)},
			{Seq: 6, Kind: swarm.BoardKindCommitment, Action: "task_rejected", Author: swarm.RoleCoordinator, TaskName: "t_rework", Timestamp: baseT.Add(5 * time.Second)},
			{Seq: 7, Kind: swarm.BoardKindCommitment, Action: "witness_reviewed", Author: "v1", TaskName: "t_override", Text: "Witness @v1 DISSENTED (recorded): minor nit", Meta: map[string]string{"dissent": "true", "review_severity": "minor"}, Timestamp: baseT.Add(6 * time.Second)},
		}
		writeReplayTestFlatSwarm(t, swarmsDir, id, snap, board, nil)
	}

	// 4) 10 stress_test swarms (large fan-out + Stress Benchmark title).
	for i := range 10 {
		id := fmt.Sprintf("swm-stress-%02d", i)
		tasks := make(map[string]*swarm.TaskRecord, 24)
		order := make([]string, 0, 24)
		for k := range 24 {
			tn := fmt.Sprintf("stress_task_%02d", k)
			order = append(order, tn)
			tasks[tn] = &swarm.TaskRecord{
				Name: tn, Purpose: "Synthetic throughput unit", AcceptanceCriteria: "ok",
				Status: swarm.TaskStatusAccepted, Assignee: "w1", Generation: 1,
			}
		}
		snap := &swarm.SwarmSnapshot{
			SwarmID:           id,
			Title:             fmt.Sprintf("Stress Benchmark %d", i),
			GoalPurpose:       "High-fanout synthetic scale test",
			Status:            swarm.SwarmStatusCompleted,
			CoordinatorConvID: fmt.Sprintf("coord-stress-%02d", i),
			CreatedAt:         baseT.Add(time.Duration(60+i) * time.Minute),
			UpdatedAt:         baseT.Add(time.Duration(61+i) * time.Minute),
			TaskOrder:         order,
			Tasks:             tasks,
			Members: map[string]*swarm.MemberRecord{
				"coordinator": {Name: "coordinator", Role: swarm.RoleCoordinator},
				"w1":          {Name: "w1", Role: swarm.RoleWorker},
			},
		}
		board := []swarm.BoardEntry{
			{Seq: 1, Kind: swarm.BoardKindCommitment, Action: "tasks_batch_created", Author: swarm.RoleCoordinator, Meta: map[string]string{"count": "24"}, Timestamp: baseT},
			{Seq: 2, Kind: swarm.BoardKindCommitment, Action: "task_claimed", Author: swarm.RoleCoordinator, TaskName: "stress_task_00", Timestamp: baseT.Add(time.Second)},
			{Seq: 3, Kind: swarm.BoardKindCommitment, Action: "work_reported", Author: "w1", TaskName: "stress_task_00", Timestamp: baseT.Add(2 * time.Second)},
			{Seq: 4, Kind: swarm.BoardKindCommitment, Action: "work_reported", Author: "w1", TaskName: "stress_task_01", Timestamp: baseT.Add(3 * time.Second)},
			{Seq: 5, Kind: swarm.BoardKindCommitment, Action: "work_reported", Author: "w1", TaskName: "stress_task_02", Timestamp: baseT.Add(4 * time.Second)},
		}
		writeReplayTestFlatSwarm(t, swarmsDir, id, snap, board, nil)
	}
}

func TestJevReplay_40SwarmStratifiedAndAll5Hooks(t *testing.T) {
	swarmsDir := t.TempDir()
	seed45StratifiedSwarms(t, swarmsDir)

	// Add 1 SQLite swarm via Manager in the same swarmsDir root? Check LoadPersistedSwarmDir via corrupt/skip test too.
	corruptDir := filepath.Join(swarmsDir, "swm-corrupt")
	if err := os.MkdirAll(corruptDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(corruptDir, "state.json"), []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	emptyDir := filepath.Join(swarmsDir, "unrelated-dir")
	if err := os.MkdirAll(emptyDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// Test balanced small stratified sample (limit=8 => 2 from each of 4 strata).
	drySmall, err := ReplayHistoricalSwarms(context.Background(), swarmsDir, nil, ReplayOptions{
		Limit:  8,
		DryRun: true,
	})
	if err != nil {
		t.Fatalf("ReplayHistoricalSwarms drySmall: %v", err)
	}
	if drySmall.SwarmsScanned != 45 || drySmall.SkippedCount != 2 || drySmall.SwarmsReplayed != 8 {
		t.Fatalf("unexpected drySmall counts: %+v", drySmall)
	}
	for _, st := range replayStrataOrder {
		if drySmall.SampledStrata[st] != 2 {
			t.Fatalf("expected 2 sampled in stratum %s, got %+v", st, drySmall.SampledStrata)
		}
	}

	// Test full 40-swarm historical replay (default Limit=0 -> 40) against ShadowRunner + jev_shadow.db!
	dbDir := t.TempDir()
	tr := &telMockDecisionTransport{}
	cfg := decisions.DefaultConfig(dbDir)
	cfg.Mode = decisions.ModeShadow
	cfg.Transport = tr
	cfg.MaxQPS = -1
	runner, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() { _ = runner.Close() }()

	res, err := ReplayHistoricalSwarms(context.Background(), swarmsDir, runner, ReplayOptions{})
	if err != nil {
		t.Fatalf("ReplayHistoricalSwarms live 40-swarm: %v", err)
	}
	if res.SwarmsScanned != 45 || res.SwarmsReplayed != DefaultReplayLimit || res.SkippedCount != 2 {
		t.Fatalf("expected 45 scanned / 40 replayed / 2 skipped, got %+v", res)
	}
	if res.DecisionsEvaluated <= DefaultReplayLimit || runner.Stats().Dropped != 0 {
		t.Fatalf("expected >40 decisions with 0 queue drops (even >128 cap), got evals=%d stats=%+v",
			res.DecisionsEvaluated, runner.Stats())
	}
	for _, h := range DefaultReplayHooks {
		if res.HookCounts[h] == 0 {
			t.Fatalf("expected non-zero cases for hook %s, got HookCounts=%+v", h, res.HookCounts)
		}
	}
	if len(res.Experiments) != len(DefaultReplayHooks) || res.Scorecard.N != res.DecisionsEvaluated {
		t.Fatalf("scorecard/experiments mismatch: N=%d evals=%d exps=%d", res.Scorecard.N, res.DecisionsEvaluated, len(res.Experiments))
	}
	if res.Scorecard.AB.V5XS.N == 0 || res.Scorecard.AB.V4XS.N == 0 {
		t.Fatalf("expected both V5XS and V4XS A/B arms populated in 40-swarm replay, got %+v", res.Scorecard.AB)
	}

	// Verify source='replay' tagging in jev_shadow.db across all stored rows!
	joined, err := runner.Store().ListJoinedEvaluations(context.Background(), decisions.ScorecardFilter{})
	if err != nil {
		t.Fatalf("ListJoinedEvaluations: %v", err)
	}
	if len(joined) != res.DecisionsEvaluated {
		t.Fatalf("expected %d rows in jev_shadow.db, got %d", res.DecisionsEvaluated, len(joined))
	}
	for _, ev := range joined {
		if ev.Observation.RunID != "replay" || !strings.HasPrefix(ev.Observation.DecisionID, "replay-") ||
			ev.Outcome == nil || !strings.Contains(ev.Outcome.Notes, "source=replay") || !isReplayEvaluation(ev) {
			t.Fatalf("row missing replay tagging: obs=%+v out=%+v", ev.Observation, ev.Outcome)
		}
	}
}

func TestJevReplay_SQLiteStoreAndGroundTruthSignals(t *testing.T) {
	// Verify ReplayHistoricalSwarms loads SQLite WAL swarms created via swarm.Manager
	// (root + .db_owner child) and accurately maps ground-truth outcomes.
	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendSQLite)
	t.Setenv(swarm.EnvSQLDriver, "sqlite")
	t.Setenv(swarm.EnvSQLiteLayout, swarm.SQLiteLayoutPerTree)

	dataDir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	snap, err := mgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "SQLite Ground Truth Replay",
		GoalPurpose:       "Verify SQLite LoadPersistedSwarmDir + ground truth",
		CoordinatorConvID: "c-sq-1",
		AutoSettle:        true,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	w1Mem, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "c-sq-1", Name: "w1", Role: swarm.RoleWorker, Brief: "SQLite test worker", StartParked: true,
	})
	if err != nil {
		t.Fatalf("SpawnMember w1: %v", err)
	}
	v1Mem, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: "c-sq-1", Name: "v1", Role: swarm.RoleVerifier, Brief: "SQLite test verifier", StartParked: true,
	})
	if err != nil {
		t.Fatalf("SpawnMember v1: %v", err)
	}
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "c-sq-1", Name: "t_ro", Purpose: "Read config",
		AcceptanceCriteria: "ok", ReadOnly: true, Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("CreateTask t_ro: %v", err)
	}
	if _, err := mgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "c-sq-1", Name: "t_skip", Purpose: "Skip task",
		AcceptanceCriteria: "ok", DependsOn: []swarm.PendingTaskDep{{TaskName: "t_ro", Outcome: nex.TaskAccepted}},
	}); err != nil {
		t.Fatalf("CreateTask t_skip: %v", err)
	}
	if _, err := mgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: w1Mem.ConversationID, TaskName: "t_ro", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := mgr.ReportWork(swarm.ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w1Mem.ConversationID, TaskName: "t_ro", Content: "done", Summary: "done",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	if _, err := mgr.WitnessReview(swarm.WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: v1Mem.ConversationID, TaskName: "t_ro", Dissent: false, Assessment: "ok",
	}); err != nil {
		t.Fatalf("WitnessReview: %v", err)
	}
	if _, err := mgr.SkipTask(swarm.SkipTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: "c-sq-1", TaskName: "t_skip", Reason: "redundant",
	}); err != nil {
		t.Fatalf("SkipTask: %v", err)
	}
	if _, err := mgr.FinishSwarm(snap.SwarmID, "c-sq-1", swarm.SwarmStatusCompleted); err != nil {
		t.Fatalf("FinishSwarm: %v", err)
	}
	mgr.Close()

	// DryRun must NOT create or mutate any ShadowRunner store.
	dbDir := t.TempDir()
	cfg := decisions.DefaultConfig(dbDir)
	cfg.Mode = decisions.ModeShadow
	tr := &telMockDecisionTransport{}
	cfg.Transport = tr
	cfg.MaxQPS = -1
	runner, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() { _ = runner.Close() }()

	swarmsDir := filepath.Join(dataDir, "swarms")
	dryRes, err := ReplayHistoricalSwarms(context.Background(), swarmsDir, runner, ReplayOptions{DryRun: true})
	if err != nil {
		t.Fatalf("ReplayHistoricalSwarms DryRun SQLite: %v", err)
	}
	if dryRes.SwarmsScanned != 1 || dryRes.SwarmsReplayed != 1 || dryRes.DecisionsEvaluated == 0 || tr.calls.Load() != 0 {
		t.Fatalf("unexpected dryRes or transport calls (%d): %+v", tr.calls.Load(), dryRes)
	}
	if rows, err := runner.Store().ListJoinedEvaluations(context.Background(), decisions.ScorecardFilter{}); err != nil || len(rows) != 0 {
		t.Fatalf("DryRun must write 0 rows to jev_shadow.db, got len=%d err=%v", len(rows), err)
	}

	// Live replay persists into jev_shadow.db and detects surgery (plan_lint=false) & prune_branch (dag_reflex).
	liveRes, err := ReplayHistoricalSwarms(context.Background(), swarmsDir, runner, ReplayOptions{DryRun: false})
	if err != nil {
		t.Fatalf("ReplayHistoricalSwarms Live SQLite: %v", err)
	}
	if liveRes.SwarmsReplayed != 1 || liveRes.DecisionsEvaluated == 0 || tr.calls.Load() == 0 {
		t.Fatalf("unexpected liveRes: %+v calls=%d", liveRes, tr.calls.Load())
	}

	joined, err := runner.Store().ListJoinedEvaluations(context.Background(), decisions.ScorecardFilter{})
	if err != nil {
		t.Fatalf("ListJoinedEvaluations: %v", err)
	}
	var sawPlanFalse, sawPruneBranch bool
	for _, ev := range joined {
		if ev.Observation.Hook == decisions.HookPlanLint && ev.Outcome != nil && ev.Outcome.ActualBool != nil && !*ev.Outcome.ActualBool {
			sawPlanFalse = true
		}
		if ev.Observation.Hook == decisions.HookDAGReflex && ev.Outcome != nil && ev.Outcome.ActualLabel == "prune_branch" {
			sawPruneBranch = true
		}
	}
	if !sawPlanFalse || !sawPruneBranch {
		t.Fatalf("expected ground truth plan_lint=false (%v) and dag_reflex=prune_branch (%v)", sawPlanFalse, sawPruneBranch)
	}
}

func TestJevReplay_ValidationCancellationAndConcurrency(t *testing.T) {
	if _, err := ReplayHistoricalSwarms(context.Background(), "", nil, ReplayOptions{DryRun: true}); err == nil {
		t.Fatal("expected error for empty swarmsDir")
	}
	if _, err := ReplayHistoricalSwarms(context.Background(), filepath.Join(t.TempDir(), "missing"), nil, ReplayOptions{DryRun: true}); err == nil {
		t.Fatal("expected error for missing swarmsDir")
	}
	validDir := t.TempDir()
	if _, err := ReplayHistoricalSwarms(context.Background(), validDir, nil, ReplayOptions{DryRun: false}); err == nil {
		t.Fatal("expected error when runner is nil and dry_run=false")
	}
	if _, err := ReplayHistoricalSwarms(context.Background(), validDir, nil, ReplayOptions{DryRun: true, Limit: -5}); err == nil {
		t.Fatal("expected error for negative limit")
	}
	if _, err := ReplayHistoricalSwarms(context.Background(), validDir, nil, ReplayOptions{DryRun: true, Experiments: []string{"bogus_hook"}}); err == nil {
		t.Fatal("expected error for invalid experiment")
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ReplayHistoricalSwarms(cctx, validDir, nil, ReplayOptions{DryRun: true}); err == nil {
		t.Fatal("expected error for canceled context")
	}

	// Concurrent dry-run + runner replays under -race.
	seed45StratifiedSwarms(t, validDir)
	cfg := decisions.DefaultConfig(t.TempDir())
	cfg.Mode = decisions.ModeShadow
	cfg.Transport = &telMockDecisionTransport{}
	cfg.MaxQPS = -1
	runner, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() { _ = runner.Close() }()

	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r, err := ReplayHistoricalSwarms(context.Background(), validDir, runner, ReplayOptions{Limit: 4, MaxDecisions: 10}); err != nil || r.DecisionsEvaluated != 10 {
				t.Errorf("concurrent replay err=%v res=%+v", err, r)
			}
		}()
	}
	wg.Wait()
}

func TestJevReplay_BranchPruneZeroEventsAndSignals(t *testing.T) {
	baseT := time.Date(2026, 12, 15, 6, 0, 0, 0, time.UTC)

	// 1) Swarm with 0 branch_prune events must replay cleanly without error.
	zeroDir := t.TempDir()
	zeroSnap := &swarm.SwarmSnapshot{
		SwarmID:           "swm-no-prune",
		Title:             "Plain Swarm",
		GoalPurpose:       "Single-level swarm with zero branch_prune events",
		Status:            swarm.SwarmStatusCompleted,
		CoordinatorConvID: "coord-no-prune",
		CreatedAt:         baseT,
		UpdatedAt:         baseT.Add(time.Minute),
		TaskOrder:         []string{"t1"},
		Tasks: map[string]*swarm.TaskRecord{
			"t1": {Name: "t1", Status: swarm.TaskStatusAccepted, Assignee: "w1", Generation: 1, AcceptanceCriteria: "ok"},
		},
	}
	writeReplayTestFlatSwarm(t, zeroDir, zeroSnap.SwarmID, zeroSnap, nil, nil)

	zeroRes, err := ReplayHistoricalSwarms(context.Background(), zeroDir, nil, ReplayOptions{
		Experiments: []string{decisions.HookBranchPrune},
		DryRun:      true,
	})
	if err != nil {
		t.Fatalf("ReplayHistoricalSwarms zero branch_prune events: %v", err)
	}
	if zeroRes.SwarmsReplayed != 1 || zeroRes.DecisionsEvaluated != 0 || zeroRes.HookCounts[decisions.HookBranchPrune] != 0 {
		t.Fatalf("expected 1 swarm replayed and 0 branch_prune decisions, got %+v", zeroRes)
	}

	// 2) Swarms with child lineage, speculative group, and child_swarm_pruned board events.
	sigDir := t.TempDir()
	childSnap := &swarm.SwarmSnapshot{
		SwarmID:           "swm-child-lost",
		Title:             "Child Branch",
		GoalPurpose:       "Competing hypothesis branch",
		Status:            swarm.SwarmStatusCancelled,
		PruneDisposition:  "prune_lost",
		CoordinatorConvID: "coord-child",
		CreatedAt:         baseT,
		UpdatedAt:         baseT.Add(30 * time.Second),
		Lineage: &swarm.SwarmLineage{
			ParentSwarmID:  "swm-parent",
			ParentTaskName: "delegate_task",
			Depth:          1,
		},
		TaskOrder: []string{"sub1"},
		Tasks: map[string]*swarm.TaskRecord{
			"sub1": {Name: "sub1", Status: swarm.TaskStatusCancelled, Generation: 1},
		},
	}
	writeReplayTestFlatSwarm(t, sigDir, childSnap.SwarmID, childSnap, nil, nil)

	parentSnap := &swarm.SwarmSnapshot{
		SwarmID:           "swm-parent-spec",
		Title:             "Parent Speculative & Delegated",
		GoalPurpose:       "Race two hypotheses and prune partial child",
		Status:            swarm.SwarmStatusCompleted,
		CoordinatorConvID: "coord-parent",
		CreatedAt:         baseT,
		UpdatedAt:         baseT.Add(time.Minute),
		TaskOrder:         []string{"spec_win", "spec_lose", "delegated"},
		Tasks: map[string]*swarm.TaskRecord{
			"spec_win":  {Name: "spec_win", Status: swarm.TaskStatusAccepted, SpeculativeGroup: "g1", SpeculativeWinner: true, Generation: 1},
			"spec_lose": {Name: "spec_lose", Status: swarm.TaskStatusSuperseded, SpeculativeGroup: "g1", Generation: 1},
			"delegated": {Name: "delegated", Status: swarm.TaskStatusSkipped, DelegatedChildSwarmID: "swm-child-partial", Generation: 1},
		},
	}
	parentBoard := []swarm.BoardEntry{
		{
			Seq:       1,
			Kind:      swarm.BoardKindSystem,
			Action:    "child_swarm_pruned",
			Author:    swarm.RoleCoordinator,
			Meta:      map[string]string{"child_swarm_id": "swm-child-partial", "disposition": "keep_partial"},
			Timestamp: baseT.Add(45 * time.Second),
		},
	}
	writeReplayTestFlatSwarm(t, sigDir, parentSnap.SwarmID, parentSnap, parentBoard, nil)

	cfg := decisions.DefaultConfig(t.TempDir())
	cfg.Mode = decisions.ModeShadow
	cfg.Transport = &telMockDecisionTransport{}
	cfg.MaxQPS = -1
	runner, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() { _ = runner.Close() }()

	res, err := ReplayHistoricalSwarms(context.Background(), sigDir, runner, ReplayOptions{
		Experiments: []string{decisions.HookBranchPrune},
	})
	if err != nil {
		t.Fatalf("ReplayHistoricalSwarms branch_prune live: %v", err)
	}
	if res.HookCounts[decisions.HookBranchPrune] != 4 {
		t.Fatalf("expected 4 branch_prune cases, got %+v", res.HookCounts)
	}

	joined, err := runner.Store().ListJoinedEvaluations(context.Background(), decisions.ScorecardFilter{Hook: decisions.HookBranchPrune})
	if err != nil {
		t.Fatalf("ListJoinedEvaluations: %v", err)
	}
	gotActual := make(map[string]string, len(joined))
	for _, ev := range joined {
		if ev.Outcome != nil {
			gotActual[ev.Observation.NodeID] = ev.Outcome.ActualLabel
		}
	}
	wantActual := map[string]string{
		"swm-child-lost":    "prune_lost",
		"spec_win":          "keep",
		"spec_lose":         "prune_lost",
		"swm-child-partial": "escalate",
	}
	for nodeID, want := range wantActual {
		if gotActual[nodeID] != want {
			t.Fatalf("node %s actual_label=%q, want %q (all=%+v)", nodeID, gotActual[nodeID], want, gotActual)
		}
	}
}

func TestJevReplay_BackfillHistoricalOutcomeLabels(t *testing.T) {
	ctx := context.Background()
	swarmsDir := t.TempDir()
	baseT := time.Date(2026, 12, 15, 7, 0, 0, 0, time.UTC)

	snap := &swarm.SwarmSnapshot{
		SwarmID:           "swm-backfill-01",
		Title:             "Backfill Target Swarm",
		GoalPurpose:       "Verify historical replay outcome label backfill",
		Status:            swarm.SwarmStatusCompleted,
		CoordinatorConvID: "coord-bf",
		CreatedAt:         baseT,
		UpdatedAt:         baseT.Add(time.Minute),
		TaskOrder:         []string{"ro_task"},
		Members: map[string]*swarm.MemberRecord{
			"w1": {Name: "w1", Role: swarm.RoleWorker},
		},
		Tasks: map[string]*swarm.TaskRecord{
			"ro_task": {
				Name:               "ro_task",
				Purpose:            "Read only inspection",
				AcceptanceCriteria: "done",
				Status:             swarm.TaskStatusAccepted,
				Assignee:           "w1",
				Generation:         1,
				ReadOnly:           true,
				CostTier:           swarm.CostTierTrivial,
				SpeculativeGroup:   "sg-bf",
				SpeculativeWinner:  true,
			},
		},
	}
	writeReplayTestFlatSwarm(t, swarmsDir, snap.SwarmID, snap, nil, nil)

	cfg := decisions.DefaultConfig(t.TempDir())
	cfg.Mode = decisions.ModeShadow
	cfg.Transport = &telMockDecisionTransport{}
	cfg.MaxQPS = -1
	runner, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() { _ = runner.Close() }()

	store := runner.Store()
	// Seed historical replay observations WITHOUT actual_label / actual_bool.
	histObs := []decisions.Observation{
		{
			DecisionID:     "replay-hist-cost-1",
			Hook:           decisions.HookCostRouter,
			QuestionID:     "cost_tier",
			QuestionType:   string(decisions.QuestionTypeChoice),
			Model:          decisions.DefaultModel,
			SwarmID:        "swm-backfill-01",
			TaskName:       "ro_task",
			RunID:          "replay",
			NodeID:         "ro_task",
			PredictedLabel: "trivial",
			Confidence:     0.92,
			Applicability:  1.0,
			CreatedAt:      baseT,
		},
		{
			DecisionID:     "replay-hist-plan-1",
			Hook:           decisions.HookPlanLint,
			QuestionID:     "plan_sound",
			QuestionType:   string(decisions.QuestionTypeNoul),
			Model:          decisions.DefaultModel,
			SwarmID:        "swm-backfill-01",
			RunID:          "replay",
			NodeID:         "swm-backfill-01",
			PredictedLabel: "true",
			PredictedBool:  cloneBoolPtr(func() *bool { b := true; return &b }()),
			Confidence:     0.90,
			Applicability:  1.0,
			CreatedAt:      baseT.Add(time.Second),
		},
		{
			DecisionID:     "replay-hist-prune-1",
			Hook:           decisions.HookBranchPrune,
			QuestionID:     "disposition",
			QuestionType:   string(decisions.QuestionTypeChoice),
			Model:          decisions.DefaultModel,
			SwarmID:        "swm-backfill-01",
			TaskName:       "ro_task",
			RunID:          "replay",
			NodeID:         "ro_task",
			PredictedLabel: "keep",
			Confidence:     0.88,
			Applicability:  1.0,
			CreatedAt:      baseT.Add(2 * time.Second),
		},
		{
			// Unrelated live observation without outcome must NOT be modified by replay backfill.
			DecisionID:     "live-unlabeled-1",
			Hook:           decisions.HookCostRouter,
			QuestionID:     "cost_tier",
			QuestionType:   string(decisions.QuestionTypeChoice),
			Model:          decisions.DefaultModel,
			SwarmID:        "swm-backfill-01",
			TaskName:       "ro_task",
			RunID:          "swm-backfill-01",
			NodeID:         "ro_task",
			PredictedLabel: "trivial",
			Confidence:     0.90,
			Applicability:  1.0,
			CreatedAt:      baseT.Add(3 * time.Second),
		},
	}
	for _, o := range histObs {
		if err := store.RecordObservation(ctx, o); err != nil {
			t.Fatalf("RecordObservation %s: %v", o.DecisionID, err)
		}
	}
	// One historical replay row has a baseline-only outcome (actual_label="").
	if err := store.RecordOutcome(ctx, decisions.Outcome{
		DecisionID:    "replay-hist-cost-1",
		Hook:          decisions.HookCostRouter,
		BaselineLabel: "trivial",
		Notes:         "source=replay; legacy=1",
		CreatedAt:     baseT,
	}); err != nil {
		t.Fatalf("RecordOutcome legacy: %v", err)
	}

	// Before backfill, --source replay accuracy is 0.0%.
	beforeRep, err := BuildTelemetryJevReport(ctx, runner, "", JevReportFilter{Source: "replay"})
	if err != nil {
		t.Fatalf("BuildTelemetryJevReport before: %v", err)
	}
	if beforeRep.Scorecard.MatchedOutcomeCount != 0 || beforeRep.Scorecard.OutcomeAccuracyPct != 0 {
		t.Fatalf("expected 0 matched outcomes before backfill, got %+v", beforeRep.Scorecard)
	}

	// Run replay (even filtering Experiments to cost_router only); backfill covers all historical replay rows.
	if _, err := ReplayHistoricalSwarms(ctx, swarmsDir, runner, ReplayOptions{
		Experiments:  []string{decisions.HookCostRouter},
		MaxDecisions: 1,
	}); err != nil {
		t.Fatalf("ReplayHistoricalSwarms: %v", err)
	}

	afterRep, err := BuildTelemetryJevReport(ctx, runner, "", JevReportFilter{Source: "replay"})
	if err != nil {
		t.Fatalf("BuildTelemetryJevReport after: %v", err)
	}
	if afterRep.Scorecard.MatchedOutcomeCount < 4 || afterRep.Scorecard.OutcomeAccuracyPct <= 0 {
		t.Fatalf("expected real non-zero accuracy after backfill, got matched=%d acc=%.2f%%",
			afterRep.Scorecard.MatchedOutcomeCount, afterRep.Scorecard.OutcomeAccuracyPct)
	}

	// Verify live observation remains unlabeled.
	liveRows, err := store.ListJoinedEvaluations(ctx, decisions.ScorecardFilter{Hook: decisions.HookCostRouter})
	if err != nil {
		t.Fatalf("ListJoinedEvaluations: %v", err)
	}
	for _, ev := range liveRows {
		if ev.Observation.DecisionID == "live-unlabeled-1" && ev.Outcome != nil {
			t.Fatalf("live observation must not be backfilled by replay, got %+v", ev.Outcome)
		}
	}
}

func TestJevReplay_BackfillNoCrossTaskMislabeling(t *testing.T) {
	ctx := context.Background()
	swarmsDir := t.TempDir()
	baseT := time.Date(2026, 12, 15, 7, 15, 0, 0, time.UTC)

	// Multi-task swarm: 7 completed tasks (exceeds maxReplayCasesPerHookPerSwarm=6) + 1 active task + 1 unclaimed task.
	tasks := map[string]*swarm.TaskRecord{
		"active_task": {
			Name: "active_task", Purpose: "Still in progress", AcceptanceCriteria: "ok",
			Status: swarm.TaskStatusActive, Assignee: "w1", Generation: 1, SpeculativeGroup: "sg-active",
		},
		"unclaimed_task": {
			Name: "unclaimed_task", Purpose: "Not yet claimed", AcceptanceCriteria: "ok",
			Status: swarm.TaskStatusUnclaimed, Generation: 1,
		},
	}
	order := []string{"active_task", "unclaimed_task"}
	for i := 1; i <= 7; i++ {
		tn := fmt.Sprintf("done_%02d", i)
		order = append(order, tn)
		tasks[tn] = &swarm.TaskRecord{
			Name: tn, Purpose: "Completed task", AcceptanceCriteria: "ok",
			Status: swarm.TaskStatusAccepted, Assignee: "w1", Generation: 1,
			ReadOnly: i == 1, CostTier: swarm.CostTierTrivial,
			SpeculativeGroup: "sg-done", SpeculativeWinner: i == 1,
		}
	}
	snap := &swarm.SwarmSnapshot{
		SwarmID:           "swm-multi-noleak",
		Title:             "Multi-Task Backfill Isolation",
		GoalPurpose:       "Ensure active/unclaimed/overflow tasks are never cross-labeled",
		Status:            swarm.SwarmStatusActive,
		CoordinatorConvID: "coord-noleak",
		CreatedAt:         baseT,
		UpdatedAt:         baseT.Add(time.Minute),
		TaskOrder:         order,
		Members: map[string]*swarm.MemberRecord{
			"w1": {Name: "w1", Role: swarm.RoleWorker},
		},
		Tasks: tasks,
	}
	writeReplayTestFlatSwarm(t, swarmsDir, snap.SwarmID, snap, nil, nil)

	// Also create a child swarm without ParentTaskName to verify swarm-level branch_prune backfill works.
	childSnap := &swarm.SwarmSnapshot{
		SwarmID:           "swm-child-noleak",
		Title:             "Child Swarm No Parent Task",
		GoalPurpose:       "Verify child-swarm branch_prune bySwarm backfill",
		Status:            swarm.SwarmStatusPruned,
		CoordinatorConvID: "coord-child-nl",
		CreatedAt:         baseT,
		UpdatedAt:         baseT.Add(30 * time.Second),
		Lineage: &swarm.SwarmLineage{
			ParentSwarmID: "swm-multi-noleak",
			Depth:         1,
		},
	}
	childBoard := []swarm.BoardEntry{
		{
			Seq: 1, Kind: swarm.BoardKindSystem, Action: "swarm_pruned", Author: swarm.RoleCoordinator,
			Text:      "Child swarm swm-child-noleak pruned (keep partial findings, keep_partial=true)",
			Meta:      map[string]string{"reason": "partial_useful", "keep_partial": "true", "disposition": "prune_lost"},
			Timestamp: baseT.Add(25 * time.Second),
		},
	}
	writeReplayTestFlatSwarm(t, swarmsDir, childSnap.SwarmID, childSnap, childBoard, nil)

	cfg := decisions.DefaultConfig(t.TempDir())
	cfg.Mode = decisions.ModeShadow
	cfg.Transport = &telMockDecisionTransport{}
	cfg.MaxQPS = -1
	runner, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() { _ = runner.Close() }()

	store := runner.Store()
	obsList := []decisions.Observation{
		{
			DecisionID: "replay-nl-done-01", Hook: decisions.HookCostRouter, QuestionID: "cost_tier",
			QuestionType: string(decisions.QuestionTypeChoice), Model: decisions.DefaultModel,
			SwarmID: snap.SwarmID, TaskName: "done_01", RunID: "replay", NodeID: "done_01",
			PredictedLabel: "trivial", CreatedAt: baseT,
		},
		{
			DecisionID: "replay-nl-active-cost", Hook: decisions.HookCostRouter, QuestionID: "cost_tier",
			QuestionType: string(decisions.QuestionTypeChoice), Model: decisions.DefaultModel,
			SwarmID: snap.SwarmID, TaskName: "active_task", RunID: "replay", NodeID: "active_task",
			PredictedLabel: "standard", CreatedAt: baseT.Add(time.Second),
		},
		{
			DecisionID: "replay-nl-unclaimed-reflex", Hook: decisions.HookDAGReflex, QuestionID: "action",
			QuestionType: string(decisions.QuestionTypeChoice), Model: decisions.DefaultModel,
			SwarmID: snap.SwarmID, TaskName: "unclaimed_task", RunID: "replay", NodeID: "unclaimed_task",
			PredictedLabel: "none", CreatedAt: baseT.Add(2 * time.Second),
		},
		{
			DecisionID: "replay-nl-active-prune", Hook: decisions.HookBranchPrune, QuestionID: "disposition",
			QuestionType: string(decisions.QuestionTypeChoice), Model: decisions.DefaultModel,
			SwarmID: snap.SwarmID, TaskName: "active_task", RunID: "replay", NodeID: "active_task",
			PredictedLabel: "keep", CreatedAt: baseT.Add(3 * time.Second),
		},
		{
			DecisionID: "replay-nl-cost-empty-task", Hook: decisions.HookCostRouter, QuestionID: "cost_tier",
			QuestionType: string(decisions.QuestionTypeChoice), Model: decisions.DefaultModel,
			SwarmID: snap.SwarmID, TaskName: "", RunID: "replay", NodeID: "",
			PredictedLabel: "standard", CreatedAt: baseT.Add(4 * time.Second),
		},
		{
			DecisionID: "replay-nl-overflow-07", Hook: decisions.HookCostRouter, QuestionID: "cost_tier",
			QuestionType: string(decisions.QuestionTypeChoice), Model: decisions.DefaultModel,
			SwarmID: snap.SwarmID, TaskName: "done_07", RunID: "replay", NodeID: "done_07",
			PredictedLabel: "standard", CreatedAt: baseT.Add(5 * time.Second),
		},
		{
			DecisionID: "replay-nl-colliding-node", Hook: decisions.HookCostRouter, QuestionID: "cost_tier",
			QuestionType: string(decisions.QuestionTypeChoice), Model: decisions.DefaultModel,
			SwarmID: snap.SwarmID, TaskName: "done_07", RunID: "replay", NodeID: "done_01",
			PredictedLabel: "standard", CreatedAt: baseT.Add(5*time.Second + 500*time.Millisecond),
		},
		{
			DecisionID: "replay-nl-plan-lint", Hook: decisions.HookPlanLint, QuestionID: "plan_sound",
			QuestionType: string(decisions.QuestionTypeNoul), Model: decisions.DefaultModel,
			SwarmID: snap.SwarmID, TaskName: "", RunID: "replay", NodeID: "",
			PredictedLabel: "true", CreatedAt: baseT.Add(6 * time.Second),
		},
		{
			DecisionID: "replay-nl-child-prune", Hook: decisions.HookBranchPrune, QuestionID: "disposition",
			QuestionType: string(decisions.QuestionTypeChoice), Model: decisions.DefaultModel,
			SwarmID: childSnap.SwarmID, TaskName: "", RunID: "replay", NodeID: "",
			PredictedLabel: "escalate", CreatedAt: baseT.Add(7 * time.Second),
		},
	}
	for _, o := range obsList {
		if err := store.RecordObservation(ctx, o); err != nil {
			t.Fatalf("RecordObservation %s: %v", o.DecisionID, err)
		}
	}

	if _, err := ReplayHistoricalSwarms(ctx, swarmsDir, runner, ReplayOptions{
		Experiments:  []string{decisions.HookCostRouter},
		MaxDecisions: 1,
	}); err != nil {
		t.Fatalf("ReplayHistoricalSwarms: %v", err)
	}

	joined, err := store.ListJoinedEvaluations(ctx, decisions.ScorecardFilter{})
	if err != nil {
		t.Fatalf("ListJoinedEvaluations: %v", err)
	}
	byID := make(map[string]decisions.JoinedEvaluation, len(joined))
	for _, ev := range joined {
		byID[ev.Observation.DecisionID] = ev
	}

	if ev := byID["replay-nl-done-01"]; ev.Outcome == nil || ev.Outcome.ActualLabel != "trivial" {
		t.Fatalf("expected done_01 backfilled to trivial, got %+v", ev.Outcome)
	}
	if ev := byID["replay-nl-plan-lint"]; ev.Outcome == nil || ev.Outcome.ActualBool == nil {
		t.Fatalf("expected swarm-level plan_lint backfilled, got %+v", ev.Outcome)
	}
	if ev := byID["replay-nl-child-prune"]; ev.Outcome == nil || ev.Outcome.ActualLabel != "escalate" {
		t.Fatalf("expected child-swarm branch_prune (keep_partial=true) backfilled to escalate, got %+v", ev.Outcome)
	}

	for _, id := range []string{
		"replay-nl-active-cost",
		"replay-nl-unclaimed-reflex",
		"replay-nl-active-prune",
		"replay-nl-cost-empty-task",
		"replay-nl-overflow-07",
		"replay-nl-colliding-node",
	} {
		if ev := byID[id]; ev.Outcome != nil {
			t.Fatalf("observation %s must NOT be cross-labeled with another task's outcome, got %+v", id, ev.Outcome)
		}
	}
}

func TestJevReplay_BranchPruneLiveParity(t *testing.T) {
	swarmsDir := t.TempDir()
	baseT := time.Date(2026, 12, 15, 7, 20, 0, 0, time.UTC)

	// 1) swarm_pruned with keep_partial="true" must override meta["disposition"] and PruneDisposition -> "escalate".
	writeReplayTestFlatSwarm(t, swarmsDir, "swm-kp-true", &swarm.SwarmSnapshot{
		SwarmID:          "swm-kp-true",
		Title:            "Keep Partial Override",
		GoalPurpose:      "Verify keep_partial=true parity",
		Status:           swarm.SwarmStatusPruned,
		PruneDisposition: swarm.PruneDispositionTournamentEliminated,
		CreatedAt:        baseT,
		UpdatedAt:        baseT.Add(time.Minute),
		Lineage:          &swarm.SwarmLineage{ParentSwarmID: "swm-root", Depth: 1},
		TaskOrder:        []string{"stream_t"},
		Tasks: map[string]*swarm.TaskRecord{
			"stream_t": {Name: "stream_t", Status: swarm.TaskStatusIncomplete, StreamingChunks: 2, Generation: 1},
		},
	}, []swarm.BoardEntry{
		{
			Seq: 1, Kind: swarm.BoardKindSystem, Action: "swarm_pruned", Author: swarm.RoleCoordinator,
			Text:      "Child swarm swm-kp-true pruned (lost race, keep_partial=true)",
			Meta:      map[string]string{"reason": "lost race", "keep_partial": "true", "disposition": swarm.PruneDispositionTournamentEliminated},
			Timestamp: baseT.Add(30 * time.Second),
		},
	}, nil)

	// 2) swarm_pruned with keep_partial="false" in text must NOT false-positive as "escalate".
	writeReplayTestFlatSwarm(t, swarmsDir, "swm-kp-false", &swarm.SwarmSnapshot{
		SwarmID:     "swm-kp-false",
		Title:       "Keep Partial False",
		GoalPurpose: "Verify keep_partial=false text does not trigger escalate",
		Status:      swarm.SwarmStatusPruned,
		CreatedAt:   baseT,
		UpdatedAt:   baseT.Add(time.Minute),
		Lineage:     &swarm.SwarmLineage{ParentSwarmID: "swm-root", Depth: 1},
	}, []swarm.BoardEntry{
		{
			Seq: 1, Kind: swarm.BoardKindSystem, Action: "swarm_pruned", Author: swarm.RoleCoordinator,
			Text:      "Child swarm swm-kp-false pruned (idle_ttl_expired, keep_partial=false)",
			Meta:      map[string]string{"reason": "idle_ttl_expired", "keep_partial": "false"},
			Timestamp: baseT.Add(30 * time.Second),
		},
	}, nil)

	// 3) Snapshot-only tournament_eliminated disposition maps to "prune_lost".
	writeReplayTestFlatSwarm(t, swarmsDir, "swm-tourn-elim", &swarm.SwarmSnapshot{
		SwarmID:          "swm-tourn-elim",
		Title:            "Tournament Eliminated",
		GoalPurpose:      "Verify tournament_eliminated disposition maps to prune_lost",
		Status:           swarm.SwarmStatusPruned,
		PruneDisposition: swarm.PruneDispositionTournamentEliminated,
		CreatedAt:        baseT,
		UpdatedAt:        baseT.Add(time.Minute),
		Lineage:          &swarm.SwarmLineage{ParentSwarmID: "swm-root", Depth: 1},
	}, nil, nil)

	res, err := ReplayHistoricalSwarms(context.Background(), swarmsDir, nil, ReplayOptions{
		Experiments: []string{decisions.HookBranchPrune},
		DryRun:      true,
	})
	if err != nil {
		t.Fatalf("ReplayHistoricalSwarms DryRun: %v", err)
	}
	if res.HookCounts[decisions.HookBranchPrune] != 4 {
		t.Fatalf("expected 4 branch_prune cases, got %+v", res.HookCounts)
	}

	loaded, skipped, err := scanPersistedSwarmsForReplay(context.Background(), swarmsDir)
	if err != nil || skipped != 0 {
		t.Fatalf("scanPersistedSwarmsForReplay err=%v skipped=%d", err, skipped)
	}
	gotByNode := make(map[string]string)
	for _, sw := range loaded {
		for _, rc := range extractBranchPruneReplayCases(sw) {
			gotByNode[rc.NodeID] = rc.ActualLabel
		}
	}
	wantByNode := map[string]string{
		"swm-kp-true":    "escalate",
		"stream_t":       "escalate",
		"swm-kp-false":   "prune_stalled",
		"swm-tourn-elim": "prune_lost",
	}
	for k, want := range wantByNode {
		if gotByNode[k] != want {
			t.Fatalf("node %s actual=%q, want %q (all=%+v)", k, gotByNode[k], want, gotByNode)
		}
	}
}
