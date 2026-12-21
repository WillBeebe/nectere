package views

import (
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestComputeDAGTopology_ShapesAndEdges(t *testing.T) {
	// 1. Nil snapshot & empty board.
	empty := ComputeDAGTopology(nil, nil)
	if empty.DAGDepth != 0 || empty.MaxPathEdges != 0 || empty.FinalNodes != 0 || len(empty.LayerWidths) != 0 {
		t.Fatalf("unexpected empty topology: %+v", empty)
	}
	if empty.HasCycle || empty.SurgeryCounts == nil {
		t.Fatalf("expected non-cyclic empty topology with initialized SurgeryCounts: %+v", empty)
	}

	// 2. Empty Tasks map in non-nil snapshot.
	emptySnap := ComputeDAGTopology(&SwarmSnapshot{SwarmID: "swm-empty", Tasks: map[string]*TaskRecord{}}, nil)
	if emptySnap.DAGDepth != 0 || emptySnap.FinalNodes != 0 {
		t.Fatalf("unexpected empty snapshot topology: %+v", emptySnap)
	}

	// 3. Asymmetric diamond DAG covering PendingDeps, TaskID-only & duplicate PinnedDeps,
	//    sanitized task-name fallback, GateDeps dedup, ContextRefs dedup (task/bb/note),
	//    TaskOrder + extra map keys + nil map entries.
	snap := &SwarmSnapshot{
		SwarmID:   "swm-diamond",
		Status:    model.SwarmStatusCompleted,
		TaskOrder: []string{"Root Task", "left", "missing_in_map", "right"},
		Tasks: map[string]*TaskRecord{
			"Root Task": {Name: "Root Task", TaskID: "id-root", Status: TaskStatusAccepted},
			"left": {
				Name: "left", TaskID: "id-left", Status: TaskStatusAccepted,
				// Resolves via model.SanitizeName("Root-Task") == model.SanitizeName("Root Task").
				PendingDeps: []model.PendingTaskDep{{TaskName: "Root-Task", Outcome: nex.TaskAccepted, Slot: "output"}},
				GateDeps:    []model.TaskGateDepSpec{{GateID: "g_arch", RequiredPhase: nex.AccordPhaseDecided}, {GateID: " "}},
			},
			"right": {
				Name: "right", TaskID: "id-right", Status: TaskStatusAccepted,
				PinnedDeps: []nex.TaskDependency{{Input: "upstream_ctx", TaskID: "id-root", Slot: "output"}},
				ContextRefs: []model.ContextRef{
					{TaskName: "left", Slot: "output"},
					{BlackboardID: "bb-1-abcd"},
					{Note: "design note"},
					{Note: "design note"}, // duplicate note deduped
					{},                    // blank ignored
				},
			},
			"mid": {
				Name: "mid", TaskID: "id-mid", Status: TaskStatusAccepted,
				PendingDeps: []model.PendingTaskDep{{TaskName: "left", OnSkip: "continue"}},
				GateDeps:    []model.TaskGateDepSpec{{GateID: "g_arch"}, {GateID: "g_arch"}},
			},
			"sink": {
				// Intentionally omit Name to verify map-key fallback.
				TaskID: "id-sink", Status: TaskStatusAccepted,
				PendingDeps: []model.PendingTaskDep{
					{TaskName: "mid", Outcome: nex.TaskAccepted},
					{Input: "right", Outcome: nex.TaskAccepted},
					{TaskName: "unknown_external_task"},
				},
				PinnedDeps:  []nex.TaskDependency{{TaskID: "id-mid", Input: "mid"}},
				ContextRefs: []model.ContextRef{{TaskName: "Root Task", Slot: "summary"}, {TaskName: "Root Task", Slot: "summary"}},
			},
			"nil_entry": nil,
		},
	}

	topo := ComputeDAGTopology(snap, nil)
	if topo.FinalNodes != 5 || topo.InitialNodes != 5 {
		t.Fatalf("nodes = (initial=%d, final=%d), want (5, 5)", topo.InitialNodes, topo.FinalNodes)
	}
	if topo.DAGEdges != 5 || topo.GateDepEdges != 2 || topo.ContextRefEdges != 4 {
		t.Fatalf("edges = (dag=%d, gate=%d, ctx=%d), want (5, 2, 4)", topo.DAGEdges, topo.GateDepEdges, topo.ContextRefEdges)
	}
	if topo.DAGDepth != 4 || topo.MaxPathEdges != 3 || topo.MaxWidth != 2 {
		t.Fatalf("shape = (depth=%d, maxPath=%d, maxWidth=%d), want (4, 3, 2)", topo.DAGDepth, topo.MaxPathEdges, topo.MaxWidth)
	}
	if !slices.Equal(topo.LayerWidths, []int{1, 2, 1, 1}) {
		t.Fatalf("LayerWidths = %v, want [1 2 1 1]", topo.LayerWidths)
	}
	if topo.RootCount != 1 || topo.LeafCount != 1 || topo.MaxInDegree != 2 || topo.MaxOutDegree != 2 || topo.HasCycle {
		t.Fatalf("degrees/cycle unexpected: %+v", topo)
	}

	// 4. Isolated multi-root graph (width=3, depth=1, max_path_edges=0).
	flat := ComputeDAGTopology(&SwarmSnapshot{
		SwarmID: "swm-flat",
		Tasks: map[string]*TaskRecord{
			"a": {Name: "a", Status: TaskStatusAccepted},
			"b": {Name: "b", Status: TaskStatusAccepted},
			"c": {Name: "c", Status: TaskStatusAccepted},
		},
	}, nil)
	if flat.DAGDepth != 1 || flat.MaxPathEdges != 0 || flat.MaxWidth != 3 || flat.RootCount != 3 || flat.LeafCount != 3 || flat.DAGEdges != 0 || !slices.Equal(flat.LayerWidths, []int{3}) {
		t.Fatalf("unexpected flat topology: %+v", flat)
	}

	// 5. Partial acyclic prefix + 2-node cycle, and 1-node self-loop.
	cyclic := ComputeDAGTopology(&SwarmSnapshot{
		SwarmID: "swm-cycle",
		Tasks: map[string]*TaskRecord{
			"p0": {Name: "p0"},
			"p1": {Name: "p1", PendingDeps: []model.PendingTaskDep{{TaskName: "p0"}}},
			"c1": {Name: "c1", PendingDeps: []model.PendingTaskDep{{TaskName: "c2"}}},
			"c2": {Name: "c2", PendingDeps: []model.PendingTaskDep{{TaskName: "c1"}}},
		},
	}, nil)
	if !cyclic.HasCycle || cyclic.DAGEdges != 3 || cyclic.DAGDepth != 2 || !slices.Equal(cyclic.LayerWidths, []int{1, 1}) {
		t.Fatalf("unexpected cyclic topology: %+v", cyclic)
	}

	selfLoop := ComputeDAGTopology(&SwarmSnapshot{
		SwarmID: "swm-self",
		Tasks: map[string]*TaskRecord{
			"s1": {Name: "s1", PendingDeps: []model.PendingTaskDep{{TaskName: "s1"}}},
		},
	}, nil)
	if !selfLoop.HasCycle || selfLoop.DAGDepth != 0 || selfLoop.RootCount != 0 {
		t.Fatalf("unexpected self-loop topology: %+v", selfLoop)
	}
}

func TestComputeDAGTopology_MidFlightMutationsAndBoardOnlyFallback(t *testing.T) {
	snap := &SwarmSnapshot{
		SwarmID:   "swm-mut",
		Status:    model.SwarmStatusCompleted,
		TaskOrder: []string{"t1", "t2", "t3", "t4", "t2a", "t2b", "t5", "t6", "t7", "t_act"},
		Tasks: map[string]*TaskRecord{
			"t1":    {Name: "t1", Status: TaskStatusAccepted},
			"t2":    {Name: "t2", Status: TaskStatusSuperseded, SupersededBy: []string{"t2a", "t2b"}, PendingDeps: []model.PendingTaskDep{{TaskName: "t1"}}},
			"t3":    {Name: "t3", Status: TaskStatusSkipped, PendingDeps: []model.PendingTaskDep{{TaskName: "t1"}}},
			"t4":    {Name: "t4", Status: TaskStatusBypassed, BypassedByTask: "t3", PendingDeps: []model.PendingTaskDep{{TaskName: "t3"}}},
			"t2a":   {Name: "t2a", Status: TaskStatusAccepted, SupersededFrom: "t2", PendingDeps: []model.PendingTaskDep{{TaskName: "t1"}}},
			"t2b":   {Name: "t2b", Status: TaskStatusCancelled, SupersededFrom: "t2", PendingDeps: []model.PendingTaskDep{{TaskName: "t1"}}},
			"t5":    {Name: "t5", Status: TaskStatusAccepted, PendingDeps: []model.PendingTaskDep{{TaskName: "t2a"}}},
			"t6":    {Name: "t6", Status: TaskStatusAccepted, PendingDeps: []model.PendingTaskDep{{TaskName: "t5"}}},
			"t7":    {Name: "t7", Status: TaskStatusAccepted, PendingDeps: []model.PendingTaskDep{{TaskName: "t5"}}},
			"t_act": {Name: "t_act", Status: TaskStatusAccepted, PendingDeps: []model.PendingTaskDep{{TaskName: "t1"}}},
		},
		Members: map[string]*model.MemberRecord{
			"lead":     {Name: "lead", Role: model.RoleCoordinator},
			"worker-1": {Name: "worker-1", Role: model.RoleWorker},
		},
	}

	// Out-of-order board entries verify stable Seq sorting without mutating input.
	board := []model.BoardEntry{
		{Seq: 180, Kind: model.BoardKindChat, Action: "post", Author: "lead", Text: "post-settle retrospective (excluded)"},
		{Seq: 1, Kind: model.BoardKindCommitment, Action: "goal_created", Author: "lead"},
		{Seq: 2, Kind: model.BoardKindChat, Action: "post", Author: "lead", Text: "pre-claim kickoff (excluded)"},
		{Seq: 3, Kind: model.BoardKindCommitment, Action: "tasks_batch_created", Author: "lead", Head: "h1", Text: "Batch declared 4 tasks"},
		{Seq: 4, Kind: model.BoardKindCommitment, Action: "task_claimed", Author: "lead", TaskName: "t1"},
		{Seq: 5, Kind: model.BoardKindChat, Action: "post", Author: "worker-1", Text: "worker chatter (excluded)"},
		{Seq: 6, Kind: model.BoardKindSystem, Action: "model_cascaded", Author: "lead", Text: "system non-pause (excluded)"},
		{Seq: 7, Kind: model.BoardKindChat, Action: "", Author: "lead", Text: "chat with empty action (counted)"},
		{Seq: 8, Kind: model.BoardKindCommitment, Action: "task_split", Author: "lead", TaskName: "t2", Head: "h2"},
		{Seq: 9, Kind: model.BoardKindCommitment, Action: "task_created", Author: "lead", TaskName: "t5", Head: "h3"},
		{Seq: 10, Kind: model.BoardKindCommitment, Action: "tasks_batch_created", Author: "lead", Head: "h4", Meta: map[string]string{"count": "2"}},
		{Seq: 11, Kind: model.BoardKindCommitment, Action: "task_updated", Author: "lead", TaskName: "t6", Head: "h4", Meta: map[string]string{"spec_revision": "0"}},
		{Seq: 12, Kind: model.BoardKindCommitment, Action: "task_updated", Author: "lead", TaskName: "t6", Meta: map[string]string{"spec_revision": "0"}},
		{Seq: 13, Kind: model.BoardKindCommitment, Action: "task_updated", Author: "lead", TaskName: "t6", Head: "h5", Meta: map[string]string{"spec_revision": "1"}},
		{Seq: 14, Kind: model.BoardKindCommitment, Action: "accord_binding_actuated", Author: "lead", TaskName: "t_disp", Head: "h_disp", Meta: map[string]string{"binding_kind": string(nex.BindingDisposition)}},
		{Seq: 15, Kind: model.BoardKindCommitment, Action: "accord_binding_actuated", Author: "lead", TaskName: "t_act", Head: "h6", Meta: map[string]string{"binding_kind": "task_spec", "created_task": "t_act"}},
		{Seq: 16, Kind: model.BoardKindCommitment, Action: "task_rewired", Author: "lead", TaskName: "t7", Head: "h7"},
		{Seq: 17, Kind: model.BoardKindCommitment, Action: "task_skipped", Author: "lead", TaskName: "t3", Meta: map[string]string{"bypassed": "t4"}},
		{Seq: 18, Kind: model.BoardKindCommitment, Action: "task_cancelled", Author: "lead", TaskName: "t2b"},
		{Seq: 19, Kind: model.BoardKindCommitment, Action: "task_held", Author: "lead", TaskName: "t7"},
		{Seq: 20, Kind: model.BoardKindCommitment, Action: "task_resumed", Author: "lead", TaskName: "t7"},
		{Seq: 21, Kind: model.BoardKindSystem, Action: "swarm_paused", Author: "lead"},
		{Seq: 22, Kind: model.BoardKindSystem, Action: "swarm_resumed", Author: "lead"},
		{Seq: 170, Kind: model.BoardKindSystem, Action: "swarm_completed", Author: "lead"},
	}

	origFirstSeq := board[0].Seq
	topo := ComputeDAGTopology(snap, board)
	if board[0].Seq != origFirstSeq {
		t.Fatalf("ComputeDAGTopology mutated input board slice: got seq %d want %d", board[0].Seq, origFirstSeq)
	}
	if topo.InitialNodes != 4 || topo.FinalNodes != 10 {
		t.Fatalf("nodes = (initial=%d, final=%d), want (4, 10)", topo.InitialNodes, topo.FinalNodes)
	}
	// Added mid-flight: 2 (split via parent SupersededBy) + 1 (t5) + 2 (batch) + 1 (t_act) = 6; disposition binding ignored.
	if topo.NodesAddedMidFlight != 6 || topo.NodesRemovedMidFlight != 4 {
		t.Fatalf("mid-flight = (added=%d, removed=%d), want (6, 4)", topo.NodesAddedMidFlight, topo.NodesRemovedMidFlight)
	}
	// Waves: h1, h2, h3, h4 (seq 11 deduped, seq 12 headless spec_revision=0 skipped), h5, h6 (h_disp ignored), h7 = 7.
	if topo.PlanRevisionWaves != 7 {
		t.Fatalf("PlanRevisionWaves = %d, want 7", topo.PlanRevisionWaves)
	}
	// Surgery: split(1) + updated(3) + rewired(1) + skipped(1) + cancelled(1) + held(1) + resumed(1) + swarm_paused(1) + swarm_resumed(1) = 11.
	if topo.TotalSurgeryActions != 11 {
		t.Fatalf("TotalSurgeryActions = %d, want 11 (counts=%+v)", topo.TotalSurgeryActions, topo.SurgeryCounts)
	}
	// Coordinator mid-run: seq 7 (chat empty action) + 8..13 (6) + 16..22 (7) = 14.
	if topo.CoordinatorMidRunActions != 14 {
		t.Fatalf("CoordinatorMidRunActions = %d, want 14", topo.CoordinatorMidRunActions)
	}
	if topo.MutationScore != 11+6+4 {
		t.Fatalf("MutationScore = %d, want 21", topo.MutationScore)
	}

	// Board-only fallback when snapshot is nil tracks pre-claim creates and removed tasks from board entries.
	boardOnly := ComputeDAGTopology(nil, []model.BoardEntry{
		{Seq: 1, Action: "tasks_batch_created", Meta: map[string]string{"count": "3"}},
		{Seq: 2, Action: "task_claimed", TaskName: "a"},
		{Seq: 3, Action: "task_split", TaskName: "b", Meta: map[string]string{"superseded_by": "b1,b2"}},
		{Seq: 4, Action: "task_skipped", TaskName: "c", Meta: map[string]string{"bypassed": "d"}},
		{Seq: 5, Action: "task_cancelled", TaskName: "b2"},
	})
	if boardOnly.InitialNodes != 3 || boardOnly.NodesAddedMidFlight != 2 || boardOnly.NodesRemovedMidFlight != 4 {
		t.Fatalf("boardOnly topology unexpected: %+v", boardOnly)
	}
	if boardOnly.RemovedStatusCounts[TaskStatusSuperseded] != 1 ||
		boardOnly.RemovedStatusCounts[TaskStatusSkipped] != 1 ||
		boardOnly.RemovedStatusCounts[TaskStatusBypassed] != 1 ||
		boardOnly.RemovedStatusCounts[TaskStatusCancelled] != 1 {
		t.Fatalf("boardOnly RemovedStatusCounts unexpected: %+v", boardOnly.RemovedStatusCounts)
	}
}

func TestBuildSwarmGraphRecord_SanitizerAndPrunedWallClock(t *testing.T) {
	now := time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)
	prunedAt := now.Add(42 * time.Second)

	snap := &SwarmSnapshot{
		SwarmID:   "swm-rec-1",
		Status:    model.SwarmStatusPruned,
		CreatedAt: now,
		UpdatedAt: now.Add(10 * time.Second),
		PrunedAt:  &prunedAt,
		Lineage:   &model.SwarmLineage{Depth: 2, ParentSwarmID: "swm-parent"},
		Members:   map[string]*model.MemberRecord{"coordinator": {Name: "coordinator", Role: model.RoleCoordinator}},
		Accords:   map[string]*model.AccordRecord{"g1": {GateID: "g1"}},
		Tasks: map[string]*TaskRecord{
			"a": {Name: "a", Status: " "},
			"b": {Name: "b", Status: TaskStatusAccepted},
		},
	}
	board := []model.BoardEntry{
		{Seq: 1, Kind: "chat", Action: "bad token/with slash"},
		{Seq: 2, Kind: "   ", Action: "task_claimed"},
	}
	bb := []model.BlackboardEntry{{SwarmID: "swm-rec-1", Seq: 1, ID: "bb-1"}}

	customSanitize := func(raw string) string {
		s := strings.TrimSpace(raw)
		if s == "" || strings.ContainsAny(s, " /") {
			return "other"
		}
		return s
	}

	rec := BuildSwarmGraphRecord(snap, board, bb, customSanitize)
	if rec.SwarmID != "swm-rec-1" || rec.Status != model.SwarmStatusPruned {
		t.Fatalf("record identity/status unexpected: %+v", rec)
	}
	if rec.LineageDepth != 2 || rec.ParentSwarmID != "swm-parent" || rec.WallClockMs != 42000 {
		t.Fatalf("record lineage/wallclock unexpected: %+v", rec)
	}
	if rec.MemberCount != 1 || rec.AccordCount != 1 || rec.BoardEntryCount != 2 || rec.BlackboardCount != 1 {
		t.Fatalf("record counts unexpected: %+v", rec)
	}
	if rec.TaskStatusCounts["other"] != 1 || rec.TaskStatusCounts[TaskStatusAccepted] != 1 {
		t.Fatalf("TaskStatusCounts unexpected: %+v", rec.TaskStatusCounts)
	}
	if rec.BoardKindCounts["chat"] != 1 || len(rec.BoardKindCounts) != 1 {
		t.Fatalf("BoardKindCounts unexpected: %+v", rec.BoardKindCounts)
	}
	if rec.BoardActionCounts["other"] != 1 || rec.BoardActionCounts["task_claimed"] != 1 {
		t.Fatalf("BoardActionCounts unexpected: %+v", rec.BoardActionCounts)
	}

	// Nil sanitizer falls back cleanly to TrimSpace / "other" for empty tokens.
	recDefault := BuildSwarmGraphRecord(snap, board, bb, nil)
	if recDefault.TaskStatusCounts["other"] != 1 || recDefault.BoardActionCounts["bad token/with slash"] != 1 {
		t.Fatalf("nil sanitizer fallback unexpected: %+v", recDefault)
	}
}

func TestAggregateGraphMetrics_PercentilesTopKAndCloneIsolation(t *testing.T) {
	// Empty input initializes all maps/slices cleanly.
	empty := AggregateGraphMetrics(nil, nil)
	if empty.SwarmCount != 0 || empty.DepthHistogram == nil || empty.BoardActionCounts == nil || empty.TopLargest == nil {
		t.Fatalf("unexpected empty leaderboard: %+v", empty)
	}

	// Percentiles accuracy across [1..100].
	recs := make([]SwarmGraphRecord, 100)
	for i := range 100 {
		recs[i] = SwarmGraphRecord{
			SwarmID:      fmt.Sprintf("swm-%03d", i+1),
			Status:       model.SwarmStatusCompleted,
			Backend:      "sqlite",
			LineageDepth: i % 2,
			TaskStatusCounts: map[string]int{
				TaskStatusAccepted: i + 1,
			},
			EffectiveStats: EffectiveTaskStats{
				TaskBuckets:    []string{"done"},
				AllTaskBuckets: map[string]string{"t1": "done"},
			},
			Topology: DAGTopology{
				InitialNodes:             i + 1,
				FinalNodes:               i + 1,
				DAGDepth:                 (i % 5) + 1,
				MaxPathEdges:             i % 5,
				LayerWidths:              []int{1, i + 1},
				SurgeryCounts:            map[string]int{"task_split": i % 2},
				TotalSurgeryActions:      i % 2,
				CoordinatorMidRunActions: i,
				MutationScore:            i % 2,
				HasCycle:                 i == 0,
			},
		}
	}

	lb := AggregateGraphMetrics(recs, nil, 5)
	if lb.SwarmCount != 100 || lb.CycleSwarmCount != 1 || lb.MutatedSwarmCount != 50 {
		t.Fatalf("aggregate counts unexpected: swarm=%d cycle=%d mutated=%d", lb.SwarmCount, lb.CycleSwarmCount, lb.MutatedSwarmCount)
	}
	p := lb.Percentiles.FinalNodes
	if p.Count != 100 || p.Min != 1 || p.P50 != 50 || p.P90 != 90 || p.P95 != 95 || p.Max != 100 || p.Sum != 5050 || math.Abs(p.Mean-50.5) > 1e-9 {
		t.Fatalf("unexpected FinalNodes percentiles: %+v", p)
	}
	if len(lb.TopLargest) != 5 || lb.TopLargest[0].SwarmID != "swm-100" || lb.TopLargest[4].SwarmID != "swm-096" {
		t.Fatalf("unexpected TopLargest: %+v", lb.TopLargest)
	}
	if lb.DepthHistogram[5] != 20 || lb.LineageDepthHistogram[0] != 50 || lb.LineageDepthHistogram[1] != 50 {
		t.Fatalf("unexpected histograms: depth=%+v lineage=%+v", lb.DepthHistogram, lb.LineageDepthHistogram)
	}
	if lb.SwarmStatusCounts[model.SwarmStatusCompleted] != 100 || lb.BackendCounts["sqlite"] != 100 {
		t.Fatalf("unexpected status/backend counts: status=%+v backend=%+v", lb.SwarmStatusCounts, lb.BackendCounts)
	}

	// Mutating returned leaderboard records must not alias input records.
	lb.TopLargest[0].TaskStatusCounts[TaskStatusAccepted] = -1
	lb.TopLargest[0].Topology.LayerWidths[0] = 999
	lb.TopLargest[0].Topology.SurgeryCounts["task_split"] = 999
	lb.TopLargest[0].EffectiveStats.TaskBuckets[0] = "mutated"
	lb.TopLargest[0].EffectiveStats.AllTaskBuckets["t1"] = "mutated"
	if recs[99].TaskStatusCounts[TaskStatusAccepted] != 100 ||
		recs[99].Topology.LayerWidths[0] != 1 ||
		recs[99].Topology.SurgeryCounts["task_split"] != 1 ||
		recs[99].EffectiveStats.TaskBuckets[0] != "done" ||
		recs[99].EffectiveStats.AllTaskBuckets["t1"] != "done" {
		t.Fatalf("leaderboard record aliased caller input: %+v", recs[99])
	}

	// Explicit topN=0 returns empty top lists while still aggregating totals.
	lbZero := AggregateGraphMetrics(recs[:3], nil, 0)
	if len(lbZero.TopLargest) != 0 || len(lbZero.TopDeepest) != 0 || len(lbZero.TopMostMutated) != 0 || lbZero.TotalFinalNodes != 6 {
		t.Fatalf("topN=0 behavior unexpected: %+v", lbZero)
	}

	// JSON round-trip check.
	encoded, err := json.Marshal(lb)
	if err != nil {
		t.Fatalf("marshal leaderboard: %v", err)
	}
	var decoded GraphMetricsLeaderboard
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshal leaderboard: %v", err)
	}
	if decoded.SwarmCount != lb.SwarmCount || decoded.TotalFinalNodes != lb.TotalFinalNodes {
		t.Fatalf("JSON round-trip mismatch: got (%d, %d) want (%d, %d)", decoded.SwarmCount, decoded.TotalFinalNodes, lb.SwarmCount, lb.TotalFinalNodes)
	}
}
