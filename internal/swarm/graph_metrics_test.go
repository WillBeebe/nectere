package swarm

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/views"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Compile-time checks verifying facade graph metric types remain exact aliases of views types.
var (
	_ *DAGTopology             = (*views.DAGTopology)(nil)
	_ *SwarmGraphRecord        = (*views.SwarmGraphRecord)(nil)
	_ *IntPercentiles          = (*views.IntPercentiles)(nil)
	_ *GraphMetricsPercentiles = (*views.GraphMetricsPercentiles)(nil)
	_ *SwarmScanError          = (*views.SwarmScanError)(nil)
	_ *GraphMetricsLeaderboard = (*views.GraphMetricsLeaderboard)(nil)
)

func TestGraphMetrics_NoModerncSQLiteImport(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "graph_metrics.go", nil, parser.ImportsOnly)
	noErr(t, err, "parse graph_metrics.go imports")
	for _, imp := range f.Imports {
		path := strings.Trim(imp.Path.Value, `"`)
		if strings.Contains(path, "modernc.org/sqlite") {
			t.Fatalf("graph_metrics.go must NOT import %q (preserve 0 B SQLite in auxiliary binaries)", path)
		}
	}
	foundDatabaseSQL := false
	for _, imp := range f.Imports {
		if strings.Trim(imp.Path.Value, `"`) == "database/sql" {
			foundDatabaseSQL = true
			break
		}
	}
	wantTrue(t, foundDatabaseSQL, "expected graph_metrics.go to import database/sql")
}

func TestGraphMetrics_ComputeDAGTopology_ShapesAndEdges(t *testing.T) {
	// 1. Nil snapshot & empty board.
	empty := ComputeDAGTopology(nil, nil)
	wantEq(t, empty.DAGDepth, 0, "empty DAGDepth")
	wantEq(t, empty.MaxPathEdges, 0, "empty MaxPathEdges")
	wantEq(t, empty.FinalNodes, 0, "empty FinalNodes")
	wantEq(t, len(empty.LayerWidths), 0, "empty LayerWidths")
	wantTrue(t, !empty.HasCycle && empty.SurgeryCounts != nil, "empty HasCycle/SurgeryCounts")

	// 2. Empty Tasks map in non-nil snapshot.
	emptySnap := ComputeDAGTopology(&SwarmSnapshot{SwarmID: "swm-empty", Tasks: map[string]*TaskRecord{}}, nil)
	wantEq(t, emptySnap.DAGDepth, 0, "emptySnap DAGDepth")
	wantEq(t, emptySnap.FinalNodes, 0, "emptySnap FinalNodes")

	// 3. Asymmetric diamond DAG with PendingDeps, deduplicated PinnedDeps, TaskID-only PinnedDeps,
	//    GateDeps, ContextRefs, and OnSkip="continue".
	//    root -> left -> mid -> sink
	//    root -> right -> sink
	//    Layer 0: [root] (1)
	//    Layer 1: [left, right] (2)
	//    Layer 2: [mid] (1)
	//    Layer 3: [sink] (1)
	snap := &SwarmSnapshot{
		SwarmID:   "swm-diamond",
		Status:    SwarmStatusCompleted,
		TaskOrder: []string{"root", "left", "right", "mid", "sink"},
		Tasks: map[string]*TaskRecord{
			"root": {Name: "root", TaskID: "id-root", Status: TaskStatusAccepted},
			"left": {
				Name: "left", TaskID: "id-left", Status: TaskStatusAccepted,
				PendingDeps: []PendingTaskDep{{TaskName: "root", Outcome: nex.TaskAccepted, Slot: "output"}},
				GateDeps:    []TaskGateDepSpec{{GateID: "g_arch", RequiredPhase: nex.AccordPhaseDecided}},
			},
			"right": {
				Name: "right", TaskID: "id-right", Status: TaskStatusAccepted,
				// PinnedDeps resolved solely via TaskID (Input is a variable name, not a task name).
				PinnedDeps:  []nex.TaskDependency{{Input: "upstream_ctx", TaskID: "id-root", Slot: "output"}},
				ContextRefs: []ContextRef{{TaskName: "left", Slot: "output"}, {BlackboardID: "bb-1-abcd"}},
			},
			"mid": {
				Name: "mid", TaskID: "id-mid", Status: TaskStatusAccepted,
				PendingDeps: []PendingTaskDep{{TaskName: "left", OnSkip: "continue"}},
				GateDeps:    []TaskGateDepSpec{{GateID: "g_arch"}, {GateID: "g_arch"}}, // duplicate gate deduped
			},
			"sink": {
				// Intentionally omit Name to test map-key fallback.
				TaskID: "id-sink", Status: TaskStatusAccepted,
				PendingDeps: []PendingTaskDep{
					{TaskName: "mid", Outcome: nex.TaskAccepted},
					{TaskName: "right", Outcome: nex.TaskAccepted},
					{TaskName: "unknown_external_task"}, // ignored cleanly in intra-graph Kahn
				},
				// Duplicate edge to mid via PinnedDeps must NOT double count DAGEdges.
				PinnedDeps:  []nex.TaskDependency{{TaskID: "id-mid", Input: "mid"}},
				ContextRefs: []ContextRef{{TaskName: "root", Slot: "summary"}, {TaskName: "root", Slot: "summary"}}, // duplicate deduped
			},
		},
	}
	topo := ComputeDAGTopology(snap, nil)
	wantEq(t, topo.FinalNodes, 5, "FinalNodes")
	wantEq(t, topo.InitialNodes, 5, "InitialNodes")
	wantEq(t, topo.DAGEdges, 5, "DAGEdges (root->left, root->right, left->mid, mid->sink, right->sink)")
	wantEq(t, topo.GateDepEdges, 2, "GateDepEdges (left->g_arch, mid->g_arch)")
	wantEq(t, topo.ContextRefEdges, 3, "ContextRefEdges (2 on right + 1 unique on sink)")
	wantEq(t, topo.DAGDepth, 4, "DAGDepth")
	wantEq(t, topo.MaxPathEdges, 3, "MaxPathEdges")
	wantEq(t, topo.MaxWidth, 2, "MaxWidth")
	wantTrue(t, slices.Equal(topo.LayerWidths, []int{1, 2, 1, 1}), "LayerWidths=%v want [1 2 1 1]", topo.LayerWidths)
	wantEq(t, topo.RootCount, 1, "RootCount")
	wantEq(t, topo.LeafCount, 1, "LeafCount")
	wantEq(t, topo.MaxInDegree, 2, "MaxInDegree (sink)")
	wantEq(t, topo.MaxOutDegree, 2, "MaxOutDegree (root)")
	wantTrue(t, !topo.HasCycle, "expected acyclic")

	// 4. Isolated multi-root graph (width=3, depth=1, max_path_edges=0).
	flat := ComputeDAGTopology(&SwarmSnapshot{
		SwarmID: "swm-flat",
		Tasks: map[string]*TaskRecord{
			"a": {Name: "a", Status: TaskStatusAccepted},
			"b": {Name: "b", Status: TaskStatusAccepted},
			"c": {Name: "c", Status: TaskStatusAccepted},
		},
	}, nil)
	wantEq(t, flat.DAGDepth, 1, "flat DAGDepth")
	wantEq(t, flat.MaxPathEdges, 0, "flat MaxPathEdges")
	wantEq(t, flat.MaxWidth, 3, "flat MaxWidth")
	wantEq(t, flat.RootCount, 3, "flat RootCount")
	wantEq(t, flat.LeafCount, 3, "flat LeafCount")
	wantEq(t, flat.DAGEdges, 0, "flat DAGEdges")
	wantTrue(t, slices.Equal(flat.LayerWidths, []int{3}), "flat LayerWidths=%v", flat.LayerWidths)

	// 5. Cycle detection: partial acyclic prefix + 2-node cycle + self-loop.
	cyclic := ComputeDAGTopology(&SwarmSnapshot{
		SwarmID: "swm-cycle",
		Tasks: map[string]*TaskRecord{
			"p0": {Name: "p0"},
			"p1": {Name: "p1", PendingDeps: []PendingTaskDep{{TaskName: "p0"}}},
			"c1": {Name: "c1", PendingDeps: []PendingTaskDep{{TaskName: "c2"}}},
			"c2": {Name: "c2", PendingDeps: []PendingTaskDep{{TaskName: "c1"}}},
		},
	}, nil)
	wantTrue(t, cyclic.HasCycle, "expected HasCycle=true")
	wantEq(t, cyclic.DAGEdges, 3, "cyclic DAGEdges")
	wantTrue(t, slices.Equal(cyclic.LayerWidths, []int{1, 1}), "partial acyclic LayerWidths=%v", cyclic.LayerWidths)
	wantEq(t, cyclic.DAGDepth, 2, "cyclic partial DAGDepth")

	selfLoop := ComputeDAGTopology(&SwarmSnapshot{
		SwarmID: "swm-self",
		Tasks: map[string]*TaskRecord{
			"s1": {Name: "s1", PendingDeps: []PendingTaskDep{{TaskName: "s1"}}},
		},
	}, nil)
	wantTrue(t, selfLoop.HasCycle, "expected self-loop HasCycle=true")
	wantEq(t, selfLoop.DAGDepth, 0, "self-loop DAGDepth")
	wantEq(t, selfLoop.RootCount, 0, "self-loop RootCount")
}

func TestGraphMetrics_ComputeDAGTopology_MidFlightMutationsAndCoordinatorWindow(t *testing.T) {
	snap := &SwarmSnapshot{
		SwarmID:   "swm-mut",
		Status:    SwarmStatusCompleted,
		TaskOrder: []string{"t1", "t2", "t3", "t4", "t2a", "t2b", "t5", "t6", "t7", "t_act"},
		Tasks: map[string]*TaskRecord{
			"t1":    {Name: "t1", Status: TaskStatusAccepted},
			"t2":    {Name: "t2", Status: TaskStatusSuperseded, SupersededBy: []string{"t2a", "t2b"}, PendingDeps: []PendingTaskDep{{TaskName: "t1"}}},
			"t3":    {Name: "t3", Status: TaskStatusSkipped, PendingDeps: []PendingTaskDep{{TaskName: "t1"}}},
			"t4":    {Name: "t4", Status: TaskStatusBypassed, BypassedByTask: "t3", PendingDeps: []PendingTaskDep{{TaskName: "t3"}}},
			"t2a":   {Name: "t2a", Status: TaskStatusAccepted, SupersededFrom: "t2", PendingDeps: []PendingTaskDep{{TaskName: "t1"}}},
			"t2b":   {Name: "t2b", Status: TaskStatusCancelled, SupersededFrom: "t2", PendingDeps: []PendingTaskDep{{TaskName: "t1"}}},
			"t5":    {Name: "t5", Status: TaskStatusAccepted, PendingDeps: []PendingTaskDep{{TaskName: "t2a"}}},
			"t6":    {Name: "t6", Status: TaskStatusAccepted, PendingDeps: []PendingTaskDep{{TaskName: "t5"}}},
			"t7":    {Name: "t7", Status: TaskStatusAccepted, PendingDeps: []PendingTaskDep{{TaskName: "t5"}}},
			"t_act": {Name: "t_act", Status: TaskStatusAccepted, PendingDeps: []PendingTaskDep{{TaskName: "t1"}}},
		},
		Members: map[string]*MemberRecord{
			RoleCoordinator: {Name: RoleCoordinator, Role: RoleCoordinator},
			"worker-1":      {Name: "worker-1", Role: RoleWorker},
			"ver-1":         {Name: "ver-1", Role: RoleVerifier},
		},
	}

	// Deliberately provide board entries out of Seq order to verify stable sorting without mutating input.
	board := []BoardEntry{
		{Seq: 18, Kind: BoardKindChat, Action: "post", Author: RoleCoordinator, Text: "post-settle retrospective (excluded)"},
		{Seq: 1, Kind: BoardKindCommitment, Action: "goal_created", Author: RoleCoordinator},
		{Seq: 2, Kind: BoardKindChat, Action: "post", Author: RoleCoordinator, Text: "pre-claim kickoff (excluded)"},
		{Seq: 3, Kind: BoardKindCommitment, Action: "tasks_batch_created", Author: RoleCoordinator, Head: "h1", Meta: map[string]string{"count": "4"}},
		{Seq: 4, Kind: BoardKindCommitment, Action: "task_claimed", Author: RoleCoordinator, TaskName: "t1"},
		{Seq: 5, Kind: BoardKindChat, Action: "post", Author: "worker-1", Text: "worker chatter (excluded)"},
		{Seq: 6, Kind: BoardKindCommitment, Action: "work_reported", Author: "worker-1", TaskName: "t1"},
		{Seq: 7, Kind: BoardKindCommitment, Action: "witness_reviewed", Author: "ver-1", TaskName: "t1"},
		{Seq: 8, Kind: BoardKindCommitment, Action: "task_finalized", Author: RoleCoordinator, TaskName: "t1"},
		{Seq: 9, Kind: BoardKindSystem, Action: "model_cascaded", Author: RoleCoordinator, Text: "auto cascade (excluded)"},
		{Seq: 10, Kind: BoardKindCommitment, Action: "auto_paused", Author: RoleCoordinator, Text: "circuit breaker (excluded)"},
		{Seq: 11, Kind: BoardKindChat, Action: "post", Author: RoleCoordinator, Text: "mid-run guidance (#1)"},
		{Seq: 12, Kind: BoardKindCommitment, Action: "task_split", Author: RoleCoordinator, TaskName: "t2", Head: "h2", Meta: map[string]string{"superseded_by": "t2a,t2b"}},
		{Seq: 13, Kind: BoardKindCommitment, Action: "task_created", Author: RoleCoordinator, TaskName: "t5", Head: "h3"},
		{Seq: 14, Kind: BoardKindCommitment, Action: "tasks_batch_created", Author: RoleCoordinator, Head: "h4", Meta: map[string]string{"count": "2"}},
		{Seq: 15, Kind: BoardKindCommitment, Action: "task_updated", Author: RoleCoordinator, TaskName: "t6", Head: "h4", Meta: map[string]string{"spec_revision": "0"}},
		{Seq: 16, Kind: BoardKindCommitment, Action: "task_updated", Author: RoleCoordinator, TaskName: "t6", Head: "h5", Meta: map[string]string{"spec_revision": "1"}},
		{Seq: 160, Kind: BoardKindCommitment, Action: "accord_binding_actuated", Author: RoleCoordinator, TaskName: "t_act", Head: "h6", Meta: map[string]string{"binding_kind": "task_spec", "created_task": "t_act"}},
		{Seq: 17, Kind: BoardKindSystem, Action: "swarm_completed", Author: RoleCoordinator},
	}
	// Insert a few more surgery actions between 16 and 17 cleanly.
	board = append(board,
		BoardEntry{Seq: 161, Kind: BoardKindCommitment, Action: "task_rewired", Author: RoleCoordinator, TaskName: "t7", Head: "h7"},
		BoardEntry{Seq: 162, Kind: BoardKindCommitment, Action: "task_skipped", Author: RoleCoordinator, TaskName: "t3", Meta: map[string]string{"bypassed": "t4"}},
		BoardEntry{Seq: 163, Kind: BoardKindCommitment, Action: "task_cancelled", Author: RoleCoordinator, TaskName: "t2b"},
		BoardEntry{Seq: 164, Kind: BoardKindCommitment, Action: "task_held", Author: RoleCoordinator, TaskName: "t7"},
		BoardEntry{Seq: 165, Kind: BoardKindCommitment, Action: "task_resumed", Author: RoleCoordinator, TaskName: "t7"},
		BoardEntry{Seq: 166, Kind: BoardKindCommitment, Action: "swarm_paused", Author: RoleCoordinator},
		BoardEntry{Seq: 167, Kind: BoardKindCommitment, Action: "swarm_resumed", Author: RoleCoordinator},
	)
	// Adjust swarm_completed Seq after 167 and post-settle after 180.
	board[len(board)-8].Seq = 170 // swarm_completed
	board[0].Seq = 180            // post-settle retrospective

	origFirstSeq := board[0].Seq
	topo := ComputeDAGTopology(snap, board)
	wantEq(t, board[0].Seq, origFirstSeq, "ComputeDAGTopology must not mutate input board slice")

	wantEq(t, topo.InitialNodes, 4, "InitialNodes")
	wantEq(t, topo.FinalNodes, 10, "FinalNodes")
	wantEq(t, topo.NodesAddedMidFlight, 6, "NodesAddedMidFlight (2 split + 1 create + 2 batch + 1 actuated)")
	wantEq(t, topo.NodesRemovedMidFlight, 4, "NodesRemovedMidFlight (t2 superseded + t3 skipped + t4 bypassed + t2b cancelled)")
	wantEq(t, topo.RemovedStatusCounts[TaskStatusSuperseded], 1, "superseded count")
	wantEq(t, topo.RemovedStatusCounts[TaskStatusSkipped], 1, "skipped count")
	wantEq(t, topo.RemovedStatusCounts[TaskStatusBypassed], 1, "bypassed count")
	wantEq(t, topo.RemovedStatusCounts[TaskStatusCancelled], 1, "cancelled count")
	// Waves: h1 (batch4), h2 (split), h3 (create), h4 (batch2; task_updated h4 deduped), h5 (update spec_rev=1), h6 (actuated), h7 (rewire) = 7 waves.
	wantEq(t, topo.PlanRevisionWaves, 7, "PlanRevisionWaves")

	// SurgeryCounts: split=1, updated=2, rewired=1, skipped=1, cancelled=1, held=1, resumed=1, swarm_paused=1, swarm_resumed=1 => 10.
	wantEq(t, topo.SurgeryCounts["task_split"], 1, "task_split")
	wantEq(t, topo.SurgeryCounts["task_updated"], 2, "task_updated")
	wantEq(t, topo.SurgeryCounts["task_rewired"], 1, "task_rewired")
	wantEq(t, topo.SurgeryCounts["task_skipped"], 1, "task_skipped")
	wantEq(t, topo.SurgeryCounts["task_cancelled"], 1, "task_cancelled")
	wantEq(t, topo.SurgeryCounts["task_held"], 1, "task_held")
	wantEq(t, topo.SurgeryCounts["task_resumed"], 1, "task_resumed")
	wantEq(t, topo.SurgeryCounts["swarm_paused"], 1, "swarm_paused")
	wantEq(t, topo.SurgeryCounts["swarm_resumed"], 1, "swarm_resumed")
	wantEq(t, topo.TotalSurgeryActions, 10, "TotalSurgeryActions")

	// CoordinatorMidRunActions:
	// Seq 11 (post), 12 (split), 13 (task_created), 14 (tasks_batch_created),
	// 15 (task_updated), 16 (task_updated), 161 (rewire), 162 (skip), 163 (cancel),
	// 164 (hold), 165 (resume), 166 (swarm_paused), 167 (swarm_resumed) = 13!
	// Excluded: Seq 2 (pre-claim), 4 (task_claimed), 5 (worker post), 8 (task_finalized),
	// 9 (model_cascaded), 10 (auto_paused), 160 (accord_binding_actuated), 170 (swarm_completed), 180 (post-settle).
	wantEq(t, topo.CoordinatorMidRunActions, 13, "CoordinatorMidRunActions")
	wantEq(t, topo.MutationScore, 10+6+4, "MutationScore")

	// No-claim board must produce 0 mid-flight additions and 0 coordinator mid-run actions.
	noClaim := ComputeDAGTopology(snap, []BoardEntry{
		{Seq: 1, Kind: BoardKindChat, Action: "post", Author: RoleCoordinator, Text: "before claim"},
		{Seq: 2, Kind: BoardKindCommitment, Action: "tasks_batch_created", Author: RoleCoordinator, Meta: map[string]string{"count": "4"}},
	})
	wantEq(t, noClaim.NodesAddedMidFlight, 0, "noClaim NodesAddedMidFlight")
	wantEq(t, noClaim.CoordinatorMidRunActions, 0, "noClaim CoordinatorMidRunActions")
	wantEq(t, noClaim.InitialNodes, 10, "noClaim InitialNodes defaults to FinalNodes")

	// Minimal board missing initial create entries falls back to FinalNodes - NodesAddedMidFlight.
	minimal := ComputeDAGTopology(&SwarmSnapshot{
		SwarmID: "swm-min",
		Tasks: map[string]*TaskRecord{
			"a": {Name: "a", Status: TaskStatusAccepted},
			"b": {Name: "b", Status: TaskStatusAccepted},
			"c": {Name: "c", Status: TaskStatusAccepted},
		},
	}, []BoardEntry{
		{Action: "task_claimed", Author: RoleCoordinator, TaskName: "a"},
		{Action: "post", Author: RoleCoordinator, Text: "active steer"}, // empty Kind still counts
		{Action: "task_created", Author: RoleCoordinator, TaskName: "c"},
	})
	wantEq(t, minimal.NodesAddedMidFlight, 1, "minimal NodesAddedMidFlight")
	wantEq(t, minimal.InitialNodes, 2, "minimal InitialNodes fallback")
	wantEq(t, minimal.CoordinatorMidRunActions, 2, "minimal active CoordinatorMidRunActions")
}

func TestGraphMetrics_LoadPersistedSwarmDir_SQLiteAndLegacy(t *testing.T) {
	ctx := context.Background()

	// 1. Real SQLite WAL swarm (root + per-tree .db_owner child) created via Manager.
	t.Setenv(EnvStoreBackend, StoreBackendSQLite)
	t.Setenv(EnvSQLDriver, "sqlite")
	t.Setenv(EnvSQLiteLayout, SQLiteLayoutPerTree)
	h := newTestHarness(t)
	f := h.initSwarm("conv-coord-gm", "SQLite Graph Swarm", "Verify LoadPersistedSwarmDir SQLite + .db_owner")
	w1 := f.spawn("w1", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "")

	f.task("t1", "Root task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.task("t2", "Child task", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t1", Outcome: nex.TaskAccepted, Slot: "output"}}
		r.Witnesses = []string{"v1"}
	})
	f.task("t3", "Skip me", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t1", Outcome: nex.TaskAccepted, Slot: "output"}}
	})

	// Put a blackboard entry before claiming.
	_, err := h.mgr.PutBlackboardEntry(ctx, PutBlackboardRequest{
		SwarmID: f.id, CallerConvID: f.coordConv,
		Kind: BlackboardKindContract, Domain: "arch", Title: "Contract 1", Body: "v1",
	})
	noErr(t, err, "PutBlackboardEntry")

	// Claim t1 -> enters mid-run window!
	noErr(t, drop(h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t1", Assignee: "w1", Witnesses: []string{"v1"}})), "ClaimTask t1")

	// Mid-flight coordinator post + split t2 + skip t3.
	noErr(t, drop(h.mgr.PostBoard(PostBoardRequest{SwarmID: f.id, CallerConvID: f.coordConv, Text: "mid-run steer"})), "PostBoard coord")
	noErr(t, drop(h.mgr.SplitTask(SplitTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t2",
		Subtasks: []CreateTaskRequest{
			{Name: "t2a", Purpose: "Sub A", Witnesses: []string{"v1"}},
			{Name: "t2b", Purpose: "Sub B", Witnesses: []string{"v1"}},
		},
		Reason: "parallelize t2",
	})), "SplitTask t2")
	noErr(t, drop(h.mgr.SkipTask(SkipTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t3", Reason: "unneeded"})), "SkipTask t3")

	// Sprout a child swarm under t1 (creates .db_owner in per_tree layout!).
	child := f.sprout("w1", "t1", "Child GM")
	child.task("c_leaf", "Child leaf")

	// Complete t1 so child & root can finish cleanly (flush SQLite WAL while still live first to test live WAL read!).
	h.mgr.FlushDirty()
	rootDir := filepath.Join(h.dir, "swarms", f.id)
	childDir := filepath.Join(h.dir, "swarms", child.id)

	// Read live uncheckpointed WAL DB via LoadPersistedSwarmDir (?mode=ro) for BOTH root and .db_owner child!
	liveSnap, liveBoard, liveBB, err := LoadPersistedSwarmDir(rootDir)
	noErr(t, err, "LoadPersistedSwarmDir live WAL")
	wantEq(t, liveSnap.SwarmID, f.id, "liveSnap SwarmID")
	wantEq(t, len(liveSnap.Tasks), 5, "liveSnap Tasks (t1, t2, t3, t2a, t2b)")
	wantEq(t, len(liveBB), 1, "liveBB count")
	wantTrue(t, len(liveBoard) > 0, "expected non-empty liveBoard")

	liveChildSnap, _, _, err := LoadPersistedSwarmDir(childDir)
	noErr(t, err, "LoadPersistedSwarmDir live WAL .db_owner child")
	wantEq(t, liveChildSnap.SwarmID, child.id, "liveChildSnap SwarmID")

	// Finish child swarm cleanly before reporting t1, then complete t1, t2a, t2b and finish root swarm.
	noErr(t, drop(h.mgr.FinishSwarmWithForce(ctx, child.id, child.coordConv, SwarmStatusCompleted, true, true, true)), "Finish child")
	for _, tn := range []string{"t1", "t2a", "t2b"} {
		if tn != "t1" {
			noErr(t, drop(h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: tn, Assignee: "w1", Witnesses: []string{"v1"}})), "ClaimTask", tn)
		}
		noErr(t, drop(h.mgr.ReportWork(ReportWorkRequest{
			SwarmID: f.id, CallerConvID: w1.ConversationID, TaskName: tn,
			Content: "done " + tn, Summary: "ok",
		})), "ReportWork", tn)
		noErr(t, drop(h.mgr.WitnessReview(WitnessReviewRequest{SwarmID: f.id, CallerConvID: v1.ConversationID, TaskName: tn, Dissent: false, Assessment: "ok"})), "WitnessReview", tn)
		noErr(t, drop(h.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: tn, Outcome: "accept", Reason: "ok"})), "ResolveTask", tn)
	}
	noErr(t, drop(h.mgr.FinishSwarmWithForce(ctx, f.id, f.coordConv, SwarmStatusCompleted, true, true, true)), "FinishSwarm")

	// Verify closed SQLite root swarm + .db_owner child swarm load cleanly.
	closedSnap, closedBoard, closedBB, err := LoadPersistedSwarmDir(rootDir)
	noErr(t, err, "LoadPersistedSwarmDir closed root")
	wantEq(t, closedSnap.Status, SwarmStatusCompleted, "closedSnap Status")
	wantEq(t, len(closedSnap.Tasks), 5, "closedSnap Tasks")
	wantEq(t, len(closedBB), 1, "closedBB len")
	rootTopo := ComputeDAGTopology(closedSnap, closedBoard)
	wantEq(t, rootTopo.InitialNodes, 3, "SQLite root InitialNodes")
	wantEq(t, rootTopo.FinalNodes, 5, "SQLite root FinalNodes")
	wantEq(t, rootTopo.NodesAddedMidFlight, 2, "SQLite root NodesAddedMidFlight")
	wantEq(t, rootTopo.NodesRemovedMidFlight, 2, "SQLite root NodesRemovedMidFlight (t2 superseded, t3 skipped)")
	wantEq(t, rootTopo.SurgeryCounts["task_split"], 1, "SQLite root split count")
	wantEq(t, rootTopo.SurgeryCounts["task_skipped"], 1, "SQLite root skip count")
	wantEq(t, rootTopo.CoordinatorMidRunActions, 3, "SQLite root CoordinatorMidRunActions (post, split, skip)")

	// Child dir via .db_owner!
	childLoaded, childBoard, _, err := LoadPersistedSwarmDir(childDir)
	noErr(t, err, "LoadPersistedSwarmDir .db_owner child")
	wantEq(t, childLoaded.SwarmID, child.id, "child SwarmID")
	wantEq(t, len(childLoaded.Tasks), 1, "child Tasks len")
	wantTrue(t, len(childBoard) >= 1, "child Board len")

	// 2. Legacy flat-file swarm (state.json + board.jsonl + blackboard.jsonl).
	legacyRoot := filepath.Join(t.TempDir(), "swarms")
	legacyID := "swm-legacy-01"
	legacyDir := filepath.Join(legacyRoot, legacyID)
	noErr(t, os.MkdirAll(legacyDir, 0o700), "mkdir legacy")
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	legSnap := &SwarmSnapshot{
		SwarmID:     legacyID,
		Title:       "Legacy Swarm",
		GoalPurpose: "Legacy load check",
		Status:      SwarmStatusCompleted,
		TaskOrder:   []string{"a", "b"},
		Tasks: map[string]*TaskRecord{
			"a": {Name: "a", Status: TaskStatusAccepted},
			"b": {Name: "b", Status: TaskStatusAccepted, PendingDeps: []PendingTaskDep{{TaskName: "a"}}},
		},
		Members: map[string]*MemberRecord{
			RoleCoordinator: {Name: RoleCoordinator, Role: RoleCoordinator, State: MemberStateWaiting},
		},
		CreatedAt: now,
		UpdatedAt: now.Add(5 * time.Second),
	}
	legRaw, err := json.Marshal(legSnap)
	noErr(t, err, "marshal legacy state")
	noErr(t, os.WriteFile(filepath.Join(legacyDir, "state.json"), legRaw, 0o600), "write state.json")
	writeJSONLLines(t, filepath.Join(legacyDir, "board.jsonl"), []any{
		BoardEntry{Seq: 1, Kind: BoardKindCommitment, Action: "goal_created", Author: RoleCoordinator},
		BoardEntry{Seq: 2, Kind: BoardKindCommitment, Action: "tasks_batch_created", Author: RoleCoordinator, Meta: map[string]string{"count": "2"}},
		BoardEntry{Seq: 3, Kind: BoardKindCommitment, Action: "task_claimed", Author: RoleCoordinator, TaskName: "a"},
		BoardEntry{Seq: 4, Kind: BoardKindSystem, Action: "swarm_completed", Author: RoleCoordinator},
	})
	writeJSONLLines(t, filepath.Join(legacyDir, "blackboard.jsonl"), []any{
		BlackboardEntry{SwarmID: legacyID, Seq: 1, ID: "bb-1-1234", Kind: BlackboardKindFinding, Domain: "d", Title: "T", Body: "B", Status: BlackboardStatusOpen, Author: RoleCoordinator, CreatedAt: now},
	})

	gotLegSnap, gotLegBoard, gotLegBB, err := LoadPersistedSwarmDir(legacyDir)
	noErr(t, err, "LoadPersistedSwarmDir legacy")
	wantEq(t, gotLegSnap.SwarmID, legacyID, "legacy SwarmID")
	wantEq(t, len(gotLegSnap.Tasks), 2, "legacy Tasks")
	wantEq(t, len(gotLegBoard), 4, "legacy Board")
	wantEq(t, len(gotLegBB), 1, "legacy Blackboard")
	legTopo := ComputeDAGTopology(gotLegSnap, gotLegBoard)
	wantEq(t, legTopo.DAGDepth, 2, "legacy DAGDepth")
	wantEq(t, legTopo.DAGEdges, 1, "legacy DAGEdges")
	wantEq(t, legTopo.CoordinatorMidRunActions, 0, "legacy CoordinatorMidRunActions")

	// 3. Single-swarm SQLite DB copied into an arbitrarily named directory (sole-row fallback).
	renamedDir := filepath.Join(t.TempDir(), "arbitrary_export_dir")
	noErr(t, os.MkdirAll(renamedDir, 0o700), "mkdir renamed")
	dbBytes, err := os.ReadFile(filepath.Join(rootDir, "nexum.db"))
	noErr(t, err, "read nexum.db")
	// Use a clean single-row sqlite DB so swarm_meta has exactly 1 row.
	singleDBPath := filepath.Join(renamedDir, "nexum.db")
	singleDB, err := sql.Open("sqlite", singleDBPath)
	noErr(t, err, "open singleDB")
	noErr(t, initSQLStateSchema(ctx, singleDB), "initSQLStateSchema")
	metaJSON, err := json.Marshal(SwarmSnapshot{SwarmID: "swm-sole-row", Status: SwarmStatusCompleted, BoardSeq: 1})
	noErr(t, err, "marshal sole meta")
	_, err = singleDB.Exec(`INSERT INTO swarm_meta (swarm_id, status, board_seq, updated_at, meta_json) VALUES (?, ?, ?, ?, ?)`,
		"swm-sole-row", SwarmStatusCompleted, 1, now.Format(time.RFC3339Nano), metaJSON)
	noErr(t, err, "insert sole swarm_meta")
	_ = singleDB.Close()
	_ = dbBytes
	soleSnap, _, _, err := LoadPersistedSwarmDir(renamedDir)
	noErr(t, err, "LoadPersistedSwarmDir sole fallback")
	wantEq(t, soleSnap.SwarmID, "swm-sole-row", "sole fallback SwarmID")

	// Minimal SQLite DB missing optional tables (swarm_members, swarm_accords, blackboard_entries).
	minSQLDir := filepath.Join(t.TempDir(), "swm-min-sql")
	noErr(t, os.MkdirAll(minSQLDir, 0o700), "mkdir minSQLDir")
	minDB, err := sql.Open("sqlite", filepath.Join(minSQLDir, "nexum.db"))
	noErr(t, err, "open minDB")
	_, err = minDB.Exec(`CREATE TABLE swarm_meta (swarm_id TEXT PRIMARY KEY, status TEXT NOT NULL, board_seq INTEGER NOT NULL, updated_at TEXT NOT NULL, meta_json BLOB NOT NULL);`)
	noErr(t, err, "create minimal swarm_meta")
	minMeta, err := json.Marshal(SwarmSnapshot{SwarmID: "swm-min-sql", Status: SwarmStatusActive})
	noErr(t, err, "marshal minMeta")
	_, err = minDB.Exec(`INSERT INTO swarm_meta (swarm_id, status, board_seq, updated_at, meta_json) VALUES (?, ?, ?, ?, ?)`,
		"swm-min-sql", SwarmStatusActive, 0, now.Format(time.RFC3339Nano), minMeta)
	noErr(t, err, "insert minMeta")
	_ = minDB.Close()
	minLoaded, minBoard, minBB, err := LoadPersistedSwarmDir(minSQLDir)
	noErr(t, err, "LoadPersistedSwarmDir minimal sqlite")
	wantEq(t, minLoaded.SwarmID, "swm-min-sql", "minLoaded SwarmID")
	wantEq(t, len(minBoard), 0, "minBoard len")
	wantEq(t, len(minBB), 0, "minBB len")

	// Legacy state.json-only without board.jsonl or blackboard.jsonl.
	stateOnlyDir := filepath.Join(t.TempDir(), "swm-state-only")
	writeLegacySwarmFixture(t, stateOnlyDir, &SwarmSnapshot{
		SwarmID: "swm-state-only", Status: SwarmStatusActive,
		Tasks: map[string]*TaskRecord{"t1": {Name: "t1", Status: TaskStatusUnclaimed}},
	}, nil, nil)
	soSnap, soBoard, soBB, err := LoadPersistedSwarmDir(stateOnlyDir)
	noErr(t, err, "LoadPersistedSwarmDir state-only")
	wantEq(t, soSnap.SwarmID, "swm-state-only", "soSnap SwarmID")
	wantEq(t, len(soBoard), 0, "soBoard len")
	wantEq(t, len(soBB), 0, "soBB len")

	// 4. Error paths: empty path, missing dir, missing state.json, corrupt json, split-brain.
	wantErr(t, dropErr(LoadPersistedSwarmDir("")))
	wantErr(t, dropErr(LoadPersistedSwarmDir(filepath.Join(t.TempDir(), "missing"))))
	emptyDir := t.TempDir()
	wantErr(t, dropErr(LoadPersistedSwarmDir(emptyDir)))
	noErr(t, os.WriteFile(filepath.Join(emptyDir, "state.json"), []byte("{not-json"), 0o600), "write corrupt")
	wantErr(t, dropErr(LoadPersistedSwarmDir(emptyDir)))

	splitDir := t.TempDir()
	noErr(t, os.MkdirAll(filepath.Join(splitDir, "nexum"), 0o700), "mkdir nexum")
	noErr(t, os.WriteFile(filepath.Join(splitDir, "nexum.db"), []byte("SQLite format 3\x00"), 0o600), "write split nexum.db")
	_, _, _, splitErr := LoadPersistedSwarmDir(splitDir)
	wantTrue(t, errors.Is(splitErr, ErrSwarmBackendSplitBrain), "expected ErrSwarmBackendSplitBrain, got %v", splitErr)
}

func TestGraphMetrics_AggregateAndScanSwarmsGraphLeaderboard(t *testing.T) {
	// 1. Percentile accuracy test on [1..100].
	recs100 := make([]SwarmGraphRecord, 100)
	for i := range 100 {
		recs100[i] = SwarmGraphRecord{
			SwarmID: fmt.Sprintf("swm-%03d", i+1),
			Status:  SwarmStatusCompleted,
			Topology: DAGTopology{
				FinalNodes:               i + 1,
				DAGDepth:                 (i % 5) + 1,
				SurgeryCounts:            map[string]int{},
				CoordinatorMidRunActions: i,
			},
		}
	}
	lb100 := AggregateGraphMetrics(recs100, 5)
	wantEq(t, lb100.SwarmCount, 100, "lb100 SwarmCount")
	wantEq(t, lb100.Percentiles.FinalNodes.Min, 1, "Min")
	wantEq(t, lb100.Percentiles.FinalNodes.P50, 50, "P50")
	wantEq(t, lb100.Percentiles.FinalNodes.P90, 90, "P90")
	wantEq(t, lb100.Percentiles.FinalNodes.P95, 95, "P95")
	wantEq(t, lb100.Percentiles.FinalNodes.Max, 100, "Max")
	wantEq(t, lb100.Percentiles.FinalNodes.Sum, int64(5050), "Sum")
	wantEq(t, len(lb100.TopLargest), 5, "TopLargest len")
	wantEq(t, lb100.TopLargest[0].SwarmID, "swm-100", "TopLargest[0]")
	wantEq(t, lb100.TopLargest[4].SwarmID, "swm-096", "TopLargest[4]")

	// Empty slice test.
	lbEmpty := AggregateGraphMetrics(nil)
	wantEq(t, lbEmpty.SwarmCount, 0, "lbEmpty SwarmCount")
	wantTrue(t, lbEmpty.DepthHistogram != nil && lbEmpty.BoardActionCounts != nil, "empty maps non-nil")

	// 2. ScanSwarmsGraphLeaderboard across mixed SQLite + legacy + .db_owner + invalid/ignored dirs.
	swarmsRoot := filepath.Join(t.TempDir(), "swarms")
	noErr(t, os.MkdirAll(swarmsRoot, 0o700), "mkdir swarmsRoot")

	// Empty directory scan returns 0 swarms, nil error.
	emptyScan, err := ScanSwarmsGraphLeaderboard(swarmsRoot)
	noErr(t, err, "ScanSwarmsGraphLeaderboard empty")
	wantEq(t, emptyScan.SwarmCount, 0, "emptyScan SwarmCount")

	// Non-existent swarmsDir returns error.
	_, missingErr := ScanSwarmsGraphLeaderboard(filepath.Join(t.TempDir(), "does-not-exist"))
	wantErr(t, missingErr)

	// Ignored archive & non-swarm dirs + corrupt dir.
	noErr(t, os.MkdirAll(filepath.Join(swarmsRoot, "archive", "old"), 0o700), "mkdir archive")
	noErr(t, os.MkdirAll(filepath.Join(swarmsRoot, ".hidden"), 0o700), "mkdir hidden")
	noErr(t, os.MkdirAll(filepath.Join(swarmsRoot, "unrelated_empty_dir"), 0o700), "mkdir empty")
	corruptDir := filepath.Join(swarmsRoot, "swm-corrupt")
	noErr(t, os.MkdirAll(corruptDir, 0o700), "mkdir corrupt")
	noErr(t, os.WriteFile(filepath.Join(corruptDir, "state.json"), []byte("{bad"), 0o600), "write corrupt state")

	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)

	// Legacy swarm A: large & flat (6 nodes, depth=2, unmutated, with gate & context_ref edges).
	writeLegacySwarmFixture(t, filepath.Join(swarmsRoot, "swm-large"), &SwarmSnapshot{
		SwarmID: "swm-large", Status: SwarmStatusCompleted, CreatedAt: now, UpdatedAt: now.Add(10 * time.Second),
		TaskOrder: []string{"r", "w1", "w2", "w3", "w4", "w5"},
		Tasks: map[string]*TaskRecord{
			"r":  {Name: "r", Status: TaskStatusAccepted},
			"w1": {Name: "w1", Status: TaskStatusAccepted, PendingDeps: []PendingTaskDep{{TaskName: "r"}}, GateDeps: []TaskGateDepSpec{{GateID: "g1"}}},
			"w2": {Name: "w2", Status: TaskStatusAccepted, PendingDeps: []PendingTaskDep{{TaskName: "r"}}, ContextRefs: []ContextRef{{TaskName: "w1", Slot: "output"}}},
			"w3": {Name: "w3", Status: TaskStatusAccepted, PendingDeps: []PendingTaskDep{{TaskName: "r"}}},
			"w4": {Name: "w4", Status: TaskStatusAccepted, PendingDeps: []PendingTaskDep{{TaskName: "r"}}},
			"w5": {Name: "w5", Status: TaskStatusAccepted, PendingDeps: []PendingTaskDep{{TaskName: "r"}}},
		},
	}, []BoardEntry{
		{Seq: 1, Kind: BoardKindCommitment, Action: "tasks_batch_created", Author: RoleCoordinator, Head: "h1", Meta: map[string]string{"count": "6"}},
		{Seq: 2, Kind: BoardKindCommitment, Action: "task_claimed", Author: RoleCoordinator, TaskName: "r"},
		{Seq: 3, Kind: BoardKindSystem, Action: "swarm_completed", Author: RoleCoordinator},
	}, nil)

	// Legacy swarm B: deep chain (4 nodes, depth=4, unmutated).
	writeLegacySwarmFixture(t, filepath.Join(swarmsRoot, "swm-deep"), &SwarmSnapshot{
		SwarmID: "swm-deep", Status: SwarmStatusActive, CreatedAt: now, UpdatedAt: now.Add(20 * time.Second),
		TaskOrder: []string{"d1", "d2", "d3", "d4"},
		Tasks: map[string]*TaskRecord{
			"d1": {Name: "d1", Status: TaskStatusAccepted},
			"d2": {Name: "d2", Status: TaskStatusAccepted, PendingDeps: []PendingTaskDep{{TaskName: "d1"}}},
			"d3": {Name: "d3", Status: TaskStatusActive, PendingDeps: []PendingTaskDep{{TaskName: "d2"}}},
			"d4": {Name: "d4", Status: TaskStatusWaitingDeps, PendingDeps: []PendingTaskDep{{TaskName: "d3"}}},
		},
	}, []BoardEntry{
		{Seq: 1, Kind: BoardKindCommitment, Action: "tasks_batch_created", Author: RoleCoordinator, Head: "hd1", Meta: map[string]string{"count": "4"}},
		{Seq: 2, Kind: BoardKindCommitment, Action: "task_claimed", Author: RoleCoordinator, TaskName: "d1"},
	}, nil)

	// SQLite swarm C + .db_owner child D in shared nexum.db:
	// C: 5 nodes, depth=3, heavily mutated (split + skip + post + task_created).
	// D: 2 nodes, depth=2 (lineage depth=1), cancelled with 1 task cancelled.
	sb, err := NewSQLiteFileBackend(swarmsRoot, "sqlite", "", testVaultKey(t))
	noErr(t, err, "NewSQLiteFileBackend")
	defer func() { _ = sb.Close() }()

	stC := newSQLStateStore(sb, "swm-mutated", 0)
	noErr(t, stC.SaveSnapshot(&SwarmSnapshot{
		SwarmID: "swm-mutated", Status: SwarmStatusCompleted, BoardSeq: 6, CreatedAt: now, UpdatedAt: now.Add(30 * time.Second),
		TaskOrder: []string{"m1", "m2", "m2a", "m2b", "m3"},
		Tasks: map[string]*TaskRecord{
			"m1":  {Name: "m1", Status: TaskStatusAccepted},
			"m2":  {Name: "m2", Status: TaskStatusSuperseded, SupersededBy: []string{"m2a", "m2b"}, PendingDeps: []PendingTaskDep{{TaskName: "m1"}}},
			"m2a": {Name: "m2a", Status: TaskStatusAccepted, SupersededFrom: "m2", PendingDeps: []PendingTaskDep{{TaskName: "m1"}}},
			"m2b": {Name: "m2b", Status: TaskStatusAccepted, SupersededFrom: "m2", PendingDeps: []PendingTaskDep{{TaskName: "m1"}}},
			"m3":  {Name: "m3", Status: TaskStatusSkipped, PendingDeps: []PendingTaskDep{{TaskName: "m2a"}}},
		},
	}), "SaveSnapshot C")
	for _, be := range []BoardEntry{
		{Seq: 1, Kind: BoardKindCommitment, Action: "tasks_batch_created", Author: RoleCoordinator, Head: "hm1", Meta: map[string]string{"count": "3"}},
		{Seq: 2, Kind: BoardKindCommitment, Action: "task_claimed", Author: RoleCoordinator, TaskName: "m1"},
		{Seq: 3, Kind: BoardKindChat, Action: "post", Author: RoleCoordinator, Text: "replan"},
		{Seq: 4, Kind: BoardKindCommitment, Action: "task_split", Author: RoleCoordinator, TaskName: "m2", Head: "hm2", Meta: map[string]string{"superseded_by": "m2a,m2b"}},
		{Seq: 5, Kind: BoardKindCommitment, Action: "task_skipped", Author: RoleCoordinator, TaskName: "m3"},
		{Seq: 6, Kind: BoardKindSystem, Action: "swarm_completed", Author: RoleCoordinator},
	} {
		noErr(t, stC.AppendBoard(be), "AppendBoard C")
	}

	childDir := filepath.Join(swarmsRoot, "swm-child")
	noErr(t, os.MkdirAll(childDir, 0o700), "mkdir childDir")
	noErr(t, os.WriteFile(filepath.Join(childDir, dbOwnerMarkerFile), []byte("swm-mutated\n"), 0o600), "write .db_owner")
	stD := newSQLStateStore(sb, "swm-child", 1)
	noErr(t, stD.SaveSnapshot(&SwarmSnapshot{
		SwarmID: "swm-child", Status: SwarmStatusCancelled, BoardSeq: 3, CreatedAt: now, UpdatedAt: now.Add(5 * time.Second),
		Lineage:   &SwarmLineage{Depth: 1, ParentSwarmID: "swm-mutated", RootSwarmID: "swm-mutated"},
		TaskOrder: []string{"c1", "c2"},
		Tasks: map[string]*TaskRecord{
			"c1": {Name: "c1", Status: TaskStatusAccepted},
			"c2": {Name: "c2", Status: TaskStatusCancelled, PendingDeps: []PendingTaskDep{{TaskName: "c1"}}},
		},
	}), "SaveSnapshot D")
	for _, be := range []BoardEntry{
		{Seq: 1, Kind: BoardKindCommitment, Action: "tasks_batch_created", Author: RoleCoordinator, Head: "hc1", Meta: map[string]string{"count": "2"}},
		{Seq: 2, Kind: BoardKindCommitment, Action: "task_claimed", Author: RoleCoordinator, TaskName: "c1"},
		{Seq: 3, Kind: BoardKindCommitment, Action: "task_cancelled", Author: RoleCoordinator, TaskName: "c2"},
	} {
		noErr(t, stD.AppendBoard(be), "AppendBoard D")
	}
	noErr(t, sb.Close(), "close sqlite backend")

	lb, err := ScanSwarmsGraphLeaderboard(swarmsRoot, 2)
	noErr(t, err, "ScanSwarmsGraphLeaderboard")

	wantEq(t, lb.SwarmCount, 4, "SwarmCount")
	wantEq(t, lb.SkippedCount, 2, "SkippedCount (unrelated_empty_dir + swm-corrupt)")
	wantEq(t, len(lb.ScanErrors), 1, "ScanErrors len")
	wantEq(t, lb.ScanErrors[0].SwarmID, "swm-corrupt", "ScanErrors[0].SwarmID")

	// TopLargest (top 2): swm-large (6), swm-mutated (5).
	wantEq(t, len(lb.TopLargest), 2, "TopLargest len")
	wantEq(t, lb.TopLargest[0].SwarmID, "swm-large", "TopLargest[0]")
	wantEq(t, lb.TopLargest[1].SwarmID, "swm-mutated", "TopLargest[1]")

	// TopDeepest (top 2): swm-deep (4), swm-mutated (3).
	wantEq(t, lb.TopDeepest[0].SwarmID, "swm-deep", "TopDeepest[0]")
	wantEq(t, lb.TopDeepest[1].SwarmID, "swm-mutated", "TopDeepest[1]")

	// TopMostMutated (top 2): swm-mutated (score 6: 2 surg + 2 added + 2 removed), swm-child (score 2: 1 surg + 1 removed).
	wantEq(t, lb.TopMostMutated[0].SwarmID, "swm-mutated", "TopMostMutated[0]")
	wantEq(t, lb.TopMostMutated[1].SwarmID, "swm-child", "TopMostMutated[1]")

	// DepthHistogram: depth 2 -> 2 (large, child), depth 3 -> 1 (mutated), depth 4 -> 1 (deep).
	wantEq(t, lb.DepthHistogram[2], 2, "DepthHistogram[2]")
	wantEq(t, lb.DepthHistogram[3], 1, "DepthHistogram[3]")
	wantEq(t, lb.DepthHistogram[4], 1, "DepthHistogram[4]")
	wantEq(t, lb.LineageDepthHistogram[0], 3, "LineageDepthHistogram[0]")
	wantEq(t, lb.LineageDepthHistogram[1], 1, "LineageDepthHistogram[1]")

	// Percentiles monotonicity & exact values for FinalNodes [2, 4, 5, 6].
	wantEq(t, lb.Percentiles.FinalNodes.Min, 2, "FinalNodes Min")
	wantEq(t, lb.Percentiles.FinalNodes.P50, 4, "FinalNodes P50")
	wantEq(t, lb.Percentiles.FinalNodes.P90, 6, "FinalNodes P90")
	wantEq(t, lb.Percentiles.FinalNodes.P95, 6, "FinalNodes P95")
	wantEq(t, lb.Percentiles.FinalNodes.Max, 6, "FinalNodes Max")
	wantTrue(t, lb.Percentiles.DAGDepth.P50 <= lb.Percentiles.DAGDepth.P90 && lb.Percentiles.DAGDepth.P90 <= lb.Percentiles.DAGDepth.P95 && lb.Percentiles.DAGDepth.P95 <= lb.Percentiles.DAGDepth.Max,
		"DAGDepth percentiles monotonic: %+v", lb.Percentiles.DAGDepth)

	// Global action/status/mutation totals.
	wantEq(t, lb.TotalFinalNodes, 17, "TotalFinalNodes")
	wantEq(t, lb.TotalInitialNodes, 15, "TotalInitialNodes")
	wantEq(t, lb.TotalGateDepEdges, 1, "TotalGateDepEdges")
	wantEq(t, lb.TotalContextRefEdges, 1, "TotalContextRefEdges")
	wantEq(t, lb.TotalNodesAddedMidFlight, 2, "TotalNodesAddedMidFlight")
	wantEq(t, lb.TotalNodesRemovedMidFlight, 3, "TotalNodesRemovedMidFlight")
	wantEq(t, lb.TotalSurgeryActions, 3, "TotalSurgeryActions")
	wantEq(t, lb.TotalCoordinatorMidRunActions, 4, "TotalCoordinatorMidRunActions (3 in mutated + 1 in child)")
	wantEq(t, lb.TotalPlanRevisionWaves, 5, "TotalPlanRevisionWaves")
	wantEq(t, lb.MutatedSwarmCount, 2, "MutatedSwarmCount")
	wantEq(t, lb.SwarmStatusCounts[SwarmStatusCompleted], 2, "SwarmStatusCounts completed")
	wantEq(t, lb.SwarmStatusCounts[SwarmStatusActive], 1, "SwarmStatusCounts active")
	wantEq(t, lb.SwarmStatusCounts[SwarmStatusCancelled], 1, "SwarmStatusCounts cancelled")
	wantEq(t, lb.BackendCounts[StoreBackendLocal], 2, "BackendCounts local")
	wantEq(t, lb.BackendCounts[StoreBackendSQLite], 2, "BackendCounts sqlite")
	wantEq(t, lb.TaskStatusCounts[TaskStatusAccepted], 12, "TaskStatusCounts accepted")
	wantEq(t, lb.TaskStatusCounts[TaskStatusSuperseded], 1, "TaskStatusCounts superseded")
	wantEq(t, lb.TaskStatusCounts[TaskStatusSkipped], 1, "TaskStatusCounts skipped")
	wantEq(t, lb.TaskStatusCounts[TaskStatusCancelled], 1, "TaskStatusCounts cancelled")
	wantEq(t, lb.BoardActionCounts["task_claimed"], 4, "BoardActionCounts task_claimed")
	wantEq(t, lb.BoardActionCounts["tasks_batch_created"], 4, "BoardActionCounts tasks_batch_created")
	wantEq(t, lb.SurgeryActionCounts["task_split"], 1, "SurgeryActionCounts task_split")
	wantEq(t, lb.SurgeryActionCounts["task_skipped"], 1, "SurgeryActionCounts task_skipped")
	wantEq(t, lb.SurgeryActionCounts["task_cancelled"], 1, "SurgeryActionCounts task_cancelled")

	// JSON serialization round-trip check.
	encoded, err := json.Marshal(lb)
	noErr(t, err, "marshal leaderboard")
	var decoded GraphMetricsLeaderboard
	noErr(t, json.Unmarshal(encoded, &decoded), "unmarshal leaderboard")
	wantEq(t, decoded.SwarmCount, lb.SwarmCount, "round-trip SwarmCount")
	wantEq(t, decoded.TotalFinalNodes, lb.TotalFinalNodes, "round-trip TotalFinalNodes")

	// CycleSwarmCount & Pruned/Bypassed totals check in AggregateGraphMetrics.
	prunedAt := now.Add(42 * time.Second)
	recPruned := BuildSwarmGraphRecord(&SwarmSnapshot{
		SwarmID: "swm-pruned-cyc", Status: SwarmStatusPruned, CreatedAt: now, PrunedAt: &prunedAt,
		Tasks: map[string]*TaskRecord{
			"a": {Name: "a", Status: TaskStatusBypassed, PendingDeps: []PendingTaskDep{{TaskName: "b"}}},
			"b": {Name: "b", Status: TaskStatusSkipped, PendingDeps: []PendingTaskDep{{TaskName: "a"}}},
		},
	}, nil, nil)
	lbCyc := AggregateGraphMetrics([]SwarmGraphRecord{recPruned})
	wantEq(t, lbCyc.CycleSwarmCount, 1, "CycleSwarmCount")
	wantEq(t, lbCyc.MutatedSwarmCount, 1, "MutatedSwarmCount")
	wantEq(t, lbCyc.SwarmStatusCounts[SwarmStatusPruned], 1, "SwarmStatusCounts pruned")
	wantEq(t, lbCyc.RemovedStatusCounts[TaskStatusBypassed], 1, "RemovedStatusCounts bypassed")
	wantEq(t, lbCyc.RemovedStatusCounts[TaskStatusSkipped], 1, "RemovedStatusCounts skipped")
	wantEq(t, recPruned.WallClockMs, int64(42000), "PrunedAt WallClockMs")
}

func writeLegacySwarmFixture(t *testing.T, dir string, snap *SwarmSnapshot, board []BoardEntry, bb []BlackboardEntry) {
	t.Helper()
	noErr(t, os.MkdirAll(dir, 0o700), "mkdir", dir)
	raw, err := json.Marshal(snap)
	noErr(t, err, "marshal snap")
	noErr(t, os.WriteFile(filepath.Join(dir, "state.json"), raw, 0o600), "write state.json")
	if len(board) > 0 {
		items := make([]any, len(board))
		for i := range board {
			items[i] = board[i]
		}
		writeJSONLLines(t, filepath.Join(dir, "board.jsonl"), items)
	}
	if len(bb) > 0 {
		items := make([]any, len(bb))
		for i := range bb {
			items[i] = bb[i]
		}
		writeJSONLLines(t, filepath.Join(dir, "blackboard.jsonl"), items)
	}
}

func writeJSONLLines(t *testing.T, path string, items []any) {
	t.Helper()
	var buf strings.Builder
	for _, it := range items {
		b, err := json.Marshal(it)
		noErr(t, err, "marshal jsonl line")
		buf.Write(b)
		buf.WriteByte('\n')
	}
	noErr(t, os.WriteFile(path, []byte(buf.String()), 0o600), "write", path)
}

func dropErr[A, B, C any](_ A, _ B, _ C, err error) error { return err }
