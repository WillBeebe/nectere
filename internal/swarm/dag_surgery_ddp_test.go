package swarm

import (
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestDAGSurgery_SplitPropagatesGraphDifficultyPrior(t *testing.T) {
	cases := []struct {
		name        string
		parentPrior int
		wantPrior   int
	}{
		{name: "positive_+2", parentPrior: 2, wantPrior: 2},
		{name: "zero_0", parentPrior: 0, wantPrior: 0},
		{name: "negative_-1", parentPrior: -1, wantPrior: -1},
		{name: "negative_-2", parentPrior: -2, wantPrior: -2},
		{name: "clamped_high_+5", parentPrior: 5, wantPrior: defaultDDPMaxPrior},
		{name: "clamped_low_-5", parentPrior: -5, wantPrior: defaultDDPMinPrior},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHarness(t, withTiming(25*time.Millisecond, 10*time.Millisecond))
			f := h.initSwarm("conv-coord-ddp-"+tc.name, "Split DDP Propagation", "Propagate parent GraphDifficultyPrior on split", func(r *InitSwarmRequest) {
				r.PermissionPolicy = schema.PermissionPolicyYOLO
				r.AutoDispatch = dagBoolPtr(false)
			})
			f.spawn("w1", RoleWorker, "flash-next", parked)
			f.spawn("wit1", RoleVerifier, "opus-high", parked)

			f.task("t_parent", "Monolith parent task", func(r *CreateTaskRequest) {
				r.OwnedPaths = []string{"pkg/a.go", "pkg/b.go", "pkg/join.go"}
				r.Witnesses = []string{"wit1"}
			})
			f.task("t_after", "Downstream rewired task", func(r *CreateTaskRequest) {
				r.DependsOn = []PendingTaskDep{{TaskName: "t_parent", Outcome: nex.TaskAccepted, Slot: "output"}}
				r.OwnedPaths = []string{"pkg/after.go"}
				r.Witnesses = []string{"wit1"}
			})

			ls := f.live()
			ls.mu.Lock()
			_, ok := ls.aggregate.SetTaskGraphDifficultyPrior("t_parent", tc.parentPrior, time.Now().UTC())
			wantTrue(t, ok, "SetTaskGraphDifficultyPrior(t_parent)")
			_, ok = ls.aggregate.SetTaskGraphDifficultyPrior("t_after", 1, time.Now().UTC())
			wantTrue(t, ok, "SetTaskGraphDifficultyPrior(t_after)")
			ls.mu.Unlock()

			splitReq := SplitTaskRequest{
				SwarmID:      f.id,
				CallerConvID: f.coordConv,
				TaskName:     "t_parent",
				Reason:       "decompose monolith with DDP prior preserved",
				Subtasks: []CreateTaskRequest{
					{
						Name:       "t_leaf_a",
						Purpose:    "Shard A",
						OwnedPaths: []string{"pkg/a.go"},
						Witnesses:  []string{"wit1"},
					},
					{
						Name:       "t_leaf_b",
						Purpose:    "Shard B",
						OwnedPaths: []string{"pkg/b.go"},
						Witnesses:  []string{"wit1"},
					},
					{
						Name:       "t_join",
						Purpose:    "Join shards A and B",
						OwnedPaths: []string{"pkg/join.go"},
						DependsOn: []PendingTaskDep{
							{TaskName: "t_leaf_a", Outcome: nex.TaskAccepted, Slot: "output"},
							{TaskName: "t_leaf_b", Outcome: nex.TaskAccepted, Slot: "output"},
						},
						Witnesses: []string{"wit1"},
					},
				},
			}

			// PreviewSplitTask (DryRun) must propagate clamped prior in preview without mutating live state.
			prev, err := h.mgr.PreviewSplitTask(splitReq)
			noErr(t, err, "PreviewSplitTask")
			wantTrue(t, prev.SplitResult != nil && len(prev.SplitResult.Subtasks) == 3, "preview subtasks")
			for _, sub := range prev.SplitResult.Subtasks {
				wantEq(t, sub.GraphDifficultyPrior, tc.wantPrior, "preview subtask %s GraphDifficultyPrior", sub.Name)
			}
			wantEq(t, f.state().Tasks["t_parent"].Status, TaskStatusUnclaimed, "preview left parent unclaimed")
			wantTrue(t, f.state().Tasks["t_leaf_a"] == nil, "preview left no split subtasks")

			// Real SplitTask must propagate clamped prior onto every split leaf and persist cleanly.
			splitRes, err := h.mgr.SplitTask(splitReq)
			noErr(t, err, "SplitTask")
			wantEq(t, len(splitRes.Subtasks), 3, "SplitTask created 3 subtasks")
			for _, sub := range splitRes.Subtasks {
				wantEq(t, sub.GraphDifficultyPrior, tc.wantPrior, "SplitTask result subtask %s GraphDifficultyPrior", sub.Name)
			}

			snap := f.state()
			wantEq(t, snap.Tasks["t_parent"].Status, TaskStatusSuperseded, "parent superseded")
			wantEq(t, snap.Tasks["t_parent"].GraphDifficultyPrior, tc.parentPrior, "parent prior preserved")
			wantEq(t, snap.Tasks["t_after"].GraphDifficultyPrior, 1, "rewired downstream keeps its own prior")
			wantTrue(t, slices.Equal(splitRes.RewiredDownstream, []string{"t_after"}), "rewired downstream")

			for _, name := range []string{"t_leaf_a", "t_leaf_b", "t_join"} {
				wantEq(t, snap.Tasks[name].GraphDifficultyPrior, tc.wantPrior, "snapshot task %s GraphDifficultyPrior", name)
				ls.mu.RLock()
				liveRec := ls.aggregate.Task(name)
				ls.mu.RUnlock()
				wantTrue(t, liveRec != nil, "aggregate task %s present", name)
				wantEq(t, liveRec.GraphDifficultyPrior, tc.wantPrior, "aggregate task %s GraphDifficultyPrior", name)
			}

			// Reopen from durable store and confirm propagated priors survive reload.
			f2 := f.bind(h.reopen())
			reloaded := f2.state()
			for _, name := range []string{"t_leaf_a", "t_leaf_b", "t_join"} {
				wantEq(t, reloaded.Tasks[name].GraphDifficultyPrior, tc.wantPrior, "reloaded task %s GraphDifficultyPrior", name)
			}
		})
	}
}

func TestDAGSurgery_DeclareSplitTasksPreservesGraphDifficultyPrior(t *testing.T) {
	h := newTestHarness(t, withTiming(25*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-ddp-declare", "DeclareSplitTasks DDP", "Verify DeclareSplitTasks preserves GraphDifficultyPrior", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
		r.AutoDispatch = dagBoolPtr(false)
	})
	f.task("t_parent", "Parent task for direct DeclareSplitTasks check")

	ls := f.live()
	ls.mu.Lock()
	defer ls.mu.Unlock()

	parent := ls.aggregate.Task("t_parent")
	wantTrue(t, parent != nil, "t_parent exists")

	now := time.Now().UTC()
	children := []*TaskRecord{
		{
			Name:                 "t_decl_pos2",
			Purpose:              "Positive prior child",
			Status:               TaskStatusWaitingDeps,
			SupersededFrom:       "t_parent",
			GraphDifficultyPrior: 2,
			CreatedAt:            now,
			UpdatedAt:            now,
		},
		{
			Name:                 "t_decl_zero",
			Purpose:              "Zero prior child",
			Status:               TaskStatusWaitingDeps,
			SupersededFrom:       "t_parent",
			GraphDifficultyPrior: 0,
			CreatedAt:            now,
			UpdatedAt:            now,
		},
		{
			Name:                 "t_decl_neg1",
			Purpose:              "Negative prior child",
			Status:               TaskStatusWaitingDeps,
			SupersededFrom:       "t_parent",
			GraphDifficultyPrior: -1,
			CreatedAt:            now,
			UpdatedAt:            now,
		},
	}

	err := ls.aggregate.DeclareSplitTasks("t_parent", lifecycle.VersionOf(parent), children)
	noErr(t, err, "DeclareSplitTasks")

	// Mutating caller slice entries post-declaration must not alias owner state.
	children[0].GraphDifficultyPrior = 0
	children[1].GraphDifficultyPrior = 2
	children[2].GraphDifficultyPrior = 0

	all := ls.aggregate.Tasks()
	wantEq(t, ls.aggregate.Task("t_decl_pos2").GraphDifficultyPrior, 2, "DeclareSplitTasks preserves +2")
	wantEq(t, ls.aggregate.Task("t_decl_zero").GraphDifficultyPrior, 0, "DeclareSplitTasks preserves 0")
	wantEq(t, ls.aggregate.Task("t_decl_neg1").GraphDifficultyPrior, -1, "DeclareSplitTasks preserves -1")
	wantEq(t, all["t_decl_pos2"].GraphDifficultyPrior, 2, "Tasks() copy preserves +2")
	wantEq(t, all["t_decl_zero"].GraphDifficultyPrior, 0, "Tasks() copy preserves 0")
	wantEq(t, all["t_decl_neg1"].GraphDifficultyPrior, -1, "Tasks() copy preserves -1")
}

func TestDAGSurgery_ChainedSplitRaceSafeAndNoSpuriousDDPIncrement(t *testing.T) {
	h := newTestHarness(t, withTiming(25*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-ddp-chain", "Chained Split & No Spurious DDP", "Verify chained splits and no +1 DDP increment on surgery retirements", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
		r.AutoDispatch = dagBoolPtr(false)
		r.DynamicModelPolicy = &DynamicModelPolicy{
			Mode:                    TaperModeShadow,
			GraphPropagationEnabled: true,
		}
	})
	f.spawn("w1", RoleWorker, "flash-next", parked)
	f.spawn("wit1", RoleVerifier, "opus-high", parked)

	f.task("t_root", "Coarse root task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"chain/a.go", "chain/b.go"}
		r.Witnesses = []string{"wit1"}
	})
	f.task("t_soft_up", "Optional task for supersede/skip check", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"wit1"}
	})
	f.task("t_soft_down", "Downstream with on_skip=continue", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_soft_up", Outcome: nex.TaskAccepted, Slot: "output", OnSkip: "continue"}}
		r.Witnesses = []string{"wit1"}
	})
	f.task("t_rep", "Replacement task for supersede", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"wit1"}
	})

	ls := f.live()
	ls.mu.Lock()
	_, ok := ls.aggregate.SetTaskGraphDifficultyPrior("t_root", -1, time.Now().UTC())
	wantTrue(t, ok, "SetTaskGraphDifficultyPrior(t_root)")
	ls.mu.Unlock()

	// Concurrent snapshot readers during chained split under -race.
	stopReaders := make(chan struct{})
	var readerWG sync.WaitGroup
	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		for {
			select {
			case <-stopReaders:
				return
			default:
				_, _ = h.mgr.GetSwarm(f.id)
			}
		}
	}()

	// First split: t_root (-1) -> t_mid_a, t_mid_b.
	_, err := h.mgr.SplitTask(SplitTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_root",
		Subtasks: []CreateTaskRequest{
			{Name: "t_mid_a", Purpose: "Mid A", OwnedPaths: []string{"chain/a.go"}, Witnesses: []string{"wit1"}},
			{Name: "t_mid_b", Purpose: "Mid B", OwnedPaths: []string{"chain/b.go"}, Witnesses: []string{"wit1"}},
		},
	})
	noErr(t, err, "first SplitTask")

	// Second split on split child: t_mid_b (-1) -> t_leaf_b1, t_leaf_b2.
	res2, err := h.mgr.SplitTask(SplitTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_mid_b",
		Subtasks: []CreateTaskRequest{
			{Name: "t_leaf_b1", Purpose: "Leaf B1", OwnedPaths: []string{"chain/b1.go"}, Witnesses: []string{"wit1"}},
			{Name: "t_leaf_b2", Purpose: "Leaf B2", OwnedPaths: []string{"chain/b2.go"}, DependsOn: []PendingTaskDep{{TaskName: "t_leaf_b1", Outcome: nex.TaskAccepted, Slot: "output"}}, Witnesses: []string{"wit1"}},
		},
	})
	close(stopReaders)
	readerWG.Wait()
	noErr(t, err, "second SplitTask")

	for _, sub := range res2.Subtasks {
		wantEq(t, sub.GraphDifficultyPrior, -1, "chained split leaf %s keeps -1", sub.Name)
	}

	// Retiring via SupersedeTask in dag_surgery.go must NOT trigger spurious +1 DDP increments on downstream tasks.
	_, err = h.mgr.SupersedeTask(SkipTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_soft_up",
		SupersededBy: []string{"t_rep"},
		Reason:       "superseded by t_rep",
	})
	noErr(t, err, "SupersedeTask(t_soft_up)")
	wantEq(t, f.state().Tasks["t_soft_down"].GraphDifficultyPrior, 0, "SupersedeTask must not increment downstream GraphDifficultyPrior")

	entries, _, bErr := h.mgr.ReadBoard(f.id, "", 0, "", "", "", 100)
	noErr(t, bErr, "ReadBoard")
	for _, e := range entries {
		wantTrue(t, e.Action != "ddp_prior_updated", "unexpected ddp_prior_updated board entry from dag_surgery: %+v", e)
	}
}
