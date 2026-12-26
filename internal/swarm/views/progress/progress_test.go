package progress

import (
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestOrderedTasksLineageAndSummaryFastPaths(t *testing.T) {
	// 1-task fast path.
	single := &model.SwarmSnapshot{
		SwarmID:   "swm-1",
		Tasks:     map[string]*model.TaskRecord{"t1": {Name: "t1", Status: model.TaskStatusAccepted}},
		TaskOrder: []string{"t1"},
	}
	ordered := OrderedTasksFromSnapshot(single)
	if len(ordered) != 1 || ordered[0].Name != "t1" {
		t.Fatalf("unexpected 1-task order: %+v", ordered)
	}

	// Fast path skips lineage maps internally while public ComputeTaskRecoveryLineage returns non-nil maps.
	lin := ComputeTaskRecoveryLineage(single)
	if lin.SupersededBy == nil || lin.BypassedBy == nil || len(lin.SupersededBy) != 0 || len(lin.BypassedBy) != 0 {
		t.Fatalf("expected non-nil empty lineage maps from public API: %+v", lin)
	}

	// Recovery lineage path still runs when incomplete/superseded metadata is present.
	recSnap := &model.SwarmSnapshot{
		SwarmID:   "swm-rec",
		TaskOrder: []string{"t_old", "t_new"},
		Tasks: map[string]*model.TaskRecord{
			"t_old": {Name: "t_old", Status: model.TaskStatusSuperseded, SupersededBy: []string{"t_new"}},
			"t_new": {Name: "t_new", Status: model.TaskStatusAccepted},
		},
	}
	recLin := ComputeTaskRecoveryLineage(recSnap)
	if recLin.SupersededBy["t_old"] != "t_new" {
		t.Fatalf("expected t_old superseded by t_new, got %+v", recLin)
	}

	stats := ComputeEffectiveTaskStats(recSnap)
	if stats.TotalTasks != 2 || stats.Skipped != 1 || stats.Accepted != 1 || stats.EffectiveTotal != 1 {
		t.Fatalf("unexpected effective stats: %+v", stats)
	}

	// BuildSwarmSummaryWithStats matches BuildSwarmSummaryFromState.
	sumA := BuildSwarmSummaryFromState(recSnap, 1)
	sumB := BuildSwarmSummaryWithStats(recSnap, 1, stats, 0)
	if !reflect.DeepEqual(sumA, sumB) {
		t.Fatalf("summary mismatch: fromState=%+v withStats=%+v", sumA, sumB)
	}
}

func TestComputeEffectiveTaskStats_AcceptedTerminalAndWorkingActiveIgnoreStaleAttention(t *testing.T) {
	snap := &model.SwarmSnapshot{
		SwarmID:   "swm-attn",
		TaskOrder: []string{"t_acc", "t_skip", "t_can", "t_sup", "t_byp", "t_act_work", "t_act_det"},
		Members: map[string]*model.MemberRecord{
			"w1": {Name: "w1", State: model.MemberStateWorking},
			"w2": {Name: "w2", State: "mcp_detached"},
		},
		Attention: []model.AttentionEvent{
			{ID: "att-1", MemberName: "w1", Kind: "mcp_detached", Pending: true},
			{ID: "att-2", MemberName: "w2", Kind: "mcp_detached", Pending: true},
		},
		Tasks: map[string]*model.TaskRecord{
			"t_acc":      {Name: "t_acc", Status: model.TaskStatusAccepted, Assignee: "w1"},
			"t_skip":     {Name: "t_skip", Status: model.TaskStatusSkipped, Assignee: "w1"},
			"t_can":      {Name: "t_can", Status: model.TaskStatusCancelled, Assignee: "w1"},
			"t_sup":      {Name: "t_sup", Status: model.TaskStatusSuperseded, Assignee: "w1"},
			"t_byp":      {Name: "t_byp", Status: model.TaskStatusBypassed, Assignee: "w1"},
			"t_act_work": {Name: "t_act_work", Status: model.TaskStatusActive, Assignee: "w1"},
			"t_act_det":  {Name: "t_act_det", Status: model.TaskStatusActive, Assignee: "w2"},
		},
	}
	stats := ComputeEffectiveTaskStats(snap)
	if stats.Accepted != 1 || stats.Skipped != 4 || stats.Active != 1 || stats.Blocked != 1 {
		t.Fatalf("unexpected effective stats: %+v", stats)
	}
	if stats.AllTaskBuckets["t_acc"] != "ok" || stats.AllTaskBuckets["t_skip"] != "skipped" ||
		stats.AllTaskBuckets["t_can"] != "cancelled" || stats.AllTaskBuckets["t_sup"] != "superseded" ||
		stats.AllTaskBuckets["t_byp"] != "bypassed" || stats.AllTaskBuckets["t_act_work"] != "running" ||
		stats.AllTaskBuckets["t_act_det"] != "blocked" {
		t.Fatalf("unexpected buckets: %+v", stats.AllTaskBuckets)
	}
}
