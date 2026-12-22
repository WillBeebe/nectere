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
