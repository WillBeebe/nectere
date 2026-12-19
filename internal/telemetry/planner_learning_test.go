package telemetry

import (
	"bytes"
	"encoding/json"
	"reflect"
	"sync"
	"testing"
)

func TestPlannerLearningSnapshot(t *testing.T) {
	metrics := New()
	m := &metrics.GraphLaunch
	for _, outcome := range []string{"used", "offered", "observed", "abstained", "private-goal"} {
		m.ObservePlannerDraft(outcome)
	}
	for _, event := range []string{"stored", "duplicate", "excluded", "invalid", "error", "private-error"} {
		m.ObservePlannerEvent(event)
	}

	m.ObservePlannerComparison(PlannerComparison{TasksKept: 4, EdgesKept: 3})
	m.ObservePlannerComparison(PlannerComparison{TasksKept: 4, EdgesKept: 3, EdgesAdded: 1})
	m.ObservePlannerComparison(PlannerComparison{
		TasksKept: 1, TasksChanged: 2, TasksRemoved: 1, TasksAdded: 3,
		EdgesKept: 1, EdgesRemoved: 2, EdgesAdded: 3,
		AddedRoles: []string{"validate", "validate", "private-node-id"},
	})
	m.ObservePlannerComparison(PlannerComparison{TasksKept: 100, EdgesAdded: -1})
	m.ObservePlannerComparison(PlannerComparison{TasksAdded: 0, AddedRoles: []string{"scope"}})
	snapshot := metrics.Snapshot()
	want := PlannerLearningSnapshot{
		SignedDrafts: 4, Observed: 1, Abstained: 1, Offered: 2, Used: 1,
		VerifiedComparisons: 3, Unchanged: 1, Stored: 1, Duplicate: 1, Excluded: 1, Invalid: 5, Errors: 1,
		TasksKept: 9, TasksChanged: 2, TasksRemoved: 1, TasksAdded: 3,
		EdgesKept: 7, EdgesRemoved: 2, EdgesAdded: 4, AddedRoles: map[string]uint64{"validate": 2},
	}
	b, err := json.Marshal(snapshot)
	if err != nil || bytes.Contains(b, []byte("private-")) {
		t.Fatalf("snapshot failed to encode or leaked private data (error %v)", err)
	}
	var wire struct {
		Launch struct {
			Learning PlannerLearningSnapshot `json:"planner_learning"`
		} `json:"graph_launch_to_ack"`
	}
	if err := json.Unmarshal(b, &wire); err != nil || !reflect.DeepEqual(wire.Launch.Learning, want) {
		t.Fatalf("unexpected planner telemetry %+v, error %v", wire.Launch.Learning, err)
	}

	snapshot.GraphLaunch.PlannerLearning.AddedRoles["validate"] = 0
	if got := m.Snapshot().PlannerLearning; !reflect.DeepEqual(got, want) {
		t.Fatalf("snapshot shared mutable state %+v", got)
	}
}

func TestPlannerLearningDisabled(t *testing.T) {
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "1")
	var metrics GraphLaunchMetrics
	for _, m := range []*GraphLaunchMetrics{nil, &metrics} {
		m.ObservePlannerDraft("used")
		m.ObservePlannerComparison(PlannerComparison{TasksAdded: 1, AddedRoles: []string{"scope"}})
		m.ObservePlannerEvent("stored")
	}
	if got := metrics.Snapshot().PlannerLearning; !reflect.DeepEqual(got, PlannerLearningSnapshot{}) {
		t.Fatalf("disabled telemetry recorded data %+v", got)
	}
}

func TestPlannerLearningConcurrent(t *testing.T) {
	var m GraphLaunchMetrics
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 50 {
				m.ObservePlannerDraft("used")
				m.ObservePlannerComparison(PlannerComparison{TasksAdded: 1, AddedRoles: []string{"scope"}})
				s := m.Snapshot().PlannerLearning
				if s.SignedDrafts != s.Used || s.VerifiedComparisons != s.AddedRoles["scope"] {
					t.Errorf("partial update %+v", s)
					return
				}
			}
		})
	}
	wg.Wait()
	if s := m.Snapshot().PlannerLearning; s.Used != 400 || s.VerifiedComparisons != 400 {
		t.Fatalf("lost events %+v", s)
	}
}
