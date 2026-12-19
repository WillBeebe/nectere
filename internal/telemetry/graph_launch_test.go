package telemetry

import (
	"testing"
	"time"
)

func TestSignedPlanThreshold(t *testing.T) {
	var m GraphLaunchMetrics
	m.SignedPlan(99*time.Millisecond, true)
	m.SignedPlan(100*time.Millisecond, true)
	m.SignedPlan(time.Millisecond, false)
	s := m.Snapshot()
	if s.SignedPlanReady.Count != 2 || s.Under100ms != 1 || s.PlanErrors != 1 || s.First.Count != 0 {
		t.Fatalf("unexpected signed plan counters %+v", s)
	}
}
