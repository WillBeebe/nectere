package telemetry

import (
	"sync/atomic"
	"time"
)

// Launch-to-ack uses only the daemon clock. Browser upload and time spent
// waiting for an observer are included. Missing acknowledgments remain in launches.
type GraphLaunchMetrics struct {
	launches, subsecond               atomic.Uint64
	first, provisional, authoritative DurationHist
	signed, missed                    atomic.Uint64
	ready                             DurationHist
	planner                           plannerLearning
}

// SignedPlan runs on the daemon clock from InitSwarm entry until the
// coordination store returns executable roots. Browser timing is independent.
func (m *GraphLaunchMetrics) SignedPlan(d time.Duration, ok bool) {
	if !active(m) {
		return
	}
	if !ok {
		m.missed.Add(1)
		return
	}
	m.ready.Observe(d)
	if d < 100*time.Millisecond {
		m.signed.Add(1)
	}
}

func (m *GraphLaunchMetrics) Start() {
	if active(m) {
		m.launches.Add(1)
	}
}

func (m *GraphLaunchMetrics) Ack(d time.Duration, provisional, first bool) {
	if !active(m) {
		return
	}
	if first {
		m.first.Observe(d)
		if d < time.Second {
			m.subsecond.Add(1)
		}
	}
	if provisional {
		m.provisional.Observe(d)
	} else {
		m.authoritative.Observe(d)
	}
}

type GraphLaunchSnapshot struct {
	Launches        uint64                  `json:"root_launches"`
	Subsecond       uint64                  `json:"first_under_one_second"`
	First           DurationHistSnapshot    `json:"first_ack"`
	Provisional     DurationHistSnapshot    `json:"provisional_ack"`
	Authoritative   DurationHistSnapshot    `json:"authoritative_ack"`
	SignedPlanReady DurationHistSnapshot    `json:"signed_plan_ready"`
	Under100ms      uint64                  `json:"signed_plan_under_100ms"`
	PlanErrors      uint64                  `json:"signed_plan_errors"`
	PlannerLearning PlannerLearningSnapshot `json:"planner_learning"`
}

func (m *GraphLaunchMetrics) Snapshot() GraphLaunchSnapshot {
	return GraphLaunchSnapshot{
		Launches: m.launches.Load(), Subsecond: m.subsecond.Load(),
		First: m.first.Snapshot(), Provisional: m.provisional.Snapshot(), Authoritative: m.authoritative.Snapshot(),
		SignedPlanReady: m.ready.Snapshot(), Under100ms: m.signed.Load(), PlanErrors: m.missed.Load(),
		PlannerLearning: m.planner.snapshot(),
	}
}
