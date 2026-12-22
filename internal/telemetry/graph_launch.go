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
	promptToInit, promptToFirstAck    DurationHist
	promptUnder250ms, promptUnder1s   atomic.Uint64
	fastStartHits                     atomic.Uint64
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

// PromptToInit records elapsed time from prompt submission to InitSwarm
// registration and counts Turn-0 fast-start hits.
func (m *GraphLaunchMetrics) PromptToInit(d time.Duration, fastStart bool) {
	if !active(m) || d < 0 {
		return
	}
	m.promptToInit.Observe(d)
	if fastStart {
		m.fastStartHits.Add(1)
	}
}

// PromptToFirstAck records user-perceived prompt-to-first-paint latency on
// the initial graph acknowledgment and updates <250ms / <1s threshold counts.
func (m *GraphLaunchMetrics) PromptToFirstAck(d time.Duration, first bool) {
	if !active(m) || !first || d < 0 {
		return
	}
	m.promptToFirstAck.Observe(d)
	if d < 250*time.Millisecond {
		m.promptUnder250ms.Add(1)
	}
	if d < time.Second {
		m.promptUnder1s.Add(1)
	}
}

type GraphLaunchSnapshot struct {
	Launches         uint64                  `json:"root_launches"`
	Subsecond        uint64                  `json:"first_under_one_second"`
	First            DurationHistSnapshot    `json:"first_ack"`
	Provisional      DurationHistSnapshot    `json:"provisional_ack"`
	Authoritative    DurationHistSnapshot    `json:"authoritative_ack"`
	SignedPlanReady  DurationHistSnapshot    `json:"signed_plan_ready"`
	Under100ms       uint64                  `json:"signed_plan_under_100ms"`
	PlanErrors       uint64                  `json:"signed_plan_errors"`
	PlannerLearning  PlannerLearningSnapshot `json:"planner_learning"`
	PromptToInit     DurationHistSnapshot    `json:"prompt_to_init"`
	PromptToFirstAck DurationHistSnapshot    `json:"prompt_to_first_ack"`
	PromptUnder250ms uint64                  `json:"prompt_under_250ms"`
	PromptUnder1s    uint64                  `json:"prompt_under_1s"`
	FastStartHits    uint64                  `json:"fast_start_hits"`
}

func (m *GraphLaunchMetrics) Snapshot() GraphLaunchSnapshot {
	return GraphLaunchSnapshot{
		Launches: m.launches.Load(), Subsecond: m.subsecond.Load(),
		First: m.first.Snapshot(), Provisional: m.provisional.Snapshot(), Authoritative: m.authoritative.Snapshot(),
		SignedPlanReady: m.ready.Snapshot(), Under100ms: m.signed.Load(), PlanErrors: m.missed.Load(),
		PlannerLearning:  m.planner.snapshot(),
		PromptToInit:     m.promptToInit.Snapshot(),
		PromptToFirstAck: m.promptToFirstAck.Snapshot(),
		PromptUnder250ms: m.promptUnder250ms.Load(),
		PromptUnder1s:    m.promptUnder1s.Load(),
		FastStartHits:    m.fastStartHits.Load(),
	}
}
