package telemetry

import (
	"maps"
	"strings"
	"sync"
)

// PlannerLearningSnapshot contains daemon-lifetime totals. Comparisons describe
// the coordinator's final graph. A stored lesson counts a new example, not a
// claim that applying it would improve subsequent drafts.
type PlannerLearningSnapshot struct {
	SignedDrafts uint64 `json:"signed_drafts"`
	Observed     uint64 `json:"observed"`
	Abstained    uint64 `json:"abstained"`
	Offered      uint64 `json:"offered"`
	Used         uint64 `json:"used"`

	VerifiedComparisons uint64 `json:"verified_comparisons"`
	Unchanged           uint64 `json:"unchanged"`
	Stored              uint64 `json:"stored"`
	Duplicate           uint64 `json:"duplicate"`
	Excluded            uint64 `json:"excluded"`
	Invalid             uint64 `json:"invalid"`
	Errors              uint64 `json:"errors"`

	TasksKept    uint64            `json:"tasks_kept"`
	TasksChanged uint64            `json:"tasks_changed"`
	TasksRemoved uint64            `json:"tasks_removed"`
	TasksAdded   uint64            `json:"tasks_added"`
	EdgesKept    uint64            `json:"edges_kept"`
	EdgesRemoved uint64            `json:"edges_removed"`
	EdgesAdded   uint64            `json:"edges_added"`
	AddedRoles   map[string]uint64 `json:"added_roles,omitempty"`
}

// Keep all counters from a single comparison consistent in a snapshot.
type plannerLearning struct {
	mu     sync.Mutex
	counts PlannerLearningSnapshot
}

func (p *plannerLearning) snapshot() PlannerLearningSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.counts
	s.AddedRoles = maps.Clone(s.AddedRoles)
	return s
}

// ObservePlannerDraft records one signed draft. Offered includes used drafts
// and proposals that were only evaluated in shadow mode.
func (m *GraphLaunchMetrics) ObservePlannerDraft(outcome string) {
	if !active(m) {
		return
	}
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	s := &m.planner.counts
	switch outcome {
	case "used":
		s.Used++
		s.Offered++
	case "offered":
		s.Offered++
	case "abstained":
		s.Abstained++
	case "observed":
		s.Observed++
	default:
		s.Invalid++
		return
	}
	s.SignedDrafts++
}

// PlannerComparison describes a verified draft and its final graph. Include
// each direct edge once. AddedRoles is optional, with at most one role per
// added task. Unrecognized roles never become telemetry labels.
type PlannerComparison struct {
	TasksKept, TasksChanged, TasksRemoved, TasksAdded int
	EdgesKept, EdgesRemoved, EdgesAdded               int
	AddedRoles                                        []string
}

func (m *GraphLaunchMetrics) ObservePlannerComparison(c PlannerComparison) {
	if !active(m) {
		return
	}
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	s := &m.planner.counts
	if min(c.TasksKept, c.TasksChanged, c.TasksRemoved, c.TasksAdded, c.EdgesKept, c.EdgesRemoved, c.EdgesAdded) < 0 || len(c.AddedRoles) > c.TasksAdded {
		s.Invalid++
		return
	}
	s.VerifiedComparisons++
	if c.TasksChanged == 0 && c.TasksRemoved == 0 && c.TasksAdded == 0 && c.EdgesRemoved == 0 && c.EdgesAdded == 0 {
		s.Unchanged++
	}
	s.TasksKept += uint64(c.TasksKept)
	s.TasksChanged += uint64(c.TasksChanged)
	s.TasksRemoved += uint64(c.TasksRemoved)
	s.TasksAdded += uint64(c.TasksAdded)
	s.EdgesKept += uint64(c.EdgesKept)
	s.EdgesRemoved += uint64(c.EdgesRemoved)
	s.EdgesAdded += uint64(c.EdgesAdded)
	for _, role := range c.AddedRoles {
		switch role {
		case "scope", "survey", "design", "diagnose", "repair", "measure", "validate", "compare", "explain", "synthesize":
			if s.AddedRoles == nil {
				s.AddedRoles = make(map[string]uint64)
			}
			// A role can be a substring of a longer private identifier.
			s.AddedRoles[strings.Clone(role)]++
		}
	}
}

// ObservePlannerEvent records persistence outcomes and failures separately
// from graph comparisons. It never retains event text.
func (m *GraphLaunchMetrics) ObservePlannerEvent(event string) {
	if !active(m) {
		return
	}
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	s := &m.planner.counts
	switch event {
	case "stored":
		s.Stored++
	case "duplicate":
		s.Duplicate++
	case "excluded":
		s.Excluded++
	case "error":
		s.Errors++
	default: // "invalid" or an unrecognized event
		s.Invalid++
	}
}
