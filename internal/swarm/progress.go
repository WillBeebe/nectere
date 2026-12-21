package swarm

import (
	"slices"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/views"
	"github.com/WillBeebe/nectere/v2/internal/swarm/views/progress"
)

type BypassedTaskInfo = views.BypassedTaskInfo

type TaskRecoveryLineage = views.TaskRecoveryLineage

type Outcome = progress.Outcome

func outcomeDependenciesCurrent(s *SwarmSnapshot, t *TaskRecord) bool {
	if ready, mismatch := lifecycle.EvaluateGates(s.Accords, t); !ready || mismatch {
		return false
	}
	if len(t.PendingDeps) == 0 {
		return true
	}
	pins, ready, _, _, err := lifecycle.ResolveDependencies(s.Tasks, t)
	if err != nil || !ready || len(pins) != len(t.PinnedDeps) {
		return false
	}
	for _, pin := range pins {
		if !slices.Contains(t.PinnedDeps, pin) {
			return false
		}
	}
	return true
}

// BuildOutcome is a snapshot-only view. Use OutcomeForCaller for a scoped
// view that can include recently observed external effect receipts.
func BuildOutcome(s *SwarmSnapshot, stats EffectiveTaskStats) Outcome {
	return buildOutcome(s, stats, nil)
}

func buildOutcome(s *SwarmSnapshot, stats EffectiveTaskStats, deliveries []progress.OutcomeDelivery) Outcome {
	return progress.BuildOutcome(s, stats, progress.OutcomeInputs{
		AssignmentGap:       assignmentGap(s),
		Escalatable:         IsEscalatableAttentionKind,
		DependenciesCurrent: outcomeDependenciesCurrent,
		Deliveries:          deliveries,
	})
}

func IsTaskTerminalStatus(status string) bool { return views.IsTaskTerminalStatus(status) }

func IsTaskOmittedFromActiveTotal(status string) bool {
	return views.IsTaskOmittedFromActiveTotal(status)
}

func orderedTasksFromSnapshot(snap *SwarmSnapshot) []*TaskRecord {
	return views.OrderedTasksFromSnapshot(snap)
}

func ComputeTaskRecoveryLineage(snap *SwarmSnapshot) TaskRecoveryLineage {
	return views.ComputeTaskRecoveryLineage(snap)
}

func ComputeEffectiveTaskStats(snap *SwarmSnapshot) EffectiveTaskStats {
	return views.ComputeEffectiveTaskStats(snap)
}

func DetectOrphanTaskHints(snap *SwarmSnapshot) []OrphanTaskHint {
	return views.DetectOrphanTaskHints(snap)
}
