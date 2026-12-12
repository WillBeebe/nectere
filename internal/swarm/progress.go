package swarm

import (
	"github.com/WillBeebe/nectere/internal/swarm/views"
)

type BypassedTaskInfo = views.BypassedTaskInfo

type TaskRecoveryLineage = views.TaskRecoveryLineage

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
