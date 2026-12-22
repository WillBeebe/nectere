package views

import (
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/views/progress"
	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
)

func IsTaskTerminalStatus(status string) bool {
	return lifecycle.IsTaskTerminalStatus(status)
}

func IsTaskOmittedFromActiveTotal(status string) bool {
	return lifecycle.IsTaskOmittedFromActiveTotal(status)
}

type BypassedTaskInfo = progress.BypassedTaskInfo
type TaskRecoveryLineage = progress.TaskRecoveryLineage

func ComputeTaskRecoveryLineage(st *SwarmSnapshot) TaskRecoveryLineage {
	return progress.ComputeTaskRecoveryLineage(st)
}
func ComputeEffectiveTaskStats(st *SwarmSnapshot) EffectiveTaskStats {
	return progress.ComputeEffectiveTaskStats(st)
}
func OrderedTasksFromSnapshot(st *SwarmSnapshot) []*TaskRecord {
	return progress.OrderedTasksFromSnapshot(st)
}

func DetectOrphanTaskHints(snap *SwarmSnapshot) []OrphanTaskHint {
	if snap == nil || len(snap.Tasks) == 0 {
		return nil
	}
	tasks := OrderedTasksFromSnapshot(snap)

	type acceptedOwner struct {
		name  string
		paths []string
	}
	var accepted []acceptedOwner
	for _, t := range tasks {
		if strings.ToLower(strings.TrimSpace(t.Status)) != TaskStatusAccepted || len(t.OwnedPaths) == 0 {
			continue
		}
		var clean []string
		for _, raw := range t.OwnedPaths {
			if canon, collapsedGlob, err := workspace.SanitizePathPattern(raw); err == nil && !collapsedGlob && canon != "" {
				if !slices.Contains(clean, canon) {
					clean = append(clean, canon)
				}
			} else if err == nil && canon != "" && !slices.Contains(clean, canon) {
				clean = append(clean, canon)
			}
		}
		if len(clean) > 0 {
			accepted = append(accepted, acceptedOwner{name: t.Name, paths: clean})
		}
	}
	if len(accepted) == 0 {
		return nil
	}

	var hints []OrphanTaskHint
	for _, t := range tasks {
		st := strings.ToLower(strings.TrimSpace(t.Status))
		switch st {
		case TaskStatusUnclaimed, TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusWaitingPaths, TaskStatusWaitingHold:
		default:
			continue
		}
		if len(t.OwnedPaths) == 0 {
			continue
		}
		var normOwned []string
		for _, raw := range t.OwnedPaths {
			canon, _, err := workspace.SanitizePathPattern(raw)
			if err != nil || canon == "" {
				normOwned = nil
				break
			}
			if !slices.Contains(normOwned, canon) {
				normOwned = append(normOwned, canon)
			}
		}
		if len(normOwned) == 0 {
			continue
		}

		allCovered := true
		var coveredBy []string
		for _, p := range normOwned {
			pathCovered := false
			for _, owner := range accepted {
				for _, ap := range owner.paths {
					if ap == "." || p == ap || strings.HasPrefix(p, ap+"/") {
						pathCovered = true
						if !slices.Contains(coveredBy, owner.name) {
							coveredBy = append(coveredBy, owner.name)
						}
					}
				}
			}
			if !pathCovered {
				allCovered = false
				break
			}
		}
		if allCovered && len(coveredBy) > 0 {
			hints = append(hints, OrphanTaskHint{
				TaskName:       t.Name,
				Status:         t.Status,
				CoveredByTasks: coveredBy,
				CoveredPaths:   normOwned,
			})
		}
	}
	return hints
}
