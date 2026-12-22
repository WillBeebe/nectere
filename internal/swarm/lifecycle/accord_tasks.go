package lifecycle

import (
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func (a *Aggregate) ReconcileGateTask(name, gate string, now time.Time) (GateDecision, error) {
	task := a.tasks[name]
	if task == nil || a.operations.Token(name) != 0 {
		return GateUnchanged, nil
	}
	decision := a.accords.EvaluateTask(task, gate)
	next, err := ApplyGateTask(task, VersionOf(task), decision, now)
	if err != nil || next == nil {
		return GateUnchanged, err
	}
	a.tasks[name] = next
	return decision, nil
}

// RefuseGateEvidence validates the whole refusal set under one swarm lock. A
// claim whose external commitment is in flight must keep every candidate intact.
func (a *Aggregate) RefuseGateEvidence(names []string, gate, winningOption string, now time.Time) ([]string, error) {
	var affected []string
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		task := a.tasks[name]
		if seen[name] || task == nil {
			continue
		}
		seen[name] = true
		switch task.Status {
		case model.TaskStatusUnclaimed, model.TaskStatusWaitingDeps, model.TaskStatusWaitingGate:
			if a.operations.Token(name) != 0 {
				return nil, fmt.Errorf("accord %q refusal deferred: task %q has another operation already in progress", gate, name)
			}
			affected = append(affected, name)
		}
	}
	for _, name := range affected {
		task := a.tasks[name]
		SetTaskStatus(task, model.TaskStatusBlocked, now)
		task.ResolutionDisposition = "refuse"
		task.ResolutionReason = fmt.Sprintf("refused by decided Accord %q (option=%s)", gate, winningOption)
		task.UpdatedAt = now
	}
	return affected, nil
}
