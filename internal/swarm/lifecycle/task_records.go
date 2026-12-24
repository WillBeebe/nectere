package lifecycle

import (
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// RestoreTasks transfers a durable projection at initial load or hydration.
// Runtime changes use named commands; callers must discard the source records.
func (a *Aggregate) RestoreTasks(tasks map[string]*model.TaskRecord, order []string) {
	a.tasks = cloneTasks(tasks)
	a.taskOrder = slices.Clone(order)
}

func cloneTasks(tasks map[string]*model.TaskRecord) map[string]*model.TaskRecord {
	if tasks == nil {
		return nil
	}
	out := make(map[string]*model.TaskRecord, len(tasks))
	for name, task := range tasks {
		out[name] = model.CloneTask(task)
	}
	return out
}

func (a *Aggregate) Task(name string) *model.TaskRecord { return model.CloneTask(a.tasks[name]) }
func (a *Aggregate) LookupTask(name string) (*model.TaskRecord, bool) {
	task, ok := a.tasks[name]
	return model.CloneTask(task), ok
}
func (a *Aggregate) HasTask(name string) bool            { _, ok := a.tasks[name]; return ok }
func (a *Aggregate) Tasks() map[string]*model.TaskRecord { return cloneTasks(a.tasks) }
func (a *Aggregate) TaskOrder() []string                 { return slices.Clone(a.taskOrder) }
func (a *Aggregate) TaskCount() int                      { return len(a.tasks) }

// HasWritableOwnedPaths reports without cloning whether any non-read-only task declares owned_paths.
func (a *Aggregate) HasWritableOwnedPaths() bool {
	if a == nil {
		return false
	}
	for _, task := range a.tasks {
		if task != nil && !task.ReadOnly && len(task.OwnedPaths) > 0 {
			return true
		}
	}
	return false
}

// MatchesTaskVersion checks an off-lock observation without copying the record.
func (a *Aggregate) MatchesTaskVersion(name string, expected TaskVersion) bool {
	return expected.Matches(a.tasks[name])
}

// requireTaskVersion is used only by named owner commands. A zero token allows
// an unreserved command only when no operation is in flight for the task.
func (a *Aggregate) requireTaskVersion(name string, expected TaskVersion, token uint64) (*model.TaskRecord, error) {
	task := a.tasks[name]
	if task == nil || !expected.Matches(task) {
		return nil, fmt.Errorf("task %q state changed before command", name)
	}
	if a.operations.Token(name) != token {
		return nil, fmt.Errorf("task %q operation reservation changed before command", name)
	}
	return task, nil
}

// DeclareTasks installs a validated batch atomically, before plan anchoring.
func (a *Aggregate) DeclareTasks(tasks []*model.TaskRecord) error {
	seen := make(map[string]bool, len(tasks))
	for _, task := range tasks {
		if task == nil || task.Name == "" || a.HasTask(task.Name) || seen[task.Name] {
			return fmt.Errorf("invalid or duplicate task declaration")
		}
		seen[task.Name] = true
	}
	if a.tasks == nil {
		a.tasks = make(map[string]*model.TaskRecord)
	}
	for _, task := range tasks {
		a.tasks[task.Name] = model.CloneTask(task)
		a.taskOrder = append(a.taskOrder, task.Name)
	}
	return nil
}

// RollbackUnregisteredTasks removes only declarations whose plan commitment
// did not succeed. Successfully anchored tasks survive a partial batch failure.
func (a *Aggregate) RollbackUnregisteredTasks(names []string) {
	removed := make(map[string]bool)
	for _, name := range names {
		if task := a.tasks[name]; task != nil && !task.PlanRegistered && a.operations.Token(name) == 0 {
			delete(a.tasks, name)
			removed[name] = true
		}
	}
	a.taskOrder = slices.DeleteFunc(a.taskOrder, func(name string) bool { return removed[name] })
}

// SetTaskGraphDifficultyPrior updates a task's GraphDifficultyPrior and UpdatedAt timestamp.
func (a *Aggregate) SetTaskGraphDifficultyPrior(name string, prior int, now time.Time) (*model.TaskRecord, bool) {
	if a == nil {
		return nil, false
	}
	task := a.tasks[name]
	if task == nil {
		return nil, false
	}
	task.GraphDifficultyPrior = prior
	if !now.IsZero() {
		task.UpdatedAt = now
	}
	return model.CloneTask(task), true
}

// SetTaskRecheckTarget binds an in-place Vestigium target claim ID and Eventum
// RepairKey onto a task so settlement avoids creating an orphan claim node.
func (a *Aggregate) SetTaskRecheckTarget(name, targetClaimID, repairKey string, now time.Time) (*model.TaskRecord, bool) {
	if a == nil {
		return nil, false
	}
	task := a.tasks[name]
	if task == nil {
		return nil, false
	}
	task.RecheckTargetClaimID = targetClaimID
	task.RecheckRepairKey = repairKey
	if !now.IsZero() {
		task.UpdatedAt = now
	}
	return model.CloneTask(task), true
}
