package lifecycle

import (
	"strings"

	"github.com/WillBeebe/nectere/internal/swarm/model"
)

// TaskCostContext contains only the values needed by model routing. It never
// copies artifacts, receipts, protocols, member records or mutable owner state.
type TaskCostContext struct {
	ReadOnly bool
	CostTier string
}
type MemberTaskContext struct {
	Requested bool
	Selected  *TaskCostContext
	Prefix    []TaskCostContext
}

func taskCostContext(task *model.TaskRecord) *TaskCostContext {
	if task == nil {
		return nil
	}
	return &TaskCostContext{task.ReadOnly, task.CostTier}
}
func (a *Aggregate) MemberTaskContext(memberName, taskName, prefix string) MemberTaskContext {
	if raw := strings.TrimSpace(taskName); raw != "" {
		task := a.tasks[model.SanitizeName(raw)]
		if task == nil {
			task = a.tasks[raw]
		}
		if task != nil {
			return MemberTaskContext{Requested: true, Selected: taskCostContext(task)}
		}
	}
	var selected *model.TaskRecord
	consider := func(task *model.TaskRecord) bool {
		if task == nil || task.Assignee != memberName {
			return false
		}
		if task.Status == model.TaskStatusActive {
			selected = task
			return true
		}
		if selected == nil && (task.Status == model.TaskStatusReported || task.Status == model.TaskStatusReviewed) {
			selected = task
		}
		return false
	}
	for _, name := range a.taskOrder {
		if consider(a.tasks[name]) {
			break
		}
	}
	if selected == nil {
		for _, task := range a.tasks {
			if consider(task) {
				break
			}
		}
	}
	if selected != nil {
		return MemberTaskContext{Selected: taskCostContext(selected)}
	}
	var out MemberTaskContext
	prefix = model.SanitizeName(prefix)
	if prefix == "" {
		return out
	}
	for _, task := range a.tasks {
		if task == nil || task.Assignee != "" || !strings.HasPrefix(task.Name, prefix) {
			continue
		}
		switch task.Status {
		case model.TaskStatusUnclaimed, model.TaskStatusWaitingDeps, model.TaskStatusWaitingGate, model.TaskStatusWaitingPaths:
			out.Prefix = append(out.Prefix, TaskCostContext{task.ReadOnly, task.CostTier})
		}
	}
	return out
}
func (a *Aggregate) ActiveMemberTaskGeneration(memberName, taskName string) uint64 {
	if raw := strings.TrimSpace(taskName); raw != "" {
		for _, name := range []string{model.SanitizeName(raw), raw} {
			if task := a.tasks[name]; task != nil && task.Generation > 0 {
				return task.Generation
			}
		}
	}
	var generation uint64
	for _, name := range a.taskOrder {
		task := a.tasks[name]
		if task == nil || task.Assignee != memberName {
			continue
		}
		switch task.Status {
		case model.TaskStatusActive, model.TaskStatusReported, model.TaskStatusReviewed:
			generation = max(generation, task.Generation)
		}
	}
	return generation
}
