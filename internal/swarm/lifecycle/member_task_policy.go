package lifecycle

import (
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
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

// ActiveAssignment contains the scope of an assignee's current work. Unlike
// the annealing context, completed reports and proposed work are excluded.
type ActiveAssignment struct {
	Name, RequiredAgent, Purpose, CostTier string
	ReadOnly                               bool
}

func (a *Aggregate) ActiveAssignments(memberName string) []ActiveAssignment {
	var out []ActiveAssignment
	for _, t := range a.tasks {
		if t != nil && t.Status == model.TaskStatusActive && t.Assignee == memberName {
			out = append(out, ActiveAssignment{t.Name, t.RequiredAgent, t.Purpose, t.CostTier, t.ReadOnly})
		}
	}
	return out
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

// IsReworkTaskForMember reports whether taskName or any active/reported/reviewed task
// assigned to memberName is a gen>=2 rework task (or rejected gen>=1 rework candidate).
func (a *Aggregate) IsReworkTaskForMember(memberName, taskName string) bool {
	if a == nil {
		return false
	}
	checkTask := func(t *model.TaskRecord) bool {
		if t == nil {
			return false
		}
		if t.Generation >= 2 {
			return true
		}
		return t.Status == model.TaskStatusRejected && t.Generation >= 1
	}
	if tn := model.SanitizeName(taskName); tn != "" {
		if checkTask(a.tasks[tn]) {
			return true
		}
	}
	if raw := strings.TrimSpace(taskName); raw != "" {
		if checkTask(a.tasks[raw]) {
			return true
		}
	}
	for _, tn := range a.taskOrder {
		t := a.tasks[tn]
		if t == nil || t.Assignee != memberName {
			continue
		}
		switch t.Status {
		case model.TaskStatusActive, model.TaskStatusReported, model.TaskStatusReviewed:
			if t.Generation >= 2 {
				return true
			}
		}
	}
	return false
}

// MemberPriorTaskWasReadOnly reports whether memberName's most recently leased task was read_only.
func (a *Aggregate) MemberPriorTaskWasReadOnly(memberName string) bool {
	if a == nil {
		return false
	}
	mem := a.members[memberName]
	if mem == nil {
		return false
	}
	if mem.HasLeasedTask {
		return mem.LastTaskReadOnly
	}
	var latest *model.TaskRecord
	var latestTS time.Time
	for _, tn := range a.taskOrder {
		t := a.tasks[tn]
		if t == nil || t.Assignee != mem.Name {
			continue
		}
		ts := t.UpdatedAt
		if t.ClaimedAt != nil && t.ClaimedAt.After(ts) {
			ts = *t.ClaimedAt
		}
		if latest == nil || ts.After(latestTS) {
			latest = t
			latestTS = ts
		}
	}
	return latest != nil && latest.ReadOnly
}
