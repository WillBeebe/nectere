package lifecycle

import (
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

type TaskPlanRegistration struct {
	Name                     string
	Expected                 TaskVersion
	TaskID                   string
	Pinned                   []nex.TaskDependency
	Planned                  bool
	GatesReady, GateMismatch bool
	Now                      time.Time
}

// RegisterTaskPlan projects a successfully committed task specification. The
// plan adapter holds the aggregate lock until the entire chunk is installed.
func (a *Aggregate) RegisterTaskPlan(in TaskPlanRegistration) (*model.TaskRecord, error) {
	rec, err := a.requireTaskVersion(in.Name, in.Expected, 0)
	if err != nil {
		return nil, err
	}
	if rec.PlanRegistered || in.TaskID == "" || in.Now.IsZero() {
		return nil, fmt.Errorf("invalid task plan registration for %q", in.Name)
	}
	rec.PinnedDeps = slices.Clone(in.Pinned)
	rec.TaskID, rec.PlanRegistered = in.TaskID, true
	status := model.TaskStatusUnclaimed
	switch {
	case in.Planned:
		status = model.TaskStatusWaitingDeps
	case len(rec.GateDeps) > 0 && !in.GatesReady:
		status = model.TaskStatusWaitingGate
		if in.GateMismatch {
			status = model.TaskStatusBlocked
		}
	}
	SetTaskStatus(rec, status, in.Now)
	return model.CloneTask(rec), nil
}

func (a *Aggregate) MarkTaskAwaitingDependencies(name string, expected TaskVersion, now time.Time) (*model.TaskRecord, error) {
	rec, err := a.requireTaskVersion(name, expected, 0)
	if err != nil {
		return nil, err
	}
	SetTaskStatus(rec, model.TaskStatusWaitingDeps, now)
	return model.CloneTask(rec), nil
}

func (a *Aggregate) RefreshTaskReadiness(name string, expected TaskVersion, token uint64, pinned []nex.TaskDependency, depsReady, gatesReady, gateMismatch bool, now time.Time) (*model.TaskRecord, bool, error) {
	rec, err := a.requireTaskVersion(name, expected, token)
	if err != nil {
		return nil, false, err
	}
	next, changed := ApplyReadiness(rec, pinned, depsReady, gatesReady, gateMismatch, now)
	if changed {
		a.tasks[name] = next
	} else {
		next = rec
	}
	return model.CloneTask(next), changed, nil
}
