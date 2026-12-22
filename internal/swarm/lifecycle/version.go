// Package lifecycle implements task transitions over detached values. The swarm
// facade retains the aggregate lock and reservations until the state-owner move.
// No transition performs I/O or retains a reference to authoritative state.
package lifecycle

import (
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// TaskVersion fences a receipt against the task observed before external work.
// The legacy owner separately holds the operation reservation across that work.
type TaskVersion struct {
	Generation   uint64
	ProtocolHead string
	Status       string
}

func VersionOf(task *model.TaskRecord) TaskVersion {
	if task == nil {
		return TaskVersion{}
	}
	return TaskVersion{task.Generation, task.ProtocolHead, task.Status}
}

func (v TaskVersion) Matches(task *model.TaskRecord) bool {
	return task != nil && v == VersionOf(task)
}

// SetTaskStatus accounts for the previous phase and records first milestones.
// Callers supply their clock; policy and transitions never read wall time.
func SetTaskStatus(rec *model.TaskRecord, status string, now time.Time) {
	if rec == nil {
		return
	}
	now = now.UTC()
	terminal := func(s string) bool {
		return s == model.TaskStatusAccepted || s == model.TaskStatusRejected || s == model.TaskStatusIncomplete
	}
	if rec.Status == status {
		if rec.PhaseEnteredAt == nil && !terminal(status) {
			entered := now
			rec.PhaseEnteredAt = &entered
		}
	} else {
		if rec.Status != "" && !terminal(rec.Status) && rec.PhaseEnteredAt != nil {
			if rec.PhaseDurationsMs == nil {
				rec.PhaseDurationsMs = make(map[string]int64)
			}
			elapsed := int64(0)
			if !rec.PhaseEnteredAt.IsZero() && !now.IsZero() && now.After(*rec.PhaseEnteredAt) {
				elapsed = max(0, now.Sub(*rec.PhaseEnteredAt).Milliseconds())
			}
			rec.PhaseDurationsMs[rec.Status] += elapsed
		}
		rec.Status = status
		entered := now
		rec.PhaseEnteredAt = &entered
	}
	if status == model.TaskStatusUnclaimed && rec.FirstReadyAt == nil {
		first := now
		rec.FirstReadyAt = &first
	}
	if status == model.TaskStatusActive && rec.ClaimedAt == nil {
		first := now
		rec.ClaimedAt = &first
	}
}
