package lifecycle

import (
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// RecordReclaimIntent records only the durable successor intent of a finalized
// task. It does not replace the signed terminal evidence or issue a new lease.
func (a *Aggregate) RecordReclaimIntent(name string, expected TaskVersion, token uint64, pending *model.PendingReclaimSpec) (*model.TaskRecord, error) {
	rec, err := a.requireTaskVersion(name, expected, token)
	if err != nil {
		return nil, err
	}
	rec.PendingReclaim = model.ClonePendingReclaimSpec(pending)
	return model.CloneTask(rec), nil
}

// MarkWitnessWakeSkipped records that the current report intentionally did not
// wake its required witnesses, so liveness checks must not treat them as stalled.
func (a *Aggregate) MarkWitnessWakeSkipped(name string, expected TaskVersion, token uint64) (*model.TaskRecord, error) {
	rec, err := a.requireTaskVersion(name, expected, token)
	if err != nil {
		return nil, err
	}
	rec.WitnessWakeSkipped = true
	return model.CloneTask(rec), nil
}

func (a *Aggregate) PrepareTaskReclaim(name string, expected TaskVersion, token uint64, preserveWitnesses bool) (*model.TaskRecord, error) {
	rec, err := a.requireTaskVersion(name, expected, token)
	if err != nil {
		return nil, err
	}
	if !preserveWitnesses {
		rec.RequiredWitnesses = nil
	}
	return model.CloneTask(rec), nil
}

func (a *Aggregate) ClearTaskCalibration(name string, expected TaskVersion, token uint64) (*model.TaskRecord, error) {
	rec, err := a.requireTaskVersion(name, expected, token)
	if err != nil {
		return nil, err
	}
	rec.PriorSplitCalibration = ""
	rec.PriorSplitApprovers = nil
	rec.PriorSplitGeneration = 0
	return model.CloneTask(rec), nil
}

func (a *Aggregate) ReroutePendingReclaim(name string, expected TaskVersion, assignee string, preserveWitnesses bool) (*model.TaskRecord, error) {
	rec, err := a.requireTaskVersion(name, expected, 0)
	if err != nil {
		return nil, err
	}
	if rec.PendingReclaim != nil {
		rec.PendingReclaim.Assignee = assignee
		if !preserveWitnesses {
			rec.PendingReclaim.Witnesses = nil
		}
	}
	return model.CloneTask(rec), nil
}

func (a *Aggregate) AbandonPendingReclaim(name string, expected TaskVersion, now time.Time) (*model.TaskRecord, error) {
	rec, err := a.requireTaskVersion(name, expected, 0)
	if err != nil {
		return nil, err
	}
	SetTaskStatus(rec, model.TaskStatusRejected, now)
	rec.PendingReclaim = nil
	rec.UpdatedAt = now
	return model.CloneTask(rec), nil
}

// MarkTaskFinalReheatGranted records durable usage of a task's single automatic
// final-model re-heat escalation upon rework exhaustion.
func (a *Aggregate) MarkTaskFinalReheatGranted(name string, expected TaskVersion, token uint64) (*model.TaskRecord, error) {
	rec, err := a.requireTaskVersion(name, expected, token)
	if err != nil {
		return nil, err
	}
	rec.FinalReheatGranted = true
	return model.CloneTask(rec), nil
}
