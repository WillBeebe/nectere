package lifecycle

import (
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func (a *Aggregate) ApplyWitnessSwap(name string, token uint64, transition WitnessSwapTransition) (*model.TaskRecord, error) {
	current, err := a.requireTaskVersion(name, transition.Expected, token)
	if err != nil {
		return nil, err
	}
	next, err := ApplyWitnessSwap(current, transition)
	if err != nil {
		return nil, err
	}
	a.tasks[name] = next
	return model.CloneTask(next), nil
}
func (a *Aggregate) TouchTask(name string, token uint64, expected TaskVersion, now time.Time) (*model.TaskRecord, error) {
	current, err := a.requireTaskVersion(name, expected, token)
	if err != nil {
		return nil, err
	}
	next, err := TouchTask(current, expected, now)
	if err != nil {
		return nil, err
	}
	a.tasks[name] = next
	return model.CloneTask(next), nil
}

// RewritePreClaimTaskWitnesses updates RequiredWitnesses and/or PendingReclaim.Witnesses
// on a pre-claim task before a retiring verifier is killed.
func (a *Aggregate) RewritePreClaimTaskWitnesses(name string, reqWitnesses []string, updateReq bool, pendingWitnesses []string, updatePending bool, now time.Time) (*model.TaskRecord, bool) {
	if a == nil || (!updateReq && !updatePending) {
		return nil, false
	}
	task := a.tasks[name]
	if task == nil {
		return nil, false
	}
	changed := false
	if updateReq {
		task.RequiredWitnesses = slices.Clone(reqWitnesses)
		changed = true
	}
	if updatePending && task.PendingReclaim != nil {
		task.PendingReclaim.Witnesses = slices.Clone(pendingWitnesses)
		changed = true
	}
	if !changed {
		return nil, false
	}
	if !now.IsZero() {
		task.UpdatedAt = now
	}
	return model.CloneTask(task), true
}
