package lifecycle

import (
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// SetTaskReviewSlotState updates durable P2A review-slot metadata on task name
// without disturbing task status, generation, protocol head, or existing reviews.
func (a *Aggregate) SetTaskReviewSlotState(name string, state *model.ReviewSlotTaskState, subjectDigest, settlementDigest string) (*model.TaskRecord, error) {
	current, ok := a.tasks[name]
	if !ok {
		return nil, fmt.Errorf("task %q not found", name)
	}
	next := model.CloneTask(current)
	next.ReviewSlotState = model.CloneReviewSlotTaskState(state)
	if state == nil {
		next.ReviewSubjectDigest = ""
		next.ReviewSlotSettlementDigest = ""
	} else {
		if subjectDigest != "" {
			next.ReviewSubjectDigest = subjectDigest
		}
		if settlementDigest != "" {
			next.ReviewSlotSettlementDigest = settlementDigest
		}
	}
	a.tasks[name] = next
	return model.CloneTask(next), nil
}

// ApplyInPlaceSlotRepair replaces oldWitness with newWitness inside task.RequiredWitnesses
// for a confirmed-lost/released/revoked review slot on the SAME WorkGeneration,
// SAME ProtocolID, SAME ReportHash, and SAME ReviewSubject, preserving all
// sibling verdicts in task.Reviews unchanged.
func (a *Aggregate) ApplyInPlaceSlotRepair(name string, token uint64, expected TaskVersion, oldWitness, newWitness string, state *model.ReviewSlotTaskState, now time.Time) (*model.TaskRecord, error) {
	current, err := a.requireTaskVersion(name, expected, token)
	if err != nil {
		return nil, err
	}
	if current.Status != model.TaskStatusReported && current.Status != model.TaskStatusReviewed {
		return nil, fmt.Errorf("task %q is not in reviewable status (%s)", name, current.Status)
	}
	idx := slices.Index(current.RequiredWitnesses, oldWitness)
	if idx < 0 {
		return nil, fmt.Errorf("witness @%s is not currently assigned on task %q", oldWitness, name)
	}
	if slices.ContainsFunc(current.Reviews, func(r model.ReviewRecord) bool { return r.Witness == oldWitness }) {
		return nil, fmt.Errorf("witness @%s already recorded a verdict on task %q", oldWitness, name)
	}
	if slices.Contains(current.RequiredWitnesses, newWitness) {
		return nil, fmt.Errorf("replacement @%s is already assigned on task %q", newWitness, name)
	}
	next := model.CloneTask(current)
	next.RequiredWitnesses[idx] = newWitness
	next.ReviewSlotState = model.CloneReviewSlotTaskState(state)
	if state != nil && state.SubjectDigest != "" {
		next.ReviewSubjectDigest = state.SubjectDigest
	}
	next.UpdatedAt = now
	a.tasks[name] = next
	return model.CloneTask(next), nil
}

// RestoreTaskReviewSlotRepair rolls back an in-memory ApplyInPlaceSlotRepair
// mutation if durable state persistence fails before publishing any repair
// receipt or event.
func (a *Aggregate) RestoreTaskReviewSlotRepair(name string, token uint64, prev *model.TaskRecord) error {
	if prev == nil {
		return fmt.Errorf("cannot restore nil task snapshot for %q", name)
	}
	if token == 0 || a.operations.Token(name) != token {
		return fmt.Errorf("task %q operation reservation changed before rollback", name)
	}
	a.tasks[name] = model.CloneTask(prev)
	return nil
}

// ApplyReviewSafetyHold places task on visible WaitingHold due to a credible
// late authenticated dissent or revocation while preserving PreHoldStatus,
// Reviews, and durable ReviewSlotState (with SafetyHold=true).
func (a *Aggregate) ApplyReviewSafetyHold(name string, reason string, state *model.ReviewSlotTaskState, now time.Time) (*model.TaskRecord, error) {
	current, ok := a.tasks[name]
	if !ok {
		return nil, fmt.Errorf("task %q not found", name)
	}
	next := model.CloneTask(current)
	isTerminal := next.Status == model.TaskStatusAccepted ||
		next.Status == model.TaskStatusRejected ||
		next.Status == model.TaskStatusIncomplete ||
		next.Status == model.TaskStatusSkipped ||
		next.Status == model.TaskStatusCancelled ||
		next.Status == model.TaskStatusSuperseded ||
		next.Status == model.TaskStatusBypassed
	if !isTerminal && next.Status != model.TaskStatusWaitingHold {
		next.PreHoldStatus = next.Status
		SetTaskStatus(next, model.TaskStatusWaitingHold, now)
	}
	next.HoldReason = reason
	next.ReviewSlotState = model.CloneReviewSlotTaskState(state)
	next.UpdatedAt = now
	a.tasks[name] = next
	return model.CloneTask(next), nil
}
