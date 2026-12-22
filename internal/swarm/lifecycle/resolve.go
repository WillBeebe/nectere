package lifecycle

import (
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ResolveCommit is a detached snapshot selected under the aggregate lock after
// request validation and reservation. It contains no private signing material.
type ResolveCommit struct {
	TaskName, TaskID, ProtocolID, Scope                string
	Expected                                           TaskVersion
	Lease                                              nex.TaskLease
	CoordinatorID, WorkerID, ResolverID, ResolverGrant string
	Outcome, Disposition, Reason, PartialNote          string
	PrimaryDigest, ReportHash                          string
	AttemptHeight, ReturnByHeight                      uint64
	Outputs, FailureOutputs, SuccessorSpecs            []string
	Artifacts                                          map[string]nex.ArtifactRef
	// CloseIncomplete closes the Nexum attempt with an IncompleteReturn while the
	// swarm-level Outcome stays "reject". It is used to retry deterministic
	// infrastructure failures whose witnesses were intentionally never woken:
	// a Nexum "resolve" requires every required witness review, "incomplete" does not.
	CloseIncomplete bool
}

// ResolveReceipt is only returned after protocol commitment, finalization and
// any stored-claim handoff pin check have succeeded. These are ordered writes,
// not an atomic transaction across the stores.
type ResolveReceipt struct {
	FinalHead             string
	FinalizeHeight        uint64
	Result                nex.TaskResult
	IncompleteObligations []string
	AddedPartialSlot      string
	AddedPartialRef       nex.ArtifactRef
}

type ResolveTransition struct {
	Expected                     TaskVersion
	Receipt                      ResolveReceipt
	Outcome, Disposition, Reason string
	SuccessorSpecs               []string
	Now                          time.Time
}

type ResolveResult struct{ Task *model.TaskRecord }

// ApplyResolve rejects stale receipts and projects committed evidence onto a
// detached task. Resource release, attention, reclaim and dispatch stay with
// the aggregate bridge, which retains the operation reservation throughout.
func ApplyResolve(current *model.TaskRecord, in ResolveTransition) (ResolveResult, error) {
	if err := validateResolve(current, in); err != nil {
		return ResolveResult{}, err
	}
	return projectResolve(model.CloneTask(current), in), nil
}

func validateResolve(current *model.TaskRecord, in ResolveTransition) error {
	if !in.Expected.Matches(current) {
		name := ""
		if current != nil {
			name = current.Name
		}
		return fmt.Errorf("task %q state changed concurrently during resolve", name)
	}
	if in.Now.IsZero() {
		return fmt.Errorf("resolve transition requires an explicit timestamp")
	}
	r := in.Receipt
	if r.FinalHead == "" || r.Result.Head != r.FinalHead || r.Result.Lease.TaskID != current.TaskID ||
		r.Result.Lease.ProtocolID != current.ProtocolID || r.Result.Lease.Generation != current.Generation {
		return fmt.Errorf("task %q resolve receipt does not match active attempt", current.Name)
	}
	return nil
}

// projectResolve mutates only a validated owned record or a detached copy.
func projectResolve(rec *model.TaskRecord, in ResolveTransition) ResolveResult {
	r := in.Receipt
	if r.AddedPartialSlot != "" {
		if rec.Artifacts == nil {
			rec.Artifacts = make(map[string]nex.ArtifactRef)
		}
		rec.Artifacts[r.AddedPartialSlot] = r.AddedPartialRef
	}
	result := r.Result
	result.Lease = *model.CloneNexTaskLease(&r.Result.Lease)
	result.Artifacts = slices.Clone(r.Result.Artifacts)
	rec.ProtocolHead = r.FinalHead
	rec.Outcome = result.Outcome
	rec.Result = &result
	rec.ResultHash = nex.Hash(result)
	rec.ResolutionOutcome = in.Outcome
	rec.ResolutionReason = in.Reason
	if in.Outcome == "incomplete" {
		rec.ResolutionDisposition = ""
		rec.SuccessorSpecs = nil
		rec.MissingObligations = slices.Clone(r.IncompleteObligations)
	} else {
		rec.ResolutionDisposition = in.Disposition
		rec.SuccessorSpecs = slices.Clone(in.SuccessorSpecs)
		rec.MissingObligations = nil
	}
	switch result.Outcome {
	case nex.TaskAccepted:
		SetTaskStatus(rec, model.TaskStatusAccepted, in.Now)
	case nex.TaskRejected:
		SetTaskStatus(rec, model.TaskStatusRejected, in.Now)
	default:
		if in.Outcome == "reject" {
			// ResolveCommit.CloseIncomplete: the Nexum attempt closed incomplete, but the
			// coordinator's decision is a retry, so the task stays reclaimable.
			SetTaskStatus(rec, model.TaskStatusRejected, in.Now)
			break
		}
		SetTaskStatus(rec, model.TaskStatusIncomplete, in.Now)
	}
	rec.UpdatedAt = in.Now
	return ResolveResult{Task: rec}
}

// QueueRework records a path-blocked successor without changing generation or
// replacing finalized evidence. The facade has already queued the path request.
func QueueRework(current *model.TaskRecord, caller, assignee string, witnesses []string, reason string, now time.Time) *model.TaskRecord {
	rec := model.CloneTask(current)
	if rec == nil {
		return nil
	}
	SetTaskStatus(rec, model.TaskStatusWaitingPaths, now)
	rec.PendingReclaim = &model.PendingReclaimSpec{Caller: caller, Assignee: assignee, Witnesses: slices.Clone(witnesses), Reason: reason, QueuedAt: now}
	rec.UpdatedAt = now
	return rec
}

// DeferRework makes a rejected task available for a later claim. The retained
// result and generation remain the last finalized attempt until that claim.
func DeferRework(current *model.TaskRecord, reason string, now time.Time, preserveWitnesses bool) *model.TaskRecord {
	rec := model.CloneTask(current)
	if rec == nil {
		return nil
	}
	rec.Lease = nil
	rec.Assignee = ""
	rec.PendingReclaim = nil
	if !preserveWitnesses {
		rec.RequiredWitnesses = nil
	}
	rec.ResolutionReason = reason
	SetTaskStatus(rec, model.TaskStatusUnclaimed, now)
	rec.UpdatedAt = now
	return rec
}
