package lifecycle

import (
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

type ChildTaskAttachment struct {
	Expected                     TaskVersion
	TaskID, Worker, ChildSwarmID string
	Grant                        model.DelegationGrant
	Now                          time.Time
}

func (a *Aggregate) AttachChildTask(name string, token uint64, cmd ChildTaskAttachment) (*model.TaskRecord, error) {
	t, err := a.requireTaskVersion(name, cmd.Expected, token)
	if err != nil {
		return nil, err
	}
	if t.Status != model.TaskStatusActive || t.TaskID != cmd.TaskID || t.Assignee != cmd.Worker || t.Lease == nil || t.Lease.Generation != cmd.Expected.Generation {
		return nil, fmt.Errorf("parent task %q changed while attaching child", name)
	}
	if cmd.Grant.ParentTaskID != t.TaskID || cmd.Grant.ParentGeneration != t.Generation || cmd.Grant.ChildSwarmID != cmd.ChildSwarmID {
		return nil, fmt.Errorf("child grant does not bind parent task %q", name)
	}
	if !slices.Contains(t.ChildSwarmIDs, cmd.ChildSwarmID) {
		t.ChildSwarmIDs = append(t.ChildSwarmIDs, cmd.ChildSwarmID)
	}
	t.DelegatedChildSwarmID = cmd.ChildSwarmID
	t.UpdatedAt = cmd.Now
	return model.CloneTask(t), nil
}

type ChildTaskRollup struct {
	Expected              TaskVersion
	Rollup                model.ChildSwarmProofRollup
	RollupRef, ArchiveRef nex.ArtifactRef
}

func (a *Aggregate) AttachChildTaskRollup(name string, token uint64, cmd ChildTaskRollup) (*model.TaskRecord, error) {
	t, err := a.requireTaskVersion(name, cmd.Expected, token)
	if err != nil {
		return nil, err
	}
	if t.TaskID != cmd.Rollup.ParentTaskID || t.Generation != cmd.Rollup.ParentGeneration {
		return nil, fmt.Errorf("rollup parent task changed while attaching child %q", cmd.Rollup.ChildSwarmID)
	}
	child := cmd.Rollup.ChildSwarmID
	if !slices.Contains(t.ChildSwarmIDs, child) {
		t.ChildSwarmIDs = append(t.ChildSwarmIDs, child)
	}
	if t.Artifacts == nil {
		t.Artifacts = map[string]nex.ArtifactRef{}
	}
	t.Artifacts["child_rollup:"+child] = cmd.RollupRef
	if cmd.ArchiveRef.Digest != "" {
		t.Artifacts["remote_proof_archive:"+child] = cmd.ArchiveRef
	}
	if !slices.Contains(t.ChildRollupDigests, cmd.RollupRef.Digest) {
		t.ChildRollupDigests = append(t.ChildRollupDigests, cmd.RollupRef.Digest)
	}
	return model.CloneTask(t), nil
}

type PrunedChildTask struct {
	Expected             TaskVersion
	TaskID, ChildSwarmID string
	Now                  time.Time
}

func (a *Aggregate) RecordPrunedChild(name string, token uint64, cmd PrunedChildTask) (*model.TaskRecord, error) {
	t, err := a.requireTaskVersion(name, cmd.Expected, token)
	if err != nil {
		return nil, err
	}
	if t.TaskID != cmd.TaskID {
		return nil, fmt.Errorf("pruned child parent task identity changed")
	}
	if t.DelegatedChildSwarmID == cmd.ChildSwarmID {
		t.DelegatedChildSwarmID = ""
	}
	if !slices.Contains(t.ChildSwarmIDs, cmd.ChildSwarmID) {
		t.ChildSwarmIDs = append(t.ChildSwarmIDs, cmd.ChildSwarmID)
	}
	t.UpdatedAt = cmd.Now
	return model.CloneTask(t), nil
}

// FinishTaskReclaims applies the task portion of a swarm finish. Enrollment,
// swarm metadata and runtime teardown remain separate commands/effects.
func (a *Aggregate) FinishTaskReclaims(status string, now time.Time) (accepted int) {
	for _, task := range a.tasks {
		if task == nil {
			continue
		}
		if status == model.SwarmStatusCancelled && task.PendingReclaim != nil {
			task.PendingReclaim = nil
			if task.Status == model.TaskStatusWaitingPaths {
				SetTaskStatus(task, model.TaskStatusCancelled, now)
				task.UpdatedAt = now
			}
		}
		if task.Status == model.TaskStatusAccepted {
			accepted++
		}
	}
	return accepted
}
func (a *Aggregate) PruneQueuedTasks(now time.Time) {
	for _, task := range a.tasks {
		if task != nil && task.Status == model.TaskStatusWaitingPaths {
			task.PendingReclaim = nil
			SetTaskStatus(task, model.TaskStatusIncomplete, now)
			task.UpdatedAt = now
		}
	}
}
