package lineage

import (
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ChildAttachment binds publication to the same leased parent generation and grant.
type ChildAttachment struct {
	ParentTaskName, ParentTaskID, ParentWorker, RootSwarmID, ChildSwarmID string
	Version                                                               lifecycle.TaskVersion
	Grant                                                                 model.DelegationGrant
	Now                                                                   time.Time
}
type ChildAttachmentResult struct {
	Task    *model.TaskRecord
	Lineage *model.SwarmLineage
}

// AttachChild returns detached changes; the caller commits both under one parent lock.
func AttachChild(st *model.SwarmSnapshot, cmd ChildAttachment) (*ChildAttachmentResult, error) {
	t := st.Tasks[cmd.ParentTaskName]
	if st.Status != model.SwarmStatusActive || !cmd.Version.Matches(t) || t.Status != model.TaskStatusActive || t.TaskID != cmd.ParentTaskID || t.Assignee != cmd.ParentWorker || t.Lease == nil || t.Lease.Generation != cmd.Version.Generation {
		return nil, fmt.Errorf("parent task %q changed state concurrently while sprouting child swarm", cmd.ParentTaskName)
	}
	if cmd.Grant.ParentTaskID != t.TaskID || cmd.Grant.ParentGeneration != t.Generation || cmd.Grant.ChildSwarmID != cmd.ChildSwarmID {
		return nil, fmt.Errorf("child delegation grant does not bind parent task %q generation %d", t.Name, t.Generation)
	}
	out := model.CloneTask(t)
	lin := model.CloneSwarmLineage(st.Lineage)
	if lin == nil {
		lin = &model.SwarmLineage{RootSwarmID: cmd.RootSwarmID}
	}
	if !slices.Contains(lin.ChildSwarmIDs, cmd.ChildSwarmID) {
		lin.ChildSwarmIDs = append(lin.ChildSwarmIDs, cmd.ChildSwarmID)
	}
	if !slices.Contains(out.ChildSwarmIDs, cmd.ChildSwarmID) {
		out.ChildSwarmIDs = append(out.ChildSwarmIDs, cmd.ChildSwarmID)
	}
	out.DelegatedChildSwarmID = cmd.ChildSwarmID
	out.UpdatedAt = cmd.Now
	return &ChildAttachmentResult{out, lin}, nil
}

type RollupAttachment struct {
	Version               lifecycle.TaskVersion
	Rollup                model.ChildSwarmProofRollup
	RollupRef, ArchiveRef nex.ArtifactRef
}

// AttachRollup fences verified artifacts against the parent observed before I/O.
func AttachRollup(t *model.TaskRecord, cmd RollupAttachment) (*model.TaskRecord, error) {
	if !cmd.Version.Matches(t) || t.TaskID != cmd.Rollup.ParentTaskID || t.Generation != cmd.Rollup.ParentGeneration {
		return nil, fmt.Errorf("remote rollup parent task changed while attaching child %q", cmd.Rollup.ChildSwarmID)
	}
	out := model.CloneTask(t)
	child := cmd.Rollup.ChildSwarmID
	if !slices.Contains(out.ChildSwarmIDs, child) {
		out.ChildSwarmIDs = append(out.ChildSwarmIDs, child)
	}
	if out.Artifacts == nil {
		out.Artifacts = make(map[string]nex.ArtifactRef)
	}
	out.Artifacts["child_rollup:"+child] = cmd.RollupRef
	if cmd.ArchiveRef.Digest != "" {
		out.Artifacts["remote_proof_archive:"+child] = cmd.ArchiveRef
	}
	if !slices.Contains(out.ChildRollupDigests, cmd.RollupRef.Digest) {
		out.ChildRollupDigests = append(out.ChildRollupDigests, cmd.RollupRef.Digest)
	}
	return out, nil
}
