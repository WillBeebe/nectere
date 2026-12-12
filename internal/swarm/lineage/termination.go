package lineage

import (
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/model"
)

type FinishResult struct {
	CoordinatorConvID, ParentSwarmID string
	MemberConvs                      []string
	AcceptedTasks                    int
}

// ApplyFinish applies the terminal command while the caller holds the aggregate lock.
// It performs no I/O and retains no state references. Teardown follows the returned intent.
func ApplyFinish(st *model.SwarmSnapshot, status string, now time.Time) FinishResult {
	var coordConv, parentSwarmID string
	var memberConvs []string
	acceptedTasks := 0
	lifecycle.SampleMemberOccupancy(st, now)
	st.Status = status
	st.UpdatedAt = now
	coordConv = st.CoordinatorConvID
	for _, mem := range st.Members {
		if mem == nil {
			continue
		}
		if mem.State == model.MemberStateWorking {
			lifecycle.SetMemberState(st, mem, model.MemberStateWaiting, now)
		}
		mem.PendingWakeSeq = 0
		if mem.ConversationID != "" {
			memberConvs = append(memberConvs, mem.ConversationID)
		}
	}
	for _, t := range st.Tasks {
		if t != nil {
			if status == model.SwarmStatusCancelled && t.PendingReclaim != nil {
				t.PendingReclaim = nil
				if t.Status == model.TaskStatusWaitingPaths {
					lifecycle.SetTaskStatus(t, model.TaskStatusCancelled, now)
					t.UpdatedAt = now
				}
			}
			if t.Status == model.TaskStatusAccepted {
				acceptedTasks++
			}
		}
	}
	finishTag := fmt.Sprintf(" [SWARM %s]", strings.ToUpper(status))
	for i := range st.Attention {
		if st.Attention[i].Pending {
			st.Attention[i].Pending = false
			st.Attention[i].Summary += finishTag
		}
	}
	if st.Lineage != nil {
		parentSwarmID = st.Lineage.ParentSwarmID
	}
	return FinishResult{coordConv, parentSwarmID, memberConvs, acceptedTasks}
}

// ApplyPrune applies the prune command after member teardown; resource release remains an explicit subsequent effect.
func ApplyPrune(st *model.SwarmSnapshot, reason, disposition string, now time.Time) string {
	lifecycle.SampleMemberOccupancy(st, now)
	st.Status = model.SwarmStatusPruned
	st.PruneReason = reason
	disposition = NormalizePruneDisposition(reason, disposition)
	st.PruneDisposition = disposition
	prunedAt := now
	st.PrunedAt = &prunedAt
	st.UpdatedAt = now
	for _, mem := range st.Members {
		if mem == nil {
			continue
		}
		if mem.Name != model.RoleCoordinator {
			lifecycle.SetMemberState(st, mem, model.MemberStateKilled, now)
		} else if mem.State == model.MemberStateWorking {
			lifecycle.SetMemberState(st, mem, model.MemberStateWaiting, now)
		}
		mem.WaitingExplicit = false
		mem.PendingWakeSeq = 0
		mem.LastActiveAt = now
	}
	for _, t := range st.Tasks {
		if t != nil && t.Status == model.TaskStatusWaitingPaths {
			t.PendingReclaim = nil
			lifecycle.SetTaskStatus(t, model.TaskStatusIncomplete, now)
			t.UpdatedAt = now
		}
	}
	for i := range st.Attention {
		if st.Attention[i].Pending {
			st.Attention[i].Pending = false
			st.Attention[i].Summary += " [SWARM PRUNED]"
		}
	}
	return disposition
}
