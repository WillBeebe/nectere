package progress

import (
	"fmt"
	"slices"

	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

// List rows are also built under the aggregate lock. Only use the counts
// already available here, never report bodies, effect lookups or proof checks.
func compactOutcome(stats model.EffectiveTaskStats, pending, open int) string {
	switch {
	case pending > 0:
		return fmt.Sprintf("Pending attention · %d", pending)
	case stats.IssueCount > 0:
		return fmt.Sprintf("Blocked or failed · %d", stats.IssueCount)
	case open > 0:
		return fmt.Sprintf("Open decisions · %d", open)
	case stats.EffectiveTotal == 0 && stats.Skipped > 0:
		return fmt.Sprintf("Excluded tasks · %d", stats.Skipped)
	case stats.EffectiveTotal == 0:
		return "No tasks"
	default:
		return fmt.Sprintf("Tasks accepted · %d/%d", stats.Accepted, stats.EffectiveTotal)
	}
}

func BuildSwarmSummaryWithStats(st *model.SwarmSnapshot, depth int, eff model.EffectiveTaskStats, pendingAtt int) model.SwarmSummary {
	if st == nil {
		return model.SwarmSummary{Depth: depth}
	}
	activeMembers := 0
	for _, mem := range st.Members {
		if mem != nil && mem.State != model.MemberStateKilled {
			activeMembers++
		}
	}
	acceptedTasks := 0
	for _, t := range st.Tasks {
		if t != nil && t.Status == model.TaskStatusAccepted {
			acceptedTasks++
		}
	}
	openAccords := 0
	for _, ac := range st.Accords {
		if ac != nil && ac.Phase == nex.AccordPhaseOpen {
			openAccords++
		}
	}
	parentSwarmID := ""
	parentTaskName := ""
	if st.Lineage != nil {
		parentSwarmID = st.Lineage.ParentSwarmID
		parentTaskName = st.Lineage.ParentTaskName
	}
	return model.SwarmSummary{
		Outcome:            compactOutcome(eff, pendingAtt, openAccords),
		SwarmID:            st.SwarmID,
		Title:              st.Title,
		GoalPurpose:        st.GoalPurpose,
		Status:             st.Status,
		PermissionPolicy:   st.PermissionPolicy,
		CoordinatorConvID:  st.CoordinatorConvID,
		NexumGoalID:        st.NexumGoalID,
		NexumPlanHead:      st.NexumPlanHead,
		BoardSeq:           st.BoardSeq,
		MemberCount:        len(st.Members),
		ActiveMembers:      activeMembers,
		TaskCount:          len(st.Tasks),
		AcceptedTasks:      acceptedTasks,
		OpenAccords:        openAccords,
		TotalAccords:       len(st.Accords),
		PendingAttention:   pendingAtt,
		Depth:              depth,
		ParentSwarmID:      parentSwarmID,
		ParentTaskName:     parentTaskName,
		PruneReason:        st.PruneReason,
		PruneDisposition:   st.PruneDisposition,
		GoalStoreMode:      st.GoalStoreMode,
		ConsensusMode:      st.ConsensusMode,
		ProtocolVersion:    st.ProtocolVersion,
		EpochHeight:        st.EpochHeight,
		Archived:           st.Archived,
		Paused:             st.Paused,
		EffectiveTaskCount: eff.EffectiveTotal,
		SkippedTasks:       eff.Skipped,
		ActiveTasks:        eff.Active,
		BlockedTasks:       eff.Blocked,
		FailedTasks:        eff.Failed,
		IssueCount:         eff.IssueCount,
		TaskBuckets:        eff.TaskBuckets,
		CreatedAt:          st.CreatedAt,
		UpdatedAt:          st.UpdatedAt,
	}
}

func BuildSwarmSummaryFromState(st *model.SwarmSnapshot, depth int) model.SwarmSummary {
	if st == nil {
		return model.SwarmSummary{Depth: depth}
	}
	pendingAtt := 0
	for _, ev := range st.Attention {
		if ev.Pending {
			pendingAtt++
		}
	}
	eff := ComputeEffectiveTaskStats(st)
	eff.TaskBuckets = slices.Clone(eff.TaskBuckets)
	return BuildSwarmSummaryWithStats(st, depth, eff, pendingAtt)
}
