package lifecycle

import (
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/views/progress"
)

// Restore loads detached durable records at startup or hydration. A nil snapshot
// evicts record data. Runtime reservations have a separate lifetime.
func (a *Aggregate) Restore(st *model.SwarmSnapshot) {
	a.RestoreMetadata(st)
	if st == nil {
		st = &model.SwarmSnapshot{}
	}
	a.RestoreMembers(st.Members)
	a.RestoreTasks(st.Tasks, st.TaskOrder)
	a.RestoreAttention(st.Attention)
	a.Accords().Restore(st.Accords, st.AccordOrder)
}

// Snapshot returns detached records for persistence or public reads. Callers
// serialize this read with commands using the live swarm lock.
func (a *Aggregate) Snapshot() *model.SwarmSnapshot {
	if a.meta == nil {
		return nil
	}
	view := *a.meta
	view.Members = a.members
	view.Tasks, view.TaskOrder = a.tasks, a.taskOrder
	view.Accords, view.AccordOrder = a.accords.byGate, a.accords.order
	view.Attention = a.attention
	return model.CloneSwarmSnapshot(&view)
}

// progressView is a borrowed read-only view local to the aggregate. Projection
// queries finish under the caller's lock and return independently owned values.
func (a *Aggregate) progressView() model.SwarmSnapshot {
	st := *a.meta
	st.Members, st.Tasks, st.TaskOrder = a.members, a.tasks, a.taskOrder
	st.Accords, st.Attention = a.accords.byGate, a.attention
	return st
}

func (a *Aggregate) PendingAttentionCount() int {
	n := 0
	for _, ev := range a.attention {
		if ev.Pending {
			n++
		}
	}
	return n
}

func (a *Aggregate) Summary(depth int) model.SwarmSummary {
	st := a.progressView()
	return progress.BuildSwarmSummaryFromState(&st, depth)
}

func (a *Aggregate) SummaryWithStats(depth int, eff model.EffectiveTaskStats, pendingAtt int) model.SwarmSummary {
	st := a.progressView()
	return progress.BuildSwarmSummaryWithStats(&st, depth, eff, pendingAtt)
}

func (a *Aggregate) EffectiveTaskStats() model.EffectiveTaskStats {
	st := a.progressView()
	return progress.ComputeEffectiveTaskStats(&st)
}
