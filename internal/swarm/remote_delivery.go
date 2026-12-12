package swarm

import (
	"context"
	"fmt"
	"slices"

	swarmruntime "github.com/WillBeebe/nectere/internal/swarm/runtime"
)

// Snapshots passed to the transport belong to this delivery. Every retry is
// fenced by the live task generation and member enrollment.
func (m *Manager) dispatchRemote(ls *liveSwarm, task *TaskRecord, mem *MemberRecord, review bool, send func(context.Context) error) {
	m.deliveries.Go(func(ctx context.Context) {
		var coord string
		valid := func() bool {
			ls.mu.RLock()
			defer ls.mu.RUnlock()
			if ls.state == nil || ls.state.Status != SwarmStatusActive {
				return false
			}
			coord = ls.state.CoordinatorConvID
			enrolled := ls.state.Members[mem.Name]
			cur := ls.state.Tasks[task.Name]
			if cur == nil || cur.Generation != task.Generation || enrolled == nil ||
				!enrolled.CreatedAt.Equal(mem.CreatedAt) || enrolled.State == MemberStateKilled {
				return false
			}
			if review {
				return cur.Status == TaskStatusReported && cur.ReportHash == task.ReportHash &&
					slices.Contains(cur.RequiredWitnesses, mem.Name) &&
					!slices.ContainsFunc(cur.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name })
			}
			return cur.Status == TaskStatusActive && cur.Assignee == mem.Name
		}
		err := swarmruntime.RetryRemote(ctx, valid, send)
		if err == nil || ctx.Err() != nil || !valid() {
			return
		}
		guidance := "Dispatch failed. Inspect the destination before reassigning."
		if swarmruntime.OutcomeUnknown(err) {
			guidance = "Delivery outcome unknown. Retain the lease and reconcile the original operation with the peer."
		}
		_, _ = m.PostBoard(PostBoardRequest{SwarmID: ls.swarmID, CallerConvID: coord, TaskName: task.Name, Channel: "hazards", Intent: "request_reply", Notify: []string{RoleCoordinator},
			Text: fmt.Sprintf("@coordinator %s Task %q, generation %d, member @%s: %v", guidance, task.Name, task.Generation, mem.Name, err)})
	})
}
