package swarm

import (
	"context"
	"fmt"
	"slices"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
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
			if !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
				return false
			}
			coord = ls.aggregate.CoordinatorConvID()
			enrolled := ls.aggregate.Member(mem.Name)
			cur := ls.aggregate.Task(task.Name)
			if cur == nil || cur.Generation != task.Generation || enrolled == nil ||
				!lifecycle.ObserveEnrollment(mem).Matches(enrolled) || enrolled.State == MemberStateKilled {
				return false
			}
			if review {
				return cur.Status == TaskStatusReported && cur.ReportHash == task.ReportHash &&
					slices.Contains(cur.RequiredWitnesses, mem.Name) &&
					!slices.ContainsFunc(cur.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name })
			}
			return cur.Status == TaskStatusActive && cur.Assignee == mem.Name
		}
		attempts, err := swarmruntime.RetryRemoteWithPolicy(ctx, valid, send, isNonRetryableRemoteDispatchErr)
		if err == nil || ctx.Err() != nil || !valid() {
			return
		}
		if attempts <= 0 {
			attempts = 1
		}
		guidance := fmt.Sprintf("Remote dispatch failed after %d attempt(s). Inspect the destination before reassigning.", attempts)
		if swarmruntime.OutcomeUnknown(err) {
			guidance = fmt.Sprintf("Delivery outcome unknown after %d attempt(s). Retain the lease and reconcile the original operation with the peer.", attempts)
		}
		_, _ = m.PostBoard(PostBoardRequest{SwarmID: ls.swarmID, CallerConvID: coord, TaskName: task.Name, Channel: "hazards", Intent: "request_reply", Notify: []string{RoleCoordinator},
			Text: fmt.Sprintf("@coordinator %s Task %q, generation %d, member @%s: %v", guidance, task.Name, task.Generation, mem.Name, err)})
	})
}
