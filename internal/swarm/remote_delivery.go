package swarm

import (
	"context"
	"fmt"
	"slices"
	"strconv"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
)

const (
	boardActionRemoteDispatchFailed      = "remote_dispatch_failed"
	boardActionRemoteDispatchInterrupted = "remote_dispatch_interrupted"
	boardActionRestartRecovery           = "restart_recovery"
	boardAuthorSystem                    = "system"
)

func isActionableSystemHazardAction(action string) bool {
	result, err := RecoveryActionableHazard(RecoveryActionableHazardInput{Action: faritext.Exact(action)})
	return err == nil && result.Actionable
}

// Snapshots passed to the transport belong to this delivery. Every retry is
// fenced by the live task generation and member enrollment.
func (m *Manager) dispatchRemote(ls *liveSwarm, task *TaskRecord, mem *MemberRecord, review bool, send func(context.Context) error) {
	m.deliveries.Go(func(ctx context.Context) {
		validLocked := func() bool {
			if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
				return false
			}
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
		valid := func() bool {
			ls.mu.RLock()
			defer ls.mu.RUnlock()
			return validLocked()
		}
		attempts, err := swarmruntime.RetryRemoteWithPolicy(ctx, valid, send, isNonRetryableRemoteDispatchErr)
		if err == nil {
			return
		}
		if ctx.Err() != nil {
			guidance := "Remote dispatch was interrupted before sending during shutdown. Inspect the destination and swarm status before reassigning."
			if attempts > 0 {
				guidance = fmt.Sprintf("Remote dispatch was interrupted during shutdown after %d attempt(s). Delivery outcome is unknown; retain the lease and reconcile with the peer before reassigning.", attempts)
			}
			text := fmt.Sprintf("@coordinator %s Task %q, generation %d, member @%s.", guidance, task.Name, task.Generation, mem.Name)
			reason := fmt.Sprintf("remote dispatch interrupted for task %q (gen %d, @%s)", task.Name, task.Generation, mem.Name)
			actionPrompt := fmt.Sprintf("- [REMOTE DISPATCH INTERRUPTED] %s Check `nex_swarm_status(swarm_id=%q)` and peer state before reassigning.", guidance, ls.swarmID)
			m.recordRemoteDispatchHazard(ls, task, mem, review, validLocked, boardActionRemoteDispatchInterrupted, "interrupted", attempts, text, reason, actionPrompt, true, true)
			return
		}
		if attempts <= 0 {
			attempts = 1
		}
		outcome := "failed"
		guidance := fmt.Sprintf("Remote dispatch failed after %d attempt(s). Inspect the destination before reassigning.", attempts)
		if swarmruntime.OutcomeUnknown(err) {
			outcome = "outcome_unknown"
			guidance = fmt.Sprintf("Delivery outcome unknown after %d attempt(s). Retain the lease and reconcile the original operation with the peer.", attempts)
		}
		text := fmt.Sprintf("@coordinator %s Task %q, generation %d, member @%s: %v", guidance, task.Name, task.Generation, mem.Name, err)
		reason := fmt.Sprintf("remote dispatch %s for task %q (gen %d, @%s)", outcome, task.Name, task.Generation, mem.Name)
		actionPrompt := fmt.Sprintf("- [REMOTE DISPATCH %s] Task %q (gen=%d, member=@%s): %s Error: %v. Inspect board hazards and resolve or reassign explicitly.",
			outcome, task.Name, task.Generation, mem.Name, guidance, err)
		m.recordRemoteDispatchHazard(ls, task, mem, review, validLocked, boardActionRemoteDispatchFailed, outcome, attempts, text, reason, actionPrompt, false, false)
	})
}

func (m *Manager) recordRemoteDispatchHazard(
	ls *liveSwarm,
	task *TaskRecord,
	mem *MemberRecord,
	review bool,
	validLocked func() bool,
	action string,
	outcome string,
	attempts int,
	text string,
	reason string,
	actionPrompt string,
	skipSchedule bool,
	flushNow bool,
) {
	var (
		wake     *wakeRequest
		boardSeq uint64
	)
	ls.mu.Lock()
	if !validLocked() {
		ls.mu.Unlock()
		return
	}
	entry, err := m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   action,
		Author:   boardAuthorSystem,
		Mentions: []string{RoleCoordinator},
		TaskName: task.Name,
		Channel:  DefaultChannelHazards,
		Intent:   BoardIntentRequestReply,
		Text:     text,
		Meta: map[string]string{
			"task_name":  task.Name,
			"generation": strconv.FormatUint(task.Generation, 10),
			"member":     mem.Name,
			"review":     strconv.FormatBool(review),
			"attempts":   strconv.Itoa(attempts),
			"outcome":    outcome,
		},
	})
	if err != nil {
		ls.mu.Unlock()
		return
	}
	boardSeq = entry.Seq
	now := m.nowForLineage().UTC()
	ls.aggregate.Touch(now)
	ls.dirtySet.MarkMeta()
	closing := m.closing.Load()
	if coord := ls.aggregate.Member(RoleCoordinator); coord != nil && coord.State != MemberStateKilled && coord.ConversationID != "" {
		ls.aggregate.ApplyWakeDeferred(lifecycle.WakeDeferredCommand{
			Member: lifecycle.MemberIdentity{Name: RoleCoordinator, ConversationID: coord.ConversationID},
			Seq:    entry.Seq,
		})
		ls.dirtySet.MarkMember(RoleCoordinator)
		if !skipSchedule && !closing {
			wake = &wakeRequest{
				swarmID:      ls.swarmID,
				memberName:   RoleCoordinator,
				convID:       coord.ConversationID,
				modelEnum:    coord.ModelEnum,
				seq:          entry.Seq,
				reason:       reason,
				actionPrompt: actionPrompt,
				urgent:       true,
				commitment:   true,
			}
		}
	}
	m.markDirtyLocked(ls)
	if flushNow || closing {
		_ = ls.flushDirtyLocked()
	}
	ls.mu.Unlock()

	if wake != nil && m.waker != nil {
		m.waker.ScheduleEvent(*wake)
	}
	if !closing {
		m.notifyChange(ls.swarmID, boardSeq)
	}
}
