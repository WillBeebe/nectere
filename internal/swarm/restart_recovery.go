package swarm

import (
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
)

// RestartRecoverySummary reports how many active swarms and members were queued
// for wake reconciliation after a daemon restart.
type RestartRecoverySummary struct {
	Swarms       int
	LocalMembers int
	Coordinators int
}

// ReconcileRestartedSwarms records deferred wakes for active, non-paused swarms
// that hold in-flight work or unread remote-dispatch hazards after a daemon restart,
// and actively schedules both newly recorded and pre-existing deferred local wakes
// through the WakeRouter so wakes are never stranded on startup.
// Idle, paused, held, and explicitly parked members are left untouched, and active
// remote tasks are never retried or reassigned automatically.
func (m *Manager) ReconcileRestartedSwarms() RestartRecoverySummary {
	var summary RestartRecoverySummary
	if m == nil {
		return summary
	}

	m.mu.RLock()
	swarms := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			swarms = append(swarms, ls)
		}
	}
	m.mu.RUnlock()

	sort.Slice(swarms, func(i, j int) bool { return swarms[i].swarmID < swarms[j].swarmID })

	for _, ls := range swarms {
		m.refreshChildEligibilitySnapshot(ls)
		if err := m.lockHydrated(ls); err != nil {
			continue
		}
		if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
			ls.mu.Unlock()
			continue
		}

		localSet := make(map[string]struct{})
		localTaskNames := make(map[string]struct{})
		activeRemoteSet := make(map[string]struct{})
		reportedRemoteSet := make(map[string]struct{})
		readyResolveSet := make(map[string]struct{})

		for _, tn := range ls.aggregate.TaskOrder() {
			t := ls.aggregate.Task(tn)
			if t == nil {
				continue
			}
			switch t.Status {
			case TaskStatusActive:
				am := ls.aggregate.Member(t.Assignee)
				if am == nil || am.State == MemberStateKilled {
					continue
				}
				if isRemoteSwarmMember(am) {
					activeRemoteSet[t.Name] = struct{}{}
				} else if isRestartWakeableLocalAssignee(am) && ls.memberCursorGuardLocked(am, t.Name, false).Allowed {
					localSet[am.Name] = struct{}{}
					localTaskNames[t.Name] = struct{}{}
				}
			case TaskStatusReported, TaskStatusReviewed:
				if t.Status == TaskStatusReported || !isFastRejectReady(t) {
					for _, wn := range t.RequiredWitnesses {
						if slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == wn }) {
							continue
						}
						wm := ls.aggregate.Member(wn)
						if wm == nil || wm.State == MemberStateKilled {
							continue
						}
						if isRemoteSwarmMember(wm) {
							reportedRemoteSet[t.Name] = struct{}{}
						} else if isRestartWakeableLocalWitness(wm) && ls.memberCursorGuardLocked(wm, t.Name, true).Allowed {
							localSet[wm.Name] = struct{}{}
							localTaskNames[t.Name] = struct{}{}
						}
					}
				}
				if t.Status == TaskStatusReviewed && (allRequiredWitnessesReviewed(t) || isFastRejectReady(t)) {
					readyResolveSet[t.Name] = struct{}{}
				}
			}
		}

		coord := ls.aggregate.Member(RoleCoordinator)
		wakeCoord := false
		hasUnreadHazard := false
		if coord != nil && coord.State != MemberStateKilled && coord.ConversationID != "" && !memberHasPendingWake(coord) {
			hasUnreadHazard = ls.hasUnreadRemoteDispatchHazardLocked(coord)
			wakeCoord = len(activeRemoteSet) > 0 || len(reportedRemoteSet) > 0 || len(readyResolveSet) > 0 || hasUnreadHazard
		}

		// Collect any pre-existing undelivered deferred wakes persisted before restart
		// so they are actively scheduled on startup rather than stranded.
		var preExistingWakes []wakeRequest
		for _, mem := range ls.aggregate.Members() {
			if mem == nil || mem.State == MemberStateKilled || mem.ConversationID == "" || isRemoteSwarmMember(mem) {
				continue
			}
			if memberHasPendingWake(mem) && ls.memberCursorGuardLocked(mem, "", mem.Role == RoleVerifier).Allowed {
				preExistingWakes = append(preExistingWakes, wakeRequest{
					swarmID:    ls.swarmID,
					memberName: mem.Name,
					convID:     mem.ConversationID,
					modelEnum:  mem.ModelEnum,
					seq:        mem.PendingWakeSeq,
					reason:     "deferred wake pending across daemon restart",
					commitment: true,
				})
			}
		}

		if len(localSet) == 0 && !wakeCoord {
			ls.mu.Unlock()
			if m.waker != nil {
				for _, wk := range m.filterEligibleWakeRequests(ls, preExistingWakes) {
					m.waker.ScheduleEvent(wk)
				}
			}
			continue
		}

		localTargets := sortedMapKeys(localSet)
		localTasks := sortedMapKeys(localTaskNames)
		activeRemote := sortedMapKeys(activeRemoteSet)
		reportedRemote := sortedMapKeys(reportedRemoteSet)
		readyResolves := sortedMapKeys(readyResolveSet)

		mentions := make([]string, 0, len(localTargets)+1)
		mentions = append(mentions, localTargets...)
		if wakeCoord {
			mentions = append(mentions, RoleCoordinator)
		}

		var parts []string
		if len(localTargets) > 0 {
			parts = append(parts, fmt.Sprintf("local member(s) @%s for task(s) [%s]", strings.Join(localTargets, ", @"), strings.Join(localTasks, ", ")))
		}
		if len(activeRemote) > 0 {
			parts = append(parts, fmt.Sprintf("active remote task(s) [%s]", strings.Join(activeRemote, ", ")))
		}
		if len(reportedRemote) > 0 {
			parts = append(parts, fmt.Sprintf("pending remote review task(s) [%s]", strings.Join(reportedRemote, ", ")))
		}
		if len(readyResolves) > 0 {
			parts = append(parts, fmt.Sprintf("reviewed task(s) ready to resolve [%s]", strings.Join(readyResolves, ", ")))
		}
		if hasUnreadHazard {
			parts = append(parts, "unread remote dispatch hazard(s)")
		}
		text := fmt.Sprintf("Daemon restarted with in-flight state: %s. Inspect status and peer state before reassigning any active remote task.", strings.Join(parts, "; "))

		entry, err := m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindSystem,
			Action:   boardActionRestartRecovery,
			Author:   boardAuthorSystem,
			Mentions: mentions,
			Channel:  DefaultChannelHazards,
			Intent:   BoardIntentRequestReply,
			Text:     text,
			Meta: map[string]string{
				"local_members":       strconv.Itoa(len(localTargets)),
				"active_remote_tasks": strconv.Itoa(len(activeRemote)),
				"remote_review_tasks": strconv.Itoa(len(reportedRemote)),
				"ready_resolve_tasks": strconv.Itoa(len(readyResolves)),
				"unread_hazard":       strconv.FormatBool(hasUnreadHazard),
			},
		})
		if err != nil {
			ls.mu.Unlock()
			continue
		}

		wakes := make([]wakeRequest, 0, len(localTargets)+1+len(preExistingWakes))
		wakes = append(wakes, preExistingWakes...)
		for _, name := range localTargets {
			if mem := ls.aggregate.Member(name); mem != nil && mem.State != MemberStateKilled && mem.ConversationID != "" {
				ls.aggregate.ApplyWakeDeferred(lifecycle.WakeDeferredCommand{
					Member: lifecycle.MemberIdentity{Name: name, ConversationID: mem.ConversationID},
					Seq:    entry.Seq,
				})
				ls.dirtySet.MarkMember(name)
				summary.LocalMembers++
				wakes = append(wakes, wakeRequest{
					swarmID:      ls.swarmID,
					memberName:   name,
					convID:       mem.ConversationID,
					modelEnum:    mem.ModelEnum,
					seq:          entry.Seq,
					reason:       "daemon restarted with in-flight work",
					actionPrompt: text,
					commitment:   true,
				})
			}
		}
		if wakeCoord {
			ls.aggregate.ApplyWakeDeferred(lifecycle.WakeDeferredCommand{
				Member: lifecycle.MemberIdentity{Name: RoleCoordinator, ConversationID: coord.ConversationID},
				Seq:    entry.Seq,
			})
			ls.dirtySet.MarkMember(RoleCoordinator)
			summary.Coordinators++
			wakes = append(wakes, wakeRequest{
				swarmID:      ls.swarmID,
				memberName:   RoleCoordinator,
				convID:       coord.ConversationID,
				modelEnum:    coord.ModelEnum,
				seq:          entry.Seq,
				reason:       "daemon restarted with in-flight work",
				actionPrompt: text,
				commitment:   true,
			})
		}
		ls.aggregate.Touch(m.nowForLineage().UTC())
		ls.dirtySet.MarkMeta()
		m.markDirtyLocked(ls)
		_ = ls.flushDirtyLocked()
		summary.Swarms++
		ls.mu.Unlock()

		if m.waker != nil {
			for _, wk := range m.filterEligibleWakeRequests(ls, wakes) {
				m.waker.ScheduleEvent(wk)
			}
		}
	}

	return summary
}

func memberHasPendingWake(mem *MemberRecord) bool {
	return mem != nil && mem.PendingWakeSeq > mem.LastReadSeq && mem.PendingWakeSeq > mem.LastWokenSeq
}

func isRemoteSwarmMember(mem *MemberRecord) bool {
	return mem != nil && (isComlinkMember(mem) || mem.Transport == TransportComlink || isComlinkConvID(mem.ConversationID))
}

func restartWakePolicy(mem *MemberRecord) RecoveryRestartWakeResult {
	if mem == nil {
		return RecoveryRestartWakeResult{}
	}
	result, err := RecoveryRestartWake(RecoveryRestartWakeInput{
		Coordinator:      mem.Name == RoleCoordinator,
		Killed:           mem.State == MemberStateKilled,
		HasConversation:  mem.ConversationID != "",
		Remote:           isRemoteSwarmMember(mem),
		PendingWake:      memberHasPendingWake(mem),
		WaitingExplicit:  mem.WaitingExplicit,
		StartParked:      mem.StartParked,
		KickoffDelivered: mem.KickoffDelivered,
	})
	if err != nil {
		return RecoveryRestartWakeResult{}
	}
	return result
}

func isRestartWakeableLocalBase(mem *MemberRecord) bool {
	return restartWakePolicy(mem).Eligible
}

func isRestartWakeableLocalAssignee(mem *MemberRecord) bool {
	return restartWakePolicy(mem).Assignee
}

func isRestartWakeableLocalWitness(mem *MemberRecord) bool {
	// Parked verifiers are expected to wake when a required review is pending.
	return isRestartWakeableLocalBase(mem)
}

func (ls *liveSwarm) hasUnreadRemoteDispatchHazardLocked(coord *MemberRecord) bool {
	if coord == nil || ls.aggregate.BoardSeq() <= coord.LastReadSeq {
		return false
	}
	entries, err := ls.readBoardLocked()
	if err != nil || len(entries) == 0 {
		return false
	}
	startIdx := 0
	if coord.LastReadSeq > 0 {
		startIdx = sort.Search(len(entries), func(i int) bool { return entries[i].Seq > coord.LastReadSeq })
	}
	for i := startIdx; i < len(entries); i++ {
		e := entries[i]
		if e.Seq <= coord.LastReadSeq || e.Author == RoleCoordinator {
			continue
		}
		if e.Kind == BoardKindSystem &&
			(e.Action == boardActionRemoteDispatchFailed || e.Action == boardActionRemoteDispatchInterrupted) &&
			slices.Contains(e.Mentions, RoleCoordinator) {
			return true
		}
	}
	return false
}
