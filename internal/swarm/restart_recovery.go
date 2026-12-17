package swarm

import (
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
)

// RestartRecoverySummary reports how many active swarms and members were queued
// for watchdog wake reconciliation after a daemon restart.
type RestartRecoverySummary struct {
	Swarms       int
	LocalMembers int
	Coordinators int
}

// ReconcileRestartedSwarms records deferred wakes for active, non-paused swarms
// that hold in-flight work or unread remote-dispatch hazards after a daemon restart.
// Idle, paused, held, and already-pending swarms are left untouched; the watchdog
// delivers each queued wake only once the target conversation reports idle, and
// active remote tasks are never retried or reassigned automatically.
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
				} else if isRestartWakeableLocalAssignee(am) {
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
						} else if isRestartWakeableLocalWitness(wm) {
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

		if len(localSet) == 0 && !wakeCoord {
			ls.mu.Unlock()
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

		for _, name := range localTargets {
			if mem := ls.aggregate.Member(name); mem != nil && mem.State != MemberStateKilled && mem.ConversationID != "" {
				ls.aggregate.ApplyWakeDeferred(lifecycle.WakeDeferredCommand{
					Member: lifecycle.MemberIdentity{Name: name, ConversationID: mem.ConversationID},
					Seq:    entry.Seq,
				})
				ls.dirtySet.MarkMember(name)
				summary.LocalMembers++
			}
		}
		if wakeCoord {
			ls.aggregate.ApplyWakeDeferred(lifecycle.WakeDeferredCommand{
				Member: lifecycle.MemberIdentity{Name: RoleCoordinator, ConversationID: coord.ConversationID},
				Seq:    entry.Seq,
			})
			ls.dirtySet.MarkMember(RoleCoordinator)
			summary.Coordinators++
		}
		ls.aggregate.Touch(m.nowForLineage().UTC())
		ls.dirtySet.MarkMeta()
		m.markDirtyLocked(ls)
		_ = ls.flushDirtyLocked()
		summary.Swarms++
		ls.mu.Unlock()
	}

	return summary
}

func memberHasPendingWake(mem *MemberRecord) bool {
	return mem != nil && mem.PendingWakeSeq > mem.LastReadSeq && mem.PendingWakeSeq > mem.LastWokenSeq
}

func isRemoteSwarmMember(mem *MemberRecord) bool {
	return mem != nil && (isComlinkMember(mem) || mem.Transport == TransportComlink || isComlinkConvID(mem.ConversationID))
}

func isRestartWakeableLocalBase(mem *MemberRecord) bool {
	in := DefaultDecideWaveSwarmDInput()
	in.Mode = "restart_base"
	if mem != nil {
		in.B1 = fariBool(true)
		in.B2 = fariBool(mem.Name == RoleCoordinator)
		in.B3 = fariBool(mem.State == MemberStateKilled)
		in.B4 = fariBool(mem.ConversationID != "")
		in.B5 = fariBool(isRemoteSwarmMember(mem))
		in.B6 = fariBool(memberHasPendingWake(mem))
	}
	out, err := DecideWaveSwarmD(in)
	return err == nil && out == "yes"
}

func isRestartWakeableLocalAssignee(mem *MemberRecord) bool {
	in := DefaultDecideWaveSwarmDInput()
	in.Mode = "restart_assignee"
	if mem != nil {
		in.B1 = fariBool(true)
		in.B2 = fariBool(mem.Name == RoleCoordinator)
		in.B3 = fariBool(mem.State == MemberStateKilled)
		in.B4 = fariBool(mem.ConversationID != "")
		in.B5 = fariBool(isRemoteSwarmMember(mem))
		in.B6 = fariBool(memberHasPendingWake(mem))
		in.B7 = fariBool(mem.WaitingExplicit)
		in.B8 = fariBool(mem.StartParked)
		in.B9 = fariBool(mem.KickoffDelivered)
	}
	out, err := DecideWaveSwarmD(in)
	return err == nil && out == "yes"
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

func sortedMapKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
