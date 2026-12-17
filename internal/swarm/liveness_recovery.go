package swarm

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
)

// pickHealthyFamilyVerifierLocked selects a deterministic live, non-bloated, non-inherited
// verifier in model family fam (excluding excludeName and any names in excludeSet) for rotation handoff.
func (ls *liveSwarm) pickHealthyFamilyVerifierLocked(fam, excludeName string, excludeSet ...string) string {
	if ls == nil || !ls.aggregate.Hydrated() {
		return ""
	}
	var candidates []*MemberRecord
	for _, mem := range ls.aggregate.Members() {
		if mem == nil || mem.Role != RoleVerifier || mem.State == MemberStateKilled || mem.Inherited || mem.NeedsRotation || mem.Name == excludeName {
			continue
		}
		if len(excludeSet) > 0 && slices.Contains(excludeSet, mem.Name) {
			continue
		}
		if nonEmpty(mem.ModelFamily, "other") != fam {
			continue
		}
		candidates = append(candidates, mem)
	}
	if len(candidates) == 0 {
		return ""
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].ReviewsCompleted != candidates[j].ReviewsCompleted {
			return candidates[i].ReviewsCompleted < candidates[j].ReviewsCompleted
		}
		return candidates[i].Name < candidates[j].Name
	})
	return candidates[0].Name
}

// replaceWitnessInSlice replaces oldName with newName in place without duplicating or
// shrinking the witness list. If newName is already present in list, it refuses the
// replacement so witness quorum count is never silently reduced.
func replaceWitnessInSlice(list []string, oldName, newName string) ([]string, bool) {
	if len(list) == 0 || oldName == "" || newName == "" || oldName == newName {
		return list, false
	}
	if slices.Contains(list, newName) {
		return list, false
	}
	changed := false
	out := make([]string, len(list))
	for i, wn := range list {
		if wn == oldName {
			out[i] = newName
			changed = true
		} else {
			out[i] = wn
		}
	}
	if !changed {
		return list, false
	}
	return out, true
}

func isPreClaimTaskStatus(st string) bool {
	switch st {
	case TaskStatusUnclaimed, TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusWaitingHold, TaskStatusWaitingPaths:
		return true
	default:
		return false
	}
}

// rewritePreClaimWitnessLocked rewrites oldWitness -> newWitness on all pre-claim tasks
// (RequiredWitnesses and PendingReclaim.Witnesses) before oldWitness is retired, preventing
// downstream unclaimed/waiting tasks from stranding behind a killed verifier.
func (m *Manager) rewritePreClaimWitnessLocked(ls *liveSwarm, oldWitness, newWitness string, now time.Time) []string {
	if ls == nil || !ls.aggregate.Hydrated() || oldWitness == "" || newWitness == "" || oldWitness == newWitness {
		return nil
	}
	oldFam := "other"
	if om := ls.aggregate.Member(oldWitness); om != nil {
		oldFam = nonEmpty(om.ModelFamily, "other")
	}
	var rewritten []string
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil || !isPreClaimTaskStatus(t.Status) {
			continue
		}
		var newReq, newPending []string
		updateReq, updatePending := false, false
		if slices.Contains(t.RequiredWitnesses, oldWitness) {
			rep := newWitness
			if slices.Contains(t.RequiredWitnesses, rep) {
				rep = ls.pickHealthyFamilyVerifierLocked(oldFam, oldWitness, t.RequiredWitnesses...)
			}
			if updated, ok := replaceWitnessInSlice(t.RequiredWitnesses, oldWitness, rep); ok {
				newReq = updated
				updateReq = true
			}
		}
		if t.PendingReclaim != nil && slices.Contains(t.PendingReclaim.Witnesses, oldWitness) {
			rep := newWitness
			if slices.Contains(t.PendingReclaim.Witnesses, rep) {
				rep = ls.pickHealthyFamilyVerifierLocked(oldFam, oldWitness, t.PendingReclaim.Witnesses...)
			}
			if updated, ok := replaceWitnessInSlice(t.PendingReclaim.Witnesses, oldWitness, rep); ok {
				newPending = updated
				updatePending = true
			}
		}
		if updateReq || updatePending {
			if _, ok := ls.aggregate.RewritePreClaimTaskWitnesses(t.Name, newReq, updateReq, newPending, updatePending, now); ok {
				ls.dirtySet.MarkTask(t.Name)
				if ls.readyDispatchErr != nil {
					delete(ls.readyDispatchErr, t.Name)
				}
				rewritten = append(rewritten, t.Name)
			}
		}
	}
	if len(rewritten) > 0 {
		ls.aggregate.Touch(now)
		ls.dirtySet.MarkMeta()
		ls.dirty.Store(true)
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:   BoardKindSystem,
			Action: "witness_rotated",
			Author: RoleCoordinator,
			Text:   fmt.Sprintf("Rotated retiring verifier @%s -> @%s on %d pre-claim task(s): %s", oldWitness, newWitness, len(rewritten), strings.Join(rewritten, ", ")),
			Meta: map[string]string{
				"old_witness": oldWitness,
				"new_witness": newWitness,
				"tasks":       strings.Join(rewritten, ","),
			},
		})
	}
	return rewritten
}

// collectLivenessRecoverySnapshot collects ready-task starvation candidates, local
// ghost-working workers (MemberStateWorking with 0 active leases past ghostWorkingTimeout),
// and quiescent swarms (active non-delegated leases with every live non-coordinator member
// explicitly parked and no pending unread wakes past quiescenceTimeout) holding at most one
// ls.mu.RLock() at a time and performing zero LS RPCs.
func (m *Manager) collectLivenessRecoverySnapshot(ghostWorkingTimeout, quiescenceTimeout time.Duration) ([]starvedReadyTask, []ghostWorkingMember, []quiescentSwarm) {
	if m == nil {
		return nil, nil, nil
	}
	m.mu.RLock()
	list := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			list = append(list, ls)
		}
	}
	m.mu.RUnlock()

	now := m.nowForLineage().UTC()
	var starvedReady []starvedReadyTask
	var ghostWorkers []ghostWorkingMember
	var quiescentSwarms []quiescentSwarm

	for _, ls := range list {
		if !ls.active.Load() {
			continue
		}
		ls.mu.RLock()
		if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
			ls.mu.RUnlock()
			continue
		}
		swarmID := ls.aggregate.SwarmID()
		var coordConv, coordModel string
		if cm := ls.aggregate.Member(RoleCoordinator); cm != nil && cm.State != MemberStateKilled {
			coordConv = cm.ConversationID
			coordModel = cm.ModelEnum
		}
		tasks := ls.aggregate.Tasks()
		members := ls.aggregate.Members()
		busyWorkers := make(map[string]bool)
		activeCount := 0
		inReviewCount := 0
		for _, t := range tasks {
			if t == nil {
				continue
			}
			switch t.Status {
			case TaskStatusActive:
				activeCount++
				if t.Assignee != "" {
					busyWorkers[t.Assignee] = true
				}
			case TaskStatusReported, TaskStatusReviewed:
				inReviewCount++
			}
		}

		// Collect local ghost-working dispatchable workers (State=working, 0 active leases,
		// no unread pending wake, quiet past ghostWorkingTimeout).
		if ghostWorkingTimeout > 0 {
			swarmUpdatedAt := ls.aggregate.UpdatedAt()
			for _, mem := range members {
				if mem == nil || !IsDispatchableWorkerRole(mem.Role) || mem.State != MemberStateWorking {
					continue
				}
				if mem.ConversationID == "" || mem.Transport == TransportComlink || isComlinkConvID(mem.ConversationID) {
					continue
				}
				if busyWorkers[mem.Name] {
					continue
				}
				if mem.PendingWakeSeq > mem.LastReadSeq {
					continue
				}
				lastAct := mem.LastActiveAt
				if atomicAct := m.getMemberAtomicLastActiveAt(swarmID, mem.Name, mem.ConversationID); atomicAct.After(lastAct) {
					lastAct = atomicAct
				}
				if lastAct.IsZero() {
					lastAct = mem.CreatedAt
				}
				if lastAct.IsZero() {
					lastAct = swarmUpdatedAt
				}
				if now.Sub(lastAct) < ghostWorkingTimeout {
					continue
				}
				ghostWorkers = append(ghostWorkers, ghostWorkingMember{
					swarmID:    swarmID,
					memberName: mem.Name,
					convID:     mem.ConversationID,
					idleFor:    now.Sub(lastAct),
				})
			}
		}

		// Collect quiescent swarms: activeCount > 0, inReviewCount == 0, no active task has an
		// active child swarm, every live non-coordinator member is explicitly waiting with
		// PendingWakeSeq <= LastReadSeq, and no non-coordinator member/active task was active
		// within quiescenceTimeout.
		if quiescenceTimeout > 0 && activeCount > 0 && inReviewCount == 0 {
			hasDelegated := false
			var activeTaskNames []string
			var leaseKeyParts []string
			tasksByAssignee := make(map[string][]string)
			var latestAct time.Time
			for _, tn := range ls.aggregate.TaskOrder() {
				t := tasks[tn]
				if t == nil || t.Status != TaskStatusActive {
					continue
				}
				if ls.hasActiveChildSwarmLocked(t) {
					hasDelegated = true
					break
				}
				activeTaskNames = append(activeTaskNames, t.Name)
				leaseKeyParts = append(leaseKeyParts, fmt.Sprintf("%s:%d:%s", t.Name, t.Generation, t.Assignee))
				if t.Assignee != "" {
					tasksByAssignee[t.Assignee] = append(tasksByAssignee[t.Assignee], t.Name)
				}
				if t.UpdatedAt.After(latestAct) {
					latestAct = t.UpdatedAt
				}
			}
			if !hasDelegated && len(activeTaskNames) > 0 {
				allParked := true
				liveNonCoord := 0
				var holders []quiescentLeaseHolder
				for _, mem := range members {
					if mem == nil || mem.State == MemberStateKilled || mem.Name == RoleCoordinator {
						continue
					}
					liveNonCoord++
					if mem.State != MemberStateWaiting || !mem.WaitingExplicit || mem.PendingWakeSeq > mem.LastReadSeq {
						allParked = false
						break
					}
					lastAct := mem.LastActiveAt
					if atomicAct := m.getMemberAtomicLastActiveAt(swarmID, mem.Name, mem.ConversationID); atomicAct.After(lastAct) {
						lastAct = atomicAct
					}
					if lastAct.IsZero() {
						lastAct = mem.CreatedAt
					}
					if lastAct.After(latestAct) {
						latestAct = lastAct
					}
					if held := tasksByAssignee[mem.Name]; len(held) > 0 {
						sort.Strings(held)
						holders = append(holders, quiescentLeaseHolder{
							memberName: mem.Name,
							convID:     mem.ConversationID,
							modelEnum:  mem.ModelEnum,
							taskNames:  held,
						})
					}
				}
				if allParked && liveNonCoord > 0 && !latestAct.IsZero() && now.Sub(latestAct) >= quiescenceTimeout {
					sort.Strings(activeTaskNames)
					sort.Strings(leaseKeyParts)
					sort.Slice(holders, func(i, j int) bool { return holders[i].memberName < holders[j].memberName })
					quiescentSwarms = append(quiescentSwarms, quiescentSwarm{
						swarmID:      swarmID,
						leaseKey:     strings.Join(leaseKeyParts, ","),
						boardSeq:     ls.aggregate.BoardSeq(),
						activeTasks:  activeTaskNames,
						idleFor:      now.Sub(latestAct),
						coordConvID:  coordConv,
						coordModel:   coordModel,
						leaseHolders: holders,
					})
				}
			}
		}

		// Collect ready Unclaimed tasks that cannot make forward progress under AutoDispatch.
		if ls.aggregate.AutoDispatch() {
			budgetExceeded := false
			if ls.treeTracker != nil {
				if exceeded, _ := ls.treeTracker.IsBudgetExceeded(ls.swarmID, m.usageTracker); exceeded {
					budgetExceeded = true
				}
			}
			if !budgetExceeded {
				var allLiveWorkerPrefixes []string
				for _, mem := range members {
					if mem != nil && IsDispatchableWorkerRole(mem.Role) && mem.State != MemberStateKilled && mem.State != MemberStateMCPDetached && mem.TaskPrefix != "" {
						if !slices.Contains(allLiveWorkerPrefixes, mem.TaskPrefix) {
							allLiveWorkerPrefixes = append(allLiveWorkerPrefixes, mem.TaskPrefix)
						}
					}
				}
				boardSeq := ls.aggregate.BoardSeq()
				for _, tn := range ls.aggregate.TaskOrder() {
					t := tasks[tn]
					if t == nil || !t.PlanRegistered || t.Status != TaskStatusUnclaimed || ls.aggregate.TaskOperationToken(t.Name) != 0 {
						continue
					}
					if !ls.taskDepsAndGatesReadyLocked(t) {
						continue
					}
					dispatchErr := ""
					if ls.readyDispatchErr != nil {
						dispatchErr = ls.readyDispatchErr[t.Name]
					}
					hasDedicatedPool := false
					for _, pfx := range allLiveWorkerPrefixes {
						if strings.HasPrefix(t.Name, pfx) {
							hasDedicatedPool = true
							break
						}
					}
					stealable := m.isPrefixTaskStealableLocked(ls, t, now)
					matchingLive := 0
					matchingBusy := 0
					matchingWaiting := 0
					for _, mem := range members {
						if mem == nil || !IsDispatchableWorkerRole(mem.Role) || mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached {
							continue
						}
						if !memberMatchesTaskRequirements(mem, t) || ls.isReadOnlyWorkerBlockedFromWritableTaskLocked(mem, t) || m.checkObligationLocked(ls, mem, t) != nil {
							continue
						}
						if mem.TaskPrefix != "" {
							if !strings.HasPrefix(t.Name, mem.TaskPrefix) && !stealable {
								continue
							}
						} else if hasDedicatedPool && !stealable {
							continue
						}
						matchingLive++
						if busyWorkers[mem.Name] {
							matchingBusy++
						} else if mem.State == MemberStateWaiting {
							matchingWaiting++
						}
					}

					hardClaimErr := strings.HasPrefix(dispatchErr, "claim failed:")
					pathBlocked := dispatchErr == "blocked by owned_paths conflict"
					swarmIdle := activeCount == 0 && inReviewCount == 0
					isStarved := hardClaimErr || swarmIdle || matchingLive == 0 || (matchingBusy == 0 && !pathBlocked)
					if !isStarved {
						continue
					}
					reason := dispatchErr
					if reason == "" {
						switch {
						case matchingLive == 0:
							reason = "no live worker matches task requirements/prefix"
						case matchingWaiting == 0:
							reason = "matching worker(s) not in waiting state (0 active leases)"
						default:
							reason = "ready task remained unclaimed with no active progress"
						}
					}
					starvedReady = append(starvedReady, starvedReadyTask{
						swarmID:     swarmID,
						taskName:    t.Name,
						purpose:     t.Purpose,
						reason:      reason,
						boardSeq:    boardSeq,
						coordConvID: coordConv,
						coordModel:  coordModel,
					})
				}
			}
		}
		ls.mu.RUnlock()
	}
	return starvedReady, ghostWorkers, quiescentSwarms
}

func (m *Manager) escalateQuiescentSwarm(qs quiescentSwarm) {
	if m == nil || qs.swarmID == "" || qs.leaseKey == "" {
		return
	}
	evID := fmt.Sprintf("swarm-quiescent-%s-%s", qs.swarmID, qs.leaseKey)
	if m.hasAttentionEvent(qs.swarmID, evID) {
		return
	}
	rounded := qs.idleFor.Round(time.Second)
	if rounded <= 0 {
		rounded = qs.idleFor
	}
	taskList := strings.Join(qs.activeTasks, ", ")
	var holderNames []string
	for _, h := range qs.leaseHolders {
		holderNames = append(holderNames, "@"+h.memberName)
	}
	boardSeq := qs.boardSeq
	ls, err := m.getLiveShallow(qs.swarmID)
	if err != nil || m.lockHydrated(ls) != nil {
		return
	}
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() || ls.aggregate.HasAttentionID(evID) {
		ls.mu.Unlock()
		return
	}
	stillQuiescent := false
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		if t.Status == TaskStatusReported || t.Status == TaskStatusReviewed || (t.Status == TaskStatusActive && ls.hasActiveChildSwarmLocked(t)) {
			stillQuiescent = false
			break
		}
		if t.Status == TaskStatusActive {
			stillQuiescent = true
		}
	}
	if !stillQuiescent {
		ls.mu.Unlock()
		return
	}
	entry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:    BoardKindSystem,
		Action:  "swarm_quiescent",
		Author:  RoleCoordinator,
		Channel: DefaultChannelHazards,
		Text:    fmt.Sprintf("Swarm quiescent for %s with %d active non-delegated task(s) (%s) while all live non-coordinator members are explicitly parked. Escalating to @coordinator.", rounded, len(qs.activeTasks), taskList),
		Meta: map[string]string{
			"active_tasks": strings.Join(qs.activeTasks, ","),
			"lease_key":    qs.leaseKey,
			"idle_for":     rounded.String(),
		},
	})
	if entry.Seq > 0 {
		boardSeq = entry.Seq
	}
	m.markDirtyLocked(ls)
	ls.mu.Unlock()

	m.recordAttention(qs.swarmID, AttentionEvent{
		ID:      evID,
		Kind:    "swarm_quiescent",
		Summary: fmt.Sprintf("Swarm quiescent for %s with active task(s): %s", rounded, taskList),
		Detail:  fmt.Sprintf("All live non-coordinator members are explicitly parked with no pending wakes while active non-delegated task(s) remain (%s); escalated to @coordinator", taskList),
	})
	if m.waker == nil {
		return
	}
	if qs.coordConvID != "" {
		actionHint := fmt.Sprintf("- [SWARM QUIESCENCE] Active non-delegated task(s) [%s] have been idle for %s while every live non-coordinator member is explicitly parked with no pending wakes (holders: %s). Inspect via `nex_swarm_status(swarm_id=%q)` and wake/reassign via `nex_board_post` or `nex_task_resolve`.",
			taskList, rounded, nonEmpty(strings.Join(holderNames, ", "), "none"), qs.swarmID)
		m.waker.ScheduleEvent(wakeRequest{
			swarmID:      qs.swarmID,
			memberName:   RoleCoordinator,
			convID:       qs.coordConvID,
			modelEnum:    qs.coordModel,
			seq:          boardSeq,
			reason:       fmt.Sprintf("swarm quiescent with active task(s): %s", taskList),
			actionPrompt: actionHint,
			urgent:       true,
			commitment:   true,
		})
	}
	for _, lh := range qs.leaseHolders {
		if lh.convID == "" || isComlinkConvID(lh.convID) {
			continue
		}
		heldList := strings.Join(lh.taskNames, ", ")
		actionHint := fmt.Sprintf("- [SWARM QUIESCENCE RE-WAKE] The swarm has been quiescent for %s while you are parked holding active non-delegated task(s) [%s]. Resume and submit via `nex_work_report(swarm_id=%q, task_name=..., park=true)`, delegate to a child swarm, or report your blocker to @coordinator.",
			rounded, heldList, qs.swarmID)
		m.waker.ScheduleEvent(wakeRequest{
			swarmID:      qs.swarmID,
			memberName:   lh.memberName,
			convID:       lh.convID,
			modelEnum:    lh.modelEnum,
			seq:          boardSeq,
			reason:       fmt.Sprintf("swarm quiescent while holding active task(s): %s", heldList),
			actionPrompt: actionHint,
			urgent:       true,
			commitment:   true,
		})
	}
}

func (m *Manager) escalateStarvedReadyTask(st starvedReadyTask, elapsed time.Duration) {
	if m == nil {
		return
	}
	rounded := elapsed.Round(time.Second)
	if rounded <= 0 {
		rounded = elapsed
	}
	m.recordAttention(st.swarmID, AttentionEvent{
		ID:       fmt.Sprintf("ready-starved-%s-%d", st.taskName, st.boardSeq),
		Kind:     "ready_task_starved",
		TaskName: st.taskName,
		Summary:  fmt.Sprintf("Ready task %q unclaimed for %s (%s)", st.taskName, rounded, st.reason),
		Detail:   fmt.Sprintf("Escalated to @coordinator: ready task %q cannot be auto-dispatched (%s)", st.taskName, st.reason),
	})
	boardSeq := st.boardSeq
	if ls, err := m.getLiveShallow(st.swarmID); err == nil && m.lockHydrated(ls) == nil {
		if ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive {
			entry, _ := m.appendBoardLocked(ls, BoardEntry{
				Kind:     BoardKindSystem,
				Action:   "ready_task_starved",
				Author:   RoleCoordinator,
				Channel:  DefaultChannelHazards,
				TaskName: st.taskName,
				Text:     fmt.Sprintf("Ready task %q has remained unclaimed for %s (%s). Escalating to @coordinator.", st.taskName, rounded, st.reason),
				Meta: map[string]string{
					"task_name": st.taskName,
					"reason":    st.reason,
					"elapsed":   rounded.String(),
				},
			})
			boardSeq = entry.Seq
			m.markDirtyLocked(ls)
		}
		ls.mu.Unlock()
	}
	if st.coordConvID == "" || m.waker == nil {
		return
	}
	actionHint := fmt.Sprintf("- [READY TASK STARVATION] Task %q (Purpose: %s) is ready & unclaimed for %s and cannot auto-dispatch: %s. Inspect via `nex_swarm_status(swarm_id=%q)` and unblock via `nex_task_mutate` (e.g. update required_witnesses/required_agent), `nex_worker_spawn`, or `nex_task_claim`.",
		st.taskName, truncateWakeTaskText(st.purpose, maxWakeTaskTextLen), rounded, st.reason, st.swarmID)
	m.waker.ScheduleEvent(wakeRequest{
		swarmID:      st.swarmID,
		memberName:   RoleCoordinator,
		convID:       st.coordConvID,
		modelEnum:    st.coordModel,
		seq:          boardSeq,
		reason:       fmt.Sprintf("ready task %q starved unclaimed (%s)", st.taskName, st.reason),
		actionPrompt: actionHint,
		urgent:       true,
		commitment:   true,
	})
}

func (m *Manager) recoverGhostWorkingMember(gw ghostWorkingMember, lsStatus string, ghostWorkingTimeout time.Duration) bool {
	if m == nil {
		return false
	}
	ls, err := m.getLiveShallow(gw.swarmID)
	if err != nil || m.lockHydrated(ls) != nil {
		return false
	}
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		ls.mu.Unlock()
		return false
	}
	mem := ls.aggregate.Member(gw.memberName)
	if mem == nil || !IsDispatchableWorkerRole(mem.Role) || mem.State != MemberStateWorking ||
		mem.Transport == TransportComlink || isComlinkConvID(mem.ConversationID) ||
		mem.PendingWakeSeq > mem.LastReadSeq || ls.memberHasActiveTaskLeaseLocked(mem.Name, "") {
		ls.mu.Unlock()
		return false
	}
	now := m.nowForLineage().UTC()
	lastAct := mem.LastActiveAt
	if atomicAct := m.getMemberAtomicLastActiveAt(ls.aggregate.SwarmID(), mem.Name, mem.ConversationID); atomicAct.After(lastAct) {
		lastAct = atomicAct
	}
	if lastAct.IsZero() {
		lastAct = mem.CreatedAt
	}
	if lastAct.IsZero() {
		lastAct = ls.aggregate.UpdatedAt()
	}
	if ghostWorkingTimeout > 0 && now.Sub(lastAct) < ghostWorkingTimeout {
		ls.mu.Unlock()
		return false
	}
	idleFor := now.Sub(lastAct).Round(time.Second)
	if _, err := ls.aggregate.RecoverGhostWorkingMember(lifecycle.ObserveEnrollment(mem), now); err != nil {
		ls.mu.Unlock()
		return false
	}
	ls.dirtySet.MarkMember(mem.Name)
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:   BoardKindSystem,
		Action: "ghost_working_recovered",
		Author: RoleCoordinator,
		Text:   fmt.Sprintf("Auto-recovered ghost-working @%s (0 active leases, LS %s for %s) -> waiting", mem.Name, nonEmpty(lsStatus, "IDLE"), idleFor),
		Meta: map[string]string{
			"member":    mem.Name,
			"ls_status": nonEmpty(lsStatus, "IDLE"),
			"idle_for":  idleFor.String(),
		},
	})
	var dWakes []wakeRequest
	if ls.aggregate.AutoDispatch() && !ls.aggregate.Paused() {
		dWakes = m.autoDispatchUnlockedLocked(ls, true)
	}
	m.scheduleDirtyFlushLocked(ls)
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if len(dWakes) > 0 {
		m.scheduleActiveConvsSync()
		for _, wk := range dWakes {
			m.waker.ScheduleEvent(wk)
		}
	}
	return true
}
