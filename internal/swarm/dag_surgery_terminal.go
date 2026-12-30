package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
)

// SkipTask transitions an unclaimed or waiting task to terminal skipped (or superseded
// when SupersededBy is non-empty), signs a TaskLifecycleReceipt, unlocks soft-dep
// downstream tasks, and optionally cascade-bypasses dead branches.
func (m *Manager) SkipTask(req SkipTaskRequest) (*TaskRecord, error) {
	_, cp, err := m.skipOrSupersedeTaskWithPreview(req, false)
	return cp, err
}

// PreviewSkipTask simulates SkipTask inside surgeryTx and rolls back cleanly with zero mutations.
func (m *Manager) PreviewSkipTask(req SkipTaskRequest) (*DagSurgeryPreview, error) {
	req.DryRun = true
	prev, _, err := m.skipOrSupersedeTaskWithPreview(req, false)
	return prev, err
}

// SupersedeTask transitions an unclaimed or waiting task to terminal superseded
// with explicit replacement task names in SupersededBy.
func (m *Manager) SupersedeTask(req SkipTaskRequest) (*TaskRecord, error) {
	_, cp, err := m.skipOrSupersedeTaskWithPreview(req, true)
	return cp, err
}

// PreviewSupersedeTask simulates SupersedeTask inside surgeryTx and rolls back cleanly with zero mutations.
func (m *Manager) PreviewSupersedeTask(req SkipTaskRequest) (*DagSurgeryPreview, error) {
	req.DryRun = true
	prev, _, err := m.skipOrSupersedeTaskWithPreview(req, true)
	return prev, err
}

func (m *Manager) skipOrSupersedeTaskWithPreview(req SkipTaskRequest, requireSupersededBy bool) (*DagSurgeryPreview, *TaskRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, nil, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil, nil, err
	}
	if req.DryRun {
		prev, cp, _, _, dryErr := m.skipTaskWithPreviewLocked(ls, caller, req, requireSupersededBy, false, true)
		ls.mu.Unlock()
		return prev, cp, dryErr
	}
	_, cp, wakes, affectedSwarms, err := m.skipTaskWithPreviewLocked(ls, caller, req, requireSupersededBy, false, false)
	shouldPostDispatch := err == nil && ls.aggregate.AutoDispatch()
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if err != nil {
		return nil, nil, err
	}
	if shouldPostDispatch {
		m.runPostSettlementAutoDispatch(ls)
	}
	if len(affectedSwarms) > 0 {
		m.DrainWaitingPathsForSwarms(affectedSwarms)
	}
	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	return nil, cp, nil
}

func (m *Manager) skipTaskLocked(ls *liveSwarm, caller string, req SkipTaskRequest, requireSupersededBy, deferPersist bool) (cp *TaskRecord, wakes []wakeRequest, affectedSwarms []string, err error) {
	_, cp, wakes, affectedSwarms, err = m.skipTaskWithPreviewLocked(ls, caller, req, requireSupersededBy, deferPersist, req.DryRun)
	return cp, wakes, affectedSwarms, err
}

func (m *Manager) skipTaskWithPreviewLocked(ls *liveSwarm, caller string, req SkipTaskRequest, requireSupersededBy, deferPersist, dryRun bool) (prev *DagSurgeryPreview, cp *TaskRecord, wakes []wakeRequest, affectedSwarms []string, err error) {
	if !canPerformDagSurgery(ls.aggregate.Member(caller)) {
		return nil, nil, nil, nil, fmt.Errorf("only coordinator or planner may skip/supersede tasks (caller=@%s)", caller)
	}
	taskName := sanitizeName(req.TaskName)
	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok || rec == nil {
		return nil, nil, nil, nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	isRejected := rec.Status == TaskStatusRejected
	isSupersedeReq := requireSupersededBy || slices.ContainsFunc(req.SupersededBy, func(s string) bool { return sanitizeName(s) != "" })
	if (!lifecycle.IsSurgeryEditableStatus(rec.Status) || rec.Lease != nil) && !(isRejected && isSupersedeReq) {
		if isSupersedeReq {
			return nil, nil, nil, nil, fmt.Errorf("cannot supersede task %q in status %q (must be unclaimed, waiting_*, waiting_hold without active lease, or rejected)", taskName, rec.Status)
		}
		return nil, nil, nil, nil, fmt.Errorf("cannot skip task %q in status %q (must be unclaimed, waiting_*, or waiting_hold without active lease)", taskName, rec.Status)
	}

	if err := ls.ensureSurgeryTasksAvailableLocked(taskName, true); err != nil {
		return nil, nil, nil, nil, err
	}

	sup, err := ls.aggregate.ValidateSurgerySupersededBy(taskName, req.SupersededBy, requireSupersededBy)
	if err != nil {
		return nil, nil, nil, nil, err
	}

	toStatus := TaskStatusSkipped
	action := "task_skipped"
	previewAction := "skip"
	reason := strings.TrimSpace(req.Reason)
	if len(sup) > 0 {
		toStatus = TaskStatusSuperseded
		action = "task_superseded"
		previewAction = "supersede"
		if reason == "" {
			reason = fmt.Sprintf("superseded by %s", strings.Join(sup, ", "))
		}
	} else if reason == "" {
		reason = "skipped by operator/coordinator"
	}

	now := time.Now().UTC()
	fromStatus := rec.Status

	delivery, err := ls.coordinateTaskChangeLocked(caller, req.CallerConvID, previewAction, rec, req, dryRun)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	// Sign lifecycle receipt BEFORE mutating task or swarm state so signing failure leaves state untouched.
	receipt, rErr := ls.signLifecycleReceiptWithTargetsLocked(caller, rec.Name, rec.TaskID, fromStatus, toStatus, reason, sup, "", "", now)
	if rErr != nil {
		return nil, nil, nil, nil, rErr
	}

	var statsBefore EffectiveTaskStats
	if dryRun {
		statsBefore = ls.aggregate.EffectiveTaskStats()
	}
	tx := ls.beginSurgeryTxLocked()
	if dryRun {
		defer tx.rollbackLocked(nil)
	}
	next, err := ls.aggregate.CompleteSurgeryTask(rec.Name, lifecycle.VersionOf(rec), receipt)
	if err != nil {
		if !dryRun {
			tx.rollbackLocked(nil)
		}
		return nil, nil, nil, nil, err
	}
	*rec = *next

	unlocked, syncTasks, committed, uErr := m.unlockSurgeryDownstreamWithModeLocked(ls, now, false, dryRun)
	if uErr != nil {
		if !dryRun {
			tx.rollbackLocked(committed)
		}
		return nil, nil, nil, nil, uErr
	}
	var bypassed []string
	if req.Cascade {
		var bErr error
		bypassed, bErr = m.autoBypassDeadBranchesErrLocked(ls, caller, reason, now, false)
		if bErr != nil {
			if !dryRun {
				tx.rollbackLocked(committed)
			}
			return nil, nil, nil, nil, bErr
		}
	}

	if dryRun {
		statsAfter := ls.aggregate.EffectiveTaskStats()
		cp = cloneTaskForSurgery(rec)
		prev = &DagSurgeryPreview{
			DryRun:               true,
			Action:               previewAction,
			TaskName:             taskName,
			WouldAffect:          lifecycle.CollectSurgeryWouldAffect([]string{taskName}, unlocked, bypassed),
			WouldBypass:          slices.Clone(bypassed),
			WouldUnlock:          slices.Clone(unlocked),
			EffectiveStatsBefore: statsBefore,
			EffectiveStatsAfter:  statsAfter,
			Task:                 cp,
		}
		return prev, cp, nil, nil, nil
	}

	ls.pruneTaskSubscriptionsLocked(taskName)
	for _, bn := range bypassed {
		ls.pruneTaskSubscriptionsLocked(bn)
	}

	msg := fmt.Sprintf("Task %q %s (from %s): %s", taskName, toStatus, fromStatus, reason)
	if len(unlocked) > 0 {
		msg += fmt.Sprintf("; unlocked: %s", strings.Join(unlocked, ", "))
	}
	if len(bypassed) > 0 {
		msg += fmt.Sprintf("; auto-bypassed: %s", strings.Join(bypassed, ", "))
	}
	meta := map[string]string{
		"from_status": fromStatus,
		"to_status":   toStatus,
		"receipt_sig": shortStr(receipt.Signature, 16),
	}
	if len(sup) > 0 {
		meta["superseded_by"] = strings.Join(sup, ",")
	}
	if len(bypassed) > 0 {
		meta["bypassed"] = strings.Join(bypassed, ",")
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:        BoardKindCommitment,
		Action:      action,
		Author:      caller,
		TaskName:    taskName,
		Channel:     "task:" + taskName,
		Text:        msg,
		ReceiptHash: receipt.Signature,
		Meta:        delivery.meta(meta),
	})

	ls.dirtySet.MarkTask(taskName)
	ls.dirtySet.MarkMeta()
	ls.aggregate.Touch(now)

	if !deferPersist {
		if fErr := ls.flushDirtyLocked(); fErr != nil {
			tx.rollbackLocked(committed)
			return nil, nil, nil, nil, fErr
		}
	}

	releaseNames := make([]string, 0, 1+len(bypassed))
	releaseNames = append(releaseNames, taskName)
	releaseNames = append(releaseNames, bypassed...)
	affectedSwarms = m.commitSurgeryPathIndexLocked(ls, releaseNames, syncTasks)

	wakes = append(wakes, m.drainWaitingPathsLocked(ls, deferPersist)...)
	wakes = ls.appendSwarmCompleteWakeIfDoneLocked(wakes, taskName)
	return nil, cloneTaskForSurgery(rec), wakes, affectedSwarms, nil
}

// CancelTask stops an active, reported, reviewed, or waiting task, releases all
// held path leases immediately, triggers DrainWaitingPathsForSwarms, cancels remote
// workers or sends an urgent local stop steer, and records a signed TaskLifecycleReceipt.
func (m *Manager) CancelTask(req CancelTaskRequest) (*TaskRecord, error) {
	_, cp, err := m.cancelTaskWithPreview(req)
	return cp, err
}

// PreviewCancelTask simulates CancelTask inside surgeryTx and rolls back cleanly with zero mutations.
func (m *Manager) PreviewCancelTask(req CancelTaskRequest) (*DagSurgeryPreview, error) {
	req.DryRun = true
	prev, _, err := m.cancelTaskWithPreview(req)
	return prev, err
}

func (m *Manager) cancelTaskWithPreview(req CancelTaskRequest) (*DagSurgeryPreview, *TaskRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, nil, err
	}
	if err := m.lockHydrated(ls); err != nil {
		return nil, nil, err
	}
	if req.DryRun {
		prev, cp, _, _, _, _, _, dryErr := m.cancelTaskWithPreviewLocked(ls, caller, req, false, true)
		ls.mu.Unlock()
		return prev, cp, dryErr
	}
	_, cp, wakes, affectedSwarms, cancelRemoteReq, staleCancelSeq, staleMembers, err := m.cancelTaskWithPreviewLocked(ls, caller, req, false, false)
	shouldPostDispatch := err == nil && ls.aggregate.AutoDispatch()
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if err != nil {
		return nil, nil, err
	}

	if m.waker != nil && len(staleMembers) > 0 {
		for _, mn := range staleMembers {
			m.waker.CancelStale(req.SwarmID, mn, staleCancelSeq)
		}
	}
	if cancelRemoteReq != nil {
		_ = m.cancelRemoteTask(context.Background(), *cancelRemoteReq)
	}
	if len(affectedSwarms) > 0 {
		m.DrainWaitingPathsForSwarms(affectedSwarms)
	}
	if shouldPostDispatch {
		m.runPostSettlementAutoDispatch(ls)
	}
	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	return nil, cp, nil
}

func (m *Manager) cancelTaskLocked(ls *liveSwarm, caller string, req CancelTaskRequest, deferPersist bool) (
	cp *TaskRecord,
	wakes []wakeRequest,
	affectedSwarms []string,
	cancelRemoteReq *RemoteTaskCancelRequest,
	staleSeq uint64,
	staleMembers []string,
	err error,
) {
	_, cp, wakes, affectedSwarms, cancelRemoteReq, staleSeq, staleMembers, err = m.cancelTaskWithPreviewLocked(ls, caller, req, deferPersist, req.DryRun)
	return cp, wakes, affectedSwarms, cancelRemoteReq, staleSeq, staleMembers, err
}

func (m *Manager) cancelTaskWithPreviewLocked(ls *liveSwarm, caller string, req CancelTaskRequest, deferPersist, dryRun bool) (
	prev *DagSurgeryPreview,
	cp *TaskRecord,
	wakes []wakeRequest,
	affectedSwarms []string,
	cancelRemoteReq *RemoteTaskCancelRequest,
	staleSeq uint64,
	staleMembers []string,
	err error,
) {
	if !canPerformDagSurgery(ls.aggregate.Member(caller)) {
		return nil, nil, nil, nil, nil, 0, nil, fmt.Errorf("only coordinator or planner may cancel tasks (caller=@%s)", caller)
	}
	taskName := sanitizeName(req.TaskName)
	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok || rec == nil {
		return nil, nil, nil, nil, nil, 0, nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if IsTaskTerminalStatus(rec.Status) {
		return nil, nil, nil, nil, nil, 0, nil, fmt.Errorf("task %q is already terminal (%s)", taskName, rec.Status)
	}

	if err := ls.ensureSurgeryTasksAvailableLocked(taskName, true); err != nil {
		return nil, nil, nil, nil, nil, 0, nil, err
	}

	now := time.Now().UTC()
	fromStatus := rec.Status
	priorAssignee := rec.Assignee
	priorGen := rec.Generation
	reason := nonEmpty(strings.TrimSpace(req.Reason), "cancelled by operator/coordinator")

	delivery, err := ls.coordinateTaskChangeLocked(caller, req.CallerConvID, "cancel", rec, req, dryRun)
	if err != nil {
		return nil, nil, nil, nil, nil, 0, nil, err
	}
	// Sign lifecycle receipt BEFORE clearing lease/status so signing failures leave active lease intact.
	receipt, rErr := ls.signLifecycleReceiptWithTargetsLocked(caller, rec.Name, rec.TaskID, fromStatus, TaskStatusCancelled, reason, nil, "", "", now)
	if rErr != nil {
		return nil, nil, nil, nil, nil, 0, nil, rErr
	}

	var statsBefore EffectiveTaskStats
	if dryRun {
		statsBefore = ls.aggregate.EffectiveTaskStats()
	}
	tx := ls.beginSurgeryTxLocked()
	if dryRun {
		defer tx.rollbackLocked(nil)
	}
	next, err := ls.aggregate.CompleteSurgeryTask(rec.Name, lifecycle.VersionOf(rec), receipt)
	if err != nil {
		if !dryRun {
			tx.rollbackLocked(nil)
		}
		return nil, nil, nil, nil, nil, 0, nil, err
	}
	*rec = *next

	unlocked, syncTasks, committed, uErr := m.unlockSurgeryDownstreamWithModeLocked(ls, now, false, dryRun)
	if uErr != nil {
		if !dryRun {
			tx.rollbackLocked(committed)
		}
		return nil, nil, nil, nil, nil, 0, nil, uErr
	}
	var bypassed []string
	if req.Cascade {
		var bErr error
		bypassed, bErr = m.autoBypassDeadBranchesErrLocked(ls, caller, reason, now, false)
		if bErr != nil {
			if !dryRun {
				tx.rollbackLocked(committed)
			}
			return nil, nil, nil, nil, nil, 0, nil, bErr
		}
	}

	if dryRun {
		statsAfter := ls.aggregate.EffectiveTaskStats()
		cp = cloneTaskForSurgery(rec)
		prev = &DagSurgeryPreview{
			DryRun:               true,
			Action:               "cancel",
			TaskName:             taskName,
			WouldAffect:          lifecycle.CollectSurgeryWouldAffect([]string{taskName}, unlocked, bypassed),
			WouldBypass:          slices.Clone(bypassed),
			WouldUnlock:          slices.Clone(unlocked),
			EffectiveStatsBefore: statsBefore,
			EffectiveStatsAfter:  statsAfter,
			Task:                 cp,
		}
		return prev, cp, nil, nil, nil, 0, nil, nil
	}

	ls.pruneTaskSubscriptionsLocked(taskName)
	for _, bn := range bypassed {
		ls.pruneTaskSubscriptionsLocked(bn)
	}

	msg := fmt.Sprintf("Task %q cancelled (from %s): %s", taskName, fromStatus, reason)
	if len(unlocked) > 0 {
		msg += fmt.Sprintf("; unlocked: %s", strings.Join(unlocked, ", "))
	}
	if len(bypassed) > 0 {
		msg += fmt.Sprintf("; auto-bypassed: %s", strings.Join(bypassed, ", "))
	}
	var mentions []string
	if priorAssignee != "" {
		mentions = append(mentions, priorAssignee)
	}
	meta := map[string]string{
		"from_status": fromStatus,
		"to_status":   TaskStatusCancelled,
		"receipt_sig": shortStr(receipt.Signature, 16),
	}
	if priorAssignee != "" {
		meta["prior_assignee"] = priorAssignee
	}
	entry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:        BoardKindCommitment,
		Action:      "task_cancelled",
		Author:      caller,
		Mentions:    mentions,
		TaskName:    taskName,
		Channel:     "task:" + taskName,
		Text:        msg,
		ReceiptHash: receipt.Signature,
		Meta:        delivery.meta(meta),
	})

	if priorAssignee != "" {
		if wm := ls.aggregate.Member(priorAssignee); wm != nil && wm.State != MemberStateKilled {
			staleMembers = append(staleMembers, priorAssignee)
			if strings.TrimSpace(wm.ComlinkPeer) != "" || wm.Transport == TransportComlink {
				cancelRemoteReq = &RemoteTaskCancelRequest{
					Peer:       strings.TrimSpace(wm.ComlinkPeer),
					SwarmID:    ls.aggregate.SwarmID(),
					MemberName: priorAssignee,
					TaskName:   taskName,
					Generation: priorGen,
					Reason:     reason,
				}
			} else if wm.ConversationID != "" {
				wakes = append(wakes, wakeRequest{
					swarmID:      ls.aggregate.SwarmID(),
					memberName:   priorAssignee,
					convID:       wm.ConversationID,
					modelEnum:    wm.ModelEnum,
					seq:          entry.Seq,
					reason:       fmt.Sprintf("STOP task %q cancelled: %s", taskName, reason),
					actionPrompt: fmt.Sprintf("- STOP / TASK CANCELLED (%s, gen %d): task %q was cancelled (%s) and its leases released. Stop work on %q immediately and claim another task or call `nex_wait(wake_mode=\"mentions\")`.", taskName, priorGen, taskName, reason, taskName),
					urgent:       true,
					commitment:   true,
					taskName:     taskName,
					generation:   priorGen,
					deliveryKey:  fmt.Sprintf("stop-cancel-%s-g%d", taskName, priorGen),
				})
			}
		}
	}
	for _, wn := range rec.RequiredWitnesses {
		if wn != "" && !slices.Contains(staleMembers, wn) {
			staleMembers = append(staleMembers, wn)
		}
	}
	if entry.Seq > 0 {
		staleSeq = entry.Seq - 1
	}

	ls.dirtySet.MarkTask(taskName)
	ls.dirtySet.MarkMeta()
	ls.aggregate.Touch(now)

	if !deferPersist {
		if fErr := ls.flushDirtyLocked(); fErr != nil {
			tx.rollbackLocked(committed)
			return nil, nil, nil, nil, nil, 0, nil, fErr
		}
	}

	releaseNames := make([]string, 0, 1+len(bypassed))
	releaseNames = append(releaseNames, taskName)
	releaseNames = append(releaseNames, bypassed...)
	affectedSwarms = m.commitSurgeryPathIndexLocked(ls, releaseNames, syncTasks)

	wakes = append(wakes, m.drainWaitingPathsLocked(ls, deferPersist)...)
	wakes = ls.appendSwarmCompleteWakeIfDoneLocked(wakes, taskName)
	return nil, cloneTaskForSurgery(rec), wakes, affectedSwarms, cancelRemoteReq, staleSeq, staleMembers, nil
}
