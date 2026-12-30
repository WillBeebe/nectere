package comlinkbridge

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func compactSessionRecentSteps(steps []lsclient.SessionStepSummary) []lsclient.SessionStepSummary {
	if len(steps) == 0 {
		return nil
	}
	start := 0
	if len(steps) > maxProgressRecentSteps {
		start = len(steps) - maxProgressRecentSteps
	}
	out := make([]lsclient.SessionStepSummary, 0, len(steps)-start)
	for _, s := range steps[start:] {
		out = append(out, lsclient.SessionStepSummary{
			Type:      truncateRunes(strings.TrimSpace(s.Type), 64),
			Status:    truncateRunes(strings.TrimSpace(s.Status), 64),
			Category:  truncateRunes(strings.TrimSpace(s.Category), 32),
			ToolName:  truncateRunes(strings.TrimSpace(s.ToolName), maxProgressStepDetail),
			Target:    truncateRunes(strings.TrimSpace(s.Target), maxProgressStepDetail),
			Error:     truncateRunes(strings.TrimSpace(s.Error), maxProgressStepDetail),
			StepIndex: s.StepIndex,
			Mutating:  s.Mutating,
		})
	}
	return out
}

func (h *InboundDaemonHandler) buildRemoteTaskProgress(
	ctx context.Context,
	handle *inboundRunHandle,
	cascadeID string,
	snap *lsclient.TrajectorySnapshot,
	now time.Time,
) RemoteTaskProgress {
	curEnum, curLabel := handle.currentModel()
	prog := RemoteTaskProgress{
		SwarmID:           handle.key.swarmID,
		MemberName:        handle.key.memberName,
		TaskName:          handle.key.taskName,
		CascadeID:         cascadeID,
		CurrentModel:      nonEmptyString(curEnum, curLabel),
		CurrentModelLabel: curLabel,
		Generation:        handle.key.generation,
		ObservedAtUnixMs:  now.UnixMilli(),
	}

	pCtx, pCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer pCancel()

	var ss *lsclient.SessionState
	if ssp, ok := h.opts.LS.(lsclient.SessionStateProvider); ok {
		if fetched, err := ssp.GetCascadeSessionState(pCtx, cascadeID); err == nil && fetched != nil {
			ss = fetched
		}
	}

	if ss != nil {
		prog.Status = ss.Status
		if prog.Status == "" && snap != nil {
			prog.Status = snap.Status
		}
		prog.StepCount = ss.StepCount
		if snap != nil && int(snap.StepCount) > prog.StepCount {
			prog.StepCount = int(snap.StepCount)
		}
		prog.UserTurns = ss.UserTurns
		prog.PlannerResponses = ss.PlannerResponses
		prog.ReadSteps = ss.ReadSteps
		prog.EditSteps = ss.EditSteps
		prog.CommandSteps = ss.CommandSteps
		prog.MCPSteps = ss.MCPSteps
		prog.ErrorSteps = ss.ErrorSteps
		prog.RecentErrors = ss.RecentErrors
		prog.WaitingStepCount = ss.WaitingStepCount
		if snap != nil && len(snap.WaitingSteps) > prog.WaitingStepCount {
			prog.WaitingStepCount = len(snap.WaitingSteps)
		}
		prog.CheckpointCount = ss.CheckpointCount
		prog.LastCheckpointStep = ss.LastCheckpointStep
		prog.StepsSinceCheckpoint = ss.StepsSinceCheckpoint
		if prog.StepsSinceCheckpoint <= 0 && prog.CheckpointCount == 0 {
			prog.StepsSinceCheckpoint = prog.StepCount
		}
		prog.ActiveMutatingTool = ss.ActiveMutatingTool
		prog.ActivePlannerResponse = ss.ActivePlannerResponse
		prog.ReportingWork = ss.ReportingWork
		prog.ContractToolCalled = ss.ContractToolCalled
		reply := strings.TrimSpace(ss.LastReplyExcerpt)
		if reply == "" && snap != nil {
			reply = strings.TrimSpace(snap.LastReply)
		}
		prog.LastReplyExcerpt = truncateRunes(reply, maxProgressReplyExcerpt)
		errText := strings.TrimSpace(ss.LastError)
		if errText == "" && snap != nil {
			errText = strings.TrimSpace(snap.LastError)
		}
		prog.LastError = truncateRunes(errText, maxProgressErrorExcerpt)
		prog.RecentSteps = compactSessionRecentSteps(ss.RecentSteps)
		if hasNonZeroTokenUsage(ss.Usage) {
			prog.Usage = cloneTokenUsage(ss.Usage)
		}
	} else if snap != nil {
		prog.Status = snap.Status
		prog.StepCount = int(snap.StepCount)
		prog.WaitingStepCount = len(snap.WaitingSteps)
		if prog.WaitingStepCount == 0 && strings.Contains(strings.ToUpper(strings.TrimSpace(snap.Status)), "WAITING") {
			prog.WaitingStepCount = 1
		}
		prog.StepsSinceCheckpoint = prog.StepCount
		prog.LastReplyExcerpt = truncateRunes(strings.TrimSpace(snap.LastReply), maxProgressReplyExcerpt)
		prog.LastError = truncateRunes(strings.TrimSpace(snap.LastError), maxProgressErrorExcerpt)
		if prog.LastError != "" {
			prog.ErrorSteps = 1
			prog.RecentErrors = 1
		}
	}

	if prog.Usage == nil {
		prog.Usage = collectCascadeTokenUsageDetail(pCtx, h.opts.LS, cascadeID)
	}
	return prog
}

func fetchInboundSessionState(ctx context.Context, ls lsclient.API, cascadeID string) (*lsclient.SessionState, error) {
	if isNilLS(ls) || strings.TrimSpace(cascadeID) == "" {
		return nil, errors.New("comlinkbridge: language server unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if ssp, ok := ls.(lsclient.SessionStateProvider); ok {
		return ssp.GetCascadeSessionState(sCtx, cascadeID)
	}
	traj, err := ls.GetCascadeTrajectory(sCtx, cascadeID)
	if err != nil || traj == nil {
		return nil, err
	}
	ss := &lsclient.SessionState{
		CascadeID:            cascadeID,
		TrajectoryID:         traj.TrajectoryID,
		Status:               traj.Status,
		LastReplyExcerpt:     truncateRunes(strings.TrimSpace(traj.LastReply), maxProgressReplyExcerpt),
		LastError:            truncateRunes(strings.TrimSpace(traj.LastError), maxProgressErrorExcerpt),
		StepCount:            int(traj.StepCount),
		WaitingStepCount:     len(traj.WaitingSteps),
		StepsSinceCheckpoint: int(traj.StepCount),
	}
	if ss.WaitingStepCount == 0 && strings.Contains(strings.ToUpper(strings.TrimSpace(traj.Status)), "WAITING") {
		ss.WaitingStepCount = 1
	}
	if traj.LastError != "" {
		ss.ErrorSteps = 1
		ss.RecentErrors = 1
	}
	if u := collectCascadeTokenUsageDetail(sCtx, ls, cascadeID); u != nil {
		ss.Usage = u
	}
	return ss, nil
}

func isInboundSessionUnsafeToInterrupt(ss *lsclient.SessionState) (reporting, unsafe bool) {
	if ss == nil {
		return false, true
	}
	if ss.ReportingWork {
		return true, true
	}
	upper := strings.ToUpper(strings.TrimSpace(ss.Status))
	unsafe = ss.WaitingStepCount > 0 || ss.ActiveMutatingTool || ss.ActivePlannerResponse || strings.Contains(upper, "WAITING")
	return false, unsafe
}

func isTerminalCascadeStatus(status string) bool {
	up := strings.ToUpper(strings.TrimSpace(status))
	matched := false
	fariVisitASCIIChunks(up, 16, func(chunk string) bool {
		res, err := DecideTerminalCascadeStatus(DecideTerminalCascadeStatusInput{
			Text: chunk,
		})
		if err == nil && res == "yes" {
			matched = true
			return true
		}
		return false
	})
	return matched
}

func confirmInboundCascadeIdle(ctx context.Context, ls lsclient.API, cascadeID string) bool {
	if isNilLS(ls) || strings.TrimSpace(cascadeID) == "" {
		return false
	}
	qCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	traj, err := ls.GetCascadeTrajectory(qCtx, cascadeID)
	if err != nil || traj == nil || len(traj.WaitingSteps) > 0 {
		return false
	}
	st := strings.ToUpper(strings.TrimSpace(traj.Status))
	return st != "" && strings.Contains(st, "IDLE")
}

func buildRemoteMidTaskContinuationPrompt(prevLabel, prevEnum, targetLabel, targetEnum, taskName string, gen uint64, compact bool) string {
	if compact && prevEnum != "" && strings.EqualFold(prevEnum, targetEnum) {
		return fmt.Sprintf(
			"[Context Compaction (%s)]\nContinue executing your remote task %q (gen %d) from the exact step where you left off without redoing finished work.\nDo NOT call nex_* MCP tools except nex_fari if already enabled. Return your final deliverable as your final message.",
			nonEmptyString(targetLabel, targetEnum), taskName, gen,
		)
	}
	fromStr := nonEmptyString(prevLabel, nonEmptyString(prevEnum, "previous"))
	toStr := nonEmptyString(targetLabel, targetEnum)
	return fmt.Sprintf(
		"[Dynamic Model Transition: %s -> %s (%s)]\nContinue executing your remote task %q (gen %d) from the exact step where you left off without redoing finished work.\nDo NOT call nex_* MCP tools except nex_fari if already enabled. Return your final deliverable as your final message.",
		fromStr, toStr, targetEnum, taskName, gen,
	)
}

func (h *InboundDaemonHandler) isRunActiveForTaper(key inboundExecKey, run *inboundRunHandle) bool {
	if h == nil || run == nil || !run.isTaperActive() {
		return false
	}
	h.mu.Lock()
	active := !h.closed && h.activeRuns[key] == run && !run.canceled && !run.cascadeCanceled && run.cascadeID != ""
	h.mu.Unlock()
	if !active {
		return false
	}
	if h.execCtx != nil && h.execCtx.Err() != nil {
		return false
	}
	return run.ctx == nil || run.ctx.Err() == nil
}

// HandleMidTaskTaper processes an inbound OpMidTaskTaper command strictly fail-closed:
// verifies NECTERE_COMLINK_ALLOWED_PARENTS, validates active (swarmID, memberName,
// taskName, generation) and !canceled, waits <=5s for a safe step, pauses non-destructively
// via CancelCascadeInvocation(ctx, cascadeID, false), waits <=4s for IDLE, resumes with
// SendUserCascadeMessage on TargetModelEnum, and replies with OpMidTaskTaperAck.
func (h *InboundDaemonHandler) HandleMidTaskTaper(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	if h == nil {
		return nil
	}
	if err := h.requireAllowedParent(meta); err != nil {
		return err
	}
	if meta.ProtoVersion == ComlinkProtoV1 {
		return ErrRemoteParentUnsupported
	}
	if h.opts.OnInboundMidTaskTaper != nil {
		return h.opts.OnInboundMidTaskTaper(ctx, meta, op)
	}
	if op.MidTaskTaper == nil {
		return errors.New("comlinkbridge: missing mid_task_taper payload")
	}

	req := *op.MidTaskTaper
	reqID := strings.TrimSpace(req.RequestID)
	swarmID := nonEmptyString(strings.TrimSpace(req.SwarmID), strings.TrimSpace(op.SwarmID))
	memberName := normalizeMember(nonEmptyString(req.MemberName, op.MemberName))
	taskName := nonEmptyString(strings.TrimSpace(req.TaskName), strings.TrimSpace(op.TaskName))
	gen := req.Generation
	if gen == 0 {
		gen = op.Generation
	}
	targetEnum := strings.TrimSpace(req.TargetModelEnum)
	targetLabel := strings.TrimSpace(req.TargetModelLabel)

	sendAck := func(ack MidTaskTaperAck) {
		if h.fed == nil || reqID == "" || h.isClosing() {
			return
		}
		ack.RequestID = reqID
		ack.SwarmID = swarmID
		ack.MemberName = memberName
		ack.TaskName = taskName
		ack.Generation = gen
		base := h.execCtx
		if base == nil {
			base = context.Background()
		}
		ackCtx, ackCancel := context.WithTimeout(base, 5*time.Second)
		_ = h.fed.SendMidTaskTaperAck(ackCtx, meta.PeerNumber, ack)
		ackCancel()
	}

	if swarmID == "" || memberName == "" || taskName == "" || gen == 0 || targetEnum == "" {
		sendAck(MidTaskTaperAck{
			Switched: false,
			Skipped:  true,
			Reason:   "invalid_request",
			Error:    "swarm_id, member_name, task_name, generation, and target_model_enum are required",
		})
		return nil
	}
	if isNilLS(h.opts.LS) {
		sendAck(MidTaskTaperAck{
			Switched: false,
			Skipped:  true,
			Reason:   "ls_unavailable",
			Error:    "language server unavailable",
		})
		return nil
	}

	key := inboundExecKey{
		peerNumber: meta.PeerNumber,
		swarmID:    swarmID,
		memberName: memberName,
		taskName:   taskName,
		generation: gen,
		opKind:     OpTaskDispatch,
	}

	h.mu.Lock()
	run := h.activeRuns[key]
	active := !h.closed && run != nil && !run.canceled && !run.cascadeCanceled && run.cascadeID != ""
	var cascadeID string
	if active {
		cascadeID = run.cascadeID
	}
	h.mu.Unlock()
	if !active || !run.isTaperActive() || (run.ctx != nil && run.ctx.Err() != nil) {
		sendAck(MidTaskTaperAck{
			Switched: false,
			Skipped:  true,
			Reason:   "task_not_active",
		})
		return nil
	}
	if !run.taperBusy.CompareAndSwap(false, true) {
		sendAck(MidTaskTaperAck{
			Switched:  false,
			Skipped:   true,
			Reason:    "taper_in_flight",
			CascadeID: cascadeID,
		})
		return nil
	}
	defer run.taperBusy.Store(false)
	elRes := revalidateTaperEligibility(meta, op, run, targetEnum, targetLabel, false)
	if !elRes.allowed() {
		sendAck(MidTaskTaperAck{Skipped: true, Reason: elRes.taperReason(), Error: elRes.failureReason()})
		return nil
	}
	advice := elRes.advice

	if ctx == nil {
		ctx = context.Background()
	}
	taperCtx, taperCancel := context.WithCancel(ctx)
	defer taperCancel()
	if run.ctx != nil {
		stopRunLink := context.AfterFunc(run.ctx, taperCancel)
		defer stopRunLink()
	}

	prevEnum, prevLabel := run.currentModel()
	if prevEnum == "" {
		prevEnum = strings.TrimSpace(req.FromModel)
	}

	// The peer owns the conversation and can use a different host from its
	// parent. Preserve a real model change even if native compaction is absent.
	compactSkipped := (req.Compact || req.CheckpointModel != "") && !lsclient.SupportsContextCompact(h.opts.LS, cascadeID)
	if compactSkipped {
		if req.Action == decisions.CompactActionCompactNow || strings.EqualFold(prevEnum, targetEnum) {
			sendAck(MidTaskTaperAck{
				Skipped: true, CompactSkipped: true, Reason: "compact_unsupported",
				CascadeID: cascadeID, PreviousModelEnum: prevEnum,
			})
			return nil
		}
		req.Compact = false
		req.CheckpointModel = ""
	}

	safeStepTimeout := defaultMidTaskSafeStepTimeout
	if req.SafeStepTimeoutMs > 0 {
		if d := time.Duration(req.SafeStepTimeoutMs) * time.Millisecond; d < safeStepTimeout {
			safeStepTimeout = d
		}
	}
	waitIdleTimeout := defaultMidTaskWaitIdleTimeout
	if req.WaitIdleTimeoutMs > 0 {
		if d := time.Duration(req.WaitIdleTimeoutMs) * time.Millisecond; d < waitIdleTimeout {
			waitIdleTimeout = d
		}
	}
	pollEvery := defaultMidTaskSafeStepPoll
	if h.waitPollInterval > 0 && h.waitPollInterval < pollEvery {
		pollEvery = h.waitPollInterval
	}

	// 1. Wait <= 5s for a safe step boundary (never interrupt WaitingSteps, ActiveMutatingTool, ActivePlannerResponse, or ReportingWork).
	safeDeadline := time.Now().Add(safeStepTimeout)
	var ss *lsclient.SessionState
	for {
		if !h.isRunActiveForTaper(key, run) {
			sendAck(MidTaskTaperAck{Switched: false, Skipped: true, Reason: "task_not_active", CascadeID: cascadeID, PreviousModelEnum: prevEnum})
			return nil
		}
		curSS, ssErr := fetchInboundSessionState(taperCtx, h.opts.LS, cascadeID)
		if ssErr != nil || curSS == nil {
			errMsg := "session state unavailable"
			if ssErr != nil {
				errMsg = ssErr.Error()
			}
			sendAck(MidTaskTaperAck{Switched: false, Skipped: true, Reason: "session_state_unavailable", Error: errMsg, CascadeID: cascadeID, PreviousModelEnum: prevEnum})
			return nil
		}
		ss = curSS
		if isTerminalCascadeStatus(ss.Status) {
			sendAck(MidTaskTaperAck{Switched: false, Skipped: true, Reason: "cascade_already_finished", CascadeID: cascadeID, PreviousModelEnum: prevEnum, StepCount: ss.StepCount, Usage: cloneTokenUsage(ss.Usage)})
			return nil
		}
		reporting, unsafe := isInboundSessionUnsafeToInterrupt(ss)
		if reporting {
			sendAck(MidTaskTaperAck{Switched: false, Skipped: true, Reason: "reporting_work", CascadeID: cascadeID, PreviousModelEnum: prevEnum, StepCount: ss.StepCount, Usage: cloneTokenUsage(ss.Usage)})
			return nil
		}
		if !unsafe {
			break
		}
		rem := time.Until(safeDeadline)
		if rem <= 0 {
			sendAck(MidTaskTaperAck{Switched: false, Skipped: true, Reason: "unsafe_step_timeout", CascadeID: cascadeID, PreviousModelEnum: prevEnum, StepCount: ss.StepCount, Usage: cloneTokenUsage(ss.Usage)})
			return nil
		}
		timer := time.NewTimer(min(pollEvery, rem))
		select {
		case <-timer.C:
		case <-taperCtx.Done():
			timer.Stop()
			reason := "context_canceled"
			if !h.isRunActiveForTaper(key, run) {
				reason = "task_canceled"
			}
			sendAck(MidTaskTaperAck{Switched: false, Skipped: true, Reason: reason, Error: taperCtx.Err().Error(), CascadeID: cascadeID, PreviousModelEnum: prevEnum})
			return nil
		}
	}

	if !h.isRunActiveForTaper(key, run) {
		sendAck(MidTaskTaperAck{Switched: false, Skipped: true, Reason: "task_not_active", CascadeID: cascadeID, PreviousModelEnum: prevEnum})
		return nil
	}

	// 2. Mark midTaskSwitching BEFORE pausing so driveInboundCascade loops cleanly instead of exiting early.
	endSwitch, ok := run.beginMidTaskSwitch()
	if !ok {
		sendAck(MidTaskTaperAck{
			Switched:          false,
			Skipped:           true,
			Reason:            "task_not_active",
			CascadeID:         cascadeID,
			PreviousModelEnum: prevEnum,
			StepCount:         ss.StepCount,
			Usage:             cloneTokenUsage(ss.Usage),
		})
		return nil
	}
	paused := false
	resumed := false
	var switchErr error
	defer func() {
		if paused && !resumed && switchErr == nil {
			switchErr = errors.New("mid-task taper paused cascade without resuming")
		}
		endSwitch(resumed, switchErr)
	}()

	interruptStart := time.Now()
	cCtx, cCancel := context.WithTimeout(taperCtx, defaultMidTaskActionTimeout)
	cancelErr := h.opts.LS.CancelCascadeInvocation(cCtx, cascadeID, false)
	cCancel()
	if cancelErr != nil {
		sendAck(MidTaskTaperAck{
			Switched:          false,
			Skipped:           true,
			Reason:            "cancel_failed",
			Error:             cancelErr.Error(),
			CascadeID:         cascadeID,
			PreviousModelEnum: prevEnum,
			StepCount:         ss.StepCount,
			Usage:             cloneTokenUsage(ss.Usage),
		})
		return nil
	}
	paused = true

	// 3. Wait <= 4s for IDLE.
	wCtx, wCancel := context.WithTimeout(taperCtx, waitIdleTimeout)
	timedOut, waitErr := h.opts.LS.WaitForConversationFullyIdle(wCtx, cascadeID, true)
	wCancel()
	if waitErr != nil || timedOut {
		if !h.isRunActiveForTaper(key, run) {
			switchErr = errors.New("mid-task taper aborted: task became inactive while waiting for IDLE")
			sendAck(MidTaskTaperAck{
				Switched:            false,
				Skipped:             true,
				Reason:              "task_canceled_during_pause",
				CascadeID:           cascadeID,
				PreviousModelEnum:   prevEnum,
				InterruptOverheadMs: time.Since(interruptStart).Milliseconds(),
				StepCount:           ss.StepCount,
				Usage:               cloneTokenUsage(ss.Usage),
			})
			return nil
		}
		if !confirmInboundCascadeIdle(taperCtx, h.opts.LS, cascadeID) {
			// Cascade did not transition to IDLE (still running); bump switchEpoch so
			// driveInboundCascade loops back into WaitForConversationFullyIdle.
			resumed = true
			errMsg := "timed out waiting for cascade IDLE"
			if waitErr != nil {
				errMsg = waitErr.Error()
			}
			sendAck(MidTaskTaperAck{
				Switched:            false,
				Skipped:             true,
				Reason:              "wait_idle_timeout",
				Error:               errMsg,
				CascadeID:           cascadeID,
				PreviousModelEnum:   prevEnum,
				InterruptOverheadMs: time.Since(interruptStart).Milliseconds(),
				StepCount:           ss.StepCount,
				Usage:               cloneTokenUsage(ss.Usage),
			})
			return nil
		}
	}

	// 4. TOCTOU guard: re-verify task is still active & uncanceled before sending continuation prompt.
	if !h.isRunActiveForTaper(key, run) {
		switchErr = errors.New("mid-task taper aborted: task became inactive during pause")
		sendAck(MidTaskTaperAck{
			Switched:            false,
			Skipped:             true,
			Reason:              "task_canceled_during_pause",
			CascadeID:           cascadeID,
			PreviousModelEnum:   prevEnum,
			InterruptOverheadMs: time.Since(interruptStart).Milliseconds(),
		})
		return nil
	}

	contPrompt := strings.TrimSpace(req.ContinuationPrompt)
	if contPrompt == "" {
		contPrompt = buildRemoteMidTaskContinuationPrompt(prevLabel, prevEnum, targetLabel, targetEnum, taskName, gen, req.Compact)
	}
	contPrompt += advice.Prompt()
	msgID := strings.TrimSpace(req.ClientMessageID)
	if msgID == "" {
		msgID = fmt.Sprintf("comlink-taper-%s-%s-g%d-%s",
			sanitizeIDToken(swarmID), sanitizeIDToken(taskName), gen, sanitizeIDToken(nonEmptyString(reqID, generateRandomHex(6))))
	}

	sCtx, sCancel := context.WithTimeout(taperCtx, defaultMidTaskActionTimeout)
	sendErr := h.opts.LS.SendUserCascadeMessage(sCtx, lsclient.SendMessageParams{
		CascadeID:       cascadeID,
		Prompt:          contPrompt,
		PlanModel:       targetEnum,
		CheckpointModel: strings.TrimSpace(req.CheckpointModel),
		Compact:         req.Compact,
		ClientMessageID: msgID,
	})
	sCancel()
	if sendErr != nil {
		// Best-effort fallback resume on previous model (without Compact/CheckpointModel)
		// so the paused cascade is not left stranded.
		var fallbackErr error
		if prevEnum != "" && (!strings.EqualFold(prevEnum, targetEnum) || req.Compact || strings.TrimSpace(req.CheckpointModel) != "") && h.isRunActiveForTaper(key, run) {
			fbRes := revalidateTaperEligibility(meta, op, run, prevEnum, prevLabel, !strings.EqualFold(prevEnum, targetEnum))
			if !fbRes.allowed() {
				fallbackErr = fmt.Errorf("%w: fallback resume denied (code=%s reason=%s)", ErrModelEligibilityRejected, fbRes.decision.Code, fbRes.failureReason())
				if fbRes.decision.Verdict == "deny" {
					run.recordEligibilityDenial(fbRes.decision.Code, fbRes.failureReason())
				}
			} else {
				fCtx, fCancel := context.WithTimeout(taperCtx, defaultMidTaskActionTimeout)
				fallbackErr = h.opts.LS.SendUserCascadeMessage(fCtx, lsclient.SendMessageParams{
					CascadeID:       cascadeID,
					Prompt:          buildRemoteMidTaskContinuationPrompt(prevLabel, prevEnum, prevLabel, prevEnum, taskName, gen, false),
					PlanModel:       prevEnum,
					ClientMessageID: msgID + "-fallback",
				})
				fCancel()
				if fallbackErr == nil {
					if h.isRunActiveForTaper(key, run) {
						persistRes := fbRes
						// Preserve monotonic stricter eligibility facts/scope without latching
						// the transient per-attempt IsFallback flag onto future primary tapers.
						persistRes.facts.Policy.IsFallback = elRes.facts.Policy.IsFallback
						run.setEligibilityState(persistRes.advice.Work, persistRes, op.SpecRevision)
						resumed = true
					} else {
						cancelCascadeBounded(h.opts.LS, cascadeID)
					}
				}
			}
		}
		if !resumed {
			if fallbackErr != nil {
				switchErr = fmt.Errorf("mid-task taper resume failed after non-destructive pause (target=%s: %w; fallback=%s: %v)",
					targetEnum, sendErr, prevEnum, fallbackErr)
			} else {
				switchErr = fmt.Errorf("mid-task taper resume failed after non-destructive pause (target=%s): %w",
					targetEnum, sendErr)
			}
		}
		sendAck(MidTaskTaperAck{
			Switched:            false,
			Skipped:             false,
			Reason:              "resume_send_failed",
			Error:               sendErr.Error(),
			CascadeID:           cascadeID,
			PreviousModelEnum:   prevEnum,
			InterruptOverheadMs: time.Since(interruptStart).Milliseconds(),
			StepCount:           ss.StepCount,
			Usage:               cloneTokenUsage(ss.Usage),
		})
		return nil
	}

	if !h.isRunActiveForTaper(key, run) {
		cancelCascadeBounded(h.opts.LS, cascadeID)
		switchErr = errors.New("mid-task taper aborted: task became inactive during resume")
		sendAck(MidTaskTaperAck{
			Switched:            false,
			Skipped:             true,
			Reason:              "task_canceled_during_pause",
			CascadeID:           cascadeID,
			PreviousModelEnum:   prevEnum,
			InterruptOverheadMs: time.Since(interruptStart).Milliseconds(),
		})
		return nil
	}

	appliedLabel := nonEmptyString(targetLabel, targetEnum)
	run.setCurrentModel(targetEnum, appliedLabel)
	run.setEligibilityState(elRes.advice.Work, elRes, op.SpecRevision)
	usage := collectCascadeTokenUsageDetail(taperCtx, h.opts.LS, cascadeID)
	if usage == nil {
		usage = cloneTokenUsage(ss.Usage)
	}
	resumed = true
	endSwitch(true, nil)

	sendAck(MidTaskTaperAck{
		Switched:            true,
		CompactSkipped:      compactSkipped,
		CascadeID:           cascadeID,
		PreviousModelEnum:   prevEnum,
		AppliedModelEnum:    targetEnum,
		AppliedModelLabel:   appliedLabel,
		InterruptOverheadMs: time.Since(interruptStart).Milliseconds(),
		StepCount:           ss.StepCount,
		Usage:               usage,
	})
	return nil
}

func tokenUsageDetailToMap(u *lsclient.TokenUsage) map[string]uint64 {
	if u == nil {
		return nil
	}
	var total uint64
	if u.InputTokens > 0 {
		total += uint64(u.InputTokens)
	}
	if u.OutputTokens > 0 {
		total += uint64(u.OutputTokens)
	}
	if u.CacheReadTokens > 0 {
		total += uint64(u.CacheReadTokens)
	}
	if u.CacheWriteTokens > 0 {
		total += uint64(u.CacheWriteTokens)
	}
	if u.ThinkingTokens > 0 {
		total += uint64(u.ThinkingTokens)
	}
	if total == 0 {
		return nil
	}
	return map[string]uint64{"total": total}
}
