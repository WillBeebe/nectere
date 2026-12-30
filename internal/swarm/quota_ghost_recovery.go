package swarm

import (
	"context"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
)

const (
	defaultQuotaResetGraceBuffer   = 5 * time.Second
	defaultQuotaResetFallbackDelay = 15 * time.Minute
	defaultGhostWorkingIdleTimeout = 2 * time.Minute
)

// RecoveryPassSummary reports evidence-driven recoveries executed during one
// RecoverQuotaAndGhostMembers sweep.
type RecoveryPassSummary struct {
	QuotaArmed         int
	QuotaRewoken       int
	TransportRewoken   int
	TransportEscalated int
	GhostRecovered     int
}

type quotaStepFingerprint struct {
	errStepIndex int32
	stepCount    int32
	errAtUnix    int64
}

func makeQuotaStepFingerprint(errStepIdx, stepCount int32, errAt time.Time) quotaStepFingerprint {
	if errStepIdx >= 0 {
		return quotaStepFingerprint{errStepIndex: errStepIdx}
	}
	var unix int64
	if !errAt.IsZero() {
		unix = errAt.UTC().Unix()
	}
	return quotaStepFingerprint{errStepIndex: -1, stepCount: stepCount, errAtUnix: unix}
}

type quotaResetWaiter struct {
	swarmID      string
	memberName   string
	convID       string
	errStepIndex int32
	stepCount    int32
	errAt        time.Time
	resetAt      time.Time
	armedAt      time.Time
	rewoken      bool
}

type transportFailureRec struct {
	lastStepCount    int32
	taskLeaseSig     string
	mcpSeqAtFailure  uint64
	rewakeAttempts   int
	escalatedToCoord bool
}

type ghostIdleObservation struct {
	firstIdleAt time.Time
	stepCount   uint32
}

type inspectedConvStep struct {
	stepCount uint32
	checkedAt time.Time
}

type quotaGhostRecoveryState struct {
	mu                  sync.Mutex
	quotaWaiters        map[string]*quotaResetWaiter     // key: swarmID + ":" + convID
	recoveredQuotaSteps map[string]quotaStepFingerprint  // key: swarmID + ":" + convID
	transportFailures   map[string]*transportFailureRec  // key: swarmID + ":" + convID
	ghostIdle           map[string]*ghostIdleObservation // key: swarmID + ":" + convID
	lastInspected       map[string]inspectedConvStep     // key: swarmID + ":" + convID
	quotaGraceBuffer    time.Duration
	quotaFallbackDelay  time.Duration
	ghostIdleThreshold  time.Duration
}

func newQuotaGhostRecoveryState() *quotaGhostRecoveryState {
	return &quotaGhostRecoveryState{
		quotaWaiters:        make(map[string]*quotaResetWaiter),
		recoveredQuotaSteps: make(map[string]quotaStepFingerprint),
		transportFailures:   make(map[string]*transportFailureRec),
		ghostIdle:           make(map[string]*ghostIdleObservation),
		lastInspected:       make(map[string]inspectedConvStep),
		quotaGraceBuffer:    defaultQuotaResetGraceBuffer,
		quotaFallbackDelay:  defaultQuotaResetFallbackDelay,
		ghostIdleThreshold:  defaultGhostWorkingIdleTimeout,
	}
}

func (m *Manager) getRecovery() *quotaGhostRecoveryState {
	if m == nil {
		return nil
	}
	if m.recovery != nil {
		return m.recovery
	}
	m.mu.Lock()
	if m.recovery == nil {
		m.recovery = newQuotaGhostRecoveryState()
	}
	rec := m.recovery
	m.mu.Unlock()
	return rec
}

func (m *Manager) recoveryQuotaWindows() (grace, fallback time.Duration) {
	rec := m.getRecovery()
	if rec == nil {
		return defaultQuotaResetGraceBuffer, defaultQuotaResetFallbackDelay
	}
	rec.mu.Lock()
	grace = rec.quotaGraceBuffer
	fallback = rec.quotaFallbackDelay
	rec.mu.Unlock()
	return grace, fallback
}

// SetRecoveryTimingForTests overrides quota-reset and ghost-working recovery
// thresholds in deterministic unit tests.
func (m *Manager) SetRecoveryTimingForTests(quotaGrace, quotaFallback, ghostIdle time.Duration) {
	rec := m.getRecovery()
	if rec == nil {
		return
	}
	rec.mu.Lock()
	if quotaGrace >= 0 {
		rec.quotaGraceBuffer = quotaGrace
	}
	if quotaFallback > 0 {
		rec.quotaFallbackDelay = quotaFallback
	}
	if ghostIdle > 0 {
		rec.ghostIdleThreshold = ghostIdle
	}
	rec.mu.Unlock()
}

func (m *Manager) armQuotaResetRecovery(swarmID, memberName, convID string, errStepIndex, stepCount int32, errAt, resetAt time.Time) bool {
	rec := m.getRecovery()
	if rec == nil || swarmID == "" || convID == "" || resetAt.IsZero() {
		return false
	}
	key := swarmID + ":" + convID
	fp := makeQuotaStepFingerprint(errStepIndex, stepCount, errAt)
	now := m.nowForLineage().UTC()
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if prevFP, ok := rec.recoveredQuotaSteps[key]; ok && prevFP == fp {
		return false
	}
	if cur, ok := rec.quotaWaiters[key]; ok && cur != nil && !cur.rewoken &&
		makeQuotaStepFingerprint(cur.errStepIndex, cur.stepCount, cur.errAt) == fp &&
		cur.resetAt.Equal(resetAt) {
		return false
	}
	rec.quotaWaiters[key] = &quotaResetWaiter{
		swarmID:      swarmID,
		memberName:   memberName,
		convID:       convID,
		errStepIndex: errStepIndex,
		stepCount:    stepCount,
		errAt:        errAt.UTC(),
		resetAt:      resetAt.UTC(),
		armedAt:      now,
	}
	return true
}

type recoveryMemberCandidate struct {
	swarmID          string
	memberName       string
	role             string
	convID           string
	modelEnum        string
	boardSeq         uint64
	coordConvID      string
	coordModelEnum   string
	policySHA        string
	allTasksTerminal bool
	activeTasks      []string
	pendingReviews   []string
	hasPendingWork   bool
	isGhostCandidate bool
}

// RecoverQuotaAndGhostMembers executes one strictly evidence-driven recovery pass
// across active local swarms:
//  1. Arms and fires post-reset wakes for local members (coordinators, verifiers,
//     and active-lease workers) whose latest LS trajectory step failed with HTTP
//     429 QUOTA_EXHAUSTED, waking them cleanly once quotaResetTimeStamp passes.
//  2. Recovers active-lease workers whose latest structured error or MCP tool-call
//     step failed with a daemon/MCP transport error ("connection refused" -> 1
//     bounded retry wake; "connection closed" or persistent failure -> coordinator
//     attention & wake). Free-form assistant prose is never inspected.
//  3. Transitions 0-lease, 0-pending-review dispatchable workers stuck in
//     MemberStateWorking while LS is explicitly IDLE past ghostIdleThreshold back
//     to MemberStateWaiting and triggers AutoDispatch (under ls.dispatchMu) when
//     enabled.
//
// It NEVER swaps reviewers on elapsed time, NEVER cancels active tasks or rewrites
// generations, and leaves healthy IDLE members with no error evidence untouched.
func (m *Manager) RecoverQuotaAndGhostMembers(ctx context.Context, now time.Time) RecoveryPassSummary {
	var out RecoveryPassSummary
	if m == nil || m.closing.Load() || m.ls == nil {
		return out
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if now.IsZero() {
		now = m.nowForLineage().UTC()
	}
	rec := m.getRecovery()
	if rec == nil {
		return out
	}

	candidates, activeKeys := m.collectRecoveryCandidates()
	rec.pruneInactive(activeKeys)
	if len(candidates) == 0 {
		return out
	}

	tCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	summaries, sErr := m.ls.GetAllCascadeTrajectories(tCtx)
	cancel()
	if sErr != nil {
		return out
	}

	rec.mu.Lock()
	grace := rec.quotaGraceBuffer
	fallbackDelay := rec.quotaFallbackDelay
	ghostThresh := rec.ghostIdleThreshold
	rec.mu.Unlock()

	// Cache per-pass GetCascadeTrajectory responses by convID so multi-swarm
	// conversations (inherited verifier pools, nested coordinators) pay at most
	// one RPC while each (swarmID, convID) evaluates independently.
	trajCache := make(map[string]*lsclient.TrajectorySnapshot)

	for _, cand := range candidates {
		if ctx.Err() != nil || m.closing.Load() {
			return out
		}
		key := cand.swarmID + ":" + cand.convID
		sum, ok := summaries[cand.convID]
		if !ok || sum.Killed {
			rec.clearGhost(key)
			continue
		}
		statusUpper := strings.ToUpper(sum.Status)
		if strings.Contains(statusUpper, "RUNNING") || sum.NotFullyIdle || len(sum.WaitingSteps) > 0 {
			// Clear ghost/quota waiters while actively running, but preserve
			// transportFailures until MCP activity succeeds or the lease changes
			// so transient retry attempts remain bounded across RUNNING->IDLE cycles.
			rec.clearRunningConversation(key)
			continue
		}

		// 1. Ghost-working recovery: strictly 0-lease, 0-pending-review dispatchable
		// workers whose LS conversation explicitly reports IDLE with unchanged step count.
		if cand.isGhostCandidate && strings.Contains(statusUpper, "IDLE") {
			if rec.noteGhostIdleAndCheckDue(key, sum.StepCount, now, ghostThresh) {
				if m.recoverGhostWorkingLocalMember(cand.swarmID, cand.memberName, cand.convID, sum.Status, now) {
					rec.clearGhost(key)
					out.GhostRecovered++
				}
			}
			continue
		}
		rec.clearGhost(key)

		if !cand.hasPendingWork {
			continue
		}

		// 2. Check already-armed 429 quota-reset waiter before issuing any trajectory RPC.
		waiterState, waiterErrIdx, waiterStepCnt, waiterErrAt, waiterResetAt := rec.checkQuotaWaiter(key, sum.StepCount, now, grace)
		switch waiterState {
		case "waiting":
			continue
		case "due":
			stepMarker := waiterErrIdx
			if stepMarker < 0 {
				stepMarker = waiterStepCnt
			}
			if m.dispatchQuotaResetWake(cand, stepMarker, waiterResetAt) {
				rec.markQuotaStepRecovered(key, waiterErrIdx, waiterStepCnt, waiterErrAt)
				rec.markTrajectoryInspected(key, sum.StepCount, now)
				out.QuotaRewoken++
			}
			continue
		}

		// Avoid redundant GetCascadeTrajectory RPCs when (swarmID, convID) StepCount has not changed.
		if !rec.shouldInspectTrajectory(key, sum.StepCount) {
			continue
		}
		snap, cached := trajCache[cand.convID]
		if !cached {
			gCtx, gCancel := context.WithTimeout(ctx, 5*time.Second)
			var gErr error
			snap, gErr = m.ls.GetCascadeTrajectory(gCtx, cand.convID)
			gCancel()
			if gErr != nil || snap == nil {
				continue
			}
			trajCache[cand.convID] = snap
		}
		rec.markTrajectoryInspected(key, sum.StepCount, now)

		// 3. HTTP 429 QUOTA_EXHAUSTED detection & post-reset scheduling.
		quotaEx := snap.QuotaExhausted
		resetAt := snap.QuotaResetAt
		if !quotaEx && (snap.LastErrorRaw != "" || snap.LastError != "") {
			quotaEx, resetAt = lsclient.ParseQuotaExhaustedReset(snap.LastErrorRaw, snap.LastError, snap.LastErrorAt, now)
		}
		if quotaEx {
			if rec.isQuotaStepRecovered(key, snap.LastErrorStepIndex, snap.StepCount, snap.LastErrorAt) {
				continue
			}
			if resetAt.IsZero() {
				anchor := snap.LastErrorAt
				if anchor.IsZero() {
					anchor = now
				}
				resetAt = anchor.Add(fallbackDelay).UTC()
			}
			if now.Before(resetAt.Add(grace)) {
				if m.armQuotaResetRecovery(cand.swarmID, cand.memberName, cand.convID, snap.LastErrorStepIndex, snap.StepCount, snap.LastErrorAt, resetAt) {
					log.Printf("[swarm/recovery] quota_429_armed swarm=%s member=%s step=%d reset_at=%s",
						cand.swarmID, cand.memberName, snap.LastErrorStepIndex, resetAt.Format(time.RFC3339))
					out.QuotaArmed++
				}
			} else {
				stepMarker := snap.LastErrorStepIndex
				if stepMarker < 0 {
					stepMarker = snap.StepCount
				}
				if m.dispatchQuotaResetWake(cand, stepMarker, resetAt) {
					rec.markQuotaStepRecovered(key, snap.LastErrorStepIndex, snap.StepCount, snap.LastErrorAt)
					out.QuotaRewoken++
				}
			}
			continue
		}

		// 4. Active-lease worker structured transport/MCP failure recovery.
		// Strictly inspect structured error / failed MCP tool steps — NEVER free-form LastReply prose.
		if len(cand.activeTasks) > 0 &&
			(lsclient.IsTransportOrMCPFailure(snap.LastErrorRaw, snap.LastError) || lsclient.IsTransportOrMCPFailure(snap.LastToolError, "")) {
			combined := strings.ToLower(snap.LastErrorRaw + "\n" + snap.LastError + "\n" + snap.LastToolError)
			isClosedPipe := strings.Contains(combined, "connection closed") || strings.Contains(combined, "transport closed")
			leaseSig := strings.Join(cand.activeTasks, ",")
			mcpSeq := m.mcpSuccessCount(cand.convID)
			action := rec.recordTransportFailure(key, snap.StepCount, leaseSig, mcpSeq, isClosedPipe)
			switch action {
			case "rewake":
				if m.dispatchTransportRetryWake(cand, snap.StepCount) {
					out.TransportRewoken++
				}
			case "escalate":
				detail := nonEmpty(snap.LastToolError, nonEmpty(snap.LastError, truncateText(snap.LastErrorRaw, 220)))
				if m.escalateWorkerTransportFailure(cand, detail, now) {
					out.TransportEscalated++
				}
			}
		}
	}
	return out
}

func (m *Manager) collectRecoveryCandidates() ([]recoveryMemberCandidate, map[string]bool) {
	m.mu.RLock()
	liveList := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			liveList = append(liveList, ls)
		}
	}
	m.mu.RUnlock()

	var out []recoveryMemberCandidate
	activeKeys := make(map[string]bool)

	for _, ls := range liveList {
		if m.rlockHydrated(ls) != nil {
			continue
		}
		if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
			ls.mu.RUnlock()
			continue
		}
		swarmID := ls.aggregate.SwarmID()
		boardSeq := ls.aggregate.BoardSeq()
		allTerminal := ls.allTasksTerminalLocked() && !ls.hasOpenAccordsLocked()

		activeTasksByMember := make(map[string][]string)
		anyActiveLeaseByMember := make(map[string]bool)
		pendingReviewsByMember := make(map[string][]string)
		for _, tn := range ls.aggregate.TaskOrder() {
			t := ls.aggregate.Task(tn)
			if t == nil {
				continue
			}
			switch t.Status {
			case TaskStatusActive:
				if t.Assignee != "" {
					anyActiveLeaseByMember[t.Assignee] = true
					if !ls.hasActiveChildSwarmLocked(t) {
						activeTasksByMember[t.Assignee] = append(activeTasksByMember[t.Assignee], t.Name)
					}
				}
			case TaskStatusReported, TaskStatusReviewed:
				if t.Status == TaskStatusReviewed && (allRequiredWitnessesReviewed(t) || isFastRejectReady(t)) {
					continue
				}
				for _, wn := range t.RequiredWitnesses {
					if slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == wn }) {
						continue
					}
					pendingReviewsByMember[wn] = append(pendingReviewsByMember[wn], t.Name)
				}
			}
		}

		var coordConv, coordModel string
		if cm := ls.aggregate.Member(RoleCoordinator); cm != nil && cm.State != MemberStateKilled && cm.ConversationID != "" {
			coordConv = cm.ConversationID
			coordModel = cm.ModelEnum
		}

		for _, mem := range ls.aggregate.Members() {
			if mem == nil || mem.State == MemberStateKilled || mem.ConversationID == "" ||
				isRemoteSwarmMember(mem) || mem.Transport == TransportExec {
				continue
			}
			key := swarmID + ":" + mem.ConversationID
			activeKeys[key] = true

			actTasks := activeTasksByMember[mem.Name]
			pendRevs := pendingReviewsByMember[mem.Name]
			var hasPending, isGhost bool
			if mem.Name == RoleCoordinator {
				hasPending = allTerminal || mem.LastWokenSeq > mem.LastReadSeq || memberHasPendingWake(mem) || mem.State == MemberStateWorking
			} else {
				hasPending = len(actTasks) > 0 || len(pendRevs) > 0
				isGhost = IsDispatchableWorkerRole(mem.Role) &&
					mem.State == MemberStateWorking &&
					!anyActiveLeaseByMember[mem.Name] &&
					len(pendRevs) == 0 &&
					mem.PendingWakeSeq <= mem.LastReadSeq
			}
			if !hasPending && !isGhost {
				continue
			}
			out = append(out, recoveryMemberCandidate{
				swarmID:          swarmID,
				memberName:       mem.Name,
				role:             mem.Role,
				convID:           mem.ConversationID,
				modelEnum:        mem.ModelEnum,
				boardSeq:         boardSeq,
				coordConvID:      coordConv,
				coordModelEnum:   coordModel,
				allTasksTerminal: allTerminal,
				activeTasks:      slices.Clone(actTasks),
				pendingReviews:   slices.Clone(pendRevs),
				policySHA:        modelguide.EligibilityPolicySHA(),
				hasPendingWork:   hasPending,
				isGhostCandidate: isGhost,
			})
		}
		ls.mu.RUnlock()
	}
	return out, activeKeys
}

func (m *Manager) dispatchQuotaResetWake(cand recoveryMemberCandidate, stepMarker int32, resetAt time.Time) bool {
	if m == nil || m.waker == nil || cand.convID == "" {
		return false
	}
	freshModel, ok := m.verifyWakeTargetEligibility(cand.swarmID, cand.memberName, cand.convID, cand.policySHA, cand.activeTasks, cand.pendingReviews)
	if !ok {
		return false
	}
	var actionPrompt string
	switch {
	case cand.memberName == RoleCoordinator && cand.allTasksTerminal:
		actionPrompt = fmt.Sprintf("- [QUOTA RESET RECOVERY] Your previous model turn hit HTTP 429 QUOTA_EXHAUSTED (reset %s). All effective tasks in %q are terminal -> inspect outputs and close via `nex_worker_manage(swarm_id=%q, action=\"finish\", status=\"completed\", kill_members=true)`.",
			resetAt.Format(time.RFC3339), cand.swarmID, cand.swarmID)
	case cand.memberName == RoleCoordinator:
		actionPrompt = fmt.Sprintf("- [QUOTA RESET RECOVERY] Your previous model turn hit HTTP 429 QUOTA_EXHAUSTED (reset %s). Quota has now reset -> call `nex_board_read(swarm_id=%q, unread_only=true)` and `nex_swarm_status(swarm_id=%q)` to resume coordination.",
			resetAt.Format(time.RFC3339), cand.swarmID, cand.swarmID)
	case len(cand.pendingReviews) > 0:
		actionPrompt = fmt.Sprintf("- [QUOTA RESET RECOVERY] Your previous review wake hit HTTP 429 QUOTA_EXHAUSTED (reset %s). Quota has now reset -> review pending task(s) [%s] via `nex_artifact_read(swarm_id=%q, task_name=...)` and submit `nex_witness_review`.",
			resetAt.Format(time.RFC3339), strings.Join(cand.pendingReviews, ", "), cand.swarmID)
	case len(cand.activeTasks) > 0:
		actionPrompt = fmt.Sprintf("- [QUOTA RESET RECOVERY] Your previous turn hit HTTP 429 QUOTA_EXHAUSTED (reset %s). Quota has now reset -> resume leased task(s) [%s] and submit `nex_work_report(swarm_id=%q, task_name=...)` when complete.",
			resetAt.Format(time.RFC3339), strings.Join(cand.activeTasks, ", "), cand.swarmID)
	default:
		return false
	}
	log.Printf("[swarm/recovery] quota_reset_rewake swarm=%s member=%s reset_at=%s",
		cand.swarmID, cand.memberName, resetAt.Format(time.RFC3339))
	m.waker.ScheduleEvent(wakeRequest{
		swarmID:      cand.swarmID,
		memberName:   cand.memberName,
		convID:       cand.convID,
		modelEnum:    freshModel,
		seq:          cand.boardSeq,
		deliveryKey:  fmt.Sprintf("qreset-s%d-%d", stepMarker, resetAt.UTC().Unix()),
		reason:       "quota reset recovery after HTTP 429",
		actionPrompt: actionPrompt,
		urgent:       true,
		commitment:   true,
	})
	return true
}

func (m *Manager) dispatchTransportRetryWake(cand recoveryMemberCandidate, stepCount int32) bool {
	if m == nil || m.waker == nil || cand.convID == "" || len(cand.activeTasks) == 0 {
		return false
	}
	freshModel, ok := m.verifyWakeTargetEligibility(cand.swarmID, cand.memberName, cand.convID, cand.policySHA, cand.activeTasks, cand.pendingReviews)
	if !ok {
		return false
	}
	actionPrompt := fmt.Sprintf("- [TRANSPORT RECOVERY] Your previous turn encountered a daemon/MCP connection error while holding active lease(s) [%s]. The daemon is online -> retry `nex_work_report(swarm_id=%q, task_name=%q, ...)` or resume your task.",
		strings.Join(cand.activeTasks, ", "), cand.swarmID, cand.activeTasks[0])
	log.Printf("[swarm/recovery] transport_retry_rewake swarm=%s member=%s tasks=%v",
		cand.swarmID, cand.memberName, cand.activeTasks)
	m.waker.ScheduleEvent(wakeRequest{
		swarmID:      cand.swarmID,
		memberName:   cand.memberName,
		convID:       cand.convID,
		modelEnum:    freshModel,
		seq:          cand.boardSeq,
		deliveryKey:  fmt.Sprintf("tretry-s%d", stepCount),
		reason:       "daemon transport recovery retry for leased task",
		actionPrompt: actionPrompt,
		urgent:       true,
		commitment:   true,
	})
	return true
}

func (m *Manager) escalateWorkerTransportFailure(cand recoveryMemberCandidate, detail string, now time.Time) bool {
	ls, err := m.getLive(cand.swarmID)
	if err != nil {
		return false
	}
	if err := m.lockHydrated(ls); err != nil {
		return false
	}
	if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		ls.mu.Unlock()
		return false
	}
	taskName := ""
	if len(cand.activeTasks) > 0 {
		taskName = cand.activeTasks[0]
	}
	evID := fmt.Sprintf("transport-failure-%s-%s-%s", cand.memberName, taskName, cand.convID[:min(8, len(cand.convID))])
	if ls.aggregate.HasAttentionID(evID) {
		ls.mu.Unlock()
		return false
	}
	summary := fmt.Sprintf("Worker @%s holds active lease %q but its MCP transport failed (%s)", cand.memberName, taskName, truncateText(detail, 140))
	ls.aggregate.AppendAttention(AttentionEvent{
		ID:             evID,
		Timestamp:      now,
		MemberName:     cand.memberName,
		TaskName:       taskName,
		ConversationID: cand.convID,
		Kind:           "transport_failure",
		Summary:        truncateText(summary, 240),
		Detail:         truncateText(detail, 320),
		Pending:        false,
	})
	boardSeq := ls.aggregate.BoardSeq()
	m.markDirtyLocked(ls)
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)

	if cand.coordConvID != "" && m.waker != nil {
		if freshCoordModel, ok := m.verifyWakeTargetEligibility(cand.swarmID, RoleCoordinator, cand.coordConvID, cand.policySHA, nil, nil); ok {
			prompt := fmt.Sprintf("- [MCP TRANSPORT FAILURE] Worker @%s holds active task lease(s) [%s] in %q but its MCP pipe closed/failed (%s). Inspect workspace changes on disk and either release/reassign the task or kill & replace @%s.",
				cand.memberName, strings.Join(cand.activeTasks, ", "), cand.swarmID, truncateText(detail, 160), cand.memberName)
			m.waker.ScheduleEvent(wakeRequest{
				swarmID:      cand.swarmID,
				memberName:   RoleCoordinator,
				convID:       cand.coordConvID,
				modelEnum:    freshCoordModel,
				seq:          boardSeq,
				deliveryKey:  "tesc-" + shortSHA256Hex(evID)[:16],
				reason:       fmt.Sprintf("worker @%s MCP transport failure on %q", cand.memberName, taskName),
				actionPrompt: prompt,
				urgent:       true,
				commitment:   true,
			})
		}
	}
	return true
}

func (m *Manager) recoverGhostWorkingLocalMember(swarmID, memberName, convID, lsStatus string, now time.Time) bool {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return false
	}
	m.refreshChildEligibilitySnapshot(ls)
	if m.lockHydrated(ls) != nil {
		return false
	}
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		ls.mu.Unlock()
		return false
	}
	mem := ls.aggregate.Member(memberName)
	if mem == nil || !IsDispatchableWorkerRole(mem.Role) || mem.State != MemberStateWorking ||
		mem.ConversationID != convID || isRemoteSwarmMember(mem) ||
		mem.PendingWakeSeq > mem.LastReadSeq || ls.memberHasActiveTaskLeaseLocked(mem.Name, "") {
		ls.mu.Unlock()
		return false
	}
	// Never touch a member with an unsatisfied pending review.
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil || (t.Status != TaskStatusReported && t.Status != TaskStatusReviewed) {
			continue
		}
		if slices.Contains(t.RequiredWitnesses, mem.Name) &&
			!slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name }) {
			ls.mu.Unlock()
			return false
		}
	}
	guard := ls.memberCursorGuardLocked(mem, "", mem.Role == RoleVerifier)
	if _, err := ls.aggregate.RecoverGhostWorkingMemberGuarded(lifecycle.ObserveEnrollment(mem), now, guard); err != nil {
		ls.mu.Unlock()
		return false
	}
	ls.dirtySet.MarkMember(mem.Name)
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:   BoardKindSystem,
		Action: "ghost_working_recovered",
		Author: RoleCoordinator,
		Text:   fmt.Sprintf("Auto-recovered ghost-working @%s (0 active leases, LS %s) -> waiting", mem.Name, nonEmpty(lsStatus, "IDLE")),
		Meta: map[string]string{
			"member":    mem.Name,
			"ls_status": nonEmpty(lsStatus, "IDLE"),
		},
	})
	shouldDispatch := ls.aggregate.AutoDispatch() && !ls.aggregate.Paused()
	m.scheduleDirtyFlushLocked(ls)
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if shouldDispatch {
		m.runPostSettlementAutoDispatch(ls)
	}
	return true
}

func (s *quotaGhostRecoveryState) pruneInactive(activeKeys map[string]bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k := range s.quotaWaiters {
		if !activeKeys[k] {
			delete(s.quotaWaiters, k)
		}
	}
	for k := range s.recoveredQuotaSteps {
		if !activeKeys[k] {
			delete(s.recoveredQuotaSteps, k)
		}
	}
	for k := range s.transportFailures {
		if !activeKeys[k] {
			delete(s.transportFailures, k)
		}
	}
	for k := range s.ghostIdle {
		if !activeKeys[k] {
			delete(s.ghostIdle, k)
		}
	}
	for k := range s.lastInspected {
		if !activeKeys[k] {
			delete(s.lastInspected, k)
		}
	}
}

func (s *quotaGhostRecoveryState) clearGhost(key string) {
	s.mu.Lock()
	delete(s.ghostIdle, key)
	s.mu.Unlock()
}

func (s *quotaGhostRecoveryState) clearRunningConversation(key string) {
	s.mu.Lock()
	delete(s.ghostIdle, key)
	delete(s.quotaWaiters, key)
	s.mu.Unlock()
}

func (s *quotaGhostRecoveryState) noteGhostIdleAndCheckDue(key string, stepCount uint32, now time.Time, threshold time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	obs, ok := s.ghostIdle[key]
	if !ok || obs.stepCount != stepCount {
		s.ghostIdle[key] = &ghostIdleObservation{firstIdleAt: now, stepCount: stepCount}
		return false
	}
	return now.Sub(obs.firstIdleAt) >= threshold
}

func (s *quotaGhostRecoveryState) checkQuotaWaiter(key string, currentSteps uint32, now time.Time, grace time.Duration) (state string, errStepIdx, stepCount int32, errAt, resetAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w, ok := s.quotaWaiters[key]
	if !ok || w == nil {
		return "", -1, 0, time.Time{}, time.Time{}
	}
	if int32(currentSteps) > w.stepCount {
		delete(s.quotaWaiters, key)
		return "", -1, 0, time.Time{}, time.Time{}
	}
	if w.rewoken {
		return "waiting", w.errStepIndex, w.stepCount, w.errAt, w.resetAt
	}
	if now.Before(w.resetAt.Add(grace)) {
		return "waiting", w.errStepIndex, w.stepCount, w.errAt, w.resetAt
	}
	w.rewoken = true
	return "due", w.errStepIndex, w.stepCount, w.errAt, w.resetAt
}

func (s *quotaGhostRecoveryState) isQuotaStepRecovered(key string, errStepIdx, stepCount int32, errAt time.Time) bool {
	fp := makeQuotaStepFingerprint(errStepIdx, stepCount, errAt)
	s.mu.Lock()
	defer s.mu.Unlock()
	prev, ok := s.recoveredQuotaSteps[key]
	return ok && prev == fp
}

func (s *quotaGhostRecoveryState) markQuotaStepRecovered(key string, errStepIdx, stepCount int32, errAt time.Time) {
	fp := makeQuotaStepFingerprint(errStepIdx, stepCount, errAt)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recoveredQuotaSteps[key] = fp
	delete(s.quotaWaiters, key)
}

func (s *quotaGhostRecoveryState) shouldInspectTrajectory(key string, stepCount uint32) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	prev, ok := s.lastInspected[key]
	return !ok || prev.stepCount != stepCount
}

func (s *quotaGhostRecoveryState) markTrajectoryInspected(key string, stepCount uint32, now time.Time) {
	s.mu.Lock()
	s.lastInspected[key] = inspectedConvStep{stepCount: stepCount, checkedAt: now}
	s.mu.Unlock()
}

func (s *quotaGhostRecoveryState) recordTransportFailure(key string, stepCount int32, leaseSig string, mcpSeq uint64, isClosedPipe bool) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	tf, ok := s.transportFailures[key]
	if !ok || tf.taskLeaseSig != leaseSig || mcpSeq > tf.mcpSeqAtFailure {
		tf = &transportFailureRec{
			taskLeaseSig:    leaseSig,
			mcpSeqAtFailure: mcpSeq,
		}
		s.transportFailures[key] = tf
	}
	if tf.lastStepCount == stepCount && (tf.rewakeAttempts > 0 || tf.escalatedToCoord) {
		return ""
	}
	tf.lastStepCount = stepCount
	if isClosedPipe || tf.rewakeAttempts >= 1 {
		if tf.escalatedToCoord {
			return ""
		}
		tf.escalatedToCoord = true
		return "escalate"
	}
	tf.rewakeAttempts++
	return "rewake"
}
