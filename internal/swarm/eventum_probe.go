package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nexum/v3/nex"
)

const eventumProbeRPCTimeout = 3 * time.Second

// ProbeSilentReviewResult summarizes the outcome of a single bounded,
// deduplicated Eventum silence probe against a pending review slot.
type ProbeSilentReviewResult struct {
	Action       string // "noop_not_pending" | "noop_ineligible" | "running_ok" | "confirmed_loss" | "quota_waiting" | "rewoken" | "redispatched_remote" | "skipped_remote" | "unknown_remote_status" | "ls_error"
	Reviewer     string
	QuotaResetAt time.Time
}

// EventumAttentionItem carries one unresolved Eventum reviewwatch attention
// projection into Nectere's swarm attention log and coordinator notification path.
type EventumAttentionItem struct {
	TaskName      string
	SlotID        string
	Generation    uint64
	Epoch         uint64
	State         string // "needs_attention" | "safety_hold" | "incident_opened"
	ReviewerName  string
	BlockedReason string
	NextAction    string
}

type probeSlotTarget struct {
	taskName   string
	reviewer   string
	convID     string
	modelEnum  string
	policySHA  string
	boardSeq   uint64
	assignee   string
	outcomeStr string
	summary    string
	criteria   string
	primaryDig string
	recGen     uint64
}

func resolvePendingProbeTargetLocked(
	ls *liveSwarm,
	taskName, slotID, reviewerName string,
	generation, epoch uint64,
) (probeSlotTarget, string) {
	if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		return probeSlotTarget{}, "noop_not_pending"
	}
	tn := sanitizeName(taskName)
	rec := ls.aggregate.Task(tn)
	if rec == nil || (rec.Status != TaskStatusReported && rec.Status != TaskStatusReviewed) {
		return probeSlotTarget{}, "noop_not_pending"
	}
	if generation > 0 && rec.Generation != generation {
		return probeSlotTarget{}, "noop_not_pending"
	}
	if rec.Status == TaskStatusReviewed && (allRequiredWitnessesReviewed(rec) || isFastRejectReady(rec)) {
		return probeSlotTarget{}, "noop_not_pending"
	}

	target := normalizeMemberName(reviewerName)
	if target == "" && rec.ReviewSlotState != nil && slotID != "" {
		for _, sl := range rec.ReviewSlotState.Slots {
			if sl.SlotID == slotID {
				target = sl.CurrentMember
				break
			}
		}
	}
	if rec.ReviewSlotState != nil && slotID != "" {
		matchedSlot := false
		for _, sl := range rec.ReviewSlotState.Slots {
			if sl.SlotID == slotID {
				if epoch > 0 && sl.CurrentEpoch != epoch {
					return probeSlotTarget{reviewer: target}, "noop_not_pending"
				}
				if target != "" && sl.CurrentMember != "" && target != sl.CurrentMember {
					return probeSlotTarget{reviewer: target}, "noop_not_pending"
				}
				if sl.CurrentMember != "" {
					target = sl.CurrentMember
				}
				matchedSlot = true
				break
			}
		}
		if !matchedSlot {
			return probeSlotTarget{reviewer: target}, "noop_not_pending"
		}
	}
	if target == "" || slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == target }) {
		return probeSlotTarget{reviewer: target}, "noop_not_pending"
	}

	mem := ls.aggregate.Member(target)
	if mem == nil || mem.State == MemberStateKilled {
		return probeSlotTarget{reviewer: target}, "noop_not_pending"
	}
	if isRemoteSwarmMember(mem) || mem.Transport == TransportExec || mem.ConversationID == "" {
		return probeSlotTarget{reviewer: target}, "skipped_remote"
	}
	curPolicySHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	if curPolicySHA == "" || modelguide.Err() != nil || modelguide.Active() == nil {
		return probeSlotTarget{reviewer: target}, "noop_ineligible"
	}
	if dec := ls.reviewEligibilityLocked(mem, rec); !dec.Allowed || strings.TrimSpace(dec.PolicySHA) != curPolicySHA {
		return probeSlotTarget{reviewer: target}, "noop_ineligible"
	}

	primaryDig, _, _ := primaryTaskArtifact(rec)
	if primaryDig == "" {
		primaryDig = rec.ReportHash
	}
	return probeSlotTarget{
		taskName:   tn,
		reviewer:   target,
		convID:     mem.ConversationID,
		modelEnum:  mem.ModelEnum,
		policySHA:  curPolicySHA,
		boardSeq:   ls.aggregate.BoardSeq(),
		assignee:   rec.Assignee,
		outcomeStr: nonEmpty(string(rec.ReportOutcome), "completed"),
		summary:    truncateText(rec.ReportSummary, 160),
		criteria:   formatWakeAcceptanceCriteria(ls, tn, rec.AcceptanceCriteria, maxWakeTaskTextLen) + buildLocalWitnessReviewSuffixLocked(ls, rec),
		primaryDig: primaryDig,
		recGen:     rec.Generation,
	}, ""
}

// ProbeSilentReviewSlot executes an Eventum reviewwatch ProbeHook callback for a
// silent review assignment. It inspects objective Language Server state:
//   - If LS RPCs fail, it fails closed without waking (zero blind churn).
//   - If the reviewer's conversation is actively RUNNING or waiting on prompt
//     supervision, it does nothing (zero churn).
//   - If the LS explicitly reports the conversation Killed, it re-verifies slot
//     generation/epoch/enrollment under lock and records objective
//     confirmed_terminal_loss so Eventum can safely apply P2A in-place repair.
//   - If the conversation failed with HTTP 429 QUOTA_EXHAUSTED whose reset window
//     (plus grace buffer) has not elapsed, it arms post-reset recovery instead of
//     sending a doomed wake.
//   - Otherwise, when the reviewer is IDLE with an unsatisfied assignment, it
//     re-verifies slot state under lock and schedules one targeted re-wake with a
//     distinct deterministic DeliveryKey strictly to that reviewer (zero swaps,
//     zero cancellations, zero sibling wakes).
func (m *Manager) ProbeSilentReviewSlot(
	ctx context.Context,
	swarmID, taskName, slotID, reviewerName string,
	generation, epoch uint64,
	probeID string,
) (ProbeSilentReviewResult, error) {
	if m == nil {
		return ProbeSilentReviewResult{Action: "noop_not_pending"}, nil
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return ProbeSilentReviewResult{Action: "noop_not_pending"}, nil
	}
	m.refreshChildEligibilitySnapshot(ls)
	if err := m.rlockHydrated(ls); err != nil {
		return ProbeSilentReviewResult{Action: "noop_not_pending"}, nil
	}
	if memberRequiresRemoteComlinkHandlingLocked(ls, slotID, reviewerName, ls.aggregate.Task(sanitizeName(taskName))) {
		cand := resolveRemoteComlinkProbeLocked(m, ls, swarmID, taskName, slotID, reviewerName, generation, epoch)
		ls.mu.RUnlock()
		return m.probeRemoteComlinkReviewSlot(ctx, ls, cand, probeID)
	}
	info, skipAction := resolvePendingProbeTargetLocked(ls, taskName, slotID, reviewerName, generation, epoch)
	ls.mu.RUnlock()
	if skipAction != "" {
		return ProbeSilentReviewResult{Action: skipAction, Reviewer: info.reviewer}, nil
	}

	now := m.nowForLineage().UTC()
	var (
		lsKilled      bool
		lsStepCount   uint32
		quotaResetHit bool
		quotaStepIdx  int32 = -1
		quotaSnapCnt  int32
		quotaErrAt    time.Time
	)
	if m.ls != nil {
		tCtx, cancel := context.WithTimeout(ctx, eventumProbeRPCTimeout)
		summaries, sErr := m.ls.GetAllCascadeTrajectories(tCtx)
		cancel()
		if sErr != nil {
			// Fail closed: never blindly wake when LS status cannot be inspected.
			return ProbeSilentReviewResult{Action: "ls_error", Reviewer: info.reviewer}, sErr
		}
		if sum, ok := summaries[info.convID]; ok {
			lsStepCount = sum.StepCount
			if sum.Killed {
				lsKilled = true
			} else if strings.Contains(strings.ToUpper(sum.Status), "RUNNING") || sum.NotFullyIdle || len(sum.WaitingSteps) > 0 {
				return ProbeSilentReviewResult{Action: "running_ok", Reviewer: info.reviewer}, nil
			}
		}

		if !lsKilled {
			// Conversation is not actively running: inspect trajectory error details
			// so we don't burn a wake into an active HTTP 429 quota lock.
			gCtx, gCancel := context.WithTimeout(ctx, eventumProbeRPCTimeout)
			snap, gErr := m.ls.GetCascadeTrajectory(gCtx, info.convID)
			gCancel()
			if gErr != nil {
				return ProbeSilentReviewResult{Action: "ls_error", Reviewer: info.reviewer}, gErr
			}
			if snap != nil {
				if strings.Contains(strings.ToUpper(snap.Status), "RUNNING") || len(snap.WaitingSteps) > 0 {
					return ProbeSilentReviewResult{Action: "running_ok", Reviewer: info.reviewer}, nil
				}
				if lsStepCount == 0 && snap.StepCount > 0 {
					lsStepCount = uint32(snap.StepCount)
				}
				quotaEx := snap.QuotaExhausted
				resetAt := snap.QuotaResetAt
				if !quotaEx && (snap.LastErrorRaw != "" || snap.LastError != "") {
					quotaEx, resetAt = lsclient.ParseQuotaExhaustedReset(snap.LastErrorRaw, snap.LastError, snap.LastErrorAt, now)
				}
				if quotaEx {
					grace, fallbackDelay := m.recoveryQuotaWindows()
					if resetAt.IsZero() {
						anchor := snap.LastErrorAt
						if anchor.IsZero() {
							anchor = now
						}
						resetAt = anchor.Add(fallbackDelay).UTC()
					}
					if now.Before(resetAt.Add(grace)) {
						m.armQuotaResetRecovery(swarmID, info.reviewer, info.convID, snap.LastErrorStepIndex, snap.StepCount, snap.LastErrorAt, resetAt)
						return ProbeSilentReviewResult{
							Action:       "quota_waiting",
							Reviewer:     info.reviewer,
							QuotaResetAt: resetAt,
						}, nil
					}
					quotaResetHit = true
					quotaStepIdx = snap.LastErrorStepIndex
					quotaSnapCnt = snap.StepCount
					quotaErrAt = snap.LastErrorAt
				}
			}
		}
	}

	// Re-validate generation, slot epoch, review completion, eligibility, and member enrollment
	// under lock after unlocked LS RPCs so stale probes never act on moved slots.
	m.refreshChildEligibilitySnapshot(ls)
	if err := m.rlockHydrated(ls); err != nil {
		return ProbeSilentReviewResult{Action: "noop_not_pending", Reviewer: info.reviewer}, nil
	}
	latest, latestSkip := resolvePendingProbeTargetLocked(ls, info.taskName, slotID, info.reviewer, info.recGen, epoch)
	ls.mu.RUnlock()
	if latestSkip != "" {
		if latestSkip == "noop_ineligible" {
			return ProbeSilentReviewResult{Action: "noop_ineligible", Reviewer: info.reviewer}, nil
		}
		return ProbeSilentReviewResult{Action: "noop_not_pending", Reviewer: info.reviewer}, nil
	}
	if latest.reviewer != info.reviewer || latest.convID != info.convID || !strings.EqualFold(latest.modelEnum, info.modelEnum) || latest.policySHA != info.policySHA {
		return ProbeSilentReviewResult{Action: "noop_not_pending", Reviewer: info.reviewer}, nil
	}

	if lsKilled {
		if err := m.MarkReviewerConfirmedLoss(
			swarmID, latest.taskName, latest.reviewer,
			"ls_conversation_killed:"+sanitizePortTokenStr(probeID, 64),
			nex.TransitionReasonConfirmedTerminalLoss,
		); err != nil {
			return ProbeSilentReviewResult{Action: "confirmed_loss", Reviewer: latest.reviewer}, err
		}
		return ProbeSilentReviewResult{Action: "confirmed_loss", Reviewer: latest.reviewer}, nil
	}

	if m.waker == nil {
		return ProbeSilentReviewResult{Action: "noop_not_pending", Reviewer: latest.reviewer}, nil
	}
	probeTok := sanitizePortTokenStr(probeID, 40)
	if probeTok == "" {
		probeTok = fmt.Sprintf("g%d-e%d", latest.recGen, epoch)
	}
	deliveryKey := "probe-" + sanitizeTurnLoopToken(probeTok, 32)
	if len(probeID) > 32 || deliveryKey == "probe-" {
		deliveryKey = "probe-" + shortSHA256Hex(probeID, latest.taskName, fmt.Sprintf("%d:%d", latest.recGen, epoch))[:16]
	}
	actionHint := fmt.Sprintf("- [EVENTUM PROBE %s] Task %q (gen=%d, assignee=@%s, outcome=%s, sha256=%s) still awaits your independent WitnessReview: %s | Criteria: %s -> call `nex_artifact_read(swarm_id=%q, task_name=%q)` then `nex_witness_review(swarm_id=%q, task_name=%q, dissent=false|true, assessment=\"...\")`.",
		probeTok, latest.taskName, latest.recGen, latest.assignee, latest.outcomeStr, latest.primaryDig,
		latest.summary, latest.criteria, swarmID, latest.taskName, swarmID, latest.taskName)
	wk := wakeRequest{
		swarmID:      swarmID,
		memberName:   latest.reviewer,
		convID:       latest.convID,
		modelEnum:    latest.modelEnum,
		taskName:     latest.taskName,
		generation:   latest.recGen,
		review:       true,
		seq:          latest.boardSeq,
		deliveryKey:  deliveryKey,
		reason:       fmt.Sprintf("eventum review probe %s on task %q (gen %d)", sanitizePortTokenStr(probeID, 32), latest.taskName, latest.recGen),
		actionPrompt: actionHint,
		urgent:       true,
		commitment:   true,
	}
	if err := m.checkReviewWakeEligibility(wk); err != nil {
		return ProbeSilentReviewResult{Action: "noop_ineligible", Reviewer: latest.reviewer}, nil
	}
	if quotaResetHit {
		if rec := m.getRecovery(); rec != nil {
			key := swarmID + ":" + latest.convID
			rec.markQuotaStepRecovered(key, quotaStepIdx, quotaSnapCnt, quotaErrAt)
			rec.markTrajectoryInspected(key, lsStepCount, now)
		}
	}
	m.waker.ScheduleEvent(wk)
	return ProbeSilentReviewResult{Action: "rewoken", Reviewer: latest.reviewer}, nil
}

// SurfaceEventumAttention records deduplicated Nectere attention events and wakes
// @coordinator once for unresolved Eventum reviewwatch conditions (exhausted
// silence probes, blocked repairs, or post-settlement custody incidents). Routine
// active-generation dissents ("safety_hold") are already surfaced by WitnessReview.
func (m *Manager) SurfaceEventumAttention(ctx context.Context, swarmID string, items []EventumAttentionItem) int {
	if m == nil || len(items) == 0 {
		return 0
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return 0
	}

	// Pre-fetch LS trajectories once when checking silence items so we never
	// false-alarm @coordinator about a verifier that is actively RUNNING.
	var summaries map[string]lsclient.TrajectorySummary
	if m.ls != nil {
		needLS := false
		for _, it := range items {
			if it.State == "needs_attention" {
				needLS = true
				break
			}
		}
		if needLS {
			tCtx, cancel := context.WithTimeout(ctx, eventumProbeRPCTimeout)
			if s, sErr := m.ls.GetAllCascadeTrajectories(tCtx); sErr == nil {
				summaries = s
			}
			cancel()
		}
	}

	if err := m.lockHydrated(ls); err != nil {
		return 0
	}
	if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		ls.mu.Unlock()
		return 0
	}

	now := m.nowForLineage().UTC()
	var (
		surfaced    int
		surfacedIDs []string
		coordLines  []string
		boardSeq    = ls.aggregate.BoardSeq()
		coordMem    = ls.aggregate.Member(RoleCoordinator)
		coordConv   string
		coordModel  string
	)
	if coordMem != nil && coordMem.State != MemberStateKilled && coordMem.ConversationID != "" {
		coordConv = coordMem.ConversationID
		coordModel = coordMem.ModelEnum
	}

	for _, it := range items {
		if it.State != "needs_attention" && it.State != "incident_opened" {
			continue
		}
		tn := sanitizeName(it.TaskName)
		rec := ls.aggregate.Task(tn)
		if it.State == "needs_attention" {
			if rec == nil || isTerminalTaskStatus(rec.Status) {
				continue
			}
			if rec.Status == TaskStatusReviewed && (allRequiredWitnessesReviewed(rec) || isFastRejectReady(rec)) {
				continue
			}
			if it.Generation > 0 && rec.Generation != it.Generation {
				continue
			}
			reviewer := normalizeMemberName(it.ReviewerName)
			if rec.ReviewSlotState != nil && it.SlotID != "" {
				matchedSlot := false
				staleEpoch := false
				for _, sl := range rec.ReviewSlotState.Slots {
					if sl.SlotID == it.SlotID {
						matchedSlot = true
						if it.Epoch > 0 && sl.CurrentEpoch != it.Epoch {
							staleEpoch = true
						}
						if sl.CurrentMember != "" {
							reviewer = sl.CurrentMember
						}
						break
					}
				}
				if !matchedSlot || staleEpoch {
					continue
				}
			}
			if reviewer != "" {
				if slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == reviewer }) {
					continue
				}
				if mem := ls.aggregate.Member(reviewer); mem != nil && mem.ConversationID != "" && summaries != nil {
					if sum, ok := summaries[mem.ConversationID]; ok && !sum.Killed &&
						(strings.Contains(strings.ToUpper(sum.Status), "RUNNING") || sum.NotFullyIdle || len(sum.WaitingSteps) > 0) {
						continue
					}
				}
			}
			it.ReviewerName = reviewer
		}

		evID := fmt.Sprintf("eventum-att-%s-%s-g%d-e%d-%s", tn, sanitizePortTokenStr(it.SlotID, 32), it.Generation, it.Epoch, it.State)
		if ls.aggregate.HasAttentionID(evID) {
			continue
		}
		kind := "eventum_review_attention"
		pending := it.State == "incident_opened"
		summary := fmt.Sprintf("Eventum %s on %q (%s, gen %d, epoch %d, reviewer=@%s): %s",
			it.State, tn, it.SlotID, it.Generation, it.Epoch, nonEmpty(it.ReviewerName, "unknown"), truncateText(it.BlockedReason, 160))
		ls.aggregate.AppendAttention(AttentionEvent{
			ID:         evID,
			Timestamp:  now,
			MemberName: it.ReviewerName,
			TaskName:   tn,
			Kind:       kind,
			Summary:    truncateText(summary, 240),
			Detail:     truncateText(nonEmpty(it.NextAction, it.BlockedReason), 320),
			Pending:    pending,
		})
		surfaced++
		surfacedIDs = append(surfacedIDs, evID)
		if it.State == "incident_opened" {
			coordLines = append(coordLines, fmt.Sprintf("- [EVENTUM CUSTODY INCIDENT] Task %q (%s, gen=%d): %s — inspect settled history immediately.", tn, it.SlotID, it.Generation, truncateText(it.BlockedReason, 180)))
		} else {
			coordLines = append(coordLines, fmt.Sprintf("- [EVENTUM REVIEW ATTENTION] Task %q (%s, gen=%d, epoch=%d, reviewer=@%s): %s — inspect reviewer or swap via `nex_worker_manage(swarm_id=%q, action=\"swap_stalled_witness\", task_name=%q, stalled_witness=%q, reason_code=\"authorized_revocation\", reason=\"...\")`.",
				tn, it.SlotID, it.Generation, it.Epoch, nonEmpty(it.ReviewerName, "unknown"), truncateText(it.BlockedReason, 160), swarmID, tn, it.ReviewerName))
		}
	}

	if surfaced > 0 {
		m.markDirtyLocked(ls)
	}
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)

	if surfaced > 0 && coordConv != "" && m.waker != nil {
		m.waker.ScheduleEvent(wakeRequest{
			swarmID:      swarmID,
			memberName:   RoleCoordinator,
			convID:       coordConv,
			modelEnum:    coordModel,
			seq:          boardSeq,
			deliveryKey:  "evatt-" + shortSHA256Hex(surfacedIDs...)[:16],
			reason:       fmt.Sprintf("eventum review attention (%d unresolved slot(s))", surfaced),
			actionPrompt: strings.Join(coordLines, "\n"),
			urgent:       true,
			commitment:   true,
		})
	}
	return surfaced
}
