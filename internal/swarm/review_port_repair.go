package swarm

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (p *nectereReviewPort) LookupRepair(ctx context.Context, scope evnectere.ReviewScope, effectKey string, expectedCanonicalDigest string) (evnectere.RepairLookupResult, error) {
	if err := ctx.Err(); err != nil {
		return evnectere.RepairLookupResult{}, err
	}
	if err := scope.Validate(); err != nil {
		return evnectere.RepairLookupResult{}, err
	}
	effectKey = strings.TrimSpace(effectKey)
	if effectKey == "" {
		return evnectere.RepairLookupResult{}, contract.NewError(contract.ErrKindInvalid, contract.ReasonInvalidID, "effect_key is required")
	}

	p.store.mu.Lock()
	existing, ok := p.store.repairs[effectKey]
	if !ok || existing == nil {
		p.store.mu.Unlock()
		return evnectere.RepairLookupResult{Found: false, EffectKey: effectKey}, nil
	}
	if existing.SwarmID != scope.SwarmID {
		p.store.mu.Unlock()
		return evnectere.RepairLookupResult{}, contract.NewError(contract.ErrKindDenied, contract.ReasonAudienceMismatch,
			fmt.Sprintf("repair effect_key %q belongs to another swarm", effectKey))
	}
	if expectedCanonicalDigest != "" && existing.CanonicalDigest != expectedCanonicalDigest {
		p.store.mu.Unlock()
		return evnectere.RepairLookupResult{}, contract.NewError(contract.ErrKindConflict, contract.ReasonReceiptMismatch,
			fmt.Sprintf("repair effect_key %q canonical digest mismatch: got %q, want %q", effectKey, existing.CanonicalDigest, expectedCanonicalDigest))
	}
	cp := *existing
	p.store.mu.Unlock()

	if cp.WakePending && cp.Result.Outcome == evnectere.RepairApplied {
		_, _ = p.store.deliverPendingWakeOnce(effectKey)
	}
	resCopy := cp.Result
	return evnectere.RepairLookupResult{
		Found:           true,
		EffectKey:       effectKey,
		CanonicalDigest: cp.CanonicalDigest,
		Result:          &resCopy,
	}, nil
}

func (p *nectereReviewPort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	return p.repairPendingSlot(ctx, req, "")
}

func (p *nectereReviewPort) repairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest, preferredReplacement string) (evnectere.RepairPendingSlotResult, error) {
	if err := ctx.Err(); err != nil {
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown}, err
	}
	if err := req.Validate(); err != nil {
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown}, err
	}
	expectedAssign := strings.TrimSpace(req.ExpectedAssignment)
	if req.ExpectedEpoch == 0 || expectedAssign == "" {
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
			contract.NewError(contract.ErrKindInvalid, contract.ReasonPreconditionRequired, "expected_epoch (>0) and expected_assignment are required")
	}
	reqReasonCode := strings.TrimSpace(req.ReasonCode)
	switch reqReasonCode {
	case "", evnectere.RepairReasonConfirmedTerminalLoss, evnectere.RepairReasonExplicitRelease, evnectere.RepairReasonAuthorizedRevocation:
	default:
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
			contract.NewError(contract.ErrKindInvalid, contract.ReasonInvalidID, fmt.Sprintf("invalid repair reason_code %q", req.ReasonCode))
	}
	canonDig, err := req.CanonicalDigest()
	if err != nil {
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown}, err
	}

	// Fast-path idempotent receipt check & canonical mismatch rejection.
	p.store.mu.Lock()
	if existing, ok := p.store.repairs[req.EffectKey]; ok && existing != nil {
		if existing.SwarmID != req.Scope.SwarmID || existing.CanonicalDigest != canonDig {
			p.store.mu.Unlock()
			return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
				contract.NewError(contract.ErrKindConflict, contract.ReasonReceiptMismatch,
					fmt.Sprintf("effect_key %q already committed with different canonical repair intent", req.EffectKey))
		}
		cp := *existing
		p.store.mu.Unlock()
		if cp.WakePending && cp.Result.Outcome == evnectere.RepairApplied {
			if _, hErr := p.store.deliverPendingWakeOnce(req.EffectKey); hErr != nil {
				return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
					contract.WrapError(contract.ErrKindUnknown, contract.ReasonDispatchUnknown, "simulated crash before wake delivery", hErr)
			}
		}
		return cp.Result, nil
	}
	p.store.mu.Unlock()

	ls, err := p.mgr.getLive(req.Scope.SwarmID)
	if err != nil {
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
			contract.WrapError(contract.ErrKindPermanent, contract.ReasonNotFound, fmt.Sprintf("swarm %q not found", req.Scope.SwarmID), err)
	}
	taskName := sanitizeName(nonEmpty(req.Subject.TaskName, req.Scope.TaskName))
	if taskName == "" {
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
			contract.NewError(contract.ErrKindInvalid, contract.ReasonInvalidID, "task_name is required for RepairPendingSlot")
	}

	now := p.mgr.nowForLineage().UTC()
	formatTransient := func(res evnectere.RepairPendingSlotResult) (evnectere.RepairPendingSlotResult, error) {
		res.EffectKey = req.EffectKey
		res.CanonicalDigest = canonDig
		res.ReasonRef = req.ReasonRef
		if res.RecordedAt.IsZero() {
			res.RecordedAt = now
		}
		return res, nil
	}
	saveOutcome := func(res evnectere.RepairPendingSlotResult) (evnectere.RepairPendingSlotResult, error) {
		res.EffectKey = req.EffectKey
		res.CanonicalDigest = canonDig
		res.ReasonRef = req.ReasonRef
		if res.RecordedAt.IsZero() {
			res.RecordedAt = now
		}
		// Never permanently cache non-mutating / transient RepairBlocked outcomes in repairs.json
		// so retrying after unpausing, enrolling a reserve, or confirming loss succeeds cleanly.
		if res.Outcome == evnectere.RepairBlocked {
			return res, nil
		}
		p.store.mu.Lock()
		defer p.store.mu.Unlock()
		if existing, ok := p.store.repairs[req.EffectKey]; ok && existing != nil {
			if existing.SwarmID != req.Scope.SwarmID || existing.CanonicalDigest != canonDig {
				return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
					contract.NewError(contract.ErrKindConflict, contract.ReasonReceiptMismatch, "effect_key conflict")
			}
			return existing.Result, nil
		}
		p.store.repairs[req.EffectKey] = &durableRepairReceipt{
			EffectKey:       req.EffectKey,
			SwarmID:         req.Scope.SwarmID,
			TaskName:        taskName,
			SlotID:          req.Slot.SlotID,
			CanonicalDigest: canonDig,
			Result:          res,
			RecordedAt:      now,
		}
		if err := p.store.persistRepairsLocked(); err != nil {
			delete(p.store.repairs, req.EffectKey)
			return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
				contract.WrapError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "persist repair receipt", err)
		}
		return res, nil
	}

	p.mgr.refreshChildEligibilitySnapshot(ls)
	// Acquire ls.mu and per-task operation serialization token (serializing strictly with WitnessReview & ResolveTask).
	ls.mu.Lock()
	if !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		blockedMsg := "swarm is not active"
		if ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive && ls.aggregate.Paused() {
			blockedMsg = "swarm is paused"
		}
		ls.mu.Unlock()
		return formatTransient(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairBlocked,
			SlotStatus:    evnectere.SlotBlocked,
			BlockedReason: blockedMsg,
		})
	}
	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok || rec == nil || rec.ReviewSlotState == nil {
		ls.mu.Unlock()
		return saveOutcome(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairSuperseded,
			SlotStatus:    evnectere.SlotSuperseded,
			BlockedReason: "task or review slot state not found",
		})
	}
	opTok, opOwned, opErr := ls.acquireTaskOpLocked(taskName, 0)
	if opErr != nil {
		ls.mu.Unlock()
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
			contract.WrapError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "task operation busy", opErr)
	}
	released := false
	releaseOpLocked := func() {
		if !released {
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			released = true
		}
	}

	// Re-read task after op reservation.
	rec = ls.aggregate.Task(taskName)
	if rec == nil || rec.ReviewSlotState == nil {
		releaseOpLocked()
		ls.mu.Unlock()
		return saveOutcome(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairSuperseded,
			SlotStatus:    evnectere.SlotSuperseded,
			BlockedReason: "task review slot state unavailable",
		})
	}
	st := rec.ReviewSlotState
	if isTerminalTaskStatus(rec.Status) {
		releaseOpLocked()
		ls.mu.Unlock()
		return saveOutcome(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairAlreadyFilled,
			SlotStatus:    evnectere.SlotSettled,
			BlockedReason: "task already settled",
		})
	}
	if st.SafetyHold || slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent }) {
		reason := nonEmpty(st.SafetyHoldReason, "dissent or safety hold active on task")
		releaseOpLocked()
		ls.mu.Unlock()
		return formatTransient(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairBlocked,
			SlotStatus:    evnectere.SlotDissentHeld,
			BlockedReason: sanitizePortReasonRef(reason),
		})
	}
	wantSubjDig := strings.TrimSpace(nonEmpty(req.SubjectDigest, req.Subject.SubjectDigest))
	if (wantSubjDig != "" && st.SubjectDigest != "" && wantSubjDig != st.SubjectDigest) ||
		(req.Subject.Generation > 0 && rec.Generation != req.Subject.Generation) ||
		(req.Subject.ProtocolID != "" && rec.ProtocolID != req.Subject.ProtocolID) ||
		(req.Subject.ArtifactDigest != "" && st.SelectedReportDigest != "" && req.Subject.ArtifactDigest != st.SelectedReportDigest) {
		releaseOpLocked()
		ls.mu.Unlock()
		return saveOutcome(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairSuperseded,
			SlotStatus:    evnectere.SlotSuperseded,
			BlockedReason: "subject digest, generation, protocol, or artifact digest superseded",
		})
	}

	slotIdx := slices.IndexFunc(st.Slots, func(s model.ReviewSlotAssignmentRef) bool { return s.SlotID == req.Slot.SlotID })
	if slotIdx < 0 {
		releaseOpLocked()
		ls.mu.Unlock()
		return formatTransient(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairBlocked,
			SlotStatus:    evnectere.SlotBlocked,
			BlockedReason: fmt.Sprintf("slot %q not found", req.Slot.SlotID),
		})
	}
	sl := st.Slots[slotIdx]
	if slices.ContainsFunc(st.CountedVerdicts, func(v model.ReviewSlotVerdictRef) bool { return v.SlotID == sl.SlotID }) ||
		slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == sl.CurrentMember }) {
		releaseOpLocked()
		ls.mu.Unlock()
		return saveOutcome(evnectere.RepairPendingSlotResult{
			Outcome:      evnectere.RepairAlreadyFilled,
			SlotStatus:   evnectere.SlotFilled,
			Epoch:        sl.CurrentEpoch,
			AssignmentID: sl.CurrentAssignmentDig,
			ReviewerID:   sl.CurrentMember,
		})
	}
	// Unconditional CAS check: both ExpectedEpoch and ExpectedAssignment must match exactly.
	if sl.CurrentEpoch != req.ExpectedEpoch || sl.CurrentAssignmentDig != expectedAssign {
		releaseOpLocked()
		ls.mu.Unlock()
		return saveOutcome(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairSuperseded,
			SlotStatus:    evnectere.SlotSuperseded,
			Epoch:         sl.CurrentEpoch,
			AssignmentID:  sl.CurrentAssignmentDig,
			ReviewerID:    sl.CurrentMember,
			BlockedReason: "slot epoch or assignment already advanced",
		})
	}
	if sl.GuidedPin || sl.PinnedPrincipalID != "" {
		releaseOpLocked()
		ls.mu.Unlock()
		return formatTransient(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairBlocked,
			SlotStatus:    evnectere.SlotBlocked,
			Epoch:         sl.CurrentEpoch,
			AssignmentID:  sl.CurrentAssignmentDig,
			ReviewerID:    sl.CurrentMember,
			BlockedReason: "guided or pinned review slot forbids automatic substitution",
		})
	}

	// Enforce §4 rule: elapsed time alone NEVER authorizes reviewer swap.
	// Require confirmed terminal loss, explicit release, or authorized revocation.
	curMem := ls.aggregate.Member(sl.CurrentMember)
	lossInfo, hasLossRecord := p.store.lookupLoss(ls.swarmID, rec.Name, sl.SlotID, sl.CurrentEpoch)
	memberDead := curMem == nil || curMem.State == MemberStateKilled
	if !memberDead && !hasLossRecord {
		releaseOpLocked()
		ls.mu.Unlock()
		return formatTransient(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairBlocked,
			SlotStatus:    evnectere.SlotBlocked,
			Epoch:         sl.CurrentEpoch,
			AssignmentID:  sl.CurrentAssignmentDig,
			ReviewerID:    sl.CurrentMember,
			BlockedReason: "elapsed time alone never authorizes swap; no confirmed terminal loss, release, or revocation",
		})
	}

	reasonCode := nex.TransitionReasonConfirmedTerminalLoss
	if hasLossRecord && lossInfo.ReasonCode != "" {
		reasonCode = lossInfo.ReasonCode
	} else {
		switch reqReasonCode {
		case evnectere.RepairReasonExplicitRelease:
			reasonCode = nex.TransitionReasonExplicitRelease
		case evnectere.RepairReasonAuthorizedRevocation:
			reasonCode = nex.TransitionReasonAuthorizedRevocation
		default:
			reasonCode = nex.TransitionReasonConfirmedTerminalLoss
		}
	}

	cands := p.mgr.buildPortCandidatesLocked(ls, rec, sl)
	var chosen evnectere.ReviewerIdentity
	foundCand := false
	pref := normalizeMemberName(preferredReplacement)
	if pref != "" {
		for _, c := range cands {
			if c.MemberName == pref {
				chosen = c
				foundCand = true
				break
			}
		}
	} else if len(cands) > 0 {
		chosen = cands[0]
		foundCand = true
	}
	if !foundCand {
		releaseOpLocked()
		ls.mu.Unlock()
		return formatTransient(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairBlocked,
			SlotStatus:    evnectere.SlotBlocked,
			Epoch:         sl.CurrentEpoch,
			AssignmentID:  sl.CurrentAssignmentDig,
			ReviewerID:    sl.CurrentMember,
			BlockedReason: "no preauthorized eligible active replacement reviewer available",
		})
	}

	repMem := ls.aggregate.Member(chosen.MemberName)
	if repMem == nil || repMem.State == MemberStateKilled {
		releaseOpLocked()
		ls.mu.Unlock()
		return formatTransient(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairBlocked,
			SlotStatus:    evnectere.SlotBlocked,
			Epoch:         sl.CurrentEpoch,
			AssignmentID:  sl.CurrentAssignmentDig,
			ReviewerID:    sl.CurrentMember,
			BlockedReason: "chosen replacement reviewer became inactive",
		})
	}
	if repDec := ls.reviewEligibilityLocked(repMem, rec); !repDec.Allowed {
		releaseOpLocked()
		ls.mu.Unlock()
		return formatTransient(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairBlocked,
			SlotStatus:    evnectere.SlotBlocked,
			Epoch:         sl.CurrentEpoch,
			AssignmentID:  sl.CurrentAssignmentDig,
			ReviewerID:    sl.CurrentMember,
			BlockedReason: sanitizePortReasonRef("chosen replacement reviewer ineligible: " + nonEmpty(repDec.Code, "denied")),
		})
	}

	// Snapshot inputs for signing & evidence storage off ls.mu while opTok serializes this task.
	expectedVer := lifecycle.VersionOf(rec)
	stSnap := model.CloneReviewSlotTaskState(st)
	oldMember := sl.CurrentMember
	oldPrincipalID := sl.CurrentPrincipalID
	oldAssignDig := sl.CurrentAssignmentDig
	oldEpoch := sl.CurrentEpoch
	nextEpoch := oldEpoch + 1
	coordPub := stSnap.AuthorityPub
	arts := ls.artifacts
	vault := ls.vault
	taskSummary := rec.ReportSummary
	taskCriteria := rec.AcceptanceCriteria
	taskAssignee := rec.Assignee
	taskOutcome := rec.ReportOutcome
	primaryDig, _, _ := primaryTaskArtifact(rec)
	if primaryDig == "" {
		primaryDig = rec.ReportHash
	}
	repConvID := repMem.ConversationID
	repModelEnum := repMem.ModelEnum
	repModelSHA := claimModelSHA256(repMem)
	expectedPolicySHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	swarmID := ls.swarmID
	ls.mu.Unlock()

	// Store objective loss evidence artifact and sign hash-chained AssignmentTransition.
	evidencePayload, _ := json.Marshal(map[string]any{
		"swarm_id":         swarmID,
		"task_name":        taskName,
		"slot_id":          sl.SlotID,
		"prior_epoch":      oldEpoch,
		"next_epoch":       nextEpoch,
		"prior_member":     oldMember,
		"replacement":      chosen.MemberName,
		"reason_code":      string(reasonCode),
		"reason_ref":       req.ReasonRef,
		"effect_key":       req.EffectKey,
		"canonical_digest": canonDig,
		"recorded_at":      now.Format(time.RFC3339Nano),
	})
	evRef, evErr := arts.Put(evidencePayload, "application/json")
	if evErr != nil {
		ls.mu.Lock()
		releaseOpLocked()
		ls.mu.Unlock()
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
			contract.WrapError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "store transition evidence", evErr)
	}

	sess, subj, reErr := ls.getOrRehydrateSlotSession(taskName, stSnap)
	if reErr != nil {
		ls.mu.Lock()
		releaseOpLocked()
		ls.mu.Unlock()
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown}, reErr
	}
	tr, trErr := vault.SignAssignmentTransition(RoleCoordinator, nex.AssignmentTransition{
		SubjectDigest:         stSnap.SubjectDigest,
		SlotID:                sl.SlotID,
		PriorAssignmentDigest: oldAssignDig,
		PriorEpoch:            oldEpoch,
		NextEpoch:             nextEpoch,
		PriorPrincipalID:      oldPrincipalID,
		PrincipalID:           chosen.AgentID,
		AuthorityID:           coordPub.ID(),
		ReasonCode:            reasonCode,
		Reason:                fmt.Sprintf("conditional repair slot %s @%s -> @%s (%s)", sl.SlotID, oldMember, chosen.MemberName, req.ReasonRef),
		EvidenceRef:           &evRef,
	})
	if trErr != nil {
		ls.mu.Lock()
		releaseOpLocked()
		ls.mu.Unlock()
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown}, trErr
	}
	if err := sess.ApplyTransition(tr); err != nil {
		ls.mu.Lock()
		releaseOpLocked()
		ls.mu.Unlock()
		return formatTransient(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairBlocked,
			SlotStatus:    evnectere.SlotBlocked,
			Epoch:         oldEpoch,
			AssignmentID:  oldAssignDig,
			ReviewerID:    oldMember,
			BlockedReason: sanitizePortReasonRef(err.Error()),
		})
	}
	trDig, err := tr.Digest()
	if err != nil {
		ls.mu.Lock()
		ls.setSlotSession(taskName, nil)
		releaseOpLocked()
		ls.mu.Unlock()
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown}, err
	}
	trRaw, err := nex.EncodeAssignmentTransitionCanonical(tr)
	if err != nil {
		ls.mu.Lock()
		ls.setSlotSession(taskName, nil)
		releaseOpLocked()
		ls.mu.Unlock()
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown}, err
	}

	nextState := model.CloneReviewSlotTaskState(stSnap)
	nextState.TransitionHistoryJSON = append(nextState.TransitionHistoryJSON, trRaw)
	nextState.Slots[slotIdx].CurrentMember = chosen.MemberName
	nextState.Slots[slotIdx].CurrentPrincipalID = chosen.AgentID
	nextState.Slots[slotIdx].CurrentEpoch = nextEpoch
	nextState.Slots[slotIdx].CurrentAssignmentDig = trDig
	if nextState.MemberByPrincipalID == nil {
		nextState.MemberByPrincipalID = make(map[string]string)
	}
	nextState.MemberByPrincipalID[chosen.AgentID] = chosen.MemberName

	// Re-acquire ls.mu and commit atomically on the SAME WorkGeneration / ProtocolID / ReviewSubject.
	ls.mu.Lock()
	curRecCheck := ls.aggregate.Task(taskName)
	curRepCheck := ls.aggregate.Member(chosen.MemberName)
	if curRecCheck == nil || curRepCheck == nil || curRepCheck.State == MemberStateKilled ||
		curRepCheck.ConversationID != repConvID || curRepCheck.PublicID != chosen.AgentID ||
		curRepCheck.ModelEnum != repModelEnum || claimModelSHA256(curRepCheck) != repModelSHA ||
		!applyRecordedPolicyCheck(ls.reviewEligibilityLocked(curRepCheck, curRecCheck), expectedPolicySHA).Allowed {
		ls.setSlotSession(taskName, nil)
		releaseOpLocked()
		ls.mu.Unlock()
		return formatTransient(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairBlocked,
			SlotStatus:    evnectere.SlotBlocked,
			Epoch:         oldEpoch,
			AssignmentID:  oldAssignDig,
			ReviewerID:    oldMember,
			BlockedReason: "replacement reviewer eligibility or model changed before commit",
		})
	}
	prevRecSnap := cloneTask(curRecCheck)
	updatedRec, applyErr := ls.aggregate.ApplyInPlaceSlotRepair(taskName, opTok, expectedVer, oldMember, chosen.MemberName, nextState, now)
	if applyErr != nil {
		ls.setSlotSession(taskName, nil)
		releaseOpLocked()
		ls.mu.Unlock()
		return saveOutcome(evnectere.RepairPendingSlotResult{
			Outcome:       evnectere.RepairSuperseded,
			SlotStatus:    evnectere.SlotSuperseded,
			BlockedReason: sanitizePortReasonRef(applyErr.Error()),
		})
	}
	// On non-strict, non-cross-family single-family slots, allow local replacement
	// verifier 3P floor cascade before dispatching the wake.
	if !ls.aggregate.RequireStrictCrossFamily() && sl.RequiredModelFamily == "" &&
		!subj.Quorum.RequireStrictCrossFamily && subj.Quorum.RequiredFamilies < 2 {
		if curRep := ls.aggregate.Member(chosen.MemberName); curRep != nil && curRep.State != MemberStateKilled && curRep.Transport != TransportComlink && curRep.Transport != TransportExec {
			prevRep := cloneMember(curRep)
			if p.mgr.maybeCascadeLocalVerifierForDispatchLocked(ls, curRep, taskName) {
				if refreshed := ls.aggregate.Member(chosen.MemberName); refreshed != nil {
					if !ls.reviewEligibilityLocked(refreshed, updatedRec).Allowed {
						restored := restoreMemberModelForTaskLocked(ls, prevRep, updatedRec, now)
						if restored != nil {
							repModelEnum = restored.ModelEnum
						}
					} else {
						repModelEnum = refreshed.ModelEnum
						ls.dirtySet.MarkMember(chosen.MemberName)
					}
				}
			}
		}
	}
	// Snapshot displaced remote Comlink witness cancellation request before unlocking.
	var cancelDisplaced *RemoteTaskCancelRequest
	if oldMem := ls.aggregate.Member(oldMember); oldMem != nil && oldMem.Transport == TransportComlink && oldMem.ComlinkPeer != "" {
		cancelDisplaced = &RemoteTaskCancelRequest{
			SwarmID:    swarmID,
			Peer:       oldMem.ComlinkPeer,
			MemberName: oldMem.Name,
			ConvID:     oldMem.ConversationID,
			TaskName:   taskName,
			Generation: updatedRec.Generation,
			Reason:     nonEmpty(req.ReasonRef, "review_slot_repaired"),
		}
	}
	ls.syncTaskSubscriptionsOnClaimLocked(updatedRec, taskAssignee, updatedRec.RequiredWitnesses)
	if lin := ls.aggregate.Lineage(); lin != nil && ls.treeTracker != nil && lin.VerifierPoolSwarmID != "" {
		if sm := ls.aggregate.Member(oldMember); sm != nil && sm.Inherited {
			ls.treeTracker.AdjustPoolVerifierInFlight(lin.VerifierPoolSwarmID, oldMember, -1)
		}
		if rm := ls.aggregate.Member(chosen.MemberName); rm != nil && rm.Inherited {
			ls.treeTracker.AdjustPoolVerifierInFlight(lin.VerifierPoolSwarmID, chosen.MemberName, 1)
		}
	}
	ls.setSlotSession(taskName, sess)
	ls.aggregate.Touch(now)
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)

	// Persist durable swarm state BEFORE publishing board/repair receipt/event/wake!
	if persistErr := ls.persistStateLocked(); persistErr != nil {
		if prevRecSnap != nil {
			_ = ls.aggregate.RestoreTaskReviewSlotRepair(taskName, opTok, prevRecSnap)
		}
		ls.setSlotSession(taskName, nil)
		releaseOpLocked()
		ls.mu.Unlock()
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
			contract.WrapError(contract.ErrKindUnknown, contract.ReasonDispatchUnknown, "persist repaired slot state", persistErr)
	}

	// Append commitment board entry mentioning ONLY the replacement reviewer (ZERO sibling wakes!).
	entry, boardErr := p.mgr.appendBoardLocked(ls, BoardEntry{
		Kind:        BoardKindCommitment,
		Action:      "review_slot_repaired",
		Author:      RoleCoordinator,
		Mentions:    []string{chosen.MemberName},
		TaskName:    taskName,
		Channel:     "task:" + taskName,
		Digest:      trDig,
		ReceiptHash: trDig,
		Text:        fmt.Sprintf("Repaired review slot %s on task %q (gen %d, epoch %d->%d): @%s -> @%s (%s); sibling verdicts preserved unchanged", sl.SlotID, taskName, updatedRec.Generation, oldEpoch, nextEpoch, oldMember, chosen.MemberName, req.ReasonRef),
		Meta: map[string]string{
			"slot_id":      sl.SlotID,
			"prior_epoch":  fmt.Sprintf("%d", oldEpoch),
			"next_epoch":   fmt.Sprintf("%d", nextEpoch),
			"prior_member": oldMember,
			"replacement":  chosen.MemberName,
			"effect_key":   req.EffectKey,
			"channel":      "task:" + taskName,
		},
	})
	if boardErr != nil {
		releaseOpLocked()
		ls.mu.Unlock()
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
			contract.WrapError(contract.ErrKindUnknown, contract.ReasonDispatchUnknown, "append review_slot_repaired board entry", boardErr)
	}
	if persistErr := ls.persistStateLocked(); persistErr != nil {
		releaseOpLocked()
		ls.mu.Unlock()
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
			contract.WrapError(contract.ErrKindUnknown, contract.ReasonDispatchUnknown, "persist post-board repaired slot state", persistErr)
	}

	repairEv := p.mgr.buildSlotReviewEventLocked(ls, updatedRec, nextState.Slots[slotIdx], evnectere.EventRepairApplied, evnectere.SlotPending, req.ReasonRef, string(reasonCode), nil, now)
	if repairEv.Assignment != nil {
		repairEv.Assignment.SupersedesAssignmentID = oldAssignDig
	}

	actionHint := fmt.Sprintf("- Review task %q on repaired slot %s (epoch %d, assignee=@%s, outcome=%s, sha256=%s): %s | Criteria: %s -> call `nex_artifact_read(swarm_id=%q, task_name=%q)` then `nex_witness_review(swarm_id=%q, task_name=%q, dissent=false|true, assessment=\"...\")`.",
		taskName, sl.SlotID, nextEpoch, taskAssignee, nonEmpty(string(taskOutcome), "completed"), primaryDig,
		truncateText(taskSummary, 160), formatWakeAcceptanceCriteria(ls, taskName, taskCriteria, maxWakeTaskTextLen),
		swarmID, taskName, swarmID, taskName)

	res := evnectere.RepairPendingSlotResult{
		EffectKey:       req.EffectKey,
		CanonicalDigest: canonDig,
		Outcome:         evnectere.RepairApplied,
		SlotStatus:      evnectere.SlotPending,
		Epoch:           nextEpoch,
		AssignmentID:    trDig,
		ReviewerID:      chosen.MemberName,
		ReceiptDigest:   trDig,
		ReasonRef:       req.ReasonRef,
		RecordedAt:      now,
	}
	finalRep := ls.aggregate.Member(chosen.MemberName)
	finalModelSHA := repModelSHA
	wakePending := true
	if finalRep != nil {
		repModelEnum = finalRep.ModelEnum
		finalModelSHA = claimModelSHA256(finalRep)
		if finalDec := applyRecordedPolicyCheck(ls.reviewEligibilityLocked(finalRep, updatedRec), expectedPolicySHA); !finalDec.Allowed {
			wakePending = false
		}
	} else {
		wakePending = false
	}
	durableRec := &durableRepairReceipt{
		EffectKey:       req.EffectKey,
		SwarmID:         swarmID,
		TaskName:        taskName,
		SlotID:          sl.SlotID,
		CanonicalDigest: canonDig,
		Result:          res,
		WakePending:     wakePending,
		WakeMember:      chosen.MemberName,
		WakeConvID:      repConvID,
		WakeModelEnum:   repModelEnum,
		WakeSeq:         entry.Seq,
		WakeReason:      fmt.Sprintf("repaired review slot %s on task %q (epoch %d)", sl.SlotID, taskName, nextEpoch),
		WakePrompt:      actionHint,
		PolicySHA:       expectedPolicySHA,
		WakeModelSHA:    finalModelSHA,
		RecordedAt:      now,
	}

	// Persist durable repair receipt (WakePending=true) BEFORE unlocking, BEFORE publishing RepairApplied, and BEFORE wake delivery!
	p.store.mu.Lock()
	p.store.repairs[req.EffectKey] = durableRec
	if repPersistErr := p.store.persistRepairsLocked(); repPersistErr != nil {
		delete(p.store.repairs, req.EffectKey)
		p.store.mu.Unlock()
		releaseOpLocked()
		ls.mu.Unlock()
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
			contract.WrapError(contract.ErrKindUnknown, contract.ReasonDispatchUnknown, "persist durable repair receipt", repPersistErr)
	}
	p.store.mu.Unlock()

	releaseOpLocked()
	ls.mu.Unlock()

	if cancelDisplaced != nil {
		go func(cr RemoteTaskCancelRequest) {
			cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cCancel()
			_ = p.mgr.cancelRemoteTask(cCtx, cr)
		}(*cancelDisplaced)
	}

	if _, evErr := p.store.appendEventErr(repairEv); evErr != nil {
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
			contract.WrapError(contract.ErrKindUnknown, contract.ReasonDispatchUnknown, "persist repair_applied review event", evErr)
	}
	p.mgr.scheduleActiveConvsSync()

	// Deliver idempotent wake strictly once to the replacement reviewer (ZERO sibling wakes!),
	// running any deterministic crash-before-wake hook before wake delivery.
	if _, hErr := p.store.deliverPendingWakeOnce(req.EffectKey); hErr != nil {
		return evnectere.RepairPendingSlotResult{EffectKey: req.EffectKey, Outcome: evnectere.RepairUnknown},
			contract.WrapError(contract.ErrKindUnknown, contract.ReasonDispatchUnknown, "simulated crash before wake delivery", hErr)
	}

	return res, nil
}

// swapWitnessInPlaceSlot handles RoleHealer/coordinator SwapStalledWitness via P2A
// in-place AssignmentTransition on the SAME WorkGeneration / ProtocolID / ReviewSubject,
// preserving already-recorded sibling verdicts byte-identically with 0 sibling wakes.
// Never fabricates confirmed_terminal_loss on a live healthy reviewer without confirmed
// loss evidence; requires confirmed loss OR explicit_release / authorized_revocation.
func (m *Manager) swapWitnessInPlaceSlot(
	ctx context.Context,
	ls *liveSwarm,
	caller, signActor, taskName, stalledWitness, explicitReplacement string,
	req SwapStalledWitnessRequest,
	reason string,
) (*SwapStalledWitnessResult, error) {
	now := m.nowForLineage().UTC()
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	rec := ls.aggregate.Task(taskName)
	if rec == nil || rec.ReviewSlotState == nil {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("task %q has no active P2A review slot state", taskName)
	}
	if rec.Status != TaskStatusReported && rec.Status != TaskStatusReviewed {
		st := rec.Status
		ls.mu.RUnlock()
		return nil, fmt.Errorf("task %q is not awaiting witness review (status=%s)", taskName, st)
	}
	if slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent }) {
		gen := rec.Generation
		ls.mu.RUnlock()
		return nil, fmt.Errorf("cannot swap stalled witness on task %q (gen %d): an existing witness review already recorded dissent (resolve or reject instead)", taskName, gen)
	}
	sl, found := findActiveSlotForMember(rec.ReviewSlotState, stalledWitness, "")
	if !found {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("@%s is not assigned to an active review slot on task %q", stalledWitness, taskName)
	}
	curMem := ls.aggregate.Member(stalledWitness)
	memberDead := curMem == nil || curMem.State == MemberStateKilled
	existingLoss, hasConfirmedLoss := m.reviewPort.lookupLoss(ls.swarmID, taskName, sl.SlotID, sl.CurrentEpoch)

	// Enforce §4 / anti-fabrication rule: NEVER silently fabricate confirmed_terminal_loss
	// on a live non-killed reviewer!
	code := req.ReasonCode
	switch code {
	case "":
		if memberDead {
			code = nex.TransitionReasonConfirmedTerminalLoss
		} else if hasConfirmedLoss && existingLoss.ReasonCode != "" {
			code = existingLoss.ReasonCode
		} else {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("cannot swap live witness @%s on task %q without confirmed terminal loss evidence or explicit reason_code (%s or %s)",
				stalledWitness, taskName, nex.TransitionReasonExplicitRelease, nex.TransitionReasonAuthorizedRevocation)
		}
	case nex.TransitionReasonConfirmedTerminalLoss:
		if !memberDead && (!hasConfirmedLoss || existingLoss.ReasonCode != nex.TransitionReasonConfirmedTerminalLoss) {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("cannot claim %s for live healthy witness @%s on task %q without confirmed terminal loss evidence (confirm loss/kill first or pass %s / %s)",
				nex.TransitionReasonConfirmedTerminalLoss, stalledWitness, taskName, nex.TransitionReasonExplicitRelease, nex.TransitionReasonAuthorizedRevocation)
		}
	case nex.TransitionReasonExplicitRelease, nex.TransitionReasonAuthorizedRevocation:
		// Explicit operator/healer release or revocation.
	default:
		ls.mu.RUnlock()
		return nil, fmt.Errorf("invalid swap reason_code %q (want %s, %s, or %s)",
			code, nex.TransitionReasonConfirmedTerminalLoss, nex.TransitionReasonExplicitRelease, nex.TransitionReasonAuthorizedRevocation)
	}

	// Enforce kernel >90s stall guard when revoking a live healthy witness without confirmed loss.
	stalledFor := taskReportedAge(rec, now)
	if !memberDead && !hasConfirmedLoss && code != nex.TransitionReasonExplicitRelease && stalledFor <= defaultHealerMinWitnessStall {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("kernel stall guard: witness @%s on task %q has been pending for %s (requires strictly > %s)",
			stalledWitness, taskName, stalledFor.Truncate(time.Second), defaultHealerMinWitnessStall)
	}

	// Validate explicitReplacement BEFORE recording confirmedLoss so rejected swaps leave zero side effects.
	if explicitReplacement != "" {
		cand := ls.aggregate.Member(explicitReplacement)
		if cand == nil {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("replacement witness @%s not found in swarm %q", explicitReplacement, ls.aggregate.SwarmID())
		}
		assigneeMem := ls.aggregate.Member(rec.Assignee)
		oldFam, assigneeFam := memberEffectiveFamily(curMem), memberEffectiveFamily(assigneeMem)
		otherFams := make(map[string]bool)
		for _, wn := range rec.RequiredWitnesses {
			if wn != stalledWitness {
				if f := memberEffectiveFamily(ls.aggregate.Member(wn)); f != "" && f != "other" {
					otherFams[f] = true
				}
			}
		}
		if err := validateReplacementWitnessLocked(ls, rec, taskName, stalledWitness, assigneeMem, oldFam, assigneeFam, otherFams, cand); err != nil {
			ls.mu.RUnlock()
			return nil, err
		}
	}
	// Confirm at least one eligible preauthorized replacement exists BEFORE recording
	// MarkReviewerConfirmedLoss so rejected swaps leave zero confirmed-loss side effects.
	if sl.GuidedPin || sl.PinnedPrincipalID != "" {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("guided or pinned review slot %s on task %q forbids automatic substitution", sl.SlotID, taskName)
	}
	portCands := m.buildPortCandidatesLocked(ls, rec, sl)
	if explicitReplacement != "" {
		if !slices.ContainsFunc(portCands, func(c evnectere.ReviewerIdentity) bool { return c.MemberName == explicitReplacement }) {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("replacement witness @%s is not a preauthorized eligible active reviewer for slot %s on task %q", explicitReplacement, sl.SlotID, taskName)
		}
	} else if len(portCands) == 0 {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("no preauthorized eligible active replacement reviewer available for slot %s on task %q", sl.SlotID, taskName)
	}

	stalledSec := int64(taskReportedAge(rec, now) / time.Second)
	subj := m.buildPortSubjectLocked(ls, rec)
	slotRef := m.buildPortSlotRefLocked(ls, sl)
	priorGen := rec.Generation
	callerVault := ls.memberVaultLocked(signActor)
	if callerVault == nil {
		callerVault = ls.vault
	}
	ls.mu.RUnlock()

	if !hasConfirmedLoss {
		if err := m.MarkReviewerConfirmedLoss(ls.swarmID, taskName, stalledWitness, nonEmpty(req.EvidenceRef, reason), code); err != nil {
			return nil, err
		}
	}
	repairReq, err := evnectere.NewRepairPendingSlotRequest("", subj, slotRef, sl.CurrentEpoch, sl.CurrentAssignmentDig, sanitizePortReasonRef(nonEmpty(req.EvidenceRef, reason)))
	if err != nil {
		return nil, err
	}
	repairReq.ReasonCode = string(code)
	if k, kErr := evnectere.ComputeRepairEffectKey(repairReq); kErr == nil {
		repairReq.EffectKey = k
	}
	repairReq.RequestedBy = caller
	repairReq.RequestedAt = now

	port := &nectereReviewPort{mgr: m, store: m.reviewPort}
	if port.store == nil {
		m.ReviewPort()
		port.store = m.reviewPort
	}
	res, err := port.repairPendingSlot(ctx, repairReq, explicitReplacement)
	if err != nil {
		return nil, err
	}
	if res.Outcome != evnectere.RepairApplied {
		return nil, fmt.Errorf("in-place slot repair for @%s on %q did not apply (outcome=%s: %s)", stalledWitness, taskName, res.Outcome, res.BlockedReason)
	}

	rcpt, err := signHealerReceipt(callerVault, signActor, HealerActionReceipt{
		Action:             "swap_stalled_witness",
		SwarmID:            ls.swarmID,
		TaskName:           taskName,
		PriorGeneration:    priorGen,
		Generation:         priorGen,
		Actor:              caller,
		StalledWitness:     stalledWitness,
		ReplacementWitness: res.ReviewerID,
		StalledSeconds:     stalledSec,
		Reason:             reason,
		Timestamp:          now,
	})
	if err != nil {
		return nil, err
	}
	ls.mu.RLock()
	updated := cloneTask(ls.aggregate.Task(taskName))
	ls.mu.RUnlock()
	return &SwapStalledWitnessResult{
		Task:               updated,
		StalledWitness:     stalledWitness,
		ReplacementWitness: res.ReviewerID,
		PriorGeneration:    priorGen,
		NewGeneration:      updated.Generation,
		StalledSeconds:     stalledSec,
		Receipt:            rcpt,
	}, nil
}
