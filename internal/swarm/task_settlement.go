package swarm

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/provenance"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/reviewsettle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/taskflow"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
	"github.com/WillBeebe/nectere/v2/internal/workspacecow"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (m *Manager) releaseTaskPathsAndNotifyLocked(ls *liveSwarm, taskName string) []string {
	if m == nil || m.pathIndex == nil {
		return nil
	}
	aff := m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), taskName)
	m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
	return aff
}

func (ls *liveSwarm) projectHandoff(h nex.TaskHandoffV3, taskID, resultHash string) {
	if provenance.Project(ls.dir, h, taskID, resultHash, time.Now()) {
		indexOutcomeHandoff(ls.swarmID, h, resultHash, false)
	}
}

func (m *Manager) observeSettlementHandoff(ls *liveSwarm, rec *TaskRecord, comlinkPeer string, h nex.TaskHandoffV3, taskID, resultHash string) {
	if ls == nil {
		return
	}
	if m != nil {
		m.BindSwarmStanding(ls.swarmID)
		if peer := strings.TrimSpace(comlinkPeer); peer != "" && strings.TrimSpace(h.Claim.WorkerID) != "" {
			m.StandingStore().BindComlinkPeer(h.Claim.WorkerID, peer)
		}
	}
	projected := ls.projectHandoffWithProvenance(m, h, taskID, resultHash, rec)
	if m != nil && !projected {
		// In-memory swarms (ls.dir == "") skip file projection, so verify and
		// index the terminal handoff directly into LocalStandingStore and wake
		// provenance listeners once verified offline.
		if _, vErr := m.StandingStore().RecordVerifiedHandoff(ls.swarmID, h, resultHash, "", comlinkPeer); vErr == nil {
			m.NotifyProvenanceEvent(ls.swarmID)
		}
	}
}

func shouldAttestDeferredAccordOnResolve(outcome string, autoReclaim bool, disposition string) bool {
	res, err := reviewsettle.TryAppValidateResolveInput(
		true, true, true, false, false, false, false, false, 0, 0,
		strings.ToLower(strings.TrimSpace(outcome)), strings.ToLower(strings.TrimSpace(disposition)),
		autoReclaim, nil, nil,
	)
	return err == nil && res.Ok && res.ShouldAttestDeferred
}

// ResolveTaskRequest finalizes a reported & reviewed task (accept | reject | breach)
// or closes it honestly as incomplete, with optional atomic AutoReclaim/ReassignTo on reject,
// NX-1 ReturnManifest disposition (continue | retry | renegotiate | refuse), and proposed
// successor ProtocolSpecV3 SHA-256 IDs (successor_specs[]).
type ResolveTaskRequest struct {
	SwarmID              string   `json:"swarm_id"`
	CallerConvID         string   `json:"caller_conv_id"`
	TaskName             string   `json:"task_name"`
	Outcome              string   `json:"outcome"`                   // accept | reject | breach | incomplete | skip | supersede | cancel
	Disposition          string   `json:"disposition,omitempty"`     // continue | retry | renegotiate | refuse
	SuccessorSpecs       []string `json:"successor_specs,omitempty"` // 0..16 unique 64-hex SHA-256 successor ProtocolSpecV3 IDs
	SupersededBy         []string `json:"superseded_by,omitempty"`   // replacement task names for outcome=supersede
	Cascade              bool     `json:"cascade,omitempty"`         // cascade dead-branch bypass for outcome=skip|supersede|cancel
	Reason               string   `json:"reason"`
	PartialNote          string   `json:"partial_content,omitempty"` // optional partial artifact for incomplete closeout
	AutoReclaim          bool     `json:"auto_reclaim,omitempty"`    // when reject, atomically claim gen+1 and wake assignee
	ReassignTo           string   `json:"reassign_to,omitempty"`     // optional new assignee when AutoReclaim is true
	WakeAssignee         bool     `json:"wake_assignee,omitempty"`   // when reject without AutoReclaim, optionally notify assignee
	AutoSettled          bool     `json:"-"`                         // internal marker for engine auto-settlement board metadata
	autoEscalateOnRework bool
	finalTopRungReheat   bool
	reworkExhausted      bool
	isInfraRetry         bool
	dissentAssessment    string
	liveCodexModels      []lsclient.ModelInfo
}

// ResolveTasksBatchRequest finalizes multiple tasks in one batched operation (and/or all clean reviewed tasks).
type ResolveTasksBatchRequest struct {
	SwarmID           string               `json:"swarm_id"`
	CallerConvID      string               `json:"caller_conv_id"`
	Tasks             []ResolveTaskRequest `json:"tasks,omitempty"`
	AcceptAllReviewed bool                 `json:"accept_all_reviewed,omitempty"`
	Reason            string               `json:"reason,omitempty"`
}

// ResolveBatchResult summarizes a ResolveTasksBatch call.
type ResolveBatchResult struct {
	Resolved                 []*TaskRecord                   `json:"resolved"`
	UnlockedTasks            []string                        `json:"unlocked_tasks,omitempty"`
	SpeculativeCancellations []SpeculativeCancellationAction `json:"speculative_cancellations,omitempty"`
	Errors                   []string                        `json:"errors,omitempty"`
}

func (m *Manager) resolveTaskLocked(ls *liveSwarm, caller string, req ResolveTaskRequest, deferUnlock, deferBoard, deferPersist bool, inheritedOpTok uint64) (cp *TaskRecord, unlocked []string, wakes []wakeRequest, affectedSwarms []string, err error) {
	return m.resolveTaskWithSpecCleanupLocked(ls, caller, req, deferUnlock, deferBoard, deferPersist, inheritedOpTok, nil)
}

func (m *Manager) resolveTaskWithSpecCleanupLocked(ls *liveSwarm, caller string, req ResolveTaskRequest, deferUnlock, deferBoard, deferPersist bool, inheritedOpTok uint64, specOut *[]SpeculativeCancellationAction) (cp *TaskRecord, unlocked []string, wakes []wakeRequest, affectedSwarms []string, err error) {
	taskName := sanitizeName(req.TaskName)
	outcome := strings.ToLower(strings.TrimSpace(req.Outcome))

	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok {
		return nil, nil, nil, nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	// DAG surgery outcomes (skip, supersede, cancel) operate cleanly on unclaimed, waiting,
	// held, reported, or active tasks and therefore run BEFORE rec.Lease==nil guards.
	if isSurg, sErr := taskflow.TryAppIsSurgeryResolveOutcome(f5LowUTF8(outcome, 32)); sErr == nil && isSurg {
		if outcome == "cancel" {
			cp, w, aff, cancelRemote, staleSeq, staleMembers, cErr := m.cancelTaskLocked(ls, caller, CancelTaskRequest{SwarmID: ls.aggregate.SwarmID(), CallerConvID: req.CallerConvID, TaskName: taskName, Reason: req.Reason, Cascade: req.Cascade}, deferPersist)
			if cErr == nil {
				ls.queueSurgeryCancelEffectsLocked(ls.aggregate.SwarmID(), cancelRemote, staleSeq, staleMembers)
			}
			return cp, nil, w, aff, cErr
		}
		cp, w, aff, sErr := m.skipTaskLocked(ls, caller, SkipTaskRequest{SwarmID: ls.aggregate.SwarmID(), CallerConvID: req.CallerConvID, TaskName: taskName, SupersededBy: req.SupersededBy, Reason: req.Reason, Cascade: req.Cascade}, outcome == "supersede", deferPersist)
		return cp, nil, w, aff, sErr
	}
	reqDisp := strings.ToLower(strings.TrimSpace(req.Disposition))
	successorSpecsCopy := make([]string, len(req.SuccessorSpecs))
	successorHexOK := make([]bool, len(req.SuccessorSpecs))
	for i, rawH := range req.SuccessorSpecs {
		h := strings.ToLower(strings.TrimSpace(rawH))
		successorSpecsCopy[i] = h
		successorHexOK[i] = isHex64(h)
	}
	valOut, vErr := reviewsettle.TryAppValidateResolveInput(
		rec.Lease != nil, rec.ProtocolID != "", rec.ReportHash != "",
		rec.ReportOutcome == nex.WorkSpecDefect, rec.ReportOutcome == nex.WorkFailedSafely,
		rec.WitnessWakeSkipped, reviewpolicy.IsInfraFailure(rec, nil),
		rec.ReviewSlotState != nil && rec.ReviewSlotState.SafetyHold,
		int64(len(rec.RequiredWitnesses)), int64(len(rec.Reviews)),
		outcome, reqDisp, req.AutoReclaim, successorSpecsCopy, successorHexOK,
	)
	if vErr != nil {
		return nil, nil, nil, nil, vErr
	}
	if !valOut.Ok {
		return nil, nil, nil, nil, resolveValidationErr(taskName, outcome, req, rec, successorSpecsCopy, valOut)
	}
	settlementPolicySHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	if outcome == "accept" {
		if eligErr := verifyTaskAcceptanceEligibilityLocked(ls, rec, settlementPolicySHA); eligErr != nil {
			return nil, nil, nil, nil, eligErr
		}
		if specGroup := strings.TrimSpace(rec.SpeculativeGroup); specGroup != "" {
			alreadyWinner := hasVerifiedSpeculativeWinnerLocked(ls, taskName, specGroup)
			gateOut, gErr := RacerPolicySettlementGate(RacerPolicySettlementGateInput{
				Event:             "witness_approve",
				WitnessApproved:   true,
				AlreadyHasWinner:  alreadyWinner,
				FirstVerifiedWins: true,
			})
			if gErr != nil {
				return nil, nil, nil, nil, gErr
			}
			if gateOut.Ruling != "grant" {
				return nil, nil, nil, nil, fmt.Errorf("cannot accept task %q: %s", taskName, gateOut.Reason)
			}
		}
	}
	if len(successorSpecsCopy) == 0 {
		successorSpecsCopy = nil
	}
	effectiveDisposition := valOut.EffectiveDisposition
	infraIncompleteReclaim := valOut.InfraIncompleteReclaim

	opTok, opOwned, opErr := ls.acquireTaskOpLocked(taskName, inheritedOpTok)
	if opErr != nil {
		return nil, nil, nil, nil, opErr
	}
	defer ls.releaseTaskOpLocked(taskName, opTok, opOwned)

	coordPub, ok, err := ls.vault.PublicKey(RoleCoordinator)
	if err != nil || !ok {
		return nil, nil, nil, nil, errors.New("coordinator identity missing")
	}
	priorAssignee := rec.Assignee
	workerPub, ok, err := ls.vault.PublicKey(priorAssignee)
	if err != nil || !ok {
		return nil, nil, nil, nil, fmt.Errorf("worker @%s identity missing", priorAssignee)
	}

	// Pre-validate AutoReclaim target & independent witnesses BEFORE committing resolve+return in Nexum.
	// Dual-lease guard: never stack two concurrent active write leases on one worker during rework.
	var autoReclaimAssignee string
	var autoReclaimWitnesses []string
	var deferRework bool
	if outcome == "reject" && req.AutoReclaim {
		explicitReassign := strings.TrimSpace(req.ReassignTo) != ""
		var tErr error
		autoReclaimAssignee, autoReclaimWitnesses, deferRework, tErr = m.resolveAutoReclaimTargetLocked(ls, rec, normalizeMemberName(req.ReassignTo), priorAssignee, explicitReassign, req.AutoSettled)
		if tErr != nil {
			return nil, nil, nil, nil, tErr
		}
	}

	protoID, scope, taskID, leaseCopy := rec.ProtocolID, rec.Scope, rec.TaskID, *cloneNexTaskLease(rec.Lease)
	resolveActorPub, resolveGrantID, resolverName := coordPub, "owner", RoleCoordinator
	if hasSubleaseOrDelegationLineage(ls.aggregate.Metadata(), leaseCopy.ParentLease != nil) {
		dPub, dOK, dErr := ls.vault.PublicKey(subleaseDeciderVaultKey)
		if dErr != nil || !dOK {
			return nil, nil, nil, nil, errors.New("sublease decider identity missing")
		}
		resolveActorPub, resolveGrantID, resolverName = dPub, "decider", subleaseDeciderVaultKey
	}
	artifactsCopy := maps.Clone(rec.Artifacts)
	if artifactsCopy == nil {
		artifactsCopy = make(map[string]nex.ArtifactRef)
	}
	primaryDigestSnap, _, _ := primaryTaskArtifact(rec)
	artsStore := ls.artifacts
	resolveInput := lifecycle.ResolveCommit{
		TaskName: taskName, TaskID: taskID, ProtocolID: protoID, Scope: scope, Expected: lifecycle.VersionOf(rec), Lease: leaseCopy,
		CoordinatorID: coordPub.ID(), WorkerID: workerPub.ID(), ResolverID: resolveActorPub.ID(), ResolverGrant: resolveGrantID,
		Outcome: outcome, Disposition: effectiveDisposition, Reason: req.Reason, PartialNote: req.PartialNote, PrimaryDigest: primaryDigestSnap,
		ReportHash: rec.ReportHash, AttemptHeight: rec.AttemptHeight, ReturnByHeight: rec.ReturnByHeight, Outputs: slices.Clone(rec.Outputs),
		FailureOutputs: slices.Clone(rec.FailureOutputs), SuccessorSpecs: slices.Clone(successorSpecsCopy), Artifacts: artifactsCopy, CloseIncomplete: infraIncompleteReclaim,
	}
	if outcome == "accept" && taskMethod(rec).slot != "" {
		snapshot := cloneTask(rec)
		ls.mu.Unlock()
		verifyErr := checkMethodAcceptance(ls, snapshot, m.nowForLineage())
		ls.mu.Lock()
		if verifyErr != nil {
			return nil, nil, nil, nil, verifyErr
		}
		if !ls.aggregate.MatchesTaskVersion(taskName, resolveInput.Expected) {
			return nil, nil, nil, nil, fmt.Errorf("task %q changed while verifying the required method", taskName)
		}
		if eligErr := verifyTaskAcceptanceEligibilityLocked(ls, ls.aggregate.Task(taskName), settlementPolicySHA); eligErr != nil {
			return nil, nil, nil, nil, eligErr
		}
	}
	var cowLandPlan *settlementCoWLandingPlan
	var cowLandRes *workspacecow.LandingResult
	if outcome == "accept" {
		cowLandPlan = m.prepareCoWLandingForSettlementLocked(ls, taskName, priorAssignee, rec)
		if cowLandPlan != nil {
			ls.mu.Unlock()
			var landErr error
			cowLandRes, landErr = m.executeCoWLandingForSettlement(context.Background(), ls.swarmID, taskName, cowLandPlan)
			ls.mu.Lock()
			if landErr != nil {
				m.recordCoWLandingFailureLocked(ls, taskName, priorAssignee, cowLandPlan.gen, landErr, deferPersist)
				return nil, nil, nil, nil, landErr
			}
			if !ls.aggregate.MatchesTaskVersion(taskName, resolveInput.Expected) {
				return nil, nil, nil, nil, fmt.Errorf("task %q changed while landing CoW workspace", taskName)
			}
			rec = ls.aggregate.Task(taskName)
			if eligErr := verifyTaskAcceptanceEligibilityLocked(ls, rec, settlementPolicySHA); eligErr != nil {
				return nil, nil, nil, nil, eligErr
			}
		}
	}
	delivery, err := ls.coordinateTaskChangeLocked(caller, req.CallerConvID, outcome, rec, req, false)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	var settlementJournal *taskJournal
	var settlementIntent settlementCheckpoint
	if m.operationJournal != nil {
		actor, worker := ls.aggregate.Member(caller), ls.aggregate.Member(priorAssignee)
		if actor == nil || worker == nil {
			return nil, nil, nil, nil, errors.New("settlement journal requires current actor and worker enrollment")
		}
		settlementIntent = settlementCheckpoint{Version: 1, Commit: resolveInput,
			Actor:       lifecycle.MemberIdentity{Name: actor.Name, ConversationID: actor.ConversationID, PublicID: actor.PublicID, CreatedAt: actor.CreatedAt},
			Worker:      lifecycle.MemberIdentity{Name: worker.Name, ConversationID: worker.ConversationID, PublicID: worker.PublicID, CreatedAt: worker.CreatedAt},
			AutoReclaim: req.AutoReclaim, ReclaimAssignee: autoReclaimAssignee, ReclaimWitnesses: slices.Clone(autoReclaimWitnesses),
			PolicySHA:        settlementPolicySHA,
			WorkerModelEnum:  worker.ModelEnum,
			ClaimModelSHA256: rec.ClaimModelSHA256}
		if err := artsStore.SyncArtifacts(slices.Collect(maps.Values(resolveInput.Artifacts))); err != nil {
			return nil, nil, nil, nil, err
		}
		var journalErr error
		if settlementJournal, journalErr = m.beginTaskJournalLocked(ls, settlementOperationKind, caller, taskName, resolveInput.Expected, settlementIntent); journalErr != nil {
			if settlementJournal != nil {
				journalErr = ls.retainTaskJournalLocked(settlementJournal, opTok, ErrSettlementOutcomeUnknown, journalErr)
			}
			return nil, nil, nil, nil, journalErr
		}
	}
	methodHash := taskMethod(rec).hash()
	var resolveManifestClaims []string
	if vrRef, ok := resolveInput.Artifacts[VerifyReceiptSlotName]; ok && isHex64(vrRef.Digest) {
		resolveManifestClaims = append(resolveManifestClaims, vrRef.Digest)
		if rawVR, gErr := artsStore.GetByDigest(vrRef.Digest); gErr == nil {
			if vr, pErr := ParseReportVerifyReceipt(rawVR); pErr == nil && isHex64(vr.ReceiptDigest) {
				resolveManifestClaims = append(resolveManifestClaims, vr.ReceiptDigest)
			}
		}
		resolveManifestClaims = sortUniqueStrings(resolveManifestClaims)
	}
	if qrRef, ok := resolveInput.Artifacts[SpeculumQuorumSlotName]; ok && isHex64(qrRef.Digest) {
		resolveManifestClaims = append(resolveManifestClaims, qrRef.Digest)
		resolveManifestClaims = sortUniqueStrings(resolveManifestClaims)
	}
	observation := guideObservation(rec, outcome)
	recSnap := cloneTask(rec)
	var workerComlinkPeer string
	if wm := ls.aggregate.Member(priorAssignee); wm != nil {
		workerComlinkPeer = strings.TrimSpace(wm.ComlinkPeer)
	}
	var slotRecSnap *TaskRecord
	if rec.ReviewSlotState != nil {
		slotRecSnap = recSnap
	}
	observeHandoff := func(h nex.TaskHandoffV3, tID, resHash string) {
		m.observeSettlementHandoff(ls, recSnap, workerComlinkPeer, h, tID, resHash)
	}
	ls.mu.Unlock()
	resolveReceipt, slotSettDig, slotSettArtDig, ioErr := runResolveNexumIO(ls, taskName, priorAssignee, resolverName, methodHash, resolveManifestClaims, resolveInput, slotRecSnap, outcome, effectiveDisposition, req.Reason, infraIncompleteReclaim, observation, settlementJournal != nil, observeHandoff)
	finalHead, finalizeH, result := resolveReceipt.FinalHead, resolveReceipt.FinalizeHeight, resolveReceipt.Result
	ls.mu.Lock()
	if ioErr != nil {
		if settlementJournal != nil {
			ioErr = ls.retainTaskJournalLocked(settlementJournal, opTok, ErrSettlementOutcomeUnknown, ioErr)
		}
		return nil, nil, nil, nil, ioErr
	}
	rec = ls.aggregate.Task(taskName)
	if !resolveInput.Expected.Matches(rec) || (settlementJournal != nil && (!settlementIntent.Actor.MatchesEnrollment(ls.aggregate.Member(caller)) || !settlementIntent.Worker.MatchesEnrollment(ls.aggregate.Member(priorAssignee)))) {
		err := fmt.Errorf("task %q state changed concurrently during resolve", taskName)
		if settlementJournal != nil {
			err = ls.retainTaskJournalLocked(settlementJournal, opTok, ErrSettlementOutcomeUnknown, err)
		}
		return nil, nil, nil, nil, err
	}
	if outcome == "accept" {
		if eligErr := verifyTaskAcceptanceEligibilityLocked(ls, rec, settlementPolicySHA); eligErr != nil {
			if settlementJournal != nil {
				eligErr = ls.retainTaskJournalLocked(settlementJournal, opTok, ErrSettlementOutcomeUnknown, eligErr)
			}
			return nil, nil, nil, nil, eligErr
		}
	}
	var dissentNotes []string
	for _, rev := range rec.Reviews {
		if rev.Dissent {
			dissentNotes = append(dissentNotes, fmt.Sprintf("@%s: %s", rev.Witness, truncateText(rev.Assessment, maxReworkDissentAssessmentLen)))
		}
	}
	now := time.Now().UTC()
	if settlementJournal != nil {
		if err := settlementJournal.receipt(savedSettlement{Receipt: resolveReceipt, SettlementDigest: slotSettDig, SettlementArtifactDig: slotSettArtDig, ProjectedAt: now}); err != nil {
			return nil, nil, nil, nil, ls.retainTaskJournalLocked(settlementJournal, opTok, ErrSettlementOutcomeUnknown, err)
		}
	}
	resolved, transitionErr := ls.aggregate.CommitResolve(taskName, opTok, lifecycle.ResolveTransition{
		Expected: resolveInput.Expected, Receipt: resolveReceipt, Outcome: outcome,
		Disposition: effectiveDisposition, Reason: req.Reason, SuccessorSpecs: successorSpecsCopy, Now: now,
	})
	if transitionErr != nil {
		if settlementJournal != nil {
			transitionErr = ls.retainTaskJournalLocked(settlementJournal, opTok, ErrSettlementOutcomeUnknown, transitionErr)
		}
		return nil, nil, nil, nil, transitionErr
	}
	rec = resolved.Task
	if cowLandPlan != nil && cowLandRes != nil {
		m.markCoWTaskGenLanded(ls.swarmID, taskName, cowLandPlan.gen, cowLandRes.LandedCommit)
		m.recordCoWLandingSuccessLocked(ls, taskName, priorAssignee, cowLandPlan.gen, cowLandRes, deferPersist)
	}
	if slotSettDig != "" && rec.ReviewSlotState != nil {
		nextSlotState := model.CloneReviewSlotTaskState(rec.ReviewSlotState)
		nextSlotState.SettlementDigest, nextSlotState.SettlementArtifactDig = slotSettDig, slotSettArtDig
		if nextRec, sErr := ls.aggregate.SetTaskReviewSlotState(taskName, nextSlotState, nextSlotState.SubjectDigest, slotSettDig); sErr == nil {
			rec = nextRec
		}
	}
	m.recordReviewPortSettledLocked(ls, rec, outcome, now)
	var specCancelledLosers []string
	if outcome == "accept" && rec != nil && strings.TrimSpace(rec.SpeculativeGroup) != "" {
		losers, specWakes, specAff, specActions := m.settleSpeculativeGroupLocked(ls, caller, rec, req, deferPersist, now)
		specCancelledLosers = losers
		wakes = append(wakes, specWakes...)
		affectedSwarms = append(affectedSwarms, specAff...)
		if specOut != nil && len(specActions) > 0 {
			*specOut = append(*specOut, specActions...)
		}
	}
	if m != nil && rec != nil && rec.ResultHash != "" {
		m.BindSwarmStanding(ls.swarmID)
		if workerComlinkPeer != "" && workerPub.ID() != "" {
			m.StandingStore().BindComlinkPeer(workerPub.ID(), workerComlinkPeer)
		}
		// Idempotent by ResultHash: ensures all terminal outcomes (accept, reject,
		// breach, incomplete) update LocalStandingStore even if a legacy claim
		// skipped ExportHandoffV3, without ever double-counting verified handoffs.
		hasDissent := slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent })
		m.StandingStore().RecordDelta(StandingDelta{
			ResultHash:       rec.ResultHash,
			TaskID:           rec.TaskID,
			SwarmID:          ls.swarmID,
			WorkerPubID:      workerPub.ID(),
			ComlinkPeerPubID: workerComlinkPeer,
			Outcome:          result.Outcome,
			Breach:           outcome == "breach",
			WithDissent:      hasDissent,
			ObservedAt:       now,
		})
	}
	// Re-check guided auto_reclaim witnesses after RecordDelta (and after the
	// unlocked Nexum I/O window) so a rejection that just raised the assignee's
	// standing floor expands the witness set before persisting PendingReclaim.
	if outcome == "reject" && req.AutoReclaim && !deferRework && guidedReviewEnabledForSwarm(ls) {
		if _, vErr := m.selectWitnessesWithPolicyLocked(ls, cloneTask(rec), autoReclaimAssignee, ClaimTaskRequest{Witnesses: autoReclaimWitnesses}); vErr != nil {
			if expanded, ok, _ := m.selectIndependentReworkWitnessesWithErrLocked(ls, rec, autoReclaimAssignee); ok && len(expanded) > 0 {
				autoReclaimWitnesses = expanded
				settlementIntent.ReclaimWitnesses = slices.Clone(expanded)
			}
		}
	}
	if outcome != "incomplete" && finalizeH >= ls.aggregate.Height() {
		ls.aggregate.AdvanceCommitmentHeight(finalizeH + 1)
	}
	ls.aggregate.ResolveTaskAttention(taskName)
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	if ls.treeTracker != nil {
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, now)
		if lin := ls.aggregate.Lineage(); lin != nil && lin.VerifierPoolSwarmID != "" {
			for _, wn := range rec.RequiredWitnesses {
				if !slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == wn }) {
					ls.treeTracker.AdjustPoolVerifierInFlight(lin.VerifierPoolSwarmID, wn, -1)
				}
			}
		}
	}
	if m != nil {
		m.taskResources.ReleaseExecution(ls.swarmID, taskName, rec.Generation)
		m.releaseAIMDTaskSlot(ls.swarmID, taskName, rec.Generation, false)
		m.releaseRemotePeerTaskSlot(ls.swarmID, taskName)
	}
	if outcome == "accept" && priorAssignee != "" {
		if pm := ls.aggregate.Member(priorAssignee); pm != nil && pm.AnnealBlockedGen > 0 && ls.activeMemberTaskGenLocked(priorAssignee, "") == 0 {
			if next, err := ls.aggregate.SetAnnealBlock(lifecycle.ObserveEnrollment(pm), 0); err == nil {
				*pm = *next
			}
			ls.dirtySet.MarkMember(priorAssignee)
		}
	}
	if !deferUnlock {
		unlocked = m.unlockDownstreamTasksLocked(ls)
		for _, u := range unlocked {
			ls.dirtySet.MarkTask(u)
		}
	}
	var primaryDigest string
	if len(result.Artifacts) > 0 {
		primaryDigest = result.Artifacts[0].Digest
	}
	var settlementBoardErr error
	if !deferBoard || settlementJournal != nil {
		msg, meta := m.buildSettlementBoardTextMeta(ls, taskName, outcome, effectiveDisposition, req, result, rec, unlocked, successorSpecsCopy, infraIncompleteReclaim, settlementJournal)
		if outcome == "accept" && rec != nil && strings.TrimSpace(rec.SpeculativeGroup) != "" {
			meta["speculative_group"] = strings.TrimSpace(rec.SpeculativeGroup)
			if rec.SpeculativeWinner {
				meta["speculative_winner"] = "true"
			}
			if len(specCancelledLosers) > 0 {
				meta["speculative_cancelled_losers"] = strings.Join(specCancelledLosers, ",")
				msg += fmt.Sprintf("; cancelled speculative loser(s): %s", strings.Join(specCancelledLosers, ", "))
			}
		}
		if cowLandRes != nil {
			meta["cow_landed_commit"] = cowLandRes.LandedCommit
			meta["cow_three_way_merged"] = fmt.Sprintf("%t", cowLandRes.ThreeWayMerged)
			meta["cow_verified"] = fmt.Sprintf("%t", cowLandRes.Verified)
			if cowLandRes.SubRepoName != "" {
				meta["cow_sub_repo"] = cowLandRes.SubRepoName
			}
		}
		_, settlementBoardErr = m.appendBoardLocked(ls, BoardEntry{Kind: BoardKindCommitment, Action: "task_finalized", Author: caller, Mentions: []string{priorAssignee}, TaskName: taskName, Channel: "task:" + taskName, Text: msg, ReceiptHash: finalHead, Digest: primaryDigest, Head: finalHead, Meta: delivery.meta(meta)})
	}
	if settlementJournal != nil {
		var intentErr error
		if rec, intentErr = ls.aggregate.RecordReclaimIntent(taskName, lifecycle.VersionOf(rec), opTok, settlementPendingReclaim(settlementIntent, now)); intentErr != nil {
			return nil, unlocked, wakes, affectedSwarms, intentErr
		}
		if err := ls.finishTaskJournalLocked(settlementJournal, settlementBoardErr); err != nil {
			return nil, unlocked, wakes, affectedSwarms, ls.retainTaskJournalLocked(settlementJournal, opTok, ErrSettlementOutcomeUnknown, err)
		}
	}
	m.jevEnqueueTaskFinalizedLocked(ls, rec, caller, outcome, effectiveDisposition, req.AutoReclaim, req.AutoSettled, req.reworkExhausted)
	if m.dynamicModel != nil {
		m.dynamicModel.onTaskFinalizedLocked(ls, rec, priorAssignee, outcome, req.AutoReclaim)
	}
	m.onExperimentTaskFinalizedLocked(ls, rec, priorAssignee, outcome, req.AutoReclaim)
	if m.contextCompact != nil {
		m.contextCompact.onTaskFinalizedLocked(ls, rec, priorAssignee, outcome, req.AutoReclaim)
	}
	if outcome == "reject" && req.AutoReclaim {
		return m.autoReclaimRejectedTaskLocked(ls, caller, taskName, priorAssignee, finalHead, autoReclaimAssignee, autoReclaimWitnesses, dissentNotes, rec, unlocked, req, deferRework, deferPersist, opTok, now)
	}
	var clearErr error
	if rec, clearErr = ls.aggregate.RecordReclaimIntent(taskName, lifecycle.VersionOf(rec), opTok, nil); clearErr != nil {
		return nil, unlocked, wakes, affectedSwarms, clearErr
	}
	affectedSwarms = append(affectedSwarms, m.releaseTaskPathsAndNotifyLocked(ls, taskName)...)
	am := ls.aggregate.Member(priorAssignee)
	pf, _ := reviewsettle.TryAppEvalResolvePostFlags(outcome, req.AutoReclaim, effectiveDisposition, true, req.WakeAssignee, "", "", priorAssignee != "", am != nil && am.State != MemberStateKilled, am != nil && am.ConversationID != "", false, false)
	if pf.WakeRejectedAssignee && ls.eligibilityForTaskLocked(am, rec).Allowed {
		wakes = append(wakes, wakeRequest{swarmID: ls.aggregate.SwarmID(), memberName: priorAssignee, convID: am.ConversationID, modelEnum: am.ModelEnum, seq: ls.aggregate.BoardSeq(), reason: fmt.Sprintf("task %q rejected: %s", taskName, nonEmpty(req.Reason, "awaiting re-lease")), commitment: true})
	}
	if pf.ClearCalibration {
		if rec, clearErr = ls.aggregate.ClearTaskCalibration(taskName, lifecycle.VersionOf(rec), opTok); clearErr != nil {
			return nil, unlocked, wakes, affectedSwarms, clearErr
		}
		ls.pruneTaskSubscriptionsLocked(taskName)
	}
	if !deferUnlock && valOut.ShouldDrainWaitingPaths {
		wakes = append(wakes, m.drainWaitingPathsLocked(ls, deferPersist)...)
	}
	ls.aggregate.Touch(now)
	if !deferPersist {
		m.scheduleDirtyFlushLocked(ls)
	}
	return rec, unlocked, wakes, affectedSwarms, nil
}

func (m *Manager) buildSettlementBoardTextMeta(_ *liveSwarm, taskName, outcome, effDisp string, req ResolveTaskRequest, res nex.TaskResult, rec *TaskRecord, unlocked, succ []string, infraIncomplete bool, journal *taskJournal) (string, map[string]string) {
	sb, _ := reviewsettle.TryAppEvalSettleBoardFlags(outcome, effDisp, int64(len(succ)), int64(len(unlocked)), req.AutoReclaim, infraIncomplete)
	msg := fmt.Sprintf("Finalized task %q -> %s (handoff verified offline)", taskName, strings.ToUpper(string(res.Outcome)))
	meta := map[string]string{"outcome": string(res.Outcome), "result_hash": shortStr(rec.ResultHash, 16), "channel": "task:" + taskName}
	if sb.ShowDisposition {
		msg += fmt.Sprintf(" [disposition=%s]", effDisp)
	}
	if effDisp != "" {
		meta["disposition"] = effDisp
	}
	if sb.ShowSuccessorSpecs {
		msg += fmt.Sprintf(" [successor_specs=%d]", len(succ))
		meta["successor_specs"] = strings.Join(succ, ",")
	}
	if sb.ShowUnlocked {
		msg += fmt.Sprintf("; unlocked downstream task(s): %s", strings.Join(unlocked, ", "))
	}
	if sb.ShowRejectHint {
		msg += " (call nex_task_claim or resolve with auto_reclaim=true to issue gen+1)"
	}
	if req.AutoSettled {
		meta["auto_settled"] = "true"
	}
	if req.isInfraRetry {
		meta["infra_retry"] = "true"
	}
	if sb.InfraReclaimNote {
		meta["infra_incomplete_reclaim"] = "true"
		msg += " (infra failure closed as incomplete without witness review; retrying gen+1)"
	}
	if req.reworkExhausted {
		meta["rework_exhausted"] = "true"
	}
	if journal != nil {
		meta["operation_id"] = journal.record.OperationID
	}
	return msg, meta
}

func resolveValidationErr(taskName, outcome string, req ResolveTaskRequest, rec *TaskRecord, succ []string, valOut reviewsettle.F5ResolveValidationOut) error {
	switch valOut.ErrCode {
	case 1:
		return fmt.Errorf("task %q has no active lease to resolve", taskName)
	case 2:
		return fmt.Errorf("invalid resolve outcome %q (want accept, reject, breach, or incomplete)", req.Outcome)
	case 3:
		return fmt.Errorf("task %q has no StageReport yet (use outcome=incomplete to close without a report)", taskName)
	case 4:
		return fmt.Errorf("invalid resolve disposition %q (want continue, retry, renegotiate, or refuse)", req.Disposition)
	case 5:
		return fmt.Errorf("successor_specs supports at most %d entries (got %d)", maxReturnSuccessorSpecs, valOut.ErrArgIdx)
	case 6:
		if int(valOut.ErrArgIdx) < len(req.SuccessorSpecs) {
			return fmt.Errorf("invalid successor_specs hash %q (want 64-char lowercase hex SHA-256)", req.SuccessorSpecs[valOut.ErrArgIdx])
		}
	case 7:
		if int(valOut.ErrArgIdx) < len(succ) {
			return fmt.Errorf("duplicate successor_specs hash %q", succ[valOut.ErrArgIdx])
		}
	case 8:
		return errors.New("disposition and successor_specs require outcome accept, reject, or breach (not incomplete)")
	case 9:
		return fmt.Errorf("auto_reclaim=true cannot be combined with disposition=%q", valOut.EffectiveDisposition)
	case 11:
		var safetyReason, holdReason string
		if rec != nil {
			holdReason = rec.HoldReason
			if rec.ReviewSlotState != nil {
				safetyReason = rec.ReviewSlotState.SafetyHoldReason
			}
		}
		return fmt.Errorf("task %q blocked by safety hold: %s", taskName, nonEmpty(safetyReason, holdReason))
	case 12:
		return fmt.Errorf("task %q requires witness review before %q settlement", taskName, outcome)
	}
	return fmt.Errorf("invalid resolve input (code=%d)", valOut.ErrCode)
}

func runResolveNexumIO(ls *liveSwarm, taskName, priorAssignee, resolverName, methodHash string, manifestClaims []string, resolveInput lifecycle.ResolveCommit, slotRecSnap *TaskRecord, outcome, effDisp, reason string, infraIncomplete bool, obs modelguide.Observation, durable bool, observeHandoff func(nex.TaskHandoffV3, string, string)) (lifecycle.ResolveReceipt, string, string, error) {
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return lifecycle.ResolveReceipt{}, "", "", fmt.Errorf("acquire swarm stores for resolve %q: %w", taskName, err)
	}
	defer releaseStores()
	var arts commitment.ResolveArtifacts = ls.artifacts
	if durable {
		arts = durableSettlementArtifacts{ls.artifacts}
	}
	if observeHandoff == nil {
		observeHandoff = ls.projectHandoff
	}
	adapter := commitment.ResolveAdapter{
		Observe: observeHandoff, Protocols: stores.Protocols, Coordination: stores.Coordination, Goals: stores.Goals,
		Artifacts: arts, Claims: ls.vault, MethodHash: methodHash, ManifestClaims: manifestClaims,
		Coordinator: memberSigner{ls.vault, RoleCoordinator}, Worker: memberSigner{ls.vault, priorAssignee}, Resolver: memberSigner{ls.vault, resolverName},
	}
	if stores.ShardedGoals != nil {
		adapter.Complete = WrapShardedGoalStore(stores.ShardedGoals, "swarm")
	}
	var slotSettDig, slotSettArtDig string
	if slotRecSnap != nil && slotRecSnap.ReviewSlotState != nil && outcome != "incomplete" && !infraIncomplete {
		expOut, expFinH := nex.TaskAccepted, resolveInput.AttemptHeight
		if outcome != "accept" {
			expOut = nex.TaskRejected
		}
		if expFinH >= resolveInput.ReturnByHeight && resolveInput.ReturnByHeight > 1 {
			expFinH = resolveInput.ReturnByHeight - 1
		}
		var sErr error
		slotSettDig, slotSettArtDig, sErr = buildAndPersistReviewSlotSettlement(ls, stores, arts, slotRecSnap, expOut, expFinH, outcome, effDisp, reason)
		if sErr != nil && outcome == "accept" {
			return lifecycle.ResolveReceipt{}, "", "", sErr
		}
	}
	receipt, err := adapter.CommitResolve(resolveInput)
	if err == nil {
		ls.recordGuideOutcome(obs, receipt.FinalHead)
	}
	return receipt, slotSettDig, slotSettArtDig, err
}

func (m *Manager) autoReclaimRejectedTaskLocked(ls *liveSwarm, caller, taskName, priorAssignee, finalHead, autoReclaimAssignee string, autoReclaimWitnesses, dissentNotes []string, rec *TaskRecord, unlocked []string, req ResolveTaskRequest, deferRework, deferPersist bool, opTok uint64, now time.Time) (*TaskRecord, []string, []wakeRequest, []string, error) {
	var wakes []wakeRequest
	var affectedSwarms []string
	var finalReheatFrom, finalReheatTo string
	var finalReheatApplied bool
	reclaimReason := fmt.Sprintf("task %q rejected (gen %d) and re-leased as gen %d: %s", taskName, rec.Generation, rec.Generation+1, nonEmpty(req.Reason, "revise per witness feedback"))
	if len(dissentNotes) > 0 {
		reclaimReason += " | Dissent: " + strings.Join(dissentNotes, "; ")
	}
	if !deferRework && (m.reworkAssigneeUnavailableLocked(ls, rec, autoReclaimAssignee) || !ls.isMemberEligibleForTaskLocked(autoReclaimAssignee, rec)) {
		if picked, wits, defR, _ := m.resolveAutoReclaimTargetLocked(ls, rec, autoReclaimAssignee, priorAssignee, strings.TrimSpace(req.ReassignTo) != "", req.AutoSettled); !defR && len(wits) > 0 {
			autoReclaimAssignee, autoReclaimWitnesses = picked, wits
		} else {
			deferRework = true
		}
	}
	finish := func(outRec *TaskRecord) (*TaskRecord, []string, []wakeRequest, []string, error) {
		ls.aggregate.Touch(now)
		if !deferPersist {
			m.scheduleDirtyFlushLocked(ls)
		}
		return outRec, unlocked, wakes, affectedSwarms, nil
	}
	if deferRework {
		affectedSwarms = append(affectedSwarms, m.deferRejectedTaskReadyLocked(ls, rec, caller, reclaimReason, now, opTok)...)
		if req.finalTopRungReheat {
			if marked, mErr := ls.aggregate.MarkTaskFinalReheatGranted(taskName, lifecycle.VersionOf(rec), opTok); mErr == nil && marked != nil {
				rec = marked
				ls.dirtySet.MarkTask(taskName)
			}
		}
		return finish(rec)
	}
	if am := ls.aggregate.Member(autoReclaimAssignee); am != nil {
		escPlan, epErr := reviewsettle.TryAppEvalReworkEscalatePlan(
			true, int64(rec.Generation), int64(am.AnnealBlockedGen), int64(am.AnnealStep),
			int64(rec.CodeReworkCount), int64(rec.InfraRetryCount), req.isInfraRetry,
			req.finalTopRungReheat, req.autoEscalateOnRework,
			isSpecDefectOrMissingFileDissent(rec, req.dissentAssessment), isTrivialReadOnlyScoutMemberOrTask(am, rec),
			shouldJumpToCeilingOnDissentLocked(ls, rec), autoReclaimAssignee == priorAssignee,
		)
		if epErr != nil {
			return nil, unlocked, wakes, affectedSwarms, epErr
		}
		nextGen := uint64(escPlan.NextGen)
		setBlock := func(mRec *MemberRecord) {
			if mRec != nil {
				if next, err := ls.aggregate.SetAnnealBlock(lifecycle.ObserveEnrollment(mRec), nextGen); err == nil {
					*mRec = *next
				}
			}
		}
		if escPlan.SetAnnealBlock {
			setBlock(am)
			ls.dirtySet.MarkMember(autoReclaimAssignee)
		}
		if escPlan.DoInfraCascade {
			prevAM := cloneMember(am)
			if m.maybeCascadeRemoteWorkerForDispatchLocked(ls, am, taskName) {
				am = ls.aggregate.Member(autoReclaimAssignee)
				if am == nil || !ls.eligibilityForTaskLocked(am, rec).Allowed {
					am = restoreMemberModelForTaskLocked(ls, prevAM, rec, now)
				} else {
					reclaimReason += fmt.Sprintf(" [quota-cascaded @%s -> %s]", autoReclaimAssignee, am.ModelLabel)
				}
			}
		}
		if escPlan.TryEscalate {
			escReason := fmt.Sprintf("blocking witness dissent on %q (gen %d->%d)", taskName, rec.Generation, nextGen)
			if req.finalTopRungReheat {
				escReason = fmt.Sprintf("final rework-exhausted top-rung re-heat on %q (gen %d->%d)", taskName, rec.Generation, nextGen)
			}
			finalReheatFrom = nonEmpty(am.ModelLabel, nonEmpty(am.ModelRequested, "default"))
			prevAM := cloneMember(am)
			if newLabel, escalated := m.escalateMemberForTaskWithOptionsLocked(ls, autoReclaimAssignee, escReason, rec, escPlan.JumpToCeiling, req.liveCodexModels); escalated {
				am = ls.aggregate.Member(autoReclaimAssignee)
				if am == nil || !ls.eligibilityForTaskLocked(am, rec).Allowed {
					am = restoreMemberModelForTaskLocked(ls, prevAM, rec, now)
				} else {
					if cur := ls.aggregate.Member(autoReclaimAssignee); cur != nil && cur.AnnealBlockedGen < nextGen {
						setBlock(cur)
					}
					am = ls.aggregate.Member(autoReclaimAssignee)
					tag := []string{"re-heated", "final-reheat", "auto-escalated"}[escPlan.EscalateTagMode]
					if escPlan.EscalateTagMode == 1 {
						finalReheatApplied, finalReheatTo = true, newLabel
					}
					reclaimReason += fmt.Sprintf(" [%s @%s -> %s]", tag, autoReclaimAssignee, newLabel)
					ls.dirtySet.MarkMember(autoReclaimAssignee)
				}
			}
		}
	}
	if guidedReviewEnabledForSwarm(ls) {
		if _, vErr := m.selectWitnessesWithPolicyLocked(ls, cloneTask(rec), autoReclaimAssignee, ClaimTaskRequest{Witnesses: autoReclaimWitnesses}); vErr != nil {
			expanded, ok, wErr := m.selectIndependentReworkWitnessesWithErrLocked(ls, rec, autoReclaimAssignee)
			if ok && len(expanded) > 0 {
				autoReclaimWitnesses = expanded
			} else {
				affectedSwarms = append(affectedSwarms, m.releaseTaskPathsAndNotifyLocked(ls, taskName)...)
				if rec != nil && rec.PendingReclaim != nil {
					if cleared, cErr := ls.aggregate.RecordReclaimIntent(taskName, lifecycle.VersionOf(rec), opTok, nil); cErr == nil && cleared != nil {
						rec = cleared
					}
				}
				ls.dirtySet.MarkTask(taskName)
				ls.aggregate.Touch(now)
				if !deferPersist {
					m.scheduleDirtyFlushLocked(ls)
				}
				blockErr := wErr
				if blockErr == nil {
					blockErr = vErr
				}
				return nil, unlocked, wakes, affectedSwarms, fmt.Errorf("resolved %q as reject, but auto_reclaim failed: %w", taskName, blockErr)
			}
		}
	}
	leaseHeld := false
	if am := ls.aggregate.Member(autoReclaimAssignee); !memberBypassesLocalPathIndex(am) && m != nil && m.pathIndex != nil && (len(rec.OwnedPaths) > 0 || len(rec.ReadPaths) > 0) {
		acquired, conflict, aff, pErr := m.pathIndex.ReclaimOrQueueWrite(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(rec, autoReclaimAssignee))
		affectedSwarms = append(affectedSwarms, aff...)
		m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
		if pErr != nil {
			return nil, unlocked, wakes, affectedSwarms, fmt.Errorf("resolved %q as reject, but auto_reclaim path validation failed: %w", taskName, pErr)
		}
		if !acquired {
			var queueErr error
			if rec, queueErr = ls.aggregate.QueueTaskRework(taskName, lifecycle.VersionOf(rec), opTok, caller, autoReclaimAssignee, autoReclaimWitnesses, reclaimReason, now); queueErr != nil {
				return nil, unlocked, wakes, affectedSwarms, queueErr
			}
			ls.dirtySet.MarkMeta()
			ls.dirtySet.MarkTask(taskName)
			desc := "active path lease"
			if conflict != nil {
				desc = fmt.Sprintf("%q held by @%s on %q", conflict.TaskName, conflict.Assignee, conflict.Path)
			}
			m.emitBoardLocked(ls, BoardKindCommitment, "task_waiting_paths", caller, taskName, "", "", "", "", finalHead,
				fmt.Sprintf("Queued gen %d rework for %q (assignee=@%s) in waiting_paths pending %s", rec.Generation+1, taskName, autoReclaimAssignee, desc),
				map[string]string{"assignee": autoReclaimAssignee, "status": TaskStatusWaitingPaths})
			if req.finalTopRungReheat {
				rec = m.recordFinalTopRungReheatLocked(ls, rec, caller, autoReclaimAssignee, finalReheatFrom, finalReheatTo, finalHead, finalReheatApplied, req.isInfraRetry, opTok)
			}
			return finish(rec)
		}
		leaseHeld = true
	} else {
		affectedSwarms = append(affectedSwarms, m.releaseTaskPathsAndNotifyLocked(ls, taskName)...)
	}
	if !ls.isMemberEligibleForTaskLocked(autoReclaimAssignee, rec) {
		affectedSwarms = append(affectedSwarms, m.releaseTaskPathsAndNotifyLocked(ls, taskName)...)
		if rec != nil && rec.PendingReclaim != nil {
			if cleared, cErr := ls.aggregate.RecordReclaimIntent(taskName, lifecycle.VersionOf(rec), opTok, nil); cErr == nil && cleared != nil {
				rec = cleared
			}
		}
		ls.dirtySet.MarkTask(taskName)
		return nil, unlocked, wakes, affectedSwarms, fmt.Errorf("resolved %q as reject, but auto_reclaim failed: assignee @%s ineligible: %w", taskName, autoReclaimAssignee, checkEligibility(ls.eligibilityForTaskLocked(ls.aggregate.Member(autoReclaimAssignee), rec), RoleWorker))
	}
	if slices.ContainsFunc(autoReclaimWitnesses, func(wn string) bool {
		return !evalReviewGuideLocked(ls, ls.aggregate.Member(wn), rec).Allowed
	}) {
		if expanded, ok, wErr := m.selectIndependentReworkWitnessesWithErrLocked(ls, rec, autoReclaimAssignee); ok && len(expanded) > 0 {
			autoReclaimWitnesses = expanded
		} else {
			affectedSwarms = append(affectedSwarms, m.releaseTaskPathsAndNotifyLocked(ls, taskName)...)
			if rec != nil && rec.PendingReclaim != nil {
				if cleared, cErr := ls.aggregate.RecordReclaimIntent(taskName, lifecycle.VersionOf(rec), opTok, nil); cErr == nil && cleared != nil {
					rec = cleared
				}
			}
			ls.dirtySet.MarkTask(taskName)
			if wErr == nil {
				wErr = errors.New("no eligible independent rework witnesses")
			}
			return nil, unlocked, wakes, affectedSwarms, fmt.Errorf("resolved %q as reject, but auto_reclaim failed: %w", taskName, wErr)
		}
	}
	var prepareErr error
	if rec, prepareErr = ls.aggregate.PrepareTaskReclaim(taskName, lifecycle.VersionOf(rec), opTok, guidedReviewEnabledForSwarm(ls)); prepareErr != nil {
		return nil, unlocked, wakes, affectedSwarms, prepareErr
	}
	reclaimed, wk, claimErr := m.claimTaskLocked(ls, caller, ClaimTaskRequest{SwarmID: ls.aggregate.SwarmID(), TaskName: taskName, Assignee: autoReclaimAssignee, Witnesses: autoReclaimWitnesses}, deferPersist, reclaimReason, opTok, leaseHeld)
	if claimErr != nil {
		return nil, unlocked, wakes, affectedSwarms, fmt.Errorf("resolved %q as reject, but auto_reclaim failed: %w", taskName, claimErr)
	}
	if wk != nil {
		wakes = append(wakes, *wk)
	}
	if req.finalTopRungReheat {
		reclaimed = m.recordFinalTopRungReheatLocked(ls, reclaimed, caller, autoReclaimAssignee, finalReheatFrom, finalReheatTo, finalHead, finalReheatApplied, req.isInfraRetry, opTok)
	}
	if autoReclaimAssignee != "" && autoReclaimAssignee != priorAssignee {
		ls.pruneTaskSubscriptionsLocked(taskName)
	}
	return finish(reclaimed)
}

func (m *Manager) recordFinalTopRungReheatLocked(ls *liveSwarm, rec *TaskRecord, caller, assignee, fromModel, toModel, head string, escalated, isInfraRetry bool, opTok uint64) *TaskRecord {
	if ls == nil || rec == nil {
		return rec
	}
	if marked, err := ls.aggregate.MarkTaskFinalReheatGranted(rec.Name, lifecycle.VersionOf(rec), opTok); err == nil && marked != nil {
		rec = marked
		ls.dirtySet.MarkTask(rec.Name)
	}
	if escalated && m != nil {
		budgetKind := "max_auto_rework"
		if isInfraRetry {
			budgetKind = "infra_retry_budget"
		}
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind: BoardKindSystem, Action: "rework_final_reheat", Author: nonEmpty(caller, RoleCoordinator),
			TaskName: rec.Name, Channel: "task:" + rec.Name, Head: head,
			Text: fmt.Sprintf("Granted single final top-rung re-heat for %q (gen=%d, assignee=@%s, %s -> %s) upon %s exhaustion", rec.Name, rec.Generation, assignee, fromModel, toModel, budgetKind),
			Meta: map[string]string{"assignee": assignee, "from_model": fromModel, "to_model": toModel, "generation": fmt.Sprintf("%d", rec.Generation), "budget_kind": budgetKind, "auto_settled": "true", "channel": "task:" + rec.Name},
		})
	}
	return rec
}

func (ls *liveSwarm) firstActiveTaskLeaseLocked(memberName, excludeTask string) string {
	if ls == nil || !ls.aggregate.Hydrated() || memberName == "" {
		return ""
	}
	for _, tn := range ls.aggregate.TaskOrder() {
		if tn == excludeTask {
			continue
		}
		if t := ls.aggregate.Task(tn); t != nil && t.Status == TaskStatusActive && t.Assignee == memberName {
			return tn
		}
	}
	return ""
}

func (ls *liveSwarm) memberHasActiveTaskLeaseLocked(memberName, excludeTask string) bool {
	return ls.firstActiveTaskLeaseLocked(memberName, excludeTask) != ""
}

func (m *Manager) selectIndependentReworkWitnessesLocked(ls *liveSwarm, rec *TaskRecord, assignee string) ([]string, bool) {
	wits, ok, _ := m.selectIndependentReworkWitnessesWithErrLocked(ls, rec, assignee)
	return wits, ok
}

func (m *Manager) selectIndependentReworkWitnessesWithErrLocked(ls *liveSwarm, rec *TaskRecord, assignee string) ([]string, bool, error) {
	if ls == nil || !ls.aggregate.Hydrated() || assignee == "" {
		return nil, false, nil
	}
	am := ls.aggregate.Member(assignee)
	if am == nil || am.State == MemberStateKilled {
		return nil, false, nil
	}
	var wits []string
	if guidedReviewEnabledForSwarm(ls) {
		// Rework must preserve every pinned/prior eligible reviewer (never drop
		// or replace a pin). When required quorum, all_verifiers, or strict
		// cross-family exceeds the existing pin set (e.g. standing floor or
		// swarm quorum escalation), deterministically expand from the eligible
		// verifier pool up to minCount; fail closed with
		// GuidedVerificationBlockedError if insufficient eligible verifiers
		// exist or any pinned witness is killed/ineligible.
		var recSnap *TaskRecord
		if rec != nil {
			recSnap = cloneTask(rec)
		}
		selected, err := m.selectWitnessesWithPolicyOptionsLocked(ls, recSnap, assignee, ClaimTaskRequest{}, true)
		if err != nil {
			return nil, false, err
		}
		if len(selected) == 0 {
			return nil, false, nil
		}
		wits = selected
	} else if rec != nil {
		for _, wn := range rec.RequiredWitnesses {
			if ls.isEligibleDisjointWitnessLocked(wn, assignee, am) && evalReviewGuideLocked(ls, ls.aggregate.Member(wn), rec).Allowed {
				wits = append(wits, wn)
			}
		}
	}
	if len(wits) == 0 {
		var selRec *TaskRecord
		if rec != nil {
			selRec = cloneTask(rec)
			selRec.RequiredWitnesses = nil
		}
		wits = m.selectWitnessesLocked(ls, selRec, assignee, ClaimTaskRequest{})
	}
	if len(wits) == 0 || slices.ContainsFunc(wits, func(wn string) bool {
		return !ls.isEligibleDisjointWitnessLocked(wn, assignee, am) || !evalReviewGuideLocked(ls, ls.aggregate.Member(wn), rec).Allowed
	}) {
		return nil, false, nil
	}
	return wits, true, nil
}

func (m *Manager) findIdleReworkWorkerLocked(ls *liveSwarm, rec *TaskRecord, excludeMember string) *MemberRecord {
	return m.bestIdleReworkWorkerLocked(ls, rec, excludeMember, func(name string) bool {
		if !ls.isMemberEligibleForTaskLocked(name, rec) {
			return false
		}
		_, _, hasID, err := ls.vault.Identity(name)
		_, witOK := m.selectIndependentReworkWitnessesLocked(ls, rec, name)
		return err == nil && hasID && witOK
	})
}

func (m *Manager) deferRejectedTaskReadyLocked(ls *liveSwarm, rec *TaskRecord, caller, reason string, now time.Time, token uint64) []string {
	if ls == nil || !ls.aggregate.Hydrated() || rec == nil {
		return nil
	}
	var affected []string
	if m != nil && m.pathIndex != nil {
		affected = append(affected, m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), rec.Name)...)
		m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
	}
	updated, updateErr := ls.aggregate.DeferTaskRework(rec.Name, lifecycle.VersionOf(rec), token, reason, now, guidedReviewEnabledForSwarm(ls))
	if updateErr != nil {
		return affected
	}
	*rec = *updated
	if ls.aggregate.AutoDispatch() {
		registerWaitingTaskPathsLocked(m, ls, rec, nil)
	}
	deferReason := "avoided stacking dual active lease"
	if m.hasObligationsLocked(ls) {
		deferReason = "no eligible worker for immediate rework"
	}
	m.emitBoardLocked(ls, BoardKindCommitment, "task_rework_deferred", nonEmpty(caller, RoleCoordinator), rec.Name, "", "task:"+rec.Name, "", rec.ProtocolHead, rec.ProtocolHead,
		fmt.Sprintf("Deferred gen %d rework for %q to ready queue (%s): %s", rec.Generation+1, rec.Name, deferReason, truncateText(reason, 220)),
		map[string]string{"status": TaskStatusUnclaimed, "generation": fmt.Sprintf("%d", rec.Generation+1)})
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(rec.Name)
	return affected
}

func (ls *liveSwarm) allTasksTerminalLocked() bool { return allTasksTerminalWithSurgeryLocked(ls) }
func (ls *liveSwarm) hasOpenAccordsLocked() bool {
	return ls != nil && ls.aggregate.Hydrated() && ls.aggregate.Accords().HasOpen()
}

func (m *Manager) resolveAutoReclaimTargetLocked(ls *liveSwarm, rec *TaskRecord, target, fallback string, explicitReassign, autoSettled bool) (string, []string, bool, error) {
	chosen := nonEmpty(target, fallback)
	am, exists := ls.aggregate.LookupMember(chosen)
	live := exists && am.State != MemberStateKilled
	chosenEligible := live && ls.isMemberEligibleForTaskLocked(chosen, rec)
	unavail := live && (m.reworkAssigneeUnavailableLocked(ls, rec, chosen) || !chosenEligible)
	var idle *MemberRecord
	if unavail && (autoSettled || !explicitReassign) {
		idle = m.findIdleReworkWorkerLocked(ls, rec, chosen)
		if idle != nil {
			chosen = idle.Name
			am, exists = ls.aggregate.LookupMember(chosen)
			live = exists && am.State != MemberStateKilled
			chosenEligible = live
		}
	}
	if live && !chosenEligible && explicitReassign && !autoSettled {
		return "", nil, false, fmt.Errorf("auto_reclaim assignee @%s ineligible: %w", chosen, checkEligibility(ls.eligibilityForTaskLocked(am, rec), RoleWorker))
	}
	hasID := false
	if exists && ls.vault != nil {
		_, _, hasID, _ = ls.vault.Identity(chosen)
	}
	var wits []string
	var wOK bool
	var wErr error
	if exists && am.State != MemberStateKilled && hasID {
		wits, wOK, wErr = m.selectIndependentReworkWitnessesWithErrLocked(ls, rec, chosen)
	}
	arOut, arErr := reviewsettle.TryAppEvalAutoReclaimTarget(explicitReassign, autoSettled, unavail, idle != nil, exists, exists && am.State == MemberStateKilled, hasID, wOK)
	if arErr != nil {
		return "", nil, false, arErr
	}
	if arOut.DeferRework {
		return chosen, nil, true, nil
	}
	switch arOut.ErrCode {
	case 1:
		return "", nil, false, fmt.Errorf("auto_reclaim assignee @%s not found", chosen)
	case 2:
		return "", nil, false, fmt.Errorf("auto_reclaim assignee @%s is killed", chosen)
	case 3:
		return "", nil, false, fmt.Errorf("auto_reclaim assignee @%s identity missing", chosen)
	case 4:
		if wErr != nil {
			return "", nil, false, fmt.Errorf("auto_reclaim blocked for assignee @%s: %w", chosen, wErr)
		}
		return "", nil, false, fmt.Errorf("auto_reclaim cannot satisfy Nexum witness independence for assignee @%s", chosen)
	}
	if !chosenEligible {
		return "", nil, false, fmt.Errorf("auto_reclaim assignee @%s ineligible: %w", chosen, checkEligibility(ls.eligibilityForTaskLocked(am, rec), RoleWorker))
	}
	return chosen, wits, false, nil
}

func (m *Manager) authorizeResolveLocked(ls *liveSwarm, caller string, acceptAll bool, items []ResolveTaskRequest) error {
	outs := make([]string, len(items))
	for i, it := range items {
		outs[i] = strings.ToLower(strings.TrimSpace(it.Outcome))
	}
	for start := 0; start < len(outs) || (start == 0 && len(outs) == 0); start += 1024 {
		end := min(start+1024, len(outs))
		ok, err := reviewsettle.TryAppEvalResolveAuth(caller == RoleCoordinator, canPerformDagSurgery(ls.aggregate.Member(caller)), acceptAll, outs[start:end])
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("only @coordinator may resolve or close tasks")
		}
		if end >= len(outs) {
			break
		}
	}
	return nil
}

func collectRemoteCancelsForResolveLocked(ls *liveSwarm, taskName, outcome string) ([]RemoteTaskCancelRequest, string) {
	existing := ls.aggregate.Task(strings.TrimSpace(taskName))
	if existing == nil {
		return nil, ""
	}
	var cancels []RemoteTaskCancelRequest
	reason := "coordinator_resolve_" + strings.ToLower(strings.TrimSpace(outcome))
	addRemote := func(memberName string) {
		if m := ls.aggregate.Member(memberName); m != nil && m.Transport == TransportComlink && m.ComlinkPeer != "" {
			cancels = append(cancels, RemoteTaskCancelRequest{
				SwarmID: ls.aggregate.SwarmID(), Peer: m.ComlinkPeer, MemberName: m.Name,
				TaskName: existing.Name, Generation: existing.Generation, ConvID: m.ConversationID, Reason: reason,
			})
		}
	}
	if existing.Status == TaskStatusActive && existing.Assignee != "" {
		addRemote(existing.Assignee)
	} else if existing.Status == TaskStatusReported {
		for _, wn := range existing.RequiredWitnesses {
			if !slices.ContainsFunc(existing.Reviews, func(r ReviewRecord) bool { return r.Witness == wn }) {
				addRemote(wn)
			}
		}
	}
	return cancels, existing.Status
}

// ResolveTask executes ProtocolVersionV3 resolve+return via ProtocolV3Store.Finalize,
// CoordinationStore.Finalize, ExportHandoffV3 (verified), optional AutoReclaim on reject,
// DAG surgery (skip|supersede|cancel), and anchors any downstream tasks.
func (m *Manager) ResolveTask(req ResolveTaskRequest) (*TaskRecord, error) {
	cp, _, err := m.ResolveTaskWithCleanup(req)
	return cp, err
}

// ResolveTaskWithCleanup executes ResolveTask and returns any losing speculative-group
// cancellation/cleanup actions emitted strictly after witness APPROVE settled the winner.
func (m *Manager) ResolveTaskWithCleanup(req ResolveTaskRequest) (*TaskRecord, []SpeculativeCancellationAction, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, nil, err
	}
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.Lock()
	locked := true
	defer func() {
		if locked {
			ls.mu.Unlock()
		}
	}()
	if authErr := m.authorizeResolveLocked(ls, caller, false, []ResolveTaskRequest{req}); authErr != nil {
		return nil, nil, authErr
	}
	cancelRemotes, priorStatus := collectRemoteCancelsForResolveLocked(ls, req.TaskName, req.Outcome)
	var specActions []SpeculativeCancellationAction
	cp, _, wakes, affectedSwarms, err := m.resolveTaskWithSpecCleanupLocked(ls, caller, req, false, false, false, 0, &specActions)
	var shouldPostDispatch bool
	var attestedTasks []string
	var accepted [][2]string
	if err == nil && cp != nil {
		pf, pfErr := reviewsettle.TryAppEvalResolvePostFlags(
			strings.ToLower(strings.TrimSpace(req.Outcome)), req.AutoReclaim, strings.ToLower(strings.TrimSpace(cp.ResolutionDisposition)),
			ls.aggregate.AutoDispatch(), false, cp.Status, priorStatus, false, false, false, false, false,
		)
		if pfErr == nil {
			shouldPostDispatch = pf.ShouldPostDispatch
			if pf.NewlyAccepted {
				accepted = [][2]string{{cp.Name, cp.Assignee}}
			}
		}
		if shouldAttestDeferredAccordOnResolve(strings.ToLower(strings.TrimSpace(req.Outcome)), req.AutoReclaim, cp.ResolutionDisposition) {
			attestedTasks = []string{cp.Name}
		}
	}
	eff := ls.takePostUnlockEffectsLocked()
	cancelledLoserRecs := collectCancelledLoserRecordsLocked(ls, specActions)
	locked = false
	ls.mu.Unlock()
	m.finalizeResolvePostUnlock(ls, req.CallerConvID, eff, attestedTasks, accepted, cancelRemotes, priorStatus, cp, wakes, affectedSwarms, shouldPostDispatch, true, err == nil)
	if err != nil {
		return nil, nil, err
	}
	m.onTurnLoopTaskResolved(ls.swarmID, cp, priorStatus)
	for _, lr := range cancelledLoserRecs {
		m.onTurnLoopTaskResolved(ls.swarmID, lr, "")
	}
	return cp, specActions, nil
}

// ResolveTasksBatch resolves multiple tasks (and/or all clean reviewed tasks when AcceptAllReviewed=true)
// with one batched downstream plan registration, one board card, and one state.json write.
func (m *Manager) ResolveTasksBatch(req ResolveTasksBatchRequest) (*ResolveBatchResult, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.Lock()
	locked := true
	defer func() {
		if locked {
			ls.mu.Unlock()
		}
	}()
	if authErr := m.authorizeResolveLocked(ls, caller, req.AcceptAllReviewed, req.Tasks); authErr != nil {
		return nil, authErr
	}
	items, seen := make([]ResolveTaskRequest, 0, len(req.Tasks)), make(map[string]bool, len(req.Tasks))
	for _, item := range req.Tasks {
		tn := sanitizeName(item.TaskName)
		if tn == "" || seen[tn] {
			continue
		}
		seen[tn] = true
		item.Reason = nonEmpty(item.Reason, req.Reason)
		items = append(items, item)
	}
	if req.AcceptAllReviewed {
		acceptedNames, accErr := selectAcceptAllReviewedChunkedLocked(ls, seen)
		if accErr != nil {
			return nil, accErr
		}
		for _, tn := range acceptedNames {
			seen[tn] = true
			items = append(items, ResolveTaskRequest{TaskName: tn, Outcome: "accept", Reason: nonEmpty(req.Reason, "batch accepted after independent witness approval")})
		}
	}
	if len(items) == 0 {
		return &ResolveBatchResult{Resolved: []*TaskRecord{}}, nil
	}
	res := &ResolveBatchResult{Resolved: make([]*TaskRecord, 0, len(items))}
	var attestedTasks, affectedSwarms []string
	var wakes []wakeRequest
	var batchSpecActions []SpeculativeCancellationAction
	single := len(items) == 1
	for _, item := range items {
		item.SwarmID, item.CallerConvID = ls.swarmID, req.CallerConvID
		cp, ul, wks, aff, rErr := m.resolveTaskWithSpecCleanupLocked(ls, caller, item, !single, !single, true, 0, &batchSpecActions)
		if rErr != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("%s: %v", item.TaskName, rErr))
			continue
		}
		res.Resolved, res.UnlockedTasks, wakes, affectedSwarms = append(res.Resolved, cp), append(res.UnlockedTasks, ul...), append(wakes, wks...), append(affectedSwarms, aff...)
		if cp != nil && shouldAttestDeferredAccordOnResolve(strings.ToLower(strings.TrimSpace(item.Outcome)), item.AutoReclaim, cp.ResolutionDisposition) {
			attestedTasks = append(attestedTasks, cp.Name)
		}
	}
	res.SpeculativeCancellations = batchSpecActions
	if len(res.Resolved) > 0 {
		if !single {
			res.UnlockedTasks = m.unlockDownstreamTasksLocked(ls)
			for _, u := range res.UnlockedTasks {
				ls.dirtySet.MarkTask(u)
			}
			wakes = append(wakes, m.drainWaitingPathsLocked(ls, true)...)
			var summaryParts []string
			for _, r := range res.Resolved {
				outLabel := string(r.Outcome)
				if r.Status == TaskStatusActive && r.Generation > 1 {
					outLabel = fmt.Sprintf("rejected->reclaimed(g%d)", r.Generation)
				}
				summaryParts = append(summaryParts, fmt.Sprintf("%s=%s", r.Name, outLabel))
			}
			msg := fmt.Sprintf("Batch finalized %d tasks: %s", len(res.Resolved), strings.Join(summaryParts, ", "))
			if len(res.UnlockedTasks) > 0 {
				msg += fmt.Sprintf("; unlocked: %s", strings.Join(res.UnlockedTasks, ", "))
			}
			m.emitBoardLocked(ls, BoardKindCommitment, "tasks_batch_finalized", caller, "", "", "", "", ls.aggregate.NexumPlanHead(), ls.aggregate.NexumPlanHead(),
				truncateText(msg, 400), map[string]string{"count": fmt.Sprintf("%d", len(res.Resolved)), "unlocked": fmt.Sprintf("%d", len(res.UnlockedTasks))})
		}
		m.scheduleDirtyFlushLocked(ls)
	}
	shouldPostDispatch := len(res.Resolved) > 0 && ls.aggregate.AutoDispatch()
	eff := ls.takePostUnlockEffectsLocked()
	var acceptedTasks [][2]string
	for _, cp := range res.Resolved {
		if cp != nil && cp.Status == TaskStatusAccepted {
			acceptedTasks = append(acceptedTasks, [2]string{cp.Name, cp.Assignee})
		}
	}
	locked = false
	ls.mu.Unlock()
	m.finalizeResolvePostUnlock(ls, req.CallerConvID, eff, attestedTasks, acceptedTasks, nil, "", nil, wakes, affectedSwarms, shouldPostDispatch, len(res.Resolved) > 0, true)
	m.onTurnLoopTasksResolvedBatch(ls.swarmID, res.Resolved)
	return res, nil
}

func (m *Manager) cancelRemoteTasksAsync(cancels ...RemoteTaskCancelRequest) {
	for _, cr := range cancels {
		go func(cr RemoteTaskCancelRequest) {
			cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cCancel()
			_ = m.cancelRemoteTask(cCtx, cr)
		}(cr)
	}
}

func (m *Manager) finalizeResolvePostUnlock(ls *liveSwarm, callerConvID string, eff postUnlockEffects, attested []string, accepted [][2]string, cancelRemotes []RemoteTaskCancelRequest, priorStatus string, resolvedCP *TaskRecord, wakes []wakeRequest, affectedSwarms []string, shouldPostDispatch, syncConvs, ok bool) {
	m.runPostUnlockEffects(eff)
	if !ok {
		return
	}
	for _, atName := range attested {
		m.attestTaskEvidenceIfDeferred(ls, atName)
	}
	m.notifyAndLandAcceptedTasks(ls.swarmID, accepted...)
	if len(accepted) > 0 {
		// Post-commit provenance wake after ls.aggregate has published
		// TaskStatusAccepted so eventumProvenanceReconciler immediately observes
		// newly accepted tasks and recheck candidates without a lock race.
		m.NotifyProvenanceEvent(ls.swarmID)
	}
	if len(cancelRemotes) > 0 && resolvedCP != nil && resolvedCP.Status != priorStatus {
		m.cancelRemoteTasksAsync(cancelRemotes...)
	}
	m.dispatchPostUnlockSettlementWakes(ls, callerConvID, wakes, affectedSwarms, shouldPostDispatch, false, syncConvs)
}

func collectCancelledLoserRecordsLocked(ls *liveSwarm, actions []SpeculativeCancellationAction) []*TaskRecord {
	if ls == nil || len(actions) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(actions))
	var out []*TaskRecord
	for _, act := range actions {
		if act.LoserTask == "" || seen[act.LoserTask] {
			continue
		}
		seen[act.LoserTask] = true
		if lr := ls.aggregate.Task(act.LoserTask); lr != nil {
			out = append(out, lr)
		}
	}
	return out
}

func (m *Manager) settleSpeculativeGroupLocked(ls *liveSwarm, caller string, rec *TaskRecord, req ResolveTaskRequest, deferPersist bool, now time.Time) ([]string, []wakeRequest, []string, []SpeculativeCancellationAction) {
	if ls == nil || rec == nil {
		return nil, nil, nil, nil
	}
	specGroup := strings.TrimSpace(rec.SpeculativeGroup)
	if specGroup == "" {
		return nil, nil, nil, nil
	}
	tasks := ls.aggregate.Tasks()
	if wt := tasks[rec.Name]; wt != nil && !wt.SpeculativeWinner {
		wt.SpeculativeWinner = true
		wt.UpdatedAt = now
		ls.aggregate.RestoreTasks(tasks, ls.aggregate.TaskOrder())
	}
	rec.SpeculativeWinner = true
	ls.dirtySet.MarkTask(rec.Name)

	// Reuse ProtocolV3 speculative stage primitives when present on the task session.
	stageID := nonEmpty(rec.CausalStageID, rec.Name)
	specKey := rec.Name + ":" + rec.ProtocolID
	var v3Sess *V3ProtocolSession
	ls.v3Mu.Lock()
	if ls.v3Sessions != nil {
		v3Sess = ls.v3Sessions[specKey]
	}
	ls.v3Mu.Unlock()
	if v3Sess != nil {
		if specSet, sErr := v3Sess.SpeculativeSet(stageID); sErr == nil && specSet != nil {
			if decID, _, ok, _ := ls.vault.Identity(caller); ok {
				attID := nonEmpty(rec.SpeculativeAttemptID, rec.Name)
				_, _ = v3Sess.CommitSpeculativeWinner(stageID, decID, attID, req.Reason, now.UnixNano())
				_, _ = v3Sess.PruneRemainingSpeculativeLosers(stageID, decID, fmt.Sprintf("speculative loser cancelled after verified winner %q", rec.Name), now.UnixNano())
			}
		}
	}

	loserNames := collectSpeculativeLoserNamesLocked(ls, rec.Name, specGroup)
	if len(loserNames) == 0 {
		return nil, nil, nil, nil
	}
	var cancelled []string
	var wakes []wakeRequest
	var affSwarms []string
	var actions []SpeculativeCancellationAction
	cancelReason := fmt.Sprintf("speculative loser cancelled after verified winner %q in group %q", rec.Name, specGroup)

	for _, loserName := range loserNames {
		loser := ls.aggregate.Task(loserName)
		if loser == nil || IsTaskTerminalStatus(loser.Status) {
			continue
		}
		loserPrevStatus := loser.Status
		loserAssignee := loser.Assignee
		loserGen := loser.Generation
		loserAttempt := loser.SpeculativeAttemptID

		var witnessRemotes []RemoteTaskCancelRequest
		if loserPrevStatus == TaskStatusReported {
			witnessRemotes, _ = collectRemoteCancelsForResolveLocked(ls, loserName, "cancel")
		}

		cpLoser, lw, laff, lRemote, staleSeq, staleMembers, cErr := m.cancelTaskLocked(ls, RoleCoordinator, CancelTaskRequest{
			SwarmID:      ls.aggregate.SwarmID(),
			CallerConvID: req.CallerConvID,
			TaskName:     loserName,
			Reason:       cancelReason,
		}, deferPersist)
		if cErr != nil {
			continue
		}
		if cpLoser != nil {
			cancelled = append(cancelled, loserName)
		}
		if loserPrevStatus == TaskStatusActive && m != nil {
			m.taskResources.ReleaseExecution(ls.swarmID, loserName, loserGen)
			m.releaseAIMDTaskSlot(ls.swarmID, loserName, loserGen, false)
			m.releaseRemotePeerTaskSlot(ls.swarmID, loserName)
		}
		ls.queueSurgeryCancelEffectsLocked(ls.aggregate.SwarmID(), lRemote, staleSeq, staleMembers)
		for i := range witnessRemotes {
			wr := witnessRemotes[i]
			ls.queueSurgeryCancelEffectsLocked(ls.aggregate.SwarmID(), &wr, 0, nil)
			actions = append(actions, SpeculativeCancellationAction{
				Kind:           "cancel_remote",
				SwarmID:        ls.swarmID,
				Group:          specGroup,
				WinnerTask:     rec.Name,
				WinnerAttempt:  rec.SpeculativeAttemptID,
				LoserTask:      loserName,
				LoserAttemptID: loserAttempt,
				MemberName:     wr.MemberName,
				Peer:           wr.Peer,
				Reason:         cancelReason,
			})
		}
		wakes = append(wakes, lw...)
		affSwarms = append(affSwarms, laff...)
		actions = append(actions, SpeculativeCancellationAction{
			Kind:           "cancel_task",
			SwarmID:        ls.swarmID,
			Group:          specGroup,
			WinnerTask:     rec.Name,
			WinnerAttempt:  rec.SpeculativeAttemptID,
			LoserTask:      loserName,
			LoserAttemptID: loserAttempt,
			MemberName:     loserAssignee,
			Reason:         cancelReason,
		})
		if lRemote != nil {
			actions = append(actions, SpeculativeCancellationAction{
				Kind:           "cancel_remote",
				SwarmID:        ls.swarmID,
				Group:          specGroup,
				WinnerTask:     rec.Name,
				WinnerAttempt:  rec.SpeculativeAttemptID,
				LoserTask:      loserName,
				LoserAttemptID: loserAttempt,
				MemberName:     lRemote.MemberName,
				Peer:           lRemote.Peer,
				Reason:         cancelReason,
			})
		}
	}
	return cancelled, wakes, affSwarms, actions
}

func selectAcceptAllReviewedChunkedLocked(ls *liveSwarm, seen map[string]bool) ([]string, error) {
	order := ls.aggregate.TaskOrder()
	var accepted []string
	var names, statuses, policies []string
	var reqCounts, revCounts []int64
	var reqFlat, revFlat []string
	var revDissents, alreadySeen []bool
	flush := func() error {
		if len(names) == 0 {
			return nil
		}
		out, err := reviewsettle.TryAppSelectAcceptAllReviewed(statuses, policies, reqCounts, reqFlat, revCounts, revFlat, revDissents, alreadySeen)
		if err != nil {
			return err
		}
		if out.ErrCode != 0 {
			return fmt.Errorf("accept_all_reviewed evaluation error code=%d", out.ErrCode)
		}
		for _, idx := range out.AcceptedIndices {
			accepted = append(accepted, names[idx])
		}
		names, statuses, policies = names[:0], statuses[:0], policies[:0]
		reqCounts, revCounts = reqCounts[:0], revCounts[:0]
		reqFlat, revFlat = reqFlat[:0], revFlat[:0]
		revDissents, alreadySeen = revDissents[:0], alreadySeen[:0]
		return nil
	}
	for _, tn := range order {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		if len(names) >= 512 || len(reqFlat)+len(t.RequiredWitnesses) > 4096 || len(revFlat)+len(t.Reviews) > 4096 {
			if err := flush(); err != nil {
				return nil, err
			}
		}
		if len(t.RequiredWitnesses) > 256 || len(t.Reviews) > 256 {
			return nil, fmt.Errorf("task %q exceeds witness/review verification limit (req=%d rev=%d)", tn, len(t.RequiredWitnesses), len(t.Reviews))
		}
		names = append(names, tn)
		statuses = append(statuses, strings.ToLower(strings.TrimSpace(t.Status)))
		policies = append(policies, strings.ToLower(strings.TrimSpace(t.DissentPolicy)))
		reqCounts = append(reqCounts, int64(len(t.RequiredWitnesses)))
		revCounts = append(revCounts, int64(len(t.Reviews)))
		reqFlat = append(reqFlat, t.RequiredWitnesses...)
		for _, rv := range t.Reviews {
			revFlat = append(revFlat, rv.Witness)
			revDissents = append(revDissents, rv.Dissent)
		}
		alreadySeen = append(alreadySeen, seen[tn])
	}
	if err := flush(); err != nil {
		return nil, err
	}
	return accepted, nil
}
