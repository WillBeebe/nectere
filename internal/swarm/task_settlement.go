package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/provenance"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (ls *liveSwarm) projectHandoff(h nex.TaskHandoffV3, taskID, resultHash string) {
	if provenance.Project(ls.dir, h, taskID, resultHash, time.Now()) {
		indexOutcomeHandoff(ls.swarmID, h, resultHash, false)
	}
}

func shouldAttestDeferredAccordOnResolve(outcome string, autoReclaim bool, disposition string) bool {
	if isSurgeryResolveOutcome(outcome) {
		return false
	}
	return outcome != "reject" || (!autoReclaim && (disposition == "renegotiate" || disposition == "refuse"))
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
	Resolved      []*TaskRecord `json:"resolved"`
	UnlockedTasks []string      `json:"unlocked_tasks,omitempty"`
	Errors        []string      `json:"errors,omitempty"`
}

func (m *Manager) resolveTaskLocked(ls *liveSwarm, caller string, req ResolveTaskRequest, deferUnlock, deferBoard, deferPersist bool, inheritedOpTok uint64) (cp *TaskRecord, unlocked []string, wakes []wakeRequest, affectedSwarms []string, err error) {
	taskName := sanitizeName(req.TaskName)
	outcome := strings.ToLower(strings.TrimSpace(req.Outcome))

	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok {
		return nil, nil, nil, nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	// DAG surgery outcomes (skip, supersede, cancel) operate cleanly on unclaimed, waiting,
	// held, reported, or active tasks and therefore run BEFORE rec.Lease==nil guards.
	switch outcome {
	case "skip", "supersede":
		cp, w, aff, sErr := m.skipTaskLocked(ls, caller, SkipTaskRequest{
			SwarmID:      ls.aggregate.SwarmID(),
			CallerConvID: req.CallerConvID,
			TaskName:     taskName,
			SupersededBy: req.SupersededBy,
			Reason:       req.Reason,
			Cascade:      req.Cascade,
		}, outcome == "supersede", deferPersist)
		return cp, nil, w, aff, sErr
	case "cancel":
		cp, w, aff, cancelRemote, staleSeq, staleMembers, cErr := m.cancelTaskLocked(ls, caller, CancelTaskRequest{
			SwarmID:      ls.aggregate.SwarmID(),
			CallerConvID: req.CallerConvID,
			TaskName:     taskName,
			Reason:       req.Reason,
			Cascade:      req.Cascade,
		}, deferPersist)
		if cErr == nil {
			ls.queueSurgeryCancelEffectsLocked(ls.aggregate.SwarmID(), cancelRemote, staleSeq, staleMembers)
		}
		return cp, nil, w, aff, cErr
	}
	if rec.Lease == nil || rec.ProtocolID == "" {
		return nil, nil, nil, nil, fmt.Errorf("task %q has no active lease to resolve", taskName)
	}
	if outcome != "incomplete" {
		if outcome != "accept" && outcome != "reject" && outcome != "breach" {
			return nil, nil, nil, nil, fmt.Errorf("invalid resolve outcome %q (want accept, reject, breach, or incomplete)", req.Outcome)
		}
		if rec.ReportHash == "" {
			return nil, nil, nil, nil, fmt.Errorf("task %q has no StageReport yet (use outcome=incomplete to close without a report)", taskName)
		}
	}

	reqDisp := strings.ToLower(strings.TrimSpace(req.Disposition))
	if reqDisp != "" {
		switch reqDisp {
		case "continue", "retry", "renegotiate", "refuse":
		default:
			return nil, nil, nil, nil, fmt.Errorf("invalid resolve disposition %q (want continue, retry, renegotiate, or refuse)", req.Disposition)
		}
	}
	var successorSpecsCopy []string
	if len(req.SuccessorSpecs) > 0 {
		if len(req.SuccessorSpecs) > maxReturnSuccessorSpecs {
			return nil, nil, nil, nil, fmt.Errorf("successor_specs supports at most %d entries (got %d)", maxReturnSuccessorSpecs, len(req.SuccessorSpecs))
		}
		seenSucc := make(map[string]bool, len(req.SuccessorSpecs))
		successorSpecsCopy = make([]string, 0, len(req.SuccessorSpecs))
		for _, rawH := range req.SuccessorSpecs {
			h := strings.ToLower(strings.TrimSpace(rawH))
			if !isHex64(h) {
				return nil, nil, nil, nil, fmt.Errorf("invalid successor_specs hash %q (want 64-char lowercase hex SHA-256)", rawH)
			}
			if seenSucc[h] {
				return nil, nil, nil, nil, fmt.Errorf("duplicate successor_specs hash %q", h)
			}
			seenSucc[h] = true
			successorSpecsCopy = append(successorSpecsCopy, h)
		}
	}
	if outcome == "incomplete" && (reqDisp != "" || len(successorSpecsCopy) > 0) {
		return nil, nil, nil, nil, errors.New("disposition and successor_specs require outcome accept, reject, or breach (not incomplete)")
	}
	effectiveDisposition := reqDisp
	if effectiveDisposition == "" && outcome != "incomplete" {
		switch {
		case outcome == "accept":
			effectiveDisposition = "continue"
		case rec.ReportOutcome == nex.WorkSpecDefect && !req.AutoReclaim:
			effectiveDisposition = "renegotiate"
		default:
			effectiveDisposition = "retry"
		}
	}
	if req.AutoReclaim && (effectiveDisposition == "renegotiate" || effectiveDisposition == "refuse") {
		return nil, nil, nil, nil, fmt.Errorf("auto_reclaim=true cannot be combined with disposition=%q", effectiveDisposition)
	}
	// Deterministic infra failed_safely reports may skip waking witnesses entirely (see
	// ReportWork). Nexum cannot resolve such an attempt as "reject" without every required
	// witness review, so a coordinator retry closes it as incomplete and reclaims gen+1.
	infraIncompleteReclaim := outcome == "reject" && req.AutoReclaim && infraFailureAwaitingWitnesses(rec)
	if outcome == "accept" && rec.ReviewSlotState != nil && rec.ReviewSlotState.SafetyHold {
		return nil, nil, nil, nil, fmt.Errorf("task %q blocked by safety hold: %s", taskName, nonEmpty(rec.ReviewSlotState.SafetyHoldReason, rec.HoldReason))
	}
	if outcome == "reject" && !infraIncompleteReclaim && len(rec.RequiredWitnesses) > 0 && len(rec.Reviews) == 0 {
		return nil, nil, nil, nil, fmt.Errorf("task %q requires witness review before %q settlement", taskName, outcome)
	}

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
		autoReclaimAssignee = normalizeMemberName(req.ReassignTo)
		if autoReclaimAssignee == "" {
			autoReclaimAssignee = priorAssignee
		}
		if m.reworkAssigneeUnavailableLocked(ls, rec, autoReclaimAssignee) {
			if req.AutoSettled || !explicitReassign {
				if idle := m.findIdleReworkWorkerLocked(ls, rec, autoReclaimAssignee); idle != nil {
					autoReclaimAssignee = idle.Name
				} else {
					deferRework = true
				}
			} else {
				deferRework = true
			}
		}
		if !deferRework {
			am, exists := ls.aggregate.LookupMember(autoReclaimAssignee)
			if !exists {
				return nil, nil, nil, nil, fmt.Errorf("auto_reclaim assignee @%s not found", autoReclaimAssignee)
			}
			if am.State == MemberStateKilled {
				return nil, nil, nil, nil, fmt.Errorf("auto_reclaim assignee @%s is killed", autoReclaimAssignee)
			}
			if _, _, hasID, idErr := ls.vault.Identity(autoReclaimAssignee); idErr != nil || !hasID {
				return nil, nil, nil, nil, fmt.Errorf("auto_reclaim assignee @%s identity missing", autoReclaimAssignee)
			}
			wits, wOK, wErr := m.selectIndependentReworkWitnessesWithErrLocked(ls, rec, autoReclaimAssignee)
			if !wOK {
				if wErr != nil {
					return nil, nil, nil, nil, fmt.Errorf("auto_reclaim blocked for assignee @%s: %w", autoReclaimAssignee, wErr)
				}
				return nil, nil, nil, nil, fmt.Errorf("auto_reclaim cannot satisfy Nexum witness independence for assignee @%s", autoReclaimAssignee)
			}
			autoReclaimWitnesses = wits
		}
	}

	// Snapshot inputs for pure Nexum/Artifact I/O outside ls.mu.
	protoID := rec.ProtocolID
	scope := rec.Scope
	taskID := rec.TaskID
	leaseCopy := *cloneNexTaskLease(rec.Lease)
	resolveActorPub, resolveGrantID, resolverName := coordPub, "owner", RoleCoordinator
	if hasSubleaseOrDelegationLineage(ls.aggregate.Metadata(), leaseCopy.ParentLease != nil) {
		dPub, dOK, dErr := ls.vault.PublicKey(subleaseDeciderVaultKey)
		if dErr != nil || !dOK {
			return nil, nil, nil, nil, errors.New("sublease decider identity missing")
		}
		resolveActorPub, resolveGrantID, resolverName = dPub, "decider", subleaseDeciderVaultKey
	}
	reportHash := rec.ReportHash
	attemptH := rec.AttemptHeight
	returnByH := rec.ReturnByHeight
	outputsCopy := slices.Clone(rec.Outputs)
	failOutputsCopy := slices.Clone(rec.FailureOutputs)
	artifactsCopy := make(map[string]nex.ArtifactRef, len(rec.Artifacts))
	for k, v := range rec.Artifacts {
		artifactsCopy[k] = v
	}
	primaryDigestSnap, _, _ := primaryTaskArtifact(rec)
	artsStore := ls.artifacts
	vault := ls.vault
	resolveInput := lifecycle.ResolveCommit{
		TaskName: taskName, TaskID: taskID, ProtocolID: protoID, Scope: scope,
		Expected: lifecycle.VersionOf(rec), Lease: leaseCopy,
		CoordinatorID: coordPub.ID(), WorkerID: workerPub.ID(), ResolverID: resolveActorPub.ID(), ResolverGrant: resolveGrantID,
		Outcome: outcome, Disposition: effectiveDisposition, Reason: req.Reason, PartialNote: req.PartialNote,
		PrimaryDigest: primaryDigestSnap, ReportHash: reportHash, AttemptHeight: attemptH, ReturnByHeight: returnByH,
		Outputs: outputsCopy, FailureOutputs: failOutputsCopy, SuccessorSpecs: slices.Clone(successorSpecsCopy), Artifacts: artifactsCopy,
		CloseIncomplete: infraIncompleteReclaim,
	}

	// Keep the operation reservation, but release the aggregate lock for file
	// verification. A failed check must never start a settlement journal.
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
			AutoReclaim: req.AutoReclaim, ReclaimAssignee: autoReclaimAssignee, ReclaimWitnesses: slices.Clone(autoReclaimWitnesses)}
		var artifactRefs []nex.ArtifactRef
		for _, ref := range resolveInput.Artifacts {
			artifactRefs = append(artifactRefs, ref)
		}
		if err := artsStore.SyncArtifacts(artifactRefs); err != nil {
			return nil, nil, nil, nil, err
		}
		var journalErr error
		settlementJournal, journalErr = m.beginTaskJournalLocked(ls, settlementOperationKind, caller, taskName, resolveInput.Expected, settlementIntent)
		if journalErr != nil {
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
	observation := guideObservation(rec, outcome)
	var slotRecSnap *TaskRecord
	if rec.ReviewSlotState != nil {
		slotRecSnap = cloneTask(rec)
	}
	ls.mu.Unlock()

	var resolveReceipt lifecycle.ResolveReceipt
	var slotSettDig, slotSettArtDig string
	var ioErr error
	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		ioErr = fmt.Errorf("acquire swarm stores for resolve %q: %w", taskName, sErr)
	} else {
		adapter := commitment.ResolveAdapter{
			Observe:        ls.projectHandoff,
			Protocols:      stores.Protocols,
			Coordination:   stores.Coordination,
			Goals:          stores.Goals,
			Artifacts:      artsStore,
			Claims:         vault,
			MethodHash:     methodHash,
			ManifestClaims: resolveManifestClaims,
			Coordinator:    memberSigner{vault, RoleCoordinator},
			Worker:         memberSigner{vault, priorAssignee},
			Resolver:       memberSigner{vault, resolverName},
		}
		if settlementJournal != nil {
			adapter.Artifacts = durableSettlementArtifacts{artsStore}
		}
		if stores.ShardedGoals != nil {
			adapter.Complete = WrapShardedGoalStore(stores.ShardedGoals, "swarm")
		}
		// Build, sign, self-verify, and persist ReviewSlotSettlement BEFORE calling
		// adapter.CommitResolve so any settlement-build, verification, or artifact-write
		// failure aborts cleanly BEFORE irreversibly finalizing TaskAccepted in Nexum's
		// protocol/coordination stores!
		if slotRecSnap != nil && slotRecSnap.ReviewSlotState != nil && outcome != "incomplete" && !infraIncompleteReclaim {
			expectedTaskOut := nex.TaskAccepted
			if outcome != "accept" {
				expectedTaskOut = nex.TaskRejected
			}
			expectedFinH := resolveInput.AttemptHeight
			if expectedFinH >= resolveInput.ReturnByHeight && resolveInput.ReturnByHeight > 1 {
				expectedFinH = resolveInput.ReturnByHeight - 1
			}
			var settErr error
			slotSettDig, slotSettArtDig, settErr = buildAndPersistReviewSlotSettlement(
				ls, stores, adapter.Artifacts, slotRecSnap, expectedTaskOut, expectedFinH, outcome, effectiveDisposition, req.Reason,
			)
			if settErr != nil && outcome == "accept" {
				ioErr = settErr
			}
		}
		if ioErr == nil {
			resolveReceipt, ioErr = adapter.CommitResolve(resolveInput)
		}
		releaseStores()
		if ioErr == nil {
			ls.recordGuideOutcome(observation, resolveReceipt.FinalHead)
		}
	}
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

	// Capture witness dissent summaries before potential AutoReclaim clears rec.Reviews.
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
	if slotSettDig != "" && rec.ReviewSlotState != nil {
		nextSlotState := model.CloneReviewSlotTaskState(rec.ReviewSlotState)
		nextSlotState.SettlementDigest = slotSettDig
		nextSlotState.SettlementArtifactDig = slotSettArtDig
		if nextRec, sErr := ls.aggregate.SetTaskReviewSlotState(taskName, nextSlotState, nextSlotState.SubjectDigest, slotSettDig); sErr == nil {
			rec = nextRec
		}
	}
	m.recordReviewPortSettledLocked(ls, rec, outcome, now)

	if outcome != "incomplete" && finalizeH >= ls.aggregate.Height() {
		ls.aggregate.AdvanceCommitmentHeight(finalizeH + 1)
	}
	ls.aggregate.ResolveTaskAttention(taskName)
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	if ls.treeTracker != nil {
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, now)

		if ls.aggregate.Lineage() != nil && ls.aggregate.Lineage().VerifierPoolSwarmID != "" {
			poolID := ls.aggregate.Lineage().VerifierPoolSwarmID
			for _, wn := range rec.RequiredWitnesses {
				if !slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == wn }) {
					ls.treeTracker.AdjustPoolVerifierInFlight(poolID, wn, -1)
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
		msg := fmt.Sprintf("Finalized task %q -> %s (handoff verified offline)", taskName, strings.ToUpper(string(result.Outcome)))
		if effectiveDisposition != "" && effectiveDisposition != "continue" && effectiveDisposition != "retry" {
			msg += fmt.Sprintf(" [disposition=%s]", effectiveDisposition)
		}
		if len(successorSpecsCopy) > 0 {
			msg += fmt.Sprintf(" [successor_specs=%d]", len(successorSpecsCopy))
		}
		if len(unlocked) > 0 {
			msg += fmt.Sprintf("; unlocked downstream task(s): %s", strings.Join(unlocked, ", "))
		}
		if outcome == "reject" && !req.AutoReclaim && effectiveDisposition != "renegotiate" && effectiveDisposition != "refuse" {
			msg += " (call nex_task_claim or resolve with auto_reclaim=true to issue gen+1)"
		}
		meta := map[string]string{
			"outcome":     string(result.Outcome),
			"result_hash": shortStr(rec.ResultHash, 16),
			"channel":     "task:" + taskName,
		}
		if effectiveDisposition != "" {
			meta["disposition"] = effectiveDisposition
		}
		if len(successorSpecsCopy) > 0 {
			meta["successor_specs"] = strings.Join(successorSpecsCopy, ",")
		}
		if req.AutoSettled {
			meta["auto_settled"] = "true"
		}
		if req.isInfraRetry {
			meta["infra_retry"] = "true"
		}
		if infraIncompleteReclaim {
			meta["infra_incomplete_reclaim"] = "true"
			msg += " (infra failure closed as incomplete without witness review; retrying gen+1)"
		}
		if req.reworkExhausted {
			meta["rework_exhausted"] = "true"
		}
		if settlementJournal != nil {
			meta["operation_id"] = settlementJournal.record.OperationID
		}
		_, settlementBoardErr = m.appendBoardLocked(ls, BoardEntry{
			Kind:        BoardKindCommitment,
			Action:      "task_finalized",
			Author:      caller,
			Mentions:    []string{priorAssignee},
			TaskName:    taskName,
			Channel:     "task:" + taskName,
			Text:        msg,
			ReceiptHash: finalHead,
			Digest:      primaryDigest,
			Head:        finalHead,
			Meta:        delivery.meta(meta),
		})
	}

	if settlementJournal != nil {
		// Persist the requested successor separately from the terminal receipt.
		// A restart queues this intent through the existing journaled claim path.
		var intentErr error
		rec, intentErr = ls.aggregate.RecordReclaimIntent(taskName, lifecycle.VersionOf(rec), opTok, settlementPendingReclaim(settlementIntent, now))
		if intentErr != nil {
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

	// AutoReclaim on reject: atomically drop own review_pin first and either claim gen+1
	// immediately, reroute to an idle pool worker / defer to ready queue (preventing dual active
	// leases on one worker), OR park cleanly in TaskStatusWaitingPaths with PendingReclaim (Option C3)!
	if outcome == "reject" && req.AutoReclaim {
		reclaimReason := fmt.Sprintf("task %q rejected (gen %d) and re-leased as gen %d: %s",
			taskName, rec.Generation, rec.Generation+1, nonEmpty(req.Reason, "revise per witness feedback"))
		if len(dissentNotes) > 0 {
			reclaimReason += " | Dissent: " + strings.Join(dissentNotes, "; ")
		}

		// Re-check dual-active-lease invariant after re-acquiring ls.mu.Lock().
		if !deferRework && m.reworkAssigneeUnavailableLocked(ls, rec, autoReclaimAssignee) {
			if req.AutoSettled || strings.TrimSpace(req.ReassignTo) == "" {
				if idle := m.findIdleReworkWorkerLocked(ls, rec, autoReclaimAssignee); idle != nil {
					if wits, wOK := m.selectIndependentReworkWitnessesLocked(ls, rec, idle.Name); wOK {
						autoReclaimAssignee = idle.Name
						autoReclaimWitnesses = wits
					} else {
						deferRework = true
					}
				} else {
					deferRework = true
				}
			} else {
				deferRework = true
			}
		}
		if deferRework {
			affectedSwarms = append(affectedSwarms, m.deferRejectedTaskReadyLocked(ls, rec, caller, reclaimReason, now, opTok)...)
			if req.finalTopRungReheat {
				if marked, mErr := ls.aggregate.MarkTaskFinalReheatGranted(taskName, lifecycle.VersionOf(rec), opTok); mErr == nil && marked != nil {
					rec = marked
					ls.dirtySet.MarkTask(taskName)
				}
			}
			ls.aggregate.Touch(now)
			if !deferPersist {
				m.scheduleDirtyFlushLocked(ls)
			}
			return rec, unlocked, wakes, affectedSwarms, nil
		}

		am := ls.aggregate.Member(autoReclaimAssignee)
		var (
			finalReheatApplied bool
			finalReheatFrom    string
			finalReheatTo      string
		)
		// Mesh Bugs #3, #7, #9:
		//  - Always pin AnnealBlockedGen >= rec.Generation+1 on the member ACTUALLY receiving the gen+1 lease
		//    so thermostat annealing never downgrades a gen>=2 rework worker (even when AutoEscalate=false).
		//  - Only escalate/re-heat the member actually receiving the gen+1 lease (never re-heat priorAssignee
		//    if they already moved on to another task).
		//  - Never auto-escalate trivial/read_only micro-shard-scout workers on spec_defect / missing-file dissent.
		if am != nil {
			nextGen := rec.Generation + 1
			if (!req.isInfraRetry || req.finalTopRungReheat || rec.CodeReworkCount > 0) && am.AnnealBlockedGen < nextGen {
				if next, err := ls.aggregate.SetAnnealBlock(lifecycle.ObserveEnrollment(am), nextGen); err == nil {
					*am = *next
				}
				ls.dirtySet.MarkMember(autoReclaimAssignee)
			}
			if req.isInfraRetry {
				if m.maybeCascadeRemoteWorkerForDispatchLocked(ls, am, taskName) {
					if cur := ls.aggregate.Member(autoReclaimAssignee); cur != nil {
						am = cur
					}
					reclaimReason += fmt.Sprintf(" [quota-cascaded @%s -> %s]", autoReclaimAssignee, am.ModelLabel)
				}
			}
			if req.autoEscalateOnRework && (!req.isInfraRetry || req.finalTopRungReheat) {
				skipScoutSpecDefect := isSpecDefectOrMissingFileDissent(rec, req.dissentAssessment) &&
					isTrivialReadOnlyScoutMemberOrTask(am, rec)
				if !skipScoutSpecDefect {
					escReason := fmt.Sprintf("blocking witness dissent on %q (gen %d->%d)", taskName, rec.Generation, nextGen)
					if req.finalTopRungReheat {
						escReason = fmt.Sprintf("final rework-exhausted top-rung re-heat on %q (gen %d->%d)", taskName, rec.Generation, nextGen)
					}
					isFirstCodeRework := rec.CodeReworkCount <= 1 && int(rec.Generation)-rec.InfraRetryCount <= 1
					jumpToCeiling := req.finalTopRungReheat || (isFirstCodeRework && shouldJumpToCeilingOnDissentLocked(ls, rec))
					if req.finalTopRungReheat || autoReclaimAssignee == priorAssignee || am.AnnealStep > 0 || jumpToCeiling {
						finalReheatFrom = nonEmpty(am.ModelLabel, nonEmpty(am.ModelRequested, "default"))
						if newLabel, escalated := m.escalateMemberForTaskWithOptionsLocked(ls, autoReclaimAssignee, escReason, rec, jumpToCeiling, req.liveCodexModels); escalated {
							if cur := ls.aggregate.Member(autoReclaimAssignee); cur != nil && cur.AnnealBlockedGen < nextGen {
								if next, err := ls.aggregate.SetAnnealBlock(lifecycle.ObserveEnrollment(cur), nextGen); err == nil {
									*cur = *next
								}
							}
							am = ls.aggregate.Member(autoReclaimAssignee)
							tag := "re-heated"
							if req.finalTopRungReheat {
								tag = "final-reheat"
								finalReheatApplied = true
								finalReheatTo = newLabel
							} else if autoReclaimAssignee == priorAssignee || (jumpToCeiling && am != nil && am.AnnealStep == 0) {
								tag = "auto-escalated"
							}
							reclaimReason += fmt.Sprintf(" [%s @%s -> %s]", tag, autoReclaimAssignee, newLabel)
							ls.dirtySet.MarkMember(autoReclaimAssignee)
						}
					}
				}
			}
		}
		leaseHeld := false
		if !memberBypassesLocalPathIndex(am) && m != nil && m.pathIndex != nil && (len(rec.OwnedPaths) > 0 || len(rec.ReadPaths) > 0) {
			acquired, conflict, aff, pErr := m.pathIndex.ReclaimOrQueueWrite(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(rec, autoReclaimAssignee))
			affectedSwarms = append(affectedSwarms, aff...)
			m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
			if pErr != nil {
				return nil, unlocked, wakes, affectedSwarms, fmt.Errorf("resolved %q as reject, but auto_reclaim path validation failed: %w", taskName, pErr)
			}
			if !acquired {
				// Park cleanly in TaskStatusWaitingPaths with writer preference (pendingWriters already registered).
				var queueErr error
				rec, queueErr = ls.aggregate.QueueTaskRework(taskName, lifecycle.VersionOf(rec), opTok, caller, autoReclaimAssignee, autoReclaimWitnesses, reclaimReason, now)
				if queueErr != nil {
					return nil, unlocked, wakes, affectedSwarms, queueErr
				}
				ls.aggregate.Touch(now)
				ls.dirtySet.MarkMeta()
				ls.dirtySet.MarkTask(taskName)
				conflictDesc := "active path lease"
				if conflict != nil {
					conflictDesc = fmt.Sprintf("%q held by @%s on %q", conflict.TaskName, conflict.Assignee, conflict.Path)
				}
				_, _ = m.appendBoardLocked(ls, BoardEntry{
					Kind:     BoardKindCommitment,
					Action:   "task_waiting_paths",
					Author:   caller,
					TaskName: taskName,
					Text:     fmt.Sprintf("Queued gen %d rework for %q (assignee=@%s) in waiting_paths pending %s", rec.Generation+1, taskName, autoReclaimAssignee, conflictDesc),
					Head:     finalHead,
					Meta: map[string]string{
						"assignee": autoReclaimAssignee,
						"status":   TaskStatusWaitingPaths,
					},
				})
				if req.finalTopRungReheat {
					rec = m.recordFinalTopRungReheatLocked(ls, rec, caller, autoReclaimAssignee, finalReheatFrom, finalReheatTo, finalHead, finalReheatApplied, req.isInfraRetry, opTok)
				}
				if !deferPersist {
					m.scheduleDirtyFlushLocked(ls)
				}
				return rec, unlocked, wakes, affectedSwarms, nil
			}
			leaseHeld = true
		} else if m != nil && m.pathIndex != nil {
			affectedSwarms = append(affectedSwarms, m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), taskName)...)
			m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
		}

		// Guided assignments retain their pins even if the new claim fails.
		// Legacy claims can replace the previous generation's reviewers.
		var prepareErr error
		rec, prepareErr = ls.aggregate.PrepareTaskReclaim(taskName, lifecycle.VersionOf(rec), opTok, guidedReviewEnabledForSwarm(ls))
		if prepareErr != nil {
			return nil, unlocked, wakes, affectedSwarms, prepareErr
		}
		reclaimed, wk, claimErr := m.claimTaskLocked(ls, caller, ClaimTaskRequest{
			SwarmID:   ls.aggregate.SwarmID(),
			TaskName:  taskName,
			Assignee:  autoReclaimAssignee,
			Witnesses: autoReclaimWitnesses,
		}, deferPersist, reclaimReason, opTok, leaseHeld)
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
		ls.aggregate.Touch(now)
		if !deferPersist {
			m.scheduleDirtyFlushLocked(ls)
		}
		return reclaimed, unlocked, wakes, affectedSwarms, nil
	} else {
		var clearErr error
		rec, clearErr = ls.aggregate.RecordReclaimIntent(taskName, lifecycle.VersionOf(rec), opTok, nil)
		if clearErr != nil {
			return nil, unlocked, wakes, affectedSwarms, clearErr
		}
		if m != nil && m.pathIndex != nil {
			affectedSwarms = append(affectedSwarms, m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), taskName)...)
			m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
		}
		if outcome == "reject" && req.WakeAssignee && priorAssignee != "" {
			if am := ls.aggregate.Member(priorAssignee); am != nil && am.State != MemberStateKilled && am.ConversationID != "" {
				wakes = append(wakes, wakeRequest{
					swarmID:    ls.aggregate.SwarmID(),
					memberName: priorAssignee,
					convID:     am.ConversationID,
					modelEnum:  am.ModelEnum,
					seq:        ls.aggregate.BoardSeq(),
					reason:     fmt.Sprintf("task %q rejected: %s", taskName, nonEmpty(req.Reason, "awaiting re-lease")),
					commitment: true,
				})
			}
		}
	}

	// Auto-attest any open Accord with a deferred EvidenceSlot referencing this finalized task,
	// prune completed task:<name> / witness:<name> subscriptions, and clear split calibration.
	if outcome != "reject" || (!req.AutoReclaim && (effectiveDisposition == "renegotiate" || effectiveDisposition == "refuse")) {
		var clearErr error
		rec, clearErr = ls.aggregate.ClearTaskCalibration(taskName, lifecycle.VersionOf(rec), opTok)
		if clearErr != nil {
			return nil, unlocked, wakes, affectedSwarms, clearErr
		}
		ls.pruneTaskSubscriptionsLocked(taskName)
	}

	// Drain any same-swarm waiting_paths reclaims first (writer preference); auto-dispatch
	// of unlocked tasks runs off-lock in runPostSettlementAutoDispatch after releasing ls.mu.
	if !deferUnlock && (outcome == "accept" || outcome == "incomplete" || outcome == "breach") {
		wakes = append(wakes, m.drainWaitingPathsLocked(ls, deferPersist)...)
	}

	ls.aggregate.Touch(now)
	if !deferPersist {
		m.scheduleDirtyFlushLocked(ls)
	}
	return rec, unlocked, wakes, affectedSwarms, nil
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
			Kind:     BoardKindSystem,
			Action:   "rework_final_reheat",
			Author:   nonEmpty(caller, RoleCoordinator),
			TaskName: rec.Name,
			Channel:  "task:" + rec.Name,
			Text: fmt.Sprintf("Granted single final top-rung re-heat for %q (gen=%d, assignee=@%s, %s -> %s) upon %s exhaustion",
				rec.Name, rec.Generation, assignee, fromModel, toModel, budgetKind),
			Head: head,
			Meta: map[string]string{
				"assignee":     assignee,
				"from_model":   fromModel,
				"to_model":     toModel,
				"generation":   fmt.Sprintf("%d", rec.Generation),
				"budget_kind":  budgetKind,
				"auto_settled": "true",
				"channel":      "task:" + rec.Name,
			},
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
		// Rework must satisfy the same named reviewers and quorum as a claim.
		// Never retry with a partial set of the surviving pinned witnesses.
		selected, err := m.selectWitnessesWithPolicyLocked(ls, rec, assignee, ClaimTaskRequest{})
		if err != nil {
			return nil, false, err
		}
		if len(selected) == 0 {
			return nil, false, nil
		}
		wits = selected
	} else if rec != nil {
		for _, wn := range rec.RequiredWitnesses {
			if wn == assignee {
				continue
			}
			wm := ls.aggregate.Member(wn)
			if wm == nil || wm.State == MemberStateKilled || wm.Role == RolePlanner || IsAttenuatedSubRole(wm.Role) {
				continue
			}
			if !ls.isCrossTreeWitnessDisjointLocked(wn, wm.PublicID, wm.ConversationID, am) {
				continue
			}
			wits = append(wits, wn)
		}
	}
	if len(wits) == 0 {
		wits = m.selectWitnessesLocked(ls, &TaskRecord{}, assignee, ClaimTaskRequest{})
	}
	if len(wits) == 0 || slices.Contains(wits, assignee) {
		return nil, false, nil
	}
	for _, wn := range wits {
		if ls.depth > 0 && wn == RoleCoordinator {
			return nil, false, nil
		}
		wm := ls.aggregate.Member(wn)
		if wm == nil || wm.State == MemberStateKilled || wm.Role == RolePlanner || IsAttenuatedSubRole(wm.Role) {
			return nil, false, nil
		}
		if !ls.isCrossTreeWitnessDisjointLocked(wn, wm.PublicID, wm.ConversationID, am) {
			return nil, false, nil
		}
	}
	return wits, true, nil
}

func (m *Manager) findIdleReworkWorkerLocked(ls *liveSwarm, rec *TaskRecord, excludeMember string) *MemberRecord {
	return m.bestIdleReworkWorkerLocked(ls, rec, excludeMember, func(name string) bool {
		if _, _, hasID, err := ls.vault.Identity(name); err != nil || !hasID {
			return false
		}
		_, ok := m.selectIndependentReworkWitnessesLocked(ls, rec, name)
		return ok
	})
}

func (m *Manager) deferRejectedTaskReadyLocked(ls *liveSwarm, rec *TaskRecord, caller, reason string, now time.Time, token uint64) []string {
	var affected []string
	if ls == nil || !ls.aggregate.Hydrated() || rec == nil {
		return nil
	}
	if m != nil && m.pathIndex != nil {
		affected = append(affected, m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), rec.Name)...)
		m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
	}
	updated, updateErr := ls.aggregate.DeferTaskRework(rec.Name, lifecycle.VersionOf(rec), token, reason, now, guidedReviewEnabledForSwarm(ls))
	if updateErr != nil {
		return affected
	}
	*rec = *updated // detached caller view
	if ls.aggregate.AutoDispatch() && m != nil && m.pathIndex != nil && (len(rec.OwnedPaths) > 0 || len(rec.ReadPaths) > 0) {
		m.pathIndex.RegisterWaitingTask(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(rec, ""))
	}
	deferReason := "avoided stacking dual active lease"
	if m.hasObligationsLocked(ls) {
		deferReason = "no eligible worker for immediate rework"
	}
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "task_rework_deferred",
		Author:   nonEmpty(caller, RoleCoordinator),
		TaskName: rec.Name,
		Channel:  "task:" + rec.Name,
		Text:     fmt.Sprintf("Deferred gen %d rework for %q to ready queue (%s): %s", rec.Generation+1, rec.Name, deferReason, truncateText(reason, 220)),
		Head:     rec.ProtocolHead,
		Meta: map[string]string{
			"status":     TaskStatusUnclaimed,
			"generation": fmt.Sprintf("%d", rec.Generation+1),
		},
	})
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(rec.Name)
	return affected
}

func (ls *liveSwarm) allTasksTerminalLocked() bool {
	return allTasksTerminalWithSurgeryLocked(ls)
}

// hasOpenAccordsLocked reports whether any Accord in ls is still in AccordPhaseOpen.
func (ls *liveSwarm) hasOpenAccordsLocked() bool {
	if ls == nil || !ls.aggregate.Hydrated() {
		return false
	}
	return ls.aggregate.Accords().HasOpen()
}

// ResolveTask executes ProtocolVersionV3 resolve+return via ProtocolV3Store.Finalize,
// CoordinationStore.Finalize, ExportHandoffV3 (verified), optional AutoReclaim on reject,
// DAG surgery (skip|supersede|cancel), and anchors any downstream tasks.
func (m *Manager) ResolveTask(req ResolveTaskRequest) (*TaskRecord, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	ls.mu.Lock()
	if caller != RoleCoordinator && (!isSurgeryResolveOutcome(req.Outcome) || !canPerformDagSurgery(ls.aggregate.Member(caller))) {
		ls.mu.Unlock()
		return nil, errors.New("only @coordinator may resolve or close tasks")
	}
	var cancelRemotes []RemoteTaskCancelRequest
	var priorStatus string
	if existing := ls.aggregate.Task(strings.TrimSpace(req.TaskName)); existing != nil {
		priorStatus = existing.Status
		reason := "coordinator_resolve_" + strings.ToLower(strings.TrimSpace(req.Outcome))
		if existing.Status == TaskStatusActive && existing.Assignee != "" {
			if am := ls.aggregate.Member(existing.Assignee); am != nil && am.Transport == TransportComlink && am.ComlinkPeer != "" {
				cancelRemotes = append(cancelRemotes, RemoteTaskCancelRequest{
					SwarmID:    ls.aggregate.SwarmID(),
					Peer:       am.ComlinkPeer,
					MemberName: am.Name,
					TaskName:   existing.Name,
					Generation: existing.Generation,
					ConvID:     am.ConversationID,
					Reason:     reason,
				})
			}
		} else if existing.Status == TaskStatusReported {
			for _, wName := range existing.RequiredWitnesses {
				if slices.ContainsFunc(existing.Reviews, func(r ReviewRecord) bool { return r.Witness == wName }) {
					continue
				}
				if wm := ls.aggregate.Member(wName); wm != nil && wm.Transport == TransportComlink && wm.ComlinkPeer != "" {
					cancelRemotes = append(cancelRemotes, RemoteTaskCancelRequest{
						SwarmID:    ls.aggregate.SwarmID(),
						Peer:       wm.ComlinkPeer,
						MemberName: wm.Name,
						TaskName:   existing.Name,
						Generation: existing.Generation,
						ConvID:     wm.ConversationID,
						Reason:     reason,
					})
				}
			}
		}
	}
	cp, _, wakes, affectedSwarms, err := m.resolveTaskLocked(ls, caller, req, false, false, false, 0)
	shouldPostDispatch := err == nil && ls.aggregate.AutoDispatch() && cp != nil && (cp.Status == TaskStatusAccepted || cp.Status == TaskStatusIncomplete || cp.Status == TaskStatusUnclaimed || cp.Status == TaskStatusSkipped || cp.Status == TaskStatusSuperseded || cp.Status == TaskStatusCancelled)
	eff := ls.takePostUnlockEffectsLocked()
	var acceptedTask, acceptedAssignee string
	if err == nil && cp != nil && cp.Status == TaskStatusAccepted && priorStatus != TaskStatusAccepted {
		acceptedTask = cp.Name
		acceptedAssignee = cp.Assignee
	}
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if err == nil && cp != nil && shouldAttestDeferredAccordOnResolve(strings.ToLower(strings.TrimSpace(req.Outcome)), req.AutoReclaim, cp.ResolutionDisposition) {
		m.attestTaskEvidenceIfDeferred(ls, cp.Name)
	}
	if acceptedTask != "" {
		m.NotifyTaskReportedOrAccepted(ls.swarmID, acceptedTask)
		m.landAcceptedTaskCoWIfActive(context.Background(), ls.swarmID, acceptedTask, acceptedAssignee)
	}
	if err != nil {
		return nil, err
	}
	if len(cancelRemotes) > 0 && cp != nil && cp.Status != priorStatus {
		for _, cr := range cancelRemotes {
			go func(cr RemoteTaskCancelRequest) {
				cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cCancel()
				_ = m.cancelRemoteTask(cCtx, cr)
			}(cr)
		}
	}
	if shouldPostDispatch {
		m.runPostSettlementAutoDispatch(ls)
	}
	if len(affectedSwarms) > 0 {
		m.scheduleDrainWaitingPathsAndDispatch(affectedSwarms)
	}
	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	m.RecordMCPActivity(req.CallerConvID)
	m.onTurnLoopTaskResolved(ls.swarmID, cp, priorStatus)
	return cp, nil
}

// ResolveTasksBatch resolves multiple tasks (and/or all clean reviewed tasks when AcceptAllReviewed=true)
// with one batched downstream plan registration, one board card, and one state.json write.
func (m *Manager) ResolveTasksBatch(req ResolveTasksBatchRequest) (*ResolveBatchResult, error) {
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}

	ls.mu.Lock()
	if caller != RoleCoordinator {
		allSurgery := !req.AcceptAllReviewed && len(req.Tasks) > 0 && canPerformDagSurgery(ls.aggregate.Member(caller))
		for _, item := range req.Tasks {
			if !isSurgeryResolveOutcome(item.Outcome) {
				allSurgery = false
				break
			}
		}
		if !allSurgery {
			ls.mu.Unlock()
			return nil, errors.New("only @coordinator may resolve or close tasks")
		}
	}
	items := make([]ResolveTaskRequest, 0, len(req.Tasks))
	seen := make(map[string]bool, len(req.Tasks))
	for _, item := range req.Tasks {
		tn := sanitizeName(item.TaskName)
		if tn == "" || seen[tn] {
			continue
		}
		seen[tn] = true
		if item.Reason == "" {
			item.Reason = req.Reason
		}
		items = append(items, item)
	}
	if req.AcceptAllReviewed {
		for _, tn := range ls.aggregate.TaskOrder() {
			if seen[tn] {
				continue
			}
			t := ls.aggregate.Task(tn)
			if t == nil || t.Status != TaskStatusReviewed {
				continue
			}
			// Only auto-accept tasks where every required witness reviewed with no blocking dissent.
			hasBlockingDissent := false
			for _, rv := range t.Reviews {
				if rv.Dissent && isBlockingDissentPolicy(t.DissentPolicy) {
					hasBlockingDissent = true
					break
				}
			}
			if hasBlockingDissent {
				continue
			}
			allRev := true
			for _, rw := range t.RequiredWitnesses {
				if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == rw }) {
					allRev = false
					break
				}
			}
			if !allRev {
				continue
			}
			seen[tn] = true
			items = append(items, ResolveTaskRequest{
				TaskName: tn,
				Outcome:  "accept",
				Reason:   nonEmpty(req.Reason, "batch accepted after independent witness approval"),
			})
		}
	}
	if len(items) == 0 {
		ls.mu.Unlock()
		return &ResolveBatchResult{Resolved: []*TaskRecord{}}, nil
	}

	res := &ResolveBatchResult{Resolved: make([]*TaskRecord, 0, len(items))}
	var attestedTasks []string
	var wakes []wakeRequest
	var affectedSwarms []string
	single := len(items) == 1
	for _, item := range items {
		item.SwarmID, item.CallerConvID = ls.swarmID, req.CallerConvID
		cp, ul, wks, aff, rErr := m.resolveTaskLocked(ls, caller, item, !single, !single, true, 0)
		if rErr != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("%s: %v", item.TaskName, rErr))
			continue
		}
		res.Resolved = append(res.Resolved, cp)
		res.UnlockedTasks = append(res.UnlockedTasks, ul...)
		wakes = append(wakes, wks...)
		affectedSwarms = append(affectedSwarms, aff...)
		if cp != nil && shouldAttestDeferredAccordOnResolve(strings.ToLower(strings.TrimSpace(item.Outcome)), item.AutoReclaim, cp.ResolutionDisposition) {
			attestedTasks = append(attestedTasks, cp.Name)
		}
	}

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
			_, _ = m.appendBoardLocked(ls, BoardEntry{
				Kind:   BoardKindCommitment,
				Action: "tasks_batch_finalized",
				Author: caller,
				Text:   truncateText(msg, 400),
				Head:   ls.aggregate.NexumPlanHead(),
				Meta: map[string]string{
					"count":    fmt.Sprintf("%d", len(res.Resolved)),
					"unlocked": fmt.Sprintf("%d", len(res.UnlockedTasks)),
				},
			})
		}
		m.scheduleDirtyFlushLocked(ls)
	}
	shouldPostDispatch := len(res.Resolved) > 0 && ls.aggregate.AutoDispatch()
	eff := ls.takePostUnlockEffectsLocked()
	type acceptedLandingTarget struct {
		name     string
		assignee string
	}
	var acceptedTasks []acceptedLandingTarget
	for _, cp := range res.Resolved {
		if cp != nil && cp.Status == TaskStatusAccepted {
			acceptedTasks = append(acceptedTasks, acceptedLandingTarget{name: cp.Name, assignee: cp.Assignee})
		}
	}
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	for _, atName := range attestedTasks {
		m.attestTaskEvidenceIfDeferred(ls, atName)
	}
	for _, at := range acceptedTasks {
		m.NotifyTaskReportedOrAccepted(ls.swarmID, at.name)
		m.landAcceptedTaskCoWIfActive(context.Background(), ls.swarmID, at.name, at.assignee)
	}
	if shouldPostDispatch {
		m.runPostSettlementAutoDispatch(ls)
	}

	if len(affectedSwarms) > 0 {
		m.scheduleDrainWaitingPathsAndDispatch(affectedSwarms)
	}
	if len(res.Resolved) > 0 {
		m.scheduleActiveConvsSync()
	}
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	m.RecordMCPActivity(req.CallerConvID)
	m.onTurnLoopTasksResolvedBatch(ls.swarmID, res.Resolved)
	return res, nil
}

// infraFailureAwaitingWitnesses reports whether rec is a deterministic infra failed_safely
// attempt with required witnesses but no reviews (typically because ReportWork skipped
// the witness wake). Nexum requires every required witness review before "reject".
func infraFailureAwaitingWitnesses(rec *TaskRecord) bool {
	if rec == nil || len(rec.RequiredWitnesses) == 0 || len(rec.Reviews) > 0 || rec.ReportOutcome != nex.WorkFailedSafely {
		return false
	}
	return rec.WitnessWakeSkipped || reviewpolicy.IsInfraFailure(rec, nil)
}
