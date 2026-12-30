package swarm

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/reviewsettle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
	"github.com/WillBeebe/nexum/v3/nex"
)

type deferredPrecheckWakeExtra struct {
	ls        *liveSwarm
	taskCp    *TaskRecord
	remote    []*MemberRecord
	exec      []*MemberRecord
	rawBytes  []byte
	swarmID   string
	artDigest string
	artSlot   string
}

func (m *Manager) dispatchDeferredPrecheckExtras(extras []deferredPrecheckWakeExtra) {
	if m == nil || len(extras) == 0 {
		return
	}
	for _, ex := range extras {
		for _, w := range ex.exec {
			if deliverErr := m.deliverExecutableReview(context.Background(), ex.swarmID, w, ex.taskCp, ex.artSlot); deliverErr != nil {
				log.Printf("[swarm] executable deferred review %s/%s remains pending: %v", ex.swarmID, ex.taskCp.Name, deliverErr)
			}
		}
		if len(ex.remote) > 0 {
			m.dispatchRemoteReviewsAsync(ex.ls, ex.swarmID, ex.taskCp, ex.artDigest, ex.rawBytes, ex.remote)
		}
	}
}

// WitnessReviewRequest records an independent witness review on a reported task.
type WitnessReviewRequest struct {
	ExpectedReportHash  string                    `json:"expected_report_hash,omitempty"`
	SwarmID             string                    `json:"swarm_id"`
	CallerConvID        string                    `json:"caller_conv_id"`
	TaskName            string                    `json:"task_name"`
	Dissent             bool                      `json:"dissent"`
	Assessment          string                    `json:"assessment"`
	ChallengeAssessment string                    `json:"challenge_assessment,omitempty"`
	Attestation         *nex.ExecutionAttestation `json:"attestation,omitempty"`
	ProtocolVersion     int                       `json:"protocol_version,omitempty"`
	ReviewSeverity      nex.ReviewSeverity        `json:"review_severity,omitempty"` // advisory | minor | major | critical | blocking
	ReviewScore         float64                   `json:"review_score,omitempty"`
	ChallengeDigest     string                    `json:"challenge_digest,omitempty"`
}

// WitnessReviewBatchRequest submits multiple independent witness reviews in one call.
type WitnessReviewBatchRequest struct {
	SwarmID      string                 `json:"swarm_id"`
	CallerConvID string                 `json:"caller_conv_id"`
	Reviews      []WitnessReviewRequest `json:"reviews"`
}

// WitnessReviewBatchResult summarizes a batched WitnessReviewBatch call.
type WitnessReviewBatchResult struct {
	Reviewed []*TaskRecord `json:"reviewed"`
	Errors   []string      `json:"errors,omitempty"`
}

func (m *Manager) commitWitnessChallengeLocked(ls *liveSwarm, rec *TaskRecord, caller, taskName, challengeText, convID string, req WitnessReviewRequest, deferPersist bool) (*TaskRecord, error) {
	tok, owned, err := ls.acquireTaskOpLocked(taskName, 0)
	if err != nil {
		return nil, err
	}
	defer ls.releaseTaskOpLocked(taskName, tok, owned)
	delivery, err := ls.coordinateLocked(nil, localCommand{
		Op: "witness_review", From: caller, TaskID: rec.TaskID, Generation: rec.Generation,
		ProtocolID: rec.ProtocolID, ReportHash: rec.ReportHash, Request: req,
	}, convID, rec)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	if m != nil {
		now = m.nowForLineage().UTC()
	}
	next, err := ls.aggregate.CommitChallenge(taskName, lifecycle.VersionOf(rec), tok, caller, challengeText, maxWitnessChallengeExchangesPerGen, now)
	if err != nil {
		return nil, err
	}
	ls.aggregate.Touch(now)
	_, _ = ls.aggregate.TouchMember(lifecycle.ObserveEnrollment(ls.aggregate.Member(caller)), now)
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	ls.dirtySet.MarkMember(caller)
	m.emitBoardLocked(ls, BoardKindChat, "witness_challenged", caller, taskName, "", "witness:"+taskName, "", "", "",
		truncateText(fmt.Sprintf("Witness @%s challenge on split verdict for %q (gen %d): %s", caller, taskName, next.Generation, challengeText), maxReviewBoardTextLen),
		delivery.meta(map[string]string{"silent": "true", "channel": "witness:" + taskName, "challenge": "true"}))
	if !deferPersist {
		m.scheduleDirtyFlushLocked(ls)
	}
	return next, nil
}

func vaultPublicKey(kv *KeyVault, name string) (nex.Public, bool) {
	if kv == nil {
		return nex.Public{}, false
	}
	p, ok, err := kv.PublicKey(name)
	return p, err == nil && ok
}

func (m *Manager) witnessReviewLocked(ls *liveSwarm, caller string, req WitnessReviewRequest, deferPersist bool, extraOut *[]deferredPrecheckWakeExtra) (*TaskRecord, []wakeRequest, []string, []siblingWitnessCancel, reviewDecisionEvent, bool, error) {
	var emptyDec reviewDecisionEvent
	taskName := sanitizeName(req.TaskName)
	challengeText := strings.TrimSpace(req.ChallengeAssessment)
	rec, ok := ls.aggregate.LookupTask(taskName)
	member := ls.aggregate.Member(caller)
	execOK := !(member != nil && member.Transport == TransportExec && m.execProcesses.Load() != nil && (!m.executableWitness(member) || req.ExpectedReportHash == ""))
	var assignErr error
	if ok {
		assignErr = reviewpolicy.ValidateAssignment(rec, caller)
	}
	existingIdx := -1
	splitVerdict := false
	hasMetaHash := req.Attestation != nil && strings.TrimSpace(req.Attestation.MetadataHash) != ""
	var repHash string
	var lateSlotState bool
	var chCount int64
	if ok && rec != nil {
		repHash, lateSlotState, chCount = rec.ReportHash, rec.ReviewSlotState != nil, int64(rec.ChallengeCount)
		existingIdx = slices.IndexFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == caller })
		splitVerdict = slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent != req.Dissent })
	}
	pre, pErr := reviewsettle.TryAppEvalWitnessReviewPrecheck(
		hasMetaHash, ok, lateSlotState, assignErr == nil, execOK,
		req.ExpectedReportHash != "", req.ExpectedReportHash == repHash, existingIdx >= 0,
		strings.TrimSpace(req.Assessment) != "", challengeText != "", chCount, maxWitnessChallengeExchangesPerGen, splitVerdict,
	)
	if pErr != nil {
		return nil, nil, nil, nil, emptyDec, false, pErr
	}
	if pre.ErrCode != 0 {
		if pre.TryLateSlot {
			lateTok, lateOwned, lateOpErr := ls.acquireTaskOpLocked(taskName, 0)
			if lateOpErr != nil {
				return nil, nil, nil, nil, emptyDec, false, lateOpErr
			}
			updated, lateWakes, handled, lateErr := m.handleLateFencedSlotVerdictLocked(ls, rec, caller, req)
			ls.releaseTaskOpLocked(taskName, lateTok, lateOwned)
			if handled {
				return updated, lateWakes, nil, nil, emptyDec, false, lateErr
			}
		}
		return nil, nil, nil, nil, emptyDec, false, witnessReviewPrecheckErr(pre.ErrCode, req, rec, taskName, assignErr)
	}
	if pre.ChallengeOnly {
		chRec, chErr := m.commitWitnessChallengeLocked(ls, rec, caller, taskName, challengeText, req.CallerConvID, req, deferPersist)
		return chRec, nil, nil, nil, emptyDec, false, chErr
	}
	deliver := func() (localReceipt, error) {
		return ls.coordinateLocked(nil, localCommand{
			Op: "witness_review", From: caller, TaskID: rec.TaskID, Generation: rec.Generation,
			ProtocolID: rec.ProtocolID, ReportHash: rec.ReportHash, Request: req,
		}, req.CallerConvID, rec)
	}
	callerMem, assigneeMem := ls.aggregate.Member(caller), ls.aggregate.Member(rec.Assignee)
	var identityFacts reviewpolicy.IdentityFacts
	if callerMem != nil {
		identityFacts = reviewpolicy.IdentityFacts{
			Role: callerMem.Role, RestrictedRole: callerMem.Role == RolePlanner || IsAttenuatedSubRole(callerMem.Role),
			CrossTreeDisjoint: ls.isCrossTreeWitnessDisjointLocked(caller, callerMem.PublicID, callerMem.ConversationID, assigneeMem),
		}
	}
	if err := reviewpolicy.ValidateIdentity(taskName, caller, identityFacts); err != nil {
		return nil, nil, nil, nil, emptyDec, false, err
	}
	effProtoVer, normSeverity, policyErr := reviewpolicy.NormalizeGradedInput(reviewpolicy.GradedInput{
		RequestedVersion: req.ProtocolVersion, TaskVersion: rec.ProtocolVersion, SwarmVersion: ls.aggregate.ProtocolVersion(),
		Severity: req.ReviewSeverity, Score: req.ReviewScore, ChallengeDigest: req.ChallengeDigest, Dissent: req.Dissent,
	})
	if policyErr != nil {
		return nil, nil, nil, nil, emptyDec, false, policyErr
	}
	opTok, opOwned, opErr := ls.acquireTaskOpLocked(taskName, 0)
	if opErr != nil {
		return nil, nil, nil, nil, emptyDec, false, opErr
	}
	defer ls.releaseTaskOpLocked(taskName, opTok, opOwned)
	witVault := ls.memberVaultLocked(caller)
	if witVault == nil {
		return nil, nil, nil, nil, emptyDec, false, fmt.Errorf("witness @%s keyvault missing", caller)
	}
	witPub, ok := vaultPublicKey(witVault, caller)
	if !ok {
		return nil, nil, nil, nil, emptyDec, false, fmt.Errorf("witness @%s identity missing", caller)
	}
	delivery, err := deliver()
	if err != nil {
		return nil, nil, nil, nil, emptyDec, false, err
	}
	codexAssignee := assigneeMem != nil && m.isCodexMember(assigneeMem)
	refreshCodexModels := codexAssignee && !assigneeMem.ExplicitModelPin && ls.aggregate.AutoSettle() && ls.aggregate.AutoEscalate()
	hadDissent, assigneeModel := refreshCodexModels && slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent }), lifecycle.ObserveMemberModel(assigneeMem)
	witFamily, workerFamily, stageID, assigneeName, swarmID := memberModelFamily(callerMem), memberModelFamily(assigneeMem), nonEmpty(rec.CausalStageID, taskName), rec.Assignee, ls.aggregate.SwarmID()
	var assigneePubID string
	var coordPubCopy, deciderPubCopy, workerPubCopy nex.Public
	if assigneeMem != nil {
		assigneePubID = strings.TrimSpace(assigneeMem.PublicID)
	}
	if ls.aggregate.Member(RoleCoordinator) != nil {
		coordPubCopy, _ = vaultPublicKey(ls.vault, RoleCoordinator)
	}
	if hasSubleaseOrDelegationLineage(ls.aggregate.Metadata(), rec.Lease != nil && rec.Lease.ParentLease != nil) {
		deciderPubCopy, _ = vaultPublicKey(ls.vault, subleaseDeciderVaultKey)
	}
	reqWitsCopy, witPubByName := slices.Clone(rec.RequiredWitnesses), map[string]nex.Public{caller: witPub}
	for _, wn := range reqWitsCopy {
		if wp, hasWP := vaultPublicKey(ls.memberVaultLocked(wn), wn); hasWP {
			witPubByName[wn] = wp
		}
	}
	var eligibleWitnessPubs []nex.Public
	slotStateSnap := model.CloneReviewSlotTaskState(rec.ReviewSlotState)
	if slotStateSnap != nil && len(slotStateSnap.SubjectCanonicalJSON) > 0 {
		if subj, sErr := nex.DecodeReviewSubjectStrict(slotStateSnap.SubjectCanonicalJSON); sErr == nil {
			for _, ep := range subj.EligiblePrincipals {
				eligibleWitnessPubs = append(eligibleWitnessPubs, ep.Principal)
			}
		}
	}
	if assigneeName != "" {
		workerPubCopy, _ = vaultPublicKey(ls.vault, assigneeName)
		assigneePubID = nonEmpty(assigneePubID, workerPubCopy.ID())
	}
	if err := ls.checkLatentOversightLocked(stageID, witPub.ID(), nex.StageRoleReviewer, assigneePubID); err != nil {
		return nil, nil, nil, nil, emptyDec, false, err
	}
	// Verify reviewer eligibility against raw peer-supplied req.Attestation BEFORE
	// any default attestation synthesis so missing/mismatched evidence (for either
	// approve or dissent) fails closed without fabricating or recording a verdict.
	revDec, revEligErr := verifyReviewerEligibilityLocked(ls, callerMem, rec, req.Attestation, strings.TrimSpace(modelguide.EligibilityPolicySHA()))
	if revEligErr != nil {
		if m.tryHandleStaleRemoteQuotaDissentLocked(ls, callerMem, rec, caller, taskName, req, revEligErr) {
			return cloneTask(rec), nil, nil, nil, emptyDec, true, nil
		}
		return nil, nil, nil, nil, emptyDec, false, revEligErr
	}
	h, assessHash, revAtt := min(rec.AttemptHeight, max(rec.ReturnByHeight-1, 0)), nex.Hash(req.Assessment), buildExecutionAttestation(callerMem, req.Attestation)
	if !isRemoteComlinkMember(callerMem) {
		if concreteFam := concreteModelFamilyFromStr(witFamily); concreteFam != "" {
			if revAtt == nil {
				revAtt = &nex.ExecutionAttestation{ProviderFamily: concreteFam}
			} else if strings.TrimSpace(revAtt.ProviderFamily) == "" {
				attCopy := *revAtt
				attCopy.ProviderFamily = concreteFam
				revAtt = &attCopy
			}
		}
	}
	reviewerGuide := eligibilityDecisionToAdvice(revDec, revDec.Advice.Work, revDec.Advice.Model)
	if callerMem.Transport == TransportExec {
		reviewerGuide.Allowed = false
	}
	if callerMem.Transport != TransportExec && req.Attestation != nil && strings.TrimSpace(req.Attestation.ModelID) != "" {
		if hasRecordedModelGuide(reviewerGuide) && strings.TrimSpace(reviewerGuide.Model) != "" &&
			!attestedReviewerModelMatchesGuide(modelguide.Active(), req.Attestation.ModelID, reviewerGuide.Model, callerMem, false) {
			u := unattestedEligibilityDecision(revDec.EffectiveScope, revDec.PolicySHA, revDec.Advice, "attested reviewer model does not match enrolled member model")
			return nil, nil, nil, nil, emptyDec, false, checkEligibility(u, RoleVerifier)
		}
	}
	reviewPolicySHA := strings.TrimSpace(revDec.PolicySHA)
	reviewerModelEnum, reviewerModelLabel, reviewerModelReq := callerMem.ModelEnum, callerMem.ModelLabel, callerMem.ModelRequested
	// Bind coordinator-signed peer-attestation provenance (incl. review-time
	// PolicySHA, witness, subject digest, and assessment hash) into the server-only
	// MetadataHash BEFORE building reviewCommit so lifecycle.projectReview retains
	// it verbatim in ReviewRecord.Attestation and receipt.CommitHash fences it.
	if isRemoteComlinkMember(callerMem) && hasConcretePeerModelAttestation(req.Attestation) && revAtt != nil {
		attCopy := *revAtt
		provSig, provErr := signRemoteReviewProvenanceLocked(ls, rec, slotStateSnap, caller, witPub.ID(), &attCopy, assessHash, reviewPolicySHA)
		if provErr != nil && isProtectedScope(revDec.EffectiveScope) {
			return nil, nil, nil, nil, emptyDec, false, provErr
		}
		if provErr == nil {
			attCopy.MetadataHash = provSig
			revAtt = &attCopy
		}
	}
	gen, expectedVersion := rec.Generation, lifecycle.VersionOf(rec)
	reviewCommit := lifecycle.ReviewCommit{TaskName: taskName, Caller: caller, ProtocolID: rec.ProtocolID, ActorID: witPub.ID(), Scope: rec.Scope, ReportHash: rec.ReportHash, AssessmentHash: assessHash, Generation: gen, Height: h, Dissent: req.Dissent, Attestation: revAtt}
	journalReview, journalErr := m.beginJournaledReviewLocked(ls, reviewCheckpoint{Version: 1, Expected: expectedVersion,
		Member: lifecycle.MemberIdentity{Name: caller, ConversationID: callerMem.ConversationID, PublicID: callerMem.PublicID, CreatedAt: callerMem.CreatedAt}, Commit: reviewCommit,
		Record: ReviewRecord{ModelGuide: reviewerGuide, Witness: caller, WitnessID: witPub.ID(), Dissent: req.Dissent, Assessment: req.Assessment, ChallengeAssessment: challengeText,
			AssessmentHash: assessHash, Attestation: revAtt, ModelFamily: witFamily, ProtocolVersion: effProtoVer, ReviewSeverity: normSeverity, ReviewScore: req.ReviewScore, ChallengeDigest: strings.TrimSpace(req.ChallengeDigest)},
		PolicySHA: reviewPolicySHA, ReviewerModelEnum: reviewerModelEnum, ReviewerModelLabel: reviewerModelLabel, ReviewerModelReq: reviewerModelReq, PeerAttested: hasConcretePeerModelAttestation(req.Attestation),
	})
	if journalErr != nil {
		if journalReview != nil {
			journalErr = ls.retainReviewLocked(journalReview, opTok, journalErr)
		}
		return nil, nil, nil, nil, emptyDec, false, journalErr
	}
	v3Params := v3WitnessReviewParams{
		swarmID: swarmID, caller: caller, witVault: witVault, witPub: witPub, witFamily: witFamily, workerName: assigneeName, workerPub: workerPubCopy, workerPubID: assigneePubID,
		workerFamily: workerFamily, coordPub: coordPubCopy, deciderPub: deciderPubCopy, witPubByName: witPubByName, eligibleWitnessPubs: eligibleWitnessPubs, reqWitnesses: reqWitsCopy,
		taskName: taskName, taskPurpose: rec.Purpose, protoID: rec.ProtocolID, stageID: stageID, generation: int(gen), reportHash: rec.ReportHash, reportSummary: rec.ReportSummary,
		dissentPolicy: rec.DissentPolicy, dissent: req.Dissent, severity: normSeverity, score: req.ReviewScore, assessment: req.Assessment, challengeDigest: req.ChallengeDigest,
	}
	fallbackModelFamily := reviewAdapterFallbackModelFamily(callerMem, revDec.EffectiveScope, witFamily, req.Attestation)
	ls.mu.Unlock()
	head, reviewReceipt, effectiveDissent, v3ReviewMeta, slotVerdictOut, liveCodexModels, ioErr := m.commitReviewNexumIO(ls, caller, witVault, witPub, witFamily, fallbackModelFamily, taskName, gen, normSeverity, req, effProtoVer == ProtocolVersionV3, v3Params, reviewCommit, slotStateSnap, assessHash, reviewerGuide, refreshCodexModels && (req.Dissent || hadDissent))
	ls.mu.Lock()
	if ioErr != nil {
		if journalReview != nil {
			ioErr = ls.retainReviewLocked(journalReview, opTok, ioErr)
		}
		return nil, nil, nil, nil, emptyDec, false, ioErr
	}
	if liveRev := ls.aggregate.Member(caller); liveRev == nil || liveRev.ModelEnum != reviewerModelEnum || liveRev.ModelLabel != reviewerModelLabel {
		err := errors.New("review witness model changed during commitment")
		if journalReview != nil {
			err = ls.retainReviewLocked(journalReview, opTok, err)
		}
		return nil, nil, nil, nil, emptyDec, false, err
	} else if _, err := verifyReviewerEligibilityLocked(ls, liveRev, ls.aggregate.Task(taskName), req.Attestation, reviewPolicySHA); err != nil {
		if journalReview != nil {
			err = ls.retainReviewLocked(journalReview, opTok, err)
		}
		return nil, nil, nil, nil, emptyDec, false, err
	} else if liveRev.Transport != TransportExec && req.Attestation != nil && strings.TrimSpace(req.Attestation.ModelID) != "" &&
		hasRecordedModelGuide(reviewerGuide) && strings.TrimSpace(reviewerGuide.Model) != "" &&
		!attestedReviewerModelMatchesGuide(modelguide.Active(), req.Attestation.ModelID, reviewerGuide.Model, liveRev, false) {
		err := checkEligibility(unattestedEligibilityDecision(revDec.EffectiveScope, reviewPolicySHA, revDec.Advice, "attested reviewer model does not match enrolled member model"), RoleVerifier)
		if journalReview != nil {
			err = ls.retainReviewLocked(journalReview, opTok, err)
		}
		return nil, nil, nil, nil, emptyDec, false, err
	}
	now := cmp.Or(m.nowForLineage(), time.Now()).UTC()
	revRec := ReviewRecord{ModelGuide: reviewerGuide, Witness: caller, WitnessID: witPub.ID(), Dissent: effectiveDissent, Assessment: req.Assessment, ChallengeAssessment: challengeText, AssessmentHash: assessHash, Attestation: revAtt, ModelFamily: witFamily, ReceiptHash: head, Timestamp: now, ProtocolVersion: effProtoVer}
	if v3ReviewMeta != nil {
		revRec.ReviewSeverity, revRec.ReviewScore, revRec.ChallengeDigest = v3ReviewMeta.review.Severity, v3ReviewMeta.review.Score, v3ReviewMeta.review.ChallengeDigest
	} else if normSeverity != "" || req.ReviewScore > 0 || req.ChallengeDigest != "" {
		revRec.ReviewSeverity, revRec.ReviewScore, revRec.ChallengeDigest = normSeverity, req.ReviewScore, strings.TrimSpace(req.ChallengeDigest)
	}
	var savedSlotState *ReviewSlotTaskState
	if slotVerdictOut != nil {
		revRec.SlotID, revRec.AssignmentEpoch, revRec.SlotVerdictDigest, savedSlotState = slotVerdictOut.slotID, slotVerdictOut.epoch, slotVerdictOut.verdictDigest, slotVerdictOut.updatedState
	}
	if journalReview != nil {
		if !journalReview.checkpoint.Member.MatchesEnrollment(ls.aggregate.Member(caller)) {
			return nil, nil, nil, nil, emptyDec, false, ls.retainReviewLocked(journalReview, opTok, errors.New("review witness enrollment changed during commitment"))
		}
		if err := journalReview.saveReceipt(savedReview{Commit: reviewCommit, Receipt: reviewReceipt, Record: revRec, SlotState: savedSlotState, V3Blocking: v3ReviewMeta != nil && v3ReviewMeta.blocking, ProjectedAt: now}); err != nil {
			return nil, nil, nil, nil, emptyDec, false, ls.retainReviewLocked(journalReview, opTok, err)
		}
	}
	reviewResult, transitionErr := ls.aggregate.CommitReview(taskName, opTok, lifecycle.ReviewTransition{
		Expected: expectedVersion, Commit: reviewCommit, Receipt: reviewReceipt, Record: revRec, V3Blocking: v3ReviewMeta != nil && v3ReviewMeta.blocking, Now: now,
		Automatic: ls.aggregate.AutoSettle(), MaxRework: ls.aggregate.MaxAutoRework(), InfraRetryBudget: ls.aggregate.InfraRetryBudget(),
	})
	if transitionErr != nil {
		if journalReview != nil {
			transitionErr = ls.retainReviewLocked(journalReview, opTok, transitionErr)
		}
		return nil, nil, nil, nil, emptyDec, false, transitionErr
	}
	rec = reviewResult.Task
	if slotVerdictOut != nil && slotVerdictOut.updatedState != nil {
		if nextRec, sErr := ls.aggregate.SetTaskReviewSlotState(taskName, slotVerdictOut.updatedState, slotVerdictOut.updatedState.SubjectDigest, slotVerdictOut.updatedState.SettlementDigest); sErr == nil {
			rec = nextRec
		}
	}
	m.endExperimentReviewLocked(ls, rec, caller)
	revRec = rec.Reviews[len(rec.Reviews)-1]
	m.recordReviewPortVerdictLocked(ls, rec, revRec, now)
	decision := reviewResult.Decision
	allReviewed, isBlockPolicy := decision.AllReviewed, decision.BlockingPolicy
	anyBlockingDissent, fastRejectReady, readyForCoord, isSplit := decision.AnyBlockingDissent, decision.FastRejectReady, decision.ReadyForCoordinator, decision.Split
	splitApprovers, splitDissents, firstBlockFastDissent := decision.SplitApprovers, decision.SplitDissents, decision.FirstBlockFastDissent

	ls.aggregate.Touch(now)
	rotTarget := cmp.Or(ls.aggregate.Member(caller), callerMem)
	rotThreshold := verifierRotationThresholdForMember(rotTarget)
	if m != nil {
		if th, ctxExceeded := m.verifierRotationThresholdForTaskLocked(rotTarget, ls.aggregate.SwarmID()+":"+taskName); ctxExceeded {
			rotThreshold = 1
		} else {
			rotThreshold = th
		}
	}
	if mem, activityErr := ls.aggregate.RecordReviewActivity(lifecycle.ObserveEnrollment(callerMem), taskName, lifecycle.VersionOf(rec), rotThreshold, now); activityErr == nil {
		if m != nil && m.latencyTracker != nil && rec.ReportedAt != nil && !rec.ReportedAt.IsZero() {
			if dur := now.Sub(*rec.ReportedAt); dur > 0 {
				m.latencyTracker.Record(nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)), dur)
			}
		}
		if ls.treeTracker != nil {
			poolID := ls.swarmID
			if mem.Inherited && ls.aggregate.Lineage() != nil && ls.aggregate.Lineage().VerifierPoolSwarmID != "" {
				poolID = ls.aggregate.Lineage().VerifierPoolSwarmID
			}
			ls.treeTracker.IncrementPoolVerifierCompleted(poolID, caller)
		}
	}
	if ls.treeTracker != nil {
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, now)
	}
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	ls.dirtySet.MarkMember(caller)
	boardPlan, bpErr := reviewsettle.TryAppEvalReviewBoardPlan(
		effectiveDissent, isBlockPolicy, allReviewed, strings.ToLower(strings.TrimSpace(rec.DissentPolicy)), ls.aggregate.AutoSettle(),
		readyForCoord, anyBlockingDissent, rec.Assignee != "", firstBlockFastDissent, isSplit, maxReviewBoardTextLen, maxDissentReviewBoardTextLen,
	)
	if bpErr != nil {
		return nil, nil, nil, nil, emptyDec, false, bpErr
	}
	verdictLabel, mentions := boardPlan.VerdictLabel, []string(nil)
	if boardPlan.MentionCoordinator {
		mentions = append(mentions, RoleCoordinator)
	}
	if boardPlan.MentionAssignee {
		mentions = append(mentions, rec.Assignee)
	}
	boardText := truncateText(fmt.Sprintf("Witness @%s %s on task %q (%d/%d reviewed): %s", caller, verdictLabel, taskName, len(rec.Reviews), len(rec.RequiredWitnesses), req.Assessment), int(boardPlan.BoardTextCap))
	revMeta := map[string]string{"dissent": fmt.Sprintf("%t", effectiveDissent), "all_reviewed": fmt.Sprintf("%t", allReviewed), "channel": "task:" + taskName}
	if revRec.ReviewSeverity != "" {
		revMeta["review_severity"] = string(revRec.ReviewSeverity)
	}
	if revRec.ReviewScore > 0 {
		revMeta["review_score"] = strconv.FormatFloat(revRec.ReviewScore, 'f', 3, 64)
	}
	if journalReview != nil {
		revMeta["operation_id"] = journalReview.record.OperationID
	}
	if revRec.Attestation != nil && strings.HasPrefix(strings.TrimSpace(revRec.Attestation.MetadataHash), remoteReviewProvenancePrefix) {
		revMeta["peer_attested"] = "true"
		revMeta["eligibility_policy_sha256"] = reviewPolicySHA
		revMeta["review_provenance"] = strings.TrimSpace(revRec.Attestation.MetadataHash)
		revMeta["witness_id"] = witPub.ID()
		if revRec.SlotVerdictDigest != "" {
			revMeta["slot_verdict_digest"] = revRec.SlotVerdictDigest
		}
	}
	entry, reviewBoardErr := m.appendBoardLocked(ls, BoardEntry{Kind: BoardKindCommitment, Action: "witness_reviewed", Author: caller, Mentions: mentions, TaskName: taskName, Channel: "task:" + taskName, ReceiptHash: head, Head: head, Text: boardText, Meta: delivery.meta(revMeta)})
	if boardPlan.PostWitnessThread {
		wtText := fmt.Sprintf("Witness thread for %q (gen %d): @%s %s — %s", taskName, rec.Generation, caller, verdictLabel, truncateText(req.Assessment, 240))
		if isSplit && len(splitDissents) > 0 {
			wtText = fmt.Sprintf("Split verdict on %q (gen %d, approvers=%v): %s", taskName, rec.Generation, splitApprovers, strings.Join(splitDissents, "; "))
		}
		if challengeText != "" {
			wtText += " | Challenge: " + truncateText(challengeText, 140)
		}
		_, threadErr := m.appendBoardLocked(ls, BoardEntry{Kind: BoardKindChat, Action: "witness_thread", Author: caller, TaskName: taskName, Channel: "witness:" + taskName, Text: truncateText(wtText, maxReviewBoardTextLen), Meta: map[string]string{"silent": "true", "channel": "witness:" + taskName, "split": fmt.Sprintf("%t", isSplit), "block_fast": fmt.Sprintf("%t", firstBlockFastDissent)}})
		reviewBoardErr = errors.Join(reviewBoardErr, threadErr)
	}
	if err := ls.finishJournaledReviewLocked(journalReview, reviewBoardErr); err != nil {
		return nil, nil, nil, nil, emptyDec, false, ls.retainReviewLocked(journalReview, opTok, err)
	}
	var siblingCancels []siblingWitnessCancel
	if firstBlockFastDissent && !allReviewed {
		for _, wn := range rec.RequiredWitnesses {
			if wn == caller || slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == wn }) || (m != nil && m.IsPrecheckWitnessDeferred(swarmID, taskName, rec.Generation, wn, now)) {
				continue
			}
			if wm := ls.aggregate.Member(wn); wm != nil && wm.State != MemberStateKilled && wm.ConversationID != "" {
				siblingCancels = append(siblingCancels, siblingWitnessCancel{swarmID: swarmID, memberName: wn, convID: wm.ConversationID, modelEnum: wm.ModelEnum, taskName: taskName, generation: rec.Generation, dissenter: caller, seq: entry.Seq})
			}
		}
	}
	escalationModels := liveCodexModels
	if codexAssignee && !assigneeModel.Matches(ls.aggregate.Member(rec.Assignee)) {
		escalationModels = nil
	}
	willGrantFinalReheat := ls.aggregate.AutoSettle() && reviewResult.Settlement == reviewpolicy.Exhausted && m.canGrantFinalTopRungReheatLocked(ls, rec, req.Assessment, escalationModels)
	reworkExhausted := ls.aggregate.AutoSettle() && reviewResult.Settlement == reviewpolicy.Exhausted && !willGrantFinalReheat
	m.jevEnqueueWitnessSignalLocked(ls, rec, caller, req, revRec, effectiveDissent, isBlockPolicy, anyBlockingDissent, allReviewed, fastRejectReady, reworkExhausted)
	decEv := m.snapshotReviewDecisionEventLocked(ls, rec, caller, req, revRec, effectiveDissent, isBlockPolicy, reviewResult.Settlement)
	if m.dynamicModel != nil {
		m.dynamicModel.onWitnessReviewLocked(ls, rec, caller, effectiveDissent, isBlockPolicy, allReviewed)
	}
	precheckWakes := m.handlePrecheckDeferredWitnessesLocked(ls, rec, caller, taskName, witFamily, effectiveDissent, entry.Seq, now, extraOut)
	if effectiveDissent && reviewpolicy.IsQuotaExhaustedReview(req.Assessment) && req.Attestation != nil {
		m.handleRemoteWitnessQuotaExhaustedLocked(ls, caller, taskName, req.Attestation.ModelID)
	} else if effectiveDissent && reviewpolicy.IsQuotaExhaustedReview(req.Assessment) {
		m.handleRemoteWitnessQuotaExhaustedLocked(ls, caller, taskName, "")
	}

	route, rtErr := reviewsettle.TryAppEvalReviewAutoSettleRoute(
		ls.aggregate.AutoSettle(), string(reviewResult.Settlement), willGrantFinalReheat,
		reviewpolicy.IsInfraFailure(rec, rec.Reviews), ls.aggregate.AutoEscalate(),
		rec.ReportOutcome == nex.WorkSpecDefect, fastRejectReady, allReviewed, anyBlockingDissent,
		ls.allTasksTerminalLocked(), ls.hasOpenAccordsLocked(), readyForCoord,
		caller == RoleCoordinator, false,
		int64(ls.aggregate.MaxAutoRework()), int64(ls.aggregate.InfraRetryBudget()),
		model.DefaultMaxAutoRework, model.DefaultInfraRetryBudget,
	)
	if rtErr != nil {
		return nil, precheckWakes, nil, siblingCancels, emptyDec, false, rtErr
	}

	var autoSettleErr error
	if ls.aggregate.AutoSettle() {
		if settledRec, resWakes, resAff, resErr, done, asErr := m.applyAutoSettleRouteLocked(ls, rec, caller, taskName, req.Assessment, verdictLabel, escalationModels, route, entry.Seq, now, deferPersist, opTok); done {
			if resErr != nil {
				return nil, resWakes, resAff, siblingCancels, emptyDec, false, resErr
			}
			return settledRec, resWakes, resAff, siblingCancels, decEv, false, nil
		} else {
			autoSettleErr = asErr
		}
	}

	if !deferPersist {
		m.scheduleDirtyFlushLocked(ls)
	}
	wakes := precheckWakes
	if route.CoordWakeMode != "none" {
		if wk, ok := buildCoordReviewWakeLocked(ls, rec, ls.aggregate.Member(RoleCoordinator), caller, taskName, verdictLabel, req.Assessment, entry.Seq, route, autoSettleErr); ok {
			wakes = append(wakes, wk)
		}
	}
	return rec, wakes, nil, siblingCancels, decEv, false, nil
}

func witnessReviewPrecheckErr(code int64, req WitnessReviewRequest, rec *TaskRecord, taskName string, assignErr error) error {
	if code == 5 {
		return assignErr
	}
	msgs := map[int64]string{
		1: "attestation.metadata_hash is server-computed and cannot be supplied by caller",
		2: fmt.Sprintf("task %q not found", req.TaskName),
		3: "managed review requires a signed witness extension and expected report hash",
		4: "review belongs to a previous report",
		6: "assessment is required for witness review",
		7: fmt.Sprintf("witness challenge cap (%d exchange per generation) already reached for task %q (gen %d)", maxWitnessChallengeExchangesPerGen, taskName, rec.Generation),
		8: fmt.Sprintf("challenge_assessment requires a split witness verdict on task %q", taskName),
	}
	if msg := msgs[code]; msg != "" {
		return errors.New(msg)
	}
	return fmt.Errorf("witness review precheck error code=%d", code)
}

// reviewAdapterFallbackModelFamily computes the optional enrolled-family
// fallback for commitment.ReviewAdapter when the committed attestation omits
// ProviderFamily (e.g. non-protected remote OpSwarmRPC reviews with nil
// req.Attestation). Protected remote reviews always return "" so protocol
// records never synthesize family provenance, and peer-supplied attestations
// carrying a concrete ModelID without ProviderFamily infer strictly from that
// ModelID (never falling back to enrolled witFamily).
func reviewAdapterFallbackModelFamily(callerMem *MemberRecord, scope modelguide.ProtectedScope, witFamily string, suppliedAtt *nex.ExecutionAttestation) string {
	if !isRemoteComlinkMember(callerMem) {
		return concreteModelFamilyFromStr(witFamily)
	}
	if isProtectedScope(scope) {
		return ""
	}
	if suppliedAtt != nil && strings.TrimSpace(suppliedAtt.ModelID) != "" {
		return concreteModelFamilyFromStr(inferModelFamily("", strings.TrimSpace(suppliedAtt.ModelID), ""))
	}
	return concreteModelFamilyFromStr(witFamily)
}

func (m *Manager) commitReviewNexumIO(ls *liveSwarm, caller string, witVault *KeyVault, witPub nex.Public, witFamily, fallbackModelFamily, taskName string, gen uint64, normSeverity nex.ReviewSeverity, req WitnessReviewRequest, isV3 bool, v3Params v3WitnessReviewParams, reviewCommit lifecycle.ReviewCommit, slotStateSnap *ReviewSlotTaskState, assessHash string, reviewerGuide modelguide.Advice, needCodex bool) (head string, receipt lifecycle.ReviewReceipt, effDissent bool, v3Meta *v3WitnessReviewResult, slotOut *slotVerdictCommitOutput, codexModels []lsclient.ModelInfo, ioErr error) {
	effDissent = req.Dissent
	var commitV3 func() error
	if isV3 {
		v3Meta, commitV3, ioErr = m.prepareV3WitnessReview(ls, v3Params)
		if ioErr == nil && v3Meta != nil && v3Meta.blocking {
			effDissent = true
		}
	}
	var recordSlot func() (*slotVerdictCommitOutput, error)
	if ioErr == nil && slotStateSnap != nil {
		// Sign and validate the P2A ReviewSlotVerdict BEFORE recording into v3
		// quorum state or stores.Protocols so a signing error cannot burn a
		// quorum slot (leaving swap_stalled_witness hitting total_n exceeded).
		recordSlot, ioErr = signActiveSlotVerdict(ls, taskName, slotStateSnap, caller, witVault, witPub, witFamily, normSeverity, req.ReviewScore, effDissent, req.Assessment, assessHash, req.Attestation)
	}
	if ioErr == nil && commitV3 != nil {
		ioErr = commitV3()
	}
	if ioErr == nil && needCodex {
		codexModels = m.refreshCodexRecoveryModels()
	}
	if ioErr != nil {
		return
	}
	stores, _, releaseStores, sErr := ls.residency.Acquire()
	if sErr != nil {
		ioErr = fmt.Errorf("acquire swarm stores for review %q: %w", taskName, sErr)
		return
	}
	defer releaseStores()
	reviewCommit.Dissent = effDissent
	if fallbackModelFamily != "" && ls != nil {
		ls.mu.RLock()
		if !ls.aggregate.Hydrated() {
			fallbackModelFamily = ""
		} else {
			liveMem := ls.aggregate.Member(caller)
			liveTask := ls.aggregate.Task(taskName)
			if liveMem == nil || liveTask == nil {
				fallbackModelFamily = ""
			} else if isRemoteComlinkMember(liveMem) &&
				(isProtectedScope(classifyTaskRecordScope(liveTask, true)) || isProtectedScope(ls.reviewEligibilityLocked(liveMem, liveTask).EffectiveScope)) {
				fallbackModelFamily = ""
			}
		}
		ls.mu.RUnlock()
	}
	receipt, ioErr = (commitment.ReviewAdapter{Protocols: stores.Protocols, Witness: memberSigner{witVault, caller}, FallbackModelFamily: fallbackModelFamily}).CommitReview(reviewCommit)
	head = receipt.Head
	if ioErr == nil {
		ls.recordGuideOutcome(reviewObservation(reviewerGuide, gen, effDissent), head)
		if recordSlot != nil {
			slotOut, ioErr = recordSlot()
		}
	}
	return
}

func (m *Manager) applyAutoSettleRouteLocked(ls *liveSwarm, rec *TaskRecord, caller, taskName, assessment, verdictLabel string, escalationModels []lsclient.ModelInfo, route reviewsettle.F5ReviewAutoSettleOut, seq uint64, now time.Time, deferPersist bool, opTok uint64) (*TaskRecord, []wakeRequest, []string, error, bool, error) {
	tryExhaust := func(r *TaskRecord) (*TaskRecord, []wakeRequest, []string, error, bool) {
		return m.settleExhaustedIncompleteLocked(ls, r, caller, taskName, assessment, route, now, deferPersist, opTok)
	}
	switch route.Action {
	case "wait_flush":
		if !deferPersist {
			m.scheduleDirtyFlushLocked(ls)
		}
		return rec, nil, nil, nil, true, nil
	case "renegotiate":
		routedRec, routedWakes := m.routeWorkSpecDefectLocked(ls, rec, caller, verdictLabel, assessment, seq, now, deferPersist)
		return routedRec, routedWakes, nil, nil, true, nil
	case "accept", "infra_retry", "rework", "final_reheat":
		req := ResolveTaskRequest{
			SwarmID: ls.aggregate.SwarmID(), TaskName: taskName, Outcome: "reject", AutoReclaim: true, AutoSettled: true,
			isInfraRetry: route.IsInfraRetry, finalTopRungReheat: route.FinalTopRungReheat, autoEscalateOnRework: route.AutoEscalateOnRework,
			dissentAssessment: assessment, liveCodexModels: escalationModels,
		}
		kind, used, budget := "auto-rework attempts", rec.CodeReworkCount, route.MaxRework
		if route.IsInfraRetry {
			kind, used, budget = "infra retries", rec.InfraRetryCount, route.InfraBudget
		}
		req.Reason = map[string]string{
			"accept":       "auto-settled on unanimous verified witness approval",
			"infra_retry":  fmt.Sprintf("auto-infra-retry gen %d->%d (%d/%d infra retries used) after infrastructure/remote failure", rec.Generation, rec.Generation+1, rec.InfraRetryCount, route.InfraBudget),
			"rework":       fmt.Sprintf("auto-rework gen %d->%d after blocking witness dissent", rec.Generation, rec.Generation+1),
			"final_reheat": fmt.Sprintf("final top-rung re-heat gen %d->%d (%d/%d %s used) after failure/dissent", rec.Generation, rec.Generation+1, used, budget, kind),
		}[route.Action]
		if route.Action == "accept" {
			req.Outcome, req.AutoReclaim = "accept", false
		}
		settled, _, wakes, aff, err := m.resolveTaskLocked(ls, RoleCoordinator, req, false, false, deferPersist, opTok)
		if err == nil {
			if route.Action == "accept" {
				wakeAfter := "check_stalled_rejected"
				if ls.allTasksTerminalLocked() && !ls.hasOpenAccordsLocked() {
					wakeAfter = "swarm_complete"
				}
				wakes = appendAutoSettleAcceptWakesLocked(ls, wakes, taskName, wakeAfter)
			}
			return settled, wakes, aff, nil, true, nil
		}
		if errors.Is(err, ErrSettlementOutcomeUnknown) || errors.Is(err, ErrClaimOutcomeUnknown) {
			return nil, wakes, aff, err, true, nil
		}
		log.Printf("[swarm] auto-settle %s failed for %s/%s (gen %d): %v", route.Action, ls.aggregate.SwarmID(), taskName, rec.Generation, err)
		if route.Action == "final_reheat" {
			if s2, w2, a2, e2, handled := tryExhaust(cmp.Or(ls.aggregate.Task(taskName), rec)); e2 != nil || handled {
				return s2, w2, a2, e2, true, nil
			}
		}
		return rec, nil, nil, nil, false, err
	case "exhaust_incomplete":
		if s2, w2, a2, e2, handled := tryExhaust(rec); e2 != nil || handled {
			return s2, w2, a2, e2, true, nil
		}
	}
	return rec, nil, nil, nil, false, nil
}

// WitnessReview signs a Nexum WitnessReview as the caller's persistent identity.
// Flips status to TaskStatusReviewed and wakes @coordinator (or auto-settles under AutoSettle=true)
// only when all RequiredWitnesses have reviewed or on blocking dissent.
func (m *Manager) WitnessReview(req WitnessReviewRequest) (*TaskRecord, error) {
	m.ensureExternalWakeHook()
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	m.refreshChildEligibilitySnapshot(ls)
	var extraPrecheck []deferredPrecheckWakeExtra
	ls.mu.Lock()
	var priorStatus string
	var reviewedGen uint64
	if prev := ls.aggregate.Task(sanitizeName(req.TaskName)); prev != nil {
		priorStatus, reviewedGen = prev.Status, prev.Generation
	}
	cp, wakes, affectedSwarms, siblingCancels, decEv, nonVoting, err := m.witnessReviewLocked(ls, caller, req, false, &extraPrecheck)
	shouldPostDispatch, accepted := classifyReviewPostFlags(cp, priorStatus, ls.aggregate.AutoSettle() && ls.aggregate.AutoDispatch())
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	m.notifyAndLandAcceptedTasks(ls.swarmID, accepted)
	if err != nil {
		return nil, err
	}
	m.finishReviewPostUnlock(ls, req.CallerConvID, siblingCancels, []reviewDecisionEvent{decEv}, extraPrecheck, wakes, affectedSwarms, shouldPostDispatch, false, true)
	if !nonVoting {
		m.onTurnLoopWitnessReviewed(ls.swarmID, caller, cp, reviewedGen, req.Dissent || decEv.effectiveDissent)
	}
	return cp, nil
}

// WitnessReviewBatch commits multiple signed WitnessReviews in one batched pass with a single
// state persistence, optional AutoSettle/AutoDispatch, and coalesced coordinator wakes.
func (m *Manager) WitnessReviewBatch(req WitnessReviewBatchRequest) (*WitnessReviewBatchResult, error) {
	m.ensureExternalWakeHook()
	if len(req.Reviews) == 0 {
		return nil, errors.New("at least one review is required")
	}
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	m.refreshChildEligibilitySnapshot(ls)
	res, reviewedOutcomes := &WitnessReviewBatchResult{Reviewed: make([]*TaskRecord, 0, len(req.Reviews))}, make([]turnLoopWitnessReviewOutcome, 0, len(req.Reviews))
	var wakes []wakeRequest
	var affectedSwarms []string
	var siblingCancels []siblingWitnessCancel
	var decEvents []reviewDecisionEvent
	var extraPrecheck []deferredPrecheckWakeExtra
	var anySettled bool
	var acceptedTasks [][2]string
	ls.mu.Lock()
	for _, r := range req.Reviews {
		r.SwarmID, r.CallerConvID = ls.swarmID, req.CallerConvID
		var priorStatus string
		var reviewedGen uint64
		if prev := ls.aggregate.Task(sanitizeName(r.TaskName)); prev != nil {
			priorStatus, reviewedGen = prev.Status, prev.Generation
		}
		cp, wks, aff, cancels, decEv, nonVoting, rErr := m.witnessReviewLocked(ls, caller, r, true, &extraPrecheck)
		if rErr != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("%s: %v", r.TaskName, rErr))
			continue
		}
		res.Reviewed = append(res.Reviewed, cp)
		if !nonVoting {
			reviewedOutcomes = append(reviewedOutcomes, turnLoopWitnessReviewOutcome{task: cp, reviewedGen: reviewedGen, dissent: r.Dissent || decEv.effectiveDissent})
		}
		postDisp, accepted := classifyReviewPostFlags(cp, priorStatus, true)
		anySettled = anySettled || postDisp
		if accepted[0] != "" {
			acceptedTasks = append(acceptedTasks, accepted)
		}
		wakes, affectedSwarms, siblingCancels = append(wakes, wks...), append(affectedSwarms, aff...), append(siblingCancels, cancels...)
		if decEv.swarmID != "" {
			decEvents = append(decEvents, decEv)
		}
	}
	shouldPostDispatch := anySettled && ls.aggregate.AutoSettle() && ls.aggregate.AutoDispatch()
	if len(res.Reviewed) > 0 {
		m.scheduleDirtyFlushLocked(ls)
	}
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	m.notifyAndLandAcceptedTasks(ls.swarmID, acceptedTasks...)
	m.finishReviewPostUnlock(ls, req.CallerConvID, siblingCancels, decEvents, extraPrecheck, wakes, affectedSwarms, shouldPostDispatch, true, len(res.Reviewed) > 0)
	m.onTurnLoopWitnessBatchReviewed(ls.swarmID, caller, reviewedOutcomes)
	return res, nil
}

func classifyReviewPostFlags(cp *TaskRecord, priorStatus string, enabled bool) (bool, [2]string) {
	if cp == nil {
		return false, [2]string{}
	}
	pf, err := reviewsettle.TryAppEvalResolvePostFlags("", false, "", enabled, false, cp.Status, priorStatus, false, false, false, false, false)
	if err != nil {
		return false, [2]string{}
	}
	var acc [2]string
	if pf.NewlyAccepted {
		acc = [2]string{cp.Name, cp.Assignee}
	}
	return pf.ShouldPostDispatch && (cp.Status == TaskStatusAccepted || cp.Status == TaskStatusIncomplete || cp.Status == TaskStatusUnclaimed), acc
}

func (m *Manager) dispatchPostUnlockSettlementWakes(ls *liveSwarm, callerConvID string, wakes []wakeRequest, affectedSwarms []string, shouldPostDispatch, coalesceCoord, syncConvs bool) {
	if shouldPostDispatch {
		m.runPostSettlementAutoDispatch(ls)
	}
	if len(affectedSwarms) > 0 {
		m.scheduleDrainWaitingPathsAndDispatch(affectedSwarms)
	}
	if syncConvs {
		m.scheduleActiveConvsSync()
	}
	var coordWakes []wakeRequest
	for _, wk := range wakes {
		if coalesceCoord && wk.memberName == RoleCoordinator {
			coordWakes = append(coordWakes, wk)
		} else {
			m.waker.ScheduleEvent(wk)
		}
	}
	for _, wk := range coalesceCoordWakes(coordWakes) {
		m.waker.ScheduleEvent(wk)
	}
	m.RecordMCPActivity(callerConvID)
}

type coordWakeIdentity struct {
	taskName     string
	generation   uint64
	deliveryKey  string
	cancelRemote bool
}

func coordWakeIdentityOf(wk wakeRequest) coordWakeIdentity {
	return coordWakeIdentity{
		taskName:     strings.TrimSpace(wk.taskName),
		generation:   wk.generation,
		deliveryKey:  strings.TrimSpace(wk.deliveryKey),
		cancelRemote: wk.cancelRemote,
	}
}

type coordWakeGroup struct {
	id      coordWakeIdentity
	merged  wakeRequest
	reasons []string
	prompts []string
}

// coalesceCoordWakes groups coordinator wakes in first-seen order by exact
// normalized (taskName, generation, deliveryKey, cancelRemote) identity (and compatible
// non-empty swarmID/convID) so distinct tasks, generations, delivery keys, or
// remote-cancel vs ordinary local wakes are never cross-paired, fabricated, or dropped.
func coalesceCoordWakes(coordWakes []wakeRequest) []wakeRequest {
	if len(coordWakes) <= 1 {
		return coordWakes
	}
	groups := make([]coordWakeGroup, 0, len(coordWakes))
	for _, wk := range coordWakes {
		id := coordWakeIdentityOf(wk)
		wkSwarm := strings.TrimSpace(wk.swarmID)
		wkConv := strings.TrimSpace(wk.convID)
		wk.taskName = id.taskName
		wk.deliveryKey = id.deliveryKey

		idx := -1
		for i := range groups {
			g := &groups[i]
			if g.id != id {
				continue
			}
			gSwarm := strings.TrimSpace(g.merged.swarmID)
			gConv := strings.TrimSpace(g.merged.convID)
			if gSwarm != "" && wkSwarm != "" && gSwarm != wkSwarm {
				continue
			}
			if gConv != "" && wkConv != "" && gConv != wkConv {
				continue
			}
			idx = i
			break
		}
		if idx < 0 {
			g := coordWakeGroup{id: id, merged: wk}
			if wk.urgent {
				g.merged.fanIn = false
			}
			if wk.reason != "" {
				g.reasons = append(g.reasons, wk.reason)
			}
			if wk.actionPrompt != "" {
				g.prompts = append(g.prompts, wk.actionPrompt)
			}
			groups = append(groups, g)
			continue
		}
		g := &groups[idx]
		g.merged.seq = max(g.merged.seq, wk.seq)
		if strings.TrimSpace(g.merged.swarmID) == "" && wkSwarm != "" {
			g.merged.swarmID = wk.swarmID
		}
		if strings.TrimSpace(g.merged.convID) == "" && wkConv != "" {
			g.merged.convID = wk.convID
		}
		if g.merged.modelEnum == "" && wk.modelEnum != "" {
			g.merged.modelEnum = wk.modelEnum
		}
		if wk.urgent {
			g.merged.urgent, g.merged.fanIn = true, false
		}
		if wk.urgentPeer {
			g.merged.urgentPeer = true
		}
		if wk.commitment {
			g.merged.commitment = true
		}
		if wk.freshStatus {
			g.merged.freshStatus = true
		}
		if g.merged.dissenter == "" && wk.dissenter != "" {
			g.merged.dissenter = wk.dissenter
		}
		if g.merged.peer == "" && wk.peer != "" {
			g.merged.peer = wk.peer
		}
		if wk.reason != "" && !slices.Contains(g.reasons, wk.reason) {
			g.reasons = append(g.reasons, wk.reason)
		}
		if wk.actionPrompt != "" && !slices.Contains(g.prompts, wk.actionPrompt) {
			g.prompts = append(g.prompts, wk.actionPrompt)
		}
	}
	out := make([]wakeRequest, len(groups))
	for i := range groups {
		g := &groups[i]
		g.merged.reason = strings.Join(g.reasons, "; ")
		g.merged.actionPrompt = strings.Join(g.prompts, "\n")
		out[i] = g.merged
	}
	return out
}

func (m *Manager) finishReviewPostUnlock(ls *liveSwarm, callerConvID string, siblingCancels []siblingWitnessCancel, decEvents []reviewDecisionEvent, extraPrecheck []deferredPrecheckWakeExtra, wakes []wakeRequest, affectedSwarms []string, shouldPostDispatch, coalesceCoord, syncConvs bool) {
	m.dispatchReviewDecisionEvents(decEvents)
	if len(siblingCancels) > 0 {
		m.executeSiblingWitnessCancels(siblingCancels)
	}
	m.dispatchPostUnlockSettlementWakes(ls, callerConvID, wakes, affectedSwarms, shouldPostDispatch, coalesceCoord, syncConvs)
	m.dispatchDeferredPrecheckExtras(extraPrecheck)
}

func (m *Manager) collectTaskNamesForMember(swarmID, callerConvID string, keep func(*TaskRecord, string) bool) []string {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	var out []string
	for _, tn := range ls.aggregate.TaskOrder() {
		if t := ls.aggregate.Task(tn); t != nil && keep(t, caller) {
			out = append(out, tn)
		}
	}
	return out
}

// ActiveTasksForMember returns names of TaskStatusActive tasks currently leased to caller.
func (m *Manager) ActiveTasksForMember(swarmID, callerConvID string) []string {
	return m.collectTaskNamesForMember(swarmID, callerConvID, func(t *TaskRecord, caller string) bool {
		return t.Status == TaskStatusActive && t.Assignee == caller
	})
}

// PendingReviewsForMember returns names of reported/partially-reviewed tasks currently awaiting caller's WitnessReview.
func (m *Manager) PendingReviewsForMember(swarmID, callerConvID string) []string {
	return m.collectTaskNamesForMember(swarmID, callerConvID, func(t *TaskRecord, caller string) bool {
		return (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) &&
			slices.Contains(t.RequiredWitnesses, caller) && !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == caller })
	})
}

func evalReworkPolicyLocked(ls *liveSwarm, rec *TaskRecord, hasTarget, specDefect, scout bool) (reviewsettle.F5ReworkPolicyOut, bool) {
	var tier string
	var ro, multi, hydrated, autoEsc, reheat bool
	var maxRw, infraB int
	var sid string
	if ls != nil {
		sid, hydrated, autoEsc = ls.swarmID, ls.aggregate.Hydrated(), ls.aggregate.AutoEscalate()
		maxRw, infraB = ls.aggregate.MaxAutoRework(), ls.aggregate.InfraRetryBudget()
	}
	if rec != nil {
		tier, ro, reheat = strings.ToLower(strings.TrimSpace(NormalizeCostTier(rec.CostTier))), rec.ReadOnly, rec.FinalReheatGranted
		multi = isTaskRecordMultiFileConcurrency(sid, rec)
	}
	pol, err := reviewsettle.TryAppEvalReworkPolicyAndCeiling(
		tier, ro, multi, int64(maxRw), int64(infraB),
		model.DefaultMaxAutoRework, model.DefaultInfraRetryBudget,
		hydrated, rec != nil, autoEsc, reheat, hasTarget, specDefect, scout,
	)
	return pol, err == nil
}

func shouldJumpToCeilingOnDissentLocked(ls *liveSwarm, rec *TaskRecord) bool {
	if ls == nil || rec == nil {
		return false
	}
	pol, ok := evalReworkPolicyLocked(ls, rec, rec.Assignee != "", false, false)
	return ok && pol.JumpToCeilingOnDissent
}

func effectiveReworkBudgetsLocked(ls *liveSwarm) (maxRework, infraBudget int) {
	if pol, ok := evalReworkPolicyLocked(ls, nil, false, false, false); ok {
		return int(pol.MaxRework), int(pol.InfraBudget)
	}
	return model.DefaultMaxAutoRework, model.DefaultInfraRetryBudget
}

func (m *Manager) canGrantFinalTopRungReheatLocked(ls *liveSwarm, rec *TaskRecord, dissentAssessment string, liveCodexModels []lsclient.ModelInfo) bool {
	if ls == nil || m == nil || !ls.aggregate.Hydrated() || rec == nil {
		return false
	}
	targetMember, targetOK := m.resolveFinalReheatTargetLocked(ls, rec)
	var am *MemberRecord
	if targetOK {
		am = ls.aggregate.Member(targetMember)
	}
	pol, ok := evalReworkPolicyLocked(ls, rec, targetOK && am != nil, isSpecDefectOrMissingFileDissent(rec, dissentAssessment), isTrivialReadOnlyScoutMemberOrTask(am, rec))
	if !ok || !pol.CanAttemptFinalReheat {
		return false
	}
	return m.canEscalateToTopRungLocked(ls, targetMember, rec, liveCodexModels)
}

func (m *Manager) resolveFinalReheatTargetLocked(ls *liveSwarm, rec *TaskRecord) (string, bool) {
	if ls == nil || m == nil || rec == nil || rec.Assignee == "" {
		return "", false
	}
	targetMember := rec.Assignee
	if ls.memberHasActiveTaskLeaseLocked(targetMember, rec.Name) {
		idle := m.findIdleReworkWorkerLocked(ls, rec, targetMember)
		if idle == nil {
			return "", false
		}
		targetMember = idle.Name
	}
	am, exists := ls.aggregate.LookupMember(targetMember)
	if !exists || am.State == MemberStateKilled {
		return "", false
	}
	if ls.vault != nil {
		if _, _, hasID, idErr := ls.vault.Identity(targetMember); idErr != nil || !hasID {
			return "", false
		}
	}
	if _, wOK := m.selectIndependentReworkWitnessesLocked(ls, rec, targetMember); !wOK {
		return "", false
	}
	return targetMember, true
}

func (m *Manager) canEscalateToTopRungLocked(ls *liveSwarm, memberName string, rec *TaskRecord, liveCodexModels []lsclient.ModelInfo) bool {
	if ls == nil || m == nil || memberName == "" {
		return false
	}
	mem := ls.aggregate.Member(memberName)
	isAllowedCand := func(enum, label, alias string, fallback bool) bool {
		if mem == nil {
			return false
		}
		cand := memberWithModelOverride(mem, enum, label, alias, "")
		cand.FallbackFrom3P = fallback
		if mem.Role == RoleVerifier {
			return ls.reviewEligibilityLocked(cand, rec).Allowed
		}
		return ls.eligibilityForTaskLocked(cand, rec).Allowed
	}
	codex := m.isCodexMember(mem)
	bc := m.bucketCtrl
	var rawModels []lsclient.ModelInfo
	if codex {
		rawModels = liveCodexModels
	} else if bc != nil {
		rawModels = bc.ModelsSnapshot()
	}
	hadInputModels := len(rawModels) > 0
	var models []lsclient.ModelInfo
	if hadInputModels {
		models = make([]lsclient.ModelInfo, 0, len(rawModels))
		for _, mod := range rawModels {
			if mod.Disabled || !isAllowedCand(mod.ModelEnum, mod.Label, "", false) {
				continue
			}
			models = append(models, mod)
		}
		if len(models) == 0 {
			return false
		}
	}
	qk, md, hb := make([]bool, len(models)), make([]bool, len(models)), make([]bool, len(models))
	for i, mod := range models {
		qk[i], md[i], hb[i] = mod.QuotaKnown, mod.Disabled, strings.TrimSpace(mod.BucketID) != ""
	}
	if pop, err := reviewsettle.TryAppEvalTopRungEscalationGate(
		mem != nil, mem != nil && mem.State == MemberStateKilled, mem != nil && mem.ExplicitModelPin, mem != nil && mem.AllowSpillover,
		codex, IsCodexModelCatalog(models), int64(ls.maxCostTierRankLocked()), isTrivialReadOnlyScoutMemberOrTask(mem, rec), qk, md, hb,
	); err != nil || pop.ErrCode != 0 || !pop.Eligible {
		return false
	} else {
		maxRank := int(pop.EffectiveMaxRank)
		cong := m.CongestionSnapshot()
		guideFn := func(enum, label, alias string) bool { return isAllowedCand(enum, label, alias, false) }
		if mem.AnnealStep > 0 && (mem.InitialModel != "" || mem.AnnealedFrom != "") {
			if nextAlias, nextEnum, nextLabel, _, nextBid, nextRank, rOK := resolveMemberReheatWithGuide(mem, nonEmpty(mem.AnnealedFrom, mem.InitialModel), models, hadInputModels, bc, cong, codex, guideFn); rOK &&
				!strings.EqualFold(nextEnum, mem.ModelEnum) && (maxRank <= 0 || nextRank <= maxRank) &&
				isAllowedCand(nextEnum, nextLabel, nextAlias, false) &&
				(bc == nil || nextBid == "" || (!bc.IsBucketFrozen(nextBid) && (UsesVerifierReserve(mem.QuotaClass, mem.Role) || !bc.IsVerifierReserveActive(nextBid)))) {
				return true
			}
		}
		var avoidCheckpoints, customLadder []string
		var evalModels []lsclient.ModelInfo
		if mem.Role == RoleVerifier {
			avoidCheckpoints = ls.activeWorkerCheckpointsLocked("")
		}
		if el := ls.aggregate.EscalationLadder(); len(el) > 0 && !isDefaultEscalationLadder(el) && !slices.Equal(el, DefaultCursorEscalationLadder) {
			for _, rung := range el {
				if isAllowedCand(rung, "", "", false) {
					customLadder = append(customLadder, rung)
				}
			}
			if len(customLadder) == 0 {
				return false
			}
		}
		probeBuckets := bc
		if pop.HasLiveCatalog {
			evalModels = models
		} else {
			probeBuckets = nil
		}
		nextAlias, nextEnum, nextLabel, _, _, fb3P, ok := SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: mem.ModelEnum, CurrentLabel: mem.ModelLabel, CurrentRequested: mem.ModelRequested, Role: mem.Role, QuotaClass: mem.QuotaClass,
			MaxRank: maxRank, JumpToCeiling: true, RequireStrictCrossFamily: ls.aggregate.RequireStrictCrossFamily(), AvoidCheckpoints: avoidCheckpoints,
			CustomLadder: customLadder, Models: evalModels, Buckets: probeBuckets, ModelProfile: driverModelProfile(m.ls), Congestion: cong,
			GuideAllowed: guideFn, ModelsExplicit: pop.HasLiveCatalog && hadInputModels,
		})
		return ok && isAllowedCand(nextEnum, nextLabel, nextAlias, fb3P)
	}
}

func lastDissentSummaryLocked(rec *TaskRecord, latestCaller, latestAssessment string) string {
	var notes []string
	if rec != nil {
		for _, rev := range rec.Reviews {
			if rev.Dissent {
				notes = append(notes, fmt.Sprintf("@%s: %s", rev.Witness, truncateText(rev.Assessment, maxReworkDissentAssessmentLen)))
			}
		}
	}
	if len(notes) == 0 && strings.TrimSpace(latestAssessment) != "" {
		notes = append(notes, fmt.Sprintf("@%s: %s", latestCaller, truncateText(latestAssessment, maxReworkDissentAssessmentLen)))
	}
	return strings.Join(notes, "; ")
}

func (m *Manager) recordPrecheckTelemetryLocked(ls *liveSwarm, taskName, memberName, costTier, family, op string, wtuAvoided float64, now time.Time) {
	if m == nil || m.bucketCtrl == nil {
		return
	}
	_, pcEval := m.IsExperimentEnabledFast("flash_precheck_witness", ls.aggregate.SwarmID()+":"+taskName)
	var bid string
	var bucketPct, hrsToReset float64
	if dm := ls.aggregate.Member(memberName); dm != nil {
		bid = m.memberBucketID(dm)
		bucketPct, hrsToReset = m.bucketTelemetrySnapshot(bid, now)
	}
	m.RecordRoutingDecisionTelemetry(ls.aggregate.SwarmID(), taskName, memberName, RoleVerifier, costTier, "", CascadeDecision{
		BucketID: bid, Family: family, Operator: op, TelemetryReason: op, BucketPct: bucketPct, HoursToReset: hrsToReset, WTUAvoidedEst: wtuAvoided, Cascaded: true,
	}, pcEval.ExperimentID, pcEval.Arm)
}

func (m *Manager) handlePrecheckDeferredWitnessesLocked(ls *liveSwarm, rec *TaskRecord, caller, taskName, witFamily string, effectiveDissent bool, entrySeq uint64, now time.Time, extraOut *[]deferredPrecheckWakeExtra) []wakeRequest {
	if m == nil {
		return nil
	}
	precheckSwarmID := ls.aggregate.SwarmID()
	var defNames []string
	var peekEnt *precheckDeferredEntry
	if !effectiveDissent {
		var hasDef bool
		if peekEnt, hasDef = m.peekDeferredPrecheckWitnesses(precheckSwarmID, taskName, rec.Generation); hasDef {
			defNames = peekEnt.witnessNames
		}
	}
	revWits := make([]string, len(rec.Reviews))
	revDiss := make([]bool, len(rec.Reviews))
	for i, rv := range rec.Reviews {
		revWits[i], revDiss[i] = rv.Witness, rv.Dissent
	}
	preOut, pErr := reviewsettle.TryAppEvalPrecheckDeferredState(rec.RequiredWitnesses, defNames, revWits, revDiss, effectiveDissent)
	if pErr != nil || preOut.ErrCode != 0 {
		log.Printf("[swarm] precheck deferred evaluation rejected for %s/%s: err=%v code=%d", precheckSwarmID, taskName, pErr, preOut.ErrCode)
		return nil
	}
	if preOut.CatchOnDissent {
		if defEnt, popped := m.popDeferredPrecheckWitnesses(precheckSwarmID, taskName, rec.Generation); popped {
			m.markPrecheckCaught(precheckSwarmID, taskName, defEnt.wtuAvoidedEst)
			m.recordPrecheckTelemetryLocked(ls, taskName, caller, rec.CostTier, witFamily, "flash_precheck_caught", defEnt.wtuAvoidedEst, now)
		}
		return nil
	}
	if !preOut.WakeDeferred || peekEnt == nil {
		return nil
	}
	poppedEnt, popped := m.popDeferredPrecheckWitnesses(precheckSwarmID, taskName, rec.Generation)
	if !popped {
		return nil
	}
	dig, artSlot, _ := primaryTaskArtifact(rec)
	if dig == "" {
		dig = poppedEnt.artDigest
	}
	if artSlot == "" {
		artSlot = nonEmpty(poppedEnt.artSlot, "output")
	}
	artSize := poppedEnt.artSize
	if ref, ok := rec.Artifacts[artSlot]; artSize <= 0 && ok {
		artSize = int64(ref.Size)
	}
	outcomeStr := nonEmpty(string(rec.ReportOutcome), string(nex.WorkCompleted))
	var precheckWakes []wakeRequest
	var extraExec, extraRemote []*MemberRecord
	var startedWitnesses []string
	var deferredBusyWitnesses []string
	ctrl := m.TurnLoop()
	cascadedDeferred := false
	for _, dn := range poppedEnt.witnessNames {
		if slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == dn }) {
			continue
		}
		wm := ls.aggregate.Member(dn)
		if wm == nil || wm.State == MemberStateKilled {
			continue
		}
		if wm.Transport == TransportComlink {
			prevWM := cloneMember(wm)
			if m.maybeCascadeRemoteVerifierForDispatchLocked(ls, wm, taskName) {
				cascadedDeferred, wm = true, cmp.Or(ls.aggregate.Member(dn), wm)
				if !ls.reviewEligibilityLocked(wm, rec).Allowed {
					wm = restoreMemberModelForTaskLocked(ls, prevWM, rec, now)
				}
			}
			if wm == nil || !ls.reviewEligibilityLocked(wm, rec).Allowed {
				continue
			}
			extraRemote = append(extraRemote, cloneMember(wm))
			startedWitnesses = append(startedWitnesses, dn)
			continue
		}
		if wm.Transport == TransportExec || activeconv.IsExecConvID(wm.ConversationID) {
			if m.execProcesses.Load() != nil && slices.Contains(rec.RequiredWitnesses, dn) && ls.reviewEligibilityLocked(wm, rec).Allowed {
				extraExec = append(extraExec, wm)
				startedWitnesses = append(startedWitnesses, dn)
			}
			continue
		}
		if !ls.reviewEligibilityLocked(wm, rec).Allowed {
			continue
		}
		if ctrl != nil && isTurnLoopManagedLocalVerifier(wm) && m.hasActiveExperimentReviewWindowLocked(ls, wm.ConversationID) {
			deferredBusyWitnesses = append(deferredBusyWitnesses, dn)
			continue
		}
		prevWM := cloneMember(wm)
		if m.maybeCascadeLocalVerifierForDispatchLocked(ls, wm, taskName) {
			cascadedDeferred, wm = true, cmp.Or(ls.aggregate.Member(dn), wm)
			if !ls.reviewEligibilityLocked(wm, rec).Allowed {
				wm = restoreMemberModelForTaskLocked(ls, prevWM, rec, now)
			}
		}
		revDec := ls.reviewEligibilityLocked(wm, rec)
		if !revDec.Allowed {
			continue
		}
		actionHint := fmt.Sprintf("- Review task %q (assignee=@%s, outcome=%s, sha256=%s, %d bytes): %s | Criteria: %s -> call `nex_artifact_read(swarm_id=%q, task_name=%q)` then `nex_witness_review(swarm_id=%q, task_name=%q, dissent=false|true, assessment=\"...\")`.",
			taskName, rec.Assignee, outcomeStr, dig, artSize, truncateText(rec.ReportSummary, 160), formatWakeAcceptanceCriteria(ls, taskName, rec.AcceptanceCriteria, maxWakeTaskTextLen), precheckSwarmID, taskName, precheckSwarmID, taskName)
		if poppedEnt.hasScriptum {
			actionHint += fmt.Sprintf(" Use `nex_workspace(action=\"scriptum_read\", swarm_id=%q, task_name=%q)` to replay the submitted patch before review. The checkout still contains the base file.", precheckSwarmID, taskName)
		}
		if slices.Contains(rec.RequiredWitnesses, dn) && revDec.Allowed {
			actionHint += revDec.Advice.Prompt()
		}
		actionHint += ls.formatSplitCalibrationForWitnessLocked(rec, dn)
		actionHint += buildLocalWitnessReviewSuffixLocked(ls, rec)
		if wk, ok := newCommitmentWake(precheckSwarmID, dn, wm, entrySeq, fmt.Sprintf("pre-check passed; review requested on task %q (digest %.12s)", taskName, dig), actionHint, true, false); ok {
			precheckWakes = append(precheckWakes, wk)
			startedWitnesses = append(startedWitnesses, dn)
			if ctrl != nil && isTurnLoopManagedLocalVerifier(wm) {
				ctrl.markReviewWitnessDispatched(precheckSwarmID, taskName, rec.Generation, dn)
			}
		}
	}
	if len(startedWitnesses) == 0 && len(deferredBusyWitnesses) == 0 {
		return nil
	}
	if len(deferredBusyWitnesses) > 0 && ctrl != nil {
		ctrl.recordDeferredReviewWitnesses(precheckSwarmID, taskName, rec.Generation, deferredBusyWitnesses)
	}
	m.startExperimentReviewsLocked(ls, rec, startedWitnesses)
	if cascadedDeferred {
		m.scheduleDirtyFlushLocked(ls)
	}
	if extraOut != nil && (len(extraRemote) > 0 || len(extraExec) > 0) {
		*extraOut = append(*extraOut, deferredPrecheckWakeExtra{
			ls: ls, swarmID: precheckSwarmID, taskCp: rec, artDigest: dig, artSlot: artSlot,
			rawBytes: poppedEnt.reportBytes, remote: extraRemote, exec: extraExec,
		})
	}
	wakeFam := "anthropic"
	if dm := ls.aggregate.Member(poppedEnt.witnessNames[0]); dm != nil {
		wakeFam = nonEmpty(witnessModelFamily(dm), "anthropic")
	}
	m.recordPrecheckTelemetryLocked(ls, taskName, poppedEnt.witnessNames[0], rec.CostTier, wakeFam, "flash_precheck_wake", 0, now)
	return precheckWakes
}

func appendAutoSettleAcceptWakesLocked(ls *liveSwarm, wakes []wakeRequest, taskName, wakeAfter string) []wakeRequest {
	if wakeAfter == "swarm_complete" {
		if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil && coordMem.State != MemberStateKilled && coordMem.ConversationID != "" {
			eff := ls.aggregate.EffectiveTaskStats()
			reason, prompt := fmt.Sprintf("all %d/%d tasks auto-settled", eff.Accepted, eff.EffectiveTotal), fmt.Sprintf("- SWARM COMPLETE: all %d tasks are now terminal (latest auto-accepted: %q). Inspect outputs and close via `nex_worker_manage(action=\"finish\", status=\"completed\", kill_members=true)`.", eff.EffectiveTotal, taskName)
			if eff.Skipped > 0 {
				reason = fmt.Sprintf("all %d/%d effective tasks auto-settled (%d skipped/cancelled)", eff.Accepted, eff.EffectiveTotal, eff.Skipped)
				prompt = fmt.Sprintf("- SWARM COMPLETE: all %d effective tasks are now terminal (%d skipped/cancelled; latest auto-accepted: %q). Inspect outputs and close via `nex_worker_manage(action=\"finish\", status=\"completed\", kill_members=true)`.", eff.EffectiveTotal, eff.Skipped, taskName)
			}
			if wk, ok := newCommitmentWake(ls.aggregate.SwarmID(), RoleCoordinator, coordMem, ls.aggregate.BoardSeq(), reason, prompt, true, false); ok {
				wakes = append(wakes, wk)
			}
		}
	} else if wakeAfter == "check_stalled_rejected" {
		wakes = ls.appendSwarmRejectedWakeIfStalledLocked(wakes, taskName, "auto-accepted")
		wakes = ls.appendSwarmHeldWakeIfStalledLocked(wakes, taskName, "auto-accepted")
	}
	return wakes
}

func (m *Manager) settleExhaustedIncompleteLocked(ls *liveSwarm, rec *TaskRecord, caller, taskName, assessment string, route reviewsettle.F5ReviewAutoSettleOut, now time.Time, deferPersist bool, opTok uint64) (*TaskRecord, []wakeRequest, []string, error, bool) {
	if m == nil || rec == nil || rec.Status != TaskStatusReviewed {
		return rec, nil, nil, nil, false
	}
	exhaustSummary := fmt.Sprintf("Task %q exhausted max_auto_rework=%d after blocking dissent from @%s", taskName, route.MaxRework, caller)
	if route.IsInfraRetry {
		exhaustSummary = fmt.Sprintf("Task %q exhausted infra_retry_budget=%d after infrastructure/remote failure on @%s", taskName, route.InfraBudget, caller)
	}
	lastDissent := lastDissentSummaryLocked(rec, caller, assessment)
	incompleteReason := exhaustSummary
	if lastDissent != "" {
		incompleteReason += " | Last dissent: " + lastDissent
	}
	evID, prevAssignee := fmt.Sprintf("rework-exhausted-%s-g%d-%d", taskName, rec.Generation, ls.aggregate.BoardSeq()), rec.Assignee
	settledRec, _, resWakes, resAffected, resErr := m.resolveTaskLocked(ls, RoleCoordinator, ResolveTaskRequest{
		SwarmID: ls.aggregate.SwarmID(), TaskName: taskName, Outcome: "incomplete", Reason: incompleteReason,
		PartialNote: truncateText(nonEmpty(lastDissent, exhaustSummary), 600), AutoSettled: true, reworkExhausted: true,
	}, false, false, deferPersist, opTok)
	if errors.Is(resErr, ErrSettlementOutcomeUnknown) || errors.Is(resErr, ErrClaimOutcomeUnknown) {
		return nil, resWakes, resAffected, resErr, true
	}
	ls.aggregate.AppendAttention(AttentionEvent{ID: evID, Timestamp: now, MemberName: prevAssignee, TaskName: taskName, Kind: EscalationKindReworkExhausted, Summary: exhaustSummary, Detail: truncateText(nonEmpty(lastDissent, assessment), 400)})
	m.jevEnqueueAttentionResolvedLocked(ls, evID, EscalationKindReworkExhausted, taskName, false)
	if resErr != nil {
		log.Printf("[swarm] auto-settle incomplete failed for %s/%s (gen %d): %v", ls.aggregate.SwarmID(), taskName, rec.Generation, resErr)
		return rec, nil, nil, nil, false
	}
	auditEntry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind: BoardKindSystem, Action: EscalationKindReworkExhausted, Author: RoleCoordinator, Mentions: []string{RoleCoordinator}, TaskName: taskName, Channel: "task:" + taskName,
		Text: truncateText(fmt.Sprintf("%s; auto-settled incomplete. Next: inspect diagnostics and re-split into smaller tasks (nex_task_mutate), reassign to a different worker/agent, or renegotiate via nex_task_resolve(disposition=\"renegotiate\", successor_specs=[...]).", incompleteReason), maxReviewBoardTextLen),
		Head: settledRec.ResultHash,
		Meta: map[string]string{
			"assignee": prevAssignee, "generation": fmt.Sprintf("%d", settledRec.Generation), "code_rework": fmt.Sprintf("%d", settledRec.CodeReworkCount),
			"infra_retries": fmt.Sprintf("%d", settledRec.InfraRetryCount), "final_reheat_used": fmt.Sprintf("%t", settledRec.FinalReheatGranted),
			"outcome": "incomplete", "auto_settled": "true", "channel": "task:" + taskName,
		},
	})
	if !deferPersist {
		m.scheduleDirtyFlushLocked(ls)
	}
	if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil && coordMem.State != MemberStateKilled && coordMem.ConversationID != "" {
		nextSteps := fmt.Sprintf("- REWORK EXHAUSTED -> AUTO-SETTLED INCOMPLETE on %q (gen=%d, assignee=@%s, final_reheat_used=%t): %s -> Next: re-split into smaller tasks (`nex_task_mutate(swarm_id=%q, ...)` / child swarm), reassign to a different worker/agent, or renegotiate via replacement tasks (`nex_task_resolve` `disposition=\"renegotiate\"` + `successor_specs`).",
			taskName, settledRec.Generation, prevAssignee, settledRec.FinalReheatGranted, truncateText(incompleteReason, 260), ls.aggregate.SwarmID())
		if ls.allTasksTerminalLocked() && !ls.hasOpenAccordsLocked() {
			nextSteps += fmt.Sprintf(" (All %d effective tasks are now terminal: add replacement tasks or close via `nex_worker_manage(action=\"finish\", status=\"partial\", kill_members=true)`.)", ls.aggregate.EffectiveTaskStats().EffectiveTotal)
		}
		if wk, ok := newCommitmentWake(ls.aggregate.SwarmID(), RoleCoordinator, coordMem, cmp.Or(auditEntry.Seq, ls.aggregate.BoardSeq()), fmt.Sprintf("task %q exhausted rework budget; auto-settled incomplete", taskName), nextSteps, true, false); ok {
			resWakes = append(resWakes, wk)
		}
	}
	resWakes = ls.appendSwarmHeldWakeIfStalledLocked(resWakes, taskName, "auto-settled incomplete")
	return settledRec, resWakes, resAffected, nil, true
}

func buildCoordReviewWakeLocked(ls *liveSwarm, rec *TaskRecord, coordMem *MemberRecord, caller, taskName, verdictLabel, assessment string, entrySeq uint64, route reviewsettle.F5ReviewAutoSettleOut, autoSettleErr error) (wakeRequest, bool) {
	var actionHint string
	nRev, nReq, sid, trimAss := len(rec.Reviews), len(rec.RequiredWitnesses), ls.aggregate.SwarmID(), truncateText(assessment, 180)
	switch route.CoordWakeMode {
	case "spec_defect":
		actionHint = fmt.Sprintf("- SPEC DEFECT RENEGOTIATION on %q (gen=%d, %d/%d reviewed; @%s %s): %s -> resolve via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"reject\", disposition=\"renegotiate\", successor_specs=[...], reason=\"...\")` (or `disposition=\"refuse\"`).", taskName, rec.Generation, nRev, nReq, caller, verdictLabel, trimAss, sid, taskName)
	case "block_fast_dissent", "all_reviewed_dissent":
		base, body := "BLOCK_FAST DISSENT", fmt.Sprintf("%%q (gen=%d, %d/%d reviewed; @%s dissented under block_fast): %s -> resolve immediately via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"reject\", auto_reclaim=true, reason=\"...\")` (no need to wait for remaining witnesses).", rec.Generation, nRev, nReq, caller, trimAss, sid, taskName)
		if route.CoordWakeMode == "all_reviewed_dissent" {
			base, body = "BLOCKING DISSENT", fmt.Sprintf("%%q (gen=%d, %d/%d witness reviews complete; latest @%s %s): %s -> resolve via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"reject\", auto_reclaim=true, reason=\"...\")`.", rec.Generation, nRev, nReq, caller, verdictLabel, trimAss, sid, taskName)
		}
		prefix := base
		if ls.aggregate.AutoSettle() && autoSettleErr != nil {
			prefix = fmt.Sprintf("ESCALATED %s (auto-rework could not start: %s)", base, truncateText(autoSettleErr.Error(), 160))
		} else if route.EscalatedPrefixMode == 2 {
			prefix = fmt.Sprintf("ESCALATED %s (exceeded infra_retry_budget=%d)", base, route.InfraBudget)
		} else if route.EscalatedPrefixMode == 3 {
			prefix = fmt.Sprintf("ESCALATED %s (exceeded max_auto_rework=%d)", base, route.MaxRework)
		}
		actionHint = fmt.Sprintf("- %s on "+body, prefix, taskName)
	case "ready_accept":
		actionHint = fmt.Sprintf("- Task %q ready to finalize (%d/%d witness reviews complete, latest @%s APPROVED) -> resolve via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"accept\", reason=\"...\")` (or batch `accept_all_reviewed=true`).", taskName, nRev, nReq, caller, sid, taskName)
	case "early_blocking_dissent":
		actionHint = fmt.Sprintf("- EARLY BLOCKING DISSENT by @%s on %q (gen=%d, %d/%d reviewed; still awaiting %s): %s -> wait for remaining witness(es) before `nex_task_resolve(swarm_id=%q, outcome=\"reject\")` (Nexum requires all RequiredWitnesses before resolve), or abort early via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"incomplete\", reason=\"...\")`.", caller, taskName, rec.Generation, nRev, nReq, strings.Join(missingRequiredWitnesses(rec), ", "), truncateText(assessment, 160), sid, sid, taskName)
	default:
		return wakeRequest{}, false
	}
	if autoSettleErr != nil {
		actionHint += fmt.Sprintf(" [auto-settle failed: %s]", truncateText(autoSettleErr.Error(), 240))
	}
	return newCommitmentWake(sid, RoleCoordinator, coordMem, entrySeq, fmt.Sprintf("witness @%s %s on task %q", caller, verdictLabel, taskName), actionHint, route.UrgentWake || autoSettleErr != nil, route.FanInWake && autoSettleErr == nil)
}
