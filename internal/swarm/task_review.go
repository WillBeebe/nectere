package swarm

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nectere/internal/swarm/reviewpolicy"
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

type reviewDecisionEvent struct {
	swarmID          string
	effectiveDissent bool
	dissentTriage    *decisions.DissentTriageInput
	dagReflex        *decisions.DAGReflexInput
}

func (m *Manager) snapshotReviewDecisionEventLocked(
	ls *liveSwarm,
	rec *TaskRecord,
	caller string,
	req WitnessReviewRequest,
	revRec ReviewRecord,
	effectiveDissent, isBlockPolicy bool,
	settlement reviewpolicy.Settlement,
) reviewDecisionEvent {
	ev := reviewDecisionEvent{effectiveDissent: effectiveDissent}
	if m == nil || ls == nil || !ls.aggregate.Hydrated() || rec == nil {
		return ev
	}
	wantDissent := effectiveDissent && isBlockPolicy
	wantSpecDefect := rec.ReportOutcome == nex.WorkSpecDefect
	if !wantDissent && !wantSpecDefect {
		return ev
	}
	sid := ls.aggregate.SwarmID()
	ev.swarmID = sid
	if wantDissent {
		ev.dissentTriage = &decisions.DissentTriageInput{
			SwarmID:             sid,
			TaskName:            rec.Name,
			DissentPolicy:       rec.DissentPolicy,
			Witness:             caller,
			Worker:              rec.Assignee,
			ReviewSeverity:      string(revRec.ReviewSeverity),
			Assessment:          req.Assessment,
			ChallengeAssessment: strings.TrimSpace(req.ChallengeAssessment),
			ReportSummary:       rec.ReportSummary,
			Generation:          rec.Generation,
		}
	}
	trigger := "witness_dissent"
	switch {
	case wantSpecDefect:
		trigger = "spec_defect_reported"
	case settlement == reviewpolicy.Exhausted:
		trigger = "rework_exhausted"
	}
	downstream := 0
	activeNodes := 0
	tasks := ls.aggregate.Tasks()
	for _, ot := range tasks {
		if ot == nil {
			continue
		}
		if ot.Status == TaskStatusActive {
			activeNodes++
		}
		if ot.Name != rec.Name {
			for _, d := range ot.PendingDeps {
				if d.TaskName == rec.Name {
					downstream++
					break
				}
			}
		}
	}
	snap := ls.snapshotLocked()
	kahnDepth := ComputeDAGTopology(snap, nil).DAGDepth
	maxRework, _ := effectiveReworkBudgetsLocked(ls)
	ev.dagReflex = &decisions.DAGReflexInput{
		RunID:                sid,
		NodeID:               rec.Name,
		NodeName:             rec.Name,
		Agent:                caller,
		SwarmGoal:            ls.aggregate.GoalPurpose(),
		TriggerEvent:         trigger,
		TaskSummary:          rec.Purpose,
		ErrorMessage:         req.Assessment,
		PartialOutput:        rec.ReportSummary,
		Attempt:              int(max(1, rec.Generation)),
		MaxRetries:           maxRework,
		DownstreamCount:      downstream,
		ActiveNodes:          activeNodes,
		TotalNodes:           ls.aggregate.TaskCount(),
		DAGDepth:             ls.depth,
		KahnDepth:            kahnDepth,
		GraphDifficultyPrior: rec.GraphDifficultyPrior,
	}
	return ev
}

func (m *Manager) dispatchReviewDecisionEvents(events []reviewDecisionEvent) {
	if m == nil || len(events) == 0 {
		return
	}
	hasJev := m.JevRunner() != nil
	for _, ev := range events {
		if ev.swarmID == "" {
			continue
		}
		// jev_hooks already emits correlated dissent_triage and dag_reflex advisories when JevRunner is attached.
		if ev.dissentTriage != nil && !hasJev {
			m.TriggerDissentTriageAsync(ev.swarmID, *ev.dissentTriage)
		}
		if ev.dagReflex != nil && !hasJev {
			m.TriggerDAGReflexAsync(ev.swarmID, *ev.dagReflex)
		}
	}
}

func (m *Manager) witnessReviewLocked(ls *liveSwarm, caller string, req WitnessReviewRequest, deferPersist bool, extraOut *[]deferredPrecheckWakeExtra) (*TaskRecord, []wakeRequest, []string, []siblingWitnessCancel, reviewDecisionEvent, error) {
	var emptyDec reviewDecisionEvent
	if req.Attestation != nil && strings.TrimSpace(req.Attestation.MetadataHash) != "" {
		return nil, nil, nil, nil, emptyDec, errors.New("attestation.metadata_hash is server-computed and cannot be supplied by caller")
	}
	taskName := sanitizeName(req.TaskName)
	challengeText := strings.TrimSpace(req.ChallengeAssessment)
	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok {
		return nil, nil, nil, nil, emptyDec, fmt.Errorf("task %q not found", req.TaskName)
	}
	if member := ls.aggregate.Member(caller); member != nil && member.Transport == TransportExec && m.execProcesses.Load() != nil {
		if !m.executableWitness(member) || req.ExpectedReportHash == "" {
			return nil, nil, nil, nil, emptyDec, errors.New("managed review requires a signed witness extension and expected report hash")
		}
	}
	if req.ExpectedReportHash != "" && req.ExpectedReportHash != rec.ReportHash {
		return nil, nil, nil, nil, emptyDec, errors.New("review belongs to a previous report")
	}
	if err := reviewpolicy.ValidateAssignment(rec, caller); err != nil {
		return nil, nil, nil, nil, emptyDec, err
	}
	deliver := func() (localReceipt, error) {
		return ls.coordinateLocked(nil, localCommand{
			Op: "witness_review", From: caller, TaskID: rec.TaskID, Generation: rec.Generation,
			ProtocolID: rec.ProtocolID, ReportHash: rec.ReportHash, Request: req,
		}, req.CallerConvID, rec)
	}

	existingIdx := slices.IndexFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == caller })
	if existingIdx >= 0 {
		challengeTok, challengeOwned, reserveErr := ls.acquireTaskOpLocked(taskName, 0)
		if reserveErr != nil {
			return nil, nil, nil, nil, emptyDec, reserveErr
		}
		defer ls.releaseTaskOpLocked(taskName, challengeTok, challengeOwned)
		delivery, err := deliver()
		if err != nil {
			return nil, nil, nil, nil, emptyDec, err
		}
		now := time.Now().UTC()
		if m != nil {
			now = m.nowForLineage().UTC()
		}
		next, challengeErr := ls.aggregate.CommitChallenge(taskName, lifecycle.VersionOf(rec), challengeTok, caller, challengeText, maxWitnessChallengeExchangesPerGen, now)
		if challengeErr != nil {
			return nil, nil, nil, nil, emptyDec, challengeErr
		}
		rec = next
		ls.aggregate.Touch(now)
		_, _ = ls.aggregate.TouchMember(lifecycle.ObserveEnrollment(ls.aggregate.Member(caller)), now)
		ls.dirtySet.MarkMeta()
		ls.dirtySet.MarkTask(taskName)
		ls.dirtySet.MarkMember(caller)
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindChat,
			Action:   "witness_challenged",
			Author:   caller,
			TaskName: taskName,
			Channel:  "witness:" + taskName,
			Text:     truncateText(fmt.Sprintf("Witness @%s challenge on split verdict for %q (gen %d): %s", caller, taskName, rec.Generation, challengeText), maxReviewBoardTextLen),
			Meta: delivery.meta(map[string]string{
				"silent":    "true",
				"channel":   "witness:" + taskName,
				"challenge": "true",
			}),
		})
		if !deferPersist {
			m.scheduleDirtyFlushLocked(ls)
		}
		return rec, nil, nil, nil, emptyDec, nil
	}

	if strings.TrimSpace(req.Assessment) == "" {
		return nil, nil, nil, nil, emptyDec, errors.New("assessment is required for witness review")
	}
	if challengeText != "" {
		if rec.ChallengeCount >= maxWitnessChallengeExchangesPerGen {
			return nil, nil, nil, nil, emptyDec, fmt.Errorf("witness challenge cap (%d exchange per generation) already reached for task %q (gen %d)", maxWitnessChallengeExchangesPerGen, taskName, rec.Generation)
		}
		if !slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Dissent != req.Dissent }) {
			return nil, nil, nil, nil, emptyDec, fmt.Errorf("challenge_assessment requires a split witness verdict on task %q", taskName)
		}
	}
	callerMem := ls.aggregate.Member(caller)
	assigneeMem := ls.aggregate.Member(rec.Assignee)
	identityFacts := reviewpolicy.IdentityFacts{}
	if callerMem != nil {
		identityFacts.Role = callerMem.Role
		identityFacts.RestrictedRole = callerMem.Role == RolePlanner || IsAttenuatedSubRole(callerMem.Role)
		identityFacts.CrossTreeDisjoint = ls.isCrossTreeWitnessDisjointLocked(caller, callerMem.PublicID, callerMem.ConversationID, assigneeMem)
	}
	if err := reviewpolicy.ValidateIdentity(taskName, caller, identityFacts); err != nil {
		return nil, nil, nil, nil, emptyDec, err
	}
	effProtoVer, normSeverity, policyErr := reviewpolicy.NormalizeGradedInput(reviewpolicy.GradedInput{
		RequestedVersion: req.ProtocolVersion, TaskVersion: rec.ProtocolVersion, SwarmVersion: ls.aggregate.ProtocolVersion(),
		Severity: req.ReviewSeverity, Score: req.ReviewScore, ChallengeDigest: req.ChallengeDigest, Dissent: req.Dissent,
	})
	if policyErr != nil {
		return nil, nil, nil, nil, emptyDec, policyErr
	}

	opTok, opOwned, opErr := ls.acquireTaskOpLocked(taskName, 0)
	if opErr != nil {
		return nil, nil, nil, nil, emptyDec, opErr
	}
	defer ls.releaseTaskOpLocked(taskName, opTok, opOwned)

	witVault := ls.memberVaultLocked(caller)
	if witVault == nil {
		return nil, nil, nil, nil, emptyDec, fmt.Errorf("witness @%s keyvault missing", caller)
	}
	witPub, ok, err := witVault.PublicKey(caller)
	if err != nil || !ok {
		return nil, nil, nil, nil, emptyDec, fmt.Errorf("witness @%s identity missing", caller)
	}
	delivery, err := deliver()
	if err != nil {
		return nil, nil, nil, nil, emptyDec, err
	}
	witFamily := ""
	if callerMem != nil {
		witFamily = strings.ToLower(strings.TrimSpace(nonEmpty(callerMem.ModelFamily, inferModelFamily(callerMem.ModelLabel, callerMem.ModelEnum, callerMem.ModelRequested))))
	}
	stageID := nonEmpty(rec.CausalStageID, taskName)
	taskProtoID := rec.ProtocolID
	taskPurpose := rec.Purpose
	dissentPolicy := rec.DissentPolicy
	assigneeName := rec.Assignee
	codexAssignee := assigneeMem != nil && m.isCodexMember(assigneeMem)
	refreshCodexModels := codexAssignee && !assigneeMem.ExplicitModelPin && ls.aggregate.AutoSettle() && ls.aggregate.AutoEscalate()
	assigneeModel := lifecycle.ObserveMemberModel(assigneeMem)
	assigneePubID := ""
	workerFamily := ""
	if assigneeMem != nil {
		assigneePubID = strings.TrimSpace(assigneeMem.PublicID)
		workerFamily = strings.ToLower(strings.TrimSpace(nonEmpty(assigneeMem.ModelFamily, inferModelFamily(assigneeMem.ModelLabel, assigneeMem.ModelEnum, assigneeMem.ModelRequested))))
	}
	reqWitsCopy := slices.Clone(rec.RequiredWitnesses)
	swarmID := ls.aggregate.SwarmID()
	coordPubCopy := nex.Public{}
	if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil {
		if cp, cOK, _ := ls.vault.PublicKey(RoleCoordinator); cOK {
			coordPubCopy = cp
		}
	}
	var deciderPubCopy nex.Public
	if hasSubleaseOrDelegationLineage(ls.aggregate.Metadata(), rec.Lease != nil && rec.Lease.ParentLease != nil) {
		if dp, dOK, dErr := ls.vault.PublicKey(subleaseDeciderVaultKey); dErr == nil && dOK {
			deciderPubCopy = dp
		}
	}
	witPubByName := make(map[string]nex.Public, len(reqWitsCopy)+1)
	witPubByName[caller] = witPub
	for _, wn := range reqWitsCopy {
		if wp, wOK, _ := ls.memberVaultLocked(wn).PublicKey(wn); wOK {
			witPubByName[wn] = wp
		}
	}
	var workerPubCopy nex.Public
	if assigneeName != "" {
		if wp, wOK, _ := ls.vault.PublicKey(assigneeName); wOK {
			workerPubCopy = wp
			if assigneePubID == "" {
				assigneePubID = wp.ID()
			}
		}
	}
	if err := ls.checkLatentOversightLocked(stageID, witPub.ID(), nex.StageRoleReviewer, assigneePubID); err != nil {
		return nil, nil, nil, nil, emptyDec, err
	}

	h := rec.AttemptHeight
	if h >= rec.ReturnByHeight {
		h = rec.ReturnByHeight - 1
	}
	assessHash := nex.Hash(req.Assessment)
	revAtt := buildExecutionAttestation(callerMem, req.Attestation)
	reviewerGuide := reviewGuide(callerMem, rec)
	if req.Attestation != nil && req.Attestation.ModelID != "" {
		reviewerGuide = modelGuideAdvice(modelGuideWork(RoleVerifier, rec.CostTier, true), req.Attestation.ModelID)
	}
	if callerMem.Transport == TransportExec {
		reviewerGuide.Allowed = false
	}
	protoID := rec.ProtocolID
	scope := rec.Scope
	gen := rec.Generation
	reportHash := rec.ReportHash
	reportSummary := rec.ReportSummary
	expectedVersion := lifecycle.VersionOf(rec)
	reviewCommit := lifecycle.ReviewCommit{TaskName: taskName, Caller: caller, ProtocolID: protoID, ActorID: witPub.ID(), Scope: scope, ReportHash: reportHash, AssessmentHash: assessHash, Generation: gen, Height: h, Dissent: req.Dissent, Attestation: revAtt}
	journalReview, journalErr := m.beginJournaledReviewLocked(ls, reviewCheckpoint{Version: 1, Expected: expectedVersion,
		Member: lifecycle.MemberIdentity{Name: caller, ConversationID: callerMem.ConversationID, PublicID: callerMem.PublicID, CreatedAt: callerMem.CreatedAt}, Commit: reviewCommit,
		Record: ReviewRecord{ModelGuide: reviewerGuide, Witness: caller, WitnessID: witPub.ID(), Dissent: req.Dissent, Assessment: req.Assessment, ChallengeAssessment: challengeText,
			AssessmentHash: assessHash, Attestation: revAtt, ModelFamily: witFamily, ProtocolVersion: effProtoVer,
			ReviewSeverity: normSeverity, ReviewScore: req.ReviewScore, ChallengeDigest: strings.TrimSpace(req.ChallengeDigest)},
	})
	if journalErr != nil {
		if journalReview != nil {
			journalErr = ls.retainReviewLocked(journalReview, opTok, journalErr)
		}
		return nil, nil, nil, nil, emptyDec, journalErr
	}

	// Release ls.mu for protocol and host I/O while inFlightOps[taskName] serializes this task.
	ls.mu.Unlock()
	var head string
	var reviewReceipt lifecycle.ReviewReceipt
	var ioErr error
	var v3ReviewMeta *v3WitnessReviewResult
	effectiveDissent := req.Dissent
	if effProtoVer == ProtocolVersionV3 {
		var v3Err error
		v3ReviewMeta, v3Err = m.prepareAndRecordV3WitnessReview(ls, v3WitnessReviewParams{
			swarmID:         swarmID,
			caller:          caller,
			witVault:        witVault,
			witPub:          witPub,
			witFamily:       witFamily,
			workerPub:       workerPubCopy,
			workerPubID:     assigneePubID,
			workerFamily:    workerFamily,
			coordPub:        coordPubCopy,
			deciderPub:      deciderPubCopy,
			witPubByName:    witPubByName,
			reqWitnesses:    reqWitsCopy,
			taskName:        taskName,
			taskPurpose:     taskPurpose,
			protoID:         taskProtoID,
			stageID:         stageID,
			generation:      int(gen),
			reportHash:      reportHash,
			reportSummary:   reportSummary,
			dissentPolicy:   dissentPolicy,
			dissent:         req.Dissent,
			severity:        normSeverity,
			score:           req.ReviewScore,
			assessment:      req.Assessment,
			challengeDigest: req.ChallengeDigest,
		})
		if v3Err != nil {
			ioErr = v3Err
		} else if v3ReviewMeta != nil && v3ReviewMeta.blocking {
			effectiveDissent = true
		}
	}
	var liveCodexModels []lsclient.ModelInfo
	if ioErr == nil && refreshCodexModels && (effectiveDissent || slices.ContainsFunc(rec.Reviews, func(review ReviewRecord) bool { return review.Dissent })) {
		liveCodexModels = m.refreshCodexRecoveryModels()
	}
	if ioErr == nil {
		stores, _, releaseStores, sErr := ls.residency.Acquire()
		if sErr != nil {
			ioErr = fmt.Errorf("acquire swarm stores for review %q: %w", taskName, sErr)
		} else {
			reviewCommit.Dissent = effectiveDissent
			reviewReceipt, ioErr = (commitment.ReviewAdapter{Protocols: stores.Protocols, Witness: memberSigner{witVault, caller}}).CommitReview(reviewCommit)
			head = reviewReceipt.Head
			releaseStores()
			if ioErr == nil {
				ls.recordGuideOutcome(reviewObservation(reviewerGuide, gen, effectiveDissent), head)
			}
		}
	}
	ls.mu.Lock()
	if ioErr != nil {
		if journalReview != nil {
			ioErr = ls.retainReviewLocked(journalReview, opTok, ioErr)
		}
		return nil, nil, nil, nil, emptyDec, ioErr
	}
	now := time.Now().UTC()
	if m != nil {
		now = m.nowForLineage().UTC()
	}
	revRec := ReviewRecord{
		ModelGuide:          reviewerGuide,
		Witness:             caller,
		WitnessID:           witPub.ID(),
		Dissent:             effectiveDissent,
		Assessment:          req.Assessment,
		ChallengeAssessment: challengeText,
		AssessmentHash:      assessHash,
		Attestation:         revAtt,
		ModelFamily:         witFamily,
		ReceiptHash:         head,
		Timestamp:           now,
	}
	if effProtoVer > 0 {
		revRec.ProtocolVersion = effProtoVer
	}
	if v3ReviewMeta != nil {
		revRec.ReviewSeverity = v3ReviewMeta.review.Severity
		revRec.ReviewScore = v3ReviewMeta.review.Score
		revRec.ChallengeDigest = v3ReviewMeta.review.ChallengeDigest
	} else if normSeverity != "" || req.ReviewScore > 0 || req.ChallengeDigest != "" {
		revRec.ReviewSeverity = normSeverity
		revRec.ReviewScore = req.ReviewScore
		revRec.ChallengeDigest = strings.TrimSpace(req.ChallengeDigest)
	}
	if journalReview != nil {
		if !journalReview.checkpoint.Member.MatchesEnrollment(ls.aggregate.Member(caller)) {
			return nil, nil, nil, nil, emptyDec, ls.retainReviewLocked(journalReview, opTok, errors.New("review witness enrollment changed during commitment"))
		}
		if err := journalReview.saveReceipt(savedReview{Commit: reviewCommit, Receipt: reviewReceipt, Record: revRec,
			V3Blocking: v3ReviewMeta != nil && v3ReviewMeta.blocking, ProjectedAt: now}); err != nil {
			return nil, nil, nil, nil, emptyDec, ls.retainReviewLocked(journalReview, opTok, err)
		}
	}
	reviewResult, transitionErr := ls.aggregate.CommitReview(taskName, opTok, lifecycle.ReviewTransition{
		Expected: expectedVersion, Commit: reviewCommit, Receipt: reviewReceipt, Record: revRec,
		V3Blocking: v3ReviewMeta != nil && v3ReviewMeta.blocking, Now: now,
		Automatic: ls.aggregate.AutoSettle(), MaxRework: ls.aggregate.MaxAutoRework(), InfraRetryBudget: ls.aggregate.InfraRetryBudget(),
	})
	if transitionErr != nil {
		if journalReview != nil {
			transitionErr = ls.retainReviewLocked(journalReview, opTok, transitionErr)
		}
		return nil, nil, nil, nil, emptyDec, transitionErr
	}
	rec = reviewResult.Task
	m.endExperimentReviewLocked(ls, rec, caller)
	revRec = rec.Reviews[len(rec.Reviews)-1]
	decision := reviewResult.Decision
	allReviewed, isBlockPolicy := decision.AllReviewed, decision.BlockingPolicy
	anyBlockingDissent, fastRejectReady := decision.AnyBlockingDissent, decision.FastRejectReady
	readyForCoord, isSplit := decision.ReadyForCoordinator, decision.Split
	splitApprovers, splitDissents := decision.SplitApprovers, decision.SplitDissents
	firstBlockFastDissent := decision.FirstBlockFastDissent

	ls.aggregate.Touch(now)
	rotTarget := ls.aggregate.Member(caller)
	if rotTarget == nil {
		rotTarget = callerMem
	}
	rotThreshold := verifierRotationThresholdForMember(rotTarget)
	if m != nil {
		th, ctxExceeded := m.verifierRotationThresholdForTaskLocked(rotTarget, ls.aggregate.SwarmID()+":"+taskName)
		rotThreshold = th
		if ctxExceeded {
			rotThreshold = 1
		}
	}
	if mem, activityErr := ls.aggregate.RecordReviewActivity(lifecycle.ObserveEnrollment(callerMem), taskName, lifecycle.VersionOf(rec), rotThreshold, now); activityErr == nil {
		if m != nil && m.latencyTracker != nil && rec.ReportedAt != nil && !rec.ReportedAt.IsZero() {
			if dur := now.Sub(*rec.ReportedAt); dur > 0 {
				fam := nonEmpty(mem.ModelFamily, inferModelFamily(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested))
				m.latencyTracker.Record(fam, dur)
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

	verdictLabel := "APPROVED"
	if effectiveDissent {
		verdictLabel = "DISSENTED (blocking)"
		if !isBlockPolicy {
			verdictLabel = "DISSENTED (recorded)"
		} else if rec.DissentPolicy == "block_fast" && !allReviewed {
			verdictLabel = "DISSENTED (block_fast)"
		}
	}
	// Only @mention @coordinator when manual settlement needs it (avoid inflating coordinator unread counts under AutoSettle).
	var mentions []string
	if readyForCoord && !ls.aggregate.AutoSettle() {
		mentions = append(mentions, RoleCoordinator)
	}
	if allReviewed && !anyBlockingDissent && rec.Assignee != "" {
		mentions = append(mentions, rec.Assignee)
	}
	reviewBoardCap := maxReviewBoardTextLen
	if effectiveDissent {
		reviewBoardCap = maxDissentReviewBoardTextLen
	}
	boardText := truncateText(fmt.Sprintf("Witness @%s %s on task %q (%d/%d reviewed): %s",
		caller, verdictLabel, taskName, len(rec.Reviews), len(rec.RequiredWitnesses), req.Assessment), reviewBoardCap)
	revMeta := map[string]string{
		"dissent":      fmt.Sprintf("%t", effectiveDissent),
		"all_reviewed": fmt.Sprintf("%t", allReviewed),
		"channel":      "task:" + taskName,
	}
	if revRec.ReviewSeverity != "" {
		revMeta["review_severity"] = string(revRec.ReviewSeverity)
	}
	if revRec.ReviewScore > 0 {
		revMeta["review_score"] = strconv.FormatFloat(revRec.ReviewScore, 'f', 3, 64)
	}
	if journalReview != nil {
		revMeta["operation_id"] = journalReview.record.OperationID
	}
	entry, reviewBoardErr := m.appendBoardLocked(ls, BoardEntry{
		Kind:        BoardKindCommitment,
		Action:      "witness_reviewed",
		Author:      caller,
		Mentions:    mentions,
		TaskName:    taskName,
		Channel:     "task:" + taskName,
		Text:        boardText,
		ReceiptHash: head,
		Head:        head,
		Meta:        delivery.meta(revMeta),
	})

	// Post ONE silent:true witness:<task> summary on first block_fast dissent or split verdict
	// so sibling witnesses receive dissent defects passively without wake storms.
	if firstBlockFastDissent || isSplit {
		wtText := fmt.Sprintf("Witness thread for %q (gen %d): @%s %s — %s",
			taskName, rec.Generation, caller, verdictLabel, truncateText(req.Assessment, 240))
		if isSplit && len(splitDissents) > 0 {
			wtText = fmt.Sprintf("Split verdict on %q (gen %d, approvers=%v): %s",
				taskName, rec.Generation, splitApprovers, strings.Join(splitDissents, "; "))
		}
		if challengeText != "" {
			wtText += " | Challenge: " + truncateText(challengeText, 140)
		}
		_, threadErr := m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindChat,
			Action:   "witness_thread",
			Author:   caller,
			TaskName: taskName,
			Channel:  "witness:" + taskName,
			Text:     truncateText(wtText, maxReviewBoardTextLen),
			Meta: map[string]string{
				"silent":     "true",
				"channel":    "witness:" + taskName,
				"split":      fmt.Sprintf("%t", isSplit),
				"block_fast": fmt.Sprintf("%t", firstBlockFastDissent),
			},
		})
		reviewBoardErr = errors.Join(reviewBoardErr, threadErr)
	}
	if err := ls.finishJournaledReviewLocked(journalReview, reviewBoardErr); err != nil {
		return nil, nil, nil, nil, emptyDec, ls.retainReviewLocked(journalReview, opTok, err)
	}

	// Collect unreviewed sibling witnesses for safe post-unlock early-cancel / supersede notice on first block_fast dissent.
	var siblingCancels []siblingWitnessCancel
	if firstBlockFastDissent && !allReviewed {
		precheckSwarmID := ls.aggregate.SwarmID()
		for _, wn := range rec.RequiredWitnesses {
			if wn == caller || slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == wn }) {
				continue
			}
			if m != nil && m.IsPrecheckWitnessDeferred(precheckSwarmID, taskName, rec.Generation, wn, now) {
				continue
			}
			if wm := ls.aggregate.Member(wn); wm != nil && wm.State != MemberStateKilled && wm.ConversationID != "" {
				siblingCancels = append(siblingCancels, siblingWitnessCancel{
					swarmID:    ls.aggregate.SwarmID(),
					memberName: wn,
					convID:     wm.ConversationID,
					modelEnum:  wm.ModelEnum,
					taskName:   taskName,
					generation: rec.Generation,
					dissenter:  caller,
					seq:        entry.Seq,
				})
			}
		}
	}

	escalationModels := liveCodexModels
	if codexAssignee && !assigneeModel.Matches(ls.aggregate.Member(rec.Assignee)) {
		escalationModels = nil
	}
	willGrantFinalReheat := ls.aggregate.AutoSettle() &&
		reviewResult.Settlement == reviewpolicy.Exhausted &&
		m.canGrantFinalTopRungReheatLocked(ls, rec, req.Assessment, escalationModels)
	reworkExhausted := ls.aggregate.AutoSettle() && reviewResult.Settlement == reviewpolicy.Exhausted && !willGrantFinalReheat
	m.jevEnqueueWitnessSignalLocked(ls, rec, caller, req, revRec, effectiveDissent, isBlockPolicy, anyBlockingDissent, allReviewed, fastRejectReady, reworkExhausted)
	decEv := m.snapshotReviewDecisionEventLocked(ls, rec, caller, req, revRec, effectiveDissent, isBlockPolicy, reviewResult.Settlement)
	if m.dynamicModel != nil {
		m.dynamicModel.onWitnessReviewLocked(ls, rec, caller, effectiveDissent, isBlockPolicy, allReviewed)
	}

	// Experiment #6 (flash_precheck_witness): if 3P witnesses were deferred for this task/gen,
	// either cancel & mark caught on dissent, or wake them once non-deferred witnesses approve.
	var precheckWakes []wakeRequest
	if m != nil {
		precheckSwarmID := ls.aggregate.SwarmID()
		precheckUnitKey := precheckSwarmID + ":" + taskName
		if effectiveDissent {
			if defEnt, popped := m.popDeferredPrecheckWitnesses(precheckSwarmID, taskName, rec.Generation); popped {
				m.markPrecheckCaught(precheckSwarmID, taskName, defEnt.wtuAvoidedEst)
				if m.bucketCtrl != nil {
					_, pcEval := m.IsExperimentEnabledFast("flash_precheck_witness", precheckUnitKey)
					var bid string
					var bucketPct, hrsToReset float64
					if cm := ls.aggregate.Member(caller); cm != nil {
						bid = m.memberBucketID(cm)
						bucketPct, hrsToReset = m.bucketTelemetrySnapshot(bid, now)
					}
					m.RecordRoutingDecisionTelemetry(precheckSwarmID, taskName, caller, RoleVerifier, rec.CostTier, "", CascadeDecision{
						BucketID:        bid,
						Family:          witFamily,
						Operator:        "flash_precheck_caught",
						TelemetryReason: "flash_precheck_caught",
						BucketPct:       bucketPct,
						HoursToReset:    hrsToReset,
						WTUAvoidedEst:   defEnt.wtuAvoidedEst,
						Cascaded:        true,
					}, pcEval.ExperimentID, pcEval.Arm)
				}
			}
		} else if defEnt, hasDef := m.peekDeferredPrecheckWitnesses(precheckSwarmID, taskName, rec.Generation); hasDef {
			defSet := make(map[string]bool, len(defEnt.witnessNames))
			for _, dn := range defEnt.witnessNames {
				defSet[dn] = true
			}
			allNonDeferredReviewed := true
			anyPriorDissent := false
			for _, rw := range rec.RequiredWitnesses {
				if defSet[rw] {
					continue
				}
				idx := slices.IndexFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == rw })
				if idx < 0 {
					allNonDeferredReviewed = false
					break
				}
				if rec.Reviews[idx].Dissent {
					anyPriorDissent = true
				}
			}
			if allNonDeferredReviewed && !anyPriorDissent {
				if poppedEnt, popped := m.popDeferredPrecheckWitnesses(precheckSwarmID, taskName, rec.Generation); popped {
					dig, artSlot, _ := primaryTaskArtifact(rec)
					if dig == "" {
						dig = poppedEnt.artDigest
					}
					if artSlot == "" {
						artSlot = nonEmpty(poppedEnt.artSlot, "output")
					}
					artSize := poppedEnt.artSize
					if artSize <= 0 {
						if ref, ok := rec.Artifacts[artSlot]; ok {
							artSize = int64(ref.Size)
						}
					}
					outcomeStr := string(rec.ReportOutcome)
					if outcomeStr == "" {
						outcomeStr = string(nex.WorkCompleted)
					}
					var extraExec, extraRemote []*MemberRecord
					cascadedDeferred := false
					for _, dn := range poppedEnt.witnessNames {
						wm := ls.aggregate.Member(dn)
						if wm == nil || wm.State == MemberStateKilled {
							continue
						}
						if wm.Transport == TransportComlink {
							if m.maybeCascadeRemoteVerifierForDispatchLocked(ls, wm, taskName) {
								cascadedDeferred = true
								if updated := ls.aggregate.Member(dn); updated != nil {
									wm = updated
								}
							}
							extraRemote = append(extraRemote, cloneMember(wm))
							continue
						}
						if wm.Transport == TransportExec || activeconv.IsExecConvID(wm.ConversationID) {
							if m.execProcesses.Load() != nil && slices.Contains(rec.RequiredWitnesses, dn) {
								extraExec = append(extraExec, wm)
							}
							continue
						}
						if m.maybeCascadeLocalVerifierForDispatchLocked(ls, wm, taskName) {
							cascadedDeferred = true
							if updated := ls.aggregate.Member(dn); updated != nil {
								wm = updated
							}
						}
						actionHint := fmt.Sprintf("- Review task %q (assignee=@%s, outcome=%s, sha256=%s, %d bytes): %s | Criteria: %s -> call `nex_artifact_read(swarm_id=%q, task_name=%q)` then `nex_witness_review(swarm_id=%q, task_name=%q, dissent=false|true, assessment=\"...\")`.",
							taskName, rec.Assignee, outcomeStr, dig, artSize, truncateText(rec.ReportSummary, 160), truncateWakeTaskText(rec.AcceptanceCriteria, maxWakeTaskTextLen), precheckSwarmID, taskName, precheckSwarmID, taskName)
						if poppedEnt.hasScriptum {
							actionHint += fmt.Sprintf(" Use `nex_workspace(action=\"scriptum_read\", swarm_id=%q, task_name=%q)` to replay the submitted patch before review. The checkout still contains the base file.", precheckSwarmID, taskName)
						}
						if slices.Contains(rec.RequiredWitnesses, dn) {
							actionHint += reviewGuide(wm, rec).Prompt()
						}
						if cal := ls.formatSplitCalibrationForWitnessLocked(rec, dn); cal != "" {
							actionHint += cal
						}
						precheckWakes = append(precheckWakes, wakeRequest{
							swarmID:      precheckSwarmID,
							memberName:   dn,
							convID:       wm.ConversationID,
							modelEnum:    wm.ModelEnum,
							seq:          entry.Seq,
							reason:       fmt.Sprintf("pre-check passed; review requested on task %q (digest %.12s)", taskName, dig),
							actionPrompt: actionHint,
							urgent:       true,
							commitment:   true,
						})
					}
					m.startExperimentReviewsLocked(ls, rec, poppedEnt.witnessNames)
					if cascadedDeferred {
						m.scheduleDirtyFlushLocked(ls)
					}
					if extraOut != nil && (len(extraRemote) > 0 || len(extraExec) > 0) {
						*extraOut = append(*extraOut, deferredPrecheckWakeExtra{
							ls:        ls,
							swarmID:   precheckSwarmID,
							taskCp:    rec,
							artDigest: dig,
							artSlot:   artSlot,
							rawBytes:  poppedEnt.reportBytes,
							remote:    extraRemote,
							exec:      extraExec,
						})
					}
					if m.bucketCtrl != nil {
						_, pcEval := m.IsExperimentEnabledFast("flash_precheck_witness", precheckUnitKey)
						var bid string
						var bucketPct, hrsToReset float64
						wakeFam := "anthropic"
						if dm := ls.aggregate.Member(poppedEnt.witnessNames[0]); dm != nil {
							bid = m.memberBucketID(dm)
							bucketPct, hrsToReset = m.bucketTelemetrySnapshot(bid, now)
							wakeFam = nonEmpty(witnessModelFamily(dm), "anthropic")
						}
						m.RecordRoutingDecisionTelemetry(precheckSwarmID, taskName, poppedEnt.witnessNames[0], RoleVerifier, rec.CostTier, "", CascadeDecision{
							BucketID:        bid,
							Family:          wakeFam,
							Operator:        "flash_precheck_wake",
							TelemetryReason: "flash_precheck_wake",
							BucketPct:       bucketPct,
							HoursToReset:    hrsToReset,
							Cascaded:        true,
						}, pcEval.ExperimentID, pcEval.Arm)
					}
				}
			}
		}
	}

	if effectiveDissent && reviewpolicy.IsQuotaExhaustedReview(req.Assessment) {
		attestedModel := ""
		if req.Attestation != nil {
			attestedModel = req.Attestation.ModelID
		}
		m.handleRemoteWitnessQuotaExhaustedLocked(ls, caller, taskName, attestedModel)
	}

	// Autonomous Nexum settlement (AutoSettle=true): settle reviewed tasks directly
	// using @coordinator's Ed25519 key in vault, inheriting opTok seamlessly.
	var autoSettleErr error
	if ls.aggregate.AutoSettle() {
		if reviewResult.Settlement == reviewpolicy.Wait {
			if !deferPersist {
				m.scheduleDirtyFlushLocked(ls)
			}
			return rec, precheckWakes, nil, siblingCancels, decEv, nil
		}
		// NX-1: Route WorkSpecDefect ("specification_defect_reported") cleanly out of blind
		// AutoSettle accept/rework/escalation loops so @coordinator / spec-defect-renegotiator
		// can renegotiate with disposition="renegotiate"|"refuse" and optional successor_specs[].
		if reviewResult.Settlement == reviewpolicy.Renegotiate {
			routedRec, routedWakes := m.routeWorkSpecDefectLocked(ls, rec, caller, verdictLabel, req.Assessment, entry.Seq, now, deferPersist)
			return routedRec, routedWakes, nil, siblingCancels, decEv, nil
		}
		if reviewResult.Settlement == reviewpolicy.Accept {
			resolvedRec, _, resWakes, resAffected, resErr := m.resolveTaskLocked(ls, RoleCoordinator, ResolveTaskRequest{
				SwarmID:     ls.aggregate.SwarmID(),
				TaskName:    taskName,
				Outcome:     "accept",
				Reason:      "auto-settled on unanimous verified witness approval",
				AutoSettled: true,
			}, false, false, deferPersist, opTok)
			if resErr == nil {
				if ls.allTasksTerminalLocked() && !ls.hasOpenAccordsLocked() {
					if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil && coordMem.State != MemberStateKilled && coordMem.ConversationID != "" {
						eff := ls.aggregate.EffectiveTaskStats()
						reason := fmt.Sprintf("all %d/%d tasks auto-settled", eff.Accepted, eff.EffectiveTotal)
						prompt := fmt.Sprintf("- SWARM COMPLETE: all %d tasks are now terminal (latest auto-accepted: %q). Inspect outputs and close via `nex_worker_manage(action=\"finish\", status=\"completed\", kill_members=true)`.", eff.EffectiveTotal, taskName)
						if eff.Skipped > 0 {
							reason = fmt.Sprintf("all %d/%d effective tasks auto-settled (%d skipped/cancelled)", eff.Accepted, eff.EffectiveTotal, eff.Skipped)
							prompt = fmt.Sprintf("- SWARM COMPLETE: all %d effective tasks are now terminal (%d skipped/cancelled; latest auto-accepted: %q). Inspect outputs and close via `nex_worker_manage(action=\"finish\", status=\"completed\", kill_members=true)`.", eff.EffectiveTotal, eff.Skipped, taskName)
						}
						resWakes = append(resWakes, wakeRequest{
							swarmID:      ls.aggregate.SwarmID(),
							memberName:   RoleCoordinator,
							convID:       coordMem.ConversationID,
							modelEnum:    coordMem.ModelEnum,
							seq:          ls.aggregate.BoardSeq(),
							reason:       reason,
							actionPrompt: prompt,
							urgent:       true,
							commitment:   true,
						})
					}
				} else if !ls.hasOpenAccordsLocked() {
					resWakes = ls.appendSwarmRejectedWakeIfStalledLocked(resWakes, taskName, "auto-accepted")
				}
				return resolvedRec, resWakes, resAffected, siblingCancels, decEv, nil
			}
			if errors.Is(resErr, ErrSettlementOutcomeUnknown) || errors.Is(resErr, ErrClaimOutcomeUnknown) {
				return nil, resWakes, resAffected, siblingCancels, emptyDec, resErr
			}
			autoSettleErr = resErr
			log.Printf("[swarm] auto-settle accept failed for %s/%s (gen %d): %v", ls.aggregate.SwarmID(), taskName, rec.Generation, resErr)
			// Fall through to urgent coordinator wake on unexpected resolution error.
		} else {
			maxRework, infraBudget := effectiveReworkBudgetsLocked(ls)
			if reviewResult.Settlement == reviewpolicy.InfraRetry || reviewResult.Settlement == reviewpolicy.Rework {
				isInfra := reviewResult.Settlement == reviewpolicy.InfraRetry
				reason := fmt.Sprintf("auto-rework gen %d->%d after blocking witness dissent", rec.Generation, rec.Generation+1)
				if isInfra {
					reason = fmt.Sprintf("auto-infra-retry gen %d->%d (%d/%d infra retries used) after infrastructure/remote failure", rec.Generation, rec.Generation+1, rec.InfraRetryCount, infraBudget)
				}
				reclaimedRec, _, resWakes, resAffected, resErr := m.resolveTaskLocked(ls, RoleCoordinator, ResolveTaskRequest{
					SwarmID:              ls.aggregate.SwarmID(),
					TaskName:             taskName,
					Outcome:              "reject",
					Reason:               reason,
					AutoReclaim:          true,
					AutoSettled:          true,
					autoEscalateOnRework: !isInfra && ls.aggregate.AutoEscalate(),
					isInfraRetry:         isInfra,
					dissentAssessment:    req.Assessment,
					liveCodexModels:      escalationModels,
				}, false, false, deferPersist, opTok)
				if resErr == nil {
					return reclaimedRec, resWakes, resAffected, siblingCancels, decEv, nil
				}
				if errors.Is(resErr, ErrSettlementOutcomeUnknown) || errors.Is(resErr, ErrClaimOutcomeUnknown) {
					return nil, resWakes, resAffected, siblingCancels, emptyDec, resErr
				}
				autoSettleErr = resErr
				log.Printf("[swarm] auto-settle reject failed for %s/%s (gen %d): %v", ls.aggregate.SwarmID(), taskName, rec.Generation, resErr)
			} else {
				isInfra := reviewpolicy.IsInfraFailure(rec, rec.Reviews)
				if willGrantFinalReheat {
					reason := fmt.Sprintf("final top-rung re-heat gen %d->%d (%d/%d auto-rework attempts used) after blocking witness dissent",
						rec.Generation, rec.Generation+1, rec.CodeReworkCount, maxRework)
					if isInfra {
						reason = fmt.Sprintf("final top-rung re-heat gen %d->%d (%d/%d infra retries used) after infrastructure/remote failure",
							rec.Generation, rec.Generation+1, rec.InfraRetryCount, infraBudget)
					}
					reclaimedRec, _, resWakes, resAffected, resErr := m.resolveTaskLocked(ls, RoleCoordinator, ResolveTaskRequest{
						SwarmID:              ls.aggregate.SwarmID(),
						TaskName:             taskName,
						Outcome:              "reject",
						Reason:               reason,
						AutoReclaim:          true,
						AutoSettled:          true,
						autoEscalateOnRework: true,
						finalTopRungReheat:   true,
						isInfraRetry:         isInfra,
						dissentAssessment:    req.Assessment,
						liveCodexModels:      escalationModels,
					}, false, false, deferPersist, opTok)
					if resErr == nil {
						return reclaimedRec, resWakes, resAffected, siblingCancels, decEv, nil
					}
					if errors.Is(resErr, ErrSettlementOutcomeUnknown) || errors.Is(resErr, ErrClaimOutcomeUnknown) {
						return nil, resWakes, resAffected, siblingCancels, emptyDec, resErr
					}
					autoSettleErr = resErr
					log.Printf("[swarm] final top-rung re-heat reject failed for %s/%s (gen %d): %v", ls.aggregate.SwarmID(), taskName, rec.Generation, resErr)
					if latest := ls.aggregate.Task(taskName); latest != nil {
						rec = latest
					}
				}
				if m != nil && rec != nil && rec.Status == TaskStatusReviewed {
					// Budget exhausted (or final top-rung re-heat ineligible): auto-settle incomplete,
					// emit audit record + informational history + urgent @coordinator wake (no Pending attention or notifyEscalation).
					exhaustSummary := fmt.Sprintf("Task %q exhausted max_auto_rework=%d after blocking dissent from @%s", taskName, maxRework, caller)
					if isInfra {
						exhaustSummary = fmt.Sprintf("Task %q exhausted infra_retry_budget=%d after infrastructure/remote failure on @%s", taskName, infraBudget, caller)
					}
					lastDissent := lastDissentSummaryLocked(rec, caller, req.Assessment)
					incompleteReason := exhaustSummary
					if lastDissent != "" {
						incompleteReason += " | Last dissent: " + lastDissent
					}
					evID := fmt.Sprintf("rework-exhausted-%s-g%d-%d", taskName, rec.Generation, ls.aggregate.BoardSeq())
					prevAssignee := rec.Assignee
					settledRec, _, resWakes, resAffected, resErr := m.resolveTaskLocked(ls, RoleCoordinator, ResolveTaskRequest{
						SwarmID:         ls.aggregate.SwarmID(),
						TaskName:        taskName,
						Outcome:         "incomplete",
						Reason:          incompleteReason,
						PartialNote:     truncateText(nonEmpty(lastDissent, exhaustSummary), 600),
						AutoSettled:     true,
						reworkExhausted: true,
					}, false, false, deferPersist, opTok)
					if resErr == nil {
						ls.aggregate.AppendAttention(AttentionEvent{
							ID:         evID,
							Timestamp:  now,
							MemberName: prevAssignee,
							TaskName:   taskName,
							Kind:       EscalationKindReworkExhausted,
							Summary:    exhaustSummary,
							Detail:     truncateText(nonEmpty(lastDissent, req.Assessment), 400),
							Pending:    false,
						})
						m.jevEnqueueAttentionResolvedLocked(ls, evID, EscalationKindReworkExhausted, taskName, false)
						auditText := fmt.Sprintf("%s; auto-settled incomplete. Next: inspect diagnostics and re-split into smaller tasks (nex_task_mutate), reassign to a different worker/agent, or renegotiate via nex_task_resolve(disposition=\"renegotiate\", successor_specs=[...]).", incompleteReason)
						auditEntry, _ := m.appendBoardLocked(ls, BoardEntry{
							Kind:     BoardKindSystem,
							Action:   EscalationKindReworkExhausted,
							Author:   RoleCoordinator,
							Mentions: []string{RoleCoordinator},
							TaskName: taskName,
							Channel:  "task:" + taskName,
							Text:     truncateText(auditText, maxReviewBoardTextLen),
							Head:     settledRec.ResultHash,
							Meta: map[string]string{
								"assignee":          prevAssignee,
								"generation":        fmt.Sprintf("%d", settledRec.Generation),
								"code_rework":       fmt.Sprintf("%d", settledRec.CodeReworkCount),
								"infra_retries":     fmt.Sprintf("%d", settledRec.InfraRetryCount),
								"final_reheat_used": fmt.Sprintf("%t", settledRec.FinalReheatGranted),
								"outcome":           "incomplete",
								"auto_settled":      "true",
								"channel":           "task:" + taskName,
							},
						})
						if !deferPersist {
							m.scheduleDirtyFlushLocked(ls)
						}
						if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil && coordMem.State != MemberStateKilled && coordMem.ConversationID != "" {
							seq := ls.aggregate.BoardSeq()
							if auditEntry.Seq > 0 {
								seq = auditEntry.Seq
							}
							nextSteps := fmt.Sprintf("- REWORK EXHAUSTED -> AUTO-SETTLED INCOMPLETE on %q (gen=%d, assignee=@%s, final_reheat_used=%t): %s -> Next: re-split into smaller tasks (`nex_task_mutate(swarm_id=%q, ...)` / child swarm), reassign to a different worker/agent, or renegotiate via replacement tasks (`nex_task_resolve` `disposition=\"renegotiate\"` + `successor_specs`).",
								taskName, settledRec.Generation, prevAssignee, settledRec.FinalReheatGranted, truncateText(incompleteReason, 260), ls.aggregate.SwarmID())
							if ls.allTasksTerminalLocked() && !ls.hasOpenAccordsLocked() {
								eff := ls.aggregate.EffectiveTaskStats()
								nextSteps += fmt.Sprintf(" (All %d effective tasks are now terminal: add replacement tasks or close via `nex_worker_manage(action=\"finish\", status=\"partial\", kill_members=true)`.)", eff.EffectiveTotal)
							}
							resWakes = append(resWakes, wakeRequest{
								swarmID:      ls.aggregate.SwarmID(),
								memberName:   RoleCoordinator,
								convID:       coordMem.ConversationID,
								modelEnum:    coordMem.ModelEnum,
								seq:          seq,
								reason:       fmt.Sprintf("task %q exhausted rework budget; auto-settled incomplete", taskName),
								actionPrompt: nextSteps,
								urgent:       true,
								commitment:   true,
							})
						}
						return settledRec, resWakes, resAffected, siblingCancels, decEv, nil
					}
					if errors.Is(resErr, ErrSettlementOutcomeUnknown) || errors.Is(resErr, ErrClaimOutcomeUnknown) {
						return nil, resWakes, resAffected, siblingCancels, emptyDec, resErr
					}
					autoSettleErr = resErr
					log.Printf("[swarm] auto-settle incomplete failed for %s/%s (gen %d): %v", ls.aggregate.SwarmID(), taskName, rec.Generation, resErr)
					ls.aggregate.AppendAttention(AttentionEvent{
						ID:         evID,
						Timestamp:  now,
						MemberName: prevAssignee,
						TaskName:   taskName,
						Kind:       EscalationKindReworkExhausted,
						Summary:    exhaustSummary,
						Detail:     truncateText(nonEmpty(lastDissent, req.Assessment), 400),
						Pending:    false,
					})
					m.jevEnqueueAttentionResolvedLocked(ls, evID, EscalationKindReworkExhausted, taskName, false)
				}
			}
		}
	}

	if !deferPersist {
		m.scheduleDirtyFlushLocked(ls)
	}

	// Never wake rec.Assignee prematurely on dissent (causes status=reviewed errors before coordinator rejects).
	// Wake @coordinator when all RequiredWitnesses have reviewed OR on early blocking dissent escalation.
	wakes := precheckWakes
	if readyForCoord && caller != RoleCoordinator {
		if coordMem := ls.aggregate.Member(RoleCoordinator); coordMem != nil && coordMem.State != MemberStateKilled && coordMem.ConversationID != "" {
			var actionHint string
			urgentWake := false
			switch {
			case rec.ReportOutcome == nex.WorkSpecDefect:
				urgentWake = true
				actionHint = fmt.Sprintf("- SPEC DEFECT RENEGOTIATION on %q (gen=%d, %d/%d reviewed; @%s %s): %s -> resolve via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"reject\", disposition=\"renegotiate\", successor_specs=[...], reason=\"...\")` (or `disposition=\"refuse\"`).",
					taskName, rec.Generation, len(rec.Reviews), len(rec.RequiredWitnesses), caller, verdictLabel, truncateText(req.Assessment, 180), ls.aggregate.SwarmID(), taskName)
			case fastRejectReady && !allReviewed:
				urgentWake = true
				prefix := escalatedDissentPrefixLocked(ls, rec, "BLOCK_FAST DISSENT", autoSettleErr)
				actionHint = fmt.Sprintf("- %s on %q (gen=%d, %d/%d reviewed; @%s dissented under block_fast): %s -> resolve immediately via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"reject\", auto_reclaim=true, reason=\"...\")` (no need to wait for remaining witnesses).",
					prefix, taskName, rec.Generation, len(rec.Reviews), len(rec.RequiredWitnesses), caller, truncateText(req.Assessment, 180), ls.aggregate.SwarmID(), taskName)
			case allReviewed && anyBlockingDissent:
				urgentWake = true
				prefix := escalatedDissentPrefixLocked(ls, rec, "BLOCKING DISSENT", autoSettleErr)
				actionHint = fmt.Sprintf("- %s on %q (gen=%d, %d/%d witness reviews complete; latest @%s %s): %s -> resolve via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"reject\", auto_reclaim=true, reason=\"...\")`.",
					prefix, taskName, rec.Generation, len(rec.Reviews), len(rec.RequiredWitnesses), caller, verdictLabel, truncateText(req.Assessment, 180), ls.aggregate.SwarmID(), taskName)
			case allReviewed:
				actionHint = fmt.Sprintf("- Task %q ready to finalize (%d/%d witness reviews complete, latest @%s APPROVED) -> resolve via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"accept\", reason=\"...\")` (or batch `accept_all_reviewed=true`).",
					taskName, len(rec.Reviews), len(rec.RequiredWitnesses), caller, ls.aggregate.SwarmID(), taskName)
			default: // blockingDissent && !allReviewed (dissent_policy="block")
				urgentWake = true
				missing := missingRequiredWitnesses(rec)
				actionHint = fmt.Sprintf("- EARLY BLOCKING DISSENT by @%s on %q (gen=%d, %d/%d reviewed; still awaiting %s): %s -> wait for remaining witness(es) before `nex_task_resolve(swarm_id=%q, outcome=\"reject\")` (Nexum requires all RequiredWitnesses before resolve), or abort early via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"incomplete\", reason=\"...\")`.",
					caller, taskName, rec.Generation, len(rec.Reviews), len(rec.RequiredWitnesses), strings.Join(missing, ", "), truncateText(req.Assessment, 160), ls.aggregate.SwarmID(), ls.aggregate.SwarmID(), taskName)
			}
			if autoSettleErr != nil {
				urgentWake = true
				actionHint += fmt.Sprintf(" [auto-settle failed: %s]", truncateText(autoSettleErr.Error(), 240))
			}
			wakes = append(wakes, wakeRequest{
				swarmID:      ls.aggregate.SwarmID(),
				memberName:   RoleCoordinator,
				convID:       coordMem.ConversationID,
				modelEnum:    coordMem.ModelEnum,
				seq:          entry.Seq,
				reason:       fmt.Sprintf("witness @%s %s on task %q", caller, verdictLabel, taskName),
				actionPrompt: actionHint,
				urgent:       urgentWake,  // 50ms urgent escalation on blocking dissent
				fanIn:        !urgentWake, // 800ms fan-in debounce coalescing multi-task approval bursts
				commitment:   true,
			})
		}
	}
	return rec, wakes, nil, siblingCancels, decEv, nil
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
	var extraPrecheck []deferredPrecheckWakeExtra
	ls.mu.Lock()
	var priorStatus string
	if prev := ls.aggregate.Task(sanitizeName(req.TaskName)); prev != nil {
		priorStatus = prev.Status
	}
	cp, wakes, affectedSwarms, siblingCancels, decEv, err := m.witnessReviewLocked(ls, caller, req, false, &extraPrecheck)
	shouldPostDispatch := err == nil && cp != nil && ls.aggregate.AutoSettle() && ls.aggregate.AutoDispatch() && (cp.Status == TaskStatusAccepted || cp.Status == TaskStatusIncomplete || cp.Status == TaskStatusUnclaimed)
	var accepted [2]string
	if err == nil && cp != nil && cp.Status == TaskStatusAccepted && priorStatus != TaskStatusAccepted {
		accepted = [2]string{cp.Name, cp.Assignee}
	}
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	m.notifyAndLandAcceptedTasks(ls.swarmID, accepted)
	if err != nil {
		return nil, err
	}
	m.dispatchReviewDecisionEvents([]reviewDecisionEvent{decEv})
	if len(siblingCancels) > 0 {
		m.executeSiblingWitnessCancels(siblingCancels)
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
	m.dispatchDeferredPrecheckExtras(extraPrecheck)
	m.RecordMCPActivity(req.CallerConvID)
	m.onTurnLoopWitnessReviewed(ls.swarmID, caller, cp, req.Dissent || decEv.effectiveDissent)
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

	res := &WitnessReviewBatchResult{Reviewed: make([]*TaskRecord, 0, len(req.Reviews))}
	reviewedOutcomes := make([]turnLoopWitnessReviewOutcome, 0, len(req.Reviews))
	var wakes []wakeRequest
	var affectedSwarms []string
	var siblingCancels []siblingWitnessCancel
	var decEvents []reviewDecisionEvent

	var extraPrecheck []deferredPrecheckWakeExtra
	ls.mu.Lock()
	anySettled := false
	var acceptedTasks [][2]string
	for _, r := range req.Reviews {
		r.SwarmID, r.CallerConvID = ls.swarmID, req.CallerConvID
		var priorStatus string
		if prev := ls.aggregate.Task(sanitizeName(r.TaskName)); prev != nil {
			priorStatus = prev.Status
		}
		cp, wks, aff, cancels, decEv, rErr := m.witnessReviewLocked(ls, caller, r, true, &extraPrecheck)
		if rErr != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("%s: %v", r.TaskName, rErr))
			continue
		}
		res.Reviewed = append(res.Reviewed, cp)
		reviewedOutcomes = append(reviewedOutcomes, turnLoopWitnessReviewOutcome{
			task:    cp,
			dissent: r.Dissent || decEv.effectiveDissent,
		})
		if cp != nil && (cp.Status == TaskStatusAccepted || cp.Status == TaskStatusIncomplete || cp.Status == TaskStatusUnclaimed) {
			anySettled = true
		}
		if cp != nil && cp.Status == TaskStatusAccepted && priorStatus != TaskStatusAccepted {
			acceptedTasks = append(acceptedTasks, [2]string{cp.Name, cp.Assignee})
		}
		wakes = append(wakes, wks...)
		affectedSwarms = append(affectedSwarms, aff...)
		siblingCancels = append(siblingCancels, cancels...)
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
	m.dispatchReviewDecisionEvents(decEvents)

	if len(siblingCancels) > 0 {
		m.executeSiblingWitnessCancels(siblingCancels)
	}
	if shouldPostDispatch {
		m.runPostSettlementAutoDispatch(ls)
	}
	if len(affectedSwarms) > 0 {
		m.scheduleDrainWaitingPathsAndDispatch(affectedSwarms)
	}
	if len(res.Reviewed) > 0 {
		m.scheduleActiveConvsSync()
	}
	// Coalesce coordinator wakes into one event while dispatching worker/integrator wakes directly.
	var coordWakes []wakeRequest
	for _, wk := range wakes {
		if wk.memberName == RoleCoordinator {
			coordWakes = append(coordWakes, wk)
		} else {
			m.waker.ScheduleEvent(wk)
		}
	}
	if len(coordWakes) == 1 {
		m.waker.ScheduleEvent(coordWakes[0])
	} else if len(coordWakes) > 1 {
		merged := coordWakes[0]
		var reasons []string
		var prompts []string
		for _, wk := range coordWakes {
			if wk.seq > merged.seq {
				merged.seq = wk.seq
			}
			if wk.urgent {
				merged.urgent = true
				merged.fanIn = false
			}
			if wk.reason != "" && !slices.Contains(reasons, wk.reason) {
				reasons = append(reasons, wk.reason)
			}
			if wk.actionPrompt != "" && !slices.Contains(prompts, wk.actionPrompt) {
				prompts = append(prompts, wk.actionPrompt)
			}
		}
		merged.reason = strings.Join(reasons, "; ")
		merged.actionPrompt = strings.Join(prompts, "\n")
		m.waker.ScheduleEvent(merged)
	}
	m.dispatchDeferredPrecheckExtras(extraPrecheck)
	m.RecordMCPActivity(req.CallerConvID)
	m.onTurnLoopWitnessBatchReviewed(ls.swarmID, caller, reviewedOutcomes)
	return res, nil
}

// ActiveTasksForMember returns names of TaskStatusActive tasks currently leased to caller.
func (m *Manager) ActiveTasksForMember(swarmID, callerConvID string) []string {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	var active []string
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t != nil && t.Status == TaskStatusActive && t.Assignee == caller {
			active = append(active, tn)
		}
	}
	return active
}

// PendingReviewsForMember returns names of reported/partially-reviewed tasks currently awaiting caller's WitnessReview.
func (m *Manager) PendingReviewsForMember(swarmID, callerConvID string) []string {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	var pending []string
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		if (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) && slices.Contains(t.RequiredWitnesses, caller) {
			if !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == caller }) {
				pending = append(pending, tn)
			}
		}
	}
	return pending
}

func shouldJumpToCeilingOnDissentLocked(ls *liveSwarm, rec *TaskRecord) bool {
	if ls == nil || rec == nil || rec.ReadOnly {
		return false
	}
	switch NormalizeCostTier(rec.CostTier) {
	case CostTierComplex, CostTierCritical:
		return true
	}
	return isTaskRecordMultiFileConcurrency(ls.swarmID, rec)
}

func effectiveReworkBudgetsLocked(ls *liveSwarm) (maxRework, infraBudget int) {
	maxRework = ls.aggregate.MaxAutoRework()
	if maxRework <= 0 {
		maxRework = model.DefaultMaxAutoRework
	}
	infraBudget = ls.aggregate.InfraRetryBudget()
	if infraBudget <= 0 {
		infraBudget = model.DefaultInfraRetryBudget
	}
	return maxRework, infraBudget
}

func escalatedDissentPrefixLocked(ls *liveSwarm, rec *TaskRecord, base string, autoSettleErr error) string {
	if !ls.aggregate.AutoSettle() {
		return base
	}
	if autoSettleErr != nil {
		return fmt.Sprintf("ESCALATED %s (auto-rework could not start: %s)", base, truncateText(autoSettleErr.Error(), 160))
	}
	maxRework, infraBudget := effectiveReworkBudgetsLocked(ls)
	if reviewpolicy.IsInfraFailure(rec, rec.Reviews) {
		return fmt.Sprintf("ESCALATED %s (exceeded infra_retry_budget=%d)", base, infraBudget)
	}
	return fmt.Sprintf("ESCALATED %s (exceeded max_auto_rework=%d)", base, maxRework)
}

func (m *Manager) canGrantFinalTopRungReheatLocked(ls *liveSwarm, rec *TaskRecord, dissentAssessment string, liveCodexModels []lsclient.ModelInfo) bool {
	if ls == nil || m == nil || !ls.aggregate.Hydrated() || rec == nil {
		return false
	}
	if !ls.aggregate.AutoEscalate() || rec.FinalReheatGranted {
		return false
	}
	targetMember, ok := m.resolveFinalReheatTargetLocked(ls, rec)
	if !ok {
		return false
	}
	am := ls.aggregate.Member(targetMember)
	if am == nil {
		return false
	}
	if isSpecDefectOrMissingFileDissent(rec, dissentAssessment) && isTrivialReadOnlyScoutMemberOrTask(am, rec) {
		return false
	}
	return m.canEscalateToTopRungLocked(ls, targetMember, rec, liveCodexModels)
}

func (m *Manager) resolveFinalReheatTargetLocked(ls *liveSwarm, rec *TaskRecord) (string, bool) {
	if ls == nil || m == nil || rec == nil {
		return "", false
	}
	targetMember := rec.Assignee
	if targetMember == "" {
		return "", false
	}
	if ls.memberHasActiveTaskLeaseLocked(targetMember, rec.Name) {
		if idle := m.findIdleReworkWorkerLocked(ls, rec, targetMember); idle != nil {
			targetMember = idle.Name
		} else {
			return "", false
		}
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
	if mem == nil || mem.State == MemberStateKilled {
		return false
	}
	codex := m.isCodexMember(mem)
	if (mem.ExplicitModelPin && (!mem.AllowSpillover || codex)) || (codex && !IsCodexModelCatalog(liveCodexModels)) {
		return false
	}
	maxRank := ls.maxCostTierRankLocked()
	if isTrivialReadOnlyScoutMemberOrTask(mem, rec) && (maxRank <= 0 || maxRank > 2) {
		maxRank = 2
	}
	bc := m.bucketCtrl
	var models []lsclient.ModelInfo
	if codex {
		models = liveCodexModels
	} else if bc != nil {
		models = bc.ModelsSnapshot()
	}
	cong := m.CongestionSnapshot()

	if mem.AnnealStep > 0 && (mem.InitialModel != "" || mem.AnnealedFrom != "") {
		reheatQuery := nonEmpty(mem.AnnealedFrom, mem.InitialModel)
		if _, nextEnum, _, _, nextBid, nextRank, rOK := resolveMemberReheat(mem, reheatQuery, models, bc, cong, codex); rOK &&
			!strings.EqualFold(nextEnum, mem.ModelEnum) &&
			(maxRank <= 0 || nextRank <= maxRank) {
			bucketBlocked := bc != nil && nextBid != "" &&
				(bc.IsBucketFrozen(nextBid) || (!UsesVerifierReserve(mem.QuotaClass, mem.Role) && bc.IsVerifierReserveActive(nextBid)))
			if !bucketBlocked {
				return true
			}
		}
	}

	var avoidCheckpoints []string
	if mem.Role == RoleVerifier {
		avoidCheckpoints = ls.activeWorkerCheckpointsLocked("")
	}
	var customLadder []string
	if len(ls.aggregate.EscalationLadder()) > 0 &&
		!isDefaultEscalationLadder(ls.aggregate.EscalationLadder()) &&
		!slices.Equal(ls.aggregate.EscalationLadder(), DefaultCursorEscalationLadder) {
		customLadder = ls.aggregate.EscalationLadder()
	}
	hasLiveCatalog := codex
	for _, mod := range models {
		if mod.QuotaKnown || mod.Disabled || strings.TrimSpace(mod.BucketID) != "" {
			hasLiveCatalog = true
			break
		}
	}
	var evalModels []lsclient.ModelInfo
	if hasLiveCatalog {
		evalModels = models
	}
	_, _, _, _, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum:              mem.ModelEnum,
		CurrentLabel:             mem.ModelLabel,
		CurrentRequested:         mem.ModelRequested,
		Role:                     mem.Role,
		QuotaClass:               mem.QuotaClass,
		MaxRank:                  maxRank,
		JumpToCeiling:            true,
		RequireStrictCrossFamily: ls.aggregate.RequireStrictCrossFamily(),
		AvoidCheckpoints:         avoidCheckpoints,
		CustomLadder:             customLadder,
		Models:                   evalModels,
		Buckets:                  bc,
		ModelProfile:             driverModelProfile(m.ls),
		Congestion:               cong,
	})
	return ok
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
