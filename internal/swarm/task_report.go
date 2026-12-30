package swarm

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
	"github.com/WillBeebe/nexum/v3/nex"
)

// ReportStreamingChunkInput declares one ordered chunk appended into a signed,
// hash-chained Nexum v3 StreamingWorkReport during nex_work_report.
type ReportStreamingChunkInput struct {
	Content   string `json:"content"`
	Summary   string `json:"summary,omitempty"`
	Timestamp string `json:"timestamp,omitempty"`
}

// ReportWorkRequest commits a leased worker's deliverable into the content-addressed
// ArtifactStore and signs a ProtocolVersionV3 StageReport with SHA-256 EvidenceManifest.
type ReportWorkRequest struct {
	scriptum              *scriptumSession            // only set by the in-process Scriptum report path
	SwarmID               string                      `json:"swarm_id"`
	CallerConvID          string                      `json:"caller_conv_id"`
	TaskName              string                      `json:"task_name"`
	Slot                  string                      `json:"slot,omitempty"`
	AdditionalSlots       map[string]string           `json:"additional_slots,omitempty"`
	Content               string                      `json:"content"`
	MediaType             string                      `json:"media_type,omitempty"`
	Outcome               nex.WorkOutcome             `json:"outcome,omitempty"` // completed (default) | attempted | failed_safely | specification_defect_reported
	Summary               string                      `json:"summary,omitempty"`
	Attestation           *nex.ExecutionAttestation   `json:"attestation,omitempty"`
	ChildSwarmIDs         []string                    `json:"child_swarm_ids,omitempty"`
	AutoFinishChildren    bool                        `json:"auto_finish_children,omitempty"`
	StreamingCheckpoints  []ReportStreamingChunkInput `json:"streaming_checkpoints,omitempty"`
	StreamingFinalSummary string                      `json:"streaming_final_summary,omitempty"`
	StreamingReport       *nex.StreamingWorkReport    `json:"streaming_report,omitempty"`
	StreamingSealSigned   bool                        `json:"streaming_seal_signed,omitempty"`
	ProtocolVersion       int                         `json:"protocol_version,omitempty"`
	CausalStageID         string                      `json:"causal_stage_id,omitempty"`
	SpeculativeGroup      string                      `json:"speculative_group,omitempty"`
	SpeculativeAttemptID  string                      `json:"speculative_attempt_id,omitempty"`
	SpeculativeWinner     bool                        `json:"speculative_winner,omitempty"`
}

// ComputeForkProvenanceHash computes the deterministic 64-hex SHA-256 digest
// committed into ExecutionAttestation.MetadataHash when a member was spawned
// via fork_from (and no child-swarm rollup MetadataHash is present).
func ComputeForkProvenanceHash(forkSourceConvID, forkRootConvID string) string {
	src := strings.TrimSpace(forkSourceConvID)
	root := strings.TrimSpace(forkRootConvID)
	if src == "" && root == "" {
		return ""
	}
	return nex.Hash(struct {
		Kind             string `json:"kind"`
		ForkSourceConvID string `json:"fork_source_conv_id,omitempty"`
		ForkRootConvID   string `json:"fork_root_conv_id,omitempty"`
	}{
		Kind:             "fork_provenance_v1",
		ForkSourceConvID: src,
		ForkRootConvID:   root,
	})
}

func buildExecutionAttestation(mem *MemberRecord, override *nex.ExecutionAttestation) *nex.ExecutionAttestation {
	return buildExecutionAttestationWithMetadata(mem, override, "")
}

func reportModelID(mem *MemberRecord) string {
	return strings.TrimSpace(nonEmpty(mem.ModelEnum, nonEmpty(mem.ModelLabel, mem.ModelRequested)))
}

// Freeze this with the report command. Reusing a member after delivery must
// neither invalidate a clean report nor rehabilitate a mixed one.
func reportModelStable(task *TaskRecord, mem *MemberRecord, supplied *nex.ExecutionAttestation) bool {
	return reportModelStableWithPolicy(task, mem, supplied, "")
}

// buildExecutionAttestationWithMetadata builds an ExecutionAttestation while
// preserving server-computed MetadataHash (e.g., ChildSwarmProofRollup SHA-256
// or deterministic fork provenance digest for forked members) and stripping any
// untrusted caller-supplied override.MetadataHash.
func buildExecutionAttestationWithMetadata(mem *MemberRecord, override *nex.ExecutionAttestation, serverMetadataHash string) *nex.ExecutionAttestation {
	serverMetadataHash = truncateText(strings.TrimSpace(serverMetadataHash), 128)
	if serverMetadataHash == "" && mem != nil && (strings.TrimSpace(mem.ForkSourceConvID) != "" || strings.TrimSpace(mem.ForkRootConvID) != "") {
		serverMetadataHash = ComputeForkProvenanceHash(mem.ForkSourceConvID, mem.ForkRootConvID)
	}
	if override != nil {
		att := *override
		att.ProviderFamily = truncateText(strings.TrimSpace(att.ProviderFamily), 64)
		att.ModelID = truncateText(strings.TrimSpace(att.ModelID), 128)
		att.CostTier = truncateText(strings.TrimSpace(att.CostTier), 32)
		att.MetadataHash = serverMetadataHash
		if att.ProviderFamily != "" || att.ModelID != "" || att.CostTier != "" || att.EscalationRung > 0 || att.MetadataHash != "" {
			return &att
		}
		return nil
	}
	var att nex.ExecutionAttestation
	// Never synthesize execution model identity for a remote Comlink peer from
	// the parent's enrolled MemberRecord when the peer omitted attestation.
	if mem != nil && !isRemoteComlinkMember(mem) {
		modelID := reportModelID(mem)
		att = nex.ExecutionAttestation{
			ProviderFamily: truncateText(strings.TrimSpace(mem.ModelFamily), 64),
			ModelID:        truncateText(strings.TrimSpace(modelID), 128),
			CostTier:       truncateText(strings.TrimSpace(mem.CostTier), 32),
			EscalationRung: uint32(mem.EscalationRung),
		}
	}
	att.MetadataHash = serverMetadataHash
	if att.ProviderFamily == "" && att.ModelID == "" && att.CostTier == "" && att.EscalationRung == 0 && att.MetadataHash == "" {
		return nil
	}
	return &att
}

// AuthorizeRemoteWorkReportCodeSync authoritatively verifies that memberName is
// an active TransportComlink member holding the live TaskLease for taskName in
// an active swarmID, that the task is writable (!ReadOnly), and that wireGen
// matches the authoritative live TaskRecord.Generation (rejecting any non-zero
// mismatch and rejecting omitted wireGen==0 once Generation > 1). Returns the
// canonical task name and authoritative live generation on success.
func (m *Manager) AuthorizeRemoteWorkReportCodeSync(swarmID, memberName, taskName string, wireGen uint64) (string, uint64, error) {
	ls, err := m.getLive(swarmID)
	if err != nil {
		return "", 0, err
	}
	normMember := normalizeMemberName(memberName)
	normTask := sanitizeName(taskName)
	if normTask == "" {
		return "", 0, errors.New("task_name is required")
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		return "", 0, fmt.Errorf("swarm %q is not active", swarmID)
	}
	mem := ls.aggregate.Member(normMember)
	if mem == nil || mem.State == MemberStateKilled {
		return "", 0, fmt.Errorf("remote member @%s not found or killed", memberName)
	}
	if mem.Transport != TransportComlink {
		return "", 0, fmt.Errorf("member @%s is not a remote comlink member (transport=%q)", normMember, mem.Transport)
	}
	rec, ok := ls.aggregate.LookupTask(normTask)
	if !ok || rec == nil {
		return "", 0, fmt.Errorf("task %q not found", taskName)
	}
	if rec.Status != TaskStatusActive || rec.Lease == nil {
		return "", 0, fmt.Errorf("task %q is not active (status=%s)", normTask, rec.Status)
	}
	if rec.Assignee != normMember {
		return "", 0, fmt.Errorf("only leased worker @%s may apply code_sync on task %q (caller=@%s)", rec.Assignee, normTask, normMember)
	}
	if rec.ReadOnly {
		return "", 0, fmt.Errorf("task %q is read-only and cannot accept reverse code_sync", normTask)
	}
	if rec.Generation == 0 {
		return "", 0, fmt.Errorf("task %q has invalid generation 0", normTask)
	}
	if wireGen > 0 && wireGen != rec.Generation {
		return "", 0, fmt.Errorf("task %q generation mismatch: wire=%d live=%d", normTask, wireGen, rec.Generation)
	}
	if wireGen == 0 && rec.Generation > 1 {
		return "", 0, fmt.Errorf("task %q reverse code_sync requires explicit generation=%d on reworked task", normTask, rec.Generation)
	}
	return normTask, rec.Generation, nil
}

// SubmitRemoteWorkReport commits a work deliverable received from a federated
// transport="comlink" worker through Nectere's standard signed StageReport path.
func (m *Manager) SubmitRemoteWorkReport(swarmID, memberName, taskName, content, summary, slot string, outcome nex.WorkOutcome, att *nex.ExecutionAttestation) (*TaskRecord, error) {
	return m.SubmitRemoteWorkReportForGeneration(swarmID, memberName, taskName, content, summary, slot, outcome, att, 0)
}

// SubmitRemoteWorkReportForGeneration commits a work deliverable received from
// a federated transport="comlink" worker, atomically fencing to expectedGeneration
// (when > 0) under liveSwarm.mu to eliminate TOCTOU races across generation reclaims.
func (m *Manager) SubmitRemoteWorkReportForGeneration(swarmID, memberName, taskName, content, summary, slot string, outcome nex.WorkOutcome, att *nex.ExecutionAttestation, expectedGeneration uint64) (*TaskRecord, error) {
	ls, err := m.getLive(swarmID)
	if err != nil {
		return nil, err
	}
	ls.mu.Lock()
	mem := ls.aggregate.Member(normalizeMemberName(memberName))
	if mem == nil || mem.State == MemberStateKilled {
		ls.mu.Unlock()
		return nil, fmt.Errorf("remote member @%s not found or killed", memberName)
	}
	convID := mem.ConversationID
	ls.mu.Unlock()
	return m.reportWorkWithExpectedGen(ReportWorkRequest{
		SwarmID:      swarmID,
		CallerConvID: convID,
		TaskName:     taskName,
		Slot:         slot,
		Content:      content,
		Outcome:      outcome,
		Summary:      summary,
		Attestation:  att,
	}, expectedGeneration)
}

// SubmitRemoteWitnessReview commits an independent review received from a federated
// transport="comlink" verifier through Nectere's standard signed WitnessReview + auto-settle path.
func (m *Manager) SubmitRemoteWitnessReview(swarmID, memberName, taskName string, dissent bool, assessment string, att *nex.ExecutionAttestation) (*TaskRecord, error) {
	ls, err := m.getLive(swarmID)
	if err != nil {
		return nil, err
	}
	ls.mu.Lock()
	mem := ls.aggregate.Member(normalizeMemberName(memberName))
	if mem == nil || mem.State == MemberStateKilled {
		ls.mu.Unlock()
		return nil, fmt.Errorf("remote verifier @%s not found or killed", memberName)
	}
	convID := mem.ConversationID
	ls.mu.Unlock()
	return m.WitnessReview(WitnessReviewRequest{
		SwarmID:      swarmID,
		CallerConvID: convID,
		TaskName:     taskName,
		Dissent:      dissent,
		Assessment:   assessment,
		Attestation:  att,
	})
}

// ReportWork verifies caller == leased worker, stores content-addressed output,
// handles child swarm proof rollups (before acquiring parentLS.mu), binds verified
// upstream inputs, signs StageReport, applies Option C3 path-lease transitions,
// and selectively wakes required witnesses.
func (m *Manager) ReportWork(req ReportWorkRequest) (*TaskRecord, error) {
	return m.reportWorkWithExpectedGen(req, 0)
}

func (m *Manager) reportWorkWithExpectedGen(req ReportWorkRequest, expectedGen uint64) (*TaskRecord, error) {
	if req.Attestation != nil && strings.TrimSpace(req.Attestation.MetadataHash) != "" {
		return nil, errors.New("attestation.metadata_hash is server-computed and cannot be supplied by caller")
	}
	ls, caller, err := m.resolveSwarmAndMember(req.SwarmID, req.CallerConvID)
	if err != nil {
		return nil, err
	}
	taskName := sanitizeName(req.TaskName)
	if strings.TrimSpace(req.Content) == "" {
		return nil, errors.New("content is required when reporting work")
	}

	// Pre-lock phase: inspect referenced child swarms, auto-finish if requested,
	// reject any still-active child swarm, and build/store signed ChildSwarmProofRollups
	// strictly BEFORE acquiring parentLS.mu.Lock() (zero parent->child->parent deadlock!).
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	preRec, preOK := ls.aggregate.LookupTask(taskName)
	if !preOK {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if preRec.Status != TaskStatusActive || preRec.Lease == nil {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("task %q is not active (status=%s)", taskName, preRec.Status)
	}
	if preRec.Assignee != caller {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("only leased worker @%s may report work on task %q (caller=@%s)", preRec.Assignee, taskName, caller)
	}
	if expectedGen > 0 && preRec.Generation != expectedGen {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("task %q generation mismatch: expected=%d live=%d", taskName, expectedGen, preRec.Generation)
	}
	preOutputs := slices.Clone(preRec.Outputs)
	preWorkOutcome := req.Outcome
	if preWorkOutcome == "" {
		preWorkOutcome = nex.WorkCompleted
	}
	if preWorkOutcome == nex.WorkCompleted && !ls.matchesScriptumLocked(preRec, req.scriptum) {
		ls.mu.RUnlock()
		return nil, errors.New("active Scriptum draft requires nex_workspace action scriptum_report")
	}
	preSlot := sanitizeName(req.Slot)
	if preSlot == VerifyReceiptSlotName || preSlot == SpeculumQuorumSlotName {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("the %s slot is server-generated", preSlot)
	}
	for key := range req.AdditionalSlots {
		ck := sanitizeName(key)
		if ck == VerifyReceiptSlotName || ck == SpeculumQuorumSlotName {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("the %s slot is server-generated", ck)
		}
	}
	if mth := taskMethod(preRec); mth.slot != "" {
		if preSlot == mth.slot {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("the %s slot is server-generated", mth.slot)
		}
		for key := range req.AdditionalSlots {
			if sanitizeName(key) == mth.slot {
				ls.mu.RUnlock()
				return nil, fmt.Errorf("the %s slot is server-generated", mth.slot)
			}
		}
	}
	isStagedSubSlot := preWorkOutcome == nex.WorkCompleted &&
		len(preOutputs) > 1 &&
		preSlot != "" &&
		preSlot != preOutputs[0] &&
		len(req.AdditionalSlots) == 0 &&
		len(req.ChildSwarmIDs) == 0 &&
		!req.AutoFinishChildren
	if isStagedSubSlot && !slices.Contains(preOutputs, preSlot) {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("slot %q is not declared in task %q outputs (%v)", req.Slot, taskName, preOutputs)
	}
	delivery, err := ls.coordinateLocked(ls.mu.RLocker(), localCommand{
		Op: "work_report", From: caller, TaskID: preRec.TaskID, Generation: preRec.Generation,
		ProtocolID: preRec.ProtocolID, Request: req,
	}, req.CallerConvID, preRec)
	if err != nil {
		ls.mu.RUnlock()
		return nil, err
	}
	if delivery.id != "" {
		expectedGen = preRec.Generation
	}
	if isStagedSubSlot {
		preMem := ls.aggregate.Member(caller)
		if _, eligErr := verifyWorkerReportEligibilityLocked(ls, preMem, preRec, req.Attestation, strings.TrimSpace(modelguide.EligibilityPolicySHA()), reportModelStable(preRec, preMem, req.Attestation), preWorkOutcome); eligErr != nil {
			ls.mu.RUnlock()
			return nil, eligErr
		}
		contributionGeneration := preRec.Generation
		ls.mu.RUnlock()
		return m.stageContributionSubSlot(ls, caller, taskName, preSlot, req, contributionGeneration, delivery)
	}
	parentSwarmID := ls.aggregate.SwarmID()
	parentTaskID := preRec.TaskID
	parentGen := preRec.Generation
	parentArts := ls.artifacts
	preWorkerPub, preWorkerPubOK, _ := ls.vault.PublicKey(caller)
	var recordedChildren []string
	recordedSet := make(map[string]bool)
	if preRec.DelegatedChildSwarmID != "" {
		recordedChildren = append(recordedChildren, preRec.DelegatedChildSwarmID)
		recordedSet[preRec.DelegatedChildSwarmID] = true
	}
	for _, cid := range preRec.ChildSwarmIDs {
		if cid != "" && !recordedSet[cid] {
			recordedChildren = append(recordedChildren, cid)
			recordedSet[cid] = true
		}
	}
	for _, cid := range req.ChildSwarmIDs {
		cid = strings.TrimSpace(cid)
		if cid == "" {
			continue
		}
		if !recordedSet[cid] {
			ls.mu.RUnlock()
			return nil, fmt.Errorf("child swarm %q is not a recorded child of task %q (%s)", cid, taskName, parentTaskID)
		}
	}
	mergedChildren := recordedChildren
	preArtifacts := make(map[string]nex.ArtifactRef, len(preRec.Artifacts))
	for k, v := range preRec.Artifacts {
		preArtifacts[k] = v
	}
	ls.mu.RUnlock()

	var serverMetadataHash string
	var rollupDigests []string
	var extraOutputs []nex.NamedArtifact
	var extraEvidence []string
	var manifestClaims []string
	extraTaskArtifacts := make(map[string]nex.ArtifactRef)
	var summedChildTokens uint64

	if len(mergedChildren) > 0 {
		for _, cid := range mergedChildren {
			childLS, localErr := m.getLiveShallow(cid)
			if localErr == nil && childLS != nil {
				if childLS.active.Load() {
					if req.AutoFinishChildren {
						if _, fErr := m.finishSwarmCascadeWithForce(context.Background(), cid, req.CallerConvID, SwarmStatusCompleted, true, true, false); fErr != nil {
							return nil, fmt.Errorf("auto_finish_children failed for child swarm %s: %w", cid, fErr)
						}
					} else {
						return nil, fmt.Errorf("child swarm %s is still active; finish/prune it or pass auto_finish_children=true before reporting work", cid)
					}
				}
				rollup, raw, rErr := m.buildChildSwarmProofRollup(parentSwarmID, taskName, parentTaskID, parentGen, cid)
				if rErr != nil {
					return nil, fmt.Errorf("build child proof rollup for %s: %w", cid, rErr)
				}
				rRef, pErr := parentArts.Put(raw, "application/json")
				if pErr != nil {
					return nil, fmt.Errorf("store child proof rollup for %s: %w", cid, pErr)
				}
				slotName := "child_rollup:" + cid
				extraOutputs = append(extraOutputs, nex.NamedArtifact{Name: slotName, Ref: rRef})
				extraEvidence = append(extraEvidence, rRef.Digest)
				extraTaskArtifacts[slotName] = rRef
				rollupDigests = append(rollupDigests, rRef.Digest)
				manifestClaims = append(manifestClaims, rRef.Digest)
				if len(rollup.DelegationGrantHash) == 64 {
					manifestClaims = append(manifestClaims, rollup.DelegationGrantHash)
				}
				if len(rollup.DescendantWorkersDigest) == 64 {
					manifestClaims = append(manifestClaims, rollup.DescendantWorkersDigest)
				}
				summedChildTokens += rollup.ResourceTotals.Used
			} else {
				// Remote Comlink child: verify pre-attached rollup + optional archive exist in parent ArtifactStore.
				slotName := "child_rollup:" + cid
				rRef, hasRollup := preArtifacts[slotName]
				if !hasRollup || rRef.Digest == "" {
					return nil, fmt.Errorf("referenced child swarm %s not found locally and has no attached remote child rollup", cid)
				}
				raw, gErr := parentArts.GetByDigest(rRef.Digest)
				if gErr != nil {
					return nil, fmt.Errorf("verify attached remote rollup for %s: %w", cid, gErr)
				}
				var rollup ChildSwarmProofRollup
				if uErr := json.Unmarshal(raw, &rollup); uErr != nil {
					return nil, fmt.Errorf("decode attached remote rollup for %s: %w", cid, uErr)
				}
				if rollup.ChildSwarmID != cid || rollup.ParentSwarmID != parentSwarmID || rollup.ParentTaskID != parentTaskID {
					return nil, fmt.Errorf("attached remote rollup for %s parent binding mismatch (got child=%q parent_swarm=%q parent_task_id=%q; want child=%q parent_swarm=%q parent_task_id=%q)",
						cid, rollup.ChildSwarmID, rollup.ParentSwarmID, rollup.ParentTaskID, cid, parentSwarmID, parentTaskID)
				}
				if preWorkerPubOK {
					if vErr := verifyChildSwarmProofRollup(&rollup, preWorkerPub); vErr != nil {
						return nil, fmt.Errorf("verify attached remote rollup signature for %s: %w", cid, vErr)
					}
				}
				extraOutputs = append(extraOutputs, nex.NamedArtifact{Name: slotName, Ref: rRef})
				extraEvidence = append(extraEvidence, rRef.Digest)
				extraTaskArtifacts[slotName] = rRef
				rollupDigests = append(rollupDigests, rRef.Digest)
				manifestClaims = append(manifestClaims, rRef.Digest)
				if len(rollup.DelegationGrantHash) == 64 {
					manifestClaims = append(manifestClaims, rollup.DelegationGrantHash)
				}
				if len(rollup.DescendantWorkersDigest) == 64 {
					manifestClaims = append(manifestClaims, rollup.DescendantWorkersDigest)
				}
				if archRef, hasArch := preArtifacts["remote_proof_archive:"+cid]; hasArch && archRef.Digest != "" {
					extraOutputs = append(extraOutputs, nex.NamedArtifact{Name: "remote_proof_archive:" + cid, Ref: archRef})
					extraEvidence = append(extraEvidence, archRef.Digest)
				}
				summedChildTokens += rollup.ResourceTotals.Used
			}
		}
		if len(rollupDigests) == 1 {
			serverMetadataHash = rollupDigests[0]
		} else if len(rollupDigests) > 1 {
			serverMetadataHash = nex.Hash(sortUniqueStrings(rollupDigests))
		}
		manifestClaims = sortUniqueStrings(manifestClaims)
	}

	ls.mu.Lock()
	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if rec.Status != TaskStatusActive || rec.Lease == nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q is not active (status=%s)", taskName, rec.Status)
	}
	if rec.Assignee != caller {
		ls.mu.Unlock()
		return nil, fmt.Errorf("only leased worker @%s may report work on task %q (caller=@%s)", rec.Assignee, taskName, caller)
	}
	if rec.TaskID != parentTaskID || rec.Generation != parentGen {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q generation changed concurrently during report preparation; retry", taskName)
	}
	if preWorkOutcome == nex.WorkCompleted && !ls.matchesScriptumLocked(rec, req.scriptum) {
		ls.mu.Unlock()
		return nil, errors.New("Scriptum session changed during report preparation")
	}
	if expectedGen > 0 && rec.Generation != expectedGen {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q generation mismatch: expected=%d live=%d", taskName, expectedGen, rec.Generation)
	}
	if rec.DelegatedChildSwarmID != "" && !recordedSet[rec.DelegatedChildSwarmID] {
		ls.mu.Unlock()
		return nil, fmt.Errorf("child swarm %q was sprouted concurrently on task %q during report preparation; retry", rec.DelegatedChildSwarmID, taskName)
	}
	for _, cid := range rec.ChildSwarmIDs {
		if cid != "" && !recordedSet[cid] {
			ls.mu.Unlock()
			return nil, fmt.Errorf("child swarm %q was attached concurrently on task %q during report preparation; retry", cid, taskName)
		}
	}

	opTok, opOwned, opErr := ls.acquireTaskOpLocked(taskName, 0)
	if opErr != nil {
		ls.mu.Unlock()
		return nil, opErr
	}

	workerID, workerPub, ok, err := ls.vault.Identity(caller)
	if err != nil || !ok {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, fmt.Errorf("worker @%s identity missing", caller)
	}
	effProtoVer := req.ProtocolVersion
	if effProtoVer != 0 && effProtoVer != ProtocolVersionV3 {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, fmt.Errorf("unsupported report protocol_version %d (want %d)", req.ProtocolVersion, ProtocolVersionV3)
	}
	if effProtoVer == 0 {
		if rec.ProtocolVersion > 0 {
			effProtoVer = rec.ProtocolVersion
		} else if ls.aggregate.ProtocolVersion() > 0 {
			effProtoVer = ls.aggregate.ProtocolVersion()
		}
	}
	if effProtoVer < ProtocolVersionV3 {
		effProtoVer = ProtocolVersionV3
	}
	prevCausalStageID := strings.TrimSpace(rec.CausalStageID)
	effSpecGroupCheck := nonEmpty(strings.TrimSpace(req.SpeculativeGroup), strings.TrimSpace(rec.SpeculativeGroup))
	if effSpecGroupCheck != "" && hasVerifiedSpeculativeWinnerLocked(ls, taskName, effSpecGroupCheck) {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, fmt.Errorf("speculative_group %q already has a verified winner", effSpecGroupCheck)
	}
	specReqWitnessCount := len(rec.RequiredWitnesses)
	causalStageID := sanitizeName(req.CausalStageID)
	if causalStageID == "" {
		if rec.Generation > 1 {
			causalStageID = fmt.Sprintf("%s-g%d", taskName, rec.Generation)
		} else {
			causalStageID = taskName
		}
	}
	if effProtoVer == ProtocolVersionV3 && strings.TrimSpace(req.CausalStageID) != "" {
		// causalStageID is already normalized above.
	}

	slot := sanitizeName(req.Slot)
	if slot == "" {
		if len(rec.Outputs) > 0 {
			slot = rec.Outputs[0]
		} else {
			slot = "output"
		}
	}
	workOutcome := req.Outcome
	if workOutcome == "" {
		workOutcome = nex.WorkCompleted
	}
	allowedSlots := rec.Outputs
	if workOutcome != nex.WorkCompleted && len(rec.FailureOutputs) > 0 {
		allowedSlots = rec.FailureOutputs
	}
	if workOutcome == nex.WorkCompleted && len(rec.Outputs) > 0 && req.Slot != "" && !slices.Contains(rec.Outputs, slot) {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, fmt.Errorf("slot %q is not declared in task %q outputs (%v); omit slot or use %q", req.Slot, taskName, rec.Outputs, rec.Outputs[0])
	}
	additionalSlotContent := make(map[string]string, len(req.AdditionalSlots))
	for rawKey, val := range req.AdditionalSlots {
		ck := sanitizeName(rawKey)
		if ck == "" {
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, fmt.Errorf("additional_slots contains empty/invalid slot name %q", rawKey)
		}
		if ck == slot {
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, fmt.Errorf("additional_slots cannot duplicate primary slot %q", ck)
		}
		if strings.TrimSpace(val) == "" {
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, fmt.Errorf("additional_slots[%q] content must not be empty", rawKey)
		}
		if len(allowedSlots) > 0 && !slices.Contains(allowedSlots, ck) {
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, fmt.Errorf("additional slot %q is not declared in task %q outputs (%v)", rawKey, taskName, allowedSlots)
		}
		if _, dup := additionalSlotContent[ck]; dup {
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, fmt.Errorf("additional_slots contains duplicate normalized slot %q", ck)
		}
		additionalSlotContent[ck] = val
	}
	stagedArtifacts := make(map[string]nex.ArtifactRef, len(rec.Artifacts))
	for k, v := range rec.Artifacts {
		stagedArtifacts[k] = v
	}
	allowedSlotsCopy := slices.Clone(allowedSlots)
	pinnedDeps := slices.Clone(rec.PinnedDeps)
	callerMem := ls.aggregate.Member(caller)
	callerConvID := ""
	if callerMem != nil {
		callerConvID = callerMem.ConversationID
	}
	stableModel := reportModelStable(rec, callerMem, req.Attestation)
	workerEligDec, workerEligErr := verifyWorkerReportEligibilityLocked(ls, callerMem, rec, req.Attestation, strings.TrimSpace(modelguide.EligibilityPolicySHA()), stableModel, workOutcome)
	if workerEligErr != nil {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, workerEligErr
	}
	reportPolicySHA := strings.TrimSpace(workerEligDec.PolicySHA)
	reportModelEnum, reportModelLabel, reportModelReq, reportClaimSHA := callerMem.ModelEnum, callerMem.ModelLabel, callerMem.ModelRequested, rec.ClaimModelSHA256
	reportMemberModelSHA := claimModelSHA256(callerMem)
	workAtt := buildExecutionAttestationWithMetadata(callerMem, req.Attestation, serverMetadataHash)
	h := rec.AttemptHeight
	if h >= rec.WorkByHeight {
		h = rec.WorkByHeight - 1
	}
	protoID := rec.ProtocolID
	scope := rec.Scope
	gen := rec.Generation
	purpose := rec.Purpose
	method := taskMethod(rec)
	arts := ls.artifacts
	reportSigner := memberSigner{vault: ls.vault, member: caller}
	snapGen := rec.Generation
	snapHead := rec.ProtocolHead
	snapStatus := rec.Status

	var reportTokenTotal uint64 = summedChildTokens
	if m.usageTracker != nil && callerConvID != "" {
		ownTok := m.usageTracker.TotalTokensForConvs([]string{callerConvID})
		if ownTok > reportTokenTotal {
			reportTokenTotal = ownTok
		} else if len(mergedChildren) == 0 {
			reportTokenTotal = ownTok
		}
	}

	var reportMember lifecycle.MemberIdentity
	var reportEnrollment lifecycle.EnrollmentObservation
	if callerMem != nil {
		reportMember = lifecycle.MemberIdentity{Name: callerMem.Name, ConversationID: callerMem.ConversationID, PublicID: callerMem.PublicID, CreatedAt: callerMem.CreatedAt}
		reportEnrollment = lifecycle.ObserveEnrollment(callerMem)
	}
	autoVerifyWorkspace, autoVerifyBaseRef := resolveTaskWorkspaceAndBaseRefLocked(ls, callerMem)
	autoVerifyOwnedPaths := slices.Clone(rec.OwnedPaths)
	autoVerifyReadOnly := rec.ReadOnly
	reportSiblingScopes := CollectSiblingTaskScopesLocked(ls, taskName)
	autoReproTask := &TaskRecord{
		Name:               rec.Name,
		ReproductionSHA256: rec.ReproductionSHA256,
		CostTier:           rec.CostTier,
		ReadOnly:           rec.ReadOnly,
		OwnedPaths:         slices.Clone(rec.OwnedPaths),
	}
	autoReproTransport := ""
	if callerMem != nil {
		autoReproTransport = callerMem.Transport
	}
	autoReproHasRelease := swarmHasReleaseDeliveryTargetLocked(ls)
	slotInput := buildPreparedReviewSlotInputLocked(ls, rec, workerPub, callerMem)
	preCriticTask := &TaskRecord{
		Name:               rec.Name,
		Purpose:            rec.Purpose,
		AcceptanceCriteria: rec.AcceptanceCriteria,
		CostTier:           rec.CostTier,
		OwnedPaths:         slices.Clone(rec.OwnedPaths),
		Generation:         rec.Generation,
		CodeReworkCount:    rec.CodeReworkCount,
		ReadOnly:           rec.ReadOnly,
	}
	if m.operationJournal != nil {
		if err := ls.persistDurableProjectionLocked(); err != nil {
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, err
		}
	}
	// Release ls.mu strictly for pure artifact/Nexum I/O while inFlightOps[taskName] serializes this task.
	ls.mu.Unlock()

	var journalReport *taskJournal
	var reportTransition lifecycle.ReportTransition
	var artRef nex.ArtifactRef
	var sealedStream *SealedStreamingReport
	var reportReceipt lifecycle.ReportReceipt
	var builtSlotState *ReviewSlotTaskState
	var builtSlotSess *nex.ReviewSlotSession
	var head string
	var ioErr error
	reportAdapter := commitment.ReportAdapter{Artifacts: arts, Signer: reportSigner}
	var reportArtifacts lifecycle.ReportArtifacts
	if method.slot != "" && workOutcome == nex.WorkCompleted {
		reportArtifacts, ioErr = method.report(arts, req.Content, m.nowForLineage())
		switch method.slot {
		case aggregationSlot:
			req.Summary = nonEmpty(req.Summary, "Verified signed Concordia summaries")
		case counterexampleSlot:
			req.Summary = nonEmpty(req.Summary, "Instantia found no counterexample in the pinned suite")
		}
	} else {
		reportArtifacts, ioErr = reportAdapter.StoreArtifacts(lifecycle.ReportArtifactCommand{
			Content: req.Content, MediaType: req.MediaType, AdditionalSlots: additionalSlotContent, StagedArtifacts: stagedArtifacts,
		})
	}
	if ioErr == nil {
		artRef = reportArtifacts.Primary
		for name, ref := range reportArtifacts.AdditionalArtifacts {
			extraTaskArtifacts[name] = ref
		}
	}
	if ioErr == nil && (req.StreamingReport != nil || len(req.StreamingCheckpoints) > 0 || req.StreamingSealSigned) {
		sr, sErr := m.handleWorkReportStreaming(arts, workerID, workerPub, parentTaskID, gen, req, purpose)
		if sErr != nil {
			ioErr = sErr
		} else {
			sealedStream = &sr
			extraTaskArtifacts["streaming_report"] = sr.ArtifactRef
			extraOutputs = append(extraOutputs, nex.NamedArtifact{Name: "streaming_report", Ref: sr.ArtifactRef})
			extraEvidence = append(extraEvidence, sr.ArtifactRef.Digest)
			manifestClaims = append(manifestClaims, sr.SealedRootDigest)
		}
	}
	var autoVerifyReceipt *ReportVerifyReceipt
	var autoVerifyRef nex.ArtifactRef
	if ioErr == nil {
		if vr, vrRef, vrErr := m.maybeAutoVerifyOnReport(arts, parentSwarmID, taskName, gen, workOutcome, autoVerifyReadOnly, autoVerifyWorkspace, autoVerifyOwnedPaths); vrErr != nil {
			log.Printf("[swarm] auto-verify receipt skipped for %s/%s: %v", parentSwarmID, taskName, vrErr)
		} else if vr != nil && vrRef.Digest != "" {
			autoVerifyReceipt = vr
			autoVerifyRef = vrRef
			extraTaskArtifacts[VerifyReceiptSlotName] = vrRef
			extraOutputs = append(extraOutputs, nex.NamedArtifact{Name: VerifyReceiptSlotName, Ref: vrRef})
			extraEvidence = append(extraEvidence, vrRef.Digest)
			manifestClaims = append(manifestClaims, vrRef.Digest)
			if isHex64(vr.ReceiptDigest) {
				manifestClaims = append(manifestClaims, vr.ReceiptDigest)
			}
			manifestClaims = sortUniqueStrings(manifestClaims)
		}
		if qr, qrRef, qrErr := m.maybeAutoSpeculumQuorumOnReport(arts, parentSwarmID, autoReproTask, gen, workOutcome, autoReproTransport, autoReproHasRelease, autoVerifyWorkspace, autoVerifyBaseRef, autoVerifyOwnedPaths); qrErr != nil {
			log.Printf("[swarm] speculum_quorum receipt skipped for %s/%s: %v", parentSwarmID, taskName, qrErr)
		} else if qr != nil && qrRef.Digest != "" {
			extraTaskArtifacts[SpeculumQuorumSlotName] = qrRef
			extraOutputs = append(extraOutputs, nex.NamedArtifact{Name: SpeculumQuorumSlotName, Ref: qrRef})
			extraEvidence = append(extraEvidence, qrRef.Digest)
			manifestClaims = append(manifestClaims, qrRef.Digest)
			manifestClaims = sortUniqueStrings(manifestClaims)
		}
	}
	var wakeDiffSummary string
	var witnessDiffCtx localWitnessDiffContext
	if ioErr == nil && workOutcome == nex.WorkCompleted {
		diffCtx, diffCancel := context.WithTimeout(context.Background(), 3*time.Second)
		if !autoVerifyReadOnly && len(autoVerifyOwnedPaths) > 0 && autoVerifyWorkspace != "" {
			wakeDiffSummary = ComputeScopedDiffSummary(diffCtx, autoVerifyWorkspace, autoVerifyBaseRef, autoVerifyOwnedPaths)
		}
		witnessDiffCtx = buildLocalWitnessDiffContext(diffCtx, arts, parentSwarmID, autoVerifyWorkspace, autoVerifyBaseRef, taskName, autoVerifyReadOnly, autoVerifyOwnedPaths, reportSiblingScopes)
		diffCancel()
	} else if len(reportSiblingScopes) > 0 {
		witnessDiffCtx.SiblingSummary = formatCompactSiblingOwnedPaths(reportSiblingScopes)
	}
	var preCriticRes critic.Result
	var preCriticOK bool
	if ioErr == nil {
		preCriticArtifacts := make(map[string]nex.ArtifactRef, len(reportArtifacts.StagedArtifacts)+len(extraTaskArtifacts))
		for name, ref := range reportArtifacts.StagedArtifacts {
			if name == slot {
				continue
			}
			preCriticArtifacts[name] = ref
		}
		for name, ref := range extraTaskArtifacts {
			preCriticArtifacts[name] = ref
		}
		criticCtx, criticCancel := context.WithTimeout(context.Background(), 2*time.Second)
		preCriticRes, preCriticOK = m.evaluatePreSubmissionReportCritic(
			criticCtx,
			parentSwarmID,
			preCriticTask,
			slot,
			req.Content,
			nonEmpty(req.Summary, truncateText(req.Content, 240)),
			workOutcome,
			artRef,
			preCriticArtifacts,
			autoVerifyReceipt,
			arts,
		)
		criticCancel()
	}
	if ioErr == nil {
		commit := lifecycle.ReportCommit{
			MethodHash: method.hash(),
			TaskName:   taskName, ProtocolID: protoID, Scope: scope, Slot: slot, Purpose: purpose, Summary: nonEmpty(req.Summary, truncateText(req.Content, 240)),
			Expected: lifecycle.TaskVersion{Generation: snapGen, ProtocolHead: snapHead, Status: snapStatus},
			Height:   h, Worker: workerPub, Outcome: workOutcome, Artifacts: reportArtifacts,
			AllowedSlots: allowedSlotsCopy, PinnedDependencies: pinnedDeps, ExtraOutputs: extraOutputs,
			ExtraEvidence: extraEvidence, ManifestClaims: manifestClaims, Attestation: workAtt, TokenTotal: reportTokenTotal,
		}
		var streamMetadata *lifecycle.ReportStreamingMetadata
		if sealedStream != nil {
			streamMetadata = &lifecycle.ReportStreamingMetadata{CheckpointCount: sealedStream.CheckpointCount, RootDigest: sealedStream.SealedRootDigest}
		}
		reportCausalStage := ""
		if effProtoVer == ProtocolVersionV3 || strings.TrimSpace(req.CausalStageID) != "" {
			reportCausalStage = causalStageID
		}
		reportTransition = lifecycle.ReportTransition{
			ReportModelStable: stableModel,
			Expected:          commit.Expected, Height: h, Summary: nonEmpty(req.Summary, truncateText(req.Content, 240)),
			Slot: slot, PrimaryArtifact: artRef, ExtraArtifacts: extraTaskArtifacts,
			ProtocolVersion: effProtoVer, CausalStageID: reportCausalStage, Streaming: streamMetadata,
			SpeculativeGroup: req.SpeculativeGroup, SpeculativeAttemptID: req.SpeculativeAttemptID, SpeculativeWinner: req.SpeculativeWinner,
			ChildSwarmIDs: mergedChildren, ChildRollupDigests: rollupDigests,
		}
		var preparedReport commitment.ReportPayloadV3
		if m.operationJournal != nil {
			preparedReport, ioErr = reportAdapter.PrepareReportV3(commit)
			if ioErr == nil {
				ioErr = syncReportArtifacts(arts, preparedReport)
			}
			if ioErr == nil {
				ls.mu.Lock()
				if !ls.aggregate.MatchesTaskVersion(taskName, commit.Expected) || !reportMember.MatchesEnrollment(ls.aggregate.Member(caller)) {
					ioErr = fmt.Errorf("task %q state changed before report attempt", taskName)
				} else {
					journalReport, ioErr = m.beginTaskJournalLocked(ls, reportOperationKind, caller, taskName, commit.Expected,
						reportCheckpoint{Version: 1, Member: reportMember, Commit: commit, Prepared: preparedReport, Transition: reportTransition, Streaming: sealedStream,
							PolicySHA: reportPolicySHA, WorkerModelEnum: reportModelEnum, WorkerModelLabel: reportModelLabel, WorkerModelReq: reportModelReq, ClaimModelSHA256: reportClaimSHA, PeerAttested: hasConcretePeerModelAttestation(req.Attestation)})
				}
				ls.mu.Unlock()
			}
		}
		if ioErr == nil && reportCausalStage != "" {
			ioErr = m.recordV3TaskReportCausal(ls, parentSwarmID, prevCausalStageID, causalStageID, int(gen), workerPub.ID(), artRef.Digest)
		}
		if ioErr == nil && m.operationJournal == nil {
			preparedReport, ioErr = reportAdapter.PrepareReportV3(commit)
		}
		if ioErr == nil {
			stores, _, releaseStores, sErr := ls.residency.Acquire()
			if sErr != nil {
				ioErr = fmt.Errorf("acquire swarm stores for report %q: %w", taskName, sErr)
			} else {
				reportAdapter.Stores = stores
				var receiptV3 commitment.ReportReceiptV3
				receiptV3, ioErr = reportAdapter.CommitPreparedReportV3(commit, preparedReport)
				if ioErr == nil {
					reportReceipt = reportReceiptFromV3(receiptV3)
					head = reportReceipt.ProtocolHead
					if len(slotInput.reqWitnesses) > 0 && len(slotInput.coordPub.Signing) > 0 {
						slotInput.reportDigest = nonEmpty(receiptV3.Report.Digest, artRef.Digest)
						if preparedReport.Manifest != nil {
							slotInput.manifest = *preparedReport.Manifest
						}
						var slotErr error
						builtSlotState, builtSlotSess, slotErr = buildReviewSlotStateFromSpec(ls.vault, stores, slotInput)
						if slotErr != nil {
							ioErr = slotErr
						}
					}
				}
				releaseStores()
			}
		}
	}

	ls.mu.Lock()
	defer func() {
		// Defensive cleanup only if a panic escaped before explicit unlock.
	}()
	if ioErr != nil {
		if journalReport != nil {
			ioErr = ls.retainTaskJournalLocked(journalReport, opTok, ErrReportOutcomeUnknown, ioErr)
		}
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, ioErr
	}
	liveTask := ls.aggregate.Task(taskName)
	liveCaller := ls.aggregate.Member(caller)
	if liveTask == nil || !ls.aggregate.MatchesTaskVersion(taskName, lifecycle.TaskVersion{Generation: snapGen, ProtocolHead: snapHead, Status: snapStatus}) || (journalReport != nil && !reportMember.MatchesEnrollment(liveCaller)) ||
		(liveCaller != nil && (liveCaller.ModelEnum != reportModelEnum || liveCaller.ModelLabel != reportModelLabel || liveCaller.ModelRequested != reportModelReq || claimModelSHA256(liveCaller) != reportMemberModelSHA)) ||
		liveTask.ClaimModelSHA256 != reportClaimSHA {
		err := fmt.Errorf("task %q state changed concurrently during work report", taskName)
		if journalReport != nil {
			err = ls.retainTaskJournalLocked(journalReport, opTok, ErrReportOutcomeUnknown, err)
		}
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, err
	}
	liveStableModel := reportModelStableWithPolicy(liveTask, liveCaller, req.Attestation, reportPolicySHA)
	if _, eligErr := verifyWorkerReportEligibilityLocked(ls, liveCaller, liveTask, req.Attestation, reportPolicySHA, liveStableModel, workOutcome); eligErr != nil {
		if journalReport != nil {
			eligErr = ls.retainTaskJournalLocked(journalReport, opTok, ErrReportOutcomeUnknown, eligErr)
		}
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, eligErr
	}
	reportTransition.ReportModelStable = reportTransition.ReportModelStable && liveStableModel
	now := m.nowForLineage().UTC()
	reportTransition.Receipt, reportTransition.Now = reportReceipt, now
	curTaskForSpec := ls.aggregate.Task(taskName)
	effSpecGroup := strings.TrimSpace(reportTransition.SpeculativeGroup)
	if effSpecGroup == "" && curTaskForSpec != nil {
		effSpecGroup = strings.TrimSpace(curTaskForSpec.SpeculativeGroup)
	}
	keepSpeculativeBackups := false
	if effSpecGroup != "" {
		if hasVerifiedSpeculativeWinnerLocked(ls, taskName, effSpecGroup) {
			err := fmt.Errorf("speculative_group %q already has a verified winner", effSpecGroup)
			if journalReport != nil {
				err = ls.retainTaskJournalLocked(journalReport, opTok, ErrReportOutcomeUnknown, err)
			}
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, err
		}
		keepSpeculativeBackups = hasSpeculativeSiblingsLocked(ls, taskName, effSpecGroup)
		if keepSpeculativeBackups && specReqWitnessCount > 0 && reportTransition.SpeculativeWinner {
			if gateOut, gErr := RacerPolicySettlementGate(RacerPolicySettlementGateInput{
				Event:             "report",
				WitnessApproved:   false,
				AlreadyHasWinner:  false,
				FirstVerifiedWins: true,
			}); gErr == nil && gateOut.Ruling != "grant" {
				reportTransition.SpeculativeWinner = false
			}
		}
	}
	if journalReport != nil {
		if err := journalReport.receipt(savedReport{Transition: reportTransition, SlotState: builtSlotState}); err != nil {
			err = ls.retainTaskJournalLocked(journalReport, opTok, ErrReportOutcomeUnknown, err)
			ls.releaseTaskOpLocked(taskName, opTok, opOwned)
			ls.mu.Unlock()
			return nil, err
		}
	}
	transition, transitionErr := ls.aggregate.CommitReport(taskName, opTok, reportTransition)
	if transitionErr != nil {
		if journalReport != nil {
			transitionErr = ls.retainTaskJournalLocked(journalReport, opTok, ErrReportOutcomeUnknown, transitionErr)
		}
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, transitionErr
	}
	rec = transition.Task
	if builtSlotState != nil {
		if nextRec, sErr := ls.aggregate.SetTaskReviewSlotState(taskName, builtSlotState, builtSlotState.SubjectDigest, ""); sErr == nil {
			rec = nextRec
		}
		ls.setSlotSession(taskName, builtSlotSess)
	}
	if sealedStream != nil {
		ls.recordV3StreamingReport(taskName, sealedStream.Report)
	}
	m.recordReviewPortReportLocked(ls, rec, now)
	ls.aggregate.Touch(now)
	_, parkedRemote, _ := ls.aggregate.RecordReportActivity(reportEnrollment, taskName, lifecycle.VersionOf(rec), now)
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	ls.dirtySet.MarkMember(caller)
	if ls.treeTracker != nil {
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, now)
	}
	m.taskResources.ReleaseExecution(ls.swarmID, taskName, rec.Generation)
	m.releaseAIMDTaskSlot(ls.swarmID, taskName, rec.Generation, false)
	m.releaseRemotePeerTaskSlot(ls.swarmID, taskName)

	// Option C3 PathLeaseMode transition on ReportWork (leaf lock pathLeaseIndex.mu under ls.mu).
	var affectedSwarms []string
	bypassLocalPathIndex := memberBypassesLocalPathIndex(ls.aggregate.Member(caller))
	if !bypassLocalPathIndex && m.pathIndex != nil {
		leaseMode, _ := NormalizePathLeaseMode(ls.aggregate.PathLeaseMode())
		switch leaseMode {
		case PathLeaseModeDowngradeToReadOnReport:
			affectedSwarms = m.pathIndex.DowngradeWriteToReviewPin(ls.aggregate.SwarmID(), taskName)
			m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
		case PathLeaseModeReleaseOnReport:
			affectedSwarms = m.pathIndex.ReleaseTask(ls.aggregate.SwarmID(), taskName)
			m.notifyWorkspaceLeaseChanged(ls.aggregate.SwarmID(), ls.aggregate.WorkspaceURIs())
		case PathLeaseModeHoldThroughReview:
			// Hold exclusive write lease through review until settlement.
		}
	}

	// Selective @coordinator wake: wake @coordinator ONLY when no independent witnesses exist,
	// @coordinator is explicitly a required witness, or workOutcome != WorkCompleted.
	// Skip waking LLM witnesses on deterministic infrastructure/remote/code_sync failed_safely
	// reports when AutoSettle will not auto-retry (or once infra_retry_budget is exhausted):
	// Nexum requires signed witness reviews before resolving a task as rejected for gen+1, so
	// suppressing the witness while AutoSettle still has infra retries left strands the task.
	_, infraBudget := effectiveReworkBudgetsLocked(ls)
	needsWitnessForAutoInfraRetry := ls.aggregate.AutoSettle() &&
		len(rec.RequiredWitnesses) > 0 &&
		!slices.Contains(rec.RequiredWitnesses, RoleCoordinator) &&
		rec.InfraRetryCount < infraBudget
	isInfraFailedSafely := workOutcome == nex.WorkFailedSafely && reviewpolicy.IsInfraFailure(rec, nil)
	if workOutcome == nex.WorkFailedSafely && reviewpolicy.IsQuotaExhaustedWorkReport(rec.ReportSummary, req.Content) {
		attestedModel := ""
		if req.Attestation != nil {
			attestedModel = req.Attestation.ModelID
		}
		m.handleRemoteWorkerQuotaExhaustedLocked(ls, caller, taskName, attestedModel)
	}
	skipWitnessWakeOnInfraFailure := isInfraFailedSafely && !needsWitnessForAutoInfraRetry
	mentions := slices.Clone(rec.RequiredWitnesses)
	if skipWitnessWakeOnInfraFailure {
		mentions = []string{RoleCoordinator}
		if len(rec.RequiredWitnesses) > 0 {
			if next, markErr := ls.aggregate.MarkWitnessWakeSkipped(taskName, lifecycle.VersionOf(rec), opTok); markErr == nil {
				rec = next
			}
		}
	}
	wakeCoord := len(rec.RequiredWitnesses) == 0 ||
		slices.Contains(rec.RequiredWitnesses, RoleCoordinator) ||
		(workOutcome != nex.WorkCompleted && !(isInfraFailedSafely && needsWitnessForAutoInfraRetry))
	if wakeCoord && !slices.Contains(mentions, RoleCoordinator) {
		mentions = append(mentions, RoleCoordinator)
	}
	if workOutcome == nex.WorkSpecDefect {
		for _, rn := range ls.findSpecDefectRenegotiatorsLocked() {
			if !slices.Contains(mentions, rn) {
				mentions = append(mentions, rn)
			}
		}
		evID := fmt.Sprintf("spec-defect-reported-%s-g%d-%d", taskName, rec.Generation, ls.aggregate.BoardSeq()+1)
		defectSummary := fmt.Sprintf("Worker @%s reported specification_defect_reported on task %q (gen=%d)", caller, taskName, rec.Generation)
		ls.aggregate.AppendAttention(AttentionEvent{
			ID:         evID,
			Timestamp:  now,
			MemberName: caller,
			TaskName:   taskName,
			Kind:       EscalationKindSpecDefectReported,
			Summary:    defectSummary,
			Detail:     truncateText(rec.ReportSummary, 400),
			Pending:    false,
		})
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindSystem,
			Action:   EscalationKindSpecDefectReported,
			Author:   RoleCoordinator,
			Mentions: []string{RoleCoordinator},
			TaskName: taskName,
			Channel:  "task:" + taskName,
			Text:     defectSummary + " -> inspect and resolve via nex_task_resolve(outcome=\"reject\", disposition=\"renegotiate\"|\"refuse\", successor_specs=[...])",
			Head:     head,
			Meta: map[string]string{
				"work_outcome": string(workOutcome),
				"reporter":     caller,
				"generation":   fmt.Sprintf("%d", rec.Generation),
				"channel":      "task:" + taskName,
			},
		})
	}

	swarmID := ls.aggregate.SwarmID()
	unitKey := swarmID + ":" + taskName

	// Experiment #6 (flash_precheck_witness): on completed gen-1 reports with >=2
	// required witnesses mixing >=1 non-3P (Google) witness and >=1 3P (anthropic) witness,
	// defer the 3P wake until the non-3P pre-check witness approves (still keep in RequiredWitnesses).
	// Record deferred counts cleanly and keep wtuAvoidedEst=0 (unmeasured) rather than
	// summing dimensionless ModelWTUWeight multipliers as WTU.
	var precheckDeferredCount int
	if m != nil && workOutcome == nex.WorkCompleted && rec.Generation == 1 && !skipWitnessWakeOnInfraFailure && len(rec.RequiredWitnesses) >= 2 {
		if precheckOn, precheckEval := m.IsExperimentEnabledFast("flash_precheck_witness", unitKey); precheckOn {
			var (
				hasNon3P      bool
				deferredNames []string
			)
			for _, wn := range rec.RequiredWitnesses {
				if wn == caller || !slices.Contains(mentions, wn) {
					continue
				}
				wm := ls.aggregate.Member(wn)
				if wm == nil || wm.State == MemberStateKilled {
					continue
				}
				fam := witnessModelFamily(wm)
				if Is3PQuotaFamily(fam) && !wm.FallbackFrom3P {
					deferredNames = append(deferredNames, wn)
				} else {
					hasNon3P = true
				}
			}
			if hasNon3P && len(deferredNames) > 0 {
				precheckDeferredCount = len(deferredNames)
				deferredSet := make(map[string]bool, len(deferredNames))
				for _, dn := range deferredNames {
					deferredSet[dn] = true
				}
				mentions = slices.DeleteFunc(mentions, func(wn string) bool {
					return deferredSet[wn]
				})
				m.deferPrecheckWitnesses(swarmID, taskName, rec.Generation, deferredNames, 0, slot, artRef.Digest, int64(artRef.Size), []byte(req.Content), req.scriptum != nil, now)
				if m.bucketCtrl != nil {
					var bid string
					var bucketPct, hrsToReset float64
					deferFam := "anthropic"
					if dm := ls.aggregate.Member(deferredNames[0]); dm != nil {
						bid = m.memberBucketID(dm)
						bucketPct, hrsToReset = m.bucketTelemetrySnapshot(bid, now)
						deferFam = nonEmpty(witnessModelFamily(dm), "anthropic")
					}
					m.RecordRoutingDecisionTelemetry(swarmID, taskName, deferredNames[0], RoleVerifier, rec.CostTier, "", CascadeDecision{
						BucketID:        bid,
						Family:          deferFam,
						Operator:        "flash_precheck_defer",
						TelemetryReason: "flash_precheck_defer",
						BucketPct:       bucketPct,
						HoursToReset:    hrsToReset,
						WTUAvoidedEst:   0,
						Cascaded:        true,
					}, precheckEval.ExperimentID, precheckEval.Arm)
				}
			}
		}
	}

	reportMeta := map[string]string{"outcome": string(workOutcome), "slot": slot, "size": fmt.Sprintf("%d", artRef.Size), "channel": "task:" + taskName}
	if effSpecGroup != "" {
		reportMeta["speculative_group"] = effSpecGroup
		if att := nonEmpty(rec.SpeculativeAttemptID, reportTransition.SpeculativeAttemptID); att != "" {
			reportMeta["speculative_attempt_id"] = att
		}
		if keepSpeculativeBackups {
			// Keep sibling racers alive during independent witness review; never cancel losers on raw report.
			reportMeta["speculative_keep_backups"] = "true"
		}
	}
	if precheckDeferredCount > 0 {
		reportMeta["flash_precheck_deferred_count"] = strconv.Itoa(precheckDeferredCount)
	}
	if skipWitnessWakeOnInfraFailure {
		reportMeta["infra_failure_skipped_witnesses"] = "true"
	}
	if journalReport != nil {
		reportMeta["operation_id"] = journalReport.record.OperationID
	}
	if autoVerifyReceipt != nil && autoVerifyRef.Digest != "" {
		reportMeta["verify_receipt_digest"] = autoVerifyRef.Digest
		reportMeta["verify_receipt_status"] = autoVerifyReceipt.Status
		reportMeta["verify_receipt_exit_code"] = strconv.Itoa(autoVerifyReceipt.ExitCode)
	}
	if wakeDiffSummary != "" {
		reportMeta["scoped_diff_summary"] = wakeDiffSummary
	}
	if witnessDiffCtx.CompactWake != "" {
		reportMeta["review_diff_wake"] = witnessDiffCtx.CompactWake
	}
	if witnessDiffCtx.DiffStatBrief != "" {
		reportMeta["review_diff_stat"] = witnessDiffCtx.DiffStatBrief
	}
	if witnessDiffCtx.BundleDigest != "" {
		reportMeta["review_diff_bundle_digest"] = witnessDiffCtx.BundleDigest
	}
	if witnessDiffCtx.BundleSHA256 != "" {
		reportMeta["review_diff_bundle_sha256"] = witnessDiffCtx.BundleSHA256
	}
	if preCriticOK {
		annotateEvidenceCriticMeta(reportMeta, preCriticRes)
	}
	entry, reportBoardErr := m.appendBoardLocked(ls, BoardEntry{
		Kind:        BoardKindCommitment,
		Action:      "work_reported",
		Author:      caller,
		Mentions:    mentions,
		TaskName:    taskName,
		Channel:     "task:" + taskName,
		Text:        fmt.Sprintf("Reported %s on task %q (slot=%s, %d bytes): %s", workOutcome, taskName, slot, artRef.Size, rec.ReportSummary),
		ReceiptHash: head,
		Digest:      artRef.Digest,
		Head:        head,
		Meta:        delivery.meta(reportMeta),
	})
	if err := ls.finishTaskJournalLocked(journalReport, reportBoardErr); err != nil {
		err = ls.retainTaskJournalLocked(journalReport, opTok, ErrReportOutcomeUnknown, err)
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, err
	}
	m.scheduleDirtyFlushLocked(ls)
	cp := rec // Aggregate command results are already detached.
	var wakes []wakeRequest
	var execReviews []*MemberRecord
	var remoteReviews []*MemberRecord
	cascadedRemote := false
	deferLocalVerifiers := m.hasActiveTurnLoop()
	var deferredLocalVerifiers []string
	var deferredLocalWakes map[string]wakeRequest
	buildReviewWake := func(wn string, wm *MemberRecord, revDec modelguide.EligibilityDecision) wakeRequest {
		formattedCriteria := formatWakeAcceptanceCriteriaWithStore(arts, swarmID, taskName, rec.AcceptanceCriteria, maxWakeTaskTextLen)
		actionHint := fmt.Sprintf("- Review task %q (assignee=@%s, outcome=%s, sha256=%s, %d bytes): %s | Criteria: %s -> call `nex_artifact_read(swarm_id=%q, task_name=%q)` then `nex_witness_review(swarm_id=%q, task_name=%q, dissent=false|true, assessment=\"...\")`.",
			taskName, caller, workOutcome, artRef.Digest, artRef.Size, truncateText(rec.ReportSummary, 160), formattedCriteria, swarmID, taskName, swarmID, taskName)
		if req.scriptum != nil {
			actionHint += fmt.Sprintf(" Use `nex_workspace(action=\"scriptum_read\", swarm_id=%q, task_name=%q)` to replay the submitted patch before review. The checkout still contains the base file.", swarmID, taskName)
		}
		if slices.Contains(rec.RequiredWitnesses, wn) && revDec.Allowed {
			actionHint += revDec.Advice.Prompt()
		}
		if cal := ls.formatSplitCalibrationForWitnessLocked(rec, wn); cal != "" {
			actionHint += cal
		}
		if autoVerifyHint := formatAutoVerifyWakeHint(autoVerifyReceipt, autoVerifyRef); autoVerifyHint != "" {
			actionHint += autoVerifyHint
		}
		if wakeDiffSummary != "" {
			actionHint += " | Scoped Diff: " + wakeDiffSummary
		}
		if n6Suffix := witnessDiffCtx.FormatWakeSuffix(swarmID); n6Suffix != "" {
			actionHint += n6Suffix
		}
		if wn == RoleCoordinator && !slices.Contains(rec.RequiredWitnesses, RoleCoordinator) {
			if workOutcome == nex.WorkSpecDefect {
				actionHint = fmt.Sprintf("- Task %q reported specification_defect_reported by @%s (sha256=%s, %d bytes): %s -> after witness confirmation, renegotiate via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"reject\", disposition=\"renegotiate\", successor_specs=[...], reason=\"...\")` (or `disposition=\"refuse\"`; AutoSettle will NOT blindly rework).",
					taskName, caller, artRef.Digest, artRef.Size, truncateText(rec.ReportSummary, 160), swarmID, taskName)
			} else if skipWitnessWakeOnInfraFailure {
				actionHint = fmt.Sprintf("- Task %q reported failed_safely (infra/remote/code_sync failure) by @%s (sha256=%s, %d bytes): %s -> skipped LLM witness wakes to save quota; retry as gen+1 via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"reject\", auto_reclaim=true, reason=\"...\")` (closes this attempt as incomplete; no witness review needed) or close via `outcome=\"incomplete\"`.",
					taskName, caller, artRef.Digest, artRef.Size, truncateText(rec.ReportSummary, 160), swarmID, taskName)
			} else {
				actionHint = fmt.Sprintf("- Task %q reported %s by @%s (sha256=%s, %d bytes): %s -> inspect and decide via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=..., reason=\"...\")`.",
					taskName, workOutcome, caller, artRef.Digest, artRef.Size, truncateText(rec.ReportSummary, 160), swarmID, taskName)
			}
		}
		return wakeRequest{
			swarmID:      swarmID,
			memberName:   wn,
			convID:       wm.ConversationID,
			modelEnum:    wm.ModelEnum,
			seq:          entry.Seq,
			reason:       fmt.Sprintf("review requested on task %q (digest %.12s)", taskName, artRef.Digest),
			actionPrompt: actionHint,
			urgent:       true, // 50ms urgent handoff to witness
			commitment:   true,
			freshStatus:  true,
			review:       slices.Contains(rec.RequiredWitnesses, wn),
			taskName:     taskName,
			generation:   rec.Generation,
			deliveryKey:  reportWakeDeliveryKey(taskName, rec.Generation, entry.Seq),
		}
	}
	evalMentionEligibility := func(wn string, wm *MemberRecord) modelguide.EligibilityDecision {
		if slices.Contains(rec.RequiredWitnesses, wn) || wm.Role == RoleVerifier {
			return ls.reviewEligibilityLocked(wm, rec)
		}
		return ls.eligibilityForTaskLocked(wm, rec)
	}
	var dispatchedMentions []string
	for _, wn := range mentions {
		if wn == caller {
			continue
		}
		if wm := ls.aggregate.Member(wn); wm != nil && wm.State != MemberStateKilled {
			isReqWitness := slices.Contains(rec.RequiredWitnesses, wn)
			isCoordNotifyOnly := wn == RoleCoordinator && !isReqWitness
			if wm.Transport == TransportComlink {
				prevWM := cloneMember(wm)
				if m.maybeCascadeRemoteVerifierForDispatchLocked(ls, wm, taskName) {
					cascadedRemote, wm = true, cmp.Or(ls.aggregate.Member(wn), wm)
					if !isCoordNotifyOnly && !evalMentionEligibility(wn, wm).Allowed {
						wm = restoreMemberModelForTaskLocked(ls, prevWM, rec, now)
					}
				}
				if !isCoordNotifyOnly && (wm == nil || !evalMentionEligibility(wn, wm).Allowed) {
					continue
				}
				remoteReviews = append(remoteReviews, cloneMember(wm))
				dispatchedMentions = append(dispatchedMentions, wn)
				continue
			}
			if wm.Transport == TransportExec || activeconv.IsExecConvID(wm.ConversationID) {
				if m.execProcesses.Load() != nil && isReqWitness && ls.reviewEligibilityLocked(wm, rec).Allowed {
					execReviews = append(execReviews, wm)
					dispatchedMentions = append(dispatchedMentions, wn)
				}
				continue
			}
			if deferLocalVerifiers && wm.Role == RoleVerifier && isReqWitness {
				revDec := ls.reviewEligibilityLocked(wm, rec)
				if !revDec.Allowed {
					continue
				}
				deferredLocalVerifiers = append(deferredLocalVerifiers, wn)
				if deferredLocalWakes == nil {
					deferredLocalWakes = make(map[string]wakeRequest)
				}
				deferredLocalWakes[wn] = buildReviewWake(wn, wm, revDec)
				continue
			}
			prevWM := cloneMember(wm)
			if m.maybeCascadeLocalVerifierForDispatchLocked(ls, wm, taskName) || m.maybeApplyVerifierTieringLocked(ls, wm, rec) {
				cascadedRemote, wm = true, cmp.Or(ls.aggregate.Member(wn), wm)
				if !isCoordNotifyOnly && !evalMentionEligibility(wn, wm).Allowed {
					wm = restoreMemberModelForTaskLocked(ls, prevWM, rec, now)
				}
			}
			var revDec modelguide.EligibilityDecision
			if !isCoordNotifyOnly {
				if wm == nil {
					continue
				}
				revDec = evalMentionEligibility(wn, wm)
				if !revDec.Allowed {
					continue
				}
			}
			wakes = append(wakes, buildReviewWake(wn, wm, revDec))
			dispatchedMentions = append(dispatchedMentions, wn)
		}
	}
	if cascadedRemote {
		m.scheduleDirtyFlushLocked(ls)
	}
	m.endExperimentWorkerLocked(ls, rec, ls.aggregate.Member(caller))
	// Defer opening review usage windows for local verifiers handed to TurnLoop
	// so windows open only when ActionStartVerification actually dispatches them.
	m.startExperimentReviewsLocked(ls, rec, dispatchedMentions)
	jevSig := m.snapshotJevReportSignalLocked(ls, rec, caller, workOutcome, req.Content)
	if m.dynamicModel != nil {
		m.dynamicModel.onTaskReportedLocked(ls, rec, ls.aggregate.Member(caller), workOutcome)
	}
	if m.contextCompact != nil {
		m.contextCompact.onTaskReportedLocked(ls, rec, ls.aggregate.Member(caller), workOutcome)
	}
	if m != nil && workOutcome == nex.WorkCompleted && len(rec.OwnedPaths) > 0 && !m.closing.Load() {
		if fariOn, fariEval := m.IsExperimentEnabledFast("fari_candidate_telemetry", unitKey); fariOn {
			wsRoot := ""
			if callerMem := ls.aggregate.Member(caller); callerMem != nil && callerMem.Worktree != nil && callerMem.Worktree.Path != "" {
				wsRoot = callerMem.Worktree.Path
			} else if uris := ls.aggregate.WorkspaceURIs(); len(uris) > 0 {
				wsRoot = strings.TrimPrefix(uris[0], "file://")
			}
			if wsRoot != "" {
				m.enqueueFariCandidateScan(wsRoot, rec.OwnedPaths, swarmID, taskName, caller, fariEval.ExperimentID, fariEval.Arm)
			}
		}
	}
	ls.releaseTaskOpLocked(taskName, opTok, opOwned)
	ls.mu.Unlock()

	if parkedRemote && !slices.Contains(affectedSwarms, swarmID) {
		affectedSwarms = append(affectedSwarms, swarmID)
	}
	if len(affectedSwarms) > 0 {
		m.scheduleDrainWaitingPathsAndDispatch(affectedSwarms)
	}
	m.scheduleActiveConvsSync()
	for _, wk := range wakes {
		m.waker.ScheduleEvent(wk)
	}
	for _, w := range execReviews {
		if deliverErr := m.deliverExecutableReview(context.Background(), swarmID, w, cp, slot); deliverErr != nil {
			log.Printf("[swarm] executable review %s/%s remains pending: %v", swarmID, taskName, deliverErr)
		}
	}
	if len(remoteReviews) > 0 {
		m.dispatchRemoteReviewsAsync(ls, swarmID, cp, artRef.Digest, []byte(req.Content), remoteReviews)
	}
	m.RecordMCPActivity(req.CallerConvID)
	m.jevOnReportWork(jevSig)
	m.NotifyTaskReportedOrAccepted(swarmID, taskName)
	if len(deferredLocalVerifiers) > 0 {
		for _, wn := range recordDeferredReviewWitnessesOrFallback(m.TurnLoop(), swarmID, taskName, cp.Generation, deferredLocalVerifiers) {
			if wk, ok := deferredLocalWakes[wn]; ok {
				m.waker.ScheduleEvent(wk)
			}
		}
	}
	m.onTurnLoopWorkReported(swarmID, caller, cp, workOutcome)
	return cp, nil
}

func reportWakeDeliveryKey(taskName string, gen, seq uint64) string {
	return fmt.Sprintf("report-%s-g%d-s%d", sanitizeTurnLoopToken(taskName, 32), gen, seq)
}

func recordDeferredReviewWitnessesOrFallback(ctrl *TurnLoopController, swarmID, taskName string, gen uint64, witnesses []string) []string {
	if len(witnesses) == 0 {
		return nil
	}
	if ctrl == nil || ctrl.closed.Load() {
		return witnesses
	}
	ctrl.recordDeferredReviewWitnesses(swarmID, taskName, gen, witnesses)
	ctrl.mu.Lock()
	defer ctrl.mu.Unlock()
	if ctrl.closed.Load() {
		return witnesses
	}
	st := ctrl.swarms[swarmID]
	if st == nil {
		return witnesses
	}
	var missing []string
	for _, wn := range witnesses {
		wKey := fmt.Sprintf("%s:%d:%s", taskName, gen, wn)
		if !st.deferredWitness[wKey] && !st.dispatchedWitness[wKey] {
			missing = append(missing, wn)
		}
	}
	return missing
}

// dispatchRemoteReviewsAsync delivers OpReviewRequest (including E2EE git_bundle CodeSync)
// to each remote Comlink witness with a 2m per-attempt deadline and 3x backoff retry so
// 30+ simultaneous task completions never silently drop a witness review.
func (m *Manager) dispatchRemoteReviewsAsync(ls *liveSwarm, swarmID string, taskCp *TaskRecord, artDigest string, rawBytes []byte, remoteReviews []*MemberRecord) {
	if m == nil || ls == nil || taskCp == nil || len(remoteReviews) == 0 {
		return
	}
	disp := m.getFederationDispatcher()
	if disp == nil {
		return
	}
	m.refreshChildEligibilitySnapshot(ls)
	for _, rm := range remoteReviews {
		if rm == nil {
			continue
		}
		expectedEnum := strings.TrimSpace(rm.ModelEnum)
		expectedPolicySHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
		if !canDispatchRemoteReview(ls, rm.Name, taskCp.Name, expectedEnum, expectedPolicySHA) {
			continue
		}
		m.dispatchRemote(ls, taskCp, rm, true, func(ctx context.Context) error {
			if !canDispatchRemoteReview(ls, rm.Name, taskCp.Name, expectedEnum, expectedPolicySHA) {
				return permanentEligibilityError{err: errEligibilityDenied}
			}
			return disp.DispatchRemoteReview(ctx, swarmID, rm, taskCp, artDigest, rawBytes)
		})
	}
}

// stageContributionSubSlot stores a declared non-primary output slot content-addressed while
// keeping the task in TaskStatusActive so the primary ReportWork commit bundles all staged slots
// into TaskTerminalBindingV3.Manifest.Outputs and TaskResult.Artifacts.
func reportReceiptFromV3(r commitment.ReportReceiptV3) lifecycle.ReportReceipt {
	return lifecycle.ReportReceipt{
		TaskName:     r.TaskName,
		ProtocolID:   r.ProtocolID,
		ProtocolHead: r.ProtocolHead,
		Generation:   r.Generation,
		Height:       r.Height,
		StageID:      r.StageID,
		Report:       r.Report,
		Outcome:      r.Payload.Outcome,
		Manifest:     r.Payload.Manifest,
		Attestation:  r.Payload.Attestation,
	}
}
func (m *Manager) stageContributionSubSlot(ls *liveSwarm, caller, taskName, slot string, req ReportWorkRequest, expectedGen uint64, delivery localReceipt) (*TaskRecord, error) {
	return m.stageContributionSubSlotWithStore(ls, caller, taskName, slot, req, expectedGen, delivery, nil)
}

func (m *Manager) stageContributionSubSlotWithStore(ls *liveSwarm, caller, taskName, slot string, req ReportWorkRequest, expectedGen uint64, delivery localReceipt, storeFn func(slot, content, mediaType string) (nex.ArtifactRef, error)) (*TaskRecord, error) {
	ls.mu.Lock()
	rec, ok := ls.aggregate.LookupTask(taskName)
	if !ok {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q not found", req.TaskName)
	}
	if rec.Status != TaskStatusActive || rec.Lease == nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q is not active (status=%s)", taskName, rec.Status)
	}
	if rec.Assignee != caller {
		ls.mu.Unlock()
		return nil, fmt.Errorf("only leased worker @%s may stage slot %q on task %q (caller=@%s)", rec.Assignee, slot, taskName, caller)
	}
	if expectedGen > 0 && rec.Generation != expectedGen {
		liveGeneration := rec.Generation
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q generation mismatch: expected=%d live=%d", taskName, expectedGen, liveGeneration)
	}
	if !slices.Contains(rec.Outputs, slot) {
		ls.mu.Unlock()
		return nil, fmt.Errorf("slot %q is not declared in task %q outputs (%v)", slot, taskName, rec.Outputs)
	}
	callerMem := ls.aggregate.Member(caller)
	stagePolicySHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	stageDec, eligErr := verifyWorkerReportEligibilityLocked(ls, callerMem, rec, req.Attestation, stagePolicySHA, reportModelStableWithPolicy(rec, callerMem, req.Attestation, stagePolicySHA), nex.WorkCompleted)
	if eligErr != nil {
		ls.mu.Unlock()
		return nil, eligErr
	}
	stagePolicySHA = strings.TrimSpace(stageDec.PolicySHA)
	stageModelEnum, stageModelLabel, stageModelReq := callerMem.ModelEnum, callerMem.ModelLabel, callerMem.ModelRequested
	stageModelSHA, stageClaimSHA := claimModelSHA256(callerMem), rec.ClaimModelSHA256
	stageProviderFam, stagePeer := callerMem.ProviderFamily, callerMem.ComlinkPeer
	stageMember := lifecycle.MemberIdentity{Name: callerMem.Name, ConversationID: callerMem.ConversationID, PublicID: callerMem.PublicID, CreatedAt: callerMem.CreatedAt}
	opTok, opOwned, opErr := ls.acquireTaskOpLocked(taskName, 0)
	if opErr != nil {
		ls.mu.Unlock()
		return nil, opErr
	}
	arts := ls.artifacts
	contributionVersion := lifecycle.VersionOf(rec)
	contributorEnrollment := lifecycle.ObserveEnrollment(callerMem)
	ls.mu.Unlock()

	var (
		artRef nex.ArtifactRef
		putErr error
	)
	if storeFn != nil {
		artRef, putErr = storeFn(slot, req.Content, req.MediaType)
	} else {
		artRef, putErr = (commitment.ReportAdapter{Artifacts: arts}).StoreContribution(slot, req.Content, req.MediaType)
	}

	ls.mu.Lock()
	if putErr != nil {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, putErr
	}
	liveRec := ls.aggregate.Task(taskName)
	liveCaller := ls.aggregate.Member(caller)
	if liveRec == nil || liveRec.Status != TaskStatusActive || liveRec.Lease == nil || liveRec.Assignee != caller ||
		!slices.Contains(liveRec.Outputs, slot) ||
		!ls.aggregate.MatchesTaskVersion(taskName, contributionVersion) ||
		!stageMember.MatchesEnrollment(liveCaller) ||
		liveCaller.ModelEnum != stageModelEnum || liveCaller.ModelLabel != stageModelLabel ||
		liveCaller.ModelRequested != stageModelReq || claimModelSHA256(liveCaller) != stageModelSHA ||
		liveCaller.ProviderFamily != stageProviderFam || liveCaller.ComlinkPeer != stagePeer ||
		liveRec.ClaimModelSHA256 != stageClaimSHA {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, fmt.Errorf("task %q state changed concurrently during sub-slot contribution", taskName)
	}
	liveStable := reportModelStableWithPolicy(liveRec, liveCaller, req.Attestation, stagePolicySHA)
	if _, eligErr := verifyWorkerReportEligibilityLocked(ls, liveCaller, liveRec, req.Attestation, stagePolicySHA, liveStable, nex.WorkCompleted); eligErr != nil {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, eligErr
	}
	now := m.nowForLineage().UTC()
	transition, transitionErr := ls.aggregate.CommitContribution(taskName, opTok, lifecycle.ContributionTransition{
		TaskName: taskName, Expected: contributionVersion, Slot: slot, Artifact: artRef, Now: now,
	})
	if transitionErr != nil {
		ls.releaseTaskOpLocked(taskName, opTok, opOwned)
		ls.mu.Unlock()
		return nil, transitionErr
	}
	rec = transition.Task
	ls.aggregate.Touch(now)
	_, _ = ls.aggregate.TouchMember(contributorEnrollment, now)
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	ls.dirtySet.MarkMember(caller)
	if ls.treeTracker != nil {
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, now)
	}
	summary := nonEmpty(req.Summary, truncateText(req.Content, 160))
	_, _ = m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "slot_contributed",
		Author:   caller,
		TaskName: taskName,
		Channel:  "task:" + taskName,
		Text:     fmt.Sprintf("Staged contribution slot %q on active task %q (%d bytes): %s", slot, taskName, artRef.Size, summary),
		Digest:   artRef.Digest,
		Meta: delivery.meta(map[string]string{
			"silent":  "true",
			"channel": "task:" + taskName,
			"slot":    slot,
			"size":    strconv.FormatUint(artRef.Size, 10),
		}),
	})
	m.scheduleDirtyFlushLocked(ls)
	cp := rec // Aggregate command results are already detached.
	ls.releaseTaskOpLocked(taskName, opTok, opOwned)
	ls.mu.Unlock()

	m.scheduleActiveConvsSync()
	return cp, nil
}
