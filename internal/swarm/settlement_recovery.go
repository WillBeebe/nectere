package swarm

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
)

const settlementOperationKind = "task_settlement_v1"

var ErrSettlementOutcomeUnknown = errors.New("settlement outcome unknown; task remains fenced for reconciliation")

type settlementCheckpoint struct {
	Version          int
	Actor, Worker    lifecycle.MemberIdentity
	Commit           lifecycle.ResolveCommit
	AutoReclaim      bool
	ReclaimAssignee  string
	ReclaimWitnesses []string
	PolicySHA        string `json:"policy_sha256,omitempty"`
	WorkerModelEnum  string `json:"worker_model_enum,omitempty"`
	ClaimModelSHA256 string `json:"claim_model_sha256,omitempty"`
}
type savedSettlement struct {
	Receipt               lifecycle.ResolveReceipt
	SettlementDigest      string `json:"settlement_digest,omitempty"`
	SettlementArtifactDig string `json:"settlement_artifact_digest,omitempty"`
	ProjectedAt           time.Time
}

type durableSettlementArtifacts struct{ store *ArtifactStore }

func (a durableSettlementArtifacts) Put(raw []byte, mediaType string) (nex.ArtifactRef, error) {
	ref, err := a.store.Put(raw, mediaType)
	if err != nil {
		return nex.ArtifactRef{}, err
	}
	if err = a.store.SyncArtifacts([]nex.ArtifactRef{ref}); err != nil {
		return nex.ArtifactRef{}, err
	}
	return ref, nil
}

func settlementPendingReclaim(cp settlementCheckpoint, now time.Time) *PendingReclaimSpec {
	if !cp.AutoReclaim || cp.Commit.Outcome != "reject" {
		return nil
	}
	return &PendingReclaimSpec{Caller: cp.Actor.Name, Assignee: cp.ReclaimAssignee, Witnesses: slices.Clone(cp.ReclaimWitnesses), Reason: fmt.Sprintf("resume requested rework after settled generation %d: %s", cp.Commit.Expected.Generation, cp.Commit.Reason), QueuedAt: now}
}

func (m *Manager) reconcileSettlementOperationsOnStartup() error {
	if m.operationJournal == nil {
		return nil
	}
	records, err := m.operationJournal.ListAll()
	if err != nil {
		return err
	}
	for _, record := range records {
		if record.Kind != settlementOperationKind {
			continue
		}
		ls := m.swarms[record.SwarmID]
		if ls == nil || !ls.aggregate.Hydrated() {
			return fmt.Errorf("settlement operation %s belongs to unhydrated swarm", record.OperationID)
		}
		raw, err := m.operationJournal.ReadPayload(record.SwarmID, record.PayloadHash)
		if err != nil {
			return err
		}
		var cp settlementCheckpoint
		if err = json.Unmarshal(raw, &cp); err != nil {
			return err
		}
		if cp.Version != 1 || cp.Actor.Name != record.Actor || cp.Commit.TaskName != record.TaskName || cp.Commit.Expected.Generation != record.ExpectedGeneration || cp.Commit.Expected.ProtocolHead != record.ExpectedProtocolHead || cp.Commit.Expected.Status != record.ExpectedStatus || cp.Worker.PublicID != cp.Commit.WorkerID {
			return fmt.Errorf("settlement checkpoint binding mismatch for %s", record.OperationID)
		}
		if record.Phase == state.OperationConfirmed {
			task := ls.aggregate.Task(record.TaskName)
			if task == nil || task.Generation < record.ExpectedGeneration || (task.Generation == record.ExpectedGeneration && task.ResultHash == "") {
				return fmt.Errorf("confirmed settlement %s projection missing", record.OperationID)
			}
			if task.Generation == record.ExpectedGeneration && task.PendingReclaim != nil && task.Status == TaskStatusRejected {
				ls.mu.Lock()
				err = m.queueRecoveredReworkLocked(ls, task, 0)
				ls.mu.Unlock()
				if err != nil {
					return err
				}
			}
			continue
		}
		if record.Phase == state.OperationIntended {
			continue
		}
		if !ls.active.Load() {
			return fmt.Errorf("pending settlement %s belongs to inactive swarm", record.OperationID)
		}
		m.refreshChildEligibilitySnapshot(ls)
		op := &taskJournal{journal: m.operationJournal, record: record}
		stores, _, release, err := ls.residency.Acquire()
		if err != nil {
			return err
		}
		ls.mu.Lock()
		err = m.recoverSettlementLocked(ls, stores, op, cp)
		ls.mu.Unlock()
		release()
		if err != nil && !errors.Is(err, ErrSettlementOutcomeUnknown) {
			return err
		}
	}
	return nil
}
func (m *Manager) recoverSettlementLocked(ls *liveSwarm, stores *statebackend.NexumStores, op *taskJournal, cp settlementCheckpoint) error {
	token, owned, err := ls.aggregate.AcquireTaskOperation(op.record.TaskName, 0)
	if err != nil {
		return err
	}
	defer ls.aggregate.ReleaseTaskOperation(op.record.TaskName, token, owned)
	if err = ls.aggregate.HoldTaskOperation(op.record.TaskName, token, op.record.OperationID); err != nil {
		return err
	}
	retain := func(err error) error { return ls.retainTaskJournalLocked(op, token, ErrSettlementOutcomeUnknown, err) }
	task := ls.aggregate.Task(op.record.TaskName)
	workerMem := ls.aggregate.Member(cp.Worker.Name)
	if task == nil || task.Generation != cp.Commit.Expected.Generation || task.ProtocolID != cp.Commit.ProtocolID || !cp.Actor.MatchesEnrollment(ls.aggregate.Member(cp.Actor.Name)) || !cp.Worker.MatchesEnrollment(workerMem) {
		return retain(errors.New("settlement recovery task/member generation changed"))
	}
	if op.record.Phase == state.OperationQuarantined {
		return retain(errors.New("settlement remains quarantined"))
	}
	// Gate acceptance on eligibility/PolicySHA/provenance; preserve #207 orphan-settlement
	// boundary for non-accept outcomes (reject/breach/incomplete).
	if cp.Commit.Outcome == "accept" {
		if cid := strings.TrimSpace(cp.Commit.WorkerID); cid != "" && (workerMem == nil || strings.TrimSpace(workerMem.PublicID) != cid) {
			return retain(errors.New("settlement recovery worker identity mismatch"))
		}
		if cp.ClaimModelSHA256 != "" && task.ClaimModelSHA256 != cp.ClaimModelSHA256 {
			return retain(errors.New("settlement recovery claim model digest mismatch"))
		}
		if cp.WorkerModelEnum != "" && workerMem != nil && workerMem.ModelEnum != cp.WorkerModelEnum &&
			!(task.ReportedAt != nil && !task.ReportedAt.IsZero() && workerMem.LastModelSwitchAt.After(*task.ReportedAt)) {
			return retain(errors.New("settlement recovery worker model changed"))
		}
		if err := verifyTaskAcceptanceEligibilityLocked(ls, task, cp.PolicySHA); err != nil {
			return retain(fmt.Errorf("settlement recovery acceptance eligibility denied: %w", err))
		}
	}
	var workerComlinkPeer string
	if workerMem != nil {
		workerComlinkPeer = strings.TrimSpace(workerMem.ComlinkPeer)
	}
	taskSnap := cloneTask(task)
	observeHandoff := func(h nex.TaskHandoffV3, tID, resHash string) {
		m.observeSettlementHandoff(ls, taskSnap, workerComlinkPeer, h, tID, resHash)
	}
	receipt, err := commitment.RecoverResolveReceipt(stores.Protocols, stores.Coordination, ls.artifacts, ls.vault, cp.Commit, observeHandoff)
	if err != nil {
		return retain(err)
	}
	ls.recordGuideOutcome(guideObservation(task, cp.Commit.Outcome), receipt.FinalHead)
	var saved savedSettlement
	receiptChanged := false
	if len(op.record.LastVerifiedReceipt) == 0 {
		saved = savedSettlement{Receipt: receipt, ProjectedAt: op.record.CreatedAt}
		receiptChanged = true
	} else if err = json.Unmarshal(op.record.LastVerifiedReceipt, &saved); err != nil {
		return err
	}
	if saved.ProjectedAt.IsZero() || !reflect.DeepEqual(saved.Receipt, receipt) {
		return retain(errors.New("settlement recovery receipt mismatch"))
	}
	if task.ReviewSlotState != nil && cp.Commit.Outcome != "incomplete" && !cp.Commit.CloseIncomplete &&
		saved.SettlementDigest == "" && task.ReviewSlotState.SettlementDigest == "" {
		settDig, settArtDig, settErr := buildAndPersistReviewSlotSettlementLocked(
			ls, stores, durableSettlementArtifacts{ls.artifacts}, task,
			receipt.Result.Outcome, receipt.FinalizeHeight, cp.Commit.Outcome, cp.Commit.Disposition, cp.Commit.Reason,
		)
		if settErr != nil && cp.Commit.Outcome == "accept" {
			return retain(settErr)
		}
		if settDig != "" {
			saved.SettlementDigest = settDig
			saved.SettlementArtifactDig = settArtDig
			receiptChanged = true
		}
	}
	if receiptChanged {
		if err = op.receipt(saved); err != nil {
			return retain(err)
		}
	}
	if task.ResultHash != "" {
		if task.ResultHash != nex.Hash(receipt.Result) {
			return retain(errors.New("settlement projection conflicts with receipt"))
		}
	} else {
		result, err := ls.aggregate.CommitResolve(task.Name, token, lifecycle.ResolveTransition{Expected: cp.Commit.Expected, Receipt: receipt, Outcome: cp.Commit.Outcome, Disposition: cp.Commit.Disposition, Reason: cp.Commit.Reason, SuccessorSpecs: cp.Commit.SuccessorSpecs, Now: saved.ProjectedAt})
		if err != nil {
			return retain(err)
		}
		task = result.Task
		pendingReclaim := settlementPendingReclaim(cp, saved.ProjectedAt)
		if pendingReclaim != nil && !isReclaimIntentEligibleLocked(ls, task, pendingReclaim, cp.PolicySHA) {
			pendingReclaim = nil
		}
		task, err = ls.aggregate.RecordReclaimIntent(task.Name, lifecycle.VersionOf(task), token, pendingReclaim)
		if err != nil {
			return retain(err)
		}
		if ls.treeTracker != nil && ls.aggregate.Lineage() != nil && ls.aggregate.Lineage().VerifierPoolSwarmID != "" {
			for _, witness := range task.RequiredWitnesses {
				if !slices.ContainsFunc(task.Reviews, func(r ReviewRecord) bool { return r.Witness == witness }) {
					ls.treeTracker.AdjustPoolVerifierInFlight(ls.aggregate.Lineage().VerifierPoolSwarmID, witness, -1)
				}
			}
		}
	}
	if saved.SettlementDigest != "" && task.ReviewSlotState != nil && task.ReviewSlotState.SettlementDigest == "" {
		nextSlotState := model.CloneReviewSlotTaskState(task.ReviewSlotState)
		nextSlotState.SettlementDigest = saved.SettlementDigest
		nextSlotState.SettlementArtifactDig = saved.SettlementArtifactDig
		if nextTask, sErr := ls.aggregate.SetTaskReviewSlotState(task.Name, nextSlotState, nextSlotState.SubjectDigest, saved.SettlementDigest); sErr == nil {
			task = nextTask
		}
	}
	if task.ReviewSlotState != nil && (m.reviewPort == nil || !m.reviewPort.hasEvent(ls.swarmID, task.Name, task.ReviewSlotState.SubjectDigest, evnectere.EventStageSettled)) {
		m.recordReviewPortSettledLocked(ls, task, cp.Commit.Outcome, saved.ProjectedAt)
	}
	if m != nil && task != nil && task.ResultHash != "" {
		m.BindSwarmStanding(ls.swarmID)
		if workerComlinkPeer != "" && cp.Commit.WorkerID != "" {
			m.StandingStore().BindComlinkPeer(cp.Commit.WorkerID, workerComlinkPeer)
		}
		hasDissent := slices.ContainsFunc(task.Reviews, func(r ReviewRecord) bool { return r.Dissent })
		m.StandingStore().RecordDelta(StandingDelta{
			ResultHash:       task.ResultHash,
			TaskID:           task.TaskID,
			SwarmID:          ls.swarmID,
			WorkerPubID:      cp.Commit.WorkerID,
			ComlinkPeerPubID: workerComlinkPeer,
			Outcome:          receipt.Result.Outcome,
			Breach:           strings.EqualFold(strings.TrimSpace(cp.Commit.Outcome), "breach"),
			WithDissent:      hasDissent,
			ObservedAt:       saved.ProjectedAt,
		})
	}
	if cp.Commit.Outcome != "incomplete" && receipt.FinalizeHeight >= ls.aggregate.Height() {
		ls.aggregate.AdvanceCommitmentHeight(receipt.FinalizeHeight + 1)
	}
	ls.aggregate.Touch(maxTime(ls.aggregate.UpdatedAt(), saved.ProjectedAt))
	ls.aggregate.ResolveTaskAttention(task.Name)
	if cp.Commit.Outcome == "accept" {
		if member := ls.aggregate.Member(cp.Worker.Name); member != nil && member.AnnealBlockedGen > 0 && ls.activeMemberTaskGenLocked(member.Name, "") == 0 {
			_, _ = ls.aggregate.SetAnnealBlock(lifecycle.ObserveEnrollment(member), 0)
		}
	}
	if cp.Commit.Outcome != "reject" || (!cp.AutoReclaim && (cp.Commit.Disposition == "renegotiate" || cp.Commit.Disposition == "refuse")) {
		task, err = ls.aggregate.ClearTaskCalibration(task.Name, lifecycle.VersionOf(task), token)
		if err != nil {
			return retain(err)
		}
		ls.pruneTaskSubscriptionsLocked(task.Name)
	}
	m.taskResources.ReleaseExecution(ls.swarmID, task.Name, task.Generation)
	m.releaseAIMDTaskSlot(ls.swarmID, task.Name, task.Generation, false)
	m.releaseRemotePeerTaskSlot(ls.swarmID, task.Name)
	if m.pathIndex != nil {
		m.pathIndex.ReleaseTask(ls.swarmID, task.Name)
	}
	m.unlockDownstreamTasksLocked(ls)
	err = m.ensureTaskJournalBoardLocked(ls, op, BoardEntry{Kind: BoardKindCommitment, Action: "task_finalized", Author: cp.Actor.Name, Mentions: []string{cp.Worker.Name}, TaskName: task.Name, Channel: "task:" + task.Name, ReceiptHash: receipt.FinalHead, Head: receipt.FinalHead, Text: fmt.Sprintf("Recovered verified task settlement: %s", receipt.Result.Outcome), Meta: map[string]string{"outcome": string(receipt.Result.Outcome), "disposition": cp.Commit.Disposition}})
	if err = ls.finishTaskJournalLocked(op, err); err != nil {
		return retain(err)
	}
	if err = ls.aggregate.CompleteTaskOperationHold(task.Name, token, op.record.OperationID); err != nil {
		return err
	}
	return m.queueRecoveredReworkLocked(ls, task, token)
}

// A durable pending reclaim separates settlement from the next signed claim.
// Startup restores the existing reclaim queue; its normal claim reservation and
// journal then own the successor attempt, so settlement is never submitted twice.
func (m *Manager) queueRecoveredReworkLocked(ls *liveSwarm, task *TaskRecord, token uint64) error {
	if task.Status != TaskStatusRejected || task.PendingReclaim == nil {
		return nil
	}
	pending := task.PendingReclaim
	if !isReclaimIntentEligibleLocked(ls, task, pending, strings.TrimSpace(modelguide.EligibilityPolicySHA())) {
		_, _ = ls.aggregate.RecordReclaimIntent(task.Name, lifecycle.VersionOf(task), token, nil)
		return ls.persistDurableProjectionLocked()
	}
	updated, err := ls.aggregate.QueueTaskRework(task.Name, lifecycle.VersionOf(task), token, pending.Caller, pending.Assignee, pending.Witnesses, pending.Reason, pending.QueuedAt)
	if err != nil {
		return err
	}
	task = updated
	if m.pathIndex != nil && !memberBypassesLocalPathIndex(ls.aggregate.Member(pending.Assignee)) && (len(task.OwnedPaths) > 0 || len(task.ReadPaths) > 0) {
		m.pathIndex.RegisterWaitingTask(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(task, pending.Assignee))
	}
	return ls.persistDurableProjectionLocked()
}
func (m *Manager) resumeJournaledReworkOnStartup() {
	if m.operationJournal == nil {
		return
	}
	var ids []string
	for id, ls := range m.swarms {
		ls.mu.RLock()
		pending := ls.hasWaitingPathTasksLocked()
		ls.mu.RUnlock()
		if pending {
			ids = append(ids, id)
		}
	}
	m.scheduleDrainWaitingPathsAndDispatch(ids)
}

func isReclaimIntentEligibleLocked(ls *liveSwarm, task *TaskRecord, pending *PendingReclaimSpec, recordedPolicySHA string) bool {
	if ls == nil || task == nil || pending == nil {
		return false
	}
	curSHA := strings.TrimSpace(modelguide.EligibilityPolicySHA())
	if curSHA == "" {
		return false
	}
	if recSHA := strings.TrimSpace(recordedPolicySHA); recSHA != "" && recSHA != curSHA {
		return false
	}
	assignee := ls.aggregate.Member(pending.Assignee)
	if assignee == nil || assignee.State == MemberStateKilled {
		return false
	}
	if dec := applyRecordedPolicyCheck(ls.eligibilityForTaskLocked(assignee, task), recordedPolicySHA); !dec.Allowed {
		return false
	}
	for _, wn := range pending.Witnesses {
		wm := ls.aggregate.Member(wn)
		if wm == nil || wm.State == MemberStateKilled {
			return false
		}
		if dec := applyRecordedPolicyCheck(ls.reviewEligibilityLocked(wm, task), recordedPolicySHA); !dec.Allowed {
			return false
		}
	}
	return true
}
