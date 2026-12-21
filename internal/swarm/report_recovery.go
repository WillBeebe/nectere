package swarm

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
)

const reportOperationKind = "task_report_v1"

var ErrReportOutcomeUnknown = errors.New("report outcome unknown; task remains fenced for reconciliation")

type reportCheckpoint struct {
	Version    int
	Member     lifecycle.MemberIdentity
	Commit     lifecycle.ReportCommit
	Prepared   commitment.ReportPayloadV3
	Transition lifecycle.ReportTransition
	Streaming  *SealedStreamingReport
}
type savedReport struct {
	Transition lifecycle.ReportTransition
	SlotState  *ReviewSlotTaskState `json:"slot_state,omitempty"`
}

func syncReportArtifacts(artifacts interface{ SyncArtifacts([]nex.ArtifactRef) error }, report commitment.ReportPayloadV3) error {
	var refs []nex.ArtifactRef
	if report.Manifest != nil {
		for _, input := range report.Manifest.Inputs {
			refs = append(refs, input.Ref)
		}
		for _, output := range report.Manifest.Outputs {
			refs = append(refs, output.Ref)
		}
	}
	return artifacts.SyncArtifacts(refs)
}

func (m *Manager) reconcileReportOperationsOnStartup() error {
	if m.operationJournal == nil {
		return nil
	}
	records, err := m.operationJournal.ListAll()
	if err != nil {
		return err
	}
	for _, record := range records {
		if record.Kind != reportOperationKind {
			continue
		}
		ls := m.swarms[record.SwarmID]
		if ls == nil || !ls.aggregate.Hydrated() {
			return fmt.Errorf("report operation %s belongs to unhydrated swarm", record.OperationID)
		}
		if record.Phase == state.OperationConfirmed {
			task := ls.aggregate.Task(record.TaskName)
			if task == nil || task.Generation < record.ExpectedGeneration || (task.Generation == record.ExpectedGeneration && task.ReportHash == "") {
				return fmt.Errorf("confirmed report %s projection missing", record.OperationID)
			}
			continue
		}
		if !ls.active.Load() {
			return fmt.Errorf("pending report %s belongs to inactive swarm", record.OperationID)
		}
		raw, err := m.operationJournal.ReadPayload(record.SwarmID, record.PayloadHash)
		if err != nil {
			return err
		}
		var cp reportCheckpoint
		if err = json.Unmarshal(raw, &cp); err != nil {
			return err
		}
		if cp.Version != 1 || cp.Commit.TaskName != record.TaskName || cp.Member.Name != record.Actor || cp.Member.PublicID != cp.Commit.Worker.ID() || cp.Commit.Expected.Generation != record.ExpectedGeneration || cp.Commit.Expected.ProtocolHead != record.ExpectedProtocolHead || cp.Commit.Expected.Status != record.ExpectedStatus || cp.Transition.Expected != cp.Commit.Expected {
			return fmt.Errorf("report checkpoint binding mismatch for %s", record.OperationID)
		}
		if record.Phase == state.OperationIntended {
			continue
		}
		op := &taskJournal{journal: m.operationJournal, record: record}
		stores, _, release, err := ls.residency.Acquire()
		if err != nil {
			return err
		}
		ls.mu.Lock()
		err = m.recoverReportLocked(ls, stores, op, cp)
		ls.mu.Unlock()
		release()
		if err != nil && !errors.Is(err, ErrReportOutcomeUnknown) {
			return err
		}
	}
	return nil
}

func (m *Manager) recoverReportLocked(ls *liveSwarm, stores *statebackend.NexumStores, op *taskJournal, cp reportCheckpoint) error {
	token, owned, err := ls.aggregate.AcquireTaskOperation(op.record.TaskName, 0)
	if err != nil {
		return err
	}
	defer ls.aggregate.ReleaseTaskOperation(op.record.TaskName, token, owned)
	if err = ls.aggregate.HoldTaskOperation(op.record.TaskName, token, op.record.OperationID); err != nil {
		return err
	}
	retain := func(err error) error { return ls.retainTaskJournalLocked(op, token, ErrReportOutcomeUnknown, err) }
	task := ls.aggregate.Task(op.record.TaskName)
	if task == nil || task.Generation != cp.Commit.Expected.Generation || task.ProtocolID != cp.Commit.ProtocolID || !cp.Member.MatchesEnrollment(ls.aggregate.Member(cp.Member.Name)) {
		return retain(errors.New("report recovery task/member generation changed"))
	}
	if op.record.Phase == state.OperationQuarantined {
		return retain(errors.New("report remains quarantined"))
	}
	receiptV3, err := commitment.RecoverReportReceiptV3(stores.Protocols, cp.Commit, cp.Prepared)
	if err != nil {
		return retain(err)
	}
	receipt := lifecycle.ReportReceipt{
		TaskName:     receiptV3.TaskName,
		ProtocolID:   receiptV3.ProtocolID,
		ProtocolHead: receiptV3.ProtocolHead,
		Generation:   receiptV3.Generation,
		Height:       receiptV3.Height,
		StageID:      receiptV3.StageID,
		Report:       receiptV3.Report,
		Outcome:      receiptV3.Payload.Outcome,
		Manifest:     receiptV3.Payload.Manifest,
		Attestation:  receiptV3.Payload.Attestation,
	}
	var saved savedReport
	receiptChanged := false
	if len(op.record.LastVerifiedReceipt) == 0 {
		saved.Transition = cp.Transition
		saved.Transition.Receipt = receipt
		saved.Transition.Now = op.record.CreatedAt
		receiptChanged = true
	} else if err = json.Unmarshal(op.record.LastVerifiedReceipt, &saved); err != nil {
		return err
	}
	expected := cp.Transition
	expected.Receipt = receipt
	expected.Now = saved.Transition.Now
	if saved.Transition.Now.IsZero() || !reflect.DeepEqual(expected, saved.Transition) {
		return retain(errors.New("report recovery receipt changed immutable input"))
	}
	if receipt.Manifest != nil {
		for _, output := range receipt.Manifest.Outputs {
			if _, err = ls.artifacts.GetByDigest(output.Ref.Digest); err != nil {
				return retain(fmt.Errorf("reported artifact unavailable: %w", err))
			}
		}
	}
	var builtSlotSess *nex.ReviewSlotSession
	if saved.SlotState == nil && task.ReviewSlotState == nil && len(task.RequiredWitnesses) > 0 {
		slotInput := buildPreparedReviewSlotInputLocked(ls, task, cp.Commit.Worker, ls.aggregate.Member(cp.Member.Name))
		if len(slotInput.coordPub.Signing) > 0 {
			slotInput.reportDigest = nonEmpty(receipt.Report.Digest, cp.Transition.PrimaryArtifact.Digest)
			if receipt.Manifest != nil {
				slotInput.manifest = *receipt.Manifest
			}
			builtSlotState, sess, slotErr := buildReviewSlotStateFromSpec(ls.vault, stores, slotInput)
			if slotErr != nil {
				return retain(slotErr)
			}
			if builtSlotState != nil {
				saved.SlotState = builtSlotState
				builtSlotSess = sess
				receiptChanged = true
			}
		}
	}
	if receiptChanged {
		if err = op.receipt(saved); err != nil {
			return retain(err)
		}
	}
	if task.ReportHash != "" {
		if task.ReportHash != nex.Hash(receipt.Report) {
			return retain(errors.New("report projection conflicts with receipt"))
		}
	} else {
		transition, err := ls.aggregate.CommitReport(task.Name, token, saved.Transition)
		if err != nil {
			return retain(err)
		}
		task = transition.Task
		if cp.Streaming != nil {
			ls.recordV3StreamingReport(task.Name, cp.Streaming.Report)
		}
		member := ls.aggregate.Member(cp.Member.Name)
		_, _, err = ls.aggregate.RecordReportActivity(lifecycle.ObserveEnrollment(member), task.Name, lifecycle.VersionOf(task), saved.Transition.Now)
		if err != nil {
			return retain(err)
		}
		_, _ = ls.aggregate.TouchMember(lifecycle.ObserveEnrollment(member), maxTime(member.LastActiveAt, saved.Transition.Now))
	}
	if saved.SlotState != nil && task.ReviewSlotState == nil {
		if nextTask, sErr := ls.aggregate.SetTaskReviewSlotState(task.Name, saved.SlotState, saved.SlotState.SubjectDigest, saved.SlotState.SettlementDigest); sErr == nil {
			task = nextTask
		}
		if builtSlotSess != nil {
			ls.setSlotSession(task.Name, builtSlotSess)
		}
	}
	if task.ReviewSlotState != nil && (m.reviewPort == nil || !m.reviewPort.hasEvent(ls.swarmID, task.Name, task.ReviewSlotState.SubjectDigest, evnectere.EventSlotOpened)) {
		m.recordReviewPortSubjectRegisteredLocked(ls, task, saved.Transition.Now)
	}
	ls.aggregate.Touch(maxTime(ls.aggregate.UpdatedAt(), saved.Transition.Now))
	m.taskResources.ReleaseExecution(ls.swarmID, task.Name, task.Generation)
	m.releaseAIMDTaskSlot(ls.swarmID, task.Name, task.Generation, false)
	m.releaseRemotePeerTaskSlot(ls.swarmID, task.Name)
	if !memberBypassesLocalPathIndex(ls.aggregate.Member(cp.Member.Name)) && m.pathIndex != nil {
		mode, _ := NormalizePathLeaseMode(ls.aggregate.PathLeaseMode())
		switch mode {
		case PathLeaseModeDowngradeToReadOnReport:
			m.pathIndex.DowngradeWriteToReviewPin(ls.swarmID, task.Name)
		case PathLeaseModeReleaseOnReport:
			m.pathIndex.ReleaseTask(ls.swarmID, task.Name)
		}
	}
	err = m.ensureTaskJournalBoardLocked(ls, op, BoardEntry{Kind: BoardKindCommitment, Action: "work_reported", Author: cp.Member.Name, TaskName: task.Name, Channel: "task:" + task.Name, ReceiptHash: receipt.ProtocolHead, Head: receipt.ProtocolHead, Digest: cp.Transition.PrimaryArtifact.Digest, Text: "Recovered verified work report: " + cp.Transition.Summary, Meta: map[string]string{"outcome": string(cp.Commit.Outcome), "slot": cp.Commit.Slot}})
	if err = ls.finishTaskJournalLocked(op, err); err != nil {
		return retain(err)
	}
	return ls.aggregate.CompleteTaskOperationHold(task.Name, token, op.record.OperationID)
}
