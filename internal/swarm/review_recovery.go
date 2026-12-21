package swarm

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

const reviewOperationKind = "task_review_v1"

var ErrReviewOutcomeUnknown = errors.New("review outcome unknown; task remains fenced for reconciliation")

type reviewCheckpoint struct {
	Version  int
	Expected lifecycle.TaskVersion
	Member   lifecycle.MemberIdentity
	Commit   lifecycle.ReviewCommit
	Record   ReviewRecord
}
type savedReview struct {
	Commit      lifecycle.ReviewCommit
	Receipt     lifecycle.ReviewReceipt
	Record      ReviewRecord
	SlotState   *ReviewSlotTaskState `json:"slot_state,omitempty"`
	V3Blocking  bool
	ProjectedAt time.Time
}
type journaledReview struct {
	journal    *statebackend.OperationJournal
	record     state.OperationRecord
	checkpoint reviewCheckpoint
	saved      savedReview
}

func (m *Manager) beginJournaledReviewLocked(ls *liveSwarm, checkpoint reviewCheckpoint) (*journaledReview, error) {
	if m == nil || m.operationJournal == nil {
		return nil, nil
	}
	if err := ls.persistDurableProjectionLocked(); err != nil {
		return nil, err
	}
	journal := m.operationJournal
	raw, err := json.Marshal(checkpoint)
	if err != nil {
		return nil, err
	}
	hash, err := journal.PutPayload(ls.swarmID, raw)
	if err != nil {
		return nil, err
	}
	opID := "review:" + state.OperationDigest([]byte(ls.swarmID+":"+checkpoint.Commit.ProtocolID+":"+checkpoint.Commit.Caller+":"+hash))
	now, rootID := time.Now().UTC(), ls.swarmID
	if ls.aggregate.Lineage() != nil && ls.aggregate.Lineage().RootSwarmID != "" {
		rootID = ls.aggregate.Lineage().RootSwarmID
	}
	op := &journaledReview{journal: journal, checkpoint: checkpoint, record: state.OperationRecord{
		FormatVersion: state.OperationFormatVersion, OperationID: opID, Revision: 1, Kind: reviewOperationKind, Phase: state.OperationIntended,
		Actor: checkpoint.Commit.Caller, FenceOwner: opID, RootSwarmID: rootID, SwarmID: ls.swarmID, TaskName: checkpoint.Commit.TaskName,
		ExpectedGeneration: checkpoint.Expected.Generation, ExpectedProtocolHead: checkpoint.Expected.ProtocolHead, ExpectedStatus: checkpoint.Expected.Status,
		PayloadHash: hash, EvidenceHash: state.OperationDigest([]byte(checkpoint.Commit.ReportHash)), StagingRefs: []string{hash}, CreatedAt: now, UpdatedAt: now,
	}}
	if existing, err := journal.Get(ls.swarmID, opID); err == nil {
		if existing.PayloadHash != hash || existing.Kind != reviewOperationKind || existing.Phase != state.OperationIntended {
			return op, fmt.Errorf("review operation already exists in phase %s", existing.Phase)
		}
		op.record = existing
	} else if !errors.Is(err, os.ErrNotExist) {
		return op, err
	} else {
		stored, err := journal.Begin(op.record)
		if err != nil {
			return op, err
		}
		op.record = stored
	}
	return op, op.advance(state.OperationDispatching, "", "")
}

func (op *journaledReview) advance(phase, stage, reason string) error {
	next := state.CloneOperationRecord(op.record)
	next.Revision++
	next.Phase, next.Reason, next.UpdatedAt = phase, reason, time.Now().UTC()
	if stage != "" && !slices.Contains(next.CompletedStages, stage) {
		next.CompletedStages = append(next.CompletedStages, stage)
	}
	stored, err := op.journal.Advance(next, op.record.Revision)
	if err == nil {
		op.record = stored
	}
	return err
}
func (op *journaledReview) saveReceipt(saved savedReview) error {
	raw, err := json.Marshal(saved)
	if err != nil {
		return err
	}
	op.saved = saved
	op.record.LastVerifiedReceipt, op.record.ReceiptHash = raw, state.OperationDigest(raw)
	return op.advance(state.OperationDispatching, "commitment", "")
}
func (ls *liveSwarm) retainReviewLocked(op *journaledReview, token uint64, cause error) error {
	holdErr := ls.aggregate.HoldTaskOperation(op.record.TaskName, token, op.record.OperationID)
	if op.record.Phase == state.OperationIntended {
		// No signed attempt was entered. Leave the durable intended checkpoint
		// resumable after restart instead of converting a known non-attempt into
		// a permanent quarantine. An uncertain dispatch checkpoint stays fenced.
		return fmt.Errorf("%w (%s): %w", ErrReviewOutcomeUnknown, op.record.OperationID, errors.Join(cause, holdErr))
	}
	phase := state.OperationUnknown
	if op.record.Phase == state.OperationQuarantined {
		phase = state.OperationQuarantined
	}
	checkpointErr := op.advance(phase, "", cause.Error())
	return fmt.Errorf("%w (%s): %w", ErrReviewOutcomeUnknown, op.record.OperationID, errors.Join(cause, holdErr, checkpointErr))
}
func (ls *liveSwarm) finishJournaledReviewLocked(op *journaledReview, boardErr error) error {
	if op == nil {
		return nil
	}
	if boardErr != nil {
		return boardErr
	}
	if err := ls.persistDurableProjectionLocked(); err != nil {
		return err
	}
	return op.advance(state.OperationConfirmed, "projection", "")
}

func (m *Manager) reconcileReviewOperationsOnStartup() error {
	if m.operationJournal == nil {
		return nil
	}
	records, err := m.operationJournal.ListAll()
	if err != nil {
		return err
	}
	for _, record := range records {
		if record.Kind != reviewOperationKind {
			continue
		}
		ls := m.swarms[record.SwarmID]
		if ls == nil || !ls.aggregate.Hydrated() {
			return fmt.Errorf("review operation %s belongs to unhydrated swarm", record.OperationID)
		}
		if record.Phase == state.OperationConfirmed {
			task := ls.aggregate.Task(record.TaskName)
			if task == nil || task.Generation < record.ExpectedGeneration {
				return fmt.Errorf("confirmed review %s projection missing", record.OperationID)
			}
			if task.Generation == record.ExpectedGeneration && !slices.ContainsFunc(task.Reviews, func(r ReviewRecord) bool { return r.Witness == record.Actor }) {
				return fmt.Errorf("confirmed review %s record missing", record.OperationID)
			}
			continue
		}
		if !ls.active.Load() {
			return fmt.Errorf("pending review %s belongs to inactive swarm", record.OperationID)
		}
		raw, err := m.operationJournal.ReadPayload(record.SwarmID, record.PayloadHash)
		if err != nil {
			return err
		}
		var checkpoint reviewCheckpoint
		if err := json.Unmarshal(raw, &checkpoint); err != nil {
			return err
		}
		if checkpoint.Version != 1 || checkpoint.Commit.TaskName != record.TaskName || checkpoint.Commit.Caller != record.Actor ||
			checkpoint.Expected.Generation != record.ExpectedGeneration || checkpoint.Expected.ProtocolHead != record.ExpectedProtocolHead || checkpoint.Expected.Status != record.ExpectedStatus ||
			checkpoint.Member.Name != record.Actor || checkpoint.Member.PublicID != checkpoint.Commit.ActorID {
			return fmt.Errorf("review checkpoint binding mismatch for %s", record.OperationID)
		}
		// An intended record proves the commitment attempt was never entered. Its
		// abandoned process reservation need not be restored; a retry may resume it.
		if record.Phase == state.OperationIntended {
			continue
		}
		op := &journaledReview{journal: m.operationJournal, record: record, checkpoint: checkpoint}
		if len(record.LastVerifiedReceipt) != 0 {
			if err := json.Unmarshal(record.LastVerifiedReceipt, &op.saved); err != nil {
				return err
			}
		}
		stores, _, release, err := ls.residency.Acquire()
		if err != nil {
			return err
		}
		ls.mu.Lock()
		err = m.recoverReviewLocked(ls, stores, op)
		ls.mu.Unlock()
		release()
		if err != nil && !errors.Is(err, ErrReviewOutcomeUnknown) {
			return err
		}
	}
	return nil
}

func (m *Manager) recoverReviewLocked(ls *liveSwarm, stores *statebackend.NexumStores, op *journaledReview) error {
	cp, task := op.checkpoint, ls.aggregate.Task(op.record.TaskName)
	token, owned, err := ls.aggregate.AcquireTaskOperation(op.record.TaskName, 0)
	if err != nil {
		return err
	}
	defer ls.aggregate.ReleaseTaskOperation(op.record.TaskName, token, owned)
	if err := ls.aggregate.HoldTaskOperation(op.record.TaskName, token, op.record.OperationID); err != nil {
		return err
	}
	if task == nil || task.Generation != cp.Expected.Generation || task.ProtocolID != cp.Commit.ProtocolID || task.ReportHash != cp.Commit.ReportHash || !cp.Member.MatchesEnrollment(ls.aggregate.Member(cp.Member.Name)) {
		return ls.retainReviewLocked(op, token, errors.New("review recovery task/member generation changed"))
	}
	if op.record.Phase == state.OperationQuarantined {
		return ls.retainReviewLocked(op, token, errors.New("review remains quarantined"))
	}
	if len(op.record.LastVerifiedReceipt) == 0 {
		receipt, err := commitment.RecoverReviewReceipt(stores.Protocols, cp.Commit, cp.Expected.ProtocolHead)
		if err != nil {
			return ls.retainReviewLocked(op, token, err)
		}
		record := cp.Record
		record.ReceiptHash, record.Timestamp = receipt.Head, op.record.CreatedAt
		op.saved = savedReview{Commit: cp.Commit, Receipt: receipt, Record: record, ProjectedAt: op.record.CreatedAt}
		// Unknown operations may be reconciled to confirmed, never re-dispatched.
		raw, err := json.Marshal(op.saved)
		if err != nil {
			return err
		}
		op.record.LastVerifiedReceipt, op.record.ReceiptHash = raw, state.OperationDigest(raw)
		if err := op.advance(op.record.Phase, "commitment", op.record.Reason); err != nil {
			return ls.retainReviewLocked(op, token, err)
		}
	}
	commit := cp.Commit
	commit.Dissent = op.saved.Commit.Dissent
	if !reflect.DeepEqual(commit, op.saved.Commit) || op.saved.ProjectedAt.IsZero() || (cp.Commit.Dissent && !commit.Dissent) ||
		(!cp.Commit.Dissent && commit.Dissent && !op.saved.V3Blocking) || op.saved.Record.Assessment != cp.Record.Assessment ||
		op.saved.Record.ChallengeAssessment != cp.Record.ChallengeAssessment {
		return ls.retainReviewLocked(op, token, errors.New("review recovery receipt changed immutable input"))
	}
	receipt, err := commitment.RecoverReviewReceipt(stores.Protocols, commit, cp.Expected.ProtocolHead)
	if err != nil || !reflect.DeepEqual(receipt, op.saved.Receipt) {
		return ls.retainReviewLocked(op, token, errors.Join(err, errors.New("review protocol receipt mismatch")))
	}
	ls.recordGuideOutcome(reviewObservation(op.saved.Record.ModelGuide, commit.Generation, commit.Dissent), receipt.Head)
	idx := slices.IndexFunc(task.Reviews, func(r ReviewRecord) bool { return r.Witness == cp.Commit.Caller })
	if idx >= 0 {
		if task.Reviews[idx].ReceiptHash != receipt.Head || task.Reviews[idx].AssessmentHash != commit.AssessmentHash {
			return ls.retainReviewLocked(op, token, errors.New("review projection conflicts with receipt"))
		}
	} else {
		result, err := ls.aggregate.CommitReview(task.Name, token, lifecycle.ReviewTransition{Expected: cp.Expected, Commit: commit, Receipt: receipt,
			Record: op.saved.Record, V3Blocking: op.saved.V3Blocking, Now: op.saved.ProjectedAt, Automatic: ls.aggregate.AutoSettle(), MaxRework: ls.aggregate.MaxAutoRework(), InfraRetryBudget: ls.aggregate.InfraRetryBudget()})
		if err != nil {
			return ls.retainReviewLocked(op, token, err)
		}
		task = result.Task
		if op.saved.SlotState != nil {
			if nextTask, sErr := ls.aggregate.SetTaskReviewSlotState(task.Name, op.saved.SlotState, op.saved.SlotState.SubjectDigest, op.saved.SlotState.SettlementDigest); sErr == nil {
				task = nextTask
			}
		}
		member := ls.aggregate.Member(cp.Member.Name)
		member, err = ls.aggregate.RecordReviewActivity(lifecycle.ObserveEnrollment(member), task.Name, lifecycle.VersionOf(task), verifierRotationThresholdForMember(member), maxTime(member.LastActiveAt, op.saved.ProjectedAt))
		if err != nil {
			return ls.retainReviewLocked(op, token, err)
		}
		if ls.treeTracker != nil {
			poolID := ls.swarmID
			if member.Inherited && ls.aggregate.Lineage() != nil && ls.aggregate.Lineage().VerifierPoolSwarmID != "" {
				poolID = ls.aggregate.Lineage().VerifierPoolSwarmID
			}
			ls.treeTracker.IncrementPoolVerifierCompleted(poolID, cp.Member.Name)
		}
	}
	ls.aggregate.Touch(maxTime(ls.aggregate.UpdatedAt(), op.saved.ProjectedAt))
	entries, err := ls.ensureStateStoreLocked().QueryBoard(BoardPageQuery{TaskName: task.Name, Action: "witness_reviewed"})
	if err != nil {
		return ls.retainReviewLocked(op, token, err)
	}
	found := false
	for _, entry := range entries {
		if entry.Meta["operation_id"] == op.record.OperationID {
			found = true
			ls.aggregate.ObserveBoardSequence(entry.Seq)
			ls.advanceRelevantBoardSeqLocked(entry)
		}
	}
	if !found {
		_, err = m.appendBoardLocked(ls, BoardEntry{Kind: BoardKindCommitment, Action: "witness_reviewed", Author: cp.Member.Name, TaskName: task.Name,
			Channel: "task:" + task.Name, ReceiptHash: receipt.Head, Head: receipt.Head, Text: fmt.Sprintf("Recovered verified witness review by @%s: %s", cp.Member.Name, strings.TrimSpace(op.saved.Record.Assessment)),
			Meta: map[string]string{"operation_id": op.record.OperationID, "dissent": fmt.Sprint(commit.Dissent)}})
	}
	if err := ls.finishJournaledReviewLocked(op, err); err != nil {
		return ls.retainReviewLocked(op, token, err)
	}
	return ls.aggregate.CompleteTaskOperationHold(task.Name, token, op.record.OperationID)
}
