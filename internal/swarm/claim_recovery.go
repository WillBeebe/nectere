package swarm

import (
	"encoding/json"
	"errors"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/resources"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

const claimOperationKind = "task_claim_v1"

// ErrClaimOutcomeUnknown means protocol I/O may have committed. The task and
// allocation fences remain held until durable reconciliation proves the result.
var ErrClaimOutcomeUnknown = errors.New("claim outcome unknown; task remains fenced for reconciliation")

// This checkpoint is an immutable command, not a second mutable snapshot. It
// contains public identities only; signing authority remains in the key vault.
type claimCheckpoint struct {
	ModelGuide       policy.Advice `json:"model_guide,omitzero"`
	ClaimModelSHA256 string        `json:"claim_model_sha256,omitempty"`
	Version          int
	Caller           string
	Member           lifecycle.MemberIdentity
	Commit           lifecycle.ClaimCommit
	Witnesses        []string
	Transport        string
	BypassLocalPaths bool
	SuppressWake     bool
}

type claimSavedReceipt struct {
	Receipt     lifecycle.ClaimReceipt
	ProjectedAt time.Time
}

type journaledClaim struct {
	journal    *statebackend.OperationJournal
	record     state.OperationRecord
	checkpoint claimCheckpoint
	saved      claimSavedReceipt
}

func beginJournaledClaim(journal *statebackend.OperationJournal, swarmID, rootID string, checkpoint claimCheckpoint) (*journaledClaim, error) {
	if journal == nil {
		return nil, nil
	}
	raw, err := json.Marshal(checkpoint)
	if err != nil {
		return nil, err
	}
	hash, err := journal.PutPayload(swarmID, raw)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	opID := "claim:" + state.OperationDigest([]byte(fmt.Sprintf("%s:%s:%d", swarmID, checkpoint.Commit.TaskID, checkpoint.Commit.Expected.Generation+1)))
	op := &journaledClaim{journal: journal, checkpoint: checkpoint, record: state.OperationRecord{
		FormatVersion: state.OperationFormatVersion, OperationID: opID, Revision: 1, Kind: claimOperationKind,
		Phase: state.OperationIntended, Actor: checkpoint.Caller, FenceOwner: opID,
		RootSwarmID: rootID, SwarmID: swarmID, TaskName: checkpoint.Commit.TaskName,
		ExpectedGeneration: checkpoint.Commit.Expected.Generation, ExpectedProtocolHead: checkpoint.Commit.Expected.ProtocolHead,
		ExpectedStatus: checkpoint.Commit.Expected.Status, PayloadHash: hash, StagingRefs: []string{hash},
		AllocationIDs: []string{"execution:" + opID, "paths:" + opID}, CreatedAt: now, UpdatedAt: now,
	}}
	// A publication/fsync error can occur after the record becomes visible. Return
	// the operation to the caller even on error so its reservation remains held.
	stored, err := journal.Begin(op.record)
	if err != nil {
		return op, err
	}
	op.record = stored
	if stored.Phase != state.OperationIntended || stored.Revision != 1 {
		return op, fmt.Errorf("claim operation already exists in phase %s", stored.Phase)
	}
	return op, op.advance(state.OperationDispatching, "", "")
}

func (op *journaledClaim) advance(phase, stage, reason string) error {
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

func (op *journaledClaim) saveReceipt(receipt lifecycle.ClaimReceipt) error {
	op.saved = claimSavedReceipt{Receipt: receipt, ProjectedAt: time.Now().UTC()}
	raw, err := json.Marshal(op.saved)
	if err != nil {
		return err
	}
	op.record.LastVerifiedReceipt, op.record.ReceiptHash = raw, state.OperationDigest(raw)
	return op.advance(state.OperationDispatching, "commitment", "")
}

func (op *journaledClaim) unknown(cause error) error {
	phase := state.OperationUnknown
	if op.record.Phase == state.OperationIntended || op.record.Phase == state.OperationQuarantined {
		phase = state.OperationQuarantined
	}
	err := op.advance(phase, "", cause.Error())
	return fmt.Errorf("%w (%s): %w", ErrClaimOutcomeUnknown, op.record.OperationID, errors.Join(cause, err))
}

func (m *Manager) retainClaimLocked(ls *liveSwarm, op *journaledClaim, token uint64, allocation *resources.ExecutionReservation, cause error) error {
	holdErr := ls.aggregate.HoldTaskOperation(op.record.TaskName, token, op.record.OperationID)
	if m != nil {
		m.taskResources.SetExecution(resources.Scope{SwarmID: ls.swarmID, TaskName: op.record.TaskName,
			Generation: op.record.ExpectedGeneration + 1, Operation: token}, allocation)
	}
	return errors.Join(op.unknown(cause), holdErr)
}

func (ls *liveSwarm) finishJournaledClaimLocked(op *journaledClaim, boardErr error) error {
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

// persistDurableProjectionLocked checkpoints the existing primary projection.
// It is used both before intent (to retain command preconditions) and after a
// verified receipt; it never creates another authoritative snapshot owner.
func (ls *liveSwarm) persistDurableProjectionLocked() error {
	store := ls.ensureStateStoreLocked()
	syncer, ok := store.(state.DurableBoardSync)
	if !ok {
		return errors.New("operation requires durable board sync")
	}
	if err := syncer.SyncBoard(); err != nil {
		return err
	}
	writer, ok := store.(state.DurableSnapshotWriter)
	if !ok {
		return errors.New("operation requires durable snapshots")
	}
	snap := ls.snapshotLocked()
	if err := writer.SaveSnapshotDurably(snap); err != nil {
		return err
	}
	ls.recordFariStateLocked(snap, SwarmDirtySet{All: true})
	ls.taskMutationSeq.Add(1)
	ls.refreshLightViewLocked()
	ls.dirtySet.Reset()
	ls.dirty.Store(false)
	ls.idxDirty.Store(true)
	return nil
}

// Reconciliation finishes before watchdogs or callers can mutate loaded swarms.
// A receipt-less dispatch is deliberately not retried: the task is quarantined
// and its resource/path reservations are restored for operator reconciliation.
func (m *Manager) reconcileClaimOperationsOnStartup() error {
	if m.operationJournal == nil {
		return nil
	}
	records, err := m.operationJournal.ListAll()
	if err != nil {
		return fmt.Errorf("read claim recovery journal: %w", err)
	}
	for _, record := range records {
		if record.Kind != claimOperationKind || record.Phase == state.OperationConfirmed {
			continue
		}
		ls := m.swarms[record.SwarmID]
		if ls == nil || !ls.aggregate.Hydrated() || !ls.active.Load() {
			return fmt.Errorf("pending claim %s belongs to inactive/unhydrated swarm", record.OperationID)
		}
		raw, err := m.operationJournal.ReadPayload(record.SwarmID, record.PayloadHash)
		if err != nil {
			return err
		}
		var checkpoint claimCheckpoint
		if err := json.Unmarshal(raw, &checkpoint); err != nil {
			return err
		}
		if checkpoint.Version != 1 || checkpoint.Commit.TaskName != record.TaskName || checkpoint.Caller != record.Actor ||
			checkpoint.Commit.Expected.Generation != record.ExpectedGeneration || checkpoint.Commit.Expected.ProtocolHead != record.ExpectedProtocolHead ||
			checkpoint.Commit.Expected.Status != record.ExpectedStatus || checkpoint.Commit.GoalID != ls.aggregate.NexumGoalID() ||
			checkpoint.Member.Name == "" || checkpoint.Member.PublicID != checkpoint.Commit.Worker.ID() {
			return fmt.Errorf("claim checkpoint scope mismatch for %s", record.OperationID)
		}
		op := &journaledClaim{journal: m.operationJournal, record: record, checkpoint: checkpoint}
		if len(record.LastVerifiedReceipt) != 0 {
			if err := json.Unmarshal(record.LastVerifiedReceipt, &op.saved); err != nil {
				return err
			}
		}
		ls.mu.Lock()
		err = m.recoverClaimLocked(ls, op)
		ls.mu.Unlock()
		if err != nil && !errors.Is(err, ErrClaimOutcomeUnknown) {
			return err
		}
	}
	return nil
}

func (m *Manager) recoverClaimLocked(ls *liveSwarm, op *journaledClaim) error {
	cp, task := op.checkpoint, ls.aggregate.Task(op.record.TaskName)
	token, owned, err := ls.aggregate.AcquireTaskOperation(op.record.TaskName, 0)
	if err != nil {
		return err
	}
	defer ls.aggregate.ReleaseTaskOperation(op.record.TaskName, token, owned)
	if err := ls.aggregate.HoldTaskOperation(op.record.TaskName, token, op.record.OperationID); err != nil {
		return err
	}
	_ = ls.aggregate.SetTaskWitnesses(op.record.TaskName, token, cp.Witnesses)
	alreadyProjected := task != nil && task.Generation == op.saved.Receipt.Lease.Generation && task.ProtocolID == op.saved.Receipt.Lease.ProtocolID &&
		task.ProtocolHead == op.saved.Receipt.ProtocolHead && task.Status == TaskStatusActive && task.Assignee == cp.Member.Name
	if task == nil || task.TaskID != cp.Commit.TaskID || (!cp.Commit.Expected.Matches(task) && !alreadyProjected) {
		return op.unknown(errors.New("claim recovery task generation changed"))
	}
	// Restore conservative reservations even if the snapshot was never projected.
	if task != nil {
		var root *resources.RootResources
		if ls.treeTracker != nil {
			root = ls.treeTracker.RootResources
		}
		var host *resources.HostActive
		if isLocalActiveConvEligible(cp.Member.ConversationID, cp.Transport) {
			host = m.localActive
		}
		scope := resources.Scope{SwarmID: ls.swarmID, TaskName: task.Name, Generation: cp.Commit.Expected.Generation + 1, Operation: token}
		m.taskResources.SetExecution(scope, resources.RestoreExecution(scope, cp.Member.ConversationID, root, host, m.maxLocalActiveLimit()))
		if m.pathIndex != nil && !cp.BypassLocalPaths {
			m.pathIndex.RestoreTaskLease(ls.aggregate.WorkspaceURIs(), ls.buildPathLeaseReqLocked(task, cp.Member.Name), TaskStatusActive, ls.aggregate.PathLeaseMode())
		}
	}
	if op.record.Phase == state.OperationQuarantined || len(op.record.LastVerifiedReceipt) == 0 {
		return op.unknown(errors.New("no verified committed receipt; automatic claim replay is disabled"))
	}
	if task == nil || task.TaskID != cp.Commit.TaskID || !cp.Member.MatchesEnrollment(ls.aggregate.Member(cp.Member.Name)) || op.saved.ProjectedAt.IsZero() {
		return op.unknown(errors.New("claim recovery task/member identity changed"))
	}
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return op.unknown(err)
	}
	defer releaseStores()
	if err := commitment.VerifyClaimReceipt(stores, ls.vault, cp.Commit, op.saved.Receipt); err != nil {
		return op.unknown(err)
	}
	if !alreadyProjected {
		result, err := ls.aggregate.CommitClaim(task.Name, token, lifecycle.ClaimTransition{Expected: cp.Commit.Expected, Assignee: cp.Member.Name,
			ModelGuide: cp.ModelGuide, ClaimModelSHA256: cp.ClaimModelSHA256,
			Witnesses: cp.Witnesses, DissentPolicy: cp.Commit.DissentPolicy, Height: cp.Commit.Height, WorkBy: cp.Commit.WorkBy,
			ReturnBy: cp.Commit.ReturnBy, Receipt: op.saved.Receipt, Now: op.saved.ProjectedAt})
		if err != nil {
			return op.unknown(err)
		}
		task = result.Task
	}
	ls.aggregate.AdvanceCommitmentHeight(max(ls.aggregate.Height(), cp.Commit.Height+1))
	ls.aggregate.Touch(maxTime(ls.aggregate.UpdatedAt(), op.saved.ProjectedAt))
	ls.syncTaskSubscriptionsOnClaimLocked(task, cp.Member.Name, cp.Witnesses)
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(task.Name)
	member := ls.aggregate.Member(cp.Member.Name)
	if member.Transport == TransportComlink {
		lastActive := maxTime(member.LastActiveAt, op.saved.ProjectedAt)
		member, err = ls.aggregate.RecordClaimActivity(lifecycle.ObserveEnrollment(member), task.Name, lifecycle.VersionOf(task), op.saved.ProjectedAt)
		if err != nil {
			return op.unknown(err)
		}
		member, _ = ls.aggregate.TouchMember(lifecycle.ObserveEnrollment(member), lastActive)
		ls.dirtySet.MarkMember(member.Name)
		m.recordRemotePeerTaskSlot(ls.swarmID, task.Name, member.ComlinkPeer)
	}
	if !alreadyProjected && ls.treeTracker != nil {
		tier := task.CostTier
		if tier == "" {
			tier = member.CostTier
		}
		ls.treeTracker.RecordWeightedUnit(ls.swarmID, tier)
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, op.saved.ProjectedAt)
	}
	entries, err := ls.ensureStateStoreLocked().QueryBoard(BoardPageQuery{TaskName: task.Name, Action: "task_claimed"})
	if err != nil {
		return op.unknown(err)
	}
	found := false
	var claimSeq uint64
	for _, entry := range entries {
		if entry.Meta["operation_id"] == op.record.OperationID {
			found = true
			claimSeq = entry.Seq
			ls.aggregate.ObserveBoardSequence(entry.Seq)
			ls.advanceRelevantBoardSeqLocked(entry)
		}
	}
	if !found {
		var entry BoardEntry
		meta := map[string]string{"generation": fmt.Sprint(task.Generation), "protocol_id": shortStr(task.ProtocolID, 16), "witnesses": strings.Join(cp.Witnesses, ","), "operation_id": op.record.OperationID}
		m.annotateDurationLocked(ls, task, meta)
		entry, err = m.appendBoardLocked(ls, BoardEntry{Kind: BoardKindCommitment, Action: "task_claimed", Author: cp.Caller, Mentions: []string{cp.Member.Name},
			TaskName: task.Name, Head: task.ProtocolHead, Text: fmt.Sprintf("Leased task %q (gen %d) to @%s (witness: @%s)", task.Name, task.Generation, cp.Member.Name, strings.Join(cp.Witnesses, ", @")),
			Meta: meta})
		claimSeq = entry.Seq
	}
	if err == nil && cp.Transport != TransportComlink && !cp.SuppressWake && cp.Caller != cp.Member.Name {
		// The normal watchdog reconciles this cursor after startup admission opens.
		// Recovery does not call a host or enqueue a wake while other operations
		// still need their durable fences reconstructed.
		ls.aggregate.ApplyWakeDeferred(lifecycle.WakeDeferredCommand{Member: cp.Member, Seq: claimSeq})
		ls.dirtySet.MarkMember(cp.Member.Name)
	}
	if err := ls.finishJournaledClaimLocked(op, err); err != nil {
		return op.unknown(err)
	}
	return ls.aggregate.CompleteTaskOperationHold(task.Name, token, op.record.OperationID)
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
