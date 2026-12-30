package swarm

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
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
	ModelGuide        policy.Advice `json:"model_guide,omitzero"`
	PolicySHA         string        `json:"policy_sha256,omitempty"`
	ClaimModelSHA256  string        `json:"claim_model_sha256,omitempty"`
	ModelEnum         string        `json:"model_enum,omitempty"`
	ModelLabel        string        `json:"model_label,omitempty"`
	ModelRequested    string        `json:"model_requested,omitempty"`
	Version           int
	Caller            string
	Member            lifecycle.MemberIdentity
	WitnessIdentities []lifecycle.MemberIdentity `json:"witness_identities,omitempty"`
	Commit            lifecycle.ClaimCommit
	Witnesses         []string
	Transport         string
	BypassLocalPaths  bool
	SuppressWake      bool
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
	next.Phase, next.Reason, next.UpdatedAt = phase, reason, maxTime(time.Now().UTC(), op.record.UpdatedAt)
	if stage != "" && !slices.Contains(next.CompletedStages, stage) {
		next.CompletedStages = append(next.CompletedStages, stage)
	}
	stored, err := op.journal.Advance(next, op.record.Revision)
	if err == nil {
		op.record = stored
	}
	return err
}

// refreshModel appends an updated checkpoint payload via append-only StagingRefs
// (keeping PayloadHash immutable per OperationJournal identity rules) when
// post-unlock taper or memory wake selection updates the claim model/guide.
func (op *journaledClaim) refreshModel(guide policy.Advice, policySHA, modelSHA string, mem *MemberRecord) error {
	if op == nil || op.journal == nil {
		return nil
	}
	cp := op.checkpoint
	cp.ModelGuide = guide
	cp.PolicySHA = policySHA
	cp.ClaimModelSHA256 = modelSHA
	if mem != nil {
		cp.ModelEnum = mem.ModelEnum
		cp.ModelLabel = mem.ModelLabel
		cp.ModelRequested = mem.ModelRequested
	}
	raw, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	hash, err := op.journal.PutPayload(op.record.SwarmID, raw)
	if err != nil {
		return err
	}
	next := state.CloneOperationRecord(op.record)
	next.Revision++
	next.UpdatedAt = maxTime(time.Now().UTC(), op.record.UpdatedAt)
	if len(next.StagingRefs) == 0 || next.StagingRefs[len(next.StagingRefs)-1] != hash {
		next.StagingRefs = append(next.StagingRefs, hash)
	}
	stored, err := op.journal.Advance(next, op.record.Revision)
	if err == nil {
		op.record = stored
		op.checkpoint = cp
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

func (op *journaledClaim) quarantine(cause error) error {
	err := op.advance(state.OperationQuarantined, "", cause.Error())
	return fmt.Errorf("%w (%s): %w", ErrClaimOutcomeUnknown, op.record.OperationID, errors.Join(cause, err))
}

func (m *Manager) retainClaimLocked(ls *liveSwarm, op *journaledClaim, token uint64, allocation *resources.ExecutionReservation, cause error) error {
	return m.retainClaimWithPhaseLocked(ls, op, token, allocation, cause, false)
}

func (m *Manager) retainQuarantinedClaimLocked(ls *liveSwarm, op *journaledClaim, token uint64, allocation *resources.ExecutionReservation, cause error) error {
	return m.retainClaimWithPhaseLocked(ls, op, token, allocation, cause, true)
}

func (m *Manager) retainClaimWithPhaseLocked(ls *liveSwarm, op *journaledClaim, token uint64, allocation *resources.ExecutionReservation, cause error, quarantine bool) error {
	holdErr := ls.aggregate.HoldTaskOperation(op.record.TaskName, token, op.record.OperationID)
	if m != nil {
		m.taskResources.SetExecution(resources.Scope{SwarmID: ls.swarmID, TaskName: op.record.TaskName,
			Generation: op.record.ExpectedGeneration + 1, Operation: token}, allocation)
	}
	if quarantine {
		return errors.Join(op.quarantine(cause), holdErr)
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
		if len(record.StagingRefs) > 1 {
			latestRef := record.StagingRefs[len(record.StagingRefs)-1]
			if latestRef != record.PayloadHash {
				refRaw, rErr := m.operationJournal.ReadPayload(record.SwarmID, latestRef)
				if rErr != nil {
					return fmt.Errorf("read refreshed claim checkpoint %s: %w", record.OperationID, rErr)
				}
				var refreshed claimCheckpoint
				if uErr := json.Unmarshal(refRaw, &refreshed); uErr != nil {
					return fmt.Errorf("decode refreshed claim checkpoint %s: %w", record.OperationID, uErr)
				}
				if refreshed.Version != 1 || refreshed.Commit.TaskName != checkpoint.Commit.TaskName ||
					refreshed.Commit.TaskID != checkpoint.Commit.TaskID || refreshed.Caller != checkpoint.Caller ||
					refreshed.Commit.Expected != checkpoint.Commit.Expected || refreshed.Commit.GoalID != checkpoint.Commit.GoalID ||
					refreshed.Member.Name != checkpoint.Member.Name || refreshed.Member.PublicID != checkpoint.Member.PublicID ||
					!slices.Equal(refreshed.Witnesses, checkpoint.Witnesses) ||
					!slices.Equal(refreshed.Commit.Witnesses, checkpoint.Commit.Witnesses) ||
					!slices.Equal(refreshed.Commit.RequiredWitnessIDs, checkpoint.Commit.RequiredWitnessIDs) ||
					!slices.Equal(refreshed.Commit.AllowedWitnessIDs, checkpoint.Commit.AllowedWitnessIDs) ||
					!memberIdentitiesEqual(refreshed.WitnessIdentities, checkpoint.WitnessIdentities) {
					return fmt.Errorf("refreshed claim checkpoint scope mismatch for %s", record.OperationID)
				}
				checkpoint.ModelGuide = refreshed.ModelGuide
				checkpoint.PolicySHA = refreshed.PolicySHA
				checkpoint.ClaimModelSHA256 = refreshed.ClaimModelSHA256
				checkpoint.ModelEnum = refreshed.ModelEnum
				checkpoint.ModelLabel = refreshed.ModelLabel
				checkpoint.ModelRequested = refreshed.ModelRequested
			}
		}
		op := &journaledClaim{journal: m.operationJournal, record: record, checkpoint: checkpoint}
		if len(record.LastVerifiedReceipt) != 0 {
			if err := json.Unmarshal(record.LastVerifiedReceipt, &op.saved); err != nil {
				return err
			}
		}
		m.refreshChildEligibilitySnapshot(ls)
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
	member := ls.aggregate.Member(cp.Member.Name)
	if task == nil || task.TaskID != cp.Commit.TaskID || !cp.Member.MatchesEnrollment(member) || op.saved.ProjectedAt.IsZero() {
		return op.unknown(errors.New("claim recovery task/member identity changed"))
	}
	currentPolicySHA := modelguide.EligibilityPolicySHA()
	if currentPolicySHA == "" || modelguide.Err() != nil || modelguide.Active() == nil {
		return op.unknown(errors.New("claim recovery model eligibility policy unavailable"))
	}
	if strings.TrimSpace(cp.PolicySHA) == "" || cp.PolicySHA != currentPolicySHA {
		return op.unknown(fmt.Errorf("claim recovery eligibility policy_sha256 mismatch (got %q, want %q)", cp.PolicySHA, currentPolicySHA))
	}
	if !cp.ModelGuide.Allowed {
		return op.unknown(fmt.Errorf("claim recovery checkpoint model guide not allowed (%s)", nonEmpty(cp.ModelGuide.Reason, "denied")))
	}
	if member.Transport != TransportExec {
		if cp.ClaimModelSHA256 == "" || cp.ClaimModelSHA256 != claimModelSHA256(member) {
			return op.unknown(errors.New("claim recovery assignee model changed since checkpoint"))
		}
		if cp.ModelEnum != member.ModelEnum || cp.ModelLabel != member.ModelLabel || cp.ModelRequested != member.ModelRequested {
			return op.unknown(errors.New("claim recovery assignee model fields changed since checkpoint"))
		}
	}
	recDec := eligibilityForTask(member, task, ls.eligibilityOptionsForTaskLocked(member, task, cp.Witnesses...))
	if !recDec.Allowed || recDec.PolicySHA != currentPolicySHA {
		if !recDec.Allowed {
			return op.unknown(fmt.Errorf("claim recovery model eligibility denied: %w", checkEligibility(recDec, RoleWorker)))
		}
		return op.unknown(errors.New("claim recovery eligibility decision policy_sha256 mismatch"))
	}
	if member.Transport != TransportExec && hasRecordedModelGuide(cp.ModelGuide) && !reviewGuideMatchesActive(cp.ModelGuide) {
		return op.unknown(errors.New("claim recovery checkpoint model guide is denied or stale"))
	}
	recAdvice := eligibilityDecisionToAdvice(recDec, recDec.Advice.Work, recDec.Advice.Model)
	if (cp.ModelGuide.Model != "" && recAdvice.Model != "" && cp.ModelGuide.Model != recAdvice.Model) ||
		(cp.ModelGuide.Digest != "" && recAdvice.Digest != "" && cp.ModelGuide.Digest != recAdvice.Digest) {
		return op.unknown(errors.New("claim recovery model guide changed since checkpoint"))
	}
	if wErr := ls.verifyClaimRequiredWitnessesLocked(task, cp.Member.Name, member, cp.Witnesses, cp.Commit, cp.WitnessIdentities, currentPolicySHA); wErr != nil {
		return op.quarantine(fmt.Errorf("claim recovery: %w", wErr))
	}
	if alreadyProjected {
		if !slices.Equal(task.RequiredWitnesses, cp.Witnesses) {
			return op.quarantine(errors.New("claim recovery projected task required witnesses no longer match"))
		}
		if !task.ModelGuide.Allowed || (member.Transport != TransportExec && task.ClaimModelSHA256 != claimModelSHA256(member)) {
			return op.unknown(errors.New("claim recovery projected task model/guide no longer matches"))
		}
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
			ModelGuide: recAdvice, PolicySHA: recDec.PolicySHA, ExpectedPolicySHA: currentPolicySHA, EnforceEligibility: true,
			ClaimModelSHA256: claimModelSHA256(member),
			Witnesses:        cp.Witnesses, DissentPolicy: cp.Commit.DissentPolicy, Height: cp.Commit.Height, WorkBy: cp.Commit.WorkBy,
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
	member = ls.aggregate.Member(cp.Member.Name)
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
	if err == nil && cp.Transport != TransportComlink && !cp.SuppressWake && cp.Caller != cp.Member.Name &&
		recDec.Allowed && task.ModelGuide.Allowed &&
		m.checkMemberWakeEligibilityLocked(ls, cp.Member.Name, cp.Member.ConversationID, task.Name, member.ModelEnum, currentPolicySHA, false, true) == nil {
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

func memberIdentitiesEqual(a, b []lifecycle.MemberIdentity) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || a[i].ConversationID != b[i].ConversationID ||
			a[i].PublicID != b[i].PublicID || !a[i].CreatedAt.Equal(b[i].CreatedAt) {
			return false
		}
	}
	return true
}

// verifyClaimRequiredWitnessesLocked verifies that every required witness of a
// claim is present, active, matches the exact signed witness metadata, required
// witness IDs, admitted actors, and participants committed in ClaimCommit (plus
// its captured enrollment identity and live vault key), stays independent of the
// assignee, and remains review-eligible under expectedPolicySHA.
//
// Preauthorized reserve verifiers stored only in commit.AllowedWitnessIDs and
// commit.Participants remain strictly separate: they are neither required to
// stay active for initial claim projection nor permitted to satisfy a missing,
// killed, or identity-changed required witness.
func (ls *liveSwarm) verifyClaimRequiredWitnessesLocked(
	rec *TaskRecord,
	assignee string,
	assigneeMem *MemberRecord,
	witnessNames []string,
	commit lifecycle.ClaimCommit,
	witnessIdentities []lifecycle.MemberIdentity,
	expectedPolicySHA string,
) error {
	if ls == nil || rec == nil {
		return errors.New("claim witness verification requires live swarm and task")
	}
	if expectedPolicySHA == "" {
		return fmt.Errorf("task %q: model eligibility policy unavailable for witness check", rec.Name)
	}
	if len(witnessNames) == 0 {
		return fmt.Errorf("task %q: claim has no required witnesses", rec.Name)
	}
	if len(commit.Witnesses) != len(witnessNames) || len(commit.RequiredWitnessIDs) != len(witnessNames) {
		return fmt.Errorf("task %q: required witness list does not match signed claim identities", rec.Name)
	}
	if len(witnessIdentities) != len(witnessNames) {
		return fmt.Errorf("task %q: missing required witness enrollment identities", rec.Name)
	}
	participantIDs := make(map[string]bool, len(commit.Participants))
	for _, p := range commit.Participants {
		if len(p.Signing) == 0 {
			continue
		}
		if id := strings.TrimSpace(p.ID()); id != "" {
			participantIDs[id] = true
		}
	}
	admitActorIDs := make(map[string]string, len(commit.AdmitActors))
	for _, actor := range commit.AdmitActors {
		if actor.Name == "" || len(actor.Public.Signing) == 0 {
			continue
		}
		id := strings.TrimSpace(actor.Public.ID())
		if prev, dup := admitActorIDs[actor.Name]; dup && prev != id {
			return fmt.Errorf("task %q: conflicting signed admission actor for @%s", rec.Name, actor.Name)
		}
		admitActorIDs[actor.Name] = id
	}
	var allowedIDs map[string]bool
	if len(commit.AllowedWitnessIDs) > 0 {
		allowedIDs = make(map[string]bool, len(commit.AllowedWitnessIDs))
		for _, id := range commit.AllowedWitnessIDs {
			if id = strings.TrimSpace(id); id != "" {
				allowedIDs[id] = true
			}
		}
	}
	var workerID string
	if len(commit.Worker.Signing) > 0 {
		workerID = strings.TrimSpace(commit.Worker.ID())
	}
	var assigneePubID string
	if assigneeMem != nil {
		assigneePubID = strings.TrimSpace(assigneeMem.PublicID)
	}
	var coordID string
	if len(commit.Coordinator.Signing) > 0 {
		coordID = strings.TrimSpace(commit.Coordinator.ID())
	}
	seenNames := make(map[string]bool, len(witnessNames))
	seenIDs := make(map[string]bool, len(witnessNames))
	for i, rawName := range witnessNames {
		wn := strings.TrimSpace(rawName)
		if wn == "" || wn != rawName || seenNames[wn] {
			return fmt.Errorf("task %q: invalid or duplicate required witness %q", rec.Name, rawName)
		}
		seenNames[wn] = true
		if wn == assignee || (ls.depth > 0 && wn == RoleCoordinator) {
			return fmt.Errorf("task %q: required witness @%s violates independence", rec.Name, wn)
		}
		cw := commit.Witnesses[i]
		signedID := strings.TrimSpace(cw.PublicID)
		reqID := strings.TrimSpace(commit.RequiredWitnessIDs[i])
		if cw.Name != wn || signedID == "" || reqID != signedID {
			return fmt.Errorf("task %q: signed required witness identity mismatch for @%s", rec.Name, wn)
		}
		if seenIDs[signedID] {
			return fmt.Errorf("task %q: duplicate signed required witness public identity for @%s", rec.Name, wn)
		}
		seenIDs[signedID] = true
		if !participantIDs[signedID] {
			return fmt.Errorf("task %q: required witness @%s is not in signed claim participants", rec.Name, wn)
		}
		if admitActorIDs[wn] != signedID {
			return fmt.Errorf("task %q: required witness @%s does not match signed admission actor", rec.Name, wn)
		}
		if allowedIDs != nil && !allowedIDs[signedID] {
			return fmt.Errorf("task %q: required witness @%s is not in signed allowed_witness_ids", rec.Name, wn)
		}
		if wn == RoleCoordinator && (coordID == "" || coordID != signedID) {
			return fmt.Errorf("task %q: required coordinator witness does not match signed coordinator identity", rec.Name)
		}
		if (workerID != "" && signedID == workerID) || (assigneePubID != "" && signedID == assigneePubID) {
			return fmt.Errorf("task %q: required witness @%s shares assignee public identity", rec.Name, wn)
		}
		wm, exists := ls.aggregate.LookupMember(wn)
		if !exists || wm == nil || wm.State == MemberStateKilled {
			return fmt.Errorf("task %q: required witness @%s is absent or killed", rec.Name, wn)
		}
		if ls.aggregate.EnrollmentReserved(wn) {
			return fmt.Errorf("task %q: required witness @%s enrollment is reserved", rec.Name, wn)
		}
		if wm.Role == RolePlanner || IsAttenuatedSubRole(wm.Role) || (wn == RoleCoordinator && wm.Role != RoleCoordinator) {
			return fmt.Errorf("task %q: required witness @%s role %s cannot witness", rec.Name, wn, wm.Role)
		}
		if livePubID := strings.TrimSpace(wm.PublicID); livePubID == "" || livePubID != signedID {
			return fmt.Errorf("task %q: required witness @%s public identity changed", rec.Name, wn)
		}
		wid := witnessIdentities[i]
		if wid.Name != wn || strings.TrimSpace(wid.PublicID) != signedID || !wid.MatchesEnrollment(wm) {
			return fmt.Errorf("task %q: required witness @%s enrollment identity changed", rec.Name, wn)
		}
		wVault := ls.memberVaultLocked(wn)
		if wVault == nil {
			wVault = ls.validatorVaultLocked(wm)
		}
		if wVault == nil {
			return fmt.Errorf("task %q: required witness @%s keyvault missing", rec.Name, wn)
		}
		wPub, ok, pErr := wVault.PublicKey(wn)
		if pErr != nil || !ok || len(wPub.Signing) == 0 || strings.TrimSpace(wPub.ID()) != signedID {
			return fmt.Errorf("task %q: required witness @%s vault identity mismatch", rec.Name, wn)
		}
		if assigneeMem != nil && !ls.isCrossTreeWitnessDisjointLocked(wn, wm.PublicID, wm.ConversationID, assigneeMem) {
			return fmt.Errorf("task %q: required witness @%s overlaps assignee lineage", rec.Name, wn)
		}
		if wDec := ls.reviewEligibilityLocked(wm, rec); !wDec.Allowed || wDec.PolicySHA != expectedPolicySHA {
			return fmt.Errorf("task %q: witness @%s no longer eligible", rec.Name, wn)
		}
	}
	return nil
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
