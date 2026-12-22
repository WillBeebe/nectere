package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

func (p *federationPersistence) journalEnabled() bool {
	return p != nil && p.journalPermit.Load() != nil
}
func durableRemoteKind(kind string) bool {
	switch kind {
	case OpTaskDispatch, OpReviewRequest, OpTaskCancel, OpChildSwarmDispatch, OpChildSwarmPrune, OpWorkReport, OpWitnessReview, OpChildRollupReturn, OpBlackboardPromote:
		return true
	}
	return false
}
func operationScope(op remoteOpMessage) string {
	raw, _ := json.Marshal([]any{op.SwarmID, op.MemberName, op.TaskName, op.Generation, op.ChildSwarmID, op.Slot})
	// Return frames may legitimately carry multiple distinct reports/contributions.
	if op.NectereOp == OpWorkReport || op.NectereOp == OpWitnessReview || op.NectereOp == OpBlackboardPromote {
		cp := op
		cp.MsgID = ""
		cp.OperationID = ""
		payload, _ := json.Marshal(cp)
		return string(raw) + state.OperationDigest(payload)
	}
	return string(raw)
}
func (f *PeerSessions) prepareDurableOutbound(peer string, op remoteOpMessage) (remoteOpMessage, []byte, error) {
	if !f.persistence.journalEnabled() || !durableRemoteKind(op.NectereOp) {
		raw, err := json.Marshal(op)
		return op, raw, err
	}
	op.OperationID = remoteOperationID("outbound", peer, op.NectereOp, operationScope(op))
	canonical := op
	canonical.MsgID = ""
	canonical.OperationID = ""
	payload, err := json.Marshal(canonical)
	if err != nil {
		return op, nil, err
	}
	raw, err := json.Marshal(op)
	if err != nil {
		return op, nil, err
	}
	if ShouldChunkFrame(raw) {
		return op, nil, ErrFrameTooLarge
	}
	now := time.Now().UTC()
	r := RemoteOperationRecord{OperationRecord: state.OperationRecord{FormatVersion: 1, OperationID: op.OperationID, Revision: 1, Kind: op.NectereOp, Phase: state.OperationIntended, Actor: f.DaemonPublic().ID(), FenceOwner: "federation:" + peer, RootSwarmID: op.SwarmID, SwarmID: op.SwarmID, TaskName: op.TaskName, ChildSwarmID: op.ChildSwarmID, ExpectedGeneration: op.Generation, PayloadHash: state.OperationDigest(payload), CreatedAt: now, UpdatedAt: now}, PeerNumber: peer, Direction: "outbound", MemberName: op.MemberName, Frame: raw}
	f.mu.Lock()
	if c := f.circuits[peer]; c != nil {
		r.PeerPublicID = c.peerPubID
	}
	if r.PeerPublicID == "" {
		r.PeerPublicID = f.allowedWorkers[peer]
	}
	if r.PeerPublicID == "" {
		r.PeerPublicID = f.allowedParents[peer]
	}
	f.mu.Unlock()
	if op.NectereOp == OpChildSwarmDispatch {
		_, grant, parseErr := parseChildDispatchPayload(op.DelegationGrantRaw)
		if parseErr != nil {
			return op, nil, parseErr
		}
		r.RootSwarmID = grant.RootSwarmID
		r.ExpectedGeneration = grant.ParentGeneration
		r.GrantHash = swarm.DelegationGrantHash(grant)
	}
	if r.SwarmID == "" {
		return op, nil, errors.New("durable remote operation requires swarm ID")
	}
	stored, _, err := f.persistence.admitOperation(r, nil)
	if err != nil {
		if _, exists := f.persistence.getOperation(r.OperationID); exists {
			return op, nil, unknownRemote(r.OperationID, err)
		}
		return op, nil, err
	}
	if err = f.persistence.recordInboundResult(peer, op, stored.Frame); err != nil {
		return op, nil, err
	}
	if err = json.Unmarshal(stored.Frame, &op); err != nil {
		return op, nil, err
	}
	return op, append([]byte(nil), stored.Frame...), nil
}
func acceptedRemote(r RemoteOperationRecord) bool {
	for _, s := range r.CompletedStages {
		if s == "transport_accepted" {
			return true
		}
	}
	return false
}
func (f *PeerSessions) sendDurableFrame(ctx context.Context, client Carrier, callID string, op remoteOpMessage, raw []byte) error {
	if !f.persistence.journalEnabled() || op.OperationID == "" {
		return f.sendOperation(ctx, client, callID, op, raw)
	}
	r, ok := f.persistence.getOperation(op.OperationID)
	if !ok {
		return errors.New("durable remote operation not admitted")
	}
	if r.PeerPublicID != "" {
		f.mu.Lock()
		currentPub := ""
		if c := f.circuits[r.PeerNumber]; c != nil {
			currentPub = c.peerPubID
		}
		f.mu.Unlock()
		if currentPub != r.PeerPublicID {
			return unknownRemote(r.OperationID, errors.New("authenticated peer identity changed or unavailable"))
		}
	}
	if r.Phase == state.OperationConfirmed || acceptedRemote(r) {
		return nil
	}
	if r.Phase != state.OperationIntended {
		return unknownRemote(r.OperationID, errors.New(r.Reason))
	}
	next, err := f.persistence.updateOperation(r.OperationID, r.Revision, func(r *RemoteOperationRecord) error { r.Phase = state.OperationDispatching; return nil })
	if err != nil {
		return err
	}
	err = f.sendOperation(ctx, client, callID, op, raw)
	if err != nil {
		_, saveErr := f.persistence.updateOperation(next.OperationID, next.Revision, func(r *RemoteOperationRecord) error {
			r.Phase = state.OperationUnknown
			r.Reason = "transport attempt may have been accepted: " + err.Error()
			return nil
		})
		return unknownRemote(next.OperationID, errors.Join(err, saveErr))
	}
	_, err = f.persistence.updateOperation(next.OperationID, next.Revision, func(r *RemoteOperationRecord) error {
		r.CompletedStages = append(r.CompletedStages, "transport_accepted")
		return nil
	})
	if err != nil {
		return unknownRemote(next.OperationID, err)
	}
	return nil
}
func (f *PeerSessions) durableQueuedItem(peer string, q queuedOutbound) (queuedOutbound, error) {
	if !f.persistence.journalEnabled() || !durableRemoteKind(q.Op) {
		return q, nil
	}
	var op remoteOpMessage
	if err := json.Unmarshal([]byte(q.FrameJSON), &op); err != nil {
		return q, err
	}
	op, raw, err := f.prepareDurableOutbound(peer, op)
	if err != nil {
		return q, err
	}
	q.MsgID = op.MsgID
	q.FrameJSON = string(raw)
	return q, nil
}

// HasUnresolvedRemoteOperation lets aggregate callers retain the allocation until
// an authenticated domain result or an explicit reconciler proves completion.
func (f *PeerSessions) HasUnresolvedRemoteOperation(swarmID, member, task string, generation uint64) bool {
	p := f.persistence
	if !p.journalEnabled() {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, r := range p.operations {
		if r.Direction == "outbound" && r.SwarmID == swarmID && (member == "" || r.MemberName == member) && (task == "" || r.TaskName == task) && (generation == 0 || r.ExpectedGeneration == generation) && remoteOperationUnresolved(r) {
			return true
		}
	}
	return false
}

// acknowledgeRemoteTask is called only after the authenticated return passed the
// swarm's current lease/generation checks and its domain mutation succeeded.
func (o *RemoteOperations) acknowledgeRemoteTask(swarmID, member, task string, generation uint64, receipt any) error {
	p := o.persistence
	if !p.journalEnabled() {
		return nil
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	p.mu.Lock()
	var records []RemoteOperationRecord
	for _, r := range p.operations {
		if r.Direction == "outbound" && r.SwarmID == swarmID && r.MemberName == member && r.TaskName == task && r.ExpectedGeneration == generation && (r.Kind == OpTaskDispatch || r.Kind == OpReviewRequest || r.Kind == OpTaskCancel) && r.Phase != state.OperationConfirmed {
			records = append(records, cloneRemoteOperation(r))
		}
	}
	p.mu.Unlock()
	for _, r := range records {
		_, err = p.updateOperation(r.OperationID, r.Revision, func(next *RemoteOperationRecord) error {
			next.Phase = state.OperationConfirmed
			next.Reason = ""
			next.CompletedStages = append(next.CompletedStages, "domain_applied")
			next.LastVerifiedReceipt = raw
			next.ReceiptHash = state.OperationDigest(raw)
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}
func missingDurableTransfer(r RemoteOperationRecord) bool {
	// Chunk caches are deliberately ephemeral. Never replay a reference after a
	// restart pretending its bytes survived; retain an explicit quarantine instead.
	var op remoteOpMessage
	if json.Unmarshal(r.Frame, &op) != nil {
		return true
	}
	return op.ArtifactTransferID != "" || op.ProofArchiveTransferID != "" || len(collectInboundCodeSyncTransfers(op)) > 0
}

func (f *PeerSessions) quarantineUnsent(frame, reason string) error {
	if !f.persistence.journalEnabled() {
		return nil
	}
	var op remoteOpMessage
	if json.Unmarshal([]byte(frame), &op) != nil || op.OperationID == "" {
		return nil
	}
	r, ok := f.persistence.getOperation(op.OperationID)
	if !ok {
		return nil
	}
	if r.Phase != state.OperationIntended {
		return unknownRemote(r.OperationID, errors.New("operation already crossed attempt boundary"))
	}
	_, err := f.persistence.updateOperation(r.OperationID, r.Revision, func(r *RemoteOperationRecord) error {
		r.Phase = state.OperationQuarantined
		r.Reason = reason
		r.CompletedStages = append(r.CompletedStages, "not_attempted")
		return nil
	})
	return err
}

func (o *RemoteOperations) acknowledgeRemoteChild(peer, parent, child string, receipt []byte) error {
	p := o.persistence
	if !p.journalEnabled() {
		return nil
	}
	p.mu.Lock()
	var records []RemoteOperationRecord
	for _, r := range p.operations {
		if r.Direction == "outbound" && r.Kind == OpChildSwarmDispatch && r.PeerNumber == peer && r.SwarmID == parent && r.ChildSwarmID == child && r.Phase != state.OperationConfirmed {
			records = append(records, cloneRemoteOperation(r))
		}
	}
	p.mu.Unlock()
	for _, r := range records {
		_, err := p.updateOperation(r.OperationID, r.Revision, func(r *RemoteOperationRecord) error {
			r.Phase = state.OperationConfirmed
			r.Reason = ""
			r.CompletedStages = append(r.CompletedStages, "child_rollup_applied")
			r.LastVerifiedReceipt = append([]byte(nil), receipt...)
			r.ReceiptHash = state.OperationDigest(receipt)
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

type remoteCompletionAuthority interface {
	RemoteCompletionReceipt(swarmID, memberName, taskName string, generation uint64, kind, expectedTaskID string) ([]byte, error)
}

// ReconcileRemoteCompletions adopts only cryptographically verified, already
// projected domain receipts. Unavailable/stale/unknown operations stay retained.
func (f *PeerSessions) ReconcileRemoteCompletions() error {
	if !f.persistence.journalEnabled() {
		return nil
	}
	authority, ok := f.operations.swarms.(remoteCompletionAuthority)
	if !ok {
		return nil
	}
	for _, r := range f.RemoteOperationsSnapshot() {
		if r.Direction != "outbound" || r.Phase == state.OperationConfirmed || (r.Kind != OpTaskDispatch && r.Kind != OpReviewRequest) {
			continue
		}
		var op remoteOpMessage
		if json.Unmarshal(r.Frame, &op) != nil {
			continue
		}
		receipt, err := authority.RemoteCompletionReceipt(r.SwarmID, r.MemberName, r.TaskName, r.ExpectedGeneration, r.Kind, op.TaskID)
		if err != nil || len(receipt) == 0 {
			continue
		}
		_, err = f.persistence.updateOperation(r.OperationID, r.Revision, func(next *RemoteOperationRecord) error {
			next.Phase = state.OperationConfirmed
			next.Reason = ""
			next.CompletedStages = append(next.CompletedStages, "domain_receipt_reconciled")
			next.LastVerifiedReceipt = receipt
			next.ReceiptHash = state.OperationDigest(receipt)
			return nil
		})
		if err != nil {
			return err
		}
		f.mu.lockInternal()
		cleared := f.operations.completeDispatches(r.SwarmID, r.MemberName, r.ExpectedGeneration, r.TaskName)
		snap, seq := f.buildPersistSnapshotLocked()
		f.mu.unlockInternal()
		if len(cleared) > 0 {
			f.persistSnapshot(snap, seq)
		}
	}
	return nil
}

func remoteOperationUnresolved(r RemoteOperationRecord) bool {
	if r.Phase == state.OperationConfirmed {
		return false
	}
	for _, stage := range r.CompletedStages {
		if stage == "not_attempted" {
			return false
		}
	}
	return true
}
