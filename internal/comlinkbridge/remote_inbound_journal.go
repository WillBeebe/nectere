package comlinkbridge

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

// admitInboundAction is behind parent authentication and ahead of code sync,
// conversation creation, and arbitrary handler callbacks. A restart never turns
// an uncertain callback into a second invocation.
func (h *InboundDaemonHandler) admitInboundAction(meta InboundMessageContext, op remoteOpMessage) (*remoteChildAttempt, bool, error) {
	if h.fed == nil || !h.fed.persistence.journalEnabled() {
		return nil, false, nil
	}
	cp := op
	cp.MsgID = ""
	cp.OperationID = ""
	raw, err := json.Marshal(cp)
	if err != nil {
		return nil, false, err
	}
	actor := meta.PeerPubID
	if actor == "" && meta.PeerPub != nil {
		actor = meta.PeerPub.ID()
	}
	if actor == "" {
		actor = meta.PeerNumber
	}
	now := time.Now().UTC()
	r := RemoteOperationRecord{OperationRecord: state.OperationRecord{FormatVersion: 1, OperationID: remoteOperationID("inbound", meta.PeerNumber, op.NectereOp, operationScope(op)), Revision: 1, Kind: op.NectereOp, Phase: state.OperationIntended, Actor: actor, FenceOwner: "federation:" + meta.PeerNumber, RootSwarmID: op.SwarmID, SwarmID: op.SwarmID, TaskName: op.TaskName, ExpectedGeneration: op.Generation, PayloadHash: state.OperationDigest(raw), CreatedAt: now, UpdatedAt: now}, PeerNumber: meta.PeerNumber, PeerPublicID: actor, Direction: "inbound", MemberName: op.MemberName, Frame: raw}
	p := h.fed.persistence
	r, _, err = p.admitOperation(r, nil)
	if err != nil {
		return nil, false, err
	}
	if r.Phase == state.OperationConfirmed {
		return nil, true, nil
	}
	if r.Phase != state.OperationIntended {
		return nil, false, unknownRemote(r.OperationID, errors.New("inbound callback may already have executed"))
	}
	next, err := p.updateOperation(r.OperationID, r.Revision, func(r *RemoteOperationRecord) error { r.Phase = state.OperationDispatching; return nil })
	if err != nil {
		return nil, false, err
	}
	return &remoteChildAttempt{p: p, record: next}, false, nil
}
func (a *remoteChildAttempt) accepted() error {
	if a == nil {
		return nil
	}
	current, ok := a.p.getOperation(a.record.OperationID)
	if !ok {
		return errors.New("inbound operation missing")
	}
	if current.Phase == state.OperationConfirmed {
		return nil
	}
	_, err := a.p.updateOperation(current.OperationID, current.Revision, func(r *RemoteOperationRecord) error {
		r.CompletedStages = append(r.CompletedStages, "handler_accepted")
		return nil
	})
	return err
}

// A durable return frame proves the local handler produced an outcome; transport
// acceptance and the parent's later application remain separate records.
func (p *federationPersistence) recordInboundResult(peer string, op remoteOpMessage, raw []byte) error {
	kind := ""
	switch op.NectereOp {
	case OpWorkReport:
		kind = OpTaskDispatch
	case OpWitnessReview:
		kind = OpReviewRequest
	default:
		return nil
	}
	p.mu.Lock()
	var candidates []RemoteOperationRecord
	for _, r := range p.operations {
		if r.Direction == "inbound" && r.PeerNumber == peer && r.Kind == kind && r.SwarmID == op.SwarmID && r.MemberName == op.MemberName && r.TaskName == op.TaskName && r.ExpectedGeneration == op.Generation && r.Phase != state.OperationConfirmed {
			candidates = append(candidates, cloneRemoteOperation(r))
		}
	}
	p.mu.Unlock()
	for _, r := range candidates {
		_, err := p.updateOperation(r.OperationID, r.Revision, func(r *RemoteOperationRecord) error {
			r.Phase = state.OperationConfirmed
			r.Reason = ""
			r.CompletedStages = append(r.CompletedStages, "result_durably_queued")
			r.LastVerifiedReceipt = append([]byte(nil), raw...)
			r.ReceiptHash = state.OperationDigest(raw)
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}
