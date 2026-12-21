package comlinkbridge

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

type remoteChildAttempt struct {
	owner  *RemoteOperations
	p      *federationPersistence
	record RemoteOperationRecord
	resume bool
}

func (h *InboundDaemonHandler) admitChild(meta InboundMessageContext, grant swarm.DelegationGrant, parentTask string, grantRaw, seedRaw json.RawMessage, code *CodeSyncSpec, expires, now time.Time) (*remoteChildAttempt, bool, error) {
	if h.fed == nil || !h.fed.persistence.journalEnabled() {
		return nil, false, nil
	}
	raw, err := json.Marshal(struct {
		Grant json.RawMessage
		Seed  json.RawMessage
		Code  *CodeSyncSpec
		Task  string
	}{grantRaw, seedRaw, code, parentTask})
	if err != nil {
		return nil, false, err
	}
	pubID := meta.PeerPubID
	if pubID == "" && meta.PeerPub != nil {
		pubID = meta.PeerPub.ID()
	}
	if pubID == "" {
		pubID = meta.PeerNumber
	}
	nonce := grant.RootSwarmID + ":" + grant.ParentSwarmID + ":" + grant.Nonce
	r := RemoteOperationRecord{OperationRecord: state.OperationRecord{FormatVersion: 1, OperationID: remoteOperationID("inbound", meta.PeerNumber, OpChildSwarmDispatch, grant.ChildSwarmID), Revision: 1, Kind: OpChildSwarmDispatch, Phase: state.OperationIntended, Actor: pubID, FenceOwner: "federation:" + meta.PeerNumber, RootSwarmID: grant.RootSwarmID, SwarmID: grant.ParentSwarmID, TaskName: parentTask, ChildSwarmID: grant.ChildSwarmID, ExpectedGeneration: grant.ParentGeneration, PayloadHash: state.OperationDigest(raw), GrantHash: swarm.DelegationGrantHash(grant), CreatedAt: now, UpdatedAt: now}, PeerNumber: meta.PeerNumber, PeerPublicID: pubID, Direction: "inbound", NonceKey: nonce, NonceExpiresAt: expires.Format(time.RFC3339Nano), Frame: raw}
	p := h.fed.persistence
	stored, _, err := p.admitOperation(r, &SeenGrantNonce{Key: nonce, ExpiresAt: expires, SeenAt: now})
	if err != nil {
		return nil, false, err
	}
	if stored.Phase == state.OperationConfirmed {
		return nil, true, nil
	}
	owner := h.fed.operations
	owner.mu.Lock()
	if owner.childRunning == nil {
		owner.childRunning = make(map[string]bool)
	}
	if owner.childRunning[r.OperationID] {
		owner.mu.Unlock()
		return nil, false, unknownRemote(r.OperationID, errors.New("child admission already running"))
	}
	owner.childRunning[r.OperationID] = true
	owner.mu.Unlock()
	attempt := &remoteChildAttempt{owner: owner, p: p, record: stored}
	if stored.Phase != state.OperationIntended {
		// InitRemoteChildSwarm uses the grant's child ID. A verified matching lineage
		// is evidence to adopt that same child; never issue a second coordinator start.
		snap, ok := h.swarms.GetSwarm(grant.ChildSwarmID)
		if !ok || snap == nil {
			if stored.CoordinatorConvID == "" || slices.Contains(stored.CompletedStages, "child_init_attempted") {
				attempt.release()
				return nil, false, unknownRemote(r.OperationID, errors.New("child or coordinator creation requires reconciliation"))
			}
		} else if snap.Lineage == nil || snap.Lineage.DelegationGrant == nil || swarm.DelegationGrantHash(*snap.Lineage.DelegationGrant) != stored.GrantHash {
			attempt.release()
			return nil, false, ErrRemoteOperationConflict
		} else {
			attempt.resume = true
		}
	}
	if err := attempt.checkpoint("admitted", stored.CoordinatorConvID); err != nil {
		attempt.release()
		return nil, false, err
	}
	return attempt, false, nil
}
func (a *remoteChildAttempt) release() {
	if a == nil || a.owner == nil {
		return
	}
	a.owner.mu.Lock()
	delete(a.owner.childRunning, a.record.OperationID)
	a.owner.mu.Unlock()
}
func (a *remoteChildAttempt) checkpoint(stage, cid string) error {
	if a == nil {
		return nil
	}
	next, err := a.p.updateOperation(a.record.OperationID, a.record.Revision, func(r *RemoteOperationRecord) error {
		r.Phase = state.OperationDispatching
		r.Reason = ""
		if cid != "" {
			r.CoordinatorConvID = cid
		}
		if stage != "" {
			r.CompletedStages = append(r.CompletedStages, stage)
		}
		return nil
	})
	if err == nil {
		a.record = next
	}
	return err
}
func (a *remoteChildAttempt) finish(receipt any) error {
	if a == nil {
		return nil
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	next, err := a.p.updateOperation(a.record.OperationID, a.record.Revision, func(r *RemoteOperationRecord) error {
		r.Phase = state.OperationConfirmed
		r.Reason = ""
		r.CompletedStages = append(r.CompletedStages, "child_projection_durable")
		r.LastVerifiedReceipt = raw
		r.ReceiptHash = state.OperationDigest(raw)
		return nil
	})
	if err == nil {
		a.record = next
	}
	return err
}
func (a *remoteChildAttempt) failed(err error) error {
	if a == nil || err == nil {
		return err
	}
	_, saveErr := a.p.updateOperation(a.record.OperationID, a.record.Revision, func(r *RemoteOperationRecord) error {
		r.Phase = state.OperationUnknown
		r.Reason = fmt.Sprintf("child attempt interrupted: %v", err)
		return nil
	})
	return unknownRemote(a.record.OperationID, errors.Join(err, saveErr))
}

// A completed delivery is a query of the already-admitted result, even after
// grant expiry. It does not create authority or perform another child action.
func (h *InboundDaemonHandler) completedChildDelivery(meta InboundMessageContext, grant swarm.DelegationGrant, task string, grantRaw, seedRaw json.RawMessage, code *CodeSyncSpec) bool {
	if h.fed == nil || !h.fed.persistence.journalEnabled() {
		return false
	}
	r, ok := h.fed.persistence.getOperation(remoteOperationID("inbound", meta.PeerNumber, OpChildSwarmDispatch, grant.ChildSwarmID))
	if !ok || r.Phase != state.OperationConfirmed {
		return false
	}
	actor := meta.PeerPubID
	if actor == "" && meta.PeerPub != nil {
		actor = meta.PeerPub.ID()
	}
	if actor == "" {
		actor = meta.PeerNumber
	}
	raw, err := json.Marshal(struct {
		Grant json.RawMessage
		Seed  json.RawMessage
		Code  *CodeSyncSpec
		Task  string
	}{grantRaw, seedRaw, code, task})
	return err == nil && r.PeerPublicID == actor && r.PayloadHash == state.OperationDigest(raw) && r.GrantHash == swarm.DelegationGrantHash(grant)
}
