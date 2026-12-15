package comlinkbridge

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
)

// operationRoute is an immutable delivery decision. The captured client handle
// is opaque to RemoteOperations and preserves agreement/session selection while
// code-sync preparation runs without a session lock.
type operationRoute struct {
	peerNumber, callID         string
	protoVersion               int
	canSendNow, supportsGitRef bool
	supportsROCommitSync       bool
	supportsDataLanes          bool
	supportsTaskBatch          bool
	wantDataLanes              bool
	client                     *Client
}

func (f *PeerSessions) memberRoute(swarmID string, mem *swarm.MemberRecord, review bool) (operationRoute, error) {
	if err := f.InitializationError(); err != nil {
		return operationRoute{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	peerNum := f.memberToPeer[memberKey(swarmID, mem.Name)]
	if review && peerNum == "" && mem.Inherited && strings.TrimSpace(mem.ComlinkPeer) != "" {
		candidate := strings.TrimSpace(mem.ComlinkPeer)
		if c := f.circuits[candidate]; c != nil && c.state != CircuitClosed {
			peerNum = candidate
			sk := streamKey{SwarmID: swarmID, MemberName: normalizeMember(mem.Name)}
			if f.authorizedStreams[peerNum] == nil {
				f.authorizedStreams[peerNum] = make(map[streamKey]struct{})
			}
			f.authorizedStreams[peerNum][sk] = struct{}{}
			f.memberToPeer[memberKey(swarmID, mem.Name)] = peerNum
		}
	}
	c := f.circuits[peerNum]
	if f.client == nil || c == nil {
		role := "worker"
		if review {
			role = "verifier"
		}
		return operationRoute{}, fmt.Errorf("no comlink circuit for remote %s @%s", role, mem.Name)
	}
	route := operationRoute{
		peerNumber:           peerNum,
		callID:               c.callID,
		client:               f.client,
		protoVersion:         c.protoVersion,
		supportsGitRef:       c.capacity.SupportsGitRefRemote && isPeerGitRefHealthyAt(peerNum, time.Now()),
		supportsROCommitSync: capabilitySliceContains(c.peerCapabilities, ComlinkCapROCommitSync),
		supportsDataLanes:    capabilitySliceContains(c.peerCapabilities, ComlinkCapDataLanes) || capabilitySliceContains(c.capacity.Capabilities, ComlinkCapDataLanes),
		supportsTaskBatch:    capabilitySliceContains(c.peerCapabilities, ComlinkCapTaskBatch) || capabilitySliceContains(c.capacity.Capabilities, ComlinkCapTaskBatch),
		wantDataLanes:        f.desiredDataLaneCountLocked() > 0,
		canSendNow:           c.answered && c.state == CircuitOnline && c.protoVersion != 0 && (c.protoVersion == ComlinkProtoV2 || len(c.streams) <= 1),
	}
	if route.protoVersion == 0 {
		route.protoVersion = ComlinkProtoV2
	}
	return route, nil
}

func (f *PeerSessions) returnRoute(ctx context.Context, peer string, includeCapacity bool) (operationRoute, *HostCapacity, *bool, error) {
	peerNum, _, err := f.resolvePeerCircuit(ctx, peer)
	if err != nil {
		return operationRoute{}, nil, nil, err
	}
	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return operationRoute{}, nil, nil, fmt.Errorf("no comlink circuit for peer %q", peer)
	}
	route := operationRoute{peerNumber: peerNum, callID: c.callID, protoVersion: c.protoVersion,
		canSendNow: c.answered && c.state == CircuitOnline && c.protoVersion != 0}
	if route.protoVersion == 0 {
		route.protoVersion = ComlinkProtoV2
	}
	_, acceptsSelf := f.allowedParents[peerNum]
	var localCapFn func() HostCapacity
	if includeCapacity {
		localCapFn = f.localCapacityFn
	}
	f.mu.Unlock()
	if localCapFn == nil {
		return route, nil, nil, nil
	}
	localCap := cloneHostCapacity(localCapFn())
	if envRemote := strings.TrimSpace(os.Getenv(EnvComlinkGitRemote)); !localCap.SupportsGitRefRemote && envRemote != "" && IsGitRefRemoteHealthy(envRemote) {
		localCap.SupportsGitRefRemote = true
	}
	localCap.AcceptsSelf = acceptsSelf
	localCap = f.CapacityForPeer(peerNum, localCap)
	acceptsSelf = localCap.AcceptsSelf
	localCap.UpdatedAt = time.Now().UTC()
	return route, &localCap, &acceptsSelf, nil
}

func (f *PeerSessions) deliverOperation(ctx context.Context, route operationRoute, op remoteOpMessage, payload []byte, agreement map[string]any) error {
	var err error
	op, payload, err = f.prepareDurableOutbound(route.peerNumber, op)
	if err != nil {
		return err
	}
	if !route.canSendNow {
		return f.enqueueOutboundItem(route.peerNumber, queuedOutbound{MsgID: op.MsgID, Op: op.NectereOp, SwarmID: op.SwarmID, MemberName: op.MemberName, TaskName: op.TaskName, FrameJSON: string(payload), AgreementArgs: agreement})
	}
	if op.NectereOp == OpTaskDispatch && route.protoVersion == ComlinkProtoV2 {
		// Durable journaled operations track per-OperationID transitions inside sendDurableFrame,
		// so only coalesce non-journaled frames into OpTaskDispatchBatch.
		if route.supportsTaskBatch && f.effectiveTaskBatchWindow() > 0 && !(f.persistence.journalEnabled() && op.OperationID != "") {
			if len(agreement) > 0 {
				f.dispatchAgreementAsync(route.peerNumber, route.callID, op.TaskName, agreement)
			}
			return f.enqueueTaskDispatchBatch(ctx, route.peerNumber, route.callID, op, payload)
		}
		if route.wantDataLanes && route.supportsDataLanes {
			if len(agreement) > 0 {
				f.dispatchAgreementAsync(route.peerNumber, route.callID, op.TaskName, agreement)
			}
			return f.sendFrameOrQueue(ctx, route.peerNumber, route.callID, op, payload)
		}
	}
	if len(agreement) > 0 {
		f.openProtocolAgreement(ctx, route.client, route.peerNumber, route.callID, op.TaskName, agreement)
	}
	return f.sendFrameOrQueue(ctx, route.peerNumber, route.callID, op, payload)
}

// recordDispatchAndReserve preserves the existing atomic in-memory dispatch/slot
// update. The operation lock is only entered under the session lock; persistence
// happens after both have been released. Returns false if the session or member
// stream was closed while code-sync preparation ran unlocked.
func (f *PeerSessions) recordDispatchAndReserve(rec RemoteDispatchRecord) bool {
	f.mu.lockInternal()
	if f.closed || f.memberToPeer[memberKey(rec.SwarmID, rec.MemberName)] != rec.PeerNumber {
		f.mu.unlockInternal()
		return false
	}
	f.operations.recordDispatch(rec)
	f.reserveVirtualSlotLocked(rec.PeerNumber, rec.SwarmID+":"+rec.MemberName, rec.DispatchedAt)
	f.publishPeerDirSnapshotLocked()
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.unlockInternal()
	f.persistence.persistDispatchPointOrSnapshot(rec, false, snap, seq)
	return true
}
func (f *PeerSessions) reserveRemoteSlot(peer, key string, now time.Time) {
	f.mu.Lock()
	f.reserveVirtualSlotLocked(peer, key, now)
	f.mu.Unlock()
}
