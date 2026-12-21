package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
	"log"
	"sort"
	"strings"
)

// IsWorkspacePeer verifies fail-closed that peerNumber is explicitly in
// NECTERE_COMLINK_WORKSPACE_PEERS (disjoint from allowedParents) and satisfies
// any configured Ed25519 key pin on its active verified v2 circuit.
func (f *PeerSessions) IsWorkspacePeer(peerNumber, peerPubID string) bool {
	if f == nil || !numberBase36Regex.MatchString(peerNumber) {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.workspacePeers) == 0 {
		return false
	}
	pin, allowed := f.workspacePeers[peerNumber]
	if !allowed {
		return false
	}
	if c := f.circuits[peerNumber]; c != nil {
		if c.protoVersion != ComlinkProtoV2 || !c.helloVerified {
			return false
		}
		if pin != "" && c.peerPubID != pin {
			return false
		}
	} else if pin != "" && peerPubID != pin {
		return false
	}
	if pin != "" && peerPubID != "" && peerPubID != pin {
		return false
	}
	return true
}

func (f *PeerSessions) isWorkspacePeerLocked(peerNumber string) bool {
	_, ok := f.workspacePeers[peerNumber]
	return ok
}

// SetWorkspacePeers updates the symmetric workspace peer allowlist from a comma-separated spec string.
func (f *PeerSessions) SetWorkspacePeers(raw string) error {
	parsed, err := ParseAllowedParents(raw)
	if err != nil {
		return err
	}
	f.mu.lockInternal()
	defer f.mu.unlockInternal()
	for peerNum, wPin := range parsed {
		if aPin, ok := f.allowedParents[peerNum]; ok && aPin != "" && wPin != "" && aPin != wPin {
			return fmt.Errorf("%w: conflicting key pins for peer %.16s across %s and %s",
				ErrPeerKeyPinMismatch, peerNum, EnvAllowedParents, EnvWorkspacePeers)
		}
		if wkPin, ok := f.allowedWorkers[peerNum]; ok && wkPin != "" && wPin != "" && wkPin != wPin {
			return fmt.Errorf("%w: conflicting key pins for peer %.16s across %s and %s",
				ErrPeerKeyPinMismatch, peerNum, EnvAllowedWorkers, EnvWorkspacePeers)
		}
	}
	f.workspacePeers = parsed
	f.failRevokedComputeRPCsLocked()
	f.publishPeerDirSnapshotLocked()
	return nil
}

// handleInboundWorkspaceOp processes v2 Peer Workspace Bus frames strictly
// authorized against NECTERE_COMLINK_WORKSPACE_PEERS (disjoint from allowedParents).
func (f *PeerSessions) handleInboundWorkspaceOp(ctx context.Context, peerNum, callID string, rawFrameLen int, op remoteOpMessage) {
	if rawFrameLen > MaxEventTextBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		log.Printf("[comlinkbridge/federation] rejected oversized workspace op %s (%d bytes > %d) from %.16s",
			op.NectereOp, rawFrameLen, MaxEventTextBytes, peerNum)
		return
	}

	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil || c.callID != callID || c.protoVersion != ComlinkProtoV2 || !c.helloVerified {
		wasV1 := c != nil && c.protoVersion == ComlinkProtoV1
		f.mu.Unlock()
		if wasV1 {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		}
		log.Printf("[comlinkbridge/federation] rejected workspace op %s on unverified/non-v2 circuit %.16s", op.NectereOp, peerNum)
		return
	}
	wsPin, allowed := f.workspacePeers[peerNum]
	if !allowed {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		log.Printf("[comlinkbridge/federation] rejected workspace op %s from non-workspace peer %.16s", op.NectereOp, peerNum)
		return
	}
	if wsPin != "" && c.peerPubID != wsPin {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected workspace op %s from peer %.16s lacking verified Ed25519 key pin", op.NectereOp, peerNum)
		return
	}
	if op.MsgID == "" || f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	hooks := f.hooks
	client := f.client
	f.mu.Unlock()

	switch op.NectereOp {
	case OpWorkspaceAnnounce:
		if len(op.WorkspaceAnnounceRaw) > 0 {
			var ann swarm.RemoteWorkspaceAnnounce
			if err := json.Unmarshal(op.WorkspaceAnnounceRaw, &ann); err == nil {
				ann = FilterWorkspaceAnnounceByPrefixes(ann, cachedWorkspacePrefixes())
				if digests := ComputeWorkspaceDigest(ann); len(digests) > 0 {
					f.mu.lockInternal()
					if f.lastPeerWSDigest == nil {
						f.lastPeerWSDigest = make(map[string]map[string]string)
					}
					if f.lastPeerWSDigest[peerNum] == nil {
						f.lastPeerWSDigest[peerNum] = make(map[string]string)
					}
					for fp, d := range digests {
						f.lastPeerWSDigest[peerNum][fp] = d
					}
					f.mu.unlockInternal()
				}
				if hooks.OnWorkspaceAnnounce != nil {
					_ = hooks.OnWorkspaceAnnounce(ctx, meta, ann)
				}
			} else {
				log.Printf("[comlinkbridge/federation] malformed workspace_announce from %.16s: %v", peerNum, err)
			}
		}
		if op.RequestFullSync && hooks.OnWorkspacePeerOnline != nil {
			hooks.OnWorkspacePeerOnline(ctx, peerNum, meta.PeerPubID)
		}

	case OpWorkspaceDigest:
		if len(op.WorkspaceDigests) == 0 || client == nil {
			return
		}
		f.mu.Lock()
		known := f.lastPeerWSDigest[peerNum]
		// Echo only the sender's mismatched entries. A legacy responder
		// ignores the selector and still returns its full allowed snapshot.
		var missing map[string]string
		full := false
		for rawFP, rawWant := range op.WorkspaceDigests {
			fp, want := strings.TrimSpace(rawFP), strings.TrimSpace(rawWant)
			if fp == "" {
				full = true
				missing = nil
				break
			}
			if want == "" || known[fp] != want {
				if missing == nil {
					missing = make(map[string]string)
				}
				missing[fp] = want
			}
		}
		f.mu.Unlock()
		if full || len(missing) != 0 {
			reqMsg := remoteOpMessage{
				NectereOp:         OpWorkspaceDigestReq,
				ProtoVersion:      ComlinkProtoV2,
				MsgID:             newMsgID(),
				WorkspacePrefixes: cachedWorkspacePrefixes(),
				WorkspaceDigests:  missing,
			}
			raw, err := json.Marshal(reqMsg)
			if err == nil && len(raw) > FrameChunkTriggerBytes {
				reqMsg.WorkspaceDigests = nil
				raw, err = json.Marshal(reqMsg)
			}
			if err == nil && len(raw) <= MaxEventTextBytes {
				_ = f.sendWorkspaceOrderedFrame(ctx, client, callID, string(raw))
			}
		}

	case OpWorkspaceDigestReq:
		f.mu.Lock()
		emptyCache := len(f.localWSAnnounces) == 0
		var cached []swarm.RemoteWorkspaceAnnounce
		if len(op.WorkspaceDigests) == 0 {
			for _, ann := range f.localWSAnnounces {
				cached = append(cached, cloneWorkspaceAnnounce(ann))
			}
		} else {
			for fp := range op.WorkspaceDigests {
				if ann, ok := f.localWSAnnounces[fp]; ok {
					cached = append(cached, cloneWorkspaceAnnounce(ann))
				}
			}
		}
		f.mu.Unlock()
		if emptyCache {
			if hooks.OnWorkspacePeerOnline != nil {
				hooks.OnWorkspacePeerOnline(ctx, peerNum, meta.PeerPubID)
			}
			return
		}
		sort.Slice(cached, func(i, j int) bool {
			return cached[i].RepoFingerprint < cached[j].RepoFingerprint
		})
		for _, ann := range cached {
			updateLocalCache := true
			if len(op.WorkspacePrefixes) > 0 {
				ann = FilterWorkspaceAnnounceByPrefixes(ann, op.WorkspacePrefixes)
				updateLocalCache = false
			}
			_, _ = f.sendWorkspaceAnnounceToPeer(ctx, peerNum, ann, updateLocalCache)
		}

	case OpWorkspaceLeaseDelta:
		var delta swarm.RemoteWorkspaceLeaseDelta
		if err := json.Unmarshal(op.WorkspaceLeaseDeltaRaw, &delta); err != nil {
			log.Printf("[comlinkbridge/federation] malformed workspace_lease_delta from %.16s: %v", peerNum, err)
			return
		}
		if hooks.OnWorkspaceLeaseDelta != nil {
			if hooks.OnWorkspaceLeaseDelta(ctx, meta, delta) && client != nil {
				f.sendWorkspaceFullSyncRequest(ctx, client, callID)
			}
		}

	case OpWorkspaceMessage, OpWorkspaceBlackboard:
		var ev swarm.WorkspaceEvent
		if err := json.Unmarshal(op.WorkspaceEventRaw, &ev); err != nil {
			log.Printf("[comlinkbridge/federation] malformed %s from %.16s: %v", op.NectereOp, peerNum, err)
			return
		}
		if meta.PeerPub == nil || meta.PeerPubID == "" || len(ev.OriginSig) == 0 || strings.TrimSpace(ev.RepoFingerprint) == "" {
			log.Printf("[comlinkbridge/federation] rejected unsigned or incomplete %s from %.16s", op.NectereOp, peerNum)
			return
		}
		if ev.OriginPubID != meta.PeerPubID {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
			log.Printf("[comlinkbridge/federation] rejected %s from %.16s: origin_pub_id %q != circuit peer %q",
				op.NectereOp, peerNum, ev.OriginPubID, meta.PeerPubID)
			return
		}
		if err := nex.Verify(*meta.PeerPub, workspaceMsgSignDomain, canonicalWorkspaceEventPayload(ev), ev.OriginSig); err != nil {
			log.Printf("[comlinkbridge/federation] rejected %s from %.16s: invalid Ed25519 origin_sig: %v", op.NectereOp, peerNum, err)
			return
		}
		if ev.OriginMsgID != "" && f.isDuplicateMsg(peerNum, "wsev:"+ev.OriginMsgID) {
			return
		}
		ev.WSKey = ""
		if op.NectereOp == OpWorkspaceMessage {
			if hooks.OnWorkspaceMessage != nil {
				if err := hooks.OnWorkspaceMessage(ctx, meta, ev); err != nil {
					log.Printf("[comlinkbridge/federation] OnWorkspaceMessage(%.16s): %v", peerNum, err)
				}
			}
		} else {
			if hooks.OnWorkspaceBlackboard != nil {
				if err := hooks.OnWorkspaceBlackboard(ctx, meta, ev); err != nil {
					log.Printf("[comlinkbridge/federation] OnWorkspaceBlackboard(%.16s): %v", peerNum, err)
				}
			}
		}
	}
}

func (f *PeerSessions) sendWorkspaceFullSyncRequest(ctx context.Context, client Carrier, callID string) {
	if client == nil || callID == "" {
		return
	}
	msg := remoteOpMessage{
		NectereOp:       OpWorkspaceAnnounce,
		ProtoVersion:    ComlinkProtoV2,
		MsgID:           newMsgID(),
		RequestFullSync: true,
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return
	}
	_ = f.sendWorkspaceOrderedFrame(ctx, client, callID, string(raw))
}

func (f *PeerSessions) sendWorkspaceOrderedFrame(ctx context.Context, client Carrier, callID, frameJSON string) error {
	if client == nil || callID == "" {
		return errors.New("comlinkbridge: circuit unavailable for workspace frame")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	f.wsSendMu.Lock()
	defer f.wsSendMu.Unlock()
	return f.sendCoordination(ctx, client, callID, []byte(frameJSON))
}

func (f *PeerSessions) signWorkspaceEvent(ev swarm.WorkspaceEvent) (swarm.WorkspaceEvent, error) {
	if len(f.daemonID.Signing) == 0 {
		return swarm.WorkspaceEvent{}, errors.New("comlinkbridge: daemon Ed25519 signing key unavailable")
	}
	out := ev
	out.WSKey = ""
	out.Seq = 0
	out.PrevSHA256 = ""
	out.EntrySHA256 = ""
	if out.OriginMsgID == "" {
		out.OriginMsgID = newMsgID()
	}
	out.OriginPubID = f.daemonPub.ID()
	if len(out.Paths) == 0 {
		out.Paths = nil
	} else {
		out.Paths = append([]string(nil), out.Paths...)
	}
	out.OriginSig = nex.Sign(f.daemonID, workspaceMsgSignDomain, canonicalWorkspaceEventPayload(out))
	return out, nil
}

func (f *PeerSessions) workspacePeerCircuitLocked(peerNum string) (client Carrier, callID, hostLabel string, explicitHost bool, allowed bool, online bool, pinMismatch bool) {
	wsPin, ok := f.workspacePeers[peerNum]
	if !ok {
		return nil, "", "", false, false, false, false
	}
	c := f.circuits[peerNum]
	if f.closed || f.client == nil || c == nil || c.state != CircuitOnline || c.protoVersion != ComlinkProtoV2 || !c.helloVerified || c.callID == "" {
		return nil, "", "", false, true, false, false
	}
	if wsPin != "" && c.peerPubID != wsPin {
		return nil, "", "", false, true, false, true
	}
	return f.client, c.callID, f.hostLabel, f.explicitHostLabel, true, true, false
}

func (f *PeerSessions) onlineWorkspaceTargetsLocked() (Carrier, []workspaceTarget) {
	if f.closed || f.client == nil || len(f.workspacePeers) == 0 {
		return nil, nil
	}
	var targets []workspaceTarget
	for peerNum, wsPin := range f.workspacePeers {
		c := f.circuits[peerNum]
		if c == nil || c.state != CircuitOnline || c.protoVersion != ComlinkProtoV2 || !c.helloVerified || c.callID == "" {
			continue
		}
		if wsPin != "" && c.peerPubID != wsPin {
			continue
		}
		targets = append(targets, workspaceTarget{peerNum: peerNum, callID: c.callID})
	}
	sort.Slice(targets, func(i, j int) bool { return targets[i].peerNum < targets[j].peerNum })
	return f.client, targets
}

func (f *PeerSessions) resolveWorkspacePeerByPrefixLocked(peerPrefix string) (string, error) {
	pfx := strings.ToLower(strings.TrimSpace(peerPrefix))
	if strings.HasPrefix(pfx, "peer:") {
		parts := strings.SplitN(pfx, ":", 3)
		if len(parts) >= 2 {
			pfx = strings.TrimSpace(parts[1])
		}
	}
	if pfx == "" {
		return "", fmt.Errorf("%w: empty workspace peer prefix", ErrWorkspacePeerNotAllowed)
	}
	if _, exact := f.workspacePeers[pfx]; exact {
		return pfx, nil
	}
	var matches []string
	for peerNum := range f.workspacePeers {
		if strings.HasPrefix(peerNum, pfx) {
			matches = append(matches, peerNum)
		}
	}
	sort.Strings(matches)
	if len(matches) == 0 {
		return "", fmt.Errorf("%w: no workspace peer matching prefix %q", ErrWorkspacePeerNotAllowed, peerPrefix)
	}
	if len(matches) > 1 {
		return "", fmt.Errorf("comlinkbridge: ambiguous workspace peer prefix %q matches %d peers", peerPrefix, len(matches))
	}
	return matches[0], nil
}

// SendWorkspaceAnnounceToPeer transmits a sized workspace_announce frame to a single
// online verified v2 workspace peer on the ordered workspace circuit send path.
func (f *PeerSessions) SendWorkspaceAnnounceToPeer(ctx context.Context, peerNum string, announce swarm.RemoteWorkspaceAnnounce) error {
	_, err := f.sendWorkspaceAnnounceToPeer(ctx, peerNum, announce, true)
	return err
}

func (f *PeerSessions) sendWorkspaceAnnounceToPeer(ctx context.Context, peerNum string, announce swarm.RemoteWorkspaceAnnounce, updateLocalCache bool) (bool, error) {
	if f == nil {
		return false, nil
	}
	f.mu.Lock()
	client, callID, hostLabel, explicitHost, allowed, online, pinMismatch := f.workspacePeerCircuitLocked(peerNum)
	if !allowed {
		f.mu.Unlock()
		return false, fmt.Errorf("%w: peer %.16s", ErrWorkspacePeerNotAllowed, peerNum)
	}
	if pinMismatch {
		f.mu.Unlock()
		return false, fmt.Errorf("%w: peer %.16s", ErrPeerKeyPinMismatch, peerNum)
	}
	if !online {
		f.mu.Unlock()
		return false, nil
	}
	f.mu.Unlock()

	announce = FilterWorkspaceAnnounceByPrefixes(announce, cachedWorkspacePrefixes())
	announce = applyHostLabelToAnnounce(announce, hostLabel, explicitHost)
	raw, err := fitWorkspaceAnnounceFrame(announce, FrameChunkTriggerBytes)
	if err != nil {
		return false, err
	}
	if err := f.sendWorkspaceOrderedFrame(ctx, client, callID, string(raw)); err != nil {
		return false, err
	}
	f.mu.lockInternal()
	f.recordSentWorkspaceAnnounceWithCacheLocked(peerNum, announce, updateLocalCache)
	f.mu.unlockInternal()
	return true, nil
}

// HasOnlineWorkspacePeers reports lock-free whether at least one verified v2
// workspace peer circuit is currently online.
func (f *PeerSessions) HasOnlineWorkspacePeers() bool {
	if f == nil {
		return false
	}
	snap := f.loadPeerDirSnapshot()
	return snap != nil && !snap.closed && snap.onlineWSPeers > 0
}

// BroadcastWorkspaceDigestIfChanged transmits a lightweight workspace_digest frame when
// unchanged (or a full workspace_announce on first send / change) to every online verified
// v2 workspace peer, avoiding redundant full-announce broadcasts on 30s periodic ticks.
func (f *PeerSessions) BroadcastWorkspaceDigestIfChanged(ctx context.Context, announce swarm.RemoteWorkspaceAnnounce) error {
	return f.BroadcastWorkspaceDigestsIfChanged(ctx, []swarm.RemoteWorkspaceAnnounce{announce})
}

// BroadcastWorkspaceAnnounce implements swarm.WorkspaceMeshDispatcher, sending a sized
// workspace_announce frame to all online verified v2 peers in NECTERE_COMLINK_WORKSPACE_PEERS.
func (f *PeerSessions) BroadcastWorkspaceAnnounce(ctx context.Context, announce swarm.RemoteWorkspaceAnnounce) error {
	if f == nil || !f.HasOnlineWorkspacePeers() {
		return nil
	}
	f.mu.lockInternal()
	client, targets := f.onlineWorkspaceTargetsLocked()
	hostLabel := f.hostLabel
	explicitHost := f.explicitHostLabel
	f.mu.unlockInternal()
	if client == nil || len(targets) == 0 {
		return nil
	}
	announce = FilterWorkspaceAnnounceByPrefixes(announce, cachedWorkspacePrefixes())
	announce = applyHostLabelToAnnounce(announce, hostLabel, explicitHost)
	raw, err := fitWorkspaceAnnounceFrame(announce, FrameChunkTriggerBytes)
	if err != nil {
		return err
	}
	frameText := string(raw)
	var firstErr error
	for _, t := range targets {
		if err := f.sendWorkspaceOrderedFrame(ctx, client, t.callID, frameText); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		f.mu.lockInternal()
		f.recordSentWorkspaceAnnounceLocked(t.peerNum, announce)
		f.mu.unlockInternal()
	}
	return firstErr
}

// BroadcastWorkspaceLeaseDelta implements swarm.WorkspaceMeshDispatcher, sending a sized
// incremental lease delta on the same ordered circuit send path as workspace_announce.
func (f *PeerSessions) BroadcastWorkspaceLeaseDelta(ctx context.Context, delta swarm.RemoteWorkspaceLeaseDelta) error {
	if f == nil || !f.HasOnlineWorkspacePeers() {
		return nil
	}
	f.mu.lockInternal()
	client, targets := f.onlineWorkspaceTargetsLocked()
	hostLabel := f.hostLabel
	explicitHost := f.explicitHostLabel
	f.mu.unlockInternal()
	if client == nil || len(targets) == 0 {
		return nil
	}
	if hostLabel != "" && (explicitHost || strings.TrimSpace(delta.HostLabel) == "") {
		delta.HostLabel = hostLabel
	}
	raw, err := fitWorkspaceLeaseDeltaFrame(delta, FrameChunkTriggerBytes)
	if err != nil {
		return err
	}
	frameText := string(raw)
	var firstErr error
	for _, t := range targets {
		if err := f.sendWorkspaceOrderedFrame(ctx, client, t.callID, frameText); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// SendWorkspaceMessage implements swarm.WorkspaceMeshDispatcher, resolving peerPrefix
// strictly within NECTERE_COMLINK_WORKSPACE_PEERS and signing ev with this daemon's Ed25519 key.
func (f *PeerSessions) SendWorkspaceMessage(ctx context.Context, peerPrefix string, ev swarm.WorkspaceEvent) error {
	if f == nil {
		return errors.New("comlinkbridge: federation bridge unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	f.mu.Lock()
	peerNum, err := f.resolveWorkspacePeerByPrefixLocked(peerPrefix)
	if err != nil {
		f.mu.Unlock()
		return err
	}
	c := f.circuits[peerNum]
	if c == nil || c.state == CircuitClosed {
		f.mu.Unlock()
		return fmt.Errorf("comlinkbridge: no active circuit for workspace peer %.16s", peerNum)
	}
	if c.protoVersion == ComlinkProtoV1 {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		return ErrRemoteParentUnsupported
	}
	callID := c.callID
	canSendNow := c.state == CircuitOnline && c.protoVersion == ComlinkProtoV2 && c.helloVerified && callID != ""
	// Older peers verify the original payload shape. Without a negotiated
	// capability, omit the optional field before signing and keep legacy delivery.
	if !capabilitySliceContains(c.peerCapabilities, ComlinkCapWorkspaceWake) {
		ev.Wake = nil
	}
	f.mu.Unlock()

	signed, err := f.signWorkspaceEvent(ev)
	if err != nil {
		return err
	}
	evRaw, err := json.Marshal(signed)
	if err != nil {
		return err
	}
	op := remoteOpMessage{
		NectereOp:         OpWorkspaceMessage,
		ProtoVersion:      ComlinkProtoV2,
		MsgID:             newMsgID(),
		WorkspaceEventRaw: evRaw,
	}
	raw, err := json.Marshal(op)
	if err != nil {
		return err
	}
	if len(raw) > MaxEventTextBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return fmt.Errorf("%w: workspace_message size %d > %d", ErrFrameTooLarge, len(raw), MaxEventTextBytes)
	}

	if !canSendNow {
		return f.enqueueOutboundItem(peerNum, queuedOutbound{
			MsgID:     op.MsgID,
			Op:        op.NectereOp,
			FrameJSON: string(raw),
		})
	}
	return f.sendFrameOrQueue(ctx, peerNum, callID, op, raw)
}

// BroadcastWorkspaceBlackboard implements swarm.WorkspaceMeshDispatcher, signing ev with
// this daemon's Ed25519 key and transmitting to all configured NECTERE_COMLINK_WORKSPACE_PEERS.
func (f *PeerSessions) BroadcastWorkspaceBlackboard(ctx context.Context, ev swarm.WorkspaceEvent) error {
	if f == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	signed, err := f.signWorkspaceEvent(ev)
	if err != nil {
		return err
	}
	evRaw, err := json.Marshal(signed)
	if err != nil {
		return err
	}
	type bbPeer struct {
		peerNum    string
		callID     string
		canSendNow bool
	}
	f.mu.Lock()
	var peers []bbPeer
	for peerNum := range f.workspacePeers {
		c := f.circuits[peerNum]
		if c == nil || c.state == CircuitClosed || c.protoVersion == ComlinkProtoV1 {
			continue
		}
		peers = append(peers, bbPeer{
			peerNum:    peerNum,
			callID:     c.callID,
			canSendNow: c.state == CircuitOnline && c.protoVersion == ComlinkProtoV2 && c.helloVerified && c.callID != "",
		})
	}
	f.mu.Unlock()
	if len(peers) == 0 {
		return nil
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i].peerNum < peers[j].peerNum })

	var firstErr error
	for _, p := range peers {
		op := remoteOpMessage{
			NectereOp:         OpWorkspaceBlackboard,
			ProtoVersion:      ComlinkProtoV2,
			MsgID:             newMsgID(),
			WorkspaceEventRaw: evRaw,
		}
		raw, mErr := json.Marshal(op)
		if mErr != nil {
			if firstErr == nil {
				firstErr = mErr
			}
			continue
		}
		if len(raw) > MaxEventTextBytes {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
			return fmt.Errorf("%w: workspace_blackboard size %d > %d", ErrFrameTooLarge, len(raw), MaxEventTextBytes)
		}
		var sendErr error
		if !p.canSendNow {
			sendErr = f.enqueueOutboundItem(p.peerNum, queuedOutbound{
				MsgID:     op.MsgID,
				Op:        op.NectereOp,
				FrameJSON: string(raw),
			})
		} else {
			sendErr = f.sendFrameOrQueue(ctx, p.peerNum, p.callID, op, raw)
		}
		if sendErr != nil && firstErr == nil {
			firstErr = sendErr
		}
	}
	return firstErr
}

// RefreshWorkspaceAnnounces triggers a periodic workspace digest refresh across
// all online verified v2 workspace peers (no-op when no workspace peers are online).
func (f *PeerSessions) RefreshWorkspaceAnnounces(ctx context.Context) {
	if f == nil || !f.HasOnlineWorkspacePeers() {
		return
	}
	f.mu.lockInternal()
	_, targets := f.onlineWorkspaceTargetsLocked()
	onOnline := f.hooks.OnWorkspacePeerOnline
	f.mu.unlockInternal()
	if len(targets) == 0 || onOnline == nil {
		return
	}
	onOnline(ctx, "", "digest")
}
