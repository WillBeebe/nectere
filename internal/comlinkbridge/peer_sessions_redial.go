package comlinkbridge

import (
	"context"
	"encoding/json"
	"log"
	"sort"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

// shouldKeepOutboundOnGlareLocked reports whether an active outbound circuit to peerNum
// wins simultaneous-dial glare over inboundCallID (deterministic tie-break: selfNumber < peerNum).
func (f *PeerSessions) shouldKeepOutboundOnGlareLocked(existing *hostCircuit, peerNum, inboundCallID string) bool {
	return existing != nil &&
		!existing.inbound &&
		existing.callID != "" &&
		existing.callID != inboundCallID &&
		(existing.state == CircuitDialing || existing.state == CircuitHandshaking || existing.state == CircuitOnline) &&
		f.selfNumber != "" &&
		f.selfNumber < peerNum
}

// canAcceptInboundBulkLaneLocked reports whether an inbound ring from an already
// online, Ed25519-verified v2 peer should be bound as the secondary DualLane bulk
// lane without disturbing the primary control circuit.
func (f *PeerSessions) canAcceptInboundBulkLaneLocked(c *hostCircuit, inboundCallID string) bool {
	if !(f.isDualLaneEnabledLocked() &&
		c != nil &&
		!c.dataChannelV2 &&
		c.state == CircuitOnline &&
		c.protoVersion == ComlinkProtoV2 &&
		c.helloVerified &&
		c.callID != "" &&
		c.callID != inboundCallID) {
		return false
	}
	if c.bulkCallID != "" && c.bulkCallID != inboundCallID && capabilitySliceContains(c.peerCapabilities, ComlinkCapDataLanes) {
		if c.bulkInbound || c.bulkConfirmed || f.desiredDataLaneCountLocked() > 0 {
			return false
		}
	}
	return true
}

// shouldKeepOutboundBulkOnGlareLocked resolves simultaneous DualLane bulk dials:
// lower selfNumber keeps its outbound bulk lane and rejects the duplicate inbound bulk ring.
func (f *PeerSessions) shouldKeepOutboundBulkOnGlareLocked(c *hostCircuit, peerNum, inboundCallID string) bool {
	return c != nil &&
		(c.bulkDialing || (c.bulkCallID != "" && !c.bulkInbound && c.bulkCallID != inboundCallID)) &&
		f.selfNumber != "" &&
		f.selfNumber < peerNum
}

func (f *PeerSessions) startHelloTimerLocked(c *hostCircuit, expectedCallID string) {
	peerNum := c.peerNumber
	timeout := f.helloTimeout
	c.helloTimer = time.AfterFunc(timeout, func() {
		f.onHelloTimeout(peerNum, expectedCallID)
	})
}

func (f *PeerSessions) onHelloTimeout(peerNum, expectedCallID string) {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return
	}
	c := f.circuits[peerNum]
	if c == nil || c.callID != expectedCallID || c.protoVersion != 0 || !c.answered {
		f.mu.Unlock()
		return
	}
	client := f.client

	// On inbound circuits, refuse v1 fallback if peer is not in allowedParents
	// (workspace-only peers strictly require v2) OR has an Ed25519 key pin in either allowlist
	// (legacy v1 cannot prove Ed25519 ownership).
	if c.inbound {
		pin, allowed := f.allowedParents[peerNum]
		wkPin := f.allowedWorkers[peerNum]
		wsPin := f.workspacePeers[peerNum]
		if !allowed || pin != "" || wsPin != "" || wkPin != "" {
			if c.bulkCallID != "" {
				delete(f.callToPeer, c.bulkCallID)
				c.bulkCallID = ""
				c.bulkInbound = false
				c.bulkConfirmed = false
			}
			_ = f.clearAllDataLanesLocked(c)
			delete(f.callToPeer, expectedCallID)
			c.callID = ""
			c.answered = false
			resetHandshakeStateLocked(c)
			if len(c.streams) > 0 || len(c.queuedOutbound) > 0 {
				c.state = CircuitReconnecting
				if c.disconnectedAt.IsZero() {
					c.disconnectedAt = time.Now().UTC()
				}
				c.lastDropReason = disconnectReasonHelloTimeout
				if (wsPin != "" || wkPin != "" || f.isWorkspacePeerLocked(peerNum) || f.hasAllowedWorkerLocked(peerNum)) && !f.closed && !c.redialing {
					f.startRedialLocked(c)
				}
			} else {
				c.state = CircuitClosed
				delete(f.circuits, peerNum)
			}
			f.failPendingComputeRPCsLocked(peerNum, expectedCallID, ErrComputeCircuitClosed)
			f.failPendingArtifactRangeRPCsLocked(peerNum, expectedCallID, ErrArtifactRangeCircuitClosed)
			snap, seq := f.buildPersistSnapshotLocked()
			f.mu.Unlock()
			if !allowed {
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
			} else {
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
			}
			telemetry.Default().Comlink.ObserveDisconnect(disconnectReasonHelloTimeout)
			f.persistSnapshot(snap, seq)
			log.Printf("[comlinkbridge/federation] rejected v1 fallback for inbound peer %.16s (allowed=%v pinned=%v)", peerNum, allowed, pin != "" || wsPin != "")
			if client != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = client.Hangup(ctx, expectedCallID)
				cancel()
			}
			return
		}
	}

	if c.bulkCallID != "" {
		delete(f.callToPeer, c.bulkCallID)
		c.bulkCallID = ""
		c.bulkInbound = false
		c.bulkAnswered = false
		c.bulkConfirmed = false
		closeBulkAnswerChLocked(c)
	}
	_ = f.clearAllDataLanesLocked(c)
	c.dataChannelV2 = false
	c.protoVersion = ComlinkProtoV1
	c.state = CircuitOnline
	c.disconnectedAt = time.Time{}
	c.helloTimer = nil

	// If >1 streams registered optimistically during the 2s handshake window, keep ONLY the
	// earliest stream by RegisteredAt, evict all others (refusing v1 multiplexing per Plan L727),
	// drop their queued frames & active dispatches, and notify hooks.OnLeaseExpired.
	evictedStreams := make(map[streamKey]struct{})
	var expiredLeases []RemoteDispatchRecord
	if len(c.streams) > 1 {
		ordered := make([]*virtualStream, 0, len(c.streams))
		for _, st := range c.streams {
			ordered = append(ordered, st)
		}
		sort.Slice(ordered, func(i, j int) bool {
			if !ordered[i].RegisteredAt.Equal(ordered[j].RegisteredAt) {
				return ordered[i].RegisteredAt.Before(ordered[j].RegisteredAt)
			}
			if ordered[i].SwarmID != ordered[j].SwarmID {
				return ordered[i].SwarmID < ordered[j].SwarmID
			}
			return ordered[i].MemberName < ordered[j].MemberName
		})
		for _, st := range ordered[1:] {
			ek := streamKey{SwarmID: st.SwarmID, MemberName: st.MemberName}
			evictedStreams[ek] = struct{}{}
			delete(c.streams, ek)
			if authSet := f.authorizedStreams[peerNum]; authSet != nil {
				delete(authSet, ek)
			}
			delete(f.memberToPeer, memberKey(ek.SwarmID, ek.MemberName))
			log.Printf("[comlinkbridge/federation] %v: evicted extra stream (%s, %s) on v1 fallback peer %.16s",
				ErrV1MultiplexUnsupported, ek.SwarmID, ek.MemberName, peerNum)
		}
		expiredLeases = append(expiredLeases, f.operations.removeStreamDispatches(peerNum, evictedStreams)...)
	}

	var flushNow []queuedOutbound
	for _, q := range c.queuedOutbound {
		// Drop v2-only ops and frames targeting evicted streams on v1 circuits.
		switch q.Op {
		case OpChildSwarmDispatch, OpChildSwarmPrune, OpChildRollupReturn, OpBlackboardPromote,
			OpTaskProgress, OpMidTaskTaper, OpMidTaskTaperAck,
			OpWorkspaceAnnounce, OpWorkspaceLeaseDelta, OpWorkspaceMessage, OpWorkspaceBlackboard,
			OpWorkspaceDigest, OpWorkspaceDigestReq,
			OpHistoryPush, OpHistorySyncReq, OpHistorySyncResp, OpHistorySnapshotReq, OpHistorySnapshotResp:
			continue
		}
		if len(evictedStreams) > 0 && (q.SwarmID != "" || q.MemberName != "") {
			if _, dropped := evictedStreams[streamKey{SwarmID: q.SwarmID, MemberName: normalizeMember(q.MemberName)}]; dropped {
				continue
			}
		}
		flushNow = append(flushNow, q)
	}
	c.queuedOutbound = nil
	onLeaseExpired := f.hooks.OnLeaseExpired
	snap, seq := f.buildPersistSnapshotLocked()
	evictedCount := len(evictedStreams)
	f.mu.Unlock()

	for i := 0; i < evictedCount; i++ {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrV1MultiplexUnsupported)
	}
	if client != nil && client.SupportsBinaryDataChannel() {
		client.EnableBinaryDataChannel(expectedCallID, false)
	}
	f.persistSnapshot(snap, seq)
	log.Printf("[comlinkbridge/federation] host_hello timeout (%s) for peer %.16s; pinned protoVersion=1 (no multiplexing)", f.helloTimeout, peerNum)
	for _, rec := range expiredLeases {
		if onLeaseExpired != nil {
			onLeaseExpired(rec)
		}
	}
	if client != nil && len(flushNow) > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		f.flushQueuedItems(ctx, client, peerNum, expectedCallID, flushNow)
		cancel()
	}
}

func (f *PeerSessions) snapshotLocalCapacityOutsideLock() HostCapacity {
	if f == nil {
		return HostCapacity{}
	}
	snap := f.loadPeerDirSnapshot()
	if snap == nil {
		return HostCapacity{}
	}
	capInfo := buildLocalCapacitySnapshot(snap.localCapFn, snap.hostLabel, snap.dualLane)
	capInfo.Capabilities = f.carrierCapabilities(capInfo.Capabilities)
	return capInfo
}

func (f *PeerSessions) buildSignedHelloLocked(peerNum, nonce, echoNonce string) []byte {
	return f.buildSignedHelloWithCapLocked(peerNum, nonce, echoNonce, f.localCapacityLocked())
}

func (f *PeerSessions) buildSignedHelloWithCapLocked(peerNum, nonce, echoNonce string, baseCap HostCapacity) []byte {
	capInfo := cloneHostCapacity(baseCap)
	capInfo.ComputeQuote = nil
	_, acceptsSelf := f.allowedParents[peerNum]
	capInfo.AcceptsSelf = acceptsSelf
	capInfo = f.capacityForPeerLocked(peerNum, capInfo)
	acceptsSelf = capInfo.AcceptsSelf
	signPayload := signedHelloPayload{
		SenderNumber: f.selfNumber,
		PeerNumber:   peerNum,
		Nonce:        nonce,
		EchoNonce:    echoNonce,
		ProtoVersion: ComlinkProtoV2,
	}
	var sig []byte
	if len(f.daemonID.Signing) > 0 {
		sig = nex.Sign(f.daemonID, helloSignDomain, signPayload)
	}
	capInfo.Capabilities = f.carrierCapabilities(capInfo.Capabilities)
	pubCopy := f.daemonPub
	msg := remoteOpMessage{
		NectereOp:         OpHostHello,
		ProtoVersion:      ComlinkProtoV2,
		MsgID:             newMsgID(),
		DaemonPub:         &pubCopy,
		HelloNonce:        nonce,
		EchoNonce:         echoNonce,
		HelloSig:          sig,
		TargetNumber:      peerNum,
		Capacity:          &capInfo,
		NexumVersion:      NexumProtocolVersion,
		AgreementProtocol: ComlinkAgreementV3,
		Capabilities:      f.carrierCapabilities(DefaultFederationCapabilities()),
		DualLane:          f.isDualLaneEnabledLocked(),
		AcceptsSelf:       &acceptsSelf,
	}
	raw, _ := json.Marshal(msg)
	return raw
}

// MarkAllReconnecting transitions all active circuits to CircuitReconnecting on
// handset disconnect instead of wiping persisted circuit metadata.
func (f *PeerSessions) MarkAllReconnecting() {
	if f == nil {
		return
	}
	var offlineWSPeers []string
	var onWSOffline func(string)
	f.mu.Lock()
	f.callToPeer = make(map[string]string)
	onWSOffline = f.hooks.OnWorkspacePeerOffline
	for peerNum, c := range f.circuits {
		if c.state == CircuitClosed {
			continue
		}
		if f.isWorkspacePeerLocked(peerNum) {
			offlineWSPeers = append(offlineWSPeers, peerNum)
		}
		if c.helloTimer != nil {
			c.helloTimer.Stop()
			c.helloTimer = nil
		}
		stopRedialLocked(c)
		c.callID = ""
		c.bulkCallID = ""
		c.bulkInbound = false
		c.bulkConfirmed = false
		_ = f.clearAllDataLanesLocked(c)
		resetHandshakeStateLocked(c)
		f.invalidateSyncedCommitsForPeer(peerNum)
		c.state = CircuitReconnecting
		if c.disconnectedAt.IsZero() {
			c.disconnectedAt = time.Now().UTC()
		}
		c.lastDropReason = disconnectReasonDisconnected
	}
	f.failPendingComputeRPCsLocked("", "", ErrComputeCircuitClosed)
	f.failPendingArtifactRangeRPCsLocked("", "", ErrArtifactRangeCircuitClosed)
	f.failPendingMidTaskTapers("", "circuit_closed")
	f.publishPeerDirSnapshotLocked()
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	if onWSOffline != nil {
		for _, p := range offlineWSPeers {
			onWSOffline(p)
		}
	}
	if f.reassembler != nil {
		f.reassembler.MarkAllResumed()
	}
	f.outboundTransfers.MarkAllResumed()
	f.persistSnapshot(snap, seq)
}

func stopRedialLocked(c *hostCircuit) {
	if c.redialCancel != nil {
		c.redialCancel()
		c.redialCancel = nil
	}
	c.redialWake = nil
	c.redialing = false
}

func stopAndDrainTimer(t *time.Timer) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
}

func (f *PeerSessions) clearRedialIfOwner(peerNum string, wakeCh chan struct{}) {
	f.mu.Lock()
	if cur := f.circuits[peerNum]; cur != nil && cur.redialWake == wakeCh {
		cur.redialing = false
		cur.redialCancel = nil
		cur.redialWake = nil
	}
	f.mu.Unlock()
}

func (f *PeerSessions) ensureConfiguredRedialCircuitsLocked() {
	now := time.Now().UTC()
	for _, peerMap := range []map[string]string{f.workspacePeers, f.allowedWorkers, f.explicitHistoryPeers()} {
		for peerNum := range peerMap {
			if peerNum == "" || (f.selfNumber != "" && peerNum == f.selfNumber) {
				continue
			}
			if _, exists := f.circuits[peerNum]; !exists {
				f.circuits[peerNum] = &hostCircuit{
					peerNumber:     peerNum,
					peerSpec:       peerNum,
					state:          CircuitReconnecting,
					streams:        make(map[streamKey]*virtualStream),
					lastActivity:   now,
					disconnectedAt: now,
					lastDropReason: redialReasonRestored,
				}
			}
		}
	}
}

// TriggerRedialAll launches exponential-backoff redial loops for every outbound
// circuit currently in CircuitReconnecting state (e.g. after daemon restart or client swap)
// and auto-dials all configured NECTERE_COMLINK_WORKSPACE_PEERS.
func (f *PeerSessions) TriggerRedialAll() {
	if f == nil {
		return
	}
	f.mu.Lock()
	if f.closed || f.client == nil {
		f.mu.Unlock()
		return
	}
	f.ensureConfiguredRedialCircuitsLocked()
	for peerNum, c := range f.circuits {
		if c != nil && c.state == CircuitReconnecting && (!c.inbound || f.isWorkspacePeerLocked(peerNum) || f.hasAllowedWorkerLocked(peerNum) || f.isExplicitHistoryPeer(peerNum)) && !c.redialing {
			f.startRedialLocked(c)
		}
	}
	f.mu.Unlock()
}

// WakeRedialAll immediately wakes every eligible reconnecting circuit without
// canceling or respawning an active redial goroutine. Already-redialing circuits
// receive a non-blocking wake signal that resets backoff to baseDelay; idle
// reconnecting circuits start with the initial backoff sleep skipped once.
func (f *PeerSessions) WakeRedialAll() {
	if f == nil {
		return
	}
	f.mu.Lock()
	if f.closed || f.client == nil {
		f.mu.Unlock()
		return
	}
	f.ensureConfiguredRedialCircuitsLocked()
	for peerNum, c := range f.circuits {
		if c == nil || c.state != CircuitReconnecting || (c.inbound && !f.isWorkspacePeerLocked(peerNum) && !f.hasAllowedWorkerLocked(peerNum) && !f.isExplicitHistoryPeer(peerNum)) {
			continue
		}
		if c.redialing {
			if c.redialWake != nil {
				select {
				case c.redialWake <- struct{}{}:
				default:
				}
			}
			continue
		}
		f.startRedialLocked(c, true)
	}
	f.mu.Unlock()
}

// startRedialLocked starts a redial loop for c while f.mu is held. Optional
// skipInitial=true skips the initial sleep once (variadic to preserve existing
// single-argument callers).
func (f *PeerSessions) startRedialLocked(c *hostCircuit, skipInitial ...bool) {
	if f.closed {
		return
	}
	if c.redialCancel != nil {
		c.redialCancel()
	}
	rCtx, cancel := context.WithCancel(context.Background())
	wakeCh := make(chan struct{}, 1) // never closed; uniquely identifies this attempt
	c.redialCancel = cancel
	c.redialWake = wakeCh
	c.redialing = true
	skipOnce := len(skipInitial) > 0 && skipInitial[0]
	peerNum := c.peerNumber
	dropReason := normalizeRedialReason(c.lastDropReason)
	baseDelay := f.redialBaseDelay
	maxDelay := f.redialMaxDelay
	// Both compute endpoints redial a lost circuit. Give the peer that
	// wins the existing simultaneous-dial tie-break the first attempt.
	// Otherwise both handsets can answer before either outbound call is
	// recorded, leaving the peers on different control calls.
	if f.isComputePeerLocked(peerNum) && f.selfNumber > peerNum && baseDelay <= maxDelay/2 {
		baseDelay *= 2
	}

	f.redialWG.Add(1)
	go func() {
		defer f.redialWG.Done()
		defer cancel()
		delay := baseDelay
		for {
			if skipOnce {
				skipOnce = false
				if rCtx.Err() != nil {
					f.clearRedialIfOwner(peerNum, wakeCh)
					return
				}
			} else {
				wait := JitterDurationCapped(delay, maxDelay)
				timer := time.NewTimer(wait)
				select {
				case <-rCtx.Done():
					stopAndDrainTimer(timer)
					f.clearRedialIfOwner(peerNum, wakeCh)
					return
				case <-wakeCh:
					stopAndDrainTimer(timer)
					delay = baseDelay
				case <-timer.C:
				}
			}

			f.mu.Lock()
			cur := f.circuits[peerNum]
			client := f.client
			if f.closed || cur == nil || cur.state != CircuitReconnecting || cur.redialWake != wakeCh || rCtx.Err() != nil {
				if cur != nil && cur.redialWake == wakeCh {
					cur.redialing = false
					cur.redialCancel = nil
					cur.redialWake = nil
				}
				f.mu.Unlock()
				return
			}
			select {
			case <-wakeCh:
				delay = baseDelay
			default:
			}
			f.mu.Unlock()

			attemptStart := time.Now()
			telemetry.Default().Comlink.ObserveRedial("")
			if client != nil {
				dialCtx, dCancel := context.WithTimeout(rCtx, 10*time.Second)
				online, wErr := client.Whois(dialCtx, peerNum)
				if wErr == nil && online {
					newCallID, dErr := client.Dial(dialCtx, peerNum)
					dCancel()
					if dErr == nil && newCallID != "" {
						f.mu.Lock()
						if cur := f.circuits[peerNum]; cur != nil && !f.closed && cur.redialWake == wakeCh && cur.state == CircuitReconnecting && rCtx.Err() == nil {
							resetHandshakeStateLocked(cur)
							cur.inbound = false
							cur.callID = newCallID
							cur.state = CircuitDialing
							cur.lastActivity = time.Now().UTC()
							cur.lastDropReason = ""
							cur.redialing = false
							cur.redialCancel = nil
							cur.redialWake = nil
							f.callToPeer[newCallID] = peerNum
							snap, seq := f.buildPersistSnapshotLocked()
							f.mu.Unlock()
							f.persistSnapshot(snap, seq)
							emitCircuitRedial("ok", dropReason, time.Since(attemptStart))
							return
						} else if cur != nil && !f.closed && cur.state != CircuitClosed && cur.callID == newCallID {
							// Early "answer" notification already adopted newCallID while Dial was in flight.
							cur.lastDropReason = ""
							if cur.redialWake == wakeCh {
								cur.redialing = false
								cur.redialCancel = nil
								cur.redialWake = nil
							}
							f.mu.Unlock()
							emitCircuitRedial("ok", dropReason, time.Since(attemptStart))
							return
						} else if cur != nil && cur.redialWake == wakeCh {
							cur.redialing = false
							cur.redialCancel = nil
							cur.redialWake = nil
						}
						f.mu.Unlock()
						huCtx, huCancel := context.WithTimeout(context.Background(), 5*time.Second)
						_ = client.Hangup(huCtx, newCallID)
						huCancel()
						emitCircuitRedial("ok", dropReason, time.Since(attemptStart))
						return
					}
					outcome := "dial_error"
					if rCtx.Err() != nil {
						outcome = "canceled"
					}
					emitCircuitRedial(outcome, dropReason, time.Since(attemptStart))
				} else {
					dCancel()
					outcome := "offline"
					if wErr != nil {
						outcome = "whois_error"
						if rCtx.Err() != nil {
							outcome = "canceled"
						}
					}
					emitCircuitRedial(outcome, dropReason, time.Since(attemptStart))
				}
			} else {
				emitCircuitRedial("no_client", dropReason, time.Since(attemptStart))
			}

			if rCtx.Err() != nil {
				f.clearRedialIfOwner(peerNum, wakeCh)
				return
			}
			delay *= 2
			if maxDelay > 0 && delay > maxDelay {
				delay = maxDelay
			}
		}
	}()
}
