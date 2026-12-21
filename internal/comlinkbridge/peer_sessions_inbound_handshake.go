package comlinkbridge

import (
	"context"
	"encoding/json"
	"log"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (f *PeerSessions) handleHostHello(ctx context.Context, peerNum, callID, evFrom string, op remoteOpMessage) {
	if (op.ProtoVersion != ComlinkProtoV2 && op.ProtoVersion != ComlinkProtoV3) || op.DaemonPub == nil || op.DaemonPub.Validate() != nil || len(op.HelloNonce) < 16 {
		log.Printf("[comlinkbridge/federation] rejected malformed host_hello from %.16s", peerNum)
		return
	}
	pubID := op.DaemonPub.ID()

	// Verify signed nonce challenge binding peerNumber to peer's Ed25519 DaemonPub.
	// Accept either explicit sender binding or self-matching TargetNumber.
	opPin, hasOpAllow := f.operatorAllowEntry(peerNum)
	histPin, hasHistAllow := f.explicitHistoryAllowEntry(peerNum)
	f.mu.Lock()
	selfNum := f.selfNumber
	c := f.circuits[peerNum]
	if c == nil || c.callID != callID {
		f.mu.Unlock()
		return
	}
	pin, hasAllowEntry := f.allowedParents[peerNum]
	wkPin, hasWorkerAllow := f.allowedWorkers[peerNum]
	wsPin, hasWSAllow := f.workspacePeers[peerNum]
	isInbound := c.inbound
	hadPeerDCV2Cap := capabilitySliceContains(c.peerCapabilities, ComlinkCapDataChannelV2)
	client := f.client
	f.mu.Unlock()

	if isInbound && !hasAllowEntry && !hasWorkerAllow && !hasWSAllow && !hasOpAllow && !hasHistAllow {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		log.Printf("[comlinkbridge/federation] rejected host_hello from unallowlisted inbound peer %.16s", peerNum)
		f.rejectCircuitOnAuthError(ctx, peerNum, callID)
		return
	}
	if hasAllowEntry && pin != "" && pubID != pin {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected host_hello key pin mismatch for %.16s: got %s want %s", peerNum, pubID, pin)
		f.rejectCircuitOnAuthError(ctx, peerNum, callID)
		return
	}
	if hasWorkerAllow && wkPin != "" && pubID != wkPin {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected host_hello worker key pin mismatch for %.16s: got %s want %s", peerNum, pubID, wkPin)
		f.rejectCircuitOnAuthError(ctx, peerNum, callID)
		return
	}
	if hasWSAllow && wsPin != "" && pubID != wsPin {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected host_hello workspace key pin mismatch for %.16s: got %s want %s", peerNum, pubID, wsPin)
		f.rejectCircuitOnAuthError(ctx, peerNum, callID)
		return
	}
	if hasOpAllow && opPin != "" && pubID != opPin {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected host_hello operator key pin mismatch for %.16s: got %s want %s", peerNum, pubID, opPin)
		f.rejectCircuitOnAuthError(ctx, peerNum, callID)
		return
	}
	if hasHistAllow && histPin != "" && pubID != histPin {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected host_hello history key pin mismatch for %.16s: got %s want %s", peerNum, pubID, histPin)
		f.rejectCircuitOnAuthError(ctx, peerNum, callID)
		return
	}

	targetInSig := op.TargetNumber
	if targetInSig == "" {
		targetInSig = selfNum
	}
	verifyPayload := signedHelloPayload{
		SenderNumber: evFrom,
		PeerNumber:   targetInSig,
		Nonce:        op.HelloNonce,
		EchoNonce:    op.EchoNonce,
		ProtoVersion: op.ProtoVersion,
	}
	if err := nex.Verify(*op.DaemonPub, helloSignDomain, verifyPayload, op.HelloSig); err != nil {
		// Also accept PeerNumber="" when remote did not know our number prior to handshake.
		verifyPayload.PeerNumber = ""
		if err2 := nex.Verify(*op.DaemonPub, helloSignDomain, verifyPayload, op.HelloSig); err2 != nil {
			log.Printf("[comlinkbridge/federation] rejected host_hello invalid Ed25519 signature from %.16s: %v", peerNum, err)
			f.rejectCircuitOnAuthError(ctx, peerNum, callID)
			return
		}
	}

	var advertisedCaps []string
	if len(op.Capabilities) > 0 || (op.Capacity != nil && len(op.Capacity.Capabilities) > 0) {
		var capCaps []string
		if op.Capacity != nil {
			capCaps = op.Capacity.Capabilities
		}
		advertisedCaps = mergeCapabilities(op.Capabilities, capCaps)
	}
	preEnabledDCV2 := false
	if client != nil && client.SupportsBinaryDataChannel() &&
		(capabilitySliceContains(advertisedCaps, ComlinkCapDataChannelV2) || (hadPeerDCV2Cap && len(advertisedCaps) == 0)) {
		client.EnableBinaryDataChannel(callID, true)
		preEnabledDCV2 = true
	}

	var replyRaw []byte
	var flushQueue []queuedOutbound
	var onCap func(context.Context, string, HostCapacity)
	var capSnap HostCapacity
	var hasCap bool
	var onWSOnline func(context.Context, string, string)
	var wsOnlinePubID string
	var triggerProfileRefresh bool
	var publishComputeCap bool
	var historyOnline bool
	baseCap := f.snapshotLocalCapacityOutsideLock()
	helloNow := f.computeNow()

	f.mu.Lock()
	c = f.circuits[peerNum]
	if c == nil || c.callID != callID {
		f.mu.Unlock()
		if preEnabledDCV2 && client != nil {
			client.EnableBinaryDataChannel(callID, false)
		}
		return
	}
	// If already pinned to another key on this circuit, fail closed.
	if c.peerPubID != "" && c.peerPubID != pubID {
		f.mu.Unlock()
		if preEnabledDCV2 && client != nil {
			client.EnableBinaryDataChannel(callID, false)
		}
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected mid-circuit Ed25519 key change for %.16s", peerNum)
		f.rejectCircuitOnAuthError(ctx, peerNum, callID)
		return
	}

	// If peer's host_hello arrived slightly ahead of the local "answer" notification
	// (or on a newly redialed callID), initialize a fresh per-call CSPRNG challenge nonce and timer.
	if c.helloCallID != callID || c.helloNonce == "" {
		c.answered = true
		c.state = CircuitHandshaking
		c.protoVersion = 0
		c.helloCallID = callID
		c.helloNonce = coordinationChallenge()
		c.fariLink = nil
		c.peerNonce = ""
		c.echoedPeer = false
		c.helloVerified = false
		c.helloSentAt = time.Now().UTC()
		if c.helloTimer != nil {
			c.helloTimer.Stop()
		}
		f.startHelloTimerLocked(c, callID)
	}

	// A repeated hello must never roll a live stream back to a different
	// challenge or reset its sequence window.
	if c.helloVerified && c.fariLink != nil && op.HelloNonce != c.peerNonce {
		f.mu.Unlock()
		return
	}
	// If we haven't echoed their nonce yet, send our signed response echoing op.HelloNonce.
	c.peerHelloSeen = true
	c.peerDualLane = op.DualLane
	if nv := strings.TrimSpace(op.NexumVersion); nv != "" {
		c.peerNexumVersion = nv
	} else if op.Capacity != nil && strings.TrimSpace(op.Capacity.NexumVersion) != "" {
		c.peerNexumVersion = strings.TrimSpace(op.Capacity.NexumVersion)
	}
	if ap := strings.TrimSpace(op.AgreementProtocol); ap != "" {
		c.peerAgreementProtocol = ap
	} else if op.Capacity != nil && strings.TrimSpace(op.Capacity.AgreementProtocol) != "" {
		c.peerAgreementProtocol = strings.TrimSpace(op.Capacity.AgreementProtocol)
	}
	if len(advertisedCaps) > 0 {
		c.peerCapabilities = advertisedCaps
	}
	prevDCV2 := c.dataChannelV2
	wantDCV2 := client != nil && client.SupportsBinaryDataChannel() && capabilitySliceContains(c.peerCapabilities, ComlinkCapDataChannelV2)
	c.dataChannelV2 = wantDCV2 && (preEnabledDCV2 || prevDCV2)
	postToggleDCV2 := (wantDCV2 && !preEnabledDCV2 && !prevDCV2) || (!wantDCV2 && (preEnabledDCV2 || prevDCV2))
	if !c.echoedPeer || c.peerNonce != op.HelloNonce {
		c.peerNonce = op.HelloNonce
		c.echoedPeer = true
		replyRaw = f.buildSignedHelloWithCapLocked(peerNum, c.helloNonce, op.HelloNonce, baseCap)
	}

	// Challenge completes once peer signs OUR fresh c.helloNonce!
	if op.EchoNonce != "" && op.EchoNonce == c.helloNonce {
		becameOnline := !c.helloVerified || c.state != CircuitOnline
		if becameOnline {
			f.invalidateSyncedCommitsForPeer(peerNum)
		}
		pubCopy := *op.DaemonPub
		c.peerPub = &pubCopy
		c.peerPubID = pubID
		c.helloVerified = true
		c.boundClient = client
		c.protoVersion = ComlinkProtoV2
		c.state = CircuitOnline
		if c.fariLink == nil && offersCoordination(c.helloNonce) && offersCoordination(op.HelloNonce) {
			c.fariLink = newCoordinationLink(callID, c.helloNonce, op.HelloNonce, pubCopy)
		}
		c.disconnectedAt = time.Time{}
		if c.helloTimer != nil {
			c.helloTimer.Stop()
			c.helloTimer = nil
		}
		if !c.helloSentAt.IsZero() {
			rtt := time.Since(c.helloSentAt).Milliseconds()
			if rtt < 0 {
				rtt = 0
			}
			c.capacity.RTTMs = rtt
		}
		if len(c.queuedOutbound) > 0 {
			flushQueue = append([]queuedOutbound(nil), c.queuedOutbound...)
			c.queuedOutbound = nil
		}
		if becameOnline && f.isWorkspacePeerLocked(peerNum) && f.hooks.OnWorkspacePeerOnline != nil {
			onWSOnline = f.hooks.OnWorkspacePeerOnline
			wsOnlinePubID = pubID
		}
		if becameOnline && client != nil && client.SupportsOutcomes() {
			if rec := f.peerProfiles[peerNum]; rec == nil || time.Since(rec.UpdatedAt) > 5*time.Minute {
				triggerProfileRefresh = true
			}
		}
		if becameOnline && f.isComputePeerLocked(peerNum) {
			publishComputeCap = true
		}
		if becameOnline {
			historyOnline = true
		}
	}
	if op.AcceptsSelf != nil {
		c.peerAcceptsSelfKnown = true
		c.peerAcceptsSelf = *op.AcceptsSelf
	} else if op.Capacity != nil && op.Capacity.AcceptsSelf {
		c.peerAcceptsSelfKnown = true
		c.peerAcceptsSelf = true
	}
	if op.Capacity != nil {
		prevCap := cloneHostCapacity(c.capacity)
		incoming := cloneHostCapacity(*op.Capacity)
		f.applyIncomingComputeQuoteLocked(c, peerNum, callID, &incoming, helloNow, true)
		if c.hasCapacitySample {
			applyCapacityEMA(&incoming, prevCap)
		}
		if incoming.RTTMs == 0 {
			incoming.RTTMs = prevCap.RTTMs
		}
		if c.peerAcceptsSelfKnown {
			incoming.AcceptsSelf = c.peerAcceptsSelf
		}
		incoming.UpdatedAt = helloNow
		c.capacity = incoming
		c.hasCapacitySample = true
		capSnap = cloneHostCapacity(c.capacity)
		onCap = f.hooks.OnHostCapacity
		hasCap = true
	} else if c.peerAcceptsSelfKnown {
		c.capacity.AcceptsSelf = c.peerAcceptsSelf
	}
	f.publishPeerDirSnapshotLocked()
	pc := persistedCircuitLocked(c)
	pcDeleted := c.state == CircuitClosed
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()

	if postToggleDCV2 && client != nil {
		client.EnableBinaryDataChannel(callID, wantDCV2)
		if wantDCV2 {
			f.mu.Lock()
			if cur := f.circuits[peerNum]; cur != nil && cur.callID == callID && f.client == client && (cur.boundClient == nil || cur.boundClient == client) {
				cur.dataChannelV2 = true
			}
			f.mu.Unlock()
		}
	}
	f.persistCircuitPointOrSnapshot(pc, pcDeleted, snap, seq)
	if hasCap && onCap != nil {
		onCap(ctx, peerNum, capSnap)
	}
	if client != nil {
		if len(replyRaw) > 0 {
			_ = client.SayFrame(ctx, callID, string(replyRaw))
		}
		if len(flushQueue) > 0 {
			f.flushQueuedItems(ctx, client, peerNum, callID, flushQueue)
		}
	}
	if publishComputeCap && f.computeQuoteFuncForPeer(peerNum) != nil {
		f.publishComputeCapacityAsync(peerNum, 0)
	}
	if onWSOnline != nil {
		onWSOnline(ctx, peerNum, wsOnlinePubID)
	}
	if historyOnline {
		f.notifyHistoryPeerOnline(peerNum, pubID)
	}
	if triggerProfileRefresh {
		go func(pn string) {
			pCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, _ = f.RefreshPeerProfile(pCtx, pn)
		}(peerNum)
	}
}

func (f *PeerSessions) tryPromoteUnconfirmedBulkToPrimary(ctx context.Context, peerNum, callID, evFrom string, op remoteOpMessage) {
	f.tryPromoteSecondaryToPrimary(ctx, peerNum, callID, evFrom, op, false)
}

func (f *PeerSessions) tryPromotePendingLaneToPrimary(ctx context.Context, peerNum, callID, evFrom string, op remoteOpMessage) {
	f.tryPromoteSecondaryToPrimary(ctx, peerNum, callID, evFrom, op, true)
}

func (f *PeerSessions) tryPromoteSecondaryToPrimary(ctx context.Context, peerNum, callID, evFrom string, op remoteOpMessage, fromPending bool) {
	if (op.ProtoVersion != ComlinkProtoV2 && op.ProtoVersion != ComlinkProtoV3) || op.DaemonPub == nil || op.DaemonPub.Validate() != nil || len(op.HelloNonce) < 16 {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return
	}
	pubID := op.DaemonPub.ID()

	opPin, hasOpAllow := f.operatorAllowEntry(peerNum)
	histPin, hasHistAllow := f.explicitHistoryAllowEntry(peerNum)

	f.mu.Lock()
	selfNum := f.selfNumber
	pin, hasAllowEntry := f.allowedParents[peerNum]
	wkPin, hasWorkerAllow := f.allowedWorkers[peerNum]
	wsPin, hasWSAllow := f.workspacePeers[peerNum]
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return
	}
	if fromPending {
		if c.pendingInboundLanes == nil || c.pendingInboundLanes[callID].IsZero() {
			f.mu.Unlock()
			return
		}
	} else if c.bulkCallID != callID || c.bulkConfirmed {
		f.mu.Unlock()
		return
	}
	f.mu.Unlock()

	if !hasAllowEntry && !hasWorkerAllow && !hasWSAllow && !hasOpAllow && !hasHistAllow {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return
	}
	if (hasAllowEntry && pin != "" && pubID != pin) || (hasWorkerAllow && wkPin != "" && pubID != wkPin) || (hasWSAllow && wsPin != "" && pubID != wsPin) || (hasOpAllow && opPin != "" && pubID != opPin) || (hasHistAllow && histPin != "" && pubID != histPin) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		return
	}
	targetInSig := op.TargetNumber
	if targetInSig == "" {
		targetInSig = selfNum
	}
	verifyPayload := signedHelloPayload{
		SenderNumber: evFrom,
		PeerNumber:   targetInSig,
		Nonce:        op.HelloNonce,
		EchoNonce:    op.EchoNonce,
		ProtoVersion: op.ProtoVersion,
	}
	if err := nex.Verify(*op.DaemonPub, helloSignDomain, verifyPayload, op.HelloSig); err != nil {
		verifyPayload.PeerNumber = ""
		if err2 := nex.Verify(*op.DaemonPub, helloSignDomain, verifyPayload, op.HelloSig); err2 != nil {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
			return
		}
	}

	var replacedCtrlCallID string
	var notifyWSOffline func(string)
	var client Carrier
	f.mu.Lock()
	c = f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return
	}
	if fromPending {
		if c.pendingInboundLanes == nil || c.pendingInboundLanes[callID].IsZero() {
			f.mu.Unlock()
			return
		}
	} else if c.bulkCallID != callID || c.bulkConfirmed {
		f.mu.Unlock()
		return
	}
	client = f.client
	if c.callID != "" && c.callID != callID {
		replacedCtrlCallID = c.callID
		delete(f.callToPeer, c.callID)
		if c.state == CircuitOnline && f.isWorkspacePeerLocked(peerNum) {
			notifyWSOffline = f.hooks.OnWorkspacePeerOffline
		}
	}
	if c.helloTimer != nil {
		c.helloTimer.Stop()
		c.helloTimer = nil
	}
	if fromPending {
		delete(c.pendingInboundLanes, callID)
	} else {
		c.bulkCallID = ""
		c.bulkInbound = false
		c.bulkConfirmed = false
	}
	c.callID = callID
	c.inbound = true
	resetHandshakeStateLocked(c)
	f.invalidateSyncedCommitsForPeer(peerNum)
	c.answered = true
	c.boundClient = client
	c.state = CircuitHandshaking
	f.callToPeer[callID] = peerNum
	if replacedCtrlCallID != "" {
		f.failPendingComputeRPCsLocked(peerNum, replacedCtrlCallID, ErrComputeCircuitClosed)
		f.failPendingArtifactRangeRPCsLocked(peerNum, replacedCtrlCallID, ErrArtifactRangeCircuitClosed)
	}
	f.publishPeerDirSnapshotLocked()
	f.mu.Unlock()

	if notifyWSOffline != nil {
		notifyWSOffline(peerNum)
	}
	if replacedCtrlCallID != "" && client != nil {
		_ = client.Hangup(ctx, replacedCtrlCallID)
	}
	f.handleHostHello(ctx, peerNum, callID, evFrom, op)
}

func (f *PeerSessions) rejectCircuitOnAuthError(ctx context.Context, peerNum, callID string) {
	f.mu.Lock()
	client := f.client
	if c := f.circuits[peerNum]; c != nil && c.callID == callID {
		if c.helloTimer != nil {
			c.helloTimer.Stop()
			c.helloTimer = nil
		}
		if c.bulkCallID != "" {
			delete(f.callToPeer, c.bulkCallID)
			c.bulkCallID = ""
			c.bulkInbound = false
			c.bulkConfirmed = false
		}
		delete(f.callToPeer, callID)
		c.callID = ""
		c.answered = false
		resetHandshakeStateLocked(c)
		if len(c.streams) > 0 || len(c.queuedOutbound) > 0 {
			c.state = CircuitReconnecting
			if c.disconnectedAt.IsZero() {
				c.disconnectedAt = time.Now().UTC()
			}
			c.lastDropReason = disconnectReasonAuthError
		} else {
			c.state = CircuitClosed
			delete(f.circuits, peerNum)
		}
	}
	f.failPendingComputeRPCsLocked(peerNum, callID, ErrComputeCircuitClosed)
	f.failPendingArtifactRangeRPCsLocked(peerNum, callID, ErrArtifactRangeCircuitClosed)
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	telemetry.Default().Comlink.ObserveDisconnect(disconnectReasonAuthError)
	f.persistSnapshot(snap, seq)
	if client != nil {
		_ = client.Hangup(ctx, callID)
	}
}

func (f *PeerSessions) handleHeartbeatOrCapacity(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	now := f.computeNow()
	var onCap func(context.Context, string, HostCapacity)
	var capSnap HostCapacity
	var client Carrier
	var sendAck bool
	var acceptsPeer bool
	var localCapFn func() HostCapacity
	var hostLabel string
	var dualLane bool

	f.mu.lockInternal()
	c := f.circuits[peerNum]
	if c == nil || c.callID != callID {
		f.mu.unlockInternal()
		return
	}
	client = f.client
	c.lastHeartbeat = now
	if op.AcceptsSelf != nil {
		c.peerAcceptsSelfKnown = true
		c.peerAcceptsSelf = *op.AcceptsSelf
	} else if op.Capacity != nil && op.Capacity.AcceptsSelf {
		c.peerAcceptsSelfKnown = true
		c.peerAcceptsSelf = true
	}
	if op.Capacity != nil {
		prevCap := cloneHostCapacity(c.capacity)
		incoming := cloneHostCapacity(*op.Capacity)
		f.applyIncomingComputeQuoteLocked(c, peerNum, callID, &incoming, now, true)
		if c.hasCapacitySample {
			applyCapacityEMA(&incoming, prevCap)
		}
		if incoming.RTTMs == 0 {
			incoming.RTTMs = prevCap.RTTMs
		}
		if c.peerAcceptsSelfKnown {
			incoming.AcceptsSelf = c.peerAcceptsSelf
		}
		if c.peerNexumVersion == "" && strings.TrimSpace(incoming.NexumVersion) != "" {
			c.peerNexumVersion = strings.TrimSpace(incoming.NexumVersion)
		}
		if c.peerAgreementProtocol == "" && strings.TrimSpace(incoming.AgreementProtocol) != "" {
			c.peerAgreementProtocol = strings.TrimSpace(incoming.AgreementProtocol)
		}
		if len(incoming.HostKinds) == 0 && len(prevCap.HostKinds) > 0 {
			incoming.HostKinds = append([]string(nil), prevCap.HostKinds...)
		}
		if len(incoming.Capabilities) > 0 {
			c.peerCapabilities = mergeCapabilities(c.peerCapabilities, incoming.Capabilities)
		} else if len(prevCap.Capabilities) > 0 {
			incoming.Capabilities = append([]string(nil), prevCap.Capabilities...)
		}
		incoming.UpdatedAt = now
		c.capacity = incoming
		c.hasCapacitySample = true
		capSnap = cloneHostCapacity(c.capacity)
		onCap = f.hooks.OnHostCapacity
	} else if c.peerAcceptsSelfKnown {
		c.capacity.AcceptsSelf = c.peerAcceptsSelf
	}
	if op.EchoSentAtUnixMs > 0 {
		rtt := time.Now().UnixMilli() - op.EchoSentAtUnixMs
		if rtt >= 0 {
			if c.capacity.RTTMs > 0 {
				rtt = emaInt64(c.capacity.RTTMs, rtt)
			}
			c.capacity.RTTMs = rtt
			capSnap.RTTMs = rtt
		}
	}
	if op.NectereOp == OpHostHeartbeat && op.SentAtUnixMs > 0 && !op.HeartbeatAck {
		sendAck = true
		_, acceptsPeer = f.allowedParents[peerNum]
		localCapFn = f.localCapacityFn
		hostLabel = f.hostLabel
		dualLane = f.isDualLaneEnabledLocked()
	}
	f.publishPeerDirSnapshotLocked()
	f.mu.unlockInternal()

	if onCap != nil && op.Capacity != nil {
		onCap(ctx, peerNum, capSnap)
	}
	if sendAck && client != nil {
		localCap := buildLocalCapacitySnapshot(localCapFn, hostLabel, dualLane)
		localCap.Capabilities = f.carrierCapabilities(localCap.Capabilities)
		localCap.AcceptsSelf = acceptsPeer
		localCap = f.CapacityForPeer(peerNum, localCap)
		acceptsPeer = localCap.AcceptsSelf
		_, _, usedGen, quoteAttached, stillAuth := f.attachAuthorizedComputeQuoteOutsideLock(peerNum, callID, client, 0, &localCap)
		if !stillAuth && f.computeQuoteFuncForPeer(peerNum) != nil {
			return
		}
		if quoteAttached && f.computeBindingGenForPeer(peerNum) != usedGen {
			localCap.ComputeQuote = nil
		}
		f.mu.Lock()
		curCircuit := f.circuits[peerNum]
		callStillLive := !f.closed && f.client == client && isClientConnected(client) &&
			curCircuit != nil && curCircuit.callID == callID && f.callToPeer[callID] == peerNum
		if callStillLive && localCap.ComputeQuote != nil {
			if _, _, _, qErr := f.checkComputeCircuitLocked(peerNum, callID, client, false); qErr != nil {
				localCap.ComputeQuote = nil
			}
		}
		f.mu.Unlock()
		if !callStillLive {
			return
		}
		if localCap.ComputeQuote != nil && f.computeBindingGenForPeer(peerNum) != usedGen {
			localCap.ComputeQuote = nil
		}
		ackMsg := remoteOpMessage{
			NectereOp:        OpHostHeartbeat,
			ProtoVersion:     ComlinkProtoV2,
			MsgID:            newMsgID(),
			Capacity:         &localCap,
			EchoSentAtUnixMs: op.SentAtUnixMs,
			HeartbeatAck:     true,
			AcceptsSelf:      &acceptsPeer,
		}
		if raw, err := json.Marshal(ackMsg); err == nil {
			_ = client.SayFrame(ctx, callID, string(raw))
		}
	}
}
