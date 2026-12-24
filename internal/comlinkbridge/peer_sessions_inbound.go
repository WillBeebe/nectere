package comlinkbridge

import (
	"context"
	"log"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

var (
	packetRouterMu          sync.RWMutex
	packetRouters           = make(map[weak.Pointer[PeerSessions]]*PacketRouter)
	inboundControlSem       = make(chan struct{}, 256)
	inboundCtrlDropTotal    atomic.Int64
	inboundCtrlDropSuppr    atomic.Int64
	inboundCtrlDropLastUnix atomic.Int64
)

func cleanupPeerSessionsPacketRouter(wp weak.Pointer[PeerSessions]) {
	packetRouterMu.Lock()
	delete(packetRouters, wp)
	packetRouterMu.Unlock()
}

// SetPacketRouter attaches an optional PacketRouter for inbound OpPacket*
// frames on this PeerSessions bridge. Passing nil detaches any attached router.
func (f *PeerSessions) SetPacketRouter(router *PacketRouter) {
	if f == nil {
		return
	}
	defer runtime.KeepAlive(f)
	wp := weak.Make(f)
	packetRouterMu.Lock()
	_, existed := packetRouters[wp]
	if router == nil {
		delete(packetRouters, wp)
		packetRouterMu.Unlock()
		return
	}
	packetRouters[wp] = router
	packetRouterMu.Unlock()
	if !existed {
		runtime.AddCleanup(f, cleanupPeerSessionsPacketRouter, wp)
	}
}

// PacketRouter returns the optional PacketRouter currently attached to f, or nil.
func (f *PeerSessions) PacketRouter() *PacketRouter {
	if f == nil {
		return nil
	}
	defer runtime.KeepAlive(f)
	wp := weak.Make(f)
	packetRouterMu.RLock()
	router := packetRouters[wp]
	packetRouterMu.RUnlock()
	return router
}

// ReassembleCachedReview retrieves and verifies the lossless full witness review
// for (swarmID, streamID) cached during oversized remote review overflow handling.
func (f *PeerSessions) ReassembleCachedReview(swarmID, streamID string) (string, bool, error) {
	if f == nil || f.operations == nil {
		return "", false, nil
	}
	defer runtime.KeepAlive(f)
	return f.operations.ReassembleCachedReview(swarmID, streamID)
}

// HandleEvent processes live Comlink events belonging to federated hostCircuits.
func (f *PeerSessions) HandleEvent(ctx context.Context, ev Event) bool {
	if f.InitializationError() != nil {
		return false
	}
	if f == nil {
		return false
	}
	switch ev.Type {
	case "ring":
		return f.handleRing(ctx, ev)
	case "answer":
		return f.handleAnswer(ctx, ev)
	case "say":
		return f.handleSay(ctx, ev)
	case "agreement":
		f.mu.Lock()
		_, ok := f.callToPeer[ev.Call]
		f.mu.Unlock()
		return ok
	case "reject", "hangup", "closed":
		return f.handleCircuitDrop(ev)
	case "disconnected":
		f.MarkAllReconnecting()
		return false
	}
	return false
}

func (f *PeerSessions) handleRing(ctx context.Context, ev Event) bool {
	if !numberBase36Regex.MatchString(ev.From) {
		return false
	}
	_, allowedOperator := f.operatorAllowEntry(ev.From)
	_, allowedHistory := f.explicitHistoryAllowEntry(ev.From)
	f.mu.Lock()
	client := f.client
	_, allowedParent := f.allowedParents[ev.From]
	_, allowedWorker := f.allowedWorkers[ev.From]
	_, allowedWS := f.workspacePeers[ev.From]
	existing := f.circuits[ev.From]
	bulkCandidate := f.canAcceptInboundBulkLaneLocked(existing, ev.Call)
	pendingLaneCandidate := !bulkCandidate && f.canAcceptInboundPendingLaneLocked(existing, ev.Call)
	bulkOnly := !allowedParent && !allowedWorker && !allowedWS && !allowedOperator && !allowedHistory
	if bulkOnly && !bulkCandidate && !pendingLaneCandidate {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		log.Printf("[comlinkbridge/federation] rejected inbound ring on call %s from non-allowlisted peer %.16s", ev.Call, ev.From)
		if client != nil {
			_ = client.Reject(ctx, ev.Call)
		}
		return true
	}
	if bulkCandidate {
		if f.shouldKeepOutboundBulkOnGlareLocked(existing, ev.From, ev.Call) {
			existingBulk := existing.bulkCallID
			f.mu.Unlock()
			log.Printf("[comlinkbridge/federation] dual-lane bulk glare tie-break: keeping outbound bulk call %s over inbound %s for peer %.16s",
				existingBulk, ev.Call, ev.From)
			if client != nil {
				_ = client.Reject(ctx, ev.Call)
			}
			return true
		}
	} else if !pendingLaneCandidate && f.shouldKeepOutboundOnGlareLocked(existing, ev.From, ev.Call) {
		// Deterministic glare tie-breaking on simultaneous symmetric dials:
		// selfNumber < peerNumber keeps outbound and drops the duplicate inbound ring.
		existingCallID := existing.callID
		f.mu.Unlock()
		log.Printf("[comlinkbridge/federation] glare tie-break: keeping outbound call %s over inbound %s for peer %.16s",
			existingCallID, ev.Call, ev.From)
		if client != nil {
			_ = client.Reject(ctx, ev.Call)
		}
		return true
	}
	f.mu.Unlock()

	if client == nil {
		return true
	}
	if err := client.Answer(ctx, ev.Call); err != nil {
		log.Printf("[comlinkbridge/federation] failed to answer allowlisted ring %s: %v", ev.Call, err)
		return true
	}

	nonce := coordinationChallenge()
	now := time.Now().UTC()
	baseCap := f.snapshotLocalCapacityOutsideLock()

	var replacedCallID string
	var replacedBulkCallID string
	var replacedDataCalls []string
	var notifyWSOffline func(string)
	var oldDialDone chan struct{}

	f.mu.Lock()
	c := f.circuits[ev.From]
	// Secondary DualLane bulk lane: bind strictly as c.bulkCallID without touching the
	// online, verified v2 primary control circuit (and re-check bulk glare post-answer).
	if f.canAcceptInboundBulkLaneLocked(c, ev.Call) {
		if f.shouldKeepOutboundBulkOnGlareLocked(c, ev.From, ev.Call) {
			existingBulk := c.bulkCallID
			f.mu.Unlock()
			log.Printf("[comlinkbridge/federation] dual-lane bulk glare tie-break (post-answer): keeping outbound bulk call %s and hanging up duplicate inbound %s for peer %.16s",
				existingBulk, ev.Call, ev.From)
			_ = client.Hangup(ctx, ev.Call)
			return true
		}
		if c.bulkCallID != "" && c.bulkCallID != ev.Call {
			replacedBulkCallID = c.bulkCallID
		}
		if err := f.bindBulkCallLocked(ev.From, ev.Call); err != nil {
			f.mu.Unlock()
			log.Printf("[comlinkbridge/federation] failed to bind inbound bulk call %s for peer %.16s: %v", ev.Call, ev.From, err)
			_ = client.Hangup(ctx, ev.Call)
			return true
		}
		c.bulkInbound = true
		c.bulkAnswered = true
		c.bulkConfirmed = false
		closeBulkAnswerChLocked(c)
		c.lastActivity = now
		f.mu.Unlock()
		if replacedBulkCallID != "" {
			_ = client.Hangup(ctx, replacedBulkCallID)
		}
		return true
	}
	// Secondary striped data lane candidate: park in pendingInboundLanes until OpLaneBind
	// confirms it (never disrupting the online primary control circuit or c.bulkCallID).
	if f.canAcceptInboundPendingLaneLocked(c, ev.Call) {
		if c.pendingInboundLanes == nil {
			c.pendingInboundLanes = make(map[string]time.Time)
		}
		c.pendingInboundLanes[ev.Call] = now
		f.callToPeer[ev.Call] = ev.From
		c.lastActivity = now
		f.mu.Unlock()
		return true
	}
	// If the peer was only authorized as a bulk lane for an existing outbound circuit that
	// is no longer online/eligible after Answer returned, fail closed and hang up.
	if bulkOnly {
		f.mu.Unlock()
		_ = client.Hangup(ctx, ev.Call)
		return true
	}
	// Re-check simultaneous-dial glare after re-acquiring f.mu across client.Answer:
	// an outbound Dial may have completed while Answer was in flight.
	if f.shouldKeepOutboundOnGlareLocked(c, ev.From, ev.Call) {
		existingCallID := c.callID
		f.mu.Unlock()
		log.Printf("[comlinkbridge/federation] glare tie-break (post-answer): keeping outbound call %s and hanging up duplicate inbound %s for peer %.16s",
			existingCallID, ev.Call, ev.From)
		_ = client.Hangup(ctx, ev.Call)
		return true
	}
	if c == nil {
		c = &hostCircuit{
			peerNumber: ev.From,
			streams:    make(map[streamKey]*virtualStream),
		}
		f.circuits[ev.From] = c
	} else {
		if c.callID != "" && c.callID != ev.Call {
			replacedCallID = c.callID
			delete(f.callToPeer, c.callID)
			if c.state == CircuitOnline && f.isWorkspacePeerLocked(ev.From) {
				notifyWSOffline = f.hooks.OnWorkspacePeerOffline
			}
		}
		if c.bulkCallID != "" && c.bulkCallID != ev.Call {
			replacedBulkCallID = c.bulkCallID
			delete(f.callToPeer, c.bulkCallID)
			c.bulkCallID = ""
			c.bulkInbound = false
			c.bulkConfirmed = false
		}
		replacedDataCalls = f.clearAllDataLanesLocked(c)
		if c.callID != ev.Call {
			c.peerPub = nil
			c.peerPubID = ""
		}
		if c.helloTimer != nil {
			c.helloTimer.Stop()
		}
		if c.redialCancel != nil {
			c.redialCancel()
			c.redialCancel = nil
		}
		c.redialing = false
		if c.dialDone != nil {
			oldDialDone = c.dialDone
			c.dialDone = nil
		}
		c.dialing = false
	}
	c.callID = ev.Call
	c.inbound = true
	c.answered = true
	c.boundClient = client
	c.state = CircuitHandshaking
	c.protoVersion = 0
	c.helloCallID = ev.Call
	c.helloNonce = nonce
	c.fariLink = nil
	c.peerNonce = ""
	c.echoedPeer = false
	c.helloVerified = false
	c.peerHelloSeen = false
	c.peerDualLane = false
	c.capacity.ComputeQuote = nil
	c.computeQuoteUpdatedAt = time.Time{}
	c.lastComputeCapAdvertisedAt = time.Time{}
	c.boundClient = client
	c.helloSentAt = now
	c.lastActivity = now
	f.callToPeer[ev.Call] = ev.From
	helloRaw := f.buildSignedHelloWithCapLocked(ev.From, nonce, "", baseCap)
	f.startHelloTimerLocked(c, ev.Call)
	if replacedCallID != "" {
		f.failPendingComputeRPCsLocked(ev.From, replacedCallID, ErrComputeCircuitClosed)
		f.failPendingArtifactRangeRPCsLocked(ev.From, replacedCallID, ErrArtifactRangeCircuitClosed)
	}
	f.publishPeerDirSnapshotLocked()
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	if oldDialDone != nil {
		close(oldDialDone)
	}

	if notifyWSOffline != nil {
		notifyWSOffline(ev.From)
	}
	if replacedCallID != "" {
		_ = client.Hangup(ctx, replacedCallID)
	}
	if replacedBulkCallID != "" {
		_ = client.Hangup(ctx, replacedBulkCallID)
	}
	for _, dc := range replacedDataCalls {
		if dc != "" && dc != ev.Call {
			_ = client.Hangup(ctx, dc)
		}
	}
	f.persistSnapshot(snap, seq)
	if len(helloRaw) > 0 {
		_ = client.SayFrame(ctx, ev.Call, string(helloRaw))
	}
	return true
}

func (f *PeerSessions) handleAnswer(ctx context.Context, ev Event) bool {
	baseCap := f.snapshotLocalCapacityOutsideLock()
	f.mu.Lock()
	peerNum, ok := f.callToPeer[ev.Call]
	var c *hostCircuit
	if ok {
		c = f.circuits[peerNum]
	} else if ev.From != "" {
		// Handle race where an early "answer" arrives for an in-flight DualLane bulk or striped data dial
		// before Dial() finishes binding c.bulkCallID / c.dataLaneByCall.
		if cand := f.circuits[ev.From]; cand != nil && (cand.bulkDialing || cand.dataDialing) &&
			cand.state == CircuitOnline && cand.callID != "" && cand.callID != ev.Call {
			if cand.dataDialing {
				if cand.earlyDataAnswers == nil {
					cand.earlyDataAnswers = make(map[string]bool)
				}
				cand.earlyDataAnswers[ev.Call] = true
			}
			if cand.bulkDialing {
				if cand.earlyBulkAnswerCallID == "" {
					cand.earlyBulkAnswerCallID = ev.Call
				}
				closeBulkAnswerChLocked(cand)
			}
			f.mu.Unlock()
			return true
		}
		// Handle race where an early "answer" notification arrives before Dial()'s RPC
		// reply finishes recording callToPeer[callID] in startRedialLocked/RegisterRemoteMember.
		if cand := f.circuits[ev.From]; cand != nil && !cand.inbound &&
			(cand.state == CircuitReconnecting || cand.state == CircuitDialing) &&
			(cand.callID == "" || cand.callID == ev.Call) {
			peerNum = ev.From
			c = cand
			c.callID = ev.Call
			f.callToPeer[ev.Call] = peerNum
			if c.redialCancel != nil {
				c.redialCancel()
				c.redialCancel = nil
			}
			c.redialing = false
		}
	}
	if c == nil {
		f.mu.Unlock()
		return false
	}
	// Secondary DualLane bulk call answer must NOT reset primary circuit handshake state.
	if c.bulkCallID != "" && ev.Call == c.bulkCallID {
		c.bulkAnswered = true
		c.earlyBulkAnswerCallID = ""
		closeBulkAnswerChLocked(c)
		f.mu.Unlock()
		return true
	}
	// Secondary striped data lane answer must NOT reset primary circuit handshake state.
	if c.dataLaneByCall != nil {
		if lane := c.dataLaneByCall[ev.Call]; lane != nil {
			lane.answered = true
			closeDataLaneAnswerChLocked(lane)
			f.mu.Unlock()
			return true
		}
	}
	// If an early peer host_hello already started or finished handshake for THIS exact callID,
	// do NOT overwrite c.helloNonce (which would invalidate an in-flight peer echo).
	if c.helloCallID == ev.Call && (c.helloVerified || c.helloNonce != "") {
		c.answered = true
		f.mu.Unlock()
		return true
	}
	client := f.client
	nonce := coordinationChallenge()
	now := time.Now().UTC()

	c.answered = true
	c.boundClient = client
	c.state = CircuitHandshaking
	c.protoVersion = 0
	c.helloCallID = ev.Call
	c.helloNonce = nonce
	c.fariLink = nil
	c.peerNonce = ""
	c.echoedPeer = false
	c.helloVerified = false
	c.helloSentAt = now
	c.lastActivity = now
	if c.helloTimer != nil {
		c.helloTimer.Stop()
	}
	helloRaw := f.buildSignedHelloWithCapLocked(peerNum, nonce, "", baseCap)
	f.startHelloTimerLocked(c, ev.Call)

	// Do NOT flush queued outbound frames before protocol negotiation completes:
	// key-pinned v2 peers reject inbound parent ops until signed host_hello echo finishes,
	// and handleHostHello / onHelloTimeout flush queued frames once protoVersion is resolved.
	f.publishPeerDirSnapshotLocked()
	pc := persistedCircuitLocked(c)
	pcDeleted := c.state == CircuitClosed
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()

	f.persistCircuitPointOrSnapshot(pc, pcDeleted, snap, seq)
	if client != nil && len(helloRaw) > 0 {
		_ = client.SayFrame(ctx, ev.Call, string(helloRaw))
	}
	return true
}

func (f *PeerSessions) handleSay(ctx context.Context, ev Event) bool {
	f.mu.Lock()
	peerNum, ok := f.callToPeer[ev.Call]
	var c *hostCircuit
	if ok {
		c = f.circuits[peerNum]
	} else if ev.From != "" {
		// Handle race where remote say (e.g. early host_hello) arrives before Dial() returns.
		if cand := f.circuits[ev.From]; cand != nil && !cand.inbound &&
			(cand.state == CircuitDialing || cand.state == CircuitReconnecting) &&
			(cand.callID == "" || cand.callID == ev.Call) {
			peerNum = ev.From
			c = cand
			c.callID = ev.Call
			f.callToPeer[ev.Call] = peerNum
			if c.redialCancel != nil {
				c.redialCancel()
				c.redialCancel = nil
			}
			c.redialing = false
		}
	}
	if c == nil {
		f.mu.Unlock()
		return false
	}
	isBulkLane := c.bulkCallID != "" && ev.Call == c.bulkCallID
	bulkConfirmed := c.bulkConfirmed
	isPendingLane := c.pendingInboundLanes != nil && !c.pendingInboundLanes[ev.Call].IsZero()
	isDataLane := c.dataLaneByCall != nil && c.dataLaneByCall[ev.Call] != nil
	f.mu.Unlock()

	// Strict peer authentication: ignore any spoofed sender.
	if ev.From != peerNum {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/federation] ignored unauthorized say on call %s from %q (want %.16s)", ev.Call, ev.From, peerNum)
		return true
	}

	if f.handleFariEventFrame(peerNum, ev.Call, ev.Text) {
		return true
	}

	op, valid := f.decodeOperation(peerNum, &ev)
	if !valid {
		return true
	}

	if f.isComputeScopedPeer(peerNum) && !isComputeScopedAllowedOp(op.NectereOp) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/federation] rejected non-compute inbound op %q from compute-scoped peer %.16s", op.NectereOp, peerNum)
		return true
	}

	// Enforce DualLane lane isolation: only OpArtifactChunk and OpArtifactAck are
	// accepted on the dedicated secondary bulk callID (except a cryptographically
	// verified OpHostHello on an unconfirmed inbound bulk call, which indicates a
	// silent-drop primary reconnect from an allowlisted peer).
	if isBulkLane && op.NectereOp != OpArtifactChunk && op.NectereOp != OpArtifactAck {
		if op.NectereOp == OpLaneBind && !bulkConfirmed && strings.EqualFold(strings.TrimSpace(op.LaneKind), "data") {
			f.mu.Lock()
			if cur := f.circuits[peerNum]; cur != nil {
				f.promoteDataLaneFromOpLocked(cur, peerNum, ev.Call)
				f.publishPeerDirSnapshotLocked()
			}
			f.mu.Unlock()
			return true
		}
		if op.NectereOp == OpHostHello && !bulkConfirmed {
			f.tryPromoteUnconfirmedBulkToPrimary(ctx, peerNum, ev.Call, ev.From, op)
			return true
		}
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/federation] ignored non-bulk op %q on DualLane bulk call %s from %.16s", op.NectereOp, ev.Call, peerNum)
		return true
	}
	if isPendingLane {
		if op.NectereOp == OpLaneBind && strings.EqualFold(strings.TrimSpace(op.LaneKind), "data") {
			f.mu.Lock()
			if cur := f.circuits[peerNum]; cur != nil {
				f.promoteDataLaneFromOpLocked(cur, peerNum, ev.Call)
				f.publishPeerDirSnapshotLocked()
			}
			f.mu.Unlock()
			return true
		}
		if op.NectereOp == OpHostHello {
			f.tryPromotePendingLaneToPrimary(ctx, peerNum, ev.Call, ev.From, op)
			return true
		}
		if op.NectereOp == OpArtifactChunk || op.NectereOp == OpArtifactAck {
			f.mu.Lock()
			if cur := f.circuits[peerNum]; cur != nil {
				f.promotePendingLaneToBulkLocked(cur, peerNum, ev.Call)
				isBulkLane = true
				f.publishPeerDirSnapshotLocked()
			}
			f.mu.Unlock()
		} else {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
			log.Printf("[comlinkbridge/federation] ignored unbound op %q on pending secondary call %s from %.16s", op.NectereOp, ev.Call, peerNum)
			return true
		}
	}
	if isDataLane {
		if op.NectereOp == OpLaneBind {
			f.mu.Lock()
			if cur := f.circuits[peerNum]; cur != nil && cur.dataLaneByCall != nil {
				if lane := cur.dataLaneByCall[ev.Call]; lane != nil {
					lane.answered = true
					lane.confirmed = true
					f.publishPeerDirSnapshotLocked()
				}
			}
			f.mu.Unlock()
			return true
		}
		if !isDataLaneOp(op.NectereOp) {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
			log.Printf("[comlinkbridge/federation] ignored control op %q on striped data lane %s from %.16s", op.NectereOp, ev.Call, peerNum)
			return true
		}
	}

	f.mu.lockInternal()
	if cur := f.circuits[peerNum]; cur != nil {
		cur.lastActivity = time.Now().UTC()
		if isBulkLane && cur.bulkCallID == ev.Call {
			cur.bulkAnswered = true
			cur.bulkConfirmed = true
			closeBulkAnswerChLocked(cur)
		}
	}
	f.mu.unlockInternal()

	switch op.NectereOp {
	case OpHostHello:
		f.handleHostHello(ctx, peerNum, ev.Call, ev.From, op)
	case OpHostHeartbeat, OpHostCapacity:
		f.handleHeartbeatOrCapacity(ctx, peerNum, ev.Call, op)
	case OpRepoSyncProbe:
		f.handleRepoSyncProbe(ctx, peerNum, ev.Call, op)
	case OpRepoSyncHeads:
		f.handleRepoSyncHeadsFromPeer(peerNum, op)
	case OpArtifactChunk:
		f.handleArtifactChunk(ctx, peerNum, ev.Call, op)
	case OpArtifactAck:
		f.handleArtifactAck(ctx, peerNum, ev.Call, op)
	case OpArtifactRangeResp:
		if err := f.HandleArtifactRangeResp(peerNum, ev.Call, op); err != nil {
			log.Printf("[comlinkbridge/federation] artifact_range_resp (peer=%.16s): %v", peerNum, err)
		}
	case OpArtifactRangeReq:
		callID := ev.Call
		f.dispatchInboundControlAsync(ctx, "artifact_range_req", defaultArtifactRangeRPCTimeout+5*time.Second, func(runCtx context.Context) {
			if err := f.HandleArtifactRangeReq(runCtx, peerNum, callID, op); err != nil {
				log.Printf("[comlinkbridge/federation] artifact_range_req (peer=%.16s): %v", peerNum, err)
			}
		})
	case OpBackpressure:
		f.mu.Lock()
		fn := f.hooks.OnBackpressure
		f.mu.Unlock()
		if fn != nil {
			fn(ctx, peerNum, op.QueueDepth, op.Dropped)
		}
	case OpFariRequest, OpFariResponse, OpFariWake:
		f.handleTaskConversation(ctx, peerNum, ev.Call, op)
	case OpWorkReport:
		f.handleWorkReport(ctx, peerNum, ev.Call, op)
	case OpTaskProgress:
		f.handleTaskProgress(ctx, peerNum, ev.Call, op)
	case OpMidTaskTaper:
		f.handleMidTaskTaper(ctx, peerNum, ev.Call, op)
	case OpMidTaskTaperAck:
		f.handleMidTaskTaperAck(peerNum, op)
	case OpWitnessReview:
		f.handleWitnessReview(ctx, peerNum, ev.Call, op)
	case OpAccordVoteSubmit:
		f.handleAccordVoteSubmit(ctx, peerNum, ev.Call, op)
	case OpTaskDispatch, OpTaskDispatchBatch, OpReviewRequest, OpTaskCancel, OpChildSwarmDispatch, OpChildSwarmPrune,
		OpAccordVoteRequest, OpBoardDelta:
		f.handleInboundParentOp(ctx, peerNum, ev.Call, op)
	case OpBlackboardPromote:
		f.handleBlackboardPromote(ctx, peerNum, ev.Call, op)
	case OpChildRollupReturn:
		f.handleChildRollupReturn(ctx, peerNum, ev.Call, op)
	case OpWorkspaceAnnounce, OpWorkspaceLeaseDelta, OpWorkspaceMessage, OpWorkspaceBlackboard,
		OpWorkspaceDigest, OpWorkspaceDigestReq:
		f.handleInboundWorkspaceOp(ctx, peerNum, ev.Call, len(ev.Text), op)
	case OpHistorySyncResp, OpHistorySnapshotResp:
		f.handleInboundHistoryOp(ctx, peerNum, ev.Call, len(ev.Text), op)
	case OpHistoryPush, OpHistorySyncReq, OpHistorySnapshotReq:
		frameLen := len(ev.Text)
		callID := ev.Call
		f.dispatchInboundControlAsync(ctx, op.NectereOp, defaultHistoryRPCTimeout+15*time.Second, func(runCtx context.Context) {
			f.handleInboundHistoryOp(runCtx, peerNum, callID, frameLen, op)
		})
	case OpPacketManifest, OpPacketData, OpPacketHave, OpPacketWant, OpPacketAck, OpPacketSeal:
		f.handleInboundPacketOp(ctx, peerNum, ev.Call, ev.Text, op)
	case OpCustodyApply, OpCustodyApplyReply, OpCustodyStatus, OpCustodyStatusReply:
		f.handleInboundCustodyOp(ctx, peerNum, ev.Call, len(ev.Text), op)
	case OpSwarmListResp, OpSwarmInitResp, OpSwarmJoinResp, OpSwarmRPCResp, OpOperatorReadResp:
		if err := f.HandleRemoteControlOp(ctx, peerNum, ev.Call, len(ev.Text), op); err != nil {
			log.Printf("[comlinkbridge/federation] remote control response %s (peer=%.16s): %v", op.NectereOp, peerNum, err)
		}
	case OpMemberWake:
		if err := f.HandleRemoteControlOp(ctx, peerNum, ev.Call, len(ev.Text), op); err != nil {
			log.Printf("[comlinkbridge/federation] member wake (peer=%.16s swarm=%s): %v", peerNum, op.SwarmID, err)
		}
	case OpSwarmList, OpSwarmInit, OpSwarmJoin, OpSwarmRPC, OpOperatorRead:
		frameLen := len(ev.Text)
		callID := ev.Call
		f.dispatchInboundControlAsync(ctx, op.NectereOp, DefaultRemoteRPCTimeout+5*time.Second, func(runCtx context.Context) {
			if err := f.HandleRemoteControlOp(runCtx, peerNum, callID, frameLen, op); err != nil {
				log.Printf("[comlinkbridge/federation] remote control op %s (peer=%.16s): %v", op.NectereOp, peerNum, err)
			}
		})
	case OpDecisionEvalResp:
		if err := f.HandleDecisionEvalOp(ctx, peerNum, ev.Call, op); err != nil {
			log.Printf("[comlinkbridge/federation] decision eval response (peer=%.16s): %v", peerNum, err)
		}
	case OpDecisionEval:
		callID := ev.Call
		f.dispatchInboundControlAsync(ctx, op.NectereOp, maxRemoteDecisionTimeout+2*time.Second, func(runCtx context.Context) {
			if err := f.HandleDecisionEvalOp(runCtx, peerNum, callID, op); err != nil {
				log.Printf("[comlinkbridge/federation] decision eval op (peer=%.16s): %v", peerNum, err)
			}
		})
	case OpSpeculumExecResp:
		if err := f.HandleSpeculumExecOp(ctx, peerNum, ev.Call, op); err != nil {
			log.Printf("[comlinkbridge/federation] speculum exec response (peer=%.16s): %v", peerNum, err)
		}
	case OpSpeculumExecReq:
		callID := ev.Call
		f.dispatchInboundControlAsync(ctx, op.NectereOp, maxSpeculumExecTimeout+2*time.Second, func(runCtx context.Context) {
			if err := f.HandleSpeculumExecOp(runCtx, peerNum, callID, op); err != nil {
				log.Printf("[comlinkbridge/federation] speculum exec op (peer=%.16s): %v", peerNum, err)
			}
		})
	case OpComputeResp:
		if err := f.HandleComputeOp(ctx, peerNum, ev.Call, op); err != nil {
			log.Printf("[comlinkbridge/federation] compute response (peer=%.16s): %v", peerNum, err)
		}
	case OpComputeReq:
		callID := ev.Call
		if err := f.authorizeInboundComputeSync(peerNum, callID); err != nil {
			log.Printf("[comlinkbridge/federation] rejected inbound %s from peer %.16s call=%s: %v", op.NectereOp, peerNum, callID, err)
			return true
		}
		f.dispatchInboundControlAsync(ctx, op.NectereOp, maxComputeRPCTimeout+5*time.Second, func(runCtx context.Context) {
			if err := f.HandleComputeOp(runCtx, peerNum, callID, op); err != nil {
				log.Printf("[comlinkbridge/federation] compute op (peer=%.16s): %v", peerNum, err)
			}
		})
	case OpFabricaResp:
		if err := f.HandleFabricaOp(ctx, peerNum, ev.Call, op); err != nil {
			log.Printf("[comlinkbridge/federation] fabrica response (peer=%.16s): %v", peerNum, err)
		}
	case OpFabricaReserve, OpFabricaExtend, OpFabricaRelease, OpFabricaCapacity:
		callID := ev.Call
		f.dispatchInboundControlAsync(ctx, op.NectereOp, maxFabricaRPCTimeout+2*time.Second, func(runCtx context.Context) {
			if err := f.HandleFabricaOp(runCtx, peerNum, callID, op); err != nil {
				log.Printf("[comlinkbridge/federation] fabrica op %s (peer=%.16s): %v", op.NectereOp, peerNum, err)
			}
		})
	}
	return true
}

type asyncInboundKind uint8

const (
	asyncInboundWorkReport asyncInboundKind = iota + 1
	asyncInboundWitnessReview
	asyncInboundRepoProbe

	defaultAsyncInboundWorkConcurrency   = 16
	defaultAsyncInboundReviewConcurrency = 16
	defaultAsyncInboundProbeConcurrency  = 8
	defaultAsyncInboundWorkTimeout       = 2 * time.Minute
	defaultAsyncInboundReviewTimeout     = time.Minute
)

// EnableAsyncInbound moves blocking inbound work_report, witness_review, and
// repo_sync_probe handling off per-call dispatch shard goroutines onto bounded,
// non-dropping worker pools so control frames (heartbeats, repo_sync_heads,
// artifact_ack) are never head-of-line blocked.
func (f *PeerSessions) EnableAsyncInbound() {
	if f == nil {
		return
	}
	f.mu.lockInternal()
	defer f.mu.unlockInternal()
	if f.closed || f.asyncInboundCancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	f.asyncInboundSem = make(chan struct{}, defaultAsyncInboundWorkConcurrency)
	f.asyncReviewSem = make(chan struct{}, defaultAsyncInboundReviewConcurrency)
	f.asyncProbeSem = make(chan struct{}, defaultAsyncInboundProbeConcurrency)
	f.asyncInboundCtx = ctx
	f.asyncInboundCancel = cancel
}

func (f *PeerSessions) cancelAsyncInbound() {
	if f == nil {
		return
	}
	f.mu.lockInternal()
	cancel := f.asyncInboundCancel
	f.asyncInboundCancel = nil
	f.mu.unlockInternal()
	if cancel != nil {
		cancel()
	}
}

func (f *PeerSessions) runAsyncInbound(ctx context.Context, kind asyncInboundKind, timeout time.Duration, fn func(context.Context)) bool {
	if f == nil || fn == nil {
		return false
	}
	f.mu.lockInternal()
	var sem chan struct{}
	switch kind {
	case asyncInboundWorkReport:
		sem = f.asyncInboundSem
	case asyncInboundWitnessReview:
		sem = f.asyncReviewSem
	case asyncInboundRepoProbe:
		sem = f.asyncProbeSem
	}
	if sem == nil {
		f.mu.unlockInternal()
		fn(ctx)
		return true
	}
	if f.closed || f.asyncInboundCancel == nil {
		f.mu.unlockInternal()
		return false
	}
	bgCtx := f.asyncInboundCtx
	f.redialWG.Add(1)
	f.mu.unlockInternal()

	go func() {
		defer f.redialWG.Done()
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
		case <-bgCtx.Done():
			return
		}
		runCtx := bgCtx
		var cancel context.CancelFunc
		if timeout > 0 {
			runCtx, cancel = context.WithTimeout(bgCtx, timeout)
			defer cancel()
		}
		fn(runCtx)
	}()
	return true
}

func (f *PeerSessions) dispatchInboundControlAsync(parent context.Context, opName string, timeout time.Duration, fn func(context.Context)) {
	if f == nil || fn == nil {
		return
	}
	f.mu.Lock()
	closed := f.closed
	f.mu.Unlock()
	if closed {
		return
	}
	baseCtx := context.Background()
	if parent != nil {
		baseCtx = context.WithoutCancel(parent)
	}
	select {
	case inboundControlSem <- struct{}{}:
		go func() {
			defer func() { <-inboundControlSem }()
			runCtx, cancel := context.WithTimeout(baseCtx, timeout)
			defer cancel()
			fn(runCtx)
		}()
	default:
		total := inboundCtrlDropTotal.Add(1)
		now := time.Now().Unix()
		last := inboundCtrlDropLastUnix.Load()
		if total <= 5 || (now-last >= 10 && inboundCtrlDropLastUnix.CompareAndSwap(last, now)) {
			suppressed := inboundCtrlDropSuppr.Swap(0)
			if total <= 5 {
				inboundCtrlDropLastUnix.Store(now)
			}
			log.Printf("[comlinkbridge/federation] inbound control semaphore full; rejecting async op=%s (cap=%d total=%d suppressed=%d)", opName, cap(inboundControlSem), total, suppressed)
		} else {
			inboundCtrlDropSuppr.Add(1)
		}
	}
}

func (f *PeerSessions) isDuplicateMsg(peerNum, msgID string) bool {
	if msgID == "" {
		return false
	}
	return f.msgDedup.CheckAndRecord(peerNum + ":" + msgID)
}

func (f *PeerSessions) buildMetaLocked(peerNum, callID, msgID string) InboundMessageContext {
	meta := InboundMessageContext{
		PeerNumber: peerNum,
		CallID:     callID,
		MsgID:      msgID,
	}
	if c := f.circuits[peerNum]; c != nil {
		if c.peerPub != nil {
			cp := *c.peerPub
			meta.PeerPub = &cp
		}
		meta.PeerPubID = c.peerPubID
		meta.ProtoVersion = c.protoVersion
	}
	return meta
}

func (f *PeerSessions) handleCircuitDrop(ev Event) bool {
	f.mu.Lock()
	peerNum, ok := f.callToPeer[ev.Call]
	if !ok {
		f.mu.Unlock()
		return false
	}
	delete(f.callToPeer, ev.Call)
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return true
	}
	// If only the optional bulk lane dropped, fall back gracefully to single-lane primary callID.
	if c.bulkCallID != "" && ev.Call == c.bulkCallID {
		c.bulkCallID = ""
		c.bulkInbound = false
		c.bulkAnswered = false
		c.bulkConfirmed = false
		closeBulkAnswerChLocked(c)
		c.bulkDropAt = time.Now()
		f.mu.Unlock()
		return true
	}
	// If only a striped data lane or pending secondary lane dropped, keep primary circuit online.
	if f.removeDataLaneLocked(c, ev.Call) {
		f.publishPeerDirSnapshotLocked()
		f.mu.Unlock()
		return true
	}
	_ = f.clearAllDataLanesLocked(c)
	if c.bulkCallID != "" {
		delete(f.callToPeer, c.bulkCallID)
		c.bulkCallID = ""
		c.bulkInbound = false
		c.bulkAnswered = false
		c.bulkConfirmed = false
		closeBulkAnswerChLocked(c)
	}
	if c.helloTimer != nil {
		c.helloTimer.Stop()
		c.helloTimer = nil
	}
	droppedCallID := c.callID
	c.callID = ""
	resetHandshakeStateLocked(c)
	f.invalidateSyncedCommitsForPeer(peerNum)
	f.failPendingComputeRPCsLocked(peerNum, droppedCallID, ErrComputeCircuitClosed)
	f.failPendingArtifactRangeRPCsLocked(peerNum, droppedCallID, ErrArtifactRangeCircuitClosed)
	f.failPendingMidTaskTapers(peerNum, "circuit_dropped")

	isWSPeer := f.isWorkspacePeerLocked(peerNum)
	isComputePeer := f.isComputePeerLocked(peerNum)
	isAllowedWorker := f.hasAllowedWorkerLocked(peerNum)
	var onWSOffline func(string)
	if isWSPeer {
		onWSOffline = f.hooks.OnWorkspacePeerOffline
	}

	hasActiveWork := len(c.streams) > 0 || len(c.queuedOutbound) > 0 || isWSPeer || isComputePeer || isAllowedWorker
	if !hasActiveWork && c.inbound {
		delete(f.circuits, peerNum)
		f.publishPeerDirSnapshotLocked()
		snap, seq := f.buildPersistSnapshotLocked()
		f.mu.Unlock()
		f.persistSnapshot(snap, seq)
		return true
	}
	if !hasActiveWork {
		c.state = CircuitClosed
		delete(f.circuits, peerNum)
		f.publishPeerDirSnapshotLocked()
		snap, seq := f.buildPersistSnapshotLocked()
		f.mu.Unlock()
		f.persistSnapshot(snap, seq)
		return true
	}

	c.state = CircuitReconnecting
	if c.disconnectedAt.IsZero() {
		c.disconnectedAt = time.Now().UTC()
	}
	c.lastDropReason = normalizeDisconnectReason(ev.Type)
	shouldRedial := (!c.inbound || isWSPeer || isAllowedWorker) && !f.closed && !c.redialing
	if shouldRedial {
		f.startRedialLocked(c)
	}
	f.publishPeerDirSnapshotLocked()
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	if onWSOffline != nil {
		onWSOffline(peerNum)
	}
	if f.reassembler != nil {
		f.reassembler.MarkScopeResumed(peerNum)
	}
	f.outboundTransfers.MarkPeerResumed(peerNum)
	f.persistSnapshot(snap, seq)
	return true
}
