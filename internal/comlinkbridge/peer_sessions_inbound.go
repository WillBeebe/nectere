package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"runtime"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

var (
	packetRouterMu    sync.RWMutex
	packetRouters     = make(map[weak.Pointer[PeerSessions]]*PacketRouter)
	inboundControlSem = make(chan struct{}, 64)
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
	f.mu.Lock()
	client := f.client
	_, allowedParent := f.allowedParents[ev.From]
	_, allowedWorker := f.allowedWorkers[ev.From]
	_, allowedWS := f.workspacePeers[ev.From]
	existing := f.circuits[ev.From]
	bulkCandidate := f.canAcceptInboundBulkLaneLocked(existing, ev.Call)
	pendingLaneCandidate := !bulkCandidate && f.canAcceptInboundPendingLaneLocked(existing, ev.Call)
	bulkOnly := !allowedParent && !allowedWorker && !allowedWS && !allowedOperator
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

	nonce := generateRandomHex(32)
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
			protocols:  make(map[string]string),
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
	nonce := generateRandomHex(32)
	now := time.Now().UTC()

	c.answered = true
	c.boundClient = client
	c.state = CircuitHandshaking
	c.protoVersion = 0
	c.helloCallID = ev.Call
	c.helloNonce = nonce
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

	var op remoteOpMessage
	if ev.parsedOp != nil {
		op = *ev.parsedOp
	} else if err := json.Unmarshal([]byte(strings.TrimSpace(ev.Text)), &op); err != nil || op.NectereOp == "" {
		return true
	}
	if op.NectereOp == "" {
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
	case OpBackpressure:
		f.mu.Lock()
		fn := f.hooks.OnBackpressure
		f.mu.Unlock()
		if fn != nil {
			fn(ctx, peerNum, op.QueueDepth, op.Dropped)
		}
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
		f.dispatchInboundControlAsync(ctx, DefaultRemoteRPCTimeout+5*time.Second, func(runCtx context.Context) {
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
		f.dispatchInboundControlAsync(ctx, maxRemoteDecisionTimeout+2*time.Second, func(runCtx context.Context) {
			if err := f.HandleDecisionEvalOp(runCtx, peerNum, callID, op); err != nil {
				log.Printf("[comlinkbridge/federation] decision eval op (peer=%.16s): %v", peerNum, err)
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
		f.dispatchInboundControlAsync(ctx, maxComputeRPCTimeout+5*time.Second, func(runCtx context.Context) {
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
		f.dispatchInboundControlAsync(ctx, maxFabricaRPCTimeout+2*time.Second, func(runCtx context.Context) {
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

func (f *PeerSessions) runAsyncInbound(ctx context.Context, kind asyncInboundKind, timeout time.Duration, fn func(context.Context)) {
	if f == nil || fn == nil {
		return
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
		return
	}
	if f.closed || f.asyncInboundCancel == nil {
		f.mu.unlockInternal()
		return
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
}

func (f *PeerSessions) dispatchInboundControlAsync(parent context.Context, timeout time.Duration, fn func(context.Context)) {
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
		log.Printf("[comlinkbridge/federation] inbound control semaphore full; rejecting async op")
	}
}

func (f *PeerSessions) handleInboundPacketOp(ctx context.Context, peerNum, callID, rawText string, op remoteOpMessage) {
	router := f.PacketRouter()
	if router == nil {
		return
	}
	env, err := UnmarshalPacketEnvelope([]byte(rawText))
	if err != nil {
		telemetry.Default().Comlink.ObserveSentinelError(disconnectReasonMalformedJSON)
		log.Printf("[comlinkbridge/federation] rejected invalid packet op %q from %.16s: %v", op.NectereOp, peerNum, err)
		return
	}

	laneIdx := 0
	f.mu.Lock()
	if cur := f.circuits[peerNum]; cur != nil && cur.dataLaneByCall != nil {
		if lane := cur.dataLaneByCall[callID]; lane != nil {
			for idx, cand := range cur.dataLanes {
				if cand == lane {
					laneIdx = idx
					break
				}
			}
		}
	}
	f.mu.Unlock()

	msgID := env.MsgID
	if msgID == "" {
		msgID = op.MsgID
	}
	frame := MeshPacketFrame{
		Envelope:   env,
		MsgID:      msgID,
		OriginPeer: peerNum,
		FromPeer:   peerNum,
		Lane:       laneIdx,
		HopTTL:     DefaultMeshHopTTL,
		HopCount:   0,
		RoutePath:  []string{peerNum},
	}
	router.HandleDelivery(ctx, MeshPacketDelivery{
		FromPeer:   peerNum,
		Lane:       laneIdx,
		ReceivedAt: time.Now().UTC(),
		Frame:      frame,
	})
}

func (f *PeerSessions) handleHostHello(ctx context.Context, peerNum, callID, evFrom string, op remoteOpMessage) {
	if (op.ProtoVersion != ComlinkProtoV2 && op.ProtoVersion != ComlinkProtoV3) || op.DaemonPub == nil || op.DaemonPub.Validate() != nil || len(op.HelloNonce) < 16 {
		log.Printf("[comlinkbridge/federation] rejected malformed host_hello from %.16s", peerNum)
		return
	}
	pubID := op.DaemonPub.ID()

	// Verify signed nonce challenge binding peerNumber to peer's Ed25519 DaemonPub.
	// Accept either explicit sender binding or self-matching TargetNumber.
	opPin, hasOpAllow := f.operatorAllowEntry(peerNum)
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
	client := f.client
	f.mu.Unlock()

	if isInbound && !hasAllowEntry && !hasWorkerAllow && !hasWSAllow && !hasOpAllow {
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

	var replyRaw []byte
	var flushQueue []queuedOutbound
	var onCap func(context.Context, string, HostCapacity)
	var capSnap HostCapacity
	var hasCap bool
	var onWSOnline func(context.Context, string, string)
	var wsOnlinePubID string
	var triggerProfileRefresh bool
	var publishComputeCap bool
	baseCap := f.snapshotLocalCapacityOutsideLock()
	helloNow := f.computeNow()

	f.mu.Lock()
	c = f.circuits[peerNum]
	if c == nil || c.callID != callID {
		f.mu.Unlock()
		return
	}
	// If already pinned to another key on this circuit, fail closed.
	if c.peerPubID != "" && c.peerPubID != pubID {
		f.mu.Unlock()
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
		c.helloNonce = generateRandomHex(32)
		c.peerNonce = ""
		c.echoedPeer = false
		c.helloVerified = false
		c.helloSentAt = time.Now().UTC()
		if c.helloTimer != nil {
			c.helloTimer.Stop()
		}
		f.startHelloTimerLocked(c, callID)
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
	if len(op.Capabilities) > 0 || (op.Capacity != nil && len(op.Capacity.Capabilities) > 0) {
		var capCaps []string
		if op.Capacity != nil {
			capCaps = op.Capacity.Capabilities
		}
		c.peerCapabilities = mergeCapabilities(op.Capabilities, capCaps)
	}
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

	if !hasAllowEntry && !hasWorkerAllow && !hasWSAllow && !hasOpAllow {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return
	}
	if (hasAllowEntry && pin != "" && pubID != pin) || (hasWorkerAllow && wkPin != "" && pubID != wkPin) || (hasWSAllow && wsPin != "" && pubID != wsPin) || (hasOpAllow && opPin != "" && pubID != opPin) {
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
	var client *Client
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
		c.state = CircuitClosed
		delete(f.callToPeer, callID)
		delete(f.circuits, peerNum)
	}
	f.failPendingComputeRPCsLocked(peerNum, callID, ErrComputeCircuitClosed)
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
	var client *Client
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
		localCap.AcceptsSelf = acceptsPeer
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

func (f *PeerSessions) handleRepoSyncProbe(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.runAsyncInbound(ctx, asyncInboundRepoProbe, defaultRepoSyncProbeTimeout, func(runCtx context.Context) {
		f.mu.Lock()
		probeWithURIsFn := f.hooks.OnRepoSyncProbeWithURIs
		probeFn := f.hooks.OnRepoSyncProbe
		client := f.client
		f.mu.Unlock()

		var tips []string
		var t []string
		var err error
		if probeWithURIsFn != nil {
			t, err = probeWithURIsFn(runCtx, peerNum, op.RepoFingerprint, op.WorkspaceURIs)
		} else if probeFn != nil {
			t, err = probeFn(runCtx, peerNum, op.RepoFingerprint)
		}
		if err == nil {
			for _, sha := range t {
				if ValidateGitSHA(sha) == nil {
					tips = append(tips, sha)
					if len(tips) >= MaxRepoSyncTipsFromEnv() {
						break
					}
				}
			}
		}
		if client == nil {
			return
		}
		resp := remoteOpMessage{
			NectereOp:       OpRepoSyncHeads,
			ProtoVersion:    ComlinkProtoV2,
			MsgID:           newMsgID(),
			RepoFingerprint: op.RepoFingerprint,
			RepoTips:        tips,
			ProbeID:         op.ProbeID,
		}
		if raw, err := json.Marshal(resp); err == nil {
			_ = client.SayFrame(runCtx, callID, string(raw))
		}
	})
}

func (f *PeerSessions) handleRepoSyncHeads(op remoteOpMessage) {
	f.handleRepoSyncHeadsFromPeer("", op)
}

func (f *PeerSessions) handleRepoSyncHeadsFromPeer(peerNum string, op remoteOpMessage) {
	var valid []string
	for _, sha := range op.RepoTips {
		if ValidateGitSHA(sha) == nil {
			valid = append(valid, sha)
			if len(valid) >= MaxRepoSyncTipsFromEnv() {
				break
			}
		}
	}
	fp := strings.TrimSpace(op.RepoFingerprint)
	f.mu.Lock()
	ch := f.repoProbes[op.ProbeID]
	if ch == nil && peerNum != "" && fp != "" && len(valid) > 0 && f.repoProbeCacheTTL > 0 {
		if f.repoProbeCache == nil {
			f.repoProbeCache = make(map[string]repoProbeCacheEntry)
		}
		f.repoProbeCache[peerNum+"\x00"+fp] = repoProbeCacheEntry{
			tips:      append([]string(nil), valid...),
			fetchedAt: time.Now(),
		}
	}
	f.mu.Unlock()
	if ch != nil {
		select {
		case ch <- valid:
		default:
		}
	}
}

func (f *PeerSessions) isDuplicateMsg(peerNum, msgID string) bool {
	if msgID == "" {
		return false
	}
	return f.msgDedup.CheckAndRecord(peerNum + ":" + msgID)
}

func (f *PeerSessions) handleArtifactChunk(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	if op.Chunk == nil || f.reassembler == nil {
		return
	}
	ack, data, complete, err := f.reassembler.ReceiveScoped(peerNum, *op.Chunk)
	xferKey := scopedTransferKey(peerNum, op.Chunk.TransferID)
	f.mu.Lock()
	client := f.client
	onComplete := f.hooks.OnTransferComplete
	var pendingOps []pendingTransferOp
	if complete {
		f.completedXfers[xferKey] = &completedTransferEntry{
			kind:       op.Chunk.Kind,
			sha256Hex:  op.Chunk.TotalSHA256,
			memberName: normalizeMember(op.MemberName),
			data:       data,
			receivedAt: time.Now(),
		}
		pendingOps = f.pendingXferOps[xferKey]
		delete(f.pendingXferOps, xferKey)
	}
	f.mu.Unlock()

	if err != nil {
		log.Printf("[comlinkbridge/federation] chunk receive failed peer=%.16s transfer=%s: %v", peerNum, op.Chunk.TransferID, err)
	}
	// Emit OpArtifactAck only on terminal completion or error during normal streaming;
	// emitting per-chunk Missing lists [receivedUpTo..total-1] triggers O(2^N) retransmit
	// storms on large multi-chunk transfers. Resumable missing-chunk ACKs use BuildAckScoped
	// on circuit reconnect/resume.
	if client != nil && (complete || err != nil) {
		ackCallID := callID
		f.mu.Lock()
		if cur := f.circuits[peerNum]; cur != nil {
			if target := f.circuitCallForOpLocked(cur, OpArtifactAck); target != "" {
				ackCallID = target
			}
		}
		f.mu.Unlock()
		ackFrame := remoteOpMessage{
			NectereOp:    OpArtifactAck,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        newMsgID(),
			SwarmID:      op.SwarmID,
			MemberName:   op.MemberName,
			TaskName:     op.TaskName,
			Ack:          &ack,
		}
		if raw, mErr := json.Marshal(ackFrame); mErr == nil {
			_ = client.SayFrame(ctx, ackCallID, string(raw))
		}
	}
	if complete {
		if onComplete != nil {
			onComplete(ctx, peerNum, op.Chunk.TransferID, op.Chunk.Kind, op.Chunk.TotalSHA256, data)
		}
		for _, p := range pendingOps {
			switch p.op.NectereOp {
			case OpWorkReport:
				f.handleWorkReport(ctx, p.peerNumber, p.callID, p.op)
			case OpChildRollupReturn:
				f.handleChildRollupReturn(ctx, p.peerNumber, p.callID, p.op)
			case OpReviewRequest, OpChildSwarmDispatch, OpTaskDispatch:
				f.handleInboundParentOp(ctx, p.peerNumber, p.callID, p.op)
			}
		}
	}
}

func (f *PeerSessions) handleArtifactAck(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	if op.Ack == nil || op.Ack.TransferID == "" {
		return
	}
	f.mu.Lock()
	if cur := f.circuits[peerNum]; cur != nil {
		cur.seenArtifactAck.Store(true)
	}
	f.mu.Unlock()
	if op.Ack.Complete {
		if sum, ok := f.outboundTransfers.Complete(op.Ack.TransferID, peerNum); ok {
			observeChunkTransferTelemetry("outbound", sum.kind, sum.duration, sum.totalBytes, sum.chunkCount, sum.retransmitCount, sum.resumed, true)
		}
		return
	}
	if len(op.Ack.Missing) == 0 {
		if op.Ack.Error != "" {
			if sum, ok := f.outboundTransfers.Complete(op.Ack.TransferID, peerNum); ok {
				observeChunkTransferTelemetry("outbound", sum.kind, sum.duration, sum.totalBytes, sum.chunkCount, sum.retransmitCount, sum.resumed, false)
			}
		}
		return
	}
	frames, swarmID, memberName, taskName, ok := f.outboundTransfers.TakeRetransmitFrames(op.Ack.TransferID, peerNum, op.Ack.ReceivedUpTo, op.Ack.Missing)
	if !ok || len(frames) == 0 {
		return
	}
	f.mu.Lock()
	client := f.client
	closed := f.closed
	if client == nil || closed {
		f.mu.Unlock()
		return
	}
	f.redialWG.Add(1)
	f.mu.Unlock()

	// Stream retransmissions asynchronously so large ACKs never block NextEvent() draining.
	go func() {
		defer f.redialWG.Done()
		rCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer cancel()
		for i := range frames {
			f.mu.Lock()
			isClosed := f.closed
			targetCall := callID
			if cur := f.circuits[peerNum]; cur != nil {
				if resolved := f.circuitCallForOpLocked(cur, OpArtifactChunk); resolved != "" {
					targetCall = resolved
				}
			}
			f.mu.Unlock()
			if isClosed || rCtx.Err() != nil {
				return
			}
			fr := frames[i]
			msg := remoteOpMessage{
				NectereOp:    OpArtifactChunk,
				ProtoVersion: ComlinkProtoV2,
				MsgID:        newMsgID(),
				SwarmID:      swarmID,
				MemberName:   memberName,
				TaskName:     taskName,
				Chunk:        &fr,
			}
			if raw, err := json.Marshal(msg); err == nil {
				if err := client.SayFrame(rCtx, targetCall, string(raw)); err != nil {
					return
				}
			}
		}
	}()
}

func (f *PeerSessions) resolveAuthorizedStreamLocked(peerNum string, op remoteOpMessage) (swarmID, memberName string, ok bool) {
	c := f.circuits[peerNum]
	if c == nil {
		return "", "", false
	}
	authSet := f.authorizedStreams[peerNum]
	if op.SwarmID != "" && op.MemberName != "" {
		sk := streamKey{SwarmID: op.SwarmID, MemberName: normalizeMember(op.MemberName)}
		if _, authorized := authSet[sk]; authorized {
			return sk.SwarmID, sk.MemberName, true
		}
		return "", "", false
	}
	// Legacy v1 compatibility: omit swarm_id/member_name only when the circuit hosts exactly 1 authorized stream.
	if len(c.streams) == 1 {
		for sk := range c.streams {
			if op.SwarmID != "" && op.SwarmID != sk.SwarmID {
				return "", "", false
			}
			if op.MemberName != "" && normalizeMember(op.MemberName) != sk.MemberName {
				return "", "", false
			}
			if _, authorized := authSet[sk]; authorized {
				return sk.SwarmID, sk.MemberName, true
			}
		}
	}
	return "", "", false
}

func (f *PeerSessions) handleWorkReport(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	// OpWorkReport never supplies or mutates compute exchange quotes (authenticated
	// host_hello / host_capacity / host_heartbeat carry quotes). Strip ComputeQuote
	// immediately so neither direct nor queued/replayed WorkReports can inject or
	// overwrite a compute quote, while keeping ordinary non-compute stats compatible.
	if op.Capacity != nil && op.Capacity.ComputeQuote != nil {
		capNoQuote := cloneHostCapacity(*op.Capacity)
		capNoQuote.ComputeQuote = nil
		op.Capacity = &capNoQuote
	}
	f.mu.Lock()
	swarmID, memberName, authorized := f.resolveAuthorizedStreamLocked(peerNum, op)
	if !authorized {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/federation] rejected unauthorized work_report from %.16s for (%q, %q)", peerNum, op.SwarmID, op.MemberName)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	initCircuit := f.circuits[peerNum]
	initCallValid := callID != "" && initCircuit != nil && initCircuit.callID == callID && f.callToPeer[callID] == peerNum
	content := op.Content
	if op.ArtifactPacketRef != nil && content == "" {
		pktRef := *op.ArtifactPacketRef
		wantSHA := strings.TrimSpace(op.ArtifactSHA256)
		f.mu.Unlock()
		verified, vErr := f.fetchVerifiedInboundArtifact(ctx, peerNum, pktRef, wantSHA)
		if vErr != nil {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
			log.Printf("[comlinkbridge/federation] rejected work_report packet_mesh artifact from %.16s (swarm=%s task=%s): %v", peerNum, swarmID, op.TaskName, vErr)
			return
		}
		content = string(verified.Payload)
		f.mu.Lock()
		if f.closed || f.circuits[peerNum] == nil {
			f.mu.Unlock()
			return
		}
	}
	var artXferKey string
	if op.ArtifactTransferID != "" && content == "" {
		artXferKey = scopedTransferKey(peerNum, op.ArtifactTransferID)
		if xfer, ok := f.completedXfers[artXferKey]; ok {
			if op.ArtifactSHA256 != "" && xfer.sha256Hex != op.ArtifactSHA256 {
				f.mu.Unlock()
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				log.Printf("[comlinkbridge/federation] rejected work_report artifact digest mismatch from %.16s: got %s want %s", peerNum, xfer.sha256Hex, op.ArtifactSHA256)
				return
			}
			content = string(xfer.data)
		} else {
			queuedOp := op
			queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
			f.pendingXferOps[artXferKey] = append(f.pendingXferOps[artXferKey], pendingTransferOp{
				peerNumber: peerNum,
				callID:     callID,
				op:         queuedOp,
				receivedAt: time.Now(),
			})
			f.mu.Unlock()
			return
		}
	}
	var csXferKey string
	var csSpec *CodeSyncSpec
	var onCodeSync func(context.Context, InboundMessageContext, string, string, string, int, *CodeSyncSpec) error
	if op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone {
		if op.CodeSync.TransferID != "" {
			csXferKey = scopedTransferKey(peerNum, op.CodeSync.TransferID)
			csXfer, ok := f.completedXfers[csXferKey]
			if !ok {
				queuedOp := op
				queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
				f.pendingXferOps[csXferKey] = append(f.pendingXferOps[csXferKey], pendingTransferOp{
					peerNumber: peerNum,
					callID:     callID,
					op:         queuedOp,
					receivedAt: time.Now(),
				})
				f.mu.Unlock()
				return
			}
			if csXfer.memberName != "" && csXfer.memberName != memberName {
				f.mu.Unlock()
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
				log.Printf("[comlinkbridge/federation] rejected work_report cross-member code_sync transfer from %.16s (report=%s transfer=%s)", peerNum, memberName, csXfer.memberName)
				return
			}
			if err := verifyCompletedCodeSyncTransfer(csXfer, op.CodeSyncSHA256); err != nil {
				f.dropCompletedTransferIfOwnedLocked(csXferKey, memberName)
				f.dropCompletedTransferIfOwnedLocked(artXferKey, memberName)
				f.mu.Unlock()
				if errors.Is(err, ErrInvalidChunk) {
					telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk)
				} else {
					telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				}
				log.Printf("[comlinkbridge/federation] rejected work_report code_sync transfer from %.16s (task=%s): %v", peerNum, op.TaskName, err)
				return
			}
		}
		cp := *op.CodeSync
		csSpec = &cp
		onCodeSync = f.hooks.OnWorkReportCodeSync
	}
	if artXferKey != "" {
		f.dropCompletedTransferIfOwnedLocked(artXferKey, memberName)
	}
	if csXferKey != "" && onCodeSync == nil {
		f.dropCompletedTransferIfOwnedLocked(csXferKey, memberName)
	}
	var capSnap *HostCapacity
	var onCap func(context.Context, string, HostCapacity)
	var onTokenUsage func(context.Context, InboundMessageContext, string, string, map[string]uint64)
	var onTokenUsageDetail func(context.Context, InboundMessageContext, string, string, string, uint64, lsclient.TokenUsage)
	var tokenUsage map[string]uint64
	var usageDetail *lsclient.TokenUsage
	curCircuit := f.circuits[peerNum]
	originCallValid := initCallValid && callID != "" && curCircuit != nil && curCircuit.callID == callID && f.callToPeer[callID] == peerNum
	if op.Capacity != nil && originCallValid {
		cp := cloneHostCapacity(*op.Capacity)
		cp.ComputeQuote = nil
		capSnap = &cp
		onCap = f.hooks.OnHostCapacity
		if len(cp.TokenUsage) > 0 {
			tokenUsage = cp.TokenUsage
		}
	}
	if len(op.TokenUsage) > 0 {
		merged := make(map[string]uint64, len(tokenUsage)+len(op.TokenUsage))
		for k, v := range tokenUsage {
			merged[k] = v
		}
		for k, v := range op.TokenUsage {
			if v > merged[k] {
				merged[k] = v
			}
		}
		tokenUsage = merged
	}
	if op.UsageDetail != nil {
		usageDetail = cloneTokenUsage(op.UsageDetail)
		onTokenUsageDetail = f.hooks.OnRemoteTokenUsageDetail
		if len(tokenUsage) == 0 {
			if fallbackMap := tokenUsageDetailToMap(usageDetail); len(fallbackMap) > 0 {
				tokenUsage = fallbackMap
			}
		}
	}
	if len(tokenUsage) > 0 {
		onTokenUsage = f.hooks.OnRemoteTokenUsage
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	f.mu.Unlock()

	f.runAsyncInbound(ctx, asyncInboundWorkReport, defaultAsyncInboundWorkTimeout, func(runCtx context.Context) {
		targetTask := op.TaskName
		expectedGen := op.Generation
		if csSpec != nil && onCodeSync != nil {
			var preErr error
			if strings.TrimSpace(content) == "" {
				preErr = errors.New("content is required when reporting work with code_sync")
			} else if op.Attestation != nil && strings.TrimSpace(op.Attestation.MetadataHash) != "" {
				preErr = errors.New("attestation.metadata_hash is server-computed and cannot be supplied by caller")
			} else if !isValidRemoteWorkOutcome(op.Outcome) {
				preErr = fmt.Errorf("invalid work outcome %q", op.Outcome)
			}
			var canonicalTask string
			var liveGen uint64
			if preErr == nil {
				canonicalTask, liveGen, preErr = f.authorizeWorkReportCodeSync(swarmID, memberName, op.TaskName, op.Generation, csSpec)
			}
			if preErr != nil {
				if csSpec.TransferID != "" {
					f.dropCompletedTransferIfOwned(peerNum, csSpec.TransferID, memberName)
				}
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
				log.Printf("[comlinkbridge/federation] rejected unauthorized/stale work_report code_sync from %.16s (%s/%s wire_gen=%d): %v",
					peerNum, memberName, op.TaskName, op.Generation, preErr)
				return
			}
			targetTask = canonicalTask
			expectedGen = liveGen
			if err := onCodeSync(runCtx, meta, swarmID, memberName, canonicalTask, int(liveGen), csSpec); err != nil {
				if csSpec.TransferID != "" {
					f.dropCompletedTransferIfOwned(peerNum, csSpec.TransferID, memberName)
				}
				log.Printf("[comlinkbridge/federation] OnWorkReportCodeSync(%s/%s gen=%d): %v", memberName, canonicalTask, liveGen, err)
				return
			}
		}

		var capApplied bool
		if (capSnap != nil || op.AcceptsSelf != nil) && originCallValid {
			wrNow := f.computeNow()
			f.mu.Lock()
			c := f.circuits[peerNum]
			if c != nil && c.callID == callID && f.callToPeer[callID] == peerNum {
				if op.AcceptsSelf != nil {
					c.peerAcceptsSelfKnown = true
					c.peerAcceptsSelf = *op.AcceptsSelf
				} else if capSnap != nil && capSnap.AcceptsSelf {
					c.peerAcceptsSelfKnown = true
					c.peerAcceptsSelf = true
				}
				if capSnap != nil {
					prevCap := cloneHostCapacity(c.capacity)
					incoming := cloneHostCapacity(*capSnap)
					if !prevCap.UpdatedAt.IsZero() && !incoming.UpdatedAt.IsZero() && incoming.UpdatedAt.Before(prevCap.UpdatedAt) {
						// Ignore older/delayed same-call capacity snapshot without
						// mutating c.capacity or c.computeQuoteUpdatedAt.
					} else {
						// Preserve any existing live (non-expired, non-stale) compute quote;
						// WorkReport only updates ordinary non-compute host capacity stats.
						f.applyIncomingComputeQuoteLocked(c, peerNum, callID, &incoming, wrNow, false)
						if c.hasCapacitySample {
							applyCapacityEMA(&incoming, prevCap)
						}
						if incoming.RTTMs == 0 {
							incoming.RTTMs = prevCap.RTTMs
						}
						if c.peerAcceptsSelfKnown {
							incoming.AcceptsSelf = c.peerAcceptsSelf
						}
						incoming.UpdatedAt = wrNow
						c.capacity = incoming
						c.hasCapacitySample = true
						cp := cloneHostCapacity(c.capacity)
						cp.ComputeQuote = nil
						capSnap = &cp
						capApplied = true
					}
				} else if c.peerAcceptsSelfKnown {
					c.capacity.AcceptsSelf = c.peerAcceptsSelf
				}
			}
			f.mu.Unlock()
		}
		if capApplied && onCap != nil && capSnap != nil {
			onCap(runCtx, peerNum, *capSnap)
		}
		if onTokenUsage != nil && len(tokenUsage) > 0 {
			onTokenUsage(runCtx, meta, swarmID, memberName, tokenUsage)
		}
		if onTokenUsageDetail != nil && usageDetail != nil {
			onTokenUsageDetail(runCtx, meta, swarmID, memberName, targetTask, expectedGen, *usageDetail)
		}
		submitted := f.operations.submitWorkReport(swarmID, memberName, targetTask, content, op, expectedGen)
		if submitted {
			f.mu.lockInternal()
			clearedRecs := f.operations.completeDispatches(swarmID, memberName, expectedGen, op.TaskName, targetTask)
			var snap persistedFederationState
			var seq uint64
			if len(clearedRecs) > 0 {
				snap, seq = f.buildPersistSnapshotLocked()
			}
			f.mu.unlockInternal()
			if len(clearedRecs) == 1 {
				f.persistDispatchPointOrSnapshot(clearedRecs[0], true, snap, seq)
			} else if len(clearedRecs) > 1 {
				f.persistSnapshot(snap, seq)
			}
		}
	})
}

func (f *PeerSessions) handleTaskProgress(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	if op.TaskProgress == nil {
		return
	}
	f.mu.Lock()
	swarmID, memberName, authorized := f.resolveAuthorizedStreamLocked(peerNum, op)
	if !authorized {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/federation] rejected unauthorized task_progress from %.16s for (%q, %q)", peerNum, op.SwarmID, op.MemberName)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	hook := f.hooks.OnTaskProgress
	f.mu.Unlock()

	if hook == nil {
		return
	}
	prog := cloneRemoteTaskProgress(*op.TaskProgress)
	prog.SwarmID = swarmID
	prog.MemberName = memberName
	if prog.TaskName == "" {
		prog.TaskName = strings.TrimSpace(op.TaskName)
	}
	if prog.Generation == 0 {
		prog.Generation = op.Generation
	}
	f.dispatchInboundControlAsync(ctx, defaultMidTaskTaperRPCTimeout+3*time.Second, func(runCtx context.Context) {
		hook(runCtx, meta, prog)
	})
}

func (f *PeerSessions) handleMidTaskTaper(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.mu.Lock()
	pin, allowed := f.allowedParents[peerNum]
	c := f.circuits[peerNum]
	if !allowed || c == nil {
		f.mu.Unlock()
		if !allowed {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		}
		log.Printf("[comlinkbridge/federation] rejected inbound %s from non-allowlisted peer %.16s", op.NectereOp, peerNum)
		return
	}
	if pin != "" && (!c.helloVerified || c.peerPubID != pin) {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected inbound %s from peer %.16s lacking verified Ed25519 key pin", op.NectereOp, peerNum)
		return
	}
	if c.protoVersion == ComlinkProtoV1 {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		log.Printf("[comlinkbridge/federation] rejected v2-only op %s on v1 circuit %.16s", op.NectereOp, peerNum)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	hook := f.hooks.OnMidTaskTaper
	f.mu.Unlock()

	if hook != nil {
		f.dispatchInboundControlAsync(ctx, defaultMidTaskTaperRPCTimeout+3*time.Second, func(runCtx context.Context) {
			if err := hook(runCtx, meta, op); err != nil {
				log.Printf("[comlinkbridge/federation] OnMidTaskTaper(peer=%.16s swarm=%s member=%s task=%s): %v",
					peerNum, op.SwarmID, op.MemberName, op.TaskName, err)
			}
		})
		return
	}
	if op.MidTaskTaper != nil && strings.TrimSpace(op.MidTaskTaper.RequestID) != "" {
		ack := MidTaskTaperAck{
			RequestID:  strings.TrimSpace(op.MidTaskTaper.RequestID),
			SwarmID:    nonEmptyString(strings.TrimSpace(op.MidTaskTaper.SwarmID), strings.TrimSpace(op.SwarmID)),
			MemberName: normalizeMember(nonEmptyString(op.MidTaskTaper.MemberName, op.MemberName)),
			TaskName:   nonEmptyString(strings.TrimSpace(op.MidTaskTaper.TaskName), strings.TrimSpace(op.TaskName)),
			Generation: op.MidTaskTaper.Generation,
			Switched:   false,
			Skipped:    true,
			Reason:     "no_handler",
		}
		f.dispatchInboundControlAsync(ctx, 5*time.Second, func(runCtx context.Context) {
			_ = f.SendMidTaskTaperAck(runCtx, peerNum, ack)
		})
	}
}

func (f *PeerSessions) handleMidTaskTaperAck(peerNum string, op remoteOpMessage) {
	if op.MidTaskTaperAck == nil {
		return
	}
	reqID := strings.TrimSpace(op.MidTaskTaperAck.RequestID)
	if reqID == "" {
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		return
	}
	f.midTaskMu.Lock()
	entry, ok := f.midTaskPending[reqID]
	if !ok {
		f.midTaskMu.Unlock()
		return
	}
	if entry.peerNum != peerNum {
		f.midTaskMu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/federation] rejected cross-peer mid_task_taper_ack from %.16s (want %.16s)", peerNum, entry.peerNum)
		return
	}
	delete(f.midTaskPending, reqID)
	f.midTaskMu.Unlock()

	ack := cloneMidTaskTaperAck(*op.MidTaskTaperAck)
	select {
	case entry.ch <- ack:
	default:
	}
}

func (f *PeerSessions) handleWitnessReview(ctx context.Context, peerNum, _ string, op remoteOpMessage) {
	f.mu.Lock()
	swarmID, memberName, authorized := f.resolveAuthorizedStreamLocked(peerNum, op)
	f.mu.Unlock()
	if !authorized {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/federation] rejected unauthorized witness_review from %.16s for (%q, %q)", peerNum, op.SwarmID, op.MemberName)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		return
	}
	f.runAsyncInbound(ctx, asyncInboundWitnessReview, defaultAsyncInboundReviewTimeout, func(runCtx context.Context) {
		if op.ArtifactPacketRef != nil && strings.TrimSpace(op.Assessment) == "" {
			verified, err := f.fetchVerifiedInboundArtifact(runCtx, peerNum, *op.ArtifactPacketRef, op.ArtifactSHA256)
			if err != nil {
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				log.Printf("[comlinkbridge/federation] rejected witness_review packet_mesh artifact from %.16s (swarm=%s task=%s): %v", peerNum, swarmID, op.TaskName, err)
				return
			}
			op.Assessment = string(verified.Payload)
		}
		f.operations.submitWitnessReview(swarmID, memberName, op)
	})
}

func (f *PeerSessions) fetchVerifiedInboundArtifact(ctx context.Context, peerNum string, ref RemoteArtifactPacketRef, expectedSHA string) (VerifiedRemoteArtifactPacket, error) {
	if f == nil {
		return VerifiedRemoteArtifactPacket{}, errors.New("comlinkbridge: nil PeerSessions")
	}
	fetcher := f.PacketMeshFetcher()
	if fetcher == nil {
		return VerifiedRemoteArtifactPacket{}, ErrPacketSpillUnavailable
	}
	expectedPub := f.peerDaemonPublicKey(peerNum)
	verified, err := FetchVerifiedRemoteArtifactPacket(ctx, FetchVerifiedRemoteArtifactPacketRequest{
		Fetcher:           fetcher,
		Ref:               ref,
		ExpectedAuthorPub: expectedPub,
		MaxBytes:          f.maxTransferBytes,
	})
	if err != nil {
		return VerifiedRemoteArtifactPacket{}, err
	}
	if want := strings.TrimSpace(expectedSHA); want != "" && !strings.EqualFold(verified.Ref.TotalSHA256, want) {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: artifact digest %s != expected %s", ErrPacketDigest, verified.Ref.TotalSHA256, want)
	}
	return verified, nil
}

func (f *PeerSessions) handleAccordVoteSubmit(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.mu.Lock()
	swarmID, memberName, authorized := f.resolveAuthorizedStreamLocked(peerNum, op)
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	hook := f.hooks.OnAccordVoteSubmit
	f.mu.Unlock()
	if !authorized {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/federation] rejected unauthorized accord_vote_submit from %.16s for (%q, %q)", peerNum, op.SwarmID, op.MemberName)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		return
	}
	if hook != nil {
		if err := hook(ctx, meta, swarmID, memberName, op.GateID, op.OptionID, op.Rationale, op.Payload); err != nil {
			log.Printf("[comlinkbridge/federation] OnAccordVoteSubmit(%s/%s): %v", memberName, op.GateID, err)
		}
	}
}

func (f *PeerSessions) handleInboundParentOp(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.mu.Lock()
	pin, allowed := f.allowedParents[peerNum]
	c := f.circuits[peerNum]
	if !allowed || c == nil {
		f.mu.Unlock()
		if !allowed {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		}
		log.Printf("[comlinkbridge/federation] rejected inbound %s from non-allowlisted peer %.16s", op.NectereOp, peerNum)
		return
	}
	if pin != "" && (!c.helloVerified || c.peerPubID != pin) {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected inbound %s from peer %.16s lacking verified Ed25519 key pin", op.NectereOp, peerNum)
		return
	}
	if (op.NectereOp == OpChildSwarmDispatch || op.NectereOp == OpChildSwarmPrune) && c.protoVersion == ComlinkProtoV1 {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		log.Printf("[comlinkbridge/federation] rejected v2-only op %s on v1 circuit %.16s", op.NectereOp, peerNum)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	if op.NectereOp == OpChildSwarmDispatch || op.NectereOp == OpTaskDispatch || op.NectereOp == OpReviewRequest {
		for _, csReq := range collectInboundCodeSyncTransfers(op) {
			xferKey := scopedTransferKey(peerNum, csReq.transferID)
			csXfer, ok := f.completedXfers[xferKey]
			if !ok {
				queuedOp := op
				queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
				f.pendingXferOps[xferKey] = append(f.pendingXferOps[xferKey], pendingTransferOp{
					peerNumber: peerNum,
					callID:     callID,
					op:         queuedOp,
					receivedAt: time.Now(),
				})
				f.mu.Unlock()
				return
			}
			if err := verifyCompletedCodeSyncTransfer(csXfer, csReq.wantSHA); err != nil {
				delete(f.completedXfers, xferKey)
				f.mu.Unlock()
				if errors.Is(err, ErrInvalidChunk) {
					telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk)
				} else {
					telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				}
				log.Printf("[comlinkbridge/federation] rejected %s code_sync transfer from %.16s: %v", op.NectereOp, peerNum, err)
				return
			}
		}
	}
	if op.NectereOp == OpReviewRequest && op.ArtifactTransferID != "" && op.ArtifactPreview == "" {
		xferKey := scopedTransferKey(peerNum, op.ArtifactTransferID)
		if xfer, ok := f.completedXfers[xferKey]; ok {
			if op.ArtifactSHA256 != "" && xfer.sha256Hex != op.ArtifactSHA256 {
				f.mu.Unlock()
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				log.Printf("[comlinkbridge/federation] rejected review_request artifact digest mismatch from %.16s: got %s want %s", peerNum, xfer.sha256Hex, op.ArtifactSHA256)
				return
			}
			op.ArtifactPreview = string(xfer.data)
			delete(f.completedXfers, xferKey)
		} else {
			queuedOp := op
			queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
			f.pendingXferOps[xferKey] = append(f.pendingXferOps[xferKey], pendingTransferOp{
				peerNumber: peerNum,
				callID:     callID,
				op:         queuedOp,
				receivedAt: time.Now(),
			})
			f.mu.Unlock()
			return
		}
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	hooks := f.hooks
	f.mu.Unlock()

	switch op.NectereOp {
	case OpTaskDispatchBatch:
		for _, subOp := range op.BatchOps {
			subOp.NectereOp = OpTaskDispatch
			if subOp.ProtoVersion == 0 {
				subOp.ProtoVersion = op.ProtoVersion
			}
			f.handleInboundParentOp(ctx, peerNum, callID, subOp)
		}
	case OpTaskDispatch:
		if hooks.OnTaskDispatch != nil {
			if err := hooks.OnTaskDispatch(ctx, meta, op); err != nil {
				log.Printf("[comlinkbridge/federation] OnTaskDispatch(peer=%.16s swarm=%s member=%s task=%s): %v", peerNum, op.SwarmID, op.MemberName, op.TaskName, err)
			}
		}
	case OpReviewRequest:
		if hooks.OnReviewRequest != nil {
			if err := hooks.OnReviewRequest(ctx, meta, op); err != nil {
				log.Printf("[comlinkbridge/federation] OnReviewRequest(peer=%.16s swarm=%s member=%s task=%s): %v", peerNum, op.SwarmID, op.MemberName, op.TaskName, err)
			}
		}
	case OpTaskCancel:
		if hooks.OnTaskCancel != nil {
			if err := hooks.OnTaskCancel(ctx, meta, op); err != nil {
				log.Printf("[comlinkbridge/federation] OnTaskCancel(peer=%.16s swarm=%s member=%s task=%s gen=%d): %v", peerNum, op.SwarmID, op.MemberName, op.TaskName, op.Generation, err)
			}
		}
	case OpChildSwarmDispatch:
		if hooks.OnChildSwarmDispatch != nil {
			if err := hooks.OnChildSwarmDispatch(ctx, meta, op.SwarmID, op.ParentTaskName, op.ChildSwarmID, op.DelegationGrantRaw, op.BlackboardSeedRaw, op.CodeSync); err != nil {
				log.Printf("[comlinkbridge/federation] OnChildSwarmDispatch(peer=%.16s swarm=%s child=%s): %v", peerNum, op.SwarmID, op.ChildSwarmID, err)
			}
		}
	case OpChildSwarmPrune:
		if hooks.OnChildSwarmPrune != nil {
			if err := hooks.OnChildSwarmPrune(ctx, meta, op.SwarmID, op.ChildSwarmID, op.Reason); err != nil {
				log.Printf("[comlinkbridge/federation] OnChildSwarmPrune(peer=%.16s swarm=%s child=%s): %v", peerNum, op.SwarmID, op.ChildSwarmID, err)
			}
		}
	case OpAccordVoteRequest:
		if hooks.OnAccordVoteRequest != nil {
			if err := hooks.OnAccordVoteRequest(ctx, meta, op.SwarmID, op.MemberName, op.GateID, op.Payload); err != nil {
				log.Printf("[comlinkbridge/federation] OnAccordVoteRequest(peer=%.16s swarm=%s member=%s gate=%s): %v", peerNum, op.SwarmID, op.MemberName, op.GateID, err)
			}
		}
	case OpBoardDelta:
		if hooks.OnBoardDelta != nil {
			if err := hooks.OnBoardDelta(ctx, meta, op.SwarmID, op.BoardDelta); err != nil {
				log.Printf("[comlinkbridge/federation] OnBoardDelta(peer=%.16s swarm=%s): %v", peerNum, op.SwarmID, err)
			}
		}
	}
}

func (f *PeerSessions) handleBlackboardPromote(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return
	}
	if c.protoVersion != ComlinkProtoV2 {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		log.Printf("[comlinkbridge/federation] rejected v2-only op %s on protoVersion=%d circuit %.16s", op.NectereOp, c.protoVersion, peerNum)
		return
	}
	pin, allowedParent := f.allowedParents[peerNum]
	wkPin, allowedWorker := f.allowedWorkers[peerNum]
	if c.inbound && !allowedParent && !allowedWorker {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		log.Printf("[comlinkbridge/federation] rejected inbound %s from non-allowlisted peer %.16s", op.NectereOp, peerNum)
		return
	}
	if (pin != "" && (!c.helloVerified || c.peerPubID != pin)) || (wkPin != "" && (!c.helloVerified || c.peerPubID != wkPin)) {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected %s from peer %.16s lacking verified Ed25519 key pin", op.NectereOp, peerNum)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	meta.ChildSwarmID = op.ChildSwarmID
	hook := f.hooks.OnBlackboardPromote
	f.mu.Unlock()

	if hook != nil {
		if err := hook(ctx, meta, op.SwarmID, op.BlackboardEntryRaw); err != nil {
			log.Printf("[comlinkbridge/federation] OnBlackboardPromote(%s): %v", op.SwarmID, err)
		}
	}
}

func (f *PeerSessions) handleChildRollupReturn(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return
	}
	if c.protoVersion != ComlinkProtoV2 {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		log.Printf("[comlinkbridge/federation] rejected v2-only op %s on protoVersion=%d circuit %.16s", op.NectereOp, c.protoVersion, peerNum)
		return
	}
	pin, allowedParent := f.allowedParents[peerNum]
	wkPin, allowedWorker := f.allowedWorkers[peerNum]
	if c.inbound && !allowedParent && !allowedWorker {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		log.Printf("[comlinkbridge/federation] rejected inbound %s from non-allowlisted peer %.16s", op.NectereOp, peerNum)
		return
	}
	if (pin != "" && (!c.helloVerified || c.peerPubID != pin)) || (wkPin != "" && (!c.helloVerified || c.peerPubID != wkPin)) {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected %s from peer %.16s lacking verified Ed25519 key pin", op.NectereOp, peerNum)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	var archiveBytes []byte
	var archiveXferKey string
	if op.ProofArchiveTransferID != "" {
		archiveXferKey = scopedTransferKey(peerNum, op.ProofArchiveTransferID)
		if xfer, ok := f.completedXfers[archiveXferKey]; ok {
			if op.ProofArchiveSHA256 != "" && xfer.sha256Hex != op.ProofArchiveSHA256 {
				f.mu.Unlock()
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				log.Printf("[comlinkbridge/federation] rejected child_rollup_return archive digest mismatch from %.16s", peerNum)
				return
			}
			archiveBytes = xfer.data
		} else {
			queuedOp := op
			queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
			f.pendingXferOps[archiveXferKey] = append(f.pendingXferOps[archiveXferKey], pendingTransferOp{
				peerNumber: peerNum,
				callID:     callID,
				op:         queuedOp,
				receivedAt: time.Now(),
			})
			f.mu.Unlock()
			return
		}
	}
	if op.CodeSync != nil && op.CodeSync.TransferID != "" {
		csKey := scopedTransferKey(peerNum, op.CodeSync.TransferID)
		if _, ok := f.completedXfers[csKey]; !ok {
			queuedOp := op
			queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
			f.pendingXferOps[csKey] = append(f.pendingXferOps[csKey], pendingTransferOp{
				peerNumber: peerNum,
				callID:     callID,
				op:         queuedOp,
				receivedAt: time.Now(),
			})
			f.mu.Unlock()
			return
		}
	}
	if archiveXferKey != "" {
		delete(f.completedXfers, archiveXferKey)
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	meta.ChildSwarmID = op.ChildSwarmID
	meta.ProofArchiveSHA256 = op.ProofArchiveSHA256
	hook := f.hooks.OnChildRollupReturn
	f.mu.Unlock()

	if hook != nil {
		if err := hook(ctx, meta, op.SwarmID, op.ParentTaskName, op.ChildSwarmID, op.RollupRaw, archiveBytes, op.CodeSync); err != nil {
			log.Printf("[comlinkbridge/federation] OnChildRollupReturn(%s): %v", op.ChildSwarmID, err)
		} else if err := f.operations.acknowledgeRemoteChild(peerNum, op.SwarmID, op.ChildSwarmID, op.RollupRaw); err != nil {
			log.Printf("[comlinkbridge/federation] child receipt journal: %v", err)
		}
	}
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
