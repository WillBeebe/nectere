package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

const defaultMidTaskTaperRPCTimeout = 12 * time.Second

type pendingMidTaskTaper struct {
	ch      chan MidTaskTaperAck
	peerNum string
}

// SetOnTaskProgress installs or clears the OpTaskProgress callback without
// replacing other installed FederationHooks.
func (f *PeerSessions) SetOnTaskProgress(fn func(ctx context.Context, meta InboundMessageContext, progress RemoteTaskProgress)) {
	if f == nil {
		return
	}
	f.mu.Lock()
	f.hooks.OnTaskProgress = fn
	f.mu.Unlock()
}

func (f *PeerSessions) failPendingMidTaskTapers(peerNum, reason string) {
	if f == nil {
		return
	}
	f.midTaskMu.Lock()
	defer f.midTaskMu.Unlock()
	for reqID, ent := range f.midTaskPending {
		if peerNum != "" && ent.peerNum != peerNum {
			continue
		}
		delete(f.midTaskPending, reqID)
		select {
		case ent.ch <- MidTaskTaperAck{
			RequestID: reqID,
			Switched:  false,
			Skipped:   true,
			Reason:    reason,
		}:
		default:
		}
	}
}

// SendTaskProgress transmits a best-effort OpTaskProgress frame from a remote
// worker daemon to its parent swarm host over the active v2/v3 control lane.
// Stale progress frames are never durably queued when the circuit is offline.
func (f *PeerSessions) SendTaskProgress(ctx context.Context, peer string, progress RemoteTaskProgress) error {
	if f == nil || f.InitializationError() != nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return nil
	}
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	client := f.client
	c := f.circuits[peer]
	peerNum := peer
	f.mu.Unlock()

	if c == nil && client != nil && !numberBase36Regex.MatchString(peer) {
		if resolved, err := client.ResolvePeerNumber(ctx, peer); err == nil && strings.TrimSpace(resolved) != "" {
			peerNum = strings.TrimSpace(resolved)
		}
	}

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	client = f.client
	c = f.circuits[peerNum]
	if client == nil || c == nil || c.state != CircuitOnline || !c.answered || c.callID == "" || c.protoVersion == ComlinkProtoV1 {
		f.mu.Unlock()
		return nil
	}
	callID := c.callID
	protoVer := c.protoVersion
	if protoVer == 0 {
		protoVer = ComlinkProtoV2
	}
	f.mu.Unlock()

	progCopy := cloneRemoteTaskProgress(progress)
	progCopy.SwarmID = strings.TrimSpace(progCopy.SwarmID)
	progCopy.MemberName = normalizeMember(progCopy.MemberName)
	progCopy.TaskName = strings.TrimSpace(progCopy.TaskName)

	op := remoteOpMessage{
		NectereOp:    OpTaskProgress,
		ProtoVersion: protoVer,
		MsgID:        newMsgID(),
		SwarmID:      progCopy.SwarmID,
		MemberName:   progCopy.MemberName,
		TaskName:     progCopy.TaskName,
		Generation:   progCopy.Generation,
		TaskProgress: &progCopy,
	}
	raw, err := json.Marshal(op)
	if err != nil {
		return err
	}
	if ShouldChunkFrame(raw) {
		progCopy.RecentSteps = nil
		progCopy.LastReplyExcerpt = ""
		raw, err = json.Marshal(op)
		if err != nil || ShouldChunkFrame(raw) {
			return nil
		}
	}
	return f.sendCoordination(ctx, client, callID, raw)
}

// SendMidTaskTaperAck transmits a correlated OpMidTaskTaperAck frame back to
// the requesting parent peer over the active control lane.
func (f *PeerSessions) SendMidTaskTaperAck(ctx context.Context, peer string, ack MidTaskTaperAck) error {
	if f == nil || f.InitializationError() != nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return nil
	}
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	client := f.client
	c := f.circuits[peer]
	peerNum := peer
	f.mu.Unlock()

	if c == nil && client != nil && !numberBase36Regex.MatchString(peer) {
		if resolved, err := client.ResolvePeerNumber(ctx, peer); err == nil && strings.TrimSpace(resolved) != "" {
			peerNum = strings.TrimSpace(resolved)
		}
	}

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return nil
	}
	client = f.client
	c = f.circuits[peerNum]
	if client == nil || c == nil || c.state != CircuitOnline || !c.answered || c.callID == "" || c.protoVersion == ComlinkProtoV1 {
		f.mu.Unlock()
		return nil
	}
	callID := c.callID
	protoVer := c.protoVersion
	if protoVer == 0 {
		protoVer = ComlinkProtoV2
	}
	f.mu.Unlock()

	ackCopy := cloneMidTaskTaperAck(ack)
	ackCopy.RequestID = strings.TrimSpace(ackCopy.RequestID)
	ackCopy.SwarmID = strings.TrimSpace(ackCopy.SwarmID)
	ackCopy.MemberName = normalizeMember(ackCopy.MemberName)
	ackCopy.TaskName = strings.TrimSpace(ackCopy.TaskName)

	op := remoteOpMessage{
		NectereOp:       OpMidTaskTaperAck,
		ProtoVersion:    protoVer,
		MsgID:           newMsgID(),
		SwarmID:         ackCopy.SwarmID,
		MemberName:      ackCopy.MemberName,
		TaskName:        ackCopy.TaskName,
		Generation:      ackCopy.Generation,
		MidTaskTaperAck: &ackCopy,
	}
	raw, err := json.Marshal(op)
	if err != nil {
		return err
	}
	if ShouldChunkFrame(raw) {
		ackCopy.Error = truncateRunes(ackCopy.Error, 256)
		ackCopy.Reason = truncateRunes(ackCopy.Reason, 128)
		raw, err = json.Marshal(op)
		if err != nil || ShouldChunkFrame(raw) {
			return ErrFrameTooLarge
		}
	}
	return f.sendCoordination(ctx, client, callID, raw)
}

// SendMidTaskTaper sends a correlated OpMidTaskTaper command to peerNum and
// awaits its OpMidTaskTaperAck with a bounded fail-open timeout. Input
// validation errors return a non-nil error; offline, unverified, unsupported,
// or timed-out peers fail open with Switched=false, Skipped=true, and err=nil.
func (f *PeerSessions) SendMidTaskTaper(ctx context.Context, peerNum string, req MidTaskTaperRequest) (MidTaskTaperAck, error) {
	req.RequestID = strings.TrimSpace(req.RequestID)
	if req.RequestID == "" {
		req.RequestID = "taper-" + generateRandomHex(12)
	}
	req.SwarmID = strings.TrimSpace(req.SwarmID)
	req.MemberName = normalizeMember(req.MemberName)
	req.TaskName = strings.TrimSpace(req.TaskName)
	req.TargetModelEnum = strings.TrimSpace(req.TargetModelEnum)

	failOpen := func(reason, errText string) (MidTaskTaperAck, error) {
		return MidTaskTaperAck{
			RequestID:  req.RequestID,
			SwarmID:    req.SwarmID,
			MemberName: req.MemberName,
			TaskName:   req.TaskName,
			Generation: req.Generation,
			Switched:   false,
			Skipped:    true,
			Reason:     reason,
			Error:      errText,
		}, nil
	}

	if req.SwarmID == "" || req.MemberName == "" || req.TaskName == "" || req.Generation == 0 || req.TargetModelEnum == "" {
		valErr := errors.New("comlinkbridge: mid_task_taper requires swarm_id, member_name, task_name, generation, and target_model_enum")
		return MidTaskTaperAck{
			RequestID:  req.RequestID,
			SwarmID:    req.SwarmID,
			MemberName: req.MemberName,
			TaskName:   req.TaskName,
			Generation: req.Generation,
			Switched:   false,
			Skipped:    true,
			Reason:     "invalid_request",
			Error:      valErr.Error(),
		}, valErr
	}
	if isBlankSupplied(req.PolicySHA) {
		valErr := errors.New("comlinkbridge: mid_task_taper policy_sha must not be blank when supplied")
		return MidTaskTaperAck{
			RequestID:        req.RequestID,
			SwarmID:          req.SwarmID,
			MemberName:       req.MemberName,
			TaskName:         req.TaskName,
			Generation:       req.Generation,
			Switched:         false,
			Skipped:          true,
			Reason:           "policy_sha_invalid",
			IneligibleReason: "policy_sha_invalid",
			MixedChain:       req.MixedChain,
			EligibilityStale: true,
			Error:            valErr.Error(),
		}, valErr
	}
	if f == nil {
		return failOpen("transport_unavailable", "comlink federation bridge unavailable")
	}
	if err := f.InitializationError(); err != nil {
		return failOpen("transport_unavailable", err.Error())
	}

	if ctx == nil {
		ctx = context.Background()
	}
	callCtx := ctx
	var cancel context.CancelFunc
	if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > defaultMidTaskTaperRPCTimeout {
		callCtx, cancel = context.WithTimeout(ctx, defaultMidTaskTaperRPCTimeout)
		defer cancel()
	}

	rawPeer := strings.TrimSpace(peerNum)
	var resolvedPeer string

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return failOpen("circuit_closed", "comlink federation bridge closed")
	}
	client := f.client
	if rawPeer != "" {
		if f.circuits[rawPeer] != nil {
			resolvedPeer = rawPeer
		}
	}
	f.mu.Unlock()

	if resolvedPeer == "" && rawPeer != "" && client != nil && !numberBase36Regex.MatchString(rawPeer) {
		if rPeer, err := client.ResolvePeerNumber(callCtx, rawPeer); err == nil && strings.TrimSpace(rPeer) != "" {
			resolvedPeer = strings.TrimSpace(rPeer)
		}
	}

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return failOpen("circuit_closed", "comlink federation bridge closed")
	}
	client = f.client
	if resolvedPeer == "" {
		if rawPeer == "" {
			resolvedPeer = f.lookupRemoteCancelPeerLocked(req.SwarmID, req.MemberName, req.TaskName, req.Generation)
		} else if numberBase36Regex.MatchString(rawPeer) {
			resolvedPeer = rawPeer
		}
	}
	if resolvedPeer == "" || client == nil {
		f.mu.Unlock()
		return failOpen("peer_offline", "no comlink circuit for peer")
	}
	c := f.circuits[resolvedPeer]
	if c == nil || c.state != CircuitOnline || !c.answered || c.callID == "" {
		f.mu.Unlock()
		return failOpen("peer_offline", "peer circuit not online")
	}
	if c.protoVersion == ComlinkProtoV1 || (c.protoVersion != ComlinkProtoV2 && c.protoVersion != ComlinkProtoV3) {
		f.mu.Unlock()
		return failOpen("unsupported_peer", ErrRemoteParentUnsupported.Error())
	}
	if !c.helloVerified {
		f.mu.Unlock()
		return failOpen("peer_unverified", "peer circuit handshake unverified")
	}
	if len(c.peerCapabilities) > 0 &&
		!capabilitySliceContains(c.peerCapabilities, ComlinkCapMidTaskTaper) &&
		!capabilitySliceContains(c.capacity.Capabilities, ComlinkCapMidTaskTaper) {
		f.mu.Unlock()
		return failOpen("unsupported_peer", "peer does not advertise "+ComlinkCapMidTaskTaper)
	}
	callID := c.callID
	protoVer := c.protoVersion
	f.mu.Unlock()

	reqCopy := req
	if reqCopy.TaperDigest == "" && reqCopy.FromModel != "" {
		AttachTaperDigest(&reqCopy, reqCopy.FromModel)
	}
	op := remoteOpMessage{
		NectereOp:    OpMidTaskTaper,
		ProtoVersion: protoVer,
		MsgID:        newMsgID(),
		SwarmID:      req.SwarmID,
		MemberName:   req.MemberName,
		TaskName:     req.TaskName,
		Generation:   req.Generation,
		MidTaskTaper: &reqCopy,
	}
	raw, err := json.Marshal(op)
	if err != nil {
		return failOpen("marshal_failed", err.Error())
	}
	if ShouldChunkFrame(raw) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return failOpen("frame_too_large", ErrFrameTooLarge.Error())
	}

	ch := make(chan MidTaskTaperAck, 1)
	f.midTaskMu.Lock()
	if f.midTaskPending == nil {
		f.midTaskPending = make(map[string]pendingMidTaskTaper)
	}
	f.midTaskPending[req.RequestID] = pendingMidTaskTaper{ch: ch, peerNum: resolvedPeer}
	f.midTaskMu.Unlock()
	defer func() {
		f.midTaskMu.Lock()
		delete(f.midTaskPending, req.RequestID)
		f.midTaskMu.Unlock()
	}()

	if err := f.sendCoordination(callCtx, client, callID, raw); err != nil {
		return failOpen("send_failed", err.Error())
	}

	select {
	case ack := <-ch:
		return ack, nil
	case <-callCtx.Done():
		if errors.Is(callCtx.Err(), context.DeadlineExceeded) {
			return failOpen("timeout", callCtx.Err().Error())
		}
		return failOpen("canceled", callCtx.Err().Error())
	}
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
	f.enqueueTaskProgress(ctx, meta, prog, hook)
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

	if op.MidTaskTaper != nil && isBlankSupplied(op.MidTaskTaper.PolicySHA) {
		if strings.TrimSpace(op.MidTaskTaper.RequestID) != "" {
			gen := op.MidTaskTaper.Generation
			if gen == 0 {
				gen = op.Generation
			}
			ack := MidTaskTaperAck{
				RequestID:        strings.TrimSpace(op.MidTaskTaper.RequestID),
				SwarmID:          nonEmptyString(strings.TrimSpace(op.MidTaskTaper.SwarmID), strings.TrimSpace(op.SwarmID)),
				MemberName:       normalizeMember(nonEmptyString(op.MidTaskTaper.MemberName, op.MemberName)),
				TaskName:         nonEmptyString(strings.TrimSpace(op.MidTaskTaper.TaskName), strings.TrimSpace(op.TaskName)),
				Generation:       gen,
				Switched:         false,
				Skipped:          true,
				Reason:           "policy_sha_invalid",
				PolicySHA:        strings.TrimSpace(modelguide.EligibilityPolicySHA()),
				IneligibleReason: "policy_sha_invalid",
				MixedChain:       op.MidTaskTaper.MixedChain,
				EligibilityStale: true,
				Error:            "comlinkbridge: mid_task_taper policy_sha must not be blank when supplied",
			}
			f.dispatchInboundControlAsync(ctx, OpMidTaskTaperAck, 5*time.Second, func(runCtx context.Context) {
				_ = f.SendMidTaskTaperAck(runCtx, peerNum, ack)
			})
		}
		return
	}
	if hook != nil {
		f.dispatchInboundControlAsync(ctx, op.NectereOp, defaultMidTaskTaperRPCTimeout+3*time.Second, func(runCtx context.Context) {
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
		f.dispatchInboundControlAsync(ctx, OpMidTaskTaperAck, 5*time.Second, func(runCtx context.Context) {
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
