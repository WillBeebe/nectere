package comlinkbridge

import (
	"cmp"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

// CustodyHandler executes authenticated inbound OpCustodyApply and OpCustodyStatus
// RPCs on a custodian daemon. Unset handlers fail closed.
type CustodyHandler interface {
	ApplyCustody(ctx context.Context, meta InboundMessageContext, req CustodyApplyRequest) (CustodyApplyResponse, error)
	CustodyStatus(ctx context.Context, meta InboundMessageContext, req CustodyStatusRequest) (CustodyStatusResponse, error)
}

type custodyReplyEnvelope struct {
	op      string
	payload json.RawMessage
	peerPub *nex.Public
	peerNum string
	callID  string
	recvErr error
}

type pendingCustodyCall struct {
	expectedOp string
	ch         chan custodyReplyEnvelope
}

type peerSessionsCustodyState struct {
	mu      sync.RWMutex
	handler CustodyHandler
	pending map[string]*pendingCustodyCall
}

var (
	custodyStatesMu sync.Mutex
	custodyStates   = make(map[weak.Pointer[PeerSessions]]*peerSessionsCustodyState)
)

func cleanupPeerSessionsCustodyState(wp weak.Pointer[PeerSessions]) {
	custodyStatesMu.Lock()
	delete(custodyStates, wp)
	custodyStatesMu.Unlock()
}

func getOrCreateCustodyState(f *PeerSessions) *peerSessionsCustodyState {
	if f == nil {
		return nil
	}
	defer runtime.KeepAlive(f)
	wp := weak.Make(f)
	custodyStatesMu.Lock()
	defer custodyStatesMu.Unlock()
	if st := custodyStates[wp]; st != nil {
		return st
	}
	st := &peerSessionsCustodyState{
		pending: make(map[string]*pendingCustodyCall),
	}
	custodyStates[wp] = st
	runtime.AddCleanup(f, cleanupPeerSessionsCustodyState, wp)
	return st
}

func getCustodyState(f *PeerSessions) *peerSessionsCustodyState {
	if f == nil {
		return nil
	}
	defer runtime.KeepAlive(f)
	wp := weak.Make(f)
	custodyStatesMu.Lock()
	st := custodyStates[wp]
	custodyStatesMu.Unlock()
	return st
}

// SetCustodyHandler registers the inbound handler for OpCustodyApply and OpCustodyStatus
// on f. Passing nil clears the handler and restores fail-closed rejection.
func (f *PeerSessions) SetCustodyHandler(h CustodyHandler) {
	if f == nil {
		return
	}
	st := getOrCreateCustodyState(f)
	st.mu.Lock()
	st.handler = h
	st.mu.Unlock()
}

// CustodyHandler returns the currently registered CustodyHandler on f, or nil.
func (f *PeerSessions) CustodyHandler() CustodyHandler {
	if f == nil {
		return nil
	}
	st := getCustodyState(f)
	if st == nil {
		return nil
	}
	st.mu.RLock()
	h := st.handler
	st.mu.RUnlock()
	return h
}

// SetCustodyHandler registers the inbound CustodyHandler on b's underlying PeerSessions.
func (b *FederationBridge) SetCustodyHandler(h CustodyHandler) {
	b.sessionOwner().SetCustodyHandler(h)
}

// CustodyHandler returns the registered CustodyHandler on b's underlying PeerSessions, or nil.
func (b *FederationBridge) CustodyHandler() CustodyHandler {
	return b.sessionOwner().CustodyHandler()
}

func (f *PeerSessions) handleInboundCustodyOp(ctx context.Context, peerNum, callID string, rawFrameLen int, op remoteOpMessage) {
	if f == nil || f.InitializationError() != nil {
		return
	}
	if rawFrameLen > MaxCustodyFrameBytes || len(op.CustodyPayload) == 0 || len(op.CustodyPayload) > MaxCustodyPayloadBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		log.Printf("[comlinkbridge/custody] rejected oversized or empty custody op %s (frame=%d payload=%d) from %.16s",
			op.NectereOp, rawFrameLen, len(op.CustodyPayload), peerNum)
		return
	}

	isReply := op.NectereOp == OpCustodyApplyReply || op.NectereOp == OpCustodyStatusReply

	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil || c.callID != callID || c.state != CircuitOnline ||
		(c.protoVersion != ComlinkProtoV2 && c.protoVersion != ComlinkProtoV3) || !c.helloVerified {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/custody] rejected %s on unverified/offline circuit %.16s", op.NectereOp, peerNum)
		return
	}
	if isReply {
		wkPin, inWorkers := f.allowedWorkers[peerNum]
		pPin, inParents := f.allowedParents[peerNum]
		if c.inbound && !inWorkers && !inParents {
			f.mu.Unlock()
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
			log.Printf("[comlinkbridge/custody] rejected inbound %s from unallowlisted peer %.16s", op.NectereOp, peerNum)
			return
		}
		if (wkPin != "" && c.peerPubID != wkPin) || (pPin != "" && c.peerPubID != pPin) {
			f.mu.Unlock()
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
			log.Printf("[comlinkbridge/custody] rejected %s from peer %.16s with mismatched Ed25519 key pin", op.NectereOp, peerNum)
			return
		}
	} else {
		pin, allowed := f.allowedParents[peerNum]
		if !allowed {
			f.mu.Unlock()
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
			log.Printf("[comlinkbridge/custody] rejected %s from non-allowlisted peer %.16s", op.NectereOp, peerNum)
			return
		}
		if pin != "" && c.peerPubID != pin {
			f.mu.Unlock()
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
			log.Printf("[comlinkbridge/custody] rejected %s from peer %.16s lacking pinned Ed25519 key", op.NectereOp, peerNum)
			return
		}
	}
	if op.MsgID != "" && f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	client := f.client
	daemonID := f.daemonID
	selfID := cmp.Or(f.selfNumber, f.daemonPub.ID())
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	f.mu.Unlock()

	if isReply {
		f.deliverCustodyReply(peerNum, callID, op, meta)
		return
	}

	handler := f.CustodyHandler()
	switch op.NectereOp {
	case OpCustodyApply:
		f.handleInboundCustodyApply(ctx, client, daemonID, selfID, peerNum, callID, meta, op, handler)
	case OpCustodyStatus:
		f.handleInboundCustodyStatus(ctx, client, daemonID, selfID, peerNum, callID, meta, op, handler)
	}
}

func (f *PeerSessions) deliverCustodyReply(peerNum, callID string, op remoteOpMessage, meta InboundMessageContext) {
	reqID := strings.TrimSpace(op.CustodyRequestID)
	if reqID == "" {
		return
	}
	st := getCustodyState(f)
	if st == nil {
		return
	}
	key := custodyPendingKey(peerNum, reqID)
	st.mu.Lock()
	waiter := st.pending[key]
	if waiter != nil && waiter.expectedOp == op.NectereOp {
		delete(st.pending, key)
	} else {
		waiter = nil
	}
	st.mu.Unlock()
	if waiter == nil {
		return
	}
	select {
	case waiter.ch <- custodyReplyEnvelope{
		op:      op.NectereOp,
		payload: slices.Clone(op.CustodyPayload),
		peerPub: meta.PeerPub,
		peerNum: peerNum,
		callID:  callID,
	}:
	default:
	}
}

func (f *PeerSessions) handleInboundCustodyApply(
	ctx context.Context,
	client *Client,
	daemonID nex.Identity,
	selfID, peerNum, callID string,
	meta InboundMessageContext,
	op remoteOpMessage,
	handler CustodyHandler,
) {
	var req CustodyApplyRequest
	if err := json.Unmarshal(op.CustodyPayload, &req); err != nil {
		log.Printf("[comlinkbridge/custody] rejected malformed custody_apply from %.16s: %v", peerNum, err)
		if validCustodyToken(op.CustodyRequestID, MaxCustodyIDBytes, false) {
			f.sendSignedCustodyApplyError(ctx, client, daemonID, selfID, callID, op.CustodyRequestID, "", "malformed custody_apply payload")
		}
		return
	}
	if op.CustodyRequestID != "" && op.CustodyRequestID != req.RequestID {
		log.Printf("[comlinkbridge/custody] rejected custody_apply request_id mismatch from %.16s", peerNum)
		return
	}
	if handler == nil {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/custody] rejected custody_apply from %.16s: custody handler unset", peerNum)
		f.sendSignedCustodyApplyError(ctx, client, daemonID, selfID, callID, req.RequestID, req.IdempotencyKey, ErrCustodyHandlerUnset.Error())
		return
	}
	if err := req.Validate(); err != nil {
		log.Printf("[comlinkbridge/custody] rejected invalid custody_apply from %.16s: %v", peerNum, err)
		f.sendSignedCustodyApplyError(ctx, client, daemonID, selfID, callID, req.RequestID, req.IdempotencyKey, err.Error())
		return
	}

	resp, hErr := handler.ApplyCustody(ctx, meta, req)
	resp = resp.Clone()
	resp.RequestID = req.RequestID
	if resp.IdempotencyKey == "" {
		resp.IdempotencyKey = req.IdempotencyKey
	}
	if resp.CustodianPeerID == "" {
		resp.CustodianPeerID = selfID
	}
	if hErr != nil {
		resp.Confirmed = false
		if resp.Error == "" {
			resp.Error = truncateCustodyError(hErr.Error())
		}
	}
	if resp.TimestampUTC == "" {
		resp.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if len(resp.Signature) == 0 && len(daemonID.Signing) == ed25519.PrivateKeySize {
		signed, sErr := SignCustodyApplyResponse(daemonID.Signing, resp)
		if sErr != nil {
			f.sendSignedCustodyApplyError(ctx, client, daemonID, selfID, callID, req.RequestID, req.IdempotencyKey, sErr.Error())
			return
		}
		resp = signed
	}
	f.sendCustodyReplyFrame(ctx, client, callID, OpCustodyApplyReply, req.RequestID, resp)
}

func (f *PeerSessions) handleInboundCustodyStatus(
	ctx context.Context,
	client *Client,
	daemonID nex.Identity,
	selfID, peerNum, callID string,
	meta InboundMessageContext,
	op remoteOpMessage,
	handler CustodyHandler,
) {
	var req CustodyStatusRequest
	if err := json.Unmarshal(op.CustodyPayload, &req); err != nil {
		log.Printf("[comlinkbridge/custody] rejected malformed custody_status from %.16s: %v", peerNum, err)
		return
	}
	if op.CustodyRequestID != "" && op.CustodyRequestID != req.RequestID {
		log.Printf("[comlinkbridge/custody] rejected custody_status request_id mismatch from %.16s", peerNum)
		return
	}
	if handler == nil {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/custody] rejected custody_status from %.16s: custody handler unset", peerNum)
		if err := req.Validate(); err == nil {
			f.sendSignedCustodyStatusError(ctx, client, daemonID, selfID, callID, req, ErrCustodyHandlerUnset.Error())
		}
		return
	}
	if err := req.Validate(); err != nil {
		log.Printf("[comlinkbridge/custody] rejected invalid custody_status from %.16s: %v", peerNum, err)
		if validCustodyToken(req.RequestID, MaxCustodyIDBytes, false) &&
			validCustodyToken(req.SwarmID, MaxCustodyIDBytes, false) &&
			nex.ValidCustodyNamespace(req.Namespace) &&
			validCustodyToken(req.IdempotencyKey, MaxCustodyIDBytes, false) {
			f.sendSignedCustodyStatusError(ctx, client, daemonID, selfID, callID, req, err.Error())
		}
		return
	}

	resp, hErr := handler.CustodyStatus(ctx, meta, req)
	resp = resp.Clone()
	resp.RequestID = req.RequestID
	resp.SwarmID = req.SwarmID
	resp.Namespace = req.Namespace
	resp.IdempotencyKey = req.IdempotencyKey
	if resp.CustodianPeerID == "" {
		resp.CustodianPeerID = selfID
	}
	if hErr != nil {
		resp.Confirmed = false
		if resp.Error == "" {
			resp.Error = truncateCustodyError(hErr.Error())
		}
	}
	if resp.TimestampUTC == "" {
		resp.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if len(resp.Signature) == 0 && len(daemonID.Signing) == ed25519.PrivateKeySize {
		signed, sErr := SignCustodyStatusResponse(daemonID.Signing, resp)
		if sErr != nil {
			f.sendSignedCustodyStatusError(ctx, client, daemonID, selfID, callID, req, sErr.Error())
			return
		}
		resp = signed
	}
	f.sendCustodyReplyFrame(ctx, client, callID, OpCustodyStatusReply, req.RequestID, resp)
}

func (f *PeerSessions) sendSignedCustodyApplyError(
	ctx context.Context,
	client *Client,
	daemonID nex.Identity,
	selfID, callID, reqID, idemKey, errMsg string,
) {
	if client == nil || callID == "" || !validCustodyToken(reqID, MaxCustodyIDBytes, false) {
		return
	}
	if !validCustodyToken(idemKey, MaxCustodyIDBytes, true) {
		idemKey = ""
	}
	custodianID := cmp.Or(selfID, "custodian")
	if !validCustodyTextToken(custodianID, MaxCustodyIDBytes, false) {
		custodianID = "custodian"
	}
	resp := CustodyApplyResponse{
		RequestID:       reqID,
		IdempotencyKey:  idemKey,
		Confirmed:       false,
		CustodianPeerID: custodianID,
		Error:           truncateCustodyError(errMsg),
		TimestampUTC:    time.Now().UTC().Format(time.RFC3339Nano),
	}
	if len(daemonID.Signing) == ed25519.PrivateKeySize {
		if signed, err := SignCustodyApplyResponse(daemonID.Signing, resp); err == nil {
			resp = signed
		}
	}
	f.sendCustodyReplyFrame(ctx, client, callID, OpCustodyApplyReply, reqID, resp)
}

func (f *PeerSessions) sendSignedCustodyStatusError(
	ctx context.Context,
	client *Client,
	daemonID nex.Identity,
	selfID, callID string,
	req CustodyStatusRequest,
	errMsg string,
) {
	if client == nil || callID == "" {
		return
	}
	resp := CustodyStatusResponse{
		RequestID:       req.RequestID,
		SwarmID:         req.SwarmID,
		Namespace:       req.Namespace,
		IdempotencyKey:  req.IdempotencyKey,
		Found:           false,
		Confirmed:       false,
		CustodianPeerID: cmp.Or(selfID, "custodian"),
		Error:           truncateCustodyError(errMsg),
		TimestampUTC:    time.Now().UTC().Format(time.RFC3339Nano),
	}
	if len(daemonID.Signing) == ed25519.PrivateKeySize {
		if signed, err := SignCustodyStatusResponse(daemonID.Signing, resp); err == nil {
			resp = signed
		}
	}
	f.sendCustodyReplyFrame(ctx, client, callID, OpCustodyStatusReply, req.RequestID, resp)
}

func (f *PeerSessions) sendCustodyReplyFrame(ctx context.Context, client *Client, callID, opName, reqID string, payloadObj any) {
	if client == nil || callID == "" {
		return
	}
	payloadRaw, err := marshalJSONBounded(payloadObj, MaxCustodyPayloadBytes, opName)
	if err != nil {
		log.Printf("[comlinkbridge/custody] reply %s exceeds payload cap: %v", opName, err)
		return
	}
	frameRaw, err := json.Marshal(remoteOpMessage{
		NectereOp:        opName,
		ProtoVersion:     ComlinkProtoV2,
		MsgID:            newMsgID(),
		CustodyRequestID: reqID,
		CustodyPayload:   payloadRaw,
	})
	if err != nil || len(frameRaw) > MaxCustodyFrameBytes {
		log.Printf("[comlinkbridge/custody] reply %s frame invalid or oversized (len=%d err=%v)", opName, len(frameRaw), err)
		return
	}
	_ = client.SayFrame(ctx, callID, string(frameRaw))
}

func (f *PeerSessions) ensureCustodyCircuit(ctx context.Context, peer string) (peerNum, callID string, peerPub *nex.Public, client *Client, err error) {
	if f == nil {
		return "", "", nil, nil, fmt.Errorf("%w: peer sessions unavailable", swarm.ErrExternalCustodianUnavailable)
	}
	if err := f.InitializationError(); err != nil {
		return "", "", nil, nil, fmt.Errorf("%w: %v", swarm.ErrExternalCustodianUnavailable, err)
	}
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return "", "", nil, nil, fmt.Errorf("%w: custodian peer is required", swarm.ErrExternalCustodianUnavailable)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	resolved := peer
	f.mu.Lock()
	client = f.client
	c := f.circuits[resolved]
	if c == nil && client != nil && !numberBase36Regex.MatchString(resolved) {
		f.mu.Unlock()
		num, rErr := client.ResolvePeerNumber(ctx, peer)
		if rErr != nil {
			return "", "", nil, nil, fmt.Errorf("%w: resolve custodian peer %q: %v", swarm.ErrExternalCustodianUnavailable, peer, rErr)
		}
		resolved = num
		f.mu.Lock()
		c = f.circuits[resolved]
	}

	if c == nil || c.state == CircuitClosed {
		if client == nil {
			f.mu.Unlock()
			return "", "", nil, nil, fmt.Errorf("%w: no active circuit for custodian peer %q", swarm.ErrExternalCustodianUnavailable, peer)
		}
		f.mu.Unlock()
		if err := f.dialCustodyCircuit(ctx, client, resolved, peer); err != nil {
			return "", "", nil, nil, fmt.Errorf("%w: %v", swarm.ErrExternalCustodianUnavailable, err)
		}
	} else {
		f.mu.Unlock()
	}

	helloTimeout := f.helloTimeout
	if helloTimeout <= 0 {
		helloTimeout = DefaultHelloTimeout
	}
	waitDeadline := time.Now().Add(max(helloTimeout*3, 3*time.Second))
	if dl, ok := ctx.Deadline(); ok && dl.Before(waitDeadline) {
		waitDeadline = dl
	}

	pollInterval := 2 * time.Millisecond
	for {
		f.mu.Lock()
		if f.closed {
			f.mu.Unlock()
			return "", "", nil, nil, fmt.Errorf("%w: peer sessions closed", swarm.ErrExternalCustodianUnavailable)
		}
		curClient := f.client
		cur := f.circuits[resolved]
		if cur != nil && cur.state == CircuitOnline && cur.answered &&
			(cur.protoVersion == ComlinkProtoV2 || cur.protoVersion == ComlinkProtoV3) &&
			cur.helloVerified && cur.callID != "" {
			var pubCopy *nex.Public
			if cur.peerPub != nil {
				cp := *cur.peerPub
				pubCopy = &cp
			}
			cid := cur.callID
			f.mu.Unlock()
			if curClient == nil {
				return "", "", nil, nil, fmt.Errorf("%w: comlink client unavailable", swarm.ErrExternalCustodianUnavailable)
			}
			return resolved, cid, pubCopy, curClient, nil
		}
		f.mu.Unlock()

		if time.Now().After(waitDeadline) {
			return "", "", nil, nil, fmt.Errorf("%w: custodian peer %.16s circuit not online/verified", swarm.ErrExternalCustodianUnavailable, resolved)
		}
		select {
		case <-ctx.Done():
			return "", "", nil, nil, fmt.Errorf("%w: %v", swarm.ErrExternalCustodianUnavailable, ctx.Err())
		case <-time.After(pollInterval):
			if pollInterval < 15*time.Millisecond {
				pollInterval *= 2
			}
		}
	}
}

func (f *PeerSessions) dialCustodyCircuit(ctx context.Context, client *Client, peerNum, peerSpec string) error {
	if !numberBase36Regex.MatchString(peerNum) {
		num, err := client.ResolvePeerNumber(ctx, peerSpec)
		if err != nil {
			return err
		}
		peerNum = num
	}
	online, err := client.Whois(ctx, peerNum)
	if err != nil {
		return fmt.Errorf("whois %q: %w", peerSpec, err)
	}
	if !online {
		return fmt.Errorf("custodian peer %q is offline", peerSpec)
	}

	now := time.Now().UTC()
	var dialDone chan struct{}
	var c *hostCircuit
	f.mu.Lock()
	for {
		if f.closed {
			f.mu.Unlock()
			return errors.New("peer sessions closed")
		}
		existing := f.circuits[peerNum]
		if existing == nil || existing.state == CircuitClosed {
			dialDone = make(chan struct{})
			c = &hostCircuit{
				peerNumber:   peerNum,
				peerSpec:     peerSpec,
				state:        CircuitDialing,
				dialing:      true,
				dialDone:     dialDone,
				streams:      make(map[streamKey]*virtualStream),
				protocols:    make(map[string]string),
				lastActivity: now,
			}
			f.circuits[peerNum] = c
			f.mu.Unlock()
			break
		}
		if existing.dialing && existing.dialDone != nil && existing.callID == "" {
			waitCh := existing.dialDone
			f.mu.Unlock()
			select {
			case <-waitCh:
				f.mu.Lock()
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		f.mu.Unlock()
		return nil
	}

	callID, err := client.Dial(ctx, peerNum)
	f.mu.Lock()
	c.dialing = false
	var closeDialDone chan struct{}
	if c.dialDone == dialDone {
		c.dialDone = nil
		closeDialDone = dialDone
	}
	if err != nil {
		if cur := f.circuits[peerNum]; cur == c && cur.callID == "" && len(cur.streams) == 0 && !cur.inbound && !f.isWorkspacePeerLocked(peerNum) {
			cur.state = CircuitClosed
			delete(f.circuits, peerNum)
		}
		f.mu.Unlock()
		if closeDialDone != nil {
			close(closeDialDone)
		}
		return fmt.Errorf("dial custodian peer %q: %w", peerSpec, err)
	}
	if cur := f.circuits[peerNum]; cur != c {
		existingCall := ""
		if cur != nil && cur.state != CircuitClosed {
			existingCall = cur.callID
		}
		f.mu.Unlock()
		if closeDialDone != nil {
			close(closeDialDone)
		}
		if existingCall != callID {
			_ = client.Hangup(ctx, callID)
		}
		if cur == nil || cur.state == CircuitClosed {
			return fmt.Errorf("custodian circuit closed during dial for %q", peerSpec)
		}
		return nil
	}
	var duplicateCall string
	if c.callID == "" {
		c.callID = callID
		f.callToPeer[callID] = peerNum
	} else if c.callID != callID {
		duplicateCall = callID
	}
	f.mu.Unlock()
	if closeDialDone != nil {
		close(closeDialDone)
	}
	if duplicateCall != "" {
		_ = client.Hangup(ctx, duplicateCall)
	}
	return nil
}

func (f *PeerSessions) invokeCustodyRPC(
	ctx context.Context,
	peer, reqOp, replyOp, reqID string,
	payload any,
) (json.RawMessage, string, *nex.Public, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, DefaultCustodyRPCTimeout)
		defer cancel()
	}

	payloadRaw, err := marshalJSONBounded(payload, MaxCustodyPayloadBytes, reqOp)
	if err != nil {
		return nil, "", nil, fmt.Errorf("%w: %v", ErrCustodyFrameTooLarge, err)
	}

	peerNum, callID, peerPub, client, err := f.ensureCustodyCircuit(ctx, peer)
	if err != nil {
		return nil, "", nil, err
	}

	frameRaw, err := json.Marshal(remoteOpMessage{
		NectereOp:        reqOp,
		ProtoVersion:     ComlinkProtoV2,
		MsgID:            newMsgID(),
		CustodyRequestID: reqID,
		CustodyPayload:   payloadRaw,
	})
	if err != nil {
		return nil, "", nil, fmt.Errorf("%w: marshal custody frame: %v", ErrCustodyInvalidRequest, err)
	}
	if len(frameRaw) > MaxCustodyFrameBytes {
		return nil, "", nil, fmt.Errorf("%w: frame %d bytes exceeds %d", ErrCustodyFrameTooLarge, len(frameRaw), MaxCustodyFrameBytes)
	}

	st := getOrCreateCustodyState(f)
	key := custodyPendingKey(peerNum, reqID)
	waiter := &pendingCustodyCall{
		expectedOp: replyOp,
		ch:         make(chan custodyReplyEnvelope, 1),
	}
	st.mu.Lock()
	if _, dup := st.pending[key]; dup {
		st.mu.Unlock()
		return nil, "", nil, fmt.Errorf("%w: duplicate in-flight custody request_id %q", ErrCustodyInvalidRequest, reqID)
	}
	st.pending[key] = waiter
	st.mu.Unlock()
	defer func() {
		st.mu.Lock()
		if st.pending[key] == waiter {
			delete(st.pending, key)
		}
		st.mu.Unlock()
	}()

	if err := client.SayFrame(ctx, callID, string(frameRaw)); err != nil {
		return nil, "", nil, fmt.Errorf("%w: send %s: %v", swarm.ErrExternalCustodianUnavailable, reqOp, err)
	}

	select {
	case env := <-waiter.ch:
		if env.recvErr != nil {
			return nil, peerNum, peerPub, env.recvErr
		}
		effPub := peerPub
		if env.peerPub != nil {
			effPub = env.peerPub
		}
		return env.payload, peerNum, effPub, nil
	case <-ctx.Done():
		return nil, peerNum, peerPub, fmt.Errorf("%w: await %s: %v", swarm.ErrExternalCustodianUnavailable, replyOp, ctx.Err())
	}
}

// SendCustodyApply dispatches an authenticated OpCustodyApply RPC to peer and verifies
// the returned CustodyApplyResponse signature against the circuit's verified daemon key
// (when available).
func (f *PeerSessions) SendCustodyApply(ctx context.Context, peer string, req CustodyApplyRequest) (CustodyApplyResponse, error) {
	return f.sendCustodyApplyWithPin(ctx, peer, req, nil)
}

// SendCustodyApply dispatches an authenticated OpCustodyApply RPC via b's PeerSessions.
func (b *FederationBridge) SendCustodyApply(ctx context.Context, peer string, req CustodyApplyRequest) (CustodyApplyResponse, error) {
	return b.sessionOwner().SendCustodyApply(ctx, peer, req)
}

func (f *PeerSessions) sendCustodyApplyWithPin(
	ctx context.Context,
	peer string,
	req CustodyApplyRequest,
	resolvePin func(resolvedPeerNum string, circuitPub *nex.Public) (ed25519.PublicKey, bool),
) (CustodyApplyResponse, error) {
	if f == nil {
		return CustodyApplyResponse{}, fmt.Errorf("%w: peer sessions unavailable", swarm.ErrExternalCustodianUnavailable)
	}
	if req.RequestID == "" {
		req.RequestID = "cust-" + generateRandomHex(16)
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = req.Claim.IdempotencyKey
	}
	if req.SourcePeer == "" {
		f.mu.Lock()
		req.SourcePeer = cmp.Or(f.selfNumber, f.daemonPub.ID())
		f.mu.Unlock()
	}
	if req.Namespace == "" {
		req.Namespace = req.Claim.Namespace
	}
	if req.TimestampUTC == "" {
		req.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if err := req.Validate(); err != nil {
		return CustodyApplyResponse{}, err
	}

	raw, peerNum, circuitPub, err := f.invokeCustodyRPC(ctx, peer, OpCustodyApply, OpCustodyApplyReply, req.RequestID, req)
	if err != nil {
		return CustodyApplyResponse{}, err
	}
	if len(raw) == 0 || len(raw) > MaxCustodyPayloadBytes {
		return CustodyApplyResponse{}, fmt.Errorf("%w: invalid custody_apply_reply payload size %d", ErrCustodyFrameTooLarge, len(raw))
	}
	var resp CustodyApplyResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return CustodyApplyResponse{}, fmt.Errorf("%w: decode custody_apply_reply: %v", ErrCustodyResponseSignature, err)
	}
	if resp.RequestID != req.RequestID {
		return CustodyApplyResponse{}, fmt.Errorf("%w: reply request_id %q != %q", ErrCustodyResponseSignature, resp.RequestID, req.RequestID)
	}
	if resp.IdempotencyKey != "" && resp.IdempotencyKey != req.IdempotencyKey {
		return CustodyApplyResponse{}, fmt.Errorf("%w: reply idempotency_key %q != %q", ErrCustodyResponseSignature, resp.IdempotencyKey, req.IdempotencyKey)
	}

	var expectedPub ed25519.PublicKey
	var hasPin bool
	if resolvePin != nil {
		expectedPub, hasPin = resolvePin(peerNum, circuitPub)
	} else if circuitPub != nil {
		expectedPub, hasPin = ed25519.PublicKey(circuitPub.Signing), true
	}
	if hasPin {
		if err := VerifyCustodyApplyResponse(resp, expectedPub); err != nil {
			return CustodyApplyResponse{}, err
		}
	} else if err := resp.ValidateFields(); err != nil {
		return CustodyApplyResponse{}, err
	}
	return resp, nil
}

// SendCustodyStatus dispatches an authenticated OpCustodyStatus RPC to peer and verifies
// the returned CustodyStatusResponse signature against the circuit's verified daemon key
// (when available).
func (f *PeerSessions) SendCustodyStatus(ctx context.Context, peer string, req CustodyStatusRequest) (CustodyStatusResponse, error) {
	return f.sendCustodyStatusWithPin(ctx, peer, req, nil)
}

// SendCustodyStatus dispatches an authenticated OpCustodyStatus RPC via b's PeerSessions.
func (b *FederationBridge) SendCustodyStatus(ctx context.Context, peer string, req CustodyStatusRequest) (CustodyStatusResponse, error) {
	return b.sessionOwner().SendCustodyStatus(ctx, peer, req)
}

func (f *PeerSessions) sendCustodyStatusWithPin(
	ctx context.Context,
	peer string,
	req CustodyStatusRequest,
	resolvePin func(resolvedPeerNum string, circuitPub *nex.Public) (ed25519.PublicKey, bool),
) (CustodyStatusResponse, error) {
	if f == nil {
		return CustodyStatusResponse{}, fmt.Errorf("%w: peer sessions unavailable", swarm.ErrExternalCustodianUnavailable)
	}
	if req.RequestID == "" {
		req.RequestID = "custst-" + generateRandomHex(16)
	}
	if req.SourcePeer == "" {
		f.mu.Lock()
		req.SourcePeer = cmp.Or(f.selfNumber, f.daemonPub.ID())
		f.mu.Unlock()
	}
	if req.TimestampUTC == "" {
		req.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if err := req.Validate(); err != nil {
		return CustodyStatusResponse{}, err
	}

	raw, peerNum, circuitPub, err := f.invokeCustodyRPC(ctx, peer, OpCustodyStatus, OpCustodyStatusReply, req.RequestID, req)
	if err != nil {
		return CustodyStatusResponse{}, err
	}
	if len(raw) == 0 || len(raw) > MaxCustodyPayloadBytes {
		return CustodyStatusResponse{}, fmt.Errorf("%w: invalid custody_status_reply payload size %d", ErrCustodyFrameTooLarge, len(raw))
	}
	var resp CustodyStatusResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return CustodyStatusResponse{}, fmt.Errorf("%w: decode custody_status_reply: %v", ErrCustodyResponseSignature, err)
	}
	if resp.RequestID != req.RequestID {
		return CustodyStatusResponse{}, fmt.Errorf("%w: status reply request_id %q != %q", ErrCustodyResponseSignature, resp.RequestID, req.RequestID)
	}
	if resp.SwarmID != req.SwarmID || resp.Namespace != req.Namespace || resp.IdempotencyKey != req.IdempotencyKey {
		return CustodyStatusResponse{}, fmt.Errorf("%w: status reply scope mismatch", ErrCustodyResponseSignature)
	}

	var expectedPub ed25519.PublicKey
	var hasPin bool
	if resolvePin != nil {
		expectedPub, hasPin = resolvePin(peerNum, circuitPub)
	} else if circuitPub != nil {
		expectedPub, hasPin = ed25519.PublicKey(circuitPub.Signing), true
	}
	if hasPin {
		if err := VerifyCustodyStatusResponse(resp, expectedPub); err != nil {
			return CustodyStatusResponse{}, err
		}
	} else if err := resp.ValidateFields(); err != nil {
		return CustodyStatusResponse{}, err
	}
	return resp, nil
}
