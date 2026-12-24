package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/pactum"
)

// HandleRemoteControlOp processes an inbound Comlink v2 remote control-plane op.
// Ready for direct routing from PeerSessions inbound frame dispatch (T5 wiring).
func (f *PeerSessions) HandleRemoteControlOp(ctx context.Context, peerNum, callID string, rawFrameLen int, op remoteOpMessage) error {
	if f == nil {
		return errors.New("comlinkbridge: nil PeerSessions")
	}
	if !IsRemoteControlOp(op.NectereOp) {
		return fmt.Errorf("%w: unsupported remote control op %q", ErrRemoteControlCorrupt, op.NectereOp)
	}
	private := requiresFari(op)
	if private && !f.fariActive(peerNum, callID) {
		return errFariInactive
	}
	if rawFrameLen > MaxEventTextBytes && !(private && op.NectereOp == OpSwarmRPCResp && rawFrameLen <= maxFariPage) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, rawFrameLen, MaxEventTextBytes)
	}

	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil || c.callID != callID || c.protoVersion != ComlinkProtoV2 || !c.helloVerified {
		wasV1 := c != nil && c.protoVersion == ComlinkProtoV1
		f.mu.Unlock()
		if wasV1 {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
			return fmt.Errorf("%w: peer %.16s uses non-v2 circuit", ErrRemoteParentUnsupported, peerNum)
		}
		return fmt.Errorf("%w: unverified/mismatched circuit for peer %.16s", ErrOperatorNotAllowed, peerNum)
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	f.mu.Unlock()

	if op.MsgID != "" && f.isDuplicateMsg(peerNum, op.MsgID) {
		return nil
	}

	if ctx == nil {
		ctx = context.Background()
	}

	// Response ops correlate strictly to active outbound calls on the same peer circuit.
	switch op.NectereOp {
	case OpSwarmListResp:
		p, err := decodeRemoteControlPayload[SwarmListRespPayload](op)
		if err != nil {
			return err
		}
		return f.deliverPendingCall(rcNonEmpty(p.RequestID, op.OperationID), peerNum, op)
	case OpSwarmInitResp:
		p, err := decodeRemoteControlPayload[SwarmInitRespPayload](op)
		if err != nil {
			return err
		}
		return f.deliverPendingCall(rcNonEmpty(p.RequestID, op.OperationID), peerNum, op)
	case OpSwarmJoinResp:
		p, err := decodeRemoteControlPayload[SwarmJoinRespPayload](op)
		if err != nil {
			return err
		}
		return f.deliverPendingCall(rcNonEmpty(p.RequestID, op.OperationID), peerNum, op)
	case OpSwarmRPCResp:
		p, err := decodeRemoteControlPayload[SwarmRPCRespPayload](op)
		if err != nil {
			return err
		}
		return f.deliverPendingCall(rcNonEmpty(p.RequestID, op.OperationID), peerNum, op)
	case OpOperatorReadResp:
		p, err := decodeRemoteControlPayload[OperatorReadRespPayload](op)
		if err != nil {
			return err
		}
		return f.deliverPendingCall(rcNonEmpty(p.RequestID, op.OperationID), peerNum, op)
	}

	// OpMemberWake may originate from an allowlisted operator OR an allowlisted parent.
	if op.NectereOp == OpMemberWake {
		if !f.IsAllowedOperator(peerNum, meta.PeerPubID) && !f.IsAllowedParent(peerNum, meta.PeerPubID) {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
			return fmt.Errorf("%w (%w): peer %.16s rejected for %s", ErrOperatorNotAllowed, ErrPeerNotAllowed, peerNum, op.NectereOp)
		}
		return f.handleInboundMemberWake(ctx, meta, op)
	}

	// Control-plane request ops enforce fail-closed NECTERE_COMLINK_ALLOWED_OPERATORS.
	if !f.IsAllowedOperator(peerNum, meta.PeerPubID) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		log.Printf("[comlinkbridge/remote_control] rejected unauthorized %s from peer %.16s", op.NectereOp, peerNum)
		return fmt.Errorf("%w (%w): peer %.16s rejected for %s", ErrOperatorNotAllowed, ErrPeerNotAllowed, peerNum, op.NectereOp)
	}

	switch op.NectereOp {
	case OpSwarmList:
		return f.handleInboundSwarmList(ctx, meta, op)
	case OpSwarmInit:
		return f.handleInboundSwarmInit(ctx, meta, op)
	case OpSwarmJoin:
		return f.handleInboundSwarmJoin(ctx, meta, op)
	case OpSwarmRPC:
		return f.handleInboundSwarmRPC(ctx, meta, op)
	case OpOperatorRead:
		return f.handleInboundOperatorRead(ctx, meta, op)
	default:
		return fmt.Errorf("%w: unexpected op %q", ErrRemoteControlCorrupt, op.NectereOp)
	}
}

func (f *PeerSessions) sendControlResp(ctx context.Context, peerNum, opName, reqID, swarmID, memberName, convID string, payload any) error {
	msg, err := encodeRemoteControlOp(opName, "rc-resp-"+generateRandomHex(8), reqID, swarmID, memberName, convID, payload)
	if err != nil {
		return err
	}
	return f.sendV2RawOp(ctx, peerNum, msg, true)
}

func (f *PeerSessions) handleInboundSwarmList(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	p, err := decodeRemoteControlPayload[SwarmListOpPayload](op)
	if err != nil {
		return err
	}
	reqID := rcNonEmpty(p.RequestID, op.OperationID)
	swarms := f.resolvedSwarmAPI()
	if swarms == nil {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmListResp, reqID, "", "", "", SwarmListRespPayload{
			RequestID: reqID,
			OK:        false,
			Error:     "swarm manager unavailable",
		})
		return errors.New("comlinkbridge: swarm manager unavailable for OpSwarmList")
	}
	res := swarm.RemoteSwarmListResult{
		Swarms:   swarms.ListSwarmsSummary(p.Request),
		HostKind: f.resolvedHostKind(),
		Peer:     meta.PeerNumber,
		ListedAt: time.Now().UTC(),
	}
	return f.sendControlResp(ctx, meta.PeerNumber, OpSwarmListResp, reqID, "", "", "", SwarmListRespPayload{
		RequestID: reqID,
		OK:        true,
		Result:    res,
	})
}

func (f *PeerSessions) handleInboundSwarmInit(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	p, err := decodeRemoteControlPayload[SwarmInitOpPayload](op)
	if err != nil {
		return err
	}
	reqID := rcNonEmpty(p.RequestID, op.OperationID)
	swarms := f.resolvedSwarmAPI()
	if swarms == nil {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmInitResp, reqID, "", "", "", SwarmInitRespPayload{
			RequestID: reqID,
			OK:        false,
			Error:     "swarm manager unavailable",
		})
		return errors.New("comlinkbridge: swarm manager unavailable for OpSwarmInit")
	}

	p.Request.InitRequest.CoordinatorPeer = meta.PeerNumber
	snap, initErr := swarms.InitSwarm(ctx, p.Request.InitRequest)
	if initErr != nil {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmInitResp, reqID, "", "", p.Request.LocalConvID, SwarmInitRespPayload{
			RequestID: reqID,
			OK:        false,
			Error:     initErr.Error(),
		})
		return initErr
	}

	initConvID := rcNonEmpty(p.Request.LocalConvID, snap.CoordinatorConvID)
	hostKind := f.resolvedHostKind()
	tok, tokErr := f.MintRemoteSessionToken(RemoteSessionClaims{
		SwarmID:  snap.SwarmID,
		Peer:     meta.PeerNumber,
		Member:   swarm.RoleCoordinator,
		Role:     swarm.RoleCoordinator,
		ConvID:   initConvID,
		HostKind: rcNonEmpty(p.Request.HostKind, hostKind),
	}, DefaultRemoteSessionTTL)
	if tokErr == nil {
		tokErr = f.bindFariAttachment(meta, snap.Members[swarm.RoleCoordinator], snap.SwarmID, tok)
	}
	if tokErr != nil {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmInitResp, reqID, snap.SwarmID, "", "", SwarmInitRespPayload{
			RequestID: reqID,
			OK:        false,
			Error:     tokErr.Error(),
		})
		return tokErr
	}
	f.recordMintedRemoteSession(meta.PeerNumber, snap.SwarmID, swarm.RoleCoordinator, initConvID, tok, time.Now().UTC().Add(DefaultRemoteSessionTTL))

	var summaryPtr *swarm.SwarmSummary
	for _, s := range swarms.ListSwarmsSummary(swarm.RemoteSwarmListRequest{}) {
		if s.SwarmID == snap.SwarmID {
			cp := s
			summaryPtr = &cp
			break
		}
	}
	return f.sendControlResp(ctx, meta.PeerNumber, OpSwarmInitResp, reqID, snap.SwarmID, swarm.RoleCoordinator, snap.CoordinatorConvID, SwarmInitRespPayload{
		RequestID: reqID,
		OK:        true,
		Result: swarm.RemoteSwarmInitResult{
			SwarmID:       snap.SwarmID,
			CoordinatorID: snap.CoordinatorConvID,
			SessionToken:  tok,
			Summary:       summaryPtr,
			HostKind:      hostKind,
		},
	})
}

func (f *PeerSessions) handleInboundSwarmJoin(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	p, err := decodeRemoteControlPayload[SwarmJoinOpPayload](op)
	if err != nil {
		return err
	}
	reqID := rcNonEmpty(p.RequestID, op.OperationID)
	swarms := f.resolvedSwarmAPI()
	if swarms == nil {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmJoinResp, reqID, p.Request.SwarmID, p.Request.MemberName, "", SwarmJoinRespPayload{
			RequestID: reqID,
			OK:        false,
			Error:     "swarm manager unavailable",
		})
		return errors.New("comlinkbridge: swarm manager unavailable for OpSwarmJoin")
	}

	// Bind peer identity from the authenticated Comlink circuit so callers cannot spoof Peer.
	joinReq := p.Request
	joinReq.Peer = meta.PeerNumber
	if joinReq.PactumPolicy == nil && op.PactumPolicy != nil {
		joinReq.PactumPolicy = clonePactumPolicy(op.PactumPolicy)
	}
	if joinReq.PactumApproval == nil && op.PactumApproval != nil {
		appCopy := *op.PactumApproval
		joinReq.PactumApproval = &appCopy
	}

	var boundAgreement *pactum.Agreement
	if localPol := f.LocalPactumPolicy(); localPol != nil && joinReq.PactumPolicy != nil {
		rejectJoin := func(pErr error) error {
			_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmJoinResp, reqID, joinReq.SwarmID, joinReq.MemberName, joinReq.RemoteConvID, SwarmJoinRespPayload{
				RequestID: reqID,
				OK:        false,
				Error:     pErr.Error(),
			})
			return pErr
		}
		if joinReq.PactumApproval != nil {
			localKey, kErr := f.LocalPactumKeypair(localPol.PartyID)
			if kErr != nil {
				return rejectJoin(kErr)
			}
			peerPub, pErr := PactumPublicKeyFromNex(meta.PeerPub)
			if pErr != nil {
				return rejectJoin(&PermanentPactumError{Err: pErr})
			}
			ag, _, negErr := f.PactumBoundary().NegotiateSessionWithApproval(meta.PeerNumber, *localPol, *joinReq.PactumPolicy, localKey, peerPub, *joinReq.PactumApproval)
			if negErr != nil {
				return rejectJoin(negErr)
			}
			boundAgreement = ag
		} else {
			negRes, negErr := pactum.Negotiate(*localPol, *joinReq.PactumPolicy)
			if negErr != nil {
				return rejectJoin(&PermanentPactumError{Err: negErr})
			}
			if !negRes.Feasible || negRes.Proposal == nil {
				return rejectJoin(&PactumConflictError{PeerNumber: meta.PeerNumber, Conflicts: negRes.Conflicts})
			}
			f.SetPeerPactumPolicy(meta.PeerNumber, joinReq.PactumPolicy)
		}
	}

	joinRes, joinErr := swarms.JoinExternalMember(ctx, joinReq)
	if joinErr != nil {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmJoinResp, reqID, joinReq.SwarmID, joinReq.MemberName, joinReq.RemoteConvID, SwarmJoinRespPayload{
			RequestID: reqID,
			OK:        false,
			Error:     joinErr.Error(),
		})
		return joinErr
	}
	if boundAgreement != nil {
		joinRes.Agreement = clonePactumAgreement(boundAgreement)
		joinRes.AgreementDigest = boundAgreement.AgreementDigest
	}

	hostKind := rcNonEmpty(joinRes.HostKind, joinReq.HostKind, f.resolvedHostKind())
	tok, tokErr := f.MintRemoteSessionToken(RemoteSessionClaims{
		SwarmID:  joinRes.SwarmID,
		Peer:     meta.PeerNumber,
		Member:   joinRes.Member.Name,
		Role:     joinRes.Member.Role,
		ConvID:   joinRes.ConvID,
		HostKind: hostKind,
	}, DefaultRemoteSessionTTL)
	if tokErr == nil {
		tokErr = f.bindFariAttachment(meta, joinRes.Member, joinRes.SwarmID, tok)
	}
	if tokErr != nil {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmJoinResp, reqID, joinRes.SwarmID, joinRes.Member.Name, joinRes.ConvID, SwarmJoinRespPayload{
			RequestID: reqID,
			OK:        false,
			Error:     tokErr.Error(),
		})
		return tokErr
	}
	joinRes.SessionToken = tok
	joinRes.HostKind = hostKind
	f.recordMintedRemoteSession(meta.PeerNumber, joinRes.SwarmID, joinRes.Member.Name, joinRes.ConvID, tok, time.Now().UTC().Add(DefaultRemoteSessionTTL))
	return f.sendControlResp(ctx, meta.PeerNumber, OpSwarmJoinResp, reqID, joinRes.SwarmID, joinRes.Member.Name, joinRes.ConvID, SwarmJoinRespPayload{
		RequestID: reqID,
		OK:        true,
		Result:    *joinRes,
	})
}

func (f *PeerSessions) handleInboundSwarmRPC(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	p, err := decodeRemoteControlPayload[SwarmRPCOpPayload](op)
	if err != nil {
		return err
	}
	reqID := rcNonEmpty(p.RequestID, op.OperationID)
	sendErr := func(rpcErr error) error {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpSwarmRPCResp, reqID, p.SwarmID, p.MemberName, p.ConvID, SwarmRPCRespPayload{
			RequestID: reqID,
			SwarmID:   p.SwarmID,
			Method:    p.Method,
			OK:        false,
			Error:     rpcErr.Error(),
		})
		return rpcErr
	}

	if strings.TrimSpace(p.SwarmID) == "" || strings.TrimSpace(p.Method) == "" {
		return sendErr(fmt.Errorf("%w: swarm_id and method are required", ErrRemoteControlCorrupt))
	}
	claims, err := f.VerifyRemoteSessionToken(p.SessionToken, RemoteSessionScope{
		SwarmID:    p.SwarmID,
		Peer:       meta.PeerNumber,
		MemberName: p.MemberName,
		ConvID:     p.ConvID,
	})
	if err != nil {
		return sendErr(err)
	}
	if isFariMethod(p.Method) {
		// The exact typed operation never reaches the generic RPC callback,
		// even if the daemon has installed an unrestricted callback.
		if p.MemberName == "" || p.ConvID == "" || p.SwarmID != op.SwarmID || p.MemberName != op.MemberName ||
			p.ConvID != op.ConvID || p.RequestID == "" || p.RequestID != op.OperationID {
			return sendErr(ErrRemoteSessionScopeMismatch)
		}
		res, err := f.handleAttachedFari(ctx, meta, p, claims)
		if err != nil {
			return sendErr(err)
		}
		return f.sendControlResp(ctx, meta.PeerNumber, OpSwarmRPCResp, reqID, p.SwarmID, p.MemberName, p.ConvID, SwarmRPCRespPayload{
			RequestID: reqID, SwarmID: p.SwarmID, Method: p.Method, OK: true, Result: res.Result,
		})
	}
	f.recordMintedRemoteSession(
		meta.PeerNumber,
		rcNonEmpty(p.SwarmID, claims.SwarmID),
		rcNonEmpty(claims.Member, p.MemberName),
		rcNonEmpty(claims.ConvID, p.ConvID),
		p.SessionToken,
		time.Unix(claims.ExpiresAt, 0).UTC(),
	)

	rawParams, _, err := f.reassembleSpilledPayload(ctx, meta.PeerNumber, p.SwarmID, p.Params, p.Spill)
	if err != nil {
		return sendErr(err)
	}

	rpcReq := swarm.RemoteSwarmRPCRequest{
		SwarmID:      p.SwarmID,
		Method:       p.Method,
		MemberName:   rcNonEmpty(p.MemberName, claims.Member),
		ConvID:       rcNonEmpty(p.ConvID, claims.ConvID),
		SessionToken: p.SessionToken,
		Params:       rawParams,
	}

	var rpcRes swarm.RemoteSwarmRPCResult
	var rpcErr error
	var handler RemoteControlRPCHandler
	if st := getPeerRemoteControlState(f, false); st != nil {
		st.mu.Lock()
		handler = st.rpcHandler
		st.mu.Unlock()
	}
	if handler != nil {
		rpcRes, rpcErr = handler(ctx, meta, rpcReq)
	} else {
		rpcRes, rpcErr = f.handleDefaultSwarmRPC(rpcReq)
	}
	if rpcErr != nil {
		return sendErr(rpcErr)
	}
	if !rpcRes.OK && rpcRes.Error != "" {
		return sendErr(errors.New(rpcRes.Error))
	}

	inlineResp, respSpill, spillErr := f.spillPayloadIfOversized(ctx, meta.PeerNumber, reqID, p.SwarmID, rpcRes.Result, func(inline json.RawMessage, spill *RemotePayloadSpillRef) (remoteOpMessage, error) {
		return encodeRemoteControlOp(OpSwarmRPCResp, "rc-resp-probe", reqID, p.SwarmID, p.MemberName, p.ConvID, SwarmRPCRespPayload{
			RequestID: reqID,
			SwarmID:   p.SwarmID,
			Method:    p.Method,
			OK:        true,
			Result:    inline,
			Spill:     spill,
		})
	})
	if spillErr != nil {
		return sendErr(spillErr)
	}

	return f.sendControlResp(ctx, meta.PeerNumber, OpSwarmRPCResp, reqID, p.SwarmID, p.MemberName, p.ConvID, SwarmRPCRespPayload{
		RequestID: reqID,
		SwarmID:   rcNonEmpty(rpcRes.SwarmID, p.SwarmID),
		Method:    rcNonEmpty(rpcRes.Method, p.Method),
		OK:        true,
		Result:    inlineResp,
		Spill:     respSpill,
	})
}

func (f *PeerSessions) handleInboundOperatorRead(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	p, err := decodeRemoteControlPayload[OperatorReadOpPayload](op)
	if err != nil {
		return err
	}
	reqID := rcNonEmpty(p.RequestID, op.OperationID)
	sendErr := func(opErr error) error {
		_ = f.sendControlResp(ctx, meta.PeerNumber, OpOperatorReadResp, reqID, p.SwarmID, "", "", OperatorReadRespPayload{
			RequestID: reqID,
			SwarmID:   p.SwarmID,
			Method:    p.Method,
			OK:        false,
			Error:     opErr.Error(),
		})
		return opErr
	}

	if strings.TrimSpace(p.Method) == "" {
		return sendErr(fmt.Errorf("%w: method is required", ErrRemoteControlCorrupt))
	}

	rawParams, _, err := f.reassembleSpilledPayload(ctx, meta.PeerNumber, p.SwarmID, p.Params, p.Spill)
	if err != nil {
		return sendErr(err)
	}

	if !IsAllowedOperatorRead(p.Method, rawParams) {
		return sendErr(fmt.Errorf("%w: method %q is not allowlisted for OpOperatorRead", ErrOperatorReadDenied, p.Method))
	}

	var handler OperatorReadHandler
	if st := getPeerRemoteControlState(f, false); st != nil {
		st.mu.Lock()
		handler = st.operatorReadHandler
		st.mu.Unlock()
	}
	if handler == nil {
		return sendErr(errors.New("comlinkbridge: operator read handler unavailable"))
	}

	opReq := OperatorReadRequest{
		SwarmID: p.SwarmID,
		Method:  p.Method,
		Params:  rawParams,
	}
	res, err := handler(ctx, meta, opReq)
	if err != nil {
		return sendErr(err)
	}
	if !res.OK && res.Error != "" {
		return sendErr(errors.New(res.Error))
	}

	inlineResp, respSpill, spillErr := f.spillPayloadIfOversized(ctx, meta.PeerNumber, reqID, rcNonEmpty(res.SwarmID, p.SwarmID), res.Result, func(inline json.RawMessage, spill *RemotePayloadSpillRef) (remoteOpMessage, error) {
		return encodeRemoteControlOp(OpOperatorReadResp, "rc-opread-resp-probe", reqID, rcNonEmpty(res.SwarmID, p.SwarmID), "", "", OperatorReadRespPayload{
			RequestID: reqID,
			SwarmID:   rcNonEmpty(res.SwarmID, p.SwarmID),
			Method:    rcNonEmpty(res.Method, p.Method),
			OK:        true,
			Result:    inline,
			Spill:     spill,
		})
	})
	if spillErr != nil {
		return sendErr(spillErr)
	}

	return f.sendControlResp(ctx, meta.PeerNumber, OpOperatorReadResp, reqID, rcNonEmpty(res.SwarmID, p.SwarmID), "", "", OperatorReadRespPayload{
		RequestID: reqID,
		SwarmID:   rcNonEmpty(res.SwarmID, p.SwarmID),
		Method:    rcNonEmpty(res.Method, p.Method),
		OK:        true,
		Result:    inlineResp,
		Spill:     respSpill,
	})
}

func (f *PeerSessions) handleDefaultSwarmRPC(req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
	swarms := f.resolvedSwarmAPI()
	if swarms == nil {
		return swarm.RemoteSwarmRPCResult{}, errors.New("comlinkbridge: swarm manager unavailable for OpSwarmRPC")
	}
	switch req.Method {
	case "swarm.list", "list_swarms":
		list := swarms.ListSwarmsSummary(swarm.RemoteSwarmListRequest{})
		raw, err := json.Marshal(list)
		if err != nil {
			return swarm.RemoteSwarmRPCResult{}, err
		}
		return swarm.RemoteSwarmRPCResult{SwarmID: req.SwarmID, Method: req.Method, OK: true, Result: raw}, nil
	case "swarm.status", "swarm.summary":
		for _, s := range swarms.ListSwarmsSummary(swarm.RemoteSwarmListRequest{}) {
			if s.SwarmID == req.SwarmID {
				raw, err := json.Marshal(s)
				if err != nil {
					return swarm.RemoteSwarmRPCResult{}, err
				}
				return swarm.RemoteSwarmRPCResult{SwarmID: req.SwarmID, Method: req.Method, OK: true, Result: raw}, nil
			}
		}
		return swarm.RemoteSwarmRPCResult{}, fmt.Errorf("swarm %q not found", req.SwarmID)
	default:
		return swarm.RemoteSwarmRPCResult{}, fmt.Errorf("unsupported remote control RPC method %q", req.Method)
	}
}

type remoteAttachmentStoreProvider interface {
	RemoteAttachmentStore() (*swarm.RemoteAttachmentStore, error)
}

func (f *PeerSessions) handleInboundMemberWake(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
	p, err := decodeRemoteControlPayload[MemberWakeOpPayload](op)
	if err != nil {
		return err
	}
	wake := p.Notification
	wake.Peer = meta.PeerNumber

	swarms := f.resolvedSwarmAPI()
	var matchedAttachment *swarm.RemoteAttachment
	if provider, ok := swarms.(remoteAttachmentStoreProvider); ok {
		if store, sErr := provider.RemoteAttachmentStore(); sErr == nil && store != nil {
			if att, found := store.FindByRemote(meta.PeerNumber, wake.SwarmID, wake.MemberName); found {
				matchedAttachment = &att
			} else if wake.ConvID != "" && wake.SwarmID != "" {
				if att, found := store.Get(wake.ConvID, wake.SwarmID); found &&
					(att.Peer == "" || att.Peer == meta.PeerNumber) &&
					(att.RemoteSwarmID == "" || att.RemoteSwarmID == wake.SwarmID) {
					matchedAttachment = &att
				}
			}
		}
	}

	if wake.Fari && (matchedAttachment == nil || matchedAttachment.SessionToken == "" || matchedAttachment.MemberName != wake.MemberName ||
		matchedAttachment.LocalConvID != wake.ConvID || matchedAttachment.RemoteSwarmID != wake.SwarmID || matchedAttachment.Peer != meta.PeerNumber) {
		return ErrRemoteSessionScopeMismatch
	}
	if matchedAttachment != nil && matchedAttachment.SessionToken != "" {
		if wake.SessionToken == "" || !equalConstantTimeStr(wake.SessionToken, matchedAttachment.SessionToken) {
			return ErrRemoteSessionInvalid
		}
	} else if wake.SessionToken != "" {
		if _, err := f.VerifyRemoteSessionToken(wake.SessionToken, RemoteSessionScope{
			SwarmID:    wake.SwarmID,
			Peer:       meta.PeerNumber,
			MemberName: wake.MemberName,
			ConvID:     wake.ConvID,
		}); err != nil {
			return err
		}
	}
	if matchedAttachment != nil {
		if wake.ConvID == "" {
			wake.ConvID = matchedAttachment.LocalConvID
		}
		if matchedAttachment.SwarmID != "" {
			wake.SwarmID = matchedAttachment.SwarmID
		}
	}

	var wakeFn RemoteControlWakeHandler
	if st := getPeerRemoteControlState(f, false); st != nil {
		st.mu.Lock()
		wakeFn = st.wakeHandler
		st.mu.Unlock()
	}
	if wakeFn != nil {
		return wakeFn(ctx, meta, wake)
	}
	if swarms == nil {
		return errors.New("comlinkbridge: swarm manager unavailable for OpMemberWake")
	}
	return swarms.WakeExternalMember(wake)
}
