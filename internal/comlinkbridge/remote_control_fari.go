package comlinkbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

const (
	attachedFariMethod = "nex_fari"
	detachFariMethod   = "nex_fari.detach"
)

func isFariMethod(method string) bool {
	return method == attachedFariMethod || method == detachFariMethod
}

// Private RPCs and their wakes must never fall back to ordinary Comlink
// messages, durable retry queues or packet-mesh spill.
func requiresFari(op remoteOpMessage) bool {
	switch op.NectereOp {
	case OpSwarmRPC, OpSwarmRPCResp:
		var header struct{ Method string }
		return json.Unmarshal(op.Payload, &header) == nil && isFariMethod(header.Method)
	case OpMemberWake:
		p, err := decodeRemoteControlPayload[MemberWakeOpPayload](op)
		return err == nil && p.Notification.Fari
	}
	return false
}

func (f *PeerSessions) activeFariPeer(peer string) (string, bool) {
	f.mu.Lock()
	var callID, peerPubID string
	if c := f.circuits[peer]; c != nil {
		callID, peerPubID = c.callID, c.peerPubID
	}
	f.mu.Unlock()
	return peerPubID, callID != "" && peerPubID != "" && f.fariActive(peer, callID)
}

type fariAttachmentKey struct{ swarmID, memberName string }
type fariAttachment struct {
	session          swarm.RemoteFariSession
	token, peerPubID string
	expiresAt        int64
}

// Only a successful enrollment can authorize Fari. Ordinary RPCs can
// refresh the legacy wake cache, but cannot create or revive this grant.
func (f *PeerSessions) bindFariAttachment(meta InboundMessageContext, member *swarm.MemberRecord, swarmID, token string) error {
	if member == nil || member.ComlinkPeer != meta.PeerNumber {
		return ErrRemoteSessionScopeMismatch
	}
	// A legacy enrollment is still usable for ordinary control operations.
	// It cannot become a Fari grant on a later connection upgrade.
	if !f.fariActive(meta.PeerNumber, meta.CallID) || strings.HasPrefix(member.ConversationID, "comlink-ext:") {
		return nil
	}
	if member.PublicID == "" || member.ConversationID == "" {
		return ErrRemoteSessionScopeMismatch
	}
	claims, err := f.VerifyRemoteSessionToken(token, RemoteSessionScope{
		SwarmID: swarmID, Peer: meta.PeerNumber, MemberName: member.Name, Role: member.Role,
	})
	if err != nil {
		return err
	}
	if claims.ConvID == "" || strings.HasPrefix(member.ConversationID, "comlink:") {
		return ErrRemoteSessionScopeMismatch
	}
	st := getPeerRemoteControlState(f, true)
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.fariAttachments == nil {
		st.fariAttachments = make(map[fariAttachmentKey]fariAttachment)
	}
	now := time.Now().Unix()
	for k, entry := range st.fariAttachments {
		if entry.expiresAt <= now {
			delete(st.fariAttachments, k)
		}
	}
	k := fariAttachmentKey{swarmID, member.Name}
	if prior, ok := st.fariAttachments[k]; ok && (prior.peerPubID != meta.PeerPubID || prior.session.ConvID != claims.ConvID) {
		return ErrRemoteSessionScopeMismatch
	}
	st.fariAttachments[k] = fariAttachment{
		token: token, peerPubID: meta.PeerPubID, expiresAt: claims.ExpiresAt,
		session: swarm.RemoteFariSession{
			SessionID: claims.TokenID, SwarmID: swarmID, Peer: meta.PeerNumber,
			MemberName: member.Name, Role: member.Role, ConvID: claims.ConvID,
			HostConvID: member.ConversationID, PublicID: member.PublicID,
		},
	}
	return nil
}

// FariSession is a non-dialing snapshot. It can run while the manager is
// validating a pair, so it never calls into swarm or waits on network I/O.
func (f *PeerSessions) FariSession(swarmID, memberName string) (swarm.RemoteFariSession, bool) {
	att, ok := f.fariAttachment(swarmID, memberName)
	if !ok {
		return f.taskFariSession(swarmID, memberName)
	}
	s := att.session
	pub, active := f.activeFariPeer(s.Peer)
	if !active || pub != att.peerPubID || !f.IsAllowedOperator(s.Peer, pub) {
		return swarm.RemoteFariSession{}, false
	}
	claims, err := f.VerifyRemoteSessionToken(att.token, RemoteSessionScope{
		SwarmID: s.SwarmID, Peer: s.Peer, MemberName: s.MemberName, ConvID: s.ConvID, Role: s.Role,
	})
	return s, err == nil && claims.TokenID == s.SessionID
}

func (f *PeerSessions) fariAttachment(swarmID, memberName string) (fariAttachment, bool) {
	st := getPeerRemoteControlState(f, false)
	if st == nil {
		return fariAttachment{}, false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	k := fariAttachmentKey{swarmID, memberName}
	a, ok := st.fariAttachments[k]
	if ok && a.expiresAt <= time.Now().Unix() {
		delete(st.fariAttachments, k)
		return fariAttachment{}, false
	}
	return a, ok
}

func (f *PeerSessions) WakeFari(ctx context.Context, session swarm.RemoteFariSession) error {
	current, ok := f.FariSession(session.SwarmID, session.MemberName)
	if !ok || current != session {
		return ErrRemoteSessionInvalid
	}
	if current.TaskWorker {
		return f.wakeTaskFari(ctx, current)
	}
	a, ok := f.fariAttachment(session.SwarmID, session.MemberName)
	if !ok || a.session != session {
		return ErrRemoteSessionInvalid
	}
	return f.WakeRemoteMember(ctx, session.Peer, swarm.MemberWakeNotification{
		Fari: true, SwarmID: session.SwarmID, MemberName: session.MemberName,
		ConvID: session.ConvID, SessionToken: a.token, Reason: "New private Fari message",
		ActionPrompt: "Use nex_fari with action=inbox, then read the conversation.",
	})
}

// AttachedFari sends only the protocol request. Neither arbitrary MCP
// parameters nor an identity supplied inside that request are forwarded.
func (f *PeerSessions) AttachedFari(ctx context.Context, a swarm.RemoteAttachment, req swarm.FariRequest) (*swarm.FariResponse, error) {
	raw, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	res, err := f.CallRemoteSwarmRPC(ctx, a.Peer, swarm.RemoteSwarmRPCRequest{
		SwarmID: a.RemoteSwarmID, MemberName: a.MemberName, ConvID: a.LocalConvID,
		Method: attachedFariMethod, SessionToken: a.SessionToken, Params: raw,
	})
	if err != nil {
		return nil, err
	}
	var response *swarm.FariResponse
	if err := json.Unmarshal(res.Result, &response); err != nil || response == nil {
		return nil, ErrRemoteControlCorrupt
	}
	return response, nil
}

func (f *PeerSessions) DetachFari(ctx context.Context, a swarm.RemoteAttachment) error {
	_, err := f.CallRemoteSwarmRPC(ctx, a.Peer, swarm.RemoteSwarmRPCRequest{
		SwarmID: a.RemoteSwarmID, MemberName: a.MemberName, ConvID: a.LocalConvID,
		Method: detachFariMethod, SessionToken: a.SessionToken,
	})
	return err
}

type remoteFariAPI interface {
	RemoteFari(context.Context, swarm.RemoteFariSession, swarm.FariRequest) (*swarm.FariResponse, error)
}

func (a *daemonRemoteControlAPI) RemoteFari(ctx context.Context, session swarm.RemoteFariSession, req swarm.FariRequest) (*swarm.FariResponse, error) {
	if a == nil || a.h == nil || a.h.swarms == nil {
		return nil, swarm.ErrRemoteControlUnavailable
	}
	return a.h.swarms.RemoteFari(ctx, session, req)
}

func (f *PeerSessions) handleAttachedFari(ctx context.Context, meta InboundMessageContext, p SwarmRPCOpPayload, claims RemoteSessionClaims) (swarm.RemoteSwarmRPCResult, error) {
	result := swarm.RemoteSwarmRPCResult{SwarmID: p.SwarmID, Method: p.Method}
	a, ok := f.fariAttachment(p.SwarmID, p.MemberName)
	s := a.session
	if !ok || !equalConstantTimeStr(a.token, p.SessionToken) || s.ConvID != p.ConvID || s.Role != claims.Role || s.Peer != meta.PeerNumber ||
		s.SessionID != claims.TokenID || a.peerPubID != meta.PeerPubID || !f.fariActive(meta.PeerNumber, meta.CallID) {
		return result, ErrRemoteSessionScopeMismatch
	}
	if p.Spill != nil {
		return result, ErrRemoteControlCorrupt
	}
	if p.Method == detachFariMethod {
		st := getPeerRemoteControlState(f, false)
		k := fariAttachmentKey{s.SwarmID, s.MemberName}
		st.mu.Lock()
		if st.fariAttachments[k].session == s {
			delete(st.fariAttachments, k)
		}
		st.mu.Unlock()
		result.OK = true
		return result, nil
	}
	api, ok := f.resolvedSwarmAPI().(remoteFariAPI)
	if !ok {
		return result, swarm.ErrRemoteControlUnavailable
	}
	req, err := decodeAttachedFari(p.Params)
	if err != nil {
		return result, err
	}
	res, err := api.RemoteFari(ctx, s, req)
	if err != nil {
		return result, err
	}
	result.Result, err = json.Marshal(res)
	result.OK = err == nil
	return result, err
}

func decodeAttachedFari(raw json.RawMessage) (swarm.FariRequest, error) {
	var input struct {
		swarm.FariRequest
		Tokens []*uint16 `json:"tokens"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if !utf8.Valid(raw) || !json.Valid(raw) || dec.Decode(&input) != nil {
		return swarm.FariRequest{}, fmt.Errorf("%w: invalid Fari request", ErrRemoteControlCorrupt)
	}
	if input.Tokens != nil {
		if len(input.Tokens) > fari.MaxTokensV1 || input.Text != "" {
			return swarm.FariRequest{}, errors.New("fari: invalid tokens or conflicting text")
		}
		input.FariRequest.Tokens = make([]uint16, len(input.Tokens))
		for i, token := range input.Tokens {
			if token == nil {
				return swarm.FariRequest{}, errors.New("fari: null token")
			}
			input.FariRequest.Tokens[i] = *token
		}
	}
	return input.FariRequest, nil
}
