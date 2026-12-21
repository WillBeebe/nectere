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

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

const (
	// CapabilityDecisionsAPI advertises that a Comlink peer serves Beyond Decisions
	// evaluations over OpDecisionEval / OpDecisionEvalResp.
	CapabilityDecisionsAPI = "decisions_api"
	// OpDecisionEval requests a bounded synchronous decision evaluation on a remote peer.
	OpDecisionEval = "decision_eval"
	// OpDecisionEvalResp returns the correlated result for an OpDecisionEval frame.
	OpDecisionEvalResp = "decision_eval_resp"

	defaultRemoteDecisionTimeout = 5 * time.Second
	maxRemoteDecisionTimeout     = decisions.DefaultCallTimeout
	maxDecisionEvalPayloadBytes  = 48 * 1024
)

var (
	// ErrNoDecisionsPeer is returned when no online verified peer advertises CapabilityDecisionsAPI.
	ErrNoDecisionsPeer = errors.New("comlinkbridge: no eligible peer advertising decisions_api capability")
	// ErrDecisionsEvalDisabled is returned when a peer lacks a local ShadowRunner for OpDecisionEval.
	ErrDecisionsEvalDisabled = errors.New("comlinkbridge: remote decision evaluation disabled on peer")

	_ swarm.RemoteDecisionEvaluator = (*PeerSessions)(nil)
	_ swarm.RemoteDecisionEvaluator = (*FederationBridge)(nil)
)

// DecisionEvalWireRequest is encoded into remoteOpMessage.Payload for OpDecisionEval.
type DecisionEvalWireRequest struct {
	Spec      decisions.PromptSpec `json:"spec"`
	Meta      decisions.ShadowMeta `json:"meta,omitempty"`
	RequestID string               `json:"request_id"`
	TimeoutMs int64                `json:"timeout_ms,omitempty"`
}

// DecisionEvalWireResponse is encoded into remoteOpMessage.Payload for OpDecisionEvalResp.
type DecisionEvalWireResponse struct {
	Result    decisions.SyncDecisionResult `json:"result,omitempty"`
	RequestID string                       `json:"request_id"`
	Error     string                       `json:"error,omitempty"`
}

type pendingDecisionEval struct {
	ch      chan DecisionEvalWireResponse
	peerNum string
}

type peerDecisionEvalState struct {
	mu      sync.Mutex
	runner  *decisions.ShadowRunner
	pending map[string]pendingDecisionEval
}

var (
	decisionEvalMu     sync.RWMutex
	decisionEvalStates = make(map[weak.Pointer[PeerSessions]]*peerDecisionEvalState)
)

func cleanupPeerDecisionEvalState(wp weak.Pointer[PeerSessions]) {
	decisionEvalMu.Lock()
	delete(decisionEvalStates, wp)
	decisionEvalMu.Unlock()
}

func (f *PeerSessions) getOrCreateDecisionEvalState() *peerDecisionEvalState {
	wp := weak.Make(f)
	decisionEvalMu.RLock()
	st := decisionEvalStates[wp]
	decisionEvalMu.RUnlock()
	if st != nil {
		return st
	}
	decisionEvalMu.Lock()
	st = decisionEvalStates[wp]
	existed := st != nil
	if !existed {
		st = &peerDecisionEvalState{
			pending: make(map[string]pendingDecisionEval),
		}
		decisionEvalStates[wp] = st
	}
	decisionEvalMu.Unlock()
	if !existed {
		runtime.AddCleanup(f, cleanupPeerDecisionEvalState, wp)
	}
	return st
}

func (f *PeerSessions) loadDecisionEvalState() *peerDecisionEvalState {
	if f == nil {
		return nil
	}
	wp := weak.Make(f)
	decisionEvalMu.RLock()
	st := decisionEvalStates[wp]
	decisionEvalMu.RUnlock()
	return st
}

// SetDecisionsRunner attaches (or clears when r == nil) the local ShadowRunner used
// to serve inbound OpDecisionEval frames from allowlisted peers.
func (f *PeerSessions) SetDecisionsRunner(r *decisions.ShadowRunner) {
	if f == nil {
		return
	}
	defer runtime.KeepAlive(f)
	if r == nil {
		st := f.loadDecisionEvalState()
		if st == nil {
			return
		}
		st.mu.Lock()
		st.runner = nil
		st.mu.Unlock()
		return
	}
	st := f.getOrCreateDecisionEvalState()
	st.mu.Lock()
	st.runner = r
	st.mu.Unlock()
}

// DecisionsRunner returns the local ShadowRunner configured for inbound OpDecisionEval, or nil.
func (f *PeerSessions) DecisionsRunner() *decisions.ShadowRunner {
	if f == nil {
		return nil
	}
	defer runtime.KeepAlive(f)
	st := f.loadDecisionEvalState()
	if st == nil {
		return nil
	}
	st.mu.Lock()
	r := st.runner
	st.mu.Unlock()
	return r
}

// EvaluateRemoteDecision implements swarm.RemoteDecisionEvaluator. When peer is empty,
// it selects the highest-scoring eligible peer advertising CapabilityDecisionsAPI
// ("decisions_api"). Otherwise it targets the explicitly requested verified, allowlisted
// peer circuit. Frames are transmitted directly (never durably queued) and bounded by ctx.
func (f *PeerSessions) EvaluateRemoteDecision(ctx context.Context, peer string, spec decisions.PromptSpec, meta decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
	if f == nil {
		return decisions.SyncDecisionResult{}, "", errors.New("comlinkbridge: federation bridge unavailable")
	}
	defer runtime.KeepAlive(f)
	if err := f.InitializationError(); err != nil {
		return decisions.SyncDecisionResult{}, "", err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultRemoteDecisionTimeout)
		defer cancel()
	}

	target := strings.TrimSpace(peer)
	var peerNum string
	if target == "" {
		selected, ok := f.SelectBestRemotePeer(PeerSelectionRequest{
			RequiredCapabilities: []string{CapabilityDecisionsAPI},
			MinFreeSlots:         1,
		})
		if !ok || selected == "" {
			return decisions.SyncDecisionResult{}, "", ErrNoDecisionsPeer
		}
		peerNum = selected
	} else {
		resolved, _, err := f.resolvePeerCircuit(ctx, target)
		if err != nil {
			return decisions.SyncDecisionResult{}, "", err
		}
		peerNum = resolved
	}

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return decisions.SyncDecisionResult{}, peerNum, errors.New("comlinkbridge: federation bridge closed")
	}
	client := f.client
	c := f.circuits[peerNum]
	if c == nil || c.state != CircuitOnline || !c.answered || c.callID == "" {
		f.mu.Unlock()
		return decisions.SyncDecisionResult{}, peerNum, fmt.Errorf("comlinkbridge: peer %.16s not online for %s", peerNum, OpDecisionEval)
	}
	if c.protoVersion != ComlinkProtoV2 && c.protoVersion != ComlinkProtoV3 {
		f.mu.Unlock()
		return decisions.SyncDecisionResult{}, peerNum, ErrRemoteParentUnsupported
	}
	if !c.helloVerified {
		f.mu.Unlock()
		return decisions.SyncDecisionResult{}, peerNum, fmt.Errorf("comlinkbridge: peer %.16s circuit handshake unverified", peerNum)
	}
	if !f.isPeerAllowedForOutboundLocked(peerNum, c) {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		return decisions.SyncDecisionResult{}, peerNum, ErrPeerNotAllowed
	}
	if c.peerAcceptsSelfKnown && !c.peerAcceptsSelf {
		f.mu.Unlock()
		return decisions.SyncDecisionResult{}, peerNum, ErrPeerNotAllowed
	}
	callID := c.callID
	protoVer := c.protoVersion
	f.mu.Unlock()

	if client == nil {
		return decisions.SyncDecisionResult{}, peerNum, errors.New("comlinkbridge: comlink client unavailable")
	}

	var timeoutMs int64
	if dl, ok := ctx.Deadline(); ok {
		rem := time.Until(dl)
		if rem <= 0 {
			if err := ctx.Err(); err != nil {
				return decisions.SyncDecisionResult{}, peerNum, err
			}
			return decisions.SyncDecisionResult{}, peerNum, context.DeadlineExceeded
		}
		timeoutMs = rem.Milliseconds()
		if rem%time.Millisecond != 0 {
			timeoutMs++
		}
	}
	reqID := "deval-" + generateRandomHex(12)
	payload, err := json.Marshal(DecisionEvalWireRequest{
		Spec:      spec,
		Meta:      meta,
		RequestID: reqID,
		TimeoutMs: timeoutMs,
	})
	if err != nil {
		return decisions.SyncDecisionResult{}, peerNum, err
	}
	if len(payload) > maxDecisionEvalPayloadBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return decisions.SyncDecisionResult{}, peerNum, fmt.Errorf("%w: %s payload %d exceeds %d bytes", ErrFrameTooLarge, OpDecisionEval, len(payload), maxDecisionEvalPayloadBytes)
	}

	msg := remoteOpMessage{
		NectereOp:    OpDecisionEval,
		ProtoVersion: protoVer,
		MsgID:        newMsgID(),
		SwarmID:      meta.SwarmID,
		TaskName:     meta.TaskName,
		Payload:      payload,
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return decisions.SyncDecisionResult{}, peerNum, err
	}
	if ShouldChunkFrame(raw) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return decisions.SyncDecisionResult{}, peerNum, fmt.Errorf("%w: frame %s size %d exceeds %d bytes", ErrFrameTooLarge, OpDecisionEval, len(raw), FrameChunkTriggerBytes)
	}

	ch := make(chan DecisionEvalWireResponse, 1)
	st := f.getOrCreateDecisionEvalState()
	st.mu.Lock()
	if st.pending == nil {
		st.pending = make(map[string]pendingDecisionEval)
	}
	st.pending[reqID] = pendingDecisionEval{ch: ch, peerNum: peerNum}
	st.mu.Unlock()
	defer func() {
		st.mu.Lock()
		delete(st.pending, reqID)
		st.mu.Unlock()
	}()

	if err := f.sendCoordination(ctx, client, callID, raw); err != nil {
		return decisions.SyncDecisionResult{}, peerNum, err
	}

	select {
	case resp := <-ch:
		if resp.Error != "" {
			return resp.Result, peerNum, decodeDecisionEvalWireError(resp.Error)
		}
		return resp.Result, peerNum, nil
	case <-ctx.Done():
		return decisions.SyncDecisionResult{}, peerNum, ctx.Err()
	}
}

func decodeDecisionEvalWireError(errText string) error {
	switch {
	case errText == context.DeadlineExceeded.Error():
		return context.DeadlineExceeded
	case strings.Contains(errText, context.DeadlineExceeded.Error()):
		return fmt.Errorf("%w: %s", context.DeadlineExceeded, errText)
	case errText == context.Canceled.Error():
		return context.Canceled
	case strings.Contains(errText, context.Canceled.Error()):
		return fmt.Errorf("%w: %s", context.Canceled, errText)
	default:
		return errors.New(errText)
	}
}

// HandleDecisionEvalOp handles inbound OpDecisionEval and OpDecisionEvalResp frames
// strictly fail-closed: the sender must have an online, hello-verified v2/v3 circuit,
// appear in allowedParents, allowedWorkers, or workspacePeers, and satisfy any Ed25519
// key pin. Payloads are decoded from op.Payload (json.RawMessage) with strict size bounds.
func (f *PeerSessions) HandleDecisionEvalOp(ctx context.Context, peerNum, callID string, op remoteOpMessage) error {
	if f == nil {
		return errors.New("comlinkbridge: federation bridge unavailable")
	}
	defer runtime.KeepAlive(f)
	if err := f.InitializationError(); err != nil {
		return err
	}
	replyCallID, protoVer, client, err := f.authorizeInboundDecisionPeer(peerNum, callID)
	if err != nil {
		log.Printf("[comlinkbridge/federation] rejected inbound %s from peer %.16s: %v", op.NectereOp, peerNum, err)
		return err
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		return nil
	}
	if len(op.Payload) == 0 {
		return fmt.Errorf("comlinkbridge: empty payload for %s", op.NectereOp)
	}
	if len(op.Payload) > maxDecisionEvalPayloadBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return fmt.Errorf("%w: inbound %s payload %d exceeds %d bytes", ErrFrameTooLarge, op.NectereOp, len(op.Payload), maxDecisionEvalPayloadBytes)
	}

	switch op.NectereOp {
	case OpDecisionEvalResp:
		return f.handleDecisionEvalResp(peerNum, op.Payload)
	case OpDecisionEval:
		return f.handleDecisionEvalReq(ctx, replyCallID, protoVer, client, op.Payload)
	default:
		return fmt.Errorf("comlinkbridge: unsupported decision eval op %q", op.NectereOp)
	}
}

func (f *PeerSessions) authorizeInboundDecisionPeer(peerNum, callID string) (replyCallID string, protoVer int, client Carrier, err error) {
	if !numberBase36Regex.MatchString(peerNum) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		return "", 0, nil, ErrPeerNotAllowed
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return "", 0, nil, errors.New("comlinkbridge: federation bridge closed")
	}
	pPin, inParents := f.allowedParents[peerNum]
	wPin, inWorkers := f.allowedWorkers[peerNum]
	wsPin, inWorkspace := f.workspacePeers[peerNum]
	if !inParents && !inWorkers && !inWorkspace {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		return "", 0, nil, ErrPeerNotAllowed
	}
	c := f.circuits[peerNum]
	if c == nil || c.state != CircuitOnline {
		return "", 0, nil, fmt.Errorf("comlinkbridge: peer %.16s circuit not online", peerNum)
	}
	if c.protoVersion != ComlinkProtoV2 && c.protoVersion != ComlinkProtoV3 {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		return "", 0, nil, ErrRemoteParentUnsupported
	}
	if !c.helloVerified {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		return "", 0, nil, fmt.Errorf("comlinkbridge: peer %.16s circuit handshake unverified", peerNum)
	}
	for _, pin := range []string{pPin, wPin, wsPin} {
		if pin != "" && c.peerPubID != pin {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
			return "", 0, nil, ErrPeerKeyPinMismatch
		}
	}
	if callID != "" && c.callID != "" && callID != c.callID {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return "", 0, nil, ErrUnauthorizedStream
	}
	replyCallID = callID
	if replyCallID == "" {
		replyCallID = c.callID
	}
	return replyCallID, c.protoVersion, f.client, nil
}

func (f *PeerSessions) handleDecisionEvalResp(peerNum string, payload json.RawMessage) error {
	var wireResp DecisionEvalWireResponse
	if err := json.Unmarshal(payload, &wireResp); err != nil {
		return fmt.Errorf("comlinkbridge: invalid %s payload: %w", OpDecisionEvalResp, err)
	}
	reqID := strings.TrimSpace(wireResp.RequestID)
	if reqID == "" {
		return fmt.Errorf("comlinkbridge: %s missing request_id", OpDecisionEvalResp)
	}
	st := f.loadDecisionEvalState()
	if st == nil {
		return nil
	}
	st.mu.Lock()
	entry, ok := st.pending[reqID]
	st.mu.Unlock()
	if !ok {
		return nil
	}
	if entry.peerNum != peerNum {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return ErrUnauthorizedStream
	}
	select {
	case entry.ch <- wireResp:
	default:
	}
	return nil
}

func (f *PeerSessions) handleDecisionEvalReq(ctx context.Context, callID string, protoVer int, client Carrier, payload json.RawMessage) error {
	var wireReq DecisionEvalWireRequest
	if err := json.Unmarshal(payload, &wireReq); err != nil {
		return fmt.Errorf("comlinkbridge: invalid %s payload: %w", OpDecisionEval, err)
	}
	reqID := strings.TrimSpace(wireReq.RequestID)
	if reqID == "" {
		return fmt.Errorf("comlinkbridge: %s missing request_id", OpDecisionEval)
	}
	if client == nil || callID == "" {
		return errors.New("comlinkbridge: comlink client unavailable for decision reply")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sendReply := func(resp DecisionEvalWireResponse) error {
		resp.RequestID = reqID
		respPayload, err := json.Marshal(resp)
		if err != nil {
			return err
		}
		if len(respPayload) > maxDecisionEvalPayloadBytes {
			respPayload, err = json.Marshal(DecisionEvalWireResponse{
				RequestID: reqID,
				Error:     ErrFrameTooLarge.Error(),
			})
			if err != nil {
				return err
			}
		}
		frame := remoteOpMessage{
			NectereOp:    OpDecisionEvalResp,
			ProtoVersion: protoVer,
			MsgID:        newMsgID(),
			SwarmID:      wireReq.Meta.SwarmID,
			TaskName:     wireReq.Meta.TaskName,
			Payload:      respPayload,
		}
		raw, err := json.Marshal(frame)
		if err != nil {
			return err
		}
		if ShouldChunkFrame(raw) {
			fallbackPayload, mErr := json.Marshal(DecisionEvalWireResponse{
				RequestID: reqID,
				Error:     ErrFrameTooLarge.Error(),
			})
			if mErr != nil {
				return mErr
			}
			frame.Payload = fallbackPayload
			raw, err = json.Marshal(frame)
			if err != nil {
				return err
			}
		}
		return f.sendCoordination(ctx, client, callID, raw)
	}

	if len(wireReq.Spec.Request.Questions) == 0 || len(wireReq.Spec.Request.Questions) > decisions.MaxQuestions || len(wireReq.Spec.Request.Input) == 0 {
		valErr := errors.New("comlinkbridge: invalid decision_eval spec")
		_ = sendReply(DecisionEvalWireResponse{Error: valErr.Error()})
		return valErr
	}
	runner := f.DecisionsRunner()
	if runner == nil {
		_ = sendReply(DecisionEvalWireResponse{Error: ErrDecisionsEvalDisabled.Error()})
		return ErrDecisionsEvalDisabled
	}

	timeout := defaultRemoteDecisionTimeout
	if wireReq.TimeoutMs > 0 {
		timeout = min(time.Duration(wireReq.TimeoutMs)*time.Millisecond, maxRemoteDecisionTimeout)
	}
	evalCtx, cancel := context.WithTimeout(ctx, timeout)
	res, evalErr := runner.EvaluateSync(evalCtx, wireReq.Spec, wireReq.Meta)
	cancel()

	wireResp := DecisionEvalWireResponse{Result: res}
	if evalErr != nil {
		wireResp.Error = evalErr.Error()
	}
	return sendReply(wireResp)
}

// SetDecisionsRunner forwards to PeerSessions while preserving nil-receiver safety.
func (f *FederationBridge) SetDecisionsRunner(r *decisions.ShadowRunner) {
	f.sessionOwner().SetDecisionsRunner(r)
}

// DecisionsRunner forwards to PeerSessions while preserving nil-receiver safety.
func (f *FederationBridge) DecisionsRunner() *decisions.ShadowRunner {
	return f.sessionOwner().DecisionsRunner()
}

// EvaluateRemoteDecision forwards to PeerSessions while preserving nil-receiver safety.
func (f *FederationBridge) EvaluateRemoteDecision(ctx context.Context, peer string, spec decisions.PromptSpec, meta decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
	return f.sessionOwner().EvaluateRemoteDecision(ctx, peer, spec, meta)
}

// HandleDecisionEvalOp forwards to PeerSessions while preserving nil-receiver safety.
func (f *FederationBridge) HandleDecisionEvalOp(ctx context.Context, peerNum, callID string, op remoteOpMessage) error {
	return f.sessionOwner().HandleDecisionEvalOp(ctx, peerNum, callID, op)
}
