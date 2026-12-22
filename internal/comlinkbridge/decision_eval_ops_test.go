package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type mockBridgeDecisionTransport struct {
	fn func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error)
}

func (m *mockBridgeDecisionTransport) Name() string { return "mock" }

func (m *mockBridgeDecisionTransport) CreateDecision(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
	return m.fn(ctx, req)
}

func newBridgeTestDecisionRunner(t *testing.T, tr decisions.Transport) *decisions.ShadowRunner {
	t.Helper()
	cfg := decisions.DefaultConfig("")
	cfg.Mode = decisions.ModeShadow
	cfg.DBPath = ""
	cfg.Transport = tr
	cfg.ABSampleRate = 0
	cfg.MaxQPS = 1000
	cfg.FallbackModel = cfg.Model
	r, err := decisions.NewShadowRunner(cfg)
	must(t, err)
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func seedVerifiedDecisionCircuit(fed *FederationBridge, peerNum, callID, pubID string, protoVer int, freeSlots int, caps []string) {
	now := time.Now().UTC()
	fed.mu.Lock()
	fed.circuits[peerNum] = &hostCircuit{
		peerNumber:       peerNum,
		callID:           callID,
		state:            CircuitOnline,
		answered:         true,
		protoVersion:     protoVer,
		helloVerified:    true,
		peerPubID:        pubID,
		peerCapabilities: append([]string(nil), caps...),
		capacity: HostCapacity{
			MaxLocalWorkers: 8,
			FreeSlots:       freeSlots,
			CPUCores:        16,
			CPUIdlePct:      90,
			MemTotalBytes:   32 << 30,
			MemAvailBytes:   24 << 30,
			Capabilities:    append([]string(nil), caps...),
			UpdatedAt:       now,
		},
	}
	fed.callToPeer[callID] = peerNum
	fed.publishPeerDirSnapshotLocked()
	fed.mu.Unlock()
}

func TestDecisionEvalOps_CrossHostDelegationAndCapabilitySelection(t *testing.T) {
	check(t, CapabilityDecisionsAPI == "decisions_api", "CapabilityDecisionsAPI=%q", CapabilityDecisionsAPI)
	check(t, OpDecisionEval == "decision_eval", "OpDecisionEval=%q", OpDecisionEval)
	check(t, OpDecisionEvalResp == "decision_eval_resp", "OpDecisionEvalResp=%q", OpDecisionEvalResp)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	callerNum := testPeerNum("dec", "a")
	plainNum := testPeerNum("dec", "p")
	decNum := testPeerNum("dec", "d")
	callerID, callerPub := mustID(t)
	decID, decPub := mustID(t)
	_, plainPub := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, callerNum, nil, ClientOptions{})
	clientB, srvB := startFakeHandsetWithOpts(t, decNum, nil, ClientOptions{})
	mustReg(t, clientA, 32)
	mustReg(t, clientB, 32)

	caller := NewFederationBridgeWithOptions(clientA, nil, FederationOptions{
		SelfNumber:        callerNum,
		DaemonIdentity:    &callerID,
		AllowedWorkersRaw: plainNum + "=" + plainPub.ID() + "," + decNum + "=" + decPub.ID(),
	})
	defer caller.Close()

	responder := NewFederationBridgeWithOptions(clientB, nil, FederationOptions{
		SelfNumber:        decNum,
		DaemonIdentity:    &decID,
		AllowedParentsRaw: callerNum + "=" + callerPub.ID(),
	})
	defer responder.Close()

	// plainNum has more free slots, but lacks CapabilityDecisionsAPI.
	seedVerifiedDecisionCircuit(caller, plainNum, "call-plain", plainPub.ID(), ComlinkProtoV3, 8, DefaultFederationCapabilities())
	seedVerifiedDecisionCircuit(responder, callerNum, "call-in", callerPub.ID(), ComlinkProtoV3, 4, DefaultFederationCapabilities())

	spec := decisions.BuildCostRouterPrompt(decisions.CostRouterInput{
		TaskName: "t_mesh",
		Purpose:  "Implement cross-host decision proxy",
	})
	meta := decisions.ShadowMeta{SwarmID: "swm-dec", TaskName: "t_mesh"}

	// No peer advertises decisions_api yet -> ErrNoDecisionsPeer.
	_, _, err := caller.EvaluateRemoteDecision(ctx, "", spec, meta)
	check(t, errors.Is(err, ErrNoDecisionsPeer), "expected ErrNoDecisionsPeer, got %v", err)

	// Add decNum advertising CapabilityDecisionsAPI with fewer slots than plainNum.
	decCaps := append(DefaultFederationCapabilities(), CapabilityDecisionsAPI)
	seedVerifiedDecisionCircuit(caller, decNum, "call-dec", decPub.ID(), ComlinkProtoV3, 4, decCaps)

	var blockResp atomic.Bool
	respRunner := newBridgeTestDecisionRunner(t, &mockBridgeDecisionTransport{
		fn: func(evalCtx context.Context, _ decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			if blockResp.Load() {
				<-evalCtx.Done()
				return decisions.CreateDecisionResponse{}, evalCtx.Err()
			}
			return decisions.CreateDecisionResponse{
				Answers: map[string]decisions.Answer{
					"cost_tier": {
						Confidence:    0.92,
						Applicability: 1.0,
						Choice: &decisions.ChoiceAnswer{
							Choice:        "complex",
							Probabilities: map[string]float64{"complex": 0.92},
						},
					},
				},
			}, nil
		},
	})
	responder.SetDecisionsRunner(respRunner)
	check(t, responder.DecisionsRunner() == respRunner, "DecisionsRunner getter mismatch")

	// Relay OpDecisionEval (caller -> responder) and OpDecisionEvalResp (responder -> caller).
	relayCtx, stopRelay := context.WithCancel(ctx)
	defer stopRelay()
	go func() {
		for {
			select {
			case <-relayCtx.Done():
				return
			case s := <-srvA.sayCh:
				if s.Call != "call-dec" {
					continue
				}
				var op remoteOpMessage
				if json.Unmarshal([]byte(s.Text), &op) == nil {
					go func(m remoteOpMessage) {
						_ = responder.HandleDecisionEvalOp(relayCtx, callerNum, "call-in", m)
					}(op)
				}
			}
		}
	}()
	go func() {
		for {
			select {
			case <-relayCtx.Done():
				return
			case s := <-srvB.sayCh:
				var op remoteOpMessage
				if json.Unmarshal([]byte(s.Text), &op) == nil {
					_ = caller.HandleDecisionEvalOp(relayCtx, decNum, "call-dec", op)
				}
			}
		}
	}()

	// Auto-selection routes to decNum over plainNum.
	res, usedPeer, err := caller.EvaluateRemoteDecision(ctx, "", spec, meta)
	must(t, err)
	tier, conf, ok := res.ChoiceAnswer("cost_tier")
	check(t, usedPeer == decNum && ok && tier == "complex" && conf == 0.92, "got peer=%s tier=%q conf=%v ok=%v", usedPeer, tier, conf, ok)

	// Explicit peer selection works cleanly.
	resExp, usedExp, err := caller.EvaluateRemoteDecision(ctx, decNum, spec, meta)
	must(t, err)
	tierExp, _, okExp := resExp.ChoiceAnswer("cost_tier")
	check(t, usedExp == decNum && okExp && tierExp == "complex", "explicit peer got peer=%s tier=%q ok=%v", usedExp, tierExp, okExp)

	// The local router takes precedence even with a capable peer enrolled.
	mgr := newTestSwarmMgr(t, nil)
	mgr.SetRemoteDecisionEvaluator(caller)
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "")
	local := mgr.EvaluateCostTier(ctx, "swm-dec", decisions.CostRouterInput{Purpose: "Audit authorization and signature enforcement", CurrentTier: swarm.CostTierStandard})
	check(t, local.Applied && local.Peer == "" && local.Source == "cogitamus", "default unexpectedly delegated: %+v", local)

	// Explicitly select the remote path for the delegation check.
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "0")
	ct := mgr.EvaluateCostTier(ctx, "swm-dec", decisions.CostRouterInput{TaskName: "t_mesh", Purpose: "Cross-host route"})
	check(t, ct.Applied && ct.CostTier == swarm.CostTierComplex && ct.Peer == decNum && ct.Source == "remote:"+decNum, "mgr EvaluateCostTier: %+v", ct)

	// Timeout returns deadline error and does not durably queue ephemeral OpDecisionEval frames.
	blockResp.Store(true)
	toCtx, toCancel := context.WithTimeout(ctx, 80*time.Millisecond)
	_, _, toErr := caller.EvaluateRemoteDecision(toCtx, decNum, spec, meta)
	toCancel()
	blockResp.Store(false)
	check(t, errors.Is(toErr, context.DeadlineExceeded), "expected DeadlineExceeded, got %v", toErr)
	caller.mu.Lock()
	qLen := len(caller.circuits[decNum].queuedOutbound)
	caller.mu.Unlock()
	check(t, qLen == 0, "expected 0 queued outbound frames after decision_eval timeout, got %d", qLen)
}

func TestDecisionEvalOps_InboundFailClosedAndSecurity(t *testing.T) {
	ctx := context.Background()
	selfNum := testPeerNum("sec", "s")
	parentNum := testPeerNum("sec", "p")
	otherNum := testPeerNum("sec", "o")
	rogueNum := testPeerNum("sec", "r")
	selfID, _ := mustID(t)
	_, parentPub := mustID(t)
	_, otherPub := mustID(t)
	_, roguePub := mustID(t)

	client, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	mustReg(t, client, 32)
	fed := NewFederationBridgeWithOptions(client, nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedParentsRaw: parentNum + "=" + parentPub.ID() + "," + otherNum + "=" + otherPub.ID(),
	})
	defer fed.Close()

	var calls atomic.Int32
	runner := newBridgeTestDecisionRunner(t, &mockBridgeDecisionTransport{
		fn: func(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			calls.Add(1)
			return decisions.CreateDecisionResponse{
				Answers: map[string]decisions.Answer{
					"cost_tier": {Confidence: 0.9, Choice: &decisions.ChoiceAnswer{Choice: "standard"}},
				},
			}, nil
		},
	})
	fed.SetDecisionsRunner(runner)

	validSpec := decisions.BuildCostRouterPrompt(decisions.CostRouterInput{TaskName: "t1", Purpose: "ok"})
	validPayload, err := json.Marshal(DecisionEvalWireRequest{RequestID: "req-1", Spec: validSpec})
	must(t, err)
	validOp := remoteOpMessage{NectereOp: OpDecisionEval, ProtoVersion: ComlinkProtoV2, MsgID: "m-1", Payload: validPayload}

	// Nil receiver safety.
	var nilFed *FederationBridge
	check(t, nilFed.DecisionsRunner() == nil, "nil DecisionsRunner")
	nilFed.SetDecisionsRunner(runner)
	check(t, nilFed.HandleDecisionEvalOp(ctx, parentNum, "c", validOp) != nil, "nil HandleDecisionEvalOp must fail")
	_, _, nilErr := nilFed.EvaluateRemoteDecision(ctx, parentNum, validSpec, decisions.ShadowMeta{})
	check(t, nilErr != nil, "nil EvaluateRemoteDecision must fail")

	// Unallowlisted peer fails closed.
	seedVerifiedDecisionCircuit(fed, rogueNum, "call-rogue", roguePub.ID(), ComlinkProtoV2, 4, nil)
	err = fed.HandleDecisionEvalOp(ctx, rogueNum, "call-rogue", validOp)
	check(t, errors.Is(err, ErrPeerNotAllowed), "rogue peer: %v", err)

	// Allowlisted peer with mismatched Ed25519 key pin fails closed.
	seedVerifiedDecisionCircuit(fed, parentNum, "call-parent", roguePub.ID(), ComlinkProtoV2, 4, nil)
	err = fed.HandleDecisionEvalOp(ctx, parentNum, "call-parent", validOp)
	check(t, errors.Is(err, ErrPeerKeyPinMismatch), "pin mismatch: %v", err)

	// Unverified handshake fails closed.
	seedVerifiedDecisionCircuit(fed, parentNum, "call-parent", parentPub.ID(), ComlinkProtoV2, 4, nil)
	fed.mu.Lock()
	fed.circuits[parentNum].helloVerified = false
	fed.mu.Unlock()
	check(t, fed.HandleDecisionEvalOp(ctx, parentNum, "call-parent", validOp) != nil, "unverified circuit must fail")

	// Legacy v1 fails closed.
	seedVerifiedDecisionCircuit(fed, parentNum, "call-parent", parentPub.ID(), ComlinkProtoV1, 4, nil)
	err = fed.HandleDecisionEvalOp(ctx, parentNum, "call-parent", validOp)
	check(t, errors.Is(err, ErrRemoteParentUnsupported), "v1 circuit: %v", err)

	// Restore verified v2 circuit and check stream callID mismatch, payload bounds, bad JSON, unsupported op.
	seedVerifiedDecisionCircuit(fed, parentNum, "call-parent", parentPub.ID(), ComlinkProtoV2, 4, nil)
	err = fed.HandleDecisionEvalOp(ctx, parentNum, "call-wrong", validOp)
	check(t, errors.Is(err, ErrUnauthorizedStream), "wrong callID: %v", err)

	check(t, fed.HandleDecisionEvalOp(ctx, parentNum, "call-parent", remoteOpMessage{NectereOp: OpDecisionEval, MsgID: "m-empty"}) != nil, "empty payload")
	big := json.RawMessage(`"` + strings.Repeat("a", maxDecisionEvalPayloadBytes+1) + `"`)
	err = fed.HandleDecisionEvalOp(ctx, parentNum, "call-parent", remoteOpMessage{NectereOp: OpDecisionEval, MsgID: "m-big", Payload: big})
	check(t, errors.Is(err, ErrFrameTooLarge), "oversized payload: %v", err)
	check(t, fed.HandleDecisionEvalOp(ctx, parentNum, "call-parent", remoteOpMessage{NectereOp: OpDecisionEval, MsgID: "m-bad", Payload: json.RawMessage("{")}) != nil, "malformed json")
	check(t, fed.HandleDecisionEvalOp(ctx, parentNum, "call-parent", remoteOpMessage{NectereOp: "unknown_op", MsgID: "m-unk", Payload: validPayload}) != nil, "unknown op")
	check(t, calls.Load() == 0, "expected 0 runner calls on rejected inputs, got %d", calls.Load())

	// Valid request succeeds and duplicate MsgID is deduplicated.
	must(t, fed.HandleDecisionEvalOp(ctx, parentNum, "call-parent", validOp))
	reply := mustRecv(t, srv.sayCh, 2*time.Second, "decision_eval_resp")
	var replyOp remoteOpMessage
	must(t, json.Unmarshal([]byte(reply.Text), &replyOp))
	check(t, replyOp.NectereOp == OpDecisionEvalResp && len(replyOp.Payload) > 0, "unexpected reply op: %+v", replyOp)
	must(t, fed.HandleDecisionEvalOp(ctx, parentNum, "call-parent", validOp))
	check(t, calls.Load() == 1, "expected duplicate MsgID suppressed, got %d calls", calls.Load())

	// Cross-peer OpDecisionEvalResp spoofing is rejected fail-closed.
	seedVerifiedDecisionCircuit(fed, otherNum, "call-other", otherPub.ID(), ComlinkProtoV2, 4, nil)
	ch := make(chan DecisionEvalWireResponse, 1)
	st := fed.getOrCreateDecisionEvalState()
	st.mu.Lock()
	st.pending["req-bound"] = pendingDecisionEval{ch: ch, peerNum: parentNum}
	st.mu.Unlock()
	spoofPayload, err := json.Marshal(DecisionEvalWireResponse{RequestID: "req-bound", Error: "spoofed"})
	must(t, err)
	err = fed.HandleDecisionEvalOp(ctx, otherNum, "call-other", remoteOpMessage{NectereOp: OpDecisionEvalResp, MsgID: "m-spoof", Payload: spoofPayload})
	check(t, errors.Is(err, ErrUnauthorizedStream), "expected ErrUnauthorizedStream on spoofed reply, got %v", err)
	select {
	case got := <-ch:
		t.Fatalf("spoofed response delivered: %+v", got)
	default:
	}

	// Disabled local runner returns ErrDecisionsEvalDisabled and sends correlated error reply.
	fed.SetDecisionsRunner(nil)
	disOp := remoteOpMessage{NectereOp: OpDecisionEval, ProtoVersion: ComlinkProtoV2, MsgID: "m-dis", Payload: validPayload}
	err = fed.HandleDecisionEvalOp(ctx, parentNum, "call-parent", disOp)
	check(t, errors.Is(err, ErrDecisionsEvalDisabled), "expected ErrDecisionsEvalDisabled, got %v", err)
	errReply := mustRecv(t, srv.sayCh, 2*time.Second, "disabled reply")
	var errReplyOp remoteOpMessage
	must(t, json.Unmarshal([]byte(errReply.Text), &errReplyOp))
	var wireErr DecisionEvalWireResponse
	must(t, json.Unmarshal(errReplyOp.Payload, &wireErr))
	check(t, wireErr.RequestID == "req-1" && strings.Contains(wireErr.Error, "disabled"), "unexpected wire error: %+v", wireErr)
}

func TestDecisionEvalOps_ConcurrentRace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	callerNum := testPeerNum("rc", "a")
	decNum := testPeerNum("rc", "b")
	callerID, callerPub := mustID(t)
	decID, decPub := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, callerNum, nil, ClientOptions{})
	clientB, srvB := startFakeHandsetWithOpts(t, decNum, nil, ClientOptions{})
	mustReg(t, clientA, 32)
	mustReg(t, clientB, 32)

	caller := NewFederationBridgeWithOptions(clientA, nil, FederationOptions{
		SelfNumber:        callerNum,
		DaemonIdentity:    &callerID,
		AllowedWorkersRaw: decNum + "=" + decPub.ID(),
	})
	defer caller.Close()
	responder := NewFederationBridgeWithOptions(clientB, nil, FederationOptions{
		SelfNumber:        decNum,
		DaemonIdentity:    &decID,
		AllowedParentsRaw: callerNum + "=" + callerPub.ID(),
	})
	defer responder.Close()

	seedVerifiedDecisionCircuit(caller, decNum, "call-ab", decPub.ID(), ComlinkProtoV3, 6, []string{CapabilityDecisionsAPI})
	seedVerifiedDecisionCircuit(responder, callerNum, "call-ba", callerPub.ID(), ComlinkProtoV3, 6, nil)

	runner := newBridgeTestDecisionRunner(t, &mockBridgeDecisionTransport{
		fn: func(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			choice := "standard"
			if len(req.Input) > 0 && req.Input[0].Text != nil && strings.Contains(req.Input[0].Text.Text, "want-critical") {
				choice = "critical"
			}
			return decisions.CreateDecisionResponse{
				Answers: map[string]decisions.Answer{
					"cost_tier": {Confidence: 0.9, Choice: &decisions.ChoiceAnswer{Choice: choice}},
				},
			}, nil
		},
	})
	responder.SetDecisionsRunner(runner)

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case s := <-srvA.sayCh:
				var op remoteOpMessage
				if json.Unmarshal([]byte(s.Text), &op) == nil {
					go func(m remoteOpMessage) {
						_ = responder.HandleDecisionEvalOp(ctx, callerNum, "call-ba", m)
					}(op)
				}
			}
		}
	}()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case s := <-srvB.sayCh:
				var op remoteOpMessage
				if json.Unmarshal([]byte(s.Text), &op) == nil {
					go func(m remoteOpMessage) {
						_ = caller.HandleDecisionEvalOp(ctx, decNum, "call-ab", m)
					}(op)
				}
			}
		}
	}()

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			want := "standard"
			purpose := "want-standard"
			if idx%2 == 1 {
				want = "critical"
				purpose = "want-critical"
				responder.SetDecisionsRunner(runner)
			}
			spec := decisions.BuildCostRouterPrompt(decisions.CostRouterInput{TaskName: "t", Purpose: purpose})
			res, peer, err := caller.EvaluateRemoteDecision(ctx, "", spec, decisions.ShadowMeta{})
			if err != nil {
				t.Errorf("worker %d err: %v", idx, err)
				return
			}
			got, _, ok := res.ChoiceAnswer("cost_tier")
			if !ok || got != want || peer != decNum {
				t.Errorf("worker %d got (%q, %v, %s), want (%q, true, %s)", idx, got, ok, peer, want, decNum)
			}
		}(i)
	}
	wg.Wait()
}

func TestDecisionEvalOps_RemoteContextErrorPreserved(t *testing.T) {
	check(t, errors.Is(decodeDecisionEvalWireError("context deadline exceeded"), context.DeadlineExceeded), "exact deadline error")
	check(t, errors.Is(decodeDecisionEvalWireError("transport: context deadline exceeded"), context.DeadlineExceeded), "wrapped deadline error")
	check(t, errors.Is(decodeDecisionEvalWireError("context canceled"), context.Canceled), "exact canceled error")
	check(t, errors.Is(decodeDecisionEvalWireError("transport: context canceled"), context.Canceled), "wrapped canceled error")
	plain := decodeDecisionEvalWireError("boom")
	check(t, plain.Error() == "boom" && !errors.Is(plain, context.DeadlineExceeded) && !errors.Is(plain, context.Canceled), "plain error: %v", plain)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	callerNum := testPeerNum("ctx", "a")
	decNum := testPeerNum("ctx", "b")
	callerID, callerPub := mustID(t)
	decID, decPub := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, callerNum, nil, ClientOptions{})
	clientB, srvB := startFakeHandsetWithOpts(t, decNum, nil, ClientOptions{})
	mustReg(t, clientA, 32)
	mustReg(t, clientB, 32)

	caller := NewFederationBridgeWithOptions(clientA, nil, FederationOptions{
		SelfNumber:        callerNum,
		DaemonIdentity:    &callerID,
		AllowedWorkersRaw: decNum + "=" + decPub.ID(),
	})
	defer caller.Close()
	responder := NewFederationBridgeWithOptions(clientB, nil, FederationOptions{
		SelfNumber:        decNum,
		DaemonIdentity:    &decID,
		AllowedParentsRaw: callerNum + "=" + callerPub.ID(),
	})
	defer responder.Close()

	seedVerifiedDecisionCircuit(caller, decNum, "call-ab", decPub.ID(), ComlinkProtoV3, 4, []string{CapabilityDecisionsAPI})
	seedVerifiedDecisionCircuit(responder, callerNum, "call-ba", callerPub.ID(), ComlinkProtoV3, 4, nil)

	// Return DeadlineExceeded remotely well before caller's 5s ctx expires.
	runner := newBridgeTestDecisionRunner(t, &mockBridgeDecisionTransport{
		fn: func(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			return decisions.CreateDecisionResponse{}, context.DeadlineExceeded
		},
	})
	responder.SetDecisionsRunner(runner)

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case s := <-srvA.sayCh:
				var op remoteOpMessage
				if json.Unmarshal([]byte(s.Text), &op) == nil {
					_ = responder.HandleDecisionEvalOp(ctx, callerNum, "call-ba", op)
				}
			}
		}
	}()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case s := <-srvB.sayCh:
				var op remoteOpMessage
				if json.Unmarshal([]byte(s.Text), &op) == nil {
					_ = caller.HandleDecisionEvalOp(ctx, decNum, "call-ab", op)
				}
			}
		}
	}()

	spec := decisions.BuildCostRouterPrompt(decisions.CostRouterInput{TaskName: "t_to", Purpose: "remote timeout"})
	_, _, err := caller.EvaluateRemoteDecision(ctx, decNum, spec, decisions.ShadowMeta{})
	check(t, errors.Is(err, context.DeadlineExceeded), "expected DeadlineExceeded from remote wire reply, got %v", err)

	// Already-expired deadline fails immediately without sending a frame.
	expiredCtx, expiredCancel := context.WithDeadline(ctx, time.Now().Add(-time.Millisecond))
	defer expiredCancel()
	_, _, expErr := caller.EvaluateRemoteDecision(expiredCtx, decNum, spec, decisions.ShadowMeta{})
	check(t, errors.Is(expErr, context.DeadlineExceeded), "expected DeadlineExceeded for expired ctx, got %v", expErr)
	select {
	case s := <-srvA.sayCh:
		t.Fatalf("unexpected frame sent for expired ctx: %+v", s)
	default:
	}
}
