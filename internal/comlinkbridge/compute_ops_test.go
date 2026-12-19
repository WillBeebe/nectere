package comlinkbridge

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/compute"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func testComputeCallID(n int) string {
	return fmt.Sprintf("%064x", n)
}

func seedVerifiedComputeCircuit(fed *FederationBridge, peerNum, callID, pubID string, protoVer int, inbound bool, capInfo HostCapacity) {
	if capInfo.UpdatedAt.IsZero() {
		capInfo.UpdatedAt = time.Now().UTC()
	}
	var quoteUpdatedAt time.Time
	if capInfo.ComputeQuote != nil {
		quoteUpdatedAt = capInfo.UpdatedAt
	}
	fed.mu.Lock()
	fed.circuits[peerNum] = &hostCircuit{
		peerNumber:            peerNum,
		callID:                callID,
		state:                 CircuitOnline,
		inbound:               inbound,
		answered:              true,
		protoVersion:          protoVer,
		helloVerified:         true,
		peerPubID:             pubID,
		capacity:              cloneHostCapacity(capInfo),
		computeQuoteUpdatedAt: quoteUpdatedAt,
	}
	fed.callToPeer[callID] = peerNum
	fed.publishPeerDirSnapshotLocked()
	fed.mu.Unlock()
}

func waitForComputeCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func startBidirectionalComputeRelay(ctx context.Context, numA, numB string, srvA, srvB *fakeHandsetServer, callA, callB string) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case s := <-srvA.sayCh:
				if s.Call != callA {
					continue
				}
				srvB.emitEvent(Event{
					Type: "say",
					Call: callB,
					From: numA,
					Text: s.Text,
				})
			}
		}
	}()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case s := <-srvB.sayCh:
				if s.Call != callB {
					continue
				}
				srvA.emitEvent(Event{
					Type: "say",
					Call: callA,
					From: numB,
					Text: s.Text,
				})
			}
		}
	}()
}

func TestComputeOps_BidirectionalVerifiedHandshakeAndQuotes(t *testing.T) {
	check(t, OpComputeReq == "compute_req", "OpComputeReq=%q", OpComputeReq)
	check(t, OpComputeResp == "compute_resp", "OpComputeResp=%q", OpComputeResp)
	check(t, IsComputeOp(OpComputeReq) && IsComputeOp(OpComputeResp), "IsComputeOp")
	check(t, !IsComputeOp(OpHostHello), "IsComputeOp false for host_hello")
	check(t, IsKnownFederationOp(OpComputeReq) && IsKnownFederationOp(OpComputeResp), "IsKnownFederationOp")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	numA := testPeerNum("cmp", "a")
	numB := testPeerNum("cmp", "b")
	idA, pubA := mustID(t)
	idB, pubB := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, numA, []Contact{{Name: "elora", Number: numB, CommunicationApproved: true}}, ClientOptions{})
	clientB, srvB := startFakeHandsetWithOpts(t, numB, []Contact{{Name: "mac", Number: numA, CommunicationApproved: true}}, ClientOptions{})
	mustReg(t, clientA, 32)
	mustReg(t, clientB, 32)

	// Both sides configure each other ONLY in AllowedWorkers (NOT AllowedParents)
	// with pinned Ed25519 keys.
	bridgeA := StartWithClientOptions(ctx, clientA, nil, "", nil, FederationOptions{
		SelfNumber:        numA,
		DaemonIdentity:    &idA,
		AllowedWorkersRaw: numB + "=" + pubB.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridgeA.Close()

	bridgeB := StartWithClientOptions(ctx, clientB, nil, "", nil, FederationOptions{
		SelfNumber:        numB,
		DaemonIdentity:    &idB,
		AllowedWorkersRaw: numA + "=" + pubA.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridgeB.Close()

	var callsA, callsB atomic.Int32
	var seenPeerA, seenCallA atomic.Value
	var seenPeerB, seenCallB atomic.Value
	var freeCPUB atomic.Int64
	freeCPUB.Store(4000)

	quoteA := func() compute.Quote {
		return compute.Quote{
			Provider:   "mac",
			FreeCPU:    2000,
			FreeMemory: 8192,
			Expires:    time.Now().UTC().Add(2 * time.Minute),
			Isolation:  compute.Cooperative,
		}
	}
	quoteB := func() compute.Quote {
		return compute.Quote{
			Provider:   "elora",
			FreeCPU:    freeCPUB.Load(),
			FreeMemory: 16384,
			Expires:    time.Now().UTC().Add(2 * time.Minute),
			Isolation:  compute.Isolated,
		}
	}
	handleA := func(_ context.Context, peer, call string, payload []byte) ([]byte, error) {
		callsA.Add(1)
		seenPeerA.Store(peer)
		seenCallA.Store(call)
		return append([]byte("mac:"), payload...), nil
	}
	handleB := func(_ context.Context, peer, call string, payload []byte) ([]byte, error) {
		callsB.Add(1)
		seenPeerB.Store(peer)
		seenCallB.Store(call)
		return append([]byte("elora:"), payload...), nil
	}

	must(t, bridgeA.SetCompute(numB, quoteA, handleA))
	must(t, bridgeB.SetCompute(numA, quoteB, handleB))

	// Before call is answered and verified, ComputeCall, ComputeQuote, and ComputeRPC must fail closed.
	_, _, err := bridgeA.ComputeCall(numB)
	check(t, err != nil, "expected ComputeCall before handshake to fail")
	_, ok := bridgeA.ComputeQuote(numB)
	check(t, !ok, "expected ComputeQuote before handshake to be false")
	_, err = bridgeA.ComputeRPC(ctx, numB, []byte("early"))
	check(t, err != nil, "expected ComputeRPC before handshake to fail")

	// Establish real answered call: A dials B (outbound on A, inbound on B).
	callID := testComputeCallID(0x101)
	bridgeA.Federation.mu.Lock()
	bridgeA.Federation.circuits[numB] = &hostCircuit{
		peerNumber: numB,
		callID:     callID,
		state:      CircuitDialing,
		inbound:    false,
		streams:    make(map[streamKey]*virtualStream),
	}
	bridgeA.Federation.callToPeer[callID] = numB
	bridgeA.Federation.mu.Unlock()

	relayCtx, stopRelay := context.WithCancel(ctx)
	defer stopRelay()
	startBidirectionalComputeRelay(relayCtx, numA, numB, srvA, srvB, callID, callID)

	srvB.emitEvent(Event{Type: "ring", Call: callID, From: numA})
	srvA.emitEvent(Event{Type: "answer", Call: callID, From: numB})

	waitForComputeCondition(t, 3*time.Second, "both circuits online and hello-verified", func() bool {
		sa, okA := bridgeA.Federation.CircuitInfo(numB)
		sb, okB := bridgeB.Federation.CircuitInfo(numA)
		return okA && okB && sa.State == CircuitOnline && sa.HelloVerified && sb.State == CircuitOnline && sb.HelloVerified
	})

	check(t, bridgeA.Federation.fariActive(numB, callID) && bridgeB.Federation.fariActive(numA, callID),
		"both endpoints must negotiate the same Fari call before compute RPC")

	// No auto-execution from host_hello.
	check(t, callsA.Load() == 0 && callsB.Load() == 0, "expected 0 handler calls from host_hello, got A=%d B=%d", callsA.Load(), callsB.Load())

	// Fresh quotes propagated via HostCapacity during verified hello in both directions.
	waitForComputeCondition(t, 2*time.Second, "quotes visible in both directions", func() bool {
		_, okA := bridgeA.ComputeQuote(numB)
		_, okB := bridgeB.ComputeQuote(numA)
		return okA && okB
	})
	qFromB, ok := bridgeA.ComputeQuote(numB)
	check(t, ok && qFromB.Provider == "elora" && qFromB.FreeCPU == 4000 && qFromB.Isolation == compute.Isolated, "unexpected quote from B: ok=%v %+v", ok, qFromB)
	qFromA, ok := bridgeB.ComputeQuote(numA)
	check(t, ok && qFromA.Provider == "mac" && qFromA.FreeCPU == 2000 && qFromA.Isolation == compute.Cooperative, "unexpected quote from A: ok=%v %+v", ok, qFromA)

	// ComputeCall returns live connected Client and answered callID in both directions,
	// usable directly with Comlink agreement tools.
	clA, gotCallA, err := bridgeA.ComputeCall(numB)
	must(t, err)
	check(t, clA == clientA && gotCallA == callID, "ComputeCall A got cl=%v call=%q", clA, gotCallA)
	_, err = clA.AgreementOpen(ctx, map[string]any{
		"call":    gotCallA,
		"purpose": "compute-grant",
		"outcome": "signed",
		"scope":   "job-1",
		"nonce":   "nonce-1",
	})
	must(t, err)

	clB, gotCallB, err := bridgeB.ComputeCall(numA)
	must(t, err)
	check(t, clB == clientB && gotCallB == callID, "ComputeCall B got cl=%v call=%q", clB, gotCallB)

	// Bidirectional ComputeRPC: A -> B (outbound circuit) AND B -> A (inbound allowedWorkers-only circuit).
	respAB, err := bridgeA.ComputeRPC(ctx, numB, []byte("job-from-mac"))
	must(t, err)
	check(t, string(respAB) == "elora:job-from-mac", "A->B resp=%q", string(respAB))
	check(t, seenPeerB.Load() == numA && seenCallB.Load() == callID, "B callback binding peer=%v call=%v", seenPeerB.Load(), seenCallB.Load())

	respBA, err := bridgeB.ComputeRPC(ctx, numA, []byte("job-from-elora"))
	must(t, err)
	check(t, string(respBA) == "mac:job-from-elora", "B->A resp=%q", string(respBA))
	check(t, seenPeerA.Load() == numB && seenCallA.Load() == callID, "A callback binding peer=%v call=%v", seenPeerA.Load(), seenCallA.Load())

	// Heartbeat refreshes updated ComputeQuote.
	freeCPUB.Store(6000)
	bridgeB.Federation.SendHeartbeats(ctx)
	waitForComputeCondition(t, 2*time.Second, "updated quote from heartbeat", func() bool {
		q, ok := bridgeA.ComputeQuote(numB)
		return ok && q.FreeCPU == 6000
	})

	// Updating SetCompute on an already-online circuit publishes fresh quote immediately via OpHostCapacity.
	freeCPUB.Store(7500)
	must(t, bridgeB.SetCompute(numA, quoteB, handleB))
	waitForComputeCondition(t, 2*time.Second, "updated quote from SetCompute", func() bool {
		q, ok := bridgeA.ComputeQuote(numB)
		return ok && q.FreeCPU == 7500
	})

	// Clearing SetCompute withdraws quote and disables inbound compute RPCs.
	must(t, bridgeB.SetCompute(numA, nil, nil))
	waitForComputeCondition(t, 2*time.Second, "quote withdrawn after clearing SetCompute", func() bool {
		_, ok := bridgeA.ComputeQuote(numB)
		return !ok
	})
	_, err = bridgeA.ComputeRPC(ctx, numB, []byte("after-clear"))
	check(t, errors.Is(err, ErrComputeDisabled), "expected ErrComputeDisabled after clear, got %v", err)
}

func TestComputeOps_ScopedPeerGatesNonComputeInboundOps(t *testing.T) {
	ctx := context.Background()
	selfNum := testPeerNum("gate", "s")
	peerNum := testPeerNum("gate", "p")
	selfID, _ := mustID(t)
	_, peerPub := mustID(t)

	client, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	mustReg(t, client, 32)

	// Even if peerNum were present in both AllowedParents and AllowedWorkers,
	// SetCompute gates all non-compute inbound ops for that peer.
	bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedParentsRaw: peerNum + "=" + peerPub.ID(),
		AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
	})
	defer bridge.Close()

	var nonComputeHits atomic.Int32
	bridge.Federation.SetInboundHooks(FederationHooks{
		OnTaskDispatch: func(context.Context, InboundMessageContext, remoteOpMessage) error {
			nonComputeHits.Add(1)
			return nil
		},
		OnRepoSyncProbe: func(context.Context, string, string) ([]string, error) {
			nonComputeHits.Add(1)
			return []string{"deadbeef"}, nil
		},
		OnBackpressure: func(context.Context, string, int, uint64) {
			nonComputeHits.Add(1)
		},
	})
	decRunner := newBridgeTestDecisionRunner(t, &mockBridgeDecisionTransport{
		fn: func(context.Context, decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			nonComputeHits.Add(1)
			return decisions.CreateDecisionResponse{}, nil
		},
	})
	bridge.SetDecisionsRunner(decRunner)

	var computeHits atomic.Int32
	must(t, bridge.SetCompute(peerNum, func() compute.Quote {
		return compute.Quote{
			Provider:   "elora",
			FreeCPU:    1000,
			FreeMemory: 2048,
			Expires:    time.Now().UTC().Add(time.Minute),
			Isolation:  compute.Isolated,
		}
	}, func(_ context.Context, peer, call string, payload []byte) ([]byte, error) {
		computeHits.Add(1)
		return payload, nil
	}))

	seedVerifiedComputeCircuit(bridge.Federation, peerNum, "call-gate", peerPub.ID(), ComlinkProtoV2, true, HostCapacity{})

	blockedOps := []remoteOpMessage{
		{NectereOp: OpTaskDispatch, ProtoVersion: ComlinkProtoV2, MsgID: "m-td", SwarmID: "s1", TaskName: "t1"},
		{NectereOp: OpRepoSyncProbe, ProtoVersion: ComlinkProtoV2, MsgID: "m-rs", RepoFingerprint: "fp1", ProbeID: "p1"},
		{NectereOp: OpArtifactChunk, ProtoVersion: ComlinkProtoV2, MsgID: "m-ac", ArtifactTransferID: "x1"},
		{NectereOp: OpBackpressure, ProtoVersion: ComlinkProtoV2, MsgID: "m-bp", QueueDepth: 5},
		{NectereOp: OpDecisionEval, ProtoVersion: ComlinkProtoV2, MsgID: "m-de", Payload: json.RawMessage(`{"request_id":"d1"}`)},
		{NectereOp: OpSwarmRPC, ProtoVersion: ComlinkProtoV2, MsgID: "m-sr", Payload: json.RawMessage(`{}`)},
		{NectereOp: OpWorkspaceMessage, ProtoVersion: ComlinkProtoV2, MsgID: "m-wm", Payload: json.RawMessage(`{}`)},
	}
	for _, op := range blockedOps {
		raw, err := json.Marshal(op)
		must(t, err)
		handled := bridge.Federation.HandleEvent(ctx, Event{
			Type: "say",
			Call: "call-gate",
			From: peerNum,
			Text: string(raw),
		})
		check(t, handled, "expected event consumed for op %s", op.NectereOp)
	}
	// Give any async path a brief moment to prove nothing fired.
	time.Sleep(50 * time.Millisecond)
	check(t, nonComputeHits.Load() == 0, "expected 0 non-compute hook invocations, got %d", nonComputeHits.Load())

	// Allowed: OpHostCapacity updates fresh quote on compute-scoped peer.
	freshQ := compute.Quote{
		Provider:   "mac",
		FreeCPU:    3000,
		FreeMemory: 4096,
		Expires:    time.Now().UTC().Add(time.Minute),
		Isolation:  compute.Cooperative,
	}
	capRaw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostCapacity,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-cap",
		Capacity:     &HostCapacity{UpdatedAt: time.Now().UTC(), ComputeQuote: &freshQ},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: "call-gate", From: peerNum, Text: string(capRaw)})
	gotQ, ok := bridge.ComputeQuote(peerNum)
	check(t, ok && gotQ.FreeCPU == 3000, "expected fresh quote via OpHostCapacity, got ok=%v %+v", ok, gotQ)

	// Allowed: OpComputeReq executes handler and returns OpComputeResp.
	reqPayload, err := json.Marshal(computeWireRequest{RequestID: "req-ok", Payload: []byte("hello")})
	must(t, err)
	reqRaw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpComputeReq,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-creq",
		Payload:      reqPayload,
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: "call-gate", From: peerNum, Text: string(reqRaw)})
	waitForComputeCondition(t, 2*time.Second, "compute handler called", func() bool {
		return computeHits.Load() == 1
	})
	reply := mustRecv(t, srv.sayCh, 2*time.Second, "compute_resp")
	var replyOp remoteOpMessage
	must(t, json.Unmarshal([]byte(reply.Text), &replyOp))
	check(t, replyOp.NectereOp == OpComputeResp, "expected OpComputeResp, got %q", replyOp.NectereOp)
}

func TestComputeOps_QuoteExcludesOfflineStaleExpiredAndInvalid(t *testing.T) {
	ctx := context.Background()
	selfNum := testPeerNum("qex", "s")
	peerNum := testPeerNum("qex", "p")
	rogueNum := testPeerNum("qex", "r")
	selfID, _ := mustID(t)
	_, peerPub := mustID(t)
	_, roguePub := mustID(t)

	client, _ := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	mustReg(t, client, 32)
	bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
	})
	defer bridge.Close()

	baseNow := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	var curNow atomic.Value
	curNow.Store(baseNow)
	st := bridge.Federation.getOrCreateComputeState()
	st.mu.Lock()
	st.nowFn = func() time.Time { return curNow.Load().(time.Time) }
	st.mu.Unlock()

	fresh := compute.Quote{
		Provider:   "elora",
		FreeCPU:    2000,
		FreeMemory: 4096,
		Expires:    baseNow.Add(30 * time.Second),
		Isolation:  compute.Isolated,
	}

	// Valid baseline.
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, "call-q", peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		UpdatedAt:    baseNow,
		ComputeQuote: &fresh,
	})
	got, ok := bridge.ComputeQuote(peerNum)
	check(t, ok && got.Provider == "elora" && got.FreeCPU == 2000, "baseline valid quote failed: ok=%v %+v", ok, got)

	// Expired quote excluded.
	curNow.Store(baseNow.Add(31 * time.Second))
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "expired quote must be excluded")

	// Stale HostCapacity.UpdatedAt excluded even if quote Expires is far in future.
	curNow.Store(baseNow)
	farQuote := fresh
	farQuote.Expires = baseNow.Add(10 * time.Minute)
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, "call-q", peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		UpdatedAt:    baseNow.Add(-(defaultComputeQuoteMaxAge + time.Second)),
		ComputeQuote: &farQuote,
	})
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "stale HostCapacity.UpdatedAt must be excluded")

	// Zero Expires excluded.
	zeroExp := fresh
	zeroExp.Expires = time.Time{}
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, "call-q", peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		UpdatedAt:    baseNow,
		ComputeQuote: &zeroExp,
	})
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "zero Expires must be excluded")

	// Negative FreeCPU / FreeMemory excluded.
	negQuote := fresh
	negQuote.FreeCPU = -1
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, "call-q", peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		UpdatedAt:    baseNow,
		ComputeQuote: &negQuote,
	})
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "negative FreeCPU must be excluded")

	// Missing quote (backward compatibility) returns false.
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, "call-q", peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		UpdatedAt: baseNow,
	})
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "missing quote must return false")

	// Unallowlisted peer excluded.
	seedVerifiedComputeCircuit(bridge.Federation, rogueNum, "call-rogue", roguePub.ID(), ComlinkProtoV2, false, HostCapacity{
		UpdatedAt:    baseNow,
		ComputeQuote: &fresh,
	})
	_, ok = bridge.ComputeQuote(rogueNum)
	check(t, !ok, "unallowlisted peer quote must be excluded")

	// Key pin mismatch excluded.
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, "call-q", roguePub.ID(), ComlinkProtoV2, false, HostCapacity{
		UpdatedAt:    baseNow,
		ComputeQuote: &fresh,
	})
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "pin mismatch quote must be excluded")

	// Unverified, unanswered, v1, offline/reconnecting excluded.
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, "call-q", peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		UpdatedAt:    baseNow,
		ComputeQuote: &fresh,
	})
	bridge.Federation.mu.Lock()
	bridge.Federation.circuits[peerNum].helloVerified = false
	bridge.Federation.mu.Unlock()
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "unverified circuit quote must be excluded")

	// Unverified OpHostCapacity cannot inject ComputeQuote.
	capRaw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostCapacity,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-unver-cap",
		Capacity:     &HostCapacity{ComputeQuote: &fresh},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: "call-q", From: peerNum, Text: string(capRaw)})
	bridge.Federation.mu.Lock()
	injected := bridge.Federation.circuits[peerNum].capacity.ComputeQuote
	bridge.Federation.mu.Unlock()
	check(t, injected == nil, "unverified circuit must strip ComputeQuote on ingress")

	seedVerifiedComputeCircuit(bridge.Federation, peerNum, "call-q", peerPub.ID(), ComlinkProtoV1, false, HostCapacity{
		UpdatedAt:    baseNow,
		ComputeQuote: &fresh,
	})
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "v1 circuit quote must be excluded")

	// Hangup wipes quote and marks peer offline.
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, "call-q", peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		UpdatedAt:    baseNow,
		ComputeQuote: &fresh,
	})
	bridge.Federation.HandleEvent(ctx, Event{Type: "hangup", Call: "call-q", From: peerNum})
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "hung-up circuit quote must be excluded")

	// Disconnected handset client excludes quote & ComputeCall.
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, "call-q2", peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		UpdatedAt:    baseNow,
		ComputeQuote: &fresh,
	})
	client.Close()
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "disconnected client quote must be excluded")
	_, _, err = bridge.ComputeCall(peerNum)
	check(t, errors.Is(err, ErrComputeCircuitClosed), "disconnected client ComputeCall expected ErrComputeCircuitClosed, got %v", err)
}

func TestComputeOps_FailClosedSecurityAndExactPeerCallBinding(t *testing.T) {
	ctx := context.Background()
	selfNum := testPeerNum("sec", "s")
	peer1 := testPeerNum("sec", "1")
	peer2 := testPeerNum("sec", "2")
	rogue := testPeerNum("sec", "r")
	selfID, _ := mustID(t)
	_, pub1 := mustID(t)
	_, pub2 := mustID(t)
	_, pubRogue := mustID(t)

	// Nil receiver safety.
	var nilBridge *Bridge
	check(t, nilBridge.SetCompute(peer1, nil, nil) != nil, "nil Bridge SetCompute")
	_, nilErr := nilBridge.ComputeRPC(ctx, peer1, []byte("x"))
	check(t, nilErr != nil, "nil Bridge ComputeRPC")
	_, _, nilErr = nilBridge.ComputeCall(peer1)
	check(t, nilErr != nil, "nil Bridge ComputeCall")
	_, ok := nilBridge.ComputeQuote(peer1)
	check(t, !ok, "nil Bridge ComputeQuote")

	client, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	mustReg(t, client, 32)
	bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedWorkersRaw: peer1 + "=" + pub1.ID() + "," + peer2 + "=" + pub2.ID(),
	})
	defer bridge.Close()

	// SetCompute input validation.
	check(t, errors.Is(bridge.SetCompute("", nil, nil), ErrComputePeerRequired), "empty peer")
	check(t, bridge.SetCompute("invalid-peer", nil, nil) != nil, "invalid peer")
	check(t, bridge.SetCompute(selfNum, nil, nil) != nil, "self peer")

	// Register handler ONLY for peer1 (NOT peer2).
	var handlerCalls atomic.Int32
	must(t, bridge.SetCompute(peer1, nil, func(_ context.Context, peer, call string, payload []byte) ([]byte, error) {
		handlerCalls.Add(1)
		if peer != peer1 || call != "call-p1" {
			return nil, fmt.Errorf("unexpected binding peer=%s call=%s", peer, call)
		}
		return append([]byte("ok:"), payload...), nil
	}))

	validPayload, err := json.Marshal(computeWireRequest{RequestID: "req-1", Payload: []byte("abc")})
	must(t, err)
	validOp := remoteOpMessage{NectereOp: OpComputeReq, ProtoVersion: ComlinkProtoV2, MsgID: "m-1", Payload: validPayload}

	// Rogue peer fails closed.
	seedVerifiedComputeCircuit(bridge.Federation, rogue, "call-rogue", pubRogue.ID(), ComlinkProtoV2, true, HostCapacity{})
	err = bridge.Federation.HandleComputeOp(ctx, rogue, "call-rogue", validOp)
	check(t, errors.Is(err, ErrPeerNotAllowed), "rogue peer: %v", err)

	// Key pin mismatch fails closed.
	seedVerifiedComputeCircuit(bridge.Federation, peer1, "call-p1", pubRogue.ID(), ComlinkProtoV2, true, HostCapacity{})
	err = bridge.Federation.HandleComputeOp(ctx, peer1, "call-p1", validOp)
	check(t, errors.Is(err, ErrPeerKeyPinMismatch), "pin mismatch: %v", err)

	// Unverified circuit fails closed.
	seedVerifiedComputeCircuit(bridge.Federation, peer1, "call-p1", pub1.ID(), ComlinkProtoV2, true, HostCapacity{})
	bridge.Federation.mu.Lock()
	bridge.Federation.circuits[peer1].helloVerified = false
	bridge.Federation.mu.Unlock()
	check(t, bridge.Federation.HandleComputeOp(ctx, peer1, "call-p1", validOp) != nil, "unverified circuit")

	// Unanswered circuit fails closed.
	seedVerifiedComputeCircuit(bridge.Federation, peer1, "call-p1", pub1.ID(), ComlinkProtoV2, true, HostCapacity{})
	bridge.Federation.mu.Lock()
	bridge.Federation.circuits[peer1].answered = false
	bridge.Federation.mu.Unlock()
	check(t, bridge.Federation.HandleComputeOp(ctx, peer1, "call-p1", validOp) != nil, "unanswered circuit")

	// Legacy v1 fails closed.
	seedVerifiedComputeCircuit(bridge.Federation, peer1, "call-p1", pub1.ID(), ComlinkProtoV1, true, HostCapacity{})
	err = bridge.Federation.HandleComputeOp(ctx, peer1, "call-p1", validOp)
	check(t, errors.Is(err, ErrRemoteParentUnsupported), "v1 circuit: %v", err)

	// Restore verified v2 circuit: wrong callID and empty callID fail closed.
	seedVerifiedComputeCircuit(bridge.Federation, peer1, "call-p1", pub1.ID(), ComlinkProtoV2, true, HostCapacity{})
	err = bridge.Federation.HandleComputeOp(ctx, peer1, "", validOp)
	check(t, errors.Is(err, ErrUnauthorizedStream), "empty callID: %v", err)
	err = bridge.Federation.HandleComputeOp(ctx, peer1, "call-wrong", validOp)
	check(t, errors.Is(err, ErrUnauthorizedStream), "wrong callID: %v", err)

	// Empty payload, malformed JSON, missing request_id, unknown op fail closed.
	check(t, bridge.Federation.HandleComputeOp(ctx, peer1, "call-p1", remoteOpMessage{NectereOp: OpComputeReq, MsgID: "m-empty"}) != nil, "empty payload")
	check(t, bridge.Federation.HandleComputeOp(ctx, peer1, "call-p1", remoteOpMessage{NectereOp: OpComputeReq, MsgID: "m-bad", Payload: json.RawMessage("{")}) != nil, "malformed json")
	check(t, bridge.Federation.HandleComputeOp(ctx, peer1, "call-p1", remoteOpMessage{NectereOp: OpComputeReq, MsgID: "m-noreq", Payload: json.RawMessage(`{}`)}) != nil, "missing request_id")
	check(t, bridge.Federation.HandleComputeOp(ctx, peer1, "call-p1", remoteOpMessage{NectereOp: "other", MsgID: "m-unk", Payload: validPayload}) != nil, "unknown op")

	// Allowlisted peer2 without SetCompute binding cannot invoke peer1's handler.
	seedVerifiedComputeCircuit(bridge.Federation, peer2, "call-p2", pub2.ID(), ComlinkProtoV2, true, HostCapacity{})
	err = bridge.Federation.HandleComputeOp(ctx, peer2, "call-p2", remoteOpMessage{NectereOp: OpComputeReq, ProtoVersion: ComlinkProtoV2, MsgID: "m-p2", Payload: validPayload})
	check(t, errors.Is(err, ErrComputeDisabled), "unbound peer2: %v", err)
	_ = mustRecv(t, srv.sayCh, 2*time.Second, "disabled reply for peer2")
	check(t, handlerCalls.Load() == 0, "expected 0 handler calls on rejected inputs, got %d", handlerCalls.Load())

	// Valid request succeeds and duplicate MsgID is suppressed.
	must(t, bridge.Federation.HandleComputeOp(ctx, peer1, "call-p1", validOp))
	reply := mustRecv(t, srv.sayCh, 2*time.Second, "compute_resp")
	var replyOp remoteOpMessage
	must(t, json.Unmarshal([]byte(reply.Text), &replyOp))
	var wireResp computeWireResponse
	must(t, json.Unmarshal(replyOp.Payload, &wireResp))
	check(t, wireResp.RequestID == "req-1" && string(wireResp.Payload) == "ok:abc" && wireResp.Error == "", "unexpected wireResp: %+v", wireResp)

	must(t, bridge.Federation.HandleComputeOp(ctx, peer1, "call-p1", validOp))
	check(t, handlerCalls.Load() == 1, "expected duplicate MsgID suppressed, got %d calls", handlerCalls.Load())

	// Cross-peer AND cross-callID OpComputeResp spoofing rejected fail-closed.
	waitCh := make(chan computeWireResponse, 1)
	st := bridge.Federation.getOrCreateComputeState()
	st.mu.Lock()
	st.pending["req-bound"] = pendingComputeRPC{ch: waitCh, peerNum: peer1, callID: "call-p1"}
	st.mu.Unlock()

	spoofPayload, err := json.Marshal(computeWireResponse{RequestID: "req-bound", Payload: []byte("spoof")})
	must(t, err)
	// Wrong peer (peer2 tries to answer peer1's request):
	err = bridge.Federation.HandleComputeOp(ctx, peer2, "call-p2", remoteOpMessage{NectereOp: OpComputeResp, MsgID: "m-sp1", Payload: spoofPayload})
	check(t, errors.Is(err, ErrUnauthorizedStream), "cross-peer spoof: %v", err)
	// Same peer1, but rotated/different callID ("call-p1-new" != "call-p1"):
	seedVerifiedComputeCircuit(bridge.Federation, peer1, "call-p1-new", pub1.ID(), ComlinkProtoV2, true, HostCapacity{})
	err = bridge.Federation.HandleComputeOp(ctx, peer1, "call-p1-new", remoteOpMessage{NectereOp: OpComputeResp, MsgID: "m-sp2", Payload: spoofPayload})
	check(t, errors.Is(err, ErrUnauthorizedStream), "cross-callID spoof: %v", err)
	select {
	case got := <-waitCh:
		t.Fatalf("spoofed response delivered: %+v", got)
	default:
	}
}

func TestComputeOps_BoundedFramesDeadlinesAndMidRPCDrop(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	numA := testPeerNum("lim", "a")
	numB := testPeerNum("lim", "b")
	idA, pubA := mustID(t)
	idB, pubB := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, numA, []Contact{{Name: "elora", Number: numB, CommunicationApproved: true}}, ClientOptions{})
	clientB, srvB := startFakeHandsetWithOpts(t, numB, []Contact{{Name: "mac", Number: numA, CommunicationApproved: true}}, ClientOptions{})
	mustReg(t, clientA, 32)
	mustReg(t, clientB, 32)

	bridgeA := StartWithClientOptions(ctx, clientA, nil, "", nil, FederationOptions{
		SelfNumber:        numA,
		DaemonIdentity:    &idA,
		AllowedWorkersRaw: numB + "=" + pubB.ID(),
	})
	defer bridgeA.Close()

	bridgeB := StartWithClientOptions(ctx, clientB, nil, "", nil, FederationOptions{
		SelfNumber:        numB,
		DaemonIdentity:    &idB,
		AllowedWorkersRaw: numA + "=" + pubA.ID(),
	})
	defer bridgeB.Close()

	var mode atomic.Value
	mode.Store("ok")
	var serverDeadlineSeen atomic.Bool

	must(t, bridgeB.SetCompute(numA, nil, func(reqCtx context.Context, _, _ string, payload []byte) ([]byte, error) {
		if _, ok := reqCtx.Deadline(); ok {
			serverDeadlineSeen.Store(true)
		}
		switch mode.Load().(string) {
		case "oversized":
			return bytes.Repeat([]byte("X"), maxComputePayloadBytes+1), nil
		case "error":
			return nil, errors.New("denied by authority")
		case "block":
			<-reqCtx.Done()
			return nil, reqCtx.Err()
		default:
			return payload, nil
		}
	}))

	callLimA := testComputeCallID(0x201)
	callLimB := testComputeCallID(0x202)
	seedVerifiedComputeCircuit(bridgeA.Federation, numB, callLimA, pubB.ID(), ComlinkProtoV2, false, HostCapacity{})
	seedVerifiedComputeCircuit(bridgeB.Federation, numA, callLimB, pubA.ID(), ComlinkProtoV2, true, HostCapacity{})

	relayCtx, stopRelay := context.WithCancel(ctx)
	defer stopRelay()
	startBidirectionalComputeRelay(relayCtx, numA, numB, srvA, srvB, callLimA, callLimB)

	// Oversized outbound payload fails with ErrFrameTooLarge and never queues.
	_, err := bridgeA.ComputeRPC(ctx, numB, bytes.Repeat([]byte("A"), maxComputePayloadBytes+1))
	check(t, errors.Is(err, ErrFrameTooLarge), "expected ErrFrameTooLarge on oversized request, got %v", err)

	// Oversized inbound wire envelope fails with ErrFrameTooLarge.
	bigWire := json.RawMessage(`"` + strings.Repeat("a", maxComputeWirePayloadBytes+1) + `"`)
	err = bridgeB.Federation.HandleComputeOp(ctx, numA, callLimB, remoteOpMessage{NectereOp: OpComputeReq, MsgID: "m-big", Payload: bigWire})
	check(t, errors.Is(err, ErrFrameTooLarge), "expected ErrFrameTooLarge on oversized inbound, got %v", err)

	// Handler returning oversized response sends correlated ErrFrameTooLarge reply.
	mode.Store("oversized")
	_, err = bridgeA.ComputeRPC(ctx, numB, []byte("want-big"))
	check(t, errors.Is(err, ErrFrameTooLarge), "expected ErrFrameTooLarge on oversized response, got %v", err)

	// Handler returning error propagates cleanly.
	mode.Store("error")
	_, err = bridgeA.ComputeRPC(ctx, numB, []byte("want-err"))
	check(t, err != nil && strings.Contains(err.Error(), "denied by authority"), "expected handler error, got %v", err)
	check(t, serverDeadlineSeen.Load(), "expected handler ctx to carry deadline")

	// Caller timeout returns DeadlineExceeded and leaves 0 queued outbound frames.
	mode.Store("block")
	toCtx, toCancel := context.WithTimeout(ctx, 80*time.Millisecond)
	_, err = bridgeA.ComputeRPC(toCtx, numB, []byte("slow"))
	toCancel()
	check(t, errors.Is(err, context.DeadlineExceeded), "expected DeadlineExceeded, got %v", err)
	bridgeA.Federation.mu.Lock()
	qLen := len(bridgeA.Federation.circuits[numB].queuedOutbound)
	bridgeA.Federation.mu.Unlock()
	check(t, qLen == 0, "expected 0 queued outbound frames after timeout, got %d", qLen)

	// Mid-RPC circuit drop immediately wakes and fails in-flight ComputeRPC with ErrComputeCircuitClosed.
	dropDone := make(chan error, 1)
	go func() {
		longCtx, longCancel := context.WithTimeout(ctx, 5*time.Second)
		defer longCancel()
		_, rpcErr := bridgeA.ComputeRPC(longCtx, numB, []byte("wait-for-drop"))
		dropDone <- rpcErr
	}()
	// Wait until pending entry is registered.
	waitForComputeCondition(t, 2*time.Second, "pending RPC registered", func() bool {
		st := bridgeA.Federation.loadComputeState()
		if st == nil {
			return false
		}
		st.mu.Lock()
		n := len(st.pending)
		st.mu.Unlock()
		return n > 0
	})
	startDrop := time.Now()
	bridgeA.Federation.HandleEvent(ctx, Event{Type: "hangup", Call: callLimA, From: numB})
	select {
	case dropErr := <-dropDone:
		check(t, errors.Is(dropErr, ErrComputeCircuitClosed), "expected ErrComputeCircuitClosed on hangup, got %v", dropErr)
		check(t, time.Since(startDrop) < time.Second, "mid-RPC hangup took too long: %s", time.Since(startDrop))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for mid-RPC hangup failure")
	}
}

func TestComputeOps_WireBackwardCompatibility(t *testing.T) {
	// Legacy HostCapacity JSON without compute_quote unmarshals cleanly.
	legacyJSON := `{"max_local_workers":16,"active_workers":2,"free_slots":14,"host_label":"legacy-node"}`
	var decoded HostCapacity
	must(t, json.Unmarshal([]byte(legacyJSON), &decoded))
	check(t, decoded.MaxLocalWorkers == 16 && decoded.FreeSlots == 14 && decoded.ComputeQuote == nil, "legacy decode: %+v", decoded)

	// Marshaling HostCapacity with nil ComputeQuote omits compute_quote.
	rawWithout, err := json.Marshal(decoded)
	must(t, err)
	check(t, !strings.Contains(string(rawWithout), `"compute_quote"`), "expected compute_quote omitted, got %s", string(rawWithout))

	// Marshaling & cloning HostCapacity with non-nil ComputeQuote round-trips and deep-copies.
	exp := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	decoded.ComputeQuote = &compute.Quote{
		Provider:   "elora",
		FreeCPU:    8000,
		FreeMemory: 32768,
		Expires:    exp,
		Isolation:  compute.Isolated,
	}
	cloned := cloneHostCapacity(decoded)
	check(t, cloned.ComputeQuote != nil && cloned.ComputeQuote != decoded.ComputeQuote, "expected deep copy of ComputeQuote")
	cloned.ComputeQuote.FreeCPU = 100
	check(t, decoded.ComputeQuote.FreeCPU == 8000, "mutating clone must not affect original")

	rawWith, err := json.Marshal(decoded)
	must(t, err)
	var roundTrip HostCapacity
	must(t, json.Unmarshal(rawWith, &roundTrip))
	check(t, roundTrip.ComputeQuote != nil &&
		roundTrip.ComputeQuote.Provider == "elora" &&
		roundTrip.ComputeQuote.FreeCPU == 8000 &&
		roundTrip.ComputeQuote.FreeMemory == 32768 &&
		roundTrip.ComputeQuote.Expires.Equal(exp) &&
		roundTrip.ComputeQuote.Isolation == compute.Isolated, "round-trip mismatch: %+v", roundTrip.ComputeQuote)
}

func TestComputeOps_ConcurrentBidirectionalRace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	numA := testPeerNum("crace", "a")
	numB := testPeerNum("crace", "b")
	idA, pubA := mustID(t)
	idB, pubB := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, numA, []Contact{{Name: "elora", Number: numB, CommunicationApproved: true}}, ClientOptions{})
	clientB, srvB := startFakeHandsetWithOpts(t, numB, []Contact{{Name: "mac", Number: numA, CommunicationApproved: true}}, ClientOptions{})
	mustReg(t, clientA, 32)
	mustReg(t, clientB, 32)

	bridgeA := StartWithClientOptions(ctx, clientA, nil, "", nil, FederationOptions{
		SelfNumber:        numA,
		DaemonIdentity:    &idA,
		AllowedWorkersRaw: numB + "=" + pubB.ID(),
	})
	defer bridgeA.Close()

	bridgeB := StartWithClientOptions(ctx, clientB, nil, "", nil, FederationOptions{
		SelfNumber:        numB,
		DaemonIdentity:    &idB,
		AllowedWorkersRaw: numA + "=" + pubA.ID(),
	})
	defer bridgeB.Close()

	qA := compute.Quote{Provider: "mac", FreeCPU: 2000, FreeMemory: 4096, Expires: time.Now().UTC().Add(time.Minute), Isolation: compute.Cooperative}
	qB := compute.Quote{Provider: "elora", FreeCPU: 4000, FreeMemory: 8192, Expires: time.Now().UTC().Add(time.Minute), Isolation: compute.Isolated}

	must(t, bridgeA.SetCompute(numB, func() compute.Quote { return qA }, func(_ context.Context, _, _ string, p []byte) ([]byte, error) {
		return append([]byte("A:"), p...), nil
	}))
	must(t, bridgeB.SetCompute(numA, func() compute.Quote { return qB }, func(_ context.Context, _, _ string, p []byte) ([]byte, error) {
		return append([]byte("B:"), p...), nil
	}))

	callRaceA := testComputeCallID(0x301)
	callRaceB := testComputeCallID(0x302)
	seedVerifiedComputeCircuit(bridgeA.Federation, numB, callRaceA, pubB.ID(), ComlinkProtoV2, false, HostCapacity{ComputeQuote: &qB})
	seedVerifiedComputeCircuit(bridgeB.Federation, numA, callRaceB, pubA.ID(), ComlinkProtoV2, true, HostCapacity{ComputeQuote: &qA})

	relayCtx, stopRelay := context.WithCancel(ctx)
	defer stopRelay()
	startBidirectionalComputeRelay(relayCtx, numA, numB, srvA, srvB, callRaceA, callRaceB)

	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for i := range 8 {
		wg.Add(2)
		go func(idx int) {
			defer wg.Done()
			req := fmt.Appendf(nil, "a-%d", idx)
			resp, err := bridgeA.ComputeRPC(ctx, numB, req)
			if err != nil {
				errs <- err
				return
			}
			if string(resp) != "B:"+string(req) {
				errs <- fmt.Errorf("A->B mismatch: got %q", string(resp))
			}
			if _, ok := bridgeA.ComputeQuote(numB); !ok {
				errs <- errors.New("A missing B quote")
			}
			if _, _, err := bridgeA.ComputeCall(numB); err != nil {
				errs <- err
			}
		}(i)
		go func(idx int) {
			defer wg.Done()
			req := fmt.Appendf(nil, "b-%d", idx)
			resp, err := bridgeB.ComputeRPC(ctx, numA, req)
			if err != nil {
				errs <- err
				return
			}
			if string(resp) != "A:"+string(req) {
				errs <- fmt.Errorf("B->A mismatch: got %q", string(resp))
			}
			if _, ok := bridgeB.ComputeQuote(numA); !ok {
				errs <- errors.New("B missing A quote")
			}
			if _, _, err := bridgeB.ComputeCall(numA); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		must(t, err)
	}
}

func TestComputeOps_IncompleteHandshakeInvokesNeitherCallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	numA := testPeerNum("inc", "a")
	numB := testPeerNum("inc", "b")
	idA, _ := mustID(t)
	idB, pubB := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, numA, nil, ClientOptions{})
	mustReg(t, clientA, 32)

	bridgeA := StartWithClientOptions(ctx, clientA, nil, "", nil, FederationOptions{
		SelfNumber:        numA,
		DaemonIdentity:    &idA,
		AllowedWorkersRaw: numB + "=" + pubB.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridgeA.Close()

	var quoteCalls, handleCalls atomic.Int32
	must(t, bridgeA.SetCompute(numB, func() compute.Quote {
		quoteCalls.Add(1)
		return compute.Quote{
			Provider:   "mac",
			FreeCPU:    2000,
			FreeMemory: 4096,
			Expires:    time.Now().UTC().Add(2 * time.Minute),
			Isolation:  compute.Cooperative,
		}
	}, func(_ context.Context, _, _ string, p []byte) ([]byte, error) {
		handleCalls.Add(1)
		return p, nil
	}))

	callA := testComputeCallID(0x401)
	bridgeA.Federation.mu.Lock()
	bridgeA.Federation.circuits[numB] = &hostCircuit{
		peerNumber: numB,
		callID:     callA,
		state:      CircuitDialing,
		inbound:    false,
		streams:    make(map[streamKey]*virtualStream),
	}
	bridgeA.Federation.callToPeer[callA] = numB
	bridgeA.Federation.mu.Unlock()

	// Answer triggers A's initial challenge host_hello (no quote).
	srvA.emitEvent(Event{Type: "answer", Call: callA, From: numB})
	initHello := waitForSayOp(t, srvA, callA, OpHostHello, 2*time.Second)
	check(t, initHello.Capacity == nil || initHello.Capacity.ComputeQuote == nil, "initial hello must not carry ComputeQuote")
	check(t, quoteCalls.Load() == 0 && handleCalls.Load() == 0, "answer must invoke neither callback: quote=%d handle=%d", quoteCalls.Load(), handleCalls.Load())

	// Peer B sends a valid signed initial host_hello WITHOUT echoing A's fresh helloNonce.
	peerNonce := strings.Repeat("b", 32)
	initPeerHello := buildPeerSignedHello(t, idB, numB, numA, peerNonce, "", &HostCapacity{
		UpdatedAt: time.Now().UTC(),
		ComputeQuote: &compute.Quote{
			Provider:   "elora",
			FreeCPU:    4000,
			FreeMemory: 8192,
			Expires:    time.Now().UTC().Add(2 * time.Minute),
			Isolation:  compute.Isolated,
		},
	})
	srvA.emitEvent(Event{Type: "say", Call: callA, From: numB, Text: string(initPeerHello)})

	// A replies echoing peerNonce, still WITHOUT verifying B or invoking quote/handle callbacks.
	echoHello := waitForSayOp(t, srvA, callA, OpHostHello, 2*time.Second)
	check(t, echoHello.EchoNonce == peerNonce, "expected echo of peerNonce, got %q", echoHello.EchoNonce)
	check(t, echoHello.Capacity == nil || echoHello.Capacity.ComputeQuote == nil, "unverified hello echo must NOT carry ComputeQuote")
	time.Sleep(30 * time.Millisecond)
	check(t, quoteCalls.Load() == 0 && handleCalls.Load() == 0, "incomplete handshake must invoke neither callback: quote=%d handle=%d", quoteCalls.Load(), handleCalls.Load())
	_, ok := bridgeA.ComputeQuote(numB)
	check(t, !ok, "incomplete handshake must not expose peer quote")

	// Now peer B completes the challenge by echoing A's fresh helloNonce.
	completeHello := buildPeerSignedHello(t, idB, numB, numA, peerNonce, initHello.HelloNonce, &HostCapacity{
		UpdatedAt: time.Now().UTC(),
		ComputeQuote: &compute.Quote{
			Provider:   "elora",
			FreeCPU:    4000,
			FreeMemory: 8192,
			Expires:    time.Now().UTC().Add(2 * time.Minute),
			Isolation:  compute.Isolated,
		},
	})
	srvA.emitEvent(Event{Type: "say", Call: callA, From: numB, Text: string(completeHello)})

	// Now A becomes verified, invokes quote callback once, publishes OpHostCapacity, and never auto-executes handle.
	capOp := waitForSayOp(t, srvA, callA, OpHostCapacity, 2*time.Second)
	check(t, capOp.Capacity != nil && capOp.Capacity.ComputeQuote != nil && capOp.Capacity.ComputeQuote.Provider == "mac", "expected verified OpHostCapacity with quote, got %+v", capOp.Capacity)
	check(t, quoteCalls.Load() >= 1 && handleCalls.Load() == 0, "post-verify expected quote>=1 handle=0, got quote=%d handle=%d", quoteCalls.Load(), handleCalls.Load())
	gotQ, ok := bridgeA.ComputeQuote(numB)
	check(t, ok && gotQ.Provider == "elora", "expected peer quote after verification, got ok=%v %+v", ok, gotQ)
}

func TestComputeOps_PreHandshakeComputeReqRejectedSynchronously(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	numA := testPeerNum("ord", "a")
	numB := testPeerNum("ord", "b")
	idA, _ := mustID(t)
	idB, pubB := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, numA, nil, ClientOptions{})
	mustReg(t, clientA, 32)

	bridgeA := StartWithClientOptions(ctx, clientA, nil, "", nil, FederationOptions{
		SelfNumber:        numA,
		DaemonIdentity:    &idA,
		AllowedWorkersRaw: numB + "=" + pubB.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridgeA.Close()

	var handleCalls atomic.Int32
	var seenPayloads sync.Map
	must(t, bridgeA.SetCompute(numB, nil, func(_ context.Context, _, _ string, p []byte) ([]byte, error) {
		handleCalls.Add(1)
		seenPayloads.Store(string(p), true)
		return append([]byte("ok:"), p...), nil
	}))

	callA := testComputeCallID(0x501)
	bridgeA.Federation.mu.Lock()
	bridgeA.Federation.circuits[numB] = &hostCircuit{
		peerNumber: numB,
		callID:     callA,
		state:      CircuitDialing,
		inbound:    false,
		streams:    make(map[streamKey]*virtualStream),
	}
	bridgeA.Federation.callToPeer[callA] = numB
	bridgeA.Federation.mu.Unlock()

	srvA.emitEvent(Event{Type: "answer", Call: callA, From: numB})
	initHello := waitForSayOp(t, srvA, callA, OpHostHello, 2*time.Second)

	// Emit OpComputeReq BEFORE handshake completes, immediately followed back-to-back
	// by the handshake-completing OpHostHello on the same call.
	earlyWire, err := json.Marshal(computeWireRequest{RequestID: "req-early", Payload: []byte("early-exec")})
	must(t, err)
	earlyRaw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpComputeReq,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-early-req",
		Payload:      earlyWire,
	})
	must(t, err)
	completeHello := buildPeerSignedHello(t, idB, numB, numA, strings.Repeat("c", 32), initHello.HelloNonce, nil)

	srvA.emitEvent(Event{Type: "say", Call: callA, From: numB, Text: string(earlyRaw)})
	srvA.emitEvent(Event{Type: "say", Call: callA, From: numB, Text: string(completeHello)})

	waitForComputeCondition(t, 2*time.Second, "circuit verified after hello", func() bool {
		snap, ok := bridgeA.Federation.CircuitInfo(numB)
		return ok && snap.State == CircuitOnline && snap.HelloVerified
	})
	time.Sleep(60 * time.Millisecond)
	check(t, handleCalls.Load() == 0, "pre-handshake OpComputeReq must be rejected synchronously before async dispatch, got %d calls", handleCalls.Load())
	_, earlyRan := seenPayloads.Load("early-exec")
	check(t, !earlyRan, "pre-handshake payload must never reach callback")

	// Subsequent post-handshake OpComputeReq executes normally.
	afterWire, err := json.Marshal(computeWireRequest{RequestID: "req-after", Payload: []byte("after-hello")})
	must(t, err)
	afterRaw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpComputeReq,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-after-req",
		Payload:      afterWire,
	})
	must(t, err)
	srvA.emitEvent(Event{Type: "say", Call: callA, From: numB, Text: string(afterRaw)})
	waitForComputeCondition(t, 2*time.Second, "post-handshake compute req executed", func() bool {
		return handleCalls.Load() == 1
	})
	respOp := waitForSayOp(t, srvA, callA, OpComputeResp, 2*time.Second)
	var wireResp computeWireResponse
	must(t, json.Unmarshal(respOp.Payload, &wireResp))
	check(t, wireResp.RequestID == "req-after" && string(wireResp.Payload) == "ok:after-hello", "unexpected post-handshake resp: %+v", wireResp)
}

func TestComputeOps_WireStaleAdvertisedCapacityRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	selfNum := testPeerNum("wst", "s")
	peerNum := testPeerNum("wst", "p")
	selfID, _ := mustID(t)
	_, peerPub := mustID(t)

	client, _ := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	mustReg(t, client, 32)
	bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
	})
	defer bridge.Close()

	baseNow := time.Date(2026, 12, 14, 14, 0, 0, 0, time.UTC)
	var curNow atomic.Value
	curNow.Store(baseNow)
	st := bridge.Federation.getOrCreateComputeState()
	st.mu.Lock()
	st.nowFn = func() time.Time { return curNow.Load().(time.Time) }
	st.mu.Unlock()

	callID := testComputeCallID(0x601)
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, callID, peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		UpdatedAt: baseNow,
	})

	futureQuote := compute.Quote{
		Provider:   "elora",
		FreeCPU:    4000,
		FreeMemory: 8192,
		Expires:    baseNow.Add(10 * time.Minute),
		Isolation:  compute.Isolated,
	}

	// 1. Delayed OpHostCapacity older than 90s with future expiry is rejected on wire.
	staleCapRaw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostCapacity,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-stale-cap",
		Capacity: &HostCapacity{
			UpdatedAt:    baseNow.Add(-(defaultComputeQuoteMaxAge + time.Second)),
			ComputeQuote: &futureQuote,
		},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(staleCapRaw)})
	_, ok := bridge.ComputeQuote(peerNum)
	check(t, !ok, "delayed OpHostCapacity >90s old must be rejected even with future expiry")

	// 2. Delayed OpHostHeartbeat older than 90s with future expiry is rejected on wire.
	staleHBRaw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-stale-hb",
		Capacity: &HostCapacity{
			UpdatedAt:    baseNow.Add(-(defaultComputeQuoteMaxAge + 5*time.Second)),
			ComputeQuote: &futureQuote,
		},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(staleHBRaw)})
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "delayed OpHostHeartbeat >90s old must be rejected even with future expiry")

	// 3. Zero UpdatedAt on wire OpHostCapacity is rejected.
	zeroTSRaw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostCapacity,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-zero-ts",
		Capacity: &HostCapacity{
			ComputeQuote: &futureQuote,
		},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(zeroTSRaw)})
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "wire OpHostCapacity with zero UpdatedAt must be rejected")

	// 4. Partially aged wire OpHostCapacity (60s old at receipt) expires 30s later (total 95s > 90s),
	// NOT 90s after receipt time.
	agedCapRaw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostCapacity,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-aged-60s",
		Capacity: &HostCapacity{
			UpdatedAt:    baseNow.Add(-60 * time.Second),
			ComputeQuote: &futureQuote,
		},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(agedCapRaw)})
	got, ok := bridge.ComputeQuote(peerNum)
	check(t, ok && got.FreeCPU == 4000, "60s-old wire quote should still be valid at t=0, got ok=%v %+v", ok, got)

	curNow.Store(baseNow.Add(35 * time.Second))
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "60s-old wire quote must become stale 35s after receipt (95s > 90s)")
}

// Preserve Comlink's shared call ID. A simulated redial completes the ring
// and answer together, before either endpoint sends a signed operation.
func startComputeSwitch(ctx context.Context, numA, numB string, srvA, srvB *fakeHandsetServer) {
	// The fake handsets otherwise allocate identical IDs on simultaneous dials.
	srvB.mu.Lock()
	srvB.nextCallIdx = 1 << 30
	srvB.mu.Unlock()
	go func() {
		calls := make(map[string]bool)
		for {
			select {
			case <-ctx.Done():
				return
			case d := <-srvA.dialCh:
				if d.To == numB {
					calls[d.Call] = true
					srvB.emitEvent(Event{Type: "ring", Call: d.Call, From: numA})
					srvA.emitEvent(Event{Type: "answer", Call: d.Call, From: numB})
				}
			case d := <-srvB.dialCh:
				if d.To == numA {
					calls[d.Call] = true
					srvA.emitEvent(Event{Type: "ring", Call: d.Call, From: numB})
					srvB.emitEvent(Event{Type: "answer", Call: d.Call, From: numA})
				}
			case s := <-srvA.sayCh:
				if calls[s.Call] {
					srvB.emitEvent(Event{Type: "say", Call: s.Call, From: numA, Text: s.Text})
				}
			case s := <-srvB.sayCh:
				if calls[s.Call] {
					srvA.emitEvent(Event{Type: "say", Call: s.Call, From: numB, Text: s.Text})
				}
			}
		}
	}()
}

func TestComputeOps_DropAndReconnectRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	numA := testPeerNum("rec", "a")
	numB := testPeerNum("rec", "b")
	idA, pubA := mustID(t)
	idB, pubB := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, numA, []Contact{{Name: "elora", Number: numB, CommunicationApproved: true}}, ClientOptions{})
	clientB, srvB := startFakeHandsetWithOpts(t, numB, []Contact{{Name: "mac", Number: numA, CommunicationApproved: true}}, ClientOptions{})
	mustReg(t, clientA, 32)
	mustReg(t, clientB, 32)

	// Both sides use AllowedWorkers ONLY (NOT AllowedParents) with fast redial backoff.
	bridgeA := StartWithClientOptions(ctx, clientA, nil, "", nil, FederationOptions{
		SelfNumber:        numA,
		DaemonIdentity:    &idA,
		AllowedWorkersRaw: numB + "=" + pubB.ID(),
		HeartbeatInterval: 30 * time.Second,
		RedialBaseDelay:   20 * time.Millisecond,
		RedialMaxDelay:    80 * time.Millisecond,
	})
	defer bridgeA.Close()

	bridgeB := StartWithClientOptions(ctx, clientB, nil, "", nil, FederationOptions{
		SelfNumber:        numB,
		DaemonIdentity:    &idB,
		AllowedWorkersRaw: numA + "=" + pubA.ID(),
		HeartbeatInterval: 30 * time.Second,
		RedialBaseDelay:   20 * time.Millisecond,
		RedialMaxDelay:    80 * time.Millisecond,
	})
	defer bridgeB.Close()

	var cpuA, cpuB atomic.Int64
	cpuA.Store(2000)
	cpuB.Store(4000)

	must(t, bridgeA.SetCompute(numB, func() compute.Quote {
		return compute.Quote{
			Provider:   "mac",
			FreeCPU:    cpuA.Load(),
			FreeMemory: 8192,
			Expires:    time.Now().UTC().Add(2 * time.Minute),
			Isolation:  compute.Cooperative,
		}
	}, func(_ context.Context, _, _ string, p []byte) ([]byte, error) {
		return append([]byte("mac:"), p...), nil
	}))
	must(t, bridgeB.SetCompute(numA, func() compute.Quote {
		return compute.Quote{
			Provider:   "elora",
			FreeCPU:    cpuB.Load(),
			FreeMemory: 16384,
			Expires:    time.Now().UTC().Add(2 * time.Minute),
			Isolation:  compute.Isolated,
		}
	}, func(_ context.Context, _, _ string, p []byte) ([]byte, error) {
		return append([]byte("elora:"), p...), nil
	}))

	// Dynamic Comlink switch routing arbitrary dialed calls and say frames between A and B.
	switchCtx, stopSwitch := context.WithCancel(ctx)
	defer stopSwitch()
	startComputeSwitch(switchCtx, numA, numB, srvA, srvB)

	// Initial dial via TriggerRedialAll (matching Bridge.Start behavior).
	bridgeA.Federation.TriggerRedialAll()

	waitForComputeCondition(t, 3*time.Second, "initial verified compute link and quotes", func() bool {
		qB, okA := bridgeA.ComputeQuote(numB)
		qA, okB := bridgeB.ComputeQuote(numA)
		return okA && okB && qB.FreeCPU == 4000 && qA.FreeCPU == 2000
	})
	_, oldCallA, err := bridgeA.ComputeCall(numB)
	must(t, err)
	_, oldCallB, err := bridgeB.ComputeCall(numA)
	must(t, err)

	resp1, err := bridgeA.ComputeRPC(ctx, numB, []byte("before-drop"))
	must(t, err)
	check(t, string(resp1) == "elora:before-drop", "before-drop resp=%q", string(resp1))

	// Update quotes before drop so we can prove refreshed quotes arrive on the reconnected circuit.
	cpuA.Store(3500)
	cpuB.Store(9500)

	// Mark peers briefly offline in Whois so we can deterministically observe
	// CircuitReconnecting retention and offline quote/call exclusion before redial succeeds.
	srvA.mu.Lock()
	srvA.online[numB] = false
	srvA.mu.Unlock()
	srvB.mu.Lock()
	srvB.online[numA] = false
	srvB.mu.Unlock()

	// Drop the idle AllowedWorkers-only circuit on BOTH ends (zero streams, zero queued outbound).
	srvA.emitEvent(Event{Type: "hangup", Call: oldCallA, From: numB})
	srvB.emitEvent(Event{Type: "hangup", Call: oldCallB, From: numA})

	waitForComputeCondition(t, 2*time.Second, "both circuits retained in CircuitReconnecting and offline", func() bool {
		sa, okA := bridgeA.Federation.CircuitInfo(numB)
		sb, okB := bridgeB.Federation.CircuitInfo(numA)
		return okA && okB && sa.State == CircuitReconnecting && sb.State == CircuitReconnecting
	})
	_, okA := bridgeA.ComputeQuote(numB)
	_, okB := bridgeB.ComputeQuote(numA)
	check(t, !okA && !okB, "quotes must be excluded while reconnecting: A=%v B=%v", okA, okB)
	_, _, errA := bridgeA.ComputeCall(numB)
	_, _, errB := bridgeB.ComputeCall(numA)
	check(t, errA != nil && errB != nil, "ComputeCall must fail while reconnecting: A=%v B=%v", errA, errB)

	// Bring peers back online; automatic redial must establish a NEW verified callID and refresh quotes.
	srvA.mu.Lock()
	srvA.online[numB] = true
	srvA.mu.Unlock()
	srvB.mu.Lock()
	srvB.online[numA] = true
	srvB.mu.Unlock()

	// Wait for automatic redial to establish a NEW verified callID and refresh quotes in both directions.
	waitForComputeCondition(t, 4*time.Second, "reconnected compute circuit with new callID and refreshed quotes", func() bool {
		_, curA, errA := bridgeA.ComputeCall(numB)
		_, curB, errB := bridgeB.ComputeCall(numA)
		if errA != nil || errB != nil || curA == oldCallA || curB == oldCallB || curA != curB {
			return false
		}
		qB, okA := bridgeA.ComputeQuote(numB)
		qA, okB := bridgeB.ComputeQuote(numA)
		return okA && okB && qB.FreeCPU == 9500 && qA.FreeCPU == 3500 &&
			bridgeA.Federation.fariActive(numB, curA) && bridgeB.Federation.fariActive(numA, curB)
	})

	// Subsequent bidirectional ComputeRPC succeeds cleanly on the recovered circuit.
	respAB, err := bridgeA.ComputeRPC(ctx, numB, []byte("after-reconnect-ab"))
	must(t, err)
	check(t, string(respAB) == "elora:after-reconnect-ab", "after-reconnect A->B=%q", string(respAB))

	respBA, err := bridgeB.ComputeRPC(ctx, numA, []byte("after-reconnect-ba"))
	must(t, err)
	check(t, string(respBA) == "mac:after-reconnect-ba", "after-reconnect B->A=%q", string(respBA))
}

func TestComputeOps_RingReplacementFailsInFlightRPCAndClearsStaleQuote(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Ensure numA > numB so inbound ring from numB replaces outbound call on A (no glare reject).
	numA := testPeerNum("rrp", "z")
	numB := testPeerNum("rrp", "a")
	idA, _ := mustID(t)
	idB, pubB := mustID(t)
	idRogue, _ := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, numA, []Contact{{Name: "elora", Number: numB, CommunicationApproved: true}}, ClientOptions{})
	mustReg(t, clientA, 32)

	bridgeA := StartWithClientOptions(ctx, clientA, nil, "", nil, FederationOptions{
		SelfNumber:        numA,
		DaemonIdentity:    &idA,
		AllowedWorkersRaw: numB + "=" + pubB.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridgeA.Close()

	oldCall := testComputeCallID(0x801)
	newCall := testComputeCallID(0x802)
	oldQuote := compute.Quote{
		Provider:   "elora-old",
		FreeCPU:    4000,
		FreeMemory: 8192,
		Expires:    time.Now().UTC().Add(5 * time.Minute),
		Isolation:  compute.Isolated,
	}
	seedVerifiedComputeCircuit(bridgeA.Federation, numB, oldCall, pubB.ID(), ComlinkProtoV2, false, HostCapacity{
		UpdatedAt:    time.Now().UTC(),
		ComputeQuote: &oldQuote,
	})
	qBefore, ok := bridgeA.ComputeQuote(numB)
	check(t, ok && qBefore.Provider == "elora-old", "expected initial quote before ring replacement")

	// Start in-flight ComputeRPC on oldCall with long 5s timeout.
	rpcDone := make(chan error, 1)
	go func() {
		longCtx, longCancel := context.WithTimeout(ctx, 5*time.Second)
		defer longCancel()
		_, rpcErr := bridgeA.ComputeRPC(longCtx, numB, []byte("in-flight-on-old-call"))
		rpcDone <- rpcErr
	}()
	waitForComputeCondition(t, 2*time.Second, "pending RPC registered on oldCall", func() bool {
		st := bridgeA.Federation.loadComputeState()
		if st == nil {
			return false
		}
		st.mu.Lock()
		n := len(st.pending)
		st.mu.Unlock()
		return n > 0
	})

	// Reconnecting peer rings on newCall, replacing oldCall.
	replaceStart := time.Now()
	srvA.emitEvent(Event{Type: "ring", Call: newCall, From: numB})

	select {
	case rpcErr := <-rpcDone:
		check(t, errors.Is(rpcErr, ErrComputeCircuitClosed), "expected ErrComputeCircuitClosed on ring replacement, got %v", rpcErr)
		check(t, time.Since(replaceStart) < time.Second, "ring replacement took too long to fail in-flight RPC: %s", time.Since(replaceStart))
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight ComputeRPC hung after ring call replacement")
	}

	// Complete handshake on newCall with Capacity=nil; old call's quote MUST NOT survive.
	ringHello := waitForSayOp(t, srvA, newCall, OpHostHello, 2*time.Second)
	completeHello := buildPeerSignedHello(t, idB, numB, numA, strings.Repeat("d", 32), ringHello.HelloNonce, nil)
	srvA.emitEvent(Event{Type: "say", Call: newCall, From: numB, Text: string(completeHello)})
	waitForComputeCondition(t, 2*time.Second, "newCall verified online", func() bool {
		snap, ok := bridgeA.Federation.CircuitInfo(numB)
		return ok && snap.CallID == newCall && snap.State == CircuitOnline && snap.HelloVerified
	})
	_, ok = bridgeA.ComputeQuote(numB)
	check(t, !ok, "stale ComputeQuote from replaced call must not survive when new hello omits Capacity")

	// Also verify rejectCircuitOnAuthError immediately fails in-flight ComputeRPCs.
	authDone := make(chan error, 1)
	go func() {
		longCtx, longCancel := context.WithTimeout(ctx, 5*time.Second)
		defer longCancel()
		_, rpcErr := bridgeA.ComputeRPC(longCtx, numB, []byte("in-flight-before-auth-err"))
		authDone <- rpcErr
	}()
	waitForComputeCondition(t, 2*time.Second, "pending RPC registered on newCall", func() bool {
		st := bridgeA.Federation.loadComputeState()
		if st == nil {
			return false
		}
		st.mu.Lock()
		n := len(st.pending)
		st.mu.Unlock()
		return n > 0
	})
	authStart := time.Now()
	badKeyHello := buildPeerSignedHello(t, idRogue, numB, numA, strings.Repeat("e", 32), "", nil)
	srvA.emitEvent(Event{Type: "say", Call: newCall, From: numB, Text: string(badKeyHello)})
	select {
	case rpcErr := <-authDone:
		check(t, errors.Is(rpcErr, ErrComputeCircuitClosed), "expected ErrComputeCircuitClosed on auth error rejection, got %v", rpcErr)
		check(t, time.Since(authStart) < time.Second, "auth error took too long to fail in-flight RPC: %s", time.Since(authStart))
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight ComputeRPC hung after rejectCircuitOnAuthError")
	}
}

func TestComputeOps_ClientOnlyAllowedWorkersDropAndReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	numA := testPeerNum("cli", "a")
	numB := testPeerNum("cli", "b")
	idA, pubA := mustID(t)
	idB, pubB := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, numA, []Contact{{Name: "elora", Number: numB, CommunicationApproved: true}}, ClientOptions{})
	clientB, srvB := startFakeHandsetWithOpts(t, numB, []Contact{{Name: "mac", Number: numA, CommunicationApproved: true}}, ClientOptions{})
	mustReg(t, clientA, 32)
	mustReg(t, clientB, 32)

	// bridgeA is client-only: AllowedWorkersRaw ONLY, NO SetCompute on bridgeA.
	bridgeA := StartWithClientOptions(ctx, clientA, nil, "", nil, FederationOptions{
		SelfNumber:        numA,
		DaemonIdentity:    &idA,
		AllowedWorkersRaw: numB + "=" + pubB.ID(),
		HeartbeatInterval: 30 * time.Second,
		RedialBaseDelay:   20 * time.Millisecond,
		RedialMaxDelay:    80 * time.Millisecond,
	})
	defer bridgeA.Close()

	// bridgeB is provider with AllowedWorkersRaw + SetCompute.
	bridgeB := StartWithClientOptions(ctx, clientB, nil, "", nil, FederationOptions{
		SelfNumber:        numB,
		DaemonIdentity:    &idB,
		AllowedWorkersRaw: numA + "=" + pubA.ID(),
		HeartbeatInterval: 30 * time.Second,
		RedialBaseDelay:   20 * time.Millisecond,
		RedialMaxDelay:    80 * time.Millisecond,
	})
	defer bridgeB.Close()

	var cpuB atomic.Int64
	cpuB.Store(5000)
	must(t, bridgeB.SetCompute(numA, func() compute.Quote {
		return compute.Quote{
			Provider:   "elora",
			FreeCPU:    cpuB.Load(),
			FreeMemory: 16384,
			Expires:    time.Now().UTC().Add(2 * time.Minute),
			Isolation:  compute.Isolated,
		}
	}, func(_ context.Context, _, _ string, p []byte) ([]byte, error) {
		return append([]byte("elora:"), p...), nil
	}))

	switchCtx, stopSwitch := context.WithCancel(ctx)
	defer stopSwitch()
	startComputeSwitch(switchCtx, numA, numB, srvA, srvB)

	bridgeA.Federation.TriggerRedialAll()
	waitForComputeCondition(t, 3*time.Second, "client-only initial link and quote", func() bool {
		q, ok := bridgeA.ComputeQuote(numB)
		return ok && q.FreeCPU == 5000
	})
	_, oldCallA, err := bridgeA.ComputeCall(numB)
	must(t, err)
	_, oldCallB, err := bridgeB.ComputeCall(numA)
	must(t, err)

	// Briefly mark offline so we can verify client-only bridgeA retains CircuitReconnecting (not deleted!).
	cpuB.Store(8500)
	srvA.mu.Lock()
	srvA.online[numB] = false
	srvA.mu.Unlock()
	srvB.mu.Lock()
	srvB.online[numA] = false
	srvB.mu.Unlock()

	srvA.emitEvent(Event{Type: "hangup", Call: oldCallA, From: numB})
	srvB.emitEvent(Event{Type: "hangup", Call: oldCallB, From: numA})

	waitForComputeCondition(t, 2*time.Second, "client-only bridgeA retained in CircuitReconnecting", func() bool {
		sa, okA := bridgeA.Federation.CircuitInfo(numB)
		return okA && sa.State == CircuitReconnecting
	})
	_, ok := bridgeA.ComputeQuote(numB)
	check(t, !ok, "client-only quote must be excluded while offline")

	// Bring peers online; client-only bridgeA must redial (even without SetCompute), refresh quote, and complete RPC.
	srvA.mu.Lock()
	srvA.online[numB] = true
	srvA.mu.Unlock()
	srvB.mu.Lock()
	srvB.online[numA] = true
	srvB.mu.Unlock()

	waitForComputeCondition(t, 4*time.Second, "client-only bridgeA reconnected with refreshed quote", func() bool {
		_, curA, errA := bridgeA.ComputeCall(numB)
		if errA != nil || curA == oldCallA {
			return false
		}
		q, ok := bridgeA.ComputeQuote(numB)
		return ok && q.FreeCPU == 8500 && bridgeA.Federation.fariActive(numB, curA) && bridgeB.Federation.fariActive(numA, curA)
	})
	resp, err := bridgeA.ComputeRPC(ctx, numB, []byte("client-only-after-drop"))
	must(t, err)
	check(t, string(resp) == "elora:client-only-after-drop", "unexpected resp: %q", string(resp))
}

func TestComputeOps_WorkReportStaleComputeQuoteRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	selfNum := testPeerNum("wrc", "s")
	peerNum := testPeerNum("wrc", "p")
	selfID, _ := mustID(t)
	_, peerPub := mustID(t)

	client, _ := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	mustReg(t, client, 32)
	bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
	})
	defer bridge.Close()

	baseNow := time.Date(2026, 12, 14, 16, 0, 0, 0, time.UTC)
	var curNow atomic.Value
	curNow.Store(baseNow)
	st := bridge.Federation.getOrCreateComputeState()
	st.mu.Lock()
	st.nowFn = func() time.Time { return curNow.Load().(time.Time) }
	st.mu.Unlock()

	callID := testComputeCallID(0xa01)
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, callID, peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		UpdatedAt: baseNow,
	})
	bridge.Federation.mu.Lock()
	if bridge.Federation.authorizedStreams[peerNum] == nil {
		bridge.Federation.authorizedStreams[peerNum] = make(map[streamKey]struct{})
	}
	bridge.Federation.authorizedStreams[peerNum][streamKey{SwarmID: "swm-wr", MemberName: "worker-1"}] = struct{}{}
	bridge.Federation.mu.Unlock()

	futureQuote := compute.Quote{
		Provider:   "elora",
		FreeCPU:    4000,
		FreeMemory: 8192,
		Expires:    baseNow.Add(10 * time.Minute),
		Isolation:  compute.Isolated,
	}

	capSeen := make(chan HostCapacity, 4)
	bridge.Federation.SetInboundHooks(FederationHooks{
		OnHostCapacity: func(_ context.Context, _ string, capInfo HostCapacity) {
			capSeen <- capInfo
		},
	})

	// 1. Stale OpWorkReport.Capacity (>90s old) with future expiry must never populate ComputeQuote.
	staleWR, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpWorkReport,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-wr-stale",
		SwarmID:      "swm-wr",
		MemberName:   "worker-1",
		TaskName:     "t1",
		Capacity: &HostCapacity{
			FreeSlots:    7,
			UpdatedAt:    baseNow.Add(-(defaultComputeQuoteMaxAge + time.Second)),
			ComputeQuote: &futureQuote,
		},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(staleWR)})
	_, ok := bridge.ComputeQuote(peerNum)
	check(t, !ok, "stale ComputeQuote in OpWorkReport.Capacity must be rejected")

	// 2. Even a fresh OpWorkReport.Capacity never injects ComputeQuote, while keeping
	//    ordinary non-compute stats (FreeSlots) compatible.
	freshWR, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpWorkReport,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-wr-fresh",
		SwarmID:      "swm-wr",
		MemberName:   "worker-1",
		TaskName:     "t2",
		Capacity: &HostCapacity{
			FreeSlots:    9,
			UpdatedAt:    baseNow.Add(time.Second),
			ComputeQuote: &futureQuote,
		},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(freshWR)})
	select {
	case gotCap := <-capSeen:
		check(t, gotCap.ComputeQuote == nil && gotCap.FreeSlots == 9, "WorkReport must strip ComputeQuote while preserving non-compute stats, got %+v", gotCap)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for fresh OpWorkReport capacity processing")
	}
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "OpWorkReport must never populate ComputeQuote")

	// 3. A plaintext WorkReport must not enter the transfer queue during
	// negotiation. A previously admitted work report awaiting artifact
	// delivery must still be unable to supply a compute quote on replay.
	hsCall := testComputeCallID(0xa02)
	bridge.Federation.mu.Lock()
	bridge.Federation.circuits[peerNum] = &hostCircuit{
		peerNumber:    peerNum,
		callID:        hsCall,
		state:         CircuitHandshaking,
		answered:      true,
		protoVersion:  ComlinkProtoV2,
		helloVerified: false,
		peerPubID:     peerPub.ID(),
	}
	bridge.Federation.callToPeer[hsCall] = peerNum
	bridge.Federation.mu.Unlock()

	queuedWR, err := json.Marshal(remoteOpMessage{
		NectereOp:          OpWorkReport,
		ProtoVersion:       ComlinkProtoV2,
		MsgID:              "m-wr-queued",
		SwarmID:            "swm-wr",
		MemberName:         "worker-1",
		TaskName:           "t3",
		ArtifactTransferID: "xfer-handshaking-1",
		Capacity: &HostCapacity{
			FreeSlots:    11,
			UpdatedAt:    baseNow.Add(2 * time.Second),
			ComputeQuote: &futureQuote,
		},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: hsCall, From: peerNum, Text: string(queuedWR)})

	artKey := scopedTransferKey(peerNum, "xfer-handshaking-1")
	bridge.Federation.mu.Lock()
	pending := len(bridge.Federation.pendingXferOps[artKey])
	bridge.Federation.mu.Unlock()
	check(t, pending == 0, "unverified report queued during negotiation")

	// Exercise the race independently of the transport gate. The report
	// passed the gate before the circuit transitioned to handshaking.
	var admitted remoteOpMessage
	must(t, json.Unmarshal(queuedWR, &admitted))
	bridge.Federation.handleWorkReport(ctx, peerNum, hsCall, admitted)

	// Now verify the circuit and replay the queued transfer op as transfer completion does.
	bridge.Federation.mu.Lock()
	bridge.Federation.circuits[peerNum].state = CircuitOnline
	bridge.Federation.circuits[peerNum].helloVerified = true
	bridge.Federation.completedXfers[artKey] = &completedTransferEntry{data: []byte("report-body"), receivedAt: time.Now()}
	queued := bridge.Federation.pendingXferOps[artKey]
	delete(bridge.Federation.pendingXferOps, artKey)
	bridge.Federation.mu.Unlock()
	check(t, len(queued) == 1, "expected 1 queued pendingXferOp, got %d", len(queued))
	bridge.Federation.handleWorkReport(ctx, queued[0].peerNumber, queued[0].callID, queued[0].op)
	select {
	case gotCap := <-capSeen:
		check(t, gotCap.ComputeQuote == nil && gotCap.FreeSlots == 11, "replayed WorkReport must strip ComputeQuote, got %+v", gotCap)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for replayed WorkReport capacity")
	}
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "replayed handshaking WorkReport must NEVER populate ComputeQuote")

	// 4. Delayed same-call WorkReport must preserve an existing newer authenticated ComputeQuote
	//    and never overwrite newer capacity or extend quote staleness.
	authCapRaw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostCapacity,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-auth-cap",
		Capacity: &HostCapacity{
			FreeSlots:    12,
			UpdatedAt:    baseNow.Add(5 * time.Second),
			ComputeQuote: &futureQuote,
		},
	})
	must(t, err)
	curNow.Store(baseNow.Add(5 * time.Second))
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: hsCall, From: peerNum, Text: string(authCapRaw)})
	select {
	case <-capSeen:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for auth OpHostCapacity")
	}
	gotQ, ok := bridge.ComputeQuote(peerNum)
	check(t, ok && gotQ.FreeCPU == 4000, "expected authenticated quote, got ok=%v %+v", ok, gotQ)

	// Send an older same-call WorkReport (UpdatedAt = baseNow+1s < baseNow+5s).
	delayedWR, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpWorkReport,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-wr-delayed-same-call",
		SwarmID:      "swm-wr",
		MemberName:   "worker-1",
		TaskName:     "t4",
		Capacity: &HostCapacity{
			FreeSlots: 1,
			UpdatedAt: baseNow.Add(1 * time.Second),
		},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: hsCall, From: peerNum, Text: string(delayedWR)})
	time.Sleep(40 * time.Millisecond)
	gotQ2, ok := bridge.ComputeQuote(peerNum)
	check(t, ok && gotQ2.FreeCPU == 4000, "delayed same-call WorkReport must preserve existing authenticated ComputeQuote")
	snap, _ := bridge.Federation.CircuitInfo(peerNum)
	check(t, snap.Capacity.FreeSlots == 12, "delayed same-call WorkReport must not overwrite newer capacity FreeSlots=12 with 1, got %d", snap.Capacity.FreeSlots)
}

type mockComputeWRSwarmAPI struct{}

func (mockComputeWRSwarmAPI) SubmitRemoteWorkReport(string, string, string, string, string, string, nex.WorkOutcome, *nex.ExecutionAttestation) (*swarm.TaskRecord, error) {
	return &swarm.TaskRecord{}, nil
}

func (mockComputeWRSwarmAPI) SubmitRemoteWitnessReview(string, string, string, bool, string, *nex.ExecutionAttestation) (*swarm.TaskRecord, error) {
	return &swarm.TaskRecord{}, nil
}

func (mockComputeWRSwarmAPI) AuthorizeRemoteWorkReportCodeSync(_, _, taskName string, wireGen uint64) (string, uint64, error) {
	return taskName, wireGen, nil
}

func TestComputeOps_DelayedWorkReportCannotPopulateReplacedOrHandshakingCircuit(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// selfNum > peerNum so inbound ring from peerNum replaces circuit cleanly.
	selfNum := testPeerNum("dwr", "z")
	peerNum := testPeerNum("dwr", "a")
	selfID, _ := mustID(t)
	peerID, peerPub := mustID(t)

	client, srv := startFakeHandsetWithOpts(t, selfNum, []Contact{{Name: "elora", Number: peerNum, CommunicationApproved: true}}, ClientOptions{})
	mustReg(t, client, 32)

	fed := NewFederationBridgeWithOptions(client, mockComputeWRSwarmAPI{}, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
	})
	defer fed.Close()
	fed.EnableAsyncInbound()

	bridge := &Bridge{Client: client, Federation: fed}
	fed.mu.Lock()
	fed.authorizedStreams[peerNum] = map[streamKey]struct{}{
		{SwarmID: "swm-dwr", MemberName: "worker-1"}: {},
	}
	fed.mu.Unlock()

	t.Run("delayed_report_from_replaced_call_blocked", func(t *testing.T) {
		oldCall := testComputeCallID(0xb01)
		newCall := testComputeCallID(0xb02)
		seedVerifiedComputeCircuit(fed, peerNum, oldCall, peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
			UpdatedAt: time.Now().UTC(),
		})

		enteredCS := make(chan struct{}, 1)
		releaseCS := make(chan struct{})
		finishedCS := make(chan struct{}, 1)
		var onCapCalls atomic.Int32
		fed.SetInboundHooks(FederationHooks{
			OnWorkReportCodeSync: func(context.Context, InboundMessageContext, string, string, string, int, *CodeSyncSpec) error {
				enteredCS <- struct{}{}
				<-releaseCS
				finishedCS <- struct{}{}
				return nil
			},
			OnHostCapacity: func(context.Context, string, HostCapacity) {
				onCapCalls.Add(1)
			},
		})

		oldQuote := compute.Quote{
			Provider:   "old-call-quote",
			FreeCPU:    4000,
			FreeMemory: 8192,
			Expires:    time.Now().UTC().Add(5 * time.Minute),
			Isolation:  compute.Isolated,
		}
		wrRaw, err := json.Marshal(remoteOpMessage{
			NectereOp:    OpWorkReport,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        "m-dwr-1",
			SwarmID:      "swm-dwr",
			MemberName:   "worker-1",
			TaskName:     "t-delay",
			Generation:   1,
			Content:      "done",
			Outcome:      nex.WorkCompleted,
			CodeSync:     &CodeSyncSpec{Mode: CodeSyncModeGitRef, CommitSHA: strings.Repeat("a", 40), RefName: "refs/nectere/swm-dwr/t-delay/g1/out"},
			Capacity: &HostCapacity{
				UpdatedAt:    time.Now().UTC(),
				ComputeQuote: &oldQuote,
			},
		})
		must(t, err)
		fed.HandleEvent(ctx, Event{Type: "say", Call: oldCall, From: peerNum, Text: string(wrRaw)})

		select {
		case <-enteredCS:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for async WorkReport to enter OnWorkReportCodeSync")
		}

		// Replace oldCall with newCall and complete verified handshake on newCall with Capacity=nil.
		fed.HandleEvent(ctx, Event{Type: "ring", Call: newCall, From: peerNum})
		ringHello := waitForSayOp(t, srv, newCall, OpHostHello, 2*time.Second)
		completeHello := buildPeerSignedHello(t, peerID, peerNum, selfNum, strings.Repeat("f", 32), ringHello.HelloNonce, nil)
		fed.HandleEvent(ctx, Event{Type: "say", Call: newCall, From: peerNum, Text: string(completeHello)})
		snap, ok := fed.CircuitInfo(peerNum)
		check(t, ok && snap.CallID == newCall && snap.State == CircuitOnline && snap.HelloVerified, "expected newCall verified online, got %+v", snap)

		// Now release the delayed WorkReport from oldCall.
		close(releaseCS)
		select {
		case <-finishedCS:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for delayed WorkReport to finish")
		}
		time.Sleep(40 * time.Millisecond)

		_, hasQuote := bridge.ComputeQuote(peerNum)
		check(t, !hasQuote, "delayed WorkReport from replaced call must NOT populate new call's ComputeQuote")
		check(t, onCapCalls.Load() == 0, "delayed WorkReport from replaced call must NOT invoke OnHostCapacity, got %d", onCapCalls.Load())
	})

	t.Run("handshaking_report_cannot_become_eligible_after_verify", func(t *testing.T) {
		hsCall := testComputeCallID(0xb03)
		fed.HandleEvent(ctx, Event{Type: "ring", Call: hsCall, From: peerNum})
		ringHello := waitForSayOp(t, srv, hsCall, OpHostHello, 2*time.Second)

		enteredCS := make(chan struct{}, 1)
		releaseCS := make(chan struct{})
		finishedCS := make(chan struct{}, 1)
		var sawQuoteInCap atomic.Bool
		fed.SetInboundHooks(FederationHooks{
			OnWorkReportCodeSync: func(context.Context, InboundMessageContext, string, string, string, int, *CodeSyncSpec) error {
				enteredCS <- struct{}{}
				<-releaseCS
				finishedCS <- struct{}{}
				return nil
			},
			OnHostCapacity: func(_ context.Context, _ string, capInfo HostCapacity) {
				if capInfo.ComputeQuote != nil {
					sawQuoteInCap.Store(true)
				}
			},
		})

		hsQuote := compute.Quote{
			Provider:   "handshaking-quote",
			FreeCPU:    2000,
			FreeMemory: 4096,
			Expires:    time.Now().UTC().Add(5 * time.Minute),
			Isolation:  compute.Isolated,
		}
		report := remoteOpMessage{
			NectereOp:    OpWorkReport,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        "m-dwr-hs",
			SwarmID:      "swm-dwr",
			MemberName:   "worker-1",
			TaskName:     "t-hs",
			Generation:   1,
			Content:      "done",
			Outcome:      nex.WorkCompleted,
			CodeSync:     &CodeSyncSpec{Mode: CodeSyncModeGitRef, CommitSHA: strings.Repeat("b", 40), RefName: "refs/nectere/swm-dwr/t-hs/g1/out"},
			Capacity: &HostCapacity{
				UpdatedAt:    time.Now().UTC(),
				ComputeQuote: &hsQuote,
			},
		}
		// The negotiating circuit must reject a plaintext report outright.
		event := Event{Type: "say", Call: hsCall, From: peerNum, Text: mustMarshalOp(report)}
		if _, accepted := fed.decodeOperation(peerNum, &event); accepted {
			t.Fatal("plaintext work report accepted during Fari negotiation")
		}
		// Separately exercise already queued work at the handler, just as
		// transfer completion does. Its quote must remain ineligible even
		// when verification finishes while code sync is still in progress.
		fed.handleWorkReport(ctx, peerNum, hsCall, report)

		select {
		case <-enteredCS:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for handshaking WorkReport to enter OnWorkReportCodeSync")
		}

		// Complete verified handshake BEFORE the async WorkReport finishes.
		completeHello := buildPeerSignedHello(t, peerID, peerNum, selfNum, coordinationChallenge(), ringHello.HelloNonce, nil)
		fed.HandleEvent(ctx, Event{Type: "say", Call: hsCall, From: peerNum, Text: string(completeHello)})
		snap, ok := fed.CircuitInfo(peerNum)
		check(t, ok && snap.CallID == hsCall && snap.State == CircuitOnline && snap.HelloVerified, "expected hsCall verified online")

		close(releaseCS)
		select {
		case <-finishedCS:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for handshaking WorkReport to finish")
		}
		time.Sleep(40 * time.Millisecond)

		_, hasQuote := bridge.ComputeQuote(peerNum)
		check(t, !hasQuote, "WorkReport received during handshaking must NOT become eligible for ComputeQuote after verification")
		check(t, !sawQuoteInCap.Load(), "OnHostCapacity must not receive ComputeQuote from handshaking WorkReport")
	})
}

func drainSayOps(srv *fakeHandsetServer) []remoteOpMessage {
	var out []remoteOpMessage
	for {
		select {
		case rec := <-srv.sayCh:
			var op remoteOpMessage
			if json.Unmarshal([]byte(rec.Text), &op) == nil {
				out = append(out, op)
			}
		default:
			return out
		}
	}
}

func TestComputeOps_RevocationAndReplacementDuringQuotePublication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// selfNum > peerNum so inbound ring replaces call without glare.
	t.Setenv(EnvComlinkDualLane, "false")
	selfNum := testPeerNum("rev", "z")
	peerNum := testPeerNum("rev", "a")
	selfID, _ := mustID(t)
	_, peerPub := mustID(t)
	_, otherPub := mustID(t)

	client, srv := startFakeHandsetWithOpts(t, selfNum, []Contact{{Name: "elora", Number: peerNum, CommunicationApproved: true}}, ClientOptions{})
	mustReg(t, client, 32)

	bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridge.Close()

	call1 := testComputeCallID(0xc01)
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, call1, peerPub.ID(), ComlinkProtoV2, false, HostCapacity{UpdatedAt: time.Now().UTC()})

	var quoteCalls atomic.Int32
	baseQuote := func() compute.Quote {
		quoteCalls.Add(1)
		return compute.Quote{
			Provider:   "mac",
			FreeCPU:    2000,
			FreeMemory: 8192,
			Expires:    time.Now().UTC().Add(5 * time.Minute),
			Isolation:  compute.Cooperative,
		}
	}
	must(t, bridge.SetCompute(peerNum, baseQuote, nil))
	// Wait briefly for initial async OpHostCapacity and drain.
	waitForSayOp(t, srv, call1, OpHostCapacity, 2*time.Second)
	_ = drainSayOps(srv)
	quoteCalls.Store(0)

	// 1. Revoke allowed worker on existing online circuit: SendHeartbeats, heartbeat ACK,
	//    and SetCompute must NOT invoke quote callback or emit ComputeQuote.
	must(t, bridge.Federation.SetAllowedWorkers(""))
	bridge.Federation.SendHeartbeats(ctx)
	hbReq, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-rev-hb",
		SentAtUnixMs: time.Now().UnixMilli(),
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: call1, From: peerNum, Text: string(hbReq)})
	must(t, bridge.SetCompute(peerNum, baseQuote, nil))
	time.Sleep(50 * time.Millisecond)

	check(t, quoteCalls.Load() == 0, "revoked peer must NOT invoke quote callback, got %d", quoteCalls.Load())
	for _, op := range drainSayOps(srv) {
		check(t, op.Capacity == nil || op.Capacity.ComputeQuote == nil, "revoked peer must NOT receive ComputeQuote in %s", op.NectereOp)
	}

	// 2. Pin change on existing online circuit: must NOT invoke quote callback or emit ComputeQuote.
	must(t, bridge.Federation.SetAllowedWorkers(peerNum+"="+otherPub.ID()))
	bridge.Federation.SendHeartbeats(ctx)
	hbReq2, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-pin-hb",
		SentAtUnixMs: time.Now().UnixMilli(),
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: call1, From: peerNum, Text: string(hbReq2)})
	must(t, bridge.SetCompute(peerNum, baseQuote, nil))
	time.Sleep(50 * time.Millisecond)

	check(t, quoteCalls.Load() == 0, "pin-mismatched peer must NOT invoke quote callback, got %d", quoteCalls.Load())
	for _, op := range drainSayOps(srv) {
		check(t, op.Capacity == nil || op.Capacity.ComputeQuote == nil, "pin-mismatched peer must NOT receive ComputeQuote in %s", op.NectereOp)
	}

	// 3. Revocation DURING quote callback in publishComputeCapacityAsync & SendHeartbeats:
	//    quote must NOT be published after revocation occurs mid-callback.
	must(t, bridge.Federation.SetAllowedWorkers(peerNum+"="+peerPub.ID()))
	inQuote := make(chan struct{}, 4)
	releaseQuote := make(chan struct{})
	blockingQuote := func() compute.Quote {
		select {
		case inQuote <- struct{}{}:
		default:
		}
		<-releaseQuote
		return compute.Quote{
			Provider:   "mac-mid-revoke",
			FreeCPU:    3000,
			FreeMemory: 8192,
			Expires:    time.Now().UTC().Add(5 * time.Minute),
			Isolation:  compute.Cooperative,
		}
	}
	must(t, bridge.SetCompute(peerNum, blockingQuote, nil))
	select {
	case <-inQuote:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async publishComputeCapacityAsync to enter quote callback")
	}
	// Revoke peer while quote callback is blocked!
	must(t, bridge.Federation.SetAllowedWorkers(""))
	close(releaseQuote)
	time.Sleep(60 * time.Millisecond)
	for _, op := range drainSayOps(srv) {
		check(t, op.Capacity == nil || op.Capacity.ComputeQuote == nil, "mid-callback revocation must prevent ComputeQuote publication in %s", op.NectereOp)
	}

	// 4. Call replacement DURING quote callback in SendHeartbeats:
	//    replaced call1 must NOT receive a ComputeQuote frame.
	must(t, bridge.Federation.SetAllowedWorkers(peerNum+"="+peerPub.ID()))
	inHBQuote := make(chan struct{}, 4)
	releaseHBQuote := make(chan struct{})
	hbQuote := func() compute.Quote {
		select {
		case inHBQuote <- struct{}{}:
		default:
		}
		<-releaseHBQuote
		return compute.Quote{
			Provider:   "mac-mid-replace",
			FreeCPU:    3000,
			FreeMemory: 8192,
			Expires:    time.Now().UTC().Add(5 * time.Minute),
			Isolation:  compute.Cooperative,
		}
	}
	// Install directly without triggering SetCompute's async publish blocking on releaseHBQuote first.
	st := bridge.Federation.getOrCreateComputeState()
	st.mu.Lock()
	st.peers[peerNum] = computePeerBinding{quote: hbQuote}
	st.mu.Unlock()

	hbDone := make(chan struct{})
	go func() {
		bridge.Federation.SendHeartbeats(ctx)
		close(hbDone)
	}()
	select {
	case <-inHBQuote:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SendHeartbeats to enter quote callback")
	}
	call2 := testComputeCallID(0xc02)
	bridge.Federation.HandleEvent(ctx, Event{Type: "ring", Call: call2, From: peerNum})
	close(releaseHBQuote)
	select {
	case <-hbDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SendHeartbeats to finish")
	}
	for _, op := range drainSayOps(srv) {
		check(t, op.Capacity == nil || op.Capacity.ComputeQuote == nil, "mid-callback call replacement must prevent ComputeQuote publication in %s", op.NectereOp)
	}
}

func TestComputeOps_ReplacementDuringRegistrationAndDelayedHandsetSay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// selfNum > peerNum so inbound ring replaces call cleanly.
	t.Setenv(EnvComlinkDualLane, "false")
	selfNum := testPeerNum("reg", "z")
	peerNum := testPeerNum("reg", "a")
	selfID, _ := mustID(t)
	_, peerPub := mustID(t)

	t.Run("replacement_during_registration_cancels_before_say", func(t *testing.T) {
		client, srv := startFakeHandsetWithOpts(t, selfNum, []Contact{{Name: "elora", Number: peerNum, CommunicationApproved: true}}, ClientOptions{})
		mustReg(t, client, 32)

		bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
			SelfNumber:        selfNum,
			DaemonIdentity:    &selfID,
			AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
			HeartbeatInterval: 30 * time.Second,
		})
		defer bridge.Close()

		oldCall := testComputeCallID(0xd01)
		newCall := testComputeCallID(0xd02)
		seedVerifiedComputeCircuit(bridge.Federation, peerNum, oldCall, peerPub.ID(), ComlinkProtoV2, false, HostCapacity{UpdatedAt: time.Now().UTC()})

		// Inject call replacement right between atomic registration and SayFrame.
		st := bridge.Federation.getOrCreateComputeState()
		st.mu.Lock()
		st.beforeSendHook = func(p, cid string) {
			bridge.Federation.HandleEvent(ctx, Event{Type: "ring", Call: newCall, From: p})
		}
		st.mu.Unlock()

		start := time.Now()
		longCtx, longCancel := context.WithTimeout(ctx, 5*time.Second)
		defer longCancel()
		_, err := bridge.ComputeRPC(longCtx, peerNum, []byte("never-send-on-old-call"))
		check(t, errors.Is(err, ErrComputeCircuitClosed), "expected ErrComputeCircuitClosed on replacement during registration, got %v", err)
		check(t, time.Since(start) < time.Second, "replacement during registration took too long: %s", time.Since(start))

		// Confirm zero OpComputeReq frames were emitted on oldCall.
		for _, op := range drainSayOps(srv) {
			check(t, op.NectereOp != OpComputeReq, "ComputeRPC must not send OpComputeReq on replaced call")
		}
	})

	t.Run("closure_cancels_delayed_handset_say_reply", func(t *testing.T) {
		c2sR, c2sW := io.Pipe()
		s2cR, s2cW := io.Pipe()
		sayEntered := make(chan string, 1)
		releaseSay := make(chan struct{})
		var writeMu sync.Mutex
		writeJSON := func(v any) {
			writeMu.Lock()
			defer writeMu.Unlock()
			_ = json.NewEncoder(s2cW).Encode(v)
		}

		go func() {
			defer s2cW.Close()
			sc := bufio.NewScanner(c2sR)
			sc.Buffer(make([]byte, 64*1024), 1024*1024)
			for sc.Scan() {
				var req struct {
					ID     *int64 `json:"id"`
					Method string `json:"method"`
					Params struct {
						Name      string         `json:"name"`
						Arguments map[string]any `json:"arguments"`
					} `json:"params"`
				}
				if json.Unmarshal(sc.Bytes(), &req) != nil || req.ID == nil {
					continue
				}
				id := *req.ID
				switch req.Method {
				case "initialize":
					writeJSON(map[string]any{
						"jsonrpc": "2.0", "id": id,
						"result": map[string]any{
							"protocolVersion": "2025-06-18",
							"capabilities":    map[string]any{"experimental": map[string]any{EventCapability: map[string]int{"version": EventVersion}}},
						},
					})
				case "tools/call":
					switch req.Params.Name {
					case "register":
						writeJSON(map[string]any{
							"jsonrpc": "2.0", "id": id,
							"result": map[string]any{"structuredContent": map[string]any{"number": selfNum, "max_calls": 32}},
						})
					case "say":
						cid, _ := req.Params.Arguments["call"].(string)
						go func(rid int64, call string) {
							select {
							case sayEntered <- call:
							default:
							}
							<-releaseSay
							writeJSON(map[string]any{
								"jsonrpc": "2.0", "id": rid,
								"result": map[string]any{"structuredContent": map[string]any{"sent": true}},
							})
						}(id, cid)
					default:
						writeJSON(map[string]any{
							"jsonrpc": "2.0", "id": id,
							"result": map[string]any{"structuredContent": map[string]any{"ok": true}},
						})
					}
				}
			}
		}()

		client, err := ConnectPipes(ctx, s2cR, c2sW, ClientOptions{})
		must(t, err)
		t.Cleanup(func() {
			close(releaseSay)
			client.Close()
			_ = c2sR.Close()
		})
		mustReg(t, client, 32)

		bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
			SelfNumber:        selfNum,
			DaemonIdentity:    &selfID,
			AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
			HeartbeatInterval: 30 * time.Second,
		})
		defer bridge.Close()

		oldCall := testComputeCallID(0xd03)
		seedVerifiedComputeCircuit(bridge.Federation, peerNum, oldCall, peerPub.ID(), ComlinkProtoV2, false, HostCapacity{UpdatedAt: time.Now().UTC()})

		rpcDone := make(chan error, 1)
		go func() {
			longCtx, longCancel := context.WithTimeout(ctx, 5*time.Second)
			defer longCancel()
			_, rpcErr := bridge.ComputeRPC(longCtx, peerNum, []byte("blocked-in-say"))
			rpcDone <- rpcErr
		}()

		// Wait until ComputeRPC is actively blocked inside client.SayFrame awaiting handset reply.
		select {
		case gotCall := <-sayEntered:
			check(t, gotCall == oldCall, "expected say on oldCall, got %q", gotCall)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for ComputeRPC to enter delayed SayFrame")
		}

		// Close circuit while handset reply is still blocked; sendCtx must cancel immediately.
		dropStart := time.Now()
		bridge.Federation.HandleEvent(ctx, Event{Type: "hangup", Call: oldCall, From: peerNum})

		select {
		case rpcErr := <-rpcDone:
			check(t, errors.Is(rpcErr, ErrComputeCircuitClosed), "expected ErrComputeCircuitClosed while SayFrame awaited handset reply, got %v", rpcErr)
			check(t, time.Since(dropStart) < time.Second, "delayed SayFrame cancel took too long: %s", time.Since(dropStart))
		case <-time.After(2 * time.Second):
			t.Fatal("ComputeRPC hung waiting for delayed handset reply despite circuit closure")
		}
	})
}

func TestComputeOps_QuoteWithdrawalCannotBeReversed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	numA := testPeerNum("wdr", "a")
	numB := testPeerNum("wdr", "b")
	idA, pubA := mustID(t)
	idB, pubB := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, numA, []Contact{{Name: "elora", Number: numB, CommunicationApproved: true}}, ClientOptions{})
	clientB, srvB := startFakeHandsetWithOpts(t, numB, []Contact{{Name: "mac", Number: numA, CommunicationApproved: true}}, ClientOptions{})
	mustReg(t, clientA, 32)
	mustReg(t, clientB, 32)

	bridgeA := StartWithClientOptions(ctx, clientA, nil, "", nil, FederationOptions{
		SelfNumber:        numA,
		DaemonIdentity:    &idA,
		AllowedWorkersRaw: numB + "=" + pubB.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridgeA.Close()

	bridgeB := StartWithClientOptions(ctx, clientB, nil, "", nil, FederationOptions{
		SelfNumber:        numB,
		DaemonIdentity:    &idB,
		AllowedWorkersRaw: numA + "=" + pubA.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridgeB.Close()

	callA := testComputeCallID(0xe01)
	callB := testComputeCallID(0xe02)
	seedVerifiedComputeCircuit(bridgeA.Federation, numB, callA, pubB.ID(), ComlinkProtoV2, false, HostCapacity{UpdatedAt: time.Now().UTC()})
	seedVerifiedComputeCircuit(bridgeB.Federation, numA, callB, pubA.ID(), ComlinkProtoV2, true, HostCapacity{UpdatedAt: time.Now().UTC()})

	// 1. Blocked old quote callback must NOT publish after SetCompute(peer, nil, nil) withdraws capacity.
	inBlockedQuote := make(chan struct{}, 2)
	releaseBlockedQuote := make(chan struct{})
	must(t, bridgeB.SetCompute(numA, func() compute.Quote {
		select {
		case inBlockedQuote <- struct{}{}:
		default:
		}
		<-releaseBlockedQuote
		return compute.Quote{
			Provider:   "stale-after-withdraw",
			FreeCPU:    4000,
			FreeMemory: 8192,
			Expires:    time.Now().UTC().Add(5 * time.Minute),
			Isolation:  compute.Isolated,
		}
	}, nil))
	select {
	case <-inBlockedQuote:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for blocked quote callback")
	}

	// Withdraw compute binding while old quote callback is still blocked.
	must(t, bridgeB.SetCompute(numA, nil, nil))
	withdrawOp := waitForSayOp(t, srvB, callB, OpHostCapacity, 2*time.Second)
	check(t, withdrawOp.Capacity != nil && withdrawOp.Capacity.ComputeQuote == nil, "withdrawal must emit nil ComputeQuote")

	// Unblock old quote callback: it must observe superseded bindingGen and emit NOTHING.
	close(releaseBlockedQuote)
	time.Sleep(60 * time.Millisecond)
	for _, op := range drainSayOps(srvB) {
		check(t, op.Capacity == nil || op.Capacity.ComputeQuote == nil, "blocked old callback must NOT reverse quote withdrawal with %+v", op.Capacity)
	}

	// 2. Post-callback clock expiry check: a quote expiring while callback was blocked must not publish.
	baseNow := time.Date(2026, 12, 14, 18, 0, 0, 0, time.UTC)
	var curNowB atomic.Value
	curNowB.Store(baseNow)
	stB := bridgeB.Federation.getOrCreateComputeState()
	stB.mu.Lock()
	stB.nowFn = func() time.Time { return curNowB.Load().(time.Time) }
	stB.mu.Unlock()

	must(t, bridgeB.SetCompute(numA, func() compute.Quote {
		// Advance clock past quote.Expires before returning.
		curNowB.Store(baseNow.Add(2 * time.Minute))
		return compute.Quote{
			Provider:   "expired-during-callback",
			FreeCPU:    2000,
			FreeMemory: 4096,
			Expires:    baseNow.Add(30 * time.Second),
			Isolation:  compute.Isolated,
		}
	}, nil))
	postOp := waitForSayOp(t, srvB, callB, OpHostCapacity, 2*time.Second)
	check(t, postOp.Capacity != nil && postOp.Capacity.ComputeQuote == nil, "quote expired during callback must not be attached")

	// 3. Receiver rejects superseded older wire samples arriving AFTER withdrawal.
	var curNowA atomic.Value
	curNowA.Store(baseNow)
	stA := bridgeA.Federation.getOrCreateComputeState()
	stA.mu.Lock()
	stA.nowFn = func() time.Time { return curNowA.Load().(time.Time) }
	stA.mu.Unlock()

	t1 := baseNow.Add(-5 * time.Second)
	t2 := baseNow.Add(-2 * time.Second)
	validQuote := compute.Quote{
		Provider:   "elora",
		FreeCPU:    4000,
		FreeMemory: 8192,
		Expires:    baseNow.Add(5 * time.Minute),
		Isolation:  compute.Isolated,
	}
	// Receive quote at T1, then withdrawal at T2 > T1.
	capT1, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostCapacity,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-t1",
		Capacity:     &HostCapacity{UpdatedAt: t1, ComputeQuote: &validQuote},
	})
	must(t, err)
	bridgeA.Federation.HandleEvent(ctx, Event{Type: "say", Call: callA, From: numB, Text: string(capT1)})
	got, ok := bridgeA.ComputeQuote(numB)
	check(t, ok && got.FreeCPU == 4000, "expected T1 quote active")

	capWithdrawT2, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostCapacity,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-t2-withdraw",
		Capacity:     &HostCapacity{UpdatedAt: t2, ComputeQuote: nil},
	})
	must(t, err)
	bridgeA.Federation.HandleEvent(ctx, Event{Type: "say", Call: callA, From: numB, Text: string(capWithdrawT2)})
	_, ok = bridgeA.ComputeQuote(numB)
	check(t, !ok, "expected T2 withdrawal to clear quote")

	// Delayed sample with UpdatedAt=T1 < T2 arriving after withdrawal must be ignored!
	reorderedT1, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-t1-reordered",
		Capacity:     &HostCapacity{UpdatedAt: t1, ComputeQuote: &validQuote},
	})
	must(t, err)
	bridgeA.Federation.HandleEvent(ctx, Event{Type: "say", Call: callA, From: numB, Text: string(reorderedT1)})
	_, ok = bridgeA.ComputeQuote(numB)
	check(t, !ok, "reordered older sample (T1 < T2) must NOT reverse T2 quote withdrawal")
	_ = srvA
}

func TestComputeOps_SwapClientInvalidatesPreviousVerifiedCallAndQuote(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	selfNum := testPeerNum("swp", "a")
	peerNum := testPeerNum("swp", "b")
	selfID, _ := mustID(t)
	_, peerPub := mustID(t)

	client1, _ := startFakeHandsetWithOpts(t, selfNum, []Contact{{Name: "elora", Number: peerNum, CommunicationApproved: true}}, ClientOptions{})
	client2, _ := startFakeHandsetWithOpts(t, selfNum, []Contact{{Name: "elora", Number: peerNum, CommunicationApproved: true}}, ClientOptions{})
	mustReg(t, client1, 32)
	mustReg(t, client2, 32)

	bridge := StartWithClientOptions(ctx, client1, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridge.Close()

	oldCall := testComputeCallID(0xf01)
	q := compute.Quote{
		Provider:   "elora",
		FreeCPU:    4000,
		FreeMemory: 8192,
		Expires:    time.Now().UTC().Add(5 * time.Minute),
		Isolation:  compute.Isolated,
	}
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, oldCall, peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		UpdatedAt:    time.Now().UTC(),
		ComputeQuote: &q,
	})

	cl, cid, err := bridge.ComputeCall(peerNum)
	must(t, err)
	check(t, cl == client1 && cid == oldCall, "baseline ComputeCall got cl=%v cid=%q", cl, cid)
	_, ok := bridge.ComputeQuote(peerNum)
	check(t, ok, "baseline ComputeQuote expected true")

	// Direct SwapClient without MarkAllReconnecting must invalidate client1's call and quote.
	bridge.Federation.SwapClient(client2)

	_, _, err = bridge.ComputeCall(peerNum)
	check(t, errors.Is(err, ErrComputeCircuitClosed), "SwapClient must invalidate old call in ComputeCall, got %v", err)
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "SwapClient must invalidate old ComputeQuote")
	_, err = bridge.ComputeRPC(ctx, peerNum, []byte("after-swap"))
	check(t, errors.Is(err, ErrComputeCircuitClosed), "SwapClient must reject ComputeRPC until new client verifies a call, got %v", err)
}

type blockingWriteCloser struct {
	mu       sync.Mutex
	inner    io.WriteCloser
	block    bool
	blockCh  chan struct{}
	entered  chan struct{}
	recorded bytes.Buffer
}

func (w *blockingWriteCloser) Write(p []byte) (int, error) {
	w.mu.Lock()
	shouldBlock := w.block
	ch := w.blockCh
	ent := w.entered
	w.mu.Unlock()
	if shouldBlock {
		select {
		case ent <- struct{}{}:
		default:
		}
		<-ch
	}
	w.mu.Lock()
	_, _ = w.recorded.Write(p)
	w.mu.Unlock()
	return w.inner.Write(p)
}

func (w *blockingWriteCloser) Close() error {
	w.mu.Lock()
	if w.block && w.blockCh != nil {
		w.block = false
		close(w.blockCh)
	}
	w.mu.Unlock()
	return w.inner.Close()
}

func (w *blockingWriteCloser) setBlocking(b bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if b && !w.block {
		w.block = true
		w.blockCh = make(chan struct{})
	} else if !b && w.block {
		w.block = false
		close(w.blockCh)
	}
}

func (w *blockingWriteCloser) snapshotRecorded() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.recorded.String()
}

func TestComputeOps_BlockedHandsetWriterRespectsDeadlineAndNeverSubmitsAfterReplacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// selfNum > peerNum so inbound ring replaces call cleanly.
	selfNum := testPeerNum("bwr", "z")
	peerNum := testPeerNum("bwr", "a")
	selfID, _ := mustID(t)
	_, peerPub := mustID(t)

	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	bw := &blockingWriteCloser{
		inner:   c2sW,
		entered: make(chan struct{}, 4),
	}
	var writeMu sync.Mutex
	writeJSON := func(v any) {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = json.NewEncoder(s2cW).Encode(v)
	}
	go func() {
		defer s2cW.Close()
		sc := bufio.NewScanner(c2sR)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		for sc.Scan() {
			var req struct {
				ID     *int64 `json:"id"`
				Method string `json:"method"`
				Params struct {
					Name string `json:"name"`
				} `json:"params"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil || req.ID == nil {
				continue
			}
			id := *req.ID
			switch req.Method {
			case "initialize":
				writeJSON(map[string]any{
					"jsonrpc": "2.0", "id": id,
					"result": map[string]any{
						"protocolVersion": "2025-06-18",
						"capabilities":    map[string]any{"experimental": map[string]any{EventCapability: map[string]int{"version": EventVersion}}},
					},
				})
			case "tools/call":
				if req.Params.Name == "register" {
					writeJSON(map[string]any{
						"jsonrpc": "2.0", "id": id,
						"result": map[string]any{"structuredContent": map[string]any{"number": selfNum, "max_calls": 32}},
					})
				} else {
					writeJSON(map[string]any{
						"jsonrpc": "2.0", "id": id,
						"result": map[string]any{"structuredContent": map[string]any{"sent": true, "ok": true}},
					})
				}
			}
		}
	}()

	client, err := ConnectPipes(ctx, s2cR, bw, ClientOptions{})
	must(t, err)
	t.Cleanup(func() {
		bw.setBlocking(false)
		client.Close()
		_ = c2sR.Close()
	})
	mustReg(t, client, 32)

	bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridge.Close()

	oldCall := testComputeCallID(0xf11)
	newCall := testComputeCallID(0xf12)
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, oldCall, peerPub.ID(), ComlinkProtoV2, false, HostCapacity{UpdatedAt: time.Now().UTC()})

	// 1. Stall handset writer: ComputeRPC #1 hits deadline promptly without hanging.
	bw.setBlocking(true)
	t0 := time.Now()
	shortCtx, shortCancel := context.WithTimeout(ctx, 80*time.Millisecond)
	_, err1 := bridge.ComputeRPC(shortCtx, peerNum, []byte("stalled-first-write"))
	shortCancel()
	check(t, errors.Is(err1, context.DeadlineExceeded), "expected DeadlineExceeded on stalled write, got %v", err1)
	check(t, time.Since(t0) < time.Second, "stalled write blocked past deadline: %s", time.Since(t0))

	// Ensure writeLoop is actively blocked inside bw.Write for stalled-first-write.
	select {
	case <-bw.entered:
	case <-time.After(time.Second):
		t.Fatal("expected writeLoop to be blocked in bw.Write")
	}

	// 2. Launch ComputeRPC #2 queued behind the stalled write, then replace circuit before writer unblocks.
	//    ComputeRPC #2 must return ErrComputeCircuitClosed promptly AND NEVER write its payload after unblock.
	rpc2Done := make(chan error, 1)
	go func() {
		longCtx, longCancel := context.WithTimeout(ctx, 5*time.Second)
		defer longCancel()
		_, e := bridge.ComputeRPC(longCtx, peerNum, []byte("QUEUED_MUST_NEVER_BE_WRITTEN"))
		rpc2Done <- e
	}()
	// Wait until ComputeRPC #2 has registered its pending entry and is waiting on writeCh.
	waitForComputeCondition(t, 2*time.Second, "queued ComputeRPC #2 registered", func() bool {
		st := bridge.Federation.loadComputeState()
		if st == nil {
			return false
		}
		st.mu.Lock()
		n := len(st.pending)
		st.mu.Unlock()
		return n > 0
	})
	time.Sleep(20 * time.Millisecond)

	// Replace circuit while writer is still blocked (use HandleEvent in a goroutine since Answer/Hangup also write).
	replaceStart := time.Now()
	// Directly invoke handleCircuitDrop (no blocking write needed) OR hangup to trigger failPendingComputeRPCsLocked immediately.
	bridge.Federation.HandleEvent(ctx, Event{Type: "hangup", Call: oldCall, From: peerNum})

	select {
	case err2 := <-rpc2Done:
		check(t, errors.Is(err2, ErrComputeCircuitClosed), "queued ComputeRPC #2 expected ErrComputeCircuitClosed, got %v", err2)
		check(t, time.Since(replaceStart) < time.Second, "queued ComputeRPC #2 took too long to cancel: %s", time.Since(replaceStart))
	case <-time.After(2 * time.Second):
		t.Fatal("queued ComputeRPC #2 hung waiting on blocked writer")
	}

	// Now unblock the stalled writer and verify ComputeRPC #2's payload was NEVER written!
	bw.setBlocking(false)
	time.Sleep(50 * time.Millisecond)
	recorded := bw.snapshotRecorded()
	// Base64 of "QUEUED_MUST_NEVER_BE_WRITTEN" is "UVVFVUVEX01VU1RfTkVWRVJfQkVfV1JJVFRFTg=="
	check(t, !strings.Contains(recorded, "UVVFVUVEX01VU1RfTkVWRVJfQkVfV1JJVFRFTg=="), "canceled queued ComputeRPC payload must NEVER be written to handset after unblock")
	_ = newCall
}

func TestComputeOps_EndToEndAbsoluteDeadlineRejectedBeforeCallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	numA := testPeerNum("adl", "a")
	numB := testPeerNum("adl", "b")
	idA, pubA := mustID(t)
	idB, pubB := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, numA, []Contact{{Name: "elora", Number: numB, CommunicationApproved: true}}, ClientOptions{})
	clientB, srvB := startFakeHandsetWithOpts(t, numB, []Contact{{Name: "mac", Number: numA, CommunicationApproved: true}}, ClientOptions{})
	mustReg(t, clientA, 32)
	mustReg(t, clientB, 32)

	bridgeA := StartWithClientOptions(ctx, clientA, nil, "", nil, FederationOptions{
		SelfNumber:        numA,
		DaemonIdentity:    &idA,
		AllowedWorkersRaw: numB + "=" + pubB.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridgeA.Close()

	bridgeB := StartWithClientOptions(ctx, clientB, nil, "", nil, FederationOptions{
		SelfNumber:        numB,
		DaemonIdentity:    &idB,
		AllowedWorkersRaw: numA + "=" + pubA.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridgeB.Close()

	callA := testComputeCallID(0xf21)
	callB := testComputeCallID(0xf22)
	seedVerifiedComputeCircuit(bridgeA.Federation, numB, callA, pubB.ID(), ComlinkProtoV2, false, HostCapacity{UpdatedAt: time.Now().UTC()})
	seedVerifiedComputeCircuit(bridgeB.Federation, numA, callB, pubA.ID(), ComlinkProtoV2, true, HostCapacity{UpdatedAt: time.Now().UTC()})

	var handleCalls atomic.Int32
	var seenRem atomic.Int64
	must(t, bridgeB.SetCompute(numA, nil, func(reqCtx context.Context, _, _ string, p []byte) ([]byte, error) {
		handleCalls.Add(1)
		if dl, ok := reqCtx.Deadline(); ok {
			seenRem.Store(int64(time.Until(dl)))
		}
		return p, nil
	}))

	// 1. Verify ComputeRPC serializes DeadlineUnixMs on the wire.
	rpcCtx, rpcCancel := context.WithTimeout(ctx, 150*time.Millisecond)
	_, _ = bridgeA.ComputeRPC(rpcCtx, numB, []byte("check-wire-deadline"))
	rpcCancel()
	wireOp := waitForSayOp(t, srvA, callA, OpComputeReq, 2*time.Second)
	var sentReq computeWireRequest
	must(t, json.Unmarshal(wireOp.Payload, &sentReq))
	check(t, sentReq.DeadlineUnixMs > 0, "expected positive DeadlineUnixMs on wire, got %+v", sentReq)

	// 2. Simulate delayed delivery arriving AFTER caller's absolute deadline (even with huge TimeoutMs):
	//    receiver MUST reject BEFORE invoking handler and reply with DeadlineExceeded.
	expiredPayload, err := json.Marshal(computeWireRequest{
		RequestID:      "req-expired-abs",
		Payload:        []byte("too-late"),
		TimeoutMs:      30000,
		DeadlineUnixMs: time.Now().UTC().Add(-100 * time.Millisecond).UnixMilli(),
	})
	must(t, err)
	err = bridgeB.Federation.HandleComputeOp(ctx, numA, callB, remoteOpMessage{
		NectereOp:    OpComputeReq,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-exp-abs",
		Payload:      expiredPayload,
	})
	check(t, errors.Is(err, context.DeadlineExceeded), "expected DeadlineExceeded for expired absolute deadline, got %v", err)
	check(t, handleCalls.Load() == 0, "expired request must NOT invoke handler, got %d calls", handleCalls.Load())
	errRespOp := waitForSayOp(t, srvB, callB, OpComputeResp, 2*time.Second)
	var wireErrResp computeWireResponse
	must(t, json.Unmarshal(errRespOp.Payload, &wireErrResp))
	check(t, wireErrResp.RequestID == "req-expired-abs" && strings.Contains(wireErrResp.Error, context.DeadlineExceeded.Error()), "expected correlated DeadlineExceeded reply, got %+v", wireErrResp)

	// 3. Enforce min(remaining absolute deadline, relative timeout):
	//    TimeoutMs=30000 but DeadlineUnixMs=now+120ms -> handler ctx gets <= 250ms remaining.
	tightPayload, err := json.Marshal(computeWireRequest{
		RequestID:      "req-tight-abs",
		Payload:        []byte("tight"),
		TimeoutMs:      30000,
		DeadlineUnixMs: time.Now().UTC().Add(120 * time.Millisecond).UnixMilli(),
	})
	must(t, err)
	must(t, bridgeB.Federation.HandleComputeOp(ctx, numA, callB, remoteOpMessage{
		NectereOp:    OpComputeReq,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-tight-abs",
		Payload:      tightPayload,
	}))
	check(t, handleCalls.Load() == 1, "expected 1 handler call for live tight request, got %d", handleCalls.Load())
	rem := time.Duration(seenRem.Load())
	check(t, rem > 0 && rem <= 250*time.Millisecond, "expected handler ctx remaining deadline <= 250ms (min of abs & rel), got %s", rem)
}

func TestComputeOps_OverlappingQuoteCallbacksPreserveNewerSampleWithoutRebinding(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	numA := testPeerNum("ovl", "a")
	numB := testPeerNum("ovl", "b")
	idA, pubA := mustID(t)
	idB, pubB := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, numA, []Contact{{Name: "elora", Number: numB, CommunicationApproved: true}}, ClientOptions{})
	clientB, srvB := startFakeHandsetWithOpts(t, numB, []Contact{{Name: "mac", Number: numA, CommunicationApproved: true}}, ClientOptions{})
	mustReg(t, clientA, 32)
	mustReg(t, clientB, 32)

	bridgeA := StartWithClientOptions(ctx, clientA, nil, "", nil, FederationOptions{
		SelfNumber:        numA,
		DaemonIdentity:    &idA,
		AllowedWorkersRaw: numB + "=" + pubB.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridgeA.Close()

	bridgeB := StartWithClientOptions(ctx, clientB, nil, "", nil, FederationOptions{
		SelfNumber:        numB,
		DaemonIdentity:    &idB,
		AllowedWorkersRaw: numA + "=" + pubA.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridgeB.Close()

	callA := testComputeCallID(0xf31)
	callB := testComputeCallID(0xf32)
	seedVerifiedComputeCircuit(bridgeA.Federation, numB, callA, pubB.ID(), ComlinkProtoV2, false, HostCapacity{UpdatedAt: time.Now().UTC()})
	seedVerifiedComputeCircuit(bridgeB.Federation, numA, callB, pubA.ID(), ComlinkProtoV2, true, HostCapacity{UpdatedAt: time.Now().UTC()})

	relayCtx, stopRelay := context.WithCancel(ctx)
	defer stopRelay()
	startBidirectionalComputeRelay(relayCtx, numA, numB, srvA, srvB, callA, callB)

	// Single unchanged SetCompute binding: first overlapping callback blocks with old FreeCPU=4000,
	// second overlapping callback returns newer FreeCPU=0 immediately without rebinding.
	var callIdx atomic.Int32
	firstEntered := make(chan struct{}, 1)
	releaseFirst := make(chan struct{})

	// Bind directly before first heartbeat so initial SetCompute publish doesn't consume call #1.
	must(t, bridgeB.SetCompute(numA, func() compute.Quote {
		n := callIdx.Add(1)
		if n == 1 {
			// Initial SetCompute publish: quick pass-through.
			return compute.Quote{
				Provider:   "elora",
				FreeCPU:    4000,
				FreeMemory: 8192,
				Expires:    time.Now().UTC().Add(5 * time.Minute),
				Isolation:  compute.Isolated,
			}
		}
		if n == 2 {
			// Older overlapping callback (SendHeartbeats #1): blocks holding stale FreeCPU=4000.
			firstEntered <- struct{}{}
			<-releaseFirst
			return compute.Quote{
				Provider:   "elora",
				FreeCPU:    4000,
				FreeMemory: 8192,
				Expires:    time.Now().UTC().Add(5 * time.Minute),
				Isolation:  compute.Isolated,
			}
		}
		// Newer overlapping callback (SendHeartbeats #2 on SAME binding): returns reduced/zero FreeCPU=0!
		return compute.Quote{
			Provider:   "elora",
			FreeCPU:    0,
			FreeMemory: 0,
			Expires:    time.Now().UTC().Add(5 * time.Minute),
			Isolation:  compute.Isolated,
		}
	}, nil))

	waitForComputeCondition(t, 2*time.Second, "initial quote FreeCPU=4000", func() bool {
		q, ok := bridgeA.ComputeQuote(numB)
		return ok && q.FreeCPU == 4000
	})

	// Launch SendHeartbeats #1 (enters callback #2 and blocks).
	hb1Done := make(chan struct{})
	go func() {
		bridgeB.Federation.SendHeartbeats(ctx)
		close(hb1Done)
	}()
	select {
	case <-firstEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first overlapping callback")
	}

	// Launch SendHeartbeats #2 on the SAME unchanged binding: returns FreeCPU=0 immediately.
	bridgeB.Federation.SendHeartbeats(ctx)
	waitForComputeCondition(t, 2*time.Second, "newer reduced quote FreeCPU=0 observed", func() bool {
		q, ok := bridgeA.ComputeQuote(numB)
		return ok && q.FreeCPU == 0
	})

	// Now unblock older callback #2 (FreeCPU=4000): it MUST NOT overwrite FreeCPU=0!
	close(releaseFirst)
	select {
	case <-hb1Done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for hb1 to finish")
	}
	time.Sleep(50 * time.Millisecond)

	qAfter, ok := bridgeA.ComputeQuote(numB)
	check(t, ok && qAfter.FreeCPU == 0, "older overlapping callback must NOT overwrite newer FreeCPU=0 quote, got ok=%v %+v", ok, qAfter)
}

func TestComputeOps_GenericLocalCapacityQuoteStrippedFromHello(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	selfNum := testPeerNum("glc", "a")
	peerNum := testPeerNum("glc", "b")
	selfID, _ := mustID(t)
	_, peerPub := mustID(t)

	client, srv := startFakeHandsetWithOpts(t, selfNum, []Contact{{Name: "elora", Number: peerNum, CommunicationApproved: true}}, ClientOptions{})
	mustReg(t, client, 32)

	bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridge.Close()

	// Configure a generic LocalCapacityProvider that includes a ComputeQuote (independently of SetCompute).
	bridge.Federation.SetLocalCapacityProvider(func() HostCapacity {
		return HostCapacity{
			MaxLocalWorkers: 8,
			FreeSlots:       6,
			UpdatedAt:       time.Now().UTC(),
			ComputeQuote: &compute.Quote{
				Provider:   "generic-leaked",
				FreeCPU:    9999,
				FreeMemory: 65536,
				Expires:    time.Now().UTC().Add(5 * time.Minute),
				Isolation:  compute.Isolated,
			},
		}
	})

	// Direct buildSignedHelloLocked must strip generic ComputeQuote.
	bridge.Federation.mu.Lock()
	rawDirect := bridge.Federation.buildSignedHelloLocked(peerNum, strings.Repeat("a", 32), "")
	bridge.Federation.mu.Unlock()
	var directHello remoteOpMessage
	must(t, json.Unmarshal(rawDirect, &directHello))
	check(t, directHello.Capacity != nil && directHello.Capacity.ComputeQuote == nil, "buildSignedHelloLocked must strip generic ComputeQuote, got %+v", directHello.Capacity)

	// Inbound ring hello before verification must also carry nil ComputeQuote.
	callID := testComputeCallID(0xf41)
	srv.emitEvent(Event{Type: "ring", Call: callID, From: peerNum})
	ringHello := waitForSayOp(t, srv, callID, OpHostHello, 2*time.Second)
	check(t, ringHello.Capacity != nil && ringHello.Capacity.ComputeQuote == nil, "ring host_hello must strip generic LocalCapacityFn ComputeQuote, got %+v", ringHello.Capacity)
}

func TestComputeOps_SupersededSampleDoesNotExposeExpiredOrStaleQuoteToOnHostCapacity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	selfNum := testPeerNum("sup", "a")
	peerNum := testPeerNum("sup", "b")
	selfID, _ := mustID(t)
	_, peerPub := mustID(t)

	client, _ := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	mustReg(t, client, 32)

	bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridge.Close()

	baseNow := time.Date(2026, 12, 14, 20, 0, 0, 0, time.UTC)
	var curNow atomic.Value
	curNow.Store(baseNow)
	st := bridge.Federation.getOrCreateComputeState()
	st.mu.Lock()
	st.nowFn = func() time.Time { return curNow.Load().(time.Time) }
	st.mu.Unlock()

	callID := testComputeCallID(0xf51)
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, callID, peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		UpdatedAt: baseNow,
	})

	capCh := make(chan HostCapacity, 8)
	bridge.Federation.SetInboundHooks(FederationHooks{
		OnHostCapacity: func(_ context.Context, _ string, c HostCapacity) {
			capCh <- c
		},
	})

	// 1. Expired prior quote: seed via OpHostCapacity at T1 with Expires = baseNow + 30s.
	t0 := baseNow.Add(-5 * time.Second)
	t1 := baseNow
	shortQuote := compute.Quote{
		Provider:   "elora-exp",
		FreeCPU:    4000,
		FreeMemory: 8192,
		Expires:    baseNow.Add(30 * time.Second),
		Isolation:  compute.Isolated,
	}
	cap1, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostCapacity,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-sup-1",
		Capacity:     &HostCapacity{UpdatedAt: t1, ComputeQuote: &shortQuote},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(cap1)})
	got1 := <-capCh
	check(t, got1.ComputeQuote != nil && got1.ComputeQuote.FreeCPU == 4000, "expected initial fresh quote")

	// Advance clock past expiry (baseNow + 40s) and deliver superseded sample with UpdatedAt = t0 < t1.
	curNow.Store(baseNow.Add(40 * time.Second))
	supExpired, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-sup-old-exp",
		Capacity:     &HostCapacity{FreeSlots: 3, UpdatedAt: t0},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(supExpired)})
	gotSupExp := <-capCh
	check(t, gotSupExp.ComputeQuote == nil, "superseded sample must NOT expose expired prior quote to OnHostCapacity, got %+v", gotSupExp.ComputeQuote)

	// 2. Stale (>90s) prior quote with future expiry:
	t2 := baseNow.Add(45 * time.Second)
	curNow.Store(t2)
	longQuote := compute.Quote{
		Provider:   "elora-stale",
		FreeCPU:    2000,
		FreeMemory: 4096,
		Expires:    t2.Add(10 * time.Minute),
		Isolation:  compute.Isolated,
	}
	cap2, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostCapacity,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-sup-2",
		Capacity:     &HostCapacity{UpdatedAt: t2, ComputeQuote: &longQuote},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(cap2)})
	got2 := <-capCh
	check(t, got2.ComputeQuote != nil && got2.ComputeQuote.FreeCPU == 2000, "expected fresh long-expiry quote")

	// Advance clock 95s (>90s staleness window) while Expires is still in the future, then deliver superseded sample (t1 < t2).
	curNow.Store(t2.Add(95 * time.Second))
	supStale, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostCapacity,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-sup-old-stale",
		Capacity:     &HostCapacity{FreeSlots: 2, UpdatedAt: t1},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(supStale)})
	gotSupStale := <-capCh
	check(t, gotSupStale.ComputeQuote == nil, "superseded sample must NOT expose >90s stale prior quote to OnHostCapacity, got %+v", gotSupStale.ComputeQuote)
}

func TestComputeOps_StaleQuoteNeverResurrectsAfterWorkReportOrMissingTimestamp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	selfNum := testPeerNum("res", "a")
	peerNum := testPeerNum("res", "b")
	selfID, _ := mustID(t)
	_, peerPub := mustID(t)

	client, _ := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	mustReg(t, client, 32)

	bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridge.Close()

	baseNow := time.Date(2026, 12, 14, 21, 0, 0, 0, time.UTC)
	var curNow atomic.Value
	curNow.Store(baseNow)
	st := bridge.Federation.getOrCreateComputeState()
	st.mu.Lock()
	st.nowFn = func() time.Time { return curNow.Load().(time.Time) }
	st.mu.Unlock()

	callID := testComputeCallID(0xf61)
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, callID, peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		FreeSlots:       4,
		MaxLocalWorkers: 8,
		UpdatedAt:       baseNow.Add(-2 * time.Minute),
	})
	bridge.Federation.mu.Lock()
	if bridge.Federation.authorizedStreams[peerNum] == nil {
		bridge.Federation.authorizedStreams[peerNum] = make(map[streamKey]struct{})
	}
	bridge.Federation.authorizedStreams[peerNum][streamKey{SwarmID: "swm-res", MemberName: "worker-1"}] = struct{}{}
	bridge.Federation.mu.Unlock()

	// 1. Receive a quote that is already 60s old at receipt time (age=60s <= 90s, future expiry).
	q60 := compute.Quote{
		Provider:   "elora-60s",
		FreeCPU:    4000,
		FreeMemory: 8192,
		Expires:    baseNow.Add(10 * time.Minute),
		Isolation:  compute.Isolated,
	}
	capRaw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-res-hb60",
		Capacity: &HostCapacity{
			FreeSlots:       4,
			MaxLocalWorkers: 8,
			UpdatedAt:       baseNow.Add(-60 * time.Second),
			ComputeQuote:    &q60,
		},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(capRaw)})

	// Valid right after receipt (age = 60s <= 90s).
	got, ok := bridge.ComputeQuote(peerNum)
	check(t, ok && got.Provider == "elora-60s", "expected 60s-old quote accepted at receipt, got ok=%v %+v", ok, got)

	// 2. Advance clock 35s (total sample age = 95s > 90s, while c.capacity.UpdatedAt is only 35s old!).
	curNow.Store(baseNow.Add(35 * time.Second))
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "95s-old quote must be rejected BEFORE WorkReport")

	// 3. Deliver an older authorized WorkReport (discarded because incoming.UpdatedAt < prevCap.UpdatedAt=baseNow).
	//    Must NOT zero computeQuoteUpdatedAt or resurrect the stale quote.
	oldWRDone := make(chan struct{}, 1)
	bridge.Federation.SetInboundHooks(FederationHooks{
		OnHostCapacity: func(_ context.Context, _ string, _ HostCapacity) {
			select {
			case oldWRDone <- struct{}{}:
			default:
			}
		},
	})
	oldWR, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpWorkReport,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-res-wr-old",
		SwarmID:      "swm-res",
		MemberName:   "worker-1",
		TaskName:     "t-old",
		Generation:   1,
		Content:      "ok",
		Capacity: &HostCapacity{
			FreeSlots:       5,
			MaxLocalWorkers: 8,
			UpdatedAt:       baseNow.Add(-10 * time.Second), // older than prevCap.UpdatedAt (baseNow)
		},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(oldWR)})
	time.Sleep(60 * time.Millisecond)

	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "discarded older WorkReport must NOT resurrect >90s stale quote")
	bridge.Federation.mu.Lock()
	preservedTS := bridge.Federation.circuits[peerNum].computeQuoteUpdatedAt
	bridge.Federation.mu.Unlock()
	check(t, !preservedTS.IsZero(), "discarded WorkReport must preserve computeQuoteUpdatedAt instead of zeroing it")

	// 4. Deliver a newer authorized WorkReport: must atomically clear stale ComputeQuote and computeQuoteUpdatedAt.
	newWR, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpWorkReport,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-res-wr-new",
		SwarmID:      "swm-res",
		MemberName:   "worker-1",
		TaskName:     "t-new",
		Generation:   2,
		Content:      "ok",
		Capacity: &HostCapacity{
			FreeSlots:       6,
			MaxLocalWorkers: 8,
			UpdatedAt:       baseNow.Add(35 * time.Second),
		},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(newWR)})
	select {
	case <-oldWRDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for newer WorkReport capacity update")
	}
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "newer WorkReport must NOT resurrect >90s stale quote")
	bridge.Federation.mu.Lock()
	clearedQuote := bridge.Federation.circuits[peerNum].capacity.ComputeQuote
	bridge.Federation.mu.Unlock()
	check(t, clearedQuote == nil, "newer WorkReport must atomically clear stale cached ComputeQuote")

	// 5. Missing sample timestamp (computeQuoteUpdatedAt == zero) must always be rejected fail-closed.
	bridge.Federation.mu.Lock()
	qCopy := q60
	bridge.Federation.circuits[peerNum].capacity.ComputeQuote = &qCopy
	bridge.Federation.circuits[peerNum].capacity.UpdatedAt = curNow.Load().(time.Time)
	bridge.Federation.circuits[peerNum].computeQuoteUpdatedAt = time.Time{}
	bridge.Federation.mu.Unlock()
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "ComputeQuote must reject cached quote with missing computeQuoteUpdatedAt")
	pc, hasPC := bridge.Federation.PeerCapacity(peerNum)
	check(t, hasPC && pc.ComputeQuote == nil, "PeerCapacity must filter quote with missing computeQuoteUpdatedAt")
}

func TestComputeOps_HostCapacityGettersFilterExpiredStaleAndUnauthorizedQuotes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	selfNum := testPeerNum("get", "a")
	peerNum := testPeerNum("get", "b")
	selfID, _ := mustID(t)
	_, peerPub := mustID(t)

	client, _ := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	mustReg(t, client, 32)

	bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridge.Close()

	baseNow := time.Date(2026, 12, 14, 21, 30, 0, 0, time.UTC)
	var curNow atomic.Value
	curNow.Store(baseNow)
	st := bridge.Federation.getOrCreateComputeState()
	st.mu.Lock()
	st.nowFn = func() time.Time { return curNow.Load().(time.Time) }
	st.mu.Unlock()

	callID := testComputeCallID(0xf71)
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, callID, peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		HostLabel:       "elora",
		FreeSlots:       6,
		MaxLocalWorkers: 8,
		UpdatedAt:       baseNow,
	})

	// Deliver fresh 30s-TTL quote over heartbeat.
	q30 := compute.Quote{
		Provider:   "elora",
		FreeCPU:    4000,
		FreeMemory: 8192,
		Expires:    baseNow.Add(30 * time.Second),
		Isolation:  compute.Isolated,
	}
	hbFresh, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-get-hb1",
		Capacity: &HostCapacity{
			HostLabel:       "elora",
			FreeSlots:       6,
			MaxLocalWorkers: 8,
			AcceptsSelf:     true,
			UpdatedAt:       baseNow,
			ComputeQuote:    &q30,
		},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(hbFresh)})

	// While fresh: all getters report both ComputeQuote and ordinary capacity fields.
	pc, ok := bridge.Federation.PeerCapacity(peerNum)
	check(t, ok && pc.ComputeQuote != nil && pc.ComputeQuote.FreeCPU == 4000 && pc.FreeSlots == 6 && pc.HostLabel == "elora", "PeerCapacity fresh mismatch: %+v", pc)
	ci, ok := bridge.Federation.CircuitInfo(peerNum)
	check(t, ok && ci.Capacity.ComputeQuote != nil && ci.Capacity.FreeSlots == 6, "CircuitInfo fresh mismatch: %+v", ci.Capacity)
	pickedPeer, pickedCap, ok := bridge.Federation.PickHostForTask("")
	check(t, ok && pickedPeer == peerNum && pickedCap.ComputeQuote != nil && pickedCap.FreeSlots == 6, "PickHostForTask fresh mismatch: peer=%s cap=%+v", pickedPeer, pickedCap)
	sel := bridge.Federation.SelectHostForProfile(TaskProfile{PlacementPolicy: PlacementPolicyMeshOnly, Now: baseNow})
	check(t, sel.Winner != nil && sel.Winner.PeerID == peerNum && sel.Winner.Capacity.ComputeQuote != nil && sel.Winner.Capacity.FreeSlots == 6, "SelectHostForProfile fresh mismatch: %+v", sel.Winner)

	// 1. Advance clock past 30s TTL without any new frame: getters must strip expired ComputeQuote while preserving ordinary capacity fields.
	curNow.Store(baseNow.Add(31 * time.Second))
	pc, ok = bridge.Federation.PeerCapacity(peerNum)
	check(t, ok && pc.ComputeQuote == nil && pc.FreeSlots == 6 && pc.MaxLocalWorkers == 8 && pc.HostLabel == "elora", "PeerCapacity must filter expired quote while preserving stats: %+v", pc)
	ci, ok = bridge.Federation.CircuitInfo(peerNum)
	check(t, ok && ci.Capacity.ComputeQuote == nil && ci.Capacity.FreeSlots == 6 && ci.Capacity.HostLabel == "elora", "CircuitInfo must filter expired quote while preserving stats: %+v", ci.Capacity)
	pickedPeer, pickedCap, ok = bridge.Federation.PickHostForTask("")
	check(t, ok && pickedPeer == peerNum && pickedCap.ComputeQuote == nil && pickedCap.FreeSlots == 6 && pickedCap.HostLabel == "elora", "PickHostForTask must filter expired quote while preserving stats: %+v", pickedCap)
	sel = bridge.Federation.SelectHostForProfile(TaskProfile{PlacementPolicy: PlacementPolicyMeshOnly, Now: baseNow.Add(31 * time.Second)})
	check(t, sel.Winner != nil && sel.Winner.PeerID == peerNum && sel.Winner.Capacity.ComputeQuote == nil && sel.Winner.Capacity.FreeSlots == 6, "SelectHostForProfile must filter expired quote: %+v", sel.Winner)

	// 2. Stale (>90s) quote with future expiry must also be filtered by all getters.
	t2 := baseNow.Add(40 * time.Second)
	curNow.Store(t2)
	qLong := compute.Quote{
		Provider:   "elora-long",
		FreeCPU:    3000,
		FreeMemory: 8192,
		Expires:    t2.Add(10 * time.Minute),
		Isolation:  compute.Isolated,
	}
	hbLong, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-get-hb2",
		Capacity: &HostCapacity{
			HostLabel:       "elora",
			FreeSlots:       6,
			MaxLocalWorkers: 8,
			AcceptsSelf:     true,
			UpdatedAt:       t2,
			ComputeQuote:    &qLong,
		},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(hbLong)})
	curNow.Store(t2.Add(95 * time.Second))
	pc, ok = bridge.Federation.PeerCapacity(peerNum)
	check(t, ok && pc.ComputeQuote == nil && pc.FreeSlots == 6, "PeerCapacity must filter >90s stale quote: %+v", pc)
	ci, ok = bridge.Federation.CircuitInfo(peerNum)
	check(t, ok && ci.Capacity.ComputeQuote == nil && ci.Capacity.FreeSlots == 6, "CircuitInfo must filter >90s stale quote: %+v", ci.Capacity)
	pickedPeer, pickedCap, ok = bridge.Federation.PickHostForTask("")
	check(t, ok && pickedPeer == peerNum && pickedCap.ComputeQuote == nil && pickedCap.FreeSlots == 6, "PickHostForTask must filter >90s stale quote: %+v", pickedCap)

	// 3. Unauthorized (revoked) peer: PeerCapacity and CircuitInfo must strip ComputeQuote while preserving ordinary fields.
	t3 := t2.Add(100 * time.Second)
	curNow.Store(t3)
	qRev := compute.Quote{
		Provider:   "elora-rev",
		FreeCPU:    2000,
		FreeMemory: 4096,
		Expires:    t3.Add(5 * time.Minute),
		Isolation:  compute.Isolated,
	}
	hbRev, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-get-hb3",
		Capacity: &HostCapacity{
			HostLabel:       "elora",
			FreeSlots:       6,
			MaxLocalWorkers: 8,
			AcceptsSelf:     true,
			UpdatedAt:       t3,
			ComputeQuote:    &qRev,
		},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(hbRev)})
	must(t, bridge.Federation.SetAllowedWorkers(""))
	pc, ok = bridge.Federation.PeerCapacity(peerNum)
	check(t, ok && pc.ComputeQuote == nil && pc.FreeSlots == 6, "PeerCapacity must filter unauthorized peer quote: %+v", pc)
	ci, ok = bridge.Federation.CircuitInfo(peerNum)
	check(t, ok && ci.Capacity.ComputeQuote == nil && ci.Capacity.FreeSlots == 6, "CircuitInfo must filter unauthorized peer quote: %+v", ci.Capacity)
}

func TestComputeOps_HeartbeatReplayAndExpiration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	selfNum := testPeerNum("hbr", "a")
	peerNum := testPeerNum("hbr", "b")
	selfID, _ := mustID(t)
	_, peerPub := mustID(t)

	client, _ := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	mustReg(t, client, 32)

	bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridge.Close()

	baseNow := time.Date(2026, 12, 14, 22, 0, 0, 0, time.UTC)
	var curNow atomic.Value
	curNow.Store(baseNow)
	st := bridge.Federation.getOrCreateComputeState()
	st.mu.Lock()
	st.nowFn = func() time.Time { return curNow.Load().(time.Time) }
	st.mu.Unlock()

	callID := testComputeCallID(0xf81)
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, callID, peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		FreeSlots: 4,
		UpdatedAt: baseNow,
	})

	capCh := make(chan HostCapacity, 8)
	bridge.Federation.SetInboundHooks(FederationHooks{
		OnHostCapacity: func(_ context.Context, _ string, c HostCapacity) {
			capCh <- c
		},
	})

	// 1. Fresh heartbeat T1 (FreeCPU=4000) followed by newer T2 (FreeCPU=1000).
	t1 := baseNow
	q1 := compute.Quote{Provider: "elora", FreeCPU: 4000, FreeMemory: 8192, Expires: t1.Add(30 * time.Second), Isolation: compute.Isolated}
	hb1Raw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-hbr-1",
		Capacity:     &HostCapacity{FreeSlots: 4, UpdatedAt: t1, ComputeQuote: &q1},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(hb1Raw)})
	got1 := <-capCh
	check(t, got1.ComputeQuote != nil && got1.ComputeQuote.FreeCPU == 4000, "expected T1 quote")

	t2 := baseNow.Add(5 * time.Second)
	curNow.Store(t2)
	q2 := compute.Quote{Provider: "elora", FreeCPU: 1000, FreeMemory: 4096, Expires: t2.Add(60 * time.Second), Isolation: compute.Isolated}
	hb2Raw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-hbr-2",
		Capacity:     &HostCapacity{FreeSlots: 2, UpdatedAt: t2, ComputeQuote: &q2},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(hb2Raw)})
	got2 := <-capCh
	check(t, got2.ComputeQuote != nil && got2.ComputeQuote.FreeCPU == 1000, "expected T2 quote")

	// 2. Replay older heartbeat T1 (with new MsgID): must NOT overwrite T2 (FreeCPU=1000).
	hb1Replay, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-hbr-1-replay",
		Capacity:     &HostCapacity{FreeSlots: 4, UpdatedAt: t1, ComputeQuote: &q1},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(hb1Replay)})
	gotReplay := <-capCh
	check(t, gotReplay.ComputeQuote != nil && gotReplay.ComputeQuote.FreeCPU == 1000, "replayed T1 must preserve live T2 FreeCPU=1000, got %+v", gotReplay.ComputeQuote)
	cq, ok := bridge.ComputeQuote(peerNum)
	check(t, ok && cq.FreeCPU == 1000, "ComputeQuote must remain T2 after T1 replay")

	// 3. Heartbeat T3 carrying an already-expired quote must clear cached quote.
	t3 := t2.Add(5 * time.Second)
	curNow.Store(t3)
	qExp := compute.Quote{Provider: "elora", FreeCPU: 2000, FreeMemory: 4096, Expires: t3.Add(-1 * time.Second), Isolation: compute.Isolated}
	hb3Raw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-hbr-3-exp",
		Capacity:     &HostCapacity{FreeSlots: 4, UpdatedAt: t3, ComputeQuote: &qExp},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(hb3Raw)})
	got3 := <-capCh
	check(t, got3.ComputeQuote == nil, "expired heartbeat quote must clear ComputeQuote, got %+v", got3.ComputeQuote)
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "ComputeQuote must be false after expired heartbeat")

	// 4. Re-seed fresh quote at T4 (30s TTL), advance past expiry, and replay T4 heartbeat: must reject as expired.
	t4 := t3.Add(5 * time.Second)
	curNow.Store(t4)
	q4 := compute.Quote{Provider: "elora", FreeCPU: 3000, FreeMemory: 8192, Expires: t4.Add(30 * time.Second), Isolation: compute.Isolated}
	hb4Raw, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-hbr-4",
		Capacity:     &HostCapacity{FreeSlots: 4, UpdatedAt: t4, ComputeQuote: &q4},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(hb4Raw)})
	_ = <-capCh
	cq, ok = bridge.ComputeQuote(peerNum)
	check(t, ok && cq.FreeCPU == 3000, "expected fresh T4 quote")

	curNow.Store(t4.Add(35 * time.Second))
	hb4Replay, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-hbr-4-replay-expired",
		Capacity:     &HostCapacity{FreeSlots: 4, UpdatedAt: t4, ComputeQuote: &q4},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(hb4Replay)})
	got4Replay := <-capCh
	check(t, got4Replay.ComputeQuote == nil, "expired T4 replay must clear ComputeQuote on OnHostCapacity, got %+v", got4Replay.ComputeQuote)
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "ComputeQuote must be false after expired T4 replay")
	pc, hasPC := bridge.Federation.PeerCapacity(peerNum)
	check(t, hasPC && pc.ComputeQuote == nil, "PeerCapacity must have nil ComputeQuote after expired T4 replay")
}

func TestComputeOps_SupersededPublicationCannotSuppressNewBinding(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	numA := testPeerNum("spb", "a")
	numB := testPeerNum("spb", "b")
	idA, pubA := mustID(t)
	idB, pubB := mustID(t)

	clientA, srvA := startFakeHandsetWithOpts(t, numA, []Contact{{Name: "elora", Number: numB, CommunicationApproved: true}}, ClientOptions{})
	clientB, srvB := startFakeHandsetWithOpts(t, numB, []Contact{{Name: "mac", Number: numA, CommunicationApproved: true}}, ClientOptions{})
	mustReg(t, clientA, 32)
	mustReg(t, clientB, 32)

	bridgeA := StartWithClientOptions(ctx, clientA, nil, "", nil, FederationOptions{
		SelfNumber:        numA,
		DaemonIdentity:    &idA,
		AllowedWorkersRaw: numB + "=" + pubB.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridgeA.Close()

	bridgeB := StartWithClientOptions(ctx, clientB, nil, "", nil, FederationOptions{
		SelfNumber:        numB,
		DaemonIdentity:    &idB,
		AllowedWorkersRaw: numA + "=" + pubA.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridgeB.Close()

	callA := testComputeCallID(0xf91)
	callB := testComputeCallID(0xf92)
	seedVerifiedComputeCircuit(bridgeA.Federation, numB, callA, pubB.ID(), ComlinkProtoV2, false, HostCapacity{UpdatedAt: time.Now().UTC()})
	seedVerifiedComputeCircuit(bridgeB.Federation, numA, callB, pubA.ID(), ComlinkProtoV2, true, HostCapacity{UpdatedAt: time.Now().UTC()})

	relayCtx, stopRelay := context.WithCancel(ctx)
	defer stopRelay()
	startBidirectionalComputeRelay(relayCtx, numA, numB, srvA, srvB, callA, callB)

	// Block the first publishComputeCapacityAsync (gen=1) inside snapshotLocalCapacityOutsideLock.
	var snapIdx atomic.Int32
	gen1InSnap := make(chan struct{}, 1)
	releaseGen1Snap := make(chan struct{})
	bridgeB.Federation.SetLocalCapacityProvider(func() HostCapacity {
		if snapIdx.Add(1) == 1 {
			gen1InSnap <- struct{}{}
			<-releaseGen1Snap
		}
		return HostCapacity{
			MaxLocalWorkers: 8,
			FreeSlots:       6,
			UpdatedAt:       time.Now().UTC(),
		}
	})

	// 1. Bind gen=1: goroutine pauses inside snapshotLocalCapacityOutsideLock.
	var q1Calls atomic.Int32
	must(t, bridgeB.SetCompute(numA, func() compute.Quote {
		q1Calls.Add(1)
		return compute.Quote{
			Provider:   "gen1-old",
			FreeCPU:    1000,
			FreeMemory: 4096,
			Expires:    time.Now().UTC().Add(5 * time.Minute),
			Isolation:  compute.Isolated,
		}
	}, nil))
	select {
	case <-gen1InSnap:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for gen=1 publisher to enter snapshotLocalCapacityOutsideLock")
	}

	// 2. Rebind to gen=2 while gen=1 is paused; gen=2 enters quote2 and pauses briefly.
	var q2Calls atomic.Int32
	gen2InQuote := make(chan struct{}, 2)
	releaseGen2Quote := make(chan struct{})
	must(t, bridgeB.SetCompute(numA, func() compute.Quote {
		n := q2Calls.Add(1)
		if n == 1 {
			gen2InQuote <- struct{}{}
			<-releaseGen2Quote
		}
		return compute.Quote{
			Provider:   "gen2-current",
			FreeCPU:    7000,
			FreeMemory: 16384,
			Expires:    time.Now().UTC().Add(5 * time.Minute),
			Isolation:  compute.Isolated,
		}
	}, nil))
	select {
	case <-gen2InQuote:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for gen=2 publisher to enter quote2 callback")
	}

	// 3. Unblock gen=1 from snapshotLocalCapacityOutsideLock while gen=2 is STILL inside quote2!
	//    Gen=1 must see expectedGen != currentGen BEFORE invoking quote2 or advancing latestPublishedAt.
	close(releaseGen1Snap)
	time.Sleep(40 * time.Millisecond)
	check(t, q2Calls.Load() == 1, "superseded gen=1 publisher must NOT invoke gen=2 quote callback, got %d calls", q2Calls.Load())
	check(t, q1Calls.Load() == 0, "superseded gen=1 publisher must NOT invoke gen=1 quote callback after rebind, got %d calls", q1Calls.Load())

	// 4. Release gen=2's quote callback: gen=2 MUST NOT be suppressed and MUST publish to bridgeA!
	close(releaseGen2Quote)
	waitForComputeCondition(t, 2*time.Second, "gen=2 current binding quote published to bridgeA", func() bool {
		q, ok := bridgeA.ComputeQuote(numB)
		return ok && q.Provider == "gen2-current" && q.FreeCPU == 7000
	})
}

func TestComputeOps_FutureClockSkewAndEqualTimestampReplayBoundaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	selfNum := testPeerNum("skw", "a")
	peerNum := testPeerNum("skw", "b")
	selfID, _ := mustID(t)
	_, peerPub := mustID(t)

	client, _ := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	mustReg(t, client, 32)

	bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
		HeartbeatInterval: 30 * time.Second,
	})
	defer bridge.Close()

	baseNow := time.Date(2026, 12, 14, 22, 30, 0, 0, time.UTC)
	var curNow atomic.Value
	curNow.Store(baseNow)
	st := bridge.Federation.getOrCreateComputeState()
	st.mu.Lock()
	st.nowFn = func() time.Time { return curNow.Load().(time.Time) }
	st.mu.Unlock()

	callID := testComputeCallID(0xfa1)
	seedVerifiedComputeCircuit(bridge.Federation, peerNum, callID, peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
		FreeSlots: 4,
		UpdatedAt: baseNow,
	})

	capCh := make(chan HostCapacity, 8)
	bridge.Federation.SetInboundHooks(FederationHooks{
		OnHostCapacity: func(_ context.Context, _ string, c HostCapacity) {
			capCh <- c
		},
	})

	// 1. Excessive positive clock skew (UpdatedAt = T + 120s > maxComputeQuoteFutureSkew) must be rejected
	//    and must NOT poison lastComputeCapAdvertisedAt.
	qFuture := compute.Quote{Provider: "elora-future", FreeCPU: 4000, FreeMemory: 8192, Expires: baseNow.Add(150 * time.Second), Isolation: compute.Isolated}
	hbFuture, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-skw-future",
		Capacity:     &HostCapacity{FreeSlots: 4, UpdatedAt: baseNow.Add(120 * time.Second), ComputeQuote: &qFuture},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(hbFuture)})
	gotFuture := <-capCh
	check(t, gotFuture.ComputeQuote == nil, "excessive future UpdatedAt (+120s) must be rejected, got %+v", gotFuture.ComputeQuote)
	_, ok := bridge.ComputeQuote(peerNum)
	check(t, !ok, "ComputeQuote must reject excessive future UpdatedAt")

	// 2. Unbounded expiry (> maxComputeQuoteExpiryAhead) must be rejected.
	qTooFarExp := compute.Quote{Provider: "elora-far-exp", FreeCPU: 4000, FreeMemory: 8192, Expires: baseNow.Add(maxComputeQuoteExpiryAhead + time.Minute), Isolation: compute.Isolated}
	hbFarExp, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-skw-far-exp",
		Capacity:     &HostCapacity{FreeSlots: 4, UpdatedAt: baseNow, ComputeQuote: &qTooFarExp},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(hbFarExp)})
	gotFarExp := <-capCh
	check(t, gotFarExp.ComputeQuote == nil, "unbounded future Expires must be rejected, got %+v", gotFarExp.ComputeQuote)

	// 3. Small positive clock skew within boundary (UpdatedAt = T + 2s <= maxComputeQuoteFutureSkew) is accepted
	//    and clamped to receipt time T. (Also proves #1 did not poison lastComputeCapAdvertisedAt.)
	skewedTS := baseNow.Add(maxComputeQuoteFutureSkew)
	qSkew := compute.Quote{Provider: "elora-skew2s", FreeCPU: 3000, FreeMemory: 8192, Expires: baseNow.Add(150 * time.Second), Isolation: compute.Isolated}
	hbSkew, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-skw-ok2s",
		Capacity:     &HostCapacity{FreeSlots: 4, UpdatedAt: skewedTS, ComputeQuote: &qSkew},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(hbSkew)})
	gotSkew := <-capCh
	check(t, gotSkew.ComputeQuote != nil && gotSkew.ComputeQuote.Provider == "elora-skew2s", "<=2s positive clock skew must be accepted, got %+v", gotSkew.ComputeQuote)
	cq, ok := bridge.ComputeQuote(peerNum)
	check(t, ok && cq.Provider == "elora-skew2s", "ComputeQuote expected elora-skew2s")

	// 4. Equal-timestamp replay at T + 50s (still live) must preserve original receipt age (T), NOT refresh it!
	curNow.Store(baseNow.Add(50 * time.Second))
	hbReplayMid, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-skw-replay-50s",
		Capacity:     &HostCapacity{FreeSlots: 4, UpdatedAt: skewedTS, ComputeQuote: &qSkew},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(hbReplayMid)})
	gotReplayMid := <-capCh
	check(t, gotReplayMid.ComputeQuote != nil && gotReplayMid.ComputeQuote.Provider == "elora-skew2s", "live equal-timestamp replay preserves quote")
	bridge.Federation.mu.Lock()
	tsAfterMidReplay := bridge.Federation.circuits[peerNum].computeQuoteUpdatedAt
	bridge.Federation.mu.Unlock()
	check(t, tsAfterMidReplay.Equal(baseNow), "equal-timestamp replay must preserve original receipt timestamp %v, got %v", baseNow, tsAfterMidReplay)

	// 5. Equal-timestamp replay at T + 91s (now stale >90s despite Expires=T+150s still in future)
	//    must NOT refresh timestamps or restore the stale quote!
	curNow.Store(baseNow.Add(91 * time.Second))
	hbReplayStale, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-skw-replay-91s",
		Capacity:     &HostCapacity{FreeSlots: 4, UpdatedAt: skewedTS, ComputeQuote: &qSkew},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(hbReplayStale)})
	gotReplayStale := <-capCh
	check(t, gotReplayStale.ComputeQuote == nil, "equal-timestamp replay at T+91s must NOT restore stale quote on OnHostCapacity, got %+v", gotReplayStale.ComputeQuote)
	_, ok = bridge.ComputeQuote(peerNum)
	check(t, !ok, "equal-timestamp replay at T+91s must NOT restore stale quote in ComputeQuote")
	pc, hasPC := bridge.Federation.PeerCapacity(peerNum)
	check(t, hasPC && pc.ComputeQuote == nil, "PeerCapacity must remain nil after stale equal-timestamp replay")

	// 6. Strictly newer monotonic timestamp at T + 92s (> skewedTS) is accepted cleanly.
	tNew := baseNow.Add(92 * time.Second)
	curNow.Store(tNew)
	qNew := compute.Quote{Provider: "elora-fresh-92s", FreeCPU: 5000, FreeMemory: 8192, Expires: tNew.Add(60 * time.Second), Isolation: compute.Isolated}
	hbNew, err := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "m-skw-new-92s",
		Capacity:     &HostCapacity{FreeSlots: 4, UpdatedAt: tNew, ComputeQuote: &qNew},
	})
	must(t, err)
	bridge.Federation.HandleEvent(ctx, Event{Type: "say", Call: callID, From: peerNum, Text: string(hbNew)})
	gotNew := <-capCh
	check(t, gotNew.ComputeQuote != nil && gotNew.ComputeQuote.Provider == "elora-fresh-92s", "strictly newer timestamp must be accepted, got %+v", gotNew.ComputeQuote)
}

func TestComputeOps_SelectHostForProfileRevalidatesAfterLocalCapacityCallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for _, spreadBatch := range []bool{false, true} {
		mode := "non_batch"
		if spreadBatch {
			mode = "spread_batch"
		}
		t.Run(mode+"_callback_delays_past_quote_expiry", func(t *testing.T) {
			selfNum := testPeerNum("sde", "a")
			peerNum := testPeerNum("sde", "b")
			selfID, _ := mustID(t)
			_, peerPub := mustID(t)

			client, _ := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
			mustReg(t, client, 32)

			bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
				SelfNumber:        selfNum,
				DaemonIdentity:    &selfID,
				AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
				HeartbeatInterval: 30 * time.Second,
			})
			defer bridge.Close()

			baseNow := time.Date(2026, 12, 14, 23, 0, 0, 0, time.UTC)
			var curNow atomic.Value
			curNow.Store(baseNow)
			st := bridge.Federation.getOrCreateComputeState()
			st.mu.Lock()
			st.nowFn = func() time.Time { return curNow.Load().(time.Time) }
			st.mu.Unlock()

			callID := testComputeCallID(0xfb1)
			seedVerifiedComputeCircuit(bridge.Federation, peerNum, callID, peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
				HostLabel:       "elora",
				FreeSlots:       6,
				MaxLocalWorkers: 8,
				AcceptsSelf:     true,
				UpdatedAt:       baseNow,
				ComputeQuote: &compute.Quote{
					Provider:   "elora-30s",
					FreeCPU:    4000,
					FreeMemory: 8192,
					Expires:    baseNow.Add(30 * time.Second),
					Isolation:  compute.Isolated,
				},
			})

			// External local capacity callback delays past the 30s quote expiry!
			bridge.Federation.SetLocalCapacityProvider(func() HostCapacity {
				curNow.Store(baseNow.Add(35 * time.Second))
				return HostCapacity{
					HostLabel:       "mac",
					FreeSlots:       2,
					MaxLocalWorkers: 4,
					UpdatedAt:       baseNow.Add(35 * time.Second),
				}
			})

			res := bridge.Federation.SelectHostForProfile(TaskProfile{
				PlacementPolicy: PlacementPolicyMeshOnly,
				SpreadBatch:     spreadBatch,
			})
			check(t, res.Winner != nil && res.Winner.PeerID == peerNum, "expected remote winner %s, got %+v", peerNum, res.Winner)
			check(t, res.Winner.Capacity.ComputeQuote == nil, "%s Winner must NOT expose expired quote after slow localCap callback, got %+v", mode, res.Winner.Capacity.ComputeQuote)
			check(t, res.Winner.Capacity.FreeSlots == 6 && res.Winner.Capacity.HostLabel == "elora", "ordinary capacity fields must remain intact")
			for _, cand := range res.Ranked {
				check(t, cand.Capacity.ComputeQuote == nil, "%s Ranked candidate %s must NOT expose expired quote, got %+v", mode, cand.PeerID, cand.Capacity.ComputeQuote)
			}
		})

		t.Run(mode+"_peer_disconnects_during_callback", func(t *testing.T) {
			selfNum := testPeerNum("sdc", "a")
			peerNum := testPeerNum("sdc", "b")
			selfID, _ := mustID(t)
			_, peerPub := mustID(t)

			client, _ := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
			mustReg(t, client, 32)

			bridge := StartWithClientOptions(ctx, client, nil, "", nil, FederationOptions{
				SelfNumber:        selfNum,
				DaemonIdentity:    &selfID,
				AllowedWorkersRaw: peerNum + "=" + peerPub.ID(),
				HeartbeatInterval: 30 * time.Second,
			})
			defer bridge.Close()

			baseNow := time.Date(2026, 12, 14, 23, 10, 0, 0, time.UTC)
			var curNow atomic.Value
			curNow.Store(baseNow)
			st := bridge.Federation.getOrCreateComputeState()
			st.mu.Lock()
			st.nowFn = func() time.Time { return curNow.Load().(time.Time) }
			st.mu.Unlock()

			callID := testComputeCallID(0xfb2)
			seedVerifiedComputeCircuit(bridge.Federation, peerNum, callID, peerPub.ID(), ComlinkProtoV2, false, HostCapacity{
				HostLabel:       "elora",
				FreeSlots:       6,
				MaxLocalWorkers: 8,
				AcceptsSelf:     true,
				UpdatedAt:       baseNow,
				ComputeQuote: &compute.Quote{
					Provider:   "elora-live",
					FreeCPU:    4000,
					FreeMemory: 8192,
					Expires:    baseNow.Add(5 * time.Minute),
					Isolation:  compute.Isolated,
				},
			})

			// Peer hangs up / is revoked DURING the external local capacity callback!
			bridge.Federation.SetLocalCapacityProvider(func() HostCapacity {
				bridge.Federation.HandleEvent(ctx, Event{Type: "hangup", Call: callID, From: peerNum})
				return HostCapacity{
					HostLabel:       "mac",
					FreeSlots:       4,
					MaxLocalWorkers: 8,
					UpdatedAt:       baseNow,
				}
			})

			res := bridge.Federation.SelectHostForProfile(TaskProfile{
				PlacementPolicy: PlacementPolicyPreferMesh,
				SpreadBatch:     spreadBatch,
			})
			if res.Winner != nil {
				check(t, res.Winner.Capacity.ComputeQuote == nil, "%s Winner must NOT expose quote after mid-callback disconnect, got %+v", mode, res.Winner.Capacity.ComputeQuote)
			}
			for _, cand := range res.Ranked {
				check(t, cand.Capacity.ComputeQuote == nil, "%s Ranked candidate %s must NOT expose quote after mid-callback disconnect, got %+v", mode, cand.PeerID, cand.Capacity.ComputeQuote)
			}
		})
	}
}
