package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func mustRCIdentity(t *testing.T) (nex.Identity, nex.Public) {
	t.Helper()
	return mustID(t)
}

func makeRCPacketNode(t *testing.T, mesh *InMemoryPacketMesh, nodeID string, signingPriv ed25519.PrivateKey) *PacketSwarm {
	t.Helper()
	ep := mesh.AddNode(nodeID)
	cache, err := NewPacketCache(PacketCacheConfig{
		DisableDiskSpill: true,
		EnforceSwarmACL:  false,
	})
	must(t, err)
	t.Cleanup(func() { _ = cache.Close() })

	sw, err := NewPacketSwarm(PacketSwarmConfig{
		NodeID:     nodeID,
		Transport:  ep,
		Cache:      cache,
		SigningKey: signingPriv,
		RouterConfig: PacketRouterConfig{
			RequirePinnedAuthor: false,
		},
		SchedulerConfig: PacketSchedulerConfig{
			LanesPerPeer: 4,
			InitialRTT:   10 * time.Millisecond,
			MinRTO:       30 * time.Millisecond,
			InitialCwnd:  4.0,
			MaxCwnd:      16.0,
			BaseBackoff:  10 * time.Millisecond,
		},
		SeedHoldoff:        50 * time.Millisecond,
		HaveDiscoveryGrace: 10 * time.Millisecond,
	})
	must(t, err)
	t.Cleanup(func() { _ = sw.Close() })
	return sw
}

func TestRemoteControlGuidedReviewStopsBeforeDial(t *testing.T) {
	t.Setenv(swarm.EnvGuidedReview, "")
	ctx := context.Background()
	// No transport is configured. Both paths must stop before peer resolution.
	sessions := &PeerSessions{}
	_, err := sessions.InitRemoteSwarm(ctx, "peer", swarm.RemoteSwarmInitRequest{
		InitRequest: swarm.InitSwarmRequest{GuidedReview: true},
	})
	if err == nil || !strings.Contains(err.Error(), "guided_review") {
		t.Fatalf("remote swarm initialization: %v", err)
	}

	_, mgr := newDaemonMgr(t, "guided-parent")
	parent, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		GoalPurpose: "local review", GuidedReview: true, CoordinatorConvID: "parent",
	})
	must(t, err)
	handler := &InboundDaemonHandler{swarms: mgr, fed: &FederationBridge{}}
	payload := RemoteChildDispatchPayload{Grant: &swarm.DelegationGrant{ChildSwarmID: "child"}}
	err = handler.DispatchRemoteChildSwarm(ctx, "peer", parent.SwarmID, "", "child", payload, nil)
	if err == nil || !strings.Contains(err.Error(), "guided_review") {
		t.Fatalf("daemon delegated a guided child: %v", err)
	}
}

func TestRemoteControl_AllowlistFailClosedAndInheritParents(t *testing.T) {
	isolateComlinkEnv(t)
	t.Setenv(EnvAllowedOperators, "")
	t.Setenv(EnvOperatorsInheritParents, "")

	opPeer := testPeerNum("op1111", "1")
	parentPeer := testPeerNum("pa2222", "2")
	roguePeer := testPeerNum("rg3333", "3")
	_, opPub := mustRCIdentity(t)
	_, parentPub := mustRCIdentity(t)
	_, roguePub := mustRCIdentity(t)

	// Default fail-closed: even with AllowedParents set, operators fail closed unless opted in.
	fed := newTestFedBridge(t, nil, nil, FederationOptions{
		AllowedParentsRaw: parentPeer + "=" + parentPub.ID(),
	})
	seedCircuitState(fed, parentPeer, "call-parent", CircuitOnline, ComlinkProtoV2, true, HostCapacity{})
	fed.mu.Lock()
	fed.circuits[parentPeer].peerPub = &parentPub
	fed.circuits[parentPeer].peerPubID = parentPub.ID()
	fed.mu.Unlock()

	check(t, !fed.IsAllowedOperator(parentPeer, parentPub.ID()), "expected operator allowlist fail-closed by default")
	check(t, !fed.IsAllowedOperator(opPeer, opPub.ID()), "expected unconfigured operator peer denied")
	check(t, !fed.IsAllowedOperator(roguePeer, roguePub.ID()), "expected rogue peer denied")

	// Reject inbound remote control op from unauthorized peer.
	ctx := context.Background()
	listMsg, err := encodeRemoteControlOp(OpSwarmList, "msg-unauth-1", "req-unauth-1", "", "", "", SwarmListOpPayload{RequestID: "req-unauth-1"})
	must(t, err)
	err = fed.HandleRemoteControlOp(ctx, parentPeer, "call-parent", 256, listMsg)
	check(t, errors.Is(err, ErrOperatorNotAllowed) && errors.Is(err, ErrPeerNotAllowed),
		"expected ErrOperatorNotAllowed & ErrPeerNotAllowed, got %v", err)

	// Explicitly enable operator peer with Ed25519 key pin.
	must(t, fed.SetAllowedOperators(opPeer+"="+opPub.ID()))
	seedCircuitState(fed, opPeer, "call-op", CircuitOnline, ComlinkProtoV2, true, HostCapacity{})
	fed.mu.Lock()
	fed.circuits[opPeer].peerPub = &opPub
	fed.circuits[opPeer].peerPubID = opPub.ID()
	fed.mu.Unlock()

	check(t, fed.IsAllowedOperator(opPeer, opPub.ID()), "expected explicitly pinned operator allowed on verified v2 circuit")
	check(t, !fed.IsAllowedOperator(opPeer, roguePub.ID()), "expected mismatched pubkey pin denied")

	// Non-v2 or unverified circuits must be rejected even if peer is in allowlist.
	fed.mu.Lock()
	fed.circuits[opPeer].helloVerified = false
	fed.mu.Unlock()
	check(t, !fed.IsAllowedOperator(opPeer, opPub.ID()), "expected unverified hello circuit denied")
	fed.mu.Lock()
	fed.circuits[opPeer].helloVerified = true
	fed.circuits[opPeer].protoVersion = ComlinkProtoV1
	fed.mu.Unlock()
	check(t, !fed.IsAllowedOperator(opPeer, opPub.ID()), "expected v1 circuit denied")
	fed.mu.Lock()
	fed.circuits[opPeer].protoVersion = ComlinkProtoV2
	fed.mu.Unlock()

	// Opt into NECTERE_COMLINK_OPERATORS_INHERIT_PARENTS=1 cleanly inherits parent peers.
	t.Setenv(EnvOperatorsInheritParents, "1")
	check(t, OperatorsInheritParentsFromEnv(), "OperatorsInheritParentsFromEnv(1) should be true")
	must(t, fed.SetOperatorsInheritParents(true))
	check(t, fed.IsAllowedOperator(parentPeer, parentPub.ID()), "expected inherited parent peer allowed as operator when opted in")

	// Pin conflict across NECTERE_COMLINK_ALLOWED_OPERATORS and NECTERE_COMLINK_ALLOWED_PARENTS fails closed.
	err = fed.SetAllowedOperators(parentPeer + "=" + roguePub.ID())
	check(t, errors.Is(err, ErrPeerKeyPinMismatch), "expected ErrPeerKeyPinMismatch on conflicting pin, got %v", err)

	// Environment parsing check: invalid peer number rejected cleanly.
	if _, err := ParseAllowedOperators("not-a-peer-number"); err == nil {
		t.Fatal("expected ParseAllowedOperators to reject invalid peer number")
	}
}

func TestRemoteControl_SessionTokenHMACExpiryAndScope(t *testing.T) {
	secret := []byte("super-secret-remote-control-key-material-32")
	peer := testPeerNum("tokpeer", "p")
	baseTime := time.Unix(1750000000, 0).UTC()

	tok, err := MintRemoteSessionToken(secret, RemoteSessionClaims{
		SwarmID:  "swm-scope-1",
		Peer:     peer,
		Member:   "Ext-Worker-1",
		Role:     swarm.RoleWorker,
		ConvID:   "conv-ext-1",
		HostKind: "codex",
	}, 10*time.Minute, baseTime)
	must(t, err)

	validScope := RemoteSessionScope{
		SwarmID:    "swm-scope-1",
		Peer:       peer,
		MemberName: "ext-worker-1",
		Role:       swarm.RoleWorker,
		ConvID:     "conv-ext-1",
		HostKind:   "codex",
	}

	claims, err := VerifyRemoteSessionToken(secret, tok, validScope, baseTime.Add(5*time.Minute))
	must(t, err)
	check(t, claims.SwarmID == "swm-scope-1" && claims.Member == "ext-worker-1", "unexpected verified claims: %+v", claims)

	// Adversarial token forgery checks.
	parts := strings.Split(tok, ".")
	check(t, len(parts) == 3, "unexpected token format %q", tok)

	tamperedSig := parts[0] + "." + parts[1] + "." + parts[2][:len(parts[2])-2] + "AA"
	if tamperedSig == tok {
		tamperedSig = parts[0] + "." + parts[1] + "." + parts[2][:len(parts[2])-2] + "BB"
	}
	forgedCases := []struct {
		name  string
		token string
		sec   []byte
	}{
		{"empty_token", "", secret},
		{"empty_secret", tok, nil},
		{"wrong_secret", tok, []byte("wrong-secret-key-material-123456")},
		{"tampered_sig", tamperedSig, secret},
		{"tampered_payload", parts[0] + ".eyJ2IjoxLCJzd2FybV9pZCI6ImV2aWwifQ." + parts[2], secret},
		{"two_segments", parts[0] + "." + parts[1], secret},
		{"four_segments", tok + ".extra", secret},
		{"wrong_prefix", "nst2." + parts[1] + "." + parts[2], secret},
		{"whitespace_padded", " " + tok + " ", secret},
	}
	for _, tc := range forgedCases {
		_, err := VerifyRemoteSessionToken(tc.sec, tc.token, validScope, baseTime.Add(time.Minute))
		check(t, errors.Is(err, ErrRemoteSessionInvalid), "%s: expected ErrRemoteSessionInvalid, got %v", tc.name, err)
	}

	// Expiry boundary & future skew checks.
	_, err = VerifyRemoteSessionToken(secret, tok, validScope, baseTime.Add(10*time.Minute))
	check(t, errors.Is(err, ErrRemoteSessionExpired) && errors.Is(err, ErrRemoteSessionInvalid),
		"expected ErrRemoteSessionExpired at boundary, got %v", err)
	_, err = VerifyRemoteSessionToken(secret, tok, validScope, baseTime.Add(-2*time.Minute))
	check(t, errors.Is(err, ErrRemoteSessionInvalid), "expected future iat token rejected, got %v", err)

	// Scope mismatch checks.
	wrongScopes := []struct {
		name  string
		scope RemoteSessionScope
	}{
		{"wrong_swarm", RemoteSessionScope{SwarmID: "swm-other", Peer: peer}},
		{"wrong_peer", RemoteSessionScope{SwarmID: "swm-scope-1", Peer: testPeerNum("other", "x")}},
		{"wrong_member", RemoteSessionScope{SwarmID: "swm-scope-1", Peer: peer, MemberName: "ext-worker-2"}},
		{"wrong_role", RemoteSessionScope{SwarmID: "swm-scope-1", Peer: peer, Role: swarm.RoleVerifier}},
		{"wrong_conv", RemoteSessionScope{SwarmID: "swm-scope-1", Peer: peer, ConvID: "conv-other"}},
		{"wrong_host_kind", RemoteSessionScope{SwarmID: "swm-scope-1", Peer: peer, HostKind: "claude"}},
	}
	for _, tc := range wrongScopes {
		_, err := VerifyRemoteSessionToken(secret, tok, tc.scope, baseTime.Add(time.Minute))
		check(t, errors.Is(err, ErrRemoteSessionScopeMismatch) && errors.Is(err, ErrRemoteSessionInvalid),
			"%s: expected ErrRemoteSessionScopeMismatch, got %v", tc.name, err)
	}
}

func TestRemoteControl_EndToEndOpsCorrelationSpillAndRace(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	idA, pubA := mustRCIdentity(t)
	idB, pubB := mustRCIdentity(t)
	peerA, peerB := testPeerNum("rchosta", "a"), testPeerNum("rchostb", "b")

	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)
	mgrA, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(mgrA.Close)

	mgrB, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(mgrB.Close)

	initialSnap, err := mgrB.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Preexisting Host B Swarm",
		GoalPurpose:       "Verify OpSwarmList discovery",
		CoordinatorConvID: "coord-b-preexisting",
	})
	must(t, err)

	epA, epB := startDuplexPair(t, peerA, peerB, "host-a", "host-b")

	brA := startTestBridge(t, epA.client, nil, "", mgrA, FederationOptions{
		DataDir:           t.TempDir(),
		SelfNumber:        peerA,
		DaemonIdentity:    &idA,
		AllowedParentsRaw: peerB + "=" + pubB.ID(),
		HostLabel:         "host-a",
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})
	brB := startTestBridge(t, epB.client, nil, "", mgrB, FederationOptions{
		DataDir:           t.TempDir(),
		SelfNumber:        peerB,
		DaemonIdentity:    &idB,
		AllowedParentsRaw: peerA + "=" + pubA.ID(),
		HostLabel:         "host-b",
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})

	must(t, brA.Federation.SetAllowedOperators(peerB+"="+pubB.ID()))
	must(t, brB.Federation.SetAllowedOperators(peerA+"="+pubA.ID()))
	brA.Federation.SetRemoteControlHostKind("codex")
	brB.Federation.SetRemoteControlHostKind("antigravity")
	brA.Federation.SetRemoteControlTimeout(8 * time.Second)
	brB.Federation.SetRemoteControlTimeout(8 * time.Second)

	// Attach PacketSwarm mesh fetchers for automatic oversized RPC spill.
	pktMesh := NewInMemoryPacketMesh(4)
	nodeA := makeRCPacketNode(t, pktMesh, peerA, idA.Signing)
	nodeB := makeRCPacketNode(t, pktMesh, peerB, idB.Signing)
	pktMesh.ConnectBidirectional(peerA, peerB, &InMemoryMeshLinkOptions{Latency: 1 * time.Millisecond})
	brA.Federation.SetPacketMeshFetcher(nodeA)
	brB.Federation.SetPacketMeshFetcher(nodeB)

	// Keep control traffic on the same ordered event stream as host_hello.
	// Calling HandleRemoteControlOp in a separate goroutine can overtake the
	// final handshake and silently discard the first request.

	// Attach RemoteControlBridge to Host A manager; Host A dials Host B automatically on first call.
	mgrA.SetRemoteControlBridge(brA.Federation)
	bridge := mgrA.RemoteControlBridge()
	check(t, bridge != nil, "expected RemoteControlBridge attached to mgrA")

	// 1. OpSwarmList: discovers lightweight swarm summaries from host B (dials v2 circuit on demand).
	listed, err := bridge.ListRemoteSwarms(ctx, peerB, swarm.RemoteSwarmListRequest{ActiveOnly: true})
	must(t, err)
	check(t, len(listed.Swarms) == 1 && listed.Swarms[0].SwarmID == initialSnap.SwarmID && listed.HostKind == "antigravity",
		"unexpected OpSwarmList result: %+v", listed)

	// 2. OpSwarmInit: initializes new remote swarm and returns scoped coordinator RemoteSessionToken.
	initRes, err := bridge.InitRemoteSwarm(ctx, peerB, swarm.RemoteSwarmInitRequest{
		LocalConvID: "codex-conv-init-1",
		HostKind:    "codex",
		InitRequest: swarm.InitSwarmRequest{
			Title:             "Remote Control Swarm",
			GoalPurpose:       "Execute cross-host tasks",
			CoordinatorConvID: "coord-b-remote-init",
		},
	})
	must(t, err)
	check(t, initRes.SwarmID != "" && initRes.SessionToken != "" && initRes.HostKind == "antigravity",
		"unexpected OpSwarmInit result: %+v", initRes)

	// 3. OpSwarmJoin: enroll external Codex worker into Host B swarm & persist in RemoteAttachmentStore.
	joinRes, err := bridge.JoinRemoteSwarm(ctx, peerB, swarm.JoinExternalMemberRequest{
		SwarmID:      initRes.SwarmID,
		MemberName:   "codex-w1",
		Role:         swarm.RoleWorker,
		HostKind:     "codex",
		RemoteConvID: "codex-conv-w1",
		Brief:        "External Codex execution worker",
	})
	must(t, err)
	check(t, joinRes.SwarmID == initRes.SwarmID && joinRes.SessionToken != "" && joinRes.Member.ComlinkPeer == peerA,
		"unexpected OpSwarmJoin result: %+v", joinRes)

	attStore, err := mgrA.RemoteAttachmentStore()
	must(t, err)
	must(t, attStore.Set(swarm.RemoteAttachment{
		LocalConvID:   "codex-conv-w1",
		SwarmID:       initRes.SwarmID,
		Peer:          peerB,
		RemoteSwarmID: initRes.SwarmID,
		MemberName:    "codex-w1",
		Role:          swarm.RoleWorker,
		SessionToken:  joinRes.SessionToken,
		HostKind:      "codex",
	}))

	// Adversarial SoD check over wire: same external worker cannot join Host B swarm as verifier!
	_, sodErr := bridge.JoinRemoteSwarm(ctx, peerB, swarm.JoinExternalMemberRequest{
		SwarmID:      initRes.SwarmID,
		MemberName:   "codex-rev-spoof",
		Role:         swarm.RoleVerifier,
		HostKind:     "codex",
		PublicID:     joinRes.PublicID,
		RemoteConvID: "codex-conv-rev-spoof",
	})
	check(t, sodErr != nil && strings.Contains(sodErr.Error(), "separation-of-duties"),
		"expected SoD rejection over remote join, got: %v", sodErr)

	// Register custom RPC handler on Host B verifying params round-trip and returning oversized response when requested.
	brB.Federation.SetRemoteControlRPCHandler(func(_ context.Context, _ InboundMessageContext, req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
		var body map[string]any
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &body); err != nil {
				return swarm.RemoteSwarmRPCResult{}, err
			}
		}
		if req.Method == "echo.large" {
			respBlob := strings.Repeat("Z", 88*1024)
			out, _ := json.Marshal(map[string]any{
				"received_len": len(req.Params),
				"echo_tail":    respBlob,
			})
			return swarm.RemoteSwarmRPCResult{SwarmID: req.SwarmID, Method: req.Method, OK: true, Result: out}, nil
		}
		out, _ := json.Marshal(map[string]any{"member": req.MemberName, "echo": body["hello"]})
		return swarm.RemoteSwarmRPCResult{SwarmID: req.SwarmID, Method: req.Method, OK: true, Result: out}, nil
	})

	// 4. OpSwarmRPC: small inline RPC succeeds with valid scoped SessionToken.
	smallRes, err := bridge.CallRemoteSwarmRPC(ctx, peerB, swarm.RemoteSwarmRPCRequest{
		SwarmID:      initRes.SwarmID,
		Method:       "echo.small",
		MemberName:   "codex-w1",
		ConvID:       "codex-conv-w1",
		SessionToken: joinRes.SessionToken,
		Params:       json.RawMessage(`{"hello":"world"}`),
	})
	must(t, err)
	check(t, smallRes.OK && !smallRes.Spilled && bytes.Contains(smallRes.Result, []byte(`"world"`)),
		"unexpected small RPC res: %+v", smallRes)

	// Adversarial RPC check: wrong swarm_id, wrong member_name, or forged token fails closed.
	_, errWrongSwarm := bridge.CallRemoteSwarmRPC(ctx, peerB, swarm.RemoteSwarmRPCRequest{
		SwarmID:      initialSnap.SwarmID,
		Method:       "echo.small",
		SessionToken: joinRes.SessionToken,
		Params:       json.RawMessage(`{}`),
	})
	check(t, errWrongSwarm != nil && strings.Contains(errWrongSwarm.Error(), "scope mismatch"),
		"expected wrong-swarm token scope error, got %v", errWrongSwarm)

	// A fixed suffix can match the generated token. Always change one byte.
	badToken := []byte(joinRes.SessionToken)
	if len(badToken) < 2 {
		t.Fatal("expected a session token with at least two bytes")
	}
	i := len(badToken) - 2
	if badToken[i] == 'X' {
		badToken[i] = 'Y'
	} else {
		badToken[i] = 'X'
	}
	_, errForgedTok := bridge.CallRemoteSwarmRPC(ctx, peerB, swarm.RemoteSwarmRPCRequest{
		SwarmID:      initRes.SwarmID,
		Method:       "echo.small",
		SessionToken: string(badToken),
		Params:       json.RawMessage(`{}`),
	})
	check(t, errForgedTok != nil && strings.Contains(errForgedTok.Error(), "invalid remote session token"),
		"expected forged token error, got %v", errForgedTok)

	// 5. Large OpSwarmRPC params (>80KB) AND large response (>88KB) automatically spill via PacketMeshFetcher.
	largeParamStr := strings.Repeat("X", 80*1024)
	largeParams, _ := json.Marshal(map[string]string{"payload": largeParamStr})
	largeRes, err := bridge.CallRemoteSwarmRPC(ctx, peerB, swarm.RemoteSwarmRPCRequest{
		SwarmID:      initRes.SwarmID,
		Method:       "echo.large",
		MemberName:   "codex-w1",
		ConvID:       "codex-conv-w1",
		SessionToken: joinRes.SessionToken,
		Params:       largeParams,
	})
	must(t, err)
	check(t, largeRes.OK && largeRes.Spilled && largeRes.StreamID != "", "expected spilled RPC response metadata, got %+v", largeRes)
	var largeOut struct {
		ReceivedLen int    `json:"received_len"`
		EchoTail    string `json:"echo_tail"`
	}
	must(t, json.Unmarshal(largeRes.Result, &largeOut))
	check(t, largeOut.ReceivedLen == len(largeParams) && len(largeOut.EchoTail) == 88*1024,
		"spilled RPC lossless roundtrip mismatch: recv=%d tail=%d", largeOut.ReceivedLen, len(largeOut.EchoTail))

	// Adversarial oversized RPC without PacketMeshFetcher attached fails closed with ErrPacketSpillUnavailable.
	brA.Federation.SetPacketMeshFetcher(nil)
	_, noMeshErr := bridge.CallRemoteSwarmRPC(ctx, peerB, swarm.RemoteSwarmRPCRequest{
		SwarmID:      initRes.SwarmID,
		Method:       "echo.large",
		SessionToken: joinRes.SessionToken,
		Params:       largeParams,
	})
	check(t, errors.Is(noMeshErr, ErrPacketSpillUnavailable), "expected ErrPacketSpillUnavailable, got %v", noMeshErr)
	brA.Federation.SetPacketMeshFetcher(nodeA)

	// 6. OpMemberWake: Host B wakes Host A attached member validating persisted attachment SessionToken.
	wakeCh := make(chan swarm.MemberWakeNotification, 4)
	brA.Federation.SetRemoteControlWakeHandler(func(_ context.Context, _ InboundMessageContext, wake swarm.MemberWakeNotification) error {
		wakeCh <- wake
		return nil
	})
	must(t, brB.Federation.WakeRemoteMember(ctx, peerA, swarm.MemberWakeNotification{
		SwarmID:      initRes.SwarmID,
		MemberName:   "codex-w1",
		HostKind:     "codex",
		Seq:          7,
		Reason:       "task_ready",
		ActionPrompt: "Claim task t-remote-1",
		Urgent:       true,
		SessionToken: joinRes.SessionToken,
	}))
	gotWake := mustRecv(t, wakeCh, 4*time.Second, "OpMemberWake notification")
	check(t, gotWake.SwarmID == initRes.SwarmID && gotWake.ConvID == "codex-conv-w1" && gotWake.MemberName == "codex-w1" && gotWake.Seq == 7,
		"unexpected OpMemberWake notification: %+v", gotWake)

	// Tampered or missing wake SessionToken rejected in HandleRemoteControlOp when attachment requires a token.
	badWakeOp, err := encodeRemoteControlOp(OpMemberWake, "bad-wake-1", "bad-wake-1", initRes.SwarmID, "codex-w1", "codex-conv-w1", MemberWakeOpPayload{
		Notification: swarm.MemberWakeNotification{
			SwarmID:      initRes.SwarmID,
			MemberName:   "codex-w1",
			SessionToken: "nst1.tampered.sig",
		},
	})
	must(t, err)
	ib, _ := brA.Federation.CircuitInfo(peerB)
	errBadWake := brA.Federation.HandleRemoteControlOp(ctx, peerB, ib.CallID, 512, badWakeOp)
	check(t, errors.Is(errBadWake, ErrRemoteSessionInvalid), "expected bad wake token rejected, got %v", errBadWake)

	emptyWakeOp, err := encodeRemoteControlOp(OpMemberWake, "bad-wake-empty", "bad-wake-empty", initRes.SwarmID, "codex-w1", "codex-conv-w1", MemberWakeOpPayload{
		Notification: swarm.MemberWakeNotification{
			SwarmID:    initRes.SwarmID,
			MemberName: "codex-w1",
		},
	})
	must(t, err)
	errEmptyWake := brA.Federation.HandleRemoteControlOp(ctx, peerB, ib.CallID, 512, emptyWakeOp)
	check(t, errors.Is(errEmptyWake, ErrRemoteSessionInvalid), "expected empty wake token rejected when attachment holds token, got %v", errEmptyWake)

	// Unsolicited response frame rejected cleanly without correlation crash.
	ia, _ := brA.Federation.CircuitInfo(peerB)
	unsolicited, err := encodeRemoteControlOp(OpSwarmRPCResp, "unsol-1", "unknown-req-id", initRes.SwarmID, "", "", SwarmRPCRespPayload{
		RequestID: "unknown-req-id",
		OK:        true,
	})
	must(t, err)
	errUnsol := brA.Federation.HandleRemoteControlOp(ctx, peerB, ia.CallID, 256, unsolicited)
	check(t, errors.Is(errUnsol, ErrRemoteControlCorrelation), "expected ErrRemoteControlCorrelation, got %v", errUnsol)

	// 7. Concurrent request/response correlation race test.
	var wg sync.WaitGroup
	var completed atomic.Int32
	for g := range 12 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			tag := fmt.Sprintf("conc-%d", idx)
			p, _ := json.Marshal(map[string]string{"hello": tag})
			res, rErr := bridge.CallRemoteSwarmRPC(ctx, peerB, swarm.RemoteSwarmRPCRequest{
				SwarmID:      initRes.SwarmID,
				Method:       "echo.small",
				MemberName:   "codex-w1",
				ConvID:       "codex-conv-w1",
				SessionToken: joinRes.SessionToken,
				Params:       p,
			})
			if rErr != nil {
				t.Errorf("concurrent RPC %s failed: %v", tag, rErr)
				return
			}
			var decoded map[string]string
			if uErr := json.Unmarshal(res.Result, &decoded); uErr != nil || decoded["echo"] != tag {
				t.Errorf("concurrent RPC %s correlation mismatch: decoded=%v err=%v", tag, decoded, uErr)
				return
			}
			completed.Add(1)
		}(g)
	}
	wg.Wait()
	check(t, completed.Load() == 12, "expected 12 correlated concurrent RPCs, got %d", completed.Load())
}

func TestRemoteControl_WakeRemoteMemberAttachesHubSessionToken(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	idA, pubA := mustRCIdentity(t)
	idB, pubB := mustRCIdentity(t)
	peerA, peerB := testPeerNum("wakea", "1"), testPeerNum("wakeb", "2")

	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)
	mgrA, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(mgrA.Close)

	mgrB, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(mgrB.Close)

	epA, epB := startDuplexPair(t, peerA, peerB, "codex-host", "agy-hub")
	brA := startTestBridge(t, epA.client, nil, "", mgrA, FederationOptions{
		DataDir:           t.TempDir(),
		SelfNumber:        peerA,
		DaemonIdentity:    &idA,
		AllowedParentsRaw: peerB + "=" + pubB.ID(),
		HostLabel:         "codex-host",
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})
	brB := startTestBridge(t, epB.client, nil, "", mgrB, FederationOptions{
		DataDir:           t.TempDir(),
		SelfNumber:        peerB,
		DaemonIdentity:    &idB,
		AllowedParentsRaw: peerA + "=" + pubA.ID(),
		HostLabel:         "agy-hub",
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})

	must(t, brA.Federation.SetAllowedOperators(peerB+"="+pubB.ID()))
	must(t, brB.Federation.SetAllowedOperators(peerA+"="+pubA.ID()))
	brA.Federation.SetRemoteControlHostKind("codex")
	brB.Federation.SetRemoteControlHostKind("antigravity")
	brA.Federation.SetRemoteControlTimeout(8 * time.Second)
	brB.Federation.SetRemoteControlTimeout(8 * time.Second)

	// Keep control traffic on the same ordered event stream as host_hello.
	// Calling HandleRemoteControlOp in a separate goroutine can overtake the
	// final handshake and silently discard the first request.

	mgrA.SetRemoteControlBridge(brA.Federation)
	bridge := mgrA.RemoteControlBridge()

	// 1. Init remote swarm on Hub (mints & records coordinator SessionToken).
	initRes, err := bridge.InitRemoteSwarm(ctx, peerB, swarm.RemoteSwarmInitRequest{
		LocalConvID: "codex-init-conv",
		HostKind:    "codex",
		InitRequest: swarm.InitSwarmRequest{
			Title:             "Wake Token Attachment Swarm",
			GoalPurpose:       "Verify Hub OpMemberWake SessionToken caching",
			CoordinatorConvID: "hub-coord-conv",
		},
	})
	must(t, err)
	check(t, initRes.SwarmID != "" && initRes.SessionToken != "", "unexpected OpSwarmInit result: %+v", initRes)

	// 2. Join remote worker into Hub swarm (mints & records worker SessionToken).
	joinRes, err := bridge.JoinRemoteSwarm(ctx, peerB, swarm.JoinExternalMemberRequest{
		SwarmID:      initRes.SwarmID,
		MemberName:   "Codex-Wake-1",
		Role:         swarm.RoleWorker,
		HostKind:     "codex",
		RemoteConvID: "codex-wake-conv",
		Brief:        "External worker awaiting Hub OpMemberWake",
	})
	must(t, err)
	check(t, joinRes.SessionToken != "", "expected non-empty join SessionToken")

	attStore, err := mgrA.RemoteAttachmentStore()
	must(t, err)
	must(t, attStore.Set(swarm.RemoteAttachment{
		LocalConvID:   "codex-init-conv",
		SwarmID:       initRes.SwarmID,
		Peer:          peerB,
		RemoteSwarmID: initRes.SwarmID,
		MemberName:    swarm.RoleCoordinator,
		Role:          swarm.RoleCoordinator,
		SessionToken:  initRes.SessionToken,
		HostKind:      "codex",
	}))
	must(t, attStore.Set(swarm.RemoteAttachment{
		LocalConvID:   "codex-wake-conv",
		SwarmID:       initRes.SwarmID,
		Peer:          peerB,
		RemoteSwarmID: initRes.SwarmID,
		MemberName:    "Codex-Wake-1",
		Role:          swarm.RoleWorker,
		SessionToken:  joinRes.SessionToken,
		HostKind:      "codex",
	}))

	wakeCh := make(chan swarm.MemberWakeNotification, 8)
	brA.Federation.SetRemoteControlWakeHandler(func(_ context.Context, _ InboundMessageContext, wake swarm.MemberWakeNotification) error {
		wakeCh <- wake
		return nil
	})

	// 3. Hub wakes worker with empty SessionToken & mixed-case/@-prefixed member name.
	must(t, brB.Federation.WakeRemoteMember(ctx, peerA, swarm.MemberWakeNotification{
		SwarmID:      initRes.SwarmID,
		MemberName:   " @codex-wake-1 ",
		HostKind:     "codex",
		Seq:          11,
		Reason:       "mention_wake",
		ActionPrompt: "Handle board mention",
	}))
	gotWorkerWake := mustRecv(t, wakeCh, 4*time.Second, "worker OpMemberWake after join")
	check(t, gotWorkerWake.SessionToken == joinRes.SessionToken && gotWorkerWake.ConvID == "codex-wake-conv",
		"expected Hub-attached join token & matched convID, got %+v", gotWorkerWake)

	// 4. ConvID fallback when MemberName is omitted in WakeRemoteMember.
	must(t, brB.Federation.WakeRemoteMember(ctx, peerA, swarm.MemberWakeNotification{
		SwarmID:      initRes.SwarmID,
		ConvID:       "codex-wake-conv",
		HostKind:     "codex",
		Seq:          12,
		Reason:       "conv_fallback_wake",
		ActionPrompt: "Fallback conv wake",
	}))
	gotConvFallbackWake := mustRecv(t, wakeCh, 4*time.Second, "convID fallback OpMemberWake")
	check(t, gotConvFallbackWake.SessionToken == joinRes.SessionToken && gotConvFallbackWake.Seq == 12,
		"expected convID fallback to attach join token, got %+v", gotConvFallbackWake)

	// 5. Coordinator wake with empty SessionToken attaches OpSwarmInit minted token.
	must(t, brB.Federation.WakeRemoteMember(ctx, peerA, swarm.MemberWakeNotification{
		SwarmID:      initRes.SwarmID,
		MemberName:   swarm.RoleCoordinator,
		HostKind:     "codex",
		Seq:          13,
		Reason:       "coord_init_wake",
		ActionPrompt: "Review swarm status",
	}))
	gotInitWake := mustRecv(t, wakeCh, 4*time.Second, "coordinator OpMemberWake after init")
	check(t, gotInitWake.SessionToken == initRes.SessionToken && gotInitWake.ConvID == "codex-init-conv",
		"expected Hub-attached init token & convID, got %+v", gotInitWake)

	// 6. Evict Hub session cache, execute verified OpSwarmRPC to refresh it, and wake again.
	stB := getPeerRemoteControlState(brB.Federation.PeerSessions, false)
	check(t, stB != nil, "expected Hub remote control state")
	stB.mu.Lock()
	clear(stB.mintedSessions)
	stB.mu.Unlock()
	check(t, brB.Federation.PeerSessions.lookupMintedRemoteSession(peerA, initRes.SwarmID, "Codex-Wake-1", "codex-wake-conv") == "",
		"expected cleared session cache before RPC refresh")

	brB.Federation.SetRemoteControlRPCHandler(func(_ context.Context, _ InboundMessageContext, req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
		return swarm.RemoteSwarmRPCResult{SwarmID: req.SwarmID, Method: req.Method, OK: true, Result: json.RawMessage(`{"refreshed":true}`)}, nil
	})
	rpcRes, err := bridge.CallRemoteSwarmRPC(ctx, peerB, swarm.RemoteSwarmRPCRequest{
		SwarmID:      initRes.SwarmID,
		Method:       "test.refresh",
		MemberName:   "Codex-Wake-1",
		ConvID:       "codex-wake-conv",
		SessionToken: joinRes.SessionToken,
		Params:       json.RawMessage(`{}`),
	})
	must(t, err)
	check(t, rpcRes.OK, "expected verified RPC ok")

	must(t, brB.Federation.WakeRemoteMember(ctx, peerA, swarm.MemberWakeNotification{
		SwarmID:      initRes.SwarmID,
		MemberName:   "Codex-Wake-1",
		ConvID:       "codex-wake-conv",
		Seq:          14,
		Reason:       "post_rpc_refresh",
		ActionPrompt: "Resume post-RPC",
	}))
	gotRefreshedWake := mustRecv(t, wakeCh, 4*time.Second, "OpMemberWake after OpSwarmRPC refresh")
	check(t, gotRefreshedWake.SessionToken == joinRes.SessionToken && gotRefreshedWake.Seq == 14,
		"expected refreshed session token attached after verified RPC, got %+v", gotRefreshedWake)

	// 7. Expired cache entries are ignored and pruned on subsequent insert.
	stB.mu.Lock()
	stB.mintedSessions[rcMintedMemberKey(peerA, initRes.SwarmID, "expired-member")] = mintedRemoteSession{
		token:     "nst1.expired.tok",
		expiresAt: time.Now().UTC().Add(-time.Minute),
	}
	stB.mu.Unlock()
	check(t, brB.Federation.PeerSessions.lookupMintedRemoteSession(peerA, initRes.SwarmID, "expired-member", "") == "",
		"expected expired session lookup to return empty")
	stB.mu.Lock()
	stB.mintedSessions[rcMintedMemberKey(peerA, initRes.SwarmID, "expired-stale-2")] = mintedRemoteSession{
		token:     "nst1.expired.stale2",
		expiresAt: time.Now().UTC().Add(-2 * time.Minute),
	}
	stB.mu.Unlock()
	brB.Federation.PeerSessions.recordMintedRemoteSession(peerA, initRes.SwarmID, "fresh-member", "fresh-conv", "nst1.fresh.tok", time.Now().UTC().Add(time.Hour))
	stB.mu.Lock()
	_, staleExists := stB.mintedSessions[rcMintedMemberKey(peerA, initRes.SwarmID, "expired-stale-2")]
	stB.mu.Unlock()
	check(t, !staleExists, "expected expired entry pruned during insert")

	// 8. Inbound HandleRemoteControlOp remains strictly fail-closed on empty or forged SessionToken.
	infoB, _ := brA.Federation.CircuitInfo(peerB)
	for _, tc := range []struct {
		name string
		tok  string
	}{
		{"empty_token", ""},
		{"forged_token", "nst1.forged.signature"},
	} {
		opMsg, mErr := encodeRemoteControlOp(OpMemberWake, "fc-"+tc.name, "fc-"+tc.name, initRes.SwarmID, "Codex-Wake-1", "codex-wake-conv", MemberWakeOpPayload{
			Notification: swarm.MemberWakeNotification{
				SwarmID:      initRes.SwarmID,
				MemberName:   "Codex-Wake-1",
				ConvID:       "codex-wake-conv",
				Seq:          99,
				SessionToken: tc.tok,
			},
		})
		must(t, mErr)
		fcErr := brA.Federation.HandleRemoteControlOp(ctx, peerB, infoB.CallID, 512, opMsg)
		check(t, errors.Is(fcErr, ErrRemoteSessionInvalid), "%s: expected ErrRemoteSessionInvalid, got %v", tc.name, fcErr)
	}
}
