package comlinkbridge

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestIsAllowedOperatorRead_StrictAllowlist(t *testing.T) {
	t.Parallel()

	allowed := []struct {
		method string
		params string
	}{
		{"nex_swarm_status", `{"swarm_id":"swm-1"}`},
		{"nex_board_read", `{"swarm_id":"swm-1"}`},
		{"nex_artifact_read", `{"swarm_id":"swm-1","task_name":"t1"}`},
		{"nex_proof_export", `{"swarm_id":"swm-1"}`},
		{"nex_blackboard_query", `{"swarm_id":"swm-1"}`},
		{"nex_federation_peers", `{}`},
		{"nex_workspace", `{"action":"status"}`},
		{"nex_workspace", `{"Action":"STATUS"}`},
		{"nex_worker_manage", `{"action":"models"}`},
		{" nex_worker_manage ", `{"action":" Models "}`},
		{"nex_inbox", `{"action":"list"}`},
		{"nex_inbox", `{"action":"get","question_id":"q-1"}`},
	}
	for _, tc := range allowed {
		if !IsAllowedOperatorRead(tc.method, json.RawMessage(tc.params)) {
			t.Fatalf("expected IsAllowedOperatorRead(%q, %s) == true", tc.method, tc.params)
		}
	}

	denied := []struct {
		name   string
		method string
		params string
	}{
		{"empty_method", "", `{}`},
		{"nex_inbox_answer", "nex_inbox", `{"action":"answer","question_id":"q-1","revision":"r1","answer":"yes"}`},
		{"nex_inbox_empty", "nex_inbox", `{}`},
		{"nex_inbox_conflicting", "nex_inbox", `{"action":"list","Action":"answer"}`},
		{"nex_decision_eval", "nex_decision_eval", `{"question":"test"}`},
		{"nex_swarm_init", "nex_swarm_init", `{"goal_purpose":"p"}`},
		{"nex_task_create", "nex_task_create", `{"name":"t1"}`},
		{"nex_work_report", "nex_work_report", `{}`},
		{"nex_board_post", "nex_board_post", `{"text":"hi"}`},
		{"nex_blackboard_put", "nex_blackboard_put", `{}`},
		{"nex_workspace_join", "nex_workspace", `{"action":"join"}`},
		{"nex_workspace_empty", "nex_workspace", `{}`},
		{"nex_workspace_no_params", "nex_workspace", ``},
		{"nex_workspace_invalid_json", "nex_workspace", `{bad`},
		{"nex_workspace_nonstring_action", "nex_workspace", `{"action":123}`},
		{"nex_workspace_conflicting_case", "nex_workspace", `{"action":"status","Action":"join"}`},
		{"nex_worker_manage_spawn", "nex_worker_manage", `{"action":"spawn"}`},
		{"nex_worker_manage_prune", "nex_worker_manage", `{"action":"prune"}`},
		{"nex_worker_manage_empty", "nex_worker_manage", `{}`},
		{"nex_worker_manage_conflicting", "nex_worker_manage", `{"action":"models","ACTION":"kill"}`},
	}
	for _, tc := range denied {
		if IsAllowedOperatorRead(tc.method, json.RawMessage(tc.params)) {
			t.Fatalf("%s: expected IsAllowedOperatorRead(%q, %s) == false", tc.name, tc.method, tc.params)
		}
	}
}

func TestOperatorRead_AllowlistKeyPinAndRejectsDisallowedWireOp(t *testing.T) {
	isolateComlinkEnv(t)
	t.Setenv(EnvAllowedOperators, "")
	t.Setenv(EnvOperatorsInheritParents, "")

	opPeer := testPeerNum("op11", "1")
	roguePeer := testPeerNum("rg22", "2")
	_, opPub := mustRCIdentity(t)
	_, roguePub := mustRCIdentity(t)

	fed := newTestFedBridge(t, nil, nil, FederationOptions{})
	must(t, fed.SetAllowedOperators(opPeer+"="+opPub.ID()))

	var called atomic.Int64
	fed.SetOperatorReadHandler(func(_ context.Context, _ InboundMessageContext, req OperatorReadRequest) (OperatorReadResult, error) {
		called.Add(1)
		return OperatorReadResult{OK: true, SwarmID: req.SwarmID, Method: req.Method, Result: json.RawMessage(`{"ok":true}`)}, nil
	})

	// 1. Seed verified v2 circuit with wrong pubkey -> pin mismatch rejected.
	seedCircuitState(fed, opPeer, "call-pin-bad", CircuitOnline, ComlinkProtoV2, true, HostCapacity{})
	fed.mu.Lock()
	fed.circuits[opPeer].peerPub = &roguePub
	fed.circuits[opPeer].peerPubID = roguePub.ID()
	fed.mu.Unlock()

	okMsg, err := encodeRemoteControlOp(OpOperatorRead, "msg-op-badpin", "req-op-badpin", "swm-1", "", "", OperatorReadOpPayload{
		RequestID: "req-op-badpin",
		SwarmID:   "swm-1",
		Method:    "nex_swarm_status",
		Params:    json.RawMessage(`{"swarm_id":"swm-1"}`),
	})
	must(t, err)
	err = fed.HandleRemoteControlOp(context.Background(), opPeer, "call-pin-bad", 256, okMsg)
	check(t, errors.Is(err, ErrOperatorNotAllowed), "expected ErrOperatorNotAllowed on key pin mismatch, got %v", err)

	// 2. Rogue peer not in allowlist rejected.
	seedCircuitState(fed, roguePeer, "call-rogue", CircuitOnline, ComlinkProtoV2, true, HostCapacity{})
	fed.mu.Lock()
	fed.circuits[roguePeer].peerPub = &roguePub
	fed.circuits[roguePeer].peerPubID = roguePub.ID()
	fed.mu.Unlock()
	err = fed.HandleRemoteControlOp(context.Background(), roguePeer, "call-rogue", 256, okMsg)
	check(t, errors.Is(err, ErrOperatorNotAllowed), "expected ErrOperatorNotAllowed for unallowlisted peer, got %v", err)

	// 3. Verified allowlisted peer issuing non-allowlisted nex_decision_eval or mutating workspace action fails closed.
	fed.mu.Lock()
	fed.circuits[opPeer].peerPub = &opPub
	fed.circuits[opPeer].peerPubID = opPub.ID()
	fed.mu.Unlock()

	for _, bad := range []struct {
		method string
		params string
	}{
		{"nex_decision_eval", `{}`},
		{"nex_workspace", `{"action":"join"}`},
	} {
		badMsg, merr := encodeRemoteControlOp(OpOperatorRead, "msg-deny-"+bad.method, "req-deny-"+bad.method, "swm-1", "", "", OperatorReadOpPayload{
			RequestID: "req-deny-" + bad.method,
			SwarmID:   "swm-1",
			Method:    bad.method,
			Params:    json.RawMessage(bad.params),
		})
		must(t, merr)
		err = fed.HandleRemoteControlOp(context.Background(), opPeer, "call-pin-bad", 256, badMsg)
		check(t, errors.Is(err, ErrOperatorReadDenied), "expected ErrOperatorReadDenied for %s, got %v", bad.method, err)
	}
	check(t, called.Load() == 0, "handler must never run for rejected/denied OpOperatorRead (got %d calls)", called.Load())
}

func TestOperatorRead_SwarmsNilAutoPacketMeshAndLargeSpill(t *testing.T) {
	isolateComlinkEnv(t)
	t.Setenv(EnvAllowedOperators, "")
	t.Setenv(EnvOperatorsInheritParents, "")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	peerA := testPeerNum("opra", "a")
	peerB := testPeerNum("oprb", "b")
	idA, pubA := mustRCIdentity(t)
	idB, pubB := mustRCIdentity(t)

	epA, epB := startDuplexPair(t, peerA, peerB, "operator-relay", "daemon-host")

	// Start BOTH bridges with swarms == nil and WITHOUT manual SetPacketMeshFetcher/SetPacketRouter.
	// Use ONLY AllowedOperators on brB (NO AllowedParentsRaw / AllowedWorkersRaw / WorkspacePeersRaw)
	// to prove operator-only allowlist + key pinning works end-to-end across ring/host_hello/OpOperatorRead.
	brA := startTestBridge(t, epA.client, nil, "", nil, FederationOptions{
		DataDir:         t.TempDir(),
		SelfNumber:      peerA,
		DaemonIdentity:  &idA,
		HostLabel:       "operator-relay",
		RedialBaseDelay: 10 * time.Millisecond,
		RedialMaxDelay:  30 * time.Millisecond,
	})
	brB := startTestBridge(t, epB.client, nil, "", nil, FederationOptions{
		DataDir:         t.TempDir(),
		SelfNumber:      peerB,
		DaemonIdentity:  &idB,
		HostLabel:       "daemon-host",
		RedialBaseDelay: 10 * time.Millisecond,
		RedialMaxDelay:  30 * time.Millisecond,
	})

	must(t, brB.Federation.SetAllowedOperators(peerA+"="+pubA.ID()))
	brA.Federation.SetRemoteControlTimeout(10 * time.Second)
	brB.Federation.SetRemoteControlTimeout(10 * time.Second)

	brB.SetOperatorReadHandler(func(_ context.Context, meta InboundMessageContext, req OperatorReadRequest) (OperatorReadResult, error) {
		check(t, meta.PeerNumber == peerA && meta.PeerPubID == pubA.ID(), "unexpected meta: %+v", meta)
		var args map[string]any
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &args); err != nil {
				return OperatorReadResult{}, err
			}
		}
		if pad, _ := args["pad"].(string); len(pad) > 0 {
			bigResp := strings.Repeat("R", 80*1024)
			raw, _ := json.Marshal(map[string]any{
				"pad_len": len(pad),
				"payload": bigResp,
			})
			return OperatorReadResult{SwarmID: req.SwarmID, Method: req.Method, OK: true, Result: raw}, nil
		}
		raw, _ := json.Marshal(map[string]any{"method": req.Method, "swarm_id": req.SwarmID})
		return OperatorReadResult{SwarmID: req.SwarmID, Method: req.Method, OK: true, Result: raw}, nil
	})
	check(t, brB.Federation.PacketMeshFetcher() != nil, "expected default PacketMeshFetcher when swarms == nil (B)")
	check(t, brB.Federation.PacketRouter() != nil, "expected default PacketRouter when swarms == nil (B)")

	// 1. Small inline allowlisted OpOperatorRead (nex_federation_peers requires no swarm_id).
	smallRes, err := brA.CallRemoteOperatorRead(ctx, peerB, OperatorReadRequest{
		Method: "nex_federation_peers",
		Params: json.RawMessage(`{}`),
	})
	must(t, err)
	check(t, smallRes.OK && !smallRes.Spilled, "unexpected small result: %+v", smallRes)
	check(t, brA.Federation.PacketMeshFetcher() != nil, "expected default PacketMeshFetcher when swarms == nil (A)")
	check(t, brA.Federation.PacketRouter() != nil, "expected default PacketRouter when swarms == nil (A)")

	// Operator-only peer (not in ALLOWED_PARENTS) must still be rejected for parent ops like OpTaskDispatch.
	parentDispatched := false
	brB.Federation.mu.Lock()
	brB.Federation.hooks.OnTaskDispatch = func(context.Context, InboundMessageContext, remoteOpMessage) error {
		parentDispatched = true
		return nil
	}
	brB.Federation.mu.Unlock()
	infoB, okB := brB.Federation.CircuitInfo(peerA)
	check(t, okB && infoB.HelloVerified, "expected verified v2 circuit on B for operator peer")
	brB.Federation.handleInboundParentOp(ctx, peerA, infoB.CallID, remoteOpMessage{
		NectereOp:    OpTaskDispatch,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "msg-op-parent-deny",
		SwarmID:      "swm-1",
		MemberName:   "w1",
		TaskName:     "t1",
	})
	check(t, !parentDispatched, "operator-only peer must NOT execute parent OpTaskDispatch")

	// 2. Oversized >44 KiB request AND >44 KiB response spill/reassembly over default PacketMeshFetcher with swarms == nil.
	largeParams, _ := json.Marshal(map[string]any{
		"swarm_id": "swm-spill-nil",
		"pad":      strings.Repeat("Q", 60*1024),
	})
	largeRes, err := brA.CallRemoteOperatorRead(ctx, peerB, OperatorReadRequest{
		SwarmID: "swm-spill-nil",
		Method:  "nex_board_read",
		Params:  largeParams,
	})
	must(t, err)
	check(t, largeRes.OK && largeRes.Spilled && largeRes.StreamID != "", "expected spilled large result, got OK=%v Spilled=%v StreamID=%q", largeRes.OK, largeRes.Spilled, largeRes.StreamID)

	var decoded struct {
		PadLen  int    `json:"pad_len"`
		Payload string `json:"payload"`
	}
	must(t, json.Unmarshal(largeRes.Result, &decoded))
	check(t, decoded.PadLen == 60*1024 && len(decoded.Payload) == 80*1024,
		"spilled roundtrip mismatch: pad_len=%d payload_len=%d", decoded.PadLen, len(decoded.Payload))

	// 3. Disallowed method rejected fail-closed client-side too.
	_, denyErr := brA.CallRemoteOperatorRead(ctx, peerB, OperatorReadRequest{
		SwarmID: "swm-spill-nil",
		Method:  "nex_decision_eval",
		Params:  json.RawMessage(`{}`),
	})
	check(t, errors.Is(denyErr, ErrOperatorReadDenied), "expected ErrOperatorReadDenied, got %v", denyErr)

	// Unused in operator-only flow above; keep pubB verification clean.
	_ = pubB
}

func TestOperatorRead_FakeHandsetHelper(t *testing.T) {
	if os.Getenv("NECTERE_TEST_FAKE_HANDSET") != "1" {
		return
	}
	selfNum := os.Getenv("NECTERE_TEST_FAKE_HANDSET_NUM")
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var req struct {
			ID     *int64          `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if json.Unmarshal([]byte(line), &req) != nil || req.ID == nil {
			continue
		}
		var result any
		switch req.Method {
		case "initialize":
			result = map[string]any{
				"protocolVersion": "2025-06-18",
				"capabilities": map[string]any{
					"experimental": map[string]any{
						EventCapability:    map[string]int{"version": EventVersion},
						OutcomesCapability: map[string]int{"version": OutcomesVersion},
					},
				},
			}
		case "tools/call":
			var p struct {
				Name string `json:"name"`
			}
			_ = json.Unmarshal(req.Params, &p)
			if p.Name == "register" {
				result = map[string]any{
					"structuredContent": map[string]any{
						"number":    selfNum,
						"max_calls": 16,
					},
				}
			} else {
				result = map[string]any{"structuredContent": map[string]any{"ok": true}}
			}
		default:
			result = map[string]any{}
		}
		resp, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      *req.ID,
			"result":  result,
		})
		_, _ = fmt.Fprintln(os.Stdout, string(resp))
	}
	os.Exit(0)
}

func TestOperatorRead_ComlinkStartSwarmsNilAutoPacketMesh(t *testing.T) {
	isolateComlinkEnv(t)
	exe, err := os.Executable()
	must(t, err)

	tmpDir := t.TempDir()
	stateDir := filepath.Join(tmpDir, "state")
	must(t, os.MkdirAll(stateDir, 0o700))

	selfNum := testPeerNum("startnil", "s")
	t.Setenv("NECTERE_TEST_FAKE_HANDSET", "1")
	t.Setenv("NECTERE_TEST_FAKE_HANDSET_NUM", selfNum)

	wrapper := filepath.Join(tmpDir, "fake-handset.sh")
	script := fmt.Sprintf("#!/bin/sh\nexec %q -test.v=false -test.run=^TestOperatorRead_FakeHandsetHelper$\n", exe)
	must(t, os.WriteFile(wrapper, []byte(script), 0o700))

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	br, err := Start(ctx, Config{
		HandsetBinary: wrapper,
		StateDir:      stateDir,
		DataDir:       stateDir,
		MaxCalls:      16,
		HostLabel:     "relay-start-nil",
	}, nil)
	must(t, err)
	defer br.Close()

	check(t, br.Number == selfNum, "Start Number=%q want %q", br.Number, selfNum)
	check(t, br.Federation.PacketMeshFetcher() != nil, "comlinkbridge.Start(..., nil) must attach PacketMeshFetcher")
	check(t, br.Federation.PacketRouter() != nil, "comlinkbridge.Start(..., nil) must attach PacketRouter")
}
