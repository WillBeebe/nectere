package comlinkbridge

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func seedAutoRoutingCircuit(f *FederationBridge, peerNum, callID string, capInfo HostCapacity) {
	seedCircuit(f, peerNum, callID, ComlinkProtoV2, true, cloneHostCapacity(capInfo))
}

func startCustomDialHandset(t *testing.T, selfNumber string, onDial func(id int64, writeJSON func(any)) bool) *Client {
	t.Helper()
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	var writeMu sync.Mutex
	writeJSON := func(v any) {
		raw, _ := json.Marshal(v)
		writeMu.Lock()
		_, _ = s2cW.Write(append(raw, '\n'))
		writeMu.Unlock()
	}
	go func() {
		defer s2cW.Close()
		sc := bufio.NewScanner(c2sR)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		for sc.Scan() {
			var req struct {
				ID     *int64          `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil || req.ID == nil {
				continue
			}
			if req.Method == "initialize" {
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": *req.ID, "result": map[string]any{
					"protocolVersion": "2025-06-18",
					"capabilities":    map[string]any{"experimental": map[string]any{EventCapability: map[string]int{"version": EventVersion}}},
				}})
				continue
			}
			if req.Method == "tools/call" {
				var tc struct {
					Name      string         `json:"name"`
					Arguments map[string]any `json:"arguments"`
				}
				_ = json.Unmarshal(req.Params, &tc)
				if tc.Name == "dial" && onDial != nil && onDial(*req.ID, writeJSON) {
					continue
				}
				if tc.Name == "register" {
					writeJSON(map[string]any{"jsonrpc": "2.0", "id": *req.ID, "result": map[string]any{"structuredContent": map[string]any{"number": selfNumber, "max_calls": 32}}})
					continue
				}
				if tc.Name == "hangup" && onDial != nil {
					if cid, _ := tc.Arguments["call"].(string); cid != "" {
						onDial(-1, func(any) {}) // hook notified via closure if needed
					}
				}
				writeJSON(map[string]any{"jsonrpc": "2.0", "id": *req.ID, "result": map[string]any{"structuredContent": map[string]any{"ok": true, "sent": true}}})
			}
		}
	}()
	cl, err := ConnectPipes(context.Background(), s2cR, c2sW, ClientOptions{})
	must(t, err)
	t.Cleanup(func() { cl.Close(); _ = c2sR.Close() })
	return cl
}

func startDialFailHandset(t *testing.T, selfNumber string, failDial *atomic.Bool) (*Client, *atomic.Int32) {
	t.Helper()
	var dialCalls, nextCall atomic.Int32
	cl := startCustomDialHandset(t, selfNumber, func(id int64, writeJSON func(any)) bool {
		if id < 0 {
			return false
		}
		dialCalls.Add(1)
		if failDial.Load() {
			writeJSON(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": -32000, "message": "max_calls exhausted"}})
			return true
		}
		cid := fmt.Sprintf("%064x", 0xBEEF00+int(nextCall.Add(1)))
		writeJSON(map[string]any{"jsonrpc": "2.0", "id": id, "result": map[string]any{"structuredContent": map[string]any{"call": cid}}})
		return true
	})
	return cl, &dialCalls
}

func TestAutoRouting_FailClosedOnEmptyNilAndUnverifiedPeers(t *testing.T) {
	var nilFed *FederationBridge
	var nilBridge *Bridge
	for _, tc := range []struct {
		name   string
		sel    func(PeerSelectionRequest) (string, bool)
		pick   func(string) (string, HostCapacity, bool)
		dual   func() bool
		bind   func(string, string) error
		ensure func(context.Context, string) (string, error)
	}{
		{"nil_fed", nilFed.SelectBestRemotePeer, nilFed.PickHostForTask, nilFed.DualLaneEnabled, nilFed.BindBulkCall, nilFed.EnsureDualLaneBulkCall},
		{"nil_bridge", nilBridge.SelectBestRemotePeer, nilBridge.PickHostForTask, nilBridge.DualLaneEnabled, nilBridge.BindBulkCall, nilBridge.EnsureDualLaneBulkCall},
	} {
		p, ok := tc.sel(PeerSelectionRequest{TargetFamily: "google"})
		check(t, !ok && p == "", "%s SelectBestRemotePeer = (%q,%v)", tc.name, p, ok)
		p, _, ok = tc.pick("google")
		check(t, !ok && p == "", "%s PickHostForTask = (%q,%v)", tc.name, p, ok)
		check(t, !tc.dual(), "%s DualLaneEnabled", tc.name)
		check(t, tc.bind(syntheticPeerNumber(1), "call-b") != nil, "%s BindBulkCall", tc.name)
		_, err := tc.ensure(context.Background(), syntheticPeerNumber(1))
		check(t, err != nil, "%s EnsureDualLaneBulkCall", tc.name)
	}

	selfNum := syntheticPeerNumber(99)
	fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: selfNum})
	p, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{PreferredRole: "verifier_farm"})
	check(t, !ok && p == "", "empty circuits SelectBestRemotePeer")
	p, _, ok = fed.PickHostForTask("anthropic")
	check(t, !ok && p == "", "empty circuits PickHostForTask")

	for _, emptyPeer := range []string{"", "   "} {
		check(t, fed.BindBulkCall(emptyPeer, "call-b") != nil, "BindBulkCall(%q)", emptyPeer)
		cid, err := fed.EnsureDualLaneBulkCall(context.Background(), emptyPeer)
		check(t, err != nil && cid == "", "EnsureDualLaneBulkCall(%q)", emptyPeer)
	}
	cid, err := fed.EnsureDualLaneBulkCall(context.Background(), syntheticPeerNumber(77))
	check(t, err != nil && cid == "", "EnsureDualLaneBulkCall(unknown)")

	now := time.Now().UTC()
	wsPeer := syntheticPeerNumber(5)
	must(t, fed.SetWorkspacePeers(wsPeer))
	for _, c := range []struct {
		peer, call string
		state      CircuitState
		proto      int
		verified   bool
	}{
		{syntheticPeerNumber(1), "c1", CircuitHandshaking, ComlinkProtoV2, true},
		{syntheticPeerNumber(2), "c2", CircuitOnline, ComlinkProtoV2, false},
		{syntheticPeerNumber(3), "c3", CircuitOnline, ComlinkProtoV1, false},
		{selfNum, "c-self", CircuitOnline, ComlinkProtoV2, true},
		{wsPeer, "c-ws", CircuitOnline, ComlinkProtoV2, true},
	} {
		seedCircuitState(fed, c.peer, c.call, c.state, c.proto, c.verified, HostCapacity{FreeSlots: 64, UpdatedAt: now})
	}
	p, ok = fed.SelectBestRemotePeer(PeerSelectionRequest{Now: now})
	check(t, !ok && p == "", "SelectBestRemotePeer selected ineligible %q", p)
	for _, peer := range []string{syntheticPeerNumber(1), syntheticPeerNumber(2)} {
		c, e := fed.EnsureDualLaneBulkCall(context.Background(), peer)
		check(t, e != nil && c == "", "EnsureDualLaneBulkCall(%s) = (%q,%v)", peer, c, e)
	}
}

func TestAutoRouting_HealthyStaleAndExhaustedBucketFiltering(t *testing.T) {
	now := time.Date(2026, 12, 9, 3, 0, 0, 0, time.UTC)
	fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(100)})

	for _, c := range []struct {
		id     int
		slots  int
		gitRef bool
		fam, b int
		age    time.Duration
		role   string
	}{
		{1, 64, true, 100, 100, 91 * time.Second, "verifier_farm"},
		{2, 64, true, 100, 2, 0, "verifier_farm"},
		{3, 64, true, 0, 90, 0, "verifier_farm"},
		{4, 3, true, 100, 100, 0, "verifier_farm"},
		{5, 64, false, 100, 100, 0, "verifier_farm"},
		{6, 20, true, 50, 3, 90 * time.Second, "general"},
	} {
		seedAutoRoutingCircuit(fed, syntheticPeerNumber(c.id), fmt.Sprintf("c-%d", c.id), HostCapacity{
			FreeSlots: c.slots, RoleHint: c.role, SupportsGitRefRemote: c.gitRef,
			FamilyQuotaPct: map[string]int{"anthropic": c.fam}, BucketQuotaPct: map[string]int{"anthropic-3p": c.b},
			RTTMs: 15, WakeP95Ms: 250, UpdatedAt: now.Add(-c.age),
		})
	}
	healthyPeer := syntheticPeerNumber(6)
	got, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{TargetFamily: "anthropic", TargetBucket: "anthropic-3p", PreferredRole: "verifier_farm", RequireGitRef: true, MinFreeSlots: 4, Now: now})
	check(t, ok && got == healthyPeer, "SelectBestRemotePeer = (%q,%v), want %q", got, ok, healthyPeer)
	gotEx, okEx := fed.SelectBestRemotePeer(PeerSelectionRequest{TargetFamily: "anthropic", TargetBucket: "anthropic-3p", PreferredRole: "verifier_farm", RequireGitRef: true, MinFreeSlots: 4, ExcludePeers: map[string]bool{healthyPeer: true}, Now: now})
	check(t, !okEx && gotEx == "", "expected excluded fail closed")
	gotOld, okOld := fed.SelectBestRemotePeer(PeerSelectionRequest{TargetFamily: "anthropic", TargetBucket: "anthropic-3p", RequireGitRef: true, MinFreeSlots: 4, MaxStaleness: 30 * time.Second, Now: now})
	check(t, !okOld && gotOld == "", "expected MaxStaleness=30s fail closed")
}

func TestAutoRouting_VerifierFarmPreferenceAndPickHostForTask(t *testing.T) {
	now := time.Now().UTC()
	fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(100)})
	generalPeer, vfPeer, edgePeer := syntheticPeerNumber(1), syntheticPeerNumber(2), syntheticPeerNumber(3)
	seedAutoRoutingCircuit(fed, generalPeer, "c-gen", HostCapacity{FreeSlots: 32, RoleHint: "general", SupportsGitRefRemote: true, FamilyQuotaPct: map[string]int{"anthropic": 80, "google": 90}, BucketQuotaPct: map[string]int{"anthropic-3p": 80}, RTTMs: 10, WakeP95Ms: 200, UpdatedAt: now})
	seedAutoRoutingCircuit(fed, vfPeer, "c-vf", HostCapacity{FreeSlots: 28, RoleHint: "verifier_farm", SupportsGitRefRemote: true, FamilyQuotaPct: map[string]int{"anthropic": 75, "google": 14}, BucketQuotaPct: map[string]int{"anthropic-3p": 75}, RTTMs: 12, WakeP95Ms: 250, UpdatedAt: now})
	seedAutoRoutingCircuit(fed, edgePeer, "c-edge", HostCapacity{FreeSlots: 64, RoleHint: "edge", SupportsGitRefRemote: true, FamilyQuotaPct: map[string]int{"anthropic": 95, "google": 95}, BucketQuotaPct: map[string]int{"anthropic-3p": 95}, RTTMs: 5, WakeP95Ms: 100, UpdatedAt: now})

	gotVF, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{TargetFamily: "anthropic", TargetBucket: "anthropic-3p", PreferredRole: "verifier_farm", RequireGitRef: true, Now: now})
	check(t, ok && gotVF == vfPeer, "verifier_farm = (%q,%v), want %q", gotVF, ok, vfPeer)
	gotEdge, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{TargetFamily: "anthropic", TargetBucket: "anthropic-3p", PreferredRole: "edge", Now: now})
	check(t, ok && gotEdge == edgePeer, "edge = (%q,%v), want %q", gotEdge, ok, edgePeer)

	pickedPeer, pickedCap, ok := fed.PickHostForTask("google")
	check(t, ok && pickedPeer == edgePeer, "PickHostForTask(google) = (%q,%v)", pickedPeer, ok)
	pickedCap.FamilyQuotaPct["google"] = 0
	_, checkCap, ok := fed.PickHostForTask("google")
	check(t, ok && checkCap.FamilyQuotaPct["google"] == 95, "PickHostForTask shared map mutation: %d", checkCap.FamilyQuotaPct["google"])
}

func TestAutoRouting_DeterministicTieBreaking(t *testing.T) {
	now := time.Date(2026, 12, 9, 3, 5, 0, 0, time.UTC)
	fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(200)})
	var wantSmallest string
	for i := 10; i < 18; i++ {
		p := syntheticPeerNumber(i)
		if wantSmallest == "" || p < wantSmallest {
			wantSmallest = p
		}
		seedAutoRoutingCircuit(fed, p, fmt.Sprintf("call-tie-%d", i), HostCapacity{
			FreeSlots: 32, RoleHint: "verifier_farm", SupportsGitRefRemote: true,
			FamilyQuotaPct: map[string]int{"anthropic": 80}, BucketQuotaPct: map[string]int{"anthropic-3p": 80}, RTTMs: 10, WakeP95Ms: 200, UpdatedAt: now,
		})
	}
	for iter := range 50 {
		gotSel, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{TargetFamily: "anthropic", TargetBucket: "anthropic-3p", PreferredRole: "verifier_farm", RequireGitRef: true, Now: now})
		check(t, ok && gotSel == wantSmallest, "iter %d SelectBestRemotePeer = (%q,%v) want %q", iter, gotSel, ok, wantSmallest)
		gotPick, _, ok := fed.PickHostForTask("anthropic")
		check(t, ok && gotPick == wantSmallest, "iter %d PickHostForTask = (%q,%v) want %q", iter, gotPick, ok, wantSmallest)
	}
}

func TestAutoRouting_DualLaneAutoBindAndFailOpen(t *testing.T) {
	selfNum, peerNum := syntheticPeerNumber(1), syntheticPeerNumber(2)

	t.Run("DisabledEnvDoesNotDialBulkLane", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "false")
		client, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
		bridge := startTestBridge(t, client, nil, "", nil, FederationOptions{SelfNumber: selfNum})
		check(t, !bridge.DualLaneEnabled(), "DualLaneEnabled() = true")
		ctrlCall := strings.Repeat("1", 64)
		seedAutoRoutingCircuit(bridge.Federation, peerNum, ctrlCall, HostCapacity{FreeSlots: 32, UpdatedAt: time.Now().UTC()})
		gotCall, err := bridge.EnsureDualLaneBulkCall(context.Background(), peerNum)
		check(t, err == nil && gotCall == ctrlCall, "EnsureDualLaneBulkCall = (%q,%v)", gotCall, err)
		dials, _ := srv.counts()
		snap, ok := bridge.Federation.CircuitInfo(peerNum)
		check(t, dials == 0 && ok && snap.BulkCallID == "", "unexpected dial/bulk: dials=%d snap=%+v", dials, snap)
	})

	t.Run("EnvEnabledAutoBindsRoutesBulkAndKeepsPrimaryOnlineOnAnswer", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "true")
		client, events, srv := startFakeHandset(t, selfNum, nil)
		bridge := startTestBridge(t, client, events, "", nil, FederationOptions{SelfNumber: selfNum})
		check(t, bridge.DualLaneEnabled(), "DualLaneEnabled() = false")
		ctrlCall := strings.Repeat("2", 64)
		seedAutoRoutingCircuit(bridge.Federation, peerNum, ctrlCall, HostCapacity{FreeSlots: 48, RoleHint: "verifier_farm", UpdatedAt: time.Now().UTC()})

		const callers = 12
		results, errs := make(chan string, callers), make(chan error, callers)
		var wg sync.WaitGroup
		for range callers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if cid, err := bridge.EnsureDualLaneBulkCall(context.Background(), peerNum); err != nil {
					errs <- err
				} else {
					results <- cid
				}
			}()
		}
		wg.Wait()
		close(results)
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		var bulkCall string
		for cid := range results {
			check(t, cid != "" && cid != ctrlCall && (bulkCall == "" || cid == bulkCall), "bad/divergent bulkCall %q vs %q", cid, bulkCall)
			bulkCall = cid
		}
		dials, _ := srv.counts()
		snap, ok := bridge.Federation.CircuitInfo(peerNum)
		check(t, dials == 1 && ok && snap.BulkCallID == bulkCall, "dials=%d snap=%+v", dials, snap)
		check(t, bridge.Federation.HandleEvent(context.Background(), Event{Type: "answer", Call: bulkCall, From: peerNum}), "answer on bulkCall")
		snap, ok = bridge.Federation.CircuitInfo(peerNum)
		check(t, ok && snap.State == CircuitOnline && snap.HelloVerified && snap.ProtoVersion == ComlinkProtoV2 && snap.CallID == ctrlCall, "corrupted primary: %+v", snap)

		payload := make([]byte, ChunkRawBytes+64)
		_, _ = rand.Read(payload)
		_, _, err := bridge.Federation.SendTransfer(context.Background(), peerNum, "swm-auto", "ver1", "t1", ChunkKindArtifact, payload)
		must(t, err)
		for range 2 {
			check(t, (<-srv.sayCh).Call == bulkCall, "chunk not on bulkCall")
		}
		best, okB := bridge.SelectBestRemotePeer(PeerSelectionRequest{PreferredRole: "verifier_farm"})
		picked, _, okP := bridge.PickHostForTask("google")
		check(t, okB && best == peerNum && okP && picked == peerNum, "Bridge wrappers failed")
	})

	t.Run("UnansweredBulkCallFailsOpenToControlLaneWithoutError", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "true")
		client, events, srv := startFakeHandset(t, selfNum, nil)
		bridge := startTestBridge(t, client, events, "", nil, FederationOptions{SelfNumber: selfNum})
		ctrlCall := strings.Repeat("5", 64)
		seedAutoRoutingCircuit(bridge.Federation, peerNum, ctrlCall, HostCapacity{FreeSlots: 48, RoleHint: "worker", UpdatedAt: time.Now().UTC()})
		// Dial bulk call WITHOUT delivering an "answer" event; SendTransfer must fail open to answered ctrlCall.
		bulkCall, err := bridge.EnsureDualLaneBulkCall(context.Background(), peerNum)
		check(t, err == nil && bulkCall != "" && bulkCall != ctrlCall, "EnsureDualLaneBulkCall = (%q,%v)", bulkCall, err)
		sendCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _, err = bridge.Federation.SendTransfer(sendCtx, peerNum, "swm-unans", "w1", "t1", ChunkKindGitBundle, []byte("small-bundle"))
		must(t, err)
		check(t, (<-srv.sayCh).Call == ctrlCall, "unanswered bulk call must fail open to ctrlCall")
	})

	t.Run("BulkDialErrorFailsOpenToControlLaneSafely", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "true")
		var failDial atomic.Bool
		failDial.Store(true)
		cl, dialCalls := startDialFailHandset(t, selfNum, &failDial)
		fed := newTestFedBridge(t, cl, nil, FederationOptions{SelfNumber: selfNum})
		ctrlCall := strings.Repeat("3", 64)
		seedAutoRoutingCircuit(fed, peerNum, ctrlCall, HostCapacity{FreeSlots: 16, UpdatedAt: time.Now().UTC()})

		gotCall, err := fed.EnsureDualLaneBulkCall(context.Background(), peerNum)
		check(t, err == nil && gotCall == ctrlCall && dialCalls.Load() == 1, "fail-open failed: %q %v", gotCall, err)
		snap, ok := fed.CircuitInfo(peerNum)
		check(t, ok && snap.State == CircuitOnline && snap.HelloVerified && snap.BulkCallID == "" && snap.CallID == ctrlCall, "corrupted circuit: %+v", snap)
		failDial.Store(false)
		bulkCall, err := fed.EnsureDualLaneBulkCall(context.Background(), peerNum)
		snap, ok = fed.CircuitInfo(peerNum)
		check(t, err == nil && bulkCall != "" && bulkCall != ctrlCall && ok && snap.BulkCallID == bulkCall, "recovery failed: %q %v", bulkCall, err)
	})

	t.Run("CloseRemoteMemberCleansUpBulkCall", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "true")
		client, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
		fed := newTestFedBridge(t, client, nil, FederationOptions{SelfNumber: selfNum})
		ctrlCall := strings.Repeat("4", 64)
		seedAutoRoutingCircuit(fed, peerNum, ctrlCall, HostCapacity{FreeSlots: 16, UpdatedAt: time.Now().UTC()})
		fed.mu.Lock()
		fed.circuits[peerNum].streams[streamKey{SwarmID: "swm-close", MemberName: "v1"}] = &virtualStream{SwarmID: "swm-close", MemberName: "v1", Role: swarm.RoleVerifier}
		fed.memberToPeer[memberKey("swm-close", "v1")] = peerNum
		fed.mu.Unlock()
		bulkCall, err := fed.EnsureDualLaneBulkCall(context.Background(), peerNum)
		check(t, err == nil && bulkCall != "" && bulkCall != ctrlCall, "EnsureDualLaneBulkCall")
		must(t, fed.CloseRemoteMember(context.Background(), "swm-close", &swarm.MemberRecord{Name: "v1"}))
		fed.mu.Lock()
		_, hasCtrl := fed.callToPeer[ctrlCall]
		_, hasBulk := fed.callToPeer[bulkCall]
		_, hasCircuit := fed.circuits[peerNum]
		fed.mu.Unlock()
		srv.mu.Lock()
		huLen := len(srv.hungupCalls)
		srv.mu.Unlock()
		check(t, !hasCtrl && !hasBulk && !hasCircuit && huLen == 2, "cleanup failed: ctrl=%v bulk=%v circuit=%v hu=%d", hasCtrl, hasBulk, hasCircuit, huLen)
	})

	t.Run("InboundBulkLaneSayProcessesChunksAcksAndIsolatesNonBulkOps", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "true")
		client, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
		fed := newTestFedBridge(t, client, nil, FederationOptions{
			SelfNumber: selfNum,
			Hooks:      FederationHooks{OnBackpressure: func(context.Context, string, int, uint64) { t.Errorf("unexpected OnBackpressure on bulk call") }},
		})
		ctrlCall := strings.Repeat("5", 64)
		seedAutoRoutingCircuit(fed, peerNum, ctrlCall, HostCapacity{FreeSlots: 24, UpdatedAt: time.Now().UTC()})
		bulkCall, err := fed.EnsureDualLaneBulkCall(context.Background(), peerNum)
		check(t, err == nil && bulkCall != "" && bulkCall != ctrlCall, "EnsureDualLaneBulkCall")

		inPayload := make([]byte, ChunkRawBytes+256)
		_, _ = rand.Read(inPayload)
		frames, wantSHA, err := SplitIntoChunks("", ChunkKindArtifact, inPayload, fed.maxTransferBytes)
		check(t, err == nil && len(frames) >= 2, "SplitIntoChunks")
		for i := range frames {
			fr := frames[i]
			check(t, fed.HandleEvent(context.Background(), Event{Type: "say", Call: bulkCall, From: peerNum, Text: mustMarshalOp(remoteOpMessage{NectereOp: OpArtifactChunk, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), SwarmID: "swm-bulk-in", MemberName: "w1", TaskName: "t1", Chunk: &fr})}), "chunk %d", i)
		}
		kind, gotSHA, gotData, ok := fed.TakeCompletedTransfer(peerNum, frames[0].TransferID)
		check(t, ok && kind == ChunkKindArtifact && gotSHA == wantSHA && string(gotData) == string(inPayload), "TakeCompletedTransfer mismatch")
		ackOp := waitForSayOp(t, srv, bulkCall, OpArtifactAck, 2*time.Second)
		check(t, ackOp.Ack != nil && ackOp.Ack.Complete && ackOp.Ack.TransferID == frames[0].TransferID, "bad OpArtifactAck: %+v", ackOp.Ack)

		outXferID, _, err := fed.SendTransfer(context.Background(), peerNum, "swm-bulk-out", "w1", "t2", ChunkKindArtifact, []byte("outbound-ack-test"))
		must(t, err)
		check(t, (<-srv.sayCh).Call == bulkCall, "outbound chunk not on bulkCall")
		check(t, fed.HandleEvent(context.Background(), Event{Type: "say", Call: bulkCall, From: peerNum, Text: mustMarshalOp(remoteOpMessage{NectereOp: OpArtifactAck, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), SwarmID: "swm-bulk-out", MemberName: "w1", TaskName: "t2", Ack: &ChunkAck{TransferID: outXferID, Complete: true}})}), "inbound ack")
		_, stillPending := fed.outboundTransfers.Complete(outXferID, peerNum)
		check(t, !stillPending, "outbound transfer still pending")
		check(t, fed.HandleEvent(context.Background(), Event{Type: "say", Call: bulkCall, From: peerNum, Text: mustMarshalOp(remoteOpMessage{NectereOp: OpBackpressure, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), QueueDepth: 99, Dropped: 1})}), "non-bulk op on bulkCall")
	})

	t.Run("MidDialCircuitDropOrCloseDoesNotLeakOrPoisonBulkCall", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "true")
		for _, dropMode := range []string{"reconnecting", "closed"} {
			t.Run(dropMode, func(t *testing.T) {
				c2sR, c2sW := io.Pipe()
				s2cR, s2cW := io.Pipe()
				dialEntered, releaseDial, hangupCh := make(chan struct{}), make(chan struct{}), make(chan string, 8)
				orphanBulkCall := fmt.Sprintf("%064x", 0xDEAD01)
				var writeMu sync.Mutex
				writeJSON := func(v any) {
					raw, _ := json.Marshal(v)
					writeMu.Lock()
					_, _ = s2cW.Write(append(raw, '\n'))
					writeMu.Unlock()
				}
				go func() {
					defer s2cW.Close()
					sc := bufio.NewScanner(c2sR)
					sc.Buffer(make([]byte, 64*1024), 1024*1024)
					for sc.Scan() {
						var req struct {
							ID     *int64          `json:"id"`
							Method string          `json:"method"`
							Params json.RawMessage `json:"params"`
						}
						if json.Unmarshal(sc.Bytes(), &req) != nil || req.ID == nil {
							continue
						}
						if req.Method == "initialize" {
							writeJSON(map[string]any{"jsonrpc": "2.0", "id": *req.ID, "result": map[string]any{"protocolVersion": "2025-06-18", "capabilities": map[string]any{"experimental": map[string]any{EventCapability: map[string]int{"version": EventVersion}}}}})
						} else if req.Method == "tools/call" {
							var tc struct {
								Name      string         `json:"name"`
								Arguments map[string]any `json:"arguments"`
							}
							_ = json.Unmarshal(req.Params, &tc)
							switch tc.Name {
							case "dial":
								close(dialEntered)
								<-releaseDial
								writeJSON(map[string]any{"jsonrpc": "2.0", "id": *req.ID, "result": map[string]any{"structuredContent": map[string]any{"call": orphanBulkCall}}})
							case "hangup":
								cid, _ := tc.Arguments["call"].(string)
								hangupCh <- cid
								writeJSON(map[string]any{"jsonrpc": "2.0", "id": *req.ID, "result": map[string]any{"structuredContent": map[string]any{"ok": true}}})
							default:
								writeJSON(map[string]any{"jsonrpc": "2.0", "id": *req.ID, "result": map[string]any{"structuredContent": map[string]any{"ok": true}}})
							}
						}
					}
				}()
				cl, err := ConnectPipes(context.Background(), s2cR, c2sW, ClientOptions{})
				must(t, err)
				t.Cleanup(func() { cl.Close(); _ = c2sR.Close() })
				fed := newTestFedBridge(t, cl, nil, FederationOptions{SelfNumber: selfNum, RedialBaseDelay: 5 * time.Second, RedialMaxDelay: 10 * time.Second})
				ctrlCall := strings.Repeat("6", 64)
				seedAutoRoutingCircuit(fed, peerNum, ctrlCall, HostCapacity{FreeSlots: 16, UpdatedAt: time.Now().UTC()})
				if dropMode == "reconnecting" {
					fed.mu.Lock()
					fed.circuits[peerNum].streams[streamKey{SwarmID: "swm-drop", MemberName: "w1"}] = &virtualStream{SwarmID: "swm-drop", MemberName: "w1", Role: swarm.RoleWorker}
					fed.mu.Unlock()
				}
				type dialRes struct {
					callID string
					err    error
				}
				resCh := make(chan dialRes, 2)
				call := func() {
					cid, dErr := fed.EnsureDualLaneBulkCall(context.Background(), peerNum)
					resCh <- dialRes{cid, dErr}
				}
				go call()
				mustRecv(t, dialEntered, 2*time.Second, "bulk dial start")
				go call()
				time.Sleep(15 * time.Millisecond)
				check(t, fed.HandleEvent(context.Background(), Event{Type: "hangup", Call: ctrlCall, From: peerNum}), "hangup ctrlCall")
				close(releaseDial)
				for i := range 2 {
					r := mustRecv(t, resCh, 3*time.Second, "EnsureDualLaneBulkCall result")
					check(t, r.err != nil && r.callID == "", "caller %d got (%q,%v)", i, r.callID, r.err)
				}
				check(t, mustRecv(t, hangupCh, 2*time.Second, "hangup orphan") == orphanBulkCall, "wrong orphan hangup")
				fed.mu.Lock()
				_, leaked := fed.callToPeer[orphanBulkCall]
				cur := fed.circuits[peerNum]
				var curBulk string
				if cur != nil {
					curBulk = cur.bulkCallID
				}
				fed.mu.Unlock()
				check(t, !leaked && curBulk == "", "leaked=%v curBulk=%q", leaked, curBulk)
			})
		}
	})
}

type twoDaemonRouter struct {
	mu                 sync.Mutex
	aToB, bToA         map[string]string
	aSays, bSays       []struct{ Call, Op string }
	aHangups, bHangups []string
}

func startTwoDaemonRouter(t *testing.T, numA string, srvA *fakeHandsetServer, numB string, srvB *fakeHandsetServer) *twoDaemonRouter {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &twoDaemonRouter{aToB: map[string]string{}, bToA: map[string]string{}}
	// A Comlink call has one ID at both ends. Give the two fake handsets
	// disjoint dial ranges so independently originated calls cannot alias.
	srvB.mu.Lock()
	srvB.nextCallIdx = 1 << 30
	srvB.mu.Unlock()
	var observer wireObserver
	var wg sync.WaitGroup
	watchAnswer := func(dstSrv *fakeHandsetServer, dstFrom, dstCall string, srcSrv *fakeHandsetServer, srcCall string) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for dl := time.Now().Add(3 * time.Second); time.Now().Before(dl) && ctx.Err() == nil; time.Sleep(5 * time.Millisecond) {
				srcSrv.mu.Lock()
				ans, rej := slices.Contains(srcSrv.answeredCalls, srcCall), slices.Contains(srcSrv.rejectedCalls, srcCall)
				srcSrv.mu.Unlock()
				if ans {
					dstSrv.emitEvent(Event{Type: "answer", Call: dstCall, From: dstFrom})
					return
				}
				if rej {
					dstSrv.emitEvent(Event{Type: "reject", Call: dstCall, From: dstFrom})
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case d := <-srvA.dialCh:
				if d.To == numB {
					r.mu.Lock()
					r.aToB[d.Call], r.bToA[d.Call] = d.Call, d.Call
					r.mu.Unlock()
					srvB.emitEvent(Event{Type: "ring", Call: d.Call, From: numA})
					watchAnswer(srvA, numB, d.Call, srvB, d.Call)
				}
			case d := <-srvB.dialCh:
				if d.To == numA {
					r.mu.Lock()
					r.bToA[d.Call], r.aToB[d.Call] = d.Call, d.Call
					r.mu.Unlock()
					srvA.emitEvent(Event{Type: "ring", Call: d.Call, From: numB})
					watchAnswer(srvB, numA, d.Call, srvA, d.Call)
				}
			case s := <-srvA.sayCh:
				var op remoteOpMessage
				_ = json.Unmarshal([]byte(observer.decode(numA, numB, s.Call, s.Text)), &op)
				r.mu.Lock()
				r.aSays = append(r.aSays, struct{ Call, Op string }{s.Call, op.NectereOp})
				bc := r.aToB[s.Call]
				r.mu.Unlock()
				if bc != "" {
					srvB.emitEvent(Event{Type: "say", Call: bc, From: numA, Text: s.Text})
				}
			case s := <-srvB.sayCh:
				var op remoteOpMessage
				_ = json.Unmarshal([]byte(observer.decode(numB, numA, s.Call, s.Text)), &op)
				r.mu.Lock()
				r.bSays = append(r.bSays, struct{ Call, Op string }{s.Call, op.NectereOp})
				ac := r.bToA[s.Call]
				r.mu.Unlock()
				if ac != "" {
					srvA.emitEvent(Event{Type: "say", Call: ac, From: numB, Text: s.Text})
				}
			case hu := <-srvA.hangupCh:
				r.mu.Lock()
				r.aHangups = append(r.aHangups, hu)
				bc := r.aToB[hu]
				r.mu.Unlock()
				if bc != "" {
					srvB.emitEvent(Event{Type: "hangup", Call: bc, From: numA})
				}
			case hu := <-srvB.hangupCh:
				r.mu.Lock()
				r.bHangups = append(r.bHangups, hu)
				ac := r.bToA[hu]
				r.mu.Unlock()
				if ac != "" {
					srvA.emitEvent(Event{Type: "hangup", Call: ac, From: numB})
				}
			}
		}
	}()
	t.Cleanup(func() { cancel(); wg.Wait() })
	return r
}

func setupTwoDaemonPair(t *testing.T, ctx context.Context, numA, numB string, optA, optB FederationOptions) (*Bridge, *fakeHandsetServer, *Bridge, *fakeHandsetServer, *twoDaemonRouter) {
	t.Helper()
	clA, srvA := startRegisteredHandset(t, numA, peerContacts("peer-b", numB), ClientOptions{}, 32)
	clB, srvB := startRegisteredHandset(t, numB, peerContacts("peer-a", numA), ClientOptions{}, 32)
	router := startTwoDaemonRouter(t, numA, srvA, numB, srvB)
	optA.SelfNumber, optB.SelfNumber = numA, numB
	brA, brB := startTestBridge(t, clA, nil, "", nil, optA), startTestBridge(t, clB, nil, "", nil, optB)
	return brA, srvA, brB, srvB, router
}

func TestAutoRouting_TwoDaemonDualLaneEndToEnd(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	numA, numB := testPeerNum("aaaa1111", "a"), testPeerNum("bbbb2222", "b")

	t.Run("PrimaryInboundOnReceiverBindsBulkLaneWithoutTearingDownCtrl", func(t *testing.T) {
		brA, _, brB, _, router := setupTwoDaemonPair(t, ctx, numA, numB, FederationOptions{DualLane: true}, FederationOptions{AllowedParentsRaw: numA, DualLane: true})
		mustRegMember(t, brA.Federation, "swm-2d", "w1", swarm.RoleWorker, "peer-b")
		waitCondition(t, 4*time.Second, "both circuits online v2", func() bool {
			ia, okA := brA.Federation.CircuitInfo(numB)
			ib, okB := brB.Federation.CircuitInfo(numA)
			return okA && okB && ia.State == CircuitOnline && ia.HelloVerified && ia.ProtoVersion == ComlinkProtoV2 &&
				ib.State == CircuitOnline && ib.HelloVerified && ib.ProtoVersion == ComlinkProtoV2 && ib.Inbound
		})
		aCtrl := func() string { i, _ := brA.Federation.CircuitInfo(numB); return i.CallID }()
		bCtrl := func() string { i, _ := brB.Federation.CircuitInfo(numA); return i.CallID }()
		aBulk, err := brA.EnsureDualLaneBulkCall(ctx, numB)
		check(t, err == nil && aBulk != "" && aBulk != aCtrl, "EnsureDualLaneBulkCall = (%q,%v)", aBulk, err)
		waitCondition(t, 4*time.Second, "B binds inbound bulkCallID", func() bool {
			ib, ok := brB.Federation.CircuitInfo(numA)
			return ok && ib.BulkCallID != "" && ib.BulkCallID != bCtrl && ib.CallID == bCtrl && ib.State == CircuitOnline && ib.HelloVerified && ib.ProtoVersion == ComlinkProtoV2
		})
		infoA, _ := brA.Federation.CircuitInfo(numB)
		infoB, _ := brB.Federation.CircuitInfo(numA)
		check(t, infoA.CallID == aCtrl && infoA.BulkCallID == aBulk && infoB.CallID == bCtrl && infoB.BulkCallID != "", "primary disrupted")
		bBulk := infoB.BulkCallID
		router.mu.Lock()
		check(t, len(router.aHangups) == 0 && len(router.bHangups) == 0, "unexpected hangups")
		router.mu.Unlock()

		for _, dir := range []struct {
			fromFed, toFed *FederationBridge
			fromN, toN     string
			sz             int
		}{{brA.Federation, brB.Federation, numA, numB, ChunkRawBytes + 512}, {brB.Federation, brA.Federation, numB, numA, ChunkRawBytes + 300}} {
			p := make([]byte, dir.sz)
			_, _ = rand.Read(p)
			xid, wantSHA, xErr := dir.fromFed.SendTransfer(ctx, dir.toN, "swm-2d", "w1", "t1", ChunkKindArtifact, p)
			must(t, xErr)
			waitCondition(t, 4*time.Second, "completed transfer", func() bool {
				_, sha, data, ok := dir.toFed.TakeCompletedTransfer(dir.fromN, xid)
				return ok && sha == wantSHA && string(data) == string(p)
			})
		}
		brA.Federation.SendHeartbeats(ctx)
		waitCondition(t, 4*time.Second, "heartbeat on ctrl and chunks on bulk", func() bool {
			router.mu.Lock()
			defer router.mu.Unlock()
			var ctrlHB, aChunk, bChunk, bAck bool
			for _, rec := range router.aSays {
				if rec.Op == OpHostHeartbeat && rec.Call == aCtrl {
					ctrlHB = true
				}
				if rec.Op == OpArtifactChunk {
					check(t, rec.Call == aBulk, "A chunk on %q want %q", rec.Call, aBulk)
					aChunk = true
				}
			}
			for _, rec := range router.bSays {
				if rec.Op == OpArtifactChunk {
					check(t, rec.Call == bBulk, "B chunk on %q want %q", rec.Call, bBulk)
					bChunk = true
				}
				if rec.Op == OpArtifactAck && rec.Call == bBulk {
					bAck = true
				}
			}
			return ctrlHB && aChunk && bChunk && bAck
		})
	})

	t.Run("PrimaryOutboundOnLowerNumberReceiverAcceptsBulkEvenWithoutAllowedParents", func(t *testing.T) {
		brA, _, brB, _, _ := setupTwoDaemonPair(t, ctx, numA, numB, FederationOptions{DualLane: true}, FederationOptions{AllowedParentsRaw: numA, DualLane: true})
		mustRegMember(t, brA.Federation, "swm-rev", "w1", swarm.RoleWorker, "peer-b")
		waitCondition(t, 4*time.Second, "A->B online", func() bool {
			ia, okA := brA.Federation.CircuitInfo(numB)
			ib, okB := brB.Federation.CircuitInfo(numA)
			return okA && okB && ia.State == CircuitOnline && ia.HelloVerified && !ia.Inbound && ib.State == CircuitOnline && ib.HelloVerified && ib.Inbound
		})
		aCtrl := func() string { i, _ := brA.Federation.CircuitInfo(numB); return i.CallID }()
		bCtrl := func() string { i, _ := brB.Federation.CircuitInfo(numA); return i.CallID }()
		bBulk, err := brB.EnsureDualLaneBulkCall(ctx, numA)
		check(t, err == nil && bBulk != "" && bBulk != bCtrl, "brB.EnsureDualLaneBulkCall")
		waitCondition(t, 4*time.Second, "A binds inbound bulkCallID", func() bool {
			ia, ok := brA.Federation.CircuitInfo(numB)
			return ok && ia.CallID == aCtrl && ia.State == CircuitOnline && ia.HelloVerified && ia.BulkCallID != "" && ia.BulkCallID != aCtrl
		})
		payload := make([]byte, ChunkRawBytes+128)
		_, _ = rand.Read(payload)
		xid, wantSHA, err := brB.Federation.SendTransfer(ctx, numA, "swm-rev", "w1", "t1", ChunkKindArtifact, payload)
		must(t, err)
		waitCondition(t, 4*time.Second, "A receives B->A transfer", func() bool {
			_, sha, data, ok := brA.Federation.TakeCompletedTransfer(numB, xid)
			return ok && sha == wantSHA && string(data) == string(payload)
		})
	})

	t.Run("AsymmetricPeerDualLaneDisabledFailsOpenWithoutDialing", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "false")
		brA, srvA, brB, _, _ := setupTwoDaemonPair(t, ctx, numA, numB, FederationOptions{DualLane: true}, FederationOptions{AllowedParentsRaw: numA, DualLane: false})
		mustRegMember(t, brA.Federation, "swm-asym", "w1", swarm.RoleWorker, "peer-b")
		waitCondition(t, 4*time.Second, "both online", func() bool {
			ia, okA := brA.Federation.CircuitInfo(numB)
			ib, okB := brB.Federation.CircuitInfo(numA)
			return okA && okB && ia.State == CircuitOnline && ia.HelloVerified && ib.State == CircuitOnline && ib.HelloVerified
		})
		aCtrl := func() string { i, _ := brA.Federation.CircuitInfo(numB); return i.CallID }()
		bCtrl := func() string { i, _ := brB.Federation.CircuitInfo(numA); return i.CallID }()
		dialsBefore, _ := srvA.counts()
		gotCall, err := brA.EnsureDualLaneBulkCall(ctx, numB)
		dialsAfter, _ := srvA.counts()
		infoB, _ := brB.Federation.CircuitInfo(numA)
		check(t, err == nil && gotCall == aCtrl && dialsAfter == dialsBefore && infoB.CallID == bCtrl && infoB.BulkCallID == "", "asymmetric DualLane failed")
	})

	t.Run("SilentPrimaryRestartReconnectStillPromotesWhenDualLaneEnabled", func(t *testing.T) {
		clB, srvB := startRegisteredHandset(t, numB, peerContacts("peer-a", numA), ClientOptions{}, 32)
		fedB := newTestFedBridge(t, clB, nil, FederationOptions{SelfNumber: numB, AllowedParentsRaw: numA, DualLane: true})
		oldCtrl, newCall := strings.Repeat("a", 64), strings.Repeat("b", 64)
		seedAutoRoutingCircuit(fedB, numA, oldCtrl, HostCapacity{FreeSlots: 16, UpdatedAt: time.Now().UTC()})
		fedB.mu.Lock()
		fedB.circuits[numA].inbound = true
		fedB.mu.Unlock()
		check(t, fedB.HandleEvent(ctx, Event{Type: "ring", Call: newCall, From: numA}), "ring newCall")
		snap, ok := fedB.CircuitInfo(numA)
		check(t, ok && snap.CallID == oldCtrl && snap.BulkCallID == newCall, "tentative bulk mismatch: %+v", snap)

		idRestart, pubRestart := mustID(t)
		peerNonce := generateRandomHex(32)
		check(t, fedB.HandleEvent(ctx, Event{Type: "say", Call: newCall, From: numA, Text: buildPeerSignedHello(t, idRestart, numA, numB, peerNonce, "", nil)}), "hello1")
		check(t, mustRecv(t, srvB.hangupCh, 2*time.Second, "stale primary hangup") == oldCtrl, "wrong stale hangup")
		bReply := waitForSayOp(t, srvB, newCall, OpHostHello, 2*time.Second)
		fedB.HandleEvent(ctx, Event{Type: "say", Call: newCall, From: numA, Text: buildPeerSignedHello(t, idRestart, numA, numB, peerNonce, bReply.HelloNonce, nil)})
		snap, ok = fedB.CircuitInfo(numA)
		check(t, ok && snap.State == CircuitOnline && snap.HelloVerified && snap.CallID == newCall && snap.BulkCallID == "" && snap.PeerPubID == pubRestart.ID(), "promoted mismatch: %+v", snap)
	})

	t.Run("SimultaneousBulkDialGlarePreservesPrimaryAndConverges", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "false")
		brA, _, brB, _, router := setupTwoDaemonPair(t, ctx, numA, numB, FederationOptions{AllowedParentsRaw: numB, DualLane: true}, FederationOptions{AllowedParentsRaw: numA, DualLane: true})
		mustRegMember(t, brA.Federation, "swm-glare", "w1", swarm.RoleWorker, "peer-b")
		waitCondition(t, 4*time.Second, "both online before glare", func() bool {
			ia, okA := brA.Federation.CircuitInfo(numB)
			ib, okB := brB.Federation.CircuitInfo(numA)
			return okA && okB && ia.State == CircuitOnline && ia.HelloVerified && ib.State == CircuitOnline && ib.HelloVerified
		})
		aCtrl := func() string { i, _ := brA.Federation.CircuitInfo(numB); return i.CallID }()
		bCtrl := func() string { i, _ := brB.Federation.CircuitInfo(numA); return i.CallID }()

		var wg sync.WaitGroup
		var errA, errB error
		wg.Add(2)
		go func() { defer wg.Done(); _, errA = brA.EnsureDualLaneBulkCall(ctx, numB) }()
		go func() { defer wg.Done(); _, errB = brB.EnsureDualLaneBulkCall(ctx, numA) }()
		wg.Wait()
		check(t, errA == nil && errB == nil, "glare errors: %v %v", errA, errB)
		waitCondition(t, 4*time.Second, "converged bulk lane", func() bool {
			ia, okA := brA.Federation.CircuitInfo(numB)
			ib, okB := brB.Federation.CircuitInfo(numA)
			if !okA || !okB || ia.CallID != aCtrl || ib.CallID != bCtrl || ia.BulkCallID == "" || ib.BulkCallID == "" || !ia.HelloVerified || !ib.HelloVerified {
				return false
			}
			router.mu.Lock()
			mapped := router.aToB[ia.BulkCallID]
			router.mu.Unlock()
			return mapped != "" && mapped == ib.BulkCallID
		})
		payload := make([]byte, ChunkRawBytes+200)
		_, _ = rand.Read(payload)
		xid, wantSHA, err := brA.Federation.SendTransfer(ctx, numB, "swm-glare", "w1", "t1", ChunkKindArtifact, payload)
		must(t, err)
		waitCondition(t, 4*time.Second, "B receives transfer after glare", func() bool {
			_, sha, data, ok := brB.Federation.TakeCompletedTransfer(numA, xid)
			return ok && sha == wantSHA && string(data) == string(payload)
		})
	})
}

func TestAutoRouting_SendTransferAutoBindsDualLaneAndFallsBack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	selfNum, peerNum := syntheticPeerNumber(91), syntheticPeerNumber(92)

	t.Run("AutoBindsBulkLaneOnFirstSendTransferWhenEnvEnabled", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "true")
		cl, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
		fed := newTestFedBridge(t, cl, nil, FederationOptions{SelfNumber: selfNum})
		ctrlCall := strings.Repeat("7", 64)
		seedAutoRoutingCircuit(fed, peerNum, ctrlCall, HostCapacity{FreeSlots: 16, UpdatedAt: time.Now().UTC()})
		fed.mu.Lock()
		fed.circuits[peerNum].peerHelloSeen, fed.circuits[peerNum].peerDualLane = true, true
		fed.mu.Unlock()
		go func() {
			select {
			case d := <-srv.dialCh:
				fed.HandleEvent(ctx, Event{Type: "answer", Call: d.Call, From: peerNum})
			case <-ctx.Done():
			}
		}()
		payload := make([]byte, ChunkRawBytes+128)
		_, _ = rand.Read(payload)
		_, _, err := fed.SendTransfer(ctx, peerNum, "swm-auto-bulk", "w1", "t1", ChunkKindArtifact, payload)
		must(t, err)
		snap, ok := fed.CircuitInfo(peerNum)
		check(t, ok && snap.BulkCallID != "" && snap.BulkCallID != ctrlCall, "expected BulkCallID bound: %+v", snap)
		for range 2 {
			check(t, (<-srv.sayCh).Call == snap.BulkCallID, "chunk not on BulkCallID")
		}
	})

	t.Run("SendTransferFallsBackToPrimaryLaneOnBulkDialError", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "true")
		var failDial atomic.Bool
		failDial.Store(true)
		cl, dialCalls := startDialFailHandset(t, selfNum, &failDial)
		fed := newTestFedBridge(t, cl, nil, FederationOptions{SelfNumber: selfNum})
		ctrlCall := strings.Repeat("8", 64)
		seedAutoRoutingCircuit(fed, peerNum, ctrlCall, HostCapacity{FreeSlots: 16, UpdatedAt: time.Now().UTC()})
		_, _, err := fed.SendTransfer(ctx, peerNum, "swm-bulk-fb", "w1", "t1", ChunkKindArtifact, []byte("small-fallback-ok"))
		must(t, err)
		snap, ok := fed.CircuitInfo(peerNum)
		check(t, dialCalls.Load() == 1 && ok && snap.BulkCallID == "" && snap.CallID == ctrlCall && snap.State == CircuitOnline, "fallback failed: %+v", snap)
	})
}

func TestAutoRouting_SwarmManagerEndToEndWiring(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	selfNum, workerPeer, vfPeer := syntheticPeerNumber(110), syntheticPeerNumber(111), syntheticPeerNumber(112)
	mgr := newTestSwarmMgr(t, nil)
	cl, _ := startFakeHandsetWithOpts(t, selfNum, peerContacts("worker-host", workerPeer, "vf-host", vfPeer), ClientOptions{})
	bridge := startTestBridge(t, cl, nil, "", mgr, FederationOptions{
		SelfNumber:        selfNum,
		AllowedWorkersRaw: workerPeer + "," + vfPeer,
	})
	now := time.Now().UTC()
	seedAutoRoutingCircuit(bridge.Federation, workerPeer, strings.Repeat("a", 64), HostCapacity{FreeSlots: 24, RoleHint: "worker", FamilyQuotaPct: map[string]int{"google": 90, "anthropic": 60}, AcceptsSelf: true, UpdatedAt: now})
	seedAutoRoutingCircuit(bridge.Federation, vfPeer, strings.Repeat("b", 64), HostCapacity{FreeSlots: 24, RoleHint: "verifier_farm", FamilyQuotaPct: map[string]int{"google": 90, "anthropic": 90}, AcceptsSelf: true, UpdatedAt: now})
	bridge.Federation.mu.Lock()
	bridge.Federation.circuits[workerPeer].peerAcceptsSelfKnown, bridge.Federation.circuits[workerPeer].peerAcceptsSelf = true, true
	bridge.Federation.circuits[vfPeer].peerAcceptsSelfKnown, bridge.Federation.circuits[vfPeer].peerAcceptsSelf = true, true
	bridge.Federation.mu.Unlock()

	const coordConv = "conv-e2e-cl1"
	snap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "CL1 Real Bridge Wiring", GoalPurpose: "Verify SelectBestRemotePeer", CoordinatorConvID: coordConv, PlacementPolicy: swarm.PlacementPolicyPreferMesh})
	must(t, err)
	w, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w-e2e", Role: swarm.RoleWorker, Model: "flash-next", Transport: swarm.TransportAuto, Brief: "remote worker"})
	check(t, err == nil && w.Transport == swarm.TransportComlink && w.ComlinkPeer == workerPeer, "worker = %+v err=%v", w, err)
	// TODO(Phase0C-Wave2): Spawn v-e2e in a separate swarm because SelectHostForProfile's stickyAffinityKey
	// (federation.go:7902) keys only on {SwarmID, RepoFP, HeavyCompute} without PreferredRole, causing same-swarm
	// verifier spawns within ScoreHostSwitchCooldown (45s) to retain workerPeer over vfPeer.
	const coordVerConv = "conv-e2e-cl1-ver"
	snapVer, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{Title: "CL1 Real Bridge Wiring (Verifier)", GoalPurpose: "Verify verifier_farm routing", CoordinatorConvID: coordVerConv, PlacementPolicy: swarm.PlacementPolicyPreferMesh})
	must(t, err)
	v, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{SwarmID: snapVer.SwarmID, CallerConvID: coordVerConv, Name: "v-e2e", Role: swarm.RoleVerifier, Model: "opus-high", Transport: swarm.TransportComlink, ComlinkPeer: "auto", StartParked: true, Brief: "remote verifier"})
	check(t, err == nil && v.Transport == swarm.TransportComlink && v.ComlinkPeer == vfPeer, "verifier = %+v err=%v", v, err)
}

func TestScoreHost_DemandSaturatedMathAndPolicies(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	localIdleCap := HostCapacity{
		MaxLocalWorkers: 16, FreeSlots: 16, CPUCores: 8, CPUIdlePct: 95, MemTotalBytes: 32 << 30, MemAvailBytes: 25 << 30, DiskFreeBytes: 100 << 30,
		GoCacheWarm: true, DualLaneReady: true, WarmRepoFingerprints: []string{"fp-main"}, AvailableTools: []string{"go1.26", "gate_witness", "cmd_exec"},
		BucketQuotaPct: map[string]int{"gem-flash": 80}, FamilyQuotaPct: map[string]int{"google": 80}, UpdatedAt: now,
	}
	remoteHeavyCap := HostCapacity{
		MaxLocalWorkers: 64, FreeSlots: 64, CPUCores: 64, CPUIdlePct: 95, MemTotalBytes: 128 << 30, MemAvailBytes: 96 << 30, DiskFreeBytes: 500 << 30,
		RoleHint: "worker", SupportsGitRefRemote: true, GoCacheWarm: true, DualLaneReady: true, WarmRepoFingerprints: []string{"fp-main"},
		AvailableTools: []string{"go1.26", "gate_witness", "cmd_exec"}, BucketQuotaPct: map[string]int{"gem-flash": 80}, FamilyQuotaPct: map[string]int{"google": 80},
		RTTMs: 12, AcceptsSelf: true, UpdatedAt: now,
	}
	localCand := HostCandidate{PeerID: "local", IsLocal: true, Capacity: localIdleCap, Online: true}
	remotePeer := syntheticPeerNumber(120)
	remoteCand := HostCandidate{PeerID: remotePeer, Capacity: remoteHeavyCap, Online: true, ProtoVersion: ComlinkProtoV2, HelloVerified: true, Allowed: true, AcceptsSelfKnown: true}

	t.Run("LightLLMWorkerStaysLocalWhenIdle", func(t *testing.T) {
		res := ScoreHost(localCand, []HostCandidate{remoteCand}, TaskProfile{TaskKind: TaskKindLLMWorker, PlacementPolicy: PlacementPolicyAutoResource, ModelFamily: "google", ModelBucket: "gem-flash", RepoFP: "fp-main", Now: now})
		check(t, res.Winner != nil && res.Winner.IsLocal && len(res.Ranked) == 2 && res.Ranked[0].Score > res.Ranked[1].Score, "res=%+v", res)
	})

	t.Run("HeavyBuildTestOffloadsTo64CoreEvenWhenLocalIdleAndRemoteZeroLLMQuota", func(t *testing.T) {
		zq := remoteCand
		zq.Capacity = cloneHostCapacity(remoteHeavyCap)
		zq.Capacity.FamilyQuotaPct, zq.Capacity.BucketQuotaPct = map[string]int{"google": 0}, map[string]int{"gem-flash": 0}
		res := ScoreHost(localCand, []HostCandidate{zq}, TaskProfile{TaskKind: TaskKindBuildTest, HeavyCompute: true, PlacementPolicy: PlacementPolicyAutoResource, ModelFamily: "google", ModelBucket: "gem-flash", RepoFP: "fp-main", Now: now})
		check(t, res.Winner != nil && res.Winner.PeerID == remotePeer && res.Winner.Score == 1314 && len(res.Ranked) == 2 && res.Ranked[1].Score == 1021, "res=%+v", res)
	})

	t.Run("DegradedLocalOffloadsBothLightAndHeavy", func(t *testing.T) {
		deg := localCand
		deg.Capacity = cloneHostCapacity(localIdleCap)
		deg.Capacity.CPUIdlePct, deg.Capacity.MemAvailBytes, deg.Capacity.SwapUsedBytes, deg.Capacity.CPUPressureSomeAvg10Milli, deg.Capacity.Load1mMilli = 0, 6<<30, 7<<30, 74000, 18000
		for _, kind := range []string{TaskKindLLMWorker, TaskKindBuildTest} {
			res := ScoreHost(deg, []HostCandidate{remoteCand}, TaskProfile{TaskKind: kind, HeavyCompute: kind == TaskKindBuildTest, PlacementPolicy: PlacementPolicyAutoResource, RepoFP: "fp-main", Now: now})
			check(t, res.Winner != nil && res.Winner.PeerID == remotePeer, "kind=%s res=%+v", kind, res)
			check(t, slices.ContainsFunc(res.Ranked, func(r ScoredHostCandidate) bool { return r.IsLocal && r.Degraded && r.Score < 0 }), "missing degraded local for %s", kind)
		}
	})

	t.Run("PlacementPoliciesAndModeBGates", func(t *testing.T) {
		resLocal := ScoreHost(localCand, []HostCandidate{remoteCand}, TaskProfile{PlacementPolicy: PlacementPolicyLocalOnly, HeavyCompute: true, TaskKind: TaskKindBuildTest, Now: now})
		check(t, resLocal.Winner != nil && resLocal.Winner.IsLocal && len(resLocal.Rejected) == 1 && resLocal.Rejected[0].Reason == "local_only_policy", "local_only: %+v", resLocal)
		resPM := ScoreHost(localCand, []HostCandidate{remoteCand}, TaskProfile{PlacementPolicy: PlacementPolicyPreferMesh, TaskKind: TaskKindLLMWorker, Now: now})
		check(t, resPM.Winner != nil && resPM.Winner.PeerID == remotePeer, "prefer_mesh: %+v", resPM)
		resPMFB := ScoreHost(localCand, nil, TaskProfile{PlacementPolicy: PlacementPolicyPreferMesh, TaskKind: TaskKindLLMWorker, Now: now})
		check(t, resPMFB.Winner != nil && resPMFB.Winner.IsLocal, "prefer_mesh fallback: %+v", resPMFB)

		noCmd, busy := remoteCand, remoteCand
		noCmd.Capacity = cloneHostCapacity(remoteHeavyCap)
		noCmd.Capacity.AvailableTools = []string{"go1.26", "gate_witness"}
		busy.PeerID = syntheticPeerNumber(121)
		busy.Capacity = cloneHostCapacity(remoteHeavyCap)
		busy.Capacity.InboundActive, busy.Capacity.InboundMax = 8, 8
		resMO := ScoreHost(localCand, []HostCandidate{noCmd, busy}, TaskProfile{PlacementPolicy: PlacementPolicyMeshOnly, TaskKind: TaskKindBuildTest, HeavyCompute: true, Now: now})
		check(t, resMO.Winner == nil && resMO.FailClosedError != "" && strings.Contains(resMO.FailClosedError, "missing_mode_b_tool=1") && strings.Contains(resMO.FailClosedError, "inbound_exec_sem_full=1"), "mesh_only: %+v", resMO)
		resGW := ScoreHost(localCand, []HostCandidate{noCmd}, TaskProfile{PlacementPolicy: PlacementPolicyMeshOnly, TaskKind: TaskKindGateWitness, Now: now})
		check(t, resGW.Winner != nil && resGW.Winner.PeerID == noCmd.PeerID, "gate_witness: %+v", resGW)

		// Mixed-version rolling-upgrade compatibility: a verified v2 legacy pre-Mode-A peer
		// (empty AvailableTools, CPUCores=0, AcceptsSelfKnown=false) remains eligible for
		// HeavyCompute/TaskKindBuildTest under mesh_only so LLM workers don't brick mid-rollout,
		// while upgraded Mode A peers outscore it and TaskKindGateWitness still fails closed.
		legacyPeer := HostCandidate{
			PeerID:        syntheticPeerNumber(122),
			Online:        true,
			ProtoVersion:  ComlinkProtoV2,
			HelloVerified: true,
			Allowed:       true,
			Capacity: HostCapacity{
				MaxLocalWorkers:      64,
				FreeSlots:            64,
				RoleHint:             "worker",
				SupportsGitRefRemote: true,
				DualLaneReady:        true,
				UpdatedAt:            now,
			},
		}
		resLegacyBT := ScoreHost(localCand, []HostCandidate{legacyPeer}, TaskProfile{PlacementPolicy: PlacementPolicyMeshOnly, TaskKind: TaskKindBuildTest, HeavyCompute: true, Now: now})
		check(t, resLegacyBT.Winner != nil && resLegacyBT.Winner.PeerID == legacyPeer.PeerID, "legacy build_test mesh_only: %+v", resLegacyBT)
		resMixed := ScoreHost(localCand, []HostCandidate{legacyPeer, remoteCand}, TaskProfile{PlacementPolicy: PlacementPolicyMeshOnly, TaskKind: TaskKindBuildTest, HeavyCompute: true, Now: now})
		check(t, resMixed.Winner != nil && resMixed.Winner.PeerID == remoteCand.PeerID, "upgraded Mode A peer should outscore legacy peer: %+v", resMixed)
		resLegacyGW := ScoreHost(localCand, []HostCandidate{legacyPeer}, TaskProfile{PlacementPolicy: PlacementPolicyMeshOnly, TaskKind: TaskKindGateWitness, Now: now})
		check(t, resLegacyGW.Winner == nil && strings.Contains(resLegacyGW.FailClosedError, "missing_mode_b_tool=1"), "legacy gate_witness must fail closed: %+v", resLegacyGW)
	})
}

func TestScoreHost_EMA_Hysteresis_Cooldown_VirtualSlotReservation(t *testing.T) {
	now := time.Date(2026, 12, 10, 13, 0, 0, 0, time.UTC)
	selfNum, peerA, peerB := syntheticPeerNumber(130), syntheticPeerNumber(131), syntheticPeerNumber(132)
	fed := newTestFedBridge(t, nil, nil, FederationOptions{
		SelfNumber: selfNum, AllowedWorkersRaw: peerA + "," + peerB,
		LocalCapacityFn: func() HostCapacity {
			return HostCapacity{MaxLocalWorkers: 16, FreeSlots: 16, CPUCores: 8, CPUIdlePct: 90, MemTotalBytes: 32 << 30, MemAvailBytes: 20 << 30, DiskFreeBytes: 50 << 30, AvailableTools: []string{"go1.26", "gate_witness", "cmd_exec"}}
		},
	})
	callA := strings.Repeat("a", 64)
	seedAutoRoutingCircuit(fed, peerA, callA, HostCapacity{})
	fed.mu.Lock()
	fed.circuits[peerA].peerAcceptsSelfKnown, fed.circuits[peerA].peerAcceptsSelf = true, true
	fed.mu.Unlock()

	acceptsTrue := true
	for _, sample := range []struct {
		slots, idle    int
		load, psi, rtt int64
	}{{64, 90, 1000, 0, 20}, {1, 10, 5000, 40000, 120}} {
		fed.handleHeartbeatOrCapacity(context.Background(), peerA, callA, remoteOpMessage{
			NectereOp: OpHostHeartbeat, AcceptsSelf: &acceptsTrue,
			Capacity: &HostCapacity{MaxLocalWorkers: 64, FreeSlots: sample.slots, CPUCores: 64, Load1mMilli: sample.load, CPUIdlePct: sample.idle, CPUPressureSomeAvg10Milli: sample.psi, MemTotalBytes: 128 << 30, MemAvailBytes: 96 << 30, DiskFreeBytes: 200 << 30, RTTMs: sample.rtt, AvailableTools: []string{"go1.26", "gate_witness", "cmd_exec"}},
		})
	}
	snapA, ok := fed.CircuitInfo(peerA)
	check(t, ok && snapA.Capacity.Load1mMilli == 2200 && snapA.Capacity.CPUIdlePct == 66 && snapA.Capacity.CPUPressureSomeAvg10Milli == 12000 && snapA.Capacity.RTTMs == 50 && snapA.Capacity.FreeSlots == 1, "bad EMA: %+v", snapA.Capacity)

	fed.ReserveRemoteSlot(peerA, "burst-1", now)
	seedAutoRoutingCircuit(fed, peerB, strings.Repeat("b", 64), HostCapacity{MaxLocalWorkers: 64, FreeSlots: 10, CPUCores: 64, CPUIdlePct: 90, MemTotalBytes: 128 << 30, MemAvailBytes: 96 << 30, DiskFreeBytes: 200 << 30, AvailableTools: []string{"go1.26", "gate_witness", "cmd_exec"}, AcceptsSelf: true, UpdatedAt: now})
	fed.mu.Lock()
	fed.circuits[peerB].peerAcceptsSelfKnown, fed.circuits[peerB].peerAcceptsSelf = true, true
	fed.mu.Unlock()
	picked, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{Now: now})
	check(t, ok && picked == peerB, "virtual slot reservation failed: %q %v", picked, ok)

	fed.mu.Lock()
	fed.slotReservations = make(map[string]map[string]virtualSlotReservation)
	for _, p := range []struct {
		id   string
		idle int
	}{{peerA, 80}, {peerB, 50}} {
		fed.circuits[p.id].capacity = HostCapacity{MaxLocalWorkers: 32, FreeSlots: 16, CPUCores: 32, CPUIdlePct: p.idle, MemTotalBytes: 128 << 30, MemAvailBytes: 64 << 30, DiskFreeBytes: 200 << 30, AvailableTools: []string{"go1.26", "gate_witness", "cmd_exec"}, AcceptsSelf: true, UpdatedAt: now}
	}
	fed.mu.Unlock()

	profile := TaskProfile{SwarmID: "swm-hyst", RepoFP: "fp-hyst", TaskKind: TaskKindBuildTest, HeavyCompute: true, PlacementPolicy: PlacementPolicyMeshOnly, Now: now}
	r1 := fed.SelectHostForProfile(profile)
	check(t, r1.Winner != nil && r1.Winner.PeerID == peerA, "r1=%+v", r1)

	fed.mu.Lock()
	fed.circuits[peerB].capacity.CPUIdlePct = 95
	fed.circuits[peerA].capacity.UpdatedAt, fed.circuits[peerB].capacity.UpdatedAt = now.Add(50*time.Second), now.Add(50*time.Second)
	fed.mu.Unlock()
	profile.Now = now.Add(50 * time.Second)
	r2 := fed.SelectHostForProfile(profile)
	check(t, r2.Winner != nil && r2.Winner.PeerID == peerA && r2.RetainedSticky, "r2=%+v", r2)

	fed.mu.Lock()
	fed.stickyHosts[stickyAffinityKey{SwarmID: "swm-hyst", RepoFP: "fp-hyst", HeavyCompute: true}] = stickyHostRecord{PeerID: peerA, SwitchedAt: now.Add(40 * time.Second), LastUsedAt: now.Add(50 * time.Second)}
	fed.circuits[peerB].capacity.SupportsGitRefRemote, fed.circuits[peerB].capacity.RoleHint, fed.circuits[peerB].capacity.GoCacheWarm = true, "worker", true
	fed.mu.Unlock()
	profile.Now = now.Add(60 * time.Second)
	r3 := fed.SelectHostForProfile(profile)
	check(t, r3.Winner != nil && r3.Winner.PeerID == peerA && r3.RetainedSticky, "r3=%+v", r3)

	profile.Now = now.Add(90 * time.Second)
	fed.mu.Lock()
	fed.circuits[peerA].capacity.UpdatedAt, fed.circuits[peerB].capacity.UpdatedAt = profile.Now, profile.Now
	fed.mu.Unlock()
	r4 := fed.SelectHostForProfile(profile)
	check(t, r4.Winner != nil && r4.Winner.PeerID == peerB && r4.Switched, "r4=%+v", r4)
}

func TestAllowedWorkers_AsymmetricAcceptsSelf_LocalCapacityAndStartProfile(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	coordNum, workerNum, rejectingWorker := syntheticPeerNumber(140), syntheticPeerNumber(141), syntheticPeerNumber(142)
	coordFed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: coordNum, AllowedWorkersRaw: workerNum + "," + rejectingWorker})

	var helloMsg remoteOpMessage
	must(t, json.Unmarshal(coordFed.buildSignedHelloLocked(workerNum, strings.Repeat("a", 32), strings.Repeat("b", 32)), &helloMsg))
	check(t, helloMsg.AcceptsSelf != nil && !*helloMsg.AcceptsSelf, "expected AcceptsSelf=false")

	var dispatched atomic.Bool
	coordFed.hooks.OnTaskDispatch = func(context.Context, InboundMessageContext, remoteOpMessage) error {
		dispatched.Store(true)
		return nil
	}
	seedAutoRoutingCircuit(coordFed, workerNum, strings.Repeat("c", 64), HostCapacity{FreeSlots: 8, UpdatedAt: time.Now().UTC()})
	coordFed.handleInboundParentOp(ctx, workerNum, strings.Repeat("c", 64), remoteOpMessage{NectereOp: OpTaskDispatch, ProtoVersion: ComlinkProtoV2, MsgID: "msg-unauth-worker", SwarmID: "swm-x", MemberName: "w1", TaskName: "t1"})
	check(t, !dispatched.Load(), "worker-only peer executed parent OpTaskDispatch")

	seedAutoRoutingCircuit(coordFed, rejectingWorker, strings.Repeat("d", 64), HostCapacity{FreeSlots: 64, UpdatedAt: time.Now().UTC()})
	coordFed.mu.Lock()
	coordFed.circuits[workerNum].peerAcceptsSelfKnown, coordFed.circuits[workerNum].peerAcceptsSelf, coordFed.circuits[workerNum].capacity.AcceptsSelf = true, true, true
	coordFed.circuits[rejectingWorker].peerAcceptsSelfKnown, coordFed.circuits[rejectingWorker].peerAcceptsSelf, coordFed.circuits[rejectingWorker].capacity.AcceptsSelf = true, false, false
	coordFed.mu.Unlock()

	picked, ok := coordFed.SelectBestRemotePeer(PeerSelectionRequest{Now: time.Now().UTC()})
	check(t, ok && picked == workerNum, "picked=%q want %q", picked, workerNum)
	peersList, err := coordFed.ListFederationPeers(ctx, swarm.FederationPeerQuery{})
	must(t, err)
	check(t, slices.ContainsFunc(peersList, func(p swarm.FederationPeerInfo) bool { return p.PeerNumber == workerNum && p.Eligible }) &&
		slices.ContainsFunc(peersList, func(p swarm.FederationPeerInfo) bool {
			return p.PeerNumber == rejectingWorker && !p.Eligible && p.IneligibleReason == "peer_rejects_self"
		}), "bad peersList: %+v", peersList)

	rootHex := strings.Repeat("e", 64)
	t.Setenv(EnvAllowedRootPubs, coordNum+"="+rootHex)
	t.Setenv(EnvHostLabel, "test-worker-node")
	dir := t.TempDir()
	mgr := newTestSwarmMgr(t, nil)
	mgr.BucketController().UpdateFromModels([]lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_3_FLASH", Label: "Gemini 3 Flash", QuotaPct: 85, QuotaKnown: true},
		{ModelEnum: "MODEL_DISABLED", Label: "Disabled Model", Disabled: true, QuotaPct: 90, QuotaKnown: true},
	})
	dh, err := NewInboundDaemonHandler(mgr, coordFed, InboundDaemonOptions{DataDir: dir, CompletionPollInterval: -1})
	must(t, err)
	defer dh.Close()
	check(t, dh.opts.AllowedRootAuthorityPubs[coordNum] == rootHex, "missing AllowedRootAuthorityPubs")
	dh.execSem <- struct{}{}
	defer func() { <-dh.execSem }()
	capInfo := dh.LocalCapacity()
	check(t, capInfo.HostLabel != "" && capInfo.CPUCores >= 1 && capInfo.InboundActive == 1 && capInfo.InboundMax >= 1 &&
		len(capInfo.BucketQuotaPct) > 0 && slices.Contains(capInfo.Models, "MODEL_GEMINI_3_FLASH") && !slices.Contains(capInfo.Models, "MODEL_DISABLED"), "bad LocalCapacity: %+v", capInfo)
}

func TestForwardCodeSync_PrepareTaskFailClosedAndMultiRepo(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary required")
	}
	initRepo := func(name string) (string, string) {
		dir := filepath.Join(t.TempDir(), name)
		must(t, os.MkdirAll(dir, 0o755))
		runRemoteCodingGit(t, dir, "init", "-b", "main")
		runRemoteCodingGit(t, dir, "config", "user.name", "Tester")
		runRemoteCodingGit(t, dir, "config", "user.email", "tester@example.com")
		writeFileAndMkdir(t, filepath.Join(dir, "base.txt"), []byte("base-"+name+"\n"), 0o644)
		runRemoteCodingGit(t, dir, "add", "base.txt")
		runRemoteCodingGit(t, dir, "commit", "-m", "init "+name)
		return dir, runRemoteCodingGit(t, dir, "rev-parse", "HEAD")
	}
	repo1, head1 := initRepo("repo1")
	repo2, head2 := initRepo("repo2")
	_, fp1 := resolveLocalGitRepoDir(context.Background(), repo1)
	_, fp2 := resolveLocalGitRepoDir(context.Background(), repo2)
	writeFileAndMkdir(t, filepath.Join(repo1, "dirty1.txt"), []byte("dirty1\n"), 0o644)
	writeFileAndMkdir(t, filepath.Join(repo2, "dirty2.txt"), []byte("dirty2\n"), 0o644)

	selfNum, peerNum := syntheticPeerNumber(150), syntheticPeerNumber(151)
	makeFed := func(autoCheckpoint, failProbe bool) *FederationBridge {
		cl, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
		mgr := newTestSwarmMgr(t, nil)
		b := startTestBridge(t, cl, nil, "", mgr, FederationOptions{SelfNumber: selfNum, AllowedWorkersRaw: peerNum, AutoCheckpointWorkspace: autoCheckpoint})
		seedAutoRoutingCircuit(b.Federation, peerNum, strings.Repeat("f", 64), HostCapacity{FreeSlots: 16, AcceptsSelf: true, UpdatedAt: time.Now().UTC()})
		ctx, stop := context.WithCancel(context.Background())
		t.Cleanup(stop)
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case e, ok := <-srv.sayCh:
					if !ok {
						return
					}
					var msg remoteOpMessage
					if json.Unmarshal([]byte(e.Text), &msg) != nil || msg.NectereOp != OpRepoSyncProbe || failProbe {
						continue
					}
					tips := []string{}
					if msg.RepoFingerprint == fp1 {
						tips = []string{head1}
					} else if msg.RepoFingerprint == fp2 {
						tips = []string{head2}
					}
					b.Federation.handleRepoSyncHeads(remoteOpMessage{NectereOp: OpRepoSyncHeads, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), ProbeID: msg.ProbeID, RepoFingerprint: msg.RepoFingerprint, RepoTips: tips})
				}
			}
		}()
		return b.Federation
	}
	mem := &swarm.MemberRecord{Name: "w1", Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: peerNum}
	task := &swarm.TaskRecord{Name: "t1", TaskID: "t1", Generation: 1, Purpose: "edit", AcceptanceCriteria: "ok"}
	setupSwarm := func(fed *FederationBridge, ws []string, coord string) string {
		s, err := fed.operations.swarms.(*swarm.Manager).InitSwarm(context.Background(), swarm.InitSwarmRequest{Title: coord, GoalPurpose: coord, WorkspaceURIs: ws, CoordinatorConvID: coord})
		must(t, err)
		fed.mu.Lock()
		fed.memberToPeer[memberKey(s.SwarmID, "w1")] = peerNum
		fed.mu.Unlock()
		return s.SwarmID
	}

	fedFail := makeFed(true, true)
	sidFail := setupSwarm(fedFail, []string{repo1}, t.TempDir())
	pCtx, cancelProbe := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelProbe()
	check(t, fedFail.DispatchRemoteTaskWithNotes(pCtx, sidFail, mem, task, nil, "") != nil && len(fedFail.operations.dispatches()) == 0, "probe timeout must fail closed")

	fedDirty := makeFed(false, false)
	sidDirty := setupSwarm(fedDirty, []string{repo1}, "coord-dirty")
	check(t, fedDirty.DispatchRemoteTaskWithNotes(context.Background(), sidDirty, mem, task, nil, "") != nil, "dirty worktree must fail closed")

	fedMulti := makeFed(true, false)
	sidMulti := setupSwarm(fedMulti, []string{repo1, repo2}, "coord-multi")
	spec, sha, specs, shas, csErr := fedMulti.prepareTaskForwardCodeSync(context.Background(), peerNum, sidMulti, "w1", task, []string{repo1, repo2}, false)
	check(t, csErr == nil && spec != nil && sha != "" && len(specs) == 2 && len(shas) == 2 && specs[0].RepoFingerprint == fp1 && specs[1].RepoFingerprint == fp2, "multi-repo sync failed: %v", csErr)
	check(t, runRemoteCodingGit(t, repo1, "rev-parse", "HEAD") == head1 && runRemoteCodingGit(t, repo2, "rev-parse", "HEAD") == head2, "HEAD mutated")
	check(t, len(collectInboundCodeSyncTransfers(remoteOpMessage{CodeSync: spec, CodeSyncSHA256: sha, CodeSyncs: specs, CodeSyncSHA256s: shas})) == 2, "dedup transfers != 2")
}

func TestSelectHostForTask_AndFederationPeerDirectory(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	selfNum, workerNum, parentNum := syntheticPeerNumber(160), syntheticPeerNumber(161), syntheticPeerNumber(162)
	cl, _ := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	bridge := startTestBridge(t, cl, nil, "", nil, FederationOptions{
		SelfNumber: selfNum, AllowedParentsRaw: parentNum, AllowedWorkersRaw: workerNum, HostLabel: "coord-local",
		LocalCapacityFn: func() HostCapacity {
			return HostCapacity{MaxLocalWorkers: 8, FreeSlots: 8, CPUCores: 8, CPUIdlePct: 95, MemTotalBytes: 32 << 30, MemAvailBytes: 25 << 30, DiskFreeBytes: 100 << 30, AvailableTools: []string{"go1.26", "gate_witness", "cmd_exec"}}
		},
	})
	check(t, bridge.Federation.IsAllowedWorker(workerNum, "") && bridge.Federation.IsAllowedWorker(parentNum, "") && !bridge.Federation.IsAllowedParent(workerNum, "") && bridge.Federation.IsAllowedParent(parentNum, ""), "allowlist check failed")

	now, workerCall := time.Now().UTC(), strings.Repeat("a", 64)
	seedAutoRoutingCircuit(bridge.Federation, workerNum, workerCall, HostCapacity{
		HostLabel: "big-worker-64", MaxLocalWorkers: 64, FreeSlots: 64, CPUCores: 64, CPUIdlePct: 95, MemTotalBytes: 128 << 30, MemAvailBytes: 96 << 30, DiskFreeBytes: 500 << 30,
		RoleHint: "worker", SupportsGitRefRemote: true, GoCacheWarm: true, DualLaneReady: true, AvailableTools: []string{"go1.26", "gate_witness", "cmd_exec"}, AcceptsSelf: true, UpdatedAt: now,
	})
	bridge.Federation.mu.Lock()
	c := bridge.Federation.circuits[workerNum]
	c.peerAcceptsSelfKnown, c.peerAcceptsSelf, c.hasCapacitySample = true, true, true
	wrKey := streamKey{SwarmID: "swm-wr", MemberName: "w1"}
	c.streams[wrKey] = &virtualStream{SwarmID: "swm-wr", MemberName: "w1", Role: swarm.RoleWorker}
	bridge.Federation.authorizedStreams[workerNum] = map[streamKey]struct{}{wrKey: {}}
	bridge.Federation.mu.Unlock()

	bridge.Federation.handleWorkReport(ctx, workerNum, workerCall, remoteOpMessage{
		NectereOp: OpWorkReport, MsgID: newMsgID(), SwarmID: "swm-wr", MemberName: "w1", TaskName: "t1",
		Capacity: &HostCapacity{HostLabel: "big-worker-64", FreeSlots: 63, CPUCores: 64, CPUIdlePct: 55, MemTotalBytes: 128 << 30, MemAvailBytes: 96 << 30, DiskFreeBytes: 500 << 30, AvailableTools: []string{"go1.26", "gate_witness", "cmd_exec"}},
	})
	waitUntil(t, 2*time.Second, "handleWorkReport EMA/AcceptsSelf updated", func() bool {
		snap, ok := bridge.Federation.CircuitInfo(workerNum)
		return ok && snap.Capacity.AcceptsSelf && snap.Capacity.CPUIdlePct == 83
	})

	lightRes := bridge.SelectHostForProfile(TaskProfile{SwarmID: "swm-sel", TaskKind: TaskKindLLMWorker, PlacementPolicy: PlacementPolicyAutoResource, Now: now})
	heavyRes := bridge.SelectHostForProfile(TaskProfile{SwarmID: "swm-sel", TaskKind: TaskKindBuildTest, HeavyCompute: true, PlacementPolicy: PlacementPolicyAutoResource, Now: now})
	check(t, lightRes.Winner != nil && lightRes.Winner.IsLocal && heavyRes.Winner != nil && heavyRes.Winner.PeerID == workerNum, "selection failed: light=%+v heavy=%+v", lightRes, heavyRes)

	peers, err := bridge.ListFederationPeers(ctx, swarm.FederationPeerQuery{})
	check(t, err == nil && len(peers) > 0 && peers[0].Eligible && peers[0].PeerNumber == workerNum, "ListFederationPeers: %+v err=%v", peers, err)
	dir := t.TempDir()
	mgr := newTestSwarmMgr(t, nil)
	dh, err := NewInboundDaemonHandler(mgr, bridge.Federation, InboundDaemonOptions{DataDir: dir, CompletionPollInterval: -1})
	must(t, err)
	defer dh.Close()
	baseCap := dh.LocalCapacity()
	check(t, baseCap.AcceptsSelf && baseCap.ActiveWorkers == 0 && baseCap.FreeSlots == baseCap.MaxLocalWorkers, "unexpected base cap: %+v", baseCap)
	dh.mu.Lock()
	dh.inFlightExecs[inboundExecKey{opKind: "task", swarmID: "swm-p", taskName: "t1", memberName: "w1", generation: 1}] = true
	dh.inFlightExecs[inboundExecKey{opKind: "review", swarmID: "swm-p", taskName: "t1", memberName: "v1", generation: 1}] = true
	dh.mu.Unlock()
	busyCap := dh.LocalCapacity()
	check(t, busyCap.ActiveWorkers == 2 && busyCap.InboundActive == 2 && busyCap.FreeSlots == baseCap.MaxLocalWorkers-2, "inbound execs must decrement FreeSlots: %+v", busyCap)
	dh.mu.Lock()
	clear(dh.inFlightExecs)
	dh.mu.Unlock()

	var rollupHookCalled atomic.Bool
	bridge.Federation.mu.Lock()
	bridge.Federation.circuits[workerNum].inbound = true
	bridge.Federation.hooks.OnChildRollupReturn = func(context.Context, InboundMessageContext, string, string, string, json.RawMessage, []byte, *CodeSyncSpec) error {
		rollupHookCalled.Store(true)
		return nil
	}
	bridge.Federation.mu.Unlock()
	bridge.Federation.handleChildRollupReturn(ctx, workerNum, workerCall, remoteOpMessage{NectereOp: OpChildRollupReturn, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), SwarmID: "swm-p", ParentTaskName: "t1", ChildSwarmID: "swm-c", RollupRaw: json.RawMessage(`{}`)})
	check(t, rollupHookCalled.Load(), "expected child_rollup_return accepted")
}
