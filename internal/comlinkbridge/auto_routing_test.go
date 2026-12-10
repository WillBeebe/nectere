package comlinkbridge

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func seedAutoRoutingCircuit(f *FederationBridge, peerNum, callID string, capInfo HostCapacity) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.circuits[peerNum] = &hostCircuit{
		peerNumber:    peerNum,
		callID:        callID,
		state:         CircuitOnline,
		answered:      true,
		protoVersion:  ComlinkProtoV2,
		helloVerified: true,
		capacity:      cloneHostCapacity(capInfo),
		streams:       make(map[streamKey]*virtualStream),
		protocols:     make(map[string]string),
	}
	if callID != "" {
		f.callToPeer[callID] = peerNum
	}
}

func startDialFailHandset(t *testing.T, selfNumber string, failDial *atomic.Bool) (*Client, *atomic.Int32) {
	t.Helper()
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	var dialCalls atomic.Int32
	var writeMu sync.Mutex

	writeJSON := func(v any) {
		raw, _ := json.Marshal(v)
		raw = append(raw, '\n')
		writeMu.Lock()
		_, _ = s2cW.Write(raw)
		writeMu.Unlock()
	}

	go func() {
		defer s2cW.Close()
		sc := bufio.NewScanner(c2sR)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		var nextCall atomic.Int32
		for sc.Scan() {
			var req struct {
				ID     *int64          `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil || req.ID == nil {
				continue
			}
			switch req.Method {
			case "initialize":
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      *req.ID,
					"result": map[string]any{
						"protocolVersion": "2025-06-18",
						"capabilities": map[string]any{
							"experimental": map[string]any{
								EventCapability: map[string]int{"version": EventVersion},
							},
						},
					},
				})
			case "tools/call":
				var tc struct {
					Name string `json:"name"`
				}
				_ = json.Unmarshal(req.Params, &tc)
				if tc.Name == "dial" {
					dialCalls.Add(1)
					if failDial.Load() {
						writeJSON(map[string]any{
							"jsonrpc": "2.0",
							"id":      *req.ID,
							"error":   map[string]any{"code": -32000, "message": "max_calls exhausted"},
						})
						continue
					}
					idx := nextCall.Add(1)
					cid := fmt.Sprintf("%064x", 0xBEEF00+int(idx))
					writeJSON(map[string]any{
						"jsonrpc": "2.0",
						"id":      *req.ID,
						"result":  map[string]any{"structuredContent": map[string]any{"call": cid}},
					})
					continue
				}
				if tc.Name == "register" {
					writeJSON(map[string]any{
						"jsonrpc": "2.0",
						"id":      *req.ID,
						"result":  map[string]any{"structuredContent": map[string]any{"number": selfNumber, "max_calls": 32}},
					})
					continue
				}
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      *req.ID,
					"result":  map[string]any{"structuredContent": map[string]any{"ok": true, "sent": true}},
				})
			}
		}
	}()

	cl, err := ConnectPipes(context.Background(), s2cR, c2sW, ClientOptions{})
	if err != nil {
		t.Fatalf("ConnectPipes: %v", err)
	}
	t.Cleanup(func() {
		cl.Close()
		_ = c2sR.Close()
	})
	return cl, &dialCalls
}

func TestAutoRouting_FailClosedOnEmptyNilAndUnverifiedPeers(t *testing.T) {
	// 1. Nil FederationBridge and nil Bridge must fail closed without panicking.
	var nilFed *FederationBridge
	if p, ok := nilFed.SelectBestRemotePeer(PeerSelectionRequest{TargetFamily: "google"}); ok || p != "" {
		t.Fatalf("nil FederationBridge.SelectBestRemotePeer = (%q, %v), want (\"\", false)", p, ok)
	}
	if p, _, ok := nilFed.PickHostForTask("google"); ok || p != "" {
		t.Fatalf("nil FederationBridge.PickHostForTask = (%q, %v), want (\"\", false)", p, ok)
	}
	if nilFed.DualLaneEnabled() {
		t.Fatal("nil FederationBridge.DualLaneEnabled = true, want false")
	}
	if err := nilFed.BindBulkCall(syntheticPeerNumber(1), "call-b"); err == nil {
		t.Fatal("nil FederationBridge.BindBulkCall succeeded, want error")
	}
	if _, err := nilFed.EnsureDualLaneBulkCall(context.Background(), syntheticPeerNumber(1)); err == nil {
		t.Fatal("nil FederationBridge.EnsureDualLaneBulkCall succeeded, want error")
	}

	var nilBridge *Bridge
	if p, ok := nilBridge.SelectBestRemotePeer(PeerSelectionRequest{}); ok || p != "" {
		t.Fatalf("nil Bridge.SelectBestRemotePeer = (%q, %v), want (\"\", false)", p, ok)
	}
	if p, _, ok := nilBridge.PickHostForTask("google"); ok || p != "" {
		t.Fatalf("nil Bridge.PickHostForTask = (%q, %v), want (\"\", false)", p, ok)
	}
	if nilBridge.DualLaneEnabled() {
		t.Fatal("nil Bridge.DualLaneEnabled = true, want false")
	}
	if err := nilBridge.BindBulkCall(syntheticPeerNumber(1), "call-b"); err == nil {
		t.Fatal("nil Bridge.BindBulkCall succeeded, want error")
	}
	if _, err := nilBridge.EnsureDualLaneBulkCall(context.Background(), syntheticPeerNumber(1)); err == nil {
		t.Fatal("nil Bridge.EnsureDualLaneBulkCall succeeded, want error")
	}

	// 2. Empty circuit map fails closed.
	selfNum := syntheticPeerNumber(99)
	fed := NewFederationBridgeWithOptions(nil, nil, FederationOptions{SelfNumber: selfNum})
	defer fed.Close()

	if p, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{PreferredRole: "verifier_farm"}); ok || p != "" {
		t.Fatalf("empty circuits SelectBestRemotePeer = (%q, %v), want (\"\", false)", p, ok)
	}
	if p, _, ok := fed.PickHostForTask("anthropic"); ok || p != "" {
		t.Fatalf("empty circuits PickHostForTask = (%q, %v), want (\"\", false)", p, ok)
	}

	// 3. Empty peerNumber and unknown peer fail closed on DualLane helpers.
	for _, emptyPeer := range []string{"", "   "} {
		if err := fed.BindBulkCall(emptyPeer, "call-b"); err == nil {
			t.Fatalf("BindBulkCall(%q) succeeded, want error", emptyPeer)
		}
		if cid, err := fed.EnsureDualLaneBulkCall(context.Background(), emptyPeer); err == nil || cid != "" {
			t.Fatalf("EnsureDualLaneBulkCall(%q) = (%q, %v), want (\"\", error)", emptyPeer, cid, err)
		}
	}
	if cid, err := fed.EnsureDualLaneBulkCall(context.Background(), syntheticPeerNumber(77)); err == nil || cid != "" {
		t.Fatalf("EnsureDualLaneBulkCall(unknown) = (%q, %v), want (\"\", error)", cid, err)
	}

	// 4. Non-online, unverified, v1, self, and workspace-only circuits are rejected.
	now := time.Now().UTC()
	wsPeer := syntheticPeerNumber(5)
	if err := fed.SetWorkspacePeers(wsPeer); err != nil {
		t.Fatalf("SetWorkspacePeers: %v", err)
	}

	fed.mu.Lock()
	fed.circuits[syntheticPeerNumber(1)] = &hostCircuit{
		peerNumber: syntheticPeerNumber(1), callID: "c1", state: CircuitHandshaking,
		protoVersion: ComlinkProtoV2, helloVerified: true,
		capacity: HostCapacity{FreeSlots: 64, UpdatedAt: now},
	}
	fed.circuits[syntheticPeerNumber(2)] = &hostCircuit{
		peerNumber: syntheticPeerNumber(2), callID: "c2", state: CircuitOnline,
		protoVersion: ComlinkProtoV2, helloVerified: false,
		capacity: HostCapacity{FreeSlots: 64, UpdatedAt: now},
	}
	fed.circuits[syntheticPeerNumber(3)] = &hostCircuit{
		peerNumber: syntheticPeerNumber(3), callID: "c3", state: CircuitOnline,
		protoVersion: ComlinkProtoV1, helloVerified: false,
		capacity: HostCapacity{FreeSlots: 64, UpdatedAt: now},
	}
	fed.circuits[selfNum] = &hostCircuit{
		peerNumber: selfNum, callID: "c-self", state: CircuitOnline,
		protoVersion: ComlinkProtoV2, helloVerified: true,
		capacity: HostCapacity{FreeSlots: 64, UpdatedAt: now},
	}
	fed.circuits[wsPeer] = &hostCircuit{
		peerNumber: wsPeer, callID: "c-ws", state: CircuitOnline,
		protoVersion: ComlinkProtoV2, helloVerified: true,
		capacity: HostCapacity{FreeSlots: 64, UpdatedAt: now},
		streams:  make(map[streamKey]*virtualStream),
	}
	fed.mu.Unlock()

	if p, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{Now: now}); ok || p != "" {
		t.Fatalf("SelectBestRemotePeer selected ineligible peer %q, want (\"\", false)", p)
	}
	if cid, err := fed.EnsureDualLaneBulkCall(context.Background(), syntheticPeerNumber(1)); err == nil || cid != "" {
		t.Fatalf("EnsureDualLaneBulkCall(handshaking) = (%q, %v), want error", cid, err)
	}
	if cid, err := fed.EnsureDualLaneBulkCall(context.Background(), syntheticPeerNumber(2)); err == nil || cid != "" {
		t.Fatalf("EnsureDualLaneBulkCall(unverified v2) = (%q, %v), want error", cid, err)
	}
}

func TestAutoRouting_HealthyStaleAndExhaustedBucketFiltering(t *testing.T) {
	now := time.Date(2026, 12, 9, 3, 0, 0, 0, time.UTC)
	fed := NewFederationBridgeWithOptions(nil, nil, FederationOptions{
		SelfNumber: syntheticPeerNumber(100),
	})
	defer fed.Close()

	// Stale heartbeat (91s > default 90s MaxStaleness) — must be excluded.
	stalePeer := syntheticPeerNumber(1)
	seedAutoRoutingCircuit(fed, stalePeer, "c-stale", HostCapacity{
		FreeSlots:            64,
		RoleHint:             "verifier_farm",
		SupportsGitRefRemote: true,
		FamilyQuotaPct:       map[string]int{"anthropic": 100},
		BucketQuotaPct:       map[string]int{"anthropic-wtu": 100},
		UpdatedAt:            now.Add(-91 * time.Second),
	})

	// Exhausted bucket (2% <= 2% threshold) — must be excluded.
	exhaustedBucketPeer := syntheticPeerNumber(2)
	seedAutoRoutingCircuit(fed, exhaustedBucketPeer, "c-exhausted-bucket", HostCapacity{
		FreeSlots:            64,
		RoleHint:             "verifier_farm",
		SupportsGitRefRemote: true,
		FamilyQuotaPct:       map[string]int{"anthropic": 100},
		BucketQuotaPct:       map[string]int{"anthropic-wtu": 2},
		UpdatedAt:            now,
	})

	// Exhausted family (0% <= 0% threshold) — must be excluded.
	exhaustedFamilyPeer := syntheticPeerNumber(3)
	seedAutoRoutingCircuit(fed, exhaustedFamilyPeer, "c-exhausted-fam", HostCapacity{
		FreeSlots:            64,
		RoleHint:             "verifier_farm",
		SupportsGitRefRemote: true,
		FamilyQuotaPct:       map[string]int{"anthropic": 0},
		BucketQuotaPct:       map[string]int{"anthropic-wtu": 90},
		UpdatedAt:            now,
	})

	// Insufficient FreeSlots (< MinFreeSlots=4) — must be excluded.
	lowSlotsPeer := syntheticPeerNumber(4)
	seedAutoRoutingCircuit(fed, lowSlotsPeer, "c-low-slots", HostCapacity{
		FreeSlots:            3,
		RoleHint:             "verifier_farm",
		SupportsGitRefRemote: true,
		FamilyQuotaPct:       map[string]int{"anthropic": 100},
		BucketQuotaPct:       map[string]int{"anthropic-wtu": 100},
		UpdatedAt:            now,
	})

	// Missing git_ref when RequireGitRef=true — must be excluded.
	noGitRefPeer := syntheticPeerNumber(5)
	seedAutoRoutingCircuit(fed, noGitRefPeer, "c-no-gitref", HostCapacity{
		FreeSlots:            64,
		RoleHint:             "verifier_farm",
		SupportsGitRefRemote: false,
		FamilyQuotaPct:       map[string]int{"anthropic": 100},
		BucketQuotaPct:       map[string]int{"anthropic-wtu": 100},
		UpdatedAt:            now,
	})

	// Healthy boundary peer at exact 90s staleness with 3% bucket quota — eligible.
	healthyPeer := syntheticPeerNumber(6)
	seedAutoRoutingCircuit(fed, healthyPeer, "c-healthy", HostCapacity{
		FreeSlots:            20,
		RoleHint:             "general",
		SupportsGitRefRemote: true,
		FamilyQuotaPct:       map[string]int{"anthropic": 50},
		BucketQuotaPct:       map[string]int{"anthropic-wtu": 3},
		RTTMs:                15,
		WakeP95Ms:            250,
		UpdatedAt:            now.Add(-90 * time.Second),
	})

	got, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{
		TargetFamily:  "anthropic",
		TargetBucket:  "anthropic-wtu",
		PreferredRole: "verifier_farm",
		RequireGitRef: true,
		MinFreeSlots:  4,
		Now:           now,
	})
	if !ok || got != healthyPeer {
		t.Fatalf("SelectBestRemotePeer = (%q, %v), want %q", got, ok, healthyPeer)
	}

	// ExcludePeers filters out healthyPeer, leaving no eligible peers -> fail closed.
	gotExcluded, okExcluded := fed.SelectBestRemotePeer(PeerSelectionRequest{
		TargetFamily:  "anthropic",
		TargetBucket:  "anthropic-wtu",
		PreferredRole: "verifier_farm",
		RequireGitRef: true,
		MinFreeSlots:  4,
		ExcludePeers:  map[string]bool{healthyPeer: true},
		Now:           now,
	})
	if okExcluded || gotExcluded != "" {
		t.Fatalf("SelectBestRemotePeer with ExcludePeers = (%q, %v), want (\"\", false)", gotExcluded, okExcluded)
	}

	// Custom MaxStaleness=30s excludes the 90s-old healthyPeer as well.
	gotTooOld, okTooOld := fed.SelectBestRemotePeer(PeerSelectionRequest{
		TargetFamily:  "anthropic",
		TargetBucket:  "anthropic-wtu",
		RequireGitRef: true,
		MinFreeSlots:  4,
		MaxStaleness:  30 * time.Second,
		Now:           now,
	})
	if okTooOld || gotTooOld != "" {
		t.Fatalf("SelectBestRemotePeer with MaxStaleness=30s = (%q, %v), want (\"\", false)", gotTooOld, okTooOld)
	}
}

func TestAutoRouting_VerifierFarmPreferenceAndPickHostForTask(t *testing.T) {
	now := time.Now().UTC()
	fed := NewFederationBridgeWithOptions(nil, nil, FederationOptions{
		SelfNumber: syntheticPeerNumber(100),
	})
	defer fed.Close()

	generalPeer := syntheticPeerNumber(1)
	seedAutoRoutingCircuit(fed, generalPeer, "c-gen", HostCapacity{
		FreeSlots:            32,
		RoleHint:             "general",
		SupportsGitRefRemote: true,
		FamilyQuotaPct:       map[string]int{"anthropic": 80, "google": 90},
		BucketQuotaPct:       map[string]int{"anthropic-wtu": 80},
		RTTMs:                10,
		WakeP95Ms:            200,
		UpdatedAt:            now,
	})

	verifierFarmPeer := syntheticPeerNumber(2)
	seedAutoRoutingCircuit(fed, verifierFarmPeer, "c-vf", HostCapacity{
		FreeSlots:            28,
		RoleHint:             "verifier_farm",
		SupportsGitRefRemote: true,
		FamilyQuotaPct:       map[string]int{"anthropic": 75, "google": 14}, // google < 15% threshold in PickHostForTask
		BucketQuotaPct:       map[string]int{"anthropic-wtu": 75},
		RTTMs:                12,
		WakeP95Ms:            250,
		UpdatedAt:            now,
	})

	edgePeer := syntheticPeerNumber(3)
	seedAutoRoutingCircuit(fed, edgePeer, "c-edge", HostCapacity{
		FreeSlots:            64,
		RoleHint:             "edge",
		SupportsGitRefRemote: true,
		FamilyQuotaPct:       map[string]int{"anthropic": 95, "google": 95},
		BucketQuotaPct:       map[string]int{"anthropic-wtu": 95},
		RTTMs:                5,
		WakeP95Ms:            100,
		UpdatedAt:            now,
	})

	// PreferredRole="verifier_farm" selects verifierFarmPeer over generalPeer and penalizes edgePeer.
	gotVF, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{
		TargetFamily:  "anthropic",
		TargetBucket:  "anthropic-wtu",
		PreferredRole: "verifier_farm",
		RequireGitRef: true,
		Now:           now,
	})
	if !ok || gotVF != verifierFarmPeer {
		t.Fatalf("SelectBestRemotePeer(verifier_farm) = (%q, %v), want %q", gotVF, ok, verifierFarmPeer)
	}

	// PreferredRole="edge" grants edgePeer the role bonus instead of the penalty.
	gotEdge, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{
		TargetFamily:  "anthropic",
		TargetBucket:  "anthropic-wtu",
		PreferredRole: "edge",
		Now:           now,
	})
	if !ok || gotEdge != edgePeer {
		t.Fatalf("SelectBestRemotePeer(edge) = (%q, %v), want %q", gotEdge, ok, edgePeer)
	}

	// PickHostForTask excludes verifierFarmPeer for "google" (14% < 15%) and picks edgePeer (64 slots).
	pickedPeer, pickedCap, ok := fed.PickHostForTask("google")
	if !ok || pickedPeer != edgePeer {
		t.Fatalf("PickHostForTask(google) = (%q, %v), want %q", pickedPeer, ok, edgePeer)
	}
	// Mutating returned HostCapacity must not mutate internal circuit capacity (deep clone).
	pickedCap.FamilyQuotaPct["google"] = 0
	_, checkCap, ok := fed.PickHostForTask("google")
	if !ok || checkCap.FamilyQuotaPct["google"] != 95 {
		t.Fatalf("PickHostForTask returned shared map reference; got %d, want 95", checkCap.FamilyQuotaPct["google"])
	}
}

func TestAutoRouting_DeterministicTieBreaking(t *testing.T) {
	now := time.Date(2026, 12, 9, 3, 5, 0, 0, time.UTC)
	fed := NewFederationBridgeWithOptions(nil, nil, FederationOptions{
		SelfNumber: syntheticPeerNumber(200),
	})
	defer fed.Close()

	// Create 8 peers with identical scores/capacities.
	peers := make([]string, 0, 8)
	for i := 10; i < 18; i++ {
		p := syntheticPeerNumber(i)
		peers = append(peers, p)
		seedAutoRoutingCircuit(fed, p, fmt.Sprintf("call-tie-%d", i), HostCapacity{
			FreeSlots:            32,
			RoleHint:             "verifier_farm",
			SupportsGitRefRemote: true,
			FamilyQuotaPct:       map[string]int{"anthropic": 80},
			BucketQuotaPct:       map[string]int{"anthropic-wtu": 80},
			RTTMs:                10,
			WakeP95Ms:            200,
			UpdatedAt:            now,
		})
	}
	wantSmallest := peers[0]
	for _, p := range peers[1:] {
		if p < wantSmallest {
			wantSmallest = p
		}
	}

	for iter := 0; iter < 50; iter++ {
		gotSel, ok := fed.SelectBestRemotePeer(PeerSelectionRequest{
			TargetFamily:  "anthropic",
			TargetBucket:  "anthropic-wtu",
			PreferredRole: "verifier_farm",
			RequireGitRef: true,
			Now:           now,
		})
		if !ok || gotSel != wantSmallest {
			t.Fatalf("iter %d: SelectBestRemotePeer = (%q, %v), want deterministic %q", iter, gotSel, ok, wantSmallest)
		}

		gotPick, _, ok := fed.PickHostForTask("anthropic")
		if !ok || gotPick != wantSmallest {
			t.Fatalf("iter %d: PickHostForTask = (%q, %v), want deterministic %q", iter, gotPick, ok, wantSmallest)
		}
	}
}

func TestAutoRouting_DualLaneAutoBindAndFailOpen(t *testing.T) {
	selfNum := syntheticPeerNumber(1)
	peerNum := syntheticPeerNumber(2)

	t.Run("DisabledEnvDoesNotDialBulkLane", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "false")
		client, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
		defer client.Close()

		bridge := StartWithClientOptions(context.Background(), client, nil, "", nil, FederationOptions{
			SelfNumber: selfNum,
		})
		defer bridge.Close()

		if bridge.DualLaneEnabled() {
			t.Fatal("DualLaneEnabled() = true, want false")
		}
		ctrlCall := strings.Repeat("1", 64)
		seedAutoRoutingCircuit(bridge.Federation, peerNum, ctrlCall, HostCapacity{
			FreeSlots: 32,
			UpdatedAt: time.Now().UTC(),
		})

		gotCall, err := bridge.EnsureDualLaneBulkCall(context.Background(), peerNum)
		if err != nil {
			t.Fatalf("EnsureDualLaneBulkCall: %v", err)
		}
		if gotCall != ctrlCall {
			t.Fatalf("gotCall = %q, want primary control call %q", gotCall, ctrlCall)
		}
		srv.mu.Lock()
		dials := srv.dialCount
		srv.mu.Unlock()
		if dials != 0 {
			t.Fatalf("dialCount = %d, want 0 when DualLane disabled", dials)
		}
		if snap, ok := bridge.Federation.CircuitInfo(peerNum); !ok || snap.BulkCallID != "" {
			t.Fatalf("expected empty BulkCallID when DualLane disabled, got %+v", snap)
		}
	})

	t.Run("EnvEnabledAutoBindsRoutesBulkAndKeepsPrimaryOnlineOnAnswer", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "true")
		client, events, srv := startFakeHandset(t, selfNum, nil)
		defer client.Close()

		bridge := StartWithClientOptions(context.Background(), client, events, "", nil, FederationOptions{
			SelfNumber: selfNum,
		})
		defer bridge.Close()

		if !bridge.DualLaneEnabled() {
			t.Fatal("DualLaneEnabled() = false, want true from NECTERE_COMLINK_DUAL_LANE=true")
		}
		ctrlCall := strings.Repeat("2", 64)
		seedAutoRoutingCircuit(bridge.Federation, peerNum, ctrlCall, HostCapacity{
			FreeSlots: 48,
			RoleHint:  "verifier_farm",
			UpdatedAt: time.Now().UTC(),
		})

		// Concurrent EnsureDualLaneBulkCall invocations dial at most once and converge on the same bulkCallID.
		const callers = 12
		results := make(chan string, callers)
		errs := make(chan error, callers)
		var wg sync.WaitGroup
		for i := 0; i < callers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				cid, err := bridge.EnsureDualLaneBulkCall(context.Background(), peerNum)
				if err != nil {
					errs <- err
					return
				}
				results <- cid
			}()
		}
		wg.Wait()
		close(results)
		close(errs)
		for err := range errs {
			t.Fatalf("concurrent EnsureDualLaneBulkCall error: %v", err)
		}

		var bulkCall string
		for cid := range results {
			if cid == "" || cid == ctrlCall {
				t.Fatalf("expected distinct bulk callID, got %q (ctrl=%q)", cid, ctrlCall)
			}
			if bulkCall == "" {
				bulkCall = cid
			} else if cid != bulkCall {
				t.Fatalf("divergent bulk callIDs: %q vs %q", cid, bulkCall)
			}
		}

		srv.mu.Lock()
		dials := srv.dialCount
		srv.mu.Unlock()
		if dials != 1 {
			t.Fatalf("dialCount = %d, want exactly 1 across %d concurrent callers", dials, callers)
		}

		snap, ok := bridge.Federation.CircuitInfo(peerNum)
		if !ok || snap.BulkCallID != bulkCall {
			t.Fatalf("CircuitInfo.BulkCallID = %q, want %q", snap.BulkCallID, bulkCall)
		}

		// Remote peer answering the secondary bulkCallID must NOT reset primary circuit handshake state.
		if !bridge.Federation.HandleEvent(context.Background(), Event{Type: "answer", Call: bulkCall, From: peerNum}) {
			t.Fatal("HandleEvent(answer on bulkCallID) returned false, want true")
		}
		snap, ok = bridge.Federation.CircuitInfo(peerNum)
		if !ok || snap.State != CircuitOnline || !snap.HelloVerified || snap.ProtoVersion != ComlinkProtoV2 || snap.CallID != ctrlCall {
			t.Fatalf("answer on bulkCallID corrupted primary circuit: %+v", snap)
		}

		// SendTransfer routes OpArtifactChunk onto the auto-bound bulkCallID.
		payload := make([]byte, ChunkRawBytes+64)
		_, _ = rand.Read(payload)
		if _, _, err := bridge.Federation.SendTransfer(context.Background(), peerNum, "swm-auto", "ver1", "t1", ChunkKindArtifact, payload); err != nil {
			t.Fatalf("SendTransfer: %v", err)
		}
		for i := 0; i < 2; i++ {
			msg := <-srv.sayCh
			if msg.Call != bulkCall {
				t.Fatalf("chunk %d sent on %q, want auto-bound bulkCall %q", i, msg.Call, bulkCall)
			}
		}

		// Bridge.SelectBestRemotePeer and Bridge.PickHostForTask work through Bridge wrapper.
		if best, ok := bridge.SelectBestRemotePeer(PeerSelectionRequest{PreferredRole: "verifier_farm"}); !ok || best != peerNum {
			t.Fatalf("Bridge.SelectBestRemotePeer = (%q, %v), want %q", best, ok, peerNum)
		}
		if picked, _, ok := bridge.PickHostForTask("google"); !ok || picked != peerNum {
			t.Fatalf("Bridge.PickHostForTask = (%q, %v), want %q", picked, ok, peerNum)
		}
	})

	t.Run("BulkDialErrorFailsOpenToControlLaneSafely", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "true")
		var failDial atomic.Bool
		failDial.Store(true)
		cl, dialCalls := startDialFailHandset(t, selfNum, &failDial)

		fed := NewFederationBridgeWithOptions(cl, nil, FederationOptions{SelfNumber: selfNum})
		defer fed.Close()

		ctrlCall := strings.Repeat("3", 64)
		seedAutoRoutingCircuit(fed, peerNum, ctrlCall, HostCapacity{
			FreeSlots: 16,
			UpdatedAt: time.Now().UTC(),
		})

		gotCall, err := fed.EnsureDualLaneBulkCall(context.Background(), peerNum)
		if err != nil {
			t.Fatalf("EnsureDualLaneBulkCall on dial error returned err=%v, want fail-open to control lane", err)
		}
		if gotCall != ctrlCall {
			t.Fatalf("gotCall = %q, want control lane fallback %q", gotCall, ctrlCall)
		}
		if dialCalls.Load() != 1 {
			t.Fatalf("dialCalls = %d, want 1", dialCalls.Load())
		}
		snap, ok := fed.CircuitInfo(peerNum)
		if !ok || snap.State != CircuitOnline || !snap.HelloVerified || snap.BulkCallID != "" || snap.CallID != ctrlCall {
			t.Fatalf("circuit state corrupted after bulk dial error: %+v", snap)
		}

		// Once handset dial recovers, a subsequent EnsureDualLaneBulkCall succeeds and binds bulkCallID.
		failDial.Store(false)
		bulkCall, err := fed.EnsureDualLaneBulkCall(context.Background(), peerNum)
		if err != nil {
			t.Fatalf("EnsureDualLaneBulkCall after recovery: %v", err)
		}
		if bulkCall == "" || bulkCall == ctrlCall {
			t.Fatalf("expected new bulkCall after recovery, got %q", bulkCall)
		}
		if snap, ok := fed.CircuitInfo(peerNum); !ok || snap.BulkCallID != bulkCall {
			t.Fatalf("CircuitInfo.BulkCallID = %q, want %q", snap.BulkCallID, bulkCall)
		}
	})

	t.Run("CloseRemoteMemberCleansUpBulkCall", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "true")
		client, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
		defer client.Close()

		fed := NewFederationBridgeWithOptions(client, nil, FederationOptions{SelfNumber: selfNum})
		defer fed.Close()

		ctrlCall := strings.Repeat("4", 64)
		seedAutoRoutingCircuit(fed, peerNum, ctrlCall, HostCapacity{FreeSlots: 16, UpdatedAt: time.Now().UTC()})
		sk := streamKey{SwarmID: "swm-close", MemberName: "v1"}
		fed.mu.Lock()
		fed.circuits[peerNum].streams[sk] = &virtualStream{SwarmID: "swm-close", MemberName: "v1", Role: swarm.RoleVerifier}
		fed.memberToPeer[memberKey("swm-close", "v1")] = peerNum
		fed.mu.Unlock()

		bulkCall, err := fed.EnsureDualLaneBulkCall(context.Background(), peerNum)
		if err != nil || bulkCall == "" || bulkCall == ctrlCall {
			t.Fatalf("EnsureDualLaneBulkCall = (%q, %v)", bulkCall, err)
		}

		if err := fed.CloseRemoteMember(context.Background(), "swm-close", &swarm.MemberRecord{Name: "v1"}); err != nil {
			t.Fatalf("CloseRemoteMember: %v", err)
		}

		fed.mu.Lock()
		_, hasCtrl := fed.callToPeer[ctrlCall]
		_, hasBulk := fed.callToPeer[bulkCall]
		_, hasCircuit := fed.circuits[peerNum]
		fed.mu.Unlock()
		if hasCtrl || hasBulk || hasCircuit {
			t.Fatalf("expected circuit and both calls cleaned up: ctrl=%v bulk=%v circuit=%v", hasCtrl, hasBulk, hasCircuit)
		}

		srv.mu.Lock()
		hungup := append([]string(nil), srv.hungupCalls...)
		srv.mu.Unlock()
		if len(hungup) != 2 {
			t.Fatalf("expected Hangup on both ctrl and bulk calls, got %v", hungup)
		}
	})

	t.Run("InboundBulkLaneSayProcessesChunksAcksAndIsolatesNonBulkOps", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "true")
		client, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
		defer client.Close()

		fed := NewFederationBridgeWithOptions(client, nil, FederationOptions{
			SelfNumber: selfNum,
			Hooks: FederationHooks{
				OnBackpressure: func(context.Context, string, int, uint64) {
					t.Errorf("unexpected OnBackpressure invoked on DualLane bulk call")
				},
			},
		})
		defer fed.Close()

		ctrlCall := strings.Repeat("5", 64)
		seedAutoRoutingCircuit(fed, peerNum, ctrlCall, HostCapacity{
			FreeSlots: 24,
			UpdatedAt: time.Now().UTC(),
		})

		bulkCall, err := fed.EnsureDualLaneBulkCall(context.Background(), peerNum)
		if err != nil || bulkCall == "" || bulkCall == ctrlCall {
			t.Fatalf("EnsureDualLaneBulkCall = (%q, %v)", bulkCall, err)
		}

		// 1. Inbound OpArtifactChunk frames on bulkCall must be reassembled and ACKed on bulkCall.
		inPayload := make([]byte, ChunkRawBytes+256)
		_, _ = rand.Read(inPayload)
		frames, wantSHA, err := SplitIntoChunks("", ChunkKindArtifact, inPayload, fed.maxTransferBytes)
		if err != nil {
			t.Fatalf("SplitIntoChunks: %v", err)
		}
		if len(frames) < 2 {
			t.Fatalf("expected >=2 frames, got %d", len(frames))
		}
		for i := range frames {
			fr := frames[i]
			raw, mErr := json.Marshal(remoteOpMessage{
				NectereOp:    OpArtifactChunk,
				ProtoVersion: ComlinkProtoV2,
				MsgID:        newMsgID(),
				SwarmID:      "swm-bulk-in",
				MemberName:   "w1",
				TaskName:     "t1",
				Chunk:        &fr,
			})
			if mErr != nil {
				t.Fatalf("marshal chunk %d: %v", i, mErr)
			}
			if !fed.HandleEvent(context.Background(), Event{Type: "say", Call: bulkCall, From: peerNum, Text: string(raw)}) {
				t.Fatalf("HandleEvent(say chunk %d on bulkCall) returned false", i)
			}
		}

		kind, gotSHA, gotData, ok := fed.TakeCompletedTransfer(peerNum, frames[0].TransferID)
		if !ok || kind != ChunkKindArtifact || gotSHA != wantSHA || string(gotData) != string(inPayload) {
			t.Fatalf("TakeCompletedTransfer = (ok=%v kind=%q sha=%q len=%d), want (true %q %q %d)",
				ok, kind, gotSHA, len(gotData), ChunkKindArtifact, wantSHA, len(inPayload))
		}

		ackOp := waitForSayOp(t, srv, bulkCall, OpArtifactAck, 2*time.Second)
		if ackOp.Ack == nil || !ackOp.Ack.Complete || ackOp.Ack.TransferID != frames[0].TransferID {
			t.Fatalf("expected complete OpArtifactAck on bulkCall %s, got %+v", bulkCall, ackOp.Ack)
		}

		// 2. Inbound OpArtifactAck on bulkCall must complete the tracked outbound transfer.
		outXferID, _, err := fed.SendTransfer(context.Background(), peerNum, "swm-bulk-out", "w1", "t2", ChunkKindArtifact, []byte("outbound-ack-test"))
		if err != nil {
			t.Fatalf("SendTransfer: %v", err)
		}
		// Drain the outbound chunk say frame.
		outMsg := <-srv.sayCh
		if outMsg.Call != bulkCall {
			t.Fatalf("outbound chunk sent on %q, want %q", outMsg.Call, bulkCall)
		}
		ackRaw, _ := json.Marshal(remoteOpMessage{
			NectereOp:    OpArtifactAck,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        newMsgID(),
			SwarmID:      "swm-bulk-out",
			MemberName:   "w1",
			TaskName:     "t2",
			Ack:          &ChunkAck{TransferID: outXferID, Complete: true},
		})
		if !fed.HandleEvent(context.Background(), Event{Type: "say", Call: bulkCall, From: peerNum, Text: string(ackRaw)}) {
			t.Fatal("HandleEvent(say OpArtifactAck on bulkCall) returned false")
		}
		if _, stillPending := fed.outboundTransfers.Complete(outXferID, peerNum); stillPending {
			t.Fatal("outbound transfer was still pending after inbound OpArtifactAck on bulkCall")
		}

		// 3. Non-bulk ops arriving on bulkCall must be ignored for lane isolation.
		nonBulkRaw, _ := json.Marshal(remoteOpMessage{
			NectereOp:    OpBackpressure,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        newMsgID(),
			QueueDepth:   99,
			Dropped:      1,
		})
		if !fed.HandleEvent(context.Background(), Event{Type: "say", Call: bulkCall, From: peerNum, Text: string(nonBulkRaw)}) {
			t.Fatal("HandleEvent(non-bulk say on bulkCall) returned false")
		}
	})

	t.Run("MidDialCircuitDropOrCloseDoesNotLeakOrPoisonBulkCall", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "true")

		for _, dropMode := range []string{"reconnecting", "closed"} {
			t.Run(dropMode, func(t *testing.T) {
				c2sR, c2sW := io.Pipe()
				s2cR, s2cW := io.Pipe()
				dialEntered := make(chan struct{})
				releaseDial := make(chan struct{})
				hangupCh := make(chan string, 8)
				orphanBulkCall := fmt.Sprintf("%064x", 0xDEAD01)
				var writeMu sync.Mutex
				writeJSON := func(v any) {
					raw, _ := json.Marshal(v)
					raw = append(raw, '\n')
					writeMu.Lock()
					_, _ = s2cW.Write(raw)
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
						switch req.Method {
						case "initialize":
							writeJSON(map[string]any{
								"jsonrpc": "2.0",
								"id":      *req.ID,
								"result": map[string]any{
									"protocolVersion": "2025-06-18",
									"capabilities": map[string]any{
										"experimental": map[string]any{
											EventCapability: map[string]int{"version": EventVersion},
										},
									},
								},
							})
						case "tools/call":
							var tc struct {
								Name      string         `json:"name"`
								Arguments map[string]any `json:"arguments"`
							}
							_ = json.Unmarshal(req.Params, &tc)
							switch tc.Name {
							case "dial":
								close(dialEntered)
								<-releaseDial
								writeJSON(map[string]any{
									"jsonrpc": "2.0",
									"id":      *req.ID,
									"result":  map[string]any{"structuredContent": map[string]any{"call": orphanBulkCall}},
								})
							case "hangup":
								cid, _ := tc.Arguments["call"].(string)
								hangupCh <- cid
								writeJSON(map[string]any{
									"jsonrpc": "2.0",
									"id":      *req.ID,
									"result":  map[string]any{"structuredContent": map[string]any{"ok": true}},
								})
							default:
								writeJSON(map[string]any{
									"jsonrpc": "2.0",
									"id":      *req.ID,
									"result":  map[string]any{"structuredContent": map[string]any{"ok": true}},
								})
							}
						}
					}
				}()

				cl, err := ConnectPipes(context.Background(), s2cR, c2sW, ClientOptions{})
				if err != nil {
					t.Fatalf("ConnectPipes: %v", err)
				}
				t.Cleanup(func() {
					cl.Close()
					_ = c2sR.Close()
				})

				fed := NewFederationBridgeWithOptions(cl, nil, FederationOptions{
					SelfNumber:      selfNum,
					RedialBaseDelay: 5 * time.Second,
					RedialMaxDelay:  10 * time.Second,
				})
				defer fed.Close()

				ctrlCall := strings.Repeat("6", 64)
				seedAutoRoutingCircuit(fed, peerNum, ctrlCall, HostCapacity{
					FreeSlots: 16,
					UpdatedAt: time.Now().UTC(),
				})
				if dropMode == "reconnecting" {
					// Attach an active stream so primary hangup transitions circuit to CircuitReconnecting.
					fed.mu.Lock()
					sk := streamKey{SwarmID: "swm-drop", MemberName: "w1"}
					fed.circuits[peerNum].streams[sk] = &virtualStream{SwarmID: "swm-drop", MemberName: "w1", Role: swarm.RoleWorker}
					fed.mu.Unlock()
				}

				type dialRes struct {
					callID string
					err    error
				}
				resCh := make(chan dialRes, 2)
				go func() {
					cid, dErr := fed.EnsureDualLaneBulkCall(context.Background(), peerNum)
					resCh <- dialRes{cid, dErr}
				}()

				// Wait until client.Dial is actively in flight.
				select {
				case <-dialEntered:
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for bulk client.Dial to start")
				}

				// Launch a second concurrent waiter to verify doneCh wakes it cleanly too.
				go func() {
					cid, dErr := fed.EnsureDualLaneBulkCall(context.Background(), peerNum)
					resCh <- dialRes{cid, dErr}
				}()
				time.Sleep(15 * time.Millisecond)

				// Drop primary circuit mid-dial.
				if !fed.HandleEvent(context.Background(), Event{Type: "hangup", Call: ctrlCall, From: peerNum}) {
					t.Fatal("HandleEvent(hangup ctrlCall) returned false")
				}

				// Now let client.Dial return orphanBulkCall.
				close(releaseDial)

				for i := 0; i < 2; i++ {
					select {
					case r := <-resCh:
						if r.err == nil || r.callID != "" {
							t.Fatalf("caller %d: EnsureDualLaneBulkCall after mid-dial %s = (%q, %v), want (\"\", error)", i, dropMode, r.callID, r.err)
						}
					case <-time.After(3 * time.Second):
						t.Fatalf("timed out waiting for EnsureDualLaneBulkCall caller %d", i)
					}
				}

				// Verify orphanBulkCall was hung up on the handset.
				select {
				case hu := <-hangupCh:
					if hu != orphanBulkCall {
						t.Fatalf("hung up %q, want orphanBulkCall %q", hu, orphanBulkCall)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for Hangup on orphanBulkCall")
				}

				// Verify f.callToPeer and circuit.bulkCallID were NOT poisoned or leaked.
				fed.mu.Lock()
				_, leakedCallToPeer := fed.callToPeer[orphanBulkCall]
				cur := fed.circuits[peerNum]
				var curBulk string
				var curState CircuitState
				if cur != nil {
					curBulk = cur.bulkCallID
					curState = cur.state
				}
				fed.mu.Unlock()

				if leakedCallToPeer {
					t.Fatalf("orphanBulkCall %q leaked into f.callToPeer after mid-dial %s", orphanBulkCall, dropMode)
				}
				if curBulk != "" {
					t.Fatalf("circuit.bulkCallID poisoned with %q after mid-dial %s (state=%s)", curBulk, dropMode, curState)
				}
			})
		}
	})
}

// twoDaemonRouter links two real fakeHandsetServers with distinct per-handset callIDs,
// forwarding dial->ring, answer->answer, reject->reject, hangup->hangup, and say->say,
// while recording observed wire frames by callID.
type twoDaemonRouter struct {
	mu       sync.Mutex
	aToB     map[string]string
	bToA     map[string]string
	nextIdx  int
	aSays    []struct{ Call, Op string }
	bSays    []struct{ Call, Op string }
	aHangups []string
	bHangups []string
	cancel   context.CancelFunc
	stopWG   sync.WaitGroup
}

func startTwoDaemonRouter(t *testing.T, numA string, srvA *fakeHandsetServer, numB string, srvB *fakeHandsetServer) *twoDaemonRouter {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	r := &twoDaemonRouter{
		aToB:   make(map[string]string),
		bToA:   make(map[string]string),
		cancel: cancel,
	}

	watchAnswer := func(dstSrv *fakeHandsetServer, dstFrom, dstCall string, srcSrv *fakeHandsetServer, srcCall string) {
		r.stopWG.Add(1)
		go func() {
			defer r.stopWG.Done()
			dl := time.Now().Add(3 * time.Second)
			for time.Now().Before(dl) {
				if ctx.Err() != nil {
					return
				}
				srcSrv.mu.Lock()
				answered := false
				for _, ac := range srcSrv.answeredCalls {
					if ac == srcCall {
						answered = true
						break
					}
				}
				rejected := false
				for _, rc := range srcSrv.rejectedCalls {
					if rc == srcCall {
						rejected = true
						break
					}
				}
				srcSrv.mu.Unlock()
				if answered {
					dstSrv.emitEvent(Event{Type: "answer", Call: dstCall, From: dstFrom})
					return
				}
				if rejected {
					dstSrv.emitEvent(Event{Type: "reject", Call: dstCall, From: dstFrom})
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
		}()
	}

	r.stopWG.Add(1)
	go func() {
		defer r.stopWG.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case d := <-srvA.dialCh:
				if d.To != numB {
					continue
				}
				r.mu.Lock()
				r.nextIdx++
				bCall := fmt.Sprintf("b%063x", r.nextIdx)
				r.aToB[d.Call] = bCall
				r.bToA[bCall] = d.Call
				r.mu.Unlock()
				srvB.emitEvent(Event{Type: "ring", Call: bCall, From: numA})
				watchAnswer(srvA, numB, d.Call, srvB, bCall)
			case d := <-srvB.dialCh:
				if d.To != numA {
					continue
				}
				r.mu.Lock()
				r.nextIdx++
				aCall := fmt.Sprintf("a%063x", r.nextIdx)
				r.bToA[d.Call] = aCall
				r.aToB[aCall] = d.Call
				r.mu.Unlock()
				srvA.emitEvent(Event{Type: "ring", Call: aCall, From: numB})
				watchAnswer(srvB, numA, d.Call, srvA, aCall)
			case s := <-srvA.sayCh:
				var op remoteOpMessage
				_ = json.Unmarshal([]byte(s.Text), &op)
				r.mu.Lock()
				r.aSays = append(r.aSays, struct{ Call, Op string }{s.Call, op.NectereOp})
				bc := r.aToB[s.Call]
				r.mu.Unlock()
				if bc != "" {
					srvB.emitEvent(Event{Type: "say", Call: bc, From: numA, Text: s.Text})
				}
			case s := <-srvB.sayCh:
				var op remoteOpMessage
				_ = json.Unmarshal([]byte(s.Text), &op)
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

	t.Cleanup(func() {
		cancel()
		r.stopWG.Wait()
	})
	return r
}

func TestAutoRouting_TwoDaemonDualLaneEndToEnd(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	numA := "aaaa1111" + strings.Repeat("a", 120)
	numB := "bbbb2222" + strings.Repeat("b", 120)

	t.Run("PrimaryInboundOnReceiverBindsBulkLaneWithoutTearingDownCtrl", func(t *testing.T) {
		clA, srvA := startFakeHandsetWithOpts(t, numA, []Contact{{Name: "peer-b", Number: numB, CommunicationApproved: true}}, ClientOptions{})
		clB, srvB := startFakeHandsetWithOpts(t, numB, []Contact{{Name: "peer-a", Number: numA, CommunicationApproved: true}}, ClientOptions{})
		_, _, _ = clA.Register(ctx, 32)
		_, _, _ = clB.Register(ctx, 32)
		router := startTwoDaemonRouter(t, numA, srvA, numB, srvB)

		bridgeA := StartWithClientOptions(ctx, clA, nil, "", nil, FederationOptions{
			SelfNumber: numA,
			DualLane:   true,
		})
		defer bridgeA.Close()
		bridgeB := StartWithClientOptions(ctx, clB, nil, "", nil, FederationOptions{
			SelfNumber:        numB,
			AllowedParentsRaw: numA,
			DualLane:          true,
		})
		defer bridgeB.Close()

		// A dials B first -> on B the primary circuit is inbound=true.
		if _, err := bridgeA.Federation.RegisterRemoteMember(ctx, "swm-2d", &swarm.MemberRecord{
			Name: "w1", Role: swarm.RoleWorker, ComlinkPeer: "peer-b",
		}); err != nil {
			t.Fatalf("RegisterRemoteMember: %v", err)
		}
		waitCondition(t, 4*time.Second, "both circuits online v2", func() bool {
			ia, okA := bridgeA.Federation.CircuitInfo(numB)
			ib, okB := bridgeB.Federation.CircuitInfo(numA)
			return okA && okB && ia.State == CircuitOnline && ia.HelloVerified && ia.ProtoVersion == ComlinkProtoV2 &&
				ib.State == CircuitOnline && ib.HelloVerified && ib.ProtoVersion == ComlinkProtoV2 && ib.Inbound
		})

		infoABefore, _ := bridgeA.Federation.CircuitInfo(numB)
		infoBBefore, _ := bridgeB.Federation.CircuitInfo(numA)
		aCtrl, bCtrl := infoABefore.CallID, infoBBefore.CallID

		// A calls EnsureDualLaneBulkCall -> B must bind bulkCallID WITHOUT tearing down bCtrl.
		aBulk, err := bridgeA.EnsureDualLaneBulkCall(ctx, numB)
		if err != nil || aBulk == "" || aBulk == aCtrl {
			t.Fatalf("EnsureDualLaneBulkCall = (%q, %v), ctrl=%q", aBulk, err, aCtrl)
		}

		waitCondition(t, 4*time.Second, "B binds inbound bulkCallID keeping bCtrl online", func() bool {
			ib, ok := bridgeB.Federation.CircuitInfo(numA)
			return ok && ib.BulkCallID != "" && ib.BulkCallID != bCtrl &&
				ib.CallID == bCtrl && ib.State == CircuitOnline && ib.HelloVerified && ib.ProtoVersion == ComlinkProtoV2
		})

		infoAAfter, _ := bridgeA.Federation.CircuitInfo(numB)
		infoBAfter, _ := bridgeB.Federation.CircuitInfo(numA)
		if infoAAfter.CallID != aCtrl || infoAAfter.State != CircuitOnline || !infoAAfter.HelloVerified || infoAAfter.BulkCallID != aBulk {
			t.Fatalf("bridgeA primary circuit disrupted: %+v", infoAAfter)
		}
		if infoBAfter.CallID != bCtrl || infoBAfter.State != CircuitOnline || !infoBAfter.HelloVerified || infoBAfter.BulkCallID == "" {
			t.Fatalf("bridgeB primary circuit disrupted: %+v", infoBAfter)
		}
		bBulk := infoBAfter.BulkCallID

		router.mu.Lock()
		if len(router.aHangups) != 0 || len(router.bHangups) != 0 {
			t.Fatalf("unexpected hangups during DualLane bind: a=%v b=%v", router.aHangups, router.bHangups)
		}
		router.mu.Unlock()

		// Multi-chunk transfer A -> B must flow over bulk lane and be reassembled + ACKed over bulk lane.
		payloadAB := make([]byte, ChunkRawBytes+512)
		_, _ = rand.Read(payloadAB)
		xferAB, wantSHAAB, err := bridgeA.Federation.SendTransfer(ctx, numB, "swm-2d", "w1", "t1", ChunkKindArtifact, payloadAB)
		if err != nil {
			t.Fatalf("SendTransfer A->B: %v", err)
		}
		waitCondition(t, 4*time.Second, "B completes A->B chunked transfer", func() bool {
			_, sha, data, ok := bridgeB.Federation.TakeCompletedTransfer(numA, xferAB)
			if !ok {
				return false
			}
			if sha != wantSHAAB || string(data) != string(payloadAB) {
				t.Errorf("A->B payload mismatch: sha=%q want=%q len=%d", sha, wantSHAAB, len(data))
			}
			return true
		})
		waitCondition(t, 4*time.Second, "A receives OpArtifactAck on bulk lane", func() bool {
			_, stillPending := bridgeA.Federation.outboundTransfers.Complete(xferAB, numB)
			return !stillPending
		})

		// Multi-chunk transfer B -> A must ALSO flow over the established bulk lane.
		payloadBA := make([]byte, ChunkRawBytes+300)
		_, _ = rand.Read(payloadBA)
		xferBA, wantSHABA, err := bridgeB.Federation.SendTransfer(ctx, numA, "swm-2d", "w1", "t2", ChunkKindArtifact, payloadBA)
		if err != nil {
			t.Fatalf("SendTransfer B->A: %v", err)
		}
		waitCondition(t, 4*time.Second, "A completes B->A chunked transfer", func() bool {
			_, sha, data, ok := bridgeA.Federation.TakeCompletedTransfer(numB, xferBA)
			if !ok {
				return false
			}
			if sha != wantSHABA || string(data) != string(payloadBA) {
				t.Errorf("B->A payload mismatch: sha=%q want=%q len=%d", sha, wantSHABA, len(data))
			}
			return true
		})

		// Control heartbeat still flows over primary control lane aCtrl -> bCtrl.
		bridgeA.Federation.SendHeartbeats(ctx)
		waitCondition(t, 4*time.Second, "heartbeat flows on control lane while chunks stayed on bulk lane", func() bool {
			router.mu.Lock()
			defer router.mu.Unlock()
			sawCtrlHB := false
			sawABulkChunk := false
			sawBBulkChunk := false
			sawBBulkAck := false
			for _, rec := range router.aSays {
				if rec.Op == OpHostHeartbeat && rec.Call == aCtrl {
					sawCtrlHB = true
				}
				if rec.Op == OpArtifactChunk {
					if rec.Call != aBulk {
						t.Errorf("A emitted OpArtifactChunk on %q, want aBulk %q", rec.Call, aBulk)
					}
					sawABulkChunk = true
				}
			}
			for _, rec := range router.bSays {
				if rec.Op == OpArtifactChunk {
					if rec.Call != bBulk {
						t.Errorf("B emitted OpArtifactChunk on %q, want bBulk %q", rec.Call, bBulk)
					}
					sawBBulkChunk = true
				}
				if rec.Op == OpArtifactAck && rec.Call == bBulk {
					sawBBulkAck = true
				}
			}
			return sawCtrlHB && sawABulkChunk && sawBBulkChunk && sawBBulkAck
		})
	})

	t.Run("PrimaryOutboundOnLowerNumberReceiverAcceptsBulkEvenWithoutAllowedParents", func(t *testing.T) {
		// Parent (numA, lower number) dials Worker (numB) first -> A has outbound circuit and EMPTY allowedParents.
		// Then Worker (numB) calls EnsureDualLaneBulkCall(numA) -> A must accept bulk lane without glare rejection or primary teardown.
		clA, srvA := startFakeHandsetWithOpts(t, numA, []Contact{{Name: "worker-b", Number: numB, CommunicationApproved: true}}, ClientOptions{})
		clB, srvB := startFakeHandsetWithOpts(t, numB, []Contact{{Name: "parent-a", Number: numA, CommunicationApproved: true}}, ClientOptions{})
		_, _, _ = clA.Register(ctx, 32)
		_, _, _ = clB.Register(ctx, 32)
		_ = startTwoDaemonRouter(t, numA, srvA, numB, srvB)

		bridgeA := StartWithClientOptions(ctx, clA, nil, "", nil, FederationOptions{
			SelfNumber:        numA,
			AllowedParentsRaw: "", // Worker B is NOT an allowed parent of A!
			DualLane:          true,
		})
		defer bridgeA.Close()
		bridgeB := StartWithClientOptions(ctx, clB, nil, "", nil, FederationOptions{
			SelfNumber:        numB,
			AllowedParentsRaw: numA,
			DualLane:          true,
		})
		defer bridgeB.Close()

		if _, err := bridgeA.Federation.RegisterRemoteMember(ctx, "swm-rev", &swarm.MemberRecord{
			Name: "w1", Role: swarm.RoleWorker, ComlinkPeer: "worker-b",
		}); err != nil {
			t.Fatalf("RegisterRemoteMember: %v", err)
		}
		waitCondition(t, 4*time.Second, "A(outbound)->B(inbound) online", func() bool {
			ia, okA := bridgeA.Federation.CircuitInfo(numB)
			ib, okB := bridgeB.Federation.CircuitInfo(numA)
			return okA && okB && ia.State == CircuitOnline && ia.HelloVerified && !ia.Inbound &&
				ib.State == CircuitOnline && ib.HelloVerified && ib.Inbound
		})
		aCtrl := func() string { info, _ := bridgeA.Federation.CircuitInfo(numB); return info.CallID }()
		bCtrl := func() string { info, _ := bridgeB.Federation.CircuitInfo(numA); return info.CallID }()

		// Worker B initiates DualLane bulk lane back to Parent A (numA < numB, AllowedParents="").
		bBulk, err := bridgeB.EnsureDualLaneBulkCall(ctx, numA)
		if err != nil || bBulk == "" || bBulk == bCtrl {
			t.Fatalf("bridgeB.EnsureDualLaneBulkCall = (%q, %v)", bBulk, err)
		}
		waitCondition(t, 4*time.Second, "A binds inbound bulkCallID from verified outbound worker", func() bool {
			ia, ok := bridgeA.Federation.CircuitInfo(numB)
			return ok && ia.CallID == aCtrl && ia.State == CircuitOnline && ia.HelloVerified &&
				ia.BulkCallID != "" && ia.BulkCallID != aCtrl
		})

		// Verify B->A bulk transfer works end-to-end.
		payload := make([]byte, ChunkRawBytes+128)
		_, _ = rand.Read(payload)
		xferID, wantSHA, err := bridgeB.Federation.SendTransfer(ctx, numA, "swm-rev", "w1", "t1", ChunkKindArtifact, payload)
		if err != nil {
			t.Fatalf("SendTransfer B->A: %v", err)
		}
		waitCondition(t, 4*time.Second, "A receives bulk transfer from B", func() bool {
			_, sha, data, ok := bridgeA.Federation.TakeCompletedTransfer(numB, xferID)
			return ok && sha == wantSHA && string(data) == string(payload)
		})
	})

	t.Run("AsymmetricPeerDualLaneDisabledFailsOpenWithoutDialing", func(t *testing.T) {
		// Override host env so bridgeB truly runs with DualLane disabled while bridgeA opts in via FederationOptions.DualLane.
		t.Setenv(EnvComlinkDualLane, "false")
		clA, srvA := startFakeHandsetWithOpts(t, numA, []Contact{{Name: "peer-b", Number: numB, CommunicationApproved: true}}, ClientOptions{})
		clB, srvB := startFakeHandsetWithOpts(t, numB, []Contact{{Name: "peer-a", Number: numA, CommunicationApproved: true}}, ClientOptions{})
		_, _, _ = clA.Register(ctx, 32)
		_, _, _ = clB.Register(ctx, 32)
		_ = startTwoDaemonRouter(t, numA, srvA, numB, srvB)

		bridgeA := StartWithClientOptions(ctx, clA, nil, "", nil, FederationOptions{
			SelfNumber: numA,
			DualLane:   true,
		})
		defer bridgeA.Close()
		bridgeB := StartWithClientOptions(ctx, clB, nil, "", nil, FederationOptions{
			SelfNumber:        numB,
			AllowedParentsRaw: numA,
			DualLane:          false, // Receiver has DualLane disabled!
		})
		defer bridgeB.Close()

		if _, err := bridgeA.Federation.RegisterRemoteMember(ctx, "swm-asym", &swarm.MemberRecord{
			Name: "w1", Role: swarm.RoleWorker, ComlinkPeer: "peer-b",
		}); err != nil {
			t.Fatalf("RegisterRemoteMember: %v", err)
		}
		waitCondition(t, 4*time.Second, "both online", func() bool {
			ia, okA := bridgeA.Federation.CircuitInfo(numB)
			ib, okB := bridgeB.Federation.CircuitInfo(numA)
			return okA && okB && ia.State == CircuitOnline && ia.HelloVerified &&
				ib.State == CircuitOnline && ib.HelloVerified
		})

		aCtrl := func() string { info, _ := bridgeA.Federation.CircuitInfo(numB); return info.CallID }()
		bCtrl := func() string { info, _ := bridgeB.Federation.CircuitInfo(numA); return info.CallID }()
		srvA.mu.Lock()
		dialsBefore := srvA.dialCount
		srvA.mu.Unlock()

		// A knows B advertised DualLane=false in host_hello -> fails open to aCtrl without dialing!
		gotCall, err := bridgeA.EnsureDualLaneBulkCall(ctx, numB)
		if err != nil {
			t.Fatalf("EnsureDualLaneBulkCall asymmetric: %v", err)
		}
		if gotCall != aCtrl {
			t.Fatalf("gotCall = %q, want control lane %q when remote has DualLane=false", gotCall, aCtrl)
		}
		srvA.mu.Lock()
		dialsAfter := srvA.dialCount
		srvA.mu.Unlock()
		if dialsAfter != dialsBefore {
			t.Fatalf("expected 0 extra dials against non-DualLane peer, got %d -> %d", dialsBefore, dialsAfter)
		}
		infoB, _ := bridgeB.Federation.CircuitInfo(numA)
		if infoB.CallID != bCtrl || infoB.State != CircuitOnline || infoB.BulkCallID != "" {
			t.Fatalf("non-DualLane receiver B disturbed: %+v", infoB)
		}
	})

	t.Run("SilentPrimaryRestartReconnectStillPromotesWhenDualLaneEnabled", func(t *testing.T) {
		clB, srvB := startFakeHandsetWithOpts(t, numB, []Contact{{Name: "peer-a", Number: numA, CommunicationApproved: true}}, ClientOptions{})
		_, _, _ = clB.Register(ctx, 32)
		fedB := NewFederationBridgeWithOptions(clB, nil, FederationOptions{
			SelfNumber:        numB,
			AllowedParentsRaw: numA,
			DualLane:          true,
		})
		defer fedB.Close()

		oldCtrl := strings.Repeat("a", 64)
		seedAutoRoutingCircuit(fedB, numA, oldCtrl, HostCapacity{FreeSlots: 16, UpdatedAt: time.Now().UTC()})
		fedB.mu.Lock()
		fedB.circuits[numA].inbound = true
		fedB.mu.Unlock()

		// Peer A crashed without hangup arriving on B, restarts with new identity idRestart, and dials newCall.
		newCall := strings.Repeat("b", 64)
		if !fedB.HandleEvent(ctx, Event{Type: "ring", Call: newCall, From: numA}) {
			t.Fatal("handleRing(newCall) returned false")
		}
		// Tentatively placed in bulkCallID without tearing down oldCtrl yet.
		snap, ok := fedB.CircuitInfo(numA)
		if !ok || snap.CallID != oldCtrl || snap.BulkCallID != newCall {
			t.Fatalf("expected tentative bulk binding before hello, got %+v", snap)
		}

		// Peer A sends signed OpHostHello on newCall -> B verifies signature, promotes newCall to primary, hangs up oldCtrl.
		idRestart, err := nex.NewIdentity()
		if err != nil {
			t.Fatalf("NewIdentity: %v", err)
		}
		pubRestart, _ := idRestart.Public()
		peerNonce := generateRandomHex(32)
		hello1 := buildPeerSignedHello(t, idRestart, numA, numB, peerNonce, "", nil)
		if !fedB.HandleEvent(ctx, Event{Type: "say", Call: newCall, From: numA, Text: hello1}) {
			t.Fatal("handleSay(OpHostHello on tentative bulkCall) returned false")
		}
		// B hangs up oldCtrl and echoes peerNonce with B's challenge nonce on newCall.
		select {
		case hu := <-srvB.hangupCh:
			if hu != oldCtrl {
				t.Fatalf("expected hangup on stale primary %s, got %s", oldCtrl, hu)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for hangup on stale primary call")
		}
		bReply := waitForSayOp(t, srvB, newCall, OpHostHello, 2*time.Second)
		hello2 := buildPeerSignedHello(t, idRestart, numA, numB, peerNonce, bReply.HelloNonce, nil)
		fedB.HandleEvent(ctx, Event{Type: "say", Call: newCall, From: numA, Text: hello2})

		snap, ok = fedB.CircuitInfo(numA)
		if !ok || snap.State != CircuitOnline || !snap.HelloVerified || snap.CallID != newCall || snap.BulkCallID != "" || snap.PeerPubID != pubRestart.ID() {
			t.Fatalf("expected promoted primary circuit on %s with new identity, got %+v", newCall, snap)
		}
	})

	t.Run("SimultaneousBulkDialGlarePreservesPrimaryAndConverges", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "false")
		clA, srvA := startFakeHandsetWithOpts(t, numA, []Contact{{Name: "peer-b", Number: numB, CommunicationApproved: true}}, ClientOptions{})
		clB, srvB := startFakeHandsetWithOpts(t, numB, []Contact{{Name: "peer-a", Number: numA, CommunicationApproved: true}}, ClientOptions{})
		_, _, _ = clA.Register(ctx, 32)
		_, _, _ = clB.Register(ctx, 32)
		router := startTwoDaemonRouter(t, numA, srvA, numB, srvB)

		bridgeA := StartWithClientOptions(ctx, clA, nil, "", nil, FederationOptions{
			SelfNumber:        numA,
			AllowedParentsRaw: numB,
			DualLane:          true,
		})
		defer bridgeA.Close()
		bridgeB := StartWithClientOptions(ctx, clB, nil, "", nil, FederationOptions{
			SelfNumber:        numB,
			AllowedParentsRaw: numA,
			DualLane:          true,
		})
		defer bridgeB.Close()

		if _, err := bridgeA.Federation.RegisterRemoteMember(ctx, "swm-glare", &swarm.MemberRecord{
			Name: "w1", Role: swarm.RoleWorker, ComlinkPeer: "peer-b",
		}); err != nil {
			t.Fatalf("RegisterRemoteMember: %v", err)
		}
		waitCondition(t, 10*time.Second, "both online before concurrent bulk dial", func() bool {
			ia, okA := bridgeA.Federation.CircuitInfo(numB)
			ib, okB := bridgeB.Federation.CircuitInfo(numA)
			return okA && okB && ia.State == CircuitOnline && ia.HelloVerified &&
				ib.State == CircuitOnline && ib.HelloVerified
		})
		aCtrl := func() string { info, _ := bridgeA.Federation.CircuitInfo(numB); return info.CallID }()
		bCtrl := func() string { info, _ := bridgeB.Federation.CircuitInfo(numA); return info.CallID }()

		// Race EnsureDualLaneBulkCall simultaneously from both A and B.
		var wg sync.WaitGroup
		var errA, errB error
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, errA = bridgeA.EnsureDualLaneBulkCall(ctx, numB)
		}()
		go func() {
			defer wg.Done()
			_, errB = bridgeB.EnsureDualLaneBulkCall(ctx, numA)
		}()
		wg.Wait()
		if errA != nil || errB != nil {
			t.Fatalf("concurrent EnsureDualLaneBulkCall errors: errA=%v errB=%v", errA, errB)
		}

		// Both primary circuits MUST remain untouched and online, and both sides converge on the same bulk lane.
		waitCondition(t, 10*time.Second, "both converge on bulk lane with untouched primary", func() bool {
			ia, okA := bridgeA.Federation.CircuitInfo(numB)
			ib, okB := bridgeB.Federation.CircuitInfo(numA)
			if !okA || !okB ||
				ia.CallID != aCtrl || ia.State != CircuitOnline || !ia.HelloVerified || ia.BulkCallID == "" ||
				ib.CallID != bCtrl || ib.State != CircuitOnline || !ib.HelloVerified || ib.BulkCallID == "" {
				return false
			}
			router.mu.Lock()
			mapped := router.aToB[ia.BulkCallID]
			router.mu.Unlock()
			return mapped != "" && mapped == ib.BulkCallID
		})

		// Verify a chunked transfer succeeds end-to-end across the converged bulk lane.
		payload := make([]byte, ChunkRawBytes+200)
		_, _ = rand.Read(payload)
		xferID, wantSHA, err := bridgeA.Federation.SendTransfer(ctx, numB, "swm-glare", "w1", "t1", ChunkKindArtifact, payload)
		if err != nil {
			t.Fatalf("SendTransfer after bulk glare: %v", err)
		}
		waitCondition(t, 4*time.Second, "B receives transfer after bulk glare", func() bool {
			_, sha, data, ok := bridgeB.Federation.TakeCompletedTransfer(numA, xferID)
			return ok && sha == wantSHA && string(data) == string(payload)
		})
	})
}

func TestAutoRouting_SendTransferAutoBindsDualLaneAndFallsBack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	selfNum := syntheticPeerNumber(91)
	peerNum := syntheticPeerNumber(92)

	t.Run("AutoBindsBulkLaneOnFirstSendTransferWhenEnvEnabled", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "true")
		cl, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
		defer cl.Close()

		fed := NewFederationBridgeWithOptions(cl, nil, FederationOptions{SelfNumber: selfNum})
		defer fed.Close()

		ctrlCall := strings.Repeat("7", 64)
		seedAutoRoutingCircuit(fed, peerNum, ctrlCall, HostCapacity{
			FreeSlots: 16,
			UpdatedAt: time.Now().UTC(),
		})
		// Peer advertised DualLane=true in OpHostHello.
		fed.mu.Lock()
		fed.circuits[peerNum].peerHelloSeen = true
		fed.circuits[peerNum].peerDualLane = true
		fed.mu.Unlock()

		// Without manually calling EnsureDualLaneBulkCall, SendTransfer must auto-dial & bind bulkCallID.
		payload := make([]byte, ChunkRawBytes+128)
		_, _ = rand.Read(payload)
		if _, _, err := fed.SendTransfer(ctx, peerNum, "swm-auto-bulk", "w1", "t1", ChunkKindArtifact, payload); err != nil {
			t.Fatalf("SendTransfer auto-duallane: %v", err)
		}
		snap, ok := fed.CircuitInfo(peerNum)
		if !ok || snap.BulkCallID == "" || snap.BulkCallID == ctrlCall {
			t.Fatalf("expected SendTransfer to auto-bind BulkCallID, got %+v", snap)
		}
		for i := 0; i < 2; i++ {
			msg := <-srv.sayCh
			if msg.Call != snap.BulkCallID {
				t.Fatalf("chunk %d sent on %q, want auto-bound bulkCall %q", i, msg.Call, snap.BulkCallID)
			}
		}
	})

	t.Run("SendTransferFallsBackToPrimaryLaneOnBulkDialError", func(t *testing.T) {
		t.Setenv(EnvComlinkDualLane, "true")
		var failDial atomic.Bool
		failDial.Store(true)
		cl, dialCalls := startDialFailHandset(t, selfNum, &failDial)

		fed := NewFederationBridgeWithOptions(cl, nil, FederationOptions{SelfNumber: selfNum})
		defer fed.Close()

		ctrlCall := strings.Repeat("8", 64)
		seedAutoRoutingCircuit(fed, peerNum, ctrlCall, HostCapacity{
			FreeSlots: 16,
			UpdatedAt: time.Now().UTC(),
		})

		if _, _, err := fed.SendTransfer(ctx, peerNum, "swm-bulk-fb", "w1", "t1", ChunkKindArtifact, []byte("small-fallback-ok")); err != nil {
			t.Fatalf("SendTransfer with bulk dial error failed: %v", err)
		}
		if dialCalls.Load() != 1 {
			t.Fatalf("expected 1 bulk dial attempt, got %d", dialCalls.Load())
		}
		snap, ok := fed.CircuitInfo(peerNum)
		if !ok || snap.BulkCallID != "" || snap.CallID != ctrlCall || snap.State != CircuitOnline {
			t.Fatalf("expected clean fallback to primary ctrlCall %q, got %+v", ctrlCall, snap)
		}
	})
}

func TestAutoRouting_SwarmManagerEndToEndWiring(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	selfNum := syntheticPeerNumber(110)
	workerPeer := syntheticPeerNumber(111)
	verifierFarmPeer := syntheticPeerNumber(112)

	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	cl, _ := startFakeHandsetWithOpts(t, selfNum, []Contact{
		{Name: "worker-host", Number: workerPeer, CommunicationApproved: true},
		{Name: "vf-host", Number: verifierFarmPeer, CommunicationApproved: true},
	}, ClientOptions{})
	defer cl.Close()

	bridge := StartWithClientOptions(ctx, cl, nil, "", mgr, FederationOptions{
		SelfNumber: selfNum,
	})
	defer bridge.Close()

	now := time.Now().UTC()
	seedAutoRoutingCircuit(bridge.Federation, workerPeer, strings.Repeat("a", 64), HostCapacity{
		FreeSlots:      24,
		RoleHint:       "worker",
		FamilyQuotaPct: map[string]int{"google": 90, "anthropic": 60},
		UpdatedAt:      now,
	})
	seedAutoRoutingCircuit(bridge.Federation, verifierFarmPeer, strings.Repeat("b", 64), HostCapacity{
		FreeSlots:      24,
		RoleHint:       "verifier_farm",
		FamilyQuotaPct: map[string]int{"google": 90, "anthropic": 90},
		UpdatedAt:      now,
	})

	coordConv := "conv-e2e-cl1"
	snap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "CL1 Real Bridge Wiring",
		GoalPurpose:       "Verify swarm.Manager uses FederationBridge.SelectBestRemotePeer",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	// Worker with transport="auto" picks workerPeer (PreferredRole="worker").
	w, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "w-e2e",
		Role:         swarm.RoleWorker,
		Model:        "hydrogen-high",
		Transport:    swarm.TransportAuto,
		Brief:        "remote worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember worker: %v", err)
	}
	if w.Transport != swarm.TransportComlink || w.ComlinkPeer != workerPeer {
		t.Fatalf("expected worker routed to workerPeer %q, got %+v", workerPeer, w)
	}

	// Verifier with comlink_peer="auto" picks verifierFarmPeer (PreferredRole="verifier_farm").
	v, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "v-e2e",
		Role:         swarm.RoleVerifier,
		Model:        "opus-high",
		Transport:    swarm.TransportComlink,
		ComlinkPeer:  "auto",
		StartParked:  true,
		Brief:        "remote verifier",
	})
	if err != nil {
		t.Fatalf("SpawnMember verifier: %v", err)
	}
	if v.Transport != swarm.TransportComlink || v.ComlinkPeer != verifierFarmPeer {
		t.Fatalf("expected verifier routed to verifierFarmPeer %q, got %+v", verifierFarmPeer, v)
	}
}
