package mcp_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/circuit"
)

type stubPeerDirectoryDispatcher struct {
	mu     sync.Mutex
	status swarm.FederationStatusSnapshot
	peers  []swarm.FederationPeerInfo
	lastQ  swarm.FederationPeerQuery
}

func (s *stubPeerDirectoryDispatcher) RegisterRemoteMember(context.Context, string, *swarm.MemberRecord) (string, error) {
	return "", nil
}
func (s *stubPeerDirectoryDispatcher) DispatchRemoteTask(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, []string) error {
	return nil
}
func (s *stubPeerDirectoryDispatcher) DispatchRemoteReview(context.Context, string, *swarm.MemberRecord, *swarm.TaskRecord, string, []byte) error {
	return nil
}
func (s *stubPeerDirectoryDispatcher) CloseRemoteMember(context.Context, string, *swarm.MemberRecord) error {
	return nil
}
func (s *stubPeerDirectoryDispatcher) FederationStatus() swarm.FederationStatusSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}
func (s *stubPeerDirectoryDispatcher) ListFederationPeersForSwarm(_ context.Context, req swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastQ = req
	out := make([]swarm.FederationPeerInfo, 0, len(s.peers))
	for _, p := range s.peers {
		if (!req.RequireOnline || p.Online) && (!req.RequireVerifiedProfile || p.ProfileVerified) &&
			(!req.RequireGitRef || p.SupportsGitRefRemote) && (req.MinFreeSlots <= 0 || p.FreeSlots >= req.MinFreeSlots) {
			out = append(out, p)
		}
	}
	if req.Limit > 0 && len(out) > req.Limit {
		out = out[:req.Limit]
	}
	return out, nil
}

func TestNexFederationPeers_SchemaUnconfiguredAndAuthModes(t *testing.T) {
	assertExtToolProps(t, "nex_federation_peers",
		"target_family", "target_bucket", "preferred_role", "require_git_ref", "require_online",
		"require_verified_profile", "min_free_slots", "max_staleness_sec", "include_offline", "refresh_profiles", "limit",
	)
	h := newMCPExtHarness(t, true, nil)
	if res := h.Exec.Execute(context.Background(), "nex_federation_peers", map[string]any{}); res.IsError {
		t.Fatalf("unconfigured failed: %+v", res)
	} else if s, ok := res.StructuredContent.(swarm.FederationPeersSnapshot); !ok || s.Configured || s.Count != 0 {
		t.Fatalf("unexpected unconfigured: %+v", res.StructuredContent)
	}

	peer1, peer2 := "mother00"+strings.Repeat("a", 120), "mother00"+strings.Repeat("b", 120)
	stub := &stubPeerDirectoryDispatcher{
		status: swarm.FederationStatusSnapshot{Configured: true, SelfNumber: "mother00" + strings.Repeat("0", 120), DualLaneEnabled: true, OutcomesNegotiated: true, MaxCalls: 128},
		peers: []swarm.FederationPeerInfo{
			{PeerNumber: peer1, PeerShortID: peer1[:16], State: "online", Online: true, ProtoVersion: 2, HelloVerified: true, DualLaneActive: true, Eligible: true, Score: 650, MaxLocalWorkers: 32, FreeSlots: 24, RoleHint: "verifier_farm", SupportsGitRefRemote: true, ProfileName: "AlphaFarm", ProfileVerified: true},
			{PeerNumber: peer2, PeerShortID: peer2[:16], State: "online", Online: true, ProtoVersion: 2, HelloVerified: true, Eligible: true, Score: 300, MaxLocalWorkers: 16, FreeSlots: 6, RoleHint: "worker", ProfileName: "BetaUnverified"},
		},
	}
	h.Mgr.SetFederationDispatcher(stub)

	res := h.Exec.Execute(context.Background(), "nex_federation_peers", map[string]any{"family": "google", "role": "verifier_farm", "require_verified": true, "require_git_ref": true, "min_free_slots": 8})
	snap, ok := res.StructuredContent.(swarm.FederationPeersSnapshot)
	if res.IsError || !ok || !snap.Configured || snap.MaxCalls != 128 || !snap.DualLaneEnabled || !snap.OutcomesNegotiated || snap.Count != 1 || snap.EligibleCount != 1 || snap.Peers[0].PeerNumber != peer1 {
		t.Fatalf("unexpected filtered snapshot: %+v", res)
	}
	stub.mu.Lock()
	gotQ := stub.lastQ
	stub.mu.Unlock()
	if gotQ.TargetFamily != "google" || gotQ.PreferredRole != "verifier_farm" || !gotQ.RequireVerifiedProfile || gotQ.MinFreeSlots != 8 {
		t.Fatalf("query propagation mismatch: %+v", gotQ)
	}

	sid := h.initSwarm(t, "conv-coord-peers", "ExecAuth Peer Discovery", "Test", nil)
	wMem := h.mustSpawn(t, swarm.SpawnMemberRequest{SwarmID: sid, CallerConvID: "conv-coord-peers", Name: "broker-1", Role: swarm.RoleWorker, Brief: "Mesh", StartParked: true})
	tok, _, err := h.Iss.Mint(execauth.MintRequest{SwarmID: sid, MemberName: wMem.Name, Role: wMem.Role, PublicID: wMem.PublicID, ConversationID: wMem.ConversationID, TTL: 5 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if execRes := h.execTok(tok, "nex_federation_peers", map[string]any{"require_online": true}); execRes.IsError || execRes.StructuredContent.(swarm.FederationPeersSnapshot).Count != 2 {
		t.Fatalf("exec-token nex_federation_peers unexpected: %+v", execRes)
	}
}

func TestNexFederationPeers_LiveComlinkBridgeIntegration(t *testing.T) {
	h := newMCPExtHarness(t, false, nil)
	newID := func() circuit.Identity {
		id, err := circuit.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	mother, peerID := newID(), newID()
	peerPub, _ := peerID.Public()
	selfNum, peerNum := "mother00"+strings.Repeat("5", 120), "mother00"+strings.Repeat("6", 120)
	cred, err := circuit.Mint(mother, peerNum, peerPub)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := comlinkbridge.SignIntroduction(peerID, peerNum, "sess-live-1", comlinkbridge.IntroductionProfile{Name: "LiveMeshPeer", Bio: "role=verifier_farm;tags=gpu,claude"})
	if err != nil {
		t.Fatal(err)
	}
	fed := comlinkbridge.NewFederationBridgeWithOptions(nil, h.Mgr, comlinkbridge.FederationOptions{SelfNumber: selfNum, AllowedParentsRaw: peerNum, DualLane: true, MaxCalls: 128})
	defer fed.Close()
	if err := fed.UpsertVerifiedPeerProfile(peerNum, cred, *signed); err != nil {
		t.Fatal(err)
	}
	h.Mgr.SetFederationDispatcher(fed)
	res := (&mcp.Executor{Swarms: h.Mgr, Token: "tok-live-integration"}).Execute(context.Background(), "nex_federation_peers", map[string]any{"require_verified_profile": true, "include_offline": true})
	if snap := res.StructuredContent.(swarm.FederationPeersSnapshot); res.IsError || !snap.Configured || snap.MaxCalls != 128 || !snap.DualLaneEnabled || snap.Count != 1 || snap.Peers[0].ProfileName != "LiveMeshPeer" || !snap.Peers[0].ProfileVerified {
		t.Fatalf("unexpected live snapshot: %+v", res)
	}
}

func TestNexFederationPeers_BridgeLifecycleStates(t *testing.T) {
	// Zero-value FederationLifecycleStatus uses snake_case keys and omitempty on optional fields.
	rawZero, err := json.Marshal(swarm.FederationLifecycleStatus{})
	if err != nil {
		t.Fatal(err)
	}
	if string(rawZero) != `{"configured":false}` {
		t.Fatalf("unexpected zero FederationLifecycleStatus json: %s", rawZero)
	}
	rawFull, err := json.Marshal(swarm.FederationLifecycleStatus{
		Configured:  true,
		State:       "reconnecting",
		Attempt:     2,
		LastError:   "dial timeout",
		NextRetryAt: "2026-12-15T04:15:00Z",
	})
	if err != nil {
		t.Fatal(err)
	}
	if string(rawFull) != `{"configured":true,"state":"reconnecting","attempt":2,"last_error":"dial timeout","next_retry_at":"2026-12-15T04:15:00Z"}` {
		t.Fatalf("unexpected full FederationLifecycleStatus json: %s", rawFull)
	}

	var nilMgr *swarm.Manager
	nilMgr.SetFederationLifecycleStatusProvider(func() swarm.FederationLifecycleStatus { return swarm.FederationLifecycleStatus{} })

	h := newMCPExtHarness(t, true, nil)
	call := func() (swarm.FederationPeersSnapshot, string) {
		t.Helper()
		res := h.Exec.Execute(context.Background(), "nex_federation_peers", map[string]any{})
		if res.IsError {
			t.Fatalf("nex_federation_peers failed: %+v", res)
		}
		snap, ok := res.StructuredContent.(swarm.FederationPeersSnapshot)
		if !ok {
			t.Fatalf("unexpected structuredContent type: %T", res.StructuredContent)
		}
		var text string
		if len(res.Content) > 0 {
			text = res.Content[0].Text
		}
		return snap, text
	}

	// disp==nil, provider nil -> exact unconfigured response.
	snap, text := call()
	const wantUnconf = "Comlink federation bridge is not configured on this daemon (0 peers)."
	if snap.Configured || snap.BridgeState != "" || snap.ReconnectAttempt != 0 || snap.LastError != "" || snap.NextRetryAt != "" {
		t.Fatalf("unexpected nil-provider unconfigured snap: %+v", snap)
	}
	if !strings.HasPrefix(text, wantUnconf) {
		t.Fatalf("unexpected unconfigured text: %q", text)
	}

	// disp==nil, provider reports !Configured -> exact unconfigured response preserved.
	var mu sync.RWMutex
	cur := swarm.FederationLifecycleStatus{Configured: false, State: "reconnecting", Attempt: 9, LastError: "ignored"}
	setStatus := func(st swarm.FederationLifecycleStatus) {
		mu.Lock()
		cur = st
		mu.Unlock()
	}
	h.Mgr.SetFederationLifecycleStatusProvider(func() swarm.FederationLifecycleStatus {
		mu.RLock()
		defer mu.RUnlock()
		return cur
	})
	snapUnconf, textUnconf := call()
	if snapUnconf.Configured || snapUnconf.BridgeState != "" || snapUnconf.ReconnectAttempt != 0 || snapUnconf.LastError != "" || textUnconf != text {
		t.Fatalf("provider !Configured altered response: got snap=%+v text=%q want text=%q", snapUnconf, textUnconf, text)
	}
	rawSnapUnconf, _ := json.Marshal(snapUnconf)
	for _, forbidden := range []string{"bridge_state", "reconnect_attempt", "last_error", "next_retry_at"} {
		if strings.Contains(string(rawSnapUnconf), forbidden) {
			t.Fatalf("unconfigured snapshot leaked %q: %s", forbidden, rawSnapUnconf)
		}
	}

	// disp==nil, provider Configured==true (connecting) -> Configured:true + fields, routing stays fail-closed.
	setStatus(swarm.FederationLifecycleStatus{Configured: true, State: "connecting"})
	snap, text = call()
	if !snap.Configured || snap.BridgeState != "connecting" || snap.Count != 0 {
		t.Fatalf("unexpected connecting snap: %+v", snap)
	}
	if want := "Comlink federation bridge is connecting. mesh_placement_policy=auto_resource"; text != want {
		t.Fatalf("connecting text got %q, want %q", text, want)
	}
	if h.Mgr.HasProfileHostSelector() {
		t.Fatalf("expected HasProfileHostSelector false while dispatcher is nil")
	}
	if err := h.Mgr.PromoteBlackboardToRemoteParent(context.Background(), "peer-1", "swm-parent", swarm.BlackboardEntry{}); !errors.Is(err, swarm.ErrRemoteParentUnsupported) {
		t.Fatalf("expected fail-closed ErrRemoteParentUnsupported with nil dispatcher, got %v", err)
	}

	// disp==nil, reconnecting with all optional fields and with omitted optional fields.
	setStatus(swarm.FederationLifecycleStatus{
		Configured:  true,
		State:       "reconnecting",
		Attempt:     3,
		LastError:   "dial timeout",
		NextRetryAt: "2026-12-15T04:15:00Z",
	})
	snap, text = call()
	if !snap.Configured || snap.BridgeState != "reconnecting" || snap.ReconnectAttempt != 3 || snap.LastError != "dial timeout" || snap.NextRetryAt != "2026-12-15T04:15:00Z" {
		t.Fatalf("unexpected reconnecting snap: %+v", snap)
	}
	if want := "Comlink federation bridge is reconnecting (attempt 3, last error: dial timeout, next_retry_at=2026-12-15T04:15:00Z). mesh_placement_policy=auto_resource"; text != want {
		t.Fatalf("reconnecting text got %q, want %q", text, want)
	}

	setStatus(swarm.FederationLifecycleStatus{Configured: true, State: "reconnecting", Attempt: 2})
	_, text = call()
	if want := "Comlink federation bridge is reconnecting (attempt 2). mesh_placement_policy=auto_resource"; text != want {
		t.Fatalf("reconnecting (attempt only) got %q, want %q", text, want)
	}

	setStatus(swarm.FederationLifecycleStatus{Configured: true, State: "reconnecting"})
	_, text = call()
	if want := "Comlink federation bridge is reconnecting. mesh_placement_policy=auto_resource"; text != want {
		t.Fatalf("reconnecting (bare) got %q, want %q", text, want)
	}

	// disp==nil, unavailable with and without last_error.
	setStatus(swarm.FederationLifecycleStatus{Configured: true, State: "unavailable", LastError: "cert expired"})
	snap, text = call()
	if !snap.Configured || snap.BridgeState != "unavailable" || snap.LastError != "cert expired" {
		t.Fatalf("unexpected unavailable snap: %+v", snap)
	}
	if want := "Comlink federation bridge is unavailable (last error: cert expired). mesh_placement_policy=auto_resource"; text != want {
		t.Fatalf("unavailable text got %q, want %q", text, want)
	}

	setStatus(swarm.FederationLifecycleStatus{Configured: true, State: "unavailable"})
	_, text = call()
	if want := "Comlink federation bridge is unavailable. mesh_placement_policy=auto_resource"; text != want {
		t.Fatalf("unavailable (bare) got %q, want %q", text, want)
	}

	// disp!=nil: only "reconnecting" and "unavailable" overlay the 4 fields; non-empty peers add newline instead of returning early.
	peer1 := "peer0000" + strings.Repeat("c", 24)
	stub := &stubPeerDirectoryDispatcher{
		status: swarm.FederationStatusSnapshot{Configured: true, SelfNumber: "peer0000" + strings.Repeat("0", 24), MaxCalls: 64},
		peers: []swarm.FederationPeerInfo{
			{PeerNumber: peer1, PeerShortID: peer1[:16], State: "online", Online: true, ProtoVersion: 2, HelloVerified: true, Eligible: true, FreeSlots: 4, MaxLocalWorkers: 8},
		},
	}
	h.Mgr.SetFederationDispatcher(stub)

	for _, nonOverlay := range []string{"", "connected", "connecting"} {
		setStatus(swarm.FederationLifecycleStatus{Configured: true, State: nonOverlay, Attempt: 5, LastError: "stale", NextRetryAt: "2026-12-15T04:16:00Z"})
		snap, text = call()
		if snap.BridgeState != "" || snap.ReconnectAttempt != 0 || snap.LastError != "" || snap.NextRetryAt != "" {
			t.Fatalf("state %q must not overlay when disp!=nil: %+v", nonOverlay, snap)
		}
		if !strings.HasPrefix(text, "Comlink Federation Peers: 1/1 eligible") {
			t.Fatalf("state %q unexpected header: %q", nonOverlay, text)
		}
	}

	setStatus(swarm.FederationLifecycleStatus{Configured: true, State: "reconnecting", Attempt: 4, LastError: "eof", NextRetryAt: "2026-12-15T04:20:00Z"})
	snap, text = call()
	if snap.BridgeState != "reconnecting" || snap.ReconnectAttempt != 4 || snap.LastError != "eof" || snap.NextRetryAt != "2026-12-15T04:20:00Z" || snap.Count != 1 {
		t.Fatalf("expected reconnecting overlay with peer retained: %+v", snap)
	}
	if !strings.HasPrefix(text, "Comlink federation bridge is reconnecting (attempt 4, last error: eof, next_retry_at=2026-12-15T04:20:00Z). mesh_placement_policy=auto_resource\nComlink Federation Peers: 1/1 eligible") {
		t.Fatalf("unexpected reconnecting+peers text: %q", text)
	}
	if !strings.Contains(text, peer1[:16]) {
		t.Fatalf("expected peer line preserved after newline: %q", text)
	}

	setStatus(swarm.FederationLifecycleStatus{Configured: true, State: "unavailable", LastError: "relay down"})
	snap, text = call()
	if snap.BridgeState != "unavailable" || snap.LastError != "relay down" || snap.Count != 1 {
		t.Fatalf("expected unavailable overlay with peer retained: %+v", snap)
	}
	if !strings.HasPrefix(text, "Comlink federation bridge is unavailable (last error: relay down). mesh_placement_policy=auto_resource\nComlink Federation Peers: 1/1 eligible") {
		t.Fatalf("unexpected unavailable+peers text: %q", text)
	}

	// Concurrent provider swap and ListFederationPeers calls remain race-free.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func(n int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				h.Mgr.SetFederationLifecycleStatusProvider(func() swarm.FederationLifecycleStatus {
					return swarm.FederationLifecycleStatus{Configured: true, State: "reconnecting", Attempt: n + j}
				})
			}
		}(i)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				if _, err := h.Mgr.ListFederationPeers(context.Background(), swarm.FederationPeerQuery{}); err != nil {
					t.Errorf("ListFederationPeers error: %v", err)
				}
			}
		}()
	}
	wg.Wait()
}
