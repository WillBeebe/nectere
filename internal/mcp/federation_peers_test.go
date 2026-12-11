package mcp_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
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
