package mcp_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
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
		if req.RequireOnline && !p.Online {
			continue
		}
		if req.RequireVerifiedProfile && !p.ProfileVerified {
			continue
		}
		if req.RequireGitRef && !p.SupportsGitRefRemote {
			continue
		}
		if req.MinFreeSlots > 0 && p.FreeSlots < req.MinFreeSlots {
			continue
		}
		out = append(out, p)
	}
	if req.Limit > 0 && len(out) > req.Limit {
		out = out[:req.Limit]
	}
	return out, nil
}

func TestNexFederationPeers_SchemaUnconfiguredAndAuthModes(t *testing.T) {
	// 1. Verify ToolDefinitions() includes nex_federation_peers with expected read-only properties.
	var found *mcp.ToolDef
	for _, td := range mcp.ToolDefinitions() {
		if td.Name == "nex_federation_peers" {
			cp := td
			found = &cp
			break
		}
	}
	if found == nil {
		t.Fatal("nex_federation_peers missing from mcp.ToolDefinitions()")
	}
	props, ok := found.InputSchema["properties"].(map[string]any)
	if !ok {
		t.Fatal("nex_federation_peers missing InputSchema.properties")
	}
	for _, key := range []string{
		"target_family", "target_bucket", "preferred_role", "require_git_ref",
		"require_online", "require_verified_profile", "min_free_slots",
		"max_staleness_sec", "include_offline", "refresh_profiles", "limit",
	} {
		if _, exists := props[key]; !exists {
			t.Fatalf("nex_federation_peers missing schema property %q", key)
		}
	}

	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	hmacKey := "test-hmac-key-federation-peers-32bytes!!"
	iss, err := execauth.NewIssuer(hmacKey)
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetExecAuthIssuer(iss)
	exec := &mcp.Executor{
		Swarms:   mgr,
		Token:    "tok-fed-peers-32bytes-minimum-val!!",
		HMACKey:  hmacKey,
		ExecAuth: iss,
	}

	// 2. When Comlink is unconfigured, unverified global call succeeds gracefully with configured=false.
	unconfRes := exec.Execute(context.Background(), "nex_federation_peers", map[string]any{})
	if unconfRes.IsError {
		t.Fatalf("expected unconfigured nex_federation_peers to succeed cleanly, got %+v", unconfRes)
	}
	unconfSnap, ok := unconfRes.StructuredContent.(swarm.FederationPeersSnapshot)
	if !ok || unconfSnap.Configured || unconfSnap.Count != 0 {
		t.Fatalf("unexpected unconfigured snapshot: %+v", unconfRes.StructuredContent)
	}

	// 3. Attach stub peer directory and verify unverified, HMAC-signed, and NC-2 exec-token callers.
	peer1 := "mother00" + strings.Repeat("a", 120)
	peer2 := "mother00" + strings.Repeat("b", 120)
	stub := &stubPeerDirectoryDispatcher{
		status: swarm.FederationStatusSnapshot{
			Configured:         true,
			SelfNumber:         "mother00" + strings.Repeat("0", 120),
			DualLaneEnabled:    true,
			OutcomesNegotiated: true,
			MaxCalls:           128,
		},
		peers: []swarm.FederationPeerInfo{
			{
				PeerNumber:           peer1,
				PeerShortID:          peer1[:16],
				State:                "online",
				Online:               true,
				ProtoVersion:         2,
				HelloVerified:        true,
				DualLaneActive:       true,
				Eligible:             true,
				Score:                650,
				MaxLocalWorkers:      32,
				FreeSlots:            24,
				RoleHint:             "verifier_farm",
				SupportsGitRefRemote: true,
				ProfileName:          "AlphaFarm",
				ProfileVerified:      true,
			},
			{
				PeerNumber:           peer2,
				PeerShortID:          peer2[:16],
				State:                "online",
				Online:               true,
				ProtoVersion:         2,
				HelloVerified:        true,
				Eligible:             true,
				Score:                300,
				MaxLocalWorkers:      16,
				FreeSlots:            6,
				RoleHint:             "worker",
				SupportsGitRefRemote: false,
				ProfileName:          "BetaUnverified",
				ProfileVerified:      false,
			},
		},
	}
	mgr.SetFederationDispatcher(stub)

	// Unverified global read-only call (with alias coercion: family->target_family, role->preferred_role, require_verified->require_verified_profile).
	res := exec.Execute(context.Background(), "nex_federation_peers", map[string]any{
		"family":           "google",
		"role":             "verifier_farm",
		"require_verified": true,
		"require_git_ref":  true,
		"min_free_slots":   8,
	})
	if res.IsError {
		t.Fatalf("nex_federation_peers failed: %+v", res)
	}
	snap, ok := res.StructuredContent.(swarm.FederationPeersSnapshot)
	if !ok || !snap.Configured || snap.MaxCalls != 128 || !snap.DualLaneEnabled || !snap.OutcomesNegotiated {
		t.Fatalf("unexpected configured snapshot: %+v", res.StructuredContent)
	}
	if snap.Count != 1 || snap.EligibleCount != 1 || snap.Peers[0].PeerNumber != peer1 {
		t.Fatalf("unexpected filtered peers: %+v", snap.Peers)
	}
	stub.mu.Lock()
	gotQ := stub.lastQ
	stub.mu.Unlock()
	if gotQ.TargetFamily != "google" || gotQ.PreferredRole != "verifier_farm" || !gotQ.RequireVerifiedProfile || gotQ.MinFreeSlots != 8 {
		t.Fatalf("alias coercion / query propagation mismatch: %+v", gotQ)
	}

	// NC-2 Style #3 exec bearer token call works cleanly without requiring swarm_id.
	initRes := signedCall(t, exec, hmacKey, "conv-coord-peers", "nex_swarm_init", map[string]any{
		"title":        "ExecAuth Peer Discovery",
		"goal_purpose": "Test nex_federation_peers via exec bearer token",
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init: %+v", initRes)
	}
	sw := initRes.StructuredContent.(*swarm.SwarmSnapshot)
	wMem, err := mgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: "conv-coord-peers",
		Name:         "broker-1",
		Role:         swarm.RoleWorker,
		Brief:        "Mesh broker",
		StartParked:  true,
	})
	if err != nil {
		t.Fatalf("SpawnMember: %v", err)
	}
	tok, _, err := iss.Mint(execauth.MintRequest{
		SwarmID:        sw.SwarmID,
		MemberName:     wMem.Name,
		Role:           wMem.Role,
		PublicID:       wMem.PublicID,
		ConversationID: wMem.ConversationID,
		TTL:            5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Mint exec token: %v", err)
	}
	execRes := exec.Execute(context.Background(), "nex_federation_peers", map[string]any{
		activeconv.CallerExecTokenField: tok,
		"require_online":                true,
	})
	if execRes.IsError {
		t.Fatalf("exec-token nex_federation_peers failed: %+v", execRes)
	}
	execSnap := execRes.StructuredContent.(swarm.FederationPeersSnapshot)
	if execSnap.Count != 2 {
		t.Fatalf("expected 2 peers via exec token, got %d", execSnap.Count)
	}
}

func TestNexFederationPeers_LiveComlinkBridgeIntegration(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	mother, err := circuit.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	peerID, err := circuit.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	peerPub, _ := peerID.Public()
	selfNum := "mother00" + strings.Repeat("5", 120)
	peerNum := "mother00" + strings.Repeat("6", 120)
	cred, err := circuit.Mint(mother, peerNum, peerPub)
	if err != nil {
		t.Fatal(err)
	}
	signed, err := comlinkbridge.SignIntroduction(peerID, peerNum, "sess-live-1", comlinkbridge.IntroductionProfile{
		Name: "LiveMeshPeer",
		Bio:  "role=verifier_farm;tags=gpu,claude",
	})
	if err != nil {
		t.Fatal(err)
	}

	fed := comlinkbridge.NewFederationBridgeWithOptions(nil, mgr, comlinkbridge.FederationOptions{
		SelfNumber:        selfNum,
		AllowedParentsRaw: peerNum,
		DualLane:          true,
		MaxCalls:          128,
	})
	defer fed.Close()
	if err := fed.UpsertVerifiedPeerProfile(peerNum, cred, *signed); err != nil {
		t.Fatalf("UpsertVerifiedPeerProfile: %v", err)
	}
	mgr.SetFederationDispatcher(fed)

	exec := &mcp.Executor{Swarms: mgr, Token: "tok-live-integration"}
	res := exec.Execute(context.Background(), "nex_federation_peers", map[string]any{
		"require_verified_profile": true,
		"include_offline":          true,
	})
	if res.IsError {
		t.Fatalf("nex_federation_peers live integration failed: %+v", res)
	}
	snap := res.StructuredContent.(swarm.FederationPeersSnapshot)
	if !snap.Configured || snap.MaxCalls != 128 || !snap.DualLaneEnabled || snap.Count != 1 {
		t.Fatalf("unexpected live snapshot: %+v", snap)
	}
	if snap.Peers[0].ProfileName != "LiveMeshPeer" || !snap.Peers[0].ProfileVerified {
		t.Fatalf("unexpected live peer profile: %+v", snap.Peers[0])
	}

	// Ensure nex import stays cleanly exercised.
	_, _ = nex.NewIdentity()
}
