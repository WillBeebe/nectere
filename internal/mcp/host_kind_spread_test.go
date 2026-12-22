package mcp_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// profileHostKindStub extends hostKindPeerStub with RemoteHostProfileSelector so
// resolveWorkerHostKind defers auto/empty comlink_peer selection to per-member
// profile scoring (SpreadBatch + ReserveSlotKey) instead of hard-pinning snap.Peers[0].
type profileHostKindStub struct {
	hostKindPeerStub
	selMu    sync.Mutex
	selReqs  []swarm.RemoteHostProfileRequest
	rrCursor int
}

func (s *profileHostKindStub) SelectHostForProfile(req swarm.RemoteHostProfileRequest) swarm.RemoteHostProfileSelection {
	s.selMu.Lock()
	defer s.selMu.Unlock()
	s.selReqs = append(s.selReqs, req)

	var matching []swarm.FederationPeerInfo
	for _, p := range s.peers {
		if !p.Online || (!p.Eligible && !(req.SpreadBatch && p.IneligibleReason == "insufficient_free_slots")) {
			continue
		}
		if req.RequiredHostKind != "" && !slices.ContainsFunc(p.HostKinds, func(hk string) bool { return strings.EqualFold(hk, req.RequiredHostKind) }) {
			continue
		}
		matching = append(matching, p)
	}
	if len(matching) == 0 {
		return swarm.RemoteHostProfileSelection{FailClosedError: "no matching peer"}
	}
	chosen := matching[0]
	if req.SpreadBatch {
		chosen = matching[s.rrCursor%len(matching)]
		s.rrCursor++
	}
	return swarm.RemoteHostProfileSelection{
		Local: false,
		Peer:  chosen.PeerNumber,
		Score: 1000,
	}
}

// TestExecutor_HostKindPoolAndBatchDeferAutoToProfileSelector guards LB2: when a
// profile host selector is wired, passing required_host_kind or preferred_host_kind
// with comlink_peer="auto" (or omitted) must not hard-pin pools[], members[], or
// batch spawns to snap.Peers[0] before enrollment spreads them across matching peers.
func TestExecutor_HostKindPoolAndBatchDeferAutoToProfileSelector(t *testing.T) {
	t.Setenv(swarm.EnvMeshPlacementPolicy, "")
	h := newMCPExtHarness(t, true, nil)
	h.Exec.AllowUnverified = true
	stub := &profileHostKindStub{
		hostKindPeerStub: hostKindPeerStub{
			status: swarm.FederationStatusSnapshot{Configured: true, SelfNumber: "self-0001"},
			peers: []swarm.FederationPeerInfo{
				{PeerNumber: "peer-j-1", PeerShortID: "pj1", HostLabel: "j1", State: "online", Online: true, Eligible: true, FreeSlots: 64, HostKinds: []string{"claude"}},
				{PeerNumber: "peer-j-2", PeerShortID: "pj2", HostLabel: "j2", State: "online", Online: true, Eligible: true, FreeSlots: 64, HostKinds: []string{"claude"}},
				{PeerNumber: "peer-j-3", PeerShortID: "pj3", HostLabel: "j3", State: "online", Online: true, Eligible: true, FreeSlots: 64, HostKinds: []string{"claude"}},
				{PeerNumber: "peer-j-4", PeerShortID: "pj4", HostLabel: "j4", State: "online", Online: true, Eligible: true, FreeSlots: 64, HostKinds: []string{"claude"}},
				{PeerNumber: "peer-other", PeerShortID: "po", HostLabel: "other", State: "online", Online: true, Eligible: true, FreeSlots: 64, HostKinds: []string{"cursor"}},
			},
		},
	}
	h.Mgr.SetFederationDispatcher(stub)

	const coordConv = "coord-hk-spread"
	initRes := h.Exec.Execute(context.Background(), "nex_swarm_init", map[string]any{
		"caller_conv_id":   coordConv,
		"title":            "HostKind Spread Swarm",
		"goal_purpose":     "Verify pools spread across peers matching required_host_kind",
		"placement_policy": "mesh_only",
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init failed: %s", firstText(initRes))
	}
	sid := initRes.StructuredContent.(*swarm.SwarmSnapshot).SwarmID

	poolRes := h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id": coordConv,
		"swarm_id":       sid,
		"pools": []map[string]any{
			{
				"name":               "w",
				"role":               "worker",
				"n":                  8,
				"brief":              "spread me",
				"transport":          "comlink",
				"comlink_peer":       "auto",
				"required_host_kind": "claude",
				"placement_policy":   "mesh_only",
				"start_parked":       true,
			},
		},
	})
	if poolRes.IsError {
		t.Fatalf("pools[] spawn failed: %s", firstText(poolRes))
	}
	snap, ok := h.Mgr.GetSwarm(sid)
	if !ok {
		t.Fatalf("GetSwarm(%q) not found", sid)
	}
	counts := make(map[string]int)
	for i := 1; i <= 8; i++ {
		name := fmt.Sprintf("w-%d", i)
		m := snap.Members[name]
		if m == nil {
			t.Fatalf("missing member %s", name)
		}
		if !strings.HasPrefix(m.ComlinkPeer, "peer-j-") {
			t.Fatalf("%s placed on %q, want peer-j-*", name, m.ComlinkPeer)
		}
		counts[m.ComlinkPeer]++
	}
	if len(counts) != 4 {
		t.Fatalf("pools[] spawn with required_host_kind did not spread across 4 peers: %v", counts)
	}

	stub.selMu.Lock()
	reqs := append([]swarm.RemoteHostProfileRequest(nil), stub.selReqs...)
	stub.selMu.Unlock()
	if len(reqs) != 8 {
		t.Fatalf("expected 8 profile selections, got %d", len(reqs))
	}
	for i, r := range reqs {
		if !r.SpreadBatch || r.RequiredHostKind != "claude" || r.ReserveSlotKey == "" {
			t.Fatalf("selection %d missing spread/host_kind/key: %+v", i, r)
		}
	}

	// Missing required_host_kind must still fail closed.
	badRes := h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id": coordConv,
		"swarm_id":       sid,
		"pools": []map[string]any{
			{
				"name":               "bad",
				"n":                  2,
				"brief":              "no match",
				"transport":          "comlink",
				"comlink_peer":       "auto",
				"required_host_kind": "opencode",
				"start_parked":       true,
			},
		},
	})
	if !badRes.IsError {
		t.Fatalf("expected fail-closed error when no peer matches required_host_kind=opencode")
	}

	// Batch spawn with preferred_host_kind also defers to profile selector.
	batchRes := h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id":      coordConv,
		"swarm_id":            sid,
		"name":                "b",
		"n":                   4,
		"brief":               "batch spread",
		"transport":           "comlink",
		"comlink_peer":        "auto",
		"preferred_host_kind": "claude",
		"placement_policy":    "mesh_only",
		"start_parked":        true,
	})
	if batchRes.IsError {
		t.Fatalf("batch spawn with preferred_host_kind failed: %s", firstText(batchRes))
	}
	snap, _ = h.Mgr.GetSwarm(sid)
	bCounts := make(map[string]int)
	for i := 1; i <= 4; i++ {
		m := snap.Members[fmt.Sprintf("b-%d", i)]
		bCounts[m.ComlinkPeer]++
	}
	if len(bCounts) < 2 {
		t.Fatalf("batch spawn with preferred_host_kind pinned to one peer: %v", bCounts)
	}

	// SAT5: saturated peers (FreeSlots=0, IneligibleReason=insufficient_free_slots) still
	// defer auto to the profile selector so oversubscribed pools can queue instead of failing early.
	for i := range stub.peers {
		if slices.Contains(stub.peers[i].HostKinds, "claude") {
			stub.peers[i].FreeSlots = 0
			stub.peers[i].Eligible = false
			stub.peers[i].IneligibleReason = "insufficient_free_slots"
		}
	}
	satRes := h.Exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id": coordConv,
		"swarm_id":       sid,
		"pools": []map[string]any{
			{
				"name":               "sat",
				"n":                  4,
				"brief":              "queue on full peers",
				"transport":          "comlink",
				"comlink_peer":       "auto",
				"required_host_kind": "claude",
				"placement_policy":   "mesh_only",
				"start_parked":       true,
			},
		},
	})
	if satRes.IsError {
		t.Fatalf("saturated pools[] spawn with required_host_kind failed early: %s", firstText(satRes))
	}
}
