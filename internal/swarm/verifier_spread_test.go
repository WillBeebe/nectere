package swarm

import (
	"fmt"
	"testing"
)

func TestSpawnVerifier_SoloAndBatchSpreadWithSoftAntiAffinity(t *testing.T) {
	t.Setenv(EnvMeshPlacementPolicy, "")
	h := newFastHarness(t)
	candidates := []string{"local", "peer-a", "peer-b"}
	fed := &modeATaskProfileFed{
		selectFn: func(req RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
			if req.PlacementPolicy == PlacementPolicyMeshOnly {
				return RemoteHostProfileSelection{FailClosedError: "no peers"}, nil
			}
			best := candidates[0]
			bestCount := req.AvoidPeerCounts[best]
			for _, c := range candidates[1:] {
				if cnt := req.AvoidPeerCounts[c]; cnt < bestCount {
					best = c
					bestCount = cnt
				}
			}
			return RemoteHostProfileSelection{Local: best == "local", Peer: best}, nil
		},
	}
	h.mgr.SetFederationDispatcher(fed)

	sw, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Verifier Spread Swarm",
		GoalPurpose:       "Verifiers spread via SpreadBatch and soft anti-affinity",
		CoordinatorConvID: "conv-coord-vspread",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	// Solo worker must remain sticky (SpreadBatch=false, AvoidPeerCounts=nil).
	before := len(fed.snapshotReqs())
	if _, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: "conv-coord-vspread",
		Name:         "w-solo",
		Role:         RoleWorker,
		StartParked:  true,
		Brief:        "Solo worker",
	}); err != nil {
		t.Fatalf("SpawnMember(w-solo): %v", err)
	}
	wReqs := fed.snapshotReqs()[before:]
	if len(wReqs) != 1 || wReqs[0].SpreadBatch || len(wReqs[0].AvoidPeerCounts) != 0 {
		t.Fatalf("solo worker selection = %+v, want SpreadBatch=false and empty AvoidPeerCounts", wReqs)
	}

	// Two separate solo verifier spawns must set SpreadBatch=true and land on distinct hosts.
	before = len(fed.snapshotReqs())
	v1, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: "conv-coord-vspread",
		Name:         "v-solo-1",
		Role:         RoleVerifier,
		Brief:        "Solo verifier 1",
	})
	if err != nil {
		t.Fatalf("SpawnMember(v-solo-1): %v", err)
	}
	v2, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: "conv-coord-vspread",
		Name:         "v-solo-2",
		Role:         RoleVerifier,
		Brief:        "Solo verifier 2",
	})
	if err != nil {
		t.Fatalf("SpawnMember(v-solo-2): %v", err)
	}
	vReqs := fed.snapshotReqs()[before:]
	if len(vReqs) != 2 || !vReqs[0].SpreadBatch || !vReqs[1].SpreadBatch {
		t.Fatalf("solo verifier selections = %+v, want SpreadBatch=true on both", vReqs)
	}
	if len(vReqs[0].AvoidPeerCounts) != 0 {
		t.Fatalf("first verifier AvoidPeerCounts = %v, want empty", vReqs[0].AvoidPeerCounts)
	}
	host1 := memberPlacementPeerKey(v1.Transport, v1.ComlinkPeer)
	host2 := memberPlacementPeerKey(v2.Transport, v2.ComlinkPeer)
	if vReqs[1].AvoidPeerCounts[host1] != 1 {
		t.Fatalf("second verifier AvoidPeerCounts = %v, want %s:1", vReqs[1].AvoidPeerCounts, host1)
	}
	if host1 == host2 {
		t.Fatalf("expected sequential solo verifiers on distinct hosts, both landed on %q", host1)
	}

	// Failed mesh_only verifier spawn must not leak in-flight placement state.
	if _, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:         sw.SwarmID,
		CallerConvID:    "conv-coord-vspread",
		Name:            "v-fail",
		Role:            RoleVerifier,
		PlacementPolicy: PlacementPolicyMeshOnly,
		Brief:           "Should fail closed",
	}); err == nil {
		t.Fatal("expected mesh_only verifier spawn to fail closed")
	}

	// Concurrent batch of 6 verifiers in a fresh swarm must serialize placement and split 2/2/2.
	swBatch, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Verifier Batch Spread",
		GoalPurpose:       "Concurrent verifier batch splits evenly",
		CoordinatorConvID: "conv-coord-vbatch",
	})
	if err != nil {
		t.Fatalf("InitSwarm(batch): %v", err)
	}
	batch, err := h.mgr.SpawnMemberBatch(h.ctx, SpawnMemberBatchRequest{
		SwarmID:      swBatch.SwarmID,
		CallerConvID: "conv-coord-vbatch",
		Name:         "vb",
		N:            6,
		Role:         RoleVerifier,
		Brief:        "Batch verifier",
	})
	if err != nil {
		t.Fatalf("SpawnMemberBatch: %v", err)
	}
	counts := make(map[string]int, len(candidates))
	for _, mem := range batch {
		counts[memberPlacementPeerKey(mem.Transport, mem.ComlinkPeer)]++
	}
	for _, c := range candidates {
		if counts[c] != 2 {
			t.Fatalf("candidate %s got %d/6 concurrent batch verifiers, want 2 (all=%v)", c, counts[c], counts)
		}
	}

	for _, id := range []string{sw.SwarmID, swBatch.SwarmID} {
		ls, err := h.mgr.getLive(id)
		if err != nil {
			t.Fatalf("getLive(%s): %v", id, err)
		}
		ls.verifierPlaceMu.Lock()
		leaked := fmt.Sprintf("%v", ls.verifierPlaceInFlight)
		n := len(ls.verifierPlaceInFlight)
		ls.verifierPlaceMu.Unlock()
		if n != 0 {
			t.Fatalf("swarm %s leaked in-flight verifier placements: %s", id, leaked)
		}
	}
}
