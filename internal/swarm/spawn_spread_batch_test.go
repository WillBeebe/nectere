package swarm

import (
	"sort"
	"testing"
)

// TestSpawnBatch_AutoPeerSpreadsAndReservesSlots guards the batch-placement regression
// found by the 100-member Comlink stress wave: every member of a pool landed on one
// 64-slot peer because spawn host selection never set SpreadBatch or ReserveSlotKey,
// so the per-swarm sticky host pinned the batch and no slot was reserved between
// heartbeats.
func TestSpawnBatch_AutoPeerSpreadsAndReservesSlots(t *testing.T) {
	t.Setenv(EnvMeshPlacementPolicy, "")
	h := newFastHarness(t)
	fed := &modeATaskProfileFed{
		selectFn: func(RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
			return RemoteHostProfileSelection{Local: false, Peer: "peer-a"}, nil
		},
	}
	h.mgr.SetFederationDispatcher(fed)

	sw, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Spread Batch Swarm",
		GoalPurpose:       "Batch spawns must spread across peers and reserve slots",
		CoordinatorConvID: "conv-coord-spread",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	assertSpread := func(label string, since int, wantNames []string) {
		t.Helper()
		reqs := fed.snapshotReqs()[since:]
		if len(reqs) < len(wantNames) {
			t.Fatalf("%s: got %d host selections, want at least %d", label, len(reqs), len(wantNames))
		}
		gotKeys := map[string]bool{}
		for i, req := range reqs {
			if !req.SpreadBatch {
				t.Fatalf("%s: selection %d has SpreadBatch=false; batch spawns must bypass the sticky host", label, i)
			}
			if req.ReserveSlotKey == "" {
				t.Fatalf("%s: selection %d has empty ReserveSlotKey; batch spawns must reserve a slot", label, i)
			}
			gotKeys[req.ReserveSlotKey] = true
		}
		var got, want []string
		for k := range gotKeys {
			got = append(got, k)
		}
		for _, n := range wantNames {
			want = append(want, spawnSlotReservationKey(sw.SwarmID, n))
		}
		sort.Strings(got)
		sort.Strings(want)
		if len(got) != len(want) {
			t.Fatalf("%s: reservation keys = %v, want %v", label, got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%s: reservation keys = %v, want %v", label, got, want)
			}
		}
	}

	// Homogeneous pool (name + n).
	before := len(fed.snapshotReqs())
	batch, err := h.mgr.SpawnMemberBatch(h.ctx, SpawnMemberBatchRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: "conv-coord-spread",
		Name:         "w",
		N:            4,
		Role:         RoleWorker,
		Model:        "pro",
		Transport:    TransportComlink,
		ComlinkPeer:  "auto",
		Brief:        "batch spread",
	})
	if err != nil {
		t.Fatalf("SpawnMemberBatch: %v", err)
	}
	if len(batch) != 4 {
		t.Fatalf("SpawnMemberBatch returned %d members, want 4", len(batch))
	}
	var batchNames []string
	for _, mem := range batch {
		if mem.Transport != TransportComlink || mem.ComlinkPeer != "peer-a" {
			t.Fatalf("batch member %q = (%q, %q), want (comlink, peer-a)", mem.Name, mem.Transport, mem.ComlinkPeer)
		}
		batchNames = append(batchNames, mem.Name)
	}
	assertSpread("SpawnMemberBatch", before, batchNames)

	// Heterogeneous members[] / pools[].
	before = len(fed.snapshotReqs())
	mixed, err := h.mgr.SpawnMembersMixed(h.ctx, SpawnMembersMixedRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: "conv-coord-spread",
		Members: []SpawnMemberRequest{
			{Name: "mx-1", Role: RoleWorker, Model: "pro", Transport: TransportComlink, ComlinkPeer: "auto", Brief: "mixed spread 1"},
			{Name: "mx-2", Role: RoleWorker, Model: "pro", Transport: TransportComlink, ComlinkPeer: "auto", Brief: "mixed spread 2"},
			{Name: "mx-3", Role: RoleWorker, Model: "pro", Transport: TransportComlink, ComlinkPeer: "auto", Brief: "mixed spread 3"},
		},
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed: %v", err)
	}
	if len(mixed) != 3 {
		t.Fatalf("SpawnMembersMixed returned %d members, want 3", len(mixed))
	}
	assertSpread("SpawnMembersMixed", before, []string{"mx-1", "mx-2", "mx-3"})

	// A lone spawn keeps the sticky host: one follow-up worker should stay next to
	// its swarm rather than hop peers.
	before = len(fed.snapshotReqs())
	if _, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: "conv-coord-spread",
		Name:         "solo",
		Role:         RoleWorker,
		Model:        "pro",
		Transport:    TransportComlink,
		ComlinkPeer:  "auto",
		Brief:        "single sticky spawn",
	}); err != nil {
		t.Fatalf("SpawnMember(solo): %v", err)
	}
	soloReqs := fed.snapshotReqs()[before:]
	if len(soloReqs) == 0 {
		t.Fatal("SpawnMember(solo): no host selection recorded")
	}
	for i, req := range soloReqs {
		if req.SpreadBatch {
			t.Fatalf("SpawnMember(solo): selection %d has SpreadBatch=true; single spawns must keep the sticky host", i)
		}
	}
}

func TestSpawnSlotReservationKey(t *testing.T) {
	if got := spawnSlotReservationKey(" swm-1 ", " w-1 "); got != "spawn:swm-1/w-1" {
		t.Fatalf("spawnSlotReservationKey = %q, want %q", got, "spawn:swm-1/w-1")
	}
	if got := spawnSlotReservationKey("", "w-1"); got != "" {
		t.Fatalf("spawnSlotReservationKey(empty swarm) = %q, want empty", got)
	}
	if got := spawnSlotReservationKey("swm-1", ""); got != "" {
		t.Fatalf("spawnSlotReservationKey(empty member) = %q, want empty", got)
	}
}
