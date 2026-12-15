package comlinkbridge

import (
	"fmt"
	"testing"
	"time"
)

func TestSelectHostForProfile_SpreadBatchReservesAndPenalizesLocal(t *testing.T) {
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	fed := newTestFedBridge(t, nil, nil, FederationOptions{
		SelfNumber: syntheticPeerNumber(260),
		LocalCapacityFn: func() HostCapacity {
			return HostCapacity{
				HostLabel:            "edge-local",
				RoleHint:             "edge",
				MaxLocalWorkers:      12,
				FreeSlots:            12,
				CPUCores:             24,
				CPUIdlePct:           98,
				MemTotalBytes:        94 << 30,
				MemAvailBytes:        80 << 30,
				DiskFreeBytes:        300 << 30,
				SupportsGitRefRemote: true,
				GoCacheWarm:          true,
				DualLaneReady:        true,
				WarmRepoFingerprints: []string{"fp-main"},
				FamilyQuotaPct:       map[string]int{"google": 95},
				BucketQuotaPct:       map[string]int{"gemini-flash-next": 95},
			}
		},
	})
	peers := make([]string, 0, 3)
	for i := 0; i < 3; i++ {
		p := syntheticPeerNumber(261 + i)
		seedAutoRoutingCircuit(fed, p, fmt.Sprintf("call-lspread-%d", i), HostCapacity{
			HostLabel:            fmt.Sprintf("remote-%d", i),
			RoleHint:             "worker",
			MaxLocalWorkers:      64,
			FreeSlots:            64,
			CPUCores:             64,
			CPUIdlePct:           98,
			MemTotalBytes:        118 << 30,
			MemAvailBytes:        100 << 30,
			DiskFreeBytes:        300 << 30,
			SupportsGitRefRemote: true,
			GoCacheWarm:          true,
			DualLaneReady:        true,
			WarmRepoFingerprints: []string{"fp-main"},
			FamilyQuotaPct:       map[string]int{"google": 95},
			BucketQuotaPct:       map[string]int{"gemini-flash-next": 95},
			RTTMs:                10 + int64(i*2),
			AcceptsSelf:          true,
			UpdatedAt:            now,
		})
		peers = append(peers, p)
	}

	counts := make(map[string]int)
	for i := 0; i < 12; i++ {
		res := fed.SelectHostForProfile(TaskProfile{
			SwarmID:         "swm-local-spread",
			TaskKind:        TaskKindLLMWorker,
			PlacementPolicy: PlacementPolicyAutoResource,
			ModelFamily:     "google",
			ModelBucket:     "gemini-flash-next",
			RepoFP:          "fp-main",
			SpreadBatch:     true,
			ReserveSlotKey:  fmt.Sprintf("swm-local-spread:w-%d", i),
			Now:             now,
		})
		if res.Winner == nil {
			t.Fatalf("spawn %d: unexpected nil winner (fail=%q)", i, res.FailClosedError)
		}
		counts[res.Winner.PeerID]++
	}
	if counts["local"] == 0 || counts["local"] > 5 {
		t.Fatalf("expected local to share the 12-member burst instead of hogging it, got counts=%v", counts)
	}
	for _, p := range peers {
		if counts[p] == 0 {
			t.Fatalf("expected remote peer %.16s to receive work once local penalized, got counts=%v", p, counts)
		}
	}

	// Past VirtualSlotMinHold, local virtual reservations must retire cleanly.
	tLate := now.Add(VirtualSlotMinHold + time.Second)
	for i, p := range peers {
		seedAutoRoutingCircuit(fed, p, fmt.Sprintf("call-lspread-late-%d", i), HostCapacity{
			HostLabel:            fmt.Sprintf("remote-%d", i),
			RoleHint:             "worker",
			MaxLocalWorkers:      64,
			FreeSlots:            54,
			ActiveWorkers:        10,
			CPUCores:             64,
			CPUIdlePct:           98,
			MemTotalBytes:        118 << 30,
			MemAvailBytes:        100 << 30,
			DiskFreeBytes:        300 << 30,
			SupportsGitRefRemote: true,
			GoCacheWarm:          true,
			DualLaneReady:        true,
			WarmRepoFingerprints: []string{"fp-main"},
			FamilyQuotaPct:       map[string]int{"google": 95},
			BucketQuotaPct:       map[string]int{"gemini-flash-next": 95},
			RTTMs:                10 + int64(i*2),
			AcceptsSelf:          true,
			UpdatedAt:            tLate,
		})
	}
	resLate := fed.SelectHostForProfile(TaskProfile{
		SwarmID:         "swm-local-spread",
		TaskKind:        TaskKindLLMWorker,
		PlacementPolicy: PlacementPolicyAutoResource,
		ModelFamily:     "google",
		ModelBucket:     "gemini-flash-next",
		RepoFP:          "fp-main",
		SpreadBatch:     true,
		ReserveSlotKey:  "swm-local-spread:w-late",
		Now:             tLate,
	})
	if resLate.Winner == nil || !resLate.Winner.IsLocal {
		t.Fatalf("expected idle local to win after VirtualSlotMinHold retirement, got %+v", resLate.Winner)
	}
}

func TestSelectHostForProfile_AvoidPeerCountsSplitsWitnessPairAndScales(t *testing.T) {
	now := time.Date(2026, 12, 15, 0, 10, 0, 0, time.UTC)
	fed := newTestFedBridge(t, nil, nil, FederationOptions{
		SelfNumber: syntheticPeerNumber(270),
		LocalCapacityFn: func() HostCapacity {
			return HostCapacity{
				HostLabel:            "edge-local",
				RoleHint:             "edge",
				MaxLocalWorkers:      12,
				FreeSlots:            12,
				CPUCores:             24,
				CPUIdlePct:           98,
				MemTotalBytes:        94 << 30,
				MemAvailBytes:        80 << 30,
				DiskFreeBytes:        300 << 30,
				SupportsGitRefRemote: true,
				GoCacheWarm:          true,
				DualLaneReady:        true,
				WarmRepoFingerprints: []string{"fp-repo"},
				FamilyQuotaPct:       map[string]int{"google": 95},
				BucketQuotaPct:       map[string]int{"gemini-flash-next": 95},
			}
		},
	})
	coldPeer := syntheticPeerNumber(271)
	seedAutoRoutingCircuit(fed, coldPeer, "call-cold-0", HostCapacity{
		HostLabel:            "remote-cold",
		RoleHint:             "worker",
		MaxLocalWorkers:      64,
		FreeSlots:            64,
		CPUCores:             64,
		CPUIdlePct:           98,
		MemTotalBytes:        118 << 30,
		MemAvailBytes:        100 << 30,
		DiskFreeBytes:        300 << 30,
		SupportsGitRefRemote: true,
		GoCacheWarm:          true,
		DualLaneReady:        true,
		FamilyQuotaPct:       map[string]int{"google": 95},
		BucketQuotaPct:       map[string]int{"gemini-flash-next": 95},
		RTTMs:                20,
		AcceptsSelf:          true,
		UpdatedAt:            now,
	})

	// Warm edge local wins first verifier; second splits onto cold remote peer via soft anti-affinity.
	v1 := fed.SelectHostForProfile(TaskProfile{
		SwarmID:         "swm-wit-pair",
		TaskKind:        TaskKindVerifier,
		PlacementPolicy: PlacementPolicyAutoResource,
		PreferredRole:   "verifier_farm",
		ModelFamily:     "google",
		ModelBucket:     "gemini-flash-next",
		RepoFP:          "fp-repo",
		SpreadBatch:     true,
		ReserveSlotKey:  "swm-wit-pair:v1",
		Now:             now,
	})
	if v1.Winner == nil || !v1.Winner.IsLocal {
		t.Fatalf("expected warm local to win first verifier, got %+v", v1.Winner)
	}
	v2 := fed.SelectHostForProfile(TaskProfile{
		SwarmID:         "swm-wit-pair",
		TaskKind:        TaskKindVerifier,
		PlacementPolicy: PlacementPolicyAutoResource,
		PreferredRole:   "verifier_farm",
		ModelFamily:     "google",
		ModelBucket:     "gemini-flash-next",
		RepoFP:          "fp-repo",
		SpreadBatch:     true,
		ReserveSlotKey:  "swm-wit-pair:v2",
		AvoidPeerCounts: map[string]int{"local": 1},
		Now:             now,
	})
	if v2.Winner == nil || v2.Winner.PeerID != coldPeer {
		t.Fatalf("expected second verifier to split onto cold peer %.16s, got %+v", coldPeer, v2.Winner)
	}

	// Sequential solo spawn past VirtualSlotMinHold still splits warm vs cold remote peer.
	warmPeer := syntheticPeerNumber(272)
	tLater := now.Add(VirtualSlotMinHold + 2*time.Second)
	seedAutoRoutingCircuit(fed, warmPeer, "call-warm-1", HostCapacity{
		HostLabel:            "remote-warm",
		RoleHint:             "worker",
		MaxLocalWorkers:      64,
		FreeSlots:            64,
		CPUCores:             64,
		CPUIdlePct:           98,
		MemTotalBytes:        118 << 30,
		MemAvailBytes:        100 << 30,
		DiskFreeBytes:        300 << 30,
		SupportsGitRefRemote: true,
		GoCacheWarm:          true,
		DualLaneReady:        true,
		WarmRepoFingerprints: []string{"fp-repo"},
		FamilyQuotaPct:       map[string]int{"google": 95},
		BucketQuotaPct:       map[string]int{"gemini-flash-next": 95},
		RTTMs:                10,
		AcceptsSelf:          true,
		UpdatedAt:            tLater,
	})
	seedAutoRoutingCircuit(fed, coldPeer, "call-cold-1", HostCapacity{
		HostLabel:            "remote-cold",
		RoleHint:             "worker",
		MaxLocalWorkers:      64,
		FreeSlots:            64,
		CPUCores:             64,
		CPUIdlePct:           98,
		MemTotalBytes:        118 << 30,
		MemAvailBytes:        100 << 30,
		DiskFreeBytes:        300 << 30,
		SupportsGitRefRemote: true,
		GoCacheWarm:          true,
		DualLaneReady:        true,
		FamilyQuotaPct:       map[string]int{"google": 95},
		BucketQuotaPct:       map[string]int{"gemini-flash-next": 95},
		RTTMs:                30,
		AcceptsSelf:          true,
		UpdatedAt:            tLater,
	})
	vSeq := fed.SelectHostForProfile(TaskProfile{
		SwarmID:         "swm-wit-seq",
		TaskKind:        TaskKindVerifier,
		PlacementPolicy: PlacementPolicyMeshOnly,
		PreferredRole:   "verifier_farm",
		ModelFamily:     "google",
		ModelBucket:     "gemini-flash-next",
		RepoFP:          "fp-repo",
		SpreadBatch:     true,
		ReserveSlotKey:  "swm-wit-seq:v2",
		AvoidPeerCounts: map[string]int{warmPeer: 1},
		Now:             tLater,
	})
	if vSeq.Winner == nil || vSeq.Winner.PeerID != coldPeer {
		t.Fatalf("expected sequential verifier to split onto cold peer %.16s despite warm bonus, got %+v", coldPeer, vSeq.Winner)
	}

	// Soft anti-affinity never fails closed when only one eligible host exists.
	vOnly := fed.SelectHostForProfile(TaskProfile{
		SwarmID:         "swm-wit-only",
		TaskKind:        TaskKindVerifier,
		PlacementPolicy: PlacementPolicyLocalOnly,
		SpreadBatch:     true,
		ReserveSlotKey:  "swm-wit-only:v6",
		AvoidPeerCounts: map[string]int{"local": 5},
		Now:             tLater,
	})
	if vOnly.Winner == nil || !vOnly.Winner.IsLocal {
		t.Fatalf("expected single-host verifier spawn to succeed under soft anti-affinity, got %+v (fail=%q)", vOnly.Winner, vOnly.FailClosedError)
	}

	// 100 verifiers across 4 uniform peers spread evenly with zero failures.
	fed4, peers4, now4 := seedUniformSpreadBridge(t, 280, 4, 64)
	avoid := make(map[string]int, len(peers4))
	for i := 0; i < 100; i++ {
		res := fed4.SelectHostForProfile(TaskProfile{
			SwarmID:          "swm-wit-100",
			TaskKind:         TaskKindVerifier,
			PlacementPolicy:  PlacementPolicyMeshOnly,
			PreferredRole:    "verifier_farm",
			RequiredHostKind: "claude",
			ModelFamily:      "google",
			ModelBucket:      "gemini-flash-next",
			SpreadBatch:      true,
			ReserveSlotKey:   fmt.Sprintf("swm-wit-100:v-%d", i),
			AvoidPeerCounts:  avoid,
			Now:              now4,
		})
		if res.Winner == nil || res.Winner.IsLocal {
			t.Fatalf("verifier %d: unexpected winner %+v (fail=%q)", i, res.Winner, res.FailClosedError)
		}
		avoid[res.Winner.PeerID]++
	}
	for _, p := range peers4 {
		if avoid[p] != 25 {
			t.Fatalf("peer %.16s got %d/100 verifiers, want 25 (all=%v)", p, avoid[p], avoid)
		}
	}
}
