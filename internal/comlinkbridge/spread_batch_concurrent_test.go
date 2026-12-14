package comlinkbridge

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func seedUniformSpreadBridge(t *testing.T, baseIdx int, peerCount, maxWorkers int) (*FederationBridge, []string, time.Time) {
	t.Helper()
	now := time.Now().UTC()
	fed := newTestFedBridge(t, nil, nil, FederationOptions{
		SelfNumber: syntheticPeerNumber(baseIdx),
		LocalCapacityFn: func() HostCapacity {
			return HostCapacity{
				MaxLocalWorkers: 1,
				FreeSlots:       1,
				CPUCores:        8,
				CPUIdlePct:      90,
				MemTotalBytes:   32 << 30,
				MemAvailBytes:   24 << 30,
				DiskFreeBytes:   100 << 30,
			}
		},
	})
	peers := make([]string, 0, peerCount)
	for i := 0; i < peerCount; i++ {
		p := syntheticPeerNumber(baseIdx + 1 + i)
		seedAutoRoutingCircuit(fed, p, fmt.Sprintf("call-cspread-%d-%d", baseIdx, i), HostCapacity{
			HostLabel:            fmt.Sprintf("peer-%d", i),
			MaxLocalWorkers:      maxWorkers,
			FreeSlots:            maxWorkers,
			CPUCores:             64,
			CPUIdlePct:           98,
			MemTotalBytes:        118 << 30,
			MemAvailBytes:        107 << 30,
			DiskFreeBytes:        300 << 30,
			RoleHint:             "worker",
			HostKinds:            []string{"claude"},
			SupportsGitRefRemote: true,
			GoCacheWarm:          true,
			DualLaneReady:        true,
			FamilyQuotaPct:       map[string]int{"google": 95},
			BucketQuotaPct:       map[string]int{"gemini-flash-next": 95},
			RTTMs:                40 + int64(i*4),
			AcceptsSelf:          true,
			UpdatedAt:            now,
		})
		peers = append(peers, p)
	}
	return fed, peers, now
}

// TestSelectHostForProfile_SpreadBatchConcurrentAtomicity guards against the TOCTOU
// where concurrent batch/pool spawns read the same peerDirectorySnapshot before any
// goroutine reserves a virtual slot, piling the whole burst onto one peer.
func TestSelectHostForProfile_SpreadBatchConcurrentAtomicity(t *testing.T) {
	fed, peers, now := seedUniformSpreadBridge(t, 220, 4, 64)

	const total = 100
	start := make(chan struct{})
	results := make([]string, total)
	errs := make([]string, total)
	var wg sync.WaitGroup
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			res := fed.SelectHostForProfile(TaskProfile{
				SwarmID:          "swm-concurrent-spread",
				TaskKind:         TaskKindLLMWorker,
				PlacementPolicy:  PlacementPolicyMeshOnly,
				PreferredRole:    "worker",
				RequiredHostKind: "claude",
				ModelFamily:      "google",
				ModelBucket:      "gemini-flash-next",
				SpreadBatch:      true,
				ReserveSlotKey:   fmt.Sprintf("swm-concurrent-spread:w-%d", idx),
				Now:              now,
			})
			if res.Winner == nil || res.Winner.IsLocal {
				errs[idx] = fmt.Sprintf("idx=%d winner=%+v fail=%q", idx, res.Winner, res.FailClosedError)
				return
			}
			results[idx] = res.Winner.PeerID
		}(i)
	}
	close(start)
	wg.Wait()

	picked := make(map[string]int, len(peers))
	for _, e := range errs {
		if e != "" {
			t.Fatal(e)
		}
	}
	for _, p := range results {
		picked[p]++
	}
	if len(picked) != len(peers) {
		t.Fatalf("expected all %d peers selected, got %v", len(peers), picked)
	}
	for _, p := range peers {
		if got := picked[p]; got < 20 || got > 30 {
			t.Fatalf("peer %.16s got %d/100 concurrent spawns, want 20..30 (all=%v)", p, got, picked)
		}
	}
}

// TestSelectHostForProfile_SpreadBatchScalesPast33Slots verifies that the per-slot
// spread penalty stays linear across a 64-slot host instead of flattening at 600 points
// (33 slots) and piling slots 34..47 onto the highest-base-score peer.
func TestSelectHostForProfile_SpreadBatchScalesPast33Slots(t *testing.T) {
	fed, peers, now := seedUniformSpreadBridge(t, 230, 4, 64)

	const total = 192
	picked := make(map[string]int, len(peers))
	for i := 0; i < total; i++ {
		res := fed.SelectHostForProfile(TaskProfile{
			SwarmID:         "swm-large-spread",
			TaskKind:        TaskKindLLMWorker,
			PlacementPolicy: PlacementPolicyMeshOnly,
			PreferredRole:   "worker",
			SpreadBatch:     true,
			ReserveSlotKey:  fmt.Sprintf("swm-large-spread:w-%d", i),
			Now:             now,
		})
		if res.Winner == nil || res.Winner.IsLocal {
			t.Fatalf("iter %d: expected remote winner, got %+v", i, res)
		}
		picked[res.Winner.PeerID]++
	}
	for _, p := range peers {
		if got := picked[p]; got < 44 || got > 52 {
			t.Fatalf("peer %.16s got %d/%d spawns, want 44..52 (all=%v)", p, got, total, picked)
		}
	}
}

// TestSelectHostForProfile_SpreadBatchSurvivesMidBurstHeartbeat guards LB5: a capacity
// heartbeat arriving milliseconds after the first wave of a burst (before dispatched
// tasks register on the peer) must not retire virtual slot reservations and pull the
// tail of the burst onto one host. Once a heartbeat arrives past VirtualSlotMinHold,
// reservations retire normally.
func TestSelectHostForProfile_SpreadBatchSurvivesMidBurstHeartbeat(t *testing.T) {
	fed, peers, t0 := seedUniformSpreadBridge(t, 240, 4, 64)
	picked := make(map[string]int, len(peers))
	pick := func(idx int, now time.Time) string {
		t.Helper()
		res := fed.SelectHostForProfile(TaskProfile{
			SwarmID:         "swm-hb-burst",
			TaskKind:        TaskKindLLMWorker,
			PlacementPolicy: PlacementPolicyMeshOnly,
			PreferredRole:   "worker",
			SpreadBatch:     true,
			ReserveSlotKey:  fmt.Sprintf("swm-hb-burst:w-%d", idx),
			Now:             now,
		})
		if res.Winner == nil || res.Winner.IsLocal {
			t.Fatalf("iter %d: expected remote winner, got %+v", idx, res)
		}
		picked[res.Winner.PeerID]++
		return res.Winner.PeerID
	}

	for i := 0; i < 80; i++ {
		pick(i, t0)
	}
	// Simulate peer[0] sending a heartbeat 200ms later, still showing 64 free slots.
	fed.mu.Lock()
	fed.circuits[peers[0]].capacity.UpdatedAt = t0.Add(200 * time.Millisecond)
	fed.mu.Unlock()

	t1 := t0.Add(1500 * time.Millisecond)
	for i := 80; i < 100; i++ {
		pick(i, t1)
	}
	for _, p := range peers {
		if got := picked[p]; got < 22 || got > 28 {
			t.Fatalf("peer %.16s got %d/100 spawns after mid-burst heartbeat, want 22..28 (all=%v)", p, got, picked)
		}
	}

	// Past VirtualSlotMinHold, a fresher heartbeat retires the earlier reservations.
	tLate := t1.Add(VirtualSlotMinHold + time.Second)
	fed.mu.Lock()
	fed.circuits[peers[0]].capacity.UpdatedAt = tLate
	fed.mu.Unlock()
	if got := pick(100, tLate); got != peers[0] {
		t.Fatalf("expected peer[0] %.16s after min-hold heartbeat retirement, got %.16s", peers[0], got)
	}
}

// TestSelectHostForProfile_SpreadBatchOversubscribesEvenly guards SAT1/SAT2: once a
// batch/pool spawn fills all FreeSlots across eligible remote peers (e.g. 420 members on
// 4x64=256 slots), remaining spawns queue evenly across otherwise-healthy full peers
// instead of failing closed or piling onto one peer, while solo and Mode B spawns still
// respect FreeSlots >= 1 and host-kind/safety filters remain fail-closed.
func TestSelectHostForProfile_SpreadBatchOversubscribesEvenly(t *testing.T) {
	fed, peers, now := seedUniformSpreadBridge(t, 250, 4, 64)
	// Add a 5th idle peer advertising a different host kind; it must never be picked.
	wrongPeer := syntheticPeerNumber(255)
	seedAutoRoutingCircuit(fed, wrongPeer, "call-cspread-wrong", HostCapacity{
		HostLabel: "wrong-kind", MaxLocalWorkers: 64, FreeSlots: 64, CPUCores: 64, CPUIdlePct: 99,
		MemTotalBytes: 118 << 30, MemAvailBytes: 107 << 30, DiskFreeBytes: 300 << 30,
		RoleHint: "worker", HostKinds: []string{"cursor"}, SupportsGitRefRemote: true,
		FamilyQuotaPct: map[string]int{"google": 95}, BucketQuotaPct: map[string]int{"gemini-flash-next": 95},
		AcceptsSelf: true, UpdatedAt: now,
	})

	const total = 420
	picked := make(map[string]int, len(peers))
	for i := 0; i < total; i++ {
		res := fed.SelectHostForProfile(TaskProfile{
			SwarmID:          "swm-sat-420",
			TaskKind:         TaskKindLLMWorker,
			PlacementPolicy:  PlacementPolicyMeshOnly,
			PreferredRole:    "worker",
			RequiredHostKind: "claude",
			ModelFamily:      "google",
			ModelBucket:      "gemini-flash-next",
			SpreadBatch:      true,
			ReserveSlotKey:   fmt.Sprintf("swm-sat-420:m-%d", i),
			Now:              now,
		})
		if res.Winner == nil || res.Winner.IsLocal {
			t.Fatalf("iter %d: expected remote winner, got %+v", i, res)
		}
		if res.Winner.PeerID == wrongPeer {
			t.Fatalf("iter %d: picked peer with mismatched host kind", i)
		}
		picked[res.Winner.PeerID]++
	}
	for _, p := range peers {
		if got := picked[p]; got < 100 || got > 110 {
			t.Fatalf("peer %.16s got %d/%d oversubscribed spawns, want 100..110 (all=%v)", p, got, total, picked)
		}
	}

	// Non-batch spawn still fails closed when all matching peers have FreeSlots == 0.
	solo := fed.SelectHostForProfile(TaskProfile{
		SwarmID:          "swm-sat-420",
		TaskKind:         TaskKindLLMWorker,
		PlacementPolicy:  PlacementPolicyMeshOnly,
		RequiredHostKind: "claude",
		Now:              now,
	})
	if solo.Winner != nil || solo.FailClosedError == "" {
		t.Fatalf("expected solo spawn to fail closed when fleet is full, got %+v", solo)
	}

	// Zero-token Mode B batch spawn also still fails closed when fleet is full.
	modeB := fed.SelectHostForProfile(TaskProfile{
		SwarmID:          "swm-sat-420",
		TaskKind:         TaskKindBuildTest,
		PlacementPolicy:  PlacementPolicyMeshOnly,
		RequiredHostKind: "claude",
		SpreadBatch:      true,
		ReserveSlotKey:   "swm-sat-420:b-0",
		Now:              now,
	})
	if modeB.Winner != nil || modeB.FailClosedError == "" {
		t.Fatalf("expected Mode B batch spawn to fail closed when fleet is full, got %+v", modeB)
	}
}
