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
			HostKinds:            []string{"jetski"},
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
				RequiredHostKind: "jetski",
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
