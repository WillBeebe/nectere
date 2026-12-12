package backend

import (
	"fmt"
	"github.com/WillBeebe/nexum/v3/nex"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRebalanceNexumCaches_HysteresisAndDynamicFloor(t *testing.T) {
	// 1. Dynamic floor formula at 10, 500, and 4000 active swarms.
	if got := computeDynamicCacheFloor(1536<<20, 10); got != 4<<20 {
		t.Fatalf("floor(1536MiB, 10) = %d, want 4MiB (%d)", got, 4<<20)
	}
	floor500 := computeDynamicCacheFloor(1536<<20, 500)
	if floor500 < 512<<10 || floor500 > 4<<20 || floor500*500 > 1536<<20 {
		t.Fatalf("unexpected floor(1536MiB, 500) = %d (500*floor=%d)", floor500, floor500*500)
	}
	if got := computeDynamicCacheFloor(1536<<20, 4000); got != 512<<10 {
		t.Fatalf("floor(1536MiB, 4000) = %d, want 512KiB (%d)", got, 512<<10)
	}

	// 2. End-to-end LRA trim + actual post-eviction delta accounting + 80%/60s hysteresis restoration.
	backend := NewLocalEncryptedBackend(t.TempDir(), make([]byte, 32))
	mgr := NewRegistry(backend, RegistryOptions{})
	defer mgr.Close()

	now := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	mgr.cacheClockNow = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advanceClock := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	// Configure a controlled per-swarm cap (40 MiB) so we can trigger real evictions with modest test data.
	const perSwarmCap = int64(40 << 20)
	mgr.nexumCacheBytesPerSwarm.Store(perSwarmCap)

	mkSwarmWithCache := func(label string, depth int, actTime time.Time, goalCount int) *Residency {
		activity := new(atomic.Int64)
		activity.Store(actTime.UnixNano())
		live, err := mgr.Register(ResidencyDescriptor{SwarmID: label, Depth: depth}, false, activity)
		if err != nil {
			t.Fatal(err)
		}
		stores, _, rel, err := live.Acquire()
		if err != nil {
			t.Fatal(err)
		}
		defer rel()
		id, _ := nex.NewIdentity()
		pub, _ := id.Public()
		// Populate Goals + Protocols so cache grows substantially (~600 KiB+ per swarm).
		for i := 0; i < goalCount; i++ {
			gid, gErr := stores.Goals.Create(nex.GoalSpec{
				Nonce:                fmt.Sprintf("%s-g-%d", label, i),
				Purpose:              strings.Repeat("payload-", 30),
				ConstraintsHash:      nex.Hash("c"),
				CompletionPolicyHash: nex.Hash("p"),
				Planners:             []nex.Public{pub},
			})
			if gErr != nil {
				t.Fatalf("Goals.Create: %v", gErr)
			}
			_, _ = stores.Goals.View(gid)
		}
		return live
	}

	// sOldDeep & sOldRoot share the same oldest timestamp; tie-break MUST trim deeper Depth first!
	tOld := now.Add(-10 * time.Minute)
	tNew := now
	sOldDeep := mkSwarmWithCache("old-deep", 2, tOld, 140)
	sOldRoot := mkSwarmWithCache("old-root", 0, tOld, 140)
	sRecent := mkSwarmWithCache("recent", 0, tNew, 140)

	readBytesAndCap := func(l *Residency) (int64, int64) {
		st, _, rel, ok := l.TryAcquire()
		if !ok {
			t.Fatalf("expected %s resident", l.swarmID)
		}
		defer rel()
		b := st.Stats(l.swarmID).Total.CacheBytes
		l.storesMu.Lock()
		c := l.storesCapBytes
		l.storesMu.Unlock()
		return b, c
	}

	b1, _ := readBytesAndCap(sOldDeep)
	b2, _ := readBytesAndCap(sOldRoot)
	b3, _ := readBytesAndCap(sRecent)
	totalBefore := b1 + b2 + b3
	if b1 <= 0 || b2 <= 0 || b3 <= 0 {
		t.Fatalf("expected non-zero cache bytes, got %d, %d, %d", b1, b2, b3)
	}

	// Set totalCap slightly below totalBefore (e.g. b2+b3 + 10% of b1) so ONLY the LRA deepest swarm needs trimming!
	// Also use a small floor by ensuring totalCap triggers real eviction on sOldDeep.
	// Note: Goals gets 5% of swarm cap, so floorBytes=512KiB gives Goals 25.6 KiB (well below b1!).
	mgr.nexumTotalCacheCapBytes.Store(b2 + b3 + (b1 / 4))
	mgr.Rebalance()

	b1After, cap1After := readBytesAndCap(sOldDeep)
	_, cap2After := readBytesAndCap(sOldRoot)
	_, cap3After := readBytesAndCap(sRecent)

	if cap1After >= perSwarmCap {
		t.Fatalf("expected LRA deepest swarm sOldDeep trimmed below %d, got cap=%d", perSwarmCap, cap1After)
	}
	if b1After >= b1 {
		t.Fatalf("expected sOldDeep actual CacheBytes to drop after trim (%d -> %d)", b1, b1After)
	}
	if cap3After != perSwarmCap {
		t.Fatalf("expected most-recent swarm sRecent untouched (cap=%d want=%d); sOldRoot cap=%d", cap3After, perSwarmCap, cap2After)
	}
	sumAfterTrim := b1After + b2 + b3
	if sumAfterTrim >= totalBefore {
		t.Fatalf("expected total cache bytes reduced (%d -> %d)", totalBefore, sumAfterTrim)
	}

	// Hysteresis Check A: sum > 80% of totalCap (85%) EVEN after 120s -> MUST NOT expand!
	mgr.nexumTotalCacheCapBytes.Store((sumAfterTrim * 100) / 85)
	advanceClock(120 * time.Second)
	mgr.Rebalance()
	_, capAt85Pct := readBytesAndCap(sOldDeep)
	if capAt85Pct != cap1After {
		t.Fatalf("expected NO expansion at 85%% usage (>80%% hysteresis threshold), cap changed %d -> %d", cap1After, capAt85Pct)
	}

	// Hysteresis Check B: sum <= 80% of totalCap, but cooldown < 60s (reset lastCacheTrimAt to now-30s) -> MUST NOT expand!
	mgr.rebalanceMu.Lock()
	mgr.lastCacheTrimAt = now.Add(-30 * time.Second)
	mgr.rebalanceMu.Unlock()
	// Give headroom smaller than total deficit so proportional expansion is distinguishable from snapping!
	mgr.nexumTotalCacheCapBytes.Store(sumAfterTrim + (10 << 20))
	mgr.Rebalance()
	_, capAt30s := readBytesAndCap(sOldDeep)
	if capAt30s != cap1After {
		t.Fatalf("expected NO expansion at 30s (<60s cooldown), cap changed %d -> %d", cap1After, capAt30s)
	}

	// Hysteresis Check C: sum <= 80% AND >= 60s elapsed -> expands PROPORTIONALLY (not straight to 40 MiB)!
	advanceClock(35 * time.Second) // now 65s since last trim
	mgr.Rebalance()
	_, capExpanded := readBytesAndCap(sOldDeep)
	if capExpanded <= cap1After || capExpanded >= perSwarmCap {
		t.Fatalf("expected proportional expansion (%d < cap < %d), got %d", cap1After, perSwarmCap, capExpanded)
	}
}
