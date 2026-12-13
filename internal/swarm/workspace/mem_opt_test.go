package workspace

import (
	"fmt"
	"reflect"
	"testing"
	"time"
)

func TestWorkspaceBoundsClearOrShrinkAndMemberActivityReap(t *testing.T) {
	t.Parallel()
	if maxRecentTouchesPerRoom != 512 || workspaceLogMaxEvents != 1000 || workspaceLogCompactKeep != 500 || workspaceLogMaxBytes != 1<<20 {
		t.Fatalf("unexpected workspace bus bounds: touches=%d logMax=%d keep=%d bytes=%d",
			maxRecentTouchesPerRoom, workspaceLogMaxEvents, workspaceLogCompactKeep, workspaceLogMaxBytes)
	}

	small := make(map[string]int, 16)
	for i := range 32 {
		small[fmt.Sprintf("s-%d", i)] = i
	}
	smallPtr := reflect.ValueOf(small).Pointer()
	if after := clearOrShrinkMap(small); len(after) != 0 || reflect.ValueOf(after).Pointer() != smallPtr {
		t.Fatal("expected small map (<=256) cleared in-place")
	}

	large := make(map[string]int, 512)
	for i := range 300 {
		large[fmt.Sprintf("l-%d", i)] = i
	}
	largePtr := reflect.ValueOf(large).Pointer()
	if after := clearOrShrinkMap(large); len(after) != 0 || reflect.ValueOf(after).Pointer() == largePtr {
		t.Fatal("expected oversized map (>256) reallocated")
	}

	idx := NewPathIndex()
	idx.mu.Lock()
	idx.snapCache = make(map[string][]ActivePathLease, 512)
	for i := range 300 {
		idx.snapCache[fmt.Sprintf("ws-%d", i)] = nil
	}
	oldSnapPtr := reflect.ValueOf(idx.snapCache).Pointer()
	idx.bumpEpochLocked()
	newSnapPtr := reflect.ValueOf(idx.snapCache).Pointer()
	idx.mu.Unlock()
	if newSnapPtr == oldSnapPtr {
		t.Fatal("expected PathIndex.bumpEpochLocked to reallocate oversized snapCache (>256)")
	}

	// Verify stale memberActivity entries are pruned by reapExpiredWithWindow and Coordinator helpers work.
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	c := NewCoordinator(t.TempDir(), func() time.Time { return now }, nil, nil, nil, nil, nil, nil, nil)
	defer c.Close()

	oldTS := now.Add(-workspaceSeenMaxAge - time.Minute)
	c.TouchMemberActivity("swm-old", "w-old", "conv-old", oldTS)
	c.TouchMemberActivity("swm-new", "w-new", "conv-new", now)
	if got := c.LoadMemberActivityNano("conv:conv-new"); got != now.UnixNano() {
		t.Fatalf("LoadMemberActivityNano(conv-new) = %d, want %d", got, now.UnixNano())
	}

	c.wsBus.reapExpiredWithWindow(now, defaultPeerWakeWindow)

	if got := c.LoadMemberActivityNano("conv:conv-old"); got != 0 {
		t.Fatalf("expected stale conv-old memberActivity pruned, got %d", got)
	}
	if got := c.LoadMemberActivityNano("mem:swm-old|w-old"); got != 0 {
		t.Fatalf("expected stale swm-old memberActivity pruned, got %d", got)
	}
	if got := c.LoadMemberActivityNano("conv:conv-new"); got != now.UnixNano() {
		t.Fatalf("expected fresh conv-new memberActivity retained, got %d", got)
	}

	c.DeleteMemberActivityKey("conv:conv-new")
	if got := c.LoadMemberActivityNano("conv:conv-new"); got != 0 {
		t.Fatalf("expected deleted conv-new key absent, got %d", got)
	}
}
