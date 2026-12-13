package backend

import (
	"bytes"
	"testing"

	_ "modernc.org/sqlite"
)

func TestBugs19_DBOwnersCleanupResidencyIdleCloseAndPageCountTTL(t *testing.T) {
	dir := t.TempDir()
	sb, err := NewSQLiteFileBackend(dir, "sqlite", "", bytes.Repeat([]byte{0x44}, 32))
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}

	rootLease, err := sb.AcquireSwarmDB("swm-root-bugs19", 0)
	if err != nil {
		t.Fatalf("AcquireSwarmDB(root): %v", err)
	}
	if err := sb.BindSwarmDBOwner("swm-c1", "swm-root-bugs19"); err != nil {
		t.Fatal(err)
	}
	if err := sb.BindSwarmDBOwner("swm-c2", "swm-root-bugs19"); err != nil {
		t.Fatal(err)
	}

	// While rootLease is held, CloseIdleSwarmDB must NOT drop the active pool.
	if err := sb.CloseIdleSwarmDB("swm-c1"); err != nil {
		t.Fatalf("CloseIdleSwarmDB(c1): %v", err)
	}
	if got := sb.OpenHandleCount(); got != 1 {
		t.Fatalf("OpenHandleCount = %d, want 1 while root lease is borrowed", got)
	}

	// Closing child-1 removes its dbOwners mapping while retaining root and child-2.
	if err := sb.CloseSwarmDB("swm-c1"); err != nil {
		t.Fatal(err)
	}
	sb.mu.Lock()
	_, c1Present := sb.dbOwners["swm-c1"]
	_, c2Present := sb.dbOwners["swm-c2"]
	sb.mu.Unlock()
	if c1Present || !c2Present {
		t.Fatalf("expected c1 removed and c2 retained, got c1=%v c2=%v", c1Present, c2Present)
	}

	// Verify empty page_count TTL probe caches lastPageProbeNano even when pageCount==0.
	h := rootLease.handle
	if h == nil {
		t.Fatal("expected non-nil handle on rootLease")
	}
	_, _, _ = h.pageCacheStatsWithMode(true)
	h.cacheMu.Lock()
	probe1 := h.lastPageProbeNano
	h.lastPageCount = 0
	h.cacheMu.Unlock()
	if probe1 == 0 {
		t.Fatal("expected non-zero lastPageProbeNano")
	}
	_, _, _ = h.pageCacheStatsWithMode(true)
	h.cacheMu.Lock()
	probe2 := h.lastPageProbeNano
	h.cacheMu.Unlock()
	if probe2 != probe1 {
		t.Fatalf("expected cached pageCount=0 probe within TTL: %d vs %d", probe1, probe2)
	}

	// Release root lease and close idle pool via CloseIdleSwarmDB -> OpenHandleCount drops to 0.
	if err := rootLease.Release(); err != nil {
		t.Fatal(err)
	}
	if err := sb.CloseIdleSwarmDB("swm-root-bugs19"); err != nil {
		t.Fatalf("CloseIdleSwarmDB(root): %v", err)
	}
	if got := sb.OpenHandleCount(); got != 0 {
		t.Fatalf("OpenHandleCount after idle close = %d, want 0", got)
	}

	// Close remaining child and root owner mappings.
	if err := sb.CloseSwarmDB("swm-root-bugs19"); err != nil {
		t.Fatal(err)
	}
	sb.mu.Lock()
	rem := len(sb.dbOwners)
	sb.mu.Unlock()
	if rem != 0 {
		t.Fatalf("expected dbOwners empty after owner close, got %d", rem)
	}
	if err := sb.Close(); err != nil {
		t.Fatal(err)
	}
}
