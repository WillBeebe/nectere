package backend

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
	_ "modernc.org/sqlite"
)

func TestSQLiteConstantsAndIdleTTL(t *testing.T) {
	if SQLiteRootReadMaxOpenConns != 4 {
		t.Fatalf("SQLiteRootReadMaxOpenConns = %d, want 4", SQLiteRootReadMaxOpenConns)
	}
	if SQLiteRootCachePages != -512 {
		t.Fatalf("SQLiteRootCachePages = %d, want -512", SQLiteRootCachePages)
	}
	if SQLiteChildCachePages != -256 {
		t.Fatalf("SQLiteChildCachePages = %d, want -256", SQLiteChildCachePages)
	}
	if SQLiteColdCachePages != -256 {
		t.Fatalf("SQLiteColdCachePages = %d, want -256", SQLiteColdCachePages)
	}
	if got := ConnIdleForDepth(0); got != 30*time.Second {
		t.Fatalf("ConnIdleForDepth(0) = %v, want 30s", got)
	}
	if SQLStateSchemaUserVersion != 2 {
		t.Fatalf("SQLStateSchemaUserVersion = %d, want 2", SQLStateSchemaUserVersion)
	}
}

func TestBug19_DBOwnersCleanupAndEmptyPageCountTTL(t *testing.T) {
	dir := t.TempDir()
	sb, err := NewSQLiteFileBackend(dir, "sqlite", "", bytes.Repeat([]byte{0x42}, 32))
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}

	lease, err := sb.AcquireSwarmDB("swm-root-b19", 0)
	if err != nil {
		t.Fatalf("AcquireSwarmDB: %v", err)
	}
	if err := sb.BindSwarmDBOwner("swm-child-1", "swm-root-b19"); err != nil {
		t.Fatal(err)
	}
	if err := sb.BindSwarmDBOwner("swm-child-2", "swm-root-b19"); err != nil {
		t.Fatal(err)
	}

	// Empty-page TTL probe check: even when pageCount==0, lastPageProbeNano must be set.
	h := lease.handle
	if h == nil {
		t.Fatalf("expected non-nil swarmDBHandle")
	}
	_, _, _ = h.pageCacheStatsWithMode(true)
	h.cacheMu.Lock()
	firstProbe := h.lastPageProbeNano
	h.lastPageCount = 0
	h.cacheMu.Unlock()
	if firstProbe == 0 {
		t.Fatalf("expected lastPageProbeNano > 0 after probe")
	}
	_, _, _ = h.pageCacheStatsWithMode(true)
	h.cacheMu.Lock()
	secondProbe := h.lastPageProbeNano
	h.cacheMu.Unlock()
	if secondProbe != firstProbe {
		t.Fatalf("expected cached empty page_count probe within TTL: first=%d second=%d", firstProbe, secondProbe)
	}

	child2Lease, err := sb.AcquireSwarmDB("swm-child-2", 1)
	if err != nil {
		t.Fatalf("AcquireSwarmDB(child-2): %v", err)
	}

	if err := sb.CloseSwarmDB("swm-child-1"); err != nil {
		t.Fatal(err)
	}
	sb.mu.Lock()
	_, child1StillPresent := sb.dbOwners["swm-child-1"]
	_, child2Present := sb.dbOwners["swm-child-2"]
	sb.mu.Unlock()
	if child1StillPresent || !child2Present {
		t.Fatalf("expected child-1 removed and child-2 retained, got child1=%v child2=%v", child1StillPresent, child2Present)
	}

	if err := child2Lease.Release(); err != nil {
		t.Fatal(err)
	}
	if err := lease.Release(); err != nil {
		t.Fatal(err)
	}
	if err := sb.CloseSwarmDB("swm-root-b19"); err != nil {
		t.Fatal(err)
	}
	sb.mu.Lock()
	remaining := len(sb.dbOwners)
	sb.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected all dbOwners cleared after owner close, got %d", remaining)
	}
	if err := sb.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSQLiteUserVersionFastPath(t *testing.T) {
	dir := t.TempDir()
	sb, err := NewSQLiteFileBackend(dir, "sqlite", "", bytes.Repeat([]byte{0x24}, 32))
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}
	defer func() { _ = sb.Close() }()

	lease, err := sb.AcquireSwarmDB("swm-uv", 0)
	if err != nil {
		t.Fatalf("AcquireSwarmDB: %v", err)
	}
	ctx := context.Background()
	if err := lease.EnsureStateSchema(ctx); err != nil {
		t.Fatalf("EnsureStateSchema: %v", err)
	}
	var ver int
	if err := lease.ReadDB().QueryRowContext(ctx, `PRAGMA user_version;`).Scan(&ver); err != nil {
		t.Fatalf("PRAGMA user_version: %v", err)
	}
	if ver < SQLStateSchemaUserVersion {
		t.Fatalf("PRAGMA user_version = %d, want >= %d", ver, SQLStateSchemaUserVersion)
	}
	// Fresh schema cache should populate via PRAGMA user_version probe on cold read.
	if err := lease.Release(); err != nil {
		t.Fatal(err)
	}
	if err := sb.CloseSwarmDB("swm-uv"); err != nil {
		t.Fatal(err)
	}
	lease2, err := sb.AcquireSwarmDB("swm-uv", 0)
	if err != nil {
		t.Fatalf("re-AcquireSwarmDB: %v", err)
	}
	defer func() { _ = lease2.Release() }()
	exists, err := CachedTableExists(ctx, lease2, lease2.ReadDB(), nil, "board_entries")
	if err != nil || !exists {
		t.Fatalf("CachedTableExists(board_entries): exists=%v err=%v", exists, err)
	}
	if err := InitStateSchemaForDialect(ctx, lease2.WriteDB(), nex.SQLDialectSQLite); err != nil {
		t.Fatalf("InitStateSchemaForDialect fast path: %v", err)
	}
}
