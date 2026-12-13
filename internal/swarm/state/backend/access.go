package backend

import (
	"database/sql"
	"path/filepath"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

// PoolID is an opaque process-local identity. It only permits deduplicating cache accounting
// for leases sharing a physical SQL pool; it does not expose the pool's mutable state.
type PoolID struct{ handle *swarmDBHandle }

func (l *SwarmDBLease) PoolID() PoolID {
	if l == nil {
		return PoolID{}
	}
	return PoolID{l.handle}
}
func (id PoolID) IsZero() bool { return id.handle == nil }
func (l *SwarmDBLease) DefaultPageCacheBytes() int64 {
	if l == nil || l.handle == nil {
		return 0
	}
	h := l.handle
	conns := h.openConnsCount()
	h.cacheMu.Lock()
	_, pages := h.ensureCachePagesLocked()
	size := h.pageSizeBytes
	h.cacheMu.Unlock()
	return sqliteCachePagesToBytes(pages, size) * int64(conns)
}
func (b *SQLStoreBackend) StateDBPath(swarmID string) string {
	if b == nil {
		return ""
	}
	if b.sharedDB == nil && b.baseDir != "" && swarmID != "" {
		return filepath.Join(b.baseDir, swarmID, "nexum.db")
	}
	if b.sharedDB != nil && b.dsn != "" {
		return sqlitePathFromDSN(b.dsn)
	}
	return ""
}
func (l *SwarmDBLease) StateDBPath(swarmID string) string {
	if l == nil {
		return ""
	}
	return l.backend.StateDBPath(swarmID)
}
func (b *SQLStoreBackend) HasSharedDB() bool { return b != nil && b.sharedDB != nil }
func (b *SQLStoreBackend) SupportsStateProjection() bool {
	return b != nil && (b.driver == "" || b.driver == "sqlite" || b.driver == "sqlite3")
}

// DBProvider supplies a ref-counted lease to a concrete state adapter.
type DBProvider interface {
	AcquireSwarmDB(string, int) (*SwarmDBLease, error)
}

func ResolveConcreteBackend(b StoreBackend, dir, id string) (string, *SQLStoreBackend, *LocalEncryptedBackend, error) {
	return resolveConcreteBackend(b, dir, id)
}
func ResolveSwarmBackendMode(dir, mode string) (string, error) {
	return resolveSwarmBackendMode(dir, mode)
}
func RequireSwarmBackendMode(dir, mode, op string) error {
	return requireSwarmBackendMode(dir, mode, op)
}
func ReadDBOwnerMarker(dir string) (string, error) { return readDBOwnerMarker(dir) }
func BindSwarmDBOwner(b StoreBackend, dir, child, parent, root string) error {
	return bindBackendSwarmDBOwner(b, dir, child, parent, root)
}
func CloseSwarmDB(b StoreBackend, id string) error           { return closeBackendSwarmDB(b, id) }
func CloseStoresLease(s *NexumStores, l *SwarmDBLease) error { return closeStoresLease(s, l) }
func OpenStoresAtDepth(b StoreBackend, id string, d int) (*NexumStores, error) {
	return openSwarmStoresAtDepth(b, id, d)
}
func OpenStoresWithLeaseAtDepth(b StoreBackend, id string, d int) (*NexumStores, *SwarmDBLease, error) {
	return openSwarmStoresWithLeaseAtDepth(b, id, d)
}
func OpenStoresWithOptionsAtDepth(b StoreBackend, id string, d int, o ShardedGoalStoreOptions) (*NexumStores, *SwarmDBLease, error) {
	return openSwarmStoresWithOptionsAtDepth(b, id, d, o)
}
func ApplyNexumCacheBudget(s *NexumStores, n int64)      { applyNexumCacheBudget(s, n) }
func NexumCacheBudgetBytesFromEnv() int64                { return nexumCacheBudgetBytesFromEnv() }
func NexumTotalCacheBudgetBytesFromEnv() int64           { return nexumTotalCacheBudgetBytesFromEnv() }
func ComputeDynamicCacheFloor(n int64, active int) int64 { return computeDynamicCacheFloor(n, active) }
func AddStoreStats(a, b nex.StoreStats) nex.StoreStats   { return addStoreStats(a, b) }
func SQLiteReadURI(p string, d int) (string, error)      { return sqliteReadURI(p, d) }
func SQLiteColdReadURI(p string) (string, error)         { return sqliteColdReadURI(p) }
func SQLiteWriteURI(p string, d int) (string, error)     { return sqliteWriteURI(p, d) }
func ShrinkSQLiteMemory(db *sql.DB)                      { shrinkSQLiteMemory(db) }
func ConnIdleForDepth(depth int) time.Duration           { return connIdleForDepth(depth) }
func ResolveShardedGoalStoreEnabled(o ShardedGoalStoreOptions) (bool, error) {
	return resolveShardedGoalStoreEnabled(o)
}
func ResolveShardedGoalStoreConfig(c nex.ShardedGoalStoreConfig) (nex.ShardedGoalStoreConfig, error) {
	return resolveShardedGoalStoreConfig(c)
}
func ResolveShardedGoalOpts(o ShardedGoalStoreOptions) (bool, nex.ShardedGoalStoreConfig, error) {
	return resolveShardedGoalOpts(o)
}
func NewAutoDetectStoreBackend(base, mode string, l *LocalEncryptedBackend, s *SQLStoreBackend, key []byte, driver string) *AutoDetectStoreBackend {
	return newAutoDetectStoreBackend(base, mode, l, s, key, driver)
}

var _ DBProvider = (*SQLStoreBackend)(nil)
