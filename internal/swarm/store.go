// Package swarm implements Nectere's live Two-Plane Nexum Swarm engine.
package swarm

import (
	"database/sql"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	EnvStoreBackend           = backend.EnvStoreBackend
	EnvSQLDriver              = backend.EnvSQLDriver
	EnvSQLDSN                 = backend.EnvSQLDSN
	EnvPostgresDSN            = backend.EnvPostgresDSN
	EnvPostgresDriver         = backend.EnvPostgresDriver
	EnvPostgresReadDSN        = backend.EnvPostgresReadDSN
	DefaultPostgresDriver     = backend.DefaultPostgresDriver
	EnvNexumCacheMB           = backend.EnvNexumCacheMB
	DefaultNexumCacheMB       = backend.DefaultNexumCacheMB
	EnvNexumTotalCacheMB      = backend.EnvNexumTotalCacheMB
	DefaultNexumTotalCacheMB  = backend.DefaultNexumTotalCacheMB
	StoreBackendLocal         = backend.StoreBackendLocal
	StoreBackendSQLite        = backend.StoreBackendSQLite
	StoreBackendPostgres      = backend.StoreBackendPostgres
	EnvSQLiteLayout           = backend.EnvSQLiteLayout
	SQLiteLayoutPerSwarm      = backend.SQLiteLayoutPerSwarm
	SQLiteLayoutPerTree       = backend.SQLiteLayoutPerTree
	cacheRebalanceGrowthBytes = int64(8 << 20)
	cacheRebalanceMinFloor    = int64(512 << 10)
	cacheRebalanceMaxFloor    = int64(4 << 20)
	cacheRebalanceCooldown    = 60 * time.Second
	sqliteMinCachePages       = -256
)

const dbOwnerMarkerFile = ".db_owner"

var ErrSwarmBackendSplitBrain = backend.ErrSwarmBackendSplitBrain
var SQLiteWALPragmas = backend.SQLiteWALPragmas

type NexumStores = backend.NexumStores
type SwarmDBLease = backend.SwarmDBLease
type StoreBackend = backend.StoreBackend
type DepthAwareStoreBackend = backend.DepthAwareStoreBackend
type ShardedGoalStoreBackend = backend.ShardedGoalStoreBackend
type SQLStoreBackend = backend.SQLStoreBackend
type LocalEncryptedBackend = backend.LocalEncryptedBackend
type autoDetectStoreBackend = backend.AutoDetectStoreBackend

func SQLiteLayoutFromEnv() string { return backend.SQLiteLayoutFromEnv() }
func DefaultStoreBackendFromEnv(dir string, key []byte) (StoreBackend, error) {
	return backend.DefaultStoreBackendFromEnv(dir, key)
}
func NewLocalEncryptedBackend(dir string, key []byte) *LocalEncryptedBackend {
	return backend.NewLocalEncryptedBackend(dir, key)
}
func NewSQLStoreBackend(db *sql.DB, d nex.SQLDialect, key []byte) (*SQLStoreBackend, error) {
	return backend.NewSQLStoreBackend(db, d, key)
}
func NewSQLStoreBackendWithReadDB(db, readDB *sql.DB, d nex.SQLDialect, key []byte) (*SQLStoreBackend, error) {
	return backend.NewSQLStoreBackendWithReadDB(db, readDB, d, key)
}
func NewSQLiteFileBackend(dir, driver, dsn string, key []byte) (*SQLStoreBackend, error) {
	return backend.NewSQLiteFileBackend(dir, driver, dsn, key)
}
func openSwarmStoresAtDepth(b StoreBackend, id string, d int) (*NexumStores, error) {
	return backend.OpenStoresAtDepth(b, id, d)
}
func openSwarmStoresWithLeaseAtDepth(b StoreBackend, id string, d int) (*NexumStores, *SwarmDBLease, error) {
	return backend.OpenStoresWithLeaseAtDepth(b, id, d)
}
func openSwarmStoresWithOptionsAtDepth(b StoreBackend, id string, d int, o ShardedGoalStoreOptions) (*NexumStores, *SwarmDBLease, error) {
	return backend.OpenStoresWithOptionsAtDepth(b, id, d, o)
}
func closeStoresLease(s *NexumStores, l *SwarmDBLease) error { return backend.CloseStoresLease(s, l) }
func closeBackendSwarmDB(b StoreBackend, id string) error    { return backend.CloseSwarmDB(b, id) }
func readDBOwnerMarker(dir string) (string, error)           { return backend.ReadDBOwnerMarker(dir) }
func bindBackendSwarmDBOwner(b StoreBackend, dir, child, parent, root string) error {
	return backend.BindSwarmDBOwner(b, dir, child, parent, root)
}
func resolveConcreteBackend(b StoreBackend, dir, id string) (string, *SQLStoreBackend, *LocalEncryptedBackend, error) {
	return backend.ResolveConcreteBackend(b, dir, id)
}
func resolveSwarmBackendMode(dir, mode string) (string, error) {
	return backend.ResolveSwarmBackendMode(dir, mode)
}
func nexumCacheBudgetBytesFromEnv() int64           { return backend.NexumCacheBudgetBytesFromEnv() }
func nexumTotalCacheBudgetBytesFromEnv() int64      { return backend.NexumTotalCacheBudgetBytesFromEnv() }
func applyNexumCacheBudget(s *NexumStores, n int64) { backend.ApplyNexumCacheBudget(s, n) }
func computeDynamicCacheFloor(n int64, active int) int64 {
	return backend.ComputeDynamicCacheFloor(n, active)
}
func addStoreStats(a, b nex.StoreStats) nex.StoreStats { return backend.AddStoreStats(a, b) }
func sqliteReadURI(p string, d int) (string, error)    { return backend.SQLiteReadURI(p, d) }
func sqliteWriteURI(p string, d int) (string, error)   { return backend.SQLiteWriteURI(p, d) }

// registerSwarmResidency is composition only: the backend registry owns every
// resident handle, lease, borrower count and cache decision after adoption.
func (m *Manager) registerSwarmResidency(ls *liveSwarm, stores *NexumStores, lease *SwarmDBLease, active bool) error {
	opts := ls.shardedOpts
	if opts.Mode == "" && ls.aggregate.Hydrated() {
		opts.Mode = ls.aggregate.GoalStoreMode()
	}
	residency, err := m.storeRegistry.Register(backend.ResidencyDescriptor{SwarmID: ls.swarmID, Depth: ls.depth, Options: opts}, !active, &ls.lastActivityUnixNano)
	if err != nil {
		return err
	}
	ls.residency = residency
	if active {
		m.pinSwarmMemory(ls)
	}
	// All live swarms, including those restored before the dashboard starts,
	// consult the manager's current opt-in recorder on verified delivery.
	ls.localCoord.recorder = &m.fariRecorder
	if ls.sqlState != nil {
		if err := ls.sqlState.BindResidency(residency); err != nil {
			return err
		}
	}
	if stores != nil {
		return ls.residency.Adopt(stores, lease)
	}
	return nil
}

func (m *Manager) SwarmCacheStats(swarmID string) SwarmStoreStats {
	return m.storeRegistry.SwarmCacheStats(swarmID)
}
func (m *Manager) DaemonCacheStats() (nexumBytes, sqliteBytes, combinedBytes int64) {
	return m.storeRegistry.DaemonCacheStats()
}
