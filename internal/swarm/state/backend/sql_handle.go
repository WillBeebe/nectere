package backend

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

type sqlHandleSchemaCache struct {
	tableExists        map[string]bool
	tableCols          map[string]map[string]bool
	mu                 sync.RWMutex
	userVersionChecked bool
}

func newSQLHandleSchemaCache() *sqlHandleSchemaCache {
	return &sqlHandleSchemaCache{tableExists: make(map[string]bool, 8), tableCols: make(map[string]map[string]bool, 2)}
}
func (c *sqlHandleSchemaCache) markInitialized() {
	if c == nil {
		return
	}
	c.mu.Lock()
	for _, tbl := range []string{"swarm_meta", "swarm_members", "swarm_tasks", "swarm_accords", "board_entries", "blackboard_entries", "blackboard_files"} {
		c.tableExists[tbl] = true
	}
	cols := make(map[string]bool, 10)
	for _, col := range []string{"swarm_id", "name", "conv_id", "role", "state", "last_read_seq", "last_seen_seq", "fork_source_conv_id", "fork_root_conv_id", "member_json"} {
		cols[col] = true
	}
	c.tableCols["swarm_members"] = cols
	c.userVersionChecked = true
	c.mu.Unlock()
}

type swarmDBHandle struct {
	swarmID, dbPath                                 string
	depth, cachePages, defaultCachePages, inFlight  int
	ready                                           chan struct{}
	readyDone, pageSizeProbed, stateSchemaInit      bool
	closing, closed                                 bool
	writeDB, readDB                                 *sql.DB
	cacheMu, schemaMu                               sync.Mutex
	pageSizeBytes, lastPageCount, lastPageProbeNano int64
	schemaCache                                     *sqlHandleSchemaCache
}

func (h *swarmDBHandle) isLive() bool {
	return h != nil && h.readyDone && !h.closing && !h.closed && h.writeDB != nil
}
func (h *swarmDBHandle) uniqueDBs() []*sql.DB {
	if h == nil {
		return nil
	}
	var dbs []*sql.DB
	if h.writeDB != nil {
		dbs = append(dbs, h.writeDB)
	}
	if h.readDB != nil && h.readDB != h.writeDB {
		dbs = append(dbs, h.readDB)
	}
	return dbs
}

func (h *swarmDBHandle) openConnsCount() int {
	conns := 0
	for _, db := range h.uniqueDBs() {
		conns += db.Stats().OpenConnections
	}
	return conns
}
func (h *swarmDBHandle) ensureCachePagesLocked() (cachePages, defPages int) {
	h.defaultCachePages = cmp.Or(h.defaultCachePages, sqliteCachePagesForDepth(h.depth))
	h.cachePages = cmp.Or(h.cachePages, h.defaultCachePages)
	return h.cachePages, h.defaultCachePages
}

func (h *swarmDBHandle) pageCacheStatsWithMode(allowCached bool) (estBytes, capBytes int64, openConns int) {
	if openConns = h.openConnsCount(); openConns <= 0 {
		return 0, 0, 0
	}
	nowNano := time.Now().UnixNano()
	h.cacheMu.Lock()
	cachePages, _ := h.ensureCachePagesLocked()
	pageSize, probed, pageCount, lastProbe := h.pageSizeBytes, h.pageSizeProbed, h.lastPageCount, h.lastPageProbeNano
	h.cacheMu.Unlock()

	if !allowCached || lastProbe == 0 || !probed || pageSize <= 0 || (nowNano-lastProbe) >= int64(sqlitePageCountCacheTTL) {
		if db := cmp.Or(h.readDB, h.writeDB); db != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			var ps, pc int64
			if (!probed || pageSize <= 0) && db.QueryRowContext(ctx, "PRAGMA page_size;").Scan(&ps) == nil && ps > 0 {
				pageSize = ps
			}
			probed = true
			if db.QueryRowContext(ctx, "PRAGMA page_count;").Scan(&pc) == nil && pc > 0 {
				pageCount = pc
			}
			cancel()
		}
		if pageSize <= 0 {
			pageSize = sqliteDefaultPageSizeBytes
		}
		h.cacheMu.Lock()
		h.pageSizeBytes, h.pageSizeProbed = pageSize, probed
		h.lastPageCount, h.lastPageProbeNano = pageCount, nowNano
		h.cacheMu.Unlock()
	}
	perConnCap := sqliteCachePagesToBytes(cachePages, pageSize)
	capBytes = perConnCap * int64(openConns)
	if pageCount <= 0 {
		return 0, capBytes, openConns
	}
	perConnEst := pageCount * pageSize
	if perConnCap > 0 && perConnEst > perConnCap {
		perConnEst = perConnCap
	}
	return perConnEst * int64(openConns), capBytes, openConns
}

func (h *swarmDBHandle) applyPageCacheBudget(targetTotalBytes int64) (int64, int64) {
	if h == nil {
		return 0, 0
	}
	effConns := max(1, h.openConnsCount())
	h.cacheMu.Lock()
	oldPages, defPages := h.ensureCachePagesLocked()
	h.cacheMu.Unlock()

	perConnKiB := max(-int64(sqliteMinCachePages), (targetTotalBytes/int64(effConns))/1024)
	if maxKiB := -int64(defPages); maxKiB > 0 && perConnKiB > maxKiB {
		perConnKiB = maxKiB
	}
	newPages := -int(perConnKiB)
	shrinking, pragmaCache := newPages > oldPages, fmt.Sprintf("PRAGMA cache_size = %d;", newPages)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	for _, db := range h.uniqueDBs() {
		_, _ = db.ExecContext(ctx, pragmaCache)
		if shrinking {
			_, _ = db.ExecContext(ctx, "PRAGMA shrink_memory;")
		}
	}
	cancel()
	h.cacheMu.Lock()
	h.cachePages = newPages
	h.cacheMu.Unlock()
	est, capB, _ := h.pageCacheStatsWithMode(false)
	return est, capB
}

func shrinkSQLiteMemory(db *sql.DB) {
	if db == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	_, _ = db.ExecContext(ctx, "PRAGMA shrink_memory;")
	cancel()
}

func (h *swarmDBHandle) closeDBsWithMode(passiveOnly bool) error {
	if h == nil {
		return nil
	}
	var firstErr error
	if h.readDB != nil && h.readDB != h.writeDB {
		shrinkSQLiteMemory(h.readDB)
		firstErr = h.readDB.Close()
	}
	clearSQLDBSchemaCache(h.readDB)
	if h.writeDB != nil {
		needCK := h.dbPath == ""
		if !needCK {
			if info, err := os.Stat(h.dbPath + "-wal"); err == nil && info.Size() > 0 {
				needCK = true
			}
		}
		if needCK {
			timeout, mode := 2*time.Second, "TRUNCATE"
			if passiveOnly {
				timeout, mode = 500*time.Millisecond, "PASSIVE"
			}
			ckCtx, ckCancel := context.WithTimeout(context.Background(), timeout)
			_, _ = h.writeDB.ExecContext(ckCtx, "PRAGMA wal_checkpoint("+mode+");")
			ckCancel()
		}
		shrinkSQLiteMemory(h.writeDB)
		firstErr = cmp.Or(firstErr, closeNonNilDBs(true, h.writeDB))
	}
	return firstErr
}

// SwarmDBLease represents one ref-counted active claim on a swarm's SQLite pools.
type SwarmDBLease struct {
	backend                *SQLStoreBackend
	handle                 *swarmDBHandle
	projectionResidency    *Residency
	sharedDB, sharedReadDB *sql.DB
	sharedDBPath           string
	dialect                nex.SQLDialect
	depth                  int
	isSharded              bool
	released               atomic.Bool
}

// DBPath returns the backing SQLite file path for this lease (empty for in-memory/non-file DBs).
func (l *SwarmDBLease) DBPath() string {
	if l == nil {
		return ""
	}
	if l.handle != nil {
		return l.handle.dbPath
	}
	return l.sharedDBPath
}

func (l *SwarmDBLease) Dialect() nex.SQLDialect {
	if l != nil && l.dialect != "" {
		return l.dialect
	}
	if l != nil && l.backend != nil && l.backend.dialect != "" {
		return l.backend.dialect
	}
	return nex.SQLDialectSQLite
}
func (l *SwarmDBLease) WriteDB() *sql.DB {
	if l == nil {
		return nil
	}
	if l.handle != nil && l.sharedDB == nil {
		return l.handle.writeDB
	}
	return l.sharedDB
}
func (l *SwarmDBLease) ReadDB() *sql.DB {
	if l == nil {
		return nil
	}
	if db := cmp.Or(l.sharedReadDB, l.sharedDB); db != nil {
		return db
	}
	if l.handle != nil {
		return cmp.Or(l.handle.readDB, l.handle.writeDB)
	}
	return nil
}
func (l *SwarmDBLease) Depth() int {
	if l == nil {
		return 0
	}
	if l.handle != nil {
		return l.handle.depth
	}
	return l.depth
}

func (l *SwarmDBLease) EnsureStateSchema(ctx context.Context) error {
	if l == nil || l.WriteDB() == nil {
		return errors.New("swarm db lease has nil writeDB")
	}
	writeDB, dialect := l.WriteDB(), l.Dialect()
	if l.handle == nil && l.backend == nil {
		return InitStateSchemaForDialect(ctx, writeDB, dialect)
	}
	var mu *sync.Mutex
	var done *bool
	if l.handle != nil {
		mu, done = &l.handle.schemaMu, &l.handle.stateSchemaInit
	} else {
		mu, done = &l.backend.sharedSchemaMu, &l.backend.sharedStateSchemaInit
	}
	mu.Lock()
	defer mu.Unlock()
	if *done {
		return nil
	}
	if err := InitStateSchemaForDialect(ctx, writeDB, dialect); err != nil {
		return err
	}
	*done = true
	if l.handle != nil && l.handle.schemaCache != nil {
		l.handle.schemaCache.markInitialized()
	}
	return nil
}

func (l *SwarmDBLease) Release() error {
	if l == nil || !l.released.CompareAndSwap(false, true) || l.sharedDB != nil || l.handle == nil || l.backend == nil {
		return nil
	}
	if l.isSharded {
		return l.backend.releaseShardedHandleWithPolicy(l.handle, false)
	}
	if l.projectionResidency != nil {
		return l.projectionResidency.releaseProjectionLease(l)
	}
	return l.backend.releaseHandle(l.handle)
}
func (l *SwarmDBLease) releaseAndRetireIfIdle() error {
	if l == nil || !l.released.CompareAndSwap(false, true) || l.sharedDB != nil || l.handle == nil || l.backend == nil {
		return nil
	}
	if l.isSharded {
		return l.backend.releaseShardedHandleWithPolicy(l.handle, true)
	}
	if l.projectionResidency != nil {
		return l.projectionResidency.releaseProjectionLease(l)
	}
	return l.backend.releaseHandleWithPolicy(l.handle, true)
}
func (l *SwarmDBLease) PageCacheStats() (int64, int64, int) {
	if l == nil || l.handle == nil {
		return 0, 0, 0
	}
	return l.handle.pageCacheStatsWithMode(false)
}
func (l *SwarmDBLease) CachedPageCacheStats() (int64, int64, int) {
	if l == nil || l.handle == nil {
		return 0, 0, 0
	}
	return l.handle.pageCacheStatsWithMode(true)
}
func (l *SwarmDBLease) ApplyPageCacheBudget(targetTotalBytes int64) (int64, int64) {
	if l == nil || l.handle == nil {
		return 0, 0
	}
	return l.handle.applyPageCacheBudget(targetTotalBytes)
}
