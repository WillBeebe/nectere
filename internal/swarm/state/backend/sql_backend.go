package backend

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

type closingPoolWait struct {
	count int
	done  chan struct{}
}

type SQLStoreBackend struct {
	mu, sharedSchemaMu, sharedShardedMu sync.Mutex
	baseDir, driver, dsn                string
	dialect                             nex.SQLDialect
	vaultKey                            []byte
	sharedDB, sharedReadDB              *sql.DB
	sharedShardedDB, sharedShardedRead  *sql.DB
	sharedShardedPath                   string
	ownsSharedDB, ownsSharedReadDB      bool
	closed, sharedStateSchemaInit       bool
	handles                             map[string]*swarmDBHandle
	closing                             map[string]*closingPoolWait
	shardedHandles                      map[string]*swarmDBHandle
	shardedClosing                      map[string]*closingPoolWait
	dbOwners                            map[string]string
}

var (
	_ StoreBackend           = (*SQLStoreBackend)(nil)
	_ DepthAwareStoreBackend = (*SQLStoreBackend)(nil)
	_ io.Closer              = (*SQLStoreBackend)(nil)
)

func (b *SQLStoreBackend) Dialect() nex.SQLDialect {
	if b == nil || b.dialect == "" {
		return nex.SQLDialectSQLite
	}
	return b.dialect
}
func (b *SQLStoreBackend) SharedReadDB() *sql.DB {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sharedReadDB
}

func configureSQLiteWritePool(db *sql.DB) error {
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, pragma := range SQLiteWALPragmas {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			return fmt.Errorf("apply SQLite pragma %q: %w", pragma, err)
		}
	}
	return nil
}

func NewSQLStoreBackend(db *sql.DB, dialect nex.SQLDialect, vaultKey []byte) (*SQLStoreBackend, error) {
	return NewSQLStoreBackendWithReadDB(db, nil, dialect, vaultKey)
}

func NewSQLStoreBackendWithReadDB(db, readDB *sql.DB, dialect nex.SQLDialect, vaultKey []byte) (*SQLStoreBackend, error) {
	if db == nil || len(vaultKey) != 32 {
		return nil, errors.New("sql store backend requires non-nil *sql.DB and 32-byte AES-256 key")
	}
	dialect = cmp.Or(dialect, nex.SQLDialectSQLite)
	if dialect == nex.SQLDialectSQLite {
		if err := configureSQLiteWritePool(db); err != nil {
			return nil, err
		}
	}
	return &SQLStoreBackend{
		dialect:        dialect,
		vaultKey:       slices.Clone(vaultKey),
		sharedDB:       db,
		sharedReadDB:   readDB,
		handles:        make(map[string]*swarmDBHandle),
		shardedHandles: make(map[string]*swarmDBHandle),
	}, nil
}

func openSQLPool(driver, dsn string, maxOpen, maxIdle int, idleTime, pingTimeout time.Duration) (*sql.DB, error) {
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, fmt.Errorf("sql.Open(%q): %w", driver, err)
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	if idleTime > 0 {
		db.SetConnMaxIdleTime(idleTime)
	}
	ctx, cancel := context.WithTimeout(context.Background(), pingTimeout)
	err = db.PingContext(ctx)
	cancel()
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func connIdleForDepth(depth int) time.Duration {
	if depth > 0 {
		return sqliteChildConnMaxIdleTime
	}
	return sqliteConnMaxIdleTime
}

func openSQLiteReadPool(driver, dbPath string, depth int, pingTimeout time.Duration) (*sql.DB, error) {
	readDSN, err := sqliteReadURI(dbPath, depth)
	if err != nil {
		return nil, err
	}
	maxConns := sqliteRootReadMaxOpenConns
	if depth > 0 {
		maxConns = sqliteChildReadMaxOpenConns
	}
	return openSQLPool(driver, readDSN, maxConns, maxConns, connIdleForDepth(depth), pingTimeout)
}

func NewSQLiteFileBackend(baseDir, driverName, dsn string, vaultKey []byte) (*SQLStoreBackend, error) {
	if len(vaultKey) != 32 {
		return nil, errors.New("sqlite store backend requires 32-byte AES-256 key")
	}
	driver := cmp.Or(strings.TrimSpace(driverName), detectRegisteredDriver([]string{"sqlite", "sqlite3", "sqlite_wal"}))
	if driver == "" || !slices.Contains(sql.Drivers(), driver) {
		return nil, fmt.Errorf("sql driver %q unavailable for %s (available: %v)", driver, EnvSQLDriver, sql.Drivers())
	}
	b := &SQLStoreBackend{
		baseDir:        baseDir,
		driver:         driver,
		dsn:            strings.TrimSpace(dsn),
		dialect:        nex.SQLDialectSQLite,
		vaultKey:       slices.Clone(vaultKey),
		handles:        make(map[string]*swarmDBHandle),
		shardedHandles: make(map[string]*swarmDBHandle),
	}
	if b.dsn != "" {
		db, err := b.openSQLiteDB(b.dsn)
		if err != nil {
			return nil, err
		}
		b.sharedDB, b.ownsSharedDB = db, true
		if b.driver == "sqlite" {
			if dbPath := sqlitePathFromDSN(b.dsn); dbPath != "" && !strings.EqualFold(dbPath, ":memory:") {
				if rdb, rErr := openSQLiteReadPool(b.driver, dbPath, 0, 5*time.Second); rErr == nil {
					b.sharedReadDB, b.ownsSharedReadDB = rdb, true
				}
			}
		}
	}
	return b, nil
}

func detectRegisteredDriver(candidates []string) string {
	registered := sql.Drivers()
	for _, cand := range candidates {
		if slices.Contains(registered, cand) {
			return cand
		}
	}
	return ""
}

func sqliteCachePagesForDepth(depth int) int {
	in := DefaultDecideSQLiteCacheTierInput()
	if depth > 0 {
		in.SwarmDepth = uint64(depth)
	}
	res, err := DecideSQLiteCacheTier(in)
	if err == nil && res == "child" {
		return sqliteChildCachePages
	}
	return sqliteRootCachePages
}

func sqliteURIWithQuery(dbPath, rawQuery string) (string, error) {
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		return "", fmt.Errorf("abs sqlite path %q: %w", dbPath, err)
	}
	slashPath := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slashPath, "/") {
		slashPath = "/" + slashPath
	}
	return (&url.URL{Scheme: "file", Path: slashPath, RawQuery: rawQuery}).String(), nil
}
func sqliteWriteURI(dbPath string, depth int) (string, error) {
	return sqliteURIWithQuery(dbPath, fmt.Sprintf("_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(%d)", sqliteCachePagesForDepth(depth)))
}
func sqliteReadURI(dbPath string, depth int) (string, error) {
	return sqliteURIWithQuery(dbPath, fmt.Sprintf("mode=ro&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(%d)&_pragma=query_only(ON)", sqliteCachePagesForDepth(depth)))
}
func sqliteColdReadURI(dbPath string) (string, error) {
	return sqliteURIWithQuery(dbPath, fmt.Sprintf("mode=ro&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(%d)&_pragma=query_only(ON)", sqliteColdCachePages))
}

func (b *SQLStoreBackend) openSQLiteDB(dsn string) (*sql.DB, error) {
	db, err := sql.Open(b.driver, dsn)
	if err != nil {
		return nil, fmt.Errorf("sql.Open(%q, %q): %w", b.driver, dsn, err)
	}
	if err := configureSQLiteWritePool(db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func shardedSiblingDBPath(dbPath string) string {
	ext := filepath.Ext(dbPath)
	base := strings.TrimSuffix(filepath.Base(dbPath), ext)
	if base == "" {
		base = "nexum"
	}
	return filepath.Join(filepath.Dir(dbPath), base+"_sharded_goals.db")
}

func (b *SQLStoreBackend) openSQLiteFilePools(dbPath, label string, depth int) (*sql.DB, *sql.DB, error) {
	if b.driver != "sqlite" {
		db, err := b.openSQLiteDB(dbPath)
		return db, db, err
	}
	writeDSN, err := sqliteWriteURI(dbPath, depth)
	if err != nil {
		return nil, nil, err
	}
	writeDB, err := openSQLPool(b.driver, writeDSN, 1, 1, connIdleForDepth(depth), 10*time.Second)
	if err != nil {
		return nil, nil, fmt.Errorf("open sqlite writeDB for %q: %w", label, err)
	}
	_ = os.Chmod(dbPath, 0o600)
	readDB, err := openSQLiteReadPool(b.driver, dbPath, depth, 10*time.Second)
	if err != nil {
		_ = writeDB.Close()
		return nil, nil, fmt.Errorf("open sqlite readDB for %q: %w", label, err)
	}
	return writeDB, readDB, nil
}

func (b *SQLStoreBackend) openPerSwarmFilePools(swarmID, fileName string, depth int) (*sql.DB, *sql.DB, error) {
	depth = max(0, depth)
	swarmDir := filepath.Join(b.baseDir, swarmID)
	if err := requireSwarmBackendMode(swarmDir, StoreBackendSQLite, "create "+fileName); err != nil {
		return nil, nil, err
	}
	if err := os.MkdirAll(swarmDir, 0o700); err != nil {
		return nil, nil, fmt.Errorf("mkdir sqlite swarm dir for %q: %w", swarmID, err)
	}
	return b.openSQLiteFilePools(filepath.Join(swarmDir, fileName), swarmID+"/"+fileName, depth)
}

func (b *SQLStoreBackend) openPerSwarmPools(swarmID string, depth int) (*sql.DB, *sql.DB, error) {
	return b.openPerSwarmFilePools(swarmID, "nexum.db", depth)
}

func (b *SQLStoreBackend) BindSwarmDBOwner(swarmID, ownerSwarmID string) error {
	if b == nil || swarmID == "" || ownerSwarmID == "" || swarmID == ownerSwarmID {
		return nil
	}
	b.mu.Lock()
	if b.dbOwners == nil {
		b.dbOwners = make(map[string]string)
	}
	b.dbOwners[swarmID] = ownerSwarmID
	b.mu.Unlock()
	return nil
}

func (b *SQLStoreBackend) resolveDBOwnerLocked(swarmID string, depth int) (string, int) {
	if b == nil || swarmID == "" || b.baseDir == "" {
		return swarmID, depth
	}
	if owner := b.dbOwners[swarmID]; owner != "" && owner != swarmID {
		return owner, 0
	}
	childDir := filepath.Join(b.baseDir, swarmID)
	if info, err := os.Stat(filepath.Join(childDir, "nexum.db")); err == nil && !info.IsDir() && info.Size() > 0 {
		return swarmID, depth
	}
	if owner, err := readDBOwnerMarker(childDir); err == nil && owner != "" && owner != swarmID {
		if b.dbOwners == nil {
			b.dbOwners = make(map[string]string)
		}
		b.dbOwners[swarmID] = owner
		return owner, 0
	}
	return swarmID, depth
}

func (b *SQLStoreBackend) OpenHandleCount() int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return countLiveHandlesLocked(b.handles)
}

// OpenShardedHandleCount returns the number of live isolated ShardedGoalStore SQLite handles.
func (b *SQLStoreBackend) OpenShardedHandleCount() int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return countLiveHandlesLocked(b.shardedHandles)
}

// ShardedDBPath returns the dedicated SQLite file path for a swarm's ShardedGoalStore.
func (b *SQLStoreBackend) ShardedDBPath(swarmID string) string {
	if b == nil {
		return ""
	}
	if b.sharedDB == nil && b.baseDir != "" && swarmID != "" {
		b.mu.Lock()
		ownerID, _ := b.resolveDBOwnerLocked(swarmID, 0)
		b.mu.Unlock()
		return filepath.Join(b.baseDir, ownerID, "sharded_goals.db")
	}
	if b.sharedDB != nil && b.dialect == nex.SQLDialectSQLite && b.dsn != "" {
		if dbPath := sqlitePathFromDSN(b.dsn); dbPath != "" && !strings.EqualFold(dbPath, ":memory:") {
			return shardedSiblingDBPath(dbPath)
		}
	}
	return ""
}

func countLiveHandlesLocked(m map[string]*swarmDBHandle) int {
	n := 0
	for _, h := range m {
		if h != nil && !h.closing && !h.closed {
			n++
		}
	}
	return n
}

func (b *SQLStoreBackend) acquireLivePoolLeaseLocked(handles map[string]*swarmDBHandle, swarmID string, depth int, isSharded bool) (*SwarmDBLease, chan struct{}, bool) {
	if b.closed {
		return nil, nil, false
	}
	if b.sharedDB != nil && !isSharded {
		return &SwarmDBLease{backend: b, sharedDB: b.sharedDB, sharedReadDB: b.sharedReadDB, dialect: b.dialect, depth: depth}, nil, true
	}
	ownerID, _ := b.resolveDBOwnerLocked(swarmID, depth)
	if h := handles[ownerID]; h != nil {
		if !h.readyDone {
			return nil, h.ready, false
		}
		if h.isLive() {
			h.inFlight++
			return &SwarmDBLease{backend: b, handle: h, dialect: b.dialect, depth: h.depth, isSharded: isSharded}, nil, true
		}
	}
	return nil, nil, false
}

func (b *SQLStoreBackend) acquireSharedShardedLease(depth int) (*SwarmDBLease, error) {
	if b.dialect != nex.SQLDialectSQLite || b.dsn == "" {
		return &SwarmDBLease{backend: b, sharedDB: b.sharedDB, sharedReadDB: b.sharedReadDB, dialect: b.dialect, depth: depth, isSharded: true}, nil
	}
	dbPath := sqlitePathFromDSN(b.dsn)
	if dbPath == "" || strings.EqualFold(dbPath, ":memory:") {
		return &SwarmDBLease{backend: b, sharedDB: b.sharedDB, sharedReadDB: b.sharedReadDB, dialect: b.dialect, depth: depth, isSharded: true}, nil
	}
	b.sharedShardedMu.Lock()
	defer b.sharedShardedMu.Unlock()
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, errors.New("sql store backend is closed")
	}
	if b.sharedShardedDB != nil {
		w, r, p, d := b.sharedShardedDB, b.sharedShardedRead, b.sharedShardedPath, b.dialect
		b.mu.Unlock()
		return &SwarmDBLease{backend: b, sharedDB: w, sharedReadDB: r, sharedDBPath: p, dialect: d, depth: depth, isSharded: true}, nil
	}
	b.mu.Unlock()

	shPath := shardedSiblingDBPath(dbPath)
	if err := os.MkdirAll(filepath.Dir(shPath), 0o700); err != nil {
		return nil, fmt.Errorf("mkdir shared sharded sqlite dir: %w", err)
	}
	w, r, err := b.openSQLiteFilePools(shPath, "shared/sharded_goals.db", 0)
	if err != nil {
		return nil, err
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		_ = closeNonNilDBs(false, r, w)
		return nil, errors.New("sql store backend is closed")
	}
	b.sharedShardedDB, b.sharedShardedRead, b.sharedShardedPath = w, r, shPath
	d := b.dialect
	b.mu.Unlock()
	return &SwarmDBLease{backend: b, sharedDB: w, sharedReadDB: r, sharedDBPath: shPath, dialect: d, depth: depth, isSharded: true}, nil
}

func (b *SQLStoreBackend) AcquireSwarmDB(swarmID string, depth int) (*SwarmDBLease, error) {
	return b.acquireSwarmDBPool(swarmID, depth, false)
}

// AcquireShardedSwarmDB acquires a ref-counted lease to a dedicated SQLite file
// and write/read pool isolated from the v2 GoalStore / projection pool.
func (b *SQLStoreBackend) AcquireShardedSwarmDB(swarmID string, depth int) (*SwarmDBLease, error) {
	return b.acquireSwarmDBPool(swarmID, depth, true)
}

func (b *SQLStoreBackend) acquireSwarmDBPool(swarmID string, depth int, isSharded bool) (*SwarmDBLease, error) {
	if b == nil {
		return nil, errors.New("nil SQLStoreBackend")
	}
	depth = max(0, depth)
	fileName := "nexum.db"
	if isSharded {
		fileName = "sharded_goals.db"
	}
	for {
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return nil, errors.New("sql store backend is closed")
		}
		if b.sharedDB != nil && isSharded {
			b.mu.Unlock()
			return b.acquireSharedShardedLease(depth)
		}
		handles, closing := b.handles, b.closing
		if isSharded {
			if b.shardedHandles == nil {
				b.shardedHandles = make(map[string]*swarmDBHandle)
			}
			handles, closing = b.shardedHandles, b.shardedClosing
		}
		if lease, waitCh, ok := b.acquireLivePoolLeaseLocked(handles, swarmID, depth, isSharded); ok {
			b.mu.Unlock()
			return lease, nil
		} else if waitCh != nil {
			b.mu.Unlock()
			<-waitCh
			continue
		}
		ownerID, openDepth := b.resolveDBOwnerLocked(swarmID, depth)
		if w := closing[ownerID]; w != nil {
			waitCh := w.done
			b.mu.Unlock()
			<-waitCh
			continue
		}
		var dbPath string
		if b.baseDir != "" && ownerID != "" {
			dbPath = filepath.Join(b.baseDir, ownerID, fileName)
		}
		pages := sqliteCachePagesForDepth(openDepth)
		h := &swarmDBHandle{
			swarmID: ownerID, depth: openDepth, dbPath: dbPath, ready: make(chan struct{}),
			cachePages: pages, defaultCachePages: pages, pageSizeBytes: sqliteDefaultPageSizeBytes, schemaCache: newSQLHandleSchemaCache(),
		}
		handles[ownerID] = h
		b.mu.Unlock()

		writeDB, readDB, err := b.openPerSwarmFilePools(ownerID, fileName, openDepth)
		b.mu.Lock()
		h.writeDB, h.readDB, h.readyDone = writeDB, readDB, true
		if err != nil || b.closed {
			h.closing, h.closed = true, true
			if handles[ownerID] == h {
				delete(handles, ownerID)
			}
			close(h.ready)
			b.mu.Unlock()
			if err != nil {
				return nil, err
			}
			_ = h.closeDBsWithMode(false)
			return nil, errors.New("sql store backend is closed")
		}
		h.inFlight = 1
		dialect := b.dialect
		close(h.ready)
		b.mu.Unlock()
		return &SwarmDBLease{backend: b, handle: h, dialect: dialect, depth: h.depth, isSharded: isSharded}, nil
	}
}

func (b *SQLStoreBackend) AcquireExistingSwarmDB(swarmID string) (*SwarmDBLease, bool) {
	if b == nil {
		return nil, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	lease, _, ok := b.acquireLivePoolLeaseLocked(b.handles, swarmID, 0, false)
	return lease, ok
}

func (b *SQLStoreBackend) finishClosingPoolMap(closingMap map[string]*closingPoolWait, ownerID string) {
	b.mu.Lock()
	if w := closingMap[ownerID]; w != nil {
		w.count--
		if w.count == 0 {
			delete(closingMap, ownerID)
			close(w.done)
		}
	}
	b.mu.Unlock()
}

func (b *SQLStoreBackend) closeRetiredPoolHandle(isSharded bool, h *swarmDBHandle, onLock func() bool) error {
	if b == nil || h == nil {
		return nil
	}
	b.mu.Lock()
	handles := b.handles
	closingPtr := &b.closing
	if isSharded {
		handles = b.shardedHandles
		closingPtr = &b.shardedClosing
	}
	shouldClose := onLock()
	var closingKey string
	if shouldClose {
		if handles[h.swarmID] == h {
			delete(handles, h.swarmID)
		}
		shouldClose = h.readyDone && h.inFlight == 0 && !h.closed
		if shouldClose {
			h.closed = true
			closingKey = h.swarmID
			if *closingPtr == nil {
				*closingPtr = make(map[string]*closingPoolWait)
			}
			w := (*closingPtr)[closingKey]
			if w == nil {
				w = &closingPoolWait{done: make(chan struct{})}
				(*closingPtr)[closingKey] = w
			}
			w.count++
			if !isSharded {
				for k, owner := range b.dbOwners {
					if k == h.swarmID || owner == h.swarmID {
						delete(b.dbOwners, k)
					}
				}
			}
		}
	}
	closingMap := *closingPtr
	b.mu.Unlock()
	if shouldClose {
		defer b.finishClosingPoolMap(closingMap, closingKey)
		return h.closeDBsWithMode(false)
	}
	return nil
}

func (b *SQLStoreBackend) closeRetiredHandle(h *swarmDBHandle, onLock func() bool) error {
	return b.closeRetiredPoolHandle(false, h, onLock)
}

func (b *SQLStoreBackend) releaseHandle(h *swarmDBHandle) error {
	return b.releaseHandleWithPolicy(h, false)
}

func (b *SQLStoreBackend) releaseHandleWithPolicy(h *swarmDBHandle, retireIfIdle bool) error {
	return b.closeRetiredPoolHandle(false, h, func() bool {
		if h.inFlight > 0 {
			h.inFlight--
		}
		if retireIfIdle && h.inFlight == 0 {
			h.closing = true
		}
		return h.closing
	})
}

func (b *SQLStoreBackend) releaseShardedHandleWithPolicy(h *swarmDBHandle, retireIfIdle bool) error {
	return b.closeRetiredPoolHandle(true, h, func() bool {
		if h.inFlight > 0 {
			h.inFlight--
		}
		if retireIfIdle && h.inFlight == 0 {
			h.closing = true
		}
		return h.closing
	})
}

func (b *SQLStoreBackend) CloseSwarmDB(swarmID string) error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	if b.sharedDB != nil {
		b.mu.Unlock()
		return nil
	}
	ownerID, _ := b.resolveDBOwnerLocked(swarmID, 0)
	if ownerID != swarmID {
		delete(b.dbOwners, swarmID)
	}
	h := b.handles[ownerID]
	sh := b.shardedHandles[ownerID]
	b.mu.Unlock()
	var firstErr error
	if sh != nil {
		firstErr = b.closeRetiredPoolHandle(true, sh, func() bool {
			if ownerID != swarmID && sh.inFlight > 0 {
				return false
			}
			sh.closing = true
			return true
		})
	}
	if h != nil {
		firstErr = cmp.Or(firstErr, b.closeRetiredHandle(h, func() bool {
			if ownerID != swarmID && h.inFlight > 0 {
				return false
			}
			h.closing = true
			return true
		}))
	}
	return firstErr
}

// CloseIdleSwarmDB releases a pool opened by a temporary projection operation.
// Unlike CloseSwarmDB it must not retire any existing borrower: a terminal child
// can share its physical pool with a still-resident root or another child.
func (b *SQLStoreBackend) CloseIdleSwarmDB(swarmID string) error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	if b.sharedDB != nil {
		b.mu.Unlock()
		return nil
	}
	ownerID, _ := b.resolveDBOwnerLocked(swarmID, 0)
	h := b.handles[ownerID]
	sh := b.shardedHandles[ownerID]
	b.mu.Unlock()
	var firstErr error
	if sh != nil {
		firstErr = b.closeRetiredPoolHandle(true, sh, func() bool {
			if !sh.readyDone || sh.inFlight != 0 {
				return false
			}
			sh.closing = true
			return true
		})
	}
	if h != nil {
		firstErr = cmp.Or(firstErr, b.closeRetiredHandle(h, func() bool {
			if !h.readyDone || h.inFlight != 0 {
				return false
			}
			h.closing = true
			return true
		}))
	}
	return firstErr
}

func (b *SQLStoreBackend) HasOpenSwarmDB(swarmID string) bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.sharedDB != nil {
		return true
	}
	ownerID, _ := b.resolveDBOwnerLocked(swarmID, 0)
	h := b.handles[ownerID]
	return h != nil && h.readyDone && !h.closing && !h.closed
}

func (b *SQLStoreBackend) OpenSwarmStores(id string) (*NexumStores, error) {
	return b.OpenSwarmStoresWithDepth(id, 0)
}
func (b *SQLStoreBackend) OpenSwarmStoresWithLease(id string, d int) (*NexumStores, *SwarmDBLease, error) {
	return b.OpenSwarmStoresWithOptions(id, d, ShardedGoalStoreOptions{})
}
func (b *SQLStoreBackend) OpenSwarmStoresWithDepth(swarmID string, depth int) (*NexumStores, error) {
	stores, lease, err := b.OpenSwarmStoresWithLease(swarmID, depth)
	if lease != nil {
		_ = lease.Release()
	}
	return stores, err
}

func (b *SQLStoreBackend) acquireCleanDBs(swarmID string, depth int) (string, *SwarmDBLease, *sql.DB, *sql.DB, error) {
	cleanID := sanitizeSQLNamespacePrefix(swarmID)
	if cleanID == "" {
		return "", nil, nil, nil, fmt.Errorf("invalid swarmID %q for SQLStoreBackend", swarmID)
	}
	lease, err := b.AcquireSwarmDB(swarmID, depth)
	if err != nil {
		return "", nil, nil, nil, err
	}
	writeDB, readDB := lease.WriteDB(), lease.ReadDB()
	if readDB == writeDB {
		readDB = nil
	}
	return cleanID, lease, writeDB, readDB, nil
}

func (b *SQLStoreBackend) OpenSwarmStoresWithOptions(swarmID string, depth int, opts ShardedGoalStoreOptions) (*NexumStores, *SwarmDBLease, error) {
	useSharded, shardCfg, err := resolveShardedGoalOpts(opts)
	if err != nil {
		return nil, nil, err
	}
	cleanID, lease, writeDB, nexReadDB, err := b.acquireCleanDBs(swarmID, depth)
	if err != nil {
		return nil, nil, err
	}
	var shardedLease *SwarmDBLease
	var shardedWriteDB, shardedReadDB *sql.DB
	if useSharded {
		shardedLease, err = b.AcquireShardedSwarmDB(swarmID, depth)
		if err != nil {
			_ = lease.Release()
			return nil, nil, fmt.Errorf("acquire isolated sharded sql pool: %w", err)
		}
		shardedWriteDB, shardedReadDB = shardedLease.WriteDB(), shardedLease.ReadDB()
		if shardedReadDB == shardedWriteDB {
			shardedReadDB = nil
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	stores, err := (nexumStoreOpener{
		cleanID:      cleanID,
		ctx:          ctx,
		write:        writeDB,
		read:         nexReadDB,
		shardedWrite: shardedWriteDB,
		shardedRead:  shardedReadDB,
		dialect:      b.dialect,
		key:          b.vaultKey,
	}).open(useSharded, cmp.Or(strings.TrimSpace(opts.Namespace), cleanID+":sharded_goals"), shardCfg)
	if err != nil {
		if shardedLease != nil {
			_ = shardedLease.releaseAndRetireIfIdle()
		}
		_ = lease.Release()
		return nil, nil, fmt.Errorf("open sql %w", err)
	}
	stores.shardedLease = shardedLease
	return stores, lease, nil
}

func (b *SQLStoreBackend) OpenSQLContractStore(ctx context.Context, swarmID, namespace string) (*nex.Store, *SwarmDBLease, error) {
	cleanID, lease, writeDB, nexReadDB, err := b.acquireCleanDBs(swarmID, 0)
	if err != nil {
		return nil, nil, err
	}
	st, err := nex.OpenSQLStoreWithReadDB(ctx, writeDB, nexReadDB, b.dialect, cmp.Or(sanitizeSQLNamespacePrefix(namespace), cleanID+":contracts"), b.vaultKey)
	if err != nil {
		_ = lease.Release()
		return nil, nil, fmt.Errorf("open sql contract store: %w", err)
	}
	return st, lease, nil
}

func (b *SQLStoreBackend) Close() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	b.closed = true
	clear(b.dbOwners)
	b.dbOwners = nil
	var toClose []*swarmDBHandle
	collectClose := func(m map[string]*swarmDBHandle) {
		for id, h := range m {
			delete(m, id)
			if h != nil {
				h.closing = true
				if h.readyDone && h.inFlight == 0 && !h.closed {
					h.closed = true
					toClose = append(toClose, h)
				}
			}
		}
	}
	collectClose(b.handles)
	collectClose(b.shardedHandles)
	var shared, sharedRead, sharedSharded, sharedShardedRead *sql.DB
	if b.ownsSharedDB && b.sharedDB != nil {
		shared, b.sharedDB = b.sharedDB, nil
	}
	if b.ownsSharedReadDB && b.sharedReadDB != nil {
		sharedRead, b.sharedReadDB = b.sharedReadDB, nil
	}
	if b.sharedShardedDB != nil {
		sharedSharded, b.sharedShardedDB = b.sharedShardedDB, nil
	}
	if b.sharedShardedRead != nil {
		sharedShardedRead, b.sharedShardedRead = b.sharedShardedRead, nil
	}
	b.mu.Unlock()

	var firstErr error
	for _, h := range toClose {
		firstErr = cmp.Or(firstErr, h.closeDBsWithMode(true))
	}
	return cmp.Or(firstErr, closeNonNilDBs(true, sharedShardedRead, sharedSharded, sharedRead, shared))
}

func sanitizeSQLNamespacePrefix(s string) string {
	if s = strings.TrimSpace(strings.ReplaceAll(s, "/", "-")); len(s) > 100 {
		return s[:100]
	}
	return s
}
