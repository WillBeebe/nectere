package backend

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

const SQLStateSchemaUserVersion = 2

var sqlStateDDLTemplates = []string{
	`CREATE TABLE IF NOT EXISTS swarm_meta (swarm_id TEXT PRIMARY KEY, status TEXT NOT NULL, board_seq {INT} NOT NULL, updated_at TEXT NOT NULL, meta_json {BLOB} NOT NULL);`,
	`CREATE TABLE IF NOT EXISTS swarm_members (swarm_id TEXT NOT NULL, name TEXT NOT NULL, conv_id TEXT NOT NULL, role TEXT NOT NULL, state TEXT NOT NULL, last_read_seq {INT} NOT NULL, last_seen_seq {INT} NOT NULL, fork_source_conv_id TEXT NOT NULL DEFAULT '', fork_root_conv_id TEXT NOT NULL DEFAULT '', member_json {BLOB} NOT NULL, PRIMARY KEY (swarm_id, name));`,
	`CREATE TABLE IF NOT EXISTS swarm_tasks (swarm_id TEXT NOT NULL, name TEXT NOT NULL, status TEXT NOT NULL, assignee TEXT NOT NULL, generation {INT} NOT NULL, task_json {BLOB} NOT NULL, PRIMARY KEY (swarm_id, name));`,
	`CREATE TABLE IF NOT EXISTS swarm_accords (swarm_id TEXT NOT NULL, gate_id TEXT NOT NULL, phase TEXT NOT NULL, accord_json {BLOB} NOT NULL, PRIMARY KEY (swarm_id, gate_id));`,
	`CREATE TABLE IF NOT EXISTS board_entries (swarm_id TEXT NOT NULL, seq {INT} NOT NULL, kind TEXT NOT NULL, action TEXT NOT NULL, author TEXT NOT NULL, task_name TEXT NOT NULL, accord_gate_id TEXT NOT NULL, channel TEXT NOT NULL DEFAULT '', thread_id TEXT NOT NULL DEFAULT '', intent TEXT NOT NULL DEFAULT '', ttl_hops INTEGER NOT NULL DEFAULT 0, entry_json {BLOB} NOT NULL, PRIMARY KEY (swarm_id, seq));`,
	`CREATE INDEX IF NOT EXISTS idx_board_task ON board_entries (swarm_id, task_name, seq);`,
	`CREATE INDEX IF NOT EXISTS idx_board_kind ON board_entries (swarm_id, kind, action, seq);`,
	`CREATE INDEX IF NOT EXISTS idx_board_channel ON board_entries (swarm_id, channel, seq);`,
	`CREATE TABLE IF NOT EXISTS blackboard_entries (swarm_id TEXT NOT NULL, seq {INT} NOT NULL, id TEXT NOT NULL, kind TEXT NOT NULL, domain TEXT NOT NULL, status TEXT NOT NULL, author TEXT NOT NULL, entry_sha256 TEXT NOT NULL, prev_sha256 TEXT NOT NULL, entry_json {BLOB} NOT NULL, PRIMARY KEY (swarm_id, seq), UNIQUE (swarm_id, id));`,
	`CREATE INDEX IF NOT EXISTS idx_bb_domain_kind ON blackboard_entries (swarm_id, domain, kind, status, seq);`,
	`CREATE TABLE IF NOT EXISTS blackboard_files (swarm_id TEXT NOT NULL, seq {INT} NOT NULL, file TEXT NOT NULL, PRIMARY KEY (swarm_id, file, seq));`,
}

type (
	sqlQuerier interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	}
	sqlRowQuerier interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
	}
)

func ExecInTx(ctx context.Context, db *sql.DB, opts *sql.TxOptions, fn func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func IterRows(ctx context.Context, q sqlQuerier, query string, args []any, scan func(*sql.Rows) error) error {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := scan(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

func InitStateSchema(ctx context.Context, writeDB *sql.DB) error {
	return InitStateSchemaForDialect(ctx, writeDB, nex.SQLDialectSQLite)
}

func InitStateSchemaForDialect(ctx context.Context, writeDB *sql.DB, dialect nex.SQLDialect) error {
	if writeDB == nil {
		return errors.New("initSQLStateSchema: nil writeDB")
	}
	dialect = cmp.Or(dialect, nex.SQLDialectSQLite)
	var rep *strings.Replacer
	switch dialect {
	case nex.SQLDialectSQLite:
		var userVer int
		if err := writeDB.QueryRowContext(ctx, `PRAGMA user_version;`).Scan(&userVer); err == nil && userVer >= SQLStateSchemaUserVersion {
			if c := getOrCreateDBSchemaCache(writeDB); c != nil {
				c.markInitialized()
			}
			return nil
		}
		rep = strings.NewReplacer("{INT}", "INTEGER", "{BLOB}", "BLOB")
	case nex.SQLDialectPostgres:
		rep = strings.NewReplacer("{INT}", "BIGINT", "{BLOB}", "BYTEA")
	default:
		return fmt.Errorf("initSQLStateSchema: unsupported SQL dialect %q", dialect)
	}
	if err := ExecInTx(ctx, writeDB, nil, func(tx *sql.Tx) error {
		for _, tpl := range sqlStateDDLTemplates {
			if _, err := tx.ExecContext(ctx, rep.Replace(tpl)); err != nil {
				return fmt.Errorf("exec sql state ddl (%s): %w", dialect, err)
			}
		}
		var cols map[string]bool
		if dialect != nex.SQLDialectPostgres {
			var err error
			if cols, err = SQLiteTableColumnsTx(ctx, tx, "swarm_members"); err != nil {
				return err
			}
		}
		alterSQL := `ALTER TABLE swarm_members ADD COLUMN %s TEXT NOT NULL DEFAULT ''`
		if dialect == nex.SQLDialectPostgres {
			alterSQL = `ALTER TABLE swarm_members ADD COLUMN IF NOT EXISTS %s TEXT NOT NULL DEFAULT ''`
		}
		for _, col := range []string{"fork_source_conv_id", "fork_root_conv_id"} {
			if dialect == nex.SQLDialectPostgres || !cols[col] {
				if _, err := tx.ExecContext(ctx, fmt.Sprintf(alterSQL, col)); err != nil {
					return fmt.Errorf("migrate %s swarm_members add %s: %w", dialect, col, err)
				}
			}
		}
		if dialect == nex.SQLDialectPostgres {
			return nil
		}
		var hasEntries, hasFiles int
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM blackboard_entries), EXISTS(SELECT 1 FROM blackboard_files)`).Scan(&hasEntries, &hasFiles); err != nil {
			return fmt.Errorf("check blackboard backfill: %w", err)
		}
		if hasEntries == 0 || hasFiles != 0 {
			_, _ = tx.ExecContext(ctx, fmt.Sprintf(`PRAGMA user_version = %d;`, SQLStateSchemaUserVersion))
			return nil
		}
		type bbBackfill struct {
			sid   string
			seq   uint64
			files []string
		}
		var pending []bbBackfill
		if err := IterRows(ctx, tx, `SELECT swarm_id, seq, entry_json FROM blackboard_entries`, nil, func(rows *sql.Rows) error {
			var sid string
			var seq int64
			var raw []byte
			var e model.BlackboardEntry
			if err := rows.Scan(&sid, &seq, &raw); err != nil {
				return fmt.Errorf("scan blackboard_entries backfill: %w", err)
			}
			if json.Unmarshal(raw, &e) == nil && len(e.Files) > 0 && seq > 0 {
				pending = append(pending, bbBackfill{sid, uint64(seq), e.Files})
			}
			return nil
		}); err != nil {
			return err
		}
		for _, item := range pending {
			if err := InsertBlackboardFilesTx(ctx, tx, item.sid, item.seq, item.files); err != nil {
				return err
			}
		}
		_, _ = tx.ExecContext(ctx, fmt.Sprintf(`PRAGMA user_version = %d;`, SQLStateSchemaUserVersion))
		return nil
	}); err != nil {
		return err
	}
	if c := getOrCreateDBSchemaCache(writeDB); c != nil {
		c.markInitialized()
	}
	return nil
}

func InsertBlackboardFilesTx(ctx context.Context, tx *sql.Tx, swarmID string, seq uint64, files []string) error {
	if len(files) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(files))
	for _, f := range files {
		norm := model.NormalizeBlackboardFilePath(f)
		if _, dup := seen[norm]; norm == "" || dup {
			continue
		}
		seen[norm] = struct{}{}
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO blackboard_files (swarm_id, seq, file) VALUES (?, ?, ?)`, swarmID, int64(seq), norm); err != nil {
			return fmt.Errorf("insert blackboard_files seq=%d file=%q: %w", seq, norm, err)
		}
	}
	return nil
}

func PrefixByteRange(prefix string) (lo, hi string, hasHi bool) {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return prefix, string(b[:i+1]), true
		}
	}
	return prefix, "", false
}

func SQLiteTableColumnsTx(ctx context.Context, tx *sql.Tx, table string) (map[string]bool, error) {
	cols := make(map[string]bool)
	err := IterRows(ctx, tx, fmt.Sprintf(`PRAGMA table_info(%s)`, table), nil, func(rows *sql.Rows) error {
		var cid, notnull, pk int
		var name, ctype string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return fmt.Errorf("scan table_info(%s): %w", table, err)
		}
		cols[strings.ToLower(strings.TrimSpace(name))] = true
		return nil
	})
	return cols, err
}

var sqlDBSchemaCacheByDB sync.Map // map[*sql.DB]*sqlHandleSchemaCache

func getOrCreateDBSchemaCache(db *sql.DB) *sqlHandleSchemaCache {
	return loadOrInitSyncMap(&sqlDBSchemaCacheByDB, db, newSQLHandleSchemaCache)
}

func clearSQLDBSchemaCache(db *sql.DB) {
	if db != nil {
		sqlDBSchemaCacheByDB.Delete(db)
	}
}

func schemaCacheForLease(lease *SwarmDBLease, db *sql.DB) *sqlHandleSchemaCache {
	if lease != nil && lease.handle != nil && lease.handle.schemaCache != nil {
		return lease.handle.schemaCache
	}
	return getOrCreateDBSchemaCache(db)
}

func cachedSchemaLookup[V any](lease *SwarmDBLease, db *sql.DB, get func(*sqlHandleSchemaCache) (V, bool), put func(*sqlHandleSchemaCache, V), fetch func() (V, bool, error)) (V, error) {
	cache := schemaCacheForLease(lease, db)
	if cache != nil {
		cache.mu.RLock()
		v, ok := get(cache)
		cache.mu.RUnlock()
		if ok {
			return v, nil
		}
	}
	v, store, err := fetch()
	if err == nil && store && cache != nil {
		cache.mu.Lock()
		put(cache, v)
		cache.mu.Unlock()
	}
	return v, err
}

func probeSQLiteUserVersionCache(ctx context.Context, lease *SwarmDBLease, db *sql.DB, tx *sql.Tx) {
	if lease != nil && lease.Dialect() != nex.SQLDialectSQLite {
		return
	}
	cache := schemaCacheForLease(lease, db)
	if cache == nil {
		return
	}
	cache.mu.RLock()
	checked := cache.userVersionChecked
	cache.mu.RUnlock()
	if checked {
		return
	}
	var rq sqlRowQuerier = db
	if tx != nil {
		rq = tx
	}
	if rq == nil {
		return
	}
	var ver int
	if err := rq.QueryRowContext(ctx, `PRAGMA user_version;`).Scan(&ver); err == nil && ver >= SQLStateSchemaUserVersion {
		cache.markInitialized()
	}
	cache.mu.Lock()
	cache.userVersionChecked = true
	cache.mu.Unlock()
}

func CachedTableExists(ctx context.Context, lease *SwarmDBLease, db *sql.DB, tx *sql.Tx, table string) (bool, error) {
	probeSQLiteUserVersionCache(ctx, lease, db, tx)
	return cachedSchemaLookup(lease, db,
		func(c *sqlHandleSchemaCache) (bool, bool) { return c.tableExists[table], c.tableExists[table] },
		func(c *sqlHandleSchemaCache, _ bool) { c.tableExists[table] = true },
		func() (bool, bool, error) {
			var rq sqlRowQuerier = db
			if tx != nil {
				rq = tx
			}
			if rq == nil {
				return false, false, nil
			}
			var one int
			err := rq.QueryRowContext(ctx, `SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?`, table).Scan(&one)
			if errors.Is(err, sql.ErrNoRows) {
				return false, false, nil
			}
			if err != nil {
				return false, false, fmt.Errorf("check table %q: %w", table, err)
			}
			return true, true, nil
		})
}

func CachedTableColumns(ctx context.Context, lease *SwarmDBLease, db *sql.DB, tx *sql.Tx, table string) (map[string]bool, error) {
	probeSQLiteUserVersionCache(ctx, lease, db, tx)
	return cachedSchemaLookup(lease, db,
		func(c *sqlHandleSchemaCache) (map[string]bool, bool) {
			cols := c.tableCols[table]
			return cols, len(cols) > 0
		},
		func(c *sqlHandleSchemaCache, cols map[string]bool) { c.tableCols[table] = cols },
		func() (map[string]bool, bool, error) {
			cols, err := SQLiteTableColumnsTx(ctx, tx, table)
			return cols, err == nil && len(cols) > 0, err
		})
}

func sqlitePathFromDSN(dsn string) string {
	dsn = strings.TrimSpace(dsn)
	low := strings.ToLower(dsn)
	if dsn == "" || dsn == ":memory:" || strings.HasPrefix(low, "file::memory:") || strings.Contains(low, "mode=memory") {
		return ""
	}
	if strings.HasPrefix(low, "file:") {
		if u, err := url.Parse(dsn); err == nil && u.Path != "" {
			return filepath.FromSlash(u.Path)
		}
		return ""
	}
	return dsn
}
