package worktree

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

const (
	worktreeDBFileName     = "worktrees.db"
	worktreeMigratedSuffix = ".migrated"
	worktreeSQLiteTimeout  = 10 * time.Second
	worktreeCols           = "path, repo_root, common_git_dir, uri, branch, base_commit, snapshot_parent, parent_worktree, parent_branch, merged_into_branch, merged_commit, merged_child_tip"
	worktreeInsertPrefix   = "INSERT INTO worktrees (" + worktreeCols + ", updated_at_ns) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
	upsertWorktreeSQL      = worktreeInsertPrefix + "ON CONFLICT(path) DO UPDATE SET repo_root=excluded.repo_root, common_git_dir=excluded.common_git_dir, uri=excluded.uri, branch=excluded.branch, base_commit=excluded.base_commit, snapshot_parent=excluded.snapshot_parent, parent_worktree=excluded.parent_worktree, parent_branch=excluded.parent_branch, merged_into_branch=excluded.merged_into_branch, merged_commit=excluded.merged_commit, merged_child_tip=excluded.merged_child_tip, updated_at_ns=excluded.updated_at_ns;"
	migrateWorktreeSQL     = worktreeInsertPrefix + "ON CONFLICT(path) DO NOTHING;"
	worktreeSQLiteSchema   = `
CREATE TABLE IF NOT EXISTS worktrees (
	path TEXT PRIMARY KEY, repo_root TEXT NOT NULL, common_git_dir TEXT NOT NULL DEFAULT '',
	uri TEXT NOT NULL, branch TEXT NOT NULL, base_commit TEXT NOT NULL,
	snapshot_parent TEXT NOT NULL DEFAULT '', parent_worktree TEXT NOT NULL DEFAULT '',
	parent_branch TEXT NOT NULL DEFAULT '', merged_into_branch TEXT NOT NULL DEFAULT '',
	merged_commit TEXT NOT NULL DEFAULT '', merged_child_tip TEXT NOT NULL DEFAULT '',
	updated_at_ns INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_worktrees_parent ON worktrees(parent_worktree) WHERE parent_worktree != '';`
)

var errNoSQLiteDriver = errors.New("worktree: no SQLite database/sql driver registered")

type sqliteRegistry struct {
	dbPath  string
	driver  string
	writeDB *sql.DB
	readDB  *sql.DB
}

func detectWorktreeSQLiteDriver() string {
	registered := sql.Drivers()
	for _, cand := range []string{"sqlite", "sqlite3", "sqlite_wal"} {
		if slices.Contains(registered, cand) {
			return cand
		}
	}
	return ""
}

func worktreeSQLiteURI(dbPath, rawQuery string) (string, error) {
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		return "", fmt.Errorf("worktree: abs sqlite path %q: %w", dbPath, err)
	}
	slash := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	return (&url.URL{Scheme: "file", Path: slash, RawQuery: rawQuery}).String(), nil
}

func openAndPingSQLiteDB(ctx context.Context, role, driver, dsn string, maxConns int) (*sql.DB, error) {
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, fmt.Errorf("worktree: open %s: %w", role, err)
	}
	db.SetMaxOpenConns(maxConns)
	db.SetMaxIdleConns(maxConns)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("worktree: ping %s: %w", role, err)
	}
	return db, nil
}

func openSQLiteRegistry(dbPath string) (*sqliteRegistry, error) {
	driver := detectWorktreeSQLiteDriver()
	if driver == "" {
		return nil, errNoSQLiteDriver
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, fmt.Errorf("worktree: mkdir registry dir: %w", err)
	}

	writeDSN, readDSN := dbPath, dbPath
	if driver == "sqlite" {
		var err error
		if writeDSN, err = worktreeSQLiteURI(dbPath, "_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-2000)"); err != nil {
			return nil, err
		}
		if readDSN, err = worktreeSQLiteURI(dbPath, "mode=ro&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-2000)&_pragma=query_only(ON)"); err != nil {
			return nil, err
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), worktreeSQLiteTimeout)
	defer cancel()

	writeDB, err := openAndPingSQLiteDB(ctx, "writeDB", driver, writeDSN, 1)
	if err != nil {
		return nil, err
	}
	if driver != "sqlite" {
		for _, p := range []string{"PRAGMA journal_mode=WAL", "PRAGMA synchronous=NORMAL", "PRAGMA busy_timeout=5000", "PRAGMA temp_store=MEMORY"} {
			if _, err := writeDB.ExecContext(ctx, p); err != nil {
				_ = writeDB.Close()
				return nil, fmt.Errorf("worktree: %s: %w", p, err)
			}
		}
	}
	if err := retrySQLiteBusy(ctx, func() error {
		_, execErr := writeDB.ExecContext(ctx, worktreeSQLiteSchema)
		return execErr
	}); err != nil {
		_ = writeDB.Close()
		return nil, fmt.Errorf("worktree: init schema: %w", err)
	}
	_ = os.Chmod(dbPath, 0o600)

	readDB := writeDB
	if driver == "sqlite" {
		if readDB, err = openAndPingSQLiteDB(ctx, "readDB", driver, readDSN, 4); err != nil {
			_ = writeDB.Close()
			return nil, err
		}
	}
	return &sqliteRegistry{dbPath: dbPath, driver: driver, writeDB: writeDB, readDB: readDB}, nil
}

func (r *sqliteRegistry) close() error {
	if r == nil {
		return nil
	}
	var firstErr error
	if r.readDB != nil && r.readDB != r.writeDB {
		firstErr = r.readDB.Close()
	}
	if r.writeDB != nil {
		if err := r.writeDB.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (r *sqliteRegistry) journalMode(ctx context.Context) (string, error) {
	if r == nil || r.readDB == nil {
		return "", errors.New("worktree: registry closed")
	}
	var mode string
	if err := r.readDB.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		return "", err
	}
	return strings.ToLower(strings.TrimSpace(mode)), nil
}

func normalizeWorktreeInfo(fallbackKey string, info Info) (Info, bool) {
	key := cleanAbsPath(info.Path)
	if key == "" {
		key = cleanAbsPath(fallbackKey)
	}
	if key == "" {
		return Info{}, false
	}
	info.Path = key
	if strings.HasPrefix(info.URI, "file://") || strings.TrimSpace(info.URI) == "" {
		info.URI = "file://" + key
	}
	for _, fp := range []*string{&info.RepoRoot, &info.CommonGitDir, &info.ParentWorktree} {
		if *fp != "" {
			*fp = cleanAbsPath(*fp)
		}
	}
	return info, true
}

func worktreeExecArgs(info Info, nowNS int64) []any {
	return []any{
		info.Path, info.RepoRoot, info.CommonGitDir, info.URI, info.Branch, info.BaseCommit,
		info.SnapshotParent, info.ParentWorktree, info.ParentBranch, info.MergedIntoBranch,
		info.MergedCommit, info.MergedChildTip, nowNS,
	}
}

func (r *sqliteRegistry) upsert(ctx context.Context, info Info) error {
	norm, ok := normalizeWorktreeInfo("", info)
	if !ok {
		return nil
	}
	nowNS := time.Now().UTC().UnixNano()
	return retrySQLiteBusy(ctx, func() error {
		_, err := r.writeDB.ExecContext(ctx, upsertWorktreeSQL, worktreeExecArgs(norm, nowNS)...)
		return err
	})
}

func (r *sqliteRegistry) get(ctx context.Context, wtPath string) (Info, bool, error) {
	key := cleanAbsPath(wtPath)
	if key == "" {
		return Info{}, false, nil
	}
	var info Info
	err := retrySQLiteBusy(ctx, func() error {
		return r.readDB.QueryRowContext(ctx, "SELECT "+worktreeCols+" FROM worktrees WHERE path = ?", key).Scan(
			&info.Path, &info.RepoRoot, &info.CommonGitDir, &info.URI, &info.Branch, &info.BaseCommit,
			&info.SnapshotParent, &info.ParentWorktree, &info.ParentBranch, &info.MergedIntoBranch,
			&info.MergedCommit, &info.MergedChildTip,
		)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return Info{}, false, nil
	}
	if err != nil {
		return Info{}, false, err
	}
	return info, true, nil
}

func (r *sqliteRegistry) delete(ctx context.Context, wtPath string) error {
	key := cleanAbsPath(wtPath)
	if key == "" {
		return nil
	}
	return retrySQLiteBusy(ctx, func() error {
		_, err := r.writeDB.ExecContext(ctx, `DELETE FROM worktrees WHERE path = ?`, key)
		return err
	})
}

func (r *sqliteRegistry) children(ctx context.Context, parentWT string) ([]string, error) {
	key := cleanAbsPath(parentWT)
	if key == "" {
		return nil, nil
	}
	var out []string
	err := retrySQLiteBusy(ctx, func() error {
		out = out[:0]
		rows, qErr := r.readDB.QueryContext(ctx, `SELECT path FROM worktrees WHERE parent_worktree = ? ORDER BY path ASC`, key)
		if qErr != nil {
			return qErr
		}
		defer rows.Close()
		for rows.Next() {
			var p string
			if sErr := rows.Scan(&p); sErr != nil {
				return sErr
			}
			out = append(out, p)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (r *sqliteRegistry) count(ctx context.Context) (int, error) {
	var n int
	err := retrySQLiteBusy(ctx, func() error {
		return r.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM worktrees`).Scan(&n)
	})
	return n, err
}

func (r *sqliteRegistry) importLegacyJSON(ctx context.Context, jsonPath string) (int, error) {
	if strings.TrimSpace(jsonPath) == "" {
		return 0, nil
	}
	raw, err := os.ReadFile(jsonPath)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		if rmErr := os.Rename(jsonPath, jsonPath+worktreeMigratedSuffix); rmErr != nil && !os.IsNotExist(rmErr) {
			return 0, rmErr
		}
		return 0, nil
	}
	var mf worktreeMetaFile
	if err := json.Unmarshal(raw, &mf); err != nil {
		return 0, fmt.Errorf("worktree: parse legacy metadata %q: %w", jsonPath, err)
	}
	norm := make(map[string]Info, len(mf.Worktrees))
	for k, info := range mf.Worktrees {
		if n, ok := normalizeWorktreeInfo(k, info); ok {
			if _, exists := norm[n.Path]; !exists || k == n.Path {
				norm[n.Path] = n
			}
		}
	}
	if len(norm) > 0 {
		nowNS := time.Now().UTC().UnixNano()
		if err := retrySQLiteBusy(ctx, func() error {
			tx, txErr := r.writeDB.BeginTx(ctx, nil)
			if txErr != nil {
				return txErr
			}
			defer func() {
				if tx != nil {
					_ = tx.Rollback()
				}
			}()
			stmt, pErr := tx.PrepareContext(ctx, migrateWorktreeSQL)
			if pErr != nil {
				return pErr
			}
			defer stmt.Close()
			for _, info := range norm {
				if _, eErr := stmt.ExecContext(ctx, worktreeExecArgs(info, nowNS)...); eErr != nil {
					return eErr
				}
			}
			if cErr := tx.Commit(); cErr != nil {
				return cErr
			}
			tx = nil
			return nil
		}); err != nil {
			return 0, fmt.Errorf("worktree: migrate legacy metadata to sqlite: %w", err)
		}
	}
	if rmErr := os.Rename(jsonPath, jsonPath+worktreeMigratedSuffix); rmErr != nil && !os.IsNotExist(rmErr) {
		return len(norm), fmt.Errorf("worktree: finalize legacy metadata migration: %w", rmErr)
	}
	return len(norm), nil
}

func isSQLiteBusyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "sqlite_busy") || strings.Contains(msg, "database is locked") || strings.Contains(msg, "database table is locked")
}

func retrySQLiteBusy(ctx context.Context, fn func() error) error {
	var err error
	backoff := 2 * time.Millisecond
	for attempt := 0; attempt < 8; attempt++ {
		if err = fn(); err == nil || !isSQLiteBusyErr(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 32*time.Millisecond)
	}
	return err
}
