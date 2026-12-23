// Package sqliteutil provides strictly read-only SQLite helpers backed by
// database/sql without registering or importing modernc.org/sqlite directly.
package sqliteutil

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"
)

// ErrNoDriver indicates no SQLite database/sql driver has been registered by the caller.
var ErrNoDriver = errors.New("sqliteutil: no SQLite database/sql driver registered")

// DetectDriver returns the registered SQLite driver name, or empty string if none is registered.
func DetectDriver() string {
	registered := sql.Drivers()
	for _, cand := range []string{"sqlite", "sqlite3", "sqlite_wal"} {
		if slices.Contains(registered, cand) {
			return cand
		}
	}
	return ""
}

// FileURI constructs a file:// URI for SQLite with raw query parameters.
func FileURI(dbPath, rawQuery string) (string, error) {
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		return "", fmt.Errorf("sqliteutil: abs path %q: %w", dbPath, err)
	}
	slash := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	return (&url.URL{Scheme: "file", Path: slash, RawQuery: rawQuery}).String(), nil
}

// OpenReadOnly opens an existing SQLite database strictly in read-only query_only mode.
func OpenReadOnly(dbPath string) (*sql.DB, error) {
	trimmed := strings.TrimSpace(dbPath)
	if trimmed == "" {
		return nil, errors.New("sqliteutil: empty db path")
	}
	info, err := os.Stat(trimmed)
	if err != nil {
		return nil, fmt.Errorf("sqliteutil: stat %q: %w", trimmed, err)
	}
	if info.IsDir() {
		return nil, fmt.Errorf("sqliteutil: %q is a directory, expected SQLite file", trimmed)
	}
	driver := DetectDriver()
	if driver == "" {
		return nil, ErrNoDriver
	}

	dsn := trimmed
	if driver == "sqlite" {
		uri, err := FileURI(trimmed, "mode=ro&_pragma=query_only(ON)&_pragma=busy_timeout(5000)")
		if err != nil {
			return nil, err
		}
		dsn = uri
	}

	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, fmt.Errorf("sqliteutil: open %q: %w", trimmed, err)
	}
	db.SetMaxOpenConns(1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, "PRAGMA query_only = ON"); err != nil {
		_ = db.Close()
		// Fallback to immutable=1 only when there is no companion WAL file,
		// e.g. a 0444 non-WAL fixture inside a restricted directory.
		if _, walErr := os.Stat(trimmed + "-wal"); os.IsNotExist(walErr) && driver == "sqlite" {
			immURI, uErr := FileURI(trimmed, "mode=ro&immutable=1&_pragma=query_only(ON)")
			if uErr == nil {
				if immDB, iErr := sql.Open(driver, immURI); iErr == nil {
					immDB.SetMaxOpenConns(1)
					if _, pErr := immDB.ExecContext(ctx, "PRAGMA query_only = ON"); pErr == nil {
						return immDB, nil
					}
					_ = immDB.Close()
				}
			}
		}
		return nil, fmt.Errorf("sqliteutil: verify read-only %q: %w", trimmed, err)
	}
	return db, nil
}

// ListTables returns sorted table names in db.
func ListTables(db *sql.DB) ([]string, error) {
	rows, err := db.Query("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		tables = append(tables, name)
	}
	return tables, rows.Err()
}

// HasTable reports whether table exists in db.
func HasTable(db *sql.DB, table string) (bool, error) {
	var count int
	err := db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name = ?", table).Scan(&count)
	return count > 0, err
}

// TableColumns returns column names in declaration order for table.
func TableColumns(db *sql.DB, table string) ([]string, error) {
	// Quote identifier safely; callers pass fixed internal table names.
	escaped := strings.ReplaceAll(table, `"`, `""`)
	rows, err := db.Query(`PRAGMA table_info("` + escaped + `")`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var cid, notNull, pk int
		var name, colType string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); err != nil {
			return nil, err
		}
		cols = append(cols, name)
	}
	return cols, rows.Err()
}

// QueryMaps executes a read-only SELECT and returns rows as string-keyed maps preserving
// integer/float/string/nil SQLite dynamic column values.
func QueryMaps(db *sql.DB, query string, args ...any) ([]map[string]any, error) {
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0)
	vals := make([]any, len(cols))
	ptrs := make([]any, len(cols))
	for i := range cols {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		m := make(map[string]any, len(cols))
		for i, col := range cols {
			v := vals[i]
			if b, ok := v.([]byte); ok {
				m[col] = string(b)
			} else {
				m[col] = v
			}
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// HasColumn reports whether col exists in cols (case-insensitive).
func HasColumn(cols []string, col string) bool {
	target := strings.ToLower(col)
	for _, c := range cols {
		if strings.ToLower(c) == target {
			return true
		}
	}
	return false
}

// MapKeysSorted returns sorted keys of a map for deterministic reporting.
func MapKeysSorted[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
