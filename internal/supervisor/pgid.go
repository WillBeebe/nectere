package supervisor

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
	_ "modernc.org/sqlite"
)

const (
	pgidSQLiteTimeout = 10 * time.Second
	pgidSchemaSQL     = `
CREATE TABLE IF NOT EXISTS child_procs (
	id TEXT PRIMARY KEY,
	kind TEXT NOT NULL,
	owner_pid INTEGER NOT NULL,
	pgid INTEGER NOT NULL,
	start_ts_unix INTEGER NOT NULL,
	workspace_dir TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_child_procs_pgid ON child_procs(pgid);
CREATE INDEX IF NOT EXISTS idx_child_procs_owner ON child_procs(owner_pid);`

	upsertChildProcSQL = `
INSERT INTO child_procs (id, kind, owner_pid, pgid, start_ts_unix, workspace_dir)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
	kind = excluded.kind,
	owner_pid = excluded.owner_pid,
	pgid = excluded.pgid,
	start_ts_unix = excluded.start_ts_unix,
	workspace_dir = excluded.workspace_dir;`
)

// DefaultPGIDReapGrace is the default grace wait between SIGTERM and SIGKILL
// when reaping orphaned child process groups at boot.
const DefaultPGIDReapGrace = 2 * time.Second

// ChildProcRecord mirrors one row in the SQLite child_procs table.
type ChildProcRecord struct {
	ID           string `json:"id"`
	Kind         string `json:"kind"`
	OwnerPID     int    `json:"owner_pid"`
	PGID         int    `json:"pgid"`
	StartTSUnix  int64  `json:"start_ts_unix"`
	WorkspaceDir string `json:"workspace_dir"`
}

// ReapOptions configures safe boot orphan PGID reaping.
type ReapOptions struct {
	GracePeriod time.Duration
	SelfPID     int
	SelfPGID    int
	SelfSID     int
	// VerifyProc is an optional caller safety check before signaling a PGID.
	// Returning false causes ReapOrphanPGIDs to skip signaling and mark the record SkippedSafety.
	VerifyProc func(rec ChildProcRecord) bool

	// Internal OS hooks overridable in tests.
	isPIDAlive       func(pid int) bool
	isPGIDAlive      func(pgid int) bool
	pgidMinStartUnix func(pgid int) (int64, bool)
	signalPGID       func(pgid int, sig syscall.Signal) error
}

// ReapReport summarizes the actions taken by ReapOrphanPGIDs.
type ReapReport struct {
	Checked          int               `json:"checked"`
	Reaped           []ChildProcRecord `json:"reaped,omitempty"`
	PrunedDead       []ChildProcRecord `json:"pruned_dead,omitempty"`
	SkippedLiveOwner []ChildProcRecord `json:"skipped_live_owner,omitempty"`
	SkippedSafety    []ChildProcRecord `json:"skipped_safety,omitempty"`
	Errors           []string          `json:"errors,omitempty"`
}

// PGIDStore persists active child process groups in a SQLite WAL database
// so orphaned child process groups can be safely reaped after a supervisor crash.
type PGIDStore struct {
	dbPath  string
	writeDB *sql.DB
	readDB  *sql.DB

	mu     sync.RWMutex
	closed bool
}

// OpenPGIDStore opens or initializes a SQLite WAL database at dbPath for child_procs tracking.
// Refuses symlinks along dbPath to uphold data directory symlink hygiene.
func OpenPGIDStore(dbPath string) (*PGIDStore, error) {
	dbPath = strings.TrimSpace(dbPath)
	if dbPath == "" {
		return nil, errors.New("supervisor: pgid dbPath is required")
	}
	absPath, err := filepath.Abs(filepath.Clean(dbPath))
	if err != nil {
		return nil, fmt.Errorf("supervisor: resolve pgid dbPath %q: %w", dbPath, err)
	}
	if err := ensureNoSymlinkPath(absPath); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(absPath), 0o700); err != nil {
		return nil, fmt.Errorf("supervisor: mkdir pgid db dir: %w", err)
	}
	// Check sidecar WAL/SHM paths are not symlinks either.
	for _, suffix := range []string{"", "-wal", "-shm"} {
		if info, lerr := os.Lstat(absPath + suffix); lerr == nil {
			if info.Mode()&os.ModeSymlink != 0 {
				return nil, fmt.Errorf("supervisor: refused symlink at %q", absPath+suffix)
			}
		} else if !errors.Is(lerr, os.ErrNotExist) {
			return nil, fmt.Errorf("supervisor: lstat %q: %w", absPath+suffix, lerr)
		}
	}

	writeDSN, err := sqliteFileURI(absPath, "_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-2000)")
	if err != nil {
		return nil, err
	}
	readDSN, err := sqliteFileURI(absPath, "mode=ro&_pragma=busy_timeout(5000)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-2000)&_pragma=query_only(ON)")
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), pgidSQLiteTimeout)
	defer cancel()

	writeDB, err := openPGIDDB(ctx, "writeDB", writeDSN, 1)
	if err != nil {
		return nil, err
	}
	if err := retryPGIDBusy(ctx, func() error {
		_, execErr := writeDB.ExecContext(ctx, pgidSchemaSQL)
		return execErr
	}); err != nil {
		_ = writeDB.Close()
		return nil, fmt.Errorf("supervisor: init child_procs schema: %w", err)
	}
	_ = os.Chmod(absPath, 0o600)

	readDB, err := openPGIDDB(ctx, "readDB", readDSN, 4)
	if err != nil {
		_ = writeDB.Close()
		return nil, err
	}
	store := &PGIDStore{
		dbPath:  absPath,
		writeDB: writeDB,
		readDB:  readDB,
	}
	mode, err := store.JournalMode(ctx)
	if err != nil || !strings.EqualFold(mode, "wal") {
		_ = store.Close()
		if err != nil {
			return nil, fmt.Errorf("supervisor: verify WAL journal_mode: %w", err)
		}
		return nil, fmt.Errorf("supervisor: expected WAL journal_mode, got %q", mode)
	}
	return store, nil
}

func openPGIDDB(ctx context.Context, role, dsn string, maxConns int) (*sql.DB, error) {
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("supervisor: open %s: %w", role, err)
	}
	db.SetMaxOpenConns(maxConns)
	db.SetMaxIdleConns(maxConns)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("supervisor: ping %s: %w", role, err)
	}
	return db, nil
}

func sqliteFileURI(dbPath, rawQuery string) (string, error) {
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		return "", fmt.Errorf("supervisor: abs sqlite path %q: %w", dbPath, err)
	}
	slash := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	return (&url.URL{Scheme: "file", Path: slash, RawQuery: rawQuery}).String(), nil
}

func isSQLiteBusyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "sqlite_busy") ||
		strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "database table is locked")
}

func retryPGIDBusy(ctx context.Context, fn func() error) error {
	var err error
	backoff := 10 * time.Millisecond
	for attempt := 0; attempt < 10; attempt++ {
		if err = fn(); err == nil || !isSQLiteBusyErr(err) {
			return err
		}
		if ctx.Err() != nil {
			return err
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return err
		case <-timer.C:
		}
		if backoff < 100*time.Millisecond {
			backoff *= 2
		}
	}
	return err
}

// Close closes the underlying SQLite read and write connection pools.
func (s *PGIDStore) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	readDB, writeDB := s.readDB, s.writeDB
	s.readDB, s.writeDB = nil, nil
	s.mu.Unlock()

	var firstErr error
	if readDB != nil && readDB != writeDB {
		firstErr = readDB.Close()
	}
	if writeDB != nil {
		if err := writeDB.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// DBPath returns the canonical filesystem path of the SQLite database.
func (s *PGIDStore) DBPath() string {
	if s == nil {
		return ""
	}
	return s.dbPath
}

func (s *PGIDStore) dbs() (writeDB, readDB *sql.DB, err error) {
	if s == nil {
		return nil, nil, errors.New("supervisor: nil PGIDStore")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed || s.writeDB == nil || s.readDB == nil {
		return nil, nil, errors.New("supervisor: PGIDStore closed")
	}
	return s.writeDB, s.readDB, nil
}

// JournalMode returns the SQLite PRAGMA journal_mode (expected "wal").
func (s *PGIDStore) JournalMode(ctx context.Context) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	_, readDB, err := s.dbs()
	if err != nil {
		return "", err
	}
	var mode string
	if err := readDB.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		return "", err
	}
	return mode, nil
}

// Upsert records or updates an active supervised child process group entry.
func (s *PGIDStore) Upsert(ctx context.Context, rec ChildProcRecord) error {
	if ctx == nil {
		ctx = context.Background()
	}
	rec.ID = strings.TrimSpace(rec.ID)
	if rec.ID == "" {
		return errors.New("supervisor: ChildProcRecord ID is required")
	}
	if rec.PGID <= 0 {
		return fmt.Errorf("supervisor: invalid PGID %d for %q", rec.PGID, rec.ID)
	}
	if rec.Kind == "" {
		rec.Kind = "proc"
	}
	if rec.OwnerPID <= 0 {
		rec.OwnerPID = os.Getpid()
	}
	if rec.StartTSUnix <= 0 {
		rec.StartTSUnix = time.Now().Unix()
	}
	writeDB, _, err := s.dbs()
	if err != nil {
		return err
	}
	return retryPGIDBusy(ctx, func() error {
		_, execErr := writeDB.ExecContext(ctx, upsertChildProcSQL,
			rec.ID, rec.Kind, rec.OwnerPID, rec.PGID, rec.StartTSUnix, rec.WorkspaceDir)
		return execErr
	})
}

// Get retrieves a ChildProcRecord by id.
func (s *PGIDStore) Get(ctx context.Context, id string) (ChildProcRecord, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	_, readDB, err := s.dbs()
	if err != nil {
		return ChildProcRecord{}, false, err
	}
	var rec ChildProcRecord
	row := readDB.QueryRowContext(ctx,
		`SELECT id, kind, owner_pid, pgid, start_ts_unix, workspace_dir FROM child_procs WHERE id = ?`, id)
	if err := row.Scan(&rec.ID, &rec.Kind, &rec.OwnerPID, &rec.PGID, &rec.StartTSUnix, &rec.WorkspaceDir); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ChildProcRecord{}, false, nil
		}
		return ChildProcRecord{}, false, err
	}
	return rec, true, nil
}

// List returns all rows currently recorded in child_procs ordered by id.
func (s *PGIDStore) List(ctx context.Context) ([]ChildProcRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	_, readDB, err := s.dbs()
	if err != nil {
		return nil, err
	}
	rows, err := readDB.QueryContext(ctx,
		`SELECT id, kind, owner_pid, pgid, start_ts_unix, workspace_dir FROM child_procs ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ChildProcRecord
	for rows.Next() {
		var rec ChildProcRecord
		if err := rows.Scan(&rec.ID, &rec.Kind, &rec.OwnerPID, &rec.PGID, &rec.StartTSUnix, &rec.WorkspaceDir); err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// Delete removes a child_procs row by id.
func (s *PGIDStore) Delete(ctx context.Context, id string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	writeDB, _, err := s.dbs()
	if err != nil {
		return err
	}
	return retryPGIDBusy(ctx, func() error {
		_, execErr := writeDB.ExecContext(ctx, `DELETE FROM child_procs WHERE id = ?`, id)
		return execErr
	})
}

// DeleteByPGID removes all child_procs rows matching pgid.
func (s *PGIDStore) DeleteByPGID(ctx context.Context, pgid int) error {
	if ctx == nil {
		ctx = context.Background()
	}
	writeDB, _, err := s.dbs()
	if err != nil {
		return err
	}
	return retryPGIDBusy(ctx, func() error {
		_, execErr := writeDB.ExecContext(ctx, `DELETE FROM child_procs WHERE pgid = ?`, pgid)
		return execErr
	})
}

// ReapOrphanPGIDs inspects persisted child_procs rows on boot and safely terminates
// orphaned process groups while refusing to kill live sibling supervisors, self
// PGID/SID, or OS-recycled PID/PGIDs.
func (s *PGIDStore) ReapOrphanPGIDs(ctx context.Context, opts ReapOptions) (ReapReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	records, err := s.List(ctx)
	if err != nil {
		return ReapReport{}, err
	}

	if opts.GracePeriod <= 0 {
		opts.GracePeriod = DefaultPGIDReapGrace
	}
	if opts.SelfPID <= 0 {
		opts.SelfPID = os.Getpid()
	}
	if opts.SelfPGID <= 0 {
		if pg, gerr := syscall.Getpgid(0); gerr == nil {
			opts.SelfPGID = pg
		}
	}
	if opts.SelfSID <= 0 {
		if sid, serr := unix.Getsid(0); serr == nil {
			opts.SelfSID = sid
		}
	}
	isPIDAlive := opts.isPIDAlive
	if isPIDAlive == nil {
		isPIDAlive = isProcessAliveOS
	}
	isPGIDAlive := opts.isPGIDAlive
	if isPGIDAlive == nil {
		isPGIDAlive = isPGIDAliveOS
	}
	pgidMinStartUnix := opts.pgidMinStartUnix
	if pgidMinStartUnix == nil {
		pgidMinStartUnix = linuxPGIDMinStartUnix
	}
	signalPGID := opts.signalPGID
	if signalPGID == nil {
		signalPGID = func(pgid int, sig syscall.Signal) error {
			return syscall.Kill(-pgid, sig)
		}
	}

	report := ReapReport{Checked: len(records)}
	for _, rec := range records {
		if ctx.Err() != nil {
			report.Errors = append(report.Errors, ctx.Err().Error())
			break
		}

		// Guard 1: never touch PID/PGID <= 1 or self PID/PGID/SID.
		if rec.PGID <= 1 || rec.PGID == opts.SelfPID || rec.PGID == opts.SelfPGID || rec.PGID == opts.SelfSID {
			report.SkippedSafety = append(report.SkippedSafety, rec)
			_ = s.Delete(ctx, rec.ID)
			continue
		}

		// Guard 2: if a different owner supervisor PID is still alive, do not steal/kill its children.
		if rec.OwnerPID > 0 && rec.OwnerPID != opts.SelfPID && isPIDAlive(rec.OwnerPID) {
			report.SkippedLiveOwner = append(report.SkippedLiveOwner, rec)
			continue
		}

		// Guard 3: if process group is already dead, prune stale DB record cleanly.
		if !isPGIDAlive(rec.PGID) {
			if derr := s.Delete(ctx, rec.ID); derr != nil {
				report.Errors = append(report.Errors, fmt.Sprintf("delete dead %q: %v", rec.ID, derr))
			} else {
				report.PrunedDead = append(report.PrunedDead, rec)
			}
			continue
		}

		// Guard 4: protect against OS PID/PGID reuse by checking kernel start timestamp when available.
		if rec.StartTSUnix > 0 {
			if actualStart, ok := pgidMinStartUnix(rec.PGID); ok {
				if actualStart > rec.StartTSUnix+60 || actualStart < rec.StartTSUnix-300 {
					report.SkippedSafety = append(report.SkippedSafety, rec)
					_ = s.Delete(ctx, rec.ID)
					continue
				}
			}
		}

		// Guard 5: optional caller predicate.
		if opts.VerifyProc != nil && !opts.VerifyProc(rec) {
			report.SkippedSafety = append(report.SkippedSafety, rec)
			_ = s.Delete(ctx, rec.ID)
			continue
		}

		// Confirmed orphan PGID: SIGTERM -> GracePeriod -> SIGKILL -> prune row.
		if err := signalPGID(rec.PGID, syscall.SIGTERM); err != nil && !errors.Is(err, syscall.ESRCH) {
			report.Errors = append(report.Errors, fmt.Sprintf("SIGTERM -%d (%s): %v", rec.PGID, rec.ID, err))
			continue
		}

		if waitPGIDExit(ctx, rec.PGID, opts.GracePeriod, isPGIDAlive) {
			if derr := s.Delete(ctx, rec.ID); derr != nil {
				report.Errors = append(report.Errors, fmt.Sprintf("delete reaped %q: %v", rec.ID, derr))
			} else {
				report.Reaped = append(report.Reaped, rec)
			}
			continue
		}

		if err := signalPGID(rec.PGID, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			report.Errors = append(report.Errors, fmt.Sprintf("SIGKILL -%d (%s): %v", rec.PGID, rec.ID, err))
			continue
		}
		waitPGIDExit(ctx, rec.PGID, 500*time.Millisecond, isPGIDAlive)
		if derr := s.Delete(ctx, rec.ID); derr != nil {
			report.Errors = append(report.Errors, fmt.Sprintf("delete killed %q: %v", rec.ID, derr))
		} else {
			report.Reaped = append(report.Reaped, rec)
		}
	}
	return report, nil
}

func waitPGIDExit(ctx context.Context, pgid int, timeout time.Duration, isPGIDAlive func(int) bool) bool {
	deadline := time.Now().Add(timeout)
	for {
		if !isPGIDAlive(pgid) {
			return true
		}
		if ctx.Err() != nil || time.Now().After(deadline) {
			return !isPGIDAlive(pgid)
		}
		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return !isPGIDAlive(pgid)
		case <-timer.C:
		}
	}
}

func isProcessAliveOS(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func isPGIDAliveOS(pgid int) bool {
	if pgid <= 0 {
		return false
	}
	err := syscall.Kill(-pgid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// linuxPGIDMinStartUnix inspects /proc/<pid>/stat on Linux to estimate the oldest
// start timestamp (Unix seconds) among live processes belonging to pgid.
func linuxPGIDMinStartUnix(pgid int) (int64, bool) {
	btime, ok := readProcBootTimeUnix()
	if !ok {
		return 0, false
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0, false
	}
	var minStart int64
	found := false
	for _, ent := range entries {
		name := ent.Name()
		if !ent.IsDir() || !isASCIIAllDigits(name) {
			continue
		}
		pidPGID, startTicks, ok := readProcStatPGIDAndStart("/proc/" + name + "/stat")
		if !ok || pidPGID != pgid {
			continue
		}
		// Linux /proc/<pid>/stat starttime is always reported in USER_HZ (100 ticks/sec).
		startUnix := btime + int64(startTicks/100)
		if !found || startUnix < minStart {
			minStart = startUnix
			found = true
		}
	}
	return minStart, found
}

func readProcBootTimeUnix() (int64, bool) {
	raw, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, false
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "btime ") {
			v, err := strconv.ParseInt(strings.TrimSpace(strings.TrimPrefix(line, "btime ")), 10, 64)
			if err == nil && v > 0 {
				return v, true
			}
		}
	}
	return 0, false
}

func readProcStatPGIDAndStart(statPath string) (pgid int, startTicks uint64, ok bool) {
	raw, err := os.ReadFile(statPath)
	if err != nil {
		return 0, 0, false
	}
	line := string(raw)
	rparen := strings.LastIndexByte(line, ')')
	if rparen < 0 || rparen+2 >= len(line) {
		return 0, 0, false
	}
	fields := strings.Fields(line[rparen+2:])
	// Field 3 (state) is index 0: field 5 (pgrp) = index 2, field 22 (starttime) = index 19.
	if len(fields) <= 19 {
		return 0, 0, false
	}
	pg, err := strconv.Atoi(fields[2])
	if err != nil || pg <= 0 {
		return 0, 0, false
	}
	ticks, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return pg, ticks, true
}

func isASCIIAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// ensureNoSymlinkPath checks that path (if existing) and existing ancestor dirs are not symlinks.
// Note: allows OS symlinks on well-known system roots like /tmp or /var -> /private/var on macOS,
// checking the leaf and its immediate parent directory directly.
func ensureNoSymlinkPath(absPath string) error {
	clean := filepath.Clean(absPath)
	for _, p := range []string{clean, filepath.Dir(clean)} {
		info, err := os.Lstat(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return fmt.Errorf("supervisor: lstat %q: %w", p, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("supervisor: refused symlink path %q", p)
		}
	}
	return nil
}

// VerifyNoDataDirSymlinks verifies that dataDir contains zero symlinks outside
// releasesDir (if releasesDir resides inside dataDir).
func VerifyNoDataDirSymlinks(dataDir, releasesDir string) error {
	dataDir = strings.TrimSpace(dataDir)
	if dataDir == "" {
		return nil
	}
	absData, err := filepath.Abs(filepath.Clean(dataDir))
	if err != nil {
		return fmt.Errorf("supervisor: resolve dataDir %q: %w", dataDir, err)
	}
	info, err := os.Lstat(absData)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("supervisor: lstat dataDir %q: %w", absData, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("supervisor: dataDir %q must not be a symlink", absData)
	}
	var absReleases string
	if strings.TrimSpace(releasesDir) != "" {
		if ar, rerr := filepath.Abs(filepath.Clean(releasesDir)); rerr == nil {
			absReleases = ar
		}
	}
	return filepath.WalkDir(absData, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if absReleases != "" && p == absReleases {
			return filepath.SkipDir
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("supervisor: forbidden symlink inside dataDir: %q", p)
		}
		return nil
	})
}
