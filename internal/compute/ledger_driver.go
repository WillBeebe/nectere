package compute

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

type fileIdentity struct {
	dev uint64
	ino uint64
}

func resolveAndAcquireSoleLock(path string) (string, fileIdentity, *os.File, *os.File, error) {
	absPath, err := filepath.Abs(filepath.Clean(path))
	if err != nil {
		return "", fileIdentity{}, nil, nil, fmt.Errorf("resolve ledger path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(absPath), 0o700); err != nil {
		return "", fileIdentity{}, nil, nil, fmt.Errorf("create ledger directory: %w", err)
	}

	activeLedgerMu.Lock()
	defer activeLedgerMu.Unlock()

	// Never open and close a probe descriptor for a live SQLite inode.
	// POSIX record locks can be dropped by closing any descriptor in the
	// same process, even one opened through a symlink to this database.
	var st unix.Stat_t
	if err := unix.Stat(absPath, &st); errors.Is(err, unix.ENOENT) {
		// A dangling symlink may intentionally name a new database. Only
		// materialize it if the target does not yet exist.
		f, err := os.OpenFile(absPath, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return "", fileIdentity{}, nil, nil, fmt.Errorf("create ledger file: %w", err)
		}
		if err := errors.Join(unix.Fstat(int(f.Fd()), &st), f.Close()); err != nil {
			return "", fileIdentity{}, nil, nil, fmt.Errorf("stat new ledger: %w", err)
		}
	} else if err != nil {
		return "", fileIdentity{}, nil, nil, fmt.Errorf("stat ledger file: %w", err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return "", fileIdentity{}, nil, nil, fmt.Errorf("%w: ledger path must resolve to a regular file", ErrInvalidConfig)
	}
	if st.Nlink != 1 {
		return "", fileIdentity{}, nil, nil, fmt.Errorf("%w: %s has link count %d", ErrHardlinkRejected, absPath, st.Nlink)
	}

	fid := fileIdentity{dev: uint64(st.Dev), ino: uint64(st.Ino)}
	if _, held := activeLedgerInos[fid]; held {
		return "", fileIdentity{}, nil, nil, fmt.Errorf("%w: %s", ErrLedgerLocked, absPath)
	}

	realPath, err := filepath.EvalSymlinks(absPath)
	if err != nil {
		return "", fileIdentity{}, nil, nil, fmt.Errorf("resolve ledger real path: %w", err)
	}
	if !utf8.ValidString(realPath) {
		return "", fileIdentity{}, nil, nil, fmt.Errorf("%w: resolved path is not valid UTF-8", ErrInvalidConfig)
	}

	// Acquire a non-unlinkable primary BSD flock that survives BOTH ordinary
	// os.ReadFile(realDB) descriptor closure AND unlinking the .lock sidecar:
	//   - On Linux: BSD flock(2) is independent of SQLite's POSIX fcntl(2) locks,
	//     so we hold LOCK_EX directly on the database file's own inode.
	//   - On Darwin/BSD: flock(2) on the database file conflicts with SQLite's
	//     fcntl(2) locks, so we hold LOCK_EX on the canonical parent directory
	//     containing realPath (which cannot be unlinked while realPath exists).
	primaryLock, err := acquirePrimaryFlock(realPath, fid)
	if err != nil {
		return "", fileIdentity{}, nil, nil, err
	}

	// Acquire defense-in-depth BSD flock on canonical realPath + ".lock" with
	// O_NOFOLLOW and verify the locked fd matches lockPath.
	lockPath := realPath + ".lock"
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		_ = unix.Flock(int(primaryLock.Fd()), unix.LOCK_UN)
		_ = primaryLock.Close()
		return "", fileIdentity{}, nil, nil, fmt.Errorf("open ledger lock file: %w", err)
	}
	if err := unix.Flock(int(lockFile.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = lockFile.Close()
		_ = unix.Flock(int(primaryLock.Fd()), unix.LOCK_UN)
		_ = primaryLock.Close()
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return "", fileIdentity{}, nil, nil, fmt.Errorf("%w: %s", ErrLedgerLocked, realPath)
		}
		return "", fileIdentity{}, nil, nil, fmt.Errorf("lock ledger file: %w", err)
	}
	var lockFdSt, lockPathSt unix.Stat_t
	if err := unix.Fstat(int(lockFile.Fd()), &lockFdSt); err != nil {
		_ = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN)
		_ = lockFile.Close()
		_ = unix.Flock(int(primaryLock.Fd()), unix.LOCK_UN)
		_ = primaryLock.Close()
		return "", fileIdentity{}, nil, nil, fmt.Errorf("stat ledger lock fd: %w", err)
	}
	if err := unix.Stat(lockPath, &lockPathSt); err != nil || lockFdSt.Dev != lockPathSt.Dev || lockFdSt.Ino != lockPathSt.Ino {
		_ = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN)
		_ = lockFile.Close()
		_ = unix.Flock(int(primaryLock.Fd()), unix.LOCK_UN)
		_ = primaryLock.Close()
		return "", fileIdentity{}, nil, nil, fmt.Errorf("%w: lock sidecar replaced during open", ErrLedgerLocked)
	}

	// Re-stat realPath AFTER acquiring both locks to close TOCTOU symlink swaps
	// or hardlink races between initial stat and lock acquisition.
	if err := verifySingleLinkAndIdentity(realPath, fid); err != nil {
		_ = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN)
		_ = lockFile.Close()
		_ = unix.Flock(int(primaryLock.Fd()), unix.LOCK_UN)
		_ = primaryLock.Close()
		return "", fileIdentity{}, nil, nil, err
	}

	activeLedgerInos[fid] = struct{}{}
	return realPath, fid, primaryLock, lockFile, nil
}

func acquirePrimaryFlock(realPath string, fid fileIdentity) (*os.File, error) {
	if runtime.GOOS == "linux" {
		f, err := os.OpenFile(realPath, os.O_RDWR|unix.O_NOFOLLOW, 0o600)
		if err != nil {
			return nil, fmt.Errorf("open ledger database for inode flock: %w", err)
		}
		var st unix.Stat_t
		if err := unix.Fstat(int(f.Fd()), &st); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("stat ledger database fd: %w", err)
		}
		if st.Mode&unix.S_IFMT != unix.S_IFREG || uint64(st.Dev) != fid.dev || uint64(st.Ino) != fid.ino {
			_ = f.Close()
			return nil, fmt.Errorf("%w: ledger database identity changed before lock", ErrLedgerLocked)
		}
		if st.Nlink != 1 {
			_ = f.Close()
			return nil, fmt.Errorf("%w: %s has link count %d", ErrHardlinkRejected, realPath, st.Nlink)
		}
		if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
			_ = f.Close()
			if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
				return nil, fmt.Errorf("%w: %s", ErrLedgerLocked, realPath)
			}
			return nil, fmt.Errorf("flock ledger database inode: %w", err)
		}
		return f, nil
	}

	// Darwin / BSD: lock the canonical parent directory vnode via BSD flock(2).
	// The parent directory cannot be unlinked while realPath resides in it, and
	// BSD flock is per-open-file-description so os.ReadFile(realPath) cannot drop it.
	dirPath := filepath.Dir(realPath)
	dirFile, err := os.Open(dirPath)
	if err != nil {
		return nil, fmt.Errorf("open ledger parent directory for flock: %w", err)
	}
	var dirFdSt unix.Stat_t
	if err := unix.Fstat(int(dirFile.Fd()), &dirFdSt); err != nil {
		_ = dirFile.Close()
		return nil, fmt.Errorf("stat ledger parent directory fd: %w", err)
	}
	if dirFdSt.Mode&unix.S_IFMT != unix.S_IFDIR {
		_ = dirFile.Close()
		return nil, fmt.Errorf("%w: ledger parent path is not a directory", ErrInvalidConfig)
	}
	if err := unix.Flock(int(dirFile.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = dirFile.Close()
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return nil, fmt.Errorf("%w: %s", ErrLedgerLocked, realPath)
		}
		return nil, fmt.Errorf("flock ledger parent directory: %w", err)
	}
	var dirPathSt unix.Stat_t
	if err := unix.Stat(dirPath, &dirPathSt); err != nil || dirFdSt.Dev != dirPathSt.Dev || dirFdSt.Ino != dirPathSt.Ino {
		_ = unix.Flock(int(dirFile.Fd()), unix.LOCK_UN)
		_ = dirFile.Close()
		return nil, fmt.Errorf("%w: ledger parent directory changed during lock", ErrLedgerLocked)
	}
	return dirFile, nil
}

func verifySingleLinkAndIdentity(realPath string, fid fileIdentity) error {
	var realSt unix.Stat_t
	if err := unix.Stat(realPath, &realSt); err != nil {
		return fmt.Errorf("stat resolved ledger path: %w", err)
	}
	if realSt.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("%w: resolved path is not a regular file", ErrInvalidConfig)
	}
	if realSt.Nlink != 1 {
		return fmt.Errorf("%w: %s has link count %d", ErrHardlinkRejected, realPath, realSt.Nlink)
	}
	if uint64(realSt.Dev) != fid.dev || uint64(realSt.Ino) != fid.ino {
		return fmt.Errorf("%w: ledger path identity changed during open", ErrLedgerLocked)
	}
	return nil
}

func isSQLiteBusyError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "sqlite_busy") ||
		strings.Contains(msg, "database table is locked")
}

func hasExistingSchema(ctx context.Context, db *sql.DB) (bool, error) {
	var tableCount int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'`,
	).Scan(&tableCount); err != nil {
		return false, err
	}
	var schemaVersion int
	if err := db.QueryRowContext(ctx, `PRAGMA schema_version`).Scan(&schemaVersion); err != nil {
		return false, err
	}
	return tableCount > 0 || schemaVersion > 0, nil
}

func contextErr(ctx context.Context, err error) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return nil
}

type sqlRowIter interface {
	rowScanner
	Next() bool
	Err() error
	Close() error
}

type sqlTxRunner interface {
	QueryContext(ctx context.Context, query string, args ...any) (sqlRowIter, error)
	QueryRowContext(ctx context.Context, query string, args ...any) rowScanner
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

type stdSQLTx struct {
	tx *sql.Tx
}

func (t stdSQLTx) QueryContext(ctx context.Context, query string, args ...any) (sqlRowIter, error) {
	return t.tx.QueryContext(ctx, query, args...)
}

func (t stdSQLTx) QueryRowContext(ctx context.Context, query string, args ...any) rowScanner {
	return t.tx.QueryRowContext(ctx, query, args...)
}

func (t stdSQLTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return t.tx.ExecContext(ctx, query, args...)
}

type ledgerConnector struct {
	base   driver.Connector
	ledger *Ledger
}

func (lc *ledgerConnector) Connect(ctx context.Context) (driver.Conn, error) {
	c, err := lc.base.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &ledgerConn{base: c, ledger: lc.ledger}, nil
}

func (lc *ledgerConnector) Driver() driver.Driver {
	return lc.base.Driver()
}

type ledgerConn struct {
	base   driver.Conn
	ledger *Ledger
	openTx atomic.Pointer[ledgerTx]
}

func (l *Ledger) beginDBOp() error {
	l.dbMu.Lock()
	if l.dbClosing {
		l.dbMu.Unlock()
		return ErrLedgerClosed
	}
	l.activeOps.Add(1)
	l.dbMu.Unlock()
	return nil
}

func (l *Ledger) endDBOp() {
	l.activeOps.Done()
}

var (
	_ driver.Conn               = (*ledgerConn)(nil)
	_ driver.ConnBeginTx        = (*ledgerConn)(nil)
	_ driver.ConnPrepareContext = (*ledgerConn)(nil)
	_ driver.ExecerContext      = (*ledgerConn)(nil)
	_ driver.QueryerContext     = (*ledgerConn)(nil)
	_ driver.Pinger             = (*ledgerConn)(nil)
	_ driver.SessionResetter    = (*ledgerConn)(nil)
	_ driver.Validator          = (*ledgerConn)(nil)
	_ driver.NamedValueChecker  = (*ledgerConn)(nil)
)

func (c *ledgerConn) Unwrap() driver.Conn {
	return c.base
}

func (l *Ledger) isDBClosing() bool {
	l.dbMu.Lock()
	closing := l.dbClosing
	l.dbMu.Unlock()
	return closing
}

func (c *ledgerConn) Prepare(query string) (driver.Stmt, error) {
	if c.openTx.Load() == nil && c.ledger.isDBClosing() {
		return nil, ErrLedgerClosed
	}
	return c.base.Prepare(query)
}

func (c *ledgerConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if c.openTx.Load() == nil && c.ledger.isDBClosing() {
		return nil, ErrLedgerClosed
	}
	if p, ok := c.base.(driver.ConnPrepareContext); ok {
		return p.PrepareContext(ctx, query)
	}
	return c.base.Prepare(query)
}

func (c *ledgerConn) Close() error {
	if lt := c.openTx.Swap(nil); lt != nil {
		lt.finish()
	}
	return c.base.Close()
}

func (c *ledgerConn) Begin() (driver.Tx, error) {
	if err := c.ledger.beginDBOp(); err != nil {
		return nil, err
	}
	tx, err := c.base.Begin()
	if err != nil {
		c.ledger.endDBOp()
		return nil, err
	}
	lt := &ledgerTx{base: tx, conn: c, ctx: context.Background()}
	c.openTx.Store(lt)
	return lt, nil
}

func (c *ledgerConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := c.ledger.beginDBOp(); err != nil {
		return nil, err
	}
	var (
		tx  driver.Tx
		err error
	)
	if bt, ok := c.base.(driver.ConnBeginTx); ok {
		tx, err = bt.BeginTx(ctx, opts)
	} else {
		tx, err = c.base.Begin()
	}
	if err != nil {
		c.ledger.endDBOp()
		return nil, err
	}
	lt := &ledgerTx{base: tx, conn: c, ctx: ctx, readOnly: opts.ReadOnly}
	c.openTx.Store(lt)
	return lt, nil
}

func (c *ledgerConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	standalone := c.openTx.Load() == nil
	if standalone {
		if err := c.ledger.beginDBOp(); err != nil {
			return nil, err
		}
		defer c.ledger.endDBOp()
	}
	if ec, ok := c.base.(driver.ExecerContext); ok {
		return ec.ExecContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (c *ledgerConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if qc, ok := c.base.(driver.QueryerContext); ok {
		return qc.QueryContext(ctx, query, args)
	}
	return nil, driver.ErrSkip
}

func (c *ledgerConn) Ping(ctx context.Context) error {
	if p, ok := c.base.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

func (c *ledgerConn) ResetSession(ctx context.Context) error {
	if r, ok := c.base.(driver.SessionResetter); ok {
		return r.ResetSession(ctx)
	}
	return nil
}

func (c *ledgerConn) IsValid() bool {
	if v, ok := c.base.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

func (c *ledgerConn) CheckNamedValue(nv *driver.NamedValue) error {
	if nvc, ok := c.base.(driver.NamedValueChecker); ok {
		return nvc.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}

type ledgerTx struct {
	base     driver.Tx
	conn     *ledgerConn
	ctx      context.Context
	readOnly bool
	doneOnce sync.Once
}

func (t *ledgerTx) finish() {
	t.conn.openTx.CompareAndSwap(t, nil)
	t.doneOnce.Do(t.conn.ledger.endDBOp)
}

func (t *ledgerTx) Commit() error {
	defer t.finish()
	if !t.readOnly && t.conn.ledger.quotaSyncArmed.Load() {
		ctx := t.ctx
		if ctx == nil {
			ctx = context.Background()
		}
		if err := t.conn.ledger.sealPendingPaidBaselinesOnConn(ctx, t.conn.base); err != nil {
			_ = t.base.Rollback()
			return err
		}
	}
	return t.base.Commit()
}

func (t *ledgerTx) Rollback() error {
	defer t.finish()
	return t.base.Rollback()
}

// sealPendingPaidBaselinesOnConn runs inside an open write transaction on the
// Ledger's single SQLite connection immediately before COMMIT. When a
// transaction (such as RefreshQuota updating delayed observations on l.DB())
// raises any quota_reservations.base_used above the sealed
// decisions.paid_base_used_floor, this verifies the full ledger state and
// ratchets & re-seals decisions.record_seal + ledger_meta.state_digest +
// meta_seal atomically in that same SQLite transaction. It reads only
// immutable Ledger identity/key fields and never acquires l.mu.
func (l *Ledger) sealPendingPaidBaselinesOnConn(ctx context.Context, conn driver.Conn) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dtx := driverSQLTx{conn: conn}
	var hasPending int64
	if err := dtx.QueryRowContext(ctx, `
		SELECT EXISTS(
			SELECT 1
			FROM quota_reservations qr
			JOIN decisions d ON d.request_id = qr.reservation_id
			WHERE typeof(qr.reservation_id) = 'text'
			  AND typeof(qr.base_used) = 'integer'
			  AND typeof(d.request_id) = 'text'
			  AND typeof(d.paid_base_used_floor) = 'integer'
			  AND qr.base_used > d.paid_base_used_floor
		)
	`).Scan(&hasPending); err != nil {
		if cerr := contextErr(ctx, err); cerr != nil {
			return cerr
		}
		return fmt.Errorf("check pending paid baseline ratchets: %w", err)
	}
	if hasPending == 0 {
		return nil
	}
	records, charges, lastFence, ratchets, err := l.loadVerifiedStateOnTx(ctx, dtx, true)
	if err != nil {
		return err
	}
	if len(ratchets) == 0 {
		return nil
	}
	return l.applyPaidBaselineRatchetsOnTx(ctx, dtx, records, charges, lastFence, ratchets)
}

type driverSQLTx struct {
	conn driver.Conn
}

func toNamedValues(args []any) []driver.NamedValue {
	if len(args) == 0 {
		return nil
	}
	nvs := make([]driver.NamedValue, len(args))
	for i, arg := range args {
		nvs[i] = driver.NamedValue{Ordinal: i + 1, Value: arg}
	}
	return nvs
}

func (d driverSQLTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	nvs := toNamedValues(args)
	if ec, ok := d.conn.(driver.ExecerContext); ok {
		res, err := ec.ExecContext(ctx, query, nvs)
		if !errors.Is(err, driver.ErrSkip) {
			return res, err
		}
	}
	var (
		stmt driver.Stmt
		err  error
	)
	if pc, ok := d.conn.(driver.ConnPrepareContext); ok {
		stmt, err = pc.PrepareContext(ctx, query)
	} else {
		stmt, err = d.conn.Prepare(query)
	}
	if err != nil {
		return nil, err
	}
	defer stmt.Close()
	if se, ok := stmt.(driver.StmtExecContext); ok {
		return se.ExecContext(ctx, nvs)
	}
	vals := make([]driver.Value, len(args))
	for i, arg := range args {
		vals[i] = arg
	}
	return stmt.Exec(vals)
}

func (d driverSQLTx) QueryContext(ctx context.Context, query string, args ...any) (sqlRowIter, error) {
	nvs := toNamedValues(args)
	var (
		rows driver.Rows
		stmt driver.Stmt
		err  error
	)
	if qc, ok := d.conn.(driver.QueryerContext); ok {
		rows, err = qc.QueryContext(ctx, query, nvs)
		if !errors.Is(err, driver.ErrSkip) {
			if err != nil {
				return nil, err
			}
			return &driverSQLRows{rows: rows, vals: make([]driver.Value, len(rows.Columns()))}, nil
		}
	}
	if pc, ok := d.conn.(driver.ConnPrepareContext); ok {
		stmt, err = pc.PrepareContext(ctx, query)
	} else {
		stmt, err = d.conn.Prepare(query)
	}
	if err != nil {
		return nil, err
	}
	if sq, ok := stmt.(driver.StmtQueryContext); ok {
		rows, err = sq.QueryContext(ctx, nvs)
	} else {
		vals := make([]driver.Value, len(args))
		for i, arg := range args {
			vals[i] = arg
		}
		rows, err = stmt.Query(vals)
	}
	if err != nil {
		_ = stmt.Close()
		return nil, err
	}
	return &driverSQLRows{rows: rows, stmt: stmt, vals: make([]driver.Value, len(rows.Columns()))}, nil
}

func (d driverSQLTx) QueryRowContext(ctx context.Context, query string, args ...any) rowScanner {
	rows, err := d.QueryContext(ctx, query, args...)
	return &driverSQLRow{rows: rows, err: err}
}

type driverSQLRow struct {
	rows sqlRowIter
	err  error
}

func (r *driverSQLRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	defer r.rows.Close()
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return sql.ErrNoRows
	}
	return r.rows.Scan(dest...)
}

type driverSQLRows struct {
	rows   driver.Rows
	stmt   driver.Stmt
	vals   []driver.Value
	err    error
	closed bool
}

func (r *driverSQLRows) Next() bool {
	if r.closed || r.err != nil {
		return false
	}
	err := r.rows.Next(r.vals)
	if err == io.EOF {
		_ = r.Close()
		return false
	}
	if err != nil {
		r.err = err
		_ = r.Close()
		return false
	}
	return true
}

func (r *driverSQLRows) Scan(dest ...any) error {
	if len(dest) != len(r.vals) {
		return fmt.Errorf("sql: expected %d destination arguments in Scan, not %d", len(r.vals), len(dest))
	}
	for i := range dest {
		if err := assignDriverValue(dest[i], r.vals[i]); err != nil {
			return err
		}
	}
	return nil
}

func (r *driverSQLRows) Err() error {
	return r.err
}

func (r *driverSQLRows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	var rErr, sErr error
	if r.rows != nil {
		rErr = r.rows.Close()
	}
	if r.stmt != nil {
		sErr = r.stmt.Close()
	}
	return errors.Join(rErr, sErr)
}

func assignDriverValue(dest any, src driver.Value) error {
	switch d := dest.(type) {
	case *string:
		switch v := src.(type) {
		case string:
			*d = v
			return nil
		case []byte:
			*d = string(v)
			return nil
		case int64:
			*d = strconv.FormatInt(v, 10)
			return nil
		case float64:
			*d = strconv.FormatFloat(v, 'g', -1, 64)
			return nil
		case bool:
			*d = strconv.FormatBool(v)
			return nil
		default:
			return fmt.Errorf("cannot scan %T into *string", src)
		}
	case *int64:
		switch v := src.(type) {
		case int64:
			*d = v
			return nil
		case string:
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return err
			}
			*d = n
			return nil
		case []byte:
			n, err := strconv.ParseInt(string(v), 10, 64)
			if err != nil {
				return err
			}
			*d = n
			return nil
		default:
			return fmt.Errorf("cannot scan %T into *int64", src)
		}
	case *[]byte:
		switch v := src.(type) {
		case nil:
			*d = nil
			return nil
		case []byte:
			*d = slices.Clone(v)
			return nil
		case string:
			*d = []byte(v)
			return nil
		default:
			return fmt.Errorf("cannot scan %T into *[]byte", src)
		}
	default:
		return fmt.Errorf("unsupported scan destination %T", dest)
	}
}
