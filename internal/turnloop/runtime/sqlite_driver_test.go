package runtime

// Register pure-Go modernc.org/sqlite EXCLUSIVELY in test files here (and in
// cmd/dag-runner/sqlite_driver.go) so production packages and CLI binaries
// (cmd/dag-ctl, cmd/nectere-mcp, cmd/nectere-hook) stay free of modernc.org/sqlite.
import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

type fakeSQLiteCodeErr struct {
	code int
	msg  string
}

func (e fakeSQLiteCodeErr) Error() string { return e.msg }
func (e fakeSQLiteCodeErr) Code() int     { return e.code }

func TestOutboxStorePerConnectionPragmasAndImmediateTx(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "outbox.sqlite")

	store, err := OpenOutboxStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("OpenOutboxStore: %v", err)
	}
	defer store.Close()

	// Verify initial connection pragmas.
	if err := verifyOutboxConnectionPragmas(ctx, store.db); err != nil {
		t.Fatalf("initial connection pragma check failed: %v", err)
	}

	// Force database/sql to discard the idle connection and open a brand-new
	// physical connection so we prove per-connection DSN configuration applies
	// on every connection opened by the pool (equivalent to sqlite.NewConnector).
	store.db.SetMaxIdleConns(0)
	if err := store.db.PingContext(ctx); err != nil {
		t.Fatalf("ping after forcing fresh connection: %v", err)
	}
	if err := verifyOutboxConnectionPragmas(ctx, store.db); err != nil {
		t.Fatalf("fresh connection pragma check failed: %v", err)
	}
	store.db.SetMaxIdleConns(1)

	// Verify foreign_keys=ON is enforced on the fresh connection and classified
	// via narrow sqliteCodedError interface without importing modernc.org/sqlite.
	_, fkErr := store.db.ExecContext(ctx, `
INSERT INTO action_outbox (
	decision_id, action_id, swarm_id, seq_order, action_json,
	status, attempts, created_at_ns, updated_at_ns
) VALUES ('missing-decision', 'act-1', 'swm-1', 0, '{}', 'pending', 0, 1, 1)`)
	if fkErr == nil {
		t.Fatalf("expected foreign key constraint error on fresh connection")
	}
	wrappedFK := wrapStorageErr("fk check", fkErr)
	if !errors.Is(wrappedFK, ErrStorageFailure) {
		t.Fatalf("expected ErrStorageFailure, got %v", wrappedFK)
	}
	if !strings.Contains(wrappedFK.Error(), "sqlite_constraint") {
		t.Fatalf("expected sqlite_constraint classification, got %v", wrappedFK)
	}
	code, ok := sqlitePrimaryCode(wrappedFK)
	if !ok || code != sqliteCodeConstraint {
		t.Fatalf("expected sqlite primary code %d via narrow interface, got code=%d ok=%v", sqliteCodeConstraint, code, ok)
	}

	// Verify _txlock=immediate applies per connection: BeginTx must acquire the
	// write lock immediately (before any write statement), blocking a second
	// writer with SQLITE_BUSY.
	tx, err := store.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	slashPath := filepath.ToSlash(store.Path())
	if !strings.HasPrefix(slashPath, "/") {
		slashPath = "/" + slashPath
	}
	contenderDSN := (&url.URL{
		Scheme:   "file",
		Path:     slashPath,
		RawQuery: "_txlock=immediate&_pragma=busy_timeout(25)",
	}).String()
	contenderDB, err := sql.Open("sqlite", contenderDSN)
	if err != nil {
		t.Fatalf("open contender db: %v", err)
	}
	defer contenderDB.Close()

	contenderCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	contenderTx, busyErr := contenderDB.BeginTx(contenderCtx, nil)
	if busyErr == nil {
		_ = contenderTx.Rollback()
		t.Fatalf("expected contender BeginTx to fail with SQLITE_BUSY while immediate tx holds write lock")
	}
	wrappedBusy := wrapStorageErr("contender begin", busyErr)
	if !errors.Is(wrappedBusy, ErrStorageFailure) || !strings.Contains(wrappedBusy.Error(), "sqlite_busy") {
		t.Fatalf("expected ErrStorageFailure + sqlite_busy classification, got %v", wrappedBusy)
	}
}

func TestOutboxStoreErrorClassificationViaNarrowInterface(t *testing.T) {
	cases := []struct {
		code  int
		label string
	}{
		{code: sqliteCodeBusy | (1 << 8), label: "sqlite_busy"},
		{code: sqliteCodeLocked, label: "sqlite_locked"},
		{code: sqliteCodeReadOnly, label: "sqlite_readonly"},
		{code: sqliteCodeCorrupt, label: "sqlite_corrupt"},
		{code: sqliteCodeNotADB, label: "sqlite_corrupt"},
		{code: sqliteCodeFull, label: "sqlite_full"},
		{code: sqliteCodeConstraint | (3 << 8), label: "sqlite_constraint"},
	}
	for _, tc := range cases {
		err := wrapStorageErr("op", fakeSQLiteCodeErr{code: tc.code, msg: "simulated"})
		if !errors.Is(err, ErrStorageFailure) {
			t.Fatalf("code=%d: expected ErrStorageFailure, got %v", tc.code, err)
		}
		if !strings.Contains(err.Error(), tc.label) {
			t.Fatalf("code=%d: expected %q in %q", tc.code, tc.label, err.Error())
		}
		got, ok := sqlitePrimaryCode(err)
		if !ok || got != (tc.code&0xff) {
			t.Fatalf("code=%d: sqlitePrimaryCode=(%d, %v), want (%d, true)", tc.code, got, ok, tc.code&0xff)
		}
	}

	// Real corrupt database file produces ErrStorageFailure + sqlite_corrupt.
	badPath := filepath.Join(t.TempDir(), "corrupt.sqlite")
	if err := os.WriteFile(badPath, []byte("not a valid sqlite database file"), 0o600); err != nil {
		t.Fatalf("write corrupt file: %v", err)
	}
	if _, err := OpenOutboxStore(context.Background(), badPath); err == nil {
		t.Fatalf("expected OpenOutboxStore to fail on corrupt file")
	} else if !errors.Is(err, ErrStorageFailure) || !strings.Contains(err.Error(), "sqlite_corrupt") {
		t.Fatalf("expected ErrStorageFailure + sqlite_corrupt on corrupt file, got %v", err)
	}
}
