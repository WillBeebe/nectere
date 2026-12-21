package compute

// Register pure-Go modernc.org/sqlite for internal/compute tests only;
// production registration stays exclusively in daemon binaries (such as
// cmd/dag-runner/sqlite_driver.go) so lightweight CLI/MCP binaries importing
// internal/compute stay free of modernc.org/sqlite.
import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql/driver"
	"errors"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	_ "modernc.org/sqlite"
)

func TestComputePackageHasZeroSQLiteImport(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, ent := range entries {
		name := ent.Name()
		if ent.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile(%s): %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(p, "modernc.org/sqlite") {
				t.Fatalf("internal/compute/%s MUST NOT import %q", name, p)
			}
		}
	}

	if goBin, err := exec.LookPath("go"); err == nil {
		out, err := exec.Command(goBin, "list", "-deps", ".").CombinedOutput()
		if err != nil {
			t.Fatalf("go list -deps .: %v\n%s", err, string(out))
		}
		for _, dep := range strings.Split(string(out), "\n") {
			d := strings.TrimSpace(dep)
			if strings.Contains(d, "modernc.org/sqlite") {
				t.Fatalf("internal/compute production dependency graph must not pull SQLite driver: %q", d)
			}
		}
	}
}

func TestOpenLedgerConnectorOptionsPragmasAndWrapperPreserved(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	machine := fabrica.Machine{
		ID:        "prov-driver-test",
		CPUMilli:  4000,
		MemoryMiB: 8192,
		Labels:    map[string]string{"isolation": Cooperative},
	}
	dbPath := filepath.Join(t.TempDir(), "driver.sqlite")

	// Missing driver fails closed cleanly AND releases sole-owner locks so a
	// subsequent real OpenLedger succeeds on the same path.
	if _, err := openLedgerWithDriver(LedgerConfig{Path: dbPath, Machine: machine, Key: priv}, "nonexistent_compute_sqlite_driver"); err == nil || !strings.Contains(err.Error(), "unknown driver") {
		t.Fatalf("expected unknown driver error, got %v", err)
	}

	l, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv})
	if err != nil {
		t.Fatalf("OpenLedger after failed missing-driver attempt: %v", err)
	}
	defer l.Close()

	ctx := context.Background()
	if err := verifyLedgerConnectionPragmas(ctx, l.DB()); err != nil {
		t.Fatalf("verifyLedgerConnectionPragmas: %v", err)
	}
	var busyTimeout int
	if err := l.DB().QueryRowContext(ctx, `PRAGMA busy_timeout`).Scan(&busyTimeout); err != nil {
		t.Fatalf("query busy_timeout: %v", err)
	}
	if busyTimeout != 5000 {
		t.Fatalf("busy_timeout = %d, want 5000", busyTimeout)
	}

	// Verify the per-Ledger wrapper conn and Unwrap() optional driver
	// interfaces are preserved identically to sqlite.NewConnector.
	conn, err := l.DB().Conn(ctx)
	if err != nil {
		t.Fatalf("DB.Conn: %v", err)
	}
	defer conn.Close()
	if err := conn.Raw(func(driverConn any) error {
		lc, ok := driverConn.(*ledgerConn)
		if !ok {
			t.Fatalf("expected *ledgerConn, got %T", driverConn)
		}
		raw := lc.Unwrap()
		if raw == nil {
			t.Fatal("ledgerConn.Unwrap() returned nil")
		}
		if _, ok := raw.(driver.ConnBeginTx); !ok {
			t.Fatalf("wrapped conn %T missing driver.ConnBeginTx", raw)
		}
		if _, ok := raw.(driver.ConnPrepareContext); !ok {
			t.Fatalf("wrapped conn %T missing driver.ConnPrepareContext", raw)
		}
		if _, ok := raw.(driver.ExecerContext); !ok {
			t.Fatalf("wrapped conn %T missing driver.ExecerContext", raw)
		}
		if _, ok := raw.(driver.QueryerContext); !ok {
			t.Fatalf("wrapped conn %T missing driver.QueryerContext", raw)
		}
		if _, ok := raw.(driver.Pinger); !ok {
			t.Fatalf("wrapped conn %T missing driver.Pinger", raw)
		}
		if _, ok := raw.(driver.SessionResetter); !ok {
			t.Fatalf("wrapped conn %T missing driver.SessionResetter", raw)
		}
		if _, ok := raw.(driver.Validator); !ok {
			t.Fatalf("wrapped conn %T missing driver.Validator", raw)
		}
		return nil
	}); err != nil {
		t.Fatalf("conn.Raw: %v", err)
	}

	// Verify sole-process exclusion still blocks a second opener on the same DB.
	if _, err := OpenLedger(LedgerConfig{Path: dbPath, Machine: machine, Key: priv}); !errors.Is(err, ErrLedgerLocked) {
		t.Fatalf("second OpenLedger = %v, want ErrLedgerLocked", err)
	}
}

func TestLedgerConnectorCommitVisibilityBoundary(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	now := time.Date(2026, 12, 20, 16, 0, 0, 0, time.UTC)
	machine := fabrica.Machine{
		ID:        "prov-commit-boundary",
		CPUMilli:  4000,
		MemoryMiB: 8192,
		Labels:    map[string]string{"isolation": Cooperative},
	}
	dbPath := filepath.Join(t.TempDir(), "boundary.sqlite")
	cfg := LedgerConfig{
		Path:    dbPath,
		Machine: machine,
		Key:     priv,
		Now:     func() time.Time { return now },
	}

	l, err := OpenLedger(cfg)
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	ctx := context.Background()
	if err := l.Ready(ctx); err != nil {
		l.Close()
		t.Fatalf("Ready: %v", err)
	}
	resetWin := now.Add(time.Hour)
	if err := ConfigureQuotaAuthority(ctx, l.DB(), QuotaAuthority{
		Account:    "acct-1",
		Bucket:     "sonnet",
		Provider:   machine.ID,
		AllowGrant: true,
	}); err != nil {
		l.Close()
		t.Fatalf("ConfigureQuotaAuthority: %v", err)
	}
	if err := RefreshQuota(ctx, l.DB(), Telemetry{
		Account:    "acct-1",
		Bucket:     "sonnet",
		Reset:      resetWin,
		Provider:   machine.ID,
		Harness:    "nectere",
		Sequence:   1,
		ObservedAt: now,
		ExpiresAt:  now.Add(10 * time.Minute),
		Limit:      1000,
		Used:       100,
	}, now); err != nil {
		l.Close()
		t.Fatalf("RefreshQuota: %v", err)
	}

	req := Request{
		Job: Job{
			Provider:   machine.ID,
			TaskID:     "task-boundary",
			Generation: 1,
			Isolation:  Cooperative,
			Deadline:   now.Add(10 * time.Minute),
			Request: fabrica.ReserveRequest{
				RequestID:       "req-paid-boundary",
				Owner:           "owner-a",
				CPUMilli:        1000,
				MemoryMiB:       1024,
				DurationSeconds: 60,
			},
			Paid: &Allowance{
				Account: "acct-1",
				Bucket:  "sonnet",
				Reset:   resetWin,
				Units:   50,
			},
		},
	}
	dec, err := l.Reserve(ctx, req)
	if err != nil || dec.State != Granted {
		l.Close()
		t.Fatalf("Reserve: dec=%+v err=%v", dec, err)
	}

	// Side 1 (before commit): rollback of a raised quota baseline leaves
	// decisions.paid_base_used_floor untouched and ledger valid.
	txAbort, err := l.DB().BeginTx(ctx, nil)
	if err != nil {
		l.Close()
		t.Fatalf("BeginTx abort: %v", err)
	}
	if _, err := txAbort.ExecContext(ctx, `UPDATE quota_reservations SET base_used = 140 WHERE reservation_id = ?`, req.Job.Request.RequestID); err != nil {
		_ = txAbort.Rollback()
		l.Close()
		t.Fatalf("update base_used before rollback: %v", err)
	}
	if err := txAbort.Rollback(); err != nil {
		l.Close()
		t.Fatalf("Rollback: %v", err)
	}
	var floor int64
	if err := l.DB().QueryRowContext(ctx, `SELECT paid_base_used_floor FROM decisions WHERE request_id = ?`, req.Job.Request.RequestID).Scan(&floor); err != nil {
		l.Close()
		t.Fatalf("read floor after rollback: %v", err)
	}
	if floor != 100 {
		l.Close()
		t.Fatalf("paid_base_used_floor after rollback = %d, want 100", floor)
	}

	// Side 2 (at commit): ledgerTx.Commit() intercepts the raised base_used and
	// atomically ratchets + re-seals decisions & ledger_meta in the same tx.
	txCommit, err := l.DB().BeginTx(ctx, nil)
	if err != nil {
		l.Close()
		t.Fatalf("BeginTx commit: %v", err)
	}
	if _, err := txCommit.ExecContext(ctx, `UPDATE quota_reservations SET base_used = 175 WHERE reservation_id = ?`, req.Job.Request.RequestID); err != nil {
		_ = txCommit.Rollback()
		l.Close()
		t.Fatalf("update base_used before commit: %v", err)
	}
	if err := txCommit.Commit(); err != nil {
		l.Close()
		t.Fatalf("Commit: %v", err)
	}
	if err := l.DB().QueryRowContext(ctx, `SELECT paid_base_used_floor FROM decisions WHERE request_id = ?`, req.Job.Request.RequestID).Scan(&floor); err != nil {
		l.Close()
		t.Fatalf("read floor after commit: %v", err)
	}
	if floor != 175 {
		l.Close()
		t.Fatalf("paid_base_used_floor after commit = %d, want 175 (ledgerConnector sealing did not run)", floor)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen verifies durable re-sealed state_digest and record_seal cleanly.
	l2, err := OpenLedger(cfg)
	if err != nil {
		t.Fatalf("reopen OpenLedger after sealed commit: %v", err)
	}
	defer l2.Close()
	if err := l2.Ready(ctx); err != nil {
		t.Fatalf("reopened Ready: %v", err)
	}
	got, err := l2.Status(ctx, req.Job.Request.RequestID)
	if err != nil || got.State != Granted {
		t.Fatalf("reopened Status: dec=%+v err=%v", got, err)
	}

	// Side 3 (failure during commit sealing): corrupting an in-tx decision seal
	// alongside a base_used bump causes ledgerTx.Commit() to abort and roll back
	// atomically so neither the bump nor the corruption becomes visible.
	txFail, err := l2.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx sealing failure: %v", err)
	}
	if _, err := txFail.ExecContext(ctx, `UPDATE quota_reservations SET base_used = 210 WHERE reservation_id = ?`, req.Job.Request.RequestID); err != nil {
		_ = txFail.Rollback()
		t.Fatalf("update base_used in failing tx: %v", err)
	}
	if _, err := txFail.ExecContext(ctx, `UPDATE decisions SET record_seal = X'00' WHERE request_id = ?`, req.Job.Request.RequestID); err != nil {
		_ = txFail.Rollback()
		t.Fatalf("corrupt seal in failing tx: %v", err)
	}
	if err := txFail.Commit(); !errors.Is(err, ErrCorruptLedger) {
		t.Fatalf("expected ErrCorruptLedger from failing Commit seal, got %v", err)
	}
	var afterFailBase, afterFailFloor int64
	if err := l2.DB().QueryRowContext(ctx, `SELECT base_used FROM quota_reservations WHERE reservation_id = ?`, req.Job.Request.RequestID).Scan(&afterFailBase); err != nil {
		t.Fatalf("read base_used after failed commit: %v", err)
	}
	if err := l2.DB().QueryRowContext(ctx, `SELECT paid_base_used_floor FROM decisions WHERE request_id = ?`, req.Job.Request.RequestID).Scan(&afterFailFloor); err != nil {
		t.Fatalf("read floor after failed commit: %v", err)
	}
	if afterFailBase != 175 || afterFailFloor != 175 {
		t.Fatalf("failed commit leaked state: base_used=%d floor=%d, want 175/175", afterFailBase, afterFailFloor)
	}
	if _, err := l2.Status(ctx, req.Job.Request.RequestID); err != nil {
		t.Fatalf("Status after rolled-back failing commit: %v", err)
	}
}
