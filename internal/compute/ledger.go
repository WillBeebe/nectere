package compute

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/fabrica"
	"golang.org/x/sys/unix"
)

const (
	decisionSigningDomain = "nectere-compute-decision-v1"
	recordSealDomain      = "nectere-compute-ledger-seal-v1"
	metaSealDomain        = "nectere-compute-ledger-meta-v1"
	ledgerStateDomain     = "nectere-compute-ledger-state-v1"
	unitSigningDomain     = "nectere-compute-unit-v1"
	unitPrefix            = "nectere-lease-"
	unitSuffix            = ".service"
	defaultQuoteTTL       = 30 * time.Second
	sqliteDriverName      = "sqlite"
)

var (
	ErrLedgerLocked      = errors.New("compute: ledger locked by another instance")
	ErrHardlinkRejected  = errors.New("compute: multiply linked database file rejected")
	ErrPathMismatch      = errors.New("compute: ledger opened via mismatched canonical pathname")
	ErrLedgerClosed      = errors.New("compute: ledger closed")
	ErrNotReady          = errors.New("compute: ledger not ready")
	ErrInvalidConfig     = errors.New("compute: invalid ledger configuration")
	ErrInventoryMismatch = errors.New("compute: ledger inventory mismatch")
	ErrKeyMismatch       = errors.New("compute: ledger signing key mismatch")
	ErrInvalidRequest    = errors.New("compute: invalid compute request")
	ErrRequestConflict   = errors.New("compute: request ID reused with conflicting payload")
	ErrNotFound          = errors.New("compute: decision not found")
	ErrInvalidSignature  = errors.New("compute: invalid decision signature")
	ErrCorruptLedger     = errors.New("compute: corrupt ledger record")
	ErrStaleFence        = errors.New("compute: stale or mismatched fence")
	ErrStaleGeneration   = errors.New("compute: stale task generation")
	ErrExpired           = errors.New("compute: reservation expired")
	ErrAlreadyStarted    = errors.New("compute: reservation already started")
	ErrAlreadyFinished   = errors.New("compute: reservation already finished")
	ErrDecisionDenied    = errors.New("compute: decision was denied")
)

var _ Store = (*Ledger)(nil)

var (
	activeLedgerMu   sync.Mutex
	activeLedgerInos = make(map[fileIdentity]struct{})
)

// Ledger is the durable single-authority reservation ledger backed by SQLite
// with sole-process exclusion bound to one canonical singly-linked pathname
// and reconstructible Fabrica capacity state.
type Ledger struct {
	mu             sync.Mutex
	db             *sql.DB
	primaryLock    *os.File
	lockFile       *os.File
	realPath       string
	fileID         fileIdentity
	hasID          bool
	machine        fabrica.Machine
	machineDigest  string
	key            ed25519.PrivateKey
	pub            ed25519.PublicKey
	now            func() time.Time
	sched          *fabrica.Scheduler
	ready          bool
	closed         bool
	quotaSyncArmed atomic.Bool
	dbMu           sync.Mutex
	dbClosing      bool
	activeOps      sync.WaitGroup
}

const ledgerSchemaSQL = `
CREATE TABLE IF NOT EXISTS ledger_meta (
	id             INTEGER PRIMARY KEY CHECK (id = 1),
	machine_json   TEXT NOT NULL,
	machine_digest TEXT NOT NULL,
	public_key     BLOB NOT NULL,
	canonical_path TEXT NOT NULL,
	last_fence     INTEGER NOT NULL DEFAULT 0,
	state_digest   TEXT NOT NULL,
	meta_seal      BLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS decisions (
	request_id                TEXT PRIMARY KEY,
	request_digest            TEXT NOT NULL,
	request_json              TEXT NOT NULL,
	owner                     TEXT NOT NULL,
	task_id                   TEXT NOT NULL,
	generation                INTEGER NOT NULL,
	state                     TEXT NOT NULL,
	fence                     INTEGER NOT NULL,
	unit                      TEXT NOT NULL,
	expires_ns                INTEGER NOT NULL,
	effective_duration_sec    INTEGER NOT NULL,
	granted_accelerators_json TEXT NOT NULL DEFAULT '[]',
	paid_base_used_floor      INTEGER NOT NULL DEFAULT 0,
	paid_created_at_ns        INTEGER NOT NULL DEFAULT 0,
	cost                      INTEGER NOT NULL,
	reason                    TEXT NOT NULL,
	result                    BLOB,
	signature                 BLOB NOT NULL,
	record_seal               BLOB NOT NULL,
	decision_json             TEXT NOT NULL,
	created_at_ns             INTEGER NOT NULL,
	started_at_ns             INTEGER,
	finished_at_ns            INTEGER
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_decisions_fence
	ON decisions(fence) WHERE fence > 0;
CREATE UNIQUE INDEX IF NOT EXISTS idx_decisions_unit
	ON decisions(unit) WHERE unit != '';
CREATE UNIQUE INDEX IF NOT EXISTS idx_decisions_owner_task_gen
	ON decisions(owner, task_id, generation) WHERE state != 'denied';
CREATE INDEX IF NOT EXISTS idx_decisions_state
	ON decisions(state);

CREATE TABLE IF NOT EXISTS charges (
	request_id     TEXT PRIMARY KEY REFERENCES decisions(request_id),
	owner          TEXT NOT NULL,
	task_id        TEXT NOT NULL,
	generation     INTEGER NOT NULL,
	fence          INTEGER NOT NULL UNIQUE,
	amount         INTEGER NOT NULL,
	charged_at_ns  INTEGER NOT NULL
);
`

// OpenLedger opens (or creates) the durable compute ledger at cfg.Path under
// sole-process exclusion bound to one canonical, singly-linked database
// pathname (enforced by in-process inode tracking, canonical sidecar flock, and
// SQLite EXCLUSIVE locking on the database file itself). It rejects
// multiply-linked database files and pathname mismatches, checkpoints WAL into
// the main database file on every open (checking the busy/checkpoint result),
// verifies persisted inventory/key/path metadata, all decision signatures,
// charges, fence completeness, and the authenticated state_digest, initializes
// quota tables, and reconstructs Fabrica from all active holds (including
// expired holds until Finish) using persisted concrete allocations. Reserve,
// Begin, and Quote remain disabled until Ready.
func OpenLedger(cfg LedgerConfig) (*Ledger, error) {
	return openLedgerWithDriver(cfg, sqliteDriverName)
}

func openLedgerWithDriver(cfg LedgerConfig, driverName string) (*Ledger, error) {
	path := strings.TrimSpace(cfg.Path)
	if path == "" || !utf8.ValidString(path) || path == ":memory:" || strings.HasPrefix(path, "file::memory:") {
		return nil, fmt.Errorf("%w: path must be a valid UTF-8 durable file path", ErrInvalidConfig)
	}
	if len(cfg.Key) != ed25519.PrivateKeySize {
		return nil, fmt.Errorf("%w: invalid Ed25519 private key length %d", ErrInvalidConfig, len(cfg.Key))
	}
	pub, ok := cfg.Key.Public().(ed25519.PublicKey)
	if !ok || len(pub) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("%w: cannot derive Ed25519 public key", ErrInvalidConfig)
	}
	machine := cloneMachine(cfg.Machine)
	if err := validateMachineUTF8(machine); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if err := fabrica.ValidateInventory(fabrica.Inventory{Machines: []fabrica.Machine{machine}}); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	_, machineDigest, err := canonicalMachine(machine)
	if err != nil {
		return nil, fmt.Errorf("canonicalize machine inventory: %w", err)
	}

	realPath, fid, primaryLock, lockFile, err := resolveAndAcquireSoleLock(path)
	if err != nil {
		return nil, err
	}

	cleanupLock := func() {
		_ = unix.Flock(int(primaryLock.Fd()), unix.LOCK_UN)
		_ = primaryLock.Close()
		_ = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN)
		_ = lockFile.Close()
		activeLedgerMu.Lock()
		delete(activeLedgerInos, fid)
		activeLedgerMu.Unlock()
	}

	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	l := &Ledger{
		primaryLock:   primaryLock,
		lockFile:      lockFile,
		realPath:      realPath,
		fileID:        fid,
		hasID:         true,
		machine:       machine,
		machineDigest: machineDigest,
		key:           slices.Clone(cfg.Key),
		pub:           slices.Clone(pub),
		now:           func() time.Time { return nowFn().UTC() },
	}

	// Open SQLite via the registered database/sql driver (registered in
	// production daemons such as cmd/dag-runner and package *_test.go files so
	// lightweight CLI/MCP binaries importing internal/compute do not pull
	// modernc.org/sqlite) with locking_mode=EXCLUSIVE and initial
	// busy_timeout=0 so SQLite itself acquires and holds an exclusive lock on
	// the database file inode (preventing a second process from opening the DB
	// even if the .lock sidecar is unlinked while the owner runs). Wrap the
	// per-Ledger connector via sql.OpenDB so RefreshQuota transactions on
	// l.DB() atomically authenticate any raised quota_reservations.base_used
	// floor inside the same SQLite transaction without registering any
	// per-Ledger global driver.
	dsn := (&url.URL{
		Scheme:   "file",
		Path:     realPath,
		RawQuery: "_txlock=immediate&_pragma=locking_mode(EXCLUSIVE)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=foreign_keys(ON)&_pragma=busy_timeout(0)",
	}).String()
	baseConnector, err := openRegisteredSQLiteConnector(driverName, dsn)
	if err != nil {
		cleanupLock()
		return nil, fmt.Errorf("create sqlite ledger connector: %w", err)
	}
	db := sql.OpenDB(&ledgerConnector{base: baseConnector, ledger: l})
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	db.SetConnMaxIdleTime(0)
	l.db = db

	cleanupAll := func() {
		l.quotaSyncArmed.Store(false)
		_ = db.Close()
		cleanupLock()
	}

	ctx := context.Background()
	if err := db.PingContext(ctx); err != nil {
		cleanupAll()
		if isSQLiteBusyError(err) {
			return nil, fmt.Errorf("%w: %s", ErrLedgerLocked, realPath)
		}
		return nil, fmt.Errorf("ping sqlite ledger: %w", err)
	}
	for _, pragma := range []string{
		"PRAGMA busy_timeout = 0",
		"PRAGMA locking_mode = EXCLUSIVE",
		"PRAGMA journal_mode = WAL",
		"PRAGMA synchronous = FULL",
		"PRAGMA foreign_keys = ON",
	} {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			cleanupAll()
			if isSQLiteBusyError(err) {
				return nil, fmt.Errorf("%w: %s", ErrLedgerLocked, realPath)
			}
			return nil, fmt.Errorf("configure sqlite (%s): %w", pragma, err)
		}
	}
	if err := verifyLedgerConnectionPragmas(ctx, db); err != nil {
		cleanupAll()
		if isSQLiteBusyError(err) {
			return nil, fmt.Errorf("%w: %s", ErrLedgerLocked, realPath)
		}
		return nil, err
	}

	existingSchema, err := hasExistingSchema(ctx, db)
	if err != nil {
		cleanupAll()
		if isSQLiteBusyError(err) {
			return nil, fmt.Errorf("%w: %s", ErrLedgerLocked, realPath)
		}
		return nil, fmt.Errorf("inspect ledger schema: %w", err)
	}

	if existingSchema {
		if err := initQuota(db); err != nil {
			cleanupAll()
			if isSQLiteBusyError(err) {
				return nil, fmt.Errorf("%w: %s", ErrLedgerLocked, realPath)
			}
			return nil, fmt.Errorf("init quota tables: %w", err)
		}
		if err := l.initSchemaAndVerify(ctx, true); err != nil {
			cleanupAll()
			if isSQLiteBusyError(err) {
				return nil, fmt.Errorf("%w: %s", ErrLedgerLocked, realPath)
			}
			return nil, err
		}
	} else {
		if err := l.initSchemaAndVerify(ctx, false); err != nil {
			cleanupAll()
			if isSQLiteBusyError(err) {
				return nil, fmt.Errorf("%w: %s", ErrLedgerLocked, realPath)
			}
			return nil, err
		}
		if err := initQuota(db); err != nil {
			cleanupAll()
			if isSQLiteBusyError(err) {
				return nil, fmt.Errorf("%w: %s", ErrLedgerLocked, realPath)
			}
			return nil, fmt.Errorf("init quota tables: %w", err)
		}
	}

	// Checkpoint WAL into the main SQLite file on EVERY open (both fresh and
	// reopen) and verify the checkpoint completed cleanly with busy=0 so
	// ledger_meta (including canonical_path) and prior commits are always durable
	// in the main database file.
	var busy, logFrames, checkpointed int
	if err := db.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &logFrames, &checkpointed); err != nil {
		cleanupAll()
		if isSQLiteBusyError(err) {
			return nil, fmt.Errorf("%w: %s", ErrLedgerLocked, realPath)
		}
		return nil, fmt.Errorf("checkpoint ledger WAL: %w", err)
	}
	if busy != 0 || logFrames != checkpointed {
		cleanupAll()
		return nil, fmt.Errorf("%w: incomplete WAL checkpoint (busy=%d log=%d checkpointed=%d)", ErrLedgerLocked, busy, logFrames, checkpointed)
	}

	if _, err := db.ExecContext(ctx, "PRAGMA busy_timeout = 5000"); err != nil {
		cleanupAll()
		return nil, fmt.Errorf("configure sqlite busy_timeout: %w", err)
	}

	// Re-verify link count after opening SQLite so no concurrent hardlink was
	// added before we completed initialization.
	if err := verifySingleLinkAndIdentity(realPath, fid); err != nil {
		cleanupAll()
		return nil, err
	}

	l.quotaSyncArmed.Store(true)
	return l, nil
}

// DB exposes the underlying SQLite connection handle for quota refresh.
func (l *Ledger) DB() *sql.DB {
	return l.db
}

type registeredSQLiteConnector struct {
	driver driver.Driver
	dsn    string
}

func (c *registeredSQLiteConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.driver.Open(c.dsn)
}

func (c *registeredSQLiteConnector) Driver() driver.Driver {
	return c.driver
}

// openRegisteredSQLiteConnector builds a driver.Connector backed by the
// database/sql driver registered under driverName without opening any physical
// connection or touching the database file inode (preserving POSIX record locks).
func openRegisteredSQLiteConnector(driverName, dsn string) (driver.Connector, error) {
	probeDB, err := sql.Open(driverName, dsn)
	if err != nil {
		return nil, err
	}
	drv := probeDB.Driver()
	_ = probeDB.Close()
	if dc, ok := drv.(driver.DriverContext); ok {
		return dc.OpenConnector(dsn)
	}
	return &registeredSQLiteConnector{driver: drv, dsn: dsn}, nil
}

func verifyLedgerConnectionPragmas(ctx context.Context, db *sql.DB) error {
	var lockingMode string
	if err := db.QueryRowContext(ctx, `PRAGMA locking_mode`).Scan(&lockingMode); err != nil {
		return fmt.Errorf("verify sqlite locking_mode: %w", err)
	}
	if !strings.EqualFold(strings.TrimSpace(lockingMode), "exclusive") {
		return fmt.Errorf("verify sqlite locking_mode: got %q, want exclusive", lockingMode)
	}
	var journalMode string
	if err := db.QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&journalMode); err != nil {
		return fmt.Errorf("verify sqlite journal_mode: %w", err)
	}
	if !strings.EqualFold(strings.TrimSpace(journalMode), "wal") {
		return fmt.Errorf("verify sqlite journal_mode: got %q, want wal", journalMode)
	}
	var syncMode int
	if err := db.QueryRowContext(ctx, `PRAGMA synchronous`).Scan(&syncMode); err != nil {
		return fmt.Errorf("verify sqlite synchronous: %w", err)
	}
	if syncMode != 2 { // 2 == FULL
		return fmt.Errorf("verify sqlite synchronous: got %d, want 2 (FULL)", syncMode)
	}
	var fkEnabled int
	if err := db.QueryRowContext(ctx, `PRAGMA foreign_keys`).Scan(&fkEnabled); err != nil {
		return fmt.Errorf("verify sqlite foreign_keys: %w", err)
	}
	if fkEnabled != 1 {
		return fmt.Errorf("verify sqlite foreign_keys: got %d, want 1 (ON)", fkEnabled)
	}
	return nil
}

func (l *Ledger) initSchemaAndVerify(ctx context.Context, existingSchema bool) error {
	machineJSON, machineDigest, err := canonicalMachine(l.machine)
	if err != nil {
		return fmt.Errorf("canonicalize machine inventory: %w", err)
	}

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin ledger init tx: %w", err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, ledgerSchemaSQL); err != nil {
		return fmt.Errorf("create ledger schema: %w", err)
	}

	var (
		storedDigest      string
		storedPub         []byte
		storedPath        string
		lastFence         int64
		storedStateDigest string
		storedSeal        []byte
	)
	err = tx.QueryRowContext(ctx,
		`SELECT machine_digest, public_key, canonical_path, last_fence, state_digest, meta_seal FROM ledger_meta WHERE id = 1`,
	).Scan(&storedDigest, &storedPub, &storedPath, &lastFence, &storedStateDigest, &storedSeal)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if existingSchema {
			return fmt.Errorf("%w: existing ledger schema is missing ledger_meta row", ErrCorruptLedger)
		}
		emptyDigest, err := computeLedgerStateDigest(nil, nil)
		if err != nil {
			return err
		}
		seal, err := l.signMetaSeal(machineDigest, l.pub, l.realPath, 0, emptyDigest)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO ledger_meta (id, machine_json, machine_digest, public_key, canonical_path, last_fence, state_digest, meta_seal) VALUES (1, ?, ?, ?, ?, 0, ?, ?)`,
			string(machineJSON), machineDigest, []byte(l.pub), l.realPath, emptyDigest, seal,
		); err != nil {
			return fmt.Errorf("persist ledger metadata: %w", err)
		}
	case err != nil:
		return fmt.Errorf("load ledger metadata: %w", err)
	default:
		if storedDigest != machineDigest {
			return fmt.Errorf("%w: persisted inventory does not match configured machine %q", ErrInventoryMismatch, l.machine.ID)
		}
		if !bytes.Equal(storedPub, l.pub) {
			return fmt.Errorf("%w: persisted signing key does not match configured key", ErrKeyMismatch)
		}
		if storedPath != l.realPath {
			return fmt.Errorf("%w: database bound to %q, opened at %q", ErrPathMismatch, storedPath, l.realPath)
		}
		if err := l.verifyMetaSeal(storedDigest, storedPub, storedPath, lastFence, storedStateDigest, storedSeal); err != nil {
			return err
		}
		// Perform a no-op write inside the EXCLUSIVE connection so SQLite acquires
		// and retains the OS-level exclusive lock on the database file itself.
		if _, err := tx.ExecContext(ctx, `UPDATE ledger_meta SET last_fence = last_fence WHERE id = 1`); err != nil {
			return fmt.Errorf("acquire exclusive database lock: %w", err)
		}
	}

	// Reverify every persisted decision, charge, paid quota reservation, record
	// seal, fence completeness, and the authenticated ledger state_digest on open.
	records, charges, lastFence, ratchets, err := l.loadVerifiedStateTx(ctx, tx, existingSchema)
	if err != nil {
		return err
	}
	if len(ratchets) > 0 {
		if err := l.applyPaidBaselineRatchetsTx(ctx, tx, records, charges, lastFence, ratchets); err != nil {
			return err
		}
	}

	// Reconstruct Fabrica from all verified active holds (even if expired) until Finish.
	sched, err := l.reconstructSchedulerFromRecords(records)
	if err != nil {
		return fmt.Errorf("reconstruct fabrica scheduler: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit ledger init tx: %w", err)
	}
	l.sched = sched
	return nil
}

// Reserve serializes admission in a single SQLite transaction. Duplicate
// requests under an existing RequestID return the exact persisted signed
// Decision; conflicting payloads under an existing RequestID fail with
// ErrRequestConflict. Admission rejections persist a signed Denied Decision
// bound into authenticated metadata.
func (l *Ledger) Reserve(ctx context.Context, req Request) (Decision, error) {
	if err := ctx.Err(); err != nil {
		return Decision{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return Decision{}, ErrLedgerClosed
	}
	if !l.ready {
		return Decision{}, ErrNotReady
	}
	if err := validateRequestUTF8(req); err != nil {
		return Decision{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}

	reqID := req.Job.Request.RequestID
	if strings.TrimSpace(reqID) == "" || reqID != strings.TrimSpace(reqID) {
		return Decision{}, fmt.Errorf("%w: request_id must be non-empty without surrounding whitespace", ErrInvalidRequest)
	}
	if err := validateTTLConsistency(req.Job.Request); err != nil {
		return Decision{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}

	canonReq, reqBytes, reqDigest, err := canonicalizeRequest(req)
	if err != nil {
		return Decision{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return Decision{}, fmt.Errorf("begin reserve tx: %w", err)
	}
	defer tx.Rollback()

	// Verify ALL persisted decisions, charges, fence completeness, and
	// state_digest before relying on any state, generation, or capacity.
	records, charges, lastFence, ratchets, err := l.loadVerifiedStateTx(ctx, tx, true)
	if err != nil {
		return Decision{}, err
	}
	if len(ratchets) > 0 {
		if err := l.applyPaidBaselineRatchetsTx(ctx, tx, records, charges, lastFence, ratchets); err != nil {
			return Decision{}, err
		}
	}

	// 1. Immutable ID replay vs conflict check first (from verified records).
	for _, rec := range records {
		if rec.dec.Request.Job.Request.RequestID == reqID {
			if rec.reqDigest != reqDigest || !bytes.Equal(rec.reqBytes, reqBytes) {
				return Decision{}, fmt.Errorf("%w: request_id %q", ErrRequestConflict, reqID)
			}
			if len(ratchets) > 0 {
				if err := tx.Commit(); err != nil {
					return Decision{}, fmt.Errorf("commit baseline ratchet tx: %w", err)
				}
			}
			return cloneDecision(rec.dec), nil
		}
	}

	now := l.now()

	persistDenial := func(reason string) (Decision, error) {
		if !utf8.ValidString(reason) {
			reason = strings.ToValidUTF8(reason, "")
		}
		denied, err := l.signDecision(Decision{
			Request: canonReq,
			State:   Denied,
			Fence:   0,
			Unit:    "",
			Expires: time.Time{},
			Cost:    0,
			Reason:  reason,
		})
		if err != nil {
			return Decision{}, err
		}
		seal, err := l.signRecordSeal(reqID, 0, nil, 0, 0, denied.Signature)
		if err != nil {
			return Decision{}, err
		}
		if err := insertDecisionTx(ctx, tx, denied, reqBytes, reqDigest, 0, nil, 0, 0, seal, now); err != nil {
			return Decision{}, err
		}
		nextRecords := append(records, verifiedRecord{
			dec:        denied,
			reqBytes:   reqBytes,
			reqDigest:  reqDigest,
			recordSeal: seal,
		})
		if err := l.updateMetaStateTx(ctx, tx, nextRecords, charges, lastFence, lastFence); err != nil {
			return Decision{}, err
		}
		if err := tx.Commit(); err != nil {
			return Decision{}, fmt.Errorf("commit denial tx: %w", err)
		}
		return cloneDecision(denied), nil
	}

	// 2. Validate job & request fields.
	if err := fabrica.ValidateReserveRequest(canonReq.Job.Request); err != nil {
		return persistDenial(err.Error())
	}
	taskID := canonReq.Job.TaskID
	if strings.TrimSpace(taskID) == "" || taskID != strings.TrimSpace(taskID) {
		return persistDenial("task_id must be non-empty without surrounding whitespace")
	}
	if canonReq.Job.Generation == 0 || canonReq.Job.Generation > math.MaxInt64 {
		return persistDenial("generation must be between 1 and max int64")
	}
	if canonReq.Job.Provider != "" && canonReq.Job.Provider != l.machine.ID {
		return persistDenial(fmt.Sprintf("provider %q does not match local machine %q", canonReq.Job.Provider, l.machine.ID))
	}
	if !supportsIsolation(l.machine, canonReq.Job.Isolation) {
		return persistDenial(fmt.Sprintf("unsupported isolation %q on %q provider", canonReq.Job.Isolation, machineIsolation(l.machine)))
	}
	if canonReq.Job.MaxCharge < 0 {
		return persistDenial("max_charge must be non-negative")
	}

	// 3. Monotonic generation by (owner, task_id) computed solely from verified records.
	if maxGen, hasGen := maxVerifiedGeneration(records, canonReq.Job.Request.Owner, taskID); hasGen && canonReq.Job.Generation <= maxGen {
		return persistDenial(fmt.Sprintf("non-monotonic generation %d (latest %d)", canonReq.Job.Generation, maxGen))
	}

	// 4. Compute expiry = min(job deadline, now + duration).
	reqDur := time.Duration(canonReq.Job.Request.DurationSeconds) * time.Second
	expires := now.Add(reqDur)
	if !expires.After(now) {
		return persistDenial("duration overflow or non-positive expiry")
	}
	if !canonReq.Job.Deadline.IsZero() {
		dl := canonReq.Job.Deadline.UTC()
		if !dl.After(now) {
			return persistDenial("job deadline already expired")
		}
		if dl.Before(expires) {
			expires = dl
		}
	}
	if expires.Sub(now) < time.Second {
		return persistDenial("less than one second left in completion window")
	}
	effSec, err := ceilSeconds(expires.Sub(now))
	if err != nil || effSec <= 0 {
		return persistDenial("effective lease duration is non-positive")
	}
	if canonReq.Job.Paid != nil {
		reset := canonReq.Job.Paid.Reset.UTC()
		if reset.IsZero() || !reset.After(now) {
			return persistDenial("paid allowance window already reset")
		}
		if expires.After(reset) {
			return persistDenial("lease expiry exceeds paid allowance reset window")
		}
	}

	// 5. Reconstruct Fabrica from all verified active holds (using persisted
	// concrete accelerator grants) and admit.
	nextSched, err := l.reconstructSchedulerFromRecords(records)
	if err != nil {
		return Decision{}, fmt.Errorf("reconstruct fabrica scheduler: %w", err)
	}
	fabReq := cloneReserveRequest(canonReq.Job.Request)
	fabReq.TTL = 0
	fabReq.DurationSeconds = effSec
	res, err := nextSched.Reserve(fabReq)
	if err != nil {
		return persistDenial(err.Error())
	}
	if res.Cost > canonReq.Job.MaxCharge {
		return persistDenial(fmt.Sprintf("estimated cost %d exceeds max_charge %d", res.Cost, canonReq.Job.MaxCharge))
	}

	// 6. Paid allowance reservation in the same SQLite transaction (reject on err).
	var paidBaseUsedFloor, paidCreatedAtNS int64
	if canonReq.Job.Paid != nil {
		if _, err := tx.ExecContext(ctx, `SAVEPOINT quota_reserve`); err != nil {
			return Decision{}, fmt.Errorf("create quota savepoint: %w", err)
		}
		if err := reservePaid(ctx, tx, reqID, cloneAllowance(canonReq.Job.Paid), now); err != nil {
			if ctx.Err() != nil {
				return Decision{}, ctx.Err()
			}
			if _, rbErr := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT quota_reserve`); rbErr != nil {
				return Decision{}, fmt.Errorf("rollback quota savepoint: %w", rbErr)
			}
			if _, relErr := tx.ExecContext(ctx, `RELEASE SAVEPOINT quota_reserve`); relErr != nil {
				return Decision{}, fmt.Errorf("release quota savepoint: %w", relErr)
			}
			return persistDenial(err.Error())
		}
		if err := tx.QueryRowContext(ctx,
			`SELECT base_used, created_at_ns FROM quota_reservations WHERE reservation_id = ?`,
			reqID,
		).Scan(&paidBaseUsedFloor, &paidCreatedAtNS); err != nil {
			return Decision{}, fmt.Errorf("read committed quota reservation metadata for %q: %w", reqID, err)
		}
		if paidBaseUsedFloor < 0 || paidCreatedAtNS <= 0 {
			return Decision{}, fmt.Errorf("%w: invalid quota reservation metadata for %q", ErrCorruptLedger, reqID)
		}
		if _, err := tx.ExecContext(ctx, `RELEASE SAVEPOINT quota_reserve`); err != nil {
			return Decision{}, fmt.Errorf("release quota savepoint: %w", err)
		}
	}

	// 7. Allocate unique global consecutive increasing Fence, sign, and update
	// authenticated ledger_meta state_digest atomically.
	if lastFence == math.MaxInt64 {
		return Decision{}, fmt.Errorf("%w: fence counter overflow", ErrCorruptLedger)
	}
	fence := lastFence + 1
	unit := deterministicUnit(l.machine.ID, reqID, taskID, canonReq.Job.Generation, fence)

	granted, err := l.signDecision(Decision{
		Request: canonReq,
		State:   Granted,
		Fence:   fence,
		Unit:    unit,
		Expires: expires,
		Cost:    res.Cost,
	})
	if err != nil {
		return Decision{}, err
	}
	accels := canonicalAcceleratorGrants(res.Accelerators)
	seal, err := l.signRecordSeal(reqID, effSec, accels, paidBaseUsedFloor, paidCreatedAtNS, granted.Signature)
	if err != nil {
		return Decision{}, err
	}
	if err := insertDecisionTx(ctx, tx, granted, reqBytes, reqDigest, effSec, accels, paidBaseUsedFloor, paidCreatedAtNS, seal, now); err != nil {
		return Decision{}, err
	}
	nextRecords := append(records, verifiedRecord{
		dec:               granted,
		reqBytes:          reqBytes,
		reqDigest:         reqDigest,
		effSec:            effSec,
		accelerators:      accels,
		paidBaseUsedFloor: paidBaseUsedFloor,
		paidCreatedAtNS:   paidCreatedAtNS,
		recordSeal:        seal,
	})
	if err := l.updateMetaStateTx(ctx, tx, nextRecords, charges, lastFence, fence); err != nil {
		return Decision{}, err
	}
	if err := tx.Commit(); err != nil {
		return Decision{}, fmt.Errorf("commit grant tx: %w", err)
	}

	l.sched = nextSched
	return cloneDecision(granted), nil
}

// Status returns the persisted Decision for id after reverifying ledger integrity.
func (l *Ledger) Status(ctx context.Context, id string) (Decision, error) {
	if err := ctx.Err(); err != nil {
		return Decision{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return Decision{}, ErrLedgerClosed
	}
	if strings.TrimSpace(id) == "" {
		return Decision{}, ErrNotFound
	}
	tx, err := l.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return Decision{}, fmt.Errorf("begin status tx: %w", err)
	}
	defer tx.Rollback()

	records, _, _, ratchets, err := l.loadVerifiedStateTx(ctx, tx, true)
	if err != nil {
		return Decision{}, err
	}
	if len(ratchets) > 0 {
		_ = tx.Rollback()
		records, err = l.ratchetPaidBaselines(ctx)
		if err != nil {
			return Decision{}, err
		}
	}
	for _, rec := range records {
		if rec.dec.Request.Job.Request.RequestID == id {
			return cloneDecision(rec.dec), nil
		}
	}
	return Decision{}, fmt.Errorf("%w: %q", ErrNotFound, id)
}

// Begin atomically transitions a Granted hold to Running exactly once before a
// worker can be launched. It verifies all authoritative records, charges, fence
// completeness, and state_digest before checking state, fence, expiry, or
// generation freshness, and binds the new Running state into ledger_meta.
// Disabled until Ready.
func (l *Ledger) Begin(ctx context.Context, id string, fence int64) (Decision, error) {
	if err := ctx.Err(); err != nil {
		return Decision{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return Decision{}, ErrLedgerClosed
	}
	if !l.ready {
		return Decision{}, ErrNotReady
	}
	if strings.TrimSpace(id) == "" || fence <= 0 {
		return Decision{}, fmt.Errorf("%w: invalid id or fence", ErrStaleFence)
	}

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return Decision{}, fmt.Errorf("begin start tx: %w", err)
	}
	defer tx.Rollback()

	records, charges, lastFence, ratchets, err := l.loadVerifiedStateTx(ctx, tx, true)
	if err != nil {
		return Decision{}, err
	}
	if len(ratchets) > 0 {
		if err := l.applyPaidBaselineRatchetsTx(ctx, tx, records, charges, lastFence, ratchets); err != nil {
			return Decision{}, err
		}
	}
	targetIdx := -1
	for i := range records {
		if records[i].dec.Request.Job.Request.RequestID == id {
			targetIdx = i
			break
		}
	}
	if targetIdx < 0 {
		return Decision{}, fmt.Errorf("%w: %q", ErrNotFound, id)
	}
	target := records[targetIdx]
	dec := target.dec
	if dec.Fence != fence {
		return Decision{}, fmt.Errorf("%w: got %d want %d", ErrStaleFence, fence, dec.Fence)
	}
	switch dec.State {
	case Granted:
	case Running:
		return Decision{}, fmt.Errorf("%w: %q", ErrAlreadyStarted, id)
	case Released:
		return Decision{}, fmt.Errorf("%w: %q", ErrAlreadyFinished, id)
	case Denied:
		return Decision{}, fmt.Errorf("%w: %q", ErrDecisionDenied, id)
	default:
		return Decision{}, fmt.Errorf("%w: unexpected state %q", ErrCorruptLedger, dec.State)
	}

	now := l.now()
	if dec.Expires.IsZero() || !now.Before(dec.Expires) {
		return Decision{}, fmt.Errorf("%w: lease expired at %s", ErrExpired, dec.Expires.Format(time.RFC3339Nano))
	}
	if dec.Request.Job.Paid != nil {
		reset := dec.Request.Job.Paid.Reset.UTC()
		if reset.IsZero() || !now.Before(reset) {
			return Decision{}, fmt.Errorf("%w: paid allowance window reset at %s", ErrExpired, reset.Format(time.RFC3339Nano))
		}
		if dec.Expires.After(reset) {
			return Decision{}, fmt.Errorf("%w: paid lease expiry %s extends beyond allowance reset %s", ErrExpired, dec.Expires.Format(time.RFC3339Nano), reset.Format(time.RFC3339Nano))
		}
	}

	if maxGen, hasGen := maxVerifiedGeneration(records, dec.Request.Job.Request.Owner, dec.Request.Job.TaskID); hasGen && maxGen > dec.Request.Job.Generation {
		return Decision{}, fmt.Errorf("%w: generation %d superseded by %d", ErrStaleGeneration, dec.Request.Job.Generation, maxGen)
	}

	running, err := l.signDecision(Decision{
		Request: dec.Request,
		State:   Running,
		Fence:   dec.Fence,
		Unit:    dec.Unit,
		Expires: dec.Expires,
		Cost:    dec.Cost,
	})
	if err != nil {
		return Decision{}, err
	}
	seal, err := l.signRecordSeal(id, target.effSec, target.accelerators, target.paidBaseUsedFloor, target.paidCreatedAtNS, running.Signature)
	if err != nil {
		return Decision{}, err
	}
	decJSON, err := json.Marshal(running)
	if err != nil {
		return Decision{}, fmt.Errorf("marshal running decision: %w", err)
	}
	res, err := tx.ExecContext(ctx,
		`UPDATE decisions SET state = ?, signature = ?, record_seal = ?, decision_json = ?, started_at_ns = ? WHERE request_id = ? AND fence = ? AND state = ?`,
		Running, running.Signature, seal, string(decJSON), now.UnixNano(), id, fence, Granted,
	)
	if err != nil {
		return Decision{}, fmt.Errorf("update decision to running: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil || affected != 1 {
		return Decision{}, fmt.Errorf("%w: concurrent start transition for %q", ErrAlreadyStarted, id)
	}

	records[targetIdx].dec = running
	records[targetIdx].recordSeal = seal
	if err := l.updateMetaStateTx(ctx, tx, records, charges, lastFence, lastFence); err != nil {
		return Decision{}, err
	}
	if err := tx.Commit(); err != nil {
		return Decision{}, fmt.Errorf("commit begin tx: %w", err)
	}
	return cloneDecision(running), nil
}

// Finish atomically records the signed outcome, charges once, releases a
// Granted or Running hold, and updates authenticated ledger_meta state_digest.
// Replaying Finish on an already Released hold with the matching fence is
// idempotent (after verifying its persisted charge and ledger integrity) and
// returns the original signed outcome without double-charging. Allowed before
// Ready for restart reconciliation.
func (l *Ledger) Finish(ctx context.Context, id string, fence int64, result []byte, reason string) (Decision, error) {
	if err := ctx.Err(); err != nil {
		return Decision{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return Decision{}, ErrLedgerClosed
	}
	if strings.TrimSpace(id) == "" || fence <= 0 {
		return Decision{}, fmt.Errorf("%w: invalid id or fence", ErrStaleFence)
	}
	if !utf8.ValidString(reason) {
		return Decision{}, fmt.Errorf("%w: finish reason must be valid UTF-8", ErrInvalidRequest)
	}

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return Decision{}, fmt.Errorf("begin finish tx: %w", err)
	}
	defer tx.Rollback()

	records, charges, lastFence, ratchets, err := l.loadVerifiedStateTx(ctx, tx, true)
	if err != nil {
		return Decision{}, err
	}
	if len(ratchets) > 0 {
		if err := l.applyPaidBaselineRatchetsTx(ctx, tx, records, charges, lastFence, ratchets); err != nil {
			return Decision{}, err
		}
	}
	targetIdx := -1
	for i := range records {
		if records[i].dec.Request.Job.Request.RequestID == id {
			targetIdx = i
			break
		}
	}
	if targetIdx < 0 {
		return Decision{}, fmt.Errorf("%w: %q", ErrNotFound, id)
	}
	target := records[targetIdx]
	dec := target.dec
	if dec.Fence != fence {
		return Decision{}, fmt.Errorf("%w: got %d want %d", ErrStaleFence, fence, dec.Fence)
	}
	switch dec.State {
	case Released:
		if len(ratchets) > 0 {
			if err := tx.Commit(); err != nil {
				return Decision{}, fmt.Errorf("commit baseline ratchet tx: %w", err)
			}
		}
		return cloneDecision(dec), nil
	case Denied:
		return Decision{}, fmt.Errorf("%w: %q", ErrDecisionDenied, id)
	case Granted, Running:
	default:
		return Decision{}, fmt.Errorf("%w: unexpected state %q", ErrCorruptLedger, dec.State)
	}

	now := l.now()
	var resultCopy []byte
	if len(result) > 0 {
		resultCopy = slices.Clone(result)
	}

	released, err := l.signDecision(Decision{
		Request: dec.Request,
		State:   Released,
		Fence:   dec.Fence,
		Unit:    dec.Unit,
		Expires: dec.Expires,
		Cost:    dec.Cost,
		Reason:  reason,
		Result:  resultCopy,
	})
	if err != nil {
		return Decision{}, err
	}
	seal, err := l.signRecordSeal(id, target.effSec, target.accelerators, target.paidBaseUsedFloor, target.paidCreatedAtNS, released.Signature)
	if err != nil {
		return Decision{}, err
	}
	decJSON, err := json.Marshal(released)
	if err != nil {
		return Decision{}, fmt.Errorf("marshal released decision: %w", err)
	}

	res, err := tx.ExecContext(ctx,
		`UPDATE decisions SET state = ?, reason = ?, result = ?, signature = ?, record_seal = ?, decision_json = ?, finished_at_ns = ? WHERE request_id = ? AND fence = ? AND state IN (?, ?)`,
		Released, released.Reason, released.Result, released.Signature, seal, string(decJSON), now.UnixNano(), id, fence, Granted, Running,
	)
	if err != nil {
		return Decision{}, fmt.Errorf("update decision to released: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil || affected != 1 {
		return Decision{}, fmt.Errorf("%w: unable to transition %q to released", ErrCorruptLedger, id)
	}

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO charges (request_id, owner, task_id, generation, fence, amount, charged_at_ns) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		id, released.Request.Job.Request.Owner, released.Request.Job.TaskID, int64(released.Request.Job.Generation), released.Fence, released.Cost, now.UnixNano(),
	); err != nil {
		return Decision{}, fmt.Errorf("record charge for %q: %w", id, err)
	}

	records[targetIdx].dec = released
	records[targetIdx].recordSeal = seal
	nextCharges := append(charges, verifiedCharge{
		requestID:  id,
		owner:      released.Request.Job.Request.Owner,
		taskID:     released.Request.Job.TaskID,
		generation: released.Request.Job.Generation,
		fence:      released.Fence,
		amount:     released.Cost,
	})
	if err := l.updateMetaStateTx(ctx, tx, records, nextCharges, lastFence, lastFence); err != nil {
		return Decision{}, err
	}

	nextSched, err := l.reconstructSchedulerFromRecords(records)
	if err != nil {
		return Decision{}, fmt.Errorf("reconstruct fabrica scheduler after finish: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return Decision{}, fmt.Errorf("commit finish tx: %w", err)
	}

	l.sched = nextSched
	return cloneDecision(released), nil
}

// Active returns all active holds (Granted or Running, including expired holds
// not yet Finished) ordered by ascending Fence, after verifying every persisted
// record, charge, fence sequence, and state_digest in the ledger.
func (l *Ledger) Active(ctx context.Context) ([]Decision, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, ErrLedgerClosed
	}

	tx, err := l.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin active tx: %w", err)
	}
	defer tx.Rollback()

	records, _, _, ratchets, err := l.loadVerifiedStateTx(ctx, tx, true)
	if err != nil {
		return nil, err
	}
	if len(ratchets) > 0 {
		_ = tx.Rollback()
		records, err = l.ratchetPaidBaselines(ctx)
		if err != nil {
			return nil, err
		}
	}

	var out []Decision
	for _, rec := range records {
		if rec.dec.State == Granted || rec.dec.State == Running {
			out = append(out, cloneDecision(rec.dec))
		}
	}
	return out, nil
}

// Ready enables Reserve, Begin, and Quote after startup reconciliation has
// completed.
func (l *Ledger) Ready(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrLedgerClosed
	}

	tx, err := l.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		if cerr := contextErr(ctx, err); cerr != nil {
			return cerr
		}
		return fmt.Errorf("begin ready verification tx: %w", err)
	}
	defer tx.Rollback()

	records, _, _, ratchets, err := l.loadVerifiedStateTx(ctx, tx, true)
	if err != nil {
		if errors.Is(err, ErrCorruptLedger) {
			l.ready = false
		}
		return err
	}
	if len(ratchets) > 0 {
		_ = tx.Rollback()
		records, err = l.ratchetPaidBaselines(ctx)
		if err != nil {
			if errors.Is(err, ErrCorruptLedger) {
				l.ready = false
			}
			return err
		}
	}
	sched, err := l.reconstructSchedulerFromRecords(records)
	if err != nil {
		if errors.Is(err, ErrCorruptLedger) {
			l.ready = false
		}
		return fmt.Errorf("reconstruct fabrica scheduler on ready: %w", err)
	}
	l.sched = sched
	l.ready = true
	return nil
}

// Quote returns a fresh expiring availability quote reflecting all active holds
// (including expired holds not yet Finished) after reverifying authoritative
// ledger state. Disabled until Ready; fails closed on corruption while
// preserving readiness on caller context cancellation or timeout.
func (l *Ledger) Quote(ctx context.Context) (Quote, error) {
	if err := ctx.Err(); err != nil {
		return Quote{}, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return Quote{}, ErrLedgerClosed
	}
	if !l.ready {
		return Quote{}, ErrNotReady
	}

	tx, err := l.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		if cerr := contextErr(ctx, err); cerr != nil {
			return Quote{}, cerr
		}
		return Quote{}, fmt.Errorf("begin quote tx: %w", err)
	}
	defer tx.Rollback()

	records, _, _, ratchets, err := l.loadVerifiedStateTx(ctx, tx, true)
	if err != nil {
		if errors.Is(err, ErrCorruptLedger) {
			l.ready = false
		}
		return Quote{}, err
	}
	if len(ratchets) > 0 {
		_ = tx.Rollback()
		records, err = l.ratchetPaidBaselines(ctx)
		if err != nil {
			if errors.Is(err, ErrCorruptLedger) {
				l.ready = false
			}
			return Quote{}, err
		}
	}
	sched, err := l.reconstructSchedulerFromRecords(records)
	if err != nil {
		if errors.Is(err, ErrCorruptLedger) {
			l.ready = false
		}
		return Quote{}, fmt.Errorf("reconstruct fabrica scheduler on quote: %w", err)
	}
	l.sched = sched

	now := l.now()
	var freeCPU, freeMem int64
	if !l.machine.Cordoned {
		snap := sched.Snapshot()
		freeCPU = snap.FreeCPUMilli
		freeMem = snap.FreeMemoryMiB
	}
	return Quote{
		Provider:   l.machine.ID,
		FreeCPU:    freeCPU,
		FreeMemory: freeMem,
		Expires:    now.Add(defaultQuoteTTL),
		Isolation:  machineIsolation(l.machine),
	}, nil
}

// Close drains any in-flight DB operations (keeping atomic quota baseline
// sealing active until they complete), closes the SQLite database, and then
// releases the exclusive sole-process locks.
func (l *Ledger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	l.ready = false

	// Stop admitting new DB transactions/operations while keeping
	// quotaSyncArmed enabled so any in-progress RefreshQuota transaction on
	// DB() still atomically seals raised baselines on Commit before we close
	// SQLite and release sole-owner locks.
	l.dbMu.Lock()
	l.dbClosing = true
	l.dbMu.Unlock()
	l.activeOps.Wait()

	var dbErr, primaryUnlockErr, primaryCloseErr, unlockErr, closeErr error
	if l.db != nil {
		dbErr = l.db.Close()
	}
	l.quotaSyncArmed.Store(false)
	if l.primaryLock != nil {
		primaryUnlockErr = unix.Flock(int(l.primaryLock.Fd()), unix.LOCK_UN)
		primaryCloseErr = l.primaryLock.Close()
		l.primaryLock = nil
	}
	if l.lockFile != nil {
		unlockErr = unix.Flock(int(l.lockFile.Fd()), unix.LOCK_UN)
		closeErr = l.lockFile.Close()
		l.lockFile = nil
	}
	if l.hasID {
		activeLedgerMu.Lock()
		delete(activeLedgerInos, l.fileID)
		activeLedgerMu.Unlock()
		l.hasID = false
	}
	return errors.Join(dbErr, primaryUnlockErr, primaryCloseErr, unlockErr, closeErr)
}
