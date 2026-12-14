package compute

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/fabrica"
	"golang.org/x/sys/unix"
	sqlite "modernc.org/sqlite"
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

type fileIdentity struct {
	dev uint64
	ino uint64
}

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

type signedDecisionPayload struct {
	Domain  string    `json:"domain"`
	Request Request   `json:"request"`
	State   string    `json:"state"`
	Fence   int64     `json:"fence"`
	Unit    string    `json:"unit"`
	Expires time.Time `json:"expires"`
	Cost    int64     `json:"cost"`
	Reason  string    `json:"reason,omitempty"`
	Result  []byte    `json:"result,omitempty"`
}

type recordSealPayload struct {
	Domain            string                     `json:"domain"`
	RequestID         string                     `json:"request_id"`
	EffectiveSec      int64                      `json:"effective_duration_sec"`
	Accelerators      []fabrica.AcceleratorGrant `json:"granted_accelerators,omitempty"`
	PaidBaseUsedFloor int64                      `json:"paid_base_used_floor,omitempty"`
	PaidCreatedAtNS   int64                      `json:"paid_created_at_ns,omitempty"`
	DecisionSig       []byte                     `json:"decision_signature"`
}

type metaSealPayload struct {
	Domain        string `json:"domain"`
	MachineDigest string `json:"machine_digest"`
	PublicKey     []byte `json:"public_key"`
	CanonicalPath string `json:"canonical_path"`
	LastFence     int64  `json:"last_fence"`
	StateDigest   string `json:"state_digest"`
}

type stateDecisionDigestItem struct {
	RequestID  string `json:"request_id"`
	State      string `json:"state"`
	Fence      int64  `json:"fence"`
	Signature  []byte `json:"signature"`
	RecordSeal []byte `json:"record_seal"`
}

type stateChargeDigestItem struct {
	RequestID  string `json:"request_id"`
	Owner      string `json:"owner"`
	TaskID     string `json:"task_id"`
	Generation uint64 `json:"generation"`
	Fence      int64  `json:"fence"`
	Amount     int64  `json:"amount"`
}

type ledgerStateDigestPayload struct {
	Domain    string                    `json:"domain"`
	Decisions []stateDecisionDigestItem `json:"decisions"`
	Charges   []stateChargeDigestItem   `json:"charges"`
}

type verifiedRecord struct {
	dec               Decision
	reqBytes          []byte
	reqDigest         string
	effSec            int64
	accelerators      []fabrica.AcceleratorGrant
	paidBaseUsedFloor int64
	paidCreatedAtNS   int64
	recordSeal        []byte
}

type verifiedCharge struct {
	requestID  string
	owner      string
	taskID     string
	generation uint64
	fence      int64
	amount     int64
}

type paidBaselineRatchet struct {
	recordIdx int
	requestID string
	newFloor  int64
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

	// Open SQLite with locking_mode=EXCLUSIVE and initial busy_timeout=0 so
	// SQLite itself acquires and holds an exclusive lock on the database file
	// inode (preventing a second process from opening the DB even if the .lock
	// sidecar is unlinked while the owner runs). Wrap the per-Ledger connector
	// via sql.OpenDB so RefreshQuota transactions on l.DB() atomically
	// authenticate any raised quota_reservations.base_used floor inside the
	// same SQLite transaction without any global driver registration.
	dsn := (&url.URL{
		Scheme:   "file",
		Path:     realPath,
		RawQuery: "_txlock=immediate&_pragma=locking_mode(EXCLUSIVE)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=foreign_keys(ON)&_pragma=busy_timeout(0)",
	}).String()
	baseConnector, err := sqlite.NewConnector(dsn)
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

// DB exposes the underlying SQLite connection handle for quota refresh.
func (l *Ledger) DB() *sql.DB {
	return l.db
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

// VerifyDecision verifies the Ed25519 signature over the canonical Decision
// payload using pub.
func VerifyDecision(d Decision, pub ed25519.PublicKey) error {
	if len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: invalid Ed25519 public key length %d", ErrInvalidSignature, len(pub))
	}
	if len(d.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: invalid Ed25519 signature length %d", ErrInvalidSignature, len(d.Signature))
	}
	if !utf8.ValidString(d.Reason) || !utf8.ValidString(d.Unit) || validateRequestUTF8(d.Request) != nil {
		return fmt.Errorf("%w: decision contains invalid UTF-8", ErrInvalidSignature)
	}
	switch d.State {
	case Granted, Denied, Running, Released:
	default:
		return fmt.Errorf("%w: unknown decision state %q", ErrInvalidSignature, d.State)
	}
	payload, err := decisionSigningBytes(d)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidSignature, err)
	}
	if !ed25519.Verify(pub, payload, d.Signature) {
		return ErrInvalidSignature
	}
	return nil
}

func (l *Ledger) signDecision(d Decision) (Decision, error) {
	d = normalizeDecision(d)
	payload, err := decisionSigningBytes(d)
	if err != nil {
		return Decision{}, fmt.Errorf("marshal decision for signing: %w", err)
	}
	d.Signature = ed25519.Sign(l.key, payload)
	if err := VerifyDecision(d, l.pub); err != nil {
		return Decision{}, fmt.Errorf("self-verify signed decision: %w", err)
	}
	return d, nil
}

func (l *Ledger) signRecordSeal(requestID string, effSec int64, accels []fabrica.AcceleratorGrant, paidBaseUsedFloor, paidCreatedAtNS int64, decisionSig []byte) ([]byte, error) {
	payload, err := recordSealBytes(requestID, effSec, accels, paidBaseUsedFloor, paidCreatedAtNS, decisionSig)
	if err != nil {
		return nil, fmt.Errorf("marshal record seal: %w", err)
	}
	return ed25519.Sign(l.key, payload), nil
}

func (l *Ledger) verifyRecordSeal(requestID string, effSec int64, accels []fabrica.AcceleratorGrant, paidBaseUsedFloor, paidCreatedAtNS int64, decisionSig, seal []byte) error {
	if len(seal) != ed25519.SignatureSize {
		return fmt.Errorf("%w: invalid record seal length %d for %q", ErrCorruptLedger, len(seal), requestID)
	}
	payload, err := recordSealBytes(requestID, effSec, accels, paidBaseUsedFloor, paidCreatedAtNS, decisionSig)
	if err != nil {
		return fmt.Errorf("%w: marshal record seal for %q: %v", ErrCorruptLedger, requestID, err)
	}
	if !ed25519.Verify(l.pub, payload, seal) {
		return fmt.Errorf("%w: invalid record seal signature for %q", ErrCorruptLedger, requestID)
	}
	return nil
}

func recordSealBytes(requestID string, effSec int64, accels []fabrica.AcceleratorGrant, paidBaseUsedFloor, paidCreatedAtNS int64, decisionSig []byte) ([]byte, error) {
	normAccels := canonicalAcceleratorGrants(accels)
	return json.Marshal(recordSealPayload{
		Domain:            recordSealDomain,
		RequestID:         requestID,
		EffectiveSec:      effSec,
		Accelerators:      normAccels,
		PaidBaseUsedFloor: paidBaseUsedFloor,
		PaidCreatedAtNS:   paidCreatedAtNS,
		DecisionSig:       decisionSig,
	})
}

func (l *Ledger) signMetaSeal(machineDigest string, pub []byte, canonicalPath string, lastFence int64, stateDigest string) ([]byte, error) {
	payload, err := json.Marshal(metaSealPayload{
		Domain:        metaSealDomain,
		MachineDigest: machineDigest,
		PublicKey:     pub,
		CanonicalPath: canonicalPath,
		LastFence:     lastFence,
		StateDigest:   stateDigest,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal meta seal: %w", err)
	}
	return ed25519.Sign(l.key, payload), nil
}

func (l *Ledger) verifyMetaSeal(machineDigest string, pub []byte, canonicalPath string, lastFence int64, stateDigest string, seal []byte) error {
	if len(seal) != ed25519.SignatureSize {
		return fmt.Errorf("%w: invalid ledger_meta seal length %d", ErrCorruptLedger, len(seal))
	}
	payload, err := json.Marshal(metaSealPayload{
		Domain:        metaSealDomain,
		MachineDigest: machineDigest,
		PublicKey:     pub,
		CanonicalPath: canonicalPath,
		LastFence:     lastFence,
		StateDigest:   stateDigest,
	})
	if err != nil {
		return fmt.Errorf("%w: marshal ledger_meta seal: %v", ErrCorruptLedger, err)
	}
	if !ed25519.Verify(l.pub, payload, seal) {
		return fmt.Errorf("%w: invalid ledger_meta seal signature", ErrCorruptLedger)
	}
	return nil
}

func computeLedgerStateDigest(records []verifiedRecord, charges []verifiedCharge) (string, error) {
	decItems := make([]stateDecisionDigestItem, len(records))
	for i, rec := range records {
		decItems[i] = stateDecisionDigestItem{
			RequestID:  rec.dec.Request.Job.Request.RequestID,
			State:      rec.dec.State,
			Fence:      rec.dec.Fence,
			Signature:  rec.dec.Signature,
			RecordSeal: rec.recordSeal,
		}
	}
	slices.SortFunc(decItems, func(a, b stateDecisionDigestItem) int {
		return strings.Compare(a.RequestID, b.RequestID)
	})

	chargeItems := make([]stateChargeDigestItem, len(charges))
	for i, ch := range charges {
		chargeItems[i] = stateChargeDigestItem{
			RequestID:  ch.requestID,
			Owner:      ch.owner,
			TaskID:     ch.taskID,
			Generation: ch.generation,
			Fence:      ch.fence,
			Amount:     ch.amount,
		}
	}
	slices.SortFunc(chargeItems, func(a, b stateChargeDigestItem) int {
		return strings.Compare(a.RequestID, b.RequestID)
	})

	b, err := json.Marshal(ledgerStateDigestPayload{
		Domain:    ledgerStateDomain,
		Decisions: decItems,
		Charges:   chargeItems,
	})
	if err != nil {
		return "", fmt.Errorf("marshal ledger state digest: %w", err)
	}
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

func (l *Ledger) updateMetaStateTx(ctx context.Context, tx *sql.Tx, records []verifiedRecord, charges []verifiedCharge, expectedPrevFence, nextFence int64) error {
	return l.updateMetaStateOnTx(ctx, stdSQLTx{tx}, records, charges, expectedPrevFence, nextFence)
}

func (l *Ledger) updateMetaStateOnTx(ctx context.Context, tx sqlTxRunner, records []verifiedRecord, charges []verifiedCharge, expectedPrevFence, nextFence int64) error {
	stateDigest, err := computeLedgerStateDigest(records, charges)
	if err != nil {
		return err
	}
	seal, err := l.signMetaSeal(l.machineDigest, l.pub, l.realPath, nextFence, stateDigest)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx,
		`UPDATE ledger_meta SET last_fence = ?, state_digest = ?, meta_seal = ? WHERE id = 1 AND last_fence = ?`,
		nextFence, stateDigest, seal, expectedPrevFence,
	)
	if err != nil {
		return fmt.Errorf("update ledger_meta state: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil || affected != 1 {
		return fmt.Errorf("%w: concurrent ledger_meta state mutation", ErrCorruptLedger)
	}
	return nil
}

func decisionSigningBytes(d Decision) ([]byte, error) {
	norm := normalizeDecision(d)
	payload := signedDecisionPayload{
		Domain:  decisionSigningDomain,
		Request: norm.Request,
		State:   norm.State,
		Fence:   norm.Fence,
		Unit:    norm.Unit,
		Expires: norm.Expires,
		Cost:    norm.Cost,
		Reason:  norm.Reason,
		Result:  norm.Result,
	}
	return json.Marshal(payload)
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

func (l *Ledger) ratchetPaidBaselines(ctx context.Context) ([]verifiedRecord, error) {
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		if cerr := contextErr(ctx, err); cerr != nil {
			return nil, cerr
		}
		return nil, fmt.Errorf("begin baseline ratchet tx: %w", err)
	}
	defer tx.Rollback()

	records, charges, lastFence, ratchets, err := l.loadVerifiedStateTx(ctx, tx, true)
	if err != nil {
		return nil, err
	}
	if len(ratchets) > 0 {
		if err := l.applyPaidBaselineRatchetsTx(ctx, tx, records, charges, lastFence, ratchets); err != nil {
			return nil, err
		}
		if err := tx.Commit(); err != nil {
			if cerr := contextErr(ctx, err); cerr != nil {
				return nil, cerr
			}
			return nil, fmt.Errorf("commit baseline ratchet tx: %w", err)
		}
	}
	return records, nil
}

func (l *Ledger) applyPaidBaselineRatchetsTx(
	ctx context.Context,
	tx *sql.Tx,
	records []verifiedRecord,
	charges []verifiedCharge,
	lastFence int64,
	ratchets []paidBaselineRatchet,
) error {
	return l.applyPaidBaselineRatchetsOnTx(ctx, stdSQLTx{tx}, records, charges, lastFence, ratchets)
}

func (l *Ledger) applyPaidBaselineRatchetsOnTx(
	ctx context.Context,
	tx sqlTxRunner,
	records []verifiedRecord,
	charges []verifiedCharge,
	lastFence int64,
	ratchets []paidBaselineRatchet,
) error {
	for _, r := range ratchets {
		rec := &records[r.recordIdx]
		if r.newFloor <= rec.paidBaseUsedFloor {
			continue
		}
		newSeal, err := l.signRecordSeal(
			r.requestID,
			rec.effSec,
			rec.accelerators,
			r.newFloor,
			rec.paidCreatedAtNS,
			rec.dec.Signature,
		)
		if err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx,
			`UPDATE decisions SET paid_base_used_floor = ?, record_seal = ? WHERE request_id = ? AND typeof(request_id) = 'text'`,
			r.newFloor, newSeal, r.requestID,
		)
		if err != nil {
			if cerr := contextErr(ctx, err); cerr != nil {
				return cerr
			}
			return fmt.Errorf("ratchet paid baseline floor for %q: %w", r.requestID, err)
		}
		affected, err := res.RowsAffected()
		if err != nil || affected != 1 {
			return fmt.Errorf("%w: unable to ratchet paid baseline floor for %q", ErrCorruptLedger, r.requestID)
		}
		rec.paidBaseUsedFloor = r.newFloor
		rec.recordSeal = newSeal
	}
	return l.updateMetaStateOnTx(ctx, tx, records, charges, lastFence, lastFence)
}

func (l *Ledger) loadVerifiedStateTx(ctx context.Context, tx *sql.Tx, checkQuota bool) ([]verifiedRecord, []verifiedCharge, int64, []paidBaselineRatchet, error) {
	return l.loadVerifiedStateOnTx(ctx, stdSQLTx{tx}, checkQuota)
}

func (l *Ledger) loadVerifiedStateOnTx(ctx context.Context, tx sqlTxRunner, checkQuota bool) ([]verifiedRecord, []verifiedCharge, int64, []paidBaselineRatchet, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, 0, nil, err
	}
	var (
		storedDigest      string
		tStoredDigest     string
		storedPub         []byte
		tStoredPub        string
		storedPath        string
		tStoredPath       string
		lastFence         int64
		tLastFence        string
		storedStateDigest string
		tStateDigest      string
		storedSeal        []byte
		tStoredSeal       string
	)
	if err := tx.QueryRowContext(ctx,
		`SELECT machine_digest, typeof(machine_digest),
		        public_key, typeof(public_key),
		        canonical_path, typeof(canonical_path),
		        last_fence, typeof(last_fence),
		        state_digest, typeof(state_digest),
		        meta_seal, typeof(meta_seal)
		 FROM ledger_meta WHERE id = 1`,
	).Scan(
		&storedDigest, &tStoredDigest,
		&storedPub, &tStoredPub,
		&storedPath, &tStoredPath,
		&lastFence, &tLastFence,
		&storedStateDigest, &tStateDigest,
		&storedSeal, &tStoredSeal,
	); err != nil {
		if cerr := contextErr(ctx, err); cerr != nil {
			return nil, nil, 0, nil, cerr
		}
		return nil, nil, 0, nil, fmt.Errorf("%w: load ledger_meta: %v", ErrCorruptLedger, err)
	}
	if tStoredDigest != "text" || tStoredPub != "blob" || tStoredPath != "text" ||
		tLastFence != "integer" || tStateDigest != "text" || tStoredSeal != "blob" {
		return nil, nil, 0, nil, fmt.Errorf("%w: non-canonical SQLite storage class in ledger_meta", ErrCorruptLedger)
	}
	if storedDigest != l.machineDigest || !bytes.Equal(storedPub, l.pub) || storedPath != l.realPath || lastFence < 0 {
		return nil, nil, 0, nil, fmt.Errorf("%w: ledger_meta identity mismatch", ErrCorruptLedger)
	}
	if err := l.verifyMetaSeal(storedDigest, storedPub, storedPath, lastFence, storedStateDigest, storedSeal); err != nil {
		return nil, nil, 0, nil, err
	}

	rows, err := tx.QueryContext(ctx,
		`SELECT request_id, typeof(request_id),
		        request_digest, typeof(request_digest),
		        request_json, typeof(request_json),
		        owner, typeof(owner),
		        task_id, typeof(task_id),
		        generation, typeof(generation),
		        state, typeof(state),
		        fence, typeof(fence),
		        unit, typeof(unit),
		        effective_duration_sec, typeof(effective_duration_sec),
		        granted_accelerators_json, typeof(granted_accelerators_json),
		        paid_base_used_floor, typeof(paid_base_used_floor),
		        paid_created_at_ns, typeof(paid_created_at_ns),
		        cost, typeof(cost),
		        reason, typeof(reason),
		        result, typeof(result),
		        signature, typeof(signature),
		        record_seal, typeof(record_seal),
		        decision_json, typeof(decision_json)
		 FROM decisions
		 ORDER BY fence ASC, created_at_ns ASC, request_id ASC`,
	)
	if err != nil {
		if cerr := contextErr(ctx, err); cerr != nil {
			return nil, nil, 0, nil, cerr
		}
		return nil, nil, 0, nil, fmt.Errorf("query persisted decisions: %w", err)
	}
	defer rows.Close()

	var records []verifiedRecord
	byID := make(map[string]Decision)
	remainingReleased := make(map[string]Decision)
	remainingPaid := make(map[string]int)
	var expectedFence int64 = 1
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return nil, nil, 0, nil, err
		}
		rec, err := l.scanAndVerifyRecord(rows)
		if err != nil {
			if cerr := contextErr(ctx, err); cerr != nil {
				return nil, nil, 0, nil, cerr
			}
			return nil, nil, 0, nil, err
		}
		reqID := rec.dec.Request.Job.Request.RequestID
		if _, dup := byID[reqID]; dup {
			return nil, nil, 0, nil, fmt.Errorf("%w: duplicate decision request_id %q", ErrCorruptLedger, reqID)
		}
		if rec.dec.State == Denied {
			if rec.dec.Fence != 0 {
				return nil, nil, 0, nil, fmt.Errorf("%w: denied decision %q has non-zero fence %d", ErrCorruptLedger, reqID, rec.dec.Fence)
			}
		} else {
			if rec.dec.Fence != expectedFence {
				return nil, nil, 0, nil, fmt.Errorf("%w: missing or out-of-sequence fence (got %d, want %d)", ErrCorruptLedger, rec.dec.Fence, expectedFence)
			}
			expectedFence++
			if rec.dec.State == Released {
				remainingReleased[reqID] = rec.dec
			}
			if rec.dec.Request.Job.Paid != nil {
				remainingPaid[reqID] = len(records)
			}
		}
		byID[reqID] = rec.dec
		records = append(records, rec)
	}
	if err := rows.Err(); err != nil {
		if cerr := contextErr(ctx, err); cerr != nil {
			return nil, nil, 0, nil, cerr
		}
		return nil, nil, 0, nil, fmt.Errorf("iterate persisted decisions: %w", err)
	}
	if expectedFence-1 != lastFence {
		return nil, nil, 0, nil, fmt.Errorf("%w: incomplete fence sequence (verified 1..%d, ledger_meta.last_fence=%d)", ErrCorruptLedger, expectedFence-1, lastFence)
	}

	chargeRows, err := tx.QueryContext(ctx,
		`SELECT request_id, typeof(request_id),
		        owner, typeof(owner),
		        task_id, typeof(task_id),
		        generation, typeof(generation),
		        fence, typeof(fence),
		        amount, typeof(amount)
		 FROM charges
		 ORDER BY request_id ASC`,
	)
	if err != nil {
		if cerr := contextErr(ctx, err); cerr != nil {
			return nil, nil, 0, nil, cerr
		}
		return nil, nil, 0, nil, fmt.Errorf("query persisted charges: %w", err)
	}
	defer chargeRows.Close()

	var charges []verifiedCharge
	for chargeRows.Next() {
		if err := ctx.Err(); err != nil {
			return nil, nil, 0, nil, err
		}
		var (
			reqID   string
			tReqID  string
			owner   string
			tOwner  string
			taskID  string
			tTaskID string
			genInt  int64
			tGenInt string
			fence   int64
			tFence  string
			amount  int64
			tAmount string
		)
		if err := chargeRows.Scan(
			&reqID, &tReqID,
			&owner, &tOwner,
			&taskID, &tTaskID,
			&genInt, &tGenInt,
			&fence, &tFence,
			&amount, &tAmount,
		); err != nil {
			if cerr := contextErr(ctx, err); cerr != nil {
				return nil, nil, 0, nil, cerr
			}
			return nil, nil, 0, nil, fmt.Errorf("scan persisted charge: %w", err)
		}
		if tReqID != "text" || tOwner != "text" || tTaskID != "text" ||
			tGenInt != "integer" || tFence != "integer" || tAmount != "integer" {
			return nil, nil, 0, nil, fmt.Errorf("%w: non-canonical SQLite storage class in charges for %q", ErrCorruptLedger, reqID)
		}
		dec, ok := remainingReleased[reqID]
		if !ok {
			return nil, nil, 0, nil, fmt.Errorf("%w: duplicate, orphaned, or non-released charge row for %q", ErrCorruptLedger, reqID)
		}
		delete(remainingReleased, reqID)
		if genInt < 0 ||
			dec.Request.Job.Request.Owner != owner ||
			dec.Request.Job.TaskID != taskID ||
			dec.Request.Job.Generation != uint64(genInt) ||
			dec.Fence != fence ||
			dec.Cost != amount {
			return nil, nil, 0, nil, fmt.Errorf("%w: charge row disagrees with released decision %q", ErrCorruptLedger, reqID)
		}
		charges = append(charges, verifiedCharge{
			requestID:  reqID,
			owner:      owner,
			taskID:     taskID,
			generation: uint64(genInt),
			fence:      fence,
			amount:     amount,
		})
	}
	if err := chargeRows.Err(); err != nil {
		if cerr := contextErr(ctx, err); cerr != nil {
			return nil, nil, 0, nil, cerr
		}
		return nil, nil, 0, nil, fmt.Errorf("iterate persisted charges: %w", err)
	}
	if len(remainingReleased) != 0 {
		return nil, nil, 0, nil, fmt.Errorf("%w: missing %d charge row(s) for released decisions", ErrCorruptLedger, len(remainingReleased))
	}

	// Enforce an exact 1-to-1 bijection between quota_reservations and signed
	// paid grants using canonical SQLite storage classes (TEXT/INTEGER),
	// consuming each verified grant ID strictly once, authenticating immutable
	// (account, bucket, reset_ns, units, created_at_ns), enforcing the durable
	// base_used floor, and recording any legitimate monotonic base_used increases
	// to be persisted and sealed into decisions + ledger_meta.
	var ratchets []paidBaselineRatchet
	if checkQuota {
		qRows, err := tx.QueryContext(ctx,
			`SELECT reservation_id, typeof(reservation_id),
			        account, typeof(account),
			        bucket, typeof(bucket),
			        reset_ns, typeof(reset_ns),
			        units, typeof(units),
			        base_used, typeof(base_used),
			        created_at_ns, typeof(created_at_ns)
			 FROM quota_reservations
			 ORDER BY reservation_id ASC`,
		)
		if err != nil {
			if cerr := contextErr(ctx, err); cerr != nil {
				return nil, nil, 0, nil, cerr
			}
			return nil, nil, 0, nil, fmt.Errorf("query persisted quota reservations: %w", err)
		}
		defer qRows.Close()

		for qRows.Next() {
			if err := ctx.Err(); err != nil {
				return nil, nil, 0, nil, err
			}
			var (
				resID        string
				tResID       string
				qAccount     string
				tAccount     string
				qBucket      string
				tBucket      string
				qResetNS     int64
				tResetNS     string
				qUnits       int64
				tUnits       string
				qBaseUsed    int64
				tBaseUsed    string
				qCreatedAtNS int64
				tCreatedAtNS string
			)
			if err := qRows.Scan(
				&resID, &tResID,
				&qAccount, &tAccount,
				&qBucket, &tBucket,
				&qResetNS, &tResetNS,
				&qUnits, &tUnits,
				&qBaseUsed, &tBaseUsed,
				&qCreatedAtNS, &tCreatedAtNS,
			); err != nil {
				if cerr := contextErr(ctx, err); cerr != nil {
					return nil, nil, 0, nil, cerr
				}
				return nil, nil, 0, nil, fmt.Errorf("scan persisted quota reservation: %w", err)
			}
			if tResID != "text" || tAccount != "text" || tBucket != "text" ||
				tResetNS != "integer" || tUnits != "integer" ||
				tBaseUsed != "integer" || tCreatedAtNS != "integer" {
				return nil, nil, 0, nil, fmt.Errorf("%w: non-canonical SQLite storage class in quota_reservations for %q", ErrCorruptLedger, resID)
			}
			recIdx, exists := remainingPaid[resID]
			if !exists {
				return nil, nil, 0, nil, fmt.Errorf("%w: orphan or duplicate quota_reservations row %q", ErrCorruptLedger, resID)
			}
			delete(remainingPaid, resID)
			rec := records[recIdx]
			paid := rec.dec.Request.Job.Paid
			if qAccount != paid.Account ||
				qBucket != paid.Bucket ||
				qResetNS != paid.Reset.UTC().UnixNano() ||
				qUnits != paid.Units ||
				qCreatedAtNS != rec.paidCreatedAtNS ||
				qBaseUsed < rec.paidBaseUsedFloor {
				return nil, nil, 0, nil, fmt.Errorf("%w: quota_reservations integrity mismatch for paid grant %q", ErrCorruptLedger, resID)
			}
			if qBaseUsed > rec.paidBaseUsedFloor {
				ratchets = append(ratchets, paidBaselineRatchet{
					recordIdx: recIdx,
					requestID: resID,
					newFloor:  qBaseUsed,
				})
			}
		}
		if err := qRows.Err(); err != nil {
			if cerr := contextErr(ctx, err); cerr != nil {
				return nil, nil, 0, nil, cerr
			}
			return nil, nil, 0, nil, fmt.Errorf("iterate persisted quota reservations: %w", err)
		}
		if len(remainingPaid) != 0 {
			return nil, nil, 0, nil, fmt.Errorf("%w: missing %d quota_reservations row(s) for paid grants", ErrCorruptLedger, len(remainingPaid))
		}
	}

	gotStateDigest, err := computeLedgerStateDigest(records, charges)
	if err != nil {
		return nil, nil, 0, nil, err
	}
	if gotStateDigest != storedStateDigest {
		return nil, nil, 0, nil, fmt.Errorf("%w: ledger state digest mismatch (record rollback, deletion, or charge tampering detected)", ErrCorruptLedger)
	}

	return records, charges, lastFence, ratchets, nil
}

func (l *Ledger) reconstructSchedulerFromRecords(records []verifiedRecord) (*fabrica.Scheduler, error) {
	// Pin Fabrica's clock to a fixed anchor so expired holds remain reserved in
	// Fabrica until Finish transitions them to Released.
	sched, err := fabrica.NewScheduler(
		fabrica.Inventory{Machines: []fabrica.Machine{cloneMachine(l.machine)}},
		fabrica.WithClock(fabrica.NewManualClock(time.Unix(0, 0).UTC())),
	)
	if err != nil {
		return nil, err
	}

	for _, rec := range records {
		if rec.dec.State != Granted && rec.dec.State != Running {
			continue
		}
		effSec := rec.effSec
		if effSec <= 0 {
			effSec = rec.dec.Request.Job.Request.DurationSeconds
		}
		holdReq := cloneReserveRequest(rec.dec.Request.Job.Request)
		holdReq.TTL = 0
		holdReq.DurationSeconds = effSec
		if len(rec.accelerators) > 0 {
			exact := make([]fabrica.AcceleratorRequirement, len(rec.accelerators))
			for i, g := range rec.accelerators {
				exact[i] = fabrica.AcceleratorRequirement{
					Model:      g.Model,
					Count:      g.Count,
					MinVRAMMiB: g.VRAMMiB,
				}
			}
			holdReq.Accelerators = exact
		}
		if _, err := sched.Reserve(holdReq); err != nil {
			return nil, fmt.Errorf("%w: replay active hold %q into fabrica: %v", ErrCorruptLedger, rec.dec.Request.Job.Request.RequestID, err)
		}
	}
	return sched, nil
}

func maxVerifiedGeneration(records []verifiedRecord, owner, taskID string) (uint64, bool) {
	var maxGen uint64
	var found bool
	for _, rec := range records {
		if rec.dec.State == Denied {
			continue
		}
		if rec.dec.Request.Job.Request.Owner != owner || rec.dec.Request.Job.TaskID != taskID {
			continue
		}
		if !found || rec.dec.Request.Job.Generation > maxGen {
			maxGen = rec.dec.Request.Job.Generation
			found = true
		}
	}
	return maxGen, found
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

type rowScanner interface {
	Scan(dest ...any) error
}

func (l *Ledger) scanAndVerifyRecord(s rowScanner) (verifiedRecord, error) {
	var (
		requestID         string
		tRequestID        string
		requestDigest     string
		tRequestDigest    string
		requestJSON       string
		tRequestJSON      string
		owner             string
		tOwner            string
		taskID            string
		tTaskID           string
		generation        int64
		tGeneration       string
		state             string
		tState            string
		fence             int64
		tFence            string
		unit              string
		tUnit             string
		effSec            int64
		tEffSec           string
		accelsJSON        string
		tAccelsJSON       string
		paidBaseUsedFloor int64
		tPaidBaseFloor    string
		paidCreatedAtNS   int64
		tPaidCreatedNS    string
		cost              int64
		tCost             string
		reason            string
		tReason           string
		result            []byte
		tResult           string
		signature         []byte
		tSignature        string
		recordSeal        []byte
		tRecordSeal       string
		decisionJSON      string
		tDecisionJSON     string
	)
	if err := s.Scan(
		&requestID, &tRequestID,
		&requestDigest, &tRequestDigest,
		&requestJSON, &tRequestJSON,
		&owner, &tOwner,
		&taskID, &tTaskID,
		&generation, &tGeneration,
		&state, &tState,
		&fence, &tFence,
		&unit, &tUnit,
		&effSec, &tEffSec,
		&accelsJSON, &tAccelsJSON,
		&paidBaseUsedFloor, &tPaidBaseFloor,
		&paidCreatedAtNS, &tPaidCreatedNS,
		&cost, &tCost,
		&reason, &tReason,
		&result, &tResult,
		&signature, &tSignature,
		&recordSeal, &tRecordSeal,
		&decisionJSON, &tDecisionJSON,
	); err != nil {
		return verifiedRecord{}, err
	}
	if tRequestID != "text" || tRequestDigest != "text" || tRequestJSON != "text" ||
		tOwner != "text" || tTaskID != "text" || tGeneration != "integer" ||
		tState != "text" || tFence != "integer" || tUnit != "text" ||
		tEffSec != "integer" || tAccelsJSON != "text" ||
		tPaidBaseFloor != "integer" || tPaidCreatedNS != "integer" ||
		tCost != "integer" || tReason != "text" ||
		(tResult != "null" && tResult != "blob") ||
		tSignature != "blob" || tRecordSeal != "blob" || tDecisionJSON != "text" {
		return verifiedRecord{}, fmt.Errorf("%w: non-canonical SQLite storage class in decisions for %q", ErrCorruptLedger, requestID)
	}

	var dec Decision
	if err := json.Unmarshal([]byte(decisionJSON), &dec); err != nil {
		return verifiedRecord{}, fmt.Errorf("%w: unmarshal decision %q: %v", ErrCorruptLedger, requestID, err)
	}
	if err := VerifyDecision(dec, l.pub); err != nil {
		return verifiedRecord{}, fmt.Errorf("%w: verify decision %q: %v", ErrCorruptLedger, requestID, err)
	}
	dec = normalizeDecision(dec)

	genMatch := generation >= 0 && dec.Request.Job.Generation == uint64(generation)
	if dec.State == Denied && dec.Request.Job.Generation > math.MaxInt64 {
		genMatch = generation == -1
	}
	if dec.Request.Job.Request.RequestID != requestID ||
		dec.Request.Job.Request.Owner != owner ||
		dec.Request.Job.TaskID != taskID ||
		!genMatch ||
		dec.State != state ||
		dec.Fence != fence ||
		dec.Unit != unit ||
		dec.Cost != cost ||
		dec.Reason != reason ||
		!bytes.Equal(dec.Result, result) ||
		!bytes.Equal(dec.Signature, signature) {
		return verifiedRecord{}, fmt.Errorf("%w: row columns disagree with signed decision %q", ErrCorruptLedger, requestID)
	}
	_, decReqBytes, decReqDigest, err := canonicalizeRequest(dec.Request)
	if err != nil || decReqDigest != requestDigest || !bytes.Equal(decReqBytes, []byte(requestJSON)) {
		return verifiedRecord{}, fmt.Errorf("%w: stored request mismatch for %q", ErrCorruptLedger, requestID)
	}
	if dec.State != Denied && (!isValidUnit(dec.Unit) || dec.Fence <= 0) {
		return verifiedRecord{}, fmt.Errorf("%w: invalid fence/unit on non-denied decision %q", ErrCorruptLedger, requestID)
	}
	if dec.State != Denied && dec.Request.Job.Paid != nil {
		if paidBaseUsedFloor < 0 || paidCreatedAtNS <= 0 {
			return verifiedRecord{}, fmt.Errorf("%w: missing sealed paid quota metadata for %q", ErrCorruptLedger, requestID)
		}
	} else if paidBaseUsedFloor != 0 || paidCreatedAtNS != 0 {
		return verifiedRecord{}, fmt.Errorf("%w: unexpected paid quota metadata on non-paid decision %q", ErrCorruptLedger, requestID)
	}

	var accels []fabrica.AcceleratorGrant
	if strings.TrimSpace(accelsJSON) != "" {
		if err := json.Unmarshal([]byte(accelsJSON), &accels); err != nil {
			return verifiedRecord{}, fmt.Errorf("%w: unmarshal granted accelerators for %q: %v", ErrCorruptLedger, requestID, err)
		}
	}
	accels = canonicalAcceleratorGrants(accels)
	if err := l.verifyRecordSeal(requestID, effSec, accels, paidBaseUsedFloor, paidCreatedAtNS, dec.Signature, recordSeal); err != nil {
		return verifiedRecord{}, err
	}

	return verifiedRecord{
		dec:               dec,
		reqBytes:          []byte(requestJSON),
		reqDigest:         requestDigest,
		effSec:            effSec,
		accelerators:      accels,
		paidBaseUsedFloor: paidBaseUsedFloor,
		paidCreatedAtNS:   paidCreatedAtNS,
		recordSeal:        slices.Clone(recordSeal),
	}, nil
}

func insertDecisionTx(
	ctx context.Context,
	tx *sql.Tx,
	d Decision,
	reqBytes []byte,
	reqDigest string,
	effSec int64,
	accels []fabrica.AcceleratorGrant,
	paidBaseUsedFloor int64,
	paidCreatedAtNS int64,
	recordSeal []byte,
	now time.Time,
) error {
	decJSON, err := json.Marshal(d)
	if err != nil {
		return fmt.Errorf("marshal decision: %w", err)
	}
	normAccels := canonicalAcceleratorGrants(accels)
	accelsJSON := "[]"
	if len(normAccels) > 0 {
		b, err := json.Marshal(normAccels)
		if err != nil {
			return fmt.Errorf("marshal granted accelerators: %w", err)
		}
		accelsJSON = string(b)
	}
	var expiresNS int64
	if !d.Expires.IsZero() {
		expiresNS = d.Expires.UTC().UnixNano()
	}
	var genInt int64 = -1
	if d.Request.Job.Generation <= math.MaxInt64 {
		genInt = int64(d.Request.Job.Generation)
	}
	_, err = tx.ExecContext(ctx,
		`INSERT INTO decisions (
			request_id, request_digest, request_json, owner, task_id, generation,
			state, fence, unit, expires_ns, effective_duration_sec, granted_accelerators_json,
			paid_base_used_floor, paid_created_at_ns,
			cost, reason, result, signature, record_seal, decision_json, created_at_ns
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		d.Request.Job.Request.RequestID,
		reqDigest,
		string(reqBytes),
		d.Request.Job.Request.Owner,
		d.Request.Job.TaskID,
		genInt,
		d.State,
		d.Fence,
		d.Unit,
		expiresNS,
		effSec,
		accelsJSON,
		paidBaseUsedFloor,
		paidCreatedAtNS,
		d.Cost,
		d.Reason,
		d.Result,
		d.Signature,
		recordSeal,
		string(decJSON),
		now.UTC().UnixNano(),
	)
	if err != nil {
		return fmt.Errorf("insert decision %q: %w", d.Request.Job.Request.RequestID, err)
	}
	return nil
}

func validateMachineUTF8(m fabrica.Machine) error {
	if !utf8.ValidString(m.ID) {
		return errors.New("machine id must be valid UTF-8")
	}
	for k, v := range m.Labels {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return errors.New("machine labels must be valid UTF-8")
		}
	}
	for _, a := range m.Accelerators {
		if !utf8.ValidString(a.Model) {
			return errors.New("machine accelerator model must be valid UTF-8")
		}
	}
	for k := range m.Cost.AccelPerUnitPerSec {
		if !utf8.ValidString(k) {
			return errors.New("machine cost accelerator model must be valid UTF-8")
		}
	}
	return nil
}

func validateRequestUTF8(req Request) error {
	j := req.Job
	r := j.Request
	for _, s := range []string{
		r.RequestID, r.Owner, string(r.Packing),
		j.TaskID, j.Provider, j.Profile, j.Isolation, j.ProfileDigest,
		req.ProtocolID,
		req.Agreement.Schema, req.Agreement.PredecessorDigest, req.Agreement.TermsDigest,
		req.Agreement.ProposalDigest, req.Agreement.AgreementDigest,
		req.Agreement.Terms.Budget.Currency,
		req.Agreement.Terms.CompletionWindow.Earliest, req.Agreement.Terms.CompletionWindow.Latest,
	} {
		if !utf8.ValidString(s) {
			return errors.New("request contains invalid UTF-8")
		}
	}
	for _, s := range j.Outputs {
		if !utf8.ValidString(s) {
			return errors.New("job outputs contain invalid UTF-8")
		}
	}
	if j.Paid != nil {
		if !utf8.ValidString(j.Paid.Account) || !utf8.ValidString(j.Paid.Bucket) {
			return errors.New("job paid allowance contains invalid UTF-8")
		}
	}
	for _, a := range r.Accelerators {
		if !utf8.ValidString(a.Model) {
			return errors.New("accelerator requirement contains invalid UTF-8")
		}
	}
	for k, v := range r.RequiredLabels {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return errors.New("required labels contain invalid UTF-8")
		}
	}
	for k, v := range r.ForbiddenLabels {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return errors.New("forbidden labels contain invalid UTF-8")
		}
	}
	for _, s := range r.AllowedMachines {
		if !utf8.ValidString(s) {
			return errors.New("allowed machines contain invalid UTF-8")
		}
	}
	for _, s := range r.ExcludedMachines {
		if !utf8.ValidString(s) {
			return errors.New("excluded machines contain invalid UTF-8")
		}
	}
	for _, list := range [][]string{
		req.Agreement.Terms.Parties,
		req.Agreement.Terms.DataRegions,
		req.Agreement.Terms.Tools.Allowed,
		req.Agreement.Terms.Tools.Required,
		req.Agreement.Terms.Review.AllowedModes,
		req.Agreement.Terms.Review.RequiredModes,
	} {
		for _, s := range list {
			if !utf8.ValidString(s) {
				return errors.New("agreement terms contain invalid UTF-8")
			}
		}
	}
	for _, a := range req.Agreement.Approvals {
		for _, s := range []string{
			a.Schema, a.PartyID, a.TermsDigest, a.PredecessorDigest,
			a.ProposalDigest, a.ApprovedAt, a.PublicKey, a.Signature,
		} {
			if !utf8.ValidString(s) {
				return errors.New("agreement approval contains invalid UTF-8")
			}
		}
	}
	return nil
}

func canonicalAcceleratorGrants(grants []fabrica.AcceleratorGrant) []fabrica.AcceleratorGrant {
	if len(grants) == 0 {
		return nil
	}
	out := slices.Clone(grants)
	slices.SortFunc(out, func(a, b fabrica.AcceleratorGrant) int {
		if a.Model != b.Model {
			return strings.Compare(a.Model, b.Model)
		}
		if a.VRAMMiB != b.VRAMMiB {
			if a.VRAMMiB < b.VRAMMiB {
				return -1
			}
			return 1
		}
		if a.Count < b.Count {
			return -1
		}
		if a.Count > b.Count {
			return 1
		}
		return 0
	})
	return out
}

func deterministicUnit(machineID, requestID, taskID string, generation uint64, fence int64) string {
	h := sha256.New()
	fmt.Fprintf(h, "%s\x00%s\x00%s\x00%s\x00%d\x00%d",
		unitSigningDomain, machineID, requestID, taskID, generation, fence)
	sum := h.Sum(nil)
	return unitPrefix + hex.EncodeToString(sum[:16]) + unitSuffix
}

func isValidUnit(u string) bool {
	if !strings.HasPrefix(u, unitPrefix) || !strings.HasSuffix(u, unitSuffix) {
		return false
	}
	hexPart := strings.TrimSuffix(strings.TrimPrefix(u, unitPrefix), unitSuffix)
	if len(hexPart) != 32 {
		return false
	}
	for i := 0; i < len(hexPart); i++ {
		c := hexPart[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func machineIsolation(m fabrica.Machine) string {
	if iso := strings.TrimSpace(m.Labels["isolation"]); iso != "" {
		return iso
	}
	return Cooperative
}

func supportsIsolation(m fabrica.Machine, requested string) bool {
	if requested == "" {
		return true
	}
	supported := machineIsolation(m)
	if requested == supported {
		return true
	}
	return requested == Cooperative && supported == Isolated
}

func validateTTLConsistency(r fabrica.ReserveRequest) error {
	if r.TTL < 0 {
		return errors.New("ttl must be non-negative")
	}
	if r.TTL != 0 && r.DurationSeconds != 0 {
		if r.DurationSeconds <= 0 || r.DurationSeconds > math.MaxInt64/int64(time.Second) {
			return errors.New("duration_seconds out of range")
		}
		if r.TTL != time.Duration(r.DurationSeconds)*time.Second {
			return errors.New("conflicting ttl and duration_seconds")
		}
	}
	return nil
}

func ceilSeconds(d time.Duration) (int64, error) {
	if d <= 0 {
		return 0, errors.New("duration must be positive")
	}
	sec := int64(d / time.Second)
	if d%time.Second != 0 {
		if sec == math.MaxInt64 {
			return 0, errors.New("duration overflow")
		}
		sec++
	}
	return sec, nil
}

func normalizeTime(t time.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return t.UTC()
}

func canonicalizeRequest(req Request) (Request, []byte, string, error) {
	c := cloneRequest(req)
	c.Job.Deadline = normalizeTime(c.Job.Deadline)
	if c.Job.Paid != nil {
		c.Job.Paid.Reset = normalizeTime(c.Job.Paid.Reset)
	}
	if c.Job.Request.TTL > 0 && c.Job.Request.DurationSeconds == 0 {
		sec, err := ceilSeconds(c.Job.Request.TTL)
		if err != nil {
			return Request{}, nil, "", err
		}
		c.Job.Request.DurationSeconds = sec
	}
	c.Job.Request.TTL = 0

	b, err := json.Marshal(c)
	if err != nil {
		return Request{}, nil, "", err
	}
	sum := sha256.Sum256(b)
	return c, b, "sha256:" + hex.EncodeToString(sum[:]), nil
}

func normalizeDecision(d Decision) Decision {
	out := cloneDecision(d)
	out.Expires = normalizeTime(out.Expires)
	out.Request.Job.Deadline = normalizeTime(out.Request.Job.Deadline)
	if out.Request.Job.Paid != nil {
		out.Request.Job.Paid.Reset = normalizeTime(out.Request.Job.Paid.Reset)
	}
	if out.Request.Job.Request.TTL > 0 && out.Request.Job.Request.DurationSeconds == 0 {
		if sec, err := ceilSeconds(out.Request.Job.Request.TTL); err == nil {
			out.Request.Job.Request.DurationSeconds = sec
		}
	}
	out.Request.Job.Request.TTL = 0
	if len(out.Result) == 0 {
		out.Result = nil
	}
	return out
}

func canonicalMachine(m fabrica.Machine) ([]byte, string, error) {
	c := cloneMachine(m)
	slices.SortFunc(c.Accelerators, func(a, b fabrica.Accelerator) int {
		if a.Model != b.Model {
			return strings.Compare(a.Model, b.Model)
		}
		if a.VRAMMiB != b.VRAMMiB {
			if a.VRAMMiB < b.VRAMMiB {
				return -1
			}
			return 1
		}
		if a.Count < b.Count {
			return -1
		}
		if a.Count > b.Count {
			return 1
		}
		return 0
	})
	if len(c.Labels) == 0 {
		c.Labels = nil
	}
	if len(c.Accelerators) == 0 {
		c.Accelerators = nil
	}
	if len(c.Cost.AccelPerUnitPerSec) == 0 {
		c.Cost.AccelPerUnitPerSec = nil
	}
	b, err := json.Marshal(c)
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(b)
	return b, "sha256:" + hex.EncodeToString(sum[:]), nil
}

func cloneMachine(m fabrica.Machine) fabrica.Machine {
	out := m
	if m.Labels != nil {
		out.Labels = make(map[string]string, len(m.Labels))
		for k, v := range m.Labels {
			out.Labels[k] = v
		}
	}
	if m.Accelerators != nil {
		out.Accelerators = slices.Clone(m.Accelerators)
	}
	if m.Cost.AccelPerUnitPerSec != nil {
		out.Cost.AccelPerUnitPerSec = make(map[string]int64, len(m.Cost.AccelPerUnitPerSec))
		for k, v := range m.Cost.AccelPerUnitPerSec {
			out.Cost.AccelPerUnitPerSec[k] = v
		}
	}
	return out
}

func cloneReserveRequest(r fabrica.ReserveRequest) fabrica.ReserveRequest {
	out := r
	if r.Accelerators != nil {
		out.Accelerators = slices.Clone(r.Accelerators)
	}
	if r.RequiredLabels != nil {
		out.RequiredLabels = make(map[string]string, len(r.RequiredLabels))
		for k, v := range r.RequiredLabels {
			out.RequiredLabels[k] = v
		}
	}
	if r.ForbiddenLabels != nil {
		out.ForbiddenLabels = make(map[string]string, len(r.ForbiddenLabels))
		for k, v := range r.ForbiddenLabels {
			out.ForbiddenLabels[k] = v
		}
	}
	if r.AllowedMachines != nil {
		out.AllowedMachines = slices.Clone(r.AllowedMachines)
	}
	if r.ExcludedMachines != nil {
		out.ExcludedMachines = slices.Clone(r.ExcludedMachines)
	}
	return out
}

func cloneAllowance(a *Allowance) *Allowance {
	if a == nil {
		return nil
	}
	cp := *a
	return &cp
}

func cloneRequest(req Request) Request {
	out := req
	out.Job.Request = cloneReserveRequest(req.Job.Request)
	if req.Job.Outputs != nil {
		out.Job.Outputs = slices.Clone(req.Job.Outputs)
	}
	out.Job.Paid = cloneAllowance(req.Job.Paid)
	if req.Agreement.Approvals != nil {
		out.Agreement.Approvals = slices.Clone(req.Agreement.Approvals)
	}
	if req.Agreement.Terms.Parties != nil {
		out.Agreement.Terms.Parties = slices.Clone(req.Agreement.Terms.Parties)
	}
	if req.Agreement.Terms.DataRegions != nil {
		out.Agreement.Terms.DataRegions = slices.Clone(req.Agreement.Terms.DataRegions)
	}
	if req.Agreement.Terms.Tools.Allowed != nil {
		out.Agreement.Terms.Tools.Allowed = slices.Clone(req.Agreement.Terms.Tools.Allowed)
	}
	if req.Agreement.Terms.Tools.Required != nil {
		out.Agreement.Terms.Tools.Required = slices.Clone(req.Agreement.Terms.Tools.Required)
	}
	if req.Agreement.Terms.Review.AllowedModes != nil {
		out.Agreement.Terms.Review.AllowedModes = slices.Clone(req.Agreement.Terms.Review.AllowedModes)
	}
	if req.Agreement.Terms.Review.RequiredModes != nil {
		out.Agreement.Terms.Review.RequiredModes = slices.Clone(req.Agreement.Terms.Review.RequiredModes)
	}
	return out
}

func cloneDecision(d Decision) Decision {
	out := d
	out.Request = cloneRequest(d.Request)
	if d.Result != nil {
		out.Result = slices.Clone(d.Result)
	}
	if d.Signature != nil {
		out.Signature = slices.Clone(d.Signature)
	}
	return out
}
