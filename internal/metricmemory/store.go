package metricmemory

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"syscall"
	"time"

	m "github.com/WillBeebe/nectere/v2/internal/metricmemory/frame"
	"golang.org/x/sys/unix"
)

const (
	databaseName = "metrics-v1.sqlite"
	retention    = 30 * 24 * time.Hour
)

var (
	// ErrConflict indicates a changed retry, skipped sequence or closed boot.
	ErrConflict = errors.New("metrics: conflicting record")
	// ErrCorrupt stops collection on damaged data or an unsupported schema.
	ErrCorrupt = errors.New("metrics: invalid ledger")
	// ErrFull means that more space is needed before the writer can retry.
	ErrFull    = errors.New("metrics: storage full")
	errPrivate = errors.New("metrics: unsafe storage path")
	errInvalid = errors.New("metrics: invalid frame")
	errStorage = errors.New("metrics: storage unavailable")
)

// Store owns the single daemon writer for a private directory. The v1 database
// has one producer (daemon_all) and one root projection; neither is a free label.
// All access is serialized on one connection. Caller deadlines bound pool waits.
type Store struct {
	db      *sql.DB
	dir     *os.File
	path    string
	key     []byte
	epoch   int64
	now     func() time.Time
	corrupt atomic.Bool
}

// Open opens the daemon's metrics ledger. The runner registers the sqlite
// driver. The caller must Close the returned Store before another writer opens.
func Open(ctx context.Context, dataDir string) (*Store, error) {
	return openAt(ctx, dataDir, time.Now().UnixMilli())
}

// The first consent epoch begins when the runner opts in, not when a delayed
// disk open finally succeeds. Reopening always uses the persisted epoch.
func openAt(ctx context.Context, dataDir string, enabledMS int64) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dir, err := privateDirectory(dataDir)
	if err != nil {
		return nil, err
	}
	s := &Store{epoch: enabledMS, dir: dir, path: filepath.Join(dir.Name(), databaseName), now: time.Now}
	if err := s.open(ctx); err != nil {
		s.Close()
		return nil, s.sanitize(err)
	}
	return s, nil
}

// Close releases SQLite before dropping the directory lock.
func (s *Store) Close() error {
	var err error
	if s.db != nil {
		err = s.db.Close()
	}
	return s.sanitize(errors.Join(err, s.dir.Close()))
}

// Key returns a copy of the local key used to derive opaque root identifiers.
func (s *Store) Key() []byte { return slices.Clone(s.key) }

// EpochMS returns the start of this database's collection epoch.
func (s *Store) EpochMS() int64 { return s.epoch }

// Put atomically commits the delta and the next absolute checkpoint. Sequence
// zero establishes a baseline only. Retry the same frozen sample on failure:
// the transaction checks its durable receipt before deriving another delta.
func (s *Store) Put(ctx context.Context, sample m.Sample) error {
	if sample.Seq > math.MaxInt64 || sample.EndMS < s.now().Add(-retention).UnixMilli() {
		return errInvalid
	}
	body, digest, err := encode(sample)
	if err != nil {
		return err
	}
	return s.write(ctx, func(tx *sql.Tx) error {
		row := tx.QueryRowContext(ctx, `SELECT digest FROM receipt WHERE boot=? AND seq=?`, sample.Boot, sample.Seq)
		if found, err := replay(row, digest); found || err != nil {
			return err
		}
		if sample.Seq == 0 {
			// A new boot cannot close an abandoned boot's unknown tail.
			if _, err := tx.ExecContext(ctx, `UPDATE checkpoint SET state=2 WHERE state=0`); err != nil {
				return err
			}
			res, err := tx.ExecContext(ctx, `INSERT INTO checkpoint(boot,seq,end_ms,state,body,digest)
				VALUES(?,0,?,?,?,?) ON CONFLICT(boot) DO NOTHING`, sample.Boot, sample.EndMS, sample.Final, body, digest)
			if err := changedOne(res, err); err != nil {
				return err
			}
		} else if err := appendInterval(ctx, tx, sample, body, digest); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO receipt(boot,seq,end_ms,digest) VALUES(?,?,?,?)`, sample.Boot, sample.Seq, sample.EndMS, digest)
		return err
	})
}

func appendInterval(ctx context.Context, tx *sql.Tx, sample m.Sample, body, digest []byte) error {
	var raw, hash []byte
	var end int64
	err := tx.QueryRowContext(ctx, `SELECT end_ms,body,digest FROM checkpoint
		WHERE boot=? AND seq=? AND state=0`, sample.Boot, sample.Seq-1).Scan(&end, &raw, &hash)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrConflict
	}
	if err != nil {
		return err
	}
	var prev m.Sample
	if err := decode(raw, hash, &prev); err != nil {
		return err
	}
	if prev.Boot != sample.Boot || prev.Seq != sample.Seq-1 || prev.EndMS != end || prev.Final {
		return ErrCorrupt
	}
	if sample.StartMS != end {
		return ErrConflict
	}
	delta, gap := sample.Values.Delta(prev.Values)
	part := span{StartMS: min(end, sample.EndMS), EndMS: sample.EndMS, CoveredMS: sample.ElapsedMS, Values: delta}
	// A wall clock step changes attribution, not monotonic time or deltas.
	skew := sample.EndMS - end - sample.ElapsedMS
	if gap || sample.EndMS < end || skew < -1000 || skew > 1000 {
		part.Gaps = 1
	}
	payload, sum, err := encode(part)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO interval(boot,seq,end_ms,body,digest) VALUES(?,?,?,?,?)`, sample.Boot, sample.Seq, sample.EndMS, payload, sum); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE checkpoint SET seq=?,end_ms=?,state=?,body=?,digest=?
		WHERE boot=? AND seq=? AND state=0`, sample.Seq, sample.EndMS, sample.Final, body, digest, sample.Boot, sample.Seq-1)
	return changedOne(res, err)
}

func changedOne(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrConflict
	}
	return nil
}

// PutRoot records an eligible completed root once. Live and recovered rows
// must be byte-identical; the stored digest also covers the completion time.
func (s *Store) PutRoot(ctx context.Context, root m.Root) error {
	if root.EndMS < s.epoch || root.EndMS < s.now().Add(-retention).UnixMilli() {
		return errInvalid
	}
	body, digest, err := encode(root)
	if err != nil {
		return err
	}
	return s.write(ctx, func(tx *sql.Tx) error {
		row := tx.QueryRowContext(ctx, `SELECT digest FROM root WHERE id=?`, root.Key)
		if found, err := replay(row, digest); found || err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO root(id,end_ms,body,digest) VALUES(?,?,?,?)`, root.Key, root.EndMS, body, digest)
		return err
	})
}

func replay(row *sql.Row, digest []byte) (bool, error) {
	var prior []byte
	err := row.Scan(&prior)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !bytes.Equal(digest, prior) {
		return true, ErrConflict
	}
	return true, nil
}

func (s *Store) write(ctx context.Context, apply func(*sql.Tx) error) error {
	if s.corrupt.Load() {
		return ErrCorrupt
	}
	early, err := s.headroom(ctx)
	if err != nil {
		return s.sanitize(err)
	}
	// Commit reclamation independently. A failed insert (notably SQLITE_FULL)
	// must not undo the cleanup needed for the next retry to make progress.
	if err := s.transaction(ctx, func(tx *sql.Tx) error { return maintain(ctx, tx, s.now(), early) }); err != nil {
		return err
	}
	return s.transaction(ctx, apply)
}

func (s *Store) transaction(ctx context.Context, apply func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return s.sanitize(err)
	}
	defer tx.Rollback()
	if err := apply(tx); err != nil {
		return s.sanitize(err)
	}
	return s.sanitize(tx.Commit())
}

// earliestMS is the first retained observation's end time, independent of the
// requested query window. Each component uses an indexed lower bound.
func (s *Store) earliestMS(ctx context.Context) (int64, error) {
	cutoff := s.now().Add(-retention).UnixMilli()
	var earliest int64
	err := s.db.QueryRowContext(ctx, `SELECT coalesce(min(t),0) FROM (
 SELECT min(end_ms) AS t FROM interval WHERE end_ms>=? UNION ALL
 SELECT min(end_ms) FROM hour WHERE end_ms>=? UNION ALL
 SELECT min(end_ms) FROM root WHERE end_ms>=?)`, cutoff, cutoff, cutoff).Scan(&earliest)
	return earliest, s.sanitize(err)
}

// Only validated, bounded frames reach SQLite. The v1 encoding uses Go JSON's
// deterministic struct and sorted map keys. On read, canonical round-tripping
// also rejects unknown, duplicate or omitted fields and malformed fixed arrays.
type frame interface{ Validate() error }

func encode(v frame) ([]byte, []byte, error) {
	if v.Validate() != nil {
		return nil, nil, errInvalid
	}
	raw, err := json.Marshal(v)
	if err != nil || len(raw) > m.MaxFrameBytes {
		return nil, nil, errInvalid
	}
	sum := sha256.Sum256(raw)
	return raw, sum[:], nil
}

func decode(body, digest []byte, dst frame) error {
	if len(body) > m.MaxFrameBytes || json.Unmarshal(body, dst) != nil {
		return ErrCorrupt
	}
	canonical, sum, err := encode(dst)
	if err != nil || !bytes.Equal(body, canonical) || !bytes.Equal(digest, sum) {
		return ErrCorrupt
	}
	return nil
}

// Never pass SQLite row text, paths, or validation details into health output.
func (s *Store) sanitize(err error) error {
	if err == nil {
		return nil
	}
	var sqlite interface{ Code() int }
	if errors.As(err, &sqlite) {
		switch sqlite.Code() & 255 {
		case 11, 26: // SQLITE_CORRUPT or SQLITE_NOTADB
			err = ErrCorrupt
		case 13: // SQLITE_FULL
			err = ErrFull
		}
	}
	if errors.Is(err, ErrCorrupt) {
		s.corrupt.Store(true)
		return ErrCorrupt
	}
	for _, safe := range []error{context.Canceled, context.DeadlineExceeded, ErrConflict, ErrFull, errInvalid, errPrivate} {
		if errors.Is(err, safe) {
			return safe
		}
	}
	return errStorage
}

// The daemon may share a read-only parent with other users. Its owner controls
// the path below dataDir, and the metrics directory itself must be private.
func privateDirectory(dataDir string) (*os.File, error) {
	base, err := filepath.Abs(dataDir)
	if err != nil || dataDir == "" {
		return nil, errPrivate
	}
	parent := filepath.Join(base, "memoria")
	path := filepath.Join(parent, "metrics")
	// Check ancestors before creating anything, including a missing dataDir.
	for p := filepath.Dir(base); ; p = filepath.Dir(p) {
		info, err := os.Lstat(p)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, errPrivate
		}
		if err == nil {
			stat, ok := info.Sys().(*syscall.Stat_t)
			unsafeMode := info.Mode().Perm()&0022 != 0 && info.Mode()&os.ModeSticky == 0
			if !ok || !info.IsDir() || unsafeMode || stat.Uid != 0 && int(stat.Uid) != os.Geteuid() {
				return nil, errPrivate
			}
		}
		if p == filepath.Dir(p) {
			break
		}
	}
	for _, p := range []string{base, parent, path} {
		info, err := os.Lstat(p)
		if errors.Is(err, os.ErrNotExist) {
			if err := os.MkdirAll(p, 0700); err != nil {
				return nil, errStorage
			}
			info, err = os.Lstat(p)
		}
		if err != nil || !info.IsDir() || !owned(info) || info.Mode().Perm()&0022 != 0 {
			return nil, errPrivate
		}
		if p == path && info.Mode().Perm() != 0700 {
			return nil, errPrivate
		}
	}
	dir, err := os.OpenFile(path, os.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, errPrivate
	}
	if err := unix.Flock(int(dir.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		dir.Close()
		return nil, errStorage
	}
	return dir, nil
}

func owned(info os.FileInfo) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && int(stat.Uid) == os.Geteuid() && (info.IsDir() || stat.Nlink == 1)
}

// Size returns the combined database and WAL size, checking ownership and
// permissions of all SQLite side files, including pre-existing journals.
func (s *Store) Size() (int64, error) {
	locked, err := s.dir.Stat()
	if err != nil || !owned(locked) || locked.Mode().Perm() != 0700 {
		return 0, errPrivate
	}
	current, err := os.Lstat(s.dir.Name())
	if err != nil || !os.SameFile(locked, current) {
		return 0, errPrivate
	}
	var n int64
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		info, err := os.Lstat(s.path + suffix)
		if suffix != "" && errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil || !info.Mode().IsRegular() || !owned(info) || info.Mode().Perm() != 0600 {
			return 0, errPrivate
		}
		if suffix == "" || suffix == "-wal" {
			n += info.Size()
		}
	}
	return n, nil
}

func (s *Store) open(ctx context.Context) error {
	// Never attach an orphan side file to a new database. Pre-create with
	// owner-only mode so SQLite inherits it for WAL and SHM.
	if _, err := os.Lstat(s.path); errors.Is(err, os.ErrNotExist) {
		for _, suffix := range []string{"-wal", "-shm", "-journal"} {
			if _, err := os.Lstat(s.path + suffix); !errors.Is(err, os.ErrNotExist) {
				return errPrivate
			}
		}
		f, err := os.OpenFile(s.path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	if _, err := s.Size(); err != nil {
		return err
	}
	uri := url.URL{Scheme: "file", Path: s.path, RawQuery: "mode=rw&_pragma=busy_timeout(100)&_txlock=immediate&_pragma=synchronous(FULL)" +
		"&_pragma=trusted_schema(OFF)&_pragma=temp_store(MEMORY)&_pragma=wal_autocheckpoint(128)" +
		"&_pragma=journal_size_limit(1048576)&_pragma=max_page_count(57344)"}
	var err error
	s.db, err = sql.Open("sqlite", uri.String())
	if err != nil {
		return err
	}
	s.db.SetMaxOpenConns(1)
	fresh, err := s.checkSchema(ctx)
	if err != nil {
		return err
	}
	var mode string
	if err := s.db.QueryRowContext(ctx, `PRAGMA journal_mode=WAL`).Scan(&mode); err != nil {
		return err
	}
	if mode != "wal" {
		return errStorage
	}
	early, err := s.headroom(ctx)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if fresh {
		for _, stmt := range schema {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `PRAGMA user_version=1`); err != nil {
			return err
		}
		var key [32]byte
		rand.Read(key[:])
		epoch := s.epoch
		if _, err := tx.ExecContext(ctx, `INSERT INTO meta VALUES(1,?,?,?,?)`, m.Schema, key[:], epoch, metaDigest(key[:], epoch)); err != nil {
			return err
		}
	}
	var digest []byte
	err = tx.QueryRowContext(ctx, `SELECT secret,epoch_ms,digest FROM meta WHERE id=1 AND format=?`, m.Schema).Scan(&s.key, &s.epoch, &digest)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrCorrupt
	}
	if err != nil {
		return err
	}
	if len(s.key) != 32 || s.epoch <= 0 || s.epoch > m.MaxTimestampMS || !bytes.Equal(digest, metaDigest(s.key, s.epoch)) {
		return ErrCorrupt
	}
	// Open after a crash never invents a final interval or reuses a baseline.
	if _, err := tx.ExecContext(ctx, `UPDATE checkpoint SET state=2 WHERE state=0`); err != nil {
		return err
	}
	if err := maintain(ctx, tx, s.now(), early); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	_, err = s.Size()
	return err
}

// Detect accidental key or epoch changes before recovery can double-count
// roots. Keep both in the schema transaction, never in a replaceable sidecar.
func metaDigest(key []byte, epoch int64) []byte {
	data := binary.BigEndian.AppendUint64(nil, uint64(epoch))
	sum := sha256.Sum256(append(data, key...))
	return sum[:]
}

// State 0 is active, 1 has a final sample, and 2 has an unknown tail. Receipts
// remain after compaction so late retries never have to reconstruct a delta.
const bodyColumns = `body BLOB NOT NULL CHECK(length(body) BETWEEN 1 AND 16384), digest BLOB NOT NULL CHECK(length(digest)=32)`

var schema = []string{
	`CREATE TABLE meta(id INTEGER PRIMARY KEY CHECK(id=1), format TEXT NOT NULL, secret BLOB NOT NULL CHECK(length(secret)=32), epoch_ms INTEGER NOT NULL, digest BLOB NOT NULL CHECK(length(digest)=32)) STRICT`,
	`CREATE TABLE checkpoint(boot TEXT PRIMARY KEY, seq INTEGER NOT NULL, end_ms INTEGER NOT NULL, state INTEGER NOT NULL CHECK(state IN (0,1,2)), ` + bodyColumns + `) STRICT`,
	`CREATE INDEX checkpoint_state ON checkpoint(state,end_ms)`,
	`CREATE TABLE receipt(boot TEXT NOT NULL, seq INTEGER NOT NULL, end_ms INTEGER NOT NULL, digest BLOB NOT NULL CHECK(length(digest)=32), PRIMARY KEY(boot,seq)) STRICT`,
	`CREATE INDEX receipt_time ON receipt(end_ms)`,
	`CREATE TABLE interval(boot TEXT NOT NULL, seq INTEGER NOT NULL, end_ms INTEGER NOT NULL, ` + bodyColumns + `, PRIMARY KEY(boot,seq)) STRICT`,
	`CREATE INDEX interval_time ON interval(end_ms)`,
	`CREATE TABLE hour(slot INTEGER PRIMARY KEY, end_ms INTEGER NOT NULL, ` + bodyColumns + `) STRICT`,
	`CREATE INDEX hour_time ON hour(end_ms)`,
	`CREATE TABLE root(id TEXT PRIMARY KEY, end_ms INTEGER NOT NULL, ` + bodyColumns + `) STRICT`,
	`CREATE INDEX root_time ON root(end_ms)`,
}

// Reject foreign, newer and incomplete schemas before changing journal mode.
func (s *Store) checkSchema(ctx context.Context) (bool, error) {
	var version, pagesize int
	if err := s.db.QueryRowContext(ctx, `SELECT user_version,page_size FROM pragma_user_version,pragma_page_size`).Scan(&version, &pagesize); err != nil {
		return false, err
	}
	if version != 0 && version != 1 || pagesize != 4096 {
		return false, ErrCorrupt
	}
	rows, err := s.db.QueryContext(ctx, `SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL`)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var stmt string
		if err := rows.Scan(&stmt); err != nil {
			return false, err
		}
		if !slices.Contains(schema, stmt) {
			return false, ErrCorrupt
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	if count != version*len(schema) {
		return false, ErrCorrupt
	}
	return version == 0, nil
}
