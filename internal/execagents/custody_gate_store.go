package execagents

import (
	"bufio"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// --- Per-key concurrency locking & SQLite WAL idempotency store ---

func (e *CustodyGateEngine) lockIdempotencyKey(namespace, idempotencyKey string) func() {
	k := namespace + "\x00" + idempotencyKey
	e.keyLocksMu.Lock()
	kl := e.keyLocks[k]
	if kl == nil {
		kl = &custodyKeyLock{}
		e.keyLocks[k] = kl
	}
	kl.refs++
	e.keyLocksMu.Unlock()

	kl.mu.Lock()
	return func() {
		kl.mu.Unlock()
		e.keyLocksMu.Lock()
		kl.refs--
		if kl.refs == 0 {
			delete(e.keyLocks, k)
		}
		e.keyLocksMu.Unlock()
	}
}

func (e *CustodyGateEngine) lookupReplayRecord(
	ctx context.Context,
	namespace, idempotencyKey, claimDigest, payloadSHA256 string,
) (CustodyGateApplyResponse, bool, error) {
	var (
		storedClaimDigest string
		storedPayloadSHA  string
		rawResp           []byte
	)
	err := retryCustodySQLiteBusy(ctx, func() error {
		return e.db.QueryRowContext(
			ctx,
			`SELECT claim_digest, payload_sha256, response_json FROM custody_actuations WHERE namespace = ? AND idempotency_key = ?`,
			namespace, idempotencyKey,
		).Scan(&storedClaimDigest, &storedPayloadSHA, &rawResp)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return CustodyGateApplyResponse{}, false, nil
	}
	if err != nil {
		return CustodyGateApplyResponse{}, false, fmt.Errorf("custody-gate: query idempotency store: %w", err)
	}
	if subtle.ConstantTimeCompare([]byte(storedClaimDigest), []byte(claimDigest)) != 1 ||
		subtle.ConstantTimeCompare([]byte(storedPayloadSHA), []byte(payloadSHA256)) != 1 {
		return CustodyGateApplyResponse{}, false, fmt.Errorf("%w: (%s, %s) already committed with a different claim_digest or payload_sha256",
			ErrCustodyGateConflict, namespace, idempotencyKey)
	}
	var cached CustodyGateApplyResponse
	if err := json.Unmarshal(rawResp, &cached); err != nil {
		return CustodyGateApplyResponse{}, false, fmt.Errorf("custody-gate: corrupt cached response json: %w", err)
	}
	if err := VerifyCustodyGateApplyResponse(cached, e.custodianSignerPub); err != nil {
		return CustodyGateApplyResponse{}, false, fmt.Errorf("custody-gate: cached response signature verification failed: %w", err)
	}
	return cached, true, nil
}

func (e *CustodyGateEngine) persistActuationRecord(
	ctx context.Context,
	namespace, idempotencyKey, swarmID, claimDigest, payloadSHA256 string,
	resp CustodyGateApplyResponse,
) error {
	rawResp, err := json.Marshal(resp)
	if err != nil {
		return fmt.Errorf("custody-gate: marshal signed response: %w", err)
	}
	return retryCustodySQLiteBusy(ctx, func() error {
		_, execErr := e.db.ExecContext(
			ctx,
			`INSERT INTO custody_actuations(
				namespace, idempotency_key, swarm_id, claim_digest, payload_sha256,
				policy_hash, external_receipt_id, response_json, created_at_utc
			) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			namespace, idempotencyKey, swarmID, claimDigest, payloadSHA256,
			resp.PolicyHash, resp.ExternalReceiptID, rawResp, resp.TimestampUTC,
		)
		if execErr != nil {
			if strings.Contains(strings.ToLower(execErr.Error()), "unique constraint") {
				return fmt.Errorf("%w: (%s, %s) concurrently committed", ErrCustodyGateConflict, namespace, idempotencyKey)
			}
			return fmt.Errorf("custody-gate: persist actuation record: %w", execErr)
		}
		return nil
	})
}

func openCustodySQLiteWAL(dbPath string) (*sql.DB, error) {
	clean, err := checkNoSymlinkAndPerm(dbPath, 0o077, "state_db_path")
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCustodyGateConfig, err)
	}
	for _, sidecar := range []string{clean + "-wal", clean + "-shm"} {
		if _, err := checkNoSymlinkAndPerm(sidecar, 0o077, "state_db_sidecar"); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrCustodyGateConfig, err)
		}
	}
	if err := os.MkdirAll(filepath.Dir(clean), 0o700); err != nil {
		return nil, fmt.Errorf("%w: mkdir state_db_path parent: %v", ErrCustodyGateConfig, err)
	}
	// Pre-create with strict 0600 permissions so the file is never world/group-readable.
	if f, err := os.OpenFile(clean, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600); err == nil {
		_ = f.Chmod(0o600)
		_ = f.Close()
	} else if !errors.Is(err, os.ErrExist) {
		return nil, fmt.Errorf("%w: create state_db_path %s: %v", ErrCustodyGateConfig, clean, err)
	}

	absPath, err := filepath.Abs(clean)
	if err != nil {
		return nil, fmt.Errorf("%w: abs state_db_path: %v", ErrCustodyGateConfig, err)
	}
	slash := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	dsn := (&url.URL{
		Scheme:   "file",
		Path:     slash,
		RawQuery: fmt.Sprintf("_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=busy_timeout(%d)&_pragma=foreign_keys(ON)", custodyGateSQLiteBusyMS),
	}).String()

	ctx, cancel := context.WithTimeout(context.Background(), custodyGateSQLiteTimeout)
	defer cancel()

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("%w: open sqlite %s: %v", ErrCustodyGateConfig, clean, err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("%w: ping sqlite %s: %v", ErrCustodyGateConfig, clean, err)
	}
	if err := retryCustodySQLiteBusy(ctx, func() error {
		_, eErr := db.ExecContext(ctx, custodyGateSQLSchema)
		return eErr
	}); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("%w: init sqlite schema: %v", ErrCustodyGateConfig, err)
	}

	_ = os.Chmod(clean, 0o600)
	for _, sidecar := range []string{clean + "-wal", clean + "-shm"} {
		if info, sErr := os.Lstat(sidecar); sErr == nil && info.Mode().IsRegular() {
			_ = os.Chmod(sidecar, 0o600)
		}
	}
	if _, err := checkNoSymlinkAndPerm(clean, 0o077, "state_db_path"); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("%w: %w", ErrCustodyGateConfig, err)
	}
	return db, nil
}

func isCustodySQLiteBusyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "sqlite_busy") || strings.Contains(msg, "database is locked") || strings.Contains(msg, "database table is locked")
}

func retryCustodySQLiteBusy(ctx context.Context, fn func() error) error {
	var err error
	backoff := 2 * time.Millisecond
	for attempt := 0; attempt < 8; attempt++ {
		if err = fn(); err == nil || !isCustodySQLiteBusyErr(err) {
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

// --- Hash-chained JSONL Audit Log ---

func computeCustodyAuditEntryHash(e CustodyAuditEntry) (string, error) {
	cp := e
	cp.EntryHash = ""
	raw, err := json.Marshal(cp)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	_, _ = h.Write([]byte(CustodyAuditEntryDomain))
	_, _ = h.Write(raw)
	return hex.EncodeToString(h.Sum(nil)), nil
}

// VerifyCustodyAuditLog verifies that path is a regular non-symlink file with strict
// mode (mode&0o077 == 0) and that every JSONL entry forms an unbroken domain-separated
// SHA-256 hash chain from CustodyAuditLogGenesisHash with contiguous sequence numbers.
func VerifyCustodyAuditLog(path string) ([]CustodyAuditEntry, error) {
	clean, err := validatePathClean(path, "audit_log_path")
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCustodyGateAuditLog, err)
	}
	linfo, err := os.Lstat(clean)
	if err != nil {
		return nil, fmt.Errorf("%w: stat %s: %v", ErrCustodyGateAuditLog, clean, err)
	}
	if linfo.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: refusing symlink audit log %s", ErrCustodyGateAuditLog, clean)
	}
	if !linfo.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: refusing non-regular audit log %s", ErrCustodyGateAuditLog, clean)
	}
	if perm := linfo.Mode().Perm(); perm&0o077 != 0 {
		return nil, fmt.Errorf("%w: insecure audit log permissions %04o (require 0600)", ErrCustodyGateAuditLog, perm)
	}

	f, err := os.Open(clean)
	if err != nil {
		return nil, fmt.Errorf("%w: open %s: %v", ErrCustodyGateAuditLog, clean, err)
	}
	defer f.Close()

	finfo, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("%w: fstat %s: %v", ErrCustodyGateAuditLog, clean, err)
	}
	if !os.SameFile(linfo, finfo) || !finfo.Mode().IsRegular() || finfo.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%w: audit log %s changed or has insecure mode", ErrCustodyGateAuditLog, clean)
	}

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 16*1024), MaxCustodyGateAuditLineBytes)

	var entries []CustodyAuditEntry
	expectedPrev := CustodyAuditLogGenesisHash
	var expectedSeq uint64 = 1

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var ent CustodyAuditEntry
		if err := json.Unmarshal([]byte(line), &ent); err != nil {
			return nil, fmt.Errorf("%w: decode entry %d: %v", ErrCustodyGateAuditLog, expectedSeq, err)
		}
		if ent.Seq != expectedSeq {
			return nil, fmt.Errorf("%w: entry seq %d != expected %d", ErrCustodyGateAuditLog, ent.Seq, expectedSeq)
		}
		if _, err := parseCustodyTimestampUTC(ent.TimestampUTC); err != nil {
			return nil, fmt.Errorf("%w: entry %d timestamp: %v", ErrCustodyGateAuditLog, ent.Seq, err)
		}
		if !isValidCustodySHA256Hex(ent.PrevHash) || !isValidCustodySHA256Hex(ent.EntryHash) {
			return nil, fmt.Errorf("%w: entry %d malformed hash", ErrCustodyGateAuditLog, ent.Seq)
		}
		if subtle.ConstantTimeCompare([]byte(ent.PrevHash), []byte(expectedPrev)) != 1 {
			return nil, fmt.Errorf("%w: entry %d prev_hash mismatch", ErrCustodyGateAuditLog, ent.Seq)
		}
		wantHash, err := computeCustodyAuditEntryHash(ent)
		if err != nil {
			return nil, fmt.Errorf("%w: compute hash for entry %d: %v", ErrCustodyGateAuditLog, ent.Seq, err)
		}
		if subtle.ConstantTimeCompare([]byte(ent.EntryHash), []byte(wantHash)) != 1 {
			return nil, fmt.Errorf("%w: entry %d entry_hash mismatch (log tampered)", ErrCustodyGateAuditLog, ent.Seq)
		}
		entries = append(entries, ent)
		expectedPrev = ent.EntryHash
		expectedSeq++
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("%w: read %s: %v", ErrCustodyGateAuditLog, clean, err)
	}
	return entries, nil
}

func initCustodyAuditState(auditPath string) (uint64, string, error) {
	clean, err := checkNoSymlinkAndPerm(auditPath, 0o077, "audit_log_path")
	if err != nil {
		return 0, "", fmt.Errorf("%w: %w", ErrCustodyGateAuditLog, err)
	}
	if _, statErr := os.Lstat(clean); errors.Is(statErr, os.ErrNotExist) {
		if err := os.MkdirAll(filepath.Dir(clean), 0o700); err != nil {
			return 0, "", fmt.Errorf("%w: mkdir audit log parent: %v", ErrCustodyGateAuditLog, err)
		}
		return 0, CustodyAuditLogGenesisHash, nil
	}
	entries, err := VerifyCustodyAuditLog(clean)
	if err != nil {
		return 0, "", err
	}
	if len(entries) == 0 {
		return 0, CustodyAuditLogGenesisHash, nil
	}
	last := entries[len(entries)-1]
	return last.Seq, last.EntryHash, nil
}

func (e *CustodyGateEngine) appendAuditEntry(entry CustodyAuditEntry) error {
	e.auditMu.Lock()
	defer e.auditMu.Unlock()

	clean, err := checkNoSymlinkAndPerm(e.cfg.AuditLogPath, 0o077, "audit_log_path")
	if err != nil {
		return fmt.Errorf("%w: %w", ErrCustodyGateAuditLog, err)
	}
	if err := os.MkdirAll(filepath.Dir(clean), 0o700); err != nil {
		return fmt.Errorf("%w: mkdir audit log parent: %v", ErrCustodyGateAuditLog, err)
	}

	linfo, lerr := os.Lstat(clean)
	existed := lerr == nil
	if lerr != nil && !errors.Is(lerr, os.ErrNotExist) {
		return fmt.Errorf("%w: stat %s: %v", ErrCustodyGateAuditLog, clean, lerr)
	}

	f, err := os.OpenFile(clean, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("%w: open %s: %v", ErrCustodyGateAuditLog, clean, err)
	}
	defer f.Close()

	finfo, err := f.Stat()
	if err != nil {
		return fmt.Errorf("%w: fstat %s: %v", ErrCustodyGateAuditLog, clean, err)
	}
	if !finfo.Mode().IsRegular() {
		return fmt.Errorf("%w: refusing non-regular audit log %s", ErrCustodyGateAuditLog, clean)
	}
	if existed && !os.SameFile(linfo, finfo) {
		return fmt.Errorf("%w: audit log %s replaced concurrently", ErrCustodyGateAuditLog, clean)
	}
	if !existed {
		if err := f.Chmod(0o600); err != nil {
			return fmt.Errorf("%w: chmod 0600 %s: %v", ErrCustodyGateAuditLog, clean, err)
		}
	} else if perm := finfo.Mode().Perm(); perm&0o077 != 0 {
		return fmt.Errorf("%w: insecure audit log permissions %04o (require 0600)", ErrCustodyGateAuditLog, perm)
	}

	entry.Seq = e.auditSeq + 1
	entry.PrevHash = e.auditPrevHash
	if entry.TimestampUTC == "" {
		entry.TimestampUTC = e.nowUTC().Format(time.RFC3339Nano)
	}
	hash, err := computeCustodyAuditEntryHash(entry)
	if err != nil {
		return fmt.Errorf("%w: hash entry: %v", ErrCustodyGateAuditLog, err)
	}
	entry.EntryHash = hash

	raw, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("%w: marshal entry: %v", ErrCustodyGateAuditLog, err)
	}
	raw = append(raw, '\n')
	if _, err := f.Write(raw); err != nil {
		return fmt.Errorf("%w: write entry: %v", ErrCustodyGateAuditLog, err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("%w: sync %s: %v", ErrCustodyGateAuditLog, clean, err)
	}

	e.auditSeq = entry.Seq
	e.auditPrevHash = entry.EntryHash
	return nil
}
