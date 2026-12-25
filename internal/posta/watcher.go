package posta

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/posta/keyring"

	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

// ReconcileReport summarizes one bounded reconciliation pass over the spool,
// inbox, review copies, outbox, contact revocations, and tombstones.
type ReconcileReport struct {
	ScannedFiles               int  `json:"scanned_files"`
	AdmittedCount              int  `json:"admitted_count"`
	DuplicateCount             int  `json:"duplicate_count"`
	QuarantinedCount           int  `json:"quarantined_count"`
	DeferredQuotaCount         int  `json:"deferred_quota_count"`
	ExpiredInboxCount          int  `json:"expired_inbox_count"`
	ExpiredReviewCopiesCount   int  `json:"expired_review_copies_count"`
	ExpiredOutboxCount         int  `json:"expired_outbox_count"`
	RecoveredTransferringCount int  `json:"recovered_transferring_count"`
	RevocationInvalidatedInbox int  `json:"revocation_invalidated_inbox"`
	RevocationBlockedOutbox    int  `json:"revocation_blocked_outbox"`
	TombstonesPruned           int  `json:"tombstones_pruned"`
	ReplayClaimsPruned         int  `json:"replay_claims_pruned"`
	PruningPausedClockRollback bool `json:"pruning_paused_clock_rollback"`
	OrphanOutboxFilesCleaned   int  `json:"orphan_outbox_files_cleaned"`
}

// ReconcileOnce runs a single bounded reconciliation and spool scan pass:
//   - Checks clock rollback (pausing pruning if detected)
//   - Recovers interrupted transferring outbox items into delivery_uncertain
//   - Cleans unreferenced orphan outbox spool files left by pre-commit crashes
//   - Scans incoming/ up to ScanBatchLimit (default 50), isolating malformed
//     or invalid files into quarantine/ so one bad file cannot stop the scan
//   - Syncs external keyring revocations against pending inbox & outbox items
//   - Expires overdue inbox items, short-lived review copies, and outbox items
//   - Prunes expired tombstones & replay claims ONLY when not clock-rolled-back
//   - Refreshes redacted metrics gauges
func (s *Service) ReconcileOnce(ctx context.Context) (ReconcileReport, error) {
	if err := s.ensureOpen(); err != nil {
		return ReconcileReport{}, err
	}
	if !s.enabled {
		return ReconcileReport{}, ErrServiceDisabled
	}

	var rep ReconcileReport
	now := s.now()
	nowSec := now.Unix()

	// 1. Clock rollback check + startup recovery of interrupted transfers + orphan outbox cleanup.
	clockRollback, recoveredTransfers, err := s.reconcileClockAndOutboxRecovery(ctx, nowSec)
	if err != nil {
		return rep, err
	}
	rep.PruningPausedClockRollback = clockRollback
	rep.RecoveredTransferringCount = recoveredTransfers
	rep.OrphanOutboxFilesCleaned = s.cleanupOrphanOutboxFiles(ctx)

	// 2. Bounded scan of incoming/ spool (default 50 files per scan).
	if !clockRollback {
		s.scanIncomingSpool(ctx, &rep)
	}

	// 3. Reconcile any contact revocations recorded in keyring, expire overdue
	//    inbox/review-copy/outbox items, and prune retained tombstones when safe.
	if err := s.reconcileLifecycleAndPruning(ctx, now, &rep); err != nil {
		return rep, err
	}

	s.metrics.incReconcileRun(rep.ScannedFiles > 0)
	_, _ = s.RefreshMetrics(ctx)
	s.logRedacted("reconcile_completed", "ok", map[string]string{
		"count": fmt.Sprintf("%d", rep.ScannedFiles),
	})
	return rep, nil
}

func (s *Service) reconcileClockAndOutboxRecovery(ctx context.Context, nowSec int64) (clockRollback bool, recovered int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return false, 0, err
	}
	defer func() { _ = tx.Rollback() }()

	clockRollback, _, err = checkAndRecordClockTx(ctx, tx, nowSec)
	if err != nil {
		return false, 0, err
	}

	// Any outbox row stuck in "transferring" from an earlier crash MUST move to
	// "delivery_uncertain" rather than being blindly retried.
	rows, err := tx.QueryContext(ctx, `
		SELECT outbox_id, revision, expires_at_sec
		FROM outbox_items
		WHERE state = ?
	`, policy.OutboxTransferring)
	if err != nil {
		return clockRollback, 0, err
	}
	type staleTransfer struct {
		id     string
		rev    int64
		expSec int64
	}
	var stuck []staleTransfer
	for rows.Next() {
		var st staleTransfer
		if err := rows.Scan(&st.id, &st.rev, &st.expSec); err != nil {
			_ = rows.Close()
			return clockRollback, 0, err
		}
		stuck = append(stuck, st)
	}
	_ = rows.Close()

	mutated := false
	for _, st := range stuck {
		obOut, fErr := policy.TryEvalOutboxTransition(policy.OutboxTransitionIn{
			CurrentState:     policy.OutboxTransferring,
			TargetState:      policy.OutboxDeliveryUncertain,
			ExpectedRevision: st.rev,
			CurrentRevision:  st.rev,
			KeyBlocked:       false,
			NowSec:           nowSec,
			ExpiresAtSec:     st.expSec,
		})
		if fErr != nil || !obOut.Allowed {
			continue
		}
		res, uErr := tx.ExecContext(ctx, `
			UPDATE outbox_items
			SET state = ?, revision = ?, updated_at_sec = ?, last_error_code = 'other'
			WHERE outbox_id = ? AND revision = ?
		`, obOut.NextState, obOut.NextRevision, nowSec, st.id, st.rev)
		if uErr != nil {
			return clockRollback, recovered, uErr
		}
		if n, _ := res.RowsAffected(); n > 0 {
			recovered += int(n)
			mutated = true
		}
	}

	var meta serviceMetaRow
	if mutated {
		meta, err = advanceMetaTx(ctx, tx, nowSec)
		if err != nil {
			return clockRollback, recovered, err
		}
	}
	if err := tx.Commit(); err != nil {
		return clockRollback, recovered, err
	}
	if mutated {
		s.syncCheckpointBestEffort(meta, nowSec)
		for i := 0; i < recovered; i++ {
			s.metrics.incOutboxUncertain()
		}
	}
	return clockRollback, recovered, nil
}

func (s *Service) scanIncomingSpool(ctx context.Context, rep *ReconcileReport) {
	inDir := filepath.Join(s.spoolDir, incomingDirName)
	entries, err := os.ReadDir(inDir)
	if err != nil {
		return
	}

	batchLimit := int(s.pilot.ScanBatchLimit)
	if batchLimit <= 0 {
		batchLimit = int(policy.DefaultScanBatchLimit)
	}

	names := make([]string, 0, len(entries))
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, ".") {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		if rep.ScannedFiles >= batchLimit {
			break
		}
		if ctx.Err() != nil {
			break
		}

		fullPath := filepath.Join(inDir, name)
		info, lErr := os.Lstat(fullPath)
		if lErr != nil {
			continue
		}
		// Isolate symlinks, unexpected subdirectories, or non-.posta.json junk files.
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || !strings.HasSuffix(name, envelopeFileSuffix) {
			rep.ScannedFiles++
			if s.quarantineFile(fullPath, name) {
				rep.QuarantinedCount++
			}
			continue
		}

		envID := strings.TrimSuffix(name, envelopeFileSuffix)
		// Skip already-admitted files whose DB row exists (zero re-decryption or re-processing).
		var exists int
		if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM inbox_items WHERE envelope_id = ?`, envID).Scan(&exists); err == nil && exists > 0 {
			continue
		}

		rep.ScannedFiles++
		raw, rErr := readBoundedRegularFile(fullPath, s.pilot.MaxEnvelopeBytes)
		if rErr != nil {
			s.metrics.incDenied("malformed_file")
			if s.quarantineFile(fullPath, name) {
				rep.QuarantinedCount++
			}
			continue
		}

		admRes, admErr := s.AdmitEnvelopeBytes(ctx, raw, AdmitOptions{
			Source:            "watcher",
			ExistingSpoolPath: fullPath,
		})
		if admErr == nil && admRes.Admitted {
			if admRes.IdempotentDuplicate {
				rep.DuplicateCount++
			} else {
				rep.AdmittedCount++
			}
			continue
		}

		// Transient quota or trust-refresh blocks keep the file untouched without
		// quarantining legitimate mail, while permanent bad/invalid files are isolated.
		if isTransientAdmissionBlock(admRes.Reason, admErr) {
			rep.DeferredQuotaCount++
			continue
		}
		if s.quarantineFile(fullPath, name) {
			rep.QuarantinedCount++
		}
	}
}

func isTransientAdmissionBlock(reason string, err error) bool {
	switch reason {
	case "global_quota_full", "global_quota_reserved", "contact_quota_full", "contact_quota_reserved",
		"needs_trust_refresh", "clock_rollback", "not_yet_valid":
		return true
	}
	return errors.Is(err, ErrQuotaExceeded) || errors.Is(err, ErrNeedsTrustRefresh) || errors.Is(err, ErrClockRollback)
}

func (s *Service) quarantineFile(srcPath, origName string) bool {
	qID, err := randomHexID("quar-", 10)
	if err != nil {
		return false
	}
	// Never preserve arbitrary untrusted filenames in quarantine.
	_ = origName
	dstPath := filepath.Join(s.spoolDir, quarantineDirName, qID+".quarantine")
	if err := os.Rename(srcPath, dstPath); err != nil {
		return false
	}
	_ = syncDir(filepath.Join(s.spoolDir, incomingDirName))
	_ = syncDir(filepath.Join(s.spoolDir, quarantineDirName))
	s.metrics.incQuarantined()
	s.logRedacted("spool_file_quarantined", "malformed_file", nil)
	return true
}

func (s *Service) reconcileLifecycleAndPruning(ctx context.Context, now time.Time, rep *ReconcileReport) error {
	nowSec := now.Unix()

	// Detect any contacts revoked directly via keyring outside service wrapper.
	var revokedContacts []string
	if s.keyring != nil {
		if list, err := s.keyring.ListContacts(keyring.CheckOptions{
			Now:         now,
			MaxTrustAge: time.Duration(s.pilot.MaxTrustAgeSec) * time.Second,
		}); err == nil {
			for _, cs := range list {
				if cs.RequiresRePin || !cs.HasActive {
					revokedContacts = append(revokedContacts, cs.ContactID)
				}
			}
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	clockRollback, _, err := checkAndRecordClockTx(ctx, tx, nowSec)
	if err != nil {
		return err
	}
	rep.PruningPausedClockRollback = clockRollback

	mutated := false

	// 1. Apply revocation invalidation for any revoked keyring contact.
	for _, cid := range revokedContacts {
		invIn, _, blkOb, rErr := s.invalidateContactStateTx(ctx, tx, cid, nowSec)
		if rErr != nil {
			return rErr
		}
		if invIn > 0 || blkOb > 0 {
			rep.RevocationInvalidatedInbox += int(invIn)
			rep.RevocationBlockedOutbox += int(blkOb)
			mutated = true
		}
	}

	// 2. Expire overdue non-terminal inbox items via Fari decision state machine.
	inRows, err := tx.QueryContext(ctx, `
		SELECT envelope_id, envelope_digest, state, revision, expires_at_sec, effective_expires_at_sec
		FROM inbox_items
		WHERE state IN (?, ?, ?) AND effective_expires_at_sec <= ?
	`, policy.DecisionReceived, policy.DecisionOpenedReview, policy.DecisionDeferred, nowSec)
	if err != nil {
		return err
	}
	type expInbox struct {
		envID, digest, state string
		rev, expSec, effExp  int64
	}
	var expInboxList []expInbox
	for inRows.Next() {
		var r expInbox
		if err := inRows.Scan(&r.envID, &r.digest, &r.state, &r.rev, &r.expSec, &r.effExp); err != nil {
			_ = inRows.Close()
			return err
		}
		expInboxList = append(expInboxList, r)
	}
	_ = inRows.Close()

	for _, item := range expInboxList {
		decOut, fErr := policy.TryEvalDecisionTransition(policy.DecisionTransitionIn{
			CurrentState:     item.state,
			TargetState:      policy.DecisionExpired,
			ExpectedRevision: item.rev,
			CurrentRevision:  item.rev,
			ActorIsHuman:     false,
			ServiceEnabled:   s.enabled,
			NowSec:           nowSec,
			ExpiresAtSec:     item.effExp,
		})
		if fErr != nil || !decOut.Allowed {
			continue
		}
		res, uErr := tx.ExecContext(ctx, `
			UPDATE inbox_items
			SET state = ?, revision = ?, decided_at_sec = ?
			WHERE envelope_id = ? AND revision = ?
		`, decOut.NextState, decOut.NextRevision, nowSec, item.envID, item.rev)
		if uErr != nil {
			return uErr
		}
		if n, _ := res.RowsAffected(); n > 0 {
			rep.ExpiredInboxCount += int(n)
			mutated = true
			if decOut.ExpireLocalReviewCopy {
				dres, _ := tx.ExecContext(ctx, `DELETE FROM local_review_copies WHERE envelope_id = ?`, item.envID)
				if dres != nil {
					if dn, _ := dres.RowsAffected(); dn > 0 {
						rep.ExpiredReviewCopiesCount += int(dn)
					}
				}
			}
			retainUntil := s.tombstoneRetainUntil(nowSec, item.expSec)
			if _, tErr := tx.ExecContext(ctx, `
				INSERT INTO tombstones (envelope_id, envelope_digest, terminal_state, closed_at_sec, expires_at_sec, retain_until_sec)
				VALUES (?, ?, ?, ?, ?, ?)
				ON CONFLICT(envelope_id) DO UPDATE SET terminal_state = excluded.terminal_state
			`, item.envID, item.digest, policy.DecisionExpired, nowSec, item.expSec, retainUntil); tErr != nil {
				return tErr
			}
		}
	}

	// 3. Expire timed-out local review copies independently of inbox deadline.
	rcRes, err := tx.ExecContext(ctx, `DELETE FROM local_review_copies WHERE expires_at_sec <= ?`, nowSec)
	if err != nil {
		return err
	}
	if dn, _ := rcRes.RowsAffected(); dn > 0 {
		rep.ExpiredReviewCopiesCount += int(dn)
		mutated = true
	}

	// 4. Expire overdue non-terminal outbox items via Fari outbox state machine.
	obRows, err := tx.QueryContext(ctx, `
		SELECT outbox_id, state, revision, expires_at_sec
		FROM outbox_items
		WHERE state IN (?, ?, ?) AND expires_at_sec <= ?
	`, policy.OutboxQueued, policy.OutboxStagedDrop, policy.OutboxDeliveryUncertain, nowSec)
	if err != nil {
		return err
	}
	type expOutbox struct {
		id, state   string
		rev, expSec int64
	}
	var expObList []expOutbox
	for obRows.Next() {
		var r expOutbox
		if err := obRows.Scan(&r.id, &r.state, &r.rev, &r.expSec); err != nil {
			_ = obRows.Close()
			return err
		}
		expObList = append(expObList, r)
	}
	_ = obRows.Close()

	for _, ob := range expObList {
		obOut, fErr := policy.TryEvalOutboxTransition(policy.OutboxTransitionIn{
			CurrentState:     ob.state,
			TargetState:      policy.OutboxExpired,
			ExpectedRevision: ob.rev,
			CurrentRevision:  ob.rev,
			KeyBlocked:       false,
			NowSec:           nowSec,
			ExpiresAtSec:     ob.expSec,
		})
		if fErr != nil || !obOut.Allowed {
			continue
		}
		res, uErr := tx.ExecContext(ctx, `
			UPDATE outbox_items
			SET state = ?, revision = ?, updated_at_sec = ?, last_error_code = 'expired'
			WHERE outbox_id = ? AND revision = ?
		`, obOut.NextState, obOut.NextRevision, nowSec, ob.id, ob.rev)
		if uErr != nil {
			return uErr
		}
		if n, _ := res.RowsAffected(); n > 0 {
			rep.ExpiredOutboxCount += int(n)
			mutated = true
		}
	}

	// 5. Prune expired tombstones & replay_claims ONLY when clock rollback is NOT active.
	if clockRollback {
		s.metrics.incPrunePausedClockRollback()
		s.logRedacted("pruning_paused", "clock_rollback", nil)
	} else {
		tRes, tErr := tx.ExecContext(ctx, `DELETE FROM tombstones WHERE retain_until_sec <= ?`, nowSec)
		if tErr != nil {
			return tErr
		}
		if tn, _ := tRes.RowsAffected(); tn > 0 {
			rep.TombstonesPruned = int(tn)
			mutated = true
		}
		rRes, rErr := tx.ExecContext(ctx, `DELETE FROM replay_claims WHERE retain_until_sec <= ?`, nowSec)
		if rErr != nil {
			return rErr
		}
		if rn, _ := rRes.RowsAffected(); rn > 0 {
			rep.ReplayClaimsPruned = int(rn)
			mutated = true
		}
	}

	if _, err := tx.ExecContext(ctx, `UPDATE service_meta SET last_reconcile_sec = ? WHERE id = 1`, nowSec); err != nil {
		return err
	}

	var meta serviceMetaRow
	if mutated {
		meta, err = advanceMetaTx(ctx, tx, nowSec)
		if err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if mutated {
		s.syncCheckpointBestEffort(meta, nowSec)
	}

	for i := 0; i < rep.ExpiredInboxCount; i++ {
		s.metrics.incDecision(policy.DecisionExpired)
	}
	for i := 0; i < rep.ExpiredOutboxCount; i++ {
		s.metrics.incOutboxExpired()
	}
	if rep.RevocationInvalidatedInbox > 0 {
		s.metrics.incTrustBlocked(int64(rep.RevocationInvalidatedInbox))
	}
	if rep.RevocationBlockedOutbox > 0 {
		s.metrics.incOutboxKeyBlocked(int64(rep.RevocationBlockedOutbox))
	}
	if rep.TombstonesPruned > 0 || rep.ReplayClaimsPruned > 0 {
		s.metrics.incPruned(int64(rep.TombstonesPruned), int64(rep.ReplayClaimsPruned))
	}
	return nil
}

// Watcher runs startup reconciliation and periodic bounded scans (default 30s),
// treating external file notifications strictly as non-blocking hints.
type Watcher struct {
	svc      *Service
	interval time.Duration
	hintCh   chan struct{}

	mu      sync.Mutex
	running bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewWatcher constructs a periodic reconciler for svc using the pilot default
// reconcile interval (30s unless overridden in svc.PilotConfig).
func NewWatcher(svc *Service) *Watcher {
	interval := policy.ReconcileInterval
	if svc != nil && svc.pilot.ReconcileIntervalSec > 0 {
		interval = time.Duration(svc.pilot.ReconcileIntervalSec) * time.Second
	}
	return &Watcher{
		svc:      svc,
		interval: interval,
		hintCh:   make(chan struct{}, 1),
	}
}

// Start performs an immediate startup reconciliation and launches the periodic
// reconciliation loop until ctx is cancelled or Stop is called.
func (w *Watcher) Start(ctx context.Context) error {
	if w == nil || w.svc == nil {
		return ErrServiceClosed
	}
	if !w.svc.Enabled() {
		return ErrServiceDisabled
	}

	w.mu.Lock()
	if w.running {
		w.mu.Unlock()
		return nil
	}
	runCtx, cancel := context.WithCancel(ctx)
	w.cancel = cancel
	w.running = true
	w.mu.Unlock()

	if _, err := w.svc.ReconcileOnce(runCtx); err != nil {
		w.mu.Lock()
		w.running = false
		w.cancel = nil
		w.mu.Unlock()
		cancel()
		return err
	}

	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		ticker := time.NewTicker(w.interval)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				_, _ = w.svc.ReconcileOnce(runCtx)
			case <-w.hintCh:
				_, _ = w.svc.ReconcileOnce(runCtx)
			}
		}
	}()
	return nil
}

// NotifyHint schedules an asynchronous bounded scan hint without blocking.
func (w *Watcher) NotifyHint() {
	if w == nil {
		return
	}
	select {
	case w.hintCh <- struct{}{}:
	default:
	}
}

// Stop halts the background reconciliation loop and waits for clean exit.
func (w *Watcher) Stop() {
	if w == nil {
		return
	}
	w.mu.Lock()
	cancel := w.cancel
	w.running = false
	w.cancel = nil
	w.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	w.wg.Wait()
}
