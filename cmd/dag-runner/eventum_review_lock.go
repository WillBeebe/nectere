package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/eventum/trigger"
)

const (
	reviewScopeLockDirSuffix    = ".reviewlocks"
	reviewScopeLockPollInterval = 2 * time.Millisecond
)

// reviewScopeLock is a held cross-instance exclusive advisory OS lock keyed by
// (canonical host DB path, sha256(swarmID)). Lock files live under
// <canonicalHostDBPath>.reviewlocks/<sha256>.lock and are intentionally NOT
// unlinked on Release to prevent inode split-brain across concurrent openers.
//
// Strict package-wide lock order for the Eventum review reconciler:
//
//	wakeBridge.mu < reconciler.reconcileMu < scopeSchedulerLock < hostStore.mu
//
// Leaf locks (never acquiring another lock while held):
//
//	wakeBridge.leasesMu, reconciler.legacyLeasesMu, reconciler.mu, reconciler.lastAttMu
type reviewScopeLock interface {
	Release() error
}

type reviewScopeLease struct {
	ownerID string
	epoch   uint64
}

func reviewScopeLockPath(canonHostDBPath, swarmID string) (lockDir, lockPath string) {
	sum := sha256.Sum256([]byte(swarmID))
	lockDir = canonHostDBPath + reviewScopeLockDirSuffix
	lockPath = filepath.Join(lockDir, hex.EncodeToString(sum[:])+".lock")
	return lockDir, lockPath
}

func ensureReviewLockDir(lockDir string) error {
	info, err := os.Lstat(lockDir)
	if errors.Is(err, os.ErrNotExist) {
		if mkErr := os.Mkdir(lockDir, 0o700); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
			return contract.WrapError(contract.ErrKindPermanent, contract.ReasonCorruptState,
				fmt.Sprintf("create review scheduler lock dir %q", lockDir), mkErr)
		}
		info, err = os.Lstat(lockDir)
	}
	if err != nil {
		return contract.WrapError(contract.ErrKindPermanent, contract.ReasonCorruptState,
			fmt.Sprintf("stat review scheduler lock dir %q", lockDir), err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return contract.NewError(contract.ErrKindInvalid, contract.ReasonInvalidID,
			fmt.Sprintf("refusing symlink or non-directory review scheduler lock dir %q", lockDir))
	}
	return nil
}

// acquireReviewScopeLock acquires the exclusive cross-instance OS lock for
// (canonHostDBPath, swarmID), polling at reviewScopeLockPollInterval while
// contract.ReasonLockHeld until acquired or ctx is canceled.
//
// Empty and in-memory/URI host DB paths fail closed because real file-backed
// host stores require an OS-enforced lock namespace (and SQLite host store
// opens already reject empty/URI/:memory: paths).
func acquireReviewScopeLock(ctx context.Context, canonHostDBPath, swarmID string) (reviewScopeLock, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, contract.WrapError(contract.ErrKindTransient, contract.ReasonCancelled,
			"acquire review scheduler lock canceled", err)
	}
	cleanHost, err := validateEventumReviewDBPathSyntax(canonHostDBPath)
	if err != nil {
		return nil, contract.WrapError(contract.ErrKindInvalid, contract.ReasonInvalidID,
			"review scheduler lock requires file-backed canonical host DB path", err)
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return nil, contract.NewError(contract.ErrKindInvalid, contract.ReasonInvalidID,
			"review scheduler lock requires non-empty swarm_id")
	}
	lockDir, lockPath := reviewScopeLockPath(cleanHost, sid)
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		lock, lErr := tryAcquireReviewScopeLock(lockDir, lockPath)
		if lErr == nil || !contract.IsReason(lErr, contract.ReasonLockHeld) {
			return lock, lErr
		}
		if ctx.Err() != nil {
			return nil, fmt.Errorf("review scheduler lock busy (%s): %w (%w)", sid, lErr, ctx.Err())
		}
		if timer == nil {
			timer = time.NewTimer(reviewScopeLockPollInterval)
		} else {
			timer.Reset(reviewScopeLockPollInterval)
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("review scheduler lock busy (%s): %w (%w)", sid, lErr, ctx.Err())
		case <-timer.C:
		}
	}
}

func reviewScopedEpochWriterID(ownerID string, epoch uint64) string {
	base := strings.TrimSpace(ownerID)
	if base == "" {
		base = defaultEventumSchedulerOwner
	}
	return scopedEpochWriterID(base, epoch)
}

func reviewFencedEpochWriterID(ownerID string, epoch uint64) string {
	base := strings.TrimSpace(ownerID)
	if base == "" {
		base = defaultEventumSchedulerOwner
	}
	return fencedEpochWriterID(base, epoch)
}

// fenceWakeGenerationLocked pins writerID on curGen while holding scopeSchedulerLock.
// When two concurrent instances share one WakePort on distinct scopes, a peer
// scope's global Drain() can re-emit an unacked dirty scope at a strictly higher
// ActiveGeneration with ActiveWriterID cleared (""). Refresh only when this
// instance still owns the exact unfrozen (ownerID, epoch) and WakePort has not
// been fenced by any other writer.
func (b *eventumReviewWakeBridge) fenceWakeGenerationLocked(
	ctx context.Context,
	sid string,
	scope trigger.ConsumerScope,
	curGen, sinceSeq, throughSeq uint64,
	writerID string,
	epoch uint64,
) (uint64, error) {
	gen := curGen
	for attempt := 0; attempt < 8; attempt++ {
		if err := b.verifyOwner(ctx, sid, epoch); err != nil {
			return gen, err
		}
		_, err := b.wakePort.FenceScopedWriter(ctx, scope, gen, writerID)
		if err == nil {
			return gen, nil
		}
		if !contract.IsReason(err, contract.ReasonStaleEpoch) {
			return gen, fmt.Errorf("fence scoped writer %q gen=%d: %w", writerID, gen, err)
		}
		if vErr := b.verifyOwner(ctx, sid, epoch); vErr != nil {
			return gen, vErr
		}
		ws, found, lErr := b.wakePort.LookupScopedWake(ctx, scope)
		if lErr != nil || !found || ws.ActiveGeneration <= gen || ws.DeliveredThroughSeq < throughSeq ||
			ws.AckedThroughSeq != sinceSeq || (ws.ActiveWriterID != "" && ws.ActiveWriterID != writerID) {
			return gen, fmt.Errorf("fence scoped writer %q gen=%d: %w", writerID, gen, err)
		}
		gen = ws.ActiveGeneration
	}
	return gen, fmt.Errorf("fence scoped writer %q gen=%d: exceeded wake-generation refresh retries", writerID, gen)
}

func (b *eventumReviewWakeBridge) ackScopedWithRefreshLocked(
	ctx context.Context,
	sid, scopeKey string,
	scope trigger.ConsumerScope,
	curGen, throughSeq, sourceSeq uint64,
	receiptRef, writerID, reportJSON, ownerID string,
	epoch uint64,
	errPrefix string,
) (trigger.ScopedAckOutcome, uint64, error) {
	gen := curGen
	for attempt := 0; attempt < 8; attempt++ {
		if err := b.verifyOwner(ctx, sid, epoch); err != nil {
			return trigger.ScopedAckOutcome{}, gen, err
		}
		b.metrics.AckCalls.Add(1)
		ackRes, err := b.wakePort.AcknowledgeScoped(ctx, trigger.ScopedAckRequest{
			Scope:      scope,
			Generation: gen,
			ThroughSeq: throughSeq,
			ReceiptRef: receiptRef,
			WriterID:   writerID,
		})
		if err == nil {
			return ackRes, gen, nil
		}
		if !contract.IsReason(err, contract.ReasonStaleEpoch) {
			return trigger.ScopedAckOutcome{}, gen, fmt.Errorf("%s %s (gen=%d through=%d): %w", errPrefix, sid, gen, throughSeq, err)
		}
		if vErr := b.verifyOwner(ctx, sid, epoch); vErr != nil {
			return trigger.ScopedAckOutcome{}, gen, vErr
		}
		ws, found, lErr := b.wakePort.LookupScopedWake(ctx, scope)
		if lErr != nil || !found || ws.ActiveGeneration <= gen || ws.DeliveredThroughSeq < throughSeq ||
			ws.AckedThroughSeq > throughSeq || (ws.ActiveWriterID != "" && ws.ActiveWriterID != writerID) {
			return trigger.ScopedAckOutcome{}, gen, fmt.Errorf("%s %s (gen=%d through=%d): %w", errPrefix, sid, gen, throughSeq, err)
		}
		nextGen, fErr := b.fenceWakeGenerationLocked(ctx, sid, scope, ws.ActiveGeneration, ws.AckedThroughSeq, throughSeq, writerID, epoch)
		if fErr != nil {
			return trigger.ScopedAckOutcome{}, gen, fErr
		}
		gen = nextGen
		if sErr := b.hostStore.SavePendingScopedAck(
			ctx, sid, scopeKey, gen, throughSeq, sourceSeq, receiptRef, writerID, reportJSON, ownerID, epoch,
		); sErr != nil {
			return trigger.ScopedAckOutcome{}, gen, sErr
		}
	}
	return trigger.ScopedAckOutcome{}, gen, fmt.Errorf("%s %s (gen=%d through=%d): exceeded wake-generation refresh retries", errPrefix, sid, gen, throughSeq)
}

// fencedReviewPort wraps a ReviewPort and runs checkOwner immediately before
// every port interaction so a frozen or superseded reconciler fails closed
// before observing, snapshotting, looking up, or dispatching repairs.
type fencedReviewPort struct {
	inner      evnectere.ReviewPort
	checkOwner func(ctx context.Context) error
}

func wrapFencedReviewPort(inner evnectere.ReviewPort, checkOwner func(ctx context.Context) error) evnectere.ReviewPort {
	if inner == nil || checkOwner == nil {
		return inner
	}
	return &fencedReviewPort{inner: inner, checkOwner: checkOwner}
}

func (f *fencedReviewPort) Unwrap() evnectere.ReviewPort {
	if f == nil {
		return nil
	}
	return f.inner
}

func (f *fencedReviewPort) checkReviewPortOwner(ctx context.Context) error {
	if f == nil || f.checkOwner == nil {
		return nil
	}
	return f.checkOwner(ctx)
}

func (f *fencedReviewPort) ReviewCapabilities(ctx context.Context) (evnectere.ReviewPortCapabilities, error) {
	if err := f.checkOwner(ctx); err != nil {
		return evnectere.ReviewPortCapabilities{}, err
	}
	return f.inner.ReviewCapabilities(ctx)
}

func (f *fencedReviewPort) ObserveReviews(ctx context.Context, scope evnectere.ReviewScope, afterCursor evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	if err := f.checkOwner(ctx); err != nil {
		return evnectere.ObserveReviewsResponse{}, err
	}
	return f.inner.ObserveReviews(ctx, scope, afterCursor)
}

func (f *fencedReviewPort) SnapshotReviews(ctx context.Context, scope evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	if err := f.checkOwner(ctx); err != nil {
		return evnectere.ReviewSnapshot{}, err
	}
	return f.inner.SnapshotReviews(ctx, scope)
}

func (f *fencedReviewPort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	if err := f.checkOwner(ctx); err != nil {
		return evnectere.RepairPendingSlotResult{}, err
	}
	return f.inner.RepairPendingSlot(ctx, req)
}

func (f *fencedReviewPort) LookupRepair(ctx context.Context, scope evnectere.ReviewScope, effectKey, expectedCanonicalDigest string) (evnectere.RepairLookupResult, error) {
	if err := f.checkOwner(ctx); err != nil {
		return evnectere.RepairLookupResult{}, err
	}
	return f.inner.LookupRepair(ctx, scope, effectKey, expectedCanonicalDigest)
}

func wrapFencedProbeHook(
	inner func(ctx context.Context, ob reviewwatch.ReviewObligation, probeID string) error,
	checkOwner func(ctx context.Context) error,
) func(ctx context.Context, ob reviewwatch.ReviewObligation, probeID string) error {
	if inner == nil || checkOwner == nil {
		return inner
	}
	return func(ctx context.Context, ob reviewwatch.ReviewObligation, probeID string) error {
		if err := checkOwner(ctx); err != nil {
			return err
		}
		return inner(ctx, ob, probeID)
	}
}

// boundedReviewPort constrains ObserveReviews/SnapshotReviews strictly to a max source sequence
// so Eventum WakePort page boundaries cannot fast-forward ahead of (since_seq, through_seq],
// and fails closed on cursor expiry, missing expected sequences, or unverifiable/future snapshots.
type boundedReviewPort struct {
	inner        evnectere.ReviewPort
	swarmID      string
	maxSeq       uint64
	enforceCap   bool
	expectedSeqs []uint64
	metrics      *eventumReviewMetrics
	gapObserved  atomic.Bool
}

func (b *boundedReviewPort) Unwrap() evnectere.ReviewPort {
	if b == nil {
		return nil
	}
	return b.inner
}

func (b *boundedReviewPort) ReviewCapabilities(ctx context.Context) (evnectere.ReviewPortCapabilities, error) {
	return b.inner.ReviewCapabilities(ctx)
}

func (b *boundedReviewPort) ObserveReviews(ctx context.Context, scope evnectere.ReviewScope, afterCursor evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	if b.metrics != nil {
		b.metrics.ReviewPortObserveCalls.Add(1)
	}
	resp, err := b.inner.ObserveReviews(ctx, scope, afterCursor)
	if err != nil {
		if isReviewGapOrBoundaryError(err) {
			b.gapObserved.Store(true)
		}
		return evnectere.ObserveReviewsResponse{}, err
	}
	if !b.enforceCap && b.maxSeq == 0 {
		return resp, nil
	}
	afterSeq, pErr := evnectere.ParseReviewCursorSeq(afterCursor)
	if pErr != nil {
		b.gapObserved.Store(true)
		return evnectere.ObserveReviewsResponse{}, &reviewCursorGapError{
			Scope:        scope,
			PageMaxSeq:   b.maxSeq,
			HighWaterSeq: resp.HighWaterSeq,
			Reason:       fmt.Sprintf("unparseable after_cursor %q: %v", afterCursor, pErr),
		}
	}
	if gErr := validateObserveResponseIntegrity(scope, afterSeq, b.maxSeq, resp); gErr != nil {
		b.gapObserved.Store(true)
		return evnectere.ObserveReviewsResponse{}, gErr
	}
	if pErr := probeZeroCursorRetention(ctx, b.inner, scope, afterSeq, b.maxSeq, resp, b.metrics, nil); pErr != nil {
		if isReviewGapOrBoundaryError(pErr) {
			b.gapObserved.Store(true)
		}
		return evnectere.ObserveReviewsResponse{}, pErr
	}
	rawHigh := resp.HighWaterSeq
	rawTruncated := resp.Truncated
	origMinRetained := firstRetainedEventSeq(resp.Events)
	checkExpected := len(b.expectedSeqs) > 0 && scopeMatchesSwarmWide(scope, b.swarmID)
	var seenSeq map[uint64]bool
	if checkExpected {
		seenSeq = make(map[uint64]bool, len(resp.Events))
	}
	filtered := make([]evnectere.ReviewEvent, 0, len(resp.Events))
	maxObserved := afterSeq
	trimmed := false
	for _, ev := range resp.Events {
		if ev.Seq > b.maxSeq {
			trimmed = true
			continue
		}
		filtered = append(filtered, ev)
		if checkExpected {
			seenSeq[ev.Seq] = true
		}
		if ev.Seq > maxObserved {
			maxObserved = ev.Seq
		}
	}
	if checkExpected {
		maxExpected := b.expectedSeqs[len(b.expectedSeqs)-1]
		if !rawTruncated && maxExpected <= b.maxSeq && rawHigh < maxExpected {
			b.gapObserved.Store(true)
			return evnectere.ObserveReviewsResponse{}, &reviewCursorGapError{
				Scope:          scope,
				AfterSeq:       afterSeq,
				PageMaxSeq:     b.maxSeq,
				MinRetainedSeq: origMinRetained,
				HighWaterSeq:   rawHigh,
				Reason:         fmt.Sprintf("source high-water %d regressed below expected event seq %d", rawHigh, maxExpected),
			}
		}
		coveredHigh := min(rawHigh, b.maxSeq)
		for _, wantSeq := range b.expectedSeqs {
			if wantSeq <= afterSeq || wantSeq > coveredHigh {
				continue
			}
			if !seenSeq[wantSeq] {
				b.gapObserved.Store(true)
				return evnectere.ObserveReviewsResponse{}, &reviewCursorGapError{
					Scope:          scope,
					AfterSeq:       afterSeq,
					PageMaxSeq:     b.maxSeq,
					MinRetainedSeq: origMinRetained,
					HighWaterSeq:   rawHigh,
					Reason:         fmt.Sprintf("expected retained event seq %d missing after cursor %d", wantSeq, afterSeq),
				}
			}
		}
	}
	if rawTruncated && !trimmed && rawHigh > b.maxSeq {
		b.gapObserved.Store(true)
		return evnectere.ObserveReviewsResponse{}, &reviewCursorGapError{
			Scope:          scope,
			AfterSeq:       afterSeq,
			PageMaxSeq:     b.maxSeq,
			MinRetainedSeq: origMinRetained,
			HighWaterSeq:   rawHigh,
			Reason:         fmt.Sprintf("truncated observe response high-water %d exceeds page max %d without reaching boundary event", rawHigh, b.maxSeq),
		}
	}
	resp.Events = filtered
	if afterSeq > b.maxSeq {
		resp.Events = nil
		resp.HighWaterSeq = afterSeq
		resp.HighWaterCursor = evnectere.FormatReviewCursorSeq(afterSeq)
		resp.Truncated = false
		return resp, nil
	}
	if trimmed || (!rawTruncated && rawHigh > b.maxSeq) {
		high := min(rawHigh, b.maxSeq)
		if maxObserved > high && maxObserved <= b.maxSeq {
			high = maxObserved
		}
		resp.HighWaterSeq = high
		resp.HighWaterCursor = evnectere.FormatReviewCursorSeq(high)
		resp.Truncated = false
	} else if rawTruncated {
		// Preserve Truncated=true when the backend batch cap cut below b.maxSeq so
		// callers continue paginating strictly within the bounded window.
		resp.Truncated = true
		if maxObserved > resp.HighWaterSeq && maxObserved <= b.maxSeq {
			resp.HighWaterSeq = maxObserved
			resp.HighWaterCursor = evnectere.FormatReviewCursorSeq(maxObserved)
		}
	}
	return resp, nil
}

func (b *boundedReviewPort) SnapshotReviews(ctx context.Context, scope evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	if b.metrics != nil {
		b.metrics.ReviewPortSnapshotCalls.Add(1)
	}
	if (b.enforceCap || b.maxSeq > 0) && b.gapObserved.Load() {
		return evnectere.ReviewSnapshot{}, &reviewBoundaryError{
			Scope:  scope,
			MaxSeq: b.maxSeq,
			Reason: "refusing snapshot fallback after cursor gap on bounded page",
		}
	}
	snap, err := b.inner.SnapshotReviews(ctx, scope)
	if err != nil {
		return evnectere.ReviewSnapshot{}, err
	}
	if !b.enforceCap && b.maxSeq == 0 {
		return snap, nil
	}
	if b.gapObserved.Load() {
		return evnectere.ReviewSnapshot{}, &reviewBoundaryError{
			Scope:       scope,
			MaxSeq:      b.maxSeq,
			ObservedSeq: snap.HighWaterSeq,
			Cursor:      snap.HighWaterCursor,
			Reason:      "refusing snapshot fallback after cursor gap on bounded page",
		}
	}
	trimmedCursor := strings.TrimSpace(string(snap.HighWaterCursor))
	if trimmedCursor == "" {
		return evnectere.ReviewSnapshot{}, &reviewBoundaryError{
			Scope:       scope,
			MaxSeq:      b.maxSeq,
			ObservedSeq: snap.HighWaterSeq,
			Cursor:      snap.HighWaterCursor,
			Reason:      "snapshot missing high_water_cursor; cannot verify page boundary",
		}
	}
	curSeq, pErr := evnectere.ParseReviewCursorSeq(snap.HighWaterCursor)
	if pErr != nil {
		return evnectere.ReviewSnapshot{}, &reviewBoundaryError{
			Scope:       scope,
			MaxSeq:      b.maxSeq,
			ObservedSeq: snap.HighWaterSeq,
			Cursor:      snap.HighWaterCursor,
			Reason:      fmt.Sprintf("unparseable snapshot high_water_cursor: %v", pErr),
		}
	}
	if curSeq != snap.HighWaterSeq {
		return evnectere.ReviewSnapshot{}, &reviewBoundaryError{
			Scope:       scope,
			MaxSeq:      b.maxSeq,
			ObservedSeq: max(snap.HighWaterSeq, curSeq),
			Cursor:      snap.HighWaterCursor,
			Reason:      fmt.Sprintf("snapshot high_water_cursor seq %d mismatches high_water_seq %d", curSeq, snap.HighWaterSeq),
		}
	}
	if snap.HighWaterSeq > b.maxSeq || curSeq > b.maxSeq {
		return evnectere.ReviewSnapshot{}, &reviewBoundaryError{
			Scope:       scope,
			MaxSeq:      b.maxSeq,
			ObservedSeq: max(snap.HighWaterSeq, curSeq),
			Cursor:      snap.HighWaterCursor,
			Reason:      fmt.Sprintf("snapshot high-water seq %d exceeds page max seq %d", max(snap.HighWaterSeq, curSeq), b.maxSeq),
		}
	}
	if b.enforceCap && snap.HighWaterSeq == 0 && (len(snap.Slots) > 0 || len(snap.Jobs) > 0) {
		return evnectere.ReviewSnapshot{}, &reviewBoundaryError{
			Scope:       scope,
			MaxSeq:      b.maxSeq,
			ObservedSeq: snap.HighWaterSeq,
			Cursor:      snap.HighWaterCursor,
			Reason:      "snapshot contains slots or jobs at sequence 0; cannot verify page boundary",
		}
	}
	return snap, nil
}

func (b *boundedReviewPort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	return b.inner.RepairPendingSlot(ctx, req)
}

func (b *boundedReviewPort) LookupRepair(ctx context.Context, scope evnectere.ReviewScope, effectKey, expectedCanonicalDigest string) (evnectere.RepairLookupResult, error) {
	if b.metrics != nil {
		b.metrics.ReviewPortLookupCalls.Add(1)
	}
	return b.inner.LookupRepair(ctx, scope, effectKey, expectedCanonicalDigest)
}

func mergeReconcileReports(prev, next reviewwatch.ReconcileReport) reviewwatch.ReconcileReport {
	out := next
	out.SnapshotUsed = prev.SnapshotUsed || next.SnapshotUsed
	out.EventsConsumed = prev.EventsConsumed + next.EventsConsumed
	out.DeduplicatedEvents = prev.DeduplicatedEvents + next.DeduplicatedEvents
	out.ActualExecutions = prev.ActualExecutions + next.ActualExecutions
	out.DistinctReviews = prev.DistinctReviews + next.DistinctReviews
	out.RepeatAttestations = prev.RepeatAttestations + next.RepeatAttestations
	out.FencedStaleVerdicts = prev.FencedStaleVerdicts + next.FencedStaleVerdicts
	out.SignatureChecksTotal = prev.SignatureChecksTotal + next.SignatureChecksTotal
	out.SignatureChecksValid = prev.SignatureChecksValid + next.SignatureChecksValid
	out.SignatureChecksInvalid = prev.SignatureChecksInvalid + next.SignatureChecksInvalid
	out.ModelWakes = prev.ModelWakes + next.ModelWakes
	out.ProbesSent = prev.ProbesSent + next.ProbesSent
	out.RepairsAttempted = prev.RepairsAttempted + next.RepairsAttempted
	out.RepairsApplied = prev.RepairsApplied + next.RepairsApplied
	out.ShadowRecommendations = prev.ShadowRecommendations + next.ShadowRecommendations
	if len(prev.Decisions) > 0 {
		combinedDecisions := make([]reviewwatch.DecisionRecord, 0, len(prev.Decisions)+len(next.Decisions))
		combinedDecisions = append(combinedDecisions, prev.Decisions...)
		combinedDecisions = append(combinedDecisions, next.Decisions...)
		out.Decisions = combinedDecisions
	}
	return out
}
