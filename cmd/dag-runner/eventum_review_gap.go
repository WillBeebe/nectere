package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
	"github.com/WillBeebe/eventum/trigger"
)

var (
	errReviewSnapshotExceedsBoundary = errors.New("eventum review snapshot exceeds page boundary")
	errReviewCursorGap               = errors.New("eventum review cursor gap detected")
	errReviewGapBlocked              = errors.New("eventum review scope blocked by unresolved gap")
)

type reviewBoundaryError struct {
	Scope       evnectere.ReviewScope
	MaxSeq      uint64
	ObservedSeq uint64
	Cursor      evnectere.ReviewCursor
	Reason      string
}

func (e *reviewBoundaryError) Error() string {
	if e == nil {
		return errReviewSnapshotExceedsBoundary.Error()
	}
	return fmt.Sprintf("%s (swarm=%s task=%s max_seq=%d observed_seq=%d cursor=%q): %s",
		errReviewSnapshotExceedsBoundary, e.Scope.SwarmID, e.Scope.TaskName, e.MaxSeq, e.ObservedSeq, e.Cursor, e.Reason)
}

func (e *reviewBoundaryError) Unwrap() error {
	return errReviewSnapshotExceedsBoundary
}

type reviewCursorGapError struct {
	Scope          evnectere.ReviewScope
	AfterSeq       uint64
	PageMaxSeq     uint64
	MinRetainedSeq uint64
	HighWaterSeq   uint64
	Reason         string
}

func (e *reviewCursorGapError) Error() string {
	if e == nil {
		return errReviewCursorGap.Error()
	}
	return fmt.Sprintf("%s (swarm=%s after_seq=%d page_max_seq=%d min_retained_seq=%d high_water_seq=%d): %s",
		errReviewCursorGap, e.Scope.SwarmID, e.AfterSeq, e.PageMaxSeq, e.MinRetainedSeq, e.HighWaterSeq, e.Reason)
}

func (e *reviewCursorGapError) Unwrap() error {
	return errReviewCursorGap
}

type eventumReviewGapRecoveryResult struct {
	SwarmID          string                      `json:"swarm_id"`
	Recovered        bool                        `json:"recovered"`
	Method           string                      `json:"method"` // "bounded_replay" | "fenced_snapshot_resync" | "none"
	FromSeq          uint64                      `json:"from_seq"`
	ToSeq            uint64                      `json:"to_seq"`
	Cursor           evnectere.ReviewCursor      `json:"cursor"`
	ClearedGap       *eventumReviewBlockedGap    `json:"cleared_gap,omitempty"`
	Report           reviewwatch.ReconcileReport `json:"report"`
	WakeAckedThrough uint64                      `json:"wake_acked_through,omitempty"`
}

func isReviewGapOrBoundaryError(err error) bool {
	return errors.Is(err, errReviewCursorGap) ||
		errors.Is(err, errReviewSnapshotExceedsBoundary) ||
		errors.Is(err, errReviewGapBlocked)
}

func nonEmptyGapReason(resp evnectere.ObserveReviewsResponse) string {
	if r := strings.TrimSpace(resp.GapReason); r != "" {
		return r
	}
	switch {
	case resp.CursorExpired && resp.GapDetected:
		return "cursor expired and source event gap detected"
	case resp.CursorExpired:
		return "cursor expired past retained source window"
	case resp.GapDetected:
		return "source event gap detected"
	default:
		return "review stream gap detected"
	}
}

func firstRetainedEventSeq(events []evnectere.ReviewEvent) uint64 {
	var minSeq uint64
	for _, ev := range events {
		if ev.Seq == 0 {
			continue
		}
		if minSeq == 0 || ev.Seq < minSeq {
			minSeq = ev.Seq
		}
	}
	return minSeq
}

func scopeMatchesSwarmWide(scope evnectere.ReviewScope, swarmID string) bool {
	return swarmID != "" && scope.SwarmID == swarmID &&
		scope.TaskName == "" && scope.ProtocolID == "" && scope.StageID == ""
}

func collectSortedUniqueSourceSeqs(records []trigger.ChangeRecord) []uint64 {
	if len(records) == 0 {
		return nil
	}
	out := make([]uint64, 0, len(records))
	for _, rec := range records {
		if rec.Fact.SourceSeq != nil && *rec.Fact.SourceSeq > 0 {
			out = append(out, uint64(*rec.Fact.SourceSeq))
		}
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func validateObserveResponseIntegrity(
	scope evnectere.ReviewScope,
	afterSeq, pageMaxSeq uint64,
	resp evnectere.ObserveReviewsResponse,
) error {
	minRetained := firstRetainedEventSeq(resp.Events)
	if resp.GapDetected || resp.CursorExpired {
		return &reviewCursorGapError{
			Scope:          scope,
			AfterSeq:       afterSeq,
			PageMaxSeq:     pageMaxSeq,
			MinRetainedSeq: minRetained,
			HighWaterSeq:   resp.HighWaterSeq,
			Reason:         nonEmptyGapReason(resp),
		}
	}
	if strings.TrimSpace(string(resp.HighWaterCursor)) != "" {
		hwCurSeq, err := evnectere.ParseReviewCursorSeq(resp.HighWaterCursor)
		if err != nil {
			return &reviewCursorGapError{
				Scope:          scope,
				AfterSeq:       afterSeq,
				PageMaxSeq:     pageMaxSeq,
				MinRetainedSeq: minRetained,
				HighWaterSeq:   resp.HighWaterSeq,
				Reason:         fmt.Sprintf("unparseable high_water_cursor %q: %v", resp.HighWaterCursor, err),
			}
		}
		if hwCurSeq != resp.HighWaterSeq {
			return &reviewCursorGapError{
				Scope:          scope,
				AfterSeq:       afterSeq,
				PageMaxSeq:     pageMaxSeq,
				MinRetainedSeq: minRetained,
				HighWaterSeq:   max(resp.HighWaterSeq, hwCurSeq),
				Reason:         fmt.Sprintf("high_water_cursor seq %d mismatches high_water_seq %d", hwCurSeq, resp.HighWaterSeq),
			}
		}
	}
	if afterSeq > resp.HighWaterSeq {
		return &reviewCursorGapError{
			Scope:          scope,
			AfterSeq:       afterSeq,
			PageMaxSeq:     pageMaxSeq,
			MinRetainedSeq: minRetained,
			HighWaterSeq:   resp.HighWaterSeq,
			Reason:         fmt.Sprintf("cursor %d ahead of source high-water %d", afterSeq, resp.HighWaterSeq),
		}
	}
	if resp.Truncated && (len(resp.Events) == 0 || resp.HighWaterSeq <= afterSeq) {
		return &reviewCursorGapError{
			Scope:          scope,
			AfterSeq:       afterSeq,
			PageMaxSeq:     pageMaxSeq,
			MinRetainedSeq: minRetained,
			HighWaterSeq:   resp.HighWaterSeq,
			Reason:         fmt.Sprintf("truncated observe response made no progress after cursor %d", afterSeq),
		}
	}
	var prevSeq uint64
	for _, ev := range resp.Events {
		if ev.Seq == 0 || ev.Seq <= afterSeq || ev.Seq > resp.HighWaterSeq {
			return &reviewCursorGapError{
				Scope:          scope,
				AfterSeq:       afterSeq,
				PageMaxSeq:     pageMaxSeq,
				MinRetainedSeq: minRetained,
				HighWaterSeq:   resp.HighWaterSeq,
				Reason:         fmt.Sprintf("event seq %d outside (%d, %d]", ev.Seq, afterSeq, resp.HighWaterSeq),
			}
		}
		if prevSeq > 0 && ev.Seq <= prevSeq {
			return &reviewCursorGapError{
				Scope:          scope,
				AfterSeq:       afterSeq,
				PageMaxSeq:     pageMaxSeq,
				MinRetainedSeq: minRetained,
				HighWaterSeq:   resp.HighWaterSeq,
				Reason:         fmt.Sprintf("unordered event seq %d after %d", ev.Seq, prevSeq),
			}
		}
		if strings.TrimSpace(string(ev.Cursor)) != "" {
			evCurSeq, err := evnectere.ParseReviewCursorSeq(ev.Cursor)
			if err != nil || evCurSeq != ev.Seq {
				return &reviewCursorGapError{
					Scope:          scope,
					AfterSeq:       afterSeq,
					PageMaxSeq:     pageMaxSeq,
					MinRetainedSeq: minRetained,
					HighWaterSeq:   resp.HighWaterSeq,
					Reason:         fmt.Sprintf("event cursor %q mismatches seq %d", ev.Cursor, ev.Seq),
				}
			}
		}
		prevSeq = ev.Seq
	}
	return nil
}

const (
	// defaultReviewPortMaxRingSize matches internal/swarm.reviewPortMaxRingSize
	// for external or opaque ReviewPort implementations (such as the loopback
	// HTTP client) that do not expose ReviewRetentionWindow directly.
	defaultReviewPortMaxRingSize uint64 = 4096
	maxReviewPortUnwrapDepth            = 32
)

type reviewRetentionWindowProvider interface {
	ReviewRetentionWindow() (minRetainedSeq, highWaterSeq, capacity uint64)
}

type reviewPortUnwrapper interface {
	Unwrap() evnectere.ReviewPort
}

func unwrapReviewRetentionWindow(port evnectere.ReviewPort) (reviewRetentionWindowProvider, bool) {
	cur := port
	for depth := 0; cur != nil && depth < maxReviewPortUnwrapDepth; depth++ {
		if p, ok := cur.(reviewRetentionWindowProvider); ok {
			return p, true
		}
		u, ok := cur.(reviewPortUnwrapper)
		if !ok {
			return nil, false
		}
		next := u.Unwrap()
		if next == nil {
			return nil, false
		}
		cur = next
	}
	return nil, false
}

func unwrapBaseReviewPort(port evnectere.ReviewPort) evnectere.ReviewPort {
	cur := port
	for depth := 0; cur != nil && depth < maxReviewPortUnwrapDepth; depth++ {
		u, ok := cur.(reviewPortUnwrapper)
		if !ok {
			return cur
		}
		next := u.Unwrap()
		if next == nil {
			return cur
		}
		cur = next
	}
	return port
}

func checkReviewPortFences(ctx context.Context, port evnectere.ReviewPort) error {
	cur := port
	for depth := 0; cur != nil && depth < maxReviewPortUnwrapDepth; depth++ {
		if f, ok := cur.(*fencedReviewPort); ok {
			if err := f.checkReviewPortOwner(ctx); err != nil {
				return err
			}
		}
		u, ok := cur.(reviewPortUnwrapper)
		if !ok {
			return nil
		}
		next := u.Unwrap()
		if next == nil {
			return nil
		}
		cur = next
	}
	return nil
}

// needsZeroCursorRetentionProbe reports whether an unflagged ObserveReviews
// response starting at cursor 0 omits sequence 1 and therefore must be checked
// against the port's retained window before being treated as complete or idle.
// Nectere's local ReviewPort skips its retention-window check when afterSeq==0,
// and probing after=1 alone misses both minRetainedSeq == 2 (since 1+1 == 2)
// and truncated suffix pages whose page high-water stays within ring capacity
// while the global high-water has already exceeded it.
func needsZeroCursorRetentionProbe(afterSeq uint64, resp evnectere.ObserveReviewsResponse) bool {
	return afterSeq == 0 && (len(resp.Events) == 0 || resp.Events[0].Seq > 1)
}

func probeZeroCursorRetention(
	ctx context.Context,
	port evnectere.ReviewPort,
	scope evnectere.ReviewScope,
	afterSeq, pageMaxSeq uint64,
	resp evnectere.ObserveReviewsResponse,
	metrics *eventumReviewMetrics,
	beforeProbe func(context.Context) error,
) error {
	if !needsZeroCursorRetentionProbe(afterSeq, resp) {
		return nil
	}
	if port == nil {
		return fmt.Errorf("zero-cursor retention probe requires non-nil ReviewPort")
	}
	if provider, ok := unwrapReviewRetentionWindow(port); ok {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if beforeProbe != nil {
			if err := beforeProbe(ctx); err != nil {
				return err
			}
		}
		if err := checkReviewPortFences(ctx, port); err != nil {
			return err
		}
		minRetained, highWater, capacity := provider.ReviewRetentionWindow()
		if highWater < resp.HighWaterSeq {
			return &reviewCursorGapError{
				Scope:          scope,
				AfterSeq:       0,
				PageMaxSeq:     pageMaxSeq,
				MinRetainedSeq: minRetained,
				HighWaterSeq:   resp.HighWaterSeq,
				Reason:         fmt.Sprintf("zero-cursor retention window high-water %d regressed below observed %d", highWater, resp.HighWaterSeq),
			}
		}
		if minRetained > 1 || (capacity > 0 && highWater > capacity) {
			return &reviewCursorGapError{
				Scope:          scope,
				AfterSeq:       0,
				PageMaxSeq:     pageMaxSeq,
				MinRetainedSeq: max(minRetained, 2),
				HighWaterSeq:   max(highWater, resp.HighWaterSeq),
				Reason:         fmt.Sprintf("zero-cursor first read ambiguous: retention window [%d,%d] (capacity %d) may have evicted seq 1; require explicit fenced resync", minRetained, highWater, capacity),
			}
		}
		if (highWater > 0 && minRetained == 0) || minRetained > highWater {
			return &reviewCursorGapError{
				Scope:          scope,
				AfterSeq:       0,
				PageMaxSeq:     pageMaxSeq,
				MinRetainedSeq: max(minRetained, 2),
				HighWaterSeq:   max(highWater, resp.HighWaterSeq),
				Reason:         fmt.Sprintf("zero-cursor first read ambiguous: inconsistent retention window [%d,%d] (capacity %d); require explicit fenced resync", minRetained, highWater, capacity),
			}
		}
		return nil
	}
	if !resp.Truncated && resp.HighWaterSeq < 2 {
		return nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if beforeProbe != nil {
		if err := beforeProbe(ctx); err != nil {
			return err
		}
	}
	if metrics != nil {
		metrics.ReviewPortObserveCalls.Add(1)
	}
	probe, err := port.ObserveReviews(ctx, scope, evnectere.FormatReviewCursorSeq(1))
	if err != nil {
		return err
	}
	if gErr := validateObserveResponseIntegrity(scope, 1, pageMaxSeq, probe); gErr != nil {
		var ge *reviewCursorGapError
		if errors.As(gErr, &ge) && ge != nil {
			ge.AfterSeq = 0
			ge.PageMaxSeq = pageMaxSeq
			ge.MinRetainedSeq = max(ge.MinRetainedSeq, firstRetainedEventSeq(resp.Events))
			ge.HighWaterSeq = max(ge.HighWaterSeq, resp.HighWaterSeq)
			ge.Reason = "zero-cursor retention probe (after=1) detected gap: " + ge.Reason
			return ge
		}
		return gErr
	}
	if !probe.Truncated && probe.HighWaterSeq < resp.HighWaterSeq {
		return &reviewCursorGapError{
			Scope:          scope,
			AfterSeq:       0,
			PageMaxSeq:     pageMaxSeq,
			MinRetainedSeq: firstRetainedEventSeq(resp.Events),
			HighWaterSeq:   resp.HighWaterSeq,
			Reason:         fmt.Sprintf("zero-cursor retention probe (after=1) high-water %d regressed below %d", probe.HighWaterSeq, resp.HighWaterSeq),
		}
	}
	authHigh := max(resp.HighWaterSeq, probe.HighWaterSeq)
	if resp.Truncated || probe.Truncated {
		if beforeProbe != nil {
			if err := beforeProbe(ctx); err != nil {
				return err
			}
		}
		if err := checkReviewPortFences(ctx, port); err != nil {
			return err
		}
		basePort := unwrapBaseReviewPort(port)
		if metrics != nil {
			metrics.ReviewPortSnapshotCalls.Add(1)
		}
		snap, sErr := basePort.SnapshotReviews(ctx, scope)
		// Discard payload slices immediately; this snapshot is read solely for
		// its authoritative high-water cursor and sequence watermark.
		snap.Slots = nil
		snap.Jobs = nil
		if sErr != nil {
			return sErr
		}
		trimmedCursor := strings.TrimSpace(string(snap.HighWaterCursor))
		if trimmedCursor == "" {
			return &reviewCursorGapError{
				Scope:          scope,
				AfterSeq:       0,
				PageMaxSeq:     pageMaxSeq,
				MinRetainedSeq: firstRetainedEventSeq(resp.Events),
				HighWaterSeq:   max(authHigh, snap.HighWaterSeq),
				Reason:         "zero-cursor authoritative snapshot missing high_water_cursor; cannot verify truncated first read",
			}
		}
		curSeq, cErr := evnectere.ParseReviewCursorSeq(snap.HighWaterCursor)
		if cErr != nil {
			return &reviewCursorGapError{
				Scope:          scope,
				AfterSeq:       0,
				PageMaxSeq:     pageMaxSeq,
				MinRetainedSeq: firstRetainedEventSeq(resp.Events),
				HighWaterSeq:   max(authHigh, snap.HighWaterSeq),
				Reason:         fmt.Sprintf("zero-cursor authoritative snapshot high_water_cursor %q unparseable: %v", snap.HighWaterCursor, cErr),
			}
		}
		if curSeq != snap.HighWaterSeq {
			return &reviewCursorGapError{
				Scope:          scope,
				AfterSeq:       0,
				PageMaxSeq:     pageMaxSeq,
				MinRetainedSeq: firstRetainedEventSeq(resp.Events),
				HighWaterSeq:   max(authHigh, snap.HighWaterSeq, curSeq),
				Reason:         fmt.Sprintf("zero-cursor authoritative snapshot high_water_cursor seq %d mismatches high_water_seq %d", curSeq, snap.HighWaterSeq),
			}
		}
		if snap.HighWaterSeq < authHigh {
			return &reviewCursorGapError{
				Scope:          scope,
				AfterSeq:       0,
				PageMaxSeq:     pageMaxSeq,
				MinRetainedSeq: firstRetainedEventSeq(resp.Events),
				HighWaterSeq:   authHigh,
				Reason:         fmt.Sprintf("zero-cursor authoritative snapshot high-water %d regressed below observed %d", snap.HighWaterSeq, authHigh),
			}
		}
		authHigh = max(authHigh, snap.HighWaterSeq)
	}
	if authHigh > defaultReviewPortMaxRingSize {
		return &reviewCursorGapError{
			Scope:          scope,
			AfterSeq:       0,
			PageMaxSeq:     pageMaxSeq,
			MinRetainedSeq: max(uint64(2), authHigh-defaultReviewPortMaxRingSize+1),
			HighWaterSeq:   authHigh,
			Reason:         fmt.Sprintf("zero-cursor first read ambiguous: authoritative high-water %d exceeds default ring capacity %d and seq 1 is absent; require explicit fenced resync", authHigh, defaultReviewPortMaxRingSize),
		}
	}
	return nil
}

func (b *eventumReviewWakeBridge) blockedGapError(gap eventumReviewBlockedGap) error {
	return fmt.Errorf("%w: swarm=%s source=%s expected_after=%d page_max=%d min_retained=%d observed_high_water=%d reason=%s",
		errReviewGapBlocked, gap.SwarmID, gap.Source, gap.ExpectedAfterSeq, gap.PageMaxSeq, gap.MinRetainedSeq, gap.ObservedHighWaterSeq, gap.Reason)
}

func (b *eventumReviewWakeBridge) gapSourceName(defaultSource string) string {
	if b.isShadow {
		return "shadow"
	}
	return defaultSource
}

func (b *eventumReviewWakeBridge) buildBlockedGapRecord(
	sid, scopeKey string,
	fallbackAfterSeq, fallbackPageMax uint64,
	cause error,
	source string,
	epoch uint64,
) eventumReviewBlockedGap {
	gap := eventumReviewBlockedGap{
		SwarmID:          sid,
		ScopeKey:         scopeKey,
		ExpectedAfterSeq: fallbackAfterSeq,
		PageMaxSeq:       fallbackPageMax,
		Reason:           strings.TrimSpace(cause.Error()),
		Source:           b.gapSourceName(source),
		SchedulerEpoch:   epoch,
	}
	var ge *reviewCursorGapError
	if errors.As(cause, &ge) && ge != nil {
		gap.ExpectedAfterSeq = ge.AfterSeq
		if ge.PageMaxSeq > 0 || fallbackPageMax == 0 {
			gap.PageMaxSeq = ge.PageMaxSeq
		}
		gap.MinRetainedSeq = ge.MinRetainedSeq
		gap.ObservedHighWaterSeq = ge.HighWaterSeq
		if strings.TrimSpace(ge.Reason) != "" {
			gap.Reason = ge.Reason
		}
		return gap
	}
	var be *reviewBoundaryError
	if errors.As(cause, &be) && be != nil {
		if be.MaxSeq > 0 || fallbackPageMax == 0 {
			gap.PageMaxSeq = be.MaxSeq
		}
		gap.ObservedHighWaterSeq = be.ObservedSeq
		if strings.TrimSpace(be.Reason) != "" {
			gap.Reason = be.Reason
		}
	}
	return gap
}

func (b *eventumReviewWakeBridge) recordAndReturnBlockedGapLocked(
	ctx context.Context,
	sid, scopeKey string,
	fallbackAfterSeq, fallbackPageMax uint64,
	cause error,
	source, ownerID string,
	epoch uint64,
) error {
	if errors.Is(cause, errReviewGapBlocked) {
		return cause
	}
	gap := b.buildBlockedGapRecord(sid, scopeKey, fallbackAfterSeq, fallbackPageMax, cause, source, epoch)
	saved, recErr := b.hostStore.RecordBlockedGap(ctx, gap, ownerID, epoch)
	if recErr != nil {
		if errors.Is(recErr, errReviewSchedulerFenced) {
			return recErr
		}
		return fmt.Errorf("%w: persist blocked gap failed (%v): %w", errReviewGapBlocked, recErr, cause)
	}
	b.metrics.BlockedGapDetections.Add(1)
	return fmt.Errorf("%w: %w", b.blockedGapError(saved), cause)
}

func (b *eventumReviewWakeBridge) attachBlockedGapToOutcome(ctx context.Context, out *eventumReviewConsumeOutcome, sid, scopeKey string) {
	if out == nil {
		return
	}
	out.Blocked = true
	if gap, ok, err := b.hostStore.GetBlockedGap(ctx, sid, scopeKey); err == nil && ok {
		cp := gap
		out.BlockedGap = &cp
	}
}

func (b *eventumReviewWakeBridge) currentConsumerCursorSeq(ctx context.Context, reviewScope evnectere.ReviewScope) (uint64, bool, error) {
	cur, ok, err := b.consumerStore.LoadCursor(ctx, reviewwatch.ScopeKey(reviewScope))
	if err != nil || !ok {
		return 0, ok, err
	}
	seq, pErr := evnectere.ParseReviewCursorSeq(cur)
	if pErr != nil {
		return 0, true, fmt.Errorf("parse consumer review cursor %q: %w", cur, pErr)
	}
	return seq, true, nil
}

func (b *eventumReviewWakeBridge) currentConsumerBoundLocked(ctx context.Context, reviewScope evnectere.ReviewScope, sid string) uint64 {
	var bound uint64
	if ing, ok, err := b.hostStore.GetIngress(ctx, sid); err == nil && ok && ing.SubmittedSeq > bound {
		bound = ing.SubmittedSeq
	}
	if prog, ok, err := b.hostStore.GetConsumerProgress(ctx, sid); err == nil && ok && prog.LastAckedSourceSeq > bound {
		bound = prog.LastAckedSourceSeq
	}
	if curSeq, ok, err := b.currentConsumerCursorSeq(ctx, reviewScope); err == nil && ok && curSeq > bound {
		bound = curSeq
	}
	return bound
}

// verifyBoundedRangeRetained walks ObserveReviews strictly across (afterSeq, targetMax]
// through boundedReviewPort so both explicit cursor-expiry flags and missing expected
// ingested sequences (including afterSeq == 0 on rotated rings) are rejected before
// seeding an initial cursor or accepting a bounded replay.
func verifyBoundedRangeRetained(
	ctx context.Context,
	port evnectere.ReviewPort,
	rScope evnectere.ReviewScope,
	afterSeq, targetMax uint64,
	expectedSeqs []uint64,
	metrics *eventumReviewMetrics,
) (evnectere.ObserveReviewsResponse, error) {
	probePort := &boundedReviewPort{
		inner:        port,
		swarmID:      rScope.SwarmID,
		maxSeq:       targetMax,
		enforceCap:   true,
		expectedSeqs: expectedSeqs,
		metrics:      metrics,
	}
	cursorSeq := afterSeq
	var lastResp evnectere.ObserveReviewsResponse
	for page := 0; page < 64; page++ {
		resp, err := probePort.ObserveReviews(ctx, rScope, evnectere.FormatReviewCursorSeq(cursorSeq))
		if err != nil {
			return evnectere.ObserveReviewsResponse{}, err
		}
		lastResp = resp
		if !resp.Truncated || resp.HighWaterSeq >= targetMax {
			return resp, nil
		}
		if resp.HighWaterSeq <= cursorSeq {
			return evnectere.ObserveReviewsResponse{}, &reviewCursorGapError{
				Scope:        rScope,
				AfterSeq:     cursorSeq,
				PageMaxSeq:   targetMax,
				HighWaterSeq: resp.HighWaterSeq,
				Reason:       fmt.Sprintf("bounded retention probe stalled at seq %d below %d", resp.HighWaterSeq, targetMax),
			}
		}
		cursorSeq = resp.HighWaterSeq
	}
	return lastResp, &reviewCursorGapError{
		Scope:        rScope,
		AfterSeq:     cursorSeq,
		PageMaxSeq:   targetMax,
		HighWaterSeq: lastResp.HighWaterSeq,
		Reason:       fmt.Sprintf("bounded retention probe exceeded page limit before reaching seq %d", targetMax),
	}
}

func (b *eventumReviewWakeBridge) ensureInitialCursorForBoundedPass(
	ctx context.Context,
	reviewScope evnectere.ReviewScope,
	consumerPort evnectere.ReviewPort,
	pageBound uint64,
	expectedSeqs []uint64,
	epoch uint64,
) error {
	rwScopeKey := reviewwatch.ScopeKey(reviewScope)
	_, hasCursor, err := b.consumerStore.LoadCursor(ctx, rwScopeKey)
	if err != nil || hasCursor {
		return err
	}
	if err := b.verifyOwner(ctx, reviewScope.SwarmID, epoch); err != nil {
		return err
	}
	rScope := evnectere.ReviewScope{
		SwarmID:         reviewScope.SwarmID,
		CallerPrincipal: b.principal,
	}
	if _, err := verifyBoundedRangeRetained(ctx, consumerPort, rScope, 0, pageBound, expectedSeqs, b.metrics); err != nil {
		return err
	}
	if err := b.verifyOwner(ctx, reviewScope.SwarmID, epoch); err != nil {
		return err
	}
	// Seed sequence 0 only after retained history through pageBound is verified intact
	// so bounded WakePort pages advance incrementally instead of snapshotting past N.
	return b.consumerStore.SaveCursor(ctx, rwScopeKey, evnectere.FormatReviewCursorSeq(0), b.clock.Now().UTC())
}

func (b *eventumReviewWakeBridge) runBoundedConsumerReconcileLocked(
	ctx context.Context,
	out *eventumReviewConsumeOutcome,
	sid, scopeKey string,
	reviewScope evnectere.ReviewScope,
	consumerPort evnectere.ReviewPort,
	probeHook func(context.Context, reviewwatch.ReviewObligation, string) error,
	pageBound uint64,
	expectedSeqs []uint64,
	ownerID string,
	epoch uint64,
) (reviewwatch.ReconcileReport, error) {
	if pageBound == 0 {
		pageBound = b.currentConsumerBoundLocked(ctx, reviewScope, sid)
	}
	curSeq, _, cErr := b.currentConsumerCursorSeq(ctx, reviewScope)
	if cErr != nil {
		return reviewwatch.ReconcileReport{}, cErr
	}
	if err := b.ensureInitialCursorForBoundedPass(ctx, reviewScope, consumerPort, pageBound, expectedSeqs, epoch); err != nil {
		if isReviewGapOrBoundaryError(err) {
			gErr := b.recordAndReturnBlockedGapLocked(ctx, sid, scopeKey, curSeq, pageBound, err, "consumer", ownerID, epoch)
			b.attachBlockedGapToOutcome(ctx, out, sid, scopeKey)
			return reviewwatch.ReconcileReport{}, gErr
		}
		return reviewwatch.ReconcileReport{}, err
	}
	if err := b.verifyOwner(ctx, sid, epoch); err != nil {
		return reviewwatch.ReconcileReport{}, err
	}
	portForPage := &boundedReviewPort{
		inner:        consumerPort,
		swarmID:      sid,
		maxSeq:       pageBound,
		enforceCap:   true,
		expectedSeqs: expectedSeqs,
		metrics:      b.metrics,
	}
	rec, err := reviewwatch.NewReconciler(reviewwatch.Config{
		Clock:     b.clock,
		Store:     b.consumerStore,
		Port:      portForPage,
		ProbeHook: probeHook,
	})
	if err != nil {
		return reviewwatch.ReconcileReport{}, err
	}
	b.metrics.ConsumerRuns.Add(1)
	rep, err := rec.ReconcileScope(ctx, reviewScope)
	if err != nil {
		if isReviewGapOrBoundaryError(err) {
			gErr := b.recordAndReturnBlockedGapLocked(ctx, sid, scopeKey, curSeq, pageBound, err, "consumer", ownerID, epoch)
			b.attachBlockedGapToOutcome(ctx, out, sid, scopeKey)
			return reviewwatch.ReconcileReport{}, gErr
		}
		return reviewwatch.ReconcileReport{}, err
	}
	return rep, nil
}

// resyncSnapshotReviewPort feeds a single pre-verified ReviewSnapshot into
// reviewwatch.ReconcileScope during explicit fenced gap recovery while keeping
// capabilities, lookups, pre-repair checks, and conditional repairs routed
// through the owner-fenced inner ReviewPort.
type resyncSnapshotReviewPort struct {
	inner      evnectere.ReviewPort
	snap       evnectere.ReviewSnapshot
	syncServed bool
}

func (p *resyncSnapshotReviewPort) Unwrap() evnectere.ReviewPort {
	if p == nil {
		return nil
	}
	return p.inner
}

func (p *resyncSnapshotReviewPort) ReviewCapabilities(ctx context.Context) (evnectere.ReviewPortCapabilities, error) {
	return p.inner.ReviewCapabilities(ctx)
}

func (p *resyncSnapshotReviewPort) ObserveReviews(ctx context.Context, scope evnectere.ReviewScope, afterCursor evnectere.ReviewCursor) (evnectere.ObserveReviewsResponse, error) {
	if _, err := p.inner.ReviewCapabilities(ctx); err != nil {
		return evnectere.ObserveReviewsResponse{}, err
	}
	return evnectere.ObserveReviewsResponse{
		Scope:           scope,
		AfterCursor:     afterCursor,
		HighWaterCursor: p.snap.HighWaterCursor,
		HighWaterSeq:    p.snap.HighWaterSeq,
		GapDetected:     true,
		CursorExpired:   true,
		GapReason:       "explicit fenced snapshot resync",
	}, nil
}

func (p *resyncSnapshotReviewPort) SnapshotReviews(ctx context.Context, scope evnectere.ReviewScope) (evnectere.ReviewSnapshot, error) {
	if !p.syncServed {
		if _, err := p.inner.ReviewCapabilities(ctx); err != nil {
			return evnectere.ReviewSnapshot{}, err
		}
		p.syncServed = true
		return p.snap, nil
	}
	return p.inner.SnapshotReviews(ctx, scope)
}

func (p *resyncSnapshotReviewPort) RepairPendingSlot(ctx context.Context, req evnectere.RepairPendingSlotRequest) (evnectere.RepairPendingSlotResult, error) {
	return p.inner.RepairPendingSlot(ctx, req)
}

func (p *resyncSnapshotReviewPort) LookupRepair(ctx context.Context, scope evnectere.ReviewScope, effectKey, expectedCanonicalDigest string) (evnectere.RepairLookupResult, error) {
	return p.inner.LookupRepair(ctx, scope, effectKey, expectedCanonicalDigest)
}

// BlockedReviewGap inspects any persisted unresolved review gap for swarmID.
func (r *eventumReviewReconciler) BlockedReviewGap(ctx context.Context, swarmID string) (eventumReviewBlockedGap, bool, error) {
	if r == nil {
		return eventumReviewBlockedGap{}, false, fmt.Errorf("eventum review reconciler unavailable")
	}
	sid := strings.TrimSpace(swarmID)
	if sid == "" {
		return eventumReviewBlockedGap{}, false, fmt.Errorf("empty swarm_id")
	}
	var bridge *eventumReviewWakeBridge
	if r.wakeBridge != nil && r.wakeBridge.hostStore != nil {
		bridge = r.wakeBridge
	} else if r.mode == eventumReviewModeShadow && r.shadow != nil && r.shadow.bridge != nil && r.shadow.bridge.hostStore != nil {
		bridge = r.shadow.bridge
	}
	if bridge == nil {
		return eventumReviewBlockedGap{}, false, nil
	}
	scopeKey, err := bridge.consumerScope(sid).Encode()
	if err != nil {
		return eventumReviewBlockedGap{}, false, err
	}
	return bridge.hostStore.GetBlockedGap(ctx, sid, scopeKey)
}

// ResyncBlockedReviewGap recovers a persisted blocked review gap for swarmID.
//
// Contract:
//   - Only supported in eventum_scheduler mode (rejected in legacy "" and shadow modes).
//   - Acquires locks in strict order wakeBridge.mu < reconcileMu < scopeSchedulerLock < hostStore.mu
//     and requires an active, unfrozen durable (owner, epoch) lease held by this instance.
//   - First attempts verified bounded replay via ObserveReviews up to the bounded target
//     without skipping uningested Eventum facts or capturing an uncapped snapshot.
//   - If bounded replay cannot close the gap, fails closed unless allowSnapshotResync is
//     true (never automatic on periodic ticks). When true, captures and validates an
//     uncapped SnapshotReviews (non-empty, parseable, consistent, monotonic cursor and
//     redacted payload), reconciles it once through reviewwatch under owner/epoch fencing,
//     acknowledges superseded Eventum wake records with source_seq <= snapshot high-water,
//     and atomically advances the ingress baseline, records the resync floor, clears stale
//     page checkpoints, and deletes the blocked-gap row under owner+epoch CAS.
func (r *eventumReviewReconciler) ResyncBlockedReviewGap(
	ctx context.Context,
	swarmID string,
	allowSnapshotResync bool,
) (eventumReviewGapRecoveryResult, error) {
	sid := strings.TrimSpace(swarmID)
	res := eventumReviewGapRecoveryResult{SwarmID: sid, Method: "none"}
	if r == nil || r.mode != eventumReviewModeEventumScheduler || r.wakeBridge == nil || r.wakeBridge.hostStore == nil {
		return res, contract.NewError(contract.ErrKindUnsupported, contract.ReasonCapabilityMissing,
			"blocked review gap recovery requires active eventum_scheduler mode")
	}
	if sid == "" {
		return res, fmt.Errorf("empty swarm_id")
	}
	r.wakeBridge.mu.Lock()
	defer r.wakeBridge.mu.Unlock()
	r.reconcileMu.Lock()
	defer r.reconcileMu.Unlock()
	if err := r.preCheckActiveSchedulerReadOnly(ctx, sid, "eventum"); err != nil {
		return res, err
	}
	lock, err := r.acquireScopeSchedulerLock(ctx, sid)
	if err != nil {
		return res, err
	}
	if lock != nil {
		defer func() { _ = lock.Release() }()
	}
	if _, found, gErr := r.wakeBridge.hostStore.GetSchedulerState(ctx, sid); gErr != nil {
		return res, gErr
	} else if !found {
		r.metrics.FencedRejections.Add(1)
		return res, fmt.Errorf("%w: scope %s scheduler state absent", errReviewSchedulerFenced, sid)
	}
	st, err := r.verifyActiveScheduler(ctx, sid, "eventum", 0)
	if err != nil {
		return res, err
	}
	ownerID := st.OwnerID
	epoch := st.SchedulerEpoch
	writerID := reviewScopedEpochWriterID(ownerID, epoch)
	checkOwner := func(cCtx context.Context) error {
		_, vErr := r.verifyActiveScheduler(cCtx, sid, "eventum", epoch)
		return vErr
	}
	fencedPort := wrapFencedReviewPort(r.port, checkOwner)
	probeHook := wrapFencedProbeHook(r.probeHook, checkOwner)

	cScope := r.wakeBridge.consumerScope(sid)
	cScopeKey, err := cScope.Encode()
	if err != nil {
		return res, err
	}
	gap, blocked, err := r.wakeBridge.hostStore.GetBlockedGap(ctx, sid, cScopeKey)
	if err != nil || !blocked {
		return res, err
	}
	gapCopy := gap
	res.ClearedGap = &gapCopy

	reviewScope := evnectere.ReviewScope{SwarmID: sid, CallerPrincipal: r.principal}
	rwScopeKey := reviewwatch.ScopeKey(reviewScope)
	curCursor, hasCur, err := r.store.LoadCursor(ctx, rwScopeKey)
	if err != nil {
		return res, err
	}
	var curSeq uint64
	if hasCur {
		parsed, pErr := evnectere.ParseReviewCursorSeq(curCursor)
		if pErr != nil {
			return res, fmt.Errorf("parse consumer review cursor %q: %w", curCursor, pErr)
		}
		curSeq = parsed
	}
	ing, _, err := r.wakeBridge.hostStore.GetIngress(ctx, sid)
	if err != nil {
		return res, err
	}
	res.FromSeq = curSeq
	res.ToSeq = curSeq
	res.Cursor = curCursor

	// Phase A: verified bounded replay if the retained stream is now intact.
	if replayRes, ok, replayErr := r.tryBoundedGapReplayLocked(
		ctx, sid, cScopeKey, reviewScope, rwScopeKey, fencedPort, probeHook,
		gap, hasCur, curSeq, ing, ownerID, epoch, checkOwner,
	); ok {
		return replayRes, nil
	} else if replayErr != nil && !isReviewGapOrBoundaryError(replayErr) {
		return res, replayErr
	} else if !allowSnapshotResync {
		return res, fmt.Errorf("%w: bounded replay unavailable (%v); explicit fenced snapshot resync required",
			r.wakeBridge.blockedGapError(gap), replayErr)
	}

	// Phase B: explicit fenced snapshot resync.
	if err := checkOwner(ctx); err != nil {
		return res, err
	}
	if r.metrics != nil {
		r.metrics.ReviewPortSnapshotCalls.Add(1)
	}
	snap, err := fencedPort.SnapshotReviews(ctx, reviewScope)
	if err != nil {
		return res, fmt.Errorf("capture fenced resync snapshot for %s: %w", sid, err)
	}
	floorSeq := max(curSeq, ing.SubmittedSeq, gap.ExpectedAfterSeq, gap.PageMaxSeq, gap.ObservedHighWaterSeq)
	if err := validateResyncSnapshot(reviewScope, snap, floorSeq); err != nil {
		return res, err
	}

	resyncPort := &resyncSnapshotReviewPort{inner: fencedPort, snap: snap}
	rwRec, err := reviewwatch.NewReconciler(reviewwatch.Config{
		Clock:     r.clock,
		Store:     r.store,
		Port:      resyncPort,
		ProbeHook: probeHook,
	})
	if err != nil {
		return res, err
	}
	r.metrics.ConsumerRuns.Add(1)
	rep, err := rwRec.ReconcileScope(ctx, reviewScope)
	if err != nil {
		return res, err
	}
	savedCur, savedOK, err := r.store.LoadCursor(ctx, rwScopeKey)
	if err != nil {
		return res, err
	}
	if !resyncPort.syncServed || !savedOK || savedCur != snap.HighWaterCursor {
		return res, contract.NewError(contract.ErrKindPermanent, contract.ReasonCorruptState,
			fmt.Sprintf("fenced resync cursor verification failed for %s: served=%t ok=%t got=%q want=%q",
				sid, resyncPort.syncServed, savedOK, savedCur, snap.HighWaterCursor))
	}
	if err := checkOwner(ctx); err != nil {
		return res, err
	}
	ackedThrough, err := r.wakeBridge.ackSupersededWakesForResyncLocked(
		ctx, sid, cScopeKey, cScope, snap.HighWaterSeq, writerID, ownerID, epoch, rep,
	)
	if err != nil {
		return res, err
	}
	if err := checkOwner(ctx); err != nil {
		return res, err
	}
	if err := r.wakeBridge.hostStore.CompleteGapResync(
		ctx, sid, cScopeKey, snap.HighWaterSeq, string(snap.HighWaterCursor), ownerID, epoch, gap.SchedulerEpoch,
	); err != nil {
		return res, err
	}
	r.recovered[sid] = true
	r.metrics.BlockedGapResyncs.Add(1)
	res.Recovered = true
	res.Method = "fenced_snapshot_resync"
	res.ToSeq = snap.HighWaterSeq
	res.Cursor = snap.HighWaterCursor
	res.Report = rep
	res.WakeAckedThrough = ackedThrough
	return res, nil
}

func (r *eventumReviewReconciler) tryBoundedGapReplayLocked(
	ctx context.Context,
	sid, cScopeKey string,
	reviewScope evnectere.ReviewScope,
	rwScopeKey string,
	fencedPort evnectere.ReviewPort,
	probeHook func(context.Context, reviewwatch.ReviewObligation, string) error,
	gap eventumReviewBlockedGap,
	hasCur bool,
	curSeq uint64,
	ing eventumReviewIngressState,
	ownerID string,
	epoch uint64,
	checkOwner func(context.Context) error,
) (eventumReviewGapRecoveryResult, bool, error) {
	if err := checkOwner(ctx); err != nil {
		return eventumReviewGapRecoveryResult{}, false, err
	}
	// If an earlier interrupted snapshot resync already moved the consumer cursor
	// (or staged a pending ack) past the blocked boundary/ingress floor, require
	// Phase B to finish acknowledging and calling CompleteGapResync rather than
	// clearing the gap via Phase A.
	if hasCur && ((gap.PageMaxSeq > 0 && curSeq > gap.PageMaxSeq) || curSeq > ing.SubmittedSeq) {
		return eventumReviewGapRecoveryResult{}, false, &reviewCursorGapError{
			Scope:        reviewScope,
			AfterSeq:     gap.ExpectedAfterSeq,
			PageMaxSeq:   gap.PageMaxSeq,
			HighWaterSeq: curSeq,
			Reason:       fmt.Sprintf("consumer cursor %d exceeds blocked boundary %d or submitted seq %d; finish snapshot resync", curSeq, gap.PageMaxSeq, ing.SubmittedSeq),
		}
	}
	if prog, ok, pErr := r.wakeBridge.hostStore.GetConsumerProgress(ctx, sid); pErr != nil {
		return eventumReviewGapRecoveryResult{}, false, pErr
	} else if ok && prog.PendingAckThroughSeq > 0 && prog.PendingAckSourceSeq > gap.PageMaxSeq && gap.PageMaxSeq > 0 {
		return eventumReviewGapRecoveryResult{}, false, &reviewCursorGapError{
			Scope:        reviewScope,
			AfterSeq:     gap.ExpectedAfterSeq,
			PageMaxSeq:   gap.PageMaxSeq,
			HighWaterSeq: prog.PendingAckSourceSeq,
			Reason:       fmt.Sprintf("pending resync ack through source seq %d awaits snapshot resync completion", prog.PendingAckSourceSeq),
		}
	}
	targetMax := gap.PageMaxSeq
	if gap.Source == "ingress" {
		targetMax = max(curSeq, ing.SubmittedSeq, gap.ExpectedAfterSeq)
	} else if targetMax == 0 {
		targetMax = max(curSeq, ing.SubmittedSeq)
	}
	if targetMax < curSeq {
		targetMax = curSeq
	}
	expectedSeqs, err := r.wakeBridge.hostStore.ListIngestedSourceSeqs(ctx, sid, curSeq, targetMax)
	if err != nil {
		return eventumReviewGapRecoveryResult{}, false, err
	}
	// When ingress reported the gap, verify the ingress cursor itself is also intact.
	if gap.Source == "ingress" {
		r.metrics.ReviewPortObserveCalls.Add(1)
		iProbe, iErr := fencedPort.ObserveReviews(ctx, reviewScope, evnectere.FormatReviewCursorSeq(ing.SubmittedSeq))
		if iErr != nil {
			return eventumReviewGapRecoveryResult{}, false, iErr
		}
		if gErr := validateObserveResponseIntegrity(reviewScope, ing.SubmittedSeq, ing.SubmittedSeq, iProbe); gErr != nil {
			return eventumReviewGapRecoveryResult{}, false, gErr
		}
		if pErr := probeZeroCursorRetention(ctx, fencedPort, reviewScope, ing.SubmittedSeq, ing.SubmittedSeq, iProbe, r.metrics, nil); pErr != nil {
			return eventumReviewGapRecoveryResult{}, false, pErr
		}
		if gap.ObservedHighWaterSeq > 0 && !iProbe.Truncated && iProbe.HighWaterSeq < gap.ObservedHighWaterSeq {
			return eventumReviewGapRecoveryResult{}, false, &reviewCursorGapError{
				Scope:        reviewScope,
				AfterSeq:     ing.SubmittedSeq,
				PageMaxSeq:   targetMax,
				HighWaterSeq: iProbe.HighWaterSeq,
				Reason:       fmt.Sprintf("source high-water %d regressed below observed %d", iProbe.HighWaterSeq, gap.ObservedHighWaterSeq),
			}
		}
	}
	probeAfter := curSeq
	if !hasCur {
		probeAfter = 0
	}
	if gap.ExpectedAfterSeq < probeAfter {
		probeAfter = gap.ExpectedAfterSeq
	}
	if probeAfter < curSeq {
		probeExpected, peErr := r.wakeBridge.hostStore.ListIngestedSourceSeqs(ctx, sid, probeAfter, targetMax)
		if peErr != nil {
			return eventumReviewGapRecoveryResult{}, false, peErr
		}
		expectedSeqs = probeExpected
	}
	probeResp, err := verifyBoundedRangeRetained(ctx, fencedPort, reviewScope, probeAfter, targetMax, expectedSeqs, r.metrics)
	if err != nil {
		return eventumReviewGapRecoveryResult{}, false, err
	}
	if gap.ObservedHighWaterSeq > 0 && !probeResp.Truncated && targetMax >= gap.ObservedHighWaterSeq && probeResp.HighWaterSeq < gap.ObservedHighWaterSeq {
		return eventumReviewGapRecoveryResult{}, false, &reviewCursorGapError{
			Scope:        reviewScope,
			AfterSeq:     probeAfter,
			PageMaxSeq:   targetMax,
			HighWaterSeq: probeResp.HighWaterSeq,
			Reason:       fmt.Sprintf("bounded replay high-water %d below observed %d", probeResp.HighWaterSeq, gap.ObservedHighWaterSeq),
		}
	}
	if !hasCur {
		if err := r.wakeBridge.ensureInitialCursorForBoundedPass(ctx, reviewScope, fencedPort, targetMax, expectedSeqs, epoch); err != nil {
			return eventumReviewGapRecoveryResult{}, false, err
		}
	}
	replayPort := &boundedReviewPort{
		inner:        fencedPort,
		swarmID:      sid,
		maxSeq:       targetMax,
		enforceCap:   true,
		expectedSeqs: expectedSeqs,
		metrics:      r.metrics,
	}
	rwRec, err := reviewwatch.NewReconciler(reviewwatch.Config{
		Clock:     r.clock,
		Store:     r.store,
		Port:      replayPort,
		ProbeHook: probeHook,
	})
	if err != nil {
		return eventumReviewGapRecoveryResult{}, false, err
	}
	r.metrics.ConsumerRuns.Add(1)
	rep, err := rwRec.ReconcileScope(ctx, reviewScope)
	if err != nil {
		return eventumReviewGapRecoveryResult{}, false, err
	}
	newCur, newOK, err := r.store.LoadCursor(ctx, rwScopeKey)
	if err != nil {
		return eventumReviewGapRecoveryResult{}, false, err
	}
	var newSeq uint64
	if newOK {
		parsed, pErr := evnectere.ParseReviewCursorSeq(newCur)
		if pErr != nil {
			return eventumReviewGapRecoveryResult{}, false, pErr
		}
		if parsed > targetMax {
			return eventumReviewGapRecoveryResult{}, false, &reviewBoundaryError{
				Scope:       reviewScope,
				MaxSeq:      targetMax,
				ObservedSeq: parsed,
				Cursor:      newCur,
				Reason:      fmt.Sprintf("bounded replay cursor %d exceeded target %d", parsed, targetMax),
			}
		}
		newSeq = parsed
	}
	if err := checkOwner(ctx); err != nil {
		return eventumReviewGapRecoveryResult{}, false, err
	}
	if err := r.wakeBridge.hostStore.ClearBlockedGap(ctx, sid, cScopeKey, ownerID, epoch, gap.SchedulerEpoch); err != nil {
		return eventumReviewGapRecoveryResult{}, false, err
	}
	r.metrics.BlockedGapReplays.Add(1)
	gapCopy := gap
	return eventumReviewGapRecoveryResult{
		SwarmID:    sid,
		Recovered:  true,
		Method:     "bounded_replay",
		FromSeq:    curSeq,
		ToSeq:      newSeq,
		Cursor:     newCur,
		ClearedGap: &gapCopy,
		Report:     rep,
	}, true, nil
}

func validateResyncSnapshot(scope evnectere.ReviewScope, snap evnectere.ReviewSnapshot, floorSeq uint64) error {
	trimmed := strings.TrimSpace(string(snap.HighWaterCursor))
	if trimmed == "" {
		return &reviewBoundaryError{
			Scope:       scope,
			MaxSeq:      floorSeq,
			ObservedSeq: snap.HighWaterSeq,
			Cursor:      snap.HighWaterCursor,
			Reason:      "resync snapshot missing high_water_cursor",
		}
	}
	curSeq, err := evnectere.ParseReviewCursorSeq(snap.HighWaterCursor)
	if err != nil {
		return &reviewBoundaryError{
			Scope:       scope,
			MaxSeq:      floorSeq,
			ObservedSeq: snap.HighWaterSeq,
			Cursor:      snap.HighWaterCursor,
			Reason:      fmt.Sprintf("unparseable resync snapshot high_water_cursor: %v", err),
		}
	}
	if curSeq != snap.HighWaterSeq {
		return &reviewBoundaryError{
			Scope:       scope,
			MaxSeq:      floorSeq,
			ObservedSeq: max(snap.HighWaterSeq, curSeq),
			Cursor:      snap.HighWaterCursor,
			Reason:      fmt.Sprintf("resync snapshot high_water_cursor seq %d mismatches high_water_seq %d", curSeq, snap.HighWaterSeq),
		}
	}
	if snap.HighWaterSeq < floorSeq {
		return &reviewBoundaryError{
			Scope:       scope,
			MaxSeq:      floorSeq,
			ObservedSeq: snap.HighWaterSeq,
			Cursor:      snap.HighWaterCursor,
			Reason:      fmt.Sprintf("resync snapshot high-water seq %d regressed below floor %d", snap.HighWaterSeq, floorSeq),
		}
	}
	if snap.HighWaterSeq == 0 && (len(snap.Slots) > 0 || len(snap.Jobs) > 0) {
		return &reviewBoundaryError{
			Scope:       scope,
			MaxSeq:      floorSeq,
			ObservedSeq: snap.HighWaterSeq,
			Cursor:      snap.HighWaterCursor,
			Reason:      "resync snapshot contains slots or jobs at sequence 0",
		}
	}
	if err := evnectere.ValidateSnapshotRedacted(snap); err != nil {
		return fmt.Errorf("validate resync snapshot redaction: %w", err)
	}
	return nil
}

func (b *eventumReviewWakeBridge) ackSupersededWakesForResyncLocked(
	ctx context.Context,
	sid, scopeKey string,
	scope trigger.ConsumerScope,
	snapHighWaterSeq uint64,
	writerID, ownerID string,
	epoch uint64,
	rep reviewwatch.ReconcileReport,
) (uint64, error) {
	reportJSONBytes, err := json.Marshal(rep)
	if err != nil {
		return 0, err
	}
	reportJSON := string(reportJSONBytes)
	var lastAcked uint64
	for iter := 0; iter < 8; iter++ {
		if err := b.verifyOwner(ctx, sid, epoch); err != nil {
			return lastAcked, err
		}
		ws, found, err := b.wakePort.LookupScopedWake(ctx, scope)
		if err != nil {
			return lastAcked, err
		}
		if !found || ws.HighestFactSeq <= ws.AckedThroughSeq {
			if prog, ok, pErr := b.hostStore.GetConsumerProgress(ctx, sid); pErr != nil {
				return lastAcked, pErr
			} else if ok && prog.PendingAckThroughSeq > 0 && prog.PendingAckThroughSeq <= ws.AckedThroughSeq {
				if prog.PendingAckWriterID == writerID && prog.PendingAckReceiptRef != "" {
					if cErr := b.hostStore.ClearPendingScopedAck(
						ctx, sid, prog.PendingAckGeneration, prog.PendingAckThroughSeq, prog.PendingAckSourceSeq,
						prog.PendingAckReceiptRef, writerID, prog.PendingAckReportJSON,
					); cErr != nil {
						return lastAcked, cErr
					}
				} else if prog.PendingAckWriterID != "" && prog.PendingAckWriterID != writerID {
					if dErr := b.hostStore.DiscardStalePendingScopedAck(ctx, sid, prog.PendingAckWriterID, ownerID, epoch); dErr != nil {
						return lastAcked, dErr
					}
				}
			}
			return max(lastAcked, ws.AckedThroughSeq), nil
		}
		wakeGen := ws.ActiveGeneration
		wakeThroughHint := ws.ActiveThroughSeq
		if !ws.WakeActive && ws.HighestFactSeq > ws.DeliveredThroughSeq && ws.AckedThroughSeq >= ws.DeliveredThroughSeq {
			recpt, err := b.emitWake(ctx, scope)
			if err != nil {
				return lastAcked, err
			}
			if recpt.WakeGeneration > 0 {
				wakeGen = recpt.WakeGeneration
			}
			if recpt.ThroughSeq > 0 {
				wakeThroughHint = recpt.ThroughSeq
			}
			ws, _, err = b.wakePort.LookupScopedWake(ctx, scope)
			if err != nil {
				return lastAcked, err
			}
			if ws.ActiveGeneration > 0 {
				wakeGen = ws.ActiveGeneration
			}
			if ws.ActiveThroughSeq > 0 {
				wakeThroughHint = ws.ActiveThroughSeq
			}
		}
		if ws.WakeActive {
			if err := b.verifyOwner(ctx, sid, epoch); err != nil {
				return lastAcked, err
			}
			b.metrics.WakeDrainCalls.Add(1)
			if _, err := b.wakePort.Drain(ctx); err != nil {
				return lastAcked, fmt.Errorf("drain Eventum WakePort during resync: %w", err)
			}
			ws, _, err = b.wakePort.LookupScopedWake(ctx, scope)
			if err != nil {
				return lastAcked, err
			}
			if ws.ActiveGeneration > 0 {
				wakeGen = ws.ActiveGeneration
			}
		}
		sinceSeq := ws.AckedThroughSeq
		throughSeq := ws.ActiveThroughSeq
		if throughSeq == 0 {
			throughSeq = wakeThroughHint
		}
		if ws.DeliveredThroughSeq > sinceSeq && (throughSeq == 0 || ws.DeliveredThroughSeq < throughSeq) {
			throughSeq = ws.DeliveredThroughSeq
		}
		if throughSeq <= sinceSeq && ws.DeliveredThroughSeq > sinceSeq {
			throughSeq = ws.DeliveredThroughSeq
		}
		if throughSeq <= sinceSeq || wakeGen == 0 {
			return lastAcked, nil
		}
		// Scan strictly in bounded pages to verify every acknowledged journal record
		// belongs to source_seq <= snapHighWaterSeq and is not corrupt/blocked.
		pageAfter := sinceSeq
		ackThrough := sinceSeq
		stoppedEarly := false
		for pageAfter < throughSeq {
			b.metrics.WakeReadCalls.Add(1)
			pageRes, rErr := b.wakePort.ReadChanges(ctx, trigger.ScopedReadRequest{
				Scope:             scope,
				Topic:             trigger.TopicReviewChanged,
				AfterSeq:          pageAfter,
				ThroughSeq:        throughSeq,
				MaxRows:           b.limits.MaxRows,
				MaxScannedRecords: b.limits.MaxScannedRecords,
				MaxBytes:          b.limits.MaxBytes,
			})
			if rErr != nil {
				if _, isBlocked := trigger.BlockedLocationOf(rErr); isBlocked {
					b.metrics.BlockedRecords.Add(1)
				}
				return lastAcked, rErr
			}
			b.metrics.WakeRecordsRead.Add(int64(len(pageRes.Records)))
			b.metrics.WakeScannedRecords.Add(int64(pageRes.ScannedRecords))
			b.metrics.WakeBytesRead.Add(int64(pageRes.BytesRead))
			for _, rec := range pageRes.Records {
				if rec.Fact.SourceSeq != nil && *rec.Fact.SourceSeq > 0 && uint64(*rec.Fact.SourceSeq) > snapHighWaterSeq {
					stoppedEarly = true
					break
				}
				if rec.Record.Seq > ackThrough {
					ackThrough = rec.Record.Seq
				}
			}
			if stoppedEarly {
				break
			}
			nextScan := pageRes.ScanCursor
			if nextScan == 0 || nextScan <= pageAfter {
				nextScan = throughSeq
			}
			ackThrough = nextScan
			if !pageRes.HasMore || nextScan >= throughSeq {
				break
			}
			pageAfter = nextScan
		}
		if ackThrough <= sinceSeq {
			return lastAcked, nil
		}
		wakeGen, err = b.fenceWakeGenerationLocked(ctx, sid, scope, wakeGen, sinceSeq, ackThrough, writerID, epoch)
		if err != nil {
			return lastAcked, err
		}
		tag := shortHexDigest(fmt.Sprintf("resync|%s|%d|%d|%d|%x", sid, wakeGen, ackThrough, snapHighWaterSeq, sha256.Sum256(reportJSONBytes)), 16)
		receiptRef := trigger.FormatScopedAckReceipt(ws.ScopeKey, wakeGen, ackThrough, tag)
		if prog, ok, pErr := b.hostStore.GetConsumerProgress(ctx, sid); pErr != nil {
			return lastAcked, pErr
		} else if ok && prog.PendingAckThroughSeq > 0 && prog.PendingAckReceiptRef != "" {
			if prog.PendingAckWriterID == writerID && prog.PendingAckThroughSeq == ackThrough {
				receiptRef = prog.PendingAckReceiptRef
			} else if prog.PendingAckWriterID != "" && prog.PendingAckWriterID != writerID {
				if dErr := b.hostStore.DiscardStalePendingScopedAck(ctx, sid, prog.PendingAckWriterID, ownerID, epoch); dErr != nil {
					return lastAcked, dErr
				}
			}
		}
		if err := b.hostStore.SavePendingScopedAck(
			ctx, sid, scopeKey, wakeGen, ackThrough, snapHighWaterSeq, receiptRef, writerID, reportJSON, ownerID, epoch,
		); err != nil {
			return lastAcked, err
		}
		if err := b.triggerCrash(ctx, reviewCrashAfterConsumerCommitNoAck, receiptRef); err != nil {
			return lastAcked, err
		}
		ackRes, ackGen, err := b.ackScopedWithRefreshLocked(
			ctx, sid, scopeKey, scope, wakeGen, ackThrough, snapHighWaterSeq,
			receiptRef, writerID, reportJSON, ownerID, epoch, "resync AcknowledgeScoped",
		)
		if err != nil {
			return lastAcked, err
		}
		if ackRes.Duplicate {
			b.metrics.AckDuplicates.Add(1)
		}
		if err := b.hostStore.ClearPendingScopedAck(
			ctx, sid, ackGen, ackThrough, snapHighWaterSeq, receiptRef, writerID, reportJSON,
		); err != nil {
			return lastAcked, err
		}
		lastAcked = ackThrough
		if stoppedEarly {
			return lastAcked, nil
		}
	}
	return lastAcked, nil
}
