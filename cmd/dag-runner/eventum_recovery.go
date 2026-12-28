package main

import (
	"context"
	"fmt"

	ev "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/eventum/reviewwatch"
)

// A first snapshot contains current slots only. An earlier rejection may
// already have been reclaimed. On first use after restart, also account for
// an interrupted write between Eventum's processed marker and the obligation.
// The ordinary live cursor and repair decisions remain Eventum's responsibility.
func (r *eventumReviewReconciler) recoverSettledReviews(ctx context.Context, scope ev.ReviewScope) error {
	return recoverSettledReviewsInto(ctx, r.port, r.store, r.clock, scope)
}

func recoverSettledReviewsInto(
	ctx context.Context,
	port ev.ReviewPort,
	store *reviewwatch.SQLiteStore,
	clk contract.Clock,
	scope ev.ReviewScope,
) error {
	return recoverSettledReviewsFrom(ctx, port, store, clk, scope, 0)
}

func recoverSettledReviewsFrom(
	ctx context.Context,
	port ev.ReviewPort,
	store *reviewwatch.SQLiteStore,
	clk contract.Clock,
	scope ev.ReviewScope,
	afterFloor uint64,
) error {
	cursor, ok, err := store.LoadCursor(ctx, reviewwatch.ScopeKey(scope))
	if err != nil || !ok {
		return err
	}
	target, err := ev.ParseReviewCursorSeq(cursor)
	if err != nil || target == 0 || target <= afterFloor {
		return err
	}
	// The port retains at most 4096 events in pages of 128. Stop at the
	// completed pass's high water even if more reviews arrive during recovery.
	bySlot := map[string][]ev.ReviewEvent{}
	after := afterFloor
	for page := 0; page < 32 && after < target; page++ {
		batch, err := port.ObserveReviews(ctx, scope, ev.FormatReviewCursorSeq(after))
		if err != nil {
			return err
		}
		if !validReviewPage(scope, after, batch) {
			return fmt.Errorf("incomplete or unordered retained review page after cursor %d", after)
		}
		if pErr := probeZeroCursorRetention(ctx, port, scope, after, target, batch, nil, nil); pErr != nil {
			return fmt.Errorf("incomplete retained review history after cursor %d: %w", after, pErr)
		}
		for _, e := range batch.Events {
			if e.Seq > target {
				break
			}
			key := reviewwatch.SlotKey(e.Subject, e.Slot)
			bySlot[key] = append(bySlot[key], e)
		}
		after = batch.HighWaterSeq
	}
	if after < target {
		return fmt.Errorf("incomplete retained review history at cursor %d", after)
	}
	var complete []ev.ReviewEvent
	for _, events := range bySlot {
		if completeReview(events) {
			complete = append(complete, events...)
		}
	}
	if len(complete) == 0 {
		return nil
	}
	// Replay only complete terminal streams offline. No port, probes, wakes,
	// or repair hooks can act on an obsolete generation.
	mem := reviewwatch.NewMemoryStore(nil)
	defer mem.Close()
	offline, err := reviewwatch.NewReconciler(reviewwatch.Config{Clock: clk, Store: mem})
	if err != nil {
		return err
	}
	replayed, err := offline.ReplayEvents(ctx, scope, complete)
	if err != nil {
		return err
	}
	for _, row := range replayed.Obligations {
		if !row.Subject.Settled || len(row.Verdicts) != 1 ||
			(row.Verdicts[0].Approve && row.State != reviewwatch.StateNoOpTerminal) ||
			(!row.Verdicts[0].Approve && row.State != reviewwatch.StateSafetyHold && row.State != reviewwatch.StateSuperseded) {
			continue
		}
		old, found, err := store.GetObligation(ctx, row.SlotKey)
		if err != nil {
			return err
		}
		if found {
			// Fill omissions only. Never replace a conflicting or later review,
			// a safety hold, or an unresolved repair with replayed evidence.
			if old.Subject.SubjectDigest != row.Subject.SubjectDigest || old.Subject.Generation != row.Subject.Generation ||
				old.Subject.ArtifactDigest != row.Subject.ArtifactDigest || old.Epoch != row.Epoch || old.PendingEffectKey != "" ||
				old.Subject.TerminalOutcome != "" && old.Subject.TerminalOutcome != row.Subject.TerminalOutcome ||
				len(old.Incidents)+len(old.Revocations)+len(old.FencedStaleVerdicts) > 0 {
				continue
			}
			if row.Verdicts[0].Approve && (old.SafetyHoldReason != "" || old.State == reviewwatch.StateSafetyHold) {
				continue
			}
			if len(old.Verdicts) > 0 && (old.Subject.Settled || len(old.Verdicts) != 1 ||
				old.Verdicts[0].VerdictID != row.Verdicts[0].VerdictID || old.Verdicts[0].Approve != row.Verdicts[0].Approve) {
				continue
			}
			old.Subject.Settled, old.Subject.StageTerminal, old.Subject.TerminalOutcome = true, true, row.Subject.TerminalOutcome
			old.State, old.LastDecision, old.UpdatedAt = row.State, row.LastDecision, row.UpdatedAt
			if len(old.Verdicts) == 0 {
				old.Verdicts = row.Verdicts
				old.SafetyHoldReason, old.PriorRejectionReason, old.BlockedReason = row.SafetyHoldReason, row.PriorRejectionReason, row.BlockedReason
			}
			row = old
		}
		if err := store.UpsertObligation(ctx, row); err != nil {
			return err
		}
	}
	return nil
}

func validReviewPage(scope ev.ReviewScope, after uint64, page ev.ObserveReviewsResponse) bool {
	if page.GapDetected || page.CursorExpired || page.HighWaterSeq <= after || len(page.Events) > 128 ||
		page.HighWaterCursor != ev.FormatReviewCursorSeq(page.HighWaterSeq) {
		return false
	}
	for _, e := range page.Events {
		if e.Scope.SwarmID != scope.SwarmID || e.Subject.SwarmID != scope.SwarmID || e.Seq <= after ||
			e.Seq > page.HighWaterSeq || e.Cursor != ev.FormatReviewCursorSeq(e.Seq) {
			return false
		}
		after = e.Seq
	}
	return !page.Truncated || after == page.HighWaterSeq
}

// Only unambiguous retained histories qualify. Partial, repaired, revoked
// and late-disputed slots keep their normal live projections.
func completeReview(events []ev.ReviewEvent) bool {
	if len(events) != 3 {
		return false
	}
	open, review, last := events[0], events[1], events[2]
	if open.Kind != ev.EventSlotOpened || last.Kind != ev.EventStageSettled || !last.Subject.Settled || !last.Subject.StageTerminal ||
		open.Seq >= review.Seq || review.Seq >= last.Seq || last.Subject.SubjectDigest == "" || last.Subject.ArtifactDigest == "" ||
		last.Subject.Generation == 0 || last.Epoch == 0 || last.SourceID == "" || last.Slot.Validate() != nil {
		return false
	}
	for _, e := range events {
		if e.SourceID != last.SourceID || e.Subject.Validate() != nil || e.Subject.Generation != last.Subject.Generation ||
			e.Subject.SubjectDigest != last.Subject.SubjectDigest || e.Subject.ArtifactDigest != last.Subject.ArtifactDigest ||
			e.Slot != last.Slot || e.Epoch != last.Epoch {
			return false
		}
	}
	v := review.Verdict
	if v == nil || v.VerdictID == "" || v.SlotID != last.Slot.SlotID || v.Epoch != last.Epoch ||
		v.ArtifactDigest != last.Subject.ArtifactDigest || v.AssignmentID == "" || review.Assignment == nil ||
		review.Assignment.AssignmentID != v.AssignmentID || open.Verdict != nil || last.Verdict != nil {
		return false
	}
	return (v.Approve && review.Kind == ev.EventVerdictRecorded && v.Decision == ev.VerdictApprove) ||
		(!v.Approve && review.Kind == ev.EventDissentRecorded && v.Decision == ev.VerdictDissent)
}
