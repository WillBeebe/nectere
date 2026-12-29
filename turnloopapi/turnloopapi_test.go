package turnloopapi_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	evcontract "github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/nectere/v2/turnloopapi"
	_ "modernc.org/sqlite"
)

func TestOutboxStoreRealRoundTripAndCompositePK(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "turnloop.db")
	store, err := turnloopapi.OpenOutboxStore(t.Context(), dbPath)
	if err != nil {
		t.Fatalf("OpenOutboxStore(%q) failed: %v", dbPath, err)
	}

	now := time.Date(2026, 12, 23, 15, 25, 0, 0, time.UTC)
	if err := store.CommitTurnObservation(t.Context(), turnloopapi.TurnObservation{
		Source:             "driver",
		EventID:            "evt-1",
		SwarmID:            "swm-real-1",
		Runtime:            "leaseworker",
		SessionIncarnation: "inc-1",
		MemberName:         "w1",
		MemberRole:         "worker",
		LogicalTurnID:      "turn-1",
		Phase:              "post_turn",
		MonotonicSeq:       1,
		ObservedAt:         now,
		RecordedAt:         now,
	}); err != nil {
		t.Fatalf("CommitTurnObservation() failed: %v", err)
	}

	// Commit two distinct decisions sharing the same ActionID to verify exact
	// composite primary key (decision_id, action_id) lookup isolation.
	for _, decID := range []string{"dec-1", "dec-2"} {
		rec, created, err := store.CommitVerificationAction(t.Context(), turnloopapi.VerificationActionSpec{
			DecisionID:     decID,
			ActionID:       "shared-action-id",
			SwarmID:        "swm-real-1",
			TaskName:       "task-" + decID,
			ReviewID:       "slot-" + decID,
			PlanHead:       "head-" + decID,
			TriggerEventID: "trig-" + decID,
			SubjectDigest:  "sha256:sub-" + decID,
			Now:            now,
		})
		if err != nil {
			t.Fatalf("CommitVerificationAction(%q) failed: %v", decID, err)
		}
		if !created || rec.Status != turnloopapi.DecisionCommitted {
			t.Fatalf("CommitVerificationAction(%q) = (%+v, %v), want created=true status=%q", decID, rec, created, turnloopapi.DecisionCommitted)
		}
	}

	if attempts, err := store.MarkActionDispatched(t.Context(), "dec-1", "shared-action-id", now); err != nil || attempts != 1 {
		t.Fatalf("MarkActionDispatched(dec-1) = (%d, %v), want (1, nil)", attempts, err)
	}
	if err := store.RecordActionOutcome(t.Context(), turnloopapi.ActionOutcome{
		DecisionID: "dec-1",
		ActionID:   "shared-action-id",
		Status:     turnloopapi.ApplyApplied,
		ReceiptRef: "rcpt-dec-1",
		RecordedAt: now.Add(time.Second),
	}); err != nil {
		t.Fatalf("RecordActionOutcome(dec-1) failed: %v", err)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("store.Close() failed: %v", err)
	}

	// Reopen from disk and confirm dec-1 is applied/settled while dec-2 stays pending.
	reopened, err := turnloopapi.OpenOutboxStore(t.Context(), dbPath)
	if err != nil {
		t.Fatalf("reopen OpenOutboxStore(%q) failed: %v", dbPath, err)
	}
	defer func() { _ = reopened.Close() }()

	act1, found1, err := reopened.LookupAction(t.Context(), "dec-1", "shared-action-id")
	if err != nil || !found1 || act1.Status != turnloopapi.OutboxApplied || act1.ReceiptRef != "rcpt-dec-1" {
		t.Fatalf("LookupAction(dec-1, shared-action-id) = (%+v, %v, %v), want applied/rcpt-dec-1", act1, found1, err)
	}
	act2, found2, err := reopened.LookupAction(t.Context(), "dec-2", "shared-action-id")
	if err != nil || !found2 || act2.Status != turnloopapi.OutboxPending {
		t.Fatalf("LookupAction(dec-2, shared-action-id) = (%+v, %v, %v), want pending", act2, found2, err)
	}
	decisions, err := reopened.LoadDecisions(t.Context(), "swm-real-1")
	if err != nil || len(decisions) != 2 || decisions[0].Status != turnloopapi.DecisionSettled || decisions[1].Status != turnloopapi.DecisionCommitted {
		t.Fatalf("LoadDecisions() = (%+v, %v), want [settled, committed]", decisions, err)
	}
	obs, err := reopened.LoadTurnObservations(t.Context(), "swm-real-1")
	if err != nil || len(obs) != 1 || obs[0].EventID != "evt-1" {
		t.Fatalf("LoadTurnObservations() = (%+v, %v), want 1 observation evt-1", obs, err)
	}
	if got := turnloopapi.ClassifyRecovery(effect.ProvenAbsent, effect.Replay{GateCurrent: true}); got != effect.RetrySame {
		t.Fatalf("ClassifyRecovery(ProvenAbsent, GateCurrent) = %q, want %q", got, effect.RetrySame)
	}

	type outboxReceiverSnapshot struct {
		obsCount      int
		decCount      int
		actionCount   int
		totalAttempts int
		terminalCount int
	}
	snapshotOutbox := func(t *testing.T, s *turnloopapi.OutboxStore, swarmID string) outboxReceiverSnapshot {
		t.Helper()
		obs, err := s.LoadTurnObservations(t.Context(), swarmID)
		if err != nil {
			t.Fatalf("LoadTurnObservations(%q): %v", swarmID, err)
		}
		decs, err := s.LoadDecisions(t.Context(), swarmID)
		if err != nil {
			t.Fatalf("LoadDecisions(%q): %v", swarmID, err)
		}
		acts, err := s.LoadOutboxActions(t.Context(), swarmID)
		if err != nil {
			t.Fatalf("LoadOutboxActions(%q): %v", swarmID, err)
		}
		var snap outboxReceiverSnapshot
		snap.obsCount = len(obs)
		snap.decCount = len(decs)
		snap.actionCount = len(acts)
		for _, a := range acts {
			snap.totalAttempts += a.Attempts
			if a.Status.IsTerminal() {
				snap.terminalCount++
			}
		}
		return snap
	}

	t.Run("pre_visibility_zero_mutations", func(t *testing.T) {
		swarmID := "swm-outbox-previs"
		preCalls := 0
		mutations := 0
		before := snapshotOutbox(t, reopened, swarmID)

		preCtx, cancel := context.WithCancel(t.Context())
		cancel()

		preCalls++
		if err := reopened.CommitTurnObservation(preCtx, turnloopapi.TurnObservation{
			EventID: "evt-pre-cancel", SwarmID: swarmID, SessionIncarnation: "inc-pre", MemberName: "w1", ObservedAt: now, RecordedAt: now,
		}); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled CommitTurnObservation err = %v, want context.Canceled", err)
		}

		preCalls++
		if _, _, err := reopened.CommitVerificationAction(preCtx, turnloopapi.VerificationActionSpec{
			DecisionID: "dec-pre-cancel", ActionID: "act-pre-cancel", SwarmID: swarmID, Now: now,
		}); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled CommitVerificationAction err = %v, want context.Canceled", err)
		}

		after := snapshotOutbox(t, reopened, swarmID)
		if after != before {
			mutations++
		}
		if preCalls != 2 || mutations != 0 {
			t.Fatalf("pre-visibility invariant violated: calls=%d mutations=%d before=%+v after=%+v", preCalls, mutations, before, after)
		}
		if got := turnloopapi.ClassifyRecovery(effect.ProvenAbsent, effect.Replay{GateCurrent: true}); got != effect.RetrySame {
			t.Fatalf("ClassifyRecovery(ProvenAbsent) = %q, want %q", got, effect.RetrySame)
		}
	})

	t.Run("post_visibility_idempotent_calls_vs_mutations", func(t *testing.T) {
		swarmID := "swm-outbox-postvis"
		calls := 0
		mutations := 0
		snapPrev := snapshotOutbox(t, reopened, swarmID)
		measureDelta := func() {
			cur := snapshotOutbox(t, reopened, swarmID)
			if cur != snapPrev {
				mutations++
				snapPrev = cur
			}
		}

		// Observation committed once, repeated idempotently -> 2 calls, 1 mutation.
		for i := 0; i < 2; i++ {
			calls++
			if err := reopened.CommitTurnObservation(t.Context(), turnloopapi.TurnObservation{
				EventID: "evt-post-vis", SwarmID: swarmID, SessionIncarnation: "inc-post", MemberName: "w1", ObservedAt: now, RecordedAt: now,
			}); err != nil {
				t.Fatalf("CommitTurnObservation[%d]: %v", i, err)
			}
			measureDelta()
		}

		// Decision committed once, repeated idempotently -> created=false on 2nd call, 0 new mutations.
		spec := turnloopapi.VerificationActionSpec{
			DecisionID: "dec-post-vis", ActionID: "act-post-vis", SwarmID: swarmID, Now: now,
		}
		calls++
		_, created1, err := reopened.CommitVerificationAction(t.Context(), spec)
		if err != nil || !created1 {
			t.Fatalf("CommitVerificationAction(1) = (%v, %v), want created=true", created1, err)
		}
		measureDelta()

		calls++
		_, created2, err := reopened.CommitVerificationAction(t.Context(), spec)
		if err != nil || created2 {
			t.Fatalf("CommitVerificationAction(2) = (%v, %v), want created=false", created2, err)
		}
		measureDelta()

		calls++
		if attempts, err := reopened.MarkActionDispatched(t.Context(), "dec-post-vis", "act-post-vis", now.Add(time.Second)); err != nil || attempts != 1 {
			t.Fatalf("MarkActionDispatched = (%d, %v), want (1, nil)", attempts, err)
		}
		measureDelta()

		// Record outcome twice -> settles once, repeat leaves DB untouched.
		for i := 0; i < 2; i++ {
			calls++
			if err := reopened.RecordActionOutcome(t.Context(), turnloopapi.ActionOutcome{
				DecisionID: "dec-post-vis", ActionID: "act-post-vis", Status: turnloopapi.ApplyApplied, ReceiptRef: "rcpt-post-1", RecordedAt: now.Add(2 * time.Second),
			}); err != nil {
				t.Fatalf("RecordActionOutcome[%d]: %v", i, err)
			}
			measureDelta()
		}

		if calls != 7 || mutations != 4 {
			t.Fatalf("calls vs receiver mutations mismatch: calls=%d mutations=%d", calls, mutations)
		}
	})

	t.Run("lost_response_recovery_and_composite_pk_isolation", func(t *testing.T) {
		lostPath := filepath.Join(t.TempDir(), "lost_response.db")
		s1, err := turnloopapi.OpenOutboxStore(t.Context(), lostPath)
		if err != nil {
			t.Fatalf("OpenOutboxStore(lost): %v", err)
		}
		swarmID := "swm-outbox-lost"
		storeCalls := 0
		receiverMutations := 0
		prev := snapshotOutbox(t, s1, swarmID)
		stepMut := func(s *turnloopapi.OutboxStore) {
			cur := snapshotOutbox(t, s, swarmID)
			if cur != prev {
				receiverMutations++
				prev = cur
			}
		}

		for _, decID := range []string{"dec-lost-1", "dec-lost-2"} {
			storeCalls++
			if _, created, err := s1.CommitVerificationAction(t.Context(), turnloopapi.VerificationActionSpec{
				DecisionID: decID, ActionID: "shared-lost-act", SwarmID: swarmID, Now: now,
			}); err != nil || !created {
				t.Fatalf("CommitVerificationAction(%s): created=%v err=%v", decID, created, err)
			}
			stepMut(s1)
		}
		storeCalls++
		if attempts, err := s1.MarkActionDispatched(t.Context(), "dec-lost-1", "shared-lost-act", now.Add(time.Second)); err != nil || attempts != 1 {
			t.Fatalf("MarkActionDispatched(dec-lost-1) = (%d, %v), want (1, nil)", attempts, err)
		}
		stepMut(s1)
		// Simulate caller losing response / restarting before seeing dispatch confirmation.
		if err := s1.Close(); err != nil {
			t.Fatalf("Close(lost): %v", err)
		}

		s2, err := turnloopapi.OpenOutboxStore(t.Context(), lostPath)
		if err != nil {
			t.Fatalf("Reopen(lost): %v", err)
		}
		defer func() { _ = s2.Close() }()

		row1, ok1, err := s2.LookupAction(t.Context(), "dec-lost-1", "shared-lost-act")
		if err != nil || !ok1 || row1.Status != turnloopapi.OutboxDispatched || row1.Attempts != 1 {
			t.Fatalf("LookupAction(dec-lost-1) = (%+v, %v, %v), want dispatched attempts=1", row1, ok1, err)
		}
		row2, ok2, err := s2.LookupAction(t.Context(), "dec-lost-2", "shared-lost-act")
		if err != nil || !ok2 || row2.Status != turnloopapi.OutboxPending || row2.Attempts != 0 {
			t.Fatalf("LookupAction(dec-lost-2) = (%+v, %v, %v), want pending attempts=0", row2, ok2, err)
		}
		if d := turnloopapi.ClassifyRecovery(effect.Pending, effect.Replay{GateCurrent: true}); d != effect.Observe {
			t.Fatalf("ClassifyRecovery(Pending) = %q, want %q", d, effect.Observe)
		}
		if d := turnloopapi.ClassifyRecovery(effect.Uncertain, effect.Replay{GateCurrent: true, DurableDeduplication: true}); d != effect.RetrySame {
			t.Fatalf("ClassifyRecovery(Uncertain+Dedupe) = %q, want %q", d, effect.RetrySame)
		}
		if d := turnloopapi.ClassifyRecovery(effect.Uncertain, effect.Replay{GateCurrent: true, DurableDeduplication: false}); d != effect.Hold {
			t.Fatalf("ClassifyRecovery(Uncertain+NoDedupe) = %q, want %q", d, effect.Hold)
		}

		// Lost outcome write settles once even if retried twice.
		for i := 0; i < 2; i++ {
			storeCalls++
			if err := s2.RecordActionOutcome(t.Context(), turnloopapi.ActionOutcome{
				DecisionID: "dec-lost-1", ActionID: "shared-lost-act", Status: turnloopapi.ApplyApplied, ReceiptRef: "rcpt-lost-ok", RecordedAt: now.Add(2 * time.Second),
			}); err != nil {
				t.Fatalf("RecordActionOutcome[%d]: %v", i, err)
			}
			stepMut(s2)
		}
		if d := turnloopapi.ClassifyRecovery(effect.Applied, effect.Replay{GateCurrent: true}); d != effect.RecordApplied {
			t.Fatalf("ClassifyRecovery(Applied) = %q, want %q", d, effect.RecordApplied)
		}
		if storeCalls != 5 || receiverMutations != 4 {
			t.Fatalf("lost-response calls vs mutations mismatch: calls=%d mutations=%d", storeCalls, receiverMutations)
		}
	})
}

func TestReviewHostRealHTTPWatchAndRepairPort(t *testing.T) {
	host, err := turnloopapi.OpenReviewHost(t.TempDir())
	if err != nil {
		t.Fatalf("OpenReviewHost() failed: %v", err)
	}
	defer func() { _ = host.Close() }()

	sw, err := host.InitLocalSwarm(t.Context(), "TurnLoopAPI HTTP Test", "Verify real Nectere ReviewPort facade")
	if err != nil {
		t.Fatalf("InitLocalSwarm() failed: %v", err)
	}
	slot, err := host.CreateRepairableSlot(t.Context(), sw.SwarmID, "task-rp-1", "deliverable-1", "worker_exited")
	if err != nil {
		t.Fatalf("CreateRepairableSlot() failed: %v", err)
	}

	const bearer = "real-nectere-token"
	const principal = "ada-adapter"
	handler, closeSrv, err := host.NewHTTPHandler(bearer, map[string][]string{
		principal: {sw.SwarmID},
	})
	if err != nil {
		t.Fatalf("NewHTTPHandler() failed: %v", err)
	}
	defer closeSrv()

	ts := httptest.NewServer(handler)
	defer ts.Close()

	// Unauthenticated request fails closed with 401.
	resp, err := http.Get(ts.URL + "/api/review-port/capabilities")
	if err != nil {
		t.Fatalf("GET capabilities without auth failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d, want 401", resp.StatusCode)
	}

	// Authenticated client repairs the real confirmed-lost witness slot.
	client, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
		BaseURL:         ts.URL,
		BearerToken:     bearer,
		CallerPrincipal: principal,
		HTTPClient:      ts.Client(),
	})
	if err != nil {
		t.Fatalf("NewHTTPReviewClient() failed: %v", err)
	}
	req, err := evnectere.NewRepairPendingSlotRequest(
		"eff-turnloopapi-1",
		slot.Subject,
		slot.Slot,
		slot.Epoch,
		slot.CurrentAssignment.AssignmentID,
		"worker_exited",
	)
	if err != nil {
		t.Fatalf("NewRepairPendingSlotRequest() failed: %v", err)
	}
	req.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
	res, err := client.RepairPendingSlot(t.Context(), req)
	if err != nil {
		t.Fatalf("RepairPendingSlot() failed: %v", err)
	}
	if res.Outcome != evnectere.RepairApplied || res.ReviewerID != sw.ReplacementWitness || res.Epoch != 2 {
		t.Fatalf("RepairPendingSlot() = %+v, want applied reviewer=%q epoch=2", res, sw.ReplacementWitness)
	}

	canon, err := req.CanonicalDigest()
	if err != nil {
		t.Fatalf("CanonicalDigest() failed: %v", err)
	}
	lookup, err := client.LookupRepair(t.Context(), evnectere.ReviewScope{SwarmID: sw.SwarmID}, "eff-turnloopapi-1", canon)
	if err != nil || !lookup.Found || lookup.Result == nil || lookup.Result.Outcome != evnectere.RepairApplied {
		t.Fatalf("LookupRepair() = (%+v, %v), want found+applied", lookup, err)
	}
	if _, err := client.LookupRepair(t.Context(), evnectere.ReviewScope{SwarmID: sw.SwarmID}, "eff-turnloopapi-1", "deadbeef"); evcontract.ErrorKindOf(err) != evcontract.ErrKindConflict {
		t.Fatalf("LookupRepair(mismatch) err = %v (kind=%s), want ErrKindConflict", err, evcontract.ErrorKindOf(err))
	}

	// Instrument HTTP transport calls vs actual receiver slot mutations separately.
	type slotState struct {
		epoch    uint64
		reviewer string
	}

	type testRT struct {
		base         http.RoundTripper
		httpCalls    *atomic.Int64
		dropNextResp *atomic.Bool
	}
	rtFunc := func(rt *testRT, req *http.Request) (*http.Response, error) {
		rt.httpCalls.Add(1)
		resp, err := rt.base.RoundTrip(req)
		if err != nil {
			return nil, err
		}
		if rt.dropNextResp.CompareAndSwap(true, false) {
			if resp.Body != nil {
				_ = resp.Body.Close()
			}
			return nil, io.ErrUnexpectedEOF
		}
		return resp, nil
	}

	newTrackedClient := func(t *testing.T, baseURL, caller, tok string, baseClient *http.Client) (evnectere.ReviewPort, *atomic.Int64, *atomic.Bool) {
		t.Helper()
		calls := &atomic.Int64{}
		drop := &atomic.Bool{}
		baseRT := baseClient.Transport
		if baseRT == nil {
			baseRT = http.DefaultTransport
		}
		rt := &testRT{base: baseRT, httpCalls: calls, dropNextResp: drop}
		httpCli := &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				return rtFunc(rt, r)
			}),
		}
		c, err := evnectere.NewHTTPReviewClient(evnectere.HTTPReviewConfig{
			BaseURL:         baseURL,
			BearerToken:     tok,
			CallerPrincipal: caller,
			HTTPClient:      httpCli,
		})
		if err != nil {
			t.Fatalf("NewHTTPReviewClient(%q): %v", caller, err)
		}
		return c, calls, drop
	}

	openSubHost := func(t *testing.T, title string) (*turnloopapi.ReviewHost, turnloopapi.LocalSwarm, *httptest.Server) {
		t.Helper()
		h, err := turnloopapi.OpenReviewHost(t.TempDir())
		if err != nil {
			t.Fatalf("OpenReviewHost(%s): %v", title, err)
		}
		t.Cleanup(func() { _ = h.Close() })
		locSw, err := h.InitLocalSwarm(t.Context(), title, "Verify Watch & Repair Port visibility boundary")
		if err != nil {
			t.Fatalf("InitLocalSwarm(%s): %v", title, err)
		}
		hdr, closeFn, err := h.NewHTTPHandler(bearer, map[string][]string{principal: {locSw.SwarmID}})
		if err != nil {
			t.Fatalf("NewHTTPHandler(%s): %v", title, err)
		}
		t.Cleanup(closeFn)
		srv := httptest.NewServer(hdr)
		t.Cleanup(srv.Close)
		return h, locSw, srv
	}

	readSubSlotState := func(t *testing.T, h *turnloopapi.ReviewHost, swarmID, taskName string, slotRef evnectere.ReviewSlotRef) slotState {
		t.Helper()
		snap, err := h.ReviewPort().SnapshotReviews(t.Context(), evnectere.ReviewScope{
			SwarmID: swarmID, CallerPrincipal: principal,
		})
		if err != nil {
			t.Fatalf("SnapshotReviews(%q): %v", taskName, err)
		}
		for _, sl := range snap.Slots {
			if sl.Subject.TaskName == taskName && sl.Slot == slotRef && sl.CurrentAssignment != nil {
				return slotState{epoch: sl.Epoch, reviewer: sl.CurrentAssignment.Reviewer.MemberName}
			}
		}
		t.Fatalf("slot (%q, %+v) not found in swarm %q", taskName, slotRef, swarmID)
		return slotState{}
	}

	t.Run("pre_visibility_zero_mutations", func(t *testing.T) {
		h, subSw, subSrv := openSubHost(t, "SubHost PreVisibility")
		preSlot, err := h.CreateRepairableSlot(t.Context(), subSw.SwarmID, "task-rp-previs", "deliverable-pre", "worker_exited")
		if err != nil {
			t.Fatalf("CreateRepairableSlot(pre): %v", err)
		}
		before := readSubSlotState(t, h, subSw.SwarmID, "task-rp-previs", preSlot.Slot)
		mutations := 0

		// 1. Wrong caller principal -> 403 denied pre-mutation.
		unauthCli, unauthCalls, _ := newTrackedClient(t, subSrv.URL, "unlisted-caller", bearer, subSrv.Client())
		preReq, err := evnectere.NewRepairPendingSlotRequest(
			"eff-pre-unauth-1", preSlot.Subject, preSlot.Slot, preSlot.Epoch, preSlot.CurrentAssignment.AssignmentID, "worker_exited",
		)
		if err != nil {
			t.Fatalf("NewRepairPendingSlotRequest: %v", err)
		}
		preReq.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
		if _, err := unauthCli.RepairPendingSlot(t.Context(), preReq); evcontract.ErrorKindOf(err) != evcontract.ErrKindDenied {
			t.Fatalf("unallowlisted caller err = %v (kind=%s), want ErrKindDenied", err, evcontract.ErrorKindOf(err))
		}

		// 2. Stale/mismatched epoch (Epoch+99) rejected before mutating receiver.
		authCli, authCalls, _ := newTrackedClient(t, subSrv.URL, principal, bearer, subSrv.Client())
		staleReq, err := evnectere.NewRepairPendingSlotRequest(
			"eff-pre-stale-1", preSlot.Subject, preSlot.Slot, preSlot.Epoch+99, preSlot.CurrentAssignment.AssignmentID, "worker_exited",
		)
		if err != nil {
			t.Fatalf("NewRepairPendingSlotRequest(stale): %v", err)
		}
		staleReq.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
		if staleRes, err := authCli.RepairPendingSlot(t.Context(), staleReq); err == nil && staleRes.Outcome == evnectere.RepairApplied {
			t.Fatalf("stale epoch MUST NOT apply repair: %+v", staleRes)
		}

		after := readSubSlotState(t, h, subSw.SwarmID, "task-rp-previs", preSlot.Slot)
		if after != before {
			mutations++
		}
		totalCalls := unauthCalls.Load() + authCalls.Load()
		if totalCalls < 2 || mutations != 0 {
			t.Fatalf("pre-visibility invariant violated: http_calls=%d mutations=%d before=%+v after=%+v", totalCalls, mutations, before, after)
		}
	})

	t.Run("post_visibility_idempotent_calls_vs_mutations", func(t *testing.T) {
		h, subSw, subSrv := openSubHost(t, "SubHost PostVisibility")
		postSlot, err := h.CreateRepairableSlot(t.Context(), subSw.SwarmID, "task-rp-postvis", "deliverable-post", "worker_exited")
		if err != nil {
			t.Fatalf("CreateRepairableSlot(post): %v", err)
		}
		prev := readSubSlotState(t, h, subSw.SwarmID, "task-rp-postvis", postSlot.Slot)
		mutations := 0
		checkMut := func() {
			cur := readSubSlotState(t, h, subSw.SwarmID, "task-rp-postvis", postSlot.Slot)
			if cur != prev {
				mutations++
				prev = cur
			}
		}

		cli, calls, _ := newTrackedClient(t, subSrv.URL, principal, bearer, subSrv.Client())
		req, err := evnectere.NewRepairPendingSlotRequest(
			"eff-post-vis-1", postSlot.Subject, postSlot.Slot, postSlot.Epoch, postSlot.CurrentAssignment.AssignmentID, "worker_exited",
		)
		if err != nil {
			t.Fatalf("NewRepairPendingSlotRequest: %v", err)
		}
		req.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss

		res1, err := cli.RepairPendingSlot(t.Context(), req)
		if err != nil || res1.Outcome != evnectere.RepairApplied || res1.Epoch != 2 || res1.ReviewerID != subSw.ReplacementWitness {
			t.Fatalf("RepairPendingSlot(1) = (%+v, %v), want applied epoch=2", res1, err)
		}
		checkMut()

		// Replay identical request -> server watch-effect fence returns cached result without mutating slot again.
		res2, err := cli.RepairPendingSlot(t.Context(), req)
		if err != nil || res2.Outcome != evnectere.RepairApplied || res2.Epoch != 2 || res2.ReviewerID != subSw.ReplacementWitness {
			t.Fatalf("RepairPendingSlot(2 replay) = (%+v, %v), want applied epoch=2", res2, err)
		}
		checkMut()

		if calls.Load() != 2 || mutations != 1 {
			t.Fatalf("post-visibility calls vs mutations mismatch: http_calls=%d mutations=%d", calls.Load(), mutations)
		}
	})

	t.Run("lost_response_recovery_and_zero_double_mutation", func(t *testing.T) {
		h, subSw, subSrv := openSubHost(t, "SubHost LostResponse")
		lostSlot, err := h.CreateRepairableSlot(t.Context(), subSw.SwarmID, "task-rp-lost", "deliverable-lost", "worker_exited")
		if err != nil {
			t.Fatalf("CreateRepairableSlot(lost): %v", err)
		}
		prev := readSubSlotState(t, h, subSw.SwarmID, "task-rp-lost", lostSlot.Slot)
		mutations := 0
		checkMut := func() {
			cur := readSubSlotState(t, h, subSw.SwarmID, "task-rp-lost", lostSlot.Slot)
			if cur != prev {
				mutations++
				prev = cur
			}
		}

		cli, calls, dropNext := newTrackedClient(t, subSrv.URL, principal, bearer, subSrv.Client())
		req, err := evnectere.NewRepairPendingSlotRequest(
			"eff-lost-vis-1", lostSlot.Subject, lostSlot.Slot, lostSlot.Epoch, lostSlot.CurrentAssignment.AssignmentID, "worker_exited",
		)
		if err != nil {
			t.Fatalf("NewRepairPendingSlotRequest(lost): %v", err)
		}
		req.ReasonCode = evnectere.RepairReasonConfirmedTerminalLoss
		canon, err := req.CanonicalDigest()
		if err != nil {
			t.Fatalf("CanonicalDigest: %v", err)
		}

		// Drop HTTP response on the wire AFTER server handler commits the repair mutation.
		dropNext.Store(true)
		if _, err := cli.RepairPendingSlot(t.Context(), req); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("expected wire-lost io.ErrUnexpectedEOF, got %v", err)
		}
		checkMut()
		if mutations != 1 {
			t.Fatalf("expected server receiver mutation == 1 despite lost HTTP response, got %d", mutations)
		}

		// Caller reconciles via LookupRepair and retries safely without double-mutating.
		lookup, err := cli.LookupRepair(t.Context(), evnectere.ReviewScope{SwarmID: subSw.SwarmID}, "eff-lost-vis-1", canon)
		if err != nil || !lookup.Found || lookup.Result == nil || lookup.Result.Outcome != evnectere.RepairApplied || lookup.Result.Epoch != 2 {
			t.Fatalf("LookupRepair after lost response = (%+v, %v), want found+applied epoch=2", lookup, err)
		}
		checkMut()

		retryRes, err := cli.RepairPendingSlot(t.Context(), req)
		if err != nil || retryRes.Outcome != evnectere.RepairApplied || retryRes.Epoch != 2 || retryRes.ReviewerID != subSw.ReplacementWitness {
			t.Fatalf("retry RepairPendingSlot after lost response = (%+v, %v), want identical applied epoch=2", retryRes, err)
		}
		checkMut()

		if calls.Load() != 3 || mutations != 1 {
			t.Fatalf("lost-response calls vs mutations mismatch: http_calls=%d mutations=%d", calls.Load(), mutations)
		}
	})
}

func TestOutboxStoreUnknownForwardResolution(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 28, 16, 40, 0, 0, time.UTC)
	store, err := turnloopapi.OpenOutboxStore(ctx, filepath.Join(t.TempDir(), "turnloop.db"))
	if err != nil {
		t.Fatalf("OpenOutboxStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	cases := []struct {
		id     string
		next   turnloopapi.ApplyStatus
		want   turnloopapi.OutboxStatus
		reject turnloopapi.ApplyStatus
	}{
		{id: "applied", next: turnloopapi.ApplyApplied, want: turnloopapi.OutboxApplied, reject: turnloopapi.ApplyRejected},
		{id: "rejected", next: turnloopapi.ApplyRejected, want: turnloopapi.OutboxRejected, reject: turnloopapi.ApplyApplied},
		{id: "stale", next: turnloopapi.ApplyStale, want: turnloopapi.OutboxStale, reject: turnloopapi.ApplyApplied},
	}
	for _, tc := range cases {
		decID := "dec-api-unk-" + tc.id
		actID := "act-api-unk-" + tc.id
		if _, _, err := store.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
			DecisionID:     decID,
			ActionID:       actID,
			SwarmID:        "swm-api-unk",
			TaskName:       "task-" + tc.id,
			ReviewID:       "slot-" + tc.id,
			PlanHead:       "head-" + tc.id,
			TriggerEventID: "trig-" + tc.id,
			SubjectDigest:  "sha256:sub-" + tc.id,
			Now:            now,
		}); err != nil {
			t.Fatalf("CommitVerificationAction(%s): %v", tc.id, err)
		}
		if err := store.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
			DecisionID: decID, ActionID: actID, Status: turnloopapi.ApplyUnknown, RecordedAt: now.Add(time.Second),
		}); err != nil {
			t.Fatalf("RecordActionOutcome(unknown, %s): %v", tc.id, err)
		}
		if err := store.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
			DecisionID: decID, ActionID: actID, Status: turnloopapi.ApplyPending, RecordedAt: now.Add(2 * time.Second),
		}); err == nil || !strings.Contains(err.Error(), "already terminal") {
			t.Fatalf("unknown->pending(%s) err = %v, want already terminal", tc.id, err)
		}
		healed := turnloopapi.ActionOutcome{
			DecisionID: decID, ActionID: actID, Status: tc.next, ReceiptRef: "rcpt-healed-" + tc.id, RecordedAt: now.Add(3 * time.Second),
		}
		if err := store.RecordActionOutcome(ctx, healed); err != nil {
			t.Fatalf("unknown->%s: %v", tc.id, err)
		}
		if err := store.RecordActionOutcome(ctx, healed); err != nil {
			t.Fatalf("idempotent replay(%s): %v", tc.id, err)
		}
		got, found, err := store.LookupAction(ctx, decID, actID)
		if err != nil || !found || got.Status != tc.want || got.ReceiptRef != healed.ReceiptRef {
			t.Fatalf("LookupAction(%s) = (%+v, %v, %v), want %s/%s", tc.id, got, found, err, tc.want, healed.ReceiptRef)
		}
		if err := store.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
			DecisionID: decID, ActionID: actID, Status: tc.reject, ReceiptRef: "rcpt-bad", RecordedAt: now.Add(4 * time.Second),
		}); err == nil || !strings.Contains(err.Error(), "already terminal") {
			t.Fatalf("%s->%s err = %v, want already terminal", tc.id, tc.reject, err)
		}
	}
}

func TestOutboxStoreExportedConsumerContracts(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 28, 17, 0, 0, 0, time.UTC)

	// 1. OutboxStatus.IsTerminal contract relied on by consumer snapshot consistency & ownership fencing.
	termCases := map[turnloopapi.OutboxStatus]bool{
		turnloopapi.OutboxPending:    false,
		turnloopapi.OutboxDispatched: false,
		turnloopapi.OutboxApplied:    true,
		turnloopapi.OutboxRejected:   true,
		turnloopapi.OutboxStale:      true,
		turnloopapi.OutboxUnknown:    true,
	}
	for st, want := range termCases {
		if got := st.IsTerminal(); got != want {
			t.Errorf("OutboxStatus(%q).IsTerminal() = %v, want %v", st, got, want)
		}
	}

	dbPath := filepath.Join(t.TempDir(), "consumer-contracts.db")
	openStore := func() *turnloopapi.OutboxStore {
		t.Helper()
		s, err := turnloopapi.OpenOutboxStore(ctx, dbPath)
		if err != nil {
			t.Fatalf("OpenOutboxStore: %v", err)
		}
		return s
	}

	store := openStore()
	const swarmID = "swm-export-contract"

	// 2. Absent composite key returns (zero, false, nil); same actionID under distinct decisionIDs stays isolated.
	if got, found, err := store.LookupAction(ctx, "dec-missing", "act-missing"); err != nil || found {
		t.Fatalf("LookupAction(missing) = (%+v, %v, %v), want found=false err=nil", got, found, err)
	}
	for i, decID := range []string{"dec-iso-b", "dec-iso-a"} {
		spec := turnloopapi.VerificationActionSpec{
			DecisionID:     decID,
			ActionID:       "act-shared",
			SwarmID:        swarmID,
			TaskName:       "task-iso",
			ReviewID:       "slot-iso",
			PlanHead:       "head-iso",
			TriggerEventID: "trig-" + decID,
			SubjectDigest:  "sha256:sub-" + decID,
			Now:            now.Add(time.Duration(i) * time.Second),
		}
		if _, created, err := store.CommitVerificationAction(ctx, spec); err != nil || !created {
			t.Fatalf("CommitVerificationAction(%s) = (created=%v, err=%v), want true/nil", decID, created, err)
		}
		if _, created, err := store.CommitVerificationAction(ctx, spec); err != nil || created {
			t.Fatalf("duplicate CommitVerificationAction(%s) = (created=%v, err=%v), want false/nil", decID, created, err)
		}
	}
	if err := store.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
		DecisionID: "dec-iso-a", ActionID: "act-shared", Status: turnloopapi.ApplyApplied, ReceiptRef: "rcpt-a", RecordedAt: now.Add(5 * time.Second),
	}); err != nil {
		t.Fatalf("RecordActionOutcome(dec-iso-a): %v", err)
	}
	// Conflicting receipt on settled row and backward regression to unknown/pending must fail closed.
	for _, bad := range []turnloopapi.ActionOutcome{
		{DecisionID: "dec-iso-a", ActionID: "act-shared", Status: turnloopapi.ApplyApplied, ReceiptRef: "rcpt-other", RecordedAt: now.Add(6 * time.Second)},
		{DecisionID: "dec-iso-a", ActionID: "act-shared", Status: turnloopapi.ApplyUnknown, ReceiptRef: "rcpt-a", RecordedAt: now.Add(6 * time.Second)},
		{DecisionID: "dec-iso-a", ActionID: "act-shared", Status: turnloopapi.ApplyPending, ReceiptRef: "rcpt-a", RecordedAt: now.Add(6 * time.Second)},
	} {
		if err := store.RecordActionOutcome(ctx, bad); err == nil || !strings.Contains(err.Error(), "already terminal") {
			t.Fatalf("RecordActionOutcome(%+v) err = %v, want already terminal", bad, err)
		}
	}
	if other, found, err := store.LookupAction(ctx, "dec-iso-b", "act-shared"); err != nil || !found || other.Status != turnloopapi.OutboxPending {
		t.Fatalf("isolated dec-iso-b/act-shared = (%+v, %v, %v), want pending", other, found, err)
	}

	// 3. Durable Pending -> Dispatched -> Unknown -> (reopen) -> Applied|Rejected|Stale -> (reopen).
	targets := []struct {
		id   string
		next turnloopapi.ApplyStatus
		want turnloopapi.OutboxStatus
	}{
		{id: "applied", next: turnloopapi.ApplyApplied, want: turnloopapi.OutboxApplied},
		{id: "rejected", next: turnloopapi.ApplyRejected, want: turnloopapi.OutboxRejected},
		{id: "stale", next: turnloopapi.ApplyStale, want: turnloopapi.OutboxStale},
	}
	for i, tc := range targets {
		decID := "dec-reopen-" + tc.id
		actID := "act-reopen-" + tc.id
		if _, _, err := store.CommitVerificationAction(ctx, turnloopapi.VerificationActionSpec{
			DecisionID:     decID,
			ActionID:       actID,
			SwarmID:        swarmID,
			TaskName:       "task-" + tc.id,
			ReviewID:       "slot-" + tc.id,
			PlanHead:       "head-" + tc.id,
			TriggerEventID: "trig-reopen-" + tc.id,
			SubjectDigest:  "sha256:reopen-" + tc.id,
			Now:            now.Add(time.Duration(10+i) * time.Second),
		}); err != nil {
			t.Fatalf("CommitVerificationAction(%s): %v", decID, err)
		}
		att, err := store.MarkActionDispatched(ctx, decID, actID, now.Add(20*time.Second))
		if err != nil || att != 1 {
			t.Fatalf("MarkActionDispatched(%s) = (%d, %v), want (1, nil)", decID, att, err)
		}
		if err := store.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
			DecisionID: decID, ActionID: actID, Status: turnloopapi.ApplyUnknown, ReceiptRef: "rcpt-unk-" + tc.id, RecordedAt: now.Add(21 * time.Second),
		}); err != nil {
			t.Fatalf("RecordActionOutcome(unknown, %s): %v", decID, err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close after unknown: %v", err)
	}

	store = openStore()
	for _, tc := range targets {
		decID := "dec-reopen-" + tc.id
		actID := "act-reopen-" + tc.id
		got, found, err := store.LookupAction(ctx, decID, actID)
		if err != nil || !found || got.Status != turnloopapi.OutboxUnknown || got.Attempts != 1 {
			t.Fatalf("after reopen LookupAction(%s) = (%+v, %v, %v), want unknown/attempts=1", decID, got, found, err)
		}
		if err := store.RecordActionOutcome(ctx, turnloopapi.ActionOutcome{
			DecisionID: decID, ActionID: actID, Status: tc.next, ReceiptRef: "rcpt-final-" + tc.id, RecordedAt: now.Add(30 * time.Second),
		}); err != nil {
			t.Fatalf("heal after reopen(%s -> %s): %v", decID, tc.next, err)
		}
	}
	if err := store.CommitTurnObservation(ctx, turnloopapi.TurnObservation{
		Source: "driver", EventID: "evt-1", SwarmID: swarmID, Runtime: "leaseworker",
		SessionIncarnation: "inc-1", MemberName: "w1", MemberRole: "worker",
		LogicalTurnID: "t1", Phase: "post_turn", MonotonicSeq: 1, ObservedAt: now.Add(31 * time.Second),
	}); err != nil {
		t.Fatalf("CommitTurnObservation: %v", err)
	}
	acts1, err := store.LoadOutboxActions(ctx, swarmID)
	if err != nil {
		t.Fatalf("LoadOutboxActions #1: %v", err)
	}
	decs1, err := store.LoadDecisions(ctx, swarmID)
	if err != nil {
		t.Fatalf("LoadDecisions #1: %v", err)
	}
	obs1, err := store.LoadTurnObservations(ctx, swarmID)
	if err != nil {
		t.Fatalf("LoadTurnObservations #1: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close after heal: %v", err)
	}

	// 4. Reopen after heal: healed status/receipt/DecisionSettled and deterministic read order hold.
	store = openStore()
	defer func() { _ = store.Close() }()
	decByID := map[string]turnloopapi.DecisionRecord{}
	decs2, err := store.LoadDecisions(ctx, swarmID)
	if err != nil {
		t.Fatalf("LoadDecisions #2: %v", err)
	}
	for _, d := range decs2 {
		decByID[d.DecisionID] = d
	}
	for _, tc := range targets {
		decID := "dec-reopen-" + tc.id
		actID := "act-reopen-" + tc.id
		got, found, err := store.LookupAction(ctx, decID, actID)
		if err != nil || !found || got.Status != tc.want || got.ReceiptRef != "rcpt-final-"+tc.id || got.Attempts != 1 || got.Reason == "" {
			t.Fatalf("final LookupAction(%s) = (%+v, %v, %v), want %s/rcpt-final-%s/attempts=1", decID, got, found, err, tc.want, tc.id)
		}
		if decByID[decID].Status != turnloopapi.DecisionSettled {
			t.Fatalf("decision %s status = %q, want %q", decID, decByID[decID].Status, turnloopapi.DecisionSettled)
		}
	}
	acts2, err := store.LoadOutboxActions(ctx, swarmID)
	if err != nil {
		t.Fatalf("LoadOutboxActions #2: %v", err)
	}
	obs2, err := store.LoadTurnObservations(ctx, swarmID)
	if err != nil {
		t.Fatalf("LoadTurnObservations #2: %v", err)
	}
	if !reflect.DeepEqual(acts1, acts2) || !reflect.DeepEqual(decs1, decs2) || !reflect.DeepEqual(obs1, obs2) {
		t.Fatalf("non-deterministic read ordering across reopen:\nacts: %v vs %v\ndecs: %v vs %v\nobs: %v vs %v",
			acts1, acts2, decs1, decs2, obs1, obs2)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}
