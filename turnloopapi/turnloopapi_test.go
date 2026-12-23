package turnloopapi_test

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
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
}
