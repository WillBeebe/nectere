package lifecycle

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/adapter"
)

func TestEffectPayloadIDsAndReceiptDeterminism(t *testing.T) {
	t.Parallel()
	if !IsValidEffectNamespace(" RELEASE ") || !IsValidEffectNamespace("git_push") || IsValidEffectNamespace("ssh_exec") {
		t.Fatal("unexpected namespace validation result")
	}
	if err := ValidateEffectID("eff-valid-01"); err != nil {
		t.Fatalf("ValidateEffectID valid: %v", err)
	}
	for _, bad := range []string{"", " leading", "a/b", "a\\b", "nul\x00byte", strings.Repeat("x", 129)} {
		if err := ValidateEffectID(bad); !errors.Is(err, adapter.ErrItem) {
			t.Fatalf("ValidateEffectID(%q): expected adapter.ErrItem, got %v", bad, err)
		}
	}

	c1, h1, err := NormalizeEffectPayload(json.RawMessage(`{"b":2, "a":1}`))
	if err != nil {
		t.Fatalf("NormalizeEffectPayload(1): %v", err)
	}
	c2, h2, err := NormalizeEffectPayload(json.RawMessage(`{"a":1,"b":2}`))
	if err != nil {
		t.Fatalf("NormalizeEffectPayload(2): %v", err)
	}
	if string(c1) != string(c2) || h1 != h2 || !IsValidLowerHex64(h1) {
		t.Fatalf("expected canonical payload parity, got (%s,%s) vs (%s,%s)", c1, h1, c2, h2)
	}

	idA := DeriveExternalEffectID("CI", "ag-1", "idem-1", "run", "t1", h1)
	idB := DeriveExternalEffectID("ci", "ag-2", "idem-1", "other", "t2", "")
	if idA != idB || !strings.HasPrefix(idA, "eff-") {
		t.Fatalf("expected idempotency key to derive stable ID across retries, got %q vs %q", idA, idB)
	}
	actID1 := AccordActuationEffectID("acc-1", "head-1", "commit-1")
	actID2 := AccordActuationEffectID(" acc-1 ", "head-1", "commit-1")
	if actID1 != actID2 || !strings.HasPrefix(actID1, "accord-act-") {
		t.Fatalf("expected deterministic AccordActuationEffectID, got %q vs %q", actID1, actID2)
	}

	rec := ExternalEffectRecord{
		SwarmID:         "sw-1",
		EffectID:        idA,
		Namespace:       EffectNamespaceCI,
		Digest:          h1,
		Phase:           adapter.EffectPhaseConfirmed,
		ConfirmEvidence: "confirmed",
		FenceGeneration: 2,
	}
	rHash1 := ComputeExternalEffectReceiptHash(rec)
	rHash2 := ComputeExternalEffectReceiptHash(rec)
	if rHash1 != rHash2 || !IsValidLowerHex64(rHash1) {
		t.Fatalf("unexpected receipt hash: %q vs %q", rHash1, rHash2)
	}
}

func TestEffectIntendDuplicateRetainsOperationIDAndRejectsConflicts(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	var rec ExternalEffectRecord
	isNew := ApplyEffectIntendTransition(&rec, IntendEffectInput{
		EffectID:          "eff-dup-1",
		SwarmID:           "sw-1",
		Namespace:         EffectNamespaceCI,
		AgreementID:       "ag-1",
		OutboxOperationID: "op-original-1",
		RequestedBy:       "coordinator",
		DryRun:            true,
		AdapterRecord: adapter.EffectRecord{
			Digest:    "dig-1",
			Namespace: EffectNamespaceCI,
			Phase:     adapter.EffectPhaseIntended,
			Attempts:  0,
		},
		Now: now,
	})
	if !isNew || rec.OutboxOperationID != "op-original-1" || rec.Phase != adapter.EffectPhaseIntended {
		t.Fatalf("unexpected initial intend record: isNew=%t rec=%+v", isNew, rec)
	}

	// Duplicate/retry intend must retain original OutboxOperationID and not treat as new.
	isNew2 := ApplyEffectIntendTransition(&rec, IntendEffectInput{
		EffectID:          "eff-dup-1",
		SwarmID:           "sw-1",
		Namespace:         EffectNamespaceCI,
		AgreementID:       "ag-1",
		OutboxOperationID: "op-duplicate-2",
		RequestedBy:       "worker",
		AdapterRecord: adapter.EffectRecord{
			Digest:    "dig-1",
			Namespace: EffectNamespaceCI,
			Phase:     adapter.EffectPhaseIntended,
			Attempts:  0,
		},
		Now: now.Add(time.Second),
	})
	if isNew2 {
		t.Fatal("duplicate intend must return isNew=false")
	}
	if rec.OutboxOperationID != "op-original-1" {
		t.Fatalf("duplicate intend overwrote OutboxOperationID: got %q want %q", rec.OutboxOperationID, "op-original-1")
	}

	// Namespace conflict and quarantined duplicates must be rejected before intending.
	if err := ValidateExistingEffectForEnqueue(rec, rec.EffectID, EffectNamespaceWebhook); !errors.Is(err, adapter.ErrConflict) {
		t.Fatalf("expected ErrConflict for mismatched namespace, got %v", err)
	}
	if err := ValidateExistingEffectForEnqueue(rec, rec.EffectID, EffectNamespaceCI); err != nil {
		t.Fatalf("expected matching duplicate namespace allowed, got %v", err)
	}
	ApplyEffectQuarantine(&rec, "ambiguous outcome", now.Add(2*time.Second))
	if err := ValidateExistingEffectForEnqueue(rec, rec.EffectID, EffectNamespaceCI); !errors.Is(err, ErrEffectQuarantined) {
		t.Fatalf("expected ErrEffectQuarantined for quarantined duplicate, got %v", err)
	}
}

func TestEffectDispatchOutcomeUnknownHeldAndConfirmedNeverRegresses(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 14, 10, 5, 0, 0, time.UTC)
	rec := ExternalEffectRecord{
		EffectID:          "eff-1",
		SwarmID:           "sw-1",
		Namespace:         EffectNamespaceWebhook,
		OutboxOperationID: "op-1",
		Phase:             adapter.EffectPhaseIntended,
	}
	fence1 := adapter.Fence{Generation: 1, Owner: "owner-1"}
	TransitionEffectDispatching(&rec, fence1, "", now)
	if rec.Phase != adapter.EffectPhaseDispatching || !rec.Reconcile || rec.FenceGeneration != 1 {
		t.Fatalf("unexpected dispatching state: %+v", rec)
	}

	// Unknown / lost response outcome remains held without receipt or confirmation.
	ApplyEffectDispatchOutcome(&rec, EffectApplyOutcomeInput{
		HasAdapterRecord: false,
		ApplyErr:         adapter.ErrLostResponse,
		Fence:            fence1,
		Now:              now.Add(time.Second),
	})
	if rec.Phase != adapter.EffectPhaseUnknown || !rec.Reconcile || rec.Confirmed || rec.ReceiptHash != "" || rec.ConfirmEvidence != "" {
		t.Fatalf("unknown outcome must remain held without receipt: %+v", rec)
	}
	if rec.OutboxOperationID != "op-1" {
		t.Fatalf("unknown outcome must retain OutboxOperationID, got %q", rec.OutboxOperationID)
	}

	// Confirm via adapter sync.
	fence2 := adapter.Fence{Generation: 2, Owner: "owner-2"}
	ApplyEffectDispatchOutcome(&rec, EffectApplyOutcomeInput{
		AdapterRecord: adapter.EffectRecord{
			Digest:          "dig-ok",
			Phase:           adapter.EffectPhaseConfirmed,
			Confirmed:       true,
			ConfirmEvidence: "remote-ok",
			Attempts:        2,
		},
		HasAdapterRecord: true,
		Fence:            fence2,
		Now:              now.Add(2 * time.Second),
	})
	if !rec.Confirmed || rec.Phase != adapter.EffectPhaseConfirmed || rec.ReceiptHash == "" || rec.FenceGeneration != 2 {
		t.Fatalf("expected confirmed effect with receipt hash, got %+v", rec)
	}
	origReceipt := rec.ReceiptHash

	// A stale/failed dispatch outcome must NEVER downgrade an already-confirmed record.
	ApplyEffectDispatchOutcome(&rec, EffectApplyOutcomeInput{
		HasAdapterRecord: false,
		ApplyErr:         adapter.ErrFenced,
		Fence:            adapter.Fence{Generation: 1, Owner: "stale-owner"},
		Now:              now.Add(3 * time.Second),
	})
	if !rec.Confirmed || rec.Phase != adapter.EffectPhaseConfirmed || rec.FenceGeneration != 2 || rec.ReceiptHash != origReceipt {
		t.Fatalf("confirmed effect regressed after stale error: %+v", rec)
	}

	alreadyConfirmed, err := CheckEffectApplyPrecondition(rec, rec.EffectID)
	if err != nil || !alreadyConfirmed {
		t.Fatalf("expected alreadyConfirmed=true for confirmed record, got (%t, %v)", alreadyConfirmed, err)
	}
}

func TestEffectReconciliationStateMachine(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 14, 10, 10, 0, 0, time.UTC)

	// 1. Crash after adapter confirmed -> ConfirmFromSync with receipt hash.
	dConfirm := EvaluateEffectReconciliation(EffectReconcileEvalInput{
		Record: ExternalEffectRecord{
			EffectID:          "eff-sync-ok",
			SwarmID:           "sw-1",
			Namespace:         EffectNamespaceCI,
			Phase:             adapter.EffectPhaseDispatching,
			OutboxOperationID: "op-sync-1",
			DryRun:            true,
		},
		AdapterRecord: adapter.EffectRecord{
			Digest:          "dig-sync",
			Phase:           adapter.EffectPhaseConfirmed,
			Confirmed:       true,
			ConfirmEvidence: "ci-ok",
			Attempts:        1,
		},
		HasAdapterRecord: true,
		HasDestination:   true,
		Now:              now,
	})
	if dConfirm.Action != EffectReconcileConfirmFromSync || !dConfirm.UpdatedRecord.Confirmed || dConfirm.UpdatedRecord.DryRun || dConfirm.UpdatedRecord.ReceiptHash == "" || dConfirm.UpdatedRecord.OutboxOperationID != "op-sync-1" {
		t.Fatalf("expected ConfirmFromSync with receipt and retained op ID, got %+v", dConfirm)
	}

	// 2. Crash before adapter dispatched (dispatching -> intended) -> PersistIntended.
	dIntended := EvaluateEffectReconciliation(EffectReconcileEvalInput{
		Record: ExternalEffectRecord{
			EffectID:  "eff-before-disp",
			Namespace: EffectNamespaceCI,
			Phase:     adapter.EffectPhaseDispatching,
		},
		AdapterRecord: adapter.EffectRecord{
			Digest: "dig-int",
			Phase:  adapter.EffectPhaseIntended,
		},
		HasAdapterRecord: true,
		HasDestination:   true,
		Now:              now,
	})
	if dIntended.Action != EffectReconcilePersistIntended || dIntended.UpdatedRecord.Phase != adapter.EffectPhaseIntended {
		t.Fatalf("expected PersistIntended, got %+v", dIntended)
	}

	// 3. Startup auto-reconcile with unregistered destination or custodian peer defers and holds in unknown.
	dDefer := EvaluateEffectReconciliation(EffectReconcileEvalInput{
		Record: ExternalEffectRecord{
			EffectID:  "eff-defer",
			Namespace: EffectNamespaceRelease,
			Phase:     adapter.EffectPhaseDispatching,
		},
		HasCustodianPeer:  true,
		CustodianPeerID:   "peer-cust-1",
		DeferUnregistered: true,
		Now:               now,
	})
	if dDefer.Action != EffectReconcileDefer || dDefer.UpdatedRecord.Phase != adapter.EffectPhaseUnknown || !dDefer.UpdatedRecord.Reconcile {
		t.Fatalf("expected deferred unknown hold for startup custodian effect, got %+v", dDefer)
	}

	// 4. Explicit reconcile without custodian RPC quarantines rather than replaying locally.
	dCustQuarantine := EvaluateEffectReconciliation(EffectReconcileEvalInput{
		Record:            dDefer.UpdatedRecord,
		HasCustodianPeer:  true,
		CustodianPeerID:   "peer-cust-1",
		DeferUnregistered: false,
		Now:               now.Add(time.Second),
	})
	if dCustQuarantine.Action != EffectReconcileQuarantine || !strings.Contains(dCustQuarantine.QuarantineReason, "peer-cust-1") {
		t.Fatalf("expected custodian quarantine on explicit reconcile, got %+v", dCustQuarantine)
	}

	// 5. In-doubt effect with registered destination routes to ReplayOrQuery.
	dReplay := EvaluateEffectReconciliation(EffectReconcileEvalInput{
		Record: ExternalEffectRecord{
			EffectID:  "eff-replay",
			Namespace: EffectNamespaceCI,
			Phase:     adapter.EffectPhaseUnknown,
		},
		HasDestination: true,
		Now:            now,
	})
	if dReplay.Action != EffectReconcileReplayOrQuery {
		t.Fatalf("expected ReplayOrQuery, got %+v", dReplay)
	}

	// 6. Sticky quarantine suppresses duplicate notifications and ignores adapter non-quarantined phase.
	qRec := ExternalEffectRecord{EffectID: "eff-q", Namespace: EffectNamespaceWebhook, Phase: adapter.EffectPhaseUnknown}
	if already := ApplyEffectQuarantine(&qRec, "ambiguous", now); already {
		t.Fatal("first quarantine must report alreadyNotified=false")
	}
	if already := ApplyEffectQuarantine(&qRec, "ambiguous again", now.Add(time.Second)); !already {
		t.Fatal("second quarantine must report alreadyNotified=true")
	}
	SyncEffectRecordFromAdapter(&qRec, adapter.EffectRecord{Phase: adapter.EffectPhaseConfirmed, Confirmed: true}, now.Add(2*time.Second))
	if qRec.Phase != adapter.EffectPhaseQuarantined || qRec.Confirmed {
		t.Fatalf("quarantine must remain sticky across adapter sync, got %+v", qRec)
	}

	// 7. Failure reason classifier covers query error, ambiguous unknown, replay fail, and generic fail.
	if msg := ClassifyReconcileFailureReason("ci", "e1", true, adapter.OutcomeUnknown, errors.New("timeout"), false, adapter.ErrLostResponse); !strings.Contains(msg, "reconcile query failed") {
		t.Fatalf("unexpected query error reason: %q", msg)
	}
	if msg := ClassifyReconcileFailureReason("webhook", "e1", true, adapter.OutcomeUnknown, nil, false, adapter.ErrLostResponse); !strings.Contains(msg, "ambiguous destination outcome") {
		t.Fatalf("unexpected ambiguous outcome reason: %q", msg)
	}
	if msg := ClassifyReconcileFailureReason("ci", "e1", false, "", nil, true, errors.New("500")); !strings.Contains(msg, "reconcile replay failed") {
		t.Fatalf("unexpected replay failure reason: %q", msg)
	}
}

func TestExternalCustodianPeerAndResultValidation(t *testing.T) {
	t.Parallel()
	policyHash := strings.Repeat("a", 64)
	relPeer := DefaultExternalCustodianPeer("release", " peer-1 ", policyHash)
	if !relPeer.RequireActionCard || relPeer.PeerID != "peer-1" {
		t.Fatalf("release peer must require action card by default: %+v", relPeer)
	}
	gitPeer := DefaultExternalCustodianPeer("git_push", "peer-2", policyHash)
	if gitPeer.RequireActionCard {
		t.Fatalf("git_push peer should not force action card by default: %+v", gitPeer)
	}
	// ValidateExternalCustodianPeer forces RequireActionCard=true on release even if caller passed false.
	ns, stored, err := ValidateExternalCustodianPeer("RELEASE", ExternalCustodianPeer{
		PeerID:             "peer-rel",
		ExpectedPolicyHash: policyHash,
		RequireActionCard:  false,
	})
	if err != nil || ns != EffectNamespaceRelease || !stored.RequireActionCard {
		t.Fatalf("expected fail-closed release peer validation, got (%q, %+v, %v)", ns, stored, err)
	}
	if err := ValidateExternalCustodianResult(true, policyHash, ExternalCustodianApplyResult{Confirmed: true, ActionCardVerified: false}); !errors.Is(err, ErrExternalCustodianActionCard) {
		t.Fatalf("expected ErrExternalCustodianActionCard, got %v", err)
	}
	if err := ValidateExternalCustodianResult(false, policyHash, ExternalCustodianApplyResult{Confirmed: true, PolicyHash: strings.Repeat("b", 64)}); !errors.Is(err, ErrExternalCustodianPolicy) {
		t.Fatalf("expected ErrExternalCustodianPolicy, got %v", err)
	}
	if err := ValidateExternalCustodianResult(false, policyHash, ExternalCustodianApplyResult{Confirmed: false}); err == nil {
		t.Fatal("expected error when custodian does not confirm")
	}
}
