package runtime

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestN03ComputeCanonicalDigestFailsClosedOnSerializationError(t *testing.T) {
	if _, err := computeCanonicalDigest("nan_payload", math.NaN()); !errors.Is(err, ErrMalformedCandidateState) {
		t.Fatalf("expected ErrMalformedCandidateState on NaN float marshal error, got %v", err)
	}
	if _, err := computeCanonicalDigest("chan_payload", make(chan int)); !errors.Is(err, ErrMalformedCandidateState) {
		t.Fatalf("expected ErrMalformedCandidateState on unsupported type marshal error, got %v", err)
	}
}

// TestN03UnsupportedOSLeaseFallbackContract verifies the !unix && !windows
// runtime contract directly: legacy open and legacy dispatch continue to
// function with in-process mutual exclusion across separate connections, while
// ALL candidate ownership operations fail closed with ErrStorageFailure (zero
// silent fallback to unsafe candidate dispatch).
func TestN03UnsupportedOSLeaseFallbackContract(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 27, 22, 30, 0, 0, time.UTC)
	dbPath := filepath.Join(t.TempDir(), "fallback_contract.db")

	storeA, err := OpenOutboxStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("open storeA: %v", err)
	}
	defer func() { _ = storeA.Close() }()
	storeB, err := OpenOutboxStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("open storeB: %v", err)
	}
	defer func() { _ = storeB.Close() }()

	// Force both stores into the non-native OS lease mode (!unix && !windows).
	storeA.osLeaseSupported = false
	storeB.osLeaseSupported = false

	snap := contract.DecisionSnapshot{
		SchemaVersion:     contract.SchemaVersion,
		VocabularyVersion: contract.VocabularyVersion,
		VocabularyDigest:  contract.VocabularyDigest(),
		SnapshotID:        "snap-fb-1",
		TriggerEventID:    "ev-fb-leg-1",
		TriggerPhase:      contract.PhasePostTurn,
		ObservedAt:        now,
		BootID:            "boot-fb",
		BootElapsed:       time.Second,
		SwarmID:           "swm-fb-leg",
		RootSwarmID:       "swm-fb-leg",
		PlanHead:          "plan-fb-1",
		TaskGenerations:   map[string]uint64{"t1": 1},
		WorkforceRev:      1,
		DemandRev:         1,
		PolicyVersion:     "fb-v1",
		Pool: contract.PoolCapacitySnapshot{
			PoolID:          "pool-fb",
			PoolIncarnation: "inc-fb",
			OwnerEpoch:      1,
		},
		TrustedSource: true,
	}
	act := contract.Action{
		ActionID:      "act-fb-1",
		Kind:          contract.ActionStartVerification,
		AuthorityMode: contract.AuthorityAutoApply,
		Subject:       contract.ActionSubject{TaskName: "t1"},
		Params:        contract.ActionParams{ReviewTaskNames: []string{"t1"}},
		Preconditions: contract.ActionPreconditions{
			ExpectedPlanHead:     "plan-fb-1",
			ExpectedWorkforceRev: 1,
			ExpectedDemandRev:    1,
		},
	}
	batch := contract.DecisionBatch{
		SchemaVersion:        contract.SchemaVersion,
		VocabularyVersion:    contract.VocabularyVersion,
		VocabularyDigest:     contract.VocabularyDigest(),
		DecisionID:           "dec-fb-leg-1",
		SnapshotID:           snap.SnapshotID,
		SnapshotDigest:       "dig-fb-1",
		PolicyVersion:        "fb-v1",
		ExpectedPlanHead:     "plan-fb-1",
		ExpectedWorkforceRev: 1,
		ExpectedDemandRev:    1,
		Actions:              []contract.Action{act},
	}

	// 1. Legacy assignment, commit, lease acquisition, and claim MUST succeed.
	legAssign := ExecutionAssignment{
		SwarmID:        "swm-fb-leg",
		TriggerSource:  contract.SourceDriver,
		TriggerEventID: "ev-fb-leg-1",
		RequestDigest:  "req-fb-leg-1",
		GraphPin:       "graph-v1",
		ProfilePin:     "prof-v1",
		OwnerPath:      OwnerPathLegacy,
		OwnerEpoch:     1,
		CreatedAtUTC:   now,
	}
	if _, _, err := storeA.EnsureExecutionAssignment(ctx, legAssign); err != nil {
		t.Fatalf("legacy EnsureExecutionAssignment failed under fallback mode: %v", err)
	}
	if _, created, err := storeA.CommitDecisionAndOutboxWithAssignment(
		ctx, contract.SourceDriver, "ev-fb-leg-1", snap, batch, []contract.Action{act}, 0, "", &legAssign, now,
	); err != nil || !created {
		t.Fatalf("legacy commit failed under fallback mode: created=%v err=%v", created, err)
	}
	leaseA, err := storeA.AcquireActionDispatchLease(ctx, "dec-fb-leg-1", "act-fb-1")
	if err != nil {
		t.Fatalf("legacy AcquireActionDispatchLease failed under fallback mode: %v", err)
	}
	defer func() { _ = leaseA.Release() }()
	// Second connection in-process MUST still be excluded while leaseA is held.
	if _, err := storeB.AcquireActionDispatchLease(ctx, "dec-fb-leg-1", "act-fb-1"); !errors.Is(err, ErrSenderActive) {
		t.Fatalf("expected ErrSenderActive across two connections in fallback mode, got %v", err)
	}
	if _, err := storeA.ClaimActionForDispatch(ctx, ActionClaimRequest{
		DecisionID:    "dec-fb-leg-1",
		ActionID:      "act-fb-1",
		OwnerPath:     OwnerPathLegacy,
		OwnerEpoch:    1,
		ClaimantID:    "fb-legacy-A",
		ReservationID: "fb-res-A",
		Lease:         leaseA,
		NowUTC:        now,
	}); err != nil {
		t.Fatalf("legacy ClaimActionForDispatch failed under fallback mode: %v", err)
	}

	// 2. ALL candidate operations MUST fail closed with ErrStorageFailure (no silent fallback).
	candAssign := ExecutionAssignment{
		SwarmID:        "swm-fb-cand",
		TriggerSource:  contract.SourceDriver,
		TriggerEventID: "ev-fb-cand-1",
		RequestDigest:  "req-fb-cand-1",
		GraphPin:       "graph-v1",
		ProfilePin:     "prof-v1",
		OwnerPath:      OwnerPathCandidate,
		OwnerEpoch:     1,
		CreatedAtUTC:   now,
	}
	if _, _, err := storeA.EnsureExecutionAssignment(ctx, candAssign); !errors.Is(err, ErrStorageFailure) {
		t.Fatalf("expected ErrStorageFailure for candidate EnsureExecutionAssignment without OS lease support, got %v", err)
	}
	candSnap := snap
	candSnap.SwarmID = "swm-fb-cand"
	candSnap.RootSwarmID = "swm-fb-cand"
	candBatch := batch
	candBatch.DecisionID = "dec-fb-cand-1"
	if _, _, err := storeA.CommitDecisionAndOutboxWithAssignment(
		ctx, contract.SourceDriver, "ev-fb-cand-1", candSnap, candBatch, []contract.Action{act}, 0, "", &candAssign, now,
	); !errors.Is(err, ErrStorageFailure) {
		t.Fatalf("expected ErrStorageFailure for candidate commit without OS lease support, got %v", err)
	}
	if _, err := storeA.ClaimActionForDispatch(ctx, ActionClaimRequest{
		DecisionID: "dec-fb-leg-1",
		ActionID:   "act-fb-1",
		OwnerPath:  OwnerPathCandidate,
		OwnerEpoch: 1,
		ClaimantID: "fb-cand-A",
		NowUTC:     now,
	}); !errors.Is(err, ErrStorageFailure) {
		t.Fatalf("expected ErrStorageFailure for candidate ClaimActionForDispatch without OS lease support, got %v", err)
	}
	if _, err := storeA.ReclaimActionAfterProvenAbsence(ctx, ActionReclaimRequest{
		DecisionID:    "dec-fb-leg-1",
		ActionID:      "act-fb-1",
		OwnerPath:     OwnerPathCandidate,
		OwnerEpoch:    1,
		ClaimantID:    "fb-cand-reclaim",
		PriorAttempts: 1,
		Lease:         leaseA,
		AbsenceProof: ReceiverAbsenceProof{
			lease:         leaseA,
			swarmID:       "swm-fb-leg",
			decisionID:    "dec-fb-leg-1",
			actionID:      "act-fb-1",
			priorAttempts: 1,
			evidenceRef:   "receiver_lookup:proven_absent",
			verified:      true,
		},
		NowUTC: now,
	}); !errors.Is(err, ErrStorageFailure) {
		t.Fatalf("expected ErrStorageFailure for candidate ReclaimActionAfterProvenAbsence without OS lease support, got %v", err)
	}
}
