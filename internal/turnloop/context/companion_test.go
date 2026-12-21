package context

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func sampleV1EventAndSnap(t *testing.T, seq uint64, eventID string) (contract.TurnEvent, contract.DecisionSnapshot) {
	t.Helper()
	fixtures, err := contract.BuildCanonicalGoldenFixtures()
	if err != nil {
		t.Fatalf("BuildCanonicalGoldenFixtures: %v", err)
	}
	ev := fixtures.FivePlusSixty.Cases[0].Event
	ev.EventID = eventID
	ev.MonotonicSeq = seq
	ev.LogicalTurnID = "turn_" + eventID
	ev.TaskName = "task_p2b"
	ev.TaskGeneration = 1
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	snap.TriggerEventID = eventID
	return ev, snap
}

func sampleShadowContextSnapAndDecision(now time.Time) (contextelastic.ContextSnapshot, contextelastic.Decision) {
	snap := contextelastic.ContextSnapshot{
		SchemaVersion:        contextelastic.SchemaVersion,
		VocabularyVersion:    contextelastic.VocabularyVersion,
		VocabularyDigest:     contextelastic.VocabularyDigest(),
		SnapshotID:           "csnap_01",
		TriggerPoint:         contextelastic.TriggerPostTurn,
		EventID:              "cev_01",
		StreamSeq:            1,
		SessionIncarnation:   "sess_01",
		ScopeID:              "scope_01",
		TaskID:               "task_01",
		TaskGeneration:       1,
		LogicalTurn:          1,
		ToolRound:            1,
		NodePhase:            "execute",
		PlanHead:             "plan_01",
		AuthorityEpoch:       1,
		PolicyRevision:       "pol_v1",
		ModelRevision:        "mod_v1",
		PriceRevision:        "price_v1",
		CapabilityRevision:   1,
		WorkingSetRevision:   1,
		BudgetRevision:       1,
		Mode:                 contextelastic.ModeShadow,
		Arm:                  contextelastic.ArmMask{Arm: contextelastic.ArmA},
		Metering:             contextelastic.MeteringToken,
		HostSurface:          contextelastic.HostDirectBuilder,
		Role:                 "worker",
		ObservedCoveragePct:  100,
		ActiveBlockCount:     4,
		ActiveTokensEstimate: 8000,
		HardWindowTokens:     200000,
		ElasticTargetTokens:  48000,
		ObservedAt:           now,
		TrustedSource:        true,
	}
	snapDig, _ := snap.CanonicalDigest()
	decID, _ := contextelastic.ComputeDecisionID(snap.ScopeID, snap.EventID, snapDig, snap.PolicyRevision, snap.Arm.Arm)
	dec := contextelastic.Decision{
		SchemaVersion:     contextelastic.SchemaVersion,
		VocabularyVersion: contextelastic.VocabularyVersion,
		VocabularyDigest:  contextelastic.VocabularyDigest(),
		DecisionID:        decID,
		ScopeID:           snap.ScopeID,
		EventID:           snap.EventID,
		SnapshotID:        snap.SnapshotID,
		SnapshotDigest:    snapDig,
		TriggerPoint:      snap.TriggerPoint,
		Mode:              contextelastic.ModeShadow,
		Arm:               snap.Arm,
		PolicyRevision:    snap.PolicyRevision,
		SelectedCandidate: contextelastic.Candidate{
			CandidateID:    "cand_keep",
			Action:         contextelastic.ActionKeep,
			Confidence:     1.0,
			FallbackAction: contextelastic.ActionKeep,
			IsUnchanged:    true,
		},
		ReasonCodes: []contextelastic.ReasonCode{contextelastic.ReasonShadowOnly},
		Deadline:    now.Add(time.Minute),
		ShadowOnly:  true,
		Summary:     "shadow companion observation only",
		CreatedAt:   now,
	}
	return snap, dec
}

func TestV1ContractFrozenByteIdenticalWithCompanionRecord(t *testing.T) {
	if contract.SchemaVersion != "nectere/turnloop-contract/v1" {
		t.Fatalf("v1 SchemaVersion mutated: %q", contract.SchemaVersion)
	}
	if contract.VocabularyVersion != "nectere/turnloop-fari/v1" {
		t.Fatalf("v1 VocabularyVersion mutated: %q", contract.VocabularyVersion)
	}
	if len(contract.AllDimensions()) != 8 {
		t.Fatalf("v1 dimensions mutated: got %d, want 8", len(contract.AllDimensions()))
	}

	ev, snap := sampleV1EventAndSnap(t, 1, "ev_v1_frozen")
	beforeDigest, err := snap.CanonicalDigest()
	if err != nil {
		t.Fatalf("before CanonicalDigest: %v", err)
	}

	ctxSnap, adv := sampleShadowContextSnapAndDecision(ev.ObservedAt)
	obs := NewCompanionObserver()
	res, err := obs.ObserveCommitted(context.Background(), ev, snap, &ctxSnap, &adv)
	if err != nil {
		t.Fatalf("ObserveCommitted: %v", err)
	}

	afterDigest, err := snap.CanonicalDigest()
	if err != nil {
		t.Fatalf("after CanonicalDigest: %v", err)
	}
	if beforeDigest != afterDigest || res.Record.V1SnapshotDigest != beforeDigest {
		t.Fatalf("v1 snapshot digest altered or mismatched: before=%s after=%s rec=%s",
			beforeDigest, afterDigest, res.Record.V1SnapshotDigest)
	}
	if res.Record.InterventionAllowed {
		t.Fatal("v1 companion record must never allow intervention")
	}
	if _, err := res.Record.CanonicalDigest(); err != nil {
		t.Fatalf("CompanionRecord.CanonicalDigest: %v", err)
	}
	cloned := res.Record.Clone()
	cloned.AdvisoryDecision.Summary = "changed"
	if res.Record.AdvisoryDecision.Summary == "changed" {
		t.Fatal("CompanionRecord.Clone aliased AdvisoryDecision")
	}
}

func TestCompanionObserverRecursionNoiseGapsAndCoverageDenominator(t *testing.T) {
	ev1, snap1 := sampleV1EventAndSnap(t, 1, "ev_1")
	ev1.Runtime = contract.RuntimeVertexMaaS
	ev1.MemberRole = contract.RoleWorker
	obs := NewCompanionObserver()

	// 1. Re-entrant context must fail with ErrRecursiveCompanionEvent.
	if _, err := obs.ObserveCommitted(WithInFlightGuard(context.Background()), ev1, snap1, nil, nil); !errors.Is(err, ErrRecursiveCompanionEvent) {
		t.Fatalf("expected ErrRecursiveCompanionEvent on re-entry, got %v", err)
	}

	// 2. Non-shadow advisory decision must fail closed.
	_, nonShadow := sampleShadowContextSnapAndDecision(ev1.ObservedAt)
	nonShadow.ShadowOnly = false
	if _, err := obs.ObserveCommitted(context.Background(), ev1, snap1, nil, &nonShadow); !errors.Is(err, ErrNonShadowCompanion) {
		t.Fatalf("non-shadow advisory must fail with ErrNonShadowCompanion, got %v", err)
	}

	// 3. Synthetic token deltas, heartbeats, pings, telemetry, receipts, echoes are ignored.
	for _, kind := range []IgnoreReason{IgnoreTokenDelta, IgnoreHeartbeat, IgnorePing, IgnoreTelemetry, IgnoreReceipt, IgnoreDecisionEcho} {
		synRes, err := obs.ObserveSynthetic(context.Background(), kind)
		if err != nil || !synRes.IgnoredNoise || synRes.IgnoreReason != kind {
			t.Fatalf("ObserveSynthetic(%s) failed: %+v err=%v", kind, synRes, err)
		}
	}
	echoEv := ev1
	echoEv.EventID = "decision_echo:ev_1"
	echoRes, err := obs.ObserveCommitted(context.Background(), echoEv, snap1, nil, nil)
	if err != nil || !echoRes.IgnoredNoise || echoRes.IgnoreReason != IgnoreDecisionEcho {
		t.Fatalf("expected synthetic decision_echo ignored, got %+v err=%v", echoRes, err)
	}

	// 4. Normal committed turn + duplicate suppression.
	r1, err := obs.ObserveCommitted(context.Background(), ev1, snap1, nil, nil)
	if err != nil || r1.Duplicate || r1.GapDetected {
		t.Fatalf("ObserveCommitted seq 1 unexpected: %+v err=%v", r1, err)
	}
	rDup, err := obs.ObserveCommitted(context.Background(), ev1, snap1, nil, nil)
	if err != nil || !rDup.Duplicate {
		t.Fatalf("duplicate event not suppressed: %+v err=%v", rDup, err)
	}

	// 5. Sequence gap (seq 1 -> seq 4) marks CoverageGap=true and forbids intervention.
	ev4, snap4 := sampleV1EventAndSnap(t, 4, "ev_4")
	ev4.Runtime = contract.RuntimeVertexMaaS
	ev4.MemberRole = contract.RoleWorker
	rGap, err := obs.ObserveCommitted(context.Background(), ev4, snap4, nil, nil)
	if err != nil || !rGap.GapDetected || rGap.MissingCount != 2 {
		t.Fatalf("expected gap of 2, got %+v err=%v", rGap, err)
	}
	if !obs.ForbidsIntervention(contract.RuntimeVertexMaaS, contract.RoleWorker) {
		t.Fatal("coverage gap must forbid intervention")
	}
	cov, ok := obs.CoverageFor(contract.RuntimeVertexMaaS, contract.RoleWorker)
	if !ok || cov.ExpectedTurns != 4 || cov.ObservedTurns != 2 || cov.CoverageRatio() != 0.5 || !cov.CoverageGap {
		t.Fatalf("unexpected coverage denominator: %+v (ok=%v)", cov, ok)
	}

	// 6. MissingHook on a separate runtime marks CoverageGap=true and keeps ratio < 1.
	evHook, snapHook := sampleV1EventAndSnap(t, 1, "ev_hook_gap")
	evHook.Runtime = contract.RuntimeClaude
	evHook.MemberRole = contract.RoleWorker
	evHook.MissingHook = true
	evHook.CoverageGapReason = contract.ReasonCoverageGap
	if _, err := obs.ObserveCommitted(context.Background(), evHook, snapHook, nil, nil); err != nil {
		t.Fatalf("ObserveCommitted missing hook: %v", err)
	}
	if !obs.ForbidsIntervention(contract.RuntimeClaude, contract.RoleWorker) {
		t.Fatal("missing hook must forbid intervention")
	}

	stats := obs.Stats()
	if stats.ExtraLLMCalls != 0 || stats.SyntheticSuppressed != 7 || stats.DuplicatesSuppressed != 1 || stats.GapsDetected != 1 || stats.RecursiveBlocked != 1 {
		t.Fatalf("unexpected CompanionObserverStats: %+v", stats)
	}
}
