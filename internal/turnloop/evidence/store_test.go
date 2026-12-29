package evidence

import (
	"context"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func makeDecisionFixture(t *testing.T, decisionID string, at time.Time) (contract.DecisionSnapshot, contract.DecisionBatch) {
	t.Helper()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[1].Snapshot.Clone()
	snap.SnapshotID = "snap-" + decisionID
	snap.TriggerEventID = "ev-" + decisionID
	snap.ObservedAt = at
	digest, err := snap.CanonicalDigest()
	if err != nil {
		t.Fatalf("CanonicalDigest: %v", err)
	}
	batch := fixtures.FivePlusSixty.Cases[1].ExpectedDecision
	batch.DecisionID = decisionID
	batch.SnapshotID = snap.SnapshotID
	batch.SnapshotDigest = digest
	batch.TriggerEventID = snap.TriggerEventID
	batch.EvaluatedAt = at.Add(2 * time.Millisecond)
	batch.EvaluationLatency = 2 * time.Millisecond
	return snap, batch
}

func makeValidReceipt(t *testing.T, receiptID string, at time.Time, state contract.ExecutionState, term contract.TerminationReason) contract.TerminalReceipt {
	t.Helper()
	heldAt := at.Add(100 * time.Millisecond)
	startedAt := at.Add(250 * time.Millisecond)
	closedAt := at.Add(5 * time.Second)
	key := contract.ExecutionKey{
		Authority: contract.CallerAuthority{
			PoolID:            "pool-local",
			PoolIncarnation:   "inc-1",
			RunnerID:          "runner-1",
			OperatorPrincipal: "op-local",
			RootSwarmID:       "swm-root-1",
			SwarmID:           "swm-root-1",
			AuthKind:          contract.AuthTaskLease,
			TaskID:            "t-1",
			LeaseID:           "lease-1",
			LeaseGeneration:   1,
			ProtocolID:        "nexum/v2",
			WorkerID:          "worker-1",
			GrantDigest:       strings.Repeat("a", 64),
		},
		InvocationID: "inv-" + receiptID,
		Attempt:      1,
	}
	grant := &contract.ComputeGrant{
		SchemaVersion:   contract.SchemaVersion,
		Key:             key,
		RequestDigest:   strings.Repeat("b", 64),
		OwnerEpoch:      1,
		ReservationID:   "res-" + receiptID,
		FenceToken:      1,
		GrantedVector:   contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2048},
		StartByUTC:      at.Add(time.Minute),
		StopByUTC:       at.Add(10 * time.Minute),
		StartByBoot:     time.Minute,
		StopByBoot:      10 * time.Minute,
		BootID:          "boot-1",
		EnforcementMode: contract.EnforcementTestDouble,
		ProfileDigest:   strings.Repeat("c", 64),
		ScopeName:       "nectere-lease-" + receiptID,
	}
	var scopeEv *contract.ScopeEmptyEvidence
	if state == contract.ExecClosed {
		scopeEv = &contract.ScopeEmptyEvidence{
			ScopeName:          grant.ScopeName,
			BootID:             "boot-1",
			LaunchGateSealed:   true,
			ScopeEmpty:         true,
			RemainingProcs:     0,
			VerifiedAtUTC:      closedAt,
			VerifiedAtBoot:     5 * time.Second,
			VerificationMethod: "cgroup_empty",
		}
	}
	return contract.TerminalReceipt{
		SchemaVersion: contract.SchemaVersion,
		ReceiptID:     receiptID,
		Key:           key,
		RequestDigest: strings.Repeat("b", 64),
		HadGrant:      true,
		Grant:         grant,
		FinalState:    state,
		Lifecycle: contract.LifecycleTimestamps{
			QueuedAtUTC:  at,
			HeldAtUTC:    &heldAt,
			StartedAtUTC: &startedAt,
			ClosedAtUTC:  closedAt,
			ClosedAtBoot: 5 * time.Second,
		},
		TerminationReason: term,
		Disposition:       contract.ReasonOK,
		Usage: contract.ObservedResourceUsage{
			Known:         true,
			PeakCPUMilli:  1800,
			PeakMemoryMiB: 1536,
			CPUDuration:   36 * time.Second, // 0.01 CPU-hour
			WallDuration:  5 * time.Second,
		},
		ReservationCost:        100,
		ReservationRefund:      25,
		ScopeEvidence:          scopeEv,
		TaskAcceptanceSeparate: true,
	}
}

func TestStoreVisibilityBoundaryPreAndPostCommit(t *testing.T) {
	// Visibility invariant:
	//   A Store mutation becomes visible across cards, timeline, metrics, and
	//   Revision atomically under s.mu.Lock(). Interruption BEFORE the visibility
	//   point leaves zero partial state; interruption AFTER the visibility point
	//   leaves one consistent visible state, and caller retry is idempotent.
	now := time.Date(2026, 12, 20, 5, 30, 0, 0, time.UTC)
	store := NewStore(Config{})
	snap1, batch1 := makeDecisionFixture(t, "dec-vis-1", now)

	// 1. Cancelled context before commit leaves zero state visible.
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := store.RecordDecision(cancelledCtx, snap1, batch1); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if store.Revision() != 0 || len(store.Overview(0, 0).Cards) != 0 || store.MetricsSnapshot().TotalDecisions != 0 {
		t.Fatalf("cancelled RecordDecision mutated store state")
	}

	// 2. Interruption right BEFORE visibility point leaves zero state visible.
	preErr := errors.New("pre-commit interruption")
	store.beforeCommitHook = func() error { return preErr }
	if err := store.RecordDecision(context.Background(), snap1, batch1); !errors.Is(err, preErr) {
		t.Fatalf("expected preErr, got %v", err)
	}
	store.beforeCommitHook = nil
	if store.Revision() != 0 || len(store.Overview(0, 0).Cards) != 0 || store.MetricsSnapshot().TotalDecisions != 0 {
		t.Fatalf("pre-commit interruption left partial state visible")
	}
	tl, _, _ := store.Timeline(0, 0)
	if len(tl) != 0 {
		t.Fatalf("pre-commit interruption leaked timeline entry")
	}

	// 3. Interruption right AFTER visibility point (caller crash before receiving ACK):
	// all views must already reflect one consistent commit, and retry is an idempotent no-op.
	postErr := errors.New("post-commit transport drop")
	store.afterCommitHook = func() error { return postErr }
	if err := store.RecordDecision(context.Background(), snap1, batch1); !errors.Is(err, postErr) {
		t.Fatalf("expected postErr, got %v", err)
	}
	store.afterCommitHook = nil

	revAfterPost := store.Revision()
	ov := store.Overview(0, 0)
	tl, _, _ = store.Timeline(0, 0)
	if revAfterPost != 1 || len(ov.Cards) != 1 || len(tl) != 1 || ov.Metrics.TotalDecisions != 1 {
		t.Fatalf("post-commit state inconsistent: rev=%d cards=%d tl=%d decisions=%d",
			revAfterPost, len(ov.Cards), len(tl), ov.Metrics.TotalDecisions)
	}

	// Retry identical RecordDecision -> idempotent nil, zero double-counting!
	if err := store.RecordDecision(context.Background(), snap1, batch1); err != nil {
		t.Fatalf("idempotent retry failed: %v", err)
	}
	if store.Revision() != revAfterPost || store.MetricsSnapshot().TotalDecisions != 1 || len(store.Overview(0, 0).Cards) != 1 {
		t.Fatalf("idempotent retry double-counted state: rev=%d decisions=%d", store.Revision(), store.MetricsSnapshot().TotalDecisions)
	}

	// Conflicting reuse of same DecisionID with different snapshot digest -> ErrDecisionConflict, zero mutation.
	snapConflict, batchConflict := makeDecisionFixture(t, "dec-vis-1", now.Add(time.Minute))
	if err := store.RecordDecision(context.Background(), snapConflict, batchConflict); !errors.Is(err, ErrDecisionConflict) {
		t.Fatalf("expected ErrDecisionConflict, got %v", err)
	}
	if store.Revision() != revAfterPost || store.MetricsSnapshot().TotalDecisions != 1 {
		t.Fatalf("conflicting DecisionID mutated store")
	}
}

func TestStoreBoundedMemoryEviction(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 5, 40, 0, 0, time.UTC)
	store := NewStore(Config{
		MaxTurns:           5,
		MaxTimelinePoints:  6,
		MaxMissedIntervals: 4,
		MaxOutcomes:        5,
		MaxReceipts:        5,
		MaxTrackedSwarms:   3,
		MaxPolicyLabels:    3,
		MaxSeenIDs:         10,
	})

	for i := 0; i < 30; i++ {
		ts := now.Add(time.Duration(i) * time.Second)
		decID := fmt.Sprintf("dec-bound-%02d", i)
		snap, batch := makeDecisionFixture(t, decID, ts)
		if err := store.RecordDecision(ctx, snap, batch); err != nil {
			t.Fatalf("RecordDecision[%d]: %v", i, err)
		}

		out := sampleVerifiedOutcome(fmt.Sprintf("out-%02d", i), decID, ts)
		out.PolicyVersion = fmt.Sprintf("policy-v%d", i%6)
		if err := store.RecordOutcome(ctx, out); err != nil {
			t.Fatalf("RecordOutcome[%d]: %v", i, err)
		}

		rec := makeValidReceipt(t, fmt.Sprintf("rcpt-%02d", i), ts, contract.ExecClosed, contract.TerminationSucceeded)
		if err := store.RecordTerminalReceipt(ctx, rec); err != nil {
			t.Fatalf("RecordTerminalReceipt[%d]: %v", i, err)
		}

		if _, _, err := store.ObservePoolState(ctx, PoolStateEvent{
			EventID:    fmt.Sprintf("pe-%02d", i),
			ObservedAt: ts,
			PoolFree:   contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
			Swarms: []SwarmPoolState{{
				SwarmID:    fmt.Sprintf("swm-cohort-%d", i%8),
				Candidates: []RunnableCandidate{{CandidateID: "c1", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}}},
			}},
		}); err != nil {
			t.Fatalf("ObservePoolState[%d]: %v", i, err)
		}
	}

	ov := store.Overview(0, 0)
	if ov.RetainedTurnCount != 5 || ov.EvictedTurnCount != 25 || len(ov.Cards) != 5 {
		t.Fatalf("turn bounds violated: retained=%d evicted=%d cards=%d", ov.RetainedTurnCount, ov.EvictedTurnCount, len(ov.Cards))
	}
	if len(store.turnByDecisionID) > 5 {
		t.Fatalf("turnByDecisionID index leaked evicted entries: len=%d", len(store.turnByDecisionID))
	}
	if len(store.exportBuffer) != 5 || len(store.receipts) != 5 {
		t.Fatalf("outcome/receipt buffer bounds violated: export=%d receipts=%d", len(store.exportBuffer), len(store.receipts))
	}
	tl, _, _ := store.Timeline(0, 0)
	if len(tl) != 6 {
		t.Fatalf("timeline len = %d, want 6", len(tl))
	}
	// Stale sinceSeq=1 must report DeltaTruncated=true.
	_, _, truncated := store.ListCards(1, 0)
	if !truncated {
		t.Fatal("expected DeltaTruncated=true for evicted sinceSeq=1")
	}
	mp := store.MissedParallelismSnapshot()
	if len(mp.RecentSamples) != 4 || mp.EvictedSamples == 0 {
		t.Fatalf("missed sample ring bounds violated: len=%d evicted=%d", len(mp.RecentSamples), mp.EvictedSamples)
	}
	if len(mp.PerSwarm) > 4 { // 3 tracked + "other"
		t.Fatalf("per-swarm cohort map exceeded cap: len=%d", len(mp.PerSwarm))
	}
	if len(ov.Metrics.OutcomesByPolicyVersion) > 4 { // 3 tracked + "other"
		t.Fatalf("policy label map exceeded cap: len=%d", len(ov.Metrics.OutcomesByPolicyVersion))
	}
	if err := store.AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews: %v", err)
	}
}

func TestStoreUIFlowAndOperationalMetrics(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 5, 50, 0, 0, time.UTC)
	store := NewStore(Config{})

	// 1. Register driver coverage & observe turn events (including gap, missing hook, duplicate, out-of-order).
	store.RecordDriverCoverage([]contract.DriverCoverageStatus{{
		Runtime:          contract.RuntimeCodex,
		MemberRole:       contract.RoleWorker,
		SupportsPreTurn:  true,
		SupportsPostTurn: true,
		SupportsFailure:  false,
		SupportsCancel:   true,
	}})

	mkTurnEv := func(id string, seq uint64, missingHook bool) contract.TurnEvent {
		return contract.TurnEvent{
			SchemaVersion:      contract.SchemaVersion,
			EventID:            id,
			Source:             contract.SourceDriver,
			Runtime:            contract.RuntimeCodex,
			SessionIncarnation: "sess-1",
			SwarmID:            "swm-ui-1",
			RootSwarmID:        "swm-ui-1",
			MemberName:         "worker-1",
			MemberRole:         contract.RoleWorker,
			LogicalTurnID:      "turn-" + id,
			Phase:              contract.PhasePreTurn,
			MonotonicSeq:       seq,
			ObservedAt:         now.Add(time.Duration(seq) * time.Second),
			BootElapsed:        time.Duration(seq) * time.Second,
			MissingHook:        missingHook,
		}
	}
	if res, err := store.ObserveTurnEvent(ctx, mkTurnEv("e1", 1, false)); err != nil || res.GapDetected {
		t.Fatalf("ObserveTurnEvent e1: res=%+v err=%v", res, err)
	}
	if res, err := store.ObserveTurnEvent(ctx, mkTurnEv("e1", 1, false)); err != nil || !res.Duplicate {
		t.Fatalf("ObserveTurnEvent dup: res=%+v err=%v", res, err)
	}
	if res, err := store.ObserveTurnEvent(ctx, mkTurnEv("e4", 4, true)); err != nil || !res.GapDetected || res.MissingCount != 2 {
		t.Fatalf("ObserveTurnEvent gap: res=%+v err=%v", res, err)
	}
	if res, err := store.ObserveTurnEvent(ctx, mkTurnEv("e2", 2, false)); err != nil || !res.OutOfOrder {
		t.Fatalf("ObserveTurnEvent ooo: res=%+v err=%v", res, err)
	}

	// 2. Decision -> ActionResult -> Outcome -> TerminalReceipt -> PhaseLatency -> GoalLifecycle -> OperationalEvent -> PoolStatus.
	snap, batch := makeDecisionFixture(t, "dec-flow-1", now)
	if err := store.RecordDecision(ctx, snap, batch); err != nil {
		t.Fatalf("RecordDecision: %v", err)
	}
	revAfterDec := store.Revision()

	// Apply first action -> updates card pending launches & outcome summary.
	if err := store.RecordActionResult(ctx, contract.ActionResult{
		DecisionID:         batch.DecisionID,
		ActionID:           batch.Actions[0].ActionID,
		Status:             contract.ApplyApplied,
		Reason:             contract.ReasonOK,
		ReceiptRef:         "rcpt-act-1",
		PendingLaunchCount: 15,
		RecordedAt:         now.Add(100 * time.Millisecond),
	}); err != nil {
		t.Fatalf("RecordActionResult: %v", err)
	}
	// Apply observed verified outcome.
	if err := store.RecordOutcome(ctx, sampleVerifiedOutcome("out-flow-1", batch.DecisionID, now.Add(2*time.Second))); err != nil {
		t.Fatalf("RecordOutcome: %v", err)
	}
	// Record closed + quarantined terminal receipts.
	if err := store.RecordTerminalReceipt(ctx, makeValidReceipt(t, "rcpt-ok", now, contract.ExecClosed, contract.TerminationSucceeded)); err != nil {
		t.Fatalf("RecordTerminalReceipt ok: %v", err)
	}
	if err := store.RecordTerminalReceipt(ctx, makeValidReceipt(t, "rcpt-q", now, contract.ExecQuarantined, contract.TerminationQuarantined)); err != nil {
		t.Fatalf("RecordTerminalReceipt quarantined: %v", err)
	}
	// Record phase latencies (all 6).
	for i := 1; i <= 5; i++ {
		if err := store.RecordPhaseLatency(ctx, contract.PhaseLatencySample{
			FitToDecision:       time.Duration(i) * time.Millisecond,
			DecisionToStart:     time.Duration(i*10) * time.Millisecond,
			StartToUsefulResult: time.Duration(i*100) * time.Millisecond,
			ContractToRelease:   time.Duration(i*50) * time.Millisecond,
			AdmissionLatency:    time.Duration(i*5) * time.Millisecond,
			QueueDelay:          time.Duration(i*2) * time.Millisecond,
		}); err != nil {
			t.Fatalf("RecordPhaseLatency: %v", err)
		}
	}
	if err := store.RecordGoalLifecycle(ctx, GoalLifecycleSample{
		TimeToFirstUsefulProgress: 3 * time.Second,
		TimeToVerifiedCompletion:  12 * time.Second,
		VerifiedCompleted:         true,
	}); err != nil {
		t.Fatalf("RecordGoalLifecycle: %v", err)
	}
	if err := store.RecordOperationalEvent(ctx, OpEventDissent, contract.RuntimeCodex, contract.RoleVerifier, 2); err != nil {
		t.Fatalf("RecordOperationalEvent: %v", err)
	}
	if err := store.RecordPoolStatus(ctx, contract.PoolStatusSnapshot{
		PoolID:          "pool-local",
		PoolIncarnation: "inc-1",
		OwnerEpoch:      2,
		PoolRev:         9,
		Capacity: contract.PoolCapacitySnapshot{
			PoolID:          "pool-local",
			PoolIncarnation: "inc-1",
			OwnerEpoch:      2,
			Envelope:        contract.ResourceVector{CPUMilli: 16000, MemoryMiB: 32768},
			Used:            contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
			HeldUnsettled:   contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
			Free:            contract.ResourceVector{CPUMilli: 10000, MemoryMiB: 20480},
			Contention: contract.DemandPressureSummary{
				WaitingSwarmCount:  2,
				BlockedSwarmCount:  1,
				HighestWaitingBand: contract.PriorityHigh,
			},
		},
		QueuedCount:      3,
		RunningCount:     2,
		QuarantinedCount: 1,
		OldestWait:       4 * time.Second,
		LastReconcileAt:  now.Add(5 * time.Second),
	}); err != nil {
		t.Fatalf("RecordPoolStatus: %v", err)
	}

	// Verify UI API read methods.
	detail, ok := store.TurnDetail(batch.DecisionID)
	if !ok {
		t.Fatal("TurnDetail not found")
	}
	if detail.ObservedOutcomes != 1 || detail.Card.Workforce.Starting != 15 || !strings.Contains(detail.Card.OutcomeSummary, "observed 1 verified progress") {
		t.Fatalf("unexpected hydrated TurnDetail: outcomes=%d starting=%d summary=%q",
			detail.ObservedOutcomes, detail.Card.Workforce.Starting, detail.Card.OutcomeSummary)
	}

	// Delta polling with sinceSeq = revAfterDec returns updated card (seq advanced on action/outcome).
	deltaCards, latestSeq, _ := store.ListCards(revAfterDec, 10)
	if latestSeq <= revAfterDec || len(deltaCards) != 1 {
		t.Fatalf("delta cards = %d latestSeq=%d revAfterDec=%d", len(deltaCards), latestSeq, revAfterDec)
	}

	ms := store.MetricsSnapshot()
	if ms.TotalDecisions != 1 || ms.VerifiedCompletions != 2 || !ms.CompletionsPerCPUHourKnown || ms.CompletionsPerCPUHour <= 0 {
		t.Fatalf("unexpected primary metrics: %+v", ms)
	}
	if ms.Quality.QuarantinedHolds != 1 || ms.Quality.DissentCount != 2 || ms.Quality.ReservationCostTotal != 200 || ms.Quality.ReservationRefundTotal != 50 {
		t.Fatalf("unexpected quality counters: %+v", ms.Quality)
	}
	if ms.Latencies.FitToDecision.Count != 5 || ms.Latencies.FitToDecision.P50Ms != 3 || ms.Latencies.FitToDecision.P95Ms != 5 {
		t.Fatalf("unexpected FitToDecision latency stats: %+v", ms.Latencies.FitToDecision)
	}
	if len(ms.RuntimeCoverage) != 1 || !ms.RuntimeCoverage[0].CoverageGap || ms.RuntimeCoverage[0].SequenceGaps != 1 || ms.RuntimeCoverage[0].MissingEvents != 2 || ms.RuntimeCoverage[0].DuplicateEvents != 1 || ms.RuntimeCoverage[0].OutOfOrderEvents != 1 {
		t.Fatalf("unexpected RuntimeCoverage: %+v", ms.RuntimeCoverage)
	}

	poolView, hasPool := store.OperatorPoolSnapshot()
	if !hasPool || poolView.PoolLabel != "pool-local" || poolView.QuarantinedCount != 1 || poolView.OldestWaitMs != 4000 {
		t.Fatalf("unexpected OperatorPoolView: %+v has=%v", poolView, hasPool)
	}

	if err := store.AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews failed: %v", err)
	}
}

func TestStoreConcurrentRaceSafety(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)
	store := NewStore(Config{MaxTurns: 16, MaxTimelinePoints: 32, MaxMissedIntervals: 16})

	var wg sync.WaitGroup
	// Concurrent writers.
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				ts := now.Add(time.Duration(worker*100+i) * time.Millisecond)
				decID := fmt.Sprintf("dec-r-%d-%d", worker, i)
				snap, batch := makeDecisionFixture(t, decID, ts)
				_ = store.RecordDecision(ctx, snap, batch)
				_ = store.RecordActionResult(ctx, contract.ActionResult{
					DecisionID: decID,
					ActionID:   batch.Actions[0].ActionID,
					Status:     contract.ApplyApplied,
					Reason:     contract.ReasonOK,
					RecordedAt: ts,
				})
				_ = store.RecordOutcome(ctx, sampleVerifiedOutcome(fmt.Sprintf("o-%d-%d", worker, i), decID, ts))
				_ = store.RecordPhaseLatency(ctx, contract.PhaseLatencySample{
					FitToDecision:   time.Millisecond,
					DecisionToStart: 5 * time.Millisecond,
				})
			}
		}(w)
	}
	// Concurrent UI readers.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 30; i++ {
				ov := store.Overview(0, 10)
				if ov.LatestCard != nil {
					_, _ = store.TurnDetail(ov.LatestCard.DecisionID)
				}
				_, _, _ = store.Timeline(0, 10)
				_ = store.MetricsSnapshot()
				_ = store.MissedParallelismSnapshot()
				_ = store.MemoriaStatus()
			}
		}()
	}
	wg.Wait()

	if err := store.AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews after concurrent stress: %v", err)
	}
}

func TestPackageDependencyHygiene(t *testing.T) {
	// Package H must stay a clean leaf package depending ONLY on Go stdlib,
	// github.com/WillBeebe/nectere/v2/internal/turnloop/contract, its own
	// stdlib-only compiled Fari 5 subpackage
	// github.com/WillBeebe/nectere/v2/internal/turnloop/evidence/internal/evidw5,
	// and stdlib-only github.com/WillBeebe/memoria/pinned (for bounded pinned reads)
	// so Package I can wire it into server/telemetry/dag-runner without import cycles.
	allowedImports := map[string]bool{
		"github.com/WillBeebe/memoria/pinned":                                        true,
		"github.com/WillBeebe/nectere/v2/internal/turnloop/contract":                 true,
		"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence/internal/evidw5": true,
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Clean(e.Name()), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile %s: %v", e.Name(), err)
		}
		for _, imp := range f.Imports {
			path := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(path, ".") && !allowedImports[path] {
				t.Fatalf("production file %s imports disallowed external/internal package %q", e.Name(), path)
			}
		}
	}

	// Verify internal/evidw5 remains strictly stdlib-only (no dotted imports, no unsafe, no cgo).
	evidw5Dir := filepath.Join("internal", "evidw5")
	evidw5Entries, err := os.ReadDir(evidw5Dir)
	if err != nil {
		t.Fatalf("ReadDir %s: %v", evidw5Dir, err)
	}
	evidw5Checked := 0
	for _, e := range evidw5Entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		fullPath := filepath.Join(evidw5Dir, e.Name())
		f, err := parser.ParseFile(fset, fullPath, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile %s: %v", fullPath, err)
		}
		evidw5Checked++
		for _, imp := range f.Imports {
			path := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(path, ".") || path == "unsafe" || path == "C" {
				t.Fatalf("internal/evidw5 file %s imports disallowed non-stdlib/unsafe package %q", fullPath, path)
			}
		}
	}
	if evidw5Checked == 0 {
		t.Fatalf("expected at least one non-test .go file in %s", evidw5Dir)
	}
}
