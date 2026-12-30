package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/sidecarapi"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
)

func buildCleanDecisionFixtures(t *testing.T) (*evidence.Store, contract.GoldenFixtures) {
	t.Helper()
	golden, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	baseUTC := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	clk := contract.NewFakeClock(baseUTC, "boot-cards-01")
	store := evidence.NewStore(evidence.Config{
		Clock:             clk,
		ExactPackingLimit: 16,
	})
	return store, golden
}

func makeCustomTestDecision(swarmID, decisionID, policyVer string, turnSeq uint64, unknownDim contract.Dimension, obsSummary string, ts time.Time) (contract.DecisionSnapshot, contract.DecisionBatch) {
	disp := contract.EightDispositions{
		Workforce:    contract.DimensionDisposition{Dimension: contract.DimWorkforce, Status: contract.DispositionKeep, Reason: contract.ReasonNoChange, Summary: "workforce aligned"},
		Graph:        contract.DimensionDisposition{Dimension: contract.DimGraph, Status: contract.DispositionKeep, Reason: contract.ReasonNoChange, Summary: "graph steady"},
		Progress:     contract.DimensionDisposition{Dimension: contract.DimProgress, Status: contract.DispositionKeep, Reason: contract.ReasonOK, Summary: "verified progress observed"},
		Resources:    contract.DimensionDisposition{Dimension: contract.DimResources, Status: contract.DispositionKeep, Reason: contract.ReasonOK, Summary: "capacity within envelope"},
		Models:       contract.DimensionDisposition{Dimension: contract.DimModels, Status: contract.DispositionKeep, Reason: contract.ReasonNoChange, Summary: "model tiers steady"},
		Verification: contract.DimensionDisposition{Dimension: contract.DimVerification, Status: contract.DispositionKeep, Reason: contract.ReasonNoChange, Summary: "no pending review backlog"},
		Cooperation:  contract.DimensionDisposition{Dimension: contract.DimCooperation, Status: contract.DispositionKeep, Reason: contract.ReasonNoChange, Summary: "no cross-swarm dependency wait"},
		Completion:   contract.DimensionDisposition{Dimension: contract.DimCompletion, Status: contract.DispositionKeep, Reason: contract.ReasonNoChange, Summary: "work continuing"},
	}
	if unknownDim == contract.DimResources {
		disp.Resources = contract.DimensionDisposition{
			Dimension:         contract.DimResources,
			Status:            contract.DispositionUnknown,
			Reason:            contract.ReasonMissingEvidence,
			LimitingDimension: "pool_telemetry",
			Summary:           "pool headroom telemetry missing",
		}
	}

	env, err := contract.DerivePoolEnvelope("pool-cards-1", "inc-cards-1",
		contract.ResourceVector{CPUMilli: 16000, MemoryMiB: 32768},
		contract.ResourceVector{CPUMilli: 16000, MemoryMiB: 32768},
	)
	if err != nil {
		panic(err)
	}
	vocabDigest := contract.VocabularyDigest()
	snap := contract.DecisionSnapshot{
		SchemaVersion:     contract.SchemaVersion,
		VocabularyVersion: contract.VocabularyVersion,
		VocabularyDigest:  vocabDigest,
		SnapshotID:        "snap-" + decisionID,
		TriggerEventID:    "ev-" + decisionID,
		TriggerPhase:      contract.PhasePostTurn,
		ObservedAt:        ts,
		BootID:            "boot-cards-01",
		BootElapsed:       time.Duration(turnSeq) * time.Second,
		SwarmID:           swarmID,
		RootSwarmID:       swarmID,
		PlanHead:          strings.Repeat("b", 64),
		DemandRev:         turnSeq,
		WorkforceRev:      turnSeq,
		PolicyVersion:     policyVer,
		PoolRev:           turnSeq,
		Workforce: contract.WorkforceCounts{
			Desired: 2, Admitted: 2, Starting: 0, Active: 2, Parked: 0, Draining: 0, AdditionalOpenings: 4, MaxMemberSlots: 6,
		},
		Pool: contract.PoolCapacitySnapshot{
			PoolID:          "pool-cards-1",
			PoolIncarnation: "inc-cards-1",
			OwnerEpoch:      1,
			Envelope:        env.Effective,
			Used:            contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
			Free:            contract.ResourceVector{CPUMilli: 14000, MemoryMiB: 28672},
		},
		TrustedSource: true,
	}
	dig, err := snap.CanonicalDigest()
	if err != nil {
		panic(err)
	}
	explain := "zero ready unassigned work items; waiting on active turn completion"
	if obsSummary != "" {
		explain = obsSummary
	}
	batch := contract.DecisionBatch{
		SchemaVersion:        contract.SchemaVersion,
		VocabularyVersion:    contract.VocabularyVersion,
		VocabularyDigest:     vocabDigest,
		DecisionID:           decisionID,
		SnapshotID:           snap.SnapshotID,
		SnapshotDigest:       dig,
		TriggerEventID:       snap.TriggerEventID,
		SwarmID:              swarmID,
		PolicyVersion:        policyVer,
		Dispositions:         disp,
		TargetActive:         2,
		ExpectedWorkforceRev: snap.WorkforceRev,
		ExpectedDemandRev:    snap.DemandRev,
		ExpectedPlanHead:     snap.PlanHead,
		NoChangeReason:       contract.ReasonNoReadyWork,
		NoChangeExplanation:  explain,
		EvaluatedAt:          ts,
		EvaluationLatency:    time.Millisecond,
	}
	return snap, batch
}

func TestDecisionCardsProjection_FivePlusSixtyMissed350AndEightChecks(t *testing.T) {
	ctx := context.Background()
	store, golden := buildCleanDecisionFixtures(t)
	case1b := golden.FivePlusSixty.Cases[1]
	baseUTC := case1b.Snapshot.ObservedAt

	if err := store.RecordDecision(ctx, case1b.Snapshot, case1b.ExpectedDecision); err != nil {
		t.Fatalf("RecordDecision(1b): %v", err)
	}
	if err := store.RecordMissedParallelism(ctx, contract.MissedParallelismSample{
		IntervalStart:        baseUTC,
		IntervalEnd:          baseUTC.Add(10 * time.Second),
		ReadyTotal:           40,
		RunningCount:         5,
		PendingLaunchCount:   0,
		JointlyFeasibleExtra: 35,
		LatentSplitCount:     4,
	}); err != nil {
		t.Fatalf("RecordMissedParallelism(350): %v", err)
	}
	if err := store.RecordPoolStatus(ctx, contract.PoolStatusSnapshot{
		PoolID:          "pool-local-1",
		PoolIncarnation: "inc-local-1",
		OwnerEpoch:      2,
		PoolRev:         11,
		RunningCount:    5,
		StartingCount:   0,
		DrainingCount:   1,
		QueuedCount:     2,
		Capacity: contract.PoolCapacitySnapshot{
			PoolID:          "pool-local-1",
			PoolIncarnation: "inc-local-1",
			OwnerEpoch:      2,
			Envelope:        contract.ResourceVector{CPUMilli: 80000, MemoryMiB: 163840},
			Used:            contract.ResourceVector{CPUMilli: 10000, MemoryMiB: 20480},
			Free:            contract.ResourceVector{CPUMilli: 70000, MemoryMiB: 143360},
		},
	}); err != nil {
		t.Fatalf("RecordPoolStatus: %v", err)
	}

	reader := NewEvidenceTurnLoopReader(store)
	resp, err := ProjectDecisionCardsResponse(ctx, reader, DecisionCardsQueryOpts{
		SwarmID: case1b.Snapshot.SwarmID,
		Limit:   50,
	})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse: %v", err)
	}
	if !resp.Available || !resp.ReadOnly || !resp.HistoryBounded || resp.SchemaVersion != DecisionCardsSchemaVersion {
		t.Fatalf("unexpected metadata: %+v", resp)
	}
	if len(resp.Cards) != 1 || resp.LatestCard == nil {
		t.Fatalf("expected 1 card + latest_card, got %d (%v)", len(resp.Cards), resp.LatestCard)
	}
	c := resp.Cards[0]
	if c.Active != 5 || c.AdditionalOpening != 60 || c.PendingLaunches != 0 ||
		c.ReadyWorkCount != 24 || c.EligibleReviews != 6 || c.TargetActive != 30 ||
		c.Card.SplitCandidateCount != 4 || c.TotalBlockers != 5 {
		t.Fatalf("5+60 card counts mismatch: %+v", c)
	}
	if c.Card.BlockerCounts[contract.ReasonWaitingDependency] != 3 || c.Card.BlockerCounts[contract.ReasonWorkspaceConflict] != 2 {
		t.Fatalf("5+60 blockers mismatch: %+v", c.Card.BlockerCounts)
	}
	if !strings.Contains(c.WhyNotExpanded, "35 additional openings") || !strings.Contains(c.RenderedText, "5 active") || !strings.Contains(c.RenderedText, "60 additional member openings") {
		t.Fatalf("missing rendered §8.2 fields: why=%q rendered=%q", c.WhyNotExpanded, c.RenderedText)
	}
	if resp.MissedParallelism == nil || resp.MissedParallelism.TotalMissedTaskSeconds == nil || *resp.MissedParallelism.TotalMissedTaskSeconds != 350.0 {
		t.Fatalf("expected 350.0 missed task-seconds, got %+v", resp.MissedParallelism)
	}
	if resp.MissedParallelism.MaxLatentSplitCount != 4 {
		t.Fatalf("expected max_latent_split_count=4, got %d", resp.MissedParallelism.MaxLatentSplitCount)
	}
	if resp.Pool == nil || !resp.Pool.Known || resp.Pool.DrainingCount != 1 || resp.Pool.OwnerEpoch != 2 {
		t.Fatalf("pool projection mismatch: %+v", resp.Pool)
	}
	if err := evidence.AuditPublicPayload(resp); err != nil {
		t.Fatalf("AuditPublicPayload(resp): %v", err)
	}

	detResp, err := ProjectDecisionCardDetailResponse(ctx, reader, case1b.Snapshot.SwarmID, c.DecisionID)
	if err != nil {
		t.Fatalf("ProjectDecisionCardDetailResponse: %v", err)
	}
	if !detResp.ReadOnly || detResp.HasUnknownChecks || len(detResp.Detail.Dispositions) != 8 {
		t.Fatalf("detail metadata mismatch: readOnly=%v unknown=%v disps=%d", detResp.ReadOnly, detResp.HasUnknownChecks, len(detResp.Detail.Dispositions))
	}
	wantDims := contract.AllDimensions()
	for i, dim := range wantDims {
		if detResp.Detail.Dispositions[i].Dimension != dim {
			t.Fatalf("disposition[%d] = %q, want %q", i, detResp.Detail.Dispositions[i].Dimension, dim)
		}
	}
	if len(detResp.Detail.Actions) != 2 {
		t.Fatalf("expected 2 ordered actions in detail, got %d", len(detResp.Detail.Actions))
	}
}

func TestDecisionCardsProjection_UnknownVsZeroAndDisabledState(t *testing.T) {
	ctx := context.Background()

	// 1. Nil reader -> explicitly unavailable (NOT zero turns / NOT zero missed seconds).
	nilResp, err := ProjectDecisionCardsResponse(ctx, nil, DecisionCardsQueryOpts{SwarmID: "swarm-alpha"})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse(nil): %v", err)
	}
	if nilResp.Available || nilResp.UnavailableReason != "turnloop_disabled" || nilResp.MissedParallelism != nil {
		t.Fatalf("expected explicit unavailable state, got %+v", nilResp)
	}
	if _, err := ProjectDecisionCardDetailResponse(ctx, nil, "swarm-alpha", "dec-1"); !errors.Is(err, swarm.ErrTurnLoopDisabled) {
		t.Fatalf("expected ErrTurnLoopDisabled detail error for nil reader, got %v", err)
	}

	// 2. Enabled store with 0 known intervals and an unknown interval -> TotalMissedTaskSeconds == nil!
	storeUnknown, _ := buildCleanDecisionFixtures(t)
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	if err := storeUnknown.RecordMissedParallelism(ctx, contract.MissedParallelismSample{
		IntervalStart:   t0,
		IntervalEnd:     t0.Add(7 * time.Second),
		UnknownInterval: true,
	}); err != nil {
		t.Fatalf("RecordMissedParallelism(unknown): %v", err)
	}
	respUnk, err := ProjectDecisionCardsResponse(ctx, NewEvidenceTurnLoopReader(storeUnknown), DecisionCardsQueryOpts{SwarmID: "swarm-alpha"})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse(unknown): %v", err)
	}
	if !respUnk.Available || respUnk.MissedParallelism == nil {
		t.Fatalf("expected available response with missed parallelism view, got %+v", respUnk)
	}
	if respUnk.MissedParallelism.TotalMissedTaskSeconds != nil || !respUnk.MissedParallelism.HasUnknownGaps || respUnk.MissedParallelism.UnknownIntervalCount != 1 {
		t.Fatalf("expected TotalMissedTaskSeconds == nil for unknown-only gaps, got %+v", respUnk.MissedParallelism)
	}

	// 3. Enabled store with exact 0.0 missed task-seconds + DispositionUnknown card check.
	storeZero, _ := buildCleanDecisionFixtures(t)
	if err := storeZero.RecordMissedParallelism(ctx, contract.MissedParallelismSample{
		IntervalStart:        t0,
		IntervalEnd:          t0.Add(10 * time.Second),
		ReadyTotal:           10,
		RunningCount:         10,
		PendingLaunchCount:   0,
		JointlyFeasibleExtra: 0,
	}); err != nil {
		t.Fatalf("RecordMissedParallelism(zero): %v", err)
	}
	snap, batch := makeCustomTestDecision("swarm-alpha", "dec-unknown-check", "cogitamus-v5", 1, contract.DimResources, "", t0)
	if err := storeZero.RecordDecision(ctx, snap, batch); err != nil {
		t.Fatalf("RecordDecision(unknown dim): %v", err)
	}
	respZero, err := ProjectDecisionCardsResponse(ctx, NewEvidenceTurnLoopReader(storeZero), DecisionCardsQueryOpts{SwarmID: "swarm-alpha"})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse(exact zero): %v", err)
	}
	if respZero.MissedParallelism.TotalMissedTaskSeconds == nil || *respZero.MissedParallelism.TotalMissedTaskSeconds != 0.0 || respZero.MissedParallelism.HasUnknownGaps {
		t.Fatalf("expected exact 0.0 missed task-seconds with no unknown gaps, got %+v", respZero.MissedParallelism)
	}
	if len(respZero.Cards) != 1 || !respZero.Cards[0].HasUnknownChecks || len(respZero.Cards[0].UnknownDimensions) != 1 || respZero.Cards[0].UnknownDimensions[0] != contract.DimResources {
		t.Fatalf("expected Resources flagged unknown on card, got %+v", respZero.Cards)
	}
}

type leakyMockReader struct {
	revision uint64
	overview evidence.UIOverview
	detail   evidence.TurnDetail
	timeline []evidence.TimelinePoint
}

func (m *leakyMockReader) TurnLoopRevision() uint64 { return m.revision }
func (m *leakyMockReader) TurnLoopOverview(_ uint64, _ int) (evidence.UIOverview, bool) {
	return m.overview, true
}
func (m *leakyMockReader) TurnLoopCards(_ uint64, _ int) ([]evidence.CardSummary, uint64, bool, bool) {
	return m.overview.Cards, m.revision, false, true
}
func (m *leakyMockReader) TurnLoopDecisionDetail(id string) (evidence.TurnDetail, bool) {
	if id == m.detail.Card.DecisionID || id == evidence.OpaqueDecisionKey(m.detail.Card.DecisionID) {
		return m.detail, true
	}
	return evidence.TurnDetail{}, false
}
func (m *leakyMockReader) TurnLoopTimeline(_ uint64, _ int) ([]evidence.TimelinePoint, uint64, bool, bool) {
	return m.timeline, m.revision, false, true
}

func TestDecisionCardsProjection_RedactionForecastIsolationAndCrossSwarm(t *testing.T) {
	ctx := context.Background()
	store, golden := buildCleanDecisionFixtures(t)
	case1b := golden.FivePlusSixty.Cases[1]
	baseUTC := case1b.Snapshot.ObservedAt

	if err := store.RecordDecision(ctx, case1b.Snapshot, case1b.ExpectedDecision); err != nil {
		t.Fatalf("RecordDecision: %v", err)
	}
	// Predicted/forecast candidates (via IsForecast flag or forecast evidence ref)
	// must be rejected fail-closed and increment ForecastsExcluded, never entering detail outcomes.
	forecastCandErr := store.RecordOutcomeCandidate(ctx, evidence.ExportCandidate{
		IsForecast: true,
		Outcome: contract.Outcome{
			SchemaVersion:    contract.SchemaVersion,
			OutcomeID:        "out-forecast-1",
			DecisionID:       case1b.ExpectedDecision.DecisionID,
			ActionIDs:        []string{"act-1b-expand"},
			SwarmID:          case1b.Snapshot.SwarmID,
			PolicyVersion:    "cogitamus-v5",
			WorkloadClass:    contract.WorkClassTest,
			Status:           contract.OutcomeVerifiedProgress,
			VerifiedProgress: contract.ProgressDelta{AcceptedOutputs: 1},
			ForecastRef:      "pred-forecast-only",
			RecordedAt:       baseUTC.Add(5 * time.Second),
		},
	})
	if !errors.Is(forecastCandErr, evidence.ErrForecastAsObservation) {
		t.Fatalf("expected ErrForecastAsObservation for IsForecast candidate, got %v", forecastCandErr)
	}
	forecastRefErr := store.RecordOutcome(ctx, contract.Outcome{
		SchemaVersion:    contract.SchemaVersion,
		OutcomeID:        "out-forecast-ref-1",
		DecisionID:       case1b.ExpectedDecision.DecisionID,
		ActionIDs:        []string{"act-1b-expand"},
		SwarmID:          case1b.Snapshot.SwarmID,
		PolicyVersion:    "cogitamus-v5",
		WorkloadClass:    contract.WorkClassTest,
		Status:           contract.OutcomeVerifiedProgress,
		VerifiedProgress: contract.ProgressDelta{AcceptedOutputs: 1},
		EvidenceRefs:     []contract.EvidenceRef{{Kind: "forecast", RefID: "sim-next-turn"}},
		RecordedAt:       baseUTC.Add(5 * time.Second),
	})
	if !errors.Is(forecastRefErr, evidence.ErrForecastAsObservation) {
		t.Fatalf("expected ErrForecastAsObservation for forecast EvidenceRef, got %v", forecastRefErr)
	}

	// Held-out trace increments HeldOutExcluded without leaking into Memoria export.
	if err := store.RecordOutcomeCandidate(ctx, evidence.ExportCandidate{
		IsHeldOut: true,
		Outcome: contract.Outcome{
			SchemaVersion:    contract.SchemaVersion,
			OutcomeID:        "out-heldout-1",
			DecisionID:       case1b.ExpectedDecision.DecisionID,
			ActionIDs:        []string{"act-1b-expand"},
			SwarmID:          case1b.Snapshot.SwarmID,
			PolicyVersion:    "cogitamus-v5",
			WorkloadClass:    contract.WorkClassTest,
			Status:           contract.OutcomeVerifiedProgress,
			VerifiedProgress: contract.ProgressDelta{VerifiedCheckpoints: 2},
			RecordedAt:       baseUTC.Add(6 * time.Second),
		},
	}); err != nil {
		t.Fatalf("RecordOutcomeCandidate(heldout): %v", err)
	}

	// Genuine verified observation carrying an optional ForecastRef and unchosen
	// alternatives is accepted into observed outcomes while stripping forecast/alternative metadata.
	if err := store.RecordOutcome(ctx, contract.Outcome{
		SchemaVersion:        contract.SchemaVersion,
		OutcomeID:            "out-observed-1",
		DecisionID:           case1b.ExpectedDecision.DecisionID,
		ActionIDs:            []string{"act-1b-expand"},
		SwarmID:              case1b.Snapshot.SwarmID,
		PolicyVersion:        "cogitamus-v5",
		WorkloadClass:        contract.WorkClassTest,
		Status:               contract.OutcomeVerifiedProgress,
		VerifiedProgress:     contract.ProgressDelta{AcceptedOutputs: 1},
		ForecastRef:          "pred-linked-forecast-private",
		UnchosenAlternatives: []string{"alt-unchosen-scale-60"},
		EvidenceRefs:         []contract.EvidenceRef{{Kind: "artifact", RefID: "art-obs-1", Digest: strings.Repeat("a", 64)}},
		RecordedAt:           baseUTC.Add(7 * time.Second),
	}); err != nil {
		t.Fatalf("RecordOutcome(observed with optional ForecastRef): %v", err)
	}

	reader := NewEvidenceTurnLoopReader(store)
	resp, err := ProjectDecisionCardsResponse(ctx, reader, DecisionCardsQueryOpts{SwarmID: case1b.Snapshot.SwarmID})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse: %v", err)
	}
	if resp.ForecastsExcluded != 2 || resp.HeldOutExcluded != 1 {
		t.Fatalf("expected forecasts_excluded=2 and held_out_excluded=1, got %+v", resp)
	}
	memStatus := store.MemoriaStatus()
	if memStatus.BufferedVerified != 1 || memStatus.HeldOutExcluded != 1 || memStatus.ForecastsRejected != 2 {
		t.Fatalf("unexpected Memoria buffer counts: %+v", memStatus)
	}
	det, err := ProjectDecisionCardDetailResponse(ctx, reader, case1b.Snapshot.SwarmID, case1b.ExpectedDecision.DecisionID)
	if err != nil {
		t.Fatalf("ProjectDecisionCardDetailResponse: %v", err)
	}
	if det.Detail.ForecastsExcluded != 2 || det.Detail.ObservedOutcomes != 2 {
		t.Fatalf("expected detail forecasts_excluded=2 observed_outcomes=2, got forecasts=%d observed=%d", det.Detail.ForecastsExcluded, det.Detail.ObservedOutcomes)
	}
	var sawObserved bool
	for _, o := range det.Detail.Outcomes {
		if !o.ForecastSeparated || o.OutcomeID == "out-forecast-1" || o.OutcomeID == "out-forecast-ref-1" {
			t.Fatalf("predicted outcome leaked into observed stream: %+v", o)
		}
		if o.OutcomeID == "out-observed-1" {
			sawObserved = true
		}
	}
	if !sawObserved {
		t.Fatalf("expected verified observation out-observed-1 in detail outcomes, got %+v", det.Detail.Outcomes)
	}
	for _, payload := range []any{resp, det} {
		rawPayload, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("Marshal projection payload: %v", err)
		}
		for _, forbidden := range []string{
			"out-forecast-1",
			"out-forecast-ref-1",
			"pred-forecast-only",
			"sim-next-turn",
			"pred-linked-forecast-private",
			"alt-unchosen-scale-60",
		} {
			if strings.Contains(string(rawPayload), forbidden) {
				t.Fatalf("forecast/alternative metadata %q leaked into projection payload: %s", forbidden, rawPayload)
			}
		}
	}

	// Cross-swarm cohort isolation: foreign swarm must see 0 cards, 0 timeline points,
	// 0 retained/excluded counts, unknown missed parallelism, and 404 on detail.
	foreignResp, err := ProjectDecisionCardsResponse(ctx, reader, DecisionCardsQueryOpts{SwarmID: "foreign-swarm"})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse(foreign): %v", err)
	}
	if len(foreignResp.Cards) != 0 || foreignResp.LatestCard != nil || len(foreignResp.Timeline) != 0 ||
		foreignResp.RetainedTurnCount != 0 || foreignResp.ForecastsExcluded != 0 || foreignResp.HeldOutExcluded != 0 ||
		foreignResp.MissedParallelism == nil || foreignResp.MissedParallelism.TotalMissedTaskSeconds != nil {
		t.Fatalf("cross-swarm leak detected: %+v", foreignResp)
	}
	if _, err := ProjectDecisionCardDetailResponse(ctx, reader, "foreign-swarm", case1b.ExpectedDecision.DecisionID); !errors.Is(err, errDecisionCardNotFound) {
		t.Fatalf("expected errDecisionCardNotFound for foreign swarm, got %v", err)
	}

	// Defense-in-depth canary: pass dirty strings through leakyMockReader and verify sanitization + audit pass.
	dirtyCard := *case1b.ExpectedCard
	dirtyCard.DecisionID = "dec-leaky-1"
	dirtyCard.OutcomeSummary = "email alice@example.com path /home/user/secret.go win C:\\Users\\example\\key.pem uuid 550e8400-e29b-41d4-a716-446655440000"
	dirtyCard.UnusedSlotsExplanation = "swm-20261220-deadbeef conv:priv-1 prompt: hidden transcript: secret Bearer abcdefghijklmnop"
	leaky := &leakyMockReader{
		revision: 9,
		overview: evidence.UIOverview{
			SchemaVersion:   contract.SchemaVersion,
			Revision:        9,
			RetainedTurnCap: 10,
			Cards: []evidence.CardSummary{{
				Seq: 9, DecisionID: dirtyCard.DecisionID, TurnSequence: 9, Phase: dirtyCard.Phase,
				PolicyVersion: "cogitamus-v5", OutcomeSummary: dirtyCard.OutcomeSummary, EvaluatedAt: baseUTC, Card: dirtyCard,
			}},
		},
		detail: evidence.TurnDetail{
			Seq: 9, EvaluatedAt: baseUTC, Card: dirtyCard,
			WhyNotExpanded: dirtyCard.UnusedSlotsExplanation,
			RenderedText:   "line with /var/log/priv.log\nprompt: raw text",
			SwarmCohort:    evidence.OpaqueSwarmKey("swarm-alpha"),
		},
	}
	cleanResp, err := ProjectDecisionCardsResponse(ctx, leaky, DecisionCardsQueryOpts{SwarmID: "swarm-alpha"})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse(leaky): %v", err)
	}
	rawJSON, _ := json.Marshal(cleanResp)
	for _, forbidden := range []string{"alice@example.com", "/home/user", `C:\Users`, "550e8400", "swm-20261220", "conv:priv-1", "prompt:", "transcript:", "abcdefghijklmnop", "/var/log"} {
		if strings.Contains(string(rawJSON), forbidden) {
			t.Fatalf("sensitive string %q leaked into sanitized response: %s", forbidden, rawJSON)
		}
	}
}

func TestDecisionCardsProjection_MultiSwarmStarvationAndCohortTimelineIsolation(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	store := evidence.NewStore(evidence.Config{
		Clock:             contract.NewFakeClock(t0, "boot-multi"),
		MaxTurns:          128,
		MaxTimelinePoints: 128,
	})

	snapA, batchA := makeCustomTestDecision("swarm-a", "dec-a-01", "cogitamus-v5", 1, "", "swarm A initial decision", t0.Add(time.Second))
	if err := store.RecordDecision(ctx, snapA, batchA); err != nil {
		t.Fatalf("RecordDecision(swarm-a): %v", err)
	}
	// Sibling swarm-b emits 55 turns (> defaultDecisionCardsLimit 50) after swarm-a.
	for i := 1; i <= 55; i++ {
		snapB, batchB := makeCustomTestDecision("swarm-b", fmt.Sprintf("dec-b-%02d", i), "cogitamus-v5", uint64(i), "", fmt.Sprintf("swarm B turn %d", i), t0.Add(time.Duration(i+1)*time.Second))
		if err := store.RecordDecision(ctx, snapB, batchB); err != nil {
			t.Fatalf("RecordDecision(swarm-b %d): %v", i, err)
		}
	}

	reader := NewEvidenceTurnLoopReader(store)

	// Query swarm-a with limit=50: must NOT be starved by 55 newer swarm-b turns.
	respA, err := ProjectDecisionCardsResponse(ctx, reader, DecisionCardsQueryOpts{
		SwarmID: "swarm-a",
		Limit:   50,
	})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse(swarm-a): %v", err)
	}
	if len(respA.Cards) != 1 || respA.Cards[0].DecisionID != "dec-a-01" {
		t.Fatalf("swarm-a starved by sibling swarm: cards=%+v", respA.Cards)
	}
	if respA.LatestCard == nil || respA.LatestCard.DecisionID != "dec-a-01" {
		t.Fatalf("swarm-a latest_card mismatch: %+v", respA.LatestCard)
	}
	if respA.DeltaTruncated || respA.RetainedTurnCount != 1 {
		t.Fatalf("swarm-a metadata leak: trunc=%v retained=%d", respA.DeltaTruncated, respA.RetainedTurnCount)
	}
	if len(respA.Timeline) != 1 || respA.Timeline[0].Seq != respA.Cards[0].Seq {
		t.Fatalf("swarm-a timeline not cohort-scoped: %+v", respA.Timeline)
	}

	// Query swarm-b: bounded to newest 50 cards, default timeline limit (64) keeps all 55 swarm-b points untruncated.
	respB, err := ProjectDecisionCardsResponse(ctx, reader, DecisionCardsQueryOpts{
		SwarmID: "swarm-b",
		Limit:   50,
	})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse(swarm-b): %v", err)
	}
	if len(respB.Cards) != 50 || !respB.DeltaTruncated || respB.RetainedTurnCount != 55 || len(respB.Timeline) != 55 || respB.TimelineTruncated {
		t.Fatalf("swarm-b counts mismatch: cards=%d trunc=%v retained=%d tl=%d tlTrunc=%v", len(respB.Cards), respB.DeltaTruncated, respB.RetainedTurnCount, len(respB.Timeline), respB.TimelineTruncated)
	}
	for _, pt := range respB.Timeline {
		if pt.Seq == respA.Cards[0].Seq {
			t.Fatalf("swarm-a seq %d leaked into swarm-b timeline", pt.Seq)
		}
	}

	// Explicit TimelineLimit < 55 slices cohort timeline and sets TimelineTruncated=true.
	respBTl, err := ProjectDecisionCardsResponse(ctx, reader, DecisionCardsQueryOpts{
		SwarmID:       "swarm-b",
		Limit:         50,
		TimelineLimit: 50,
	})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse(swarm-b timeline cap): %v", err)
	}
	if len(respBTl.Timeline) != 50 || !respBTl.TimelineTruncated {
		t.Fatalf("swarm-b explicit timeline cap mismatch: tl=%d tlTrunc=%v", len(respBTl.Timeline), respBTl.TimelineTruncated)
	}
	for _, pt := range respBTl.Timeline {
		if pt.Seq == respA.Cards[0].Seq {
			t.Fatalf("swarm-a seq %d leaked into clamped swarm-b timeline", pt.Seq)
		}
	}

	// Delta poll after swarm-a's seq: swarm-b turns must not leak into swarm-a timeline.
	deltaA, err := ProjectDecisionCardsResponse(ctx, reader, DecisionCardsQueryOpts{
		SwarmID:  "swarm-a",
		SinceSeq: respA.Cards[0].Seq,
		Limit:    50,
	})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse(swarm-a delta): %v", err)
	}
	if len(deltaA.Cards) != 0 || len(deltaA.Timeline) != 0 || deltaA.RetainedTurnCount != 1 || deltaA.LatestCard == nil || deltaA.LatestCard.DecisionID != "dec-a-01" {
		t.Fatalf("swarm-a delta leak: %+v", deltaA)
	}

	// Empty unrelated swarm must see zero cards and zero timeline points.
	emptyResp, err := ProjectDecisionCardsResponse(ctx, reader, DecisionCardsQueryOpts{SwarmID: "swarm-empty", Limit: 50})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse(swarm-empty): %v", err)
	}
	if len(emptyResp.Cards) != 0 || len(emptyResp.Timeline) != 0 || emptyResp.RetainedTurnCount != 0 || emptyResp.LatestCard != nil {
		t.Fatalf("empty swarm received sibling data: %+v", emptyResp)
	}
}

func TestDecisionCardsProjection_BoundedHistoryDeltaAndTruncation(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	store := evidence.NewStore(evidence.Config{
		Clock:             contract.NewFakeClock(t0, "boot-bound"),
		MaxTurns:          4,
		MaxTimelinePoints: 4,
	})
	for i := 1; i <= 7; i++ {
		snap, batch := makeCustomTestDecision("swarm-bound", fmt.Sprintf("dec-b-%02d", i), "cogitamus-v5", uint64(i), "", "", t0.Add(time.Duration(i)*time.Second))
		if err := store.RecordDecision(ctx, snap, batch); err != nil {
			t.Fatalf("RecordDecision(%d): %v", i, err)
		}
	}
	reader := NewEvidenceTurnLoopReader(store)

	// Limit clamping + bounded retention verification.
	resp, err := ProjectDecisionCardsResponse(ctx, reader, DecisionCardsQueryOpts{
		SwarmID:       "swarm-bound",
		Limit:         9999,
		TimelineLimit: 9999,
	})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse: %v", err)
	}
	if resp.HistoryLimit != maxDecisionCardsLimit || !resp.HistoryBounded {
		t.Fatalf("expected history_limit clamped to %d, got %d", maxDecisionCardsLimit, resp.HistoryLimit)
	}
	if resp.RetainedTurnCount != 4 || resp.EvictedTurnCount != 3 || len(resp.Cards) != 4 {
		t.Fatalf("expected 4 retained / 3 evicted, got retained=%d evicted=%d cards=%d", resp.RetainedTurnCount, resp.EvictedTurnCount, len(resp.Cards))
	}

	// Delta query for old evicted seq signals delta_truncated.
	deltaResp, err := ProjectDecisionCardsResponse(ctx, reader, DecisionCardsQueryOpts{
		SwarmID:  "swarm-bound",
		SinceSeq: 1,
		Limit:    2,
	})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse(delta): %v", err)
	}
	if !deltaResp.DeltaTruncated || len(deltaResp.Cards) > 2 {
		t.Fatalf("expected delta_truncated=true and <=2 cards, got trunc=%v len=%d", deltaResp.DeltaTruncated, len(deltaResp.Cards))
	}
}

func TestDecisionCardsProjection_VisibilityBoundaryPreAndPost(t *testing.T) {
	ctx := context.Background()
	store, golden := buildCleanDecisionFixtures(t)
	case1b := golden.FivePlusSixty.Cases[1]
	if err := store.RecordDecision(ctx, case1b.Snapshot, case1b.ExpectedDecision); err != nil {
		t.Fatalf("RecordDecision: %v", err)
	}
	reader := NewEvidenceTurnLoopReader(store)
	opts := DecisionCardsQueryOpts{SwarmID: case1b.Snapshot.SwarmID, Limit: 20}

	// Side A: interrupt strictly before visibility / audit gate.
	sentinelPre := errors.New("injected pre-visibility interrupt")
	preResp, err := projectDecisionCardsWithHooks(ctx, reader, opts, &decisionCardsHooks{
		beforeVisibility: func() error { return sentinelPre },
	})
	if !errors.Is(err, sentinelPre) || preResp.Available || len(preResp.Cards) != 0 {
		t.Fatalf("pre-visibility interrupt must fail cleanly with zero response, got resp=%+v err=%v", preResp, err)
	}

	// Side B: interrupt strictly after audit gate before HTTP/JSON encode commit.
	sentinelPost := errors.New("injected post-audit before-encode interrupt")
	postResp, err := projectDecisionCardsWithHooks(ctx, reader, opts, &decisionCardsHooks{
		afterAuditBeforeEncode: func() error { return sentinelPost },
	})
	if !errors.Is(err, sentinelPost) || postResp.Available || len(postResp.Cards) != 0 {
		t.Fatalf("post-audit interrupt must not release unencoded payload, got resp=%+v err=%v", postResp, err)
	}

	// Clean retry converges deterministically to one consistent audited response.
	clean1, err := ProjectDecisionCardsResponse(ctx, reader, opts)
	if err != nil {
		t.Fatalf("clean retry 1: %v", err)
	}
	clean2, err := ProjectDecisionCardsResponse(ctx, reader, opts)
	if err != nil {
		t.Fatalf("clean retry 2: %v", err)
	}
	b1, _ := json.Marshal(clean1)
	b2, _ := json.Marshal(clean2)
	if !bytes.Equal(b1, b2) {
		t.Fatalf("retry convergence mismatch:\n1: %s\n2: %s", b1, b2)
	}
}

func TestDecisionCardsHandlers_HTTPMethodsETagAuthAndLiveTurnLoop(t *testing.T) {
	iss, err := execauth.NewIssuer("decision-cards-exec-key-test-0123456")
	srvMust(t, err)

	h := newServerTestHarness(t, true, func(cfg *Config) {
		cfg.Token = "sidecar-tok-cards"
		cfg.MCP = &mcp.Executor{ExecAuth: iss, Token: cfg.Token}
	})
	h.Swarms.SetExecAuthIssuer(iss)
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title:             "Decision Cards Canary",
		GoalPurpose:       "Verify read-only HTTP handlers, ETag, and zero wakes",
		CoordinatorConvID: "conv-dc-coord",
	})

	// Mount local test mux until Package I wires these exact paths into (*Server).routes().
	mux := http.NewServeMux()
	mux.HandleFunc("/api/swarms/{id}/decision-cards", h.Srv.auth(h.Srv.handleSwarmDecisionCards))
	mux.HandleFunc("/api/swarms/{id}/decision-cards/{decision_id}", h.Srv.auth(h.Srv.handleSwarmDecisionCardDetail))

	reqWithTok := func(method, target, tok string, hdrs map[string]string) *httptest.ResponseRecorder {
		req, _ := http.NewRequest(method, target, nil)
		if tok != "" {
			req.Header.Set("X-Sidecar-Token", tok)
		}
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}

	listPath := "/api/swarms/" + snap.SwarmID + "/decision-cards"

	// Unauthenticated -> 401; non-GET/HEAD -> 405; invalid limit -> 400.
	if rec := reqWithTok(http.MethodGet, listPath, "", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 unauthenticated, got %d", rec.Code)
	}
	if rec := reqWithTok(http.MethodPost, listPath, h.Token, nil); rec.Code != http.StatusMethodNotAllowed || rec.Header().Get("Allow") != "GET, HEAD" {
		t.Fatalf("expected 405 Allow GET, HEAD, got %d allow=%q", rec.Code, rec.Header().Get("Allow"))
	}
	if rec := reqWithTok(http.MethodGet, listPath+"?limit=bad", h.Token, nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 bad limit, got %d", rec.Code)
	}

	// Restricted exec context must be rejected fail-closed with 403.
	execReq, _ := http.NewRequest(http.MethodGet, listPath, nil)
	execReq.SetPathValue("id", snap.SwarmID)
	execReq = sidecarapi.WithExecContext(execReq, verifiedExecContext{
		Claims: execauth.Claims{SwarmID: snap.SwarmID, MemberName: "w1"},
	})
	execRec := httptest.NewRecorder()
	h.Srv.handleSwarmDecisionCards(execRec, execReq)
	if execRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for restricted exec context, got %d", execRec.Code)
	}

	// Disabled turn-loop -> 200 Available:false (with honest coverage matrix + ETag + 304 + HEAD).
	recDisabled := reqWithTok(http.MethodGet, listPath, h.Token, nil)
	if recDisabled.Code != http.StatusOK {
		t.Fatalf("expected 200 disabled state, got %d: %s", recDisabled.Code, recDisabled.Body.String())
	}
	var disabledPayload DecisionCardsResponse
	srvMust(t, json.Unmarshal(recDisabled.Body.Bytes(), &disabledPayload))
	if disabledPayload.Available || !disabledPayload.ReadOnly || disabledPayload.UnavailableReason != "turnloop_disabled" || len(disabledPayload.CoverageGaps) == 0 {
		t.Fatalf("unexpected disabled payload: %+v", disabledPayload)
	}
	etag := recDisabled.Header().Get("ETag")
	if etag == "" {
		t.Fatal("expected ETag header")
	}
	if rec304 := reqWithTok(http.MethodGet, listPath, h.Token, map[string]string{"If-None-Match": etag}); rec304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified, got %d", rec304.Code)
	}
	if recHead := reqWithTok(http.MethodHead, listPath, h.Token, nil); recHead.Code != http.StatusOK || recHead.Body.Len() != 0 || recHead.Header().Get("X-Uncompressed-Bytes") == "" {
		t.Fatalf("HEAD response mismatch: code=%d len=%d hdr=%q", recHead.Code, recHead.Body.Len(), recHead.Header().Get("X-Uncompressed-Bytes"))
	}
	if recDetDis := reqWithTok(http.MethodGet, listPath+"/dec-missing", h.Token, nil); recDetDis.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 detail when turnloop disabled, got %d", recDetDis.Code)
	}

	// Enable turn-loop on Manager and verify live read + detail + 400/404 + zero extra LLM calls.
	baseUTC := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	clk := contract.NewFakeClock(baseUTC, "boot-live-cards")
	_, err = h.Swarms.EnableTurnLoop(context.Background(), swarm.TurnLoopConfig{
		DBPath:           filepath.Join(h.DataDir, "tl-cards.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
	})
	srvMust(t, err)

	evStore := h.Swarms.TurnLoopEvidence()
	snapTurn, batchTurn := makeCustomTestDecision(snap.SwarmID, "dec-live-1", "cogitamus-v5", 1, "", "live test check", baseUTC.Add(time.Second))
	srvMust(t, evStore.RecordDecision(context.Background(), snapTurn, batchTurn))

	recEnabled := reqWithTok(http.MethodGet, listPath, h.Token, nil)
	if recEnabled.Code != http.StatusOK {
		t.Fatalf("expected 200 enabled list, got %d: %s", recEnabled.Code, recEnabled.Body.String())
	}
	var enabledPayload DecisionCardsResponse
	srvMust(t, json.Unmarshal(recEnabled.Body.Bytes(), &enabledPayload))
	if !enabledPayload.Available || len(enabledPayload.Cards) != 1 || enabledPayload.Cards[0].DecisionID != "dec-live-1" {
		t.Fatalf("expected 1 live card dec-live-1, got %+v", enabledPayload)
	}

	recDet := reqWithTok(http.MethodGet, listPath+"/dec-live-1", h.Token, nil)
	if recDet.Code != http.StatusOK {
		t.Fatalf("expected 200 detail, got %d: %s", recDet.Code, recDet.Body.String())
	}
	var detPayload DecisionCardDetailResponse
	srvMust(t, json.Unmarshal(recDet.Body.Bytes(), &detPayload))
	if !detPayload.ReadOnly || detPayload.Detail.Card.DecisionID != "dec-live-1" || len(detPayload.Detail.Dispositions) != 8 {
		t.Fatalf("unexpected live detail payload: %+v", detPayload)
	}
	if recMiss := reqWithTok(http.MethodGet, listPath+"/no-such-card", h.Token, nil); recMiss.Code != http.StatusNotFound {
		t.Fatalf("expected 404 missing card, got %d", recMiss.Code)
	}
	if recBad := reqWithTok(http.MethodGet, listPath+"/bad..id", h.Token, nil); recBad.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 invalid decision_id, got %d", recBad.Code)
	}

	if stats, ok := h.Swarms.TurnLoopStats(); !ok || stats.ExtraInferenceCalls != 0 {
		t.Fatalf("read-only endpoints must incur 0 extra inference calls, got ok=%v stats=%+v", ok, stats)
	}
}

func TestDecisionCardsProjection_DeliberationBlockerOverlayAndStarterMemoria(t *testing.T) {
	ctx := context.Background()
	store, _ := buildCleanDecisionFixtures(t)
	baseUTC := time.Date(2026, 12, 20, 12, 30, 0, 0, time.UTC)

	// Record redacted Starter Memoria status into evidence.Store.
	validDigest := strings.Repeat("a", 64)
	validPayload := strings.Repeat("b", 64)
	_, err := store.RecordStarterMemoriaStatus(ctx, evidence.StarterMemoriaStatus{
		ObservedAt:           baseUTC,
		SchemaVersion:        "nectere/starter-memoria/v1",
		BundleVersion:        "v1",
		Source:               "embedded-pinned",
		LocalRoom:            "duration-v1",
		StarterBundleSHA256:  validDigest,
		StarterPayloadSHA256: validPayload,
		AdvisoryMode:         "starter_active",
		Detail:               "verified starter memoria active",
		LocalEvidenceCount:   4,
		RequestedPriorWeight: 12.0,
		EffectivePriorWeight: 10.5,
		LocalTakeoverDecay:   0.72,
		ShiftGuardFactor:     0.95,
		Pinned:               true,
		Usable:               true,
		UsedStarter:          true,
		ShiftDecayEnabled:    true,
		Specialists: []evidence.StarterSpecialistStatus{{
			Specialist:           "duration",
			AdvisoryMode:         "starter_active",
			LocalEvidenceCount:   4,
			RequestedPriorWeight: 12.0,
			EffectivePriorWeight: 10.5,
			UsedStarter:          true,
		}},
	})
	if err != nil {
		t.Fatalf("RecordStarterMemoriaStatus: %v", err)
	}

	// Build a decision carrying DeliberationSummary, BlockerOverlay alongside DispositionUnknown,
	// and a ZeroClaimNoOp wake action with typed PairRejection (including unsafe text to verify redaction).
	snap, batch := makeCustomTestDecision("swm-cards-ar-1", "dec-ar-1", "cogitamus-deliberative/v1", 1, "", "deliberative challenge check", baseUTC)
	batch.Dispositions.Progress = contract.DimensionDisposition{
		Dimension: contract.DimProgress,
		Status:    contract.DispositionUnknown,
		Reason:    contract.ReasonMissingEvidence,
		Summary:   "progress unknown due to scoped coverage gap while explicit blocker observed",
		BlockerOverlay: &contract.BlockerOverlay{
			Blocker:            contract.BlockerPermission,
			Reason:             contract.ReasonWaitingInput,
			MissingFactRef:     "permission-gate-1",
			ScopedCoverageGap:  true,
			EventCoverageKnown: false,
		},
	}
	batch.Deliberation = &contract.DeliberationSummary{
		Depth:            2,
		TriggeredBy:      "challenge_prior_zero_claim",
		StoppedBecause:   "stop_converged",
		ChallengeChanged: true,
		Passes: []contract.DeliberationPassTrace{
			{PassIndex: 1, QuestionKind: "propose", CandidateHash: strings.Repeat("c", 64), LatencyNs: int64(250 * time.Microsecond)},
			{PassIndex: 2, QuestionKind: "eligibility_probe", NewEvidenceRef: "probe-zero-claim", CandidateHash: strings.Repeat("d", 64), StopReason: "stop_converged", ChangedAction: true, LatencyNs: int64(400 * time.Microsecond)},
		},
	}
	batch.Actions = []contract.Action{{
		ActionID:      "act-wake-1",
		Kind:          contract.ActionWakeMember,
		Dimension:     contract.DimWorkforce,
		AuthorityMode: contract.AuthorityAutoApply,
		Reason:        contract.ReasonOK,
		Params:        contract.ActionParams{AssignTaskNames: []string{"t1"}, ReuseIdleCount: 1},
	}}
	if err := store.RecordDecision(ctx, snap, batch); err != nil {
		t.Fatalf("RecordDecision: %v", err)
	}
	if err := store.RecordActionResult(ctx, contract.ActionResult{
		DecisionID:         "dec-ar-1",
		ActionID:           "act-wake-1",
		Status:             contract.ApplyApplied,
		Reason:             contract.ReasonNoChange,
		ReceiptRef:         "assign-idle:0:noop",
		ActualClaimedCount: contract.ClaimCountPtr(0),
		ZeroClaimNoOp:      true,
		RejectionReasons: []contract.PairRejection{{
			TaskName:   "t1",
			MemberName: "w1",
			Reason:     contract.EligibilityRejectAgentMismatch,
			Detail:     "worker agent mismatch",
		}},
		RecordedAt: baseUTC.Add(time.Second),
	}); err != nil {
		t.Fatalf("RecordActionResult: %v", err)
	}

	// Add a foreign swarm turn to confirm cross-swarm DeliberationMetrics isolation.
	snapForeign, batchForeign := makeCustomTestDecision("swm-cards-foreign-2", "dec-foreign-1", "cogitamus-deliberative/v1", 1, "", "foreign check", baseUTC.Add(2*time.Second))
	batchForeign.Deliberation = &contract.DeliberationSummary{
		Depth:          1,
		TriggeredBy:    "single_pass",
		StoppedBecause: "single_pass",
		Passes:         []contract.DeliberationPassTrace{{PassIndex: 1, QuestionKind: "propose", CandidateHash: strings.Repeat("e", 64)}},
	}
	if err := store.RecordDecision(ctx, snapForeign, batchForeign); err != nil {
		t.Fatalf("RecordDecision(foreign): %v", err)
	}

	reader := NewEvidenceTurnLoopReader(store)
	listResp, err := ProjectDecisionCardsResponse(ctx, reader, DecisionCardsQueryOpts{SwarmID: "swm-cards-ar-1"})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse: %v", err)
	}
	if len(listResp.Cards) != 1 {
		t.Fatalf("expected 1 cohort card, got %d", len(listResp.Cards))
	}
	card := listResp.Cards[0]
	if card.DeliberationDepth != 2 || !card.ChallengeChanged || card.Deliberation == nil || len(card.Deliberation.Passes) != 2 {
		t.Fatalf("expected surfaced redacted deliberation on list item, got %+v", card)
	}
	if !card.HasBlockerOverlay || card.BlockerOverlays[contract.DimProgress] == nil || card.BlockerOverlays[contract.DimProgress].Blocker != contract.BlockerPermission {
		t.Fatalf("expected surfaced BlockerOverlay on Progress, got %+v", card.BlockerOverlays)
	}
	if card.Card.Dispositions.Progress.Status != contract.DispositionUnknown || card.Card.Dispositions.Progress.BlockerOverlay == nil {
		t.Fatalf("expected DispositionUnknown preserved alongside BlockerOverlay, got %+v", card.Card.Dispositions.Progress)
	}
	if card.ZeroClaimNoOpCount != 1 {
		t.Fatalf("expected ZeroClaimNoOpCount=1, got %d", card.ZeroClaimNoOpCount)
	}
	if listResp.StarterMemoria == nil || !listResp.StarterMemoria.UsedStarter || listResp.StarterMemoria.StarterBundleSHA256 != validDigest {
		t.Fatalf("expected surfaced redacted StarterMemoria on list response, got %+v", listResp.StarterMemoria)
	}
	if listResp.DeliberationMetrics == nil || listResp.DeliberationMetrics.DeliberationTotal != 1 || listResp.DeliberationMetrics.DeliberationChallenged != 1 {
		t.Fatalf("expected cohort-isolated DeliberationMetrics (total=1, challenged=1), got %+v", listResp.DeliberationMetrics)
	}

	// Verify lazy detail projection surfaces Deliberation, BlockerOverlay, ZeroClaimNoOp, RejectionReasons, and StarterMemoria.
	detResp, err := ProjectDecisionCardDetailResponse(ctx, reader, "swm-cards-ar-1", "dec-ar-1")
	if err != nil {
		t.Fatalf("ProjectDecisionCardDetailResponse: %v", err)
	}
	if detResp.Detail.Deliberation == nil || detResp.Detail.Deliberation.Depth != 2 || detResp.Detail.Deliberation.Passes[0].CandidateDigest != strings.Repeat("c", 64) {
		t.Fatalf("detail missing redacted Deliberation: %+v", detResp.Detail.Deliberation)
	}
	if detResp.Detail.StarterMemoria == nil || detResp.Detail.StarterMemoria.StarterBundleSHA256 != validDigest {
		t.Fatalf("detail missing redacted StarterMemoria: %+v", detResp.Detail.StarterMemoria)
	}
	if detResp.Detail.Dispositions[2].BlockerOverlay == nil || detResp.Detail.Dispositions[2].BlockerOverlay.Blocker != contract.BlockerPermission {
		t.Fatalf("detail missing Progress BlockerOverlay: %+v", detResp.Detail.Dispositions[2])
	}
	if len(detResp.Detail.Actions) != 1 || !detResp.Detail.Actions[0].ZeroClaimNoOp || detResp.Detail.Actions[0].ActualClaimedCount == nil || *detResp.Detail.Actions[0].ActualClaimedCount != 0 || len(detResp.Detail.Actions[0].RejectionReasons) != 1 {
		t.Fatalf("detail missing ZeroClaimNoOp/RejectionReasons on action: %+v", detResp.Detail.Actions)
	}
	if err := evidence.AuditPublicPayload(listResp); err != nil {
		t.Fatalf("list response failed public audit: %v", err)
	}
	if err := evidence.AuditPublicPayload(detResp); err != nil {
		t.Fatalf("detail response failed public audit: %v", err)
	}
}

func TestDecisionCardsCogitoOverlayRedacted(t *testing.T) {
	prevTaper := modeltaper.Active()
	t.Cleanup(func() {
		if prevTaper != nil {
			modeltaper.SetActive(prevTaper)
		}
	})

	dir := t.TempDir()
	t.Setenv("NECTERE_COGITO_TRUST_PUBKEY", strings.Repeat("ab", 32))
	t.Setenv("NECTERE_COGITO_OVERLAY", filepath.Join(dir, "secret-overlay.json"))
	t.Setenv(decisions.EnvReworkV2Mode, "shadow")
	t.Setenv(decisions.EnvEvidenceCriticMode, "off")

	resp, err := ProjectDecisionCardsResponse(context.Background(), nil, DecisionCardsQueryOpts{SwarmID: "swm-cards-cogito-1"})
	if err != nil {
		t.Fatalf("ProjectDecisionCardsResponse: %v", err)
	}
	if resp.CogitoOverlay == nil {
		t.Fatalf("expected CogitoOverlay on DecisionCardsResponse")
	}
	if resp.CogitoOverlay.ReworkV2Mode != "shadow" || resp.CogitoOverlay.EvidenceCriticMode != "off" || !resp.CogitoOverlay.TrustKeyConfigured {
		t.Fatalf("unexpected CogitoOverlay view: %+v", resp.CogitoOverlay)
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal DecisionCardsResponse: %v", err)
	}
	if strings.Contains(string(raw), dir) || strings.Contains(string(raw), strings.Repeat("ab", 32)) {
		t.Fatalf("DecisionCardsResponse leaked path or pubkey: %s", string(raw))
	}
	if err := evidence.AuditPublicPayload(resp); err != nil {
		t.Fatalf("DecisionCardsResponse failed public audit: %v", err)
	}
}
