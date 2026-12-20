package contextelastic

import (
	"testing"
	"time"
)

func TestExtractBlockFeaturesBoundsOverflowAndZeroRawContent(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	meta := BlockMeta{
		BlockID: "blk_huge",
		Scope: ScopeHandle{
			HandleID:      "hdl_huge",
			ScopeID:       "scope_main",
			SourceKind:    "build_log",
			SourceVersion: 1,
			OriginRole:    "worker",
			Purpose:       "implementation",
			Trust:         TrustObserved,
			ExpiresAt:     now.Add(time.Hour),
		},
		SourceKind:       "build_log",
		SourceVersion:    1,
		Role:             "tool",
		OriginalPosition: 5,
		TokenEstimate:    MaxFeatureTokens * 5, // overflow test
		TokenProvenance:  TokenProvExactProvider,
		FirstSeenTurn:    1,
		LastSeenTurn:     2,
		LastExplicitUse:  2,
		ReferenceIDs:     []string{"ref_api", "ref_db"},
		Tier:             TierL1,
		Liveness:         LivenessDormant,
		Freshness:        1,
		RestoreAvailable: true,
		Trust:            TrustObserved,
	}

	feats := ExtractBlockFeatures(meta, nil, FeatureContext{
		CurrentTurn:        50000,
		TotalHistoryTokens: 100000,
		PhaseRank:          2,
		ActiveReferenceIDs: []string{"ref_api"},
		RecentErrorRefs:    []string{"ref_db"},
		RepeatedAddress:    99999,
		DependencyDistance: 100,
		InventoryComplete:  true,
	})
	if err := feats.Validate(); err != nil {
		t.Fatalf("saturated features failed Validate: %v", err)
	}
	if feats.SizeTokens != MaxFeatureTokens || feats.AgeTurns != MaxFeatureAgeTurns ||
		feats.RepeatedAddressCount != MaxFeatureRepeat || feats.DependencyDistance != MaxDependencyDistance {
		t.Fatalf("features did not saturate cleanly: %+v", feats)
	}
	if feats.StructuralOverlapScore != 0.5 || !feats.RecentErrorNearby {
		t.Fatalf("unexpected overlap/error flags: %+v", feats)
	}

	// Incomplete inventory forces conservative KeepRecommended=true.
	incomplete := feats
	incomplete.InventoryComplete = false
	score := (DeterministicValueScorer{}).ScoreBlock(incomplete)
	if !score.KeepRecommended || score.Reason != ReasonMissingEvidence {
		t.Fatalf("incomplete inventory must keep, got %+v", score)
	}
}

func TestSixBaselinesAndNeedsLate30TurnFixtureWithCensoring(t *testing.T) {
	// Needs-late 30-turn fixture: an early constraint/finding is evicted at turn 3
	// and needed again at turn 33 (exact-version access at turn 33, task closes turn 35).
	evictTurn := uint64(3)
	neededTurn := uint64(33)
	closeTurn := uint64(35)

	lbl := LabelReuseHorizons(evictTurn, closeTurn, true, []uint64{neededTurn})
	if lbl.Reuse1 || lbl.Reuse4 || lbl.Reuse16 || !lbl.ReuseByClose {
		t.Fatalf("needs-late 30-turn label mismatch: %+v", lbl)
	}
	if lbl.Censored1 || lbl.Censored4 || lbl.Censored16 || lbl.CensoredClose {
		t.Fatalf("closed task at turn 35 must not censor horizons: %+v", lbl)
	}

	// Right-censoring fixture: task closes 2 turns after eviction (turn 5) with no access.
	cens := LabelReuseHorizons(3, 5, true, nil)
	if cens.Censored1 || cens.Reuse1 {
		t.Fatalf("horizon +1 (turn 4 <= 5) should be uncensored false: %+v", cens)
	}
	if !cens.Censored4 || !cens.Censored16 || cens.CensoredClose {
		t.Fatalf("horizons +4/+16 must be censored when closed at +2, and close uncensored: %+v", cens)
	}
	openTask := LabelReuseHorizons(3, 5, false, nil)
	if !openTask.CensoredClose {
		t.Fatalf("open task with no access must have CensoredClose=true: %+v", openTask)
	}

	// All 6 deterministic baselines tested on cold/dormant vs pinned/irrecoverable blocks.
	dormantFeats := ContextBlockFeatures{
		BlockID:                  "blk_dormant",
		SourceKind:               "test_result",
		SourceVersion:            1,
		Tier:                     TierL2,
		Liveness:                 LivenessDormant,
		Trust:                    TrustObserved,
		SizeTokens:               16000,
		LogSizeBucket:            4,
		AgeTurns:                 20,
		TurnsSinceExplicitUse:    18,
		RepeatedAddressCount:     1,
		PhaseRank:                1,
		DependencyDistance:       10,
		LiveConsumerCount:        0,
		RestoreAvailable:         true,
		ReconstructionCostTokens: 16000,
		CachePositionRatio:       0.4,
		StructuralOverlapScore:   0.1,
		Certainty:                0.9,
		InventoryComplete:        true,
	}
	for _, kind := range AllBaselineKinds() {
		sc := EvaluateBaseline(kind, dormantFeats)
		if sc.KeepRecommended || sc.EvictionPriority <= 0 {
			t.Errorf("baseline %s expected demotable score on dormantFeats, got %+v", kind, sc)
		}
		pinFeats := dormantFeats
		pinFeats.Pinned = true
		if scPin := EvaluateBaseline(kind, pinFeats); !scPin.KeepRecommended || scPin.Reason != ReasonPinProtected {
			t.Errorf("baseline %s must keep pinned block, got %+v", kind, scPin)
		}
		noRestore := dormantFeats
		noRestore.RestoreAvailable = false
		if scNR := EvaluateBaseline(kind, noRestore); !scNR.KeepRecommended || scNR.Reason != ReasonIrrecoverableSource {
			t.Errorf("baseline %s must keep irrecoverable block, got %+v", kind, scNR)
		}
	}

	// RegretTracker tracks needs-late reuse, censored eviction, churn, and missing-context failures.
	rt := NewRegretTracker()
	if err := rt.RecordEviction(EvictionEvent{
		EvictionID: "ev_late", BlockID: "blk_early", SourceKey: "src_constraint", SourceVersion: 1,
		EvictedTurn: 3, EvictedTokens: 1500, BaselineUsed: BaselineLRU,
	}); err != nil {
		t.Fatalf("RecordEviction 1: %v", err)
	}
	if err := rt.RecordEviction(EvictionEvent{
		EvictionID: "ev_recent", BlockID: "blk_recent", SourceKey: "src_log", SourceVersion: 2,
		EvictedTurn: 34, EvictedTokens: 8000, BaselineUsed: BaselineSize,
	}); err != nil {
		t.Fatalf("RecordEviction 2: %v", err)
	}
	// Restore src_constraint#1 twice (needs-late + repeated churn) with 1 verified missing-context episode.
	_ = rt.ObserveAccess(RestoreObservation{
		BlockID: "blk_early", SourceKey: "src_constraint", SourceVersion: 1,
		ObservedTurn: 33, ExactVersion: true, VerifiedMissingContext: true,
		RestoreTokens: 1500, RestoreLatency: 2 * time.Millisecond,
	})
	_ = rt.ObserveAccess(RestoreObservation{
		BlockID: "blk_early", SourceKey: "src_constraint", SourceVersion: 1,
		ObservedTurn: 34, ExactVersion: true, HarmlessRetrieval: true,
		RestoreTokens: 1500, RestoreLatency: 1 * time.Millisecond,
	})

	sum := rt.Summary(35, true)
	if sum.TotalEvictions != 2 || sum.ReuseCloseCount != 1 || sum.Censored16Count != 1 ||
		sum.VerifiedMissingContextCount != 1 || sum.HarmlessRetrievalCount != 1 ||
		sum.RepeatedChurnCount != 1 || sum.TotalRestoreTokens != 3000 {
		t.Fatalf("unexpected RegretSummary: %+v", sum)
	}
}
