package contextelastic

import (
	"testing"
)

func TestAffinityRankerHardFiltersAndVerifierIndependence(t *testing.T) {
	ranker := NewAffinityRanker(DefaultAffinityConfig())

	req := AffinityRequest{
		TaskID:            "task_verify_1",
		TaskScopeID:       "scope_main",
		TargetRole:        "verifier",
		RequiredModelPin:  "model-pro",
		EvidenceAvailable: true,
		RequiredArtifacts: []ScopedArtifactRef{
			{ScopeID: "scope_main", ArtifactID: "art_1", Version: 2, Tokens: 4000},
		},
		RequiredPathSummaries: []string{"path_sig_joint_go"},
		Candidates: []WorkerCandidate{
			{
				WorkerID:        "w_author",
				ScopeID:         "scope_main",
				Role:            "verifier",
				Model:           "model-pro",
				Authorized:      true,
				AuthoredTask:    true, // MUST BE HARD REJECTED
				QuotaOK:         true,
				AvailableSlots:  1,
				LocalityOK:      true,
				Idle:            true,
				CacheCompatible: true,
				ScopedArtifacts: []ScopedArtifactRef{{ScopeID: "scope_main", ArtifactID: "art_1", Version: 2, Tokens: 4000}},
			},
			{
				WorkerID:        "w_prior",
				ScopeID:         "scope_main",
				Role:            "verifier",
				Model:           "model-pro",
				Authorized:      true,
				PriorInvolved:   true, // MUST BE HARD REJECTED
				QuotaOK:         true,
				AvailableSlots:  1,
				LocalityOK:      true,
				Idle:            true,
			},
			{
				WorkerID:            "w_conflict",
				ScopeID:             "scope_main",
				Role:                "verifier",
				Model:               "model-pro",
				Authorized:          true,
				ActiveLeaseConflict: true, // MUST BE HARD REJECTED
				QuotaOK:             true,
				AvailableSlots:      1,
				LocalityOK:          true,
			},
			{
				WorkerID:       "w_wrong_pin",
				ScopeID:        "scope_main",
				Role:           "verifier",
				Model:          "model-flash", // PIN MISMATCH -> HARD REJECTED
				Authorized:     true,
				QuotaOK:        true,
				AvailableSlots: 1,
				LocalityOK:     true,
			},
			{
				WorkerID:        "w_valid_ver",
				ScopeID:         "scope_main",
				Role:            "verifier",
				Model:           "model-pro",
				Authorized:      true,
				QuotaOK:         true,
				AvailableSlots:  1,
				LocalityOK:      true,
				Idle:            true,
				CacheCompatible: true,
				StartupCostUnits: 2.0,
				ScopedArtifacts: []ScopedArtifactRef{{ScopeID: "scope_main", ArtifactID: "art_1", Version: 2, Tokens: 4000}},
				PathSetSummary:  []string{"path_sig_joint_go"},
			},
		},
	}

	res, err := ranker.Rank(req)
	if err != nil {
		t.Fatal(err)
	}
	if !res.RankingOnly || res.Mode != AffinityModeRankingOnly {
		t.Fatalf("expected ranking-only default, got mode=%s", res.Mode)
	}
	if len(res.Filtered) != 4 || len(res.Ranked) != 1 {
		t.Fatalf("expected 4 filtered and 1 eligible, got filtered=%d ranked=%d", len(res.Filtered), len(res.Ranked))
	}
	if res.Recommended == nil || res.Recommended.WorkerID != "w_valid_ver" || res.Recommended.Choice != AffinityChoiceReuseDirect {
		t.Fatalf("unexpected recommendation: %+v", res.Recommended)
	}
}

func TestAffinityRankerCrossScopeIsolationStarvationAndFallback(t *testing.T) {
	cfg := DefaultAffinityConfig()
	cfg.StarvationWaitTurns = 4
	cfg.MaxAffinityBoostUnits = 3.0
	ranker := NewAffinityRanker(cfg)

	// 1. Cross-scope artifacts MUST NOT leak similarity into ranking.
	resScope, err := ranker.Rank(AffinityRequest{
		TaskID:            "task_2",
		TaskScopeID:       "scope_a",
		TargetRole:        "worker",
		EvidenceAvailable: true,
		RequiredArtifacts: []ScopedArtifactRef{
			{ScopeID: "scope_a", ArtifactID: "art_x", Version: 1, Tokens: 5000},
		},
		Candidates: []WorkerCandidate{
			{
				WorkerID:        "w_cross_only",
				ScopeID:         "scope_a",
				Role:            "worker",
				Model:           "model-pro",
				Authorized:      true,
				QuotaOK:         true,
				AvailableSlots:  1,
				LocalityOK:      true,
				Idle:            true,
				ScopedArtifacts: []ScopedArtifactRef{{ScopeID: "scope_other", ArtifactID: "art_x", Version: 1, Tokens: 5000}},
			},
			{
				WorkerID:        "w_in_scope",
				ScopeID:         "scope_a",
				Role:            "worker",
				Model:           "model-pro",
				Authorized:      true,
				QuotaOK:         true,
				AvailableSlots:  1,
				LocalityOK:      true,
				Idle:            true,
				CacheCompatible: true,
				StartupCostUnits: 2.0,
				ScopedArtifacts: []ScopedArtifactRef{{ScopeID: "scope_a", ArtifactID: "art_x", Version: 1, Tokens: 5000}},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resScope.Recommended == nil || resScope.Recommended.WorkerID != "w_in_scope" {
		t.Fatalf("expected in-scope worker to win: %+v", resScope.Recommended)
	}
	if resScope.Recommended.BoundedScoreUnits > cfg.MaxAffinityBoostUnits {
		t.Fatalf("affinity boost exceeded cap: %.2f > %.2f", resScope.Recommended.BoundedScoreUnits, cfg.MaxAffinityBoostUnits)
	}
	for _, rw := range resScope.Ranked {
		if rw.WorkerID == "w_cross_only" && (rw.CrossScopeRejected != 1 || rw.OverlapTokens != 0) {
			t.Fatalf("cross-scope artifact leaked overlap: %+v", rw)
		}
	}

	// 2. Anti-starvation bound forces fresh dispatch when pending wait turns hit threshold.
	resStarve, err := ranker.Rank(AffinityRequest{
		TaskID:            "task_starve",
		TaskScopeID:       "scope_a",
		TargetRole:        "worker",
		PendingWaitTurns:  4,
		EvidenceAvailable: true,
		RequiredArtifacts: []ScopedArtifactRef{{ScopeID: "scope_a", ArtifactID: "art_x", Version: 1, Tokens: 5000}},
		Candidates: []WorkerCandidate{
			{
				WorkerID:         "w_warm",
				ScopeID:          "scope_a",
				Role:             "worker",
				Authorized:       true,
				QuotaOK:          true,
				AvailableSlots:   1,
				LocalityOK:       true,
				Idle:             true,
				CacheCompatible:  true,
				StartupCostUnits: 4.0,
				ScopedArtifacts:  []ScopedArtifactRef{{ScopeID: "scope_a", ArtifactID: "art_x", Version: 1, Tokens: 5000}},
			},
			{
				WorkerID:       "w_fresh",
				ScopeID:        "scope_a",
				Role:           "worker",
				Authorized:     true,
				QuotaOK:        true,
				AvailableSlots: 1,
				LocalityOK:     true,
				IsFresh:        true,
			},
		},
	})
	if err != nil || !resStarve.StarvationGuarded || resStarve.Recommended == nil || resStarve.Recommended.WorkerID != "w_fresh" {
		t.Fatalf("starvation guard must prioritize fresh worker: guarded=%v rec=%+v err=%v", resStarve.StarvationGuarded, resStarve.Recommended, err)
	}

	// 3. Missing evidence falls back to existing pool ordering without inventing affinity.
	resMiss, err := ranker.Rank(AffinityRequest{
		TaskID:            "task_miss",
		TaskScopeID:       "scope_a",
		TargetRole:        "worker",
		EvidenceAvailable: false,
		Candidates: []WorkerCandidate{
			{WorkerID: "w_first", ScopeID: "scope_a", Role: "worker", Authorized: true, QuotaOK: true, AvailableSlots: 1, LocalityOK: true, IsFresh: true},
			{WorkerID: "w_second", ScopeID: "scope_a", Role: "worker", Authorized: true, QuotaOK: true, AvailableSlots: 1, LocalityOK: true},
		},
	})
	if err != nil || !resMiss.UsedFallback || resMiss.FallbackReason != ReasonMissingEvidence || resMiss.Recommended.WorkerID != "w_first" {
		t.Fatalf("missing evidence must preserve fallback order: %+v err=%v", resMiss, err)
	}
}
