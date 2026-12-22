package rework

import (
	"crypto/sha256"
	"fmt"
	"math"
	"os"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

func TestV2FariPolicyMatrixAndDigest(t *testing.T) {
	src, err := os.ReadFile("v2_policy.fari")
	if err != nil {
		t.Fatalf("read v2_policy.fari: %v", err)
	}
	wantSHA := fmt.Sprintf("%x", sha256.Sum256(src))
	if got := PolicySHA256V2(); got != wantSHA {
		t.Fatalf("PolicySHA256V2() = %s, want %s", got, wantSHA)
	}

	cases := []struct {
		name       string
		in         DecideV2RouteInput
		wantAction string
		wantBasis  string
	}{
		{
			name: "abstain_fail_closed_overrides_high_risk",
			in: DecideV2RouteInput{
				RiskBps:        9500,
				ChecklistBps:   4200,
				EffortBps:      6800,
				CostRank:       4,
				ReadOnly:       false,
				CanRaiseEffort: true,
				FailClosed:     true,
			},
			wantAction: ActionNormal,
			wantBasis:  "abstain_fail_closed",
		},
		{
			name: "zero_checklist_threshold_fails_closed",
			in: DecideV2RouteInput{
				RiskBps:        8000,
				ChecklistBps:   0,
				EffortBps:      6800,
				CanRaiseEffort: true,
			},
			wantAction: ActionNormal,
			wantBasis:  "invalid_thresholds",
		},
		{
			name: "inverted_thresholds_fail_closed",
			in: DecideV2RouteInput{
				RiskBps:        8000,
				ChecklistBps:   7000,
				EffortBps:      5000,
				CanRaiseEffort: true,
			},
			wantAction: ActionNormal,
			wantBasis:  "invalid_thresholds",
		},
		{
			name: "out_of_range_risk_bps_fails_closed",
			in: DecideV2RouteInput{
				RiskBps:        10001,
				ChecklistBps:   4200,
				EffortBps:      6800,
				CanRaiseEffort: true,
			},
			wantAction: ActionNormal,
			wantBasis:  "invalid_risk_bps",
		},
		{
			name: "below_checklist_boundary_normal",
			in: DecideV2RouteInput{
				RiskBps:        4199,
				ChecklistBps:   4200,
				EffortBps:      6800,
				CostRank:       3,
				CanRaiseEffort: true,
			},
			wantAction: ActionNormal,
			wantBasis:  "low_risk_normal",
		},
		{
			name: "exact_checklist_boundary_checklist",
			in: DecideV2RouteInput{
				RiskBps:        4200,
				ChecklistBps:   4200,
				EffortBps:      6800,
				CostRank:       3,
				CanRaiseEffort: true,
			},
			wantAction: ActionChecklist,
			wantBasis:  "moderate_risk_checklist",
		},
		{
			name: "just_below_effort_boundary_stays_checklist",
			in: DecideV2RouteInput{
				RiskBps:        6799,
				ChecklistBps:   4200,
				EffortBps:      6800,
				CostRank:       4,
				CanRaiseEffort: true,
			},
			wantAction: ActionChecklist,
			wantBasis:  "moderate_risk_checklist",
		},
		{
			name: "high_risk_mutating_eligible_escalates",
			in: DecideV2RouteInput{
				RiskBps:        6800,
				ChecklistBps:   4200,
				EffortBps:      6800,
				CostRank:       2,
				ReadOnly:       false,
				CanRaiseEffort: true,
			},
			wantAction: ActionChecklistAndEffort,
			wantBasis:  "high_risk_mutating_escalate",
		},
		{
			name: "high_risk_mutating_ineligible_falls_back_to_checklist",
			in: DecideV2RouteInput{
				RiskBps:        9100,
				ChecklistBps:   4200,
				EffortBps:      6800,
				CostRank:       4,
				ReadOnly:       false,
				CanRaiseEffort: false,
			},
			wantAction: ActionChecklist,
			wantBasis:  "high_risk_effort_ineligible_checklist",
		},
		{
			name: "high_risk_complex_readonly_eligible_escalates",
			in: DecideV2RouteInput{
				RiskBps:        7500,
				ChecklistBps:   4200,
				EffortBps:      6800,
				CostRank:       3,
				ReadOnly:       true,
				CanRaiseEffort: true,
			},
			wantAction: ActionChecklistAndEffort,
			wantBasis:  "high_risk_complex_readonly_escalate",
		},
		{
			name: "high_risk_simple_readonly_stays_checklist",
			in: DecideV2RouteInput{
				RiskBps:        8500,
				ChecklistBps:   4200,
				EffortBps:      6800,
				CostRank:       2,
				ReadOnly:       true,
				CanRaiseEffort: true,
			},
			wantAction: ActionChecklist,
			wantBasis:  "high_risk_simple_readonly_checklist",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := DecideV2Route(tc.in)
			if err != nil {
				t.Fatalf("DecideV2Route(%+v) error: %v", tc.in, err)
			}
			if got.Action != tc.wantAction || got.Basis != tc.wantBasis {
				t.Fatalf("DecideV2Route = (%q, %q), want (%q, %q)", got.Action, got.Basis, tc.wantAction, tc.wantBasis)
			}
			if got.Routes["/action"] != tc.wantAction || got.Routes["/basis"] != tc.wantBasis {
				t.Fatalf("routes mismatch: %+v", got.Routes)
			}
			if got.SourceSHA256() != wantSHA {
				t.Fatalf("SourceSHA256 = %s, want %s", got.SourceSHA256(), wantSHA)
			}
		})
	}
}

func TestV2GeneralizesBeyondRepairPrefix(t *testing.T) {
	if _, ok := Predict("Implement calibrated scheduler retry policy across three packages"); ok {
		t.Fatal("v1 Predict unexpectedly matched a non-prefix task")
	}

	lowReadOnly := TaskBriefFeatures{
		Purpose:        "List exported symbols in internal/cogitamus/rework",
		CostTier:       "trivial",
		RequiredAgent:  "micro-shard-scout",
		ReadPathCount:  1,
		DAGDepth:       0,
		ReadOnly:       true,
		CanRaiseEffort: true,
	}
	rLow := PredictV2(lowReadOnly)
	if rLow.Abstained {
		t.Fatalf("unexpected abstention on lowReadOnly: %+v", rLow)
	}
	if rLow.Action != ActionNormal || rLow.ChecklistRecommended || rLow.EffortRecommended {
		t.Fatalf("lowReadOnly = %+v, want normal", rLow)
	}
	if rLow.CalibratedProbability >= 0.25 {
		t.Fatalf("lowReadOnly calibrated prob %.4f too high", rLow.CalibratedProbability)
	}

	simpleDocs := TaskBriefFeatures{
		Purpose:            "Update README documentation for CLI flag usage",
		AcceptanceCriteria: "Verify links and spelling",
		CostTier:           "standard",
		OwnedPathCount:     1,
		DAGDepth:           0,
		ReadOnly:           false,
		CanRaiseEffort:     true,
	}
	rDocs := PredictV2(simpleDocs)
	if rDocs.Action != ActionNormal {
		t.Fatalf("simpleDocs = %+v, want normal", rDocs)
	}

	moderateFix := TaskBriefFeatures{
		Purpose:            "Fix race condition and nil dereference in scheduler boundary handling",
		AcceptanceCriteria: "Must pass go test -race and preserve existing API parity",
		CostTier:           "standard",
		OwnedPathCount:     2,
		ReadPathCount:      2,
		UpstreamDeps:       1,
		DAGDepth:           2,
		ReadOnly:           false,
		CanRaiseEffort:     true,
	}
	rMod := PredictV2(moderateFix)
	if rMod.Action != ActionChecklist || !rMod.ChecklistRecommended || rMod.EffortRecommended {
		t.Fatalf("moderateFix = %+v, want checklist only (prob=%.4f, bps=%d)", rMod, rMod.CalibratedProbability, rMod.RiskBPS)
	}

	complexMutating := TaskBriefFeatures{
		Purpose:              "Implement atomic rollback protocol, Fari policy compilation, and calibrated replay harness across coordinator state machine",
		AcceptanceCriteria:   "Must pass go test -race; farigen -check; deterministic sha256 digest parity; zero leakage",
		CostTier:             "complex",
		CapabilityTags:       []string{"concurrency", "fari", "protocol"},
		OwnedPathCount:       4,
		ReadPathCount:        3,
		UpstreamDeps:         2,
		DownstreamDeps:       2,
		ContextRefCount:      2,
		DAGDepth:             4,
		HasGraphPrior:        true,
		GraphDifficultyPrior: 0.8,
		ReadOnly:             false,
		CanRaiseEffort:       true,
	}
	rHighEligible := PredictV2(complexMutating)
	if rHighEligible.Action != ActionChecklistAndEffort || !rHighEligible.ChecklistRecommended || !rHighEligible.EffortRecommended {
		t.Fatalf("complexMutating (eligible) = %+v, want checklist_and_effort", rHighEligible)
	}
	if rHighEligible.Basis != "high_risk_mutating_escalate" {
		t.Fatalf("complexMutating basis = %q, want high_risk_mutating_escalate", rHighEligible.Basis)
	}

	complexIneligible := complexMutating
	complexIneligible.CanRaiseEffort = false
	rHighIneligible := PredictV2(complexIneligible)
	if rHighIneligible.Action != ActionChecklist || !rHighIneligible.ChecklistRecommended || rHighIneligible.EffortRecommended {
		t.Fatalf("complexMutating (ineligible) = %+v, want checklist only", rHighIneligible)
	}
	if rHighIneligible.Basis != "high_risk_effort_ineligible_checklist" {
		t.Fatalf("complexMutating ineligible basis = %q, want high_risk_effort_ineligible_checklist", rHighIneligible.Basis)
	}
	if rHighIneligible.RiskBPS != rHighEligible.RiskBPS {
		t.Fatalf("effort eligibility must not alter calibrated risk score: %d vs %d", rHighIneligible.RiskBPS, rHighEligible.RiskBPS)
	}

	legacyBrief := TaskBriefFeatures{
		Purpose:        Prefix + "func parse(in string) (int, error) { if in == \"\" { return 0, errEmpty }; for i := range in { _ = i }; return 1, nil }",
		CostTier:       "standard",
		OwnedPathCount: 1,
		CanRaiseEffort: true,
	}
	rLegacy := PredictV2(legacyBrief)
	if rLegacy.Abstained || rLegacy.CalibratedProbability <= 0 || rLegacy.CalibratedProbability >= 1 {
		t.Fatalf("legacy brief failed in v2: %+v", rLegacy)
	}
}

func TestV2CalibrationAndMonotonicity(t *testing.T) {
	if err := DefaultModelV2().Validate(); err != nil {
		t.Fatalf("DefaultModelV2().Validate() error: %v", err)
	}
	wantVer := fmt.Sprintf("%x", sha256.Sum256(weightsV2))
	if VersionV2() != wantVer || VersionV2() != EmbeddedWeightsV2SHA256 {
		t.Fatalf("VersionV2() = %s, want %s (const=%s)", VersionV2(), wantVer, EmbeddedWeightsV2SHA256)
	}
	names := FeatureNamesV2()
	if names[0] != "bias" || names[FeatureCountV2-1] != "dag_depth_norm" || len(names) != FeatureCountV2 {
		t.Fatalf("unexpected feature names: %v", names)
	}

	base := TaskBriefFeatures{
		Purpose:            "Implement feature parser update",
		AcceptanceCriteria: "Verify unit tests pass",
		CostTier:           "standard",
		OwnedPathCount:     1,
		ReadPathCount:      1,
		UpstreamDeps:       1,
		DAGDepth:           1,
		ReadOnly:           false,
		CanRaiseEffort:     true,
	}
	x := ExtractV2(base)
	if x[0] != 1.0 {
		t.Fatalf("bias feature x[0] = %v, want 1.0", x[0])
	}
	for i, v := range x {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 1 {
			t.Fatalf("feature[%d] (%s) = %v out of [0,1]", i, names[i], v)
		}
	}

	rBase := PredictV2(base)
	checkHigher := func(name string, mutate func(*TaskBriefFeatures)) {
		t.Helper()
		f := base
		mutate(&f)
		r := PredictV2(f)
		if r.CalibratedProbability <= rBase.CalibratedProbability {
			t.Fatalf("%s did not increase calibrated risk: %.4f <= %.4f", name, r.CalibratedProbability, rBase.CalibratedProbability)
		}
	}
	checkHigher("higher_cost_tier", func(f *TaskBriefFeatures) { f.CostTier = "complex" })
	checkHigher("wider_owned_paths", func(f *TaskBriefFeatures) { f.OwnedPathCount = 5 })
	checkHigher("more_dependencies", func(f *TaskBriefFeatures) { f.UpstreamDeps = 4; f.DownstreamDeps = 3 })
	checkHigher("deeper_dag_depth", func(f *TaskBriefFeatures) { f.DAGDepth = 5 })
	checkHigher("missing_criteria", func(f *TaskBriefFeatures) { f.AcceptanceCriteria = "" })
	checkHigher("prior_rework", func(f *TaskBriefFeatures) { f.PriorReworkCount = 1 })
	checkHigher("graph_difficulty_prior", func(f *TaskBriefFeatures) { f.HasGraphPrior = true; f.GraphDifficultyPrior = 0.85 })

	readOnlyVariant := base
	readOnlyVariant.ReadOnly = true
	rReadOnly := PredictV2(readOnlyVariant)
	if rReadOnly.CalibratedProbability >= rBase.CalibratedProbability {
		t.Fatalf("read_only did not lower calibrated risk: %.4f >= %.4f", rReadOnly.CalibratedProbability, rBase.CalibratedProbability)
	}
}

func TestV2StarterPriorValidationAndAbstention(t *testing.T) {
	// Verify StarterContext12 covers all 12 distinct contexts deterministically.
	seen := make(map[int]bool, StarterContextCount)
	tiers := []string{"trivial", "standard", "complex", "critical"}
	scopes := []struct {
		readOnly bool
		owned    int
	}{
		{true, 0},
		{false, 1},
		{false, 3},
	}
	for _, sc := range scopes {
		for _, tier := range tiers {
			idx := StarterContext12(TaskBriefFeatures{
				CostTier:       tier,
				ReadOnly:       sc.readOnly,
				OwnedPathCount: sc.owned,
			})
			if idx < 0 || idx >= StarterContextCount {
				t.Fatalf("StarterContext12 out of range: %d", idx)
			}
			seen[idx] = true
		}
	}
	if len(seen) != StarterContextCount {
		t.Fatalf("StarterContext12 covered %d contexts, want %d", len(seen), StarterContextCount)
	}

	// Regression checks for invalid contexts, non-finite summed totals, and bad counts.
	invalidPriors := []struct {
		name  string
		prior StarterPrior
	}{
		{"invalid_context_high", StarterPriorFromCounts(99, 1, 99, 1)},
		{"invalid_context_neg", StarterPriorFromCounts(-1, 5, 5, 1)},
		{"invalid_context_boundary", StarterPriorFromCounts(StarterContextCount, 5, 5, 1)},
		{"overflow_nonfinite_total", StarterPriorFromCounts(2, math.MaxFloat64, math.MaxFloat64, 1)},
		{"below_min_evidence", StarterPriorFromCounts(0, 1, 1, 5)},
		{"negative_no_rework", StarterPriorFromCounts(0, -1, 5, 1)},
		{"negative_rework", StarterPriorFromCounts(0, 5, -1, 1)},
		{"zero_total", StarterPriorFromCounts(0, 0, 0, 0)},
		{"nan_count", StarterPriorFromCounts(0, math.NaN(), 5, 1)},
		{"inf_count", StarterPriorFromCounts(0, 5, math.Inf(1), 1)},
		{"nan_min_evidence", StarterPriorFromCounts(0, 5, 5, math.NaN())},
	}
	for _, tc := range invalidPriors {
		if tc.prior.Valid || tc.prior.Context != -1 {
			t.Fatalf("%s: got %+v, want Valid=false Context=-1", tc.name, tc.prior)
		}
	}

	borderline := TaskBriefFeatures{
		Purpose:            "Add retry backoff option for task claim",
		AcceptanceCriteria: "Verify unit tests pass",
		CostTier:           "standard",
		OwnedPathCount:     2,
		ReadPathCount:      1,
		DAGDepth:           1,
		ReadOnly:           false,
		CanRaiseEffort:     true,
	}
	ctx := StarterContext12(borderline)
	rNoPrior := PredictV2(borderline)
	if rNoPrior.PriorApplied || rNoPrior.PriorAbstained {
		t.Fatalf("expected no prior activity without StarterPrior: %+v", rNoPrior)
	}

	// Mismatched or invalid contexts MUST fail closed with unchanged baseline and PriorApplied=false.
	otherCtx := (ctx + 1) % StarterContextCount
	mismatchCases := []struct {
		name  string
		prior StarterPrior
	}{
		{"mismatched_valid_context", StarterPrior{BaseRate: 0.95, Weight: 0.75, Context: otherCtx, Valid: true}},
		{"negative_context_valid_flag", StarterPrior{BaseRate: 0.95, Weight: 0.75, Context: -1, Valid: true}},
		{"oob_context_valid_flag", StarterPrior{BaseRate: 0.95, Weight: 0.75, Context: 99, Valid: true}},
		{"nan_base_rate", StarterPrior{BaseRate: math.NaN(), Weight: 0.5, Context: ctx, Valid: true}},
		{"inf_weight", StarterPrior{BaseRate: 0.8, Weight: math.Inf(1), Context: ctx, Valid: true}},
		{"negative_local_evidence", StarterPrior{BaseRate: 0.8, Weight: 0.5, Context: ctx, LocalEvidenceCount: -1, Valid: true}},
	}
	for _, tc := range mismatchCases {
		t.Run(tc.name, func(t *testing.T) {
			f := borderline
			f.StarterPrior = tc.prior
			got := PredictV2(f)
			if got.Abstained || got.PriorApplied || !got.PriorAbstained {
				t.Fatalf("expected prior-only abstention, got %+v", got)
			}
			if got.PriorDeltaLogit != 0 || got.CalibratedProbability != rNoPrior.CalibratedProbability || got.RiskBPS != rNoPrior.RiskBPS || got.Action != rNoPrior.Action {
				t.Fatalf("invalid/mismatched prior altered baseline: got=%+v want_prob=%.12f", got, rNoPrior.CalibratedProbability)
			}
		})
	}

	// Direct CalibratedProbability must also reject invalid Context=-1 and Context=99.
	m := DefaultModelV2()
	x := ExtractV2(borderline)
	baseProb, _, _, _ := m.CalibratedProbability(x, StarterPrior{})
	for _, badCtx := range []int{-1, 99} {
		p, delta, applied, abstained := m.CalibratedProbability(x, StarterPrior{BaseRate: 0.95, Weight: 0.75, Context: badCtx, Valid: true})
		if applied || !abstained || delta != 0 || p != baseProb {
			t.Fatalf("CalibratedProbability(ctx=%d) = (%.6f, %.6f, %v, %v), want unchanged baseline %.6f", badCtx, p, delta, applied, abstained, baseProb)
		}
	}

	// Identity check: starter prior equal to model BaseRate produces zero log-odds shift.
	sameRate := borderline
	sameRate.StarterPrior = StarterPrior{
		BaseRate: m.BaseRate,
		Weight:   0.6,
		Context:  ctx,
		Valid:    true,
	}
	rSame := PredictV2(sameRate)
	if !rSame.PriorApplied || rSame.PriorAbstained {
		t.Fatalf("expected PriorApplied=true: %+v", rSame)
	}
	if math.Abs(rSame.PriorDeltaLogit) > 1e-12 || math.Abs(rSame.CalibratedProbability-rNoPrior.CalibratedProbability) > 1e-12 {
		t.Fatalf("identity prior shifted output: delta=%.12f prob=%.12f vs %.12f",
			rSame.PriorDeltaLogit, rSame.CalibratedProbability, rNoPrior.CalibratedProbability)
	}

	// High and low rework table entries shift risk monotonically in the expected directions.
	var highTable [StarterContextCount][2]float64
	highTable[ctx] = [2]float64{2.0, 14.0}
	withHigh := borderline
	withHigh.StarterPrior = StarterPriorFromTable(borderline, highTable, 4.0)
	if !withHigh.StarterPrior.Valid || withHigh.StarterPrior.Context != ctx || withHigh.StarterPrior.LocalEvidenceCount != 0 {
		t.Fatalf("unexpected StarterPriorFromTable: %+v", withHigh.StarterPrior)
	}
	rHigh := PredictV2(withHigh)
	if !rHigh.PriorApplied || rHigh.PriorDeltaLogit <= 0 || rHigh.CalibratedProbability <= rNoPrior.CalibratedProbability {
		t.Fatalf("high starter prior failed to raise risk: %+v vs %+v", rHigh, rNoPrior)
	}

	var lowTable [StarterContextCount][2]float64
	lowTable[ctx] = [2]float64{20.0, 1.0}
	withLow := borderline
	withLow.StarterPrior = StarterPriorFromTable(borderline, lowTable, 4.0)
	rLow := PredictV2(withLow)
	if !rLow.PriorApplied || rLow.PriorDeltaLogit >= 0 || rLow.CalibratedProbability >= rNoPrior.CalibratedProbability {
		t.Fatalf("low starter prior failed to lower risk: %+v vs %+v", rLow, rNoPrior)
	}
}

func TestV2StarterMemoriaBundleIntegration(t *testing.T) {
	bundle, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		t.Fatalf("LoadEmbeddedStarterBundle: %v", err)
	}
	env := startermemoria.DefaultCompatEnv()
	cfg := startermemoria.DefaultBlendConfig()
	nowUnix := bundle.CreatedAtUnix + 3600

	task := TaskBriefFeatures{
		Purpose:            "Refactor coordinator lease handler across three files",
		AcceptanceCriteria: "Verify unit tests pass",
		CostTier:           "standard",
		OwnedPathCount:     3,
		DAGDepth:           2,
		ReadOnly:           false,
		CanRaiseEffort:     true,
	}
	ctx := StarterContext12(task)
	rBase := PredictV2(task)

	// 1. Nil bundle with no local counts is nil-safe and fails closed.
	nilPrior := StarterPriorFromBundle(task, nil, nil, env, nowUnix, cfg)
	if nilPrior.Valid || nilPrior.Context != -1 || nilPrior.LocalEvidenceCount != 0 {
		t.Fatalf("nil bundle prior = %+v, want Valid=false LocalEvidenceCount=0", nilPrior)
	}

	// 2. Valid embedded bundle with zero local counts applies prior without inflating LocalEvidenceCount.
	priorZeroLocal := StarterPriorFromBundle(task, bundle, nil, env, nowUnix, cfg)
	if !priorZeroLocal.Valid || priorZeroLocal.Context != ctx {
		t.Fatalf("embedded bundle prior failed: %+v", priorZeroLocal)
	}
	if priorZeroLocal.LocalEvidenceCount != 0 {
		t.Fatalf("starter prior inflated LocalEvidenceCount: got %d, want 0", priorZeroLocal.LocalEvidenceCount)
	}
	withStarter := task
	withStarter.StarterPrior = priorZeroLocal
	rWithStarter := PredictV2(withStarter)
	if !rWithStarter.PriorApplied || rWithStarter.LocalEvidenceCount != 0 {
		t.Fatalf("expected PriorApplied=true and LocalEvidenceCount=0, got %+v", rWithStarter)
	}

	// 3. Real local observations preserve exact LocalEvidenceCount (never adding PriorWeight).
	priorWithLocal := StarterPriorFromBundle(task, bundle, []float64{10, 5}, env, nowUnix, cfg)
	if !priorWithLocal.Valid || priorWithLocal.LocalEvidenceCount != 15 {
		t.Fatalf("expected Valid=true and LocalEvidenceCount=15, got %+v", priorWithLocal)
	}

	// 4. Tampered digest or incompatible environment fails closed via startermemoria Fari gate.
	tampered := *bundle
	tampered.ReworkRisk[ctx][0] = 0.01
	tampered.ReworkRisk[ctx][1] = 0.99
	pTampered := StarterPriorFromBundle(task, &tampered, nil, env, nowUnix, cfg)
	if pTampered.Valid {
		t.Fatalf("tampered bundle unexpectedly valid: %+v", pTampered)
	}
	badEnv := env
	badEnv.FeatureSpace = "incompatible-space"
	pBadEnv := StarterPriorFromBundle(task, bundle, nil, badEnv, nowUnix, cfg)
	if pBadEnv.Valid {
		t.Fatalf("env-mismatched bundle unexpectedly valid: %+v", pBadEnv)
	}

	fTampered := task
	fTampered.StarterPrior = pTampered
	rTampered := PredictV2(fTampered)
	if rTampered.PriorApplied || rTampered.CalibratedProbability != rBase.CalibratedProbability {
		t.Fatalf("tampered starter bundle altered baseline: %+v vs %+v", rTampered, rBase)
	}
}

func TestV2FailClosedAndBoundaryInputs(t *testing.T) {
	failCases := []struct {
		name      string
		in        TaskBriefFeatures
		wantBasis string
	}{
		{
			name:      "empty_input",
			in:        TaskBriefFeatures{},
			wantBasis: "abstain_fail_closed",
		},
		{
			name: "empty_input_with_mismatched_prior_still_abstains",
			in: TaskBriefFeatures{
				StarterPrior: StarterPrior{BaseRate: 0.9, Weight: 0.5, Context: 11, Valid: true},
			},
			wantBasis: "abstain_fail_closed",
		},
		{
			name: "explicit_abstain",
			in: TaskBriefFeatures{
				Purpose:        "Complex protocol rewrite",
				CostTier:       "critical",
				OwnedPathCount: 5,
				CanRaiseEffort: true,
				Abstain:        true,
			},
			wantBasis: "abstain_fail_closed",
		},
		{
			name: "negative_owned_paths",
			in: TaskBriefFeatures{
				Purpose:        "Valid text",
				OwnedPathCount: -1,
			},
			wantBasis: "abstain_fail_closed",
		},
		{
			name: "negative_dag_depth",
			in: TaskBriefFeatures{
				Purpose:  "Valid text",
				DAGDepth: -1,
			},
			wantBasis: "abstain_fail_closed",
		},
		{
			name: "negative_prior_rework",
			in: TaskBriefFeatures{
				Purpose:          "Valid text",
				PriorReworkCount: -2,
			},
			wantBasis: "abstain_fail_closed",
		},
		{
			name: "nan_graph_prior",
			in: TaskBriefFeatures{
				Purpose:              "Valid text",
				HasGraphPrior:        true,
				GraphDifficultyPrior: math.NaN(),
			},
			wantBasis: "abstain_fail_closed",
		},
		{
			name: "out_of_range_graph_prior",
			in: TaskBriefFeatures{
				Purpose:              "Valid text",
				HasGraphPrior:        true,
				GraphDifficultyPrior: 1.5,
			},
			wantBasis: "abstain_fail_closed",
		},
		{
			name: "invalid_threshold_override_effort_lt_checklist",
			in: TaskBriefFeatures{
				Purpose:        "Implement protocol migration",
				CostTier:       "complex",
				OwnedPathCount: 4,
				ChecklistBPS:   7500,
				EffortBPS:      5000,
				CanRaiseEffort: true,
			},
			wantBasis: "invalid_thresholds",
		},
	}

	for _, tc := range failCases {
		t.Run(tc.name, func(t *testing.T) {
			got := PredictV2(tc.in)
			if !got.Abstained || got.Action != ActionNormal || got.ChecklistRecommended || got.EffortRecommended {
				t.Fatalf("expected fail-closed normal abstention, got %+v", got)
			}
			if got.Basis != tc.wantBasis {
				t.Fatalf("basis = %q, want %q", got.Basis, tc.wantBasis)
			}
		})
	}

	badModels := []ModelV2{
		{},
		func() ModelV2 { m := DefaultModelV2(); m.Temperature = 0; return m }(),
		func() ModelV2 { m := DefaultModelV2(); m.Weights[3] = math.NaN(); return m }(),
		func() ModelV2 { m := DefaultModelV2(); m.BaseRate = 1.0; return m }(),
		func() ModelV2 { m := DefaultModelV2(); m.EffortBPS = m.ChecklistBPS - 1; return m }(),
	}
	validTask := TaskBriefFeatures{Purpose: "Update scheduler", CostTier: "complex", OwnedPathCount: 3, CanRaiseEffort: true}
	for i, bm := range badModels {
		if err := bm.Validate(); err == nil {
			t.Fatalf("badModels[%d].Validate() unexpectedly succeeded", i)
		}
		res := PredictV2WithModel(bm, "bad", validTask)
		if !res.Abstained || res.Action != ActionNormal {
			t.Fatalf("badModels[%d] did not fail closed: %+v", i, res)
		}
	}

	bigUTF8 := strings.Repeat("αβγδε ", MaxBriefBytes/2)
	capped := capText(bigUTF8, MaxBriefBytes)
	if len(capped) > MaxBriefBytes || !utf8.ValidString(capped) {
		t.Fatalf("capText produced invalid UTF-8 or exceeded bound: len=%d valid=%v", len(capped), utf8.ValidString(capped))
	}
	rBig := PredictV2(TaskBriefFeatures{
		Purpose:        bigUTF8,
		CostTier:       "standard",
		OwnedPathCount: 1,
	})
	if rBig.Abstained || rBig.CalibratedProbability <= 0 || rBig.CalibratedProbability >= 1 {
		t.Fatalf("oversized UTF-8 brief failed: %+v", rBig)
	}
}

func TestV2StructLayoutPointersBeforeScalars(t *testing.T) {
	checkLayout := func(name string, typ reflect.Type) {
		t.Helper()
		seenScalar := false
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			hasPtr := typeContainsPointer(f.Type)
			if hasPtr && seenScalar {
				t.Fatalf("%s.%s (%s) contains pointers after scalar fields; place pointer-bearing fields first", name, f.Name, f.Type)
			}
			if !hasPtr {
				seenScalar = true
			}
		}
	}

	checkLayout("TaskBriefFeatures", reflect.TypeOf(TaskBriefFeatures{}))
	checkLayout("ResultV2", reflect.TypeOf(ResultV2{}))
	checkLayout("StarterPrior", reflect.TypeOf(StarterPrior{}))
	checkLayout("ModelV2", reflect.TypeOf(ModelV2{}))
	checkLayout("TrainingExample", reflect.TypeOf(TrainingExample{}))
	checkLayout("TrainConfig", reflect.TypeOf(TrainConfig{}))
	checkLayout("CalibrationMetrics", reflect.TypeOf(CalibrationMetrics{}))
	checkLayout("FoldResult", reflect.TypeOf(FoldResult{}))
	checkLayout("TrainResult", reflect.TypeOf(TrainResult{}))
}

func typeContainsPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.String, reflect.Slice, reflect.Map, reflect.Ptr, reflect.UnsafePointer, reflect.Interface, reflect.Func, reflect.Chan:
		return true
	case reflect.Array:
		return typeContainsPointer(t.Elem())
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			if typeContainsPointer(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func TestV1RegressionUnchanged(t *testing.T) {
	const wantV1 = "690b95c9cfa0e9aa8831b08cc8cdd03dd7b3eb3fef452cc5dac114588b5ffe05"
	if got := Version(); got != wantV1 {
		t.Fatalf("v1 Version() changed: got %s, want %s", got, wantV1)
	}
	if _, ok := Predict("Other requests"); ok {
		t.Fatal("v1 Predict matched non-prefix brief")
	}
	if score, _ := Predict(Prefix + "func f(x int) int { if x < 0 { return 0 }; return x }"); score <= 0 || score > 1000 {
		t.Fatalf("v1 Predict on legacy prefix = %d, want score in (0, 1000]", score)
	}
}
