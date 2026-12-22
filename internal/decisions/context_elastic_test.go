package decisions

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
)

func testContextSnapshot(now time.Time, mode contextelastic.Mode, armID contextelastic.ArmID) contextelastic.ContextSnapshot {
	arm, _ := contextelastic.ArmMaskFor(armID)
	return contextelastic.ContextSnapshot{
		SchemaVersion:       contextelastic.SchemaVersion,
		VocabularyVersion:   contextelastic.VocabularyVersion,
		VocabularyDigest:    contextelastic.VocabularyDigest(),
		SnapshotID:          "snap_test_01",
		TriggerPoint:        contextelastic.TriggerPostTurn,
		EventID:             "ev_test_01",
		StreamSeq:           1,
		SessionIncarnation:  "sess_test_01",
		ScopeID:             "scope_worker_1",
		TaskID:              "task_alpha",
		TaskGeneration:      1,
		LogicalTurn:         3,
		ToolRound:           1,
		NodePhase:           "implement",
		PlanHead:            "plan_head_01",
		AuthorityEpoch:      1,
		PolicyRevision:      "pol_test_v1",
		ModelRevision:       "model-tier-a",
		PriceRevision:       "price_test_v1",
		CapabilityRevision:  1,
		WorkingSetRevision:  2,
		BudgetRevision:      1,
		Mode:                mode,
		Arm:                 arm,
		Metering:            contextelastic.MeteringToken,
		HostSurface:         contextelastic.HostDirectBuilder,
		Role:                "worker",
		ObservedCoveragePct: 100,
		ActiveBlockCount:    4,
		ActiveTokensEstimate: 12000,
		HardWindowTokens:    128000,
		ElasticTargetTokens: 32000,
		ObservedAt:          now,
		TrustedSource:       true,
	}
}

func testDirectWorkerCaps() contextelastic.HostCapabilities {
	caps := contextelastic.NewHostCapabilities(contextelastic.HostDirectBuilder, "worker")
	caps.ObserveTurn = true
	caps.ObserveUsage = true
	caps.AdmitOwned = true
	caps.ProjectMessages = true
	caps.RestoreRef = true
	caps.VerifyEffect = true
	return caps
}

func testScopeHandle(now time.Time) *contextelastic.ScopeHandle {
	return &contextelastic.ScopeHandle{
		HandleID:      "hdl_test_01",
		ScopeID:       "scope_worker_1",
		SourceKind:    "build_success",
		SourceVersion: 1,
		OriginRole:    "worker",
		Purpose:       "task_execution",
		Trust:         contextelastic.TrustObserved,
		ExpiresAt:     now.Add(30 * time.Minute),
	}
}

func testBlockFeatures(id string, pinned, restoreAvail, complete bool) contextelastic.ContextBlockFeatures {
	tier := contextelastic.TierL2
	live := contextelastic.LivenessDormant
	if pinned {
		tier = contextelastic.TierL0
		live = contextelastic.LivenessPinned
	}
	return contextelastic.ContextBlockFeatures{
		BlockID:                  id,
		SourceKind:               "build_success",
		SourceVersion:            1,
		Tier:                     tier,
		Liveness:                 live,
		Trust:                    contextelastic.TrustObserved,
		SizeTokens:               4096,
		LogSizeBucket:            3,
		AgeTurns:                 10,
		TurnsSinceExplicitUse:    8,
		RepeatedAddressCount:     1,
		VersionChanges:           0,
		PhaseRank:                2,
		DependencyDistance:       3,
		LiveConsumerCount:        0,
		Superseded:               !pinned,
		Pinned:                   pinned,
		RestoreAvailable:         restoreAvail,
		ReconstructionCostTokens: 4096,
		CachePositionRatio:       0.5,
		StructuralOverlapScore:   0.2,
		Certainty:                0.9,
		InventoryComplete:        complete,
	}
}

func newTrapRunner(t *testing.T, transportCalls *atomic.Int64) *ShadowRunner {
	t.Helper()
	cfg := DefaultConfig(t.TempDir())
	cfg.Mode = ModeShadow
	cfg.MaxQPS = -1
	cfg.ABSampleRate = 0
	cfg.QueueCap = 64
	cfg.Transport = &mockTransport{
		fn: func(ctx context.Context, req CreateDecisionRequest) (CreateDecisionResponse, error) {
			transportCalls.Add(1)
			t.Errorf("forbidden external EvaluateSync / Transport.CreateDecision called for model=%q", req.Model)
			return CreateDecisionResponse{}, errors.New("external runner forbidden")
		},
	}
	r, err := NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func TestContextElasticDefaultModeAndRunnerNilAllSpecialists(t *testing.T) {
	t.Setenv(EnvContextElasticMode, "")
	if got := ContextElasticMode(); got != contextelastic.ModeShadow {
		t.Fatalf("expected default mode shadow (Q10), got %q", got)
	}
	t.Setenv(EnvContextElasticMode, "off")
	if got := ContextElasticMode(); got != contextelastic.ModeOff {
		t.Fatalf("expected explicit mode off, got %q", got)
	}
	t.Setenv(EnvContextElasticMode, "bogus")
	if got := ContextElasticMode(); got != contextelastic.ModeOff {
		t.Fatalf("expected unknown mode -> off, got %q", got)
	}
	t.Setenv(EnvContextElasticMode, "shadow")
	if got := ContextElasticMode(); got != contextelastic.ModeShadow {
		t.Fatalf("expected shadow mode, got %q", got)
	}

	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	t.Setenv(EnvContextElasticMode, "")
	b := NewContextElasticBackend(nil, true)
	if !b.Available() || b.Mode != contextelastic.ModeShadow || b.Runner != nil {
		t.Fatalf("unexpected default backend: %+v", b)
	}
	b.Mode = contextelastic.ModeOff
	// Give resident Fari calls headroom under -race and heavy parallel CI load;
	// tight per-call timeout fallback is covered by TestContextElasticFaultInjectionAndZeroEvaluateSync.
	b.CallTimeout = 2 * time.Second

	// 1. Admission (ModeOff keeps OutboundText unmodified; ModeExperiment shortens large build output and keeps small output unchanged).
	rawSmallBuild := strings.Repeat("compiling package item\n", 80) + "warning: unused helper\nbuild succeeded\n"
	rawBuild := strings.Repeat("compiling package item\n", 420) + "warning: unused helper\nbuild succeeded\n"
	hdl := testScopeHandle(now)
	snapOff := testContextSnapshot(now, contextelastic.ModeOff, contextelastic.ArmH)
	caps := testDirectWorkerCaps()
	polOff, err := contextelastic.NewAdmissionPolicy("pol_test_v1", contextelastic.ModeOff, snapOff.Arm, caps)
	if err != nil {
		t.Fatal(err)
	}
	admOff, err := b.EvaluateAdmission(t.Context(), ContextElasticAdmissionInput{
		Policy:   polOff,
		Snapshot: snapOff,
		Request: contextelastic.AdmissionRequest{
			Kind:   contextelastic.AdmissionKindBuildSuccess,
			Handle: hdl,
			BuildSuccess: &contextelastic.BuildSuccessInput{
				RawOutput:        rawBuild,
				Succeeded:        true,
				Warnings:         []string{"unused helper"},
				RestoreAvailable: true,
				Purpose:          "task_execution",
			},
		},
	}, ShadowMeta{TaskName: "adm_off"})
	if err != nil || admOff.FallbackUsed || admOff.Preview.Mutated || admOff.Preview.OutboundText != rawBuild {
		t.Fatalf("ModeOff admission must not mutate: %+v err=%v", admOff, err)
	}
	if admOff.Decision.Observation.PredictedLabel != "keep" {
		t.Fatalf("ModeOff admission predicted_label = %q, want keep", admOff.Decision.Observation.PredictedLabel)
	}
	if admOff.Decision.UsedModel != cogitamusContextAdmissionModel || admOff.Decision.DecisionID == "" {
		t.Fatalf("unexpected admission decision metadata: %+v", admOff.Decision)
	}
	bOffFallback := NewContextElasticBackend(nil, false)
	admOffFB, err := bOffFallback.EvaluateAdmission(t.Context(), ContextElasticAdmissionInput{
		Policy:   polOff,
		Snapshot: snapOff,
		Request: contextelastic.AdmissionRequest{
			Kind:   contextelastic.AdmissionKindBuildSuccess,
			Handle: hdl,
			BuildSuccess: &contextelastic.BuildSuccessInput{
				RawOutput:        rawBuild,
				Succeeded:        true,
				Warnings:         []string{"unused helper"},
				RestoreAvailable: true,
				Purpose:          "task_execution",
			},
		},
	}, ShadowMeta{TaskName: "adm_off_fb"})
	if err != nil || !admOffFB.FallbackUsed || admOffFB.Preview.Mutated || admOffFB.Preview.OutboundText != rawBuild || admOffFB.Decision.Observation.PredictedLabel != "keep" {
		t.Fatalf("ModeOff fallback must keep raw text and predicted_label=keep: %+v err=%v", admOffFB, err)
	}

	bExp := b
	bExp.Mode = contextelastic.ModeExperiment
	snapExp := testContextSnapshot(now, contextelastic.ModeExperiment, contextelastic.ArmH)
	polExp, err := contextelastic.NewAdmissionPolicy("pol_test_v1", contextelastic.ModeExperiment, snapExp.Arm, caps)
	if err != nil {
		t.Fatal(err)
	}
	admSmall, err := bExp.EvaluateAdmission(t.Context(), ContextElasticAdmissionInput{
		Policy:   polExp,
		Snapshot: snapExp,
		Request: contextelastic.AdmissionRequest{
			Kind:   contextelastic.AdmissionKindBuildSuccess,
			Handle: hdl,
			BuildSuccess: &contextelastic.BuildSuccessInput{
				RawOutput:        rawSmallBuild,
				Succeeded:        true,
				Warnings:         []string{"unused helper"},
				RestoreAvailable: true,
				Purpose:          "task_execution",
			},
		},
	}, ShadowMeta{TaskName: "adm_small"})
	if err != nil || admSmall.FallbackUsed || admSmall.Preview.Mutated || admSmall.Preview.OutboundText != rawSmallBuild {
		t.Fatalf("small build widened to full must keep raw OutboundText: mutated=%t eq=%t err=%v", admSmall.Preview.Mutated, admSmall.Preview.OutboundText == rawSmallBuild, err)
	}
	admExp, err := bExp.EvaluateAdmission(t.Context(), ContextElasticAdmissionInput{
		Policy:   polExp,
		Snapshot: snapExp,
		Request: contextelastic.AdmissionRequest{
			Kind:   contextelastic.AdmissionKindBuildSuccess,
			Handle: hdl,
			BuildSuccess: &contextelastic.BuildSuccessInput{
				RawOutput:        rawBuild,
				Succeeded:        true,
				Warnings:         []string{"unused helper"},
				RestoreAvailable: true,
				Purpose:          "task_execution",
			},
		},
	}, ShadowMeta{TaskName: "adm_exp"})
	if err != nil || admExp.FallbackUsed || !admExp.Preview.Mutated || len(admExp.Preview.OutboundText) >= len(rawBuild) {
		t.Fatalf("ModeExperiment build_success should shorten: mutated=%t len=%d/%d err=%v", admExp.Preview.Mutated, len(admExp.Preview.OutboundText), len(rawBuild), err)
	}

	// 2. Value + BlockValueScorer interface.
	pinFeats := testBlockFeatures("blk_pin", true, true, true)
	valRes, err := b.EvaluateValue(t.Context(), pinFeats, ShadowMeta{TaskName: "val_pin"})
	if err != nil || valRes.FallbackUsed || !valRes.Score.KeepRecommended || valRes.Score.Reason != contextelastic.ReasonPinProtected {
		t.Fatalf("pinned value scoring failed: %+v err=%v", valRes, err)
	}
	var scorer contextelastic.BlockValueScorer = b
	if s := scorer.ScoreBlock(pinFeats); !s.KeepRecommended || s.EvictionPriority != 0 {
		t.Fatalf("ScoreBlock must protect pinned block: %+v", s)
	}

	// 3. Context Taper.
	snapExp.ActiveTokensEstimate = 90000
	taperRes, err := bExp.EvaluateContextTaper(t.Context(), ContextElasticTaperInput{
		Snapshot:           snapExp,
		Capabilities:       caps,
		CacheState:         contextelastic.CacheContinuityCold,
		RemainingCalls:     contextelastic.Int64Range{Min: 6, Max: 10},
		ExpectedSavingsUSD: 0.40,
		DormantBlockCount:  4,
		DormantTokens:      8000,
		AtIdleBoundary:     true,
		CleanLease:         true,
		RestoreAvailable:   true,
	}, ShadowMeta{TaskName: "taper_cold"})
	if err != nil || taperRes.FallbackUsed || taperRes.Action != contextelastic.ActionProject {
		t.Fatalf("cold dormant context taper should recommend project: %+v err=%v", taperRes, err)
	}
	taperOff, err := b.EvaluateContextTaper(t.Context(), ContextElasticTaperInput{
		Snapshot:         snapOff,
		Capabilities:     caps,
		CacheState:       contextelastic.CacheContinuityCold,
		RestoreAvailable: true,
	}, ShadowMeta{TaskName: "taper_off"})
	if err != nil || taperOff.Action != contextelastic.ActionKeep || !taperOff.ShadowOnly {
		t.Fatalf("ModeOff taper must stay keep & shadow_only: %+v err=%v", taperOff, err)
	}

	// 4. Restore (authorized explicit vs unauthorized scope).
	rec := &contextelastic.MemoryRecord{
		Meta: contextelastic.BlockMeta{
			BlockID:          "blk_rest_1",
			Scope:            *hdl,
			SourceKind:       "build_success",
			SourceVersion:    1,
			Role:             "worker",
			OriginalPosition: 1,
			TokenEstimate:    2048,
			TokenProvenance:  contextelastic.TokenProvExactProvider,
			Tier:             contextelastic.TierL3,
			Liveness:         contextelastic.LivenessDormant,
			RestoreAvailable: true,
			Trust:            contextelastic.TrustObserved,
			ExpiresAt:        now.Add(20 * time.Minute),
		},
		SourceKey: "src_build_1",
	}
	restOK, err := bExp.EvaluateRestore(t.Context(), ContextElasticRestoreInput{
		Snapshot: snapExp,
		Record:   rec,
		Request: contextelastic.RestoreRequest{
			Now:                   now.Add(time.Minute),
			BlockID:               "blk_rest_1",
			ExpectedSourceVersion: 1,
			Reason:                contextelastic.ReasonRestoreRequested,
			Authz: contextelastic.AuthzContext{
				Now:           now.Add(time.Minute),
				CallerScopeID: "scope_worker_1",
				CallerRole:    "worker",
				CallerPurpose: "task_execution",
			},
		},
	}, ShadowMeta{TaskName: "restore_ok"})
	if err != nil || restOK.FallbackUsed || !restOK.Authorized || restOK.Action != contextelastic.ActionRestore {
		t.Fatalf("authorized explicit restore failed: %+v err=%v", restOK, err)
	}
	restDenied, err := bExp.EvaluateRestore(t.Context(), ContextElasticRestoreInput{
		Snapshot: snapExp,
		Record:   rec,
		Request: contextelastic.RestoreRequest{
			Now:                   now.Add(time.Minute),
			BlockID:               "blk_rest_1",
			ExpectedSourceVersion: 1,
			Reason:                contextelastic.ReasonRestoreRequested,
			Authz: contextelastic.AuthzContext{
				Now:           now.Add(time.Minute),
				CallerScopeID: "other_scope",
				CallerRole:    "worker",
				CallerPurpose: "task_execution",
			},
		},
	}, ShadowMeta{TaskName: "restore_denied"})
	if err != nil || restDenied.Authorized || restDenied.Action != contextelastic.ActionKeep {
		t.Fatalf("cross-scope restore must be denied: %+v err=%v", restDenied, err)
	}

	// 5. Affinity.
	affRes, err := bExp.EvaluateAffinity(t.Context(), ContextElasticAffinityInput{
		CoverageComplete: true,
		Request: contextelastic.AffinityRequest{
			TaskID:            "task_next",
			TaskScopeID:       "scope_worker_1",
			TargetRole:        "worker",
			EvidenceAvailable: true,
			RequiredArtifacts: []contextelastic.ScopedArtifactRef{
				{ScopeID: "scope_worker_1", ArtifactID: "art_1", Version: 1, Tokens: 6000},
			},
			RequiredPathSummaries: []string{"pkg_a", "pkg_b", "pkg_c"},
			Candidates: []contextelastic.WorkerCandidate{
				{
					WorkerID:         "w_reuse",
					ScopeID:          "scope_worker_1",
					Role:             "worker",
					Authorized:       true,
					QuotaOK:          true,
					AvailableSlots:   2,
					LocalityOK:       true,
					Idle:             true,
					CacheCompatible:  true,
					StartupCostUnits: 2.5,
					ScopedArtifacts: []contextelastic.ScopedArtifactRef{
						{ScopeID: "scope_worker_1", ArtifactID: "art_1", Version: 1, Tokens: 6000},
					},
					PathSetSummary: []string{"pkg_a", "pkg_b", "pkg_c"},
				},
			},
		},
	}, ShadowMeta{TaskName: "aff_reuse"})
	if err != nil || affRes.FallbackUsed || affRes.Choice != contextelastic.AffinityChoiceReuseDirect {
		t.Fatalf("clean eligible affinity should choose reuse_direct: %+v err=%v", affRes, err)
	}

	// 6. Arbiter V2.
	breakEvenWin := cogitamus.KVEconClearWin
	arbRes, err := bExp.EvaluateArbiterV2(t.Context(), ContextElasticArbiterInput{
		Snapshot:             snapExp,
		Capabilities:         caps,
		AdmissionProposal:    cogitamus.ContextAdmissionExcerpt,
		ContextTaperProposal: cogitamus.ContextTaperPrune,
		ModelTaperProposal:   cogitamus.TaperActionModel,
		JointBreakEvenBin:    &breakEvenWin,
		AtIdleBoundary:       true,
		CleanLease:           true,
		RestoreAvailable:     true,
		CanEscalate:          true,
	}, ShadowMeta{TaskName: "arb_joint"})
	if err != nil || arbRes.FallbackUsed || arbRes.ElasticDecision == nil {
		t.Fatalf("arbiter v2 failed: %+v err=%v", arbRes, err)
	}
	if err := arbRes.ElasticDecision.Validate(); err != nil {
		t.Fatalf("arbiter ElasticDecision invalid: %v", err)
	}
}

func TestContextElasticFaultInjectionAllSpecialistsNeverCallEvaluateSync(t *testing.T) {
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	var transportCalls atomic.Int64
	runner := newTrapRunner(t, &transportCalls)
	snap := testContextSnapshot(now, contextelastic.ModeExperiment, contextelastic.ArmH)
	caps := testDirectWorkerCaps()
	pol, err := contextelastic.NewAdmissionPolicy("pol_test_v1", contextelastic.ModeExperiment, snap.Arm, caps)
	if err != nil {
		t.Fatal(err)
	}
	hdl := testScopeHandle(now)
	validAdmIn := ContextElasticAdmissionInput{
		Policy:   pol,
		Snapshot: snap,
		Request: contextelastic.AdmissionRequest{
			Kind:        contextelastic.AdmissionKindUnknown,
			RawFallback: "raw tool output",
		},
	}
	validFeats := testBlockFeatures("blk_val_1", false, true, true)
	validTaperIn := ContextElasticTaperInput{
		Snapshot:         snap,
		Capabilities:     caps,
		CacheState:       contextelastic.CacheContinuityCold,
		RestoreAvailable: true,
	}
	validRec := &contextelastic.MemoryRecord{
		Meta: contextelastic.BlockMeta{
			BlockID:          "blk_r1",
			Scope:            *hdl,
			SourceKind:       "build_success",
			SourceVersion:    1,
			Role:             "worker",
			OriginalPosition: 1,
			TokenEstimate:    1024,
			TokenProvenance:  contextelastic.TokenProvExactProvider,
			Tier:             contextelastic.TierL3,
			Liveness:         contextelastic.LivenessDormant,
			RestoreAvailable: true,
			Trust:            contextelastic.TrustObserved,
			ExpiresAt:        now.Add(20 * time.Minute),
		},
		SourceKey: "src_1",
	}
	validRestoreIn := ContextElasticRestoreInput{
		Snapshot: snap,
		Record:   validRec,
		Request: contextelastic.RestoreRequest{
			Now:                   now.Add(time.Minute),
			BlockID:               "blk_r1",
			ExpectedSourceVersion: 1,
			Reason:                contextelastic.ReasonRestoreRequested,
			Authz: contextelastic.AuthzContext{
				Now:           now.Add(time.Minute),
				CallerScopeID: "scope_worker_1",
				CallerRole:    "worker",
				CallerPurpose: "task_execution",
			},
		},
	}
	validAffinityIn := ContextElasticAffinityInput{
		CoverageComplete: true,
		Request: contextelastic.AffinityRequest{
			TaskID:            "task_a",
			TaskScopeID:       "scope_worker_1",
			TargetRole:        "worker",
			EvidenceAvailable: true,
			RequiredArtifacts: []contextelastic.ScopedArtifactRef{{ScopeID: "scope_worker_1", ArtifactID: "art_1", Version: 1, Tokens: 1000}},
			Candidates: []contextelastic.WorkerCandidate{{
				WorkerID: "w1", ScopeID: "scope_worker_1", Role: "worker", Authorized: true, QuotaOK: true, AvailableSlots: 1, LocalityOK: true, Idle: true,
			}},
		},
	}
	validArbiterIn := ContextElasticArbiterInput{
		Snapshot:         snap,
		Capabilities:     caps,
		RestoreAvailable: true,
		CanEscalate:      true,
	}

	type faultCase struct {
		name  string
		setup func(*ContextElasticBackend)
	}
	faultCases := []faultCase{
		{
			name: "resident_disabled",
			setup: func(b *ContextElasticBackend) {
				b.Resident = false
			},
		},
		{
			name: "timeout",
			setup: func(b *ContextElasticBackend) {
				b.CallTimeout = 5 * time.Millisecond
				b.hooks = &contextElasticHooks{
					admission: func(ctx context.Context, _ cogitamus.ContextAdmissionInput) (cogitamus.ContextAdmissionResult, error) {
						<-ctx.Done()
						return cogitamus.ContextAdmissionResult{}, ctx.Err()
					},
					value: func(ctx context.Context, _ cogitamus.ContextValueInput) (cogitamus.ContextValueResult, error) {
						<-ctx.Done()
						return cogitamus.ContextValueResult{}, ctx.Err()
					},
					taper: func(ctx context.Context, _ cogitamus.ContextTaperInput) (cogitamus.ContextTaperResult, error) {
						<-ctx.Done()
						return cogitamus.ContextTaperResult{}, ctx.Err()
					},
					restore: func(ctx context.Context, _ cogitamus.ContextRestoreInput) (cogitamus.ContextRestoreResult, error) {
						<-ctx.Done()
						return cogitamus.ContextRestoreResult{}, ctx.Err()
					},
					affinity: func(ctx context.Context, _ cogitamus.ContextAffinityInput) (cogitamus.ContextAffinityResult, error) {
						<-ctx.Done()
						return cogitamus.ContextAffinityResult{}, ctx.Err()
					},
					arbiter: func(ctx context.Context, _ cogitamus.ContextArbiterV2Input) (cogitamus.ContextArbiterV2Result, error) {
						<-ctx.Done()
						return cogitamus.ContextArbiterV2Result{}, ctx.Err()
					},
				}
			},
		},
		{
			name: "panic",
			setup: func(b *ContextElasticBackend) {
				b.hooks = &contextElasticHooks{
					admission: func(context.Context, cogitamus.ContextAdmissionInput) (cogitamus.ContextAdmissionResult, error) {
						panic("boom /var/tmp/secret/path sk-proj-1234567890abcdef")
					},
					value: func(context.Context, cogitamus.ContextValueInput) (cogitamus.ContextValueResult, error) {
						panic("value panic")
					},
					taper: func(context.Context, cogitamus.ContextTaperInput) (cogitamus.ContextTaperResult, error) {
						panic("taper panic")
					},
					restore: func(context.Context, cogitamus.ContextRestoreInput) (cogitamus.ContextRestoreResult, error) {
						panic("restore panic")
					},
					affinity: func(context.Context, cogitamus.ContextAffinityInput) (cogitamus.ContextAffinityResult, error) {
						panic("affinity panic")
					},
					arbiter: func(context.Context, cogitamus.ContextArbiterV2Input) (cogitamus.ContextArbiterV2Result, error) {
						panic("arbiter panic")
					},
				}
			},
		},
		{
			name: "non_finite",
			setup: func(b *ContextElasticBackend) {
				nan := math.NaN()
				inf := math.Inf(1)
				b.hooks = &contextElasticHooks{
					admission: func(context.Context, cogitamus.ContextAdmissionInput) (cogitamus.ContextAdmissionResult, error) {
						return cogitamus.ContextAdmissionResult{Receipt: "rcpt_1", Confidence: nan}, nil
					},
					value: func(context.Context, cogitamus.ContextValueInput) (cogitamus.ContextValueResult, error) {
						return cogitamus.ContextValueResult{Receipt: "rcpt_2", Reuse1TurnProb: inf, RestoreCostConf: 0.9}, nil
					},
					taper: func(context.Context, cogitamus.ContextTaperInput) (cogitamus.ContextTaperResult, error) {
						return cogitamus.ContextTaperResult{Receipt: "rcpt_3", Confidence: inf, UrgencyConf: 0.9}, nil
					},
					restore: func(context.Context, cogitamus.ContextRestoreInput) (cogitamus.ContextRestoreResult, error) {
						return cogitamus.ContextRestoreResult{Receipt: "rcpt_4", Confidence: 0.9, RankConf: nan, DisableEvictionProb: 0.1}, nil
					},
					affinity: func(context.Context, cogitamus.ContextAffinityInput) (cogitamus.ContextAffinityResult, error) {
						return cogitamus.ContextAffinityResult{Receipt: "rcpt_5", Confidence: 0.9, RiskProb: nan, SavingsConf: 0.9}, nil
					},
					arbiter: func(context.Context, cogitamus.ContextArbiterV2Input) (cogitamus.ContextArbiterV2Result, error) {
						return cogitamus.ContextArbiterV2Result{Receipt: "rcpt_6", TierCap: 2, Confidence: nan}, nil
					},
				}
			},
		},
		{
			name: "bad_frame",
			setup: func(b *ContextElasticBackend) {
				b.hooks = &contextElasticHooks{
					admission: func(context.Context, cogitamus.ContextAdmissionInput) (cogitamus.ContextAdmissionResult, error) {
						return cogitamus.ContextAdmissionResult{Receipt: "", Action: 99, Confidence: 0.95}, nil
					},
					value: func(context.Context, cogitamus.ContextValueInput) (cogitamus.ContextValueResult, error) {
						return cogitamus.ContextValueResult{Receipt: "bad\x00frame", RestoreCostClass: 9, RestoreCostConf: 0.95}, nil
					},
					taper: func(context.Context, cogitamus.ContextTaperInput) (cogitamus.ContextTaperResult, error) {
						return cogitamus.ContextTaperResult{Receipt: "rcpt_3", Action: 99, Confidence: 0.95, UrgencyConf: 0.9}, nil
					},
					restore: func(context.Context, cogitamus.ContextRestoreInput) (cogitamus.ContextRestoreResult, error) {
						return cogitamus.ContextRestoreResult{Receipt: "", Action: cogitamus.ContextRestoreImmediate, Confidence: 0.95}, nil
					},
					affinity: func(context.Context, cogitamus.ContextAffinityInput) (cogitamus.ContextAffinityResult, error) {
						return cogitamus.ContextAffinityResult{}, errors.New("cogitamus: invalid context_affinity_v1 reply")
					},
					arbiter: func(context.Context, cogitamus.ContextArbiterV2Input) (cogitamus.ContextArbiterV2Result, error) {
						return cogitamus.ContextArbiterV2Result{Receipt: "rcpt_6", Directive: 99, TierCap: 0, Confidence: 0.95}, nil
					},
				}
			},
		},
		{
			name: "low_confidence",
			setup: func(b *ContextElasticBackend) {
				b.MinConfidence = 0.70
				b.hooks = &contextElasticHooks{
					admission: func(context.Context, cogitamus.ContextAdmissionInput) (cogitamus.ContextAdmissionResult, error) {
						return cogitamus.ContextAdmissionResult{Receipt: "rcpt_1", Action: cogitamus.ContextAdmissionExcerpt, Confidence: 0.25}, nil
					},
					value: func(context.Context, cogitamus.ContextValueInput) (cogitamus.ContextValueResult, error) {
						return cogitamus.ContextValueResult{Receipt: "rcpt_2", RestoreCostConf: 0.25}, nil
					},
					taper: func(context.Context, cogitamus.ContextTaperInput) (cogitamus.ContextTaperResult, error) {
						return cogitamus.ContextTaperResult{Receipt: "rcpt_3", Action: cogitamus.ContextTaperCompact, Confidence: 0.25, UrgencyConf: 0.9}, nil
					},
					restore: func(context.Context, cogitamus.ContextRestoreInput) (cogitamus.ContextRestoreResult, error) {
						return cogitamus.ContextRestoreResult{Receipt: "rcpt_4", Action: cogitamus.ContextRestoreAbstain, Confidence: 0.25, RankConf: 0.8}, nil
					},
					affinity: func(context.Context, cogitamus.ContextAffinityInput) (cogitamus.ContextAffinityResult, error) {
						return cogitamus.ContextAffinityResult{Receipt: "rcpt_5", Choice: cogitamus.ContextAffinityReuseDirect, Confidence: 0.25, SavingsConf: 0.8}, nil
					},
					arbiter: func(context.Context, cogitamus.ContextArbiterV2Input) (cogitamus.ContextArbiterV2Result, error) {
						return cogitamus.ContextArbiterV2Result{Receipt: "rcpt_6", Directive: cogitamus.ContextArbiterModelStep, TierCap: 2, Confidence: 0.25}, nil
					},
				}
			},
		},
	}

	baseGoroutines := runtime.NumGoroutine()
	for _, tc := range faultCases {
		t.Run(tc.name, func(t *testing.T) {
			b := NewContextElasticBackend(runner, true)
			b.Mode = contextelastic.ModeExperiment
			tc.setup(&b)

			aRes, err := b.EvaluateAdmission(t.Context(), validAdmIn, ShadowMeta{})
			if err != nil || !aRes.FallbackUsed || aRes.FallbackReason != contextelastic.ReasonFallbackDeterministic || aRes.Preview.OutboundText != "raw tool output" {
				t.Fatalf("admission fallback failed: %+v err=%v", aRes, err)
			}

			vRes, err := b.EvaluateValue(t.Context(), validFeats, ShadowMeta{})
			if err != nil || !vRes.FallbackUsed || vRes.FallbackReason != contextelastic.ReasonFallbackDeterministic || vRes.Score.BlockID != "blk_val_1" {
				t.Fatalf("value fallback failed: %+v err=%v", vRes, err)
			}

			tRes, err := b.EvaluateContextTaper(t.Context(), validTaperIn, ShadowMeta{})
			if err != nil || !tRes.FallbackUsed || tRes.Action != contextelastic.ActionKeep {
				t.Fatalf("taper fallback failed: %+v err=%v", tRes, err)
			}

			rRes, err := b.EvaluateRestore(t.Context(), validRestoreIn, ShadowMeta{})
			if err != nil || !rRes.FallbackUsed || rRes.Action != contextelastic.ActionRestore {
				t.Fatalf("explicit authorized restore fallback failed: %+v err=%v", rRes, err)
			}

			afRes, err := b.EvaluateAffinity(t.Context(), validAffinityIn, ShadowMeta{})
			if err != nil || !afRes.FallbackUsed || afRes.Affinity.Recommended == nil {
				t.Fatalf("affinity fallback failed: %+v err=%v", afRes, err)
			}

			arRes, err := b.EvaluateArbiterV2(t.Context(), validArbiterIn, ShadowMeta{})
			if err != nil || !arRes.FallbackUsed || arRes.Action != contextelastic.ActionKeep {
				t.Fatalf("arbiter fallback failed: %+v err=%v", arRes, err)
			}
		})
	}

	// Invalid inputs across all 6 specialists must also fall back deterministically without calling EvaluateSync.
	t.Run("invalid_inputs", func(t *testing.T) {
		b := NewContextElasticBackend(runner, true)
		b.Mode = contextelastic.ModeExperiment

		badAdm := validAdmIn
		badAdm.Snapshot.SnapshotID = ""
		if r, err := b.EvaluateAdmission(t.Context(), badAdm, ShadowMeta{}); err != nil || !r.FallbackUsed {
			t.Fatalf("invalid admission did not fall back cleanly: %+v err=%v", r, err)
		}

		badVal := validFeats
		badVal.Tier = "L9"
		badVal.Certainty = math.NaN()
		if r, err := b.EvaluateValue(t.Context(), badVal, ShadowMeta{}); err != nil || !r.FallbackUsed || !r.Score.KeepRecommended {
			t.Fatalf("invalid value did not fall back safely: %+v err=%v", r, err)
		}

		badTaper := validTaperIn
		badTaper.RecentErrorCount = -3
		badTaper.CacheBustUSD = math.NaN()
		if r, err := b.EvaluateContextTaper(t.Context(), badTaper, ShadowMeta{}); err != nil || !r.FallbackUsed || r.Action != contextelastic.ActionKeep {
			t.Fatalf("invalid taper did not fall back safely: %+v err=%v", r, err)
		}

		badRest := validRestoreIn
		badRest.Snapshot.SnapshotID = ""
		if r, err := b.EvaluateRestore(t.Context(), badRest, ShadowMeta{}); err != nil || !r.FallbackUsed || r.Action != contextelastic.ActionKeep {
			t.Fatalf("invalid restore did not fall back safely: %+v err=%v", r, err)
		}

		badAff := validAffinityIn
		badAff.Request.TaskID = "/var/tmp/bad"
		if r, err := b.EvaluateAffinity(t.Context(), badAff, ShadowMeta{}); err != nil || !r.FallbackUsed {
			t.Fatalf("invalid affinity did not fall back safely: %+v err=%v", r, err)
		}

		badArb := validArbiterIn
		badArb.AdmissionProposal = 99
		badArb.BreakEvenMargin = math.Inf(1)
		if r, err := b.EvaluateArbiterV2(t.Context(), badArb, ShadowMeta{}); err != nil || !r.FallbackUsed || r.Action != contextelastic.ActionKeep {
			t.Fatalf("invalid arbiter did not fall back safely: %+v err=%v", r, err)
		}
	})

	// Adversarial specialist returning immediate on unauthorized restore MUST be masked to abstain.
	t.Run("restore_authz_mask_overrides_specialist", func(t *testing.T) {
		b := NewContextElasticBackend(runner, true)
		b.hooks = &contextElasticHooks{
			restore: func(context.Context, cogitamus.ContextRestoreInput) (cogitamus.ContextRestoreResult, error) {
				return cogitamus.ContextRestoreResult{
					Receipt:      "rcpt_adv_1",
					Action:       cogitamus.ContextRestoreImmediate,
					PriorityRank: 3,
					Confidence:   0.99,
					RankConf:     0.99,
				}, nil
			},
		}
		unauth := validRestoreIn
		unauth.Request.Authz.CallerScopeID = "wrong_scope"
		res, err := b.EvaluateRestore(t.Context(), unauth, ShadowMeta{})
		if err != nil || res.Authorized || res.Action != contextelastic.ActionKeep || res.PriorityRank != 0 {
			t.Fatalf("unauthorized restore must force abstain: %+v err=%v", res, err)
		}
	})

	// Adversarial taper specialist emitting Compact/Rotate during unsafe boundaries must mask to keep.
	t.Run("taper_streaming_and_rotation_boundary_guards", func(t *testing.T) {
		b := NewContextElasticBackend(runner, true)
		b.Mode = contextelastic.ModeExperiment
		rotCaps := caps
		rotCaps.NativeCompact = true
		rotCaps.FreshSession = true
		rotCaps.AtomicRebind = true

		forcedAct := cogitamus.ContextTaperCompact
		b.hooks = &contextElasticHooks{
			taper: func(context.Context, cogitamus.ContextTaperInput) (cogitamus.ContextTaperResult, error) {
				return cogitamus.ContextTaperResult{
					Receipt:     "rcpt_taper_adv",
					Action:      forcedAct,
					Confidence:  0.99,
					Urgency:     3,
					UrgencyConf: 0.99,
				}, nil
			},
		}

		for _, tc := range []struct {
			name    string
			specAct int
			mod     func(*ContextElasticTaperInput)
			want    contextelastic.ActionKind
		}{
			{
				name:    "streaming_blocks_compact",
				specAct: cogitamus.ContextTaperCompact,
				mod: func(in *ContextElasticTaperInput) {
					in.Snapshot.ActiveTokensEstimate = 1000
					in.Streaming = true
				},
				want: contextelastic.ActionKeep,
			},
			{
				name:    "pending_review_blocks_compact",
				specAct: cogitamus.ContextTaperCompact,
				mod: func(in *ContextElasticTaperInput) {
					in.Snapshot.ActiveTokensEstimate = 1000
					in.PendingReview = true
				},
				want: contextelastic.ActionKeep,
			},
			{
				name:    "incomplete_group_blocks_compact",
				specAct: cogitamus.ContextTaperCompact,
				mod: func(in *ContextElasticTaperInput) {
					in.Snapshot.ActiveTokensEstimate = 1000
					in.IncompleteGroup = true
				},
				want: contextelastic.ActionKeep,
			},
			{
				name:    "non_idle_blocks_rotate",
				specAct: cogitamus.ContextTaperRotate,
				mod: func(in *ContextElasticTaperInput) {
					in.Snapshot.ActiveTokensEstimate = 200000
					in.AtIdleBoundary = false
					in.CleanLease = true
				},
				want: contextelastic.ActionKeep,
			},
			{
				name:    "dirty_lease_blocks_rotate",
				specAct: cogitamus.ContextTaperRotate,
				mod: func(in *ContextElasticTaperInput) {
					in.Snapshot.ActiveTokensEstimate = 200000
					in.AtIdleBoundary = true
					in.CleanLease = false
				},
				want: contextelastic.ActionKeep,
			},
			{
				name:    "clean_idle_allows_rotate",
				specAct: cogitamus.ContextTaperRotate,
				mod: func(in *ContextElasticTaperInput) {
					in.Snapshot.ActiveTokensEstimate = 200000
					in.AtIdleBoundary = true
					in.CleanLease = true
				},
				want: contextelastic.ActionRotate,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				forcedAct = tc.specAct
				in := ContextElasticTaperInput{
					Snapshot:         snap,
					Capabilities:     rotCaps,
					CacheState:       contextelastic.CacheContinuityCold,
					AtIdleBoundary:   true,
					CleanLease:       true,
					RestoreAvailable: true,
				}
				tc.mod(&in)
				res, err := b.EvaluateContextTaper(t.Context(), in, ShadowMeta{})
				if err != nil || res.FallbackUsed || res.Action != tc.want {
					t.Fatalf("%s: got action=%q fallback=%t err=%v, want %q", tc.name, res.Action, res.FallbackUsed, err, tc.want)
				}
			})
		}
	})

	// Adversarial arbiter returning ContextArbiterRestore or unsafe Compact/Rotate must respect mode, caps, role, and boundaries.
	t.Run("arbiter_restore_cap_mode_role_and_boundary_guards", func(t *testing.T) {
		advArbiter := func(dir int) *contextElasticHooks {
			return &contextElasticHooks{
				arbiter: func(context.Context, cogitamus.ContextArbiterV2Input) (cogitamus.ContextArbiterV2Result, error) {
					return cogitamus.ContextArbiterV2Result{
						Receipt:    "rcpt_arb_adv",
						Directive:  dir,
						Confidence: 0.99,
						TierCap:    2,
						EffortCap:  1,
					}, nil
				},
			}
		}

		// 1. ModeOff blocks specialist ContextArbiterRestore when RestoreUrgent == false.
		bOff := NewContextElasticBackend(runner, true)
		bOff.Mode = contextelastic.ModeOff
		bOff.hooks = advArbiter(cogitamus.ContextArbiterRestore)
		snapModeOff := testContextSnapshot(now, contextelastic.ModeOff, contextelastic.ArmH)
		resOff, err := bOff.EvaluateArbiterV2(t.Context(), ContextElasticArbiterInput{
			Snapshot:     snapModeOff,
			Capabilities: caps,
		}, ShadowMeta{})
		if err != nil || resOff.Action != contextelastic.ActionKeep || !resOff.ShadowOnly {
			t.Fatalf("ModeOff must mask specialist ContextArbiterRestore to keep+shadow_only: %+v err=%v", resOff, err)
		}

		// 2. Missing CapRestoreRef masks specialist ContextArbiterRestore AND blocks RestoreUrgent fallback/active.
		noRestoreCaps := caps
		noRestoreCaps.RestoreRef = false
		bExp := NewContextElasticBackend(runner, true)
		bExp.Mode = contextelastic.ModeExperiment
		bExp.hooks = advArbiter(cogitamus.ContextArbiterRestore)
		resNoCap, err := bExp.EvaluateArbiterV2(t.Context(), ContextElasticArbiterInput{
			Snapshot:     snap,
			Capabilities: noRestoreCaps,
		}, ShadowMeta{})
		if err != nil || resNoCap.Action != contextelastic.ActionKeep || resNoCap.ShadowOnly {
			t.Fatalf("missing CapRestoreRef must mask specialist ContextArbiterRestore to keep: %+v err=%v", resNoCap, err)
		}
		resUrgentNoCap, err := bExp.EvaluateArbiterV2(t.Context(), ContextElasticArbiterInput{
			Snapshot:      snap,
			Capabilities:  noRestoreCaps,
			RestoreUrgent: true,
		}, ShadowMeta{})
		if err != nil || resUrgentNoCap.Action != contextelastic.ActionKeep {
			t.Fatalf("missing CapRestoreRef must also mask RestoreUrgent to keep: %+v err=%v", resUrgentNoCap, err)
		}

		// 3. ModeShadow keeps ShadowOnly=true when specialist recommends ContextArbiterRestore without RestoreUrgent.
		bShadow := NewContextElasticBackend(runner, true)
		bShadow.Mode = contextelastic.ModeShadow
		bShadow.hooks = advArbiter(cogitamus.ContextArbiterRestore)
		snapSh := testContextSnapshot(now, contextelastic.ModeShadow, contextelastic.ArmH)
		resShadow, err := bShadow.EvaluateArbiterV2(t.Context(), ContextElasticArbiterInput{
			Snapshot:     snapSh,
			Capabilities: caps,
		}, ShadowMeta{})
		if err != nil || resShadow.Action != contextelastic.ActionRestore || !resShadow.ShadowOnly {
			t.Fatalf("ModeShadow non-urgent restore must remain shadow_only: %+v err=%v", resShadow, err)
		}

		// 3b. Unauthorized role (verifier) masks ContextArbiterContextStep(Compact) and ContextArbiterModelStep to keep.
		rotCaps := caps
		rotCaps.NativeCompact = true
		rotCaps.FreshSession = true
		rotCaps.AtomicRebind = true
		snapVerifier := snap
		snapVerifier.Role = "verifier"
		bExp.hooks = advArbiter(cogitamus.ContextArbiterContextStep)
		resVerif, err := bExp.EvaluateArbiterV2(t.Context(), ContextElasticArbiterInput{
			Snapshot:             snapVerifier,
			Capabilities:         rotCaps,
			ContextTaperProposal: cogitamus.ContextTaperCompact,
			AtIdleBoundary:       true,
			CleanLease:           true,
		}, ShadowMeta{})
		if err != nil || resVerif.Action != contextelastic.ActionKeep {
			t.Fatalf("verifier role must block arbiter context mutation: %+v err=%v", resVerif, err)
		}
		bExp.hooks = advArbiter(cogitamus.ContextArbiterModelStep)
		resVerifModel, err := bExp.EvaluateArbiterV2(t.Context(), ContextElasticArbiterInput{
			Snapshot:           snapVerifier,
			Capabilities:       rotCaps,
			ModelTaperProposal: cogitamus.TaperActionModel,
			AtIdleBoundary:     true,
			CleanLease:         true,
		}, ShadowMeta{})
		if err != nil || resVerifModel.Action != contextelastic.ActionKeep {
			t.Fatalf("verifier role must block arbiter model mutation: %+v err=%v", resVerifModel, err)
		}

		// 4. Streaming / PendingReview / IncompleteGroup / non-idle Rotate guards in arbiter.
		bExp.hooks = advArbiter(cogitamus.ContextArbiterContextStep)
		for _, tc := range []struct {
			name string
			mod  func(*ContextElasticArbiterInput)
		}{
			{
				name: "streaming_compact",
				mod: func(in *ContextElasticArbiterInput) {
					in.ContextTaperProposal = cogitamus.ContextTaperCompact
					in.Streaming = true
				},
			},
			{
				name: "pending_review_compact",
				mod: func(in *ContextElasticArbiterInput) {
					in.ContextTaperProposal = cogitamus.ContextTaperCompact
					in.PendingReview = true
				},
			},
			{
				name: "incomplete_group_compact",
				mod: func(in *ContextElasticArbiterInput) {
					in.ContextTaperProposal = cogitamus.ContextTaperCompact
					in.IncompleteGroup = true
				},
			},
			{
				name: "non_idle_rotate",
				mod: func(in *ContextElasticArbiterInput) {
					in.ContextTaperProposal = cogitamus.ContextTaperRotate
					in.AtIdleBoundary = false
					in.CleanLease = true
				},
			},
			{
				name: "dirty_lease_rotate",
				mod: func(in *ContextElasticArbiterInput) {
					in.ContextTaperProposal = cogitamus.ContextTaperRotate
					in.AtIdleBoundary = true
					in.CleanLease = false
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				in := ContextElasticArbiterInput{
					Snapshot:       snap,
					Capabilities:   rotCaps,
					AtIdleBoundary: true,
					CleanLease:     true,
				}
				tc.mod(&in)
				r, err := bExp.EvaluateArbiterV2(t.Context(), in, ShadowMeta{})
				if err != nil || r.Action != contextelastic.ActionKeep {
					t.Fatalf("%s: expected keep, got %+v err=%v", tc.name, r, err)
				}
			})
		}
	})

	// Value adapter must preserve Certainty<0.5, HasUnknown, and LiveConsumerCount>0 protections,
	// and ArbiterV2 must preserve JointSolver TargetModel/TargetEffort/EstimatedCost when aligned.
	t.Run("value_safety_and_arbiter_joint_preservation", func(t *testing.T) {
		b := NewContextElasticBackend(runner, true)
		b.Mode = contextelastic.ModeExperiment
		b.hooks = &contextElasticHooks{
			value: func(context.Context, cogitamus.ContextValueInput) (cogitamus.ContextValueResult, error) {
				return cogitamus.ContextValueResult{
					Receipt:          "rcpt_val_adv",
					Reuse1TurnProb:   0.05,
					Reuse4TurnsProb:  0.05,
					Reuse16TurnsProb: 0.05,
					MissRiskProb:     0.05,
					RestoreCostConf:  0.95,
					KeepRecommended:  false,
				}, nil
			},
			arbiter: func(context.Context, cogitamus.ContextArbiterV2Input) (cogitamus.ContextArbiterV2Result, error) {
				return cogitamus.ContextArbiterV2Result{
					Receipt:    "rcpt_arb_joint",
					Directive:  cogitamus.ContextArbiterModelStep,
					Confidence: 0.95,
					TierCap:    2,
					EffortCap:  2,
				}, nil
			},
		}

		lowCert := validFeats
		lowCert.Certainty = 0.25
		if r, err := b.EvaluateValue(t.Context(), lowCert, ShadowMeta{}); err != nil || !r.Score.KeepRecommended || r.Score.Reason != contextelastic.ReasonUncertainBenefit {
			t.Fatalf("low Certainty must protect block: %+v err=%v", r, err)
		}

		hasUnk := validFeats
		hasUnk.HasUnknown = true
		if r, err := b.EvaluateValue(t.Context(), hasUnk, ShadowMeta{}); err != nil || !r.Score.KeepRecommended || r.Score.Reason != contextelastic.ReasonMissingEvidence {
			t.Fatalf("HasUnknown must protect block: %+v err=%v", r, err)
		}

		liveCons := validFeats
		liveCons.LiveConsumerCount = 1
		if r, err := b.EvaluateValue(t.Context(), liveCons, ShadowMeta{}); err != nil || !r.Score.KeepRecommended || r.Score.Reason != contextelastic.ReasonActiveGroupProtected {
			t.Fatalf("LiveConsumerCount>0 must protect block: %+v err=%v", r, err)
		}

		modelCaps := caps
		modelCaps.ObserveTurn = true
		modelCaps.ObserveUsage = true
		snapJoint := testContextSnapshot(now, contextelastic.ModeExperiment, contextelastic.ArmB)
		jReq := &contextelastic.JointSolveRequest{
			Now:                  now,
			Snapshot:             snapJoint,
			Capabilities:         modelCaps,
			Pricing: &contextelastic.PriceSchedule{
				PriceRevision: "price_test_v1",
				Models: map[string]contextelastic.ModelPricing{
					"model-tier-c": {
						Model:              "model-tier-c",
						Metering:           contextelastic.MeteringToken,
						UncachedInputPer1M: 10.0,
						CacheReadPer1M:     1.0,
						CacheWritePer1M:    12.5,
						OutputPer1M:        30.0,
					},
					"model-tier-a": {
						Model:              "model-tier-a",
						Metering:           contextelastic.MeteringToken,
						UncachedInputPer1M: 1.0,
						CacheReadPer1M:     0.1,
						CacheWritePer1M:    1.25,
						OutputPer1M:        4.0,
					},
				},
			},
			CurrentModel:         "model-tier-c",
			CurrentEffort:        "high",
			CurrentContextTokens: 16000,
			ExpectedOutputTokens: 800,
			Metering:             contextelastic.MeteringToken,
			CacheState:           contextelastic.CacheContinuityWarm,
			CoverageComplete:     true,
			RestoreAvailable:     true,
			RemainingCalls:       contextelastic.Int64Range{Min: 4, Max: 4},
			Options: []contextelastic.JointOption{
				{
					CandidateID:  "cand_switch_a",
					Action:       contextelastic.ActionChangeModel,
					TargetModel:  "model-tier-a",
					TargetEffort: "medium",
					Confidence:   0.9,
				},
			},
		}
		resJoint, err := b.EvaluateArbiterV2(t.Context(), ContextElasticArbiterInput{
			JointRequest:       jReq,
			ModelTaperProposal: cogitamus.TaperActionModel,
			AtIdleBoundary:     true,
			CleanLease:         true,
			RestoreAvailable:   true,
		}, ShadowMeta{})
		if err != nil || resJoint.FallbackUsed || resJoint.Action != contextelastic.ActionChangeModel {
			t.Fatalf("joint-aligned arbiter failed: %+v err=%v", resJoint, err)
		}
		if resJoint.ElasticDecision == nil || resJoint.ElasticDecision.SelectedCandidate.TargetModel != "model-tier-a" || resJoint.ElasticDecision.SelectedCandidate.TargetEffort != "medium" || resJoint.ElasticDecision.SelectedCandidate.EstimatedCost.TotalUnits <= 0 {
			t.Fatalf("arbiter dropped JointSolver candidate metadata: %+v", resJoint.ElasticDecision)
		}
	})

	if transportCalls.Load() != 0 {
		t.Fatalf("EvaluateSync / Transport.CreateDecision was called %d times, want 0", transportCalls.Load())
	}
	if delta := runtime.NumGoroutine() - baseGoroutines; delta > 8 {
		t.Fatalf("unexpected goroutine growth after fault tests: delta=%d", delta)
	}
}

func TestContextElasticBatchBlockScoringBounded(t *testing.T) {
	var transportCalls atomic.Int64
	runner := newTrapRunner(t, &transportCalls)
	b := NewContextElasticBackend(runner, true)
	// Give resident Fari calls headroom under -race and heavy parallel CI load.
	b.CallTimeout = 2 * time.Second

	blocks := make([]contextelastic.ContextBlockFeatures, 120)
	for i := range blocks {
		blocks[i] = testBlockFeatures(fmt.Sprintf("blk_%03d", i), i == 0, true, true)
	}
	// Inject one invalid block mid-batch to confirm safe per-item isolation.
	blocks[10].BlockID = "/var/tmp/bad_block"

	res, err := b.EvaluateValueBatch(t.Context(), blocks, ContextElasticBatchOptions{
		MaxResidentBlocks: 12,
		Deadline:          20 * time.Second,
	}, ShadowMeta{TaskName: "batch_bound"})
	if err != nil {
		t.Fatalf("EvaluateValueBatch: %v", err)
	}
	if res.ProcessedCount != 120 || len(res.Scores) != 120 || res.ResidentCount != 12 || res.FallbackCount != 108 || !res.Bounded || !res.FallbackUsed {
		t.Fatalf("unexpected bounded batch result: %+v", res)
	}
	if !res.Scores[0].KeepRecommended || !res.Scores[10].KeepRecommended || strings.Contains(res.Scores[10].BlockID, "/var/tmp") {
		t.Fatalf("pin or invalid block redaction failed: pin=%+v bad=%+v", res.Scores[0], res.Scores[10])
	}

	// Deadline-bounded batch terminates quickly and fills remaining scores deterministically.
	bSlow := NewContextElasticBackend(nil, true)
	bSlow.CallTimeout = 2 * time.Second
	bSlow.hooks = &contextElasticHooks{
		value: func(ctx context.Context, _ cogitamus.ContextValueInput) (cogitamus.ContextValueResult, error) {
			select {
			case <-time.After(60 * time.Millisecond):
				return cogitamus.ContextValueResult{Receipt: "rcpt_slow", RestoreCostConf: 0.9}, nil
			case <-ctx.Done():
				return cogitamus.ContextValueResult{}, ctx.Err()
			}
		},
	}
	start := time.Now()
	timedRes, err := bSlow.EvaluateValueBatch(t.Context(), blocks[:20], ContextElasticBatchOptions{
		MaxResidentBlocks: 20,
		Deadline:          25 * time.Millisecond,
	}, ShadowMeta{})
	if err != nil || !timedRes.Bounded || len(timedRes.Scores) != 20 || timedRes.ResidentCount >= 20 || time.Since(start) > time.Second {
		t.Fatalf("deadline-bounded batch failed: %+v elapsed=%v err=%v", timedRes, time.Since(start), err)
	}
	if transportCalls.Load() != 0 {
		t.Fatalf("expected 0 external transport calls, got %d", transportCalls.Load())
	}
}

func TestContextElasticAsyncRedactedObservationSink(t *testing.T) {
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	var transportCalls atomic.Int64
	runner := newTrapRunner(t, &transportCalls)

	b := NewContextElasticBackend(runner, true)
	b.Mode = contextelastic.ModeShadow
	snap := testContextSnapshot(now, contextelastic.ModeShadow, contextelastic.ArmH)
	caps := testDirectWorkerCaps()
	pol, err := contextelastic.NewAdmissionPolicy("pol_test_v1", contextelastic.ModeShadow, snap.Arm, caps)
	if err != nil {
		t.Fatal(err)
	}

	dirtyMeta := ShadowMeta{
		SwarmID:       "swm-20261220-010203-deadbeef",
		TaskName:      "inspect /var/tmp/secret/auth.go for alice@example.com",
		RunID:         "sk-proj-1234567890abcdef1234",
		NodeID:        "prompt: system_prompt leak",
		BaselineLabel: "Bearer super_secret_token_999",
	}

	if _, err := b.EvaluateAdmission(t.Context(), ContextElasticAdmissionInput{
		Policy:   pol,
		Snapshot: snap,
		Request: contextelastic.AdmissionRequest{
			Kind:        contextelastic.AdmissionKindUnknown,
			RawFallback: "Authorization: Bearer raw_secret_payload_12345 at /var/tmp/secret.txt",
		},
	}, dirtyMeta); err != nil {
		t.Fatal(err)
	}
	if _, err := b.EvaluateValue(t.Context(), testBlockFeatures("blk_sink_1", false, true, true), dirtyMeta); err != nil {
		t.Fatal(err)
	}

	// Also test fault-panic sink redaction.
	bPanic := b
	bPanic.hooks = &contextElasticHooks{
		taper: func(context.Context, cogitamus.ContextTaperInput) (cogitamus.ContextTaperResult, error) {
			panic("secret panic at /var/tmp/private/key.pem token=sk-proj-9999999999abcdef")
		},
	}
	if _, err := bPanic.EvaluateContextTaper(t.Context(), ContextElasticTaperInput{
		Snapshot:         snap,
		Capabilities:     caps,
		CacheState:       contextelastic.CacheContinuityCold,
		RestoreAvailable: true,
	}, dirtyMeta); err != nil {
		t.Fatal(err)
	}

	flushCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := runner.Flush(flushCtx); err != nil {
		t.Fatalf("runner.Flush: %v", err)
	}

	evals, err := runner.Store().ListJoinedEvaluations(flushCtx, ScorecardFilter{})
	if err != nil {
		t.Fatalf("ListJoinedEvaluations: %v", err)
	}
	if len(evals) != 3 {
		t.Fatalf("expected 3 async persisted observations, got %d", len(evals))
	}

	forbiddenSubstrings := []string{
		"swm-",
		"/var/tmp",
		"alice@example.com",
		"sk-proj-",
		"super_secret_token",
		"raw_secret_payload",
		"system_prompt",
		"key.pem",
	}
	for i, ev := range evals {
		obs := ev.Observation
		if obs.InputTokens != 0 || obs.DecisionID == "" {
			t.Fatalf("obs[%d] invalid token/decision header: %+v", i, obs)
		}
		for fname, val := range map[string]string{
			"decision_id":     obs.DecisionID,
			"hook":            obs.Hook,
			"question_id":     obs.QuestionID,
			"model":           obs.Model,
			"swarm_id":        obs.SwarmID,
			"task_name":       obs.TaskName,
			"run_id":          obs.RunID,
			"node_id":         obs.NodeID,
			"predicted_label": obs.PredictedLabel,
			"block_reason":    obs.BlockReason,
			"error_text":      obs.ErrorText,
			"input_digest":    obs.InputDigest,
		} {
			if val == "" {
				continue
			}
			if err := contextelastic.ValidatePublicText(fname, val); err != nil {
				t.Fatalf("obs[%d].%s (%q) failed ValidatePublicText: %v", i, fname, val, err)
			}
			for _, bad := range forbiddenSubstrings {
				if strings.Contains(val, bad) {
					t.Fatalf("obs[%d].%s leaked forbidden substring %q in %q", i, fname, bad, val)
				}
			}
		}
		if ev.Outcome != nil && ev.Outcome.BaselineLabel != "" {
			if err := contextelastic.ValidatePublicText("baseline_label", ev.Outcome.BaselineLabel); err != nil {
				t.Fatalf("obs[%d] baseline_label (%q) failed ValidatePublicText: %v", i, ev.Outcome.BaselineLabel, err)
			}
		}
	}
	if transportCalls.Load() != 0 {
		t.Fatalf("expected 0 external transport calls, got %d", transportCalls.Load())
	}
}

func TestContextElasticBackendConcurrentRace(t *testing.T) {
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	var transportCalls atomic.Int64
	runner := newTrapRunner(t, &transportCalls)
	b := NewContextElasticBackend(runner, true)
	b.Mode = contextelastic.ModeExperiment

	snap := testContextSnapshot(now, contextelastic.ModeExperiment, contextelastic.ArmH)
	caps := testDirectWorkerCaps()
	pol, _ := contextelastic.NewAdmissionPolicy("pol_test_v1", contextelastic.ModeExperiment, snap.Arm, caps)
	hdl := testScopeHandle(now)
	rec := &contextelastic.MemoryRecord{
		Meta: contextelastic.BlockMeta{
			BlockID: "blk_c1", Scope: *hdl, SourceKind: "build_success", SourceVersion: 1,
			Role: "worker", OriginalPosition: 1, TokenEstimate: 1024, TokenProvenance: contextelastic.TokenProvExactProvider,
			Tier: contextelastic.TierL3, Liveness: contextelastic.LivenessDormant, RestoreAvailable: true,
			Trust: contextelastic.TrustObserved, ExpiresAt: now.Add(20 * time.Minute),
		},
		SourceKey: "src_1",
	}

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := range 8 {
				switch (gid + i) % 6 {
				case 0:
					_, _ = b.EvaluateAdmission(t.Context(), ContextElasticAdmissionInput{
						Policy: pol, Snapshot: snap,
						Request: contextelastic.AdmissionRequest{Kind: contextelastic.AdmissionKindUnknown, RawFallback: "ok"},
					}, ShadowMeta{TaskName: "race"})
				case 1:
					_, _ = b.EvaluateValue(t.Context(), testBlockFeatures("blk_r", false, true, true), ShadowMeta{})
				case 2:
					_, _ = b.EvaluateContextTaper(t.Context(), ContextElasticTaperInput{
						Snapshot: snap, Capabilities: caps, CacheState: contextelastic.CacheContinuityCold, RestoreAvailable: true,
					}, ShadowMeta{})
				case 3:
					_, _ = b.EvaluateRestore(t.Context(), ContextElasticRestoreInput{
						Snapshot: snap, Record: rec,
						Request: contextelastic.RestoreRequest{
							Now: now.Add(time.Minute), BlockID: "blk_c1", ExpectedSourceVersion: 1, Reason: contextelastic.ReasonRestoreRequested,
							Authz: contextelastic.AuthzContext{Now: now.Add(time.Minute), CallerScopeID: "scope_worker_1", CallerRole: "worker", CallerPurpose: "task_execution"},
						},
					}, ShadowMeta{})
				case 4:
					_, _ = b.EvaluateAffinity(t.Context(), ContextElasticAffinityInput{
						CoverageComplete: true,
						Request: contextelastic.AffinityRequest{
							TaskID: "t1", TaskScopeID: "scope_worker_1", TargetRole: "worker", EvidenceAvailable: true,
							Candidates: []contextelastic.WorkerCandidate{{WorkerID: "w1", ScopeID: "scope_worker_1", Role: "worker", Authorized: true, QuotaOK: true, AvailableSlots: 1, LocalityOK: true, Idle: true}},
						},
					}, ShadowMeta{})
				case 5:
					_, _ = b.EvaluateArbiterV2(t.Context(), ContextElasticArbiterInput{
						Snapshot: snap, Capabilities: caps, RestoreAvailable: true, CanEscalate: true,
					}, ShadowMeta{})
				}
			}
		}(g)
	}
	wg.Wait()
	if err := runner.Flush(t.Context()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if transportCalls.Load() != 0 {
		t.Fatalf("expected 0 external transport calls, got %d", transportCalls.Load())
	}
}

func BenchmarkContextElasticBackend(b *testing.B) {
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	backend := NewContextElasticBackend(nil, true)
	backend.Mode = contextelastic.ModeExperiment
	snap := testContextSnapshot(now, contextelastic.ModeExperiment, contextelastic.ArmH)
	caps := testDirectWorkerCaps()
	pol, _ := contextelastic.NewAdmissionPolicy("pol_test_v1", contextelastic.ModeExperiment, snap.Arm, caps)
	hdl := testScopeHandle(now)
	rawBuild := strings.Repeat("compile ok\n", 80) + "warning: x\n"

	b.Run("admission", func(b *testing.B) {
		in := ContextElasticAdmissionInput{
			Policy: pol, Snapshot: snap,
			Request: contextelastic.AdmissionRequest{
				Kind: contextelastic.AdmissionKindBuildSuccess, Handle: hdl,
				BuildSuccess: &contextelastic.BuildSuccessInput{RawOutput: rawBuild, Succeeded: true, RestoreAvailable: true, Purpose: "task_execution"},
			},
		}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := backend.EvaluateAdmission(b.Context(), in, ShadowMeta{}); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("value_single", func(b *testing.B) {
		feats := testBlockFeatures("blk_bench", false, true, true)
		b.ReportAllocs()
		for b.Loop() {
			if _, err := backend.EvaluateValue(b.Context(), feats, ShadowMeta{}); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("batch_100_bounded_16", func(b *testing.B) {
		blocks := make([]contextelastic.ContextBlockFeatures, 100)
		for i := range blocks {
			blocks[i] = testBlockFeatures(fmt.Sprintf("blk_%d", i), i == 0, true, true)
		}
		opts := ContextElasticBatchOptions{MaxResidentBlocks: 16, Deadline: time.Second}
		b.ReportAllocs()
		for b.Loop() {
			res, err := backend.EvaluateValueBatch(b.Context(), blocks, opts, ShadowMeta{})
			if err != nil || !res.Bounded || res.ProcessedCount != 100 {
				b.Fatalf("unexpected batch result: %+v err=%v", res, err)
			}
		}
	})
}
