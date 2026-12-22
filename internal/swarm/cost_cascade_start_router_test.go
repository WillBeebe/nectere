package swarm

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

func TestStartRouter_PrecedenceOverHeadroomAndComplexDemoteFloor(t *testing.T) {
	t.Run("ComplexAndCriticalPreserveRank3PlusWhenPrimaryQuotaAtLeast20Pct", func(t *testing.T) {
		withSyntheticMultiBucketProfile(t)
		now := time.Date(2026, 12, 19, 4, 0, 0, 0, time.UTC)

		// Pro Next has 25% (>= 20% default NECTERE_COMPLEX_DEMOTE_FLOOR_PCT) while Flash Next
		// has 100%. Headroom x TTR must NOT demote complex/critical tasks below rank 3.
		models := makeFullCascadeTestCatalog(now)
		setBucketQuota(models, synthBucketProNext, 25.0, now.Add(16*time.Hour))
		setBucketQuota(models, synthBucketAlpha, 25.0, now.Add(16*time.Hour))
		setBucketQuota(models, synthBucketFlashNext, 100.0, now.Add(16*time.Hour))
		setBucketQuota(models, synthBucketBetaWTU, 25.0, now.Add(16*time.Hour))

		decComplex, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
			Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 2, Now: now,
		})
		noErr(t, err, "complex 25% headroom")
		wantTrue(t, InferModelCostRank(decComplex.Resolved.Label, decComplex.Resolved.Enum, decComplex.Alias) >= 3,
			"complex task with 25%% primary headroom must keep rank >= 3 (got %s rank=%d)", decComplex.Resolved.Enum,
			InferModelCostRank(decComplex.Resolved.Label, decComplex.Resolved.Enum, decComplex.Alias))
		wantEq(t, decComplex.Resolved.Enum, synthCodeProNext, "complex task should keep pro-next rather than demoting to flash-next")

		decCrit, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
			Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierCritical, WorkerWidth: 2, Now: now,
		})
		noErr(t, err, "critical 25% headroom")
		wantEq(t, decCrit.Resolved.Enum, synthCodeProNext, "critical task with 25%% primary headroom must keep pro-next")

		// Pre-claim task_start_router complexity signals (multi-pkg, concurrency/SQLite/crypto,
		// len(owned_paths)>=3, DDP>=1) evaluate BEFORE width/Headroom x TTR even on auto standard.
		decSignals, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
			Requested:            "auto",
			IsAuto:               true,
			Role:                 RoleWorker,
			WorkerWidth:          8, // wide worker pool would otherwise pick complex-wide/standard
			OwnedPaths:           []string{"internal/a/tx.go", "internal/b/lock.go", "internal/c/sig.go"},
			TaskPurpose:          "Fix SQLite transaction race condition and Ed25519 signature verification",
			GraphDifficultyPrior: 1,
			Now:                  now,
		})
		noErr(t, err, "signal-driven complex pre-claim routing")
		wantTrue(t, InferModelCostRank(decSignals.Resolved.Label, decSignals.Resolved.Enum, decSignals.Alias) >= 3,
			"task_start_router complexity signals must override wide Headroom x TTR to rank >= 3 (got %s)", decSignals.Resolved.Enum)
	})

	t.Run("DemotesBelow20PctAndHonorsEnvOverrideAndMidTaskTaper", func(t *testing.T) {
		withSyntheticMultiBucketProfile(t)
		now := time.Date(2026, 12, 19, 4, 0, 0, 0, time.UTC)

		// Pro Next at 15% (< 20% default floor) while Flash Next is 100%: Headroom x TTR MAY demote.
		lowModels := makeFullCascadeTestCatalog(now)
		setBucketQuota(lowModels, synthBucketProNext, 15.0, now.Add(16*time.Hour))
		setBucketQuota(lowModels, synthBucketAlpha, 15.0, now.Add(16*time.Hour))
		setBucketQuota(lowModels, synthBucketFlashNext, 100.0, now.Add(16*time.Hour))
		setBucketQuota(lowModels, synthBucketBetaWTU, 15.0, now.Add(16*time.Hour))

		decLow, err := ResolveModelWithCascadeFromModels(lowModels, CascadeRequest{
			Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 2, Now: now,
		})
		noErr(t, err, "complex below 20% headroom")
		wantEq(t, decLow.Resolved.Enum, synthCodeFlashNext, "below 20%% primary headroom allows Headroom x TTR demotion")

		// At 25% headroom, raising NECTERE_COMPLEX_DEMOTE_FLOOR_PCT=30 unlocks demotion.
		midModels := makeFullCascadeTestCatalog(now)
		setBucketQuota(midModels, synthBucketProNext, 25.0, now.Add(16*time.Hour))
		setBucketQuota(midModels, synthBucketAlpha, 25.0, now.Add(16*time.Hour))
		setBucketQuota(midModels, synthBucketFlashNext, 100.0, now.Add(16*time.Hour))
		setBucketQuota(midModels, synthBucketBetaWTU, 25.0, now.Add(16*time.Hour))

		t.Setenv(EnvComplexDemoteFloorPct, "30")
		decEnv, err := ResolveModelWithCascadeFromModels(midModels, CascadeRequest{
			Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 2, Now: now,
		})
		noErr(t, err, "complex with NECTERE_COMPLEX_DEMOTE_FLOOR_PCT=30")
		wantEq(t, decEnv.Resolved.Enum, synthCodeFlashNext, "raised demote floor permits Headroom x TTR demotion at 25%% < 30%%")
		t.Setenv(EnvComplexDemoteFloorPct, "")

		// MidTaskTaper=true preserves mid-task downward scaling even when primary headroom is 25% >= 20%.
		decMid, err := ResolveModelWithCascadeFromModels(midModels, CascadeRequest{
			Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 2, MidTaskTaper: true, Now: now,
		})
		noErr(t, err, "mid-task downward tapering remains intact")
		wantEq(t, decMid.Resolved.Enum, synthCodeFlashNext, "MidTaskTaper=true keeps downward taper enabled")
	})

	t.Run("AssessTaskStartComplexitySignals", func(t *testing.T) {
		simple := AssessTaskStartComplexity(TaskStartComplexityInput{
			CostTier:   CostTierStandard,
			OwnedPaths: []string{"pkg/one/file.go"},
			Purpose:    "Add simple helper comment",
		})
		wantTrue(t, !simple.HasStrongComplexitySignals && simple.MinRank == 2 && simple.Profile == "fast_standard",
			"simple 1-file task expected standard/fast_standard, got %+v", simple)

		multiPkg := AssessTaskStartComplexity(TaskStartComplexityInput{
			CostTier:             CostTierStandard,
			OwnedPaths:           []string{"internal/swarm/a.go", "internal/decisions/b.go", "internal/routing/c.go"},
			Purpose:              "Refactor SQLite store locking and concurrency",
			GraphDifficultyPrior: 1,
		})
		wantTrue(t, multiPkg.HasStrongComplexitySignals && multiPkg.ForceRank3 && multiPkg.MinRank >= 3,
			"multi-pkg + sqlite + concurrency + DDP+1 must trigger complex/critical rank>=3, got %+v", multiPkg)
		wantTrue(t, slices.Contains(multiPkg.Signals, "signal:sqlite") && slices.Contains(multiPkg.Signals, "signal:concurrency"),
			"expected sqlite and concurrency signals: %+v", multiPkg.Signals)
	})

	t.Run("StartRouterPreventsPreClaimDemotionAndKeepsMidTaskTaperIntact", func(t *testing.T) {
		tr := &taperTestTransport{
			handler: func(hook string, req decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
				if hook == decisions.HookTaskStartRouter {
					// Even if an upstream recommendation leans fast_standard, strong complexity signals
					// + >=20% primary headroom must keep complex tasks on rank >= 3 at claim time.
					return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
				}
				return makeModelTaperResp("taper_model", 0.96, false, 1)
			},
		}
		h, tls, _ := newTaperTestHarness(t, tr)
		tls.setModels(makeCatalogWith(time.Now().UTC(), map[string]float64{
			synthBucketLite:      100,
			synthBucketFlashNext: 100,
			synthBucketAlpha:     25,
			synthBucketProNext:   25, // >= 20% floor
			synthBucket3P:        85,
		}))
		f := h.initSwarm("conv-coord-start-prec", "Start Precedence", "Verify task_start_router complexity precedence over Headroom x TTR", func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
				p.Mode = TaperModeActive
				p.TreatmentPct = 100
				p.StartRoutingEnabled = true
				p.MinStepsBeforeTaper = 3
				p.MinModelCallsBeforeTaper = 1
				p.CheckIntervalSteps = 20
				p.CheckIntervalCalls = 1
				p.MaxSwitchesPerGen = 2
			})
		})

		// Worker spawned on flash-next (e.g. from Headroom x TTR) claiming a multi-pkg concurrency+SQLite task
		// must step UP to rank >= 3 (pro-next) when primary headroom >= 20%.
		w := spawnTaperable(f, "w-cplx", "flash-next")
		spawnParked(f, "v1", RoleVerifier, "opus-high")
		f.task("t_cplx_multi", "Fix SQLite WAL deadlock across sharded stores", func(r *CreateTaskRequest) {
			r.CostTier = CostTierComplex
			r.OwnedPaths = []string{"internal/swarm/state/a.go", "internal/swarm/routing/b.go", "internal/decisions/c.go"}
		})

		prep, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_cplx_multi", w.Name)
		noErr(t, err, "EvaluateTaskStart t_cplx_multi")
		wantTrue(t, prep != nil && prep.ShouldSwitch, "flash-next worker claiming multi-pkg SQLite race task must step up to rank>=3: %+v", prep)
		wantTrue(t, prep.Target.CostRank >= 3, "target rank must be >= 3, got %d (%s)", prep.Target.CostRank, prep.Target.Enum)
		wantTrue(t, strings.Contains(prep.Notes, "complexity="), "notes should record detected complexity signals: %q", prep.Notes)

		f.claim("t_cplx_multi", w.Name)
		gotRank := InferModelCostRank(f.state().Members[w.Name].ModelLabel, f.state().Members[w.Name].ModelEnum, f.state().Members[w.Name].ModelRequested)
		wantTrue(t, gotRank >= 3, "claimed complex worker model rank must be >= 3, got %d (%s)", gotRank, f.state().Members[w.Name].ModelEnum)
	})

	t.Run("MixedFamily3PReserveDoesNotBlockDemotionWhenGooglePrimaryBelowFloor", func(t *testing.T) {
		tr := &taperTestTransport{
			handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
				if hook == decisions.HookTaskStartRouter {
					return makeStartRouterResp("fast_standard", 0.95, 1, 1.0)
				}
				return makeModelTaperResp("keep", 0.90, false, 1)
			},
		}
		h, tls, _ := newTaperTestHarness(t, tr)
		f := h.initSwarm("conv-coord-mixed-3p-leak", "Mixed Family Reserve", "Ensure healthy 3P reserve does not block Google start demotion below 20%", func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
				p.Mode = TaperModeActive
				p.TreatmentPct = 100
				p.StartRoutingEnabled = true
			})
		})

		// Spawn worker while pro-next is healthy so it holds pro-next, then deplete Google
		// rank >= 3 buckets below 20% (5%) while keeping flash-next (90%) and 3P reserve (85%) high.
		w := spawnTaperable(f, "w-mixed", "pro-next")
		wantEq(t, w.ModelEnum, synthCodeProNext, "worker initially holds pro-next before quota drop")
		spawnParked(f, "v1", RoleVerifier, "opus-high")
		tls.setModels(makeCatalogWith(time.Now().UTC(), map[string]float64{
			synthBucketLite:      95,
			synthBucketFlashNext: 90,
			synthBucketProNext:   5,
			synthBucketAlpha:     5,
			synthBucketBetaWTU:   5,
			synthBucket3P:        85,
		}))
		f.task("t_mixed_low_google", "Refactor SQLite transaction concurrency across stores", func(r *CreateTaskRequest) {
			r.CostTier = CostTierComplex
			r.OwnedPaths = []string{"internal/swarm/state/a.go", "internal/swarm/routing/b.go", "internal/decisions/c.go"}
		})

		prep, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_mixed_low_google", w.Name)
		noErr(t, err, "EvaluateTaskStart t_mixed_low_google")
		wantTrue(t, prep != nil && prep.ShouldSwitch,
			"depleted Google rank>=3 headroom (5%% < 20%%) must permit fast_standard demotion despite healthy 3P bucket (85%%): %+v", prep)
		wantEq(t, prep.Target.Enum, synthCodeFlashNext, "must step down to flash-next when Google primary < 20%%")

		f.claim("t_mixed_low_google", w.Name)
		wantEq(t, f.state().Members[w.Name].ModelEnum, synthCodeFlashNext, "claimed worker must run on flash-next")
	})
}

func TestStartRouter_TaperSwitchEventDirectionKindAndRanks(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		name      string
		prep      *startRouterPrepared
		wantDir   string
		wantKind  string
		wantFromR int
		wantToR   int
	}{
		{
			name: "model_tier_cold_start_upgrade",
			prep: &startRouterPrepared{
				Category:         ModelExpCategoryModelTier,
				CheckpointGroup:  "next-tier",
				Applied:          true,
				AppliedFromModel: synthCodeFlashNext,
				AppliedToModel:   synthCodeProNext,
				AppliedAt:        now,
				StartDecisionID:  "dec-up-1",
				StartConfidence:  0.93,
				Target: TaperRungDecision{
					Enum:     synthCodeProNext,
					Label:    "Gemini Pro Next",
					Alias:    "pro-next",
					CostRank: 4,
				},
			},
			wantDir:   decisions.TaperDirectionUp,
			wantKind:  decisions.TaperSwitchKindColdStartUpgrade,
			wantFromR: 2,
			wantToR:   4,
		},
		{
			name: "model_tier_cold_start_downgrade",
			prep: &startRouterPrepared{
				Category:         ModelExpCategoryModelTier,
				CheckpointGroup:  "next-tier",
				Applied:          true,
				AppliedFromModel: synthCodeProNext,
				AppliedToModel:   synthCodeFlashNext,
				AppliedAt:        now,
				StartDecisionID:  "dec-dn-1",
				StartConfidence:  0.95,
				Target: TaperRungDecision{
					Enum:     synthCodeFlashNext,
					Label:    "Gemini Flash Next",
					Alias:    "flash-next",
					CostRank: 2,
				},
			},
			wantDir:   decisions.TaperDirectionDown,
			wantKind:  decisions.TaperSwitchKindColdStartDowngrade,
			wantFromR: 4,
			wantToR:   2,
		},
		{
			name: "thinking_effort_cold_start_upgrade_same_rank",
			prep: &startRouterPrepared{
				Category:         ModelExpCategoryThinkingEffort,
				CheckpointGroup:  "alpha",
				Applied:          true,
				AppliedFromModel: synthCodeAlphaLow,
				AppliedToModel:   synthCodeAlphaMed,
				AppliedAt:        now,
				StartDecisionID:  "dec-th-up",
				StartConfidence:  0.91,
				Target: TaperRungDecision{
					Enum:     synthCodeAlphaMed,
					Label:    "Gemini Alpha (Medium)",
					Alias:    "alpha-medium",
					CostRank: 2,
				},
			},
			wantDir:   decisions.TaperDirectionUp,
			wantKind:  decisions.TaperSwitchKindColdStartUpgrade,
			wantFromR: 2,
			wantToR:   2,
		},
		{
			name: "thinking_effort_cold_start_downgrade",
			prep: &startRouterPrepared{
				Category:         ModelExpCategoryThinkingEffort,
				CheckpointGroup:  "alpha",
				Applied:          true,
				AppliedFromModel: synthCodeAlphaXHigh,
				AppliedToModel:   synthCodeAlphaHigh,
				AppliedAt:        now,
				StartDecisionID:  "dec-th-dn",
				StartConfidence:  0.92,
				Target: TaperRungDecision{
					Enum:     synthCodeAlphaHigh,
					Label:    "Gemini Alpha (High)",
					Alias:    "alpha-high",
					CostRank: 3,
				},
			},
			wantDir:   decisions.TaperDirectionDown,
			wantKind:  decisions.TaperSwitchKindColdStartDowngrade,
			wantFromR: 4,
			wantToR:   3,
		},
		{
			name: "unknown_models_stay_unknown",
			prep: &startRouterPrepared{
				Category:         ModelExpCategoryModelTier,
				CheckpointGroup:  "next-tier",
				Applied:          true,
				AppliedFromModel: "MODEL_UNMAPPED_A",
				AppliedToModel:   "MODEL_UNMAPPED_B",
				AppliedAt:        now,
				StartDecisionID:  "dec-unk",
				Target: TaperRungDecision{
					Enum: "MODEL_UNMAPPED_B",
				},
			},
			wantDir:   decisions.TaperDirectionUnknown,
			wantKind:  decisions.TaperSwitchKindUnknown,
			wantFromR: 0,
			wantToR:   0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev, ok := buildStartSwitchEvent(tc.prep, now)
			wantTrue(t, ok, "buildStartSwitchEvent returned ok=false")
			wantEq(t, ev.Direction, tc.wantDir, "Direction")
			wantEq(t, ev.SwitchKind, tc.wantKind, "SwitchKind")
			wantEq(t, ev.FromRank, tc.wantFromR, "FromRank")
			wantEq(t, ev.ToRank, tc.wantToR, "ToRank")
		})
	}
}

func TestStartRouter_Phase2E1TreatmentVsControl(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	t.Setenv(placement.EnvPhase2WindowPolicyMode, placement.Phase2WindowModeCanary)
	t.Setenv(placement.EnvPhase2WindowCanaryPct, "50")

	h, tls, _ := newTaperTestHarness(t, tr)
	now := time.Date(2026, 12, 22, 18, 0, 0, 0, time.UTC)
	h.mgr.bucketCtrl.SetClockForTests(func() time.Time { return now })
	tls.setModels(makePhase2SurplusCatalog(now, 92.0, 90*time.Minute, 80.0, 10*time.Hour))

	f := h.initSwarm("conv-sr-p2", "StartRouter Phase 2 E1", "Verify fast_standard retention under E1", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})
	cfg := placement.LoadPhase2WindowPolicyConfig()
	ctrlTask := findPhase2TaskForArm(t, cfg, f.id, "t_sr_ctrl", placement.Phase2WindowArmControl)
	treatTask := findPhase2TaskForArm(t, cfg, f.id, "t_sr_treat", placement.Phase2WindowArmTreatment)
	owned := []string{"internal/p1/a.go", "internal/p2/b.go", "internal/p3/c.go"}
	f.task(ctrlTask, "Standard three-pkg update", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = owned
	})
	f.task(treatTask, "Standard three-pkg update", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = owned
	})
	w := spawnTaperable(f, "w-sr-p2", "flash-next")

	prepCtrl, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, ctrlTask, w.Name)
	noErr(t, err, "EvaluateTaskStart ctrl")
	wantTrue(t, prepCtrl != nil && prepCtrl.ShouldSwitch && prepCtrl.Target.Enum == synthCodeProNext, "control arm steps up to pro-next")

	prepTreat, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, treatTask, w.Name)
	noErr(t, err, "EvaluateTaskStart treat")
	wantTrue(t, prepTreat != nil && !prepTreat.ShouldSwitch && prepTreat.StartProfile == "fast_standard", "treatment arm retains fast_standard")
}
