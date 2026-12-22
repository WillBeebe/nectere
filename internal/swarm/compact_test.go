package swarm

import (
	"context"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestComputeBaselineCompactAction_MeteringAndCachePosture(t *testing.T) {
	pol := DefaultContextCompactPolicy()
	cases := []struct {
		name string
		in   decisions.ContextCompactInput
		want string
	}{
		{
			name: "small_wtu_keep",
			in:   decisions.ContextCompactInput{MeteringClass: decisions.MeteringClassWTU, TriggerPoint: "mid_task", LastCallCtxTokens: 32_000, StepsSinceCheckpt: 20},
			want: decisions.CompactActionKeep,
		},
		{
			name: "wtu_warm_1x_defer",
			in:   decisions.ContextCompactInput{MeteringClass: decisions.MeteringClassWTU, TriggerPoint: "mid_task", LastCallCtxTokens: 80_000, StepsSinceCheckpt: 20},
			want: decisions.CompactActionDeferBoundary,
		},
		{
			name: "wtu_cold_1x_compact_now",
			in:   decisions.ContextCompactInput{MeteringClass: decisions.MeteringClassWTU, TriggerPoint: "mid_task", LastCallCtxTokens: 80_000, StepsSinceCheckpt: 20, CacheCold: true},
			want: decisions.CompactActionCompactNow,
		},
		{
			name: "wtu_warm_2x_compact_now",
			in:   decisions.ContextCompactInput{MeteringClass: decisions.MeteringClassWTU, TriggerPoint: "mid_task", LastCallCtxTokens: 160_000, StepsSinceCheckpt: 20},
			want: decisions.CompactActionCompactNow,
		},
		{
			name: "call_warm_1x_keep",
			in:   decisions.ContextCompactInput{MeteringClass: decisions.MeteringClassCall, TriggerPoint: "mid_task", LastCallCtxTokens: 180_000, StepsSinceCheckpt: 20},
			want: decisions.CompactActionKeep,
		},
		{
			name: "call_warm_2x_defer",
			in:   decisions.ContextCompactInput{MeteringClass: decisions.MeteringClassCall, TriggerPoint: "mid_task", LastCallCtxTokens: 340_000, StepsSinceCheckpt: 20},
			want: decisions.CompactActionDeferBoundary,
		},
		{
			name: "task_boundary_rotate",
			in:   decisions.ContextCompactInput{MeteringClass: decisions.MeteringClassWTU, Role: RoleWorker, TriggerPoint: "task_boundary", LastCallCtxTokens: 90_000, StepsSinceCheckpt: 15},
			want: decisions.CompactActionRotateSession,
		},
		{
			name: "recently_compacted_keep",
			in:   decisions.ContextCompactInput{MeteringClass: decisions.MeteringClassWTU, TriggerPoint: "mid_task", LastCallCtxTokens: 200_000, StepsSinceCheckpt: 3, CacheCold: true},
			want: decisions.CompactActionKeep,
		},
	}
	for _, tc := range cases {
		if got := ComputeBaselineCompactAction(tc.in, pol); got != tc.want {
			t.Errorf("%s: got %q want %q", tc.name, got, tc.want)
		}
	}
}

func TestEstimateCompactionCounterfactual_Economics(t *testing.T) {
	// Warm WTU rank 4 with 1 remaining call should NOT pay off.
	_, warmShort := EstimateCompactionCounterfactual(200_000, 1, 4, false, decisions.MeteringClassWTU)
	if warmShort >= 0 {
		t.Fatalf("expected warm 1-call WTU compaction to be negative USD, got %.4f", warmShort)
	}
	// Warm WTU rank 4 with 20 remaining calls SHOULD pay off strongly.
	warmTok, warmLong := EstimateCompactionCounterfactual(200_000, 20, 4, false, decisions.MeteringClassWTU)
	if warmLong <= 0 || warmTok <= 0 {
		t.Fatalf("expected warm 20-call WTU compaction to save USD/tokens, got tok=%d usd=%.4f", warmTok, warmLong)
	}
	// Cold cache must save strictly more than warm cache at the same point.
	_, coldLong := EstimateCompactionCounterfactual(200_000, 20, 4, true, decisions.MeteringClassWTU)
	if coldLong <= warmLong {
		t.Fatalf("expected cold-cache savings (%.4f) > warm-cache savings (%.4f)", coldLong, warmLong)
	}
	// Call-metered bucket pays 1 extra call -> negative USD even when token count drops.
	callTok, callUSD := EstimateCompactionCounterfactual(200_000, 20, 2, false, decisions.MeteringClassCall)
	if callUSD >= 0 || callTok <= 0 {
		t.Fatalf("expected call-metered negative USD & positive token reduction, got tok=%d usd=%.6f", callTok, callUSD)
	}
}

func TestClampMonotonicTokenUsage_PreservesPostCompactDrop(t *testing.T) {
	hw := lsclient.TokenUsage{
		InputTokens:           100_000,
		CacheReadTokens:       500_000,
		LastCallContextTokens: 250_000,
		ModelCalls:            5,
	}
	afterCompact := lsclient.TokenUsage{
		InputTokens:           102_000,
		CacheReadTokens:       518_000,
		LastCallContextTokens: 24_000,
		ModelCalls:            6,
	}
	clamped := clampMonotonicTokenUsage(afterCompact, hw)
	if clamped.CacheReadTokens != 518_000 || clamped.ModelCalls != 6 {
		t.Fatalf("cumulative fields mismatch: %+v", clamped)
	}
	if clamped.LastCallContextTokens != 24_000 {
		t.Fatalf("expected LastCallContextTokens to drop to 24000, got %d", clamped.LastCallContextTokens)
	}
	// Older/stale reading must NOT overwrite newer LastCallContextTokens.
	stale := lsclient.TokenUsage{ModelCalls: 4, LastCallContextTokens: 999_000}
	if got := clampMonotonicTokenUsage(stale, clamped).LastCallContextTokens; got != 24_000 {
		t.Fatalf("stale snapshot overwrote LastCallContextTokens: %d", got)
	}
}

func TestShouldActuateCompact_Guards(t *testing.T) {
	def := DefaultContextCompactPolicy()
	if def.ExperimentID != "context-compact-v2-ab" || def.Mode != TaperModeActive || def.TreatmentPct != 100 || def.AllowCoordinatorActuate || def.AllowWTUActuate {
		t.Fatalf("Q8 default policy mismatch: %+v", def)
	}
	shadow := def
	shadow.Mode = TaperModeShadow
	if shouldActuateCompact(shadow, RoleWorker, TaperArmTreatment, decisions.CompactActionCompactNow, 0.99) {
		t.Fatal("shadow mode must never actuate")
	}
	active := def
	if shouldActuateCompact(active, RoleCoordinator, TaperArmTreatment, decisions.CompactActionCompactNow, 0.99) {
		t.Fatal("coordinator actuation must remain disabled by default")
	}
	if shouldActuateCompactForMetering(active, decisions.MeteringClassWTU, RoleWorker, TaperArmTreatment, decisions.CompactActionCompactNow, 0.99) {
		t.Fatal("WTU actuation must remain disabled by default under call-metered Q8 policy")
	}
	if !shouldActuateCompactForMetering(active, decisions.MeteringClassCall, RoleWorker, TaperArmTreatment, decisions.CompactActionCompactNow, 0.85) {
		t.Fatal("eligible active call-metered worker above confidence threshold should actuate")
	}
	if shouldActuateCompact(active, RoleWorker, TaperArmTreatment, decisions.CompactActionCompactNow, 0.50) {
		t.Fatal("below-threshold confidence must not actuate")
	}
	if !shouldActuateCompact(active, RoleWorker, TaperArmTreatment, decisions.CompactActionCompactNow, 0.85) {
		t.Fatal("eligible active worker above confidence threshold should actuate")
	}
	active.AllowCoordinatorActuate = true
	if !shouldActuateCompact(active, RoleCoordinator, TaperArmTreatment, decisions.CompactActionCompactNow, 0.85) {
		t.Fatal("opted-in coordinator should actuate")
	}
	active.AllowWTUActuate = true
	if !shouldActuateCompactForMetering(active, decisions.MeteringClassWTU, RoleWorker, TaperArmTreatment, decisions.CompactActionCompactNow, 0.85) {
		t.Fatal("opted-in WTU worker should actuate")
	}
}

type compactTestTransport struct {
	mu      sync.Mutex
	handler func(hook string, req decisions.CreateDecisionRequest) decisions.CreateDecisionResponse
}

func (tr *compactTestTransport) Name() string { return "compact-test-transport" }

func (tr *compactTestTransport) CreateDecision(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
	hook := "unknown"
	switch {
	case req.Questions["compact_action"].Choice != nil:
		hook = decisions.HookContextCompact
	case req.Questions["taper_action"].Choice != nil:
		hook = decisions.HookModelTaper
	case req.Questions["start_profile"].Choice != nil:
		hook = decisions.HookTaskStartRouter
	}
	tr.mu.Lock()
	h := tr.handler
	tr.mu.Unlock()
	if h != nil {
		return h(hook, req), nil
	}
	if hook == decisions.HookContextCompact {
		return makeContextCompactResp(decisions.CompactActionCompactNow, 0.92, true, 3), nil
	}
	if hook == decisions.HookModelTaper {
		return makeModelTaperResp("taper_model", 0.93, false, 1), nil
	}
	return makeStartRouterResp("reasoning_high", 0.90, 2, 2.0), nil
}

func makeContextCompactResp(action string, conf float64, bloated bool, urgency int) decisions.CreateDecisionResponse {
	tp, fp := 0.15, 0.85
	if bloated {
		tp, fp = 0.90, 0.10
	}
	return decisions.CreateDecisionResponse{
		Answers: map[string]decisions.Answer{
			"compact_action": {
				Choice:        &decisions.ChoiceAnswer{Choice: action},
				Confidence:    conf,
				Applicability: 1.0,
			},
			"context_bloated": {
				Noul:          &decisions.NoulAnswer{Value: bloated, TrueProbability: tp, FalseProbability: fp},
				Confidence:    0.88,
				Applicability: 1.0,
			},
			"compaction_urgency": {
				Score:         &decisions.ScoreAnswer{Score: float64(urgency), MostLikelyLevel: urgency},
				Confidence:    0.85,
				Applicability: 1.0,
			},
		},
	}
}

func TestContextCompactPolicy_DefaultsEnvAndStructLayout(t *testing.T) {
	checkStruct := func(name string, rt reflect.Type) {
		t.Helper()
		seenScalar := false
		for i := 0; i < rt.NumField(); i++ {
			f := rt.Field(i)
			if containsPointer(f.Type) {
				wantTrue(t, !seenScalar, "%s field %s (%s) contains pointer after scalar tail", name, f.Name, f.Type)
			} else {
				seenScalar = true
			}
		}
	}
	checkStruct("ContextCompactPolicy", reflect.TypeOf(ContextCompactPolicy{}))
	checkStruct("compactTrialState", reflect.TypeOf(compactTrialState{}))

	def := DefaultContextCompactPolicy()
	wantTrue(t, def.CompactOnModelSwitch, "CompactOnModelSwitch must default true")
	wantTrue(t, def.OffloadCheckpointModel, "OffloadCheckpointModel must default true")
	wantEq(t, def.CheckpointModel, "", "CheckpointModel default must be empty")

	t.Setenv(EnvCompactOnModelSwitch, "false")
	t.Setenv(EnvCompactOffloadCheckpoint, "0")
	t.Setenv(EnvCompactCheckpointModel, "  flash-next  ")
	envPol := ContextCompactPolicyFromEnv()
	wantTrue(t, !envPol.CompactOnModelSwitch, "NECTERE_COMPACT_ON_MODEL_SWITCH=false")
	wantTrue(t, !envPol.OffloadCheckpointModel, "NECTERE_COMPACT_OFFLOAD_CHECKPOINT=0")
	wantEq(t, envPol.CheckpointModel, "flash-next", "NECTERE_COMPACT_CHECKPOINT_MODEL trimmed")

	// NormalizeContextCompactPolicy preserves explicit false bools and trims CheckpointModel.
	norm := NormalizeContextCompactPolicy(ContextCompactPolicy{
		Mode:                   TaperModeActive,
		CheckpointModel:        "  MODEL_TEST_CKPT ",
		CompactOnModelSwitch:   false,
		OffloadCheckpointModel: false,
	})
	wantTrue(t, !norm.CompactOnModelSwitch, "Normalize must preserve explicit false CompactOnModelSwitch")
	wantTrue(t, !norm.OffloadCheckpointModel, "Normalize must preserve explicit false OffloadCheckpointModel")
	wantEq(t, norm.CheckpointModel, "MODEL_TEST_CKPT", "Normalize must trim CheckpointModel")
}

func TestResolveCheckpointModel_LiteFallbackAndGuards(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ls := newTestFakeLS()
	mgr := newCascadeMgr(t, ls)
	cc := mgr.contextCompact
	ctx := context.Background()
	pol := DefaultContextCompactPolicy()

	healthyCatalog := makeCatalogWith(time.Now().UTC(), map[string]float64{
		synthBucketLite:      85,
		synthBucketFlashNext: 45,
		synthBucketProNext:   90,
		synthBucket3P:        85,
	})
	ls.setModels(healthyCatalog)
	mgr.bucketCtrl.UpdateFromModels(healthyCatalog)

	// 1. OffloadCheckpointModel=false disables offload.
	disabledPol := pol
	disabledPol.OffloadCheckpointModel = false
	wantEq(t, cc.resolveCheckpointModel(ctx, disabledPol, decisions.MeteringClassWTU, 4, synthCodeOpusHigh, healthyCatalog, false), "", "disabled offload")

	// 2. Call-metered rank 2 (flash-next) does not offload unless forced; rank 1 never offloads.
	wantEq(t, cc.resolveCheckpointModel(ctx, pol, decisions.MeteringClassCall, 2, synthCodeFlashNext, healthyCatalog, false), "", "rank 2 call skip")
	wantEq(t, cc.resolveCheckpointModel(ctx, pol, decisions.MeteringClassCall, 1, synthCodeLite, healthyCatalog, true), "", "rank 1 lite skip")

	// 3. WTU (opus-low rank 2 or opus-high rank 4) and Call rank>=3 (pro-next rank 4) pick SelectHighestLiteModel.
	wantEq(t, cc.resolveCheckpointModel(ctx, pol, decisions.MeteringClassWTU, 4, synthCodeOpusHigh, healthyCatalog, false), synthCodeLite, "WTU opus-high offload to lite")
	wantEq(t, cc.resolveCheckpointModel(ctx, pol, decisions.MeteringClassWTU, 2, synthCodeOpusLow, healthyCatalog, false), synthCodeLite, "WTU opus-low offload to lite")
	wantEq(t, cc.resolveCheckpointModel(ctx, pol, decisions.MeteringClassCall, 4, synthCodeProNext, healthyCatalog, false), synthCodeLite, "rank>=3 Call pro-next offload to lite")

	// 4. Lite at 0% default floor -> fallback to flash-next; at 2% allowed by default, blocked when EnvLiteQuotaFloorPct=5.
	emptyLiteCatalog := makeCatalogWith(time.Now().UTC(), map[string]float64{
		synthBucketLite:      0,
		synthBucketFlashNext: 45,
		synthBucketProNext:   90,
		synthBucket3P:        85,
	})
	wantEq(t, cc.resolveCheckpointModel(ctx, pol, decisions.MeteringClassWTU, 4, synthCodeOpusHigh, emptyLiteCatalog, false), synthCodeFlashNext, "0%-quota lite falls back to flash-next")
	lowLiteCatalog := makeCatalogWith(time.Now().UTC(), map[string]float64{
		synthBucketLite:      2,
		synthBucketFlashNext: 45,
		synthBucketProNext:   90,
		synthBucket3P:        85,
	})
	wantEq(t, cc.resolveCheckpointModel(ctx, pol, decisions.MeteringClassWTU, 4, synthCodeOpusHigh, lowLiteCatalog, false), synthCodeLite, "2%-quota lite stays eligible under 0% default floor")
	t.Run("explicit_lite_floor_override", func(t *testing.T) {
		t.Setenv(EnvLiteQuotaFloorPct, "5")
		wantEq(t, cc.resolveCheckpointModel(ctx, pol, decisions.MeteringClassWTU, 4, synthCodeOpusHigh, lowLiteCatalog, false), synthCodeFlashNext, "2% lite <= 5% override falls back to flash-next")
	})

	// 5. Disabled lite -> fallback to flash-next.
	disabledLiteCatalog := makeCatalogWith(time.Now().UTC(), map[string]float64{
		synthBucketFlashNext: 45,
		synthBucketProNext:   90,
		synthBucket3P:        85,
	}, synthCodeLite)
	wantEq(t, cc.resolveCheckpointModel(ctx, pol, decisions.MeteringClassCall, 4, synthCodeProNext, disabledLiteCatalog, false), synthCodeFlashNext, "disabled lite falls back to flash-next")

	// 6. Explicit CheckpointModel override resolves alias or raw MODEL_* enum.
	overrideAlias := pol
	overrideAlias.CheckpointModel = "flash-next"
	wantEq(t, cc.resolveCheckpointModel(ctx, overrideAlias, decisions.MeteringClassWTU, 4, synthCodeOpusHigh, healthyCatalog, false), synthCodeFlashNext, "explicit flash-next alias")
	overrideRaw := pol
	overrideRaw.CheckpointModel = "MODEL_CUSTOM_CKPT"
	wantEq(t, cc.resolveCheckpointModel(ctx, overrideRaw, decisions.MeteringClassWTU, 4, synthCodeOpusHigh, healthyCatalog, false), "MODEL_CUSTOM_CKPT", "explicit raw MODEL_* enum")

	// 7. Pure foreign Claude CLI catalog skips Antigravity checkpoint offload.
	claudeCatalog := []lsclient.ModelInfo{
		{ModelEnum: "claude-opus-4-6", Label: "Claude Opus 4.6", QuotaKnown: true, QuotaPct: 90},
		{ModelEnum: "claude-sonnet-4-6", Label: "Claude Sonnet 4.6", QuotaKnown: true, QuotaPct: 90},
	}
	wantEq(t, cc.resolveCheckpointModel(ctx, pol, decisions.MeteringClassWTU, 4, "claude-opus-4-6", claudeCatalog, false), "", "foreign Claude catalog skips offload")
}

func TestContextCompactController_LifecycleOffloadAndTrialFlush(t *testing.T) {
	tr := &compactTestTransport{}
	h, tls, runner := newTaperTestHarness(t, tr)
	h.mgr.promptSupervisor.Stop()
	// Keep auto-taper in shadow so only contextCompact drives compaction here.
	tPol := testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeShadow })
	h.mgr.SetDynamicModelPolicy(tPol)
	h.mgr.SetContextCompactPolicy(ContextCompactPolicy{
		Mode:                    TaperModeActive,
		ExperimentID:            DefaultCompactExperimentID,
		MinConfCompact:          0.72,
		MinWTUCtxTokens:         64_000,
		MinCallCtxTokens:        160_000,
		RotateBoundaryCtxTokens: 48_000,
		MinStepsSinceCheckpoint: 6,
		CheckIntervalSteps:      4,
		CooldownSec:             1,
		MaxCompactionsPerGen:    2,
		TreatmentPct:            100,
		SyncTimeoutMs:           2000,
		SafeStepGate:            true,
		CompactOnModelSwitch:    true,
		OffloadCheckpointModel:  true,
	})

	f := h.initSwarm("coord-cmp-life", "Compact Lifecycle", "Verify SafeStepGate, CheckpointModel offload, and trial flush", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
	})
	wPro := spawnTaperable(f, "w-pro", "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t_cmp", "Long WTU/Pro task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/cmp.go"} })
	claimAndWake(f, "t_cmp", wPro.Name)
	wConv := f.conv(wPro.Name)

	// 1. ReportingWork=true must hold SafeStepGate without canceling.
	tls.setSessionState(wConv, lsclient.SessionState{
		Status:               "CASCADE_RUN_STATUS_RUNNING",
		StepCount:            16,
		CheckpointCount:      1,
		LastCheckpointStep:   3,
		StepsSinceCheckpoint: 12,
		ReportingWork:        true,
		Usage:                &lsclient.TokenUsage{LastCallContextTokens: 180_000, InputTokens: 10_000, CacheReadTokens: 170_000, ModelCalls: 5},
	})
	applied, _, err := h.mgr.MaybeEvaluateContextCompact(h.ctx, f.id, "t_cmp", wPro.Name, "mid_task")
	noErr(t, err, "ReportingWork eval")
	wantTrue(t, !applied, "ReportingWork must prevent compaction")
	wantEq(t, len(tls.cancelledList()), 0, "no cancel while ReportingWork")

	// 2. Clear ReportingWork -> actuates Cancel+Idle+SendUserCascadeMessage(Compact=true, CheckpointModel=synthCodeLite).
	tls.setSessionState(wConv, lsclient.SessionState{
		Status:               "CASCADE_RUN_STATUS_RUNNING",
		StepCount:            17,
		CheckpointCount:      1,
		LastCheckpointStep:   3,
		StepsSinceCheckpoint: 13,
		ReadSteps:            9,
		Usage:                &lsclient.TokenUsage{LastCallContextTokens: 185_000, InputTokens: 12_000, CacheReadTokens: 173_000, ModelCalls: 6},
	})
	applied, act, err := h.mgr.MaybeEvaluateContextCompact(h.ctx, f.id, "t_cmp", wPro.Name, "mid_task")
	noErr(t, err, "mid_task compact eval")
	wantTrue(t, applied && act == decisions.CompactActionCompactNow, "expected applied compact_now, got applied=%v act=%q", applied, act)

	sent := tls.sentFor(wConv)
	wantTrue(t, len(sent) > 0, "expected compaction SendUserCascadeMessage")
	lastSent := sent[len(sent)-1]
	wantTrue(t, lastSent.Compact, "SendMessageParams.Compact must be true")
	wantEq(t, lastSent.PlanModel, synthCodeProNext, "PlanModel preserved on compaction")
	wantEq(t, lastSent.CheckpointModel, synthCodeLite, "CheckpointModel offloaded to Flash Lite")
	wantContains(t, lastSent.ClientMessageID, "nectere-compact-", "idempotent compact ClientMessageID")

	expectSysEntry(t, f, "context_compacted", func(e BoardEntry) bool {
		return e.TaskName == "t_cmp" && e.Meta["checkpoint_model"] == synthCodeLite
	}, "expected context_compacted board entry with checkpoint_model")

	// 3. Finalize task and verify jev_compact_trials + HTTP-backed report.
	f.complete("t_cmp", wPro.Name, "v1", "completed cleanly")
	h.mgr.contextCompact.wg.Wait()
	noErr(t, runner.Flush(h.ctx), "flush compact runner")

	rep, err := h.mgr.CompactExperimentReport(h.ctx, decisions.CompactExperimentFilter{SwarmID: f.id})
	noErr(t, err, "CompactExperimentReport")
	wantTrue(t, rep.MeteringIsolated, "MeteringIsolated must be true")
	wantEq(t, rep.TotalTrials, 1, "expected 1 compact trial")
	wantEq(t, len(rep.Cohorts), 1, "expected 1 metering cohort")
	wantEq(t, rep.Cohorts[0].Treatments[0].TotalAppliedCompacts, 1, "TotalAppliedCompacts=1")
	wantEq(t, rep.Cohorts[0].Treatments[0].AcceptedCount, 1, "AcceptedCount=1")
}

func TestLocalCompactionCapabilityAndSafeResume(t *testing.T) {
	h, tls, _ := newTaperTestHarness(t, nil)
	h.mgr.promptSupervisor.Stop()
	f := h.initSwarm("compact-coord", "Compact guards", "Resume only interrupted workers", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	worker := spawnTaperable(f, "worker", "pro-next")
	spawnParked(f, "verifier", RoleVerifier, "opus-high")
	f.task("compact", "Test compaction", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"compact.go"} })
	rec := claimAndWake(f, "compact", worker.Name)
	cid := f.conv(worker.Name)
	tls.setSessionState(cid, lsclient.SessionState{Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 20})
	before := len(tls.sentFor(cid))
	apply := func(trigger string, gen uint64) bool {
		_, ok := h.mgr.contextCompact.applyLocalCompaction(h.ctx, f.live(), f.id, cid, worker.Name, rec.Name, gen,
			synthCodeProNext, decisions.MeteringClassWTU, 3, trigger, 1, 180_000, .99, "decision", DefaultContextCompactPolicy())
		return ok
	}
	tls.compactDisabled.Store(true)
	wantTrue(t, !apply("mid_task", rec.Generation), "plain prompts cannot compact")
	tls.compactDisabled.Store(false)
	wantTrue(t, !apply("mid_task", rec.Generation+1), "a stale generation must not be interrupted")
	wantTrue(t, !apply("task_boundary", rec.Generation), "a running worker is no longer idle at the boundary")
	wantEq(t, len(tls.cancelledList()), 0, "no cancellations for ineligible workers")
	wantEq(t, len(tls.sentFor(cid)), before, "no unsupported or stale compaction turn")

	tls.locked(func() { tls.failNextSend[cid] = 1 })
	wantTrue(t, !apply("mid_task", rec.Generation), "fallback must not count as applied compaction")
	wantEq(t, len(tls.cancelledList()), 1, "one pause")
	sent := tls.sentFor(cid)
	wantEq(t, len(sent), before+1, "one successful fallback")
	fallback := sent[len(sent)-1]
	wantTrue(t, !fallback.Compact && fallback.CheckpointModel == "" && fallback.PlanModel == synthCodeProNext,
		"fallback must continue on the original model without compaction: %+v", fallback)
	wantContains(t, fallback.Prompt, "nex_work_report", "fallback must retain the report instruction")
	wantContains(t, fallback.ClientMessageID, "-fallback", "fallback must be independently idempotent")
}

func TestContextCompactController_RemoteComlinkProgressAndCompaction(t *testing.T) {
	tr := &compactTestTransport{}
	h, tls, runner := newTaperTestHarness(t, tr)
	h.mgr.contextCompact.safeStepGrace = 45 * time.Millisecond
	h.mgr.contextCompact.safeStepPoll = 10 * time.Millisecond
	h.mgr.SetDynamicModelPolicy(testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeShadow }))
	h.mgr.SetContextCompactPolicy(ContextCompactPolicy{
		Mode:                    TaperModeActive,
		ElasticMode:             "off",
		ExperimentID:            DefaultCompactExperimentID,
		MinConfCompact:          0.72,
		MinWTUCtxTokens:         64_000,
		MinCallCtxTokens:        160_000,
		RotateBoundaryCtxTokens: 48_000,
		MinStepsSinceCheckpoint: 8,
		CheckIntervalSteps:      1,
		CooldownSec:             1,
		MaxCompactionsPerGen:    2,
		TreatmentPct:            100,
		SyncTimeoutMs:           2000,
		SafeStepGate:            true,
		AllowWTUActuate:         true,
		CompactOnModelSwitch:    true,
		OffloadCheckpointModel:  true,
	})

	f := h.initSwarm("coord-cmp-rem", "Remote Compact", "Verify remote Comlink compaction via progress + remoteMidTaskTaperFunc", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
	})
	spawnParked(f, "v-rem", RoleVerifier, "opus-high")
	remConv := "comlink:peer-cmp-1:rem-w1"
	wRem := attachComlinkMemberForTest(f, "w-rem-cmp", "opus-high", "peer-cmp-1", remConv)
	f.task("t_rem_cmp", "Remote WTU compact task", func(r *CreateTaskRequest) {
		r.CostTier = CostTierComplex
		r.OwnedPaths = []string{"remote/cmp.go"}
	})
	f.claim("t_rem_cmp", wRem.Name)
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, wRem.Name, func(m *MemberRecord) { m.WaitingExplicit = false })
	ls.mu.Unlock()

	var rpcMu sync.Mutex
	var gotReqs []RemoteMidTaskTaperRequest
	var rpcCount atomic.Int32
	h.mgr.SetRemoteMidTaskTaperFunc(func(_ context.Context, req RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error) {
		rpcMu.Lock()
		gotReqs = append(gotReqs, req)
		rpcMu.Unlock()
		rpcCount.Add(1)
		return RemoteMidTaskTaperResult{
			Applied:             true,
			ActualModelEnum:     req.TargetModelEnum,
			InterruptOverheadMs: 31,
			StepCount:           21,
			Usage: &lsclient.TokenUsage{
				InputTokens:           14_000,
				OutputTokens:          2_000,
				CacheReadTokens:       195_000,
				LastCallContextTokens: 28_000,
				ModelCalls:            5,
			},
		}, nil
	})

	// 1. StepsSinceCheckpoint=3 (<8) must NOT compact even when ctx is huge.
	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:              f.id,
		MemberName:           wRem.Name,
		TaskName:             "t_rem_cmp",
		ConvID:               remConv,
		Peer:                 "peer-cmp-1",
		Status:               "CASCADE_RUN_STATUS_RUNNING",
		CurrentModelEnum:     synthCodeOpusHigh,
		Generation:           1,
		StepCount:            14,
		CheckpointCount:      1,
		LastCheckpointStep:   10,
		StepsSinceCheckpoint: 3,
		Usage:                &lsclient.TokenUsage{LastCallContextTokens: 190_000, InputTokens: 10_000, CacheReadTokens: 180_000, ModelCalls: 3},
	})
	appliedLow, _, err := h.mgr.MaybeEvaluateContextCompact(h.ctx, f.id, "t_rem_cmp", wRem.Name, "mid_task")
	noErr(t, err, "low StepsSinceCheckpoint eval")
	wantTrue(t, !appliedLow && rpcCount.Load() == 0, "StepsSinceCheckpoint < MinStepsSinceCheckpoint must skip")

	// 2. ActiveMutatingTool=true holds SafeStepGate without issuing RPC.
	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:              f.id,
		MemberName:           wRem.Name,
		TaskName:             "t_rem_cmp",
		ConvID:               remConv,
		Peer:                 "peer-cmp-1",
		Status:               "CASCADE_RUN_STATUS_RUNNING",
		CurrentModelEnum:     synthCodeOpusHigh,
		Generation:           1,
		StepCount:            19,
		CheckpointCount:      1,
		LastCheckpointStep:   6,
		StepsSinceCheckpoint: 12,
		ActiveMutatingTool:   true,
		Usage:                &lsclient.TokenUsage{LastCallContextTokens: 190_000, InputTokens: 10_000, CacheReadTokens: 180_000, ModelCalls: 4},
	})
	appliedUnsafe, _, err := h.mgr.MaybeEvaluateContextCompact(h.ctx, f.id, "t_rem_cmp", wRem.Name, "mid_task")
	noErr(t, err, "ActiveMutatingTool eval")
	wantTrue(t, !appliedUnsafe && rpcCount.Load() == 0, "ActiveMutatingTool must prevent remote compaction")

	// 3. Safe step + watchdog tick drives remote compaction with Compact=true and CheckpointModel=synthCodeLite.
	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:              f.id,
		MemberName:           wRem.Name,
		TaskName:             "t_rem_cmp",
		ConvID:               remConv,
		Peer:                 "peer-cmp-1",
		Status:               "CASCADE_RUN_STATUS_RUNNING",
		CurrentModelEnum:     synthCodeOpusHigh,
		Generation:           1,
		StepCount:            25,
		CheckpointCount:      1,
		LastCheckpointStep:   6,
		StepsSinceCheckpoint: 18,
		ActiveMutatingTool:   false,
		Usage:                &lsclient.TokenUsage{LastCallContextTokens: 192_000, InputTokens: 12_000, CacheReadTokens: 180_000, ModelCalls: 4},
	})
	h.mgr.promptSupervisor.tick()
	waitFor(t, 3*time.Second, "remote Comlink compaction RPC", func() bool {
		if rpcCount.Load() == 1 {
			return true
		}
		h.mgr.promptSupervisor.tick()
		return rpcCount.Load() == 1
	})

	wantEq(t, len(tls.cancelledList()), 0, "local LS CancelCascadeInvocation must not run for remote member")
	wantEq(t, len(tls.sentFor(remConv)), 0, "local LS SendUserCascadeMessage must not run for remote member")

	rpcMu.Lock()
	req0 := gotReqs[0]
	rpcMu.Unlock()
	wantTrue(t, req0.Compact, "remote req Compact must be true")
	wantEq(t, req0.CheckpointModel, synthCodeLite, "remote req CheckpointModel offloaded to Flash Lite")
	wantEq(t, req0.TargetModelEnum, synthCodeOpusHigh, "remote req preserves TargetModelEnum")
	wantContains(t, req0.ClientMessageID, "nectere-compact-", "remote req ClientMessageID")

	expectSysEntry(t, f, "context_compacted", func(e BoardEntry) bool {
		return e.TaskName == "t_rem_cmp" && e.Meta["remote"] == "true" && e.Meta["peer"] == "peer-cmp-1" && e.Meta["checkpoint_model"] == synthCodeLite
	}, "expected remote context_compacted board entry")

	f.complete("t_rem_cmp", wRem.Name, "v-rem", "remote compact complete")
	h.mgr.contextCompact.wg.Wait()
	noErr(t, runner.Flush(h.ctx), "flush remote compact trials")

	trials, err := runner.Store().ListCompactTrials(h.ctx, decisions.CompactExperimentFilter{SwarmID: f.id, MeteringClass: decisions.MeteringClassWTU})
	noErr(t, err, "ListCompactTrials remote WTU")
	wantEq(t, len(trials), 1, "expected 1 WTU compact trial")
	wantEq(t, trials[0].AppliedCompactCount, 1, "remote AppliedCompactCount=1")
}

func TestModelTaper_CrossCheckpointCompactPiggyback(t *testing.T) {
	tr := &compactTestTransport{}
	h, tls, _ := newTaperTestHarness(t, tr)
	h.mgr.promptSupervisor.Stop()
	// Keep standalone contextCompact in shadow so only model_taper_midtask triggers Compact.
	h.mgr.SetContextCompactPolicy(ContextCompactPolicy{
		Mode:                    TaperModeShadow,
		MinWTUCtxTokens:         64_000,
		RotateBoundaryCtxTokens: 48_000,
		CompactOnModelSwitch:    true,
		OffloadCheckpointModel:  true,
	})
	pol := testTaperPolicy(func(p *DynamicModelPolicy) {
		p.Mode = TaperModeActive
		p.TreatmentPct = 100
		p.StartRoutingEnabled = false
		p.MinStepsBeforeTaper = 3
		p.MinModelCallsBeforeTaper = 2
		p.CheckIntervalSteps = 2
		p.CheckIntervalCalls = 1
		p.SwitchCooldownSec = 1
		p.MaxSwitchesPerGen = 2
		p.SafeStepGate = true
	})

	f := h.initSwarm("coord-taper-cmp", "Taper Compact Piggyback", "Cross-checkpoint switches set Compact + CheckpointModel", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = pol
	})
	spawnParked(f, "v1", RoleVerifier, "opus-high")

	// 1. Local model_tier cross-checkpoint switch (pro-next -> flash-next) at 55k (>= 48k RotateBoundaryCtxTokens).
	wLocal := spawnTaperable(f, "w-local", "pro-next")
	f.task("t_local_sw", "Local model_tier switch", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a.go"} })
	claimAndWake(f, "t_local_sw", wLocal.Name)
	localConv := f.conv(wLocal.Name)
	tls.setSessionState(localConv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 10,
		Usage:     &lsclient.TokenUsage{LastCallContextTokens: 55_000, InputTokens: 5_000, CacheReadTokens: 50_000, ModelCalls: 3},
	})
	sw, act, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_local_sw", wLocal.Name)
	noErr(t, err, "local cross-checkpoint taper")
	wantTrue(t, sw && act == "taper_model", "expected local taper_model switch, got sw=%v act=%q", sw, act)
	sentLocal := tls.sentFor(localConv)
	lastLocal := sentLocal[len(sentLocal)-1]
	wantEq(t, lastLocal.PlanModel, synthCodeFlashNext, "local PlanModel=flash-next")
	wantTrue(t, lastLocal.Compact, "local model_tier switch >= 48k must set Compact=true")
	wantEq(t, lastLocal.CheckpointModel, synthCodeLite, "local model_tier switch must offload CheckpointModel to Flash Lite")

	// The same switch must still work on a driver with no native compaction.
	tls.compactDisabled.Store(true)
	wPlain := spawnTaperable(f, "w-plain", "pro-next")
	f.task("plain", "Switch models only", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"plain.go"} })
	claimAndWake(f, "plain", wPlain.Name)
	plainConv := f.conv(wPlain.Name)
	tls.setSessionState(plainConv, lsclient.SessionState{
		Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 10,
		Usage: &lsclient.TokenUsage{LastCallContextTokens: 55_000, InputTokens: 5_000, CacheReadTokens: 50_000, ModelCalls: 3},
	})
	sw, _, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "plain", wPlain.Name)
	noErr(t, err, "plain local taper")
	sentPlain := tls.sentFor(plainConv)
	wantTrue(t, sw && len(sentPlain) > 0, "expected a local model change")
	plain := sentPlain[len(sentPlain)-1]
	wantTrue(t, !plain.Compact && plain.CheckpointModel == "" && plain.PlanModel == synthCodeFlashNext,
		"expected a model change without compaction: %+v", plain)
	// 2. A remote peer can compact even when the parent driver cannot.
	remConv := "comlink:peer-sw:rem-sw"
	wRem := attachComlinkMemberForTest(f, "w-rem-sw", "pro-next", "peer-sw", remConv)
	f.task("t_rem_sw", "Remote model_tier switch", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"b.go"} })
	f.claim("t_rem_sw", wRem.Name)
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, wRem.Name, func(m *MemberRecord) { m.WaitingExplicit = false })
	ls.mu.Unlock()
	var remReqs []RemoteMidTaskTaperRequest
	h.mgr.SetRemoteMidTaskTaperFunc(func(_ context.Context, req RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error) {
		remReqs = append(remReqs, req)
		return RemoteMidTaskTaperResult{Applied: true, ActualModelEnum: req.TargetModelEnum, StepCount: 10}, nil
	})
	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:          f.id,
		MemberName:       wRem.Name,
		TaskName:         "t_rem_sw",
		ConvID:           remConv,
		Peer:             "peer-sw",
		Status:           "CASCADE_RUN_STATUS_RUNNING",
		CurrentModelEnum: synthCodeProNext,
		Generation:       1,
		StepCount:        10,
		Usage:            &lsclient.TokenUsage{LastCallContextTokens: 55_000, InputTokens: 5_000, CacheReadTokens: 50_000, ModelCalls: 3},
	})
	swRem, actRem, errRem := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_rem_sw", wRem.Name)
	noErr(t, errRem, "remote cross-checkpoint taper")
	wantTrue(t, swRem && actRem == "taper_model" && len(remReqs) == 1, "expected 1 remote taper RPC")
	wantEq(t, remReqs[0].TargetModelEnum, synthCodeFlashNext, "remote TargetModelEnum=flash-next")
	wantTrue(t, remReqs[0].Compact, "remote model_tier switch >= 48k must set Compact=true")
	wantEq(t, remReqs[0].CheckpointModel, synthCodeLite, "remote model_tier switch must set CheckpointModel=lite")
	tls.compactDisabled.Store(false)

	// 3. Same-checkpoint thinking_effort switch (opus-high -> opus-medium, WTU) at 120k must NOT compact, yet still offloads CheckpointModel.
	wOpus := spawnTaperable(f, "w-opus", "opus-high")
	f.task("t_opus_think", "Same-checkpoint thinking switch", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"c.go"} })
	claimAndWake(f, "t_opus_think", wOpus.Name)
	opusConv := f.conv(wOpus.Name)
	tls.setSessionState(opusConv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 10,
		Usage:     &lsclient.TokenUsage{LastCallContextTokens: 120_000, InputTokens: 10_000, CacheReadTokens: 110_000, ModelCalls: 3},
	})
	// Taper action "taper_thinking" for thinking_effort category.
	tr.mu.Lock()
	tr.handler = func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		if hook == decisions.HookModelTaper {
			return makeModelTaperResp("taper_thinking", 0.93, false, 1)
		}
		return makeStartRouterResp("reasoning_high", 0.90, 2, 2.0)
	}
	tr.mu.Unlock()
	swOpus, actOpus, errOpus := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_opus_think", wOpus.Name)
	noErr(t, errOpus, "same-checkpoint thinking taper")
	wantTrue(t, swOpus && actOpus == "taper_thinking", "expected taper_thinking switch, got sw=%v act=%q", swOpus, actOpus)
	sentOpus := tls.sentFor(opusConv)
	lastOpus := sentOpus[len(sentOpus)-1]
	wantEq(t, lastOpus.PlanModel, synthCodeOpusMed, "opus-high -> opus-medium")
	wantTrue(t, !lastOpus.Compact, "same-checkpoint thinking_effort switch must keep Compact=false")
	wantEq(t, lastOpus.CheckpointModel, synthCodeLite, "WTU target opus-medium still offloads CheckpointModel to lite")

	// 4. Below threshold (20k < 48k) OR CompactOnModelSwitch=false keeps Compact=false on model_tier switch.
	tr.mu.Lock()
	tr.handler = nil
	tr.mu.Unlock()
	wSmall := spawnTaperable(f, "w-small", "pro-next")
	f.task("t_small_ctx", "Small context switch", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"d.go"} })
	claimAndWake(f, "t_small_ctx", wSmall.Name)
	smallConv := f.conv(wSmall.Name)
	tls.setSessionState(smallConv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 10,
		Usage:     &lsclient.TokenUsage{LastCallContextTokens: 20_000, InputTokens: 2_000, CacheReadTokens: 18_000, ModelCalls: 3},
	})
	swSmall, _, errSmall := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_small_ctx", wSmall.Name)
	noErr(t, errSmall, "small ctx taper")
	wantTrue(t, swSmall, "expected small ctx taper switch")
	sentSmall := tls.sentFor(smallConv)
	wantTrue(t, !sentSmall[len(sentSmall)-1].Compact, "ctx < RotateBoundaryCtxTokens must not set Compact")

	h.mgr.SetContextCompactPolicy(ContextCompactPolicy{
		Mode:                    TaperModeShadow,
		MinWTUCtxTokens:         64_000,
		RotateBoundaryCtxTokens: 48_000,
		CompactOnModelSwitch:    false,
		OffloadCheckpointModel:  true,
	})
	wNoCfg := spawnTaperable(f, "w-nocfg", "pro-next")
	f.task("t_no_cfg", "CompactOnModelSwitch=false", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"e.go"} })
	claimAndWake(f, "t_no_cfg", wNoCfg.Name)
	noCfgConv := f.conv(wNoCfg.Name)
	tls.setSessionState(noCfgConv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 10,
		Usage:     &lsclient.TokenUsage{LastCallContextTokens: 100_000, InputTokens: 10_000, CacheReadTokens: 90_000, ModelCalls: 3},
	})
	swNoCfg, _, errNoCfg := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_no_cfg", wNoCfg.Name)
	noErr(t, errNoCfg, "CompactOnModelSwitch=false taper")
	wantTrue(t, swNoCfg, "expected switch with CompactOnModelSwitch=false")
	sentNoCfg := tls.sentFor(noCfgConv)
	wantTrue(t, !sentNoCfg[len(sentNoCfg)-1].Compact, "CompactOnModelSwitch=false must keep Compact=false")
}
