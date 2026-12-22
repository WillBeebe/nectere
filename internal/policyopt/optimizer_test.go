package policyopt

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/codevents"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	guidepolicy "github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nexum/v3/nex"
	_ "modernc.org/sqlite"
)

type testSigner struct{ id nex.Identity }

func (s testSigner) SignDomain(domain string, v any) ([]byte, error) {
	return nex.Sign(s.id, domain, v), nil
}

func TestOptimizerAutoApplyTaperAndGuideAndRejectUntrustedRemote(t *testing.T) {
	dir := t.TempDir()
	swarmsDir := filepath.Join(dir, "swarms", "s1")
	taperOv := filepath.Join(dir, "model-tapers", "bundle.json")
	guideOv := filepath.Join(dir, "model-guides", "bundle.json")

	evStore, err := codevents.OpenStore(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	// 3 local warm KV-cache preserve events for codex->codex-alias should be auto-applied.
	for i := 0; i < 3; i++ {
		if _, err := evStore.Append(codevents.Record{
			Attrs:        map[string]string{"pair": "codex->codex-alias", "profile": "codex"},
			Component:    "taper",
			Kind:         "kv_cache",
			Action:       "kv_cache_observed",
			Outcome:      "preserve",
			CodifyTarget: codevents.TargetModelTaper,
			Count:        1,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// 5 untrusted remote KV-cache events for sonnet->sonnet-evil MUST be ignored.
	remoteID, _ := nex.NewIdentity()
	for i := 0; i < 5; i++ {
		env, err := codevents.Sign(remoteID, codevents.Record{
			Attrs:            map[string]string{"pair": "sonnet->sonnet-evil", "profile": "sonnet"},
			Component:        "taper",
			Kind:             "kv_cache",
			Action:           "kv_cache_observed",
			Outcome:          "preserve",
			CodifyTarget:     codevents.TargetModelTaper,
			ObservedAtUnixMs: time.Now().UTC().UnixMilli(),
			Count:            1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := evStore.AppendRemote(env); err != nil {
			t.Fatal(err)
		}
	}

	// 12 accepted guide observations for "pro" should bump score +5 (50 -> 55).
	coordID, _ := nex.NewIdentity()
	coordPub, _ := coordID.Public()
	gBase, err := modelguide.BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	work := guidepolicy.Work{Role: "implement", Tier: "standard", ReadOnly: false}
	adv := gBase.Evaluate("pro", work)
	for i := 0; i < modelguide.MinimumSamples; i++ {
		if err := modelguide.Record(swarmsDir, modelguide.Observation{
			Head:        fmt.Sprintf("ghead-%d", i),
			Generation:  1,
			Guide:       "pro",
			Revision:    adv.Digest,
			Work:        work,
			Score:       adv.Score,
			BriefDigest: guidepolicy.Digest(adv.Brief),
			Outcome:     "accept",
			Completed:   true,
		}, coordPub, testSigner{id: coordID}); err != nil {
			t.Fatal(err)
		}
	}

	opt := New(Config{
		DataDir:             dir,
		SwarmsDir:           filepath.Join(dir, "swarms"),
		TaperOverlayPath:    taperOv,
		GuideOverlayPath:    guideOv,
		Events:              evStore,
		AutoApply:           true,
		ActivateLive:        false, // keep process-wide active catalog untouched in unit test
		MinLLMTriggerEvents: 100,
	})
	res, err := opt.RunOnce(context.Background(), "unit_test")
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !res.TaperApplied || res.TaperSnapshotSeq != 1 {
		t.Fatalf("expected taper auto-apply seq 1, got %+v", res)
	}
	if !res.GuideApplied || res.GuideSnapshotSeq != 1 {
		t.Fatalf("expected guide auto-apply seq 1, got %+v", res)
	}
	if res.EventsFariPath == "" || len(res.EventsFariSHA256) != 64 {
		t.Fatalf("expected events Fari snapshot, got %+v", res)
	}

	tCat, _, err := loadTaperCatalog(taperOv)
	if err != nil {
		t.Fatal(err)
	}
	if st, _, ok := tCat.PairKV("codex", "codex-alias"); !ok || st != policy.KVPreserve {
		t.Fatalf("expected codex->codex-alias preserve, got (%q, %v)", st, ok)
	}
	if _, _, ok := tCat.PairKV("sonnet", "sonnet-evil"); ok {
		t.Fatal("untrusted remote peer event leaked into local taper overlay")
	}
	gCat, _, err := loadGuideCatalog(guideOv)
	if err != nil {
		t.Fatal(err)
	}
	if got := gCat.Evaluate("pro", work).Score; got != adv.Score+5 {
		t.Fatalf("expected pro guide score %d, got %d", adv.Score+5, got)
	}
}

func TestLoopbackHTTPTriggerAndSafetyClamp(t *testing.T) {
	if _, err := NewLoopbackHTTPTrigger("https://example.com/api/chat", "m"); err == nil {
		t.Fatal("expected non-loopback URL rejection")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"message": map[string]string{
				"content": `{"summary":"tighten flash","params":[{"profile":"flash","key":"budget_tight_pct","value":75,"reason":"test clamp"},{"profile":"flash","key":"min_conf_model","value":99,"reason":"must ignore default-only"},{"profile":"flash","key":"kv_cache_preserved","raw_value":"preserve","reason":"must ignore unconsumed"},{"profile":"default","key":"budget_tight_pct","value":75,"reason":"must ignore default"}],"rules":[{"profile":"flash","state":{"direction":"up","category":"model_tier","ctx_bin":"small","cache_state":"warm","remaining_bin":"short"},"action":"keep","reason":"must ignore up"}]}`,
			},
		})
	}))
	defer srv.Close()

	tr, err := NewLoopbackHTTPTrigger(srv.URL, "local-test-model")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	evStore, _ := codevents.OpenStore(dir, nil)
	for i := 0; i < 6; i++ {
		_, _ = evStore.Append(codevents.Record{
			Component: "quota",
			Kind:      "overshoot",
			Action:    "bucket_overshoot",
			Outcome:   "error",
			Count:     1,
		})
	}
	taperOv := filepath.Join(dir, "model-tapers", "bundle.json")
	opt := New(Config{
		DataDir:             dir,
		TaperOverlayPath:    taperOv,
		GuideOverlayPath:    filepath.Join(dir, "model-guides", "bundle.json"),
		Events:              evStore,
		Trigger:             tr,
		AutoApply:           true,
		ActivateLive:        false,
		MinLLMTriggerEvents: 5,
	})
	base, _ := modeltaper.BuiltinCatalog()
	before := base.ParamsFor("flash").BudgetTightPct
	beforeConf := base.ParamsFor("flash").MinConfModel
	beforeKV := base.ParamsFor("flash").KVDefault
	res, err := opt.RunOnce(context.Background(), "trigger_test")
	if err != nil {
		t.Fatal(err)
	}
	if !res.LLMTriggered || !res.TaperApplied {
		t.Fatalf("expected LLMTriggered & TaperApplied, got %+v", res)
	}
	afterCat, _, err := loadTaperCatalog(taperOv)
	if err != nil {
		t.Fatal(err)
	}
	after := afterCat.ParamsFor("flash").BudgetTightPct
	if after != before+modeltaper.MaxParamDeltaPerCycle {
		t.Fatalf("expected clamp to %d (+%d), got %d", before+modeltaper.MaxParamDeltaPerCycle, modeltaper.MaxParamDeltaPerCycle, after)
	}
	if got := afterCat.ParamsFor("flash").MinConfModel; got != beforeConf {
		t.Fatalf("global_default_only min_conf_model mutated on flash: %d -> %d", beforeConf, got)
	}
	if got := afterCat.ParamsFor("flash").KVDefault; got != beforeKV {
		t.Fatalf("unconsumed kv_cache_preserved mutated on flash: %q -> %q", beforeKV, got)
	}
	upAdv := afterCat.Evaluate("flash", policy.State{Direction: "up", Category: "model_tier", ContextBin: "small", CacheState: "warm", RemainingBin: "short"})
	if upAdv.Action != policy.ActionEscalate {
		t.Fatalf("LLM suggestion mutated upward escalation rule: %+v", upAdv)
	}
}

func TestCollectTaperEvidence_59Trials35Switches22UpwardStarts(t *testing.T) {
	dir := t.TempDir()
	store, err := decisions.OpenStore(dir)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	baseTime := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	boolPtr := func(v bool) *bool { return &v }
	busted := false
	preserved := true

	var wantTotalValidCost float64
	totalTrials := 0
	totalSwitches := 0

	// 1. 22 trials with upward cold_start_upgrade taper_start switches (never labeled down!).
	type upStartCase struct {
		from, to, cat, group string
	}
	upwardCases := []upStartCase{
		{"flash-next", "pro-next", decisions.CategoryModelTier, "next-tier"},
		{"flash", "pro-max", decisions.CategoryModelTier, "next-tier"},
		{"flash-lite", "flash", decisions.CategoryModelTier, "next-tier"},
		{"flash-lite", "pro-next", decisions.CategoryModelTier, "next-tier"},
		{"opus-low", "opus-high", decisions.CategoryThinkingEffort, "opus"},
		{"MODEL_SYNTH_FLASH_NEXT", "MODEL_SYNTH_PRO_NEXT", decisions.CategoryModelTier, "next-tier"},
	}
	for i := range 22 {
		uc := upwardCases[i%len(upwardCases)]
		cost := 0.50 + float64(i)*0.05
		var cv *bool
		notes := ""
		switch {
		case i < 10:
			// CostValid == nil legacy parity (valid!)
			wantTotalValidCost += cost
		case i < 18:
			cv = boolPtr(true)
			wantTotalValidCost += cost
		case i < 20:
			cv = boolPtr(false) // excluded
		default:
			cv = boolPtr(true)
			notes = "remote_aggregate_only" // OR-semantics note excludes cost
		}
		tr := decisions.TaperTrial{
			TrialID:         fmt.Sprintf("up-start-%02d", i),
			ExperimentID:    "exp-59",
			Category:        uc.cat,
			CheckpointGroup: uc.group,
			Arm:             "treatment",
			SwarmID:         "swm-59",
			TaskName:        fmt.Sprintf("t-up-%02d", i),
			InitialModel:    uc.from,
			FinalModel:      uc.to,
			OutcomeStatus:   "accepted",
			Notes:           notes,
			CostEstimateUSD: cost,
			CostValid:       cv,
			TotalModelCalls: 6,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			CreatedAt:       baseTime.Add(time.Duration(i) * time.Minute),
			CompletedAt:     baseTime.Add(time.Duration(i)*time.Minute + 20*time.Second),
			Switches: []decisions.TaperSwitchEvent{
				{
					At:              baseTime.Add(time.Duration(i) * time.Minute),
					Action:          "taper_start",
					FromModel:       uc.from,
					ToModel:         uc.to,
					ContextTokens:   24000,
					CacheColdBefore: true,
					ModelCalls:      0,
				},
			},
		}
		if err := store.RecordTaperTrial(ctx, tr); err != nil {
			t.Fatalf("RecordTaperTrial %s: %v", tr.TrialID, err)
		}
		totalTrials++
		totalSwitches++
	}

	// 2. 6 trials with 2 switches each = 12 switches (downward single_jump / step / escalate).
	for i := range 6 {
		cost := 1.25
		wantTotalValidCost += cost
		tr := decisions.TaperTrial{
			TrialID:         fmt.Sprintf("multi-sw-%02d", i),
			ExperimentID:    "exp-59",
			Category:        decisions.CategoryModelTier,
			CheckpointGroup: "next-tier",
			Arm:             "treatment",
			SwarmID:         "swm-59",
			TaskName:        fmt.Sprintf("t-multi-%02d", i),
			InitialModel:    "pro-next",
			FinalModel:      "pro-next",
			OutcomeStatus:   "accepted",
			CostEstimateUSD: cost,
			CostValid:       nil, // legacy nil parity
			TotalModelCalls: 10,
			EscalationCount: 1,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    false,
			CreatedAt:       baseTime.Add(time.Duration(30+i) * time.Minute),
			CompletedAt:     baseTime.Add(time.Duration(30+i)*time.Minute + 30*time.Second),
			Switches: []decisions.TaperSwitchEvent{
				{
					At:              baseTime.Add(time.Duration(30+i)*time.Minute + 5*time.Second),
					Action:          "taper_model",
					FromModel:       "pro-next",
					ToModel:         "flash-next",
					CachePreserved:  &busted,
					ContextTokens:   48000,
					CacheColdBefore: false,
					IsSingleJump:    true,
					ModelCalls:      3,
				},
				{
					At:              baseTime.Add(time.Duration(30+i)*time.Minute + 15*time.Second),
					Action:          "escalate",
					FromModel:       "flash-next",
					ToModel:         "pro-next",
					CachePreserved:  &preserved,
					ContextTokens:   52000,
					CacheColdBefore: false,
					ModelCalls:      5,
				},
			},
		}
		if err := store.RecordTaperTrial(ctx, tr); err != nil {
			t.Fatalf("RecordTaperTrial %s: %v", tr.TrialID, err)
		}
		totalTrials++
		totalSwitches += 2
	}

	// 3. 1 trial with 1 unknown-model switch -> 13 + 22 = 35 switches total.
	unkCost := 0.80
	wantTotalValidCost += unkCost
	if err := store.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID:         "unk-sw-01",
		ExperimentID:    "exp-59",
		Category:        decisions.CategoryModelTier,
		CheckpointGroup: "next-tier",
		Arm:             "treatment",
		SwarmID:         "swm-59",
		TaskName:        "t-unk-01",
		InitialModel:    "flash-next",
		FinalModel:      "flash-next",
		OutcomeStatus:   "accepted",
		CostEstimateUSD: unkCost,
		CostValid:       boolPtr(true),
		TotalModelCalls: 5,
		Generation:      1,
		Accepted:        true,
		Gen1Accepted:    true,
		CreatedAt:       baseTime.Add(40 * time.Minute),
		CompletedAt:     baseTime.Add(40*time.Minute + 20*time.Second),
		Switches: []decisions.TaperSwitchEvent{
			{
				At:              baseTime.Add(40*time.Minute + 2*time.Second),
				Action:          "taper_start",
				FromModel:       "custom-unmapped-a",
				ToModel:         "custom-unmapped-b",
				ContextTokens:   12000,
				CacheColdBefore: true,
			},
		},
	}); err != nil {
		t.Fatalf("RecordTaperTrial unk-sw-01: %v", err)
	}
	totalTrials++
	totalSwitches++

	// 4. 30 trials with 0 switches (keeps & controls) -> 22 + 6 + 1 + 30 = 59 trials total!
	for i := range 30 {
		cost := 0.40
		wantTotalValidCost += cost
		arm := "control"
		if i%2 == 0 {
			arm = "treatment"
		}
		tr := decisions.TaperTrial{
			TrialID:         fmt.Sprintf("keep-ctrl-%02d", i),
			ExperimentID:    "exp-59",
			Category:        decisions.CategoryModelTier,
			CheckpointGroup: "next-tier",
			Arm:             arm,
			SwarmID:         "swm-59",
			TaskName:        fmt.Sprintf("t-keep-%02d", i),
			InitialModel:    "flash-next",
			FinalModel:      "flash-next",
			OutcomeStatus:   "rejected",
			CostEstimateUSD: cost,
			CostValid:       nil, // legacy nil parity
			TotalModelCalls: 8,
			EscalationCount: 1,
			Generation:      2,
			Accepted:        false,
			Gen1Accepted:    false,
			CreatedAt:       baseTime.Add(time.Duration(45+i) * time.Minute),
			CompletedAt:     baseTime.Add(time.Duration(45+i)*time.Minute + 10*time.Second),
		}
		if i >= 20 {
			tr.OutcomeStatus = "accepted"
			tr.Accepted = true
			tr.Gen1Accepted = true
			tr.Generation = 1
			tr.EscalationCount = 0
		}
		if err := store.RecordTaperTrial(ctx, tr); err != nil {
			t.Fatalf("RecordTaperTrial %s: %v", tr.TrialID, err)
		}
		totalTrials++
	}
	if totalTrials != 59 || totalSwitches != 35 {
		t.Fatalf("fixture sanity: trials=%d switches=%d, want 59 and 35", totalTrials, totalSwitches)
	}

	cat, err := modeltaper.BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	obs, taskCount, swCount, _ := collectTaperEvidence(ctx, "", cat, store, nil, baseTime.Add(2*time.Hour))
	if taskCount != 59 || swCount != 35 || len(obs) != 94 {
		t.Fatalf("collectTaperEvidence = (task=%d, sw=%d, total=%d), want (59, 35, 94)", taskCount, swCount, len(obs))
	}

	taskObs, swObs, kvObs := modeltaper.PartitionObservations(obs)
	if len(taskObs) != 59 || len(swObs) != 35 || len(kvObs) != 0 {
		t.Fatalf("PartitionObservations = (%d, %d, %d), want (59, 35, 0)", len(taskObs), len(swObs), len(kvObs))
	}

	var upStartCount, unkDirCount int
	var sumSwitchCost, sumTaskCost float64
	for _, s := range swObs {
		sumSwitchCost += s.CostUSD
		if s.CostValid {
			t.Fatalf("switch observation must never carry CostValid=true: %+v", s)
		}
		if s.SwitchKind == modeltaper.SwitchKindColdStartUpgrade {
			upStartCount++
			if s.State.Direction != "up" {
				t.Fatalf("cold_start_upgrade labeled %q, want up: %+v", s.State.Direction, s)
			}
		}
		if s.SwitchKind == modeltaper.SwitchKindColdStartUnknown {
			unkDirCount++
			if s.State.Direction != "unknown" {
				t.Fatalf("cold_start_unknown labeled %q, want unknown: %+v", s.State.Direction, s)
			}
		}
	}
	if upStartCount != 22 || unkDirCount != 1 {
		t.Fatalf("upStartCount=%d (want 22), unkDirCount=%d (want 1)", upStartCount, unkDirCount)
	}
	if sumSwitchCost != 0 {
		t.Fatalf("switch observations duplicated cost: %v", sumSwitchCost)
	}
	for _, to := range taskObs {
		if to.CostValid {
			sumTaskCost += to.CostUSD
		}
	}
	if math.Abs(sumTaskCost-wantTotalValidCost) > 1e-9 {
		t.Fatalf("task cost sum = %.6f, want %.6f", sumTaskCost, wantTotalValidCost)
	}

	// Verify ReplayObservationsWithMin replays exactly 59 task outcomes and zero duplicated costs,
	// and RunOnce enforces SavingsValid=false (no budget_tight_pct mutation despite 20 rejected keeps!).
	rows := cat.ReplayObservationsWithMin(obs, 1)
	var replayedTrials int
	var replayedCost float64
	for _, r := range rows {
		replayedTrials += r.Accepted + r.Rejected + r.Excluded
		replayedCost += r.TotalCostUSD
	}
	if replayedTrials != 59 {
		t.Fatalf("replayedTrials = %d, want 59", replayedTrials)
	}
	if math.Abs(replayedCost-wantTotalValidCost) > 1e-9 {
		t.Fatalf("replayedCost = %.6f, want %.6f", replayedCost, wantTotalValidCost)
	}

	taperOv := filepath.Join(dir, "model-tapers", "bundle.json")
	opt := New(Config{
		DataDir:             dir,
		TaperOverlayPath:    taperOv,
		GuideOverlayPath:    filepath.Join(dir, "model-guides", "bundle.json"),
		Decisions:           store,
		AutoApply:           true,
		ActivateLive:        false,
		MinLLMTriggerEvents: 100,
		Now:                 func() time.Time { return baseTime.Add(2 * time.Hour) },
	})
	res, err := opt.RunOnce(ctx, "fixture_59")
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if res.TaperTaskOutcomes != 59 || res.TaperSwitchObservations != 35 {
		t.Fatalf("RunResult counts = (%d, %d), want (59, 35)", res.TaperTaskOutcomes, res.TaperSwitchObservations)
	}
	if afterCat, _, loadErr := loadTaperCatalog(taperOv); loadErr == nil {
		baseFlash := cat.ParamsFor("flash")
		afterFlash := afterCat.ParamsFor("flash")
		if afterFlash.BudgetTightPct != baseFlash.BudgetTightPct || afterFlash.BudgetCriticalPct != baseFlash.BudgetCriticalPct {
			t.Fatalf("SavingsValid=false ratcheted budget thresholds: tight %d->%d crit %d->%d",
				baseFlash.BudgetTightPct, afterFlash.BudgetTightPct, baseFlash.BudgetCriticalPct, afterFlash.BudgetCriticalPct)
		}
	}
}

func TestRepeatedRunsRestartWatermarkPendingHoldAndRegressionRollback(t *testing.T) {
	dir := t.TempDir()
	store, err := decisions.OpenStore(dir)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	curNow := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	taperOv := filepath.Join(dir, "model-tapers", "bundle.json")
	guideOv := filepath.Join(dir, "model-guides", "bundle.json")
	boolPtr := func(v bool) *bool { return &v }
	busted := false

	// Seed 16 distressed flash trials with warm KV busts and high escalations.
	for i := range 16 {
		tr := decisions.TaperTrial{
			TrialID:         fmt.Sprintf("f-init-%02d", i),
			ExperimentID:    "exp-wm",
			Category:        decisions.CategoryModelTier,
			CheckpointGroup: "next-tier",
			Arm:             "treatment",
			SwarmID:         "swm-wm",
			TaskName:        fmt.Sprintf("t-f-%02d", i),
			InitialModel:    "flash-next",
			FinalModel:      "pro-next",
			OutcomeStatus:   "accepted",
			CostEstimateUSD: 1.0,
			CostValid:       boolPtr(true),
			TotalModelCalls: 8,
			EscalationCount: 1,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    i < 12, // 75% baseline Gen1
			CreatedAt:       curNow.Add(-time.Duration(20-i) * time.Minute),
			CompletedAt:     curNow.Add(-time.Duration(20-i)*time.Minute + 15*time.Second),
			Switches: []decisions.TaperSwitchEvent{
				{
					At:              curNow.Add(-time.Duration(20-i)*time.Minute + 5*time.Second),
					Action:          "taper_model",
					FromModel:       "flash-next",
					ToModel:         "flash-lite",
					CachePreserved:  &busted,
					ContextTokens:   40000,
					CacheColdBefore: false,
					ModelCalls:      2,
				},
			},
		}
		if err := store.RecordTaperTrial(ctx, tr); err != nil {
			t.Fatalf("RecordTaperTrial %s: %v", tr.TrialID, err)
		}
	}

	mkCfg := func() Config {
		return Config{
			DataDir:             dir,
			TaperOverlayPath:    taperOv,
			GuideOverlayPath:    guideOv,
			Decisions:           store,
			AutoApply:           true,
			ActivateLive:        false,
			ApplyCooldown:       0,
			MinLLMTriggerEvents: 100,
			RegressionMinSample: 10,
			RegressionDropPP:    0.08,
			Now:                 func() time.Time { return curNow },
		}
	}

	opt := New(mkCfg())

	// Run 1: applies seq 1 on flash.
	res1, err := opt.RunOnce(ctx, "run_1")
	if err != nil {
		t.Fatalf("Run 1: %v", err)
	}
	if !res1.TaperApplied || res1.TaperSnapshotSeq != 1 || !slices.Equal(res1.TaperChanged, []string{"flash"}) {
		t.Fatalf("Run 1 unexpected: %+v", res1)
	}
	origBaseline := opt.state.LastTaperBaselineGen1

	// Runs 2..7 on same instance + Runs 8..14 after New(cfg) restart with identical evidence:
	// MUST produce 0 extra applies and NO seq/baseline bump.
	for r := 2; r <= 7; r++ {
		curNow = curNow.Add(10 * time.Minute)
		resN, rErr := opt.RunOnce(ctx, fmt.Sprintf("run_%d", r))
		if rErr != nil {
			t.Fatalf("Run %d: %v", r, rErr)
		}
		if resN.TaperApplied || resN.TaperSnapshotSeq != 0 || !resN.NoopSkipped {
			t.Fatalf("Run %d triggered unexpected apply/no-skip: %+v", r, resN)
		}
		if opt.state.LastTaperApplySeq != 1 || opt.state.LastTaperBaselineGen1 != origBaseline {
			t.Fatalf("Run %d mutated seq=%d or baseline=%.4f", r, opt.state.LastTaperApplySeq, opt.state.LastTaperBaselineGen1)
		}
	}

	// Simulate process restart.
	opt = New(mkCfg())
	for r := 8; r <= 14; r++ {
		curNow = curNow.Add(10 * time.Minute)
		resN, rErr := opt.RunOnce(ctx, fmt.Sprintf("run_%d", r))
		if rErr != nil {
			t.Fatalf("Run %d post-restart: %v", r, rErr)
		}
		if resN.TaperApplied || resN.TaperSnapshotSeq != 0 || !resN.NoopSkipped {
			t.Fatalf("Run %d post-restart triggered unexpected apply: %+v", r, resN)
		}
	}
	hist, err := modeltaper.VerifyHistory(taperOv)
	if err != nil || len(hist) != 1 {
		t.Fatalf("expected exactly 1 overlay snapshot after 14 identical runs, got %d (err=%v)", len(hist), err)
	}

	// Watermark isolation: add a backdated stale trial for flash (must NOT re-trigger flash)
	// AND 16 fresh distressed trials for pro -> ONLY pro is updated (seq 2).
	curNow = curNow.Add(10 * time.Minute)
	if err := store.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID:         "f-stale-backdated",
		ExperimentID:    "exp-wm",
		Category:        decisions.CategoryModelTier,
		CheckpointGroup: "next-tier",
		Arm:             "treatment",
		SwarmID:         "swm-wm",
		TaskName:        "t-f-stale",
		InitialModel:    "flash-next",
		FinalModel:      "pro-next",
		OutcomeStatus:   "rejected",
		CostEstimateUSD: 1.0,
		CostValid:       boolPtr(true),
		TotalModelCalls: 8,
		EscalationCount: 1,
		Generation:      2,
		CreatedAt:       time.Date(2026, 12, 20, 11, 45, 0, 0, time.UTC), // older than flash watermark!
		CompletedAt:     time.Date(2026, 12, 20, 11, 46, 0, 0, time.UTC),
	}); err != nil {
		t.Fatal(err)
	}
	for i := range 16 {
		if err := store.RecordTaperTrial(ctx, decisions.TaperTrial{
			TrialID:         fmt.Sprintf("p-new-%02d", i),
			ExperimentID:    "exp-wm",
			Category:        decisions.CategoryModelTier,
			CheckpointGroup: "next-tier",
			Arm:             "treatment",
			SwarmID:         "swm-wm",
			TaskName:        fmt.Sprintf("t-p-%02d", i),
			InitialModel:    "pro",
			FinalModel:      "pro-max",
			OutcomeStatus:   "accepted",
			CostEstimateUSD: 2.0,
			CostValid:       boolPtr(true),
			TotalModelCalls: 8,
			EscalationCount: 1,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			CreatedAt:       curNow.Add(-time.Duration(16-i) * time.Second),
			CompletedAt:     curNow.Add(-time.Duration(16-i)*time.Second + time.Millisecond),
		}); err != nil {
			t.Fatal(err)
		}
	}
	resPro, err := opt.RunOnce(ctx, "pro_only")
	if err != nil {
		t.Fatalf("pro_only: %v", err)
	}
	if !resPro.TaperApplied || resPro.TaperSnapshotSeq != 2 || !slices.Equal(resPro.TaperChanged, []string{"pro"}) {
		t.Fatalf("expected only [pro] updated at seq 2 (flash watermark must hold), got %+v", resPro)
	}

	// Pending-eval hold: record fresh flash trial + pending HookModelTaper observation -> MUST hold flash!
	curNow = curNow.Add(10 * time.Minute)
	if err := store.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID:         "f-fresh-1",
		ExperimentID:    "exp-wm",
		Category:        decisions.CategoryModelTier,
		CheckpointGroup: "next-tier",
		Arm:             "treatment",
		SwarmID:         "swm-wm",
		TaskName:        "t-f-fresh",
		InitialModel:    "flash-next",
		FinalModel:      "pro-next",
		OutcomeStatus:   "accepted",
		CostEstimateUSD: 1.0,
		CostValid:       boolPtr(true),
		TotalModelCalls: 6,
		EscalationCount: 1,
		Generation:      1,
		Accepted:        true,
		Gen1Accepted:    true,
		CreatedAt:       curNow.Add(-time.Minute),
		CompletedAt:     curNow.Add(-30 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordObservation(ctx, decisions.Observation{
		DecisionID: "dec-pending-flash",
		Hook:       decisions.HookModelTaper,
		Model:      "flash-next",
		SwarmID:    "swm-wm",
		TaskName:   "t-f-pending",
		CreatedAt:  curNow.Add(-10 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	resHold, err := opt.RunOnce(ctx, "pending_hold")
	if err != nil {
		t.Fatalf("pending_hold: %v", err)
	}
	if !resHold.PendingEvalHold || resHold.TaperApplied || !slices.Contains(resHold.PendingEvalHoldProfiles, "flash") {
		t.Fatalf("expected PendingEvalHold on flash without apply, got %+v", resHold)
	}

	// Late outcome resolves pending decision -> hold clears cleanly.
	curNow = curNow.Add(5 * time.Minute)
	okTrue := true
	if err := store.RecordOutcome(ctx, decisions.Outcome{
		DecisionID:     "dec-pending-flash",
		Hook:           decisions.HookModelTaper,
		BaselineLabel:  "keep",
		ActualLabel:    "keep",
		OutcomeSuccess: &okTrue,
		CreatedAt:      curNow.Add(-time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	resLate, err := opt.RunOnce(ctx, "late_outcome")
	if err != nil {
		t.Fatalf("late_outcome: %v", err)
	}
	if resLate.PendingEvalHold {
		t.Fatalf("expected PendingEvalHold cleared after late outcome, got %+v", resLate)
	}
	if !resLate.TaperApplied || resLate.TaperSnapshotSeq != 3 || !slices.Equal(resLate.TaperChanged, []string{"flash"}) {
		t.Fatalf("expected only [flash] updated at seq 3 after flash pending eval resolved (must NOT mutate stale pro), got %+v", resLate)
	}
	if wmPro := opt.state.ProfileWatermarks["pro"]; wmPro.AppliedSeq != 2 {
		t.Fatalf("expected pro watermark AppliedSeq to remain 2, got %+v", wmPro)
	}

	// Regression rollback: seed 10 post-apply trials where Gen1 drops sharply below baseline.
	curNow = curNow.Add(10 * time.Minute)
	applyAt := curNow
	for i := range 10 {
		if err := store.RecordTaperTrial(ctx, decisions.TaperTrial{
			TrialID:         fmt.Sprintf("reg-%02d", i),
			ExperimentID:    "exp-wm",
			Category:        decisions.CategoryModelTier,
			CheckpointGroup: "next-tier",
			Arm:             "treatment",
			SwarmID:         "swm-wm",
			TaskName:        fmt.Sprintf("t-reg-%02d", i),
			InitialModel:    "flash-next",
			FinalModel:      "pro-next",
			OutcomeStatus:   "rejected",
			CostEstimateUSD: 1.0,
			CostValid:       boolPtr(true),
			TotalModelCalls: 8,
			Generation:      2,
			Accepted:        false,
			Gen1Accepted:    false, // 0% Gen1 << baseline
			CreatedAt:       applyAt.Add(time.Duration(i+1) * time.Second),
			CompletedAt:     applyAt.Add(time.Duration(i+1)*time.Second + time.Millisecond),
		}); err != nil {
			t.Fatal(err)
		}
	}
	resRB, err := opt.RunOnce(ctx, "regression_check")
	if err != nil {
		t.Fatalf("regression_check: %v", err)
	}
	if !resRB.RolledBack || resRB.RollbackSeq == 0 {
		t.Fatalf("expected regression rollback, got %+v", resRB)
	}

	// Subsequent run without fresh post-rollback evidence MUST NOT re-apply rolled-back policy.
	curNow = curNow.Add(10 * time.Minute)
	resPostRB, err := opt.RunOnce(ctx, "post_rollback")
	if err != nil {
		t.Fatalf("post_rollback: %v", err)
	}
	if resPostRB.TaperApplied || !resPostRB.NoopSkipped {
		t.Fatalf("post-rollback run must not re-apply stale evidence, got %+v", resPostRB)
	}
}

func TestRegressionRollback_DelayedOldFailuresVsGenuineNewFailures(t *testing.T) {
	ctx := context.Background()
	boolPtr := func(v bool) *bool { return &v }

	// Fail-closed invariant check when trial lacks both StartedAt and CreatedAt.
	if trialExposedAfterApply(decisions.TaperTrial{CompletedAt: time.Now().UTC()}, time.Now().UTC().Add(-time.Minute).UnixNano()) {
		t.Fatal("trial with neither StartedAt nor CreatedAt must not count as post-apply exposure")
	}

	seedInitialFlashTrials := func(t *testing.T, store *decisions.Store, baseNow time.Time, gen1PassCount int) {
		t.Helper()
		busted := false
		for i := range 16 {
			tr := decisions.TaperTrial{
				TrialID:         fmt.Sprintf("init-%02d", i),
				ExperimentID:    "exp-rb-exposure",
				Category:        decisions.CategoryModelTier,
				CheckpointGroup: "next-tier",
				Arm:             "treatment",
				SwarmID:         "swm-rb",
				TaskName:        fmt.Sprintf("t-init-%02d", i),
				InitialModel:    "flash-next",
				FinalModel:      "pro-next",
				OutcomeStatus:   "accepted",
				CostEstimateUSD: 1.0,
				CostValid:       boolPtr(true),
				TotalModelCalls: 8,
				EscalationCount: 1,
				Generation:      1,
				Accepted:        true,
				Gen1Accepted:    i < gen1PassCount,
				StartedAt:       baseNow.Add(-time.Duration(20-i) * time.Minute),
				CreatedAt:       baseNow.Add(-time.Duration(20-i) * time.Minute),
				CompletedAt:     baseNow.Add(-time.Duration(20-i)*time.Minute + 15*time.Second),
				Switches: []decisions.TaperSwitchEvent{
					{
						At:              baseNow.Add(-time.Duration(20-i)*time.Minute + 5*time.Second),
						Action:          "taper_model",
						FromModel:       "flash-next",
						ToModel:         "flash-lite",
						CachePreserved:  &busted,
						ContextTokens:   40000,
						CacheColdBefore: false,
						ModelCalls:      2,
					},
				},
			}
			if err := store.RecordTaperTrial(ctx, tr); err != nil {
				t.Fatalf("RecordTaperTrial %s: %v", tr.TrialID, err)
			}
		}
	}

	t.Run("delayed_old_failures_never_rollback_genuine_new_do", func(t *testing.T) {
		dir := t.TempDir()
		store, err := decisions.OpenStore(filepath.Join(dir, "decisions.db"))
		if err != nil {
			t.Fatalf("OpenStore: %v", err)
		}
		defer store.Close()

		taperOv := filepath.Join(dir, "tapers", "bundle.json")
		guideOv := filepath.Join(dir, "guides", "bundle.json")
		curNow := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
		applyAt := curNow
		seedInitialFlashTrials(t, store, curNow, 12) // 75% baseline Gen1

		mkCfg := func() Config {
			return Config{
				DataDir:             dir,
				TaperOverlayPath:    taperOv,
				GuideOverlayPath:    guideOv,
				Decisions:           store,
				AutoApply:           true,
				ActivateLive:        false,
				ApplyCooldown:       30 * time.Minute, // keeps seq 1 steady while testing exposure gating
				MinLLMTriggerEvents: 100,
				RegressionMinSample: 10,
				RegressionDropPP:    0.08,
				Now:                 func() time.Time { return curNow },
			}
		}

		opt := New(mkCfg())
		res1, err := opt.RunOnce(ctx, "apply_seq1")
		if err != nil {
			t.Fatalf("apply_seq1: %v", err)
		}
		if !res1.TaperApplied || res1.TaperSnapshotSeq != 1 || res1.TaperTaskOutcomes != 16 {
			t.Fatalf("expected seq 1 apply with 16 task outcomes, got %+v", res1)
		}

		// Record 14 delayed old-policy failures (>= RegressionMinSample=10) that finish
		// AFTER applyAt across all pre-apply timestamp shapes.
		curNow = applyAt.Add(2 * time.Minute)
		delayedTrials := make([]decisions.TaperTrial, 0, 14)
		for i := range 4 {
			// Shape 1: CreatedAt < applyAt, CompletedAt > applyAt (StartedAt omitted).
			delayedTrials = append(delayedTrials, decisions.TaperTrial{
				TrialID:         fmt.Sprintf("old-created-%02d", i),
				ExperimentID:    "exp-rb-exposure",
				Category:        decisions.CategoryModelTier,
				CheckpointGroup: "next-tier",
				Arm:             "treatment",
				SwarmID:         "swm-rb",
				TaskName:        fmt.Sprintf("t-old-c-%02d", i),
				InitialModel:    "flash-next",
				FinalModel:      "pro-next",
				OutcomeStatus:   "rejected",
				CostEstimateUSD: 1.0,
				CostValid:       boolPtr(true),
				TotalModelCalls: 8,
				Generation:      2,
				Accepted:        false,
				Gen1Accepted:    false,
				CreatedAt:       applyAt.Add(-time.Duration(5-i) * time.Minute),
				CompletedAt:     applyAt.Add(time.Duration(i+1) * 10 * time.Second),
			})
		}
		for i := range 4 {
			// Shape 2: Production flush shape (StartedAt < applyAt, CreatedAt == CompletedAt > applyAt).
			doneAt := applyAt.Add(time.Duration(i+5) * 10 * time.Second)
			delayedTrials = append(delayedTrials, decisions.TaperTrial{
				TrialID:         fmt.Sprintf("old-started-%02d", i),
				ExperimentID:    "exp-rb-exposure",
				Category:        decisions.CategoryModelTier,
				CheckpointGroup: "next-tier",
				Arm:             "treatment",
				SwarmID:         "swm-rb",
				TaskName:        fmt.Sprintf("t-old-s-%02d", i),
				InitialModel:    "flash-next",
				FinalModel:      "pro-next",
				OutcomeStatus:   "rejected",
				CostEstimateUSD: 1.0,
				CostValid:       boolPtr(true),
				TotalModelCalls: 8,
				Generation:      2,
				Accepted:        false,
				Gen1Accepted:    false,
				StartedAt:       applyAt.Add(-time.Duration(4-i) * time.Minute),
				CreatedAt:       doneAt,
				CompletedAt:     doneAt,
			})
		}
		for i := range 2 {
			// Shape 3: StartedAt omitted, CreatedAt >= CompletedAt > applyAt (incl. flush jitter),
			// DurationMs spans applyAt.
			doneAt := applyAt.Add(time.Duration(30+i*5) * time.Second)
			createdAt := doneAt
			if i == 1 {
				createdAt = doneAt.Add(500 * time.Microsecond)
			}
			delayedTrials = append(delayedTrials, decisions.TaperTrial{
				TrialID:         fmt.Sprintf("old-dur-%02d", i),
				ExperimentID:    "exp-rb-exposure",
				Category:        decisions.CategoryModelTier,
				CheckpointGroup: "next-tier",
				Arm:             "treatment",
				SwarmID:         "swm-rb",
				TaskName:        fmt.Sprintf("t-old-d-%02d", i),
				InitialModel:    "flash-next",
				FinalModel:      "pro-next",
				OutcomeStatus:   "rejected",
				CostEstimateUSD: 1.0,
				CostValid:       boolPtr(true),
				DurationMs:      120000,
				TotalModelCalls: 8,
				Generation:      2,
				Accepted:        false,
				Gen1Accepted:    false,
				CreatedAt:       createdAt,
				CompletedAt:     doneAt,
			})
		}
		for i := range 2 {
			// Shape 4: Exact apply boundary CreatedAt == applyAt.
			delayedTrials = append(delayedTrials, decisions.TaperTrial{
				TrialID:         fmt.Sprintf("old-eq-%02d", i),
				ExperimentID:    "exp-rb-exposure",
				Category:        decisions.CategoryModelTier,
				CheckpointGroup: "next-tier",
				Arm:             "treatment",
				SwarmID:         "swm-rb",
				TaskName:        fmt.Sprintf("t-old-e-%02d", i),
				InitialModel:    "flash-next",
				FinalModel:      "pro-next",
				OutcomeStatus:   "rejected",
				CostEstimateUSD: 1.0,
				CostValid:       boolPtr(true),
				TotalModelCalls: 8,
				Generation:      2,
				Accepted:        false,
				Gen1Accepted:    false,
				CreatedAt:       applyAt,
				CompletedAt:     applyAt.Add(time.Duration(40+i*5) * time.Second),
			})
		}
		for i := range 2 {
			// Shape 5: Pre-apply switch timestamp on a trial flushed after applyAt.
			delayedTrials = append(delayedTrials, decisions.TaperTrial{
				TrialID:         fmt.Sprintf("old-sw-%02d", i),
				ExperimentID:    "exp-rb-exposure",
				Category:        decisions.CategoryModelTier,
				CheckpointGroup: "next-tier",
				Arm:             "treatment",
				SwarmID:         "swm-rb",
				TaskName:        fmt.Sprintf("t-old-w-%02d", i),
				InitialModel:    "flash-next",
				FinalModel:      "pro-next",
				OutcomeStatus:   "rejected",
				CostEstimateUSD: 1.0,
				CostValid:       boolPtr(true),
				TotalModelCalls: 8,
				Generation:      2,
				Accepted:        false,
				Gen1Accepted:    false,
				CreatedAt:       applyAt.Add(time.Duration(20+i*5) * time.Second),
				CompletedAt:     applyAt.Add(time.Duration(50+i*5) * time.Second),
				Switches: []decisions.TaperSwitchEvent{
					{
						At:        applyAt.Add(-time.Duration(5+i) * time.Second),
						Action:    "taper_model",
						FromModel: "flash-next",
						ToModel:   "flash-lite",
					},
				},
			})
		}
		for _, tr := range delayedTrials {
			if err := store.RecordTaperTrial(ctx, tr); err != nil {
				t.Fatalf("RecordTaperTrial %s: %v", tr.TrialID, err)
			}
		}

		resDelayed, err := opt.RunOnce(ctx, "delayed_old_failures")
		if err != nil {
			t.Fatalf("delayed_old_failures: %v", err)
		}
		if resDelayed.RolledBack || resDelayed.RollbackSeq != 0 {
			t.Fatalf("14 delayed old-policy failures must NOT roll back seq 1, got %+v", resDelayed)
		}
		if resDelayed.TaperTaskOutcomes != 30 {
			t.Fatalf("expected all 14 late completions retained for learning (16+14=30), got %d", resDelayed.TaperTaskOutcomes)
		}
		if hist, hErr := modeltaper.VerifyHistory(taperOv); hErr != nil || len(hist) != 1 {
			t.Fatalf("expected 1 overlay snapshot after delayed old failures, got %d (err=%v)", len(hist), hErr)
		}

		// Restart optimizer to ensure persisted apply timestamp & baseline survive restart.
		opt = New(mkCfg())

		// Add 9 genuine post-apply failures (14 delayed + 9 genuine = 23 post-apply completions,
		// but only 9 exposed < RegressionMinSample=10) -> must STILL NOT roll back.
		for i := range 9 {
			start := applyAt.Add(2*time.Minute + time.Duration(i+1)*time.Second)
			if err := store.RecordTaperTrial(ctx, decisions.TaperTrial{
				TrialID:         fmt.Sprintf("new-fail-%02d", i),
				ExperimentID:    "exp-rb-exposure",
				Category:        decisions.CategoryModelTier,
				CheckpointGroup: "next-tier",
				Arm:             "treatment",
				SwarmID:         "swm-rb",
				TaskName:        fmt.Sprintf("t-new-%02d", i),
				InitialModel:    "flash-next",
				FinalModel:      "pro-next",
				OutcomeStatus:   "rejected",
				CostEstimateUSD: 1.0,
				CostValid:       boolPtr(true),
				TotalModelCalls: 8,
				Generation:      2,
				Accepted:        false,
				Gen1Accepted:    false,
				StartedAt:       start,
				CreatedAt:       start.Add(time.Second),
				CompletedAt:     start.Add(2 * time.Second),
			}); err != nil {
				t.Fatal(err)
			}
		}
		curNow = applyAt.Add(5 * time.Minute)
		resNine, err := opt.RunOnce(ctx, "nine_genuine_failures")
		if err != nil {
			t.Fatalf("nine_genuine_failures: %v", err)
		}
		if resNine.RolledBack || resNine.RollbackSeq != 0 {
			t.Fatalf("9 genuine + 14 delayed failures must NOT roll back (need 10 exposed), got %+v", resNine)
		}
		if resNine.TaperTaskOutcomes != 39 {
			t.Fatalf("expected 39 total task outcomes (16+14+9), got %d", resNine.TaperTaskOutcomes)
		}

		// 10th genuine post-apply failure reaches RegressionMinSample=10 -> MUST roll back!
		start10 := applyAt.Add(5*time.Minute + time.Second)
		if err := store.RecordTaperTrial(ctx, decisions.TaperTrial{
			TrialID:         "new-fail-09",
			ExperimentID:    "exp-rb-exposure",
			Category:        decisions.CategoryModelTier,
			CheckpointGroup: "next-tier",
			Arm:             "treatment",
			SwarmID:         "swm-rb",
			TaskName:        "t-new-09",
			InitialModel:    "flash-next",
			FinalModel:      "pro-next",
			OutcomeStatus:   "rejected",
			CostEstimateUSD: 1.0,
			CostValid:       boolPtr(true),
			TotalModelCalls: 8,
			Generation:      2,
			Accepted:        false,
			Gen1Accepted:    false,
			StartedAt:       start10,
			CreatedAt:       start10.Add(time.Second),
			CompletedAt:     start10.Add(2 * time.Second),
		}); err != nil {
			t.Fatal(err)
		}
		curNow = applyAt.Add(6 * time.Minute)
		resTen, err := opt.RunOnce(ctx, "tenth_genuine_failure")
		if err != nil {
			t.Fatalf("tenth_genuine_failure: %v", err)
		}
		if !resTen.RolledBack || resTen.RollbackSeq != 2 {
			t.Fatalf("expected rollback at seq 2 on 10th genuine post-apply failure, got %+v", resTen)
		}
		if hist, hErr := modeltaper.VerifyHistory(taperOv); hErr != nil || len(hist) != 2 {
			t.Fatalf("expected 2 overlay snapshots after rollback, got %d (err=%v)", len(hist), hErr)
		}
	})

	t.Run("late_completions_retained_for_learning_without_rollback", func(t *testing.T) {
		dir := t.TempDir()
		store, err := decisions.OpenStore(filepath.Join(dir, "decisions.db"))
		if err != nil {
			t.Fatalf("OpenStore: %v", err)
		}
		defer store.Close()

		taperOv := filepath.Join(dir, "tapers", "bundle.json")
		guideOv := filepath.Join(dir, "guides", "bundle.json")
		curNow := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
		applyAt := curNow
		seedInitialFlashTrials(t, store, curNow, 14) // 87.5% Gen1: seq 1 tunes KV margin/TTL, keeps base_rank=2

		opt := New(Config{
			DataDir:             dir,
			TaperOverlayPath:    taperOv,
			GuideOverlayPath:    guideOv,
			Decisions:           store,
			AutoApply:           true,
			ActivateLive:        false,
			ApplyCooldown:       0,
			MinLLMTriggerEvents: 100,
			RegressionMinSample: 10,
			RegressionDropPP:    0.08,
			Now:                 func() time.Time { return curNow },
		})

		res1, err := opt.RunOnce(ctx, "apply_seq1")
		if err != nil {
			t.Fatalf("apply_seq1: %v", err)
		}
		if !res1.TaperApplied || res1.TaperSnapshotSeq != 1 {
			t.Fatalf("expected seq 1 apply, got %+v", res1)
		}
		cat1, _, err := loadTaperCatalog(taperOv)
		if err != nil {
			t.Fatalf("loadTaperCatalog seq1: %v", err)
		}
		baseRankBefore := cat1.ParamsFor("flash").BaseRank

		// 12 delayed old-policy failures complete after seq 1 apply. They MUST NOT trigger
		// rollback, AND they MUST be retained for learning (driving base_rank up at seq 2).
		curNow = applyAt.Add(5 * time.Minute)
		seq2At := curNow
		for i := range 12 {
			if err := store.RecordTaperTrial(ctx, decisions.TaperTrial{
				TrialID:         fmt.Sprintf("late-learn-%02d", i),
				ExperimentID:    "exp-rb-exposure",
				Category:        decisions.CategoryModelTier,
				CheckpointGroup: "next-tier",
				Arm:             "treatment",
				SwarmID:         "swm-rb",
				TaskName:        fmt.Sprintf("t-late-%02d", i),
				InitialModel:    "flash-next",
				FinalModel:      "pro-next",
				OutcomeStatus:   "rejected",
				CostEstimateUSD: 1.0,
				CostValid:       boolPtr(true),
				TotalModelCalls: 8,
				EscalationCount: 1,
				Generation:      2,
				Accepted:        false,
				Gen1Accepted:    false,
				StartedAt:       applyAt.Add(-time.Duration(12-i) * time.Minute),
				CreatedAt:       applyAt.Add(-time.Duration(12-i) * time.Minute),
				CompletedAt:     applyAt.Add(time.Duration(i+1) * 10 * time.Second),
			}); err != nil {
				t.Fatal(err)
			}
		}

		resLearn, err := opt.RunOnce(ctx, "late_completions_learn")
		if err != nil {
			t.Fatalf("late_completions_learn: %v", err)
		}
		if resLearn.RolledBack || resLearn.RollbackSeq != 0 {
			t.Fatalf("late completions must not roll back seq 1, got %+v", resLearn)
		}
		if resLearn.TaperTaskOutcomes != 28 {
			t.Fatalf("expected 28 task outcomes (16+12 retained late completions), got %d", resLearn.TaperTaskOutcomes)
		}
		if !resLearn.TaperApplied || resLearn.TaperSnapshotSeq != 2 {
			t.Fatalf("expected retained late completions to drive seq 2 learning update, got %+v", resLearn)
		}
		cat2, _, err := loadTaperCatalog(taperOv)
		if err != nil {
			t.Fatalf("loadTaperCatalog seq2: %v", err)
		}
		if cat2.ParamsFor("flash").BaseRank != baseRankBefore+1 {
			t.Fatalf("expected retained late completions to raise flash base_rank %d -> %d, got %d",
				baseRankBefore, baseRankBefore+1, cat2.ParamsFor("flash").BaseRank)
		}

		// Genuine post-seq2 failures (started & created strictly after seq2At) DO roll back seq 2.
		for i := range 10 {
			start := seq2At.Add(time.Minute + time.Duration(i+1)*time.Second)
			if err := store.RecordTaperTrial(ctx, decisions.TaperTrial{
				TrialID:         fmt.Sprintf("post-seq2-%02d", i),
				ExperimentID:    "exp-rb-exposure",
				Category:        decisions.CategoryModelTier,
				CheckpointGroup: "next-tier",
				Arm:             "treatment",
				SwarmID:         "swm-rb",
				TaskName:        fmt.Sprintf("t-post2-%02d", i),
				InitialModel:    "flash-next",
				FinalModel:      "pro-next",
				OutcomeStatus:   "rejected",
				CostEstimateUSD: 1.0,
				CostValid:       boolPtr(true),
				TotalModelCalls: 8,
				Generation:      2,
				Accepted:        false,
				Gen1Accepted:    false,
				StartedAt:       start,
				CreatedAt:       start.Add(time.Second),
				CompletedAt:     start.Add(2 * time.Second),
			}); err != nil {
				t.Fatal(err)
			}
		}
		curNow = seq2At.Add(5 * time.Minute)
		resRB, err := opt.RunOnce(ctx, "post_seq2_genuine_rollback")
		if err != nil {
			t.Fatalf("post_seq2_genuine_rollback: %v", err)
		}
		if !resRB.RolledBack || resRB.RollbackSeq != 3 {
			t.Fatalf("expected genuine post-seq2 failures to roll back to seq 3, got %+v", resRB)
		}
	})
}

func TestFilterProposalsByWatermarkAndHold_PendingResolutionIsolation(t *testing.T) {
	o := &Optimizer{
		state: persistedState{
			PendingHeads: []string{"*|eval:dec-wild", "flash|eval:dec-flash"},
			ProfileWatermarks: map[string]profileApplyWatermark{
				"pro":   {AppliedSeq: 2, EvidenceSHA256: "fp-pro-1", MaxOutcomeUnixMs: 1000},
				"flash": {AppliedSeq: 1, EvidenceSHA256: "fp-flash-1", MaxOutcomeUnixMs: 1000},
			},
		},
	}

	// Case 1: Only flash's scoped pending head resolves; wildcard remains pending -> global hold.
	ps1 := ProposalBundle{
		Params: []ParamProposal{
			{Profile: "pro", Key: "quota_tight_pct", OldValue: "29", NewValue: "33"},
			{Profile: "flash", Key: "cache_margin_pct", OldValue: "15", NewValue: "20"},
		},
	}
	meta1 := evidenceMeta{
		pendingProfiles:  map[string]bool{"*": true},
		pendingHeads:     []string{"*|eval:dec-wild"},
		profileFPs:       map[string]string{"pro": "fp-pro-1", "flash": "fp-flash-2"},
		maxOutcomeUnixMs: map[string]int64{"pro": 1000, "flash": 1100},
	}
	elig1, held1 := o.filterProposalsByWatermarkAndHold(&ps1, meta1)
	if !held1 || len(elig1) != 0 || len(ps1.Params) != 0 {
		t.Fatalf("expected global wildcard hold, got held=%t elig=%v params=%v", held1, elig1, ps1.Params)
	}

	// Case 2: Wildcard pending head resolves; pro's FP is unchanged (must stay blocked),
	// while flash's FP changed with a backdated settlement timestamp (may proceed).
	ps2 := ProposalBundle{
		Params: []ParamProposal{
			{Profile: "pro", Key: "quota_tight_pct", OldValue: "29", NewValue: "33"},
			{Profile: "flash", Key: "cache_margin_pct", OldValue: "15", NewValue: "20"},
		},
	}
	meta2 := evidenceMeta{
		pendingProfiles:  map[string]bool{},
		pendingHeads:     nil,
		profileFPs:       map[string]string{"pro": "fp-pro-1", "flash": "fp-flash-2"},
		maxOutcomeUnixMs: map[string]int64{"pro": 1000, "flash": 950},
	}
	elig2, held2 := o.filterProposalsByWatermarkAndHold(&ps2, meta2)
	if held2 || elig2["pro"] || !elig2["flash"] || len(ps2.Params) != 1 || ps2.Params[0].Profile != "flash" {
		t.Fatalf("expected only flash eligible on wildcard resolve with unchanged pro FP, got held=%t elig=%v params=%v", held2, elig2, ps2.Params)
	}

	// Case 3: Only flash's scoped head resolves (no wildcard in state); pro even with a backdated
	// changed FP (curMax <= wm.MaxOutcomeUnixMs) must NOT have its watermark waived by flash.
	o.state.PendingHeads = []string{"flash|eval:dec-flash"}
	ps3 := ProposalBundle{
		Params: []ParamProposal{
			{Profile: "pro", Key: "quota_tight_pct", OldValue: "29", NewValue: "33"},
			{Profile: "flash", Key: "cache_margin_pct", OldValue: "15", NewValue: "20"},
		},
	}
	meta3 := evidenceMeta{
		pendingProfiles:  map[string]bool{},
		pendingHeads:     nil,
		profileFPs:       map[string]string{"pro": "fp-pro-backdated", "flash": "fp-flash-2"},
		maxOutcomeUnixMs: map[string]int64{"pro": 900, "flash": 950},
	}
	elig3, held3 := o.filterProposalsByWatermarkAndHold(&ps3, meta3)
	if held3 || elig3["pro"] || !elig3["flash"] || len(ps3.Params) != 1 || ps3.Params[0].Profile != "flash" {
		t.Fatalf("expected flash-scoped pending resolution not to waive pro watermark, got held=%t elig=%v params=%v", held3, elig3, ps3.Params)
	}

	// Case 4: Persisted ResolvedPendingProfiles preserves flash waiver across cooldown/restart
	// while keeping unrelated pro isolated.
	o.state.PendingHeads = nil
	o.state.ResolvedPendingProfiles = map[string]bool{"flash": true}
	ps4 := ProposalBundle{
		Params: []ParamProposal{
			{Profile: "pro", Key: "quota_tight_pct", OldValue: "29", NewValue: "33"},
			{Profile: "flash", Key: "cache_margin_pct", OldValue: "15", NewValue: "20"},
		},
	}
	elig4, held4 := o.filterProposalsByWatermarkAndHold(&ps4, meta3)
	if held4 || elig4["pro"] || !elig4["flash"] || len(ps4.Params) != 1 || ps4.Params[0].Profile != "flash" {
		t.Fatalf("expected persisted ResolvedPendingProfiles[flash] to waive flash only, got held=%t elig=%v params=%v", held4, elig4, ps4.Params)
	}
}

func TestCooldownAndRestartPreservesLateResolvedPendingTrial(t *testing.T) {
	dir := t.TempDir()
	store, err := decisions.OpenStore(filepath.Join(dir, "decisions.db"))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	curNow := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	taperOv := filepath.Join(dir, "tapers", "bundle.json")
	guideOv := filepath.Join(dir, "guides", "bundle.json")
	boolPtr := func(v bool) *bool { return &v }
	busted := false

	// Seed 16 flash trials and 16 pro trials, both capped at timestamp max=100ms.
	for i := range 16 {
		ts := time.UnixMilli(85 + int64(i)) // max=100 at i=15
		if err := store.RecordTaperTrial(ctx, decisions.TaperTrial{
			TrialID:         fmt.Sprintf("f-wm100-%02d", i),
			ExperimentID:    "exp-cooldown",
			Category:        decisions.CategoryModelTier,
			CheckpointGroup: "next-tier",
			Arm:             "treatment",
			SwarmID:         "swm-cool",
			TaskName:        fmt.Sprintf("t-f-%02d", i),
			InitialModel:    "flash-next",
			FinalModel:      "pro-next",
			OutcomeStatus:   "accepted",
			CostEstimateUSD: 1.0,
			CostValid:       boolPtr(true),
			TotalModelCalls: 8,
			EscalationCount: 1,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    i < 12,
			CreatedAt:       ts,
			CompletedAt:     ts,
			Switches: []decisions.TaperSwitchEvent{
				{
					At:              ts,
					Action:          "taper_model",
					FromModel:       "flash-next",
					ToModel:         "flash-lite",
					CachePreserved:  &busted,
					ContextTokens:   40000,
					CacheColdBefore: false,
					ModelCalls:      2,
				},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := store.RecordTaperTrial(ctx, decisions.TaperTrial{
			TrialID:         fmt.Sprintf("p-wm100-%02d", i),
			ExperimentID:    "exp-cooldown",
			Category:        decisions.CategoryModelTier,
			CheckpointGroup: "next-tier",
			Arm:             "treatment",
			SwarmID:         "swm-cool",
			TaskName:        fmt.Sprintf("t-p-%02d", i),
			InitialModel:    "pro",
			FinalModel:      "pro-max",
			OutcomeStatus:   "accepted",
			CostEstimateUSD: 2.0,
			CostValid:       boolPtr(true),
			TotalModelCalls: 8,
			EscalationCount: 1,
			Generation:      1,
			Accepted:        true,
			Gen1Accepted:    true,
			CreatedAt:       ts,
			CompletedAt:     ts,
		}); err != nil {
			t.Fatal(err)
		}
	}

	mkCfg := func() Config {
		return Config{
			DataDir:             dir,
			TaperOverlayPath:    taperOv,
			GuideOverlayPath:    guideOv,
			Decisions:           store,
			AutoApply:           true,
			ActivateLive:        false,
			ApplyCooldown:       5 * time.Minute,
			MinLLMTriggerEvents: 100,
			RegressionMinSample: 10,
			RegressionDropPP:    0.08,
			Now:                 func() time.Time { return curNow },
		}
	}

	opt := New(mkCfg())
	res1, err := opt.RunOnce(ctx, "initial_apply")
	if err != nil {
		t.Fatalf("initial_apply: %v", err)
	}
	if !res1.TaperApplied || res1.TaperSnapshotSeq != 1 || !slices.Equal(res1.TaperChanged, []string{"flash", "pro"}) {
		t.Fatalf("expected initial apply seq=1 for [flash, pro], got %+v", res1)
	}
	if got := opt.state.ProfileWatermarks["flash"].MaxOutcomeUnixMs; got != 100 {
		t.Fatalf("expected flash watermark max=100, got %d", got)
	}
	proWatermarkBefore := opt.state.ProfileWatermarks["pro"]
	if proWatermarkBefore.MaxOutcomeUnixMs != 100 {
		t.Fatalf("expected pro watermark max=100, got %+v", proWatermarkBefore)
	}
	catAfterSeq1, _, err := loadTaperCatalog(taperOv)
	if err != nil {
		t.Fatalf("loadTaperCatalog seq1: %v", err)
	}
	proDigestAfterSeq1 := catAfterSeq1.ParamsFor("pro")

	// Record a pending flash trial while inside cooldown (canApply=false).
	if err := store.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID:         "f-pending-90",
		ExperimentID:    "exp-cooldown",
		Category:        decisions.CategoryModelTier,
		CheckpointGroup: "next-tier",
		Arm:             "treatment",
		SwarmID:         "swm-cool",
		TaskName:        "t-f-pending-90",
		InitialModel:    "flash-next",
		FinalModel:      "pro-next",
		OutcomeStatus:   "pending",
		CostEstimateUSD: 1.0,
		CostValid:       boolPtr(true),
		TotalModelCalls: 8,
		EscalationCount: 1,
		Generation:      1,
		CreatedAt:       time.UnixMilli(90),
	}); err != nil {
		t.Fatal(err)
	}

	curNow = curNow.Add(1 * time.Minute) // elapsed 1m < 5m cooldown => canApply=false
	resHold, err := opt.RunOnce(ctx, "observe_pending_in_cooldown")
	if err != nil {
		t.Fatalf("observe_pending_in_cooldown: %v", err)
	}
	if !resHold.PendingEvalHold || resHold.TaperApplied || !slices.Equal(resHold.PendingEvalHoldProfiles, []string{"flash"}) {
		t.Fatalf("expected pending hold on flash during cooldown, got %+v", resHold)
	}

	// Settle the pending flash trial at ts=90 (< watermark max=100) with changed fingerprint while still in cooldown.
	if err := store.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID:         "f-pending-90",
		ExperimentID:    "exp-cooldown",
		Category:        decisions.CategoryModelTier,
		CheckpointGroup: "next-tier",
		Arm:             "treatment",
		SwarmID:         "swm-cool",
		TaskName:        "t-f-pending-90",
		InitialModel:    "flash-next",
		FinalModel:      "pro-next",
		OutcomeStatus:   "rejected",
		CostEstimateUSD: 1.5,
		CostValid:       boolPtr(true),
		TotalModelCalls: 8,
		EscalationCount: 1,
		Generation:      2,
		Accepted:        false,
		Gen1Accepted:    false,
		CreatedAt:       time.UnixMilli(90),
		CompletedAt:     time.UnixMilli(90),
		Switches: []decisions.TaperSwitchEvent{
			{
				At:              time.UnixMilli(90),
				Action:          "taper_model",
				FromModel:       "flash-next",
				ToModel:         "flash-lite",
				CachePreserved:  &busted,
				ContextTokens:   40000,
				CacheColdBefore: false,
				ModelCalls:      2,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	curNow = curNow.Add(1 * time.Minute) // elapsed 2m < 5m cooldown => still canApply=false
	resCooldown, err := opt.RunOnce(ctx, "settled_during_cooldown")
	if err != nil {
		t.Fatalf("settled_during_cooldown: %v", err)
	}
	if resCooldown.PendingEvalHold || resCooldown.TaperApplied {
		t.Fatalf("expected settled trial during cooldown not to apply or hold, got %+v", resCooldown)
	}
	if !slices.Equal(resCooldown.TaperChanged, []string{"flash"}) {
		t.Fatalf("expected only flash eligible during cooldown, got %+v", resCooldown.TaperChanged)
	}
	if !opt.state.ResolvedPendingProfiles["flash"] {
		t.Fatalf("expected flash preserved in ResolvedPendingProfiles during cooldown, got %+v", opt.state.ResolvedPendingProfiles)
	}
	if opt.state.LastTaperEvidenceSHA256 == resCooldown.TaperEvidenceSHA256 {
		t.Fatalf("cooldown run must not consume taper evidence fingerprint")
	}

	// Expire cooldown AND restart optimizer from persisted state.json.
	curNow = curNow.Add(5 * time.Minute) // elapsed 7m >= 5m cooldown => canApply=true
	opt = New(mkCfg())
	if !opt.state.ResolvedPendingProfiles["flash"] {
		t.Fatalf("expected ResolvedPendingProfiles[flash] to survive restart, got %+v", opt.state.ResolvedPendingProfiles)
	}

	resAfter, err := opt.RunOnce(ctx, "post_cooldown_restart")
	if err != nil {
		t.Fatalf("post_cooldown_restart: %v", err)
	}
	if !resAfter.TaperApplied || resAfter.TaperSnapshotSeq != 2 || !slices.Equal(resAfter.TaperChanged, []string{"flash"}) {
		t.Fatalf("expected exactly one flash apply at seq=2 and zero pro change, got %+v", resAfter)
	}
	if len(opt.state.ResolvedPendingProfiles) != 0 {
		t.Fatalf("expected ResolvedPendingProfiles cleared after flash apply, got %+v", opt.state.ResolvedPendingProfiles)
	}
	if got := opt.state.ProfileWatermarks["pro"]; got != proWatermarkBefore {
		t.Fatalf("pro watermark mutated unexpectedly: before=%+v after=%+v", proWatermarkBefore, got)
	}
	catAfterSeq2, _, err := loadTaperCatalog(taperOv)
	if err != nil {
		t.Fatalf("loadTaperCatalog seq2: %v", err)
	}
	if catAfterSeq2.ParamsFor("pro") != proDigestAfterSeq1 {
		t.Fatalf("pro overlay params mutated unexpectedly: before=%+v after=%+v", proDigestAfterSeq1, catAfterSeq2.ParamsFor("pro"))
	}

	// Follow-up run and second restart must be a clean no-op (exactly one flash apply total).
	curNow = curNow.Add(10 * time.Minute)
	opt = New(mkCfg())
	resNoop, err := opt.RunOnce(ctx, "post_apply_noop")
	if err != nil {
		t.Fatalf("post_apply_noop: %v", err)
	}
	if resNoop.TaperApplied || !resNoop.NoopSkipped {
		t.Fatalf("expected post-apply follow-up to be NoopSkipped, got %+v", resNoop)
	}
	hist, err := modeltaper.VerifyHistory(taperOv)
	if err != nil || len(hist) != 2 {
		t.Fatalf("expected exactly 2 overlay snapshots (initial + 1 flash apply), got %d (err=%v)", len(hist), err)
	}
}

func TestReconcileResolvedPendingSemanticNoopAndFailureRetention(t *testing.T) {
	dir := t.TempDir()
	store, err := decisions.OpenStore(filepath.Join(dir, "decisions.db"))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	defer store.Close()

	ctx := context.Background()
	curNow := time.Date(2026, 12, 20, 14, 0, 0, 0, time.UTC)
	taperOv := filepath.Join(dir, "tapers", "bundle.json")
	guideOv := filepath.Join(dir, "guides", "bundle.json")

	// Seed 1 pending trial for flash, then settle it to a healthy trial that produces
	// no deterministic taper proposal (semantic no-op). Verify waiver persists during
	// canApply=false + restart, and only clears/consumes fingerprint when canApply=true.
	if err := store.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID:         "f-noop-pend",
		ExperimentID:    "exp-noop",
		Category:        decisions.CategoryModelTier,
		CheckpointGroup: "next-tier",
		Arm:             "treatment",
		SwarmID:         "swm-noop",
		TaskName:        "t-noop-1",
		InitialModel:    "flash-next",
		FinalModel:      "flash-next",
		OutcomeStatus:   "pending",
		CreatedAt:       time.UnixMilli(90),
	}); err != nil {
		t.Fatal(err)
	}

	autoApply := true
	cooldown := 5 * time.Minute
	mkCfg := func() Config {
		return Config{
			DataDir:             dir,
			TaperOverlayPath:    taperOv,
			GuideOverlayPath:    guideOv,
			Decisions:           store,
			AutoApply:           autoApply,
			ActivateLive:        false,
			ApplyCooldown:       cooldown,
			MinLLMTriggerEvents: 100,
			Now:                 func() time.Time { return curNow },
		}
	}

	opt := New(mkCfg())
	// Simulate recent apply so cooldown is active (canApply=false).
	opt.state.LastApplyUnixMs = curNow.UnixMilli()
	opt.saveStateLocked()

	res1, err := opt.RunOnce(ctx, "pend_observed")
	if err != nil {
		t.Fatalf("pend_observed: %v", err)
	}
	if !res1.PendingEvalHold {
		t.Fatalf("expected PendingEvalHold, got %+v", res1)
	}

	// Settle pending trial as clean acceptance (insufficient samples => semantic no-op).
	if err := store.RecordTaperTrial(ctx, decisions.TaperTrial{
		TrialID:         "f-noop-pend",
		ExperimentID:    "exp-noop",
		Category:        decisions.CategoryModelTier,
		CheckpointGroup: "next-tier",
		Arm:             "treatment",
		SwarmID:         "swm-noop",
		TaskName:        "t-noop-1",
		InitialModel:    "flash-next",
		FinalModel:      "flash-next",
		OutcomeStatus:   "accepted",
		Accepted:        true,
		Gen1Accepted:    true,
		CreatedAt:       time.UnixMilli(90),
		CompletedAt:     time.UnixMilli(90),
	}); err != nil {
		t.Fatal(err)
	}

	curNow = curNow.Add(1 * time.Minute) // still in cooldown (canApply=false)
	res2, err := opt.RunOnce(ctx, "noop_during_cooldown")
	if err != nil {
		t.Fatalf("noop_during_cooldown: %v", err)
	}
	if res2.TaperApplied || !opt.state.ResolvedPendingProfiles["flash"] {
		t.Fatalf("expected flash waiver kept during cooldown even on empty bundle, got applied=%t resolved=%+v",
			res2.TaperApplied, opt.state.ResolvedPendingProfiles)
	}
	if opt.state.LastTaperEvidenceSHA256 == res2.TaperEvidenceSHA256 {
		t.Fatalf("must not consume fingerprint during cooldown")
	}

	// Restart while AutoApply=false after cooldown expires: still must NOT consume waiver/fingerprint.
	curNow = curNow.Add(5 * time.Minute)
	autoApply = false
	opt = New(mkCfg())
	res3, err := opt.RunOnce(ctx, "noop_auto_apply_off")
	if err != nil {
		t.Fatalf("noop_auto_apply_off: %v", err)
	}
	if !opt.state.ResolvedPendingProfiles["flash"] || opt.state.LastTaperEvidenceSHA256 == res3.TaperEvidenceSHA256 {
		t.Fatalf("AutoApply=false must not drop resolved waiver or consume fingerprint: resolved=%+v fp=%q",
			opt.state.ResolvedPendingProfiles, opt.state.LastTaperEvidenceSHA256)
	}

	// Re-enable AutoApply=true (canApply=true) -> eligible semantic no-op consumes waiver & fingerprint.
	autoApply = true
	opt = New(mkCfg())
	res4, err := opt.RunOnce(ctx, "noop_can_apply_true")
	if err != nil {
		t.Fatalf("noop_can_apply_true: %v", err)
	}
	if res4.TaperApplied || len(opt.state.ResolvedPendingProfiles) != 0 {
		t.Fatalf("expected semantic no-op under AutoApply&&canApply to clear waiver, got applied=%t resolved=%+v",
			res4.TaperApplied, opt.state.ResolvedPendingProfiles)
	}
	if opt.state.LastTaperEvidenceSHA256 != res4.TaperEvidenceSHA256 {
		t.Fatalf("expected fingerprint consumed after eligible semantic no-op")
	}

	// Verify reconcileResolvedPendingLocked retains waivers on build/apply failures.
	opt.state.ResolvedPendingProfiles = map[string]bool{"flash": true}
	opt.reconcileResolvedPendingLocked(evidenceMeta{}, true, false, false, false, nil) // build failure
	if !opt.state.ResolvedPendingProfiles["flash"] {
		t.Fatalf("expected waiver retained on build failure")
	}
	opt.reconcileResolvedPendingLocked(evidenceMeta{}, true, true, true, false, nil) // actionable but apply failed
	if !opt.state.ResolvedPendingProfiles["flash"] {
		t.Fatalf("expected waiver retained on apply failure")
	}
}
