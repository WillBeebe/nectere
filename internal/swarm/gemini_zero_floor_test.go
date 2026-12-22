package swarm

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
	"github.com/WillBeebe/nectere/v2/internal/swarm/resources"
)

func clearFloorEnvVars(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		Env3PVerifierFloorPct,
		EnvWTUOpBFloorPct,
		EnvSoftQuotaFloorPct,
		EnvLiteQuotaFloorPct,
		EnvWTUSoftOffloadPct,
		EnvCriticalOffloadPct,
		EnvVerifierReservePct,
		Env3PHardFloorPct,
		EnvGeminiHardFloorPct,
		EnvNon3PHardFloorPct,
	} {
		t.Setenv(k, "")
	}
}

func TestGeminiZeroFloor_DefaultsAndFamilyHelpers(t *testing.T) {
	clearFloorEnvVars(t)

	if Default3PHardQuotaFloorPct != 2.0 || DefaultHardQuotaFloorPct != 2.0 || DefaultNon3PHardQuotaFloorPct != 0.0 {
		t.Fatalf("unexpected hard floor defaults: 3p=%v compat=%v non3p=%v",
			Default3PHardQuotaFloorPct, DefaultHardQuotaFloorPct, DefaultNon3PHardQuotaFloorPct)
	}
	if Default3PSoftQuotaFloorPct != 4.0 || DefaultSoftQuotaFloorPct != 4.0 || DefaultNon3PSoftQuotaFloorPct != 0.0 {
		t.Fatalf("unexpected soft floor defaults: 3p=%v compat=%v non3p=%v",
			Default3PSoftQuotaFloorPct, DefaultSoftQuotaFloorPct, DefaultNon3PSoftQuotaFloorPct)
	}
	if DefaultSecondaryScoreFloorPct != 0.0 || DefaultLiteQuotaFloorPct != 0.0 ||
		DefaultWTUSoftOffloadPct != 0.0 || DefaultCriticalOrchestratorOffloadPct != 0.0 ||
		DefaultWTUOpBFloorPct != 0.0 {
		t.Fatalf("expected 0.0 non-3P/soft-offload defaults, got sec=%v lite=%v wtuOff=%v critOff=%v opB=%v",
			DefaultSecondaryScoreFloorPct, DefaultLiteQuotaFloorPct,
			DefaultWTUSoftOffloadPct, DefaultCriticalOrchestratorOffloadPct, DefaultWTUOpBFloorPct)
	}
	if Default3PVerifierFloorPct != 15.0 || DefaultVerifierReservePct != 40.0 || DefaultUpWeight3PFloorPct != 40.0 {
		t.Fatalf("3P protection defaults changed unexpectedly: verFloor=%v reserve=%v upWeight=%v",
			Default3PVerifierFloorPct, DefaultVerifierReservePct, DefaultUpWeight3PFloorPct)
	}

	// Default per-family hard & soft floors.
	if got := HardQuotaFloorPctForFamily("anthropic"); got != 2.0 {
		t.Fatalf("HardQuotaFloorPctForFamily(anthropic) = %v, want 2.0", got)
	}
	if got := HardQuotaFloorPctForFamily("google"); got != 0.0 {
		t.Fatalf("HardQuotaFloorPctForFamily(google) = %v, want 0.0", got)
	}
	if got := HardQuotaFloorPctForFamily("openai"); got != 2.0 {
		t.Fatalf("HardQuotaFloorPctForFamily(openai) = %v, want 2.0", got)
	}
	if got := SoftQuotaFloorPctForFamily("anthropic"); got != 4.0 {
		t.Fatalf("SoftQuotaFloorPctForFamily(anthropic) = %v, want 4.0", got)
	}
	if got := SoftQuotaFloorPctForFamily("openai"); got != 4.0 {
		t.Fatalf("SoftQuotaFloorPctForFamily(openai) = %v, want 4.0", got)
	}
	if got := SoftQuotaFloorPctForFamily("google"); got != 0.0 {
		t.Fatalf("SoftQuotaFloorPctForFamily(google) = %v, want 0.0", got)
	}

	// Explicit env overrides.
	t.Setenv(EnvGeminiHardFloorPct, "1.5")
	if got := HardQuotaFloorPctForFamily("google"); got != 1.5 {
		t.Fatalf("EnvGeminiHardFloorPct override = %v, want 1.5", got)
	}
	if got := HardQuotaFloorPctForFamily("anthropic"); got != 2.0 {
		t.Fatalf("EnvGeminiHardFloorPct must not affect anthropic: got %v", got)
	}
	t.Setenv(EnvGeminiHardFloorPct, "")
	t.Setenv(EnvNon3PHardFloorPct, "0.5")
	if got := HardQuotaFloorPctForFamily("google"); got != 0.5 {
		t.Fatalf("EnvNon3PHardFloorPct override = %v, want 0.5", got)
	}
	t.Setenv(EnvNon3PHardFloorPct, "")
	t.Setenv(Env3PHardFloorPct, "3.0")
	if got := HardQuotaFloorPctForFamily("anthropic"); got != 3.0 {
		t.Fatalf("Env3PHardFloorPct override = %v, want 3.0", got)
	}
	t.Setenv(Env3PHardFloorPct, "")

	t.Setenv(EnvSoftQuotaFloorPct, "7.5")
	if got := resources.SoftQuotaFloorPctForFamily("google"); got != 7.5 {
		t.Fatalf("explicit NECTERE_SOFT_QUOTA_FLOOR_PCT must override google: got %v", got)
	}
	if got := resources.SoftQuotaFloorPctForFamily("anthropic"); got != 7.5 {
		t.Fatalf("explicit NECTERE_SOFT_QUOTA_FLOOR_PCT must override anthropic: got %v", got)
	}
}

func TestGeminiZeroFloor_AllowAtPointOneFreezeAtZeroAndClaudePreserved(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	clearFloorEnvVars(t)
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

	// 1. Gemini at 0.1% is NOT frozen and remains usable across lite, standard, critical, and WTU.
	mPointOne := makeCatalogWith(now, map[string]float64{
		synthBucketLite:      0.1,
		synthBucketFlashNext: 0.1,
		synthBucketAlpha:     0.1,
		synthBucketProNext:   0.1,
		synthBucketBetaWTU:   0.1,
		synthBucket3P:        50.0,
	})
	bc := newBucketCtrlAt(now, mPointOne)
	for _, bid := range []string{synthBucketLite, synthBucketFlashNext, synthBucketAlpha, synthBucketProNext, synthBucketBetaWTU} {
		if bc.IsBucketFrozen(bid) {
			t.Fatalf("expected Gemini bucket %s unfrozen at 0.1%%", bid)
		}
		if bc.IsBucketDegradedQuota(bid) {
			t.Fatalf("expected Gemini bucket %s non-degraded at 0.1%%", bid)
		}
	}
	mustCascade(t, "lite_0.1_primary", mPointOne, CascadeRequest{Requested: "flash-lite", Role: RoleWorker, Now: now}, synthCodeLite, "primary")
	mustCascade(t, "std_0.1_primary", mPointOne, cascAuto(CostTierStandard, 0, now), synthCodeFlashNext, "primary")
	mustCascade(t, "crit_0.1_primary", mPointOne, cascAuto(CostTierCritical, 0, now), synthCodeProNext, "primary")
	// Google WTU at 0.1% with other Google buckets at 0.0% stays primary (no WTU soft offload, no hard freeze, no 3P spillover).
	mWTUOnly := makeCatalogWith(now, map[string]float64{
		synthBucketLite:      0.0,
		synthBucketFlashNext: 0.0,
		synthBucketAlpha:     0.0,
		synthBucketProNext:   0.0,
		synthBucketBetaWTU:   0.1,
		synthBucket3P:        50.0,
	})
	mustCascade(t, "wtu_0.1_primary", mWTUOnly, cascSpill("beta-xhigh", RoleWorker, now), synthCodeBetaXHigh, "primary")

	// 2. Gemini at 0.0% IS frozen and spills via Op A even onto a 0.5% secondary Google bucket.
	mZero := makeCatalogWith(now, map[string]float64{
		synthBucketFlashNext: 0.0,
		synthBucketAlpha:     0.5,
		synthBucketBetaWTU:   0.5,
		synthBucketProNext:   0.0,
		synthBucket3P:        50.0,
	})
	bcZero := newBucketCtrlAt(now, mZero)
	if !bcZero.IsBucketFrozen(synthBucketFlashNext) || !bcZero.IsBucketFrozen(synthBucketProNext) {
		t.Fatal("expected Gemini buckets at 0.0% to freeze")
	}
	if bcZero.IsBucketFrozen(synthBucketAlpha) {
		t.Fatal("expected Gemini secondary bucket at 0.5% to stay unfrozen")
	}
	mustCascade(t, "std_0.0_spills_to_alpha_0.5", mZero, cascAuto(CostTierStandard, 0, now), synthCodeAlphaMed, "op_a")

	// 3. Claude / 3P preserves 2.0% hard floor (when expiring <=1h), 15% tapering verifier floor, and 40% reserve.
	mAnth21 := makeCatalogWith(now, map[string]float64{synthBucket3P: 2.1})
	setBucketQuota(mAnth21, synthBucket3P, 2.1, now.Add(45*time.Minute))
	bcAnth21 := newBucketCtrlAt(now, mAnth21)
	if bcAnth21.IsBucketFrozen(synthBucket3P) {
		t.Fatal("expected expiring 3P at 2.1% (> 2.0% hard floor) to stay unfrozen")
	}
	if !bcAnth21.IsBucketDegradedQuota(synthBucket3P) {
		t.Fatal("expected 3P at 2.1% (<= 4.0% 3P soft floor) to report degraded quota")
	}
	mustCascade(t, "3p_expiring_2.1_allowed", mAnth21, cascSpill("opus-low", RoleVerifier, now), synthCodeOpusLow, "primary")

	mAnth20 := makeCatalogWith(now, map[string]float64{synthBucket3P: 2.0})
	setBucketQuota(mAnth20, synthBucket3P, 2.0, now.Add(45*time.Minute))
	bcAnth20 := newBucketCtrlAt(now, mAnth20)
	if !bcAnth20.IsBucketFrozen(synthBucket3P) {
		t.Fatal("expected expiring 3P at 2.0% (<= 2.0% hard floor) to freeze")
	}
	mustCascade(t, "3p_expiring_2.0_frozen", mAnth20, cascSpill("opus-low", RoleVerifier, now), "", "3p_google_fallback")

	// Non-expiring 3P at 14% stays frozen under 15% verifier floor; worker at 30% stays blocked by 40% reserve.
	mAnth14 := makeCatalogWith(now, map[string]float64{synthBucket3P: 14.0})
	mustCascade(t, "3p_14_ver_floor", mAnth14, cascSpill("opus-low", RoleVerifier, now), "", "3p_google_fallback")
	mAnth30 := makeCatalogWith(now, map[string]float64{synthBucket3P: 30.0})
	mustCascade(t, "3p_30_worker_reserve", mAnth30, cascSpill("opus-high", RoleWorker, now), "", "3p_google_fallback")
	mustCascade(t, "3p_30_verifier_ok", mAnth30, cascSpill("opus-high", RoleVerifier, now), synthCodeOpusHigh, "primary")
}

func TestGeminiZeroFloor_ReserveRampAndStickinessLine649Fix(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	clearFloorEnvVars(t)
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

	// 1. Gemini reserveRamp must be > 0 at 1.5% (not zeroed by legacy 2.0% hard floor).
	mLow := makeCatalogWith(now, map[string]float64{synthBucketProNext: 1.5, synthBucketFlashNext: 1.5})
	eval := buildCascadeEvalContext(mLow, nil, CongestionSnapshot{}, now)
	pm, ok := eval.modelByEnum(synthCodeProNext)
	if !ok {
		t.Fatal("missing pro-next in synthetic catalog")
	}
	score := scoreCascadeCandidate(eval, pm, 0, CascadeRequest{Now: now}, 0, synthBucketProNext)
	if score <= 0.0 {
		t.Fatalf("expected Gemini reserveRamp > 0 at 1.5%% (score > 0), got %v", score)
	}

	// 2. Mid-lease stickiness must NOT replace hardFloorPct=0.0 with 2.0%:
	//    a warm Gemini lease at 1.5% inside cooldown stays sticky_keep instead of hard-bypassing.
	mWarm := makeCatalogWith(now, map[string]float64{synthBucketFlashNext: 1.5, synthBucketAlpha: 100.0})
	mustCascade(t, "warm_gemini_1.5_sticky_keep", mWarm, cascWarm("auto", synthCodeFlashNext, 30*time.Second, 0, now), synthCodeFlashNext, "sticky_keep")

	// At 0.0%, warm Gemini lease IS hard-unavailable and bypasses stickiness via op_a.
	mWarmZero := makeCatalogWith(now, map[string]float64{synthBucketFlashNext: 0.0, synthBucketAlpha: 100.0})
	mustCascade(t, "warm_gemini_0.0_bypasses_sticky", mWarmZero, cascWarm("auto", synthCodeFlashNext, 5*time.Second, MaxHorizontalSwitchesPerLease, now), synthCodeAlphaMed, "op_a")
}

func TestGeminiZeroFloor_Single429FastFreeze(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	clearFloorEnvVars(t)
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

	// 1. At 0.5% (and exact 1.0%), a SINGLE 429 fast-freezes the bucket and spills via op_a (even bypassing warm stickiness).
	for _, pct := range []float64{0.05, 0.5, 1.0} {
		m := makeCatalogWith(now, map[string]float64{synthBucketFlashNext: pct, synthBucketAlpha: 80.0})
		bc := newBucketCtrlAt(now, m)
		bc.RecordBucket429(synthBucketFlashNext)

		req := cascAuto(CostTierStandard, 0, now)
		req.Buckets = bc
		dec := mustCascade(t, "single_429_low_quota", m, req, synthCodeAlphaMed, "op_a")
		if !dec.Cascaded {
			t.Fatalf("pct=%.2f: expected cascaded op_a on single 429, got %+v", pct, dec)
		}

		warm := cascWarm("auto", synthCodeFlashNext, 5*time.Second, MaxHorizontalSwitchesPerLease, now)
		warm.Buckets = bc
		mustCascade(t, "single_429_low_quota_bypasses_sticky", m, warm, synthCodeAlphaMed, "op_a")
	}

	// 2. Above 1.0% (e.g. 1.1% or 50%), a single 429 does NOT fast-freeze; 2 recent 429s are required.
	for _, tc := range []struct {
		primPct, secPct float64
	}{{1.1, 0.5}, {50.0, 10.0}} {
		m := makeCatalogWith(now, map[string]float64{synthBucketFlashNext: tc.primPct, synthBucketAlpha: tc.secPct, synthBucketBetaWTU: tc.secPct})
		bc := newBucketCtrlAt(now, m)
		bc.RecordBucket429(synthBucketFlashNext)

		eval1 := buildCascadeEvalContext(m, bc, CongestionSnapshot{}, now)
		if isBucketRateLimited429(eval1.buckets[synthBucketFlashNext]) {
			t.Fatalf("pct=%.1f: single 429 above 1.0%% must not trigger fast-freeze", tc.primPct)
		}
		req := cascAuto(CostTierStandard, 0, now)
		req.Buckets = bc
		mustCascade(t, "single_429_above_1pct_stays", m, req, synthCodeFlashNext, "primary")

		bc.RecordBucket429(synthBucketFlashNext)
		eval2 := buildCascadeEvalContext(m, bc, CongestionSnapshot{}, now)
		if !isBucketRateLimited429(eval2.buckets[synthBucketFlashNext]) {
			t.Fatalf("pct=%.1f: 2 recent 429s must trigger rate-limit freeze", tc.primPct)
		}
		mustCascade(t, "two_429s_above_1pct_spills", m, req, synthCodeAlphaMed, "op_a")
	}

	// 3. Expired bucket at 0.5% with 1 recent 429 does NOT trigger single-429 fast-freeze.
	mExp := makeCatalogWith(now, map[string]float64{synthBucketFlashNext: 0.5, synthBucketAlpha: 10.0, synthBucketBetaWTU: 10.0})
	setBucketQuota(mExp, synthBucketFlashNext, 0.5, now.Add(-5*time.Second))
	bcExp := newBucketCtrlAt(now, mExp)
	bcExp.RecordBucket429(synthBucketFlashNext)
	reqExp := cascAuto(CostTierStandard, 0, now)
	reqExp.Buckets = bcExp
	mustCascade(t, "expired_single_429_not_fast_frozen", mExp, reqExp, synthCodeFlashNext, "primary")

	// 4. Taper guard honors 0% Gemini floor and single-429 fast-freeze <= 1.0%.
	mTaper := makeCatalogWith(now, map[string]float64{synthBucketProNext: 50.0, synthBucketFlashNext: 0.5, synthBucketLite: 50.0})
	bcTaper := newBucketCtrlAt(now, mTaper)
	if dec, ok := SelectNextModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeProNext, Role: RoleWorker, Models: mTaper, Buckets: bcTaper, Now: now,
	}); !ok || dec.Enum != synthCodeFlashNext {
		t.Fatalf("expected taper to allow Gemini flash-next at 0.5%% with 0 429s, got (%+v, %v)", dec, ok)
	}
	bcTaper.RecordBucket429(synthBucketFlashNext)
	if dec, ok := SelectNextModelTierRung(TaperRungRequest{
		CurrentEnum: synthCodeProNext, Role: RoleWorker, Models: mTaper, Buckets: bcTaper, Now: now,
	}); ok {
		t.Fatalf("expected single 429 at 0.5%% to block taper to flash-next, got %+v", dec)
	}

	// 5. Mixed host catalog (Cursor): Gemini at 0.5% stays eligible, Claude at 1.5% is frozen by 2.0% 3P floor.
	reset := now.Add(6 * time.Hour).Format(time.RFC3339)
	cursorModels := []lsclient.ModelInfo{
		{ModelEnum: "gemini-3-flash", Label: "Gemini 3 Flash", BucketID: "cur-google", QuotaKnown: true, QuotaPct: 0.5, ResetTime: reset},
		{ModelEnum: "claude-4.6-sonnet", Label: "Claude 4.6 Sonnet", BucketID: "cur-anth", QuotaKnown: true, QuotaPct: 1.5, ResetTime: reset},
	}
	evalCursor := buildCascadeEvalContextWithProfile(cursorModels, nil, CongestionSnapshot{}, now, "cursor")
	cands := buildCursorCandidates(evalCursor, cursorModels, "", nil)
	if !placement.CandidateHealthy(cands[0], false) {
		t.Fatalf("expected Cursor Gemini candidate at 0.5%% healthy, got %+v", cands[0])
	}
	if placement.CandidateHealthy(cands[1], false) {
		t.Fatalf("expected Cursor Claude candidate at 1.5%% frozen by 2%% 3P floor, got %+v", cands[1])
	}
}

func TestGeminiZeroFloor_SpawnModelGuidePerFamilyFloor(t *testing.T) {
	clearFloorEnvVars(t)
	h := newCascadeHarness(t)
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	reset := now.Add(6 * time.Hour).Format(time.RFC3339)

	// 1. Gemini guide override: accepted at 0.5% (> 0% non-3P floor), rejected at 0.0%.
	workerGuide := spawnModelGuide{work: modelGuideWork(RoleWorker, CostTierStandard, false, "Refresh imports")}
	workerReq := CascadeRequest{Role: RoleWorker, Requested: "auto:standard", IsAuto: true, CostTier: CostTierStandard, Now: now}
	for _, tc := range []struct {
		name string
		pct  float64
		want string
	}{
		{"gemini_0.5_accepted", 0.5, "gemini-4-test-low"},
		{"gemini_0.0_rejected", 0.0, "flash"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			models := []lsclient.ModelInfo{
				{Label: "Gemini Flash", ModelEnum: "flash", BucketID: "g-base", QuotaKnown: true, QuotaPct: 95, ResetTime: reset},
				{Label: "implementation-specialist", ModelEnum: "gemini-4-test-low", BucketID: "g-spec", QuotaKnown: true, QuotaPct: tc.pct, ResetTime: reset},
			}
			got, err := h.mgr.resolveSpawnCascade(models, workerReq, workerGuide, true)
			noErr(t, err, "resolveSpawnCascade")
			if got.Resolved.Enum != tc.want {
				t.Fatalf("%s: got %q (op=%s), want %q", tc.name, got.Resolved.Enum, got.Operator, tc.want)
			}
		})
	}

	// 2. Claude/Anthropic guide override: rejected at 1.5% (<= 2% hard floor) and 3.5% (<= 4% 3P soft floor), accepted at 5.0%.
	verGuide := spawnModelGuide{work: modelGuideWork(RoleVerifier, "", true, "Check the result")}
	verReq := CascadeRequest{Role: RoleVerifier, QuotaClass: QuotaClassVerifier, Requested: "auto", IsAuto: true, Now: now}
	for _, tc := range []struct {
		name string
		pct  float64
		want string
	}{
		{"claude_1.5_rejected", 1.5, "claude-opus-4-6"},
		{"claude_3.5_rejected", 3.5, "claude-opus-4-6"},
		{"claude_5.0_accepted", 5.0, "claude-opus-test"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			models := []lsclient.ModelInfo{
				{Label: "regular", ModelEnum: "claude-opus-4-6", BucketID: "c-base", QuotaKnown: true, QuotaPct: 90, ResetTime: reset},
				{Label: "review-specialist", ModelEnum: "claude-opus-test", BucketID: "c-spec", QuotaKnown: true, QuotaPct: tc.pct, ResetTime: reset},
			}
			got, err := h.mgr.resolveSpawnCascade(models, verReq, verGuide, true)
			noErr(t, err, "resolveSpawnCascade")
			if got.Resolved.Enum != tc.want {
				t.Fatalf("%s: got %q (op=%s), want %q", tc.name, got.Resolved.Enum, got.Operator, tc.want)
			}
		})
	}
}
