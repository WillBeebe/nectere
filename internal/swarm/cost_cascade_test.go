package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

func makeFullCascadeTestCatalog(now time.Time) []lsclient.ModelInfo {
	r10 := now.Add(10 * time.Hour).UTC().Format(time.RFC3339)
	dq := map[string]float64{"gemini-2.5-flash-lite": 95, BucketGeminiFlashNext: 100, BucketGeminiFlash: 85, "gemini-next-v2": 70, "gemini-google-teamfood-wtu-v2": 60, "3p-wtu-daily": 50}
	out := make([]lsclient.ModelInfo, 0, len(canonicalModelSpecs))
	for _, s := range canonicalModelSpecs {
		out = append(out, lsclient.ModelInfo{Label: s.label, ModelEnum: mp(s.code), BucketID: s.bucketID, QuotaKnown: true, QuotaPct: dq[s.bucketID], ResetTime: r10})
	}
	return out
}

func setBucketQuota(models []lsclient.ModelInfo, bucketID string, pct float64, resetAt time.Time) {
	rs := ""
	if !resetAt.IsZero() {
		rs = resetAt.UTC().Format(time.RFC3339)
	}
	for i := range models {
		if models[i].BucketID == bucketID {
			models[i].QuotaKnown, models[i].QuotaPct = true, pct
			if rs != "" {
				models[i].ResetTime = rs
			}
		}
	}
}

func disableEnums(models []lsclient.ModelInfo, enums ...string) {
	for i := range models {
		if slices.Contains(enums, models[i].ModelEnum) {
			models[i].Disabled = true
		}
	}
}

func makeCatalogWith(now time.Time, quotas map[string]float64, disabled ...string) []lsclient.ModelInfo {
	m := makeFullCascadeTestCatalog(now)
	reset := now.Add(10 * time.Hour)
	for b, pct := range quotas {
		setBucketQuota(m, b, pct, reset)
	}
	disableEnums(m, disabled...)
	return m
}

func newBucketCtrlAt(now time.Time, models []lsclient.ModelInfo) *BucketQuotaController {
	bc := NewBucketQuotaController(64)
	bc.SetClockForTests(func() time.Time { return now })
	if len(models) > 0 {
		bc.UpdateFromModels(models)
	}
	return bc
}

func mustCascade(t *testing.T, name string, models []lsclient.ModelInfo, req CascadeRequest, wantEnum, wantOp string) CascadeDecision {
	t.Helper()
	dec, err := ResolveModelWithCascadeFromModels(models, req)
	if err != nil {
		t.Fatalf("%s: unexpected err: %v", name, err)
	}
	if (wantEnum != "" && dec.Resolved.Enum != wantEnum) || (wantOp != "" && dec.Operator != wantOp) {
		t.Fatalf("%s: got (enum=%q op=%q), want (enum=%q op=%q) dec=%+v", name, dec.Resolved.Enum, dec.Operator, wantEnum, wantOp, dec)
	}
	return dec
}

func cascAuto(tier string, width int, now time.Time) CascadeRequest {
	return CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: tier, WorkerWidth: width, Now: now}
}

func cascSpill(model, role string, now time.Time) CascadeRequest {
	return CascadeRequest{Requested: model, Role: role, AllowSpillover: true, Now: now}
}

func cascWarm(req, curCode string, switchAgo time.Duration, switches int, now time.Time) CascadeRequest {
	r := CascadeRequest{Requested: req, Role: RoleWorker, WarmLease: true, CurrentEnum: mp(curCode), HorizontalSwitches: switches, Now: now}
	if switchAgo > 0 {
		r.LastSwitchAt = now.Add(-switchAgo)
	}
	if req == "auto" || strings.HasPrefix(req, "auto:") {
		r.Requested, r.IsAuto, r.CostTier = "auto", true, strings.TrimPrefix(req, "auto:")
		if req == "auto" {
			r.CostTier = CostTierStandard
		}
	} else {
		r.AllowSpillover = true
	}
	return r
}

type poolRow struct {
	code, pool, bucket string
	deg                float64
	is3p               bool
	weights            map[string]float64
}

func w1(k string, v float64) map[string]float64 { return map[string]float64{k: v} }

func mkCong(stale bool, rows ...poolRow) CongestionSnapshot {
	byEnum := make(map[string]PoolCongestion, len(rows))
	for _, r := range rows {
		byEnum[mp(r.code)] = PoolCongestion{ServingPool: r.pool, Bucket: r.bucket, DegradedArmShare: r.deg, Is3P: r.is3p, ArmWeights: r.weights}
	}
	return CongestionSnapshot{Available: true, Stale: stale, ByEnum: byEnum}
}

func TestCostCatalogAutoEnrollAndWeights(t *testing.T) {
	for _, tc := range []struct {
		alias, wantCode, wantFam, wantCP string
		wantRank                         int
		wantWeight                       float64
	}{
		{"pro-orchestrator", "M415", "google", "pro-next", 4, 1.0}, {"fable-5.1-low", "M385", "anthropic", "fable-5.1", 2, 2.5},
		{"fable-5.1-medium", "M386", "anthropic", "fable-5.1", 3, 2.5}, {"fable-5.1-high", "M383", "anthropic", "fable-5.1", 3, 2.5},
		{"fable-5.1-max", "M387", "anthropic", "fable-5.1", 4, 2.5}, {"fable-high", "M502", "anthropic", "fable-5.2", 3, 2.0},
		{"opus-high", "M370", "anthropic", "opus-5.5", 4, 1.0}, {"flash-lite", "M198", "google", "flash-lite", 1, 1.0},
		{"flash-next", "M381", "google", "hydrogen", 2, 1.0}, {"hydrogen-high", "M483", "google", "hydrogen", 3, 1.0},
		{"neon-xhigh", "M684", "google", "neon", 4, 1.0},
	} {
		enum, label, fam, rank, ok := CanonicalModelSpec(tc.alias)
		if !ok || enum != mp(tc.wantCode) || fam != tc.wantFam || rank != tc.wantRank || InferModelCostRank(label, enum, tc.alias) != tc.wantRank || InferModelCheckpoint(label, enum, tc.alias) != tc.wantCP || ModelWTUWeight(label, enum, tc.alias) != tc.wantWeight {
			t.Fatalf("spec mismatch for %q: (%q,%q,%d,%v)", tc.alias, enum, fam, rank, ok)
		}
	}
	for _, tc := range []struct {
		lbl, enum, fam string
		rank           int
	}{
		{"Gemini Electron (High)", mp("M991"), "google", 1}, {"GPT-5 (Low)", mp("M992"), "openai", 2},
		{"o3-codex (Max)", mp("M993"), "openai", 4}, {"Mystery Alpha", mp("M994"), "other", 3},
	} {
		if got := AutoEnrollModel(lsclient.ModelInfo{Label: tc.lbl, ModelEnum: tc.enum}); got.family != tc.fam || got.rank != tc.rank {
			t.Fatalf("AutoEnrollModel(%q) = %+v, want (%q,%d)", tc.lbl, got, tc.fam, tc.rank)
		}
	}
	if cp := InferModelCheckpoint("Mystery Alpha", mp("M994"), ""); cp != "other" {
		t.Fatalf("InferModelCheckpoint(Mystery) = %q", cp)
	}
	for _, tc := range []struct {
		env  string
		want float64
	}{{"", DefaultVerifierReservePct}, {"bogus", DefaultVerifierReservePct}, {"-10", 0}, {"120", 100}, {"35", 35}} {
		t.Setenv(EnvVerifierReservePct, tc.env)
		if got := VerifierReservePct(); got != tc.want {
			t.Fatalf("VerifierReservePct(%q) = %v, want %v", tc.env, got, tc.want)
		}
	}
}

func TestBucketResolverThreeTierAndUntouched100Isolation(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 20, 0, 0, 0, time.UTC)
	models := []lsclient.ModelInfo{
		{Label: "Gemini 4 Neon (High)", ModelEnum: mp("M685"), BucketID: "gemini-google-teamfood-wtu-v2", QuotaKnown: true, QuotaPct: 42.0},
		{Label: "Gemini Future A", ModelEnum: "MODEL_FUTURE_A", QuotaKnown: true, QuotaPct: 73.124, ResetTime: t0.Add(time.Second).Format(time.RFC3339)},
		{Label: "Gemini Future B", ModelEnum: "MODEL_FUTURE_B", QuotaKnown: true, QuotaPct: 73.121, ResetTime: t0.Format(time.RFC3339)},
		{Label: "Gemini Future C", ModelEnum: "MODEL_FUTURE_C", QuotaKnown: true, QuotaPct: 73.121, ResetTime: t0.Add(5 * time.Second).Format(time.RFC3339)},
		{Label: "Gemini 4 Hydrogen (Medium)", ModelEnum: mp("M484"), QuotaKnown: true, QuotaPct: 100.0, ResetTime: t0.Format(time.RFC3339)},
		{Label: "Gemini Flash Next", ModelEnum: mp("M381"), QuotaKnown: true, QuotaPct: 100.0, ResetTime: t0.Format(time.RFC3339)},
		{Label: "Gemini Electron (High)", ModelEnum: "MODEL_ELECTRON_1", QuotaKnown: true, QuotaPct: 100.0, ResetTime: t0.Format(time.RFC3339)},
		{Label: "GPT-5 (High)", ModelEnum: "MODEL_GPT5_1", QuotaKnown: true, QuotaPct: 100.0, ResetTime: t0.Format(time.RFC3339)},
		{Label: "Custom Model Z", ModelEnum: "MODEL_CUSTOM_Z", QuotaKnown: false},
	}
	got := ResolveVirtualBuckets(models)
	if m685 := got[mp("M685")]; m685.BucketID != "gemini-google-teamfood-wtu-v2" || m685.Unit != "WTU" || m685.Capacity != 50000000 || m685.IsStaticHint {
		t.Fatalf("Tier 1 M685 mismatch: %+v", m685)
	}
	fa, fb, fc := got["MODEL_FUTURE_A"], got["MODEL_FUTURE_B"], got["MODEL_FUTURE_C"]
	if fa.BucketID == "" || fa.BucketID != fb.BucketID || fa.IsStaticHint || fc.BucketID == fa.BucketID {
		t.Fatalf("Tier 2 clustering mismatch: A=%+v B=%+v C=%+v", fa, fb, fc)
	}
	rev := slices.Clone(models)
	slices.Reverse(rev)
	if gotRev := ResolveVirtualBuckets(rev); gotRev["MODEL_FUTURE_A"].BucketID != fa.BucketID || gotRev["MODEL_FUTURE_B"].BucketID != fb.BucketID {
		t.Fatalf("Tier 2 clustering not order-independent")
	}
	for enum, want := range map[string]struct {
		bid  string
		hint bool
	}{
		mp("M484"): {"gemini-2.5-flash", true}, mp("M381"): {"gemini-flash-next", true},
		"MODEL_ELECTRON_1": {"unmapped:google:MODEL_ELECTRON_1", false}, "MODEL_GPT5_1": {"unmapped:openai:MODEL_GPT5_1", false}, "MODEL_CUSTOM_Z": {"unmapped:other:MODEL_CUSTOM_Z", false},
	} {
		if g := got[enum]; g.BucketID != want.bid || g.IsStaticHint != want.hint {
			t.Fatalf("%s = %+v, want bid=%q hint=%v", enum, g, want.bid, want.hint)
		}
	}
}

func TestBucketQuotaControllerReserveAIMDAndExpiry(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	bc := newBucketCtrlAt(now, nil)
	bc.SetClockForTests(func() time.Time { return now })
	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, "gemini-google-teamfood-wtu-v2", 0.0, now.Add(30*time.Second))
	setBucketQuota(models, "3p-wtu-daily", 25.0, now.Add(20*time.Second))
	bc.UpdateFromModels(models)

	if !bc.IsBucketFrozen("gemini-google-teamfood-wtu-v2") || bc.IsBucketFrozen("gemini-2.5-flash") || bc.IsFamilyExhausted("google") || bc.BucketForModel("neon-xhigh", "") != "gemini-google-teamfood-wtu-v2" {
		t.Fatal("unexpected bucket/family freeze or BucketForModel state")
	}
	if !bc.IsVerifierReserveActive("3p-wtu-daily") || bc.TryAcquireForRole("3p-wtu-daily", RoleWorker) || !bc.TryAcquireForRole("3p-wtu-daily", RoleVerifier) {
		t.Fatal("single-bucket verifier reserve gate mismatch")
	}
	bc.ReleaseBucket("3p-wtu-daily", false)
	if !bc.IsFamilyFrozenForRole("anthropic", RoleWorker) || bc.IsFamilyFrozenForRole("anthropic", RoleVerifier) || bc.IsFamilyExhausted("anthropic") {
		t.Fatal("unexpected anthropic role freeze state")
	}
	st, ok := bc.Status("3p-wtu-daily")
	if !ok || !st.VerifierReserveActive || st.VerifierReservePct != 40.0 || st.Unit != "WTU" {
		t.Fatalf("3p-wtu-daily status: ok=%v %+v", ok, st)
	}
	raw, _ := json.Marshal(st)
	for _, key := range []string{`"bucket_id"`, `"family"`, `"unit"`, `"capacity"`, `"quota_pct"`, `"quota_known"`, `"in_flight"`, `"window"`, `"frozen"`, `"disabled_all"`, `"verifier_reserve_pct"`, `"verifier_reserve_active"`} {
		if !strings.Contains(string(raw), key) {
			t.Fatalf("BucketStatus JSON missing %s", key)
		}
	}
	twoAnth := append(slices.Clone(models), lsclient.ModelInfo{Label: "Claude Dropdown Extra", ModelEnum: "MODEL_CLAUDE_DROPDOWN", BucketID: "claude-dropdown", QuotaKnown: true, QuotaPct: 90})
	bc.UpdateFromModels(twoAnth)
	if bc.IsVerifierReserveActive("3p-wtu-daily") || !bc.TryAcquireForRole("3p-wtu-daily", RoleWorker) {
		t.Fatal("2nd anthropic bucket should disable verifier reserve")
	}
	bc.ReleaseBucket("3p-wtu-daily", false)

	setBucketQuota(models, "3p-wtu-daily", 1.5, now.Add(20*time.Second))
	bc.UpdateFromModels(models)
	if !bc.IsBucketFrozen("3p-wtu-daily") || !bc.IsBucketDegradedQuota("3p-wtu-daily") || bc.TryAcquireForRole("3p-wtu-daily", RoleVerifier) || !bc.IsFamilyExhausted("anthropic") || bc.ResetAt("3p-wtu-daily").IsZero() {
		t.Fatal("unexpected hard freeze state at 1.5%")
	}
	now = now.Add(25 * time.Second)
	if bc.IsBucketFrozen("3p-wtu-daily") || bc.IsVerifierReserveActive("3p-wtu-daily") || !bc.TryAcquireForRole("3p-wtu-daily", RoleWorker) {
		t.Fatal("expected reset expiry to clear freeze and reserve")
	}
	bc.ReleaseBucket("3p-wtu-daily", false)
	if bc.RecordBucket429("gemini-2.5-flash") != 1 || bc.RecordBucket429("gemini-2.5-flash") != 2 || bc.Recent429Count("gemini-2.5-flash") != 2 {
		t.Fatal("rolling 429 count mismatch")
	}
	now = now.Add(61 * time.Second)
	if bc.Recent429Count("gemini-2.5-flash") != 0 {
		t.Fatal("expected 429 window expiry after 61s")
	}
	bc.MarkDeferredBucket("gemini-2.5-flash")
	if !bc.HasWaiters() {
		t.Fatal("expected HasWaiters=true")
	}
	bc.ClearDeferredBucket("gemini-2.5-flash")
	if bc.HasWaiters() || len(bc.ModelsSnapshot()) != len(models) || len(bc.AllStatuses()) == 0 {
		t.Fatal("unexpected waiters/snapshot state")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 20 {
				if bc.TryAcquireForRole("gemini-2.5-flash", RoleWorker) {
					bc.ReleaseBucket("gemini-2.5-flash", j%5 == 0)
				}
				_ = bc.AllStatuses()
				_ = bc.ModelsSnapshot()
			}
		}()
	}
	wg.Wait()
}

func TestCascadeExplicitPinBypassAnd3PWarning(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	models := makeCatalogWith(now, map[string]float64{"gemini-2.5-flash-lite": 0, BucketGeminiFlashNext: 0, "3p-wtu-daily": 20})
	for _, tc := range []struct {
		req, code string
		warn      bool
	}{
		{"gemini-3.5-flash-lite", "M198", false}, {"flash-3.5-lite", "M198", false}, {mp("M198"), "M198", false},
		{"opus-high", "M370", true}, {"flash-next", "M381", false}, {"gemini-flash-next", "M381", false}, {mp("M381"), "M381", false},
	} {
		dec := mustCascade(t, tc.req, models, CascadeRequest{Requested: tc.req, Role: RoleWorker, Now: now}, mp(tc.code), "pinned")
		if dec.Cascaded || (tc.warn && dec.Warning == "") {
			t.Fatalf("%s: cascaded=%v warn=%q", tc.req, dec.Cascaded, dec.Warning)
		}
	}
	if IsLiteCascadeQuery("flash-next") || IsLiteCascadeQuery(mp("M381")) {
		t.Fatal("explicit flash-next/M381 must have IsLiteCascadeQuery=false")
	}
	if decLite := mustCascade(t, "logical-flash-lite", makeCatalogWith(now, map[string]float64{"gemini-2.5-flash-lite": 0}), CascadeRequest{Requested: "flash-lite", Role: RoleWorker, Now: now}, mp("M381"), "op_a"); !decLite.Cascaded {
		t.Fatal("expected Cascaded=true for logical flash-lite")
	}
}

func TestCascadeOpAAnd3PWorkerOverflowOnly(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, role, tier, wantCode, wantOp string
		quotas                             map[string]float64
		noAnth                             bool
	}{
		{"m381_frozen_to_m484", RoleWorker, CostTierStandard, "M484", "op_a", map[string]float64{BucketGeminiFlashNext: 1}, false},
		{"m381_m484_frozen_to_m687", RoleWorker, CostTierStandard, "M687", "op_a", map[string]float64{BucketGeminiFlashNext: 1, BucketGeminiFlash: 1}, false},
		{"all_google_frozen_3p_35_blocked", RoleWorker, CostTierStandard, "", "", map[string]float64{BucketGeminiFlashNext: 1, BucketGeminiFlash: 1, "gemini-google-teamfood-wtu-v2": 1, "3p-wtu-daily": 35}, true},
		{"all_google_frozen_3p_60_overflow", RoleWorker, CostTierStandard, "M369", "op_a", map[string]float64{BucketGeminiFlashNext: 1, BucketGeminiFlash: 1, "gemini-google-teamfood-wtu-v2": 1, "3p-wtu-daily": 60}, false},
		{"orchestrator_default_m415", "orchestrator", "", "M415", "primary", nil, false},
	} {
		wantE := ""
		if tc.wantCode != "" {
			wantE = mp(tc.wantCode)
		}
		dec := mustCascade(t, tc.name, makeCatalogWith(now, tc.quotas), CascadeRequest{Requested: "auto", IsAuto: true, Role: tc.role, CostTier: tc.tier, Now: now}, wantE, tc.wantOp)
		if tc.noAnth && dec.Family == "anthropic" {
			t.Fatalf("%s: worker illegally entered anthropic: %+v", tc.name, dec)
		}
	}
	shared := makeFullCascadeTestCatalog(now)
	for i := range shared {
		if shared[i].ModelEnum == mp("M484") {
			shared[i].BucketID = BucketGeminiFlashNext
		}
	}
	setBucketQuota(shared, BucketGeminiFlashNext, 1.0, now.Add(10*time.Hour))
	mustCascade(t, "1_rung_per_bucket", shared, cascAuto(CostTierStandard, 0, now), mp("M687"), "op_a")

	healthy := makeFullCascadeTestCatalog(now)
	bc := newBucketCtrlAt(now, healthy)
	bc.RecordBucket429(BucketGeminiFlashNext)
	bc.RecordBucket429(BucketGeminiFlashNext)
	mustCascade(t, "2x429_op_a", healthy, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Buckets: bc, Now: now}, mp("M484"), "op_a")
}

func TestCascade3PExhaustedGoogleFallbackAndStrictCrossFamily(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	exhModels := makeCatalogWith(now, map[string]float64{"3p-wtu-daily": 1.0})

	decW := mustCascade(t, "worker_r3_fallback", exhModels, cascSpill("opus-medium", RoleWorker, now), "", "3p_google_fallback")
	if !decW.FallbackFrom3P || !decW.Cascaded || decW.Family != "google" || InferModelCostRank(decW.Resolved.Label, decW.Resolved.Enum, decW.Alias) != 3 {
		t.Fatalf("worker_r3_fallback unexpected: %+v", decW)
	}
	mustCascade(t, "worker_r2_fallback", exhModels, cascSpill("opus-low", RoleWorker, now), mp("M381"), "3p_google_fallback")
	if decV1 := mustCascade(t, "ver_avoid_hydro", exhModels, CascadeRequest{Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, AvoidCheckpoints: []string{"hydrogen"}, Now: now}, "", "3p_google_fallback"); !decV1.FallbackFrom3P || decV1.Family != "google" || decV1.Checkpoint == "hydrogen" {
		t.Fatalf("ver_avoid_hydro unexpected: %+v", decV1)
	}
	cong := mkCong(false, poolRow{"M260", "cobalt-c", "degraded", 0.59, false, nil}, poolRow{"M415", "cobalt-c", "degraded", 0.693, false, nil}, poolRow{"M684", "cobalt-c", "degraded", 1.0, false, nil}, poolRow{"M674", "hydrogen-l", "fast", 0, false, nil})
	if decV2 := mustCascade(t, "ver_avoid_neon_degraded", exhModels, CascadeRequest{Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, AvoidCheckpoints: []string{"neon"}, Congestion: cong, Now: now}, mp("M674"), "3p_google_fallback"); !decV2.FallbackFrom3P {
		t.Fatal("expected FallbackFrom3P=true")
	}
	if _, err := ResolveModelWithCascadeFromModels(exhModels, CascadeRequest{Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, RequireStrictCrossFamily: true, Now: now}); !errors.Is(err, ErrStrictCrossFamilyExhausted) {
		t.Fatalf("expected ErrStrictCrossFamilyExhausted, got %v", err)
	}
	if decRest := mustCascade(t, "ver_auto_restore", makeCatalogWith(now, map[string]float64{"3p-wtu-daily": 25.0}), cascSpill("opus-high", RoleVerifier, now), mp("M370"), "primary"); decRest.FallbackFrom3P || decRest.Cascaded {
		t.Fatalf("expected clean restore: %+v", decRest)
	}
}

func TestCascadeOpBWTUSoftThrottleAndNoUpweight(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	if d := mustCascade(t, "neon_soft_offload", makeCatalogWith(now, map[string]float64{"gemini-google-teamfood-wtu-v2": 10}), cascSpill("neon-xhigh", RoleWorker, now), "", "wtu_soft_offload"); !d.Cascaded || (d.Resolved.Enum != mp("M381") && d.Resolved.Enum != mp("M674")) {
		t.Fatalf("neon_soft_offload unexpected: %+v", d)
	}
	mustCascade(t, "neon_soft_offload_pro_next", makeCatalogWith(now, map[string]float64{"gemini-google-teamfood-wtu-v2": 10, BucketGeminiFlash: 1, BucketGeminiFlashNext: 1}), cascSpill("neon-xhigh", RoleWorker, now), mp("M260"), "wtu_soft_offload")
	mustCascade(t, "neon_op_b", makeCatalogWith(now, map[string]float64{"gemini-google-teamfood-wtu-v2": 10, BucketGeminiFlash: 1, BucketGeminiFlashNext: 1, BucketGeminiProNext: 1}), cascSpill("neon-xhigh", RoleWorker, now), mp("M685"), "op_b")
	if d := mustCascade(t, "call_no_op_b", makeCatalogWith(now, map[string]float64{BucketGeminiFlash: 10, BucketGeminiFlashNext: 10, "gemini-google-teamfood-wtu-v2": 10}), cascSpill("hydrogen-high", RoleWorker, now), "", ""); d.Operator == "op_b" {
		t.Fatalf("call bucket triggered op_b: %+v", d)
	}
	tpModels := makeCatalogWith(now, map[string]float64{"3p-wtu-daily": 10})
	if d := mustCascade(t, "fable_downweights_opus", tpModels, cascSpill("fable-high", RoleVerifier, now), "", "op_b"); d.Checkpoint != "opus-5.5" {
		t.Fatalf("expected opus-5.5, got %+v", d)
	}
	mustCascade(t, "opus_high_downshifts", tpModels, cascSpill("opus-high", RoleVerifier, now), mp("M367"), "op_b")
	if d := mustCascade(t, "opus_low_no_upweight", tpModels, cascSpill("opus-low", RoleVerifier, now), "", ""); d.Checkpoint != "opus-5.5" || ModelWTUWeight(d.Resolved.Label, d.Resolved.Enum, "") > 1.0 {
		t.Fatalf("Op B must never up-weight Opus->Fable: %+v", d)
	}
}

func TestCascadeOpDDisabledAndFullOpusOutage(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	single := makeCatalogWith(now, nil, mp("M260"), mp("M370"))
	mustCascade(t, "opd_m260_m415", single, cascSpill("pro-next", RoleWorker, now), mp("M415"), "op_d")
	mustCascade(t, "opd_m370_m367", single, cascSpill("opus-high", RoleVerifier, now), mp("M367"), "op_d")

	outage := makeCatalogWith(now, map[string]float64{"3p-wtu-daily": 25}, mp("M369"), mp("M367"), mp("M370"), mp("M371"))
	if d := mustCascade(t, "opus_outage_fable52", outage, cascSpill("opus-high", RoleVerifier, now), "", "op_d"); d.Checkpoint != "fable-5.2" {
		t.Fatalf("expected fable-5.2, got %+v", d)
	}
	if d := mustCascade(t, "opus_outage_worker_google", outage, cascSpill("opus-high", RoleWorker, now), "", ""); !d.FallbackFrom3P || d.Family != "google" {
		t.Fatalf("expected worker Google fallback: %+v", d)
	}
	disableEnums(outage, mp("M500"), mp("M501"), mp("M502"), mp("M503"), mp("M504"))
	if d := mustCascade(t, "opus_outage_fable51", outage, cascSpill("opus-high", RoleVerifier, now), "", "op_d"); d.Checkpoint != "fable-5.1" {
		t.Fatalf("expected fable-5.1, got %+v", d)
	}
	disableEnums(outage, mp("M385"), mp("M386"), mp("M383"), mp("M387"))
	if d := mustCascade(t, "all_3p_disabled_google", outage, CascadeRequest{Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, AvoidCheckpoints: []string{"hydrogen"}, Now: now}, "", "3p_google_fallback"); !d.FallbackFrom3P || d.Checkpoint == "hydrogen" {
		t.Fatalf("expected non-hydrogen Google fallback: %+v", d)
	}
}

func TestCascadeOpCCongestionAndOverlapRejection(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	w := func(k string, v float64) map[string]float64 { return map[string]float64{k: v} }
	congHydro := mkCong(false, poolRow{"M483", "hydrogen-l", "degraded", 1, false, w("hydrogen-l", 1)}, poolRow{"M381", "hydrogen-l", "fast", 0, false, w("hydrogen-l", 1)}, poolRow{"M260", "hydrogen-l", "fast", 0, false, w("hydrogen-l", 1)}, poolRow{"M686", "cobalt-c", "fast", 0, false, w("cobalt-c", 1)})
	if ov := congHydro.PoolOverlap(mp("M483"), "", mp("M381"), ""); ov != 1.0 {
		t.Fatalf("M483/M381 overlap = %v, want 1.0", ov)
	}
	congCobalt := mkCong(false,
		poolRow{"M684", "cobalt-c", "degraded", 1, false, w("cobalt-c", 1)},
		poolRow{"M415", "cobalt-c", "degraded", 0.693, false, map[string]float64{"cobalt-c": 0.693, "hydrogen-l": 0.307}},
		poolRow{"M260", "cobalt-c", "degraded", 0.59, false, map[string]float64{"cobalt-c": 0.59, "gallium-f": 0.41}},
		poolRow{"M381", "hydrogen-l", "fast", 0, false, w("hydrogen-l", 1)},
		poolRow{"M674", "hydrogen-l", "fast", 0, false, w("hydrogen-l", 1)},
	)
	staleCong := congCobalt
	staleCong.Stale = true
	congOpus := mkCong(false, poolRow{"M370", "3p:opus-5.5", "degraded", 1, true, w("3p:opus-5.5", 1)}, poolRow{"M502", "3p:fable-5.2", "fast", 0, true, w("3p:fable-5.2", 1)})

	for _, tc := range []struct {
		name, code, wantOp, notOp string
		quotas                    map[string]float64
		req                       CascadeRequest
	}{
		{"reject_hydro_overlap", "M686", "op_c", "", nil, CascadeRequest{Requested: "hydrogen-high", Role: RoleWorker, AllowSpillover: true, Congestion: congHydro, Now: now}},
		{"skip_m415_m260_pick_m381_next", "M381", "op_c", "", nil, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, WorkerWidth: 3, Congestion: congCobalt, Now: now}},
		{"stale_fails_open", "", "", "op_c", nil, CascadeRequest{Requested: "neon-xhigh", Role: RoleWorker, AllowSpillover: true, Congestion: staleCong, Now: now}},
		{"opus_upweight_3p_60", "M502", "op_c", "", map[string]float64{"3p-wtu-daily": 60}, CascadeRequest{Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, Congestion: congOpus, Now: now}},
		{"opus_no_upweight_3p_30", "M370", "", "op_c", map[string]float64{"3p-wtu-daily": 30}, CascadeRequest{Requested: "opus-high", Role: RoleVerifier, AllowSpillover: true, Congestion: congOpus, Now: now}},
	} {
		wantE := ""
		if tc.code != "" {
			wantE = mp(tc.code)
		}
		if d := mustCascade(t, tc.name, makeCatalogWith(now, tc.quotas), tc.req, wantE, tc.wantOp); tc.notOp != "" && d.Operator == tc.notOp {
			t.Fatalf("%s: unexpected operator %q", tc.name, d.Operator)
		}
	}
}

func TestCascadeHeadroomTTRScoring(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, tier, code, op string
		quotas               map[string]float64
		disabled             []string
	}{
		{"healthy_primary_90_vs_100", CostTierStandard, "M381", "primary", map[string]float64{BucketGeminiFlashNext: 90, BucketGeminiFlash: 100}, nil},
		{"next_holds_at_80_vs_100", CostTierStandard, "M381", "primary", map[string]float64{BucketGeminiFlashNext: 80, BucketGeminiFlash: 100}, nil},
		{"next_paces_sec_at_35_vs_100", CostTierStandard, "M484", "score", map[string]float64{BucketGeminiFlashNext: 35, BucketGeminiFlash: 100}, nil},
		{"next_reclaims_at_12_vs_20", CostTierStandard, "M381", "primary", map[string]float64{BucketGeminiFlashNext: 12, BucketGeminiFlash: 20, BucketGeminiTeamfood: 20}, nil},
		{"next_paces_neon_at_12_vs_60", CostTierStandard, "M687", "score", map[string]float64{BucketGeminiFlashNext: 12, BucketGeminiFlash: 20, BucketGeminiTeamfood: 60}, nil},
		{"drain_18_promotes_m484", CostTierStandard, "M484", "score", map[string]float64{BucketGeminiFlashNext: 18, BucketGeminiFlash: 100}, nil},
		{"crit_6_offloads_m381", CostTierCritical, "M381", "orchestrator_offload", map[string]float64{"gemini-next-v2": 6, BucketGeminiFlash: 90, BucketGeminiFlashNext: 100}, nil},
		{"crit_6_skewed_offloads_m674", CostTierCritical, "M674", "orchestrator_offload", map[string]float64{"gemini-next-v2": 6, BucketGeminiFlash: 100, BucketGeminiFlashNext: 25}, nil},
		{"crit_6_ft_disabled_promotes_m684", CostTierCritical, "M684", "score", map[string]float64{"gemini-next-v2": 6, BucketGeminiFlash: 90, BucketGeminiFlashNext: 100}, []string{mp("M415"), mp("M674"), mp("M381")}},
	} {
		mustCascade(t, tc.name, makeCatalogWith(now, tc.quotas, tc.disabled...), cascAuto(tc.tier, 0, now), mp(tc.code), tc.op)
	}
}

func TestCascadeMidLeaseStickinessAndBypass(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, code, op string
		quotas         map[string]float64
		req            CascadeRequest
		fb             bool
	}{
		{"cooldown_lt_90s", mp("M381"), "sticky_keep", map[string]float64{BucketGeminiFlashNext: 18, BucketGeminiFlash: 100}, cascWarm("auto", "M381", 30*time.Second, 0, now), false},
		{"switch_cap_blocks", mp("M381"), "sticky_keep", map[string]float64{BucketGeminiFlashNext: 18, BucketGeminiFlash: 100}, cascWarm("auto", "M381", 5*time.Minute, MaxHorizontalSwitchesPerLease, now), false},
		{"hard_freeze_bypasses", mp("M484"), "op_a", map[string]float64{BucketGeminiFlashNext: 1.5, BucketGeminiFlash: 100}, cascWarm("auto", "M381", 5*time.Second, MaxHorizontalSwitchesPerLease, now), false},
		{"warm_3p_25_keeps", mp("M370"), "sticky_keep", map[string]float64{"3p-wtu-daily": 25}, cascWarm("opus-high", "M370", 0, 0, now), false},
		{"warm_3p_1_bypasses", "", "3p_google_fallback", map[string]float64{"3p-wtu-daily": 1}, cascWarm("opus-high", "M370", 5*time.Second, MaxHorizontalSwitchesPerLease, now), true},
	} {
		if d := mustCascade(t, tc.name, makeCatalogWith(now, tc.quotas), tc.req, tc.code, tc.op); tc.fb && !d.FallbackFrom3P {
			t.Fatalf("%s: expected FallbackFrom3P=true", tc.name)
		}
	}
	models429 := makeCatalogWith(now, map[string]float64{BucketGeminiFlashNext: 80, BucketGeminiFlash: 100})
	bc := newBucketCtrlAt(now, models429)
	bc.RecordBucket429(BucketGeminiFlashNext)
	bc.RecordBucket429(BucketGeminiFlashNext)
	r429 := cascWarm("auto", "M381", 5*time.Second, MaxHorizontalSwitchesPerLease, now)
	r429.Buckets = bc
	mustCascade(t, "2x429_bypasses_stickiness", models429, r429, mp("M484"), "op_a")
}

func TestEscalationSelectNextVerticalRungAndMaxRankCap(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, curCode, role, wantCode, wantFam string
		maxRank                                int
		strict, wantOK, wantFB, noHydro        bool
		avoid, disabled                        []string
		quotas                                 map[string]float64
	}{
		{"r1_to_r2_m381", "M198", RoleWorker, "M381", "google", 2, false, true, false, false, nil, nil, nil},
		{"max_rank_2_cap", "M381", RoleWorker, "", "", 2, false, false, false, false, nil, nil, nil},
		{"skip_disabled_m483", "M381", RoleWorker, "M685", "google", 3, false, true, false, false, nil, []string{mp("M483")}, nil},
		{"worker_no_3p_at_30", "M381", RoleWorker, "", "", 3, false, false, false, false, nil, nil, map[string]float64{BucketGeminiFlash: 1, "gemini-google-teamfood-wtu-v2": 1, "3p-wtu-daily": 30}},
		{"worker_3p_overflow_at_60", "M381", RoleWorker, "M367", "anthropic", 3, false, true, false, false, nil, nil, map[string]float64{BucketGeminiFlash: 1, "gemini-google-teamfood-wtu-v2": 1, "3p-wtu-daily": 60}},
		{"exhausted_ver_google_fallback", "M370", RoleVerifier, "", "google", 0, false, true, true, true, []string{"hydrogen"}, nil, map[string]float64{"3p-wtu-daily": 1}},
		{"strict_cross_family_refuses", "M370", RoleVerifier, "", "", 0, true, false, false, false, nil, nil, map[string]float64{"3p-wtu-daily": 1}},
	} {
		m := makeCatalogWith(now, tc.quotas, tc.disabled...)
		alias, enum, _, fam, _, fb, ok := SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: mp(tc.curCode), Role: tc.role, MaxRank: tc.maxRank, RequireStrictCrossFamily: tc.strict,
			AvoidCheckpoints: tc.avoid, Models: m, Buckets: newBucketCtrlAt(now, m),
		})
		if ok != tc.wantOK || (tc.wantCode != "" && enum != mp(tc.wantCode)) || (tc.wantFam != "" && fam != tc.wantFam) || fb != tc.wantFB || (tc.noHydro && InferModelCheckpoint("", enum, alias) == "hydrogen") {
			t.Fatalf("%s: got alias=%q enum=%q fam=%q fb=%v ok=%v", tc.name, alias, enum, fam, fb, ok)
		}
	}
}

func TestEnrichedModelInfoJSONAndMetadataForAPI(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	models := []lsclient.ModelInfo{
		{Label: "Claude Opus 5.5 (High)", ModelEnum: mp("M370"), QuotaKnown: true, QuotaPct: 25, ResetTime: now.Add(6 * time.Hour).Format(time.RFC3339)},
		{Label: "Gemini 4 Neon (XHigh)", ModelEnum: mp("M684"), BucketID: "gemini-google-teamfood-wtu-v2", QuotaKnown: true, QuotaPct: 1.5, ResetTime: now.Add(2 * time.Hour).Format(time.RFC3339)},
	}
	bc := newBucketCtrlAt(now, models)
	enriched := ModelMetadataForAPI(models, bc, mkCong(false, poolRow{"M684", "cobalt-c", "degraded", 1, false, nil}))
	if len(enriched) != 2 {
		t.Fatalf("len(enriched) = %d, want 2", len(enriched))
	}
	for idx, want := range []map[string]any{
		{"family": "anthropic", "checkpoint": "opus-5.5", "unit": "WTU", "verifier_reserve_active": true},
		{"bucket_id": "gemini-google-teamfood-wtu-v2", "frozen": true, "serving_pool": "cobalt-c", "congestion_bucket": "degraded", "degraded_arm_share": float64(1), "cost_rank": float64(4)},
	} {
		raw, _ := json.Marshal(enriched[idx])
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		if bid, _ := m["bucket_id"].(string); bid == "" {
			t.Fatalf("missing bucket_id in %s", raw)
		}
		for k, v := range want {
			if m[k] != v {
				t.Fatalf("idx=%d key %q = %#v, want %#v", idx, k, m[k], v)
			}
		}
	}
	ls := newFakeSwarmLS()
	ls.setModels(makeFullCascadeTestCatalog(now))
	if dec, err := ResolveModelWithCascade(context.Background(), ls, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, Buckets: bc, Now: now}); err != nil || dec.Resolved.Enum != mp("M381") {
		t.Fatalf("ResolveModelWithCascade = %+v err=%v", dec, err)
	}
}

func TestEscalationAnthropicVerifierNoDowngradeFromRank4Fable(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	models := makeCatalogWith(now, map[string]float64{"3p-wtu-daily": 60})
	bc := newBucketCtrlAt(now, models)
	for _, tc := range []struct {
		cur, want string
		wantOK    bool
	}{{"M503", "", false}, {"M504", "", false}, {"M387", "", false}, {"M500", mp("M367"), true}, {"M502", mp("M370"), true}} {
		_, enum, _, _, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{CurrentEnum: mp(tc.cur), Role: RoleVerifier, Models: models, Buckets: bc})
		if ok != tc.wantOK || enum != tc.want {
			t.Fatalf("%s: got enum=%q ok=%v, want enum=%q ok=%v", tc.cur, enum, ok, tc.want, tc.wantOK)
		}
	}
}

func TestCascadeExpiredResetClearsFreezeThrottleAndReserve(t *testing.T) {
	t.Setenv(EnvVerifierReservePct, "40")
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	past, future := now.Add(-5*time.Second), now.Add(5*time.Hour)
	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, "gemini-2.5-flash-lite", 0, past)
	setBucketQuota(models, BucketGeminiFlashNext, 1, past)
	setBucketQuota(models, "gemini-google-teamfood-wtu-v2", 10, past)
	mustCascade(t, "expired_lite", models, CascadeRequest{Requested: "flash-lite", Role: RoleWorker, Now: now}, mp("M198"), "primary")
	mustCascade(t, "expired_std", models, cascAuto(CostTierStandard, 0, now), mp("M381"), "primary")
	mustCascade(t, "expired_wtu", models, cascSpill("neon-xhigh", RoleWorker, now), mp("M684"), "primary")

	w := func(k string) map[string]float64 { return w1(k, 1) }
	cong := mkCong(false, poolRow{"M483", "hydrogen-l", "degraded", 1, false, w("hydrogen-l")}, poolRow{"M260", "cobalt-c", "fast", 0, false, w("cobalt-c")})
	mustCascade(t, "expired_opc", models, CascadeRequest{Requested: "hydrogen-high", Role: RoleWorker, AllowSpillover: true, Congestion: cong, Now: now}, mp("M260"), "op_c")
	for _, b := range []string{BucketGeminiFlash, BucketGeminiFlashNext, "gemini-google-teamfood-wtu-v2"} {
		setBucketQuota(models, b, 1, future)
	}
	setBucketQuota(models, "3p-wtu-daily", 1, past)
	mustCascade(t, "expired_3p_overflow", models, cascAuto(CostTierStandard, 0, now), mp("M369"), "op_a")
}

func TestFlashTrustPeerLoadSpreadAndCriticalOffload(t *testing.T) {
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	if DefaultFlashTrustPeerPenalty != 0.15 {
		t.Fatalf("DefaultFlashTrustPeerPenalty = %v, want 0.15", DefaultFlashTrustPeerPenalty)
	}
	for bid, want := range map[string]bool{
		BucketGeminiFlash: true, BucketGeminiFlashNext: true, "  GEMINI-2.5-FLASH  ": true,
		"": false, "gemini-2.5-flash-lite": false, "gemini-next-v2": false, "gemini-google-teamfood-wtu-v2": false, "3p-wtu-daily": false,
	} {
		if isFlashTrustBucket(bid) != want {
			t.Fatalf("isFlashTrustBucket(%q) = %v", bid, !want)
		}
	}

	ftSkew := makeCatalogWith(now, map[string]float64{BucketGeminiFlash: 80, BucketGeminiFlashNext: 100})
	mustCascade(t, "complex_wide_primary_m381", ftSkew, cascAuto(CostTierComplex, 8, now), mp("M381"), "primary")
	mustCascade(t, "gver_m483_spread", ftSkew, cascSpill("hydrogen-high", RoleVerifier, now), mp("M381"), "score")
	mustCascade(t, "gver_m674_spread", ftSkew, cascSpill("hydrogen-xhigh", RoleVerifier, now), mp("M381"), "score")

	m674Models := makeCatalogWith(now, map[string]float64{BucketGeminiFlashNext: 1, BucketGeminiProNext: 1}, mp("M483"), mp("M484"), mp("M724"))
	mustCascade(t, "gver_m381_frozen_m674", m674Models, cascSpill("flash-next", RoleVerifier, now), mp("M674"), "op_a")
	mustCascade(t, "wide_m381_frozen_m674", m674Models, cascAuto(CostTierComplex, 8, now), mp("M674"), "")

	congM415 := mkCong(false, poolRow{"M260", "cobalt-c", "degraded", 0.59, false, w1("cobalt-c", 0.59)}, poolRow{"M415", "cobalt-c", "degraded", 0.69, false, w1("cobalt-c", 0.69)}, poolRow{"M381", "hydrogen-l", "fast", 0, false, w1("hydrogen-l", 1)}, poolRow{"M674", "hydrogen-l", "fast", 0, false, w1("hydrogen-l", 1)}, poolRow{"M684", "cobalt-c", "degraded", 1, false, w1("cobalt-c", 1)})
	congM674 := mkCong(false, poolRow{"M260", "cobalt-c", "degraded", 0.59, false, w1("cobalt-c", 0.59)}, poolRow{"M674", "hydrogen-l", "degraded", 0.80, false, w1("hydrogen-l", 1)}, poolRow{"M381", "flash-n", "fast", 0, false, w1("flash-n", 1)})

	for _, tc := range []struct {
		name, code, op string
		quotas         map[string]float64
		req            CascadeRequest
	}{
		{"crit_60_stays_primary", "M260", "primary", map[string]float64{"gemini-next-v2": 60, BucketGeminiFlash: 100}, cascAuto(CostTierCritical, 0, now)},
		{"crit_30_stays_primary_no_50_cliff", "M260", "primary", map[string]float64{"gemini-next-v2": 30, BucketGeminiFlash: 40, BucketGeminiFlashNext: 40}, cascAuto(CostTierCritical, 0, now)},
		{"crit_10_auto_offload", "M381", "orchestrator_offload", map[string]float64{"gemini-next-v2": 10, BucketGeminiFlash: 85, BucketGeminiFlashNext: 100}, cascAuto(CostTierCritical, 0, now)},
		{"crit_10_spill_offload", "M381", "orchestrator_offload", map[string]float64{"gemini-next-v2": 10, BucketGeminiFlash: 85, BucketGeminiFlashNext: 100}, cascSpill("pro-next", RoleWorker, now)},
		{"crit_10_skewed_m674", "M674", "orchestrator_offload", map[string]float64{"gemini-next-v2": 10, BucketGeminiFlash: 100, BucketGeminiFlashNext: 25}, cascAuto(CostTierCritical, 0, now)},
		{"crit_8_pinned", "M260", "pinned", map[string]float64{"gemini-next-v2": 8}, CascadeRequest{Requested: "pro-next", Role: RoleWorker, Now: now}},
		{"crit_8_warm_cool", "M260", "sticky_keep", map[string]float64{"gemini-next-v2": 8}, cascWarm("auto:critical", "M260", 30*time.Second, 0, now)},
		{"crit_8_warm_ready", "M381", "orchestrator_offload", map[string]float64{"gemini-next-v2": 8}, cascWarm("auto:critical", "M260", 120*time.Second, 0, now)},
		{"crit_8_cong_m415", "M381", "orchestrator_offload", map[string]float64{"gemini-next-v2": 8}, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierCritical, Congestion: congM415, Now: now}},
		{"crit_8_cong_m674", "M381", "orchestrator_offload", map[string]float64{"gemini-next-v2": 8}, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierCritical, Congestion: congM674, Now: now}},
		{"crit_70_cong_opc_m381", "M381", "op_c", map[string]float64{"gemini-next-v2": 70}, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierCritical, Congestion: congM415, Now: now}},
		{"crit_1_5_freeze_m381", "M381", "op_a", map[string]float64{"gemini-next-v2": 1.5}, cascAuto(CostTierCritical, 0, now)},
	} {
		mustCascade(t, tc.name, makeCatalogWith(now, tc.quotas), tc.req, mp(tc.code), tc.op)
	}
}

func TestFlashTrustM674WorkerSpreadsToM381BeforeNeonWTU(t *testing.T) {
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name, code, op string
		quotas         map[string]float64
	}{
		{"m674_90_promotes_m381_when_next_full", "M381", "score", map[string]float64{BucketGeminiFlash: 90, BucketGeminiFlashNext: 100, BucketGeminiProNext: 70, "gemini-google-teamfood-wtu-v2": 100}},
		{"m674_90_holds_when_next_ahead", "M674", "primary", map[string]float64{BucketGeminiFlash: 90, BucketGeminiFlashNext: 50, BucketGeminiProNext: 50, "gemini-google-teamfood-wtu-v2": 90}},
		{"m674_80_spread_m381", "M381", "score", map[string]float64{BucketGeminiFlash: 80, BucketGeminiFlashNext: 100, "gemini-google-teamfood-wtu-v2": 100}},
		{"m674_1_op_a_m260_next_first", "M260", "op_a", map[string]float64{BucketGeminiFlash: 1, BucketGeminiProNext: 80, BucketGeminiFlashNext: 100, "gemini-google-teamfood-wtu-v2": 100}},
		{"m674_pro_frozen_op_a_m381", "M381", "op_a", map[string]float64{BucketGeminiFlash: 1, BucketGeminiProNext: 1, BucketGeminiFlashNext: 100, "gemini-google-teamfood-wtu-v2": 100}},
		{"all_call_frozen_m684", "M684", "op_a", map[string]float64{BucketGeminiFlash: 1, BucketGeminiProNext: 1, BucketGeminiFlashNext: 1, "gemini-google-teamfood-wtu-v2": 100}},
	} {
		mustCascade(t, tc.name, makeCatalogWith(now, tc.quotas), cascSpill("hydrogen-xhigh", RoleWorker, now), mp(tc.code), tc.op)
	}
}

func TestWTUSoftOffload_TeamfoodAndContextGate(t *testing.T) {
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		env  string
		want float64
	}{{"", DefaultTeamfoodSoftOffloadPct}, {"bad-float", DefaultTeamfoodSoftOffloadPct}, {"-5", 0}, {"125", 100}, {"45", 45}} {
		t.Setenv(EnvTeamfoodSoftOffloadPct, tc.env)
		if got := TeamfoodSoftOffloadPct(); got != tc.want {
			t.Fatalf("TeamfoodSoftOffloadPct(%q) = %v, want %v", tc.env, got, tc.want)
		}
	}
	for _, tc := range []struct {
		name, code, op string
		quotas         map[string]float64
		req            CascadeRequest
	}{
		{"above_46_promotes_next_when_next_healthy", "M381", "score", map[string]float64{"gemini-google-teamfood-wtu-v2": 46, BucketGeminiFlash: 85, BucketGeminiFlashNext: 90}, CascadeRequest{Requested: "neon-xhigh", Role: RoleWorker, AllowSpillover: true, EstCtxTokens: 40000, Now: now}},
		{"above_46_40k_primary_when_next_ahead", "M684", "primary", map[string]float64{"gemini-google-teamfood-wtu-v2": 80, BucketGeminiProNext: 25, BucketGeminiFlashNext: 25, BucketGeminiFlash: 40}, CascadeRequest{Requested: "neon-xhigh", Role: RoleWorker, AllowSpillover: true, EstCtxTokens: 40000, Now: now}},
		{"quota_45_offload_m381", "M381", "wtu_soft_offload", map[string]float64{"gemini-google-teamfood-wtu-v2": 45, BucketGeminiFlash: 85, BucketGeminiFlashNext: 90}, cascSpill("neon-xhigh", RoleWorker, now)},
		{"quota_45_skewed_m674", "M674", "wtu_soft_offload", map[string]float64{"gemini-google-teamfood-wtu-v2": 45, BucketGeminiProNext: 20, BucketGeminiFlash: 95, BucketGeminiFlashNext: 40}, cascSpill("neon-xhigh", RoleWorker, now)},
		{"ctx_80k_offload_m381", "M381", "wtu_soft_offload", map[string]float64{"gemini-google-teamfood-wtu-v2": 95, BucketGeminiFlash: 90, BucketGeminiFlashNext: 95}, CascadeRequest{Requested: "neon-xhigh", Role: RoleWorker, AllowSpillover: true, EstCtxTokens: DefaultWTUOffloadCtxTokens, Now: now}},
		{"warm_cooldown_holds", "M684", "sticky_keep", map[string]float64{"gemini-google-teamfood-wtu-v2": 30, BucketGeminiFlash: 90, BucketGeminiFlashNext: 95}, cascWarm("neon-xhigh", "M684", 30*time.Second, 0, now)},
		{"warm_post_cooldown_offloads", "M381", "wtu_soft_offload", map[string]float64{"gemini-google-teamfood-wtu-v2": 30, BucketGeminiFlash: 90, BucketGeminiFlashNext: 95}, cascWarm("neon-xhigh", "M684", 120*time.Second, 0, now)},
		{"hard_freeze_bypasses_next_first", "M260", "op_a", map[string]float64{"gemini-google-teamfood-wtu-v2": 1.5, BucketGeminiProNext: 70, BucketGeminiFlash: 90, BucketGeminiFlashNext: 95}, cascWarm("neon-xhigh", "M684", 10*time.Second, 0, now)},
	} {
		mustCascade(t, tc.name, makeCatalogWith(now, tc.quotas), tc.req, mp(tc.code), tc.op)
	}
}

func TestAnnealing_SelectNextAnnealRungAndHardWarmFloor(t *testing.T) {
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	if DefaultWTUOffloadCtxTokens != 80000 || AggressiveWTUOffloadCtxTokens != 48000 || DefaultAnnealStepThreshold != 12 {
		t.Fatal("unexpected annealing threshold constants")
	}
	for in, want := range map[string]string{"": "", "off": AnnealingModeOff, "DISABLED": AnnealingModeOff, "Balanced": AnnealingModeBalanced, "aggressive": AnnealingModeAggressive, "unknown": ""} {
		if got := NormalizeAnnealingMode(in); got != want {
			t.Fatalf("NormalizeAnnealingMode(%q) = %q, want %q", in, got, want)
		}
	}
	models := makeCatalogWith(now, map[string]float64{BucketGeminiFlash: 85, BucketGeminiFlashNext: 90})
	bc := newBucketCtrlAt(now, models)
	skewed := makeCatalogWith(now, map[string]float64{BucketGeminiFlash: 100, BucketGeminiFlashNext: 25})
	bcSkew := newBucketCtrlAt(now, skewed)
	withElectron := append(slices.Clone(models), lsclient.ModelInfo{Label: "Gemini Electron (High)", ModelEnum: "MODEL_ELECTRON_NEXT", QuotaKnown: true, QuotaPct: 90})
	ann := func(cur, role, qc string, warm, lite bool, step, maxStep int, cat []lsclient.ModelInfo, ctrl *BucketQuotaController) AnnealingRequest {
		return AnnealingRequest{CurrentEnum: mp(cur), InitialModel: "pro-next", Role: role, QuotaClass: qc, WarmLease: warm, AllowLiteFloor: lite, AnnealStep: step, MaxAnnealSteps: maxStep, Models: cat, Buckets: ctrl}
	}
	for _, tc := range []struct {
		name, wantEnum, wantAl string
		req                    AnnealingRequest
		wantOK                 bool
	}{
		{"ver_m370", "", "", ann("M370", RoleVerifier, "", false, false, 0, 0, models, bc), false},
		{"ver_qc", "", "", ann("M367", RoleWorker, QuotaClassVerifier, false, false, 0, 0, models, bc), false},
		{"ver_google", "", "", ann("M483", RoleVerifier, "", false, false, 0, 0, models, bc), false},
		{"zero_token", "", "", ann("M381", RoleHealer, QuotaClassZeroToken, false, false, 0, 0, models, bc), false},
		{"max_steps", "", "", ann("M684", RoleWorker, "", false, false, 2, 2, models, bc), false},
		{"r4_m260", mp("M381"), "flash-next", ann("M260", RoleWorker, "", true, false, 0, 0, models, bc), true},
		{"r4_m415", mp("M381"), "flash-next", ann("M415", RoleWorker, "", true, false, 0, 0, models, bc), true},
		{"r4_m684", mp("M381"), "flash-next", ann("M684", RoleWorker, "", true, false, 0, 0, models, bc), true},
		{"r4_skewed", mp("M674"), "hydrogen-xhigh", ann("M684", RoleWorker, "", true, false, 0, 0, skewed, bcSkew), true},
		{"r3_m685", mp("M381"), "flash-next", ann("M685", RoleWorker, "", true, false, 1, 0, models, bc), true},
		{"r3_m686", mp("M381"), "flash-next", ann("M686", RoleWorker, "", true, false, 1, 0, models, bc), true},
		{"r3_m483", mp("M381"), "flash-next", ann("M483", RoleWorker, "", true, false, 1, 0, models, bc), true},
		{"m674_r2", mp("M381"), "flash-next", ann("M674", RoleWorker, "", true, false, 1, 0, models, bc), true},
		{"m674_skewed", mp("M484"), "hydrogen-medium", ann("M674", RoleWorker, "", true, false, 1, 0, skewed, bcSkew), true},
		{"warm_m381_no_lite", "", "", ann("M381", RoleWorker, "", true, false, 0, 0, models, bc), false},
		{"warm_m381_no_m198", "", "", ann("M381", RoleWorker, "", true, true, 0, 0, models, bc), false},
		{"warm_m484_no_lite", "", "", ann("M484", RoleWorker, "", true, false, 0, 0, models, bc), false},
		{"warm_m484_no_m198", "", "", ann("M484", RoleWorker, "", true, true, 0, 0, models, bc), false},
		{"cold_m198", mp("M198"), "", ann("M381", RoleWorker, "", false, true, 0, 0, models, bc), true},
		{"warm_electron", "MODEL_ELECTRON_NEXT", "", ann("M381", RoleWorker, "", true, true, 0, 0, withElectron, bc), true},
	} {
		al, en, _, _, _, ok := SelectNextAnnealRung(tc.req)
		if ok != tc.wantOK || (tc.wantEnum != "" && en != tc.wantEnum) || (tc.wantAl != "" && al != tc.wantAl) {
			t.Fatalf("%s: got al=%q en=%q ok=%v, want al=%q en=%q ok=%v", tc.name, al, en, ok, tc.wantAl, tc.wantEnum, tc.wantOK)
		}
	}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for range 25 {
				if _, _, _, _, _, ok := SelectNextAnnealRung(AnnealingRequest{CurrentEnum: mp("M684"), Role: RoleWorker, WarmLease: true, Models: models, Buckets: bc}); !ok {
					t.Errorf("goroutine %d anneal failed", id)
				}
				if _, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 8, Buckets: bc, Now: now}); err != nil {
					t.Errorf("goroutine %d cascade failed: %v", id, err)
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestAsymmetricResetWindow_FlashNextNotStarved(t *testing.T) {
	now := time.Date(2026, 12, 10, 2, 0, 0, 0, time.UTC)
	if DefaultUrgencyHorizonHours != 20.0 {
		t.Fatalf("DefaultUrgencyHorizonHours = %v, want 20.0", DefaultUrgencyHorizonHours)
	}
	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, BucketGeminiFlashNext, 97, now.Add(17*time.Hour+48*time.Minute))
	setBucketQuota(models, BucketGeminiFlash, 76, now.Add(9*time.Hour))
	setBucketQuota(models, "gemini-google-teamfood-wtu-v2", 30, now.Add(5*time.Hour))
	setBucketQuota(models, "gemini-next-v2", 8, now.Add(5*time.Hour))
	for _, tc := range []struct {
		name, op string
		req      CascadeRequest
	}{
		{"std_primary", "primary", cascAuto(CostTierStandard, 0, now)},
		{"wide_score", "score", CascadeRequest{Requested: "hydrogen-high", Role: RoleWorker, WorkerWidth: 8, AllowSpillover: true, Now: now}},
		{"m674_score", "score", cascSpill("hydrogen-xhigh", RoleWorker, now)},
		{"gver_score", "score", cascSpill("hydrogen-high", RoleVerifier, now)},
		{"wtu_offload", "wtu_soft_offload", cascSpill("neon-xhigh", RoleWorker, now)},
		{"orch_offload", "orchestrator_offload", cascAuto(CostTierCritical, 0, now)},
	} {
		mustCascade(t, tc.name, models, tc.req, mp("M381"), tc.op)
	}
	if al, en, _, _, _, ok := SelectNextAnnealRung(AnnealingRequest{CurrentEnum: mp("M684"), Role: RoleWorker, WarmLease: true, Models: models, Buckets: newBucketCtrlAt(now, models)}); !ok || en != mp("M381") || al != "flash-next" {
		t.Fatalf("anneal M684: al=%q en=%q ok=%v", al, en, ok)
	}
	// Guard case 1 (Dec 10 02Z): Hydrogen expiring in 1h at 76% must NOT steal from Flash Next at 97%.
	guard := makeFullCascadeTestCatalog(now)
	setBucketQuota(guard, BucketGeminiFlashNext, 97, now.Add(17*time.Hour+48*time.Minute))
	setBucketQuota(guard, BucketGeminiFlash, 76, now.Add(1*time.Hour))
	mustCascade(t, "downward_steal_guard", guard, cascAuto(CostTierStandard, 0, now), mp("M381"), "primary")

	// Guard case 2 (Dec 11 08Z real ledger snapshot): Hydrogen just reset to 97.5% (19h TTR) while
	// Flash Next is at 77.6% (7.8h TTR). Full 20h TTR normalization must NOT hijack Flash Next or Pro Next!
	dec11 := makeFullCascadeTestCatalog(now)
	setBucketQuota(dec11, BucketGeminiProNext, 95.9, now.Add(18*time.Hour+54*time.Minute))
	setBucketQuota(dec11, BucketGeminiFlashNext, 77.6, now.Add(7*time.Hour+48*time.Minute))
	setBucketQuota(dec11, BucketGeminiFlash, 97.5, now.Add(19*time.Hour))
	setBucketQuota(dec11, BucketGeminiTeamfood, 41.7, now.Add(5*time.Hour+12*time.Minute))
	mustCascade(t, "dec11_08z_std_stays_m381", dec11, cascAuto(CostTierStandard, 0, now), mp("M381"), "primary")
	mustCascade(t, "dec11_08z_wide_stays_m381", dec11, cascAuto(CostTierComplex, 8, now), mp("M381"), "primary")
	mustCascade(t, "dec11_08z_gver_stays_m381", dec11, cascSpill("flash-next", RoleVerifier, now), mp("M381"), "primary")
	mustCascade(t, "dec11_08z_deep_stays_m260", dec11, cascAuto(CostTierComplex, 3, now), mp("M260"), "primary")
	mustCascade(t, "dec11_08z_crit_stays_m260", dec11, cascAuto(CostTierCritical, 0, now), mp("M260"), "primary")
}

func TestNextFirstBurndownExhaustsNextWithSecondaryResidual(t *testing.T) {
	now := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	caps := map[string]float64{
		BucketGeminiProNext:   5000.0,
		BucketGeminiFlashNext: 20000.0,
		BucketGeminiFlash:     20000.0,
		BucketGeminiTeamfood:  50_000_000.0,
	}
	rem := map[string]float64{
		BucketGeminiProNext:   5000.0,
		BucketGeminiFlashNext: 20000.0,
		BucketGeminiFlash:     20000.0,
		BucketGeminiTeamfood:  50_000_000.0,
	}
	pctOf := func(bid string) float64 {
		return 100.0 * max(0.0, rem[bid]) / caps[bid]
	}
	resetAt := now.Add(20 * time.Hour)
	models := makeFullCascadeTestCatalog(now)

	totalTasks := 2200
	dt := (20 * time.Hour) / time.Duration(totalTasks)
	var hitBothNext bool
	var hydroAtExh, neonAtExh float64

	for i := range totalTasks {
		curNow := now.Add(time.Duration(i) * dt)
		// Realistic mild external burn (user direct chat Pro Next + Neon).
		rem[BucketGeminiTeamfood] = max(0.0, rem[BucketGeminiTeamfood]-300_000.0*(20.0/float64(totalTasks)))
		rem[BucketGeminiProNext] = max(0.0, rem[BucketGeminiProNext]-25.0*(20.0/float64(totalTasks)))

		for bid := range caps {
			setBucketQuota(models, bid, pctOf(bid), resetAt)
		}

		var wReq, vReq CascadeRequest
		var calls, wtu float64
		r := i % 100
		switch {
		case r < 2:
			wReq = CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierCritical, WorkerWidth: 2, EstCtxTokens: 45000, Now: curNow}
			vReq = CascadeRequest{Requested: "pro-next", Role: RoleVerifier, AllowSpillover: true, Now: curNow}
			calls, wtu = 25, 700_000
		case r < 37:
			wReq = CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 3, EstCtxTokens: 45000, Now: curNow}
			vReq = CascadeRequest{Requested: "flash-next", Role: RoleVerifier, AllowSpillover: true, Now: curNow}
			calls, wtu = 22, 600_000
		case r < 57:
			wReq = CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 8, EstCtxTokens: 40000, Now: curNow}
			vReq = CascadeRequest{Requested: "flash-next", Role: RoleVerifier, AllowSpillover: true, Now: curNow}
			calls, wtu = 16, 450_000
		case r < 97:
			wReq = CascadeRequest{Requested: "auto", IsAuto: true, Role: RoleWorker, CostTier: CostTierStandard, WorkerWidth: 4, EstCtxTokens: 30000, Now: curNow}
			vReq = CascadeRequest{Requested: "flash-next", Role: RoleVerifier, AllowSpillover: true, Now: curNow}
			calls, wtu = 12, 300_000
		default:
			continue
		}

		decW, err := ResolveModelWithCascadeFromModels(models, wReq)
		if err != nil {
			t.Fatalf("task %d worker cascade error: %v", i, err)
		}
		if _, tracked := rem[decW.BucketID]; tracked {
			debit := calls
			if decW.BucketID == BucketGeminiTeamfood {
				debit = wtu
			}
			rem[decW.BucketID] = max(0.0, rem[decW.BucketID]-debit)
		}

		for bid := range caps {
			setBucketQuota(models, bid, pctOf(bid), resetAt)
		}
		decV, err := ResolveModelWithCascadeFromModels(models, vReq)
		if err != nil {
			t.Fatalf("task %d verifier cascade error: %v", i, err)
		}
		if _, tracked := rem[decV.BucketID]; tracked {
			debit := 6.0
			if decV.BucketID == BucketGeminiTeamfood {
				debit = 180_000
			}
			rem[decV.BucketID] = max(0.0, rem[decV.BucketID]-debit)
		}

		if !hitBothNext && pctOf(BucketGeminiProNext) <= 2.5 && pctOf(BucketGeminiFlashNext) <= 2.5 {
			hitBothNext = true
			hydroAtExh = pctOf(BucketGeminiFlash)
			neonAtExh = pctOf(BucketGeminiTeamfood)
		}
	}

	if !hitBothNext {
		t.Fatalf("expected BOTH Pro Next (%.1f%%) and Flash Next (%.1f%%) to exhaust <=2.5%%; hydro=%.1f%% neon=%.1f%%",
			pctOf(BucketGeminiProNext), pctOf(BucketGeminiFlashNext), pctOf(BucketGeminiFlash), pctOf(BucketGeminiTeamfood))
	}
	if hydroAtExh < 5.0 || hydroAtExh > 20.0 {
		t.Fatalf("expected Hydrogen residual in [5%%, 20%%] (~10%%) when Next exhausted, got %.1f%%", hydroAtExh)
	}
	if neonAtExh < 5.0 || neonAtExh > 22.0 {
		t.Fatalf("expected Neon residual in [5%%, 22%%] (~10%%) when Next exhausted, got %.1f%%", neonAtExh)
	}
}
