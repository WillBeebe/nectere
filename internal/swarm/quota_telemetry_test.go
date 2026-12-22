package swarm

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestQuotaTelemetry_StructLayout(t *testing.T) {
	checkLayout := func(name string, rt reflect.Type) {
		t.Helper()
		seenScalar := false
		for i := range rt.NumField() {
			f := rt.Field(i)
			if !containsPointer(f.Type) {
				seenScalar = true
				continue
			}
			wantTrue(t, !seenScalar, "%s field %s (%s) contains pointer after scalar field", name, f.Name, f.Type)
		}
	}
	checkLayout("CascadeRequest", reflect.TypeOf(CascadeRequest{}))
	checkLayout("CascadeDecision", reflect.TypeOf(CascadeDecision{}))
	checkLayout("BucketQuotaController", reflect.TypeOf(BucketQuotaController{}))
	checkLayout("quotaSample", reflect.TypeOf(quotaSample{}))
	checkLayout("telemetryBucketState", reflect.TypeOf(telemetryBucketState{}))
	checkLayout("telemetryAsyncEvent", reflect.TypeOf(telemetryAsyncEvent{}))
	checkLayout("telemetryAsyncWorker", reflect.TypeOf(telemetryAsyncWorker{}))
	checkLayout("quotaTelemetryTracker", reflect.TypeOf(quotaTelemetryTracker{}))
	checkLayout("QuotaTelemetryHealth", reflect.TypeOf(QuotaTelemetryHealth{}))
	checkLayout("QuotaIdleReconcileResult", reflect.TypeOf(QuotaIdleReconcileResult{}))
	checkLayout("rawBucketTelemetryObs", reflect.TypeOf(rawBucketTelemetryObs{}))
	checkLayout("FamilyQuotaController", reflect.TypeOf(FamilyQuotaController{}))
	checkLayout("roleBurnConvPrev", reflect.TypeOf(roleBurnConvPrev{}))
	checkLayout("roleBurnConvSample", reflect.TypeOf(roleBurnConvSample{}))
	checkLayout("roleBurnMember", reflect.TypeOf(roleBurnMember{}))
}

func TestCascadePaceEnvelopeAndCallBalance(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

	t.Run("pace_shed_behind_target_pace", func(t *testing.T) {
		// 3P is at 50% with 18h left -> freezeFloor=15%, targetPace = 15 + 85*(18/20) - 10 = 81.5%.
		// Legacy (PaceEnvelopeEnabled=false) keeps opus-medium for RoleVerifier;
		// PaceEnvelopeEnabled=true sheds via pace_shed for non-critical tier.
		models := makeCatalogWith(now, map[string]float64{
			synthBucket3P:        50.0,
			synthBucketProNext:   85.0,
			synthBucketFlashNext: 90.0,
			synthBucketAlpha:     85.0,
		})
		setBucketQuota(models, synthBucket3P, 50.0, now.Add(18*time.Hour))

		legacyDec, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
			Requested: "opus-medium", Role: RoleVerifier, CostTier: CostTierComplex, AllowSpillover: true, Now: now,
		})
		noErr(t, err, "legacy 3P verifier")
		wantEq(t, legacyDec.Family, "anthropic", "legacy keeps 3P above reserve/floor")
		wantEq(t, legacyDec.Operator, "primary", "legacy operator")
		wantEq(t, legacyDec.TelemetryReason, "primary", "legacy telemetry reason")
		wantTrue(t, math.Abs(legacyDec.BucketPct-50.0) < 1e-6, "bucket_pct=%v", legacyDec.BucketPct)
		wantTrue(t, math.Abs(legacyDec.HoursToReset-18.0) < 1e-6, "hours_to_reset=%v", legacyDec.HoursToReset)
		wantTrue(t, legacyDec.TargetPacePct > 80.0, "target_pace_pct=%v", legacyDec.TargetPacePct)
		wantTrue(t, legacyDec.WTUWeight >= 1.0, "wtu_weight=%v", legacyDec.WTUWeight)

		shedDec, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
			Requested: "opus-medium", Role: RoleVerifier, CostTier: CostTierComplex,
			AllowSpillover: true, PaceEnvelopeEnabled: true, Now: now,
		})
		noErr(t, err, "pace_shed 3P verifier")
		wantEq(t, shedDec.Family, "google", "pace_shed falls back to google")
		wantEq(t, shedDec.Operator, "pace_shed", "pace_shed operator")
		wantEq(t, shedDec.TelemetryReason, "pace_shed", "pace_shed telemetry reason")
		wantTrue(t, shedDec.Cascaded && shedDec.FallbackFrom3P, "pace_shed marks cascaded + FallbackFrom3P")
	})

	t.Run("pace_shed_on_burn_rate_spike", func(t *testing.T) {
		// 3P is at 80% with 10h left -> targetPace = 15 + 85*0.5 - 10 = 47.5% (above pace!),
		// sustainablePace = 8.0%/hr. A 30m burn rate of 25%/hr (> 2.5*8.0 = 20%/hr) triggers pace_shed.
		models := makeCatalogWith(now, map[string]float64{
			synthBucket3P:        80.0,
			synthBucketFlashNext: 90.0,
			synthBucketAlpha:     90.0,
		})
		setBucketQuota(models, synthBucket3P, 80.0, now.Add(10*time.Hour))

		dec, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
			Requested: "opus-low", Role: RoleVerifier, CostTier: CostTierStandard,
			AllowSpillover: true, PaceEnvelopeEnabled: true, Rolling30mBurnPctPerHr: 25.0, Now: now,
		})
		noErr(t, err, "burn spike pace_shed")
		wantEq(t, dec.Operator, "pace_shed", "burn spike sheds to google")
		wantEq(t, dec.TelemetryReason, "pace_shed", "burn spike telemetry reason")
		wantEq(t, dec.Family, "google", "burn spike family")
	})

	t.Run("pace_shed_skips_critical_and_strict_cross_family", func(t *testing.T) {
		models := makeCatalogWith(now, map[string]float64{
			synthBucket3P:        45.0,
			synthBucketProNext:   90.0,
			synthBucketFlashNext: 90.0,
		})
		setBucketQuota(models, synthBucket3P, 45.0, now.Add(18*time.Hour))

		critDec, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
			Requested: "opus-high", Role: RoleVerifier, CostTier: CostTierCritical,
			AllowSpillover: true, PaceEnvelopeEnabled: true, Now: now,
		})
		noErr(t, err, "critical tier skips pace_shed")
		wantEq(t, critDec.Family, "anthropic", "critical stays on 3P")

		strictDec, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
			Requested: "opus-medium", Role: RoleVerifier, CostTier: CostTierComplex,
			AllowSpillover: true, PaceEnvelopeEnabled: true, RequireStrictCrossFamily: true, Now: now,
		})
		noErr(t, err, "strict cross-family skips pace_shed")
		wantEq(t, strictDec.Family, "anthropic", "strict cross-family stays on 3P")
	})

	t.Run("call_balance_promotes_higher_capacity_google_bucket", func(t *testing.T) {
		// Case 1: pro-next at 38% (< 40%) vs flash-next at 61% (> 60%):
		// Legacy Pro->Flash penalty (0.55) keeps pro-next primary; CallBalanceEnabled zeroes penalty and promotes flash-next.
		modelsZero := makeCatalogWith(now, map[string]float64{
			synthBucketProNext:   38.0,
			synthBucketFlashNext: 61.0,
			synthBucketAlpha:     30.0,
			synthBucketBetaWTU:   25.0,
		})

		legacyDec, err := ResolveModelWithCascadeFromModels(modelsZero, CascadeRequest{
			Requested: "pro-next", Role: RoleWorker, CostTier: CostTierCritical, AllowSpillover: true, Now: now,
		})
		noErr(t, err, "legacy call balance (zero branch)")
		wantEq(t, legacyDec.Alias, "pro-next", "legacy stays on pro-next (zero branch)")

		balDec, err := ResolveModelWithCascadeFromModels(modelsZero, CascadeRequest{
			Requested: "pro-next", Role: RoleWorker, CostTier: CostTierCritical,
			AllowSpillover: true, CallBalanceEnabled: true, Now: now,
		})
		noErr(t, err, "enabled call balance (zero branch)")
		wantEq(t, balDec.Alias, "flash-next", "call balance promotes flash-next (zero branch)")
		wantEq(t, balDec.Operator, "score", "call balance promotes via score")

		// Case 2: pro-next at 45% (2250 calls rem) vs flash-next at 60% (12000 calls rem):
		// Legacy penalty (0.55) keeps pro-next; CallBalanceEnabled scales penalty by 2250/12000 and promotes flash-next.
		modelsScale := makeCatalogWith(now, map[string]float64{
			synthBucketProNext:   45.0,
			synthBucketFlashNext: 60.0,
			synthBucketAlpha:     30.0,
			synthBucketBetaWTU:   25.0,
		})

		legacyScale, err := ResolveModelWithCascadeFromModels(modelsScale, CascadeRequest{
			Requested: "pro-next", Role: RoleWorker, CostTier: CostTierCritical, AllowSpillover: true, Now: now,
		})
		noErr(t, err, "legacy call balance (scale branch)")
		wantEq(t, legacyScale.Alias, "pro-next", "legacy stays on pro-next (scale branch)")

		balScale, err := ResolveModelWithCascadeFromModels(modelsScale, CascadeRequest{
			Requested: "pro-next", Role: RoleWorker, CostTier: CostTierCritical,
			AllowSpillover: true, CallBalanceEnabled: true, Now: now,
		})
		noErr(t, err, "enabled call balance (scale branch)")
		wantEq(t, balScale.Alias, "flash-next", "call balance promotes flash-next (scale branch)")
		wantEq(t, balScale.Operator, "score", "call balance promotes via score")
	})
}

func TestBucketQuotaTelemetry_RollingBurnAndCycleSummary(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	st, err := decisions.OpenStore(t.TempDir())
	noErr(t, err, "OpenStore")
	t.Cleanup(func() { _ = st.Close() })

	t0 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	curNow := t0
	bc := NewBucketQuotaController(64)
	bc.SetClockForTests(func() time.Time { return curNow })
	bc.SetTelemetryStore(st)
	t.Cleanup(bc.CloseTelemetry)

	pushQuotas := func(at time.Time, pct3P float64, resetAt time.Time) {
		curNow = at
		models := makeCatalogWith(at, map[string]float64{
			synthBucket3P:        pct3P,
			synthBucketFlashNext: 90,
			synthBucketAlpha:     85,
			synthBucketProNext:   80,
		})
		setBucketQuota(models, synthBucket3P, pct3P, resetAt)
		bc.UpdateFromModels(models)
	}

	resetAt := t0.Add(60 * time.Minute)
	pushQuotas(t0, 80.0, resetAt)
	pushQuotas(t0.Add(5*time.Minute), 70.0, resetAt)
	pushQuotas(t0.Add(15*time.Minute), 60.0, resetAt)
	// Drop into soft floor (<=4% for 3P) and hard freeze floor (<=2% for 3P near reset).
	pushQuotas(t0.Add(30*time.Minute), 2.0, resetAt)
	pushQuotas(t0.Add(45*time.Minute), 1.0, resetAt)

	// Rolling 30m burn at t0+45m covers (15m->30m: -58% in 15m) + (30m->45m: -1% in 15m) = 59% / 0.5h = 118%/h.
	burn30m := bc.RollingBurnPctPerHr(synthBucket3P, 30*time.Minute, t0.Add(45*time.Minute))
	wantTrue(t, math.Abs(burn30m-118.0) < 1e-6, "burn30m=%.6f want 118.0", burn30m)

	// Rolling 5m burn at t0+45m covers 1/3 of (30m->45m: -1%) = (1/3)% / (5/60)h = 4%/h.
	burn5m := bc.RollingBurnPctPerHr(synthBucket3P, 5*time.Minute, t0.Add(45*time.Minute))
	wantTrue(t, math.Abs(burn5m-4.0) < 1e-6, "burn5m=%.6f want 4.0", burn5m)

	// Poll age and freeze floor check.
	curNow = t0.Add(57 * time.Minute)
	age := bc.LastQuotaPollAge(synthBucket3P, time.Time{})
	wantEq(t, age, 12*time.Minute, "poll age")
	floor, known := bc.FreezeFloorPct(synthBucket3P)
	wantTrue(t, known && floor >= 2.0, "freeze floor known=%v floor=%v", known, floor)

	// Trigger anchor-aware rollover at resetAt (t0+60m) -> emits QuotaCycleSummary asynchronously.
	nextReset := resetAt.Add(20 * time.Hour)
	pushQuotas(resetAt, 100.0, nextReset)
	noErr(t, bc.FlushTelemetry(ctx), "FlushTelemetry")

	cycles, err := st.ListQuotaCycleSummaries(ctx, decisions.QuotaCycleFilter{BucketID: synthBucket3P})
	noErr(t, err, "ListQuotaCycleSummaries")
	wantEq(t, len(cycles), 1, "emitted cycle count")
	c := cycles[0]
	wantEq(t, c.Family, "anthropic", "cycle family")
	wantEq(t, c.EvidenceSource, "anchor_advance", "cycle evidence_source")
	wantEq(t, c.Confidence, "confirmed", "cycle confidence")
	wantEq(t, c.Unit, "WTU", "cycle unit")
	wantTrue(t, c.Capacity > 0, "cycle capacity=%v", c.Capacity)
	wantTrue(t, c.EpochKey != "" && c.PrevResetAtNs == resetAt.UnixNano(), "epoch=%q prevReset=%d", c.EpochKey, c.PrevResetAtNs)
	wantTrue(t, math.Abs(c.ExpiredUnusedPct-1.0) < 1e-6, "expired_unused_pct=%v", c.ExpiredUnusedPct)
	wantTrue(t, math.Abs(c.ResetToPct-100.0) < 1e-6, "reset_to_pct=%v", c.ResetToPct)
	wantTrue(t, math.Abs(c.MinutesAtOrBelowSoft-30.0) < 1e-6, "minutes_soft=%v want 30", c.MinutesAtOrBelowSoft)
	wantTrue(t, math.Abs(c.MinutesFrozen-30.0) < 1e-6, "minutes_frozen=%v want 30", c.MinutesFrozen)
	wantTrue(t, math.Abs(c.TimeToFirstFloorHr-0.5) < 1e-6, "time_to_first_floor_hr=%v want 0.5", c.TimeToFirstFloorHr)
	wantTrue(t, c.Peak5mBurnPct >= 19.0, "peak_5m_burn_pct=%v", c.Peak5mBurnPct)
	wantTrue(t, c.Peak1hBurnPct >= 78.0, "peak_1h_burn_pct=%v", c.Peak1hBurnPct)
	wantTrue(t, c.PaceAreaError > 0, "pace_area_error=%v", c.PaceAreaError)
	wantEq(t, c.SampleCount, 5, "cycle sample count")

	// Second cycle that never hits freeze floor reports TimeToFirstFloorHr = -1.
	pushQuotas(nextReset.Add(-15*time.Minute), 70.0, nextReset)
	pushQuotas(nextReset.Add(time.Minute), 100.0, nextReset.Add(20*time.Hour))
	noErr(t, bc.FlushTelemetry(ctx), "FlushTelemetry cycle 2")
	cycles2, err := st.ListQuotaCycleSummaries(ctx, decisions.QuotaCycleFilter{BucketID: synthBucket3P})
	noErr(t, err, "ListQuotaCycleSummaries 2")
	wantEq(t, len(cycles2), 2, "two cycles")
	wantEq(t, cycles2[0].TimeToFirstFloorHr, -1.0, "unfloored cycle reports -1")

	// Verify sample ring stays bounded <= 512 and prunes > 24h samples.
	ringBase := nextReset.Add(2 * time.Minute)
	for i := range 600 {
		pushQuotas(ringBase.Add(time.Duration(i)*time.Minute), 99.0-float64(i%10)*0.1, nextReset.Add(20*time.Hour))
	}
	bc.telemetryMu.Lock()
	tr := bc.telemetry
	bc.telemetryMu.Unlock()
	tr.mu.Lock()
	ringLen := len(tr.buckets[synthBucket3P].samples)
	oldest := tr.buckets[synthBucket3P].samples[0].Ts
	tr.mu.Unlock()
	wantTrue(t, ringLen <= maxTelemetrySamplesPerBucket, "ringLen=%d > 512", ringLen)
	wantTrue(t, !oldest.Before(curNow.Add(-telemetrySampleRetention)), "oldest sample not pruned: %v", oldest)
}

func TestManagerQuotaTelemetryHelpers_Race(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	st, err := decisions.OpenStore(t.TempDir())
	noErr(t, err, "OpenStore")
	t.Cleanup(func() { _ = st.Close() })

	cfg := decisions.DefaultConfig(t.TempDir())
	cfg.Mode = decisions.ModeShadow
	cfg.Store = st
	cfg.Transport = &taperTestTransport{}
	runner, err := decisions.NewShadowRunner(cfg)
	noErr(t, err, "NewShadowRunner")
	t.Cleanup(func() { _ = runner.Close() })

	h, _, _ := newTaperTestHarness(t, nil)
	h.mgr.SetJevRunner(runner)
	h.mgr.bucketCtrl.SetTelemetryStore(st)
	t.Cleanup(h.mgr.bucketCtrl.CloseTelemetry)

	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	var clockNs atomic.Int64
	clockNs.Store(now.UnixNano())
	h.mgr.bucketCtrl.SetClockForTests(func() time.Time { return time.Unix(0, clockNs.Load()).UTC() })

	f := h.initSwarm("conv-coord-qt", "Quota Telemetry", "Test role burn, overshoots, and routing telemetry", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
	})
	w := f.spawn("w-1", RoleWorker, "opus-high", func(r *SpawnMemberRequest) { r.StartParked = true })
	v := f.spawn("v-1", RoleVerifier, "peer2-low", func(r *SpawnMemberRequest) { r.StartParked = true })

	// Place members on synthBucket3P and record usage tokens.
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, w.Name, func(m *MemberRecord) {
		m.BucketID = synthBucket3P
		m.ModelEnum = synthCodeOpusHigh
		m.ModelLabel = "Claude Opus (High)"
	})
	mutateMemberForTest(ls, v.Name, func(m *MemberRecord) {
		m.BucketID = synthBucket3P
		m.ModelEnum = synthCodePeer2Low
		m.ModelLabel = "Claude Peer2 (Low)"
	})
	coord := mutateMemberForTest(ls, RoleCoordinator, func(m *MemberRecord) {
		m.BucketID = synthBucket3P
		m.ModelEnum = synthCodeOpusHigh
		m.ModelLabel = "Claude Opus (High)"
	})
	ls.mu.Unlock()

	// Establish explicit zero-usage baselines before measuring incremental burn ticks.
	h.mgr.usageTracker.ApplyMonotonicUsage(w.ConversationID, lsclient.TokenUsage{})
	h.mgr.usageTracker.ApplyMonotonicUsage(v.ConversationID, lsclient.TokenUsage{})
	h.mgr.usageTracker.ApplyMonotonicUsage(coord.ConversationID, lsclient.TokenUsage{})
	tick0, err := h.mgr.SampleQuotaBurnAttribution(ctx, synthBucket3P, 80.0, 0.0, 0.0)
	noErr(t, err, "SampleQuotaBurnAttribution baseline 0")
	wantEq(t, tick0.InvalidityReason, "", "zero-baseline tick valid")
	wantTrue(t, math.Abs(tick0.CoveragePct-100.0) < 1e-6, "tick0 coverage=%v", tick0.CoveragePct)

	h.mgr.usageTracker.ApplyMonotonicUsage(w.ConversationID, lsclient.TokenUsage{InputTokens: 600, OutputTokens: 400})     // 1000 * 1.0 = 1000
	h.mgr.usageTracker.ApplyMonotonicUsage(v.ConversationID, lsclient.TokenUsage{InputTokens: 400, OutputTokens: 100})     // 500 * 2.0 = 1000
	h.mgr.usageTracker.ApplyMonotonicUsage(coord.ConversationID, lsclient.TokenUsage{InputTokens: 200, OutputTokens: 100}) // 300 * 1.0 = 300

	tick1, err := h.mgr.SampleQuotaBurnAttribution(ctx, synthBucket3P, 75.0, -5.0, 3000.0)
	noErr(t, err, "SampleQuotaBurnAttribution 1")
	wantEq(t, tick1.Unit, "WTU", "tick1 unit")
	wantTrue(t, math.Abs(tick1.NectereWorkerWTUDelta-1000.0) < 1e-6, "worker delta=%v", tick1.NectereWorkerWTUDelta)
	wantTrue(t, math.Abs(tick1.NectereVerifierWTUDelta-1000.0) < 1e-6, "verifier delta=%v", tick1.NectereVerifierWTUDelta)
	wantTrue(t, math.Abs(tick1.NectereCoordinatorWTUDelta-300.0) < 1e-6, "coord delta=%v", tick1.NectereCoordinatorWTUDelta)
	wantTrue(t, math.Abs(tick1.KnownLocalDelta-2300.0) < 1e-6, "known local delta=%v", tick1.KnownLocalDelta)
	wantTrue(t, math.Abs(tick1.SignedResidual-700.0) < 1e-6, "signed residual=%v", tick1.SignedResidual)
	wantTrue(t, math.Abs(tick1.UnattributedExternalDelta-700.0) < 1e-6, "external delta=%v", tick1.UnattributedExternalDelta)
	wantEq(t, tick1.InvalidityReason, "", "tick1 invalidity_reason")
	wantEq(t, tick1.ActiveWorkers, 1, "active workers")
	wantEq(t, tick1.ActiveVerifiers, 1, "active verifiers")
	wantEq(t, tick1.ActiveCoordinators, 1, "active coordinators")
	wantEq(t, tick1.PendingMembers, 2, "parked w-1 and v-1 count as pending")
	wantEq(t, tick1.ExecutingMembers, 1, "working coordinator counts as executing")

	// Second tick computes incremental deltas since tick1; negative residual must NOT be labeled external.
	h.mgr.usageTracker.ApplyMonotonicUsage(w.ConversationID, lsclient.TokenUsage{InputTokens: 900, OutputTokens: 600}) // +500 -> 1500
	tick2, err := h.mgr.SampleQuotaBurnAttribution(ctx, synthBucket3P, 72.0, -3.0, 400.0)
	noErr(t, err, "SampleQuotaBurnAttribution 2")
	wantTrue(t, math.Abs(tick2.NectereWorkerWTUDelta-500.0) < 1e-6, "tick2 worker delta=%v", tick2.NectereWorkerWTUDelta)
	wantTrue(t, math.Abs(tick2.NectereVerifierWTUDelta-0.0) < 1e-6, "tick2 verifier delta=%v", tick2.NectereVerifierWTUDelta)
	wantTrue(t, math.Abs(tick2.KnownLocalDelta-500.0) < 1e-6, "tick2 known local=%v", tick2.KnownLocalDelta)
	wantTrue(t, math.Abs(tick2.SignedResidual-(-100.0)) < 1e-6, "tick2 signed residual=%v", tick2.SignedResidual)
	wantEq(t, tick2.InvalidityReason, "negative_residual", "tick2 invalidity_reason")
	wantTrue(t, math.Abs(tick2.UnattributedExternalDelta-0.0) < 1e-6, "tick2 negative residual must not label external=%v", tick2.UnattributedExternalDelta)

	ticks, err := st.ListQuotaBurnTicks(ctx, decisions.QuotaBurnFilter{BucketID: synthBucket3P})
	noErr(t, err, "ListQuotaBurnTicks")
	wantEq(t, len(ticks), 3, "persisted burn ticks")

	// Switching models changes only the price of subsequent tokens.
	ls.mu.Lock()
	mutateMemberForTest(ls, w.Name, func(m *MemberRecord) {
		m.ModelEnum, m.ModelLabel = synthCodePeer2Low, "Claude Peer2 (Low)"
	})
	ls.mu.Unlock()
	h.mgr.usageTracker.ApplyMonotonicUsage(w.ConversationID, lsclient.TokenUsage{InputTokens: 950, OutputTokens: 600})
	tick3, err := h.mgr.SampleQuotaBurnAttribution(ctx, synthBucket3P, 71, -1, 100)
	noErr(t, err, "SampleQuotaBurnAttribution after model switch")
	wantEq(t, tick3.NectereWorkerWTUDelta, 100.0, "50 new tokens at weight 2")

	// Record3POvershootIfBelowFloor: above floor -> skipped; at/below floor -> recorded with poll age.
	modelsHealthy := makeCatalogWith(now, map[string]float64{synthBucket3P: 50.0, synthBucketFlashNext: 90.0})
	h.mgr.bucketCtrl.UpdateFromModels(modelsHealthy)
	h.mgr.Record3POvershootIfBelowFloor(synthBucket3P, "anthropic", synthCodeOpusLow, "in_flight_turn", f.id, "t1", "v-1", 1.2)

	modelsLow := makeCatalogWith(now, map[string]float64{synthBucket3P: 10.0, synthBucketFlashNext: 90.0})
	h.mgr.bucketCtrl.UpdateFromModels(modelsLow)
	now = now.Add(15 * time.Minute)
	clockNs.Store(now.UnixNano())
	h.mgr.Record3POvershootIfBelowFloor(synthBucket3P, "anthropic", synthCodeOpusLow, "stale_quota_poll", f.id, "t2", "v-1", 0.8)

	// RecordRoutingDecisionTelemetry
	dec := CascadeDecision{
		Resolved:        lsclient.ResolvedModel{Enum: synthCodeFlashNext, Label: "Gemini Flash Next"},
		Alias:           "flash-next",
		BucketID:        synthBucketFlashNext,
		Operator:        "pace_shed",
		TelemetryReason: "pace_shed",
		BucketPct:       90.0,
		HoursToReset:    12.0,
		TargetPacePct:   45.0,
		WTUWeight:       1.0,
		Cascaded:        true,
		FallbackFrom3P:  true,
	}
	h.mgr.RecordRoutingDecisionTelemetry(f.id, "t2", "v-1", RoleVerifier, CostTierStandard, "opus-low", dec, "exp-3p-pace-envelope", "treatment")

	noErr(t, h.mgr.bucketCtrl.FlushTelemetry(ctx), "FlushTelemetry")

	ovs, err := st.ListQuotaOvershoots(ctx, decisions.QuotaOvershootFilter{BucketID: synthBucket3P})
	noErr(t, err, "ListQuotaOvershoots")
	wantEq(t, len(ovs), 1, "only below-floor overshoot persisted")
	wantEq(t, ovs[0].Origin, "stale_quota_poll", "overshoot origin")
	wantTrue(t, math.Abs(ovs[0].StalePollAgeSec-900.0) < 1e-6, "stale_poll_age_sec=%v", ovs[0].StalePollAgeSec)

	evs, err := st.ListRoutingEvents(ctx, decisions.RoutingEventFilter{Reason: "pace_shed"})
	noErr(t, err, "ListRoutingEvents")
	wantEq(t, len(evs), 1, "routing event persisted")
	wantEq(t, evs[0].ChosenModel, "flash-next", "chosen model")
	wantEq(t, evs[0].ExperimentID, "exp-3p-pace-envelope", "experiment_id")
	wantEq(t, evs[0].Arm, "treatment", "arm")

	// Concurrent race across observe, burn sampling, routing telemetry, and flush.
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			h.mgr.RecordRoutingDecisionTelemetry(f.id, fmt.Sprintf("tr-%d", idx), "w-1", RoleWorker, CostTierStandard, "opus-low", dec, "exp-3p-pace-envelope", "treatment")
			h.mgr.Record3POvershootIfBelowFloor(synthBucket3P, "anthropic", synthCodeOpusLow, "in_flight_turn", f.id, fmt.Sprintf("to-%d", idx), "v-1", 0.5)
			h.mgr.bucketCtrl.RecordFariCandidate(decisions.FariCandidate{SwarmID: f.id, TaskName: fmt.Sprintf("tf-%d", idx), FilePath: "a.go", FuncName: fmt.Sprintf("fn%d", idx), Score: 80})
			_, _ = h.mgr.SampleQuotaBurnAttribution(ctx, synthBucket3P, 10.0, -1.0, 100.0)
			_ = h.mgr.bucketCtrl.RollingBurnPctPerHr(synthBucket3P, 30*time.Minute, now)
			_ = h.mgr.bucketCtrl.LastQuotaPollAge(synthBucket3P, now)
			_, _ = h.mgr.bucketCtrl.FreezeFloorPct(synthBucket3P)
		}(i)
	}
	wg.Wait()
	noErr(t, h.mgr.bucketCtrl.FlushTelemetry(ctx), "concurrent FlushTelemetry")
}

func TestQuotaTelemetry_FamilySoftFloorsDelayedRolloverAndCursorDedup(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv(EnvSoftQuotaFloorPct, "")
	ctx := context.Background()
	st, err := decisions.OpenStore(t.TempDir())
	noErr(t, err, "OpenStore")
	t.Cleanup(func() { _ = st.Close() })

	t0 := time.Date(2026, 12, 22, 19, 0, 0, 0, time.UTC)
	resetAt := time.Date(2026, 12, 22, 20, 0, 0, 0, time.UTC)
	nextReset := resetAt.Add(20 * time.Hour)

	curNow := t0
	bc1 := NewBucketQuotaController(64)
	bc1.SetClockForTests(func() time.Time { return curNow })
	bc1.SetTelemetryScopeKey("scope-a")
	bc1.SetTelemetryStore(st)
	t.Cleanup(bc1.CloseTelemetry)

	push := func(bc *BucketQuotaController, at time.Time, proPct, threePPct, flashPct float64, rPro, r3P, rFlash time.Time) {
		curNow = at
		models := makeCatalogWith(at, map[string]float64{
			synthBucketProNext:   proPct,
			synthBucket3P:        threePPct,
			synthBucketFlashNext: flashPct,
		})
		setBucketQuota(models, synthBucketProNext, proPct, rPro)
		setBucketQuota(models, synthBucket3P, threePPct, r3P)
		setBucketQuota(models, synthBucketFlashNext, flashPct, rFlash)
		bc.UpdateFromModels(models)
	}

	// Part 1: Continuous session checks family soft floors (0% non-3P vs 4% 3P),
	// 60.84->62 upward correction ignore, 99.9->100 confirm, and untouched 100% ignore.
	t.Run("continuous_family_soft_floors", func(t *testing.T) {
		stCont, err := decisions.OpenStore(t.TempDir())
		noErr(t, err, "OpenStore continuous")
		t.Cleanup(func() { _ = stCont.Close() })

		nowCont := t0
		bcCont := NewBucketQuotaController(64)
		bcCont.SetClockForTests(func() time.Time { return nowCont })
		bcCont.SetTelemetryScopeKey("scope-cont")
		bcCont.SetTelemetryStore(stCont)
		t.Cleanup(bcCont.CloseTelemetry)

		pushCont := func(at time.Time, proPct, threePPct, flashPct float64, rAll time.Time) {
			nowCont = at
			models := makeCatalogWith(at, map[string]float64{
				synthBucketProNext:   proPct,
				synthBucket3P:        threePPct,
				synthBucketFlashNext: flashPct,
			})
			setBucketQuota(models, synthBucketProNext, proPct, rAll)
			setBucketQuota(models, synthBucket3P, threePPct, rAll)
			setBucketQuota(models, synthBucketFlashNext, flashPct, rAll)
			bcCont.UpdateFromModels(models)
		}

		// Non-3P google-pro at 2.0% (> 0% soft floor) vs 3P at 3.0% (<= 4% soft floor).
		pushCont(t0, 2.0, 3.0, 100.0, resetAt)
		pushCont(t0.Add(30*time.Minute), 2.0, 3.0, 100.0, resetAt)
		pushCont(t0.Add(45*time.Minute), 60.84, 3.0, 100.0, resetAt)
		pushCont(t0.Add(50*time.Minute), 62.0, 99.9, 100.0, resetAt) // upward correction ignored
		pushCont(resetAt.Add(time.Minute), 100.0, 100.0, 100.0, nextReset)
		noErr(t, bcCont.FlushTelemetry(ctx), "FlushTelemetry continuous")

		proC, err := stCont.ListQuotaCycleSummaries(ctx, decisions.QuotaCycleFilter{BucketID: synthBucketProNext})
		noErr(t, err, "list pro continuous")
		wantEq(t, len(proC), 1, "pro continuous rollover")
		wantEq(t, proC[0].MinutesAtOrBelowSoft, 0.0, "non-3P at 2% must have 0 soft minutes under 0% soft floor")

		threePC, err := stCont.ListQuotaCycleSummaries(ctx, decisions.QuotaCycleFilter{BucketID: synthBucket3P})
		noErr(t, err, "list 3p continuous")
		wantEq(t, len(threePC), 1, "3p 99.9->100 confirmed rollover")
		wantTrue(t, math.Abs(threePC[0].ExpiredUnusedPct-99.9) < 1e-6, "3p expired=%v want 99.9", threePC[0].ExpiredUnusedPct)
		wantTrue(t, threePC[0].MinutesAtOrBelowSoft >= 45.0, "3P at 3%% <= 4%% soft floor must accumulate >=45 soft minutes, got %v", threePC[0].MinutesAtOrBelowSoft)

		flashC, err := stCont.ListQuotaCycleSummaries(ctx, decisions.QuotaCycleFilter{BucketID: synthBucketFlashNext})
		noErr(t, err, "list flash continuous")
		wantEq(t, len(flashC), 0, "untouched 100% sliding window must be ignored")
	})

	// Part 2: Delayed 88.98->100 rollover across restart + persisted cursor dedup.
	push(bc1, t0.Add(55*time.Minute), 88.98, 99.9, 100.0, resetAt, resetAt, resetAt)
	// Delayed rollover poll 1 at resetAt+2m still returns expired resetAt -> must remain pending, NOT lose 88.98% anchor.
	push(bc1, resetAt.Add(2*time.Minute), 88.98, 99.9, 100.0, resetAt, resetAt, resetAt)
	noErr(t, bc1.FlushTelemetry(ctx), "FlushTelemetry bc1")

	// Before provider advances resetAt, zero cycles emitted.
	preCycles, err := st.ListQuotaCycleSummaries(ctx, decisions.QuotaCycleFilter{})
	noErr(t, err, "ListQuotaCycleSummaries pre")
	wantEq(t, len(preCycles), 0, "no cycles before provider advances anchor")

	// Simulate daemon restart: bc2 hydrates persisted cursors from st and observes delayed rollover at resetAt+10m.
	bc1.CloseTelemetry()
	bc2 := NewBucketQuotaController(64)
	bc2.SetClockForTests(func() time.Time { return curNow })
	bc2.SetTelemetryScopeKey("scope-a")
	bc2.SetTelemetryStore(st)
	t.Cleanup(bc2.CloseTelemetry)

	var detected []string
	bc2.SetQuotaResetCallbacks(nil, func(bid string, cs decisions.QuotaCycleSummary) {
		detected = append(detected, bid+":"+cs.Confidence)
	})

	push(bc2, resetAt.Add(10*time.Minute), 100.0, 100.0, 100.0, nextReset, nextReset, nextReset)
	noErr(t, bc2.FlushTelemetry(ctx), "FlushTelemetry bc2")

	proCycles, err := st.ListQuotaCycleSummaries(ctx, decisions.QuotaCycleFilter{BucketID: synthBucketProNext})
	noErr(t, err, "ListQuotaCycleSummaries pro")
	wantEq(t, len(proCycles), 1, "88.98->100 delayed rollover persisted across restart")
	wantTrue(t, math.Abs(proCycles[0].ExpiredUnusedPct-88.98) < 1e-6, "expired_unused_pct=%v want 88.98", proCycles[0].ExpiredUnusedPct)
	wantEq(t, proCycles[0].EvidenceSource, "anchor_advance", "evidence source")
	wantEq(t, proCycles[0].Confidence, "confirmed", "confidence")

	threePCycles, err := st.ListQuotaCycleSummaries(ctx, decisions.QuotaCycleFilter{BucketID: synthBucket3P})
	noErr(t, err, "ListQuotaCycleSummaries 3p")
	wantEq(t, len(threePCycles), 1, "99.9->100 confirmed rollover across restart")
	wantTrue(t, math.Abs(threePCycles[0].ExpiredUnusedPct-99.9) < 1e-6, "3p expired=%v want 99.9", threePCycles[0].ExpiredUnusedPct)

	flashCycles, err := st.ListQuotaCycleSummaries(ctx, decisions.QuotaCycleFilter{BucketID: synthBucketFlashNext})
	noErr(t, err, "ListQuotaCycleSummaries flash")
	wantEq(t, len(flashCycles), 0, "untouched 100% sliding window must be ignored")

	// Restart again into bc3 and replay the exact same rollover -> persisted cursor dedup suppresses duplicate row AND callback.
	bc2.CloseTelemetry()
	bc3 := NewBucketQuotaController(64)
	bc3.SetClockForTests(func() time.Time { return curNow })
	bc3.SetTelemetryScopeKey("scope-a")
	bc3.SetTelemetryStore(st)
	t.Cleanup(bc3.CloseTelemetry)

	var dupDetected int
	bc3.SetQuotaResetCallbacks(nil, func(string, decisions.QuotaCycleSummary) { dupDetected++ })
	// Force-rewind in-memory reliable anchor to pre-reset while retaining hydrated lastClosedEpochKey from DB.
	bc3.telemetryMu.Lock()
	if b := bc3.telemetry.buckets[synthBucketProNext]; b != nil {
		b.reliableAnchor.ResetAt = resetAt
		b.reliableAnchor.RemPct = 88.98
		b.reliableAnchor.ObservedAt = t0.Add(55 * time.Minute)
	}
	bc3.telemetryMu.Unlock()
	push(bc3, resetAt.Add(12*time.Minute), 100.0, 100.0, 100.0, nextReset, nextReset, nextReset)
	noErr(t, bc3.FlushTelemetry(ctx), "FlushTelemetry bc3")
	wantEq(t, dupDetected, 0, "persisted cursor must deduplicate already-closed epoch")
	proCyclesAfter, err := st.ListQuotaCycleSummaries(ctx, decisions.QuotaCycleFilter{BucketID: synthBucketProNext})
	noErr(t, err, "ListQuotaCycleSummaries pro after dup")
	wantEq(t, len(proCyclesAfter), 1, "idempotent cycle summary must remain count=1")

	// Crash-recovery check: a closed-only cursor written by RecordQuotaCycleSummaryIdempotent
	// (LastReliableRemPct=0, LastReliableResetNs=0) must NOT hydrate a false 0% anchor
	// that triggers a bogus +100% provisional rollover on the next poll.
	stCrash, err := decisions.OpenStore(t.TempDir())
	noErr(t, err, "OpenStore crash")
	t.Cleanup(func() { _ = stCrash.Close() })
	_, err = stCrash.RecordQuotaCycleSummaryIdempotent(ctx, decisions.QuotaCycleSummary{
		BucketID: synthBucketProNext, Family: "google", ScopeKey: "scope-crash",
		CycleStartNs: t0.UnixNano(), CycleEndNs: resetAt.UnixNano(),
		PrevResetAtNs: resetAt.UnixNano(), ObservedRolloverNs: resetAt.Add(time.Minute).UnixNano(),
		EvidenceSource: "anchor_advance", Confidence: "confirmed",
		ExpiredUnusedPct: 20, ResetToPct: 100, CreatedAtNs: resetAt.Add(time.Minute).UnixNano(),
	})
	noErr(t, err, "seed closed-only cursor")
	bcCrash := NewBucketQuotaController(64)
	bcCrash.SetClockForTests(func() time.Time { return resetAt.Add(5 * time.Minute) })
	bcCrash.SetTelemetryScopeKey("scope-crash")
	bcCrash.SetTelemetryStore(stCrash)
	t.Cleanup(bcCrash.CloseTelemetry)
	bcCrash.UpdateFromModels([]lsclient.ModelInfo{
		{ModelEnum: synthCodeProNext, Label: "Gemini Pro Next", BucketID: synthBucketProNext, QuotaKnown: true, QuotaPct: 95.0},
	})
	noErr(t, bcCrash.FlushTelemetry(ctx), "FlushTelemetry crash recovery")
	crashCycles, err := stCrash.ListQuotaCycleSummaries(ctx, decisions.QuotaCycleFilter{BucketID: synthBucketProNext})
	noErr(t, err, "ListQuotaCycleSummaries crash")
	wantEq(t, len(crashCycles), 1, "closed-only cursor must not trigger false provisional rollover on restart")

	// Out-of-order regressed observation must not overwrite reliableAnchor or arm stale resetAt callbacks.
	var staleResetArmed int
	bcReg := NewBucketQuotaController(64)
	curReg := t0.Add(30 * time.Minute)
	bcReg.SetClockForTests(func() time.Time { return curReg })
	bcReg.SetQuotaResetCallbacks(func(string, time.Time) { staleResetArmed++ }, nil)
	push(bcReg, t0.Add(30*time.Minute), 70.0, 70.0, 70.0, nextReset, nextReset, nextReset)
	armedBefore := staleResetArmed
	// Push an older observation with an earlier resetAt; must be ignored cleanly.
	curReg = t0.Add(10 * time.Minute)
	push(bcReg, t0.Add(10*time.Minute), 40.0, 40.0, 40.0, resetAt, resetAt, resetAt)
	wantEq(t, staleResetArmed, armedBefore, "regressed observation must not arm stale OnResetAt")
	knownResets := bcReg.KnownQuotaResetTimes(t0)
	wantTrue(t, knownResets[synthBucketProNext].Equal(nextReset), "regressed observation must not rewind known resetAt")
}

func TestQuotaTelemetry_Record429AndHealthCounters(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	st, err := decisions.OpenStore(t.TempDir())
	noErr(t, err, "OpenStore")

	now := time.Date(2026, 12, 22, 14, 0, 0, 0, time.UTC)
	bc := NewBucketQuotaController(16)
	bc.SetClockForTests(func() time.Time { return now })
	bc.SetTelemetryStore(st)
	t.Cleanup(bc.CloseTelemetry)

	bc.UpdateFromModels(makeCatalogWith(now, map[string]float64{
		synthBucketProNext: 42.5,
		synthBucket3P:      18.0,
	}))

	// 1. RecordBucket429 and contextual Record429 emit jev_quota_429_events.
	wantEq(t, bc.RecordBucket429(synthBucketProNext), 1, "bucket 429 count")
	wantEq(t, bc.Record429(synthBucket3P, "anthropic", "swm-429", "t4b", "v-1", "opus-low"), 1, "contextual 429 count")
	noErr(t, bc.FlushTelemetry(ctx), "FlushTelemetry 429s")

	// Standalone FamilyQuotaController.Record429 also emits when telemetry store is attached.
	fc := NewFamilyQuotaController(16)
	fc.SetTelemetryStore(st)
	t.Cleanup(fc.CloseTelemetry)
	fc.Record429("google")
	noErr(t, fc.FlushTelemetry(ctx), "FlushTelemetry family 429")

	evs, err := st.ListQuota429Events(ctx, decisions.Quota429Filter{})
	noErr(t, err, "ListQuota429Events")
	wantEq(t, len(evs), 3, "three 429 events persisted")

	evs3P, err := st.ListQuota429Events(ctx, decisions.Quota429Filter{BucketID: synthBucket3P})
	noErr(t, err, "ListQuota429Events 3p")
	wantEq(t, len(evs3P), 1, "one 3p 429 event")
	wantEq(t, evs3P[0].SwarmID, "swm-429", "429 swarm_id")
	wantEq(t, evs3P[0].TaskName, "t4b", "429 task_name")
	wantEq(t, evs3P[0].MemberName, "v-1", "429 member_name")
	wantEq(t, evs3P[0].ModelID, "opus-low", "429 model_id")
	wantTrue(t, math.Abs(evs3P[0].BucketPct-18.0) < 1e-6, "429 bucket_pct=%v", evs3P[0].BucketPct)

	hOK := bc.QuotaTelemetryHealth()
	wantTrue(t, hOK.StoreAttached && hOK.WorkerRunning && hOK.QueueCapacity == telemetryQueueCap, "health ok=%+v", hOK)
	wantEq(t, hOK.QueueDrops, uint64(0), "initial drops")
	wantEq(t, hOK.StoreWriteErrors, uint64(0), "initial write errors")

	// 2. Closed store write error increments StoreWriteErrors in QuotaTelemetryHealth().
	noErr(t, st.Close(), "close store to force write error")
	bc.RecordQuota429Event(decisions.Quota429Event{BucketID: synthBucketProNext, Family: "google", CreatedAtNs: now.UnixNano()})
	noErr(t, bc.FlushTelemetry(ctx), "flush after store close")
	hErr := bc.QuotaTelemetryHealth()
	wantTrue(t, hErr.StoreWriteErrors >= 1, "expected StoreWriteErrors >= 1, got %+v", hErr)

	// 3. Queue overflow increments QueueDrops in QuotaTelemetryHealth().
	tr := newQuotaTelemetryTracker()
	blockedWorker := &telemetryAsyncWorker{
		tracker: tr,
		events:  make(chan telemetryAsyncEvent, 1),
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
	blockedWorker.enqueue(telemetryAsyncEvent{kind: telemetryEv429})
	blockedWorker.enqueue(telemetryAsyncEvent{kind: telemetryEv429}) // drops because buffer=1 is full
	wantEq(t, tr.health().QueueDrops, uint64(1), "queue overflow drop count")
}

func TestQuotaBurnAttribution_NativeUnitsPendingVsExecutingAndInvalidity(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	st, err := decisions.OpenStore(t.TempDir())
	noErr(t, err, "OpenStore")
	t.Cleanup(func() { _ = st.Close() })

	h, _, _ := newTaperTestHarness(t, nil)
	h.mgr.bucketCtrl.SetTelemetryStore(st)
	t.Cleanup(h.mgr.bucketCtrl.CloseTelemetry)

	f := h.initSwarm("conv-coord-calls", "Calls Burn", "Native calls unit attribution", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
	})
	wExec := f.spawn("w-exec", RoleWorker, "pro-next", func(r *SpawnMemberRequest) { r.StartParked = false })
	wPend := f.spawn("w-pend", RoleWorker, "pro-next", func(r *SpawnMemberRequest) { r.StartParked = true })

	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, wExec.Name, func(m *MemberRecord) {
		m.BucketID = synthBucketProNext
		m.ModelEnum = synthCodeProNext
		m.State = MemberStateWorking
		m.WaitingExplicit = false
	})
	mutateMemberForTest(ls, wPend.Name, func(m *MemberRecord) {
		m.BucketID = synthBucketProNext
		m.ModelEnum = synthCodeProNext
		m.State = MemberStateWaiting
		m.WaitingExplicit = true
	})
	mutateMemberForTest(ls, RoleCoordinator, func(m *MemberRecord) {
		m.BucketID = synthBucketFlashNext // different bucket
	})
	ls.mu.Unlock()

	// 1. First tick with non-zero cumulative calls and NO prior baseline must NOT assume zero:
	// exclude unknown delta, reduce coverage, mark missing_usage_counters, suppress external, and save baseline=10.
	h.mgr.usageTracker.ApplyMonotonicUsage(wExec.ConversationID, lsclient.TokenUsage{InputTokens: 1000, OutputTokens: 200, ModelCalls: 10})
	tickInit, err := h.mgr.SampleQuotaBurnAttribution(ctx, synthBucketProNext, 99.5, -0.5, 0)
	noErr(t, err, "SampleQuotaBurnAttribution unbaselined first tick")
	wantEq(t, tickInit.Unit, "calls", "calls unit")
	wantEq(t, tickInit.KnownLocalDelta, 0.0, "missing prior baseline must not charge 10 cumulative calls")
	wantEq(t, tickInit.InvalidityReason, "missing_usage_counters", "missing prior baseline invalidity")
	wantEq(t, tickInit.UnattributedExternalDelta, 0.0, "missing prior baseline must suppress external")
	wantTrue(t, math.Abs(tickInit.CoveragePct-50.0) < 1e-6, "only idle pending covered: %v", tickInit.CoveragePct)

	// 2. Subsequent tick after baseline (10 -> 25 = +15 calls; observed -1.0% of 5000 = 50 calls).
	h.mgr.usageTracker.ApplyMonotonicUsage(wExec.ConversationID, lsclient.TokenUsage{InputTokens: 2500, OutputTokens: 500, ModelCalls: 25})
	tick1, err := h.mgr.SampleQuotaBurnAttribution(ctx, synthBucketProNext, 98.5, -1.0, 0)
	noErr(t, err, "SampleQuotaBurnAttribution calls")
	wantEq(t, tick1.Unit, "calls", "calls unit")
	wantEq(t, tick1.ExecutingMembers, 1, "1 executing member")
	wantEq(t, tick1.PendingMembers, 1, "1 pending member")
	wantTrue(t, math.Abs(tick1.KnownLocalDelta-15.0) < 1e-6, "known local calls=%v", tick1.KnownLocalDelta)
	wantTrue(t, math.Abs(tick1.SignedResidual-35.0) < 1e-6, "signed residual calls=%v", tick1.SignedResidual)
	wantTrue(t, math.Abs(tick1.UnattributedExternalDelta-35.0) < 1e-6, "valid residual attributed external=%v", tick1.UnattributedExternalDelta)
	wantTrue(t, math.Abs(tick1.CoveragePct-100.0) < 1e-6, "full coverage=%v", tick1.CoveragePct)
	wantEq(t, tick1.InvalidityReason, "", "valid tick has empty invalidity_reason")

	// 3. Upward/reset delta must mark reset_or_upward_delta and NOT label residual external.
	tickUp, err := h.mgr.SampleQuotaBurnAttribution(ctx, synthBucketProNext, 100.0, +10.0, 0)
	noErr(t, err, "SampleQuotaBurnAttribution upward")
	wantEq(t, tickUp.InvalidityReason, "reset_or_upward_delta", "upward delta invalidity_reason")
	wantEq(t, tickUp.UnattributedExternalDelta, 0.0, "upward delta must not label external")

	// 4. Remote Comlink member on the bucket marks remote_gap, reduces coverage, and suppresses external.
	ls.mu.Lock()
	mutateMemberForTest(ls, wPend.Name, func(m *MemberRecord) {
		m.Transport = TransportComlink
	})
	ls.mu.Unlock()
	tickRemote, err := h.mgr.SampleQuotaBurnAttribution(ctx, synthBucketProNext, 98.0, -1.0, 0)
	noErr(t, err, "SampleQuotaBurnAttribution remote_gap")
	wantEq(t, tickRemote.InvalidityReason, "remote_gap", "remote member marks remote_gap")
	wantEq(t, tickRemote.UnattributedExternalDelta, 0.0, "remote_gap must not label external")
	wantTrue(t, math.Abs(tickRemote.CoveragePct-50.0) < 1e-6, "remote reduces coverage=%v", tickRemote.CoveragePct)
	wantTrue(t, tickRemote.SignedResidual > 0, "signed_residual preserved=%v", tickRemote.SignedResidual)

	// 5. Mixed-coverage calls regression: two executing workers A (10->11) & B (absent), observed 5 calls
	// MUST report 50% coverage, missing_usage_counters, and 0 external (never 100% coverage & 4 external).
	t.Run("mixed_coverage_calls_and_wtu", func(t *testing.T) {
		hm, _, _ := newTaperTestHarness(t, nil)
		hm.mgr.bucketCtrl.SetTelemetryStore(st)
		t.Cleanup(hm.mgr.bucketCtrl.CloseTelemetry)
		fm := hm.initSwarm("conv-coord-mix", "Mixed Coverage", "Per-conv snapshot and unit counter checks", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.AutoSettle = false
			r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
		})
		wA := fm.spawn("w-a", RoleWorker, "pro-next", func(r *SpawnMemberRequest) { r.StartParked = false })
		wB := fm.spawn("w-b", RoleWorker, "pro-next", func(r *SpawnMemberRequest) { r.StartParked = false })
		lsm := fm.live()
		lsm.mu.Lock()
		for _, nm := range []string{wA.Name, wB.Name} {
			mutateMemberForTest(lsm, nm, func(m *MemberRecord) {
				m.BucketID = synthBucketProNext
				m.ModelEnum = synthCodeProNext
				m.State = MemberStateWorking
				m.WaitingExplicit = false
			})
		}
		mutateMemberForTest(lsm, RoleCoordinator, func(m *MemberRecord) { m.BucketID = synthBucketFlashNext })
		lsm.mu.Unlock()

		// Prime A at 10 calls; B remains absent from UsageTracker.
		hm.mgr.usageTracker.ApplyMonotonicUsage(wA.ConversationID, lsclient.TokenUsage{InputTokens: 1000, OutputTokens: 100, ModelCalls: 10})
		_, err := hm.mgr.SampleQuotaBurnAttribution(ctx, synthBucketProNext, 99.9, -0.1, 0)
		noErr(t, err, "prime calls mixed")

		// A advances 10 -> 11 calls; B still absent; observed -0.1% of 5000 = 5 calls.
		hm.mgr.usageTracker.ApplyMonotonicUsage(wA.ConversationID, lsclient.TokenUsage{InputTokens: 1100, OutputTokens: 120, ModelCalls: 11})
		tickCallsMix, err := hm.mgr.SampleQuotaBurnAttribution(ctx, synthBucketProNext, 99.8, -0.1, 0)
		noErr(t, err, "mixed calls tick")
		wantEq(t, tickCallsMix.ExecutingMembers, 2, "2 executing members")
		wantTrue(t, math.Abs(tickCallsMix.KnownLocalDelta-1.0) < 1e-6, "A local delta=1, got %v", tickCallsMix.KnownLocalDelta)
		wantTrue(t, math.Abs(tickCallsMix.SignedResidual-4.0) < 1e-6, "signed residual=4, got %v", tickCallsMix.SignedResidual)
		wantTrue(t, math.Abs(tickCallsMix.CoveragePct-50.0) < 1e-6, "mixed coverage must be 50%%, got %v", tickCallsMix.CoveragePct)
		wantEq(t, tickCallsMix.InvalidityReason, "missing_usage_counters", "absent executing B marks missing_usage_counters")
		wantEq(t, tickCallsMix.UnattributedExternalDelta, 0.0, "absent executing B suppresses external attribution")

		// Now give B token-only usage (ModelCalls=0) on a calls bucket -> still missing_usage_counters & 50% coverage.
		hm.mgr.usageTracker.ApplyMonotonicUsage(wB.ConversationID, lsclient.TokenUsage{InputTokens: 500, OutputTokens: 100, ModelCalls: 0})
		hm.mgr.usageTracker.ApplyMonotonicUsage(wA.ConversationID, lsclient.TokenUsage{InputTokens: 1200, OutputTokens: 140, ModelCalls: 12})
		tickCallsTokenOnly, err := hm.mgr.SampleQuotaBurnAttribution(ctx, synthBucketProNext, 99.7, -0.1, 0)
		noErr(t, err, "token-only B on calls bucket")
		wantTrue(t, math.Abs(tickCallsTokenOnly.CoveragePct-50.0) < 1e-6, "token-only B coverage=50%%, got %v", tickCallsTokenOnly.CoveragePct)
		wantEq(t, tickCallsTokenOnly.InvalidityReason, "missing_usage_counters", "token-only B on calls bucket invalid")
		wantEq(t, tickCallsTokenOnly.UnattributedExternalDelta, 0.0, "token-only B suppresses external")

		// WTU bucket mixed coverage: two executing workers C (1000->1500 tokens) & D (absent, then calls-only).
		wC := fm.spawn("w-c", RoleWorker, "opus-high", func(r *SpawnMemberRequest) { r.StartParked = false })
		wD := fm.spawn("w-d", RoleWorker, "opus-high", func(r *SpawnMemberRequest) { r.StartParked = false })
		lsm.mu.Lock()
		for _, nm := range []string{wC.Name, wD.Name} {
			mutateMemberForTest(lsm, nm, func(m *MemberRecord) {
				m.BucketID = synthBucket3P
				m.ModelEnum = synthCodeOpusHigh
				m.ModelLabel = "Claude Opus (High)"
				m.State = MemberStateWorking
				m.WaitingExplicit = false
			})
		}
		lsm.mu.Unlock()

		hm.mgr.usageTracker.ApplyMonotonicUsage(wC.ConversationID, lsclient.TokenUsage{InputTokens: 800, OutputTokens: 200})
		_, err = hm.mgr.SampleQuotaBurnAttribution(ctx, synthBucket3P, 80.0, -1.0, 500.0)
		noErr(t, err, "prime wtu mixed")

		hm.mgr.usageTracker.ApplyMonotonicUsage(wC.ConversationID, lsclient.TokenUsage{InputTokens: 1200, OutputTokens: 300}) // +500 WTU
		tickWTUMix, err := hm.mgr.SampleQuotaBurnAttribution(ctx, synthBucket3P, 78.0, -2.0, 1200.0)
		noErr(t, err, "mixed wtu absent D")
		wantEq(t, tickWTUMix.Unit, "WTU", "wtu unit")
		wantTrue(t, math.Abs(tickWTUMix.KnownLocalDelta-500.0) < 1e-6, "C wtu delta=500, got %v", tickWTUMix.KnownLocalDelta)
		wantTrue(t, math.Abs(tickWTUMix.SignedResidual-700.0) < 1e-6, "wtu signed residual=700, got %v", tickWTUMix.SignedResidual)
		wantTrue(t, math.Abs(tickWTUMix.CoveragePct-50.0) < 1e-6, "wtu mixed coverage=50%%, got %v", tickWTUMix.CoveragePct)
		wantEq(t, tickWTUMix.InvalidityReason, "missing_usage_counters", "absent executing D marks missing_usage_counters on WTU")
		wantEq(t, tickWTUMix.UnattributedExternalDelta, 0.0, "absent executing D suppresses WTU external")

		// Calls-only snapshot on D (ModelCalls>0, tokens=0) on a WTU bucket -> still missing_usage_counters & 50%.
		hm.mgr.usageTracker.ApplyMonotonicUsage(wD.ConversationID, lsclient.TokenUsage{ModelCalls: 3})
		hm.mgr.usageTracker.ApplyMonotonicUsage(wC.ConversationID, lsclient.TokenUsage{InputTokens: 1400, OutputTokens: 300}) // +200 WTU
		tickWTUCallsOnly, err := hm.mgr.SampleQuotaBurnAttribution(ctx, synthBucket3P, 77.0, -1.0, 500.0)
		noErr(t, err, "calls-only D on WTU bucket")
		wantTrue(t, math.Abs(tickWTUCallsOnly.CoveragePct-50.0) < 1e-6, "calls-only D coverage=50%%, got %v", tickWTUCallsOnly.CoveragePct)
		wantEq(t, tickWTUCallsOnly.InvalidityReason, "missing_usage_counters", "calls-only D invalid on WTU")
		wantEq(t, tickWTUCallsOnly.UnattributedExternalDelta, 0.0, "calls-only D suppresses external")
	})

	// 6. Bucket-switch regression: moving a conversation across buckets with cumulative 30 calls
	// MUST NOT re-charge 30 calls (both when previously sampled on old bucket and when never sampled before),
	// and an ambiguous counter increase across a bucket switch must exclude the delta & suppress external.
	t.Run("bucket_switch_never_recharges_cumulative_calls", func(t *testing.T) {
		hb, _, _ := newTaperTestHarness(t, nil)
		hb.mgr.bucketCtrl.SetTelemetryStore(st)
		t.Cleanup(hb.mgr.bucketCtrl.CloseTelemetry)
		fb := hb.initSwarm("conv-coord-bsw", "Bucket Switch", "Prevent cumulative recharge across bucket moves", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.AutoSettle = false
			r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
		})
		wMove := fb.spawn("w-move", RoleWorker, "flash-next", func(r *SpawnMemberRequest) { r.StartParked = false })
		lsb := fb.live()
		lsb.mu.Lock()
		mutateMemberForTest(lsb, wMove.Name, func(m *MemberRecord) {
			m.BucketID = synthBucketFlashNext
			m.ModelEnum = synthCodeFlashNext
			m.State = MemberStateWorking
			m.WaitingExplicit = false
		})
		mutateMemberForTest(lsb, RoleCoordinator, func(m *MemberRecord) { m.BucketID = synthBucket3P })
		lsb.mu.Unlock()

		// Case A: sampled on FlashNext at 30 calls -> moves to ProNext with unchanged 30 calls.
		hb.mgr.usageTracker.ApplyMonotonicUsage(wMove.ConversationID, lsclient.TokenUsage{InputTokens: 3000, OutputTokens: 300, ModelCalls: 30})
		_, err := hb.mgr.SampleQuotaBurnAttribution(ctx, synthBucketFlashNext, 95.0, -0.5, 0)
		noErr(t, err, "prime FlashNext baseline=30")

		lsb.mu.Lock()
		mutateMemberForTest(lsb, wMove.Name, func(m *MemberRecord) {
			m.BucketID = synthBucketProNext
			m.ModelEnum = synthCodeProNext
		})
		lsb.mu.Unlock()
		tickUnchanged, err := hb.mgr.SampleQuotaBurnAttribution(ctx, synthBucketProNext, 99.8, -0.2, 0) // observed 10 calls
		noErr(t, err, "moved to ProNext unchanged 30")
		wantEq(t, tickUnchanged.KnownLocalDelta, 0.0, "unchanged 30 cumulative calls after bucket switch must charge 0, not 30")
		wantTrue(t, math.Abs(tickUnchanged.CoveragePct-100.0) < 1e-6, "unchanged bucket switch coverage=100%%, got %v", tickUnchanged.CoveragePct)
		wantEq(t, tickUnchanged.InvalidityReason, "", "unchanged bucket switch valid")

		// Case B: moves back to FlashNext while calls increased 30 -> 34 across the switch (unknown split).
		hb.mgr.usageTracker.ApplyMonotonicUsage(wMove.ConversationID, lsclient.TokenUsage{InputTokens: 3400, OutputTokens: 340, ModelCalls: 34})
		lsb.mu.Lock()
		mutateMemberForTest(lsb, wMove.Name, func(m *MemberRecord) {
			m.BucketID = synthBucketFlashNext
			m.ModelEnum = synthCodeFlashNext
		})
		lsb.mu.Unlock()
		tickCrossInc, err := hb.mgr.SampleQuotaBurnAttribution(ctx, synthBucketFlashNext, 94.0, -0.1, 0)
		noErr(t, err, "moved with cross-bucket increase")
		wantEq(t, tickCrossInc.KnownLocalDelta, 0.0, "ambiguous cross-bucket delta excluded")
		wantTrue(t, math.Abs(tickCrossInc.CoveragePct-0.0) < 1e-6, "ambiguous switch reduces coverage=0%%, got %v", tickCrossInc.CoveragePct)
		wantEq(t, tickCrossInc.InvalidityReason, "bucket_switch_gap", "ambiguous switch invalidity")
		wantEq(t, tickCrossInc.UnattributedExternalDelta, 0.0, "ambiguous switch suppresses external")

		// Next tick on FlashNext (34 -> 36) cleanly attributes +2 calls.
		hb.mgr.usageTracker.ApplyMonotonicUsage(wMove.ConversationID, lsclient.TokenUsage{InputTokens: 3600, OutputTokens: 360, ModelCalls: 36})
		tickRecovered, err := hb.mgr.SampleQuotaBurnAttribution(ctx, synthBucketFlashNext, 93.9, -0.1, 0) // -0.1% of 10000 = 10 calls
		noErr(t, err, "post-switch recovered tick")
		wantTrue(t, math.Abs(tickRecovered.KnownLocalDelta-2.0) < 1e-6, "post-switch delta=2, got %v", tickRecovered.KnownLocalDelta)
		wantTrue(t, math.Abs(tickRecovered.CoveragePct-100.0) < 1e-6, "post-switch coverage=100%%, got %v", tickRecovered.CoveragePct)
		wantEq(t, tickRecovered.InvalidityReason, "", "post-switch valid")

		// Case C: brand-new unseen conversation arrives on ProNext with 30 cumulative calls from unsampled bucket.
		wUnsampled := fb.spawn("w-unsampled", RoleWorker, "pro-next", func(r *SpawnMemberRequest) { r.StartParked = false })
		lsb.mu.Lock()
		mutateMemberForTest(lsb, wUnsampled.Name, func(m *MemberRecord) {
			m.BucketID = synthBucketProNext
			m.ModelEnum = synthCodeProNext
			m.State = MemberStateWorking
			m.WaitingExplicit = false
		})
		lsb.mu.Unlock()
		hb.mgr.usageTracker.ApplyMonotonicUsage(wUnsampled.ConversationID, lsclient.TokenUsage{InputTokens: 3000, OutputTokens: 300, ModelCalls: 30})
		tickUnsampled, err := hb.mgr.SampleQuotaBurnAttribution(ctx, synthBucketProNext, 99.6, -0.2, 0)
		noErr(t, err, "unsampled 30 calls on ProNext")
		wantEq(t, tickUnsampled.KnownLocalDelta, 0.0, "unsampled conversation must not charge 30 cumulative calls")
		wantEq(t, tickUnsampled.CoveragePct, 0.0, "unsampled conversation reduces coverage to 0%%")
		wantEq(t, tickUnsampled.InvalidityReason, "missing_usage_counters", "unsampled baseline invalidity")
		wantEq(t, tickUnsampled.UnattributedExternalDelta, 0.0, "unsampled baseline suppresses external")

		// Next tick on ProNext (30 -> 32) cleanly attributes +2 calls.
		hb.mgr.usageTracker.ApplyMonotonicUsage(wUnsampled.ConversationID, lsclient.TokenUsage{InputTokens: 3200, OutputTokens: 320, ModelCalls: 32})
		tickUnsampledNext, err := hb.mgr.SampleQuotaBurnAttribution(ctx, synthBucketProNext, 99.4, -0.2, 0) // -0.2% of 5000 = 10 calls
		noErr(t, err, "unsampled recovered tick")
		wantTrue(t, math.Abs(tickUnsampledNext.KnownLocalDelta-2.0) < 1e-6, "recovered delta=2, got %v", tickUnsampledNext.KnownLocalDelta)
		wantTrue(t, math.Abs(tickUnsampledNext.SignedResidual-8.0) < 1e-6, "recovered residual=8, got %v", tickUnsampledNext.SignedResidual)
		wantTrue(t, math.Abs(tickUnsampledNext.UnattributedExternalDelta-8.0) < 1e-6, "recovered external=8, got %v", tickUnsampledNext.UnattributedExternalDelta)
		wantEq(t, tickUnsampledNext.InvalidityReason, "", "recovered valid")
	})

	// 7. Snapshot-loss gap recovery (10 -> absent -> 15 for calls, 1000 -> absent -> 1500 for WTU)
	// must invalidate the stale baseline during the absent tick and never charge the gap jump on recovery.
	t.Run("snapshot_loss_invalidates_baseline_calls_and_wtu", func(t *testing.T) {
		hg, _, _ := newTaperTestHarness(t, nil)
		hg.mgr.bucketCtrl.SetTelemetryStore(st)
		t.Cleanup(hg.mgr.bucketCtrl.CloseTelemetry)
		fg := hg.initSwarm("conv-coord-gap", "Snapshot Loss", "Invalidate baseline on UsageTracker eviction", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.AutoSettle = false
			r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
		})
		wCalls := fg.spawn("w-gap-calls", RoleWorker, "pro-next", func(r *SpawnMemberRequest) { r.StartParked = false })
		wWTU := fg.spawn("w-gap-wtu", RoleWorker, "opus-high", func(r *SpawnMemberRequest) { r.StartParked = false })
		lsg := fg.live()
		lsg.mu.Lock()
		mutateMemberForTest(lsg, wCalls.Name, func(m *MemberRecord) {
			m.BucketID = synthBucketProNext
			m.ModelEnum = synthCodeProNext
			m.State = MemberStateWorking
			m.WaitingExplicit = false
		})
		mutateMemberForTest(lsg, wWTU.Name, func(m *MemberRecord) {
			m.BucketID = synthBucket3P
			m.ModelEnum = synthCodeOpusHigh
			m.ModelLabel = "Claude Opus (High)"
			m.State = MemberStateWorking
			m.WaitingExplicit = false
		})
		mutateMemberForTest(lsg, RoleCoordinator, func(m *MemberRecord) { m.BucketID = synthBucketFlashNext })
		lsg.mu.Unlock()

		dropConvSnap := func(convID string) {
			hg.mgr.usageTracker.mu.Lock()
			delete(hg.mgr.usageTracker.cache, "conv:"+convID)
			hg.mgr.usageTracker.mu.Unlock()
		}

		// Calls unit: 10 -> absent -> 15 -> 17.
		hg.mgr.usageTracker.ApplyMonotonicUsage(wCalls.ConversationID, lsclient.TokenUsage{InputTokens: 1000, OutputTokens: 200, ModelCalls: 10})
		_, err := hg.mgr.SampleQuotaBurnAttribution(ctx, synthBucketProNext, 99.0, 0, 0)
		noErr(t, err, "calls prime 10")

		dropConvSnap(wCalls.ConversationID)
		tAbsentCalls, err := hg.mgr.SampleQuotaBurnAttribution(ctx, synthBucketProNext, 98.8, -0.2, 0)
		noErr(t, err, "calls absent tick")
		wantEq(t, tAbsentCalls.KnownLocalDelta, 0.0, "calls absent local=0")
		wantEq(t, tAbsentCalls.CoveragePct, 0.0, "calls absent coverage=0%%")
		wantEq(t, tAbsentCalls.InvalidityReason, "missing_usage_counters", "calls absent invalidity")
		wantEq(t, tAbsentCalls.UnattributedExternalDelta, 0.0, "calls absent external=0")

		hg.mgr.usageTracker.ApplyMonotonicUsage(wCalls.ConversationID, lsclient.TokenUsage{InputTokens: 1500, OutputTokens: 300, ModelCalls: 15})
		tRecoverCalls, err := hg.mgr.SampleQuotaBurnAttribution(ctx, synthBucketProNext, 98.6, -0.2, 0)
		noErr(t, err, "calls recover at 15")
		wantEq(t, tRecoverCalls.KnownLocalDelta, 0.0, "calls recovery after absent must not charge 15-10=5 or 15")
		wantEq(t, tRecoverCalls.CoveragePct, 0.0, "calls recovery tick coverage=0%%")
		wantEq(t, tRecoverCalls.InvalidityReason, "missing_usage_counters", "calls recovery invalidity")
		wantEq(t, tRecoverCalls.UnattributedExternalDelta, 0.0, "calls recovery suppresses external")

		hg.mgr.usageTracker.ApplyMonotonicUsage(wCalls.ConversationID, lsclient.TokenUsage{InputTokens: 1700, OutputTokens: 340, ModelCalls: 17})
		tSteadyCalls, err := hg.mgr.SampleQuotaBurnAttribution(ctx, synthBucketProNext, 98.4, -0.2, 0) // -0.2% of 5000 = 10 calls
		noErr(t, err, "calls post-recovery 15->17")
		wantTrue(t, math.Abs(tSteadyCalls.KnownLocalDelta-2.0) < 1e-6, "calls post-recovery delta=2, got %v", tSteadyCalls.KnownLocalDelta)
		wantTrue(t, math.Abs(tSteadyCalls.SignedResidual-8.0) < 1e-6, "calls post-recovery residual=8, got %v", tSteadyCalls.SignedResidual)
		wantTrue(t, math.Abs(tSteadyCalls.UnattributedExternalDelta-8.0) < 1e-6, "calls post-recovery external=8, got %v", tSteadyCalls.UnattributedExternalDelta)
		wantEq(t, tSteadyCalls.InvalidityReason, "", "calls post-recovery valid")

		// WTU unit: 1000 -> absent -> 1500 -> 1800.
		hg.mgr.usageTracker.ApplyMonotonicUsage(wWTU.ConversationID, lsclient.TokenUsage{InputTokens: 800, OutputTokens: 200})
		_, err = hg.mgr.SampleQuotaBurnAttribution(ctx, synthBucket3P, 80.0, 0, 0)
		noErr(t, err, "wtu prime 1000")

		dropConvSnap(wWTU.ConversationID)
		tAbsentWTU, err := hg.mgr.SampleQuotaBurnAttribution(ctx, synthBucket3P, 79.0, -1.0, 600.0)
		noErr(t, err, "wtu absent tick")
		wantEq(t, tAbsentWTU.KnownLocalDelta, 0.0, "wtu absent local=0")
		wantEq(t, tAbsentWTU.CoveragePct, 0.0, "wtu absent coverage=0%%")
		wantEq(t, tAbsentWTU.InvalidityReason, "missing_usage_counters", "wtu absent invalidity")
		wantEq(t, tAbsentWTU.UnattributedExternalDelta, 0.0, "wtu absent external=0")

		hg.mgr.usageTracker.ApplyMonotonicUsage(wWTU.ConversationID, lsclient.TokenUsage{InputTokens: 1200, OutputTokens: 300})
		tRecoverWTU, err := hg.mgr.SampleQuotaBurnAttribution(ctx, synthBucket3P, 78.0, -1.0, 600.0)
		noErr(t, err, "wtu recover at 1500")
		wantEq(t, tRecoverWTU.KnownLocalDelta, 0.0, "wtu recovery after absent must not charge 1500-1000=500 or 1500")
		wantEq(t, tRecoverWTU.CoveragePct, 0.0, "wtu recovery tick coverage=0%%")
		wantEq(t, tRecoverWTU.InvalidityReason, "missing_usage_counters", "wtu recovery invalidity")
		wantEq(t, tRecoverWTU.UnattributedExternalDelta, 0.0, "wtu recovery suppresses external")

		hg.mgr.usageTracker.ApplyMonotonicUsage(wWTU.ConversationID, lsclient.TokenUsage{InputTokens: 1400, OutputTokens: 400}) // +300 WTU
		tSteadyWTU, err := hg.mgr.SampleQuotaBurnAttribution(ctx, synthBucket3P, 77.0, -1.0, 600.0)
		noErr(t, err, "wtu post-recovery 1500->1800")
		wantTrue(t, math.Abs(tSteadyWTU.KnownLocalDelta-300.0) < 1e-6, "wtu post-recovery delta=300, got %v", tSteadyWTU.KnownLocalDelta)
		wantTrue(t, math.Abs(tSteadyWTU.SignedResidual-300.0) < 1e-6, "wtu post-recovery residual=300, got %v", tSteadyWTU.SignedResidual)
		wantTrue(t, math.Abs(tSteadyWTU.UnattributedExternalDelta-300.0) < 1e-6, "wtu post-recovery external=300, got %v", tSteadyWTU.UnattributedExternalDelta)
		wantEq(t, tSteadyWTU.InvalidityReason, "", "wtu post-recovery valid")
	})

	// 8. Concurrent reordered tick serialization (calls: 10 -> A@11 paused -> B@12 -> C@12,
	// WTU: 1000 -> A@1100 paused -> B@1200 -> C@1200): burnSampleMu prevents out-of-order
	// baseline overwrite, counter_reset false positives, and double-crediting.
	t.Run("concurrent_ticks_serialized_calls_and_wtu", func(t *testing.T) {
		runConcurrentCase := func(t *testing.T, unitCase string) {
			t.Helper()
			hc, _, _ := newTaperTestHarness(t, nil)
			hc.mgr.bucketCtrl.SetTelemetryStore(st)
			t.Cleanup(hc.mgr.bucketCtrl.CloseTelemetry)
			fc := hc.initSwarm("conv-coord-ser-"+unitCase, "Serialized Ticks "+unitCase, "Serialize sampling through commit", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.AutoSettle = false
				r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
			})
			bucketID := synthBucketProNext
			alias, enumCode, label := "pro-next", synthCodeProNext, "Gemini Pro Next"
			var uBase, uStep1, uStep2 lsclient.TokenUsage
			var pctBase, pctStep, obsWTU float64
			var wantStep float64
			if unitCase == "WTU" {
				bucketID, alias, enumCode, label = synthBucket3P, "opus-high", synthCodeOpusHigh, "Claude Opus (High)"
				uBase = lsclient.TokenUsage{InputTokens: 800, OutputTokens: 200}
				uStep1 = lsclient.TokenUsage{InputTokens: 900, OutputTokens: 200}  // +100 WTU
				uStep2 = lsclient.TokenUsage{InputTokens: 1000, OutputTokens: 200} // +100 WTU
				pctBase, pctStep, obsWTU, wantStep = 80.0, -0.5, 100.0, 100.0
			} else {
				uBase = lsclient.TokenUsage{InputTokens: 1000, OutputTokens: 200, ModelCalls: 10}
				uStep1 = lsclient.TokenUsage{InputTokens: 1100, OutputTokens: 220, ModelCalls: 11}
				uStep2 = lsclient.TokenUsage{InputTokens: 1200, OutputTokens: 240, ModelCalls: 12}
				pctBase, pctStep, obsWTU, wantStep = 99.0, -0.02, 0.0, 1.0 // -0.02% of 5000 = 1 call
			}
			wS := fc.spawn("w-ser", RoleWorker, alias, func(r *SpawnMemberRequest) { r.StartParked = false })
			lsc := fc.live()
			lsc.mu.Lock()
			mutateMemberForTest(lsc, wS.Name, func(m *MemberRecord) {
				m.BucketID = bucketID
				m.ModelEnum = enumCode
				m.ModelLabel = label
				m.State = MemberStateWorking
				m.WaitingExplicit = false
			})
			mutateMemberForTest(lsc, RoleCoordinator, func(m *MemberRecord) { m.BucketID = synthBucketFlashNext })
			lsc.mu.Unlock()

			hc.mgr.usageTracker.ApplyMonotonicUsage(wS.ConversationID, uBase)
			_, err := hc.mgr.SampleQuotaBurnAttribution(ctx, bucketID, pctBase, 0, 0)
			noErr(t, err, unitCase+" baseline")

			hc.mgr.usageTracker.ApplyMonotonicUsage(wS.ConversationID, uStep1)
			tracker := hc.mgr.bucketCtrl.ensureTelemetry()
			aInHook := make(chan struct{})
			releaseA := make(chan struct{})
			bDone := make(chan decisions.QuotaBurnTick, 1)
			bStarted := make(chan struct{})

			tracker.mu.Lock()
			tracker.onBurnSampleAfterRead = func() {
				tracker.mu.Lock()
				tracker.onBurnSampleAfterRead = nil
				tracker.mu.Unlock()
				close(aInHook)
				<-releaseA
			}
			tracker.mu.Unlock()

			var tickA decisions.QuotaBurnTick
			var errA error
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				tickA, errA = hc.mgr.SampleQuotaBurnAttribution(ctx, bucketID, pctBase-0.1, pctStep, obsWTU)
			}()

			<-aInHook
			// While A is paused post-sample, advance usage to Step2 and launch B.
			hc.mgr.usageTracker.ApplyMonotonicUsage(wS.ConversationID, uStep2)
			wg.Add(1)
			go func() {
				defer wg.Done()
				close(bStarted)
				tb, eb := hc.mgr.SampleQuotaBurnAttribution(ctx, bucketID, pctBase-0.2, pctStep, obsWTU)
				if eb == nil {
					bDone <- tb
				}
			}()
			<-bStarted
			select {
			case tb := <-bDone:
				t.Fatalf("%s: concurrent tick B bypassed serialization while A was post-sample: %+v", unitCase, tb)
			case <-time.After(40 * time.Millisecond):
			}

			close(releaseA)
			wg.Wait()
			noErr(t, errA, unitCase+" tick A")
			tickB := <-bDone

			// Tick C samples unchanged Step2.
			tickC, err := hc.mgr.SampleQuotaBurnAttribution(ctx, bucketID, pctBase-0.2, 0, 0)
			noErr(t, err, unitCase+" tick C")

			wantEq(t, tickA.InvalidityReason, "", unitCase+" A invalidity")
			wantEq(t, tickB.InvalidityReason, "", unitCase+" B invalidity")
			wantEq(t, tickC.InvalidityReason, "", unitCase+" C invalidity")
			wantTrue(t, math.Abs(tickA.KnownLocalDelta-wantStep) < 1e-6, "%s A delta=%v want=%v", unitCase, tickA.KnownLocalDelta, wantStep)
			wantTrue(t, math.Abs(tickB.KnownLocalDelta-wantStep) < 1e-6, "%s B delta=%v want=%v", unitCase, tickB.KnownLocalDelta, wantStep)
			wantEq(t, tickC.KnownLocalDelta, 0.0, unitCase+" C unchanged must be 0")
			totalDelta := tickA.KnownLocalDelta + tickB.KnownLocalDelta + tickC.KnownLocalDelta
			wantTrue(t, math.Abs(totalDelta-2*wantStep) < 1e-6, "%s conserved total=%v want=%v", unitCase, totalDelta, 2*wantStep)
		}

		t.Run("calls", func(t *testing.T) { runConcurrentCase(t, "calls") })
		t.Run("WTU", func(t *testing.T) { runConcurrentCase(t, "WTU") })
	})
}
