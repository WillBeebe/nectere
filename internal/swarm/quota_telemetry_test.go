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

	resetAt := t0.Add(20 * time.Hour)
	pushQuotas(t0, 80.0, resetAt)
	pushQuotas(t0.Add(5*time.Minute), 70.0, resetAt)
	pushQuotas(t0.Add(15*time.Minute), 60.0, resetAt)
	// Drop into soft floor (<=4%) and freeze floor (<=15% for 3P, using 12% so both frozen and soft or 3%!).
	pushQuotas(t0.Add(30*time.Minute), 3.0, resetAt)
	pushQuotas(t0.Add(45*time.Minute), 2.0, resetAt)

	// Rolling 30m burn at t0+45m covers (15m->30m: -57% in 15m) + (30m->45m: -1% in 15m) = 58% / 0.5h = 116%/h.
	burn30m := bc.RollingBurnPctPerHr(synthBucket3P, 30*time.Minute, t0.Add(45*time.Minute))
	wantTrue(t, math.Abs(burn30m-116.0) < 1e-6, "burn30m=%.6f want 116.0", burn30m)

	// Rolling 5m burn at t0+45m covers 1/3 of (30m->45m: -1%) = (1/3)% / (5/60)h = 4%/h.
	burn5m := bc.RollingBurnPctPerHr(synthBucket3P, 5*time.Minute, t0.Add(45*time.Minute))
	wantTrue(t, math.Abs(burn5m-4.0) < 1e-6, "burn5m=%.6f want 4.0", burn5m)

	// Poll age and freeze floor check.
	curNow = t0.Add(57 * time.Minute)
	age := bc.LastQuotaPollAge(synthBucket3P, time.Time{})
	wantEq(t, age, 12*time.Minute, "poll age")
	floor, known := bc.FreezeFloorPct(synthBucket3P)
	wantTrue(t, known && floor >= 14.0, "freeze floor known=%v floor=%v", known, floor)

	// Trigger reset jump (+98% >= 15%) at t0+60m -> emits QuotaCycleSummary asynchronously.
	pushQuotas(t0.Add(60*time.Minute), 100.0, resetAt.Add(20*time.Hour))
	noErr(t, bc.FlushTelemetry(ctx), "FlushTelemetry")

	cycles, err := st.ListQuotaCycleSummaries(ctx, decisions.QuotaCycleFilter{BucketID: synthBucket3P})
	noErr(t, err, "ListQuotaCycleSummaries")
	wantEq(t, len(cycles), 1, "emitted cycle count")
	c := cycles[0]
	wantEq(t, c.Family, "anthropic", "cycle family")
	wantTrue(t, math.Abs(c.ExpiredUnusedPct-2.0) < 1e-6, "expired_unused_pct=%v", c.ExpiredUnusedPct)
	wantTrue(t, math.Abs(c.ResetToPct-100.0) < 1e-6, "reset_to_pct=%v", c.ResetToPct)
	wantTrue(t, math.Abs(c.MinutesAtOrBelowSoft-30.0) < 1e-6, "minutes_soft=%v want 30", c.MinutesAtOrBelowSoft)
	wantTrue(t, math.Abs(c.MinutesFrozen-30.0) < 1e-6, "minutes_frozen=%v want 30", c.MinutesFrozen)
	wantTrue(t, math.Abs(c.TimeToFirstFloorHr-0.5) < 1e-6, "time_to_first_floor_hr=%v want 0.5", c.TimeToFirstFloorHr)
	wantTrue(t, c.Peak5mBurnPct >= 19.0, "peak_5m_burn_pct=%v", c.Peak5mBurnPct)
	wantTrue(t, c.Peak1hBurnPct >= 78.0, "peak_1h_burn_pct=%v", c.Peak1hBurnPct)
	wantTrue(t, c.PaceAreaError > 0, "pace_area_error=%v", c.PaceAreaError)
	wantEq(t, c.SampleCount, 5, "cycle sample count")

	// Second cycle that never hits freeze floor reports TimeToFirstFloorHr = -1.
	nextReset := resetAt.Add(20 * time.Hour)
	pushQuotas(t0.Add(75*time.Minute), 70.0, nextReset)
	pushQuotas(t0.Add(90*time.Minute), 100.0, nextReset.Add(20*time.Hour))
	noErr(t, bc.FlushTelemetry(ctx), "FlushTelemetry cycle 2")
	cycles2, err := st.ListQuotaCycleSummaries(ctx, decisions.QuotaCycleFilter{BucketID: synthBucket3P})
	noErr(t, err, "ListQuotaCycleSummaries 2")
	wantEq(t, len(cycles2), 2, "two cycles")
	wantEq(t, cycles2[0].TimeToFirstFloorHr, -1.0, "unfloored cycle reports -1")

	// Verify sample ring stays bounded <= 512 and prunes > 24h samples.
	for i := range 600 {
		pushQuotas(t0.Add(100*time.Minute+time.Duration(i)*time.Minute), 99.0-float64(i%10)*0.1, nextReset.Add(48*time.Hour))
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

	h.mgr.usageTracker.ApplyMonotonicUsage(w.ConversationID, lsclient.TokenUsage{InputTokens: 600, OutputTokens: 400})     // 1000 * 1.0 = 1000
	h.mgr.usageTracker.ApplyMonotonicUsage(v.ConversationID, lsclient.TokenUsage{InputTokens: 400, OutputTokens: 100})     // 500 * 2.0 = 1000
	h.mgr.usageTracker.ApplyMonotonicUsage(coord.ConversationID, lsclient.TokenUsage{InputTokens: 200, OutputTokens: 100}) // 300 * 1.0 = 300

	tick1, err := h.mgr.SampleQuotaBurnAttribution(ctx, synthBucket3P, 75.0, -5.0, 3000.0)
	noErr(t, err, "SampleQuotaBurnAttribution 1")
	wantTrue(t, math.Abs(tick1.NectereWorkerWTUDelta-1000.0) < 1e-6, "worker delta=%v", tick1.NectereWorkerWTUDelta)
	wantTrue(t, math.Abs(tick1.NectereVerifierWTUDelta-1000.0) < 1e-6, "verifier delta=%v", tick1.NectereVerifierWTUDelta)
	wantTrue(t, math.Abs(tick1.NectereCoordinatorWTUDelta-300.0) < 1e-6, "coord delta=%v", tick1.NectereCoordinatorWTUDelta)
	wantTrue(t, math.Abs(tick1.UnattributedExternalDelta-700.0) < 1e-6, "external delta=%v", tick1.UnattributedExternalDelta)
	wantEq(t, tick1.ActiveWorkers, 1, "active workers")
	wantEq(t, tick1.ActiveVerifiers, 1, "active verifiers")
	wantEq(t, tick1.ActiveCoordinators, 1, "active coordinators")

	// Second tick computes incremental deltas since tick1.
	h.mgr.usageTracker.ApplyMonotonicUsage(w.ConversationID, lsclient.TokenUsage{InputTokens: 900, OutputTokens: 600}) // +500 -> 1500
	tick2, err := h.mgr.SampleQuotaBurnAttribution(ctx, synthBucket3P, 72.0, -3.0, 400.0)
	noErr(t, err, "SampleQuotaBurnAttribution 2")
	wantTrue(t, math.Abs(tick2.NectereWorkerWTUDelta-500.0) < 1e-6, "tick2 worker delta=%v", tick2.NectereWorkerWTUDelta)
	wantTrue(t, math.Abs(tick2.NectereVerifierWTUDelta-0.0) < 1e-6, "tick2 verifier delta=%v", tick2.NectereVerifierWTUDelta)
	wantTrue(t, math.Abs(tick2.UnattributedExternalDelta-(-100.0)) < 1e-6, "tick2 negative external=%v", tick2.UnattributedExternalDelta)

	ticks, err := st.ListQuotaBurnTicks(ctx, decisions.QuotaBurnFilter{BucketID: synthBucket3P})
	noErr(t, err, "ListQuotaBurnTicks")
	wantEq(t, len(ticks), 2, "persisted burn ticks")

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
