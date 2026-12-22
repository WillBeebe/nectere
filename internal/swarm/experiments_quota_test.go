package swarm

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestExperimentQuota_StructLayoutAndFastCache(t *testing.T) {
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
	checkLayout("expConfigCache", reflect.TypeOf(expConfigCache{}))
	checkLayout("precheckDeferredEntry", reflect.TypeOf(precheckDeferredEntry{}))
	checkLayout("precheckCaughtEntry", reflect.TypeOf(precheckCaughtEntry{}))
	checkLayout("claimTelemetrySnap", reflect.TypeOf(claimTelemetrySnap{}))
	checkLayout("expStickyPayload", reflect.TypeOf(expStickyPayload{}))
	checkLayout("expScanFariPayload", reflect.TypeOf(expScanFariPayload{}))
	checkLayout("expManagerRuntime", reflect.TypeOf(expManagerRuntime{}))
	checkLayout("deferredPrecheckWakeExtra", reflect.TypeOf(deferredPrecheckWakeExtra{}))
	checkLayout("usageSegmentRegistry", reflect.TypeOf(usageSegmentRegistry{}))
	checkLayout("experimentUsageWindow", reflect.TypeOf(experimentUsageWindow{}))
	checkLayout("experimentTaskUsage", reflect.TypeOf(experimentTaskUsage{}))
	checkLayout("usageSegmentCloseState", reflect.TypeOf(usageSegmentCloseState{}))
	checkLayout("expUsageSegmentRefresh", reflect.TypeOf(expUsageSegmentRefresh{}))
	checkLayout("expUsageSegmentPayload", reflect.TypeOf(expUsageSegmentPayload{}))
	checkLayout("expQuota429Payload", reflect.TypeOf(expQuota429Payload{}))
	checkLayout("experimentFunnelUnit", reflect.TypeOf(experimentFunnelUnit{}))
	checkLayout("experimentFunnelTracker", reflect.TypeOf(experimentFunnelTracker{}))
	checkLayout("ExperimentFunnelBreakdown", reflect.TypeOf(ExperimentFunnelBreakdown{}))
	checkLayout("ExperimentFunnelSummary", reflect.TypeOf(ExperimentFunnelSummary{}))

	ctx := context.Background()
	h, _, runner := newTaperTestHarness(t, &taperTestTransport{})
	reg := h.mgr.ExperimentRegistry()
	wantTrue(t, reg != nil, "expected ExperimentRegistry")

	// SetJevRunner must NEVER auto-seed jev_experiments.
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "initial RefreshExperimentCache")
	exps, err := reg.ListExperiments(ctx, decisions.ExperimentFilter{})
	noErr(t, err, "ListExperiments empty")
	wantEq(t, len(exps), 0, "SetJevRunner must not auto-seed jev_experiments")

	// Before flag exists in cache, IsExperimentEnabledFast fails closed.
	en, res := h.mgr.IsExperimentEnabledFast("fast.flag", "swm:task-1")
	wantTrue(t, !en && res.Arm == decisions.ArmControl, "missing flag must fail closed")

	_, err = reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-fast",
		FlagKey:      "fast.flag",
		Layer:        "default",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert exp-fast")
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "RefreshExperimentCache after upsert")

	// Close underlying store briefly? No, keep runner open and verify fast call populates stickyCache
	// and persists asynchronously into SQLite only after FlushExperiments.
	en, res = h.mgr.IsExperimentEnabledFast("fast.flag", "swm:task-1")
	wantTrue(t, en && res.Arm == decisions.ArmTreatment && res.ExperimentID == "exp-fast", "fast cache treatment")
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments after sticky persist")
	assigns, err := reg.ListAssignmentsForUnit(ctx, "swm:task-1")
	noErr(t, err, "ListAssignmentsForUnit")
	wantEq(t, len(assigns), 1, "async sticky assignment persisted")

	// Pause: honors sticky in-memory assignment.
	_, err = reg.SetExperimentState(ctx, "exp-fast", decisions.ExperimentStatePaused)
	noErr(t, err, "pause exp-fast")
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "refresh paused")
	en, res = h.mgr.IsExperimentEnabledFast("fast.flag", "swm:task-1")
	wantTrue(t, en && res.Sticky && res.Arm == decisions.ArmTreatment, "paused preserves sticky arm")

	// Kill: immediately fails closed even with prior sticky entry.
	_, err = reg.SetExperimentState(ctx, "exp-fast", decisions.ExperimentStateKilled)
	noErr(t, err, "kill exp-fast")
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "refresh killed")
	en, res = h.mgr.IsExperimentEnabledFast("fast.flag", "swm:task-1")
	wantTrue(t, !en && res.Arm == decisions.ArmControl, "killed must fail closed")

	// Rollback: fails closed.
	_, err = reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-rb",
		FlagKey:      "rb.flag",
		Layer:        "rb",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateRolledBack,
	})
	noErr(t, err, "upsert exp-rb")
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "refresh rolled_back")
	en, res = h.mgr.IsExperimentEnabledFast("rb.flag", "swm:task-1")
	wantTrue(t, !en && res.Arm == decisions.ArmControl, "rolled_back must fail closed")

	// Graduated: immediately enabled even without sticky assignment.
	_, err = reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-grad",
		FlagKey:      "grad.flag",
		Layer:        "grad",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 10,
		State:        decisions.ExperimentStateGraduated,
	})
	noErr(t, err, "upsert exp-grad")
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "refresh graduated")
	en, res = h.mgr.IsExperimentEnabledFast("grad.flag", "swm:any-unseen")
	wantTrue(t, en && res.Arm == decisions.ArmTreatment && res.State == decisions.ExperimentStateGraduated, "graduated must enable")
	_ = runner
}

func TestExperimentTrials_EnrichedQuotaAndScheduleSHA(t *testing.T) {
	ctx := context.Background()
	h, tls, _ := newTaperTestHarness(t, &taperTestTransport{})
	reg := h.mgr.ExperimentRegistry()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	h.mgr.bucketCtrl.SetClockForTests(func() time.Time { return now })

	mods := makeCatalogWith(now, map[string]float64{
		synthBucketAlpha:     68.5,
		synthBucketFlashNext: 68.5,
		synthBucketProNext:   68.5,
		synthBucket3P:        68.5,
	})
	tls.setModels(mods)
	h.mgr.bucketCtrl.UpdateFromModels(mods)

	_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-enrich",
		FlagKey:      "enrich.flag",
		Layer:        "default",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert exp-enrich")

	f := h.initSwarm("conv-coord-enrich", "Enriched Trial Test", "Verify trial quota telemetry", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	compactPol := DefaultContextCompactPolicy()
	compactPol.Mode = TaperModeShadow
	compactPol.TreatmentPct = 100
	compactPol.RotateBoundaryCtxTokens = 999999
	h.mgr.SetContextCompactPolicy(compactPol)

	w1 := spawnTaperable(f, "w1", "alpha-med")
	spawnParked(f, "v1", RoleVerifier, "flash-next")

	u1 := lsclient.TokenUsage{InputTokens: 100, OutputTokens: 50, ModelCalls: 1}
	tls.setSessionState(w1.ConversationID, lsclient.SessionState{Status: "CASCADE_RUN_STATUS_IDLE", Usage: &u1})
	h.mgr.usageTracker.ApplyMonotonicUsage(w1.ConversationID, u1)
	f.task("t-enrich", "Enrich telemetry")
	f.claim("t-enrich", "w1")

	// Simulate two 429s during execution and additional token consumption.
	bid := h.mgr.memberBucketID(w1)
	wantTrue(t, bid != "", "worker bucket ID must be set")
	h.mgr.bucketCtrl.RecordBucket429(bid)
	h.mgr.bucketCtrl.RecordBucket429(bid)

	u2 := lsclient.TokenUsage{InputTokens: 1500, OutputTokens: 650, ModelCalls: 2}
	tls.setSessionState(w1.ConversationID, lsclient.SessionState{Status: "CASCADE_RUN_STATUS_IDLE", Usage: &u2})
	h.mgr.usageTracker.ApplyMonotonicUsage(w1.ConversationID, u2)
	f.report("w1", "t-enrich", "done")
	f.review("v1", "t-enrich", false, "ok")
	f.resolve("t-enrich", "accept", "ok")
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments")

	trials, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: "exp-enrich"})
	noErr(t, err, "ListExperimentTrials")
	wantEq(t, len(trials), 1, "trial count")
	tr := trials[0]
	wantEq(t, tr.BucketID, bid, "trial bucket_id")
	wantTrue(t, math.Abs(tr.QuotaPctAtClaim-68.5) < 1e-6, "quota_pct_at_claim=%v want 68.5", tr.QuotaPctAtClaim)
	wantEq(t, tr.Bucket429Count, 2, "bucket_429_count delta")
	wantTrue(t, tr.WTUConsumedEst > 0, "wtu_consumed_est=%v > 0", tr.WTUConsumedEst)
	wantEq(t, tr.FariScheduleSHA256, decisions.ExperimentScheduleSHA256(), "fari_schedule_sha256")
}

func TestExperiment1_3PVerifierTiering_AndOvershoot(t *testing.T) {
	ctx := context.Background()
	h, tls, runner := newTaperTestHarness(t, &taperTestTransport{})
	st := runner.Store()
	reg := h.mgr.ExperimentRegistry()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	h.mgr.bucketCtrl.SetClockForTests(func() time.Time { return now })

	mods := makeCatalogWith(now, map[string]float64{
		synthBucketAlpha:     80.0,
		synthBucketFlashNext: 90.0,
		synthBucketProNext:   85.0,
		synthBucket3P:        75.0,
	})
	tls.setModels(mods)
	h.mgr.bucketCtrl.UpdateFromModels(mods)

	_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-3p-verifier-tiering",
		FlagKey:      "3p_verifier_tiering",
		Layer:        "verifier",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert exp-3p-verifier-tiering")
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "RefreshExperimentCache")

	f := h.initSwarm("conv-coord-tier", "3P Tiering Test", "Verify tiering by task cost_tier and guards", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.RequireStrictCrossFamily = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	ls := f.live()

	allowSpill := func(r *SpawnMemberRequest) { r.AllowSpillover = true }

	// Standard -> opus-low
	vStd := spawnParked(f, "v-std", RoleVerifier, "opus-high", allowSpill)
	f.task("t-std", "standard task", func(r *CreateTaskRequest) { r.CostTier = CostTierStandard })
	ls.mu.Lock()
	switchedStd := h.mgr.maybeApplyVerifierTieringLocked(ls, ls.aggregate.Member(vStd.Name), ls.aggregate.Task("t-std"))
	gotStd := ls.aggregate.Member(vStd.Name).ModelEnum
	ls.mu.Unlock()
	wantTrue(t, switchedStd, "standard must switch opus-high -> opus-low")
	wantEq(t, gotStd, synthCodeOpusLow, "standard verifier enum")

	// Complex -> opus-medium
	vCpx := spawnParked(f, "v-cpx", RoleVerifier, "opus-high", allowSpill)
	f.task("t-cpx", "complex task", func(r *CreateTaskRequest) { r.CostTier = CostTierComplex })
	ls.mu.Lock()
	switchedCpx := h.mgr.maybeApplyVerifierTieringLocked(ls, ls.aggregate.Member(vCpx.Name), ls.aggregate.Task("t-cpx"))
	gotCpx := ls.aggregate.Member(vCpx.Name).ModelEnum
	ls.mu.Unlock()
	wantTrue(t, switchedCpx, "complex must switch opus-high -> opus-medium")
	wantEq(t, gotCpx, synthCodeOpusMed, "complex verifier enum")

	// Critical / Gen > 1 -> opus-high
	vCrit := spawnParked(f, "v-crit", RoleVerifier, "opus-low", allowSpill)
	f.task("t-crit", "critical task", func(r *CreateTaskRequest) { r.CostTier = CostTierCritical })
	ls.mu.Lock()
	switchedCrit := h.mgr.maybeApplyVerifierTieringLocked(ls, ls.aggregate.Member(vCrit.Name), ls.aggregate.Task("t-crit"))
	gotCrit := ls.aggregate.Member(vCrit.Name).ModelEnum
	ls.mu.Unlock()
	wantTrue(t, switchedCrit, "critical must switch opus-low -> opus-high")
	wantEq(t, gotCrit, synthCodeOpusHigh, "critical verifier enum")

	vRetry := spawnParked(f, "v-retry", RoleVerifier, "opus-low", allowSpill)
	f.task("t-retry", "retry task", func(r *CreateTaskRequest) { r.CostTier = CostTierStandard })
	ls.mu.Lock()
	mutateTaskForTest(ls, "t-retry", func(tr *TaskRecord) { tr.Generation = 2 })
	switchedRetry := h.mgr.maybeApplyVerifierTieringLocked(ls, ls.aggregate.Member(vRetry.Name), ls.aggregate.Task("t-retry"))
	gotRetry := ls.aggregate.Member(vRetry.Name).ModelEnum
	ls.mu.Unlock()
	wantTrue(t, switchedRetry, "gen>1 standard task must switch opus-low -> opus-high")
	wantEq(t, gotRetry, synthCodeOpusHigh, "gen>1 verifier enum")

	// Trivial -> Google fallback
	vTriv := spawnParked(f, "v-triv", RoleVerifier, "opus-high", allowSpill)
	f.task("t-triv", "trivial task", func(r *CreateTaskRequest) { r.CostTier = CostTierTrivial })
	ls.mu.Lock()
	switchedTriv := h.mgr.maybeApplyVerifierTieringLocked(ls, ls.aggregate.Member(vTriv.Name), ls.aggregate.Task("t-triv"))
	mTriv := ls.aggregate.Member(vTriv.Name)
	ls.mu.Unlock()
	wantTrue(t, switchedTriv, "trivial must switch to Google fallback")
	wantEq(t, mTriv.ModelFamily, "google", "trivial tiering switches to google")
	wantTrue(t, mTriv.FallbackFrom3P, "trivial Google fallback marks FallbackFrom3P")

	// Strict pin must be skipped.
	vPin := spawnParked(f, "v-pin", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) {
		r.ExplicitModelPin = true
		r.AllowSpillover = false
		r.StrictModelPin = true
	})
	ls.mu.Lock()
	switchedPin := h.mgr.maybeApplyVerifierTieringLocked(ls, ls.aggregate.Member(vPin.Name), ls.aggregate.Task("t-std"))
	ls.mu.Unlock()
	wantTrue(t, !switchedPin, "strict pin verifier must be skipped by tiering")

	// Overshoot check when 3P bucket frozen & strict pin keeps v-pin on 3P:
	frozenModels := makeCatalogWith(now, map[string]float64{
		synthBucketAlpha:     80.0,
		synthBucketFlashNext: 90.0,
		synthBucketProNext:   85.0,
		synthBucket3P:        5.0,
	})
	h.mgr.bucketCtrl.UpdateFromModels(frozenModels)
	ls.mu.Lock()
	h.mgr.recordVerifierOvershootIf3PFrozenLocked(ls, ls.aggregate.Member(vPin.Name), "t-std")
	ls.mu.Unlock()

	// Also verify RequireStrictCrossFamily=true skips tiering.
	fStrict := h.initSwarm("conv-coord-tier-strict", "Strict Skip", "Verify strict CF skips tiering", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.RequireStrictCrossFamily = true
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	strictMods := makeCatalogWith(now, map[string]float64{synthBucket3P: 75.0, synthBucketFlashNext: 90.0})
	tls.setModels(strictMods)
	h.mgr.bucketCtrl.UpdateFromModels(strictMods)
	vS := spawnParked(fStrict, "v-s", RoleVerifier, "opus-high")
	fStrict.task("t-s", "strict std", func(r *CreateTaskRequest) { r.CostTier = CostTierStandard })
	lsStrict := fStrict.live()
	lsStrict.mu.Lock()
	switchedStrict := h.mgr.maybeApplyVerifierTieringLocked(lsStrict, lsStrict.aggregate.Member(vS.Name), lsStrict.aggregate.Task("t-s"))
	lsStrict.mu.Unlock()
	wantTrue(t, !switchedStrict, "RequireStrictCrossFamily=true must skip 3p_verifier_tiering")

	noErr(t, h.mgr.bucketCtrl.FlushTelemetry(ctx), "FlushTelemetry")
	rtEvs, err := st.ListRoutingEvents(ctx, decisions.RoutingEventFilter{Reason: "verifier_tiering"})
	noErr(t, err, "ListRoutingEvents verifier_tiering")
	wantTrue(t, len(rtEvs) >= 5, "expected >=5 verifier_tiering routing events, got %d", len(rtEvs))
	wantEq(t, rtEvs[0].ExperimentID, "exp-3p-verifier-tiering", "experiment_id on verifier_tiering")

	ovs, err := st.ListQuotaOvershoots(ctx, decisions.QuotaOvershootFilter{Origin: "explicit_strict_pin"})
	noErr(t, err, "ListQuotaOvershoots")
	wantEq(t, len(ovs), 1, "expected 1 overshoot for strict_pin 3P verifier on frozen bucket")
}

func TestExperiment2_WTUVerifierRotate2(t *testing.T) {
	ctx := context.Background()
	h, tls, _ := newTaperTestHarness(t, &taperTestTransport{})
	reg := h.mgr.ExperimentRegistry()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	h.mgr.bucketCtrl.UpdateFromModels(makeCatalogWith(now, map[string]float64{synthBucket3P: 80.0}))

	_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-wtu-rot",
		FlagKey:      "wtu_verifier_rotate_2",
		Layer:        "verifier_rot",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert exp-wtu-rot")
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "RefreshExperimentCache")

	f := h.initSwarm("conv-coord-rot2", "WTU Rotate 2", "Test Exp #2 rotation threshold", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	spawnTaperable(f, "w1", "flash-next")
	v1 := spawnParked(f, "v1", RoleVerifier, "opus-low")
	v2 := spawnParked(f, "v2", RoleVerifier, "opus-low")
	unitKey := f.id + ":t1"

	th, ctxExc := h.mgr.verifierRotationThresholdForTaskLocked(v1, unitKey)
	wantEq(t, th, 2, "WTU threshold reduced to 2 under treatment")
	wantTrue(t, !ctxExc, "context under 64k")

	// Simulate >=64k context on v2 -> ctxExceeded=true forces NeedsRotation on next review.
	h.mgr.usageTracker.ApplyMonotonicUsage(v2.ConversationID, lsclient.TokenUsage{LastCallContextTokens: 65000, InputTokens: 65000, OutputTokens: 500})
	th2, ctxExc2 := h.mgr.verifierRotationThresholdForTaskLocked(v2, unitKey)
	wantEq(t, th2, 2, "WTU threshold with high ctx")
	wantTrue(t, ctxExc2, "context >= 64000 must flag ctxExceeded")

	// Verify WitnessReview marks NeedsRotation on v1 after 2 reviews and on v2 after 1 review.
	f.task("t1", "rev 1", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1", "v2"} })
	f.claim("t1", "w1")
	f.report("w1", "t1", "done")
	f.review("v2", "t1", false, "ok")
	wantTrue(t, f.state().Members["v2"].NeedsRotation, "v2 >= 64k ctx must rotate after 1 review")
	f.review("v1", "t1", false, "ok")
	wantTrue(t, !f.state().Members["v1"].NeedsRotation, "v1 low ctx not rotated after 1 review")
	f.resolve("t1", "accept", "ok")

	f.task("t2", "rev 2", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t2", "w1")
	f.report("w1", "t2", "done")
	f.review("v1", "t2", false, "ok")
	wantTrue(t, f.state().Members["v1"].NeedsRotation, "v1 must rotate after 2 reviews under wtu_verifier_rotate_2")
	_ = tls
}

func TestExperiment3And4_CascadeTelemetryWiring(t *testing.T) {
	ctx := context.Background()
	h, tls, runner := newTaperTestHarness(t, &taperTestTransport{})
	st := runner.Store()
	reg := h.mgr.ExperimentRegistry()
	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	now := t0
	h.mgr.bucketCtrl.SetClockForTests(func() time.Time { return now })

	_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-3p-pace-envelope",
		FlagKey:      "3p_pace_envelope",
		Layer:        "pace",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert pace")
	_, err = reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-gemini-call-balance",
		FlagKey:      "gemini_call_balance",
		Layer:        "balance",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert balance")
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "RefreshExperimentCache")

	// Feed declining quota samples over 20m so Rolling30mBurnPctPerHr spikes > 2.5*sustainablePace.
	reset := t0.Add(10 * time.Hour)
	push := func(ts time.Time, pct float64) []lsclient.ModelInfo {
		now = ts
		mods := makeCatalogWith(ts, map[string]float64{
			synthBucket3P:        pct,
			synthBucketFlashNext: 95.0,
			synthBucketAlpha:     90.0,
		})
		setBucketQuota(mods, synthBucket3P, pct, reset)
		tls.setModels(mods)
		h.mgr.bucketCtrl.UpdateFromModels(mods)
		return mods
	}
	push(t0, 90.0)
	snapMods := push(t0.Add(20*time.Minute), 78.0) // 12% in 20m = 36%/hr (> 2.5 * 7.8%/hr)

	f := h.initSwarm("conv-coord-pace", "Pace Envelope Wiring", "Test Exp #3/#4 wiring", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.RequireStrictCrossFamily = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	v := spawnParked(f, "v-pace", RoleVerifier, "opus-low", func(r *SpawnMemberRequest) { r.AllowSpillover = true })
	f.task("t-pace", "pace check", func(r *CreateTaskRequest) { r.CostTier = CostTierStandard })

	ls := f.live()
	ls.mu.Lock()
	switched, _ := h.mgr.tryCascadeMemberModelLocked(ls, ls.aggregate.Member(v.Name), "t-pace", snapMods)
	after := ls.aggregate.Member(v.Name)
	ls.mu.Unlock()

	wantTrue(t, switched, "expected pace_shed spillover via tryCascadeMemberModelLocked")
	wantEq(t, after.ModelFamily, "google", "expected google fallback")
	noErr(t, h.mgr.bucketCtrl.FlushTelemetry(ctx), "FlushTelemetry")

	evs, err := st.ListRoutingEvents(ctx, decisions.RoutingEventFilter{Reason: "pace_shed"})
	noErr(t, err, "ListRoutingEvents pace_shed")
	wantTrue(t, len(evs) >= 1, "expected >=1 pace_shed routing event")
	wantEq(t, evs[0].ExperimentID, "exp-3p-pace-envelope", "pace_shed attribution")
}

func TestExperiment5_DualGoogleVerifyStd(t *testing.T) {
	ctx := context.Background()
	h, tls, runner := newTaperTestHarness(t, &taperTestTransport{})
	st := runner.Store()
	reg := h.mgr.ExperimentRegistry()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	mods := makeCatalogWith(now, map[string]float64{
		synthBucketAlpha:     80.0,
		synthBucketFlashNext: 90.0,
		synthBucketProNext:   85.0,
		synthBucket3P:        75.0,
	})
	tls.setModels(mods)
	h.mgr.bucketCtrl.UpdateFromModels(mods)

	_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-dual-google",
		FlagKey:      "dual_google_verify_std",
		Layer:        "dual_g",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert exp-dual-google")
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "RefreshExperimentCache")

	f := h.initSwarm("conv-coord-dualg", "Dual Google Verify", "Test Exp #5", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DefaultWitnessStrategy = "cross_family"
		r.DefaultWitnessCount = 2
		r.RequireStrictCrossFamily = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	spawnTaperable(f, "w1", "alpha-high")
	spawnTaperable(f, "w2", "alpha-high")
	spawnParked(f, "v-flash", RoleVerifier, "flash-next")
	spawnParked(f, "v-pro", RoleVerifier, "pro-next")
	spawnParked(f, "v-opus", RoleVerifier, "opus-high")

	f.task("t-std", "standard task", func(r *CreateTaskRequest) { r.CostTier = CostTierStandard })
	stdRec := f.claim("t-std", "w1")
	wantEq(t, len(stdRec.RequiredWitnesses), 2, "2 witnesses on standard task")
	wantTrue(t, !slices.Contains(stdRec.RequiredWitnesses, "v-opus"), "dual_google_verify_std must skip Claude: %v", stdRec.RequiredWitnesses)
	wantTrue(t, slices.Contains(stdRec.RequiredWitnesses, "v-flash") && slices.Contains(stdRec.RequiredWitnesses, "v-pro"),
		"must select 2 checkpoint-diverse Google verifiers: %v", stdRec.RequiredWitnesses)

	// Complex task keeps cross-family including Anthropic.
	f.task("t-cpx", "complex task", func(r *CreateTaskRequest) { r.CostTier = CostTierComplex })
	cpxRec := f.claim("t-cpx", "w2")
	wantTrue(t, slices.Contains(cpxRec.RequiredWitnesses, "v-opus"), "complex task keeps Anthropic witness: %v", cpxRec.RequiredWitnesses)

	noErr(t, h.mgr.bucketCtrl.FlushTelemetry(ctx), "FlushTelemetry")
	evs, err := st.ListRoutingEvents(ctx, decisions.RoutingEventFilter{Reason: "dual_google_verify"})
	noErr(t, err, "ListRoutingEvents dual_google_verify")
	wantEq(t, len(evs), 1, "expected 1 dual_google_verify routing event")
	wantEq(t, evs[0].ExperimentID, "exp-dual-google", "experiment_id")
}

func TestExperiment6_FlashPrecheckWitness_DeferCatchWakeAndWatchdogExpiry(t *testing.T) {
	ctx := context.Background()
	h, tls, runner := newTaperTestHarness(t, &taperTestTransport{})
	st := runner.Store()
	reg := h.mgr.ExperimentRegistry()
	now := time.Now().UTC()
	h.mgr.bucketCtrl.SetClockForTests(func() time.Time { return now })
	precheckMods := makeCatalogWith(now, map[string]float64{
		synthBucketAlpha:     80.0,
		synthBucketFlashNext: 90.0,
		synthBucket3P:        75.0,
	})
	tls.setModels(precheckMods)
	h.mgr.bucketCtrl.UpdateFromModels(precheckMods)

	_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-flash-precheck",
		FlagKey:      "flash_precheck_witness",
		Layer:        "precheck",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert exp-flash-precheck")
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "RefreshExperimentCache")

	f := h.initSwarm("conv-coord-precheck", "Flash Precheck", "Test Exp #6", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	spawnTaperable(f, "w1", "alpha-med")
	vG := spawnParked(f, "v-google", RoleVerifier, "flash-next")
	vA := spawnParked(f, "v-anth", RoleVerifier, "opus-low")

	// Case A: Google dissents -> v-anth never woken, FlashPrecheckCaught=true,
	// deferred/caught counts recorded cleanly, and unmeasured WTUAvoidedEst stays 0
	// (never summing dimensionless ModelWTUWeight multipliers as WTU).
	f.task("t-catch", "precheck dissent", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"v-google", "v-anth"}
	})
	f.claim("t-catch", "w1")
	sentABefore := len(h.ls.sentFor(vA.ConversationID))
	sentGBefore := len(h.ls.sentFor(vG.ConversationID))
	f.report("w1", "t-catch", "buggy work")

	waitUntil(t, time.Second, "google precheck witness woken", func() bool {
		return len(h.ls.sentFor(vG.ConversationID)) > sentGBefore
	})
	wantEq(t, len(h.ls.sentFor(vA.ConversationID)), sentABefore, "v-anth must remain deferred (not woken)")
	defSnap, hasDefSnap := h.mgr.peekDeferredPrecheckWitnesses(f.id, "t-catch", 1)
	wantTrue(t, hasDefSnap && defSnap != nil, "expected deferred precheck entry from task_report.go")
	wantEq(t, defSnap.deferredCount, 1, "deferredCount must record exact count of deferred 3P witnesses")
	wantEq(t, defSnap.wtuAvoidedEst, 0.0, "task_report.go must keep unmeasured wtuAvoidedEst=0 instead of summing ModelWTUWeight")

	boardEntries, _, bErr := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "t-catch", "", 50)
	noErr(t, bErr, "ReadBoard t-catch")
	var foundDeferredMeta bool
	for _, be := range boardEntries {
		if be.Action == "work_reported" && be.TaskName == "t-catch" && be.Meta["flash_precheck_deferred_count"] == "1" {
			foundDeferredMeta = true
		}
	}
	wantTrue(t, foundDeferredMeta, "work_reported board meta must log flash_precheck_deferred_count=1")

	wantTrue(t, h.mgr.IsPrecheckWitnessDeferred(f.id, "t-catch", 1, "v-anth", now.Add(2*time.Minute)),
		"deferred entry active before 5m")

	// Watchdog expiry check: after 5m it expires so a dead precheck witness cannot stall forever.
	wantTrue(t, !h.mgr.IsPrecheckWitnessDeferred(f.id, "t-catch", 1, "v-anth", now.Add(6*time.Minute)),
		"deferred entry must expire after 5m")
	// Re-defer with unmeasured wtuAvoidedEst=0 for remaining Case A flow (since expiry deleted it cleanly).
	h.mgr.deferPrecheckWitnesses(f.id, "t-catch", 1, []string{"v-anth"}, 0, "output", "dig", 10, []byte("buggy"), false, now)

	f.review("v-google", "t-catch", true, "found bug during precheck")
	waitWakerIdle(t, h.mgr, f.id, "v-anth", time.Second)
	wantEq(t, len(h.ls.sentFor(vA.ConversationID)), sentABefore, "v-anth must never be woken after precheck dissent")
	f.resolve("t-catch", "incomplete", "caught in precheck")
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments case A")

	trialsCatch, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: "exp-flash-precheck"})
	noErr(t, err, "ListExperimentTrials")
	wantEq(t, len(trialsCatch), 1, "trial count after catch")
	wantTrue(t, trialsCatch[0].FlashPrecheckCaught, "FlashPrecheckCaught must be true")
	wantEq(t, trialsCatch[0].WTUAvoidedEst, 0.0, "unmeasured WTUAvoidedEst must remain 0")

	// Case B: Google approves -> v-anth immediately woken.
	f.task("t-pass", "precheck approve", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"v-google", "v-anth"}
	})
	f.claim("t-pass", "w1")
	sentA2Before := len(h.ls.sentFor(vA.ConversationID))
	f.report("w1", "t-pass", "clean work")
	wantTrue(t, h.mgr.IsPrecheckWitnessDeferred(f.id, "t-pass", 1, "v-anth", now), "v-anth deferred on report")
	wantEq(t, len(h.ls.sentFor(vA.ConversationID)), sentA2Before, "v-anth deferred initially")

	f.review("v-google", "t-pass", false, "precheck passed")
	waitUntil(t, 2*time.Second, "v-anth woken after Google approval", func() bool {
		return len(h.ls.sentFor(vA.ConversationID)) > sentA2Before
	})
	f.review("v-anth", "t-pass", false, "approved")
	f.resolve("t-pass", "accept", "done")

	noErr(t, h.mgr.bucketCtrl.FlushTelemetry(ctx), "FlushTelemetry")
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments case B")

	defEvs, _ := st.ListRoutingEvents(ctx, decisions.RoutingEventFilter{Reason: "flash_precheck_defer"})
	caughtEvs, _ := st.ListRoutingEvents(ctx, decisions.RoutingEventFilter{Reason: "flash_precheck_caught"})
	wakeEvs, _ := st.ListRoutingEvents(ctx, decisions.RoutingEventFilter{Reason: "flash_precheck_wake"})
	wantTrue(t, len(defEvs) >= 2 && len(caughtEvs) >= 1 && len(wakeEvs) >= 1,
		"expected precheck telemetry events defer=%d caught=%d wake=%d", len(defEvs), len(caughtEvs), len(wakeEvs))
	wantTrue(t, caughtEvs[0].WTUAvoidedEst == 0 && caughtEvs[0].WTUWeight == 0,
		"flash_precheck_caught must keep unmeasured WTUAvoidedEst=0 (got %v) and WTUWeight=0 (got %v)", caughtEvs[0].WTUAvoidedEst, caughtEvs[0].WTUWeight)
	for _, ev := range defEvs {
		wantTrue(t, ev.WTUAvoidedEst == 0 && ev.WTUWeight == 0,
			"flash_precheck_defer must keep WTUAvoidedEst=0 (got %v) and WTUWeight=0 (got %v)", ev.WTUAvoidedEst, ev.WTUWeight)
	}
	for _, ev := range wakeEvs {
		wantTrue(t, ev.WTUAvoidedEst == 0 && ev.WTUWeight == 0,
			"flash_precheck_wake must record WTUAvoidedEst=0 (got %v) and WTUWeight=0 (got %v)", ev.WTUAvoidedEst, ev.WTUWeight)
	}
	sum, err := st.SummarizeRoutingEvents(ctx, decisions.RoutingEventFilter{})
	noErr(t, err, "SummarizeRoutingEvents")
	wantTrue(t, sum.FlashPrecheckCaught == 1 && sum.TotalWTUAvoidedEst == 0,
		"summary must count FlashPrecheckCaught=1 (got %d) and TotalWTUAvoidedEst=0 (got %v)",
		sum.FlashPrecheckCaught, sum.TotalWTUAvoidedEst)
}

func TestExperiment7_FariCandidateTelemetry_BoundedAndTraversalSafe(t *testing.T) {
	ctx := context.Background()
	h, _, runner := newTaperTestHarness(t, &taperTestTransport{})
	st := runner.Store()
	reg := h.mgr.ExperimentRegistry()

	_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-fari-cand",
		FlagKey:      "fari_candidate_telemetry",
		Layer:        "fari_cand",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert exp-fari-cand")
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "RefreshExperimentCache")

	wsDir := t.TempDir()
	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "secret.go")
	noErr(t, os.WriteFile(outsideFile, []byte("package out\nfunc outsideDecision(x string) string { switch x { case \"a\": return \"b\"; case \"c\": return \"d\"; case \"e\": return \"f\"; default: return \"g\" } }\n"), 0o600), "write outside file")

	// Write 18 valid .go files plus 1 huge >256KiB file to verify both <=16 cap and <=256KiB bound.
	var owned []string
	hugeSrc := "package main\nfunc huge() string {\n// " + strings.Repeat("A", fariScanMaxFileBytes+1024) + "\nreturn \"x\"\n}\n"
	noErr(t, os.WriteFile(filepath.Join(wsDir, "huge.go"), []byte(hugeSrc), 0o600), "write huge.go")
	owned = append(owned, "huge.go")

	for i := range 18 {
		name := fmt.Sprintf("cand_%02d.go", i)
		src := fmt.Sprintf(`package sample
func decideTier%d(tier string, strict bool) string {
	if strict {
		return "opus-high"
	}
	switch tier {
	case "trivial":
		return "flash-lite"
	case "standard":
		return "flash-next"
	case "complex":
		return "pro-next"
	default:
		return "pro-max"
	}
}
`, i)
		noErr(t, os.WriteFile(filepath.Join(wsDir, name), []byte(src), 0o600), "write "+name)
		owned = append(owned, name)
	}

	f := h.initSwarm("conv-coord-fari7", "Fari Scan", "Test Exp #7", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.WorkspaceURIs = []string{"file://" + wsDir}
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	spawnTaperable(f, "w1", "flash-next")
	spawnParked(f, "v1", RoleVerifier, "opus-low")
	f.task("t-scan", "scan go candidates", func(r *CreateTaskRequest) { r.OwnedPaths = owned })
	f.claim("t-scan", "w1")
	f.report("w1", "t-scan", "done")
	// Also test scanner traversal guard directly with escaping paths.
	h.mgr.enqueueFariCandidateScan(wsDir, []string{"../" + filepath.Base(outsideDir) + "/secret.go", outsideFile}, f.id, "t-scan", "w1", "exp-fari-cand", decisions.ArmTreatment)
	f.review("v1", "t-scan", false, "ok")
	f.resolve("t-scan", "accept", "ok")

	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments fari scan")
	noErr(t, h.mgr.bucketCtrl.FlushTelemetry(ctx), "FlushTelemetry fari scan")

	cands, err := st.ListFariCandidates(ctx, decisions.FariCandidateFilter{Limit: 100})
	noErr(t, err, "ListFariCandidates")
	wantTrue(t, len(cands) > 0, "expected >=1 scanned Fari candidates")
	wantTrue(t, len(cands) <= fariScanMaxFiles, "scanned files must be capped at %d, got %d", fariScanMaxFiles, len(cands))
	for _, c := range cands {
		wantTrue(t, !strings.Contains(c.FilePath, "secret.go"), "path traversal must be rejected: %s", c.FilePath)
		wantTrue(t, c.FilePath != "huge.go", ">256KiB file must be skipped")
		wantEq(t, c.SwarmID, f.id, "candidate swarm_id")
		wantEq(t, c.TaskName, "t-scan", "candidate task_name")
		wantEq(t, c.ExperimentID, "exp-fari-cand", "candidate experiment_id")
	}
}

func TestExperimentWTURoleDeltas(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	h, _, _ := newTaperTestHarness(t, &taperTestTransport{})
	reg := h.mgr.ExperimentRegistry()
	const id = "role-usage"
	_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID: id, FlagKey: "role.flag", TreatmentPct: 100, State: decisions.ExperimentStateRunning, PrimaryMetric: "wtu_consumed_est",
	})
	noErr(t, err, "upsert experiment")
	f := h.initSwarm("conv-role-usage", "Role usage", "Track worker and verifier deltas", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
	})
	w := spawnTaperable(f, "w", "opus-high")
	v := spawnParked(f, "v", RoleVerifier, "peer2-low")
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, w.Name, func(m *MemberRecord) {
		m.ModelEnum, m.ModelLabel = synthCodeOpusHigh, "Claude Opus (High)"
	})
	mutateMemberForTest(ls, v.Name, func(m *MemberRecord) {
		m.ModelEnum, m.ModelLabel = synthCodePeer2Low, "Claude Peer2 (Low)"
	})
	ls.mu.Unlock()
	worker, verifier := int64(500), int64(100)
	h.mgr.usageTracker.ApplyMonotonicUsage(w.ConversationID, lsclient.TokenUsage{InputTokens: worker})
	h.mgr.usageTracker.ApplyMonotonicUsage(v.ConversationID, lsclient.TokenUsage{OutputTokens: verifier})
	for i, reviewTokens := range []int64{500, 250, 0} {
		task := fmt.Sprintf("usage-%d", i)
		f.task(task, "Charge a single work and review window")
		f.claim(task, w.Name)
		worker += 1000
		h.mgr.usageTracker.ApplyMonotonicUsage(w.ConversationID, lsclient.TokenUsage{InputTokens: worker, CacheReadTokens: 9000})
		f.report(w.Name, task, "done")
		verifier += reviewTokens
		h.mgr.usageTracker.ApplyMonotonicUsage(v.ConversationID, lsclient.TokenUsage{OutputTokens: verifier})
		f.review(v.Name, task, false, "ok")
		f.resolve(task, "accept", "ok")
		noErr(t, h.mgr.FlushExperiments(ctx), "flush")
		rows, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: id, SwarmID: f.id, Limit: 1})
		noErr(t, err, "list scoped trials")
		wantEq(t, len(rows), 1, "trial count")
		trial := rows[0]
		wantEq(t, trial.TaskName, task, "task")
		wantEq(t, trial.UnitKey, f.id+":"+task, "original assignment key")
		wantEq(t, trial.WorkerWTU, 1000.0, "worker WTU")
		wantEq(t, trial.VerifierWTU, float64(reviewTokens*2), "verifier WTU")
		wantEq(t, trial.WTUConsumedEst, 1000.0+float64(reviewTokens*2), "whole-task WTU")
		wantEq(t, trial.WTUValid, reviewTokens > 0, "missing verifier usage must be excluded")
		wantEq(t, trial.WTUVersion, decisions.ExperimentWTUVersion, "units")
	}
	stats, err := reg.AggregateExperimentStats(ctx, id, 0)
	noErr(t, err, "aggregate")
	wantEq(t, stats.Treatment.WTUValidN, 2, "complete trials")
	wantEq(t, stats.Treatment.TotalWTUConsumed, 3500.0, "only complete worker and verifier totals")
	rows, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{SwarmID: "another"})
	noErr(t, err, "unrelated swarm")
	wantEq(t, len(rows), 0, "unrelated swarm has no trial")
}

func TestExperimentWTUTaperSegments(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	var st taperTrialState
	accountUsageDeltaLocked(&st, lsclient.TokenUsage{InputTokens: 1000}, synthCodeOpusHigh, "Claude Opus (High)", "opus-high", false)
	accountUsageDeltaLocked(&st, lsclient.TokenUsage{InputTokens: 1050, OutputTokens: 50}, synthCodePeer2Low, "Claude Peer2 (Low)", "peer2-low", false)
	wantEq(t, st.TaskWTU, 1200.0, "model switch preserves the first 1000 tokens at weight 1")
}

func TestExperimentUsageSegments_LifecycleAndAllInvalidityReasons(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	h, tls, runner := newTaperTestHarness(t, &taperTestTransport{})
	st := runner.Store()
	wantTrue(t, st != nil, "expected SQLite store")

	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	now := t0
	var clkMu sync.Mutex
	getNow := func() time.Time {
		clkMu.Lock()
		defer clkMu.Unlock()
		return now
	}
	setNow := func(ts time.Time) {
		clkMu.Lock()
		now = ts
		clkMu.Unlock()
	}
	h.mgr.bucketCtrl.SetClockForTests(getNow)
	h.mgr.usageTracker.nowFn = getNow

	reset1 := t0.Add(1 * time.Hour)
	reset2 := t0.Add(6 * time.Hour)
	mods := makeCatalogWith(t0, map[string]float64{
		synthBucketAlpha:     85.0,
		synthBucketFlashNext: 90.0,
		synthBucketProNext:   80.0,
		synthBucket3P:        75.0,
	})
	setBucketQuota(mods, synthBucketFlashNext, 90.0, reset1)
	setBucketQuota(mods, synthBucketProNext, 80.0, reset1)
	setBucketQuota(mods, synthBucket3P, 75.0, reset1)
	tls.setModels(mods)
	h.mgr.bucketCtrl.UpdateFromModels(mods)

	f := h.initSwarm("conv-coord-seg", "Usage Segment Lifecycle", "Verify all 7 transitions and 8 invalidity codes", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	wCall := spawnTaperable(f, "w-call", "flash-next")
	w3p := spawnTaperable(f, "w-3p", "opus-high")
	v1 := spawnParked(f, "v1", RoleVerifier, "opus-low")
	v2 := spawnParked(f, "v2", RoleVerifier, "flash-next")
	ls := f.live()

	// 1. Valid call-unit worker + model_switch + report + review + provider resetAt jitter tolerance.
	h.mgr.usageTracker.ApplyMonotonicUsage(wCall.ConversationID, lsclient.TokenUsage{InputTokens: 100, OutputTokens: 20, ModelCalls: 1})
	h.mgr.usageTracker.ApplyMonotonicUsage(v1.ConversationID, lsclient.TokenUsage{InputTokens: 50, OutputTokens: 10, ModelCalls: 1})
	f.task("t-ok", "valid segment lifecycle", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t-ok", wCall.Name)

	// Consume 2 calls before model_switch.
	setNow(t0.Add(5 * time.Minute))
	h.mgr.usageTracker.ApplyMonotonicUsage(wCall.ConversationID, lsclient.TokenUsage{InputTokens: 400, OutputTokens: 120, CacheReadTokens: 50, ModelCalls: 3})
	ls.mu.Lock()
	memCall := ls.aggregate.Member(wCall.Name)
	prevEnum, prevLabel, prevReq := memCall.ModelEnum, memCall.ModelLabel, memCall.ModelRequested
	mutateMemberForTest(ls, wCall.Name, func(m *MemberRecord) {
		m.ModelEnum, m.ModelLabel, m.ModelRequested = synthCodeProNext, "Pro Next", "pro-next"
		m.BucketID = synthBucketProNext
	})
	h.mgr.OnExperimentModelSwitchLocked(ls, ls.aggregate.Task("t-ok"), ls.aggregate.Member(wCall.Name), prevEnum, prevLabel, prevReq, getNow())
	ls.mu.Unlock()

	// Introduce small +2m provider reset_at jitter (<= 5m tol): must NOT trigger crosses_reset.
	setBucketQuota(mods, synthBucketProNext, 79.0, reset1.Add(2*time.Minute))
	h.mgr.bucketCtrl.UpdateFromModels(mods)
	setNow(t0.Add(10 * time.Minute))
	h.mgr.usageTracker.ApplyMonotonicUsage(wCall.ConversationID, lsclient.TokenUsage{InputTokens: 700, OutputTokens: 220, CacheReadTokens: 80, ModelCalls: 5})
	f.report(wCall.Name, "t-ok", "done")

	setNow(t0.Add(12 * time.Minute))
	h.mgr.usageTracker.ApplyMonotonicUsage(v1.ConversationID, lsclient.TokenUsage{InputTokens: 250, OutputTokens: 60, ModelCalls: 2})
	f.review(v1.Name, "t-ok", false, "ok")
	f.resolve("t-ok", "accept", "ok")

	// 2. unknown_counter: calls-unit bucket advances tokens while ModelCalls stays 0 (NEVER inferred!).
	setBucketQuota(mods, synthBucketFlashNext, 89.0, reset1)
	h.mgr.bucketCtrl.UpdateFromModels(mods)
	ls.mu.Lock()
	mutateMemberForTest(ls, wCall.Name, func(m *MemberRecord) {
		m.ModelEnum, m.ModelLabel, m.ModelRequested = synthCodeFlashNext, "Flash Next", "flash-next"
		m.BucketID = synthBucketFlashNext
	})
	ls.mu.Unlock()
	f.task("t-unk-calls", "tokens without model calls", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t-unk-calls", wCall.Name)
	setNow(t0.Add(15 * time.Minute))
	h.mgr.usageTracker.ApplyMonotonicUsage(wCall.ConversationID, lsclient.TokenUsage{InputTokens: 1200, OutputTokens: 400, ModelCalls: 5}) // ModelCalls unchanged!
	f.report(wCall.Name, "t-unk-calls", "done")
	// Trigger missing_verifier_boundary by closing v2 (never dispatched for t-unk-calls).
	ls.mu.Lock()
	h.mgr.endExperimentReviewLocked(ls, ls.aggregate.Task("t-unk-calls"), v2.Name)
	ls.mu.Unlock()
	// Settle early to close unreviewed v1 with close_reason="cancel".
	f.resolve("t-unk-calls", "incomplete", "cancelled early")

	// 3. handoff + cancel: claim t-handoff on w3p, handoff to wCall without report, then cancel.
	h.mgr.usageTracker.ApplyMonotonicUsage(w3p.ConversationID, lsclient.TokenUsage{InputTokens: 100, OutputTokens: 20, ModelCalls: 1})
	f.task("t-handoff", "handoff and cancel", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t-handoff", w3p.Name)
	setNow(t0.Add(18 * time.Minute))
	h.mgr.usageTracker.ApplyMonotonicUsage(w3p.ConversationID, lsclient.TokenUsage{InputTokens: 600, OutputTokens: 120, ModelCalls: 2})
	ls.mu.Lock()
	mutateTaskForTest(ls, "t-handoff", func(tr *TaskRecord) {
		tr.Generation = 2
		tr.Assignee = wCall.Name
	})
	h.mgr.onExperimentTaskClaimedLocked(ls, ls.aggregate.Task("t-handoff"), ls.aggregate.Member(wCall.Name))
	ls.mu.Unlock()
	setNow(t0.Add(20 * time.Minute))
	h.mgr.usageTracker.ApplyMonotonicUsage(wCall.ConversationID, lsclient.TokenUsage{InputTokens: 1400, OutputTokens: 450, ModelCalls: 6})
	ls.mu.Lock()
	h.mgr.onExperimentTaskFinalizedLocked(ls, ls.aggregate.Task("t-handoff"), wCall.Name, "incomplete", false)
	ls.mu.Unlock()

	// 4. Coordinator & dag_node lifecycle + retire + unobserved_model_switch.
	ls.mu.Lock()
	coordMem := ls.aggregate.Member("coordinator")
	h.mgr.usageTracker.ApplyMonotonicUsage(coordMem.ConversationID, lsclient.TokenUsage{InputTokens: 100, OutputTokens: 50, ModelCalls: 1})
	h.mgr.StartMemberUsageSegmentLocked(ls, coordMem, "coord-lifecycle", UsageRoleCoordinator, getNow())
	setNow(t0.Add(22 * time.Minute))
	h.mgr.usageTracker.ApplyMonotonicUsage(coordMem.ConversationID, lsclient.TokenUsage{InputTokens: 300, OutputTokens: 100, ModelCalls: 3})
	h.mgr.RetireMemberUsageSegmentsLocked(ls, coordMem, UsageCloseRetire, getNow())

	dagMem := &MemberRecord{
		Name:           "dag-1",
		Role:           UsageRoleDAGNode,
		ConversationID: "conv-dag-1",
		ModelEnum:      synthCodeFlashNext,
		ModelLabel:     "Flash Next",
		ModelRequested: "flash-next",
		BucketID:       synthBucketFlashNext,
	}
	h.mgr.usageTracker.ApplyMonotonicUsage(dagMem.ConversationID, lsclient.TokenUsage{InputTokens: 50, ModelCalls: 1})
	h.mgr.StartMemberUsageSegmentLocked(ls, dagMem, "dag-unobs", UsageRoleDAGNode, getNow())
	// Mutate model WITHOUT OnExperimentModelSwitchLocked -> unobserved_model_switch!
	dagMem.ModelEnum, dagMem.ModelLabel = synthCodeProNext, "Pro Next"
	h.mgr.usageTracker.ApplyMonotonicUsage(dagMem.ConversationID, lsclient.TokenUsage{InputTokens: 250, ModelCalls: 3})
	h.mgr.RetireMemberUsageSegmentsLocked(ls, dagMem, UsageCloseRetire, getNow())
	ls.mu.Unlock()

	// 5. Shared-conversation overlap deduplication vs sequential reuse.
	sharedConv := "conv-shared-dedup"
	h.mgr.usageTracker.ApplyMonotonicUsage(sharedConv, lsclient.TokenUsage{InputTokens: 100, ModelCalls: 1})
	mA := &MemberRecord{Name: "m-shared-a", Role: RoleWorker, ConversationID: sharedConv, ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext}
	mB := &MemberRecord{Name: "m-shared-b", Role: RoleVerifier, ConversationID: sharedConv, ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext}
	wA := h.mgr.openUsageWindow(ls, nil, mA, "t-overlap-a", UsageRoleWorker, 1, getNow())
	wB := h.mgr.openUsageWindow(ls, nil, mB, "t-overlap-b", UsageRoleVerifier, 1, getNow())
	h.mgr.usageTracker.ApplyMonotonicUsage(sharedConv, lsclient.TokenUsage{InputTokens: 900, OutputTokens: 100, ModelCalls: 4})
	_, validA := h.mgr.endExperimentWindowWithReason(ls, nil, mA, wA, UsageCloseReport, "", getNow())
	_, validB := h.mgr.endExperimentWindowWithReason(ls, nil, mB, wB, UsageCloseReview, "", getNow())
	wantTrue(t, !validA && !validB, "overlapping shared-conversation segments must both be invalid")

	// Sequential reuse on the SAME sharedConv after both closed must succeed with exact delta.
	wSeq := h.mgr.openUsageWindow(ls, nil, mA, "t-seq-reuse", UsageRoleWorker, 1, getNow())
	h.mgr.usageTracker.ApplyMonotonicUsage(sharedConv, lsclient.TokenUsage{InputTokens: 1100, OutputTokens: 150, ModelCalls: 6})
	_, validSeq := h.mgr.endExperimentWindowWithReason(ls, nil, mA, wSeq, UsageCloseReport, "", getNow())
	wantTrue(t, validSeq, "sequential reuse after overlap clears must produce valid segment")

	// 6. remote_gap: Comlink remote member without remote usage telemetry.
	mRem := &MemberRecord{Name: "m-remote", Role: RoleWorker, Transport: TransportComlink, ComlinkPeer: "peer-east", ConversationID: "conv-rem-1", ModelEnum: synthCodeOpusHigh, ModelLabel: "Claude Opus (High)", BucketID: synthBucket3P}
	wRem := h.mgr.openUsageWindow(ls, nil, mRem, "t-remote-gap", UsageRoleWorker, 1, getNow())
	_, validRem := h.mgr.endExperimentWindowWithReason(ls, nil, mRem, wRem, UsageCloseReport, "", getNow())
	wantTrue(t, !validRem, "remote member without telemetry must be invalid (remote_gap)")

	// 7. counter_reset: end counter drops below start counter.
	resetConv := "conv-counter-reset"
	h.mgr.usageTracker.ApplyMonotonicUsage(resetConv, lsclient.TokenUsage{InputTokens: 1000, OutputTokens: 200, ModelCalls: 5})
	mRst := &MemberRecord{Name: "m-cnt-reset", Role: RoleWorker, ConversationID: resetConv, ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext}
	wRst := h.mgr.openUsageWindow(ls, nil, mRst, "t-cnt-reset", UsageRoleWorker, 1, getNow())
	h.mgr.usageTracker.mu.Lock()
	ent := h.mgr.usageTracker.cache["conv:"+resetConv]
	ent.highWater = lsclient.TokenUsage{InputTokens: 100, OutputTokens: 20, ModelCalls: 1}
	h.mgr.usageTracker.cache["conv:"+resetConv] = ent
	h.mgr.usageTracker.mu.Unlock()
	_, validRst := h.mgr.endExperimentWindowWithReason(ls, nil, mRst, wRst, UsageCloseReport, "", getNow())
	wantTrue(t, !validRst, "decreased counter must fail with counter_reset")

	// 8. stale_usage: usage cache entry expires beyond usageConvTTL without updates.
	staleConv := "conv-stale"
	h.mgr.usageTracker.ApplyMonotonicUsage(staleConv, lsclient.TokenUsage{InputTokens: 200, OutputTokens: 50, ModelCalls: 2})
	mStale := &MemberRecord{Name: "m-stale", Role: RoleWorker, ConversationID: staleConv, ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext}
	wStale := h.mgr.openUsageWindow(ls, nil, mStale, "t-stale", UsageRoleWorker, 1, getNow())
	setNow(getNow().Add(usageConvTTL + 2*time.Minute)) // expires >30m while still before reset1? reset1 is t0+1h, now is t0+54m < reset1!
	_, validStale := h.mgr.endExperimentWindowWithReason(ls, nil, mStale, wStale, UsageCloseReport, "", getNow())
	wantTrue(t, !validStale, "expired usage cache must fail with stale_usage")

	// 9. reset_boundary: clean split at reset1 (crosses_reset=false) + late split past reset1 (crosses_reset=true).
	splitConv := "conv-reset-split"
	setNow(t0.Add(55 * time.Minute))
	h.mgr.usageTracker.ApplyMonotonicUsage(splitConv, lsclient.TokenUsage{InputTokens: 100, OutputTokens: 10, ModelCalls: 1})
	mSplit := &MemberRecord{Name: "m-split", Role: RoleWorker, ConversationID: splitConv, ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext}
	wSplit := h.mgr.openUsageWindow(ls, nil, mSplit, "t-reset-clean", UsageRoleWorker, 1, getNow())
	setNow(reset1) // exactly at reset1 -> clean pre-reset segment (crosses_reset=false)!
	h.mgr.usageTracker.ApplyMonotonicUsage(splitConv, lsclient.TokenUsage{InputTokens: 350, OutputTokens: 60, ModelCalls: 3})
	splitN := h.mgr.SplitUsageSegmentsOnResetBoundary(synthBucketFlashNext, reset2, reset1)
	wantTrue(t, splitN >= 1, "expected >=1 split segment at reset boundary")
	// Post-reset segment continues cleanly under reset2.
	setNow(reset1.Add(10 * time.Minute))
	h.mgr.usageTracker.ApplyMonotonicUsage(splitConv, lsclient.TokenUsage{InputTokens: 550, OutputTokens: 110, ModelCalls: 5})
	_, validPost := h.mgr.endExperimentWindowWithReason(ls, nil, mSplit, wSplit, UsageCloseReport, "", getNow())
	wantTrue(t, validPost, "post-reset segment after clean split must be valid")

	// Late split strictly after reset1 -> crosses_reset=true.
	lateConv := "conv-reset-late"
	setNow(t0.Add(58 * time.Minute))
	setBucketQuota(mods, synthBucket3P, 70.0, reset1)
	h.mgr.bucketCtrl.UpdateFromModels(mods)
	h.mgr.usageTracker.ApplyMonotonicUsage(lateConv, lsclient.TokenUsage{InputTokens: 100, OutputTokens: 20, ModelCalls: 1})
	mLate := &MemberRecord{Name: "m-late", Role: RoleWorker, ConversationID: lateConv, ModelEnum: synthCodeOpusHigh, ModelLabel: "Claude Opus (High)", BucketID: synthBucket3P}
	wLate := h.mgr.openUsageWindow(ls, nil, mLate, "t-reset-late", UsageRoleWorker, 1, getNow())
	lateTime := reset1.Add(3 * time.Minute)
	setNow(lateTime)
	h.mgr.usageTracker.ApplyMonotonicUsage(lateConv, lsclient.TokenUsage{InputTokens: 500, OutputTokens: 100, ModelCalls: 3})
	lateN := h.mgr.SplitUsageSegmentsOnResetBoundary(synthBucket3P, reset2, lateTime)
	wantTrue(t, lateN >= 1, "expected late reset split")
	_, _ = h.mgr.endExperimentWindowWithReason(ls, nil, mLate, wLate, UsageCloseCancel, "", lateTime)

	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments usage segments")

	segs, err := st.ListUsageSegments(ctx, decisions.UsageSegmentFilter{SwarmID: f.id})
	noErr(t, err, "ListUsageSegments")
	wantTrue(t, len(segs) >= 16, "expected >=16 usage segments, got %d", len(segs))

	closeReasons := make(map[string]int)
	invalidReasons := make(map[string]int)
	roleGroups := make(map[string]int)
	byTask := make(map[string][]decisions.UsageSegment)
	for _, s := range segs {
		wantEq(t, s.SchemaVersion, UsageSegmentSchemaVersion, "segment schema_version")
		closeReasons[s.CloseReason]++
		roleGroups[s.RoleGroup]++
		if s.InvalidityReason != "" {
			invalidReasons[s.InvalidityReason]++
		}
		byTask[s.TaskName] = append(byTask[s.TaskName], s)
	}

	// Assert all 7 lifecycle close reasons were persisted.
	for _, cr := range []string{
		UsageCloseModelSwitch, UsageCloseReport, UsageCloseReview,
		UsageCloseHandoff, UsageCloseCancel, UsageCloseRetire, UsageCloseResetBoundary,
	} {
		wantTrue(t, closeReasons[cr] > 0, "expected close_reason=%q to be persisted (got map=%v)", cr, closeReasons)
	}
	// Assert all 4 role groups were persisted.
	for _, rg := range []string{UsageRoleWorker, UsageRoleVerifier, UsageRoleCoordinator, UsageRoleDAGNode} {
		wantTrue(t, roleGroups[rg] > 0, "expected role_group=%q to be persisted (got map=%v)", rg, roleGroups)
	}
	// Assert all 8 exact invalidity_reason codes were persisted.
	for _, ir := range []string{
		UsageInvalidUnknownCounter, UsageInvalidMissingVerifierBound, UsageInvalidOverlap,
		UsageInvalidStaleUsage, UsageInvalidRemoteGap, UsageInvalidCounterReset,
		UsageInvalidUnobservedModelSwitch, UsageInvalidCrossesReset,
	} {
		wantTrue(t, invalidReasons[ir] > 0, "expected invalidity_reason=%q to be persisted (got map=%v)", ir, invalidReasons)
	}

	// Verify t-ok segments have exact call counters and zero invalidity.
	var okSwitch, okReport, okReview *decisions.UsageSegment
	for i := range byTask["t-ok"] {
		s := &byTask["t-ok"][i]
		switch s.CloseReason {
		case UsageCloseModelSwitch:
			okSwitch = s
		case UsageCloseReport:
			okReport = s
		case UsageCloseReview:
			okReview = s
		}
	}
	wantTrue(t, okSwitch != nil && okSwitch.ModelCalls == 2 && okSwitch.CallsValid && okSwitch.InvalidityReason == "",
		"t-ok model_switch segment mismatch: %+v", okSwitch)
	wantTrue(t, okReport != nil && okReport.ModelCalls == 2 && okReport.CallsValid && okReport.InvalidityReason == "" && !okReport.CrossesReset,
		"t-ok report segment mismatch (must tolerate +2m reset_at jitter): %+v", okReport)
	wantTrue(t, okReview != nil && okReview.RoleGroup == UsageRoleVerifier && okReview.WTUValid && okReview.InvalidityReason == "",
		"t-ok review segment mismatch: %+v", okReview)

	// Verify unknown_counter NEVER inferred ModelCalls from tokens on calls-unit bucket.
	var unkSeg *decisions.UsageSegment
	for i := range byTask["t-unk-calls"] {
		if byTask["t-unk-calls"][i].RoleGroup == UsageRoleWorker {
			unkSeg = &byTask["t-unk-calls"][i]
		}
	}
	wantTrue(t, unkSeg != nil && unkSeg.ModelCalls == 0 && !unkSeg.CallsValid && unkSeg.InvalidityReason == UsageInvalidUnknownCounter,
		"calls-unit segment with 0 ModelCalls must not infer calls from tokens: %+v", unkSeg)

	// Verify overlap zeroed both concurrent segments while sequential reuse kept exact delta.
	for _, tn := range []string{"t-overlap-a", "t-overlap-b"} {
		wantEq(t, len(byTask[tn]), 1, tn+" segment count")
		s := byTask[tn][0]
		wantEq(t, s.InvalidityReason, UsageInvalidOverlap, tn+" overlap reason")
		wantTrue(t, s.InputTokens == 0 && s.OutputTokens == 0 && s.ModelCalls == 0 && s.WTUEst == 0 && !s.WTUValid && !s.CallsValid,
			"%s overlap must zero all deltas: %+v", tn, s)
	}
	wantEq(t, len(byTask["t-seq-reuse"]), 1, "t-seq-reuse segment count")
	wantTrue(t, byTask["t-seq-reuse"][0].InvalidityReason == "" && byTask["t-seq-reuse"][0].ModelCalls == 2 && byTask["t-seq-reuse"][0].InputTokens == 200,
		"sequential reuse must have exact non-overlapping delta: %+v", byTask["t-seq-reuse"][0])

	// Verify remote_gap scope key and clean vs late reset_boundary.
	wantEq(t, byTask["t-remote-gap"][0].ScopeKey, "comlink:peer-east", "remote_gap scope_key")
	wantEq(t, byTask["t-remote-gap"][0].InvalidityReason, UsageInvalidRemoteGap, "remote_gap reason")

	var cleanPre, cleanPost *decisions.UsageSegment
	for i := range byTask["t-reset-clean"] {
		s := &byTask["t-reset-clean"][i]
		if s.CloseReason == UsageCloseResetBoundary {
			cleanPre = s
		} else if s.CloseReason == UsageCloseReport {
			cleanPost = s
		}
	}
	wantTrue(t, cleanPre != nil && !cleanPre.CrossesReset && cleanPre.InvalidityReason == "" && cleanPre.ModelCalls == 2 && cleanPre.InputTokens == 250,
		"clean pre-reset split mismatch: %+v", cleanPre)
	wantTrue(t, cleanPost != nil && !cleanPost.CrossesReset && cleanPost.InvalidityReason == "" && cleanPost.ModelCalls == 2 && cleanPost.InputTokens == 200,
		"clean post-reset segment mismatch: %+v", cleanPost)

	var latePre *decisions.UsageSegment
	for i := range byTask["t-reset-late"] {
		if byTask["t-reset-late"][i].CloseReason == UsageCloseResetBoundary {
			latePre = &byTask["t-reset-late"][i]
		}
	}
	wantTrue(t, latePre != nil && latePre.CrossesReset && latePre.InvalidityReason == UsageInvalidCrossesReset && latePre.InputTokens == 0,
		"late reset split must flag crosses_reset: %+v", latePre)

	// Verify INSERT OR IGNORE idempotency on duplicate segment_id.
	noErr(t, st.RecordUsageSegment(ctx, segs[0]), "duplicate RecordUsageSegment")
	segsAfterDup, err := st.ListUsageSegments(ctx, decisions.UsageSegmentFilter{SwarmID: f.id})
	noErr(t, err, "ListUsageSegments after duplicate")
	wantEq(t, len(segsAfterDup), len(segs), "duplicate segment_id must be ignored idempotently")
}

func TestExperimentEvent429AndFunnel_NoMultiExperimentMultiplication(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	h, tls, runner := newTaperTestHarness(t, &taperTestTransport{})
	st := runner.Store()
	reg := h.mgr.ExperimentRegistry()

	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	var (
		clkMu sync.Mutex
		now   = t0
	)
	getNow := func() time.Time {
		clkMu.Lock()
		defer clkMu.Unlock()
		return now
	}
	setNow := func(ts time.Time) {
		clkMu.Lock()
		now = ts
		clkMu.Unlock()
	}
	h.mgr.bucketCtrl.SetClockForTests(getNow)
	h.mgr.usageTracker.nowFn = getNow

	mods := makeCatalogWith(t0, map[string]float64{
		synthBucketAlpha:     80.0,
		synthBucketFlashNext: 88.0,
		synthBucketProNext:   82.0,
		synthBucket3P:        74.0,
	})
	tls.setModels(mods)
	h.mgr.bucketCtrl.UpdateFromModels(mods)

	// Register 3 concurrent orthogonal experiments (would cause 3x multiplication without unit_key dedup).
	expIDs := []string{"exp-funnel-a", "exp-funnel-b", "exp-funnel-c"}
	for i, eid := range expIDs {
		_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
			ID:           eid,
			FlagKey:      fmt.Sprintf("funnel.flag.%d", i),
			Layer:        fmt.Sprintf("layer-%d", i),
			LayerMode:    decisions.LayerModeOrthogonal,
			TreatmentPct: 100,
			State:        decisions.ExperimentStateRunning,
		})
		noErr(t, err, "upsert "+eid)
	}
	noErr(t, h.mgr.RefreshExperimentCache(ctx), "RefreshExperimentCache")

	f := h.initSwarm("conv-coord-funnel", "Event 429 & Funnel", "Verify event-level 429s and deduplicated funnel", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	w1 := spawnTaperable(f, "w1", "opus-high")
	w2 := spawnTaperable(f, "w2", "opus-high")
	v1 := spawnParked(f, "v1", RoleVerifier, "opus-low")
	bid := h.mgr.memberBucketID(w1)
	wantTrue(t, bid != "", "expected worker bucket_id")

	// Pre-claim 429 event (before t1 claims): must NOT be attributed to t1.
	h.mgr.RecordQuota429Event(f.id, "t-pre", w1.Name, bid, "anthropic", w1.ModelEnum)
	setNow(t0.Add(1 * time.Minute))

	// Task 1 (accepted): suffers 2 event-level 429s, then 20m pass (exceeding AIMD 5m decay window!).
	h.mgr.usageTracker.ApplyMonotonicUsage(w1.ConversationID, lsclient.TokenUsage{InputTokens: 100, ModelCalls: 1})
	h.mgr.usageTracker.ApplyMonotonicUsage(v1.ConversationID, lsclient.TokenUsage{OutputTokens: 50, ModelCalls: 1})
	f.task("t1", "accepted task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t1", w1.Name)
	setNow(t0.Add(2 * time.Minute))
	h.mgr.RecordQuota429Event(f.id, "t1", w1.Name, bid, "anthropic", w1.ModelEnum)
	h.mgr.RecordQuota429Event(f.id, "t1", w1.Name, bid, "anthropic", w1.ModelEnum)
	// Advance +20m so AIMD sliding window would have decayed to 0, proving event-level persistence works.
	setNow(t0.Add(22 * time.Minute))
	h.mgr.usageTracker.ApplyMonotonicUsage(w1.ConversationID, lsclient.TokenUsage{InputTokens: 1100, ModelCalls: 3})
	f.report(w1.Name, "t1", "done t1")
	h.mgr.usageTracker.ApplyMonotonicUsage(v1.ConversationID, lsclient.TokenUsage{OutputTokens: 250, ModelCalls: 2})
	f.review(v1.Name, "t1", false, "ok")
	f.resolve("t1", "accept", "ok")

	// Duplicate terminal finalize on t1 must remain idempotent and not mutate accepted funnel outcome.
	ls := f.live()
	ls.mu.Lock()
	h.mgr.onExperimentTaskFinalizedLocked(ls, ls.aggregate.Task("t1"), w1.Name, "incomplete", false)
	ls.mu.Unlock()

	// Task 2 (incomplete): 1 task-tagged 429 via bucketCtrl.Record429 + 1 unrelated task 429 on same bucket.
	setNow(t0.Add(25 * time.Minute))
	f.task("t2", "incomplete task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t2", w1.Name)
	setNow(t0.Add(26 * time.Minute))
	h.mgr.bucketCtrl.Record429(bid, "anthropic", f.id, "t2", w1.Name, w1.ModelEnum)
	h.mgr.bucketCtrl.Record429(bid, "anthropic", f.id, "t-other-concurrent", "w-other", w1.ModelEnum)
	setNow(t0.Add(27 * time.Minute))
	h.mgr.usageTracker.ApplyMonotonicUsage(w1.ConversationID, lsclient.TokenUsage{InputTokens: 1600, ModelCalls: 4})
	f.resolve("t2", "incomplete", "aborted")

	// Task 3 (censored via AutoReclaim rework never reaching terminal settlement).
	setNow(t0.Add(30 * time.Minute))
	f.task("t3", "rework censored task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t3", w1.Name)
	h.mgr.usageTracker.ApplyMonotonicUsage(w1.ConversationID, lsclient.TokenUsage{InputTokens: 1900, ModelCalls: 5})
	f.report(w1.Name, "t3", "draft gen1")
	h.mgr.usageTracker.ApplyMonotonicUsage(v1.ConversationID, lsclient.TokenUsage{OutputTokens: 350, ModelCalls: 3})
	f.review(v1.Name, "t3", true, "needs rework")
	f.resolve("t3", "reject", "retry gen2", func(r *ResolveTaskRequest) { r.AutoReclaim = true })

	// Task 4 (censored: claimed on w2 while w1 holds t3 rework, never reported or settled).
	setNow(t0.Add(32 * time.Minute))
	f.task("t4", "in-flight censored task", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t4", w2.Name)

	noErr(t, h.mgr.bucketCtrl.FlushTelemetry(ctx), "FlushTelemetry")
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments")

	// Verify event-level 429 rows: exactly 5 physical events (1 pre + 2 t1 + 1 t2 + 1 t-other), never 3x multiplied.
	evs429, err := st.ListQuota429Events(ctx, decisions.Quota429Filter{SwarmID: f.id})
	noErr(t, err, "ListQuota429Events")
	wantEq(t, len(evs429), 5, "physical 429 events must not be multiplied by experiment count")

	// Verify t1 and t2 trials got exact task-isolated event-level 429 counts.
	allTrials, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{SwarmID: f.id})
	noErr(t, err, "ListExperimentTrials")
	wantEq(t, len(allTrials), 6, "2 terminal tasks x 3 experiments = 6 raw trial rows")
	for _, tr := range allTrials {
		switch tr.TaskName {
		case "t1":
			wantEq(t, tr.Bucket429Count, 2, "t1 must retain both 429 events past AIMD 5m decay")
			wantTrue(t, tr.Accepted, "t1 remains accepted after duplicate finalize")
		case "t2":
			wantEq(t, tr.Bucket429Count, 1, "t2 must isolate its 1 429 event from t-other-concurrent")
			wantTrue(t, !tr.Accepted, "t2 non-accepted")
		default:
			t.Fatalf("unexpected terminal trial for censored task %q", tr.TaskName)
		}
	}

	// Verify DeduplicateExperimentTrialsByUnit collapses 6 raw rows into 2 canonical physical units.
	dedup := DeduplicateExperimentTrialsByUnit(allTrials)
	wantEq(t, len(dedup), 2, "deduplicated physical task count")
	wantEq(t, dedup[0].TaskName, "t1", "canonical unit 0")
	wantEq(t, dedup[1].TaskName, "t2", "canonical unit 1")

	// Verify UsageSegments were NOT multiplied 3x across the 3 active experiments.
	segsT1, err := st.ListUsageSegments(ctx, decisions.UsageSegmentFilter{SwarmID: f.id, TaskName: "t1"})
	noErr(t, err, "ListUsageSegments t1")
	wantEq(t, len(segsT1), 2, "t1 must persist exactly 2 physical usage segments (1 worker + 1 verifier), not 3x")

	// Verify assignment->terminal/censored funnel without multi-experiment multiplication.
	funnel, err := h.mgr.ComputeExperimentFunnel(ctx, f.id)
	noErr(t, err, "ComputeExperimentFunnel")
	wantEq(t, funnel.AssignedUnits, 4, "assigned physical units")
	wantEq(t, funnel.TerminalUnits, 2, "terminal physical units")
	wantEq(t, funnel.AcceptedUnits, 1, "accepted physical units")
	wantEq(t, funnel.NonAcceptedUnits, 1, "non-accepted physical units")
	wantEq(t, funnel.CensoredUnits, 2, "censored physical units (t3 rework + t4 in-flight)")
	wantEq(t, funnel.RawTrialRows, 6, "raw trial rows")
	wantEq(t, funnel.DeduplicatedBucket429s, 3, "deduplicated 429s = 2 (t1) + 1 (t2), NOT 3x=9")
	wantTrue(t, math.Abs(funnel.CompletionRate-0.5) < 1e-9, "completion_rate=%v want 0.5", funnel.CompletionRate)
	wantTrue(t, math.Abs(funnel.CensoredRate-0.5) < 1e-9, "censored_rate=%v want 0.5", funnel.CensoredRate)
	wantEq(t, len(funnel.ByExperiment), 3, "per-experiment breakdown count")
	for _, eid := range expIDs {
		b, ok := funnel.ByExperiment[eid]
		wantTrue(t, ok, "missing breakdown for %s", eid)
		wantEq(t, b.Assigned, 4, eid+" assigned")
		wantEq(t, b.Terminal, 2, eid+" terminal")
		wantEq(t, b.Accepted, 1, eid+" accepted")
		wantEq(t, b.NonAccepted, 1, eid+" non-accepted")
		wantEq(t, b.Censored, 2, eid+" censored")
	}
}

func TestExperimentUsageSegments_ConcurrentResetSplitAnd429Race(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	h, tls, runner := newTaperTestHarness(t, &taperTestTransport{})
	st := runner.Store()

	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	reset1 := t0.Add(1 * time.Hour)
	reset2 := t0.Add(6 * time.Hour)
	h.mgr.bucketCtrl.SetClockForTests(func() time.Time { return t0 })
	h.mgr.usageTracker.nowFn = func() time.Time { return t0 }

	mods := makeCatalogWith(t0, map[string]float64{
		synthBucketFlashNext: 85.0,
		synthBucket3P:        75.0,
	})
	setBucketQuota(mods, synthBucketFlashNext, 85.0, reset1)
	tls.setModels(mods)
	h.mgr.bucketCtrl.UpdateFromModels(mods)

	f := h.initSwarm("conv-coord-race-seg", "Concurrent Segment Race", "Verify race-free reset splits, 429s, and funnel reads", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	ls := f.live()

	var wg sync.WaitGroup
	for g := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			conv := fmt.Sprintf("conv-race-%d", id)
			mem := &MemberRecord{
				Name:           fmt.Sprintf("w-race-%d", id),
				Role:           RoleWorker,
				ConversationID: conv,
				ModelEnum:      synthCodeFlashNext,
				ModelLabel:     "Flash Next",
				BucketID:       synthBucketFlashNext,
			}
			for iter := range 15 {
				baseTok := int64((iter + 1) * 100)
				h.mgr.usageTracker.ApplyMonotonicUsage(conv, lsclient.TokenUsage{
					InputTokens: baseTok,
					ModelCalls:  iter + 1,
				})
				w := h.mgr.openUsageWindow(ls, nil, mem, fmt.Sprintf("t-race-%d-%d", id, iter), UsageRoleWorker, 1, t0)
				h.mgr.usageTracker.ApplyMonotonicUsage(conv, lsclient.TokenUsage{
					InputTokens: baseTok + 50,
					ModelCalls:  iter + 2,
				})
				if iter%3 == 0 {
					h.mgr.RecordQuota429Event(f.id, fmt.Sprintf("t-race-%d-%d", id, iter), mem.Name, synthBucketFlashNext, "google", synthCodeFlashNext)
				}
				_, _ = h.mgr.endExperimentWindowWithReason(ls, nil, mem, w, UsageCloseReport, "", t0)
			}
		}(g)
	}

	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 25 {
			h.mgr.SplitUsageSegmentsOnResetBoundary(synthBucketFlashNext, reset2, reset1)
		}
	}()
	go func() {
		defer wg.Done()
		for range 25 {
			_, _ = h.mgr.ComputeExperimentFunnel(ctx, f.id)
		}
	}()
	wg.Wait()

	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments race test")
	segs, err := st.ListUsageSegments(ctx, decisions.UsageSegmentFilter{SwarmID: f.id})
	noErr(t, err, "ListUsageSegments race test")
	wantTrue(t, len(segs) >= 90, "expected >=90 persisted race segments, got %d", len(segs))
	evs, err := st.ListQuota429Events(ctx, decisions.Quota429Filter{SwarmID: f.id})
	noErr(t, err, "ListQuota429Events race test")
	wantEq(t, len(evs), 30, "expected exact 30 concurrent 429 events")
}

func TestExperimentUsageSegments_MissingBaselineFailsClosedOnCloseAndSplit(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	h, tls, runner := newTaperTestHarness(t, &taperTestTransport{})
	st := runner.Store()

	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	reset1 := t0.Add(1 * time.Hour)
	reset2 := t0.Add(6 * time.Hour)
	var (
		clkMu sync.Mutex
		now   = t0
	)
	getNow := func() time.Time {
		clkMu.Lock()
		defer clkMu.Unlock()
		return now
	}
	setNow := func(ts time.Time) {
		clkMu.Lock()
		now = ts
		clkMu.Unlock()
	}
	h.mgr.bucketCtrl.SetClockForTests(getNow)
	h.mgr.usageTracker.nowFn = getNow

	mods := makeCatalogWith(t0, map[string]float64{
		synthBucketFlashNext: 85.0,
		synthBucket3P:        75.0,
	})
	setBucketQuota(mods, synthBucketFlashNext, 85.0, reset1)
	setBucketQuota(mods, synthBucket3P, 75.0, reset1)
	tls.setModels(mods)
	h.mgr.bucketCtrl.UpdateFromModels(mods)

	f := h.initSwarm("conv-coord-missing-base", "Missing Baseline Guard", "Reject missing baselines on close and split unless proven fresh zero", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	ls := f.live()

	// 1. Reused/warm local conversation absent from UsageTracker at open -> later reports 30 historical calls.
	// Must fail closed with unknown_counter and 0 credited calls/tokens (never credit all 30).
	reusedConv := "conv-reused-absent-30"
	mReused := &MemberRecord{
		Name:             "w-reused",
		Role:             RoleWorker,
		ConversationID:   reusedConv,
		ModelEnum:        synthCodeFlashNext,
		ModelLabel:       "Flash Next",
		BucketID:         synthBucketFlashNext,
		StartParked:      false,
		KickoffDelivered: true,
		TasksCompleted:   2,
	}
	wReused := h.mgr.openUsageWindow(ls, nil, mReused, "t-reused-30", UsageRoleWorker, 1, getNow())
	h.mgr.usageTracker.ApplyMonotonicUsage(reusedConv, lsclient.TokenUsage{InputTokens: 30000, OutputTokens: 6000, ModelCalls: 30})
	wtuReused, validReused := h.mgr.endExperimentWindowWithReason(ls, nil, mReused, wReused, UsageCloseReport, "", getNow())
	wantTrue(t, !validReused && wtuReused == 0, "reused conv with missing baseline must fail closed (wtu=%v valid=%v)", wtuReused, validReused)

	// 2. Inherited, forked, and coordinator conversations absent at open must also fail closed.
	for _, tc := range []struct {
		task string
		mem  *MemberRecord
	}{
		{
			task: "t-inherited-30",
			mem: &MemberRecord{
				Name: "w-inh", Role: RoleWorker, ConversationID: "conv-inh-30",
				ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext,
				StartParked: true, Inherited: true,
			},
		},
		{
			task: "t-forked-30",
			mem: &MemberRecord{
				Name: "w-fork", Role: RoleWorker, ConversationID: "conv-fork-30",
				ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext,
				StartParked: true, ForkSourceConvID: "conv-parent-hist",
			},
		},
		{
			task: "t-coord-30",
			mem: &MemberRecord{
				Name: RoleCoordinator, Role: RoleCoordinator, ConversationID: "conv-coord-hist-30",
				ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext,
				StartParked: true,
			},
		},
	} {
		w := h.mgr.openUsageWindow(ls, nil, tc.mem, tc.task, "", 1, getNow())
		h.mgr.usageTracker.ApplyMonotonicUsage(tc.mem.ConversationID, lsclient.TokenUsage{InputTokens: 30000, ModelCalls: 30})
		wtu, valid := h.mgr.endExperimentWindowWithReason(ls, nil, tc.mem, w, UsageCloseReport, "", getNow())
		wantTrue(t, !valid && wtu == 0, "%s missing baseline must fail closed", tc.task)
	}

	// 3. Previously observed conversation evicted from UsageTracker cache cannot re-claim fresh zero.
	evictConv := "conv-seen-evicted"
	mFreshFirst := &MemberRecord{
		Name: "w-evict-1", Role: RoleWorker, ConversationID: evictConv,
		ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext,
		StartParked: true,
	}
	wFirst := h.mgr.openUsageWindow(ls, nil, mFreshFirst, "t-evict-first", UsageRoleWorker, 1, getNow())
	h.mgr.usageTracker.ApplyMonotonicUsage(evictConv, lsclient.TokenUsage{InputTokens: 500, OutputTokens: 100, ModelCalls: 2})
	_, validFirst := h.mgr.endExperimentWindowWithReason(ls, nil, mFreshFirst, wFirst, UsageCloseReport, "", getNow())
	wantTrue(t, validFirst, "proven fresh zero first segment must succeed")

	h.mgr.usageTracker.mu.Lock()
	delete(h.mgr.usageTracker.cache, "conv:"+evictConv)
	h.mgr.usageTracker.mu.Unlock()
	mFreshSecond := &MemberRecord{
		Name: "w-evict-2", Role: RoleWorker, ConversationID: evictConv,
		ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext,
		StartParked: true,
	}
	wSecond := h.mgr.openUsageWindow(ls, nil, mFreshSecond, "t-evict-second", UsageRoleWorker, 1, getNow())
	h.mgr.usageTracker.ApplyMonotonicUsage(evictConv, lsclient.TokenUsage{InputTokens: 30000, ModelCalls: 30})
	wtuSecond, validSecond := h.mgr.endExperimentWindowWithReason(ls, nil, mFreshSecond, wSecond, UsageCloseReport, "", getNow())
	wantTrue(t, !validSecond && wtuSecond == 0, "previously seen evicted conv must reject missing baseline")

	// 4. SplitUsageSegmentsOnResetBoundary must carry startKnown for BOTH pre-reset and post-reset segments.
	// 4a: Missing baseline at open -> 30 historical calls arrive -> split -> pre-reset rejected, post-reset clean.
	splitMissingConv := "conv-split-missing-start"
	mSplitMissing := &MemberRecord{
		Name: "w-split-miss", Role: RoleWorker, ConversationID: splitMissingConv,
		ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext,
		StartParked: false, KickoffDelivered: true,
	}
	wSplitMissing := h.mgr.openUsageWindow(ls, nil, mSplitMissing, "t-split-missing-start", UsageRoleWorker, 1, getNow())
	setNow(reset1.Add(-5 * time.Minute))
	h.mgr.usageTracker.ApplyMonotonicUsage(splitMissingConv, lsclient.TokenUsage{InputTokens: 30000, OutputTokens: 3000, ModelCalls: 30})
	setNow(reset1)
	wantTrue(t, h.mgr.SplitUsageSegmentsOnResetBoundary(synthBucketFlashNext, reset2, reset1) >= 1, "expected split for missing-start window")
	// Post-reset window now has a known baseline (30000 in, 30 calls) and records only the 2 new calls.
	setNow(reset1.Add(5 * time.Minute))
	h.mgr.usageTracker.ApplyMonotonicUsage(splitMissingConv, lsclient.TokenUsage{InputTokens: 30500, OutputTokens: 3100, ModelCalls: 32})
	_, validSplitMissingTask := h.mgr.endExperimentWindowWithReason(ls, nil, mSplitMissing, wSplitMissing, UsageCloseReport, "", getNow())
	wantTrue(t, !validSplitMissingTask, "task-level WTU remains invalid when pre-reset segment lacked baseline")

	// 4b: Known start -> cache evicted BEFORE split -> post-reset inherits startKnown=false -> rejects 40 historical calls.
	splitEvictConv := "conv-split-evict-mid"
	setNow(t0.Add(30 * time.Minute))
	h.mgr.usageTracker.ApplyMonotonicUsage(splitEvictConv, lsclient.TokenUsage{InputTokens: 100, ModelCalls: 1})
	mSplitEvict := &MemberRecord{
		Name: "w-split-evict", Role: RoleWorker, ConversationID: splitEvictConv,
		ModelEnum: synthCodeOpusHigh, ModelLabel: "Claude Opus (High)", BucketID: synthBucket3P,
	}
	wSplitEvict := h.mgr.openUsageWindow(ls, nil, mSplitEvict, "t-split-evict-mid", UsageRoleWorker, 1, getNow())
	h.mgr.usageTracker.mu.Lock()
	delete(h.mgr.usageTracker.cache, "conv:"+splitEvictConv)
	h.mgr.usageTracker.mu.Unlock()
	setNow(reset1)
	wantTrue(t, h.mgr.SplitUsageSegmentsOnResetBoundary(synthBucket3P, reset2, reset1) >= 1, "expected split for mid-evicted window")
	setNow(reset1.Add(5 * time.Minute))
	h.mgr.usageTracker.ApplyMonotonicUsage(splitEvictConv, lsclient.TokenUsage{InputTokens: 40000, OutputTokens: 5000, ModelCalls: 40})
	wtuEvictMid, validEvictMid := h.mgr.endExperimentWindowWithReason(ls, nil, mSplitEvict, wSplitEvict, UsageCloseReport, "", getNow())
	wantTrue(t, !validEvictMid && wtuEvictMid == 0, "post-split segment after unknown split baseline must fail closed")

	// 5. Remote Comlink member missing baseline at open, even when end snapshot arrives -> remote_gap with 0 credited.
	remConv := "conv-rem-missing-base"
	mRem := &MemberRecord{
		Name: "w-rem-base", Role: RoleWorker, Transport: TransportComlink, ComlinkPeer: "peer-west",
		ConversationID: remConv, ModelEnum: synthCodeOpusHigh, ModelLabel: "Claude Opus (High)", BucketID: synthBucket3P,
		StartParked: true,
	}
	wRem := h.mgr.openUsageWindow(ls, nil, mRem, "t-rem-missing-base", UsageRoleWorker, 1, getNow())
	h.mgr.dynamicModel.mu.Lock()
	h.mgr.dynamicModel.remoteProgress[remoteMemberKey{swarmID: f.id, memberName: normalizeMemberName(mRem.Name)}] = &remoteProgressState{
		snap:     RemoteTaskProgressSnapshot{ConvID: remConv, TaskName: "t-rem-missing-base", Generation: 1},
		usage:    lsclient.TokenUsage{InputTokens: 20000, OutputTokens: 4000, ModelCalls: 20},
		hasUsage: true,
	}
	h.mgr.dynamicModel.mu.Unlock()
	wtuRem, validRem := h.mgr.endExperimentWindowWithReason(ls, nil, mRem, wRem, UsageCloseReport, "", getNow())
	wantTrue(t, !validRem && wtuRem == 0, "remote member with missing baseline must fail with remote_gap")

	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments missing baseline test")
	segs, err := st.ListUsageSegments(ctx, decisions.UsageSegmentFilter{SwarmID: f.id})
	noErr(t, err, "ListUsageSegments")
	byTask := make(map[string][]decisions.UsageSegment)
	for _, s := range segs {
		byTask[s.TaskName] = append(byTask[s.TaskName], s)
	}

	assertRejectedZero := func(task, wantReason string) {
		t.Helper()
		wantEq(t, len(byTask[task]), 1, task+" segment count")
		s := byTask[task][0]
		wantEq(t, s.InvalidityReason, wantReason, task+" invalidity_reason")
		wantTrue(t, s.ModelCalls == 0 && s.InputTokens == 0 && s.OutputTokens == 0 && s.WTUEst == 0 && !s.CallsValid && !s.WTUValid,
			"%s must zero all deltas: %+v", task, s)
	}
	assertRejectedZero("t-reused-30", UsageInvalidUnknownCounter)
	assertRejectedZero("t-inherited-30", UsageInvalidUnknownCounter)
	assertRejectedZero("t-forked-30", UsageInvalidUnknownCounter)
	assertRejectedZero("t-coord-30", UsageInvalidUnknownCounter)
	assertRejectedZero("t-evict-second", UsageInvalidUnknownCounter)
	assertRejectedZero("t-rem-missing-base", UsageInvalidRemoteGap)

	// Verify proven fresh zero first segment succeeded with exact delta.
	wantEq(t, len(byTask["t-evict-first"]), 1, "t-evict-first count")
	wantTrue(t, byTask["t-evict-first"][0].InvalidityReason == "" && byTask["t-evict-first"][0].ModelCalls == 2 && byTask["t-evict-first"][0].InputTokens == 500,
		"proven fresh zero segment mismatch: %+v", byTask["t-evict-first"][0])

	// Verify 4a: pre-reset rejected as unknown_counter (0 calls), post-reset clean (2 calls, 500 in).
	var pre4a, post4a *decisions.UsageSegment
	for i := range byTask["t-split-missing-start"] {
		s := &byTask["t-split-missing-start"][i]
		if s.CloseReason == UsageCloseResetBoundary {
			pre4a = s
		} else if s.CloseReason == UsageCloseReport {
			post4a = s
		}
	}
	wantTrue(t, pre4a != nil && pre4a.InvalidityReason == UsageInvalidUnknownCounter && pre4a.ModelCalls == 0 && pre4a.InputTokens == 0 && !pre4a.CallsValid && !pre4a.WTUValid,
		"4a pre-reset must reject missing baseline: %+v", pre4a)
	wantTrue(t, post4a != nil && post4a.InvalidityReason == "" && post4a.ModelCalls == 2 && post4a.InputTokens == 500 && post4a.CallsValid && post4a.WTUValid,
		"4a post-reset must record exact post-split delta: %+v", post4a)

	// Verify 4b: both pre-reset and post-reset rejected as unknown_counter with 0 credited.
	wantEq(t, len(byTask["t-split-evict-mid"]), 2, "4b segment count")
	for _, s := range byTask["t-split-evict-mid"] {
		wantEq(t, s.InvalidityReason, UsageInvalidUnknownCounter, "4b segment reason for "+s.CloseReason)
		wantTrue(t, s.ModelCalls == 0 && s.InputTokens == 0 && s.WTUEst == 0 && !s.CallsValid && !s.WTUValid,
			"4b segment must zero all deltas: %+v", s)
	}
}

func TestExperimentUsageSegments_SerializedCloseOpenNoDoubleCount(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	h, tls, runner := newTaperTestHarness(t, &taperTestTransport{})
	st := runner.Store()

	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	reset1 := t0.Add(2 * time.Hour)
	h.mgr.bucketCtrl.SetClockForTests(func() time.Time { return t0 })
	h.mgr.usageTracker.nowFn = func() time.Time { return t0 }

	mods := makeCatalogWith(t0, map[string]float64{
		synthBucketFlashNext: 90.0,
	})
	setBucketQuota(mods, synthBucketFlashNext, 90.0, reset1)
	tls.setModels(mods)
	h.mgr.bucketCtrl.UpdateFromModels(mods)

	f := h.initSwarm("conv-coord-serial", "Serialized Close/Open", "Prevent double-counting across close/open boundary on same conv", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	ls := f.live()

	// Part 1: Deterministic interleaving test matching the exact close->open->counter-advance race.
	// A begins closing while counter=10; B tries to open the same conv before A finishes sampling;
	// counter advances 10->11 before A reads ut.cache; A must sample 11 BEFORE B can acquire reg.mu,
	// so B starts at 11 (never 10) and call #11 is counted strictly once.
	convDet := "conv-serial-deterministic"
	h.mgr.usageTracker.ApplyMonotonicUsage(convDet, lsclient.TokenUsage{InputTokens: 1000, OutputTokens: 200, ModelCalls: 10})
	memA := &MemberRecord{Name: "w-ser-a", Role: RoleWorker, ConversationID: convDet, ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext}
	memB := &MemberRecord{Name: "w-ser-b", Role: RoleWorker, ConversationID: convDet, ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext}

	wA := h.mgr.openUsageWindow(ls, nil, memA, "t-ser-a", UsageRoleWorker, 1, t0)

	var armHook atomic.Bool
	aSampling := make(chan struct{})
	releaseA := make(chan struct{})
	h.mgr.usageTracker.nowFn = func() time.Time {
		if armHook.CompareAndSwap(true, false) {
			close(aSampling)
			<-releaseA
		}
		return t0
	}
	armHook.Store(true)

	aDone := make(chan struct{})
	go func() {
		defer close(aDone)
		_, _ = h.mgr.endExperimentWindowWithReason(ls, nil, memA, wA, UsageCloseReport, "", t0)
	}()

	<-aSampling

	// While A holds reg.mu and has not finished sampling endSnap yet, attempt to open B on convDet.
	bOpened := make(chan *experimentUsageWindow, 1)
	go func() {
		bOpened <- h.mgr.openUsageWindow(ls, nil, memB, "t-ser-b", UsageRoleWorker, 1, t0)
	}()

	select {
	case <-bOpened:
		t.Fatal("openUsageWindow on same conversation completed while close was still sampling")
	case <-time.After(25 * time.Millisecond):
		// Expected: B is serialized behind A's reg.mu critical section.
	}

	// Advance counter 10 -> 11 before releasing A so A observes call #11.
	h.mgr.usageTracker.ApplyMonotonicUsage(convDet, lsclient.TokenUsage{InputTokens: 1500, OutputTokens: 300, ModelCalls: 11})
	close(releaseA)

	<-aDone
	wB := <-bOpened
	wantTrue(t, wB != nil, "expected B window")
	wantEq(t, wB.startUsage.ModelCalls, 11, "B must sample baseline 11 strictly after A closed at 11")

	// Advance counter 11 -> 12 for B's own work and close B.
	h.mgr.usageTracker.ApplyMonotonicUsage(convDet, lsclient.TokenUsage{InputTokens: 1900, OutputTokens: 400, ModelCalls: 12})
	_, validB := h.mgr.endExperimentWindowWithReason(ls, nil, memB, wB, UsageCloseReport, "", t0)
	wantTrue(t, validB, "B must close cleanly with its own non-overlapping call #12")

	// Part 2: Concurrent close/open/counter-advance stress invariant on a shared conversation.
	h.mgr.usageTracker.nowFn = func() time.Time { return t0 }
	convStress := "conv-serial-stress"
	const initCalls = 10
	const initIn int64 = 1000
	curCalls := initCalls
	curIn := initIn
	var cntMu sync.Mutex
	advance := func() {
		cntMu.Lock()
		curCalls++
		curIn += 100
		c, in := curCalls, curIn
		cntMu.Unlock()
		h.mgr.usageTracker.ApplyMonotonicUsage(convStress, lsclient.TokenUsage{InputTokens: in, OutputTokens: 20, ModelCalls: c})
	}
	h.mgr.usageTracker.ApplyMonotonicUsage(convStress, lsclient.TokenUsage{InputTokens: initIn, OutputTokens: 20, ModelCalls: initCalls})
	memS1 := &MemberRecord{Name: "w-str-1", Role: RoleWorker, ConversationID: convStress, ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext}
	memS2 := &MemberRecord{Name: "w-str-2", Role: RoleWorker, ConversationID: convStress, ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext}

	for round := range 40 {
		w1 := h.mgr.openUsageWindow(ls, nil, memS1, fmt.Sprintf("t-str-a-%d", round), UsageRoleWorker, 1, t0)
		advance()
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			_, _ = h.mgr.endExperimentWindowWithReason(ls, nil, memS1, w1, UsageCloseReport, "", t0)
		}()
		go func(r int) {
			defer wg.Done()
			w2 := h.mgr.openUsageWindow(ls, nil, memS2, fmt.Sprintf("t-str-b-%d", r), UsageRoleWorker, 1, t0)
			advance()
			_, _ = h.mgr.endExperimentWindowWithReason(ls, nil, memS2, w2, UsageCloseReport, "", t0)
		}(round)
		go func() {
			defer wg.Done()
			advance()
		}()
		wg.Wait()
	}

	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments serialized close/open test")
	segs, err := st.ListUsageSegments(ctx, decisions.UsageSegmentFilter{SwarmID: f.id})
	noErr(t, err, "ListUsageSegments serialized test")

	var segA, segB *decisions.UsageSegment
	var stressValidCalls int
	var stressValidIn uint64
	var stressCount int
	for i := range segs {
		s := &segs[i]
		switch s.TaskName {
		case "t-ser-a":
			segA = s
		case "t-ser-b":
			segB = s
		default:
			if s.ConvID == convStress {
				stressCount++
				if s.InvalidityReason == "" {
					stressValidCalls += s.ModelCalls
					stressValidIn += s.InputTokens
				} else if s.InvalidityReason == UsageInvalidOverlap {
					wantTrue(t, s.ModelCalls == 0 && s.InputTokens == 0 && s.WTUEst == 0, "overlap must zero deltas: %+v", s)
				}
			}
		}
	}

	wantTrue(t, segA != nil && segA.InvalidityReason == "" && segA.ModelCalls == 1 && segA.InputTokens == 500 && segA.OutputTokens == 100,
		"deterministic segA must bill call #11 once: %+v", segA)
	wantTrue(t, segB != nil && segB.InvalidityReason == "" && segB.ModelCalls == 1 && segB.InputTokens == 400 && segB.OutputTokens == 100,
		"deterministic segB must bill call #12 once: %+v", segB)
	wantEq(t, segA.ModelCalls+segB.ModelCalls, 2, "zero double-counting across deterministic close/open boundary")

	cntMu.Lock()
	totalAdvancedCalls := curCalls - initCalls
	totalAdvancedIn := uint64(curIn - initIn)
	cntMu.Unlock()
	wantEq(t, stressCount, 80, "expected 80 stress segments across 40 rounds")
	wantTrue(t, stressValidCalls <= totalAdvancedCalls,
		"double-counting detected in stress test: sum(valid ModelCalls)=%d > totalAdvancedCalls=%d", stressValidCalls, totalAdvancedCalls)
	wantTrue(t, stressValidIn <= totalAdvancedIn,
		"double-counting detected in stress test: sum(valid InputTokens)=%d > totalAdvancedIn=%d", stressValidIn, totalAdvancedIn)
}

func TestExperimentUsageSegments_ModelSwitchIdentityValidation(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	h, tls, runner := newTaperTestHarness(t, &taperTestTransport{})
	st := runner.Store()

	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	reset1 := t0.Add(2 * time.Hour)
	h.mgr.bucketCtrl.SetClockForTests(func() time.Time { return t0 })
	h.mgr.usageTracker.nowFn = func() time.Time { return t0 }

	mods := makeCatalogWith(t0, map[string]float64{
		synthBucketFlashNext: 90.0,
		synthBucketProNext:   85.0,
		synthBucket3P:        80.0,
	})
	setBucketQuota(mods, synthBucketFlashNext, 90.0, reset1)
	setBucketQuota(mods, synthBucketProNext, 85.0, reset1)
	setBucketQuota(mods, synthBucket3P, 80.0, reset1)
	tls.setModels(mods)
	h.mgr.bucketCtrl.UpdateFromModels(mods)

	f := h.initSwarm("conv-coord-switch-id", "Model Switch Identity", "Validate previous model identity on explicit model_switch", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	wClean := spawnTaperable(f, "w-clean", "flash-next")
	wSilent := spawnTaperable(f, "w-silent", "flash-next")
	spawnParked(f, "v1", RoleVerifier, "opus-low")
	ls := f.live()

	// Case 1: Clean A -> B explicit switch (prevID matches open window A).
	h.mgr.usageTracker.ApplyMonotonicUsage(wClean.ConversationID, lsclient.TokenUsage{InputTokens: 100, OutputTokens: 20, ModelCalls: 1})
	f.task("t-switch-clean", "clean A to B switch", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t-switch-clean", wClean.Name)
	h.mgr.usageTracker.ApplyMonotonicUsage(wClean.ConversationID, lsclient.TokenUsage{InputTokens: 500, OutputTokens: 120, CacheReadTokens: 40, ModelCalls: 3})
	ls.mu.Lock()
	mc := ls.aggregate.Member(wClean.Name)
	aEnum, aLabel, aReq := mc.ModelEnum, mc.ModelLabel, mc.ModelRequested
	mutateMemberForTest(ls, wClean.Name, func(m *MemberRecord) {
		m.ModelEnum, m.ModelLabel, m.ModelRequested = synthCodeProNext, "Pro Next", "pro-next"
		m.BucketID = synthBucketProNext
	})
	h.mgr.OnExperimentModelSwitchLocked(ls, ls.aggregate.Task("t-switch-clean"), ls.aggregate.Member(wClean.Name), aEnum, aLabel, aReq, t0.Add(2*time.Minute))
	ls.mu.Unlock()
	h.mgr.usageTracker.ApplyMonotonicUsage(wClean.ConversationID, lsclient.TokenUsage{InputTokens: 900, OutputTokens: 220, CacheReadTokens: 80, ModelCalls: 5})
	f.report(wClean.Name, "t-switch-clean", "done clean")

	// Case 2: Open A, silently mutate to B without OnExperimentModelSwitchLocked, B executes usage,
	// then observed B -> C switch supplies prevID=B (!= open window A).
	// Segment A must emit unobserved_model_switch with zeroed deltas (never credit B's usage to A),
	// while the freshly opened C segment cleanly credits only C's subsequent calls.
	h.mgr.usageTracker.ApplyMonotonicUsage(wSilent.ConversationID, lsclient.TokenUsage{InputTokens: 200, OutputTokens: 50, ModelCalls: 1})
	f.task("t-switch-abc", "silent A to B then observed B to C", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t-switch-abc", wSilent.Name)
	// Silent unobserved mutation A -> B; B consumes 4 calls / 2000 tokens.
	ls.mu.Lock()
	mutateMemberForTest(ls, wSilent.Name, func(m *MemberRecord) {
		m.ModelEnum, m.ModelLabel, m.ModelRequested = synthCodeProNext, "Pro Next", "pro-next"
		m.BucketID = synthBucketProNext
	})
	ls.mu.Unlock()
	h.mgr.usageTracker.ApplyMonotonicUsage(wSilent.ConversationID, lsclient.TokenUsage{InputTokens: 2200, OutputTokens: 550, CacheReadTokens: 100, ModelCalls: 5})
	// Observed switch B -> C (supplies previous identity B, which does NOT match open window A).
	ls.mu.Lock()
	ms := ls.aggregate.Member(wSilent.Name)
	bEnum, bLabel, bReq := ms.ModelEnum, ms.ModelLabel, ms.ModelRequested
	mutateMemberForTest(ls, wSilent.Name, func(m *MemberRecord) {
		m.ModelEnum, m.ModelLabel, m.ModelRequested = synthCodeOpusHigh, "Claude Opus (High)", "opus-high"
		m.BucketID = synthBucket3P
	})
	h.mgr.OnExperimentModelSwitchLocked(ls, ls.aggregate.Task("t-switch-abc"), ls.aggregate.Member(wSilent.Name), bEnum, bLabel, bReq, t0.Add(5*time.Minute))
	_, usageABC := h.mgr.experimentUsageLocked(ls, ls.aggregate.Task("t-switch-abc"))
	wantTrue(t, usageABC != nil && usageABC.missingWorker, "mismatched explicit switch A->B->C must mark task worker WTU invalid")
	ls.mu.Unlock()
	// Model C now executes 2 calls / 600 input tokens and reports cleanly.
	h.mgr.usageTracker.ApplyMonotonicUsage(wSilent.ConversationID, lsclient.TokenUsage{InputTokens: 2800, OutputTokens: 700, CacheReadTokens: 150, ModelCalls: 7})
	f.report(wSilent.Name, "t-switch-abc", "done abc")

	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments model switch identity test")
	segs, err := st.ListUsageSegments(ctx, decisions.UsageSegmentFilter{SwarmID: f.id})
	noErr(t, err, "ListUsageSegments model switch identity test")

	byTask := make(map[string][]decisions.UsageSegment)
	for _, s := range segs {
		byTask[s.TaskName] = append(byTask[s.TaskName], s)
	}

	// Verify clean A -> B: both segments valid with exact deltas.
	var cleanA, cleanB *decisions.UsageSegment
	for i := range byTask["t-switch-clean"] {
		s := &byTask["t-switch-clean"][i]
		if s.CloseReason == UsageCloseModelSwitch {
			cleanA = s
		} else if s.CloseReason == UsageCloseReport {
			cleanB = s
		}
	}
	wantTrue(t, cleanA != nil && cleanA.InvalidityReason == "" && cleanA.ModelEnum == synthCodeFlashNext && cleanA.ModelCalls == 2 && cleanA.InputTokens == 400 && cleanA.OutputTokens == 100 && cleanA.CallsValid && cleanA.WTUValid,
		"clean A->B pre-switch segment A mismatch: %+v", cleanA)
	wantTrue(t, cleanB != nil && cleanB.InvalidityReason == "" && cleanB.ModelEnum == synthCodeProNext && cleanB.ModelCalls == 2 && cleanB.InputTokens == 400 && cleanB.OutputTokens == 100 && cleanB.CallsValid && cleanB.WTUValid,
		"clean A->B post-switch segment B mismatch: %+v", cleanB)

	// Verify A -> B -> C: segment A rejected with unobserved_model_switch & zeroed deltas; segment C valid with exact post-switch delta.
	var abcA, abcC *decisions.UsageSegment
	for i := range byTask["t-switch-abc"] {
		s := &byTask["t-switch-abc"][i]
		if s.CloseReason == UsageCloseModelSwitch {
			abcA = s
		} else if s.CloseReason == UsageCloseReport {
			abcC = s
		}
	}
	wantTrue(t, abcA != nil && abcA.InvalidityReason == UsageInvalidUnobservedModelSwitch && abcA.ModelEnum == synthCodeFlashNext &&
		abcA.ModelCalls == 0 && abcA.InputTokens == 0 && abcA.OutputTokens == 0 && abcA.CacheReadTokens == 0 && abcA.WTUEst == 0 && !abcA.CallsValid && !abcA.WTUValid,
		"silent A->B then observed B->C must reject segment A with unobserved_model_switch and zeroed deltas: %+v", abcA)
	wantTrue(t, abcC != nil && abcC.InvalidityReason == "" && abcC.ModelEnum == synthCodeOpusHigh &&
		abcC.ModelCalls == 2 && abcC.InputTokens == 600 && abcC.OutputTokens == 150 && abcC.CacheReadTokens == 50 && abcC.CallsValid && abcC.WTUValid,
		"post-switch segment C must cleanly credit only C's calls/tokens: %+v", abcC)
}

func TestExperimentUsageSegments_SeededRefreshAndNilRecSwitchSplit(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	h, tls, runner := newTaperTestHarness(t, &taperTestTransport{})
	st := runner.Store()

	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	reset1 := t0.Add(2 * time.Hour)
	h.mgr.bucketCtrl.SetClockForTests(func() time.Time { return t0 })
	h.mgr.usageTracker.nowFn = func() time.Time { return t0 }

	mods := makeCatalogWith(t0, map[string]float64{
		synthBucketFlashNext: 90.0,
		synthBucketProNext:   85.0,
		synthBucket3P:        80.0,
	})
	setBucketQuota(mods, synthBucketFlashNext, 90.0, reset1)
	setBucketQuota(mods, synthBucketProNext, 85.0, reset1)
	setBucketQuota(mods, synthBucket3P, 80.0, reset1)
	tls.setModels(mods)
	h.mgr.bucketCtrl.UpdateFromModels(mods)

	f := h.initSwarm("conv-coord-refresh-seg", "Seeded Refresh & Nil-Rec Switch", "Verify StartCascade zero seeding, off-lock refresh, convSeq guard, and rec==nil switch split", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.Mode = TaperModeOff })
	})
	// Spawned via StartCascade without fork: fresh-zero proof is recorded in
	// usageSegmentRegistry without polluting UsageTracker (preserving
	// missing_usage_counters detection in SampleQuotaBurnAttribution).
	wFresh := spawnTaperable(f, "w-fresh", "flash-next")
	_, seededSnap := usageHighWaterWithPresence(h.mgr.usageTracker, wFresh.ConversationID)
	wantTrue(t, !seededSnap, "fresh StartCascade conversation must not pollute usageTracker before real usage")
	wSwitch := spawnTaperable(f, "w-switch-nil", "flash-next")
	spawnParked(f, "v1", RoleVerifier, "opus-low")
	ls := f.live()

	// 1. Fresh worker runs a task WITHOUT any UI Aggregate polling: usageTracker stays at 0 until
	// report close, when the off-lock refresh fetches real LS token/call usage cleanly.
	f.task("t-offlock-refresh", "off-lock LS usage refresh", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t-offlock-refresh", wFresh.Name)
	tls.mu.Lock()
	tls.usageByConv[wFresh.ConversationID] = &lsclient.TokenUsage{
		InputTokens: 1200, OutputTokens: 300, CacheReadTokens: 100, ModelCalls: 4,
	}
	tls.mu.Unlock()
	f.report(wFresh.Name, "t-offlock-refresh", "done fresh")
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments after fresh off-lock refresh")

	// 2. Subsequent task on the SAME worker immediately sees the refreshed baseline (4 calls) and
	// computes exact delta (3 new calls) via off-lock refresh on its own close.
	f.task("t-offlock-second", "second task delta on reused worker", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t-offlock-second", wFresh.Name)
	tls.mu.Lock()
	tls.usageByConv[wFresh.ConversationID] = &lsclient.TokenUsage{
		InputTokens: 2000, OutputTokens: 550, CacheReadTokens: 250, ModelCalls: 7,
	}
	tls.mu.Unlock()
	f.report(wFresh.Name, "t-offlock-second", "done second")

	// 3. OnExperimentModelSwitchLocked with rec == nil (as called by SwitchModel / AutoRestore)
	// must locate and split the active task worker segment cleanly without unobserved_model_switch.
	f.task("t-nil-rec-switch", "switch with nil rec", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.claim("t-nil-rec-switch", wSwitch.Name)
	h.mgr.usageTracker.ApplyMonotonicUsage(wSwitch.ConversationID, lsclient.TokenUsage{InputTokens: 400, OutputTokens: 80, ModelCalls: 2})
	ls.mu.Lock()
	ms := ls.aggregate.Member(wSwitch.Name)
	pEnum, pLabel, pReq := ms.ModelEnum, ms.ModelLabel, ms.ModelRequested
	mutateMemberForTest(ls, wSwitch.Name, func(m *MemberRecord) {
		m.ModelEnum, m.ModelLabel, m.ModelRequested = synthCodeProNext, "Pro Next", "pro-next"
		m.BucketID = synthBucketProNext
	})
	h.mgr.OnExperimentModelSwitchLocked(ls, nil, ls.aggregate.Member(wSwitch.Name), pEnum, pLabel, pReq, t0.Add(3*time.Minute))
	ls.mu.Unlock()
	h.mgr.usageTracker.ApplyMonotonicUsage(wSwitch.ConversationID, lsclient.TokenUsage{InputTokens: 900, OutputTokens: 180, ModelCalls: 5})
	f.report(wSwitch.Name, "t-nil-rec-switch", "done nil-rec switch")

	// 4. convSeq guard: if a new window opens on the same convID while off-lock refresh is in flight
	// (or before it executes), the refresh must NOT bleed the next task's turns into the prior segment.
	guardConv := "conv-seq-guard"
	h.mgr.usageTracker.ApplyMonotonicUsage(guardConv, lsclient.TokenUsage{InputTokens: 100, OutputTokens: 20, ModelCalls: 1})
	mGuard := &MemberRecord{
		Name: "w-guard", Role: RoleWorker, ConversationID: guardConv,
		ModelEnum: synthCodeFlashNext, ModelLabel: "Flash Next", BucketID: synthBucketFlashNext,
	}
	w1 := h.mgr.openUsageWindow(ls, nil, mGuard, "t-seq-guard-1", UsageRoleWorker, 1, t0)
	// Delay mock RPC slightly so w2 deterministically opens before the off-lock refresh completes.
	tls.mu.Lock()
	tls.usageByConv[guardConv] = &lsclient.TokenUsage{InputTokens: 9999, OutputTokens: 999, ModelCalls: 99}
	tls.mu.Unlock()
	tls.rpcDelay = 80 * time.Millisecond
	_, _ = h.mgr.endExperimentWindowWithReason(ls, nil, mGuard, w1, UsageCloseReport, "", t0.Add(time.Minute))
	w2 := h.mgr.openUsageWindow(ls, nil, mGuard, "t-seq-guard-2", UsageRoleWorker, 1, t0.Add(2*time.Minute))
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments with convSeq guard")
	tls.rpcDelay = 0
	_, _ = h.mgr.endExperimentWindowWithReason(ls, nil, mGuard, w2, UsageCloseReport, "", t0.Add(3*time.Minute))
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments final")

	segs, err := st.ListUsageSegments(ctx, decisions.UsageSegmentFilter{SwarmID: f.id})
	noErr(t, err, "ListUsageSegments")
	byTask := make(map[string][]decisions.UsageSegment)
	for _, s := range segs {
		byTask[s.TaskName] = append(byTask[s.TaskName], s)
	}

	// Verify Task 1 (fresh seeded + off-lock refresh).
	wantEq(t, len(byTask["t-offlock-refresh"]), 1, "t-offlock-refresh count")
	s1 := byTask["t-offlock-refresh"][0]
	wantTrue(t, s1.InvalidityReason == "" && s1.CallsValid && s1.WTUValid && s1.ModelCalls == 4 && s1.InputTokens == 1200 && s1.OutputTokens == 300,
		"t-offlock-refresh should be valid with exact LS delta: %+v", s1)

	// Verify Task 2 (reused worker delta).
	wantEq(t, len(byTask["t-offlock-second"]), 1, "t-offlock-second count")
	s2 := byTask["t-offlock-second"][0]
	wantTrue(t, s2.InvalidityReason == "" && s2.CallsValid && s2.WTUValid && s2.ModelCalls == 3 && s2.InputTokens == 800 && s2.OutputTokens == 250,
		"t-offlock-second should credit only the 3 new calls: %+v", s2)

	// Verify Task 3 (rec==nil switch split).
	var swPre, swPost *decisions.UsageSegment
	for i := range byTask["t-nil-rec-switch"] {
		s := &byTask["t-nil-rec-switch"][i]
		if s.CloseReason == UsageCloseModelSwitch {
			swPre = s
		} else if s.CloseReason == UsageCloseReport {
			swPost = s
		}
	}
	wantTrue(t, swPre != nil && swPre.InvalidityReason == "" && swPre.ModelEnum == synthCodeFlashNext && swPre.ModelCalls == 2,
		"rec==nil pre-switch segment mismatch: %+v", swPre)
	wantTrue(t, swPost != nil && swPost.InvalidityReason == "" && swPost.ModelEnum == synthCodeProNext && swPost.ModelCalls == 3,
		"rec==nil post-switch segment mismatch: %+v", swPost)

	// Verify Task 4 (convSeq guard prevented bleeding w2's 99 calls into w1).
	wantEq(t, len(byTask["t-seq-guard-1"]), 1, "t-seq-guard-1 count")
	sg1 := byTask["t-seq-guard-1"][0]
	wantTrue(t, sg1.ModelCalls == 0 && sg1.InvalidityReason == UsageInvalidUnknownCounter,
		"convSeq guard must prevent bleeding next window's usage into w1: %+v", sg1)
}
