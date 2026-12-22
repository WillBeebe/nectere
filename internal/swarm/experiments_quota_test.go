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

	// Case A: Google dissents -> v-anth never woken, FlashPrecheckCaught=true, WTUAvoidedEst > 0.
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
	wantTrue(t, h.mgr.IsPrecheckWitnessDeferred(f.id, "t-catch", 1, "v-anth", now.Add(2*time.Minute)),
		"deferred entry active before 5m")

	// Watchdog expiry check: after 5m it expires so a dead precheck witness cannot stall forever.
	wantTrue(t, !h.mgr.IsPrecheckWitnessDeferred(f.id, "t-catch", 1, "v-anth", now.Add(6*time.Minute)),
		"deferred entry must expire after 5m")
	// Re-defer for remaining Case A flow (since expiry deleted it cleanly).
	h.mgr.deferPrecheckWitnesses(f.id, "t-catch", 1, []string{"v-anth"}, 1.5, "output", "dig", 10, []byte("buggy"), false, now)

	f.review("v-google", "t-catch", true, "found bug during precheck")
	waitWakerIdle(t, h.mgr, f.id, "v-anth", time.Second)
	wantEq(t, len(h.ls.sentFor(vA.ConversationID)), sentABefore, "v-anth must never be woken after precheck dissent")
	f.resolve("t-catch", "incomplete", "caught in precheck")
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments case A")

	trialsCatch, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: "exp-flash-precheck"})
	noErr(t, err, "ListExperimentTrials")
	wantEq(t, len(trialsCatch), 1, "trial count after catch")
	wantTrue(t, trialsCatch[0].FlashPrecheckCaught, "FlashPrecheckCaught must be true")
	wantTrue(t, trialsCatch[0].WTUAvoidedEst > 0, "WTUAvoidedEst must be > 0")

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
	wantTrue(t, caughtEvs[0].WTUAvoidedEst > 0 && caughtEvs[0].WTUWeight == 0,
		"flash_precheck_caught must record WTUAvoidedEst=%v without polluting WTUWeight=%v", caughtEvs[0].WTUAvoidedEst, caughtEvs[0].WTUWeight)
	for _, ev := range defEvs {
		wantTrue(t, ev.WTUAvoidedEst == 0 && ev.WTUWeight == 0,
			"flash_precheck_defer must not credit WTUAvoidedEst=%v or pollute WTUWeight=%v before outcome", ev.WTUAvoidedEst, ev.WTUWeight)
	}
	for _, ev := range wakeEvs {
		wantTrue(t, ev.WTUAvoidedEst == 0 && ev.WTUWeight == 0,
			"flash_precheck_wake must record WTUAvoidedEst=0 (got %v) and WTUWeight=0 (got %v)", ev.WTUAvoidedEst, ev.WTUWeight)
	}
	sum, err := st.SummarizeRoutingEvents(ctx, decisions.RoutingEventFilter{})
	noErr(t, err, "SummarizeRoutingEvents")
	wantTrue(t, sum.FlashPrecheckCaught == 1 && sum.TotalWTUAvoidedEst == caughtEvs[0].WTUAvoidedEst,
		"summary TotalWTUAvoidedEst=%v must equal caught event WTUAvoidedEst=%v without double-counting (caught=%d)",
		sum.TotalWTUAvoidedEst, caughtEvs[0].WTUAvoidedEst, sum.FlashPrecheckCaught)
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
