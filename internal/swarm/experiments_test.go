package swarm

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestExperimentHooks_StructLayoutAndNilRunnerZeroOp(t *testing.T) {
	checkStruct := func(name string, rt reflect.Type) {
		t.Helper()
		seenScalar := false
		for i := 0; i < rt.NumField(); i++ {
			f := rt.Field(i)
			if !containsPointer(f.Type) {
				seenScalar = true
				continue
			}
			wantTrue(t, !seenScalar, "%s field %s (%s) contains pointer after scalar tail", name, f.Name, f.Type)
		}
	}
	checkStruct("experimentTracker", reflect.TypeOf(experimentTracker{}))
	checkStruct("expClaimSnapshot", reflect.TypeOf(expClaimSnapshot{}))
	checkStruct("expClaimPayload", reflect.TypeOf(expClaimPayload{}))
	checkStruct("expFinalizePayload", reflect.TypeOf(expFinalizePayload{}))
	checkStruct("expAsyncEvent", reflect.TypeOf(expAsyncEvent{}))

	mgrRT := reflect.TypeOf(Manager{})
	expField, expOK := mgrRT.FieldByName("experiments")
	muField, muOK := mgrRT.FieldByName("mu")
	wantTrue(t, expOK && muOK && expField.Offset < muField.Offset, "Manager.experiments must sit in pointer block before mu")

	// Nil and zero-value Managers must be completely safe and spawn no tracker.
	var nilMgr *Manager
	wantTrue(t, nilMgr.ExperimentRegistry() == nil, "nil manager ExperimentRegistry must be nil")
	noErr(t, nilMgr.FlushExperiments(context.Background()), "nil manager FlushExperiments")
	nilMgr.onExperimentTaskClaimedLocked(nil, nil, nil)
	nilMgr.onExperimentTaskFinalizedLocked(nil, nil, "", "accept", false)
	nilMgr.closeExperiments()

	bareMgr := &Manager{}
	wantTrue(t, bareMgr.ExperimentRegistry() == nil, "bare manager ExperimentRegistry must be nil")
	noErr(t, bareMgr.FlushExperiments(context.Background()), "bare manager FlushExperiments")

	// Full swarm lifecycle with nil JevRunner must stay zero-op and allocate no tracker.
	h, _, _ := newTaperTestHarness(t, nil)
	wantTrue(t, h.mgr.JevRunner() == nil, "expected nil JevRunner")
	f := h.initSwarm("conv-coord-nil-exp", "Nil Runner Test", "Verify nil runner zero-op", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
	})
	spawnTaperable(f, "w1", "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t-nil", "Nil runner task")
	f.claim("t-nil", "w1")
	f.report("w1", "t-nil", "done")
	f.review("v1", "t-nil", false, "ok")
	f.resolve("t-nil", "accept", "ok")

	noErr(t, h.mgr.FlushExperiments(context.Background()), "FlushExperiments with nil runner")
	wantTrue(t, h.mgr.experiments.Load() == nil, "nil JevRunner must not start experimentTracker goroutine")

	// Attached ShadowRunner with nil Store must also fail-safe/no-op.
	nilStoreCfg := decisions.DefaultConfig("")
	nilStoreCfg.Mode = decisions.ModeShadow
	nilStoreCfg.DBPath = ""
	nilStoreCfg.Store = nil
	nilStoreCfg.Transport = &taperTestTransport{}
	nilStoreRunner, nsErr := decisions.NewShadowRunner(nilStoreCfg)
	noErr(t, nsErr, "NewShadowRunner nil store")
	wantTrue(t, nilStoreRunner != nil && nilStoreRunner.Store() == nil, "expected non-nil ShadowRunner with nil Store")
	h.mgr.SetJevRunner(nilStoreRunner)
	wantTrue(t, h.mgr.ExperimentRegistry() == nil, "ShadowRunner with nil Store must yield nil ExperimentRegistry")
	f.task("t-nil-store", "Nil store task")
	f.claim("t-nil-store", "w1")
	f.report("w1", "t-nil-store", "done")
	f.review("v1", "t-nil-store", false, "ok")
	f.resolve("t-nil-store", "accept", "ok")
	noErr(t, h.mgr.FlushExperiments(context.Background()), "FlushExperiments with nil store")
	wantTrue(t, h.mgr.experiments.Load() == nil, "nil Store must not start experimentTracker goroutine")
}

func TestExperimentHooks_ClaimStickinessArmVectorEpochAndTelemetry(t *testing.T) {
	tr := &taperTestTransport{}
	h, tls, runner := newTaperTestHarness(t, tr)
	reg := h.mgr.ExperimentRegistry()
	wantTrue(t, reg != nil, "expected non-nil ExperimentRegistry")
	ctx := context.Background()

	// Bump runtime epoch 1 -> 2 before claims so assignments & trials capture epoch 2.
	ep, err := reg.BumpRuntimeEpoch(ctx, decisions.RuntimeEpoch{
		RuntimeVersion: "1.15.0",
		Reason:         "test-epoch-2",
		Actor:          "test",
	})
	noErr(t, err, "BumpRuntimeEpoch")
	wantEq(t, ep.Epoch, int64(2), "bumped runtime epoch")

	// Set up swarm with DynamicModelPolicy enabled for telemetry test.
	f := h.initSwarm("conv-coord-exp-sticky", "Experiment Sticky Test", "Verify sticky assignment and trial telemetry", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.StartRoutingEnabled = false
			p.ExperimentID = "exp-sticky"
		})
	})
	compactPol := DefaultContextCompactPolicy()
	compactPol.Mode = TaperModeShadow
	compactPol.TreatmentPct = 100
	compactPol.ExperimentID = "exp-compact"
	compactPol.CheckIntervalSteps = 1
	compactPol.CooldownSec = 1
	compactPol.MaxCompactionsPerGen = 1
	compactPol.RotateBoundaryCtxTokens = 999999
	h.mgr.SetContextCompactPolicy(compactPol)
	w1 := spawnTaperable(f, "w1", "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	swarmID := f.id

	// Find a task name whose orthogonal bucket for "exp-sticky" lies in [10, 50),
	// so at TreatmentPct=10 it receives "control" and would switch to "treatment" at 50%
	// if claim-time stickiness were broken.
	var stickyTask string
	for i := 0; i < 1000; i++ {
		cand := fmt.Sprintf("t-sticky-%d", i)
		b := decisions.HashExperimentBucket("exp-sticky", swarmID+":"+cand)
		if b >= 10 && b < 50 {
			stickyTask = cand
			break
		}
	}
	wantTrue(t, stickyTask != "", "must find task hashing to [10,50)")
	unitKey := swarmID + ":" + stickyTask

	// Pick an exclusive bucket slice that definitively excludes unitKey.
	exclBucket := decisions.HashExperimentBucket("layer:sched", unitKey)
	exclStart, exclEnd := 0, 10
	if exclBucket < 10 {
		exclStart, exclEnd = 20, 30
	}

	_, err = reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-sticky",
		FlagKey:      "flag.sticky",
		Layer:        "default",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 10,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert exp-sticky")
	_, err = reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-always",
		FlagKey:      "flag.always",
		Layer:        "routing",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert exp-always")
	_, err = reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-draft",
		FlagKey:      "flag.draft",
		Layer:        "drafts",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateDraft,
	})
	noErr(t, err, "upsert exp-draft")
	_, err = reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-excl-out",
		FlagKey:      "flag.excl",
		Layer:        "sched",
		LayerMode:    decisions.LayerModeExclusive,
		BucketStart:  exclStart,
		BucketEnd:    exclEnd,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert exp-excl-out")

	// Baseline usage before claim.
	tls.setSessionState(w1.ConversationID, lsclient.SessionState{
		Status: "CASCADE_RUN_STATUS_IDLE",
		Usage: &lsclient.TokenUsage{
			InputTokens:           1000,
			CacheReadTokens:       500,
			OutputTokens:          200,
			LastCallContextTokens: 1500,
			ModelCalls:            1,
		},
	})

	f.task(stickyTask, "Sticky claim + telemetry test")
	f.claim(stickyTask, "w1")
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments after claim")

	assigns, err := reg.ListAssignmentsForUnit(ctx, unitKey)
	noErr(t, err, "ListAssignmentsForUnit")
	assignByExp := make(map[string]decisions.ExperimentAssignment, len(assigns))
	for _, a := range assigns {
		assignByExp[a.ExperimentID] = a
	}
	wantEq(t, len(assignByExp), 2, "only active in-slice experiments should persist sticky assignments")
	wantEq(t, assignByExp["exp-sticky"].Arm, decisions.ArmControl, "sticky arm at claim")
	wantEq(t, assignByExp["exp-always"].Arm, decisions.ArmTreatment, "exp-always arm at claim")
	wantEq(t, assignByExp["exp-sticky"].RuntimeEpoch, int64(2), "sticky assignment epoch")

	// Ramp exp-sticky to 50% BEFORE task completes, and create a post-claim experiment
	// that must NOT retroactively enroll this already-claimed task.
	_, err = reg.SetExperimentPercentage(ctx, "exp-sticky", 50, nil, nil)
	noErr(t, err, "SetExperimentPercentage mid-task")
	_, err = reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-late",
		FlagKey:      "flag.late",
		Layer:        "late",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert exp-late post-claim")

	// Advance token usage during task execution so taper/compact delta is non-zero.
	tls.setSessionState(w1.ConversationID, lsclient.SessionState{
		Status: "CASCADE_RUN_STATUS_IDLE",
		Usage: &lsclient.TokenUsage{
			InputTokens:           6000,
			CacheReadTokens:       3500,
			OutputTokens:          1400,
			LastCallContextTokens: 9500,
			ModelCalls:            3,
		},
	})

	f.report(w1.Name, stickyTask, "completed work")
	f.review("v1", stickyTask, false, "looks clean")
	f.resolve(stickyTask, "accept", "accepted")
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments after terminal settle")

	// Verify exp-sticky trial kept "control", has epoch 2, arm_vector_json, and telemetry.
	trialsSticky, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: "exp-sticky"})
	noErr(t, err, "ListExperimentTrials exp-sticky")
	wantEq(t, len(trialsSticky), 1, "exp-sticky trial count")
	trS := trialsSticky[0]
	wantEq(t, trS.Arm, decisions.ArmControl, "settled trial must preserve claim-time sticky control arm")
	wantEq(t, trS.RuntimeEpoch, int64(2), "settled trial runtime_epoch")
	wantEq(t, trS.TreatmentPct, 10, "late settlement keeps initial assignment percentage")
	wantEq(t, trS.StageAtNs, assignByExp["exp-sticky"].StageAtNs, "late settlement keeps initial stage")
	wantTrue(t, trS.Accepted, "trial accepted")
	wantTrue(t, trS.Gen1Accepted, "trial gen1_accepted")
	wantEq(t, trS.ReworkCount, 0, "trial rework_count")
	wantEq(t, trS.DissentCount, 0, "trial dissent_count")
	wantEq(t, trS.ErrorCount, 0, "trial error_count")
	wantEq(t, trS.ArmVector["exp-sticky"], decisions.ArmControl, "arm_vector_json exp-sticky")
	wantEq(t, trS.ArmVector["exp-always"], decisions.ArmTreatment, "arm_vector_json exp-always")
	wantTrue(t, len(trS.ArmVector) == 2, "arm_vector_json exact key count")
	wantTrue(t, trS.CostValid && trS.CostUSD > 0, "trial telemetry cost_valid and cost_usd > 0")
	wantTrue(t, trS.TotalTokens > 0 && trS.InputTokens > 0 && trS.PeakCtxTokens > 0, "trial telemetry tokens & peak_ctx populated")

	trialsAlways, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: "exp-always"})
	noErr(t, err, "ListExperimentTrials exp-always")
	wantEq(t, len(trialsAlways), 1, "exp-always trial count")
	wantEq(t, trialsAlways[0].Arm, decisions.ArmTreatment, "exp-always arm")
	wantEq(t, trialsAlways[0].RuntimeEpoch, int64(2), "exp-always runtime_epoch")

	// Draft, out-of-slice exclusive, and post-claim late experiments must have 0 trials.
	for _, skippedID := range []string{"exp-draft", "exp-excl-out", "exp-late"} {
		rows, lErr := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: skippedID})
		noErr(t, lErr, "list skipped "+skippedID)
		wantEq(t, len(rows), 0, "expected 0 trials for "+skippedID)
	}

	// Verify fallback on a swarm where both taper and contextCompact are disabled:
	// zero tokens/cost/peak_ctx and cost_valid=false.
	h.mgr.SetDynamicModelPolicy(&DynamicModelPolicy{Mode: TaperModeOff})
	h.mgr.SetContextCompactPolicy(ContextCompactPolicy{Mode: TaperModeOff})
	fOff := h.initSwarm("conv-coord-exp-off-tel", "No Telemetry Test", "Verify zero telemetry when taper/compact off", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
	})
	spawnTaperable(fOff, "w1", "pro-next")
	spawnParked(fOff, "v1", RoleVerifier, "opus-high")
	fOff.task("t-no-telemetry", "No taper/compact telemetry task")
	fOff.claim("t-no-telemetry", "w1")
	fOff.report("w1", "t-no-telemetry", "done")
	fOff.review("v1", "t-no-telemetry", false, "ok")
	fOff.resolve("t-no-telemetry", "accept", "ok")
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments off-telemetry")

	trialsAfterOff, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: "exp-always"})
	noErr(t, err, "ListExperimentTrials exp-always after t-no-telemetry")
	wantEq(t, len(trialsAfterOff), 2, "exp-always second trial recorded")
	var offTrial *decisions.ExperimentTrial
	for i := range trialsAfterOff {
		if trialsAfterOff[i].SwarmID == fOff.id && trialsAfterOff[i].TaskName == "t-no-telemetry" {
			offTrial = &trialsAfterOff[i]
			break
		}
	}
	wantTrue(t, offTrial != nil, "expected t-no-telemetry trial")
	wantTrue(t, !offTrial.CostValid && offTrial.CostUSD == 0, "expected cost_valid=false and cost_usd=0 when taper/compact off")
	wantEq(t, offTrial.TotalTokens, int64(0), "expected total_tokens=0 when taper/compact off")
	wantEq(t, offTrial.PeakCtxTokens, int64(0), "expected peak_ctx_tokens=0 when taper/compact off")
	_ = runner
}

func TestExperimentHooks_AutoReclaimNoDoubleCountAndIdempotency(t *testing.T) {
	h, _, _ := newTaperTestHarness(t, nil)
	runner := newTestJevRunner(t, &taperTestTransport{})
	h.mgr.SetJevRunner(runner)
	reg := h.mgr.ExperimentRegistry()
	ctx := context.Background()

	_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-rework",
		FlagKey:      "flag.rework",
		Layer:        "default",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert exp-rework")

	f := h.initSwarm("conv-coord-exp-rework", "Experiment Rework Test", "Verify autoReclaim non-double-count and idempotency", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
	})
	w1 := spawnTaperable(f, "w1", "pro-next")
	v1 := spawnParked(f, "v1", RoleVerifier, "opus-high")

	f.task("t-rw", "Rework task")
	f.claim("t-rw", "w1")
	h.mgr.usageTracker.ApplyMonotonicUsage(w1.ConversationID, lsclient.TokenUsage{InputTokens: 100})
	f.report(w1.Name, "t-rw", "bad gen1 draft")
	h.mgr.usageTracker.ApplyMonotonicUsage(v1.ConversationID, lsclient.TokenUsage{OutputTokens: 20})
	f.review("v1", "t-rw", true, "needs rework")

	// Reject with AutoReclaim=true must NOT write any trial row yet.
	f.resolve("t-rw", "reject", "fix review comments", func(r *ResolveTaskRequest) {
		r.AutoReclaim = true
	})
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments after AutoReclaim reject")

	preTrials, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: "exp-rework"})
	noErr(t, err, "ListExperimentTrials after AutoReclaim")
	wantEq(t, len(preTrials), 0, "AutoReclaim reject must not record a partial/double-counted trial")

	// Gen 2 finishes cleanly and settles terminally.
	h.mgr.usageTracker.ApplyMonotonicUsage(w1.ConversationID, lsclient.TokenUsage{InputTokens: 300})
	f.report(w1.Name, "t-rw", "fixed gen2 output")
	h.mgr.usageTracker.ApplyMonotonicUsage(v1.ConversationID, lsclient.TokenUsage{OutputTokens: 50})
	f.review("v1", "t-rw", false, "approved")
	f.resolve("t-rw", "accept", "clean gen2")
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments after terminal accept")

	trials, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: "exp-rework"})
	noErr(t, err, "ListExperimentTrials after terminal settle")
	wantEq(t, len(trials), 1, "expected exactly 1 terminal trial after gen1 reject + gen2 accept")
	got := trials[0]
	wantEq(t, got.TrialID, "exp-rework:"+f.id+":t-rw", "TrialID format")
	wantTrue(t, got.Accepted, "final outcome accepted")
	wantTrue(t, !got.Gen1Accepted, "gen1_accepted must be false after rework")
	wantEq(t, got.ReworkCount, 1, "rework_count = max(0, gen-1) = 1")
	wantTrue(t, got.DissentCount >= 1, "dissent_count must capture gen1 dissent")
	wantEq(t, got.ErrorCount, 0, "error_count on accepted rework")
	wantTrue(t, got.WTUValid, "both generation usage windows accounted")
	wantEq(t, got.WorkerWTU, 300*ModelWTUWeight(w1.ModelLabel, w1.ModelEnum, w1.ModelRequested), "worker cost over two generations")
	wantEq(t, got.VerifierWTU, 50*ModelWTUWeight(v1.ModelLabel, v1.ModelEnum, v1.ModelRequested), "review cost over two generations")

	// Simulate duplicate settlement callback for idempotency check.
	ls := f.live()
	ls.mu.Lock()
	rec := ls.aggregate.Task("t-rw")
	h.mgr.onExperimentTaskFinalizedLocked(ls, rec, w1.Name, "incomplete", false)
	ls.mu.Unlock()
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments after duplicate finalize")

	afterDup, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: "exp-rework"})
	noErr(t, err, "ListExperimentTrials after duplicate")
	wantEq(t, len(afterDup), 1, "duplicate finalize must remain idempotent (1 row)")
	wantTrue(t, afterDup[0].Accepted, "idempotent INSERT OR IGNORE must not overwrite original accepted=true")

	// Non-work incomplete settlement on a fresh task sets Accepted=false and ErrorCount>=1.
	f.task("t-inc", "Incomplete task")
	f.claim("t-inc", "w1")
	f.resolve("t-inc", "incomplete", "aborted")
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments after incomplete settle")

	incTrials, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: "exp-rework"})
	noErr(t, err, "ListExperimentTrials after incomplete")
	wantEq(t, len(incTrials), 2, "expected 2 trials total")
	var inc *decisions.ExperimentTrial
	for i := range incTrials {
		if incTrials[i].TaskName == "t-inc" {
			inc = &incTrials[i]
			break
		}
	}
	wantTrue(t, inc != nil, "expected t-inc trial")
	wantTrue(t, !inc.Accepted && !inc.Gen1Accepted, "incomplete trial must have accepted=false, gen1_accepted=false")
	wantTrue(t, inc.ErrorCount >= 1, "incomplete trial must have error_count >= 1")
}

func TestExperimentHooks_CloseDrainsQueuedEvents(t *testing.T) {
	tls := newTaperTestLS()
	mgr := newCascadeMgr(t, tls)
	runner := newTestJevRunner(t, &taperTestTransport{})
	mgr.SetJevRunner(runner)
	reg := mgr.ExperimentRegistry()
	ctx := context.Background()

	_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-drain",
		FlagKey:      "flag.drain",
		Layer:        "default",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 100,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert exp-drain")

	h := &testHarness{t: t, ctx: ctx, ls: tls.testFakeLS, mgr: mgr}
	f := h.initSwarm("conv-coord-drain", "Drain Test", "Verify Close drains experiments tracker", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
	})
	spawnTaperable(f, "w1", "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")

	for i := 0; i < 4; i++ {
		tn := fmt.Sprintf("t-drain-%d", i)
		f.task(tn, "drain task")
		f.claim(tn, "w1")
		f.report("w1", tn, "ok")
		f.review("v1", tn, false, "ok")
		f.resolve(tn, "accept", "ok")
	}

	// Close immediately without explicit FlushExperiments: Close() must drain all 4 trials
	// before stopping JevRunner.
	mgr.Close()

	// Calling Close stops mgr's tracker and drains all queued writes while the
	// attached runner store remains open for verification.
	trials, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: "exp-drain"})
	noErr(t, err, "ListExperimentTrials after Close drain")
	wantEq(t, len(trials), 4, "Close() must drain all queued experiment trials")

	// Calling FlushExperiments after Close must return nil without panicking.
	noErr(t, mgr.FlushExperiments(ctx), "FlushExperiments after Close")
}

func TestExperimentHooks_ConcurrentFlushAndHookSafety(t *testing.T) {
	h, _, _ := newTaperTestHarness(t, nil)
	runner := newTestJevRunner(t, &taperTestTransport{})
	h.mgr.SetJevRunner(runner)
	reg := h.mgr.ExperimentRegistry()
	ctx := context.Background()

	_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID:           "exp-conc",
		FlagKey:      "flag.conc",
		Layer:        "default",
		LayerMode:    decisions.LayerModeOrthogonal,
		TreatmentPct: 50,
		State:        decisions.ExperimentStateRunning,
	})
	noErr(t, err, "upsert exp-conc")

	f := h.initSwarm("conv-coord-conc", "Concurrent Exp Hooks", "Concurrent race check", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
	})
	const numWorkers = 4
	for i := 0; i < numWorkers; i++ {
		spawnTaperable(f, fmt.Sprintf("w%d", i), "pro-next")
	}
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	for i := 0; i < numWorkers; i++ {
		f.task(fmt.Sprintf("t-conc-%d", i), "conc task")
	}

	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			tn := fmt.Sprintf("t-conc-%d", idx)
			wn := fmt.Sprintf("w%d", idx)
			f.claim(tn, wn)
			_ = h.mgr.FlushExperiments(ctx)
			f.report(wn, tn, "ok")
			f.review("v1", tn, false, "ok")
			f.resolve(tn, "accept", "ok")
		}()
	}
	wg.Wait()
	noErr(t, h.mgr.FlushExperiments(ctx), "final concurrent FlushExperiments")

	trials, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: "exp-conc"})
	noErr(t, err, "ListExperimentTrials exp-conc")
	wantEq(t, len(trials), numWorkers, "all concurrent tasks must record exactly 1 trial each")
}
