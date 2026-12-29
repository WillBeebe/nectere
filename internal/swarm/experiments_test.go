package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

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

func TestExperimentFeed_EveryJobAndNoRawUserContent(t *testing.T) {
	h, _, _ := newTaperTestHarness(t, nil)
	runner := newTestJevRunner(t, &taperTestTransport{})
	h.mgr.SetJevRunner(runner)
	reg := h.mgr.ExperimentRegistry()
	ctx := context.Background()

	// Two active experiments for multi-experiment single-planning-event check.
	for _, id := range []string{"exp-feed-a", "exp-feed-b"} {
		_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
			ID:           id,
			FlagKey:      "ada." + id,
			Layer:        id,
			LayerMode:    decisions.LayerModeOrthogonal,
			TreatmentPct: 100,
			State:        decisions.ExperimentStateRunning,
		})
		noErr(t, err, "upsert "+id)
	}

	rawSecret := "RAW_USER_PROMPT_PII_DO_NOT_LEAK_TO_FEED"
	f := h.initSwarm("conv-coord-feed-all", "Ada Product Eval", rawSecret, func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
	})
	w1 := spawnTaperable(f, "w1", "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")

	// 1. Multi-experiment product job (accepted).
	f.task("t-prod-multi", rawSecret, func(r *CreateTaskRequest) {
		r.Scope = "source_kind:product"
	})
	f.claim("t-prod-multi", "w1")
	f.report(w1.Name, "t-prod-multi", rawSecret)
	f.review("v1", "t-prod-multi", false, "ok")
	f.resolve("t-prod-multi", "accept", "ok")

	// 2. Cancelled coding job via real CancelTask.
	f.task("t-cancel-code", "Implement module", func(r *CreateTaskRequest) {
		r.Scope = "source_kind:coding"
		r.OwnedPaths = []string{"pkg/mod.go"}
	})
	f.claim("t-cancel-code", "w1")
	_, cancelErr := h.mgr.CancelTask(CancelTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t-cancel-code",
		Reason:       "operator cancelled",
	})
	noErr(t, cancelErr, "CancelTask")

	// 3. Timed-out eval job via idle TTL / timeout reason.
	f.task("t-timeout-eval", "Run benchmark suite", func(r *CreateTaskRequest) {
		r.Scope = "source_kind:eval"
	})
	f.claim("t-timeout-eval", "w1")
	ls := f.live()
	ls.mu.Lock()
	h.mgr.onExperimentTaskFinalizedLocked(ls, ls.aggregate.Task("t-timeout-eval"), w1.Name, "timed_out", false)
	ls.mu.Unlock()

	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments")

	// Verify durable completion events without active experiments still work (ordinary job).
	fOrd := h.initSwarm("conv-coord-feed-ord", "Ordinary Docs", "Document release", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
	})
	wOrd := spawnTaperable(fOrd, "w1", "pro-next")
	vOrd := spawnParked(fOrd, "v1", RoleVerifier, "opus-high")
	// Pause both active experiments so t-ordinary runs as an ordinary unenrolled job.
	_, err := reg.SetExperimentState(ctx, "exp-feed-a", decisions.ExperimentStatePaused)
	noErr(t, err, "pause exp-feed-a")
	_, err = reg.SetExperimentState(ctx, "exp-feed-b", decisions.ExperimentStatePaused)
	noErr(t, err, "pause exp-feed-b")
	fOrd.task("t-ordinary-doc", "Write guide", func(r *CreateTaskRequest) {
		r.Scope = "source_kind:doc"
	})
	fOrd.claim("t-ordinary-doc", wOrd.Name)
	fOrd.report(wOrd.Name, "t-ordinary-doc", "done")
	fOrd.review(vOrd.Name, "t-ordinary-doc", false, "ok")
	fOrd.resolve("t-ordinary-doc", "accept", "ok")
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments ordinary")

	allPage, err := reg.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{Limit: 50})
	noErr(t, err, "ListExperimentCompletions")
	wantEq(t, len(allPage.Events), 4, "expected 4 durable completion events across ordinary/accepted/cancelled/timed_out")

	rawJSON, mErr := json.Marshal(allPage)
	noErr(t, mErr, "marshal completions page")
	wantTrue(t, !strings.Contains(string(rawJSON), rawSecret), "completion feed must contain zero raw user content")

	byTask := make(map[string]decisions.ExperimentCompletionEvent, len(allPage.Events))
	for _, ev := range allPage.Events {
		byTask[ev.TaskName] = ev
	}
	prodEv := byTask["t-prod-multi"]
	wantEq(t, prodEv.SourceKind, decisions.CompletionSourceProduct, "product source_kind")
	wantEq(t, len(prodEv.ExperimentIDs), 2, "single planning event captures both experiment IDs")
	wantTrue(t, prodEv.PlanningEvent && prodEv.Accepted && prodEv.TelemetryComplete, "prodEv flags")

	wantEq(t, byTask["t-cancel-code"].SourceKind, decisions.CompletionSourceCoding, "coding source_kind")
	wantEq(t, byTask["t-cancel-code"].TerminalStatus, "cancelled", "cancelled status")

	wantEq(t, byTask["t-timeout-eval"].SourceKind, decisions.CompletionSourceEval, "eval source_kind")
	wantEq(t, byTask["t-timeout-eval"].TerminalStatus, "timed_out", "timed_out status")

	wantEq(t, byTask["t-ordinary-doc"].SourceKind, decisions.CompletionSourceDoc, "doc source_kind")
	wantEq(t, byTask["t-ordinary-doc"].Cohort, "ordinary", "ordinary cohort")
	wantTrue(t, !byTask["t-ordinary-doc"].HasExposure, "ordinary job has HasExposure=false")

	// Source kind filter must isolate product vs non-product.
	prodOnly, err := reg.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{SourceKind: decisions.CompletionSourceProduct})
	noErr(t, err, "ListExperimentCompletions product")
	wantEq(t, len(prodOnly.Events), 1, "product filter isolates non-product jobs")
	wantEq(t, prodOnly.Events[0].TaskName, "t-prod-multi", "product filter returned t-prod-multi")
}

func TestExperimentFeed_TrialErrorRetainsGapRetriesAndNeverPromotesIncomplete(t *testing.T) {
	h, _, _ := newTaperTestHarness(t, nil)
	runner := newTestJevRunner(t, &taperTestTransport{})
	h.mgr.SetJevRunner(runner)
	reg := h.mgr.ExperimentRegistry()
	ctx := context.Background()

	_, _, err := reg.UpsertManagedExperiment(ctx, decisions.ExperimentSpec{
		ID:            "exp-retry-gap",
		FlagKey:       "ada.retry_gap",
		Layer:         "retry",
		LayerMode:     decisions.LayerModeOrthogonal,
		TreatmentPct:  10,
		State:         decisions.ExperimentStateRunning,
		PrimaryMetric: "accept_rate",
		Config: decisions.ExperimentConfig{
			MinTrialsPerArm: 1,
			RampSteps:       []int{10, 25, 50, 75, 100},
		},
	}, decisions.ExperimentManagementPolicy{
		ManagedBy:         decisions.ExperimentManagedByTatrix,
		Creator:           "tatrix",
		PolicyRev:         "rev-retry",
		AllowedSourceKind: decisions.CompletionSourceProduct,
	})
	noErr(t, err, "UpsertManagedExperiment")

	tr := h.mgr.ensureExperimentTracker()
	wantTrue(t, tr != nil, "expected tracker")
	failErr := errors.New("injected sqlite write failure")
	var injectFail atomicBool
	injectFail.Store(true)
	tr.setOnBeforeRecordTrial(func(trial decisions.ExperimentTrial) error {
		if injectFail.Load() {
			return failErr
		}
		return nil
	})
	t.Cleanup(func() { tr.setOnBeforeRecordTrial(nil) })

	f := h.initSwarm("conv-coord-retry-gap", "Ada Retry Gap", "Test partial write", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
	})
	w1 := spawnTaperable(f, "w1", "pro-next")
	v1 := spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t-gap", "Task hitting write fault", func(r *CreateTaskRequest) {
		r.Scope = "source_kind:product"
	})
	f.claim("t-gap", w1.Name)
	f.report(w1.Name, "t-gap", "ok")
	f.review(v1.Name, "t-gap", false, "ok")
	f.resolve("t-gap", "accept", "ok")

	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments while failing")

	// Gap must be retained with durable retry payload, completion withheld ("publish only after persistence"), and experiment must NOT promote.
	hasGap, count, gErr := reg.HasOpenTelemetryGaps(ctx, "exp-retry-gap")
	noErr(t, gErr, "HasOpenTelemetryGaps")
	wantTrue(t, hasGap && count == 1, "expected 1 retained gap after RecordExperimentTrial failure")
	openGaps, lErr := reg.ListOpenExperimentGaps(ctx, "exp-retry-gap", 10)
	noErr(t, lErr, "ListOpenExperimentGaps")
	wantEq(t, len(openGaps), 1, "1 open gap row")
	wantTrue(t, strings.TrimSpace(openGaps[0].PayloadJSON) != "", "durable gap must retain replayable PayloadJSON for restart recovery")
	prePage, err := reg.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{ExperimentID: "exp-retry-gap"})
	noErr(t, err, "ListExperimentCompletions before retry")
	wantEq(t, len(prePage.Events), 0, "completion must not publish before failed trial recovers")
	expBefore, err := reg.GetExperiment(ctx, "exp-retry-gap")
	noErr(t, err, "GetExperiment before retry")
	wantEq(t, expBefore.TreatmentPct, 10, "must not promote on incomplete telemetry")

	// Clear fault and flush: retry commits missing trial, resolves gap, and publishes completion.
	injectFail.Store(false)
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments after clearing fault")

	hasGapAfter, _, gErr2 := reg.HasOpenTelemetryGaps(ctx, "exp-retry-gap")
	noErr(t, gErr2, "HasOpenTelemetryGaps after retry")
	wantTrue(t, !hasGapAfter, "gap should resolve on retry")
	trials, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: "exp-retry-gap"})
	noErr(t, err, "ListExperimentTrials after retry")
	wantEq(t, len(trials), 1, "retried trial must be persisted")
	postPage, err := reg.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{ExperimentID: "exp-retry-gap"})
	noErr(t, err, "ListExperimentCompletions after retry")
	wantEq(t, len(postPage.Events), 1, "completion published once trial persisted cleanly")
}

type atomicBool struct {
	mu sync.Mutex
	v  bool
}

func (b *atomicBool) Store(v bool) { b.mu.Lock(); b.v = v; b.mu.Unlock() }
func (b *atomicBool) Load() bool   { b.mu.Lock(); defer b.mu.Unlock(); return b.v }

func newTestJevRunnerAtDB(t *testing.T, dbPath string) *decisions.ShadowRunner {
	t.Helper()
	cfg := decisions.DefaultConfig(filepath.Dir(dbPath))
	cfg.Mode = decisions.ModeShadow
	cfg.DBPath = dbPath
	cfg.Transport = &taperTestTransport{}
	cfg.MaxQPS = -1
	cfg.MaxConcurrency = 2
	cfg.QueueCap = 512
	cfg.ABSampleRate = 0.20
	cfg.CallTimeout = 2 * time.Second
	r, err := decisions.NewShadowRunner(cfg)
	noErr(t, err, "NewShadowRunnerAtDB")
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func seedRampReadyExperiment(t *testing.T, ctx context.Context, reg *decisions.ExperimentRegistry, expID, flagKey string) {
	t.Helper()
	_, _, err := reg.UpsertManagedExperiment(ctx, decisions.ExperimentSpec{
		ID:            expID,
		FlagKey:       flagKey,
		Layer:         expID,
		LayerMode:     decisions.LayerModeOrthogonal,
		TreatmentPct:  50,
		State:         decisions.ExperimentStateRunning,
		PrimaryMetric: "accept_rate",
		Config: decisions.ExperimentConfig{
			MinTrialsPerArm: 10,
			RampSteps:       []int{10, 25, 50, 75, 100},
			MSPRTTau:        0.05,
		},
	}, decisions.ExperimentManagementPolicy{
		Creator:           "test",
		PolicyRev:         "rev-durability",
		AllowedSourceKind: decisions.CompletionSourceProduct,
	})
	noErr(t, err, "UpsertManagedExperiment "+expID)

	nowNs := time.Now().UTC().UnixNano()
	var ctrlKeys, treatKeys []string
	for idx := 0; len(ctrlKeys) < 20 || len(treatKeys) < 20; idx++ {
		uk := fmt.Sprintf("seed-%s:u-%d", expID, idx)
		b := decisions.HashExperimentBucket(expID, uk)
		if b < 50 && len(treatKeys) < 20 {
			treatKeys = append(treatKeys, uk)
		} else if b >= 50 && len(ctrlKeys) < 20 {
			ctrlKeys = append(ctrlKeys, uk)
		}
	}
	for i, uk := range ctrlKeys {
		res, eErr := reg.EvalExperiment(ctx, flagKey, uk)
		noErr(t, eErr, "EvalExperiment seed control")
		wantEq(t, res.Arm, decisions.ArmControl, "seed control arm")
		noErr(t, reg.RecordExperimentTrial(ctx, decisions.ExperimentTrial{
			TrialID:       fmt.Sprintf("%s:seed-ctrl:%d", expID, i),
			UnitKey:       uk,
			ExperimentID:  expID,
			StageAtNs:     res.StageAtNs,
			TreatmentPct:  50,
			Arm:           decisions.ArmControl,
			Mode:          decisions.ExperimentStateRunning,
			SwarmID:       "seed-ctrl",
			TaskName:      fmt.Sprintf("t-c-%d", i),
			Accepted:      i < 6,
			Gen1Accepted:  i < 6,
			CostUSD:       0.10,
			CostValid:     true,
			DurationMs:    100,
			StartedAtNs:   nowNs - 2000,
			CompletedAtNs: nowNs - 1000,
			CreatedAtNs:   nowNs - 1000,
		}), "seed control trial")
	}
	for i, uk := range treatKeys {
		res, eErr := reg.EvalExperiment(ctx, flagKey, uk)
		noErr(t, eErr, "EvalExperiment seed treatment")
		wantEq(t, res.Arm, decisions.ArmTreatment, "seed treatment arm")
		noErr(t, reg.RecordExperimentTrial(ctx, decisions.ExperimentTrial{
			TrialID:       fmt.Sprintf("%s:seed-treat:%d", expID, i),
			UnitKey:       uk,
			ExperimentID:  expID,
			StageAtNs:     res.StageAtNs,
			TreatmentPct:  50,
			Arm:           decisions.ArmTreatment,
			Mode:          decisions.ExperimentStateRunning,
			SwarmID:       "seed-treat",
			TaskName:      fmt.Sprintf("t-t-%d", i),
			Accepted:      true,
			Gen1Accepted:  true,
			CostUSD:       0.10,
			CostValid:     true,
			DurationMs:    100,
			StartedAtNs:   nowNs - 2000,
			CompletedAtNs: nowNs - 1000,
			CreatedAtNs:   nowNs - 1000,
		}), "seed treatment trial")
	}
}

func pickTreatmentTaskName(t *testing.T, expID, swarmID, prefix string, pct int) string {
	t.Helper()
	for i := 0; i < 2000; i++ {
		cand := fmt.Sprintf("%s-%d", prefix, i)
		if decisions.HashExperimentBucket(expID, swarmID+":"+cand) < pct {
			return cand
		}
	}
	t.Fatalf("could not find task name hashing to treatment (<%d) for %s", pct, expID)
	return ""
}

func countTaskCompletions(events []decisions.ExperimentCompletionEvent, swarmID, taskName string) (int, decisions.ExperimentCompletionEvent) {
	var (
		n    int
		last decisions.ExperimentCompletionEvent
	)
	for _, ev := range events {
		if ev.SwarmID == swarmID && ev.TaskName == taskName {
			n++
			last = ev
		}
	}
	return n, last
}

func countTaskTrials(trials []decisions.ExperimentTrial, swarmID, taskName string) (int, decisions.ExperimentTrial) {
	var (
		n    int
		last decisions.ExperimentTrial
	)
	for _, tr := range trials {
		if tr.SwarmID == swarmID && tr.TaskName == taskName {
			n++
			last = tr
		}
	}
	return n, last
}

func TestExperimentFeed_SaturatedQueueDropsClaimAndFinalizeRecoversOnce(t *testing.T) {
	for _, tc := range []struct {
		name  string
		crash bool
	}{
		{name: "drain_after_saturation", crash: false},
		{name: "crash_while_saturated_startup_replay", crash: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dbPath := filepath.Join(t.TempDir(), decisions.ShadowDBFileName)

			tls := newTaperTestLS()
			mgr1 := newCascadeMgr(t, tls)
			runner1 := newTestJevRunnerAtDB(t, dbPath)
			mgr1.SetJevRunner(runner1)
			reg1 := mgr1.ExperimentRegistry()
			wantTrue(t, reg1 != nil, "expected ExperimentRegistry")

			// Upsert an isolated blocker experiment FIRST and claim t-blocker before exp-sat exists
			// so t-blocker never enrolls in or contaminates exp-sat.
			_, err := reg1.UpsertExperiment(ctx, decisions.ExperimentSpec{
				ID:           "exp-blocker",
				FlagKey:      "ada.blocker",
				Layer:        "blocker",
				LayerMode:    decisions.LayerModeOrthogonal,
				TreatmentPct: 100,
				State:        decisions.ExperimentStateRunning,
			})
			noErr(t, err, "upsert exp-blocker")

			h1 := &testHarness{t: t, ctx: ctx, ls: tls.testFakeLS, mgr: mgr1}
			f := h1.initSwarm("conv-coord-sat-"+tc.name, "Ada Saturation", "Verify saturated queue durability", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.AutoSettle = false
				r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
			})
			w1 := spawnTaperable(f, "w1", "pro-next")
			v1 := spawnParked(f, "v1", RoleVerifier, "opus-high")

			f.task("t-blocker", "Blocker task", func(r *CreateTaskRequest) {
				r.Scope = "source_kind:eval"
			})
			f.claim("t-blocker", w1.Name)
			noErr(t, mgr1.FlushExperiments(ctx), "FlushExperiments after blocker claim")

			// Now seed the ramp-ready Tatrix experiment (must NOT enroll already-claimed t-blocker).
			const expID = "exp-sat"
			seedRampReadyExperiment(t, ctx, reg1, expID, "ada.sat")

			tr1 := mgr1.ensureExperimentTracker()
			wantTrue(t, tr1 != nil, "expected tracker")

			blockerEntered := make(chan struct{})
			releaseWorker := make(chan struct{})
			var enterOnce, releaseOnce sync.Once
			release := func() {
				releaseOnce.Do(func() { close(releaseWorker) })
			}
			t.Cleanup(func() {
				tr1.setOnBeforeRecordTrial(nil)
				release()
			})
			tr1.setOnBeforeRecordTrial(func(trial decisions.ExperimentTrial) error {
				if trial.ExperimentID == "exp-blocker" {
					enterOnce.Do(func() { close(blockerEntered) })
					<-releaseWorker
				}
				return nil
			})

			// Settle t-blocker so tr1.run() parks deterministically inside beforeRecordTrial.
			f.report(w1.Name, "t-blocker", "ok")
			f.review(v1.Name, "t-blocker", false, "ok")
			f.resolve("t-blocker", "accept", "ok")
			select {
			case <-blockerEntered:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for experimentTracker worker to block")
			}

			// Saturate tr1.events completely to capacity (4096).
			for len(tr1.events) < cap(tr1.events) {
				tr1.events <- expAsyncEvent{kind: expEvPersistSticky}
			}
			wantEq(t, len(tr1.events), cap(tr1.events), "queue must be completely saturated")

			satTask := pickTreatmentTaskName(t, expID, f.id, "t-sat", 50)
			f.task(satTask, "Saturated queue task", func(r *CreateTaskRequest) {
				r.Scope = "source_kind:product"
			})

			droppedBefore := tr1.dropped.Load()
			// Both claim AND finalize arrive while tr1.events is completely full, so BOTH drop.
			f.claim(satTask, w1.Name)
			f.report(w1.Name, satTask, "ok")
			f.review(v1.Name, satTask, false, "ok")
			f.resolve(satTask, "accept", "ok")
			droppedAfter := tr1.dropped.Load()
			wantTrue(t, droppedAfter >= droppedBefore+2, "both claim and finalize notifications must have dropped on full channel (before=%d after=%d)", droppedBefore, droppedAfter)

			// Mid-saturation invariants (before any drain or restart):
			// durable intent exists, completion not yet published, premature evaluation blocked!
			intentsMid, iErr := reg1.ListPendingTerminalIntents(ctx, 20)
			noErr(t, iErr, "ListPendingTerminalIntents mid-saturation")
			foundIntent := false
			for _, it := range intentsMid {
				if it.SwarmID == f.id && it.TaskName == satTask && !it.Acknowledged {
					foundIntent = true
					break
				}
			}
			wantTrue(t, foundIntent, "expected durable unacknowledged terminal intent for %s during saturation", satTask)

			midPage, pErr := reg1.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{ExperimentID: expID})
			noErr(t, pErr, "ListExperimentCompletions mid-saturation")
			midCnt, _ := countTaskCompletions(midPage.Events, f.id, satTask)
			wantEq(t, midCnt, 0, "completion must not exist before replay")

			hasGapMid, _, gErr := reg1.HasOpenTelemetryGaps(ctx, expID)
			noErr(t, gErr, "HasOpenTelemetryGaps mid-saturation")
			wantTrue(t, hasGapMid, "unacknowledged durable intent must block premature evaluation")

			midEval, eErr := reg1.EvaluateExperiment(ctx, expID, time.Now().UTC())
			noErr(t, eErr, "EvaluateExperiment mid-saturation")
			wantEq(t, midEval.Action, decisions.ExperimentActionHold, "mid-saturation evaluation must Hold")
			wantEq(t, midEval.Reason, "incomplete_telemetry_gap", "mid-saturation hold reason")

			midTrs, sErr := reg1.EvaluateScopedExperiments(ctx, []string{expID}, decisions.CompletionSourceProduct, "premature-check", time.Now().UTC())
			noErr(t, sErr, "EvaluateScopedExperiments mid-saturation")
			wantEq(t, len(midTrs), 0, "no premature promotion during saturation")
			expMid, gxErr := reg1.GetExperiment(ctx, expID)
			noErr(t, gxErr, "GetExperiment mid-saturation")
			wantEq(t, expMid.TreatmentPct, 50, "experiment must stay at 50% before publication")

			var (
				verifyReg *decisions.ExperimentRegistry
				verifyMgr *Manager
			)
			if !tc.crash {
				tr1.setOnBeforeRecordTrial(nil)
				release()
				noErr(t, mgr1.FlushExperiments(ctx), "FlushExperiments after saturation drain")
				verifyReg = reg1
				verifyMgr = mgr1
			} else {
				// Simulate abrupt crash while saturated: abort tracker without draining queued events.
				tr1.aborted.Store(true)
				tr1.setOnBeforeRecordTrial(nil)
				release()
				tr1.crashForTest()
				mgr1.Close()
				_ = runner1.Close()

				// Start a brand-new Manager + ShadowRunner on the same SQLite DB (zero new tasks).
				tls2 := newTaperTestLS()
				mgr2 := newCascadeMgr(t, tls2)
				runner2 := newTestJevRunnerAtDB(t, dbPath)
				mgr2.SetJevRunner(runner2)
				noErr(t, mgr2.FlushExperiments(ctx), "FlushExperiments after restart startup replay")
				verifyReg = mgr2.ExperimentRegistry()
				verifyMgr = mgr2
			}

			// Verify exactly one completion, one trial, zero open gaps/intents, and legitimate post-publish ramp.
			postPage, err := verifyReg.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{ExperimentID: expID})
			noErr(t, err, "ListExperimentCompletions post-recovery")
			compCnt, compEv := countTaskCompletions(postPage.Events, f.id, satTask)
			wantEq(t, compCnt, 1, "must recover exactly one completion event after losing both notifications")
			wantTrue(t, compEv.Accepted && compEv.TelemetryComplete, "recovered completion event flags")

			postTrials, err := verifyReg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: expID})
			noErr(t, err, "ListExperimentTrials post-recovery")
			trialCnt, trialRow := countTaskTrials(postTrials, f.id, satTask)
			wantEq(t, trialCnt, 1, "must persist exactly one trial row")
			wantEq(t, trialRow.Arm, decisions.ArmTreatment, "must preserve claim-time sticky arm")

			hasGapAfter, gapCntAfter, err := verifyReg.HasOpenTelemetryGaps(ctx, expID)
			noErr(t, err, "HasOpenTelemetryGaps post-recovery")
			wantTrue(t, !hasGapAfter && gapCntAfter == 0, "all gaps/intents must be resolved after publication")

			remIntents, err := verifyReg.ListPendingTerminalIntents(ctx, 20)
			noErr(t, err, "ListPendingTerminalIntents post-recovery")
			for _, it := range remIntents {
				wantTrue(t, !(it.SwarmID == f.id && it.TaskName == satTask), "recovered intent must be acknowledged")
			}

			expAfter, err := verifyReg.GetExperiment(ctx, expID)
			noErr(t, err, "GetExperiment post-recovery")
			wantEq(t, expAfter.TreatmentPct, 75, "experiment should legitimately ramp 50->75% only after publication")

			// Idempotency check: second flush must still leave exactly one completion with identical Seq & EventID.
			noErr(t, verifyMgr.FlushExperiments(ctx), "second FlushExperiments idempotency")
			idemPage, err := verifyReg.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{ExperimentID: expID})
			noErr(t, err, "ListExperimentCompletions idempotency")
			idemCnt, idemEv := countTaskCompletions(idemPage.Events, f.id, satTask)
			wantEq(t, idemCnt, 1, "idempotent replay must not duplicate completion")
			wantEq(t, idemEv.Seq, compEv.Seq, "idempotent completion seq unchanged")
			wantEq(t, idemEv.EventID, compEv.EventID, "idempotent completion event_id unchanged")
		})
	}
}

func TestExperimentFeed_CrashBetweenTrialRepairAndPublishRecoversOnceWithoutPrematureEval(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), decisions.ShadowDBFileName)

	tls1 := newTaperTestLS()
	mgr1 := newCascadeMgr(t, tls1)
	runner1 := newTestJevRunnerAtDB(t, dbPath)
	mgr1.SetJevRunner(runner1)
	reg1 := mgr1.ExperimentRegistry()
	wantTrue(t, reg1 != nil, "expected ExperimentRegistry")

	const expID = "exp-crash-pub"
	seedRampReadyExperiment(t, ctx, reg1, expID, "ada.crash_pub")

	h1 := &testHarness{t: t, ctx: ctx, ls: tls1.testFakeLS, mgr: mgr1}
	f := h1.initSwarm("conv-coord-crash-pub", "Ada Crash Window", "Verify restart between trial repair and publication", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
	})
	w1 := spawnTaperable(f, "w1", "pro-next")
	v1 := spawnParked(f, "v1", RoleVerifier, "opus-high")

	crashTask := pickTreatmentTaskName(t, expID, f.id, "t-crash-pub", 50)
	f.task(crashTask, "Crash between repair and publish", func(r *CreateTaskRequest) {
		r.Scope = "source_kind:product"
	})

	tr1 := mgr1.ensureExperimentTracker()
	wantTrue(t, tr1 != nil, "expected tracker")

	// Phase 1: Inject trial write failure -> gap retained, 0 trials, 0 completions, no premature eval.
	var failTrial, failPublish atomicBool
	failTrial.Store(true)
	tr1.setOnBeforeRecordTrial(func(trial decisions.ExperimentTrial) error {
		if failTrial.Load() && trial.TaskName == crashTask {
			return errors.New("injected trial write failure")
		}
		return nil
	})
	tr1.setOnBeforePublishCompletion(func(ev decisions.ExperimentCompletionEvent) error {
		if failPublish.Load() && ev.TaskName == crashTask {
			return errors.New("injected crash before completion publication")
		}
		return nil
	})

	f.claim(crashTask, w1.Name)
	f.report(w1.Name, crashTask, "ok")
	f.review(v1.Name, crashTask, false, "ok")
	f.resolve(crashTask, "accept", "ok")
	noErr(t, mgr1.FlushExperiments(ctx), "FlushExperiments phase 1 (trial fail)")

	p1Trials, err := reg1.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: expID})
	noErr(t, err, "ListExperimentTrials phase 1")
	p1TrialCnt, _ := countTaskTrials(p1Trials, f.id, crashTask)
	wantEq(t, p1TrialCnt, 0, "phase 1: failed trial must not be persisted yet")

	p1Comp, err := reg1.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{ExperimentID: expID})
	noErr(t, err, "ListExperimentCompletions phase 1")
	p1CompCnt, _ := countTaskCompletions(p1Comp.Events, f.id, crashTask)
	wantEq(t, p1CompCnt, 0, "phase 1: completion withheld while trial failed")

	// Phase 2: Allow trial repair to succeed, but fail right before completion publication!
	failTrial.Store(false)
	failPublish.Store(true)
	noErr(t, mgr1.FlushExperiments(ctx), "FlushExperiments phase 2 (trial repaired, publish fails)")

	// Trial IS now repaired in SQLite, but completion has NOT published yet!
	p2Trials, err := reg1.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: expID})
	noErr(t, err, "ListExperimentTrials phase 2")
	p2TrialCnt, _ := countTaskTrials(p2Trials, f.id, crashTask)
	wantEq(t, p2TrialCnt, 1, "phase 2: trial repair must have persisted trial")

	p2Comp, err := reg1.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{ExperimentID: expID})
	noErr(t, err, "ListExperimentCompletions phase 2")
	p2CompCnt, _ := countTaskCompletions(p2Comp.Events, f.id, crashTask)
	wantEq(t, p2CompCnt, 0, "phase 2: completion must still be unpublished")

	// CRITICAL INVARIANT: gaps MUST NOT be resolved before completion publication!
	openGapsP2, err := reg1.ListOpenExperimentGaps(ctx, expID, 10)
	noErr(t, err, "ListOpenExperimentGaps phase 2")
	wantTrue(t, len(openGapsP2) >= 1, "phase 2: open recovery gap(s) must remain unresolved before publication")
	hasTrialGapStillOpen := false
	for _, g := range openGapsP2 {
		if g.Stage == decisions.GapStageTrialWrite && g.TaskName == crashTask {
			hasTrialGapStillOpen = true
			break
		}
	}
	wantTrue(t, hasTrialGapStillOpen, "phase 2: original trial_write gap must NOT resolve before completion publication")

	intentsP2, err := reg1.ListPendingTerminalIntents(ctx, 10)
	noErr(t, err, "ListPendingTerminalIntents phase 2")
	wantEq(t, len(intentsP2), 1, "phase 2: durable terminal intent must remain unacknowledged")

	// Premature evaluation MUST be blocked even though repaired trial is in SQLite!
	evalP2, err := reg1.EvaluateExperiment(ctx, expID, time.Now().UTC())
	noErr(t, err, "EvaluateExperiment phase 2")
	wantEq(t, evalP2.Action, decisions.ExperimentActionHold, "phase 2: must Hold before publication")
	wantEq(t, evalP2.Reason, "incomplete_telemetry_gap", "phase 2: hold reason")
	trsP2, err := reg1.EvaluateScopedExperiments(ctx, []string{expID}, decisions.CompletionSourceProduct, "premature-check", time.Now().UTC())
	noErr(t, err, "EvaluateScopedExperiments phase 2")
	wantEq(t, len(trsP2), 0, "phase 2: zero premature transitions before publication")
	expP2, err := reg1.GetExperiment(ctx, expID)
	noErr(t, err, "GetExperiment phase 2")
	wantEq(t, expP2.TreatmentPct, 50, "phase 2: experiment must remain at 50%")

	// Phase 3: Hard crash right between trial repair and completion publication.
	tr1.crashForTest()
	mgr1.Close()
	_ = runner1.Close()

	// Phase 4: Restart with brand-new Manager + ShadowRunner on the same SQLite DB (zero new tasks).
	tls2 := newTaperTestLS()
	mgr2 := newCascadeMgr(t, tls2)
	runner2 := newTestJevRunnerAtDB(t, dbPath)
	mgr2.SetJevRunner(runner2)
	noErr(t, mgr2.FlushExperiments(ctx), "FlushExperiments after restart")
	reg2 := mgr2.ExperimentRegistry()

	postComp, err := reg2.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{ExperimentID: expID})
	noErr(t, err, "ListExperimentCompletions post-restart")
	postCompCnt, postCompEv := countTaskCompletions(postComp.Events, f.id, crashTask)
	wantEq(t, postCompCnt, 1, "restart must publish exactly one completion event")
	wantTrue(t, postCompEv.Accepted && postCompEv.TelemetryComplete, "post-restart completion flags")

	postTrials, err := reg2.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: expID})
	noErr(t, err, "ListExperimentTrials post-restart")
	postTrialCnt, _ := countTaskTrials(postTrials, f.id, crashTask)
	wantEq(t, postTrialCnt, 1, "restart must keep exactly one trial row without duplication")

	hasGapPost, gapCntPost, err := reg2.HasOpenTelemetryGaps(ctx, expID)
	noErr(t, err, "HasOpenTelemetryGaps post-restart")
	wantTrue(t, !hasGapPost && gapCntPost == 0, "all gaps must be resolved after atomic publication")

	postIntents, err := reg2.ListPendingTerminalIntents(ctx, 10)
	noErr(t, err, "ListPendingTerminalIntents post-restart")
	wantEq(t, len(postIntents), 0, "terminal intent must be acknowledged after atomic publication")

	expPost, err := reg2.GetExperiment(ctx, expID)
	noErr(t, err, "GetExperiment post-restart")
	wantEq(t, expPost.TreatmentPct, 75, "experiment must ramp 50->75% only after restart publication")

	// Phase 5: Another restart on the same DB must remain strictly idempotent (still 1 completion).
	mgr2.Close()
	_ = runner2.Close()
	tls3 := newTaperTestLS()
	mgr3 := newCascadeMgr(t, tls3)
	runner3 := newTestJevRunnerAtDB(t, dbPath)
	mgr3.SetJevRunner(runner3)
	noErr(t, mgr3.FlushExperiments(ctx), "FlushExperiments second restart")
	reg3 := mgr3.ExperimentRegistry()
	finalComp, err := reg3.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{ExperimentID: expID})
	noErr(t, err, "ListExperimentCompletions second restart")
	finalCnt, finalEv := countTaskCompletions(finalComp.Events, f.id, crashTask)
	wantEq(t, finalCnt, 1, "second restart must still yield exactly one completion")
	wantEq(t, finalEv.Seq, postCompEv.Seq, "second restart seq unchanged")
	wantEq(t, finalEv.EventID, postCompEv.EventID, "second restart event_id unchanged")
}

func TestExperimentFeed_GapWriteFailureCheckedAndRecovered(t *testing.T) {
	ctx := context.Background()
	h, _, _ := newTaperTestHarness(t, nil)
	runner := newTestJevRunner(t, &taperTestTransport{})
	h.mgr.SetJevRunner(runner)
	reg := h.mgr.ExperimentRegistry()

	const expID = "exp-gap-err"
	seedRampReadyExperiment(t, ctx, reg, expID, "ada.gap_err")

	tr := h.mgr.ensureExperimentTracker()
	wantTrue(t, tr != nil, "expected tracker")

	var failTrial, failGap atomicBool
	failTrial.Store(true)
	failGap.Store(true)
	tr.setOnBeforeRecordTrial(func(trial decisions.ExperimentTrial) error {
		if failTrial.Load() {
			return errors.New("injected trial failure")
		}
		return nil
	})
	tr.setOnBeforeRecordGap(func(gap decisions.ExperimentFeedGap) error {
		if failGap.Load() {
			return errors.New("injected gap write failure")
		}
		return nil
	})
	t.Cleanup(func() {
		tr.setOnBeforeRecordTrial(nil)
		tr.setOnBeforeRecordGap(nil)
	})

	f := h.initSwarm("conv-coord-gap-err", "Ada Gap Write Check", "Verify checked gap writes", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
	})
	w1 := spawnTaperable(f, "w1", "pro-next")
	v1 := spawnParked(f, "v1", RoleVerifier, "opus-high")
	taskName := pickTreatmentTaskName(t, expID, f.id, "t-gap-err", 50)
	f.task(taskName, "Gap write failure task", func(r *CreateTaskRequest) {
		r.Scope = "source_kind:product"
	})
	f.claim(taskName, w1.Name)
	f.report(w1.Name, taskName, "ok")
	f.review(v1.Name, taskName, false, "ok")
	f.resolve(taskName, "accept", "ok")
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments while trial and gap writes fail")

	// Gap-write error MUST be checked and counted (not silently discarded), durable intent stays open,
	// and premature evaluation is still blocked even when RecordExperimentGap failed!
	wantTrue(t, tr.gapWriteErrors.Load() >= 1, "gap-write error must be checked and recorded")
	intents, err := reg.ListPendingTerminalIntents(ctx, 10)
	noErr(t, err, "ListPendingTerminalIntents")
	wantEq(t, len(intents), 1, "durable intent must remain unacknowledged when gap write fails")
	wantTrue(t, strings.Contains(intents[0].LastError, "gap_write"), "intent last_error must record gap write failure, got %q", intents[0].LastError)

	hasGap, _, err := reg.HasOpenTelemetryGaps(ctx, expID)
	noErr(t, err, "HasOpenTelemetryGaps when gap write failed")
	wantTrue(t, hasGap, "unacknowledged intent must still block premature evaluation even if gap write failed")

	evalMid, err := reg.EvaluateExperiment(ctx, expID, time.Now().UTC())
	noErr(t, err, "EvaluateExperiment while failing")
	wantEq(t, evalMid.Action, decisions.ExperimentActionHold, "must Hold while gap write failed")

	// Clear faults and flush -> recovers cleanly to exactly one trial and one completion.
	failTrial.Store(false)
	failGap.Store(false)
	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments after clearing faults")

	postComp, err := reg.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{ExperimentID: expID})
	noErr(t, err, "ListExperimentCompletions after recovery")
	cnt, _ := countTaskCompletions(postComp.Events, f.id, taskName)
	wantEq(t, cnt, 1, "must publish exactly one completion once faults clear")
	hasGapAfter, _, err := reg.HasOpenTelemetryGaps(ctx, expID)
	noErr(t, err, "HasOpenTelemetryGaps after recovery")
	wantTrue(t, !hasGapAfter, "must have zero open gaps after recovery")
}

func TestExperimentFeed_StartupReplay257IntentsWithoutFlush(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), decisions.ShadowDBFileName)

	// Seed 257 unacknowledged ordinary terminal intents directly in SQLite (straddling
	// the 256-row page boundary, including identical CreatedAtNs timestamp ties) and close.
	runner1 := newTestJevRunnerAtDB(t, dbPath)
	reg1 := decisions.NewExperimentRegistry(runner1.Store())
	baseNow := time.Now().UTC().Add(-2 * time.Minute)
	const totalIntents = 257
	for i := 0; i < totalIntents; i++ {
		taskName := fmt.Sprintf("ord-%03d", i)
		unitKey := "swm-257:" + taskName
		createdNs := baseNow.UnixNano() + int64(i/4) // deliberate timestamp ties
		payloadJSON, encErr := encodeTerminalIntentPayload(&expFinalizePayload{
			UnitKey:            unitKey,
			SwarmID:            "swm-257",
			TaskName:           taskName,
			MemberName:         "w1",
			Role:               RoleWorker,
			CostTier:           "standard",
			Outcome:            "accept",
			ExplicitSourceKind: decisions.CompletionSourceProduct,
			SourceKind:         decisions.CompletionSourceProduct,
			TraceDigest:        fmt.Sprintf("sha256:%032x", i+1),
			StartedAtFallback:  baseNow.Add(-time.Second),
			Now:                baseNow,
			Generation:         1,
			Accepted:           true,
		})
		noErr(t, encErr, "encodeTerminalIntentPayload")
		noErr(t, reg1.RecordTerminalIntent(ctx, decisions.ExperimentTerminalIntent{
			IntentKey:   decisions.TerminalIntentKey(unitKey, 1),
			JobID:       unitKey,
			SwarmID:     "swm-257",
			TaskName:    taskName,
			TerminalGen: 1,
			Outcome:     "accept",
			PayloadJSON: payloadJSON,
			CreatedAtNs: createdNs,
			UpdatedAtNs: createdNs,
		}), "RecordTerminalIntent")
	}
	_ = runner1.Close()

	// Start a fresh Manager + ShadowRunner on the same DB. DO NOT call FlushExperiments,
	// Close, or enqueue any events/drops — startup replay alone must publish all 257 jobs.
	tls2 := newTaperTestLS()
	mgr2 := newCascadeMgr(t, tls2)
	runner2 := newTestJevRunnerAtDB(t, dbPath)
	mgr2.SetJevRunner(runner2)
	reg2 := mgr2.ExperimentRegistry()
	wantTrue(t, reg2 != nil, "expected ExperimentRegistry on restart")

	deadline := time.Now().Add(20 * time.Second)
	var lastCount int
	var lastPending int
	for time.Now().Before(deadline) {
		page, err := reg2.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{Limit: 500})
		noErr(t, err, "ListExperimentCompletions polling startup replay")
		lastCount = len(page.Events)
		rem, pErr := reg2.ListPendingTerminalIntents(ctx, 500)
		noErr(t, pErr, "ListPendingTerminalIntents polling startup replay")
		lastPending = len(rem)
		if lastCount == totalIntents && lastPending == 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	wantEq(t, lastCount, totalIntents, "startup replay without flush must publish all 257 pending intents (including #257)")
	wantEq(t, lastPending, 0, "all 257 terminal intents must be acknowledged without flush")

	hasPending, err := reg2.HasPendingDurableWork(ctx)
	noErr(t, err, "HasPendingDurableWork")
	wantTrue(t, !hasPending, "no durable work should remain pending")

	// Verify job #257 specifically is present and no duplicates exist.
	finalPage, err := reg2.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{Limit: 500})
	noErr(t, err, "ListExperimentCompletions final")
	cnt257, ev257 := countTaskCompletions(finalPage.Events, "swm-257", "ord-256")
	wantEq(t, cnt257, 1, "257th pending ordinary job (ord-256) must publish exactly once")
	wantTrue(t, ev257.Accepted && ev257.TelemetryComplete && ev257.Cohort == "ordinary", "257th completion flags")

	// Follow-up flush must remain strictly idempotent (still exactly 257 completions).
	noErr(t, mgr2.FlushExperiments(ctx), "idempotency flush after startup replay")
	afterFlush, err := reg2.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{Limit: 500})
	noErr(t, err, "ListExperimentCompletions after flush")
	wantEq(t, len(afterFlush.Events), totalIntents, "re-flush must keep exactly 257 completions")
}

func TestExperimentFeed_SplitTwoTrialJobAcrossPageBoundaryWaitsForBothRepairs(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), decisions.ShadowDBFileName)

	tls1 := newTaperTestLS()
	mgr1 := newCascadeMgr(t, tls1)
	runner1 := newTestJevRunnerAtDB(t, dbPath)
	mgr1.SetJevRunner(runner1)
	reg1 := mgr1.ExperimentRegistry()
	wantTrue(t, reg1 != nil, "expected ExperimentRegistry")

	// Seed two ramp-ready Tatrix experiments so any premature gap resolution / publication
	// would immediately trigger a 50% -> 75% ramp transition.
	const (
		expA = "exp-split-a"
		expB = "exp-split-b"
	)
	seedRampReadyExperiment(t, ctx, reg1, expA, "ada.split_a")
	seedRampReadyExperiment(t, ctx, reg1, expB, "ada.split_b")

	// Start tracker with second-trial repair fault armed BEFORE seeding the 255+2 orphan gaps.
	tr1 := mgr1.ensureExperimentTracker()
	wantTrue(t, tr1 != nil, "expected tracker")
	var failSecondTrial atomicBool
	failSecondTrial.Store(true)
	tr1.setOnBeforeRecordTrial(func(trial decisions.ExperimentTrial) error {
		if failSecondTrial.Load() && trial.ExperimentID == expB && trial.SwarmID == "swm-zzz" {
			return errors.New("injected second trial repair failure")
		}
		return nil
	})
	t.Cleanup(func() { tr1.setOnBeforeRecordTrial(nil) })

	// Seed 255 unrelated open gaps occupying rows 1..255 under BOTH updated_at_ns and (job_id, terminal_gen).
	baseNs := time.Now().UTC().Add(-5 * time.Minute).UnixNano()
	for i := 0; i < 255; i++ {
		uJob := fmt.Sprintf("swm-aaa:unrelated-%03d", i)
		ts := baseNs + int64(i)
		noErr(t, reg1.RecordExperimentGap(ctx, decisions.ExperimentFeedGap{
			GapID:        fmt.Sprintf("gap:%s:g1:exp-unrelated", uJob),
			JobID:        uJob,
			SwarmID:      "swm-aaa",
			TaskName:     fmt.Sprintf("unrelated-%03d", i),
			ExperimentID: "exp-unrelated",
			Stage:        decisions.GapStageTrialWrite,
			TerminalGen:  1,
			LastError:    "unrelated open gap",
			CreatedAtNs:  ts,
			UpdatedAtNs:  ts,
		}), "seed unrelated gap")
	}

	// Pick a split task hashing into treatment for BOTH exp-split-a and exp-split-b,
	// enroll it via sticky assignments, and seed its TWO trial gaps at rows 256 and 257!
	var splitTask string
	for i := 0; i < 5000; i++ {
		cand := fmt.Sprintf("t-split-%d", i)
		uk := "swm-zzz:" + cand
		if decisions.HashExperimentBucket(expA, uk) < 50 && decisions.HashExperimentBucket(expB, uk) < 50 {
			splitTask = cand
			break
		}
	}
	wantTrue(t, splitTask != "", "must find task hashing to treatment for both split experiments")
	splitJob := "swm-zzz:" + splitTask
	resA, err := reg1.EvalExperiment(ctx, "ada.split_a", splitJob)
	noErr(t, err, "EvalExperiment split A")
	wantEq(t, resA.Arm, decisions.ArmTreatment, "split A arm")
	resB, err := reg1.EvalExperiment(ctx, "ada.split_b", splitJob)
	noErr(t, err, "EvalExperiment split B")
	wantEq(t, resB.Arm, decisions.ArmTreatment, "split B arm")

	nowNs := time.Now().UTC().UnixNano()
	armVec := map[string]string{expA: decisions.ArmTreatment, expB: decisions.ArmTreatment}
	evSplit := decisions.ExperimentCompletionEvent{
		ArmVector:           armVec,
		ExperimentIDs:       []string{expA, expB},
		JobID:               splitJob,
		SwarmID:             "swm-zzz",
		TaskName:            splitTask,
		SourceKind:          decisions.CompletionSourceProduct,
		TerminalStatus:      "accepted",
		TerminalGen:         1,
		PrimaryExperimentID: expA,
		PrimaryFlagKey:      "ada.split_a",
		PrimaryArm:          decisions.ArmTreatment,
		UnitKey:             splitJob,
		Accepted:            true,
		FirstPassAccepted:   true,
		CostUSD:             0.10,
		CostValid:           true,
		WTUValid:            true,
		TelemetryComplete:   false,
		PlanningEvent:       true,
		CompletedAtNs:       nowNs,
		CreatedAtNs:         nowNs,
	}
	trA := decisions.ExperimentTrial{
		TrialID: expA + ":swm-zzz:" + splitTask, UnitKey: splitJob, ExperimentID: expA,
		StageAtNs: resA.StageAtNs, TreatmentPct: 50, Arm: decisions.ArmTreatment, Mode: decisions.ExperimentStateRunning,
		SwarmID: "swm-zzz", TaskName: splitTask, ArmVector: armVec,
		Accepted: true, Gen1Accepted: true, CostUSD: 0.10, CostValid: true, DurationMs: 100,
		StartedAtNs: nowNs - 2000, CompletedAtNs: nowNs - 1000, CreatedAtNs: nowNs - 1000,
	}
	trB := decisions.ExperimentTrial{
		TrialID: expB + ":swm-zzz:" + splitTask, UnitKey: splitJob, ExperimentID: expB,
		StageAtNs: resB.StageAtNs, TreatmentPct: 50, Arm: decisions.ArmTreatment, Mode: decisions.ExperimentStateRunning,
		SwarmID: "swm-zzz", TaskName: splitTask, ArmVector: armVec,
		Accepted: true, Gen1Accepted: true, CostUSD: 0.10, CostValid: true, DurationMs: 100,
		StartedAtNs: nowNs - 2000, CompletedAtNs: nowNs - 1000, CreatedAtNs: nowNs - 1000,
	}
	// Row 256 (expA) and Row 257 (expB) straddling the 256-row boundary.
	noErr(t, reg1.RecordExperimentGap(ctx, decisions.ExperimentFeedGap{
		GapID: "gap:" + splitJob + ":g1:" + expA, JobID: splitJob, SwarmID: "swm-zzz", TaskName: splitTask,
		ExperimentID: expA, Stage: decisions.GapStageTrialWrite, TerminalGen: 1,
		LastError: "split-a busy", PayloadJSON: decisions.EncodeGapRetryPayload(&trA, &evSplit),
		CreatedAtNs: baseNs + 256, UpdatedAtNs: baseNs + 256,
	}), "seed split gap A (row 256)")
	noErr(t, reg1.RecordExperimentGap(ctx, decisions.ExperimentFeedGap{
		GapID: "gap:" + splitJob + ":g1:" + expB, JobID: splitJob, SwarmID: "swm-zzz", TaskName: splitTask,
		ExperimentID: expB, Stage: decisions.GapStageTrialWrite, TerminalGen: 1,
		LastError: "split-b busy", PayloadJSON: decisions.EncodeGapRetryPayload(&trB, &evSplit),
		CreatedAtNs: baseNs + 257, UpdatedAtNs: baseNs + 257,
	}), "seed split gap B (row 257)")

	// Phase 1: Replay while second trial repair fails -> trial A repairs, trial B fails.
	// MUST NOT publish completion, MUST NOT resolve EITHER gap, MUST NOT transition EITHER experiment!
	noErr(t, mgr1.FlushExperiments(ctx), "FlushExperiments while second repair fails")

	trAList, err := reg1.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: expA})
	noErr(t, err, "ListExperimentTrials expA phase 1")
	trACnt, _ := countTaskTrials(trAList, "swm-zzz", splitTask)
	wantEq(t, trACnt, 1, "phase 1: first trial repair must have persisted")

	trBList, err := reg1.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: expB})
	noErr(t, err, "ListExperimentTrials expB phase 1")
	trBCnt, _ := countTaskTrials(trBList, "swm-zzz", splitTask)
	wantEq(t, trBCnt, 0, "phase 1: second trial repair failed and must not be persisted")

	// ZERO completion events published!
	for _, eid := range []string{expA, expB} {
		pg, pErr := reg1.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{ExperimentID: eid})
		noErr(t, pErr, "ListExperimentCompletions phase 1 "+eid)
		cCnt, _ := countTaskCompletions(pg.Events, "swm-zzz", splitTask)
		wantEq(t, cCnt, 0, "phase 1: no completion allowed while second trial repair fails ("+eid+")")
	}

	// BOTH trial gaps must stay OPEN!
	splitGapsP1, err := reg1.ListOpenExperimentGapsForJob(ctx, splitJob, 1)
	noErr(t, err, "ListOpenExperimentGapsForJob phase 1")
	wantEq(t, len(splitGapsP1), 2, "phase 1: BOTH trial gaps must remain open until both trials repair and publish")

	// NEITHER experiment may transition while second repair is failing!
	for _, eid := range []string{expA, expB} {
		hasGap, _, gErr := reg1.HasOpenTelemetryGaps(ctx, eid)
		noErr(t, gErr, "HasOpenTelemetryGaps phase 1 "+eid)
		wantTrue(t, hasGap, "phase 1: open gap must block %s", eid)
		trs, sErr := reg1.EvaluateScopedExperiments(ctx, []string{eid}, decisions.CompletionSourceProduct, "premature-check", time.Now().UTC())
		noErr(t, sErr, "EvaluateScopedExperiments phase 1 "+eid)
		wantEq(t, len(trs), 0, "phase 1: zero transitions allowed before both repairs ("+eid+")")
		sp, xErr := reg1.GetExperiment(ctx, eid)
		noErr(t, xErr, "GetExperiment phase 1 "+eid)
		wantEq(t, sp.TreatmentPct, 50, "phase 1: "+eid+" must remain at 50%")
	}

	// Phase 2: Crash mgr1 while split job is half-repaired, then restart fresh mgr2 on the same DB
	// with NO fault and NO flush — startup replay paginates past all 255 unrelated gaps, repairs
	// both trials, publishes exactly 1 completion, resolves both split gaps, and transitions BOTH experiments!
	tr1.crashForTest()
	mgr1.Close()
	_ = runner1.Close()

	tls2 := newTaperTestLS()
	mgr2 := newCascadeMgr(t, tls2)
	runner2 := newTestJevRunnerAtDB(t, dbPath)
	mgr2.SetJevRunner(runner2)
	reg2 := mgr2.ExperimentRegistry()

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		pg, pErr := reg2.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{ExperimentID: expA})
		noErr(t, pErr, "poll completion after restart")
		cCnt, _ := countTaskCompletions(pg.Events, "swm-zzz", splitTask)
		spA, aErr := reg2.GetExperiment(ctx, expA)
		noErr(t, aErr, "poll expA")
		spB, bErr := reg2.GetExperiment(ctx, expB)
		noErr(t, bErr, "poll expB")
		if cCnt == 1 && spA.TreatmentPct == 75 && spB.TreatmentPct == 75 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Verify both trials exist (1 each), exactly 1 completion published, both split gaps resolved,
	// both experiments transitioned 50 -> 75%, and the 255 unrelated gaps remain isolated.
	trA2, err := reg2.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: expA})
	noErr(t, err, "ListExperimentTrials expA phase 2")
	trACnt2, _ := countTaskTrials(trA2, "swm-zzz", splitTask)
	wantEq(t, trACnt2, 1, "phase 2: exactly 1 trial for expA")

	trB2, err := reg2.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: expB})
	noErr(t, err, "ListExperimentTrials expB phase 2")
	trBCnt2, _ := countTaskTrials(trB2, "swm-zzz", splitTask)
	wantEq(t, trBCnt2, 1, "phase 2: exactly 1 repaired trial for expB")

	pgA, err := reg2.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{ExperimentID: expA})
	noErr(t, err, "ListExperimentCompletions expA phase 2")
	compCntA, compEv := countTaskCompletions(pgA.Events, "swm-zzz", splitTask)
	wantEq(t, compCntA, 1, "phase 2: exactly 1 completion published after both trials repaired")
	wantTrue(t, compEv.TelemetryComplete && compEv.Accepted && len(compEv.ExperimentIDs) == 2, "phase 2: completion flags")

	splitGapsP2, err := reg2.ListOpenExperimentGapsForJob(ctx, splitJob, 1)
	noErr(t, err, "ListOpenExperimentGapsForJob phase 2")
	wantEq(t, len(splitGapsP2), 0, "phase 2: both split trial gaps must be resolved atomically")

	for _, eid := range []string{expA, expB} {
		hasGap, _, gErr := reg2.HasOpenTelemetryGaps(ctx, eid)
		noErr(t, gErr, "HasOpenTelemetryGaps phase 2 "+eid)
		wantTrue(t, !hasGap, "phase 2: zero open gaps for %s", eid)
		sp, xErr := reg2.GetExperiment(ctx, eid)
		noErr(t, xErr, "GetExperiment phase 2 "+eid)
		wantEq(t, sp.TreatmentPct, 75, "phase 2: "+eid+" must transition 50->75% after both repairs")
	}

	unrelatedOpen, err := reg2.ListOpenExperimentGaps(ctx, "exp-unrelated", 300)
	noErr(t, err, "ListOpenExperimentGaps unrelated")
	wantEq(t, len(unrelatedOpen), 255, "255 unrelated open gaps must remain untouched")
}

func TestExperimentFeed_CrossJobAndCrossGenAckRejectionPreservesHoldAndStartupReplay(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), decisions.ShadowDBFileName)

	runner1 := newTestJevRunnerAtDB(t, dbPath)
	reg1 := decisions.NewExperimentRegistry(runner1.Store())

	const (
		expB  = "exp-cj-b"
		expG2 = "exp-cg-g2"
	)
	seedRampReadyExperiment(t, ctx, reg1, expB, "ada.cj_b")
	seedRampReadyExperiment(t, ctx, reg1, expG2, "ada.cg_g2")

	// 1. Two-job case: Job A publishes cleanly (and attempts cross-job ack of Job B -> rejected).
	// Job B is enrolled in expB with an unrepaired trial_write gap + replayable terminal intent.
	taskB := pickTreatmentTaskName(t, expB, "swm-cj", "job-b", 50)
	jobA := "swm-cj:job-a"
	jobB := "swm-cj:" + taskB
	resB, err := reg1.EvalExperiment(ctx, "ada.cj_b", jobB)
	noErr(t, err, "EvalExperiment jobB")
	wantEq(t, resB.Arm, decisions.ArmTreatment, "jobB arm")

	now := time.Now().UTC()
	intentB := decisions.TerminalIntentKey(jobB, 1)
	gapB := "gap:" + jobB + ":g1:" + expB
	payloadB, err := encodeTerminalIntentPayload(&expFinalizePayload{
		UnitKey:            jobB,
		SwarmID:            "swm-cj",
		TaskName:           taskB,
		MemberName:         "w1",
		Role:               RoleWorker,
		CostTier:           "standard",
		Outcome:            "accept",
		ExplicitSourceKind: decisions.CompletionSourceProduct,
		SourceKind:         decisions.CompletionSourceProduct,
		TraceDigest:        "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		StartedAtFallback:  now.Add(-time.Second),
		Now:                now,
		Generation:         1,
		CostUSD:            0.10,
		CostValid:          true,
		WorkerValid:        true,
		VerifierValid:      true,
		Accepted:           true,
	})
	noErr(t, err, "encode payloadB")
	noErr(t, reg1.RecordExperimentGap(ctx, decisions.ExperimentFeedGap{
		GapID: gapB, JobID: jobB, SwarmID: "swm-cj", TaskName: taskB,
		ExperimentID: expB, Stage: decisions.GapStageTrialWrite, TerminalGen: 1, LastError: "busy-b",
	}), "record gapB")
	noErr(t, reg1.RecordTerminalIntent(ctx, decisions.ExperimentTerminalIntent{
		IntentKey: intentB, JobID: jobB, SwarmID: "swm-cj", TaskName: taskB,
		TerminalGen: 1, Outcome: "accept", ExperimentIDs: []string{expB}, PayloadJSON: payloadB,
	}), "record intentB")

	// 2. Same-job / different-generation case: swm-cg:job-same gen 1 publishes cleanly (and attempts
	// cross-generation ack of gen 2 -> rejected), while gen 2 remains pending, blocked, and replayable.
	sameTask := pickTreatmentTaskName(t, expG2, "swm-cg", "job-same", 50)
	sameJob := "swm-cg:" + sameTask
	resG2, err := reg1.EvalExperiment(ctx, "ada.cg_g2", sameJob)
	noErr(t, err, "EvalExperiment sameJob")
	wantEq(t, resG2.Arm, decisions.ArmTreatment, "sameJob arm")

	intentG2 := decisions.TerminalIntentKey(sameJob, 2)
	gapG2 := "gap:" + sameJob + ":g2:" + expG2
	payloadG2, err := encodeTerminalIntentPayload(&expFinalizePayload{
		UnitKey:            sameJob,
		SwarmID:            "swm-cg",
		TaskName:           sameTask,
		MemberName:         "w1",
		Role:               RoleWorker,
		CostTier:           "standard",
		Outcome:            "accept",
		ExplicitSourceKind: decisions.CompletionSourceProduct,
		SourceKind:         decisions.CompletionSourceProduct,
		TraceDigest:        "sha256:cccccccccccccccccccccccccccccccc",
		StartedAtFallback:  now.Add(-time.Second),
		Now:                now,
		Generation:         2,
		CostUSD:            0.10,
		CostValid:          true,
		WorkerValid:        true,
		VerifierValid:      true,
		Accepted:           true,
	})
	noErr(t, err, "encode payloadG2")
	noErr(t, reg1.RecordExperimentGap(ctx, decisions.ExperimentFeedGap{
		GapID: gapG2, JobID: sameJob, SwarmID: "swm-cg", TaskName: sameTask,
		ExperimentID: expG2, Stage: decisions.GapStageTrialWrite, TerminalGen: 2, LastError: "busy-g2",
	}), "record gapG2")
	noErr(t, reg1.RecordTerminalIntent(ctx, decisions.ExperimentTerminalIntent{
		IntentKey: intentG2, JobID: sameJob, SwarmID: "swm-cg", TaskName: sameTask,
		TerminalGen: 2, Outcome: "accept", ExperimentIDs: []string{expG2}, PayloadJSON: payloadG2,
	}), "record intentG2")

	// Cross-job attempt: publishing Job A with Job B's gapB and intentB MUST fail with ErrInvalidExperiment.
	evA := decisions.ExperimentCompletionEvent{
		JobID: jobA, SwarmID: "swm-cj", TaskName: "job-a", SourceKind: decisions.CompletionSourceProduct,
		TerminalStatus: "accepted", TerminalGen: 1, Accepted: true, FirstPassAccepted: true, TelemetryComplete: true,
	}
	_, crossJobErr := reg1.PublishCompletionAndAckAtomic(ctx, evA, []string{gapB}, intentB, now)
	wantTrue(t, errors.Is(crossJobErr, decisions.ErrInvalidExperiment), "cross-job ack must reject with ErrInvalidExperiment, got %v", crossJobErr)
	_, err = reg1.PublishCompletionAndAckAtomic(ctx, evA, nil, decisions.TerminalIntentKey(jobA, 1), now)
	noErr(t, err, "clean publish Job A")

	// Cross-generation attempt: publishing sameJob gen 1 with gen 2's gapG2 and intentG2 MUST fail with ErrInvalidExperiment.
	evSameG1 := decisions.ExperimentCompletionEvent{
		JobID: sameJob, SwarmID: "swm-cg", TaskName: sameTask, SourceKind: decisions.CompletionSourceProduct,
		TerminalStatus: "accepted", TerminalGen: 1, Accepted: true, FirstPassAccepted: true, TelemetryComplete: true,
	}
	_, crossGenErr := reg1.PublishCompletionAndAckAtomic(ctx, evSameG1, []string{gapG2}, intentG2, now)
	wantTrue(t, errors.Is(crossGenErr, decisions.ErrInvalidExperiment), "cross-gen ack must reject with ErrInvalidExperiment, got %v", crossGenErr)
	_, err = reg1.PublishCompletionAndAckAtomic(ctx, evSameG1, nil, decisions.TerminalIntentKey(sameJob, 1), now)
	noErr(t, err, "clean publish sameJob gen 1")

	// Verify BOTH Job B and sameJob gen 2 remain pending, blocked (promotion hold), and unpublished before startup replay!
	for _, tc := range []struct {
		expID, jobID string
		gen          int
	}{
		{expID: expB, jobID: jobB, gen: 1},
		{expID: expG2, jobID: sameJob, gen: 2},
	} {
		gaps, gErr := reg1.ListOpenExperimentGapsForJob(ctx, tc.jobID, tc.gen)
		noErr(t, gErr, "ListOpenExperimentGapsForJob "+tc.expID)
		wantEq(t, len(gaps), 1, tc.expID+" gap must stay open")

		ev, eErr := reg1.EvaluateExperiment(ctx, tc.expID, time.Now().UTC())
		noErr(t, eErr, "EvaluateExperiment "+tc.expID)
		wantEq(t, ev.Action, decisions.ExperimentActionHold, tc.expID+" must Hold before replay")
		wantEq(t, ev.Reason, "incomplete_telemetry_gap", tc.expID+" hold reason")

		trs, sErr := reg1.EvaluateScopedExperiments(ctx, []string{tc.expID}, decisions.CompletionSourceProduct, "premature-check", time.Now().UTC())
		noErr(t, sErr, "EvaluateScopedExperiments "+tc.expID)
		wantEq(t, len(trs), 0, tc.expID+" must not transition before replay")
	}
	pendingBefore, err := reg1.ListPendingTerminalIntents(ctx, 20)
	noErr(t, err, "ListPendingTerminalIntents before restart")
	wantEq(t, len(pendingBefore), 2, "both Job B and sameJob gen 2 intents must remain pending")
	_ = runner1.Close()

	// Fresh Manager + ShadowRunner on the same DB without calling FlushExperiments:
	// startup replay must replay BOTH Job B and sameJob gen 2, persist their trials,
	// publish 1 completion each, resolve both gaps, ack both intents, and ramp both 50->75%!
	tls2 := newTaperTestLS()
	mgr2 := newCascadeMgr(t, tls2)
	runner2 := newTestJevRunnerAtDB(t, dbPath)
	mgr2.SetJevRunner(runner2)
	reg2 := mgr2.ExperimentRegistry()

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		rem, pErr := reg2.ListPendingTerminalIntents(ctx, 20)
		noErr(t, pErr, "poll pending intents")
		spB, bErr := reg2.GetExperiment(ctx, expB)
		noErr(t, bErr, "poll expB")
		spG2, gErr := reg2.GetExperiment(ctx, expG2)
		noErr(t, gErr, "poll expG2")
		if len(rem) == 0 && spB.TreatmentPct == 75 && spG2.TreatmentPct == 75 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	remAfter, err := reg2.ListPendingTerminalIntents(ctx, 20)
	noErr(t, err, "ListPendingTerminalIntents after startup replay")
	wantEq(t, len(remAfter), 0, "both intents must be replayed and acknowledged on startup")

	pgB, err := reg2.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{ExperimentID: expB})
	noErr(t, err, "ListExperimentCompletions expB")
	cntB, _ := countTaskCompletions(pgB.Events, "swm-cj", taskB)
	wantEq(t, cntB, 1, "Job B must replay and publish exactly 1 completion")

	pgG2, err := reg2.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{ExperimentID: expG2})
	noErr(t, err, "ListExperimentCompletions expG2")
	var g2Matched int
	for _, ev := range pgG2.Events {
		if ev.JobID == sameJob && ev.TerminalGen == 2 {
			g2Matched++
		}
	}
	wantEq(t, g2Matched, 1, "sameJob gen 2 must replay and publish exactly 1 completion")

	for _, eid := range []string{expB, expG2} {
		hasGap, _, gErr := reg2.HasOpenTelemetryGaps(ctx, eid)
		noErr(t, gErr, "HasOpenTelemetryGaps after replay "+eid)
		wantTrue(t, !hasGap, "%s must have 0 open gaps after replay", eid)
		sp, xErr := reg2.GetExperiment(ctx, eid)
		noErr(t, xErr, "GetExperiment after replay "+eid)
		wantEq(t, sp.TreatmentPct, 75, eid+" must ramp 50->75% after replay")
	}
}

func TestExperimentFeed_TatrixSingleControllerCutoverAndWTUValid(t *testing.T) {
	ctx := context.Background()
	h, _, _ := newTaperTestHarness(t, nil)
	runner := newTestJevRunner(t, &taperTestTransport{})
	h.mgr.SetJevRunner(runner)
	reg := h.mgr.ExperimentRegistry()

	seedTatrixExp := func(expID, flagKey string, hardDrop float64, treatAccept bool) {
		_, _, err := reg.UpsertManagedExperiment(ctx, decisions.ExperimentSpec{
			ID:            expID,
			FlagKey:       flagKey,
			Layer:         expID,
			LayerMode:     decisions.LayerModeOrthogonal,
			TreatmentPct:  50,
			State:         decisions.ExperimentStateRunning,
			PrimaryMetric: "accept_rate",
			Config: decisions.ExperimentConfig{
				MinTrialsPerArm:  10,
				RampSteps:        []int{10, 25, 50, 75, 100},
				MSPRTTau:         0.05,
				HardAcceptDropPP: hardDrop,
			},
		}, decisions.ExperimentManagementPolicy{
			ManagedBy:         decisions.ExperimentManagedByTatrix,
			Creator:           "tatrix",
			PolicyRev:         "rev-cutover",
			AllowedSourceKind: decisions.CompletionSourceProduct,
		})
		noErr(t, err, "UpsertManagedExperiment "+expID)

		nowNs := time.Now().UTC().UnixNano()
		var ctrlKeys, treatKeys []string
		for idx := 0; len(ctrlKeys) < 20 || len(treatKeys) < 20; idx++ {
			uk := fmt.Sprintf("cut-%s:u-%d", expID, idx)
			if decisions.HashExperimentBucket(expID, uk) < 50 {
				if len(treatKeys) < 20 {
					treatKeys = append(treatKeys, uk)
				}
			} else if len(ctrlKeys) < 20 {
				ctrlKeys = append(ctrlKeys, uk)
			}
		}
		for i, uk := range ctrlKeys {
			res, eErr := reg.EvalExperiment(ctx, flagKey, uk)
			noErr(t, eErr, "eval ctrl")
			wantEq(t, res.Arm, decisions.ArmControl, "ctrl arm")
			ctrlAcc := true
			if treatAccept {
				ctrlAcc = i < 6
			}
			noErr(t, reg.RecordExperimentTrial(ctx, decisions.ExperimentTrial{
				TrialID: fmt.Sprintf("%s:c:%d", expID, i), UnitKey: uk, ExperimentID: expID,
				StageAtNs: res.StageAtNs, TreatmentPct: 50, Arm: decisions.ArmControl, Mode: decisions.ExperimentStateRunning,
				SwarmID: "seed-c", TaskName: fmt.Sprintf("tc-%d", i), Accepted: ctrlAcc, Gen1Accepted: ctrlAcc,
				CostUSD: 0.1, CostValid: true, DurationMs: 120000, CreatedAtNs: nowNs - 1000,
			}), "seed ctrl")
		}
		for i, uk := range treatKeys {
			res, eErr := reg.EvalExperiment(ctx, flagKey, uk)
			noErr(t, eErr, "eval treat")
			wantEq(t, res.Arm, decisions.ArmTreatment, "treat arm")
			noErr(t, reg.RecordExperimentTrial(ctx, decisions.ExperimentTrial{
				TrialID: fmt.Sprintf("%s:t:%d", expID, i), UnitKey: uk, ExperimentID: expID,
				StageAtNs: res.StageAtNs, TreatmentPct: 50, Arm: decisions.ArmTreatment, Mode: decisions.ExperimentStateRunning,
				SwarmID: "seed-t", TaskName: fmt.Sprintf("tt-%d", i), Accepted: treatAccept, Gen1Accepted: treatAccept,
				CostUSD: 0.1, CostValid: true, DurationMs: 120000, CreatedAtNs: nowNs - 1000,
			}), "seed treat")
		}
	}

	const winID = "exp-tatrix-cutover-win"
	const hardID = "exp-tatrix-cutover-hard"
	seedTatrixExp(winID, "ada.tatrix_win", 0, true)
	seedTatrixExp(hardID, "ada.tatrix_hard", 0.10, false)

	f := h.initSwarm("conv-tatrix-cutover", "Tatrix Cutover", "Verify single-controller cutover", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = false
		r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeShadow}
	})
	w1 := spawnTaperable(f, "w1", "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")

	// Clear usageTracker so we also verify TaperWTU -> WTUValid=true when usage == nil.
	origTracker := h.mgr.usageTracker
	h.mgr.usageTracker = nil
	defer func() { h.mgr.usageTracker = origTracker }()

	taskWin := pickTreatmentTaskName(t, winID, f.id, "twin", 50)
	f.task(taskWin, "Winning product completion", func(r *CreateTaskRequest) { r.Scope = "source_kind:product" })
	f.claim(taskWin, w1.Name)
	h.mgr.dynamicModel.mu.Lock()
	h.mgr.dynamicModel.trials[taperTaskKey{swarmID: f.id, taskName: taskWin}] = &taperTrialState{TaskWTU: 9.25}
	h.mgr.dynamicModel.mu.Unlock()
	f.report(w1.Name, taskWin, "done")
	f.review("v1", taskWin, false, "ok")
	f.resolve(taskWin, "accept", "ok")

	taskHard := pickTreatmentTaskName(t, hardID, f.id, "thard", 50)
	f.task(taskHard, "Hard breach product completion", func(r *CreateTaskRequest) { r.Scope = "source_kind:product" })
	f.claim(taskHard, w1.Name)
	f.report(w1.Name, taskHard, "done")
	f.review("v1", taskHard, false, "ok")
	f.resolve(taskHard, "accept", "ok")

	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments")

	// 1. Winning Tatrix experiment MUST remain at 50% (inline promotion skipped; scheduled_wake also blocked).
	winSpec, err := reg.GetExperiment(ctx, winID)
	noErr(t, err, "GetExperiment win")
	wantEq(t, winSpec.TreatmentPct, 50, "tatrix win must not inline-promote 50->75%")

	evWin, err := reg.EvaluateExperiment(ctx, winID, time.Now().UTC())
	noErr(t, err, "EvaluateExperiment win")
	wantEq(t, evWin.Action, decisions.ExperimentActionRampUp, fmt.Sprintf("win still proposes ramp_up for tatrix (reason=%q breaches=%v ctrlP95=%.1f treatP95=%.1f)", evWin.Reason, evWin.GuardrailBreaches, evWin.Stats.Control.P95DurationMs, evWin.Stats.Treatment.P95DurationMs))
	trWake, savedWake, err := reg.ApplyEvaluationAction(ctx, evWin, "scheduled_wake:sched-loop", time.Now().UTC())
	noErr(t, err, "scheduled_wake apply")
	wantTrue(t, trWake == nil && savedWake.TreatmentPct == 50, "scheduled_wake must be blocked for tatrix")

	// 2. Hard guardrail breach on Tatrix experiment rolls back/kills immediately via hard-guardrail-guard.
	hardSpec, err := reg.GetExperiment(ctx, hardID)
	noErr(t, err, "GetExperiment hard")
	wantTrue(t, hardSpec.State == decisions.ExperimentStateKilled || hardSpec.State == decisions.ExperimentStateRolledBack, "hard guardrail must kill or roll back immediately")
	wantEq(t, hardSpec.TreatmentPct, 0, "hard guardrail rollback sets 0%")

	// 3. TaperWTU propagates with WTUValid=true when usage == nil; 0/0 stays WTUValid=false.
	trialsWin, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: winID, SwarmID: f.id, Limit: 10})
	noErr(t, err, "list win trials")
	var gotWinTrial, gotHardTrial *decisions.ExperimentTrial
	for i := range trialsWin {
		if trialsWin[i].TaskName == taskWin {
			gotWinTrial = &trialsWin[i]
		}
		if trialsWin[i].TaskName == taskHard {
			gotHardTrial = &trialsWin[i]
		}
	}
	wantTrue(t, gotWinTrial != nil && gotWinTrial.WTUValid && gotWinTrial.WTUConsumedEst == 9.25, "taper WTU with usage==nil must mark WTUValid=true")
	wantTrue(t, gotHardTrial != nil && !gotHardTrial.WTUValid && gotHardTrial.WTUConsumedEst == 0, "0/0 without taper/usage must stay WTUValid=false")

	feedPage, err := reg.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{Limit: 20})
	noErr(t, err, "list completions")
	var gotWinComp, gotHardComp *decisions.ExperimentCompletionEvent
	for i := range feedPage.Events {
		if feedPage.Events[i].TaskName == taskWin {
			gotWinComp = &feedPage.Events[i]
		}
		if feedPage.Events[i].TaskName == taskHard {
			gotHardComp = &feedPage.Events[i]
		}
	}
	wantTrue(t, gotWinComp != nil && gotWinComp.WTUValid && gotWinComp.WTUConsumedEst == 9.25, "completionEv taper WTU must propagate WTUValid=true")
	wantTrue(t, gotHardComp != nil && !gotHardComp.WTUValid && gotHardComp.WTUConsumedEst == 0, "completionEv 0/0 without taper/usage must stay WTUValid=false")
}

func TestExperimentFeed_WTUValidCompleteRolesVsMissingVerifier(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	ctx := context.Background()
	h, _, _ := newTaperTestHarness(t, &taperTestTransport{})
	reg := h.mgr.ExperimentRegistry()
	const id = "exp-wtu-roles-feed"
	_, err := reg.UpsertExperiment(ctx, decisions.ExperimentSpec{
		ID: id, FlagKey: "roles.feed.flag", TreatmentPct: 100, State: decisions.ExperimentStateRunning, PrimaryMetric: "wtu_consumed_est",
	})
	noErr(t, err, "upsert experiment")
	f := h.initSwarm("conv-roles-feed", "Role usage feed", "Verify complete role totals vs missing verifier across trial and completion", func(r *InitSwarmRequest) {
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

	// 1. Complete worker + verifier role totals (no taper) => WTUValid=true on both trial and completion.
	f.task("complete-roles", "Complete worker and verifier role totals")
	f.claim("complete-roles", w.Name)
	worker += 1000
	h.mgr.usageTracker.ApplyMonotonicUsage(w.ConversationID, lsclient.TokenUsage{InputTokens: worker})
	f.report(w.Name, "complete-roles", "done")
	verifier += 500
	h.mgr.usageTracker.ApplyMonotonicUsage(v.ConversationID, lsclient.TokenUsage{OutputTokens: verifier})
	f.review(v.Name, "complete-roles", false, "ok")
	f.resolve("complete-roles", "accept", "ok")

	// 2. Positive worker with missing verifier usage and no taper => WTUValid=false on both trial and completion.
	f.task("missing-verifier", "Positive worker with missing verifier and no taper")
	f.claim("missing-verifier", w.Name)
	worker += 1000
	h.mgr.usageTracker.ApplyMonotonicUsage(w.ConversationID, lsclient.TokenUsage{InputTokens: worker})
	f.report(w.Name, "missing-verifier", "done")
	h.mgr.usageTracker.ApplyMonotonicUsage(v.ConversationID, lsclient.TokenUsage{OutputTokens: verifier})
	f.review(v.Name, "missing-verifier", false, "ok")
	f.resolve("missing-verifier", "accept", "ok")

	// 3. Partial usage with usage!=nil + TaperWTU>0 (missing verifier) must STILL stay WTUValid=false.
	f.task("missing-verifier-taper", "Positive worker and taper with missing verifier")
	f.claim("missing-verifier-taper", w.Name)
	worker += 1000
	h.mgr.usageTracker.ApplyMonotonicUsage(w.ConversationID, lsclient.TokenUsage{InputTokens: worker})
	h.mgr.dynamicModel.mu.Lock()
	h.mgr.dynamicModel.trials[taperTaskKey{swarmID: f.id, taskName: "missing-verifier-taper"}] = &taperTrialState{TaskWTU: 7.5}
	h.mgr.dynamicModel.mu.Unlock()
	f.report(w.Name, "missing-verifier-taper", "done")
	h.mgr.usageTracker.ApplyMonotonicUsage(v.ConversationID, lsclient.TokenUsage{OutputTokens: verifier})
	f.review(v.Name, "missing-verifier-taper", false, "ok")
	f.resolve("missing-verifier-taper", "accept", "ok")

	// 4. Parity edge (#169): HasUsage=true with both role totals zero and TaperWTU=5 must
	// NOT substitute TaperWTU (leaving both completion and trial at (0, false)), whereas
	// no-tracker fallback (HasUsage=false) substitutes TaperWTU=5 and marks both (5, true).
	tr := h.mgr.ensureExperimentTracker()
	nowFinalize := time.Now().UTC()
	enqueueSyntheticFinalize := func(taskName string, hasUsage, workerValid, verifierValid bool, taperWTU float64) {
		unitKey := f.id + ":" + taskName
		_, eErr := reg.EvalAllExperiments(ctx, unitKey)
		noErr(t, eErr, "EvalAllExperiments "+taskName)
		fp := &expFinalizePayload{
			Registry:      reg,
			UnitKey:       unitKey,
			SwarmID:       f.id,
			TaskName:      taskName,
			MemberName:    w.Name,
			Role:          RoleWorker,
			Outcome:       "accept",
			SourceKind:    decisions.CompletionSourceProduct,
			Generation:    1,
			Accepted:      true,
			HasUsage:      hasUsage,
			WorkerWTU:     0,
			VerifierWTU:   0,
			WorkerValid:   workerValid,
			VerifierValid: verifierValid,
			TaperWTU:      taperWTU,
			Now:           nowFinalize,
		}
		intentKey, iErr := tr.persistTerminalIntent(reg, fp)
		noErr(t, iErr, "persistTerminalIntent "+taskName)
		fp.IntentKey = intentKey
		tr.enqueue(expAsyncEvent{kind: expEvFinalize, finalize: fp})
	}
	enqueueSyntheticFinalize("tracked-zeros-missing-worker", true, false, true, 5.0)
	enqueueSyntheticFinalize("tracked-zeros-both-invalid", true, false, false, 5.0)
	enqueueSyntheticFinalize("no-tracker-taper-zero-roles", false, false, false, 5.0)

	noErr(t, h.mgr.FlushExperiments(ctx), "FlushExperiments roles")

	trials, err := reg.ListExperimentTrials(ctx, decisions.ExperimentTrialFilter{ExperimentID: id, SwarmID: f.id, Limit: 20})
	noErr(t, err, "ListExperimentTrials")
	trialByTask := make(map[string]decisions.ExperimentTrial, len(trials))
	for _, trRow := range trials {
		trialByTask[trRow.TaskName] = trRow
	}
	compPage, err := reg.ListExperimentCompletions(ctx, decisions.ExperimentCompletionFilter{Limit: 20})
	noErr(t, err, "ListExperimentCompletions")
	compByTask := make(map[string]decisions.ExperimentCompletionEvent, len(compPage.Events))
	for _, ev := range compPage.Events {
		if ev.SwarmID == f.id {
			compByTask[ev.TaskName] = ev
		}
	}

	completeTr, ok := trialByTask["complete-roles"]
	wantTrue(t, ok && completeTr.WTUValid && completeTr.WorkerWTU == 1000.0 && completeTr.VerifierWTU == 1000.0 && completeTr.WTUConsumedEst == 2000.0,
		"complete-roles trial=%+v, want WTUValid=true total=2000", completeTr)
	completeEv, ok := compByTask["complete-roles"]
	wantTrue(t, ok && completeEv.WTUValid && completeEv.WTUConsumedEst == 2000.0,
		"complete-roles completion=%+v, want WTUValid=true total=2000", completeEv)

	missTr, ok := trialByTask["missing-verifier"]
	wantTrue(t, ok && !missTr.WTUValid && missTr.WorkerWTU == 1000.0 && missTr.VerifierWTU == 0 && missTr.WTUConsumedEst == 1000.0,
		"missing-verifier trial=%+v, want WTUValid=false worker=1000 total=1000", missTr)
	missEv, ok := compByTask["missing-verifier"]
	wantTrue(t, ok && !missEv.WTUValid && missEv.WTUConsumedEst == 1000.0,
		"missing-verifier completion=%+v, want WTUValid=false total=1000", missEv)

	taperMissTr, ok := trialByTask["missing-verifier-taper"]
	wantTrue(t, ok && !taperMissTr.WTUValid && taperMissTr.WorkerWTU > 1000.0 && taperMissTr.VerifierWTU == 0 && taperMissTr.WTUConsumedEst == taperMissTr.WorkerWTU,
		"missing-verifier-taper trial=%+v, want WTUValid=false WorkerWTU=WTUConsumedEst>1000 (taper must not mask missing verifier)", taperMissTr)
	taperMissEv, ok := compByTask["missing-verifier-taper"]
	wantTrue(t, ok && !taperMissEv.WTUValid && taperMissEv.WTUConsumedEst == taperMissTr.WTUConsumedEst,
		"missing-verifier-taper completion=%+v, want WTUValid=false total=%v", taperMissEv, taperMissTr.WTUConsumedEst)

	for _, zeroTask := range []string{"tracked-zeros-missing-worker", "tracked-zeros-both-invalid"} {
		zTr, ok := trialByTask[zeroTask]
		wantTrue(t, ok && !zTr.WTUValid && zTr.WTUConsumedEst == 0 && zTr.WorkerWTU == 0 && zTr.VerifierWTU == 0,
			"%s trial=%+v, want WTUConsumedEst=0 WTUValid=false", zeroTask, zTr)
		zEv, ok := compByTask[zeroTask]
		wantTrue(t, ok && !zEv.WTUValid && zEv.WTUConsumedEst == 0,
			"%s completion=%+v, want WTUConsumedEst=0 WTUValid=false", zeroTask, zEv)
	}

	noTrkTr, ok := trialByTask["no-tracker-taper-zero-roles"]
	wantTrue(t, ok && noTrkTr.WTUValid && noTrkTr.WTUConsumedEst == 5.0,
		"no-tracker-taper-zero-roles trial=%+v, want WTUConsumedEst=5 WTUValid=true", noTrkTr)
	noTrkEv, ok := compByTask["no-tracker-taper-zero-roles"]
	wantTrue(t, ok && noTrkEv.WTUValid && noTrkEv.WTUConsumedEst == 5.0,
		"no-tracker-taper-zero-roles completion=%+v, want WTUConsumedEst=5 WTUValid=true", noTrkEv)

	stats, err := reg.AggregateExperimentStats(ctx, id, 0)
	noErr(t, err, "AggregateExperimentStats")
	wantEq(t, stats.Treatment.WTUValidN, 2, "complete-roles + no-tracker-taper count toward WTUValidN")
	wantEq(t, stats.Treatment.TotalWTUConsumed, 2005.0, "incomplete missing-verifier/tracked-zero trials excluded from TotalWTUConsumed")
}
