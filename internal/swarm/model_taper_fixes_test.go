package swarm

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestModelTaper_Fixes_StartRouterNoSelfCredit(t *testing.T) {
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	h, _, runner := newTaperTestHarness(t, tr)

	// 1. Shadow mode: start decision is NOT applied, clean gen-1 accept must record baselineProfile ("frontier_heavy").
	fSh := h.initSwarm("conv-coord-fix-sh", "Shadow No Self-Credit", "Verify unacted shadow prediction records baselineProfile", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeShadow
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})
	wSh := spawnTaperable(fSh, "w-sh", "pro-next")
	spawnParked(fSh, "v-sh", RoleVerifier, "opus-high")
	fSh.task("t_sh_unacted", "Shadow unacted start router", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"fix/sh.go"} })
	fSh.claim("t_sh_unacted", wSh.Name)
	wantEq(t, fSh.state().Members[wSh.Name].ModelEnum, synthCodeProNext, "shadow mode must not switch model at start")
	fSh.report(wSh.Name, "t_sh_unacted", "shadow work")
	fSh.review("v-sh", "t_sh_unacted", false, "clean accept")

	// 2. A/B control arm: start decision is NOT applied, clean gen-1 accept must record baselineProfile ("frontier_heavy").
	fAB := h.initSwarm("conv-coord-fix-ab", "AB Control No Self-Credit", "Verify unacted control arm prediction records baselineProfile", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeAB
			p.TreatmentPct = 50
			p.StartRoutingEnabled = true
		})
	})
	ctrlTask := findTaskForArm("t_fix_ctrl_", fAB.id, TaperArmControl, 50)
	wCtrl := spawnTaperable(fAB, "w-ctrl", "pro-next")
	spawnParked(fAB, "v-ab", RoleVerifier, "opus-high")
	fAB.task(ctrlTask, "AB control unacted start router", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"fix/ctrl.go"} })
	fAB.claim(ctrlTask, wCtrl.Name)
	wantEq(t, fAB.state().Members[wCtrl.Name].ModelEnum, synthCodeProNext, "AB control arm must not switch model at start")
	fAB.report(wCtrl.Name, ctrlTask, "control work")
	fAB.review("v-ab", ctrlTask, false, "clean accept")

	// 3. Active mode with !prep.ShouldSwitch (CostTierCritical floor blocks step-down) vs applied start switch.
	fAct := h.initSwarm("conv-coord-fix-act", "Active ShouldSwitch Check", "Verify !ShouldSwitch records baselineProfile while applied switch records StartProfile", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})
	wNoSwitch := spawnTaperable(fAct, "w-nosw", "pro-next")
	wSwitched := spawnTaperable(fAct, "w-sw", "pro-next")
	spawnParked(fAct, "v-act", RoleVerifier, "opus-high")

	fAct.task("t_noswitch", "Critical floor prevents step-down", func(r *CreateTaskRequest) {
		r.CostTier = CostTierCritical
		r.OwnedPaths = []string{"fix/nosw.go"}
	})
	prepNoSw, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, fAct.id, "t_noswitch", wNoSwitch.Name)
	noErr(t, err, "EvaluateTaskStart t_noswitch")
	wantTrue(t, prepNoSw != nil && !prepNoSw.ShouldSwitch, "CostTierCritical must leave prep.ShouldSwitch=false")
	fAct.claim("t_noswitch", wNoSwitch.Name)
	wantEq(t, fAct.state().Members[wNoSwitch.Name].ModelEnum, synthCodeProNext, "!ShouldSwitch must keep pro-next")
	fAct.report(wNoSwitch.Name, "t_noswitch", "done")
	fAct.review("v-act", "t_noswitch", false, "clean accept")

	fAct.task("t_applied", "Standard task switches to flash-next", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"fix/sw.go"}
	})
	fAct.claim("t_applied", wSwitched.Name)
	wantEq(t, fAct.state().Members[wSwitched.Name].ModelEnum, synthCodeFlashNext, "applied start switch moves pro-next -> flash-next")
	fAct.report(wSwitched.Name, "t_applied", "done")
	fAct.review("v-act", "t_applied", false, "clean accept")

	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush taper trials")
	noErr(t, runner.Flush(h.ctx), "flush shadow outcomes")

	joined, jErr := runner.Store().ListJoinedEvaluations(h.ctx, decisions.ScorecardFilter{Hook: decisions.HookTaskStartRouter})
	noErr(t, jErr, "ListJoinedEvaluations task_start_router")

	byTask := make(map[string]decisions.JoinedEvaluation)
	for _, je := range joined {
		if je.Outcome != nil {
			byTask[je.Observation.TaskName] = je
		}
	}

	for _, unactedTask := range []string{"t_sh_unacted", ctrlTask, "t_noswitch"} {
		je, ok := byTask[unactedTask]
		wantTrue(t, ok, "expected joined start_router evaluation for %s", unactedTask)
		wantEq(t, je.Observation.PredictedLabel, "fast_standard", "predicted label for "+unactedTask)
		wantEq(t, je.Outcome.BaselineLabel, "frontier_heavy", "baseline label for "+unactedTask)
		wantEq(t, je.Outcome.ActualLabel, "frontier_heavy", "unacted decision must record baselineProfile as ActualLabel for "+unactedTask)
		wantTrue(t, je.Outcome.OutcomeSuccess != nil && *je.Outcome.OutcomeSuccess, "clean gen-1 accept keeps OutcomeSuccess=true for %s", unactedTask)
	}

	jeApplied, ok := byTask["t_applied"]
	wantTrue(t, ok, "expected joined start_router evaluation for t_applied")
	wantEq(t, jeApplied.Outcome.BaselineLabel, "frontier_heavy", "baseline label for t_applied")
	wantEq(t, jeApplied.Outcome.ActualLabel, "fast_standard", "applied start switch records StartProfile as ActualLabel")
	wantTrue(t, jeApplied.Outcome.OutcomeSuccess != nil && *jeApplied.Outcome.OutcomeSuccess, "t_applied OutcomeSuccess=true")
}

func TestModelTaper_Fixes_RemoteAggregateCostAndZeroTokens(t *testing.T) {
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("fast_standard", 0.92, 1, 1.0)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	h, tls, runner := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-fix-rem", "Remote Cost & Zero-Token Tag", "Verify remote aggregate CostEstimateUSD==0 and zero-token tag", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})
	spawnParked(f, "v-rem", RoleVerifier, "opus-high")

	// 1. Remote Comlink worker with aggregate-only tokens (and stale LS cache guard for enqueueTrialFlush).
	wRemAgg := spawnTaperable(f, "w-rem-agg", "pro-next")
	ls := f.live()
	remAggConv := "comlink:peer-remote:fix-agg"
	ls.mu.Lock()
	mutateMemberForTest(ls, wRemAgg.Name, func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ConversationID = remAggConv
	})
	ls.mu.Unlock()
	f.convs[wRemAgg.Name] = remAggConv
	// Also populate local LS usageByConv with aggregate-only tokens to verify enqueueTrialFlush does not inflate cost.
	tls.locked(func() {
		tls.usageByConv[remAggConv] = &lsclient.TokenUsage{InputTokens: 60000}
	})
	h.mgr.RecordRemoteTokenUsage(f.id, remAggConv, 10000)
	f.task("t_rem_agg", "Remote aggregate token task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"rem/agg.go"} })
	f.claim("t_rem_agg", wRemAgg.Name)
	h.mgr.RecordRemoteTokenUsage(f.id, remAggConv, 52000)
	f.complete("t_rem_agg", wRemAgg.Name, "v-rem", "remote agg done")

	// 2. Local worker with split tokens -> CostEstimateUSD > 0 unchanged.
	wLocal := spawnTaperable(f, "w-local", "pro-next")
	localConv := f.conv(wLocal.Name)
	tls.setSessionState(localConv, lsclient.SessionState{
		Status: "CASCADE_RUN_STATUS_RUNNING",
		Usage: &lsclient.TokenUsage{
			InputTokens:     4000,
			OutputTokens:    1200,
			CacheReadTokens: 800,
			ThinkingTokens:  500,
			ModelCalls:      3,
		},
	})
	f.task("t_local_split", "Local split token task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"rem/local.go"} })
	f.claim("t_local_split", wLocal.Name)
	tls.setSessionState(localConv, lsclient.SessionState{
		Status: "CASCADE_RUN_STATUS_IDLE",
		Usage: &lsclient.TokenUsage{
			InputTokens:     8000,
			OutputTokens:    2400,
			CacheReadTokens: 1600,
			ThinkingTokens:  1000,
			ModelCalls:      6,
		},
	})
	f.complete("t_local_split", wLocal.Name, "v-rem", "local split done")

	// 3. Remote Comlink worker with 0 tokens finalized as incomplete -> tagged remote_tokens_unavailable, TotalModelCalls == 0.
	wRemZero := spawnTaperable(f, "w-rem-zero", "pro-next")
	remZeroConv := "comlink:peer-remote:fix-zero"
	ls.mu.Lock()
	mutateMemberForTest(ls, wRemZero.Name, func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ConversationID = remZeroConv
	})
	ls.mu.Unlock()
	f.convs[wRemZero.Name] = remZeroConv
	f.task("t_rem_zero", "Remote zero-token incomplete task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"rem/zero.go"} })
	f.claim("t_rem_zero", wRemZero.Name)
	f.resolve("t_rem_zero", "incomplete", "remote worker disconnected")

	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush trials")
	noErr(t, runner.Flush(h.ctx), "flush runner")

	trials, err := runner.Store().ListTaperTrials(h.ctx, decisions.TaperExperimentFilter{SwarmID: f.id})
	noErr(t, err, "ListTaperTrials")
	byTask := make(map[string]decisions.TaperTrial)
	for _, trRow := range trials {
		byTask[trRow.TaskName] = trRow
	}

	agg, ok := byTask["t_rem_agg"]
	wantTrue(t, ok, "expected t_rem_agg trial")
	wantEq(t, agg.TotalTokens, int64(42000), "t_rem_agg TotalTokens intact")
	wantEq(t, agg.InputTokens, int64(42000), "t_rem_agg InputTokens intact")
	wantEq(t, agg.TotalModelCalls, 1, "t_rem_agg TotalModelCalls == 1")
	wantEq(t, agg.CostEstimateUSD, 0.0, "remote aggregate-only tokens must leave CostEstimateUSD == 0")
	wantContains(t, agg.Notes, "remote_total_tokens_only", "t_rem_agg note preserved")

	loc, ok := byTask["t_local_split"]
	wantTrue(t, ok, "expected t_local_split trial")
	wantEq(t, loc.TotalTokens, int64(6000), "t_local_split TotalTokens delta")
	wantTrue(t, loc.CostEstimateUSD > 0, "local split-token CostEstimateUSD must remain > 0 (got %v)", loc.CostEstimateUSD)

	zero, ok := byTask["t_rem_zero"]
	wantTrue(t, ok, "expected t_rem_zero trial")
	wantEq(t, zero.OutcomeStatus, TaskStatusIncomplete, "t_rem_zero outcome status")
	wantEq(t, zero.TotalTokens, int64(0), "t_rem_zero TotalTokens == 0")
	wantEq(t, zero.TotalModelCalls, 0, "t_rem_zero TotalModelCalls == 0")
	wantEq(t, zero.CostEstimateUSD, 0.0, "t_rem_zero CostEstimateUSD == 0")
	wantContains(t, zero.Notes, "remote_tokens_unavailable", "t_rem_zero tagged remote_tokens_unavailable")
	wantEq(t, strings.Count(zero.Notes, "remote_tokens_unavailable"), 1, "remote_tokens_unavailable must be deduplicated")
}

func TestModelTaper_Fixes_StartEvalClaimableStatusGuards(t *testing.T) {
	tr := &taperTestTransport{
		handler: func(_ string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
		},
	}
	h, _, _ := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-fix-guard", "Start Eval Status Guards", "Block orphaned task_start_router on non-claimable statuses", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})
	w1 := spawnTaperable(f, "w-guard", "pro-next")
	spawnParked(f, "v-guard", RoleVerifier, "opus-high")
	ls := f.live()

	nonClaimable := []string{
		TaskStatusIncomplete,
		TaskStatusAccepted,
		TaskStatusCancelled,
		TaskStatusSuperseded,
		TaskStatusBypassed,
		TaskStatusActive,
		TaskStatusReported,
		TaskStatusWaitingHold,
		TaskStatusWaitingDeps,
		TaskStatusWaitingGate,
	}

	for _, status := range nonClaimable {
		taskName := "t_guard_" + status
		f.task(taskName, "Status "+status, func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"guard/" + status + ".go"}
		})
		ls.mu.Lock()
		mutateTaskForTest(ls, taskName, func(tk *TaskRecord) {
			tk.Status = status
		})
		rec := ls.aggregate.Task(taskName)
		mem := ls.aggregate.Member(w1.Name)
		needs := h.mgr.dynamicModel.needsStartEvalLocked(ls, rec, mem)
		ls.mu.Unlock()
		wantTrue(t, !needs, "needsStartEvalLocked must return false for status %s", status)

		beforeRPCs := len(tr.snapshotReqs(decisions.HookTaskStartRouter))
		prep, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, taskName, w1.Name)
		noErr(t, err, "EvaluateTaskStart "+status)
		wantTrue(t, prep == nil, "EvaluateTaskStart must return nil for status %s", status)
		afterRPCs := len(tr.snapshotReqs(decisions.HookTaskStartRouter))
		wantEq(t, afterRPCs-beforeRPCs, 0, "0 Decisions RPCs for status "+status)

		// Also verify prepareClaimTask fires 0 Decisions RPCs on non-claimable statuses.
		h.mgr.dynamicModel.prepareClaimTask(ls, w1.Name, ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.conv(w1.Name),
			TaskName:     taskName,
		})
		wantEq(t, len(tr.snapshotReqs(decisions.HookTaskStartRouter))-beforeRPCs, 0, "prepareClaimTask 0 RPCs for "+status)
	}

	// Verify claimable statuses (unclaimed and waiting_paths) still evaluate normally.
	for _, status := range []string{TaskStatusUnclaimed, TaskStatusWaitingPaths} {
		taskName := "t_allow_" + status
		f.task(taskName, "Claimable "+status, func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"guard/allow_" + status + ".go"}
		})
		ls.mu.Lock()
		mutateTaskForTest(ls, taskName, func(tk *TaskRecord) {
			tk.Status = status
		})
		rec := ls.aggregate.Task(taskName)
		mem := ls.aggregate.Member(w1.Name)
		needs := h.mgr.dynamicModel.needsStartEvalLocked(ls, rec, mem)
		ls.mu.Unlock()
		wantTrue(t, needs, "needsStartEvalLocked must return true for claimable status %s", status)

		beforeRPCs := len(tr.snapshotReqs(decisions.HookTaskStartRouter))
		prep, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, taskName, w1.Name)
		noErr(t, err, "EvaluateTaskStart "+status)
		wantTrue(t, prep != nil && prep.ShouldSwitch, "EvaluateTaskStart must evaluate claimable status %s", status)
		wantEq(t, len(tr.snapshotReqs(decisions.HookTaskStartRouter))-beforeRPCs, 1, "1 Decisions RPC for claimable status "+status)
	}
}

func TestModelTaper_Fixes_StartSwitchRecordedInTrialTelemetry(t *testing.T) {
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("lite_mechanical", 0.96, 0, 0.11)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	h, tls, runner := newTaperTestHarness(t, tr)
	tls.setModels(makeCatalogWith(time.Now().UTC(), map[string]float64{
		synthBucketLite:      80,
		synthBucketFlashNext: 60,
		synthBucketProNext:   90,
		synthBucket3P:        85,
	}))

	f := h.initSwarm("conv-coord-start-tel", "Start Switch Telemetry", "Record taper_start in jev_taper_trials without breaking outcome label", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
			p.AllowLiteTail = true
		})
	})
	wSw := spawnTaperable(f, "w-sw", "flash-next")
	spawnParked(f, "v-sw", RoleVerifier, "opus-high")
	f.task("t_start_sw", "Trivial task switches flash-next -> flash-lite", func(r *CreateTaskRequest) {
		r.CostTier = CostTierTrivial
		r.OwnedPaths = []string{"tel/sw.go"}
	})
	f.claim("t_start_sw", wSw.Name)
	wantEq(t, f.state().Members[wSw.Name].ModelEnum, synthCodeLite, "worker stepped down to flash-lite")
	f.report(wSw.Name, "t_start_sw", "done")
	f.review("v-sw", "t_start_sw", false, "clean gen-1 accept")

	// Control arm must keep SwitchCount=0, empty Switches, and InitialModel == FinalModel.
	fCtrl := h.initSwarm("conv-coord-start-tel-ctrl", "Start Switch Control", "Unacted control records zero switches", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeAB
			p.TreatmentPct = 0
			p.StartRoutingEnabled = true
			p.AllowLiteTail = true
		})
	})
	wCtrl := spawnTaperable(fCtrl, "w-ctrl", "flash-next")
	spawnParked(fCtrl, "v-ctrl", RoleVerifier, "opus-high")
	fCtrl.task("t_start_ctrl", "Control task stays on flash-next", func(r *CreateTaskRequest) {
		r.CostTier = CostTierTrivial
		r.OwnedPaths = []string{"tel/ctrl.go"}
	})
	fCtrl.claim("t_start_ctrl", wCtrl.Name)
	fCtrl.report(wCtrl.Name, "t_start_ctrl", "done")
	fCtrl.review("v-ctrl", "t_start_ctrl", false, "clean gen-1 accept")

	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush taper trials")
	noErr(t, runner.Flush(h.ctx), "flush shadow outcomes")

	trials, err := runner.Store().ListTaperTrials(h.ctx, decisions.TaperExperimentFilter{Category: decisions.CategoryModelTier})
	noErr(t, err, "ListTaperTrials")
	byTask := make(map[string]decisions.TaperTrial, len(trials))
	for _, trRow := range trials {
		byTask[trRow.TaskName] = trRow
	}

	swTrial, ok := byTask["t_start_sw"]
	wantTrue(t, ok, "missing t_start_sw trial")
	wantEq(t, swTrial.InitialModel, synthCodeFlashNext, "InitialModel preserves pre-switch model")
	wantEq(t, swTrial.FinalModel, synthCodeLite, "FinalModel reflects post-switch model")
	wantEq(t, swTrial.SwitchCount, 1, "SwitchCount includes taper_start")
	wantEq(t, len(swTrial.Switches), 1, "Switches contains taper_start event")
	wantEq(t, swTrial.Switches[0].Action, taperActionStart, "switch action")
	wantEq(t, swTrial.Switches[0].FromModel, synthCodeFlashNext, "switch from_model")
	wantEq(t, swTrial.Switches[0].ToModel, synthCodeLite, "switch to_model")
	wantEq(t, swTrial.Switches[0].DecisionID, swTrial.StartDecisionID, "switch decision_id matches StartDecisionID")
	wantTrue(t, math.Abs(swTrial.Switches[0].Confidence-0.96) < 1e-9, "switch confidence preserved, got %v", swTrial.Switches[0].Confidence)

	ctrlTrial, ok := byTask["t_start_ctrl"]
	wantTrue(t, ok, "missing t_start_ctrl trial")
	wantEq(t, ctrlTrial.InitialModel, synthCodeFlashNext, "control InitialModel unchanged")
	wantEq(t, ctrlTrial.FinalModel, synthCodeFlashNext, "control FinalModel unchanged")
	wantEq(t, ctrlTrial.SwitchCount, 0, "control SwitchCount stays 0")
	wantEq(t, len(ctrlTrial.Switches), 0, "control Switches stays empty")

	joined, jErr := runner.Store().ListJoinedEvaluations(h.ctx, decisions.ScorecardFilter{Hook: decisions.HookTaskStartRouter})
	noErr(t, jErr, "ListJoinedEvaluations")
	var found bool
	for _, je := range joined {
		if je.Observation.TaskName == "t_start_sw" && je.Outcome != nil {
			found = true
			wantEq(t, je.Outcome.ActualLabel, "lite_mechanical", "start-only switch must not overwrite lite_mechanical with fast_standard")
			wantTrue(t, strings.Contains(je.Outcome.Notes, "switches=0 start_switched=true"), "unexpected outcome notes: %s", je.Outcome.Notes)
		}
	}
	wantTrue(t, found, "expected joined start_router outcome for t_start_sw")
}

func TestModelTaper_Fixes_StartRouterClampsToFloorRank(t *testing.T) {
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("lite_mechanical", 0.92, 0, 0.20)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	h, tls, _ := newTaperTestHarness(t, tr)
	tls.setModels(makeCatalogWith(time.Now().UTC(), map[string]float64{
		synthBucketLite:      80,
		synthBucketFlashNext: 60,
		synthBucketProNext:   90,
	}))
	f := h.initSwarm("conv-coord-floor-clamp", "Start Router Floor Clamp", "Clamp lite_mechanical prediction to annealMinRank instead of dropping step-down", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
			p.AllowLiteTail = true
		})
	})

	cases := []struct {
		name         string
		startModel   string
		costTier     string
		wantSwitch   bool
		wantTargetEn string
	}{
		{name: "t_complex_clamps", startModel: "pro-next", costTier: CostTierComplex, wantSwitch: true, wantTargetEn: synthCodeFlashNext},
		{name: "t_standard_stays", startModel: "flash-next", costTier: CostTierStandard, wantSwitch: false, wantTargetEn: ""},
		{name: "t_trivial_drops_lite", startModel: "flash-next", costTier: CostTierTrivial, wantSwitch: true, wantTargetEn: synthCodeLite},
		{name: "t_critical_stays", startModel: "pro-next", costTier: CostTierCritical, wantSwitch: false, wantTargetEn: ""},
	}
	for i, tc := range cases {
		w := spawnTaperable(f, "w-fl-"+string(rune('a'+i)), tc.startModel)
		f.task(tc.name, "Floor clamp case "+tc.name, func(r *CreateTaskRequest) {
			r.CostTier = tc.costTier
			r.OwnedPaths = []string{"floor/" + tc.name + ".go"}
		})
		prep, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, tc.name, w.Name)
		noErr(t, err, "EvaluateTaskStart "+tc.name)
		wantTrue(t, prep != nil, "expected prep for %s", tc.name)
		wantEq(t, prep.ShouldSwitch, tc.wantSwitch, "ShouldSwitch for "+tc.name)
		if tc.wantSwitch {
			wantEq(t, prep.Target.Enum, tc.wantTargetEn, "Target.Enum for "+tc.name)
		}
	}
}

func TestModelTaper_Fixes_P0MidTaskAnnealMinRankFloorAndCommitGuard(t *testing.T) {
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("frontier_heavy", 0.92, 3, 3.0)
			}
			return makeModelTaperResp("taper_model", 0.96, false, 1)
		},
	}
	h, tls, _ := newTaperTestHarness(t, tr)
	tls.setModels(makeCatalogWith(time.Now().UTC(), map[string]float64{
		synthBucketLite:      85,
		synthBucketFlashNext: 85,
		synthBucketProNext:   85,
		synthBucketAlpha:     85,
		synthBucket3P:        85,
	}))
	f := h.initSwarm("conv-coord-mid-floor", "Mid-Task Floor Guard", "Enforce annealMinRank(rec.CostTier) in mid-task taper and commit guards", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = false
			p.AllowLiteTail = true
			p.MinStepsBeforeTaper = 3
			p.MinModelCallsBeforeTaper = 1
			p.CheckIntervalSteps = 20
			p.CheckIntervalCalls = 1
			p.MaxSwitchesPerGen = 2
			p.SafeStepGate = true
		})
	})
	spawnParked(f, "v1", RoleVerifier, "opus-high")

	// 1. CostTierCritical (floor=4): pro-next MUST NOT taper down to flash-next mid-task.
	wCrit := spawnTaperable(f, "w-crit", "pro-next")
	f.task("t_mid_crit", "Critical mid-task floor", func(r *CreateTaskRequest) {
		r.CostTier = CostTierCritical
		r.OwnedPaths = []string{"floor/crit.go"}
	})
	claimAndWake(f, "t_mid_crit", wCrit.Name)
	seedWatchdogTaperBaseline(t, h, tls, f.id, wCrit.Name, f.conv(wCrit.Name), 3)
	tls.setSessionState(f.conv(wCrit.Name), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		Usage:     &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 2000, OutputTokens: 400},
	})
	swCrit, actCrit, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_mid_crit", wCrit.Name)
	noErr(t, err, "mid-task critical floor")
	wantTrue(t, !swCrit && actCrit == "keep", "CostTierCritical must block mid-task taper_model (got sw=%v act=%q)", swCrit, actCrit)
	wantEq(t, f.state().Members[wCrit.Name].ModelEnum, synthCodeProNext, "CostTierCritical keeps pro-next")
	wantEq(t, len(tr.snapshotReqs(decisions.HookModelTaper)), 0, "no Jev call when no legal rung or possible split hint")

	// 2. CostTierStandard (floor=2) with AllowLiteTail=true: flash-next MUST NOT taper down to flash-lite.
	wStd := spawnTaperable(f, "w-std", "flash-next")
	f.task("t_mid_std", "Standard mid-task floor", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"floor/std.go"}
	})
	claimAndWake(f, "t_mid_std", wStd.Name)
	seedWatchdogTaperBaseline(t, h, tls, f.id, wStd.Name, f.conv(wStd.Name), 3)
	tls.setSessionState(f.conv(wStd.Name), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		Usage:     &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 2000, OutputTokens: 400},
	})
	swStd, actStd, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_mid_std", wStd.Name)
	noErr(t, err, "mid-task standard floor")
	wantTrue(t, !swStd && actStd == "keep", "CostTierStandard must block flash-next -> flash-lite (got sw=%v act=%q)", swStd, actStd)
	wantEq(t, f.state().Members[wStd.Name].ModelEnum, synthCodeFlashNext, "CostTierStandard keeps flash-next")

	// 3. CostTierComplex (annealMinRank=2): pro-next MAY taper to flash-next, then flash-next MUST NOT drop to flash-lite.
	wCplx := spawnTaperable(f, "w-cplx", "pro-next")
	f.task("t_mid_cplx", "Complex mid-task floor", func(r *CreateTaskRequest) {
		r.CostTier = CostTierComplex
		r.OwnedPaths = []string{"floor/cplx.go"}
	})
	claimAndWake(f, "t_mid_cplx", wCplx.Name)
	seedWatchdogTaperBaseline(t, h, tls, f.id, wCplx.Name, f.conv(wCplx.Name), 3)
	tls.setSessionState(f.conv(wCplx.Name), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		Usage:     &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 2000, OutputTokens: 400},
	})
	swCplx, actCplx, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_mid_cplx", wCplx.Name)
	noErr(t, err, "mid-task complex step-down to rank 2")
	wantTrue(t, swCplx && actCplx == "taper_model", "CostTierComplex permits pro-next -> flash-next (got sw=%v act=%q)", swCplx, actCplx)
	wantEq(t, f.state().Members[wCplx.Name].ModelEnum, synthCodeFlashNext, "CostTierComplex tapered to flash-next")

	// Direct commit-guard check: targetPassesCommitGuardsLocked MUST reject below-floor downward target while allowing upward escalation.
	ls := f.live()
	ls.mu.RLock()
	critRec := ls.aggregate.Task("t_mid_crit")
	critMem := ls.aggregate.Member(wCrit.Name)
	stdRec := ls.aggregate.Task("t_mid_std")
	stdMem := ls.aggregate.Member(wStd.Name)
	downCritOK := h.mgr.dynamicModel.targetPassesCommitGuardsLocked(ls, critRec, critMem, TaperRungDecision{
		Alias: "flash-next", Enum: synthCodeFlashNext, Label: "Gemini Flash Next", BucketID: synthBucketFlashNext, CostRank: 2,
	})
	downStdLiteOK := h.mgr.dynamicModel.targetPassesCommitGuardsLocked(ls, stdRec, stdMem, TaperRungDecision{
		Alias: "flash-lite", Enum: synthCodeLite, Label: "Gemini 3.5 Flash Lite", BucketID: synthBucketLite, CostRank: 1,
	})
	upStdProOK := h.mgr.dynamicModel.targetPassesCommitGuardsLocked(ls, stdRec, stdMem, TaperRungDecision{
		Alias: "pro-next", Enum: synthCodeProNext, Label: "Gemini Pro Next", BucketID: synthBucketProNext, CostRank: 4,
	})
	ls.mu.RUnlock()
	wantTrue(t, !downCritOK, "commit guard must reject pro-next -> flash-next on CostTierCritical")
	wantTrue(t, !downStdLiteOK, "commit guard must reject flash-next -> flash-lite on CostTierStandard")
	wantTrue(t, upStdProOK, "commit guard must allow upward escalation flash-next -> pro-next")
}

func TestModelTaper_Fixes_P0StartTaperPopulatesAnnealStepAndReheats(t *testing.T) {
	profile := "fast_standard"
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp(profile, 0.94, 1, 1.0)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	h, _, _ := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-start-anneal", "Start Taper AnnealStep", "ModelTaperStart populates AnnealStep/AnnealedFrom for symmetric reheat", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoEscalate = boolPtr(true)
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})
	spawnParked(f, "v1", RoleVerifier, "opus-high")

	// 1. Step-down at start (pro-next -> flash-next): AnnealStep=1, AnnealedFrom populated, blocking dissent symmetrically reheats back to pro-next.
	wDown := spawnTaperable(f, "w-down", "pro-next")
	f.task("t_start_down", "Start step-down task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"anneal/down.go"} })
	f.claim("t_start_down", wDown.Name)
	memDown := f.state().Members[wDown.Name]
	wantEq(t, memDown.ModelEnum, synthCodeFlashNext, "start-tapered down to flash-next")
	wantEq(t, memDown.AnnealStep, 1, "ModelTaperStart step-down must increment AnnealStep")
	wantTrue(t, memDown.AnnealedFrom != "", "ModelTaperStart step-down must populate AnnealedFrom")
	wantEq(t, memDown.InitialModel, wDown.ModelRequested, "ModelTaperStart preserves InitialModel")

	f.report(wDown.Name, "t_start_down", "gen1 output")
	f.review("v1", "t_start_down", true, "missing edge case -> triggers symmetric reheat")
	waitFor(t, 2*time.Second, "blocking dissent symmetrically reheats start-tapered worker to pro-next", func() bool {
		st := f.state()
		m := st.Members[wDown.Name]
		tk := st.Tasks["t_start_down"]
		return m != nil && m.ModelEnum == synthCodeProNext && m.AnnealStep == 0 && m.AnnealedFrom == "" && tk != nil && tk.Generation == 2
	})

	// 2. Step-up at start (flash-next -> pro-next): MUST NOT mark AnnealStep > 0 or AnnealedFrom = flash-next.
	profile = "frontier_heavy"
	wUp := spawnTaperable(f, "w-up", "flash-next")
	f.task("t_start_up", "Start step-up task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"anneal/up.go"} })
	f.claim("t_start_up", wUp.Name)
	memUp := f.state().Members[wUp.Name]
	wantEq(t, memUp.ModelEnum, synthCodeProNext, "start-routed up to pro-next")
	wantEq(t, memUp.AnnealStep, 0, "ModelTaperStart step-up must keep AnnealStep == 0")
	wantEq(t, memUp.AnnealedFrom, "", "ModelTaperStart step-up must keep AnnealedFrom empty")
}

func TestModelTaper_Fixes_P0StartRouterConfidenceGating(t *testing.T) {
	var curProfile string
	var curConf float64
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp(curProfile, curConf, 1, 1.0)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	h, tls, _ := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-start-conf", "Start Confidence Gate", "Enforce MinConfThinking/MinConfModel/MinConfEscalate in evaluateTaskStartInternal", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
			p.MinConfThinking = 0.68
			p.MinConfModel = 0.75
			p.MinConfEscalate = 0.80
		})
	})

	// 1. model_tier step-down: conf 0.70 < MinConfModel (0.75) blocked; conf 0.75 allowed.
	wModel := spawnTaperable(f, "w-conf-model", "pro-next")
	f.task("t_conf_m_low", "Model tier low conf", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"conf/m1.go"} })
	curProfile, curConf = "fast_standard", 0.70
	prepLow, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_conf_m_low", wModel.Name)
	noErr(t, err, "EvaluateTaskStart model low conf")
	wantTrue(t, prepLow != nil && !prepLow.ShouldSwitch, "conf 0.70 < MinConfModel 0.75 must block start switch")

	f.task("t_conf_m_ok", "Model tier ok conf", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"conf/m2.go"} })
	curProfile, curConf = "fast_standard", 0.75
	prepOK, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_conf_m_ok", wModel.Name)
	noErr(t, err, "EvaluateTaskStart model ok conf")
	wantTrue(t, prepOK != nil && prepOK.ShouldSwitch && prepOK.Target.Enum == synthCodeFlashNext, "conf 0.75 >= MinConfModel 0.75 must allow start switch")

	// 2. thinking_effort step-down: conf 0.65 < MinConfThinking (0.68) blocked; conf 0.70 allowed (even though < MinConfModel 0.75).
	setThinkingCatalog(tls)
	wThink := spawnTaperable(f, "w-conf-think", "alpha-xhigh")
	setStandardCatalog(tls)
	f.task("t_conf_t_low", "Thinking low conf", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"conf/t1.go"} })
	curProfile, curConf = "reasoning_high", 0.65
	prepTLow, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_conf_t_low", wThink.Name)
	noErr(t, err, "EvaluateTaskStart thinking low conf")
	wantTrue(t, prepTLow != nil && !prepTLow.ShouldSwitch, "conf 0.65 < MinConfThinking 0.68 must block thinking start switch")

	f.task("t_conf_t_ok", "Thinking ok conf", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"conf/t2.go"} })
	curProfile, curConf = "reasoning_high", 0.70
	prepTOK, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_conf_t_ok", wThink.Name)
	noErr(t, err, "EvaluateTaskStart thinking ok conf")
	wantTrue(t, prepTOK != nil && prepTOK.ShouldSwitch && prepTOK.Target.Enum == synthCodeAlphaHigh, "conf 0.70 >= MinConfThinking 0.68 must allow thinking start switch")

	// 3. step-up escalation at start (flash-next -> pro-next): conf 0.78 < MinConfEscalate (0.80) blocked; conf 0.82 allowed.
	wEsc := spawnTaperable(f, "w-conf-esc", "flash-next")
	f.task("t_conf_e_low", "Escalate low conf", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"conf/e1.go"} })
	curProfile, curConf = "frontier_heavy", 0.78
	prepELow, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_conf_e_low", wEsc.Name)
	noErr(t, err, "EvaluateTaskStart escalate low conf")
	wantTrue(t, prepELow != nil && !prepELow.ShouldSwitch, "conf 0.78 < MinConfEscalate 0.80 must block start step-up")

	f.task("t_conf_e_ok", "Escalate ok conf", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"conf/e2.go"} })
	curProfile, curConf = "frontier_heavy", 0.82
	prepEOK, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_conf_e_ok", wEsc.Name)
	noErr(t, err, "EvaluateTaskStart escalate ok conf")
	wantTrue(t, prepEOK != nil && prepEOK.ShouldSwitch && prepEOK.Target.Enum == synthCodeProNext, "conf 0.82 >= MinConfEscalate 0.80 must allow start step-up")
}
