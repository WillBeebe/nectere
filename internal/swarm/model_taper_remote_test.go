package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func attachComlinkMemberForTest(f *swarmFixture, name, model, peer, convID string, mod ...func(*SpawnMemberRequest)) *MemberRecord {
	f.t.Helper()
	w := spawnTaperable(f, name, model, mod...)
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, w.Name, func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ComlinkPeer = peer
		m.ConversationID = convID
	})
	ls.mu.Unlock()
	f.convs[w.Name] = convID
	return w
}

func TestModelTaper_RemoteStructsPointerBeforeScalarLayout(t *testing.T) {
	checkStruct := func(name string, rt reflect.Type) {
		t.Helper()
		seenScalar := false
		prevAlign := 0
		for i := 0; i < rt.NumField(); i++ {
			f := rt.Field(i)
			if containsPointer(f.Type) {
				wantTrue(t, !seenScalar, "%s field %s (%s) contains pointer after scalar tail", name, f.Name, f.Type)
				continue
			}
			seenScalar = true
			align := f.Type.Align()
			wantTrue(t, prevAlign == 0 || align <= prevAlign, "%s scalar tail alignment increases at %s (%s align=%d > prev=%d)", name, f.Name, f.Type, align, prevAlign)
			prevAlign = align
		}
	}
	checkStruct("RemoteTaskProgressSnapshot", reflect.TypeOf(RemoteTaskProgressSnapshot{}))
	checkStruct("RemoteMidTaskTaperRequest", reflect.TypeOf(RemoteMidTaskTaperRequest{}))
	checkStruct("RemoteMidTaskTaperResult", reflect.TypeOf(RemoteMidTaskTaperResult{}))
	checkStruct("remoteProgressState", reflect.TypeOf(remoteProgressState{}))
}

func TestModelTaper_RemoteParentMidTask_SplitTokensActuateAndWatchdog(t *testing.T) {
	var actionMu sync.Mutex
	midAction := "taper_model"
	midConf := 0.94
	setMid := func(act string, conf float64) {
		actionMu.Lock()
		midAction, midConf = act, conf
		actionMu.Unlock()
	}

	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("frontier_heavy", 0.92, 3, 3.0)
			}
			actionMu.Lock()
			act, conf := midAction, midConf
			actionMu.Unlock()
			return makeModelTaperResp(act, conf, act == "escalate", 1)
		},
	}
	h, tls, runner := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-rem-mid", "Remote Mid-Task Taper", "Parent-driven Comlink mid-task tapering with split tokens and Watchdog.Tick", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = false
			p.MinStepsBeforeTaper = 4
			p.MinModelCallsBeforeTaper = 2
			p.CheckIntervalSteps = 4
			p.CheckIntervalCalls = 1
			p.SwitchCooldownSec = 1
			p.MaxSwitchesPerGen = 2
			p.SafeStepGate = true
			// ParentMidTaskComlinkEnabled defaults true via DefaultDynamicModelPolicy.
		})
	})
	wantTrue(t, f.state().DynamicModelPolicy.ParentMidTaskComlinkEnabled, "ParentMidTaskComlinkEnabled must default true")
	spawnParked(f, "v-rem", RoleVerifier, "opus-high")

	remConv := "comlink:peer-hub-1:rem-worker-1"
	wRem := attachComlinkMemberForTest(f, "w-rem", "pro-next", "peer-hub-1", remConv)
	f.task("t_rem_mid", "Remote Comlink mid-task taper", func(r *CreateTaskRequest) {
		r.CostTier = CostTierComplex
		r.OwnedPaths = []string{"remote/mid.go"}
	})
	f.claim("t_rem_mid", wRem.Name)
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, wRem.Name, func(m *MemberRecord) { m.WaitingExplicit = false })
	ls.mu.Unlock()

	// Without cached remote progress, Comlink worker is NOT yet taperEligible in collectWatchdogSnapshot.
	watchedBefore := h.mgr.collectSupervisedMembers()
	for _, wm := range watchedBefore {
		if wm.memberName == wRem.Name {
			wantTrue(t, !wm.taperEligible, "Comlink worker without cached progress must not be taperEligible yet")
		}
	}

	var rpcMu sync.Mutex
	var gotReqs []RemoteMidTaskTaperRequest
	var appliedCount atomic.Int32
	h.mgr.SetRemoteMidTaskTaperFunc(func(_ context.Context, req RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error) {
		rpcMu.Lock()
		gotReqs = append(gotReqs, req)
		rpcMu.Unlock()
		appliedCount.Add(1)
		return RemoteMidTaskTaperResult{
			Applied:             true,
			ActualModelEnum:     req.TargetModelEnum,
			InterruptOverheadMs: 42,
			StepCount:           8,
			Usage: &lsclient.TokenUsage{
				InputTokens:     7500,
				OutputTokens:    2100,
				CacheReadTokens: 1200,
				ThinkingTokens:  600,
				ModelCalls:      4,
			},
		}, nil
	})

	// Record fresh remote progress with real split lsclient.TokenUsage.
	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:          f.id,
		MemberName:       wRem.Name,
		TaskName:         "t_rem_mid",
		ConvID:           remConv,
		Peer:             "peer-hub-1",
		Status:           "CASCADE_RUN_STATUS_RUNNING",
		CurrentModelEnum: synthCodeProNext,
		LastReplyExcerpt: "implemented core parser, running tests",
		RecentTools:      []string{"read_file", "edit_file", "run_command"},
		Usage: &lsclient.TokenUsage{
			InputTokens:     6000,
			OutputTokens:    1600,
			CacheReadTokens: 900,
			ThinkingTokens:  500,
			ModelCalls:      3,
		},
		Generation:   1,
		StepCount:    7,
		ReadSteps:    3,
		EditSteps:    2,
		CommandSteps: 2,
	})

	// Verify currentMemberTokenUsage returns real split remote tokens.
	ls.mu.RLock()
	gotUsage, hasU, isRem := h.mgr.dynamicModel.currentMemberTokenUsage(ls, ls.aggregate.Member(wRem.Name))
	ls.mu.RUnlock()
	wantTrue(t, hasU && isRem, "currentMemberTokenUsage should report remote split usage")
	wantEq(t, gotUsage.InputTokens, int64(6000), "split remote InputTokens")
	wantEq(t, gotUsage.OutputTokens, int64(1600), "split remote OutputTokens")
	wantEq(t, gotUsage.CacheReadTokens, int64(900), "split remote CacheReadTokens")
	wantEq(t, gotUsage.ThinkingTokens, int64(500), "split remote ThinkingTokens")
	wantEq(t, gotUsage.ModelCalls, 3, "split remote ModelCalls")

	// collectWatchdogSnapshot MUST now mark the Comlink worker taperEligible.
	watchedAfter := h.mgr.collectSupervisedMembers()
	foundEligible := false
	for _, wm := range watchedAfter {
		if wm.memberName == wRem.Name && wm.taperEligible && wm.activeTaskName == "t_rem_mid" {
			foundEligible = true
		}
	}
	wantTrue(t, foundEligible, "Comlink worker with fresh progress must be taperEligible in collectWatchdogSnapshot")

	// Watchdog.Tick drives parent-driven remote mid-task tapering without local LS summaries!
	h.mgr.promptSupervisor.tick()
	waitFor(t, 3*time.Second, "Watchdog.Tick actuates remote mid-task taper pro-next -> flash-next", func() bool {
		st := f.state()
		m := st.Members[wRem.Name]
		return m != nil && m.ModelEnum == synthCodeFlashNext && m.TaperSwitches == 1
	})

	// Local LS MUST NEVER be interrupted or sent continuation messages for remote Comlink workers.
	wantEq(t, len(tls.cancelledList()), 0, "local LS CancelCascadeInvocation must never be called for remote Comlink worker")
	wantEq(t, len(tls.sentFor(remConv)), 0, "local LS SendUserCascadeMessage must never be called for remote Comlink worker")

	rpcMu.Lock()
	wantEq(t, len(gotReqs), 1, "expected 1 RemoteMidTaskTaperFunc RPC")
	req0 := gotReqs[0]
	rpcMu.Unlock()
	wantEq(t, req0.SwarmID, f.id, "remote req SwarmID")
	wantEq(t, req0.Peer, "peer-hub-1", "remote req Peer")
	wantEq(t, req0.MemberName, wRem.Name, "remote req MemberName")
	wantEq(t, req0.TaskName, "t_rem_mid", "remote req TaskName")
	wantEq(t, req0.Generation, uint64(1), "remote req Generation")
	wantEq(t, req0.Action, "taper_model", "remote req Action")
	wantEq(t, req0.FromModelEnum, synthCodeProNext, "remote req FromModelEnum")
	wantEq(t, req0.TargetModelEnum, synthCodeFlashNext, "remote req TargetModelEnum")
	wantTrue(t, req0.SafeStepGate, "remote req SafeStepGate")

	expectSysEntry(t, f, "model_tapered", func(e BoardEntry) bool {
		return e.TaskName == "t_rem_mid" && e.Meta["remote"] == "true" && e.Meta["peer"] == "peer-hub-1" && e.Meta["to_enum"] == synthCodeFlashNext
	}, "expected remote model_tapered system board entry")

	// Record post-taper split usage and complete the task -> verify non-zero CostEstimateUSD and TaperSwitchEvent!
	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:    f.id,
		MemberName: wRem.Name,
		TaskName:   "t_rem_mid",
		ConvID:     remConv,
		Peer:       "peer-hub-1",
		Status:     "CASCADE_RUN_STATUS_IDLE",
		Generation: 1,
		StepCount:  12,
		Usage: &lsclient.TokenUsage{
			InputTokens:     10500,
			OutputTokens:    3100,
			CacheReadTokens: 1800,
			ThinkingTokens:  800,
			ModelCalls:      6,
		},
	})
	setMid("keep", 0.90)
	f.complete("t_rem_mid", wRem.Name, "v-rem", "remote mid-task taper done")

	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush remote taper trials")
	noErr(t, runner.Flush(h.ctx), "flush runner")

	trials, err := runner.Store().ListTaperTrials(h.ctx, decisions.TaperExperimentFilter{SwarmID: f.id})
	noErr(t, err, "ListTaperTrials remote")
	wantEq(t, len(trials), 1, "expected 1 remote taper trial")
	trRow := trials[0]
	wantEq(t, trRow.InitialModel, synthCodeProNext, "InitialModel")
	wantEq(t, trRow.FinalModel, synthCodeFlashNext, "FinalModel")
	wantEq(t, trRow.SwitchCount, 1, "SwitchCount")
	wantEq(t, len(trRow.Switches), 1, "Switches len")
	wantEq(t, trRow.Switches[0].Action, "taper_model", "switch action")
	wantEq(t, trRow.Switches[0].InterruptOverheadMs, int64(42), "remote InterruptOverheadMs preserved")
	wantEq(t, trRow.InputTokens, int64(10500), "real split InputTokens")
	wantEq(t, trRow.OutputTokens, int64(3100), "real split OutputTokens")
	wantEq(t, trRow.ThinkingTokens, int64(800), "real split ThinkingTokens")
	wantEq(t, trRow.TotalModelCalls, 6, "real split TotalModelCalls")
	wantTrue(t, trRow.CostEstimateUSD > 0, "real split remote tokens MUST produce non-zero CostEstimateUSD (got %v)", trRow.CostEstimateUSD)
	wantTrue(t, !strings.Contains(trRow.Notes, "remote_total_tokens_only"), "split remote tokens must not tag remote_total_tokens_only, got %q", trRow.Notes)
}

func TestModelTaper_RemoteParentMidTask_FailOpenStaleDisabledAndGuards(t *testing.T) {
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("frontier_heavy", 0.92, 3, 3.0)
			}
			return makeModelTaperResp("taper_model", 0.95, false, 1)
		},
	}
	h, tls, _ := newTaperTestHarness(t, tr)
	// This test drives each evaluation directly. A background tick can
	// claim evalInFlight first and make the direct call return without an RPC.
	h.mgr.promptSupervisor.Stop()
	f := h.initSwarm("conv-coord-rem-guards", "Remote Mid-Task Fail-Open", "Verify fail-open on Applied=false/error/nil, stale progress, SafeStepGate, floor, and opt-out", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = false
			p.MinStepsBeforeTaper = 3
			p.MinModelCallsBeforeTaper = 2
			p.CheckIntervalSteps = 50
			p.CheckIntervalCalls = 1
			p.SwitchCooldownSec = 1
			p.MaxSwitchesPerGen = 2
			p.SafeStepGate = true
		})
	})
	spawnParked(f, "v-g", RoleVerifier, "opus-high")

	remConv := "comlink:peer-hub-2:rem-failopen"
	wRem := attachComlinkMemberForTest(f, "w-rem-fo", "pro-next", "peer-hub-2", remConv)
	f.task("t_rem_fo", "Remote fail-open task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"remote/fo.go"} })
	f.claim("t_rem_fo", wRem.Name)
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, wRem.Name, func(m *MemberRecord) { m.WaitingExplicit = false })
	ls.mu.Unlock()

	baseSnap := func(step int, calls int) RemoteTaskProgressSnapshot {
		return RemoteTaskProgressSnapshot{
			SwarmID:    f.id,
			MemberName: wRem.Name,
			TaskName:   "t_rem_fo",
			ConvID:     remConv,
			Peer:       "peer-hub-2",
			Status:     "CASCADE_RUN_STATUS_RUNNING",
			Generation: 1,
			StepCount:  step,
			Usage: &lsclient.TokenUsage{
				InputTokens:     int64(step * 1000),
				OutputTokens:    int64(step * 250),
				CacheReadTokens: int64(step * 100),
				ModelCalls:      calls,
			},
		}
	}

	// 1. Stale progress (> TTL) -> excluded from watchdog eligibility and skipped cleanly (0 Decisions RPCs).
	stale := baseSnap(6, 3)
	stale.ObservedAt = time.Now().UTC().Add(-5 * time.Minute)
	h.mgr.RecordRemoteTaskProgress(stale)
	for _, wm := range h.mgr.collectSupervisedMembers() {
		if wm.memberName == wRem.Name {
			wantTrue(t, !wm.taperEligible, "stale remote progress must not be taperEligible")
		}
	}
	beforeReqs := len(tr.snapshotReqs(decisions.HookModelTaper))
	swStale, actStale, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_rem_fo", wRem.Name)
	noErr(t, err, "stale remote eval")
	wantTrue(t, !swStale && actStale == "", "stale remote progress must skip without switching")
	wantEq(t, len(tr.snapshotReqs(decisions.HookModelTaper))-beforeReqs, 0, "stale remote progress must emit 0 Decisions RPCs")

	// 2. Nil RemoteMidTaskTaperFunc -> fail-open cleanly.
	h.mgr.SetRemoteMidTaskTaperFunc(nil)
	h.mgr.RecordRemoteTaskProgress(baseSnap(6, 3))
	swNil, actNil, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_rem_fo", wRem.Name)
	noErr(t, err, "nil remote taper func fails open")
	wantTrue(t, !swNil && actNil == "", "nil remote taper func must not switch")
	wantEq(t, f.state().Members[wRem.Name].ModelEnum, synthCodeProNext, "model unchanged with nil remote func")
	wantEq(t, f.state().Members[wRem.Name].TaperSwitches, 0, "TaperSwitches remains 0")

	// 3. Applied == false -> fail-open cleanly (no AdaptMemberModel, no TaperSwitchEvent).
	var rpcCalls atomic.Int32
	h.mgr.SetRemoteMidTaskTaperFunc(func(_ context.Context, _ RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error) {
		rpcCalls.Add(1)
		return RemoteMidTaskTaperResult{Applied: false, Reason: "remote_reporting_work"}, nil
	})
	h.mgr.RecordRemoteTaskProgress(baseSnap(7, 4))
	swFalse, actFalse, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_rem_fo", wRem.Name)
	noErr(t, err, "Applied=false fails open cleanly")
	wantTrue(t, !swFalse && actFalse == "", "Applied=false must not commit switch")
	wantEq(t, rpcCalls.Load(), int32(1), "remote taper func invoked once")
	wantEq(t, f.state().Members[wRem.Name].ModelEnum, synthCodeProNext, "model unchanged on Applied=false")
	wantEq(t, f.state().Members[wRem.Name].TaperSwitches, 0, "TaperSwitches remains 0 on Applied=false")
	wantTrue(t, !h.mgr.dynamicModel.isTaperInFlight(f.id, "t_rem_fo", 1, wRem.Name), "taperInFlight cleared after Applied=false")

	// 4. Remote error -> fail-open cleanly (no AdaptMemberModel, no TaperSwitchEvent, taperInFlight cleared).
	remoteErr := errors.New("comlink peer circuit reset")
	h.mgr.SetRemoteMidTaskTaperFunc(func(_ context.Context, _ RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error) {
		rpcCalls.Add(1)
		return RemoteMidTaskTaperResult{Applied: true}, remoteErr
	})
	h.mgr.RecordRemoteTaskProgress(baseSnap(8, 5))
	swErr, actErr, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_rem_fo", wRem.Name)
	wantTrue(t, errors.Is(err, remoteErr), "expected remote RPC error, got %v", err)
	wantEq(t, rpcCalls.Load(), int32(2), "failed remote RPC invoked once after Applied=false")
	wantTrue(t, !swErr && actErr == "", "remote error must fail open without committing switch")
	wantEq(t, f.state().Members[wRem.Name].ModelEnum, synthCodeProNext, "model unchanged on remote error")
	wantEq(t, f.state().Members[wRem.Name].TaperSwitches, 0, "TaperSwitches remains 0 on remote error")
	wantTrue(t, !h.mgr.dynamicModel.isTaperInFlight(f.id, "t_rem_fo", 1, wRem.Name), "taperInFlight cleared after remote error")

	// 5. Remote SafeStepGate: ActiveMutatingTool=true blocks calling RemoteMidTaskTaperFunc past grace.
	callsBeforeSafe := rpcCalls.Load()
	h.mgr.SetRemoteMidTaskTaperFunc(func(_ context.Context, _ RemoteMidTaskTaperRequest) (RemoteMidTaskTaperResult, error) {
		rpcCalls.Add(1)
		return RemoteMidTaskTaperResult{Applied: true}, nil
	})
	unsafeSnap := baseSnap(9, 6)
	unsafeSnap.ActiveMutatingTool = true
	h.mgr.RecordRemoteTaskProgress(unsafeSnap)
	swUnsafe, actUnsafe, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_rem_fo", wRem.Name)
	noErr(t, err, "unsafe mutating tool fails open cleanly")
	wantTrue(t, !swUnsafe && actUnsafe == "", "ActiveMutatingTool must block remote interrupt")
	wantEq(t, rpcCalls.Load(), callsBeforeSafe, "RemoteMidTaskTaperFunc must not be called while ActiveMutatingTool=true")

	// Verify 0 switches recorded in trial state after all fail-open paths, and 0 local LS cancels.
	h.mgr.dynamicModel.mu.Lock()
	stTrial := h.mgr.dynamicModel.trials[taperTaskKey{swarmID: f.id, taskName: "t_rem_fo"}]
	wantTrue(t, stTrial != nil && len(stTrial.Switches) == 0, "fail-open paths must record 0 TaperSwitchEvents")
	h.mgr.dynamicModel.mu.Unlock()
	wantEq(t, len(tls.cancelledList()), 0, "zero local LS cancels for remote worker")

	// 6. ParentMidTaskComlinkEnabled == false disables Comlink mid-task tapering everywhere.
	fOff := h.initSwarm("conv-coord-rem-off", "Remote Mid-Task Disabled", "Verify ParentMidTaskComlinkEnabled=false protects Comlink workers", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = false
			p.MinStepsBeforeTaper = 3
			p.MinModelCallsBeforeTaper = 1
			p.ParentMidTaskComlinkEnabled = false
		})
	})
	remOffConv := "comlink:peer-hub-3:rem-off"
	wOff := attachComlinkMemberForTest(fOff, "w-rem-off", "pro-next", "peer-hub-3", remOffConv)
	fOff.task("t_rem_off", "Opt-out remote task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"remote/off.go"} })
	fOff.claim("t_rem_off", wOff.Name)
	lsOff := fOff.live()
	lsOff.mu.Lock()
	mutateMemberForTest(lsOff, wOff.Name, func(m *MemberRecord) { m.WaitingExplicit = false })
	polOff := h.mgr.dynamicModel.effectivePolicyLocked(lsOff)
	protOff := isMemberProtectedFromTaper(lsOff.aggregate.Member(wOff.Name), polOff)
	lsOff.mu.Unlock()
	wantTrue(t, protOff, "ParentMidTaskComlinkEnabled=false must mark Comlink worker protected")

	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:    fOff.id,
		MemberName: wOff.Name,
		TaskName:   "t_rem_off",
		ConvID:     remOffConv,
		Peer:       "peer-hub-3",
		Status:     "CASCADE_RUN_STATUS_RUNNING",
		Generation: 1,
		StepCount:  10,
		Usage:      &lsclient.TokenUsage{InputTokens: 5000, OutputTokens: 1500, ModelCalls: 4},
	})
	for _, wm := range h.mgr.collectSupervisedMembers() {
		if wm.swarmID == fOff.id && wm.memberName == wOff.Name {
			wantTrue(t, !wm.taperEligible, "ParentMidTaskComlinkEnabled=false must keep Comlink worker taperEligible=false")
		}
	}
	callsBeforeOff := rpcCalls.Load()
	swOff, actOff, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, fOff.id, "t_rem_off", wOff.Name)
	noErr(t, err, "disabled parent mid-task comlink")
	wantTrue(t, !swOff && actOff == "", "ParentMidTaskComlinkEnabled=false must skip remote mid-task taper")
	wantEq(t, rpcCalls.Load(), callsBeforeOff, "0 remote taper RPCs when ParentMidTaskComlinkEnabled=false")
}

func TestModelTaper_RemoteCheckpointTelemetryForwardingAndPreservation(t *testing.T) {
	tr := &taperTestTransport{}
	h, _, _ := newTaperTestHarness(t, tr)
	h.mgr.promptSupervisor.Stop()

	req := RemoteMidTaskTaperRequest{
		SwarmID:         "swm-ckpt-rt",
		MemberName:      "w-rem",
		TaskName:        "t-ckpt",
		TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
		CheckpointModel: "MODEL_GEMINI_FLASH_LITE",
		Generation:      2,
		Compact:         true,
	}
	raw, err := json.Marshal(req)
	noErr(t, err, "marshal RemoteMidTaskTaperRequest")
	var decoded RemoteMidTaskTaperRequest
	noErr(t, json.Unmarshal(raw, &decoded), "unmarshal RemoteMidTaskTaperRequest")
	wantEq(t, decoded.CheckpointModel, "MODEL_GEMINI_FLASH_LITE", "CheckpointModel round-trip")
	wantTrue(t, decoded.Compact, "Compact round-trip")

	const (
		member = "w-rem"
		task   = "t_ckpt"
		convID = "comlink:peer-1:ckpt-1"
	)
	f := h.initSwarm("conv-coord-ckpt-rem", "Remote Checkpoint Telemetry", "Verify remote checkpoint telemetry forwarding and preservation", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	attachComlinkMemberForTest(f, member, "pro-next", "peer-1", convID)
	f.task(task, "Remote checkpoint telemetry task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"remote/ckpt.go"} })
	swarmID := f.id

	// 1. Progress snapshot with checkpoint telemetry forwards through latestFreshRemoteProgressForTask -> remoteProgressToSessionState.
	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:              swarmID,
		MemberName:           member,
		TaskName:             task,
		ConvID:               convID,
		Peer:                 "peer-1",
		Status:               "CASCADE_RUN_STATUS_RUNNING",
		Generation:           1,
		StepCount:            14,
		CheckpointCount:      2,
		LastCheckpointStep:   9,
		StepsSinceCheckpoint: 4,
		Usage:                &lsclient.TokenUsage{InputTokens: 4000, OutputTokens: 1000, ModelCalls: 3},
	})
	snap1, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(swarmID, member, task, 1)
	wantTrue(t, ok, "expected fresh remote progress snapshot")
	wantEq(t, snap1.CheckpointCount, 2, "snap1 CheckpointCount")
	wantEq(t, snap1.LastCheckpointStep, 9, "snap1 LastCheckpointStep")
	wantEq(t, snap1.StepsSinceCheckpoint, 4, "snap1 StepsSinceCheckpoint")

	ss1 := remoteProgressToSessionState(snap1, convID)
	wantEq(t, ss1.CheckpointCount, 2, "ss1 CheckpointCount")
	wantEq(t, ss1.LastCheckpointStep, 9, "ss1 LastCheckpointStep")
	wantEq(t, ss1.StepsSinceCheckpoint, 4, "ss1 StepsSinceCheckpoint")

	// 2. Usage-only update (StepCount==0, Status=="") in sameRun must preserve checkpoint telemetry.
	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:    swarmID,
		MemberName: member,
		TaskName:   task,
		Peer:       "peer-1",
		Generation: 1,
		Usage:      &lsclient.TokenUsage{InputTokens: 5200, OutputTokens: 1400, ModelCalls: 4},
	})
	snap2, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(swarmID, member, task, 1)
	wantTrue(t, ok, "expected fresh snapshot after usage-only update")
	wantEq(t, snap2.StepCount, 14, "StepCount preserved across usage-only update")
	wantEq(t, snap2.CheckpointCount, 2, "CheckpointCount preserved across usage-only update")
	wantEq(t, snap2.LastCheckpointStep, 9, "LastCheckpointStep preserved across usage-only update")
	wantEq(t, snap2.StepsSinceCheckpoint, 4, "StepsSinceCheckpoint preserved across usage-only update")

	// 3. Subsequent step progress in sameRun updates CheckpointCount/LastCheckpointStep and resets StepsSinceCheckpoint.
	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:              swarmID,
		MemberName:           member,
		TaskName:             task,
		ConvID:               convID,
		Peer:                 "peer-1",
		Status:               "CASCADE_RUN_STATUS_RUNNING",
		Generation:           1,
		StepCount:            18,
		CheckpointCount:      3,
		LastCheckpointStep:   17,
		StepsSinceCheckpoint: 0,
		Usage:                &lsclient.TokenUsage{InputTokens: 6000, OutputTokens: 1600, ModelCalls: 5},
	})
	snap3, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(swarmID, member, task, 1)
	wantTrue(t, ok, "expected fresh snapshot after checkpoint advance")
	wantEq(t, snap3.CheckpointCount, 3, "snap3 CheckpointCount")
	wantEq(t, snap3.LastCheckpointStep, 17, "snap3 LastCheckpointStep")
	wantEq(t, snap3.StepsSinceCheckpoint, 0, "snap3 StepsSinceCheckpoint reset to 0")

	// 4. New generation starts a fresh run without leaking prior generation checkpoint counters.
	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:              swarmID,
		MemberName:           member,
		TaskName:             task,
		ConvID:               convID,
		Peer:                 "peer-1",
		Status:               "CASCADE_RUN_STATUS_RUNNING",
		Generation:           2,
		StepCount:            3,
		CheckpointCount:      0,
		LastCheckpointStep:   0,
		StepsSinceCheckpoint: 3,
		Usage:                &lsclient.TokenUsage{InputTokens: 7000, OutputTokens: 1800, ModelCalls: 6},
	})
	snap4, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTask(swarmID, member, task, 2)
	wantTrue(t, ok, "expected fresh snapshot for generation 2")
	wantEq(t, snap4.CheckpointCount, 0, "gen 2 CheckpointCount")
	wantEq(t, snap4.LastCheckpointStep, 0, "gen 2 LastCheckpointStep")
	wantEq(t, snap4.StepsSinceCheckpoint, 3, "gen 2 StepsSinceCheckpoint")
}
