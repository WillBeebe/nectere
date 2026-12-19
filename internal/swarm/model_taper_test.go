package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/lsclient"
)

// taperTestLS wraps *testFakeLS with:
//   - SessionStateProvider (`GetCascadeSessionState`)
//   - soft-cancel handling (`killBackgroundTasks == false` -> CASCADE_RUN_STATUS_IDLE without `killed`)
//   - deterministic `WaitForConversationFullyIdle` hook/gate channels for TOCTOU & taperInFlight tests.
type taperTestLS struct {
	*testFakeLS

	tmu               sync.Mutex
	sessions          map[string]*lsclient.SessionState
	cancelBGFlags     []bool
	waitHookCh        chan struct{}
	waitEnteredCh     chan string
	sessionStateErrFn func(cid string) error
	waitIdleReturn    bool
	compactDisabled   atomic.Bool
}

func (f *taperTestLS) SupportsContextCompact(string) bool { return !f.compactDisabled.Load() }

func setThinkingCatalog(tls *taperTestLS) {
	tls.setModels(makeCatalogWith(time.Now().UTC(), map[string]float64{
		synthBucketAlpha:     98,
		synthBucketFlashNext: 25,
		synthBucketProNext:   20,
		synthBucket3P:        85,
	}))
}

func setStandardCatalog(tls *taperTestLS) {
	tls.setModels(makeCatalogWith(time.Now().UTC(), map[string]float64{
		synthBucketAlpha:     60,
		synthBucketFlashNext: 40,
		synthBucketProNext:   90,
		synthBucket3P:        85,
	}))
}

func newTaperTestLS() *taperTestLS {
	t := &taperTestLS{
		testFakeLS:     newTestFakeLS(),
		sessions:       make(map[string]*lsclient.SessionState),
		waitIdleReturn: false,
	}
	setStandardCatalog(t)
	return t
}

func (f *taperTestLS) setSessionState(cid string, st lsclient.SessionState) {
	f.tmu.Lock()
	cp := st
	if cp.CascadeID == "" {
		cp.CascadeID = cid
	}
	if cp.Usage != nil {
		u := *cp.Usage
		cp.Usage = &u
	}
	cp.RecentSteps = slices.Clone(st.RecentSteps)
	f.sessions[cid] = &cp
	f.tmu.Unlock()

	if st.Status != "" {
		f.setStatus(cid, st.Status)
	}
	if st.StepCount > 0 {
		f.setStepCount(cid, uint32(st.StepCount))
	}
	if st.Usage != nil {
		f.locked(func() {
			u := *st.Usage
			f.usageByConv[cid] = &u
		})
	}
}

func (f *taperTestLS) GetCascadeSessionState(_ context.Context, cascadeID string) (*lsclient.SessionState, error) {
	f.tmu.Lock()
	errFn := f.sessionStateErrFn
	st, ok := f.sessions[cascadeID]
	var out *lsclient.SessionState
	if ok && st != nil {
		cp := *st
		if st.Usage != nil {
			u := *st.Usage
			cp.Usage = &u
		}
		cp.RecentSteps = slices.Clone(st.RecentSteps)
		out = &cp
	}
	f.tmu.Unlock()
	if errFn != nil {
		if err := errFn(cascadeID); err != nil {
			return nil, err
		}
	}

	if out == nil {
		out = &lsclient.SessionState{CascadeID: cascadeID}
	}
	f.locked(func() {
		if out.Status == "" {
			out.Status = f.statuses[cascadeID]
		}
		if out.StepCount == 0 {
			out.StepCount = int(f.stepCounts[cascadeID])
		}
		if out.WaitingStepCount == 0 {
			out.WaitingStepCount = len(f.waitingSteps[cascadeID])
		}
		if out.Usage == nil {
			if u := f.usageByConv[cascadeID]; u != nil {
				uc := *u
				out.Usage = &uc
			}
		}
	})
	return out, nil
}

func (f *taperTestLS) CancelCascadeInvocation(_ context.Context, cid string, killBackgroundTasks bool) error {
	f.tmu.Lock()
	f.cancelBGFlags = append(f.cancelBGFlags, killBackgroundTasks)
	if st := f.sessions[cid]; st != nil {
		st.Status = "CASCADE_RUN_STATUS_IDLE"
	}
	f.tmu.Unlock()

	f.locked(func() {
		f.cancelled = append(f.cancelled, cid)
		f.statuses[cid] = "CASCADE_RUN_STATUS_IDLE"
		if killBackgroundTasks {
			f.killed[cid] = true
		}
	})
	return nil
}

func (f *taperTestLS) WaitForConversationFullyIdle(ctx context.Context, cid string, waitForIdle bool) (bool, error) {
	f.tmu.Lock()
	gate := f.waitHookCh
	entered := f.waitEnteredCh
	retTimedOut := f.waitIdleReturn
	f.tmu.Unlock()

	if entered != nil {
		select {
		case entered <- cid:
		default:
		}
	}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return true, ctx.Err()
		}
	}
	return retTimedOut, nil
}

func (f *taperTestLS) cancelFlagsSnapshot() []bool {
	f.tmu.Lock()
	defer f.tmu.Unlock()
	return slices.Clone(f.cancelBGFlags)
}

var _ lsclient.API = (*taperTestLS)(nil)
var _ lsclient.TokenUsageProvider = (*taperTestLS)(nil)
var _ lsclient.SessionStateProvider = (*taperTestLS)(nil)

type recordedDecisionReq struct {
	Hook string
	Req  decisions.CreateDecisionRequest
}

type taperTestTransport struct {
	mu      sync.Mutex
	reqs    []recordedDecisionReq
	handler func(hook string, req decisions.CreateDecisionRequest) decisions.CreateDecisionResponse
}

func (tr *taperTestTransport) Name() string { return "taper-test-transport" }

func (tr *taperTestTransport) CreateDecision(_ context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
	hook := "unknown"
	if _, ok := req.Questions["start_profile"]; ok {
		hook = decisions.HookTaskStartRouter
	} else if _, ok := req.Questions["taper_action"]; ok {
		hook = decisions.HookModelTaper
	}
	tr.mu.Lock()
	tr.reqs = append(tr.reqs, recordedDecisionReq{Hook: hook, Req: req})
	h := tr.handler
	tr.mu.Unlock()

	if h != nil {
		return h(hook, req), nil
	}
	if hook == decisions.HookTaskStartRouter {
		return makeStartRouterResp("reasoning_high", 0.90, 2, 2.0), nil
	}
	return makeModelTaperResp("keep", 0.90, false, 1), nil
}

func (tr *taperTestTransport) snapshotReqs(hook string) []decisions.CreateDecisionRequest {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	var out []decisions.CreateDecisionRequest
	for _, r := range tr.reqs {
		if hook == "" || r.Hook == hook {
			out = append(out, r.Req)
		}
	}
	return out
}

func makeStartRouterResp(profile string, conf float64, level int, score float64) decisions.CreateDecisionResponse {
	return decisions.CreateDecisionResponse{
		Answers: map[string]decisions.Answer{
			"start_profile": {
				Choice:        &decisions.ChoiceAnswer{Choice: profile},
				Confidence:    conf,
				Applicability: 1.0,
			},
			"initial_difficulty": {
				Score:         &decisions.ScoreAnswer{Score: score, MostLikelyLevel: level},
				Confidence:    0.85,
				Applicability: 1.0,
			},
		},
	}
}

func makeModelTaperResp(action string, conf float64, stillHard bool, remLevel int) decisions.CreateDecisionResponse {
	tp := 0.15
	fp := 0.85
	if stillHard {
		tp, fp = 0.88, 0.12
	}
	return decisions.CreateDecisionResponse{
		Answers: map[string]decisions.Answer{
			"taper_action": {
				Choice:        &decisions.ChoiceAnswer{Choice: action},
				Confidence:    conf,
				Applicability: 1.0,
			},
			"still_hard": {
				Noul:          &decisions.NoulAnswer{Value: stillHard, TrueProbability: tp, FalseProbability: fp},
				Confidence:    0.85,
				Applicability: 1.0,
			},
			"remaining_difficulty": {
				Score:         &decisions.ScoreAnswer{Score: float64(remLevel), MostLikelyLevel: remLevel},
				Confidence:    0.80,
				Applicability: 1.0,
			},
		},
	}
}

func promptInputText(req decisions.CreateDecisionRequest) string {
	b, _ := json.Marshal(req.Input)
	return string(b)
}

func testTaperPolicy(mods ...func(*DynamicModelPolicy)) *DynamicModelPolicy {
	p := DefaultDynamicModelPolicy()
	p.Mode = TaperModeActive
	p.TreatmentPct = 100
	p.SwitchCooldownSec = 1
	for _, fn := range mods {
		if fn != nil {
			fn(&p)
		}
	}
	return &p
}

func spawnTaperable(f *swarmFixture, name, model string, mod ...func(*SpawnMemberRequest)) *MemberRecord {
	f.t.Helper()
	allMods := append([]func(*SpawnMemberRequest){func(r *SpawnMemberRequest) {
		r.StartParked = true
		r.AllowSpillover = true
	}}, mod...)
	return f.spawn(name, RoleWorker, model, allMods...)
}

func claimAndWake(f *swarmFixture, taskName, workerName string) *TaskRecord {
	f.t.Helper()
	rec := f.claim(taskName, workerName)
	waitFor(f.t, 2*time.Second, "worker woken after claim: "+workerName, func() bool {
		st := f.state()
		m := st.Members[workerName]
		return m != nil && !m.WaitingExplicit
	})
	return rec
}

func newTaperTestHarness(t *testing.T, tr decisions.Transport) (*testHarness, *taperTestLS, *decisions.ShadowRunner) {
	t.Helper()
	withSyntheticMultiBucketProfile(t)
	t.Setenv(EnvMeshPlacementPolicy, "")
	t.Setenv(EnvMaxLocalActive, "")
	tls := newTaperTestLS()
	mgr := newCascadeMgr(t, tls)
	mgr.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
	mgr.watchdog.SetActiveStallTimeout(2 * time.Minute)
	if mgr.dynamicModel != nil {
		mgr.dynamicModel.safeStepGraceTimeout = 120 * time.Millisecond
		mgr.dynamicModel.safeStepPollInterval = 15 * time.Millisecond
		mgr.dynamicModel.waitIdleTimeout = 400 * time.Millisecond
		mgr.dynamicModel.actionRPCTimeout = 400 * time.Millisecond
	}
	var runner *decisions.ShadowRunner
	if tr != nil {
		// These fixtures supply scripted transport responses. Select that
		// backend explicitly unless the test overrides it.
		mgr.SetResidentTaperDefault(false)
		runner = newTestJevRunner(t, tr)
		mgr.SetJevRunner(runner)
	}
	return &testHarness{t: t, ctx: context.Background(), ls: tls.testFakeLS, mgr: mgr}, tls, runner
}

func findTaskForArm(prefix, swarmID, wantArm string, pct int) string {
	for i := 0; i < 500; i++ {
		name := prefix + string(rune('a'+i%26)) + string(rune('0'+(i/26)%10))
		arm, _ := AssignExperimentArmForExperiment(DefaultTaperExperimentID, swarmID+":"+name, pct)
		if arm == wantArm {
			return name
		}
	}
	return prefix + "fallback"
}

// seedWatchdogTaperBaseline advances watchdog.lastEvalStep while ReportingWork=true so
// subsequent manual MaybeEvaluateMidTaskTaper calls below stepCount+CheckIntervalSteps
// never race with the 10ms background watchdog ticker for evalInFlight.
func seedWatchdogTaperBaseline(t *testing.T, h *testHarness, tls *taperTestLS, swarmID, workerName, convID string, stepCount int) {
	t.Helper()
	tls.setSessionState(convID, lsclient.SessionState{
		Status:        "CASCADE_RUN_STATUS_RUNNING",
		StepCount:     stepCount,
		ReportingWork: true,
		Usage:         &lsclient.TokenUsage{ModelCalls: 1},
	})
	h.mgr.watchdog.tick()
	scKey := swarmID + ":" + normalizeMemberName(workerName)
	waitFor(t, 2*time.Second, "seed watchdog lastEvalStep settles: "+scKey, func() bool {
		h.mgr.dynamicModel.mu.Lock()
		defer h.mgr.dynamicModel.mu.Unlock()
		_, busy := h.mgr.dynamicModel.evalInFlight[scKey]
		return !busy && h.mgr.dynamicModel.lastEvalStep[scKey] >= uint32(stepCount)
	})
}

func TestModelTaper_StructLayoutsAndZeroAllocWhenDisabled(t *testing.T) {
	// Verify every modified/new struct preserves strict pointer-before-scalar grouping.
	checkStruct := func(name string, rt reflect.Type) {
		t.Helper()
		seenScalar := false
		for i := 0; i < rt.NumField(); i++ {
			f := rt.Field(i)
			hasPtr := containsPointer(f.Type)
			if !hasPtr {
				seenScalar = true
				continue
			}
			wantTrue(t, !seenScalar, "%s field %s (%s) contains pointer after scalar tail", name, f.Name, f.Type)
		}
	}

	checkStruct("taperTrialState", reflect.TypeOf(taperTrialState{}))
	checkStruct("taperStartDecisionRecord", reflect.TypeOf(taperStartDecisionRecord{}))
	checkStruct("taperDecisionRecord", reflect.TypeOf(taperDecisionRecord{}))
	checkStruct("startRouterPrepared", reflect.TypeOf(startRouterPrepared{}))
	checkStruct("taperDecisionOutcome", reflect.TypeOf(taperDecisionOutcome{}))
	checkStruct("taperTrialFlushPayload", reflect.TypeOf(taperTrialFlushPayload{}))
	checkStruct("pendingTaperSwitch", reflect.TypeOf(pendingTaperSwitch{}))
	checkStruct("taperCacheEval", reflect.TypeOf(taperCacheEval{}))
	checkStruct("midTaskSwitchCommitInput", reflect.TypeOf(midTaskSwitchCommitInput{}))
	checkStruct("RemoteTaskProgressSnapshot", reflect.TypeOf(RemoteTaskProgressSnapshot{}))
	checkStruct("dynamicModelController", reflect.TypeOf(dynamicModelController{}))
	checkStruct("watchedMember", reflect.TypeOf(watchedMember{}))
	checkStruct("MemberRecord", reflect.TypeOf(MemberRecord{}))
	checkStruct("TaskRecord", reflect.TypeOf(TaskRecord{}))

	// Check DynamicModelPolicy sits in SwarmSnapshot pointer block before scalar/time tail.
	snapRT := reflect.TypeOf(SwarmSnapshot{})
	dmpField, ok := snapRT.FieldByName("DynamicModelPolicy")
	wantTrue(t, ok, "SwarmSnapshot missing DynamicModelPolicy field")
	// In SwarmSnapshot, Height is int64 scalar tail; DynamicModelPolicy must precede Height.
	heightField, hOK := snapRT.FieldByName("Height")
	wantTrue(t, hOK && dmpField.Offset < heightField.Offset, "SwarmSnapshot.DynamicModelPolicy must sit in pointer block before scalar tail")

	// Check Manager.dynamicModel sits in pointer block before mu mutex tail.
	mgrRT := reflect.TypeOf(Manager{})
	dmField, dmOK := mgrRT.FieldByName("dynamicModel")
	muField, muOK := mgrRT.FieldByName("mu")
	wantTrue(t, dmOK && muOK && dmField.Offset < muField.Offset, "Manager.dynamicModel must sit in pointer block before mu")

	// Zero-op & zero-regression when JevRunner is nil or policy mode == off.
	h, _, _ := newTaperTestHarness(t, nil)
	pol := DefaultDynamicModelPolicy()
	pol.Mode = TaperModeOff
	h.mgr.SetDynamicModelPolicy(&pol)
	gotPol := h.mgr.DynamicModelPolicy()
	wantEq(t, gotPol.Mode, TaperModeOff, "DynamicModelPolicy mode")

	rep, repErr := h.mgr.TaperExperimentReport(h.ctx, decisions.TaperExperimentFilter{})
	noErr(t, repErr, "TaperExperimentReport nil runner")
	wantTrue(t, rep.CategoryIsolated, "report CategoryIsolated")
	wantEq(t, len(rep.Cohorts), 0, "empty cohorts when nil runner")

	f := h.initSwarm("conv-coord-off", "Disabled Taper", "Verify no-op when disabled", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff}
	})
	w1 := spawnTaperable(f, "w1", "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t1", "Simple task")
	f.claim("t1", "w1")
	f.report("w1", "t1", "done")
	f.review("v1", "t1", false, "approved")

	st := f.state()
	wantEq(t, st.Members["w1"].ModelEnum, w1.ModelEnum, "model unchanged when disabled")
	wantEq(t, st.Members["w1"].TaperSwitches, 0, "TaperSwitches remains 0")
	wantTrue(t, st.DynamicModelPolicy != nil && st.DynamicModelPolicy.Mode == TaperModeOff, "SwarmSnapshot preserves DynamicModelPolicy")
}

func TestModelTaper_TaskStartRouter_CategoriesArmsAndSacredGuards(t *testing.T) {
	tr := &taperTestTransport{}
	tr.handler = func(_ string, req decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
	}
	h, tls, runner := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-start", "Start Router Test", "Test task_start_router", func(r *InitSwarmRequest) {
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = true
			p.GraphPropagationEnabled = true
		})
	})

	// Seed an upstream completed task + contract to verify rich context passed to Decisions.
	wUp := spawnTaperable(f, "w-up", "pro-next")
	spawnParked(f, "v-up", RoleVerifier, "opus-high")
	f.task("t_up", "Upstream API schema")
	f.claim("t_up", "w-up")
	_, bErr := h.mgr.PutBlackboardEntry(h.ctx, PutBlackboardRequest{
		SwarmID:      f.id,
		CallerConvID: f.conv(wUp.Name),
		Kind:         BlackboardKindContract,
		Domain:       "schema",
		Title:        "Contract-API-v1",
		Body:         "Signed JSON interface",
	})
	noErr(t, bErr, "PutBlackboardEntry")
	f.task("t_hydro", "Mechanical edit task", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_up"}}
		r.OwnedPaths = []string{"pkg/a.go"}
	})
	f.complete("t_up", "w-up", "v-up", "upstream report")
	// Autonomous kernel DDP decremented t_hydro prior (-1) on clean gen-1 contract accept.
	wantEq(t, f.state().Tasks["t_hydro"].GraphDifficultyPrior, -1, "upstream clean gen-1 contract accept sets downstream prior -1")

	// A. thinking_effort intra-checkpoint: alpha-xhigh -> alpha-medium, NEVER next-tier!
	setThinkingCatalog(tls)
	wHydro := spawnTaperable(f, "w-hydro", "alpha-xhigh")
	setStandardCatalog(tls)
	f.claim("t_hydro", "w-hydro")
	st := f.state()
	wantEq(t, st.Members["w-hydro"].ModelEnum, synthCodeAlphaMed, "alpha-xhigh should start-taper intra-checkpoint to alpha-med")
	wantEq(t, st.Members["w-hydro"].ModelLabel, "Gemini Alpha (Medium)", "updated label")
	wantEq(t, st.Members["w-hydro"].InitialModel, wHydro.ModelRequested, "InitialModel preserved")
	reqs := tr.snapshotReqs(decisions.HookTaskStartRouter)
	wantTrue(t, len(reqs) >= 2, "expected start router calls")
	lastIn := promptInputText(reqs[len(reqs)-1])
	wantContains(t, lastIn, "dag_depth=", "DAG depth context")
	wantContains(t, lastIn, "critical_path=", "critical path context")
	wantContains(t, lastIn, "Contract-API-v1", "upstream blackboard contract passed")

	// B. model_tier isolated: pro-next -> flash-next, ClaimNextReady even on CostTierComplex!
	wNext := spawnTaperable(f, "w-next", "pro-next")
	f.task("t_next", "Standard feature with complex tag", func(r *CreateTaskRequest) {
		r.CostTier = CostTierComplex
		r.OwnedPaths = []string{"pkg/b.go"}
	})
	claimRes, cErr := h.mgr.ClaimNextReady(ClaimTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.conv(wNext.Name),
	})
	noErr(t, cErr, "ClaimNextReady after start-taper down")
	wantTrue(t, claimRes.Claimed && claimRes.Task.Name == "t_next", "ClaimNextReady should claim t_next even after stepping pro-next -> flash-next")
	st = f.state()
	wantEq(t, st.Members["w-next"].ModelEnum, synthCodeFlashNext, "pro-next should start-taper within next-tier to flash-next")

	// C. Coordinator/verifier exclusion, ExplicitModelPin (AllowSpillover=false), TransportExec,
	//    TransportComlink start-routing (auto + pinned/spillover only, mid-task still excluded), gen>=2 rework.
	prepCoord, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_next", RoleCoordinator)
	noErr(t, err, "coordinator EvaluateTaskStart")
	wantTrue(t, prepCoord == nil, "coordinator must be excluded from EvaluateTaskStart")

	vStart := f.state().Members["v-up"].ModelEnum
	prepV, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_next", "v-up")
	noErr(t, err, "verifier EvaluateTaskStart")
	wantTrue(t, prepV == nil, "verifier must be excluded from EvaluateTaskStart")
	wantEq(t, f.state().Members["v-up"].ModelEnum, vStart, "verifier model untouched")

	wPinned := spawnParked(f, "w-pinned", RoleWorker, "pro-next", func(r *SpawnMemberRequest) {
		r.ExplicitModelPin = true
	})
	f.task("t_pinned", "Pinned model task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/c.go"} })
	prepPin, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_pinned", "w-pinned")
	noErr(t, err, "pinned worker EvaluateTaskStart")
	wantTrue(t, prepPin == nil, "hard-pinned local worker must be excluded from EvaluateTaskStart")
	f.claim("t_pinned", "w-pinned")
	wantEq(t, f.state().Members["w-pinned"].ModelEnum, wPinned.ModelEnum, "ExplicitModelPin without AllowSpillover must not taper at start")

	wExec := spawnTaperable(f, "w-exec", "pro-next")
	lsExec := f.live()
	lsExec.mu.Lock()
	mutateMemberForTest(lsExec, wExec.Name, func(m *MemberRecord) {
		m.Transport = TransportExec
		m.ConversationID = "exec:fake-exec-1"
	})
	lsExec.mu.Unlock()
	prepExec, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_pinned", "w-exec")
	noErr(t, err, "exec EvaluateTaskStart")
	wantTrue(t, prepExec == nil, "TransportExec must be excluded")
	wantEq(t, f.state().Members["w-exec"].ModelEnum, wExec.ModelEnum, "exec model untouched")
	f.complete("t_pinned", "w-pinned", "v-up", "pinned done")

	// Eligible Comlink worker: pinned + allow_spillover=true.
	wCom := spawnTaperable(f, "w-comlink", "pro-next", func(r *SpawnMemberRequest) {
		r.ExplicitModelPin = true
	})
	lsCom := f.live()
	lsCom.mu.Lock()
	mutateMemberForTest(lsCom, wCom.Name, func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ConversationID = "comlink:peer-remote:rem-1"
		m.ExplicitModelPin = true
		m.AllowSpillover = true
	})
	lsCom.mu.Unlock()
	f.convs[wCom.Name] = "comlink:peer-remote:rem-1"
	h.mgr.RecordRemoteTokenUsage(f.id, f.conv(wCom.Name), 10000)
	f.task("t_comlink", "Comlink spillover task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/c_com.go"} })
	prepCom, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_comlink", "w-comlink")
	noErr(t, err, "comlink spillover EvaluateTaskStart")
	wantTrue(t, prepCom != nil && prepCom.ShouldSwitch, "eligible Comlink spillover worker must be start-routed")
	wantEq(t, prepCom.Target.Enum, synthCodeFlashNext, "eligible Comlink spillover worker should target flash-next")
	f.claim("t_comlink", "w-comlink")
	wantEq(t, f.state().Members["w-comlink"].ModelEnum, synthCodeFlashNext, "eligible Comlink spillover worker model updated on claim")
	swCom, actCom, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_comlink", "w-comlink")
	noErr(t, err, "comlink mid-task taper guard")
	wantTrue(t, !swCom && actCom == "", "TransportComlink must remain excluded from mid-task taper")
	h.mgr.RecordRemoteTokenUsage(f.id, f.conv(wCom.Name), 52000)
	f.complete("t_comlink", "w-comlink", "v-up", "comlink done")

	// Eligible Comlink worker: auto (neither explicit pin nor spillover flag set).
	wComAuto := spawnParked(f, "w-comlink-auto", RoleWorker, "pro-next")
	lsCom.mu.Lock()
	mutateMemberForTest(lsCom, wComAuto.Name, func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ConversationID = "comlink:peer-remote:rem-auto"
		m.ExplicitModelPin = false
		m.AllowSpillover = false
	})
	lsCom.mu.Unlock()
	f.convs[wComAuto.Name] = "comlink:peer-remote:rem-auto"
	f.task("t_comlink_auto", "Comlink auto task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/c_com_auto.go"} })
	prepComAuto, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_comlink_auto", "w-comlink-auto")
	noErr(t, err, "comlink auto EvaluateTaskStart")
	wantTrue(t, prepComAuto != nil && prepComAuto.ShouldSwitch, "eligible Comlink auto worker must be start-routed")
	wantEq(t, prepComAuto.Target.Enum, synthCodeFlashNext, "eligible Comlink auto worker should target flash-next")
	f.claim("t_comlink_auto", "w-comlink-auto")
	wantEq(t, f.state().Members["w-comlink-auto"].ModelEnum, synthCodeFlashNext, "eligible Comlink auto worker model updated on claim")

	// Hard-pinned Comlink worker (ExplicitModelPin=true, AllowSpillover=false) stays excluded.
	wComPin := spawnParked(f, "w-comlink-pinned", RoleWorker, "pro-next", func(r *SpawnMemberRequest) {
		r.ExplicitModelPin = true
	})
	lsCom.mu.Lock()
	mutateMemberForTest(lsCom, wComPin.Name, func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ConversationID = "comlink:peer-remote:rem-pin"
		m.ExplicitModelPin = true
		m.AllowSpillover = false
	})
	lsCom.mu.Unlock()
	f.convs[wComPin.Name] = "comlink:peer-remote:rem-pin"
	f.task("t_comlink_pinned", "Comlink pinned task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/c_com_pin.go"} })
	prepComPin, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_comlink_pinned", "w-comlink-pinned")
	noErr(t, err, "comlink pinned EvaluateTaskStart")
	wantTrue(t, prepComPin == nil, "hard-pinned Comlink worker must be excluded from EvaluateTaskStart")
	f.claim("t_comlink_pinned", "w-comlink-pinned")
	wantEq(t, f.state().Members["w-comlink-pinned"].ModelEnum, wComPin.ModelEnum, "hard-pinned Comlink worker model untouched")
	f.complete("t_comlink_pinned", "w-comlink-pinned", "v-up", "comlink pinned done")

	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush start-router taper trials")
	noErr(t, runner.Flush(h.ctx), "flush start-router shadow outcomes")
	startTrials, stErr := runner.Store().ListTaperTrials(h.ctx, decisions.TaperExperimentFilter{SwarmID: f.id})
	noErr(t, stErr, "ListTaperTrials start-router")
	var comTrial *decisions.TaperTrial
	for i := range startTrials {
		switch startTrials[i].TaskName {
		case "t_comlink":
			comTrial = &startTrials[i]
		case "t_pinned", "t_comlink_pinned":
			t.Fatalf("hard-pinned task %q must not record a taper trial", startTrials[i].TaskName)
		}
	}
	wantTrue(t, comTrial != nil, "eligible Comlink task must record a taper trial")
	if comTrial != nil {
		wantEq(t, comTrial.TotalTokens, int64(42000), "Comlink trial TotalTokens must record delta from baseline")
		wantEq(t, comTrial.InputTokens, int64(42000), "Comlink trial InputTokens carries aggregate remote total")
		wantEq(t, comTrial.OutputTokens, int64(0), "Comlink trial OutputTokens remains 0 when remote only reports total")
		wantContains(t, comTrial.Notes, "remote_total_tokens_only", "Comlink trial must note aggregate-only remote tokens")
	}

	// gen>=2 rework: create task, claim, report, reject w/ AutoReclaim -> new task generation 2 must NEVER step down!
	wRework := spawnTaperable(f, "w-rework", "pro-next")
	f.task("t_rework", "Needs gen2 protection", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/d.go"} })
	f.claim("t_rework", "w-rework")
	// Reset wRework back to pro-next after gen1 claim and reject w/ AutoReclaim.
	lsRework := f.live()
	lsRework.mu.Lock()
	mutateMemberForTest(lsRework, wRework.Name, func(rm *MemberRecord) {
		rm.ModelRequested = "pro-next"
		rm.ModelEnum = synthCodeProNext
		rm.ModelLabel = "Gemini Pro Next"
		rm.CostTier = CostTierCritical
		rm.LastModelSwitchAt = time.Time{}
	})
	lsRework.mu.Unlock()
	f.report("w-rework", "t_rework", "gen1 attempt")
	f.review("v-up", "t_rework", true, "needs revision")
	f.resolve("t_rework", "reject", "try harder", func(r *ResolveTaskRequest) {
		r.AutoReclaim = true
	})
	wantEq(t, f.state().Tasks["t_rework"].Generation, uint64(2), "gen2 created")
	wantEq(t, f.state().Members["w-rework"].ModelEnum, synthCodeProNext, "gen>=2 rework NEVER tapers down at start")

	// Shadow mode & A/B control arm do NOT actuate.
	fSh := h.initSwarm("conv-coord-shadow", "Shadow & AB", "Verify non-actuating arms", func(r *InitSwarmRequest) {
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeAB
			p.TreatmentPct = 50
			p.StartRoutingEnabled = true
		})
	})
	ctrlName := findTaskForArm("t_ab_", fSh.id, TaperArmControl, 50)
	treatName := findTaskForArm("t_ab_", fSh.id, TaperArmTreatment, 50)
	wCtrl := spawnTaperable(fSh, "w-ctrl", "pro-next")
	wTreat := spawnTaperable(fSh, "w-treat", "pro-next")
	spawnParked(fSh, "v-ab", RoleVerifier, "opus-high")
	fSh.task(ctrlName, "Control arm task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"ab/c.go"} })
	fSh.task(treatName, "Treatment arm task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"ab/t.go"} })
	fSh.claim(ctrlName, "w-ctrl")
	fSh.claim(treatName, "w-treat")
	wantEq(t, fSh.state().Members["w-ctrl"].ModelEnum, wCtrl.ModelEnum, "AB control arm MUST NOT switch model at start")
	wantEq(t, fSh.state().Members["w-treat"].ModelEnum, synthCodeFlashNext, "AB treatment arm MUST switch pro-next -> flash-next")
	_ = wTreat
	_ = tls
}

func assertTaperGuide(t *testing.T, prompt string, member *MemberRecord, task *TaskRecord) {
	t.Helper()
	want := guideForTask(member, task)
	if !want.Allowed || want.Model == task.ModelGuide.Model {
		t.Fatalf("test requires a distinct target guide, got %q -> %q", task.ModelGuide.Model, want.Model)
	}
	wantEq(t, strings.Count(prompt, "Model guide ("), 1, "one guide per continuation")
	wantContains(t, prompt, want.Prompt(), "continuation must use target model and active assignment")
}

func TestModelTaper_MidTaskTaper_SafeStepGate_InterruptContinue_AndTOCTOU(t *testing.T) {
	tr := &taperTestTransport{}
	tr.handler = func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		if hook == decisions.HookTaskStartRouter {
			return makeStartRouterResp("reasoning_high", 0.90, 2, 2.0)
		}
		return makeModelTaperResp("taper_model", 0.91, false, 1)
	}
	h, tls, _ := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-mid", "MidTask Taper", "SafeStepGate + interrupt + continue + TOCTOU", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = false
			p.MinStepsBeforeTaper = 5
			p.MinModelCallsBeforeTaper = 2
			p.CheckIntervalSteps = 20
			p.CheckIntervalCalls = 1
			p.MaxSwitchesPerGen = 1
			p.SafeStepGate = true
		})
	})
	w1 := spawnTaperable(f, "w1", "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t_mid", "Long task ready to taper", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/m.go"} })
	claimAndWake(f, "t_mid", "w1")

	w1Conv := f.conv("w1")
	seedWatchdogTaperBaseline(t, h, tls, f.id, "w1", w1Conv, 6)

	// 1. ReportingWork == true -> NEVER interrupts!
	tls.setSessionState(w1Conv, lsclient.SessionState{
		Status:        "CASCADE_RUN_STATUS_RUNNING",
		StepCount:     10,
		ReportingWork: true,
		Usage:         &lsclient.TokenUsage{ModelCalls: 4, InputTokens: 2000, OutputTokens: 500},
	})
	sw, act, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_mid", "w1")
	noErr(t, err, "ReportingWork SafeStepGate")
	wantTrue(t, !sw && act == "", "ReportingWork must return immediately without interrupting")
	wantEq(t, len(tls.cancelledList()), 0, "no cancel when ReportingWork")

	// 2. ActiveMutatingTool stays true past grace -> SafeStepGate holds and refuses to interrupt!
	tls.setSessionState(w1Conv, lsclient.SessionState{
		Status:             "CASCADE_RUN_STATUS_RUNNING",
		StepCount:          10,
		ActiveMutatingTool: true,
		Usage:              &lsclient.TokenUsage{ModelCalls: 4, InputTokens: 2000, OutputTokens: 500},
	})
	sw, _, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_mid", "w1")
	noErr(t, err, "ActiveMutatingTool stuck")
	wantTrue(t, !sw, "SafeStepGate must not interrupt ActiveMutatingTool")
	wantEq(t, len(tls.cancelledList()), 0, "no cancel while ActiveMutatingTool active")

	// 3. SafeStepGate clears within grace, blocks in WaitForConversationFullyIdle, verifies taperInFlight stall suppression!
	waitEntered := make(chan string, 2)
	waitRelease := make(chan struct{})
	tls.tmu.Lock()
	tls.waitEnteredCh = waitEntered
	tls.waitHookCh = waitRelease
	tls.tmu.Unlock()

	tls.setSessionState(w1Conv, lsclient.SessionState{
		Status:           "CASCADE_RUN_STATUS_RUNNING",
		StepCount:        11,
		WaitingStepCount: 1,
		Usage:            &lsclient.TokenUsage{ModelCalls: 5, InputTokens: 3000, OutputTokens: 700},
	})
	go func() {
		time.Sleep(35 * time.Millisecond)
		tls.setSessionState(w1Conv, lsclient.SessionState{
			Status:    "CASCADE_RUN_STATUS_RUNNING",
			StepCount: 11,
			EditSteps: 3,
			Usage:     &lsclient.TokenUsage{ModelCalls: 5, InputTokens: 3000, OutputTokens: 700},
		})
	}()

	doneCh := make(chan struct {
		sw  bool
		act string
		err error
	}, 1)
	go func() {
		sw, act, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_mid", "w1")
		doneCh <- struct {
			sw  bool
			act string
			err error
		}{sw, act, err}
	}()

	select {
	case cid := <-waitEntered:
		wantEq(t, cid, w1Conv, "entered WaitForConversationFullyIdle for w1")
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for Cancel+WaitForConversationFullyIdle")
	}

	// Verify CancelCascadeInvocation(..., false) transitioned status to IDLE WITHOUT killed flag!
	flags := tls.cancelFlagsSnapshot()
	wantTrue(t, len(flags) >= 1 && !flags[len(flags)-1], "CancelCascadeInvocation must pass killBackgroundTasks=false")
	tls.locked(func() {
		wantTrue(t, !tls.killed[w1Conv], "soft cancel must NEVER mark member killed")
	})

	// While WaitForConversationFullyIdle is blocked and status is IDLE, verify taperInFlight suppresses 35s IDLE stall recovery!
	wantTrue(t, h.mgr.dynamicModel.isTaperInFlight(f.id, "t_mid", 1, "w1"), "taperInFlight must be active")
	lsMid := f.live()
	lsMid.mu.Lock()
	mutateMemberForTest(lsMid, "w1", func(m *MemberRecord) {
		m.LastActiveAt = time.Now().UTC().Add(-2 * time.Minute)
	})
	mutateTaskForTest(lsMid, "t_mid", func(tk *TaskRecord) {
		tk.UpdatedAt = time.Now().UTC().Add(-2 * time.Minute)
	})
	lsMid.mu.Unlock()
	h.mgr.watchdog.SetActiveStallTimeout(50 * time.Millisecond)
	h.mgr.watchdog.tick()
	// Give async recovery a moment if it had erroneously fired.
	time.Sleep(40 * time.Millisecond)
	wantEq(t, f.state().Members["w1"].EscalationRung, 0, "watchdog IDLE stall recovery MUST stay suppressed while taperInFlight")
	h.mgr.watchdog.SetActiveStallTimeout(2 * time.Minute)

	// Clear WaitingSteps & release WaitForConversationFullyIdle -> commit MemberRecord, board entry, continuation prompt!
	tls.setSessionState(w1Conv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_IDLE",
		StepCount: 11,
		Usage:     &lsclient.TokenUsage{ModelCalls: 5, InputTokens: 3000, OutputTokens: 700},
	})
	close(waitRelease)
	res := <-doneCh
	noErr(t, res.err, "MaybeEvaluateMidTaskTaper result")
	wantTrue(t, res.sw && res.act == "taper_model", "expected taper_model switch, got sw=%v act=%q", res.sw, res.act)
	wantTrue(t, !h.mgr.dynamicModel.isTaperInFlight(f.id, "t_mid", 1, "w1"), "taperInFlight cleared after completion")

	st := f.state()
	wantEq(t, st.Members["w1"].ModelEnum, synthCodeFlashNext, "model switched to flash-next")
	wantEq(t, st.Members["w1"].TaperSwitches, 1, "TaperSwitches incremented to 1")
	wantEq(t, st.Members["w1"].InitialModel, w1.ModelRequested, "InitialModel preserved")

	expectSysEntry(t, f, "model_tapered", func(e BoardEntry) bool {
		return e.TaskName == "t_mid" && e.Meta["action"] == "taper_model" && e.Meta["to_enum"] == synthCodeFlashNext
	}, "expected model_tapered system entry on board")

	sent := tls.sentFor(w1Conv)
	wantTrue(t, len(sent) > 0, "expected continuation prompt")
	lastSent := sent[len(sent)-1]
	wantEq(t, lastSent.PlanModel, synthCodeFlashNext, "continuation prompt PlanModel must match new model")
	wantContains(t, lastSent.ClientMessageID, "nectere-taper-", "idempotent continuation ClientMessageID")
	wantContains(t, lastSent.Prompt, "Dynamic Model Transition", "continuation prompt banner")
	assertTaperGuide(t, lastSent.Prompt, st.Members["w1"], st.Tasks["t_mid"])

	// 4. MaxSwitchesPerGen=1 blocks second mid-task switch in gen 1.
	pastCooldown(f.live(), "w1")
	tls.tmu.Lock()
	tls.waitEnteredCh = nil
	tls.waitHookCh = nil
	tls.tmu.Unlock()
	tls.setSessionState(w1Conv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 15,
		Usage:     &lsclient.TokenUsage{ModelCalls: 8},
	})
	sw2, _, err2 := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_mid", "w1")
	noErr(t, err2, "2nd switch attempt")
	wantTrue(t, !sw2, "MaxSwitchesPerGen=1 must block second switch in same gen")

	// 5. TOCTOU Report-Race Guard: concurrent ReportWork during WaitForConversationFullyIdle prevents stale commit & prompt!
	fToc := h.initSwarm("conv-coord-toctou", "TOCTOU Guard", "Prevent post-report continuation race", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = false
			p.MinStepsBeforeTaper = 3
			p.MinModelCallsBeforeTaper = 1
			p.CheckIntervalSteps = 20
			p.MaxSwitchesPerGen = 2
			p.SafeStepGate = true
		})
	})
	wToc := spawnTaperable(fToc, "w-toc", "pro-next")
	spawnParked(fToc, "v-toc", RoleVerifier, "opus-high")
	fToc.task("t_toc", "Fast finishing task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/toc.go"} })
	claimAndWake(fToc, "t_toc", "w-toc")
	tocConv := fToc.conv(wToc.Name)
	seedWatchdogTaperBaseline(t, h, tls, fToc.id, "w-toc", tocConv, 4)

	waitTocEntered := make(chan string, 1)
	waitTocRelease := make(chan struct{})
	tls.tmu.Lock()
	tls.waitEnteredCh = waitTocEntered
	tls.waitHookCh = waitTocRelease
	tls.tmu.Unlock()
	tls.setSessionState(tocConv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 8,
		Usage:     &lsclient.TokenUsage{ModelCalls: 3},
	})
	tocDone := make(chan bool, 1)
	go func() {
		sw, _, _ := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, fToc.id, "t_toc", "w-toc")
		tocDone <- sw
	}()
	select {
	case <-waitTocEntered:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out entering WaitForConversationFullyIdle for TOCTOU test")
	}

	sentBeforeRace := len(tls.sentFor(tocConv))
	fToc.report("w-toc", "t_toc", "finished concurrently before taper commit")
	close(waitTocRelease)
	tocSwitched := <-tocDone
	wantTrue(t, !tocSwitched, "TOCTOU guard MUST abort taper commit if task reported during wait-idle")
	wantEq(t, fToc.state().Members["w-toc"].ModelEnum, wToc.ModelEnum, "TOCTOU aborted model untouched")
	wantEq(t, fToc.state().Members["w-toc"].TaperSwitches, 0, "TOCTOU TaperSwitches remains 0")
	wantEq(t, len(tls.sentFor(tocConv)), sentBeforeRace, "TOCTOU must NOT send continuation prompt after ReportWork")
}

func TestModelTaper_SacredInvariantsAndMidTaskEscalate(t *testing.T) {
	var nextActionMu sync.Mutex
	curAction := "taper_model"
	curConf := 0.93

	tr := &taperTestTransport{}
	tr.handler = func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		if hook == decisions.HookTaskStartRouter {
			return makeStartRouterResp("reasoning_high", 0.90, 2, 2.0)
		}
		nextActionMu.Lock()
		a, c := curAction, curConf
		nextActionMu.Unlock()
		return makeModelTaperResp(a, c, a == "escalate", 3)
	}
	setAction := func(a string, c float64) {
		nextActionMu.Lock()
		curAction, curConf = a, c
		nextActionMu.Unlock()
	}

	h, tls, _ := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-sacred", "Sacred Invariants", "Mesh Bug 3, cross-category, escalate + AnnealBlockedGen", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = false
			p.MinStepsBeforeTaper = 3
			p.MinModelCallsBeforeTaper = 1
			p.CheckIntervalSteps = 20
			p.CheckIntervalCalls = 1
			p.MaxSwitchesPerGen = 3
			p.SafeStepGate = true
		})
	})
	spawnParked(f, "v1", RoleVerifier, "opus-high")

	// A. Cross-category rejection: alpha (thinking_effort) worker rejects taper_model!
	setThinkingCatalog(tls)
	wHydro := spawnTaperable(f, "w-hydro", "alpha-xhigh")
	setStandardCatalog(tls)
	f.task("t_cross", "Cross category check", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/x.go"} })
	claimAndWake(f, "t_cross", "w-hydro")
	seedWatchdogTaperBaseline(t, h, tls, f.id, "w-hydro", f.conv("w-hydro"), 5)
	tls.setSessionState(f.conv("w-hydro"), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		Usage:     &lsclient.TokenUsage{ModelCalls: 3},
	})
	setAction("taper_model", 0.96)
	sw, act, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_cross", "w-hydro")
	noErr(t, err, "cross-category taper_model on thinking_effort")
	wantTrue(t, !sw && act == "keep", "thinking_effort worker must reject taper_model")
	wantEq(t, f.state().Members["w-hydro"].ModelEnum, wHydro.ModelEnum, "model untouched on wrong category action")

	// Valid thinking_effort action works intra-checkpoint.
	tls.setSessionState(f.conv("w-hydro"), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 7,
		Usage:     &lsclient.TokenUsage{ModelCalls: 4},
	})
	setAction("taper_thinking", 0.92)
	sw, act, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_cross", "w-hydro")
	noErr(t, err, "taper_thinking on alpha-xhigh")
	wantTrue(t, sw && act == "taper_thinking", "expected intra-checkpoint thinking step-down")
	wantEq(t, f.state().Members["w-hydro"].ModelEnum, synthCodeAlphaHigh, "alpha-xhigh -> alpha-high")

	// B. Mid-task ESCALATE re-heats + locks AnnealBlockedGen (blocks later step-down).
	wEsc := spawnTaperable(f, "w-esc", "flash-next")
	f.task("t_esc", "Hard concurrency bug", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/esc.go"} })
	claimAndWake(f, "t_esc", "w-esc")
	seedWatchdogTaperBaseline(t, h, tls, f.id, "w-esc", f.conv("w-esc"), 5)
	tls.setSessionState(f.conv("w-esc"), lsclient.SessionState{
		Status:       "CASCADE_RUN_STATUS_RUNNING",
		StepCount:    7,
		RecentErrors: 2,
		LastError:    "race detected",
		Usage:        &lsclient.TokenUsage{ModelCalls: 3},
	})
	setAction("escalate", 0.94)
	sw, act, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_esc", "w-esc")
	noErr(t, err, "mid-task escalate")
	wantTrue(t, sw && act == "escalate", "expected escalate")
	st := f.state()
	wantEq(t, st.Members["w-esc"].ModelEnum, synthCodeProNext, "flash-next escalated to pro-next")
	wantEq(t, st.Members["w-esc"].EscalationRung, 1, "EscalationRung incremented")
	wantEq(t, st.Members["w-esc"].AnnealBlockedGen, uint64(1), "AnnealBlockedGen locked at gen 1")
	expectSysEntry(t, f, "model_escalated_mid_task", func(e BoardEntry) bool {
		return e.TaskName == "t_esc" && e.Meta["to_enum"] == synthCodeProNext && e.Meta["anneal_blocked_gen"] == "1"
	}, "expected model_escalated_mid_task entry")

	// Now try to taper w-esc back down on same gen -> AnnealBlockedGen MUST prevent it!
	pastCooldown(f.live(), "w-esc")
	setAction("taper_model", 0.99)
	tls.setSessionState(f.conv("w-esc"), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 11,
		Usage:     &lsclient.TokenUsage{ModelCalls: 5},
	})
	sw, act, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_esc", "w-esc")
	noErr(t, err, "blocked taper after escalate")
	wantTrue(t, !sw && act == "keep", "AnnealBlockedGen MUST forbid tapering down after escalate")
	wantEq(t, f.state().Members["w-esc"].ModelEnum, synthCodeProNext, "stays pro-next")

	// C. Confidence below MinConf -> stays keep.
	wConf := spawnTaperable(f, "w-conf", "pro-next")
	f.task("t_conf", "Confidence gate task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/conf.go"} })
	claimAndWake(f, "t_conf", "w-conf")
	seedWatchdogTaperBaseline(t, h, tls, f.id, "w-conf", f.conv("w-conf"), 4)
	setAction("taper_model", 0.55)
	tls.setSessionState(f.conv("w-conf"), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		Usage:     &lsclient.TokenUsage{ModelCalls: 3},
	})
	sw, act, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_conf", "w-conf")
	noErr(t, err, "low conf taper")
	wantTrue(t, !sw && act == "keep", "low confidence must stay keep")
	wantEq(t, f.state().Members["w-conf"].ModelEnum, synthCodeProNext, "low conf model untouched")

	// D. Mesh Bug #3: gen >= 2 rework NEVER tapers down even with conf=0.99!
	f.report("w-conf", "t_conf", "attempt 1")
	f.review("v1", "t_conf", true, "missing edge cases")
	f.resolve("t_conf", "reject", "fix gen1", func(r *ResolveTaskRequest) { r.AutoReclaim = true })
	wantEq(t, f.state().Tasks["t_conf"].Generation, uint64(2), "now gen 2")
	pastCooldown(f.live(), "w-conf")
	setAction("taper_model", 0.99)
	tls.setSessionState(f.conv("w-conf"), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 10,
		Usage:     &lsclient.TokenUsage{ModelCalls: 5},
	})
	sw, act, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_conf", "w-conf")
	noErr(t, err, "Mesh Bug #3 gen>=2 taper check")
	wantTrue(t, !sw && act == "keep", "gen>=2 rework MUST NEVER taper down")
	wantEq(t, f.state().Members["w-conf"].ModelEnum, synthCodeProNext, "gen>=2 keeps pro-next")
	_ = wEsc
	_ = wConf
}

func TestModelTaper_AutonomousKernelDDP_AndGraphSplitHint(t *testing.T) {
	tr := &taperTestTransport{}
	tr.handler = func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		if hook == decisions.HookTaskStartRouter {
			return makeStartRouterResp("reasoning_high", 0.90, 2, 2.0)
		}
		return makeModelTaperResp("keep", 0.90, true, 3)
	}
	h, tls, _ := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-ddp", "Autonomous DDP", "DDP +[-2,+2] bounds + silent logs + graph_split_hint", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = false
			p.GraphPropagationEnabled = true
			p.MinStepsBeforeTaper = 3
			p.MinModelCallsBeforeTaper = 1
			p.CheckIntervalSteps = 20
			p.CheckIntervalCalls = 1
		})
	})
	wRoot := spawnParked(f, "w-root", RoleWorker, "pro-next")
	wMid := spawnParked(f, "w-mid", RoleWorker, "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")

	f.task("t_root", "Root contract producer", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"ddp/root.go"} })
	f.task("t_mid", "Downstream complex task", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_root"}}
		r.OwnedPaths = []string{"ddp/a.go", "ddp/b.go", "ddp/c.go", "ddp/d.go"}
	})
	f.task("t_leaf", "Grandchild downstream task", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_mid"}}
		r.OwnedPaths = []string{"ddp/leaf.go"}
	})

	coordSentBefore := len(tls.sentFor("conv-coord-ddp"))

	// 1. Clean gen-1 accept WITH contract -> autonomous DDP decrements t_mid.GraphDifficultyPrior to -1!
	f.claim("t_root", "w-root")
	_, bErr := h.mgr.PutBlackboardEntry(h.ctx, PutBlackboardRequest{
		SwarmID:      f.id,
		CallerConvID: f.conv(wRoot.Name),
		Kind:         BlackboardKindContract,
		Domain:       "ddp",
		Title:        "Root-Contract",
		Body:         "Verified contract",
	})
	noErr(t, bErr, "PutBlackboardEntry contract")
	f.report("w-root", "t_root", "clean root output")
	f.review("v1", "t_root", false, "clean gen-1 accept")
	wantEq(t, f.state().Tasks["t_mid"].GraphDifficultyPrior, -1, "clean gen-1 accept with contract sets direct downstream prior=-1")
	expectSysEntry(t, f, "ddp_prior_updated", func(e BoardEntry) bool {
		return e.TaskName == "t_mid" && e.Meta["silent"] == "true" && e.Meta["new_prior"] == "-1"
	}, "expected silent ddp_prior_updated board log for -1")

	// 2. Claim t_mid -> sustained still_hard churn with 4 OwnedPaths & RecentErrors>=2 -> emits silent graph_split_hint!
	claimAndWake(f, "t_mid", "w-mid")
	seedWatchdogTaperBaseline(t, h, tls, f.id, "w-mid", f.conv(wMid.Name), 4)
	tls.setSessionState(f.conv(wMid.Name), lsclient.SessionState{
		Status:       "CASCADE_RUN_STATUS_RUNNING",
		StepCount:    6,
		RecentErrors: 3,
		LastError:    "compile mismatch across 4 files",
		Usage:        &lsclient.TokenUsage{ModelCalls: 3},
	})
	_, _, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_mid", "w-mid")
	noErr(t, err, "still_hard pass 1")
	tls.setSessionState(f.conv(wMid.Name), lsclient.SessionState{
		Status:       "CASCADE_RUN_STATUS_RUNNING",
		StepCount:    8,
		RecentErrors: 3,
		LastError:    "still failing tests",
		Usage:        &lsclient.TokenUsage{ModelCalls: 4},
	})
	_, _, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_mid", "w-mid")
	noErr(t, err, "still_hard pass 2")
	expectSysEntry(t, f, "graph_split_hint", func(e BoardEntry) bool {
		return e.TaskName == "t_mid" && e.Meta["silent"] == "true" && e.Meta["owned_paths"] == "4" && e.Meta["recent_errors"] == "3"
	}, "expected silent graph_split_hint board entry")

	// 3. Escalation + blocking dissent on t_mid pushes t_leaf.GraphDifficultyPrior +1, clamped at +2!
	lsLive := f.live()
	lsLive.mu.Lock()
	h.mgr.dynamicModel.onTaskEscalatedLocked(lsLive, lsLive.aggregate.Task("t_mid"), lsLive.aggregate.Member("w-mid"), "esc 1")
	lsLive.mu.Unlock()
	wantEq(t, f.state().Tasks["t_leaf"].GraphDifficultyPrior, 1, "escalation increments downstream prior +1")

	f.report("w-mid", "t_mid", "attempt gen1")
	f.review("v1", "t_mid", true, "blocking dissent on gen1")
	wantEq(t, f.state().Tasks["t_leaf"].GraphDifficultyPrior, 2, "blocking dissent increments downstream prior to +2")

	// Trigger another rework dissent on gen2 -> MUST clamp at +2 (never +3)!
	if f.state().Tasks["t_mid"].Status == TaskStatusUnclaimed {
		f.claim("t_mid", "w-mid")
	}
	f.report("w-mid", "t_mid", "attempt gen2")
	f.review("v1", "t_mid", true, "blocking dissent on gen2")
	wantEq(t, f.state().Tasks["t_leaf"].GraphDifficultyPrior, 2, "DDP prior must clamp at +2")

	// Verify ZERO coordinator wakes were triggered by ddp_prior_updated or graph_split_hint!
	// (Note: AutoSettle rework only wakes worker / coordinator on review, not on silent ddp/split entries.)
	for _, p := range tls.sentFor("conv-coord-ddp")[coordSentBefore:] {
		wantTrue(t, !strings.Contains(p.Prompt, "ddp_prior_updated") && !strings.Contains(p.Prompt, "graph_split_hint"),
			"coordinator must NEVER be woken for silent ddp/split entries: %s", p.Prompt)
	}
}

func TestModelTaper_OutcomeCorrelationAndCategoryIsolatedTrials(t *testing.T) {
	var tr decisions.Transport = &taperTestTransport{
		handler: func(hook string, req decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			txt := promptInputText(req)
			if hook == decisions.HookTaskStartRouter {
				if strings.Contains(txt, "t_model_rework") {
					return makeStartRouterResp("fast_standard", 0.92, 1, 1.0)
				}
				return makeStartRouterResp("reasoning_high", 0.90, 2, 2.0)
			}
			// Model taper hook
			if strings.Contains(txt, "thinking_effort") {
				return makeModelTaperResp("taper_thinking", 0.94, false, 1)
			}
			return makeModelTaperResp("escalate", 0.92, true, 3)
		},
	}
	h, tls, runner := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-ledger", "Ledger & Outcomes", "Correlate jev_outcomes & category-isolated jev_taper_trials", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = true
			p.MinStepsBeforeTaper = 3
			p.MinModelCallsBeforeTaper = 1
			p.CheckIntervalSteps = 20
			p.CheckIntervalCalls = 1
			p.MaxSwitchesPerGen = 2
			p.SafeStepGate = true
		})
	})

	setThinkingCatalog(tls)
	wHydro := spawnTaperable(f, "w-hydro", "alpha-xhigh")
	setStandardCatalog(tls)
	wNext := spawnTaperable(f, "w-next", "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")

	// Cohort 1: thinking_effort (alpha) task -> gen-1 accept with mid-task taper_thinking.
	f.task("t_think_ok", "Alpha clean task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"coh/think.go"} })
	claimAndWake(f, "t_think_ok", wHydro.Name)
	seedWatchdogTaperBaseline(t, h, tls, f.id, wHydro.Name, f.conv(wHydro.Name), 4)
	pastCooldown(f.live(), wHydro.Name)
	tls.setSessionState(f.conv(wHydro.Name), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		EditSteps: 2,
		Usage: &lsclient.TokenUsage{
			ModelCalls:      4,
			InputTokens:     4000,
			OutputTokens:    1200,
			CacheReadTokens: 800,
			ThinkingTokens:  1500,
		},
	})
	sw1, act1, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_think_ok", wHydro.Name)
	noErr(t, err, "t_think_ok taper_thinking")
	wantTrue(t, sw1 && act1 == "taper_thinking", "t_think_ok switched intra-checkpoint")
	f.report(wHydro.Name, "t_think_ok", "alpha report")
	f.review("v1", "t_think_ok", false, "clean gen-1 accept")

	// Cohort 2: model_tier (next-tier) task -> starts fast_standard (pro-next->flash-next), mid-task escalates flash-next->pro-next,
	// witness dissents (AutoReclaim rework -> does NOT finalize trial early!), gen-2 accepts!
	f.task("t_model_rework", "Next-tier rework task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"coh/next.go"} })
	claimAndWake(f, "t_model_rework", wNext.Name)
	seedWatchdogTaperBaseline(t, h, tls, f.id, wNext.Name, f.conv(wNext.Name), 4)
	wantEq(t, f.state().Members["w-next"].ModelEnum, synthCodeFlashNext, "t_model_rework start-routed pro-next -> flash-next")
	pastCooldown(f.live(), wNext.Name)
	tls.setSessionState(f.conv(wNext.Name), lsclient.SessionState{
		Status:       "CASCADE_RUN_STATUS_RUNNING",
		StepCount:    7,
		RecentErrors: 2,
		Usage: &lsclient.TokenUsage{
			ModelCalls:   5,
			InputTokens:  6000,
			OutputTokens: 1600,
		},
	})
	sw2, act2, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_model_rework", wNext.Name)
	noErr(t, err, "t_model_rework mid-task escalate")
	wantTrue(t, sw2 && act2 == "escalate", "t_model_rework escalated back to pro-next")
	f.report(wNext.Name, "t_model_rework", "gen1 incomplete attempt")
	f.review("v1", "t_model_rework", true, "missing edge test on gen1")

	// AutoReclaim moved t_model_rework to gen 2 WITHOUT finalizing trial yet.
	wantEq(t, f.state().Tasks["t_model_rework"].Generation, uint64(2), "AutoReclaim bumped generation to 2")
	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush after gen1")
	noErr(t, runner.Flush(h.ctx), "runner flush after gen1")
	trialsMid, tErr := runner.Store().ListTaperTrials(h.ctx, decisions.TaperExperimentFilter{Category: decisions.CategoryModelTier})
	noErr(t, tErr, "ListTaperTrials mid-rework")
	wantEq(t, len(trialsMid), 0, "intermediate AutoReclaim reject must NOT prematurely finalize TaperTrial")

	// Complete gen-2 cleanly.
	f.report(wNext.Name, "t_model_rework", "gen2 complete output")
	f.review("v1", "t_model_rework", false, "approved on gen2")

	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush final trials")
	noErr(t, runner.Flush(h.ctx), "flush runner outcomes")

	// Assert strictly category-isolated jev_taper_trials rows.
	thinkTrials, err := runner.Store().ListTaperTrials(h.ctx, decisions.TaperExperimentFilter{Category: decisions.CategoryThinkingEffort})
	noErr(t, err, "ListTaperTrials thinking_effort")
	wantEq(t, len(thinkTrials), 1, "1 thinking_effort trial")
	wantEq(t, thinkTrials[0].CheckpointGroup, "alpha", "alpha checkpoint group")
	wantTrue(t, thinkTrials[0].Accepted && thinkTrials[0].Gen1Accepted, "thinking_effort gen1 accepted")
	wantEq(t, thinkTrials[0].SwitchCount, 2, "thinking_effort switch count (start + mid-task)")
	wantEq(t, len(thinkTrials[0].Switches), 2, "thinking_effort switch events")
	wantEq(t, thinkTrials[0].Switches[0].Action, taperActionStart, "first switch is taper_start")
	wantEq(t, thinkTrials[0].Switches[1].Action, "taper_thinking", "second switch is taper_thinking")
	wantTrue(t, thinkTrials[0].TotalTokens > 0 && thinkTrials[0].CostEstimateUSD > 0, "token and cost accounting populated")

	tierTrials, err := runner.Store().ListTaperTrials(h.ctx, decisions.TaperExperimentFilter{Category: decisions.CategoryModelTier})
	noErr(t, err, "ListTaperTrials model_tier")
	wantEq(t, len(tierTrials), 1, "1 model_tier trial")
	wantEq(t, tierTrials[0].CheckpointGroup, "next-tier", "next-tier checkpoint group")
	wantTrue(t, tierTrials[0].Accepted && !tierTrials[0].Gen1Accepted, "model_tier accepted on gen2 (Gen1Accepted=false)")
	wantEq(t, tierTrials[0].Generation, 2, "final generation 2")
	wantEq(t, tierTrials[0].ReworkCount, 1, "1 rework")
	wantTrue(t, tierTrials[0].DissentCount >= 1 && tierTrials[0].EscalationCount >= 1, "dissent & escalation recorded")

	// Verify jev_outcomes correlation for both hooks.
	startJoined, jErr := runner.Store().ListJoinedEvaluations(h.ctx, decisions.ScorecardFilter{Hook: decisions.HookTaskStartRouter})
	noErr(t, jErr, "ListJoinedEvaluations task_start_router")
	wantTrue(t, len(startJoined) >= 2, "expected >=2 joined start_router evaluations")
	var foundThinkStart, foundReworkStart bool
	for _, je := range startJoined {
		if je.Outcome == nil {
			continue
		}
		if je.Observation.TaskName == "t_think_ok" {
			foundThinkStart = true
			wantTrue(t, je.Outcome.OutcomeSuccess != nil && *je.Outcome.OutcomeSuccess, "t_think_ok start_router outcome success")
		}
		if je.Observation.TaskName == "t_model_rework" {
			foundReworkStart = true
			wantTrue(t, je.Outcome.OutcomeSuccess != nil && !*je.Outcome.OutcomeSuccess, "t_model_rework start_router marked failed due to rework/escalation")
			wantEq(t, je.Outcome.ActualLabel, "frontier_heavy", "t_model_rework actual profile frontier_heavy")
		}
	}
	wantTrue(t, foundThinkStart && foundReworkStart, "correlated outcomes found for both start_router decisions")

	taperJoined, jErr2 := runner.Store().ListJoinedEvaluations(h.ctx, decisions.ScorecardFilter{Hook: decisions.HookModelTaper})
	noErr(t, jErr2, "ListJoinedEvaluations model_taper")
	wantTrue(t, len(taperJoined) >= 2, "expected >=2 joined model_taper evaluations")
	var foundThinkTaper bool
	for _, je := range taperJoined {
		if je.Outcome != nil && je.Observation.TaskName == "t_think_ok" {
			foundThinkTaper = true
			wantTrue(t, je.Outcome.OutcomeSuccess != nil && *je.Outcome.OutcomeSuccess, "t_think_ok model_taper outcome success")
		}
	}
	wantTrue(t, foundThinkTaper, "correlated outcome found for t_think_ok model_taper")

	// Verify Manager.TaperExperimentReport keeps cohorts strictly isolated by (ExperimentID, Category, CheckpointGroup).
	rep, err := h.mgr.TaperExperimentReport(h.ctx, decisions.TaperExperimentFilter{})
	noErr(t, err, "Manager.TaperExperimentReport")
	wantTrue(t, rep.CategoryIsolated, "CategoryIsolated must be true")
	wantEq(t, rep.TotalTrials, 2, "2 total trials")
	wantEq(t, len(rep.Cohorts), 2, "strictly 2 separate cohorts (alpha vs next-tier)")
	wantEq(t, rep.CategoryCounts[decisions.CategoryThinkingEffort], 1, "thinking_effort count")
	wantEq(t, rep.CategoryCounts[decisions.CategoryModelTier], 1, "model_tier count")
}

func TestModelTaper_StartRouter_AtomicCommitAndRollback(t *testing.T) {
	tr := &taperTestTransport{}
	enteredEval := make(chan string, 8)
	releaseEval := make(chan struct{})
	var gateActive atomic.Bool
	var stealGateOnce atomic.Bool

	tr.handler = func(hook string, req decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		if hook == decisions.HookTaskStartRouter && gateActive.Load() && stealGateOnce.CompareAndSwap(false, true) {
			select {
			case enteredEval <- promptInputText(req):
			default:
			}
			<-releaseEval
		}
		return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
	}

	h, _, _ := newTaperTestHarness(t, tr)
	// Restrict each quota bucket to 1 slot so target-bucket deferral can be deterministically exercised.
	h.mgr.bucketCtrl = NewBucketQuotaController(1)
	h.mgr.bucketCtrl.UpdateFromModels(makeCatalogWith(time.Now().UTC(), map[string]float64{
		synthBucketAlpha:     60,
		synthBucketFlashNext: 40,
		synthBucketProNext:   90,
		synthBucket3P:        85,
	}))

	f := h.initSwarm("conv-coord-atomic", "Atomic Start Router", "Verify non-mutation before commit and rollback on steal/deferral", func(r *InitSwarmRequest) {
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = true
		})
	})
	spawnParked(f, "v-atom", RoleVerifier, "opus-high")

	// 1. Direct EvaluateTaskStart prepares decision WITHOUT mutating MemberRecord prior to claim commit.
	wDirect := spawnTaperable(f, "w-direct", "pro-next")
	f.task("t_direct", "Mechanical task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"atom/direct.go"} })
	prep, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_direct", "w-direct")
	noErr(t, err, "EvaluateTaskStart")
	wantTrue(t, prep != nil && prep.ShouldSwitch && !prep.Applied, "EvaluateTaskStart must prepare without eagerly applying")
	st := f.state()
	wantEq(t, st.Members["w-direct"].ModelEnum, wDirect.ModelEnum, "MemberRecord ModelEnum untouched before claim")
	wantEq(t, st.Members["w-direct"].InitialModel, wDirect.InitialModel, "MemberRecord InitialModel untouched before claim")
	wantEq(t, st.Members["w-direct"].CostTier, wDirect.CostTier, "MemberRecord CostTier untouched before claim")
	wantTrue(t, st.Members["w-direct"].LastModelSwitchAt.IsZero(), "MemberRecord LastModelSwitchAt untouched before claim")

	// Failed ClaimTask (on waiting_hold task) must NEVER leave a partial start-router mutation.
	f.task("t_hold_err", "Held task cannot claim", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"atom/hold.go"} })
	_, hErr := h.mgr.HoldTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_hold_err", Reason: "hold"})
	noErr(t, hErr, "HoldTask")
	_, _ = h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_hold_err", "w-direct")
	_, holdClaimErr := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.conv("w-direct"), TaskName: "t_hold_err"})
	wantTrue(t, holdClaimErr != nil, "claiming held task must fail")
	wantEq(t, f.state().Members["w-direct"].ModelEnum, wDirect.ModelEnum, "failed ClaimTask must leave MemberRecord untouched")

	// Clear t_direct via w-direct claim so queue is clean for concurrent-steal test.
	f.claim("t_direct", "w-direct")
	wantEq(t, f.state().Members["w-direct"].ModelEnum, synthCodeFlashNext, "committed ClaimTask applies prepared start model atomically")
	f.complete("t_direct", "w-direct", "v-atom", "done")

	// 2. ClaimNextReady concurrent steal during unlocked EvaluateTaskStart window must NOT mutate losing worker.
	w1 := spawnTaperable(f, "w1-loser", "pro-next")
	wStealer := spawnParked(f, "w2-stealer", RoleWorker, "pro-next", func(r *SpawnMemberRequest) {
		r.ExplicitModelPin = true
	})
	f.task("t_steal", "Single contended task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"atom/steal.go"} })

	gateActive.Store(true)
	type nextRes struct {
		res *ClaimTaskResult
		err error
	}
	resCh := make(chan nextRes, 1)
	go func() {
		r, cErr := h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.conv(w1.Name)})
		resCh <- nextRes{res: r, err: cErr}
	}()

	<-enteredEval
	// While w1 is paused inside EvaluateTaskStart, wStealer steals t_steal.
	f.claim("t_steal", wStealer.Name)
	close(releaseEval)

	got := <-resCh
	noErr(t, got.err, "ClaimNextReady after concurrent steal")
	wantTrue(t, got.res != nil && !got.res.Claimed && got.res.QueueEmpty, "ClaimNextReady should see empty queue after steal")
	st = f.state()
	wantEq(t, st.Members[w1.Name].ModelEnum, synthCodeProNext, "concurrently beaten worker must remain pro-next")
	wantEq(t, st.Members[w1.Name].CostTier, CostTierCritical, "concurrently beaten worker CostTier must remain critical")
	wantEq(t, st.Members[w1.Name].InitialModel, w1.InitialModel, "concurrently beaten worker InitialModel must remain unchanged")
	wantTrue(t, st.Members[w1.Name].LastModelSwitchAt.IsZero(), "concurrently beaten worker LastModelSwitchAt must remain zero")

	// w1 still qualifies for CostTierCritical because its tier was never corrupted.
	f.complete("t_steal", wStealer.Name, "v-atom", "stolen done")
	f.task("t_crit_floor", "Critical floor task", func(r *CreateTaskRequest) {
		r.CostTier = CostTierCritical
		r.OwnedPaths = []string{"atom/crit.go"}
	})
	critClaim, critErr := h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.conv(w1.Name)})
	noErr(t, critErr, "ClaimNextReady critical task")
	wantTrue(t, critClaim.Claimed && critClaim.Task.Name == "t_crit_floor", "untouched w1 should still claim critical task")
	wantEq(t, f.state().Members[w1.Name].ModelEnum, synthCodeProNext, "CostTierCritical floor forbids start downgrade")
	f.complete("t_crit_floor", w1.Name, "v-atom", "crit done")

	// 3. Quota deferral on target bucket (synthBucketFlashNext exhausted, pro-next healthy) must NOT mutate MemberRecord.
	gateActive.Store(false)
	wQuota := spawnTaperable(f, "w-quota", "pro-next")
	f.task("t_quota", "Target bucket deferral test", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"atom/quota.go"} })
	flashSlots := 0
	for h.mgr.bucketCtrl.TryAcquireForQuotaClass(synthBucketFlashNext, QuotaClassStandard, RoleWorker) {
		flashSlots++
	}
	wantTrue(t, flashSlots >= 1, "occupy all flash-next slots")

	qDefRes, qDefErr := h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.conv(wQuota.Name)})
	noErr(t, qDefErr, "ClaimNextReady under target bucket deferral")
	wantTrue(t, !qDefRes.Claimed, "ClaimNextReady must defer when target synthBucketFlashNext slot is full")
	st = f.state()
	wantEq(t, st.Members[wQuota.Name].ModelEnum, synthCodeProNext, "quota-deferred ClaimNextReady must keep worker on pro-next")
	wantEq(t, st.Members[wQuota.Name].InitialModel, wQuota.InitialModel, "quota-deferred worker InitialModel untouched")
	wantTrue(t, st.Members[wQuota.Name].LastModelSwitchAt.IsZero(), "quota-deferred worker LastModelSwitchAt untouched")
	wantEq(t, st.Tasks["t_quota"].Status, TaskStatusUnclaimed, "t_quota remains unclaimed")

	// Also verify autoDispatchUnlockedLocked leaves chosen worker untouched when target quota slot is full.
	lsAuto, lsErr := h.mgr.getLiveShallow(f.id)
	noErr(t, lsErr, "getLiveShallow autoDispatch")
	lsAuto.mu.Lock()
	h.mgr.autoDispatchUnlockedLocked(lsAuto, true)
	lsAuto.mu.Unlock()
	st = f.state()
	wantEq(t, st.Members[wQuota.Name].ModelEnum, synthCodeProNext, "quota-deferred autoDispatch must keep worker on pro-next")
	wantEq(t, st.Tasks["t_quota"].Status, TaskStatusUnclaimed, "t_quota stays unclaimed on autoDispatch deferral")

	// Release flash-next slots -> ClaimNextReady now claims t_quota and atomically switches w-quota -> flash-next.
	for i := 0; i < flashSlots; i++ {
		h.mgr.bucketCtrl.ReleaseBucket(synthBucketFlashNext, false)
	}
	qOKRes, qOKErr := h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.conv(wQuota.Name)})
	noErr(t, qOKErr, "ClaimNextReady after quota slot released")
	wantTrue(t, qOKRes.Claimed && qOKRes.Task.Name == "t_quota", "t_quota claimed once flash-next slot opens")
	wantEq(t, f.state().Members[wQuota.Name].ModelEnum, synthCodeFlashNext, "w-quota switched cleanly to flash-next on commit")
	f.complete("t_quota", wQuota.Name, "v-atom", "quota done")

	// 4. MarkWait AutoDispatch concurrent steal during unlocked EvaluateTaskStart leaves parking worker untouched.
	enteredWaitEval := make(chan string, 4)
	releaseWaitEval := make(chan struct{})
	var waitGateOnce atomic.Bool
	tr.mu.Lock()
	tr.handler = func(hook string, req decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		if hook == decisions.HookTaskStartRouter && strings.Contains(promptInputText(req), "t_wait_steal") && waitGateOnce.CompareAndSwap(false, true) {
			select {
			case enteredWaitEval <- hook:
			default:
			}
			<-releaseWaitEval
		}
		return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
	}
	tr.mu.Unlock()

	fWait := h.initSwarm("conv-coord-wait-atomic", "MarkWait Atomic", "Verify MarkWait steal keeps worker untouched", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(true)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = true
		})
	})
	spawnParked(fWait, "v-wait", RoleVerifier, "opus-high")
	wWait := spawnTaperable(fWait, "w-wait", "pro-next")
	wWaitStealer := spawnParked(fWait, "w-wait-stealer", RoleWorker, "pro-next", func(r *SpawnMemberRequest) {
		r.ExplicitModelPin = true
	})
	fWait.task("t_wait_steal", "MarkWait contended task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"wait/a.go"} })

	waitCh := make(chan *WaitResult, 1)
	go func() {
		wr, wErr := h.mgr.MarkWait(fWait.id, fWait.conv(wWait.Name), WakeModeMentions)
		if wErr != nil {
			t.Errorf("MarkWait error: %v", wErr)
		}
		waitCh <- wr
	}()

	<-enteredWaitEval
	fWait.claim("t_wait_steal", wWaitStealer.Name)
	close(releaseWaitEval)

	wr := <-waitCh
	wantTrue(t, wr != nil && wr.Parked, "MarkWait should park cleanly when task stolen during eval")
	wantEq(t, fWait.state().Members[wWait.Name].ModelEnum, synthCodeProNext, "MarkWait beaten worker must remain on pro-next")
}

func TestModelTaper_WarmWorkerUsageIsolation_OutcomesAndShadowSwitches(t *testing.T) {
	var actionMu sync.Mutex
	midAction := "keep"
	midConf := 0.92
	var startProfile = "reasoning_high"

	setMid := func(act string, conf float64) {
		actionMu.Lock()
		midAction = act
		midConf = conf
		actionMu.Unlock()
	}

	tr := &taperTestTransport{}
	tr.handler = func(hook string, req decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		actionMu.Lock()
		act, conf, prof := midAction, midConf, startProfile
		actionMu.Unlock()
		if hook == decisions.HookTaskStartRouter {
			return makeStartRouterResp(prof, 0.91, 2, 2.0)
		}
		return makeModelTaperResp(act, conf, act == "escalate", 2)
	}

	h, tls, runner := newTaperTestHarness(t, tr)

	// 1. Warm/reused worker token accounting isolation: Task 1 usage must NEVER leak into Task 2 trial or prompt.
	fWarm := h.initSwarm("conv-coord-warm", "Warm Usage", "Per-task token isolation on reused worker", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = false
			p.MinStepsBeforeTaper = 3
			p.MinModelCallsBeforeTaper = 1
			p.CheckIntervalSteps = 20
			p.CheckIntervalCalls = 1
			p.MaxSwitchesPerGen = 2
			p.SafeStepGate = true
		})
	})
	setThinkingCatalog(tls)
	wWarm := spawnTaperable(fWarm, "w-warm", "alpha-xhigh")
	setStandardCatalog(tls)
	spawnParked(fWarm, "v-warm", RoleVerifier, "opus-high")
	warmConv := fWarm.conv(wWarm.Name)

	// Task 1 accrues 5000 input, 1500 output, 1000 cache_read, 2000 thinking, 4 model calls.
	fWarm.task("t_warm_1", "First warm worker task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"warm/a.go"} })
	claimAndWake(fWarm, "t_warm_1", wWarm.Name)
	seedWatchdogTaperBaseline(t, h, tls, fWarm.id, wWarm.Name, warmConv, 3)
	tls.setSessionState(warmConv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 5,
		Usage: &lsclient.TokenUsage{
			ModelCalls:      4,
			InputTokens:     5000,
			OutputTokens:    1500,
			CacheReadTokens: 1000,
			ThinkingTokens:  2000,
		},
	})
	setMid("keep", 0.91)
	sw, act, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, fWarm.id, "t_warm_1", wWarm.Name)
	noErr(t, err, "t_warm_1 keep eval")
	wantTrue(t, !sw && act == "keep", "t_warm_1 expected keep")
	fWarm.report(wWarm.Name, "t_warm_1", "warm task 1 done")
	fWarm.review("v-warm", "t_warm_1", false, "clean")

	// Task 2 claims the SAME warm worker conversation and accrues an incremental delta:
	// +600 input, +200 output, +100 cache_read, +300 thinking, +2 model calls.
	fWarm.task("t_warm_2", "Second warm worker task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"warm/b.go"} })
	claimAndWake(fWarm, "t_warm_2", wWarm.Name)
	seedWatchdogTaperBaseline(t, h, tls, fWarm.id, wWarm.Name, warmConv, 23)
	tls.setSessionState(warmConv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 25,
		Usage: &lsclient.TokenUsage{
			ModelCalls:      6,
			InputTokens:     5600,
			OutputTokens:    1700,
			CacheReadTokens: 1100,
			ThinkingTokens:  2300,
		},
	})
	reqCountBeforeT2 := len(tr.snapshotReqs(decisions.HookModelTaper))
	setMid("taper_thinking", 0.95)
	sw, act, err = h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, fWarm.id, "t_warm_2", wWarm.Name)
	noErr(t, err, "t_warm_2 taper_thinking")
	wantTrue(t, sw && act == "taper_thinking", "t_warm_2 should taper thinking cleanly (got sw=%v act=%q)", sw, act)
	t2Reqs := tr.snapshotReqs(decisions.HookModelTaper)[reqCountBeforeT2:]
	wantTrue(t, len(t2Reqs) >= 1, "expected HookModelTaper request for t_warm_2")
	t2PromptTxt := promptInputText(t2Reqs[0])
	wantContains(t, t2PromptTxt, "thinking=300 total=900", "mid-task prompt must see per-task delta tokens, not prior task cumulative tokens")

	fWarm.report(wWarm.Name, "t_warm_2", "warm task 2 done")
	fWarm.review("v-warm", "t_warm_2", false, "clean")
	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush warm trials")
	noErr(t, runner.Flush(h.ctx), "flush warm outcomes")

	warmTrials, wErr := runner.Store().ListTaperTrials(h.ctx, decisions.TaperExperimentFilter{SwarmID: fWarm.id})
	noErr(t, wErr, "ListTaperTrials warm")
	var t1Trial, t2Trial *decisions.TaperTrial
	for i := range warmTrials {
		switch warmTrials[i].TaskName {
		case "t_warm_1":
			t1Trial = &warmTrials[i]
		case "t_warm_2":
			t2Trial = &warmTrials[i]
		}
	}
	wantTrue(t, t1Trial != nil && t2Trial != nil, "both warm worker trials persisted")
	wantEq(t, t2Trial.InputTokens, int64(600), "t_warm_2 InputTokens must isolate prior task")
	wantEq(t, t2Trial.OutputTokens, int64(200), "t_warm_2 OutputTokens must isolate prior task")
	wantEq(t, t2Trial.ThinkingTokens, int64(300), "t_warm_2 ThinkingTokens must isolate prior task")
	wantEq(t, t2Trial.TotalTokens, int64(900), "t_warm_2 TotalTokens must be strictly delta (600+200+100)")
	wantEq(t, t2Trial.TotalModelCalls, 2, "t_warm_2 TotalModelCalls must be strictly delta (2)")

	// 2. Shadow mode switches must NOT leak into SwitchCount/Switches, and keep outcomes correlate properly.
	fShadow := h.initSwarm("conv-coord-shadow-tel", "Shadow Telemetry", "Shadow SwitchCount=0 + keep outcomes", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeShadow
			p.StartRoutingEnabled = false
			p.MinStepsBeforeTaper = 3
			p.MinModelCallsBeforeTaper = 1
			p.CheckIntervalSteps = 20
			p.CheckIntervalCalls = 1
			p.SafeStepGate = true
		})
	})
	wSh := spawnTaperable(fShadow, "w-sh", "pro-next")
	spawnParked(fShadow, "v-sh", RoleVerifier, "opus-high")
	fShadow.task("t_sh", "Shadow trial task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"sh/a.go"} })
	claimAndWake(fShadow, "t_sh", wSh.Name)
	seedWatchdogTaperBaseline(t, h, tls, fShadow.id, wSh.Name, fShadow.conv(wSh.Name), 3)
	tls.setSessionState(fShadow.conv(wSh.Name), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		Usage:     &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 1200, OutputTokens: 300},
	})
	setMid("taper_model", 0.95)
	swSh, actSh, errSh := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, fShadow.id, "t_sh", wSh.Name)
	noErr(t, errSh, "shadow mid-task eval")
	wantTrue(t, !swSh && actSh == "taper_model", "shadow mode recommends without switching")
	wantEq(t, fShadow.state().Members[wSh.Name].ModelEnum, wSh.ModelEnum, "shadow mode leaves model untouched")
	fShadow.report(wSh.Name, "t_sh", "shadow done")
	fShadow.review("v-sh", "t_sh", false, "clean")

	// 3. Down-taper followed by mid-task escalation on gen 1 + keep prediction on rejected task.
	fEsc := h.initSwarm("conv-coord-esc-corr", "Escalate Correlation", "Correlate failed taper_model and failed keep", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.StartRoutingEnabled = false
			p.MinStepsBeforeTaper = 3
			p.MinModelCallsBeforeTaper = 1
			p.CheckIntervalSteps = 20
			p.CheckIntervalCalls = 1
			p.MaxSwitchesPerGen = 3
			p.SafeStepGate = true
		})
	})
	wEsc := spawnTaperable(fEsc, "w-esc", "pro-next")
	wKeepFail := spawnTaperable(fEsc, "w-keep", "pro-next")
	spawnParked(fEsc, "v-esc", RoleVerifier, "opus-high")

	fEsc.task("t_taper_then_esc", "Down-taper then escalate on gen 1", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"esc/a.go"} })
	claimAndWake(fEsc, "t_taper_then_esc", wEsc.Name)
	seedWatchdogTaperBaseline(t, h, tls, fEsc.id, wEsc.Name, fEsc.conv(wEsc.Name), 3)
	tls.setSessionState(fEsc.conv(wEsc.Name), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 4,
		Usage:     &lsclient.TokenUsage{ModelCalls: 2, InputTokens: 600, OutputTokens: 120},
	})
	setMid("keep", 0.90)
	swPreKeep, actPreKeep, errPreKeep := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, fEsc.id, "t_taper_then_esc", wEsc.Name)
	noErr(t, errPreKeep, "keep before down-taper")
	wantTrue(t, !swPreKeep && actPreKeep == "keep", "pre-taper keep recorded")

	tls.setSessionState(fEsc.conv(wEsc.Name), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 5,
		Usage:     &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 1000, OutputTokens: 200},
	})
	setMid("taper_model", 0.94)
	swD, _, errD := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, fEsc.id, "t_taper_then_esc", wEsc.Name)
	noErr(t, errD, "down-taper before escalate")
	wantTrue(t, swD, "down-taper succeeded")

	pastCooldown(fEsc.live(), wEsc.Name)
	tls.setSessionState(fEsc.conv(wEsc.Name), lsclient.SessionState{
		Status:       "CASCADE_RUN_STATUS_RUNNING",
		StepCount:    8,
		RecentErrors: 2,
		Usage:        &lsclient.TokenUsage{ModelCalls: 5, InputTokens: 1800, OutputTokens: 450},
	})
	setMid("escalate", 0.96)
	swU, _, errU := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, fEsc.id, "t_taper_then_esc", wEsc.Name)
	noErr(t, errU, "escalate after down-taper")
	wantTrue(t, swU, "escalate succeeded")
	fEsc.report(wEsc.Name, "t_taper_then_esc", "recovered after escalate")
	fEsc.review("v-esc", "t_taper_then_esc", false, "ok")
	fEsc.resolve("t_taper_then_esc", "accept", "accepted after recovery")

	fEsc.task("t_keep_reject", "Keep prediction but task fails", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"esc/b.go"} })
	claimAndWake(fEsc, "t_keep_reject", wKeepFail.Name)
	seedWatchdogTaperBaseline(t, h, tls, fEsc.id, wKeepFail.Name, fEsc.conv(wKeepFail.Name), 3)
	tls.setSessionState(fEsc.conv(wKeepFail.Name), lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 5,
		Usage:     &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 900, OutputTokens: 150},
	})
	setMid("keep", 0.90)
	swK, actK, errK := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, fEsc.id, "t_keep_reject", wKeepFail.Name)
	noErr(t, errK, "keep on t_keep_reject")
	wantTrue(t, !swK && actK == "keep", "keep predicted")
	fEsc.report(wKeepFail.Name, "t_keep_reject", "broken submission")
	fEsc.review("v-esc", "t_keep_reject", true, "defective")
	fEsc.resolve("t_keep_reject", "reject", "final reject without autoreclaim")

	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush all telemetry")
	noErr(t, runner.Flush(h.ctx), "flush all outcomes")

	shTrials, sErr := runner.Store().ListTaperTrials(h.ctx, decisions.TaperExperimentFilter{SwarmID: fShadow.id})
	noErr(t, sErr, "ListTaperTrials shadow")
	wantEq(t, len(shTrials), 1, "1 shadow trial persisted")
	wantEq(t, shTrials[0].SwitchCount, 0, "shadow mode must NEVER record Shadow switches in SwitchCount")
	wantEq(t, len(shTrials[0].Switches), 0, "shadow mode Switches slice must stay empty so ComputeTaperExperimentReport counts 0 switches")
	wantEq(t, shTrials[0].ShadowSwitchCount, 1, "ShadowSwitchCount=1 preserved")

	allTaper, jErr := runner.Store().ListJoinedEvaluations(h.ctx, decisions.ScorecardFilter{Hook: decisions.HookModelTaper})
	noErr(t, jErr, "ListJoinedEvaluations model_taper")
	var foundWarmKeepOK, foundShadowNoSelfCredit, foundPreTaperKeepUnlabeled, foundDownThenEscFail, foundEscRecoveredOK, foundKeepRejectFail bool
	for _, je := range allTaper {
		if je.Outcome == nil || je.Outcome.OutcomeSuccess == nil {
			continue
		}
		switch je.Observation.TaskName {
		case "t_warm_1":
			if je.Observation.PredictedLabel == "keep" {
				foundWarmKeepOK = *je.Outcome.OutcomeSuccess && je.Outcome.ActualLabel == "keep"
			}
		case "t_sh":
			if je.Observation.PredictedLabel == "taper_model" {
				foundShadowNoSelfCredit = *je.Outcome.OutcomeSuccess && je.Outcome.ActualLabel == "keep"
			}
		case "t_taper_then_esc":
			if je.Observation.PredictedLabel == "keep" {
				foundPreTaperKeepUnlabeled = !*je.Outcome.OutcomeSuccess && je.Outcome.ActualLabel == ""
			} else if je.Observation.PredictedLabel == "taper_model" {
				foundDownThenEscFail = !*je.Outcome.OutcomeSuccess && je.Outcome.ActualLabel == "escalate"
			} else if je.Observation.PredictedLabel == "escalate" {
				foundEscRecoveredOK = *je.Outcome.OutcomeSuccess && je.Outcome.ActualLabel == "escalate"
			}
		case "t_keep_reject":
			if je.Observation.PredictedLabel == "keep" {
				foundKeepRejectFail = !*je.Outcome.OutcomeSuccess && je.Outcome.ActualLabel == "escalate"
			}
		}
	}
	wantTrue(t, foundWarmKeepOK, "clean keep decision must correlate to jev_outcomes (ActualLabel=keep, OutcomeSuccess=true)")
	wantTrue(t, foundShadowNoSelfCredit, "unacted shadow taper_model on clean accept must NOT self-credit (ActualLabel=keep, OutcomeSuccess=true)")
	wantTrue(t, foundPreTaperKeepUnlabeled, "keep before later actuated step-down and escalation must leave ActualLabel empty (unlabeled)")
	wantTrue(t, foundDownThenEscFail, "taper_model followed by mid-task escalate must correlate as failed (ActualLabel=escalate, OutcomeSuccess=false)")
	wantTrue(t, foundEscRecoveredOK, "escalate followed by accept must correlate as OutcomeSuccess=true")
	wantTrue(t, foundKeepRejectFail, "keep prediction on rejected task must correlate as OutcomeSuccess=false, ActualLabel=escalate")
}

func TestModelTaper_SafeStepGate_FailClosedHardening(t *testing.T) {
	tr := &taperTestTransport{}
	tr.handler = func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
		if hook == decisions.HookTaskStartRouter {
			return makeStartRouterResp("reasoning_high", 0.90, 2, 2.0)
		}
		return makeModelTaperResp("taper_model", 0.93, false, 1)
	}
	h, tls, _ := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-ssg-failclosed", "SafeStepGate FailClosed", "Fail closed on SessionState error and empty WaitIdle trajectory", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.StartRoutingEnabled = false
			p.MinStepsBeforeTaper = 3
			p.MinModelCallsBeforeTaper = 1
			p.CheckIntervalSteps = 20
			p.CheckIntervalCalls = 1
			p.MaxSwitchesPerGen = 2
			p.SafeStepGate = true
		})
	})
	w1 := spawnTaperable(f, "w1", "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t_fc", "Fail-closed SafeStepGate task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"fc/a.go"} })
	claimAndWake(f, "t_fc", w1.Name)
	w1Conv := f.conv(w1.Name)
	seedWatchdogTaperBaseline(t, h, tls, f.id, w1.Name, w1Conv, 3)

	// 1. Pre-interrupt GetCascadeSessionState error (2nd call, right after EvaluateSync) MUST fail closed (0 cancels!).
	var ssCalls atomic.Int32
	tls.tmu.Lock()
	tls.sessionStateErrFn = func(cid string) error {
		if cid == w1Conv && ssCalls.Add(1) == 2 {
			return errors.New("session state unavailable at safe-step boundary")
		}
		return nil
	}
	tls.tmu.Unlock()
	tls.setSessionState(w1Conv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 6,
		Usage:     &lsclient.TokenUsage{ModelCalls: 3, InputTokens: 1500, OutputTokens: 300},
	})
	sw1, act1, err1 := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_fc", w1.Name)
	wantTrue(t, err1 != nil, "expected propagated error when pre-interrupt SessionState fails")
	wantTrue(t, !sw1 && act1 == "", "must fail closed without switching when pre-interrupt SessionState fails")
	wantEq(t, len(tls.cancelledList()), 0, "must NEVER call CancelCascadeInvocation when pre-interrupt SessionState fails")
	wantEq(t, f.state().Members[w1.Name].ModelEnum, synthCodeProNext, "model unchanged on SafeStepGate fetch error")

	// Clear error injection.
	tls.tmu.Lock()
	tls.sessionStateErrFn = nil
	tls.tmu.Unlock()

	// 2. WaitForConversationFullyIdle times out + GetCascadeTrajectory returns empty Status -> confirmConversationIdle MUST fail closed!
	tls.tmu.Lock()
	tls.waitIdleReturn = true
	tls.tmu.Unlock()
	tls.setSessionState(w1Conv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 9,
		Usage:     &lsclient.TokenUsage{ModelCalls: 5, InputTokens: 2100, OutputTokens: 450},
	})
	sentBefore := len(tls.sentFor(w1Conv))
	sw2, act2, err2 := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_fc", w1.Name)
	noErr(t, err2, "WaitIdle timeout without hard error returns nil cleanly")
	wantTrue(t, !sw2 && act2 == "", "confirmConversationIdle must fail closed when Status is empty after WaitIdle timeout")
	wantEq(t, f.state().Members[w1.Name].ModelEnum, synthCodeProNext, "model must stay unchanged when confirmConversationIdle fails closed")
	wantEq(t, f.state().Members[w1.Name].TaperSwitches, 0, "TaperSwitches remains 0")
	wantEq(t, len(tls.sentFor(w1Conv)), sentBefore, "no continuation prompt emitted when IDLE not confirmed")
	wantTrue(t, !h.mgr.dynamicModel.isTaperInFlight(f.id, "t_fc", 1, w1.Name), "taperInFlight cleared after fail-closed abort")
}

func TestDynamicModelPolicy_ExperimentID_EnvDelegationAndManagerAccessors(t *testing.T) {
	// 1. Env var parsing and EffectiveExperimentID fallback.
	t.Setenv(EnvTaperExperimentID, "  taper-custom-v2  ")
	envPol := DynamicModelPolicyFromEnv()
	wantEq(t, envPol.ExperimentID, "taper-custom-v2", "EnvTaperExperimentID trimmed")
	wantEq(t, EffectiveExperimentID(envPol), "taper-custom-v2", "EffectiveExperimentID returns custom")

	t.Setenv(EnvTaperExperimentID, strings.Repeat("z", 129))
	wantEq(t, DynamicModelPolicyFromEnv().ExperimentID, "", "oversized EnvTaperExperimentID ignored")
	t.Setenv(EnvTaperExperimentID, "")
	wantEq(t, EffectiveExperimentID(DynamicModelPolicyFromEnv()), DefaultTaperExperimentID, "empty ExperimentID falls back to default")

	// 2. AssignExperimentArmForExperiment matches decisions.HashExperimentBucket when salted.
	for _, uk := range []string{"swm-1:t1", "swm-2:t2", "  swm-3:t3 "} {
		wantB := decisions.HashExperimentBucket("taper-custom-v2", uk)
		gotArm, gotB := AssignExperimentArmForExperiment("taper-custom-v2", uk, 50)
		wantEq(t, gotB, wantB, "salted bucket matches decisions.HashExperimentBucket")
		if (wantB < 50 && gotArm != TaperArmTreatment) || (wantB >= 50 && gotArm != TaperArmControl) {
			t.Fatalf("salted arm mismatch for %q: arm=%q bucket=%d", uk, gotArm, gotB)
		}
		a1, b1 := AssignExperimentArm(uk, 50)
		a2, b2 := AssignExperimentArmForExperiment("", uk, 50)
		wantEq(t, b1, b2, "legacy v1 bucket parity")
		wantEq(t, a1, a2, "legacy v1 arm parity")
	}

	// 3. DynamicModelPolicy.ExperimentID flows into start eval and claimed trial.
	tr := &taperTestTransport{}
	h, tls, _ := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-expid", "Custom ExpID", "Verify ExperimentID flows into start/claim/midtask", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		// Evaluate the start probe without leasing it to the manual claim's worker.
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.ExperimentID = "taper-cohort-99"
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
			p.MinStepsBeforeTaper = 3
			p.MinModelCallsBeforeTaper = 1
			p.CheckIntervalSteps = 20
			p.CheckIntervalCalls = 1
		})
	})
	w1 := spawnTaperable(f, "w1", "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t_exp_start", "Start router cohort test", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"exp/a.go"} })
	prep, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_exp_start", w1.Name)
	noErr(t, err, "EvaluateTaskStart")
	wantTrue(t, prep != nil && prep.ExperimentID == "taper-cohort-99", "start prep records policy ExperimentID")

	f.task("t_exp_claim", "Claim trial cohort test", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"exp/b.go"} })
	claimAndWake(f, "t_exp_claim", w1.Name)
	h.mgr.dynamicModel.mu.Lock()
	stClaim := h.mgr.dynamicModel.trials[taperTaskKey{swarmID: f.id, taskName: "t_exp_claim"}]
	h.mgr.dynamicModel.mu.Unlock()
	wantTrue(t, stClaim != nil && stClaim.ExperimentID == "taper-cohort-99", "claim trial records policy ExperimentID")

	// Mid-task evaluation without prior trial record also inherits policy ExperimentID.
	seedWatchdogTaperBaseline(t, h, tls, f.id, w1.Name, f.conv(w1.Name), 3)
	h.mgr.dynamicModel.mu.Lock()
	delete(h.mgr.dynamicModel.trials, taperTaskKey{swarmID: f.id, taskName: "t_exp_claim"})
	h.mgr.dynamicModel.mu.Unlock()
	tls.setSessionState(f.conv(w1.Name), lsclient.SessionState{
		Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 5,
		Usage: &lsclient.TokenUsage{ModelCalls: 2, InputTokens: 800, OutputTokens: 100},
	})
	_, _, mErr := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_exp_claim", w1.Name)
	noErr(t, mErr, "MaybeEvaluateMidTaskTaper")
	h.mgr.dynamicModel.mu.Lock()
	stMid := h.mgr.dynamicModel.trials[taperTaskKey{swarmID: f.id, taskName: "t_exp_claim"}]
	h.mgr.dynamicModel.mu.Unlock()
	wantTrue(t, stMid != nil && stMid.ExperimentID == "taper-cohort-99", "mid-task trial records policy ExperimentID")

	// 4. Manager fail-closed experiment accessors.
	var nilMgr *Manager
	wantTrue(t, nilMgr.ExperimentRegistry() == nil, "nil manager ExperimentRegistry is nil")
	wantEq(t, nilMgr.EvalExperiment(h.ctx, "flag-x", "u1").Arm, decisions.ArmControl, "nil manager EvalExperiment fails closed")
	wantTrue(t, !nilMgr.IsExperimentEnabled(h.ctx, "flag-x", "u1"), "nil manager IsExperimentEnabled is false")
	wantEq(t, len(nilMgr.ActiveArmVector(h.ctx, "u1")), 0, "nil manager ActiveArmVector is empty")

	bareMgr, err := NewManager(nil, t.TempDir(), t.TempDir(), nil)
	noErr(t, err, "NewManager bare")
	defer bareMgr.Close()
	wantTrue(t, bareMgr.ExperimentRegistry() == nil, "nil JevRunner ExperimentRegistry is nil")
	wantTrue(t, !bareMgr.IsExperimentEnabled(h.ctx, "flag-x", "u1"), "nil JevRunner fails closed")
	bareMgr.SetJevRunner(&decisions.ShadowRunner{})
	wantTrue(t, bareMgr.ExperimentRegistry() == nil, "nil Store ExperimentRegistry is nil")
	wantEq(t, len(bareMgr.ActiveArmVector(h.ctx, "u1")), 0, "nil Store ActiveArmVector is empty")

	reg := h.mgr.ExperimentRegistry()
	wantTrue(t, reg != nil, "harness manager has ExperimentRegistry")
	_, err = reg.UpsertExperiment(h.ctx, decisions.ExperimentSpec{
		ID: "mgr-exp-1", FlagKey: "flag-live", TreatmentPct: 100, State: decisions.ExperimentStateRunning,
	})
	noErr(t, err, "UpsertExperiment via manager registry")
	wantTrue(t, h.mgr.IsExperimentEnabled(h.ctx, "flag-live", "u1"), "enabled via manager")
	vec := h.mgr.ActiveArmVector(h.ctx, "u1")
	wantEq(t, vec["mgr-exp-1"], decisions.ArmTreatment, "ActiveArmVector via manager")
}
