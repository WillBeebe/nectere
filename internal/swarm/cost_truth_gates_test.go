package swarm

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm/model"
)

func TestCostTruth_CacheWritePricingAndProxyRates(t *testing.T) {
	// 1. Proxy list-price cache-write rates (1.25x inPerM) across all 4 ranks.
	rankCases := []struct {
		name             string
		rank             int
		wantCacheWrite1M float64
		wantFloor1Call   float64
	}{
		{"rank4", 4, 12.50, 0.002},
		{"rank3", 3, 3.75, 0.001},
		{"rank2", 2, 0.625, 0.0003},
		{"rank1", 1, 0.125, 0.0001},
	}
	for _, tc := range rankCases {
		gotCW := estimateTaperSegmentCostUSD(tc.rank, 0, 0, 1_000_000, 0, 0, 1)
		wantTrue(t, math.Abs(gotCW-tc.wantCacheWrite1M) < 1e-9,
			"%s 1M cache_write cost = %v, want %v", tc.name, gotCW, tc.wantCacheWrite1M)

		// Zero tokens with dCalls > 0 still uses perCallFloor.
		gotFloor := estimateTaperSegmentCostUSD(tc.rank, 0, 0, 0, 0, 0, 2)
		wantTrue(t, math.Abs(gotFloor-2*tc.wantFloor1Call) < 1e-9,
			"%s per-call floor = %v, want %v", tc.name, gotFloor, 2*tc.wantFloor1Call)
	}

	// 2. Combined token segment on rank 4 (in=10/M, cache_read=1/M, cache_write=12.5/M, out+think=30/M).
	combined := estimateTaperSegmentCostUSD(4, 200_000, 500_000, 400_000, 100_000, 50_000, 3)
	wantCombined := (200_000*10.0 + 500_000*1.0 + 400_000*12.5 + 150_000*30.0) / 1_000_000.0
	wantTrue(t, math.Abs(combined-wantCombined) < 1e-9, "rank4 combined cost = %v, want %v", combined, wantCombined)

	// 3. accountUsageDeltaLocked propagates dCacheWrite monotonically without double counting.
	st := &taperTrialState{}
	u1 := lsclient.TokenUsage{
		InputTokens:      10_000,
		CacheReadTokens:  20_000,
		CacheWriteTokens: 40_000,
		OutputTokens:     5_000,
		ThinkingTokens:   2_000,
		ModelCalls:       2,
	}
	accountUsageDeltaLocked(st, u1, synthCodeProNext, "Gemini Pro Next", "pro-next", false)
	want1 := estimateTaperSegmentCostUSD(4, 10_000, 20_000, 40_000, 5_000, 2_000, 2)
	wantEq(t, st.TaskUsage.CacheWriteTokens, int64(40_000), "TaskUsage.CacheWriteTokens after u1")
	wantTrue(t, math.Abs(st.CostEstimateUSD-want1) < 1e-9, "CostEstimateUSD after u1 = %v, want %v", st.CostEstimateUSD, want1)

	// Re-applying identical snapshot is a zero-op.
	accountUsageDeltaLocked(st, u1, synthCodeProNext, "Gemini Pro Next", "pro-next", false)
	wantTrue(t, math.Abs(st.CostEstimateUSD-want1) < 1e-9, "duplicate snapshot must not double-bill")

	// Incremental cache-write-only delta on rank 2 bills at 0.625/M (not perCallFloor).
	u2 := u1
	u2.CacheWriteTokens += 80_000
	u2.ModelCalls++
	accountUsageDeltaLocked(st, u2, synthCodeFlashNext, "Gemini Flash Next", "flash-next", false)
	want2 := want1 + estimateTaperSegmentCostUSD(2, 0, 0, 80_000, 0, 0, 1)
	wantEq(t, st.TaskUsage.CacheWriteTokens, int64(120_000), "TaskUsage.CacheWriteTokens after u2")
	wantTrue(t, math.Abs(st.CostEstimateUSD-want2) < 1e-9, "CostEstimateUSD after u2 = %v, want %v", st.CostEstimateUSD, want2)
}

func TestCostTruth_CheckpointAwareTrialPricing(t *testing.T) {
	withSyntheticMultiBucketProfile(t)

	// Same-checkpoint thinking-effort rungs must share a single base pricing rate
	// (no fake 12x/20x per-token discount on effort step-down).
	sameUsage := lsclient.TokenUsage{
		InputTokens:     100_000,
		CacheReadTokens: 200_000,
		OutputTokens:    10_000,
		ThinkingTokens:  5_000,
		ModelCalls:      2,
	}
	assertSharedRate := func(name, cpGroup string, wantRank int, models [][3]string) {
		t.Helper()
		wantCost := estimateTaperSegmentCostUSD(wantRank, sameUsage.InputTokens, sameUsage.CacheReadTokens, 0, sameUsage.OutputTokens, sameUsage.ThinkingTokens, sameUsage.ModelCalls)
		for _, m := range models {
			st := &taperTrialState{Category: ModelExpCategoryThinkingEffort, CheckpointGroup: cpGroup}
			delta := accountUsageDeltaLocked(st, sameUsage, m[0], m[1], m[2], false)
			wantEq(t, delta.PricingRank, wantRank, "%s (%s) pricing rank", name, m[2])
			wantTrue(t, math.Abs(st.CostEstimateUSD-wantCost) < 1e-9, "%s (%s) cost = %v, want %v", name, m[2], st.CostEstimateUSD, wantCost)
		}
	}
	assertSharedRate("alpha", "alpha", 2, [][3]string{
		{synthCodeAlphaXHigh, "Gemini Alpha (XHigh)", "alpha-xhigh"},
		{synthCodeAlphaHigh, "Gemini Alpha (High)", "alpha-high"},
		{synthCodeAlphaMed, "Gemini Alpha (Medium)", "alpha-medium"},
		{synthCodeAlphaLow, "Gemini Alpha (Low)", "alpha-low"},
	})
	assertSharedRate("beta", "beta", 3, [][3]string{
		{synthCodeBetaXHigh, "Gemini Beta (XHigh)", "beta-xhigh"},
		{synthCodeBetaLow, "Gemini Beta (Low)", "beta-low"},
	})
	assertSharedRate("opus", "opus", 4, [][3]string{
		{synthCodeOpusHigh, "Claude Opus (High)", "opus-high"},
		{synthCodeOpusLow, "Claude Opus (Low)", "opus-low"},
	})

	// Cross-tier model_tier rungs keep their distinct per-tier rates even when a
	// trial switches across tiers (pro-next=4, flash-next=2, lite=1).
	tierCases := []struct {
		enum, label, alias string
		wantRank           int
	}{
		{synthCodeProNext, "Gemini Pro Next", "pro-next", 4},
		{synthCodeFlashNext, "Gemini Flash Next", "flash-next", 2},
		{synthCodeLite, "Gemini Flash Lite", "flash-lite", 1},
	}
	for _, tc := range tierCases {
		st := &taperTrialState{Category: ModelExpCategoryModelTier, CheckpointGroup: "next-tier"}
		delta := accountUsageDeltaLocked(st, sameUsage, tc.enum, tc.label, tc.alias, false)
		wantEq(t, delta.PricingRank, tc.wantRank, "model_tier %s pricing rank", tc.alias)
	}

	// ThinkIncludedInOutput prevents double-counting thinking tokens.
	disjoint := estimateModelTaperSegmentCostUSD(ModelExpCategoryThinkingEffort, "alpha", synthCodeAlphaHigh, "Gemini Alpha (High)", "alpha-high", 0, 0, 0, 10_000, 6_000, 1, false)
	included := estimateModelTaperSegmentCostUSD(ModelExpCategoryThinkingEffort, "alpha", synthCodeAlphaHigh, "Gemini Alpha (High)", "alpha-high", 0, 0, 0, 10_000, 6_000, 1, true)
	wantDisjoint := estimateTaperSegmentCostUSD(2, 0, 0, 0, 16_000, 0, 1)
	wantIncluded := estimateTaperSegmentCostUSD(2, 0, 0, 0, 10_000, 0, 1)
	wantTrue(t, math.Abs(disjoint-wantDisjoint) < 1e-9, "disjoint cost = %v, want %v", disjoint, wantDisjoint)
	wantTrue(t, math.Abs(included-wantIncluded) < 1e-9, "included cost = %v, want %v", included, wantIncluded)
}

func TestCostTruth_RemoteAggregateOnlyNoteTagging(t *testing.T) {
	// 1. Direct unit check on accountUsageDeltaLocked: aggregate-only remote skips cost and tags remote_aggregate_only once.
	stAgg := &taperTrialState{IsRemote: true}
	accountUsageDeltaLocked(stAgg, lsclient.TokenUsage{InputTokens: 50_000}, synthCodeProNext, "Gemini Pro Next", "pro-next", true)
	wantEq(t, stAgg.CostEstimateUSD, 0.0, "aggregate-only remote must skip cost estimation")
	wantEq(t, stAgg.TaskUsage.InputTokens, int64(50_000), "aggregate-only remote preserves token count")
	wantContains(t, stAgg.Notes, "remote_aggregate_only", "aggregate-only remote tagged")

	// Second aggregate-only delta keeps note deduplicated and cost 0.
	accountUsageDeltaLocked(stAgg, lsclient.TokenUsage{InputTokens: 90_000}, synthCodeProNext, "Gemini Pro Next", "pro-next", true)
	wantEq(t, stAgg.CostEstimateUSD, 0.0, "second aggregate-only remote delta keeps cost 0")
	wantEq(t, strings.Count(stAgg.Notes, "remote_aggregate_only"), 1, "remote_aggregate_only deduplicated")

	// 2. Remote with split tokens (e.g., OutputTokens or CacheWriteTokens > 0) prices normally without aggregate-only tag.
	stSplit := &taperTrialState{IsRemote: true}
	accountUsageDeltaLocked(stSplit, lsclient.TokenUsage{InputTokens: 50_000, CacheWriteTokens: 10_000, OutputTokens: 2_000, ModelCalls: 2}, synthCodeProNext, "Gemini Pro Next", "pro-next", true)
	wantTrue(t, stSplit.CostEstimateUSD > 0, "remote split-token usage must be priced")
	wantTrue(t, !strings.Contains(stSplit.Notes, "remote_aggregate_only"), "remote split-token usage must not tag remote_aggregate_only")

	// 3. End-to-end Comlink trial persists remote_aggregate_only note alongside CostEstimateUSD==0.
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("fast_standard", 0.92, 1, 1.0)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	h, _, runner := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-rem-agg-tag", "Remote Aggregate Tag", "Verify remote_aggregate_only persisted on Comlink trial", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})
	wRem := spawnTaperable(f, "w-rem", "pro-next")
	spawnParked(f, "v-rem", RoleVerifier, "opus-high")
	remConv := "comlink:peer-remote:agg-tag"
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, wRem.Name, func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ActualTransport = TransportComlink
		m.ConversationID = remConv
	})
	ls.mu.Unlock()
	f.convs[wRem.Name] = remConv

	h.mgr.RecordRemoteTokenUsage(f.id, remConv, 5_000)
	f.task("t_rem_tag", "Remote aggregate trial", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"cost/rem.go"} })
	f.claim("t_rem_tag", wRem.Name)
	h.mgr.RecordRemoteTokenUsage(f.id, remConv, 35_000)
	f.complete("t_rem_tag", wRem.Name, "v-rem", "done")

	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush trials")
	noErr(t, runner.Flush(h.ctx), "flush runner")

	trials, err := runner.Store().ListTaperTrials(h.ctx, decisions.TaperExperimentFilter{SwarmID: f.id})
	noErr(t, err, "ListTaperTrials")
	wantEq(t, len(trials), 1, "expected 1 remote trial")
	wantEq(t, trials[0].CostEstimateUSD, 0.0, "remote aggregate trial CostEstimateUSD == 0")
	wantContains(t, trials[0].Notes, "remote_aggregate_only", "persisted trial must carry remote_aggregate_only")
	wantEq(t, strings.Count(trials[0].Notes, "remote_aggregate_only"), 1, "persisted remote_aggregate_only deduplicated")
}

// orderedSwitchTestLS wraps *taperTestLS to observe exact call ordering between
// pre-send GetCascadeTokenUsage and SendUserCascadeMessage during mid-task switch.
type orderedSwitchTestLS struct {
	*taperTestLS
	omu         sync.Mutex
	targetConv  string
	events      []string
	onSendUsage *lsclient.TokenUsage
}

func (o *orderedSwitchTestLS) GetCascadeTokenUsage(ctx context.Context, cid string) (*lsclient.TokenUsage, error) {
	o.omu.Lock()
	if cid == o.targetConv {
		o.events = append(o.events, "usage")
	}
	o.omu.Unlock()
	return o.taperTestLS.GetCascadeTokenUsage(ctx, cid)
}

func (o *orderedSwitchTestLS) SendUserCascadeMessage(ctx context.Context, p lsclient.SendMessageParams) error {
	o.omu.Lock()
	isTarget := p.CascadeID == o.targetConv && strings.HasPrefix(p.ClientMessageID, "nectere-taper-")
	if isTarget {
		o.events = append(o.events, "send")
	}
	postUsage := o.onSendUsage
	o.omu.Unlock()

	err := o.taperTestLS.SendUserCascadeMessage(ctx, p)
	if isTarget && postUsage != nil {
		// Simulate post-switch tokens produced on the new model after prompt delivery.
		cp := *postUsage
		o.taperTestLS.locked(func() {
			o.taperTestLS.usageByConv[p.CascadeID] = &cp
		})
	}
	return err
}

func (o *orderedSwitchTestLS) snapshotEvents() []string {
	o.omu.Lock()
	defer o.omu.Unlock()
	return slices.Clone(o.events)
}

var _ lsclient.API = (*orderedSwitchTestLS)(nil)
var _ lsclient.TokenUsageProvider = (*orderedSwitchTestLS)(nil)
var _ lsclient.SessionStateProvider = (*orderedSwitchTestLS)(nil)

func TestCostTruth_MidTaskSwitchPreSendUsageSnapshotOrdering(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv(EnvMeshPlacementPolicy, "")
	t.Setenv(EnvMaxLocalActive, "")

	baseTLS := newTaperTestLS()
	ols := &orderedSwitchTestLS{taperTestLS: baseTLS}

	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("reasoning_high", 0.90, 2, 2.0)
			}
			return makeModelTaperResp("taper_model", 0.94, false, 1)
		},
	}
	mgr := newCascadeMgr(t, ols)
	mgr.SetResidentTaperDefault(false) // Exercise the scripted switch response.
	mgr.SetTimingForTests(20*time.Millisecond, 10*time.Millisecond)
	mgr.watchdog.SetActiveStallTimeout(2 * time.Minute)
	mgr.dynamicModel.safeStepGraceTimeout = 120 * time.Millisecond
	mgr.dynamicModel.safeStepPollInterval = 15 * time.Millisecond
	mgr.dynamicModel.waitIdleTimeout = 400 * time.Millisecond
	mgr.dynamicModel.actionRPCTimeout = 400 * time.Millisecond
	runner := newTestJevRunner(t, tr)
	mgr.SetJevRunner(runner)

	h := &testHarness{t: t, ctx: context.Background(), ls: baseTLS.testFakeLS, mgr: mgr}
	f := h.initSwarm("conv-coord-presend", "Pre-Send Snapshot", "Verify pre-switch usage is snapshotted and billed at old rank before SendUserCascadeMessage", func(r *InitSwarmRequest) {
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

	w1 := spawnTaperable(f, "w1", "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t_presend", "Mid-task switch billing boundary", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"cost/switch.go"}
	})
	claimAndWake(f, "t_presend", w1.Name)
	w1Conv := f.conv(w1.Name)
	seedWatchdogTaperBaseline(t, h, baseTLS, f.id, w1.Name, w1Conv, 4)

	// Usage U1 seen at initial fetchSessionState before EvaluateSync (billed at rank 4 pro-next).
	u1 := lsclient.TokenUsage{
		ModelCalls:   2,
		InputTokens:  1_000,
		OutputTokens: 200,
	}
	// Usage U2 produced on old rank 4 pro-next while EvaluateSync / WaitForConversationFullyIdle run.
	u2 := lsclient.TokenUsage{
		ModelCalls:       4,
		InputTokens:      5_000,
		CacheWriteTokens: 1_000,
		OutputTokens:     1_200,
	}
	// Usage U3 produced on new rank 2 flash-next AFTER SendUserCascadeMessage delivers continuation prompt.
	u3 := lsclient.TokenUsage{
		ModelCalls:       7,
		InputTokens:      15_000,
		CacheWriteTokens: 3_000,
		OutputTokens:     3_200,
	}

	waitEntered := make(chan string, 2)
	waitRelease := make(chan struct{})
	baseTLS.tmu.Lock()
	baseTLS.waitEnteredCh = waitEntered
	baseTLS.waitHookCh = waitRelease
	baseTLS.tmu.Unlock()

	ols.omu.Lock()
	ols.targetConv = w1Conv
	ols.events = nil
	ols.onSendUsage = &u3
	ols.omu.Unlock()

	baseTLS.setSessionState(w1Conv, lsclient.SessionState{
		Status:    "CASCADE_RUN_STATUS_RUNNING",
		StepCount: 7,
		Usage:     &u1,
	})

	type evalRes struct {
		sw  bool
		act string
		err error
	}
	doneCh := make(chan evalRes, 1)
	go func() {
		sw, act, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_presend", w1.Name)
		doneCh <- evalRes{sw, act, err}
	}()

	select {
	case cid := <-waitEntered:
		wantEq(t, cid, w1Conv, "entered WaitForConversationFullyIdle")
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for WaitForConversationFullyIdle")
	}

	// Advance pre-switch usage to U2 while conversation is draining to IDLE on rank 4,
	// then clear event log so we specifically observe the pre-send snapshot -> send sequence.
	baseTLS.locked(func() {
		cp := u2
		baseTLS.usageByConv[w1Conv] = &cp
	})
	ols.omu.Lock()
	ols.events = nil
	ols.omu.Unlock()

	close(waitRelease)
	res := <-doneCh
	noErr(t, res.err, "MaybeEvaluateMidTaskTaper")
	wantTrue(t, res.sw && res.act == "taper_model", "expected taper_model switch, got sw=%v act=%q", res.sw, res.act)

	// 1. Verify GetCascadeTokenUsage happened strictly BEFORE SendUserCascadeMessage.
	events := ols.snapshotEvents()
	wantTrue(t, len(events) >= 2 && events[0] == "usage" && events[1] == "send",
		"expected pre-send usage snapshot before SendUserCascadeMessage, got event order %v", events)

	// 2. Verify pre-switch U2 tokens are billed strictly at rank 4 (pro-next), and post-switch U3 tokens were NOT absorbed under rank 4.
	wantPreSwitchCost := estimateTaperSegmentCostUSD(4, 1_000, 0, 0, 200, 0, 2) +
		estimateTaperSegmentCostUSD(4, 4_000, 0, 1_000, 1_000, 0, 2)
	h.mgr.dynamicModel.mu.Lock()
	st := h.mgr.dynamicModel.trials[taperTaskKey{swarmID: f.id, taskName: "t_presend"}]
	wantTrue(t, st != nil, "active trial state must exist")
	gotPreCost := st.CostEstimateUSD
	gotLastIn := st.LastAccountedUsage.InputTokens
	gotCurEnum := st.CurrentEnum
	h.mgr.dynamicModel.mu.Unlock()

	wantEq(t, gotLastIn, int64(5_000), "LastAccountedUsage must stop at pre-switch U2, not post-switch U3")
	wantEq(t, gotCurEnum, synthCodeFlashNext, "trial CurrentEnum must be updated to new rank before post-switch accounting")
	wantTrue(t, math.Abs(gotPreCost-wantPreSwitchCost) < 1e-9,
		"pre-switch cost = %.8f, want %.8f (rank 4)", gotPreCost, wantPreSwitchCost)

	// 3. Complete task -> post-switch delta (U3 - U2) must be billed strictly at rank 2 (flash-next).
	f.complete("t_presend", w1.Name, "v1", "post-switch work done")
	noErr(t, h.mgr.dynamicModel.flush(h.ctx), "flush trials")
	noErr(t, runner.Flush(h.ctx), "flush runner")

	trials, err := runner.Store().ListTaperTrials(h.ctx, decisions.TaperExperimentFilter{SwarmID: f.id})
	noErr(t, err, "ListTaperTrials")
	wantEq(t, len(trials), 1, "expected 1 finalized trial")
	wantPostSwitchCost := estimateTaperSegmentCostUSD(2, 10_000, 0, 2_000, 2_000, 0, 3)
	wantTotalCost := wantPreSwitchCost + wantPostSwitchCost
	wantTrue(t, math.Abs(trials[0].CostEstimateUSD-wantTotalCost) < 1e-9,
		"final trial CostEstimateUSD = %.8f, want %.8f (rank4 pre=%.8f + rank2 post=%.8f)",
		trials[0].CostEstimateUSD, wantTotalCost, wantPreSwitchCost, wantPostSwitchCost)
}

func TestCostTruth_ExperimentIDArmSaltingAndBackcompat(t *testing.T) {
	// 1. Legacy AssignExperimentArm stays bit-for-bit identical to v1 unsalted SHA-256 and empty-expID wrapper.
	for i := 0; i < 300; i++ {
		unitKey := "  swm-salt:task-" + strconv.Itoa(i) + "  "
		sum := sha256.Sum256([]byte(taperArmDomainPrefix + strings.TrimSpace(unitKey)))
		wantBucket := int(binary.BigEndian.Uint64(sum[:8]) % 100)
		wantArm := TaperArmControl
		if wantBucket < 50 {
			wantArm = TaperArmTreatment
		}

		gotArm, gotBucket := AssignExperimentArm(unitKey, 50)
		wantEq(t, gotBucket, wantBucket, "AssignExperimentArm legacy v1 bucket")
		wantEq(t, gotArm, wantArm, "AssignExperimentArm legacy v1 arm")

		emptyArm, emptyBucket := AssignExperimentArmForExperiment("", unitKey, 50)
		wantEq(t, emptyBucket, wantBucket, "empty experimentID matches legacy bucket")
		wantEq(t, emptyArm, wantArm, "empty experimentID matches legacy arm")
	}

	// 2. Distinct ExperimentID salts produce independent buckets and arm assignments.
	const n = 1000
	sameBucketAB := 0
	sameBucketALegacy := 0
	sameArmAB := 0
	for i := 0; i < n; i++ {
		uk := "swm-2026:task-" + strconv.Itoa(i)
		armLeg, bLeg := AssignExperimentArm(uk, 50)
		armA, bA := AssignExperimentArmForExperiment("exp-alpha-v1", uk, 50)
		armB, bB := AssignExperimentArmForExperiment("exp-beta-v2", uk, 50)
		armA2, bA2 := AssignExperimentArmForExperiment("  exp-alpha-v1 ", uk, 50)
		wantEq(t, armA, armA2, "salted arm deterministic and trimmed")
		wantEq(t, bA, bA2, "salted bucket deterministic and trimmed")
		wantTrue(t, bA >= 0 && bA < 100 && bB >= 0 && bB < 100, "buckets in [0,100)")
		_ = armLeg
		if bA == bB {
			sameBucketAB++
		}
		if bA == bLeg {
			sameBucketALegacy++
		}
		if armA == armB {
			sameArmAB++
		}
	}
	wantTrue(t, sameBucketAB < 50, "distinct ExperimentID salts must yield independent buckets (same=%d/%d)", sameBucketAB, n)
	wantTrue(t, sameBucketALegacy < 50, "salted ExperimentID must differ from legacy unsalted buckets (same=%d/%d)", sameBucketALegacy, n)
	wantTrue(t, sameArmAB >= 400 && sameArmAB <= 600, "distinct ExperimentID arms should agree ~50%% independently (got %d/%d)", sameArmAB, n)

	// 3. Verify model_taper.go consults the trial's ExperimentID for arm assignment.
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	h, _, _ := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-salt", "Experiment Salt", "Verify trial ExperimentID drives arm", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeAB
			p.TreatmentPct = 50
			p.StartRoutingEnabled = true
		})
	})
	w1 := spawnTaperable(f, "w1", "pro-next")

	// Find a task name whose arm differs between expCtrl ("exp-salt-a") and expTreat ("exp-salt-b").
	var splitTask string
	for i := 0; i < 500; i++ {
		cand := "t_salt_" + strconv.Itoa(i)
		uk := f.id + ":" + cand
		a, _ := AssignExperimentArmForExperiment("exp-salt-a", uk, 50)
		b, _ := AssignExperimentArmForExperiment("exp-salt-b", uk, 50)
		if a == TaperArmControl && b == TaperArmTreatment {
			splitTask = cand
			break
		}
	}
	wantTrue(t, splitTask != "", "expected task with divergent arms across distinct ExperimentIDs")
	f.task(splitTask, "Divergent arm task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"salt/a.go"} })

	key := taperTaskKey{swarmID: f.id, taskName: splitTask}
	h.mgr.dynamicModel.mu.Lock()
	h.mgr.dynamicModel.trials[key] = &taperTrialState{SwarmID: f.id, TaskName: splitTask, ExperimentID: "exp-salt-a"}
	h.mgr.dynamicModel.mu.Unlock()
	prepCtrl, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, splitTask, w1.Name)
	noErr(t, err, "EvaluateTaskStart exp-salt-a")
	wantTrue(t, prepCtrl != nil && prepCtrl.ExperimentID == "exp-salt-a" && prepCtrl.Arm == TaperArmControl && !prepCtrl.ShouldSwitch,
		"expected control arm for exp-salt-a, got %+v", prepCtrl)

	h.mgr.dynamicModel.mu.Lock()
	h.mgr.dynamicModel.trials[key] = &taperTrialState{SwarmID: f.id, TaskName: splitTask, ExperimentID: "exp-salt-b"}
	h.mgr.dynamicModel.mu.Unlock()
	prepTreat, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, splitTask, w1.Name)
	noErr(t, err, "EvaluateTaskStart exp-salt-b")
	wantTrue(t, prepTreat != nil && prepTreat.ExperimentID == "exp-salt-b" && prepTreat.Arm == TaperArmTreatment && prepTreat.ShouldSwitch,
		"expected treatment arm for exp-salt-b, got %+v", prepTreat)
}

func TestCostTruth_GraphSplitHintWording(t *testing.T) {
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("reasoning_high", 0.90, 2, 2.0)
			}
			return makeModelTaperResp("keep", 0.90, true, 3)
		},
	}
	h, tls, _ := newTaperTestHarness(t, tr)
	f := h.initSwarm("conv-coord-split-word", "Graph Split Hint Wording", "Verify graph_split_hint never instructs splitting an Active task", func(r *InitSwarmRequest) {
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
	w1 := spawnParked(f, "w1", RoleWorker, "pro-next")
	spawnParked(f, "v1", RoleVerifier, "opus-high")
	f.task("t_active_hint", "Oversized active task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"a.go", "b.go", "c.go", "d.go"}
	})
	claimAndWake(f, "t_active_hint", w1.Name)
	seedWatchdogTaperBaseline(t, h, tls, f.id, w1.Name, f.conv(w1.Name), 4)

	for i, step := range []int{6, 8} {
		tls.setSessionState(f.conv(w1.Name), lsclient.SessionState{
			Status:       "CASCADE_RUN_STATUS_RUNNING",
			StepCount:    step,
			RecentErrors: 3,
			LastError:    "persistent failure",
			Usage:        &lsclient.TokenUsage{ModelCalls: 3 + i},
		})
		_, _, err := h.mgr.dynamicModel.MaybeEvaluateMidTaskTaper(h.ctx, f.id, "t_active_hint", w1.Name)
		noErr(t, err, "still_hard pass")
	}

	unreadFalse := false
	board, bErr := f.mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		UnreadOnly:   &unreadFalse,
		Kinds:        []string{BoardKindSystem},
	})
	noErr(t, bErr, "ReadBoardWithOptions graph_split_hint")

	var found *BoardEntry
	for i := range board.Entries {
		e := board.Entries[i]
		if e.Action == "graph_split_hint" && e.TaskName == "t_active_hint" {
			found = &e
			break
		}
	}
	wantTrue(t, found != nil, "expected graph_split_hint board entry")
	wantEq(t, found.Channel, DefaultChannelHazards, "graph_split_hint channel")
	wantEq(t, found.Meta["silent"], "true", "graph_split_hint silent meta")
	lower := strings.ToLower(found.Text)
	wantTrue(t, !strings.Contains(lower, "nex_task_mutate"),
		"graph_split_hint on Active task must NOT instruct calling nex_task_mutate: %q", found.Text)
	wantTrue(t, strings.Contains(lower, "active task cannot be split"),
		"graph_split_hint must clarify active task cannot be split: %q", found.Text)
	wantTrue(t, strings.Contains(lower, "complete") && strings.Contains(lower, "renegotiate") && strings.Contains(lower, "inactive"),
		"graph_split_hint must advise completing, renegotiating, or waiting until inactive: %q", found.Text)
}

func TestCostTruth_MemberActualTransportAndAutoLocalFallback(t *testing.T) {
	// 1. Verify MemberRecord pointer-before-scalar layout and JSON round-trip for new fields.
	rt := reflect.TypeOf(model.MemberRecord{})
	scalarStart, ok := rt.FieldByName("AnnealBlockedGen")
	wantTrue(t, ok, "AnnealBlockedGen must anchor scalar tail")
	atField, atOK := rt.FieldByName("ActualTransport")
	wantTrue(t, atOK && atField.Offset+atField.Type.Size() <= scalarStart.Offset,
		"ActualTransport must sit in pointer/string prefix before scalar tail")
	tfField, tfOK := rt.FieldByName("TransportFallback")
	ff3pField, ffOK := rt.FieldByName("FallbackFrom3P")
	wantTrue(t, tfOK && ffOK && tfField.Offset >= ff3pField.Offset,
		"TransportFallback must sit in bool block of scalar tail")

	sample := model.MemberRecord{
		Name:              "w-json",
		Role:              RoleWorker,
		Transport:         TransportLocal,
		ActualTransport:   TransportLocal,
		TransportFallback: true,
	}
	raw, err := json.Marshal(sample)
	noErr(t, err, "marshal MemberRecord")
	var wire map[string]any
	noErr(t, json.Unmarshal(raw, &wire), "unmarshal raw map")
	wantEq(t, wire["actual_transport"], TransportLocal, "actual_transport json tag")
	wantEq(t, wire["transport_fallback"], true, "transport_fallback json tag")
	var decoded model.MemberRecord
	noErr(t, json.Unmarshal(raw, &decoded), "unmarshal MemberRecord")
	wantEq(t, decoded.ActualTransport, TransportLocal, "round-trip ActualTransport")
	wantEq(t, decoded.TransportFallback, true, "round-trip TransportFallback")

	emptyRaw, err := json.Marshal(model.MemberRecord{Name: "w-empty"})
	noErr(t, err, "marshal empty MemberRecord")
	var emptyWire map[string]any
	noErr(t, json.Unmarshal(emptyRaw, &emptyWire), "unmarshal empty map")
	_, hasAT := emptyWire["actual_transport"]
	_, hasTF := emptyWire["transport_fallback"]
	wantTrue(t, !hasAT && !hasTF, "omitempty must omit empty actual_transport and false transport_fallback")

	// 2. Verify ActualTransport and TransportFallback across enrollment paths.
	f := newTestHarness(t).initSwarm("conv-coord-transport", "Transport Truth", "Record ActualTransport and TransportFallback")

	// Explicit local -> ActualTransport=local, TransportFallback=false.
	wLocal := f.spawn("w-local", RoleWorker, "pro", func(r *SpawnMemberRequest) {
		r.Transport = TransportLocal
	})
	wantEq(t, wLocal.ActualTransport, TransportLocal, "explicit local ActualTransport")
	wantEq(t, wLocal.TransportFallback, false, "explicit local TransportFallback")

	// Explicit exec -> ActualTransport=exec, TransportFallback=false.
	wExec := f.spawn("w-exec", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Transport = TransportExec
		r.QuotaClass = QuotaClassZeroToken
	})
	wantEq(t, wExec.ActualTransport, TransportExec, "explicit exec ActualTransport")
	wantEq(t, wExec.TransportFallback, false, "explicit exec TransportFallback")

	// Successful auto -> remote Comlink peer -> ActualTransport=comlink, TransportFallback=false.
	fed := &cl1AutoSelectFed{selectedPeer: "peer-healthy", selectedOK: true}
	f.mgr.SetFederationDispatcher(fed)
	wRemote := f.spawn("w-remote", RoleWorker, "pro", func(r *SpawnMemberRequest) {
		r.Transport = TransportAuto
	})
	wantEq(t, wRemote.Transport, TransportComlink, "remote Transport")
	wantEq(t, wRemote.ActualTransport, TransportComlink, "remote ActualTransport")
	wantEq(t, wRemote.TransportFallback, false, "remote TransportFallback")
	fed.mu.Lock()
	wantTrue(t, len(fed.registeredMembers) == 1 && fed.registeredMembers[0].ActualTransport == TransportComlink,
		"RegisterRemoteMember payload should carry ActualTransport=comlink")
	fed.mu.Unlock()

	// Auto -> silent local fallback when RegisterRemoteMember fails (~member_enrollment.go:807-813).
	fed.mu.Lock()
	fed.selectedPeer = "peer-unreachable"
	fed.selectedOK = true
	fed.registerErr = errors.New("dial timeout")
	fed.mu.Unlock()
	wFallback := f.spawn("w-auto-fallback", RoleWorker, "pro", func(r *SpawnMemberRequest) {
		r.Transport = TransportAuto
	})
	wantEq(t, wFallback.Transport, TransportLocal, "auto->local fallback Transport")
	wantEq(t, wFallback.ActualTransport, TransportLocal, "auto->local fallback ActualTransport")
	wantEq(t, wFallback.TransportFallback, true, "auto->local fallback must set TransportFallback=true")
	wantEq(t, wFallback.ComlinkPeer, "", "auto->local fallback clears ComlinkPeer")

	// Profile selector intentionally choosing local host -> ActualTransport=local, TransportFallback=false.
	f.mgr.SetFederationDispatcher(&cl1ProfileSelectFed{
		profileSel: RemoteHostProfileSelection{
			Local:  true,
			Peer:   "local",
			Score:  1050,
			Reason: "selected_local_host",
		},
	})
	wChosenLocal := f.spawn("w-chosen-local", RoleWorker, "pro", func(r *SpawnMemberRequest) {
		r.Transport = TransportAuto
	})
	wantEq(t, wChosenLocal.ActualTransport, TransportLocal, "intentional local ActualTransport")
	wantEq(t, wChosenLocal.TransportFallback, false, "intentional local selection must keep TransportFallback=false")

	// Verify persisted snapshot preserves ActualTransport and TransportFallback.
	snap := f.state()
	wantEq(t, snap.Members["w-auto-fallback"].ActualTransport, TransportLocal, "snapshot ActualTransport")
	wantEq(t, snap.Members["w-auto-fallback"].TransportFallback, true, "snapshot TransportFallback")
	wantEq(t, snap.Members["w-remote"].ActualTransport, TransportComlink, "snapshot remote ActualTransport")
	wantEq(t, snap.Members["w-remote"].TransportFallback, false, "snapshot remote TransportFallback")
}
