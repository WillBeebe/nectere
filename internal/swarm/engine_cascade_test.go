package swarm

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func fullCascadeTestCatalog(threePPct float64, threePDisabled bool) []lsclient.ModelInfo {
	now := time.Now()
	models := makeCatalogWith(now, map[string]float64{
		synthBucketFlashNext: 95, synthBucketProNext: 60, synthBucketBetaWTU: 70, synthBucket3P: threePPct,
	})
	for i := range models {
		if models[i].BucketID == synthBucket3P {
			models[i].Disabled = threePDisabled
		}
	}
	return models
}

func makeReal429Error(t *testing.T) error {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"rate limited"}`))
	}))
	defer srv.Close()
	err := lsclient.New(srv.URL, "test-csrf").SendUserCascadeMessage(context.Background(), lsclient.SendMessageParams{CascadeID: "conv-429-probe", Prompt: "probe"})
	if err == nil || !lsclient.IsRateLimitErr(err) {
		t.Fatalf("expected 429 error satisfying IsRateLimitErr, got %v", err)
	}
	return err
}

type rateLimitFakeLS struct {
	*testFakeLS
	rlMu         sync.Mutex
	sendErrCount map[string]int
	sendErr      error
}

func newRateLimitFakeLS(err429 error) *rateLimitFakeLS {
	return &rateLimitFakeLS{testFakeLS: newTestFakeLS(), sendErrCount: make(map[string]int), sendErr: err429}
}

func (r *rateLimitFakeLS) failSendWith429(convID string, times int) {
	r.rlMu.Lock()
	r.sendErrCount[convID] = times
	r.rlMu.Unlock()
}

func (r *rateLimitFakeLS) SendUserCascadeMessage(ctx context.Context, p lsclient.SendMessageParams) error {
	r.rlMu.Lock()
	if r.sendErrCount[p.CascadeID] > 0 {
		r.sendErrCount[p.CascadeID]--
		err := r.sendErr
		r.rlMu.Unlock()
		return err
	}
	r.rlMu.Unlock()
	return r.testFakeLS.SendUserCascadeMessage(ctx, p)
}

func newCascadeMgr(t *testing.T, ls lsclient.API) *Manager {
	t.Helper()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	noErr(t, err, "NewManager")
	t.Cleanup(mgr.Close)
	mgr.SetCongestionLoaderForTests(nil)
	return mgr
}

func newCascadeHarness(t *testing.T, opts ...harnessOpt) *testHarness {
	t.Helper()
	h := newTestHarness(t, append([]harnessOpt{withTiming(20*time.Millisecond, 10*time.Millisecond)}, opts...)...)
	h.mgr.SetCongestionLoaderForTests(nil)
	return h
}

func mkInfo(label, enum string, quotaPct float64) lsclient.ModelInfo {
	return lsclient.ModelInfo{Label: label, ModelEnum: enum, QuotaKnown: quotaPct >= 0, QuotaPct: quotaPct}
}

func spawnParked(f *swarmFixture, name, role, model string, mod ...func(*SpawnMemberRequest)) *MemberRecord {
	f.t.Helper()
	return f.spawn(name, role, model, append([]func(*SpawnMemberRequest){func(r *SpawnMemberRequest) { r.StartParked = true }}, mod...)...)
}

func expectSysEntry(t *testing.T, f *swarmFixture, action string, match func(BoardEntry) bool, msg string) {
	t.Helper()
	unreadFalse := false
	board, err := f.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: f.coordConv, UnreadOnly: &unreadFalse, Kinds: []string{BoardKindSystem}})
	noErr(t, err, "ReadBoardWithOptions", action)
	wantTrue(t, slices.ContainsFunc(board.Entries, func(e BoardEntry) bool { return e.Action == action && match(e) }), "%s", msg)
}

func TestCascadeEngine_3PExhaustedVerifierFallbackAndAutoRestore(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t)
	h.ls.setModels(fullCascadeTestCatalog(1.5, false))

	wantTrue(t, h.mgr.BucketController() != nil, "expected non-nil BucketController()")
	enriched, err := h.mgr.EnrichedModels(h.ctx)
	wantTrue(t, err == nil && len(enriched) > 0, "EnrichedModels failed: len=%d err=%v", len(enriched), err)
	_ = h.mgr.CongestionSnapshot()

	f := h.initSwarm("conv-coord-3p", "3P Fallback & Restore", "3P->Google fallback and auto-restore", func(r *InitSwarmRequest) {
		r.DefaultWitnessStrategy, r.DefaultWitnessCount = "cross_family", 2
	})
	spawnParked(f, "w-alpha", RoleWorker, "alpha-high")
	vOpus := spawnParked(f, "ver-opus", RoleVerifier, "opus-high")
	if vOpus.ModelFamily != "google" || !vOpus.FallbackFrom3P || vOpus.OriginalModel != "opus-high" || InferModelCheckpoint(vOpus.ModelLabel, vOpus.ModelEnum, vOpus.ModelRequested) == "alpha" || vOpus.BucketID == "" {
		t.Fatalf("unexpected 3P-exhausted ver-opus fallback: %+v", vOpus)
	}
	if vGoogle := spawnParked(f, "ver-google", RoleVerifier, "auto"); vGoogle.ModelFamily != "google" {
		t.Fatalf("expected ver-google family=google, got %q", vGoogle.ModelFamily)
	}
	expectSysEntry(t, f, "model_cascaded", func(e BoardEntry) bool { return strings.Contains(e.Text, "workers ∩ reviewers") }, "expected model_cascaded board note citing workers ∩ reviewers = ∅")

	h.ls.setModels(fullCascadeTestCatalog(50.0, false))
	h.mgr.triggerDeferredDispatches(h.ctx)
	if r := f.state().Members["ver-opus"]; r == nil || r.FallbackFrom3P || r.ModelFamily != "anthropic" || r.ModelEnum != synthCodeOpusHigh || r.BucketID != synthBucket3P || r.LastModelSwitchAt.IsZero() {
		t.Fatalf("expected ver-opus auto-restored to opus-high, got %+v", r)
	}
	expectSysEntry(t, f, "model_switched", func(e BoardEntry) bool {
		return e.Meta["silent"] == "true" && strings.Contains(e.Text, "Auto-restored @ver-opus")
	}, "expected silent model_switched board entry for auto-restore")
}

func TestCascadeEngine_RequireStrictCrossFamilyPreventsSilentFallback(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t)
	h.ls.setModels(fullCascadeTestCatalog(1.0, false))

	f := h.initSwarm("conv-coord-strict", "Strict Cross-Family", "Refuse silent fallback", func(r *InitSwarmRequest) {
		r.DefaultWitnessStrategy, r.DefaultWitnessCount, r.RequireStrictCrossFamily = "cross_family", 2, true
	})
	wantTrue(t, f.snap.RequireStrictCrossFamily, "expected RequireStrictCrossFamily=true: %+v", f.snap)
	if _, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "ver-strict", Role: RoleVerifier, Model: "opus-high", StartParked: true, Brief: "Strict"}); !errors.Is(err, ErrStrictCrossFamilyExhausted) {
		t.Fatalf("expected ErrStrictCrossFamilyExhausted, got %v", err)
	}
	spawnParked(f, "ver-g", RoleVerifier, "alpha-high")
	spawnParked(f, "w1", RoleWorker, "alpha-high")
	f.task("t_strict", "Strict")
	if _, err := h.mgr.ClaimTask(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_strict", Assignee: "w1"}); err == nil {
		t.Fatal("expected ClaimTask to fail under RequireStrictCrossFamily without healthy Anthropic verifier")
	}
}

func TestCascadeEngine_WorkerDoesNotSpillInto3PVerifierReserve(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t)
	h.ls.setModels(makeCatalogWith(time.Now(), map[string]float64{synthBucketLite: 0, synthBucketFlashNext: 0, synthBucketAlpha: 0, synthBucketProNext: 0, synthBucketBetaWTU: 0, synthBucket3P: 20}))

	f := h.initSwarm("conv-coord-res", "3P Reserve Guard", "Protect 40% verifier reserve", func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(true) })
	if w := spawnParked(f, "w-res", RoleWorker, "alpha-high", func(r *SpawnMemberRequest) { r.AllowSpillover = true }); w.ModelFamily == "anthropic" || w.BucketID == synthBucket3P {
		t.Fatalf("worker must not spill into %s at 20%%: %+v", synthBucket3P, w)
	}
	f.task("t_res", "Deferred")
	h.mgr.triggerDeferredDispatches(h.ctx)
	cur := f.state()
	if cur.Tasks["t_res"].Status != TaskStatusUnclaimed || cur.Members["w-res"].ModelFamily == "anthropic" {
		t.Fatalf("expected t_res deferred and worker off 3p: task=%+v mem=%+v", cur.Tasks["t_res"], cur.Members["w-res"])
	}
	if st, ok := h.mgr.BucketController().Status(synthBucket3P); !ok || !st.VerifierReserveActive || st.InFlight != 0 {
		t.Fatalf("expected %s VerifierReserveActive=true, InFlight=0; got ok=%v st=%+v", synthBucket3P, ok, st)
	}
}

func TestCascadeEngine_ClaimNextReadyEnforcesCostTierRank(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t)
	h.ls.setModels(fullCascadeTestCatalog(80.0, false))
	f := h.initSwarm("conv-coord-rank", "Rank Guard", "Enforce rank")
	wLite := spawnParked(f, "w-lite", RoleWorker, "flash-lite")
	wPro := spawnParked(f, "w-pro", RoleWorker, "pro-next")
	f.tasks(CreateTaskRequest{Name: "t_crit", Purpose: "Critical", CostTier: "critical"}, CreateTaskRequest{Name: "t_triv", Purpose: "Trivial", CostTier: "trivial"})
	if res1, err := h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: wLite.ConversationID}); err != nil || !res1.Claimed || res1.Task.Name != "t_triv" {
		t.Fatalf("w-lite first claim: res=%+v err=%v", res1, err)
	}
	if res2, err := h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: wLite.ConversationID, AllowMultiLease: true}); err != nil || res2.Claimed || !res2.QueueEmpty {
		t.Fatalf("w-lite second claim should be QueueEmpty: res=%+v err=%v", res2, err)
	}
	if res3, err := h.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: wPro.ConversationID}); err != nil || !res3.Claimed || res3.Task.Name != "t_crit" {
		t.Fatalf("w-pro claim t_crit: res=%+v err=%v", res3, err)
	}
}

func TestCascadeEngine_EscalateMemberRespectsMaxRankAndSkipsFrozenRung(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t)
	h.ls.setModels(makeCatalogWith(time.Now(), map[string]float64{synthBucketFlashNext: 0, synthBucketAlpha: 0, synthBucketBetaWTU: 80, synthBucketProNext: 80}))
	f := h.initSwarm("conv-coord-esc", "Escalation Cap", "Skip frozen rung", func(r *InitSwarmRequest) {
		r.AutoEscalate, r.Recursion = boolPtr(true), &RecursionPolicy{MaxCostTierRank: 2}
	})
	w := spawnParked(f, "w-esc", RoleWorker, "flash-lite")
	live := f.live()
	live.mu.Lock()
	lbl1, ok1 := f.mgr.escalateMemberLocked(live, w.Name, "skip frozen", nil)
	memAfter1 := cloneMember(live.aggregate.Member(w.Name))
	_, ok2 := f.mgr.escalateMemberLocked(live, w.Name, "max rank cap", nil)
	live.mu.Unlock()
	if !ok1 || memAfter1.ModelEnum != synthCodeBetaLow || ok2 {
		t.Fatalf("expected step1->%s & step2 blocked: ok1=%v lbl=%q enum=%q ok2=%v", synthCodeBetaLow, ok1, lbl1, memAfter1.ModelEnum, ok2)
	}
}

func TestCascadeEngine_429RecordsBucketAndAIMDDecreaseWithoutSlotLeak(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	rlLS := newRateLimitFakeLS(makeReal429Error(t))
	rlLS.setModels(fullCascadeTestCatalog(80.0, false))
	mgr := newCascadeMgr(t, rlLS)
	mgr.SetTimingForTests(50*time.Millisecond, 10*time.Millisecond)
	h := &testHarness{t: t, ctx: context.Background(), ls: rlLS.testFakeLS, mgr: mgr}
	f := h.initSwarm("conv-coord-429", "429 AIMD", "429 plumbing and spillover", func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) })
	// Pin w-429 onto synthBucketAlpha at spawn; hard-pinned members record 429s
	// and AIMD window decreases without spilling off their pinned bucket.
	w := spawnParked(f, "w-429", RoleWorker, "alpha-high", func(r *SpawnMemberRequest) { r.StrictModelPin = true })
	wantTrue(t, w.ExplicitModelPin && !w.AllowSpillover, "expected hard pin on w-429: %+v", w)
	wantEq(t, w.BucketID, synthBucketAlpha, "BucketID")
	wSoft := spawnParked(f, "w-429-soft", RoleWorker, "alpha-high")
	wantTrue(t, wSoft.AllowSpillover && wSoft.BucketID == synthBucketFlashNext, "expected bare concrete worker model to default to soft spillover: %+v", wSoft)
	f.task("t_429", "429")
	if cr, err := mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: w.ConversationID}); err != nil || !cr.Claimed {
		t.Fatalf("ClaimNextReady: cr=%+v err=%v", cr, err)
	}
	stBefore, ok := mgr.BucketController().Status(synthBucketAlpha)
	wantTrue(t, ok && stBefore.InFlight == 1, "expected InFlight=1, got ok=%v st=%+v", ok, stBefore)
	rlLS.failSendWith429(w.ConversationID, 2)
	mgr.waker.ScheduleEvent(wakeRequest{swarmID: f.id, memberName: w.Name, convID: w.ConversationID, modelEnum: w.ModelEnum, seq: 100, reason: "429 wake #1", urgent: true, commitment: true})
	waitFor(t, 2*time.Second, "Recent429Count >= 1", func() bool { return mgr.BucketController().Recent429Count(synthBucketAlpha) >= 1 })
	mgr.handleMemberRateLimit(f.id, w.Name, w.ModelEnum)
	wantTrue(t, mgr.BucketController().Recent429Count(synthBucketAlpha) >= 2, "Recent429Count want >= 2")
	wantEq(t, f.state().Members[w.Name].BucketID, synthBucketAlpha, "hard-pinned w-429 stays on pinned bucket after >=2 429s")
	f.report(w.Name, "t_429", "done")
	if stAfter, ok := mgr.BucketController().Status(synthBucketAlpha); !ok || stAfter.InFlight != 0 || stAfter.Window >= stBefore.Window {
		t.Fatalf("expected InFlight=0 and decreased window (<%d), got ok=%v st=%+v", stBefore.Window, ok, stAfter)
	}
	// Soft-pinned worker (AllowSpillover=true) still cascades off its bucket on >=2 429s.
	softStartBucket := wSoft.BucketID
	f.task("t_429_soft", "429 soft spillover")
	if cr, err := mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: wSoft.ConversationID}); err != nil || !cr.Claimed {
		t.Fatalf("ClaimNextReady soft: cr=%+v err=%v", cr, err)
	}
	stSoftBefore, ok := mgr.BucketController().Status(softStartBucket)
	wantTrue(t, ok && stSoftBefore.InFlight == 1, "expected soft InFlight=1, got ok=%v st=%+v", ok, stSoftBefore)
	mgr.handleMemberRateLimit(f.id, wSoft.Name, wSoft.ModelEnum)
	mgr.handleMemberRateLimit(f.id, wSoft.Name, wSoft.ModelEnum)
	wantTrue(t, mgr.BucketController().Recent429Count(softStartBucket) >= 2, "soft Recent429Count want >= 2")
	wantTrue(t, f.state().Members[wSoft.Name].BucketID != softStartBucket, "expected >=2 429s to trigger horizontal spillover off %s", softStartBucket)
	f.report(wSoft.Name, "t_429_soft", "done")
	if stSoftAfter, ok := mgr.BucketController().Status(softStartBucket); !ok || stSoftAfter.InFlight != 0 || stSoftAfter.Window >= stSoftBefore.Window {
		t.Fatalf("expected soft InFlight=0 and decreased window (<%d), got ok=%v st=%+v", stSoftBefore.Window, ok, stSoftAfter)
	}
}

func TestCascadeEngine_WTUSoftOffloadAndProOrchestratorDispatch(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv(EnvWTUSoftOffloadPct, "10")
	t.Setenv(EnvCriticalOffloadPct, "3")
	h := newCascadeHarness(t)
	h.ls.setModels(makeCatalogWith(time.Now(), map[string]float64{synthBucketFlashNext: 95, synthBucketProNext: 3, synthBucketBetaWTU: 10, synthBucket3P: 80}))
	enriched, err := h.mgr.EnrichedModels(h.ctx)
	noErr(t, err, "EnrichedModels")
	i := slices.IndexFunc(enriched, func(em EnrichedModelInfo) bool { return em.ModelEnum == synthCodeAlphaXHigh })
	wantTrue(t, i >= 0, "alpha-xhigh not found in EnrichedModels")
	wantEq(t, enriched[i].RoleTag, "complex/critical · call-metered flash trust", "alpha-xhigh RoleTag")
	j := slices.IndexFunc(enriched, func(em EnrichedModelInfo) bool { return em.ModelEnum == synthCodeProNext })
	wantTrue(t, j >= 0, "pro-next not found in EnrichedModels")
	wantEq(t, enriched[j].RoleTag, "complex/critical · primary pro next", "pro-next RoleTag")
	if decWTU, err := ResolveModelWithCascade(h.ctx, h.ls, CascadeRequest{Requested: "beta-xhigh", Role: RoleWorker, AllowSpillover: true, Buckets: h.mgr.BucketController()}); err != nil || decWTU.Operator != "wtu_soft_offload" || decWTU.BucketID != synthBucketFlashNext {
		t.Fatalf("wtu_soft_offload = %+v err=%v", decWTU, err)
	}
	if decOrch, err := ResolveModelWithCascade(h.ctx, h.ls, CascadeRequest{Requested: "pro-next", Role: RoleWorker, AllowSpillover: true, Buckets: h.mgr.BucketController()}); err != nil || decOrch.Operator != "orchestrator_offload" || (decOrch.Resolved.Enum != synthCodeAlphaXHigh && decOrch.Resolved.Enum != synthCodeFlashNext) {
		t.Fatalf("orchestrator_offload = %+v err=%v", decOrch, err)
	}
}
