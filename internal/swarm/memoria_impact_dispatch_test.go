package swarm

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/impact"
	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/taskflow"
)

func makeEligCand(idx int, rank int64, bonus float64) taskflow.F5DispatchWorkerIn {
	return taskflow.F5DispatchWorkerIn{
		OrigIdx:         int64(idx),
		PfxLen:          -1,
		Score:           10,
		Rank:            rank,
		MemBonus:        bonus,
		LexRank:         int64(idx),
		IsWaitingUnbusy: true,
		HasCaps:         true,
		GuideAllowed:    true,
		PfxOk:           true,
		ObligationOk:    true,
		LowCostEligible: rank <= 2,
	}
}

func makeDW(name string) *dispatchWorker {
	return &dispatchWorker{mem: &MemberRecord{Name: name}}
}

func TestA2_ClassifyDispatchImpactCases(t *testing.T) {
	scored := impact.DispatchStatus{Scored: true}
	scores := map[string]int{"MODEL_A": 5, "MODEL_B": 2}

	t.Run("missing_scores_uses_a3_status", func(t *testing.T) {
		st := impact.DispatchStatus{Scored: false, Disposition: impact.DispositionAbstained, Reason: impact.ReasonMissingPin}
		disp, reason, replayed := classifyDispatchImpact(st, nil, nil, nil, 0, false, false, false, -1, -1)
		if disp != impact.DispositionAbstained || reason != impact.ReasonMissingPin || replayed {
			t.Fatalf("got (%v, %v, %t), want (abstained, missing_pin, false)", disp, reason, replayed)
		}
	})

	t.Run("same_winner_despite_bonus", func(t *testing.T) {
		// Lower rank (1 < 2) wins even though worker 1 has higher MemBonus (5 > 2).
		cands := []taskflow.F5DispatchWorkerIn{makeEligCand(0, 1, 2), makeEligCand(1, 2, 5)}
		dws := []*dispatchWorker{makeDW("w1"), makeDW("w2")}
		orig := slices.Clone(cands)
		prod, _ := selectDispatchWithFari(cands, false)
		disp, reason, replayed := classifyDispatchImpact(scored, scores, cands, dws, 2, false, false, false, prod, prod)
		if prod != 0 || disp != impact.DispositionSame || reason != impact.ReasonNoEffect || !replayed {
			t.Fatalf("got prod=%d (%v, %v, %t), want 0 (same, no_effect, true)", prod, disp, reason, replayed)
		}
		if !slices.Equal(cands, orig) {
			t.Fatalf("classifyDispatchImpact mutated input f5Cands")
		}
	})

	t.Run("different_winner_from_bonus", func(t *testing.T) {
		// Equal rank/score/pfx; bonus pushes w2 (idx 1) ahead of w1 (idx 0, lower LexRank).
		cands := []taskflow.F5DispatchWorkerIn{makeEligCand(0, 2, 2), makeEligCand(1, 2, 5)}
		dws := []*dispatchWorker{makeDW("w1"), makeDW("w2")}
		prod, _ := selectDispatchWithFari(cands, false)
		disp, reason, replayed := classifyDispatchImpact(scored, scores, cands, dws, 2, false, false, false, prod, prod)
		if prod != 1 || disp != impact.DispositionChanged || reason != impact.ReasonDifferent || !replayed {
			t.Fatalf("got prod=%d (%v, %v, %t), want 1 (changed, different, true)", prod, disp, reason, replayed)
		}
	})

	t.Run("duplicate_worker_at_multiple_indices", func(t *testing.T) {
		// Only one distinct eligible worker -> skipped without replay.
		candsOne := []taskflow.F5DispatchWorkerIn{makeEligCand(0, 2, 1), makeEligCand(1, 2, 5)}
		dwsOne := []*dispatchWorker{makeDW("w1"), makeDW("w1")}
		disp, reason, replayed := classifyDispatchImpact(scored, scores, candsOne, dwsOne, 2, false, false, false, 1, 1)
		if disp != impact.DispositionSkipped || reason != impact.ReasonIneligible || replayed {
			t.Fatalf("dup-only got (%v, %v, %t), want (skipped, ineligible, false)", disp, reason, replayed)
		}

		// Two distinct workers, but w1 appears at idx 0 (bonus 1) and idx 2 (bonus 5).
		// Production picks idx 2 (w1); baseline picks idx 0 (w1). Same worker identity -> same!
		cands := []taskflow.F5DispatchWorkerIn{makeEligCand(0, 2, 1), makeEligCand(1, 2, 2), makeEligCand(2, 2, 5)}
		dws := []*dispatchWorker{makeDW("w1"), makeDW("w2"), makeDW("w1")}
		prod, _ := selectDispatchWithFari(cands, false)
		disp, reason, replayed = classifyDispatchImpact(scored, scores, cands, dws, 3, false, false, false, prod, prod)
		if prod != 2 || disp != impact.DispositionSame || reason != impact.ReasonNoEffect || !replayed {
			t.Fatalf("dup-same-winner got prod=%d (%v, %v, %t), want 2 (same, no_effect, true)", prod, disp, reason, replayed)
		}
	})

	t.Run("empty_placeholder_and_single_worker", func(t *testing.T) {
		placeholder := taskflow.F5DispatchWorkerIn{OrigIdx: 0, IsWaitingUnbusy: true, GuideAllowed: true, PfxOk: true, ObligationOk: true}
		cands := []taskflow.F5DispatchWorkerIn{placeholder, makeEligCand(1, 2, 5)}
		dws := []*dispatchWorker{nil, makeDW("w1")}
		disp, reason, replayed := classifyDispatchImpact(scored, scores, cands, dws, 2, false, false, false, 1, 1)
		if disp != impact.DispositionSkipped || reason != impact.ReasonIneligible || replayed {
			t.Fatalf("placeholder+single got (%v, %v, %t), want (skipped, ineligible, false)", disp, reason, replayed)
		}

		// Empty bonus vector & equal non-zero bonus -> no extra replay.
		c2 := []taskflow.F5DispatchWorkerIn{makeEligCand(0, 2, 0), makeEligCand(1, 2, 0)}
		d2 := []*dispatchWorker{makeDW("w1"), makeDW("w2")}
		disp, reason, replayed = classifyDispatchImpact(scored, nil, c2, d2, 2, false, false, false, 0, 0)
		if disp != impact.DispositionSame || reason != impact.ReasonNoEffect || replayed {
			t.Fatalf("empty bonus got (%v, %v, %t), want (same, no_effect, false)", disp, reason, replayed)
		}
		cEq := []taskflow.F5DispatchWorkerIn{makeEligCand(0, 2, 3), makeEligCand(1, 2, 3)}
		disp, reason, replayed = classifyDispatchImpact(scored, scores, cEq, d2, 2, false, false, false, 0, 0)
		if disp != impact.DispositionSame || reason != impact.ReasonNoEffect || replayed {
			t.Fatalf("equal bonus got (%v, %v, %t), want (same, no_effect, false)", disp, reason, replayed)
		}
	})

	t.Run("blocked_candidate_and_strict_guard", func(t *testing.T) {
		blocked := makeEligCand(0, 2, 10)
		blocked.ObligationOk = false
		// Single eligible worker + blocked higher-bonus candidate -> guarded without replay.
		cands := []taskflow.F5DispatchWorkerIn{blocked, makeEligCand(1, 2, 2)}
		dws := []*dispatchWorker{makeDW("w_blk"), makeDW("w1")}
		disp, reason, replayed := classifyDispatchImpact(scored, scores, cands, dws, 2, false, false, false, 1, 1)
		if disp != impact.DispositionGuarded || reason != impact.ReasonGuard || replayed {
			t.Fatalf("strict guard got (%v, %v, %t), want (guarded, guard, false)", disp, reason, replayed)
		}

		// All blocked -> guarded without replay.
		b2 := makeEligCand(1, 2, 2)
		b2.RankBlocked = true
		disp, reason, replayed = classifyDispatchImpact(scored, scores, []taskflow.F5DispatchWorkerIn{blocked, b2}, dws, 2, false, false, false, -1, -1)
		if disp != impact.DispositionGuarded || reason != impact.ReasonGuard || replayed {
			t.Fatalf("all blocked got (%v, %v, %t), want (guarded, guard, false)", disp, reason, replayed)
		}

		// Blocked candidate alongside two eligible workers -> replays the two eligible workers cleanly.
		c3 := []taskflow.F5DispatchWorkerIn{blocked, makeEligCand(1, 2, 1), makeEligCand(2, 2, 4)}
		d3 := []*dispatchWorker{makeDW("w_blk"), makeDW("w1"), makeDW("w2")}
		prod, _ := selectDispatchWithFari(c3, false)
		disp, reason, replayed = classifyDispatchImpact(scored, scores, c3, d3, 3, false, false, false, prod, prod)
		if prod != 2 || disp != impact.DispositionChanged || reason != impact.ReasonDifferent || !replayed {
			t.Fatalf("blocked+two got prod=%d (%v, %v, %t), want 2 (changed, different, true)", prod, disp, reason, replayed)
		}
	})

	t.Run("over_512_cap_and_cap_plus_1", func(t *testing.T) {
		build := func(n int) ([]taskflow.F5DispatchWorkerIn, []*dispatchWorker) {
			cands := make([]taskflow.F5DispatchWorkerIn, n)
			dws := make([]*dispatchWorker, n)
			for i := range n {
				cands[i] = makeEligCand(i, 2, 1)
				dws[i] = makeDW(fmt.Sprintf("w%d", i))
			}
			cands[n-1].MemBonus = 9 // winner in second 512-chunk
			return cands, dws
		}

		c600, d600 := build(600)
		prod, _ := selectDispatchWithFari(c600, false)
		disp, reason, replayed := classifyDispatchImpact(scored, scores, c600, d600, 600, false, false, false, prod, prod)
		if prod != 599 || disp != impact.DispositionChanged || reason != impact.ReasonDifferent || !replayed {
			t.Fatalf("600 cands got prod=%d (%v, %v, %t), want 599 (changed, different, true)", prod, disp, reason, replayed)
		}

		c1024, d1024 := build(1024)
		prod, _ = selectDispatchWithFari(c1024, false)
		disp, reason, replayed = classifyDispatchImpact(scored, scores, c1024, d1024, 1024, false, false, false, prod, prod)
		if prod != 1023 || disp != impact.DispositionChanged || reason != impact.ReasonDifferent || !replayed {
			t.Fatalf("1024 cands got prod=%d (%v, %v, %t), want 1023 (changed, different, true)", prod, disp, reason, replayed)
		}

		c1025, d1025 := build(1025)
		disp, reason, replayed = classifyDispatchImpact(scored, scores, c1025, d1025, 1025, false, false, false, 1024, 1024)
		if disp != impact.DispositionUnknown || reason != impact.ReasonUnavailable || replayed {
			t.Fatalf("1025 cands got (%v, %v, %t), want (unknown, unavailable, false)", disp, reason, replayed)
		}
	})

	t.Run("two_stage_fallback_and_asymmetric_steal", func(t *testing.T) {
		// Both stages enter fallback: stage 1 blocked, stage 2 picks w2 (idx 3) with bonus vs w1 (idx 2) without.
		b0 := makeEligCand(0, 2, 1)
		b0.PathBlocked = true
		b1 := makeEligCand(1, 2, 5)
		b1.PathBlocked = true
		s2a := makeEligCand(2, 2, 1)
		s2a.PfxLen = -2
		s2b := makeEligCand(3, 2, 5)
		s2b.PfxLen = -2
		cands := []taskflow.F5DispatchWorkerIn{b0, b1, s2a, s2b}
		dws := []*dispatchWorker{makeDW("b0"), makeDW("b1"), makeDW("w1"), makeDW("w2")}
		p1, _ := selectDispatchWithFari(cands[:2], false)
		p2, _ := selectDispatchWithFari(cands, false)
		disp, reason, replayed := classifyDispatchImpact(scored, scores, cands, dws, 2, true, true, false, p1, p2)
		if p1 >= 0 || p2 != 3 || disp != impact.DispositionChanged || reason != impact.ReasonDifferent || !replayed {
			t.Fatalf("two-stage fallback got p1=%d p2=%d (%v, %v, %t), want -1/3 (changed, different, true)", p1, p2, disp, reason, replayed)
		}

		// Asymmetric steal: production stayed in stage 1 (stage2Built=false), baseline returned -1 on stealable task.
		disp, reason, needS2 := resolveDispatchImpactOutcome(0, 0, -1, true, false, dws[:2], -2)
		if disp != impact.DispositionUnknown || reason != impact.ReasonUnavailable || needS2 {
			t.Fatalf("asymmetric steal got (%v, %v, needS2=%t), want (unknown, unavailable, false)", disp, reason, needS2)
		}
	})
}

func TestA2_DispatchParityOnVsOff(t *testing.T) {
	run := func(attach bool) (assignee string, wakes int, rejErr string, rep impact.Report) {
		h := newTestHarness(t, withTiming(40*time.Millisecond, 10*time.Millisecond))
		var rec *impact.Recorder
		if attach {
			rec = impact.New(time.Unix(1700000000, 0).UTC())
			h.mgr.SetImpactRecorder(rec)
		}
		store := h.mgr.ensureMemroutingStore()
		if store == nil {
			t.Skip("benchmark env disabled memrouting")
		}
		for range 12 {
			store.observeOutcome("", "tier:standard:rw", "MODEL_GEMINI_PRO", "", true)
			store.observeOutcome("", "tier:standard:rw", "MODEL_CLAUDE_OPUS_HIGH", "", false)
		}
		store.sealIfDirty()

		f := h.initSwarm("conv-a2-parity", "Feature Dispatch Parity", "Compare instrumented vs uninstrumented dispatch", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		f.spawn("w_opus", RoleWorker, "opus", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.spawn("w_gem", RoleWorker, "gemini-pro", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.task("t_match", "Standard task", func(r *CreateTaskRequest) { r.CostTier = CostTierStandard })
		f.task("t_nomatch", "Missing cap task", func(r *CreateTaskRequest) { r.CapabilityTags = []string{"nonexistent-cap"} })

		ls, err := h.mgr.getLiveShallow(f.id)
		noErr(t, err, "getLiveShallow")
		ls.mu.Lock()
		wk := h.mgr.autoDispatchUnlockedLocked(ls, true)
		ls.mu.Unlock()

		st := f.state()
		assignee = st.Tasks["t_match"].Assignee
		wakes = len(wk)
		ls.mu.RLock()
		rejErr = ls.readyDispatchErr["t_nomatch"]
		ls.mu.RUnlock()
		if rec != nil {
			rep = rec.Snapshot(time.Unix(1700000010, 0).UTC())
		}
		return assignee, wakes, rejErr, rep
	}

	offAssignee, offWakes, offRej, _ := run(false)
	onAssignee, onWakes, onRej, rep := run(true)

	if onAssignee != offAssignee || onWakes != offWakes || onRej != offRej {
		t.Fatalf("parity mismatch: off=(%q, wakes=%d, rej=%q) on=(%q, wakes=%d, rej=%q)",
			offAssignee, offWakes, offRej, onAssignee, onWakes, onRej)
	}
	if onAssignee == "" {
		t.Fatalf("expected t_match dispatched to a worker")
	}
	var dispRow impact.SurfaceReport
	for _, r := range rep.Surfaces {
		if r.Surface == impact.SurfaceDispatch.String() {
			dispRow = r
		}
	}
	if dispRow.Evaluated != 2 {
		t.Fatalf("expected 2 dispatch evaluations (t_match + t_nomatch), got %+v", dispRow)
	}
}

func benchmarkDispatchImpact(b *testing.B, n int, withImpact bool) {
	cands := make([]taskflow.F5DispatchWorkerIn, n)
	dws := make([]*dispatchWorker, n)
	for i := range n {
		cands[i] = makeEligCand(i, 2, float64(i%2+1))
		dws[i] = makeDW(fmt.Sprintf("w%d", i))
	}
	cands[n-1].MemBonus = 5
	scores := map[string]int{"MODEL_A": 5, "MODEL_B": 1}
	scored := impact.DispatchStatus{Scored: true}
	var rec *impact.Recorder
	if withImpact {
		rec = impact.New(time.Unix(1700000000, 0).UTC())
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		prod, _ := selectDispatchWithFari(cands, false)
		if rec != nil {
			disp, reason, _ := classifyDispatchImpact(scored, scores, cands, dws, n, false, false, false, prod, prod)
			rec.Record(impact.SurfaceDispatch, disp, reason)
		}
	}
}

func BenchmarkDispatchImpact_8_Off(b *testing.B)   { benchmarkDispatchImpact(b, 8, false) }
func BenchmarkDispatchImpact_8_On(b *testing.B)    { benchmarkDispatchImpact(b, 8, true) }
func BenchmarkDispatchImpact_64_Off(b *testing.B)  { benchmarkDispatchImpact(b, 64, false) }
func BenchmarkDispatchImpact_64_On(b *testing.B)   { benchmarkDispatchImpact(b, 64, true) }
func BenchmarkDispatchImpact_512_Off(b *testing.B) { benchmarkDispatchImpact(b, 512, false) }
func BenchmarkDispatchImpact_512_On(b *testing.B)  { benchmarkDispatchImpact(b, 512, true) }
