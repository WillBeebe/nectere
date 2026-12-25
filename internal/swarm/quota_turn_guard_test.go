package swarm

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
)

func TestQuotaTurnGuard_FariSourceSHA256AndDecisions(t *testing.T) {
	fariBytes, err := os.ReadFile("quota_turn_guard.fari")
	noErr(t, err, "read quota_turn_guard.fari")
	sum := sha256.Sum256(fariBytes)
	wantSHA := hex.EncodeToString(sum[:])

	gotSHA := (QuotaTurnGuardPreflightResult{}).SourceSHA256()
	wantEq(t, gotSHA, wantSHA, "quota_turn_guard_gen.go SHA256 must match quota_turn_guard.fari")
	wantEq(t, (QuotaTurnGuardWatchdogResult{}).SourceSHA256(), wantSHA, "watchdog SHA256 matches")

	// pool_exhausted checks.
	exRes, err := QuotaTurnGuardPoolExhausted(QuotaTurnGuardPoolExhaustedInput{
		QuotaKnown: true, RemainingPct: 50, CooldownUntilUnix: 2000, NowUnix: 1500,
	})
	noErr(t, err, "pool_exhausted cooldown active")
	wantTrue(t, exRes.Ruling == "grant" && exRes.Value, "expected cooldown active exhausted=true")

	exExpired, err := QuotaTurnGuardPoolExhausted(QuotaTurnGuardPoolExhaustedInput{
		QuotaKnown: true, RemainingPct: 50, CooldownUntilUnix: 2000, NowUnix: 2000,
	})
	noErr(t, err, "pool_exhausted cooldown expired")
	wantTrue(t, exExpired.Ruling == "grant" && !exExpired.Value, "expected expired cooldown with quota healthy=false")

	exZero, err := QuotaTurnGuardPoolExhausted(QuotaTurnGuardPoolExhaustedInput{
		QuotaKnown: true, RemainingPct: 0, NowUnix: 1500,
	})
	noErr(t, err, "pool_exhausted zero quota")
	wantTrue(t, exZero.Ruling == "grant" && exZero.Value, "expected zero-pct quota exhausted=true")

	// stall_threshold 120s vs 240s at 250000 tokens.
	stSmall, err := QuotaTurnGuardStallThreshold(QuotaTurnGuardStallThresholdInput{ContextTokens: 249999})
	noErr(t, err, "stall_threshold below 250k")
	wantEq(t, stSmall.Value, "120", "context < 250k uses 120s threshold")

	stLarge, err := QuotaTurnGuardStallThreshold(QuotaTurnGuardStallThresholdInput{ContextTokens: 250000})
	noErr(t, err, "stall_threshold at 250k")
	wantEq(t, stLarge.Value, "240", "context >= 250k uses 240s threshold")

	// preflight precedence: same-tier first, then next-tier via allow_spillover, strict_model_pin blocks.
	pfSame, err := QuotaTurnGuardPreflight(QuotaTurnGuardPreflightInput{
		QuotaKnown: true, RemainingPct: 0, NowUnix: 100,
		StrictModelPin: false, AllowSpillover: true,
		HasSameTierHealthy: true, HasNextTierHealthy: true,
	})
	noErr(t, err, "preflight same tier")
	wantEq(t, pfSame.Ruling, "grant", "preflight same tier ruling")
	wantEq(t, pfSame.Value, QuotaGuardActionSwitchPool, "preflight same tier action")
	wantEq(t, pfSame.Reason, "same_tier", "preflight prefers same tier first")

	pfNext, err := QuotaTurnGuardPreflight(QuotaTurnGuardPreflightInput{
		QuotaKnown: true, RemainingPct: 0, NowUnix: 100,
		StrictModelPin: false, AllowSpillover: true,
		HasSameTierHealthy: false, HasNextTierHealthy: true,
	})
	noErr(t, err, "preflight next tier")
	wantEq(t, pfNext.Value, QuotaGuardActionSwitchPool, "preflight next tier action")
	wantEq(t, pfNext.Reason, "next_tier_spillover", "preflight spills to next tier")

	pfNoSpill, err := QuotaTurnGuardPreflight(QuotaTurnGuardPreflightInput{
		QuotaKnown: true, RemainingPct: 0, NowUnix: 100,
		StrictModelPin: false, AllowSpillover: false,
		HasSameTierHealthy: false, HasNextTierHealthy: true,
	})
	noErr(t, err, "preflight disallow spillover")
	wantEq(t, pfNoSpill.Ruling, "escalate", "without allow_spillover, next tier is ineligible")

	pfStrict, err := QuotaTurnGuardPreflight(QuotaTurnGuardPreflightInput{
		QuotaKnown: true, RemainingPct: 0, CooldownUntilUnix: 500, NowUnix: 100,
		StrictModelPin: true, AllowSpillover: true,
		HasSameTierHealthy: true, HasNextTierHealthy: true,
	})
	noErr(t, err, "preflight strict pin")
	wantEq(t, pfStrict.Ruling, "deny", "strict_model_pin denies pool switch")
}

func TestPoolCooldown_ParseResetAfterAndDefaultBackoff(t *testing.T) {
	base := time.Date(2026, 12, 24, 5, 0, 0, 0, time.UTC)

	cases := []struct {
		name           string
		raw            string
		userMsg        string
		strikes        int
		want429        bool
		wantDefault    bool
		wantBackoff    time.Duration
		wantResetAfter time.Duration
	}{
		{
			name:           "reset_after_seconds",
			raw:            `status 429 Too Many Requests: pool quota will reset after 45s`,
			want429:        true,
			wantBackoff:    45 * time.Second,
			wantResetAfter: 45 * time.Second,
		},
		{
			name:           "reset_after_compound_duration",
			userMsg:        `HTTP 429 Rate limit exceeded; resets after 2m30s`,
			want429:        true,
			wantBackoff:    150 * time.Second,
			wantResetAfter: 150 * time.Second,
		},
		{
			name:           "reset_after_spaced_words",
			raw:            `429 ResourceExhausted: Quota reset after 15 minutes.`,
			want429:        true,
			wantBackoff:    15 * time.Minute,
			wantResetAfter: 15 * time.Minute,
		},
		{
			name:           "reset_after_hours_mins_secs",
			raw:            `code 429 reset after 1h 4m 21s`,
			want429:        true,
			wantBackoff:    time.Hour + 4*time.Minute + 21*time.Second,
			wantResetAfter: time.Hour + 4*time.Minute + 21*time.Second,
		},
		{
			name:           "lsclient_resets_in_reuse",
			userMsg:        `Individual quota reached. Resets in 1h2m.`,
			want429:        true,
			wantBackoff:    62 * time.Minute,
			wantResetAfter: 62 * time.Minute,
		},
		{
			name:           "default_backoff_strike_0",
			raw:            `HTTP 429 too many requests`,
			strikes:        0,
			want429:        true,
			wantDefault:    true,
			wantBackoff:    DefaultPool429Backoff,
			wantResetAfter: DefaultPool429Backoff,
		},
		{
			name:           "default_backoff_capped",
			raw:            `HTTP 429 too many requests`,
			strikes:        10,
			want429:        true,
			wantDefault:    true,
			wantBackoff:    MaxDefaultPool429Backoff,
			wantResetAfter: MaxDefaultPool429Backoff,
		},
		{
			name:    "non_429_timeout",
			raw:     `context deadline exceeded waiting on port 4290`,
			want429: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ParsePool429Cooldown(tc.raw, tc.userMsg, base, base, tc.strikes)
			wantEq(t, got.Is429, tc.want429, "Is429 mismatch")
			if !tc.want429 {
				return
			}
			wantEq(t, got.UsedDefaultBackoff, tc.wantDefault, "UsedDefaultBackoff mismatch")
			wantEq(t, got.Backoff, tc.wantBackoff, "Backoff mismatch")
			wantEq(t, got.ResetAt, base.Add(tc.wantResetAfter), "ResetAt mismatch")
		})
	}
}

func TestPoolCooldown_SharedSwarmVisibilityAndExpiry(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t0 := time.Date(2026, 12, 24, 5, 10, 0, 0, time.UTC)
	h := newTestHarness(t, withClock(t0), withStoppedWaker(), withStoppedPromptSupervisor())

	bc := h.mgr.BucketController()
	bc.SetClockForTests(h.now)
	models := makeFullCascadeTestCatalog(t0)
	bc.UpdateFromModels(models)

	f := h.initSwarm("conv-coord-cd", "Pool Cooldown Swarm", "verify shared 429 cooldown")
	w1 := f.spawn("w1", RoleWorker, "pro-next", func(r *SpawnMemberRequest) { r.AllowSpillover = true })
	w2 := f.spawn("w2", RoleWorker, "pro-next", func(r *SpawnMemberRequest) { r.AllowSpillover = true })

	// w1 receives 429 with `reset after 90s`.
	cd := h.mgr.RecordPool429Failure(f.id, w1.Name, w1.ModelEnum, "HTTP 429: quota exhausted, reset after 90s", "", t0)
	wantTrue(t, cd.Active, "cooldown must be active immediately")
	wantEq(t, cd.CooldownUntil, t0.Add(90*time.Second), "cooldown until must equal t0+90s")
	wantTrue(t, h.mgr.IsPoolCooledDown(w1.BucketID, t0.Add(30*time.Second)), "bucket must be cooled down across swarm")
	wantTrue(t, h.mgr.IsPoolCooledDown(w2.ModelEnum, t0.Add(30*time.Second)), "sibling model in same pool sees cooldown")

	// Sibling w2 pre-turn check before expiry sees cooldown and switches off w1/w2's pool immediately.
	h.advance(45 * time.Second)
	preW2 := h.mgr.GuardPreTurnDispatch(h.ctx, QuotaTurnGuardRequest{
		SwarmID: f.id, MemberName: w2.Name, Models: models, Trigger: "pre_turn",
	})
	wantTrue(t, preW2.Switched, "sibling w2 must switch off cooled-down pool")
	wantEq(t, preW2.Action, QuotaGuardActionSwitchPool, "preW2 action")
	wantTrue(t, preW2.ToPool != w2.BucketID && preW2.ToPool != preW2.FromPool, "sibling switched to different pool")
	wantTrue(t, preW2.HistoryPreserved, "sibling conversation history preserved")
	wantEq(t, f.state().Members[w2.Name].ConversationID, w2.ConversationID, "ConversationID unchanged across switch")

	// After 90s boundary, pool cooldown expires cleanly.
	h.advance(45 * time.Second) // t0 + 90s
	wantTrue(t, !h.mgr.IsPoolCooledDown(w1.BucketID, h.now()), "pool must become available once cooldown expires")
}

func setMemberModelForGuardTest(t *testing.T, ls *liveSwarm, memberName string, mod lsclient.ModelInfo, now time.Time) {
	t.Helper()
	rank := InferModelCostRank(mod.Label, mod.ModelEnum, "")
	fam := inferModelFamily(mod.Label, mod.ModelEnum, "")
	ls.mu.Lock()
	defer ls.mu.Unlock()
	mem := ls.aggregate.Member(memberName)
	wantTrue(t, mem != nil, "member %s exists", memberName)
	_, err := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{
		Expected:     lifecycle.ObserveMemberModel(mem),
		Kind:         lifecycle.ModelCascade,
		Requested:    mod.ModelEnum,
		Enum:         mod.ModelEnum,
		Label:        mod.Label,
		Family:       fam,
		CostTier:     CostTierFromRank(rank),
		BucketID:     mod.BucketID,
		UpdateBucket: true,
		Now:          now,
	})
	noErr(t, err, "AdaptMemberModel", memberName)
}

func TestQuotaTurnGuard_PreTurnCoordinatorWakeAndStrictPin(t *testing.T) {
	t0 := time.Date(2026, 12, 24, 5, 20, 0, 0, time.UTC)
	h := newTestHarness(t, withClock(t0), withStoppedWaker(), withStoppedPromptSupervisor())
	h.mgr.BucketController().SetClockForTests(h.now)

	// Complex/Pro tier (rank 3): pro-pool-a (exhausted primary), pro-pool-b (same-tier healthy backup)
	// Standard tier (rank 2): std-pool-c (next-tier spillover)
	proA := lsclient.ModelInfo{ModelEnum: "MODEL_PRO_A", Label: "pro-next-a", BucketID: "pool-pro-a", QuotaKnown: true, QuotaPct: 0}
	proB := lsclient.ModelInfo{ModelEnum: "MODEL_PRO_B", Label: "pro-next-b", BucketID: "pool-pro-b", QuotaKnown: true, QuotaPct: 80}
	stdC := lsclient.ModelInfo{ModelEnum: "MODEL_FLASH_C", Label: "flash-next-c", BucketID: "pool-std-c", QuotaKnown: true, QuotaPct: 90}
	models := []lsclient.ModelInfo{proA, proB, stdC}
	h.ls.setModels(models)
	h.mgr.BucketController().UpdateFromModels(models)

	f := h.initSwarm("conv-coord-preflight", "Preflight Failover", "verify pre-turn and coordinator wake failover", func(r *InitSwarmRequest) {
		r.CoordinatorModel = "MODEL_PRO_A"
	})
	ls := f.live()
	setMemberModelForGuardTest(t, ls, RoleCoordinator, proA, t0)

	// 1. Coordinator wake prefers same-tier healthy pool-pro-b even with AllowSpillover=false.
	coordRes := h.mgr.GuardCoordinatorWake(h.ctx, f.id, "", WithGuardModels(models), WithGuardNow(t0))
	wantEq(t, coordRes.Action, QuotaGuardActionSwitchPool, "coordinator switches off zero-pct pool")
	wantEq(t, coordRes.TierChoice, "same_tier", "prefers same-tier pool first")
	wantEq(t, coordRes.ToPool, "pool-pro-b", "switched to same-tier healthy pool-pro-b")
	wantTrue(t, coordRes.HistoryPreserved && coordRes.BoardEmitted, "preserves history & emits board entry")
	wantEq(t, f.state().Members[RoleCoordinator].ConversationID, "conv-coord-preflight", "coordinator conv preserved")

	// Verify system/quota_preflight_switched board entry exists.
	board, _, err := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 100)
	noErr(t, err, "ReadBoard after coord wake switch")
	foundEvt := false
	for _, b := range board {
		if b.Kind == BoardKindSystem && b.Action == BoardActionQuotaPreflightSwitched && b.Meta["member"] == RoleCoordinator && b.Meta["to_pool"] == "pool-pro-b" {
			foundEvt = true
			break
		}
	}
	wantTrue(t, foundEvt, "expected system/quota_preflight_switched board event for coordinator")

	// 2. When ALL same-tier pools are cooled down:
	//    - worker with AllowSpillover=true spills to next-tier pool-std-c;
	//    - worker with AllowSpillover=false escalates rather than spilling tier;
	//    - worker with StrictModelPin=true refuses to switch and preserves pinned model.
	h.mgr.SetPoolCooldown("pool-pro-b", t0.Add(5*time.Minute), "reset_after")

	wSpill := f.spawn("w-spill", RoleWorker, "flash-next", func(r *SpawnMemberRequest) { r.AllowSpillover = true })
	wNoSpill := f.spawn("w-nospill", RoleWorker, "flash-next", func(r *SpawnMemberRequest) { r.AllowSpillover = false })
	wStrict := f.spawn("w-strict", RoleWorker, proA.ModelEnum, func(r *SpawnMemberRequest) { r.StrictModelPin = true })

	setMemberModelForGuardTest(t, ls, wSpill.Name, proA, t0)
	setMemberModelForGuardTest(t, ls, wNoSpill.Name, proA, t0)

	resSpill := h.mgr.GuardMemberTurn(h.ctx, f.id, wSpill.Name, "t1", WithGuardModels(models), WithGuardNow(t0))
	wantEq(t, resSpill.Action, QuotaGuardActionSwitchPool, "spillover worker switches off exhausted tier")
	wantEq(t, resSpill.TierChoice, "next_tier_spillover", "next tier chosen when same tier exhausted")
	wantEq(t, resSpill.ToPool, "pool-std-c", "spilled to healthy next-tier pool-std-c")
	wantEq(t, f.state().Members[wSpill.Name].ConversationID, wSpill.ConversationID, "worker conv preserved")

	resNoSpill := h.mgr.GuardMemberTurn(h.ctx, f.id, wNoSpill.Name, "t2", WithGuardModels(models), WithGuardNow(t0), WithGuardAllowSpillover(false), WithGuardStrictPin(false))
	wantEq(t, resNoSpill.Action, QuotaGuardActionEscalate, "non-spillover worker cannot spill to next tier")
	wantTrue(t, !resNoSpill.Switched && resNoSpill.ShouldEscalate, "should escalate when same tier unavailable and !allow_spillover")

	// Coordinator (ExplicitModelPin=false, AllowSpillover=false) with same tier exhausted also does not spill next tier.
	coordNoSpill := h.mgr.GuardCoordinatorWake(h.ctx, f.id, "", WithGuardModels(models), WithGuardNow(t0), WithGuardForceSwitch())
	wantEq(t, coordNoSpill.Action, QuotaGuardActionEscalate, "unpinned !allow_spillover coordinator escalates rather than spilling tier")

	resStrict := h.mgr.GuardMemberTurn(h.ctx, f.id, wStrict.Name, "t3", WithGuardModels(models), WithGuardNow(t0))
	wantEq(t, resStrict.Action, QuotaGuardActionStrictPin, "strict_model_pin must respect pin")
	wantTrue(t, !resStrict.Switched && resStrict.BlockedByStrictPin, "strict_model_pin blocks switch")
	wantEq(t, f.state().Members[wStrict.Name].ModelEnum, proA.ModelEnum, "strict pinned model preserved")

	// Verify HandleMemberQuota429AndFailover records shared cooldown + fails over when healthy pool exists.
	h.mgr.ClearPoolCooldown("pool-pro-b")
	wAuto := f.spawn("w-auto", RoleWorker, "flash-next", func(r *SpawnMemberRequest) { r.AllowSpillover = true })
	setMemberModelForGuardTest(t, ls, wAuto.Name, proA, t0)
	cd, failRes := h.mgr.HandleMemberQuota429AndFailover(h.ctx, f.id, wAuto.Name, "t4", "HTTP 429 reset after 2m", "", t0, WithGuardModels(models), WithGuardNow(t0))
	wantTrue(t, cd.Active, "429 cooldown armed")
	wantTrue(t, failRes.Switched && failRes.HistoryPreserved, "HandleMemberQuota429AndFailover switches preserving history")
	wantEq(t, failRes.ToPool, "pool-pro-b", "switched to same-tier pool-pro-b")
}

func TestStallWatchdog_ModelStepVsSystemMessageAndCoordinator(t *testing.T) {
	t0 := time.Date(2026, 12, 24, 5, 30, 0, 0, time.UTC)
	h := newTestHarness(t, withClock(t0), withStoppedWaker(), withStoppedPromptSupervisor())
	h.mgr.BucketController().SetClockForTests(h.now)

	// Two same-tier healthy pools; pool-slow silently stalls with zero output.
	poolSlow := lsclient.ModelInfo{ModelEnum: "MODEL_PRO_SLOW", Label: "pro-slow", BucketID: "pool-slow", QuotaKnown: true, QuotaPct: 95}
	poolFast := lsclient.ModelInfo{ModelEnum: "MODEL_PRO_FAST", Label: "pro-fast", BucketID: "pool-fast", QuotaKnown: true, QuotaPct: 90}
	models := []lsclient.ModelInfo{poolSlow, poolFast}
	h.ls.setModels(models)
	h.mgr.BucketController().UpdateFromModels(models)

	f := h.initSwarm("conv-coord-wd", "Stall Watchdog", "verify last_model_step_at vs last_system_message_at")
	w1 := f.spawn("w1", RoleWorker, "flash-next", func(r *SpawnMemberRequest) { r.AllowSpillover = true })
	wLarge := f.spawn("w-large", RoleWorker, "flash-next", func(r *SpawnMemberRequest) { r.AllowSpillover = true })
	wChildParent := f.spawn("w-child-parent", RoleWorker, "flash-next", func(r *SpawnMemberRequest) { r.AllowSpillover = true })
	v1 := f.spawn("v1", RoleVerifier, poolFast.ModelEnum)
	f.task("t-active", "worker task")
	f.claim("t-active", w1.Name)
	f.task("t-parent", "delegated task")
	f.claim("t-parent", wChildParent.Name)
	child := f.sprout(wChildParent.Name, "t-parent", "child subswarm")
	_ = child

	ls := f.live()
	for _, nm := range []string{RoleCoordinator, w1.Name, wLarge.Name, wChildParent.Name} {
		setMemberModelForGuardTest(t, ls, nm, poolSlow, t0)
	}
	_ = v1

	// Seed real model steps at t0.
	h.mgr.RecordMemberModelStep(f.id, RoleCoordinator, t0, 10000)
	h.mgr.RecordMemberModelStep(f.id, w1.Name, t0, 50000)
	h.mgr.RecordMemberModelStep(f.id, wLarge.Name, t0, 250000)
	h.mgr.RecordMemberModelStep(f.id, wChildParent.Name, t0, 40000)

	// SYSTEM_MESSAGE wakes arrive at t0+60s and t0+115s: MUST NOT reset last_model_step_at!
	h.advance(60 * time.Second)
	h.mgr.RecordMemberSystemMessage(f.id, RoleCoordinator, h.now())
	h.mgr.RecordMemberSystemMessage(f.id, w1.Name, h.now())
	h.advance(55 * time.Second) // t0+115s
	h.mgr.RecordMemberSystemMessage(f.id, RoleCoordinator, h.now())
	h.mgr.RecordMemberSystemMessage(f.id, w1.Name, h.now())

	clocksW1 := h.mgr.MemberStepClocks(f.id, w1.Name)
	wantEq(t, clocksW1.LastModelStepAt, t0, "SYSTEM_MESSAGE wake must NOT reset last_model_step_at")
	wantEq(t, clocksW1.LastSystemMessageAt, t0.Add(115*time.Second), "last_system_message_at updated independently")

	// Before 120s (at t0+115s): neither w1 nor wLarge fires.
	wdBefore := h.mgr.EvaluateStallWatchdog(h.ctx, StallWatchdogRequest{SwarmID: f.id, MemberName: w1.Name, TaskName: "t-active", Models: models})
	wantEq(t, wdBefore.Action, WatchdogActionOK, "must not fire before 120s")
	wantTrue(t, !wdBefore.Stalled, "not stalled at 115s")

	// At t0+125s:
	//  - w1 (no running child swarm/task) fires and switches off stalled pool-slow -> pool-fast!
	//  - wChildParent HAS running child swarm -> does NOT fire!
	//  - @coordinator HAS active child tasks -> does NOT fire!
	//  - wLarge (250k tokens) has threshold 240s -> does NOT fire at 125s!
	h.advance(10 * time.Second) // t0+125s
	wdCoordWithChild := h.mgr.EvaluateStallWatchdog(h.ctx, StallWatchdogRequest{SwarmID: f.id, MemberName: RoleCoordinator, Models: models})
	wantTrue(t, wdCoordWithChild.HasRunningChildTask && !wdCoordWithChild.Stalled, "coordinator waiting on active child task must not stall")

	wdParentWorker := h.mgr.EvaluateStallWatchdog(h.ctx, StallWatchdogRequest{SwarmID: f.id, MemberName: wChildParent.Name, TaskName: "t-parent", Models: models})
	wantTrue(t, wdParentWorker.HasRunningChildTask && !wdParentWorker.Stalled, "worker waiting on active child sub-swarm must not stall")

	wdLarge125 := h.mgr.EvaluateStallWatchdog(h.ctx, StallWatchdogRequest{SwarmID: f.id, MemberName: wLarge.Name, Models: models})
	wantEq(t, wdLarge125.Threshold, 240*time.Second, "250k+ context uses 240s threshold")
	wantTrue(t, !wdLarge125.Stalled, "wLarge must not stall at 125s (< 240s)")

	wdW1Fire := h.mgr.EvaluateStallWatchdog(h.ctx, StallWatchdogRequest{SwarmID: f.id, MemberName: w1.Name, TaskName: "t-active", Models: models})
	wantTrue(t, wdW1Fire.Stalled && wdW1Fire.Switched && !wdW1Fire.ShouldEscalate, "w1 stalled at 125s -> switches pool without false escalation")
	wantEq(t, wdW1Fire.SwitchedToPool, "pool-fast", "w1 switched off stalled pool-slow to pool-fast")

	// Finish child swarm and complete t-active and t-parent so NO running child tasks remain.
	child.finish(SwarmStatusCompleted, true)
	f.complete("t-active", w1.Name, v1.Name, "done active")
	f.complete("t-parent", wChildParent.Name, v1.Name, "done parent")

	// Coordinator now has no running child task and still has last_model_step_at == t0 (despite SYSTEM_MESSAGE wakes!).
	results := h.mgr.RunWorkingStallWatchdog(h.ctx, f.id, WithWatchdogModels(models))
	var coordRes *StallWatchdogResult
	for i := range results {
		if results[i].MemberName == RoleCoordinator {
			coordRes = &results[i]
		}
	}
	wantTrue(t, coordRes != nil, "expected coordinator in RunWorkingStallWatchdog sweep")
	wantTrue(t, coordRes.IsCoordinator && coordRes.Stalled && coordRes.Switched, "coordinator stalled with no running child task -> switched off stalled pool")
	wantEq(t, coordRes.SwitchedToPool, "pool-fast", "coordinator switched to pool-fast")

	// Advance past 240s: wLarge fires when pool-fast is now also cooled down -> ALL eligible pools exhausted -> escalates!
	h.advance(120 * time.Second) // t0+245s
	h.mgr.SetPoolCooldown("pool-fast", h.now().Add(10*time.Minute), "exhausted")
	wdLargeEsc := h.mgr.EvaluateStallWatchdog(h.ctx, StallWatchdogRequest{SwarmID: f.id, MemberName: wLarge.Name, Models: models})
	wantTrue(t, wdLargeEsc.Stalled && !wdLargeEsc.Switched && wdLargeEsc.ShouldEscalate, "escalate only when all eligible pools exhausted")
	wantEq(t, wdLargeEsc.Action, QuotaGuardActionEscalate, "escalated action")
}

func TestQuotaTurnGuard_ConcurrentRaceSafety(t *testing.T) {
	t0 := time.Date(2026, 12, 24, 5, 40, 0, 0, time.UTC)
	h := newTestHarness(t, withClock(t0), withStoppedWaker(), withStoppedPromptSupervisor())
	h.mgr.BucketController().SetClockForTests(h.now)
	models := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_A", Label: "a", BucketID: "pool-a", QuotaKnown: true, QuotaPct: 50},
		{ModelEnum: "MODEL_B", Label: "b", BucketID: "pool-b", QuotaKnown: true, QuotaPct: 80},
	}
	h.ls.setModels(models)
	h.mgr.BucketController().UpdateFromModels(models)

	f := h.initSwarm("conv-coord-race", "Race Test", "concurrent guard safety")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			now := t0.Add(time.Duration(idx) * time.Second)
			h.mgr.RecordPool429Failure(f.id, "", "pool-a", "HTTP 429 reset after 10s", "", now)
			_ = h.mgr.IsPoolCooledDown("pool-a", now)
			h.mgr.RecordMemberModelStep(f.id, RoleCoordinator, now, int64(idx*10000))
			h.mgr.RecordMemberSystemMessage(f.id, RoleCoordinator, now.Add(5*time.Second))
			_ = h.mgr.MemberStepClocks(f.id, RoleCoordinator)
			_ = h.mgr.GuardCoordinatorWake(h.ctx, f.id, "", WithGuardModels(models), WithGuardNow(now))
			_ = h.mgr.RunWorkingStallWatchdog(h.ctx, f.id, WithWatchdogModels(models), WithWatchdogNow(now.Add(130*time.Second)))
		}(i)
	}
	wg.Wait()
	board, _, err := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 100)
	noErr(t, err, "ReadBoard after race")
	for _, b := range board {
		wantTrue(t, !strings.Contains(b.Text, "/usr/local/"), "no internal path in board entry: %q", b.Text)
	}
}

func countPreflightSwitchesForMember(t *testing.T, h *testHarness, f *swarmFixture, memberName string) int {
	t.Helper()
	board, _, err := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 200)
	noErr(t, err, "ReadBoard")
	count := 0
	for _, b := range board {
		if b.Kind == BoardKindSystem && b.Action == BoardActionQuotaPreflightSwitched && b.Meta["member"] == memberName {
			count++
		}
	}
	return count
}

func TestQuotaTurnGuard_VerifierFamilyGuard(t *testing.T) {
	t0 := time.Date(2026, 12, 24, 6, 0, 0, 0, time.UTC)
	h := newTestHarness(t, withClock(t0), withStoppedWaker(), withStoppedPromptSupervisor())
	h.mgr.BucketController().SetClockForTests(h.now)

	// Generic public fixture models across distinct provider families.
	openaiA := lsclient.ModelInfo{ModelEnum: "MODEL_OPENAI_FIXTURE_A", Label: "openai-fixture-a", BucketID: "pool-openai-a", QuotaKnown: true, QuotaPct: 0}
	openaiB := lsclient.ModelInfo{ModelEnum: "MODEL_OPENAI_FIXTURE_B", Label: "openai-fixture-b", BucketID: "pool-openai-b", QuotaKnown: true, QuotaPct: 50}
	googleA := lsclient.ModelInfo{ModelEnum: "MODEL_GOOGLE_FIXTURE_A", Label: "google-fixture-a", BucketID: "pool-google-a", QuotaKnown: true, QuotaPct: 95}
	googleB := lsclient.ModelInfo{ModelEnum: "MODEL_GOOGLE_FLASH_B", Label: "google-flash-b", BucketID: "pool-google-b", QuotaKnown: true, QuotaPct: 90}
	anthA := lsclient.ModelInfo{ModelEnum: "MODEL_ANTHROPIC_FIXTURE_A", Label: "anthropic-fixture-a", BucketID: "pool-anth-a", QuotaKnown: true, QuotaPct: 85}
	customA := lsclient.ModelInfo{ModelEnum: "MODEL_CUSTOM_FIXTURE_A", Label: "custom-fixture-a", BucketID: "pool-custom-a", QuotaKnown: true, QuotaPct: 0}

	wantEq(t, inferModelFamily(openaiA.Label, openaiA.ModelEnum, ""), "openai", "openaiA family")
	wantEq(t, inferModelFamily(openaiB.Label, openaiB.ModelEnum, ""), "openai", "openaiB family")
	wantEq(t, inferModelFamily(googleA.Label, googleA.ModelEnum, ""), "google", "googleA family")
	wantEq(t, inferModelFamily(googleB.Label, googleB.ModelEnum, ""), "google", "googleB family")
	wantEq(t, inferModelFamily(anthA.Label, anthA.ModelEnum, ""), "anthropic", "anthA family")

	crossOnlyCatalog := []lsclient.ModelInfo{openaiA, googleA, googleB, anthA, customA}
	h.ls.setModels(crossOnlyCatalog)
	h.mgr.BucketController().UpdateFromModels(crossOnlyCatalog)

	f := h.initSwarm("conv-coord-vf", "Verifier Family Guard", "verify verifier same-provider-family guard")
	ls := f.live()

	vFlex := f.spawn("v-flex", RoleVerifier, "flash-next", func(r *SpawnMemberRequest) {
		r.AllowSpillover = true
	})
	vStrict := f.spawn("v-strict", RoleVerifier, openaiA.ModelEnum, func(r *SpawnMemberRequest) {
		r.StrictModelPin = true
		r.AllowSpillover = false
	})
	vUnknown := f.spawn("v-unknown", RoleVerifier, "flash-next", func(r *SpawnMemberRequest) {
		r.AllowSpillover = true
	})
	wFlex := f.spawn("w-flex", RoleWorker, "flash-next", func(r *SpawnMemberRequest) {
		r.AllowSpillover = true
	})

	setMemberModelForGuardTest(t, ls, vFlex.Name, openaiA, t0)
	setMemberModelForGuardTest(t, ls, vUnknown.Name, customA, t0)
	setMemberModelForGuardTest(t, ls, wFlex.Name, openaiA, t0)

	// vStrict is spawned with StrictModelPin=true on openaiA; persist updated fixture fields on the aggregate.
	wantTrue(t, vStrict.ExplicitModelPin && !vStrict.AllowSpillover, "vStrict must persist ExplicitModelPin=true and AllowSpillover=false")
	ls.mu.Lock()
	members := ls.aggregate.Members()
	if vf := members[vFlex.Name]; vf != nil {
		vf.ProviderFamily = "openai"
	}
	if vs := members[vStrict.Name]; vs != nil {
		vs.ModelEnum = openaiA.ModelEnum
		vs.ModelLabel = openaiA.Label
		vs.ModelFamily = "openai"
		vs.ProviderFamily = "openai"
		vs.BucketID = openaiA.BucketID
		vs.CostTier = CostTierFromRank(InferModelCostRank(openaiA.Label, openaiA.ModelEnum, ""))
	}
	if vu := members[vUnknown.Name]; vu != nil {
		vu.ProviderFamily = ""
		vu.ModelFamily = "other"
	}
	if wf := members[wFlex.Name]; wf != nil {
		wf.ProviderFamily = "openai"
	}
	ls.aggregate.RestoreMembers(members)
	ls.mu.Unlock()

	sod, err := h.mgr.NewV3CausalSoDManager(f.id)
	noErr(t, err, "NewV3CausalSoDManager")

	// Case 1: Only cross-family pools healthy -> verifier has zero eligible candidates and escalates cleanly.
	ls.mu.Lock()
	curMem := ls.aggregate.Member(vFlex.Name)
	curTier := CostTierFromRank(InferModelCostRank(curMem.ModelLabel, curMem.ModelEnum, curMem.ModelRequested))
	sameCand, nextCand := h.mgr.selectFallbackCandidatesLocked(ls, curMem, "t-vf", "pool-openai-a", curTier, crossOnlyCatalog, t0)
	ls.mu.Unlock()
	wantTrue(t, sameCand == nil && nextCand == nil, "verifier must see zero cross-family candidates")

	escRes := h.mgr.GuardPreTurnDispatch(h.ctx, QuotaTurnGuardRequest{
		SwarmID: f.id, MemberName: vFlex.Name, TaskName: "t-vf", Models: crossOnlyCatalog, Now: t0,
		StrictModelPinOverride: ptrBool(false), AllowSpilloverOverride: ptrBool(true),
	})
	wantEq(t, escRes.Action, QuotaGuardActionEscalate, "verifier escalates when only cross-family pools are healthy")
	wantTrue(t, !escRes.Switched && escRes.ShouldEscalate && escRes.Exhausted && !escRes.BoardEmitted, "escalate flags without switch or board event")
	wantEq(t, countPreflightSwitchesForMember(t, h, f, vFlex.Name), 0, "no quota_preflight_switched board event on escalation")
	wantEq(t, f.state().Members[vFlex.Name].ModelEnum, openaiA.ModelEnum, "verifier model unchanged")
	wantEq(t, f.state().Members[vFlex.Name].ModelFamily, "openai", "verifier family unchanged")
	wantTrue(t, !sod.HasMemberFamilyDrift(f.state()), "no HasMemberFamilyDrift after verifier escalation")

	// HandleMemberQuota429AndFailover also escalates without cross-family drift.
	cd, failRes := h.mgr.HandleMemberQuota429AndFailover(
		h.ctx, f.id, vFlex.Name, "t-vf", "HTTP 429 reset after 2m", "", t0,
		WithGuardModels(crossOnlyCatalog), WithGuardNow(t0), WithGuardStrictPin(false), WithGuardAllowSpillover(true),
	)
	wantTrue(t, cd.Active, "429 cooldown armed for verifier pool")
	wantEq(t, failRes.Action, QuotaGuardActionEscalate, "429 failover escalates for verifier when only cross-family healthy")
	wantTrue(t, !failRes.Switched && failRes.ShouldEscalate, "429 failover must not switch verifier cross-family")
	wantEq(t, countPreflightSwitchesForMember(t, h, f, vFlex.Name), 0, "still zero preflight switch events")
	wantTrue(t, !sod.HasMemberFamilyDrift(f.state()), "no HasMemberFamilyDrift after 429 failover escalation")

	// Unknown-family verifier fails closed rather than jumping into a known family pool.
	unkRes := h.mgr.GuardPreTurnDispatch(h.ctx, QuotaTurnGuardRequest{
		SwarmID: f.id, MemberName: vUnknown.Name, TaskName: "t-vf", Models: crossOnlyCatalog, Now: t0,
		StrictModelPinOverride: ptrBool(false), AllowSpilloverOverride: ptrBool(true),
	})
	wantEq(t, unkRes.Action, QuotaGuardActionEscalate, "unknown-family verifier fails closed")
	wantTrue(t, !unkRes.Switched && unkRes.ShouldEscalate, "unknown-family verifier must not switch")

	// Stall watchdog also refuses to switch a stalled verifier across provider families.
	h.mgr.RecordMemberModelStep(f.id, vFlex.Name, t0, 10000)
	wdCross := h.mgr.EvaluateStallWatchdog(h.ctx, StallWatchdogRequest{
		SwarmID: f.id, MemberName: vFlex.Name, TaskName: "t-vf", Models: crossOnlyCatalog,
		Now: t0.Add(130 * time.Second), SkipAutoSwitch: true,
	})
	wantTrue(t, !wdCross.Switched && !sod.HasMemberFamilyDrift(f.state()), "stall watchdog must not switch verifier cross-family")

	// Defense-in-depth: direct applyPoolSwitchPreservingHistoryLocked rejects cross-family and spoofed-family candidates.
	ls.mu.Lock()
	vRec := ls.aggregate.Member(vFlex.Name)
	_, okCross := h.mgr.applyPoolSwitchPreservingHistoryLocked(ls, vRec, "t-vf", "pre_turn", "same_tier", "pool-openai-a", 0, time.Time{}, poolFallbackCandidate{
		model: googleA, poolID: "pool-google-a", bucketID: "pool-google-a", family: "google", tier: curTier,
	}, t0)
	_, okSpoof := h.mgr.applyPoolSwitchPreservingHistoryLocked(ls, vRec, "t-vf", "pre_turn", "same_tier", "pool-openai-a", 0, time.Time{}, poolFallbackCandidate{
		model: googleA, poolID: "pool-google-a", bucketID: "pool-google-a", family: "openai", tier: curTier,
	}, t0)
	ls.mu.Unlock()
	wantTrue(t, !okCross, "applyPoolSwitchPreservingHistoryLocked rejects cross-family verifier switch")
	wantTrue(t, !okSpoof, "applyPoolSwitchPreservingHistoryLocked rejects spoofed-family cross-family verifier switch")
	wantEq(t, countPreflightSwitchesForMember(t, h, f, vFlex.Name), 0, "defense-in-depth emits no board event")
	wantEq(t, f.state().Members[vFlex.Name].ModelEnum, openaiA.ModelEnum, "defense-in-depth leaves member untouched")
	wantTrue(t, !sod.HasMemberFamilyDrift(f.state()), "no HasMemberFamilyDrift after rejected direct switch")

	// Case 2: Same-family switching remains allowed (even when cross-family has higher quota), unless strict_model_pin blocks it.
	mixedCatalog := []lsclient.ModelInfo{openaiA, openaiB, googleA, googleB, anthA, customA}
	h.ls.setModels(mixedCatalog)
	h.mgr.BucketController().UpdateFromModels(mixedCatalog)

	strictRes := h.mgr.GuardPreTurnDispatch(h.ctx, QuotaTurnGuardRequest{
		SwarmID: f.id, MemberName: vStrict.Name, TaskName: "t-vf", Models: mixedCatalog, Now: t0,
	})
	wantEq(t, strictRes.Action, QuotaGuardActionStrictPin, "strict_model_pin still blocks same-family switch")
	wantTrue(t, !strictRes.Switched && strictRes.BlockedByStrictPin, "strict pin blocks verifier switch")
	wantEq(t, f.state().Members[vStrict.Name].ModelEnum, openaiA.ModelEnum, "strict pinned verifier model preserved")

	sameRes := h.mgr.GuardPreTurnDispatch(h.ctx, QuotaTurnGuardRequest{
		SwarmID: f.id, MemberName: vFlex.Name, TaskName: "t-vf", Models: mixedCatalog, Now: t0,
		StrictModelPinOverride: ptrBool(false), AllowSpilloverOverride: ptrBool(true),
	})
	wantEq(t, sameRes.Action, QuotaGuardActionSwitchPool, "verifier switches to healthy same-family backup")
	wantTrue(t, sameRes.Switched && sameRes.HistoryPreserved && sameRes.BoardEmitted, "same-family switch succeeds and preserves history")
	wantEq(t, sameRes.ToPool, "pool-openai-b", "verifier chooses same-family pool-openai-b over higher-quota cross-family pool-google-a")
	wantEq(t, f.state().Members[vFlex.Name].ModelFamily, "openai", "verifier stays in openai family")
	wantEq(t, f.state().Members[vFlex.Name].ConversationID, vFlex.ConversationID, "verifier ConversationID preserved")
	wantTrue(t, !sod.HasMemberFamilyDrift(f.state()), "no HasMemberFamilyDrift after same-family verifier switch")

	// Case 3: Worker cross-family spillover remains unchanged.
	workerRes := h.mgr.GuardPreTurnDispatch(h.ctx, QuotaTurnGuardRequest{
		SwarmID: f.id, MemberName: wFlex.Name, TaskName: "t-w", Models: crossOnlyCatalog, Now: t0,
		StrictModelPinOverride: ptrBool(false), AllowSpilloverOverride: ptrBool(true),
	})
	wantEq(t, workerRes.Action, QuotaGuardActionSwitchPool, "worker may still spill across provider families")
	wantTrue(t, workerRes.Switched && workerRes.HistoryPreserved, "worker cross-family switch succeeds")
	wantEq(t, workerRes.ToPool, "pool-google-a", "worker picked highest-quota cross-family pool-google-a")
}

func ptrBool(v bool) *bool { return &v }
