package swarm

import (
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestAutoVerifier_HonorsProviderFamilyAndDefaultsParkedToOpusLow(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t)
	h.ls.setModels(fullCascadeTestCatalog(60.0, false))

	f := h.initSwarm("conv-pf-auto", "Verifier ProviderFamily", "Respect provider_family on auto verifiers", func(r *InitSwarmRequest) {
		r.DefaultWitnessStrategy = "cross_family"
		r.DefaultWitnessCount = 2
		r.AutoDispatch = boolPtr(false)
	})

	// Even at verifierSlot=0 (even parity), provider_family="google" MUST resolve to Google,
	// never Anthropic opus-high.
	vg := f.spawn("ver-google", RoleVerifier, "auto", func(r *SpawnMemberRequest) {
		r.ProviderFamily = "google"
		r.StartParked = true
	})
	wantEq(t, vg.ModelFamily, "google", "ver-google family")
	wantEq(t, vg.ModelRequested, "flash-next", "ver-google model")

	// Even at verifierSlot=1 (odd parity), provider_family="anthropic" MUST resolve to
	// opus-low (untagged/parked default), NOT opus-high or flash-next.
	va := f.spawn("ver-anthropic", RoleVerifier, "auto", func(r *SpawnMemberRequest) {
		r.ProviderFamily = "anthropic"
		r.StartParked = true
	})
	wantEq(t, va.ModelFamily, "anthropic", "ver-anthropic family")
	wantEq(t, va.ModelRequested, "opus-low", "ver-anthropic parked default must be opus-low")
}

func TestAutoVerifier_GatesTwoToOneAnthropicUnderVerifierReserve(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h := newCascadeHarness(t)
	// 30% is above Default3PVerifierFloorPct (15%) but inside DefaultVerifierReservePct (40%).
	h.ls.setModels(fullCascadeTestCatalog(30.0, false))
	for range 3 {
		h.mgr.latencyTracker.Record("anthropic", 9*time.Second)
		h.mgr.latencyTracker.Record("google", 1200*time.Millisecond)
	}
	wantTrue(t, h.mgr.latencyTracker.PreferTwoToOneAnthropic(3), "expected latency tracker to prefer 2:1 when ungated")

	f := h.initSwarm("conv-2to1-gate", "Gate 2:1", "Gate 2:1 Anthropic under reserve", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	// Spawn 3 untagged auto verifiers; under 30% (<= 40% reserve), slot 1 must stay Google
	// rather than biasing 2:1 toward Anthropic.
	v0 := spawnParked(f, "v0", RoleVerifier, "auto")
	v1 := spawnParked(f, "v1", RoleVerifier, "auto")
	v2 := spawnParked(f, "v2", RoleVerifier, "auto")
	wantEq(t, v0.ModelFamily, "anthropic", "v0 slot 0")
	wantEq(t, v0.ModelRequested, "opus-low", "v0 parked default")
	wantEq(t, v1.ModelFamily, "google", "v1 slot 1 must not bias 2:1 Anthropic under 40% reserve")
	wantEq(t, v2.ModelFamily, "anthropic", "v2 slot 2")
}

func TestVerifier3PFloorAndWTUOpBFloorEnvOverrides(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 15, 0, 50, 0, 0, time.UTC)

	// Default 15% 3P verifier floor: at 14%, verifiers auto-cascade to Google (and strict mode errors).
	m14 := makeCatalogWith(now, map[string]float64{synthBucket3P: 14.0})
	dec14 := mustCascade(t, "default_15_floor_14", m14, cascSpill("opus-low", RoleVerifier, now), "", "3p_google_fallback")
	wantTrue(t, dec14.FallbackFrom3P && dec14.Family == "google", "expected 3P fallback at 14%% <= 15%%: %+v", dec14)
	if _, err := ResolveModelWithCascadeFromModels(m14, CascadeRequest{
		Requested: "opus-low", Role: RoleVerifier, AllowSpillover: true, RequireStrictCrossFamily: true, Now: now,
	}); !errors.Is(err, ErrStrictCrossFamilyExhausted) {
		t.Fatalf("expected ErrStrictCrossFamilyExhausted at 14%% <= 15%%, got %v", err)
	}

	// Custom NECTERE_3P_VERIFIER_FLOOR_PCT=30 freezes 3P at 28% and restores at 36%.
	t.Setenv(Env3PVerifierFloorPct, "30")
	m28 := makeCatalogWith(now, map[string]float64{synthBucket3P: 28.0})
	dec28 := mustCascade(t, "custom_30_floor_28", m28, cascSpill("opus-high", RoleVerifier, now), "", "3p_google_fallback")
	wantTrue(t, dec28.FallbackFrom3P && dec28.Family == "google", "expected 3P fallback at 28%% <= 30%%: %+v", dec28)

	m36 := makeCatalogWith(now, map[string]float64{synthBucket3P: 36.0})
	dec36 := mustCascade(t, "custom_30_floor_36", m36, cascSpill("opus-high", RoleVerifier, now), synthCodeOpusHigh, "primary")
	wantTrue(t, !dec36.FallbackFrom3P && dec36.Family == "anthropic", "expected clean Anthropic at 36%% > 35%% Op B: %+v", dec36)

	// Custom NECTERE_WTU_OP_B_FLOOR_PCT=45 triggers Op B downshift at 40%.
	t.Setenv(EnvWTUOpBFloorPct, "45")
	m40 := makeCatalogWith(now, map[string]float64{synthBucket3P: 40.0})
	mustCascade(t, "custom_op_b_45_at_40", m40, cascSpill("opus-high", RoleVerifier, now), synthCodeOpusMed, "op_b")

	// Parked local verifier cascades off 3P when quota later drops below NECTERE_3P_VERIFIER_FLOOR_PCT.
	t.Setenv(Env3PVerifierFloorPct, "30")
	h := newCascadeHarness(t)
	h.ls.setModels(fullCascadeTestCatalog(50.0, false))
	f := h.initSwarm("conv-local-casc", "Local Verifier Floor", "Cascade parked verifier on report", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := spawnParked(f, "w1", RoleWorker, "flash-next")
	v := spawnParked(f, "v-anth", RoleVerifier, "opus-low", func(r *SpawnMemberRequest) { r.AllowSpillover = true })
	wantEq(t, v.ModelFamily, "anthropic", "initial parked verifier family")
	f.task("t1", "Work", func(r *CreateTaskRequest) { r.Witnesses = []string{v.Name} })
	f.claim("t1", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{v.Name} })

	// Drop 3P quota to 25% (<= 30% floor) and report completion.
	h.ls.setModels(fullCascadeTestCatalog(25.0, false))
	h.mgr.BucketController().UpdateFromModels(fullCascadeTestCatalog(25.0, false))
	f.report(w.Name, "t1", "done", func(r *ReportWorkRequest) { r.Summary = "completed work" })
	curV := f.state().Members[v.Name]
	wantEq(t, curV.ModelFamily, "google", "parked local verifier must cascade to google when 3P drops <= floor")
	wantTrue(t, curV.FallbackFrom3P, "expected FallbackFrom3P=true on cascaded local verifier")

	// Sole-Claude catalog must NOT be frozen at 10% (above hard 2% floor).
	t.Setenv(Env3PVerifierFloorPct, "30")
	soleModels := []lsclient.ModelInfo{
		{ModelEnum: "claude-opus-4-6", Label: "Claude Opus 4.6", QuotaKnown: true, QuotaPct: 10.0, BucketID: "anthropic-3p"},
	}
	agg := aggregateModelBucketsWithProfile(soleModels, now, currentCompiledProfile(), "claude")
	for _, bv := range agg.byBucket {
		wantTrue(t, !bv.frozen, "sole-Claude catalog must not freeze at 10%%")
	}
}

func TestFailedSafelyInfraFailure_SkipsLLMWitnessWakes(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("conv-infra-skip", "Skip Infra Witness Wake", "Do not wake LLM witnesses on failed_safely infra failure", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
	})
	w := spawnParked(f, "w1", RoleWorker, "flash")
	v := spawnParked(f, "v1", RoleVerifier, "pro")

	// Case 1: failed_safely with deterministic infra/code_sync error must NOT wake @v1.
	f.task("t_infra", "Remote diag", func(r *CreateTaskRequest) { r.Witnesses = []string{v.Name} })
	f.claim("t_infra", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{v.Name} })
	f.report(w.Name, "t_infra", "remote worker isolated git worktree setup failed: no matching local git repository found on worker host", func(r *ReportWorkRequest) {
		r.Outcome = nex.WorkFailedSafely
		r.Summary = "remote worker isolated git worktree setup failed: no matching local git repository found on worker host"
	})

	entries, _, err := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "t_infra", "", 50)
	noErr(t, err, "ReadBoard t_infra")
	var infraEntry *BoardEntry
	for i := range entries {
		if entries[i].Action == "work_reported" {
			infraEntry = &entries[i]
		}
	}
	wantTrue(t, infraEntry != nil, "expected work_reported board entry for t_infra")
	wantEq(t, infraEntry.Meta["infra_failure_skipped_witnesses"], "true", "expected infra_failure_skipped_witnesses=true")
	wantTrue(t, !slices.Contains(infraEntry.Mentions, v.Name), "must not mention/wake LLM witness @%s on infra failed_safely: mentions=%v", v.Name, infraEntry.Mentions)
	wantTrue(t, slices.Contains(infraEntry.Mentions, RoleCoordinator), "must wake @coordinator on infra failed_safely: mentions=%v", infraEntry.Mentions)

	// Wait past the 50ms urgent wake debounce and verify @v1 was NEVER sent a wake message.
	time.Sleep(120 * time.Millisecond)
	h.ls.mu.Lock()
	vSends := 0
	for _, s := range h.ls.sent {
		if s.CascadeID == v.ConversationID {
			vSends++
		}
	}
	h.ls.mu.Unlock()
	wantEq(t, vSends, 0, "LLM witness @v1 must receive 0 wakes for failed_safely infra failure")

	// Case 2: normal WorkCompleted MUST still mention and wake @v1.
	f.task("t_ok", "Normal task", func(r *CreateTaskRequest) { r.Witnesses = []string{v.Name} })
	f.claim("t_ok", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{v.Name} })
	f.report(w.Name, "t_ok", "completed cleanly", func(r *ReportWorkRequest) {
		r.Outcome = nex.WorkCompleted
		r.Summary = "completed cleanly"
	})
	entriesOk, _, err := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "t_ok", "", 50)
	noErr(t, err, "ReadBoard t_ok")
	var okEntry *BoardEntry
	for i := range entriesOk {
		if entriesOk[i].Action == "work_reported" {
			okEntry = &entriesOk[i]
		}
	}
	wantTrue(t, okEntry != nil && slices.Contains(okEntry.Mentions, v.Name), "normal WorkCompleted must still wake @%s: %+v", v.Name, okEntry)
}

func TestExpiringFloorTaper_3PAndWTUSoftOffload(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 17, 18, 0, 0, 0, time.UTC)

	// Pure EffectiveExpiringFloorPct ramp: flat at base >=6h or unknown, linear 6h->1h, hard <=1h.
	for _, tc := range []struct {
		name  string
		reset time.Time
		want  float64
	}{
		{"unknown_reset", time.Time{}, 20.0},
		{"above_window_10h", now.Add(10 * time.Hour), 20.0},
		{"at_window_6h", now.Add(6 * time.Hour), 20.0},
		{"mid_window_3_5h", now.Add(210 * time.Minute), 11.0},
		{"late_window_2h", now.Add(2 * time.Hour), 5.6},
		{"at_release_1h", now.Add(1 * time.Hour), 2.0},
		{"inside_release_30m", now.Add(30 * time.Minute), 2.0},
		{"expired_past", now.Add(-5 * time.Minute), 2.0},
	} {
		got := placement.EffectiveExpiringFloorPct(20.0, 2.0, tc.reset, now)
		if math.Abs(got-tc.want) > 1e-9 {
			t.Fatalf("%s: got %.4f, want %.4f", tc.name, got, tc.want)
		}
	}

	// 3P verifier floor = 20%: at 12% quota, frozen at 10h and 6h, unfrozen at 3h (eff 9.2%) and 1h (eff 2%), still frozen at 2% hard floor.
	t.Setenv(Env3PVerifierFloorPct, "20")
	t.Setenv(EnvWTUOpBFloorPct, "35")
	catAt := func(pct float64, ttr time.Duration) []lsclient.ModelInfo {
		m := makeCatalogWith(now, map[string]float64{synthBucket3P: pct})
		setBucketQuota(m, synthBucket3P, pct, now.Add(ttr))
		return m
	}
	dec10 := mustCascade(t, "3p_12_at_10h_frozen", catAt(12.0, 10*time.Hour), cascSpill("opus-low", RoleVerifier, now), "", "3p_google_fallback")
	wantTrue(t, strings.Contains(dec10.Note, "3P verifier floor") && !strings.Contains(dec10.Note, "exhausted/disabled"), "expected floor note, got %q", dec10.Note)
	mustCascade(t, "3p_12_at_6h_frozen", catAt(12.0, 6*time.Hour), cascSpill("opus-low", RoleVerifier, now), "", "3p_google_fallback")
	mustCascade(t, "3p_12_at_3h_unfrozen", catAt(12.0, 3*time.Hour), cascSpill("opus-low", RoleVerifier, now), synthCodeOpusLow, "primary")
	mustCascade(t, "3p_3_at_45m_unfrozen", catAt(3.0, 45*time.Minute), cascSpill("opus-low", RoleVerifier, now), synthCodeOpusLow, "primary")
	decHard := mustCascade(t, "3p_2_at_45m_hard_frozen", catAt(2.0, 45*time.Minute), cascSpill("opus-low", RoleVerifier, now), "", "3p_google_fallback")
	wantTrue(t, strings.Contains(decHard.Note, "exhausted/disabled"), "expected exhausted note at hard floor, got %q", decHard.Note)

	// Google WTU soft-offload (10%) triggers at 4h TTR, is bypassed at <=3h TTR (draining down to 0% Gemini floor), and hard-freezes at 0%.
	t.Setenv(EnvWTUSoftOffloadPct, "10")
	wtuCat := func(pct float64, ttr time.Duration) []lsclient.ModelInfo {
		m := makeCatalogWith(now, map[string]float64{synthBucketBetaWTU: pct, synthBucketAlpha: 85, synthBucketFlashNext: 90, synthBucketProNext: 80})
		setBucketQuota(m, synthBucketBetaWTU, pct, now.Add(ttr))
		return m
	}
	mustCascade(t, "wtu_7.6_at_4h_offloads", wtuCat(7.6, 4*time.Hour), cascSpill("beta-xhigh", RoleWorker, now), "", "wtu_soft_offload")
	decDrain := mustCascade(t, "wtu_7.6_at_2h_drains", wtuCat(7.6, 2*time.Hour), cascSpill("beta-xhigh", RoleWorker, now), synthCodeBetaHigh, "op_b")
	wantTrue(t, decDrain.BucketID == synthBucketBetaWTU, "expected expiring WTU to stay in bucket, got %+v", decDrain)
	mustCascade(t, "wtu_2_at_1h_drains_above_zero_floor", wtuCat(2.0, 1*time.Hour), cascSpill("beta-xhigh", RoleWorker, now), synthCodeBetaHigh, "op_b")
	mustCascade(t, "wtu_0_at_1h_hard_spills", wtuCat(0.0, 1*time.Hour), cascSpill("beta-xhigh", RoleWorker, now), "", "op_a")
}

func TestHealerSwapStalledWitness_CascadesLocalVerifierBelow3PFloor(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv(Env3PVerifierFloorPct, "20")
	h := newCascadeHarness(t, withClock(time.Date(2026, 12, 17, 18, 0, 0, 0, time.UTC)))
	h.mgr.BucketController().SetClockForTests(h.now)
	setCat := func(pct float64) {
		m := makeCatalogWith(h.now(), map[string]float64{
			synthBucketFlashNext: 95, synthBucketProNext: 60, synthBucketBetaWTU: 70, synthBucket3P: pct,
		})
		h.ls.setModels(m)
		h.mgr.BucketController().UpdateFromModels(m)
	}
	setCat(50.0)
	f := h.initSwarm("conv-healer-3p", "Healer 3P Cascade", "Cascade local replacement verifier below 3P floor", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := spawnParked(f, "w1", RoleWorker, "flash-next")
	v1 := spawnParked(f, "ver-a1", RoleVerifier, "opus-low", func(r *SpawnMemberRequest) { r.AllowSpillover = true })
	v2 := spawnParked(f, "ver-a2", RoleVerifier, "opus-low", func(r *SpawnMemberRequest) { r.AllowSpillover = true })
	f.task("t1", "Work", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
	f.claim("t1", w.Name, func(r *ClaimTaskRequest) { r.Witnesses = []string{v1.Name} })
	f.report(w.Name, "t1", "done")

	h.advance(95 * time.Second)
	setCat(12.0) // <= 20% floor at 10h TTR
	_, err := h.mgr.SwapStalledWitness(h.ctx, SwapStalledWitnessRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t1", StalledWitness: v1.Name, ReplacementWitness: v2.Name,
		ReasonCode: nex.TransitionReasonAuthorizedRevocation, Reason: "stalled",
	})
	noErr(t, err, "SwapStalledWitness")
	curV2 := f.state().Members[v2.Name]
	wantEq(t, curV2.ModelFamily, "google", "local replacement verifier must cascade to google when 3P <= floor")
	wantTrue(t, curV2.FallbackFrom3P, "expected FallbackFrom3P=true on cascaded replacement verifier")
}
