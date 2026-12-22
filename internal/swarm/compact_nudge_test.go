package swarm

import (
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestWTUVerifierRotationThreshold_HelpersAndEnv(t *testing.T) {
	t.Setenv(EnvWTUVerifierRotationThreshold, "")
	wantEq(t, VerifierRotationThreshold, 10, "default non-WTU threshold")
	wantEq(t, WTUVerifierRotationThreshold, 2, "default WTU threshold (Q8)")

	wantEq(t, verifierRotationThresholdForModel("Claude Opus (Low)", "opus-low", "opus-low"), 2, "opus-low threshold")
	wantEq(t, verifierRotationThresholdForModel("", "MODEL_CLAUDE_OPUS_HIGH", ""), 2, "MODEL_CLAUDE_OPUS_HIGH threshold")
	t.Run("public_default_profile", func(t *testing.T) {
		t.Cleanup(modelprofile.SetActiveForTest(modelprofile.PublicDefault()))
		wantEq(t, verifierRotationThresholdForModel("Claude Opus (Low)", "opus-low", "opus-low"), 2, "public_default opus-low threshold")
		wantEq(t, verifierRotationThresholdForModel("", "MODEL_CLAUDE_OPUS_HIGH", ""), 2, "public_default MODEL_CLAUDE_OPUS_HIGH threshold")
		wantEq(t, verifierRotationThresholdForModel("Gemini Flash Next", "flash", "flash-next"), 10, "public_default flash-next threshold")
	})
	wantEq(t, verifierRotationThresholdForModel("Gemini Flash Next", "flash", "flash-next"), 10, "flash-next threshold")
	wantEq(t, verifierRotationThresholdForModel("Gemini Pro", "pro", "pro"), 10, "pro threshold")

	wantEq(t, verifierRotationThresholdForMember(nil), 10, "nil member threshold")
	wantEq(t, verifierRotationThresholdForMember(&MemberRecord{BucketID: "anthropic-3p", ModelRequested: "opus-low"}), 2, "WTU member bucket threshold")
	wantEq(t, verifierRotationThresholdForMember(&MemberRecord{
		BucketID:       "google-flash",
		ModelEnum:      "flash",
		ModelLabel:     "Gemini Flash",
		ModelRequested: "flash",
		FallbackFrom3P: true,
		OriginalModel:  "opus-high",
	}), 10, "3P fallback on non-WTU bucket keeps non-WTU threshold")

	t.Setenv(EnvWTUVerifierRotationThreshold, "6")
	wantEq(t, verifierRotationThresholdForMember(&MemberRecord{ModelRequested: "opus-low"}), 6, "env override WTU threshold")
	wantEq(t, verifierRotationThresholdForMember(&MemberRecord{ModelRequested: "flash-next"}), 10, "env override leaves non-WTU unchanged")

	for _, bad := range []string{"0", "-2", "not-an-int"} {
		t.Setenv(EnvWTUVerifierRotationThreshold, bad)
		wantEq(t, verifierRotationThresholdForModel("Claude Opus (Low)", "opus-low", "opus-low"), 2, "invalid/non-positive env falls back to default 2 for "+bad)
	}
}

func TestWTUVerifierRotation_PoolAndReviewRecovery(t *testing.T) {
	t.Setenv(EnvWTUVerifierRotationThreshold, "")
	t.Setenv(EnvGuidedReview, "")

	t.Run("task_review_lineage_claim_and_rotation", func(t *testing.T) {
		h := newFastHarness(t, withStoppedPromptSupervisor())
		s0 := h.initSwarm("conv-wtu-rot-root", "WTU Rotation Root", "Rotate WTU verifiers after 4 reviews", func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.AutoDispatch = boolPtr(false)
			r.DefaultWitnessStrategy = "cross_family"
			r.DefaultWitnessCount = 2
		})

		vo1 := s0.spawn("vo-1", RoleVerifier, "opus-low", parked)
		vo2 := s0.spawn("vo-2", RoleVerifier, "opus-low", parked)
		vg1 := s0.spawn("vg-1", RoleVerifier, "flash-next", parked)
		w1 := s0.spawn("w-1", RoleWorker, "flash-next", parked)

		// 1 review: neither WTU vo-1 (threshold=2) nor non-WTU vg-1 (threshold=10) needs rotation yet.
		ls0 := s0.live()
		ls0.mu.Lock()
		mutateMemberForTest(ls0, vo1.Name, func(m *MemberRecord) { m.ReviewsCompleted = 0 })
		mutateMemberForTest(ls0, vg1.Name, func(m *MemberRecord) { m.ReviewsCompleted = 0 })
		ls0.mu.Unlock()
		ls0.treeTracker.UpsertPoolVerifier(s0.id, poolVerifierInfo{
			Name: vo1.Name, ConvID: vo1.ConversationID, PublicID: vo1.PublicID,
			ModelEnum: vo1.ModelEnum, ModelLabel: vo1.ModelLabel, ModelRequested: vo1.ModelRequested,
			ModelFamily: vo1.ModelFamily, ReviewsCompleted: 0,
		})
		ls0.treeTracker.UpsertPoolVerifier(s0.id, poolVerifierInfo{
			Name: vg1.Name, ConvID: vg1.ConversationID, PublicID: vg1.PublicID,
			ModelEnum: vg1.ModelEnum, ModelLabel: vg1.ModelLabel, ModelRequested: vg1.ModelRequested,
			ModelFamily: vg1.ModelFamily, ReviewsCompleted: 0,
		})

		s0.task("t_r3", "1st review check", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"a.go"}
			r.Witnesses = []string{vo1.Name, vg1.Name}
		})
		s0.claim("t_r3", w1.Name)
		s0.report(w1.Name, "t_r3", "done 1")
		s0.review(vo1.Name, "t_r3", false, "ok 1")
		s0.review(vg1.Name, "t_r3", false, "ok 1")

		snap3 := s0.state()
		wantEq(t, snap3.Members[vo1.Name].ReviewsCompleted, 1, "vo-1 reviews at 1")
		wantTrue(t, !snap3.Members[vo1.Name].NeedsRotation, "WTU verifier must not rotate at 1 review")
		wantEq(t, snap3.Members[vg1.Name].ReviewsCompleted, 1, "vg-1 reviews at 1")
		wantTrue(t, !snap3.Members[vg1.Name].NeedsRotation, "Google verifier must not rotate at 1 review")

		// 2nd review: WTU vo-1 marks NeedsRotation=true (Q8 threshold=2) while Google vg-1 stays false.
		s0.task("t_r4", "2nd review check", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"b.go"}
			r.Witnesses = []string{vo1.Name, vg1.Name}
		})
		s0.claim("t_r4", w1.Name)
		s0.report(w1.Name, "t_r4", "done 2")
		s0.review(vo1.Name, "t_r4", false, "ok 2")
		s0.review(vg1.Name, "t_r4", false, "ok 2")

		snap4 := s0.state()
		wantEq(t, snap4.Members[vo1.Name].ReviewsCompleted, 2, "vo-1 reviews at 2")
		wantTrue(t, snap4.Members[vo1.Name].NeedsRotation, "WTU verifier must mark NeedsRotation at 2 reviews")
		wantEq(t, snap4.Members[vg1.Name].ReviewsCompleted, 2, "vg-1 reviews at 2")
		wantTrue(t, !snap4.Members[vg1.Name].NeedsRotation, "Google verifier must NOT mark NeedsRotation at 2 reviews")

		// lineage_dispatch.go: attachLazyPoolVerifiersLocked marks inherited bloated WTU verifier NeedsRotation=true.
		s0.task("t_parent", "delegate", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"child/**"}
			r.Witnesses = []string{vo2.Name, vg1.Name}
		})
		s0.claim("t_parent", w1.Name)
		s1 := s0.sprout(w1.Name, "t_parent", "WTU Child")
		cw := s1.spawn("cw-1", RoleWorker, "", parked)

		// Test attachLazyPoolVerifiersLocked on a child task where vo-1, vo-2, vg-1 are attached.
		s1.task("c_pool", "attach all 3 pool verifiers", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"child/p.go"}
		})
		_, err := h.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:         s1.id,
			CallerConvID:    s1.coordConv,
			TaskName:        "c_pool",
			Assignee:        cw.Name,
			WitnessStrategy: "all_verifiers",
			WitnessCount:    3,
		})
		noErr(t, err, "claim c_pool")
		s1Snap := s1.state()
		wantTrue(t, s1Snap.Members[vo1.Name] != nil && s1Snap.Members[vo1.Name].NeedsRotation, "inherited WTU vo-1 with 4 reviews should have NeedsRotation=true")
		wantTrue(t, s1Snap.Members[vg1.Name] != nil && !s1Snap.Members[vg1.Name].NeedsRotation, "inherited Google vg-1 with 4 reviews should have NeedsRotation=false")
		wantTrue(t, s1Snap.Members[vo2.Name] != nil && !s1Snap.Members[vo2.Name].NeedsRotation, "inherited WTU vo-2 with 0 reviews should have NeedsRotation=false")

		// Verify task_claim_witness.go:860,861,904 (pickPoolReplacement):
		// On a child swarm s2 with a dead pinned anthropic witness, pickPoolReplacement skips bloated vo-1 (4) and picks vo-2 (0).
		s0.task("t_parent2", "delegate2", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"child2/**"}
			r.Witnesses = []string{vo2.Name, vg1.Name}
		})
		w2 := s0.spawn("w-2", RoleWorker, "flash-next", parked)
		s0.claim("t_parent2", w2.Name)
		s2 := s0.sprout(w2.Name, "t_parent2", "WTU Heal Child")
		ls2 := s2.live()
		deadOpus, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
			SwarmID: s2.id, CallerConvID: s2.coordConv, Name: "vo-dead", Role: RoleVerifier, Model: "opus-low", StartParked: true, Brief: "dead",
		})
		noErr(t, err, "spawn vo-dead")
		_, err = h.mgr.KillMember(h.ctx, s2.id, s2.coordConv, deadOpus.Name, false)
		noErr(t, err, "kill vo-dead")
		ls2.mu.Lock()
		healed := h.mgr.resolvePinnedWitnessesLocked(ls2, &TaskRecord{RequiredWitnesses: []string{"vo-dead"}}, "w-2-child", "")
		ls2.mu.Unlock()
		wantTrue(t, len(healed) == 1 && healed[0] == vo2.Name, "pickPoolReplacement should prefer non-bloated vo-2 (0) over WTU-bloated vo-1 (4), got %v", healed)
		wantTrue(t, s2.state().Members[vo2.Name] != nil && !s2.state().Members[vo2.Name].NeedsRotation, "healed vo-2 NeedsRotation should be false")

		// Trigger rolling rotation on s0: vo-1 (NeedsRotation=true) is retired while vo-2 stays alive.
		s1.finish(SwarmStatusCancelled, true)
		s2.finish(SwarmStatusCancelled, true)
		ls0.mu.Lock()
		ls0.verifierPoolFloor = map[string]int{"anthropic": 1}
		ls0.mu.Unlock()
		h.mgr.triggerDeferredDispatches(h.ctx)
		afterRot := s0.state()
		wantEq(t, afterRot.Members[vo1.Name].State, MemberStateKilled, "bloated WTU vo-1 should be retired after 4 reviews")
		wantEq(t, afterRot.Members[vo2.Name].State, MemberStateWaiting, "healthy vo-2 must remain live")
		wantTrue(t, afterRot.Members[vg1.Name].State != MemberStateKilled && !afterRot.Members[vg1.Name].NeedsRotation,
			"Google vg-1 at 4 reviews must remain live and non-bloated, got %+v", afterRot.Members[vg1.Name])
	})

	t.Run("review_recovery_marks_wtu_rotation_at_4", func(t *testing.T) {
		enableClaimJournal(t, StoreBackendSQLite)
		h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		f := h.initSwarm("conv-wtu-rec", "WTU Review Recovery", "Verify review recovery uses WTU threshold", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		w := f.spawn("worker", RoleWorker, "flash-next", parked)
		wit := f.spawn("wit-wtu", RoleVerifier, "opus-low", parked)
		ls := f.live()
		ls.mu.Lock()
		mutateMemberForTest(ls, wit.Name, func(m *MemberRecord) { m.ReviewsCompleted = 3 })
		ls.mu.Unlock()

		f.task("task", "recover 4th WTU review", func(r *CreateTaskRequest) {
			r.Witnesses = []string{wit.Name}
		})
		f.claim("task", w.Name)
		f.report(w.Name, "task", "done")
		stopSurgeryFixtureBackground(t, h.mgr)

		ls = f.live()
		ls.mu.Lock()
		task, member := ls.aggregate.Task("task"), ls.aggregate.Member(wit.Name)
		witnessVault := ls.memberVaultLocked(wit.Name)
		pub, ok, err := witnessVault.PublicKey(wit.Name)
		if err != nil || !ok {
			t.Fatalf("witness identity: %v", err)
		}
		command := lifecycle.ReviewCommit{
			TaskName: task.Name, Caller: wit.Name, ProtocolID: task.ProtocolID, ActorID: pub.ID(),
			Scope: task.Scope, ReportHash: task.ReportHash, AssessmentHash: nex.Hash("verified output"),
			Generation: task.Generation, Height: task.AttemptHeight,
		}
		checkpoint := reviewCheckpoint{
			Version: 1, Expected: lifecycle.VersionOf(task),
			Member: lifecycle.MemberIdentity{Name: member.Name, ConversationID: member.ConversationID, PublicID: member.PublicID, CreatedAt: member.CreatedAt},
			Commit: command,
			Record: ReviewRecord{Witness: wit.Name, WitnessID: pub.ID(), Assessment: "verified output", AssessmentHash: command.AssessmentHash, ProtocolVersion: ProtocolVersionV3},
		}
		_, err = f.mgr.beginJournaledReviewLocked(ls, checkpoint)
		ls.mu.Unlock()
		noErr(t, err, "beginJournaledReviewLocked")

		stores, _, release, err := ls.residency.Acquire()
		noErr(t, err, "acquire stores")
		_, err = (commitment.ReviewAdapter{Protocols: stores.Protocols, Witness: memberSigner{witnessVault, wit.Name}}).CommitReview(command)
		release()
		noErr(t, err, "commit signed review before restart")

		f = f.bind(h.reopen(withStoppedPromptSupervisor(), withStoppedWaker()))
		snap := f.state()
		recMem := snap.Members[wit.Name]
		wantEq(t, recMem.ReviewsCompleted, 4, "recovered WTU reviews")
		wantTrue(t, recMem.NeedsRotation, "recovered WTU verifier should set NeedsRotation=true at 4 reviews")
	})
}

func TestBuildPreInvocationDeltaWithWorkspace_CoordinatorContextAdvisory(t *testing.T) {
	t.Setenv(EnvCompactCoordNudgeCtxTokens, "")
	t0 := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	t.Run("tiers_cooldown_reset_and_role_isolation", func(t *testing.T) {
		h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker(), withClock(t0))
		h.mgr.usageTracker.nowFn = h.now
		coordConv := "conv-adv-coord"
		f := h.initSwarm(coordConv, "Advisory Swarm", "Test coordinator context advisory", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		w1 := f.spawn("w1", RoleWorker, "flash-next", parked)

		calls := 0
		setCtx := func(cid string, tok int64) {
			calls++
			h.mgr.UsageTracker().ApplyMonotonicUsage(cid, lsclient.TokenUsage{
				LastCallContextTokens: tok,
				ModelCalls:            calls,
			})
		}

		// Non-coordinator (worker) never receives <nectere_context_advisory> even at 400k.
		setCtx(w1.ConversationID, 400_000)
		wantTrue(t, !strings.Contains(h.mgr.BuildPreInvocationDeltaWithWorkspace(w1.ConversationID, "", nil, 1), "<nectere_context_advisory"),
			"worker must not receive coordinator context advisory")

		// Below 150k: no advisory.
		setCtx(coordConv, 149_999)
		wantTrue(t, !strings.Contains(h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 1), "<nectere_context_advisory"),
			"below 150k must not emit advisory")

		// Cross 150k -> emits 1-line advisory.
		setCtx(coordConv, 160_000)
		adv1 := h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 2)
		wantContains(t, adv1, "<nectere_context_advisory ", "150k tier should emit advisory")
		wantTrue(t, !strings.Contains(adv1, "\n"), "advisory-only output must be 1 line, got %q", adv1)

		// Stay in tier 1 within 15m -> throttled.
		h.advance(5 * time.Minute)
		setCtx(coordConv, 220_000)
		wantEq(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 3), "", "same tier within 15m must throttle")

		// Cross 300k -> emits immediately.
		h.advance(1 * time.Minute)
		setCtx(coordConv, 310_000)
		wantContains(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 4), "<nectere_context_advisory ", "300k tier should emit immediately")

		// Stay in tier 2 within 15m -> throttled.
		h.advance(2 * time.Minute)
		setCtx(coordConv, 450_000)
		wantEq(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 5), "", "450k within 15m must throttle")

		// Cross 500k -> emits immediately.
		h.advance(1 * time.Minute)
		setCtx(coordConv, 520_000)
		wantContains(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 6), "<nectere_context_advisory ", "500k tier should emit immediately")

		// Same tier within 15m -> throttled; after 15m cooldown -> emits.
		h.advance(10 * time.Minute)
		setCtx(coordConv, 540_000)
		wantEq(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 7), "", "within 15m of 500k emit must throttle")
		h.advance(5 * time.Minute)
		wantContains(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 8), "<nectere_context_advisory ", "after 15m cooldown should emit")

		// Drop to 120k (between 100k and 150k): silent and does NOT reset tier.
		h.advance(1 * time.Minute)
		setCtx(coordConv, 120_000)
		wantEq(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 9), "", "120k must not emit")
		h.advance(1 * time.Minute)
		setCtx(coordConv, 165_000)
		wantEq(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 10), "", "bounce from 120k->165k without <100k reset must stay throttled")

		// Drop < 100k -> resets tier; crossing 150k afterwards emits immediately without waiting 15m.
		h.advance(1 * time.Minute)
		setCtx(coordConv, 80_000)
		wantEq(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 11), "", "80k must not emit")
		h.advance(1 * time.Minute)
		setCtx(coordConv, 155_000)
		wantContains(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 12), "<nectere_context_advisory ", "crossing 150k after <100k reset should emit immediately")
	})

	t.Run("env_disable_and_custom_threshold", func(t *testing.T) {
		h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker(), withClock(t0))
		h.mgr.usageTracker.nowFn = h.now
		coordConv := "conv-adv-env"
		_ = h.initSwarm(coordConv, "Env Swarm", "Test env disable and override", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		h.mgr.UsageTracker().ApplyMonotonicUsage(coordConv, lsclient.TokenUsage{LastCallContextTokens: 250_000, ModelCalls: 10})

		t.Setenv(EnvCompactCoordNudgeCtxTokens, "0")
		wantEq(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 1), "", "threshold=0 must disable advisory")

		t.Setenv(EnvCompactCoordNudgeCtxTokens, "300000")
		wantEq(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 2), "", "250k < 300k custom threshold must not emit")

		t.Setenv(EnvCompactCoordNudgeCtxTokens, "200000")
		wantContains(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 3), "<nectere_context_advisory ", "250k >= 200k custom threshold should emit")
	})

	t.Run("non_blocking_async_usage_refresh_when_stale", func(t *testing.T) {
		h := newFastHarness(t, withStoppedPromptSupervisor(), withStoppedWaker(), withClock(t0))
		h.mgr.usageTracker.nowFn = h.now
		h.ls.rpcDelay = 120 * time.Millisecond
		coordConv := "conv-adv-async"
		_ = h.initSwarm(coordConv, "Async Refresh Swarm", "Test non-blocking async usage refresh", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		h.ls.mu.Lock()
		h.ls.usageByConv[coordConv] = &lsclient.TokenUsage{LastCallContextTokens: 175_000, ModelCalls: 4}
		h.ls.mu.Unlock()

		start := time.Now()
		out := h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 1)
		elapsed := time.Since(start)
		wantTrue(t, elapsed < 80*time.Millisecond, "PreInvocation must never block on RPC (took %v)", elapsed)
		wantEq(t, out, "", "no cached usage yet on initial call")

		// Calling again immediately must not spam duplicate async refreshes.
		_ = h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 2)
		waitFor(t, 2*time.Second, "async refresh populates HighWater", func() bool {
			return h.mgr.UsageTracker().HighWater(coordConv).LastCallContextTokens == 175_000
		})
		wantEq(t, int(h.ls.tokenCalls.Load()), 1, "expected exactly 1 async usage refresh within 2m")

		// Now HighWater is populated and fresh -> emits advisory without another RPC.
		adv := h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 3)
		wantContains(t, adv, "<nectere_context_advisory ", "populated usage should emit advisory")
		wantEq(t, int(h.ls.tokenCalls.Load()), 1, "fresh usage within 2m must not refresh")

		// Advance > 2m -> triggers non-blocking refresh #2.
		h.advance(3 * time.Minute)
		h.ls.mu.Lock()
		h.ls.usageByConv[coordConv] = &lsclient.TokenUsage{LastCallContextTokens: 320_000, ModelCalls: 8}
		h.ls.mu.Unlock()

		start2 := time.Now()
		_ = h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 4)
		wantTrue(t, time.Since(start2) < 80*time.Millisecond, "stale refresh must remain non-blocking")
		waitFor(t, 2*time.Second, "second async refresh updates HighWater", func() bool {
			return h.mgr.UsageTracker().HighWater(coordConv).LastCallContextTokens == 320_000
		})
		wantEq(t, int(h.ls.tokenCalls.Load()), 2, "stale >2m should trigger second async refresh")
		wantContains(t, h.mgr.BuildPreInvocationDeltaWithWorkspace(coordConv, "", nil, 5), "<nectere_context_advisory ", "320k tier crossing should emit")
	})
}
