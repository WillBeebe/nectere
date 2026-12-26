package swarm

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nexum/v3/nex"
)

func overrideEvalReviewGuide(t *testing.T, fn func(*MemberRecord, *TaskRecord) modelguide.Advice) {
	t.Helper()
	prev := evalReviewGuide
	evalReviewGuide = fn
	t.Cleanup(func() {
		evalReviewGuide = prev
	})
}

func setupGuidedSinglePinReviewed(t *testing.T, coordID, pinName, pinModel string, initMod ...func(*InitSwarmRequest)) (*swarmFixture, *MemberRecord) {
	t.Helper()
	t.Setenv(EnvGuidedReview, "")
	f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor(), withStoppedWaker()).initSwarm(
		coordID, "Guided Reclaim Expand", "Verify guided auto_reclaim preserves pins and expands quorum",
		func(r *InitSwarmRequest) {
			r.GuidedReview = true
			r.AutoDispatch = boolPtr(false)
			r.DefaultWitnessCount = 1
			r.DefaultWitnessStrategy = "least_loaded"
			for _, fn := range initMod {
				fn(r)
			}
		},
	)
	w := f.spawn("w1", RoleWorker, "flash-next", parked)
	f.spawn(pinName, RoleVerifier, pinModel, parked)
	f.task("t1", "Initial guided task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{pinName}
	})
	f.claim("t1", "w1")
	f.report("w1", "t1", "attempt 1")
	f.review(pinName, "t1", true, "needs revision")
	return f, w
}

func TestGuidedReclaimExpand_QuorumAndStandingFloor(t *testing.T) {
	t.Run("ExpandsSinglePinToQuorumOnSwarmEscalation", func(t *testing.T) {
		f, _ := setupGuidedSinglePinReviewed(t, "conv-gre-quorum", "v1", "gemini-2.5-pro")
		f.spawn("v3", RoleVerifier, "gemini-2.5-pro", parked)
		f.spawn("v2", RoleVerifier, "gemini-2.5-pro", parked)

		ls := f.live()
		ls.mu.Lock()
		mutateMetadataForTest(ls, func(s *SwarmSnapshot) { s.DefaultWitnessCount = 2 })
		rrBefore := ls.witnessRR
		probe1, ok1, err1 := f.mgr.selectIndependentReworkWitnessesWithErrLocked(ls, ls.aggregate.Task("t1"), "w1")
		probe2, ok2, err2 := f.mgr.selectIndependentReworkWitnessesWithErrLocked(ls, ls.aggregate.Task("t1"), "w1")
		rrAfter := ls.witnessRR
		ls.mu.Unlock()

		noErr(t, err1, "first deterministic probe")
		noErr(t, err2, "second deterministic probe")
		wantTrue(t, ok1 && ok2, "expected both probes to succeed")
		wantEq(t, rrAfter, rrBefore, "expansion must not mutate witnessRR")
		wantTrue(t, slices.Equal(probe1, []string{"v1", "v2"}), "expected deterministic [v1 v2], got %v", probe1)
		wantTrue(t, slices.Equal(probe2, []string{"v1", "v2"}), "expected repeatable [v1 v2], got %v", probe2)

		reclaimed := f.resolve("t1", "reject", "auto-rework", func(r *ResolveTaskRequest) {
			r.AutoReclaim = true
		})
		wantEq(t, reclaimed.Status, TaskStatusActive, "reclaimed task status")
		wantEq(t, reclaimed.Generation, uint64(2), "reclaimed task generation")
		wantTrue(t, slices.Equal(reclaimed.RequiredWitnesses, []string{"v1", "v2"}),
			"expected pin v1 preserved and v2 appended, got %v", reclaimed.RequiredWitnesses)
		wantEq(t, reclaimed.PendingReclaim, (*PendingReclaimSpec)(nil), "pending reclaim cleared after reclaim")
	})

	t.Run("ExpandsMidResolveWhenRejectionRaisesStandingFloor", func(t *testing.T) {
		enableClaimJournal(t, StoreBackendSQLite)
		f, w := setupGuidedSinglePinReviewed(t, "conv-gre-standing-ok", "v1", "gemini-2.5-pro")
		f.spawn("v2", RoleVerifier, "claude-sonnet-4-5", parked)

		// Pre-seed streak=1 (floor still 0). Rejecting t1 bumps streak 1 -> 2 inside RecordDelta.
		wantTrue(t, f.mgr.StandingStore().RecordDelta(StandingDelta{
			ResultHash:  "prior-rej-streak-1",
			WorkerPubID: w.PublicID,
			Outcome:     nex.TaskRejected,
		}), "seed first rejection")
		wantEq(t, f.mgr.StandingStore().WitnessFloor(w.PublicID).MinWitnessCount, 0, "streak=1 floor")

		reclaimed := f.resolve("t1", "reject", "second consecutive reject", func(r *ResolveTaskRequest) {
			r.AutoReclaim = true
		})
		wantEq(t, reclaimed.Status, TaskStatusActive, "reclaimed status after mid-resolve floor bump")
		wantEq(t, reclaimed.Generation, uint64(2), "reclaimed generation")
		wantTrue(t, slices.Equal(reclaimed.RequiredWitnesses, []string{"v1", "v2"}),
			"expected mid-resolve expansion to [v1 v2], got %v", reclaimed.RequiredWitnesses)
		wantEq(t, reclaimed.DissentPolicy, "block_fast", "standing floor must enforce block_fast on reclaim")
		wantEq(t, reclaimed.PendingReclaim, (*PendingReclaimSpec)(nil), "pending reclaim cleared")

		reopened := f.h.reopen()
		loaded, ok := reopened.GetSwarm(f.id)
		wantTrue(t, ok, "reload swarm after journaled mid-resolve reclaim")
		wantEq(t, loaded.Tasks["t1"].Generation, uint64(2), "reloaded generation")
		wantTrue(t, slices.Equal(loaded.Tasks["t1"].RequiredWitnesses, []string{"v1", "v2"}),
			"reloaded witnesses %v", loaded.Tasks["t1"].RequiredWitnesses)
		wantEq(t, loaded.Tasks["t1"].PendingReclaim, (*PendingReclaimSpec)(nil), "reloaded pending reclaim")
	})

	t.Run("MidResolveStandingFloorEscalationWithoutSecondVerifierFailsClosed", func(t *testing.T) {
		enableClaimJournal(t, StoreBackendSQLite)
		f, w := setupGuidedSinglePinReviewed(t, "conv-gre-standing-fail", "v1", "gemini-2.5-pro")

		wantTrue(t, f.mgr.StandingStore().RecordDelta(StandingDelta{
			ResultHash:  "prior-rej-streak-1-fail",
			WorkerPubID: w.PublicID,
			Outcome:     nex.TaskRejected,
		}), "seed first rejection")

		_, err := f.mgr.ResolveTask(ResolveTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t1",
			Outcome:      "reject",
			Reason:       "second consecutive reject without second verifier",
			AutoReclaim:  true,
		})
		requireGuidedBlockedErr(t, err, "insufficient_verifiers")

		rec := f.state().Tasks["t1"]
		wantEq(t, rec.Status, TaskStatusRejected, "task remains cleanly rejected after post-commit reclaim block")
		wantEq(t, rec.Generation, uint64(1), "generation must not advance")
		wantEq(t, rec.PendingReclaim, (*PendingReclaimSpec)(nil), "pending reclaim must be cleared on block")
	})

	t.Run("FailsClosedWhenNoSecondVerifierOrPinKilled", func(t *testing.T) {
		f, _ := setupGuidedSinglePinReviewed(t, "conv-gre-no-second", "v1", "gemini-2.5-pro")
		ls := f.live()
		ls.mu.Lock()
		mutateMetadataForTest(ls, func(s *SwarmSnapshot) { s.DefaultWitnessCount = 2 })
		ls.mu.Unlock()

		_, err := f.mgr.ResolveTask(ResolveTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t1",
			Outcome:      "reject",
			AutoReclaim:  true,
		})
		requireGuidedBlockedErr(t, err, "insufficient_verifiers")
		wantEq(t, f.state().Tasks["t1"].Status, TaskStatusReviewed, "pre-validation block leaves task reviewed")

		// Even with two replacement verifiers enrolled, killing the pinned verifier fails closed with killed_pin.
		f.spawn("v2", RoleVerifier, "gemini-2.5-pro", parked)
		f.spawn("v3", RoleVerifier, "claude-sonnet-4-5", parked)
		_, err = f.mgr.KillMember(t.Context(), f.id, f.coordConv, "v1", false)
		noErr(t, err, "kill pinned verifier v1")

		_, err = f.mgr.ResolveTask(ResolveTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t1",
			Outcome:      "reject",
			AutoReclaim:  true,
		})
		requireGuidedBlockedErr(t, err, "killed_pin", "v1")
		wantEq(t, f.state().Tasks["t1"].Status, TaskStatusReviewed, "killed pin block leaves task reviewed")
	})
}

func TestGuidedReclaimExpand_StrictCrossFamily(t *testing.T) {
	t.Run("GooglePinPicksHealthyAnthropicSkippingSameFamilyAndAuto", func(t *testing.T) {
		f, _ := setupGuidedSinglePinReviewed(t, "conv-gre-scf-1", "v-goog", "gemini-2.5-pro")
		f.spawn("v-a-goog", RoleVerifier, "gemini-2.5-pro", parked)
		f.spawn("v-auto", RoleVerifier, "claude-sonnet-4-5", parked)
		setVerifierAutoFamilyForTest(t, f, "v-auto")
		f.spawn("v-z-anth", RoleVerifier, "claude-sonnet-4-5", parked)

		ls := f.live()
		ls.mu.Lock()
		mutateMetadataForTest(ls, func(s *SwarmSnapshot) {
			s.DefaultWitnessStrategy = "cross_family"
			s.RequireStrictCrossFamily = true
			s.DefaultWitnessCount = 1
		})
		ls.mu.Unlock()

		reclaimed := f.resolve("t1", "reject", "strict cross-family rework", func(r *ResolveTaskRequest) {
			r.AutoReclaim = true
		})
		wantTrue(t, slices.Equal(reclaimed.RequiredWitnesses, []string{"v-goog", "v-z-anth"}),
			"expected [v-goog v-z-anth], got %v", reclaimed.RequiredWitnesses)
	})

	t.Run("AnthropicPinPicksDistinctConcreteFamily", func(t *testing.T) {
		f, _ := setupGuidedSinglePinReviewed(t, "conv-gre-scf-2", "v-anth", "claude-sonnet-4-5")
		f.spawn("v-a-anth", RoleVerifier, "claude-opus-4-6", parked)
		f.spawn("v-z-goog", RoleVerifier, "gemini-2.5-pro", parked)

		ls := f.live()
		ls.mu.Lock()
		mutateMetadataForTest(ls, func(s *SwarmSnapshot) {
			s.DefaultWitnessStrategy = "cross_family"
			s.RequireStrictCrossFamily = true
			s.DefaultWitnessCount = 2
		})
		ls.mu.Unlock()

		reclaimed := f.resolve("t1", "reject", "strict cross-family pair", func(r *ResolveTaskRequest) {
			r.AutoReclaim = true
		})
		wantTrue(t, slices.Equal(reclaimed.RequiredWitnesses, []string{"v-anth", "v-z-goog"}),
			"expected [v-anth v-z-goog], got %v", reclaimed.RequiredWitnesses)
	})

	t.Run("PrefersHealthy3POverFallback3P", func(t *testing.T) {
		f, _ := setupGuidedSinglePinReviewed(t, "conv-gre-scf-3", "v-goog", "gemini-2.5-pro")
		f.spawn("v-anth-fb", RoleVerifier, "claude-sonnet-4-5", parked)
		f.spawn("v-openai", RoleVerifier, "gpt-5.4", parked)

		ls := f.live()
		ls.mu.Lock()
		mutateMemberForTest(ls, "v-anth-fb", func(m *MemberRecord) { m.FallbackFrom3P = true })
		mutateMetadataForTest(ls, func(s *SwarmSnapshot) {
			s.DefaultWitnessStrategy = "cross_family"
			s.RequireStrictCrossFamily = true
			s.DefaultWitnessCount = 2
		})
		ls.mu.Unlock()

		reclaimed := f.resolve("t1", "reject", "prefer healthy 3p", func(r *ResolveTaskRequest) {
			r.AutoReclaim = true
		})
		wantTrue(t, slices.Equal(reclaimed.RequiredWitnesses, []string{"v-goog", "v-openai"}),
			"expected healthy 3P [v-goog v-openai], got %v", reclaimed.RequiredWitnesses)
	})

	t.Run("FailsClosedWhenOnlySameFamilyExists", func(t *testing.T) {
		f, _ := setupGuidedSinglePinReviewed(t, "conv-gre-scf-4", "v-goog", "gemini-2.5-pro")
		f.spawn("v-goog-2", RoleVerifier, "gemini-2.5-pro", parked)

		ls := f.live()
		ls.mu.Lock()
		mutateMetadataForTest(ls, func(s *SwarmSnapshot) {
			s.DefaultWitnessStrategy = "cross_family"
			s.RequireStrictCrossFamily = true
			s.DefaultWitnessCount = 2
		})
		ls.mu.Unlock()

		_, err := f.mgr.ResolveTask(ResolveTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t1",
			Outcome:      "reject",
			AutoReclaim:  true,
		})
		requireGuidedBlockedErr(t, err, "strict_cross_family_unsatisfied")
		wantEq(t, f.state().Tasks["t1"].Status, TaskStatusReviewed, "task remains reviewed when strict_cross_family fails")
	})

	t.Run("LazyPoolTopUpSelectsHealthy3PWithoutInFlightLeak", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		h := newFastHarness(t)
		s0 := h.initSwarm("conv-gre-pool-root", "Pool Root", "Parent pool for guided reclaim expansion", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.GuidedReview = true
			r.DefaultWitnessCount = 1
			r.DefaultWitnessStrategy = "least_loaded"
		})
		s0.spawn("w-root", RoleWorker, "flash-next", parked)
		s0.spawn("v-pool-anth", RoleVerifier, "claude-sonnet-4-5", parked)
		s0.spawn("v-pool-goog", RoleVerifier, "gemini-2.5-pro", parked)
		s0.task("t-root", "Delegate to child", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/**"} })
		s0.claim("t-root", "w-root")

		s1 := s0.sprout("w-root", "t-root", "Child Pool Expand", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.GuidedReview = true
			r.DefaultWitnessCount = 1
			r.DefaultWitnessStrategy = "least_loaded"
		})
		s1.spawn("cw1", RoleWorker, "flash-next", parked)
		s1.spawn("v-local-goog", RoleVerifier, "gemini-2.5-pro", parked)
		s1.task("c1", "Child task", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/a.go"}
			r.Witnesses = []string{"v-local-goog"}
		})
		s1.claim("c1", "cw1")
		s1.report("cw1", "c1", "child attempt 1")
		s1.review("v-local-goog", "c1", true, "needs revision")

		ls1 := s1.live()
		ls1.mu.Lock()
		mutateMetadataForTest(ls1, func(s *SwarmSnapshot) {
			s.DefaultWitnessStrategy = "cross_family"
			s.RequireStrictCrossFamily = true
			s.DefaultWitnessCount = 2
		})
		ls1.mu.Unlock()

		reclaimed := s1.resolve("c1", "reject", "expand from parent pool", func(r *ResolveTaskRequest) {
			r.AutoReclaim = true
		})
		wantTrue(t, slices.Equal(reclaimed.RequiredWitnesses, []string{"v-local-goog", "v-pool-anth"}),
			"expected [v-local-goog v-pool-anth], got %v", reclaimed.RequiredWitnesses)

		poolInfos := ls1.treeTracker.ListPoolVerifiers(s0.id)
		inFlight := make(map[string]int, len(poolInfos))
		for _, pv := range poolInfos {
			inFlight[pv.Name] = pv.InFlight
		}
		wantEq(t, inFlight["v-pool-anth"], 1, "selected pool verifier InFlight")
		wantEq(t, inFlight["v-pool-goog"], 0, "unselected pool verifier InFlight must not leak")
	})
}

func TestGuidedReclaimExpand_AllVerifiersGuideAndDisjointness(t *testing.T) {
	t.Run("ExpandsAllVerifiersSkippingGuideExcludedVerifier", func(t *testing.T) {
		f, _ := setupGuidedSinglePinReviewed(t, "conv-gre-all-1", "v1", "gemini-2.5-pro")
		f.spawn("v2", RoleVerifier, "gemini-2.5-pro", parked)
		f.spawn("v3", RoleVerifier, "gemini-2.5-pro", parked)

		overrideEvalReviewGuide(t, func(mem *MemberRecord, _ *TaskRecord) modelguide.Advice {
			if mem != nil && mem.Name == "v3" {
				return modelguide.Advice{Allowed: false, Reason: "excluded in test"}
			}
			return modelguide.Advice{Allowed: true, Score: 50}
		})
		ls := f.live()
		ls.mu.Lock()
		mutateMetadataForTest(ls, func(s *SwarmSnapshot) { s.DefaultWitnessStrategy = "all_verifiers" })
		ls.mu.Unlock()

		reclaimed := f.resolve("t1", "reject", "all verifiers expansion", func(r *ResolveTaskRequest) {
			r.AutoReclaim = true
		})
		wantTrue(t, slices.Equal(reclaimed.RequiredWitnesses, []string{"v1", "v2"}),
			"expected [v1 v2] skipping guide-excluded v3, got %v", reclaimed.RequiredWitnesses)
	})

	t.Run("FailsClosedWhenPinnedOrOnlyCandidateExcludedByModelGuide", func(t *testing.T) {
		f, _ := setupGuidedSinglePinReviewed(t, "conv-gre-guide-pin", "v1", "gemini-2.5-pro")
		f.spawn("v2", RoleVerifier, "gemini-2.5-pro", parked)

		ls := f.live()
		ls.mu.Lock()
		mutateMetadataForTest(ls, func(s *SwarmSnapshot) { s.DefaultWitnessCount = 2 })
		ls.mu.Unlock()

		overrideEvalReviewGuide(t, func(mem *MemberRecord, _ *TaskRecord) modelguide.Advice {
			if mem != nil && mem.Name == "v1" {
				return modelguide.Advice{Allowed: false, Reason: "pin disallowed"}
			}
			return modelguide.Advice{Allowed: true, Score: 50}
		})
		before := f.state().Tasks["t1"]
		_, err := f.mgr.ResolveTask(ResolveTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t1",
			Outcome:      "reject",
			AutoReclaim:  true,
		})
		requireGuidedBlockedErr(t, err, "ineligible_witness", "model guide excludes reviewer @v1")
		after := f.state().Tasks["t1"]
		wantEq(t, after.Status, before.Status, "model guide pin exclusion leaves task status unchanged")
		wantEq(t, after.Generation, before.Generation, "model guide pin exclusion leaves task generation unchanged")
		if !slices.Equal(after.RequiredWitnesses, before.RequiredWitnesses) {
			t.Fatalf("model guide pin exclusion mutated pins: got %v, want %v", after.RequiredWitnesses, before.RequiredWitnesses)
		}

		// Explicit callers keep the plain model-guide exclusion error (not GuidedVerificationBlockedError).
		_, expErr := selectGuidedForTest(t, f, "t1", "w1", ClaimTaskRequest{Witnesses: []string{"v1", "v2"}})
		if expErr == nil || !strings.Contains(expErr.Error(), "model guide excludes reviewer @v1") || errors.Is(expErr, ErrGuidedVerificationBlocked) {
			t.Fatalf("expected plain model guide exclusion error for explicit caller, got %v", expErr)
		}

		// When only candidate v2 is excluded, quorum 2 fails closed with insufficient_verifiers.
		overrideEvalReviewGuide(t, func(mem *MemberRecord, _ *TaskRecord) modelguide.Advice {
			if mem != nil && mem.Name == "v2" {
				return modelguide.Advice{Allowed: false, Reason: "candidate disallowed"}
			}
			return modelguide.Advice{Allowed: true, Score: 50}
		})
		_, err = f.mgr.ResolveTask(ResolveTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t1",
			Outcome:      "reject",
			AutoReclaim:  true,
		})
		requireGuidedBlockedErr(t, err, "insufficient_verifiers")
	})

	t.Run("RespectsCrossTreeDisjointness", func(t *testing.T) {
		f, w := setupGuidedSinglePinReviewed(t, "conv-gre-disjoint", "v1", "gemini-2.5-pro")
		f.spawn("v-a-tainted", RoleVerifier, "gemini-2.5-pro", parked)

		ls := f.live()
		ls.mu.Lock()
		mutateMemberForTest(ls, "v-a-tainted", func(m *MemberRecord) { m.PublicID = w.PublicID })
		mutateMetadataForTest(ls, func(s *SwarmSnapshot) { s.DefaultWitnessCount = 2 })
		ls.mu.Unlock()

		_, err := f.mgr.ResolveTask(ResolveTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t1",
			Outcome:      "reject",
			AutoReclaim:  true,
		})
		requireGuidedBlockedErr(t, err, "insufficient_verifiers")

		f.spawn("v-z-clean", RoleVerifier, "gemini-2.5-pro", parked)
		reclaimed := f.resolve("t1", "reject", "disjoint expansion", func(r *ResolveTaskRequest) {
			r.AutoReclaim = true
		})
		wantTrue(t, slices.Equal(reclaimed.RequiredWitnesses, []string{"v1", "v-z-clean"}),
			"expected [v1 v-z-clean] skipping tainted verifier, got %v", reclaimed.RequiredWitnesses)
	})

	t.Run("ExplicitClaimTaskWeakeningStillBlocked", func(t *testing.T) {
		f, w := setupGuidedSinglePinReviewed(t, "conv-gre-explicit", "v1", "gemini-2.5-pro")
		f.spawn("v2", RoleVerifier, "gemini-2.5-pro", parked)
		f.spawn("v3", RoleVerifier, "claude-sonnet-4-5", parked)

		// Reject without auto_reclaim so t1 is explicitly re-claimed after quorum escalates to 2.
		f.resolve("t1", "reject", "manual rework", func(r *ResolveTaskRequest) {
			r.AutoReclaim = false
		})
		ls := f.live()
		ls.mu.Lock()
		mutateMetadataForTest(ls, func(s *SwarmSnapshot) { s.DefaultWitnessCount = 2 })
		ls.mu.Unlock()

		cases := []struct {
			name string
			req  ClaimTaskRequest
		}{
			{
				name: "OmitWitnesses",
				req:  ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t1", Assignee: w.Name},
			},
			{
				name: "SingularPin",
				req:  ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t1", Assignee: w.Name, Witness: "v1"},
			},
			{
				name: "PluralPinOnly",
				req:  ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t1", Assignee: w.Name, Witnesses: []string{"v1"}},
			},
			{
				name: "DropPinWithTwoOthers",
				req:  ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t1", Assignee: w.Name, Witnesses: []string{"v2", "v3"}},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := f.mgr.ClaimTask(tc.req)
				requireGuidedBlockedErr(t, err, "policy_weakening_blocked")
			})
		}
	})
}
