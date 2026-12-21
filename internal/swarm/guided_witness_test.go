package swarm

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
)

func requireGuidedBlockedErr(t *testing.T, err error, wantReasonCode string, wantSubstrings ...string) *GuidedVerificationBlockedError {
	t.Helper()
	if err == nil {
		t.Fatalf("expected GuidedVerificationBlockedError (reason=%q), got nil", wantReasonCode)
	}
	if !errors.Is(err, ErrGuidedVerificationBlocked) {
		t.Fatalf("expected errors.Is(err, ErrGuidedVerificationBlocked), got %v", err)
	}
	var blocked *GuidedVerificationBlockedError
	if !errors.As(err, &blocked) {
		t.Fatalf("expected *GuidedVerificationBlockedError, got %T (%v)", err, err)
	}
	if wantReasonCode != "" && blocked.ReasonCode != wantReasonCode {
		t.Fatalf("ReasonCode = %q, want %q (err=%v)", blocked.ReasonCode, wantReasonCode, err)
	}
	if strings.TrimSpace(blocked.ActionRequired) == "" {
		t.Fatalf("expected non-empty ActionRequired guidance in %v", err)
	}
	msg := err.Error()
	if !strings.Contains(msg, "to unblock:") {
		t.Fatalf("expected actionable 'to unblock:' guidance in %q", msg)
	}
	for _, sub := range wantSubstrings {
		if !strings.Contains(msg, sub) {
			t.Fatalf("expected error %q to contain %q", msg, sub)
		}
	}
	return blocked
}

func setVerifierAutoFamilyForTest(t *testing.T, f *swarmFixture, memberName string) {
	t.Helper()
	ls := f.live()
	ls.mu.Lock()
	defer ls.mu.Unlock()
	mem := ls.aggregate.Member(memberName)
	if mem == nil {
		t.Fatalf("member %q not found", memberName)
	}
	_, err := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{
		Expected:  lifecycle.ObserveMemberModel(mem),
		Kind:      lifecycle.ModelCascade,
		Requested: "auto",
		Enum:      "auto",
		Label:     "Auto",
		Family:    "auto",
		CostTier:  mem.CostTier,
		Now:       time.Now().UTC(),
	})
	noErr(t, err, "AdaptMemberModel(auto) for "+memberName)
}

func selectGuidedForTest(t *testing.T, f *swarmFixture, taskName, assignee string, req ClaimTaskRequest) ([]string, error) {
	t.Helper()
	ls := f.live()
	ls.mu.Lock()
	defer ls.mu.Unlock()
	rec := ls.aggregate.Task(taskName)
	if rec == nil {
		t.Fatalf("task %q not found", taskName)
	}
	return f.mgr.selectWitnessesWithPolicyLocked(ls, rec, assignee, req)
}

func TestGuidedWitness_DefaultOffPreservesExistingBehavior(t *testing.T) {
	t.Run("CoordinatorFallbackPreservedWhenUnset", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-off-1", "Guided Off Fallback", "Verify default coordinator fallback preserved",
			func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) },
		)
		w := f.spawn("w1", RoleWorker, "")
		f.task("t1", "Generic task without verifiers")

		claimed, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		noErr(t, err, "ClaimTask default off coordinator fallback")
		wantTrue(t, slices.Equal(claimed.RequiredWitnesses, []string{RoleCoordinator}),
			"expected implicit @coordinator fallback when NECTERE_GUIDED_REVIEW is unset, got %v", claimed.RequiredWitnesses)
	})

	t.Run("FalseAndZeroEnvDisableGuard", func(t *testing.T) {
		for _, val := range []string{"0", "false", "FALSE", "off", "no"} {
			t.Run("val="+val, func(t *testing.T) {
				t.Setenv(EnvGuidedReview, val)
				f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
					"conv-coord-gw-off-"+val, "Guided Off "+val, "Verify falsy env disables guard",
					func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) },
				)
				w := f.spawn("w1", RoleWorker, "")
				f.task("t1", "Generic task")

				claimed, err := f.mgr.ClaimTask(ClaimTaskRequest{
					SwarmID:      f.id,
					CallerConvID: w.ConversationID,
					TaskName:     "t1",
				})
				noErr(t, err, "ClaimTask with NECTERE_GUIDED_REVIEW="+val)
				wantTrue(t, slices.Equal(claimed.RequiredWitnesses, []string{RoleCoordinator}),
					"expected coordinator fallback with %s=%q, got %v", EnvGuidedReview, val, claimed.RequiredWitnesses)
			})
		}
	})

	t.Run("WitnessCountClippingPreservedWhenOff", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-off-clip", "Guided Off Clip", "Verify default witness count clipping preserved",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DefaultWitnessCount = 2
			},
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.task("t1", "Task with DefaultWitnessCount=2 and 1 verifier")

		claimed, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		noErr(t, err, "ClaimTask default off clips witness count")
		wantTrue(t, slices.Equal(claimed.RequiredWitnesses, []string{"v1"}),
			"expected clipped single verifier [v1] when NECTERE_GUIDED_REVIEW is unset, got %v", claimed.RequiredWitnesses)
	})

	t.Run("StrongerPinnedPolicyPreservedWhenOff", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-off-pin", "Guided Off Pinned", "Verify pinned multi-witness preserved when off",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DefaultWitnessCount = 1
			},
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.spawn("v2", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.task("t1", "Pinned dual witness task", func(r *CreateTaskRequest) {
			r.Witnesses = []string{"v1", "v2"}
		})

		claimed, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		noErr(t, err, "ClaimTask pinned dual witness when off")
		wantTrue(t, slices.Equal(claimed.RequiredWitnesses, []string{"v1", "v2"}),
			"expected pinned [v1 v2] preserved, got %v", claimed.RequiredWitnesses)
	})
}

func TestGuidedWitness_BlocksImplicitCoordinatorFallback(t *testing.T) {
	t.Run("NoIndependentVerifiersEnrolledBlocksAndUnblocksAfterEnrollment", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "1")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-fb-1", "Guided Coordinator Fallback Block", "Block implicit coordinator fallback",
			func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) },
		)
		w := f.spawn("w1", RoleWorker, "")
		f.task("t1", "Implement guided feature")

		// Direct helper check verifies structured actionable blocked error.
		wits, policyErr := selectGuidedForTest(t, f, "t1", w.Name, ClaimTaskRequest{TaskName: "t1"})
		wantTrue(t, len(wits) == 0, "expected nil witnesses when blocked, got %v", wits)
		requireGuidedBlockedErr(t, policyErr, "coordinator_fallback_blocked",
			"t1", "@coordinator", EnvGuidedReview+"=1", "nex_worker_spawn(role=\"verifier\")")

		// End-to-end ClaimTask fails closed and keeps task unclaimed.
		_, claimErr := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		requireGuidedBlockedErr(t, claimErr, "coordinator_fallback_blocked")
		wantEq(t, f.state().Tasks["t1"].Status, TaskStatusUnclaimed, "task must stay unclaimed when coordinator fallback is blocked")

		// Enrolling an eligible independent verifier unblocks cleanly.
		f.spawn("ver-1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		claimed, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		noErr(t, err, "ClaimTask succeeds once independent verifier is enrolled")
		wantTrue(t, slices.Equal(claimed.RequiredWitnesses, []string{"ver-1"}),
			"expected [ver-1], got %v", claimed.RequiredWitnesses)
	})

	t.Run("KilledVerifierAndSiblingWorkersDoNotSatisfyIndependence", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "1")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-fb-2", "Guided Killed Verifier", "Ensure killed verifiers and workers do not prevent block",
			func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) },
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("w2", RoleWorker, "")
		vDead := f.spawn("ver-dead", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		_, killErr := f.mgr.KillMember(context.Background(), f.id, f.coordConv, vDead.Name, false)
		noErr(t, killErr, "KillMember")
		f.task("t1", "Task with only killed verifier and sibling worker")

		_, policyErr := selectGuidedForTest(t, f, "t1", w.Name, ClaimTaskRequest{TaskName: "t1"})
		requireGuidedBlockedErr(t, policyErr, "coordinator_fallback_blocked", "@coordinator")

		_, claimErr := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		requireGuidedBlockedErr(t, claimErr, "coordinator_fallback_blocked")
	})
}

func TestGuidedWitness_BlocksSilentWitnessCountClipping(t *testing.T) {
	t.Run("DefaultWitnessCountShortfallBlocksThenSucceeds", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "1")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-clip-1", "Guided Count Clipping", "Block silent DefaultWitnessCount clipping",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DefaultWitnessCount = 2
			},
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.task("t1", "Requires 2 independent verifiers")

		_, policyErr := selectGuidedForTest(t, f, "t1", w.Name, ClaimTaskRequest{TaskName: "t1"})
		requireGuidedBlockedErr(t, policyErr, "insufficient_verifiers",
			"only 1 eligible independent verifier", "fewer than required 2", "silent witness count clipping is disabled")

		_, claimErr := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		requireGuidedBlockedErr(t, claimErr, "insufficient_verifiers")
		wantEq(t, f.state().Tasks["t1"].Status, TaskStatusUnclaimed, "task must stay unclaimed when verifier count is short")

		// Enrolling a second independent verifier satisfies the quorum.
		f.spawn("v2", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		claimed, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		noErr(t, err, "ClaimTask succeeds once 2 independent verifiers exist")
		wantEq(t, len(claimed.RequiredWitnesses), 2, "expected 2 required witnesses")
	})

	t.Run("RequestedWitnessCountShortfallBlocks", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "1")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-clip-2", "Guided Requested Count", "Block silent req.WitnessCount clipping",
			func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) },
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.task("t1", "Requests 2 witnesses on claim")

		req := ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t1",
			Assignee:     w.Name,
			WitnessCount: 2,
		}
		_, policyErr := selectGuidedForTest(t, f, "t1", w.Name, req)
		requireGuidedBlockedErr(t, policyErr, "insufficient_verifiers", "fewer than required 2")

		_, claimErr := f.mgr.ClaimTask(req)
		requireGuidedBlockedErr(t, claimErr, "insufficient_verifiers")
	})

	t.Run("CrossFamilyAutoExclusionBlocksInsteadOfClipping", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "1")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-clip-auto", "Guided CrossFamily Auto", "Block silent clipping when auto verifier excluded",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DefaultWitnessStrategy = "cross_family"
			},
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("v-anth", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Model = "claude-sonnet-4-5"
			r.StartParked = true
		})
		f.spawn("v-auto", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Model = "auto"
			r.StartParked = true
		})
		setVerifierAutoFamilyForTest(t, f, "v-auto")
		f.task("t1", "Cross-family task with 1 concrete + 1 auto verifier")

		_, policyErr := selectGuidedForTest(t, f, "t1", w.Name, ClaimTaskRequest{TaskName: "t1"})
		requireGuidedBlockedErr(t, policyErr, "insufficient_verifiers", "concrete (non-auto)", "fewer than required 2")

		_, claimErr := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		requireGuidedBlockedErr(t, claimErr, "insufficient_verifiers")
	})

	t.Run("CrossFamilyAllAutoVerifiersReturnsActionableError", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "1")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-all-auto", "Guided CrossFamily All Auto", "Actionable error when all verifiers are auto",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DefaultWitnessStrategy = "cross_family"
			},
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("v-auto-1", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Model = "auto"
			r.StartParked = true
		})
		f.spawn("v-auto-2", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Model = "auto"
			r.StartParked = true
		})
		setVerifierAutoFamilyForTest(t, f, "v-auto-1")
		setVerifierAutoFamilyForTest(t, f, "v-auto-2")
		f.task("t1", "Cross-family task with all auto verifiers")

		_, policyErr := selectGuidedForTest(t, f, "t1", w.Name, ClaimTaskRequest{TaskName: "t1"})
		requireGuidedBlockedErr(t, policyErr, "cross_family_concrete_required", "concrete non-auto model families")

		_, claimErr := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		requireGuidedBlockedErr(t, claimErr, "cross_family_concrete_required")
	})
}

func TestGuidedWitness_PreservesAndEnforcesStrictFamilyAndQuorum(t *testing.T) {
	t.Run("StrictCrossFamilyBlocksWithoutHealthy3P", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "1")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-scf-1", "Guided Strict CrossFamily Missing 3P", "Require healthy non-fallback 3P (Anthropic/OpenAI)",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DefaultWitnessStrategy = "cross_family"
				r.RequireStrictCrossFamily = true
			},
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("v-goog", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Model = "gemini-2.5-pro"
			r.StartParked = true
		})
		f.spawn("v-xai", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Model = "grok-4"
			r.StartParked = true
		})
		f.task("t1", "Strict cross-family without 3P (Anthropic/OpenAI)")

		_, policyErr := selectGuidedForTest(t, f, "t1", w.Name, ClaimTaskRequest{TaskName: "t1"})
		requireGuidedBlockedErr(t, policyErr, "strict_cross_family_unsatisfied", "Anthropic/OpenAI")

		_, claimErr := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		requireGuidedBlockedErr(t, claimErr, "strict_cross_family_unsatisfied")
	})

	t.Run("StrictCrossFamilyBlocksSameFamilyPair", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "1")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-scf-same", "Guided Strict CrossFamily Same Family", "Require >=2 distinct concrete model families",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DefaultWitnessStrategy = "cross_family"
				r.RequireStrictCrossFamily = true
			},
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("v-anth-1", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Model = "claude-sonnet-4-5"
			r.StartParked = true
		})
		f.spawn("v-anth-2", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Model = "claude-opus-4-6"
			r.StartParked = true
		})
		f.task("t1", "Strict cross-family with two Anthropic verifiers only")

		_, policyErr := selectGuidedForTest(t, f, "t1", w.Name, ClaimTaskRequest{TaskName: "t1"})
		requireGuidedBlockedErr(t, policyErr, "strict_cross_family_unsatisfied",
			"at least 2 distinct concrete (non-auto) model families", "anthropic")

		_, claimErr := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		requireGuidedBlockedErr(t, claimErr, "strict_cross_family_unsatisfied")

		// Enrolling a second concrete family verifier satisfies strict cross-family.
		f.spawn("v-goog", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Model = "gemini-2.5-pro"
			r.StartParked = true
		})
		claimed, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		noErr(t, err, "ClaimTask succeeds once second concrete family is enrolled")
		wantEq(t, len(claimed.RequiredWitnesses), 2, "expected 2 cross-family witnesses")
		wantTrue(t, slices.Contains(claimed.RequiredWitnesses, "v-goog"),
			"expected v-goog paired with an Anthropic verifier, got %v", claimed.RequiredWitnesses)
	})

	t.Run("StrictCrossFamilyBlocksStrategyCountAndSingularWeakening", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "1")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-scf-weaken", "Guided Strict Weakening", "Prevent request overrides from weakening strict policy",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DefaultWitnessStrategy = "cross_family"
				r.RequireStrictCrossFamily = true
			},
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("v-anth", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Model = "claude-sonnet-4-5"
			r.StartParked = true
		})
		f.spawn("v-goog", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Model = "gemini-2.5-pro"
			r.StartParked = true
		})
		f.task("t1", "Task under strict cross-family policy")

		// Attempt 1: weaken strategy to least_loaded.
		reqStrat := ClaimTaskRequest{
			SwarmID:         f.id,
			CallerConvID:    f.coordConv,
			TaskName:        "t1",
			Assignee:        w.Name,
			WitnessStrategy: "least_loaded",
		}
		_, err := selectGuidedForTest(t, f, "t1", w.Name, reqStrat)
		requireGuidedBlockedErr(t, err, "policy_weakening_blocked", "require_strict_cross_family")
		_, claimErr := f.mgr.ClaimTask(reqStrat)
		requireGuidedBlockedErr(t, claimErr, "policy_weakening_blocked")

		// Attempt 2: weaken witness count to 1.
		reqCount := ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t1",
			Assignee:     w.Name,
			WitnessCount: 1,
		}
		_, err = selectGuidedForTest(t, f, "t1", w.Name, reqCount)
		requireGuidedBlockedErr(t, err, "policy_weakening_blocked", "witness_count=1", "quorum (2)")
		_, claimErr = f.mgr.ClaimTask(reqCount)
		requireGuidedBlockedErr(t, claimErr, "policy_weakening_blocked")

		// Attempt 3: weaken to singular witness.
		reqSing := ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t1",
			Assignee:     w.Name,
			Witness:      "v-anth",
		}
		_, err = selectGuidedForTest(t, f, "t1", w.Name, reqSing)
		requireGuidedBlockedErr(t, err, "policy_weakening_blocked", "singular witness @v-anth")
		_, claimErr = f.mgr.ClaimTask(reqSing)
		requireGuidedBlockedErr(t, claimErr, "policy_weakening_blocked")

		// Compliant claim succeeds with both cross-family verifiers.
		claimed, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		noErr(t, err, "compliant strict cross-family claim succeeds")
		wantEq(t, len(claimed.RequiredWitnesses), 2, "expected 2 witnesses")
		wantTrue(t, slices.Contains(claimed.RequiredWitnesses, "v-anth") && slices.Contains(claimed.RequiredWitnesses, "v-goog"),
			"expected [v-anth v-goog], got %v", claimed.RequiredWitnesses)
	})

	t.Run("AllVerifiersPolicyBlocksStrategyDowngradeAndPreservesAllVerifiers", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "1")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-allv", "Guided All Verifiers", "Prevent weakening all_verifiers strategy",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DefaultWitnessStrategy = "all_verifiers"
			},
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.spawn("v2", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.spawn("v3", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.task("t1", "All-verifiers task")

		reqWeaken := ClaimTaskRequest{
			SwarmID:         f.id,
			CallerConvID:    f.coordConv,
			TaskName:        "t1",
			Assignee:        w.Name,
			WitnessStrategy: "least_loaded",
		}
		_, err := selectGuidedForTest(t, f, "t1", w.Name, reqWeaken)
		requireGuidedBlockedErr(t, err, "policy_weakening_blocked", "all_verifiers")
		_, claimErr := f.mgr.ClaimTask(reqWeaken)
		requireGuidedBlockedErr(t, claimErr, "policy_weakening_blocked")

		claimed, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		noErr(t, err, "all_verifiers claim succeeds")
		wantTrue(t, slices.Equal(claimed.RequiredWitnesses, []string{"v1", "v2", "v3"}),
			"expected all 3 verifiers [v1 v2 v3], got %v", claimed.RequiredWitnesses)
	})

	t.Run("DeadPinnedAnthropicWitnessBlockedWithoutSameFamilyReplacement", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "1")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-dead-pin", "Guided Dead Pinned Anthropic", "Block dead pinned Anthropic without Anthropic replacement",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DefaultWitnessStrategy = "cross_family"
				r.RequireStrictCrossFamily = true
			},
		)
		w := f.spawn("w1", RoleWorker, "")
		vAnth := f.spawn("v-anth", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Model = "claude-sonnet-4-5"
			r.StartParked = true
		})
		f.spawn("v-goog-1", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Model = "gemini-2.5-pro"
			r.StartParked = true
		})
		f.spawn("v-goog-2", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Model = "gemini-2.5-pro"
			r.StartParked = true
		})
		f.task("t1", "Pinned cross-family task", func(r *CreateTaskRequest) {
			r.Witnesses = []string{"v-anth", "v-goog-1"}
		})
		_, killErr := f.mgr.KillMember(context.Background(), f.id, f.coordConv, vAnth.Name, false)
		noErr(t, killErr, "KillMember")

		_, policyErr := selectGuidedForTest(t, f, "t1", w.Name, ClaimTaskRequest{TaskName: "t1"})
		requireGuidedBlockedErr(t, policyErr, "killed_pin", "@v-anth", "Anthropic")

		_, claimErr := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		requireGuidedBlockedErr(t, claimErr, "killed_pin")
	})
}

func TestGuidedWitness_PreservesStrongerPinnedPolicies(t *testing.T) {
	t.Run("PinnedMultiWitnessNeverDowngradedAndCannotBeWeakenedByOverride", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "1")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-pin-1", "Guided Stronger Pinned", "Preserve stronger pinned multi-witness policy",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DefaultWitnessCount = 1
			},
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.spawn("v2", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.spawn("v3", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.task("t1", "Task with stronger pinned 3-witness policy", func(r *CreateTaskRequest) {
			r.Witnesses = []string{"v1", "v2", "v3"}
		})

		// Coordinator override trying to weaken pinned 3-witness policy to 1 witness is blocked.
		reqWeaken := ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t1",
			Assignee:     w.Name,
			Witnesses:    []string{"v1"},
		}
		_, policyErr := selectGuidedForTest(t, f, "t1", w.Name, reqWeaken)
		requireGuidedBlockedErr(t, policyErr, "policy_weakening_blocked", "pinned required_witnesses quorum (3)")
		_, claimErr := f.mgr.ClaimTask(reqWeaken)
		requireGuidedBlockedErr(t, claimErr, "policy_weakening_blocked")

		// Normal claim preserves all 3 pinned witnesses (never downgraded to DefaultWitnessCount=1).
		claimed, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		noErr(t, err, "ClaimTask preserves stronger pinned 3-witness policy")
		wantTrue(t, slices.Equal(claimed.RequiredWitnesses, []string{"v1", "v2", "v3"}),
			"expected all 3 pinned witnesses [v1 v2 v3], got %v", claimed.RequiredWitnesses)
	})

	t.Run("ExplicitPluralStrongerThanDefaultPreserved", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "1")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-exp-1", "Guided Stronger Explicit", "Preserve stronger explicit plural witnesses",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.DefaultWitnessCount = 1
			},
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.spawn("v2", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.task("t1", "Task with explicit 2-witness override")

		claimed, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t1",
			Assignee:     w.Name,
			Witnesses:    []string{"v1", "v2"},
		})
		noErr(t, err, "ClaimTask preserves stronger explicit plural witnesses")
		wantTrue(t, slices.Equal(claimed.RequiredWitnesses, []string{"v1", "v2"}),
			"expected [v1 v2], got %v", claimed.RequiredWitnesses)
	})
}

func TestGuidedWitness_NamedReviewersRespectEveryConstraint(t *testing.T) {
	for _, tc := range []struct {
		name         string
		pins         []string
		request      ClaimTaskRequest
		strategy     string
		killPin      bool
		code, detail string
		legacy       []string
	}{
		{name: "SameSizeReplacement", pins: []string{"v1", "v2"}, request: ClaimTaskRequest{Witnesses: []string{"v2", "v3"}}, code: "policy_weakening_blocked", detail: "@v1", legacy: []string{"v2", "v3"}},
		{name: "LargerReplacement", pins: []string{"v1"}, request: ClaimTaskRequest{Witnesses: []string{"v2", "v3"}}, code: "policy_weakening_blocked", detail: "@v1", legacy: []string{"v2", "v3"}},
		{name: "KilledPinWithLiveAlternative", pins: []string{"v1", "v2"}, killPin: true, code: "killed_pin", detail: "@v1", legacy: []string{"v3", "v2"}},
		{name: "SingularCount", request: ClaimTaskRequest{Witness: "v1", WitnessCount: 2}, code: "policy_weakening_blocked", detail: "quorum (2)", legacy: []string{"v1"}},
		{name: "ExplicitCount", request: ClaimTaskRequest{Witnesses: []string{"v1", "v2"}, WitnessCount: 3}, code: "policy_weakening_blocked", detail: "quorum (3)", legacy: []string{"v1", "v2"}},
		{name: "PinnedCount", pins: []string{"v1"}, request: ClaimTaskRequest{WitnessCount: 2}, code: "policy_weakening_blocked", detail: "quorum (2)", legacy: []string{"v1"}},
		{name: "SwarmAllVerifiers", strategy: "all_verifiers", request: ClaimTaskRequest{Witness: "v1"}, code: "policy_weakening_blocked", detail: "all_verifiers", legacy: []string{"v1"}},
		{name: "RequestedAllVerifiers", pins: []string{"v1", "v2"}, request: ClaimTaskRequest{WitnessStrategy: "all_verifiers"}, code: "policy_weakening_blocked", detail: "@v3", legacy: []string{"v1", "v2"}},
		{name: "WorkerCannotStandIn", request: ClaimTaskRequest{Witness: "w2"}, code: "ineligible_witness", detail: "@w2", legacy: []string{"w2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(EnvGuidedReview, "1")
			f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
				"coord-gw-named", "Guided reviewer identity", "Keep every named witness and enforce stronger constraints",
				func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false); r.DefaultWitnessStrategy = tc.strategy },
			)
			w := f.spawn("w1", RoleWorker, "")
			f.spawn("w2", RoleWorker, "")
			for _, name := range []string{"v1", "v2", "v3"} {
				f.spawn(name, RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
			}
			f.task("t1", "Named reviewer checks", func(r *CreateTaskRequest) { r.Witnesses = slices.Clone(tc.pins) })
			if tc.killPin {
				_, err := f.mgr.KillMember(context.Background(), f.id, f.coordConv, "v1", false)
				noErr(t, err, "kill pinned witness")
			}
			req := tc.request
			req.SwarmID, req.CallerConvID, req.Assignee, req.TaskName = f.id, f.coordConv, w.Name, "t1"
			_, err := f.mgr.ClaimTask(req)
			requireGuidedBlockedErr(t, err, tc.code, tc.detail)
			rec := f.state().Tasks["t1"]
			if rec.Status != TaskStatusUnclaimed || !slices.Equal(rec.RequiredWitnesses, tc.pins) {
				t.Fatalf("failed claim changed task: %s %v", rec.Status, rec.RequiredWitnesses)
			}
			t.Setenv(EnvGuidedReview, "0")
			got, err := selectGuidedForTest(t, f, "t1", w.Name, req)
			noErr(t, err, "legacy selection")
			if !slices.Equal(got, tc.legacy) {
				t.Fatalf("legacy witnesses %v, want %v", got, tc.legacy)
			}
			if !tc.killPin {
				t.Setenv(EnvGuidedReview, "1")
				req.Witness, req.Witnesses = "", []string{"v2", "v1", "v3"}
				claimed, err := f.mgr.ClaimTask(req)
				noErr(t, err, "stronger named set")
				if !slices.Equal(claimed.RequiredWitnesses, req.Witnesses) {
					t.Fatalf("stronger named set lost: %v", claimed.RequiredWitnesses)
				}
			}
		})
	}
}

func TestGuidedWitness_LazyPoolTopUpWhenLocalCountBelowWantCount(t *testing.T) {
	t.Run("GuidedReviewTopsUpOneLocalWithPoolVerifierAndBalancesInFlight", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		h := newFastHarness(t)
		s0 := h.initSwarm("conv-pool-topup-root", "Pool TopUp Root", "Inherit pool verifiers when local count < wantCount", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.GuidedReview = true
			r.DefaultWitnessStrategy = "cross_family"
			r.RequireStrictCrossFamily = true
			r.DefaultWitnessCount = 2
		})
		s0.spawn("w-root", RoleWorker, "flash-next", parked)
		s0.spawn("v-pool-anth", RoleVerifier, "claude-sonnet-4-5", parked)
		s0.spawn("v-pool-goog", RoleVerifier, "gemini-2.5-pro", parked)
		s0.task("t-root", "Delegate to child", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/**"}
		})
		s0.claim("t-root", "w-root")

		s1 := s0.sprout("w-root", "t-root", "Child Partial Local", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.GuidedReview = true
			r.DefaultWitnessStrategy = "cross_family"
			r.RequireStrictCrossFamily = true
			r.DefaultWitnessCount = 2
		})
		cw := s1.spawn("cw1", RoleWorker, "flash-next", parked)
		// Enroll 1 local Google verifier so len(verifiers)==1 < wantCount==2.
		s1.spawn("v-local-goog", RoleVerifier, "gemini-2.5-pro", parked)
		s1.task("c1", "Needs 2 cross-family witnesses", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/a.go"}
		})

		claimed, err := h.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      s1.id,
			CallerConvID: cw.ConversationID,
			TaskName:     "c1",
		})
		noErr(t, err, "ClaimTask should attach pool verifiers when len(verifiers) < wantCount")
		wantEq(t, len(claimed.RequiredWitnesses), 2, "required witness count")
		wantTrue(t, slices.Contains(claimed.RequiredWitnesses, "v-pool-anth"),
			"expected Anthropic pool verifier attached, got %v", claimed.RequiredWitnesses)

		// Verify pool InFlight matches ONLY the pool verifiers actually selected (no leak for unselected pool verifier).
		poolInfos := s1.live().treeTracker.ListPoolVerifiers(s0.id)
		inFlightByName := make(map[string]int, len(poolInfos))
		for _, pv := range poolInfos {
			inFlightByName[pv.Name] = pv.InFlight
		}
		wantEq(t, inFlightByName["v-pool-anth"], 1, "selected pool verifier v-pool-anth InFlight")
		wantGoogInFlight := 0
		if slices.Contains(claimed.RequiredWitnesses, "v-pool-goog") {
			wantGoogInFlight = 1
		}
		wantEq(t, inFlightByName["v-pool-goog"], wantGoogInFlight, "v-pool-goog InFlight must match selection without leak")
	})

	t.Run("BlockedTopUpRollsBackPoolInFlightAndKeepsTaskUnclaimed", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		h := newFastHarness(t)
		s0 := h.initSwarm("conv-pool-rb-root", "Pool Rollback Root", "Rollback pool InFlight when strict policy blocks", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.GuidedReview = false
		})
		s0.spawn("w-root", RoleWorker, "flash-next", parked)
		// Pool has ONLY a Google verifier (no Anthropic).
		s0.spawn("v-pool-goog", RoleVerifier, "gemini-2.5-pro", parked)
		s0.task("t-root", "Delegate to child", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/**"}
		})
		s0.claim("t-root", "w-root")

		s1 := s0.sprout("w-root", "t-root", "Child Strict Blocked", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.GuidedReview = true
			r.DefaultWitnessStrategy = "cross_family"
			r.RequireStrictCrossFamily = true
			r.DefaultWitnessCount = 2
		})
		cw := s1.spawn("cw1", RoleWorker, "flash-next", parked)
		s1.spawn("v-local-goog", RoleVerifier, "gemini-2.5-pro", parked)
		s1.task("c1", "Blocked without Anthropic", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/b.go"}
		})

		_, err := h.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      s1.id,
			CallerConvID: cw.ConversationID,
			TaskName:     "c1",
		})
		requireGuidedBlockedErr(t, err, "strict_cross_family_unsatisfied", "Anthropic")
		wantEq(t, s1.state().Tasks["c1"].Status, TaskStatusUnclaimed, "blocked claim leaves task unclaimed")

		for _, pv := range s1.live().treeTracker.ListPoolVerifiers(s0.id) {
			wantEq(t, pv.InFlight, 0, "pool verifier %s InFlight rolled back on blocked claim", pv.Name)
		}
	})

	t.Run("SwarmGuidedReviewFlagProtectsPinsWithKilledPinAndUnavailableDistinction", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-gw-flag-pin", "Guided Flag Pins", "Protect pinned witnesses under guided_review=true",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.GuidedReview = true
			},
		)
		w := f.spawn("w1", RoleWorker, "flash-next")
		f.spawn("v1", RoleVerifier, "claude-sonnet-4-5", parked)
		f.spawn("v2", RoleVerifier, "gemini-2.5-pro", parked)
		f.spawn("v3", RoleVerifier, "claude-sonnet-4-5", parked)
		f.task("t_pin", "Pinned task", func(r *CreateTaskRequest) {
			r.Witnesses = []string{"v1", "v2"}
		})
		f.task("t_unpinned", "Unpinned task")

		// Non-pinned nonexistent witness keeps pinned_witness_unavailable.
		_, missingErr := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t_unpinned",
			Assignee:     w.Name,
			Witnesses:    []string{"v-nonexistent"},
		})
		requireGuidedBlockedErr(t, missingErr, "pinned_witness_unavailable", "@v-nonexistent")

		// Killing pinned v1 blocks claim with explicit ReasonCode="killed_pin" even though live same-family v3 exists.
		_, killErr := f.mgr.KillMember(context.Background(), f.id, f.coordConv, "v1", false)
		noErr(t, killErr, "KillMember(v1)")
		_, claimErr := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t_pin",
		})
		requireGuidedBlockedErr(t, claimErr, "killed_pin", "@v1")
		rec := f.state().Tasks["t_pin"]
		wantEq(t, rec.Status, TaskStatusUnclaimed, "killed_pin leaves task unclaimed")
		wantTrue(t, slices.Equal(rec.RequiredWitnesses, []string{"v1", "v2"}), "pinned witnesses preserved intact, got %v", rec.RequiredWitnesses)
	})
}
