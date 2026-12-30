package lifecycle

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestMemberCursorGuardedTransitions(t *testing.T) {
	now := time.Now().UTC()
	const wantSHA = "policy-sha-current"

	newAgg := func(state string, waiting bool) (*Aggregate, EnrollmentObservation) {
		var a Aggregate
		a.RestoreMetadata(&model.SwarmSnapshot{Status: model.SwarmStatusActive, BoardSeq: 12})
		m := &model.MemberRecord{
			Name:            "w1",
			Role:            "worker",
			ConversationID:  "conv-w1",
			PublicID:        "pub-w1",
			CreatedAt:       now,
			State:           state,
			WaitingExplicit: waiting,
			BlockedOnPkg:    "./internal/x",
			PostCount:       2,
		}
		a.RestoreMembers(map[string]*model.MemberRecord{"w1": m})
		return &a, ObserveEnrollment(m)
	}

	badGuards := []struct {
		name  string
		guard MemberCursorGuard
	}{
		{"zero_value", MemberCursorGuard{}},
		{"missing_policy_sha", MemberCursorGuard{ExpectedPolicySHA: wantSHA, Allowed: true}},
		{"missing_expected_sha", MemberCursorGuard{PolicySHA: wantSHA, Allowed: true}},
		{"stale_policy_sha", MemberCursorGuard{PolicySHA: "policy-sha-old", ExpectedPolicySHA: wantSHA, Allowed: true}},
		{"disallowed", MemberCursorGuard{PolicySHA: wantSHA, ExpectedPolicySHA: wantSHA, Code: "deny:domain_exclusion", Reason: "blocked", Allowed: false}},
	}
	okGuard := MemberCursorGuard{PolicySHA: wantSHA, ExpectedPolicySHA: wantSHA, Allowed: true}

	for _, tc := range badGuards {
		t.Run("resume_"+tc.name, func(t *testing.T) {
			a, obs := newAgg(model.MemberStateWaiting, true)
			if _, err := a.ResumeMemberForWorkGuarded(obs, true, now.Add(time.Second), tc.guard); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			got := a.Member("w1")
			if got.State != model.MemberStateWaiting || !got.WaitingExplicit || got.BlockedOnPkg == "" {
				t.Fatalf("state mutated on rejected resume: %+v", got)
			}
		})
		t.Run("recover_ghost_"+tc.name, func(t *testing.T) {
			a, obs := newAgg(model.MemberStateWorking, false)
			if _, err := a.RecoverGhostWorkingMemberGuarded(obs, now.Add(time.Second), tc.guard); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			got := a.Member("w1")
			if got.State != model.MemberStateWorking || got.WaitingExplicit {
				t.Fatalf("state mutated on rejected ghost recovery: %+v", got)
			}
		})
		t.Run("apply_wait_"+tc.name, func(t *testing.T) {
			a, obs := newAgg(model.MemberStateWaiting, true)
			if _, err := a.ApplyMemberWaitGuarded(MemberWaitCommand{
				Expected: obs, Decision: WaitWorkReady, WakeMode: "mentions", Now: now.Add(time.Second),
			}, tc.guard); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			got := a.Member("w1")
			if got.State != model.MemberStateWaiting || !got.WaitingExplicit {
				t.Fatalf("state mutated on rejected wait transition: %+v", got)
			}
		})
		t.Run("board_post_"+tc.name, func(t *testing.T) {
			a, obs := newAgg(model.MemberStateWaiting, true)
			if _, err := a.RecordBoardPostGuarded(obs, now.Add(time.Second), tc.guard); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			got := a.Member("w1")
			if got.State != model.MemberStateWaiting || !got.WaitingExplicit || got.PostCount != 2 {
				t.Fatalf("state mutated on rejected board post: %+v", got)
			}
		})
	}

	// Positive path for all 4 guarded transitions with matching PolicySHA and Allowed=true.
	a, obs := newAgg(model.MemberStateWaiting, true)
	if got, err := a.ResumeMemberForWorkGuarded(obs, true, now.Add(time.Second), okGuard); err != nil || got.State != model.MemberStateWorking || got.WaitingExplicit {
		t.Fatalf("ResumeMemberForWorkGuarded failed: got=%+v err=%v", got, err)
	}
	a, obs = newAgg(model.MemberStateWorking, false)
	if got, err := a.RecoverGhostWorkingMemberGuarded(obs, now.Add(time.Second), okGuard); err != nil || got.State != model.MemberStateWaiting || !got.WaitingExplicit {
		t.Fatalf("RecoverGhostWorkingMemberGuarded failed: got=%+v err=%v", got, err)
	}
	a, obs = newAgg(model.MemberStateWaiting, true)
	if got, err := a.ApplyMemberWaitGuarded(MemberWaitCommand{
		Expected: obs, Decision: WaitWorkReady, WakeMode: "mentions", Now: now.Add(time.Second),
	}, okGuard); err != nil || got.State != model.MemberStateWorking || got.WaitingExplicit {
		t.Fatalf("ApplyMemberWaitGuarded failed: got=%+v err=%v", got, err)
	}
	a, obs = newAgg(model.MemberStateWaiting, true)
	if got, err := a.RecordBoardPostGuarded(obs, now.Add(time.Second), okGuard); err != nil || got.State != model.MemberStateWorking || got.WaitingExplicit || got.PostCount != 3 {
		t.Fatalf("RecordBoardPostGuarded failed: got=%+v err=%v", got, err)
	}
}
