package lifecycle

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestEligibilityGuardsLifecycleTransitions(t *testing.T) {
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	const wantSHA = "policy-sha-1"

	t.Run("ApplyClaim", func(t *testing.T) {
		current := &model.TaskRecord{Name: "t1", TaskID: "tid-1", Status: model.TaskStatusUnclaimed}
		base := ClaimTransition{
			Expected: VersionOf(current), Assignee: "w1", Witnesses: []string{"v1"}, Now: now,
			Receipt: ClaimReceipt{Lease: nex.TaskLease{TaskID: "tid-1", ProtocolID: "p1", Generation: 1}, ProtocolHead: "h1"},
		}
		// Zero-value struct remains backward-compatible.
		if _, err := ApplyClaim(current, base); err != nil {
			t.Fatalf("zero-value ClaimTransition failed: %v", err)
		}
		// EnforceEligibility with !Allowed fails.
		enforcedDeny := base
		enforcedDeny.EnforceEligibility = true
		if _, err := ApplyClaim(current, enforcedDeny); err == nil {
			t.Fatal("EnforceEligibility=true with zero ModelGuide must fail")
		}
		// Populated ModelGuide with !Allowed fails even without EnforceEligibility.
		popDeny := base
		popDeny.ModelGuide = policy.Advice{Model: "review-specialist", Reason: "denied", Allowed: false}
		if _, err := ApplyClaim(current, popDeny); err == nil {
			t.Fatal("populated denied ModelGuide must fail")
		}
		// ExpectedPolicySHA mismatch fails even when Allowed=true.
		badSHA := base
		badSHA.ModelGuide = policy.Advice{Model: "flash", Allowed: true}
		badSHA.PolicySHA = "stale-sha"
		badSHA.ExpectedPolicySHA = wantSHA
		if _, err := ApplyClaim(current, badSHA); err == nil {
			t.Fatal("mismatched PolicySHA must fail")
		}
		// Missing PolicySHA with ExpectedPolicySHA fails.
		missingSHA := badSHA
		missingSHA.PolicySHA = ""
		if _, err := ApplyClaim(current, missingSHA); err == nil {
			t.Fatal("missing PolicySHA with ExpectedPolicySHA must fail")
		}
		// Matching PolicySHA + Allowed=true + EnforceEligibility=true succeeds.
		okIn := badSHA
		okIn.PolicySHA = wantSHA
		okIn.EnforceEligibility = true
		res, err := ApplyClaim(current, okIn)
		if err != nil {
			t.Fatalf("valid enforced ApplyClaim failed: %v", err)
		}
		if res.Task.Status != model.TaskStatusActive || !res.Task.ModelGuide.Allowed {
			t.Fatalf("unexpected ApplyClaim result: %+v", res.Task)
		}
	})

	t.Run("AdaptMemberModel", func(t *testing.T) {
		a, mem, t0 := adaptationFixture()
		base := AutomaticModelChange{
			Expected: ObserveMemberModel(mem), Kind: ModelAnneal,
			Enum: "lower", Requested: "lower", PreviousModel: "initial", Now: t0.Add(time.Second),
		}
		for _, tc := range []struct {
			name string
			mut  func(*AutomaticModelChange)
		}{
			{"enforce_nil_guide", func(c *AutomaticModelChange) { c.EnforceEligibility = true }},
			{"enforce_denied", func(c *AutomaticModelChange) {
				c.EnforceEligibility = true
				c.ModelGuide = &policy.Advice{Model: "lower", Allowed: false, Reason: "blocked"}
			}},
			{"populated_denied", func(c *AutomaticModelChange) {
				c.ModelGuide = &policy.Advice{Digest: "abc", Allowed: false}
			}},
			{"policy_sha_only_denied", func(c *AutomaticModelChange) {
				c.PolicySHA = wantSHA
				c.ModelGuide = &policy.Advice{Allowed: false}
			}},
			{"sha_mismatch", func(c *AutomaticModelChange) {
				c.ModelGuide = &policy.Advice{Model: "lower", Allowed: true}
				c.PolicySHA = "wrong"
				c.ExpectedPolicySHA = wantSHA
			}},
		} {
			cmd := base
			tc.mut(&cmd)
			if _, err := a.AdaptMemberModel(cmd); err == nil {
				t.Fatalf("%s: expected rejection", tc.name)
			}
			if got := a.Member(mem.Name); got.ModelEnum != "initial" || got.AnnealStep != 0 {
				t.Fatalf("%s: rejected AdaptMemberModel mutated member: %+v", tc.name, got)
			}
		}
		okCmd := base
		okCmd.EnforceEligibility = true
		okCmd.PolicySHA = wantSHA
		okCmd.ExpectedPolicySHA = wantSHA
		okCmd.ModelGuide = &policy.Advice{Model: "lower", Allowed: true}
		if _, err := a.AdaptMemberModel(okCmd); err != nil {
			t.Fatalf("valid AdaptMemberModel failed: %v", err)
		}
		// Zero-value struct remains backward-compatible.
		cur := a.Member(mem.Name)
		if _, err := a.AdaptMemberModel(AutomaticModelChange{
			Expected: ObserveMemberModel(cur), Kind: ModelCascade, Enum: "compat", Now: t0.Add(2 * time.Second),
		}); err != nil {
			t.Fatalf("zero-value AdaptMemberModel failed: %v", err)
		}
	})

	t.Run("SwitchMemberModelAndRestoreSnapshot", func(t *testing.T) {
		a, mem, t0 := adaptationFixture()
		orig := a.Member(mem.Name)
		base := MemberModelSwitch{Expected: ObserveEnrollment(mem), Enum: "next", Requested: "next", Now: t0.Add(time.Second)}

		enforcedNil := base
		enforcedNil.EnforceEligibility = true
		if _, err := a.SwitchMemberModel(enforcedNil); err == nil {
			t.Fatal("SwitchMemberModel EnforceEligibility with nil ModelGuide must fail")
		}
		popDeny := base
		popDeny.ModelGuide = &policy.Advice{Reason: "deny:domain_exclusion", Allowed: false}
		if _, err := a.SwitchMemberModel(popDeny); err == nil {
			t.Fatal("SwitchMemberModel populated denied ModelGuide must fail")
		}
		badSHA := base
		badSHA.ModelGuide = &policy.Advice{Model: "next", Allowed: true}
		badSHA.PolicySHA = "other"
		badSHA.ExpectedPolicySHA = wantSHA
		if _, err := a.SwitchMemberModel(badSHA); err == nil {
			t.Fatal("SwitchMemberModel mismatched PolicySHA must fail")
		}
		if a.Member(mem.Name).ModelEnum != "initial" {
			t.Fatal("rejected SwitchMemberModel mutated member")
		}
		// Zero-value struct stays compatible.
		if _, err := a.SwitchMemberModel(base); err != nil {
			t.Fatalf("zero-value SwitchMemberModel failed: %v", err)
		}
		if err := a.ParkEnrollmentCursors(ObserveEnrollment(mem), 42); err != nil {
			t.Fatalf("ParkEnrollmentCursors: %v", err)
		}
		restored, err := a.RestoreMemberModelSnapshot(ObserveEnrollment(mem), orig)
		if err != nil {
			t.Fatalf("RestoreMemberModelSnapshot: %v", err)
		}
		if restored.ModelEnum != "initial" || restored.LastReadSeq != 42 {
			t.Fatalf("RestoreMemberModelSnapshot clobbered unrelated cursor or missed model: %+v", restored)
		}
	})
}
