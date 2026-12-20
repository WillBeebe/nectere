package contextelastic

import (
	"errors"
	"testing"
	"time"
)

func validSealedHandoff(now time.Time) SessionHandoff {
	h := SessionHandoff{
		SchemaVersion:          SchemaVersion,
		HandoffID:              "hnd_01",
		ScopeID:                "scope_main",
		FromSessionIncarnation: "sess_old_01",
		TaskID:                 "task_impl_01",
		TaskGeneration:         1,
		PlanHead:               "plan_head_01",
		AuthorityEpoch:         2,
		ConstraintSummaries:    []string{"preserve stdlib leaf boundary; mode defaults off"},
		ActiveScopeRefs: []ScopeHandle{{
			HandleID:      "hdl_spec",
			ScopeID:       "scope_main",
			SourceKind:    "spec_view",
			SourceVersion: 1,
			OriginRole:    "worker",
			Purpose:       "implementation",
			Trust:         TrustAuthoritative,
			ExpiresAt:     now.Add(time.Hour),
		}},
		AcceptedOutputRefs:       []string{"art_p0a", "art_p0b"},
		OpenProblems:             []string{"wire recovery unit tests"},
		DependencyVersions:       map[string]uint64{"types_contract": 2},
		NextAction:               "claim next ready verification task",
		VerificationRequirements: []string{"go test -count=1 ./internal/contextelastic/... passes"},
		CreatedAt:                now,
	}
	if err := h.Seal(); err != nil {
		panic(err)
	}
	return h
}

func validRotationPreconditions() RotationPreconditions {
	return RotationPreconditions{
		AtIdleBoundary:      true,
		SupportedAtomicBind: true,
		ReversibleRoute:     true,
		CurrentPlanHead:     "plan_head_01",
		CurrentEpoch:        2,
	}
}

func TestSessionHandoffImmutabilityAndScratchRejection(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	h := validSealedHandoff(now)
	if err := h.Validate(); err != nil {
		t.Fatalf("sealed handoff validation failed: %v", err)
	}

	// Tampering invalidates immutable Digest.
	tampered := h.Clone()
	tampered.NextAction = "skip tests"
	if err := tampered.Validate(); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("tampered handoff must fail digest validation, got %v", err)
	}

	// Raw scratch, hidden reasoning, and raw paths are rejected fail-closed.
	for name, bad := range map[string]string{
		"scratch":          "scratch: temporary hypothesis",
		"hidden_reasoning": "private_reasoning: internal thoughts",
		"thought_tag":      "<thought>secret</thought>",
		"raw_path":         "check /tmp/secret.log",
	} {
		badH := validSealedHandoff(now)
		badH.NextAction = bad
		if err := badH.Seal(); !errors.Is(err, ErrPublicSafetyViolation) {
			t.Errorf("%s: expected ErrPublicSafetyViolation, got %v", name, err)
		}
	}
}

func TestRotationStateMachinePhasesAndFences(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	h := validSealedHandoff(now)
	pre := validRotationPreconditions()

	// Happy path: Prepare -> Validate -> AtomicBind -> Release.
	r := NewRotationStateMachine()
	if err := r.Prepare(h, "sess_fresh_02", pre); err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	check := HandoffReconstructionCheck{
		Digest:             h.Digest,
		TaskID:             h.TaskID,
		TaskGeneration:     h.TaskGeneration,
		PlanHead:           h.PlanHead,
		AuthorityEpoch:     h.AuthorityEpoch,
		AcceptedOutputRefs: []string{"art_p0b", "art_p0a"},
		VerificationReqs:   h.VerificationRequirements,
	}
	if err := r.Validate(check, pre); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if err := r.AtomicBind("task_next_02", 1, pre); err != nil {
		t.Fatalf("AtomicBind: %v", err)
	}
	if err := r.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if r.State != RotationReleased || len(r.History) != 5 {
		t.Fatalf("unexpected rotation final state=%s history=%v", r.State, r.History)
	}
	if err := r.Abandon(ReasonNoChange); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("cannot abandon after release, got %v", err)
	}

	// Reusing old session incarnation fails Prepare.
	rReuse := NewRotationStateMachine()
	if err := rReuse.Prepare(h, h.FromSessionIncarnation, pre); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("non-fresh session incarnation must fail, got %v", err)
	}

	// Unsupported atomic rebind or unsafe fence blocks Prepare.
	noRebind := pre
	noRebind.SupportedAtomicBind = false
	if err := NewRotationStateMachine().Prepare(h, "sess_fresh_03", noRebind); !errors.Is(err, ErrUnsupportedAction) {
		t.Fatalf("unsupported atomic rebind must fail, got %v", err)
	}
	for name, mut := range map[string]func(*RotationPreconditions){
		"not_idle":      func(p *RotationPreconditions) { p.AtIdleBoundary = false },
		"streaming":     func(p *RotationPreconditions) { p.Streaming = true },
		"pending_vote":  func(p *RotationPreconditions) { p.PendingReviewOrVote = true },
		"other_leases":  func(p *RotationPreconditions) { p.OtherActiveLeases = true },
		"epoch_drifted": func(p *RotationPreconditions) { p.CurrentEpoch = 99 },
	} {
		badPre := pre
		mut(&badPre)
		if err := NewRotationStateMachine().Prepare(h, "sess_fresh_04", badPre); !errors.Is(err, ErrPolicyDenied) {
			t.Errorf("%s: expected ErrPolicyDenied, got %v", name, err)
		}
	}

	// Skipping phases fails with ErrInvalidTransition.
	rSkip := NewRotationStateMachine()
	_ = rSkip.Prepare(h, "sess_fresh_05", pre)
	if err := rSkip.AtomicBind("task_x", 1, pre); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("AtomicBind before Validate must fail, got %v", err)
	}

	// Already reassigned at AtomicBind transitions cleanly to RotationAbandoned.
	rRace := NewRotationStateMachine()
	_ = rRace.Prepare(h, "sess_fresh_06", pre)
	_ = rRace.Validate(check, pre)
	reassigned := pre
	reassigned.AlreadyReassigned = true
	if err := rRace.AtomicBind("task_next_02", 1, reassigned); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("reassigned AtomicBind must fail, got %v", err)
	}
	if rRace.State != RotationAbandoned || rRace.AbandonReason != ReasonStaleRevision {
		t.Fatalf("expected abandoned state after reassignment race, got state=%s reason=%s", rRace.State, rRace.AbandonReason)
	}
}
