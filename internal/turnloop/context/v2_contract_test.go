package context

import (
	"errors"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestNegotiateVersionV2V1AndUnknownFailClosed(t *testing.T) {
	v2 := PeerVersionAnnouncement{
		SchemaVersion:     SchemaVersionV2,
		VocabularyVersion: VocabularyVersionV2,
		VocabularyDigest:  VocabularyDigestV2(),
	}
	v1 := PeerVersionAnnouncement{
		SchemaVersion:     contract.SchemaVersion,
		VocabularyVersion: contract.VocabularyVersion,
		VocabularyDigest:  contract.VocabularyDigest(),
	}

	// v2 <-> v2 activates v2.
	out22, err := NegotiateVersion(v2, v2)
	if err != nil || out22.Mode != NegotiationV2Active || !out22.AllowV2Enforcement || out22.ShadowOnly {
		t.Fatalf("v2<->v2 negotiation failed: %+v err=%v", out22, err)
	}

	// Mixed v1 <-> v2 and v2 <-> v1 degrade cleanly to v1 shadow/off.
	for name, pair := range map[string][2]PeerVersionAnnouncement{
		"v2_local_v1_remote": {v2, v1},
		"v1_local_v2_remote": {v1, v2},
		"v1_local_v1_remote": {v1, v1},
	} {
		out, err := NegotiateVersion(pair[0], pair[1])
		if err != nil || out.Mode != NegotiationV1ShadowOff || out.AllowV2Enforcement || !out.ShadowOnly {
			t.Errorf("%s expected v1_shadow_off, got %+v err=%v", name, out, err)
		}
	}

	// Unknown schema, unknown vocabulary, or mismatched digest fail closed.
	for name, bad := range map[string]PeerVersionAnnouncement{
		"unknown_schema": {SchemaVersion: "nectere/turnloop-contract/v99", VocabularyVersion: VocabularyVersionV2},
		"unknown_vocab":  {SchemaVersion: SchemaVersionV2, VocabularyVersion: "nectere/turnloop-fari/v99"},
		"bad_digest":     {SchemaVersion: SchemaVersionV2, VocabularyVersion: VocabularyVersionV2, VocabularyDigest: "0000000000000000000000000000000000000000000000000000000000000000"},
	} {
		if _, err := NegotiateVersion(v2, bad); !errors.Is(err, contract.ErrIncompatibleSchema) && !errors.Is(err, contract.ErrIncompatibleVocabulary) {
			t.Errorf("%s must fail closed, got %v", name, err)
		}
	}
}

func TestV2PhaseOrderingConflictsAndUnknownActionRejection(t *testing.T) {
	// Unknown action is NEVER silently discarded.
	unknown := ActionV2{
		ActionID:      "act_unk",
		Kind:          ActionKindV2("invented_magic_op"),
		Dimension:     DimContextV2,
		AuthorityMode: contract.AuthorityProposalOnly,
		Reason:        ReasonCodeV2(contract.ReasonOK),
	}
	if err := unknown.Validate(); !errors.Is(err, ErrUnknownAction) {
		t.Fatalf("unknown action must fail ErrUnknownAction, got %v", err)
	}
	if err := ValidateActionCompatibilityV2([]ActionV2{unknown}); !errors.Is(err, ErrUnknownAction) {
		t.Fatalf("batch with unknown action must fail ErrUnknownAction, got %v", err)
	}

	// Incompatible pairs on shared subject fail closed.
	badPairs := [][2]ActionKindV2{
		{ActionRetireMemberV2, ActionAssignMemberV2},
		{ActionTaperModelV2, ActionContextCompactV2},
		{ActionJointModelCompact, ActionTaperModelV2},
		{ActionJointModelCompact, ActionContextCompactV2},
		{ActionContextRotateV2, ActionAssignMemberV2},
		{ActionContextRestoreV2, ActionContextDemoteV2},
		{ActionContextRestoreV2, ActionContextCompactV2},
		{ActionContextAdmitV2, ActionContextDemoteV2},
	}
	for _, p := range badPairs {
		actions := []ActionV2{
			{
				ActionID: "a1", Kind: p[0], Dimension: DimContextV2,
				Subject: contract.ActionSubject{MemberName: "w1", GroupID: "g1"},
				AuthorityMode: contract.AuthorityProposalOnly, Reason: ReasonCodeV2(contract.ReasonOK),
			},
			{
				ActionID: "a2", Kind: p[1], Dimension: DimContextV2,
				Subject: contract.ActionSubject{MemberName: "w1", GroupID: "g1"},
				AuthorityMode: contract.AuthorityProposalOnly, Reason: ReasonCodeV2(contract.ReasonOK),
			},
		}
		if err := ValidateActionCompatibilityV2(actions); !errors.Is(err, contract.ErrIncompatibleActions) {
			t.Errorf("pair (%s, %s) must fail ErrIncompatibleActions, got %v", p[0], p[1], err)
		}
	}

	// Verifier context mutations and active lease rewrites are denied by Fari v2 authority.
	if _, err := CheckActionAuthorityV2(ActionContextProjectV2, contract.RoleVerifier, true, true, false); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("verifier context_project must fail ErrAuthorityDenied, got %v", err)
	}
	if _, err := CheckActionAuthorityV2(ActionContextRestoreV2, contract.RoleVerifier, true, true, false); err != nil {
		t.Fatalf("verifier context_restore should pass authority, got %v", err)
	}
	if _, err := CheckActionAuthorityV2(ActionJointModelCompact, contract.RoleCoordinator, true, true, true); !errors.Is(err, contract.ErrActiveLeaseRewrite) {
		t.Fatalf("active lease rewrite must fail ErrActiveLeaseRewrite, got %v", err)
	}

	// Deterministic phase ordering: context_restore (rank 1) precedes retire (2),
	// dispatch (5), context_project (7), joint_model_compact (8), propose_settlement (9).
	unsorted := []ActionV2{
		{ActionID: "a_settle", Kind: ActionProposeSettlementV2, Dimension: DimCompletionV2, Subject: contract.ActionSubject{SwarmID: "s1"}, AuthorityMode: contract.AuthorityProposalOnly, Reason: ReasonCodeV2(contract.ReasonOK)},
		{ActionID: "a_joint", Kind: ActionJointModelCompact, Dimension: DimModelsV2, Subject: contract.ActionSubject{MemberName: "m1"}, AuthorityMode: contract.AuthorityAutoApply, Reason: ReasonCodeV2(contract.ReasonOK)},
		{ActionID: "a_proj", Kind: ActionContextProjectV2, Dimension: DimContextV2, Subject: contract.ActionSubject{GroupID: "g_other"}, AuthorityMode: contract.AuthorityAutoApply, Reason: ReasonCodeV2(contract.ReasonOK)},
		{ActionID: "a_disp", Kind: ActionAssignMemberV2, Dimension: DimWorkforceV2, Subject: contract.ActionSubject{MemberName: "m2"}, AuthorityMode: contract.AuthorityAutoApply, Reason: ReasonCodeV2(contract.ReasonOK)},
		{ActionID: "a_retire", Kind: ActionRetireMemberV2, Dimension: DimWorkforceV2, Subject: contract.ActionSubject{MemberName: "m3"}, AuthorityMode: contract.AuthorityAutoApply, Reason: ReasonCodeV2(contract.ReasonOK)},
		{ActionID: "a_restore", Kind: ActionContextRestoreV2, Dimension: DimContextV2, Subject: contract.ActionSubject{GroupID: "g_restore"}, AuthorityMode: contract.AuthorityAutoApply, Reason: ReasonCodeV2("restore_requested")},
	}
	sorted, err := SortActionsForExecutionV2(unsorted)
	if err != nil {
		t.Fatalf("SortActionsForExecutionV2: %v", err)
	}
	wantOrder := []string{"a_restore", "a_retire", "a_disp", "a_proj", "a_joint", "a_settle"}
	for i, wantID := range wantOrder {
		if sorted[i].ActionID != wantID {
			t.Fatalf("sorted[%d] = %s, want %s (full=%v)", i, sorted[i].ActionID, wantID, sorted)
		}
	}
}

func TestReplayV1SnapshotAcrossCanonicalFixtures(t *testing.T) {
	fixtures, err := contract.BuildCanonicalGoldenFixtures()
	if err != nil {
		t.Fatalf("BuildCanonicalGoldenFixtures: %v", err)
	}
	for _, tc := range fixtures.FivePlusSixty.Cases {
		beforeV1Digest, err := tc.Snapshot.CanonicalDigest()
		if err != nil {
			t.Fatalf("%s v1 CanonicalDigest: %v", tc.Name, err)
		}
		v2Batch, err := ReplayV1Snapshot(tc.Snapshot, tc.ExpectedDecision)
		if err != nil {
			t.Fatalf("%s ReplayV1Snapshot: %v", tc.Name, err)
		}
		if !v2Batch.ReplayFromV1 || !v2Batch.ShadowOnly {
			t.Fatalf("%s expected ReplayFromV1=true and ShadowOnly=true", tc.Name)
		}
		if v2Batch.Dispositions.Context.Dimension != DimContextV2 || v2Batch.Dispositions.Context.Status != contract.DispositionKeep {
			t.Fatalf("%s unexpected Context disposition: %+v", tc.Name, v2Batch.Dispositions.Context)
		}
		if len(v2Batch.Actions) != len(tc.ExpectedDecision.Actions) {
			t.Fatalf("%s lost actions on replay: %d != %d", tc.Name, len(v2Batch.Actions), len(tc.ExpectedDecision.Actions))
		}
		if _, err := v2Batch.CanonicalDigest(); err != nil {
			t.Fatalf("%s v2 CanonicalDigest: %v", tc.Name, err)
		}
		afterV1Digest, _ := tc.Snapshot.CanonicalDigest()
		if beforeV1Digest != afterV1Digest {
			t.Fatalf("%s ReplayV1Snapshot mutated v1 digest", tc.Name)
		}
	}
}

func TestV2ActionAndBatchUnknownFallbackSafetyInvariants(t *testing.T) {
	// 1. Negative slot counts on ActionV2 must be rejected.
	negCases := []struct {
		name   string
		params contract.ActionParams
	}{
		{name: "reuse_idle_count", params: contract.ActionParams{ReuseIdleCount: -1}},
		{name: "spawn_batch_count", params: contract.ActionParams{SpawnBatchCount: -1}},
		{name: "target_slots", params: contract.ActionParams{TargetSlots: -1}},
	}
	for _, tc := range negCases {
		act := ActionV2{
			ActionID:      "act_neg_" + tc.name,
			Kind:          ActionAssignMemberV2,
			Dimension:     DimWorkforceV2,
			Subject:       contract.ActionSubject{MemberName: "w1"},
			AuthorityMode: contract.AuthorityProposalOnly,
			Reason:        ReasonCodeV2(contract.ReasonOK),
			Params:        tc.params,
		}
		if err := act.Validate(); !errors.Is(err, contract.ErrInvalidDecision) {
			t.Errorf("%s: expected ErrInvalidDecision for negative slot count, got %v", tc.name, err)
		}
	}

	// Build a baseline valid DecisionBatchV2 using canonical snapshot metadata.
	fixtures, err := contract.BuildCanonicalGoldenFixtures()
	if err != nil {
		t.Fatalf("BuildCanonicalGoldenFixtures: %v", err)
	}
	tc0 := fixtures.FivePlusSixty.Cases[0]
	base, err := ReplayV1Snapshot(tc0.Snapshot, tc0.ExpectedDecision)
	if err != nil {
		t.Fatalf("ReplayV1Snapshot: %v", err)
	}
	base.ReplayFromV1 = false
	base.ShadowOnly = false

	// 2. Under Unknown disposition (including DimContextV2 Unknown) OR Fallback=true,
	// speculative/mutating actions must fail closed, while ActionContextRestoreV2 remains permitted.
	validSplit := &contract.SplitSpec{
		ParentTaskName: "t_parent",
		ParentPlanHead: "plan_01",
		Children: []contract.SplitChildSpec{
			{ChildTaskName: "t_c1", InputPinDigest: "d1", IsolatedOutputSlot: "out1", AcceptanceCriteria: "ok"},
			{ChildTaskName: "t_c2", InputPinDigest: "d2", IsolatedOutputSlot: "out2", AcceptanceCriteria: "ok"},
		},
		JoinTaskName:          "t_join",
		JoinOwner:             "coord",
		ReviewPolicyPreserved: true,
	}
	validMerge := &contract.MergeSpec{
		SourceTaskNames:          []string{"t1", "t2"},
		MergedTaskName:           "t_merged",
		PreservesAllChecks:       true,
		PreservesProvenanceLinks: true,
	}
	validSpec := &contract.SpeculationSpec{
		GroupID:          "spec_grp_1",
		BudgetLimitUnits: 100,
		Hypothesis:       "parallel branch faster",
		EvidenceTarget:   "verified_output",
		StopRule:         "first_verified",
		SafeCancellation: true,
	}
	forbiddenKinds := []struct {
		kind   ActionKindV2
		dim    DimensionV2
		subj   contract.ActionSubject
		params contract.ActionParams
	}{
		{kind: ActionAssignMemberV2, dim: DimWorkforceV2, subj: contract.ActionSubject{MemberName: "w1"}, params: contract.ActionParams{Speculation: validSpec}},
		{kind: ActionSplitTaskV2, dim: DimGraphV2, subj: contract.ActionSubject{TaskName: "t1"}, params: contract.ActionParams{Split: validSplit}},
		{kind: ActionMergeTasksV2, dim: DimGraphV2, subj: contract.ActionSubject{TaskName: "t1"}, params: contract.ActionParams{Merge: validMerge}},
		{kind: ActionProposeSettlementV2, dim: DimCompletionV2, subj: contract.ActionSubject{SwarmID: "s1"}},
		{kind: ActionContextAdmitV2, dim: DimContextV2, subj: contract.ActionSubject{GroupID: "grp1"}},
		{kind: ActionContextDemoteV2, dim: DimContextV2, subj: contract.ActionSubject{GroupID: "grp1"}},
		{kind: ActionContextProjectV2, dim: DimContextV2, subj: contract.ActionSubject{GroupID: "grp1"}},
		{kind: ActionContextCompactV2, dim: DimContextV2, subj: contract.ActionSubject{GroupID: "grp1"}},
		{kind: ActionContextRotateV2, dim: DimContextV2, subj: contract.ActionSubject{MemberName: "w1"}},
		{kind: ActionJointModelCompact, dim: DimModelsV2, subj: contract.ActionSubject{MemberName: "w1"}},
		{kind: ActionContextEffortV2, dim: DimContextV2, subj: contract.ActionSubject{MemberName: "w1"}},
	}

	for _, mode := range []string{"baseline_ok", "context_unknown", "fallback"} {
		for _, fc := range forbiddenKinds {
			b := base
			b.NoChangeReason = ""
			b.NoChangeExplanation = ""
			if mode == "context_unknown" {
				b.Dispositions.Context = DimensionDispositionV2{
					Dimension: DimContextV2,
					Status:    contract.DispositionUnknown,
					Reason:    ReasonCodeV2(contract.ReasonMissingEvidence),
				}
			} else if mode == "fallback" {
				b.Fallback = true
			}
			b.Actions = []ActionV2{{
				ActionID:      "act_forbid_" + string(fc.kind),
				Kind:          fc.kind,
				Dimension:     fc.dim,
				Subject:       fc.subj,
				AuthorityMode: contract.AuthorityProposalOnly,
				Reason:        ReasonCodeV2(contract.ReasonOK),
				Params:        fc.params,
			}}
			err := b.Validate()
			if mode == "baseline_ok" {
				if err != nil {
					t.Errorf("%s + %s: expected baseline valid batch, got %v", mode, fc.kind, err)
				}
			} else if !errors.Is(err, contract.ErrInvalidDecision) {
				t.Errorf("%s + %s: expected ErrInvalidDecision, got %v", mode, fc.kind, err)
			}
		}

		// Recovery escape hatch ActionContextRestoreV2 remains valid under unknown/fallback.
		bRestore := base
		bRestore.NoChangeReason = ""
		bRestore.NoChangeExplanation = ""
		if mode == "context_unknown" {
			bRestore.Dispositions.Context = DimensionDispositionV2{
				Dimension: DimContextV2,
				Status:    contract.DispositionUnknown,
				Reason:    ReasonCodeV2(contract.ReasonMissingEvidence),
			}
		} else {
			bRestore.Fallback = true
		}
		bRestore.Actions = []ActionV2{{
			ActionID:      "act_restore_ok",
			Kind:          ActionContextRestoreV2,
			Dimension:     DimContextV2,
			Subject:       contract.ActionSubject{GroupID: "grp_restore"},
			AuthorityMode: contract.AuthorityAutoApply,
			Reason:        "restore_requested",
		}}
		if err := bRestore.Validate(); err != nil {
			t.Errorf("%s + ActionContextRestoreV2 should remain valid, got %v", mode, err)
		}
	}
}
