package shadow

import (
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func loadGoldenBaseSnapshot(t *testing.T) contract.DecisionSnapshot {
	t.Helper()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	if len(fixtures.FivePlusSixty.Cases) == 0 {
		t.Fatal("LoadGoldenFixtures returned zero FivePlusSixty cases")
	}
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	snap.Frontier.EligibleReviews = []contract.EligibleReviewView{
		{
			ReviewID:   "rev-01",
			TaskName:   "task-review-01",
			Generation: 2,
			ProfileID:  snap.Frontier.ReadyTasks[0].ProfileID,
			Vector:     snap.Frontier.ReadyTasks[0].Vector,
		},
		{
			ReviewID:   "rev-02",
			TaskName:   "task-review-02",
			Generation: 3,
			ProfileID:  snap.Frontier.ReadyTasks[0].ProfileID,
			Vector:     snap.Frontier.ReadyTasks[0].Vector,
		},
	}
	snap.TaskGenerations = map[string]uint64{
		"task-review-01": 2,
		"task-review-02": 3,
	}
	snap.QuotaRev = 5
	snap.Quota.QuotaRev = 5
	snap.Quota.BudgetRemainingPct = 80
	snap.Quota.QuotaRemainingPct = 80
	return snap
}

func TestProfileAllowedSlotPairsEnforcement(t *testing.T) {
	t.Parallel()

	baseProf := DefaultProfileSpec(DefaultScope())
	if got := baseProf.AllowedSlotPairs; len(got) != 1 || got[0].Capability != SlotCapabilityReview || got[0].Purpose != SlotPurposeStartVerify {
		t.Fatalf("unexpected DefaultProfileSpec AllowedSlotPairs: %+v", got)
	}

	// Legacy AllowedSlotPairs == nil still falls back to cartesian product in Mater;
	// non-nil empty []CapabilityPurpose{} disables all slot pairs and rejects binding.
	emptyPairs := baseProf
	emptyPairs.AllowedSlotPairs = []kernel.CapabilityPurpose{}
	if _, err := NewEvaluatorWithProfile(ShadowConfig{}, emptyPairs); !errors.Is(err, kernel.ErrInvalidProfile) && !errors.Is(err, kernel.ErrBinding) {
		t.Fatalf("empty AllowedSlotPairs error = %v, want ErrInvalidProfile or ErrBinding", err)
	}

	wrongPurpose := baseProf
	wrongPurpose.AllowedSlotPairs = []kernel.CapabilityPurpose{{Capability: SlotCapabilityReview, Purpose: "mutate_state"}}
	if _, err := NewEvaluatorWithProfile(ShadowConfig{}, wrongPurpose); !errors.Is(err, kernel.ErrInvalidProfile) {
		t.Fatalf("mismatched AllowedSlotPairs error = %v, want ErrInvalidProfile (disallowed purpose)", err)
	}

	// Even when AllowedRights and AllowedPurposes permit both individually,
	// restricting AllowedSlotPairs to a different pair fails kernel.Bind with ErrBinding.
	restrictedPair := baseProf
	restrictedPair.Manifest.AllowedRights = []string{SlotCapabilityReview, "other_right"}
	restrictedPair.AllowedPurposes = []string{SlotPurposeStartVerify, "other_purpose"}
	restrictedPair.AllowedSlotPairs = []kernel.CapabilityPurpose{{Capability: "other_right", Purpose: "other_purpose"}}
	if _, err := NewEvaluatorWithProfile(ShadowConfig{}, restrictedPair); !errors.Is(err, kernel.ErrBinding) {
		t.Fatalf("disjoint AllowedSlotPairs bind error = %v, want ErrBinding", err)
	}

	ev, err := NewEvaluator(ShadowConfig{})
	if err != nil {
		t.Fatalf("NewEvaluator: %v", err)
	}
	snap := loadGoldenBaseSnapshot(t)
	res, err := ev.EvaluateShadow(snap, ShadowInputOptions{})
	if err != nil {
		t.Fatalf("EvaluateShadow: %v", err)
	}
	if len(res.Slots) != 1 || res.Slots[0].Name != SlotStartVerification ||
		res.Slots[0].Capability != SlotCapabilityReview || res.Slots[0].Purpose != SlotPurposeStartVerify {
		t.Fatalf("unexpected emitted slots: %+v", res.Slots)
	}
	if res.OperationIDs[SlotStartVerification] == "" {
		t.Fatal("missing deterministic OperationID for start_verification slot")
	}
}

func TestAbsentVsZeroQuotaAndPriorContext(t *testing.T) {
	t.Parallel()

	ev, err := NewEvaluator(ShadowConfig{})
	if err != nil {
		t.Fatalf("NewEvaluator: %v", err)
	}
	base := loadGoldenBaseSnapshot(t)

	// 1. Absent / unconfigured quota (QuotaRev == 0, pct == 0 -> NOT exhausted).
	unsetSnap := base.Clone()
	unsetSnap.SnapshotID = "snap-quota-unset"
	unsetSnap.TriggerEventID = "ev-quota-unset"
	unsetSnap.QuotaRev = 0
	unsetSnap.Quota = contract.QuotaSnapshot{}
	unsetRes, err := ev.EvaluateShadow(unsetSnap, ShadowInputOptions{})
	if err != nil {
		t.Fatalf("EvaluateShadow(unset): %v", err)
	}
	if unsetRes.Availability.QuotaConfigured || unsetRes.Availability.BudgetExhausted || unsetRes.Availability.QuotaExhausted {
		t.Fatalf("absent quota must not appear exhausted: %+v", unsetRes.Availability)
	}
	if unsetRes.Decision.VerificationDisposition.Status != contract.DispositionAct {
		t.Fatalf("absent quota blocked verification unexpectedly: %+v", unsetRes.Decision.VerificationDisposition)
	}

	// 2. Configured zero remaining quota (QuotaRev > 0, QuotaRemainingPct == 0 -> exhausted).
	// Note N00 oracle semantics: ResourceDisp & WorkforceDisp block immediately on
	// quota exhaustion and emit zero StartVerification slots; VerificationDisposition
	// also flips to Blocked when capacity fit is exhausted (e.g. paused/full pool).
	zeroSnap := base.Clone()
	zeroSnap.SnapshotID = "snap-quota-zero"
	zeroSnap.TriggerEventID = "ev-quota-zero"
	zeroSnap.QuotaRev = 4
	zeroSnap.Quota = contract.QuotaSnapshot{QuotaRev: 4, BudgetRemainingPct: 100, QuotaRemainingPct: 0}
	zeroRes, err := ev.EvaluateShadow(zeroSnap, ShadowInputOptions{})
	if err != nil {
		t.Fatalf("EvaluateShadow(zero): %v", err)
	}
	if !zeroRes.Availability.QuotaConfigured || !zeroRes.Availability.QuotaExhausted || !zeroRes.Availability.PoolBlocked {
		t.Fatalf("configured 0%% quota must mark exhausted & pool blocked: %+v", zeroRes.Availability)
	}
	if zeroRes.Availability.ResourceDisp.Status != contract.DispositionBlocked ||
		zeroRes.Availability.ResourceDisp.Reason != contract.ReasonQuotaExhausted ||
		zeroRes.Workforce.WorkforceDisp.Status != contract.DispositionBlocked ||
		len(zeroRes.Decision.ProposedActions) != 0 || len(zeroRes.Slots) != 0 {
		t.Fatalf("configured 0%% quota failed to block resources/workforce/slots: avail=%+v wf=%+v dec=%+v",
			zeroRes.Availability, zeroRes.Workforce, zeroRes.Decision)
	}

	zeroCapBlocked := zeroSnap.Clone()
	zeroCapBlocked.SnapshotID = "snap-quota-zero-nocap"
	zeroCapBlocked.TriggerEventID = "ev-quota-zero-nocap"
	zeroCapBlocked.Pool.Free.CPUMilli = 0
	zeroCapRes, err := ev.EvaluateShadow(zeroCapBlocked, ShadowInputOptions{})
	if err != nil {
		t.Fatalf("EvaluateShadow(zeroCapBlocked): %v", err)
	}
	if zeroCapRes.Decision.VerificationDisposition.Status != contract.DispositionBlocked ||
		zeroCapRes.Decision.VerificationDisposition.Reason != contract.ReasonQuotaExhausted {
		t.Fatalf("quota+capacity blocked verify disp = %+v, want blocked/quota_exhausted", zeroCapRes.Decision.VerificationDisposition)
	}

	// 3. Absent PriorContext (Present=false) vs explicit zero PriorContext (Present=true, counters=0).
	absentPrior, err := ev.EvaluateShadow(base, ShadowInputOptions{})
	if err != nil {
		t.Fatalf("EvaluateShadow(absentPrior): %v", err)
	}
	zeroPrior, err := ev.EvaluateShadow(base, ShadowInputOptions{
		PriorContext: &PriorContextInput{
			FormatVersion:      PayloadFormatVersion,
			Present:            true,
			IndexEpoch:         1,
			TurnsSinceProgress: 0,
			HasStallThreshold:  true,
			StallTurnThreshold: 3,
		},
	})
	if err != nil {
		t.Fatalf("EvaluateShadow(zeroPrior): %v", err)
	}
	if absentPrior.PreparedVersion == zeroPrior.PreparedVersion {
		t.Fatal("absent PriorContext and explicit zero PriorContext must carry distinct content digests/versions")
	}
}

func TestDomainUnknownProgressVsMissingAuthenticatedSourceAbstention(t *testing.T) {
	t.Parallel()

	ev, err := NewEvaluator(ShadowConfig{})
	if err != nil {
		t.Fatalf("NewEvaluator: %v", err)
	}
	base := loadGoldenBaseSnapshot(t)

	// 1. Domain-specific 'unknown' (DriverCoverage gap) keeps Progress='unknown' inside
	// host policy while emitting valid verification disposition & 8-disposition compat.
	covSnap := base.Clone()
	covSnap.SnapshotID = "snap-domain-unknown"
	covSnap.TriggerEventID = "ev-domain-unknown"
	covSnap.DriverCoverage = []contract.DriverCoverageStatus{{
		Runtime:          contract.RuntimeAntigravity,
		MemberRole:       contract.RoleWorker,
		SupportsPreTurn:  true,
		SupportsPostTurn: false,
		SupportsFailure:  false,
		SupportsCancel:   true,
		CoverageGap:      true,
		GapReason:        contract.ReasonCoverageGap,
	}}
	covRes, err := ev.EvaluateShadow(covSnap, ShadowInputOptions{})
	if err != nil {
		t.Fatalf("EvaluateShadow(domain unknown): %v", err)
	}
	if covRes.DecisionRecord == nil || covRes.DecisionRecord.Outcome != kernel.OutcomeValue || covRes.Decision == nil {
		t.Fatalf("domain 'unknown' progress must still emit value verification decision: %+v", covRes.DecisionRecord)
	}
	if covRes.Availability.ProgressDisp.Status != contract.DispositionUnknown || !covRes.Decision.DomainUnknownProgress || !covRes.Decision.EmitsEightDispositions {
		t.Fatalf("expected DomainUnknownProgress=true and EmitsEightDispositions=true, got avail=%+v dec=%+v", covRes.Availability, covRes.Decision)
	}

	// 2. Missing / revoked / expired authenticated source abstains at the Mater kernel boundary.
	for _, tc := range []struct {
		name   string
		node   string
		status kernel.SourceStatus
	}{
		{name: "missing_resources", node: NodeResources, status: kernel.SourceMissing},
		{name: "revoked_authority", node: NodeAuthority, status: kernel.SourceRevoked},
		{name: "expired_quota", node: NodeQuota, status: kernel.SourceExpired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evLocal, err := NewEvaluator(ShadowConfig{})
			if err != nil {
				t.Fatalf("NewEvaluator: %v", err)
			}
			abstainRes, err := evLocal.EvaluateShadow(base, ShadowInputOptions{
				SourceOverrides: map[string]SourceOverride{
					tc.node: {Status: tc.status},
				},
			})
			if err != nil {
				t.Fatalf("EvaluateShadow(%s): %v", tc.name, err)
			}
			if abstainRes.DecisionRecord == nil ||
				abstainRes.DecisionRecord.Outcome != kernel.OutcomeAbstain ||
				abstainRes.DecisionRecord.Reason != kernel.ReasonMissingEvidence {
				t.Fatalf("%s expected kernel OutcomeAbstain/ReasonMissingEvidence, got %+v", tc.name, abstainRes.DecisionRecord)
			}
			if len(abstainRes.Slots) != 0 {
				t.Fatalf("%s expected zero emitted slots on kernel abstain, got %+v", tc.name, abstainRes.Slots)
			}
			if abstainRes.PassCounters.Decision != 0 || abstainRes.PassCounters.ReviewEligibility != 0 {
				t.Fatalf("%s expected Mater kernel short-circuit with 0 ReviewEligibility/Decision calls, got %+v", tc.name, abstainRes.PassCounters)
			}
		})
	}

	// 3. Invalid actor role denies at verification_decision (OutcomeDeny).
	denyRes, err := ev.EvaluateShadow(base, ShadowInputOptions{
		ActorRole:          contract.MemberRole("unauthorized_guest"),
		KeepEmptyActorRole: true,
	})
	if err != nil {
		t.Fatalf("EvaluateShadow(deny): %v", err)
	}
	if denyRes.DecisionRecord == nil || denyRes.DecisionRecord.Outcome != kernel.OutcomeDeny || len(denyRes.Slots) != 0 {
		t.Fatalf("invalid actor role expected OutcomeDeny + zero slots, got %+v", denyRes.DecisionRecord)
	}

	// 3b. Oversized (>32-byte) invalid actor role denies cleanly without a Fari length trap.
	longDenyRes, err := ev.EvaluateShadow(base, ShadowInputOptions{
		ActorRole:          contract.MemberRole(strings.Repeat("x", 64)),
		KeepEmptyActorRole: true,
	})
	if err != nil {
		t.Fatalf("EvaluateShadow(long deny): %v", err)
	}
	if longDenyRes.DecisionRecord == nil || longDenyRes.DecisionRecord.Outcome != kernel.OutcomeDeny || len(longDenyRes.Slots) != 0 {
		t.Fatalf("oversized invalid actor role expected OutcomeDeny + zero slots, got %+v", longDenyRes.DecisionRecord)
	}

	// 3c. Explicit invalid ShadowConfig.ActorRole fails closed (never silently elevated)
	// and malformed non-empty ShadowConfig.Scope is rejected instead of replaced.
	rogueCfgEv, err := NewEvaluator(ShadowConfig{ActorRole: contract.MemberRole("rogue")})
	if err != nil {
		t.Fatalf("NewEvaluator(rogue role): %v", err)
	}
	rogueCfgRes, err := rogueCfgEv.EvaluateShadow(base, ShadowInputOptions{})
	if err != nil {
		t.Fatalf("EvaluateShadow(rogue cfg role): %v", err)
	}
	if rogueCfgRes.DecisionRecord == nil || rogueCfgRes.DecisionRecord.Outcome != kernel.OutcomeDeny || len(rogueCfgRes.Slots) != 0 {
		t.Fatalf("explicit invalid ShadowConfig.ActorRole must deny, got %+v", rogueCfgRes.DecisionRecord)
	}
	if _, err := NewEvaluator(ShadowConfig{Scope: mater.Scope{Tenant: "incomplete-scope"}}); err == nil {
		t.Fatal("malformed non-empty ShadowConfig.Scope must be rejected")
	}

	// 4. Non-coordinator actor role produces AuthorityProposalOnly in slot metadata.
	workerRes, err := ev.EvaluateShadow(base, ShadowInputOptions{
		ActorRole: contract.RoleWorker,
	})
	if err != nil {
		t.Fatalf("EvaluateShadow(worker): %v", err)
	}
	if workerRes.Decision == nil || workerRes.Decision.AuthorityMode != contract.AuthorityProposalOnly {
		t.Fatalf("worker role expected AuthorityProposalOnly, got %+v", workerRes.Decision)
	}
	if len(workerRes.SlotPayloads) != 1 || workerRes.SlotPayloads[0].AuthorityMode != contract.AuthorityProposalOnly {
		t.Fatalf("slot payload authority mismatch: %+v", workerRes.SlotPayloads)
	}
}

func TestProfileScopeMismatchRejected(t *testing.T) {
	t.Parallel()

	defaultScope := DefaultScope()
	foreignTenant := defaultScope
	foreignTenant.Tenant = "other-tenant"
	foreignSubject := defaultScope
	foreignSubject.Subject = "other-subject"
	customScope := mater.Scope{
		Tenant:      "tenant-a",
		Application: "turnloop",
		Subject:     "review-a",
		Kind:        mater.Obligation,
	}

	cases := []struct {
		name      string
		cfgScope  mater.Scope
		profScope mater.Scope
	}{
		{name: "default_cfg_vs_foreign_tenant", cfgScope: mater.Scope{}, profScope: foreignTenant},
		{name: "default_cfg_vs_foreign_subject", cfgScope: mater.Scope{}, profScope: foreignSubject},
		{name: "custom_cfg_vs_default_profile", cfgScope: customScope, profScope: defaultScope},
		{name: "custom_cfg_vs_empty_profile_scope", cfgScope: customScope, profScope: mater.Scope{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			prof := DefaultProfileSpec(defaultScope)
			prof.Manifest.Scope = tc.profScope
			if _, err := NewEvaluatorWithProfile(ShadowConfig{Scope: tc.cfgScope}, prof); !errors.Is(err, kernel.ErrInvalidProfile) {
				t.Fatalf("%s: err = %v, want ErrInvalidProfile", tc.name, err)
			}
		})
	}

	// Matching custom scope binds cleanly and governs RequestKey and Guard scopes.
	matchEv, err := NewEvaluatorWithProfile(ShadowConfig{Scope: customScope}, DefaultProfileSpec(customScope))
	if err != nil {
		t.Fatalf("matching custom scope failed: %v", err)
	}
	res, err := matchEv.EvaluateShadow(loadGoldenBaseSnapshot(t), ShadowInputOptions{})
	if err != nil {
		t.Fatalf("EvaluateShadow(customScope): %v", err)
	}
	if res.RequestKey.Scope != customScope || res.Guard.Owner.Scope != customScope {
		t.Fatalf("scope mismatch on result: req=%+v guard=%+v want=%+v", res.RequestKey.Scope, res.Guard.Owner.Scope, customScope)
	}
}

func TestWorkforceArbitratorSuccessAndFallback(t *testing.T) {
	t.Parallel()

	snap := loadGoldenBaseSnapshot(t)
	snap.Frontier.EligibleReviews = snap.Frontier.EligibleReviews[:1]

	ev, err := NewEvaluator(ShadowConfig{})
	if err != nil {
		t.Fatalf("NewEvaluator: %v", err)
	}

	// 1. Frozen success outcome preserves arbitrator plan's verification action
	// and is deep-cloned so subsequent caller mutations cannot affect results.
	frozenSuccess := &ArbitratorOutcome{
		Present: true,
		Plan: &contract.WorkforcePlan{
			TargetActive:          snap.Workforce.Active + 1,
			SpawnMissingReviewers: 1,
			Actions: []contract.Action{{
				ActionID:      "custom-arb-verify-01",
				Kind:          contract.ActionStartVerification,
				Dimension:     contract.DimVerification,
				Subject:       contract.ActionSubject{GroupID: "reviewers-custom"},
				AuthorityMode: contract.AuthorityAutoApply,
				Preconditions: contract.ActionPreconditions{
					ExpectedWorkforceRev: snap.WorkforceRev,
					ExpectedDemandRev:    snap.DemandRev,
					ExpectedPoolRev:      snap.PoolRev,
				},
				Reason: contract.ReasonOK,
				Params: contract.ActionParams{
					SpawnBatchCount: 1,
					ReviewTaskNames: []string{"task-review-01"},
					ProfileID:       snap.Frontier.EligibleReviews[0].ProfileID,
				},
			}},
		},
	}
	preparedIn, err := ev.BuildInputs(snap, ShadowInputOptions{ArbitratorOutcome: frozenSuccess})
	if err != nil {
		t.Fatalf("BuildInputs(frozenSuccess): %v", err)
	}
	resSuccess, err := ev.EvaluateShadow(snap, ShadowInputOptions{ArbitratorOutcome: frozenSuccess})
	if err != nil {
		t.Fatalf("EvaluateShadow(frozenSuccess): %v", err)
	}
	frozenSuccess.Plan.Actions[0].ActionID = "mutated-after-freeze"
	frozenSuccess.Plan.Actions[0].Params.ReviewTaskNames[0] = "mutated-task"

	if resSuccess.Workforce.ArbitratorMode != "success" || resSuccess.Decision.ArbitratorMode != "success" {
		t.Fatalf("expected ArbitratorMode=success, got wf=%s dec=%s", resSuccess.Workforce.ArbitratorMode, resSuccess.Decision.ArbitratorMode)
	}
	if len(resSuccess.Decision.ProposedActions) != 1 || resSuccess.Decision.ProposedActions[0].ActionID != "custom-arb-verify-01" {
		t.Fatalf("arbitrator action not preserved: %+v", resSuccess.Decision.ProposedActions)
	}
	resPrep, err := ev.EvaluatePrepared(preparedIn, "")
	if err != nil {
		t.Fatalf("EvaluatePrepared(frozenSuccess): %v", err)
	}
	if resPrep.Decision.ProposedActions[0].ActionID != "custom-arb-verify-01" ||
		resPrep.Decision.ProposedActions[0].Params.ReviewTaskNames[0] != "task-review-01" {
		t.Fatalf("caller mutation leaked into prepared ArbitratorOutcome: %+v", resPrep.Decision.ProposedActions)
	}

	// 2. Frozen error outcome falls back cleanly to builtin (ignoring any attached Plan).
	resFallback, err := ev.EvaluateShadow(snap, ShadowInputOptions{
		ArbitratorOutcome: &ArbitratorOutcome{
			Present:   true,
			Errored:   true,
			ErrorText: "arbitrator unavailable",
			Plan:      frozenSuccess.Plan,
		},
	})
	if err != nil {
		t.Fatalf("EvaluateShadow(frozenFallback): %v", err)
	}
	if resFallback.Workforce.ArbitratorMode != "fallback" || resFallback.Decision.VerificationDisposition.Status != contract.DispositionAct {
		t.Fatalf("expected builtin fallback on arbitrator error, got wf=%+v dec=%+v", resFallback.Workforce, resFallback.Decision)
	}
	if len(resFallback.Decision.ProposedActions) != 1 || !strings.HasPrefix(resFallback.Decision.ProposedActions[0].ActionID, "collective-verify-") {
		t.Fatalf("expected synthesized collective-verify action on fallback, got %+v", resFallback.Decision.ProposedActions)
	}

	// 3. Absent outcome (nil vs explicit Present=false) matches builtin identically.
	resNil, err := ev.EvaluateShadow(snap, ShadowInputOptions{})
	if err != nil {
		t.Fatalf("EvaluateShadow(nil outcome): %v", err)
	}
	resAbsent, err := ev.EvaluateShadow(snap, ShadowInputOptions{
		ArbitratorOutcome: &ArbitratorOutcome{Present: false, Plan: frozenSuccess.Plan},
	})
	if err != nil {
		t.Fatalf("EvaluateShadow(absent outcome): %v", err)
	}
	if resNil.Workforce.ArbitratorMode != "builtin" || resAbsent.Workforce.ArbitratorMode != "builtin" ||
		resNil.PreparedVersion != resAbsent.PreparedVersion || resNil.DecisionKey.Digest() != resAbsent.DecisionKey.Digest() {
		t.Fatalf("nil and Present=false outcomes diverged: nil=%s/%s absent=%s/%s",
			resNil.Workforce.ArbitratorMode, resNil.PreparedVersion, resAbsent.Workforce.ArbitratorMode, resAbsent.PreparedVersion)
	}
}

func TestCloneIsolationZeroMutationAndDuplicateReplay(t *testing.T) {
	t.Parallel()

	snap := loadGoldenBaseSnapshot(t)
	snapBeforeBytes, err := encodeCanonical(snap)
	if err != nil {
		t.Fatalf("encodeCanonical(snap): %v", err)
	}

	idx := collective.NewFrontierIndex()
	if _, err := idx.ApplyDelta(snap.SwarmID, collective.FrontierDelta{
		PlanHead:      snap.PlanHead,
		WorkforceRev:  &snap.WorkforceRev,
		DemandRev:     &snap.DemandRev,
		PoolRev:       &snap.PoolRev,
		UpsertReady:   slices.Clone(snap.Frontier.ReadyTasks),
		UpsertReviews: slices.Clone(snap.Frontier.EligibleReviews),
	}); err != nil {
		t.Fatalf("idx.ApplyDelta: %v", err)
	}
	statsBefore, ok := idx.Summary(snap.SwarmID)
	if !ok {
		t.Fatal("missing FrontierIndex summary before shadow run")
	}

	// Structural check: neither ShadowConfig nor ShadowInputOptions exposes any
	// func, interface, or chan field (no live callbacks, writers, models, or actuators).
	for _, root := range []reflect.Type{reflect.TypeOf(ShadowConfig{}), reflect.TypeOf(ShadowInputOptions{})} {
		for i := 0; i < root.NumField(); i++ {
			f := root.Field(i)
			ft := f.Type
			for ft.Kind() == reflect.Pointer || ft.Kind() == reflect.Slice || ft.Kind() == reflect.Array {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Func || ft.Kind() == reflect.Interface || ft.Kind() == reflect.Chan {
				t.Fatalf("%s.%s has forbidden callback/interface/chan type %s", root.Name(), f.Name, f.Type)
			}
		}
	}

	snap.Quota.AvailableHelpers = []string{"helper-a"}
	snap.MemoryPin = &contract.MemoriaPin{Room: "r", VersionSHA256: strings.Repeat("a", 64), ObservedAt: snap.ObservedAt, MaxAge: time.Hour, Trusted: true}
	snapBeforeBytes, err = encodeCanonical(snap)
	if err != nil {
		t.Fatalf("encodeCanonical(snap with helpers/pin): %v", err)
	}
	frozen := &ArbitratorOutcome{Present: true, Plan: &contract.WorkforcePlan{TargetActive: snap.Workforce.Active}}
	live := &contract.LiveRevisionState{
		PlanHead:        snap.PlanHead,
		TaskGenerations: maps.Clone(snap.TaskGenerations),
	}
	ev, err := NewEvaluator(ShadowConfig{})
	if err != nil {
		t.Fatalf("NewEvaluator: %v", err)
	}
	r1, err := ev.EvaluateShadow(snap, ShadowInputOptions{Index: idx, RequestID: "req-dup-01", ArbitratorOutcome: frozen, LiveRevisions: live})
	if err != nil {
		t.Fatalf("EvaluateShadow r1: %v", err)
	}
	r2, err := ev.EvaluateShadow(snap, ShadowInputOptions{Index: idx, RequestID: "req-dup-01", ArbitratorOutcome: frozen, LiveRevisions: live})
	if err != nil {
		t.Fatalf("EvaluateShadow r2: %v", err)
	}
	// Mutating caller-owned input structs after BuildInputs does not affect EvaluatePrepared.
	preparedCopy, err := ev.BuildInputs(snap, ShadowInputOptions{Index: idx, RequestID: "req-dup-01", ArbitratorOutcome: frozen, LiveRevisions: live})
	if err != nil {
		t.Fatalf("BuildInputs: %v", err)
	}
	live.PlanHead = "mutated-plan-head"
	frozen.Plan.TargetActive = 999
	rPrep, err := ev.EvaluatePrepared(preparedCopy, "req-dup-01")
	if err != nil {
		t.Fatalf("EvaluatePrepared: %v", err)
	}
	if rPrep.Decision.StaleBlocked || rPrep.DecisionKey.Digest() != r1.DecisionKey.Digest() {
		t.Fatalf("caller mutation leaked into prepared input: stale=%v key=%s want=%s",
			rPrep.Decision.StaleBlocked, rPrep.DecisionKey.Digest(), r1.DecisionKey.Digest())
	}

	// Mutating returned Views/Decision slices does not affect cached/prior outputs.
	r1Copy := r1
	r1Copy.Decision.ProposedActions[0].ActionID = "mutated-local-copy"
	if r2.Decision.ProposedActions[0].ActionID == "mutated-local-copy" {
		t.Fatal("caller mutation leaked across shadow results")
	}

	snapAfterBytes, err := encodeCanonical(snap)
	if err != nil {
		t.Fatalf("encodeCanonical(snap after): %v", err)
	}
	if !slices.Equal(snapBeforeBytes, snapAfterBytes) {
		t.Fatal("EvaluateShadow mutated caller's DecisionSnapshot")
	}

	statsAfter, ok := idx.Summary(snap.SwarmID)
	if !ok || statsAfter.IndexEpoch != statsBefore.IndexEpoch ||
		statsAfter.ReadyCount != statsBefore.ReadyCount ||
		statsAfter.EligibleReviewCount != statsBefore.EligibleReviewCount {
		t.Fatalf("FrontierIndex mutated during shadow pass: before=%+v after=%+v", statsBefore, statsAfter)
	}

	// Duplicate observation reproduces exact DecisionKey / OperationID and ReplayIdentical.
	if verdict := CheckRequestReplay(&r1, r2); verdict != mater.ReplayIdentical {
		t.Fatalf("CheckRequestReplay duplicate = %q, want %q", verdict, mater.ReplayIdentical)
	}
	if r1.DecisionKey.Digest() != r2.DecisionKey.Digest() ||
		r1.OperationIDs[SlotStartVerification] != r2.OperationIDs[SlotStartVerification] {
		t.Fatalf("duplicate observation altered DecisionKey or OperationID")
	}

	// Changed payload under same RequestID triggers ReplayConflict.
	changedSnap := snap.Clone()
	changedSnap.DemandRev++
	r3, err := ev.EvaluateShadow(changedSnap, ShadowInputOptions{Index: idx, RequestID: "req-dup-01"})
	if err != nil {
		t.Fatalf("EvaluateShadow r3: %v", err)
	}
	if verdict := CheckRequestReplay(&r1, r3); verdict != mater.ReplayConflict {
		t.Fatalf("CheckRequestReplay conflicting body = %q, want %q", verdict, mater.ReplayConflict)
	}
}

func TestConcurrentBranchCountersIsolation(t *testing.T) {
	t.Parallel()

	snap := loadGoldenBaseSnapshot(t)
	seedEv, err := NewEvaluator(ShadowConfig{})
	if err != nil {
		t.Fatalf("NewEvaluator(seed): %v", err)
	}
	r0, err := seedEv.EvaluateShadow(snap, ShadowInputOptions{Trigger: "concurrent-seed"})
	if err != nil {
		t.Fatalf("seed pass: %v", err)
	}
	authSnap := snap.Clone()
	authSnap.CapabilityRev++
	authOpts := ShadowInputOptions{
		Trigger:      "concurrent-seed",
		FollowUp:     true,
		PriorSources: r0.Sources,
		CachedValues: r0.CachedValuesForNextPass(),
		ActorRole:    contract.RoleWorker,
	}

	wantCold := CallSnapshot{Packing: 1, Availability: 1, Workforce: 1, ReviewEligibility: 1, Decision: 1}
	wantAuth := CallSnapshot{Packing: 0, Availability: 0, Workforce: 0, ReviewEligibility: 1, Decision: 1}

	const (
		workersPerKind = 6
		itersPerWorker = 15
	)

	t.Run("simultaneous_cold_and_followup_exact_totals", func(t *testing.T) {
		ev, err := NewEvaluator(ShadowConfig{})
		if err != nil {
			t.Fatalf("NewEvaluator: %v", err)
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		errCh := make(chan error, workersPerKind*2)
		for g := 0; g < workersPerKind*2; g++ {
			isAuth := g%2 == 1
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for i := 0; i < itersPerWorker; i++ {
					var (
						res ShadowResult
						err error
					)
					if isAuth {
						res, err = ev.EvaluateShadow(authSnap, authOpts)
						if err != nil {
							errCh <- err
							return
						}
						if res.PassCounters != wantAuth {
							t.Errorf("concurrent auth PassCounters = %+v, want %+v", res.PassCounters, wantAuth)
							return
						}
					} else {
						res, err = ev.EvaluateShadow(snap, ShadowInputOptions{Trigger: "concurrent-seed"})
						if err != nil {
							errCh <- err
							return
						}
						if res.PassCounters != wantCold {
							t.Errorf("concurrent cold PassCounters = %+v, want %+v", res.PassCounters, wantCold)
							return
						}
					}
				}
			}()
		}
		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("concurrent evaluation error: %v", err)
		}
		const n = int64(workersPerKind * itersPerWorker)
		wantSum := CallSnapshot{Packing: n, Availability: n, Workforce: n, ReviewEligibility: 2 * n, Decision: 2 * n}
		if gotSum := ev.Counters().Snapshot(); gotSum != wantSum {
			t.Fatalf("cumulative Counters = %+v, want %+v", gotSum, wantSum)
		}
	})

	t.Run("external_counter_reset_does_not_corrupt_pass_counters", func(t *testing.T) {
		ev, err := NewEvaluator(ShadowConfig{})
		if err != nil {
			t.Fatalf("NewEvaluator: %v", err)
		}
		var stop atomic.Bool
		var resetWG sync.WaitGroup
		resetWG.Add(1)
		go func() {
			defer resetWG.Done()
			for !stop.Load() {
				ev.Counters().Reset()
			}
		}()
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 10; i++ {
					res, err := ev.EvaluateShadow(authSnap, authOpts)
					if err != nil {
						t.Errorf("EvaluateShadow: %v", err)
						return
					}
					if res.PassCounters != wantAuth {
						t.Errorf("PassCounters under Reset = %+v, want %+v", res.PassCounters, wantAuth)
						return
					}
				}
			}()
		}
		wg.Wait()
		stop.Store(true)
		resetWG.Wait()
	})
}

func TestIndependentBranchProofWithCallCounters(t *testing.T) {
	t.Parallel()

	ev, err := NewEvaluator(ShadowConfig{})
	if err != nil {
		t.Fatalf("NewEvaluator: %v", err)
	}
	snap := loadGoldenBaseSnapshot(t)
	advice0 := &collective.InferenceAdvice{Confidence: 0.9, PreferYield: false}
	prior0 := &PriorContextInput{
		FormatVersion:      PayloadFormatVersion,
		Present:            true,
		IndexEpoch:         1,
		TurnsSinceProgress: 0,
		HasStallThreshold:  true,
		StallTurnThreshold: 3,
	}

	// Initial pass seeds all 6 inputs: all 5 reducers run once.
	baseOpts := ShadowInputOptions{
		Trigger:         "turn-branch-proof",
		InferenceAdvice: advice0,
		PriorContext:    prior0,
	}
	r0, err := ev.EvaluateShadow(snap, baseOpts)
	if err != nil {
		t.Fatalf("seed pass: %v", err)
	}
	wantSeed := CallSnapshot{Packing: 1, Availability: 1, Workforce: 1, ReviewEligibility: 1, Decision: 1}
	if r0.PassCounters != wantSeed {
		t.Fatalf("seed PassCounters = %+v, want %+v", r0.PassCounters, wantSeed)
	}
	cached := r0.CachedValuesForNextPass()

	// Step A: change ONLY authority -> only review_eligibility_view + verification_decision execute.
	authSnap := snap.Clone()
	authSnap.CapabilityRev++
	authOpts := baseOpts
	authOpts.FollowUp = true
	authOpts.PriorSources = r0.Sources
	authOpts.CachedValues = cached
	authOpts.ActorRole = contract.RoleWorker
	rAuth, err := ev.EvaluateShadow(authSnap, authOpts)
	if err != nil {
		t.Fatalf("authority-only follow-up: %v", err)
	}
	wantAuth := CallSnapshot{Packing: 0, Availability: 0, Workforce: 0, ReviewEligibility: 1, Decision: 1}
	if rAuth.PassCounters != wantAuth {
		t.Fatalf("authority-only PassCounters = %+v, want %+v", rAuth.PassCounters, wantAuth)
	}
	if rAuth.Decision.AuthorityMode != contract.AuthorityProposalOnly {
		t.Fatalf("expected worker authority change to update AuthorityMode, got %+v", rAuth.Decision)
	}

	// Step B: change ONLY advice (relative to r0) -> packing_view and availability_view stay cached (0 calls).
	advice1 := &collective.InferenceAdvice{Confidence: 0.92, SuggestTaper: true}
	adviceOrig, _ := findSourceEntry(r0.Sources, NodeAdvice)
	advOpts := baseOpts
	advOpts.Trigger = "turn-branch-advice"
	advOpts.FollowUp = true
	advOpts.PriorSources = r0.Sources
	advOpts.CachedValues = cached
	advOpts.InferenceAdvice = advice1
	advOpts.AdviceRev = adviceOrig.Revision + 1
	rAdv, err := ev.EvaluateShadow(snap.Clone(), advOpts)
	if err != nil {
		t.Fatalf("advice-only follow-up: %v", err)
	}
	wantAdv := CallSnapshot{Packing: 0, Availability: 0, Workforce: 1, ReviewEligibility: 1, Decision: 1}
	if rAdv.PassCounters != wantAdv {
		t.Fatalf("advice-only PassCounters = %+v, want %+v", rAdv.PassCounters, wantAdv)
	}

	// Step C: change ONLY quota -> packing_view stays cached (0 calls).
	quotaSnap := snap.Clone()
	quotaSnap.QuotaRev++
	quotaSnap.Quota.QuotaRev++
	quotaSnap.Quota.QuotaRemainingPct = 0
	quotaOpts := baseOpts
	quotaOpts.FollowUp = true
	quotaOpts.PriorSources = r0.Sources
	quotaOpts.CachedValues = cached
	rQuota, err := ev.EvaluateShadow(quotaSnap, quotaOpts)
	if err != nil {
		t.Fatalf("quota-only follow-up: %v", err)
	}
	wantQuota := CallSnapshot{Packing: 0, Availability: 1, Workforce: 1, ReviewEligibility: 1, Decision: 1}
	if rQuota.PassCounters != wantQuota {
		t.Fatalf("quota-only PassCounters = %+v, want %+v", rQuota.PassCounters, wantQuota)
	}

	// Step D: change ONLY prior_context -> packing_view stays cached (0 calls).
	prior1 := *prior0
	prior1.IndexEpoch = 7
	prior1.TurnsSinceProgress = 4
	priorOpts := baseOpts
	priorOpts.FollowUp = true
	priorOpts.PriorSources = r0.Sources
	priorOpts.CachedValues = cached
	priorOpts.PriorContext = &prior1
	rPrior, err := ev.EvaluateShadow(snap, priorOpts)
	if err != nil {
		t.Fatalf("prior-only follow-up: %v", err)
	}
	if rPrior.PassCounters != wantQuota {
		t.Fatalf("prior-only PassCounters = %+v, want %+v", rPrior.PassCounters, wantQuota)
	}
}

func TestInjectedStaleInputBlocksAffectedBranchAndNegativeControls(t *testing.T) {
	t.Parallel()

	ev, err := NewEvaluator(ShadowConfig{})
	if err != nil {
		t.Fatalf("NewEvaluator: %v", err)
	}
	base := loadGoldenBaseSnapshot(t)

	// 1. Stale PlanHead blocks verification_decision while upstream views remain valid.
	stalePlanRes, err := ev.EvaluateShadow(base, ShadowInputOptions{
		LiveRevisions: &contract.LiveRevisionState{
			PlanHead: "plan-newer-head-v99",
		},
	})
	if err != nil {
		t.Fatalf("EvaluateShadow(stalePlan): %v", err)
	}
	if !stalePlanRes.Decision.StaleBlocked ||
		stalePlanRes.Decision.StaleReason != contract.ReasonStalePlanHead ||
		stalePlanRes.Decision.VerificationDisposition.Status != contract.DispositionBlocked ||
		len(stalePlanRes.Slots) != 0 {
		t.Fatalf("stale PlanHead did not block verification cleanly: dec=%+v slots=%+v", stalePlanRes.Decision, stalePlanRes.Slots)
	}
	if stalePlanRes.Packing == nil || stalePlanRes.Packing.Packing.TotalFitting() == 0 {
		t.Fatalf("expected unaffected upstream packing_view to stay valid under stale PlanHead")
	}

	// 2. Per-task stale generation blocks only the stale review while preserving unaffected reviews.
	gens := maps.Clone(base.TaskGenerations)
	gens["task-review-01"] = 99 // task-review-01 stale; task-review-02 matches gen 3
	partialStale, err := ev.EvaluateShadow(base, ShadowInputOptions{
		LiveRevisions: &contract.LiveRevisionState{
			PlanHead:        base.PlanHead,
			TaskGenerations: gens,
		},
	})
	if err != nil {
		t.Fatalf("EvaluateShadow(partialStale): %v", err)
	}
	if partialStale.Decision.StaleBlocked {
		t.Fatalf("partial stale review must not block unaffected review: %+v", partialStale.Decision)
	}
	if !slices.Equal(partialStale.Decision.StaleFilteredReviews, []string{"task-review-01"}) {
		t.Fatalf("expected task-review-01 filtered as stale, got %+v", partialStale.Decision.StaleFilteredReviews)
	}
	if len(partialStale.Decision.ProposedActions) != 1 ||
		!slices.Equal(partialStale.Decision.ProposedActions[0].Params.ReviewTaskNames, []string{"task-review-02"}) {
		t.Fatalf("expected unaffected task-review-02 preserved, got %+v", partialStale.Decision.ProposedActions)
	}

	// 2b. When only the fitting review is stale and a deferred review remains fresh,
	// verification must not report DispositionAct with zero proposed actions.
	oneFit := base.Clone()
	oneFit.Frontier.ReadyTasks = nil
	oneCPU := max(int64(1000), oneFit.Frontier.EligibleReviews[0].Vector.CPUMilli)
	oneFit.Pool.Free.CPUMilli = oneCPU
	oneFit.Pool.Envelope.CPUMilli = max(oneFit.Pool.Envelope.CPUMilli, oneCPU)
	fitSeed, err := ev.EvaluateShadow(oneFit, ShadowInputOptions{})
	if err != nil {
		t.Fatalf("EvaluateShadow(oneFit seed): %v", err)
	}
	if len(fitSeed.Packing.Packing.FittingReviews) != 1 || fitSeed.Packing.Packing.DeferredReviewCount != 1 {
		t.Fatalf("expected 1 fitting and 1 deferred review in oneFit fixture, got fit=%d def=%d",
			len(fitSeed.Packing.Packing.FittingReviews), fitSeed.Packing.Packing.DeferredReviewCount)
	}
	fitTask := fitSeed.Packing.Packing.FittingReviews[0].TaskName
	staleFitGens := maps.Clone(oneFit.TaskGenerations)
	staleFitGens[fitTask] = 999
	staleFitRes, err := ev.EvaluateShadow(oneFit, ShadowInputOptions{
		LiveRevisions: &contract.LiveRevisionState{
			PlanHead:        oneFit.PlanHead,
			TaskGenerations: staleFitGens,
		},
	})
	if err != nil {
		t.Fatalf("EvaluateShadow(staleFit): %v", err)
	}
	if len(staleFitRes.Decision.ProposedActions) != 0 || len(staleFitRes.Slots) != 0 ||
		staleFitRes.Decision.VerificationDisposition.Status != contract.DispositionBlocked {
		t.Fatalf("stale fitting review with fresh deferred review must block with 0 slots, got dec=%+v slots=%d",
			staleFitRes.Decision, len(staleFitRes.Slots))
	}

	// 2c. Stale PoolRev blocks verification with ReasonStalePoolRevision.
	stalePoolRes, err := ev.EvaluateShadow(base, ShadowInputOptions{
		LiveRevisions: &contract.LiveRevisionState{
			PlanHead: base.PlanHead,
			PoolRev:  base.PoolRev + 5,
		},
	})
	if err != nil {
		t.Fatalf("EvaluateShadow(stalePool): %v", err)
	}
	if !stalePoolRes.Decision.StaleBlocked || stalePoolRes.Decision.StaleReason != contract.ReasonStalePoolRevision || len(stalePoolRes.Slots) != 0 {
		t.Fatalf("stale PoolRev must block with ReasonStalePoolRevision, got dec=%+v slots=%d", stalePoolRes.Decision, len(stalePoolRes.Slots))
	}

	// 3. Negative control: Mater kernel rejects same-revision payload mutation & revision rollback.
	seed, err := ev.EvaluateShadow(base, ShadowInputOptions{})
	if err != nil {
		t.Fatalf("seed pass: %v", err)
	}
	mutQuota := base.Clone()
	mutQuota.Quota.BudgetRemainingPct = 10 // same QuotaRev=5, changed bytes!
	_, mutErr := ev.EvaluateShadow(mutQuota, ShadowInputOptions{
		FollowUp:     true,
		PriorSources: seed.Sources,
		CachedValues: seed.CachedValuesForNextPass(),
	})
	if !errors.Is(mutErr, kernel.ErrSourceConflict) {
		t.Fatalf("expected ErrSourceConflict on same-revision mutated payload, got %v", mutErr)
	}

	rollbackQuota := base.Clone()
	rollbackQuota.QuotaRev = 3 // rolled back from 5 -> 3
	rollbackQuota.Quota.QuotaRev = 3
	_, rbErr := ev.EvaluateShadow(rollbackQuota, ShadowInputOptions{
		FollowUp:     true,
		PriorSources: seed.Sources,
		CachedValues: seed.CachedValuesForNextPass(),
	})
	if !errors.Is(rbErr, kernel.ErrSourceConflict) {
		t.Fatalf("expected ErrSourceConflict on revision rollback, got %v", rbErr)
	}

	// 4. Negative control: ReadOnlyRebuild suppresses effect slots cleanly.
	rbRes, err := ev.EvaluateShadow(base, ShadowInputOptions{ReadOnlyRebuild: true})
	if err != nil {
		t.Fatalf("ReadOnlyRebuild pass: %v", err)
	}
	if !rbRes.ReadOnlyRebuild || rbRes.DecisionRecord.Outcome != kernel.OutcomeValue || len(rbRes.Slots) != 0 {
		t.Fatalf("expected ReadOnlyRebuild=true, OutcomeValue, and 0 slots, got rb=%v rec=%+v slots=%d", rbRes.ReadOnlyRebuild, rbRes.DecisionRecord, len(rbRes.Slots))
	}

	// 5. Negative control: ComparePreFinalizationVerification strictly checks raw
	// pre-finalization disposition and complete action metadata (no normalization).
	rawDisp := seed.Decision.VerificationDisposition
	rawActions := cloneActions(seed.Decision.ProposedActions)
	if cmpErr := ComparePreFinalizationVerification(rawDisp, rawActions, seed); cmpErr != nil {
		t.Fatalf("ComparePreFinalizationVerification identical failed: %v", cmpErr)
	}
	mutReason := rawDisp
	mutReason.Reason = contract.ReasonQuotaExhausted
	if cmpErr := ComparePreFinalizationVerification(mutReason, rawActions, seed); cmpErr == nil {
		t.Fatal("negative control expected ComparePreFinalizationVerification to catch mutated Reason")
	}
	mutReused := rawDisp
	mutReused.ReusedFromSnapshotID = "prior-snap-1"
	if cmpErr := ComparePreFinalizationVerification(mutReused, rawActions, seed); cmpErr == nil {
		t.Fatal("negative control expected ComparePreFinalizationVerification to catch non-empty ReusedFromSnapshotID")
	}
	mutTargetModel := cloneActions(rawActions)
	mutTargetModel[0].Params.TargetModel = "tampered-model"
	if cmpErr := ComparePreFinalizationVerification(rawDisp, mutTargetModel, seed); cmpErr == nil {
		t.Fatal("negative control expected ComparePreFinalizationVerification to catch mutated Params.TargetModel")
	}
	workerSeed, err := ev.EvaluateShadow(base, ShadowInputOptions{ActorRole: contract.RoleWorker})
	if err != nil {
		t.Fatalf("worker seed: %v", err)
	}
	if workerSeed.Decision.AuthorityMode != contract.AuthorityProposalOnly {
		t.Fatalf("worker Decision.AuthorityMode = %s, want proposal_only", workerSeed.Decision.AuthorityMode)
	}
	// Pre-finalization worker action stays raw AuthorityAutoApply; passing finalized
	// AuthorityProposalOnly must be rejected by the pre-finalization comparator.
	if cmpErr := ComparePreFinalizationVerification(workerSeed.Decision.VerificationDisposition, cloneActions(workerSeed.Decision.ProposedActions), workerSeed); cmpErr != nil {
		t.Fatalf("expected raw worker action to match pre-finalization comparator: %v", cmpErr)
	}
	finalizedWorkerActs := cloneActions(workerSeed.Decision.ProposedActions)
	finalizedWorkerActs[0].AuthorityMode = contract.AuthorityProposalOnly
	if cmpErr := ComparePreFinalizationVerification(workerSeed.Decision.VerificationDisposition, finalizedWorkerActs, workerSeed); cmpErr == nil {
		t.Fatal("negative control expected ComparePreFinalizationVerification to reject finalized proposal_only against raw auto_apply")
	}
}

func TestConfigWithinScopeDetachedFromCaller(t *testing.T) {
	t.Parallel()

	snap := loadGoldenBaseSnapshot(t)

	withinTrue := true
	evTrue, err := NewEvaluator(ShadowConfig{WithinScope: &withinTrue})
	if err != nil {
		t.Fatalf("NewEvaluator(true): %v", err)
	}
	withinFalse := false
	evFalse, err := NewEvaluatorWithProfile(ShadowConfig{WithinScope: &withinFalse}, DefaultProfileSpec(DefaultScope()))
	if err != nil {
		t.Fatalf("NewEvaluatorWithProfile(false): %v", err)
	}

	// Mutate caller-owned booleans concurrently with evaluations under -race.
	var stop atomic.Bool
	var mutWG sync.WaitGroup
	mutWG.Add(1)
	go func() {
		defer mutWG.Done()
		for !stop.Load() {
			withinTrue = false
			withinFalse = true
			withinTrue = !withinTrue
			withinFalse = !withinFalse
		}
	}()
	for i := 0; i < 8; i++ {
		rTrue, err := evTrue.EvaluateShadow(snap, ShadowInputOptions{})
		if err != nil {
			stop.Store(true)
			mutWG.Wait()
			t.Fatalf("evTrue.EvaluateShadow[%d]: %v", i, err)
		}
		if rTrue.Decision.AuthorityMode != contract.AuthorityAutoApply {
			stop.Store(true)
			mutWG.Wait()
			t.Fatalf("evTrue authority drifted after caller mutation: got %s, want auto_apply", rTrue.Decision.AuthorityMode)
		}
		rFalse, err := evFalse.EvaluateShadow(snap, ShadowInputOptions{})
		if err != nil {
			stop.Store(true)
			mutWG.Wait()
			t.Fatalf("evFalse.EvaluateShadow[%d]: %v", i, err)
		}
		if rFalse.Decision.AuthorityMode != contract.AuthorityProposalOnly {
			stop.Store(true)
			mutWG.Wait()
			t.Fatalf("evFalse authority drifted after caller mutation: got %s, want proposal_only", rFalse.Decision.AuthorityMode)
		}
	}
	stop.Store(true)
	mutWG.Wait()

	// Also verify sequential flip after construction stays detached.
	withinTrue = false
	withinFalse = true
	if r, err := evTrue.EvaluateShadow(snap, ShadowInputOptions{}); err != nil || r.Decision.AuthorityMode != contract.AuthorityAutoApply {
		t.Fatalf("evTrue after flip = (%v, %v), want auto_apply", r.Decision, err)
	}
	if r, err := evFalse.EvaluateShadow(snap, ShadowInputOptions{}); err != nil || r.Decision.AuthorityMode != contract.AuthorityProposalOnly {
		t.Fatalf("evFalse after flip = (%v, %v), want proposal_only", r.Decision, err)
	}
}
