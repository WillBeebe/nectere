package replay

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/elastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/shadow"
)

type spyWorkforceArbitrator struct {
	inner     contract.WorkforceArbitrator
	err       error
	calls     atomic.Int64
	rankCalls atomic.Int64
}

func (s *spyWorkforceArbitrator) PlanWorkforce(snap contract.DecisionSnapshot, policy contract.ContentionPolicy) (contract.WorkforcePlan, error) {
	s.calls.Add(1)
	if s.err != nil {
		return contract.WorkforcePlan{}, s.err
	}
	return s.inner.PlanWorkforce(snap, policy)
}

func (s *spyWorkforceArbitrator) RankEligibleRequests(pool contract.PoolCapacitySnapshot, candidates []contract.AdmissionCandidate, policy contract.ContentionPolicy, nowBoot time.Duration) []contract.AdmissionCandidate {
	s.rankCalls.Add(1)
	return s.inner.RankEligibleRequests(pool, candidates, policy, nowBoot)
}

// freezeArbitratorOutcome resolves an optional external arbitrator strictly
// outside internal/turnloop/shadow during replay fixture preparation so shadow
// receives only cloned, immutable outcome data and zero live callbacks.
func freezeArbitratorOutcome(arb contract.WorkforceArbitrator, snap contract.DecisionSnapshot, policy contract.ContentionPolicy) *shadow.ArbitratorOutcome {
	if arb == nil {
		return nil
	}
	if err := policy.Validate(); err != nil {
		policy = contract.DefaultContentionPolicy()
	}
	plan, err := arb.PlanWorkforce(snap.Clone(), policy)
	if err != nil {
		return &shadow.ArbitratorOutcome{
			Present:   true,
			Errored:   true,
			ErrorText: err.Error(),
		}
	}
	return &shadow.ArbitratorOutcome{
		Present: true,
		Plan:    &plan,
	}
}

// expectedN00CorpusPreFinalDigest must match the identical constant in
// internal/turnloop/collective/n01_prefinal_oracle_test.go so the test-only raw
// pre-finalization oracle bridge in package collective_test cannot drift from
// the live buildN00FrozenCorpus(t) cases.
const expectedN00CorpusPreFinalDigest = "97a774d8160ddb141b5a7734f83535da532b743c7792a8f1d09250943d4edb86"

// assertMatchesFinalizedBatchCrossCheck is a secondary post-finalization check
// against ReplayCold's finalized DecisionBatch (explicitly normalizing
// applyDimensionReuse ReusedFromSnapshotID and finalizeActions AuthorityMode).
// Authoritative raw pre-finalization parity (deterministic.go:215, preserving
// duplicates, unresolved dependencies, raw order, and raw Action.AuthorityMode)
// is asserted in internal/turnloop/collective/n01_prefinal_oracle_test.go via
// shadow.ComparePreFinalizationVerification.
func assertMatchesFinalizedBatchCrossCheck(t *testing.T, label string, wantBatch contract.DecisionBatch, got shadow.ShadowResult) {
	t.Helper()
	if got.DecisionRecord == nil || got.DecisionRecord.Outcome != kernel.OutcomeValue || got.Decision == nil {
		t.Fatalf("%s: expected value decision, got %+v", label, got.DecisionRecord)
	}
	wantDisp := wantBatch.Dispositions.Verification
	wantDisp.ReusedFromSnapshotID = ""
	var wantVerify []contract.Action
	for _, a := range wantBatch.Actions {
		if a.Kind == contract.ActionStartVerification {
			cp := a
			if cp.AuthorityMode != got.Decision.AuthorityMode {
				t.Fatalf("%s: finalized action authority=%s != shadow Decision.AuthorityMode=%s", label, cp.AuthorityMode, got.Decision.AuthorityMode)
			}
			cp.AuthorityMode = contract.AuthorityAutoApply
			wantVerify = append(wantVerify, cp)
		}
	}
	if err := shadow.ComparePreFinalizationVerification(wantDisp, wantVerify, got); err != nil {
		t.Fatalf("%s: finalized ReplayCold cross-check mismatch: %v", label, err)
	}
}

func TestN01ShadowMatchesN00OracleZeroEffects(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	corpus, fixtures := buildN00FrozenCorpus(t)
	if len(corpus) == 0 {
		t.Fatal("empty N00 frozen corpus")
	}
	h := sha256.New()
	for _, fc := range corpus {
		polBytes, err := json.Marshal(fc.ContentionPolicy)
		if err != nil {
			t.Fatalf("marshal ContentionPolicy(%s): %v", fc.Name, err)
		}
		fmt.Fprintf(h, "%s|%s|%d|%d|%d|%s|%d\n",
			fc.Name, fc.ActorRole, fc.BudgetTightPct, fc.QuotaTightPct, fc.StallTurnThreshold, polBytes, len(fc.Targets))
		for i, tgt := range fc.Targets {
			d, err := tgt.CanonicalDigest()
			if err != nil {
				t.Fatalf("CanonicalDigest(%s[%d]): %v", fc.Name, i, err)
			}
			fmt.Fprintf(h, "  %d:%s\n", i, d)
		}
	}
	if gotDigest := hex.EncodeToString(h.Sum(nil)); gotDigest != expectedN00CorpusPreFinalDigest {
		t.Fatalf("N00 corpus digest mismatch vs collective_test pre-final bridge: got=%s want=%s", gotDigest, expectedN00CorpusPreFinalDigest)
	}

	// Part 1: Every frozen N00 corpus case side-by-side against N00 oracle.
	for _, fc := range corpus {
		fc := fc
		t.Run("corpus/"+fc.Name, func(t *testing.T) {
			t.Parallel()

			oracleBatches, _, _, err := fc.ReplayCold(ctx)
			if err != nil {
				t.Fatalf("oracle ReplayCold(%s): %v", fc.Name, err)
			}
			if len(oracleBatches) != len(fc.Targets) {
				t.Fatalf("oracle batch count=%d want=%d", len(oracleBatches), len(fc.Targets))
			}

			// Freeze external arbitrator outcomes strictly outside shadow before evaluation.
			arb := &spyWorkforceArbitrator{inner: elastic.NewArbitrator(elastic.Config{})}
			frozenOutcomes := make([]*shadow.ArbitratorOutcome, len(fc.Targets))
			for i, tgt := range fc.Targets {
				frozenOutcomes[i] = freezeArbitratorOutcome(arb, tgt, fc.ContentionPolicy)
			}
			prepCalls := arb.calls.Load()
			if prepCalls != int64(len(fc.Targets)) {
				t.Fatalf("fixture prep arbitrator calls=%d want=%d", prepCalls, len(fc.Targets))
			}

			shEval, err := shadow.NewEvaluator(shadow.ShadowConfig{
				ActorRole:          fc.ActorRole,
				BudgetTightPct:     fc.BudgetTightPct,
				QuotaTightPct:      fc.QuotaTightPct,
				StallTurnThreshold: fc.StallTurnThreshold,
			})
			if err != nil {
				t.Fatalf("shadow.NewEvaluator: %v", err)
			}

			// Replay against a clone-isolated read-only FrontierIndex matching N00 seed.
			idx, _ := seedFrozenIndex(t, fc)
			for i, tgt := range fc.Targets {
				snap := tgt.Clone()
				beforeStats, hasBefore := idx.Summary(snap.SwarmID)
				beforeLive, _ := idx.LiveRevisionState(snap.SwarmID)

				opts := shadow.ShadowInputOptions{
					Index:             idx,
					ArbitratorOutcome: frozenOutcomes[i],
					Fallback:          oracleBatches[i].Fallback,
					FallbackReason:    oracleBatches[i].FallbackReason,
				}
				if fc.ModelMode == "fixed_advice" {
					adv := fc.FixedAdvice
					opts.InferenceAdvice = &adv
				}
				if fc.ActorRole != "" {
					opts.ActorRole = fc.ActorRole
				}

				res, err := shEval.EvaluateShadow(snap, opts)
				if err != nil {
					t.Fatalf("EvaluateShadow(%s[%d]): %v", fc.Name, i, err)
				}
				assertMatchesFinalizedBatchCrossCheck(t, fmt.Sprintf("%s[%d]", fc.Name, i), oracleBatches[i], res)
				// Repeat evaluation and prepared replay must stay identical with zero callbacks.
				resRepeat, err := shEval.EvaluateShadow(snap, opts)
				if err != nil {
					t.Fatalf("EvaluateShadow repeat(%s[%d]): %v", fc.Name, i, err)
				}
				if resRepeat.DecisionKey.Digest() != res.DecisionKey.Digest() {
					t.Fatalf("repeat shadow pass drifted DecisionKey on %s[%d]", fc.Name, i)
				}

				// Prove FrontierIndex state was not modified by shadow pass.
				afterStats, hasAfter := idx.Summary(snap.SwarmID)
				afterLive, _ := idx.LiveRevisionState(snap.SwarmID)
				if hasBefore != hasAfter ||
					beforeStats.IndexEpoch != afterStats.IndexEpoch ||
					beforeStats.ReadyCount != afterStats.ReadyCount ||
					beforeStats.EligibleReviewCount != afterStats.EligibleReviewCount ||
					beforeLive.PlanHead != afterLive.PlanHead {
					t.Fatalf("shadow pass mutated FrontierIndex on %s[%d]: before=%+v after=%+v", fc.Name, i, beforeStats, afterStats)
				}
			}
			if arb.calls.Load() != prepCalls || arb.rankCalls.Load() != 0 {
				t.Fatalf("shadow invoked external arbitrator during replay: calls=%d want=%d rankCalls=%d", arb.calls.Load(), prepCalls, arb.rankCalls.Load())
			}
		})
	}

	// Part 2: Review-rich scenario matrix covering arbitrator success, arbitrator
	// error fallback, nil arbitrator, worker vs coordinator role, exhausted vs
	// unset quota, cordoned pool, partial capacity, and unknown driver coverage.
	base := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	reviewProf := base.Frontier.ReadyTasks[0].ProfileID
	reviewVec := base.Frontier.ReadyTasks[0].Vector

	makeReviewSnap := func(id string, reviews []contract.EligibleReviewView) contract.DecisionSnapshot {
		s := base.Clone()
		s.SnapshotID = id
		s.TriggerEventID = "ev-" + id
		s.QuotaRev = 7
		s.Quota = contract.QuotaSnapshot{QuotaRev: 7, BudgetRemainingPct: 80, QuotaRemainingPct: 80}
		s.Frontier.EligibleReviews = reviews
		if len(reviews) > 0 {
			gens := maps.Clone(s.TaskGenerations)
			if gens == nil {
				gens = make(map[string]uint64, len(reviews))
			}
			for _, rv := range reviews {
				gens[rv.TaskName] = rv.Generation
			}
			s.TaskGenerations = gens
		}
		return s
	}

	twoReviews := []contract.EligibleReviewView{
		{ReviewID: "r1", TaskName: "task-review-01", Generation: 2, ProfileID: reviewProf, Vector: reviewVec},
		{ReviewID: "r2", TaskName: "task-review-02", Generation: 3, ProfileID: reviewProf, Vector: reviewVec},
	}

	matrix := []struct {
		name     string
		snap     contract.DecisionSnapshot
		role     contract.MemberRole
		arbMode  string // "elastic", "error_fallback", "nil"
		wantSlot bool
	}{
		{
			name:     "elastic_arb_two_reviews_coordinator",
			snap:     makeReviewSnap("n01-mx-arb-ok", twoReviews),
			role:     contract.RoleCoordinator,
			arbMode:  "elastic",
			wantSlot: true,
		},
		{
			name:     "failing_arb_fallback_two_reviews",
			snap:     makeReviewSnap("n01-mx-arb-err", twoReviews),
			role:     contract.RoleCoordinator,
			arbMode:  "error_fallback",
			wantSlot: true,
		},
		{
			name:     "nil_arb_builtin_worker_proposal_only",
			snap:     makeReviewSnap("n01-mx-nil-worker", twoReviews),
			role:     contract.RoleWorker,
			arbMode:  "nil",
			wantSlot: true,
		},
		{
			name: "unset_quota_unblocked_reviews",
			snap: func() contract.DecisionSnapshot {
				s := makeReviewSnap("n01-mx-unset-quota", twoReviews)
				s.QuotaRev = 0
				s.Quota = contract.QuotaSnapshot{}
				return s
			}(),
			role:     contract.RoleCoordinator,
			arbMode:  "elastic",
			wantSlot: true,
		},
		{
			name: "exhausted_quota_blocks_review_slots",
			snap: func() contract.DecisionSnapshot {
				s := makeReviewSnap("n01-mx-zero-quota", twoReviews)
				s.Quota.QuotaRemainingPct = 0
				return s
			}(),
			role:     contract.RoleCoordinator,
			arbMode:  "elastic",
			wantSlot: false,
		},
		{
			name: "cordoned_pool_defers_reviews",
			snap: func() contract.DecisionSnapshot {
				s := makeReviewSnap("n01-mx-cordoned", twoReviews)
				s.Pool.Cordoned = true
				s.Pool.CordonReason = contract.ReasonPoolCordoned
				return s
			}(),
			role:     contract.RoleCoordinator,
			arbMode:  "elastic",
			wantSlot: false,
		},
		{
			name: "domain_unknown_coverage_still_matches_oracle",
			snap: func() contract.DecisionSnapshot {
				s := makeReviewSnap("n01-mx-domain-unknown", twoReviews)
				s.DriverCoverage = []contract.DriverCoverageStatus{{
					Runtime:          contract.RuntimeAntigravity,
					MemberRole:       contract.RoleWorker,
					SupportsPreTurn:  true,
					SupportsPostTurn: false,
					CoverageGap:      true,
					GapReason:        contract.ReasonCoverageGap,
				}}
				return s
			}(),
			role:     contract.RoleCoordinator,
			arbMode:  "elastic",
			wantSlot: true,
		},
		{
			name: "partial_capacity_fits_one_defers_one",
			snap: func() contract.DecisionSnapshot {
				s := makeReviewSnap("n01-mx-partial", twoReviews)
				s.Frontier.ReadyTasks = nil
				oneCPU := twoReviews[0].Vector.CPUMilli
				if oneCPU <= 0 {
					oneCPU = 1000
				}
				s.Pool.Free.CPUMilli = oneCPU
				s.Pool.Envelope.CPUMilli = max(s.Pool.Envelope.CPUMilli, oneCPU)
				return s
			}(),
			role:     contract.RoleCoordinator,
			arbMode:  "elastic",
			wantSlot: true,
		},
		{
			name: "at_capacity_max_member_slots_zero_openings",
			snap: func() contract.DecisionSnapshot {
				s := makeReviewSnap("n01-mx-at-cap", twoReviews)
				s.Workforce.MaxMemberSlots = max(1, s.Workforce.Active+s.Workforce.Starting)
				s.Workforce.AdditionalOpenings = 0
				s.Frontier.PendingLaunches = 0
				return s
			}(),
			role:     contract.RoleCoordinator,
			arbMode:  "elastic",
			wantSlot: false,
		},
		{
			name: "contracting_defers_new_reviews",
			snap: func() contract.DecisionSnapshot {
				s := makeReviewSnap("n01-mx-contracting", twoReviews)
				if s.Workforce.Active == 0 {
					s.Workforce.Active = 2
				}
				s.Workforce.Desired = max(1, s.Workforce.Active-1)
				return s
			}(),
			role:     contract.RoleCoordinator,
			arbMode:  "elastic",
			wantSlot: false,
		},
	}

	for _, tc := range matrix {
		tc := tc
		t.Run("matrix/"+tc.name, func(t *testing.T) {
			t.Parallel()

			var oracleArb, shArb contract.WorkforceArbitrator
			var shSpy *spyWorkforceArbitrator
			switch tc.arbMode {
			case "elastic":
				oracleArb = &spyWorkforceArbitrator{inner: elastic.NewArbitrator(elastic.Config{})}
				shSpy = &spyWorkforceArbitrator{inner: elastic.NewArbitrator(elastic.Config{})}
				shArb = shSpy
			case "error_fallback":
				oracleArb = &spyWorkforceArbitrator{inner: elastic.NewArbitrator(elastic.Config{}), err: errors.New("injected arb failure")}
				shSpy = &spyWorkforceArbitrator{inner: elastic.NewArbitrator(elastic.Config{}), err: errors.New("injected arb failure")}
				shArb = shSpy
			case "nil":
				oracleArb = nil
				shArb = nil
			}

			cfg := collective.Config{
				ActorRole:           tc.role,
				ContentionPolicy:    contract.DefaultContentionPolicy(),
				WorkforceArbitrator: oracleArb,
				GraphValidator:      revision.NewValidator(revision.ValidatorConfig{}),
				DisableCoalescing:   true,
			}
			oracle := collective.NewDeterministicEvaluator(cfg)
			wantBatch, err := oracle.Evaluate(ctx, tc.snap.Clone())
			if err != nil {
				t.Fatalf("oracle.Evaluate(%s): %v", tc.name, err)
			}

			// Freeze arbitrator outcome strictly outside shadow before evaluation.
			frozen := freezeArbitratorOutcome(shArb, tc.snap, contract.DefaultContentionPolicy())
			var prepCalls int64
			if shSpy != nil {
				prepCalls = shSpy.calls.Load()
				if prepCalls != 1 {
					t.Fatalf("%s expected 1 fixture-prep arbitrator call, got %d", tc.name, prepCalls)
				}
			}

			shEval, err := shadow.NewEvaluator(shadow.ShadowConfig{
				ActorRole: tc.role,
			})
			if err != nil {
				t.Fatalf("shadow.NewEvaluator: %v", err)
			}
			got, err := shEval.EvaluateShadow(tc.snap, shadow.ShadowInputOptions{ArbitratorOutcome: frozen})
			if err != nil {
				t.Fatalf("EvaluateShadow(%s): %v", tc.name, err)
			}
			// Repeat evaluation (including missing-source pass) cannot invoke shSpy again.
			got2, err := shEval.EvaluateShadow(tc.snap, shadow.ShadowInputOptions{ArbitratorOutcome: frozen})
			if err != nil {
				t.Fatalf("EvaluateShadow repeat(%s): %v", tc.name, err)
			}
			if got2.DecisionKey.Digest() != got.DecisionKey.Digest() {
				t.Fatalf("%s repeat evaluation drifted DecisionKey", tc.name)
			}
			if _, err := shEval.EvaluateShadow(tc.snap, shadow.ShadowInputOptions{
				ArbitratorOutcome: frozen,
				SourceOverrides:   map[string]shadow.SourceOverride{shadow.NodeQuota: {Status: kernel.SourceMissing}},
			}); err != nil {
				t.Fatalf("EvaluateShadow missing-source(%s): %v", tc.name, err)
			}
			if tc.arbMode == "nil" {
				gotAbsent, err := shEval.EvaluateShadow(tc.snap, shadow.ShadowInputOptions{
					ArbitratorOutcome: &shadow.ArbitratorOutcome{Present: false},
				})
				if err != nil {
					t.Fatalf("EvaluateShadow absent(%s): %v", tc.name, err)
				}
				if gotAbsent.DecisionKey.Digest() != got.DecisionKey.Digest() {
					t.Fatalf("%s nil vs Present=false outcome drifted", tc.name)
				}
			}
			if shSpy != nil && (shSpy.calls.Load() != prepCalls || shSpy.rankCalls.Load() != 0) {
				t.Fatalf("%s shadow invoked arbitrator: calls=%d want=%d rankCalls=%d", tc.name, shSpy.calls.Load(), prepCalls, shSpy.rankCalls.Load())
			}
			assertMatchesFinalizedBatchCrossCheck(t, tc.name, wantBatch, got)
			if tc.wantSlot && len(got.Slots) != 1 {
				t.Fatalf("%s expected 1 start_verification slot, got %d", tc.name, len(got.Slots))
			}
			if !tc.wantSlot && len(got.Slots) != 0 {
				t.Fatalf("%s expected 0 slots, got %d", tc.name, len(got.Slots))
			}
		})
	}
}

func TestN01ShadowBranchCountersStaleBlockingAndNegativeControls(t *testing.T) {
	t.Parallel()

	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	base := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	profID := base.Frontier.ReadyTasks[0].ProfileID
	vec := base.Frontier.ReadyTasks[0].Vector
	base.SnapshotID = "n01-branch-seed"
	base.TriggerEventID = "ev-n01-branch-seed"
	base.QuotaRev = 9
	base.Quota = contract.QuotaSnapshot{QuotaRev: 9, BudgetRemainingPct: 90, QuotaRemainingPct: 90}
	base.Frontier.EligibleReviews = []contract.EligibleReviewView{
		{ReviewID: "rev-a", TaskName: "task-rev-a", Generation: 4, ProfileID: profID, Vector: vec},
		{ReviewID: "rev-b", TaskName: "task-rev-b", Generation: 5, ProfileID: profID, Vector: vec},
	}
	base.TaskGenerations = map[string]uint64{
		"task-rev-a": 4,
		"task-rev-b": 5,
	}

	arbSpy := &spyWorkforceArbitrator{inner: elastic.NewArbitrator(elastic.Config{})}
	frozen := freezeArbitratorOutcome(arbSpy, base, contract.DefaultContentionPolicy())
	if arbSpy.calls.Load() != 1 {
		t.Fatalf("expected 1 fixture-prep arbitrator call, got %d", arbSpy.calls.Load())
	}
	ev, err := shadow.NewEvaluator(shadow.ShadowConfig{})
	if err != nil {
		t.Fatalf("shadow.NewEvaluator: %v", err)
	}

	// 1. Seed evaluation + duplicate observation idempotency.
	r1, err := ev.EvaluateShadow(base, shadow.ShadowInputOptions{RequestID: "n01-req-1", ArbitratorOutcome: frozen})
	if err != nil {
		t.Fatalf("EvaluateShadow r1: %v", err)
	}
	r2, err := ev.EvaluateShadow(base, shadow.ShadowInputOptions{RequestID: "n01-req-1", ArbitratorOutcome: frozen})
	if err != nil {
		t.Fatalf("EvaluateShadow r2: %v", err)
	}
	if shadow.CheckRequestReplay(&r1, r2) != mater.ReplayIdentical {
		t.Fatalf("duplicate observation did not return ReplayIdentical")
	}
	if r1.DecisionKey.Digest() != r2.DecisionKey.Digest() ||
		r1.OperationIDs[shadow.SlotStartVerification] != r2.OperationIDs[shadow.SlotStartVerification] {
		t.Fatal("duplicate observation drifted DecisionKey or OperationID")
	}

	// 2. Independent branch proof via Mater FollowUp + CachedValues + CallCounters.
	cached := r1.CachedValuesForNextPass()
	authSnap := base.Clone()
	authSnap.CapabilityRev++
	rAuth, err := ev.EvaluateShadow(authSnap, shadow.ShadowInputOptions{
		FollowUp:          true,
		PriorSources:      r1.Sources,
		CachedValues:      cached,
		ActorRole:         contract.RoleWorker,
		ArbitratorOutcome: frozen,
	})
	if err != nil {
		t.Fatalf("authority-only FollowUp: %v", err)
	}
	wantAuthCounts := shadow.CallSnapshot{Packing: 0, Availability: 0, Workforce: 0, ReviewEligibility: 1, Decision: 1}
	if rAuth.PassCounters != wantAuthCounts {
		t.Fatalf("authority-only branch counts = %+v, want %+v", rAuth.PassCounters, wantAuthCounts)
	}
	if rAuth.Decision.AuthorityMode != contract.AuthorityProposalOnly {
		t.Fatalf("expected worker authority change -> ProposalOnly, got %+v", rAuth.Decision)
	}

	// 3. Partial stale TaskGeneration blocks only task-rev-a, keeping task-rev-b eligible.
	partialStale, err := ev.EvaluateShadow(base, shadow.ShadowInputOptions{
		ArbitratorOutcome: frozen,
		LiveRevisions: &contract.LiveRevisionState{
			PlanHead: base.PlanHead,
			TaskGenerations: map[string]uint64{
				"task-rev-a": 99,
				"task-rev-b": 5,
			},
		},
	})
	if err != nil {
		t.Fatalf("EvaluateShadow partialStale: %v", err)
	}
	if partialStale.Decision.StaleBlocked {
		t.Fatalf("partial stale should preserve fresh review, got StaleBlocked=true")
	}
	if !slices.Equal(partialStale.Decision.StaleFilteredReviews, []string{"task-rev-a"}) {
		t.Fatalf("expected StaleFilteredReviews=[task-rev-a], got %+v", partialStale.Decision.StaleFilteredReviews)
	}
	if len(partialStale.Decision.ProposedActions) != 1 ||
		!slices.Equal(partialStale.Decision.ProposedActions[0].Params.ReviewTaskNames, []string{"task-rev-b"}) {
		t.Fatalf("expected unaffected task-rev-b kept, got %+v", partialStale.Decision.ProposedActions)
	}

	// 4. Full PlanHead mismatch blocks review decision cleanly with zero slots.
	fullStale, err := ev.EvaluateShadow(base, shadow.ShadowInputOptions{
		ArbitratorOutcome: frozen,
		LiveRevisions:     &contract.LiveRevisionState{PlanHead: "plan-head-mutated"},
	})
	if err != nil {
		t.Fatalf("EvaluateShadow fullStale: %v", err)
	}
	if !fullStale.Decision.StaleBlocked || fullStale.Decision.StaleReason != contract.ReasonStalePlanHead || len(fullStale.Slots) != 0 {
		t.Fatalf("expected fullStale to block verification and suppress slots, got dec=%+v slots=%d", fullStale.Decision, len(fullStale.Slots))
	}

	// 5. Missing required authenticated source abstains at Mater kernel boundary.
	abstainRes, err := ev.EvaluateShadow(base, shadow.ShadowInputOptions{
		ArbitratorOutcome: frozen,
		SourceOverrides: map[string]shadow.SourceOverride{
			shadow.NodeQuota: {Status: kernel.SourceRevoked},
		},
	})
	if err != nil {
		t.Fatalf("EvaluateShadow missing source: %v", err)
	}
	if abstainRes.DecisionRecord.Outcome != kernel.OutcomeAbstain ||
		abstainRes.DecisionRecord.Reason != kernel.ReasonMissingEvidence ||
		len(abstainRes.Slots) != 0 {
		t.Fatalf("expected kernel OutcomeAbstain/ReasonMissingEvidence + 0 slots, got rec=%+v slots=%d", abstainRes.DecisionRecord, len(abstainRes.Slots))
	}
	if arbSpy.calls.Load() != 1 || arbSpy.rankCalls.Load() != 0 {
		t.Fatalf("shadow invoked arbitrator across repeat/stale/missing-source evaluations: calls=%d rankCalls=%d", arbSpy.calls.Load(), arbSpy.rankCalls.Load())
	}

	// 6. Negative controls on raw ComparePreFinalizationVerification inputs.
	rawDisp := r1.Decision.VerificationDisposition
	rawActs := r1.Decision.ProposedActions
	if err := shadow.ComparePreFinalizationVerification(rawDisp, rawActs, r1); err != nil {
		t.Fatalf("expected clean compare on base: %v", err)
	}
	mutSummary := rawDisp
	mutSummary.Summary = "tampered summary"
	if err := shadow.ComparePreFinalizationVerification(mutSummary, rawActs, r1); err == nil {
		t.Fatal("negative control: expected ComparePreFinalizationVerification to reject mutated summary")
	}
	mutTask := slices.Clone(rawActs)
	for i := range mutTask {
		if mutTask[i].Kind == contract.ActionStartVerification {
			cp := mutTask[i]
			cp.Params.ReviewTaskNames = []string{"wrong-review-task"}
			mutTask[i] = cp
		}
	}
	if err := shadow.ComparePreFinalizationVerification(rawDisp, mutTask, r1); err == nil || !strings.Contains(err.Error(), "mismatch") {
		t.Fatalf("negative control: expected ReviewTaskNames mismatch error, got %v", err)
	}
}

func seedFrozenIndex(t *testing.T, fc FrozenEvalContext) (*collective.FrontierIndex, collective.FrontierStats) {
	t.Helper()
	idx := collective.NewFrontierIndex()
	seed := fc.SeedSnapshot.Clone()
	if seed.SwarmID == "" && len(fc.Targets) > 0 {
		seed = fc.Targets[0].Clone()
	}
	if err := idx.SeedFromSnapshot(seed); err != nil {
		t.Fatalf("seedFrozenIndex SeedFromSnapshot: %v", err)
	}
	for _, d := range fc.Deltas {
		if _, err := idx.ApplyDelta(seed.SwarmID, d); err != nil {
			t.Fatalf("seedFrozenIndex ApplyDelta: %v", err)
		}
	}
	for _, ev := range fc.ObservedEvents {
		cp := ev
		if _, err := idx.ObserveTurn(cp); err != nil {
			t.Fatalf("seedFrozenIndex ObserveTurn: %v", err)
		}
	}
	for _, pd := range fc.PriorDirections {
		idx.RecordCommittedDirection(pd.SwarmID, pd.Direction, pd.Snapshot.Clone())
	}
	for _, wk := range fc.WakeOutcomes {
		if err := idx.RecordWakeOutcome(wk.SwarmID, wk.PlanHead, wk.TaskGens, wk.Result); err != nil {
			t.Fatalf("seedFrozenIndex RecordWakeOutcome: %v", err)
		}
	}
	stats, _ := idx.Summary(seed.SwarmID)
	return idx, stats
}
