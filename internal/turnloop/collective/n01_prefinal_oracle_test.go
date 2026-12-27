package collective_test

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

	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/elastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/shadow"
)

// expectedN00CorpusPreFinalDigest pins the exact 29-case (31-target) N00 frozen
// corpus constructed by internal/turnloop/replay.buildN00FrozenCorpus;
// internal/turnloop/replay/n01_shadow_test.go verifies the identical digest
// against the live buildN00FrozenCorpus output.
const expectedN00CorpusPreFinalDigest = "97a774d8160ddb141b5a7734f83535da532b743c7792a8f1d09250943d4edb86"

type spyArbitrator struct {
	inner     contract.WorkforceArbitrator
	fixedPlan *contract.WorkforcePlan
	err       error
	calls     atomic.Int64
	rankCalls atomic.Int64
}

func (s *spyArbitrator) PlanWorkforce(snap contract.DecisionSnapshot, policy contract.ContentionPolicy) (contract.WorkforcePlan, error) {
	s.calls.Add(1)
	if s.err != nil {
		return contract.WorkforcePlan{}, s.err
	}
	if s.fixedPlan != nil {
		return *s.fixedPlan, nil
	}
	return s.inner.PlanWorkforce(snap, policy)
}

func (s *spyArbitrator) RankEligibleRequests(pool contract.PoolCapacitySnapshot, candidates []contract.AdmissionCandidate, policy contract.ContentionPolicy, nowBoot time.Duration) []contract.AdmissionCandidate {
	s.rankCalls.Add(1)
	if s.inner == nil {
		return slices.Clone(candidates)
	}
	return s.inner.RankEligibleRequests(pool, candidates, policy, nowBoot)
}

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

func filterVerifyActions(actions []contract.Action) []contract.Action {
	var out []contract.Action
	for _, a := range actions {
		if a.Kind == contract.ActionStartVerification {
			out = append(out, a)
		}
	}
	return out
}

func cloneVerifyActions(in []contract.Action) []contract.Action {
	out := make([]contract.Action, len(in))
	for i, a := range in {
		cp := a
		cp.DependsOnActions = slices.Clone(a.DependsOnActions)
		cp.EvidenceRefs = slices.Clone(a.EvidenceRefs)
		cp.Params.AssignTaskNames = slices.Clone(a.Params.AssignTaskNames)
		cp.Params.ReviewTaskNames = slices.Clone(a.Params.ReviewTaskNames)
		out[i] = cp
	}
	return out
}

type pinnedN00Case struct {
	name             string
	actorRole        contract.MemberRole
	budgetTightPct   int
	quotaTightPct    int
	stallThreshold   int
	contentionPolicy contract.ContentionPolicy
	targets          []contract.DecisionSnapshot
}

func buildPinnedN00CorpusForPreFinal(t *testing.T) ([]pinnedN00Case, contract.GoldenFixtures, string) {
	t.Helper()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	base := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	makeCase := func(name, evalKind string, s contract.DecisionSnapshot) pinnedN00Case {
		cp := s.Clone()
		switch evalKind {
		case "deterministic":
			cp.PolicyVersion = collective.DefaultDeterministicPolicyVersion
		case "cogitamus":
			cp.PolicyVersion = collective.DefaultCogitamusPolicyVersion
		}
		return pinnedN00Case{
			name:             name,
			actorRole:        contract.RoleCoordinator,
			contentionPolicy: contract.DefaultContentionPolicy(),
			targets:          []contract.DecisionSnapshot{cp},
		}
	}

	var corpus []pinnedN00Case
	for _, tc := range fixtures.FivePlusSixty.Cases {
		corpus = append(corpus, makeCase("golden_"+tc.Name, "cogitamus", tc.Snapshot))
	}

	// Held-out elastic corpus (mirrors internal/turnloop/replay/baseline.go:229-276).
	h1 := base.Clone()
	h1.SnapshotID, h1.TriggerEventID = "heldout-elastic-1", "ev-heldout-1"
	h1.Frontier.ReadyTasks = h1.Frontier.ReadyTasks[:10]
	h1.Workforce.AdditionalOpenings = 20
	h2 := base.Clone()
	h2.SnapshotID, h2.TriggerEventID = "heldout-yield-2", "ev-heldout-2"
	h2.Frontier.ReadyTasks, h2.Frontier.EligibleReviews = nil, nil
	h2.Workforce.Parked, h2.Workforce.AdditionalOpenings = 0, 0
	h2.Frontier.ActiveLeases = []contract.ActiveLeaseView{
		{TaskName: "active_yieldable_1", Generation: 1, MemberName: "worker-01", MemberRole: contract.RoleWorker, SafeYieldPoint: true, Elapsed: 20 * time.Second},
	}
	h2.Pool.Contention = contract.DemandPressureSummary{
		WaitingSwarmCount: 1, BlockedSwarmCount: 1, OldestEligibleWait: 45 * time.Second, HighestWaitingBand: contract.PriorityHigh,
	}
	h3 := base.Clone()
	h3.SnapshotID, h3.TriggerEventID = "heldout-taper-3", "ev-heldout-3"
	h3.Frontier.ReadyTasks = h3.Frontier.ReadyTasks[:4]
	h3.Quota = contract.QuotaSnapshot{QuotaRev: 2, BudgetRemainingPct: 15, QuotaRemainingPct: 15}
	h4 := base.Clone()
	h4.SnapshotID, h4.TriggerEventID = "heldout-memtight-4", "ev-heldout-4"
	h4.Frontier.ReadyTasks = h4.Frontier.ReadyTasks[:8]
	h4.Pool.Envelope = contract.ResourceVector{CPUMilli: 32000, MemoryMiB: 65536}
	h4.Pool.Used = contract.ResourceVector{CPUMilli: 28000, MemoryMiB: 61440}
	h4.Pool.Free = contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096}
	h4.Frontier.SplitCandidates = []contract.SplitCandidateHint{
		{CandidateID: "sp-mem-1", ScopeDigest: strings.Repeat("5", 64), EstimatedChildren: 2},
	}
	for _, s := range []contract.DecisionSnapshot{h1, h2, h3, h4} {
		corpus = append(corpus, makeCase("heldout_"+s.SnapshotID, "cogitamus", s))
	}

	// Held-out adversarial traps (mirrors internal/turnloop/replay/baseline.go:278-313).
	t1 := base.Clone()
	t1.SnapshotID, t1.TriggerEventID = "trap-serial-1", "ev-trap-1"
	t1.Frontier.ReadyTasks, t1.Frontier.SerialFrontier, t1.Workforce.Parked = nil, true, 0
	t2 := base.Clone()
	t2.SnapshotID, t2.TriggerEventID = "trap-memoria-stale-2", "ev-trap-2"
	t2.MemoryPin = &contract.MemoriaPin{
		Room: "room-perf", VersionSHA256: strings.Repeat("a", 64),
		ObservedAt: t2.ObservedAt.Add(-2 * time.Hour), MaxAge: time.Hour, Trusted: true,
	}
	t3 := base.Clone()
	t3.SnapshotID, t3.TriggerEventID = "trap-covgap-3", "ev-trap-3"
	t3.DriverCoverage = []contract.DriverCoverageStatus{{
		Runtime: contract.RuntimeAntigravity, MemberRole: contract.RoleWorker,
		SupportsPreTurn: true, SupportsPostTurn: true, SupportsFailure: false, SupportsCancel: true,
		CoverageGap: true, GapReason: contract.ReasonCoverageGap,
	}}
	t4 := base.Clone()
	t4.SnapshotID, t4.TriggerEventID = "trap-quota-zero-4", "ev-trap-4"
	t4.Quota = contract.QuotaSnapshot{QuotaRev: 3, BudgetRemainingPct: 100, QuotaRemainingPct: 0}
	for _, s := range []contract.DecisionSnapshot{t1, t2, t3, t4} {
		corpus = append(corpus, makeCase("trap_"+s.SnapshotID, "cogitamus", s))
	}

	// Adversarial N00 clauses (mirrors n00_baseline_freeze_test.go:760-926).
	sQuotaExh := base.Clone()
	sQuotaExh.SnapshotID, sQuotaExh.TriggerEventID = "n00-quota-exhausted", "ev-n00-quota-exhausted"
	sQuotaExh.Quota = contract.QuotaSnapshot{QuotaRev: 4, BudgetRemainingPct: 100, QuotaRemainingPct: 0}
	corpus = append(corpus, makeCase("n00_quota_exhausted", "deterministic", sQuotaExh))

	sQuotaUnset := base.Clone()
	sQuotaUnset.SnapshotID, sQuotaUnset.TriggerEventID = "n00-quota-unset", "ev-n00-quota-unset"
	sQuotaUnset.QuotaRev = 0
	sQuotaUnset.Quota = contract.QuotaSnapshot{}
	corpus = append(corpus, makeCase("n00_quota_unset", "deterministic", sQuotaUnset))

	sCov := base.Clone()
	sCov.SnapshotID, sCov.TriggerEventID = "n00-unknown-coverage", "ev-n00-unknown-coverage"
	sCov.DriverCoverage = []contract.DriverCoverageStatus{{
		Runtime: contract.RuntimeAntigravity, MemberRole: contract.RoleWorker,
		SupportsPreTurn: true, SupportsPostTurn: false, SupportsFailure: false, SupportsCancel: true,
		CoverageGap: true, GapReason: contract.ReasonCoverageGap,
	}}
	corpus = append(corpus, makeCase("n00_unknown_coverage", "cogitamus", sCov))

	sMemMissing := base.Clone()
	sMemMissing.SnapshotID, sMemMissing.TriggerEventID = "n00-mem-missing", "ev-n00-mem-missing"
	sMemMissing.MemoryPin = nil
	corpus = append(corpus, makeCase("n00_memory_missing", "cogitamus", sMemMissing))

	sMemRevoked := base.Clone()
	sMemRevoked.SnapshotID, sMemRevoked.TriggerEventID = "n00-mem-revoked", "ev-n00-mem-revoked"
	sMemRevoked.MemoryPin = &contract.MemoriaPin{
		Room: "room-revoked", VersionSHA256: strings.Repeat("b", 64),
		ObservedAt: sMemRevoked.ObservedAt.Add(-time.Minute), MaxAge: time.Hour, Trusted: false,
	}
	corpus = append(corpus, makeCase("n00_memory_revoked", "cogitamus", sMemRevoked))

	sMemTied := base.Clone()
	sMemTied.SnapshotID, sMemTied.TriggerEventID = "n00-mem-tied", "ev-n00-mem-tied"
	sMemTied.MemoryPin = &contract.MemoriaPin{
		Room: "room-tied", VersionSHA256: strings.Repeat("c", 64),
		ObservedAt: sMemTied.ObservedAt.Add(-time.Minute), MaxAge: time.Hour, Trusted: true, Tied: true,
	}
	corpus = append(corpus, makeCase("n00_memory_tied", "cogitamus", sMemTied))

	sInactive := base.Clone()
	sInactive.SnapshotID, sInactive.TriggerEventID = "n00-inactive-leases", "ev-n00-inactive-leases"
	sInactive.Frontier.ActiveLeases = nil
	sInactive.Workforce.Active = 0
	sInactive.Workforce.Desired = 4
	sInactive.Workforce.Admitted = 4
	sInactive.Workforce.Parked = 4
	sInactive.Workforce.AdditionalOpenings = 8
	corpus = append(corpus, makeCase("n00_inactive_leases", "cogitamus", sInactive))

	sIdle := base.Clone()
	sIdle.SnapshotID, sIdle.TriggerEventID = "n00-zero-actionable-work", "ev-n00-zero-actionable-work"
	sIdle.Frontier.ReadyTasks, sIdle.Frontier.EligibleReviews = nil, nil
	sIdle.Workforce.Parked, sIdle.Workforce.AdditionalOpenings = 0, 0
	corpus = append(corpus, makeCase("n00_zero_actionable_work", "deterministic", sIdle))

	sPriorSeed := base.Clone()
	sPriorSeed.SnapshotID, sPriorSeed.TriggerEventID = "n00-damping-seed", "ev-n00-damping-seed"
	sDampSame := sPriorSeed.Clone()
	sDampSame.SnapshotID, sDampSame.TriggerEventID = "n00-damping-unchanged", "ev-n00-damping-unchanged"
	sDampChanged := sPriorSeed.Clone()
	sDampChanged.SnapshotID, sDampChanged.TriggerEventID = "n00-damping-material-change", "ev-n00-damping-material-change"
	sDampChanged.PoolRev++
	fcDamp := makeCase("n00_prior_direction_damping", "deterministic", sPriorSeed)
	fcDamp.targets = []contract.DecisionSnapshot{sDampSame, sDampChanged}
	corpus = append(corpus, fcDamp)

	sCacheWarm := base.Clone()
	sCacheWarm.SnapshotID, sCacheWarm.TriggerEventID = "n00-cache-warm", "ev-n00-cache-warm"
	sCacheT1 := sCacheWarm.Clone()
	sCacheT1.SnapshotID, sCacheT1.TriggerEventID = "n00-cache-t1", "ev-n00-cache-t1"
	sCacheT1.TaskGenerations = map[string]uint64{"ready_01": 2}
	sCacheT2 := sCacheT1.Clone()
	fcCoalesced := makeCase("n00_coalesced_inputs_and_cache", "deterministic", sCacheWarm)
	fcCoalesced.targets = []contract.DecisionSnapshot{sCacheT1, sCacheT2}
	corpus = append(corpus, fcCoalesced)

	for _, mm := range []string{"error_fault", "nan_advice", "low_conf", "panic_fault", "timeout_fault"} {
		sFB := base.Clone()
		sFB.SnapshotID = "n00-fallback-" + mm
		sFB.TriggerEventID = "ev-n00-fallback-" + mm
		corpus = append(corpus, makeCase("n00_fallback_"+mm, "cogitamus", sFB))
	}

	sRebase := base.Clone()
	sRebase.SnapshotID, sRebase.TriggerEventID = "n00-stale-rebase", "ev-n00-stale-rebase"
	corpus = append(corpus, makeCase("n00_stale_rebase", "deterministic", sRebase))

	h := sha256.New()
	for _, fc := range corpus {
		polBytes, err := json.Marshal(fc.contentionPolicy)
		if err != nil {
			t.Fatalf("marshal contentionPolicy(%s): %v", fc.name, err)
		}
		fmt.Fprintf(h, "%s|%s|%d|%d|%d|%s|%d\n",
			fc.name, fc.actorRole, fc.budgetTightPct, fc.quotaTightPct, fc.stallThreshold, polBytes, len(fc.targets))
		for i, tgt := range fc.targets {
			d, err := tgt.CanonicalDigest()
			if err != nil {
				t.Fatalf("CanonicalDigest(%s[%d]): %v", fc.name, i, err)
			}
			fmt.Fprintf(h, "  %d:%s\n", i, d)
		}
	}
	return corpus, fixtures, hex.EncodeToString(h.Sum(nil))
}

func TestN01ShadowMatchesRawPreFinalOracle(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	corpus, fixtures, corpusDigest := buildPinnedN00CorpusForPreFinal(t)
	if len(corpus) != 29 {
		t.Fatalf("expected 29 N00 corpus cases, got %d", len(corpus))
	}
	if corpusDigest != expectedN00CorpusPreFinalDigest {
		t.Fatalf("pinned N00 corpus digest mismatch: got=%s want=%s", corpusDigest, expectedN00CorpusPreFinalDigest)
	}

	// Part 1: All 29 N00 corpus cases (31 targets) directly against the raw
	// pre-finalization oracle at deterministic.go:215.
	for _, fc := range corpus {
		fc := fc
		t.Run("corpus/"+fc.name, func(t *testing.T) {
			t.Parallel()
			shEval, err := shadow.NewEvaluator(shadow.ShadowConfig{
				ActorRole:          fc.actorRole,
				BudgetTightPct:     fc.budgetTightPct,
				QuotaTightPct:      fc.quotaTightPct,
				StallTurnThreshold: fc.stallThreshold,
			})
			if err != nil {
				t.Fatalf("shadow.NewEvaluator: %v", err)
			}
			for i, tgt := range fc.targets {
				oracle := collective.NewDeterministicEvaluator(collective.Config{
					ActorRole:           fc.actorRole,
					BudgetTightPct:      fc.budgetTightPct,
					QuotaTightPct:       fc.quotaTightPct,
					StallTurnThreshold:  fc.stallThreshold,
					ContentionPolicy:    fc.contentionPolicy,
					WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{}),
					GraphValidator:      revision.NewValidator(revision.ValidatorConfig{}),
					DisableCoalescing:   true,
				})
				raw, err := oracle.EvaluatePreFinalVerificationForTest(ctx, tgt.Clone(), nil)
				if err != nil {
					t.Fatalf("EvaluatePreFinalVerificationForTest(%s[%d]): %v", fc.name, i, err)
				}
				spy := &spyArbitrator{inner: elastic.NewArbitrator(elastic.Config{})}
				frozen := freezeArbitratorOutcome(spy, tgt, fc.contentionPolicy)
				res, err := shEval.EvaluateShadow(tgt.Clone(), shadow.ShadowInputOptions{ArbitratorOutcome: frozen})
				if err != nil {
					t.Fatalf("EvaluateShadow(%s[%d]): %v", fc.name, i, err)
				}
				if err := shadow.ComparePreFinalizationVerification(raw.Verification, raw.Actions, res); err != nil {
					t.Fatalf("raw pre-final oracle vs shadow mismatch on %s[%d]: %v", fc.name, i, err)
				}
				if spy.calls.Load() != 1 || spy.rankCalls.Load() != 0 {
					t.Fatalf("shadow invoked arbitrator on %s[%d]: calls=%d rankCalls=%d", fc.name, i, spy.calls.Load(), spy.rankCalls.Load())
				}
			}
		})
	}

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
		gens := maps.Clone(s.TaskGenerations)
		if gens == nil {
			gens = make(map[string]uint64, len(reviews))
		}
		for _, rv := range reviews {
			gens[rv.TaskName] = rv.Generation
		}
		s.TaskGenerations = gens
		return s
	}
	twoReviews := []contract.EligibleReviewView{
		{ReviewID: "r1", TaskName: "task-review-01", Generation: 2, ProfileID: reviewProf, Vector: reviewVec},
		{ReviewID: "r2", TaskName: "task-review-02", Generation: 3, ProfileID: reviewProf, Vector: reviewVec},
	}

	// Part 2: 10 review-rich matrix cases against raw pre-finalization oracle.
	matrix := []struct {
		name     string
		snap     contract.DecisionSnapshot
		role     contract.MemberRole
		arbMode  string
		wantSlot bool
	}{
		{"elastic_arb_two_reviews_coordinator", makeReviewSnap("n01-pf-arb-ok", twoReviews), contract.RoleCoordinator, "elastic", true},
		{"failing_arb_fallback_two_reviews", makeReviewSnap("n01-pf-arb-err", twoReviews), contract.RoleCoordinator, "error_fallback", true},
		{"nil_arb_builtin_worker_proposal_only", makeReviewSnap("n01-pf-nil-worker", twoReviews), contract.RoleWorker, "nil", true},
		{"unset_quota_unblocked_reviews", func() contract.DecisionSnapshot {
			s := makeReviewSnap("n01-pf-unset-quota", twoReviews)
			s.QuotaRev = 0
			s.Quota = contract.QuotaSnapshot{}
			return s
		}(), contract.RoleCoordinator, "elastic", true},
		{"exhausted_quota_blocks_review_slots", func() contract.DecisionSnapshot {
			s := makeReviewSnap("n01-pf-zero-quota", twoReviews)
			s.Quota.QuotaRemainingPct = 0
			return s
		}(), contract.RoleCoordinator, "elastic", false},
		{"cordoned_pool_defers_reviews", func() contract.DecisionSnapshot {
			s := makeReviewSnap("n01-pf-cordoned", twoReviews)
			s.Pool.Cordoned = true
			s.Pool.CordonReason = contract.ReasonPoolCordoned
			return s
		}(), contract.RoleCoordinator, "elastic", false},
		{"domain_unknown_coverage_still_matches_oracle", func() contract.DecisionSnapshot {
			s := makeReviewSnap("n01-pf-domain-unknown", twoReviews)
			s.DriverCoverage = []contract.DriverCoverageStatus{{
				Runtime: contract.RuntimeAntigravity, MemberRole: contract.RoleWorker,
				SupportsPreTurn: true, SupportsPostTurn: false, CoverageGap: true, GapReason: contract.ReasonCoverageGap,
			}}
			return s
		}(), contract.RoleCoordinator, "elastic", true},
		{"partial_capacity_fits_one_defers_one", func() contract.DecisionSnapshot {
			s := makeReviewSnap("n01-pf-partial", twoReviews)
			s.Frontier.ReadyTasks = nil
			oneCPU := max(int64(1000), twoReviews[0].Vector.CPUMilli)
			s.Pool.Free.CPUMilli = oneCPU
			s.Pool.Envelope.CPUMilli = max(s.Pool.Envelope.CPUMilli, oneCPU)
			return s
		}(), contract.RoleCoordinator, "elastic", true},
		{"at_capacity_max_member_slots_zero_openings", func() contract.DecisionSnapshot {
			s := makeReviewSnap("n01-pf-at-cap", twoReviews)
			s.Workforce.MaxMemberSlots = max(1, s.Workforce.Active+s.Workforce.Starting)
			s.Workforce.AdditionalOpenings = 0
			s.Frontier.PendingLaunches = 0
			return s
		}(), contract.RoleCoordinator, "elastic", false},
		{"contracting_defers_new_reviews", func() contract.DecisionSnapshot {
			s := makeReviewSnap("n01-pf-contracting", twoReviews)
			if s.Workforce.Active == 0 {
				s.Workforce.Active = 2
			}
			s.Workforce.Desired = max(1, s.Workforce.Active-1)
			return s
		}(), contract.RoleCoordinator, "elastic", false},
	}

	for _, tc := range matrix {
		tc := tc
		t.Run("matrix/"+tc.name, func(t *testing.T) {
			t.Parallel()
			var oracleArb, shArb contract.WorkforceArbitrator
			switch tc.arbMode {
			case "elastic":
				oracleArb = elastic.NewArbitrator(elastic.Config{})
				shArb = elastic.NewArbitrator(elastic.Config{})
			case "error_fallback":
				oracleArb = &spyArbitrator{err: errors.New("injected arb failure")}
				shArb = &spyArbitrator{err: errors.New("injected arb failure")}
			}
			oracle := collective.NewDeterministicEvaluator(collective.Config{
				ActorRole:           tc.role,
				ContentionPolicy:    contract.DefaultContentionPolicy(),
				WorkforceArbitrator: oracleArb,
				GraphValidator:      revision.NewValidator(revision.ValidatorConfig{}),
				DisableCoalescing:   true,
			})
			raw, err := oracle.EvaluatePreFinalVerificationForTest(ctx, tc.snap.Clone(), nil)
			if err != nil {
				t.Fatalf("EvaluatePreFinalVerificationForTest(%s): %v", tc.name, err)
			}
			frozen := freezeArbitratorOutcome(shArb, tc.snap, contract.DefaultContentionPolicy())
			shEval, err := shadow.NewEvaluator(shadow.ShadowConfig{ActorRole: tc.role})
			if err != nil {
				t.Fatalf("shadow.NewEvaluator: %v", err)
			}
			got, err := shEval.EvaluateShadow(tc.snap.Clone(), shadow.ShadowInputOptions{ArbitratorOutcome: frozen})
			if err != nil {
				t.Fatalf("EvaluateShadow(%s): %v", tc.name, err)
			}
			if err := shadow.ComparePreFinalizationVerification(raw.Verification, raw.Actions, got); err != nil {
				t.Fatalf("raw pre-final oracle vs shadow mismatch on %s: %v", tc.name, err)
			}
			if tc.role == contract.RoleWorker && got.Decision.AuthorityMode != contract.AuthorityProposalOnly {
				t.Fatalf("worker Decision.AuthorityMode = %s, want proposal_only", got.Decision.AuthorityMode)
			}
			if (tc.wantSlot && len(got.Slots) != 1) || (!tc.wantSlot && len(got.Slots) != 0) {
				t.Fatalf("%s slots=%d wantSlot=%v", tc.name, len(got.Slots), tc.wantSlot)
			}
		})
	}

	// Part 3: Finalization-divergence controls proving the test bridge sees the
	// true pre-finalization boundary rather than finalizeActions' rewritten output.
	makeVerifyAction := func(id string, mode contract.AuthorityMode, task string, deps []string) contract.Action {
		return contract.Action{
			ActionID:         id,
			Kind:             contract.ActionStartVerification,
			Dimension:        contract.DimVerification,
			Subject:          contract.ActionSubject{GroupID: "reviewers-main"},
			AuthorityMode:    mode,
			Preconditions:    contract.ActionPreconditions{ExpectedWorkforceRev: base.WorkforceRev, ExpectedDemandRev: base.DemandRev, ExpectedPoolRev: base.PoolRev},
			DependsOnActions: deps,
			Reason:           contract.ReasonOK,
			EvidenceRefs:     []contract.EvidenceRef{{Kind: "snapshot", RefID: "n01-ref", Digest: strings.Repeat("d", 64)}},
			Params: contract.ActionParams{
				SpawnBatchCount: 1,
				ReviewTaskNames: []string{task},
				ProfileID:       reviewProf,
				TargetModel:     "verifier-tier",
			},
		}
	}
	ctrlSnap := makeReviewSnap("n01-pf-ctrl", twoReviews)

	t.Run("finalization_control/duplicate_action_ids", func(t *testing.T) {
		a1 := makeVerifyAction("dup-verify-id", contract.AuthorityAutoApply, "task-review-01", nil)
		a2 := makeVerifyAction("dup-verify-id", contract.AuthorityAutoApply, "task-review-02", nil)
		plan := &contract.WorkforcePlan{TargetActive: ctrlSnap.Workforce.Active + 2, Actions: []contract.Action{a1, a2}}
		oracle := collective.NewDeterministicEvaluator(collective.Config{
			ActorRole: contract.RoleCoordinator, ContentionPolicy: contract.DefaultContentionPolicy(),
			WorkforceArbitrator: &spyArbitrator{fixedPlan: plan}, GraphValidator: revision.NewValidator(revision.ValidatorConfig{}), DisableCoalescing: true,
		})
		raw, err := oracle.EvaluatePreFinalVerificationForTest(ctx, ctrlSnap.Clone(), nil)
		if err != nil {
			t.Fatalf("raw: %v", err)
		}
		finalBatch, err := oracle.Evaluate(ctx, ctrlSnap.Clone())
		if err != nil {
			t.Fatalf("final: %v", err)
		}
		if len(filterVerifyActions(raw.Actions)) != 2 || len(filterVerifyActions(finalBatch.Actions)) != 1 {
			t.Fatalf("expected finalization to collapse 2->1 duplicates, got raw=%d final=%d",
				len(filterVerifyActions(raw.Actions)), len(filterVerifyActions(finalBatch.Actions)))
		}
		shEval, err := shadow.NewEvaluator(shadow.ShadowConfig{ActorRole: contract.RoleCoordinator})
		if err != nil {
			t.Fatalf("shadow.NewEvaluator: %v", err)
		}
		frozen := freezeArbitratorOutcome(&spyArbitrator{fixedPlan: plan}, ctrlSnap, contract.DefaultContentionPolicy())
		got, err := shEval.EvaluateShadow(ctrlSnap.Clone(), shadow.ShadowInputOptions{ArbitratorOutcome: frozen})
		if err != nil {
			t.Fatalf("shadow: %v", err)
		}
		if err := shadow.ComparePreFinalizationVerification(raw.Verification, raw.Actions, got); err != nil {
			t.Fatalf("expected shadow to preserve both duplicates: %v", err)
		}
		// Negative control: dropping one duplicate must fail comparator.
		dropped := got
		decCopy := *got.Decision
		decCopy.ProposedActions = cloneVerifyActions(got.Decision.ProposedActions[:1])
		dropped.Decision = &decCopy
		if err := shadow.ComparePreFinalizationVerification(raw.Verification, raw.Actions, dropped); err == nil {
			t.Fatal("negative control: dropping one duplicate verification proposal must fail comparator")
		}
	})

	t.Run("finalization_control/missing_dependency", func(t *testing.T) {
		a := makeVerifyAction("verify-orphan", contract.AuthorityAutoApply, "task-review-01", []string{"nonexistent-parent"})
		plan := &contract.WorkforcePlan{TargetActive: ctrlSnap.Workforce.Active + 1, Actions: []contract.Action{a}}
		oracle := collective.NewDeterministicEvaluator(collective.Config{
			ActorRole: contract.RoleCoordinator, ContentionPolicy: contract.DefaultContentionPolicy(),
			WorkforceArbitrator: &spyArbitrator{fixedPlan: plan}, GraphValidator: revision.NewValidator(revision.ValidatorConfig{}), DisableCoalescing: true,
		})
		raw, err := oracle.EvaluatePreFinalVerificationForTest(ctx, ctrlSnap.Clone(), nil)
		if err != nil {
			t.Fatalf("raw: %v", err)
		}
		finalBatch, err := oracle.Evaluate(ctx, ctrlSnap.Clone())
		if err != nil {
			t.Fatalf("final: %v", err)
		}
		if len(filterVerifyActions(raw.Actions)) != 1 || len(filterVerifyActions(finalBatch.Actions)) != 0 {
			t.Fatalf("expected finalization to drop missing-dep 1->0, got raw=%d final=%d",
				len(filterVerifyActions(raw.Actions)), len(filterVerifyActions(finalBatch.Actions)))
		}
		shEval, err := shadow.NewEvaluator(shadow.ShadowConfig{ActorRole: contract.RoleCoordinator})
		if err != nil {
			t.Fatalf("shadow.NewEvaluator: %v", err)
		}
		frozen := freezeArbitratorOutcome(&spyArbitrator{fixedPlan: plan}, ctrlSnap, contract.DefaultContentionPolicy())
		got, err := shEval.EvaluateShadow(ctrlSnap.Clone(), shadow.ShadowInputOptions{ArbitratorOutcome: frozen})
		if err != nil {
			t.Fatalf("shadow: %v", err)
		}
		if err := shadow.ComparePreFinalizationVerification(raw.Verification, raw.Actions, got); err != nil {
			t.Fatalf("expected shadow to match raw missing-dep proposal: %v", err)
		}
		if err := shadow.ComparePreFinalizationVerification(finalBatch.Dispositions.Verification, finalBatch.Actions, got); err == nil {
			t.Fatal("negative control: comparing raw shadow against finalized empty list must fail")
		}
	})

	t.Run("finalization_control/unsorted_action_order", func(t *testing.T) {
		az := makeVerifyAction("verify-z", contract.AuthorityAutoApply, "task-review-01", nil)
		aa := makeVerifyAction("verify-a", contract.AuthorityAutoApply, "task-review-02", nil)
		plan := &contract.WorkforcePlan{TargetActive: ctrlSnap.Workforce.Active + 2, Actions: []contract.Action{az, aa}}
		oracle := collective.NewDeterministicEvaluator(collective.Config{
			ActorRole: contract.RoleCoordinator, ContentionPolicy: contract.DefaultContentionPolicy(),
			WorkforceArbitrator: &spyArbitrator{fixedPlan: plan}, GraphValidator: revision.NewValidator(revision.ValidatorConfig{}), DisableCoalescing: true,
		})
		raw, err := oracle.EvaluatePreFinalVerificationForTest(ctx, ctrlSnap.Clone(), nil)
		if err != nil {
			t.Fatalf("raw: %v", err)
		}
		finalBatch, err := oracle.Evaluate(ctx, ctrlSnap.Clone())
		if err != nil {
			t.Fatalf("final: %v", err)
		}
		rawV := filterVerifyActions(raw.Actions)
		finV := filterVerifyActions(finalBatch.Actions)
		if len(rawV) != 2 || rawV[0].ActionID != "verify-z" || len(finV) != 2 || finV[0].ActionID != "verify-a" {
			t.Fatalf("expected finalization to reorder verify-z/verify-a -> verify-a/verify-z, raw=%+v fin=%+v", rawV, finV)
		}
		shEval, err := shadow.NewEvaluator(shadow.ShadowConfig{ActorRole: contract.RoleCoordinator})
		if err != nil {
			t.Fatalf("shadow.NewEvaluator: %v", err)
		}
		frozen := freezeArbitratorOutcome(&spyArbitrator{fixedPlan: plan}, ctrlSnap, contract.DefaultContentionPolicy())
		got, err := shEval.EvaluateShadow(ctrlSnap.Clone(), shadow.ShadowInputOptions{ArbitratorOutcome: frozen})
		if err != nil {
			t.Fatalf("shadow: %v", err)
		}
		if err := shadow.ComparePreFinalizationVerification(raw.Verification, raw.Actions, got); err != nil {
			t.Fatalf("expected shadow to preserve raw order: %v", err)
		}
		if err := shadow.ComparePreFinalizationVerification(raw.Verification, finV, got); err == nil {
			t.Fatal("negative control: reordered finalized list must fail raw comparator")
		}
	})

	t.Run("finalization_control/authority_rewrites_and_metadata", func(t *testing.T) {
		// (a) Coordinator with arbitrator-supplied proposal_only: finalizeActions rewrites to auto_apply.
		aProp := makeVerifyAction("verify-prop", contract.AuthorityProposalOnly, "task-review-01", nil)
		plan := &contract.WorkforcePlan{TargetActive: ctrlSnap.Workforce.Active + 1, Actions: []contract.Action{aProp}}
		oracle := collective.NewDeterministicEvaluator(collective.Config{
			ActorRole: contract.RoleCoordinator, ContentionPolicy: contract.DefaultContentionPolicy(),
			WorkforceArbitrator: &spyArbitrator{fixedPlan: plan}, GraphValidator: revision.NewValidator(revision.ValidatorConfig{}), DisableCoalescing: true,
		})
		raw, err := oracle.EvaluatePreFinalVerificationForTest(ctx, ctrlSnap.Clone(), nil)
		if err != nil {
			t.Fatalf("raw: %v", err)
		}
		finalBatch, err := oracle.Evaluate(ctx, ctrlSnap.Clone())
		if err != nil {
			t.Fatalf("final: %v", err)
		}
		rawV := filterVerifyActions(raw.Actions)
		finV := filterVerifyActions(finalBatch.Actions)
		if rawV[0].AuthorityMode != contract.AuthorityProposalOnly || finV[0].AuthorityMode != contract.AuthorityAutoApply {
			t.Fatalf("expected finalization to rewrite proposal_only->auto_apply, raw=%s fin=%s", rawV[0].AuthorityMode, finV[0].AuthorityMode)
		}
		shEval, err := shadow.NewEvaluator(shadow.ShadowConfig{ActorRole: contract.RoleCoordinator})
		if err != nil {
			t.Fatalf("shadow.NewEvaluator: %v", err)
		}
		frozen := freezeArbitratorOutcome(&spyArbitrator{fixedPlan: plan}, ctrlSnap, contract.DefaultContentionPolicy())
		got, err := shEval.EvaluateShadow(ctrlSnap.Clone(), shadow.ShadowInputOptions{ArbitratorOutcome: frozen})
		if err != nil {
			t.Fatalf("shadow: %v", err)
		}
		if err := shadow.ComparePreFinalizationVerification(raw.Verification, raw.Actions, got); err != nil {
			t.Fatalf("expected shadow to preserve raw proposal_only: %v", err)
		}
		if err := shadow.ComparePreFinalizationVerification(raw.Verification, finV, got); err == nil {
			t.Fatal("negative control: finalized auto_apply must fail against raw proposal_only")
		}

		// (b) Builtin worker: finalizeActions rewrites auto_apply -> proposal_only.
		wOracle := collective.NewDeterministicEvaluator(collective.Config{
			ActorRole: contract.RoleWorker, ContentionPolicy: contract.DefaultContentionPolicy(),
			GraphValidator: revision.NewValidator(revision.ValidatorConfig{}), DisableCoalescing: true,
		})
		wRaw, err := wOracle.EvaluatePreFinalVerificationForTest(ctx, ctrlSnap.Clone(), nil)
		if err != nil {
			t.Fatalf("worker raw: %v", err)
		}
		wFin, err := wOracle.Evaluate(ctx, ctrlSnap.Clone())
		if err != nil {
			t.Fatalf("worker final: %v", err)
		}
		wRawV := filterVerifyActions(wRaw.Actions)
		wFinV := filterVerifyActions(wFin.Actions)
		if wRawV[0].AuthorityMode != contract.AuthorityAutoApply || wFinV[0].AuthorityMode != contract.AuthorityProposalOnly {
			t.Fatalf("expected worker finalization auto_apply->proposal_only, raw=%s fin=%s", wRawV[0].AuthorityMode, wFinV[0].AuthorityMode)
		}
		wShadow, err := shadow.NewEvaluator(shadow.ShadowConfig{ActorRole: contract.RoleWorker})
		if err != nil {
			t.Fatalf("shadow.NewEvaluator(worker): %v", err)
		}
		wGot, err := wShadow.EvaluateShadow(ctrlSnap.Clone(), shadow.ShadowInputOptions{})
		if err != nil {
			t.Fatalf("worker shadow: %v", err)
		}
		if err := shadow.ComparePreFinalizationVerification(wRaw.Verification, wRaw.Actions, wGot); err != nil {
			t.Fatalf("expected worker shadow to match raw auto_apply: %v", err)
		}
		if wGot.Decision.AuthorityMode != contract.AuthorityProposalOnly {
			t.Fatalf("worker Decision.AuthorityMode = %s, want proposal_only", wGot.Decision.AuthorityMode)
		}
		if err := shadow.ComparePreFinalizationVerification(wRaw.Verification, wFinV, wGot); err == nil {
			t.Fatal("negative control: finalized worker proposal_only must fail against raw auto_apply")
		}

		// (c) Complete metadata negative controls on action and disposition.
		mutations := []struct {
			name string
			edit func(d *contract.DimensionDisposition, a *contract.Action)
		}{
			{"subject_group", func(_ *contract.DimensionDisposition, a *contract.Action) { a.Subject.GroupID = "other-group" }},
			{"precond_pool_rev", func(_ *contract.DimensionDisposition, a *contract.Action) { a.Preconditions.ExpectedPoolRev++ }},
			{"depends_on", func(_ *contract.DimensionDisposition, a *contract.Action) { a.DependsOnActions = []string{"extra-dep"} }},
			{"evidence_refs", func(_ *contract.DimensionDisposition, a *contract.Action) { a.EvidenceRefs[0].RefID = "tampered-ref" }},
			{"profile_id", func(_ *contract.DimensionDisposition, a *contract.Action) { a.Params.ProfileID = "other-prof" }},
			{"spawn_batch", func(_ *contract.DimensionDisposition, a *contract.Action) { a.Params.SpawnBatchCount = 9 }},
			{"review_tasks", func(_ *contract.DimensionDisposition, a *contract.Action) {
				a.Params.ReviewTaskNames = []string{"wrong"}
			}},
			{"target_model", func(_ *contract.DimensionDisposition, a *contract.Action) { a.Params.TargetModel = "wrong-model" }},
			{"helper_name", func(_ *contract.DimensionDisposition, a *contract.Action) { a.Params.HelperName = "h" }},
			{"proposal_gate", func(_ *contract.DimensionDisposition, a *contract.Action) { a.Params.ProposalGateID = "g" }},
			{"disp_reused", func(d *contract.DimensionDisposition, _ *contract.Action) { d.ReusedFromSnapshotID = "cached-snap" }},
			{"disp_limiting", func(d *contract.DimensionDisposition, _ *contract.Action) { d.LimitingDimension = "cpu" }},
			{"disp_overlay", func(d *contract.DimensionDisposition, _ *contract.Action) {
				d.BlockerOverlay = &contract.BlockerOverlay{Blocker: contract.BlockerCompute, Reason: contract.ReasonWaitingCapacity}
			}},
		}
		for _, m := range mutations {
			d := raw.Verification
			acts := cloneVerifyActions(rawV)
			m.edit(&d, &acts[0])
			if err := shadow.ComparePreFinalizationVerification(d, acts, got); err == nil {
				t.Errorf("negative control %s: expected ComparePreFinalizationVerification mismatch", m.name)
			}
		}

		// (d) Sanity: kernel.SourceMissing still yields abstain + 0 slots.
		absRes, err := shEval.EvaluateShadow(ctrlSnap.Clone(), shadow.ShadowInputOptions{
			ArbitratorOutcome: frozen,
			SourceOverrides:   map[string]shadow.SourceOverride{shadow.NodeQuota: {Status: kernel.SourceMissing}},
		})
		if err != nil || absRes.DecisionRecord.Outcome != kernel.OutcomeAbstain || len(absRes.Slots) != 0 {
			t.Fatalf("expected abstain + 0 slots on missing quota, got res=%+v err=%v", absRes.DecisionRecord, err)
		}
	})
}
