package replay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	goruntime "runtime"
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

func buildIndependentShadowIndex(t *testing.T, fc FrozenEvalContext) *collective.FrontierIndex {
	t.Helper()
	idx := collective.NewFrontierIndex()
	if err := idx.SeedFromSnapshot(fc.SeedSnapshot.Clone()); err != nil {
		t.Fatalf("%s shadow SeedFromSnapshot: %v", fc.Name, err)
	}
	for i, d := range fc.Deltas {
		if _, err := idx.ApplyDelta(fc.SeedSnapshot.SwarmID, d); err != nil {
			t.Fatalf("%s shadow ApplyDelta[%d]: %v", fc.Name, i, err)
		}
	}
	for i, ev := range fc.ObservedEvents {
		cp := ev
		if _, err := idx.ObserveTurn(cp); err != nil {
			t.Fatalf("%s shadow ObserveTurn[%d]: %v", fc.Name, i, err)
		}
	}
	for _, pd := range fc.PriorDirections {
		idx.RecordCommittedDirection(pd.SwarmID, pd.Direction, pd.Snapshot.Clone())
	}
	for i, wo := range fc.WakeOutcomes {
		if err := idx.RecordWakeOutcome(wo.SwarmID, wo.PlanHead, wo.TaskGens, wo.Result); err != nil {
			t.Fatalf("%s shadow RecordWakeOutcome[%d]: %v", fc.Name, i, err)
		}
	}
	return idx
}

func newWholeTurnForFrozen(t *testing.T, fc FrozenEvalContext) *shadow.WholeTurnEvaluator {
	t.Helper()
	polVer := fc.PolicyVersion
	if strings.TrimSpace(polVer) == "" {
		if fc.EvaluatorKind == "cogitamus" {
			polVer = collective.DefaultCogitamusPolicyVersion
		} else {
			polVer = collective.DefaultDeterministicPolicyVersion
		}
	}
	ev, err := shadow.NewWholeTurnEvaluator(shadow.WholeTurnConfig{
		ActorRole:               fc.ActorRole,
		PolicyVersion:           polVer,
		DisableCoalescing:       fc.DisableCoalescing,
		DisableDamping:          fc.DisableDamping,
		BudgetTightPct:          fc.BudgetTightPct,
		QuotaTightPct:           fc.QuotaTightPct,
		StarvationWaitThreshold: fc.StarvationWaitThreshold,
		StallTurnThreshold:      fc.StallTurnThreshold,
	})
	if err != nil {
		t.Fatalf("%s NewWholeTurnEvaluator: %v", fc.Name, err)
	}
	return ev
}

func freezeGraphCandidates(
	snap contract.DecisionSnapshot,
	val contract.GraphMutationValidator,
	splits []contract.SplitSpec,
	merges []contract.MergeSpec,
) (bool, bool, []shadow.FrozenSplitCandidate, []shadow.FrozenMergeCandidate) {
	hasS := splits != nil
	hasM := merges != nil
	var fs []shadow.FrozenSplitCandidate
	if len(splits) > 0 {
		fs = make([]shadow.FrozenSplitCandidate, len(splits))
		for i, sp := range splits {
			item := shadow.FrozenSplitCandidate{Spec: sp}
			if val != nil {
				if err := val.ValidateSplit(snap.Clone(), sp); err != nil {
					item.ValidatorRejected = true
					item.ValidatorRejectReason = shadow.MapGraphErrorToReason(err)
				}
			}
			fs[i] = item
		}
	}
	var fm []shadow.FrozenMergeCandidate
	if len(merges) > 0 {
		fm = make([]shadow.FrozenMergeCandidate, len(merges))
		for i, mg := range merges {
			item := shadow.FrozenMergeCandidate{Spec: mg}
			if val != nil {
				if err := val.ValidateMerge(snap.Clone(), mg); err != nil {
					item.ValidatorRejected = true
					item.ValidatorRejectReason = shadow.MapGraphErrorToReason(err)
				}
			}
			fm[i] = item
		}
	}
	return hasS, hasM, fs, fm
}

func optsFromOracleTrace(
	fc FrozenEvalContext,
	snap contract.DecisionSnapshot,
	idx *collective.FrontierIndex,
	arb contract.WorkforceArbitrator,
	evalAt time.Time,
	tr *collective.InferenceTrace,
	batchFallback bool,
	batchFallbackReason contract.ReasonCode,
) shadow.WholeTurnInputOptions {
	ec := idx.ReadEvalContext(snap.SwarmID)
	opts := shadow.WholeTurnInputOptions{
		IndexAttached:     true,
		EvalContext:       &ec,
		EvaluatedAt:       evalAt,
		ArbitratorOutcome: freezeArbitratorOutcome(arb, snap, fc.ContentionPolicy),
	}
	if fc.EvaluatorKind == "cogitamus" && tr != nil {
		if tr.Fallback {
			opts.Fallback = true
			opts.FallbackReason = contract.ReasonFallbackDeterministic
		} else if tr.HasAdvice {
			adv := tr.Advice
			opts.InferenceAdvice = &adv
		}
	} else if batchFallback {
		opts.Fallback = true
		opts.FallbackReason = batchFallbackReason
	}
	return opts
}

func assertZeroIndexCacheMutation(t *testing.T, label string, idx *collective.FrontierIndex, swarmID string) {
	t.Helper()
	sc := idx.SnapshotCache(swarmID)
	if len(sc.Batches) != 0 || len(sc.Dimensions) != 0 {
		t.Fatalf("%s: shadow FrontierIndex cache was unexpectedly populated: %+v", label, sc)
	}
}

func assertWholeTurnParity(t *testing.T, label string, want contract.DecisionBatch, got shadow.WholeTurnResult) {
	t.Helper()
	if len(got.Slots) != 0 {
		t.Fatalf("%s: expected 0 effect slots, got %d", label, len(got.Slots))
	}
	if diff, err := shadow.CompareWholeTurnResult(want, got); err != nil || diff != nil {
		t.Fatalf("%s: CompareWholeTurnResult mismatch: diff=%s err=%v", label, diff, err)
	}
	if diff, err := CompareDecisionBatches(want, got.Decision.Batch); err != nil || diff != nil {
		t.Fatalf("%s: N00 CompareDecisionBatches mismatch: diff=%s err=%v", label, diff, err)
	}
	dims := contract.AllDimensions()
	gotSlice := got.Decision.Batch.Dispositions.Slice()
	for i, d := range dims {
		if gotSlice[i].Dimension != d {
			t.Fatalf("%s: disposition[%d] dimension=%s want %s", label, i, gotSlice[i].Dimension, d)
		}
	}
}

func TestN02WholeTurnMatchesAllN00CorpusColdAndCached(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	corpus, _ := buildN00FrozenCorpus(t)
	if len(corpus) != 29 {
		t.Fatalf("expected 29 frozen N00 corpus cases, got %d", len(corpus))
	}

	var coldTargets, cachedTargets, rebaseTargets int
	var coldNodesTotal, cachedNodesTotal int64
	var coldSupportTotal, cachedSupportTotal int
	var coalescedHits, idleHits int
	familyCounts := make(map[string]int)

	for _, fc := range corpus {
		fc := fc
		familyCounts[fc.Family]++
		if fc.EvaluatorKind != "deterministic" && fc.EvaluatorKind != "cogitamus" {
			t.Fatalf("%s: unsupported EvaluatorKind %q in N00 corpus", fc.Name, fc.EvaluatorKind)
		}

		// --- 1. COLD: every target evaluated with zero prior cache and zero warmups ---
		t.Run("cold/"+fc.Name, func(t *testing.T) {
			for ti, tgt := range fc.Targets {
				coldFC := fc
				coldFC.PriorCacheWarmups = nil
				coldFC.Targets = []contract.DecisionSnapshot{tgt.Clone()}

				oracleBatches, oracleTraces, _, err := coldFC.ReplayCold(ctx)
				if err != nil {
					t.Fatalf("target[%d] oracle ReplayCold: %v", ti, err)
				}
				want := oracleBatches[0]
				var trPtr *collective.InferenceTrace
				if fc.EvaluatorKind == "cogitamus" {
					trPtr = &oracleTraces[0]
				}

				shadowIdx := buildIndependentShadowIndex(t, coldFC)
				wtEv := newWholeTurnForFrozen(t, coldFC)
				arb := elastic.NewArbitrator(elastic.Config{})
				opts := optsFromOracleTrace(coldFC, tgt, shadowIdx, arb, fc.RecordedTimeUTC.UTC(), trPtr, want.Fallback, want.FallbackReason)

				snapCopy := tgt.Clone()
				beforeJSON, _ := json.Marshal(snapCopy)
				got, err := wtEv.EvaluateWholeTurn(snapCopy, opts)
				if err != nil {
					t.Fatalf("target[%d] shadow cold: %v", ti, err)
				}
				afterJSON, _ := json.Marshal(snapCopy)
				if string(beforeJSON) != string(afterJSON) {
					t.Fatalf("target[%d] shadow mutated snapshot", ti)
				}
				assertZeroIndexCacheMutation(t, fc.Name+"/cold", shadowIdx, tgt.SwarmID)
				if got.Metrics.CacheMode != "cold" || got.Metrics.EvaluatedNodes != 12 || got.Metrics.SourceChangeCount != 10 {
					t.Fatalf("target[%d] unexpected cold metrics: %+v", ti, got.Metrics)
				}
				assertWholeTurnParity(t, fmt.Sprintf("cold/%s[%d]", fc.Name, ti), want, got)

				coldTargets++
				coldNodesTotal += got.Metrics.EvaluatedNodes
				coldSupportTotal += got.Metrics.SupportChangeCount
			}
		})

		// --- 2. CACHED: full warmups + sequential targets on completely independent caches ---
		t.Run("cached/"+fc.Name, func(t *testing.T) {
			oracleBatches, oracleTraces, _, err := fc.ReplayCold(ctx)
			if err != nil {
				t.Fatalf("oracle ReplayCold: %v", err)
			}

			shadowIdx := buildIndependentShadowIndex(t, fc)
			wtEv := newWholeTurnForFrozen(t, fc)
			wtCache := shadow.NewWholeTurnCache()
			arb := elastic.NewArbitrator(elastic.Config{})
			evalAt := fc.RecordedTimeUTC.UTC()

			// Run shadow's own independent warmups (never reading oracle's FrontierIndex cache).
			for wi, warm := range fc.PriorCacheWarmups {
				if fc.EvaluatorKind != "deterministic" {
					t.Fatalf("%s warmup[%d]: unexpected cogitamus warmup in corpus", fc.Name, wi)
				}
				wOpts := optsFromOracleTrace(fc, warm, shadowIdx, arb, evalAt, nil, false, "")
				if _, err := wtEv.EvaluateWholeTurnWithCache(wtCache, warm.Clone(), wOpts); err != nil {
					t.Fatalf("warmup[%d] shadow: %v", wi, err)
				}
			}

			for ti, tgt := range fc.Targets {
				want := oracleBatches[ti]
				var trPtr *collective.InferenceTrace
				if fc.EvaluatorKind == "cogitamus" {
					trPtr = &oracleTraces[ti]
				}
				opts := optsFromOracleTrace(fc, tgt, shadowIdx, arb, evalAt, trPtr, want.Fallback, want.FallbackReason)
				got, err := wtEv.EvaluateWholeTurnWithCache(wtCache, tgt.Clone(), opts)
				if err != nil {
					t.Fatalf("target[%d] shadow cached: %v", ti, err)
				}
				assertZeroIndexCacheMutation(t, fc.Name+"/cached", shadowIdx, tgt.SwarmID)
				assertWholeTurnParity(t, fmt.Sprintf("cached/%s[%d]", fc.Name, ti), want, got)

				if got.Decision.Coalesced {
					coalescedHits++
				}
				if got.IdleReconcile {
					idleHits++
				}
				if fc.Name == "n00_prior_direction_damping" {
					if ti == 0 && !got.Decision.Dampened {
						t.Fatalf("expected n00_prior_direction_damping[0] Dampened=true")
					}
					if ti == 1 && got.Decision.Dampened {
						t.Fatalf("expected n00_prior_direction_damping[1] Dampened=false after PoolRev bump")
					}
				}
				if fc.Name == "n00_coalesced_inputs_and_cache" && ti == 1 {
					if !got.Decision.Coalesced || got.Metrics.EvaluatedNodes > 2 || got.Metrics.CachedViewHits < 10 {
						t.Fatalf("expected coalesced hit with <=2 evaluated nodes on target[1], got coalesced=%v metrics=%+v", got.Decision.Coalesced, got.Metrics)
					}
					// Third pass identical clock -> idle reconciliation (0 evaluated nodes).
					gotIdle, err := wtEv.EvaluateWholeTurnWithCache(wtCache, tgt.Clone(), opts)
					if err != nil {
						t.Fatalf("target[1] idle repeat: %v", err)
					}
					if !gotIdle.IdleReconcile || gotIdle.Metrics.EvaluatedNodes != 0 || gotIdle.Metrics.SourceChangeCount != 0 {
						t.Fatalf("expected idle reconciliation on 3rd pass, got %+v", gotIdle.Metrics)
					}
					assertWholeTurnParity(t, "cached/n00_coalesced_idle_3rd", want, gotIdle)
					idleHits++

					// Fourth pass with clock advanced +5s -> only wt_clock changed, 2 nodes evaluated, EvaluatedAt updated.
					tPlus := evalAt.Add(5 * time.Second)
					optsPlus := opts
					optsPlus.EvaluatedAt = tPlus
					gotPlus, err := wtEv.EvaluateWholeTurnWithCache(wtCache, tgt.Clone(), optsPlus)
					if err != nil {
						t.Fatalf("target[1] clock+5s repeat: %v", err)
					}
					wantPlus := cloneBatch(want)
					wantPlus.EvaluatedAt = tPlus
					if !gotPlus.Decision.Coalesced || gotPlus.Metrics.EvaluatedNodes != 2 || gotPlus.Metrics.SourceChangeCount != 1 {
						t.Fatalf("expected 2-node coalesced hit on clock+5s, got %+v", gotPlus.Metrics)
					}
					assertWholeTurnParity(t, "cached/n00_coalesced_clock_plus5s", wantPlus, gotPlus)
				}

				cachedTargets++
				cachedNodesTotal += got.Metrics.EvaluatedNodes
				cachedSupportTotal += got.Metrics.SupportChangeCount
			}

			// For every deterministic case with coalescing enabled, verify a repeated final target matches with <=2 evaluated nodes.
			if fc.EvaluatorKind == "deterministic" && !fc.DisableCoalescing {
				last := fc.Targets[len(fc.Targets)-1]
				wantLast := oracleBatches[len(oracleBatches)-1]
				opts := optsFromOracleTrace(fc, last, shadowIdx, arb, evalAt, nil, wantLast.Fallback, wantLast.FallbackReason)
				rep, err := wtEv.EvaluateWholeTurnWithCache(wtCache, last.Clone(), opts)
				if err != nil {
					t.Fatalf("repeat last deterministic target: %v", err)
				}
				if rep.Metrics.EvaluatedNodes > 2 || rep.Metrics.CachedViewHits < 10 {
					t.Fatalf("expected cached/idle repeat on %s (<=2 nodes), got %+v", fc.Name, rep.Metrics)
				}
				assertWholeTurnParity(t, "cached_repeat/"+fc.Name, wantLast, rep)
			}
		})

		// --- 3. STALE REBASE refreshed snapshot ---
		if fc.RebaseSpec != nil {
			t.Run("rebase/"+fc.Name, func(t *testing.T) {
				oracleIdx := buildIndependentShadowIndex(t, fc)
				stats, _ := oracleIdx.Summary(fc.SeedSnapshot.SwarmID)
				live := stats.LiveRevisions
				live.DemandRev++
				live.WorkforceRev++
				refreshed, err := fc.RebaseSpec.RefreshSnap(live, stats)
				if err != nil {
					t.Fatalf("RefreshSnap: %v", err)
				}
				arb := elastic.NewArbitrator(elastic.Config{})
				val := revision.NewValidator(revision.ValidatorConfig{})
				evalAt := fc.RecordedTimeUTC.UTC()
				det := collective.NewDeterministicEvaluator(collective.Config{
					ActorRole: fc.ActorRole, Clock: contract.NewFakeClock(evalAt, fc.BootID),
					PolicyVersion: fc.PolicyVersion, Index: oracleIdx,
					WorkforceArbitrator: arb, GraphValidator: val,
				})
				want, err := det.Evaluate(ctx, refreshed.Clone())
				if err != nil {
					t.Fatalf("oracle rebase eval: %v", err)
				}
				shadowIdx := buildIndependentShadowIndex(t, fc)
				wtEv := newWholeTurnForFrozen(t, fc)
				ec := shadowIdx.ReadEvalContext(refreshed.SwarmID)
				got, err := wtEv.EvaluateWholeTurn(refreshed.Clone(), shadow.WholeTurnInputOptions{
					IndexAttached:     true,
					EvalContext:       &ec,
					EvaluatedAt:       evalAt,
					ArbitratorOutcome: freezeArbitratorOutcome(arb, refreshed, fc.ContentionPolicy),
				})
				if err != nil {
					t.Fatalf("shadow rebase eval: %v", err)
				}
				assertWholeTurnParity(t, "rebase/"+fc.Name, want, got)
				rebaseTargets++
			})
		}
	}

	if coldTargets != 31 || cachedTargets != 31 || rebaseTargets != 1 {
		t.Fatalf("unexpected target counts: cold=%d cached=%d rebase=%d", coldTargets, cachedTargets, rebaseTargets)
	}
	t.Logf("[N02 CORPUS] cases=%d families=%v coldTargets=%d coldNodes=%d coldSupport=%d cachedTargets=%d cachedNodes=%d cachedSupport=%d coalescedHits=%d idleHits=%d rebaseTargets=%d",
		len(corpus), familyCounts, coldTargets, coldNodesTotal, coldSupportTotal, cachedTargets, cachedNodesTotal, cachedSupportTotal, coalescedHits, idleHits, rebaseTargets)
}

type n02MatrixCase struct {
	name              string
	role              contract.MemberRole
	snap              func(base contract.DecisionSnapshot) contract.DecisionSnapshot
	events            []contract.TurnEvent
	arbMode           string // "elastic" | "error" | "nil" | "custom_spec_conflict"
	splits            []contract.SplitSpec
	merges            []contract.MergeSpec
	graphState        *revision.GraphState
	advice            *collective.InferenceAdvice
	disableCoalescing bool
	disableDamping    bool
	priorDir          string
	noIndex           bool
	valMode           string // "" | "permissive" | "reject_conflict"
	expectGraphStatus contract.DispositionStatus
	repeatSecondSnap  func(first contract.DecisionSnapshot) contract.DecisionSnapshot
}

type stubGraphValidator struct{ err error }

func (s stubGraphValidator) ValidateSplit(contract.DecisionSnapshot, contract.SplitSpec) error {
	return s.err
}
func (s stubGraphValidator) ValidateMerge(contract.DecisionSnapshot, contract.MergeSpec) error {
	return s.err
}

type errArbitrator struct{}

func (errArbitrator) PlanWorkforce(contract.DecisionSnapshot, contract.ContentionPolicy) (contract.WorkforcePlan, error) {
	return contract.WorkforcePlan{}, errors.New("injected arbitrator failure")
}
func (errArbitrator) RankEligibleRequests(contract.PoolCapacitySnapshot, []contract.AdmissionCandidate, contract.ContentionPolicy, time.Duration) []contract.AdmissionCandidate {
	return nil
}

type fixedPlanArbitrator struct{ plan contract.WorkforcePlan }

func (f fixedPlanArbitrator) PlanWorkforce(contract.DecisionSnapshot, contract.ContentionPolicy) (contract.WorkforcePlan, error) {
	return f.plan, nil
}
func (f fixedPlanArbitrator) RankEligibleRequests(contract.PoolCapacitySnapshot, []contract.AdmissionCandidate, contract.ContentionPolicy, time.Duration) []contract.AdmissionCandidate {
	return nil
}

func TestN02WholeTurnExtendedDimensionMatrixAndNegativeControls(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	base := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	prof := MakeStdProfile("profile-std-1c2g", 1000, 2048)

	validSplit := contract.SplitSpec{
		ParentTaskName: "ready_01",
		ParentPlanHead: base.PlanHead,
		Children: []contract.SplitChildSpec{
			{ChildTaskName: "ready_01_a", InputPinDigest: strings.Repeat("1", 64), WritePaths: []string{"pkg/a.go"}, IsolatedOutputSlot: "slot_a", AcceptanceCriteria: "pass a"},
			{ChildTaskName: "ready_01_b", InputPinDigest: strings.Repeat("2", 64), WritePaths: []string{"pkg/b.go"}, IsolatedOutputSlot: "slot_b", AcceptanceCriteria: "pass b"},
		},
		JoinTaskName:          "ready_01_join",
		JoinOwner:             "coordinator",
		ReviewPolicyPreserved: true,
	}
	staleSplit := validSplit
	staleSplit.ParentPlanHead = "wrong-plan-head"
	activeSplit := validSplit
	activeSplit.ParentTaskName = "active_01"

	validMerge := contract.MergeSpec{
		MergedTaskName:           "merged_01",
		SourceTaskNames:          []string{"ready_01", "ready_02"},
		PreservesAllChecks:       true,
		PreservesProvenanceLinks: true,
	}

	graphState := &revision.GraphState{
		PlanHead: base.PlanHead,
		Tasks: map[string]*revision.TaskNode{
			"ready_01": {Name: "ready_01", OwnedPaths: []string{"pkg/a.go", "pkg/b.go"}},
			"ready_02": {Name: "ready_02", OwnedPaths: []string{"pkg/c.go"}},
		},
	}

	cases := []n02MatrixCase{
		{
			name:    "builtin_no_arbitrator",
			arbMode: "nil",
			snap:    func(b contract.DecisionSnapshot) contract.DecisionSnapshot { return b },
		},
		{
			name:    "arbitrator_error_fallback_to_builtin",
			arbMode: "error",
			snap:    func(b contract.DecisionSnapshot) contract.DecisionSnapshot { return b },
		},
		{
			name:    "models_invoke_helper_on_budget_exhausted",
			arbMode: "nil",
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.QuotaRev = 2
				b.Quota = contract.QuotaSnapshot{QuotaRev: 2, BudgetRemainingPct: 0, QuotaRemainingPct: 100, AvailableHelpers: []string{"lint-helper"}}
				return b
			},
		},
		{
			name:    "models_blocked_budget_no_helper",
			arbMode: "nil",
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.QuotaRev = 2
				b.Quota = contract.QuotaSnapshot{QuotaRev: 2, BudgetRemainingPct: 0, QuotaRemainingPct: 100}
				return b
			},
		},
		{
			name:    "models_blocked_quota_no_helper",
			arbMode: "nil",
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.QuotaRev = 2
				b.Quota = contract.QuotaSnapshot{QuotaRev: 2, BudgetRemainingPct: 100, QuotaRemainingPct: 0}
				return b
			},
		},
		{
			name:    "models_taper_unpinned_from_event_cogito",
			arbMode: "nil",
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.Frontier.ActiveLeases = []contract.ActiveLeaseView{{TaskName: "t1", Generation: 1, MemberName: "w1", MemberRole: contract.RoleWorker}}
				return b
			},
			events: []contract.TurnEvent{{
				SchemaVersion: contract.SchemaVersion,
				EventID:       "ev-cog-taper", SwarmID: base.SwarmID, RootSwarmID: base.RootSwarmID,
				Source: contract.SourceHook, Phase: contract.PhasePostTurn, Runtime: contract.RuntimeCodex,
				SessionIncarnation: "inc-taper", LogicalTurnID: "lt-taper", MonotonicSeq: 1,
				MemberName: "w1", MemberRole: contract.RoleWorker,
				ObservedAt: base.ObservedAt, BootElapsed: time.Second,
				Progress: contract.ProgressDelta{VerifiedCheckpoints: 1},
				Cogito:   &contract.CogitoObservation{SmallerProfileFeasible: true, SuggestedProfileID: "small-1c1g"},
			}},
		},
		{
			name:    "models_pin_protected_event_cogito",
			arbMode: "nil",
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.Quota.PinnedMembers = []string{"w1"}
				b.Frontier.ActiveLeases = []contract.ActiveLeaseView{{TaskName: "t1", Generation: 1, MemberName: "w1", MemberRole: contract.RoleWorker, ModelPinned: true}}
				return b
			},
			events: []contract.TurnEvent{{
				SchemaVersion: contract.SchemaVersion,
				EventID:       "ev-cog-pin", SwarmID: base.SwarmID, RootSwarmID: base.RootSwarmID,
				Source: contract.SourceHook, Phase: contract.PhasePostTurn, Runtime: contract.RuntimeCodex,
				SessionIncarnation: "inc-pin", LogicalTurnID: "lt-pin", MonotonicSeq: 1,
				MemberName: "w1", MemberRole: contract.RoleWorker,
				ObservedAt: base.ObservedAt, BootElapsed: time.Second,
				Progress: contract.ProgressDelta{VerifiedCheckpoints: 1},
				Cogito:   &contract.CogitoObservation{SmallerProfileFeasible: true, SuggestedProfileID: "small-1c1g"},
			}},
		},
		{
			name:    "cooperation_yield_safe_boundary",
			arbMode: "nil",
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.Frontier.ReadyTasks = nil
				b.Frontier.EligibleReviews = nil
				b.Frontier.ActiveLeases = []contract.ActiveLeaseView{{TaskName: "t1", Generation: 1, MemberName: "w-yield", SafeYieldPoint: true}}
				b.Workforce.Desired = 1
				b.Workforce.Active = 1
				b.Workforce.AdditionalOpenings = 0
				b.Pool.Contention = contract.DemandPressureSummary{WaitingSwarmCount: 2, BlockedSwarmCount: 1, HighestWaitingBand: contract.PriorityHigh}
				return b
			},
		},
		{
			name:    "cooperation_starvation_warn",
			arbMode: "nil",
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.Frontier.ReadyTasks = nil
				b.Frontier.EligibleReviews = nil
				b.Workforce.Desired = 1
				b.Workforce.Active = 1
				b.Workforce.AdditionalOpenings = 0
				b.Pool.Contention = contract.DemandPressureSummary{BlockedSwarmCount: 3, OldestEligibleWait: 2 * time.Minute}
				return b
			},
		},
		{
			name:    "cooperation_coalesce_proposal",
			arbMode: "nil",
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.Frontier.ReadyTasks = nil
				b.Frontier.EligibleReviews = nil
				b.Workforce.Desired = 1
				b.Workforce.Active = 1
				b.Workforce.AdditionalOpenings = 0
				b.Pool.Contention = contract.DemandPressureSummary{CoalescableWorkHint: true}
				return b
			},
		},
		{
			name:    "completion_coordinator_propose_settlement",
			role:    contract.RoleCoordinator,
			arbMode: "nil",
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.Frontier = contract.FrontierSummary{}
				b.Workforce = contract.WorkforceCounts{}
				return b
			},
		},
		{
			name:    "completion_worker_authority_exceeded",
			role:    contract.RoleWorker,
			arbMode: "nil",
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.Frontier = contract.FrontierSummary{}
				b.Workforce = contract.WorkforceCounts{}
				return b
			},
		},
		{
			name:    "completion_blocked_only",
			arbMode: "nil",
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.Frontier = contract.FrontierSummary{
					BlockedTasks: []contract.BlockedTaskView{{TaskName: "b1", Blocker: contract.BlockerDependency, Reason: contract.ReasonWaitingDependency}},
				}
				b.Workforce = contract.WorkforceCounts{}
				return b
			},
		},
		{
			name:    "completion_deferred_under_coverage_gap",
			role:    contract.RoleCoordinator,
			arbMode: "nil",
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.TriggerPhase = contract.PhasePostTurn
				b.Frontier = contract.FrontierSummary{}
				b.Workforce = contract.WorkforceCounts{}
				b.DriverCoverage = []contract.DriverCoverageStatus{{Runtime: contract.RuntimeCodex, MemberRole: contract.RoleWorker, CoverageGap: true, GapReason: contract.ReasonCoverageGap}}
				return b
			},
		},
		{
			name:              "graph_accepted_split_and_merge",
			arbMode:           "nil",
			valMode:           "permissive",
			expectGraphStatus: contract.DispositionAct,
			splits:            []contract.SplitSpec{validSplit},
			merges:            []contract.MergeSpec{validMerge},
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.TaskGenerations = map[string]uint64{"ready_01": 1, "ready_02": 1}
				return b
			},
		},
		{
			name:              "graph_validator_rejected_conflict",
			arbMode:           "nil",
			valMode:           "reject_conflict",
			expectGraphStatus: contract.DispositionBlocked,
			splits:            []contract.SplitSpec{validSplit},
			snap:              func(b contract.DecisionSnapshot) contract.DecisionSnapshot { return b },
		},
		{
			name:    "dependency_order_differs_from_display_order",
			arbMode: "dep_reversed",
			snap:    func(b contract.DecisionSnapshot) contract.DecisionSnapshot { return b },
		},
		{
			name:       "graph_valid_split_and_merge",
			arbMode:    "nil",
			splits:     []contract.SplitSpec{validSplit},
			merges:     []contract.MergeSpec{validMerge},
			graphState: graphState,
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.TaskGenerations = map[string]uint64{"ready_01": 1, "ready_02": 1}
				return b
			},
		},
		{
			name:       "graph_rejected_stale_and_active_splits",
			arbMode:    "nil",
			splits:     []contract.SplitSpec{staleSplit, activeSplit},
			graphState: graphState,
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.Frontier.ActiveLeases = []contract.ActiveLeaseView{{TaskName: "active_01", Generation: 1, MemberName: "w1"}}
				return b
			},
		},
		{
			name:       "graph_suppressed_by_advice",
			arbMode:    "nil",
			splits:     []contract.SplitSpec{validSplit},
			graphState: graphState,
			advice:     &collective.InferenceAdvice{Confidence: 0.9, SuppressGraphSplits: true},
			snap:       func(b contract.DecisionSnapshot) contract.DecisionSnapshot { return b },
		},
		{
			name:    "custom_arbitrator_dup_dep_conflict_and_coverage_recheck",
			arbMode: "custom_spec_conflict",
			snap: func(b contract.DecisionSnapshot) contract.DecisionSnapshot {
				b.TriggerPhase = contract.PhasePostTurn
				b.DriverCoverage = []contract.DriverCoverageStatus{{Runtime: contract.RuntimeCodex, MemberRole: contract.RoleWorker, CoverageGap: true, GapReason: contract.ReasonCoverageGap}}
				return b
			},
		},
		{
			name:    "no_index_attached_no_cache_or_damping",
			arbMode: "elastic",
			noIndex: true,
			snap:    func(b contract.DecisionSnapshot) contract.DecisionSnapshot { return b },
		},
		{
			name:              "dimension_reuse_with_coalescing_disabled",
			arbMode:           "elastic",
			disableCoalescing: true,
			snap:              func(b contract.DecisionSnapshot) contract.DecisionSnapshot { return b },
			repeatSecondSnap: func(first contract.DecisionSnapshot) contract.DecisionSnapshot {
				second := first.Clone()
				second.SnapshotID = first.SnapshotID + "-second"
				second.TriggerEventID = first.TriggerEventID + "-second"
				// Change quota so Models/Resources/Workforce change while Graph/Completion/Cooperation reuse!
				second.QuotaRev = 9
				second.Quota.QuotaRev = 9
				second.Quota.BudgetRemainingPct = 15
				return second
			},
		},
		{
			name:    "peak_bounded_256_members",
			arbMode: "elastic",
			snap:    func(b contract.DecisionSnapshot) contract.DecisionSnapshot { return buildScaledSnapshot(b, 256, prof) },
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			snap := tc.snap(base.Clone())
			var oracleIdx, shadowIdx *collective.FrontierIndex
			if !tc.noIndex {
				oracleIdx = collective.NewFrontierIndex()
				shadowIdx = collective.NewFrontierIndex()
				_ = oracleIdx.SeedFromSnapshot(snap.Clone())
				_ = shadowIdx.SeedFromSnapshot(snap.Clone())
				for _, ev := range tc.events {
					_, _ = oracleIdx.ObserveTurn(ev)
					_, _ = shadowIdx.ObserveTurn(ev)
				}
				if tc.priorDir != "" {
					oracleIdx.RecordCommittedDirection(snap.SwarmID, tc.priorDir, snap.Clone())
					shadowIdx.RecordCommittedDirection(snap.SwarmID, tc.priorDir, snap.Clone())
				}
			}

			var arb contract.WorkforceArbitrator
			switch tc.arbMode {
			case "elastic":
				arb = elastic.NewArbitrator(elastic.Config{})
			case "error":
				arb = errArbitrator{}
			case "nil":
				arb = nil
			case "dep_reversed":
				// Action "a-first-alpha" appears first alphabetically and in input order
				// but depends on "z-must-run-first"; SortActionsForExecution must place
				// z-must-run-first ahead of a-first-alpha.
				arb = fixedPlanArbitrator{plan: contract.WorkforcePlan{
					TargetActive: snap.Workforce.Active + 2,
					Actions: []contract.Action{
						{
							ActionID: "a-first-alpha", Kind: contract.ActionExpand, Dimension: contract.DimWorkforce,
							Subject: contract.ActionSubject{GroupID: "workers-main"}, AuthorityMode: contract.AuthorityAutoApply,
							DependsOnActions: []string{"z-must-run-first"}, Reason: contract.ReasonOK,
							Params: contract.ActionParams{TargetSlots: snap.Workforce.Active + 2, DeltaSlots: 1, SpawnBatchCount: 1},
						},
						{
							ActionID: "z-must-run-first", Kind: contract.ActionWakeMember, Dimension: contract.DimWorkforce,
							Subject: contract.ActionSubject{GroupID: "workers-main"}, AuthorityMode: contract.AuthorityAutoApply,
							Reason: contract.ReasonOK, Params: contract.ActionParams{ReuseIdleCount: 1},
						},
					},
				}}
			case "custom_spec_conflict":
				arb = fixedPlanArbitrator{plan: contract.WorkforcePlan{
					TargetActive: snap.Workforce.Active + 2,
					Actions: []contract.Action{
						{
							ActionID: "a-dup", Kind: contract.ActionWakeMember, Dimension: contract.DimWorkforce,
							Subject: contract.ActionSubject{GroupID: "workers-main"}, AuthorityMode: contract.AuthorityAutoApply,
							Reason: contract.ReasonOK, Params: contract.ActionParams{ReuseIdleCount: 1},
						},
						{
							ActionID: "a-dup", Kind: contract.ActionWakeMember, Dimension: contract.DimWorkforce,
							Subject: contract.ActionSubject{GroupID: "workers-main"}, AuthorityMode: contract.AuthorityAutoApply,
							Reason: contract.ReasonOK, Params: contract.ActionParams{ReuseIdleCount: 1},
						},
						{
							ActionID: "a-missing-dep", Kind: contract.ActionExpand, Dimension: contract.DimWorkforce,
							Subject: contract.ActionSubject{GroupID: "workers-main"}, AuthorityMode: contract.AuthorityAutoApply,
							DependsOnActions: []string{"does-not-exist"}, Reason: contract.ReasonOK,
							Params: contract.ActionParams{TargetSlots: 4, DeltaSlots: 1, SpawnBatchCount: 1},
						},
						{
							ActionID: "a-spec", Kind: contract.ActionEmitProposal, Dimension: contract.DimCooperation,
							Subject: contract.ActionSubject{GroupID: "coop-spec"}, AuthorityMode: contract.AuthorityProposalOnly,
							Reason: contract.ReasonOK, Params: contract.ActionParams{Speculation: &contract.SpeculationSpec{
								GroupID: "h1", BudgetLimitUnits: 10, Hypothesis: "test", EvidenceTarget: "ev", StopRule: "first", SafeCancellation: true,
							}},
						},
					},
				}}
			}

			var val contract.GraphMutationValidator
			switch tc.valMode {
			case "permissive":
				val = stubGraphValidator{}
			case "reject_conflict":
				val = stubGraphValidator{err: contract.ErrIncompatibleActions}
			default:
				if tc.graphState != nil {
					gs := tc.graphState
					val = revision.NewValidator(revision.ValidatorConfig{
						GraphProvider: func(string) (*revision.GraphState, bool) { return gs, true },
					})
				} else {
					val = revision.NewValidator(revision.ValidatorConfig{})
				}
			}

			role := tc.role
			if role == "" {
				role = contract.RoleCoordinator
			}
			evalAt := snap.ObservedAt.UTC()
			detCfg := collective.Config{
				ActorRole:           role,
				Clock:               contract.NewFakeClock(evalAt, snap.BootID),
				Index:               oracleIdx,
				WorkforceArbitrator: arb,
				GraphValidator:      val,
				DisableCoalescing:   tc.disableCoalescing,
				DisableDamping:      tc.disableDamping,
			}
			if tc.splits != nil {
				sp := tc.splits
				detCfg.CandidateSplits = func(contract.DecisionSnapshot) []contract.SplitSpec { return sp }
			}
			if tc.merges != nil {
				mg := tc.merges
				detCfg.CandidateMerges = func(contract.DecisionSnapshot) []contract.MergeSpec { return mg }
			}

			wtEv, err := shadow.NewWholeTurnEvaluator(shadow.WholeTurnConfig{
				ActorRole:         role,
				DisableCoalescing: tc.disableCoalescing,
				DisableDamping:    tc.disableDamping,
			})
			if err != nil {
				t.Fatalf("NewWholeTurnEvaluator: %v", err)
			}
			wtCache := shadow.NewWholeTurnCache()

			var want contract.DecisionBatch
			var tr *collective.InferenceTrace
			if tc.advice != nil {
				adv := *tc.advice
				ce := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
					Config: detCfg,
					Model: frozenFixedModel{
						version: "matrix-fixed/v1",
						fn: func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
							return adv, nil
						},
					},
					MinConfidence:    0.5,
					InferenceTimeout: learnedPathTestTimeout,
				})
				var trace collective.InferenceTrace
				want, trace, err = ce.EvaluateWithInferenceTrace(ctx, snap.Clone())
				if err != nil {
					t.Fatalf("oracle cogitamus eval: %v", err)
				}
				tr = &trace
			} else {
				det := collective.NewDeterministicEvaluator(detCfg)
				want, err = det.Evaluate(ctx, snap.Clone())
				if err != nil {
					t.Fatalf("oracle det eval: %v", err)
				}
			}

			hasS, hasM, fs, fm := freezeGraphCandidates(snap, val, tc.splits, tc.merges)
			opts := shadow.WholeTurnInputOptions{
				IndexAttached:      !tc.noIndex,
				EvaluatedAt:        evalAt,
				ArbitratorOutcome:  freezeArbitratorOutcome(arb, snap, contract.DefaultContentionPolicy()),
				HasCandidateSplits: hasS,
				HasCandidateMerges: hasM,
				Splits:             fs,
				Merges:             fm,
			}
			if shadowIdx != nil {
				ec := shadowIdx.ReadEvalContext(snap.SwarmID)
				opts.EvalContext = &ec
			}
			if tr != nil && tr.HasAdvice {
				a := tr.Advice
				opts.InferenceAdvice = &a
			}

			// Cold pass.
			gotCold, err := wtEv.EvaluateWholeTurn(snap.Clone(), opts)
			if err != nil {
				t.Fatalf("shadow cold: %v", err)
			}
			assertWholeTurnParity(t, "matrix_cold/"+tc.name, want, gotCold)
			if tc.expectGraphStatus != "" && gotCold.Decision.Batch.Dispositions.Graph.Status != tc.expectGraphStatus {
				t.Fatalf("%s: expected graph status %s, got %s", tc.name, tc.expectGraphStatus, gotCold.Decision.Batch.Dispositions.Graph.Status)
			}

			// Cached pass (and optional second distinct snapshot testing dimension reuse).
			gotCached, err := wtEv.EvaluateWholeTurnWithCache(wtCache, snap.Clone(), opts)
			if err != nil {
				t.Fatalf("shadow cached: %v", err)
			}
			assertWholeTurnParity(t, "matrix_cached/"+tc.name, want, gotCached)

			if tc.repeatSecondSnap != nil {
				snap2 := tc.repeatSecondSnap(snap)
				det := collective.NewDeterministicEvaluator(detCfg)
				want2, err := det.Evaluate(ctx, snap2.Clone())
				if err != nil {
					t.Fatalf("oracle second eval: %v", err)
				}
				opts2 := opts
				opts2.ArbitratorOutcome = freezeArbitratorOutcome(arb, snap2, contract.DefaultContentionPolicy())
				got2, err := wtEv.EvaluateWholeTurnWithCache(wtCache, snap2.Clone(), opts2)
				if err != nil {
					t.Fatalf("shadow second eval: %v", err)
				}
				assertWholeTurnParity(t, "matrix_cached_2nd/"+tc.name, want2, got2)
				if len(got2.Decision.ReusedDimensions) == 0 {
					t.Fatalf("expected non-empty ReusedDimensions on second snapshot, got %+v", got2.Decision)
				}
			}
		})
	}

	// Broken shadow test double & comparator negative controls + zero external callback during shadow execution.
	t.Run("negative_control_broken_double_and_zero_callback", func(t *testing.T) {
		spy := &spyWorkforceArbitrator{inner: elastic.NewArbitrator(elastic.Config{})}
		var validatorCalls atomic.Int64
		frozenArb := freezeArbitratorOutcome(spy, base, contract.DefaultContentionPolicy())
		callsAfterFreeze := spy.calls.Load()

		det := collective.NewDeterministicEvaluator(collective.Config{
			Clock:               contract.NewFakeClock(base.ObservedAt.UTC(), base.BootID),
			Index:               collective.NewFrontierIndex(),
			WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{}),
		})
		want, err := det.Evaluate(ctx, base.Clone())
		if err != nil {
			t.Fatalf("oracle: %v", err)
		}
		wtEv, err := shadow.NewWholeTurnEvaluator(shadow.WholeTurnConfig{})
		if err != nil {
			t.Fatalf("wtEv: %v", err)
		}
		got, err := wtEv.EvaluateWholeTurn(base.Clone(), shadow.WholeTurnInputOptions{
			IndexAttached:     true,
			EvaluatedAt:       base.ObservedAt.UTC(),
			ArbitratorOutcome: frozenArb,
		})
		if err != nil {
			t.Fatalf("shadow: %v", err)
		}
		if spy.calls.Load() != callsAfterFreeze || validatorCalls.Load() != 0 {
			t.Fatalf("shadow invoked external callback: arb %d->%d val=%d", callsAfterFreeze, spy.calls.Load(), validatorCalls.Load())
		}

		// Broken double 1: tampered witness / verification reason.
		broken := got
		brokenDec := *got.Decision
		brokenDec.Batch = cloneBatch(got.Decision.Batch)
		brokenDec.Batch.Dispositions.Verification.Reason = contract.ReasonAuthorityExceeded
		broken.Decision = &brokenDec
		if diff, err := shadow.CompareWholeTurnResult(want, broken); err != nil || diff == nil || diff.Category != "reason" {
			t.Fatalf("broken double verification reason must fail comparator, got diff=%+v err=%v", diff, err)
		}

		// Broken double 2: swapped action order if >= 2 actions.
		if len(got.Decision.Batch.Actions) >= 2 {
			swapped := cloneBatch(got.Decision.Batch)
			swapped.Actions[0], swapped.Actions[1] = swapped.Actions[1], swapped.Actions[0]
			if diff, err := shadow.CompareWholeTurnBatches(want, swapped); err != nil || diff == nil {
				t.Fatalf("swapped action order must fail comparator, got diff=%+v err=%v", diff, err)
			}
		}

		// Broken double 3: OutcomeAbstain from missing required source.
		abstainRes, err := wtEv.EvaluateWholeTurn(base.Clone(), shadow.WholeTurnInputOptions{
			SourceOverrides: map[string]shadow.SourceOverride{shadow.WTNodeDemand: {Status: kernel.SourceMissing}},
		})
		if err != nil || abstainRes.DecisionRecord == nil || abstainRes.DecisionRecord.Outcome != kernel.OutcomeAbstain {
			t.Fatalf("expected OutcomeAbstain on missing demand, got %+v err=%v", abstainRes.DecisionRecord, err)
		}
	})
}

type n02PairedMetric struct {
	Workload          string         `json:"workload"`
	Mode              string         `json:"mode"` // cold | cached_coalesced | cached_idle | cached_dim_reuse
	Passes            int            `json:"passes"`
	OracleLatency     LatencySummary `json:"oracle_latency"`
	OracleMemory      MemorySummary  `json:"oracle_memory"`
	ShadowLatency     LatencySummary `json:"shadow_latency"`
	ShadowMemory      MemorySummary  `json:"shadow_memory"`
	OracleCPUUsPerOp  float64        `json:"oracle_cpu_us_per_op"`
	ShadowCPUUsPerOp  float64        `json:"shadow_cpu_us_per_op"`
	NodesEvaluatedAvg float64        `json:"nodes_evaluated_avg"`
	CachedViewsAvg    float64        `json:"cached_views_avg"`
	SourceChangesAvg  float64        `json:"source_changes_avg"`
	SupportChangesAvg float64        `json:"support_changes_avg"`
}

func runPairedMetric(
	t *testing.T,
	workload, mode string,
	passes int,
	oracleFn func(i int) error,
	shadowFn func(i int) (shadow.WholeTurnPassMetrics, error),
) n02PairedMetric {
	t.Helper()
	// Warmup outside timing.
	if err := oracleFn(-1); err != nil {
		t.Fatalf("%s/%s oracle warmup: %v", workload, mode, err)
	}
	if _, err := shadowFn(-1); err != nil {
		t.Fatalf("%s/%s shadow warmup: %v", workload, mode, err)
	}

	oLat := make([]time.Duration, passes)
	ou0, os0, _ := captureRusage()
	oMem, err := MeasureMemory(passes, func() error {
		for i := 0; i < passes; i++ {
			t0 := time.Now()
			e := oracleFn(i)
			oLat[i] = time.Since(t0)
			if e != nil {
				return e
			}
		}
		return nil
	})
	ou1, os1, _ := captureRusage()
	if err != nil {
		t.Fatalf("%s/%s oracle: %v", workload, mode, err)
	}

	sLat := make([]time.Duration, passes)
	var nodesSum, hitsSum, srcSum, supSum int64
	su0, ss0, _ := captureRusage()
	sMem, err := MeasureMemory(passes, func() error {
		for i := 0; i < passes; i++ {
			t0 := time.Now()
			m, e := shadowFn(i)
			sLat[i] = time.Since(t0)
			if e != nil {
				return e
			}
			nodesSum += m.EvaluatedNodes
			hitsSum += int64(m.CachedViewHits)
			srcSum += int64(m.SourceChangeCount)
			supSum += int64(m.SupportChangeCount)
		}
		return nil
	})
	su1, ss1, _ := captureRusage()
	if err != nil {
		t.Fatalf("%s/%s shadow: %v", workload, mode, err)
	}

	shadowTarget := 10 * time.Millisecond
	if mode == "cold" {
		shadowTarget = 25 * time.Millisecond
	}

	return n02PairedMetric{
		Workload:          workload,
		Mode:              mode,
		Passes:            passes,
		OracleLatency:     MeasureLatencies(oLat, 5*time.Millisecond),
		OracleMemory:      oMem,
		ShadowLatency:     MeasureLatencies(sLat, shadowTarget),
		ShadowMemory:      sMem,
		OracleCPUUsPerOp:  float64((ou1-ou0)+(os1-os0)) / float64(passes),
		ShadowCPUUsPerOp:  float64((su1-su0)+(ss1-ss0)) / float64(passes),
		NodesEvaluatedAvg: float64(nodesSum) / float64(passes),
		CachedViewsAvg:    float64(hitsSum) / float64(passes),
		SourceChangesAvg:  float64(srcSum) / float64(passes),
		SupportChangesAvg: float64(supSum) / float64(passes),
	}
}

func TestN02PairedOverheadAndCounters(t *testing.T) {
	ctx := context.Background()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	base := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	prof := MakeStdProfile("profile-std-1c2g", 1000, 2048)
	peak := buildScaledSnapshot(base, 256, prof)
	idle := base.Clone()
	idle.SnapshotID = "snap-n02-idle"
	idle.TriggerEventID = "ev-n02-idle"
	idle.TriggerPhase = contract.PhaseCapacityRelease
	idle.Frontier = contract.FrontierSummary{}
	idle.Workforce.Parked = 0
	idle.Workforce.AdditionalOpenings = 0

	wtEv, err := shadow.NewWholeTurnEvaluator(shadow.WholeTurnConfig{})
	if err != nil {
		t.Fatalf("NewWholeTurnEvaluator: %v", err)
	}
	arb := elastic.NewArbitrator(elastic.Config{})
	val := revision.NewValidator(revision.ValidatorConfig{})

	passes := 100
	peakPasses := 40
	if raceDetectorEnabled {
		passes = 10
		peakPasses = 5
	}

	makePair := func(name string, snap contract.DecisionSnapshot, n int) []n02PairedMetric {
		sIdx := collective.NewFrontierIndex()
		_ = sIdx.SeedFromSnapshot(snap.Clone())
		ec := sIdx.ReadEvalContext(snap.SwarmID)
		frozenArb := freezeArbitratorOutcome(arb, snap, contract.DefaultContentionPolicy())
		evalAt := snap.ObservedAt.UTC()
		baseOpts := shadow.WholeTurnInputOptions{
			IndexAttached: true, EvalContext: &ec, EvaluatedAt: evalAt, ArbitratorOutcome: frozenArb,
		}

		// Cold (DisableCoalescing; index seeded once outside loop matching N00 baseline,
		// and shadow includes ReadEvalContext + EvaluateWholeTurn with zero prior cache).
		oColdIdx := collective.NewFrontierIndex()
		_ = oColdIdx.SeedFromSnapshot(snap.Clone())
		detCold := collective.NewDeterministicEvaluator(collective.Config{
			Clock: contract.NewFakeClock(evalAt, snap.BootID), Index: oColdIdx,
			WorkforceArbitrator: arb, GraphValidator: val, DisableCoalescing: true,
		})
		mCold := runPairedMetric(t, name, "cold", n,
			func(_ int) error {
				_, e := detCold.Evaluate(ctx, snap)
				return e
			},
			func(_ int) (shadow.WholeTurnPassMetrics, error) {
				curEC := sIdx.ReadEvalContext(snap.SwarmID)
				opts := baseOpts
				opts.EvalContext = &curEC
				r, e := wtEv.EvaluateWholeTurn(snap, opts)
				return r.Metrics, e
			},
		)

		// Cached coalesced (clock advances by 1ms each pass -> 2 nodes evaluated in shadow, batch cache hit in oracle).
		oIdx := collective.NewFrontierIndex()
		_ = oIdx.SeedFromSnapshot(snap.Clone())
		oClk := contract.NewFakeClock(evalAt, snap.BootID)
		detCached := collective.NewDeterministicEvaluator(collective.Config{
			Clock: oClk, Index: oIdx, WorkforceArbitrator: arb, GraphValidator: val, DisableCoalescing: false,
		})
		wtCache := shadow.NewWholeTurnCache()
		_, _ = detCached.Evaluate(ctx, snap)
		_, _ = wtEv.EvaluateWholeTurnWithCache(wtCache, snap, baseOpts)
		_, _ = wtEv.EvaluateWholeTurnWithCache(wtCache, snap, baseOpts)

		mCoalesced := runPairedMetric(t, name, "cached_coalesced", n,
			func(i int) error {
				oClk.Advance(time.Millisecond)
				_, e := detCached.Evaluate(ctx, snap)
				return e
			},
			func(i int) (shadow.WholeTurnPassMetrics, error) {
				opts := baseOpts
				opts.EvaluatedAt = evalAt.Add(time.Duration(i+2) * time.Millisecond)
				r, e := wtEv.EvaluateWholeTurnWithCache(wtCache, snap, opts)
				return r.Metrics, e
			},
		)

		// Cached idle (identical clock & sources -> 0 nodes evaluated in shadow).
		mIdle := runPairedMetric(t, name, "cached_idle", n,
			func(_ int) error {
				_, e := detCached.Evaluate(ctx, snap)
				return e
			},
			func(_ int) (shadow.WholeTurnPassMetrics, error) {
				r, e := wtEv.EvaluateWholeTurnWithCache(wtCache, snap, baseOpts)
				return r.Metrics, e
			},
		)
		return []n02PairedMetric{mCold, mCoalesced, mIdle}
	}

	var all []n02PairedMetric
	all = append(all, makePair("golden_5p60", base, passes)...)
	all = append(all, makePair("peak_bounded_256m", peak, peakPasses)...)
	all = append(all, makePair("idle_zero_actionable", idle, passes)...)

	for _, m := range all {
		t.Logf("[N02 PAIRED] workload=%s mode=%s passes=%d oracle_p50=%.3fms oracle_p95=%.3fms oracle_cpu=%.1fus oracle_allocs=%.0f oracle_bytes=%.0f shadow_p50=%.3fms shadow_p95=%.3fms shadow_cpu=%.1fus shadow_allocs=%.0f shadow_bytes=%.0f nodes=%.2f cached_views=%.2f src_chg=%.2f sup_chg=%.2f",
			m.Workload, m.Mode, m.Passes,
			m.OracleLatency.P50Ms, m.OracleLatency.P95Ms, m.OracleCPUUsPerOp, m.OracleMemory.AllocsPerOp, m.OracleMemory.BytesPerOp,
			m.ShadowLatency.P50Ms, m.ShadowLatency.P95Ms, m.ShadowCPUUsPerOp, m.ShadowMemory.AllocsPerOp, m.ShadowMemory.BytesPerOp,
			m.NodesEvaluatedAvg, m.CachedViewsAvg, m.SourceChangesAvg, m.SupportChangesAvg)
	}

	if outPath := strings.TrimSpace(os.Getenv("NECTERE_N02_METRICS_OUT")); outPath != "" {
		if raceDetectorEnabled {
			t.Fatal("NECTERE_N02_METRICS_OUT must be captured on non-race builds")
		}
		payload := map[string]any{
			"captured_at_utc": time.Now().UTC().Format(time.RFC3339),
			"go_version":      goruntime.Version(),
			"goos":            goruntime.GOOS,
			"goarch":          goruntime.GOARCH,
			"gomaxprocs":      goruntime.GOMAXPROCS(0),
			"race_detector":   raceDetectorEnabled,
			"measurements":    all,
		}
		if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		raw, err := json.MarshalIndent(payload, "", "  ")
		if err != nil {
			t.Fatalf("MarshalIndent: %v", err)
		}
		if err := os.WriteFile(outPath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
	}
}

func benchmarkN02Shadow(b *testing.B, peak, cached bool) {
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		b.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	if peak {
		snap = buildScaledSnapshot(snap, 256, MakeStdProfile("profile-std-1c2g", 1000, 2048))
	}
	idx := collective.NewFrontierIndex()
	_ = idx.SeedFromSnapshot(snap.Clone())
	ec := idx.ReadEvalContext(snap.SwarmID)
	arb := elastic.NewArbitrator(elastic.Config{})
	opts := shadow.WholeTurnInputOptions{
		IndexAttached:     true,
		EvalContext:       &ec,
		EvaluatedAt:       snap.ObservedAt.UTC(),
		ArbitratorOutcome: freezeArbitratorOutcome(arb, snap, contract.DefaultContentionPolicy()),
	}
	ev, err := shadow.NewWholeTurnEvaluator(shadow.WholeTurnConfig{})
	if err != nil {
		b.Fatalf("NewWholeTurnEvaluator: %v", err)
	}
	var cache *shadow.WholeTurnCache
	if cached {
		cache = shadow.NewWholeTurnCache()
		_, _ = ev.EvaluateWholeTurnWithCache(cache, snap, opts)
		_, _ = ev.EvaluateWholeTurnWithCache(cache, snap, opts)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if cached {
			if _, err := ev.EvaluateWholeTurnWithCache(cache, snap, opts); err != nil {
				b.Fatalf("EvaluateWholeTurnWithCache: %v", err)
			}
		} else {
			if _, err := ev.EvaluateWholeTurn(snap, opts); err != nil {
				b.Fatalf("EvaluateWholeTurn: %v", err)
			}
		}
	}
}

func BenchmarkN02Golden5Plus60Cold(b *testing.B)   { benchmarkN02Shadow(b, false, false) }
func BenchmarkN02Golden5Plus60Cached(b *testing.B) { benchmarkN02Shadow(b, false, true) }
func BenchmarkN02Peak256Cold(b *testing.B)         { benchmarkN02Shadow(b, true, false) }
func BenchmarkN02Peak256Cached(b *testing.B)       { benchmarkN02Shadow(b, true, true) }
