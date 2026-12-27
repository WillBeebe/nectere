package shadow

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func loadWTBaseSnapshot(t *testing.T) contract.DecisionSnapshot {
	t.Helper()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	return fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
}

func TestWholeTurnGraphSpecProfileAndZeroSlots(t *testing.T) {
	spec := BuildWholeTurnSpec()
	if got := len(spec.Nodes); got != 22 {
		t.Fatalf("expected 22 nodes (10 inputs, 11 views, 1 decision), got %d", got)
	}
	edgeCount := 0
	for _, n := range spec.Nodes {
		if len(n.Slots) != 0 {
			t.Fatalf("node %s must declare zero effect slots in N02, got %d", n.ID, len(n.Slots))
		}
		edgeCount += len(n.Inputs)
	}
	if edgeCount != 90 {
		t.Fatalf("expected 90 fixed graph edges, got %d", edgeCount)
	}

	ev, err := NewWholeTurnEvaluator(WholeTurnConfig{})
	if err != nil {
		t.Fatalf("NewWholeTurnEvaluator: %v", err)
	}
	if len(ev.Plan().Order()) != 22 {
		t.Fatalf("unexpected compiled plan order length %d", len(ev.Plan().Order()))
	}
	if len(WholeTurnPolicyPin()) != 64 {
		t.Fatalf("unexpected WholeTurnPolicyPin length %d", len(WholeTurnPolicyPin()))
	}

	// Reject cross-scope profile, nil AllowedSlotPairs, non-empty AllowedSlotPairs, and MaxProposedSlots > 0.
	badScope := DefaultWholeTurnProfileSpec(DefaultWholeTurnScope())
	badScope.Manifest.Scope.Subject = "other_subject"
	if _, err := NewWholeTurnEvaluatorWithProfile(WholeTurnConfig{}, badScope); !errors.Is(err, kernel.ErrInvalidProfile) {
		t.Fatalf("expected ErrInvalidProfile for mismatched scope, got %v", err)
	}
	nilPairs := DefaultWholeTurnProfileSpec(DefaultWholeTurnScope())
	nilPairs.AllowedSlotPairs = nil
	if _, err := NewWholeTurnEvaluatorWithProfile(WholeTurnConfig{}, nilPairs); !errors.Is(err, kernel.ErrInvalidProfile) {
		t.Fatalf("expected ErrInvalidProfile for nil AllowedSlotPairs, got %v", err)
	}
	nonEmptyPairs := DefaultWholeTurnProfileSpec(DefaultWholeTurnScope())
	nonEmptyPairs.Manifest.AllowedRights = []string{SlotCapabilityReview}
	nonEmptyPairs.AllowedPurposes = []string{SlotPurposeStartVerify}
	nonEmptyPairs.AllowedSlotPairs = []kernel.CapabilityPurpose{{Capability: SlotCapabilityReview, Purpose: SlotPurposeStartVerify}}
	if _, err := NewWholeTurnEvaluatorWithProfile(WholeTurnConfig{}, nonEmptyPairs); !errors.Is(err, kernel.ErrInvalidProfile) {
		t.Fatalf("expected ErrInvalidProfile for non-empty AllowedSlotPairs, got %v", err)
	}
	nonZeroSlots := DefaultWholeTurnProfileSpec(DefaultWholeTurnScope())
	nonZeroSlots.PassLimits.MaxProposedSlots = 1
	if _, err := NewWholeTurnEvaluatorWithProfile(WholeTurnConfig{}, nonZeroSlots); !errors.Is(err, kernel.ErrInvalidProfile) {
		t.Fatalf("expected ErrInvalidProfile for MaxProposedSlots=1, got %v", err)
	}

	// Reject adding an effect slot into the graph even under a valid zero-slot profile.
	mutSpec := BuildWholeTurnSpec()
	for i := range mutSpec.Nodes {
		if mutSpec.Nodes[i].ID == WTNodeDecision {
			mutSpec.Nodes[i].Slots = []graph.Slot{{
				Name: "forbidden", Capability: "review", Purpose: "start_verification", Schema: WTSchemaDecisionV1, Ceiling: 1,
			}}
		}
	}
	planWithSlot, err := graph.Compile(mutSpec, DefaultWholeTurnLimits())
	if err != nil {
		t.Fatalf("compile mutSpec: %v", err)
	}
	prof, err := kernel.NewProfile(DefaultWholeTurnProfileSpec(DefaultWholeTurnScope()))
	if err != nil {
		t.Fatalf("NewProfile: %v", err)
	}
	bindings := buildWholeTurnBindings(nil)
	if _, err := kernel.Bind(planWithSlot, prof, bindings); err == nil {
		t.Fatal("expected kernel.Bind to reject a graph node declaring an effect slot under zero-slot profile")
	}

	// Enforce malformed scope rejection.
	if _, err := NewWholeTurnEvaluator(WholeTurnConfig{Scope: mater.Scope{Tenant: "only"}}); err == nil {
		t.Fatal("expected error for invalid scope")
	}
}

func TestWholeTurnConfigAndOptionsContainNoLiveCallbacks(t *testing.T) {
	seen := make(map[reflect.Type]bool)
	var check func(path string, typ reflect.Type)
	check = func(path string, typ reflect.Type) {
		if typ == nil {
			return
		}
		for typ.Kind() == reflect.Pointer || typ.Kind() == reflect.Slice || typ.Kind() == reflect.Array {
			typ = typ.Elem()
		}
		if typ.Kind() == reflect.Map {
			check(path+".key", typ.Key())
			check(path+".val", typ.Elem())
			return
		}
		switch typ.Kind() {
		case reflect.Func, reflect.Interface, reflect.Chan:
			t.Fatalf("forbidden live callback/channel type %s at %s", typ.Kind(), path)
		}
		if typ.Kind() != reflect.Struct || seen[typ] {
			return
		}
		seen[typ] = true
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			check(path+"."+f.Name, f.Type)
		}
	}
	check("WholeTurnConfig", reflect.TypeOf(WholeTurnConfig{}))
	check("WholeTurnInputOptions", reflect.TypeOf(WholeTurnInputOptions{}))
}

func TestWholeTurnWithinScopeDetachedAndConcurrentCounters(t *testing.T) {
	flag := true
	ev, err := NewWholeTurnEvaluator(WholeTurnConfig{WithinScope: &flag})
	if err != nil {
		t.Fatalf("NewWholeTurnEvaluator: %v", err)
	}
	snap := loadWTBaseSnapshot(t)
	var stop atomic.Bool
	var togglerWG, workersWG sync.WaitGroup
	togglerWG.Add(1)
	go func() {
		defer togglerWG.Done()
		for !stop.Load() {
			flag = !flag
		}
	}()
	const workers = 12
	const iters = 8
	errs := make(chan error, workers*iters)
	for w := 0; w < workers; w++ {
		workersWG.Add(1)
		go func() {
			defer workersWG.Done()
			for i := 0; i < iters; i++ {
				if i%4 == 0 {
					ev.Counters().Reset()
				}
				res, e := ev.EvaluateWholeTurn(snap.Clone(), WholeTurnInputOptions{IndexAttached: true})
				if e != nil {
					errs <- e
					return
				}
				if res.Metrics.EvaluatedNodes != 12 || res.Metrics.PerNode.Decision != 1 {
					errs <- errors.New("unexpected per-pass counter under concurrency")
					return
				}
				if len(res.Slots) != 0 {
					errs <- errors.New("unexpected non-empty effect slots")
					return
				}
			}
		}()
	}
	workersWG.Wait()
	stop.Store(true)
	togglerWG.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("concurrent eval error: %v", e)
	}
}

func TestWholeTurnIncrementalBranchIndependenceAndCache(t *testing.T) {
	ev, err := NewWholeTurnEvaluator(WholeTurnConfig{})
	if err != nil {
		t.Fatalf("NewWholeTurnEvaluator: %v", err)
	}
	cache := NewWholeTurnCache()
	snap := loadWTBaseSnapshot(t)
	idx := collective.NewFrontierIndex()
	if err := idx.SeedFromSnapshot(snap.Clone()); err != nil {
		t.Fatalf("SeedFromSnapshot: %v", err)
	}
	snapBefore, _ := json.Marshal(snap)
	ec := idx.ReadEvalContext(snap.SwarmID)

	// Pass 1: Cold.
	r1, err := ev.EvaluateWholeTurnWithCache(cache, snap, WholeTurnInputOptions{
		IndexAttached: true,
		EvalContext:   &ec,
		EvaluatedAt:   snap.ObservedAt,
	})
	if err != nil {
		t.Fatalf("pass 1 cold: %v", err)
	}
	if r1.Metrics.CacheMode != "cold" || r1.Metrics.EvaluatedNodes != 12 || r1.Metrics.SourceChangeCount != 10 || r1.Metrics.SupportChangeCount == 0 {
		t.Fatalf("unexpected cold metrics: %+v", r1.Metrics)
	}
	if len(r1.Slots) != 0 || r1.Decision == nil {
		t.Fatalf("expected zero-slot decision on pass 1")
	}

	// Pass 2: Same snapshot/clock, but prior_cache now holds pass 1's cached batch & dims -> only wt_read_context_view & wt_decision dirty!
	r2, err := ev.EvaluateWholeTurnWithCache(cache, snap, WholeTurnInputOptions{
		IndexAttached: true,
		EvalContext:   &ec,
		EvaluatedAt:   snap.ObservedAt,
	})
	if err != nil {
		t.Fatalf("pass 2 coalesced: %v", err)
	}
	if r2.Metrics.CacheMode != "coalesced" || !r2.Decision.Coalesced {
		t.Fatalf("expected coalesced pass 2, got mode=%s coalesced=%v", r2.Metrics.CacheMode, r2.Decision.Coalesced)
	}
	if r2.Metrics.EvaluatedNodes != 2 || r2.Metrics.PerNode.ReadContext != 1 || r2.Metrics.PerNode.Decision != 1 || r2.Metrics.PerNode.Packing != 0 || r2.Metrics.CachedViewHits != 10 {
		t.Fatalf("expected only read_context+decision evaluated on pass 2, got %+v", r2.Metrics)
	}

	// Pass 3: Identical again (prior_cache unchanged) -> pure Mater Projection idle reconciliation (0 nodes evaluated!).
	r3, err := ev.EvaluateWholeTurnWithCache(cache, snap, WholeTurnInputOptions{
		IndexAttached: true,
		EvalContext:   &ec,
		EvaluatedAt:   snap.ObservedAt,
	})
	if err != nil {
		t.Fatalf("pass 3 idle: %v", err)
	}
	if !r3.IdleReconcile || r3.Metrics.CacheMode != "idle" || r3.Metrics.EvaluatedNodes != 0 || r3.Metrics.SourceChangeCount != 0 || r3.Metrics.CachedViewHits != 11 {
		t.Fatalf("expected idle reconciliation on pass 3, got idle=%v metrics=%+v", r3.IdleReconcile, r3.Metrics)
	}

	// Pass 4: Advance clock only -> only wt_clock changed; read_context + decision run, EvaluatedAt updates, 0 packing/progress/workforce calls.
	tPlus := snap.ObservedAt.Add(5 * time.Second)
	r4, err := ev.EvaluateWholeTurnWithCache(cache, snap, WholeTurnInputOptions{
		IndexAttached: true,
		EvalContext:   &ec,
		EvaluatedAt:   tPlus,
	})
	if err != nil {
		t.Fatalf("pass 4 clock advance: %v", err)
	}
	if r4.Metrics.CacheMode != "coalesced" || r4.Metrics.EvaluatedNodes != 2 || r4.Metrics.SourceChangeCount != 1 || r4.Metrics.PerNode.Packing != 0 {
		t.Fatalf("expected 2-node coalesced pass on clock advance, got %+v", r4.Metrics)
	}
	if !r4.Decision.Batch.EvaluatedAt.Equal(tPlus) {
		t.Fatalf("expected EvaluatedAt=%v, got %v", tPlus, r4.Decision.Batch.EvaluatedAt)
	}

	// Pass 5: Change advice only -> packing, progress, quota_resources stay cached (0 calls).
	r5, err := ev.EvaluateWholeTurnWithCache(cache, snap, WholeTurnInputOptions{
		IndexAttached:   true,
		EvalContext:     &ec,
		EvaluatedAt:     tPlus,
		InferenceAdvice: &collective.InferenceAdvice{Confidence: 0.9, PreferYield: true},
	})
	if err != nil {
		t.Fatalf("pass 5 advice change: %v", err)
	}
	if r5.Metrics.CacheMode != "incremental" || r5.Metrics.PerNode.Packing != 0 || r5.Metrics.PerNode.Progress != 0 || r5.Metrics.PerNode.QuotaResources != 0 || r5.Metrics.PerNode.Workforce != 1 {
		t.Fatalf("expected packing/progress/quota_resources cached on advice change, got %+v", r5.Metrics)
	}

	// Verify caller snapshot and FrontierIndex cache were never mutated.
	snapAfter, _ := json.Marshal(snap)
	if !bytes.Equal(snapBefore, snapAfter) {
		t.Fatal("EvaluateWholeTurnWithCache mutated caller snapshot")
	}
	idxCache := idx.SnapshotCache(snap.SwarmID)
	if len(idxCache.Batches) != 0 || len(idxCache.Dimensions) != 0 {
		t.Fatalf("shadow unexpectedly mutated FrontierIndex cache: %+v", idxCache)
	}

	// Verify ReadOnlyRebuild re-evaluates all 12 nodes with 0 slots.
	rRebuild, err := ev.EvaluateWholeTurnWithCache(cache, snap, WholeTurnInputOptions{
		IndexAttached:   true,
		EvalContext:     &ec,
		EvaluatedAt:     tPlus,
		ReadOnlyRebuild: true,
	})
	if err != nil {
		t.Fatalf("pass 6 rebuild: %v", err)
	}
	if !rRebuild.ReadOnlyRebuild || rRebuild.Metrics.CacheMode != "rebuild" || rRebuild.Metrics.EvaluatedNodes != 12 || len(rRebuild.Slots) != 0 {
		t.Fatalf("unexpected rebuild result: %+v slots=%d", rRebuild.Metrics, len(rRebuild.Slots))
	}
}

func TestWholeTurnNegativeControlsAndSourceStatuses(t *testing.T) {
	ev, err := NewWholeTurnEvaluator(WholeTurnConfig{})
	if err != nil {
		t.Fatalf("NewWholeTurnEvaluator: %v", err)
	}
	snap := loadWTBaseSnapshot(t)
	baseRes, err := ev.EvaluateWholeTurn(snap, WholeTurnInputOptions{IndexAttached: true})
	if err != nil || baseRes.Decision == nil {
		t.Fatalf("base eval: res=%+v err=%v", baseRes, err)
	}

	// 1. Stale/missing/revoked/expired/contested sources propagate OutcomeAbstain (never OutcomeValue).
	for _, st := range []kernel.SourceStatus{kernel.SourceMissing, kernel.SourceRevoked, kernel.SourceExpired, kernel.SourceContested} {
		res, err := ev.EvaluateWholeTurn(snap, WholeTurnInputOptions{
			SourceOverrides: map[string]SourceOverride{
				WTNodeQuota: {Status: st},
			},
		})
		if err != nil {
			t.Fatalf("status %s returned error: %v", st, err)
		}
		if res.DecisionRecord == nil || res.DecisionRecord.Outcome != kernel.OutcomeAbstain || len(res.Slots) != 0 {
			t.Fatalf("status %s expected OutcomeAbstain + 0 slots, got record=%+v slots=%d", st, res.DecisionRecord, len(res.Slots))
		}
		if diff, cmpErr := CompareWholeTurnResult(baseRes.Decision.Batch, res); cmpErr != nil || diff == nil || diff.Category != "outcome" {
			t.Fatalf("status %s expected outcome diff, got diff=%+v err=%v", st, diff, cmpErr)
		}
	}

	// 2. Policy pin mismatch, collective SHA mismatch, snapshot digest mismatch, invalid actor role, empty role.
	for _, tc := range []struct {
		name string
		opts WholeTurnInputOptions
		want string
	}{
		{"policy_pin", WholeTurnInputOptions{ExpectedPolicyPin: strings.Repeat("0", 64)}, "policy_pin_mismatch"},
		{"collective_sha", WholeTurnInputOptions{ExpectedCollectiveSHA: strings.Repeat("f", 64)}, "policy_pin_mismatch"},
		{"snapshot_digest", WholeTurnInputOptions{SnapshotDigest: strings.Repeat("a", 64)}, "snapshot_digest_mismatch"},
		{"rogue_role", WholeTurnInputOptions{ActorRole: "rogue"}, "authority_exceeded"},
		{"empty_role", WholeTurnInputOptions{KeepEmptyActorRole: true, ActorRole: ""}, "authority_exceeded"},
	} {
		res, err := ev.EvaluateWholeTurn(snap, tc.opts)
		if err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.name, err)
		}
		if res.DecisionRecord == nil || res.DecisionRecord.Outcome != kernel.OutcomeDeny || res.DecisionRecord.Reason != tc.want || len(res.Slots) != 0 {
			t.Fatalf("%s: expected OutcomeDeny(%s), got %+v slots=%d", tc.name, tc.want, res.DecisionRecord, len(res.Slots))
		}
	}

	// 3. Revision rollback and same-revision payload drift rejected by Mater kernel.
	prior := baseRes.Sources
	var origQuota kernel.SourceEntry
	for _, s := range prior {
		if s.ID == WTNodeQuota {
			origQuota = s
		}
	}
	if origQuota.Revision < 2 {
		// Re-run with quota rev 2 so rollback to 1 is valid (>=1).
		rRev2, err := ev.EvaluateWholeTurn(snap, WholeTurnInputOptions{
			SourceOverrides: map[string]SourceOverride{WTNodeQuota: {HasRevision: true, Revision: 2}},
		})
		if err != nil {
			t.Fatalf("rRev2: %v", err)
		}
		prior = rRev2.Sources
	}
	if _, err := ev.EvaluateWholeTurn(snap, WholeTurnInputOptions{
		PriorSources:    prior,
		SourceOverrides: map[string]SourceOverride{WTNodeQuota: {HasRevision: true, Revision: 1}},
	}); !errors.Is(err, kernel.ErrSourceConflict) {
		t.Fatalf("expected ErrSourceConflict on revision rollback, got %v", err)
	}
	mutSnap := snap.Clone()
	mutSnap.Quota.BudgetRemainingPct = 13
	mutSnap.QuotaRev = 0
	mutSnap.Quota.QuotaRev = 0
	if _, err := ev.EvaluateWholeTurn(mutSnap, WholeTurnInputOptions{
		PriorSources:    prior,
		SourceOverrides: map[string]SourceOverride{WTNodeQuota: {HasRevision: true, Revision: 2}},
	}); !errors.Is(err, kernel.ErrSourceConflict) {
		t.Fatalf("expected ErrSourceConflict on same-revision payload drift, got %v", err)
	}

	// 4. Comparator rejects semantic mutations and accepts EvaluationLatency exclusion.
	orig := baseRes.Decision.Batch
	timingOnly := collective.CloneDecisionBatch(orig)
	timingOnly.EvaluationLatency = 99 * time.Millisecond
	if diff, err := CompareWholeTurnBatches(orig, timingOnly); err != nil || diff != nil {
		t.Fatalf("EvaluationLatency exclusion failed: diff=%+v err=%v", diff, err)
	}
	mutWitness := collective.CloneDecisionBatch(orig)
	mutWitness.Dispositions.Verification.EvidenceRefs = []contract.EvidenceRef{{Kind: "witness", RefID: "bad-w", Digest: strings.Repeat("b", 64)}}
	if diff, err := CompareWholeTurnBatches(orig, mutWitness); err != nil || diff == nil || diff.Category != "evidence" {
		t.Fatalf("expected witness evidence diff, got diff=%+v err=%v", diff, err)
	}
	mutReuse := collective.CloneDecisionBatch(orig)
	mutReuse.Dispositions.Progress.ReusedFromSnapshotID = "fake-snap"
	if diff, err := CompareWholeTurnBatches(orig, mutReuse); err != nil || diff == nil || diff.Category != "cache_reuse" {
		t.Fatalf("expected cache_reuse diff, got diff=%+v err=%v", diff, err)
	}
	mutSummary := collective.CloneDecisionBatch(orig)
	mutSummary.Dispositions.Models.Summary = "mutated summary"
	if diff, err := CompareWholeTurnBatches(orig, mutSummary); err != nil || diff == nil || !strings.Contains(diff.FieldPath, "models.summary") {
		t.Fatalf("expected models.summary diff, got diff=%+v err=%v", diff, err)
	}
	mutReason := collective.CloneDecisionBatch(orig)
	mutReason.Dispositions.Cooperation.Reason = contract.ReasonStarvationRisk
	if diff, err := CompareWholeTurnBatches(orig, mutReason); err != nil || diff == nil || diff.Category != "reason" {
		t.Fatalf("expected cooperation reason diff, got diff=%+v err=%v", diff, err)
	}
	if len(orig.Actions) > 0 {
		mutAuth := collective.CloneDecisionBatch(orig)
		if mutAuth.Actions[0].AuthorityMode == contract.AuthorityAutoApply {
			mutAuth.Actions[0].AuthorityMode = contract.AuthorityProposalOnly
		} else {
			mutAuth.Actions[0].AuthorityMode = contract.AuthorityAutoApply
		}
		if diff, err := CompareWholeTurnBatches(orig, mutAuth); err != nil || diff == nil || diff.Category != "authority" {
			t.Fatalf("expected authority diff, got diff=%+v err=%v", diff, err)
		}
	}
	// Broken test double with non-empty slot rejected.
	brokenSlot := baseRes
	brokenSlot.Slots = []kernel.RequestedSlot{{NodeID: WTNodeDecision, Name: "rogue"}}
	if diff, err := CompareWholeTurnResult(orig, brokenSlot); err != nil || diff == nil || diff.Category != "effect_slot" {
		t.Fatalf("expected effect_slot diff, got diff=%+v err=%v", diff, err)
	}

	// 5. Action bound exceeded denies cleanly.
	if len(orig.Actions) >= 1 {
		tightEv, err := NewWholeTurnEvaluator(WholeTurnConfig{MaxActions: 1})
		if err != nil {
			t.Fatalf("tightEv: %v", err)
		}
		if len(orig.Actions) > 1 {
			rTight, err := tightEv.EvaluateWholeTurn(snap, WholeTurnInputOptions{IndexAttached: true})
			if err != nil {
				t.Fatalf("tight eval: %v", err)
			}
			if rTight.DecisionRecord == nil || rTight.DecisionRecord.Outcome != kernel.OutcomeDeny || rTight.DecisionRecord.Reason != "action_bound_exceeded" {
				t.Fatalf("expected action_bound_exceeded, got %+v", rTight.DecisionRecord)
			}
		}
	}
}
