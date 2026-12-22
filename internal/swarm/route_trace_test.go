package swarm

import (
	"context"
	"encoding/json"
	"math"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

func TestRouteTrace_StructLayout(t *testing.T) {
	var hasPtr func(reflect.Type) bool
	hasPtr = func(rt reflect.Type) bool {
		switch rt.Kind() {
		case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
			return true
		case reflect.Array:
			return rt.Len() > 0 && hasPtr(rt.Elem())
		case reflect.Struct:
			for i := range rt.NumField() {
				if hasPtr(rt.Field(i).Type) {
					return true
				}
			}
		}
		return false
	}

	types := []reflect.Type{
		reflect.TypeOf(RouteDecisionSnapshot{}),
		reflect.TypeOf(RouteResolvedFlags{}),
		reflect.TypeOf(RouteCandidateTrace{}),
		reflect.TypeOf(RouteBucketTrace{}),
		reflect.TypeOf(RouteQueueBreakdown{}),
	}
	for _, typ := range types {
		seenScalar := false
		for i := range typ.NumField() {
			f := typ.Field(i)
			if hasPtr(f.Type) {
				if seenScalar {
					t.Fatalf("%s field %s (%s) contains pointer after scalar field", typ.Name(), f.Name, f.Type)
				}
			} else {
				seenScalar = true
			}
		}
	}
}

func TestRouteTrace_ShadowDisabledByDefaultAndZeroLiveDiff(t *testing.T) {
	withSyntheticMultiBucketProfile(t)

	// Strictly disabled by default.
	t.Setenv(EnvShadowWindowPolicy, "")
	if ShadowWindowPolicyEnabled() {
		t.Fatal("expected ShadowWindowPolicyEnabled()=false when unset")
	}
	for _, raw := range []string{"0", "false", "FALSE", "off", "no", "maybe"} {
		t.Setenv(EnvShadowWindowPolicy, raw)
		if ShadowWindowPolicyEnabled() {
			t.Fatalf("expected ShadowWindowPolicyEnabled()=false for %q", raw)
		}
	}
	for _, raw := range []string{"1", "true", "TRUE", "yes", "on"} {
		t.Setenv(EnvShadowWindowPolicy, raw)
		if !ShadowWindowPolicyEnabled() {
			t.Fatalf("expected ShadowWindowPolicyEnabled()=true for %q", raw)
		}
	}
	t.Setenv(EnvShadowWindowPolicy, "")

	now := time.Date(2026, 12, 22, 19, 25, 0, 0, time.UTC)
	resetAt := time.Date(2026, 12, 22, 20, 0, 0, 0, time.UTC) // 35m left

	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, synthBucketFlashNext, 3.0, now.Add(14*time.Hour)) // 600 calls over 14h -> covered by forecast High (~896 calls)
	setBucketQuota(models, synthBucketProNext, 90.0, resetAt)                // 4500 calls remaining, 35m left -> huge stranded surplus
	setBucketQuota(models, synthBucketAlpha, 3.0, now.Add(14*time.Hour))     // 600 calls over 14h -> covered by forecast High
	setBucketQuota(models, synthBucketLite, 0.5, now.Add(14*time.Hour))      // 500 calls over 14h -> covered by forecast High
	setBucketQuota(models, synthBucketBetaWTU, 80.0, resetAt)
	setBucketQuota(models, synthBucket3P, 70.0, resetAt)

	bc := newBucketCtrlAt(now, models)
	req := CascadeRequest{
		Requested:      "auto",
		IsAuto:         true,
		Role:           RoleWorker,
		CostTier:       CostTierStandard,
		WorkerWidth:    2,
		AllowSpillover: true,
		Buckets:        bc,
		Now:            now,
	}

	// Verify live routing output is 100% identical with shadow unset, false, or true.
	t.Setenv(EnvShadowWindowPolicy, "")
	decUnset, err := ResolveModelWithCascadeFromModels(models, req)
	noErr(t, err, "cascade unset")
	t.Setenv(EnvShadowWindowPolicy, "false")
	decFalse, err := ResolveModelWithCascadeFromModels(models, req)
	noErr(t, err, "cascade false")
	t.Setenv(EnvShadowWindowPolicy, "true")
	decTrue, err := ResolveModelWithCascadeFromModels(models, req)
	noErr(t, err, "cascade true")

	wantEq(t, decFalse.Resolved.Enum, decUnset.Resolved.Enum, "false vs unset enum parity")
	wantEq(t, decTrue.Resolved.Enum, decUnset.Resolved.Enum, "true vs unset enum parity")
	wantEq(t, decTrue.BucketID, decUnset.BucketID, "true vs unset bucket parity")
	wantEq(t, decTrue.Operator, decUnset.Operator, "true vs unset operator parity")

	// Build immutable snapshot and evaluate with shadow disabled vs enabled.
	elig, rej, buckets := BuildRouteCandidatesAndBuckets(models, bc, CongestionSnapshot{}, req, nil, 2, false, 2, now)
	wantTrue(t, len(elig) > 0, "expected eligible candidates")
	wantTrue(t, len(buckets) > 0, "expected buckets snapshot")

	snap := RouteDecisionSnapshot{
		CreatedAt:          now,
		EligibleCandidates: elig,
		RejectedCandidates: rej,
		Buckets:            buckets,
		WorkClassStats: []placement.WorkClassStats{
			{WorkClass: "worker", MedianCalls: 8.0, P90Calls: 16.0, ArrivalRatePerHr: 4.0, SampleCount: 40},
		},
		SwarmID:            "swm-shadow-test",
		TaskName:           "t-std",
		MemberName:         "w-1",
		EntryPoint:         RouteEntrySpawn,
		Role:               RoleWorker,
		DeclaredCostTier:   CostTierStandard,
		EffectiveCostTier:  CostTierStandard,
		BaselineModel:      synthCodeFlashNext,
		BaselineBucket:     synthBucketFlashNext,
		BaselineOperator:   "primary",
		EffectiveRankFloor: 2,
		RankFloorReason:    "cost_tier:standard",
		ResolvedFlags:      CollectAllowlistedRouteFlags(TaperModeOff, AnnealingModeBalanced, false, false, false, false, false),
		Queue:              RouteQueueBreakdown{Ready: 1},
	}

	trOff, shOff := EvaluateRouteDecisionTrace(snap, false)
	wantEq(t, trOff.ShadowModel, "", "shadow disabled must leave ShadowModel empty")
	wantEq(t, trOff.ShadowBucket, "", "shadow disabled must leave ShadowBucket empty")
	wantEq(t, trOff.ShadowReason, "", "shadow disabled must leave ShadowReason empty")
	wantTrue(t, !trOff.ShadowDiffers && !shOff.Differs, "shadow disabled must not differ")
	wantTrue(t, strings.Contains(trOff.ResolvedFlagsJSON, `"shadow_window_policy":false`), "resolved flags must record shadow=false: %s", trOff.ResolvedFlagsJSON)

	trOn, shOn := EvaluateRouteDecisionTrace(snap, true)
	wantTrue(t, trOn.ShadowDiffers && shOn.Differs, "shadow enabled should recommend stranded calls bucket (got %+v)", trOn)
	wantEq(t, trOn.BaselineModel, synthCodeFlashNext, "shadow enabled must never mutate BaselineModel")
	wantTrue(t, trOn.ShadowModel != "" && trOn.ShadowModel != trOn.BaselineModel, "shadow model must differ from baseline: %+v", trOn)
	wantEq(t, trOn.ShadowBucket, synthBucketProNext, "shadow should target expiring pro-next calls surplus")
	wantTrue(t, strings.Contains(trOn.ResolvedFlagsJSON, `"shadow_window_policy":true`), "resolved flags must record shadow=true: %s", trOn.ResolvedFlagsJSON)
}

func TestRouteTrace_AllEntryPointsQueueBreakdownAndPrivacy(t *testing.T) {
	t.Setenv(EnvShadowWindowPolicy, "")
	t.Setenv("NECTERE_TEST_SECRET_TOKEN", "tok_super_secret_should_never_leak")

	ctx := context.Background()
	st, err := decisions.OpenStore(filepath.Join(t.TempDir(), "route_traces.sqlite"))
	noErr(t, err, "OpenStore")
	t.Cleanup(func() { _ = st.Close() })

	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				// Return fast_standard so complexity rules visibly override PostArbiter -> PostRule!
				return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	h, tls, _ := newTaperTestHarness(t, tr)
	h.mgr.bucketCtrl.SetTelemetryStore(st)
	t.Cleanup(h.mgr.bucketCtrl.CloseTelemetry)

	now := time.Date(2026, 12, 22, 18, 0, 0, 0, time.UTC)
	h.mgr.bucketCtrl.SetClockForTests(func() time.Time { return now })
	catalog := makeCatalogWith(now, map[string]float64{
		synthBucketLite:      95,
		synthBucketFlashNext: 90,
		synthBucketAlpha:     80,
		synthBucketProNext:   50,
		synthBucketBetaWTU:   70,
		synthBucket3P:        85,
	})
	tls.setModels(catalog)

	f := h.initSwarm("conv-coord-rt", "Route Trace Swarm", "SECRET_GOAL_SENTINEL verify immutable traces", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})

	// 1. spawn (provisional when taskless)
	w1 := spawnTaperable(f, "w-taskless", "flash-next")
	spawnParked(f, "v-1", RoleVerifier, "opus-high")

	// Create tasks covering ready, blocked (waiting_deps), stalled (waiting_paths), and ineligible (prefix/tier).
	f.task("t_complex", "SECRET_PROMPT_SENTINEL refactor SQLite transaction concurrency", func(r *CreateTaskRequest) {
		r.CostTier = CostTierComplex
		r.OwnedPaths = []string{
			"internal/secret_dir_a/alpha.go",
			"internal/secret_dir_b/beta.go",
			"internal/secret_dir_c/gamma.go",
		}
	})
	f.task("t_blocked", "Downstream blocked task", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.DependsOn = []PendingTaskDep{{TaskName: "t_complex"}}
	})
	f.task("t_next", "Ready standard task", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
	})
	f.task("t_auto", "Auto-dispatched standard task", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
	})
	f.task("t_crit_inelig", "Critical task ineligible for rank-2 worker", func(r *CreateTaskRequest) {
		r.CostTier = CostTierCritical
	})

	// 1b. spawn (task-bound -> provisional=false)
	f.task("t_spawn_bound", "Task-bound spawn target", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
	})
	_ = f.spawn("w-bound", RoleWorker, "flash-next", func(r *SpawnMemberRequest) {
		r.TaskName = "t_spawn_bound"
	})

	// 2. prepared_start
	prep, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, "t_complex", w1.Name)
	noErr(t, err, "EvaluateTaskStart")
	wantTrue(t, prep != nil && prep.ShouldSwitch, "expected complexity override to switch w-taskless up to rank>=3")

	// 3. explicit_claim
	f.claim("t_complex", w1.Name)

	// 4. next_ready (worker2 claims t_next via ClaimNextReady)
	w2 := f.spawn("w-next", RoleWorker, "flash-next", func(r *SpawnMemberRequest) { r.StartParked = true })
	nextRes, err := h.mgr.ClaimNextReady(ClaimTaskRequest{
		SwarmID:      f.id,
		CallerConvID: w2.ConversationID,
		Assignee:     w2.Name,
	})
	noErr(t, err, "ClaimNextReady")
	wantTrue(t, nextRes.Claimed && nextRes.Task != nil, "expected next_ready claim")

	// 5. auto_dispatch
	w3 := f.spawn("w-auto", RoleWorker, "flash-next", func(r *SpawnMemberRequest) { r.StartParked = true })
	ls := f.live()
	ls.mu.Lock()
	_ = h.mgr.autoDispatchUnlockedLocked(ls, true)
	ls.mu.Unlock()

	// 6. recovery (tryCascadeMemberModelLocked)
	lowModels := makeCatalogWith(now, map[string]float64{
		synthBucketLite:      95,
		synthBucketFlashNext: 1.0, // frozen / depleted -> forces recovery cascade
		synthBucketAlpha:     90,
		synthBucketProNext:   80,
		synthBucketBetaWTU:   70,
		synthBucket3P:        85,
	})
	h.mgr.bucketCtrl.UpdateFromModels(lowModels)
	ls.mu.Lock()
	_, _ = h.mgr.tryCascadeMemberModelLocked(ls, ls.aggregate.Member(w3.Name), "t_auto", lowModels)
	ls.mu.Unlock()

	// 7. dag_node (direct store persistence path)
	dagElig, dagRej, dagBuckets := BuildRouteCandidatesAndBuckets(catalog, h.mgr.bucketCtrl, CongestionSnapshot{}, CascadeRequest{
		Requested: "auto:standard", Role: RoleWorker, CostTier: CostTierStandard, Now: now,
	}, nil, 2, false, 2, now)
	dagDecID := RecordRouteDecisionSnapshotToStore(ctx, st, RouteDecisionSnapshot{
		CreatedAt:          now,
		EligibleCandidates: dagElig,
		RejectedCandidates: dagRej,
		Buckets:            dagBuckets,
		EntryPoint:         RouteEntryDAGNode,
		Role:               RoleWorker,
		DeclaredCostTier:   CostTierStandard,
		EffectiveCostTier:  CostTierStandard,
		PreArbiterProfile:  "standard",
		PostArbiterProfile: "standard",
		PostRuleProfile:    "standard",
		EffectiveRankFloor: 2,
		RankFloorReason:    "cost_tier:standard",
		CurrentModel:       "auto:standard",
		BaselineModel:      synthCodeFlashNext,
		BaselineBucket:     synthBucketFlashNext,
		BaselineOperator:   "primary",
		ResolvedFlags:      CollectAllowlistedRouteFlags("", "", false, false, false, false, false),
		Generation:         1,
		MemberRank:         2,
		FlagActuallyRead:   false,
	})
	wantTrue(t, dagDecID != "", "expected dag_node decision_id")

	// Update outcome asynchronously and flush deterministically.
	h.mgr.UpdateRouteTraceOutcomeAsync(dagDecID, synthCodeFlashNext, synthBucketFlashNext, "accepted")
	noErr(t, h.mgr.FlushRouteTraces(ctx), "FlushRouteTraces")

	traces, err := st.ListRouteTraces(ctx, decisions.RouteTraceFilter{Limit: 100})
	noErr(t, err, "ListRouteTraces")

	byEntry := make(map[string][]decisions.RouteTrace)
	for _, trRow := range traces {
		byEntry[trRow.EntryPoint] = append(byEntry[trRow.EntryPoint], trRow)

		// Validate immutable JSON payloads and provenance on EVERY trace.
		wantTrue(t, trRow.DecisionID != "", "decision_id required")
		wantTrue(t, trRow.RuntimeRev != "", "runtime_rev required")
		wantTrue(t, trRow.ProfileSHA256 != "", "profile_sha256 required")
		wantTrue(t, trRow.ScheduleSHA256 != "", "schedule_sha256 required")
		wantTrue(t, json.Valid([]byte(trRow.EligibleCandidatesJSON)), "invalid eligible_candidates_json: %s", trRow.EligibleCandidatesJSON)
		wantTrue(t, json.Valid([]byte(trRow.RejectedCandidatesJSON)), "invalid rejected_candidates_json: %s", trRow.RejectedCandidatesJSON)
		wantTrue(t, json.Valid([]byte(trRow.BucketsJSON)), "invalid buckets_json: %s", trRow.BucketsJSON)
		wantTrue(t, json.Valid([]byte(trRow.ResolvedFlagsJSON)), "invalid resolved_flags_json: %s", trRow.ResolvedFlagsJSON)

		// Privacy / hygiene invariant: ZERO prompts, raw paths, or secret env vars.
		blob, _ := json.Marshal(trRow)
		s := string(blob)
		for _, forbidden := range []string{
			"SECRET_PROMPT_SENTINEL",
			"SECRET_GOAL_SENTINEL",
			"secret_dir_a",
			"secret_dir_b",
			"secret_dir_c",
			"tok_super_secret",
			"NECTERE_TEST_SECRET_TOKEN",
		} {
			if strings.Contains(s, forbidden) {
				t.Fatalf("RouteTrace %s (%s) leaked forbidden token %q: %s", trRow.DecisionID, trRow.EntryPoint, forbidden, s)
			}
		}
	}

	// Verify all 7 entry points recorded.
	for _, ep := range []string{
		RouteEntrySpawn,
		RouteEntryPreparedStart,
		RouteEntryExplicitClaim,
		RouteEntryNextReady,
		RouteEntryAutoDispatch,
		RouteEntryRecovery,
		RouteEntryDAGNode,
	} {
		if len(byEntry[ep]) == 0 {
			t.Fatalf("missing RouteTrace for entry_point=%q (have=%v)", ep, reflect.ValueOf(byEntry).MapKeys())
		}
	}

	// Check spawn provisional vs non-provisional.
	var sawTasklessProvisional, sawTaskBoundNonProvisional bool
	for _, s := range byEntry[RouteEntrySpawn] {
		if s.MemberName == "w-taskless" && s.Provisional {
			sawTasklessProvisional = true
		}
		if s.MemberName == "w-bound" && !s.Provisional && s.TaskName == "t_spawn_bound" {
			sawTaskBoundNonProvisional = true
		}
	}
	wantTrue(t, sawTasklessProvisional, "expected taskless spawn with provisional=true")
	wantTrue(t, sawTaskBoundNonProvisional, "expected task-bound spawn with provisional=false")

	// Check prepared_start for t_complex captures pre/post-arbiter vs post-rule profile and rank floor + flag_actually_read.
	var ps decisions.RouteTrace
	var foundComplexPS bool
	for _, cand := range byEntry[RouteEntryPreparedStart] {
		if cand.TaskName == "t_complex" {
			ps = cand
			foundComplexPS = true
			break
		}
	}
	wantTrue(t, foundComplexPS, "expected prepared_start trace for t_complex")
	wantEq(t, ps.PostArbiterProfile, "fast_standard", "post_arbiter_profile reflects raw arbiter choice")
	wantTrue(t, ps.PostRuleProfile == "reasoning_high" || ps.PostRuleProfile == "frontier_heavy",
		"post_rule_profile should reflect complexity override, got %q", ps.PostRuleProfile)
	wantTrue(t, ps.EffectiveRankFloor >= 3, "prepared_start rank floor >= 3, got %d", ps.EffectiveRankFloor)
	wantTrue(t, strings.Contains(ps.RankFloorReason, "complexity_signals"), "rank floor reason=%q", ps.RankFloorReason)
	wantEq(t, ps.OwnedPathsCount, 3, "owned_paths_count")
	wantEq(t, ps.DistinctPkgs, 3, "distinct_pkgs")
	wantTrue(t, ps.FlagActuallyRead, "prepared_start reads experiment arm")
	wantTrue(t, ps.QueueBlocked >= 1, "expected blocked downstream task in queue breakdown, got %+v", ps)
	wantTrue(t, ps.QueueIneligible >= 1, "expected critical task counted ineligible for rank-2 worker, got %+v", ps)

	// Check recovery has FlagActuallyRead=true and dag_node has FlagActuallyRead=false + updated outcome.
	recTr := byEntry[RouteEntryRecovery][0]
	wantTrue(t, recTr.FlagActuallyRead, "recovery must set flag_actually_read=true")

	dagTr := byEntry[RouteEntryDAGNode][0]
	wantTrue(t, !dagTr.FlagActuallyRead, "dag_node must set flag_actually_read=false")
	wantEq(t, dagTr.OutcomeStatus, "accepted", "UpdateRouteTraceOutcomeAsync should update outcome_status")
	wantEq(t, dagTr.FirstCallModel, synthCodeFlashNext, "first_call_model updated")
}

func TestRouteTrace_ConcurrentSafety(t *testing.T) {
	t.Setenv(EnvShadowWindowPolicy, "true")
	ctx := context.Background()
	st, err := decisions.OpenStore(filepath.Join(t.TempDir(), "rt_race.sqlite"))
	noErr(t, err, "OpenStore")
	t.Cleanup(func() { _ = st.Close() })

	h, _, _ := newTaperTestHarness(t, nil)
	h.mgr.bucketCtrl.SetTelemetryStore(st)
	t.Cleanup(h.mgr.bucketCtrl.CloseTelemetry)

	now := time.Date(2026, 12, 22, 19, 30, 0, 0, time.UTC)
	const workers = 6
	const perWorker = 5
	var wg sync.WaitGroup
	for g := range workers {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := range perWorker {
				decID := h.mgr.RecordRouteDecisionSnapshot(RouteDecisionSnapshot{
					CreatedAt:        now.Add(time.Duration(gid*100+i) * time.Millisecond),
					SwarmID:          "swm-race",
					TaskName:         "t-race",
					MemberName:       "w-race",
					EntryPoint:       RouteEntryExplicitClaim,
					Role:             RoleWorker,
					BaselineModel:    synthCodeFlashNext,
					BaselineBucket:   synthBucketFlashNext,
					BaselineOperator: "explicit_claim",
					ResolvedFlags:    CollectAllowlistedRouteFlags(TaperModeOff, AnnealingModeBalanced, true, false, false, false, false),
				})
				if decID == "" {
					t.Errorf("empty decision_id in goroutine %d iter %d", gid, i)
					continue
				}
				h.mgr.UpdateRouteTraceOutcomeAsync(decID, synthCodeFlashNext, synthBucketFlashNext, "completed")
			}
		}(g)
	}
	wg.Wait()
	noErr(t, h.mgr.FlushRouteTraces(ctx), "FlushRouteTraces")

	traces, err := st.ListRouteTraces(ctx, decisions.RouteTraceFilter{SwarmID: "swm-race", Limit: 100})
	noErr(t, err, "ListRouteTraces")
	wantEq(t, len(traces), workers*perWorker, "all concurrent traces persisted")
	for _, tr := range traces {
		wantEq(t, tr.FirstCallModel, synthCodeFlashNext, "concurrent outcome first_call_model")
		wantEq(t, tr.FirstCallBucket, synthBucketFlashNext, "concurrent outcome first_call_bucket")
		wantEq(t, tr.OutcomeStatus, "completed", "concurrent outcome status")
	}
	wantTrue(t, math.Abs(float64(st.QuotaTelemetryStoreStats().WriteErrors)) == 0, "zero write errors")
}

func TestRouteTrace_DelayedInsertSerializesImmediateOutcome(t *testing.T) {
	t.Setenv(EnvShadowWindowPolicy, "true")
	ctx := context.Background()
	st, err := decisions.OpenStore(filepath.Join(t.TempDir(), "rt_serial.sqlite"))
	noErr(t, err, "OpenStore")
	t.Cleanup(func() { _ = st.Close() })

	h, _, _ := newTaperTestHarness(t, nil)
	h.mgr.bucketCtrl.SetTelemetryStore(st)
	t.Cleanup(h.mgr.bucketCtrl.CloseTelemetry)

	const slowID = "rt-delayed-insert-1"
	insertBlocked := make(chan struct{})
	releaseInsert := make(chan struct{})
	var blockOnce sync.Once

	routeTraceMu.Lock()
	prevHook := routeTraceBeforeInsertFn
	routeTraceBeforeInsertFn = func(decisionID string) {
		if decisionID == slowID {
			blockOnce.Do(func() { close(insertBlocked) })
			<-releaseInsert
		}
	}
	routeTraceMu.Unlock()
	t.Cleanup(func() {
		routeTraceMu.Lock()
		routeTraceBeforeInsertFn = prevHook
		routeTraceMu.Unlock()
		select {
		case <-releaseInsert:
		default:
			close(releaseInsert)
		}
	})

	now := time.Date(2026, 12, 22, 19, 45, 0, 0, time.UTC)
	decID := h.mgr.RecordRouteDecisionSnapshot(RouteDecisionSnapshot{
		CreatedAt:        now,
		DecisionID:       "  " + slowID + "  ",
		SwarmID:          "swm-serial",
		TaskName:         "t-slow",
		MemberName:       "w-serial",
		EntryPoint:       RouteEntryExplicitClaim,
		Role:             RoleWorker,
		BaselineModel:    synthCodeFlashNext,
		BaselineBucket:   synthBucketFlashNext,
		BaselineOperator: "explicit_claim",
		ResolvedFlags:    CollectAllowlistedRouteFlags(TaperModeOff, AnnealingModeBalanced, true, false, false, false, false),
	})
	wantEq(t, decID, slowID, "normalized decision ID returned immediately")

	select {
	case <-insertBlocked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for delayed insert goroutine to enter barrier")
	}

	// Enqueue immediate back-to-back outcome updates while insert is still blocked.
	h.mgr.UpdateRouteTraceOutcomeAsync(" "+decID+" ", synthCodeFlashNext, synthBucketFlashNext, "first_call")
	h.mgr.UpdateRouteTraceOutcomeAsync(decID, "", "", "accepted")

	// A distinct decision ID must not be blocked by slowID's per-ID queue.
	fastID := h.mgr.RecordRouteDecisionSnapshot(RouteDecisionSnapshot{
		CreatedAt:        now.Add(time.Millisecond),
		SwarmID:          "swm-serial",
		TaskName:         "t-fast",
		MemberName:       "w-serial",
		EntryPoint:       RouteEntryNextReady,
		Role:             RoleWorker,
		BaselineModel:    synthCodeProNext,
		BaselineBucket:   synthBucketProNext,
		BaselineOperator: "next_ready",
		ResolvedFlags:    CollectAllowlistedRouteFlags(TaperModeOff, AnnealingModeBalanced, true, false, false, false, false),
	})
	wantTrue(t, fastID != "" && fastID != slowID, "fastID distinct")
	h.mgr.UpdateRouteTraceOutcomeAsync(fastID, synthCodeProNext, synthBucketProNext, "completed")

	deadline := time.Now().Add(3 * time.Second)
	fastReady := false
	for time.Now().Before(deadline) {
		rows, lErr := st.ListRouteTraces(ctx, decisions.RouteTraceFilter{DecisionID: fastID})
		noErr(t, lErr, "ListRouteTraces(fastID)")
		if len(rows) == 1 && rows[0].OutcomeStatus == "completed" {
			fastReady = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	wantTrue(t, fastReady, "distinct decision ID must persist and update while slowID is blocked")

	// Confirm slowID has not been inserted yet and FlushRouteTraces waits for it.
	preRows, err := st.ListRouteTraces(ctx, decisions.RouteTraceFilter{DecisionID: slowID})
	noErr(t, err, "ListRouteTraces(slowID pre-release)")
	wantEq(t, len(preRows), 0, "slowID must not exist before barrier release")

	flushDone := make(chan error, 1)
	go func() {
		flushDone <- h.mgr.FlushRouteTraces(ctx)
	}()
	select {
	case err := <-flushDone:
		t.Fatalf("FlushRouteTraces returned early while insert was still blocked: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	// Release the delayed insert; queued outcomes must execute strictly after insert in FIFO order.
	close(releaseInsert)
	select {
	case err := <-flushDone:
		noErr(t, err, "FlushRouteTraces after release")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for FlushRouteTraces after releasing insert")
	}

	rows, err := st.ListRouteTraces(ctx, decisions.RouteTraceFilter{DecisionID: slowID})
	noErr(t, err, "ListRouteTraces(slowID)")
	wantEq(t, len(rows), 1, "expected 1 persisted row for slowID")
	wantEq(t, rows[0].DecisionID, slowID, "slowID")
	wantEq(t, rows[0].FirstCallModel, synthCodeFlashNext, "delayed insert + immediate outcome preserved first_call_model")
	wantEq(t, rows[0].FirstCallBucket, synthBucketFlashNext, "delayed insert + immediate outcome preserved first_call_bucket")
	wantEq(t, rows[0].OutcomeStatus, "accepted", "FIFO outcome updates applied in submission order")

	// Verify per-decision queue map cleaned up with zero leaks.
	routeTraceMu.Lock()
	leaked := 0
	for k := range routeTraceQueues {
		if k.mgr == h.mgr {
			leaked++
		}
	}
	routeTraceMu.Unlock()
	wantEq(t, leaked, 0, "no leaked per-decision queue entries after flush")

	// Late update after the queue was drained and cleaned up must still apply cleanly.
	h.mgr.UpdateRouteTraceOutcomeAsync(slowID, "", "", "finalized")
	noErr(t, h.mgr.FlushRouteTraces(ctx), "FlushRouteTraces(post-drain)")
	rows, err = st.ListRouteTraces(ctx, decisions.RouteTraceFilter{DecisionID: slowID})
	noErr(t, err, "ListRouteTraces(slowID post-drain)")
	wantEq(t, len(rows), 1, "post-drain row count")
	wantEq(t, rows[0].FirstCallModel, synthCodeFlashNext, "post-drain preserved first_call_model")
	wantEq(t, rows[0].OutcomeStatus, "finalized", "post-drain outcome updated")
	wantTrue(t, math.Abs(float64(st.QuotaTelemetryStoreStats().WriteErrors)) == 0, "zero write errors")
}

func TestRouteTrace_Phase2WindowPolicyFlagsAndAAParity(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 22, 18, 0, 0, 0, time.UTC)
	models := makeFullCascadeTestCatalog(now)
	setBucketQuota(models, synthBucketFlashNext, 85.0, now.Add(90*time.Minute))
	setBucketQuota(models, synthBucketProNext, 90.0, now.Add(10*time.Hour))
	bc := newBucketCtrlAt(now, models)

	t.Setenv(placement.EnvPhase2WindowPolicyMode, placement.Phase2WindowModeAA)
	t.Setenv(placement.EnvPhase2WindowCanaryPct, "50")

	elig, rej, buckets := BuildRouteCandidatesAndBuckets(models, bc, CongestionSnapshot{}, CascadeRequest{
		Requested: "auto:standard", Role: RoleWorker, CostTier: CostTierStandard, Now: now,
	}, nil, 2, false, 2, now)
	flags := CollectAllowlistedRouteFlags(TaperModeOff, AnnealingModeBalanced, false, false, false, false, false)
	wantEq(t, flags.Phase2WindowMode, placement.Phase2WindowModeAA, "Phase2WindowMode")
	wantEq(t, flags.Phase2CanaryPct, 50, "Phase2CanaryPct")
	wantTrue(t, flags.ShadowWindowPolicy, "ShadowWindowPolicy true under mode=aa")

	ctx := context.Background()
	st, err := decisions.OpenStore(filepath.Join(t.TempDir(), "rt_p2_flags.sqlite"))
	noErr(t, err, "OpenStore")
	t.Cleanup(func() { _ = st.Close() })

	decID := RecordRouteDecisionSnapshotToStore(ctx, st, RouteDecisionSnapshot{
		CreatedAt:          now,
		EligibleCandidates: elig,
		RejectedCandidates: rej,
		Buckets:            buckets,
		SwarmID:            "swm-p2-rt",
		EntryPoint:         RouteEntryDAGNode,
		Role:               RoleWorker,
		DeclaredCostTier:   CostTierStandard,
		EffectiveCostTier:  CostTierStandard,
		BaselineModel:      synthCodeProNext,
		BaselineBucket:     synthBucketProNext,
		BaselineOperator:   "primary",
		EffectiveRankFloor: 2,
		RankFloorReason:    "cost_tier:standard",
		ResolvedFlags:      flags,
		Queue:              RouteQueueBreakdown{Ready: 1},
	})
	wantTrue(t, decID != "", "expected decision ID")
	rows, err := st.ListRouteTraces(ctx, decisions.RouteTraceFilter{DecisionID: decID})
	noErr(t, err, "ListRouteTraces")
	wantEq(t, len(rows), 1, "expected 1 persisted row")
	wantTrue(t, rows[0].FlagActuallyRead && rows[0].Provisional, "taskless mode=aa must record flag_actually_read=true & provisional=true")
	wantEq(t, rows[0].ExperimentID, placement.DefaultPhase2WindowExposureExperimentID, "ExperimentID")
}
