package swarm

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

func findPhase2TaskForArm(t *testing.T, cfg placement.Phase2WindowPolicyConfig, rootSwarmID, prefix, wantArm string) string {
	t.Helper()
	for i := 0; i < 500; i++ {
		cand := fmt.Sprintf("%s_%d", prefix, i)
		if cfg.AssignArm(rootSwarmID, cand).Arm == wantArm {
			return cand
		}
	}
	t.Fatalf("failed to find %s arm for rootSwarmID=%q prefix=%q", wantArm, rootSwarmID, prefix)
	return ""
}

func makePhase2SurplusCatalog(now time.Time, flashPct float64, flashResetIn time.Duration, proPct float64, proResetIn time.Duration) []lsclient.ModelInfo {
	models := makeFullCascadeTestCatalog(now)
	far := now.Add(16 * time.Hour)
	setBucketQuota(models, synthBucketLite, 3.0, far)
	setBucketQuota(models, synthBucketAlpha, 25.0, far)
	setBucketQuota(models, synthBucketBetaWTU, 20.0, far)
	setBucketQuota(models, synthBucket3P, 70.0, far)
	setBucketQuota(models, synthBucketFlashNext, flashPct, now.Add(flashResetIn))
	setBucketQuota(models, synthBucketProNext, proPct, now.Add(proResetIn))
	return models
}

func decodeRouteResolvedFlags(t *testing.T, raw string) RouteResolvedFlags {
	t.Helper()
	var out RouteResolvedFlags
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		t.Fatalf("unmarshal resolved_flags_json %q: %v", raw, err)
	}
	return out
}

func TestPhase2_StructLayout(t *testing.T) {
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
		reflect.TypeOf(Phase2WindowExposure{}),
		reflect.TypeOf(phase2CascadeTaskContext{}),
		reflect.TypeOf(RouteResolvedFlags{}),
		reflect.TypeOf(CascadeRequest{}),
		reflect.TypeOf(TaskStartComplexity{}),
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

func TestPhase2_ModeOffBaselineParityAndZeroExperimentMutation(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	h, _, _ := newTaperTestHarness(t, nil)

	liveExperiments := []string{
		"3p_pace_envelope",
		"gemini_call_balance",
		"wtu_verifier_rotate_2",
		"3p_verifier_tiering",
		"dual_google_verify_std",
		"flash_precheck_witness",
		"fari_candidate_telemetry",
	}

	snapshotExperimentStates := func(unitKey string) map[string]bool {
		out := make(map[string]bool, len(liveExperiments))
		for _, id := range liveExperiments {
			on, _ := h.mgr.IsExperimentEnabledFast(id, unitKey)
			out[id] = on
		}
		return out
	}

	t.Setenv(placement.EnvPhase2WindowPolicyMode, "")
	t.Setenv(placement.EnvPhase2WindowCanaryPct, "")
	baselineExp := snapshotExperimentStates("swm-exp-check:task-1")

	now := time.Date(2026, 12, 22, 18, 0, 0, 0, time.UTC)
	models := makePhase2SurplusCatalog(now, 85.0, 90*time.Minute, 90.0, 10*time.Hour)
	req := CascadeRequest{
		Requested:      "auto",
		IsAuto:         true,
		Role:           RoleWorker,
		CostTier:       CostTierStandard,
		SwarmID:        "swm-p2-off",
		TaskName:       "task-1",
		OwnedPaths:     []string{"internal/a/a.go", "internal/b/b.go", "internal/c/c.go"},
		TaskPurpose:    "Adjust standard handler logic",
		WorkerWidth:    2,
		AllowSpillover: true,
		Now:            now,
	}
	baseDec, err := ResolveModelWithCascadeFromModels(models, req)
	noErr(t, err, "baseline off cascade")

	for _, mode := range []string{"off", "invalid_bogus_mode"} {
		t.Setenv(placement.EnvPhase2WindowPolicyMode, mode)
		exp := h.mgr.ResolvePhase2Exposure("swm-p2-off", "task-1")
		wantEq(t, exp.Mode, placement.Phase2WindowModeOff, "mode "+mode)
		wantTrue(t, !exp.Active && !exp.FlagActuallyRead, "mode=%q must stay inactive", mode)
		wantEq(t, exp.Arm, "", "inactive mode arm must be empty")

		gotDec, dErr := ResolveModelWithCascadeFromModels(models, req)
		noErr(t, dErr, "cascade "+mode)
		wantEq(t, gotDec.Resolved.Enum, baseDec.Resolved.Enum, "enum parity "+mode)
		wantEq(t, gotDec.Operator, baseDec.Operator, "operator parity "+mode)
	}

	for _, mode := range []string{placement.Phase2WindowModeAA, placement.Phase2WindowModeCanary} {
		t.Setenv(placement.EnvPhase2WindowPolicyMode, mode)
		t.Setenv(placement.EnvPhase2WindowCanaryPct, "50")
		after := snapshotExperimentStates("swm-exp-check:task-1")
		for _, id := range liveExperiments {
			wantEq(t, after[id], baselineExp[id], fmt.Sprintf("live experiment %s mutated under phase2 mode=%s", id, mode))
		}
	}
}

func TestPhase2_StickyAssignmentAndChildRootSwarm(t *testing.T) {
	h, _, _ := newTaperTestHarness(t, nil)
	t.Setenv(placement.EnvPhase2WindowPolicyMode, placement.Phase2WindowModeAA)
	t.Setenv(placement.EnvPhase2WindowCanaryPct, "50")

	root := h.initSwarm("conv-p2-root", "Root Swarm", "Root swarm goal", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
	})
	root.task("parent_t", "Parent task for child swarm")
	wParent := spawnTaperable(root, "w-parent", "flash-next")
	root.claim("parent_t", wParent.Name)

	childRes, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		CoordinatorConvID: wParent.ConversationID,
		Title:             "Child Swarm",
		GoalPurpose:       "Child swarm inherits rootSwarmID",
		ParentSwarmID:     root.id,
		ParentTaskName:    "parent_t",
		AutoDispatch:      boolPtr(false),
	})
	noErr(t, err, "InitSwarm child")

	childLS, lErr := h.mgr.getLive(childRes.SwarmID)
	noErr(t, lErr, "getLive child")
	wantTrue(t, childLS != nil, "child swarm lookup")
	childLS.mu.RLock()
	resolvedRoot := resolveRootSwarmIDLocked(childLS)
	childLS.mu.RUnlock()
	wantEq(t, resolvedRoot, root.id, "child swarm must resolve rootSwarmID to parent root")

	cfg := placement.LoadPhase2WindowPolicyConfig()
	expRoot := h.mgr.ResolvePhase2Exposure(root.id, "sticky_task")
	expChild := h.mgr.ResolvePhase2Exposure(resolvedRoot, "sticky_task")
	wantEq(t, expChild.Arm, expRoot.Arm, "child and root must receive identical sticky arm")
	wantEq(t, expRoot.StickyKey, root.id+":sticky_task", "sticky key must be rootSwarmID:taskName")
	wantTrue(t, !expRoot.Provisional && expRoot.FlagActuallyRead, "task-bound exposure is non-provisional")

	// Simulate changing CanaryPct after assignment: sticky assignment stays pinned for the same expID + stickyKey.
	expectedArm := cfg.AssignArm(root.id, "sticky_task").Arm
	t.Setenv(placement.EnvPhase2WindowCanaryPct, "1")
	expRetry := h.mgr.ResolvePhase2Exposure(root.id, "sticky_task")
	wantEq(t, expRetry.Arm, expectedArm, "sticky arm must persist across retries/rework")

	// Taskless assignment must mark provisional=true and still stick by rootSwarmID.
	t.Setenv(placement.EnvPhase2WindowCanaryPct, "50")
	expTaskless := h.mgr.ResolvePhase2Exposure(root.id, "")
	wantTrue(t, expTaskless.Provisional && expTaskless.FlagActuallyRead, "taskless exposure must set provisional=true")
	wantEq(t, expTaskless.StickyKey, root.id, "taskless sticky key must use rootSwarmID")
}

func TestPhase2_E0UniformExposureAndAAParityAcrossAll7EntryPoints(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv("NECTERE_TEST_SECRET_TOKEN", "tok_p2_secret_never_leak")

	runMode := func(mode, pct string) (map[string][]decisions.RouteTrace, string, string, string) {
		t.Helper()
		t.Setenv(placement.EnvPhase2WindowPolicyMode, mode)
		t.Setenv(placement.EnvPhase2WindowCanaryPct, pct)

		ctx := context.Background()
		st, err := decisions.OpenStore(filepath.Join(t.TempDir(), "p2_e0.sqlite"))
		noErr(t, err, "OpenStore")
		t.Cleanup(func() { _ = st.Close() })

		tr := &taperTestTransport{
			handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
				if hook == decisions.HookTaskStartRouter {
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
		catalog := makePhase2SurplusCatalog(now, 88.0, 2*time.Hour, 90.0, 10*time.Hour)
		tls.setModels(catalog)

		f := h.initSwarm("conv-p2-e0", "Phase 2 E0 Parity", "SECRET_GOAL_P2 verify uniform A/A exposure", func(r *InitSwarmRequest) {
			r.AutoSettle = false
			r.AutoDispatch = boolPtr(false)
			r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
				p.Mode = TaperModeActive
				p.TreatmentPct = 100
				p.StartRoutingEnabled = true
			})
		})

		aaCfg := placement.Phase2WindowPolicyConfig{
			Mode:         placement.Phase2WindowModeAA,
			ExperimentID: placement.DefaultPhase2WindowExposureExperimentID,
			CanaryPct:    50,
		}
		ctrlTask := findPhase2TaskForArm(t, aaCfg, f.id, "t_e0_ctrl", placement.Phase2WindowArmControl)
		treatTask := findPhase2TaskForArm(t, aaCfg, f.id, "t_e0_treat", placement.Phase2WindowArmTreatment)
		boundSpawnTask := findPhase2TaskForArm(t, aaCfg, f.id, "t_e0_spawn", placement.Phase2WindowArmTreatment)
		nextCtrlTask := findPhase2TaskForArm(t, aaCfg, f.id, "t_e0_next", placement.Phase2WindowArmControl)
		autoTreatTask := findPhase2TaskForArm(t, aaCfg, f.id, "t_e0_auto", placement.Phase2WindowArmTreatment)

		// 1. spawn (taskless provisional + task-bound non-provisional)
		w1 := spawnTaperable(f, "w-e0-taskless", "flash-next")
		spawnParked(f, "v-e0", RoleVerifier, "opus-high")

		for idx, tn := range []string{ctrlTask, treatTask, boundSpawnTask, nextCtrlTask, autoTreatTask} {
			name := tn
			suffix := fmt.Sprintf("%d", idx)
			f.task(name, "SECRET_PROMPT_P2 update module docs and helpers", func(r *CreateTaskRequest) {
				r.CostTier = CostTierStandard
				r.OwnedPaths = []string{
					"internal/secret_p2_a_" + suffix + "/a.go",
					"internal/secret_p2_b_" + suffix + "/b.go",
					"internal/secret_p2_c_" + suffix + "/c.go",
				}
			})
		}

		// 1b. spawn task-bound
		_ = f.spawn("w-e0-bound", RoleWorker, "flash-next", func(r *SpawnMemberRequest) {
			r.TaskName = boundSpawnTask
		})

		// 2. prepared_start + 3. explicit_claim (control vs treatment)
		_, err = h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, ctrlTask, w1.Name)
		noErr(t, err, "EvaluateTaskStart ctrlTask")
		f.claim(ctrlTask, w1.Name)

		wTreat := spawnTaperable(f, "w-e0-treat", "flash-next")
		_, err = h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, treatTask, wTreat.Name)
		noErr(t, err, "EvaluateTaskStart treatTask")
		f.claim(treatTask, wTreat.Name)

		// 4. next_ready
		wNext := f.spawn("w-e0-next", RoleWorker, "flash-next", func(r *SpawnMemberRequest) { r.StartParked = true })
		nextRes, err := h.mgr.ClaimNextReady(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: wNext.ConversationID,
			Assignee:     wNext.Name,
		})
		noErr(t, err, "ClaimNextReady")
		wantTrue(t, nextRes.Claimed && nextRes.Task != nil, "expected next_ready claim")

		// 5. auto_dispatch
		wAuto := f.spawn("w-e0-auto", RoleWorker, "flash-next", func(r *SpawnMemberRequest) { r.StartParked = true })
		ls := f.live()
		ls.mu.Lock()
		_ = h.mgr.autoDispatchUnlockedLocked(ls, true)
		ls.mu.Unlock()

		// 6. recovery
		lowModels := makePhase2SurplusCatalog(now, 1.0, 2*time.Hour, 85.0, 10*time.Hour)
		h.mgr.bucketCtrl.UpdateFromModels(lowModels)
		ls.mu.Lock()
		_, _ = h.mgr.tryCascadeMemberModelLocked(ls, ls.aggregate.Member(wAuto.Name), autoTreatTask, lowModels)
		ls.mu.Unlock()

		// 7. dag_node
		dagElig, dagRej, dagBuckets := BuildRouteCandidatesAndBuckets(catalog, h.mgr.bucketCtrl, CongestionSnapshot{}, CascadeRequest{
			Requested: "auto:standard", Role: RoleWorker, CostTier: CostTierStandard, Now: now,
		}, nil, 2, false, 2, now)
		dagDecID := RecordRouteDecisionSnapshotToStore(ctx, st, RouteDecisionSnapshot{
			CreatedAt:          now,
			EligibleCandidates: dagElig,
			RejectedCandidates: dagRej,
			Buckets:            dagBuckets,
			SwarmID:            f.id,
			EntryPoint:         RouteEntryDAGNode,
			Role:               RoleWorker,
			DeclaredCostTier:   CostTierStandard,
			EffectiveCostTier:  CostTierStandard,
			PreArbiterProfile:  "fast_standard",
			PostArbiterProfile: "fast_standard",
			PostRuleProfile:    "fast_standard",
			EffectiveRankFloor: 2,
			RankFloorReason:    "cost_tier:standard",
			CurrentModel:       "auto:standard",
			BaselineModel:      synthCodeFlashNext,
			BaselineBucket:     synthBucketFlashNext,
			BaselineOperator:   "primary",
			ResolvedFlags:      CollectAllowlistedRouteFlags("", "", ShadowWindowPolicyEnabled(), false, false, false, false),
			Generation:         1,
			MemberRank:         2,
		})
		wantTrue(t, dagDecID != "", "dag_node trace id")

		noErr(t, h.mgr.FlushRouteTraces(ctx), "FlushRouteTraces")
		rows, err := st.ListRouteTraces(ctx, decisions.RouteTraceFilter{Limit: 100})
		noErr(t, err, "ListRouteTraces")

		byEntry := make(map[string][]decisions.RouteTrace)
		for _, r := range rows {
			byEntry[r.EntryPoint] = append(byEntry[r.EntryPoint], r)
			blob, _ := json.Marshal(r)
			s := string(blob)
			for _, forbidden := range []string{"SECRET_GOAL_P2", "SECRET_PROMPT_P2", "secret_p2_a", "tok_p2_secret_never_leak"} {
				if strings.Contains(s, forbidden) {
					t.Fatalf("RouteTrace leaked %q: %s", forbidden, s)
				}
			}
		}
		return byEntry, f.id, ctrlTask, treatTask
	}

	offTraces, _, _, _ := runMode(placement.Phase2WindowModeOff, "0")
	aaTraces, swarmID, ctrlTask, treatTask := runMode(placement.Phase2WindowModeAA, "50")

	allEntries := []string{
		RouteEntrySpawn,
		RouteEntryPreparedStart,
		RouteEntryExplicitClaim,
		RouteEntryNextReady,
		RouteEntryAutoDispatch,
		RouteEntryRecovery,
		RouteEntryDAGNode,
	}
	for _, ep := range allEntries {
		rows := aaTraces[ep]
		wantTrue(t, len(rows) > 0, "missing E0 trace for entry_point=%s", ep)
		for _, r := range rows {
			wantTrue(t, r.FlagActuallyRead, "entry %s must set flag_actually_read=true under mode=aa", ep)
			wantEq(t, r.ExperimentID, placement.DefaultPhase2WindowExposureExperimentID, "entry %s experiment_id", ep)
			wantTrue(t, r.AssignedArm == placement.Phase2WindowArmControl || r.AssignedArm == placement.Phase2WindowArmTreatment,
				"entry %s invalid arm %q", ep, r.AssignedArm)
			wantEq(t, r.Provisional, r.TaskName == "", "entry %s provisional mismatch (task=%q)", ep, r.TaskName)

			rf := decodeRouteResolvedFlags(t, r.ResolvedFlagsJSON)
			wantEq(t, rf.Phase2WindowMode, placement.Phase2WindowModeAA, "entry %s resolved flag mode", ep)
			wantEq(t, rf.Phase2CanaryPct, 50, "entry %s resolved flag canary pct", ep)
			wantEq(t, rf.Phase2ExperimentID, placement.DefaultPhase2WindowExposureExperimentID, "entry %s resolved exp_id", ep)
			wantEq(t, rf.Phase2AssignedArm, r.AssignedArm, "entry %s resolved arm", ep)
			wantTrue(t, rf.ShadowWindowPolicy, "entry %s shadow_window_policy must be true under mode=aa", ep)
			wantTrue(t, !rf.Phase2E1ReliefGranted, "entry %s E1 must never fire in mode=aa", ep)
		}
	}

	// Verify 100% live A/A parity between control, treatment, and mode=off across matching entry points!
	findByMemberTask := func(rows []decisions.RouteTrace, member string) decisions.RouteTrace {
		for _, r := range rows {
			if r.MemberName == member {
				return r
			}
		}
		t.Fatalf("missing row for member=%s in %+v", member, rows)
		return decisions.RouteTrace{}
	}
	ctrlPrep := findByMemberTask(aaTraces[RouteEntryPreparedStart], "w-e0-taskless")
	treatPrep := findByMemberTask(aaTraces[RouteEntryPreparedStart], "w-e0-treat")
	wantEq(t, ctrlPrep.AssignedArm, placement.Phase2WindowArmControl, "ctrl task arm")
	wantEq(t, treatPrep.AssignedArm, placement.Phase2WindowArmTreatment, "treat task arm")
	wantEq(t, ctrlPrep.BaselineModel, treatPrep.BaselineModel, "A/A parity prepared_start model "+swarmID)
	wantEq(t, ctrlPrep.EffectiveRankFloor, treatPrep.EffectiveRankFloor, "A/A parity prepared_start floor")
	wantEq(t, ctrlPrep.RankFloorReason, treatPrep.RankFloorReason, "A/A parity prepared_start reason")

	ctrlClaim := findByMemberTask(aaTraces[RouteEntryExplicitClaim], "w-e0-taskless")
	treatClaim := findByMemberTask(aaTraces[RouteEntryExplicitClaim], "w-e0-treat")
	wantEq(t, ctrlClaim.BaselineModel, treatClaim.BaselineModel, "A/A parity explicit_claim model "+ctrlTask+"/"+treatTask)
	wantEq(t, ctrlClaim.EffectiveRankFloor, treatClaim.EffectiveRankFloor, "A/A parity explicit_claim floor")

	for _, ep := range allEntries {
		wantEq(t, len(aaTraces[ep]), len(offTraces[ep]), "trace count parity for "+ep)
		wantEq(t, aaTraces[ep][0].BaselineModel, offTraces[ep][0].BaselineModel, "off vs aa baseline model parity for "+ep)
		wantEq(t, aaTraces[ep][0].BaselineBucket, offTraces[ep][0].BaselineBucket, "off vs aa baseline bucket parity for "+ep)
	}
}

func TestPhase2_E1StartRouterRetentionAndSafetyRejections(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	t.Setenv(placement.EnvPhase2WindowPolicyMode, placement.Phase2WindowModeCanary)
	t.Setenv(placement.EnvPhase2WindowCanaryPct, "50")

	ctx := context.Background()
	st, err := decisions.OpenStore(filepath.Join(t.TempDir(), "p2_e1_start.sqlite"))
	noErr(t, err, "OpenStore")
	t.Cleanup(func() { _ = st.Close() })

	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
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
	// Active-hours Flash Next surplus (92%, 90m left), Pro Next NOT near reset (80%, 10h left).
	tls.setModels(makePhase2SurplusCatalog(now, 92.0, 90*time.Minute, 80.0, 10*time.Hour))

	f := h.initSwarm("conv-p2-e1-start", "Phase 2 E1 Start", "Verify E1 start retention and safety guards", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})

	cfg := placement.LoadPhase2WindowPolicyConfig()
	ctrlTask := findPhase2TaskForArm(t, cfg, f.id, "t_e1_ctrl", placement.Phase2WindowArmControl)
	treatTask := findPhase2TaskForArm(t, cfg, f.id, "t_e1_treat", placement.Phase2WindowArmTreatment)
	techTask := findPhase2TaskForArm(t, cfg, f.id, "t_e1_tech", placement.Phase2WindowArmTreatment)
	ddpTask := findPhase2TaskForArm(t, cfg, f.id, "t_e1_ddp", placement.Phase2WindowArmTreatment)
	complexTask := findPhase2TaskForArm(t, cfg, f.id, "t_e1_cplx", placement.Phase2WindowArmTreatment)
	wideTask := findPhase2TaskForArm(t, cfg, f.id, "t_e1_wide", placement.Phase2WindowArmTreatment)
	cutTask := findPhase2TaskForArm(t, cfg, f.id, "t_e1_cut", placement.Phase2WindowArmTreatment)
	reworkTask := findPhase2TaskForArm(t, cfg, f.id, "t_e1_rwk", placement.Phase2WindowArmTreatment)

	stdOwned4 := []string{"internal/a/f1.go", "internal/a/f2.go", "internal/b/f3.go", "internal/c/f4.go"}
	f.task(treatTask, "Clean standard handler update across three packages", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = stdOwned4
	})
	f.task(ctrlTask, "Clean standard handler update across three packages", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = stdOwned4
	})
	f.task(techTask, "Fix SQLite WAL transaction deadlock across stores", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = stdOwned4
	})
	f.task(ddpTask, "Standard task with difficulty prior", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = stdOwned4
	})
	lsDDP := f.live()
	lsDDP.aggregate.SetTaskGraphDifficultyPrior(ddpTask, 1, now)
	f.task(complexTask, "Declared complex standard-path task", func(r *CreateTaskRequest) {
		r.CostTier = CostTierComplex
		r.OwnedPaths = stdOwned4
	})
	f.task(wideTask, "Too many owned files for E1", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"a/1.go", "b/2.go", "c/3.go", "d/4.go", "e/5.go", "f/6.go", "g/7.go"}
	})
	f.task(cutTask, "Bottleneck articulation task", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = stdOwned4
	})
	for i := 1; i <= 3; i++ {
		f.task(fmt.Sprintf("t_cut_dep_%d", i), "Downstream task", func(r *CreateTaskRequest) {
			r.DependsOn = []PendingTaskDep{{TaskName: cutTask}}
		})
	}
	f.task(reworkTask, "Rework generation task", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = stdOwned4
	})

	w := spawnTaperable(f, "w-e1", "flash-next")

	// Control arm: complexity elevates flash-next -> pro-next.
	prepCtrl, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, ctrlTask, w.Name)
	noErr(t, err, "EvaluateTaskStart ctrl")
	wantTrue(t, prepCtrl != nil && prepCtrl.ShouldSwitch && prepCtrl.Target.Enum == synthCodeProNext,
		"control arm must preserve complexity step-up to pro-next, got %+v", prepCtrl)

	// Treatment arm (eligible): retains fast_standard (flash-next) without stepping up to pro-next.
	prepTreat, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, treatTask, w.Name)
	noErr(t, err, "EvaluateTaskStart treat")
	wantTrue(t, prepTreat != nil && !prepTreat.ShouldSwitch && prepTreat.StartProfile == "fast_standard",
		"treatment arm must retain fast_standard, got %+v", prepTreat)

	// Negative safety cases on treatment arm MUST step up to pro-next!
	for _, tc := range []struct {
		name string
		task string
	}{
		{"tech_signal_matches", techTask},
		{"ddp_ge_1", ddpTask},
		{"declared_complex", complexTask},
		{"owned_gt_6", wideTask},
		{"critical_cut_vertex", cutTask},
	} {
		prepNeg, nErr := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, tc.task, w.Name)
		noErr(t, nErr, "EvaluateTaskStart "+tc.name)
		wantTrue(t, prepNeg != nil && prepNeg.ShouldSwitch && prepNeg.Target.Enum == synthCodeProNext,
			"%s must block E1 and step up to pro-next, got %+v", tc.name, prepNeg)
	}

	// Rework (Generation=2 / AnnealBlockedGen): real report + blocking dissent + reject/reclaim sets Generation=2 & AnnealBlockedGen=2 -> block E1!
	spawnParked(f, "v-e1", RoleVerifier, "opus-high")
	wRwk := spawnTaperable(f, "w-e1-rwk", "flash-next")
	f.claim(reworkTask, wRwk.Name)
	f.report(wRwk.Name, reworkTask, "gen1 draft")
	f.review("v-e1", reworkTask, true, "rework triggers gen=2")
	f.resolve(reworkTask, "reject", "rework triggers gen=2", func(r *ResolveTaskRequest) {
		r.AutoReclaim = true
	})
	wantEq(t, f.state().Tasks[reworkTask].Generation, uint64(2), "reworkTask must advance to gen 2 on reclaim")
	wantTrue(t, f.state().Members[wRwk.Name].AnnealBlockedGen >= 2, "wRwk must record AnnealBlockedGen >= 2")

	// With AnnealBlockedGen=2, EvaluateTaskStart on an unclaimed treatment task must also treat it as rework and block E1!
	rwkBlockedTask := findPhase2TaskForArm(t, cfg, f.id, "t_e1_rwk_blk", placement.Phase2WindowArmTreatment)
	f.task(rwkBlockedTask, "Clean standard handler update across three packages", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = []string{"internal/rwk_a/1.go", "internal/rwk_b/2.go", "internal/rwk_c/3.go", "internal/rwk_d/4.go"}
	})
	lsRwk := f.live()
	lsRwk.mu.Lock()
	mutateMemberForTest(lsRwk, wRwk.Name, func(rm *MemberRecord) {
		rm.ModelRequested = "flash-next"
		rm.ModelEnum = synthCodeFlashNext
		rm.ModelLabel = "Gemini Flash Next"
		rm.BucketID = synthBucketFlashNext
	})
	lsRwk.mu.Unlock()
	prepRwk, rErr := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, rwkBlockedTask, wRwk.Name)
	noErr(t, rErr, "EvaluateTaskStart rework")
	wantTrue(t, prepRwk != nil && prepRwk.ShouldSwitch && prepRwk.Target.Enum == synthCodeProNext,
		"rework/AnnealBlockedGen must block E1 and keep rank>=3, got %+v", prepRwk)

	// Pro Next near reset (2h <= 3h): block E1!
	nearModels := makePhase2SurplusCatalog(now, 92.0, 90*time.Minute, 85.0, 2*time.Hour)
	tls.setModels(nearModels)
	h.mgr.bucketCtrl.UpdateFromModels(nearModels)
	nearResetTask := findPhase2TaskForArm(t, cfg, f.id, "t_e1_pro_near", placement.Phase2WindowArmTreatment)
	f.task(nearResetTask, "Standard handler update when pro near reset", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = stdOwned4
	})
	prepNear, nrErr := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, nearResetTask, w.Name)
	noErr(t, nrErr, "EvaluateTaskStart nearReset")
	wantTrue(t, prepNear != nil && prepNear.ShouldSwitch && prepNear.Target.Enum == synthCodeProNext,
		"Pro Next near reset must block E1 and step up to pro-next, got %+v", prepNear)

	noErr(t, h.mgr.FlushRouteTraces(ctx), "FlushRouteTraces")
	rows, err := st.ListRouteTraces(ctx, decisions.RouteTraceFilter{EntryPoint: RouteEntryPreparedStart, Limit: 50})
	noErr(t, err, "ListRouteTraces prepared_start")
	foundTreat := false
	for _, r := range rows {
		if r.TaskName == treatTask {
			foundTreat = true
			wantEq(t, r.RankFloorReason, placement.Phase2E1RankFloorReason, "treatment rank_floor_reason")
			wantEq(t, r.EffectiveRankFloor, 2, "treatment effective_rank_floor")
			wantEq(t, r.PostRuleProfile, "fast_standard", "treatment post_rule_profile")
			wantEq(t, r.ExperimentID, placement.DefaultPhase2FlashNextLiftExperimentID, "treatment experiment_id")
			wantEq(t, r.AssignedArm, placement.Phase2WindowArmTreatment, "treatment assigned_arm")
			wantTrue(t, decodeRouteResolvedFlags(t, r.ResolvedFlagsJSON).Phase2E1ReliefGranted, "resolved flags e1_granted")
		} else if r.TaskName == techTask || r.TaskName == nearResetTask {
			wantTrue(t, !decodeRouteResolvedFlags(t, r.ResolvedFlagsJSON).Phase2E1ReliefGranted, "blocked task must not report e1 granted")
		}
	}
	wantTrue(t, foundTreat, "expected prepared_start trace for %s", treatTask)
}

func TestPhase2_E1CostCascadeStep7AndInstantRollback(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Date(2026, 12, 22, 18, 0, 0, 0, time.UTC)

	// Flash Next 85% (90m left, huge stranded surplus) vs Pro Next 90% (10h left):
	// Notice Flash Next % <= Pro Next % so Step 7 Guard 2 normally vetoes downgrade without E1!
	models := makePhase2SurplusCatalog(now, 85.0, 90*time.Minute, 90.0, 10*time.Hour)
	bc := newBucketCtrlAt(now, models)

	baseReq := CascadeRequest{
		Requested:        "auto",
		IsAuto:           true,
		Role:             RoleWorker,
		CostTier:         CostTierStandard,
		DeclaredCostTier: CostTierStandard,
		SwarmID:          "swm-p2-casc",
		TaskName:         "task-eligible",
		StartV2Profile:   "fast_standard",
		OwnedPaths:       []string{"a/1.go", "b/2.go", "c/3.go", "d/4.go"},
		DistinctPkgs:     4,
		Generation:       1,
		WorkerWidth:      2,
		AllowSpillover:   true,
		Buckets:          bc,
		Now:              now,
	}

	// Off, AA, and Canary control must keep Pro Next.
	t.Setenv(placement.EnvPhase2WindowPolicyMode, placement.Phase2WindowModeOff)
	decOff, err := ResolveModelWithCascadeFromModels(models, baseReq)
	noErr(t, err, "cascade off")
	wantEq(t, decOff.Resolved.Enum, synthCodeProNext, "mode=off keeps pro-next")

	t.Setenv(placement.EnvPhase2WindowPolicyMode, placement.Phase2WindowModeAA)
	t.Setenv(placement.EnvPhase2WindowCanaryPct, "50")
	reqAA := baseReq
	reqAA.Phase2Arm = placement.Phase2WindowArmTreatment
	decAA, err := ResolveModelWithCascadeFromModels(models, reqAA)
	noErr(t, err, "cascade aa")
	wantEq(t, decAA.Resolved.Enum, synthCodeProNext, "mode=aa never actuates E1")

	t.Setenv(placement.EnvPhase2WindowPolicyMode, placement.Phase2WindowModeCanary)
	t.Setenv(placement.EnvPhase2WindowCanaryPct, "50")
	reqCtrl := baseReq
	reqCtrl.Phase2Arm = placement.Phase2WindowArmControl
	decCtrl, err := ResolveModelWithCascadeFromModels(models, reqCtrl)
	noErr(t, err, "cascade canary control")
	wantEq(t, decCtrl.Resolved.Enum, synthCodeProNext, "canary control keeps pro-next")

	// Canary treatment grants E1 and bypasses Guard 2 % veto -> promotes Flash Next.
	reqTreat := baseReq
	reqTreat.Phase2Arm = placement.Phase2WindowArmTreatment
	decTreat, err := ResolveModelWithCascadeFromModels(models, reqTreat)
	noErr(t, err, "cascade canary treatment")
	wantEq(t, decTreat.Resolved.Enum, synthCodeFlashNext, "canary treatment promotes flash-next")
	wantEq(t, decTreat.Operator, "phase2_e1_flash_surplus", "canary treatment operator")

	// Negative Step 7 safety cases even under treatment arm:
	for _, tc := range []struct {
		name string
		mod  func(*CascadeRequest)
	}{
		{"mid_task_taper", func(r *CascadeRequest) { r.MidTaskTaper = true; r.CurrentEnum = synthCodeProNext }},
		{"strict_pin", func(r *CascadeRequest) { r.StrictPin = true; r.Requested = "pro-next"; r.IsAuto = false }},
		{"rework", func(r *CascadeRequest) { r.IsRework = true }},
		{"gen_2", func(r *CascadeRequest) { r.Generation = 2 }},
		{"ddp_1", func(r *CascadeRequest) { r.GraphDifficultyPrior = 1 }},
		{"tech_signal", func(r *CascadeRequest) { r.TaskPurpose = "Fix SQLite mutex race" }},
		{"cut_vertex", func(r *CascadeRequest) { r.OnCriticalCutVertex = true }},
		{"declared_complex", func(r *CascadeRequest) { r.DeclaredCostTier = CostTierComplex; r.CostTier = CostTierComplex }},
		{"strict_cross_family_3p", func(r *CascadeRequest) { r.RequireStrictCrossFamily = true; r.CurrentEnum = synthCodeOpusHigh }},
	} {
		rCopy := reqTreat
		tc.mod(&rCopy)
		dec, cErr := ResolveModelWithCascadeFromModels(models, rCopy)
		noErr(t, cErr, "cascade neg "+tc.name)
		wantTrue(t, dec.Operator != "phase2_e1_flash_surplus", "%s must never grant E1 operator (got %+v)", tc.name, dec)
	}

	// Pro Next near reset (2h <= 3h) must veto E1 even under treatment!
	nearModels := makePhase2SurplusCatalog(now, 85.0, 90*time.Minute, 90.0, 2*time.Hour)
	nearBC := newBucketCtrlAt(now, nearModels)
	reqNear := reqTreat
	reqNear.Buckets = nearBC
	decNear, err := ResolveModelWithCascadeFromModels(nearModels, reqNear)
	noErr(t, err, "cascade pro near reset")
	wantEq(t, decNear.Resolved.Enum, synthCodeProNext, "pro near reset blocks E1")

	// Instant toggle-off rollback: prepare E1 prepared_start on pro-next -> flash-next, then flip to off.
	tr := &taperTestTransport{
		handler: func(hook string, _ decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
			if hook == decisions.HookTaskStartRouter {
				return makeStartRouterResp("fast_standard", 0.94, 1, 1.0)
			}
			return makeModelTaperResp("keep", 0.90, false, 1)
		},
	}
	h, tls, _ := newTaperTestHarness(t, tr)
	h.mgr.bucketCtrl.SetClockForTests(func() time.Time { return now })
	tls.setModels(models)
	f := h.initSwarm("conv-p2-rollback", "Rollback Swarm", "Verify instant rollback", func(r *InitSwarmRequest) {
		r.AutoSettle = false
		r.AutoDispatch = boolPtr(false)
		r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.TreatmentPct = 100
			p.StartRoutingEnabled = true
		})
	})
	cfg := placement.LoadPhase2WindowPolicyConfig()
	rbTask := findPhase2TaskForArm(t, cfg, f.id, "t_rb_treat", placement.Phase2WindowArmTreatment)
	f.task(rbTask, "Clean standard handler update across three packages", func(r *CreateTaskRequest) {
		r.CostTier = CostTierStandard
		r.OwnedPaths = baseReq.OwnedPaths
	})
	wPro := spawnTaperable(f, "w-rb", "pro-next")
	prepRB, err := h.mgr.dynamicModel.EvaluateTaskStart(h.ctx, f.id, rbTask, wPro.Name)
	noErr(t, err, "EvaluateTaskStart rollback")
	wantTrue(t, prepRB != nil && prepRB.ShouldSwitch && prepRB.Target.Enum == synthCodeFlashNext,
		"expected prepared switch pro-next -> flash-next under E1 treatment, got %+v", prepRB)

	ls := f.live()
	ls.mu.RLock()
	hasBefore := h.mgr.dynamicModel.hasApplicablePreparedStartLocked(ls, wPro.Name, rbTask, wPro.Name)
	ls.mu.RUnlock()
	wantTrue(t, hasBefore, "prepared E1 start should apply while mode=canary")

	// Toggle NECTERE_PHASE2_WINDOW_POLICY_MODE=off WITHOUT recreating manager, swarm, or worker!
	t.Setenv(placement.EnvPhase2WindowPolicyMode, placement.Phase2WindowModeOff)

	ls.mu.RLock()
	hasAfter := h.mgr.dynamicModel.hasApplicablePreparedStartLocked(ls, wPro.Name, rbTask, wPro.Name)
	ls.mu.RUnlock()
	wantTrue(t, !hasAfter, "prepared E1 start must immediately invalidate after mode=off rollback")

	decAfter, err := ResolveModelWithCascadeFromModels(models, reqTreat)
	noErr(t, err, "cascade after rollback")
	wantEq(t, decAfter.Resolved.Enum, synthCodeProNext, "instant rollback must restore baseline pro-next")
}
