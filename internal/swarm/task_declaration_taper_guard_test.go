package swarm

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

func TestCreateTasksBatch_CostRouterTaperGuard(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "0") // Exercise the transport backend.
	cases := []struct {
		name          string
		mode          string
		startRouting  bool
		wantCalls     int32
		wantTier      string
		wantHeuristic string
	}{
		{
			name:          "ab_with_start_routing_suppresses",
			mode:          TaperModeAB,
			startRouting:  true,
			wantCalls:     0,
			wantTier:      "",
			wantHeuristic: CostTierComplex,
		},
		{
			name:          "active_with_start_routing_suppresses",
			mode:          TaperModeActive,
			startRouting:  true,
			wantCalls:     0,
			wantTier:      "",
			wantHeuristic: CostTierComplex,
		},
		{
			name:          "shadow_with_start_routing_invokes",
			mode:          TaperModeShadow,
			startRouting:  true,
			wantCalls:     2,
			wantTier:      CostTierCritical,
			wantHeuristic: CostTierCritical,
		},
		{
			name:          "ab_without_start_routing_invokes",
			mode:          TaperModeAB,
			startRouting:  false,
			wantCalls:     2,
			wantTier:      CostTierCritical,
			wantHeuristic: CostTierCritical,
		},
	}

	for _, tc := range cases {
		t.Run("local_runner/"+tc.name, func(t *testing.T) {
			var calls atomic.Int32
			runner := newTestDecisionRunner(t, &mockDecisionTransport{
				fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
					calls.Add(1)
					return choiceResp("cost_tier", CostTierCritical, 0.92, nil), nil
				},
			}, func(cfg *decisions.Config) {
				cfg.ActiveHooksSet = true
				cfg.ActiveHooks = []string{decisions.HookCostRouter}
			})

			h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
			defer h.mgr.Close()
			h.mgr.SetDecisionsRunner(runner)

			pol := DefaultDynamicModelPolicy()
			pol.Mode = tc.mode
			pol.StartRoutingEnabled = tc.startRouting
			h.mgr.SetDynamicModelPolicy(&pol)

			f := h.initSwarm("conv-coord-"+tc.name, "Taper Guard "+tc.name, "Test cost_router taper guard")

			plain, err := h.mgr.CreateTask(CreateTaskRequest{
				SwarmID:      f.id,
				CallerConvID: f.coordConv,
				Name:         "t_plain",
				Purpose:      "Small helper update",
			})
			noErr(t, err, "CreateTask plain")
			wantEq(t, plain.CostTier, tc.wantTier, "plain task cost_tier")

			concurrent, err := h.mgr.CreateTasksBatch(f.id, f.coordConv, []CreateTaskRequest{
				{
					Name:       "t_race",
					Purpose:    "Fix race condition in scheduler",
					OwnedPaths: []string{"internal/swarm/**"},
				},
			})
			noErr(t, err, "CreateTasksBatch concurrent")
			wantEq(t, concurrent[0].CostTier, tc.wantHeuristic, "heuristic concurrency task cost_tier")
			wantEq(t, calls.Load(), tc.wantCalls, "local cost_router call count")
		})

		t.Run("remote_evaluator/"+tc.name, func(t *testing.T) {
			var calls atomic.Int32
			remoteEval := &mockRemoteDecisionEval{
				fn: func(ctx context.Context, peer string, spec decisions.PromptSpec, meta decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error) {
					calls.Add(1)
					resp := choiceResp("cost_tier", CostTierCritical, 0.90, nil)
					return decisions.SyncDecisionResult{
						Response:   resp,
						DecisionID: fmt.Sprintf("rem-%d", calls.Load()),
						UsedModel:  decisions.DefaultModel,
					}, "peer-remote", nil
				},
			}

			h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
			defer h.mgr.Close()
			h.mgr.SetRemoteDecisionEvaluator(remoteEval)

			pol := DefaultDynamicModelPolicy()
			pol.Mode = tc.mode
			pol.StartRoutingEnabled = tc.startRouting
			h.mgr.SetDynamicModelPolicy(&pol)

			f := h.initSwarm("conv-coord-rem-"+tc.name, "Taper Guard Remote "+tc.name, "Test remote cost_router taper guard")

			plain, err := h.mgr.CreateTask(CreateTaskRequest{
				SwarmID:      f.id,
				CallerConvID: f.coordConv,
				Name:         "t_plain",
				Purpose:      "Small helper update",
			})
			noErr(t, err, "CreateTask plain remote")
			wantEq(t, plain.CostTier, tc.wantTier, "plain task cost_tier remote")

			concurrent, err := h.mgr.CreateTasksBatch(f.id, f.coordConv, []CreateTaskRequest{
				{
					Name:       "t_race",
					Purpose:    "Fix race condition in scheduler",
					OwnedPaths: []string{"internal/swarm/**"},
				},
			})
			noErr(t, err, "CreateTasksBatch concurrent remote")
			wantEq(t, concurrent[0].CostTier, tc.wantHeuristic, "heuristic concurrency task cost_tier remote")
			wantEq(t, calls.Load(), tc.wantCalls, "remote cost_router call count")
		})
	}
}

func TestCreateTasksBatch_CostRouterTaperGuard_NoShadowSubmitWhenSuppressed(t *testing.T) {
	t.Setenv("NECTERE_COGITAMUS_COST_ROUTER", "0") // Exercise the transport backend.
	var calls atomic.Int32
	shadowOnlyRunner := newTestDecisionRunner(t, &mockDecisionTransport{
		fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			calls.Add(1)
			return choiceResp("cost_tier", CostTierCritical, 0.90, nil), nil
		},
	}, func(cfg *decisions.Config) {
		cfg.ActiveHooks = []string{decisions.HookDAGReflex}
		cfg.ActiveHooksSet = true
	})

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()
	h.mgr.SetDecisionsRunner(shadowOnlyRunner)

	pol := DefaultDynamicModelPolicy()
	pol.Mode = TaperModeAB
	pol.StartRoutingEnabled = true
	h.mgr.SetDynamicModelPolicy(&pol)

	f := h.initSwarm("conv-coord-shadow-sup", "Taper Guard No Shadow Submit", "Verify no shadow submit when taper suppressed")
	rec, err := h.mgr.CreateTask(CreateTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		Name:         "t_suppressed",
		Purpose:      "Refactor scheduler state machine",
	})
	noErr(t, err, "CreateTask shadow-only suppressed")
	wantEq(t, rec.CostTier, "", "no cost_tier override when suppressed")
	wantEq(t, calls.Load(), int32(0), "zero transport calls")
	wantEq(t, shadowOnlyRunner.Stats().Enqueued, uint64(0), "zero shadow submits when suppressed")
}

func TestCostRouterSuppressedByTaper_NilAndEdgeCases(t *testing.T) {
	var nilMgr *Manager
	wantTrue(t, !nilMgr.costRouterSuppressedByTaper("sw-1"), "nil manager returns false")
	wantTrue(t, !nilMgr.CanJevRouteCostTier("sw-1"), "nil manager CanJevRouteCostTier returns false")

	h := newTestHarness(t, withStoppedPromptSupervisor(), withIdleWait(true))
	defer h.mgr.Close()

	wantTrue(t, !h.mgr.costRouterSuppressedByTaper("unknown-swarm"), "unknown swarm returns false")
	wantTrue(t, !h.mgr.CanJevRouteCostTier("unknown-swarm"), "unknown swarm CanJevRouteCostTier returns false")

	saved := h.mgr.dynamicModel
	h.mgr.dynamicModel = nil
	wantTrue(t, !h.mgr.costRouterSuppressedByTaper("any"), "nil dynamicModel returns false")
	h.mgr.dynamicModel = saved
}
