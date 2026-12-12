package swarm

import (
	"fmt"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSwarm_BlockFastEarlyAutoEscalateWithoutWaitingForSiblingWitness(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-bf", "BlockFast Dual-Witness Test",
		"Verify immediate reject and auto-escalation on first witness dissent",
		func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.AutoEscalate = boolPtr(true)
			r.MaxAutoRework = 2
		})

	f.spawn("w1", RoleWorker, "flash-lite")
	f.spawn("v1", RoleVerifier, "opus-high")
	f.spawn("v2", RoleVerifier, "pro")
	f.task("dual_task", "Dual-witness critical task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"v1", "v2"}
	})
	claimed := f.claim("dual_task", "w1", func(r *ClaimTaskRequest) {
		r.Witnesses = []string{"v1", "v2"}
	})
	wantEq(t, claimed.DissentPolicy, "block_fast", "block_fast upgrade")

	// Gen 1: only v1 dissents (v2 never reviews gen 1) -> immediate gen 2 + escalation to standard flash.
	f.report("w1", "dual_task", "buggy gen1 output")
	rev := f.review("v1", "dual_task", true, "Found critical defect on line 1")
	wantTrue(t, rev.Generation == 2 && rev.Status == TaskStatusActive,
		"expected immediate auto-reclaim to gen 2 active without waiting for v2, got gen=%d status=%s", rev.Generation, rev.Status)
	w1 := f.state().Members["w1"]
	wantStd := ModelForCostTier(CostTierStandard)
	wantTrue(t, w1.EscalationRung == 1 && w1.ModelRequested == wantStd,
		"expected w1 escalated to rung 1 / %s, got rung=%d model=%s", wantStd, w1.EscalationRung, w1.ModelRequested)

	// Gen 2: accept must still require BOTH v1 and v2.
	f.report("w1", "dual_task", "fixed gen2 output")
	afterV1 := f.review("v1", "dual_task", false, "gen2 passes checks")
	wantTrue(t, afterV1.Status != TaskStatusAccepted, "accept must NOT short-circuit before v2 reviews")
	afterV2 := f.review("v2", "dual_task", false, "gen2 independently confirmed")
	wantEq(t, afterV2.Status, TaskStatusAccepted, "gen2 status")

	proofs := f.verifyProofs(false)
	wantTrue(t, proofs.AllVerified && proofs.GoalPlanVerified && proofs.TotalChecked == 2, "VerifySwarmProofs: %+v", proofs)
	wAtt := proofs.Items[0].Attestations["worker"]
	wantTrue(t, wAtt != nil && wAtt.EscalationRung == 1 && wAtt.CostTier == "standard" && wAtt.ProviderFamily == "google" && wAtt.ModelID != "",
		"expected signed worker ExecutionAttestation with EscalationRung=1/standard/google, got %+v", wAtt)
}

func TestSwarm_UpfrontPlannedDependencies10Layer85TasksSingleRevision(t *testing.T) {
	h := newTestHarness(t, withNoLS())
	f := h.initSwarm("conv-coord-85", "10-Layer 85-Task Upfront DAG",
		"Prove 85 tasks across 10 layers anchor in ONE single PlanRevision",
		func(r *InitSwarmRequest) { r.AutoSettle = true })

	f.spawn("w1", RoleWorker, "flash-lite")
	f.spawn("v1", RoleVerifier, "pro")

	widths := []int{16, 14, 12, 10, 8, 7, 6, 5, 4, 3}
	var reqs []CreateTaskRequest
	var layerNames [][]string
	for layer, width := range widths {
		var names []string
		for i := 0; i < width; i++ {
			tName := fmt.Sprintf("l%d_%02d", layer, i)
			names = append(names, tName)
			var deps []PendingTaskDep
			if layer > 0 {
				prev := layerNames[layer-1]
				p1, p2 := prev[i%len(prev)], prev[(i+1)%len(prev)]
				deps = append(deps, PendingTaskDep{Input: "in_a", TaskName: p1, Outcome: nex.TaskAccepted, Slot: "output"})
				if p2 != p1 {
					deps = append(deps, PendingTaskDep{Input: "in_b", TaskName: p2, Outcome: nex.TaskAccepted, Slot: "output"})
				}
			}
			reqs = append(reqs, CreateTaskRequest{
				Name: tName, Purpose: fmt.Sprintf("Compute layer %d node %d", layer, i),
				DependsOn: deps, Witnesses: []string{"v1"},
			})
		}
		layerNames = append(layerNames, names)
	}
	wantEq(t, len(reqs), 85, "built tasks")

	recs := f.tasks(reqs...)
	wantEq(t, len(recs), 85, "created tasks")
	for _, r := range recs {
		wantTrue(t, r.PlanRegistered && r.TaskID != "", "task %q was NOT anchored upfront in GoalPlan", r.Name)
	}

	ls := f.live()
	stores, _, releaseStores, err := ls.residency.Acquire()
	noErr(t, err, "acquire stores")
	defer releaseStores()
	planBefore, err := stores.Goals.View(f.snap.NexumGoalID)
	noErr(t, err, "Goals.View before")
	wantEq(t, len(planBefore.Revisions), 1, "PlanRevisions before")

	disc, err := h.mgr.DiscoverSwarmGoal(f.id)
	noErr(t, err, "DiscoverSwarmGoal")
	wantEq(t, len(disc.Tasks), 85, "discovered tasks")

	for _, names := range layerNames {
		for _, tName := range names {
			f.claim(tName, "w1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
			f.report("w1", tName, "verified output for "+tName)
			fin := f.review("v1", tName, false, "verified "+tName)
			wantEq(t, fin.Status, TaskStatusAccepted, "accepted "+tName)
		}
	}

	planAfter, err := stores.Goals.View(f.snap.NexumGoalID)
	noErr(t, err, "Goals.View after")
	wantEq(t, len(planAfter.Revisions), 1, "PlanRevisions after")

	proofs := f.verifyProofs(false)
	wantTrue(t, proofs.AllVerified && proofs.GoalPlanVerified && proofs.TotalChecked == 86,
		"VerifySwarmProofs(86) failed: all=%v checked=%d", proofs.AllVerified, proofs.TotalChecked)
}
