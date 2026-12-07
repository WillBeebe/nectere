package swarm

import (
	"context"
	"fmt"
	"testing"

	"github.com/WillBeebe/nexum/v2/nex"
)

func TestSwarm_BlockFastEarlyAutoEscalateWithoutWaitingForSiblingWitness(t *testing.T) {
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coordConv := "conv-coord-bf"
	yes := true
	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		CoordinatorConvID: coordConv,
		Title:             "BlockFast Dual-Witness Test",
		GoalPurpose:       "Verify immediate reject and auto-escalation on first witness dissent",
		AutoSettle:        true,
		AutoEscalate:      &yes,
		MaxAutoRework:     2,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	w, err := mgr.SpawnMember(context.Background(), SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker,
		Model: "flash-lite", Brief: "Worker starting at flash-lite",
	})
	if err != nil {
		t.Fatal(err)
	}
	v1, err := mgr.SpawnMember(context.Background(), SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier,
		Model: "opus-high", Brief: "Fast witness",
	})
	if err != nil {
		t.Fatal(err)
	}
	v2, err := mgr.SpawnMember(context.Background(), SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v2", Role: RoleVerifier,
		Model: "hydrogen-high", Brief: "Slow sibling witness",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Create task with default dissent_policy="block" and 2 witnesses: ClaimTask under AutoSettle
	// automatically upgrades ProtocolSpec to block_fast!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "dual_task",
		Purpose: "Dual-witness critical task", Witnesses: []string{"v1", "v2"},
	}); err != nil {
		t.Fatal(err)
	}
	claimed, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "dual_task",
		Assignee: "w1", Witnesses: []string{"v1", "v2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if claimed.DissentPolicy != "block_fast" {
		t.Fatalf("expected multi-witness AutoSettle task upgraded to block_fast, got %q", claimed.DissentPolicy)
	}

	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: "dual_task",
		Content: "buggy gen1 output", Summary: "gen1",
	}); err != nil {
		t.Fatal(err)
	}

	// ONLY v1 dissents (v2 NEVER reviews gen 1!): block_fast must immediately reject,
	// auto-escalate w1 from flash-lite -> hydrogen-medium (EscalationRung=1), and lease gen 2!
	rev, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: v1.ConversationID, TaskName: "dual_task",
		Dissent: true, Assessment: "Found critical defect on line 1",
	})
	if err != nil {
		t.Fatalf("WitnessReview block_fast dissent: %v", err)
	}
	if rev.Generation != 2 || rev.Status != TaskStatusActive {
		t.Fatalf("expected immediate auto-reclaim to gen 2 active without waiting for v2, got gen=%d status=%s", rev.Generation, rev.Status)
	}
	cur, _ := mgr.GetSwarm(snap.SwarmID)
	if cur.Members["w1"].EscalationRung != 1 || cur.Members["w1"].ModelRequested != "hydrogen-medium" {
		t.Fatalf("expected w1 escalated to rung 1 / hydrogen-medium, got rung=%d model=%s", cur.Members["w1"].EscalationRung, cur.Members["w1"].ModelRequested)
	}

	// Gen 2: worker submits fixed output. Accept MUST still require BOTH v1 and v2!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: "dual_task",
		Content: "fixed gen2 output", Summary: "gen2 fixed",
	}); err != nil {
		t.Fatal(err)
	}
	afterV1, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: v1.ConversationID, TaskName: "dual_task",
		Dissent: false, Assessment: "gen2 passes checks",
	})
	if err != nil {
		t.Fatal(err)
	}
	if afterV1.Status == TaskStatusAccepted {
		t.Fatalf("accept must NOT short-circuit before v2 reviews!")
	}
	afterV2, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: v2.ConversationID, TaskName: "dual_task",
		Dissent: false, Assessment: "gen2 independently confirmed",
	})
	if err != nil {
		t.Fatal(err)
	}
	if afterV2.Status != TaskStatusAccepted {
		t.Fatalf("expected gen2 auto-accepted after both witnesses approved, got %s", afterV2.Status)
	}

	// Verify offline proofs carry signed ExecutionAttestation with EscalationRung=1!
	proofs, err := mgr.VerifySwarmProofs(snap.SwarmID, false)
	if err != nil || !proofs.AllVerified || !proofs.GoalPlanVerified || proofs.TotalChecked != 2 {
		t.Fatalf("VerifySwarmProofs: %+v err=%v", proofs, err)
	}
	wAtt := proofs.Items[0].Attestations["worker"]
	if wAtt == nil || wAtt.EscalationRung != 1 || wAtt.CostTier != "standard" || wAtt.ProviderFamily != "google" || wAtt.ModelID == "" {
		t.Fatalf("expected signed worker ExecutionAttestation with EscalationRung=1/standard/google, got %+v", wAtt)
	}
}

func TestSwarm_UpfrontPlannedDependencies10Layer85TasksSingleRevision(t *testing.T) {
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	coordConv := "conv-coord-85"
	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		CoordinatorConvID: coordConv,
		Title:             "10-Layer 85-Task Upfront DAG",
		GoalPurpose:       "Prove 85 tasks across 10 layers anchor in ONE single PlanRevision",
		AutoSettle:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	w, err := mgr.SpawnMember(context.Background(), SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker,
		Model: "flash-lite", Brief: "Worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	v, err := mgr.SpawnMember(context.Background(), SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier,
		Model: "hydrogen-high", Brief: "Verifier",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Build a 10-layer pyramid of 85 tasks (layer widths: 16,14,12,10,8,7,6,5,4,3 = 85 tasks).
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
				p1 := prev[i%len(prev)]
				p2 := prev[(i+1)%len(prev)]
				deps = append(deps, PendingTaskDep{Input: "in_a", TaskName: p1, Outcome: nex.TaskAccepted, Slot: "output"})
				if p2 != p1 {
					deps = append(deps, PendingTaskDep{Input: "in_b", TaskName: p2, Outcome: nex.TaskAccepted, Slot: "output"})
				}
			}
			reqs = append(reqs, CreateTaskRequest{
				Name:      tName,
				Purpose:   fmt.Sprintf("Compute layer %d node %d", layer, i),
				DependsOn: deps,
				Witnesses: []string{"v1"},
			})
		}
		layerNames = append(layerNames, names)
	}
	if len(reqs) != 85 {
		t.Fatalf("expected 85 tasks, built %d", len(reqs))
	}

	recs, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, reqs)
	if err != nil {
		t.Fatalf("CreateTasksBatch(85): %v", err)
	}
	if len(recs) != 85 {
		t.Fatalf("expected 85 created tasks, got %d", len(recs))
	}
	for _, r := range recs {
		if !r.PlanRegistered || r.TaskID == "" {
			t.Fatalf("task %q was NOT anchored upfront in GoalPlan!", r.Name)
		}
	}

	// Confirm ALL 85 tasks landed in ONE SINGLE Nexum GoalPlan PlanRevision!
	ls, err := mgr.getLive(snap.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	planBefore, err := ls.stores.Goals.View(snap.NexumGoalID)
	if err != nil {
		t.Fatal(err)
	}
	if len(planBefore.Revisions) != 1 {
		t.Fatalf("expected 1 single PlanRevision for all 85 tasks, got %d", len(planBefore.Revisions))
	}

	// DiscoverSwarmGoal sees all 85 tasks from height 1!
	disc, err := mgr.DiscoverSwarmGoal(snap.SwarmID)
	if err != nil || len(disc.Tasks) != 85 {
		t.Fatalf("DiscoverSwarmGoal expected 85 tasks, got %d err=%v", len(disc.Tasks), err)
	}

	// Execute all 10 layers cleanly via ClaimTask (binding ResolvedDependencies) -> ReportWork -> WitnessReview (AutoSettle)!
	for layer, names := range layerNames {
		for _, tName := range names {
			if _, err := mgr.ClaimTask(ClaimTaskRequest{
				SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: tName,
				Assignee: "w1", Witnesses: []string{"v1"},
			}); err != nil {
				t.Fatalf("ClaimTask(layer=%d %s): %v", layer, tName, err)
			}
			if _, err := mgr.ReportWork(ReportWorkRequest{
				SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: tName,
				Content: "verified output for " + tName, Summary: "done " + tName,
			}); err != nil {
				t.Fatalf("ReportWork(%s): %v", tName, err)
			}
			fin, err := mgr.WitnessReview(WitnessReviewRequest{
				SwarmID: snap.SwarmID, CallerConvID: v.ConversationID, TaskName: tName,
				Dissent: false, Assessment: "verified " + tName,
			})
			if err != nil || fin.Status != TaskStatusAccepted {
				t.Fatalf("WitnessReview(%s): status=%v err=%v", tName, fin, err)
			}
		}
	}

	// Confirm ZERO additional GoalPlan revisions were written across all 10 layers!
	planAfter, err := ls.stores.Goals.View(snap.NexumGoalID)
	if err != nil {
		t.Fatal(err)
	}
	if len(planAfter.Revisions) != 1 {
		t.Fatalf("expected still 1 single PlanRevision after settling all 85 tasks, got %d", len(planAfter.Revisions))
	}

	// Parallel offline verification of all 85 TaskHandoffs + GoalPlan via nex.VerifyTaskHandoffs & VerifyGoalPlan!
	proofs, err := mgr.VerifySwarmProofs(snap.SwarmID, false)
	if err != nil || !proofs.AllVerified || !proofs.GoalPlanVerified || proofs.TotalChecked != 86 {
		t.Fatalf("VerifySwarmProofs(86) failed: all=%v checked=%d err=%v", proofs.AllVerified, proofs.TotalChecked, err)
	}
}
