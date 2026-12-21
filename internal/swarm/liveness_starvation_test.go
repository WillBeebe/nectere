package swarm

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestVerifierRotation_RewritesPreClaimPinnedWitnesses(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	testVerifierRotationPins(t, false)
}

func TestGuidedWitnessRotationPreservesPreClaimPins(t *testing.T) {
	t.Setenv(EnvGuidedReview, "1")
	testVerifierRotationPins(t, true)
}

func testVerifierRotationPins(t *testing.T, guided bool) {
	t.Helper()
	h := newCascadeHarness(t, withNoLS())
	f := h.initSwarm("conv-rot-rewrite", "Rotation Rewrite", "Rewrite pre-claim pinned witnesses on verifier rotation", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(true)
		r.DefaultWitnessStrategy = "cross_family"
		r.DefaultWitnessCount = 2
	})

	f.spawnMixed(nil,
		SpawnMemberRequest{Name: "vo-1", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
		SpawnMemberRequest{Name: "vo-2", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
		SpawnMemberRequest{Name: "vg-1", Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true},
		SpawnMemberRequest{Name: "w-1", Role: RoleWorker, Model: "flash-next", Brief: "w", StartParked: true},
	)

	f.tasks(
		CreateTaskRequest{Name: "t0_up", Purpose: "Upstream task", Witnesses: []string{"vo-2", "vg-1"}},
		CreateTaskRequest{
			Name:      "t1_down",
			Purpose:   "Downstream task pinned to retiring vo-1",
			DependsOn: []PendingTaskDep{{TaskName: "t0_up"}},
			Witnesses: []string{"vo-1", "vg-1"},
		},
	)
	f.claim("t0_up", "w-1")

	// Mark vo-1 bloated with pool floor=1 (active=2, healthy=1 -> eligible to retire).
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, "vo-1", func(mem *MemberRecord) {
		mem.ReviewsCompleted = VerifierRotationThreshold
		mem.NeedsRotation = true
	})
	ls.verifierPoolFloor = map[string]int{"anthropic": 1}
	ls.mu.Unlock()

	h.mgr.triggerDeferredDispatches(context.Background())

	snap := f.state()
	if guided {
		wantEq(t, snap.Members["vo-1"].State, MemberStateWaiting, "named verifier should remain available")
		wantTrue(t, slices.Equal(snap.Tasks["t1_down"].RequiredWitnesses, []string{"vo-1", "vg-1"}),
			"guided rotation lost a required reviewer")
		return
	}
	wantEq(t, snap.Members["vo-1"].State, MemberStateKilled, "bloated vo-1 should be retired")
	wantEq(t, snap.Members["vo-2"].State, MemberStateWaiting, "healthy vo-2 should remain live")
	t1 := snap.Tasks["t1_down"]
	wantTrue(t, slices.Equal(t1.RequiredWitnesses, []string{"vo-2", "vg-1"}),
		"t1_down RequiredWitnesses should be rewritten to [vo-2 vg-1], got %v", t1.RequiredWitnesses)
	expectSysEntry(t, f, "witness_rotated", func(e BoardEntry) bool {
		return e.Meta["old_witness"] == "vo-1" && e.Meta["new_witness"] == "vo-2" && strings.Contains(e.Meta["tasks"], "t1_down")
	}, "expected witness_rotated board entry")

	// Complete t0_up and park w-1 -> t1_down must auto-dispatch cleanly with [vo-2, vg-1].
	f.report("w-1", "t0_up", "upstream done", func(r *ReportWorkRequest) { r.Summary = "done" })
	_, err := h.mgr.MarkWait(f.id, f.state().Members["w-1"].ConversationID, WakeModeMentions)
	noErr(t, err, "park w-1")
	f.review("vo-2", "t0_up", false, "ok")
	f.review("vg-1", "t0_up", false, "ok")

	waitFor(t, 2*time.Second, "t1_down auto-dispatched with rotated witness vo-2", func() bool {
		st := f.state()
		cur := st.Tasks["t1_down"]
		return cur != nil && cur.Status == TaskStatusActive && cur.Assignee == "w-1" &&
			slices.Equal(cur.RequiredWitnesses, []string{"vo-2", "vg-1"})
	})
}

func TestClaimAutoSubstitutesDeadPinnedWitness_PreservesStrictCrossFamily(t *testing.T) {
	t.Run("heals_dead_pinned_witness_same_family", func(t *testing.T) {
		h := newCascadeHarness(t, withNoLS())
		f := h.initSwarm("conv-heal-pin", "Heal Pinned Witness", "Auto-substitute killed pinned witness at claim time", func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.AutoDispatch = boolPtr(true)
			r.DefaultWitnessStrategy = "cross_family"
			r.DefaultWitnessCount = 2
		})
		f.spawnMixed(nil,
			SpawnMemberRequest{Name: "vo-1", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
			SpawnMemberRequest{Name: "vo-2", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
			SpawnMemberRequest{Name: "vg-1", Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true},
			SpawnMemberRequest{Name: "vg-2", Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true},
			SpawnMemberRequest{Name: "w-1", Role: RoleWorker, Model: "flash-next", Brief: "w", StartParked: true},
		)
		f.tasks(CreateTaskRequest{
			Name:      "t_heal",
			Purpose:   "Task pinned to vo-1 before vo-1 dies",
			Witnesses: []string{"vo-1", "vg-1"},
		})

		_, err := h.mgr.KillMember(context.Background(), f.id, f.coordConv, "vo-1", false)
		noErr(t, err, "kill vo-1")

		// Auto-dispatch or direct claim must substitute vo-1 -> vo-2 (same family anthropic), NOT vg-2.
		claimed := f.claim("t_heal", "w-1")
		wantTrue(t, slices.Equal(claimed.RequiredWitnesses, []string{"vo-2", "vg-1"}),
			"expected healed witnesses [vo-2 vg-1], got %v", claimed.RequiredWitnesses)

		entries, _, err := h.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 50)
		noErr(t, err, "ReadBoard")
		foundMeta := false
		for _, e := range entries {
			if e.Action == "task_claimed" && e.TaskName == "t_heal" && e.Meta["healed_witnesses"] == "vo-1->vo-2" {
				foundMeta = true
				break
			}
		}
		wantTrue(t, foundMeta, "expected healed_witnesses=vo-1->vo-2 in task_claimed Meta")
	})

	t.Run("strict_cross_family_fails_closed_without_same_family_replacement", func(t *testing.T) {
		h := newCascadeHarness(t, withNoLS())
		f := h.initSwarm("conv-heal-strict", "Strict Cross Family", "Fail closed when no anthropic replacement exists", func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.RequireStrictCrossFamily = true
			r.DefaultWitnessStrategy = "cross_family"
			r.DefaultWitnessCount = 2
		})
		f.spawnMixed(nil,
			SpawnMemberRequest{Name: "vo-1", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
			SpawnMemberRequest{Name: "vg-1", Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true},
			SpawnMemberRequest{Name: "vg-2", Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true},
			SpawnMemberRequest{Name: "w-1", Role: RoleWorker, Model: "flash-next", Brief: "w", StartParked: true},
		)
		f.tasks(CreateTaskRequest{
			Name:      "t_strict",
			Purpose:   "Strict cross-family task",
			Witnesses: []string{"vo-1", "vg-1"},
		})

		_, err := h.mgr.KillMember(context.Background(), f.id, f.coordConv, "vo-1", false)
		noErr(t, err, "kill vo-1")

		_, err = h.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t_strict",
			Assignee:     "w-1",
		})
		wantErr(t, err)
		wantTrue(t, strings.Contains(err.Error(), "not an active swarm member"), "unexpected err: %v", err)
	})

	t.Run("explicit_req_witnesses_stays_strict", func(t *testing.T) {
		h := newCascadeHarness(t, withNoLS())
		f := h.initSwarm("conv-heal-explicit", "Explicit Witnesses Strict", "Explicit req.Witnesses must still reject killed member", func(r *InitSwarmRequest) {
			r.AutoSettle = true
		})
		f.spawnMixed(nil,
			SpawnMemberRequest{Name: "vo-1", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
			SpawnMemberRequest{Name: "vo-2", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
			SpawnMemberRequest{Name: "vg-1", Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true},
			SpawnMemberRequest{Name: "w-1", Role: RoleWorker, Model: "flash-next", Brief: "w", StartParked: true},
		)
		f.tasks(CreateTaskRequest{Name: "t_exp", Purpose: "Explicit claim witness check"})

		_, err := h.mgr.KillMember(context.Background(), f.id, f.coordConv, "vo-1", false)
		noErr(t, err, "kill vo-1")

		_, err = h.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			TaskName:     "t_exp",
			Assignee:     "w-1",
			Witnesses:    []string{"vo-1", "vg-1"},
		})
		wantErr(t, err)
		wantTrue(t, strings.Contains(err.Error(), "not an active swarm member"), "unexpected err: %v", err)
	})
}
