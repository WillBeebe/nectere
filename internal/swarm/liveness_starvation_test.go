package swarm

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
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

func TestWatchdogReadyTaskStarvation_EscalatesAndRespectsNormalQueue(t *testing.T) {
	t.Run("escalates_starved_ready_task_and_deduplicates", func(t *testing.T) {
		h := newCascadeHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
		h.mgr.SetReadyStarvationTimeoutForTests(35 * time.Millisecond)

		f := h.initSwarm("conv-starve-coord", "Ready Starvation", "Escalate starved ready task", func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.AutoDispatch = boolPtr(true)
			r.RequireStrictCrossFamily = true
			r.DefaultWitnessStrategy = "cross_family"
			r.DefaultWitnessCount = 2
		})
		f.spawnMixed(nil,
			SpawnMemberRequest{Name: "vo-1", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
			SpawnMemberRequest{Name: "vg-1", Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true},
			SpawnMemberRequest{Name: "w-1", Role: RoleWorker, Model: "flash-next", Brief: "w", StartParked: true},
		)

		// Kill sole anthropic verifier under RequireStrictCrossFamily BEFORE creating t_starved
		// so auto-dispatch fails cleanly on the dead pinned witness instead of claiming early.
		_, err := h.mgr.KillMember(context.Background(), f.id, f.coordConv, "vo-1", false)
		noErr(t, err, "kill vo-1")

		f.tasks(CreateTaskRequest{
			Name:      "t_starved",
			Purpose:   "Final integration task",
			Witnesses: []string{"vo-1", "vg-1"},
		})

		// Trigger autoDispatch so readyDispatchErr captures the exact claim error.
		ls := f.live()
		ls.mu.Lock()
		_ = h.mgr.autoDispatchUnlockedLocked(ls, true)
		ls.mu.Unlock()

		waitFor(t, 2*time.Second, "ready_task_starved attention + coordinator wake", func() bool {
			st := f.state()
			hasAtt := slices.ContainsFunc(st.Attention, func(ev AttentionEvent) bool {
				return ev.Kind == "ready_task_starved" && ev.TaskName == "t_starved" &&
					strings.Contains(ev.Summary, "claim failed") && strings.Contains(ev.Summary, "vo-1")
			})
			if !hasAtt {
				return false
			}
			return slices.ContainsFunc(h.ls.sentFor(f.coordConv), func(msg lsclient.SendMessageParams) bool {
				return strings.Contains(msg.Prompt, "READY TASK STARVATION") && strings.Contains(msg.Prompt, "t_starved")
			})
		})

		expectSysEntry(t, f, "ready_task_starved", func(e BoardEntry) bool {
			return e.TaskName == "t_starved" && strings.Contains(e.Meta["reason"], "vo-1")
		}, "expected ready_task_starved board entry")

		// Deduplication: wait several ticks and verify no duplicate escalations fired.
		countBefore := 0
		for _, ev := range f.state().Attention {
			if ev.Kind == "ready_task_starved" && ev.TaskName == "t_starved" {
				countBefore++
			}
		}
		time.Sleep(80 * time.Millisecond)
		countAfter := 0
		for _, ev := range f.state().Attention {
			if ev.Kind == "ready_task_starved" && ev.TaskName == "t_starved" {
				countAfter++
			}
		}
		wantEq(t, countAfter, countBefore, "ready_task_starved should deduplicate during cooldown")
	})

	t.Run("does_not_escalate_normal_queue_behind_active_worker", func(t *testing.T) {
		h := newCascadeHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
		h.mgr.SetActiveStallTimeoutForTests(5 * time.Second)

		f := h.initSwarm("conv-queue-coord", "Normal Queue", "Do not falsely escalate tasks queued behind busy worker", func(r *InitSwarmRequest) {
			r.AutoSettle = true
			r.AutoDispatch = boolPtr(true)
		})
		f.tasks(CreateTaskRequest{Name: "t_busy", Purpose: "Currently running task"})
		f.spawnMixed(nil,
			SpawnMemberRequest{Name: "vg-1", Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true},
			SpawnMemberRequest{Name: "w-1", Role: RoleWorker, Model: "flash-next", Brief: "w", TaskName: "t_busy"},
		)
		h.ls.setStatus(f.state().Members["w-1"].ConversationID, "CASCADE_RUN_STATUS_RUNNING")
		h.mgr.SetReadyStarvationTimeoutForTests(35 * time.Millisecond)
		f.tasks(CreateTaskRequest{Name: "t_queued", Purpose: "Waiting normally for w-1"})

		time.Sleep(120 * time.Millisecond)
		wantEq(t, f.state().Tasks["t_busy"].Status, TaskStatusActive, "t_busy should remain active")
		wantEq(t, f.state().Tasks["t_queued"].Status, TaskStatusUnclaimed, "t_queued should remain queued behind busy w-1")
		for _, ev := range f.state().Attention {
			wantTrue(t, ev.Kind != "ready_task_starved", "normal queued task must not trigger ready_task_starved: %+v", ev)
		}
	})
}

func TestWatchdogGhostWorkingWorker_AutoRecoversAndDispatches(t *testing.T) {
	h := newCascadeHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
	h.mgr.SetActiveStallTimeoutForTests(5 * time.Second)

	f := h.initSwarm("conv-ghost-coord", "Ghost Working Recovery", "Recover 0-lease LS-IDLE working worker and dispatch ready task", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(true)
	})
	f.tasks(CreateTaskRequest{Name: "t0_work", Purpose: "Active task"})
	f.spawnMixed(nil,
		SpawnMemberRequest{Name: "vg-1", Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true},
		SpawnMemberRequest{Name: "w-active", Role: RoleWorker, Model: "flash-next", Brief: "w", TaskPrefix: "t0_", TaskName: "t0_work"},
		SpawnMemberRequest{Name: "w-ghost", Role: RoleWorker, Model: "flash-next", Brief: "w", TaskPrefix: "t1_", StartParked: true},
	)
	wActiveConv := f.state().Members["w-active"].ConversationID
	wGhostConv := f.state().Members["w-ghost"].ConversationID

	h.ls.setStatus(wActiveConv, "CASCADE_RUN_STATUS_RUNNING")
	h.ls.setStatus(wGhostConv, "CASCADE_RUN_STATUS_RUNNING")

	// Simulate w-ghost stuck in MemberStateWorking with 0 leases and old LastActiveAt
	// BEFORE enabling the fast ghost timeout or creating t1_final.
	ls := f.live()
	past := time.Now().UTC().Add(-5 * time.Minute)
	ls.mu.Lock()
	mutateMemberForTest(ls, "w-ghost", func(mem *MemberRecord) {
		mem.State = MemberStateWorking
		mem.WaitingExplicit = false
		mem.LastActiveAt = past
		mem.PendingWakeSeq = 0
	})
	ls.mu.Unlock()

	h.mgr.SetGhostWorkingTimeoutForTests(40 * time.Millisecond)
	f.tasks(CreateTaskRequest{Name: "t1_final", Purpose: "Ready task waiting on ghost-working w-ghost"})

	// While LS reports RUNNING, watchdog MUST NOT recover w-ghost.
	time.Sleep(100 * time.Millisecond)
	wantEq(t, f.state().Members["w-ghost"].State, MemberStateWorking, "RUNNING worker must not be reset")
	wantEq(t, f.state().Tasks["t1_final"].Status, TaskStatusUnclaimed, "t1_final should stay unclaimed while w-ghost is RUNNING")

	// Flip LS to IDLE: watchdog must recover w-ghost -> waiting and immediately auto-dispatch t1_final!
	h.ls.setStatus(wGhostConv, "CASCADE_RUN_STATUS_IDLE")

	waitFor(t, 2*time.Second, "ghost-working w-ghost recovered and dispatched t1_final", func() bool {
		st := f.state()
		t1 := st.Tasks["t1_final"]
		return t1 != nil && t1.Status == TaskStatusActive && t1.Assignee == "w-ghost"
	})

	expectSysEntry(t, f, "ghost_working_recovered", func(e BoardEntry) bool {
		return e.Meta["member"] == "w-ghost"
	}, "expected ghost_working_recovered board entry")

	// Verify active-lease worker w-active was never disrupted.
	wantEq(t, f.state().Tasks["t0_work"].Status, TaskStatusActive, "t0_work must remain active")
	wantEq(t, f.state().Tasks["t0_work"].Assignee, "w-active", "w-active must retain t0_work")
}
