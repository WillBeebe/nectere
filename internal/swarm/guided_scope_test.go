package swarm

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestGuidedScope_SimultaneousGuidedAndLegacySwarms(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	h := newCascadeHarness(t, withNoLS())

	// 1. Initialize both a guided_review:true swarm and a legacy swarm on the same Manager.
	guided := h.initSwarm("conv-coord-guided-sim", "Guided Simultaneous", "Enforce guided review for this swarm only", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.GuidedReview = true
	})
	legacy := h.initSwarm("conv-coord-legacy-sim", "Legacy Simultaneous", "Preserve legacy defaults on sibling swarm", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
	})
	wantTrue(t, guided.snap.GuidedReview, "expected GuidedReview=true on guided swarm")
	wantTrue(t, !legacy.snap.GuidedReview, "expected GuidedReview=false on legacy swarm")

	// 2. Witness fallback: guided blocks @coordinator fallback (with zero auto-spawns), legacy allows it.
	gw := guided.spawn("gw1", RoleWorker, "")
	lw := legacy.spawn("lw1", RoleWorker, "")
	guided.task("gt_fallback", "Guided fallback check")
	legacy.task("lt_fallback", "Legacy fallback check")

	guidedMembersBefore := len(guided.state().Members)
	_, err := h.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      guided.id,
		CallerConvID: gw.ConversationID,
		TaskName:     "gt_fallback",
	})
	requireGuidedBlockedErr(t, err, "coordinator_fallback_blocked", "guided_review=true", "@coordinator")
	wantEq(t, guided.state().Tasks["gt_fallback"].Status, TaskStatusUnclaimed, "guided task must remain unclaimed")
	wantEq(t, len(guided.state().Members), guidedMembersBefore, "guided review must not automatically spawn verifiers")

	legacyClaimed, err := h.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      legacy.id,
		CallerConvID: lw.ConversationID,
		TaskName:     "lt_fallback",
	})
	noErr(t, err, "legacy ClaimTask coordinator fallback")
	wantTrue(t, slices.Equal(legacyClaimed.RequiredWitnesses, []string{RoleCoordinator}),
		"legacy swarm should keep implicit @coordinator fallback, got %v", legacyClaimed.RequiredWitnesses)

	// 3. Rotation check: guided preserves pre-claim pinned verifier; legacy retires and rewrites it.
	guided.spawnMixed(nil,
		SpawnMemberRequest{Name: "vo-1", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
		SpawnMemberRequest{Name: "vo-2", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
		SpawnMemberRequest{Name: "vg-1", Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true},
	)
	legacy.spawnMixed(nil,
		SpawnMemberRequest{Name: "vo-1", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
		SpawnMemberRequest{Name: "vo-2", Role: RoleVerifier, Model: "opus-low", Brief: "v", StartParked: true},
		SpawnMemberRequest{Name: "vg-1", Role: RoleVerifier, Model: "flash-next", Brief: "v", StartParked: true},
	)
	for _, f := range []*swarmFixture{guided, legacy} {
		f.tasks(
			CreateTaskRequest{Name: "t_rot_up", Purpose: "Upstream", Witnesses: []string{"vo-2", "vg-1"}},
			CreateTaskRequest{
				Name:      "t_rot_down",
				Purpose:   "Downstream pinned to retiring vo-1",
				DependsOn: []PendingTaskDep{{TaskName: "t_rot_up"}},
				Witnesses: []string{"vo-1", "vg-1"},
			},
		)
		ls := f.live()
		ls.mu.Lock()
		mutateMemberForTest(ls, "vo-1", func(mem *MemberRecord) {
			mem.ReviewsCompleted = VerifierRotationThreshold
			mem.NeedsRotation = true
		})
		ls.verifierPoolFloor = map[string]int{"anthropic": 1}
		ls.mu.Unlock()
	}

	h.mgr.triggerDeferredDispatches(context.Background())

	gSnap := guided.state()
	wantEq(t, gSnap.Members["vo-1"].State, MemberStateWaiting, "guided swarm must keep pre-claim pinned verifier alive")
	wantTrue(t, slices.Equal(gSnap.Tasks["t_rot_down"].RequiredWitnesses, []string{"vo-1", "vg-1"}),
		"guided swarm must preserve pre-claim pinned witnesses, got %v", gSnap.Tasks["t_rot_down"].RequiredWitnesses)

	lSnap := legacy.state()
	wantEq(t, lSnap.Members["vo-1"].State, MemberStateKilled, "legacy swarm should retire bloated verifier")
	wantTrue(t, slices.Equal(lSnap.Tasks["t_rot_down"].RequiredWitnesses, []string{"vo-2", "vg-1"}),
		"legacy swarm should rewrite pre-claim pinned witness to vo-2, got %v", lSnap.Tasks["t_rot_down"].RequiredWitnesses)

	// 4. Rework check: killing one of two pinned reviewers blocks rework on guided swarm,
	// while legacy swarm allows rework with the surviving reviewer.
	for _, f := range []*swarmFixture{guided, legacy} {
		f.spawn("ver-a", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.spawn("ver-b", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.task("t_rework", "Pinned dual-witness rework check", func(r *CreateTaskRequest) {
			r.Witnesses = []string{"ver-a", "ver-b"}
		})
		_, killErr := h.mgr.KillMember(context.Background(), f.id, f.coordConv, "ver-b", false)
		noErr(t, killErr, "kill ver-b on "+f.id)
	}
	checkRework := func(f *swarmFixture, workerName string) ([]string, bool) {
		ls := f.live()
		ls.mu.Lock()
		defer ls.mu.Unlock()
		return h.mgr.selectIndependentReworkWitnessesLocked(ls, ls.aggregate.Task("t_rework"), workerName)
	}
	if wits, ok := checkRework(guided, gw.Name); ok || len(wits) != 0 {
		t.Fatalf("guided swarm must refuse partial-pin rework, got ok=%t wits=%v", ok, wits)
	}
	if wits, ok := checkRework(legacy, lw.Name); !ok || !slices.Equal(wits, []string{"ver-a"}) {
		t.Fatalf("legacy swarm should keep surviving witness on rework, got ok=%t wits=%v", ok, wits)
	}
}

func TestGuidedScope_PersistsAcrossRestart(t *testing.T) {
	for _, backend := range []string{"", "local"} {
		name := "sqlite"
		if backend != "" {
			name = backend
		}
		t.Run(name, func(t *testing.T) {
			t.Setenv(EnvGuidedReview, "")
			t.Setenv(EnvStoreBackend, backend)
			ctx := context.Background()
			dir := t.TempDir()

			mgr1, err := NewManager(nil, dir, dir, nil)
			noErr(t, err, "NewManager(1)")
			mgr1.SetTimingForTests(30*time.Millisecond, 10*time.Millisecond)

			gSnap, err := mgr1.InitSwarm(ctx, InitSwarmRequest{
				Title:                    "Guided Persisted",
				GoalPurpose:              "Persist guided_review across restart",
				CoordinatorConvID:        "conv-coord-guided-persist",
				AutoDispatch:             boolPtr(false),
				DefaultWitnessCount:      2,
				DefaultWitnessStrategy:   "cross_family",
				RequireStrictCrossFamily: true,
				GuidedReview:             true,
			})
			noErr(t, err, "InitSwarm(guided)")
			wantTrue(t, gSnap.GuidedReview, "expected GuidedReview=true before restart")

			lSnap, err := mgr1.InitSwarm(ctx, InitSwarmRequest{
				Title:             "Legacy Persisted",
				GoalPurpose:       "Remain legacy across restart",
				CoordinatorConvID: "conv-coord-legacy-persist",
				AutoDispatch:      boolPtr(false),
			})
			noErr(t, err, "InitSwarm(legacy)")
			wantTrue(t, !lSnap.GuidedReview, "expected GuidedReview=false before restart")

			gw, err := mgr1.SpawnMember(ctx, SpawnMemberRequest{
				SwarmID: gSnap.SwarmID, CallerConvID: "conv-coord-guided-persist", Name: "gw", Role: RoleWorker, Brief: "work",
			})
			noErr(t, err, "SpawnMember(gw)")
			lw, err := mgr1.SpawnMember(ctx, SpawnMemberRequest{
				SwarmID: lSnap.SwarmID, CallerConvID: "conv-coord-legacy-persist", Name: "lw", Role: RoleWorker, Brief: "work",
			})
			noErr(t, err, "SpawnMember(lw)")

			_, err = mgr1.CreateTask(CreateTaskRequest{
				SwarmID: gSnap.SwarmID, CallerConvID: "conv-coord-guided-persist", Name: "t_after_restart", Purpose: "Check guided after restart",
			})
			noErr(t, err, "CreateTask(guided)")
			_, err = mgr1.CreateTask(CreateTaskRequest{
				SwarmID: lSnap.SwarmID, CallerConvID: "conv-coord-legacy-persist", Name: "t_after_restart", Purpose: "Check legacy after restart",
			})
			noErr(t, err, "CreateTask(legacy)")

			mgr1.FlushDirty()
			mgr1.Close()

			// Reboot fresh Manager with NECTERE_GUIDED_REVIEW still unset.
			mgr2, err := NewManager(nil, dir, dir, nil)
			noErr(t, err, "NewManager(2)")
			defer mgr2.Close()

			recGuided, ok := mgr2.GetSwarm(gSnap.SwarmID)
			wantTrue(t, ok, "recovered guided swarm missing")
			wantTrue(t, recGuided.GuidedReview, "GuidedReview=true must persist across restart")
			wantTrue(t, recGuided.RequireStrictCrossFamily, "RequireStrictCrossFamily=true must persist across restart")

			recLegacy, ok := mgr2.GetSwarm(lSnap.SwarmID)
			wantTrue(t, ok, "recovered legacy swarm missing")
			wantTrue(t, !recLegacy.GuidedReview, "legacy swarm must stay GuidedReview=false across restart")

			// Guided swarm still blocks coordinator fallback and policy weakening after restart.
			membersBefore := len(recGuided.Members)
			_, claimErr := mgr2.ClaimTask(ClaimTaskRequest{
				SwarmID:      gSnap.SwarmID,
				CallerConvID: gw.ConversationID,
				TaskName:     "t_after_restart",
			})
			requireGuidedBlockedErr(t, claimErr, "coordinator_fallback_blocked", "guided_review=true")
			afterGuided, _ := mgr2.GetSwarm(gSnap.SwarmID)
			wantEq(t, len(afterGuided.Members), membersBefore, "restart guided check must not auto-spawn verifiers")

			_, weakErr := mgr2.ClaimTask(ClaimTaskRequest{
				SwarmID:         gSnap.SwarmID,
				CallerConvID:    gw.ConversationID,
				TaskName:        "t_after_restart",
				WitnessStrategy: "least_loaded",
				WitnessCount:    1,
			})
			requireGuidedBlockedErr(t, weakErr, "policy_weakening_blocked", "require_strict_cross_family")

			// Legacy swarm still permits coordinator fallback after restart.
			claimedLegacy, err := mgr2.ClaimTask(ClaimTaskRequest{
				SwarmID:      lSnap.SwarmID,
				CallerConvID: lw.ConversationID,
				TaskName:     "t_after_restart",
			})
			noErr(t, err, "legacy ClaimTask after restart")
			wantTrue(t, slices.Equal(claimedLegacy.RequiredWitnesses, []string{RoleCoordinator}),
				"legacy swarm should keep coordinator fallback after restart, got %v", claimedLegacy.RequiredWitnesses)
		})
	}
}

func TestGuidedScope_EnvAlwaysWinsAndStrongerSettingsPreserved(t *testing.T) {
	t.Run("EnvAlwaysWinsEvenWhenSwarmFlagFalse", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "1")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-env-wins", "Env Wins", "Daemon env cannot be weakened by swarm guided_review=false",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.GuidedReview = false
			},
		)
		wantTrue(t, !f.snap.GuidedReview, "env=1 should not mutate persisted GuidedReview flag on non-opted-in swarm")
		w := f.spawn("w1", RoleWorker, "")
		f.task("t1", "Blocked by env=1")

		_, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: w.ConversationID,
			TaskName:     "t1",
		})
		requireGuidedBlockedErr(t, err, "coordinator_fallback_blocked", EnvGuidedReview+"=1")
	})

	t.Run("ExplicitStrongerSettingsApplyUnderSwarmGuidedReview", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		f := newCascadeHarness(t, withNoLS()).initSwarm(
			"conv-coord-guided-strong", "Guided Stronger Settings", "Preserve explicit stronger witness settings",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
				r.GuidedReview = true
				r.DefaultWitnessStrategy = "cross_family"
				r.DefaultWitnessCount = 2
				r.RequireStrictCrossFamily = true
			},
		)
		w := f.spawn("w1", RoleWorker, "")
		f.spawn("v-anth", RoleVerifier, "opus-low", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.spawn("v-goog", RoleVerifier, "pro-next", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.spawn("v-goog2", RoleVerifier, "flash-next", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.task("t_strong", "Requires 3 pinned witnesses across strict cross-family", func(r *CreateTaskRequest) {
			r.Witnesses = []string{"v-anth", "v-goog", "v-goog2"}
		})

		// Attempt to weaken to 2 witnesses must be blocked.
		_, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			Assignee:     w.Name,
			TaskName:     "t_strong",
			Witnesses:    []string{"v-anth", "v-goog"},
		})
		requireGuidedBlockedErr(t, err, "policy_weakening_blocked", "@v-goog2")

		// Full stronger set succeeds with all 3 preserved.
		claimed, err := f.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			Assignee:     w.Name,
			TaskName:     "t_strong",
		})
		noErr(t, err, "ClaimTask stronger pinned set")
		wantTrue(t, slices.Equal(claimed.RequiredWitnesses, []string{"v-anth", "v-goog", "v-goog2"}),
			"expected all 3 pinned witnesses preserved, got %v", claimed.RequiredWitnesses)
	})

	t.Run("IdempotentInitRefusesSilentGuidedReviewDrop", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-idem-drop", "Existing Legacy", "Initial legacy swarm",
			func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) },
		)
		_, err := f.mgr.InitSwarm(context.Background(), InitSwarmRequest{
			Title:             "Upgrade Attempt",
			GoalPurpose:       "Attempt to set guided_review on existing non-guided swarm",
			CoordinatorConvID: f.coordConv,
			GuidedReview:      true,
		})
		if err == nil || !strings.Contains(err.Error(), "guided_review") {
			t.Fatalf("expected error rejecting silent guided_review drop on idempotent InitSwarm, got %v", err)
		}
	})

	t.Run("NestedChildInheritsGuidedReviewAndPersists", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		ctx := context.Background()
		dir := t.TempDir()

		mgr1, err := NewManager(nil, dir, dir, nil)
		noErr(t, err, "NewManager(1)")
		parent, err := mgr1.InitSwarm(ctx, InitSwarmRequest{
			Title:             "Guided Parent",
			GoalPurpose:       "Parent with guided_review=true",
			CoordinatorConvID: "conv-parent-guided",
			AutoDispatch:      boolPtr(false),
			GuidedReview:      true,
		})
		noErr(t, err, "InitSwarm(parent)")
		pw, err := mgr1.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: parent.SwarmID, CallerConvID: "conv-parent-guided", Name: "pw", Role: RoleWorker, Brief: "parent work",
		})
		noErr(t, err, "SpawnMember(pw)")
		_, err = mgr1.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: parent.SwarmID, CallerConvID: "conv-parent-guided", Name: "pv", Role: RoleVerifier, Brief: "verify", StartParked: true,
		})
		noErr(t, err, "SpawnMember(pv)")
		_, err = mgr1.CreateTask(CreateTaskRequest{
			SwarmID: parent.SwarmID, CallerConvID: "conv-parent-guided", Name: "pt1", Purpose: "Parent task", Witnesses: []string{"pv"},
		})
		noErr(t, err, "CreateTask(pt1)")
		_, err = mgr1.ClaimTask(ClaimTaskRequest{
			SwarmID: parent.SwarmID, CallerConvID: pw.ConversationID, TaskName: "pt1",
		})
		noErr(t, err, "ClaimTask(pt1)")

		// Sprout nested child WITHOUT setting GuidedReview; must inherit parent's GuidedReview=true.
		child, err := mgr1.InitSwarm(ctx, InitSwarmRequest{
			Title:             "Nested Child",
			GoalPurpose:       "Child inherits guided_review",
			CoordinatorConvID: pw.ConversationID,
			ParentSwarmID:     parent.SwarmID,
			ParentTaskName:    "pt1",
			AutoDispatch:      boolPtr(false),
		})
		noErr(t, err, "InitSwarm(child)")
		wantTrue(t, child.GuidedReview, "nested child must inherit parent GuidedReview=true")

		mgr1.FlushDirty()
		mgr1.Close()

		mgr2, err := NewManager(nil, dir, dir, nil)
		noErr(t, err, "NewManager(2)")
		defer mgr2.Close()
		recChild, ok := mgr2.GetSwarm(child.SwarmID)
		wantTrue(t, ok, "recovered child swarm missing")
		wantTrue(t, recChild.GuidedReview, "inherited child GuidedReview=true must persist across restart")
	})
}
