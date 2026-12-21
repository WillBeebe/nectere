package swarm

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSpecialistGuards_TransportExecZeroTokenDispatchAndBrokeredTaskKind(t *testing.T) {
	t.Run("ExecAndZeroTokenNeverMatchUntaggedLLMTasks", func(t *testing.T) {
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-sg1", "TransportExec Dispatch Guard", "Verify Style #3 exec isolation",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(true)
				r.AllowPrefixStealAfterSec = 10
			},
		)

		f.spawn("ver-1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		execParked := f.spawn("exec-bv", RoleWorker, "", func(r *SpawnMemberRequest) {
			r.Agent = "brokered-verify-worker"
			r.Transport = TransportExec
			r.QuotaClass = QuotaClassZeroToken
			r.CapabilityTags = []string{"build_test", "verify"}
			r.StartParked = true
		})
		execPrefixed := f.spawn("exec-pfx", RoleWorker, "", func(r *SpawnMemberRequest) {
			r.Agent = "zero-token-gate-witness"
			r.Transport = TransportExec
			r.TaskPrefix = "exec_gate_"
			r.StartParked = true
		})
		ztWorker := f.spawn("zt-only", RoleWorker, "", func(r *SpawnMemberRequest) {
			r.QuotaClass = QuotaClassZeroToken
			r.StartParked = true
		})

		f.task("t_llm_untagged", "Implement Go module feature")
		f.task("t_req_agent", "Run brokered verify", func(r *CreateTaskRequest) {
			r.RequiredAgent = "brokered-verify-worker"
		})
		f.task("t_cap_tag", "Run tagged verification", func(r *CreateTaskRequest) {
			r.CapabilityTags = []string{"verify"}
		})
		f.task("exec_gate_1", "Run prefix-scoped exec gate")
		f.task("other_pfx_untagged", "Other prefix untagged LLM task")

		// Backdate FirstReadyAt so AllowPrefixStealAfterSec would allow stealing if not guarded.
		ls := f.live()
		oldReady := time.Now().UTC().Add(-1 * time.Hour)
		ls.mu.Lock()
		for _, tn := range []string{"t_llm_untagged", "other_pfx_untagged"} {
			mutateTaskForTest(ls, tn, func(task *TaskRecord) {
				task.FirstReadyAt = &oldReady
			})
		}
		// Ensure exec/zero_token members NEVER match untagged LLM tasks directly.
		for _, mem := range []*MemberRecord{
			ls.aggregate.Member(execParked.Name),
			ls.aggregate.Member(execPrefixed.Name),
			ls.aggregate.Member(ztWorker.Name),
		} {
			if memberMatchesTaskRequirements(mem, ls.aggregate.Task("t_llm_untagged")) {
				ls.mu.Unlock()
				t.Fatalf("exec/zero_token member @%s must NOT match untagged LLM task", mem.Name)
			}
			if memberMatchesTaskRequirements(mem, ls.aggregate.Task("other_pfx_untagged")) {
				ls.mu.Unlock()
				t.Fatalf("exec/zero_token member @%s must NOT match unrelated prefix untagged task", mem.Name)
			}
		}
		// Targeted tasks MUST still match their qualifying Style #3 members.
		if !memberMatchesTaskRequirements(ls.aggregate.Member(execParked.Name), ls.aggregate.Task("t_req_agent")) {
			ls.mu.Unlock()
			t.Fatal("expected brokered-verify-worker to match RequiredAgent task")
		}
		if !memberMatchesTaskRequirements(ls.aggregate.Member(execParked.Name), ls.aggregate.Task("t_cap_tag")) {
			ls.mu.Unlock()
			t.Fatal("expected brokered-verify-worker to match CapabilityTags task")
		}
		if !memberMatchesTaskRequirements(ls.aggregate.Member(execPrefixed.Name), ls.aggregate.Task("exec_gate_1")) {
			ls.mu.Unlock()
			t.Fatal("expected TaskPrefix exec member to match matching prefix task")
		}

		_ = f.mgr.autoDispatchUnlockedLocked(ls, false)
		ls.mu.Unlock()

		st := f.state()
		wantEq(t, st.Tasks["t_llm_untagged"].Status, TaskStatusUnclaimed, "untagged LLM task must remain unclaimed without LLM workers")
		wantEq(t, st.Tasks["other_pfx_untagged"].Status, TaskStatusUnclaimed, "other-prefix untagged LLM task must remain unclaimed")
		wantEq(t, st.Tasks["exec_gate_1"].Assignee, execPrefixed.Name, "exec_gate_1 dispatched to prefixed exec worker")
		if st.Tasks["t_req_agent"].Assignee != execParked.Name && st.Tasks["t_cap_tag"].Assignee != execParked.Name {
			t.Fatalf("expected exec-bv to receive a targeted task (req_agent=%q cap_tag=%q)",
				st.Tasks["t_req_agent"].Assignee, st.Tasks["t_cap_tag"].Assignee)
		}

		// ClaimNextReady and MarkWait auto-steal from zero_token worker must also skip untagged LLM tasks.
		cnr, err := f.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: ztWorker.ConversationID})
		noErr(t, err, "ClaimNextReady(zt-only)")
		wantTrue(t, !cnr.Claimed && cnr.QueueEmpty, "expected zt-only ClaimNextReady QueueEmpty on untagged LLM tasks, got %+v", cnr)

		wr, err := f.mgr.MarkWait(f.id, ztWorker.ConversationID, WakeModeMentions)
		noErr(t, err, "MarkWait(zt-only)")
		wantTrue(t, wr.Parked, "expected zt-only MarkWait to park instead of stealing untagged LLM task, got %+v", wr)

		// Once an LLM worker joins, autoDispatch assigns the untagged LLM task to it.
		llmW := f.spawn("llm-w1", RoleWorker, "", func(r *SpawnMemberRequest) {
			r.Agent = "nexum-worker"
			r.StartParked = true
		})
		ls.mu.Lock()
		_ = f.mgr.autoDispatchUnlockedLocked(ls, false)
		ls.mu.Unlock()
		wantEq(t, f.state().Tasks["t_llm_untagged"].Assignee, llmW.Name, "untagged LLM task dispatched to LLM worker")
	})

	t.Run("BrokeredVerifyWorkerMapsToTaskKindBuildTest", func(t *testing.T) {
		fed := &modeATaskProfileFed{}
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-sg-bv", "Brokered Verify Profile", "Map brokered-verify-worker to TaskKindBuildTest",
		)
		f.mgr.SetFederationDispatcher(fed)

		// Case 1: Task has RequiredAgent='brokered-verify-worker' without heavy keywords in name/purpose.
		f.task("t_verify_plain", "Check artifact output", func(r *CreateTaskRequest) {
			r.RequiredAgent = "brokered-verify-worker"
		})
		f.spawn("bv-from-task", RoleWorker, "", func(r *SpawnMemberRequest) {
			r.Transport = TransportAuto
			r.PlacementPolicy = PlacementPolicyPreferMesh
			r.TaskName = "t_verify_plain"
		})
		req1, ok1 := fed.lastReq()
		wantTrue(t, ok1, "expected SelectHostForTaskProfile call for task RequiredAgent=brokered-verify-worker")
		wantEq(t, req1.TaskKind, TaskKindBuildTest, "TaskKind for task RequiredAgent=brokered-verify-worker")

		// Case 2: Spawn explicitly specifies Agent='brokered-verify-worker' with TransportAuto.
		f.spawn("bv-from-agent", RoleWorker, "", func(r *SpawnMemberRequest) {
			r.Agent = "brokered-verify-worker"
			r.Transport = TransportAuto
			r.PlacementPolicy = PlacementPolicyPreferMesh
		})
		req2, ok2 := fed.lastReq()
		wantTrue(t, ok2, "expected SelectHostForTaskProfile call for Agent=brokered-verify-worker")
		wantEq(t, req2.TaskKind, TaskKindBuildTest, "TaskKind for Agent=brokered-verify-worker")
	})
}

func TestSpecialistGuards_PermitSteerL3L5CapAndPermissionNormalization(t *testing.T) {
	// 1. NormalizeMemberPermissions accepts PermitSteer, deduplicates, and rejects unknown grants.
	perms, err := NormalizeMemberPermissions([]string{" STEER_L3_L5 ", PermitAssignWitnesses, PermitSteer, ""})
	noErr(t, err, "NormalizeMemberPermissions")
	wantTrue(t, slices.Equal(perms, []string{PermitSteer, PermitAssignWitnesses}), "normalized perms=%v", perms)
	if _, badErr := NormalizeMemberPermissions([]string{"steer_l1_l2"}); badErr == nil {
		t.Fatal("expected unknown permission error")
	}

	f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
		"conv-coord-steer-cap", "Steering L3..L5 Cap", "Enforce PermitSteer and L3..L5 cap",
		func(r *InitSwarmRequest) {
			r.ConstitutionalL0 = "Immutable L0 rule"
		},
	)
	opNoPerm := f.spawn("op-noperm", RoleOperator, "", func(r *SpawnMemberRequest) { r.StartParked = true })
	opPerm := f.spawn("op-perm", RoleOperator, "", func(r *SpawnMemberRequest) {
		r.Permissions = []string{PermitSteer}
		r.StartParked = true
	})

	// 2. collectSteerAuthoritiesLocked includes coordinator + op-perm, NEVER op-noperm.
	ls := f.live()
	ls.mu.RLock()
	auths := ls.collectSteerAuthoritiesLocked()
	_, okCoord, _ := ls.vault.PublicKey(RoleCoordinator)
	opPermPub, okOpPerm, _ := ls.vault.PublicKey(opPerm.Name)
	opNoPermPub, okOpNoPerm, _ := ls.vault.PublicKey(opNoPerm.Name)
	if !canIssueSteerDirective(ls.aggregate.Member(RoleCoordinator)) {
		ls.mu.RUnlock()
		t.Fatal("expected coordinator allowed to issue steer directives")
	}
	if !canIssueSteerDirective(ls.aggregate.Member(opPerm.Name)) {
		ls.mu.RUnlock()
		t.Fatal("expected operator with PermitSteer allowed to issue steer directives")
	}
	if canIssueSteerDirective(ls.aggregate.Member(opNoPerm.Name)) {
		ls.mu.RUnlock()
		t.Fatal("expected operator without PermitSteer denied")
	}
	ls.mu.RUnlock()
	wantTrue(t, okCoord && okOpPerm && okOpNoPerm, "expected vault keys")
	hasPub := func(id string) bool {
		return slices.ContainsFunc(auths, func(a nex.SteerAuthority) bool { return a.Key.ID() == id })
	}
	wantTrue(t, hasPub(opPermPub.ID()), "expected op-perm in steer authorities")
	wantTrue(t, !hasPub(opNoPermPub.ID()), "expected op-noperm excluded from steer authorities")

	// 3. Operator without PermitSteer fails closed across L1..L5, and L0 returns ErrConstitutionalLock.
	for _, layer := range []int{3, 4, 5} {
		_, sErr := f.mgr.Steer(SteerRequest{
			SwarmID: f.id, CallerConvID: opNoPerm.ConversationID, Action: "set",
			Layer: nx456IntPtr(layer), Content: "unauthorized",
		})
		if sErr == nil || !errors.Is(sErr, nex.ErrSteerUnauthorized) {
			t.Fatalf("expected ErrSteerUnauthorized for op-noperm at L%d, got %v", layer, sErr)
		}
	}
	if _, l0Err := f.mgr.Steer(SteerRequest{
		SwarmID: f.id, CallerConvID: opPerm.ConversationID, Action: "set",
		Layer: nx456IntPtr(0), Content: "override L0",
	}); l0Err == nil || !errors.Is(l0Err, nex.ErrConstitutionalLock) {
		t.Fatalf("expected ErrConstitutionalLock on L0 set, got %v", l0Err)
	}

	// 4. Coordinator sets L1 & L2; PermitSteer operator CANNOT set L1/L2, CANNOT overwrite/revoke L1/L2.
	if _, err := f.mgr.Steer(SteerRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Action: "set",
		DirectiveID: "coord-l1", Layer: nx456IntPtr(1), Content: "Coordinator L1",
	}); err != nil {
		t.Fatalf("coord set L1: %v", err)
	}
	if _, err := f.mgr.Steer(SteerRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Action: "set",
		DirectiveID: "coord-l2", Layer: nx456IntPtr(2), Content: "Coordinator L2",
	}); err != nil {
		t.Fatalf("coord set L2: %v", err)
	}
	for _, layer := range []int{1, 2} {
		if _, err := f.mgr.Steer(SteerRequest{
			SwarmID: f.id, CallerConvID: opPerm.ConversationID, Action: "set",
			DirectiveID: "bad-op", Layer: nx456IntPtr(layer), Content: "escalate",
		}); err == nil || !errors.Is(err, nex.ErrSteerUnauthorized) {
			t.Fatalf("expected ErrSteerUnauthorized for PermitSteer op at L%d, got %v", layer, err)
		}
	}
	for _, req := range []SteerRequest{
		{SwarmID: f.id, CallerConvID: opPerm.ConversationID, Action: "revoke", DirectiveID: "coord-l1"},
		{SwarmID: f.id, CallerConvID: opPerm.ConversationID, Action: "revoke", DirectiveID: "coord-l2", Layer: nx456IntPtr(3)},
		{SwarmID: f.id, CallerConvID: opPerm.ConversationID, Action: "set", DirectiveID: "coord-l1", Layer: nx456IntPtr(3), Content: "shadow L1"},
	} {
		if _, err := f.mgr.Steer(req); err == nil || !errors.Is(err, nex.ErrSteerUnauthorized) {
			t.Fatalf("expected ErrSteerUnauthorized on cross-layer L1/L2 tamper %+v, got %v", req, err)
		}
	}

	// 5. PermitSteer operator CAN set, compose, and revoke across L3..L5.
	for _, layer := range []int{3, 4, 5} {
		id := "op-l" + string(rune('0'+layer))
		if _, err := f.mgr.Steer(SteerRequest{
			SwarmID: f.id, CallerConvID: opPerm.ConversationID, Action: "set",
			DirectiveID: id, Layer: nx456IntPtr(layer), Content: "Operator guidance " + id,
		}); err != nil {
			t.Fatalf("PermitSteer op set L%d: %v", layer, err)
		}
	}
	comp, err := f.mgr.Steer(SteerRequest{SwarmID: f.id, CallerConvID: f.coordConv, Action: "compose", Member: opPerm.Name})
	noErr(t, err, "compose")
	wantEq(t, len(comp.Layers), 5, "composed layer count (L1..L5)")

	if _, err := f.mgr.Steer(SteerRequest{
		SwarmID: f.id, CallerConvID: opPerm.ConversationID, Action: "revoke", DirectiveID: "op-l5",
	}); err != nil {
		t.Fatalf("PermitSteer op revoke L5: %v", err)
	}
	compAfter, err := f.mgr.Steer(SteerRequest{SwarmID: f.id, CallerConvID: f.coordConv, Action: "compose", Member: opPerm.Name})
	noErr(t, err, "compose after revoke")
	wantEq(t, len(compAfter.Layers), 4, "composed layer count after L5 revoke")

	// 6. Forged L2 directive signed by op-perm in persisted state MUST fail verification on list & compose!
	ls.mu.Lock()
	opID, _, _, _ := ls.vault.Identity(opPerm.Name)
	forgedPayload := "forged L2 by operator"
	forgedSum := sha256.Sum256([]byte(forgedPayload))
	forgedDir := nex.SteerDirective{
		DirectiveID:   "forged-l2",
		Epoch:         ls.aggregate.SteeringEpoch() + 1,
		Layer:         2,
		Op:            nex.SteerAppend,
		PayloadSHA256: hex.EncodeToString(forgedSum[:]),
	}
	forgedSigned, sErr := nex.SignSteerDirective(opID, forgedDir)
	noErr(t, sErr, "SignSteerDirective forged")
	mutateMetadataForTest(ls, func(st *SwarmSnapshot) {
		st.SteeringDirectives = append(st.SteeringDirectives, PersistedSteerDirective{
			Signed: forgedSigned, Content: forgedPayload, Author: opPerm.Name, CreatedAt: time.Now().UTC(),
		})
		st.SteeringEpoch++
	})
	ls.mu.Unlock()

	listRes, err := f.mgr.Steer(SteerRequest{SwarmID: f.id, CallerConvID: f.coordConv, Action: "list"})
	noErr(t, err, "list")
	lastEntry := listRes.Directives[len(listRes.Directives)-1]
	wantTrue(t, !lastEntry.Verified && strings.Contains(lastEntry.VerifyError, nex.ErrSteerUnauthorized.Error()),
		"expected forged L2 operator directive rejected in list, got %+v", lastEntry)
	compForged, err := f.mgr.Steer(SteerRequest{SwarmID: f.id, CallerConvID: f.coordConv, Action: "compose", Member: opPerm.Name})
	noErr(t, err, "compose forged")
	for _, cl := range compForged.Layers {
		if cl.DirectiveID == "forged-l2" {
			t.Fatalf("forged-l2 MUST be excluded from composed stack: %+v", compForged.Layers)
		}
	}
}

func TestSpecialistGuards_AutoPausePolicy(t *testing.T) {
	t.Run("DefaultZeroDisabled", func(t *testing.T) {
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-ap-zero", "AutoPause Zero Disabled", "Zero AutoPausePolicy never pauses",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(true)
			},
		)
		f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.task("t_fail", "Failing task")
		f.task("t_next", "Next task")
		f.claim("t_fail", w1.Name)
		if _, err := f.mgr.ResolveTask(ResolveTaskRequest{
			SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_fail", Outcome: "incomplete", Reason: "failed",
		}); err != nil {
			t.Fatal(err)
		}
		// ResolveTask(incomplete) already triggers post-settlement auto-dispatch; verify zero policy didn't pause.
		wantTrue(t, !f.state().Paused, "expected zero AutoPausePolicy NOT to pause")
		wantEq(t, f.state().Tasks["t_next"].Assignee, w1.Name, "expected t_next dispatched when AutoPausePolicy is disabled")
	})

	t.Run("MaxFailedTasksTripsAtomicPauseHazardAndCoordinatorWake", func(t *testing.T) {
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-ap-fail", "AutoPause MaxFailedTasks", "Trip on MaxFailedTasks",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(true)
				r.AutoPausePolicy = &AutoPausePolicy{MaxFailedTasks: 1}
			},
		)
		snap, ok := f.mgr.GetSwarm(f.id)
		wantTrue(t, ok && snap.AutoPausePolicy != nil && snap.AutoPausePolicy.MaxFailedTasks == 1, "expected AutoPausePolicy persisted on SwarmSnapshot")

		f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.task("t_fail", "Failing task")
		f.task("t_ready", "Should not dispatch after trip")
		f.claim("t_fail", w1.Name)

		ls := f.live()
		ls.mu.Lock()
		mutateTaskForTest(ls, "t_fail", func(task *TaskRecord) {
			task.Status = TaskStatusRejected
		})
		wakes := f.mgr.autoDispatchUnlockedLocked(ls, false)
		ls.mu.Unlock()

		wantTrue(t, f.state().Paused, "expected Paused=true after MaxFailedTasks tripped")
		wantEq(t, f.state().Tasks["t_ready"].Status, TaskStatusUnclaimed, "t_ready must NOT dispatch when AutoPausePolicy trips")
		wantTrue(t, len(wakes) == 1 && wakes[0].memberName == RoleCoordinator && wakes[0].urgent,
			"expected urgent @coordinator wakeRequest, got %+v", wakes)

		boardRes, err := f.mgr.ReadBoardWithOptions(ReadBoardOptions{
			SwarmID: f.id, CallerConvID: f.coordConv, Channel: DefaultChannelHazards, Limit: 20,
		})
		noErr(t, err, "ReadBoardWithOptions hazards")
		wantTrue(t, slices.ContainsFunc(boardRes.Entries, func(e BoardEntry) bool {
			return e.Action == "auto_paused" && e.Channel == DefaultChannelHazards && slices.Contains(e.Mentions, RoleCoordinator)
		}), "expected #hazards auto_paused board post mentioning @coordinator, got %+v", boardRes.Entries)

		// Subsequent autoDispatchUnlockedLocked when already Paused must be an idempotent no-op (no duplicate #hazards).
		ls.mu.Lock()
		wakes2 := f.mgr.autoDispatchUnlockedLocked(ls, false)
		ls.mu.Unlock()
		wantEq(t, len(wakes2), 0, "expected 0 wakes while already paused")

		// ClaimNextReady must also refuse while paused.
		cnr, err := f.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f.id, CallerConvID: w1.ConversationID})
		noErr(t, err, "ClaimNextReady while paused")
		wantTrue(t, !cnr.Claimed && cnr.QueueEmpty, "expected QueueEmpty while paused")
	})

	t.Run("MaxIssueRatioAndTamperedRationale", func(t *testing.T) {
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-ap-ratio", "AutoPause Ratio & Tamper", "Trip on MaxIssueRatio and PauseOnTamperedRationale",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(true)
				r.AutoPausePolicy = &AutoPausePolicy{
					MaxIssueRatio:            0.50,
					PauseOnTamperedRationale: true,
				}
			},
		)
		f.spawn("v1", RoleVerifier, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		w1 := f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.task("t1", "Task 1")
		f.task("t2", "Task 2")
		f.task("t3", "Task 3")
		f.task("t4", "Task 4")

		// 1/4 = 0.25 < 0.50 -> MUST NOT pause!
		ls := f.live()
		ls.mu.Lock()
		mutateTaskForTest(ls, "t1", func(task *TaskRecord) {
			task.Status = TaskStatusBlocked
		})
		wakesBelow := f.mgr.autoDispatchUnlockedLocked(ls, false)
		ls.mu.Unlock()
		wantTrue(t, !f.state().Paused, "0.25 < 0.50 must not trip AutoPausePolicy")
		wantTrue(t, len(wakesBelow) == 1 && wakesBelow[0].memberName == w1.Name, "expected normal worker dispatch below threshold, got %+v", wakesBelow)

		// 2/4 = 0.50 >= 0.50 -> MUST trip!
		ls.mu.Lock()
		mutateTaskForTest(ls, "t2", func(task *TaskRecord) {
			task.Status = TaskStatusIncomplete
		})
		wakesAt := f.mgr.autoDispatchUnlockedLocked(ls, false)
		ls.mu.Unlock()
		wantTrue(t, f.state().Paused, "0.50 >= 0.50 must trip AutoPausePolicy")
		wantTrue(t, len(wakesAt) == 1 && wakesAt[0].memberName == RoleCoordinator, "expected coordinator wake, got %+v", wakesAt)

		// Resume, clear task issues, and verify PauseOnTamperedRationale trips on Accord.TamperedRationales > 0!
		if _, err := f.mgr.SetSwarmPaused(f.id, f.coordConv, false, "cleared task issues"); err != nil {
			t.Fatal(err)
		}
		ls.mu.Lock()
		mutateTaskForTest(ls, "t1", func(task *TaskRecord) {
			task.Status = TaskStatusAccepted
		})
		mutateTaskForTest(ls, "t2", func(task *TaskRecord) {
			task.Status = TaskStatusAccepted
		})
		ls.aggregate.SetPaused(false)
		accords := ls.aggregate.Accords().Snapshot()
		if accords == nil {
			accords = make(map[string]*AccordRecord)
		}
		accords["g_tamper"] = &AccordRecord{
			GateID:             "g_tamper",
			AccordID:           "acc_tamper",
			Phase:              nex.AccordPhaseDecided,
			TamperedRationales: 1,
		}
		order := ls.aggregate.Accords().Order()
		if !slices.Contains(order, "g_tamper") {
			order = append(order, "g_tamper")
		}
		ls.aggregate.Accords().Restore(accords, order)
		wakesTamper := f.mgr.autoDispatchUnlockedLocked(ls, false)
		ls.mu.Unlock()
		wantTrue(t, f.state().Paused, "PauseOnTamperedRationale must trip when TamperedRationales > 0")
		wantTrue(t, len(wakesTamper) == 1 && wakesTamper[0].memberName == RoleCoordinator, "expected coordinator wake on tamper, got %+v", wakesTamper)
	})

	t.Run("ClaimNextReadyAndMarkWaitTriggerAutoPause", func(t *testing.T) {
		f1 := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-ap-cnr", "AutoPause ClaimNextReady", "Trip AutoPausePolicy in ClaimNextReady",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(true)
				r.AutoPausePolicy = &AutoPausePolicy{MaxFailedTasks: 1}
			},
		)
		w1 := f1.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f1.task("t_fail", "Failed task")
		f1.task("t_ready", "Ready task")
		ls1 := f1.live()
		ls1.mu.Lock()
		mutateTaskForTest(ls1, "t_fail", func(task *TaskRecord) {
			task.Status = TaskStatusRejected
		})
		ls1.mu.Unlock()

		cnr, err := f1.mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: f1.id, CallerConvID: w1.ConversationID})
		noErr(t, err, "ClaimNextReady")
		wantTrue(t, !cnr.Claimed && cnr.QueueEmpty, "expected ClaimNextReady QueueEmpty on auto-pause, got %+v", cnr)
		wantTrue(t, f1.state().Paused, "expected ClaimNextReady to trip Paused=true")
		wantEq(t, f1.state().Tasks["t_ready"].Status, TaskStatusUnclaimed, "t_ready must stay unclaimed after ClaimNextReady auto-pause")

		f2 := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-ap-wait", "AutoPause MarkWait", "Trip AutoPausePolicy in MarkWait",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(true)
				r.AutoPausePolicy = &AutoPausePolicy{MaxFailedTasks: 1}
			},
		)
		w2 := f2.spawn("w2", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f2.task("t_fail", "Failed task")
		f2.task("t_ready", "Ready task")
		ls2 := f2.live()
		ls2.mu.Lock()
		mutateTaskForTest(ls2, "t_fail", func(task *TaskRecord) {
			task.Status = TaskStatusRejected
		})
		ls2.mu.Unlock()

		wr, err := f2.mgr.MarkWait(f2.id, w2.ConversationID, WakeModeMentions)
		noErr(t, err, "MarkWait")
		wantTrue(t, wr.Parked, "expected MarkWait to park when AutoPausePolicy trips, got %+v", wr)
		wantTrue(t, f2.state().Paused, "expected MarkWait to trip Paused=true")
		wantEq(t, f2.state().Tasks["t_ready"].Status, TaskStatusUnclaimed, "t_ready must stay unclaimed after MarkWait auto-pause")
		boardRes, err := f2.mgr.ReadBoardWithOptions(ReadBoardOptions{
			SwarmID: f2.id, CallerConvID: f2.coordConv, Channel: DefaultChannelHazards, Limit: 20,
		})
		noErr(t, err, "ReadBoardWithOptions hazards")
		wantTrue(t, slices.ContainsFunc(boardRes.Entries, func(e BoardEntry) bool {
			return e.Action == "auto_paused" && e.Channel == DefaultChannelHazards
		}), "expected #hazards auto_paused entry after MarkWait trip, got %+v", boardRes.Entries)
	})

	t.Run("ConcurrentAutoDispatchRaceSafety", func(t *testing.T) {
		f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
			"conv-coord-ap-race", "AutoPause Race", "Concurrent autoDispatch safety",
			func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(true)
				r.AutoPausePolicy = &AutoPausePolicy{MaxFailedTasks: 1}
			},
		)
		f.spawn("w1", RoleWorker, "", func(r *SpawnMemberRequest) { r.StartParked = true })
		f.task("t1", "Failed")
		ls := f.live()
		ls.mu.Lock()
		mutateTaskForTest(ls, "t1", func(task *TaskRecord) {
			task.Status = TaskStatusRejected
		})
		ls.mu.Unlock()

		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ls.mu.Lock()
				_ = f.mgr.autoDispatchUnlockedLocked(ls, false)
				ls.mu.Unlock()
			}()
		}
		wg.Wait()
		wantTrue(t, f.state().Paused, "expected Paused=true after concurrent autoDispatch")
		boardRes, err := f.mgr.ReadBoardWithOptions(ReadBoardOptions{
			SwarmID: f.id, CallerConvID: f.coordConv, Channel: DefaultChannelHazards, Limit: 50,
		})
		noErr(t, err, "ReadBoardWithOptions")
		autoPausedCount := 0
		for _, e := range boardRes.Entries {
			if e.Action == "auto_paused" {
				autoPausedCount++
			}
		}
		wantEq(t, autoPausedCount, 1, "expected exactly 1 #hazards auto_paused entry")
	})
}

func TestSpecialistGuards_WaitForV120Parity(t *testing.T) {
	now := time.Date(2026, 12, 11, 20, 0, 0, 0, time.UTC)

	// 1. Verify all v1.2.0 terminal statuses.
	for _, st := range []string{
		TaskStatusAccepted, TaskStatusRejected, TaskStatusIncomplete,
		TaskStatusSkipped, TaskStatusCancelled, TaskStatusSuperseded,
		TaskStatusBypassed, TaskStatusBlocked,
	} {
		wantTrue(t, isWaitForTerminalTaskStatus(st), "expected terminal %q", st)
	}
	for _, st := range []string{
		TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusWaitingPaths,
		TaskStatusWaitingHold, TaskStatusUnclaimed, TaskStatusActive,
		TaskStatusReported, TaskStatusReviewed,
	} {
		wantTrue(t, !isWaitForTerminalTaskStatus(st), "expected non-terminal %q", st)
	}

	// 2. Verify on_skip='continue' unblocks downstream for skipped/cancelled/superseded/bypassed,
	// while strict deps and blocked/rejected deps still emit blocked_by_terminal_dep.
	snapSkip := &SwarmSnapshot{
		SwarmID: "swm-wf-onskip", Status: SwarmStatusActive, UpdatedAt: now,
		TaskOrder: []string{
			"up_skip", "up_cancel", "up_super", "up_bypass", "up_blocked",
			"down_ok", "down_strict_fail", "down_blocked_fail",
		},
		Tasks: map[string]*TaskRecord{
			"up_skip":    {Name: "up_skip", Status: TaskStatusSkipped, UpdatedAt: now},
			"up_cancel":  {Name: "up_cancel", Status: TaskStatusCancelled, UpdatedAt: now},
			"up_super":   {Name: "up_super", Status: TaskStatusSuperseded, UpdatedAt: now},
			"up_bypass":  {Name: "up_bypass", Status: TaskStatusBypassed, UpdatedAt: now},
			"up_blocked": {Name: "up_blocked", Status: TaskStatusBlocked, UpdatedAt: now},
			"down_ok": {
				Name: "down_ok", Status: TaskStatusUnclaimed, UpdatedAt: now,
				PendingDeps: []PendingTaskDep{
					{TaskName: "up_skip", Outcome: nex.TaskAccepted, OnSkip: "continue"},
					{TaskName: "up_cancel", Outcome: nex.TaskAccepted, OnSkip: "continue"},
					{TaskName: "up_super", Outcome: nex.TaskAccepted, OnSkip: "continue"},
					{TaskName: "up_bypass", Outcome: nex.TaskAccepted, OnSkip: "continue"},
				},
			},
			"down_strict_fail": {
				Name: "down_strict_fail", Status: TaskStatusWaitingDeps, UpdatedAt: now,
				PendingDeps: []PendingTaskDep{{TaskName: "up_skip", Outcome: nex.TaskAccepted}},
			},
			"down_blocked_fail": {
				Name: "down_blocked_fail", Status: TaskStatusWaitingDeps, UpdatedAt: now,
				PendingDeps: []PendingTaskDep{{TaskName: "up_blocked", Outcome: nex.TaskAccepted, OnSkip: "continue"}},
			},
		},
	}
	repSkip := BuildWaitForGraph(snapSkip, now, 5*time.Minute)
	wantTrue(t, !repSkip.Healthy, "expected blocked_by_terminal_dep stalls for strict & blocked deps")
	blockedNodes := make(map[string]bool)
	for _, st := range repSkip.Stalls {
		if st.Kind == "blocked_by_terminal_dep" {
			blockedNodes[st.Node] = true
		}
	}
	wantTrue(t, !blockedNodes["task:down_ok"], "on_skip=continue downstream must NOT be flagged blocked_by_terminal_dep")
	wantTrue(t, blockedNodes["task:down_strict_fail"], "strict skipped upstream MUST flag blocked_by_terminal_dep")
	wantTrue(t, blockedNodes["task:down_blocked_fail"], "blocked upstream MUST NOT be waived by on_skip=continue")

	// 3. Verify aged waiting_hold, fresh waiting_hold, and mcp_detached assignee/witness stalls.
	snapStalls := &SwarmSnapshot{
		SwarmID: "swm-wf-stalls", Status: SwarmStatusActive, UpdatedAt: now,
		Members: map[string]*MemberRecord{
			"w-det": {Name: "w-det", Role: RoleWorker, State: MemberStateMCPDetached, LastActiveAt: now.Add(-10 * time.Minute)},
			"v-det": {Name: "v-det", Role: RoleVerifier, State: MemberStateMCPDetached, LastActiveAt: now.Add(-10 * time.Minute)},
		},
		TaskOrder: []string{"t_hold_aged", "t_hold_fresh", "t_hold_down", "t_det_active", "t_det_rep"},
		Tasks: map[string]*TaskRecord{
			"t_hold_aged":  {Name: "t_hold_aged", Status: TaskStatusWaitingHold, UpdatedAt: now.Add(-8 * time.Minute)},
			"t_hold_fresh": {Name: "t_hold_fresh", Status: TaskStatusWaitingHold, UpdatedAt: now.Add(-30 * time.Second)},
			"t_hold_down":  {Name: "t_hold_down", Status: TaskStatusWaitingDeps, PendingDeps: []PendingTaskDep{{TaskName: "t_hold_aged"}}, UpdatedAt: now},
			"t_det_active": {Name: "t_det_active", Status: TaskStatusActive, Assignee: "w-det", UpdatedAt: now},
			"t_det_rep":    {Name: "t_det_rep", Status: TaskStatusReported, Assignee: "w-det", RequiredWitnesses: []string{"v-det"}, UpdatedAt: now},
		},
	}
	repStalls := BuildWaitForGraph(snapStalls, now, 5*time.Minute)
	wantTrue(t, !repStalls.Healthy, "expected stalls for aged waiting_hold and mcp_detached")
	var holdAgedFound, holdFreshFound, detAssigneeFound, detWitnessFound bool
	for _, st := range repStalls.Stalls {
		switch {
		case st.Kind == "stalled_task" && st.Node == "task:t_hold_aged":
			holdAgedFound = true
			wantTrue(t, slices.Contains(st.ImpactedNodes, "task:t_hold_down"), "expected t_hold_down impacted by aged waiting_hold, got %v", st.ImpactedNodes)
		case st.Kind == "stalled_task" && st.Node == "task:t_hold_fresh":
			holdFreshFound = true
		case st.Kind == "orphan_assignee" && st.Node == "task:t_det_active" && strings.Contains(st.Detail, MemberStateMCPDetached):
			detAssigneeFound = true
		case st.Kind == "orphan_witness" && st.Node == "task:t_det_rep" && strings.Contains(st.Detail, MemberStateMCPDetached):
			detWitnessFound = true
		}
	}
	wantTrue(t, holdAgedFound, "expected aged waiting_hold flagged as stalled_task: %+v", repStalls.Stalls)
	wantTrue(t, !holdFreshFound, "expected fresh waiting_hold NOT flagged as stalled_task: %+v", repStalls.Stalls)
	wantTrue(t, detAssigneeFound, "expected mcp_detached assignee flagged: %+v", repStalls.Stalls)
	wantTrue(t, detWitnessFound, "expected mcp_detached witness flagged: %+v", repStalls.Stalls)

	// 4. Verify zombie Paused swarm detection vs fresh Paused swarm.
	snapFreshPaused := &SwarmSnapshot{
		SwarmID: "swm-fresh-paused", Status: SwarmStatusActive, Paused: true, UpdatedAt: now.Add(-1 * time.Minute),
		TaskOrder: []string{"t1"}, Tasks: map[string]*TaskRecord{"t1": {Name: "t1", Status: TaskStatusUnclaimed, UpdatedAt: now.Add(-1 * time.Minute)}},
	}
	repFresh := BuildWaitForGraph(snapFreshPaused, now, 5*time.Minute)
	wantTrue(t, repFresh.Healthy, "freshly paused swarm must not trigger zombie paused_swarm stall: %+v", repFresh.Stalls)

	snapZombiePaused := &SwarmSnapshot{
		SwarmID: "swm-zombie-paused", Status: SwarmStatusActive, Paused: true, UpdatedAt: now.Add(-15 * time.Minute),
		TaskOrder: []string{"t1"}, Tasks: map[string]*TaskRecord{"t1": {Name: "t1", Status: TaskStatusUnclaimed, UpdatedAt: now.Add(-1 * time.Minute)}},
	}
	repZombie := BuildWaitForGraph(snapZombiePaused, now, 5*time.Minute)
	wantTrue(t, !repZombie.Healthy, "zombie Paused swarm must be flagged unhealthy")
	wantTrue(t, slices.ContainsFunc(repZombie.Stalls, func(st WaitForStall) bool {
		return st.Kind == "paused_swarm" && st.Node == "swarm:swm-zombie-paused" && slices.Contains(st.ImpactedNodes, "task:t1")
	}), "expected paused_swarm stall impacting open task:t1, got %+v", repZombie.Stalls)
}

func TestSpecialistGuards_RecommendAtTaskCreationAndSmallSwarmCap(t *testing.T) {
	reg, err := LoadAgentRegistry(filepath.Join("..", "..", "agents"))
	noErr(t, err, "LoadAgentRegistry")
	for i := range reg.inventory {
		if reg.inventory[i].ID == "zero-token-gate-witness" || reg.inventory[i].ID == "brokered-verify-worker" {
			reg.inventory[i].Available = true
		}
	}

	capped := reg.RecommendAgent(AgentFacts{
		ReconShard:       true,
		ReadOnlyTask:     true,
		TrivialTier:      true,
		SwarmTaskCount:   6,
		ActiveArchetypes: []string{"cross-repo-conductor", "workspace-conflict-arbiter", "batch-fast-witness", "context-compactor-reducer"},
	})
	wantEq(t, capped.SuggestedID, "", "small swarm at 4-archetype cap must suppress new optional specialist archetype")
	wantEq(t, capped.Excluded["micro-shard-scout"], "archetype_cap", "expected archetype_cap exclusion when >=4 archetypes active on <=6-task swarm")

	blocked := reg.RecommendAgent(AgentFacts{
		ExactDigest:        true,
		GateWitnessAllowed: false,
	})
	wantEq(t, blocked.Excluded["zero-token-gate-witness"], "exec_consent", "without exec consent or GateWitnessAllowed, executable witness must be blocked")

	witness := reg.RecommendAgent(AgentFacts{
		ExactDigest:        true,
		GateWitnessAllowed: true,
		SwarmTaskCount:     6,
		ActiveArchetypes:   []string{"cross-repo-conductor", "workspace-conflict-arbiter", "batch-fast-witness"},
	})
	wantEq(t, witness.Excluded["zero-token-gate-witness"], "", "auto-allowed single-digest zero-token-gate-witness must not be excluded")
	wantEq(t, witness.SuggestedID, "zero-token-gate-witness", "expected zero-token-gate-witness recommendation when singleDigest + GateWitnessAllowed")

	f := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor()).initSwarm(
		"conv-coord-sg-rec", "Task Creation Guard", "Verify explicit RequiredAgent is never mutated at task creation",
	)
	rec := f.task("t-explicit", "Verify command with pinned worker", func(r *CreateTaskRequest) {
		r.RequiredAgent = "nexum-worker"
	})
	wantEq(t, rec.RequiredAgent, "nexum-worker", "CreateTask must preserve explicit RequiredAgent without mutation")
}
