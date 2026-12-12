package swarm

import (
	"encoding/hex"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

func dagBoolPtr(v bool) *bool    { return &v }
func dagStrPtr(v string) *string { return &v }

func trustedAuthoritiesForTest(t *testing.T, mgr *Manager, swarmID string) map[string]nex.Public {
	t.Helper()
	ls, err := mgr.getLive(swarmID)
	noErr(t, err, "getLive trusted authorities")
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	return ls.trustedLifecycleAuthoritiesLocked()
}

func TestLifecycleReceipts_SignVerifyTamperRejection(t *testing.T) {
	h := newTestHarness(t)
	f := h.initSwarm("conv-coord-rec", "Lifecycle Receipts", "Verify Ed25519 TaskLifecycleReceipts")
	f.task("t1", "First task")
	f.task("t2", "Second task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"a.go"} })
	f.task("t3", "Third task", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t2", Outcome: nex.TaskAccepted, Slot: "output"}}
	})

	ls, err := h.mgr.getLive(f.id)
	noErr(t, err, "getLive")

	ls.mu.Lock()
	rec := ls.aggregate.Task("t1")
	now := time.Now().UTC()
	validSkipped, err := ls.signLifecycleReceiptLocked(RoleCoordinator, rec, TaskStatusUnclaimed, TaskStatusSkipped, "operator skip", "", "", now)
	trusted := ls.trustedLifecycleAuthoritiesLocked()
	ls.mu.Unlock()
	noErr(t, err, "signLifecycleReceiptLocked(skipped)")
	noErr(t, VerifyTaskLifecycleReceipt(validSkipped, trusted), "VerifyTaskLifecycleReceipt(skipped)")

	// Also verify CollectTrustedLifecycleAuthorities using GoalPlan.Spec.Planners offline.
	ls.mu.RLock()
	stores, _, rel, sErr := ls.residency.Acquire()
	ls.mu.RUnlock()
	noErr(t, sErr, "acquireSwarmStores")
	plan, pErr := stores.Goals.View(f.state().NexumGoalID)
	rel()
	noErr(t, pErr, "Goals.View")
	offlineTrusted := CollectTrustedLifecycleAuthorities(f.state(), plan.Spec.Planners...)
	noErr(t, VerifyTaskLifecycleReceipt(validSkipped, offlineTrusted), "offline planners trust anchor verify")

	// Generate a rogue foreign keypair to verify fail-closed trust-anchor enforcement.
	foreignID, err := nex.NewIdentity()
	noErr(t, err, "nex.NewIdentity foreign")
	foreignPub, err := foreignID.Public()
	noErr(t, err, "foreignID.Public")

	// Empty, nil, untrusted-only, or key-substituted trust maps must all fail closed.
	wantErr(t, VerifyTaskLifecycleReceipt(validSkipped, nil))
	wantErr(t, VerifyTaskLifecycleReceipt(validSkipped, map[string]nex.Public{}))
	wantErr(t, VerifyTaskLifecycleReceipt(validSkipped, map[string]nex.Public{foreignPub.ID(): foreignPub}))
	wantErr(t, VerifyTaskLifecycleReceipt(validSkipped, map[string]nex.Public{validSkipped.AuthorityPubID: foreignPub}))

	// Verify tamper rejection across every protected field + foreign re-signing forgery attack.
	mutations := []struct {
		name string
		edit func(r *TaskLifecycleReceipt)
	}{
		{"wrong_version", func(r *TaskLifecycleReceipt) { r.Version = 2 }},
		{"empty_swarm_id", func(r *TaskLifecycleReceipt) { r.SwarmID = "" }},
		{"tampered_swarm_id", func(r *TaskLifecycleReceipt) { r.SwarmID = "swm-other" }},
		{"tampered_task_name", func(r *TaskLifecycleReceipt) { r.TaskName = "t2" }},
		{"tampered_from_status", func(r *TaskLifecycleReceipt) { r.FromStatus = TaskStatusActive }},
		{"invalid_to_status", func(r *TaskLifecycleReceipt) { r.ToStatus = TaskStatusAccepted }},
		{"tampered_to_status", func(r *TaskLifecycleReceipt) { r.ToStatus = TaskStatusCancelled }},
		{"superseded_without_targets", func(r *TaskLifecycleReceipt) { r.ToStatus = TaskStatusSuperseded; r.SupersededBy = nil }},
		{"tampered_reason", func(r *TaskLifecycleReceipt) { r.Reason = "forged" }},
		{"tampered_actor", func(r *TaskLifecycleReceipt) { r.Actor = "mallory" }},
		{"mismatched_pub_id", func(r *TaskLifecycleReceipt) { r.AuthorityPubID = "deadbeef" }},
		{"zero_timestamp", func(r *TaskLifecycleReceipt) { r.Timestamp = time.Time{} }},
		{"empty_signature", func(r *TaskLifecycleReceipt) { r.Signature = "" }},
		{"bad_hex_signature", func(r *TaskLifecycleReceipt) { r.Signature = "zzzz" }},
		{"corrupt_signature_byte", func(r *TaskLifecycleReceipt) {
			b := []byte(r.Signature)
			if b[0] == 'a' {
				b[0] = 'b'
			} else {
				b[0] = 'a'
			}
			r.Signature = string(b)
		}},
		{"foreign_key_resigned_forgery", func(r *TaskLifecycleReceipt) {
			r.ToStatus = TaskStatusCancelled
			r.Reason = "attacker forged cancellation"
			r.AuthorityPub = foreignPub
			r.AuthorityPubID = foreignPub.ID()
			pre := taskLifecycleReceiptPreimage(*r)
			r.Signature = hex.EncodeToString(nex.Sign(foreignID, TaskLifecycleReceiptDomain, pre))
		}},
	}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			cp := cloneTaskLifecycleReceiptPtr(validSkipped)
			tc.edit(cp)
			wantErr(t, VerifyTaskLifecycleReceipt(cp, trusted))
		})
	}
	// Sanity-check that the foreign forgery actually carried a valid foreign signature
	// so only trust-anchor verification rejected it.
	forged := cloneTaskLifecycleReceiptPtr(validSkipped)
	forged.ToStatus = TaskStatusCancelled
	forged.Reason = "attacker forged cancellation"
	forged.AuthorityPub = foreignPub
	forged.AuthorityPubID = foreignPub.ID()
	forged.Signature = hex.EncodeToString(nex.Sign(foreignID, TaskLifecycleReceiptDomain, taskLifecycleReceiptPreimage(*forged)))
	wantErr(t, VerifyTaskLifecycleReceipt(forged, trusted))
	noErr(t, VerifyTaskLifecycleReceipt(forged, map[string]nex.Public{foreignPub.ID(): foreignPub}), "foreign self-signed verifies only under foreign trust map")

	wantErr(t, VerifyTaskLifecycleReceipt(nil, trusted))

	// Check CollectLifecycleReceipts ordering and deep cloning.
	_, err = h.mgr.SkipTask(SkipTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t2",
		SupersededBy: []string{"t1"},
		Reason:       "superseded by t1",
		Cascade:      true,
	})
	noErr(t, err, "SkipTask supersede t2")
	snap, ok := h.mgr.GetSwarm(f.id)
	wantTrue(t, ok, "GetSwarm")
	collected := CollectLifecycleReceipts(snap)
	wantEq(t, len(collected), 2, "t2 superseded + t3 bypassed receipts")
	for i := range collected {
		noErr(t, VerifyTaskLifecycleReceipt(&collected[i], trusted), "collected receipt verify")
	}
	wantEq(t, collected[0].TaskName, "t2", "first receipt")
	wantEq(t, collected[0].ToStatus, TaskStatusSuperseded, "t2 status")
	wantEq(t, collected[1].TaskName, "t3", "second receipt")
	wantEq(t, collected[1].ToStatus, TaskStatusBypassed, "t3 status")
	wantEq(t, collected[1].BypassedByTask, "t2", "t3 bypassed_by_task")
}

func TestRecoveryLineage_AndEffectiveProgress_Parity(t *testing.T) {
	// Status classification helpers.
	for _, st := range []string{
		TaskStatusAccepted, TaskStatusIncomplete, TaskStatusBlocked,
		TaskStatusSkipped, TaskStatusCancelled, TaskStatusSuperseded, TaskStatusBypassed,
	} {
		wantTrue(t, IsTaskTerminalStatus(st), "expected terminal %s", st)
	}
	for _, st := range []string{
		TaskStatusUnclaimed, TaskStatusActive, TaskStatusReported, TaskStatusReviewed,
		TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusWaitingPaths, TaskStatusWaitingHold, TaskStatusRejected,
	} {
		wantTrue(t, !IsTaskTerminalStatus(st), "expected non-terminal %s", st)
	}
	for _, st := range []string{TaskStatusSkipped, TaskStatusCancelled, TaskStatusSuperseded, TaskStatusBypassed} {
		wantTrue(t, IsTaskOmittedFromActiveTotal(st), "expected omitted %s", st)
	}
	for _, st := range []string{TaskStatusAccepted, TaskStatusIncomplete, TaskStatusBlocked, TaskStatusWaitingHold, TaskStatusActive} {
		wantTrue(t, !IsTaskOmittedFromActiveTotal(st), "expected non-omitted %s", st)
	}

	// Build a snapshot mixing:
	// - 8 accepted tasks
	// - 1 active task
	// - 1 held task (waiting_hold -> Held=1, Pending=1)
	// - 1 explicit skipped task
	// - 1 explicit superseded task (t_old -> t_new_ok)
	// - 1 legacy incomplete->incomplete recovery chain (legacy_v1 -> legacy_v2 -> leg_done_ok)
	//   plus downstream leg_down waiting_deps on legacy_v1 (bypassed via lineage!)
	// - 1 unresolved incomplete task inc_stuck blocking unrec_down (NOT bypassed; IssueCount=1!)
	snap := &SwarmSnapshot{
		SwarmID: "swm-progress",
		TaskOrder: []string{
			"a1", "a2", "a3", "a4", "a5", "a6", "a7", "a8",
			"run1", "hold1", "skip1", "sup_old",
			"legacy_v1", "legacy_v2", "leg_down", "inc_stuck", "unrec_down",
		},
		Tasks: map[string]*TaskRecord{
			"a1": {Name: "a1", Status: TaskStatusAccepted},
			"a2": {Name: "a2", Status: TaskStatusAccepted},
			"a3": {Name: "a3", Status: TaskStatusAccepted},
			"a4": {Name: "a4", Status: TaskStatusAccepted},
			"a5": {Name: "a5", Status: TaskStatusAccepted},
			"a6": {Name: "a6", Status: TaskStatusAccepted},
			"a7": {Name: "a7", Status: TaskStatusAccepted},
			"a8": {
				Name:        "a8",
				Status:      TaskStatusAccepted,
				PendingDeps: []PendingTaskDep{{TaskName: "legacy_v2", Outcome: nex.TaskOutcome(TaskStatusIncomplete)}},
			},
			"run1":    {Name: "run1", Status: TaskStatusActive},
			"hold1":   {Name: "hold1", Status: TaskStatusWaitingHold, HoldReason: "operator hold"},
			"skip1":   {Name: "skip1", Status: TaskStatusSkipped},
			"sup_old": {Name: "sup_old", Status: TaskStatusSuperseded, SupersededBy: []string{"a1"}},
			"legacy_v1": {
				Name: "legacy_v1", Status: TaskStatusIncomplete,
			},
			"legacy_v2": {
				Name:        "legacy_v2",
				Status:      TaskStatusIncomplete,
				PendingDeps: []PendingTaskDep{{TaskName: "legacy_v1", Outcome: nex.TaskOutcome(TaskStatusIncomplete)}},
			},
			"leg_down": {
				Name:        "leg_down",
				Status:      TaskStatusWaitingDeps,
				PendingDeps: []PendingTaskDep{{TaskName: "legacy_v1", Outcome: nex.TaskAccepted}},
			},
			"inc_stuck": {
				Name: "inc_stuck", Status: TaskStatusIncomplete,
			},
			"unrec_down": {
				Name:        "unrec_down",
				Status:      TaskStatusWaitingDeps,
				PendingDeps: []PendingTaskDep{{TaskName: "inc_stuck", Outcome: nex.TaskAccepted}},
			},
		},
	}

	lin := ComputeTaskRecoveryLineage(snap)
	wantEq(t, lin.SupersededBy["legacy_v2"], "a8", "direct incomplete recovery")
	wantEq(t, lin.SupersededBy["legacy_v1"], "a8", "transitive incomplete recovery fixpoint")
	wantEq(t, lin.SupersededBy["sup_old"], "a1", "explicit SupersededBy")
	wantEq(t, lin.BypassedBy["leg_down"].RecoveryTask, "a8", "downstream recovery bypass")
	_, hasUnrecBypass := lin.BypassedBy["unrec_down"]
	wantTrue(t, !hasUnrecBypass, "unrecovered incomplete downstream must NOT be auto-bypassed")

	stats := ComputeEffectiveTaskStats(snap)
	wantEq(t, stats.TotalTasks, 17, "TotalTasks")
	// Omitted ghost tasks: skip1 (skipped), sup_old (superseded), legacy_v1 (superseded), legacy_v2 (superseded), leg_down (bypassed) = 5
	wantEq(t, stats.Skipped, 5, "Skipped (omitted ghost count)")
	wantEq(t, stats.EffectiveTotal, 12, "EffectiveTotal")
	wantEq(t, len(stats.TaskBuckets), 12, "TaskBuckets excludes omitted tasks")
	wantEq(t, stats.Accepted, 8, "Accepted")
	wantEq(t, stats.Active, 1, "Active")
	wantEq(t, stats.Held, 1, "Held")
	wantEq(t, stats.Pending, 2, "Pending (hold1 + unrec_down)")
	wantEq(t, stats.Blocked, 1, "Blocked (inc_stuck)")
	wantEq(t, stats.Failed, 0, "Failed")
	wantEq(t, stats.IssueCount, 1, "IssueCount includes inc_stuck only, never superseded/bypassed/skipped")
	wantEq(t, stats.AllTaskBuckets["skip1"], "skipped", "skip1 bucket")
	wantEq(t, stats.AllTaskBuckets["sup_old"], "superseded", "sup_old bucket")
	wantEq(t, stats.AllTaskBuckets["legacy_v1"], "superseded", "legacy_v1 bucket")
	wantEq(t, stats.AllTaskBuckets["legacy_v2"], "superseded", "legacy_v2 bucket")
	wantEq(t, stats.AllTaskBuckets["leg_down"], "bypassed", "leg_down bucket")
}

func TestOrphanHints_NormalizedCoverage(t *testing.T) {
	snap := &SwarmSnapshot{
		SwarmID:   "swm-orphan",
		TaskOrder: []string{"t_done_dir", "t_done_file", "t_orphan_sub", "t_orphan_split", "t_partial", "t_active", "t_read_only"},
		Tasks: map[string]*TaskRecord{
			"t_done_dir":  {Name: "t_done_dir", Status: TaskStatusAccepted, OwnedPaths: []string{"internal/swarm/engine.go", "./internal/swarm/sub/"}},
			"t_done_file": {Name: "t_done_file", Status: TaskStatusAccepted, OwnedPaths: []string{"pkg/api/handler.go"}},
			"t_orphan_sub": {
				Name:       "t_orphan_sub",
				Status:     TaskStatusWaitingDeps,
				OwnedPaths: []string{"internal/swarm/sub/deep.go", "./internal/swarm/engine.go"},
			},
			"t_orphan_split": {
				Name:       "t_orphan_split",
				Status:     TaskStatusUnclaimed,
				OwnedPaths: []string{"pkg/api/handler.go"},
			},
			"t_partial": {
				Name:       "t_partial",
				Status:     TaskStatusUnclaimed,
				OwnedPaths: []string{"pkg/api/handler.go", "pkg/api/missing.go"},
			},
			"t_active": {
				Name:       "t_active",
				Status:     TaskStatusActive,
				OwnedPaths: []string{"internal/swarm/engine.go"},
			},
			"t_read_only": {
				Name:      "t_read_only",
				Status:    TaskStatusUnclaimed,
				ReadPaths: []string{"internal/swarm/engine.go"},
			},
		},
	}

	hints := DetectOrphanTaskHints(snap)
	wantEq(t, len(hints), 2, "expected 2 orphan hints (100%% covered unclaimed/waiting only)")
	wantEq(t, hints[0].TaskName, "t_orphan_sub", "hint[0]")
	wantTrue(t, slices.Equal(hints[0].CoveredByTasks, []string{"t_done_dir"}), "covered_by=%v", hints[0].CoveredByTasks)
	wantEq(t, hints[1].TaskName, "t_orphan_split", "hint[1]")
	wantTrue(t, slices.Equal(hints[1].CoveredByTasks, []string{"t_done_file"}), "covered_by=%v", hints[1].CoveredByTasks)
}

func TestDagSurgery_SkipSupersedeAndSoftDeps(t *testing.T) {
	h := newTestHarness(t, withTiming(25*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-skip", "Skip & SoftDeps", "Verify SkipTask, OnSkip=continue, Cascade, and Receipts", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
		r.AutoSettle = true
	})
	w := f.spawn("worker1", RoleWorker, "flash-next")
	v := f.spawn("witness1", RoleVerifier, "opus-high")

	f.task("t_soft_up", "Optional upstream check", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"witness1"}
	})
	f.task("t_soft_down", "Continue even if optional check skipped", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{
			Input:    "opt",
			TaskName: "t_soft_up",
			Outcome:  nex.TaskAccepted,
			Slot:     "output",
			OnSkip:   "continue",
		}}
		r.Witnesses = []string{"witness1"}
	})
	// Attach OnSkip="continue" via RewireTask until Wave 1B engine CreateTasksBatch copies PendingTaskDep.OnSkip.
	_, err := h.mgr.RewireTask(RewireTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_soft_down",
		DependsOn: []PendingTaskDep{{
			Input:    "opt",
			TaskName: "t_soft_up",
			Outcome:  nex.TaskAccepted,
			Slot:     "output",
			OnSkip:   "continue",
		}},
		Reason: "set on_skip=continue soft dependency policy",
	})
	noErr(t, err, "RewireTask(t_soft_down on_skip=continue)")
	f.task("t_hard_a", "Strict upstream A", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"witness1"}
	})
	f.task("t_hard_b", "Strict downstream B", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_hard_a", Outcome: nex.TaskAccepted, Slot: "output"}}
	})
	f.task("t_hard_c", "Strict downstream C", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_hard_b", Outcome: nex.TaskAccepted, Slot: "output"}}
	})

	// Unauthorized worker skip must fail closed.
	_, err = h.mgr.SkipTask(SkipTaskRequest{SwarmID: f.id, CallerConvID: w.ConversationID, TaskName: "t_soft_up"})
	wantErr(t, err)

	trusted := trustedAuthoritiesForTest(t, h.mgr, f.id)

	// Skip t_soft_up -> t_soft_down MUST unlock via OnSkip=continue and re-anchor cleanly for Claim -> Accept!
	skippedUp, err := h.mgr.SkipTask(SkipTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_soft_up",
		Reason:       "not applicable",
	})
	noErr(t, err, "SkipTask(t_soft_up)")
	wantEq(t, skippedUp.Status, TaskStatusSkipped, "skippedUp status")
	noErr(t, VerifyTaskLifecycleReceipt(skippedUp.LifecycleReceipt, trusted), "skipped receipt verify")

	tSoftDown := f.state().Tasks["t_soft_down"]
	wantEq(t, tSoftDown.Status, TaskStatusUnclaimed, "on_skip=continue unlocked downstream")
	wantEq(t, tSoftDown.SpecRevision, 2, "re-anchored SpecRevision after skipping planned soft dep")
	wantEq(t, len(tSoftDown.PinnedDeps), 0, "soft-skipped upstream omitted from PinnedDeps")

	lsCheck, err := h.mgr.getLive(f.id)
	noErr(t, err, "getLive soft check")
	lsCheck.mu.RLock()
	pinnedSoft, readySoft, _, softSkippedFlag, sErr := lsCheck.resolveDepsWithOnSkipLocked(lsCheck.aggregate.Task("t_soft_down"))
	storesSoft, _, relSoft, stErr := lsCheck.residency.Acquire()
	lsCheck.mu.RUnlock()
	noErr(t, sErr, "resolveDepsWithOnSkipLocked(t_soft_down)")
	noErr(t, stErr, "acquireSwarmStores")
	tsSoft, tsErr := storesSoft.Goals.Task(f.state().NexumGoalID, tSoftDown.TaskID)
	relSoft()
	noErr(t, tsErr, "Goals.Task(t_soft_down)")
	wantTrue(t, readySoft && softSkippedFlag && len(pinnedSoft) == 0, "soft-skip ready check failed: ready=%v soft=%v pinned=%d", readySoft, softSkippedFlag, len(pinnedSoft))
	wantEq(t, len(tsSoft.PlannedDependencies), 0, "re-anchored GoalStore TaskSpec must drop soft-skipped planned dep")
	wantEq(t, len(tsSoft.Dependencies), 0, "re-anchored GoalStore TaskSpec must have 0 pinned deps")

	// Also skip t_soft_down now (since Wave 1B engine ClaimTask wiring runs after Wave 1A) and run a normal task so all tasks terminate + VerifySwarmProofs passes.
	f.task("t_normal", "Normal completed deliverable", func(r *CreateTaskRequest) { r.Witnesses = []string{"witness1"} })
	f.claim("t_normal", "worker1", func(r *ClaimTaskRequest) { r.Witness = "witness1" })
	f.report("worker1", "t_normal", "Completed normal deliverable")
	f.review(v.ConversationID, "t_normal", false, "verified t_normal")
	_, err = h.mgr.SkipTask(SkipTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_soft_down", Reason: "soft check verified"})
	noErr(t, err, "SkipTask(t_soft_down)")

	// Cascade-skip t_hard_a -> bypasses both t_hard_b and t_hard_c and emits SWARM COMPLETE wake!
	_, err = h.mgr.SkipTask(SkipTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_hard_a",
		Reason:       "branch abandoned",
		Cascade:      true,
	})
	noErr(t, err, "SkipTask(t_hard_a, Cascade=true)")

	st := f.state()
	wantEq(t, st.Tasks["t_hard_a"].Status, TaskStatusSkipped, "t_hard_a skipped")
	wantEq(t, st.Tasks["t_hard_b"].Status, TaskStatusBypassed, "t_hard_b cascade bypassed")
	wantEq(t, st.Tasks["t_hard_b"].BypassedByTask, "t_hard_a", "t_hard_b BypassedByTask")
	wantEq(t, st.Tasks["t_hard_c"].Status, TaskStatusBypassed, "t_hard_c cascade bypassed")
	wantEq(t, st.Tasks["t_hard_c"].BypassedByTask, "t_hard_b", "t_hard_c BypassedByTask")
	noErr(t, VerifyTaskLifecycleReceipt(st.Tasks["t_hard_b"].LifecycleReceipt, trusted), "bypassed b receipt")
	noErr(t, VerifyTaskLifecycleReceipt(st.Tasks["t_hard_c"].LifecycleReceipt, trusted), "bypassed c receipt")

	ls, err := h.mgr.getLive(f.id)
	noErr(t, err, "getLive")
	ls.mu.RLock()
	allTerm := allTasksTerminalWithSurgeryLocked(ls)
	ls.mu.RUnlock()
	wantTrue(t, allTerm, "allTasksTerminalWithSurgeryLocked should be true when remaining tasks skipped/bypassed")

	f.ls.waitSentContains(t, f.coordConv, "SWARM COMPLETE", 2*time.Second)

	rep := f.verifyProofs(false)
	wantTrue(t, rep.AllVerified && rep.GoalPlanVerified, "VerifySwarmProofs after soft-skip & cascade=%+v", rep)
}

func TestDagSurgery_CancelTask_LocalRemoteAndPathLeaseDrain(t *testing.T) {
	wsURI := "file:///tmp/dag-surgery-cancel-ws"
	h := newTestHarness(t, withTiming(25*time.Millisecond, 10*time.Millisecond))

	// Swarm A holds write path lease on active task; Swarm B is blocked in waiting_paths.
	fA := h.initSwarm("conv-coord-ca", "Cancel Source", "Cancel releases path leases immediately", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{wsURI}
		r.AutoDispatch = dagBoolPtr(true)
	})
	fB := h.initSwarm("conv-coord-cb", "Blocked Peer", "Waiter on shared path", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{wsURI}
		r.AutoDispatch = dagBoolPtr(true)
	})

	fed := &cl1ProfileSelectFed{}
	h.mgr.SetFederationDispatcher(fed)

	wLocal := fA.spawn("w_local", RoleWorker, "flash-next", parked)
	wRemote := fA.spawn("w_remote", RoleWorker, "flash-next", parked)
	// Attach remote Comlink peer metadata on wRemote for CancelRemoteTask dispatch verification.
	lsA, err := h.mgr.getLive(fA.id)
	noErr(t, err, "getLive A")
	lsA.mu.Lock()
	editMemberFixtureLocked(lsA, "w_remote", func(m *MemberRecord) { m.Transport = TransportComlink; m.ComlinkPeer = "peer-remote-worker" })
	lsA.mu.Unlock()

	fA.spawn("wit_a", RoleVerifier, "opus-high", parked)
	fB.spawn("w1", RoleWorker, "flash-next", parked)
	fB.spawn("wit_b", RoleVerifier, "opus-high", parked)

	fA.task("t_local_active", "Hold shared.go locally", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/shared/file.go"}
		r.Witnesses = []string{"wit_a"}
	})
	fA.claim("t_local_active", "w_local", func(r *ClaimTaskRequest) { r.Witness = "wit_a" })

	// Park Swarm B waiter on overlapping pkg/shared/file.go in waiting_paths.
	acqB, _, _, errB := h.mgr.pathIndex.ReclaimOrQueueWrite([]string{wsURI}, pathLeaseRequest{
		SwarmID: fB.id, TaskName: "t_wait_b", Assignee: "w1", OwnedPaths: []string{"pkg/shared/file.go"},
	})
	wantTrue(t, errB == nil && !acqB, "expected t_wait_b blocked on path conflict")
	fB.task("t_wait_b", "Waiting for shared.go", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/shared/file.go"}
		r.Witnesses = []string{"wit_b"}
	})
	parkWaitingPathsTask(t, h.mgr, fB.id, "t_wait_b", "waiting on t_local_active")

	// A StartParked worker remains explicitly waiting until its claim wake
	// arrives. Check the active-worker guard only after that delivery.
	waitFor(t, 2*time.Second, "local claim wake delivered", func() bool {
		worker := fA.state().Members["w_local"]
		return worker != nil && worker.KickoffDelivered && !worker.WaitingExplicit
	})
	// Worker on active task must initially be blocked by CheckStopGuard.
	contBefore, _ := h.mgr.CheckStopGuard(wLocal.ConversationID)
	wantTrue(t, contBefore, "active worker blocked by CheckStopGuard before cancel")

	// Cancel local active task -> immediately frees pathIndex, drains Swarm B, sends urgent STOP wake!
	cancelledLocal, err := h.mgr.CancelTask(CancelTaskRequest{
		SwarmID:      fA.id,
		CallerConvID: fA.coordConv,
		TaskName:     "t_local_active",
		Reason:       "duplicate of peer PR",
	})
	noErr(t, err, "CancelTask(t_local_active)")
	wantEq(t, cancelledLocal.Status, TaskStatusCancelled, "cancelled status")
	wantTrue(t, cancelledLocal.Lease == nil, "cancelled lease cleared")
	trustedA := trustedAuthoritiesForTest(t, h.mgr, fA.id)
	noErr(t, VerifyTaskLifecycleReceipt(cancelledLocal.LifecycleReceipt, trustedA), "cancelled receipt verify")

	// Swarm B waiter MUST be unblocked immediately by DrainWaitingPathsForSwarms.
	wantEq(t, fB.state().Tasks["t_wait_b"].Status, TaskStatusActive, "Swarm B waiting_paths task drained after cancel")

	// Cancelled worker MUST no longer be held by CheckStopGuard on t_local_active and MUST get urgent stop wake.
	contAfter, reasonAfter := h.mgr.CheckStopGuard(wLocal.ConversationID)
	wantTrue(t, !contAfter, "cancelled task cleared from CheckStopGuard, got reason=%q", reasonAfter)
	fA.ls.waitSentContains(t, wLocal.ConversationID, "TASK CANCELLED", 2*time.Second)
	_ = wRemote

	// Also verify Comlink CancelRemoteTask path on reported/active remote task.
	fA.task("t_remote_active", "Remote comlink task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"wit_a"}
	})
	fA.claim("t_remote_active", "w_remote", func(r *ClaimTaskRequest) { r.Witness = "wit_a" })
	fA.report("w_remote", "t_remote_active", "partial remote deliverable")

	cancelledRem, err := h.mgr.CancelTask(CancelTaskRequest{
		SwarmID:      fA.id,
		CallerConvID: fA.coordConv,
		TaskName:     "t_remote_active",
		Reason:       "abort remote execution",
	})
	noErr(t, err, "CancelTask(t_remote_active)")
	wantEq(t, cancelledRem.Status, TaskStatusCancelled, "remote cancelled status")
	noErr(t, VerifyTaskLifecycleReceipt(cancelledRem.LifecycleReceipt, trustedA), "remote cancelled receipt")

	fed.mu.Lock()
	gotCancels := slices.Clone(fed.cancels)
	fed.mu.Unlock()
	wantEq(t, len(gotCancels), 1, "expected 1 CancelRemoteTask call")
	wantEq(t, gotCancels[0].TaskName, "t_remote_active", "CancelRemoteTask task")
	wantEq(t, gotCancels[0].Peer, "peer-remote-worker", "CancelRemoteTask peer")

	// Re-cancelling a terminal task must fail closed.
	_, err = h.mgr.CancelTask(CancelTaskRequest{SwarmID: fA.id, CallerConvID: fA.coordConv, TaskName: "t_remote_active"})
	wantErr(t, err)
}

func TestDagSurgery_SplitRewireUpdate_AndGoalPlanVerified(t *testing.T) {
	h := newTestHarness(t, withTiming(25*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-mut", "Split Rewire Update", "Verify PlanRevision re-anchoring and GoalPlanVerified", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
		r.WorkspaceURIs = []string{"file:///tmp/dag-surgery-mut-ws"}
	})
	f.spawn("w1", RoleWorker, "flash-next", parked)
	v := f.spawn("wit1", RoleVerifier, "opus-high", parked)

	f.task("t_big", "Monolith task to split", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/a.go", "internal/b.go"}
		r.Witnesses = []string{"wit1"}
	})
	f.task("t_after", "Downstream after split", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_big", Outcome: nex.TaskAccepted, Slot: "output"}}
		r.OwnedPaths = []string{"internal/after.go"}
		r.Witnesses = []string{"wit1"}
	})
	f.task("t_final", "Multi-hop downstream cascade", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_after", Outcome: nex.TaskAccepted, Slot: "output"}}
		r.Witnesses = []string{"wit1"}
	})

	// 1. SplitTask atomically creates [t_p1, t_p2], marks t_big superseded, rewires t_after -> t_p2, cascades t_final.
	splitRes, err := h.mgr.SplitTask(SplitTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_big",
		Reason:       "isolate two files",
		Subtasks: []CreateTaskRequest{
			{Name: "t_p1", Purpose: "Handle internal/a.go", OwnedPaths: []string{"internal/a.go"}, Witnesses: []string{"wit1"}},
			{
				Name:       "t_p2",
				Purpose:    "Handle internal/b.go",
				OwnedPaths: []string{"internal/b.go"},
				DependsOn:  []PendingTaskDep{{TaskName: "t_p1", Outcome: nex.TaskAccepted, Slot: "output"}},
				Witnesses:  []string{"wit1"},
			},
		},
	})
	noErr(t, err, "SplitTask")
	wantEq(t, splitRes.Superseded.Status, TaskStatusSuperseded, "parent superseded")
	wantTrue(t, slices.Equal(splitRes.Superseded.SupersededBy, []string{"t_p1", "t_p2"}), "SupersededBy")
	trustedMut := trustedAuthoritiesForTest(t, h.mgr, f.id)
	noErr(t, VerifyTaskLifecycleReceipt(splitRes.Superseded.LifecycleReceipt, trustedMut), "split parent receipt")
	wantEq(t, len(splitRes.Subtasks), 2, "2 subtasks")
	wantEq(t, splitRes.Subtasks[0].SupersededFrom, "t_big", "subtask 0 SupersededFrom")
	wantEq(t, splitRes.Subtasks[0].Status, TaskStatusUnclaimed, "t_p1 ready immediately")
	wantEq(t, splitRes.Subtasks[1].Status, TaskStatusWaitingDeps, "t_p2 waiting on t_p1")
	wantTrue(t, slices.Equal(splitRes.RewiredDownstream, []string{"t_after"}), "rewired=%v", splitRes.RewiredDownstream)

	stAfterSplit := f.state()
	wantEq(t, stAfterSplit.Tasks["t_after"].SpecRevision, 1, "t_after re-anchored SpecRevision")
	wantEq(t, len(stAfterSplit.Tasks["t_after"].PriorTaskIDs), 1, "t_after PriorTaskIDs recorded")
	wantEq(t, stAfterSplit.Tasks["t_final"].SpecRevision, 1, "t_final cascaded SpecRevision")
	wantEq(t, stAfterSplit.Tasks["t_after"].PendingDeps[0].TaskName, "t_p2", "t_after rewired to leaf t_p2")

	// 2. RewireTask must fail closed on cycles without mutating state.
	_, err = h.mgr.RewireTask(RewireTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_p1",
		DependsOn:    []PendingTaskDep{{TaskName: "t_final", Outcome: nex.TaskAccepted, Slot: "output"}},
	})
	wantTrue(t, err != nil && strings.Contains(err.Error(), "cycle"), "expected cycle rejection, got err=%v", err)
	wantEq(t, len(f.state().Tasks["t_p1"].PendingDeps), 0, "cycle error left t_p1 deps unchanged")

	// 3. UpdateTask updates paths & Purpose/AcceptanceCriteria and cascades PlanRevision to t_final cleanly.
	updatedAfter, err := h.mgr.UpdateTask(UpdateTaskRequest{
		SwarmID:            f.id,
		CallerConvID:       f.coordConv,
		TaskName:           "t_after",
		OwnedPaths:         []string{"internal/after_v2.go"},
		Purpose:            dagStrPtr("Updated downstream synthesis scope"),
		AcceptanceCriteria: dagStrPtr("Must validate v2 output"),
		CostTier:           dagStrPtr(QuotaClassStandard),
		HeavyCompute:       dagBoolPtr(true),
		Reason:             "narrow path to after_v2.go",
	})
	noErr(t, err, "UpdateTask(t_after)")
	wantEq(t, updatedAfter.SpecRevision, 2, "t_after SpecRevision bumped to 2")
	wantEq(t, updatedAfter.CostTier, QuotaClassStandard, "CostTier updated")
	wantTrue(t, updatedAfter.HeavyCompute, "HeavyCompute updated")
	wantTrue(t, slices.Equal(updatedAfter.OwnedPaths, []string{"internal/after_v2.go"}), "OwnedPaths updated")
	wantEq(t, f.state().Tasks["t_final"].SpecRevision, 2, "t_final cascaded SpecRevision to 2")

	// 4. Complete split + rewired + updated chain end-to-end and verify GoalPlanVerified == true!
	f.claim("t_p1", "w1", func(r *ClaimTaskRequest) { r.Witness = "wit1" })
	f.complete("t_p1", "w1", v.ConversationID, "p1 done")
	f.claim("t_p2", "w1", func(r *ClaimTaskRequest) { r.Witness = "wit1" })
	f.complete("t_p2", "w1", v.ConversationID, "p2 done")
	f.claim("t_after", "w1", func(r *ClaimTaskRequest) { r.Witness = "wit1" })
	f.complete("t_after", "w1", v.ConversationID, "after done")
	f.claim("t_final", "w1", func(r *ClaimTaskRequest) { r.Witness = "wit1" })
	f.complete("t_final", "w1", v.ConversationID, "final done")

	// Rewire test on an extra task attached & executed as well.
	f.task("t_extra", "Initially waiting on t_p1", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_p1", Outcome: nex.TaskAccepted, Slot: "output"}}
		r.Witnesses = []string{"wit1"}
	})
	rewiredExtra, err := h.mgr.RewireTask(RewireTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_extra",
		DependsOn:    []PendingTaskDep{{TaskName: "t_final", Outcome: nex.TaskAccepted, Slot: "output"}},
		Reason:       "re-point directly to accepted t_final",
	})
	noErr(t, err, "RewireTask(t_extra)")
	wantEq(t, rewiredExtra.SpecRevision, 1, "t_extra SpecRevision=1")
	wantEq(t, rewiredExtra.Status, TaskStatusUnclaimed, "t_extra became ready immediately after rewire")
	f.claim("t_extra", "w1", func(r *ClaimTaskRequest) { r.Witness = "wit1" })
	f.complete("t_extra", "w1", v.ConversationID, "extra done")

	rep := f.verifyProofs(true)
	wantTrue(t, rep.GoalPlanVerified && rep.AllVerified, "VerifySwarmProofs after Split+Update+Rewire=%+v", rep)
}

func TestDagSurgery_HoldResume_Pause_Archive_AndAutoBypassAccord(t *testing.T) {
	h := newTestHarness(t, withTiming(25*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-hold", "Hold Pause Archive Accord", "Verify hold/resume, swarm pause/archive, and Accord auto-bypass", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
	})
	w := f.spawn("w1", RoleWorker, "flash-next", parked)
	v := f.spawn("wit1", RoleVerifier, "opus-high", parked)
	v2 := f.spawn("wit2", RoleVerifier, "hydrogen-high", parked)

	f.task("t_up", "Upstream", func(r *CreateTaskRequest) { r.Witnesses = []string{"wit1"} })
	f.task("t_held", "Downstream initially waiting_deps", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_up", Outcome: nex.TaskAccepted, Slot: "output"}}
		r.Witnesses = []string{"wit1"}
	})

	held, err := h.mgr.HoldTask(HoldTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_held",
		Reason:       "awaiting design decision",
	})
	noErr(t, err, "HoldTask")
	wantEq(t, held.Status, TaskStatusWaitingHold, "HoldTask status")
	wantEq(t, held.PreHoldStatus, TaskStatusWaitingDeps, "PreHoldStatus saved")
	wantEq(t, held.HoldReason, "awaiting design decision", "HoldReason saved")

	// Complete upstream while t_held is on hold; t_held MUST remain waiting_hold until ResumeTask.
	f.claim("t_up", "w1", func(r *ClaimTaskRequest) { r.Witness = "wit1" })
	f.complete("t_up", "w1", v.ConversationID, "upstream ready")
	wantEq(t, f.state().Tasks["t_held"].Status, TaskStatusWaitingHold, "t_held stays waiting_hold after upstream completes")
	// Re-holding updates HoldReason while preserving original PreHoldStatus; holding terminal tasks or resuming non-held tasks fails closed.
	reheld, err := h.mgr.HoldTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_held", Reason: "updated hold note"})
	noErr(t, err, "idempotent HoldTask reason update")
	wantEq(t, reheld.PreHoldStatus, TaskStatusWaitingDeps, "PreHoldStatus preserved on re-hold")
	wantEq(t, reheld.HoldReason, "updated hold note", "HoldReason updated")
	_, err = h.mgr.HoldTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_up", Reason: "cannot hold accepted"})
	wantErr(t, err)
	_, err = h.mgr.ResumeTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_up"})
	wantErr(t, err)

	// ResumeTask re-evaluates live deps -> jumps directly to Unclaimed instead of stale waiting_deps!
	resumed, err := h.mgr.ResumeTask(HoldTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_held",
		Reason:       "design decided",
	})
	noErr(t, err, "ResumeTask")
	wantEq(t, resumed.Status, TaskStatusUnclaimed, "ResumeTask evaluated live dep state to unclaimed")
	wantEq(t, resumed.HoldReason, "", "HoldReason cleared")
	f.claim("t_held", "w1", func(r *ClaimTaskRequest) { r.Witness = "wit1" })
	f.complete("t_held", "w1", v.ConversationID, "resumed held task completed")

	// Test Accord losing-option autoBypassDeadBranchesLocked!
	autoFalse := false
	f.openAccord("gate_choice", "Pick rollout A or B", []string{"wit1", "wit2"}, []AccordOptionSpec{
		{ID: "opt_a", Title: "Option A"},
		{ID: "opt_b", Title: "Option B"},
	}, func(r *OpenAccordRequest) {
		r.Privacy = nex.BallotPrivacyPublic
		r.AutoResolve = &autoFalse
	})
	f.task("t_opt_a", "Option A task", func(r *CreateTaskRequest) {
		r.GateDependencies = []TaskGateDepSpec{{GateID: "gate_choice", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_a"}}
	})
	f.task("t_opt_b", "Option B task", func(r *CreateTaskRequest) {
		r.GateDependencies = []TaskGateDepSpec{{GateID: "gate_choice", RequiredPhase: nex.AccordPhaseDecided, OptionID: "opt_b"}}
	})
	f.vote(v.ConversationID, "gate_choice", "opt_a", nex.BallotApprove, "A wins")
	f.vote(v2.ConversationID, "gate_choice", "opt_a", nex.BallotApprove, "A wins too")
	f.resolveAccord("gate_choice", "opt_a decided")

	// ResolveAccord automatically bypasses losing option t_opt_b with signed receipt.
	bypRec := f.state().Tasks["t_opt_b"]
	wantEq(t, bypRec.Status, TaskStatusBypassed, "t_opt_b bypassed")
	wantEq(t, bypRec.BypassedByGate, "gate_choice", "t_opt_b BypassedByGate")
	trustedHold := trustedAuthoritiesForTest(t, h.mgr, f.id)
	noErr(t, VerifyTaskLifecycleReceipt(bypRec.LifecycleReceipt, trustedHold), "Accord bypass receipt verified")

	// Calling autoBypassDeadBranchesLocked again is idempotent (no remaining un-bypassed branches).
	ls, err := h.mgr.getLive(f.id)
	noErr(t, err, "getLive")
	ls.mu.Lock()
	byp := h.mgr.autoBypassDeadBranchesLocked(ls, RoleCoordinator, "accord decided opt_a", time.Now().UTC())
	ls.mu.Unlock()
	wantTrue(t, len(byp) == 0, "expected second autoBypassDeadBranchesLocked call idempotent, got %v", byp)

	// Swarm pause/resume and archive persistence across reopen!
	sumPaused, err := h.mgr.SetSwarmPaused(f.id, f.coordConv, true, "operator maintenance")
	noErr(t, err, "SetSwarmPaused(true)")
	wantTrue(t, sumPaused.Paused, "Paused=true")

	sumResumed, err := h.mgr.SetSwarmPaused(f.id, f.coordConv, false, "maintenance complete")
	noErr(t, err, "SetSwarmPaused(false)")
	wantTrue(t, !sumResumed.Paused, "Paused=false")

	sumArch, err := h.mgr.SetSwarmArchived(f.id, true)
	noErr(t, err, "SetSwarmArchived(true)")
	wantTrue(t, sumArch.Archived, "Archived=true")

	f2 := f.bind(h.reopen())
	reloaded := f2.state()
	wantTrue(t, reloaded.Archived, "Archived persisted across reopen")
	wantTrue(t, !reloaded.Paused, "Paused=false persisted across reopen")
	_ = w
}

func TestDagSurgery_AtomicRollbackOnFailure(t *testing.T) {
	wsURI := "file:///tmp/dag-surgery-rollback-ws"
	h := newTestHarness(t, withTiming(25*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-rb", "Rollback Atomicity", "Verify zero partial mutations on signing or GoalStore failure", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
		r.WorkspaceURIs = []string{wsURI}
	})
	f.spawn("w1", RoleWorker, "flash-next", parked)
	f.spawn("wit1", RoleVerifier, "opus-high", parked)

	f.task("t_active", "Active task holding path lease", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/active.go"}
		r.Witnesses = []string{"wit1"}
	})
	f.claim("t_active", "w1", func(r *ClaimTaskRequest) { r.Witness = "wit1" })

	f.task("t_split", "Monolith before split", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/split.go"}
		r.Witnesses = []string{"wit1"}
	})
	f.task("t_mid", "Midstream task depending on t_split", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_split", Outcome: nex.TaskAccepted, Slot: "output"}}
		r.OwnedPaths = []string{"internal/mid.go"}
		r.Witnesses = []string{"wit1"}
	})
	f.task("t_leaf1", "Downstream leaf 1", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_mid", Outcome: nex.TaskAccepted, Slot: "output"}}
		r.Witnesses = []string{"wit1"}
	})
	f.task("t_leaf2", "Downstream leaf 2", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_leaf1", Outcome: nex.TaskAccepted, Slot: "output"}}
		r.Witnesses = []string{"wit1"}
	})

	ls, err := h.mgr.getLive(f.id)
	noErr(t, err, "getLive")

	// 1. Signing failure must roll back CancelTask, SkipTask, and SplitTask completely (including Lease & pathIndex!).
	_, hadCoordID, vaultErr := ls.vault.PublicKey(RoleCoordinator)
	noErr(t, vaultErr, "read coordinator key")
	emptyVault, vaultErr := OpenKeyVault(filepath.Join(t.TempDir(), "unsigned.vault"), f.id, make([]byte, 32))
	noErr(t, vaultErr, "open unsigned vault")
	ls.mu.Lock()
	savedVault := ls.vault
	ls.vault = emptyVault
	ls.mu.Unlock()
	wantTrue(t, hadCoordID, "expected coordinator identity in vault")

	preBoardSeq := f.state().BoardSeq
	preHeight := f.state().Height
	preOrder := slices.Clone(f.state().TaskOrder)
	preLeases := len(h.mgr.pathIndex.Snapshot([]string{wsURI}))
	wantEq(t, preLeases, 1, "expected 1 active path lease before failed CancelTask")

	_, err = h.mgr.CancelTask(CancelTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_active", Reason: "should fail signing", Cascade: true})
	wantErr(t, err)
	stAfterFailCancel := f.state()
	wantEq(t, stAfterFailCancel.Tasks["t_active"].Status, TaskStatusActive, "t_active remains active after signing error")
	wantTrue(t, stAfterFailCancel.Tasks["t_active"].Lease != nil, "t_active Lease preserved after signing error")
	wantTrue(t, stAfterFailCancel.Tasks["t_active"].LifecycleReceipt == nil, "no receipt saved on failed cancel")
	wantEq(t, stAfterFailCancel.BoardSeq, preBoardSeq, "BoardSeq unchanged after failed cancel")
	wantEq(t, stAfterFailCancel.Height, preHeight, "Height unchanged after failed cancel")
	wantEq(t, len(h.mgr.pathIndex.Snapshot([]string{wsURI})), preLeases, "pathIndex lease preserved after failed cancel")

	_, err = h.mgr.SkipTask(SkipTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_split", Reason: "should fail signing", Cascade: true})
	wantErr(t, err)
	stAfterFailSkip := f.state()
	wantEq(t, stAfterFailSkip.Tasks["t_split"].Status, TaskStatusUnclaimed, "t_split status preserved")
	wantEq(t, stAfterFailSkip.Tasks["t_mid"].Status, TaskStatusWaitingDeps, "t_mid not bypassed on failed cascade skip")
	wantEq(t, stAfterFailSkip.Tasks["t_leaf1"].Status, TaskStatusWaitingDeps, "t_leaf1 not bypassed on failed cascade skip")

	_, err = h.mgr.SplitTask(SplitTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_split",
		Subtasks: []CreateTaskRequest{
			{Name: "t_sp_a", Purpose: "Sub A", Witnesses: []string{"wit1"}},
		},
	})
	wantErr(t, err)
	stAfterFailSplitSign := f.state()
	wantEq(t, stAfterFailSplitSign.Tasks["t_split"].Status, TaskStatusUnclaimed, "t_split status preserved on split signing err")
	wantEq(t, len(stAfterFailSplitSign.Tasks), 5, "no orphan subtasks left on split signing err")
	wantTrue(t, slices.Equal(stAfterFailSplitSign.TaskOrder, preOrder), "TaskOrder unchanged on split signing err")

	// Restore coordinator signing identity cleanly.
	ls.mu.Lock()
	ls.vault = savedVault
	ls.mu.Unlock()

	// 2. GoalStore.Apply failure must roll back SplitTask, RewireTask (multi-hop), UpdateTask (multi-hop), and soft-skip SkipTask cleanly!
	stBeforeGoalErr := f.state()
	preSplitTaskID := stBeforeGoalErr.Tasks["t_split"].TaskID
	preMidTaskID := stBeforeGoalErr.Tasks["t_mid"].TaskID
	preLeaf1TaskID := stBeforeGoalErr.Tasks["t_leaf1"].TaskID
	preLeaf2TaskID := stBeforeGoalErr.Tasks["t_leaf2"].TaskID
	preMidPurpose := stBeforeGoalErr.Tasks["t_mid"].Purpose
	preMidDeps := slices.Clone(stBeforeGoalErr.Tasks["t_mid"].PendingDeps)

	ls.mu.Lock()
	savedPlanHead := ls.aggregate.NexumPlanHead()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot){ st.NexumPlanHead = "corrupted-stale-head" })
	ls.mu.Unlock()

	_, err = h.mgr.SplitTask(SplitTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_split",
		Subtasks: []CreateTaskRequest{
			{Name: "t_sp_1", Purpose: "Part 1", OwnedPaths: []string{"internal/sp1.go"}, Witnesses: []string{"wit1"}},
			{Name: "t_sp_2", Purpose: "Part 2", OwnedPaths: []string{"internal/sp2.go"}, DependsOn: []PendingTaskDep{{TaskName: "t_sp_1", Outcome: nex.TaskAccepted, Slot: "output"}}, Witnesses: []string{"wit1"}},
		},
	})
	wantErr(t, err)
	stAfterSplitGoalErr := f.state()
	wantEq(t, stAfterSplitGoalErr.Tasks["t_split"].Status, TaskStatusUnclaimed, "t_split not superseded when GoalStore fails")
	wantTrue(t, stAfterSplitGoalErr.Tasks["t_split"].LifecycleReceipt == nil, "no split receipt when GoalStore fails")
	wantEq(t, len(stAfterSplitGoalErr.Tasks), 5, "created subtasks rolled back on GoalStore err")
	wantTrue(t, slices.Equal(stAfterSplitGoalErr.TaskOrder, preOrder), "TaskOrder rolled back on GoalStore err")
	wantEq(t, stAfterSplitGoalErr.Tasks["t_mid"].TaskID, preMidTaskID, "t_mid TaskID unchanged on split GoalStore err")
	wantEq(t, stAfterSplitGoalErr.Tasks["t_mid"].SpecRevision, 0, "t_mid SpecRevision unchanged on split GoalStore err")
	wantEq(t, stAfterSplitGoalErr.Tasks["t_mid"].PendingDeps[0].TaskName, "t_split", "t_mid dep rolled back to t_split")
	wantEq(t, stAfterSplitGoalErr.Tasks["t_leaf1"].TaskID, preLeaf1TaskID, "t_leaf1 TaskID unchanged on split GoalStore err")
	wantEq(t, stAfterSplitGoalErr.Tasks["t_leaf2"].TaskID, preLeaf2TaskID, "t_leaf2 TaskID unchanged on split GoalStore err")
	wantEq(t, stAfterSplitGoalErr.Height, preHeight, "Height not bumped when GoalStore fails")

	// Multi-hop RewireTask GoalStore failure must roll back target + every cascaded downstream task.
	_, err = h.mgr.RewireTask(RewireTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_mid",
		DependsOn:    []PendingTaskDep{{TaskName: "t_split", Outcome: nex.TaskAccepted, Slot: "output", OnSkip: "continue"}},
	})
	wantErr(t, err)
	stAfterRewireGoalErr := f.state()
	wantEq(t, stAfterRewireGoalErr.Tasks["t_mid"].PendingDeps[0].OnSkip, "", "t_mid OnSkip rolled back")
	wantTrue(t, slices.Equal(stAfterRewireGoalErr.Tasks["t_mid"].PendingDeps, preMidDeps), "t_mid deps rolled back")
	wantEq(t, stAfterRewireGoalErr.Tasks["t_mid"].SpecRevision, 0, "t_mid SpecRevision rolled back")
	wantEq(t, stAfterRewireGoalErr.Tasks["t_leaf1"].SpecRevision, 0, "t_leaf1 SpecRevision rolled back")
	wantEq(t, stAfterRewireGoalErr.Tasks["t_leaf2"].SpecRevision, 0, "t_leaf2 SpecRevision rolled back")

	// Multi-hop UpdateTask GoalStore failure must roll back Purpose, OwnedPaths, CostTier, SpecRevision, and downstream!
	_, err = h.mgr.UpdateTask(UpdateTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_mid",
		Purpose:      dagStrPtr("Mutated purpose that should roll back"),
		OwnedPaths:   []string{"internal/mutated.go"},
		CostTier:     dagStrPtr(QuotaClassStandard),
		HeavyCompute: dagBoolPtr(true),
	})
	wantErr(t, err)
	stAfterUpdateGoalErr := f.state()
	wantEq(t, stAfterUpdateGoalErr.Tasks["t_mid"].Purpose, preMidPurpose, "t_mid Purpose rolled back")
	wantTrue(t, slices.Equal(stAfterUpdateGoalErr.Tasks["t_mid"].OwnedPaths, []string{"internal/mid.go"}), "t_mid OwnedPaths rolled back")
	wantEq(t, stAfterUpdateGoalErr.Tasks["t_mid"].TaskID, preMidTaskID, "t_mid TaskID rolled back")
	wantEq(t, stAfterUpdateGoalErr.Tasks["t_leaf1"].TaskID, preLeaf1TaskID, "t_leaf1 TaskID rolled back")
	wantEq(t, stAfterUpdateGoalErr.Tasks["t_leaf2"].TaskID, preLeaf2TaskID, "t_leaf2 TaskID rolled back")
	wantEq(t, stAfterUpdateGoalErr.BoardSeq, preBoardSeq, "BoardSeq unchanged across all failed GoalStore attempts")
	wantEq(t, stAfterUpdateGoalErr.Tasks["t_split"].TaskID, preSplitTaskID, "t_split TaskID intact")

	// Restore NexumPlanHead and verify RewireTask -> SkipTask soft-dep failure rollback too!
	ls.mu.Lock()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot){ st.NexumPlanHead = savedPlanHead })
	ls.mu.Unlock()

	_, err = h.mgr.RewireTask(RewireTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_mid",
		DependsOn:    []PendingTaskDep{{TaskName: "t_split", Outcome: nex.TaskAccepted, Slot: "output", OnSkip: "continue"}},
	})
	noErr(t, err, "RewireTask after head restored")

	ls.mu.Lock()
	savedAfterRewire := ls.aggregate.NexumPlanHead()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot){ st.NexumPlanHead = "corrupted-head-on-soft-skip" })
	ls.mu.Unlock()
	preSoftSkipBoard := f.state().BoardSeq

	_, err = h.mgr.SkipTask(SkipTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_split",
		Reason:       "soft-skip reanchor should fail cleanly and roll back",
	})
	wantErr(t, err)
	stAfterSoftFail := f.state()
	wantEq(t, stAfterSoftFail.Tasks["t_split"].Status, TaskStatusUnclaimed, "t_split restored after soft-skip GoalStore failure")
	wantTrue(t, stAfterSoftFail.Tasks["t_split"].LifecycleReceipt == nil, "t_split receipt cleared after soft-skip rollback")
	wantEq(t, stAfterSoftFail.Tasks["t_mid"].Status, TaskStatusWaitingDeps, "t_mid restored to waiting_deps after soft-skip rollback")
	wantEq(t, stAfterSoftFail.Tasks["t_mid"].SpecRevision, 1, "t_mid SpecRevision stayed 1 after soft-skip rollback")
	wantEq(t, stAfterSoftFail.Tasks["t_leaf1"].SpecRevision, 1, "t_leaf1 SpecRevision stayed 1 after soft-skip rollback")
	wantEq(t, stAfterSoftFail.BoardSeq, preSoftSkipBoard, "BoardSeq unchanged on soft-skip rollback")

	// Restore valid head -> retries succeed and VerifySwarmProofs passes cleanly!
	ls.mu.Lock()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot){ st.NexumPlanHead = savedAfterRewire })
	ls.mu.Unlock()

	_, err = h.mgr.CancelTask(CancelTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_active", Reason: "clean cancel"})
	noErr(t, err, "CancelTask retry after rollback")
	wantEq(t, len(h.mgr.pathIndex.Snapshot([]string{wsURI})), 0, "pathIndex released after clean cancel retry")

	_, err = h.mgr.SkipTask(SkipTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_split", Reason: "clean soft skip"})
	noErr(t, err, "SkipTask retry after rollback")
	wantEq(t, f.state().Tasks["t_mid"].Status, TaskStatusUnclaimed, "t_mid unlocked cleanly on retry")

	rep := f.verifyProofs(false)
	wantTrue(t, rep.AllVerified && rep.GoalPlanVerified, "VerifySwarmProofs after rollback recovery=%+v", rep)
}
