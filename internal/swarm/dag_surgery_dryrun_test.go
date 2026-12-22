package swarm

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

type dryRunSnapshotFingerprint struct {
	stateJSON      string
	goalHead       string
	boardSeq       uint64
	dirtyJSON      string
	wakeCount      int
	scheduledWakes int64
	filesDig       string
}

func captureDryRunDirDigest(t *testing.T, dir string) string {
	t.Helper()
	var entries []string
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, wErr error) error {
		if wErr != nil {
			return wErr
		}
		if d.IsDir() {
			return nil
		}
		rel, _ := filepath.Rel(dir, path)
		raw, rErr := os.ReadFile(path)
		if rErr != nil {
			return rErr
		}
		sum := sha256.Sum256(raw)
		entries = append(entries, rel+"="+hex.EncodeToString(sum[:]))
		return nil
	})
	noErr(t, err, "walk swarmDir")
	sort.Strings(entries)
	return fmt.Sprintf("%v", entries)
}

func captureDryRunFingerprint(t *testing.T, h *testHarness, swarmID string, scheduledWakes *atomic.Int64) dryRunSnapshotFingerprint {
	t.Helper()
	ls, err := h.mgr.getLive(swarmID)
	noErr(t, err, "getLive")

	ls.mu.RLock()
	snap := ls.aggregate.Snapshot()
	rawState, mErr := json.Marshal(snap)
	rawDirty, dErr := json.Marshal(cloneDirtySetSnapshot(ls.dirtySet))
	goalID := ls.aggregate.NexumGoalID()
	boardSeq := ls.aggregate.BoardSeq()
	swarmDir := ls.dir
	stores, _, rel, sErr := ls.residency.Acquire()
	ls.mu.RUnlock()
	noErr(t, mErr, "marshal SwarmSnapshot")
	noErr(t, dErr, "marshal dirtySet")
	noErr(t, sErr, "residency.Acquire")

	plan, pErr := stores.Goals.View(goalID)
	rel()
	noErr(t, pErr, "Goals.View")

	return dryRunSnapshotFingerprint{
		stateJSON:      string(rawState),
		goalHead:       plan.Head,
		boardSeq:       boardSeq,
		dirtyJSON:      string(rawDirty),
		wakeCount:      len(h.ls.sentAll()),
		scheduledWakes: scheduledWakes.Load(),
		filesDig:       captureDryRunDirDigest(t, swarmDir),
	}
}

func assertDryRunUnchanged(t *testing.T, label string, h *testHarness, swarmID string, scheduledWakes *atomic.Int64, before dryRunSnapshotFingerprint) {
	t.Helper()
	after := captureDryRunFingerprint(t, h, swarmID, scheduledWakes)
	wantEq(t, after.filesDig, before.filesDig, "%s: swarmDir files mutated on disk", label)
	wantEq(t, after.boardSeq, before.boardSeq, "%s: board seq changed", label)
	wantEq(t, after.goalHead, before.goalHead, "%s: GoalStore plan head mutated", label)
	wantEq(t, after.dirtyJSON, before.dirtyJSON, "%s: dirtySet mutated", label)
	wantEq(t, after.wakeCount, before.wakeCount, "%s: wake events emitted during dry_run", label)
	wantEq(t, after.scheduledWakes, before.scheduledWakes, "%s: wake events scheduled during dry_run", label)
	wantEq(t, after.stateJSON, before.stateJSON, "%s: in-memory SwarmSnapshot mutated", label)
}

func TestDagSurgery_DryRun_ZeroMutationsAcrossAllOperations(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	var scheduledWakes atomic.Int64
	h.mgr.waker.SetExternalWakeCallback(func(wakeRequest) bool {
		scheduledWakes.Add(1)
		return true
	})
	f := h.initSwarm("conv-coord-dry", "DryRun DAG Surgery", "Verify dry_run across all surgery requests with 0 mutations", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
		r.AutoSettle = true
	})
	w := f.spawn("worker1", RoleWorker, "flash-next")
	_ = f.spawn("witness1", RoleVerifier, "opus-high")

	f.task("t_soft_up", "Optional upstream", func(r *CreateTaskRequest) { r.Witnesses = []string{"witness1"} })
	f.task("t_soft_down", "Soft dependent", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{Input: "opt", TaskName: "t_soft_up", Outcome: nex.TaskAccepted, Slot: "output", OnSkip: "continue"}}
		r.Witnesses = []string{"witness1"}
	})
	_, err := h.mgr.RewireTask(RewireTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_soft_down",
		DependsOn:    []PendingTaskDep{{Input: "opt", TaskName: "t_soft_up", Outcome: nex.TaskAccepted, Slot: "output", OnSkip: "continue"}},
	})
	noErr(t, err, "setup RewireTask on_skip=continue")

	f.task("t_hard_a", "Hard root", func(r *CreateTaskRequest) { r.Witnesses = []string{"witness1"} })
	f.task("t_hard_b", "Hard child B", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_hard_a", Outcome: nex.TaskAccepted, Slot: "output"}}
	})
	f.task("t_hard_c", "Hard grandchild C", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_hard_b", Outcome: nex.TaskAccepted, Slot: "output"}}
	})

	f.task("t_split_parent", "Task to split", func(r *CreateTaskRequest) { r.Witnesses = []string{"witness1"} })
	f.task("t_split_child", "Downstream of split parent", func(r *CreateTaskRequest) {
		r.DependsOn = []PendingTaskDep{{TaskName: "t_split_parent", Outcome: nex.TaskAccepted, Slot: "output"}}
	})

	f.task("t_active", "Active leased task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/shared.go"}
		r.Witnesses = []string{"witness1"}
	})
	f.claim("t_active", w.Name, func(r *ClaimTaskRequest) { r.Witness = "witness1" })

	f.task("t_hold", "Task to hold or update", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/hold.go"}
		r.Witnesses = []string{"witness1"}
	})
	f.task("t_old", "Task to supersede", func(r *CreateTaskRequest) { r.Witnesses = []string{"witness1"} })
	f.task("t_rep", "Replacement task", func(r *CreateTaskRequest) { r.Witnesses = []string{"witness1"} })

	stopSurgeryFixtureBackground(t, h.mgr)
	baseline := captureDryRunFingerprint(t, h, f.id, &scheduledWakes)

	// 1. PreviewSkipTask (cascade=true) on t_hard_a -> predicts bypass of t_hard_b and t_hard_c.
	skipPrev, err := h.mgr.PreviewSkipTask(SkipTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_hard_a",
		Cascade:      true,
		Reason:       "dry-run cascade skip",
	})
	noErr(t, err, "PreviewSkipTask(t_hard_a)")
	wantTrue(t, skipPrev.DryRun && skipPrev.Action == "skip", "skipPrev metadata=%+v", skipPrev)
	wantTrue(t, slices.Equal(skipPrev.WouldBypass, []string{"t_hard_b", "t_hard_c"}), "WouldBypass=%v", skipPrev.WouldBypass)
	wantTrue(t, slices.Equal(skipPrev.WouldAffect, []string{"t_hard_a", "t_hard_b", "t_hard_c"}), "WouldAffect=%v", skipPrev.WouldAffect)
	wantEq(t, skipPrev.EffectiveStatsAfter.Skipped, skipPrev.EffectiveStatsBefore.Skipped+3, "EffectiveStatsAfter.Skipped")
	wantEq(t, skipPrev.EffectiveStatsAfter.EffectiveTotal, skipPrev.EffectiveStatsBefore.EffectiveTotal-3, "EffectiveStatsAfter.EffectiveTotal")
	assertDryRunUnchanged(t, "PreviewSkipTask(cascade)", h, f.id, &scheduledWakes, baseline)

	// Direct SkipTask(DryRun: true) also rolls back cleanly with zero mutations.
	directSkipRec, err := h.mgr.SkipTask(SkipTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_hard_a",
		Cascade:      true,
		DryRun:       true,
	})
	noErr(t, err, "SkipTask(DryRun=true)")
	wantEq(t, directSkipRec.Status, TaskStatusSkipped, "directSkipRec simulated status")
	assertDryRunUnchanged(t, "SkipTask(DryRun=true)", h, f.id, &scheduledWakes, baseline)

	// 2. PreviewSkipTask on soft-dep root -> predicts WouldUnlock=[t_soft_down] and Skipped +1 / Pending -1 (-1 t_soft_up, t_soft_down remains in Pending bucket transitioning waiting_deps -> unclaimed).
	softPrev, err := h.mgr.PreviewSkipTask(SkipTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_soft_up",
	})
	noErr(t, err, "PreviewSkipTask(t_soft_up)")
	wantTrue(t, slices.Equal(softPrev.WouldUnlock, []string{"t_soft_down"}), "WouldUnlock=%v", softPrev.WouldUnlock)
	wantEq(t, softPrev.EffectiveStatsAfter.Skipped, softPrev.EffectiveStatsBefore.Skipped+1, "soft-skip Skipped +1")
	wantEq(t, softPrev.EffectiveStatsAfter.Pending, softPrev.EffectiveStatsBefore.Pending-1, "soft-skip Pending -1")
	wantEq(t, softPrev.EffectiveStatsAfter.EffectiveTotal, softPrev.EffectiveStatsBefore.EffectiveTotal-1, "soft-skip EffectiveTotal -1")
	assertDryRunUnchanged(t, "PreviewSkipTask(soft-dep)", h, f.id, &scheduledWakes, baseline)

	// 3. PreviewSupersedeTask -> Action="supersede".
	supPrev, err := h.mgr.PreviewSupersedeTask(SkipTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_old",
		SupersededBy: []string{"t_rep"},
	})
	noErr(t, err, "PreviewSupersedeTask")
	wantEq(t, supPrev.Action, "supersede", "supPrev.Action")
	wantEq(t, supPrev.Task.Status, TaskStatusSuperseded, "supPrev simulated status")
	assertDryRunUnchanged(t, "PreviewSupersedeTask", h, f.id, &scheduledWakes, baseline)

	// 4. PreviewCancelTask on active task -> releases lease in preview while live lease remains intact.
	cancelPrev, err := h.mgr.PreviewCancelTask(CancelTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_active",
		Reason:       "dry-run cancel",
	})
	noErr(t, err, "PreviewCancelTask")
	wantEq(t, cancelPrev.Action, "cancel", "cancelPrev.Action")
	wantEq(t, cancelPrev.Task.Status, TaskStatusCancelled, "cancelPrev simulated status")
	wantTrue(t, cancelPrev.Task.Lease == nil, "cancelPrev simulated Lease cleared")
	wantEq(t, cancelPrev.EffectiveStatsAfter.Active, cancelPrev.EffectiveStatsBefore.Active-1, "Active decremented in preview")
	assertDryRunUnchanged(t, "PreviewCancelTask", h, f.id, &scheduledWakes, baseline)

	// 5. PreviewSplitTask -> predicts 2 subtasks + rewired downstream + EffectiveTotal +1, leaves Tasks map untouched.
	splitPrev, err := h.mgr.PreviewSplitTask(SplitTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_split_parent",
		Subtasks: []CreateTaskRequest{
			{Name: "t_sub_1", Purpose: "Part 1", OwnedPaths: []string{"pkg/sub1.go"}},
			{Name: "t_sub_2", Purpose: "Part 2", OwnedPaths: []string{"pkg/sub2.go"}, DependsOn: []PendingTaskDep{{TaskName: "t_sub_1"}}},
		},
	})
	noErr(t, err, "PreviewSplitTask")
	wantEq(t, splitPrev.Action, "split", "splitPrev.Action")
	wantTrue(t, splitPrev.SplitResult != nil && len(splitPrev.SplitResult.Subtasks) == 2, "splitPrev subtasks")
	wantTrue(t, slices.Equal(splitPrev.RewiredDownstream, []string{"t_split_child"}), "RewiredDownstream=%v", splitPrev.RewiredDownstream)
	wantTrue(t, slices.Contains(splitPrev.WouldAffect, "t_sub_1") && slices.Contains(splitPrev.WouldAffect, "t_split_child"), "WouldAffect=%v", splitPrev.WouldAffect)
	wantEq(t, splitPrev.EffectiveStatsAfter.EffectiveTotal, splitPrev.EffectiveStatsBefore.EffectiveTotal+1, "EffectiveTotal +1 after 1->2 split")
	assertDryRunUnchanged(t, "PreviewSplitTask", h, f.id, &scheduledWakes, baseline)

	// 6. PreviewRewireTask -> cycle check rejects cleanly, valid rewire previews transition without mutating state.
	_, cycErr := h.mgr.PreviewRewireTask(RewireTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_split_parent",
		DependsOn:    []PendingTaskDep{{TaskName: "t_split_child"}},
	})
	wantErr(t, cycErr)
	assertDryRunUnchanged(t, "PreviewRewireTask(cycle-error)", h, f.id, &scheduledWakes, baseline)

	rewPrev, err := h.mgr.PreviewRewireTask(RewireTaskRequest{
		SwarmID:          f.id,
		CallerConvID:     f.coordConv,
		TaskName:         "t_split_child",
		DependsOn:        []PendingTaskDep{},
		ReplaceDependsOn: true,
	})
	noErr(t, err, "PreviewRewireTask(clear deps)")
	wantEq(t, rewPrev.Task.Status, TaskStatusUnclaimed, "rewPrev unlocks t_split_child")
	wantEq(t, len(rewPrev.Task.PendingDeps), 0, "rewPrev cleared PendingDeps")
	assertDryRunUnchanged(t, "PreviewRewireTask(valid)", h, f.id, &scheduledWakes, baseline)

	// 7. PreviewUpdateTask -> updates scope/paths/purpose cleanly in preview only.
	updPrev, err := h.mgr.PreviewUpdateTask(UpdateTaskRequest{
		SwarmID:            f.id,
		CallerConvID:       f.coordConv,
		TaskName:           "t_hold",
		OwnedPaths:         []string{"pkg/new_hold.go"},
		Purpose:            dagStrPtr("Updated hold purpose"),
		AcceptanceCriteria: dagStrPtr("Updated acceptance"),
	})
	noErr(t, err, "PreviewUpdateTask")
	wantTrue(t, slices.Equal(updPrev.Task.OwnedPaths, []string{"pkg/new_hold.go"}), "updPrev OwnedPaths=%v", updPrev.Task.OwnedPaths)
	assertDryRunUnchanged(t, "PreviewUpdateTask", h, f.id, &scheduledWakes, baseline)

	// 8. PreviewHoldTask -> Held +1, Pending -1 with 0 state change.
	holdPrev, err := h.mgr.PreviewHoldTask(HoldTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_hold",
		Reason:       "dry-run hold",
	})
	noErr(t, err, "PreviewHoldTask")
	wantEq(t, holdPrev.Task.Status, TaskStatusWaitingHold, "holdPrev status")
	wantEq(t, holdPrev.EffectiveStatsAfter.Held, holdPrev.EffectiveStatsBefore.Held+1, "holdPrev Held+1")
	assertDryRunUnchanged(t, "PreviewHoldTask", h, f.id, &scheduledWakes, baseline)

	// 9. PreviewSetSwarmPaused -> Paused preview leaves swarm unpaused.
	pausePrev, err := h.mgr.PreviewSetSwarmPaused(f.id, f.coordConv, true, "dry-run pause")
	noErr(t, err, "PreviewSetSwarmPaused")
	wantTrue(t, pausePrev.SwarmPausedAfter != nil && *pausePrev.SwarmPausedAfter, "SwarmPausedAfter=true")
	assertDryRunUnchanged(t, "PreviewSetSwarmPaused", h, f.id, &scheduledWakes, baseline)

	// 10. Real HoldTask then PreviewResumeTask -> simulates unblock back to unclaimed with zero state change.
	_, err = h.mgr.HoldTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_hold", Reason: "pause for resume dry-run"})
	noErr(t, err, "HoldTask(t_hold)")
	stopSurgeryFixtureBackground(t, h.mgr)
	heldBaseline := captureDryRunFingerprint(t, h, f.id, &scheduledWakes)
	resPrev, err := h.mgr.PreviewResumeTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_hold"})
	noErr(t, err, "PreviewResumeTask")
	wantEq(t, resPrev.Task.Status, TaskStatusUnclaimed, "resPrev status")
	wantEq(t, resPrev.EffectiveStatsAfter.Held, 0, "resPrev Held=0")
	assertDryRunUnchanged(t, "PreviewResumeTask", h, f.id, &scheduledWakes, heldBaseline)

	// 11. Concurrent dry-run stress under -race -> zero data races and zero mutations.
	var wg sync.WaitGroup
	errs := make([]error, 6)
	wg.Add(6)
	go func() {
		defer wg.Done()
		_, errs[0] = h.mgr.PreviewSkipTask(SkipTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_hard_a", Cascade: true})
	}()
	go func() {
		defer wg.Done()
		_, errs[1] = h.mgr.PreviewCancelTask(CancelTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_active"})
	}()
	go func() {
		defer wg.Done()
		_, errs[2] = h.mgr.PreviewSplitTask(SplitTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_split_parent", Subtasks: []CreateTaskRequest{{Name: "t_conc_sub", Purpose: "sub"}}})
	}()
	go func() {
		defer wg.Done()
		_, errs[3] = h.mgr.PreviewRewireTask(RewireTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_split_child", DependsOn: []PendingTaskDep{}, ReplaceDependsOn: true})
	}()
	go func() {
		defer wg.Done()
		_, errs[4] = h.mgr.PreviewUpdateTask(UpdateTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_rep", OwnedPaths: []string{"pkg/conc.go"}})
	}()
	go func() {
		defer wg.Done()
		_, errs[5] = h.mgr.PreviewResumeTask(HoldTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t_hold"})
	}()
	wg.Wait()
	for i, cErr := range errs {
		noErr(t, cErr, fmt.Sprintf("concurrent preview %d", i))
	}
	assertDryRunUnchanged(t, "after_concurrent_previews", h, f.id, &scheduledWakes, heldBaseline)
}

func TestSteeringPermitSteerLayerCapsAndAutoPauseClone(t *testing.T) {
	// 1. Verify AutoPausePolicy clone isolation (direct and via CloneSwarmSnapshot).
	wantEq(t, model.PermitSteer, "steer_l3_l5", "PermitSteer constant")
	wantTrue(t, model.CloneAutoPausePolicy(nil) == nil, "CloneAutoPausePolicy(nil)")
	origSnap := &SwarmSnapshot{
		SwarmID:         "swm-autopause-clone",
		AutoPausePolicy: &model.AutoPausePolicy{MaxFailedTasks: 3, MaxIssueRatio: 0.4, PauseOnTamperedRationale: true},
	}
	clonedSnap := model.CloneSwarmSnapshot(origSnap)
	wantTrue(t, clonedSnap != nil && clonedSnap.AutoPausePolicy != nil, "cloned AutoPausePolicy present")
	wantEq(t, *clonedSnap.AutoPausePolicy, *origSnap.AutoPausePolicy, "cloned AutoPausePolicy value")
	clonedSnap.AutoPausePolicy.MaxFailedTasks = 99
	clonedSnap.AutoPausePolicy.MaxIssueRatio = 0.99
	clonedSnap.AutoPausePolicy.PauseOnTamperedRationale = false
	wantEq(t, origSnap.AutoPausePolicy.MaxFailedTasks, 3, "mutating clone must not mutate source MaxFailedTasks")
	wantEq(t, origSnap.AutoPausePolicy.MaxIssueRatio, 0.4, "mutating clone must not mutate source MaxIssueRatio")
	wantTrue(t, origSnap.AutoPausePolicy.PauseOnTamperedRationale, "mutating clone must not mutate source PauseOnTamperedRationale")

	// 2. Verify CanIssueSteerDirective authorization matrix.
	wantTrue(t, !canIssueSteerDirective(nil), "nil member denied")
	wantTrue(t, !canIssueSteerDirective(&MemberRecord{Role: RoleCoordinator, State: MemberStateKilled}), "killed coordinator denied")
	wantTrue(t, canIssueSteerDirective(&MemberRecord{Role: RoleCoordinator, State: MemberStateWorking}), "active coordinator allowed")
	wantTrue(t, !canIssueSteerDirective(&MemberRecord{Role: RoleOperator, State: MemberStateWorking}), "operator without PermitSteer denied")
	wantTrue(t, canIssueSteerDirective(&MemberRecord{Role: RoleOperator, State: MemberStateWorking, Permissions: []string{model.PermitSteer}}), "operator with PermitSteer allowed")
	wantTrue(t, !canIssueSteerDirective(&MemberRecord{Role: RoleOperator, State: MemberStateKilled, Permissions: []string{model.PermitSteer}}), "killed permitted operator denied")
	wantTrue(t, !canIssueSteerDirective(&MemberRecord{Role: RoleWorker, State: MemberStateWorking, Permissions: []string{model.PermitSteer}}), "worker with PermitSteer denied")

	// 3. Verify PrepareMemberSteer bounds, L0 lock, L3..L5 operator cap, and L1/L2 anti-tamper.
	l0, l1, l3, l6 := 0, 1, 3, 6
	_, err := collaboration.PrepareSteer(SteerRequest{Layer: &l0, Content: "x"}, "set", RoleCoordinator, RoleCoordinator, 0, nil)
	wantTrue(t, errors.Is(err, nex.ErrConstitutionalLock), "L0 set ErrConstitutionalLock, got %v", err)
	_, err = collaboration.PrepareSteer(SteerRequest{DirectiveID: "d", Layer: &l0}, "revoke", RoleCoordinator, RoleCoordinator, 0, nil)
	wantTrue(t, errors.Is(err, nex.ErrConstitutionalLock), "L0 revoke ErrConstitutionalLock, got %v", err)
	_, err = collaboration.PrepareSteer(SteerRequest{Layer: &l6, Content: "x"}, "set", RoleCoordinator, RoleCoordinator, 0, nil)
	wantTrue(t, errors.Is(err, nex.ErrSteerDirective), "L6 set ErrSteerDirective, got %v", err)

	// 4. End-to-end Manager.Steer enforcement + forged L1 filtering in list & compose.
	h := newTestHarness(t, withTiming(25*time.Millisecond, 10*time.Millisecond))
	f := h.initSwarm("conv-coord-steer", "Steering PermitSteer", "Verify PermitSteer L3..L5 cap and L1/L2 anti-tamper", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
	})
	_ = f.spawn("w1", RoleWorker, "flash-next")
	opNoPerm := f.spawn("op_noperm", RoleOperator, "flash-next")
	opPerm := f.spawn("op_perm", RoleOperator, "flash-next")

	ls, err := h.mgr.getLive(f.id)
	noErr(t, err, "getLive")
	ls.mu.Lock()
	mutateMemberForTest(ls, "op_perm", func(m *MemberRecord) {
		m.Permissions = []string{model.PermitSteer}
	})
	ls.mu.Unlock()

	_, err = h.mgr.Steer(SteerRequest{SwarmID: f.id, CallerConvID: f.coordConv, Action: "set", DirectiveID: "l1-coord", Layer: &l1, Content: "Coordinator rule"})
	noErr(t, err, "coordinator L1 set")

	_, err = h.mgr.Steer(SteerRequest{SwarmID: f.id, CallerConvID: opNoPerm.ConversationID, Action: "set", DirectiveID: "op-no", Layer: &l3, Content: "Denied"})
	wantTrue(t, errors.Is(err, nex.ErrSteerUnauthorized), "operator without PermitSteer must fail: %v", err)

	_, err = h.mgr.Steer(SteerRequest{SwarmID: f.id, CallerConvID: opPerm.ConversationID, Action: "set", DirectiveID: "op-l1", Layer: &l1, Content: "Denied L1"})
	wantTrue(t, errors.Is(err, nex.ErrSteerUnauthorized), "operator with PermitSteer denied L1: %v", err)

	_, err = h.mgr.Steer(SteerRequest{SwarmID: f.id, CallerConvID: opPerm.ConversationID, Action: "set", DirectiveID: "l1-coord", Layer: &l3, Content: "Overwrite L1"})
	wantTrue(t, errors.Is(err, nex.ErrSteerUnauthorized), "operator anti-tamper on L1 directive set: %v", err)

	_, err = h.mgr.Steer(SteerRequest{SwarmID: f.id, CallerConvID: opPerm.ConversationID, Action: "revoke", DirectiveID: "l1-coord", Layer: &l3})
	wantTrue(t, errors.Is(err, nex.ErrSteerUnauthorized), "operator anti-tamper on L1 directive revoke: %v", err)

	_, err = h.mgr.Steer(SteerRequest{SwarmID: f.id, CallerConvID: opPerm.ConversationID, Action: "set", DirectiveID: "l3-op", Layer: &l3, Content: "Operator L3 guidance"})
	noErr(t, err, "operator with PermitSteer L3 set")

	// Inject a persisted L1 directive signed by op_perm directly into aggregate metadata -> list flags it unverified and compose drops it.
	forgedPayload := "forged operator L1"
	sum := sha256.Sum256([]byte(forgedPayload))
	ls.mu.Lock()
	signedForged, sErr := ls.vault.SignSteeringDirective("op_perm", false, nex.SteerDirective{
		DirectiveID:   "op-forged-l1",
		Epoch:         ls.aggregate.SteeringEpoch() + 1,
		Layer:         1,
		Op:            nex.SteerAppend,
		PayloadSHA256: hex.EncodeToString(sum[:]),
	})
	noErr(t, sErr, "SignSteeringDirective op-forged-l1")
	mutateMetadataForTest(ls, func(st *SwarmSnapshot) {
		st.SteeringDirectives = append(st.SteeringDirectives, PersistedSteerDirective{
			Signed:    signedForged,
			Content:   forgedPayload,
			Author:    "op_perm",
			CreatedAt: time.Now().UTC(),
		})
		st.SteeringEpoch = signedForged.Directive.Epoch
	})
	ls.mu.Unlock()

	listRes, err := h.mgr.Steer(SteerRequest{SwarmID: f.id, CallerConvID: f.coordConv, Action: "list"})
	noErr(t, err, "Steer list")
	var foundForged bool
	for _, d := range listRes.Directives {
		if d.DirectiveID == "op-forged-l1" {
			foundForged = true
			wantTrue(t, !d.Verified && strings.Contains(d.VerifyError, nex.ErrSteerUnauthorized.Error()), "expected op-forged-l1 flagged unauthorized, got %+v", d)
		}
	}
	wantTrue(t, foundForged, "op-forged-l1 present in list")

	compRes, err := h.mgr.Steer(SteerRequest{SwarmID: f.id, CallerConvID: f.coordConv, Action: "compose", Member: "w1"})
	noErr(t, err, "Steer compose")
	var hasCoordL1, hasOpL3, hasForgedL1 bool
	for _, layer := range compRes.Layers {
		switch layer.DirectiveID {
		case "l1-coord":
			hasCoordL1 = true
		case "l3-op":
			hasOpL3 = true
		case "op-forged-l1":
			hasForgedL1 = true
		}
	}
	wantTrue(t, hasCoordL1 && hasOpL3 && !hasForgedL1, "unexpected composed layers: %+v", compRes.Layers)
}
