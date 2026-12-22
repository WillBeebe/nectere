package swarm

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestEngineTelemetry_TaskPhaseDurationsLifecycleAndDownstreamUnlock(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ls := newFakeSwarmLS()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(25*time.Millisecond, 20*time.Millisecond)

	coordConv := "conv-coord-engine-tel-1"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Engine Telemetry Task Lifecycle",
		GoalPurpose:       "Verify per-phase task duration tracking",
		PermissionPolicy:  schema.PermissionPolicyYOLO,
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	worker, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "w1",
		Role:         RoleWorker,
		Brief:        "worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember worker: %v", err)
	}
	verifier, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "v1",
		Role:         RoleVerifier,
		Brief:        "verifier",
	})
	if err != nil {
		t.Fatalf("SpawnMember verifier: %v", err)
	}

	tasks, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{
			Name:               "t1",
			Purpose:            "upstream task",
			AcceptanceCriteria: "complete t1",
			Witnesses:          []string{"v1"},
		},
		{
			Name:               "t2",
			Purpose:            "downstream task",
			AcceptanceCriteria: "complete t2",
			Witnesses:          []string{"v1"},
			DependsOn: []PendingTaskDep{
				{Input: "in1", TaskName: "t1", Slot: "output", Outcome: nex.TaskAccepted},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}
	if len(tasks) != 2 {
		t.Fatalf("expected 2 tasks, got %d", len(tasks))
	}
	t1, t2 := tasks[0], tasks[1]
	if t1.Status != TaskStatusUnclaimed {
		t.Fatalf("expected t1 unclaimed, got %q", t1.Status)
	}
	if t1.FirstReadyAt == nil || t1.PhaseEnteredAt == nil || t1.ClaimedAt != nil {
		t.Fatalf("unexpected t1 initial timestamps: firstReady=%v phaseEntered=%v claimed=%v", t1.FirstReadyAt, t1.PhaseEnteredAt, t1.ClaimedAt)
	}
	if t2.Status != TaskStatusWaitingDeps {
		t.Fatalf("expected t2 waiting_deps, got %q", t2.Status)
	}
	if t2.PhaseEnteredAt == nil || t2.FirstReadyAt != nil || t2.ClaimedAt != nil {
		t.Fatalf("unexpected t2 initial timestamps: firstReady=%v phaseEntered=%v claimed=%v", t2.FirstReadyAt, t2.PhaseEnteredAt, t2.ClaimedAt)
	}

	time.Sleep(15 * time.Millisecond)

	// Claim t1: unclaimed -> active.
	t1, err = mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: worker.ConversationID,
		TaskName:     "t1",
	})
	if err != nil {
		t.Fatalf("ClaimTask t1: %v", err)
	}
	if t1.Status != TaskStatusActive || t1.ClaimedAt == nil {
		t.Fatalf("expected t1 active with ClaimedAt, got status=%q claimedAt=%v", t1.Status, t1.ClaimedAt)
	}
	if t1.PhaseDurationsMs[TaskStatusUnclaimed] <= 0 {
		t.Fatalf("expected positive unclaimed duration for t1, got %v", t1.PhaseDurationsMs)
	}

	time.Sleep(15 * time.Millisecond)

	// Report t1: active -> reported.
	t1, err = mgr.ReportWork(ReportWorkRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: worker.ConversationID,
		TaskName:     "t1",
		Content:      "deliverable t1",
		Summary:      "t1 done",
		Outcome:      "completed",
	})
	if err != nil {
		t.Fatalf("ReportWork t1: %v", err)
	}
	if t1.Status != TaskStatusReported {
		t.Fatalf("expected t1 reported, got %q", t1.Status)
	}
	if t1.PhaseDurationsMs[TaskStatusActive] <= 0 {
		t.Fatalf("expected positive active duration for t1, got %v", t1.PhaseDurationsMs)
	}

	time.Sleep(15 * time.Millisecond)

	// Review t1: reported -> reviewed.
	t1, err = mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: verifier.ConversationID,
		TaskName:     "t1",
		Dissent:      false,
		Assessment:   "verified t1",
	})
	if err != nil {
		t.Fatalf("WitnessReview t1: %v", err)
	}
	if t1.Status != TaskStatusReviewed {
		t.Fatalf("expected t1 reviewed, got %q", t1.Status)
	}
	if t1.PhaseDurationsMs[TaskStatusReported] <= 0 {
		t.Fatalf("expected positive reported duration for t1, got %v", t1.PhaseDurationsMs)
	}

	time.Sleep(15 * time.Millisecond)

	// Resolve t1 as accepted: reviewed -> accepted, and unlocks t2 waiting_deps -> unclaimed.
	t1, err = mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		TaskName:     "t1",
		Outcome:      "accept",
	})
	if err != nil {
		t.Fatalf("ResolveTask t1: %v", err)
	}
	if t1.Status != TaskStatusAccepted {
		t.Fatalf("expected t1 accepted, got %q", t1.Status)
	}
	if t1.PhaseDurationsMs[TaskStatusReviewed] <= 0 {
		t.Fatalf("expected positive reviewed duration for t1, got %v", t1.PhaseDurationsMs)
	}
	futureSnap := SnapshotTaskPhaseDurations(t1, time.Now().UTC().Add(time.Minute))
	if futureSnap[TaskStatusAccepted] != 0 {
		t.Fatalf("expected terminal accepted phase not to accumulate, got %v", futureSnap)
	}

	// Verify downstream t2 unlocked from waiting_deps -> unclaimed.
	curSnap, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatalf("GetSwarm failed")
	}
	t2Cur := curSnap.Tasks["t2"]
	if t2Cur == nil || t2Cur.Status != TaskStatusUnclaimed {
		t.Fatalf("expected t2 unlocked to unclaimed, got %+v", t2Cur)
	}
	if t2Cur.FirstReadyAt == nil {
		t.Fatalf("expected t2 FirstReadyAt set on unlock")
	}
	if t2Cur.PhaseDurationsMs[TaskStatusWaitingDeps] <= 0 {
		t.Fatalf("expected positive waiting_deps duration for t2, got %v", t2Cur.PhaseDurationsMs)
	}

	// Verify reject -> reclaim preserves original ClaimedAt and does not accumulate rejected duration.
	t2Gen1, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: worker.ConversationID,
		TaskName:     "t2",
	})
	if err != nil {
		t.Fatalf("ClaimTask t2 gen1: %v", err)
	}
	origClaimedAt := *t2Gen1.ClaimedAt
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: worker.ConversationID,
		TaskName:     "t2",
		Content:      "draft t2",
		Summary:      "draft",
		Outcome:      "completed",
	}); err != nil {
		t.Fatalf("ReportWork t2 gen1: %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: verifier.ConversationID,
		TaskName:     "t2",
		Dissent:      true,
		Assessment:   "needs fix",
	}); err != nil {
		t.Fatalf("WitnessReview t2 dissent: %v", err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		TaskName:     "t2",
		Outcome:      "reject",
		Reason:       "fix defect",
	}); err != nil {
		t.Fatalf("ResolveTask t2 reject: %v", err)
	}
	time.Sleep(15 * time.Millisecond)
	t2Gen2, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: worker.ConversationID,
		TaskName:     "t2",
	})
	if err != nil {
		t.Fatalf("ClaimTask t2 gen2: %v", err)
	}
	if t2Gen2.ClaimedAt == nil || !t2Gen2.ClaimedAt.Equal(origClaimedAt) {
		t.Fatalf("expected original ClaimedAt %v preserved on reclaim, got %v", origClaimedAt, t2Gen2.ClaimedAt)
	}
	if t2Gen2.PhaseDurationsMs[TaskStatusRejected] != 0 {
		t.Fatalf("expected rejected terminal phase not to accumulate, got %v", t2Gen2.PhaseDurationsMs)
	}
}

func TestEngineTelemetry_MemberOccupancyPeakWidthAndPersistence(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ls := newFakeSwarmLS()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetTimingForTests(25*time.Millisecond, 20*time.Millisecond)

	coordConv := "conv-coord-engine-tel-2"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Engine Telemetry Occupancy",
		GoalPurpose:       "Verify member occupancy and peak width sampling",
		PermissionPolicy:  schema.PermissionPolicyYOLO,
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	if snap.RuntimeMetrics == nil {
		t.Fatalf("expected RuntimeMetrics initialized on InitSwarm")
	}
	if snap.RuntimeMetrics.PeakConcurrentWorking != 1 || snap.RuntimeMetrics.PeakTotalMembers != 1 || snap.RuntimeMetrics.LastSampleAt == nil {
		t.Fatalf("unexpected initial RuntimeMetrics: %+v", snap.RuntimeMetrics)
	}

	time.Sleep(15 * time.Millisecond)

	// Spawn 1 working worker and 1 start_parked waiting worker.
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "w1",
		Role:         RoleWorker,
		Brief:        "active worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember w1: %v", err)
	}
	_, err = mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "w2",
		Role:         RoleWorker,
		StartParked:  true,
		Brief:        "parked worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember w2: %v", err)
	}

	cur, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok || cur.RuntimeMetrics == nil {
		t.Fatalf("GetSwarm missing RuntimeMetrics")
	}
	if cur.RuntimeMetrics.PeakConcurrentWorking != 2 || cur.RuntimeMetrics.PeakConcurrentWaiting != 1 || cur.RuntimeMetrics.PeakTotalMembers != 3 {
		t.Fatalf("unexpected peaks after spawns: %+v", cur.RuntimeMetrics)
	}
	if cur.RuntimeMetrics.WorkingMemberMs <= 0 {
		t.Fatalf("expected positive WorkingMemberMs after initial interval, got %+v", cur.RuntimeMetrics)
	}

	time.Sleep(15 * time.Millisecond)

	// w1 parks via MarkWait (working -> waiting): now 2 waiting, 1 working.
	waitRes, err := mgr.MarkWait(snap.SwarmID, w1.ConversationID, WakeModeMentions)
	if err != nil || !waitRes.Parked {
		t.Fatalf("MarkWait w1: err=%v res=%+v", err, waitRes)
	}
	cur, _ = mgr.GetSwarm(snap.SwarmID)
	if cur.RuntimeMetrics.PeakConcurrentWaiting != 2 {
		t.Fatalf("expected PeakConcurrentWaiting=2 after w1 parked, got %+v", cur.RuntimeMetrics)
	}
	prevWorking := cur.RuntimeMetrics.WorkingMemberMs
	prevWaiting := cur.RuntimeMetrics.WaitingMemberMs
	if prevWaiting <= 0 {
		t.Fatalf("expected positive WaitingMemberMs after w2 waiting interval, got %+v", cur.RuntimeMetrics)
	}

	time.Sleep(15 * time.Millisecond)

	// w1 posts on board (waiting -> working).
	if _, err := mgr.PostBoard(PostBoardRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: w1.ConversationID,
		Text:         "back to work",
		Silent:       true,
	}); err != nil {
		t.Fatalf("PostBoard w1: %v", err)
	}
	cur, _ = mgr.GetSwarm(snap.SwarmID)
	if cur.RuntimeMetrics.WorkingMemberMs < prevWorking || cur.RuntimeMetrics.WaitingMemberMs <= prevWaiting {
		t.Fatalf("expected WaitingMemberMs to advance while w1+w2 waited: prev=(%d,%d) cur=%+v", prevWorking, prevWaiting, cur.RuntimeMetrics)
	}

	time.Sleep(15 * time.Millisecond)

	// Kill w2 via KillMember and w1 via KillMembersBatch.
	if _, err := mgr.KillMember(ctx, snap.SwarmID, coordConv, "w2", false); err != nil {
		t.Fatalf("KillMember w2: %v", err)
	}
	if _, err := mgr.KillMembersBatch(ctx, KillMembersBatchRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Names:        []string{"w1"},
	}); err != nil {
		t.Fatalf("KillMembersBatch w1: %v", err)
	}

	beforeClose, _ := mgr.GetSwarm(snap.SwarmID)
	if beforeClose.RuntimeMetrics.PeakConcurrentWorking != 2 ||
		beforeClose.RuntimeMetrics.PeakConcurrentWaiting != 2 ||
		beforeClose.RuntimeMetrics.PeakTotalMembers != 3 {
		t.Fatalf("expected historical peaks preserved after kills, got %+v", beforeClose.RuntimeMetrics)
	}

	// Verify RuntimeMetrics persists cleanly across Manager restart.
	mgr.Close()
	mgr2, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager reload: %v", err)
	}
	defer mgr2.Close()

	reloaded, ok := mgr2.GetSwarm(snap.SwarmID)
	if !ok || reloaded.RuntimeMetrics == nil {
		t.Fatalf("expected reloaded swarm with RuntimeMetrics, got ok=%v snap=%+v", ok, reloaded)
	}
	if reloaded.RuntimeMetrics.PeakConcurrentWorking != beforeClose.RuntimeMetrics.PeakConcurrentWorking ||
		reloaded.RuntimeMetrics.PeakConcurrentWaiting != beforeClose.RuntimeMetrics.PeakConcurrentWaiting ||
		reloaded.RuntimeMetrics.PeakTotalMembers != beforeClose.RuntimeMetrics.PeakTotalMembers ||
		reloaded.RuntimeMetrics.WorkingMemberMs != beforeClose.RuntimeMetrics.WorkingMemberMs ||
		reloaded.RuntimeMetrics.WaitingMemberMs != beforeClose.RuntimeMetrics.WaitingMemberMs {
		t.Fatalf("RuntimeMetrics mismatch after reload: before=%+v reloaded=%+v", beforeClose.RuntimeMetrics, reloaded.RuntimeMetrics)
	}
}

func TestEngineTelemetry_CloneIsolationRaceFree(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ls := newFakeSwarmLS()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(25*time.Millisecond, 20*time.Millisecond)

	coordConv := "conv-coord-engine-tel-3"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Engine Telemetry Race Check",
		GoalPurpose:       "Verify cloneTask and cloneSwarmSnapshot isolate telemetry fields",
		PermissionPolicy:  schema.PermissionPolicyYOLO,
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "w1",
		Role:         RoleWorker,
		Brief:        "worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "t-race",
		Purpose:      "race test",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}

	// Mutating a cloned snapshot must NOT affect live engine state.
	cloned, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok || cloned.RuntimeMetrics == nil || cloned.Tasks["t-race"] == nil {
		t.Fatalf("unexpected GetSwarm result")
	}
	cloned.RuntimeMetrics.PeakConcurrentWorking = 999
	if cloned.Tasks["t-race"].PhaseDurationsMs != nil {
		cloned.Tasks["t-race"].PhaseDurationsMs["tampered"] = 12345
	}
	fresh, _ := mgr.GetSwarm(snap.SwarmID)
	if fresh.RuntimeMetrics.PeakConcurrentWorking == 999 {
		t.Fatalf("RuntimeMetrics alias leak in cloneSwarmSnapshot")
	}
	if fresh.Tasks["t-race"].PhaseDurationsMs["tampered"] != 0 {
		t.Fatalf("PhaseDurationsMs alias leak in cloneTask")
	}

	// Concurrent reads via GetSwarm + Snapshot* alongside state transitions must be race-free.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if s, ok := mgr.GetSwarm(snap.SwarmID); ok {
					_ = SnapshotRuntimeMetrics(s, time.Now().UTC())
					if rec := s.Tasks["t-race"]; rec != nil {
						_ = SnapshotTaskPhaseDurations(rec, time.Now().UTC())
					}
				}
			}
		}
	}()

	for i := 0; i < 10; i++ {
		_, _ = mgr.MarkWait(snap.SwarmID, w1.ConversationID, WakeModeMentions)
		_, _ = mgr.PostBoard(PostBoardRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: w1.ConversationID,
			Text:         "ping",
			Silent:       true,
		})
	}
	close(stop)
	wg.Wait()
}
