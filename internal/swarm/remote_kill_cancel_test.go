package swarm

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

// remoteCancelRecordingFed records the order of task_cancel and CloseRemoteMember calls
// so tests can assert a killed Comlink member's host is told to stop before the local
// stream is detached.
type remoteCancelRecordingFed struct {
	modeATaskProfileFed
	evMu   sync.Mutex
	events []string
	cancel []RemoteTaskCancelRequest
}

func (f *remoteCancelRecordingFed) CancelRemoteTask(_ context.Context, req RemoteTaskCancelRequest) error {
	f.evMu.Lock()
	defer f.evMu.Unlock()
	f.events = append(f.events, "cancel:"+req.MemberName)
	f.cancel = append(f.cancel, req)
	return nil
}

func (f *remoteCancelRecordingFed) CloseRemoteMember(ctx context.Context, swarmID string, mem *MemberRecord) error {
	f.evMu.Lock()
	f.events = append(f.events, "close:"+mem.Name)
	f.evMu.Unlock()
	return f.modeATaskProfileFed.CloseRemoteMember(ctx, swarmID, mem)
}

func (f *remoteCancelRecordingFed) snapshot() ([]string, []RemoteTaskCancelRequest) {
	f.evMu.Lock()
	defer f.evMu.Unlock()
	return append([]string(nil), f.events...), append([]RemoteTaskCancelRequest(nil), f.cancel...)
}

// TestKillComlinkMember_CancelsRemoteRunsBeforeClose guards the zombie-run defect found
// by the Comlink stress canary: killing a remote member only detached the local stream,
// so its host kept running the member's reviews for minutes and the late frames were
// rejected as unauthorized.
func TestKillComlinkMember_CancelsRemoteRunsBeforeClose(t *testing.T) {
	t.Setenv(EnvMeshPlacementPolicy, "")
	h := newFastHarness(t)
	fed := &remoteCancelRecordingFed{}
	fed.selectFn = func(RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
		return RemoteHostProfileSelection{Local: false, Peer: "peer-a"}, nil
	}
	h.mgr.SetFederationDispatcher(fed)

	sw, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Remote Kill Cancel Swarm",
		GoalPurpose:       "Killing a Comlink member must cancel its remote runs",
		CoordinatorConvID: "conv-coord-kill",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	spawn := func(name string) {
		t.Helper()
		if _, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
			SwarmID:      sw.SwarmID,
			CallerConvID: "conv-coord-kill",
			Name:         name,
			Role:         RoleWorker,
			Model:        "pro",
			Transport:    TransportComlink,
			ComlinkPeer:  "auto",
			Brief:        "remote member " + name,
		}); err != nil {
			t.Fatalf("SpawnMember(%s): %v", name, err)
		}
	}
	assertCancelThenClose := func(label, name string) {
		t.Helper()
		events, cancels := fed.snapshot()
		cancelIdx, closeIdx := -1, -1
		for i, ev := range events {
			switch ev {
			case "cancel:" + name:
				if cancelIdx < 0 {
					cancelIdx = i
				}
			case "close:" + name:
				if closeIdx < 0 {
					closeIdx = i
				}
			}
		}
		if cancelIdx < 0 {
			t.Fatalf("%s: no task_cancel sent for @%s (events=%v)", label, name, events)
		}
		if closeIdx < 0 {
			t.Fatalf("%s: CloseRemoteMember not called for @%s (events=%v)", label, name, events)
		}
		if cancelIdx > closeIdx {
			t.Fatalf("%s: task_cancel for @%s came after CloseRemoteMember (events=%v)", label, name, events)
		}
		for _, req := range cancels {
			if req.MemberName != name {
				continue
			}
			if req.SwarmID != sw.SwarmID || req.Peer != "peer-a" {
				t.Fatalf("%s: cancel for @%s = (swarm=%q peer=%q), want (%q, peer-a)", label, name, req.SwarmID, req.Peer, sw.SwarmID)
			}
			if req.TaskName != "" || req.Generation != 0 {
				t.Fatalf("%s: cancel for @%s targets (task=%q gen=%d), want member-wide cancel", label, name, req.TaskName, req.Generation)
			}
			if req.Reason == "" {
				t.Fatalf("%s: cancel for @%s has empty reason", label, name)
			}
		}
	}

	// Single kill.
	spawn("solo")
	if _, err := h.mgr.KillMember(h.ctx, sw.SwarmID, "conv-coord-kill", "solo", true); err != nil {
		t.Fatalf("KillMember(solo): %v", err)
	}
	assertCancelThenClose("KillMember", "solo")

	// Swarm finish with kill_members.
	spawn("fin-1")
	spawn("fin-2")
	if _, err := h.mgr.FinishSwarmWithForce(h.ctx, sw.SwarmID, "conv-coord-kill", "cancelled", true, true, true); err != nil {
		t.Fatalf("FinishSwarmWithForce: %v", err)
	}
	assertCancelThenClose("FinishSwarmWithForce", "fin-1")
	assertCancelThenClose("FinishSwarmWithForce", "fin-2")
}

// TestResolveReportedTask_CancelsPendingRemoteWitnesses guards K2: resolving a reported
// task (e.g., cancelling it while remote witness reviews are in flight) must send a
// scoped task_cancel to unreviewed Comlink witnesses and skip witnesses already done.
func TestResolveReportedTask_CancelsPendingRemoteWitnesses(t *testing.T) {
	t.Setenv(EnvMeshPlacementPolicy, "")
	h := newFastHarness(t)
	fed := &remoteCancelRecordingFed{}
	fed.selectFn = func(RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
		return RemoteHostProfileSelection{Local: false, Peer: "peer-w"}, nil
	}
	h.mgr.SetFederationDispatcher(fed)

	const coord = "conv-coord-k2"
	sw, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Resolve Reported Witness Cancel",
		GoalPurpose:       "Cancelling a reported task cancels unreviewed remote witnesses",
		CoordinatorConvID: coord,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	spawnRole := func(name, role string) *MemberRecord {
		t.Helper()
		m, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
			SwarmID:      sw.SwarmID,
			CallerConvID: coord,
			Name:         name,
			Role:         role,
			Model:        "pro",
			Transport:    TransportComlink,
			ComlinkPeer:  "auto",
			StartParked:  role == RoleVerifier,
			Brief:        "member " + name,
		})
		if err != nil {
			t.Fatalf("SpawnMember(%s): %v", name, err)
		}
		return m
	}
	w := spawnRole("w-1", RoleWorker)
	spawnRole("ver-done", RoleVerifier)
	spawnRole("ver-pending", RoleVerifier)

	if _, err := h.mgr.CreateTask(CreateTaskRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: coord,
		Name:         "t-k2",
		Purpose:      "test witness cancel",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := h.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: coord,
		TaskName:     "t-k2",
		Assignee:     "w-1",
		Witnesses:    []string{"ver-done", "ver-pending"},
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	if _, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: w.ConversationID,
		TaskName:     "t-k2",
		Content:      "completed artifact content",
	}); err != nil {
		t.Fatalf("ReportWork: %v", err)
	}
	if _, err := h.mgr.SubmitRemoteWitnessReview(sw.SwarmID, "ver-done", "t-k2", false, "looks good", nil); err != nil {
		t.Fatalf("SubmitRemoteWitnessReview: %v", err)
	}
	if _, err := h.mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      sw.SwarmID,
		CallerConvID: coord,
		TaskName:     "t-k2",
		Outcome:      "cancel",
		Reason:       "superseded during review",
	}); err != nil {
		t.Fatalf("ResolveTask(cancel): %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	var gotPending *RemoteTaskCancelRequest
	for time.Now().Before(deadline) {
		_, cancels := fed.snapshot()
		for i := range cancels {
			if cancels[i].MemberName == "ver-pending" {
				cp := cancels[i]
				gotPending = &cp
			}
			if cancels[i].MemberName == "ver-done" {
				t.Fatalf("unexpected task_cancel for already-reviewed witness ver-done: %+v", cancels[i])
			}
		}
		if gotPending != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if gotPending == nil {
		_, cancels := fed.snapshot()
		t.Fatalf("expected task_cancel for ver-pending, got %+v", cancels)
	}
	if gotPending.SwarmID != sw.SwarmID || gotPending.Peer != "peer-w" || gotPending.TaskName != "t-k2" || gotPending.Generation != 1 {
		t.Fatalf("unexpected ver-pending cancel: %+v", *gotPending)
	}
}

// TestSwapStalledWitness_CancelsDisplacedRemoteWitness guards K3: swapping a stalled remote
// Comlink witness sends a generation-scoped task_cancel for (swarmID, taskName, oldGen) to
// the displaced witness without cancelling unrelated reviews held by the same verifier.
func TestSwapStalledWitness_CancelsDisplacedRemoteWitness(t *testing.T) {
	t.Setenv(EnvMeshPlacementPolicy, "")
	h := newTestHarness(t, withNoLS(), withClock(time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC)))
	fed := &remoteCancelRecordingFed{}
	fed.selectFn = func(RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
		return RemoteHostProfileSelection{Local: false, Peer: "peer-stalled"}, nil
	}
	h.mgr.SetFederationDispatcher(fed)

	f := h.initSwarm("conv-coord-k3", "Swap Witness Cancel Swarm", "Swapping a stalled remote witness cancels its displaced review generation")
	spawnRole := func(name, role string) *MemberRecord {
		t.Helper()
		m, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
			SwarmID:      f.id,
			CallerConvID: f.coordConv,
			Name:         name,
			Role:         role,
			Model:        "pro",
			Transport:    TransportComlink,
			ComlinkPeer:  "auto",
			StartParked:  role == RoleVerifier,
			Brief:        "member " + name,
		})
		if err != nil {
			t.Fatalf("SpawnMember(%s): %v", name, err)
		}
		return m
	}
	w1 := spawnRole("w-1", RoleWorker)
	w2 := spawnRole("w-2", RoleWorker)
	vStalled := spawnRole("ver-stalled", RoleVerifier)
	spawnRole("ver-rep", RoleVerifier)

	f.task("t-k3", "primary task swapped", func(r *CreateTaskRequest) { r.Witnesses = []string{"ver-stalled"} })
	f.task("t-other", "unrelated review on same verifier", func(r *CreateTaskRequest) { r.Witnesses = []string{"ver-stalled"} })
	f.claim("t-k3", "w-1")
	f.claim("t-other", "w-2")
	f.report(w1.ConversationID, "t-k3", "deliverable k3")
	f.report(w2.ConversationID, "t-other", "deliverable other")

	h.advance(95 * time.Second)
	res, err := h.mgr.SwapStalledWitness(h.ctx, SwapStalledWitnessRequest{
		SwarmID:            f.id,
		CallerConvID:       f.coordConv,
		TaskName:           "t-k3",
		StalledWitness:     "ver-stalled",
		ReplacementWitness: "ver-rep",
		ReasonCode:         nex.TransitionReasonAuthorizedRevocation,
		Reason:             "unresponsive after grace",
	})
	if err != nil {
		t.Fatalf("SwapStalledWitness: %v", err)
	}
	if res.PriorGeneration != 1 || res.NewGeneration != 1 {
		t.Fatalf("expected in-place gen 1->1, got %d->%d", res.PriorGeneration, res.NewGeneration)
	}

	deadline := time.Now().Add(2 * time.Second)
	var cancels []RemoteTaskCancelRequest
	for time.Now().Before(deadline) {
		_, cancels = fed.snapshot()
		if len(cancels) > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(cancels) != 1 {
		t.Fatalf("expected exactly 1 scoped task_cancel, got %d: %+v", len(cancels), cancels)
	}
	got := cancels[0]
	if got.SwarmID != f.id || got.Peer != "peer-stalled" || got.MemberName != "ver-stalled" ||
		got.TaskName != "t-k3" || got.Generation != 1 || got.ConvID != vStalled.ConversationID {
		t.Fatalf("unexpected scoped cancel for displaced witness: %+v", got)
	}
}
