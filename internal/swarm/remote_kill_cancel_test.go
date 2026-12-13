package swarm

import (
	"context"
	"sync"
	"testing"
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
