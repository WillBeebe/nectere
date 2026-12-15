package runtime

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm/runtime/host"
)

type watchFixture struct {
	snapshot WatchSnapshot
	mu       sync.Mutex
	commands []WatchCommand
	onApply  func()
}

func (f *watchFixture) Observe(context.Context, WatchRequest) WatchSnapshot { return f.snapshot }
func (f *watchFixture) Apply(_ context.Context, c WatchCommand) WatchResult {
	if f.onApply != nil {
		f.onApply()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commands = append(f.commands, c)
	return WatchResult{}
}
func (f *watchFixture) ofKind(k WatchCommandKind) []WatchCommand {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []WatchCommand
	for _, c := range f.commands {
		if c.Kind == k {
			out = append(out, c)
		}
	}
	return out
}

type observerHost struct {
	host.Supervision
	summaries map[string]lsclient.TrajectorySummary
}

func (h observerHost) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return h.summaries, nil
}
func newTestWatch(f *watchFixture, h host.Supervision) *Watchdog {
	return NewWatchdog(f, f, h, time.Hour, func(context.Context) (lsclient.ResolvedModel, error) {
		return lsclient.ResolvedModel{Enum: "lite"}, nil
	}, func(string, string) bool { return true }, 6)
}

func TestWatchdogEmitsFencedCommandsWithoutMutatingSnapshot(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	task := StalledActiveTask{SwarmID: "s", TaskName: "t", Generation: 7, Assignee: "worker", AssigneeConvID: "conv", EmptyChildSwarmIDs: []string{"child"}}
	f := &watchFixture{snapshot: WatchSnapshot{Now: now, HasActive: true, StalledActive: []StalledActiveTask{task}, ActiveLeaseKeys: map[string]bool{watchdogActiveTaskKey("s", "t", 7, "worker"): true}}}
	w := newTestWatch(f, observerHost{summaries: map[string]lsclient.TrajectorySummary{"conv": {Status: "IDLE"}}})
	defer w.Stop()
	w.SetActiveStallTimeout(time.Second)
	f.onApply = func() { _ = w.Status() } // a command sink can inspect runtime diagnostics without deadlocking.
	w.Tick()
	w.Join()
	got := f.ofKind(RecoverActive)
	if len(got) != 1 || got[0].ActiveTask.Generation != 7 {
		t.Fatalf("recovery commands=%+v", got)
	}
	if !reflect.DeepEqual(f.snapshot.StalledActive[0], task) {
		t.Fatal("observer mutated its input task")
	}
	f.snapshot.Now = now.Add(time.Second)
	w.Tick()
	w.Join()
	w.Tick()
	w.Join()
	escalated := f.ofKind(EscalateActive)
	if len(escalated) != 1 || escalated[0].ActiveTask.Generation != 7 {
		t.Fatalf("escalations=%+v", escalated)
	}
	status := w.Status()
	delete(status.ActiveRecovered, watchdogActiveTaskKey("s", "t", 7, "worker"))
	if len(w.Status().ActiveRecovered) != 1 {
		t.Fatal("diagnostic view aliases runtime state")
	}
	w.Stop()
	before := len(f.ofKind(EscalateActive))
	if w.Tick() {
		t.Fatal("closed observer admitted tick")
	}
	if len(f.ofKind(EscalateActive)) != before {
		t.Fatal("post-close command")
	}
}

func TestWatchdogRemoteDialingGracePreservesGeneration(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	f := &watchFixture{snapshot: WatchSnapshot{Now: now, HasActive: true, StalledActive: []StalledActiveTask{{SwarmID: "s", TaskName: "t", Generation: 9, Assignee: "remote", AssigneeConvID: "comlink:s:remote"}}, RemoteTargets: map[string]RemoteObservation{RemoteObservationKey("s", "remote", "t"): {Conversation: "comlink:s:remote", Peer: "peer", Elapsed: time.Minute, HasElapsed: true, Comlink: true}}, Peers: []PeerObservation{{PeerNumber: "peer", State: "dialing"}}}}
	w := newTestWatch(f, observerHost{})
	defer w.Stop()
	w.Tick()
	w.Join()
	if len(f.ofKind(CancelRemote)) != 0 {
		t.Fatal("transient dialing canceled remote lease")
	}
	f.snapshot.Now = now.Add(defaultRemoteDialingGracePeriod)
	w.Tick()
	w.Join()
	got := f.ofKind(CancelRemote)
	if len(got) != 1 || got[0].RemoteCancel.Generation != 9 || got[0].RemoteCancel.Reason != "watchdog_remote_peer_offline" {
		t.Fatalf("remote cancellation=%+v", got)
	}
}

func TestWatchdogRemoteHandshakingGraceAndExpiry(t *testing.T) {
	now := time.Date(2026, 12, 15, 16, 12, 50, 0, time.UTC)
	f := &watchFixture{snapshot: WatchSnapshot{
		Now:           now,
		HasActive:     true,
		StalledActive: []StalledActiveTask{{SwarmID: "s", TaskName: "t", Generation: 2, Assignee: "remote", AssigneeConvID: "comlink:s:remote"}},
		RemoteTargets: map[string]RemoteObservation{RemoteObservationKey("s", "remote", "t"): {Conversation: "comlink:s:remote", Peer: "peer", Elapsed: time.Minute, HasElapsed: true, Comlink: true}},
		Peers:         []PeerObservation{{PeerNumber: "peer", State: "reconnecting"}},
	}}
	w := newTestWatch(f, observerHost{})
	defer w.Stop()
	w.Tick()
	w.Join()
	if len(f.ofKind(CancelRemote)) != 0 {
		t.Fatal("transient reconnecting canceled remote lease")
	}
	// Transitioning reconnecting -> handshaking must preserve the grace window instead of canceling immediately.
	f.snapshot.Now = now.Add(2 * time.Second)
	f.snapshot.Peers = []PeerObservation{{PeerNumber: "peer", State: "handshaking"}}
	w.Tick()
	w.Join()
	if len(f.ofKind(CancelRemote)) != 0 {
		t.Fatal("transient handshaking canceled remote lease")
	}
	// Past defaultRemoteDialingGracePeriod (measured from initial reconnecting tick), cancel fires cleanly.
	f.snapshot.Now = now.Add(defaultRemoteDialingGracePeriod)
	w.Tick()
	w.Join()
	got := f.ofKind(CancelRemote)
	if len(got) != 1 || got[0].RemoteCancel.Generation != 2 {
		t.Fatalf("expected 1 cancel after grace expiry, got %+v", got)
	}
}

func TestWatchdogStarvedReadyAndGhostWorkingCommands(t *testing.T) {
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	f := &watchFixture{snapshot: WatchSnapshot{
		Now:       now,
		HasActive: true,
		StarvedReady: []StarvedReadyTask{{
			SwarmID:     "s",
			TaskName:    "t_starved",
			Purpose:     "blocked",
			Reason:      "claim failed: witness dead",
			BoardSeq:    12,
			CoordConvID: "coord",
		}},
		GhostWorkers: []GhostWorkingMember{{
			SwarmID:    "s",
			MemberName: "w-ghost",
			ConvID:     "conv-ghost",
			IdleFor:    3 * time.Minute,
		}},
	}}
	w := newTestWatch(f, observerHost{summaries: map[string]lsclient.TrajectorySummary{
		"conv-ghost": {Status: "CASCADE_RUN_STATUS_IDLE"},
	}})
	defer w.Stop()
	w.SetReadyStarvationTimeout(30 * time.Second)
	w.SetGhostWorkingTimeout(2 * time.Minute)

	// First tick records readyStarvedSince and recovers ghost worker immediately (since LS is IDLE).
	w.Tick()
	w.Join()
	if got := f.ofKind(EscalateStarvedReady); len(got) != 0 {
		t.Fatalf("expected 0 starved escalations on first observation, got %+v", got)
	}
	if got := f.ofKind(RecoverGhostWorking); len(got) != 1 || got[0].GhostWorker.MemberName != "w-ghost" {
		t.Fatalf("expected 1 ghost recovery, got %+v", got)
	}

	// Second tick past readyStarvationTimeout escalates once; third tick deduplicates during cooldown.
	f.snapshot.Now = now.Add(35 * time.Second)
	f.snapshot.GhostWorkers = nil
	w.Tick()
	w.Join()
	f.snapshot.Now = now.Add(60 * time.Second)
	w.Tick()
	w.Join()
	esc := f.ofKind(EscalateStarvedReady)
	if len(esc) != 1 || esc[0].StarvedReady.TaskName != "t_starved" || esc[0].Elapsed != 35*time.Second {
		t.Fatalf("expected 1 deduplicated starved escalation, got %+v", esc)
	}
}
