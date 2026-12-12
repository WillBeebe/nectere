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
