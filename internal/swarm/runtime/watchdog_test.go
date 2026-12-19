package runtime

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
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

func TestWatchdog_LocalWitnessMaxReviewTimeout(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	f := &watchFixture{snapshot: WatchSnapshot{
		Now:       now,
		HasActive: true,
		StalledReviews: []StalledReviewTask{
			{SwarmID: "s", TaskName: "t_fast", Generation: 1, ReportedAt: now.Add(-2 * time.Minute), UnreviewedWitnesses: []StalledWitnessInfo{{Name: "v_fast", ConvID: "conv-fast"}}},
			{SwarmID: "s", TaskName: "t_remote", Generation: 1, ReportedAt: now.Add(-15 * time.Minute), UnreviewedWitnesses: []StalledWitnessInfo{{Name: "v_remote", ConvID: "comlink:peer:conv-remote"}}},
			{SwarmID: "s", TaskName: "t_hung", Generation: 1, ReportedAt: now.Add(-3 * time.Minute), UnreviewedWitnesses: []StalledWitnessInfo{{Name: "v_hung", ConvID: "conv-hung"}}},
		},
	}}
	w := newTestWatch(f, observerHost{summaries: map[string]lsclient.TrajectorySummary{
		"conv-fast":                {Status: "CASCADE_RUN_STATUS_RUNNING"},
		"comlink:peer:conv-remote": {Status: "CASCADE_RUN_STATUS_RUNNING"},
		"conv-hung":                {Status: "CASCADE_RUN_STATUS_RUNNING"},
	}})
	defer w.Stop()
	if got := w.LocalWitnessMaxReviewTimeout(); got != 10*time.Minute {
		t.Fatalf("default LocalWitnessMaxReviewTimeout=%v, want 10m", got)
	}
	w.SetLocalWitnessMaxReviewTimeout(0)
	if got := w.LocalWitnessMaxReviewTimeout(); got != 10*time.Minute {
		t.Fatalf("non-positive timeout should be ignored, got %v", got)
	}
	w.SetLocalWitnessMaxReviewTimeout(3 * time.Minute)
	if got := w.LocalWitnessMaxReviewTimeout(); got != 3*time.Minute {
		t.Fatalf("LocalWitnessMaxReviewTimeout=%v, want 3m", got)
	}

	w.Tick()
	w.Join()
	w.Tick() // second tick must deduplicate
	w.Join()

	esc := f.ofKind(EscalateWitness)
	if len(esc) != 1 || esc[0].ReviewTask.TaskName != "t_hung" || esc[0].Member != "v_hung" || !strings.Contains(esc[0].Reason, "max review timeout") {
		t.Fatalf("expected single EscalateWitness for t_hung/v_hung, got %+v", esc)
	}
	if req := f.ofKind(RewakeWitness); len(req) != 0 {
		t.Fatalf("expected 0 RewakeWitness for RUNNING local/comlink witnesses, got %+v", req)
	}
}

func TestWatchdog_ReconcilePendingWakesSharesWakeRouterBackoff(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"code":"failed_precondition","message":"failed_precondition: there is an ongoing battle in this conversation"}`))
	}))
	defer srv.Close()

	client := lsclient.New(srv.URL, "tok")
	clk := newFakeClock()
	host := &wakeHostFake{status: "IDLE"}
	wr := NewWakeRouter(host, 10*time.Millisecond, nil, 8, clk)
	defer wr.Stop()
	wr.SetPreconditionBackoffForTests(200*time.Millisecond, 800*time.Millisecond)
	wr.SetHostDelivery(func(ctx context.Context, _ WakeObservation, p lsclient.SendMessageParams) error {
		return client.SendUserCascadeMessage(ctx, p)
	})

	now := clk.Now()
	pw := PendingWakeMember{SwarmID: "s", MemberName: "w1", ConvID: "conv-r", PendingWakeSeq: 5}
	f := &watchFixture{snapshot: WatchSnapshot{
		Now:          now,
		HasActive:    true,
		PendingWakes: []PendingWakeMember{pw},
	}}
	w := newTestWatch(f, observerHost{summaries: map[string]lsclient.TrajectorySummary{"conv-r": {Status: "IDLE"}}})
	defer w.Stop()
	w.SetWakeRouter(wr)

	// 1. Queued active retry/debounce timer in WakeRouter suppresses redundant reconcile.
	wr.ScheduleEvent(WakeRequest{SwarmID: "s", MemberName: "w1", ConvID: "conv-r", Seq: 5, Reason: "test", Commitment: true})
	w.Tick()
	w.Join()
	if got := f.ofKind(ReconcileWake); len(got) != 0 {
		t.Fatalf("expected ReconcileWake deferred while WakeRouter has queued wake, got %+v", got)
	}

	// 2. Fire the WakeRouter attempt -> records precondition backoff -> still deferred.
	clk.advance(10 * time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && (attempts.Load() < 1 || !wr.IsPrecondBackedOff("conv-r", 5)) {
		time.Sleep(5 * time.Millisecond)
	}
	if !wr.IsPrecondBackedOff("conv-r", 5) {
		t.Fatalf("expected IsPrecondBackedOff=true after precondition failure (attempts=%d)", attempts.Load())
	}
	w.Tick()
	w.Join()
	if got := f.ofKind(ReconcileWake); len(got) != 0 {
		t.Fatalf("expected ReconcileWake deferred during WakeRouter precondition backoff, got %+v", got)
	}

	// 3. Advance past backoff -> watchdog reconciles missed wake normally.
	clk.advance(250 * time.Millisecond)
	f.snapshot.Now = now.Add(5 * time.Second)
	w.Tick()
	w.Join()
	if got := f.ofKind(ReconcileWake); len(got) != 1 || got[0].PendingWake.ConvID != "conv-r" {
		t.Fatalf("expected 1 ReconcileWake after backoff expiry, got %+v", got)
	}
}
