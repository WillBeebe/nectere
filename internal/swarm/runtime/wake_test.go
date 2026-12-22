package runtime

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}
type fakeTimer struct {
	clock  *fakeClock
	at     time.Time
	fn     func()
	active bool
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
}
func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *fakeClock) AfterFunc(d time.Duration, f func()) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &fakeTimer{c, c.now.Add(d), f, true}
	c.timers = append(c.timers, t)
	return t
}
func (t *fakeTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	old := t.active
	t.active = false
	return old
}
func (t *fakeTimer) Reset(d time.Duration) bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	old := t.active
	t.active = true
	t.at = t.clock.now.Add(d)
	return old
}
func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	end := c.now.Add(d)
	c.mu.Unlock()
	for {
		c.mu.Lock()
		var next *fakeTimer
		for _, t := range c.timers {
			if t.active && !t.at.After(end) && (next == nil || t.at.Before(next.at)) {
				next = t
			}
		}
		if next == nil {
			c.now = end
			c.mu.Unlock()
			return
		}
		c.now = next.at
		next.active = false
		c.mu.Unlock()
		next.fn()
	}
}

type wakeHostFake struct {
	mu      sync.Mutex
	status  string
	sent    []lsclient.SendMessageParams
	fresh   int
	observe func(context.Context) error
}

func (h *wakeHostFake) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	if h.observe != nil {
		if err := h.observe(ctx); err != nil {
			return nil, err
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return map[string]lsclient.TrajectorySummary{"conv": {Status: h.status}}, nil
}
func (h *wakeHostFake) GetAllCascadeTrajectoriesFresh(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	h.mu.Lock()
	h.fresh++
	h.mu.Unlock()
	return h.GetAllCascadeTrajectories(ctx)
}
func (h *wakeHostFake) SendUserCascadeMessage(ctx context.Context, p lsclient.SendMessageParams) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sent = append(h.sent, p)
	return nil
}

func TestWakeFakeClockCoalescingRetryAndOrdering(t *testing.T) {
	c := newFakeClock()
	h := &wakeHostFake{status: "RUNNING"}
	var delivered []uint64
	w := NewWakeRouter(h, 100*time.Millisecond, func(_, _ string, seq uint64, _ string) { delivered = append(delivered, seq) }, 64, c)
	defer w.Stop()
	w.SetRetryBackoffs([]time.Duration{200 * time.Millisecond})
	w.ScheduleEvent(WakeRequest{SwarmID: "s", MemberName: "m", ConvID: "conv", Seq: 1, Reason: "first", Commitment: true})
	c.advance(20 * time.Millisecond)
	w.ScheduleEvent(WakeRequest{SwarmID: "s", MemberName: "m", ConvID: "conv", Seq: 2, Reason: "second", Commitment: true})
	c.advance(99 * time.Millisecond)
	if len(h.sent) != 0 {
		t.Fatal("wake delivered before debounce")
	}
	c.advance(time.Millisecond)
	if !w.Pending("s", "m") || len(h.sent) != 0 {
		t.Fatal("running commitment was not queued for retry")
	}
	h.mu.Lock()
	h.status = "IDLE"
	h.mu.Unlock()
	c.advance(199 * time.Millisecond)
	if len(h.sent) != 0 {
		t.Fatal("retry delivered too early")
	}
	c.advance(time.Millisecond)
	if len(h.sent) != 1 || len(delivered) != 1 || delivered[0] != 2 {
		t.Fatalf("sent=%v delivered=%v", h.sent, delivered)
	}
	if h.sent[0].ClientMessageID != "nectere-wake-s-m-2" || h.fresh != 1 {
		t.Fatalf("retry provenance=%+v fresh=%d", h.sent[0], h.fresh)
	}
	if w.Pending("s", "m") {
		t.Fatal("delivered target remained queued")
	}
}

func TestWakeRetryMergePreservesUrgency(t *testing.T) {
	c := newFakeClock()
	w := NewWakeRouter(&wakeHostFake{}, time.Hour, nil, 64, c)
	defer w.Stop()
	metrics := telemetry.New()
	w.SetWakeMetrics(metrics.Wake)
	w.ScheduleEvent(WakeRequest{SwarmID: "s", MemberName: "m", ConvID: "conv", Seq: 5, Debounce: time.Hour})
	w.requeueRetry("s:m", &wakeTarget{swarmID: "s", memberName: "m", convID: "conv", latestSeq: 6, urgentPeer: true, urgent: true, retryCount: 1}, time.Hour)
	w.mu.Lock()
	got := *w.pending["s:m"]
	w.mu.Unlock()
	if !got.urgentPeer || !got.urgent || got.latestSeq != 6 || got.retryCount != 1 {
		t.Fatalf("retry merge=%+v", got)
	}
	if metrics.Wake.Snapshot().CoalescedTotal != 1 {
		t.Fatal("retry merge did not record coalescing")
	}
}

func TestWakeStopCancelsAndJoinsDelivery(t *testing.T) {
	c := newFakeClock()
	entered := make(chan struct{})
	h := &wakeHostFake{observe: func(ctx context.Context) error { close(entered); <-ctx.Done(); return ctx.Err() }}
	w := NewWakeRouter(h, time.Millisecond, nil, 64, c)
	w.ScheduleEvent(WakeRequest{SwarmID: "s", MemberName: "m", ConvID: "conv", Seq: 1})
	advanced := make(chan struct{})
	go func() { c.advance(time.Millisecond); close(advanced) }()
	<-entered
	w.Stop()
	<-advanced
	w.ScheduleEvent(WakeRequest{SwarmID: "s", MemberName: "m", ConvID: "conv", Seq: 2})
	c.advance(time.Hour)
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.sent) != 0 || w.Pending("s", "m") {
		t.Fatal("delivery admitted after shutdown")
	}
}

func TestPrepareWakePromptPreservesPrefixAndScopedActionOrder(t *testing.T) {
	got := PrepareWakePrompt("s", 42, "ready", []string{"first()", "second()"}, WakePrefixes{Swarm: "swarm:s", Steering: "steer", Kickoff: "start"})
	want := "start\n\nsteer\n\n[Nectere Wake swarm:s #42] ready\nfirst()\nsecond()\nExecute the MCP action(s) above directly (no extra `nex_board_read` needed unless you need surrounding chat)."
	if got != want {
		t.Fatalf("prompt=%q want=%q", got, want)
	}
}

func TestWakeDefaultRetryBudget(t *testing.T) {
	if len(defaultRunningRetryBackoffs) < 6 {
		t.Fatalf("backoff entries=%v", defaultRunningRetryBackoffs)
	}
}

func TestWakeReplacementSeparatesQueueAndLateRetry(t *testing.T) {
	c := newFakeClock()
	h := &wakeHostFake{status: "IDLE"}
	w := NewWakeRouter(h, time.Second, nil, 64, c)
	defer w.Stop()
	var observations []WakeObservation
	w.SetObserver(func(o WakeObservation) { observations = append(observations, o) })
	w.ScheduleEvent(WakeRequest{SwarmID: "s", MemberName: "m", ConvID: "old", Seq: 1, Debounce: time.Second})
	w.ScheduleEvent(WakeRequest{SwarmID: "s", MemberName: "m", ConvID: "new", Seq: 2, Debounce: time.Second})
	oldRetry := &wakeTarget{swarmID: "s", memberName: "m", convID: "old", latestSeq: 1, retryCount: 1}
	w.requeueRetry("s:m", oldRetry, time.Millisecond)
	c.advance(time.Second)
	if len(h.sent) != 1 || h.sent[0].CascadeID != "new" || len(observations) != 1 || observations[0].ConversationID != "new" || observations[0].Seq != 2 {
		t.Fatalf("sent=%+v observations=%+v", h.sent, observations)
	}
	w.requeueRetry("s:m", oldRetry, time.Millisecond)
	c.advance(time.Second)
	if len(h.sent) != 1 {
		t.Fatal("old in-flight retry revived replaced session")
	}
}

func TestWakeRequeueRetryPreservesDeliveryKey(t *testing.T) {
	c := newFakeClock()
	h := &wakeHostFake{status: "IDLE"}
	w := NewWakeRouter(h, time.Second, nil, 64, c)
	defer w.Stop()
	var observations []WakeObservation
	w.SetObserver(func(o WakeObservation) { observations = append(observations, o) })

	// Non-keyed board wake arrives while a delivery-keyed recovery wake is being requeued.
	w.ScheduleEvent(WakeRequest{SwarmID: "s", MemberName: "m", ConvID: "c1", Seq: 5, Reason: "board chat", Debounce: time.Second})
	recoveryRetry := &wakeTarget{
		swarmID:       "s",
		memberName:    "m",
		convID:        "c1",
		latestSeq:     5,
		deliveryKey:   "probe-prb123",
		commitment:    true,
		urgent:        true,
		reasons:       []string{"eventum review probe"},
		actionPrompts: []string{"- [EVENTUM PROBE prb123]"},
		retryCount:    1,
	}
	w.requeueRetry("s:m", recoveryRetry, 50*time.Millisecond)
	c.advance(100 * time.Millisecond)

	if len(h.sent) != 1 {
		t.Fatalf("expected 1 merged delivery, got %d", len(h.sent))
	}
	wantID := "nectere-wake-s-m-5-probe-prb123"
	if h.sent[0].ClientMessageID != wantID {
		t.Fatalf("ClientMessageID=%q want %q", h.sent[0].ClientMessageID, wantID)
	}
	if len(observations) != 1 || observations[0].DeliveryKey != "probe-prb123" {
		t.Fatalf("expected observation DeliveryKey=probe-prb123, got %+v", observations)
	}
}
