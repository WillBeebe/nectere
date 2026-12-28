package runtime

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestWakeRouter_CancelStalePreservesCommitmentAndUrgentPeerWakes(t *testing.T) {
	clk := newFakeClock()
	host := &wakeHostFake{status: "IDLE"}
	var delivered []uint64
	var mu sync.Mutex
	w := NewWakeRouter(host, 50*time.Millisecond, func(_, _ string, seq uint64, _ string) {
		mu.Lock()
		delivered = append(delivered, seq)
		mu.Unlock()
	}, 64, clk)
	defer w.Stop()

	// Commitment wake (e.g. ReportWork/WitnessReview without DeliveryKey) must survive non-kill CancelStale.
	w.ScheduleEvent(WakeRequest{
		SwarmID:    "s1",
		MemberName: "coord",
		ConvID:     "conv",
		Seq:        10,
		Reason:     "work_reported",
		Commitment: true,
		Urgent:     true,
	})
	w.CancelStale("s1", "coord", 10)
	if !w.Pending("s1", "coord") {
		t.Fatal("CancelStale wiped queued commitment wake")
	}

	// UrgentPeer wake must also survive non-kill CancelStale.
	w.ScheduleEvent(WakeRequest{
		SwarmID:    "s1",
		MemberName: "peer",
		ConvID:     "conv",
		Seq:        12,
		Reason:     "request_reply",
		UrgentPeer: true,
	})
	w.CancelStale("s1", "peer", 12)
	if !w.Pending("s1", "peer") {
		t.Fatal("CancelStale wiped queued urgentPeer wake")
	}

	// Plain non-commitment wake IS still canceled by CancelStale.
	w.ScheduleEvent(WakeRequest{
		SwarmID:    "s1",
		MemberName: "plain",
		ConvID:     "conv",
		Seq:        14,
		Reason:     "fyi",
	})
	w.CancelStale("s1", "plain", 14)
	if w.Pending("s1", "plain") {
		t.Fatal("CancelStale should still cancel plain non-commitment wake")
	}

	// Kill sentinel (^uint64(0)) cancels everything including commitment wakes.
	w.CancelStale("s1", "peer", ^uint64(0))
	if w.Pending("s1", "peer") {
		t.Fatal("CancelStale with kill sentinel should cancel commitment/urgentPeer wake")
	}

	clk.advance(60 * time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(delivered)
		mu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	got := append([]uint64(nil), delivered...)
	mu.Unlock()
	if len(got) != 1 || got[0] != 10 {
		t.Fatalf("expected only commitment wake seq=10 delivered, got %v", got)
	}
}

func TestWakeRouter_FlushDeferredDuringInFlightRetryAndNotBeforeClear(t *testing.T) {
	clk := newFakeClock()
	inStatusCheck := make(chan struct{})
	releaseStatusCheck := make(chan struct{})
	var releaseOnce sync.Once
	var statusCalls atomic.Int32
	var curStatus atomic.Value
	curStatus.Store("RUNNING")

	host := &wakeHostFake{
		observe: func(ctx context.Context) error {
			n := statusCalls.Add(1)
			if n == 1 {
				close(inStatusCheck)
				select {
				case <-releaseStatusCheck:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		},
	}
	// Wrap wakeHostFake to read dynamic curStatus.
	dynHost := &dynamicStatusWakeHost{base: host, status: &curStatus}

	var delivered atomic.Int32
	w := NewWakeRouter(dynHost, 10*time.Millisecond, func(_, _ string, _ uint64, _ string) {
		delivered.Add(1)
	}, 64, clk)
	defer w.Stop()
	// Single retry budget: if in-flight RUNNING retry reaches exhaustion without flushReset, it would drop.
	w.SetRetryBackoffs([]time.Duration{5 * time.Second})

	w.ScheduleEvent(WakeRequest{
		SwarmID:    "s1",
		MemberName: "w1",
		ConvID:     "conv",
		Seq:        5,
		Reason:     "task leased",
		Commitment: true,
		Urgent:     true,
	})
	// Move to last-chance retryCount=1 so the next RUNNING observation would normally exhaust.
	w.mu.Lock()
	w.pending["s1:w1"].retryCount = 1
	w.pending["s1:w1"].notBefore = clk.Now().Add(30 * time.Second)
	w.mu.Unlock()

	// Clear notBefore via FlushDeferredForMember while pending.
	if !w.FlushDeferredForMember("s1", "w1") {
		t.Fatal("expected FlushDeferredForMember to succeed while pending")
	}
	w.mu.Lock()
	nb := w.pending["s1:w1"].notBefore
	w.mu.Unlock()
	if !nb.IsZero() {
		t.Fatalf("expected FlushDeferredForMember to clear notBefore, got %v", nb)
	}

	// Re-arm retryCount=1 (exhaustion edge) and trigger flush in background so we race FlushDeferredForMember mid-flight.
	w.mu.Lock()
	w.pending["s1:w1"].retryCount = 1
	w.mu.Unlock()
	go clk.advance(15 * time.Millisecond)

	select {
	case <-inStatusCheck:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for in-flight flush status check")
	}

	// Member finishes turn and parks while flush is mid-flight seeing stale RUNNING.
	curStatus.Store("IDLE")
	_ = w.FlushDeferredForMember("s1", "w1")
	releaseOnce.Do(func() { close(releaseStatusCheck) })

	// Advance only past urgentDebounce (15ms), NOT 5s: in-flight flushReset must re-arm urgently instead of exhausting.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !w.Pending("s1", "w1") && delivered.Load() == 0 {
		time.Sleep(5 * time.Millisecond)
	}
	clk.advance(20 * time.Millisecond)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && delivered.Load() < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if delivered.Load() != 1 {
		t.Fatalf("expected urgent delivery after in-flight FlushDeferredForMember, got delivered=%d", delivered.Load())
	}
}

type dynamicStatusWakeHost struct {
	base   *wakeHostFake
	status *atomic.Value
}

func (d *dynamicStatusWakeHost) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	if _, err := d.base.GetAllCascadeTrajectories(ctx); err != nil {
		return nil, err
	}
	st, _ := d.status.Load().(string)
	return map[string]lsclient.TrajectorySummary{"conv": {Status: st}}, nil
}

func (d *dynamicStatusWakeHost) GetAllCascadeTrajectoriesFresh(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return d.GetAllCascadeTrajectories(ctx)
}

func (d *dynamicStatusWakeHost) SendUserCascadeMessage(ctx context.Context, p lsclient.SendMessageParams) error {
	return d.base.SendUserCascadeMessage(ctx, p)
}

func TestWakeRouter_FreshStatusBypassesPrecondSuppressionAndShouldDeferReconcile(t *testing.T) {
	var attempts atomic.Int32
	var block atomic.Bool
	block.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if block.Load() {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"code":"failed_precondition","message":"failed_precondition: ongoing turn"}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	client := lsclient.New(srv.URL, "csrf-tok")
	clk := newFakeClock()
	host := &wakeHostFake{status: "IDLE"}
	var delivered atomic.Int32
	w := NewWakeRouter(host, 10*time.Millisecond, func(_, _ string, _ uint64, _ string) {
		delivered.Add(1)
	}, 64, clk)
	defer w.Stop()
	w.SetPreconditionBackoffForTests(100*time.Millisecond, 800*time.Millisecond)
	w.SetHostDelivery(func(ctx context.Context, _ WakeObservation, p lsclient.SendMessageParams) error {
		return client.SendUserCascadeMessage(ctx, p)
	})

	// Seq 50 hits failed_precondition -> backoff active with b.seq=50.
	w.ScheduleEvent(WakeRequest{SwarmID: "s1", MemberName: "w1", ConvID: "conv", Seq: 50, Reason: "report", Urgent: true, Commitment: true})
	clk.advance(10 * time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !w.IsPrecondBackedOff("conv", 50) {
		time.Sleep(5 * time.Millisecond)
	}

	// ShouldDeferReconcile MUST defer same-seq 50, MUST NOT defer unqueued newer seq 51.
	if !w.ShouldDeferReconcile("s1", "w1", "conv", 50) {
		t.Fatal("expected ShouldDeferReconcile=true for suppressed seq=50")
	}
	if w.ShouldDeferReconcile("s1", "w1", "conv", 51) {
		t.Fatal("expected ShouldDeferReconcile=false for unqueued newer seq=51 during precond backoff")
	}

	// FreshStatus=true (like MarkWait park flush) on seq=50 must NOT be dropped during backoff.
	block.Store(false)
	w.ScheduleEvent(WakeRequest{
		SwarmID:     "s1",
		MemberName:  "w1",
		ConvID:      "conv",
		Seq:         50,
		Reason:      "flushed deferred wake #50 on park",
		Urgent:      true,
		Commitment:  true,
		FreshStatus: true,
	})
	if !w.Pending("s1", "w1") {
		t.Fatal("expected FreshStatus=true wake for seq=50 to queue behind base floor instead of dropping")
	}

	clk.advance(120 * time.Millisecond)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && delivered.Load() < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if delivered.Load() != 1 {
		t.Fatalf("expected automatic delivery of FreshStatus wake after base floor, got delivered=%d", delivered.Load())
	}
}

func TestIsCommitmentWakeReason_UpstreamAndLifecycle(t *testing.T) {
	for _, reason := range []string{
		"all 2 upstream swarm dependencies completed",
		"downstream wait_blocked on upstream failure",
		"Accord gate_1 resolved",
		"claim released",
	} {
		if !IsCommitmentWakeReason(reason) {
			t.Errorf("expected IsCommitmentWakeReason(%q) = true", reason)
		}
	}
	if IsCommitmentWakeReason("casual board fyi") {
		t.Error("expected casual chat not to be marked commitment")
	}
}
