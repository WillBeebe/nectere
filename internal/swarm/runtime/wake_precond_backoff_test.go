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

func TestWakeRouter_PreconditionBlockedExponentialBackoff(t *testing.T) {
	var attempts atomic.Int32
	var block atomic.Bool
	block.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if block.Load() {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"code":"failed_precondition","message":"failed_precondition: cannot send message: there is an ongoing battle in this conversation"}`))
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
	w.SetPreconditionBackoffForTests(100*time.Millisecond, 400*time.Millisecond)
	w.SetHostDelivery(func(ctx context.Context, _ WakeObservation, p lsclient.SendMessageParams) error {
		return client.SendUserCascadeMessage(ctx, p)
	})

	req := WakeRequest{SwarmID: "swm-b8", MemberName: "coordinator", ConvID: "conv", Seq: 65, Reason: "test", Urgent: true, Commitment: true}
	waitForAttempts := func(want int32) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if attempts.Load() == want {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("attempts=%d, want %d", attempts.Load(), want)
	}

	// Attempt 1 fails -> backoff 100ms.
	w.ScheduleEvent(req)
	clk.advance(100 * time.Millisecond)
	waitForAttempts(1)
	// Give flush goroutine a moment to record backoff before re-scheduling.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !w.isPrecondBackedOff("conv", 65, clk.Now()) {
		time.Sleep(5 * time.Millisecond)
	}

	// Rapid watchdog-style retries inside the 100ms window must be suppressed.
	for range 5 {
		w.ScheduleEvent(req)
	}
	clk.advance(50 * time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	if got := attempts.Load(); got != 1 {
		t.Fatalf("expected suppressed retries during first backoff window, got attempts=%d", got)
	}

	// Advance past 100ms -> attempt 2 fires and doubles backoff to 200ms.
	clk.advance(60 * time.Millisecond)
	w.ScheduleEvent(req)
	clk.advance(10 * time.Millisecond)
	waitForAttempts(2)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		w.precondMu.Lock()
		f := w.precondBackoff["conv"].failures
		w.precondMu.Unlock()
		if f == 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Still suppressed at +150ms from attempt 2 (strictly inside 200ms window).
	clk.advance(150 * time.Millisecond)
	w.ScheduleEvent(req)
	time.Sleep(20 * time.Millisecond)
	if got := attempts.Load(); got != 2 {
		t.Fatalf("expected suppressed retry inside 200ms window, got attempts=%d", got)
	}

	// Advance past 200ms and unblock -> attempt 3 succeeds and clears backoff.
	block.Store(false)
	clk.advance(60 * time.Millisecond)
	w.ScheduleEvent(req)
	clk.advance(20 * time.Millisecond)
	waitForAttempts(3)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && delivered.Load() != 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if delivered.Load() != 1 {
		t.Fatalf("expected delivered=1 after precondition cleared, got %d", delivered.Load())
	}
	if w.isPrecondBackedOff("conv", 65, clk.Now()) {
		t.Fatal("expected precondition backoff cleared after successful delivery")
	}

	w.Stop()
	w.precondMu.Lock()
	left := len(w.precondBackoff)
	w.precondMu.Unlock()
	if left != 0 {
		t.Fatalf("expected empty precondBackoff after Stop, got %d", left)
	}
}

func TestWakeRouter_NewerSeqDuringPrecondBackoffIsScheduledNotDropped(t *testing.T) {
	var attempts atomic.Int32
	var block atomic.Bool
	block.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if block.Load() {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"code":"failed_precondition","message":"failed_precondition: cannot send message: ongoing turn"}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	client := lsclient.New(srv.URL, "csrf-tok")
	clk := newFakeClock()
	host := &wakeHostFake{status: "IDLE"}
	var seqMu sync.Mutex
	var deliveredSeqs []uint64
	var deferredSeqs []uint64
	w := NewWakeRouter(host, 10*time.Millisecond, func(_, _ string, seq uint64, _ string) {
		seqMu.Lock()
		deliveredSeqs = append(deliveredSeqs, seq)
		seqMu.Unlock()
	}, 64, clk)
	defer w.Stop()
	w.SetCallbacks(func(_, _ string, seq uint64, _ string) {
		seqMu.Lock()
		deferredSeqs = append(deferredSeqs, seq)
		seqMu.Unlock()
	}, nil, nil)
	w.SetPreconditionBackoffForTests(100*time.Millisecond, 400*time.Millisecond)
	w.SetHostDelivery(func(ctx context.Context, _ WakeObservation, p lsclient.SendMessageParams) error {
		return client.SendUserCascadeMessage(ctx, p)
	})

	// Earlier seq 200 hits failed_precondition -> backoff window [10ms, 110ms).
	w.ScheduleEvent(WakeRequest{SwarmID: "swm-214", MemberName: "worker", ConvID: "conv", Seq: 200, Reason: "prior", Urgent: true, Commitment: true})
	clk.advance(10 * time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !w.isPrecondBackedOff("conv", 214, clk.Now()) {
		time.Sleep(5 * time.Millisecond)
	}

	// Unblock host and schedule newer seq 214 (WITHOUT DeliveryKey) inside the 100ms backoff window.
	// It must NOT be dropped: it records PendingWakeSeq via onWakeDeferred and fires automatically once 100ms expires.
	block.Store(false)
	w.ScheduleEvent(WakeRequest{SwarmID: "swm-214", MemberName: "worker", ConvID: "conv", Seq: 214, Reason: "auto-reclaim", Urgent: true, Commitment: true})
	if !w.Pending("swm-214", "worker") {
		t.Fatal("expected seq=214 to stay queued during precond backoff window rather than being dropped")
	}
	seqMu.Lock()
	gotDef := append([]uint64(nil), deferredSeqs...)
	seqMu.Unlock()
	if len(gotDef) == 0 || gotDef[len(gotDef)-1] != 214 {
		t.Fatalf("expected onWakeDeferred called with seq 214, got %v", gotDef)
	}

	// Still suppressed before 100ms floor expires.
	clk.advance(50 * time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	if attempts.Load() != 1 {
		t.Fatalf("expected seq=214 to wait for base backoff floor, got attempts=%d", attempts.Load())
	}

	// Once 100ms floor elapses, queued timer fires seq=214 automatically without any external retry.
	clk.advance(60 * time.Millisecond)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && attempts.Load() < 2 {
		time.Sleep(5 * time.Millisecond)
	}
	for time.Now().Before(deadline) {
		seqMu.Lock()
		n := len(deliveredSeqs)
		seqMu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	seqMu.Lock()
	gotDel := append([]uint64(nil), deliveredSeqs...)
	seqMu.Unlock()
	if len(gotDel) != 1 || gotDel[0] != 214 {
		t.Fatalf("expected automatic delivery of seq=214 after backoff floor, got %v (attempts=%d)", gotDel, attempts.Load())
	}
}

func TestWakeRouter_KeyedClaimAndDelayedSeqPrecondBlockedRetryAutomatically(t *testing.T) {
	var attempts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 || n == 3 || n == 4 {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"code":"failed_precondition","message":"failed_precondition: cannot send message: ongoing turn"}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	client := lsclient.New(srv.URL, "csrf-tok")
	clk := newFakeClock()
	host := &wakeHostFake{status: "IDLE"}
	var seqMu sync.Mutex
	var deliveredSeqs []uint64
	var deferredSeqs []uint64
	w := NewWakeRouter(host, 10*time.Millisecond, func(_, _ string, seq uint64, _ string) {
		seqMu.Lock()
		deliveredSeqs = append(deliveredSeqs, seq)
		seqMu.Unlock()
	}, 64, clk)
	defer w.Stop()
	w.SetCallbacks(func(_, _ string, seq uint64, _ string) {
		seqMu.Lock()
		deferredSeqs = append(deferredSeqs, seq)
		seqMu.Unlock()
	}, nil, nil)
	w.SetPreconditionBackoffForTests(80*time.Millisecond, 320*time.Millisecond)
	w.SetHostDelivery(func(ctx context.Context, _ WakeObservation, p lsclient.SendMessageParams) error {
		return client.SendUserCascadeMessage(ctx, p)
	})

	// 1. Keyed claim wake (like claim-t_214-g2) hitting transient 400 must defer AND retry automatically
	// after precondition backoff expires without any external ScheduleEvent.
	w.ScheduleEvent(WakeRequest{
		SwarmID:     "swm-keyed",
		MemberName:  "worker",
		ConvID:      "conv",
		Seq:         214,
		DeliveryKey: "claim-t_214-g2",
		Reason:      "auto-reclaim",
		Urgent:      true,
		Commitment:  true,
		FreshStatus: true,
	})
	clk.advance(10 * time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		seqMu.Lock()
		nDef := len(deferredSeqs)
		seqMu.Unlock()
		if nDef >= 1 && w.Pending("swm-keyed", "worker") {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !w.Pending("swm-keyed", "worker") {
		t.Fatal("expected keyed claim wake failing with 400 failed_precondition to schedule retry")
	}

	// Must not retry before 80ms backoff elapses.
	clk.advance(40 * time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	if attempts.Load() != 1 {
		t.Fatalf("expected keyed claim retry to respect 80ms backoff, got attempts=%d", attempts.Load())
	}

	// Advance past 80ms backoff -> attempt 2 runs automatically and succeeds without another ScheduleEvent.
	clk.advance(50 * time.Millisecond)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		seqMu.Lock()
		n := len(deliveredSeqs)
		seqMu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	seqMu.Lock()
	gotDel1 := append([]uint64(nil), deliveredSeqs...)
	seqMu.Unlock()
	if len(gotDel1) != 1 || gotDel1[0] != 214 {
		t.Fatalf("expected keyed claim seq=214 delivered on automatic retry, got %v", gotDel1)
	}

	// 2. Also verify unkeyed delayed seq > b.seq that still hits 400 on attempt 4 retries automatically too.
	// Attempt 3 fails on seq=215, seq=216 queues behind backoff, attempt 4 ALSO hits 400, and attempt 5 delivers seq=216 automatically.
	w.ScheduleEvent(WakeRequest{SwarmID: "swm-keyed", MemberName: "worker", ConvID: "conv", Seq: 215, Urgent: true, Commitment: true})
	clk.advance(10 * time.Millisecond)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !w.isPrecondBackedOff("conv", 216, clk.Now()) {
		time.Sleep(5 * time.Millisecond)
	}
	// Schedule newer unkeyed seq=216 during backoff; attempt 4 fails at +80ms, then automatic retry at +160ms delivers attempt 5.
	w.ScheduleEvent(WakeRequest{SwarmID: "swm-keyed", MemberName: "worker", ConvID: "conv", Seq: 216, Urgent: true, Commitment: true})
	clk.advance(90 * time.Millisecond)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && attempts.Load() < 4 {
		time.Sleep(5 * time.Millisecond)
	}
	clk.advance(200 * time.Millisecond)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		seqMu.Lock()
		n := len(deliveredSeqs)
		seqMu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	seqMu.Lock()
	gotDel2 := append([]uint64(nil), deliveredSeqs...)
	seqMu.Unlock()
	if len(gotDel2) < 2 || gotDel2[1] != 216 {
		t.Fatalf("expected automatic delivery of seq=216, got %v (attempts=%d)", gotDel2, attempts.Load())
	}
}
