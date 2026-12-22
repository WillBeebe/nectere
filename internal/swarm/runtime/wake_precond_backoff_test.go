package runtime

import (
	"context"
	"net/http"
	"net/http/httptest"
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
