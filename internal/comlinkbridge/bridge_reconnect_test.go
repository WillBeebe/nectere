package comlinkbridge

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type lockedLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lockedLogBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *lockedLogBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func TestBridgeReconnect_NilZeroAndClosedGuards(t *testing.T) {
	var nilBridge *Bridge
	if nilBridge.WakeReconnect() {
		t.Fatal("nilBridge.WakeReconnect() = true, want false")
	}
	if st := nilBridge.ReconnectStatus(); st.Configured || st.State != "" {
		t.Fatalf("nilBridge.ReconnectStatus() = %+v, want zero value", st)
	}

	zeroBridge := &Bridge{}
	if zeroBridge.WakeReconnect() {
		t.Fatal("zeroBridge.WakeReconnect() with nil wakeCh = true, want false")
	}
	if st := zeroBridge.ReconnectStatus(); !st.Configured {
		t.Fatalf("zeroBridge.ReconnectStatus().Configured = false, want true")
	}

	selfNum := testPeerNum("brguard0", "a")
	cl, ev, _ := startFakeHandset(t, selfNum, nil)
	b := StartWithClient(context.Background(), cl, ev, "", nil)

	st := b.ReconnectStatus()
	if !st.Configured || st.State != "connected" || st.Attempt != 0 || st.LastError != "" || st.NextRetryAt != "" {
		t.Fatalf("initial ReconnectStatus = %+v, want connected clean status", st)
	}
	if !b.WakeReconnect() {
		t.Fatal("active bridge WakeReconnect() = false, want true")
	}

	b.Close()
	if b.WakeReconnect() {
		t.Fatal("closed bridge WakeReconnect() = true, want false")
	}
}

func TestBridgeReconnect_WakeDrainedOnEntryResetsBackoffAndClearsOnRecovery(t *testing.T) {
	selfNum := testPeerNum("brwake00", "b")
	cl1, ev1, srv1 := startFakeHandset(t, selfNum, nil)
	b := StartWithClient(context.Background(), cl1, ev1, "", nil)
	defer b.Close()

	// Seed a stale wake token while connected; reconnectClient must drain it once on entry.
	if !b.WakeReconnect() {
		t.Fatal("WakeReconnect before disconnect returned false")
	}

	var attempts atomic.Int32
	attemptCh := make(chan int32, 16)
	allowRecover := make(chan struct{})

	b.SetRestartFunc(func(ctx context.Context) (Carrier, string, int, error) {
		n := attempts.Add(1)
		attemptCh <- n
		if n <= 3 {
			return nil, "", 0, fmt.Errorf("dial: %w", &HandsetError{
				Code:      HandsetErrUnavailable,
				Message:   "relay\ndown\x07\tnow",
				Retryable: true,
			})
		}
		<-allowRecover
		cl2, _, _ := startFakeHandset(t, selfNum, nil)
		return cl2, selfNum, 16, nil
	}, 60*time.Millisecond, 5*time.Second)

	// Force disconnect to enter reconnectClient.
	srv1.mu.Lock()
	if closer, ok := srv1.w.(io.Closer); ok {
		_ = closer.Close()
	}
	srv1.mu.Unlock()

	if n := mustRecv(t, attemptCh, 2*time.Second, "attempt 1"); n != 1 {
		t.Fatalf("first attempt = %d, want 1", n)
	}

	waitCondition(t, 2*time.Second, "reconnecting status after attempt 1", func() bool {
		st := b.ReconnectStatus()
		return st.State == "reconnecting" && st.Attempt == 1 && st.NextRetryAt != ""
	})
	st1 := b.ReconnectStatus()
	if !st1.Configured || !strings.Contains(st1.LastError, "comlink handset unavailable: relay down now") {
		t.Fatalf("unexpected sanitized LastError after attempt 1: %+v", st1)
	}
	if _, err := time.Parse(time.RFC3339, st1.NextRetryAt); err != nil {
		t.Fatalf("invalid RFC3339 NextRetryAt %q: %v", st1.NextRetryAt, err)
	}

	// Verify the stale pre-disconnect wake token was drained and did NOT skip attempt 1 backoff.
	assertNoRecv(t, attemptCh, 30*time.Millisecond, "stale wake token must be drained on entry")

	// Wait for natural timer to fire attempt 2 (delay doubles from 60ms -> 120ms, so next sleep is >= 96ms).
	if n := mustRecv(t, attemptCh, 2*time.Second, "attempt 2"); n != 2 {
		t.Fatalf("second attempt = %d, want 2", n)
	}
	waitCondition(t, 2*time.Second, "reconnecting status after attempt 2", func() bool {
		st := b.ReconnectStatus()
		return st.State == "reconnecting" && st.Attempt == 2 && st.NextRetryAt != ""
	})

	// Wake immediately during the ~120ms backoff and verify backoff resets to baseDelay (60ms).
	wakeAt := time.Now()
	if !b.WakeReconnect() {
		t.Fatal("WakeReconnect during backoff returned false")
	}
	if n := mustRecv(t, attemptCh, 50*time.Millisecond, "attempt 3 woken immediately"); n != 3 {
		t.Fatalf("third attempt = %d, want 3", n)
	}
	if elapsed := time.Since(wakeAt); elapsed >= 50*time.Millisecond {
		t.Fatalf("wake took %s, expected immediate wakeup", elapsed)
	}

	waitCondition(t, 2*time.Second, "reconnecting status after attempt 3", func() bool {
		st := b.ReconnectStatus()
		return st.State == "reconnecting" && st.Attempt == 3 && st.NextRetryAt != ""
	})
	st3 := b.ReconnectStatus()
	next3, err := time.Parse(time.RFC3339, st3.NextRetryAt)
	if err != nil {
		t.Fatalf("parse attempt 3 NextRetryAt %q: %v", st3.NextRetryAt, err)
	}
	// Backoff was reset to baseDelay (60ms), so nextRetry <= ~72ms from now (well below doubled 240ms).
	// Note RFC3339 has 1s truncation granularity, so verify via timing of attempt 4 too.
	_ = next3
	close(allowRecover)
	start4 := time.Now()
	if n := mustRecv(t, attemptCh, 2*time.Second, "attempt 4 after reset backoff"); n != 4 {
		t.Fatalf("fourth attempt = %d, want 4", n)
	}
	if d4 := time.Since(start4); d4 > 140*time.Millisecond {
		t.Fatalf("attempt 4 waited %s after wake reset, expected <= 140ms (baseDelay=60ms)", d4)
	}

	waitCondition(t, 2*time.Second, "connected status after recovery", func() bool {
		st := b.ReconnectStatus()
		return st.Configured && st.State == "connected" && st.Attempt == 0 && st.LastError == "" && st.NextRetryAt == ""
	})
}

func TestBridgeReconnect_PermanentErrorParksUnavailableUntilWakeOrClose(t *testing.T) {
	var logs lockedLogBuffer
	origWriter := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(origWriter) })

	selfNum := testPeerNum("brperm00", "c")
	cl1, ev1, srv1 := startFakeHandset(t, selfNum, nil)
	b := StartWithClient(context.Background(), cl1, ev1, "", nil)
	defer b.Close()

	var attempts atomic.Int32
	attemptCh := make(chan int32, 8)
	b.SetRestartFunc(func(ctx context.Context) (Carrier, string, int, error) {
		n := attempts.Add(1)
		attemptCh <- n
		switch n {
		case 1:
			return nil, "", 0, &HandsetError{
				Code:    HandsetErrRevoked,
				Message: "device\nrevoked\x1b[31m",
			}
		case 2:
			return nil, "", 0, fmt.Errorf("wrapped: %w", &HandsetError{
				Code:    HandsetErrUnauthorized,
				Message: "token expired",
			})
		default:
			cl2, _, _ := startFakeHandset(t, selfNum, nil)
			return cl2, selfNum, 12, nil
		}
	}, 10*time.Millisecond, 30*time.Millisecond)

	srv1.mu.Lock()
	if closer, ok := srv1.w.(io.Closer); ok {
		_ = closer.Close()
	}
	srv1.mu.Unlock()

	if n := mustRecv(t, attemptCh, 2*time.Second, "permanent attempt 1"); n != 1 {
		t.Fatalf("attempt = %d, want 1", n)
	}
	waitCondition(t, 2*time.Second, "unavailable state", func() bool {
		st := b.ReconnectStatus()
		return st.State == "unavailable" && st.Attempt == 1 && st.NextRetryAt == ""
	})
	st1 := b.ReconnectStatus()
	if !strings.Contains(st1.LastError, "comlink handset revoked: device revoked") {
		t.Fatalf("unexpected LastError: %+v", st1)
	}

	// Must remain parked without spinning even though baseDelay is 10ms.
	assertNoRecv(t, attemptCh, 70*time.Millisecond, "parked in unavailable without wake")
	if count := strings.Count(logs.String(), "handset reconnect permanently unavailable"); count != 1 {
		t.Fatalf("unavailable log count = %d, want 1 (logs=%s)", count, logs.String())
	}

	// Wake once -> transitions unavailable -> reconnecting -> permanent error -> unavailable (logs 2nd transition).
	if !b.WakeReconnect() {
		t.Fatal("first WakeReconnect from unavailable returned false")
	}
	if n := mustRecv(t, attemptCh, 2*time.Second, "permanent attempt 2 after wake"); n != 2 {
		t.Fatalf("attempt = %d, want 2", n)
	}
	// The manager publishes status under the lock, then logs after unlocking.
	// Observing the new state alone doesn't mean the log entry is visible.
	waitCondition(t, 2*time.Second, "unavailable state and log for attempt 2", func() bool {
		st := b.ReconnectStatus()
		return st.State == "unavailable" && st.Attempt == 2 && st.NextRetryAt == "" &&
			strings.Count(logs.String(), "handset reconnect permanently unavailable") >= 2
	})
	if count := strings.Count(logs.String(), "handset reconnect permanently unavailable"); count != 2 {
		t.Fatalf("unavailable log count after wake transition = %d, want 2", count)
	}

	// Wake again -> recovers cleanly.
	if !b.WakeReconnect() {
		t.Fatal("second WakeReconnect from unavailable returned false")
	}
	if n := mustRecv(t, attemptCh, 2*time.Second, "recovery attempt 3"); n != 3 {
		t.Fatalf("attempt = %d, want 3", n)
	}
	waitCondition(t, 2*time.Second, "connected after permanent recovery", func() bool {
		st := b.ReconnectStatus()
		return st.State == "connected" && st.Attempt == 0 && st.LastError == "" && st.NextRetryAt == ""
	})

	// Close while parked in unavailable must unblock immediately.
	cl3, ev3, srv3 := startFakeHandset(t, testPeerNum("brperm01", "d"), nil)
	b2 := StartWithClient(context.Background(), cl3, ev3, "", nil)
	b2.SetRestartFunc(func(ctx context.Context) (Carrier, string, int, error) {
		return nil, "", 0, &HandsetError{Code: HandsetErrForbidden, Message: "forbidden"}
	}, 10*time.Millisecond, 20*time.Millisecond)
	srv3.mu.Lock()
	if closer, ok := srv3.w.(io.Closer); ok {
		_ = closer.Close()
	}
	srv3.mu.Unlock()
	waitCondition(t, 2*time.Second, "b2 unavailable", func() bool {
		return b2.ReconnectStatus().State == "unavailable"
	})
	closedCh := make(chan struct{})
	go func() {
		b2.Close()
		close(closedCh)
	}()
	mustRecv(t, closedCh, 2*time.Second, "b2.Close while parked unavailable")
}

func TestBridgeReconnect_WakeReconnectWakesFederationRedialRaceFree(t *testing.T) {
	selfNum := testPeerNum("brfed000", "e")
	peerNum := testPeerNum("brfed001", "f")
	cl, srv := startRegisteredHandset(t, selfNum, peerContacts("peer-f", peerNum), ClientOptions{}, 16)
	b := startTestBridge(t, cl, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		WorkspacePeersRaw: peerNum,
		RedialBaseDelay:   10 * time.Second,
		RedialMaxDelay:    45 * time.Second,
	})
	b.Federation.TriggerRedialAll()

	waitCondition(t, 2*time.Second, "workspace circuit enters redialing", func() bool {
		b.Federation.mu.Lock()
		defer b.Federation.mu.Unlock()
		c := b.Federation.circuits[peerNum]
		return c != nil && c.redialing
	})

	// Exercise concurrent ReconnectStatus + WakeReconnect without holding b.mu across f.mu.
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 10 {
				_ = b.ReconnectStatus()
				_ = b.WakeReconnect()
			}
		})
	}
	wg.Wait()

	d := mustRecv(t, srv.dialCh, 2*time.Second, "WakeReconnect triggers immediate Federation redial")
	if d.To != peerNum {
		t.Fatalf("dial target = %s, want %s", d.To, peerNum)
	}
}

func TestBridgeReconnect_EnrollmentConnectionFailedRetriesWithoutWake(t *testing.T) {
	var logs lockedLogBuffer
	origWriter := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(origWriter) })

	selfNum := testPeerNum("brenr000", "g")
	cl1, ev1, srv1 := startFakeHandset(t, selfNum, nil)
	b := StartWithClient(context.Background(), cl1, ev1, "", nil)
	defer b.Close()

	var attempts atomic.Int32
	attemptCh := make(chan int32, 16)
	b.SetRestartFunc(func(ctx context.Context) (Carrier, string, int, error) {
		n := attempts.Add(1)
		attemptCh <- n
		switch n {
		case 1:
			return nil, "", 0, fmt.Errorf("comlink handset register: %w", &HandsetError{
				Code:       HandsetErrInvalidRequest,
				Message:    "enrollment connection failed",
				Retryable:  false,
				HTTPStatus: 400,
				Phase:      "enroll",
			})
		case 2:
			return nil, "", 0, fmt.Errorf("comlink handset register: %w", &HandsetError{
				Code:      HandsetErrInvalidRequest,
				Message:   "load shed",
				Retryable: false,
				Phase:     "register",
				err:       errors.New("enrollment connection failed: dial tcp 127.0.0.1:7445: connect: connection refused"),
			})
		case 3:
			return nil, "", 0, errors.New("comlink handset register: enrollment connection failed: EOF")
		default:
			cl2, _, _ := startFakeHandset(t, selfNum, nil)
			return cl2, selfNum, 16, nil
		}
	}, 10*time.Millisecond, 30*time.Millisecond)

	srv1.mu.Lock()
	if closer, ok := srv1.w.(io.Closer); ok {
		_ = closer.Close()
	}
	srv1.mu.Unlock()

	for want := int32(1); want <= 4; want++ {
		n := mustRecv(t, attemptCh, 2*time.Second, fmt.Sprintf("enrollment retry attempt %d without wake", want))
		if n != want {
			t.Fatalf("attempt = %d, want %d", n, want)
		}
	}

	waitCondition(t, 2*time.Second, "connected after transient enrollment retries", func() bool {
		st := b.ReconnectStatus()
		return st.Configured && st.State == "connected" && st.Attempt == 0 && st.LastError == "" && st.NextRetryAt == ""
	})
	if strings.Contains(logs.String(), "handset reconnect permanently unavailable") {
		t.Fatalf("transient enrollment failure unexpectedly latched unavailable: %s", logs.String())
	}
}
