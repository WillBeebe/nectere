package comlinkbridge

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func startEnrollmentRetryMockClient(t *testing.T, selfNum string, registerFn func(attempt int32) (isErr bool, payload map[string]any)) (*Client, io.Closer) {
	t.Helper()
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	var writeMu sync.Mutex
	var regCalls atomic.Int32

	writeMsg := func(v any) {
		raw, err := json.Marshal(v)
		if err != nil {
			return
		}
		writeMu.Lock()
		defer writeMu.Unlock()
		_, _ = s2cW.Write(append(raw, '\n'))
	}

	go func() {
		defer s2cW.Close()
		sc := bufio.NewScanner(c2sR)
		sc.Buffer(make([]byte, 64*1024), 1024*1024)
		for sc.Scan() {
			var req struct {
				ID     *int64 `json:"id"`
				Method string `json:"method"`
				Params struct {
					Name string `json:"name"`
				} `json:"params"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil || req.ID == nil {
				continue
			}
			switch req.Method {
			case "initialize":
				writeMsg(map[string]any{
					"jsonrpc": "2.0",
					"id":      *req.ID,
					"result": map[string]any{
						"protocolVersion": "2025-06-18",
						"capabilities": map[string]any{
							"experimental": map[string]any{
								EventCapability:    map[string]int{"version": EventVersion},
								OutcomesCapability: map[string]int{"version": OutcomesVersion},
							},
						},
					},
				})
			case "tools/call":
				if req.Params.Name == "register" {
					n := regCalls.Add(1)
					isErr, body := registerFn(n)
					if isErr {
						writeMsg(map[string]any{
							"jsonrpc": "2.0",
							"id":      *req.ID,
							"result": map[string]any{
								"isError":           true,
								"structuredContent": body,
								"content": []map[string]any{
									{"type": "text", "text": fmt.Sprint(body["message"])},
								},
							},
						})
					} else {
						rawBody, _ := json.Marshal(body)
						writeMsg(map[string]any{
							"jsonrpc": "2.0",
							"id":      *req.ID,
							"result": map[string]any{
								"content": []map[string]any{
									{"type": "text", "text": string(rawBody)},
								},
							},
						})
					}
				}
			}
		}
	}()

	cl, err := ConnectPipes(context.Background(), s2cR, c2sW, ClientOptions{})
	if err != nil {
		t.Fatalf("ConnectPipes: %v", err)
	}
	t.Cleanup(func() {
		cl.Close()
		_ = c2sR.Close()
		_ = s2cW.Close()
	})
	return cl, s2cW
}

// TestBridgeEnrollmentRetry_N06FariCtrlEndToEndWireReconnect reproduces the
// n06_fari_ctrl failure: an active Bridge disconnects, hits MCP wire-level
// HandsetError(invalid_request, "enrollment connection failed") under load,
// retries automatically with bounded backoff without manual wake, and recovers
// with Federation redial.
func TestBridgeEnrollmentRetry_N06FariCtrlEndToEndWireReconnect(t *testing.T) {
	var logs lockedLogBuffer
	origWriter := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(origWriter) })

	selfNum := testPeerNum("n06ctrl0", "a")
	peerNum := testPeerNum("n06peer0", "b")

	cl1, srv1 := startRegisteredHandset(t, selfNum, peerContacts("peer-b", peerNum), ClientOptions{}, 16)
	b := StartWithClientOptions(context.Background(), cl1, nil, "", nil, FederationOptions{
		SelfNumber:        selfNum,
		WorkspacePeersRaw: peerNum,
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})
	defer b.Close()

	var attempts atomic.Int32
	attemptCh := make(chan int32, 8)
	recoveredSrvCh := make(chan *fakeHandsetServer, 1)

	b.SetRestartFunc(func(ctx context.Context) (Carrier, string, int, error) {
		n := attempts.Add(1)
		attemptCh <- n
		if n <= 2 {
			mockCli, _ := startEnrollmentRetryMockClient(t, selfNum, func(_ int32) (bool, map[string]any) {
				status := 422
				phase := "enroll"
				if n == 2 {
					status = 400
					phase = "register"
				}
				return true, map[string]any{
					"code":        HandsetErrInvalidRequest,
					"message":     "enrollment connection failed",
					"retryable":   false,
					"http_status": status,
					"phase":       phase,
				}
			})
			defer mockCli.Close()
			num, mc, err := mockCli.Register(ctx, 16)
			if err != nil {
				return nil, "", 0, fmt.Errorf("comlink handset register: %w", err)
			}
			return mockCli, num, mc, nil
		}
		cl2, srv2 := startRegisteredHandset(t, selfNum, peerContacts("peer-b", peerNum), ClientOptions{}, 16)
		trySend(recoveredSrvCh, srv2)
		return cl2, selfNum, 16, nil
	}, 10*time.Millisecond, 30*time.Millisecond)

	// Force disconnect on initial handset pipe to trigger reconnectClient.
	srv1.mu.Lock()
	if closer, ok := srv1.w.(io.Closer); ok {
		_ = closer.Close()
	}
	srv1.mu.Unlock()

	for want := int32(1); want <= 3; want++ {
		if got := mustRecv(t, attemptCh, 2*time.Second, fmt.Sprintf("attempt %d", want)); got != want {
			t.Fatalf("attempt = %d, want %d", got, want)
		}
	}

	srv2 := mustRecv(t, recoveredSrvCh, 2*time.Second, "recovered handset server")
	d := mustRecv(t, srv2.dialCh, 2*time.Second, "automatic federation redial after enrollment reconnect")
	if d.To != peerNum {
		t.Fatalf("redial target = %s, want %s", d.To, peerNum)
	}

	waitCondition(t, 2*time.Second, "connected state after automatic recovery", func() bool {
		st := b.ReconnectStatus()
		return st.Configured && st.State == "connected" && st.Attempt == 0 && st.LastError == "" && st.NextRetryAt == ""
	})
	if strings.Contains(logs.String(), "handset reconnect permanently unavailable") {
		t.Fatalf("enrollment connection failed unexpectedly latched unavailable: %s", logs.String())
	}
}

func TestBridgeEnrollmentRetry_PreservesPermanentErrors(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{
			name: "unrelated_invalid_request_max_calls",
			err: fmt.Errorf("comlink handset register: %w", &HandsetError{
				Code:    HandsetErrInvalidRequest,
				Message: "max_calls must be between 1 and 128",
				Phase:   "register",
			}),
		},
		{
			name: "unrelated_invalid_request_plain",
			err:  &HandsetError{Code: HandsetErrInvalidRequest, Message: "bad request"},
		},
		{
			name: "auth_unauthorized_with_enrollment_message",
			err: fmt.Errorf("comlink handset register: %w", &HandsetError{
				Code:       HandsetErrUnauthorized,
				Message:    "enrollment connection failed",
				HTTPStatus: 401,
				Phase:      "enroll",
			}),
		},
		{
			name: "auth_forbidden_with_enrollment_message",
			err: &HandsetError{
				Code:       HandsetErrForbidden,
				Message:    "enrollment connection failed",
				HTTPStatus: 403,
				Phase:      "enroll",
			},
		},
		{
			name: "auth_revoked_with_enrollment_message",
			err: &HandsetError{
				Code:    HandsetErrRevoked,
				Message: "enrollment connection failed: identity revoked",
				Phase:   "enroll",
			},
		},
		{
			name: "config_invalid_config_with_enrollment_message",
			err: &HandsetError{
				Code:    HandsetErrInvalidConfig,
				Message: "enrollment connection failed",
				Phase:   "config",
			},
		},
		{
			name: "invalid_request_wrapping_revoked_marker",
			err: fmt.Errorf("comlink handset register: %w", &HandsetError{
				Code:    HandsetErrInvalidRequest,
				Message: "enrollment connection failed: identity revoked",
			}),
		},
		{
			name: "invalid_request_wrapping_inner_unauthorized",
			err: fmt.Errorf("comlink handset register: %w", &HandsetError{
				Code:    HandsetErrInvalidRequest,
				Message: "enrollment connection failed",
				err:     &HandsetError{Code: HandsetErrUnauthorized, Message: "token expired"},
			}),
		},
		{
			name: "invalid_request_wrapping_invalid_ca",
			err: &HandsetError{
				Code:    HandsetErrInvalidRequest,
				Message: "enrollment connection failed: invalid CA",
			},
		},
		{
			name: "plain_os_not_exist",
			err:  fmt.Errorf("open roots: %w", os.ErrNotExist),
		},
		{
			name: "plain_exec_not_found",
			err:  fmt.Errorf("start comlink handset: %w", exec.ErrNotFound),
		},
		{
			name: "plain_revoked_enrollment",
			err:  errors.New("enrollment connection failed: identity revoked"),
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			selfNum := testPeerNum(fmt.Sprintf("perm%04d", i), "p")
			cl1, ev1, srv1 := startFakeHandset(t, selfNum, nil)
			b := StartWithClient(context.Background(), cl1, ev1, "", nil)
			defer b.Close()

			attemptCh := make(chan int32, 4)
			var attempts atomic.Int32
			b.SetRestartFunc(func(context.Context) (Carrier, string, int, error) {
				n := attempts.Add(1)
				attemptCh <- n
				return nil, "", 0, tc.err
			}, 10*time.Millisecond, 20*time.Millisecond)

			srv1.mu.Lock()
			if closer, ok := srv1.w.(io.Closer); ok {
				_ = closer.Close()
			}
			srv1.mu.Unlock()

			if n := mustRecv(t, attemptCh, 2*time.Second, "permanent attempt 1"); n != 1 {
				t.Fatalf("attempt = %d, want 1", n)
			}
			waitCondition(t, 2*time.Second, "latched unavailable", func() bool {
				st := b.ReconnectStatus()
				return st.State == "unavailable" && st.Attempt == 1 && st.NextRetryAt == ""
			})
			assertNoRecv(t, attemptCh, 60*time.Millisecond, "permanent error must not auto-retry")
		})
	}
}

func TestBridgeEnrollmentRetry_ContextCancellationDuringBackoff(t *testing.T) {
	runCancelTest := func(t *testing.T, trigger func(cancel context.CancelFunc, b *Bridge)) {
		t.Helper()
		parentCtx, cancel := context.WithCancel(context.Background())
		defer cancel()

		selfNum := testPeerNum("cancel00", "c")
		cl1, ev1, srv1 := startFakeHandset(t, selfNum, nil)
		b := StartWithClient(parentCtx, cl1, ev1, "", nil)
		defer b.Close()

		attemptCh := make(chan int32, 4)
		var attempts atomic.Int32
		b.SetRestartFunc(func(context.Context) (Carrier, string, int, error) {
			n := attempts.Add(1)
			attemptCh <- n
			return nil, "", 0, fmt.Errorf("comlink handset register: %w", &HandsetError{
				Code:       HandsetErrInvalidRequest,
				Message:    "enrollment connection failed",
				HTTPStatus: 400,
				Phase:      "enroll",
			})
		}, 10*time.Second, 60*time.Second)

		srv1.mu.Lock()
		if closer, ok := srv1.w.(io.Closer); ok {
			_ = closer.Close()
		}
		srv1.mu.Unlock()

		if n := mustRecv(t, attemptCh, 2*time.Second, "attempt 1 before backoff"); n != 1 {
			t.Fatalf("attempt = %d, want 1", n)
		}
		waitCondition(t, 2*time.Second, "reconnecting backoff sleep", func() bool {
			st := b.ReconnectStatus()
			return st.State == "reconnecting" && st.Attempt == 1 && st.NextRetryAt != ""
		})

		done := make(chan struct{})
		go func() {
			trigger(cancel, b)
			<-b.done
			close(done)
		}()
		mustRecv(t, done, 2*time.Second, "context cancellation exits reconnect backoff promptly")
		if got := attempts.Load(); got != 1 {
			t.Fatalf("attempts after cancel = %d, want 1", got)
		}
	}

	t.Run("parent_ctx_cancel", func(t *testing.T) {
		runCancelTest(t, func(cancel context.CancelFunc, _ *Bridge) { cancel() })
	})
	t.Run("bridge_close", func(t *testing.T) {
		runCancelTest(t, func(_ context.CancelFunc, b *Bridge) { b.Close() })
	})
}

func TestBridgeEnrollmentRetry_ProductionBoundsAndDeterministicShortDelays(t *testing.T) {
	if DefaultBridgeReconnectBaseDelay != 2*time.Second {
		t.Fatalf("DefaultBridgeReconnectBaseDelay = %v, want 2s", DefaultBridgeReconnectBaseDelay)
	}
	if DefaultBridgeReconnectMaxDelay != 60*time.Second {
		t.Fatalf("DefaultBridgeReconnectMaxDelay = %v, want 60s", DefaultBridgeReconnectMaxDelay)
	}

	base, maxD := resolveReconnectDelays(0, 0)
	if base != 2*time.Second || maxD != 60*time.Second {
		t.Fatalf("resolveReconnectDelays(0, 0) = (%v, %v), want (2s, 60s)", base, maxD)
	}

	// Verify exponential sequence 2s -> 4s -> 8s -> 16s -> 32s -> 60s -> 60s matches Fari production_delay_ms.
	d := base
	for step := 1; step <= 8; step++ {
		fariRes, err := DecideBridgeEnrollmentRetryProductionDelayMs(DecideBridgeEnrollmentRetryProductionDelayMsInput{
			Step: uint64(step),
		})
		if err != nil {
			t.Fatalf("DecideBridgeEnrollmentRetryProductionDelayMs(%d): %v", step, err)
		}
		wantMs, err := strconv.ParseInt(fariRes.Ms, 10, 64)
		if err != nil {
			t.Fatalf("parse Fari ms %q: %v", fariRes.Ms, err)
		}
		if d != time.Duration(wantMs)*time.Millisecond {
			t.Fatalf("step %d delay = %v, Fari wants %dms", step, d, wantMs)
		}
		for range 250 {
			w := computeReconnectWait(d, base, maxD, nil)
			if w < 2*time.Second || w > 60*time.Second {
				t.Fatalf("step %d computeReconnectWait(%v) = %v outside [2s, 60s]", step, d, w)
			}
		}
		d = nextReconnectDelay(d, base, maxD)
	}

	// Verify Bridge defaults in StartWithClient produce [2s..60s] NextRetryAt without waiting 2s.
	t.Run("bridge_production_defaults_next_retry_bounded", func(t *testing.T) {
		selfNum := testPeerNum("prod0001", "p")
		cl1, ev1, srv1 := startFakeHandset(t, selfNum, nil)
		b := StartWithClient(context.Background(), cl1, ev1, "", nil)
		defer b.Close()

		b.mu.Lock()
		gotBase, gotMax := b.restartBaseDelay, b.restartMaxDelay
		b.mu.Unlock()
		if gotBase != 2*time.Second || gotMax != 60*time.Second {
			t.Fatalf("initial Bridge delays = (%v, %v), want (2s, 60s)", gotBase, gotMax)
		}

		attemptCh := make(chan int32, 4)
		b.SetRestartFunc(func(context.Context) (Carrier, string, int, error) {
			attemptCh <- 1
			return nil, "", 0, fmt.Errorf("comlink handset register: %w", &HandsetError{
				Code:       HandsetErrInvalidRequest,
				Message:    "enrollment connection failed",
				HTTPStatus: 400,
				Phase:      "enroll",
			})
		}, 0, 0)

		srv1.mu.Lock()
		if closer, ok := srv1.w.(io.Closer); ok {
			_ = closer.Close()
		}
		srv1.mu.Unlock()

		mustRecv(t, attemptCh, 2*time.Second, "production attempt 1")
		beforeWait := time.Now().UTC()
		waitCondition(t, 2*time.Second, "reconnecting with production NextRetryAt", func() bool {
			st := b.ReconnectStatus()
			return st.State == "reconnecting" && st.Attempt == 1 && st.NextRetryAt != ""
		})
		st := b.ReconnectStatus()
		nextRetry, err := time.Parse(time.RFC3339, st.NextRetryAt)
		if err != nil {
			t.Fatalf("parse NextRetryAt %q: %v", st.NextRetryAt, err)
		}
		// Account for RFC3339 whole-second truncation: [2s..2.4s] -> delta >= 1s and <= 4s.
		delta := nextRetry.Sub(beforeWait)
		if delta < time.Second || delta > 4*time.Second {
			t.Fatalf("production NextRetryAt delta = %v (nextRetry=%s now=%s), expected ~2s", delta, nextRetry, beforeWait)
		}
	})

	// Verify deterministic short test delays double and cap cleanly without manual wake.
	t.Run("deterministic_short_test_delays", func(t *testing.T) {
		selfNum := testPeerNum("det00001", "d")
		cl1, ev1, srv1 := startFakeHandset(t, selfNum, nil)
		b := StartWithClient(context.Background(), cl1, ev1, "", nil)
		defer b.Close()

		var observedWaits []time.Duration
		var waitMu sync.Mutex
		b.mu.Lock()
		b.restartJitterFn = func(delay, maxDelay time.Duration) time.Duration {
			w := delay
			if maxDelay > 0 && w > maxDelay {
				w = maxDelay
			}
			waitMu.Lock()
			observedWaits = append(observedWaits, w)
			waitMu.Unlock()
			return w
		}
		b.mu.Unlock()

		var attempts atomic.Int32
		b.SetRestartFunc(func(context.Context) (Carrier, string, int, error) {
			if attempts.Add(1) <= 4 {
				return nil, "", 0, fmt.Errorf("comlink handset register: %w", &HandsetError{
					Code:       HandsetErrInvalidRequest,
					Message:    "enrollment connection failed",
					HTTPStatus: 400,
					Phase:      "enroll",
				})
			}
			cl2, _, _ := startFakeHandset(t, selfNum, nil)
			return cl2, selfNum, 8, nil
		}, 10*time.Millisecond, 25*time.Millisecond)

		srv1.mu.Lock()
		if closer, ok := srv1.w.(io.Closer); ok {
			_ = closer.Close()
		}
		srv1.mu.Unlock()

		waitCondition(t, 2*time.Second, "connected after deterministic short retries", func() bool {
			return b.ReconnectStatus().State == "connected" && attempts.Load() == 5
		})

		waitMu.Lock()
		got := append([]time.Duration(nil), observedWaits...)
		waitMu.Unlock()
		want := []time.Duration{
			10 * time.Millisecond,
			20 * time.Millisecond,
			25 * time.Millisecond,
			25 * time.Millisecond,
		}
		if len(got) != len(want) {
			t.Fatalf("observed waits = %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("wait[%d] = %v, want %v (all=%v)", i, got[i], want[i], got)
			}
		}
	})
}

func TestBridgeEnrollmentRetry_FariParityAndDigest(t *testing.T) {
	fariSrc, err := os.ReadFile("bridge_enrollment_retry.fari")
	if err != nil {
		t.Fatalf("read bridge_enrollment_retry.fari: %v", err)
	}
	genSrc, err := os.ReadFile("bridge_enrollment_retry_gen.go")
	if err != nil {
		t.Fatalf("read bridge_enrollment_retry_gen.go: %v", err)
	}
	if err := faribuild.CheckGenerated("comlinkbridge", fariSrc, genSrc); err != nil {
		t.Fatalf("faribuild.CheckGenerated failed: %v", err)
	}

	// Verify >65KB prefix still detects "enrollment connection failed" across overlapping windows.
	longTransient := fmt.Errorf("comlink handset register: %w", &HandsetError{
		Code:    HandsetErrInvalidRequest,
		Message: strings.Repeat("load-padding-", 6000) + "Enrollment\nConnection\tFailed: 400",
	})
	if got := classifyReconnectError(context.Background(), longTransient); got != "retry" {
		t.Fatalf("long wrapped transient enrollment error = %q, want retry", got)
	}

	// Verify >65KB prefix followed by permanent marker still fails closed as unavailable.
	longPerm := fmt.Errorf("comlink handset register: %w", &HandsetError{
		Code:    HandsetErrInvalidRequest,
		Message: "enrollment connection failed " + strings.Repeat("x", 70000) + " identity REVOKED",
	})
	if got := classifyReconnectError(context.Background(), longPerm); got != "unavailable" {
		t.Fatalf("long wrapped permanent error = %q, want unavailable", got)
	}

	// Verify HTML proxy error body under load ("invalid character '<'") does not false-positive as permanent config error.
	htmlLoadErr := fmt.Errorf("comlink handset register: %w", &HandsetError{
		Code:       HandsetErrInvalidRequest,
		Message:    "enrollment connection failed",
		HTTPStatus: 400,
		Phase:      "enroll",
		err:        errors.New("invalid character '<' looking for beginning of value"),
	})
	if got := classifyReconnectError(context.Background(), htmlLoadErr); got != "retry" {
		t.Fatalf("html load error = %q, want retry", got)
	}

	// Verify canceled bridge context always returns cancel regardless of error payload.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if got := classifyReconnectError(canceledCtx, longTransient); got != "cancel" {
		t.Fatalf("canceled context disposition = %q, want cancel", got)
	}
}
