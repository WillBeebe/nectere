package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestComlinkLifecycle_RetriesLiveHandsetConflict(t *testing.T) {
	lc := newComlinkLifecycle()
	lc.retryDelay = 5 * time.Millisecond
	lc.maxRetries = 5

	var attempts atomic.Int32
	lc.startAsync(true, comlinkbridge.Config{}, nil, func(context.Context, comlinkbridge.Config, *swarm.Manager) (*comlinkbridge.Bridge, error) {
		if attempts.Add(1) < 3 {
			return nil, errors.New("comlink handset register: this identity already has a live handset; use its managed MCP connection")
		}
		return nil, nil
	})

	select {
	case <-lc.bootDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for comlinkLifecycle retry recovery")
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("attempts = %d, want 3", got)
	}
}

func TestComlinkLifecycle_DoesNotRetryOtherErrors(t *testing.T) {
	lc := newComlinkLifecycle()
	lc.retryDelay = 5 * time.Millisecond
	lc.maxRetries = 5

	var attempts atomic.Int32
	lc.startAsync(true, comlinkbridge.Config{}, nil, func(context.Context, comlinkbridge.Config, *swarm.Manager) (*comlinkbridge.Bridge, error) {
		attempts.Add(1)
		return nil, errors.New("handset binary missing")
	})

	select {
	case <-lc.bootDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for comlinkLifecycle failure")
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("attempts = %d, want 1", got)
	}
}

func TestComlinkLifecycle_CloseCancelsHandsetRetry(t *testing.T) {
	lc := newComlinkLifecycle()
	lc.retryDelay = 10 * time.Second
	lc.maxRetries = 5

	started := make(chan struct{}, 1)
	lc.startAsync(true, comlinkbridge.Config{}, nil, func(context.Context, comlinkbridge.Config, *swarm.Manager) (*comlinkbridge.Bridge, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		return nil, errors.New("comlink handset register: this identity already has a live handset")
	})

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("starter was not invoked")
	}
	done := make(chan struct{})
	go func() {
		lc.closeBridge()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("closeBridge blocked on handset retry backoff")
	}
}

func TestComlinkLifecycle_RetriesTransientErrorWithBoundedBackoff(t *testing.T) {
	if got := nextComlinkBackoff(2*time.Second, 60*time.Second); got != 4*time.Second {
		t.Fatalf("nextComlinkBackoff(2s, 60s) = %s, want 4s", got)
	}
	if got := nextComlinkBackoff(40*time.Second, 60*time.Second); got != 60*time.Second {
		t.Fatalf("nextComlinkBackoff(40s, 60s) = %s, want 60s", got)
	}

	lc := newComlinkLifecycle()
	lc.reconnectBaseDelay = 5 * time.Millisecond
	lc.reconnectMaxDelay = 12 * time.Millisecond

	var (
		mu         sync.Mutex
		attempts   int
		timestamps []time.Time
	)
	lc.startAsync(true, comlinkbridge.Config{}, nil, func(context.Context, comlinkbridge.Config, *swarm.Manager) (*comlinkbridge.Bridge, error) {
		mu.Lock()
		defer mu.Unlock()
		attempts++
		timestamps = append(timestamps, time.Now())
		if attempts < 4 {
			return nil, errors.New("comlink handset register: enrollment connection failed: dial tcp 127.0.0.1:7445: connect: connection refused")
		}
		return nil, nil
	})

	select {
	case <-lc.bootDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for transient reconnect recovery")
	}
	mu.Lock()
	defer mu.Unlock()
	if attempts != 4 {
		t.Fatalf("attempts = %d, want 4", attempts)
	}
	if len(timestamps) == 4 && timestamps[3].Sub(timestamps[0]) < 20*time.Millisecond {
		t.Fatalf("expected exponential backoff >= 20ms across 3 waits (5+10+12ms), got %s", timestamps[3].Sub(timestamps[0]))
	}
}

func TestComlinkLifecycle_DoesNotRetryPermanentConfigErrors(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{name: "exec_not_found", err: fmt.Errorf("start comlink handset: %w", exec.ErrNotFound)},
		{name: "not_exist", err: fmt.Errorf("open roots: %w", os.ErrNotExist)},
		{name: "permission", err: fmt.Errorf("open handset: %w", os.ErrPermission)},
		{name: "invalid_config", err: errors.New("invalid NECTERE_COMLINK_OWNER_PUBKEY: bad hex")},
		{name: "relative_path", err: errors.New("comlinkbridge: absolute handset binary and state directory required")},
		{name: "revoked_even_with_eof", err: errors.New("enrollment connection failed: identity revoked")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lc := newComlinkLifecycle()
			lc.reconnectBaseDelay = 5 * time.Millisecond
			lc.reconnectMaxDelay = 10 * time.Millisecond

			var attempts atomic.Int32
			lc.startAsync(true, comlinkbridge.Config{}, nil, func(context.Context, comlinkbridge.Config, *swarm.Manager) (*comlinkbridge.Bridge, error) {
				attempts.Add(1)
				return nil, tc.err
			})
			select {
			case <-lc.bootDone:
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for permanent error %v", tc.err)
			}
			if got := attempts.Load(); got != 1 {
				t.Fatalf("attempts = %d, want 1", got)
			}
		})
	}
}

func TestComlinkLifecycle_CloseCancelsTransientRetry(t *testing.T) {
	lc := newComlinkLifecycle()
	lc.reconnectBaseDelay = 10 * time.Second
	lc.reconnectMaxDelay = 60 * time.Second

	started := make(chan struct{}, 1)
	lc.startAsync(true, comlinkbridge.Config{}, nil, func(context.Context, comlinkbridge.Config, *swarm.Manager) (*comlinkbridge.Bridge, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		return nil, errors.New("comlink handset register: enrollment connection failed: connection refused")
	})

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("starter was not invoked")
	}
	done := make(chan struct{})
	go func() {
		lc.closeBridge()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("closeBridge blocked on transient retry backoff")
	}
}

func TestComlinkLifecycle_TypedHandsetErrorClassification(t *testing.T) {
	cases := []struct {
		name         string
		err          error
		wantConflict bool
		wantPerm     bool
		wantTrans    bool
	}{
		{name: "conflict", err: &comlinkbridge.HandsetError{Code: comlinkbridge.HandsetErrLiveHandsetConflict, Message: "connection refused"}, wantConflict: true},
		{name: "unauthorized_with_transient_msg", err: &comlinkbridge.HandsetError{Code: comlinkbridge.HandsetErrUnauthorized, Message: "connection refused"}, wantPerm: true},
		{name: "forbidden", err: &comlinkbridge.HandsetError{Code: comlinkbridge.HandsetErrForbidden, Message: "denied"}, wantPerm: true},
		{name: "revoked_wrapped", err: fmt.Errorf("register: %w", &comlinkbridge.HandsetError{Code: comlinkbridge.HandsetErrRevoked, Message: "already has a live handset"}), wantPerm: true},
		{name: "invalid_config", err: &comlinkbridge.HandsetError{Code: comlinkbridge.HandsetErrInvalidConfig, Message: "bad cfg"}, wantPerm: true},
		{name: "invalid_request", err: &comlinkbridge.HandsetError{Code: comlinkbridge.HandsetErrInvalidRequest, Message: "bad req"}, wantPerm: true},
		{name: "unreachable_with_perm_words", err: &comlinkbridge.HandsetError{Code: comlinkbridge.HandsetErrUnreachable, Message: "invalid unauthorized already has a live handset"}, wantTrans: true},
		{name: "timeout", err: &comlinkbridge.HandsetError{Code: comlinkbridge.HandsetErrTimeout, Message: "timed out"}, wantTrans: true},
		{name: "rate_limited", err: &comlinkbridge.HandsetError{Code: comlinkbridge.HandsetErrRateLimited, Message: "429"}, wantTrans: true},
		{name: "unavailable", err: &comlinkbridge.HandsetError{Code: comlinkbridge.HandsetErrUnavailable, Message: "503"}, wantTrans: true},
		{name: "unknown_typed", err: &comlinkbridge.HandsetError{Code: "custom_code", Message: "invalid connection refused"}},
		{name: "legacy_conflict", err: errors.New("already has a live handset"), wantConflict: true},
		{name: "legacy_perm", err: fmt.Errorf("wrap: %w", os.ErrNotExist), wantPerm: true},
		{name: "legacy_trans", err: errors.New("dial tcp 127.0.0.1:1: connection refused"), wantTrans: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isLiveHandsetConflict(tc.err); got != tc.wantConflict {
				t.Errorf("isLiveHandsetConflict = %v, want %v", got, tc.wantConflict)
			}
			if got := isPermanentComlinkStartError(tc.err); got != tc.wantPerm {
				t.Errorf("isPermanentComlinkStartError = %v, want %v", got, tc.wantPerm)
			}
			if got := isTransientComlinkStartError(tc.err); got != tc.wantTrans {
				t.Errorf("isTransientComlinkStartError = %v, want %v", got, tc.wantTrans)
			}
		})
	}
}

func TestComlinkLifecycle_StatusTransitionsConnectingReconnectingConnected(t *testing.T) {
	lc := newComlinkLifecycle()
	lc.reconnectBaseDelay = 200 * time.Millisecond
	lc.reconnectMaxDelay = 500 * time.Millisecond

	if st := lc.status(); st.Configured || st.State != "unconfigured" {
		t.Fatalf("initial status = %+v, want unconfigured", st)
	}

	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)
	mgrDir := t.TempDir()
	swarmMgr, err := swarm.NewManager(nil, mgrDir, mgrDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer swarmMgr.Close()
	swarmMgr.SetFederationLifecycleStatusProvider(lc.status)

	attempt1Gate := make(chan struct{})
	attempt1Started := make(chan struct{})
	var attempts atomic.Int32
	lc.startAsync(true, comlinkbridge.Config{}, swarmMgr, func(context.Context, comlinkbridge.Config, *swarm.Manager) (*comlinkbridge.Bridge, error) {
		n := attempts.Add(1)
		if n == 1 {
			close(attempt1Started)
			<-attempt1Gate
			return nil, &comlinkbridge.HandsetError{
				Code:      comlinkbridge.HandsetErrTimeout,
				Message:   "dial\ntimeout\x07",
				Retryable: true,
			}
		}
		return nil, nil
	})

	// Immediately after startAsync, state must be connecting.
	stConn := lc.status()
	if !stConn.Configured || stConn.State != "connecting" || stConn.Attempt != 0 || stConn.LastError != "" || stConn.NextRetryAt != "" {
		t.Fatalf("connecting status = %+v, want configured connecting", stConn)
	}

	<-attempt1Started
	close(attempt1Gate)

	deadline := time.Now().Add(2 * time.Second)
	for {
		st := lc.status()
		if st.State == "reconnecting" {
			if !st.Configured || st.Attempt != 1 || !strings.Contains(st.LastError, "comlink handset timeout: dial timeout") || st.NextRetryAt == "" {
				t.Fatalf("reconnecting status = %+v", st)
			}
			if _, err := time.Parse(time.RFC3339, st.NextRetryAt); err != nil {
				t.Fatalf("invalid NextRetryAt %q: %v", st.NextRetryAt, err)
			}
			peersSnap, err := swarmMgr.ListFederationPeers(context.Background(), swarm.FederationPeerQuery{})
			if err != nil {
				t.Fatalf("ListFederationPeers: %v", err)
			}
			if !peersSnap.Configured || peersSnap.BridgeState != "reconnecting" || peersSnap.ReconnectAttempt != 1 {
				t.Fatalf("unexpected ListFederationPeers overlay: %+v", peersSnap)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for reconnecting state; last=%+v", st)
		}
		time.Sleep(5 * time.Millisecond)
	}

	select {
	case <-lc.bootDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for bootDone after recovery")
	}
	stDone := lc.status()
	if !stDone.Configured || stDone.State != "connected" || stDone.Attempt != 0 || stDone.LastError != "" || stDone.NextRetryAt != "" {
		t.Fatalf("connected status = %+v, want clean connected even when cb==nil", stDone)
	}
}

func TestComlinkLifecycle_UnavailableAndBootDoneOnPermanentOrExhaustedConflict(t *testing.T) {
	t.Run("permanent_handset_error", func(t *testing.T) {
		lc := newComlinkLifecycle()
		var attempts atomic.Int32
		lc.startAsync(true, comlinkbridge.Config{}, nil, func(context.Context, comlinkbridge.Config, *swarm.Manager) (*comlinkbridge.Bridge, error) {
			attempts.Add(1)
			return nil, &comlinkbridge.HandsetError{
				Code:    comlinkbridge.HandsetErrRevoked,
				Message: "token\nrevoked\x1b",
			}
		})
		select {
		case <-lc.bootDone:
		case <-time.After(2 * time.Second):
			t.Fatal("bootDone did not close on permanent error")
		}
		if attempts.Load() != 1 {
			t.Fatalf("attempts = %d, want 1", attempts.Load())
		}
		st := lc.status()
		if !st.Configured || st.State != "unavailable" || st.NextRetryAt != "" || !strings.Contains(st.LastError, "comlink handset revoked: token revoked") {
			t.Fatalf("unavailable status = %+v", st)
		}
	})

	t.Run("exhausted_live_handset_conflict", func(t *testing.T) {
		lc := newComlinkLifecycle()
		lc.retryDelay = 5 * time.Millisecond
		lc.maxRetries = 2
		var attempts atomic.Int32
		lc.startAsync(true, comlinkbridge.Config{}, nil, func(context.Context, comlinkbridge.Config, *swarm.Manager) (*comlinkbridge.Bridge, error) {
			attempts.Add(1)
			return nil, &comlinkbridge.HandsetError{
				Code:    comlinkbridge.HandsetErrLiveHandsetConflict,
				Message: "live lock held",
			}
		})
		select {
		case <-lc.bootDone:
		case <-time.After(2 * time.Second):
			t.Fatal("bootDone did not close after exhausted live handset conflict")
		}
		if attempts.Load() != 3 {
			t.Fatalf("attempts = %d, want 3 (initial + 2 retries)", attempts.Load())
		}
		st := lc.status()
		if !st.Configured || st.State != "unavailable" || st.Attempt != 2 || st.NextRetryAt != "" || !strings.Contains(st.LastError, "live lock held") {
			t.Fatalf("exhausted conflict status = %+v", st)
		}
	})
}

func TestComlinkLifecycle_TriggerReconnectWakesAndResetsBackoff(t *testing.T) {
	unconf := newComlinkLifecycle()
	if st := unconf.triggerReconnect(); st.Configured || st.State != "unconfigured" {
		t.Fatalf("unconfigured triggerReconnect = %+v", st)
	}

	lc := newComlinkLifecycle()
	lc.reconnectBaseDelay = 80 * time.Millisecond
	lc.reconnectMaxDelay = 5 * time.Second

	attemptCh := make(chan int32, 8)
	var attempts atomic.Int32
	lc.startAsync(true, comlinkbridge.Config{}, nil, func(context.Context, comlinkbridge.Config, *swarm.Manager) (*comlinkbridge.Bridge, error) {
		n := attempts.Add(1)
		attemptCh <- n
		if n <= 3 {
			return nil, &comlinkbridge.HandsetError{Code: comlinkbridge.HandsetErrUnreachable, Message: "offline"}
		}
		return nil, nil
	})

	// Attempt 1 fails -> sleeps ~80ms -> Attempt 2 runs -> sleeps ~160ms (doubled transientDelay=320ms).
	if n := <-attemptCh; n != 1 {
		t.Fatalf("attempt = %d, want 1", n)
	}
	select {
	case n := <-attemptCh:
		if n != 2 {
			t.Fatalf("attempt = %d, want 2", n)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for attempt 2")
	}

	// Wait until attempt 2 enters reconnecting sleep, then triggerReconnect.
	deadline := time.Now().Add(2 * time.Second)
	for lc.status().Attempt < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for Attempt==2; status=%+v", lc.status())
		}
		time.Sleep(2 * time.Millisecond)
	}

	wakeAt := time.Now()
	st := lc.triggerReconnect()
	if !st.Configured {
		t.Fatalf("triggerReconnect status = %+v, want Configured=true", st)
	}
	select {
	case n := <-attemptCh:
		if n != 3 {
			t.Fatalf("attempt = %d, want 3", n)
		}
	case <-time.After(60 * time.Millisecond):
		t.Fatal("triggerReconnect did not wake attempt 3 promptly")
	}
	if time.Since(wakeAt) >= 60*time.Millisecond {
		t.Fatalf("attempt 3 took too long after triggerReconnect: %s", time.Since(wakeAt))
	}

	// Because triggerReconnect reset transientDelay to reconnectBase (80ms) instead of 320ms,
	// attempt 4 must follow attempt 3 within <= 140ms.
	start4 := time.Now()
	select {
	case n := <-attemptCh:
		if n != 4 {
			t.Fatalf("attempt = %d, want 4", n)
		}
	case <-time.After(140 * time.Millisecond):
		t.Fatalf("attempt 4 took >140ms; backoff was not reset to baseDelay=80ms (status=%+v)", lc.status())
	}
	_ = start4

	select {
	case <-lc.bootDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for bootDone")
	}
	if st := lc.status(); st.State != "connected" || st.Attempt != 0 {
		t.Fatalf("final status = %+v, want connected", st)
	}
}

func TestComlinkLifecycle_SIGHUPTriggersReconnectWithoutShutdown(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("SIGHUP is not delivered on Windows")
	}

	lc := newComlinkLifecycle()
	lc.reconnectBaseDelay = 10 * time.Second
	lc.reconnectMaxDelay = 30 * time.Second
	defer lc.closeBridge()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	hupCh := make(chan os.Signal, 4)
	signal.Notify(hupCh, syscall.SIGHUP)
	defer signal.Stop(hupCh)

	shutdownDone := make(chan struct{})
	defer close(shutdownDone)

	var shutdownTriggered atomic.Bool
	go func() {
		select {
		case <-sigCh:
			shutdownTriggered.Store(true)
		case <-shutdownDone:
		}
	}()
	go runComlinkSIGHUPWatcher(hupCh, shutdownDone, lc.triggerReconnect)

	var attempts atomic.Int32
	attempt1Failed := make(chan struct{})
	lc.startAsync(true, comlinkbridge.Config{}, nil, func(context.Context, comlinkbridge.Config, *swarm.Manager) (*comlinkbridge.Bridge, error) {
		n := attempts.Add(1)
		if n == 1 {
			defer close(attempt1Failed)
			return nil, &comlinkbridge.HandsetError{Code: comlinkbridge.HandsetErrUnreachable, Message: "offline"}
		}
		return nil, nil
	})

	select {
	case <-attempt1Failed:
	case <-time.After(2 * time.Second):
		t.Fatal("attempt 1 did not run")
	}
	deadline := time.Now().Add(2 * time.Second)
	for lc.status().State != "reconnecting" {
		if time.Now().After(deadline) {
			t.Fatalf("never entered reconnecting state: %+v", lc.status())
		}
		time.Sleep(2 * time.Millisecond)
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatalf("syscall.Kill(SIGHUP): %v", err)
	}

	select {
	case <-lc.bootDone:
	case <-time.After(2 * time.Second):
		t.Fatal("SIGHUP did not wake reconnect loop within 2s (backoff was 10s)")
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want 2", attempts.Load())
	}
	if st := lc.status(); !st.Configured || st.State != "connected" {
		t.Fatalf("final status = %+v, want configured connected", st)
	}
	select {
	case sig := <-sigCh:
		t.Fatalf("unexpected shutdown signal on sigCh: %v", sig)
	default:
	}
	if shutdownTriggered.Load() {
		t.Fatal("SIGHUP triggered shutdown")
	}
}

func startMinimalPipeClient(t *testing.T) (*comlinkbridge.Client, io.Closer) {
	t.Helper()
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	go func() {
		defer s2cW.Close()
		sc := bufio.NewScanner(c2sR)
		for sc.Scan() {
			var req struct {
				ID     *int64 `json:"id"`
				Method string `json:"method"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil || req.ID == nil {
				continue
			}
			if req.Method == "initialize" {
				raw, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      *req.ID,
					"result": map[string]any{
						"protocolVersion": "2025-06-18",
						"capabilities":    map[string]any{"experimental": map[string]any{comlinkbridge.EventCapability: map[string]any{"version": comlinkbridge.EventVersion}}},
					},
				})
				_, _ = s2cW.Write(append(raw, '\n'))
			}
		}
	}()
	cl, err := comlinkbridge.ConnectPipes(context.Background(), s2cR, c2sW, comlinkbridge.ClientOptions{})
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

func TestComlinkLifecycle_DelegatesStatusAndTriggerToBridge(t *testing.T) {
	lc := newComlinkLifecycle()
	defer lc.closeBridge()

	cl1, pipeW1 := startMinimalPipeClient(t)
	var attempts atomic.Int32
	attemptCh := make(chan int32, 8)

	lc.startAsync(true, comlinkbridge.Config{}, nil, func(ctx context.Context, _ comlinkbridge.Config, _ *swarm.Manager) (*comlinkbridge.Bridge, error) {
		cb := comlinkbridge.StartWithClient(ctx, cl1, nil, "", nil)
		cb.SetRestartFunc(func(context.Context) (comlinkbridge.Carrier, string, int, error) {
			n := attempts.Add(1)
			attemptCh <- n
			if n == 1 {
				return nil, "", 0, &comlinkbridge.HandsetError{
					Code:    comlinkbridge.HandsetErrRevoked,
					Message: "needs refresh",
				}
			}
			cl2, _ := startMinimalPipeClient(t)
			return cl2, "self-2", 16, nil
		}, 10*time.Second, 30*time.Second)
		return cb, nil
	})

	select {
	case <-lc.bootDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for bootDone")
	}
	if st := lc.status(); !st.Configured || st.State != "connected" {
		t.Fatalf("connected status via bridge = %+v", st)
	}

	// Disconnect client -> Bridge enters unavailable due to permanent error.
	_ = pipeW1.Close()
	select {
	case n := <-attemptCh:
		if n != 1 {
			t.Fatalf("attempt = %d, want 1", n)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for bridge reconnect attempt 1")
	}

	deadline := time.Now().Add(2 * time.Second)
	for lc.status().State != "unavailable" {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for unavailable via lc.status(): %+v", lc.status())
		}
		time.Sleep(5 * time.Millisecond)
	}

	// triggerReconnect delegates to cb.WakeReconnect(), waking the unavailable bridge to recover.
	_ = lc.triggerReconnect()
	select {
	case n := <-attemptCh:
		if n != 2 {
			t.Fatalf("attempt = %d, want 2", n)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("lc.triggerReconnect did not wake parked bridge")
	}

	deadline = time.Now().Add(2 * time.Second)
	for lc.status().State != "connected" {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for connected via lc.status(): %+v", lc.status())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestComlinkSIGHUPWatcher_InvalidatesNodeLabelsCache(t *testing.T) {
	comlinkbridge.InvalidateNodeLabelsCache()
	t.Cleanup(comlinkbridge.InvalidateNodeLabelsCache)

	path := filepath.Join(t.TempDir(), "node_labels.json")
	if err := os.WriteFile(path, []byte(`{"version":"nectere/node-labels/v1","nodes":{"peer-1":{"labels":{"zone":"az1"}}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(comlinkbridge.EnvNodeLabelsFile, path)

	now := time.Now()
	labels, _ := comlinkbridge.EffectiveNode("peer-1", &comlinkbridge.HostCapacity{HostLabel: "peer-1", UpdatedAt: now}, false, now)
	if labels["zone"] != "az1" {
		t.Fatalf("initial zone = %q, want az1", labels["zone"])
	}
	if err := os.WriteFile(path, []byte(`{"version":"nectere/node-labels/v1","nodes":{"peer-1":{"labels":{"zone":"az2"}}}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	hupCh := make(chan os.Signal, 1)
	shutdownDone := make(chan struct{})
	invalidated := make(chan struct{}, 1)
	go runComlinkSIGHUPWatcher(hupCh, shutdownDone, func() swarm.FederationLifecycleStatus {
		return swarm.FederationLifecycleStatus{}
	}, func() {
		comlinkbridge.InvalidateNodeLabelsCache()
		select {
		case invalidated <- struct{}{}:
		default:
		}
	})
	defer close(shutdownDone)

	hupCh <- syscall.SIGHUP
	select {
	case <-invalidated:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SIGHUP cache invalidation hook")
	}
	reloaded, _ := comlinkbridge.EffectiveNode("peer-1", &comlinkbridge.HostCapacity{HostLabel: "peer-1", UpdatedAt: now}, false, now)
	if reloaded["zone"] != "az2" {
		t.Fatalf("after SIGHUP zone = %q, want az2", reloaded["zone"])
	}
}

func TestComlinkSIGHUPWatcher_InvokesObligationsReloadHook(t *testing.T) {
	hupCh := make(chan os.Signal, 1)
	shutdownDone := make(chan struct{})
	reloaded := make(chan struct{}, 1)
	go runComlinkSIGHUPWatcher(hupCh, shutdownDone, func() swarm.FederationLifecycleStatus {
		return swarm.FederationLifecycleStatus{}
	}, func() {
		select {
		case reloaded <- struct{}{}:
		default:
		}
	})
	defer close(shutdownDone)

	hupCh <- syscall.SIGHUP
	select {
	case <-reloaded:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SIGHUP obligations reload hook")
	}
}
