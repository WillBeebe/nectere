package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/internal/swarm"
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
