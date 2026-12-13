package main

import (
	"context"
	"errors"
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
