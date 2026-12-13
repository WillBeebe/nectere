package runtime

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Deliveries owns in-flight transport calls and their retry timers.
type Deliveries struct {
	mu      sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	stopped bool
	wg      sync.WaitGroup
}

func (d *Deliveries) Go(send func(context.Context)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.stopped {
		return
	}
	if d.ctx == nil {
		d.ctx, d.cancel = context.WithCancel(context.Background())
	}
	ctx := d.ctx
	d.wg.Go(func() { send(ctx) })
}

func (d *Deliveries) Stop() {
	d.mu.Lock()
	d.stopped = true
	if d.cancel != nil {
		d.cancel()
	}
	d.mu.Unlock()
	d.wg.Wait()
}

func OutcomeUnknown(err error) bool {
	var uncertain interface{ RemoteOutcomeUnknown() bool }
	return errors.As(err, &uncertain) && uncertain.RemoteOutcomeUnknown()
}

func NonRetryable(err error) bool {
	var perm interface{ Permanent() bool }
	return errors.As(err, &perm) && perm.Permanent()
}

// RetryRemoteWithPolicy revalidates the generation and enrollment before every send.
// Only a known transient failure may be retried; ambiguous or non-retryable failures fail fast.
func RetryRemoteWithPolicy(ctx context.Context, valid func() bool, send func(context.Context) error, nonRetryable func(error) bool) (int, error) {
	var err error
	attempts := 0
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return attempts, ctx.Err()
			case <-time.After(time.Duration(attempt*attempt) * time.Second):
			}
		}
		if ctx.Err() != nil {
			return attempts, ctx.Err()
		}
		if !valid() {
			return attempts, nil
		}
		attempts++
		attemptCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		err = send(attemptCtx)
		cancel()
		if err == nil || OutcomeUnknown(err) || NonRetryable(err) || (nonRetryable != nil && nonRetryable(err)) {
			return attempts, err
		}
	}
	return attempts, err
}

// RetryRemote revalidates the generation and enrollment before every send.
// Only a known failure may be retried. An ambiguous attempt retains its lease.
func RetryRemote(ctx context.Context, valid func() bool, send func(context.Context) error) error {
	_, err := RetryRemoteWithPolicy(ctx, valid, send, nil)
	return err
}
