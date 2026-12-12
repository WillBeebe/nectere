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

// RetryRemote revalidates the generation and enrollment before every send.
// Only a known failure may be retried. An ambiguous attempt retains its lease.
func RetryRemote(ctx context.Context, valid func() bool, send func(context.Context) error) error {
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt*attempt) * time.Second):
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !valid() {
			return nil
		}
		attemptCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		err = send(attemptCtx)
		cancel()
		if err == nil || OutcomeUnknown(err) {
			return err
		}
	}
	return err
}
