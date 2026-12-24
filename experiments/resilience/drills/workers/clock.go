package workers

import (
	"context"
	"sync"
	"time"
)

// Timer abstracts time.Timer so tests can inject deterministic manual timers.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
}

// Clock abstracts time reading and timer creation for deterministic, race-clean tests.
type Clock interface {
	Now() time.Time
	NewTimer(d time.Duration) Timer
}

// RealClock delegates to the Go standard library wall clock and time.NewTimer.
type RealClock struct{}

// Now returns the current UTC time.
func (RealClock) Now() time.Time {
	return time.Now().UTC()
}

// NewTimer creates a standard time.Timer wrapped as Timer.
func (RealClock) NewTimer(d time.Duration) Timer {
	if d < 0 {
		d = 0
	}
	return &realTimer{t: time.NewTimer(d)}
}

type realTimer struct {
	t *time.Timer
}

func (r *realTimer) C() <-chan time.Time { return r.t.C }
func (r *realTimer) Stop() bool          { return r.t.Stop() }

// FakeClock is a thread-safe deterministic manual clock for race-clean tests.
type FakeClock struct {
	mu            sync.Mutex
	now           time.Time
	timers        []*fakeTimer
	createdNotify chan struct{}
}

// NewFakeClock initializes a FakeClock pinned at base (normalized to UTC).
func NewFakeClock(base time.Time) *FakeClock {
	if base.IsZero() {
		base = time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	}
	return &FakeClock{
		now:           base.UTC(),
		createdNotify: make(chan struct{}),
	}
}

// Now returns the current deterministic UTC timestamp.
func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Set jumps the clock forward or directly to t (UTC) and fires any due timers.
func (c *FakeClock) Set(t time.Time) time.Time {
	c.mu.Lock()
	c.now = t.UTC()
	due := c.collectDueLocked(c.now)
	now := c.now
	c.mu.Unlock()

	fireTimers(due, now)
	return now
}

// Advance increments the deterministic clock by d and fires any timers whose
// deadline is <= the new timestamp.
func (c *FakeClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	if d > 0 {
		c.now = c.now.Add(d)
	}
	due := c.collectDueLocked(c.now)
	now := c.now
	c.mu.Unlock()

	fireTimers(due, now)
	return now
}

// NewTimer registers a deterministic timer firing after duration d.
// Non-positive durations fire immediately.
func (c *FakeClock) NewTimer(d time.Duration) Timer {
	c.mu.Lock()
	defer c.mu.Unlock()

	ft := &fakeTimer{
		clock:    c,
		deadline: c.now.Add(d),
		ch:       make(chan time.Time, 1),
	}
	if d <= 0 {
		ft.fired = true
		ft.ch <- c.now
		return ft
	}
	c.timers = append(c.timers, ft)
	close(c.createdNotify)
	c.createdNotify = make(chan struct{})
	return ft
}

// PendingTimers returns the number of active unfired, unstopped timers.
func (c *FakeClock) PendingTimers() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	for _, ft := range c.timers {
		if !ft.stopped && !ft.fired {
			count++
		}
	}
	return count
}

// WaitTimers blocks without polling until at least minActive timers are registered
// or ctx is canceled.
func (c *FakeClock) WaitTimers(ctx context.Context, minActive int) error {
	for {
		c.mu.Lock()
		active := 0
		for _, ft := range c.timers {
			if !ft.stopped && !ft.fired {
				active++
			}
		}
		ch := c.createdNotify
		c.mu.Unlock()
		if active >= minActive {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (c *FakeClock) collectDueLocked(now time.Time) []*fakeTimer {
	var due []*fakeTimer
	var kept []*fakeTimer
	for _, ft := range c.timers {
		if ft.stopped || ft.fired {
			continue
		}
		if !now.Before(ft.deadline) {
			ft.fired = true
			due = append(due, ft)
		} else {
			kept = append(kept, ft)
		}
	}
	c.timers = kept
	return due
}

func fireTimers(due []*fakeTimer, now time.Time) {
	for _, ft := range due {
		select {
		case ft.ch <- now:
		default:
		}
	}
}

type fakeTimer struct {
	clock    *FakeClock
	deadline time.Time
	ch       chan time.Time
	stopped  bool
	fired    bool
}

func (t *fakeTimer) C() <-chan time.Time { return t.ch }

func (t *fakeTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	if t.stopped || t.fired {
		return false
	}
	t.stopped = true
	for i, item := range t.clock.timers {
		if item == t {
			t.clock.timers = append(t.clock.timers[:i], t.clock.timers[i+1:]...)
			break
		}
	}
	return true
}
