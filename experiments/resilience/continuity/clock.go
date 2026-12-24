package continuity

import (
	"sync"
	"time"
)

// Clock supplies deterministic or wall-clock UTC timestamps.
type Clock func() time.Time

// ManualClock is a thread-safe deterministic clock for continuity drills and
// exact unavailability accounting. Advancing or setting the clock notifies
// any goroutine waiting on a bounded drain deadline.
type ManualClock struct {
	mu      sync.Mutex
	now     time.Time
	waiters []chan struct{}
}

// NewManualClock returns a ManualClock initialized to start (normalized to UTC).
func NewManualClock(start time.Time) *ManualClock {
	if start.IsZero() {
		start = time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	}
	return &ManualClock{now: start.UTC()}
}

// Now returns the current UTC time of the clock.
func (c *ManualClock) Now() time.Time {
	if c == nil {
		return time.Now().UTC()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward by d (negative durations are clamped to 0)
// and wakes any waiters observing clock changes.
func (c *ManualClock) Advance(d time.Duration) time.Time {
	if d < 0 {
		d = 0
	}
	c.mu.Lock()
	c.now = c.now.Add(d)
	cur := c.now
	waiters := c.waiters
	c.waiters = nil
	c.mu.Unlock()
	for _, ch := range waiters {
		close(ch)
	}
	return cur
}

// Set moves the clock to t (UTC) and wakes any waiters observing clock changes.
func (c *ManualClock) Set(t time.Time) time.Time {
	c.mu.Lock()
	c.now = t.UTC()
	cur := c.now
	waiters := c.waiters
	c.waiters = nil
	c.mu.Unlock()
	for _, ch := range waiters {
		close(ch)
	}
	return cur
}

// Changed returns a one-shot channel closed on the next Advance or Set call.
func (c *ManualClock) Changed() <-chan struct{} {
	ch := make(chan struct{})
	if c == nil {
		close(ch)
		return ch
	}
	c.mu.Lock()
	c.waiters = append(c.waiters, ch)
	c.mu.Unlock()
	return ch
}
