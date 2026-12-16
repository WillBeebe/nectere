// Package taskpoll tracks silence and live progress in an asynchronous task.
// Limits belong to the caller. Neither a clock nor a session is shared across tasks.
package taskpoll

import "time"

type Progress struct {
	Streaming    bool
	FirstTokenAt string
	TtftS        int
	Active       time.Time
}

// Live retains first-token evidence even when a poll misses a streaming flag.
func (p Progress) Live() bool { return p.Streaming || p.FirstTokenAt != "" }

type Limits struct {
	SilentMax time.Duration
	LiveMax   time.Duration
}

func (l Limits) Cap(p Progress) time.Duration {
	if p.Live() {
		return l.LiveMax
	}
	return l.SilentMax
}

// Clock uses locally observed times for deadlines. Remote timestamps are
// compared only with one another to detect advancing activity.
type Clock struct {
	Start        time.Time
	LastProgress time.Time
	LastActive   time.Time
}

func (c *Clock) Observe(now time.Time, p Progress) {
	if c.Start.IsZero() {
		c.Start = now
		c.LastProgress = now
	}
	if p.Active.After(c.LastActive) {
		c.LastActive = p.Active
		c.LastProgress = now
	}
	if p.Live() {
		c.LastProgress = now
	}
}

// TimedOut enforces the hard limit even while tokens stream. Set LiveMax
// to the host's outer timebox when first-token evidence suppresses silence.
func (c Clock) TimedOut(now time.Time, p Progress, l Limits) bool {
	if c.Start.IsZero() || now.Before(c.Start) {
		return false
	}
	if !now.Before(c.Start.Add(l.LiveMax)) {
		return true
	}
	if p.Live() {
		return false
	}
	since := c.LastProgress
	if since.IsZero() {
		since = c.Start
	}
	return !now.Before(since.Add(l.SilentMax))
}
