package runtime

import "time"

// Clock is the wake queue's timer owner; a deterministic clock can drive retries.
type Clock interface {
	Now() time.Time
	AfterFunc(time.Duration, func()) Timer
}
type Timer interface {
	Stop() bool
	Reset(time.Duration) bool
}
type RealClock struct{}

func (RealClock) Now() time.Time                            { return time.Now() }
func (RealClock) AfterFunc(d time.Duration, f func()) Timer { return time.AfterFunc(d, f) }
