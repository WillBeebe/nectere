//go:build !linux

package commons

import (
	"os"
	"strings"
	"sync"
	"time"
)

// SystemClock implements contract.Clock on non-Linux hosts using UTC wall time
// and process-anchored monotonic elapsed time.
type SystemClock struct {
	once   sync.Once
	bootID string
	start  time.Time
}

// NewSystemClock constructs a SystemClock.
func NewSystemClock() *SystemClock {
	return &SystemClock{start: time.Now()}
}

// Now satisfies github.com/WillBeebe/fabrica.Clock.
func (c *SystemClock) Now() time.Time {
	return time.Now().UTC()
}

// NowUTC returns the current UTC wall-clock timestamp.
func (c *SystemClock) NowUTC() time.Time {
	return time.Now().UTC()
}

// BootID returns a deterministic host boot token.
func (c *SystemClock) BootID() string {
	c.once.Do(func() {
		host, _ := os.Hostname()
		if strings.TrimSpace(host) == "" {
			host = "local"
		}
		c.bootID = "boot-" + host
	})
	return c.bootID
}

// BootElapsed returns monotonic elapsed duration since clock creation.
func (c *SystemClock) BootElapsed() time.Duration {
	if !c.start.IsZero() {
		if d := time.Since(c.start); d > 0 {
			return d
		}
	}
	return time.Second
}
