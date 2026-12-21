//go:build linux

package commons

import (
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// SystemClock implements contract.Clock using UTC wall time, Linux kernel
// boot_id, and CLOCK_BOOTTIME (monotonic elapsed time including suspend).
type SystemClock struct {
	once   sync.Once
	bootID string
	start  time.Time
}

// NewSystemClock constructs a production SystemClock.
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

// BootID returns the Linux kernel boot_id from /proc/sys/kernel/random/boot_id.
func (c *SystemClock) BootID() string {
	c.once.Do(func() {
		raw, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
		if err == nil {
			if s := strings.TrimSpace(string(raw)); s != "" {
				c.bootID = s
				return
			}
		}
		host, _ := os.Hostname()
		if strings.TrimSpace(host) == "" {
			host = "local"
		}
		c.bootID = "boot-" + host
	})
	return c.bootID
}

// BootElapsed returns suspend-inclusive monotonic time since boot via CLOCK_BOOTTIME.
func (c *SystemClock) BootElapsed() time.Duration {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_BOOTTIME, &ts); err == nil {
		d := time.Duration(ts.Sec)*time.Second + time.Duration(ts.Nsec)
		if d > 0 {
			return d
		}
	}
	if !c.start.IsZero() {
		if d := time.Since(c.start); d > 0 {
			return d
		}
	}
	return time.Nanosecond
}
