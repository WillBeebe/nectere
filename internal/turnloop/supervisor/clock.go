// Package supervisor implements Catena Revision 5 Package G: the trusted
// supervised launch adapter, one-use cancellable launch gate, Linux cgroup v2 /
// systemd / bwrap enforcement integration (reusing internal/leaseworker),
// BuildBroker coalescing-preserving adapter, and startup scope reconciliation.
//
// Invariant at the visibility boundary:
// One-time start authorization (LaunchGate.TryConsumeStart / PoolOwner.AuthorizeStart)
// is serialized per ExecutionKey against CancelOrSeal and OS launch commit so that:
//   - Either cancellation/revocation wins before launch (0 OS launches), OR
//   - Launch wins once (at most 1 OS launch), and post-reservation capacity is never
//     closed or reused until the gate is sealed AND the OS scope is verified empty
//     (ScopeEmptyEvidence.ProvesSafeReuse() == true); otherwise capacity is quarantined.
package supervisor

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// HostClock implements contract.Clock using UTC wall time, a host boot
// identifier, and a suspend-inclusive monotonic boot-elapsed clock.
//
// On Linux, NewHostClock reads /proc/sys/kernel/random/boot_id and queries
// CLOCK_BOOTTIME (which includes system suspend time per Revision 5 §6:320).
// macOS provides kern.bootsessionuuid and CLOCK_MONOTONIC_RAW. Unsupported
// platforms fail closed without fabricating a boot identity.
type HostClock struct {
	bootID      string
	nowUTCFn    func() time.Time
	bootElapsed func() (time.Duration, error)

	mu            sync.Mutex
	lastMonotonic time.Duration
	hasMonotonic  bool
}

// NewHostClock constructs a fail-closed host clock for the current platform.
func NewHostClock() (*HostClock, error) {
	return newPlatformHostClock()
}

// NewHostClockFromSource constructs a HostClock backed by an explicit boot_id
// file path and boot-elapsed function. Useful for isolated fixture tests that
// exercise boot_id parsing and clock failure paths without touching host /proc.
func NewHostClockFromSource(bootIDPath string, bootElapsedFn func() (time.Duration, error), nowUTCFn func() time.Time) (*HostClock, error) {
	if strings.TrimSpace(bootIDPath) == "" {
		return nil, fmt.Errorf("%w: empty boot_id path", contract.ErrClockJumpDetected)
	}
	raw, err := os.ReadFile(bootIDPath)
	if err != nil {
		return nil, fmt.Errorf("%w: read boot_id %q: %v", contract.ErrClockJumpDetected, bootIDPath, err)
	}
	return newHostClock(string(raw), bootElapsedFn, nowUTCFn)
}

func newHostClock(bootID string, bootElapsedFn func() (time.Duration, error), nowUTCFn func() time.Time) (*HostClock, error) {
	bootID = strings.TrimSpace(bootID)
	if bootID == "" || strings.ContainsAny(bootID, "\r\n\x00") {
		return nil, fmt.Errorf("%w: invalid boot_id", contract.ErrClockJumpDetected)
	}
	if bootElapsedFn == nil {
		return nil, fmt.Errorf("%w: missing boot-elapsed clock source", contract.ErrClockJumpDetected)
	}
	initial, err := bootElapsedFn()
	if err != nil || initial < 0 {
		return nil, fmt.Errorf("%w: probe boot-elapsed clock: %v (elapsed=%v)", contract.ErrClockJumpDetected, err, initial)
	}
	if nowUTCFn == nil {
		nowUTCFn = func() time.Time { return time.Now().UTC() }
	}
	return &HostClock{
		bootID:        bootID,
		nowUTCFn:      nowUTCFn,
		bootElapsed:   bootElapsedFn,
		lastMonotonic: initial,
		hasMonotonic:  true,
	}, nil
}

// NewExplicitBootClock constructs a clock with an operator-supplied boot ID and
// boot start timestamp for explicitly opted-in non-Linux fallback configurations.
// It fails closed if bootID is empty or bootStartUTC is zero/in the future.
func NewExplicitBootClock(bootID string, bootStartUTC time.Time) (*HostClock, error) {
	bootID = strings.TrimSpace(bootID)
	if bootID == "" || strings.ContainsAny(bootID, "\r\n\x00") {
		return nil, fmt.Errorf("%w: explicit boot clock requires a valid boot_id", contract.ErrClockJumpDetected)
	}
	if bootStartUTC.IsZero() {
		return nil, fmt.Errorf("%w: explicit boot clock requires non-zero boot start time", contract.ErrClockJumpDetected)
	}
	start := bootStartUTC.UTC()
	now := time.Now().UTC()
	if now.Before(start) {
		return nil, fmt.Errorf("%w: boot start %s is after current UTC %s", contract.ErrClockJumpDetected, start, now)
	}
	return &HostClock{
		bootID:   bootID,
		nowUTCFn: func() time.Time { return time.Now().UTC() },
		bootElapsed: func() (time.Duration, error) {
			d := time.Since(start)
			if d < 0 {
				return -1, fmt.Errorf("%w: wall clock jumped before boot start", contract.ErrClockJumpDetected)
			}
			return d, nil
		},
		lastMonotonic: now.Sub(start),
		hasMonotonic:  true,
	}, nil
}

// Now satisfies github.com/WillBeebe/fabrica.Clock via contract.Clock.
func (c *HostClock) Now() time.Time {
	return c.NowUTC()
}

// NowUTC returns current UTC wall time.
func (c *HostClock) NowUTC() time.Time {
	return c.nowUTCFn().UTC()
}

// BootID returns the validated host boot identifier.
func (c *HostClock) BootID() string {
	return c.bootID
}

// BootElapsed returns monotonic elapsed duration since boot including suspend.
// If the underlying clock fails or regresses
// backwards, BootElapsed returns -1 so contract.ComputeGrant.CheckStartWindow
// fails closed with contract.ErrClockJumpDetected.
func (c *HostClock) BootElapsed() time.Duration {
	// Sample and validate in the same order. Otherwise a preempted caller
	// can compare its older reading with a newer caller's published value.
	c.mu.Lock()
	defer c.mu.Unlock()
	d, err := c.bootElapsed()
	if err != nil || d < 0 {
		return -1
	}
	if c.hasMonotonic && d < c.lastMonotonic {
		return -1
	}
	c.lastMonotonic = d
	c.hasMonotonic = true
	return d
}
