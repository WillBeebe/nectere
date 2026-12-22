//go:build darwin

package supervisor

import (
	"fmt"

	"golang.org/x/sys/unix"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// Darwin backs CLOCK_MONOTONIC_RAW with mach_continuous_time. Unlike
// CLOCK_UPTIME_RAW it includes sleep, so a sleeping Mac cannot extend a grant.
const bootClockID = unix.CLOCK_MONOTONIC_RAW

func newPlatformHostClock() (*HostClock, error) {
	id, err := unix.Sysctl("kern.bootsessionuuid")
	if err != nil {
		return nil, fmt.Errorf("%w: read kern.bootsessionuuid: %v", contract.ErrClockJumpDetected, err)
	}
	return newHostClock(id, readBootElapsed, nil)
}
