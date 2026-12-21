//go:build linux

package supervisor

import (
	"fmt"
	"time"

	"golang.org/x/sys/unix"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const linuxBootIDPath = "/proc/sys/kernel/random/boot_id"

func newPlatformHostClock() (*HostClock, error) {
	return NewHostClockFromSource(linuxBootIDPath, readLinuxBootTime, nil)
}

func readLinuxBootTime() (time.Duration, error) {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_BOOTTIME, &ts); err != nil {
		return -1, fmt.Errorf("%w: CLOCK_BOOTTIME unavailable: %v", contract.ErrClockJumpDetected, err)
	}
	if ts.Sec < 0 || ts.Nsec < 0 {
		return -1, fmt.Errorf("%w: negative CLOCK_BOOTTIME (%ds %dns)", contract.ErrClockJumpDetected, ts.Sec, ts.Nsec)
	}
	const maxSec = (1<<63 - 1) / int64(time.Second)
	if int64(ts.Sec) > maxSec-1 {
		return -1, fmt.Errorf("%w: CLOCK_BOOTTIME overflow", contract.ErrOverflow)
	}
	return time.Duration(ts.Sec)*time.Second + time.Duration(ts.Nsec)*time.Nanosecond, nil
}
