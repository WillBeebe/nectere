//go:build linux || darwin

package supervisor

import (
	"fmt"
	"math"
	"time"

	"golang.org/x/sys/unix"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func readBootElapsed() (time.Duration, error) {
	var ts unix.Timespec
	if err := unix.ClockGettime(bootClockID, &ts); err != nil {
		return -1, fmt.Errorf("%w: read boot clock: %v", contract.ErrClockJumpDetected, err)
	}
	return bootDuration(int64(ts.Sec), int64(ts.Nsec))
}

func bootDuration(sec, nsec int64) (time.Duration, error) {
	if sec < 0 || nsec < 0 || nsec >= int64(time.Second) {
		return -1, fmt.Errorf("%w: invalid boot clock (%ds %dns)", contract.ErrClockJumpDetected, sec, nsec)
	}
	if sec > (math.MaxInt64-nsec)/int64(time.Second) {
		return -1, fmt.Errorf("%w: boot clock overflow", contract.ErrOverflow)
	}
	return time.Duration(sec)*time.Second + time.Duration(nsec), nil
}
