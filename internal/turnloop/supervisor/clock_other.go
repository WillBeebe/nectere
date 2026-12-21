//go:build !linux

package supervisor

import (
	"fmt"
	"runtime"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func newPlatformHostClock() (*HostClock, error) {
	return nil, fmt.Errorf("%w: host boot-scoped clock (CLOCK_BOOTTIME + boot_id) is unsupported on %s", contract.ErrClockJumpDetected, runtime.GOOS)
}
