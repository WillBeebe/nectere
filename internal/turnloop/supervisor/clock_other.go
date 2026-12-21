//go:build !linux && !darwin

package supervisor

import (
	"fmt"
	"runtime"

	"github.com/WillBeebe/nectere/internal/turnloop/contract"
)

func newPlatformHostClock() (*HostClock, error) {
	return nil, fmt.Errorf("%w: host boot-scoped clock is unsupported on %s", contract.ErrClockJumpDetected, runtime.GOOS)
}
