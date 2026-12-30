//go:build !linux

package decathloniso

import (
	"context"
	"fmt"
	"runtime"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
)

func unsupportedPlatformErr() error {
	return fmt.Errorf("%w: unsupported platform %s", ErrUnsupportedEnforcement, runtime.GOOS)
}

// DefaultOps fails closed on non-Linux hosts.
func DefaultOps() Ops {
	return Ops{
		Probe: func(context.Context, leaseworker.Spec) error {
			return unsupportedPlatformErr()
		},
		RunWithGrant: func(context.Context, leaseworker.Spec, string, time.Time, leaseworker.RuntimeGrant) (string, error) {
			return "", unsupportedPlatformErr()
		},
		StopUnit: func(context.Context, string) error {
			return unsupportedPlatformErr()
		},
		NewUnitName: func() (string, error) {
			return "", unsupportedPlatformErr()
		},
		IdentityFunc: defaultIdentitySnapshot,
		Now:          time.Now,
		StopTimeout:  DefaultStopTimeout,
	}
}

// NewRunner always fails closed on non-Linux platforms.
func NewRunner(_ *Ops) (*Runner, error) {
	return nil, unsupportedPlatformErr()
}
