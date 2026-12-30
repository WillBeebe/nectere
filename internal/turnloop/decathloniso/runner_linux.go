//go:build linux

package decathloniso

import (
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
)

// DefaultOps returns production Linux operations backed directly by
// internal/leaseworker (systemd-run --user + cgroup v2 + bwrap + seccomp BPF).
func DefaultOps() Ops {
	return Ops{
		Probe:        leaseworker.Probe,
		RunWithGrant: leaseworker.RunWithGrant,
		StopUnit:     leaseworker.StopUnit,
		NewUnitName:  leaseworker.NewUnitName,
		IdentityFunc: defaultIdentitySnapshot,
		Now:          time.Now,
		StopTimeout:  DefaultStopTimeout,
	}
}

// NewRunner constructs a Linux isolation runner using DefaultOps, with any
// non-nil callback or positive StopTimeout in ops overriding the default.
func NewRunner(ops *Ops) (*Runner, error) {
	eff := DefaultOps()
	if ops != nil {
		if ops.Probe != nil {
			eff.Probe = ops.Probe
		}
		if ops.RunWithGrant != nil {
			eff.RunWithGrant = ops.RunWithGrant
		}
		if ops.StopUnit != nil {
			eff.StopUnit = ops.StopUnit
		}
		if ops.NewUnitName != nil {
			eff.NewUnitName = ops.NewUnitName
		}
		if ops.IdentityFunc != nil {
			eff.IdentityFunc = ops.IdentityFunc
		}
		if ops.Now != nil {
			eff.Now = ops.Now
		}
		if ops.StopTimeout > 0 {
			eff.StopTimeout = ops.StopTimeout
		}
	}
	return &Runner{ops: eff}, nil
}
