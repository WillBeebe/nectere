//go:build !linux

package bootstrap

import (
	"context"
	"fmt"
	"runtime"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// ProbeLinuxConfinement reports that strict Linux cgroup v2 + systemd-run +
// bwrap confinement is unavailable on non-Linux hosts.
func ProbeLinuxConfinement(_ context.Context) error {
	return fmt.Errorf("%w: strict Linux systemd+bwrap confinement unavailable on host=%s",
		supervisor.ErrUnsupportedEnforcement, runtime.GOOS)
}

// DetectParentLimits fails closed on non-Linux hosts so operators must declare
// explicit ParentLimits (NECTERE_TURNLOOP_PARENT_CPU_MILLI /
// NECTERE_TURNLOOP_PARENT_MEMORY_MIB) rather than relying on host guesses or
// free-memory samples.
func DetectParentLimits(_ context.Context) (contract.ResourceVector, error) {
	return contract.ResourceVector{}, fmt.Errorf("%w: automatic parent-limit detection is Linux-only (host=%s); configure explicit parent limits",
		contract.ErrUnboundedEnvelope, runtime.GOOS)
}
