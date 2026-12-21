//go:build !linux

package supervisor

import (
	"context"
	"fmt"
	"runtime"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// LinuxSystemdOps is only available on Linux; defined on non-Linux builds so
// cross-platform callers compile cleanly and fail closed at runtime.
type LinuxSystemdOps struct {
	HostOS         string
	AllowCustomRun bool
}

// LinuxSystemdBackend fails closed on non-Linux hosts.
type LinuxSystemdBackend struct{}

var _ Backend = (*LinuxSystemdBackend)(nil)

// NewLinuxSystemdBackend always fails closed on non-Linux platforms.
func NewLinuxSystemdBackend(_ contract.Clock, _ *LinuxSystemdOps) (*LinuxSystemdBackend, error) {
	return nil, fmt.Errorf("%w: cgroup v2 + systemd + bwrap enforcement is unsupported on %s", ErrUnsupportedEnforcement, runtime.GOOS)
}

func (*LinuxSystemdBackend) Mode() contract.EnforcementMode {
	return contract.EnforcementCgroupV2SystemdBwrap
}

func (*LinuxSystemdBackend) HostOS() string { return runtime.GOOS }

func (*LinuxSystemdBackend) VerifyControls(_ context.Context, _ contract.ComputeGrant, _ *WorkloadPayload) error {
	return fmt.Errorf("%w: cgroup v2 + systemd + bwrap enforcement is unsupported on %s", ErrUnsupportedEnforcement, runtime.GOOS)
}

func (*LinuxSystemdBackend) Execute(_ context.Context, _ contract.PreparedScope, _ contract.StartAuthorization, _ WorkloadPayload) (ExecutionOutcome, error) {
	return ExecutionOutcome{}, fmt.Errorf("%w: cgroup v2 + systemd + bwrap enforcement is unsupported on %s", ErrUnsupportedEnforcement, runtime.GOOS)
}

func (*LinuxSystemdBackend) Drain(_ context.Context, scopeName string) (ScopeProbe, error) {
	return ScopeProbe{ScopeName: scopeName, Active: true, Verification: string(contract.EnforcementCgroupV2SystemdBwrap)},
		fmt.Errorf("%w: cgroup v2 + systemd + bwrap enforcement is unsupported on %s", ErrUnsupportedEnforcement, runtime.GOOS)
}

func (*LinuxSystemdBackend) Inspect(_ context.Context, _ string) (ScopeProbe, error) {
	return ScopeProbe{}, fmt.Errorf("%w: cgroup v2 + systemd + bwrap enforcement is unsupported on %s", ErrUnsupportedEnforcement, runtime.GOOS)
}

func (*LinuxSystemdBackend) Enumerate(_ context.Context) ([]ScopeProbe, error) {
	return nil, fmt.Errorf("%w: cgroup v2 + systemd + bwrap enforcement is unsupported on %s", ErrUnsupportedEnforcement, runtime.GOOS)
}

func (*LinuxSystemdBackend) ReadUsage(_ context.Context, _ string) contract.ObservedResourceUsage {
	return contract.ObservedResourceUsage{Known: false}
}
