//go:build !unix

package supervisor

import (
	"context"
	"fmt"
	"runtime"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// ProcessGroupBackend fails closed on non-Unix operating systems.
type ProcessGroupBackend struct{}

var _ Backend = (*ProcessGroupBackend)(nil)

// NewProcessGroupBackend fails closed on non-Unix platforms.
func NewProcessGroupBackend(_ contract.Clock, _ string, _ bool) (*ProcessGroupBackend, error) {
	return nil, fmt.Errorf("%w: process group fallback is unsupported on %s", ErrUnsupportedEnforcement, runtime.GOOS)
}

func (*ProcessGroupBackend) Mode() contract.EnforcementMode {
	return contract.EnforcementProcessGroupBounded
}

func (*ProcessGroupBackend) HostOS() string { return runtime.GOOS }

func (*ProcessGroupBackend) VerifyControls(_ context.Context, _ contract.ComputeGrant, _ *WorkloadPayload) error {
	return fmt.Errorf("%w: process group fallback is unsupported on %s", ErrUnsupportedEnforcement, runtime.GOOS)
}

func (*ProcessGroupBackend) Execute(_ context.Context, _ contract.PreparedScope, _ contract.StartAuthorization, _ WorkloadPayload) (ExecutionOutcome, error) {
	return ExecutionOutcome{}, fmt.Errorf("%w: process group fallback is unsupported on %s", ErrUnsupportedEnforcement, runtime.GOOS)
}

func (*ProcessGroupBackend) Drain(_ context.Context, scopeName string) (ScopeProbe, error) {
	return ScopeProbe{ScopeName: scopeName, Active: true, Verification: string(contract.EnforcementProcessGroupBounded)},
		fmt.Errorf("%w: process group fallback is unsupported on %s", ErrUnsupportedEnforcement, runtime.GOOS)
}

func (*ProcessGroupBackend) Inspect(_ context.Context, _ string) (ScopeProbe, error) {
	return ScopeProbe{}, fmt.Errorf("%w: process group fallback is unsupported on %s", ErrUnsupportedEnforcement, runtime.GOOS)
}

func (*ProcessGroupBackend) Enumerate(_ context.Context) ([]ScopeProbe, error) {
	return nil, fmt.Errorf("%w: process group fallback is unsupported on %s", ErrUnsupportedEnforcement, runtime.GOOS)
}

func (*ProcessGroupBackend) ReadUsage(_ context.Context, _ string) contract.ObservedResourceUsage {
	return contract.ObservedResourceUsage{Known: false}
}
