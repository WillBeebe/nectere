package supervisor

import (
	"context"
	"fmt"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// Package G sentinel errors wrap frozen Package B sentinels so callers and
// witnesses can check either the package sentinel or contract sentinel via errors.Is.
var (
	ErrUnsupportedEnforcement    = fmt.Errorf("%w: unsupported host enforcement controls", contract.ErrInvalidGrant)
	ErrWorkloadLimitExceeded     = fmt.Errorf("%w: workload exceeds granted resource envelope", contract.ErrInvalidGrant)
	ErrCrashBeforeLaunch         = fmt.Errorf("%w: crash before OS process launch", contract.ErrOwnerUnavailable)
	ErrCrashAfterLaunchBeforeAck = fmt.Errorf("%w: crash after OS process launch before acknowledgement", contract.ErrOwnerUnavailable)
	ErrSponsorRevoked            = fmt.Errorf("%w: sponsoring execution authority revoked", contract.ErrLaunchGateSealed)
)

// LeaseWorkerPayload binds an operator-approved leaseworker.Spec and canonical
// workspace path to a supervised launch. Raw command/workspace data never
// crosses the PoolOwner contract.
type LeaseWorkerPayload struct {
	Spec      leaseworker.Spec
	Workspace string
}

// CommandPayload describes a bounded local command (e.g. BuildBroker or
// execruntime) executed under a grant's fixed resource limits.
type CommandPayload struct {
	Workspace       string
	Command         []string
	WriteDirs       []string
	Env             map[string]string
	GoModCacheDir   string
	GoBuildCacheDir string
	FariWireDir     string
	MaxOpenFiles    uint64
	Timeout         time.Duration
}

// WorkloadPayload holds the concrete local execution target bound to a
// PreparedScope. Exactly one of LeaseWorker, Command, or CustomRun must be set.
type WorkloadPayload struct {
	LeaseWorker *LeaseWorkerPayload
	Command     *CommandPayload
	// CustomRun is permitted only for EnforcementTestDouble, explicit opt-in
	// ProcessGroupBackend, or LinuxSystemdBackend with AllowCustomRun=true in
	// isolated tests. Production Linux systemd+bwrap rejects CustomRun.
	CustomRun func(ctx context.Context, scope contract.PreparedScope, auth contract.StartAuthorization) (ExecutionOutcome, error)
}

func (w WorkloadPayload) isEmpty() bool {
	return w.LeaseWorker == nil && w.Command == nil && w.CustomRun == nil
}

// ExecutionOutcome summarizes the raw OS execution result returned by a Backend.
type ExecutionOutcome struct {
	ExitCode            int
	Usage               contract.ObservedResourceUsage
	ExecutionReceiptRef string
	Output              string
}

// ScopeProbe reports live OS presence and occupancy verification for one scope.
type ScopeProbe struct {
	ScopeName      string
	Active         bool
	RemainingProcs int
	Verification   string
	EvidenceDigest string
}

// Backend abstracts OS-level scope confinement, execution, draining, and live
// process inspection beneath Supervisor.
type Backend interface {
	Mode() contract.EnforcementMode
	HostOS() string

	// VerifyControls fails closed if the host or workload lacks required
	// enforcement controls for grant.
	VerifyControls(ctx context.Context, grant contract.ComputeGrant, workload *WorkloadPayload) error

	// Execute runs workload inside scope until completion, deadline, or ctx cancel.
	Execute(ctx context.Context, scope contract.PreparedScope, auth contract.StartAuthorization, workload WorkloadPayload) (ExecutionOutcome, error)

	// Drain terminates all processes in scopeName and proves zero remaining
	// processes. Must return ErrScopeNotEmpty if any process survives or
	// occupancy cannot be conclusively verified.
	Drain(ctx context.Context, scopeName string) (ScopeProbe, error)

	// Inspect reports live OS process presence for scopeName.
	Inspect(ctx context.Context, scopeName string) (ScopeProbe, error)

	// Enumerate lists all live, failed, or populated OS scopes managed by this
	// backend so startup reconciliation can detect orphaned or unrecognized units.
	Enumerate(ctx context.Context) ([]ScopeProbe, error)

	// ReadUsage returns measured peak resource usage when available, or
	// ObservedResourceUsage{Known: false} when measurement is unavailable.
	ReadUsage(ctx context.Context, scopeName string) contract.ObservedResourceUsage
}
