//go:build unix

package supervisor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const pgidVerifyMethodName = "process_group_bounded"

// ProcessGroupBackend implements explicitly opted-in EnforcementProcessGroupBounded
// fallback (Revision 5 §6:303). It fails closed whenever AllowPGIDFallback is false
// and fails closed before launch on any accelerator grants, payload requests, or
// VisibleDevices (CPU-only fallback only; environment variables are never used
// as device isolation).
//
// Known limitation: PGID isolation does not provide kernel cgroup v2 memory/CPU
// quotas, bubblewrap namespace confinement, or GPU device isolation, and cannot
// track descendants that call setsid(). Strict production deployments must use
// LinuxSystemdBackend and never enable PGID fallback.
type ProcessGroupBackend struct {
	hostOS            string
	allowPGIDFallback bool
	clock             contract.Clock

	mu     sync.Mutex
	scopes map[string]int // scopeName -> pgid
}

// NewProcessGroupBackend constructs an explicitly opted-in PGID fallback backend.
func NewProcessGroupBackend(clock contract.Clock, hostOS string, allowPGIDFallback bool) (*ProcessGroupBackend, error) {
	if clock == nil {
		return nil, fmt.Errorf("%w: ProcessGroupBackend requires non-nil contract.Clock", contract.ErrInvalidGrant)
	}
	if strings.TrimSpace(hostOS) == "" {
		hostOS = runtime.GOOS
	}
	if err := contract.CheckEnforcementAllowed(contract.EnforcementProcessGroupBounded, hostOS, allowPGIDFallback); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnsupportedEnforcement, err)
	}
	return &ProcessGroupBackend{
		hostOS:            hostOS,
		allowPGIDFallback: allowPGIDFallback,
		clock:             clock,
		scopes:            make(map[string]int),
	}, nil
}

func (b *ProcessGroupBackend) Mode() contract.EnforcementMode {
	return contract.EnforcementProcessGroupBounded
}

func (b *ProcessGroupBackend) HostOS() string {
	return b.hostOS
}

func (b *ProcessGroupBackend) VerifyControls(_ context.Context, grant contract.ComputeGrant, workload *WorkloadPayload) error {
	if err := contract.CheckEnforcementAllowed(grant.EnforcementMode, b.hostOS, b.allowPGIDFallback); err != nil {
		return fmt.Errorf("%w: %v", ErrUnsupportedEnforcement, err)
	}
	if grant.EnforcementMode != contract.EnforcementProcessGroupBounded {
		return fmt.Errorf("%w: ProcessGroupBackend requires %s, got %s", ErrUnsupportedEnforcement, contract.EnforcementProcessGroupBounded, grant.EnforcementMode)
	}
	if err := ValidateScopeName(grant.EnforcementMode, grant.ScopeName); err != nil {
		return err
	}
	if err := rejectUnsupportedPGIDAccelerators(grant, nil, nil); err != nil {
		return err
	}
	if workload != nil {
		if err := ValidateWorkloadAgainstGrant(*workload, grant); err != nil {
			return err
		}
		if err := rejectUnsupportedPGIDAccelerators(grant, nil, workload); err != nil {
			return err
		}
		if workload.Command != nil {
			spec, err := SpecFromCommandAndGrant(*workload.Command, grant)
			if err != nil {
				return err
			}
			if len(spec.Accelerators) > 0 {
				return fmt.Errorf("%w: %s backend has no GPU isolation or device enforcement (derived spec_accelerators=%d)",
					ErrUnsupportedEnforcement, contract.EnforcementProcessGroupBounded, len(spec.Accelerators))
			}
		}
	}
	return nil
}

func (b *ProcessGroupBackend) Execute(ctx context.Context, scope contract.PreparedScope, auth contract.StartAuthorization, workload WorkloadPayload) (ExecutionOutcome, error) {
	if scope.EnforcementMode != "" && scope.EnforcementMode != contract.EnforcementProcessGroupBounded {
		return ExecutionOutcome{}, fmt.Errorf("%w: ProcessGroupBackend requires %s, got %s", ErrUnsupportedEnforcement, contract.EnforcementProcessGroupBounded, scope.EnforcementMode)
	}
	if err := b.VerifyControls(ctx, scope.Grant, &workload); err != nil {
		return ExecutionOutcome{}, err
	}
	if err := rejectUnsupportedPGIDAccelerators(scope.Grant, &scope.VerifiedLimits, &workload); err != nil {
		return ExecutionOutcome{}, err
	}
	if err := rejectUnsupportedPGIDAccelerators(auth.Grant, nil, nil); err != nil {
		return ExecutionOutcome{}, err
	}
	if workload.CustomRun != nil {
		return workload.CustomRun(ctx, scope, auth)
	}
	var (
		argv      []string
		workspace string
	)
	switch {
	case workload.Command != nil:
		spec, err := SpecFromCommandAndGrant(*workload.Command, scope.Grant)
		if err != nil {
			return ExecutionOutcome{}, err
		}
		if len(spec.Accelerators) > 0 {
			return ExecutionOutcome{}, fmt.Errorf("%w: %s backend has no GPU isolation or device enforcement (spec_accelerators=%d)",
				ErrUnsupportedEnforcement, contract.EnforcementProcessGroupBounded, len(spec.Accelerators))
		}
		argv = workload.Command.Command
		workspace = workload.Command.Workspace
	case workload.LeaseWorker != nil:
		if len(workload.LeaseWorker.Spec.Accelerators) > 0 {
			return ExecutionOutcome{}, fmt.Errorf("%w: %s backend has no GPU isolation or device enforcement (spec_accelerators=%d)",
				ErrUnsupportedEnforcement, contract.EnforcementProcessGroupBounded, len(workload.LeaseWorker.Spec.Accelerators))
		}
		argv = workload.LeaseWorker.Spec.Command
		workspace = workload.LeaseWorker.Workspace
	default:
		return ExecutionOutcome{}, fmt.Errorf("%w: missing command payload", contract.ErrInvalidGrant)
	}
	if len(argv) == 0 {
		return ExecutionOutcome{}, fmt.Errorf("%w: empty command", contract.ErrInvalidGrant)
	}

	startWall := b.clock.NowUTC()
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = workspace
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil && cmd.Process.Pid > 0 {
			return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		return nil
	}
	cmd.WaitDelay = 2 * time.Second
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out

	if err := cmd.Start(); err != nil {
		return ExecutionOutcome{}, fmt.Errorf("%w: start pgid workload: %v", ErrCrashBeforeLaunch, err)
	}
	pgid := cmd.Process.Pid
	b.mu.Lock()
	b.scopes[scope.ScopeName] = pgid
	b.mu.Unlock()

	waitErr := cmd.Wait()
	wall := b.clock.NowUTC().Sub(startWall)
	usage := contract.ObservedResourceUsage{Known: false}
	if wall >= 0 {
		usage.WallDuration = wall
	}
	res := ExecutionOutcome{
		Usage:               usage,
		Output:              out.String(),
		ExecutionReceiptRef: executionReceiptDigestPGID(scope.ScopeName, auth.Nonce, out.String()),
	}
	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			res.ExitCode = exitErr.ExitCode()
		} else {
			res.ExitCode = 1
		}
		return res, waitErr
	}
	return res, nil
}

func (b *ProcessGroupBackend) Drain(ctx context.Context, scopeName string) (ScopeProbe, error) {
	if err := ValidateScopeName(contract.EnforcementProcessGroupBounded, scopeName); err != nil {
		return ScopeProbe{ScopeName: scopeName, Active: true, Verification: pgidVerifyMethodName}, err
	}
	b.mu.Lock()
	pgid, ok := b.scopes[scopeName]
	b.mu.Unlock()
	if !ok || pgid <= 0 {
		return ScopeProbe{
			ScopeName:      scopeName,
			Active:         false,
			RemainingProcs: 0,
			Verification:   pgidVerifyMethodName,
			EvidenceDigest: digestPGID(scopeName, 0, false),
		}, nil
	}

	_ = syscall.Kill(-pgid, syscall.SIGTERM)
	deadline := time.Now().Add(200 * time.Millisecond)
termLoop:
	for time.Now().Before(deadline) {
		if !pgidAlive(pgid) {
			break
		}
		timer := time.NewTimer(15 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			break termLoop
		case <-timer.C:
		}
	}
	if pgidAlive(pgid) {
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		killDeadline := time.Now().Add(2 * time.Second)
	killLoop:
		for time.Now().Before(killDeadline) {
			if !pgidAlive(pgid) {
				break
			}
			timer := time.NewTimer(15 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				break killLoop
			case <-timer.C:
			}
		}
	}

	if pgidAlive(pgid) {
		probe := ScopeProbe{
			ScopeName:      scopeName,
			Active:         true,
			RemainingProcs: 1,
			Verification:   pgidVerifyMethodName,
			EvidenceDigest: digestPGID(scopeName, pgid, true),
		}
		return probe, fmt.Errorf("%w: process group %d for scope %q still alive", contract.ErrScopeNotEmpty, pgid, scopeName)
	}

	b.mu.Lock()
	delete(b.scopes, scopeName)
	b.mu.Unlock()
	return ScopeProbe{
		ScopeName:      scopeName,
		Active:         false,
		RemainingProcs: 0,
		Verification:   pgidVerifyMethodName,
		EvidenceDigest: digestPGID(scopeName, pgid, false),
	}, nil
}

func (b *ProcessGroupBackend) Inspect(_ context.Context, scopeName string) (ScopeProbe, error) {
	if err := ValidateScopeName(contract.EnforcementProcessGroupBounded, scopeName); err != nil {
		return ScopeProbe{}, err
	}
	b.mu.Lock()
	pgid, ok := b.scopes[scopeName]
	b.mu.Unlock()
	if !ok || pgid <= 0 || !pgidAlive(pgid) {
		return ScopeProbe{
			ScopeName:      scopeName,
			Active:         false,
			RemainingProcs: 0,
			Verification:   pgidVerifyMethodName,
			EvidenceDigest: digestPGID(scopeName, pgid, false),
		}, nil
	}
	return ScopeProbe{
		ScopeName:      scopeName,
		Active:         true,
		RemainingProcs: 1,
		Verification:   pgidVerifyMethodName,
		EvidenceDigest: digestPGID(scopeName, pgid, true),
	}, nil
}

func (b *ProcessGroupBackend) Enumerate(ctx context.Context) ([]ScopeProbe, error) {
	b.mu.Lock()
	names := make([]string, 0, len(b.scopes))
	for name := range b.scopes {
		names = append(names, name)
	}
	b.mu.Unlock()
	slices.Sort(names)

	var out []ScopeProbe
	for _, name := range names {
		p, err := b.Inspect(ctx, name)
		if err != nil {
			return nil, err
		}
		if p.Active || p.RemainingProcs > 0 {
			out = append(out, p)
		}
	}
	return out, nil
}

func (b *ProcessGroupBackend) ReadUsage(_ context.Context, _ string) contract.ObservedResourceUsage {
	return contract.ObservedResourceUsage{Known: false}
}

func pgidAlive(pgid int) bool {
	if pgid <= 0 {
		return false
	}
	err := syscall.Kill(-pgid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func digestPGID(scopeName string, pgid int, alive bool) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("pgid:%s:%d:%v", scopeName, pgid, alive)))
	return hex.EncodeToString(sum[:])
}

func executionReceiptDigestPGID(scopeName, nonce, output string) string {
	h := sha256.New()
	h.Write([]byte("nectere/exec-receipt/v1\x00"))
	h.Write([]byte(scopeName))
	h.Write([]byte{0})
	h.Write([]byte(nonce))
	h.Write([]byte{0})
	h.Write([]byte(output))
	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}

// rejectUnsupportedPGIDAccelerators fails closed whenever a grant, prepared
// scope, or workload specifies accelerators or VisibleDevices on
// ProcessGroupBackend. Process-group fallback provides no GPU isolation and
// never relies on CUDA_VISIBLE_DEVICES or other environment variables as device
// enforcement.
func rejectUnsupportedPGIDAccelerators(grant contract.ComputeGrant, verifiedLimits *contract.ResourceVector, workload *WorkloadPayload) error {
	grantAccels := len(grant.GrantedVector.Accelerators)
	visibleDevs := len(grant.VisibleDevices)
	verifiedAccels := 0
	if verifiedLimits != nil {
		verifiedAccels = len(verifiedLimits.Accelerators)
	}
	specAccels := 0
	if workload != nil && workload.LeaseWorker != nil {
		specAccels = len(workload.LeaseWorker.Spec.Accelerators)
	}
	if grantAccels == 0 && visibleDevs == 0 && verifiedAccels == 0 && specAccels == 0 {
		return nil
	}
	var reasons []string
	if grantAccels > 0 {
		var total int64
		for _, a := range grant.GrantedVector.Accelerators {
			total += a.Count
		}
		reasons = append(reasons, fmt.Sprintf("granted_accelerators=%d (entries=%d)", total, grantAccels))
	}
	if visibleDevs > 0 {
		reasons = append(reasons, fmt.Sprintf("visible_devices=%d", visibleDevs))
	}
	if verifiedAccels > 0 {
		var total int64
		for _, a := range verifiedLimits.Accelerators {
			total += a.Count
		}
		reasons = append(reasons, fmt.Sprintf("verified_accelerators=%d (entries=%d)", total, verifiedAccels))
	}
	if specAccels > 0 {
		var total int64
		for _, a := range workload.LeaseWorker.Spec.Accelerators {
			total += a.Count
		}
		reasons = append(reasons, fmt.Sprintf("spec_accelerators=%d (entries=%d)", total, specAccels))
	}
	return fmt.Errorf(
		"%w: %s backend has no GPU isolation or device enforcement (%s; environment variables are never device isolation)",
		ErrUnsupportedEnforcement,
		contract.EnforcementProcessGroupBounded,
		strings.Join(reasons, ", "),
	)
}
