package supervisor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// TestDoubleFaults configures deterministic failure, race, and orphan injection
// on TestDoubleBackend for safe isolated testing across Packages F, G, I, and J.
type TestDoubleFaults struct {
	FailVerifyControls        error
	CrashBeforeLaunch         bool
	CrashAfterLaunchBeforeAck bool
	EscapeCleanupProcs        int
	ExitCode                  int
	Usage                     contract.ObservedResourceUsage
	ExecuteDelay              time.Duration
	OnExecuteStart            func(ctx context.Context, scope contract.PreparedScope)
	OnDrain                   func(scopeName string)
}

type testDoubleScope struct {
	active         bool
	remainingProcs int
	execCount      int
	usage          contract.ObservedResourceUsage
}

// TestDoubleBackend implements Backend under EnforcementTestDouble (or a
// configurable mode override for fail-closed tests) without spawning host OS
// units or services.
type TestDoubleBackend struct {
	mu           sync.Mutex
	mode         contract.EnforcementMode
	hostOS       string
	faults       TestDoubleFaults
	scopes       map[string]*testDoubleScope
	totalExecs   int
}

// NewTestDoubleBackend constructs a deterministic, concurrency-safe Backend
// double suitable for isolated tests.
func NewTestDoubleBackend(faults TestDoubleFaults) *TestDoubleBackend {
	return &TestDoubleBackend{
		mode:   contract.EnforcementTestDouble,
		hostOS: runtime.GOOS,
		faults: faults,
		scopes: make(map[string]*testDoubleScope),
	}
}

// SetHostOS overrides the reported host OS (e.g. "darwin" or "windows") to
// verify non-Linux fail-closed enforcement rules deterministically.
func (b *TestDoubleBackend) SetHostOS(hostOS string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.hostOS = hostOS
}

// SetMode overrides the advertised enforcement mode for fail-closed tests.
func (b *TestDoubleBackend) SetMode(mode contract.EnforcementMode) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.mode = mode
}

// SetFaults replaces fault injection settings atomically.
func (b *TestDoubleBackend) SetFaults(faults TestDoubleFaults) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.faults = faults
}

// InjectOrphanScope seeds a live OS scope unknown to Supervisor so Enumerate
// surfaces it with OwnerKnown=false.
func (b *TestDoubleBackend) InjectOrphanScope(scopeName string, remainingProcs int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if remainingProcs <= 0 {
		remainingProcs = 1
	}
	b.scopes[scopeName] = &testDoubleScope{
		active:         true,
		remainingProcs: remainingProcs,
	}
}

// ClearEscapedProcs clears simulated surviving processes for scopeName so a
// subsequent reconciliation SealAndDrain can close a quarantined hold.
func (b *TestDoubleBackend) ClearEscapedProcs(scopeName string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.faults.EscapeCleanupProcs = 0
	if st, ok := b.scopes[scopeName]; ok {
		st.remainingProcs = 0
		st.active = false
	}
}

// ExecCount returns how many times Execute actually started for scopeName.
func (b *TestDoubleBackend) ExecCount(scopeName string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	if st, ok := b.scopes[scopeName]; ok {
		return st.execCount
	}
	return 0
}

// TotalExecCount returns total OS-level executions started across all scopes.
func (b *TestDoubleBackend) TotalExecCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.totalExecs
}

func (b *TestDoubleBackend) Mode() contract.EnforcementMode {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.mode
}

func (b *TestDoubleBackend) HostOS() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.hostOS
}

func (b *TestDoubleBackend) VerifyControls(_ context.Context, grant contract.ComputeGrant, workload *WorkloadPayload) error {
	b.mu.Lock()
	fail := b.faults.FailVerifyControls
	mode := b.mode
	b.mu.Unlock()

	if fail != nil {
		return fail
	}
	if grant.EnforcementMode != mode {
		return fmt.Errorf("%w: backend mode %s != grant mode %s", ErrUnsupportedEnforcement, mode, grant.EnforcementMode)
	}
	if err := ValidateScopeName(grant.EnforcementMode, grant.ScopeName); err != nil {
		return err
	}
	if workload != nil {
		if err := ValidateWorkloadAgainstGrant(*workload, grant); err != nil {
			return err
		}
	}
	return nil
}

func (b *TestDoubleBackend) Execute(ctx context.Context, scope contract.PreparedScope, auth contract.StartAuthorization, workload WorkloadPayload) (ExecutionOutcome, error) {
	b.mu.Lock()
	faults := b.faults
	b.mu.Unlock()

	if faults.CrashBeforeLaunch {
		return ExecutionOutcome{}, ErrCrashBeforeLaunch
	}

	b.mu.Lock()
	st, ok := b.scopes[scope.ScopeName]
	if !ok {
		st = &testDoubleScope{}
		b.scopes[scope.ScopeName] = st
	}
	st.active = true
	st.remainingProcs = 1
	st.execCount++
	b.totalExecs++
	b.mu.Unlock()

	if faults.OnExecuteStart != nil {
		faults.OnExecuteStart(ctx, scope)
	}

	if workload.CustomRun != nil {
		out, err := workload.CustomRun(ctx, scope, auth)
		b.mu.Lock()
		st.usage = out.Usage
		if faults.CrashAfterLaunchBeforeAck {
			b.mu.Unlock()
			return ExecutionOutcome{Usage: out.Usage}, ErrCrashAfterLaunchBeforeAck
		}
		if faults.EscapeCleanupProcs <= 0 {
			st.active = false
			st.remainingProcs = 0
		}
		b.mu.Unlock()
		return out, err
	}

	if faults.ExecuteDelay > 0 {
		timer := time.NewTimer(faults.ExecuteDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ExecutionOutcome{ExitCode: 1, Usage: faults.Usage}, ctx.Err()
		case <-timer.C:
		}
	} else if err := ctx.Err(); err != nil {
		return ExecutionOutcome{ExitCode: 1, Usage: faults.Usage}, err
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	st.usage = faults.Usage
	if faults.CrashAfterLaunchBeforeAck {
		return ExecutionOutcome{Usage: faults.Usage}, ErrCrashAfterLaunchBeforeAck
	}
	if faults.EscapeCleanupProcs <= 0 {
		st.active = false
		st.remainingProcs = 0
	}
	res := ExecutionOutcome{
		ExitCode:            faults.ExitCode,
		Usage:               faults.Usage,
		ExecutionReceiptRef: "exec-receipt-" + scope.ScopeName + "-" + auth.Nonce,
	}
	if faults.ExitCode != 0 {
		return res, fmt.Errorf("simulated exit code %d", faults.ExitCode)
	}
	return res, nil
}

func (b *TestDoubleBackend) Drain(_ context.Context, scopeName string) (ScopeProbe, error) {
	b.mu.Lock()
	onDrain := b.faults.OnDrain
	b.mu.Unlock()
	if onDrain != nil {
		onDrain(scopeName)
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.scopes[scopeName]
	if st == nil {
		return ScopeProbe{
			ScopeName:      scopeName,
			Active:         false,
			RemainingProcs: 0,
			Verification:   string(b.mode),
			EvidenceDigest: digestTestDouble(scopeName, 0),
		}, nil
	}
	if st.execCount > 0 && b.faults.EscapeCleanupProcs > 0 {
		st.remainingProcs = b.faults.EscapeCleanupProcs
		st.active = true
		probe := ScopeProbe{
			ScopeName:      scopeName,
			Active:         true,
			RemainingProcs: st.remainingProcs,
			Verification:   string(b.mode),
			EvidenceDigest: digestTestDouble(scopeName, st.remainingProcs),
		}
		return probe, fmt.Errorf("%w: %d escaped process(es) in %q", contract.ErrScopeNotEmpty, st.remainingProcs, scopeName)
	}
	st.remainingProcs = 0
	st.active = false
	return ScopeProbe{
		ScopeName:      scopeName,
		Active:         false,
		RemainingProcs: 0,
		Verification:   string(b.mode),
		EvidenceDigest: digestTestDouble(scopeName, 0),
	}, nil
}

func (b *TestDoubleBackend) Inspect(_ context.Context, scopeName string) (ScopeProbe, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.scopes[scopeName]
	if st == nil {
		return ScopeProbe{
			ScopeName:      scopeName,
			Active:         false,
			RemainingProcs: 0,
			Verification:   string(b.mode),
			EvidenceDigest: digestTestDouble(scopeName, 0),
		}, nil
	}
	return ScopeProbe{
		ScopeName:      scopeName,
		Active:         st.active,
		RemainingProcs: st.remainingProcs,
		Verification:   string(b.mode),
		EvidenceDigest: digestTestDouble(scopeName, st.remainingProcs),
	}, nil
}

func (b *TestDoubleBackend) Enumerate(_ context.Context) ([]ScopeProbe, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []ScopeProbe
	for name, st := range b.scopes {
		if st.active || st.remainingProcs > 0 {
			out = append(out, ScopeProbe{
				ScopeName:      name,
				Active:         st.active,
				RemainingProcs: st.remainingProcs,
				Verification:   string(b.mode),
				EvidenceDigest: digestTestDouble(name, st.remainingProcs),
			})
		}
	}
	slices.SortFunc(out, func(a, b ScopeProbe) int {
		return strings.Compare(a.ScopeName, b.ScopeName)
	})
	return out, nil
}

func (b *TestDoubleBackend) ReadUsage(_ context.Context, scopeName string) contract.ObservedResourceUsage {
	b.mu.Lock()
	defer b.mu.Unlock()
	if st, ok := b.scopes[scopeName]; ok {
		return st.usage
	}
	return contract.ObservedResourceUsage{Known: false}
}

func digestTestDouble(scopeName string, procs int) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("test_double:%s:%d", scopeName, procs)))
	return hex.EncodeToString(sum[:])
}
