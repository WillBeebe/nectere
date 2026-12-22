//go:build linux

package supervisor

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

type instrumentedLinuxOps struct {
	mu               sync.Mutex
	env              *fakeLinuxEnv
	probeCalls       int
	runCalls         int
	lastSpec         leaseworker.Spec
	lastRuntimeGrant leaseworker.RuntimeGrant
}

func newInstrumentedLinuxOps(t *testing.T, allowCustomRun bool) (*instrumentedLinuxOps, *LinuxSystemdOps) {
	t.Helper()
	env := newFakeLinuxEnv(t)
	base := env.ops()
	inst := &instrumentedLinuxOps{env: env}

	origProbe := base.Probe
	base.Probe = func(ctx context.Context, spec leaseworker.Spec) error {
		inst.mu.Lock()
		inst.probeCalls++
		inst.mu.Unlock()
		return origProbe(ctx, spec)
	}
	origRun := base.RunWithGrant
	base.RunWithGrant = func(ctx context.Context, spec leaseworker.Spec, workspace string, deadline time.Time, grant leaseworker.RuntimeGrant) (string, error) {
		inst.mu.Lock()
		inst.runCalls++
		inst.lastSpec = spec
		inst.lastRuntimeGrant = leaseworker.RuntimeGrant{
			Unit:           grant.Unit,
			VisibleDevices: grant.VisibleDevices,
		}
		inst.mu.Unlock()
		return origRun(ctx, spec, workspace, deadline, grant)
	}
	base.AllowCustomRun = allowCustomRun
	return inst, base
}

func (i *instrumentedLinuxOps) counts() (probeCalls, runCalls int) {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.probeCalls, i.runCalls
}

func (i *instrumentedLinuxOps) lastGrant() leaseworker.RuntimeGrant {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.lastRuntimeGrant
}

func leaseSpecWithAccels(t *testing.T, grant contract.ComputeGrant, accels []leaseworker.AcceleratorSpec) leaseworker.Spec {
	t.Helper()
	spec := validLeaseSpec(t, grant)
	spec.Accelerators = accels
	return spec
}

func TestLinuxSystemdBackend_RejectsAcceleratorsPreExecution(t *testing.T) {
	ctx := context.Background()

	type testCase struct {
		name              string
		grantAccels       []contract.AcceleratorReq
		visibleDevices    []int64
		workloadKind      string // "none", "leaseworker", "command", "custom"
		specAccels        []leaseworker.AcceleratorSpec
		allowCustomRun    bool
		wantPrepareErr    error // expected via PrepareScopeWithWorkload / RunManaged (or PrepareScope if none)
		wantVerifyOnlyErr error // expected via direct VerifyControls(ctx, grant, workload)
	}

	cases := []testCase{
		{
			name:              "unpinned_single_gpu_bare_prepare",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}},
			visibleDevices:    nil,
			workloadKind:      "none",
			wantPrepareErr:    ErrUnsupportedEnforcement,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "unpinned_single_gpu_leaseworker",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}},
			visibleDevices:    nil,
			workloadKind:      "leaseworker",
			specAccels:        []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}},
			wantPrepareErr:    ErrUnsupportedEnforcement,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "unpinned_empty_slice_multi_gpu_leaseworker",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-a100", Count: 2}},
			visibleDevices:    []int64{},
			workloadKind:      "leaseworker",
			specAccels:        []leaseworker.AcceleratorSpec{{Model: "nvidia-a100", Count: 2}},
			wantPrepareErr:    ErrUnsupportedEnforcement,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "unpinned_wildcard_vram_gpu_command",
			grantAccels:       []contract.AcceleratorReq{{Model: "", Count: 1, MinVRAMMiB: 16384}},
			visibleDevices:    nil,
			workloadKind:      "command",
			wantPrepareErr:    ErrUnsupportedEnforcement,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "mapped_single_gpu_leaseworker_never_trusts_env",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}},
			visibleDevices:    []int64{0},
			workloadKind:      "leaseworker",
			specAccels:        []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}},
			wantPrepareErr:    ErrUnsupportedEnforcement,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name: "mapped_heterogeneous_multi_gpu_leaseworker",
			grantAccels: []contract.AcceleratorReq{
				{Model: "nvidia-a100", Count: 1},
				{Model: "nvidia-l4", Count: 1},
			},
			visibleDevices: []int64{0, 1},
			workloadKind:   "leaseworker",
			specAccels: []leaseworker.AcceleratorSpec{
				{Model: "nvidia-a100", Count: 1},
				{Model: "nvidia-l4", Count: 1},
			},
			wantPrepareErr:    ErrUnsupportedEnforcement,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "mapped_single_gpu_command",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}},
			visibleDevices:    []int64{0},
			workloadKind:      "command",
			wantPrepareErr:    ErrUnsupportedEnforcement,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "mapped_gpu_custom_run_rejected_even_when_allow_custom_run_true",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}},
			visibleDevices:    []int64{0},
			workloadKind:      "custom",
			allowCustomRun:    true,
			wantPrepareErr:    ErrUnsupportedEnforcement,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "inconsistent_visible_devices_without_granted_accel_bare_prepare",
			grantAccels:       nil,
			visibleDevices:    []int64{0},
			workloadKind:      "none",
			wantPrepareErr:    ErrUnsupportedEnforcement,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "inconsistent_visible_devices_without_granted_accel_leaseworker",
			grantAccels:       nil,
			visibleDevices:    []int64{0},
			workloadKind:      "leaseworker",
			specAccels:        nil,
			wantPrepareErr:    ErrWorkloadLimitExceeded,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "inconsistent_visible_devices_without_granted_accel_command",
			grantAccels:       nil,
			visibleDevices:    []int64{0},
			workloadKind:      "command",
			wantPrepareErr:    ErrWorkloadLimitExceeded,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "inconsistent_visible_devices_count_mismatch",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}},
			visibleDevices:    []int64{0, 1},
			workloadKind:      "leaseworker",
			specAccels:        []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}},
			wantPrepareErr:    ErrWorkloadLimitExceeded,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "inconsistent_visible_devices_duplicate",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 2}},
			visibleDevices:    []int64{0, 0},
			workloadKind:      "leaseworker",
			specAccels:        []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 2}},
			wantPrepareErr:    ErrWorkloadLimitExceeded,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "inconsistent_visible_devices_negative",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}},
			visibleDevices:    []int64{-1},
			workloadKind:      "leaseworker",
			specAccels:        []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}},
			wantPrepareErr:    ErrWorkloadLimitExceeded,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "inconsistent_cpu_workload_under_unpinned_gpu_grant",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}},
			visibleDevices:    nil,
			workloadKind:      "leaseworker",
			specAccels:        nil,
			wantPrepareErr:    ErrUnsupportedEnforcement,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "inconsistent_cpu_workload_under_mapped_gpu_grant",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}},
			visibleDevices:    []int64{0},
			workloadKind:      "leaseworker",
			specAccels:        nil,
			wantPrepareErr:    ErrWorkloadLimitExceeded,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "inconsistent_gpu_workload_under_cpu_grant",
			grantAccels:       nil,
			visibleDevices:    nil,
			workloadKind:      "leaseworker",
			specAccels:        []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}},
			wantPrepareErr:    ErrWorkloadLimitExceeded,
			wantVerifyOnlyErr: ErrWorkloadLimitExceeded,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g, clk := fixtureGrant(t, contract.EnforcementCgroupV2SystemdBwrap)
			g.GrantedVector.Accelerators = tc.grantAccels
			g.VisibleDevices = tc.visibleDevices

			inst, ops := newInstrumentedLinuxOps(t, tc.allowCustomRun)
			backend, err := NewLinuxSystemdBackend(clk, ops)
			if err != nil {
				t.Fatalf("NewLinuxSystemdBackend: %v", err)
			}
			sup, err := NewSupervisor(Config{
				Backend:           backend,
				Clock:             clk,
				InitialOwnerEpoch: 1,
			})
			if err != nil {
				t.Fatalf("NewSupervisor: %v", err)
			}

			var (
				workload   WorkloadPayload
				customRuns int
			)
			switch tc.workloadKind {
			case "leaseworker":
				spec := leaseSpecWithAccels(t, g, tc.specAccels)
				workload = WorkloadPayload{
					LeaseWorker: &LeaseWorkerPayload{Spec: spec, Workspace: spec.Workspace},
				}
			case "command":
				workload = WorkloadPayload{
					Command: &CommandPayload{
						Workspace: t.TempDir(),
						Command:   []string{"/usr/bin/true"},
						Timeout:   30 * time.Second,
					},
				}
			case "custom":
				workload = WorkloadPayload{
					CustomRun: func(_ context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (ExecutionOutcome, error) {
						customRuns++
						return ExecutionOutcome{}, nil
					},
				}
			}

			// 1. Direct VerifyControls check must reject pre-execution with 0 Probe/RunWithGrant calls.
			var wlPtr *WorkloadPayload
			if !workload.isEmpty() {
				wlCopy := workload
				wlPtr = &wlCopy
			}
			verifyErr := backend.VerifyControls(ctx, g, wlPtr)
			if !errors.Is(verifyErr, tc.wantVerifyOnlyErr) || !errors.Is(verifyErr, contract.ErrInvalidGrant) {
				t.Fatalf("VerifyControls: got err=%v, want %v (and contract.ErrInvalidGrant)", verifyErr, tc.wantVerifyOnlyErr)
			}

			// 2. Supervisor RunManaged (PrepareScope / PrepareScopeWithWorkload) must reject pre-execution.
			res, runErr := sup.RunManaged(ctx, ManagedRunRequest{
				Grant:    g,
				Workload: workload,
			})
			if !errors.Is(runErr, tc.wantPrepareErr) || !errors.Is(runErr, contract.ErrInvalidGrant) {
				t.Fatalf("RunManaged: got err=%v, want %v (and contract.ErrInvalidGrant)", runErr, tc.wantPrepareErr)
			}
			if res.Authorization != nil || res.Launch.Started || res.TerminalReceipt != nil {
				t.Fatalf("expected unstarted pre-execution rejection, got res=%+v", res)
			}

			// 3. Zero RunWithGrant calls, zero Probe calls, zero CustomRun calls, zero LaunchCount.
			probeCalls, runCalls := inst.counts()
			if probeCalls != 0 || runCalls != 0 || customRuns != 0 || sup.LaunchCount(g.Key) != 0 {
				t.Fatalf("expected 0 side effects before launch, got probe=%d run=%d custom=%d launchCount=%d",
					probeCalls, runCalls, customRuns, sup.LaunchCount(g.Key))
			}

			// 4. Zero scope leak in Supervisor or OS fixture.
			listed, err := sup.EnumerateScopes(ctx, g.Key.Authority.PoolID)
			if err != nil {
				t.Fatalf("EnumerateScopes: %v", err)
			}
			if len(listed) != 0 {
				t.Fatalf("expected 0 registered or live scopes after rejection, got %+v", listed)
			}
			insp, err := sup.InspectScope(ctx, g.ScopeName)
			if err != nil {
				t.Fatalf("InspectScope: %v", err)
			}
			if insp.Active || insp.RemainingProcs != 0 || insp.OwnerKnown {
				t.Fatalf("expected inactive unknown scope after rejection, got %+v", insp)
			}
		})
	}
}

func TestLinuxSystemdBackend_DirectExecuteDefenseInDepth(t *testing.T) {
	ctx := context.Background()

	type directCase struct {
		name           string
		mutateScope    func(t *testing.T, scope *contract.PreparedScope, auth *contract.StartAuthorization) WorkloadPayload
		allowCustomRun bool
		wantErr        error
	}

	cases := []directCase{
		{
			name: "unpinned_gpu_grant_direct_execute",
			mutateScope: func(t *testing.T, scope *contract.PreparedScope, _ *contract.StartAuthorization) WorkloadPayload {
				scope.Grant.GrantedVector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}}
				scope.Grant.VisibleDevices = nil
				scope.VerifiedLimits = scope.Grant.GrantedVector.Clone()
				spec := leaseSpecWithAccels(t, scope.Grant, []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}})
				return WorkloadPayload{LeaseWorker: &LeaseWorkerPayload{Spec: spec, Workspace: spec.Workspace}}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
		{
			name: "mapped_gpu_grant_direct_execute",
			mutateScope: func(t *testing.T, scope *contract.PreparedScope, _ *contract.StartAuthorization) WorkloadPayload {
				scope.Grant.GrantedVector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}}
				scope.Grant.VisibleDevices = []int64{0}
				scope.VerifiedLimits = scope.Grant.GrantedVector.Clone()
				spec := leaseSpecWithAccels(t, scope.Grant, []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}})
				return WorkloadPayload{LeaseWorker: &LeaseWorkerPayload{Spec: spec, Workspace: spec.Workspace}}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
		{
			name: "inconsistent_visible_devices_only_direct_execute",
			mutateScope: func(t *testing.T, scope *contract.PreparedScope, _ *contract.StartAuthorization) WorkloadPayload {
				scope.Grant.VisibleDevices = []int64{0}
				spec := validLeaseSpec(t, scope.Grant)
				return WorkloadPayload{LeaseWorker: &LeaseWorkerPayload{Spec: spec, Workspace: spec.Workspace}}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
		{
			name: "inconsistent_verified_limits_accelerators_direct_execute",
			mutateScope: func(t *testing.T, scope *contract.PreparedScope, _ *contract.StartAuthorization) WorkloadPayload {
				scope.VerifiedLimits.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}}
				spec := validLeaseSpec(t, scope.Grant)
				return WorkloadPayload{LeaseWorker: &LeaseWorkerPayload{Spec: spec, Workspace: spec.Workspace}}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
		{
			name: "inconsistent_auth_grant_accelerators_direct_execute",
			mutateScope: func(t *testing.T, scope *contract.PreparedScope, auth *contract.StartAuthorization) WorkloadPayload {
				auth.Grant = scope.Grant
				auth.Grant.GrantedVector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}}
				spec := validLeaseSpec(t, scope.Grant)
				return WorkloadPayload{LeaseWorker: &LeaseWorkerPayload{Spec: spec, Workspace: spec.Workspace}}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
		{
			name: "inconsistent_spec_accelerators_on_cpu_grant_direct_execute",
			mutateScope: func(t *testing.T, scope *contract.PreparedScope, _ *contract.StartAuthorization) WorkloadPayload {
				spec := leaseSpecWithAccels(t, scope.Grant, []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}})
				return WorkloadPayload{LeaseWorker: &LeaseWorkerPayload{Spec: spec, Workspace: spec.Workspace}}
			},
			wantErr: ErrWorkloadLimitExceeded,
		},
		{
			name: "mapped_gpu_command_direct_execute",
			mutateScope: func(t *testing.T, scope *contract.PreparedScope, _ *contract.StartAuthorization) WorkloadPayload {
				scope.Grant.GrantedVector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}}
				scope.Grant.VisibleDevices = []int64{0}
				return WorkloadPayload{
					Command: &CommandPayload{
						Workspace: t.TempDir(),
						Command:   []string{"/usr/bin/true"},
						Timeout:   30 * time.Second,
					},
				}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
		{
			name:           "gpu_grant_custom_run_direct_execute_even_when_allow_custom_run_true",
			allowCustomRun: true,
			mutateScope: func(_ *testing.T, scope *contract.PreparedScope, _ *contract.StartAuthorization) WorkloadPayload {
				scope.Grant.GrantedVector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}}
				scope.Grant.VisibleDevices = []int64{0}
				return WorkloadPayload{}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g, clk := fixtureGrant(t, contract.EnforcementCgroupV2SystemdBwrap)
			inst, ops := newInstrumentedLinuxOps(t, tc.allowCustomRun)
			backend, err := NewLinuxSystemdBackend(clk, ops)
			if err != nil {
				t.Fatalf("NewLinuxSystemdBackend: %v", err)
			}

			scope := contract.PreparedScope{
				ScopeName:       g.ScopeName,
				PoolID:          g.Key.Authority.PoolID,
				PoolIncarnation: g.Key.Authority.PoolIncarnation,
				BootID:          g.BootID,
				EnforcementMode: g.EnforcementMode,
				VerifiedLimits:  g.GrantedVector.Clone(),
				Grant:           g,
			}
			auth := contract.StartAuthorization{
				Authorized: true,
				Nonce:      "direct-exec-nonce-1",
				Grant:      g,
			}
			workload := tc.mutateScope(t, &scope, &auth)

			customRuns := 0
			if workload.isEmpty() && tc.allowCustomRun {
				workload = WorkloadPayload{
					CustomRun: func(_ context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (ExecutionOutcome, error) {
						customRuns++
						return ExecutionOutcome{}, nil
					},
				}
			}

			_, execErr := backend.Execute(ctx, scope, auth, workload)
			if !errors.Is(execErr, tc.wantErr) || !errors.Is(execErr, contract.ErrInvalidGrant) {
				t.Fatalf("Execute: got err=%v, want %v (and contract.ErrInvalidGrant)", execErr, tc.wantErr)
			}
			probeCalls, runCalls := inst.counts()
			if probeCalls != 0 || runCalls != 0 || customRuns != 0 {
				t.Fatalf("expected 0 RunWithGrant/CustomRun calls on direct Execute rejection, got probe=%d run=%d custom=%d",
					probeCalls, runCalls, customRuns)
			}
		})
	}
}

func TestLinuxSystemdBackend_StrictGPURefusalLeavesNoScopeOrCapacityLeak(t *testing.T) {
	ctx := context.Background()

	variants := []struct {
		name           string
		visibleDevices []int64
		lostCloseAck   bool
	}{
		{name: "unpinned_gpu_settled_cleanly", visibleDevices: nil, lostCloseAck: false},
		{name: "mapped_gpu_settled_cleanly", visibleDevices: []int64{0}, lostCloseAck: false},
		{name: "mapped_gpu_lost_close_ack_replays_cleanly", visibleDevices: []int64{0}, lostCloseAck: true},
	}

	for _, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			gpuGrant, clk := fixtureGrant(t, contract.EnforcementCgroupV2SystemdBwrap)
			gpuGrant.GrantedVector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}}
			gpuGrant.VisibleDevices = v.visibleDevices

			poolEnvelope := gpuGrant.GrantedVector.Clone()
			owner := newInMemoryPoolOwner(clk, gpuGrant.Key.Authority.PoolID, poolEnvelope, contract.EnforcementCgroupV2SystemdBwrap)
			if err := owner.SeedHeldGrant(gpuGrant); err != nil {
				t.Fatalf("SeedHeldGrant: %v", err)
			}

			inst, ops := newInstrumentedLinuxOps(t, false)
			backend, err := NewLinuxSystemdBackend(clk, ops)
			if err != nil {
				t.Fatalf("NewLinuxSystemdBackend: %v", err)
			}
			sup, err := NewSupervisor(Config{
				Owner:              owner,
				Backend:            backend,
				Clock:              clk,
				InitialOwnerEpoch:  1,
				CloseRetryAttempts: 1,
				CloseRetryBackoff:  time.Millisecond,
			})
			if err != nil {
				t.Fatalf("NewSupervisor: %v", err)
			}

			gpuSpec := leaseSpecWithAccels(t, gpuGrant, []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}})
			managed, runErr := sup.RunManaged(ctx, ManagedRunRequest{
				Grant: gpuGrant,
				Workload: WorkloadPayload{
					LeaseWorker: &LeaseWorkerPayload{Spec: gpuSpec, Workspace: gpuSpec.Workspace},
				},
			})
			if !errors.Is(runErr, ErrUnsupportedEnforcement) || !errors.Is(runErr, contract.ErrInvalidGrant) {
				t.Fatalf("expected ErrUnsupportedEnforcement for GPU grant, got %v", runErr)
			}
			if managed.Authorization != nil || managed.Launch.Started || managed.TerminalReceipt != nil {
				t.Fatalf("expected pre-start rejection without authorization or launch, got %+v", managed)
			}
			if owner.authorizeCalls != 0 {
				t.Fatalf("expected 0 AuthorizeStart calls on pre-execution rejection, got %d", owner.authorizeCalls)
			}
			probeCalls, runCalls := inst.counts()
			if probeCalls != 0 || runCalls != 0 || sup.LaunchCount(gpuGrant.Key) != 0 {
				t.Fatalf("expected 0 probes/runs/launches, got probe=%d run=%d launch=%d", probeCalls, runCalls, sup.LaunchCount(gpuGrant.Key))
			}

			// Settle the rejected held grant just as admission.runLeaseWorker does:
			// seal gate -> SealAndDrain -> CloseHold (including lost-ack replay).
			_, wasStarted, err := sup.Gate().CancelOrSeal(ctx, gpuGrant.Key, contract.TerminationNoStart)
			if err != nil || wasStarted {
				t.Fatalf("CancelOrSeal: wasStarted=%v err=%v", wasStarted, err)
			}
			ps := contract.PreparedScope{
				ScopeName:       gpuGrant.ScopeName,
				PoolID:          gpuGrant.Key.Authority.PoolID,
				PoolIncarnation: gpuGrant.Key.Authority.PoolIncarnation,
				BootID:          gpuGrant.BootID,
				EnforcementMode: gpuGrant.EnforcementMode,
				VerifiedLimits:  gpuGrant.GrantedVector.Clone(),
				Grant:           gpuGrant,
			}
			ev, drainErr := sup.SealAndDrain(ctx, ps, contract.TerminationNoStart)
			if drainErr != nil || !ev.ProvesSafeReuse() {
				t.Fatalf("SealAndDrain rejected unstarted GPU hold: ev=%+v err=%v", ev, drainErr)
			}
			if !strings.HasPrefix(ev.VerificationMethod, "never_started_gate_sealed:") {
				t.Fatalf("expected never_started_gate_sealed evidence method, got %q", ev.VerificationMethod)
			}

			closeReq := contract.CloseHoldRequest{
				Caller:            contract.CallerSupervisor,
				Key:               gpuGrant.Key,
				OwnerEpoch:        gpuGrant.OwnerEpoch,
				ReservationID:     gpuGrant.ReservationID,
				FenceToken:        gpuGrant.FenceToken,
				TerminationReason: contract.TerminationNoStart,
				Disposition:       contract.ReasonNoChange,
				Usage:             contract.ObservedResourceUsage{Known: false},
				ScopeEvidence:     &ev,
			}
			if v.lostCloseAck {
				owner.mu.Lock()
				owner.failCloseLeft = 1
				owner.failCloseAfterOK = true
				owner.mu.Unlock()
				if _, firstErr := sup.CompletePendingClose(ctx, closeReq); !errors.Is(firstErr, contract.ErrOwnerUnavailable) {
					t.Fatalf("expected simulated lost CloseHold ack error, got %v", firstErr)
				}
			}
			rcpt, closeErr := sup.CompletePendingClose(ctx, closeReq)
			if closeErr != nil {
				t.Fatalf("CompletePendingClose: %v", closeErr)
			}
			if rcpt.FinalState != contract.ExecClosed || rcpt.TerminationReason != contract.TerminationNoStart {
				t.Fatalf("expected ExecClosed/TerminationNoStart receipt, got %+v", rcpt)
			}

			// Verify 0 remaining holds in PoolOwner and 0 leaked scopes in Supervisor.
			snap, err := owner.Status(ctx)
			if err != nil {
				t.Fatalf("owner.Status: %v", err)
			}
			if snap.HeldCount != 0 || snap.StartingCount != 0 || snap.RunningCount != 0 || snap.DrainingCount != 0 || snap.QuarantinedCount != 0 {
				t.Fatalf("expected zero active or quarantined holds after settlement, got %+v", snap)
			}
			listed, err := sup.EnumerateScopes(ctx, gpuGrant.Key.Authority.PoolID)
			if err != nil {
				t.Fatalf("EnumerateScopes: %v", err)
			}
			if len(listed) != 0 {
				t.Fatalf("expected 0 scopes after settlement, got %+v", listed)
			}

			// Follow-up CPU-only grant on the same pool & supervisor executes cleanly!
			cpuGrant := gpuGrant
			cpuGrant.Key.InvocationID = "inv-cpu-followup"
			cpuGrant.ReservationID = "res-cpu-followup"
			cpuGrant.FenceToken = gpuGrant.FenceToken + 1
			cpuGrant.ScopeName = "nectere-lease-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.service"
			cpuGrant.GrantedVector.Accelerators = nil
			cpuGrant.VisibleDevices = nil
			if err := owner.SeedHeldGrant(cpuGrant); err != nil {
				t.Fatalf("SeedHeldGrant CPU follow-up: %v", err)
			}
			cpuSpec := validLeaseSpec(t, cpuGrant)
			cpuRes, cpuErr := sup.RunManaged(ctx, ManagedRunRequest{
				Grant: cpuGrant,
				Workload: WorkloadPayload{
					LeaseWorker: &LeaseWorkerPayload{Spec: cpuSpec, Workspace: cpuSpec.Workspace},
				},
			})
			if cpuErr != nil {
				t.Fatalf("CPU-only follow-up RunManaged failed: %v", cpuErr)
			}
			if cpuRes.TerminalReceipt == nil || cpuRes.TerminalReceipt.FinalState != contract.ExecClosed {
				t.Fatalf("expected closed CPU follow-up receipt, got %+v", cpuRes.TerminalReceipt)
			}
			probeCalls, runCalls = inst.counts()
			if probeCalls != 1 || runCalls != 1 {
				t.Fatalf("expected exactly 1 probe and 1 run (CPU follow-up only), got probe=%d run=%d", probeCalls, runCalls)
			}
			if got := inst.lastGrant(); got.Unit != cpuGrant.ScopeName || got.VisibleDevices != nil {
				t.Fatalf("expected CPU RuntimeGrant with nil VisibleDevices, got %+v", got)
			}
		})
	}
}

func TestLinuxSystemdBackend_CPUOnlyAndFakeReplayPreserved(t *testing.T) {
	ctx := context.Background()

	t.Run("cpu_only_leaseworker_succeeds_with_nil_visible_devices", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementCgroupV2SystemdBwrap)
		g.VisibleDevices = []int64{} // empty non-nil slice on CPU-only grant still normalizes to nil
		owner := newInMemoryPoolOwner(clk, g.Key.Authority.PoolID, g.GrantedVector, contract.EnforcementCgroupV2SystemdBwrap)
		_ = owner.SeedHeldGrant(g)
		inst, ops := newInstrumentedLinuxOps(t, false)
		backend, err := NewLinuxSystemdBackend(clk, ops)
		if err != nil {
			t.Fatalf("NewLinuxSystemdBackend: %v", err)
		}
		sup, err := NewSupervisor(Config{Owner: owner, Backend: backend, Clock: clk, InitialOwnerEpoch: 1})
		if err != nil {
			t.Fatalf("NewSupervisor: %v", err)
		}
		spec := validLeaseSpec(t, g)
		res, runErr := sup.RunManaged(ctx, ManagedRunRequest{
			Grant: g,
			Workload: WorkloadPayload{
				LeaseWorker: &LeaseWorkerPayload{Spec: spec, Workspace: spec.Workspace},
			},
		})
		if runErr != nil {
			t.Fatalf("CPU-only LeaseWorker RunManaged: %v", runErr)
		}
		if res.Output != "isolated-leaseworker-ok" || res.TerminalReceipt == nil || res.TerminalReceipt.FinalState != contract.ExecClosed {
			t.Fatalf("unexpected CPU-only result: %+v", res)
		}
		probeCalls, runCalls := inst.counts()
		if probeCalls != 1 || runCalls != 1 {
			t.Fatalf("expected 1 probe and 1 run, got probe=%d run=%d", probeCalls, runCalls)
		}
		if got := inst.lastGrant(); got.VisibleDevices != nil {
			t.Fatalf("expected RuntimeGrant.VisibleDevices == nil for CPU-only Linux launch, got %#v", got.VisibleDevices)
		}
	})

	t.Run("cpu_only_command_succeeds_with_nil_visible_devices", func(t *testing.T) {
		g, clk := fixtureGrant(t, contract.EnforcementCgroupV2SystemdBwrap)
		owner := newInMemoryPoolOwner(clk, g.Key.Authority.PoolID, g.GrantedVector, contract.EnforcementCgroupV2SystemdBwrap)
		_ = owner.SeedHeldGrant(g)
		inst, ops := newInstrumentedLinuxOps(t, false)
		backend, err := NewLinuxSystemdBackend(clk, ops)
		if err != nil {
			t.Fatalf("NewLinuxSystemdBackend: %v", err)
		}
		sup, err := NewSupervisor(Config{Owner: owner, Backend: backend, Clock: clk, InitialOwnerEpoch: 1})
		if err != nil {
			t.Fatalf("NewSupervisor: %v", err)
		}
		res, runErr := sup.RunManaged(ctx, ManagedRunRequest{
			Grant: g,
			Workload: WorkloadPayload{
				Command: &CommandPayload{
					Workspace: t.TempDir(),
					Command:   []string{"/usr/bin/true"},
					Timeout:   30 * time.Second,
				},
			},
		})
		if runErr != nil {
			t.Fatalf("CPU-only Command RunManaged: %v", runErr)
		}
		if res.TerminalReceipt == nil || res.TerminalReceipt.FinalState != contract.ExecClosed {
			t.Fatalf("expected closed CPU-only command receipt, got %+v", res.TerminalReceipt)
		}
		probeCalls, runCalls := inst.counts()
		if probeCalls != 1 || runCalls != 1 {
			t.Fatalf("expected 1 probe and 1 run, got probe=%d run=%d", probeCalls, runCalls)
		}
		if got := inst.lastGrant(); got.VisibleDevices != nil {
			t.Fatalf("expected RuntimeGrant.VisibleDevices == nil, got %#v", got.VisibleDevices)
		}
	})

	t.Run("test_double_backend_preserves_logical_gpu_replay", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			devs []int64
		}{
			{name: "unpinned_logical_gpu", devs: nil},
			{name: "mapped_logical_gpu", devs: []int64{0}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				g, clk := fixtureGrant(t, contract.EnforcementTestDouble)
				g.GrantedVector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}}
				g.VisibleDevices = tc.devs
				owner := newInMemoryPoolOwner(clk, g.Key.Authority.PoolID, g.GrantedVector, contract.EnforcementTestDouble)
				_ = owner.SeedHeldGrant(g)
				backend := NewTestDoubleBackend(TestDoubleFaults{})
				sup, err := NewSupervisor(Config{Owner: owner, Backend: backend, Clock: clk, InitialOwnerEpoch: 1})
				if err != nil {
					t.Fatalf("NewSupervisor: %v", err)
				}
				res, runErr := sup.RunManaged(ctx, ManagedRunRequest{Grant: g})
				if runErr != nil {
					t.Fatalf("TestDoubleBackend logical GPU replay failed: %v", runErr)
				}
				if !res.Launch.Started || res.TerminalReceipt == nil || res.TerminalReceipt.FinalState != contract.ExecClosed {
					t.Fatalf("expected clean logical GPU replay closure, got %+v", res)
				}
			})
		}
	})
}
