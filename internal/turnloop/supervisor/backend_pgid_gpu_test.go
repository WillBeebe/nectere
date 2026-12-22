//go:build unix

package supervisor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func pgidFixtureGrant(t *testing.T, mode contract.EnforcementMode) (contract.ComputeGrant, *contract.FakeClock) {
	t.Helper()
	g, clk := fixtureGrant(t, mode)
	if mode == contract.EnforcementProcessGroupBounded {
		g.ScopeName = "pgid-gpu-test-scope-01"
	}
	return g, clk
}

func pgidLeaseSpecWithMarker(t *testing.T, grant contract.ComputeGrant, accels []leaseworker.AcceleratorSpec, markerPath string) leaseworker.Spec {
	t.Helper()
	ws := t.TempDir()
	cmd := []string{"/bin/sh", "-c", "exit 0"}
	if markerPath != "" {
		cmd = []string{"/bin/sh", "-c", "touch \"$1\"", "sh", markerPath}
	}
	return leaseworker.Spec{
		Workspace:      ws,
		Command:        cmd,
		MemoryBytes:    grant.GrantedVector.MemoryMiB * 1024 * 1024,
		CPUPercent:     int(grant.GrantedVector.CPUMilli / 10),
		TimeoutSeconds: 60,
		Accelerators:   accels,
	}
}

func assertMarkerNotInvoked(t *testing.T, markerPath string) {
	t.Helper()
	if markerPath == "" {
		return
	}
	_, err := os.Stat(markerPath)
	if !os.IsNotExist(err) {
		t.Fatalf("expected rejected workload process NOT to run (marker %q stat err=%v)", markerPath, err)
	}
}

func TestProcessGroupBackend_RejectsAcceleratorsPreExecution(t *testing.T) {
	ctx := context.Background()

	type testCase struct {
		name              string
		grantAccels       []contract.AcceleratorReq
		visibleDevices    []int64
		workloadKind      string // "none", "leaseworker", "command", "custom"
		specAccels        []leaseworker.AcceleratorSpec
		wantPrepareErr    error
		wantVerifyOnlyErr error
	}

	cases := []testCase{
		{
			name:              "unpinned_single_gpu_missing_ids_bare_prepare",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}},
			visibleDevices:    nil,
			workloadKind:      "none",
			wantPrepareErr:    ErrUnsupportedEnforcement,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "unpinned_single_gpu_missing_ids_leaseworker",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}},
			visibleDevices:    nil,
			workloadKind:      "leaseworker",
			specAccels:        []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}},
			wantPrepareErr:    ErrUnsupportedEnforcement,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "unpinned_empty_slice_multi_gpu_missing_ids_leaseworker",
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
			name:              "unpinned_gpu_custom_run",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}},
			visibleDevices:    nil,
			workloadKind:      "custom",
			wantPrepareErr:    ErrUnsupportedEnforcement,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "mapped_single_gpu_leaseworker_never_launches_or_sets_env",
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
			name:              "mapped_gpu_custom_run",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}},
			visibleDevices:    []int64{0},
			workloadKind:      "custom",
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
			name:              "inconsistent_visible_devices_without_granted_accel_custom",
			grantAccels:       nil,
			visibleDevices:    []int64{0},
			workloadKind:      "custom",
			wantPrepareErr:    ErrUnsupportedEnforcement,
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
			name:              "duplicate_visible_devices_leaseworker",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 2}},
			visibleDevices:    []int64{0, 0},
			workloadKind:      "leaseworker",
			specAccels:        []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 2}},
			wantPrepareErr:    ErrWorkloadLimitExceeded,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "duplicate_visible_devices_custom_run",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 2}},
			visibleDevices:    []int64{0, 0},
			workloadKind:      "custom",
			wantPrepareErr:    ErrUnsupportedEnforcement,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "negative_visible_device_id_leaseworker",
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
		{
			name:              "inconsistent_spec_exceeds_granted_gpu_count",
			grantAccels:       []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}},
			visibleDevices:    []int64{0},
			workloadKind:      "leaseworker",
			specAccels:        []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 2}},
			wantPrepareErr:    ErrWorkloadLimitExceeded,
			wantVerifyOnlyErr: ErrUnsupportedEnforcement,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g, clk := pgidFixtureGrant(t, contract.EnforcementProcessGroupBounded)
			g.GrantedVector.Accelerators = tc.grantAccels
			g.VisibleDevices = tc.visibleDevices

			backend, err := NewProcessGroupBackend(clk, runtime.GOOS, true)
			if err != nil {
				t.Fatalf("NewProcessGroupBackend: %v", err)
			}
			owner := newInMemoryPoolOwner(clk, g.Key.Authority.PoolID, g.GrantedVector, contract.EnforcementProcessGroupBounded)
			if err := owner.SeedHeldGrant(g); err != nil {
				t.Fatalf("SeedHeldGrant: %v", err)
			}
			sup, err := NewSupervisor(Config{
				Owner:             owner,
				Backend:           backend,
				Clock:             clk,
				AllowPGIDFallback: true,
				InitialOwnerEpoch: 1,
			})
			if err != nil {
				t.Fatalf("NewSupervisor: %v", err)
			}

			var (
				workload   WorkloadPayload
				markerPath string
				customRuns atomic.Int64
			)
			switch tc.workloadKind {
			case "leaseworker":
				markerPath = filepath.Join(t.TempDir(), "lw-invoked.marker")
				spec := pgidLeaseSpecWithMarker(t, g, tc.specAccels, markerPath)
				workload = WorkloadPayload{
					LeaseWorker: &LeaseWorkerPayload{Spec: spec, Workspace: spec.Workspace},
				}
			case "command":
				markerPath = filepath.Join(t.TempDir(), "cmd-invoked.marker")
				workload = WorkloadPayload{
					Command: &CommandPayload{
						Workspace: t.TempDir(),
						Command:   []string{"/bin/sh", "-c", "touch \"$1\"", "sh", markerPath},
						Timeout:   30 * time.Second,
					},
				}
			case "custom":
				workload = WorkloadPayload{
					CustomRun: func(_ context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (ExecutionOutcome, error) {
						customRuns.Add(1)
						return ExecutionOutcome{}, nil
					},
				}
			}

			var wlPtr *WorkloadPayload
			if !workload.isEmpty() {
				wlCopy := workload
				wlPtr = &wlCopy
			}
			verifyErr := backend.VerifyControls(ctx, g, wlPtr)
			if !errors.Is(verifyErr, tc.wantVerifyOnlyErr) || !errors.Is(verifyErr, contract.ErrInvalidGrant) {
				t.Fatalf("VerifyControls: got err=%v, want %v (and contract.ErrInvalidGrant)", verifyErr, tc.wantVerifyOnlyErr)
			}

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
			if owner.authorizeCalls != 0 || customRuns.Load() != 0 || sup.LaunchCount(g.Key) != 0 {
				t.Fatalf("expected 0 side effects before launch, got authorize=%d custom=%d launchCount=%d",
					owner.authorizeCalls, customRuns.Load(), sup.LaunchCount(g.Key))
			}
			assertMarkerNotInvoked(t, markerPath)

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

func TestProcessGroupBackend_DirectExecuteDefenseInDepth(t *testing.T) {
	ctx := context.Background()

	type directCase struct {
		name              string
		allowPGIDFallback bool
		mutateScope       func(t *testing.T, scope *contract.PreparedScope, auth *contract.StartAuthorization, markerPath string) WorkloadPayload
		isCustom          bool
		wantErr           error
	}

	cases := []directCase{
		{
			name:              "unpinned_gpu_grant_command_direct_execute",
			allowPGIDFallback: true,
			mutateScope: func(t *testing.T, scope *contract.PreparedScope, _ *contract.StartAuthorization, markerPath string) WorkloadPayload {
				scope.Grant.GrantedVector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}}
				scope.Grant.VisibleDevices = nil
				scope.VerifiedLimits = scope.Grant.GrantedVector.Clone()
				return WorkloadPayload{
					Command: &CommandPayload{
						Workspace: t.TempDir(),
						Command:   []string{"/bin/sh", "-c", "touch \"$1\"", "sh", markerPath},
						Timeout:   30 * time.Second,
					},
				}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "mapped_gpu_grant_leaseworker_direct_execute",
			allowPGIDFallback: true,
			mutateScope: func(t *testing.T, scope *contract.PreparedScope, _ *contract.StartAuthorization, markerPath string) WorkloadPayload {
				scope.Grant.GrantedVector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}}
				scope.Grant.VisibleDevices = []int64{0}
				scope.VerifiedLimits = scope.Grant.GrantedVector.Clone()
				spec := pgidLeaseSpecWithMarker(t, scope.Grant, []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}}, markerPath)
				return WorkloadPayload{LeaseWorker: &LeaseWorkerPayload{Spec: spec, Workspace: spec.Workspace}}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "duplicate_visible_devices_custom_run_direct_execute",
			allowPGIDFallback: true,
			isCustom:          true,
			mutateScope: func(_ *testing.T, scope *contract.PreparedScope, _ *contract.StartAuthorization, _ string) WorkloadPayload {
				scope.Grant.GrantedVector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 2}}
				scope.Grant.VisibleDevices = []int64{0, 0}
				return WorkloadPayload{}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "inconsistent_visible_devices_only_command_direct_execute",
			allowPGIDFallback: true,
			mutateScope: func(t *testing.T, scope *contract.PreparedScope, _ *contract.StartAuthorization, markerPath string) WorkloadPayload {
				scope.Grant.VisibleDevices = []int64{0}
				return WorkloadPayload{
					Command: &CommandPayload{
						Workspace: t.TempDir(),
						Command:   []string{"/bin/sh", "-c", "touch \"$1\"", "sh", markerPath},
						Timeout:   30 * time.Second,
					},
				}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "inconsistent_verified_limits_accelerators_direct_execute",
			allowPGIDFallback: true,
			mutateScope: func(t *testing.T, scope *contract.PreparedScope, _ *contract.StartAuthorization, markerPath string) WorkloadPayload {
				scope.VerifiedLimits.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}}
				spec := pgidLeaseSpecWithMarker(t, scope.Grant, nil, markerPath)
				return WorkloadPayload{LeaseWorker: &LeaseWorkerPayload{Spec: spec, Workspace: spec.Workspace}}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "inconsistent_auth_grant_accelerators_direct_execute",
			allowPGIDFallback: true,
			mutateScope: func(t *testing.T, scope *contract.PreparedScope, auth *contract.StartAuthorization, markerPath string) WorkloadPayload {
				auth.Grant = scope.Grant
				auth.Grant.GrantedVector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}}
				spec := pgidLeaseSpecWithMarker(t, scope.Grant, nil, markerPath)
				return WorkloadPayload{LeaseWorker: &LeaseWorkerPayload{Spec: spec, Workspace: spec.Workspace}}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "inconsistent_auth_visible_devices_custom_run_direct_execute",
			allowPGIDFallback: true,
			isCustom:          true,
			mutateScope: func(_ *testing.T, scope *contract.PreparedScope, auth *contract.StartAuthorization, _ string) WorkloadPayload {
				auth.Grant = scope.Grant
				auth.Grant.VisibleDevices = []int64{0}
				return WorkloadPayload{}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "inconsistent_spec_accelerators_on_cpu_grant_direct_execute",
			allowPGIDFallback: true,
			mutateScope: func(t *testing.T, scope *contract.PreparedScope, _ *contract.StartAuthorization, markerPath string) WorkloadPayload {
				spec := pgidLeaseSpecWithMarker(t, scope.Grant, []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}}, markerPath)
				return WorkloadPayload{LeaseWorker: &LeaseWorkerPayload{Spec: spec, Workspace: spec.Workspace}}
			},
			wantErr: ErrWorkloadLimitExceeded,
		},
		{
			name:              "gpu_grant_custom_run_direct_execute",
			allowPGIDFallback: true,
			isCustom:          true,
			mutateScope: func(_ *testing.T, scope *contract.PreparedScope, _ *contract.StartAuthorization, _ string) WorkloadPayload {
				scope.Grant.GrantedVector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}}
				scope.Grant.VisibleDevices = []int64{0}
				return WorkloadPayload{}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "mismatched_scope_enforcement_mode_direct_execute",
			allowPGIDFallback: true,
			isCustom:          true,
			mutateScope: func(_ *testing.T, scope *contract.PreparedScope, _ *contract.StartAuthorization, _ string) WorkloadPayload {
				scope.EnforcementMode = contract.EnforcementCgroupV2SystemdBwrap
				return WorkloadPayload{}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
		{
			name:              "unopted_struct_literal_fails_closed_even_for_cpu_only",
			allowPGIDFallback: false,
			isCustom:          true,
			mutateScope: func(_ *testing.T, _ *contract.PreparedScope, _ *contract.StartAuthorization, _ string) WorkloadPayload {
				return WorkloadPayload{}
			},
			wantErr: ErrUnsupportedEnforcement,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g, clk := pgidFixtureGrant(t, contract.EnforcementProcessGroupBounded)
			backend := &ProcessGroupBackend{
				hostOS:            runtime.GOOS,
				allowPGIDFallback: tc.allowPGIDFallback,
				clock:             clk,
				scopes:            make(map[string]int),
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
				Nonce:      "pgid-direct-exec-nonce",
				Grant:      g,
			}

			markerPath := filepath.Join(t.TempDir(), "direct-exec.marker")
			workload := tc.mutateScope(t, &scope, &auth, markerPath)

			var customRuns atomic.Int64
			if tc.isCustom {
				workload = WorkloadPayload{
					CustomRun: func(_ context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (ExecutionOutcome, error) {
						customRuns.Add(1)
						return ExecutionOutcome{}, nil
					},
				}
			}

			_, execErr := backend.Execute(ctx, scope, auth, workload)
			if !errors.Is(execErr, tc.wantErr) || !errors.Is(execErr, contract.ErrInvalidGrant) {
				t.Fatalf("Execute: got err=%v, want %v (and contract.ErrInvalidGrant)", execErr, tc.wantErr)
			}
			if customRuns.Load() != 0 {
				t.Fatalf("expected 0 CustomRun callbacks on direct Execute rejection, got %d", customRuns.Load())
			}
			assertMarkerNotInvoked(t, markerPath)
		})
	}
}

func TestProcessGroupBackend_NeverStrictProductionAndCPUOnlyOptIn(t *testing.T) {
	ctx := context.Background()

	t.Run("strict_production_rejects_pgid_backend_and_supervisor_fallback", func(t *testing.T) {
		g, clk := pgidFixtureGrant(t, contract.EnforcementProcessGroupBounded)

		for _, hostOS := range []string{"linux", "darwin", runtime.GOOS} {
			if _, err := NewProcessGroupBackend(clk, hostOS, false); !errors.Is(err, ErrUnsupportedEnforcement) || !errors.Is(err, contract.ErrInvalidGrant) {
				t.Fatalf("NewProcessGroupBackend(%q, allow=false): got %v, want ErrUnsupportedEnforcement", hostOS, err)
			}
			if err := contract.CheckEnforcementAllowed(contract.EnforcementProcessGroupBounded, hostOS, false); !errors.Is(err, contract.ErrInvalidGrant) {
				t.Fatalf("CheckEnforcementAllowed(%q, allow=false): got %v, want ErrInvalidGrant", hostOS, err)
			}
		}

		// Even with an opted-in ProcessGroupBackend, a strict Supervisor (AllowPGIDFallback=false)
		// must fail closed before launching anything.
		optInBackend, err := NewProcessGroupBackend(clk, runtime.GOOS, true)
		if err != nil {
			t.Fatalf("NewProcessGroupBackend: %v", err)
		}
		strictSup, err := NewSupervisor(Config{
			Backend:           optInBackend,
			Clock:             clk,
			HostOS:            runtime.GOOS,
			AllowPGIDFallback: false,
			InitialOwnerEpoch: 1,
		})
		if err != nil {
			t.Fatalf("NewSupervisor: %v", err)
		}

		markerPath := filepath.Join(t.TempDir(), "strict-pgid.marker")
		res, runErr := strictSup.RunManaged(ctx, ManagedRunRequest{
			Grant: g,
			Workload: WorkloadPayload{
				Command: &CommandPayload{
					Workspace: t.TempDir(),
					Command:   []string{"/bin/sh", "-c", "touch \"$1\"", "sh", markerPath},
					Timeout:   30 * time.Second,
				},
			},
		})
		if !errors.Is(runErr, ErrUnsupportedEnforcement) || !errors.Is(runErr, contract.ErrInvalidGrant) {
			t.Fatalf("strict Supervisor PGID RunManaged: got %v, want ErrUnsupportedEnforcement", runErr)
		}
		if res.Launch.Started || strictSup.LaunchCount(g.Key) != 0 {
			t.Fatalf("expected 0 launches on strict Supervisor PGID rejection, got %+v", res)
		}
		assertMarkerNotInvoked(t, markerPath)

		// ProcessGroupBackend also refuses strict Linux systemd grants.
		strictGrant, _ := fixtureGrant(t, contract.EnforcementCgroupV2SystemdBwrap)
		if vErr := optInBackend.VerifyControls(ctx, strictGrant, nil); !errors.Is(vErr, ErrUnsupportedEnforcement) {
			t.Fatalf("ProcessGroupBackend VerifyControls on strict mode grant: got %v, want ErrUnsupportedEnforcement", vErr)
		}
	})

	t.Run("cpu_only_opt_in_regression_and_no_env_device_injection", func(t *testing.T) {
		t.Setenv("CUDA_VISIBLE_DEVICES", "ambient-unchanged")

		g, clk := pgidFixtureGrant(t, contract.EnforcementProcessGroupBounded)
		g.VisibleDevices = []int64{} // empty non-nil slice on CPU-only grant stays permitted
		owner := newInMemoryPoolOwner(clk, g.Key.Authority.PoolID, g.GrantedVector, contract.EnforcementProcessGroupBounded)
		if err := owner.SeedHeldGrant(g); err != nil {
			t.Fatalf("SeedHeldGrant: %v", err)
		}
		backend, err := NewProcessGroupBackend(clk, runtime.GOOS, true)
		if err != nil {
			t.Fatalf("NewProcessGroupBackend: %v", err)
		}
		sup, err := NewSupervisor(Config{
			Owner:             owner,
			Backend:           backend,
			Clock:             clk,
			AllowPGIDFallback: true,
			InitialOwnerEpoch: 1,
		})
		if err != nil {
			t.Fatalf("NewSupervisor: %v", err)
		}

		// 1. CPU-only Command executes and observes untouched ambient env (no CUDA_VISIBLE_DEVICES injection).
		res, runErr := sup.RunManaged(ctx, ManagedRunRequest{
			Grant: g,
			Workload: WorkloadPayload{
				Command: &CommandPayload{
					Workspace: t.TempDir(),
					Command:   []string{"/bin/sh", "-c", "printf 'cuda=%s' \"$CUDA_VISIBLE_DEVICES\""},
					Timeout:   30 * time.Second,
				},
			},
		})
		if runErr != nil {
			t.Fatalf("CPU-only PGID Command RunManaged failed: %v", runErr)
		}
		if res.TerminalReceipt == nil || res.TerminalReceipt.FinalState != contract.ExecClosed {
			t.Fatalf("expected ExecClosed receipt, got %+v", res.TerminalReceipt)
		}
		if got := strings.TrimSpace(res.Output); got != "cuda=ambient-unchanged" {
			t.Fatalf("expected untouched CUDA_VISIBLE_DEVICES without env device injection, got %q", got)
		}
		if !strings.HasPrefix(res.TerminalReceipt.ExecutionReceiptRef, "sha256:") {
			t.Fatalf("expected sha256 receipt digest, got %q", res.TerminalReceipt.ExecutionReceiptRef)
		}

		// 2. CPU-only CustomRun executes when explicitly opted into PGID fallback.
		gCustom := g
		gCustom.Key.InvocationID = "inv-pgid-custom-cpu"
		gCustom.ReservationID = "res-pgid-custom-cpu"
		gCustom.FenceToken = g.FenceToken + 1
		gCustom.ScopeName = "pgid-gpu-test-scope-02"
		if err := owner.SeedHeldGrant(gCustom); err != nil {
			t.Fatalf("SeedHeldGrant custom: %v", err)
		}
		var customCalls atomic.Int64
		resCustom, err := sup.RunManaged(ctx, ManagedRunRequest{
			Grant: gCustom,
			Workload: WorkloadPayload{
				CustomRun: func(_ context.Context, _ contract.PreparedScope, _ contract.StartAuthorization) (ExecutionOutcome, error) {
					customCalls.Add(1)
					return ExecutionOutcome{Output: "cpu-custom-ok"}, nil
				},
			},
		})
		if err != nil {
			t.Fatalf("CPU-only PGID CustomRun failed: %v", err)
		}
		if customCalls.Load() != 1 || resCustom.Output != "cpu-custom-ok" {
			t.Fatalf("expected 1 CPU-only CustomRun call, got calls=%d res=%+v", customCalls.Load(), resCustom)
		}

		// 3. Settling a rejected GPU hold leaves zero capacity/scope leaks and allows CPU-only follow-up.
		gGPU := g
		gGPU.Key.InvocationID = "inv-pgid-gpu-refused"
		gGPU.ReservationID = "res-pgid-gpu-refused"
		gGPU.FenceToken = gCustom.FenceToken + 1
		gGPU.ScopeName = "pgid-gpu-test-scope-03"
		gGPU.GrantedVector.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}}
		gGPU.VisibleDevices = []int64{0}
		if err := owner.SeedHeldGrant(gGPU); err != nil {
			t.Fatalf("SeedHeldGrant GPU: %v", err)
		}
		gpuSpec := pgidLeaseSpecWithMarker(t, gGPU, []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}}, filepath.Join(t.TempDir(), "should-not-run"))
		_, gpuErr := sup.RunManaged(ctx, ManagedRunRequest{
			Grant: gGPU,
			Workload: WorkloadPayload{
				LeaseWorker: &LeaseWorkerPayload{Spec: gpuSpec, Workspace: gpuSpec.Workspace},
			},
		})
		if !errors.Is(gpuErr, ErrUnsupportedEnforcement) {
			t.Fatalf("expected ErrUnsupportedEnforcement on PGID GPU hold, got %v", gpuErr)
		}
		_, wasStarted, err := sup.Gate().CancelOrSeal(ctx, gGPU.Key, contract.TerminationNoStart)
		if err != nil || wasStarted {
			t.Fatalf("CancelOrSeal: wasStarted=%v err=%v", wasStarted, err)
		}
		ev, drainErr := sup.SealAndDrain(ctx, contract.PreparedScope{
			ScopeName:       gGPU.ScopeName,
			PoolID:          gGPU.Key.Authority.PoolID,
			PoolIncarnation: gGPU.Key.Authority.PoolIncarnation,
			BootID:          gGPU.BootID,
			EnforcementMode: gGPU.EnforcementMode,
			Grant:           gGPU,
		}, contract.TerminationNoStart)
		if drainErr != nil || !ev.ProvesSafeReuse() {
			t.Fatalf("SealAndDrain: ev=%+v err=%v", ev, drainErr)
		}
		if _, err := sup.CompletePendingClose(ctx, contract.CloseHoldRequest{
			Caller:            contract.CallerSupervisor,
			Key:               gGPU.Key,
			OwnerEpoch:        gGPU.OwnerEpoch,
			ReservationID:     gGPU.ReservationID,
			FenceToken:        gGPU.FenceToken,
			TerminationReason: contract.TerminationNoStart,
			Disposition:       contract.ReasonNoChange,
			Usage:             contract.ObservedResourceUsage{Known: false},
			ScopeEvidence:     &ev,
		}); err != nil {
			t.Fatalf("CompletePendingClose: %v", err)
		}

		// CPU-only LeaseWorker follow-up runs cleanly on the same opted-in supervisor.
		gCPU := g
		gCPU.Key.InvocationID = "inv-pgid-cpu-followup"
		gCPU.ReservationID = "res-pgid-cpu-followup"
		gCPU.FenceToken = gGPU.FenceToken + 1
		gCPU.ScopeName = "pgid-gpu-test-scope-04"
		if err := owner.SeedHeldGrant(gCPU); err != nil {
			t.Fatalf("SeedHeldGrant CPU follow-up: %v", err)
		}
		cpuSpec := pgidLeaseSpecWithMarker(t, gCPU, nil, "")
		resFollowup, err := sup.RunManaged(ctx, ManagedRunRequest{
			Grant: gCPU,
			Workload: WorkloadPayload{
				LeaseWorker: &LeaseWorkerPayload{Spec: cpuSpec, Workspace: cpuSpec.Workspace},
			},
		})
		if err != nil || resFollowup.TerminalReceipt == nil || resFollowup.TerminalReceipt.FinalState != contract.ExecClosed {
			t.Fatalf("CPU-only LeaseWorker follow-up failed: res=%+v err=%v", resFollowup, err)
		}

		snap, err := owner.Status(ctx)
		if err != nil {
			t.Fatalf("owner.Status: %v", err)
		}
		if snap.HeldCount != 0 || snap.RunningCount != 0 || snap.QuarantinedCount != 0 {
			t.Fatalf("expected 0 leaked holds, got %+v", snap)
		}
	})
}
