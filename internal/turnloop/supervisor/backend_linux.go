//go:build linux

package supervisor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	defaultCgroupRoot     = "/sys/fs/cgroup"
	defaultSystemdRunBin  = "/usr/bin/systemd-run"
	defaultSystemctlBin   = "/usr/bin/systemctl"
	defaultBwrapBin       = "/usr/bin/bwrap"
	linuxVerifyMethodName = "cgroup_v2_systemd_bwrap"
)

// LinuxSystemdOps holds injectable OS hooks for LinuxSystemdBackend so all
// control-failure, cgroup occupancy, orphan enumeration, and teardown paths can
// be tested deterministically in isolated fixtures without starting live host
// systemd services.
type LinuxSystemdOps struct {
	HostOS            string
	CgroupRoot        string
	GetEUID           func() int
	VerifyBinaries    func() error
	VerifyCgroupV2    func() error
	UserCgroupSubtree func(ctx context.Context) (string, error)
	Probe             func(ctx context.Context, spec leaseworker.Spec) error
	RunWithGrant      func(ctx context.Context, spec leaseworker.Spec, workspace string, deadline time.Time, grant leaseworker.RuntimeGrant) (string, error)
	StopUnit          func(ctx context.Context, unit string) error
	ShowUnit          func(ctx context.Context, unit string) (string, error)
	ListUnits         func(ctx context.Context) ([]string, error)
	// AllowCustomRun permits WorkloadPayload.CustomRun in isolated unit tests.
	// Production Linux configs leave this false so only validated leaseworker
	// or bounded command specs can execute.
	AllowCustomRun bool
}

// DefaultLinuxSystemdOps returns production Linux operations wired directly to
// internal/leaseworker, /usr/bin/systemctl, /usr/bin/systemd-run, /usr/bin/bwrap,
// and /sys/fs/cgroup (cgroup v2).
func DefaultLinuxSystemdOps() LinuxSystemdOps {
	runSystemctl := func(ctx context.Context, args ...string) (string, error) {
		cmd := exec.CommandContext(ctx, defaultSystemctlBin, append([]string{"--user"}, args...)...)
		var out, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &stderr
		if err := cmd.Run(); err != nil {
			msg := strings.TrimSpace(stderr.String())
			if msg != "" {
				return out.String(), fmt.Errorf("systemctl %s: %w (%s)", strings.Join(args, " "), err, msg)
			}
			return out.String(), fmt.Errorf("systemctl %s: %w", strings.Join(args, " "), err)
		}
		return out.String(), nil
	}

	return LinuxSystemdOps{
		HostOS:     runtime.GOOS,
		CgroupRoot: defaultCgroupRoot,
		GetEUID:    os.Geteuid,
		VerifyBinaries: func() error {
			for _, bin := range []string{defaultSystemdRunBin, defaultSystemctlBin, defaultBwrapBin} {
				info, err := os.Stat(bin)
				if err != nil {
					return fmt.Errorf("required Linux confinement binary %q unavailable: %w", bin, err)
				}
				if !info.Mode().IsRegular() || info.Mode()&0o111 == 0 {
					return fmt.Errorf("required Linux confinement binary %q is not executable", bin)
				}
			}
			return nil
		},
		VerifyCgroupV2: func() error {
			var fsStat unix.Statfs_t
			if err := unix.Statfs(defaultCgroupRoot, &fsStat); err != nil {
				return fmt.Errorf("stat cgroup v2 root %s: %w", defaultCgroupRoot, err)
			}
			if fsStat.Type != unix.CGROUP2_SUPER_MAGIC {
				return fmt.Errorf("%s is not a mounted cgroup v2 filesystem", defaultCgroupRoot)
			}
			return nil
		},
		UserCgroupSubtree: func(ctx context.Context) (string, error) {
			return resolveLinuxUserCgroupSubtree(ctx, defaultCgroupRoot, runSystemctl)
		},
		Probe:        leaseworker.Probe,
		RunWithGrant: leaseworker.RunWithGrant,
		StopUnit:     leaseworker.StopUnit,
		ShowUnit: func(ctx context.Context, unit string) (string, error) {
			return runSystemctl(ctx, "show", "--no-pager",
				"--property=LoadState,ActiveState,SubState,ControlGroup,MainPID,ExecMainPID", unit)
		},
		ListUnits: func(ctx context.Context) ([]string, error) {
			out, err := runSystemctl(ctx, "list-units", "--type=service", "--all",
				"--no-legend", "--no-pager", leaseUnitPrefix+"*"+leaseUnitSuffix)
			if err != nil {
				return nil, err
			}
			var units []string
			for _, raw := range strings.Split(out, "\n") {
				fields := strings.Fields(strings.TrimSpace(raw))
				if len(fields) == 0 {
					continue
				}
				// systemctl may prefix failed units with a bullet marker.
				name := fields[0]
				if leaseworker.ValidateUnit(name) != nil && len(fields) > 1 {
					name = fields[1]
				}
				if leaseworker.ValidateUnit(name) == nil {
					units = append(units, name)
				}
			}
			return units, nil
		},
	}
}

// LinuxSystemdBackend enforces Revision 5 managed workloads on Linux using
// cgroup v2 + systemd transient user services + bubblewrap via internal/leaseworker.
type LinuxSystemdBackend struct {
	ops   LinuxSystemdOps
	clock contract.Clock
}

// NewLinuxSystemdBackend constructs a Linux cgroup v2 / systemd / bwrap backend.
// Missing fields in ops are filled from DefaultLinuxSystemdOps unless explicitly
// overridden.
func NewLinuxSystemdBackend(clock contract.Clock, ops *LinuxSystemdOps) (*LinuxSystemdBackend, error) {
	if clock == nil {
		return nil, fmt.Errorf("%w: LinuxSystemdBackend requires non-nil contract.Clock", contract.ErrInvalidGrant)
	}
	eff := DefaultLinuxSystemdOps()
	if ops != nil {
		if ops.HostOS != "" {
			eff.HostOS = ops.HostOS
		}
		if ops.CgroupRoot != "" {
			eff.CgroupRoot = ops.CgroupRoot
		}
		if ops.GetEUID != nil {
			eff.GetEUID = ops.GetEUID
		}
		if ops.VerifyBinaries != nil {
			eff.VerifyBinaries = ops.VerifyBinaries
		}
		if ops.VerifyCgroupV2 != nil {
			eff.VerifyCgroupV2 = ops.VerifyCgroupV2
		}
		if ops.UserCgroupSubtree != nil {
			eff.UserCgroupSubtree = ops.UserCgroupSubtree
		}
		if ops.Probe != nil {
			eff.Probe = ops.Probe
		}
		if ops.RunWithGrant != nil {
			eff.RunWithGrant = ops.RunWithGrant
		}
		if ops.StopUnit != nil {
			eff.StopUnit = ops.StopUnit
		}
		if ops.ShowUnit != nil {
			eff.ShowUnit = ops.ShowUnit
		}
		if ops.ListUnits != nil {
			eff.ListUnits = ops.ListUnits
		}
		eff.AllowCustomRun = ops.AllowCustomRun
	}
	return &LinuxSystemdBackend{ops: eff, clock: clock}, nil
}

func (b *LinuxSystemdBackend) Mode() contract.EnforcementMode {
	return contract.EnforcementCgroupV2SystemdBwrap
}

func (b *LinuxSystemdBackend) HostOS() string {
	return b.ops.HostOS
}

// VerifyControls fails closed if the host OS, privilege level, confinement
// binaries, cgroup v2 mount/controllers, scope name, unsupported accelerator
// isolation, or workload limits fail validation.
func (b *LinuxSystemdBackend) VerifyControls(ctx context.Context, grant contract.ComputeGrant, workload *WorkloadPayload) error {
	if err := contract.CheckEnforcementAllowed(grant.EnforcementMode, b.ops.HostOS, false); err != nil {
		return fmt.Errorf("%w: %v", ErrUnsupportedEnforcement, err)
	}
	if grant.EnforcementMode != contract.EnforcementCgroupV2SystemdBwrap {
		return fmt.Errorf("%w: LinuxSystemdBackend requires %s, got %s", ErrUnsupportedEnforcement, contract.EnforcementCgroupV2SystemdBwrap, grant.EnforcementMode)
	}
	if err := ValidateScopeName(grant.EnforcementMode, grant.ScopeName); err != nil {
		return err
	}
	if err := rejectUnsupportedLinuxAccelerators(grant, nil, nil); err != nil {
		return err
	}
	if b.ops.GetEUID() == 0 {
		return fmt.Errorf("%w: lease worker enforcement refuses root (euid 0)", ErrUnsupportedEnforcement)
	}
	if err := b.ops.VerifyBinaries(); err != nil {
		return fmt.Errorf("%w: %v", ErrUnsupportedEnforcement, err)
	}
	if err := b.ops.VerifyCgroupV2(); err != nil {
		return fmt.Errorf("%w: %v", ErrUnsupportedEnforcement, err)
	}
	subtree, err := b.validatedUserSubtree(ctx)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrUnsupportedEnforcement, err)
	}
	if err := verifyRequiredCgroupControllers(subtree); err != nil {
		return fmt.Errorf("%w: %v", ErrUnsupportedEnforcement, err)
	}
	if workload != nil {
		if err := ValidateWorkloadAgainstGrant(*workload, grant); err != nil {
			return err
		}
		if err := rejectUnsupportedLinuxAccelerators(grant, nil, workload); err != nil {
			return err
		}
		if workload.CustomRun != nil && !b.ops.AllowCustomRun {
			return fmt.Errorf("%w: custom unboxed callbacks are forbidden on production Linux systemd+bwrap backend", ErrUnsupportedEnforcement)
		}
		if b.ops.Probe != nil {
			switch {
			case workload.LeaseWorker != nil:
				if err := b.ops.Probe(ctx, workload.LeaseWorker.Spec); err != nil {
					return fmt.Errorf("%w: leaseworker probe failed: %v", ErrUnsupportedEnforcement, err)
				}
			case workload.Command != nil:
				spec, err := SpecFromCommandAndGrant(*workload.Command, grant)
				if err != nil {
					return err
				}
				if len(spec.Accelerators) > 0 {
					return fmt.Errorf("%w: Linux %s backend has no GPU device passthrough or enforceable accelerator device isolation (derived spec_accelerators=%d)",
						ErrUnsupportedEnforcement, contract.EnforcementCgroupV2SystemdBwrap, len(spec.Accelerators))
				}
				if err := b.ops.Probe(ctx, spec); err != nil {
					return fmt.Errorf("%w: leaseworker probe failed: %v", ErrUnsupportedEnforcement, err)
				}
			}
		}
	}
	return nil
}

// Execute launches the validated CPU-only workload inside the pre-allocated
// systemd unit using leaseworker.RunWithGrant with strict deadline clamping.
// Accelerator grants and VisibleDevices are rejected fail-closed before launch
// because internal/leaseworker mounts minimal tmpfs /dev with no GPU device
// passthrough and CUDA_VISIBLE_DEVICES alone is not enforceable isolation.
func (b *LinuxSystemdBackend) Execute(ctx context.Context, scope contract.PreparedScope, auth contract.StartAuthorization, workload WorkloadPayload) (ExecutionOutcome, error) {
	if err := ValidateScopeName(contract.EnforcementCgroupV2SystemdBwrap, scope.ScopeName); err != nil {
		return ExecutionOutcome{}, err
	}
	if scope.EnforcementMode != "" && scope.EnforcementMode != contract.EnforcementCgroupV2SystemdBwrap {
		return ExecutionOutcome{}, fmt.Errorf("%w: LinuxSystemdBackend requires %s, got %s", ErrUnsupportedEnforcement, contract.EnforcementCgroupV2SystemdBwrap, scope.EnforcementMode)
	}
	if err := rejectUnsupportedLinuxAccelerators(scope.Grant, &scope.VerifiedLimits, nil); err != nil {
		return ExecutionOutcome{}, err
	}
	if err := rejectUnsupportedLinuxAccelerators(auth.Grant, nil, nil); err != nil {
		return ExecutionOutcome{}, err
	}
	if err := ValidateWorkloadAgainstGrant(workload, scope.Grant); err != nil {
		return ExecutionOutcome{}, err
	}
	if err := rejectUnsupportedLinuxAccelerators(scope.Grant, &scope.VerifiedLimits, &workload); err != nil {
		return ExecutionOutcome{}, err
	}
	if workload.CustomRun != nil {
		if !b.ops.AllowCustomRun {
			return ExecutionOutcome{}, fmt.Errorf("%w: custom unboxed callbacks are forbidden on Linux systemd+bwrap backend", ErrUnsupportedEnforcement)
		}
		return workload.CustomRun(ctx, scope, auth)
	}

	var (
		spec      leaseworker.Spec
		workspace string
		err       error
	)
	switch {
	case workload.LeaseWorker != nil:
		spec = workload.LeaseWorker.Spec
		workspace = workload.LeaseWorker.Workspace
	case workload.Command != nil:
		spec, err = SpecFromCommandAndGrant(*workload.Command, scope.Grant)
		if err != nil {
			return ExecutionOutcome{}, err
		}
		workspace = spec.Workspace
	default:
		return ExecutionOutcome{}, fmt.Errorf("%w: missing executable workload payload", contract.ErrInvalidGrant)
	}
	if len(spec.Accelerators) > 0 {
		return ExecutionOutcome{}, fmt.Errorf("%w: Linux %s backend has no GPU device passthrough or enforceable accelerator device isolation (spec_accelerators=%d)",
			ErrUnsupportedEnforcement, contract.EnforcementCgroupV2SystemdBwrap, len(spec.Accelerators))
	}

	deadline, err := effectiveHardDeadline(ctx, scope.Grant, b.clock)
	if err != nil {
		return ExecutionOutcome{}, err
	}

	startWall := b.clock.NowUTC()
	// Intentionally omit VisibleDevices: LinuxSystemdBackend never launches
	// accelerator workloads and never relies on CUDA_VISIBLE_DEVICES env or nil
	// VisibleDevices as proof of device isolation.
	out, runErr := b.ops.RunWithGrant(ctx, spec, workspace, deadline, leaseworker.RuntimeGrant{
		Unit: scope.ScopeName,
	})
	usage := b.ReadUsage(ctx, scope.ScopeName)
	wallDur := b.clock.NowUTC().Sub(startWall)
	if wallDur >= 0 {
		usage.WallDuration = wallDur
	}

	if runErr != nil {
		if diag := boundedRunErrDiagnostic(runErr); diag != "" {
			if strings.TrimSpace(out) == "" {
				out = diag
			} else if !strings.Contains(out, strings.TrimSpace(diag)) {
				if !strings.HasSuffix(out, "\n") {
					out += "\n"
				}
				out += diag
			}
		}
	}

	res := ExecutionOutcome{
		Usage:               usage,
		Output:              out,
		ExecutionReceiptRef: executionReceiptDigest(scope.ScopeName, auth.Nonce, out),
	}
	if runErr != nil {
		res.ExitCode = exitCodeFromErr(runErr)
		return res, runErr
	}
	return res, nil
}

// rejectUnsupportedLinuxAccelerators fails closed whenever a grant, prepared
// scope, or workload specifies accelerators or VisibleDevices on
// LinuxSystemdBackend. internal/leaseworker mounts a minimal tmpfs /dev without
// GPU device passthrough and only sets CUDA_VISIBLE_DEVICES as an environment
// variable, so neither populated nor nil VisibleDevices provides enforceable
// accelerator device isolation.
func rejectUnsupportedLinuxAccelerators(grant contract.ComputeGrant, verifiedLimits *contract.ResourceVector, workload *WorkloadPayload) error {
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
		"%w: Linux %s backend has no GPU device passthrough or enforceable accelerator device isolation (%s; CUDA_VISIBLE_DEVICES env or nil visible_devices is not enforceable isolation)",
		ErrUnsupportedEnforcement,
		contract.EnforcementCgroupV2SystemdBwrap,
		strings.Join(reasons, ", "),
	)
}

// Drain stops the transient systemd unit via leaseworker.StopUnit and then
// independently verifies both systemd state and cgroup v2 occupancy.
func (b *LinuxSystemdBackend) Drain(ctx context.Context, scopeName string) (ScopeProbe, error) {
	if err := ValidateScopeName(contract.EnforcementCgroupV2SystemdBwrap, scopeName); err != nil {
		return ScopeProbe{ScopeName: scopeName, Active: true, Verification: linuxVerifyMethodName}, err
	}
	if err := b.ops.VerifyCgroupV2(); err != nil {
		return ScopeProbe{ScopeName: scopeName, Active: true, Verification: linuxVerifyMethodName},
			fmt.Errorf("%w: %v", contract.ErrScopeNotEmpty, err)
	}

	stopErr := b.ops.StopUnit(ctx, scopeName)
	probe, inspErr := b.Inspect(ctx, scopeName)
	if inspErr != nil {
		return ScopeProbe{
			ScopeName:    scopeName,
			Active:       true,
			Verification: linuxVerifyMethodName,
		}, fmt.Errorf("%w: post-stop inspection failed: %v (stop=%v)", contract.ErrScopeNotEmpty, inspErr, stopErr)
	}
	if stopErr != nil || probe.Active || probe.RemainingProcs > 0 {
		return probe, fmt.Errorf("%w: scope %q not verified empty (active=%v procs=%d stop=%v)",
			contract.ErrScopeNotEmpty, scopeName, probe.Active, probe.RemainingProcs, stopErr)
	}
	return probe, nil
}

// Inspect checks both systemd unit state and live cgroup v2 occupancy for scopeName.
func (b *LinuxSystemdBackend) Inspect(ctx context.Context, scopeName string) (ScopeProbe, error) {
	if err := ValidateScopeName(contract.EnforcementCgroupV2SystemdBwrap, scopeName); err != nil {
		return ScopeProbe{}, err
	}
	if err := b.ops.VerifyCgroupV2(); err != nil {
		return ScopeProbe{}, fmt.Errorf("%w: %v", ErrUnsupportedEnforcement, err)
	}
	showOut, err := b.ops.ShowUnit(ctx, scopeName)
	if err != nil {
		return ScopeProbe{}, fmt.Errorf("inspect systemd unit %q: %w", scopeName, err)
	}
	st, err := parseLinuxSystemdShow(showOut)
	if err != nil {
		return ScopeProbe{}, fmt.Errorf("parse systemd unit %q: %w", scopeName, err)
	}

	subtree, err := b.validatedUserSubtree(ctx)
	if err != nil {
		return ScopeProbe{}, err
	}
	dirs, err := findUnitCgroupDirs(b.ops.CgroupRoot, subtree, scopeName, st.ControlGroup)
	if err != nil {
		return ScopeProbe{}, err
	}

	populated, procs, err := inspectCgroupDirs(dirs)
	if err != nil {
		return ScopeProbe{}, err
	}
	if populated && procs == 0 {
		// Kernel reports populated=1 (e.g. descendant sub-cgroup or transient
		// process) while top-level cgroup.procs read empty; fail closed as >=1.
		procs = 1
	}

	inactive := isSystemdUnitInactive(st)
	active := !inactive || procs > 0
	digest := digestLinuxInspection(scopeName, st, populated, procs)
	return ScopeProbe{
		ScopeName:      scopeName,
		Active:         active,
		RemainingProcs: procs,
		Verification:   linuxVerifyMethodName,
		EvidenceDigest: digest,
	}, nil
}

// Enumerate discovers all active, failed, or cgroup-populated nectere-lease-*
// units from BOTH systemd and the user cgroup v2 subtree so orphaned scopes are
// caught even if systemd unloaded the unit metadata.
func (b *LinuxSystemdBackend) Enumerate(ctx context.Context) ([]ScopeProbe, error) {
	if err := b.ops.VerifyCgroupV2(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnsupportedEnforcement, err)
	}
	subtree, err := b.validatedUserSubtree(ctx)
	if err != nil {
		return nil, err
	}

	seen := make(map[string]struct{})
	if b.ops.ListUnits != nil {
		units, err := b.ops.ListUnits(ctx)
		if err != nil {
			return nil, fmt.Errorf("enumerate systemd lease units: %w", err)
		}
		for _, u := range units {
			if leaseworker.ValidateUnit(u) == nil {
				seen[u] = struct{}{}
			}
		}
	}

	cgroupUnits, err := walkUnitCgroupNames(subtree)
	if err != nil {
		return nil, err
	}
	for _, u := range cgroupUnits {
		seen[u] = struct{}{}
	}

	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	slices.Sort(names)

	out := make([]ScopeProbe, 0, len(names))
	for _, name := range names {
		probe, err := b.Inspect(ctx, name)
		if err != nil {
			return nil, err
		}
		if probe.Active || probe.RemainingProcs > 0 {
			out = append(out, probe)
		}
	}
	return out, nil
}

// ReadUsage attempts to read cgroup v2 cpu.stat (usage_usec) and memory.peak
// from scopeName's cgroup directory. Returns Known=false when unavailable.
func (b *LinuxSystemdBackend) ReadUsage(ctx context.Context, scopeName string) contract.ObservedResourceUsage {
	if leaseworker.ValidateUnit(scopeName) != nil {
		return contract.ObservedResourceUsage{Known: false}
	}
	subtree, err := b.validatedUserSubtree(ctx)
	if err != nil {
		return contract.ObservedResourceUsage{Known: false}
	}
	dirs, err := findUnitCgroupDirs(b.ops.CgroupRoot, subtree, scopeName, "")
	if err != nil || len(dirs) == 0 {
		return contract.ObservedResourceUsage{Known: false}
	}
	var (
		known         bool
		cpuDur        time.Duration
		peakMemoryMiB int64
	)
	for _, dir := range dirs {
		if raw, err := os.ReadFile(filepath.Join(dir, "cpu.stat")); err == nil {
			if usec, ok := parseCPUStatUsageUsec(string(raw)); ok && usec >= 0 {
				cpuDur += time.Duration(usec) * time.Microsecond
				known = true
			}
		}
		if raw, err := os.ReadFile(filepath.Join(dir, "memory.peak")); err == nil {
			if bytesVal, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64); err == nil && bytesVal >= 0 {
				mib := (bytesVal + (1<<20) - 1) >> 20
				if mib > peakMemoryMiB {
					peakMemoryMiB = mib
				}
				known = true
			}
		}
	}
	if !known {
		return contract.ObservedResourceUsage{Known: false}
	}
	return contract.ObservedResourceUsage{
		Known:         true,
		CPUDuration:   cpuDur,
		PeakMemoryMiB: peakMemoryMiB,
	}
}

func (b *LinuxSystemdBackend) validatedUserSubtree(ctx context.Context) (string, error) {
	if b.ops.UserCgroupSubtree == nil {
		return "", errors.New("missing user cgroup subtree resolver")
	}
	subtree, err := b.ops.UserCgroupSubtree(ctx)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(subtree) == "" {
		return "", errors.New("empty user cgroup subtree")
	}
	subtree = filepath.Clean(subtree)
	info, err := os.Stat(subtree)
	if err != nil {
		return "", fmt.Errorf("user cgroup subtree %q unavailable: %w", subtree, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("user cgroup subtree %q is not a directory", subtree)
	}
	return subtree, nil
}

func verifyRequiredCgroupControllers(subtree string) error {
	raw, err := os.ReadFile(filepath.Join(subtree, "cgroup.controllers"))
	if err != nil {
		return fmt.Errorf("user cgroup subtree %q missing cgroup.controllers: %w", subtree, err)
	}
	have := make(map[string]struct{})
	for _, f := range strings.Fields(string(raw)) {
		have[f] = struct{}{}
	}
	for _, req := range []string{"cpu", "memory", "pids"} {
		if _, ok := have[req]; !ok {
			return fmt.Errorf("user cgroup subtree %q missing required controller %q (have: %s)", subtree, req, strings.TrimSpace(string(raw)))
		}
	}
	return nil
}

func resolveLinuxUserCgroupSubtree(ctx context.Context, cgroupRoot string, runSystemctl func(context.Context, ...string) (string, error)) (string, error) {
	if runSystemctl != nil {
		if out, err := runSystemctl(ctx, "show", "--no-pager", "--property=ControlGroup", "--", "-.slice"); err == nil {
			for _, rawLine := range strings.Split(out, "\n") {
				if cg, ok := strings.CutPrefix(strings.TrimSpace(rawLine), "ControlGroup="); ok && cg != "" {
					clean := path.Clean(cg)
					if path.IsAbs(clean) && !strings.HasPrefix(clean, "/..") && clean != "/" {
						return filepath.Join(cgroupRoot, strings.TrimPrefix(clean, "/")), nil
					}
				}
			}
		}
	}
	uid := os.Geteuid()
	marker := fmt.Sprintf("user@%d.service", uid)
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return "", fmt.Errorf("cannot locate user systemd cgroup subtree: %w", err)
	}
	trimmed := strings.TrimSpace(string(data))
	if strings.ContainsAny(trimmed, "\n\r") {
		return "", errors.New("cannot locate unified cgroup v2 user subtree")
	}
	cgPath, ok := strings.CutPrefix(trimmed, "0::")
	if !ok || !path.IsAbs(cgPath) {
		return "", errors.New("process is not in a unified cgroup v2 hierarchy")
	}
	idx := strings.Index(cgPath, marker)
	if idx < 0 {
		return "", fmt.Errorf("cannot locate %s in /proc/self/cgroup", marker)
	}
	prefix := path.Clean(cgPath[:idx+len(marker)])
	if !path.IsAbs(prefix) || strings.HasPrefix(prefix, "/..") || prefix == "/" {
		return "", fmt.Errorf("invalid user cgroup prefix %q", prefix)
	}
	return filepath.Join(cgroupRoot, strings.TrimPrefix(prefix, "/")), nil
}

type linuxSystemdState struct {
	LoadState    string `json:"load_state"`
	ActiveState  string `json:"active_state"`
	SubState     string `json:"sub_state"`
	ControlGroup string `json:"control_group"`
	MainPID      string `json:"main_pid"`
	ExecMainPID  string `json:"exec_main_pid"`
}

func parseLinuxSystemdShow(out string) (linuxSystemdState, error) {
	var st linuxSystemdState
	for _, rawLine := range strings.Split(out, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		switch k {
		case "LoadState":
			st.LoadState = v
		case "ActiveState":
			st.ActiveState = v
		case "SubState":
			st.SubState = v
		case "ControlGroup":
			st.ControlGroup = v
		case "MainPID":
			st.MainPID = v
		case "ExecMainPID":
			st.ExecMainPID = v
		}
	}
	if st.LoadState == "" && st.ActiveState == "" {
		return linuxSystemdState{}, errors.New("missing LoadState and ActiveState from systemctl show output")
	}
	return st, nil
}

func isSystemdUnitInactive(st linuxSystemdState) bool {
	if st.LoadState == "not-found" {
		return true
	}
	if st.ActiveState != "inactive" && st.ActiveState != "failed" {
		return false
	}
	if st.MainPID != "" && st.MainPID != "0" {
		return false
	}
	return true
}

func findUnitCgroupDirs(cgroupRoot, subtree, unit, controlGroup string) ([]string, error) {
	seen := make(map[string]bool)
	var candidates []string
	add := func(dir string) {
		clean := filepath.Clean(dir)
		if !seen[clean] {
			seen[clean] = true
			candidates = append(candidates, clean)
		}
	}
	if controlGroup != "" {
		cleanCG := path.Clean(controlGroup)
		if !path.IsAbs(cleanCG) || strings.HasPrefix(cleanCG, "/..") || cleanCG == "/" {
			return nil, fmt.Errorf("invalid systemd ControlGroup %q", controlGroup)
		}
		add(filepath.Join(cgroupRoot, strings.TrimPrefix(cleanCG, "/")))
	}
	walkErr := filepath.WalkDir(subtree, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if p != subtree && errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() && d.Name() == unit {
			add(p)
		}
		return nil
	})
	if walkErr != nil {
		return nil, walkErr
	}
	return candidates, nil
}

func walkUnitCgroupNames(subtree string) ([]string, error) {
	var names []string
	walkErr := filepath.WalkDir(subtree, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if p != subtree && errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() && leaseworker.ValidateUnit(d.Name()) == nil {
			names = append(names, d.Name())
		}
		return nil
	})
	if walkErr != nil {
		return nil, walkErr
	}
	return names, nil
}

func inspectCgroupDirs(dirs []string) (populated bool, totalProcs int, err error) {
	pids := make(map[string]struct{})
	for _, dir := range dirs {
		events, errEvents := os.ReadFile(filepath.Join(dir, "cgroup.events"))
		procs, errProcs := os.ReadFile(filepath.Join(dir, "cgroup.procs"))
		if errors.Is(errEvents, os.ErrNotExist) && errors.Is(errProcs, os.ErrNotExist) {
			_, statErr := os.Stat(dir)
			if errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			if statErr != nil {
				return false, 0, fmt.Errorf("stat unit cgroup dir %q: %w", dir, statErr)
			}
			return false, 0, fmt.Errorf("unit cgroup dir %q exists without cgroup.events or cgroup.procs", dir)
		}
		if errEvents != nil {
			if errors.Is(errEvents, os.ErrNotExist) {
				populated = true
				continue
			}
			return false, 0, errEvents
		}
		if errProcs != nil {
			if errors.Is(errProcs, os.ErrNotExist) {
				populated = true
				continue
			}
			return false, 0, errProcs
		}
		evPop, ok := parseCgroupPopulated(string(events))
		if !ok {
			return false, 0, fmt.Errorf("unit cgroup %q cgroup.events missing populated field", dir)
		}
		if evPop {
			populated = true
		}
		for _, pid := range strings.Fields(string(procs)) {
			pids[pid] = struct{}{}
		}
		// Also walk nested descendant cgroups inside dir for surviving PIDs.
		subErr := filepath.WalkDir(dir, func(p string, d fs.DirEntry, wErr error) error {
			if wErr != nil {
				if p != dir && errors.Is(wErr, os.ErrNotExist) {
					return nil
				}
				return wErr
			}
			if p == dir || !d.IsDir() {
				return nil
			}
			subProcs, rErr := os.ReadFile(filepath.Join(p, "cgroup.procs"))
			if rErr != nil {
				if errors.Is(rErr, os.ErrNotExist) {
					return nil
				}
				return rErr
			}
			for _, pid := range strings.Fields(string(subProcs)) {
				pids[pid] = struct{}{}
				populated = true
			}
			return nil
		})
		if subErr != nil {
			return false, 0, subErr
		}
	}
	if len(pids) > 0 {
		populated = true
	}
	return populated, len(pids), nil
}

func parseCgroupPopulated(events string) (populated bool, found bool) {
	for _, raw := range strings.Split(events, "\n") {
		fields := strings.Fields(strings.TrimSpace(raw))
		if len(fields) == 2 && fields[0] == "populated" {
			return fields[1] != "0", true
		}
	}
	return false, false
}

func parseCPUStatUsageUsec(raw string) (int64, bool) {
	for _, line := range strings.Split(raw, "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) == 2 && fields[0] == "usage_usec" {
			v, err := strconv.ParseInt(fields[1], 10, 64)
			if err == nil {
				return v, true
			}
		}
	}
	return 0, false
}

func digestLinuxInspection(scopeName string, st linuxSystemdState, populated bool, procs int) string {
	payload := struct {
		ScopeName string            `json:"scope_name"`
		Systemd   linuxSystemdState `json:"systemd"`
		Populated bool              `json:"populated"`
		Procs     int               `json:"procs"`
	}{
		ScopeName: scopeName,
		Systemd:   st,
		Populated: populated,
		Procs:     procs,
	}
	b, _ := json.Marshal(payload)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func effectiveHardDeadline(ctx context.Context, grant contract.ComputeGrant, clock contract.Clock) (time.Time, error) {
	nowUTC := clock.NowUTC()
	bootElapsed := clock.BootElapsed()
	if clock.BootID() != grant.BootID {
		return time.Time{}, fmt.Errorf("%w: boot_id mismatch", contract.ErrRebootInvalidated)
	}
	if bootElapsed < 0 {
		return time.Time{}, fmt.Errorf("%w: negative boot elapsed", contract.ErrClockJumpDetected)
	}
	bootRemaining := grant.StopByBoot - bootElapsed
	if bootRemaining <= 0 || !nowUTC.Before(grant.StopByUTC) {
		return time.Time{}, fmt.Errorf("%w: grant stop window already elapsed", contract.ErrStaleAuthority)
	}
	deadline := grant.StopByUTC
	bootCapUTC := nowUTC.Add(bootRemaining)
	if bootCapUTC.Before(deadline) {
		deadline = bootCapUTC
	}
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	return deadline, nil
}

func exitCodeFromErr(err error) int {
	if err == nil {
		return 0
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode()
	}
	return 1
}

func boundedRunErrDiagnostic(err error) string {
	if err == nil {
		return ""
	}
	s := strings.TrimSpace(err.Error())
	if s == "" {
		return ""
	}
	const maxDiagBytes = 4096
	if len(s) > maxDiagBytes {
		raw := []byte(s[:maxDiagBytes])
		for i := max(0, len(raw)-utf8.UTFMax+1); i < len(raw); i++ {
			if utf8.RuneStart(raw[i]) && !utf8.FullRune(raw[i:]) {
				raw = raw[:i]
				break
			}
		}
		s = string(raw) + "..."
	}
	return s + "\n"
}

func executionReceiptDigest(scopeName, nonce, output string) string {
	h := sha256.New()
	h.Write([]byte("nectere/exec-receipt/v1\x00"))
	h.Write([]byte(scopeName))
	h.Write([]byte{0})
	h.Write([]byte(nonce))
	h.Write([]byte{0})
	h.Write([]byte(output))
	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}
