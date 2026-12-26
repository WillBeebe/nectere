package supervisor

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// ValidateWorkloadAgainstGrant checks that workload has exactly one target and
// never widens CPU, memory, accelerator, or visible-device bounds beyond grant.
func ValidateWorkloadAgainstGrant(workload WorkloadPayload, grant contract.ComputeGrant) error {
	if err := grant.Validate(); err != nil {
		return err
	}
	set := 0
	if workload.LeaseWorker != nil {
		set++
	}
	if workload.Command != nil {
		set++
	}
	if workload.CustomRun != nil {
		set++
	}
	if set != 1 {
		return fmt.Errorf("%w: workload must specify exactly one target (got %d)", contract.ErrInvalidGrant, set)
	}

	switch {
	case workload.LeaseWorker != nil:
		return ValidateLeaseWorkerAgainstGrant(workload.LeaseWorker.Spec, workload.LeaseWorker.Workspace, grant)
	case workload.Command != nil:
		_, err := SpecFromCommandAndGrant(*workload.Command, grant)
		return err
	default:
		return nil
	}
}

// ValidateLeaseWorkerAgainstGrant verifies an operator leaseworker.Spec and
// canonical workspace against grant without ever widening limits beyond
// grant.GrantedVector (Revision 5 §4:193).
func ValidateLeaseWorkerAgainstGrant(spec leaseworker.Spec, workspace string, grant contract.ComputeGrant) error {
	if err := grant.Validate(); err != nil {
		return err
	}
	if err := spec.Validate(); err != nil {
		return fmt.Errorf("%w: invalid leaseworker spec: %v", contract.ErrInvalidGrant, err)
	}
	if workspace != spec.Workspace || !filepath.IsAbs(workspace) || filepath.Clean(workspace) != workspace {
		return fmt.Errorf("%w: workspace %q does not match canonical spec workspace %q", contract.ErrInvalidGrant, workspace, spec.Workspace)
	}

	// 1% CPUQuota = 10 millicores; spec must never exceed GrantedVector.CPUMilli.
	specCPUMilli := int64(spec.CPUPercent) * 10
	if specCPUMilli > grant.GrantedVector.CPUMilli {
		return fmt.Errorf("%w: spec cpu %d%% (%dm) exceeds granted %dm",
			ErrWorkloadLimitExceeded, spec.CPUPercent, specCPUMilli, grant.GrantedVector.CPUMilli)
	}

	if grant.GrantedVector.MemoryMiB > math.MaxInt64/(1024*1024) {
		return fmt.Errorf("%w: granted memory_mib overflows bytes", contract.ErrOverflow)
	}
	grantMemBytes := grant.GrantedVector.MemoryMiB * 1024 * 1024
	if spec.MemoryBytes > grantMemBytes {
		return fmt.Errorf("%w: spec memory %d bytes exceeds granted %d bytes (%d MiB)",
			ErrWorkloadLimitExceeded, spec.MemoryBytes, grantMemBytes, grant.GrantedVector.MemoryMiB)
	}

	specVec := contract.ResourceVector{
		CPUMilli:  specCPUMilli,
		MemoryMiB: (spec.MemoryBytes + (1024*1024 - 1)) / (1024 * 1024),
	}
	var wantAccel int64
	for _, a := range spec.Accelerators {
		specVec.Accelerators = append(specVec.Accelerators, contract.AcceleratorReq{
			Model:      a.Model,
			Count:      a.Count,
			MinVRAMMiB: a.MinVRAMMiB,
		})
		wantAccel += a.Count
	}
	if fits, limiting := specVec.FitsIn(grant.GrantedVector); !fits {
		return fmt.Errorf("%w: spec exceeds granted vector on %s", ErrWorkloadLimitExceeded, limiting)
	}

	if err := validateVisibleDevices(wantAccel, grant.VisibleDevices); err != nil {
		return err
	}
	return nil
}

// SpecFromCommandAndGrant derives a validated leaseworker.Spec strictly bounded
// by grant.GrantedVector for BuildBroker or execruntime invocations.
// It fails closed if GrantedVector.CPUMilli < 10 (cannot round up to 1% CPUQuota
// without widening the grant).
func SpecFromCommandAndGrant(cmd CommandPayload, grant contract.ComputeGrant) (leaseworker.Spec, error) {
	if err := grant.Validate(); err != nil {
		return leaseworker.Spec{}, err
	}
	if grant.GrantedVector.CPUMilli < 10 {
		return leaseworker.Spec{}, fmt.Errorf("%w: granted cpu_milli %d is below minimum enforceable 10m (1%% CPUQuota)",
			ErrWorkloadLimitExceeded, grant.GrantedVector.CPUMilli)
	}
	cpuPercent := int(grant.GrantedVector.CPUMilli / 10)
	if grant.GrantedVector.MemoryMiB > math.MaxInt64/(1024*1024) {
		return leaseworker.Spec{}, fmt.Errorf("%w: granted memory_mib overflows bytes", contract.ErrOverflow)
	}
	memBytes := grant.GrantedVector.MemoryMiB * 1024 * 1024

	grantMaxRuntime := grant.StopByUTC.Sub(grant.StartByUTC)
	if bootSpan := grant.StopByBoot - grant.StartByBoot; bootSpan > 0 && (grantMaxRuntime <= 0 || bootSpan < grantMaxRuntime) {
		grantMaxRuntime = bootSpan
	}
	timeout := cmd.Timeout
	if timeout <= 0 {
		timeout = grantMaxRuntime
	}
	if timeout <= 0 {
		timeout = time.Second
	}
	if grantMaxRuntime > 0 && timeout > grantMaxRuntime {
		timeout = grantMaxRuntime
	}
	timeoutSec := int(timeout / time.Second)
	if timeoutSec <= 0 {
		timeoutSec = 1
	}

	var accels []leaseworker.AcceleratorSpec
	var totalAccel int64
	for _, a := range grant.GrantedVector.Accelerators {
		accels = append(accels, leaseworker.AcceleratorSpec{
			Model:      a.Model,
			Count:      a.Count,
			MinVRAMMiB: a.MinVRAMMiB,
		})
		totalAccel += a.Count
	}
	if err := validateVisibleDevices(totalAccel, grant.VisibleDevices); err != nil {
		return leaseworker.Spec{}, err
	}

	spec := leaseworker.Spec{
		Workspace:       cmd.Workspace,
		Command:         append([]string(nil), cmd.Command...),
		WriteDirs:       append([]string(nil), cmd.WriteDirs...),
		MemoryBytes:     memBytes,
		CPUPercent:      cpuPercent,
		TimeoutSeconds:  timeoutSec,
		Accelerators:    accels,
		MaxOpenFiles:    cmd.MaxOpenFiles,
		Env:             maps.Clone(cmd.Env),
		GoModCacheDir:   cmd.GoModCacheDir,
		GoBuildCacheDir: cmd.GoBuildCacheDir,
		FariWireDir:     cmd.FariWireDir,
	}
	if err := spec.Validate(); err != nil {
		return leaseworker.Spec{}, fmt.Errorf("%w: invalid command spec: %v", contract.ErrInvalidGrant, err)
	}
	return spec, nil
}

// BuildExecutionRequest constructs a validated contract.ExecutionRequest for
// leaseworker, BuildBroker, or execruntime callers using operator profile
// bounds and clock-derived UTC + suspend-inclusive boot deadlines.
type ExecutionRequestParams struct {
	Key                 contract.ExecutionKey
	Profile             contract.ResourceProfile
	RecipeDigest        string
	InputSnapshotDigest string
	PermittedScope      string
	PriorityBand        contract.PriorityBand
	DependencyUnlocking bool
	CacheEligible       bool
	SingleFlightKey     string
	StartWindow         time.Duration
	Clock               contract.Clock
}

// NewExecutionRequest builds and validates a contract.ExecutionRequest from
// fixed profile bounds and contract.Clock (never carrying raw commands or paths).
func NewExecutionRequest(p ExecutionRequestParams) (contract.ExecutionRequest, error) {
	if p.Clock == nil {
		return contract.ExecutionRequest{}, fmt.Errorf("%w: non-nil contract.Clock required", contract.ErrInvalidProfile)
	}
	if err := p.Profile.Validate(); err != nil {
		return contract.ExecutionRequest{}, err
	}
	profileDigest, err := p.Profile.CanonicalDigest()
	if err != nil {
		return contract.ExecutionRequest{}, err
	}
	if strings.TrimSpace(p.PermittedScope) == "" {
		return contract.ExecutionRequest{}, fmt.Errorf("%w: permitted scope description required", contract.ErrInvalidProfile)
	}
	scopeDigest := DigestDomainString("nectere/permitted-scope/v1", p.PermittedScope)

	nowUTC := p.Clock.NowUTC()
	bootElapsed := p.Clock.BootElapsed()
	if nowUTC.IsZero() || bootElapsed < 0 {
		return contract.ExecutionRequest{}, fmt.Errorf("%w: invalid clock reading", contract.ErrClockJumpDetected)
	}
	startWindow := p.StartWindow
	if startWindow <= 0 {
		startWindow = 30 * time.Second
	}
	if startWindow > p.Profile.MaxRuntime {
		startWindow = p.Profile.MaxRuntime
	}
	band := p.PriorityBand
	if band == "" {
		band = contract.PriorityNormal
	}

	req := contract.ExecutionRequest{
		SchemaVersion:        contract.SchemaVersion,
		Key:                  p.Key,
		RecipeDigest:         p.RecipeDigest,
		InputSnapshotDigest:  p.InputSnapshotDigest,
		ProfileID:            p.Profile.ProfileID,
		ProfileRevision:      p.Profile.ProfileRevision,
		ProfileDigest:        profileDigest,
		Vector:               p.Profile.Vector.Clone(),
		MaxRuntime:           p.Profile.MaxRuntime,
		LatestStartUTC:       nowUTC.Add(startWindow),
		HardStopUTC:          nowUTC.Add(startWindow + p.Profile.MaxRuntime),
		BootDeadline:         bootElapsed + startWindow + p.Profile.MaxRuntime,
		PermittedScopeDigest: scopeDigest,
		WorkClass:            p.Profile.WorkClass,
		PriorityBand:         band,
		DependencyUnlocking:  p.DependencyUnlocking,
		CacheEligible:        p.CacheEligible,
		SingleFlightKey:      p.SingleFlightKey,
	}
	if err := req.Validate(); err != nil {
		return contract.ExecutionRequest{}, err
	}
	return req, nil
}

// DigestDomainString returns a lowercase 64-hex SHA-256 commitment over domain + value.
func DigestDomainString(domain, value string) string {
	h := sha256.New()
	h.Write([]byte(domain))
	h.Write([]byte{0})
	h.Write([]byte(value))
	return hex.EncodeToString(h.Sum(nil))
}

// DigestRecipe commits cleanly to a deterministic recipe struct without exposing
// raw command strings in contract.ExecutionRequest.
func DigestRecipe(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return DigestDomainString("nectere/recipe/v1", string(b)), nil
}

func validateVisibleDevices(wantAccel int64, devices []int64) error {
	if len(devices) == 0 {
		return nil
	}
	if wantAccel == 0 {
		return fmt.Errorf("%w: visible_devices provided for workload with 0 accelerators", ErrWorkloadLimitExceeded)
	}
	if int64(len(devices)) != wantAccel {
		return fmt.Errorf("%w: visible_devices count %d != workload accelerator count %d", ErrWorkloadLimitExceeded, len(devices), wantAccel)
	}
	seen := make(map[int64]struct{}, len(devices))
	for _, id := range devices {
		if id < 0 {
			return fmt.Errorf("%w: negative visible device index %d", ErrWorkloadLimitExceeded, id)
		}
		if _, dup := seen[id]; dup {
			return fmt.Errorf("%w: duplicate visible device index %d", ErrWorkloadLimitExceeded, id)
		}
		seen[id] = struct{}{}
	}
	return nil
}
