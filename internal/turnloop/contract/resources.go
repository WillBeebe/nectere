package contract

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
)

// AcceleratorReq requests discrete accelerator units on the local pool.
// Field units mirror github.com/WillBeebe/fabrica.AcceleratorRequirement.
type AcceleratorReq struct {
	Model      string `json:"model,omitempty"`
	Count      int64  `json:"count"`
	MinVRAMMiB int64  `json:"min_vram_mib,omitempty"`
}

// ResourceVector represents exact physical compute quantities using integer
// CPU millicores, memory MiB, and optional discrete accelerators (Revision 5 §3:168).
type ResourceVector struct {
	CPUMilli     int64            `json:"cpu_milli"`
	MemoryMiB    int64            `json:"memory_mib"`
	Accelerators []AcceleratorReq `json:"accelerators,omitempty"`
}

// Clone returns a deep copy of v.
func (v ResourceVector) Clone() ResourceVector {
	out := v
	out.Accelerators = slices.Clone(v.Accelerators)
	return out
}

// IsZero reports whether every dimension is zero.
func (v ResourceVector) IsZero() bool {
	return v.CPUMilli == 0 && v.MemoryMiB == 0 && len(v.Accelerators) == 0
}

// Validate verifies non-negative finite dimensions and valid accelerator counts.
// Mirroring github.com/WillBeebe/fabrica, exact models (Model != "") must be
// unique while multiple wildcard entries (Model == "") are permitted.
func (v ResourceVector) Validate() error {
	if v.CPUMilli < 0 || v.MemoryMiB < 0 {
		return fmt.Errorf("%w: negative cpu_milli (%d) or memory_mib (%d)", ErrInvalidProfile, v.CPUMilli, v.MemoryMiB)
	}
	seenExact := make(map[string]struct{}, len(v.Accelerators))
	var totalAccel int64
	for i, a := range v.Accelerators {
		if a.Model != strings.TrimSpace(a.Model) {
			return fmt.Errorf("%w: accelerator[%d].model %q has surrounding whitespace", ErrInvalidProfile, i, a.Model)
		}
		if a.Count <= 0 || a.MinVRAMMiB < 0 {
			return fmt.Errorf("%w: accelerator[%d] has invalid count=%d min_vram_mib=%d", ErrInvalidProfile, i, a.Count, a.MinVRAMMiB)
		}
		var err error
		totalAccel, err = checkedAddInt64(totalAccel, a.Count)
		if err != nil {
			return err
		}
		if a.Model != "" {
			if _, dup := seenExact[a.Model]; dup {
				return fmt.Errorf("%w: duplicate accelerator model %q", ErrInvalidProfile, a.Model)
			}
			seenExact[a.Model] = struct{}{}
		}
	}
	return nil
}

// Add returns the overflow-checked sum of v and other. Exact accelerator models
// are summed per model; wildcard entries (Model == "") retain their distinct
// MinVRAMMiB constraints without collapsing across VRAM tiers.
func (v ResourceVector) Add(other ResourceVector) (ResourceVector, error) {
	if err := v.Validate(); err != nil {
		return ResourceVector{}, err
	}
	if err := other.Validate(); err != nil {
		return ResourceVector{}, err
	}
	cpu, err := checkedAddInt64(v.CPUMilli, other.CPUMilli)
	if err != nil {
		return ResourceVector{}, err
	}
	mem, err := checkedAddInt64(v.MemoryMiB, other.MemoryMiB)
	if err != nil {
		return ResourceVector{}, err
	}
	exact := make(map[string]AcceleratorReq, len(v.Accelerators)+len(other.Accelerators))
	var wildcards []AcceleratorReq
	var totalAccel int64
	addOne := func(a AcceleratorReq) error {
		var addErr error
		totalAccel, addErr = checkedAddInt64(totalAccel, a.Count)
		if addErr != nil {
			return addErr
		}
		if a.Model == "" {
			wildcards = append(wildcards, a)
			return nil
		}
		if prev, ok := exact[a.Model]; ok {
			sum, sumErr := checkedAddInt64(prev.Count, a.Count)
			if sumErr != nil {
				return sumErr
			}
			prev.Count = sum
			if a.MinVRAMMiB > prev.MinVRAMMiB {
				prev.MinVRAMMiB = a.MinVRAMMiB
			}
			exact[a.Model] = prev
		} else {
			exact[a.Model] = a
		}
		return nil
	}
	for _, a := range v.Accelerators {
		if err := addOne(a); err != nil {
			return ResourceVector{}, err
		}
	}
	for _, a := range other.Accelerators {
		if err := addOne(a); err != nil {
			return ResourceVector{}, err
		}
	}
	outAcc := make([]AcceleratorReq, 0, len(exact)+len(wildcards))
	for _, a := range exact {
		outAcc = append(outAcc, a)
	}
	outAcc = append(outAcc, wildcards...)
	sortAcceleratorReqs(outAcc)
	return ResourceVector{
		CPUMilli:     cpu,
		MemoryMiB:    mem,
		Accelerators: outAcc,
	}, nil
}

// FitsIn reports whether v fits within avail across all enforced dimensions.
// Exact accelerator models are matched and deducted first; wildcard entries
// (Model == "") then match any remaining accelerator pool meeting MinVRAMMiB
// and Count via tightest-VRAM-first backtracking (mirroring fabrica).
// When false, limiting names the first binding dimension ("cpu_milli",
// "memory_mib", "accelerator:<model>", or "accelerator").
func (v ResourceVector) FitsIn(avail ResourceVector) (fits bool, limiting string) {
	if v.CPUMilli > avail.CPUMilli {
		return false, "cpu_milli"
	}
	if v.MemoryMiB > avail.MemoryMiB {
		return false, "memory_mib"
	}
	if len(v.Accelerators) == 0 {
		return true, ""
	}

	// Build mutable remaining pools from avail.
	type availPool struct {
		model string
		free  int64
		vram  int64
	}
	pools := make([]availPool, len(avail.Accelerators))
	byModel := make(map[string]int, len(avail.Accelerators))
	for i, a := range avail.Accelerators {
		pools[i] = availPool{model: a.Model, free: a.Count, vram: a.MinVRAMMiB}
		if a.Model != "" {
			byModel[a.Model] = i
		}
	}

	var wildcards []AcceleratorReq
	for _, req := range v.Accelerators {
		if req.Count < 0 || req.MinVRAMMiB < 0 {
			return false, "accelerator"
		}
		if req.Model == "" {
			wildcards = append(wildcards, req)
			continue
		}
		idx, ok := byModel[req.Model]
		if !ok || pools[idx].free < req.Count || (req.MinVRAMMiB > 0 && pools[idx].vram < req.MinVRAMMiB) {
			return false, "accelerator:" + req.Model
		}
		pools[idx].free -= req.Count
	}
	if len(wildcards) == 0 {
		return true, ""
	}

	// Match most-constrained wildcards first (highest MinVRAMMiB, then Count),
	// trying tightest-VRAM-first eligible pools via backtracking.
	slices.SortFunc(wildcards, compareWildcardAccel)
	poolOrder := make([]int, len(pools))
	for i := range pools {
		poolOrder[i] = i
	}
	slices.SortFunc(poolOrder, func(a, b int) int {
		if pools[a].vram != pools[b].vram {
			if pools[a].vram < pools[b].vram {
				return -1
			}
			return 1
		}
		return strings.Compare(pools[a].model, pools[b].model)
	})

	var assignWildcard func(idx int) bool
	assignWildcard = func(idx int) bool {
		if idx == len(wildcards) {
			return true
		}
		w := wildcards[idx]
		for _, pIdx := range poolOrder {
			if pools[pIdx].free >= w.Count && (w.MinVRAMMiB == 0 || pools[pIdx].vram >= w.MinVRAMMiB) {
				pools[pIdx].free -= w.Count
				if assignWildcard(idx + 1) {
					return true
				}
				pools[pIdx].free += w.Count
			}
		}
		return false
	}
	if !assignWildcard(0) {
		return false, "accelerator"
	}
	return true, ""
}

func compareWildcardAccel(a, b AcceleratorReq) int {
	if a.MinVRAMMiB != b.MinVRAMMiB {
		if a.MinVRAMMiB > b.MinVRAMMiB {
			return -1
		}
		return 1
	}
	if a.Count != b.Count {
		if a.Count > b.Count {
			return -1
		}
		return 1
	}
	return 0
}

func sortAcceleratorReqs(reqs []AcceleratorReq) {
	slices.SortFunc(reqs, func(a, b AcceleratorReq) int {
		if (a.Model == "") != (b.Model == "") {
			if a.Model != "" {
				return -1
			}
			return 1
		}
		if a.Model != b.Model {
			return strings.Compare(a.Model, b.Model)
		}
		return compareWildcardAccel(a, b)
	})
}

func resourceVectorsEqual(a, b ResourceVector) bool {
	if a.CPUMilli != b.CPUMilli || a.MemoryMiB != b.MemoryMiB || len(a.Accelerators) != len(b.Accelerators) {
		return false
	}
	if len(a.Accelerators) == 0 {
		return true
	}
	na := slices.Clone(a.Accelerators)
	nb := slices.Clone(b.Accelerators)
	sortAcceleratorReqs(na)
	sortAcceleratorReqs(nb)
	return slices.Equal(na, nb)
}

func checkedAddInt64(a, b int64) (int64, error) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, fmt.Errorf("%w: %d + %d overflows int64", ErrOverflow, a, b)
	}
	if b < 0 && a < math.MinInt64-b {
		return 0, fmt.Errorf("%w: %d + %d underflows int64", ErrOverflow, a, b)
	}
	return a + b, nil
}

// PoolEnvelope records the immutable operator-assigned non-overlapping resource
// envelope for one local pool (Revision 5 §3:168).
type PoolEnvelope struct {
	PoolID          string         `json:"pool_id"`
	PoolIncarnation string         `json:"pool_incarnation"`
	OperatorCaps    ResourceVector `json:"operator_caps"`
	ParentLimits    ResourceVector `json:"parent_limits"`
	Effective       ResourceVector `json:"effective"`
}

// DerivePoolEnvelope computes min(operatorCaps, parentLimits) per dimension and
// rejects invalid or unbounded configurations lacking explicit positive CPU and
// memory caps (Revision 5 §3:168).
func DerivePoolEnvelope(poolID, incarnation string, operatorCaps, parentLimits ResourceVector) (PoolEnvelope, error) {
	if strings.TrimSpace(poolID) == "" || strings.TrimSpace(incarnation) == "" {
		return PoolEnvelope{}, fmt.Errorf("%w: pool_id and pool_incarnation are required", ErrInvalidEnvelope)
	}
	if err := operatorCaps.Validate(); err != nil {
		return PoolEnvelope{}, fmt.Errorf("%w: operator_caps: %v", ErrInvalidEnvelope, err)
	}
	if err := parentLimits.Validate(); err != nil {
		return PoolEnvelope{}, fmt.Errorf("%w: parent_limits: %v", ErrInvalidEnvelope, err)
	}
	if operatorCaps.CPUMilli <= 0 || operatorCaps.MemoryMiB <= 0 {
		return PoolEnvelope{}, fmt.Errorf("%w: operator_caps must declare positive cpu_milli and memory_mib", ErrUnboundedEnvelope)
	}
	if parentLimits.CPUMilli <= 0 || parentLimits.MemoryMiB <= 0 {
		return PoolEnvelope{}, fmt.Errorf("%w: parent_limits must declare positive cpu_milli and memory_mib", ErrUnboundedEnvelope)
	}

	eff := ResourceVector{
		CPUMilli:  min(operatorCaps.CPUMilli, parentLimits.CPUMilli),
		MemoryMiB: min(operatorCaps.MemoryMiB, parentLimits.MemoryMiB),
	}
	parentAcc := make(map[string]AcceleratorReq, len(parentLimits.Accelerators))
	for _, a := range parentLimits.Accelerators {
		if a.Model == "" {
			return PoolEnvelope{}, fmt.Errorf("%w: parent_limits accelerator must declare an explicit model", ErrInvalidEnvelope)
		}
		parentAcc[a.Model] = a
	}
	for _, a := range operatorCaps.Accelerators {
		if a.Model == "" {
			return PoolEnvelope{}, fmt.Errorf("%w: operator_caps accelerator must declare an explicit model", ErrInvalidEnvelope)
		}
		if pa, ok := parentAcc[a.Model]; ok {
			c := min(a.Count, pa.Count)
			if c > 0 {
				eff.Accelerators = append(eff.Accelerators, AcceleratorReq{
					Model:      a.Model,
					Count:      c,
					MinVRAMMiB: min(a.MinVRAMMiB, pa.MinVRAMMiB),
				})
			}
		}
	}
	slices.SortFunc(eff.Accelerators, func(a, b AcceleratorReq) int {
		return strings.Compare(a.Model, b.Model)
	})
	return PoolEnvelope{
		PoolID:          poolID,
		PoolIncarnation: incarnation,
		OperatorCaps:    operatorCaps.Clone(),
		ParentLimits:    parentLimits.Clone(),
		Effective:       eff,
	}, nil
}

// ResourceProfile defines an operator-reviewed fixed execution profile
// (Revision 5 §4:193). Model cost_tier is intentionally absent and unrelated.
type ResourceProfile struct {
	ProfileID          string         `json:"profile_id"`
	ProfileRevision    uint64         `json:"profile_revision"`
	WorkClass          WorkClass      `json:"work_class"`
	Vector             ResourceVector `json:"vector"`
	MaxRuntime         time.Duration  `json:"max_runtime_ns"`
	ZeroPriced         bool           `json:"zero_priced"`
	HeavyComputeHint   bool           `json:"heavy_compute_hint,omitempty"`
	FallbackProfileIDs []string       `json:"fallback_profile_ids,omitempty"`
}

// Validate checks fixed positive resource bounds and metadata.
func (p ResourceProfile) Validate() error {
	if strings.TrimSpace(p.ProfileID) == "" || p.ProfileRevision == 0 {
		return fmt.Errorf("%w: profile_id and profile_revision >= 1 are required", ErrInvalidProfile)
	}
	if !p.WorkClass.Valid() {
		return fmt.Errorf("%w: unknown work_class %q", ErrInvalidProfile, p.WorkClass)
	}
	if err := p.Vector.Validate(); err != nil {
		return err
	}
	if p.Vector.CPUMilli <= 0 || p.Vector.MemoryMiB <= 0 {
		return fmt.Errorf("%w: profile %q must specify positive cpu_milli and memory_mib", ErrInvalidProfile, p.ProfileID)
	}
	if p.MaxRuntime <= 0 {
		return fmt.Errorf("%w: profile %q must specify positive max_runtime", ErrInvalidProfile, p.ProfileID)
	}
	seen := map[string]struct{}{p.ProfileID: {}}
	for _, fb := range p.FallbackProfileIDs {
		if strings.TrimSpace(fb) == "" {
			return fmt.Errorf("%w: profile %q has empty fallback profile ID", ErrInvalidProfile, p.ProfileID)
		}
		if _, dup := seen[fb]; dup {
			return fmt.Errorf("%w: profile %q has duplicate or self-referential fallback %q", ErrInvalidProfile, p.ProfileID, fb)
		}
		seen[fb] = struct{}{}
	}
	return nil
}

// CanonicalDigest commits to the exact normalized profile specification.
func (p ResourceProfile) CanonicalDigest() (string, error) {
	if err := p.Validate(); err != nil {
		return "", err
	}
	return canonicalSHA256(p)
}

// ExecutionAuthKind separates task-leased executions from BuildBroker callers
// operating under an explicitly authorized bounded local run identity.
type ExecutionAuthKind string

const (
	AuthTaskLease       ExecutionAuthKind = "task_lease"
	AuthBoundedLocalRun ExecutionAuthKind = "bounded_local_run"
)

// CallerAuthority captures the full Revision 5 §4:183 authority scope.
// Principal, provider/pool, root tree, and task attempt are explicitly distinct
// so the contract can grow cleanly to Level II/III P2P without breaking v1.
type CallerAuthority struct {
	PoolID            string            `json:"pool_id"`
	PoolIncarnation   string            `json:"pool_incarnation"`
	RunnerID          string            `json:"runner_id"`
	OperatorPrincipal string            `json:"operator_principal"`
	RootSwarmID       string            `json:"root_swarm_id"`
	SwarmID           string            `json:"swarm_id,omitempty"`
	AuthKind          ExecutionAuthKind `json:"auth_kind"`

	// Required when AuthKind == AuthTaskLease.
	TaskID          string `json:"task_id,omitempty"`
	LeaseID         string `json:"lease_id,omitempty"`
	LeaseGeneration uint64 `json:"lease_generation,omitempty"`
	ProtocolID      string `json:"protocol_id,omitempty"`
	WorkerID        string `json:"worker_id,omitempty"`
	GrantDigest     string `json:"grant_digest,omitempty"`

	// Required when AuthKind == AuthBoundedLocalRun (e.g. BuildBroker without task lease).
	LocalRunID   string    `json:"local_run_id,omitempty"`
	AuthorizedBy string    `json:"authorized_by,omitempty"`
	RunExpiresAt time.Time `json:"run_expires_at,omitempty"`
	ScopeDigest  string    `json:"scope_digest,omitempty"`
}

// Validate enforces fail-closed caller authority checks (Revision 5 §4:183).
func (a CallerAuthority) Validate() error {
	if strings.TrimSpace(a.PoolID) == "" || strings.TrimSpace(a.PoolIncarnation) == "" ||
		strings.TrimSpace(a.RunnerID) == "" || strings.TrimSpace(a.OperatorPrincipal) == "" ||
		strings.TrimSpace(a.RootSwarmID) == "" {
		return fmt.Errorf("%w: missing pool, runner, principal, or root_swarm_id", ErrInvalidExecutionKey)
	}
	switch a.AuthKind {
	case AuthTaskLease:
		if strings.TrimSpace(a.SwarmID) == "" || strings.TrimSpace(a.TaskID) == "" ||
			strings.TrimSpace(a.LeaseID) == "" || a.LeaseGeneration == 0 ||
			strings.TrimSpace(a.ProtocolID) == "" || strings.TrimSpace(a.WorkerID) == "" ||
			strings.TrimSpace(a.GrantDigest) == "" {
			return fmt.Errorf("%w: incomplete task_lease authority", ErrInvalidExecutionKey)
		}
	case AuthBoundedLocalRun:
		if strings.TrimSpace(a.LocalRunID) == "" || strings.TrimSpace(a.AuthorizedBy) == "" ||
			a.RunExpiresAt.IsZero() || !isLowerHex64(a.ScopeDigest) {
			return fmt.Errorf("%w: incomplete bounded_local_run authority (managed launch denied)", ErrInvalidExecutionKey)
		}
	default:
		return fmt.Errorf("%w: unsupported auth_kind %q (managed launch denied)", ErrInvalidExecutionKey, a.AuthKind)
	}
	return nil
}

// ExecutionKey uniquely identifies one physical execution attempt across
// transport retries (Revision 5 §4:184). A legitimate rerun increments Attempt.
type ExecutionKey struct {
	Authority    CallerAuthority `json:"authority"`
	InvocationID string          `json:"invocation_id"`
	Attempt      uint64          `json:"attempt"`
}

// Validate checks authority, invocation ID, and attempt >= 1.
func (k ExecutionKey) Validate() error {
	if err := k.Authority.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(k.InvocationID) == "" || k.Attempt == 0 {
		return fmt.Errorf("%w: execution key requires invocation_id and attempt >= 1", ErrInvalidExecutionKey)
	}
	return nil
}

// CanonicalKey computes a deterministic SHA-256 identifier over the execution key.
func (k ExecutionKey) CanonicalKey() (string, error) {
	if err := k.Validate(); err != nil {
		return "", err
	}
	return canonicalSHA256(struct {
		Domain string       `json:"domain"`
		Key    ExecutionKey `json:"key"`
	}{
		Domain: SchemaVersion + "/exec-key",
		Key:    k,
	})
}

// ExecutionRequest submits one physical invocation for local pool admission
// (Revision 5 §4:185). Raw source, prompts, command strings, and secrets are
// strictly omitted from this contract.
type ExecutionRequest struct {
	SchemaVersion        string         `json:"schema_version"`
	Key                  ExecutionKey   `json:"key"`
	RecipeDigest         string         `json:"recipe_digest"`
	InputSnapshotDigest  string         `json:"input_snapshot_digest"`
	ProfileID            string         `json:"profile_id"`
	ProfileRevision      uint64         `json:"profile_revision"`
	ProfileDigest        string         `json:"profile_digest"`
	Vector               ResourceVector `json:"vector"`
	MaxRuntime           time.Duration  `json:"max_runtime_ns"`
	LatestStartUTC       time.Time      `json:"latest_start_utc,omitempty"`
	HardStopUTC          time.Time      `json:"hard_stop_utc"`
	BootDeadline         time.Duration  `json:"boot_deadline_ns"`
	PermittedScopeDigest string         `json:"permitted_scope_digest"`
	WorkClass            WorkClass      `json:"work_class"`
	PriorityBand         PriorityBand   `json:"priority_band"`
	DependencyUnlocking  bool           `json:"dependency_unlocking,omitempty"`
	CacheEligible        bool           `json:"cache_eligible,omitempty"`
	SingleFlightKey      string         `json:"single_flight_key,omitempty"`
}

// Validate enforces required identity, digests, exact resource vector, and deadlines.
func (r ExecutionRequest) Validate() error {
	if r.SchemaVersion != SchemaVersion {
		return fmt.Errorf("%w: execution request schema %q", ErrIncompatibleSchema, r.SchemaVersion)
	}
	if err := r.Key.Validate(); err != nil {
		return err
	}
	if !isLowerHex64(r.RecipeDigest) || !isLowerHex64(r.InputSnapshotDigest) ||
		!isLowerHex64(r.ProfileDigest) || !isLowerHex64(r.PermittedScopeDigest) {
		return fmt.Errorf("%w: recipe, input_snapshot, profile, and permitted_scope digests must be 64 lowercase hex chars", ErrInvalidProfile)
	}
	if strings.TrimSpace(r.ProfileID) == "" || r.ProfileRevision == 0 {
		return fmt.Errorf("%w: profile_id and profile_revision >= 1 are required", ErrInvalidProfile)
	}
	if err := r.Vector.Validate(); err != nil {
		return err
	}
	if r.Vector.CPUMilli <= 0 || r.Vector.MemoryMiB <= 0 {
		return fmt.Errorf("%w: execution request requires positive cpu_milli and memory_mib", ErrInvalidProfile)
	}
	if r.MaxRuntime <= 0 || r.HardStopUTC.IsZero() || r.BootDeadline <= 0 {
		return fmt.Errorf("%w: max_runtime, hard_stop_utc, and boot_deadline must be set", ErrInvalidProfile)
	}
	if !r.LatestStartUTC.IsZero() && r.LatestStartUTC.After(r.HardStopUTC) {
		return fmt.Errorf("%w: latest_start_utc cannot exceed hard_stop_utc", ErrInvalidProfile)
	}
	if !r.WorkClass.Valid() || !r.PriorityBand.Valid() {
		return fmt.Errorf("%w: invalid work_class %q or priority_band %q", ErrInvalidProfile, r.WorkClass, r.PriorityBand)
	}
	return nil
}

// NormalizedDigest returns the immutable SHA-256 digest bound to ExecutionKey.
// Retrying the same key with a different NormalizedDigest must return ErrRequestConflict.
func (r ExecutionRequest) NormalizedDigest() (string, error) {
	if err := r.Validate(); err != nil {
		return "", err
	}
	return canonicalSHA256(r)
}

// CheckIdempotentOrConflict compares this request's normalized digest against
// an existing committed digest under the same ExecutionKey.
func (r ExecutionRequest) CheckIdempotentOrConflict(existingDigest string) error {
	got, err := r.NormalizedDigest()
	if err != nil {
		return err
	}
	if got != existingDigest {
		return fmt.Errorf("%w: existing=%s incoming=%s", ErrRequestConflict, existingDigest, got)
	}
	return nil
}

// ComputeGrant represents one physical invocation authorization issued by the
// single pool owner (Revision 5 §4:186). Authority is the full tuple
// (Key, OwnerEpoch, ReservationID, FenceToken, BootID, ScopeName), never a
// bare reservation ID.
type ComputeGrant struct {
	SchemaVersion   string          `json:"schema_version"`
	Key             ExecutionKey    `json:"key"`
	RequestDigest   string          `json:"request_digest"`
	OwnerEpoch      uint64          `json:"owner_epoch"`
	ReservationID   string          `json:"reservation_id"`
	FenceToken      uint64          `json:"fence_token"`
	GrantedVector   ResourceVector  `json:"granted_vector"`
	VisibleDevices  []int64         `json:"visible_devices,omitempty"`
	StartByUTC      time.Time       `json:"start_by_utc"`
	StopByUTC       time.Time       `json:"stop_by_utc"`
	StartByBoot     time.Duration   `json:"start_by_boot_ns"`
	StopByBoot      time.Duration   `json:"stop_by_boot_ns"`
	BootID          string          `json:"boot_id"`
	EnforcementMode EnforcementMode `json:"enforcement_mode"`
	ProfileDigest   string          `json:"profile_digest"`
	ScopeName       string          `json:"scope_name"`
}

// Validate checks every field of the grant authority tuple.
func (g ComputeGrant) Validate() error {
	if g.SchemaVersion != SchemaVersion {
		return fmt.Errorf("%w: grant schema %q", ErrIncompatibleSchema, g.SchemaVersion)
	}
	if err := g.Key.Validate(); err != nil {
		return err
	}
	if !isLowerHex64(g.RequestDigest) || !isLowerHex64(g.ProfileDigest) {
		return fmt.Errorf("%w: grant request_digest and profile_digest must be 64 lowercase hex chars", ErrInvalidGrant)
	}
	if g.OwnerEpoch == 0 || strings.TrimSpace(g.ReservationID) == "" || g.FenceToken == 0 {
		return fmt.Errorf("%w: grant requires owner_epoch >= 1, reservation_id, and fence_token >= 1", ErrInvalidGrant)
	}
	if err := g.GrantedVector.Validate(); err != nil {
		return err
	}
	if g.GrantedVector.CPUMilli <= 0 || g.GrantedVector.MemoryMiB <= 0 {
		return fmt.Errorf("%w: granted vector requires positive cpu_milli and memory_mib", ErrInvalidGrant)
	}
	if g.StartByUTC.IsZero() || g.StopByUTC.IsZero() || g.StartByUTC.After(g.StopByUTC) {
		return fmt.Errorf("%w: invalid UTC start_by/stop_by window", ErrInvalidGrant)
	}
	if g.StartByBoot <= 0 || g.StopByBoot <= 0 || g.StartByBoot > g.StopByBoot {
		return fmt.Errorf("%w: invalid boot-scoped start_by/stop_by window", ErrInvalidGrant)
	}
	if strings.TrimSpace(g.BootID) == "" || strings.TrimSpace(g.ScopeName) == "" {
		return fmt.Errorf("%w: grant requires boot_id and unique scope_name", ErrInvalidGrant)
	}
	if !g.EnforcementMode.Valid() {
		return fmt.Errorf("%w: invalid enforcement_mode %q", ErrInvalidGrant, g.EnforcementMode)
	}
	return nil
}

// CheckStartWindow verifies boot identity, boot-scoped elapsed deadline
// (including suspend), and absolute UTC limit before authorizing launch
// (Revision 5 §6:319-320).
func (g ComputeGrant) CheckStartWindow(nowUTC time.Time, bootID string, bootElapsed time.Duration) error {
	if bootID != g.BootID {
		return fmt.Errorf("%w: grant boot_id=%q live boot_id=%q", ErrRebootInvalidated, g.BootID, bootID)
	}
	if nowUTC.IsZero() {
		return fmt.Errorf("%w: zero UTC timestamp", ErrClockJumpDetected)
	}
	if bootElapsed < 0 {
		return fmt.Errorf("%w: negative boot elapsed %v", ErrClockJumpDetected, bootElapsed)
	}
	if !nowUTC.Before(g.StartByUTC) || !nowUTC.Before(g.StopByUTC) || bootElapsed >= g.StartByBoot || bootElapsed >= g.StopByBoot {
		return fmt.Errorf("%w: grant start window exceeded (reason=%s)", ErrStaleAuthority, ReasonDeadlineUnreachable)
	}
	return nil
}

// MatchesAuthorityTuple reports whether g and other bind the exact same grant
// authority tuple (never comparing reservation ID alone).
func (g ComputeGrant) MatchesAuthorityTuple(other ComputeGrant) bool {
	k1, err1 := g.Key.CanonicalKey()
	k2, err2 := other.Key.CanonicalKey()
	if err1 != nil || err2 != nil {
		return false
	}
	return k1 == k2 &&
		g.RequestDigest == other.RequestDigest &&
		g.OwnerEpoch == other.OwnerEpoch &&
		g.ReservationID == other.ReservationID &&
		g.FenceToken == other.FenceToken &&
		g.BootID == other.BootID &&
		g.ScopeName == other.ScopeName &&
		g.ProfileDigest == other.ProfileDigest
}

// ExecutionState is the closed physical execution lifecycle (Revision 5 §6:305).
type ExecutionState string

const (
	ExecQueued      ExecutionState = "queued"
	ExecHeld        ExecutionState = "held"
	ExecStarting    ExecutionState = "starting"
	ExecRunning     ExecutionState = "running"
	ExecDraining    ExecutionState = "draining"
	ExecClosed      ExecutionState = "closed"
	ExecQuarantined ExecutionState = "quarantined"
)

// AllExecutionStates returns the canonical ordered lifecycle states.
func AllExecutionStates() []ExecutionState {
	return []ExecutionState{
		ExecQueued, ExecHeld, ExecStarting, ExecRunning,
		ExecDraining, ExecClosed, ExecQuarantined,
	}
}

// Valid reports whether s is a known execution lifecycle state.
func (s ExecutionState) Valid() bool {
	switch s {
	case ExecQueued, ExecHeld, ExecStarting, ExecRunning, ExecDraining, ExecClosed, ExecQuarantined:
		return true
	default:
		return false
	}
}

// IsPostReservation reports whether s holds or may hold physical capacity.
func (s ExecutionState) IsPostReservation() bool {
	switch s {
	case ExecHeld, ExecStarting, ExecRunning, ExecDraining, ExecQuarantined:
		return true
	default:
		return false
	}
}

// TransitionEvidence supplies the proof flags checked by the Fari-compiled
// execution lifecycle transition guard.
type TransitionEvidence struct {
	GateSealed     bool `json:"gate_sealed"`
	ScopeEmpty     bool `json:"scope_empty"`
	UnresolvedHold bool `json:"unresolved_hold"`
}

// ValidateExecutionTransition enforces Revision 5 §6:303-305 using the compiled
// Fari decision exec_transition.
func ValidateExecutionTransition(from, to ExecutionState, ev TransitionEvidence) error {
	res, err := TurnLoopPolicyExecTransition(TurnLoopPolicyExecTransitionInput{
		FromState:      exactASCII(string(from)),
		ToState:        exactASCII(string(to)),
		GateSealed:     ev.GateSealed,
		ScopeEmpty:     ev.ScopeEmpty,
		UnresolvedHold: ev.UnresolvedHold,
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrIllegalTransition, err)
	}
	if res.Ruling != "grant" || res.Value != "ok" {
		if to == ExecClosed && from.IsPostReservation() && (!ev.GateSealed || !ev.ScopeEmpty) {
			return fmt.Errorf("%w: %s -> %s denied (%s)", ErrScopeNotEmpty, from, to, res.Reason)
		}
		return fmt.Errorf("%w: %s -> %s denied (%s)", ErrIllegalTransition, from, to, res.Reason)
	}
	return nil
}

// ScopeEmptyEvidence attests that the old launch gate is sealed AND the
// execution scope contains zero live processes (Revision 5 §6:303).
// Fabrica expiry, missing heartbeat, or coordinator exit alone never satisfies this.
type ScopeEmptyEvidence struct {
	ScopeName          string        `json:"scope_name"`
	BootID             string        `json:"boot_id"`
	LaunchGateSealed   bool          `json:"launch_gate_sealed"`
	ScopeEmpty         bool          `json:"scope_empty"`
	RemainingProcs     int           `json:"remaining_procs"`
	VerifiedAtUTC      time.Time     `json:"verified_at_utc"`
	VerifiedAtBoot     time.Duration `json:"verified_at_boot_ns"`
	VerificationMethod string        `json:"verification_method"`
	EvidenceDigest     string        `json:"evidence_digest,omitempty"`
}

// ProvesSafeReuse reports whether capacity held by this scope may be released
// back to the local pool.
func (e ScopeEmptyEvidence) ProvesSafeReuse() bool {
	return strings.TrimSpace(e.ScopeName) != "" &&
		strings.TrimSpace(e.BootID) != "" &&
		e.LaunchGateSealed &&
		e.ScopeEmpty &&
		e.RemainingProcs == 0 &&
		!e.VerifiedAtUTC.IsZero() &&
		e.VerifiedAtBoot >= 0 &&
		strings.TrimSpace(e.VerificationMethod) != ""
}

// ObservedResourceUsage records actual measured peak CPU/RAM usage or marks
// usage explicitly unknown when measurement was unavailable (Revision 5 §4:187).
type ObservedResourceUsage struct {
	Known         bool          `json:"known"`
	PeakCPUMilli  int64         `json:"peak_cpu_milli,omitempty"`
	PeakMemoryMiB int64         `json:"peak_memory_mib,omitempty"`
	CPUDuration   time.Duration `json:"cpu_duration_ns,omitempty"`
	WallDuration  time.Duration `json:"wall_duration_ns,omitempty"`
}

// Validate rejects negative usage counters when Known is true.
func (u ObservedResourceUsage) Validate() error {
	if !u.Known {
		return nil
	}
	if u.PeakCPUMilli < 0 || u.PeakMemoryMiB < 0 || u.CPUDuration < 0 || u.WallDuration < 0 {
		return fmt.Errorf("%w: negative observed usage", ErrInvalidReceipt)
	}
	return nil
}

// TerminationReason classifies why an execution attempt ended (Revision 5 §6:305).
type TerminationReason string

const (
	TerminationNoStart       TerminationReason = "no_start"
	TerminationSucceeded     TerminationReason = "succeeded"
	TerminationFailed        TerminationReason = "failed"
	TerminationTimeout       TerminationReason = "timeout"
	TerminationRevoked       TerminationReason = "revoked"
	TerminationCancelled     TerminationReason = "cancelled"
	TerminationResultUnknown TerminationReason = "result_unknown"
	TerminationQuarantined   TerminationReason = "quarantined"
)

// Valid reports whether t is a supported termination reason.
func (t TerminationReason) Valid() bool {
	switch t {
	case TerminationNoStart, TerminationSucceeded, TerminationFailed,
		TerminationTimeout, TerminationRevoked, TerminationCancelled,
		TerminationResultUnknown, TerminationQuarantined:
		return true
	default:
		return false
	}
}

// LifecycleTimestamps records actual UTC and boot-scoped transition times.
type LifecycleTimestamps struct {
	QueuedAtUTC   time.Time     `json:"queued_at_utc"`
	HeldAtUTC     *time.Time    `json:"held_at_utc,omitempty"`
	StartingAtUTC *time.Time    `json:"starting_at_utc,omitempty"`
	StartedAtUTC  *time.Time    `json:"started_at_utc,omitempty"`
	DrainingAtUTC *time.Time    `json:"draining_at_utc,omitempty"`
	ClosedAtUTC   time.Time     `json:"closed_at_utc"`
	ClosedAtBoot  time.Duration `json:"closed_at_boot_ns"`
}

// TerminalReceipt settles one physical execution attempt (Revision 5 §4:187).
// Task outcome / acceptance is explicitly separate from resource settlement.
type TerminalReceipt struct {
	SchemaVersion          string                `json:"schema_version"`
	ReceiptID              string                `json:"receipt_id"`
	Key                    ExecutionKey          `json:"key"`
	RequestDigest          string                `json:"request_digest"`
	HadGrant               bool                  `json:"had_grant"`
	Grant                  *ComputeGrant         `json:"grant,omitempty"`
	FinalState             ExecutionState        `json:"final_state"`
	Lifecycle              LifecycleTimestamps   `json:"lifecycle"`
	TerminationReason      TerminationReason     `json:"termination_reason"`
	Disposition            ReasonCode            `json:"disposition"`
	Usage                  ObservedResourceUsage `json:"usage"`
	ReservationCost        int64                 `json:"reservation_cost,omitempty"`
	ReservationRefund      int64                 `json:"reservation_refund,omitempty"`
	ScopeEvidence          *ScopeEmptyEvidence   `json:"scope_evidence,omitempty"`
	ExecutionReceiptRef    string                `json:"execution_receipt_ref,omitempty"`
	TaskAcceptanceSeparate bool                  `json:"task_acceptance_separate"`
}

// Validate checks terminal receipt integrity, scope-empty proof on closed
// grants, and strict separation from task acceptance.
func (r TerminalReceipt) Validate() error {
	if r.SchemaVersion != SchemaVersion {
		return fmt.Errorf("%w: receipt schema %q", ErrIncompatibleSchema, r.SchemaVersion)
	}
	if strings.TrimSpace(r.ReceiptID) == "" {
		return fmt.Errorf("%w: missing receipt_id", ErrInvalidReceipt)
	}
	if err := r.Key.Validate(); err != nil {
		return err
	}
	if !isLowerHex64(r.RequestDigest) {
		return fmt.Errorf("%w: receipt request_digest must be 64 lowercase hex chars", ErrInvalidReceipt)
	}
	if r.FinalState != ExecClosed && r.FinalState != ExecQuarantined {
		return fmt.Errorf("%w: terminal receipt final_state must be closed or quarantined, got %q", ErrInvalidReceipt, r.FinalState)
	}
	if !r.TerminationReason.Valid() || !r.Disposition.Valid() {
		return fmt.Errorf("%w: invalid termination_reason %q or disposition %q", ErrInvalidReceipt, r.TerminationReason, r.Disposition)
	}
	if r.Lifecycle.QueuedAtUTC.IsZero() || r.Lifecycle.ClosedAtUTC.IsZero() || r.Lifecycle.ClosedAtUTC.Before(r.Lifecycle.QueuedAtUTC) || r.Lifecycle.ClosedAtBoot < 0 {
		return fmt.Errorf("%w: invalid lifecycle timestamps", ErrInvalidReceipt)
	}
	if !r.TaskAcceptanceSeparate {
		return fmt.Errorf("%w: task_acceptance_separate must be true (release receipt is never task acceptance)", ErrInvalidReceipt)
	}
	if r.HadGrant {
		if r.Grant == nil {
			return fmt.Errorf("%w: had_grant=true requires grant tuple", ErrInvalidReceipt)
		}
		if err := r.Grant.Validate(); err != nil {
			return err
		}
		if r.FinalState == ExecClosed {
			if r.ScopeEvidence == nil || !r.ScopeEvidence.ProvesSafeReuse() {
				return fmt.Errorf("%w: closed grant requires verified ScopeEmptyEvidence with sealed gate", ErrScopeNotEmpty)
			}
			if r.ScopeEvidence.ScopeName != r.Grant.ScopeName {
				return fmt.Errorf("%w: scope evidence %q does not match grant scope %q", ErrInvalidReceipt, r.ScopeEvidence.ScopeName, r.Grant.ScopeName)
			}
		}
	}
	if err := r.Usage.Validate(); err != nil {
		return err
	}
	return nil
}

// HeldEntry represents one live Fabrica reservation or unsettled execution hold
// used to evaluate the Revision 5 §6:307 admission accounting invariant.
type HeldEntry struct {
	ReservationID    string         `json:"reservation_id"`
	ScopeName        string         `json:"scope_name,omitempty"`
	OwnerKnown       bool           `json:"owner_known"`
	ScopeRecognized  bool           `json:"scope_recognized"`
	FabricaExpired   bool           `json:"fabrica_expired,omitempty"`
	ExecutionSettled bool           `json:"execution_settled,omitempty"`
	Vector           ResourceVector `json:"vector"`
}

// ComputeHeldUnion computes the deduplicated union of live Fabrica reservations
// and unsettled execution holds keyed by ReservationID (Revision 5 §6:307).
// An expired Fabrica reservation whose execution hold is still unsettled stays
// in the union. Unknown ownership or unrecognized scopes return ErrPoolCordoned.
func ComputeHeldUnion(fabricaActive, unsettledHolds []HeldEntry) (ResourceVector, error) {
	union := make(map[string]ResourceVector, len(fabricaActive)+len(unsettledHolds))
	record := func(e HeldEntry, fromUnsettled bool) error {
		if !e.OwnerKnown || !e.ScopeRecognized {
			return fmt.Errorf("%w: unknown ownership or unrecognized scope for reservation %q", ErrPoolCordoned, e.ReservationID)
		}
		if strings.TrimSpace(e.ReservationID) == "" {
			return fmt.Errorf("%w: held entry missing reservation_id", ErrPoolCordoned)
		}
		if err := e.Vector.Validate(); err != nil {
			return err
		}
		if fromUnsettled && e.ExecutionSettled {
			return nil
		}
		if prev, exists := union[e.ReservationID]; exists {
			if !resourceVectorsEqual(prev, e.Vector) {
				return fmt.Errorf("%w: inconsistent accounting for reservation %q", ErrPoolCordoned, e.ReservationID)
			}
			return nil
		}
		union[e.ReservationID] = e.Vector.Clone()
		return nil
	}
	for _, e := range fabricaActive {
		if err := record(e, false); err != nil {
			return ResourceVector{}, err
		}
	}
	for _, e := range unsettledHolds {
		if err := record(e, true); err != nil {
			return ResourceVector{}, err
		}
	}

	var total ResourceVector
	for _, vec := range union {
		var err error
		total, err = total.Add(vec)
		if err != nil {
			return ResourceVector{}, err
		}
	}
	return total, nil
}

// CheckAdmissionFit enforces the Revision 5 §6:307 admission invariant:
// NewDemand + Union(live Fabrica reservations, unsettled holds) <= EffectiveEnvelope.
func CheckAdmissionFit(envelope ResourceVector, fabricaActive, unsettledHolds []HeldEntry, demand ResourceVector) (fits bool, limiting string, held ResourceVector, err error) {
	if err = envelope.Validate(); err != nil {
		return false, "", ResourceVector{}, err
	}
	if err = demand.Validate(); err != nil {
		return false, "", ResourceVector{}, err
	}
	held, err = ComputeHeldUnion(fabricaActive, unsettledHolds)
	if err != nil {
		return false, "", ResourceVector{}, err
	}
	combined, err := held.Add(demand)
	if err != nil {
		return false, "", held, err
	}
	fits, limiting = combined.FitsIn(envelope)
	return fits, limiting, held, nil
}
