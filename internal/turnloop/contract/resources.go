package contract

import (
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract/internal/resw5"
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

const (
	maxF5ContractAccels  = 128
	maxF5HeldEntries     = 128
	maxF5HeldEntryAccels = 32
)

func contractClampStr(s string, maxBytes int) string {
	s = strings.ToValidUTF8(s, "!")
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func contractPreserveSpaceEdge(s string, maxBytes int) string {
	trimmed := strings.TrimSpace(s)
	if s != trimmed && len(s) > maxBytes {
		return " " + strings.TrimSpace(contractClampStr(trimmed, maxBytes-1))
	}
	return contractClampStr(s, maxBytes)
}

func toF5Accels(xs []AcceleratorReq) []F5AccelReq {
	if len(xs) == 0 {
		return nil
	}
	out := make([]F5AccelReq, len(xs))
	for i, a := range xs {
		out[i] = F5AccelReq{
			Model:      contractPreserveSpaceEdge(a.Model, 128),
			Count:      a.Count,
			MinVramMib: a.MinVRAMMiB,
		}
	}
	return out
}

func fromF5Accels(xs []F5AccelReq) []AcceleratorReq {
	if len(xs) == 0 {
		return nil
	}
	out := make([]AcceleratorReq, len(xs))
	for i, a := range xs {
		out[i] = AcceleratorReq{
			Model:      a.Model,
			Count:      a.Count,
			MinVRAMMiB: a.MinVramMib,
		}
	}
	return out
}

func contractErr(code, msg string) error {
	var sentinel error
	switch code {
	case "overflow":
		sentinel = ErrOverflow
	case "invalid_envelope":
		sentinel = ErrInvalidEnvelope
	case "unbounded_envelope":
		sentinel = ErrUnboundedEnvelope
	case "invalid_execution_key":
		sentinel = ErrInvalidExecutionKey
	case "incompatible_schema":
		sentinel = ErrIncompatibleSchema
	case "invalid_grant":
		sentinel = ErrInvalidGrant
	case "reboot_invalidated":
		sentinel = ErrRebootInvalidated
	case "clock_jump":
		sentinel = ErrClockJumpDetected
	case "stale_authority":
		sentinel = ErrStaleAuthority
	case "invalid_receipt":
		sentinel = ErrInvalidReceipt
	case "scope_not_empty":
		sentinel = ErrScopeNotEmpty
	case "pool_cordoned":
		sentinel = ErrPoolCordoned
	case "stale_demand_revision":
		sentinel = ErrStaleDemandRevision
	case "request_conflict":
		sentinel = ErrRequestConflict
	case "invalid_decision":
		sentinel = ErrInvalidDecision
	case "invalid_event":
		sentinel = ErrInvalidEvent
	case "invalid_snapshot":
		sentinel = ErrInvalidSnapshot
	case "public_safety":
		sentinel = ErrPublicSafetyViolation
	case "missing_disposition":
		sentinel = ErrMissingDisposition
	case "stale_plan_head":
		sentinel = ErrStalePlanHead
	case "stale_workforce_revision":
		sentinel = ErrStaleWorkforceRevision
	case "stale_pool_revision":
		sentinel = ErrStalePoolRevision
	case "stale_task_generation":
		sentinel = ErrStaleTaskGeneration
	case "active_lease_rewrite":
		sentinel = ErrActiveLeaseRewrite
	case "authority_denied":
		sentinel = ErrAuthorityDenied
	case "incompatible_actions":
		sentinel = ErrIncompatibleActions
	case "action_dependency_cycle":
		sentinel = ErrActionDependencyCycle
	case "incompatible_vocabulary":
		sentinel = ErrIncompatibleVocabulary
	default:
		sentinel = ErrInvalidProfile
	}
	return fmt.Errorf("%w: %s", sentinel, msg)
}

func contractErrCodeMsg(err error) (string, string) {
	if err == nil {
		return "", ""
	}
	msg := contractClampStr(err.Error(), 256)
	switch {
	case errIs(err, ErrOverflow):
		return "overflow", msg
	case errIs(err, ErrInvalidEnvelope):
		return "invalid_envelope", msg
	case errIs(err, ErrUnboundedEnvelope):
		return "unbounded_envelope", msg
	case errIs(err, ErrInvalidExecutionKey):
		return "invalid_execution_key", msg
	case errIs(err, ErrIncompatibleSchema):
		return "incompatible_schema", msg
	case errIs(err, ErrInvalidGrant):
		return "invalid_grant", msg
	case errIs(err, ErrRebootInvalidated):
		return "reboot_invalidated", msg
	case errIs(err, ErrClockJumpDetected):
		return "clock_jump", msg
	case errIs(err, ErrStaleAuthority):
		return "stale_authority", msg
	case errIs(err, ErrInvalidReceipt):
		return "invalid_receipt", msg
	case errIs(err, ErrScopeNotEmpty):
		return "scope_not_empty", msg
	case errIs(err, ErrPoolCordoned):
		return "pool_cordoned", msg
	case errIs(err, ErrStaleDemandRevision):
		return "stale_demand_revision", msg
	case errIs(err, ErrRequestConflict):
		return "request_conflict", msg
	case errIs(err, ErrInvalidDecision):
		return "invalid_decision", msg
	default:
		return "invalid_profile", msg
	}
}

func errIs(err, target error) bool {
	for e := err; e != nil; {
		if e == target {
			return true
		}
		type unwrapper interface{ Unwrap() error }
		u, ok := e.(unwrapper)
		if !ok {
			return false
		}
		e = u.Unwrap()
	}
	return false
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

// Validate verifies non-negative finite dimensions and valid accelerator counts via Fari 5.
func (v ResourceVector) Validate() error {
	if len(v.Accelerators) > maxF5ContractAccels {
		return fmt.Errorf("%w: accelerator count %d exceeds limit %d", ErrInvalidProfile, len(v.Accelerators), maxF5ContractAccels)
	}
	res, err := TryAppResourceVectorValidate(v.CPUMilli, v.MemoryMiB, toF5Accels(v.Accelerators))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidProfile, err)
	}
	if !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
	}
	return nil
}

// Add returns the overflow-checked sum of v and other via Fari 5.
func (v ResourceVector) Add(other ResourceVector) (ResourceVector, error) {
	if len(v.Accelerators) > maxF5ContractAccels || len(other.Accelerators) > maxF5ContractAccels {
		return ResourceVector{}, fmt.Errorf("%w: accelerator count exceeds limit %d", ErrInvalidProfile, maxF5ContractAccels)
	}
	res, err := TryAppResourceVectorAdd(
		v.CPUMilli, v.MemoryMiB, toF5Accels(v.Accelerators),
		other.CPUMilli, other.MemoryMiB, toF5Accels(other.Accelerators),
	)
	if err != nil {
		return ResourceVector{}, fmt.Errorf("%w: %v", ErrInvalidProfile, err)
	}
	if !res.Ok {
		return ResourceVector{}, contractErr(res.ErrCode, res.Msg)
	}
	return ResourceVector{
		CPUMilli:     res.CpuMilli,
		MemoryMiB:    res.MemoryMib,
		Accelerators: fromF5Accels(res.Accels),
	}, nil
}

// FitsIn reports whether v fits within avail across all enforced dimensions via Fari 5.
func (v ResourceVector) FitsIn(avail ResourceVector) (fits bool, limiting string) {
	if len(v.Accelerators) > maxF5ContractAccels || len(avail.Accelerators) > maxF5ContractAccels {
		if v.CPUMilli < 0 || avail.CPUMilli < 0 || v.CPUMilli > avail.CPUMilli {
			return false, "cpu_milli"
		}
		if v.MemoryMiB < 0 || avail.MemoryMiB < 0 || v.MemoryMiB > avail.MemoryMiB {
			return false, "memory_mib"
		}
		return false, "accelerator"
	}
	res, err := TryAppResourceVectorFitsIn(
		v.CPUMilli, v.MemoryMiB, toF5Accels(v.Accelerators),
		avail.CPUMilli, avail.MemoryMiB, toF5Accels(avail.Accelerators),
	)
	if err != nil {
		return false, "accelerator"
	}
	return res.Fits, res.Limiting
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

// DerivePoolEnvelope computes min(operatorCaps, parentLimits) per dimension via Fari 5.
func DerivePoolEnvelope(poolID, incarnation string, operatorCaps, parentLimits ResourceVector) (PoolEnvelope, error) {
	if len(operatorCaps.Accelerators) > maxF5ContractAccels || len(parentLimits.Accelerators) > maxF5ContractAccels {
		return PoolEnvelope{}, fmt.Errorf("%w: accelerator count exceeds limit %d", ErrInvalidEnvelope, maxF5ContractAccels)
	}
	res, err := TryAppDerivePoolEnvelope(
		contractClampStr(poolID, 128), contractClampStr(incarnation, 128),
		operatorCaps.CPUMilli, operatorCaps.MemoryMiB, toF5Accels(operatorCaps.Accelerators),
		parentLimits.CPUMilli, parentLimits.MemoryMiB, toF5Accels(parentLimits.Accelerators),
	)
	if err != nil {
		return PoolEnvelope{}, fmt.Errorf("%w: %v", ErrInvalidEnvelope, err)
	}
	if !res.Ok {
		return PoolEnvelope{}, contractErr(res.ErrCode, res.Msg)
	}
	return PoolEnvelope{
		PoolID:          poolID,
		PoolIncarnation: incarnation,
		OperatorCaps:    operatorCaps.Clone(),
		ParentLimits:    parentLimits.Clone(),
		Effective: ResourceVector{
			CPUMilli:     res.CpuMilli,
			MemoryMiB:    res.MemoryMib,
			Accelerators: fromF5Accels(res.Accels),
		},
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
	hdrRes, hdrErr := resw5.TryValidateResourceProfileHeader(
		strings.TrimSpace(p.ProfileID) != "",
		p.ProfileRevision,
		p.WorkClass.Valid(),
	)
	if hdrErr != nil {
		if strings.TrimSpace(p.ProfileID) == "" || p.ProfileRevision == 0 {
			return fmt.Errorf("%w: profile_id and profile_revision >= 1 are required", ErrInvalidProfile)
		}
		if !p.WorkClass.Valid() {
			return fmt.Errorf("%w: unknown work_class %q", ErrInvalidProfile, p.WorkClass)
		}
	} else if !hdrRes.Ok {
		if hdrRes.Msg == "unknown_work_class" {
			return fmt.Errorf("%w: unknown work_class %q", ErrInvalidProfile, p.WorkClass)
		}
		return contractErr(hdrRes.ErrCode, hdrRes.Msg)
	}
	if err := p.Vector.Validate(); err != nil {
		return err
	}
	if canUseResW5ProfileBody(p) {
		fbs := make([]resw5.FallbackEntry, len(p.FallbackProfileIDs))
		for i, fb := range p.FallbackProfileIDs {
			fbs[i] = resw5.FallbackEntry{Id: fb, NonBlank: strings.TrimSpace(fb) != ""}
		}
		if bodyRes, err := resw5.TryValidateResourceProfileBody(
			p.ProfileID, p.Vector.CPUMilli, p.Vector.MemoryMiB, int64(p.MaxRuntime), fbs,
		); err == nil {
			if bodyRes.Ok {
				return nil
			}
			return resourceProfileBodyErr(p, bodyRes)
		}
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

func canUseResW5ProfileBody(p ResourceProfile) bool {
	if len(p.ProfileID) > 256 || !utf8.ValidString(p.ProfileID) || len(p.FallbackProfileIDs) > 64 {
		return false
	}
	for _, fb := range p.FallbackProfileIDs {
		if len(fb) > 256 || !utf8.ValidString(fb) {
			return false
		}
	}
	return true
}

func resourceProfileBodyErr(p ResourceProfile, res resw5.ErrRes) error {
	switch res.Msg {
	case "non_positive_compute":
		return fmt.Errorf("%w: profile %q must specify positive cpu_milli and memory_mib", ErrInvalidProfile, p.ProfileID)
	case "non_positive_max_runtime":
		return fmt.Errorf("%w: profile %q must specify positive max_runtime", ErrInvalidProfile, p.ProfileID)
	case "empty_fallback":
		return fmt.Errorf("%w: profile %q has empty fallback profile ID", ErrInvalidProfile, p.ProfileID)
	case "duplicate_or_self_fallback":
		idx := int(res.BadIndex)
		if idx >= 0 && idx < len(p.FallbackProfileIDs) {
			return fmt.Errorf("%w: profile %q has duplicate or self-referential fallback %q", ErrInvalidProfile, p.ProfileID, p.FallbackProfileIDs[idx])
		}
		return fmt.Errorf("%w: profile %q has duplicate or self-referential fallback", ErrInvalidProfile, p.ProfileID)
	default:
		return contractErr(res.ErrCode, res.Msg)
	}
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

// Validate enforces fail-closed caller authority checks via Fari 5.
func (a CallerAuthority) Validate() error {
	res := AppValidateCallerAuthority(
		contractClampStr(a.PoolID, 128),
		contractClampStr(a.PoolIncarnation, 128),
		contractClampStr(a.RunnerID, 128),
		contractClampStr(a.OperatorPrincipal, 128),
		contractClampStr(a.RootSwarmID, 128),
		contractClampStr(string(a.AuthKind), 32),
		contractClampStr(a.SwarmID, 128),
		contractClampStr(a.TaskID, 128),
		contractClampStr(a.LeaseID, 128),
		a.LeaseGeneration,
		contractClampStr(a.ProtocolID, 128),
		contractClampStr(a.WorkerID, 128),
		contractClampStr(a.GrantDigest, 128),
		contractClampStr(a.LocalRunID, 128),
		contractClampStr(a.AuthorizedBy, 128),
		!a.RunExpiresAt.IsZero(),
		contractClampStr(a.ScopeDigest, 128),
	)
	if !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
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
	if res, err := resw5.TryValidateExecutionKeyBody(strings.TrimSpace(k.InvocationID) != "", k.Attempt); err == nil {
		if !res.Ok {
			return contractErr(res.ErrCode, res.Msg)
		}
		return nil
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

// Validate enforces required identity, digests, exact resource vector, and deadlines via Fari 5.
func (r ExecutionRequest) Validate() error {
	if len(r.Vector.Accelerators) > maxF5ContractAccels {
		return fmt.Errorf("%w: accelerator count %d exceeds limit %d", ErrInvalidProfile, len(r.Vector.Accelerators), maxF5ContractAccels)
	}
	kCode, kMsg := contractErrCodeMsg(r.Key.Validate())
	res, err := TryAppValidateExecRequest(F5ExecRequestInput{
		SchemaVersion:            contractClampStr(r.SchemaVersion, 64),
		KeyErrCode:               kCode,
		KeyErrMsg:                kMsg,
		RecipeDigest:             contractClampStr(r.RecipeDigest, 128),
		InputSnapshotDigest:      contractClampStr(r.InputSnapshotDigest, 128),
		ProfileId:                contractClampStr(r.ProfileID, 128),
		ProfileRevision:          r.ProfileRevision,
		ProfileDigest:            contractClampStr(r.ProfileDigest, 128),
		PermittedScopeDigest:     contractClampStr(r.PermittedScopeDigest, 128),
		CpuMilli:                 r.Vector.CPUMilli,
		MemoryMib:                r.Vector.MemoryMiB,
		Accels:                   toF5Accels(r.Vector.Accelerators),
		MaxRuntimeNs:             int64(r.MaxRuntime),
		HasLatestStartUtc:        !r.LatestStartUTC.IsZero(),
		LatestStartAfterHardStop: !r.LatestStartUTC.IsZero() && r.LatestStartUTC.After(r.HardStopUTC),
		HasHardStopUtc:           !r.HardStopUTC.IsZero(),
		BootDeadlineNs:           int64(r.BootDeadline),
		WorkClass:                contractClampStr(string(r.WorkClass), 32),
		PriorityBand:             contractClampStr(string(r.PriorityBand), 32),
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidProfile, err)
	}
	if !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
	}
	return nil
}

// NormalizedDigest returns the immutable SHA-256 digest bound to ExecutionKey.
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
	if len(got) <= 128 && utf8.ValidString(got) && len(existingDigest) <= 128 && utf8.ValidString(existingDigest) {
		if res, ferr := resw5.TryCheckIdempotentDigest(got, existingDigest); ferr == nil {
			if !res.Ok {
				return fmt.Errorf("%w: existing=%s incoming=%s", ErrRequestConflict, existingDigest, got)
			}
			return nil
		}
	}
	if got != existingDigest {
		return fmt.Errorf("%w: existing=%s incoming=%s", ErrRequestConflict, existingDigest, got)
	}
	return nil
}

// ComputeGrant represents one physical invocation authorization issued by the
// single pool owner (Revision 5 §4:186).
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

// Validate checks every field of the grant authority tuple via Fari 5.
func (g ComputeGrant) Validate() error {
	if len(g.GrantedVector.Accelerators) > maxF5ContractAccels {
		return fmt.Errorf("%w: granted accelerator count %d exceeds limit %d", ErrInvalidGrant, len(g.GrantedVector.Accelerators), maxF5ContractAccels)
	}
	kCode, kMsg := contractErrCodeMsg(g.Key.Validate())
	res, err := TryAppValidateComputeGrant(F5ComputeGrantInput{
		SchemaVersion:     contractClampStr(g.SchemaVersion, 64),
		KeyErrCode:        kCode,
		KeyErrMsg:         kMsg,
		RequestDigest:     contractClampStr(g.RequestDigest, 128),
		ProfileDigest:     contractClampStr(g.ProfileDigest, 128),
		OwnerEpoch:        g.OwnerEpoch,
		ReservationId:     contractClampStr(g.ReservationID, 128),
		FenceToken:        g.FenceToken,
		CpuMilli:          g.GrantedVector.CPUMilli,
		MemoryMib:         g.GrantedVector.MemoryMiB,
		Accels:            toF5Accels(g.GrantedVector.Accelerators),
		HasStartUtc:       !g.StartByUTC.IsZero(),
		HasStopUtc:        !g.StopByUTC.IsZero(),
		StartAfterStopUtc: !g.StartByUTC.IsZero() && !g.StopByUTC.IsZero() && g.StartByUTC.After(g.StopByUTC),
		StartByBootNs:     int64(g.StartByBoot),
		StopByBootNs:      int64(g.StopByBoot),
		BootId:            contractClampStr(g.BootID, 128),
		ScopeName:         contractClampStr(g.ScopeName, 128),
		EnforcementMode:   contractClampStr(string(g.EnforcementMode), 64),
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidGrant, err)
	}
	if !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
	}
	return nil
}

// CheckStartWindow verifies boot identity, boot-scoped elapsed deadline, and UTC limits via Fari 5.
func (g ComputeGrant) CheckStartWindow(nowUTC time.Time, bootID string, bootElapsed time.Duration) error {
	res := AppCheckGrantStartWindow(F5GrantWindowInput{
		GrantBootId:    contractClampStr(g.BootID, 128),
		LiveBootId:     contractClampStr(bootID, 128),
		HasNowUtc:      !nowUTC.IsZero(),
		NowBeforeStart: !nowUTC.IsZero() && nowUTC.Before(g.StartByUTC),
		NowBeforeStop:  !nowUTC.IsZero() && nowUTC.Before(g.StopByUTC),
		BootElapsedNs:  int64(bootElapsed),
		StartByBootNs:  int64(g.StartByBoot),
		StopByBootNs:   int64(g.StopByBoot),
	})
	if !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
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
	if fitResW5AuthTuple(k1, k2, g, other) {
		if ok, err := resw5.TryMatchesAuthorityTuple(resw5.AuthTupleCmpIn{
			K1Ok: true, K1: k1, K2Ok: true, K2: k2,
			Req1: g.RequestDigest, Req2: other.RequestDigest,
			Epoch1: g.OwnerEpoch, Epoch2: other.OwnerEpoch,
			Res1: g.ReservationID, Res2: other.ReservationID,
			Fence1: g.FenceToken, Fence2: other.FenceToken,
			Boot1: g.BootID, Boot2: other.BootID,
			Scope1: g.ScopeName, Scope2: other.ScopeName,
			Pd1: g.ProfileDigest, Pd2: other.ProfileDigest,
		}); err == nil {
			return ok
		}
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

func fitResW5AuthTuple(k1, k2 string, g, other ComputeGrant) bool {
	strs256 := [2]string{k1, k2}
	for _, s := range strs256 {
		if len(s) > 256 || !utf8.ValidString(s) {
			return false
		}
	}
	strs128 := [10]string{
		g.RequestDigest, other.RequestDigest,
		g.ReservationID, other.ReservationID,
		g.BootID, other.BootID,
		g.ScopeName, other.ScopeName,
		g.ProfileDigest, other.ProfileDigest,
	}
	for _, s := range strs128 {
		if len(s) > 128 || !utf8.ValidString(s) {
			return false
		}
	}
	return true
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

// Valid reports whether s is a known execution lifecycle state via Fari 5.
func (s ExecutionState) Valid() bool {
	return AppExecutionStateValid(contractClampStr(string(s), 32))
}

// IsPostReservation reports whether s holds or may hold physical capacity via Fari 5.
func (s ExecutionState) IsPostReservation() bool {
	return AppExecutionStatePostRes(contractClampStr(string(s), 32))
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

// ProvesSafeReuse reports whether capacity held by this scope may be released via Fari 5.
func (e ScopeEmptyEvidence) ProvesSafeReuse() bool {
	return AppScopeEmptyProvesSafeReuse(
		contractClampStr(e.ScopeName, 128),
		contractClampStr(e.BootID, 128),
		e.LaunchGateSealed,
		e.ScopeEmpty,
		int64(e.RemainingProcs),
		!e.VerifiedAtUTC.IsZero(),
		int64(e.VerifiedAtBoot),
		contractClampStr(e.VerificationMethod, 128),
	)
}

// ObservedResourceUsage records actual measured peak CPU/RAM usage.
type ObservedResourceUsage struct {
	Known         bool          `json:"known"`
	PeakCPUMilli  int64         `json:"peak_cpu_milli,omitempty"`
	PeakMemoryMiB int64         `json:"peak_memory_mib,omitempty"`
	CPUDuration   time.Duration `json:"cpu_duration_ns,omitempty"`
	WallDuration  time.Duration `json:"wall_duration_ns,omitempty"`
}

// Validate rejects negative usage counters when Known is true.
func (u ObservedResourceUsage) Validate() error {
	if res, err := resw5.TryValidateObservedUsage(
		u.Known, u.PeakCPUMilli, u.PeakMemoryMiB, int64(u.CPUDuration), int64(u.WallDuration),
	); err == nil {
		if !res.Ok {
			return contractErr(res.ErrCode, res.Msg)
		}
		return nil
	}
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

// Valid reports whether t is a supported termination reason via Fari 5.
func (t TerminationReason) Valid() bool {
	return AppTerminationReasonValid(contractClampStr(string(t), 32))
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

// Validate checks terminal receipt integrity via Fari 5.
func (r TerminalReceipt) Validate() error {
	kCode, kMsg := contractErrCodeMsg(r.Key.Validate())
	var gCode, gMsg, gScope string
	if r.Grant != nil {
		gCode, gMsg = contractErrCodeMsg(r.Grant.Validate())
		gScope = r.Grant.ScopeName
	}
	var scopeName string
	var scopeSafe bool
	if r.ScopeEvidence != nil {
		scopeName = r.ScopeEvidence.ScopeName
		scopeSafe = r.ScopeEvidence.ProvesSafeReuse()
	}
	res := AppValidateTerminalReceipt(F5ReceiptInput{
		SchemaVersion:          contractClampStr(r.SchemaVersion, 64),
		ReceiptId:              contractClampStr(r.ReceiptID, 128),
		KeyErrCode:             kCode,
		KeyErrMsg:              kMsg,
		RequestDigest:          contractClampStr(r.RequestDigest, 128),
		FinalState:             contractClampStr(string(r.FinalState), 32),
		TerminationReason:      contractClampStr(string(r.TerminationReason), 32),
		DispositionValid:       r.Disposition.Valid(),
		HasQueuedUtc:           !r.Lifecycle.QueuedAtUTC.IsZero(),
		HasClosedUtc:           !r.Lifecycle.ClosedAtUTC.IsZero(),
		ClosedBeforeQueued:     !r.Lifecycle.QueuedAtUTC.IsZero() && !r.Lifecycle.ClosedAtUTC.IsZero() && r.Lifecycle.ClosedAtUTC.Before(r.Lifecycle.QueuedAtUTC),
		ClosedAtBootNs:         int64(r.Lifecycle.ClosedAtBoot),
		TaskAcceptanceSeparate: r.TaskAcceptanceSeparate,
		HadGrant:               r.HadGrant,
		GrantPresent:           r.Grant != nil,
		GrantErrCode:           gCode,
		GrantErrMsg:            gMsg,
		ScopeEvidencePresent:   r.ScopeEvidence != nil,
		ScopeEvidenceSafe:      scopeSafe,
		ScopeEvidenceName:      contractClampStr(scopeName, 128),
		GrantScopeName:         contractClampStr(gScope, 128),
		UsageKnown:             r.Usage.Known,
		PeakCpuMilli:           r.Usage.PeakCPUMilli,
		PeakMemoryMib:          r.Usage.PeakMemoryMiB,
		CpuDurationNs:          int64(r.Usage.CPUDuration),
		WallDurationNs:         int64(r.Usage.WallDuration),
	})
	if !res.Ok {
		return contractErr(res.ErrCode, res.Msg)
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

func toF5HeldEntries(fabricaActive, unsettledHolds []HeldEntry) ([]F5HeldEntry, error) {
	if len(fabricaActive)+len(unsettledHolds) > maxF5HeldEntries {
		return nil, fmt.Errorf("%w: held entry count %d exceeds limit %d", ErrInvalidEnvelope, len(fabricaActive)+len(unsettledHolds), maxF5HeldEntries)
	}
	out := make([]F5HeldEntry, 0, len(fabricaActive)+len(unsettledHolds))
	appendAll := func(src []HeldEntry, fromUnsettled bool) error {
		for _, e := range src {
			if len(e.Vector.Accelerators) > maxF5HeldEntryAccels {
				return fmt.Errorf("%w: held entry accelerator count %d exceeds limit %d", ErrInvalidProfile, len(e.Vector.Accelerators), maxF5HeldEntryAccels)
			}
			out = append(out, F5HeldEntry{
				ReservationId:    contractClampStr(e.ReservationID, 128),
				OwnerKnown:       e.OwnerKnown,
				ScopeRecognized:  e.ScopeRecognized,
				ExecutionSettled: e.ExecutionSettled,
				FromUnsettled:    fromUnsettled,
				CpuMilli:         e.Vector.CPUMilli,
				MemoryMib:        e.Vector.MemoryMiB,
				Accels:           toF5Accels(e.Vector.Accelerators),
			})
		}
		return nil
	}
	if err := appendAll(fabricaActive, false); err != nil {
		return nil, err
	}
	if err := appendAll(unsettledHolds, true); err != nil {
		return nil, err
	}
	return out, nil
}

// ComputeHeldUnion computes the deduplicated union of live Fabrica reservations
// and unsettled execution holds keyed by ReservationID via Fari 5.
func ComputeHeldUnion(fabricaActive, unsettledHolds []HeldEntry) (ResourceVector, error) {
	entries, err := toF5HeldEntries(fabricaActive, unsettledHolds)
	if err != nil {
		return ResourceVector{}, err
	}
	res, err := TryAppComputeHeldUnion(entries)
	if err != nil {
		return ResourceVector{}, fmt.Errorf("%w: %v", ErrInvalidEnvelope, err)
	}
	if !res.Ok {
		return ResourceVector{}, contractErr(res.ErrCode, res.Msg)
	}
	return ResourceVector{
		CPUMilli:     res.CpuMilli,
		MemoryMiB:    res.MemoryMib,
		Accelerators: fromF5Accels(res.Accels),
	}, nil
}

// CheckAdmissionFit enforces the Revision 5 §6:307 admission invariant via Fari 5.
func CheckAdmissionFit(envelope ResourceVector, fabricaActive, unsettledHolds []HeldEntry, demand ResourceVector) (fits bool, limiting string, held ResourceVector, err error) {
	if len(envelope.Accelerators) > maxF5ContractAccels || len(demand.Accelerators) > maxF5ContractAccels {
		return false, "", ResourceVector{}, fmt.Errorf("%w: accelerator count exceeds limit %d", ErrInvalidProfile, maxF5ContractAccels)
	}
	entries, eErr := toF5HeldEntries(fabricaActive, unsettledHolds)
	if eErr != nil {
		return false, "", ResourceVector{}, eErr
	}
	res, tErr := TryAppCheckAdmissionFit(
		envelope.CPUMilli, envelope.MemoryMiB, toF5Accels(envelope.Accelerators),
		entries,
		demand.CPUMilli, demand.MemoryMiB, toF5Accels(demand.Accelerators),
	)
	if tErr != nil {
		return false, "", ResourceVector{}, fmt.Errorf("%w: %v", ErrInvalidProfile, tErr)
	}
	held = ResourceVector{
		CPUMilli:     res.HeldCpuMilli,
		MemoryMiB:    res.HeldMemoryMib,
		Accelerators: fromF5Accels(res.HeldAccels),
	}
	if !res.Ok {
		return false, "", held, contractErr(res.ErrCode, res.Msg)
	}
	return res.Fits, res.Limiting, held, nil
}
