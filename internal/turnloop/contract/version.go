// Package contract defines the frozen v1 shared Go types, interfaces, versioned
// Fari decision vocabulary, test doubles, and golden fixtures for Catena
// Revision 5 (the native every-turn reasoning loop and local Fabrica Commons
// resource economy).
//
// This package is intentionally a pure-stdlib leaf package with zero imports of
// other internal Nectere packages so C-H and I/J can consume it without import
// cycles or dependency drift.
package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const (
	// ContractVersion is the major contract line frozen by Package B.
	ContractVersion = "v1"

	// SchemaVersion identifies JSON/wire payloads conforming to this contract.
	SchemaVersion = "nectere/turnloop-contract/v1"

	// VocabularyVersion identifies the closed Fari decision vocabulary version.
	VocabularyVersion = "nectere/turnloop-fari/v1"

	// MaxFariTextBytes mirrors faric's printable ASCII literal bound so Go
	// wrappers safely normalize untrusted strings before Fari evaluation.
	MaxFariTextBytes = 2048
)

// Sentinel errors returned by contract validation, revision, authority, and
// lifecycle invariants.
var (
	ErrIncompatibleSchema     = errors.New("turnloop/contract: incompatible schema version")
	ErrIncompatibleVocabulary = errors.New("turnloop/contract: incompatible vocabulary version or digest")
	ErrInvalidEvent           = errors.New("turnloop/contract: invalid turn event")
	ErrInvalidSnapshot        = errors.New("turnloop/contract: invalid decision snapshot")
	ErrInvalidDecision        = errors.New("turnloop/contract: invalid decision batch")
	ErrMissingDisposition     = errors.New("turnloop/contract: missing or invalid dimension disposition")
	ErrIncompatibleActions    = errors.New("turnloop/contract: incompatible actions in decision batch")
	ErrActionDependencyCycle  = errors.New("turnloop/contract: cyclic or unresolved action dependency")
	ErrActiveLeaseRewrite     = errors.New("turnloop/contract: active lease cannot be rewritten in place")
	ErrAuthorityDenied        = errors.New("turnloop/contract: caller or actor lacks required authority")
	ErrStalePlanHead          = errors.New("turnloop/contract: stale plan head")
	ErrStaleTaskGeneration    = errors.New("turnloop/contract: stale task lease generation")
	ErrStaleDemandRevision    = errors.New("turnloop/contract: stale demand revision")
	ErrStaleWorkforceRevision = errors.New("turnloop/contract: stale workforce revision")
	ErrStalePoolRevision      = errors.New("turnloop/contract: stale pool revision")
	ErrStaleAuthority         = errors.New("turnloop/contract: stale authority or owner epoch")
	ErrInvalidEnvelope        = errors.New("turnloop/contract: invalid pool resource envelope")
	ErrUnboundedEnvelope      = errors.New("turnloop/contract: unbounded pool envelope without explicit caps")
	ErrInvalidProfile         = errors.New("turnloop/contract: invalid resource profile")
	ErrInvalidExecutionKey    = errors.New("turnloop/contract: invalid execution key or authority")
	ErrRequestConflict        = errors.New("turnloop/contract: execution key reused with conflicting request digest")
	ErrInvalidGrant           = errors.New("turnloop/contract: invalid compute grant tuple")
	ErrIllegalTransition      = errors.New("turnloop/contract: illegal execution lifecycle transition")
	ErrScopeNotEmpty          = errors.New("turnloop/contract: execution scope is not verified empty or gate unsealed")
	ErrLaunchGateSealed       = errors.New("turnloop/contract: launch gate is sealed")
	ErrPoolCordoned           = errors.New("turnloop/contract: pool is cordoned pending reconciliation")
	ErrOwnerUnavailable       = errors.New("turnloop/contract: pool owner unavailable")
	ErrInvalidReceipt         = errors.New("turnloop/contract: invalid terminal receipt")
	ErrPublicSafetyViolation  = errors.New("turnloop/contract: unsafe raw path, identifier, or transcript content in public view")
	ErrRebootInvalidated      = errors.New("turnloop/contract: boot identity changed; prior launch invalidated")
	ErrClockJumpDetected      = errors.New("turnloop/contract: clock inconsistency detected")
	ErrOverflow               = errors.New("turnloop/contract: integer overflow")
)

// ReasonCode is the closed typed reason and disposition vocabulary shared by
// the swarm optimizer and local Fabrica Commons admission.
type ReasonCode string

const (
	ReasonOK                    ReasonCode = "ok"
	ReasonNoChange              ReasonCode = "no_change"
	ReasonNoReadyWork           ReasonCode = "no_ready_work"
	ReasonSerialFrontier        ReasonCode = "serial_frontier"
	ReasonImpossibleProfile     ReasonCode = "impossible_profile"
	ReasonQueueFull             ReasonCode = "queue_full"
	ReasonWaitingCapacity       ReasonCode = "waiting_capacity"
	ReasonWaitingCPU            ReasonCode = "waiting_cpu"
	ReasonWaitingMemory         ReasonCode = "waiting_memory"
	ReasonWaitingAccelerator    ReasonCode = "waiting_accelerator"
	ReasonWaitingCleanup        ReasonCode = "waiting_cleanup"
	ReasonWaitingInput          ReasonCode = "waiting_input"
	ReasonWaitingDependency     ReasonCode = "waiting_dependency"
	ReasonWorkspaceConflict     ReasonCode = "workspace_conflict"
	ReasonQuotaExhausted        ReasonCode = "quota_exhausted"
	ReasonBudgetExhausted       ReasonCode = "budget_exhausted"
	ReasonPinProtected          ReasonCode = "pin_protected"
	ReasonDeadlineUnreachable   ReasonCode = "deadline_unreachable"
	ReasonStaleAuthority        ReasonCode = "stale_authority"
	ReasonStalePlanHead         ReasonCode = "stale_plan_head"
	ReasonStaleDemandRevision   ReasonCode = "stale_demand_revision"
	ReasonStaleWorkforceRev     ReasonCode = "stale_workforce_revision"
	ReasonStaleLeaseGeneration  ReasonCode = "stale_lease_generation"
	ReasonStalePoolRevision     ReasonCode = "stale_pool_revision"
	ReasonRequestConflict       ReasonCode = "request_conflict"
	ReasonOwnerUnavailable      ReasonCode = "owner_unavailable"
	ReasonPoolCordoned          ReasonCode = "pool_cordoned"
	ReasonScopeNotEmpty         ReasonCode = "scope_not_empty"
	ReasonQuarantined           ReasonCode = "quarantined"
	ReasonMissingEvidence       ReasonCode = "missing_evidence"
	ReasonCoverageGap           ReasonCode = "coverage_gap"
	ReasonFallbackDeterministic ReasonCode = "fallback_deterministic"
	ReasonStarvationRisk        ReasonCode = "starvation_risk"
	ReasonAuthorityExceeded     ReasonCode = "authority_exceeded"
	ReasonCacheHit              ReasonCode = "cache_hit"
	ReasonCoalescedFollower     ReasonCode = "coalesced_follower"
	ReasonSponsorRevoked        ReasonCode = "sponsor_revoked"
	ReasonUnknownResult         ReasonCode = "unknown_result"
)

// AllReasonCodes returns the frozen canonical list of valid reason codes.
func AllReasonCodes() []ReasonCode {
	return []ReasonCode{
		ReasonOK, ReasonNoChange, ReasonNoReadyWork, ReasonSerialFrontier,
		ReasonImpossibleProfile, ReasonQueueFull, ReasonWaitingCapacity,
		ReasonWaitingCPU, ReasonWaitingMemory, ReasonWaitingAccelerator,
		ReasonWaitingCleanup, ReasonWaitingInput, ReasonWaitingDependency,
		ReasonWorkspaceConflict, ReasonQuotaExhausted, ReasonBudgetExhausted,
		ReasonPinProtected, ReasonDeadlineUnreachable, ReasonStaleAuthority,
		ReasonStalePlanHead, ReasonStaleDemandRevision, ReasonStaleWorkforceRev,
		ReasonStaleLeaseGeneration, ReasonStalePoolRevision, ReasonRequestConflict,
		ReasonOwnerUnavailable, ReasonPoolCordoned, ReasonScopeNotEmpty,
		ReasonQuarantined, ReasonMissingEvidence, ReasonCoverageGap,
		ReasonFallbackDeterministic, ReasonStarvationRisk, ReasonAuthorityExceeded,
		ReasonCacheHit, ReasonCoalescedFollower, ReasonSponsorRevoked,
		ReasonUnknownResult,
	}
}

// Valid reports whether r is in the closed Fari reason vocabulary.
func (r ReasonCode) Valid() bool {
	res, err := TurnLoopPolicyReasonValid(TurnLoopPolicyReasonValidInput{
		Reason: exactASCII(string(r)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// BlockerKind categorizes why progress or expansion cannot proceed.
type BlockerKind string

const (
	BlockerNone              BlockerKind = "none"
	BlockerCompute           BlockerKind = "compute"
	BlockerEvidence          BlockerKind = "evidence"
	BlockerDependency        BlockerKind = "dependency"
	BlockerPermission        BlockerKind = "permission"
	BlockerStrategy          BlockerKind = "strategy"
	BlockerInput             BlockerKind = "input"
	BlockerQuota             BlockerKind = "quota"
	BlockerWorkspaceConflict BlockerKind = "workspace_conflict"
)

// Valid reports whether b is a supported blocker category.
func (b BlockerKind) Valid() bool {
	switch b {
	case BlockerNone, BlockerCompute, BlockerEvidence, BlockerDependency,
		BlockerPermission, BlockerStrategy, BlockerInput, BlockerQuota,
		BlockerWorkspaceConflict:
		return true
	default:
		return false
	}
}

// PriorityBand defines the ordered contention priority bands frozen in v1.
type PriorityBand string

const (
	PriorityLow      PriorityBand = "low"
	PriorityNormal   PriorityBand = "normal"
	PriorityHigh     PriorityBand = "high"
	PriorityCritical PriorityBand = "critical"
	PriorityUrgent   PriorityBand = "urgent"
)

// AllPriorityBands returns the ordered priority bands from lowest to highest.
func AllPriorityBands() []PriorityBand {
	return []PriorityBand{
		PriorityLow, PriorityNormal, PriorityHigh, PriorityCritical, PriorityUrgent,
	}
}

// Weight returns the Fari-compiled positive contention weight for the band.
func (b PriorityBand) Weight() (int, error) {
	res, err := TurnLoopPolicyPriorityBandWeight(TurnLoopPolicyPriorityBandWeightInput{
		Band: exactASCII(string(b)),
	})
	if err != nil || res.Ruling != "grant" {
		return 0, fmt.Errorf("%w: priority band %q", ErrInvalidDecision, b)
	}
	w, convErr := strconv.Atoi(res.Value)
	if convErr != nil || w <= 0 {
		return 0, fmt.Errorf("%w: invalid compiled weight %q for band %q", ErrInvalidDecision, res.Value, b)
	}
	return w, nil
}

// Valid reports whether b is a valid priority band.
func (b PriorityBand) Valid() bool {
	_, err := b.Weight()
	return err == nil
}

// Rank returns the 0-based order index of b, or -1 if invalid.
func (b PriorityBand) Rank() int {
	switch b {
	case PriorityLow:
		return 0
	case PriorityNormal:
		return 1
	case PriorityHigh:
		return 2
	case PriorityCritical:
		return 3
	case PriorityUrgent:
		return 4
	default:
		return -1
	}
}

// EnforcementMode identifies how the trusted supervisor enforces resource and
// process-tree isolation on a host.
type EnforcementMode string

const (
	EnforcementCgroupV2SystemdBwrap EnforcementMode = "cgroup_v2_systemd_bwrap"
	EnforcementProcessGroupBounded  EnforcementMode = "process_group_bounded"
	EnforcementTestDouble           EnforcementMode = "test_double"
)

// AllEnforcementModes returns the closed list of enforcement modes.
func AllEnforcementModes() []EnforcementMode {
	return []EnforcementMode{
		EnforcementCgroupV2SystemdBwrap,
		EnforcementProcessGroupBounded,
		EnforcementTestDouble,
	}
}

// Valid reports whether m is a known enforcement mode.
func (m EnforcementMode) Valid() bool {
	switch m {
	case EnforcementCgroupV2SystemdBwrap, EnforcementProcessGroupBounded, EnforcementTestDouble:
		return true
	default:
		return false
	}
}

// CheckEnforcementAllowed evaluates the Fari non-Linux fail-closed policy.
func CheckEnforcementAllowed(mode EnforcementMode, hostOS string, allowPGIDFallback bool) error {
	res, err := TurnLoopPolicyEnforcementAllowed(TurnLoopPolicyEnforcementAllowedInput{
		Mode:              exactASCII(string(mode)),
		HostOs:            exactASCII(strings.ToLower(strings.TrimSpace(hostOS))),
		AllowPgidFallback: allowPGIDFallback,
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidGrant, err)
	}
	if res.Ruling != "grant" {
		return fmt.Errorf("%w: enforcement %q on %q rejected (%s)", ErrInvalidGrant, mode, hostOS, res.Reason)
	}
	return nil
}

// WorkClass distinguishes authenticated local execution workloads.
type WorkClass string

const (
	WorkClassBuild        WorkClass = "build"
	WorkClassTest         WorkClass = "test"
	WorkClassVerification WorkClass = "verification"
	WorkClassExecWorker   WorkClass = "exec_worker"
	WorkClassLeaseWorker  WorkClass = "lease_worker"
)

// Valid reports whether c is a supported execution work class.
func (c WorkClass) Valid() bool {
	switch c {
	case WorkClassBuild, WorkClassTest, WorkClassVerification, WorkClassExecWorker, WorkClassLeaseWorker:
		return true
	default:
		return false
	}
}

// MemberRole identifies a swarm member's role for authority checks.
type MemberRole string

const (
	RoleCoordinator MemberRole = "coordinator"
	RoleWorker      MemberRole = "worker"
	RoleVerifier    MemberRole = "verifier"
	RoleExec        MemberRole = "exec"
)

// Valid reports whether r is a valid member role.
func (r MemberRole) Valid() bool {
	switch r {
	case RoleCoordinator, RoleWorker, RoleVerifier, RoleExec:
		return true
	default:
		return false
	}
}

// RuntimeKind identifies the driver or execution adapter emitting a TurnEvent.
type RuntimeKind string

const (
	RuntimeAntigravity RuntimeKind = "antigravity"
	RuntimeClaude      RuntimeKind = "claude"
	RuntimeCodex       RuntimeKind = "codex"
	RuntimeCursor      RuntimeKind = "cursor"
	RuntimeOpenCode    RuntimeKind = "opencode"
	RuntimeVertexMaaS  RuntimeKind = "vertexmaas"
	RuntimeExec        RuntimeKind = "exec"
	RuntimeLeaseWorker RuntimeKind = "leaseworker"
	RuntimeFake        RuntimeKind = "fake"
)

// Valid reports whether r is a supported runtime kind.
func (r RuntimeKind) Valid() bool {
	switch r {
	case RuntimeAntigravity, RuntimeClaude, RuntimeCodex, RuntimeCursor,
		RuntimeOpenCode, RuntimeVertexMaaS, RuntimeExec, RuntimeLeaseWorker,
		RuntimeFake:
		return true
	default:
		return false
	}
}

// EventSource identifies which runtime layer emitted a TurnEvent.
type EventSource string

const (
	SourceDriver      EventSource = "driver"
	SourceHook        EventSource = "hook"
	SourceExec        EventSource = "exec"
	SourceLeaseWorker EventSource = "leaseworker"
	SourceWakeRouter  EventSource = "wake_router"
	SourcePoolOwner   EventSource = "pool_owner"
	SourceClock       EventSource = "clock"
)

// Valid reports whether s is a supported event source.
func (s EventSource) Valid() bool {
	switch s {
	case SourceDriver, SourceHook, SourceExec, SourceLeaseWorker,
		SourceWakeRouter, SourcePoolOwner, SourceClock:
		return true
	default:
		return false
	}
}

// TurnPhase identifies the lifecycle boundary at which evaluation triggers.
type TurnPhase string

const (
	PhaseStartup         TurnPhase = "startup"
	PhasePreTurn         TurnPhase = "pre_turn"
	PhaseCheckpoint      TurnPhase = "checkpoint"
	PhasePostTurn        TurnPhase = "post_turn"
	PhaseFailed          TurnPhase = "failed"
	PhaseInterrupted     TurnPhase = "interrupted"
	PhaseCapacityRelease TurnPhase = "capacity_release"
	PhaseDemandChange    TurnPhase = "demand_change"
	PhaseDeadlineAging   TurnPhase = "deadline_aging"
	PhasePressureChange  TurnPhase = "pressure_change"
	PhaseCancellation    TurnPhase = "cancellation"
)

// Valid reports whether p is a known turn or event trigger phase.
func (p TurnPhase) Valid() bool {
	switch p {
	case PhaseStartup, PhasePreTurn, PhaseCheckpoint, PhasePostTurn,
		PhaseFailed, PhaseInterrupted, PhaseCapacityRelease,
		PhaseDemandChange, PhaseDeadlineAging, PhasePressureChange,
		PhaseCancellation:
		return true
	default:
		return false
	}
}

// IsNonTurnTrigger reports whether p is a capacity/lifecycle trigger that can
// reconsider parked swarms without minting a model turn.
func (p TurnPhase) IsNonTurnTrigger() bool {
	switch p {
	case PhaseCapacityRelease, PhaseDemandChange, PhaseDeadlineAging,
		PhasePressureChange, PhaseCancellation:
		return true
	default:
		return false
	}
}

// AuthorityMode indicates whether an action may auto-apply or requires approval.
type AuthorityMode string

const (
	AuthorityAutoApply    AuthorityMode = "auto_apply"
	AuthorityProposalOnly AuthorityMode = "proposal_only"
)

// Valid reports whether m is a valid authority mode.
func (m AuthorityMode) Valid() bool {
	return m == AuthorityAutoApply || m == AuthorityProposalOnly
}

// CallerKind identifies an architectural component in the Revision 5 §3/§4
// authority matrix.
type CallerKind string

const (
	CallerRunner     CallerKind = "runner"
	CallerPoolOwner  CallerKind = "pool_owner"
	CallerSupervisor CallerKind = "supervisor"
	CallerObserver   CallerKind = "observer"
	CallerOptimizer  CallerKind = "optimizer"
	CallerMemoria    CallerKind = "memoria"
)

// AuthorityOperation names a privileged or read-only operation in the pool
// authority matrix.
type AuthorityOperation string

const (
	OpSubmit            AuthorityOperation = "submit"
	OpCancel            AuthorityOperation = "cancel"
	OpWatch             AuthorityOperation = "watch"
	OpPublishDemand     AuthorityOperation = "publish_demand"
	OpAdmit             AuthorityOperation = "admit"
	OpCommitGrant       AuthorityOperation = "commit_grant"
	OpReleaseFabrica    AuthorityOperation = "release_fabrica"
	OpCordon            AuthorityOperation = "cordon"
	OpRotateIncarnation AuthorityOperation = "rotate_incarnation"
	OpConsumeStart      AuthorityOperation = "consume_start"
	OpReportScopeState  AuthorityOperation = "report_scope_state"
	OpCloseHold         AuthorityOperation = "close_hold"
	OpReadStatus        AuthorityOperation = "read_status"
	OpRecommend         AuthorityOperation = "recommend"
	OpAdvise            AuthorityOperation = "advise"
)

// CheckCallerAuthority enforces the Fari-compiled Revision 5 §3/§4 authority matrix.
func CheckCallerAuthority(caller CallerKind, op AuthorityOperation) error {
	res, err := TurnLoopPolicyCallerAuthority(TurnLoopPolicyCallerAuthorityInput{
		CallerKind: exactASCII(string(caller)),
		Operation:  exactASCII(string(op)),
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAuthorityDenied, err)
	}
	if res.Ruling != "grant" || res.Value != "allowed" {
		return fmt.Errorf("%w: caller %q cannot perform %q (%s)", ErrAuthorityDenied, caller, op, res.Reason)
	}
	return nil
}

// PolicySourceSHA256 returns the exact SHA-256 digest of policy.fari compiled
// into policy_gen.go.
func PolicySourceSHA256() string {
	return (TurnLoopPolicyDimensionValidResult{}).SourceSHA256()
}

// VocabularyDigest returns the deterministic SHA-256 commitment over the
// schema version, vocabulary version, compiled Fari policy digest, and all
// closed vocabulary tables.
func VocabularyDigest() string {
	payload := struct {
		Schema       string              `json:"schema"`
		Vocabulary   string              `json:"vocabulary"`
		PolicySHA    string              `json:"policy_sha256"`
		Dimensions   []Dimension         `json:"dimensions"`
		Dispositions []DispositionStatus `json:"dispositions"`
		Actions      []ActionKind        `json:"actions"`
		Reasons      []ReasonCode        `json:"reasons"`
		ExecStates   []ExecutionState    `json:"exec_states"`
		Bands        []PriorityBand      `json:"priority_bands"`
		Enforcement  []EnforcementMode   `json:"enforcement_modes"`
	}{
		Schema:       SchemaVersion,
		Vocabulary:   VocabularyVersion,
		PolicySHA:    PolicySourceSHA256(),
		Dimensions:   AllDimensions(),
		Dispositions: AllDispositionStatuses(),
		Actions:      AllActionKinds(),
		Reasons:      AllReasonCodes(),
		ExecStates:   AllExecutionStates(),
		Bands:        AllPriorityBands(),
		Enforcement:  AllEnforcementModes(),
	}
	digest, err := canonicalSHA256(payload)
	if err != nil {
		panic("turnloop/contract: marshal vocabulary digest: " + err.Error())
	}
	return digest
}

// CheckVersionCompatibility validates incoming schema, vocabulary, and optional
// vocabulary digest commitments. Empty digest skips digest pinning only when
// requireDigest is false.
func CheckVersionCompatibility(schema, vocab, digest string, requireDigest bool) error {
	if schema != SchemaVersion {
		return fmt.Errorf("%w: got %q, want %q", ErrIncompatibleSchema, schema, SchemaVersion)
	}
	if vocab != VocabularyVersion {
		return fmt.Errorf("%w: got %q, want %q", ErrIncompatibleVocabulary, vocab, VocabularyVersion)
	}
	wantDigest := VocabularyDigest()
	if digest == "" {
		if requireDigest {
			return fmt.Errorf("%w: missing vocabulary digest (want %s)", ErrIncompatibleVocabulary, wantDigest)
		}
		return nil
	}
	if digest != wantDigest {
		return fmt.Errorf("%w: digest %q does not match %q", ErrIncompatibleVocabulary, digest, wantDigest)
	}
	return nil
}

// exactASCII maps non-ASCII or over-long strings to a reserved sentinel "!"
// that never matches any Fari literal, matching nectere/internal/faritext.Exact.
func exactASCII(s string) string {
	if len(s) > MaxFariTextBytes {
		return "!"
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return "!"
		}
	}
	return s
}

func canonicalSHA256(v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}
