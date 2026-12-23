package contextelastic

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	// ContractVersion identifies the Context Elasticity leaf contract line.
	ContractVersion = "v1"

	// SchemaVersion tags JSON payloads conforming to this contract.
	SchemaVersion = "nectere/contextelastic/v1"

	// VocabularyVersion identifies the closed Fari decision vocabulary version.
	VocabularyVersion = "nectere/contextelastic-fari/v1"

	// MaxFariTextBytes bounds printable ASCII strings passed to Fari policies.
	MaxFariTextBytes = 2048
)

// Sentinel errors returned by contract validation, capability checks, and guards.
var (
	ErrInvalidRecord       = errors.New("contextelastic: invalid record")
	ErrInvalidCapability   = errors.New("contextelastic: invalid host capability")
	ErrPolicyDenied        = errors.New("contextelastic: policy denied")
	ErrAuthorityDenied     = errors.New("contextelastic: authority denied")
	ErrIncompatibleVersion = errors.New("contextelastic: incompatible contract or policy version")
	ErrUnsupportedAction   = errors.New("contextelastic: unsupported action for mode, arm, or capabilities")
	ErrInvalidTransition   = errors.New("contextelastic: invalid lifecycle transition")
	ErrOverflow            = errors.New("contextelastic: integer overflow")
)

// Mode controls rollout exposure of Context Elasticity. Default is ModeOff.
type Mode string

const (
	ModeOff        Mode = "off"
	ModeShadow     Mode = "shadow"
	ModeExperiment Mode = "experiment"
	ModeCanary     Mode = "canary"
	ModeActive     Mode = "active"
)

// DefaultMode returns the fail-safe default rollout mode ("off").
func DefaultMode() Mode { return ModeOff }

// AllModes returns all valid rollout modes in ascending exposure order.
func AllModes() []Mode {
	return []Mode{ModeOff, ModeShadow, ModeExperiment, ModeCanary, ModeActive}
}

// OrDefault returns ModeOff when m is empty, otherwise m.
func (m Mode) OrDefault() Mode {
	if m == "" {
		return ModeOff
	}
	return m
}

// Valid reports whether m is in the Fari-compiled closed Mode vocabulary.
func (m Mode) Valid() bool {
	res, err := ContextElasticPolicyModeValid(ContextElasticPolicyModeValidInput{
		Mode: exactASCII(string(m)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// Rank returns 0..4 for off..active, or -1 if invalid.
func (m Mode) Rank() int {
	res, err := ContextElasticPolicyModeRank(ContextElasticPolicyModeRankInput{
		Mode: exactASCII(string(m)),
	})
	if err != nil || res.Ruling != "grant" {
		return -1
	}
	v, convErr := strconv.Atoi(res.Value)
	if convErr != nil {
		return -1
	}
	return v
}

// CanMutate reports whether m permits gated working-set or model transitions.
func (m Mode) CanMutate() bool {
	res, err := ContextElasticPolicyModeAllowsMutation(ContextElasticPolicyModeAllowsMutationInput{
		Mode: exactASCII(string(m)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// Tier classifies working-set blocks in the L0..L4 reversible memory hierarchy.
type Tier string

const (
	TierL0 Tier = "L0" // pinned
	TierL1 Tier = "L1" // hot
	TierL2 Tier = "L2" // warm
	TierL3 Tier = "L3" // cold
	TierL4 Tier = "L4" // persistent
)

// AllTiers returns L0..L4 in canonical priority order.
func AllTiers() []Tier {
	return []Tier{TierL0, TierL1, TierL2, TierL3, TierL4}
}

// Valid reports whether t is in L0..L4 via the compiled Fari policy.
func (t Tier) Valid() bool {
	res, err := ContextElasticPolicyTierValid(ContextElasticPolicyTierValidInput{
		Tier: exactASCII(string(t)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// Rank returns 0..4 for L0..L4, or -1 if invalid.
func (t Tier) Rank() int {
	res, err := ContextElasticPolicyTierRank(ContextElasticPolicyTierRankInput{
		Tier: exactASCII(string(t)),
	})
	if err != nil || res.Ruling != "grant" {
		return -1
	}
	v, convErr := strconv.Atoi(res.Value)
	if convErr != nil {
		return -1
	}
	return v
}

// Label returns the human-readable memory tier name ("pinned".."persistent").
func (t Tier) Label() string {
	switch t {
	case TierL0:
		return "pinned"
	case TierL1:
		return "hot"
	case TierL2:
		return "warm"
	case TierL3:
		return "cold"
	case TierL4:
		return "persistent"
	default:
		return ""
	}
}

// Liveness tracks incremental DAG consumer liveness for a block or group.
type Liveness string

const (
	LivenessPinned     Liveness = "pinned"
	LivenessLive       Liveness = "live"
	LivenessDormant    Liveness = "dormant"
	LivenessSuperseded Liveness = "superseded"
	LivenessUnknown    Liveness = "unknown"
)

// AllLivenessStates returns all valid DAG liveness classifications.
func AllLivenessStates() []Liveness {
	return []Liveness{
		LivenessPinned, LivenessLive, LivenessDormant, LivenessSuperseded, LivenessUnknown,
	}
}

// Valid reports whether l is in the Fari-compiled liveness vocabulary.
func (l Liveness) Valid() bool {
	res, err := ContextElasticPolicyLivenessValid(ContextElasticPolicyLivenessValidInput{
		Liveness: exactASCII(string(l)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// TrustClass classifies provenance trust so untrusted outputs or derived views
// never overwrite authoritative instructions or impersonate primary evidence.
type TrustClass string

const (
	TrustAuthoritative TrustClass = "authoritative"
	TrustVerified      TrustClass = "verified"
	TrustObserved      TrustClass = "observed"
	TrustDerived       TrustClass = "derived"
	TrustUntrusted     TrustClass = "untrusted"
	TrustUnknown       TrustClass = "unknown"
)

// AllTrustClasses returns all valid TrustClass values.
func AllTrustClasses() []TrustClass {
	return []TrustClass{
		TrustAuthoritative, TrustVerified, TrustObserved, TrustDerived, TrustUntrusted, TrustUnknown,
	}
}

// Valid reports whether tc is in the Fari-compiled TrustClass vocabulary.
func (tc TrustClass) Valid() bool {
	res, err := ContextElasticPolicyTrustValid(ContextElasticPolicyTrustValidInput{
		Trust: exactASCII(string(tc)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// MeteringClass isolates token-metered, call-metered, and unknown billing cohorts.
type MeteringClass string

const (
	MeteringToken   MeteringClass = "token"
	MeteringCall    MeteringClass = "call"
	MeteringUnknown MeteringClass = "unknown"
)

// AllMeteringClasses returns all valid MeteringClass values.
func AllMeteringClasses() []MeteringClass {
	return []MeteringClass{MeteringToken, MeteringCall, MeteringUnknown}
}

// Valid reports whether mc is in the Fari-compiled MeteringClass vocabulary.
func (mc MeteringClass) Valid() bool {
	res, err := ContextElasticPolicyMeteringValid(ContextElasticPolicyMeteringValidInput{
		Metering: exactASCII(string(mc)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// NormalizeMeteringClass maps common cohort aliases (such as "wtu" or
// "token_metered") onto the canonical MeteringClass vocabulary.
func NormalizeMeteringClass(raw string) MeteringClass {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "token", "wtu", "token_metered", "tokens":
		return MeteringToken
	case "call", "calls", "call_metered":
		return MeteringCall
	default:
		return MeteringUnknown
	}
}

// ArmID identifies the 2x2x2 factorial experimental cell (A..H) or the
// contemporaneous ProductionRef arm.
type ArmID string

const (
	ArmA             ArmID = "A"
	ArmB             ArmID = "B"
	ArmC             ArmID = "C"
	ArmD             ArmID = "D"
	ArmE             ArmID = "E"
	ArmF             ArmID = "F"
	ArmG             ArmID = "G"
	ArmH             ArmID = "H"
	ArmProductionRef ArmID = "production_ref"
)

// AllArmIDs returns A..H plus production_ref in canonical order.
func AllArmIDs() []ArmID {
	return []ArmID{
		ArmA, ArmB, ArmC, ArmD, ArmE, ArmF, ArmG, ArmH, ArmProductionRef,
	}
}

// Valid reports whether a is in the Fari-compiled ArmID vocabulary.
func (a ArmID) Valid() bool {
	res, err := ContextElasticPolicyArmValid(ContextElasticPolicyArmValidInput{
		Arm: exactASCII(string(a)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// ArmMask freezes the M (model taper), C (post-admission context management),
// A (pre-inclusion admission), and ProductionRef toggles for an ArmID.
type ArmMask struct {
	Arm           ArmID `json:"arm"`
	ModelTaper    bool  `json:"model_taper"`
	ContextManage bool  `json:"context_manage"`
	Admission     bool  `json:"admission"`
	ProductionRef bool  `json:"production_ref,omitempty"`
}

// ArmMaskFor constructs the canonical ArmMask for arm.
func ArmMaskFor(arm ArmID) (ArmMask, error) {
	m, err := TryF5ArmMaskFor(fariUtf8(string(arm), 32))
	if err != nil || !m.Ok {
		return ArmMask{}, fmt.Errorf("%w: unknown arm %q", ErrInvalidRecord, arm)
	}
	return ArmMask{Arm: arm, ModelTaper: m.ModelTaper, ContextManage: m.ContextManage, Admission: m.Admission, ProductionRef: m.ProductionRef}, nil
}

// Validate enforces exact parity between Arm and its boolean factorial switches via Fari.
func (m ArmMask) Validate() error {
	return CheckArmMask(m)
}

// CanonicalDigest returns a deterministic SHA-256 hex digest of m.
func (m ArmMask) CanonicalDigest() (string, error) {
	if err := m.Validate(); err != nil {
		return "", err
	}
	return canonicalSHA256(m)
}

// Clone returns a copy of m.
func (m ArmMask) Clone() ArmMask {
	return m
}

// AllowsAction reports whether this arm mask permits action under the Fari policy.
func (m ArmMask) AllowsAction(action ActionKind) bool {
	if m.Validate() != nil {
		return false
	}
	_, err := CheckArmAllowsAction(m.Arm, action)
	return err == nil
}

// TriggerPoint enumerates the observable execution boundaries where Context
// Elasticity evaluates (never on token deltas, heartbeats, or policy echoes).
type TriggerPoint string

const (
	TriggerPreInclusion        TriggerPoint = "pre_inclusion"
	TriggerPreRequest          TriggerPoint = "pre_request"
	TriggerResultArrival       TriggerPoint = "result_arrival"
	TriggerToolGroupDone       TriggerPoint = "tool_group_done"
	TriggerPostTurn            TriggerPoint = "post_turn"
	TriggerPhaseChange         TriggerPoint = "phase_change"
	TriggerModelChange         TriggerPoint = "model_change"
	TriggerTaskReport          TriggerPoint = "task_report"
	TriggerTaskAccept          TriggerPoint = "task_accept"
	TriggerTaskReject          TriggerPoint = "task_reject"
	TriggerPreClaim            TriggerPoint = "pre_claim"
	TriggerIdleCheckIn         TriggerPoint = "idle_check_in"
	TriggerEvidenceInvalidated TriggerPoint = "evidence_invalidated"
	TriggerDissent             TriggerPoint = "dissent"
	TriggerRestoreRequest      TriggerPoint = "restore_request"
	TriggerEmergencyStop       TriggerPoint = "emergency_stop"
)

// AllTriggerPoints returns all closed TriggerPoint values.
func AllTriggerPoints() []TriggerPoint {
	return []TriggerPoint{
		TriggerPreInclusion, TriggerPreRequest, TriggerResultArrival, TriggerToolGroupDone,
		TriggerPostTurn, TriggerPhaseChange, TriggerModelChange, TriggerTaskReport,
		TriggerTaskAccept, TriggerTaskReject, TriggerPreClaim, TriggerIdleCheckIn,
		TriggerEvidenceInvalidated, TriggerDissent, TriggerRestoreRequest, TriggerEmergencyStop,
	}
}

// Valid reports whether tp is in the Fari-compiled TriggerPoint vocabulary.
func (tp TriggerPoint) Valid() bool {
	res, err := ContextElasticPolicyTriggerValid(ContextElasticPolicyTriggerValidInput{
		Trigger: exactASCII(string(tp)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// ActionKind enumerates the closed decision space for Context Elasticity.
type ActionKind string

const (
	ActionKeep            ActionKind = "keep"
	ActionDefer           ActionKind = "defer"
	ActionAdmit           ActionKind = "admit"
	ActionDemote          ActionKind = "demote"
	ActionProject         ActionKind = "project"
	ActionCompact         ActionKind = "compact"
	ActionRotate          ActionKind = "rotate"
	ActionRestore         ActionKind = "restore"
	ActionChangeEffort    ActionKind = "change_effort"
	ActionChangeModel     ActionKind = "change_model"
	ActionEscalate        ActionKind = "escalate"
	ActionJointTransition ActionKind = "joint_transition"
	ActionBlock           ActionKind = "block"
)

// AllActionKinds returns the closed list of ActionKind values.
func AllActionKinds() []ActionKind {
	return []ActionKind{
		ActionKeep, ActionDefer, ActionAdmit, ActionDemote, ActionProject,
		ActionCompact, ActionRotate, ActionRestore, ActionChangeEffort,
		ActionChangeModel, ActionEscalate, ActionJointTransition, ActionBlock,
	}
}

// Valid reports whether a is in the Fari-compiled ActionKind vocabulary.
func (a ActionKind) Valid() bool {
	res, err := ContextElasticPolicyActionValid(ContextElasticPolicyActionValidInput{
		Action: exactASCII(string(a)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// BlockOpKind identifies an individual block-level working-set operation.
type BlockOpKind string

const (
	BlockOpKeep      BlockOpKind = "keep"
	BlockOpAdmitFull BlockOpKind = "admit_full"
	BlockOpAdmitView BlockOpKind = "admit_view"
	BlockOpDedupe    BlockOpKind = "dedupe"
	BlockOpPromote   BlockOpKind = "promote"
	BlockOpDemote    BlockOpKind = "demote"
	BlockOpRestore   BlockOpKind = "restore"
	BlockOpProject   BlockOpKind = "project"
	BlockOpBlock     BlockOpKind = "block"
)

// AllBlockOpKinds returns all closed BlockOpKind values.
func AllBlockOpKinds() []BlockOpKind {
	return []BlockOpKind{
		BlockOpKeep, BlockOpAdmitFull, BlockOpAdmitView, BlockOpDedupe,
		BlockOpPromote, BlockOpDemote, BlockOpRestore, BlockOpProject, BlockOpBlock,
	}
}

// Valid reports whether k is in the Fari-compiled BlockOpKind vocabulary.
func (k BlockOpKind) Valid() bool {
	res, err := ContextElasticPolicyBlockOpValid(ContextElasticPolicyBlockOpValidInput{
		Op: exactASCII(string(k)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// TokenProvenance records how a block's token estimate was obtained.
type TokenProvenance string

const (
	TokenProvExactProvider  TokenProvenance = "exact_provider"
	TokenProvTokenizerExact TokenProvenance = "tokenizer_exact"
	TokenProvCharHeuristic  TokenProvenance = "char_heuristic"
	TokenProvUnknown        TokenProvenance = "unknown"
)

// AllTokenProvenances returns all closed TokenProvenance values.
func AllTokenProvenances() []TokenProvenance {
	return []TokenProvenance{
		TokenProvExactProvider, TokenProvTokenizerExact, TokenProvCharHeuristic, TokenProvUnknown,
	}
}

// Valid reports whether p is in the Fari-compiled TokenProvenance vocabulary.
func (p TokenProvenance) Valid() bool {
	res, err := ContextElasticPolicyTokenProvenanceValid(ContextElasticPolicyTokenProvenanceValidInput{
		Provenance: exactASCII(string(p)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// ReasonCode identifies why a candidate was chosen, blocked, deferred, or abstained.
type ReasonCode string

const (
	ReasonOK                    ReasonCode = "ok"
	ReasonNoChange              ReasonCode = "no_change"
	ReasonModeOff               ReasonCode = "mode_off"
	ReasonShadowOnly            ReasonCode = "shadow_only"
	ReasonArmDisallowed         ReasonCode = "arm_disallowed"
	ReasonBreakEvenWin          ReasonCode = "break_even_win"
	ReasonBreakEvenLoss         ReasonCode = "break_even_loss"
	ReasonWarmShortTail         ReasonCode = "warm_short_tail"
	ReasonCacheCold             ReasonCode = "cache_cold"
	ReasonCachePreserved        ReasonCode = "cache_preserved"
	ReasonPinProtected          ReasonCode = "pin_protected"
	ReasonActiveGroupProtected  ReasonCode = "active_group_protected"
	ReasonMissingEvidence       ReasonCode = "missing_evidence"
	ReasonCoverageGap           ReasonCode = "coverage_gap"
	ReasonUnsupportedHost       ReasonCode = "unsupported_host"
	ReasonCapabilityMissing     ReasonCode = "capability_missing"
	ReasonUnknownCostOrCache    ReasonCode = "unknown_cost_or_cache"
	ReasonWindowLimit           ReasonCode = "window_limit"
	ReasonBudgetExhausted       ReasonCode = "budget_exhausted"
	ReasonQuotaExhausted        ReasonCode = "quota_exhausted"
	ReasonRestoreRequested      ReasonCode = "restore_requested"
	ReasonRestoreCooldown       ReasonCode = "restore_cooldown"
	ReasonRepeatedMiss          ReasonCode = "repeated_miss"
	ReasonEvidenceInvalidated   ReasonCode = "evidence_invalidated"
	ReasonDissentReopened       ReasonCode = "dissent_reopened"
	ReasonReworkDetected        ReasonCode = "rework_detected"
	ReasonAuthorityDenied       ReasonCode = "authority_denied"
	ReasonScopeViolation        ReasonCode = "scope_violation"
	ReasonStaleRevision         ReasonCode = "stale_revision"
	ReasonUnsafeBoundary        ReasonCode = "unsafe_boundary"
	ReasonStreamingActive       ReasonCode = "streaming_active"
	ReasonPendingReviewOrVote   ReasonCode = "pending_review_or_vote"
	ReasonAmbiguousOutcome      ReasonCode = "ambiguous_outcome"
	ReasonEmergencyStop         ReasonCode = "emergency_stop"
	ReasonFallbackDeterministic ReasonCode = "fallback_deterministic"
	ReasonUncertainBenefit      ReasonCode = "uncertain_benefit"
	ReasonCallMeteredGuard      ReasonCode = "call_metered_guard"
	ReasonEscalationRescue      ReasonCode = "escalation_rescue"
	ReasonIrrecoverableSource   ReasonCode = "irrecoverable_source"
	ReasonHardLimitSplitNeeded  ReasonCode = "hard_limit_split_needed"
)

// AllReasonCodes returns all closed ReasonCode values in canonical order.
func AllReasonCodes() []ReasonCode {
	return []ReasonCode{
		ReasonOK, ReasonNoChange, ReasonModeOff, ReasonShadowOnly, ReasonArmDisallowed,
		ReasonBreakEvenWin, ReasonBreakEvenLoss, ReasonWarmShortTail, ReasonCacheCold,
		ReasonCachePreserved, ReasonPinProtected, ReasonActiveGroupProtected,
		ReasonMissingEvidence, ReasonCoverageGap, ReasonUnsupportedHost,
		ReasonCapabilityMissing, ReasonUnknownCostOrCache, ReasonWindowLimit,
		ReasonBudgetExhausted, ReasonQuotaExhausted, ReasonRestoreRequested,
		ReasonRestoreCooldown, ReasonRepeatedMiss, ReasonEvidenceInvalidated,
		ReasonDissentReopened, ReasonReworkDetected, ReasonAuthorityDenied,
		ReasonScopeViolation, ReasonStaleRevision, ReasonUnsafeBoundary,
		ReasonStreamingActive, ReasonPendingReviewOrVote, ReasonAmbiguousOutcome,
		ReasonEmergencyStop, ReasonFallbackDeterministic, ReasonUncertainBenefit,
		ReasonCallMeteredGuard, ReasonEscalationRescue, ReasonIrrecoverableSource,
		ReasonHardLimitSplitNeeded,
	}
}

// Valid reports whether r is in the Fari-compiled ReasonCode vocabulary.
func (r ReasonCode) Valid() bool {
	res, err := ContextElasticPolicyReasonValid(ContextElasticPolicyReasonValidInput{
		Reason: exactASCII(string(r)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// EffectState models the monotonic confirmation lifecycle of a Context Elasticity decision.
type EffectState string

const (
	EffectProposed     EffectState = "proposed"
	EffectEligible     EffectState = "eligible"
	EffectDispatched   EffectState = "dispatched"
	EffectAcknowledged EffectState = "acknowledged"
	EffectConfirmed    EffectState = "confirmed"
	EffectUnchanged    EffectState = "unchanged"
	EffectStale        EffectState = "stale"
	EffectFailed       EffectState = "failed"
	EffectUnknown      EffectState = "unknown"
)

// AllEffectStates returns all closed EffectState values.
func AllEffectStates() []EffectState {
	return []EffectState{
		EffectProposed, EffectEligible, EffectDispatched, EffectAcknowledged,
		EffectConfirmed, EffectUnchanged, EffectStale, EffectFailed, EffectUnknown,
	}
}

// Valid reports whether s is in the Fari-compiled EffectState vocabulary.
func (s EffectState) Valid() bool {
	res, err := ContextElasticPolicyEffectStateValid(ContextElasticPolicyEffectStateValidInput{
		State: exactASCII(string(s)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// IsTerminal reports whether s is an immutable terminal receipt outcome.
func (s EffectState) IsTerminal() bool {
	ok, err := TryF5EffectStateIsTerminal(fariUtf8(string(s), 32))
	return err == nil && ok
}

// ScopeHandle is an opaque, revocable, zero-retention-aware reference handle.
// Content digests never act as access grants; every materialization revalidates
// scope, role, purpose, expiry, and revocation.
type ScopeHandle struct {
	HandleID      string     `json:"handle_id"`
	ScopeID       string     `json:"scope_id"`
	SourceKind    string     `json:"source_kind"`
	SourceVersion uint64     `json:"source_version"`
	OriginRole    string     `json:"origin_role"`
	Purpose       string     `json:"purpose"`
	Trust         TrustClass `json:"trust"`
	ZeroRetention bool       `json:"zero_retention,omitempty"`
	NoStore       bool       `json:"no_store,omitempty"`
	ExpiresAt     time.Time  `json:"expires_at,omitempty"`
	Revoked       bool       `json:"revoked,omitempty"`
}

// Validate checks opaque identifiers, trust class, and positive source version.
func (h ScopeHandle) Validate() error {
	if err := validateRequiredOpaqueTokens([]opaqueField{
		{"scope_handle.handle_id", h.HandleID}, {"scope_handle.scope_id", h.ScopeID},
		{"scope_handle.source_kind", h.SourceKind}, {"scope_handle.purpose", h.Purpose},
	}); err != nil {
		return err
	}
	res, err := TryF5ValidateScopeHandleCore(h.SourceVersion, checkRoleValid(h.OriginRole), h.Trust.Valid())
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !res.Ok {
		return ceF5Err(res.ErrKind, res.Message)
	}
	return nil
}

// CanMaterialize reauthorizes handle access against live caller scope, role, purpose, and time.
func (h ScopeHandle) CanMaterialize(now time.Time, callerScopeID, callerRole, callerPurpose string) error {
	if err := h.Validate(); err != nil {
		return err
	}
	exp := !h.ExpiresAt.IsZero() && (now.IsZero() || !now.Before(h.ExpiresAt))
	res, err := TryF5CanMaterializeScopeHandle(h.Revoked, exp, callerScopeID != "" && callerScopeID == h.ScopeID,
		checkRoleValid(callerRole), fariUtf8(callerRole, 32), callerPurpose != "" && callerPurpose == h.Purpose)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAuthorityDenied, err)
	}
	if !res.Ok {
		return ceF5Err(res.ErrKind, res.Message)
	}
	return nil
}

// CanonicalDigest returns a deterministic SHA-256 hex digest of h.
func (h ScopeHandle) CanonicalDigest() (string, error) {
	if err := h.Validate(); err != nil {
		return "", err
	}
	return canonicalSHA256(h)
}

// Clone returns a deep copy of h.
func (h ScopeHandle) Clone() ScopeHandle {
	return h
}

// BlockMeta describes one immutable versioned block in the working-set inventory.
// Private source locators stay outside this record.
type BlockMeta struct {
	BlockID          string          `json:"block_id"`
	Scope            ScopeHandle     `json:"scope"`
	SourceKind       string          `json:"source_kind"`
	SourceVersion    uint64          `json:"source_version"`
	Role             string          `json:"role"`
	OriginalPosition int             `json:"original_position"`
	ProtocolGroupID  string          `json:"protocol_group_id,omitempty"`
	TokenEstimate    int64           `json:"token_estimate"`
	TokenProvenance  TokenProvenance `json:"token_provenance"`
	FirstSeenTurn    uint64          `json:"first_seen_turn"`
	LastSeenTurn     uint64          `json:"last_seen_turn"`
	LastExplicitUse  uint64          `json:"last_explicit_use"`
	FirstSeenAt      time.Time       `json:"first_seen_at"`
	LastSeenAt       time.Time       `json:"last_seen_at"`
	ReferenceIDs     []string        `json:"reference_ids,omitempty"`
	PinReasons       []string        `json:"pin_reasons,omitempty"`
	Tier             Tier            `json:"tier"`
	Liveness         Liveness        `json:"liveness"`
	Freshness        uint64          `json:"freshness"`
	ExpiresAt        time.Time       `json:"expires_at,omitempty"`
	RestoreAvailable bool            `json:"restore_available"`
	Trust            TrustClass      `json:"trust"`
	SupersedesID     string          `json:"supersedes_id,omitempty"`
	Shortened        bool            `json:"shortened,omitempty"`
	OriginalTokens   int64           `json:"original_tokens,omitempty"`
}

// Validate enforces structural, privacy, pin-protection, and provenance invariants.
func (b BlockMeta) Validate() error {
	if err := validateRequiredOpaqueTokens([]opaqueField{{"block_meta.block_id", b.BlockID}, {"block_meta.source_kind", b.SourceKind}, {"block_meta.role", b.Role}}); err != nil {
		return err
	}
	if err := b.Scope.Validate(); err != nil {
		return fmt.Errorf("block_meta.scope: %w", err)
	}
	res, err := TryF5ValidateBlockMetaCore(F5BlockMetaValIn{
		SourceVersion: b.SourceVersion, OriginalPosition: int64(b.OriginalPosition), TokenEstimate: b.TokenEstimate, OriginalTokens: b.OriginalTokens,
		Shortened: b.Shortened, TokenProvValid: b.TokenProvenance.Valid(), FirstSeenTurn: b.FirstSeenTurn, LastSeenTurn: b.LastSeenTurn,
		LastBeforeFirstAt: !b.FirstSeenAt.IsZero() && !b.LastSeenAt.IsZero() && b.LastSeenAt.Before(b.FirstSeenAt),
		TierValid: b.Tier.Valid(), Tier: fariUtf8(string(b.Tier), 16), LivenessValid: b.Liveness.Valid(),
		Liveness: fariUtf8(string(b.Liveness), 32), TrustValid: b.Trust.Valid(), HasPins: len(b.PinReasons) > 0,
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !res.Ok {
		return ceF5Err(res.ErrKind, res.Message)
	}
	if err := validateOptionalOpaqueTokens([]opaqueField{{"block_meta.protocol_group_id", b.ProtocolGroupID}, {"block_meta.supersedes_id", b.SupersedesID}}); err != nil {
		return err
	}
	if err := validateOpaqueSlice("block_meta.reference_ids", b.ReferenceIDs); err != nil {
		return err
	}
	return validateOpaqueSlice("block_meta.pin_reasons", b.PinReasons)
}

// CanonicalDigest returns a deterministic SHA-256 hex digest of b.
func (b BlockMeta) CanonicalDigest() (string, error) {
	if err := b.Validate(); err != nil {
		return "", err
	}
	return canonicalSHA256(b)
}

// Clone returns a deep copy of b with independent slices.
func (b BlockMeta) Clone() BlockMeta {
	out := b
	out.Scope = b.Scope.Clone()
	out.ReferenceIDs = slices.Clone(b.ReferenceIDs)
	out.PinReasons = slices.Clone(b.PinReasons)
	return out
}

// ContextSnapshot freezes trusted runtime revisions, coverage, and working-set
// metrics for one evaluation cycle, binding by ID/digest to a v1 decision
// snapshot without mutating its v1 digest.
type ContextSnapshot struct {
	SchemaVersion          string        `json:"schema_version"`
	VocabularyVersion      string        `json:"vocabulary_version"`
	VocabularyDigest       string        `json:"vocabulary_digest"`
	SnapshotID             string        `json:"snapshot_id"`
	TriggerPoint           TriggerPoint  `json:"trigger_point"`
	EventID                string        `json:"event_id"`
	StreamSeq              uint64        `json:"stream_seq"`
	SessionIncarnation     string        `json:"session_incarnation"`
	ScopeID                string        `json:"scope_id"`
	TaskID                 string        `json:"task_id"`
	TaskGeneration         uint64        `json:"task_generation"`
	LogicalTurn            uint64        `json:"logical_turn"`
	ToolRound              uint64        `json:"tool_round"`
	NodePhase              string        `json:"node_phase"`
	PlanHead               string        `json:"plan_head"`
	AuthorityEpoch         uint64        `json:"authority_epoch"`
	PolicyRevision         string        `json:"policy_revision"`
	ModelRevision          string        `json:"model_revision"`
	PriceRevision          string        `json:"price_revision"`
	CapabilityRevision     uint64        `json:"capability_revision"`
	WorkingSetRevision     uint64        `json:"working_set_revision"`
	BudgetRevision         uint64        `json:"budget_revision"`
	Mode                   Mode          `json:"mode"`
	Arm                    ArmMask       `json:"arm"`
	Metering               MeteringClass `json:"metering_class"`
	HostSurface            HostSurface   `json:"host_surface"`
	Role                   string        `json:"role"`
	TurnDecisionSnapshotID string        `json:"turn_decision_snapshot_id,omitempty"`
	TurnDecisionDigest     string        `json:"turn_decision_digest,omitempty"`
	ObservedCoveragePct    int           `json:"observed_coverage_pct"`
	CoverageGaps           []string      `json:"coverage_gaps,omitempty"`
	UnknownFields          []string      `json:"unknown_fields,omitempty"`
	ActiveBlockCount       int           `json:"active_block_count"`
	ActiveTokensEstimate   int64         `json:"active_tokens_estimate"`
	HardWindowTokens       int64         `json:"hard_window_tokens"`
	ElasticTargetTokens    int64         `json:"elastic_target_tokens"`
	ObservedAt             time.Time     `json:"observed_at"`
	TrustedSource          bool          `json:"trusted_source"`
}

// Validate checks schema/vocabulary versions, revisions, bounds, privacy, and trust.
func (s ContextSnapshot) Validate() error {
	if err := CheckVersionCompatibility(s.SchemaVersion, s.VocabularyVersion, s.VocabularyDigest, true); err != nil {
		return err
	}
	if err := validateRequiredOpaqueTokens([]opaqueField{
		{"snapshot.snapshot_id", s.SnapshotID}, {"snapshot.event_id", s.EventID}, {"snapshot.session_incarnation", s.SessionIncarnation},
		{"snapshot.scope_id", s.ScopeID}, {"snapshot.task_id", s.TaskID}, {"snapshot.node_phase", s.NodePhase},
		{"snapshot.plan_head", s.PlanHead}, {"snapshot.policy_revision", s.PolicyRevision}, {"snapshot.model_revision", s.ModelRevision}, {"snapshot.price_revision", s.PriceRevision},
	}); err != nil {
		return err
	}
	if err := s.Arm.Validate(); err != nil {
		return err
	}
	if err := validateOptionalOpaqueTokens([]opaqueField{{"snapshot.turn_decision_snapshot_id", s.TurnDecisionSnapshotID}}); err != nil {
		return err
	}
	if err := validateOpaqueSlice("snapshot.coverage_gaps", s.CoverageGaps); err != nil {
		return err
	}
	if err := validateOpaqueSlice("snapshot.unknown_fields", s.UnknownFields); err != nil {
		return err
	}
	res, err := TryF5ValidateContextSnapshotCore(F5SnapshotValIn{
		TriggerValid: s.TriggerPoint.Valid(), ModeValid: s.Mode.Valid(), MeteringValid: s.Metering.Valid(),
		HostSurfaceValid: s.HostSurface.Valid(), RoleValid: checkRoleValid(s.Role),
		TurnDigestOk: s.TurnDecisionDigest == "" || isLowerHex64(s.TurnDecisionDigest),
		ObservedCoveragePct: int64(s.ObservedCoveragePct), ActiveBlockCount: int64(s.ActiveBlockCount),
		ActiveTokensEstimate: s.ActiveTokensEstimate, HardWindowTokens: s.HardWindowTokens,
		ElasticTargetTokens: s.ElasticTargetTokens, ObservedAtZero: s.ObservedAt.IsZero(), TrustedSource: s.TrustedSource,
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !res.Ok {
		return ceF5Err(res.ErrKind, res.Message)
	}
	return nil
}

// CanonicalDigest returns a deterministic SHA-256 hex digest of s.
func (s ContextSnapshot) CanonicalDigest() (string, error) {
	if err := s.Validate(); err != nil {
		return "", err
	}
	return canonicalSHA256(s)
}

// Clone returns a deep copy of s.
func (s ContextSnapshot) Clone() ContextSnapshot {
	out := s
	out.Arm = s.Arm.Clone()
	out.CoverageGaps = slices.Clone(s.CoverageGaps)
	out.UnknownFields = slices.Clone(s.UnknownFields)
	return out
}

// BlockOp describes one ordered operation on a versioned block or complete protocol group.
type BlockOp struct {
	Op              BlockOpKind `json:"op"`
	BlockID         string      `json:"block_id"`
	ProtocolGroupID string      `json:"protocol_group_id,omitempty"`
	FromTier        Tier        `json:"from_tier,omitempty"`
	ToTier          Tier        `json:"to_tier,omitempty"`
	SourceVersion   uint64      `json:"source_version"`
	BeforeTokens    int64       `json:"before_tokens"`
	AfterTokens     int64       `json:"after_tokens"`
	PreservesGroup  bool        `json:"preserves_group"`
	RestoreHandleID string      `json:"restore_handle_id,omitempty"`
	Shortened       bool        `json:"shortened,omitempty"`
}

// Validate checks block operation invariants including L0 pin and group preservation.
func (op BlockOp) Validate() error {
	if err := ValidateOpaqueToken("block_op.block_id", op.BlockID, true); err != nil {
		return err
	}
	res, err := TryF5ValidateBlockOpCore(F5BlockOpValIn{
		Op: fariUtf8(string(op.Op), 32), OpValid: op.Op.Valid(),
		FromTier: fariUtf8(string(op.FromTier), 16), FromValid: op.FromTier.Valid(),
		ToTier: fariUtf8(string(op.ToTier), 16), ToValid: op.ToTier.Valid(),
		SourceVersion: op.SourceVersion, BeforeTokens: op.BeforeTokens, AfterTokens: op.AfterTokens,
		PreservesGroup: op.PreservesGroup, Shortened: op.Shortened, HasRestoreHandle: strings.TrimSpace(op.RestoreHandleID) != "",
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !res.Ok {
		return ceF5Err(res.ErrKind, res.Message)
	}
	return validateOptionalOpaqueTokens([]opaqueField{{"block_op.protocol_group_id", op.ProtocolGroupID}, {"block_op.restore_handle_id", op.RestoreHandleID}})
}

// CanonicalDigest returns a deterministic SHA-256 hex digest of op.
func (op BlockOp) CanonicalDigest() (string, error) {
	if err := op.Validate(); err != nil {
		return "", err
	}
	return canonicalSHA256(op)
}

// Clone returns a copy of op.
func (op BlockOp) Clone() BlockOp {
	return op
}

// Int64Range represents an inclusive non-negative interval [Min, Max].
type Int64Range struct {
	Min int64 `json:"min"`
	Max int64 `json:"max"`
}

// Validate checks 0 <= Min <= Max.
func (r Int64Range) Validate(field string) error {
	if r.Min < 0 || r.Max < r.Min {
		return fmt.Errorf("%w: %s invalid range [%d,%d]", ErrInvalidRecord, field, r.Min, r.Max)
	}
	return nil
}

// CostEstimate captures the decomposed expected remaining cost components over
// the same task horizon, separating first changed call from warm follow-ups.
type CostEstimate struct {
	InferenceUnits   float64 `json:"inference_units"`
	CacheUnits       float64 `json:"cache_units"`
	CompactionUnits  float64 `json:"compaction_units"`
	RetrievalUnits   float64 `json:"retrieval_units"`
	ReworkUnits      float64 `json:"rework_units"`
	TotalUnits       float64 `json:"total_units"`
	FirstCallUnits   float64 `json:"first_call_units"`
	WarmFollowUnits  float64 `json:"warm_follow_units"`
	ConservativeSave float64 `json:"conservative_save"`
	ConservativeCost float64 `json:"conservative_cost"`
	UnknownPricing   bool    `json:"unknown_pricing,omitempty"`
}

// Validate ensures all numeric estimates are finite and non-negative where required.
func (c CostEstimate) Validate() error {
	res, err := TryF5ValidateCostEstimate(F5CostEstData{
		InferenceUnits: c.InferenceUnits, CacheUnits: c.CacheUnits, CompactionUnits: c.CompactionUnits,
		RetrievalUnits: c.RetrievalUnits, ReworkUnits: c.ReworkUnits, TotalUnits: c.TotalUnits,
		FirstCallUnits: c.FirstCallUnits, WarmFollowUnits: c.WarmFollowUnits,
		ConservativeSave: c.ConservativeSave, ConservativeCost: c.ConservativeCost, UnknownPricing: c.UnknownPricing,
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !res.Ok {
		return ceF5Err(res.ErrKind, res.Message)
	}
	return nil
}

// SafetyPreconditions pins the optimistic concurrency revisions and boundary
// guards rechecked immediately before executing a candidate.
type SafetyPreconditions struct {
	ExpectedPlanHead           string `json:"expected_plan_head"`
	ExpectedAuthorityEpoch     uint64 `json:"expected_authority_epoch"`
	ExpectedTaskGeneration     uint64 `json:"expected_task_generation"`
	ExpectedWorkingSetRevision uint64 `json:"expected_working_set_revision"`
	ExpectedBudgetRevision     uint64 `json:"expected_budget_revision"`
	RequiresNonStreaming       bool   `json:"requires_non_streaming"`
	RequiresCompleteToolGroups bool   `json:"requires_complete_tool_groups"`
	RequiresIdleBoundary       bool   `json:"requires_idle_boundary,omitempty"`
	RequiresCleanLease         bool   `json:"requires_clean_lease,omitempty"`
}

// Validate ensures pinned plan head is privacy-safe when specified.
func (p SafetyPreconditions) Validate() error {
	if p.ExpectedPlanHead != "" {
		if err := ValidateOpaqueToken("preconditions.expected_plan_head", p.ExpectedPlanHead, true); err != nil {
			return err
		}
	}
	return nil
}

// Candidate represents one admissible alternative scored against unchanged behavior.
type Candidate struct {
	CandidateID          string              `json:"candidate_id"`
	Action               ActionKind          `json:"action"`
	TargetModel          string              `json:"target_model,omitempty"`
	TargetEffort         string              `json:"target_effort,omitempty"`
	BlockOps             []BlockOp           `json:"block_ops,omitempty"`
	RetainedPrefix       Int64Range          `json:"retained_prefix_tokens"`
	PredictedFutureCalls Int64Range          `json:"predicted_future_calls"`
	PredictedReuse       Int64Range          `json:"predicted_reuse_tokens"`
	EstimatedCost        CostEstimate        `json:"estimated_cost"`
	Confidence           float64             `json:"confidence"`
	Preconditions        SafetyPreconditions `json:"preconditions"`
	FallbackAction       ActionKind          `json:"fallback_action"`
	IsUnchanged          bool                `json:"is_unchanged,omitempty"`
	RequiredCaps         []CapabilityFlag    `json:"required_capabilities,omitempty"`
}

// Validate verifies candidate vocabulary, bounds, operations, and preconditions.
func (c Candidate) Validate() error {
	if err := ValidateOpaqueToken("candidate.candidate_id", c.CandidateID, true); err != nil {
		return err
	}
	if err := validateOptionalOpaqueTokens([]opaqueField{{"candidate.target_model", c.TargetModel}, {"candidate.target_effort", c.TargetEffort}}); err != nil {
		return err
	}
	allCaps := true
	for _, cf := range c.RequiredCaps {
		if !cf.Valid() {
			allCaps = false
			break
		}
	}
	res, err := TryF5ValidateCandidateCore(F5CandidateValIn{
		ActionValid: c.Action.Valid(), FallbackValid: c.FallbackAction.Valid(),
		RetMin: c.RetainedPrefix.Min, RetMax: c.RetainedPrefix.Max,
		CallsMin: c.PredictedFutureCalls.Min, CallsMax: c.PredictedFutureCalls.Max,
		ReuseMin: c.PredictedReuse.Min, ReuseMax: c.PredictedReuse.Max,
		Cost: F5CostEstData{
			InferenceUnits: c.EstimatedCost.InferenceUnits, CacheUnits: c.EstimatedCost.CacheUnits, CompactionUnits: c.EstimatedCost.CompactionUnits,
			RetrievalUnits: c.EstimatedCost.RetrievalUnits, ReworkUnits: c.EstimatedCost.ReworkUnits, TotalUnits: c.EstimatedCost.TotalUnits,
			FirstCallUnits: c.EstimatedCost.FirstCallUnits, WarmFollowUnits: c.EstimatedCost.WarmFollowUnits,
			ConservativeSave: c.EstimatedCost.ConservativeSave, ConservativeCost: c.EstimatedCost.ConservativeCost, UnknownPricing: c.EstimatedCost.UnknownPricing,
		},
		Confidence: c.Confidence, AllCapsValid: allCaps,
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !res.Ok {
		return ceF5Err(res.ErrKind, res.Message)
	}
	if err := c.Preconditions.Validate(); err != nil {
		return err
	}
	for i, op := range c.BlockOps {
		if err := op.Validate(); err != nil {
			return fmt.Errorf("candidate.block_ops[%d]: %w", i, err)
		}
	}
	return nil
}

// CanonicalDigest returns a deterministic SHA-256 hex digest of c.
func (c Candidate) CanonicalDigest() (string, error) {
	if err := c.Validate(); err != nil {
		return "", err
	}
	return canonicalSHA256(c)
}

// Clone returns a deep copy of c.
func (c Candidate) Clone() Candidate {
	out := c
	if c.BlockOps != nil {
		out.BlockOps = make([]BlockOp, len(c.BlockOps))
		for i, op := range c.BlockOps {
			out.BlockOps[i] = op.Clone()
		}
	}
	out.RequiredCaps = slices.Clone(c.RequiredCaps)
	return out
}

// ObservedEstimateSplit explicitly separates measured usage fields from modeled estimates.
type ObservedEstimateSplit struct {
	ObservedInputTokens      int64    `json:"observed_input_tokens"`
	ObservedCachedTokens     int64    `json:"observed_cached_tokens"`
	ObservedOutputTokens     int64    `json:"observed_output_tokens"`
	EstimatedSavingsTokens   int64    `json:"estimated_savings_tokens"`
	EstimatedSavingsUnits    float64  `json:"estimated_savings_units"`
	EstimatedIncrementalCost float64  `json:"estimated_incremental_cost"`
	ObservedFields           []string `json:"observed_fields,omitempty"`
	EstimatedFields          []string `json:"estimated_fields,omitempty"`
}

// Validate checks bounds and public-safe field annotations.
func (o ObservedEstimateSplit) Validate() error {
	res, err := TryF5ValidateObservedSplitCore(o.ObservedInputTokens, o.ObservedCachedTokens, o.ObservedOutputTokens, o.EstimatedSavingsUnits, o.EstimatedIncrementalCost)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !res.Ok {
		return ceF5Err(res.ErrKind, res.Message)
	}
	if err := validateOpaqueSlice("telemetry.observed_fields", o.ObservedFields); err != nil {
		return err
	}
	return validateOpaqueSlice("telemetry.estimated_fields", o.EstimatedFields)
}

// Clone returns a deep copy of o.
func (o ObservedEstimateSplit) Clone() ObservedEstimateSplit {
	out := o
	out.ObservedFields = slices.Clone(o.ObservedFields)
	out.EstimatedFields = slices.Clone(o.EstimatedFields)
	return out
}

// Decision records one deterministic, redacted, revision-bound Context Elasticity choice.
type Decision struct {
	SchemaVersion       string                `json:"schema_version"`
	VocabularyVersion   string                `json:"vocabulary_version"`
	VocabularyDigest    string                `json:"vocabulary_digest"`
	DecisionID          string                `json:"decision_id"`
	ScopeID             string                `json:"scope_id"`
	EventID             string                `json:"event_id"`
	SnapshotID          string                `json:"snapshot_id"`
	SnapshotDigest      string                `json:"snapshot_digest"`
	TriggerPoint        TriggerPoint          `json:"trigger_point"`
	Mode                Mode                  `json:"mode"`
	Arm                 ArmMask               `json:"arm"`
	PolicyRevision      string                `json:"policy_revision"`
	SelectedCandidate   Candidate             `json:"selected_candidate"`
	ReasonCodes         []ReasonCode          `json:"reason_codes"`
	Telemetry           ObservedEstimateSplit `json:"telemetry"`
	TargetWorkingSetRev uint64                `json:"target_working_set_rev"`
	Deadline            time.Time             `json:"deadline"`
	RequiredCaps        []CapabilityFlag      `json:"required_capabilities,omitempty"`
	ShadowOnly          bool                  `json:"shadow_only"`
	Summary             string                `json:"summary"`
	CreatedAt           time.Time             `json:"created_at"`
}

// ComputeDecisionID produces a deterministic stable identity from scope, event,
// input snapshot digest, policy revision, and factorial arm.
func ComputeDecisionID(scopeID, eventID, snapshotDigest, policyRevision string, arm ArmID) (string, error) {
	if err := ValidateOpaqueToken("scope_id", scopeID, true); err != nil {
		return "", err
	}
	if err := ValidateOpaqueToken("event_id", eventID, true); err != nil {
		return "", err
	}
	if !isLowerHex64(snapshotDigest) {
		return "", fmt.Errorf("%w: snapshot_digest must be 64 lowercase hex chars", ErrInvalidRecord)
	}
	if err := ValidateOpaqueToken("policy_revision", policyRevision, true); err != nil {
		return "", err
	}
	if !arm.Valid() {
		return "", fmt.Errorf("%w: invalid arm %q", ErrInvalidRecord, arm)
	}
	raw := strings.Join([]string{scopeID, eventID, snapshotDigest, policyRevision, string(arm)}, "\x00")
	sum := sha256.Sum256([]byte(raw))
	return "dec_" + hex.EncodeToString(sum[:16]), nil
}

// Validate checks schema/vocabulary, decision identity, arm/mode consistency,
// capabilities, privacy/redaction, and deadlines.
func (d Decision) Validate() error {
	if err := CheckVersionCompatibility(d.SchemaVersion, d.VocabularyVersion, d.VocabularyDigest, true); err != nil {
		return err
	}
	if err := validateRequiredOpaqueTokens([]opaqueField{
		{"decision.decision_id", d.DecisionID}, {"decision.scope_id", d.ScopeID}, {"decision.event_id", d.EventID},
		{"decision.snapshot_id", d.SnapshotID}, {"decision.policy_revision", d.PolicyRevision},
	}); err != nil {
		return err
	}
	if err := d.Arm.Validate(); err != nil {
		return err
	}
	if err := d.SelectedCandidate.Validate(); err != nil {
		return err
	}
	allReasonsOK := true
	for _, rc := range d.ReasonCodes {
		if !rc.Valid() {
			allReasonsOK = false
			break
		}
	}
	allCapsOK := true
	for _, c := range d.RequiredCaps {
		if !c.Valid() {
			allCapsOK = false
			break
		}
	}
	res, err := TryF5ValidateDecisionCore(F5DecisionValIn{
		SnapshotDigestOk: isLowerHex64(d.SnapshotDigest), TriggerValid: d.TriggerPoint.Valid(), ModeValid: d.Mode.Valid(),
		ModeCanMutate: d.Mode.CanMutate(), ShadowOnly: d.ShadowOnly, SelectedActionIsRestore: d.SelectedCandidate.Action == ActionRestore,
		ArmAllowsAction: d.Arm.AllowsAction(d.SelectedCandidate.Action), ReasonCount: int64(len(d.ReasonCodes)),
		AllReasonsValid: allReasonsOK, CreatedOrDeadlineBad: d.CreatedAt.IsZero() || d.Deadline.IsZero() || d.Deadline.Before(d.CreatedAt), AllCapsValid: allCapsOK,
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !res.Ok {
		return ceF5Err(res.ErrKind, res.Message)
	}
	if err := d.Telemetry.Validate(); err != nil {
		return err
	}
	return ValidateRedactedText("decision.summary", d.Summary)
}

// CanonicalDigest returns a deterministic SHA-256 hex digest of d.
func (d Decision) CanonicalDigest() (string, error) {
	if err := d.Validate(); err != nil {
		return "", err
	}
	return canonicalSHA256(d)
}

// Clone returns a deep copy of d.
func (d Decision) Clone() Decision {
	out := d
	out.Arm = d.Arm.Clone()
	out.SelectedCandidate = d.SelectedCandidate.Clone()
	out.ReasonCodes = slices.Clone(d.ReasonCodes)
	out.Telemetry = d.Telemetry.Clone()
	out.RequiredCaps = slices.Clone(d.RequiredCaps)
	return out
}

// UsageCounters captures observed provider token/cache counters with explicit
// normalization flags so cached or thinking tokens are never double-counted.
type UsageCounters struct {
	InputTokens           int64 `json:"input_tokens"`
	UncachedInputTokens   int64 `json:"uncached_input_tokens"`
	CacheReadTokens       int64 `json:"cache_read_tokens"`
	CacheWriteTokens      int64 `json:"cache_write_tokens"`
	OutputTokens          int64 `json:"output_tokens"`
	ThinkingTokens        int64 `json:"thinking_tokens"`
	ProviderCacheObserved bool  `json:"provider_cache_observed"`
	TotalsIncludeCached   bool  `json:"totals_include_cached"`
	TotalsIncludeThinking bool  `json:"totals_include_thinking"`
}

// Validate enforces non-negative counter invariants.
func (u UsageCounters) Validate() error {
	if ok, err := TryF5ValidateUsageCounters(u.InputTokens, u.UncachedInputTokens, u.CacheReadTokens, u.CacheWriteTokens, u.OutputTokens, u.ThinkingTokens); err != nil || !ok {
		return fmt.Errorf("%w: usage counters must be >= 0", ErrInvalidRecord)
	}
	return nil
}

// EffectReceipt tracks confirmation and downstream outcome attribution for a decision.
// A local projection may confirm Locally without claiming a provider cache hit.
type EffectReceipt struct {
	SchemaVersion      string         `json:"schema_version"`
	ReceiptID          string         `json:"receipt_id"`
	DecisionID         string         `json:"decision_id"`
	ScopeID            string         `json:"scope_id"`
	Action             ActionKind     `json:"action"`
	State              EffectState    `json:"state"`
	Reason             ReasonCode     `json:"reason"`
	Mode               Mode           `json:"mode"`
	Arm                ArmID          `json:"arm"`
	HostSurface        HostSurface    `json:"host_surface"`
	BeforeProjectionID string         `json:"before_projection_id,omitempty"`
	AfterProjectionID  string         `json:"after_projection_id,omitempty"`
	BeforeTokens       int64          `json:"before_tokens"`
	AfterTokens        int64          `json:"after_tokens"`
	BeforeBytes        int64          `json:"before_bytes"`
	AfterBytes         int64          `json:"after_bytes"`
	LocalProjected     bool           `json:"local_projected"`
	ActualUsage        *UsageCounters `json:"actual_usage,omitempty"`
	Metering           MeteringClass  `json:"metering_class"`
	Latency            time.Duration  `json:"latency_ns"`
	Model              string         `json:"model,omitempty"`
	RetriedActions     int            `json:"retried_actions"`
	RestoreCount       int            `json:"restore_count"`
	DissentCount       int            `json:"dissent_count"`
	Accepted           *bool          `json:"accepted,omitempty"`
	Source             string         `json:"source"`
	ObservationHorizon string         `json:"observation_horizon"`
	Summary            string         `json:"summary,omitempty"`
	RecordedAt         time.Time      `json:"recorded_at"`
}

// Validate checks receipt schema, IDs, lifecycle state, usage bounds, and privacy.
func (r EffectReceipt) Validate() error {
	if r.SchemaVersion != SchemaVersion {
		return fmt.Errorf("%w: receipt schema %q", ErrIncompatibleVersion, r.SchemaVersion)
	}
	if err := validateRequiredOpaqueTokens([]opaqueField{
		{"receipt.receipt_id", r.ReceiptID}, {"receipt.decision_id", r.DecisionID}, {"receipt.scope_id", r.ScopeID},
		{"receipt.source", r.Source}, {"receipt.observation_horizon", r.ObservationHorizon},
	}); err != nil {
		return err
	}
	if err := validateOptionalOpaqueTokens([]opaqueField{{"receipt.before_projection_id", r.BeforeProjectionID}, {"receipt.after_projection_id", r.AfterProjectionID}, {"receipt.model", r.Model}}); err != nil {
		return err
	}
	res, err := TryF5ValidateEffectReceiptCore(F5ReceiptValIn{
		ActionValid: r.Action.Valid(), StateValid: r.State.Valid(), ReasonValid: r.Reason.Valid(), ModeValid: r.Mode.Valid(),
		ArmValid: r.Arm.Valid(), HostSurfaceValid: r.HostSurface.Valid(), MeteringValid: r.Metering.Valid(),
		BeforeTokens: r.BeforeTokens, AfterTokens: r.AfterTokens, BeforeBytes: r.BeforeBytes, AfterBytes: r.AfterBytes,
		LatencyNs: int64(r.Latency), RetriedActions: int64(r.RetriedActions), RestoreCount: int64(r.RestoreCount),
		DissentCount: int64(r.DissentCount), RecordedAtZero: r.RecordedAt.IsZero(),
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !res.Ok {
		return ceF5Err(res.ErrKind, res.Message)
	}
	if r.ActualUsage != nil {
		if err := r.ActualUsage.Validate(); err != nil {
			return err
		}
	}
	if r.Summary != "" {
		return ValidatePublicText("receipt.summary", r.Summary)
	}
	return nil
}

func ceF5Err(kind, msg string) error {
	switch kind {
	case "policy":
		return fmt.Errorf("%w: %s", ErrPolicyDenied, msg)
	case "authority":
		return fmt.Errorf("%w: %s", ErrAuthorityDenied, msg)
	case "unsupported":
		return fmt.Errorf("%w: %s", ErrUnsupportedAction, msg)
	case "capability":
		return fmt.Errorf("%w: %s", ErrInvalidCapability, msg)
	case "transition":
		return fmt.Errorf("%w: %s", ErrInvalidTransition, msg)
	case "exceeded":
		return fmt.Errorf("%w: %s", ErrBudgetExceeded, msg)
	case "overflow":
		return ErrOverflow
	default:
		return fmt.Errorf("%w: %s", ErrInvalidRecord, msg)
	}
}

// CanonicalDigest returns a deterministic SHA-256 hex digest of r.
func (r EffectReceipt) CanonicalDigest() (string, error) {
	if err := r.Validate(); err != nil {
		return "", err
	}
	return canonicalSHA256(r)
}

// Clone returns a deep copy of r.
func (r EffectReceipt) Clone() EffectReceipt {
	out := r
	if r.ActualUsage != nil {
		u := *r.ActualUsage
		out.ActualUsage = &u
	}
	if r.Accepted != nil {
		acc := *r.Accepted
		out.Accepted = &acc
	}
	return out
}

type opaqueField struct {
	name string
	val  string
}

func validateRequiredOpaqueTokens(fields []opaqueField) error {
	for _, f := range fields {
		if err := ValidateOpaqueToken(f.name, f.val, true); err != nil {
			return err
		}
	}
	return nil
}

func validateOptionalOpaqueTokens(fields []opaqueField) error {
	for _, f := range fields {
		if f.val != "" {
			if err := ValidateOpaqueToken(f.name, f.val, true); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateOpaqueSlice(field string, items []string) error {
	for i, item := range items {
		if err := ValidateOpaqueToken(fmt.Sprintf("%s[%d]", field, i), item, true); err != nil {
			return err
		}
	}
	return nil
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
	ok, err := TryF5IsLowerHex64(fariUtf8(s, 128))
	return err == nil && ok
}
