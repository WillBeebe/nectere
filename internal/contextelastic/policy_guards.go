package contextelastic

import (
	"fmt"
	"strings"
	"sync"
	"time"
)

var (
	vocabDigestOnce sync.Once
	vocabDigestVal  string
)

// PolicySourceSHA256 returns the exact SHA-256 digest of policy.fari compiled into policy_gen.go.
func PolicySourceSHA256() string {
	return (ContextElasticPolicyModeValidResult{}).SourceSHA256()
}

// VocabularyDigest returns a deterministic SHA-256 commitment over the contract
// schema version, Fari vocabulary version, compiled policy SHA-256, and all
// closed vocabulary lists.
func VocabularyDigest() string {
	vocabDigestOnce.Do(func() {
		payload := struct {
			Schema          string            `json:"schema"`
			Vocabulary      string            `json:"vocabulary"`
			PolicySHA       string            `json:"policy_sha256"`
			Modes           []Mode            `json:"modes"`
			Tiers           []Tier            `json:"tiers"`
			Liveness        []Liveness        `json:"liveness"`
			TrustClasses    []TrustClass      `json:"trust_classes"`
			MeteringClasses []MeteringClass   `json:"metering_classes"`
			Arms            []ArmID           `json:"arms"`
			Triggers        []TriggerPoint    `json:"triggers"`
			Actions         []ActionKind      `json:"actions"`
			BlockOps        []BlockOpKind     `json:"block_ops"`
			Provenances     []TokenProvenance `json:"token_provenances"`
			Reasons         []ReasonCode      `json:"reasons"`
			EffectStates    []EffectState     `json:"effect_states"`
			Hosts           []HostSurface     `json:"hosts"`
			Capabilities    []CapabilityFlag  `json:"capabilities"`
		}{
			Schema:          SchemaVersion,
			Vocabulary:      VocabularyVersion,
			PolicySHA:       PolicySourceSHA256(),
			Modes:           AllModes(),
			Tiers:           AllTiers(),
			Liveness:        AllLivenessStates(),
			TrustClasses:    AllTrustClasses(),
			MeteringClasses: AllMeteringClasses(),
			Arms:            AllArmIDs(),
			Triggers:        AllTriggerPoints(),
			Actions:         AllActionKinds(),
			BlockOps:        AllBlockOpKinds(),
			Provenances:     AllTokenProvenances(),
			Reasons:         AllReasonCodes(),
			EffectStates:    AllEffectStates(),
			Hosts:           AllHostSurfaces(),
			Capabilities:    AllCapabilityFlags(),
		}
		digest, err := canonicalSHA256(payload)
		if err != nil {
			panic("contextelastic: marshal vocabulary digest: " + err.Error())
		}
		vocabDigestVal = digest
	})
	return vocabDigestVal
}

// CheckVersionCompatibility verifies incoming schema, vocabulary, and optional
// vocabulary digest commitments.
func CheckVersionCompatibility(schema, vocab, digest string, requireDigest bool) error {
	if schema != SchemaVersion {
		return fmt.Errorf("%w: schema %q != %q", ErrIncompatibleVersion, schema, SchemaVersion)
	}
	if vocab != VocabularyVersion {
		return fmt.Errorf("%w: vocabulary %q != %q", ErrIncompatibleVersion, vocab, VocabularyVersion)
	}
	want := VocabularyDigest()
	if digest == "" {
		if requireDigest {
			return fmt.Errorf("%w: missing vocabulary digest (want %s)", ErrIncompatibleVersion, want)
		}
		return nil
	}
	if digest != want {
		return fmt.Errorf("%w: vocabulary digest %q != %q", ErrIncompatibleVersion, digest, want)
	}
	return nil
}

// CheckPinTierAllowed enforces via Fari that pinned blocks remain in TierL0.
func CheckPinTierAllowed(pinned bool, tier Tier) error {
	res, err := ContextElasticPolicyPinTierAllowed(ContextElasticPolicyPinTierAllowedInput{
		Pinned: pinned,
		Tier:   exactASCII(string(tier)),
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrPolicyDenied, err)
	}
	if res.Ruling != "grant" || res.Value != "allowed" {
		return fmt.Errorf("%w: %s", ErrPolicyDenied, res.Reason)
	}
	return nil
}

// CheckArmMask verifies via Fari that an ArmMask matches its ArmID switches.
func CheckArmMask(mask ArmMask) error {
	res, err := ContextElasticPolicyArmMaskValid(ContextElasticPolicyArmMaskValidInput{
		Arm:           exactASCII(string(mask.Arm)),
		ModelTaper:    mask.ModelTaper,
		ContextManage: mask.ContextManage,
		Admission:     mask.Admission,
		ProductionRef: mask.ProductionRef,
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if res.Ruling != "grant" || res.Value != "valid" {
		return fmt.Errorf("%w: invalid arm mask for %q (%s)", ErrInvalidRecord, mask.Arm, res.Reason)
	}
	return nil
}

// CheckArmAllowsAction evaluates the Fari factorial arm mask gate for action,
// returning "allowed" or "legacy_ref" when permitted.
func CheckArmAllowsAction(arm ArmID, action ActionKind) (string, error) {
	res, err := ContextElasticPolicyArmAllowsAction(ContextElasticPolicyArmAllowsActionInput{
		Arm:    exactASCII(string(arm)),
		Action: exactASCII(string(action)),
	})
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrUnsupportedAction, err)
	}
	if res.Ruling != "grant" {
		return "", fmt.Errorf("%w: arm %q action %q denied (%s)", ErrUnsupportedAction, arm, action, res.Reason)
	}
	return res.Value, nil
}

// CheckEffectTransition validates a monotonic EffectReceipt state transition via Fari.
func CheckEffectTransition(fromState, toState EffectState) error {
	res, err := ContextElasticPolicyEffectTransition(ContextElasticPolicyEffectTransitionInput{
		FromState: exactASCII(string(fromState)),
		ToState:   exactASCII(string(toState)),
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidTransition, err)
	}
	if res.Ruling != "grant" || res.Value != "ok" {
		return fmt.Errorf("%w: %s -> %s (%s)", ErrInvalidTransition, fromState, toState, res.Reason)
	}
	return nil
}

// CheckRoleActionAllowed enforces role isolation (e.g. verifier non-mutation,
// coordinator observe-only) via Fari, returning "allowed" or "shadow_only".
func CheckRoleActionAllowed(role string, action ActionKind, mode Mode) (string, error) {
	res, err := ContextElasticPolicyRoleActionAllowed(ContextElasticPolicyRoleActionAllowedInput{
		Role:   exactASCII(role),
		Action: exactASCII(string(action)),
		Mode:   exactASCII(string(mode)),
	})
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrAuthorityDenied, err)
	}
	if res.Ruling != "grant" {
		if res.Reason == "context elasticity mode is off" {
			return "", fmt.Errorf("%w: role %q action %q in mode %q denied (%s)", ErrPolicyDenied, role, action, mode, res.Reason)
		}
		return "", fmt.Errorf("%w: role %q action %q in mode %q denied (%s)", ErrAuthorityDenied, role, action, mode, res.Reason)
	}
	return res.Value, nil
}

// MutationGateInput captures live boundary state checked by the Fari safety gate.
type MutationGateInput struct {
	Mode             Mode
	Arm              ArmMask
	Role             string
	Action           ActionKind
	Streaming        bool
	PendingReview    bool
	IncompleteGroup  bool
	CoverageGap      bool
	RestoreAvailable bool
}

// CheckMutationSafetyGate validates arm, role, mode, and boundary safety via Fari.
func CheckMutationSafetyGate(in MutationGateInput) (string, error) {
	if err := in.Arm.Validate(); err != nil {
		return "", err
	}
	if _, err := CheckArmAllowsAction(in.Arm.Arm, in.Action); err != nil {
		return "", err
	}
	if _, err := CheckRoleActionAllowed(in.Role, in.Action, in.Mode); err != nil {
		return "", err
	}
	res, err := ContextElasticPolicyMutationSafetyGate(ContextElasticPolicyMutationSafetyGateInput{
		Mode:             exactASCII(string(in.Mode)),
		Action:           exactASCII(string(in.Action)),
		Streaming:        in.Streaming,
		PendingReview:    in.PendingReview,
		IncompleteGroup:  in.IncompleteGroup,
		CoverageGap:      in.CoverageGap,
		RestoreAvailable: in.RestoreAvailable,
	})
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrPolicyDenied, err)
	}
	if res.Ruling != "grant" {
		return "", fmt.Errorf("%w: safety gate denied %q (%s)", ErrPolicyDenied, in.Action, res.Reason)
	}
	return res.Value, nil
}

// LiveContextState carries live authoritative state checked against Decision
// preconditions immediately before request projection or transition commit.
type LiveContextState struct {
	Now                time.Time
	PolicyRevision     string
	Mode               Mode
	Arm                ArmID
	PlanHead           string
	AuthorityEpoch     uint64
	TaskGeneration     uint64
	WorkingSetRevision uint64
	BudgetRevision     uint64
	Streaming          bool
	PendingReview      bool
	IncompleteGroup    bool
	CoverageGap        bool
	RestoreAvailable   bool
	AtIdleBoundary     bool
	CleanLease         bool
}

// CheckDecisionExecutable revalidates a Decision at commit/projection time:
// missing live state, stale revisions, expired deadlines, boundary mismatches,
// revoked/missing capabilities, unsafe boundaries, or shadow/off modes fail
// closed without mutating state.
func CheckDecisionExecutable(snap ContextSnapshot, dec Decision, caps HostCapabilities, live LiveContextState) error {
	if err := snap.Validate(); err != nil {
		return err
	}
	if err := dec.Validate(); err != nil {
		return err
	}
	if err := caps.Validate(); err != nil {
		return err
	}
	if dec.ScopeID != snap.ScopeID || dec.SnapshotID != snap.SnapshotID || dec.EventID != snap.EventID {
		return fmt.Errorf("%w: decision does not match snapshot scope/id/event", ErrPolicyDenied)
	}
	snapDigest, err := snap.CanonicalDigest()
	if err != nil {
		return err
	}
	if dec.SnapshotDigest != snapDigest {
		return fmt.Errorf("%w: decision snapshot_digest %q != %q", ErrPolicyDenied, dec.SnapshotDigest, snapDigest)
	}
	if live.Now.IsZero() {
		return fmt.Errorf("%w: live.Now is required for deadline validation", ErrPolicyDenied)
	}
	if live.Now.After(dec.Deadline) {
		return fmt.Errorf("%w: decision %s expired at %s", ErrPolicyDenied, dec.DecisionID, dec.Deadline.UTC().Format(time.RFC3339))
	}
	if live.PolicyRevision != dec.PolicyRevision {
		return fmt.Errorf("%w: policy revision drifted (%q != %q)", ErrPolicyDenied, dec.PolicyRevision, live.PolicyRevision)
	}
	if live.Mode != dec.Mode {
		return fmt.Errorf("%w: mode drifted (%q != %q)", ErrPolicyDenied, dec.Mode, live.Mode)
	}
	if live.Arm != dec.Arm.Arm {
		return fmt.Errorf("%w: arm drifted (%q != %q)", ErrPolicyDenied, dec.Arm.Arm, live.Arm)
	}
	pre := dec.SelectedCandidate.Preconditions
	if pre.ExpectedPlanHead != "" && pre.ExpectedPlanHead != live.PlanHead {
		return fmt.Errorf("%w: stale plan_head (%q != %q)", ErrPolicyDenied, pre.ExpectedPlanHead, live.PlanHead)
	}
	if pre.ExpectedAuthorityEpoch > 0 && pre.ExpectedAuthorityEpoch != live.AuthorityEpoch {
		return fmt.Errorf("%w: stale authority_epoch (%d != %d)", ErrPolicyDenied, pre.ExpectedAuthorityEpoch, live.AuthorityEpoch)
	}
	if pre.ExpectedTaskGeneration > 0 && pre.ExpectedTaskGeneration != live.TaskGeneration {
		return fmt.Errorf("%w: stale task_generation (%d != %d)", ErrPolicyDenied, pre.ExpectedTaskGeneration, live.TaskGeneration)
	}
	if pre.ExpectedWorkingSetRevision > 0 && pre.ExpectedWorkingSetRevision != live.WorkingSetRevision {
		return fmt.Errorf("%w: stale working_set_revision (%d != %d)", ErrPolicyDenied, pre.ExpectedWorkingSetRevision, live.WorkingSetRevision)
	}
	if pre.ExpectedBudgetRevision > 0 && pre.ExpectedBudgetRevision != live.BudgetRevision {
		return fmt.Errorf("%w: stale budget_revision (%d != %d)", ErrPolicyDenied, pre.ExpectedBudgetRevision, live.BudgetRevision)
	}
	if pre.RequiresNonStreaming && live.Streaming {
		return fmt.Errorf("%w: streaming active", ErrPolicyDenied)
	}
	if pre.RequiresCompleteToolGroups && live.IncompleteGroup {
		return fmt.Errorf("%w: incomplete tool dependency group", ErrPolicyDenied)
	}
	if pre.RequiresIdleBoundary && !live.AtIdleBoundary {
		return fmt.Errorf("%w: decision requires idle boundary", ErrPolicyDenied)
	}
	if pre.RequiresCleanLease && !live.CleanLease {
		return fmt.Errorf("%w: decision requires clean lease", ErrPolicyDenied)
	}
	if dec.ShadowOnly {
		return fmt.Errorf("%w: shadow_only decision cannot actuate", ErrPolicyDenied)
	}
	if err := caps.CheckAction(dec.SelectedCandidate.Action); err != nil {
		return err
	}
	for _, req := range dec.RequiredCaps {
		if !caps.Has(req) {
			return fmt.Errorf("%w: missing required capability %q", ErrInvalidCapability, req)
		}
	}
	ruling, err := CheckMutationSafetyGate(MutationGateInput{
		Mode:             dec.Mode,
		Arm:              dec.Arm,
		Role:             snap.Role,
		Action:           dec.SelectedCandidate.Action,
		Streaming:        live.Streaming,
		PendingReview:    live.PendingReview,
		IncompleteGroup:  live.IncompleteGroup,
		CoverageGap:      live.CoverageGap,
		RestoreAvailable: live.RestoreAvailable,
	})
	if err != nil {
		return err
	}
	if ruling == "shadow_only" {
		return fmt.Errorf("%w: safety gate restricted decision to shadow_only", ErrPolicyDenied)
	}
	return nil
}

// CheckCapabilityMatrix validates every entry in matrix and confirms every
// canonical HostSurface is present.
func CheckCapabilityMatrix(matrix map[HostSurface]HostCapabilities) error {
	for _, s := range AllHostSurfaces() {
		caps, ok := matrix[s]
		if !ok {
			return fmt.Errorf("%w: missing host surface %q in capability matrix", ErrInvalidCapability, s)
		}
		if caps.Surface != s {
			return fmt.Errorf("%w: matrix key %q mismatched entry surface %q", ErrInvalidCapability, s, caps.Surface)
		}
		if err := caps.Validate(); err != nil {
			return fmt.Errorf("surface %s: %w", s, err)
		}
	}
	return nil
}

func checkRoleValid(role string) bool {
	res, err := ContextElasticPolicyRoleValid(ContextElasticPolicyRoleValidInput{
		Role: exactASCII(role),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// exactASCII normalizes untrusted, non-ASCII, or oversized inputs to "!" before
// passing them into Fari generated decisions, matching internal/faritext.Exact
// without importing internal packages.
func exactASCII(s string) string {
	if len(s) > MaxFariTextBytes {
		return "!"
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return "!"
		}
	}
	return strings.Clone(s)
}
