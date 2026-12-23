package contextelastic

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"
)

var forbiddenHandoffMarkers = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\b(?:scratch|raw_scratch|hidden_reasoning|private_reasoning|chain_of_thought|internal_monologue)\s*:`),
	regexp.MustCompile(`(?i)</?(?:thought|reasoning|scratch)>`),
}

// SessionHandoff is an immutable, redacted, dependency-pinned handoff artifact
// prepared for two-phase session rotation. Raw scratch and hidden reasoning are
// strictly excluded.
type SessionHandoff struct {
	SchemaVersion            string            `json:"schema_version"`
	HandoffID                string            `json:"handoff_id"`
	ScopeID                  string            `json:"scope_id"`
	FromSessionIncarnation   string            `json:"from_session_incarnation"`
	TaskID                   string            `json:"task_id"`
	TaskGeneration           uint64            `json:"task_generation"`
	PlanHead                 string            `json:"plan_head"`
	AuthorityEpoch           uint64            `json:"authority_epoch"`
	ConstraintSummaries      []string          `json:"constraint_summaries"`
	ActiveScopeRefs          []ScopeHandle     `json:"active_scope_refs,omitempty"`
	AcceptedOutputRefs       []string          `json:"accepted_output_refs,omitempty"`
	OpenProblems             []string          `json:"open_problems,omitempty"`
	DependencyVersions       map[string]uint64 `json:"dependency_versions,omitempty"`
	NextAction               string            `json:"next_action"`
	VerificationRequirements []string          `json:"verification_requirements"`
	CreatedAt                time.Time         `json:"created_at"`
	Digest                   string            `json:"digest"`
}

// Seal computes and stamps the immutable SHA-256 Digest after validating all fields.
func (h *SessionHandoff) Seal() error {
	if h == nil {
		return fmt.Errorf("%w: nil handoff", ErrInvalidRecord)
	}
	if err := h.validateCore(); err != nil {
		return err
	}
	d, err := h.computeDigest()
	if err != nil {
		return err
	}
	h.Digest = d
	return nil
}

// Validate checks schema, opaque tokens, redacted summaries, zero-scratch
// markers, scope handles, and immutable Digest integrity.
func (h SessionHandoff) Validate() error {
	if err := h.validateCore(); err != nil {
		return err
	}
	if !isLowerHex64(h.Digest) {
		return fmt.Errorf("%w: handoff.digest must be 64 lowercase hex chars", ErrInvalidRecord)
	}
	want, err := h.computeDigest()
	if err != nil {
		return err
	}
	if h.Digest != want {
		return fmt.Errorf("%w: handoff digest mismatch (tampered or unsealed)", ErrInvalidRecord)
	}
	return nil
}

func (h SessionHandoff) validateCore() error {
	if h.SchemaVersion != SchemaVersion {
		return fmt.Errorf("%w: handoff schema %q", ErrIncompatibleVersion, h.SchemaVersion)
	}
	for _, f := range []opaqueField{
		{"handoff.handoff_id", h.HandoffID},
		{"handoff.scope_id", h.ScopeID},
		{"handoff.from_session_incarnation", h.FromSessionIncarnation},
		{"handoff.task_id", h.TaskID},
		{"handoff.plan_head", h.PlanHead},
	} {
		if err := ValidateOpaqueToken(f.name, f.val, true); err != nil {
			return err
		}
	}
	if h.TaskGeneration == 0 || h.AuthorityEpoch == 0 {
		return fmt.Errorf("%w: handoff task_generation and authority_epoch must be >= 1", ErrInvalidRecord)
	}
	if len(h.ConstraintSummaries) == 0 {
		return fmt.Errorf("%w: handoff requires current constraint summaries", ErrInvalidRecord)
	}
	for i, c := range h.ConstraintSummaries {
		if err := validateHandoffText(fmt.Sprintf("handoff.constraint_summaries[%d]", i), c); err != nil {
			return err
		}
	}
	for i, ref := range h.ActiveScopeRefs {
		if err := ref.Validate(); err != nil {
			return fmt.Errorf("handoff.active_scope_refs[%d]: %w", i, err)
		}
		if ref.ScopeID != h.ScopeID {
			return fmt.Errorf("%w: handoff scope handle %s crosses scope boundary", ErrAuthorityDenied, ref.HandleID)
		}
	}
	for i, outRef := range h.AcceptedOutputRefs {
		if err := ValidateOpaqueToken(fmt.Sprintf("handoff.accepted_output_refs[%d]", i), outRef, true); err != nil {
			return err
		}
	}
	for i, prob := range h.OpenProblems {
		if err := validateHandoffText(fmt.Sprintf("handoff.open_problems[%d]", i), prob); err != nil {
			return err
		}
	}
	for dep, ver := range h.DependencyVersions {
		if err := ValidateOpaqueToken("handoff.dependency_key", dep, true); err != nil {
			return err
		}
		if ver == 0 {
			return fmt.Errorf("%w: handoff dependency %q version must be >= 1", ErrInvalidRecord, dep)
		}
	}
	if err := validateHandoffText("handoff.next_action", h.NextAction); err != nil {
		return err
	}
	if len(h.VerificationRequirements) == 0 {
		return fmt.Errorf("%w: handoff requires verification_requirements", ErrInvalidRecord)
	}
	for i, vr := range h.VerificationRequirements {
		if err := validateHandoffText(fmt.Sprintf("handoff.verification_requirements[%d]", i), vr); err != nil {
			return err
		}
	}
	if h.CreatedAt.IsZero() {
		return fmt.Errorf("%w: handoff.created_at is required", ErrInvalidRecord)
	}
	return nil
}

func (h SessionHandoff) computeDigest() (string, error) {
	copyH := h
	copyH.Digest = ""
	return canonicalSHA256(copyH)
}

// CanonicalDigest validates h and returns its SHA-256 digest.
func (h SessionHandoff) CanonicalDigest() (string, error) {
	if err := h.Validate(); err != nil {
		return "", err
	}
	return h.Digest, nil
}

// Clone returns a deep copy of h.
func (h SessionHandoff) Clone() SessionHandoff {
	out := h
	out.ConstraintSummaries = slices.Clone(h.ConstraintSummaries)
	if h.ActiveScopeRefs != nil {
		out.ActiveScopeRefs = make([]ScopeHandle, len(h.ActiveScopeRefs))
		for i, ref := range h.ActiveScopeRefs {
			out.ActiveScopeRefs[i] = ref.Clone()
		}
	}
	out.AcceptedOutputRefs = slices.Clone(h.AcceptedOutputRefs)
	out.OpenProblems = slices.Clone(h.OpenProblems)
	if h.DependencyVersions != nil {
		out.DependencyVersions = maps.Clone(h.DependencyVersions)
	}
	out.VerificationRequirements = slices.Clone(h.VerificationRequirements)
	return out
}

func validateHandoffText(field, text string) error {
	if err := ValidateRedactedText(field, text); err != nil {
		return err
	}
	for _, re := range forbiddenHandoffMarkers {
		if re.MatchString(text) {
			return fmt.Errorf("%w: %s contains forbidden scratch or hidden reasoning marker", ErrPublicSafetyViolation, field)
		}
	}
	return nil
}

// HandoffReconstructionCheck verifies that a fresh session reconstructed from h
// matches the authoritative task, generation, plan, accepted outputs, and digest.
type HandoffReconstructionCheck struct {
	Digest             string
	TaskID             string
	TaskGeneration     uint64
	PlanHead           string
	AuthorityEpoch     uint64
	AcceptedOutputRefs []string
	VerificationReqs   []string
}

// VerifyReconstruction checks reconstruction fidelity before binding a rotation.
func (h SessionHandoff) VerifyReconstruction(check HandoffReconstructionCheck) error {
	if err := h.Validate(); err != nil {
		return err
	}
	if check.Digest != h.Digest {
		return fmt.Errorf("%w: reconstructed digest %q != %q", ErrPolicyDenied, check.Digest, h.Digest)
	}
	if check.TaskID != h.TaskID || check.TaskGeneration != h.TaskGeneration ||
		check.PlanHead != h.PlanHead || check.AuthorityEpoch != h.AuthorityEpoch {
		return fmt.Errorf("%w: reconstructed task/plan/epoch mismatch", ErrPolicyDenied)
	}
	wantOut := slices.Clone(h.AcceptedOutputRefs)
	gotOut := slices.Clone(check.AcceptedOutputRefs)
	sort.Strings(wantOut)
	sort.Strings(gotOut)
	if !slices.Equal(wantOut, gotOut) {
		return fmt.Errorf("%w: reconstructed accepted output refs mismatch", ErrPolicyDenied)
	}
	if !slices.Equal(h.VerificationRequirements, check.VerificationReqs) {
		return fmt.Errorf("%w: reconstructed verification requirements mismatch", ErrPolicyDenied)
	}
	return nil
}

// RotationState tracks two-phase clean-boundary session rotation.
type RotationState string

const (
	RotationIdle      RotationState = "idle"
	RotationPrepared  RotationState = "prepared"
	RotationValidated RotationState = "validated"
	RotationBound     RotationState = "bound"
	RotationReleased  RotationState = "released"
	RotationAbandoned RotationState = "abandoned"
)

// RotationPreconditions captures live fence checks required at every phase.
// An accepted report alone is never sufficient if other leases, dissent, open
// votes, or reassignment are present.
type RotationPreconditions struct {
	AtIdleBoundary      bool
	Streaming           bool
	PendingReport       bool
	PendingReviewOrVote bool
	OtherActiveLeases   bool
	AlreadyReassigned   bool
	SupportedAtomicBind bool
	ReversibleRoute     bool
	CurrentPlanHead     string
	CurrentEpoch        uint64
}

func (p RotationPreconditions) checkFenced(handoff SessionHandoff) error {
	out, err := TryF5CheckRotationFenced(F5RotationFenceIn{
		SupportedAtomicBind: p.SupportedAtomicBind, ReversibleRoute: p.ReversibleRoute,
		AlreadyReassigned: p.AlreadyReassigned, AtIdleBoundary: p.AtIdleBoundary,
		Streaming: p.Streaming, PendingReport: p.PendingReport,
		PendingReviewOrVote: p.PendingReviewOrVote, OtherActiveLeases: p.OtherActiveLeases,
		CurrentPlanHead: fariUtf8(p.CurrentPlanHead, 128), HandoffPlanHead: fariUtf8(handoff.PlanHead, 128),
		CurrentEpoch: p.CurrentEpoch, HandoffEpoch: handoff.AuthorityEpoch,
	})
	if err != nil {
		return fmt.Errorf("%w: %v", ErrPolicyDenied, err)
	}
	if !out.Ok {
		if out.ErrKind == "unsupported" {
			return fmt.Errorf("%w: %s", ErrUnsupportedAction, out.Message)
		}
		return fmt.Errorf("%w: %s", ErrPolicyDenied, out.Message)
	}
	return nil
}

// RotationStateMachine implements Prepare -> Validate -> AtomicBind -> Release/Abandon.
type RotationStateMachine struct {
	State          RotationState   `json:"state"`
	Handoff        *SessionHandoff `json:"handoff,omitempty"`
	FreshSessionID string          `json:"fresh_session_id,omitempty"`
	BoundTaskID    string          `json:"bound_task_id,omitempty"`
	BoundTaskGen   uint64          `json:"bound_task_gen,omitempty"`
	AbandonReason  ReasonCode      `json:"abandon_reason,omitempty"`
	History        []RotationState `json:"history"`
}

// NewRotationStateMachine starts a rotation state machine in RotationIdle.
func NewRotationStateMachine() *RotationStateMachine {
	return &RotationStateMachine{
		State:   RotationIdle,
		History: []RotationState{RotationIdle},
	}
}

// Prepare stages an immutable handoff and genuinely fresh session at a clean boundary.
func (r *RotationStateMachine) Prepare(handoff SessionHandoff, freshSessionID string, pre RotationPreconditions) error {
	if r.State != RotationIdle {
		return fmt.Errorf("%w: cannot Prepare from state %s", ErrInvalidTransition, r.State)
	}
	if err := handoff.Validate(); err != nil {
		return err
	}
	if err := ValidateOpaqueToken("rotation.fresh_session_id", freshSessionID, true); err != nil {
		return err
	}
	if freshSessionID == handoff.FromSessionIncarnation {
		return fmt.Errorf("%w: rotation requires a genuinely fresh session incarnation", ErrPolicyDenied)
	}
	if err := pre.checkFenced(handoff); err != nil {
		return err
	}
	cloned := handoff.Clone()
	r.Handoff = &cloned
	r.FreshSessionID = freshSessionID
	r.State = RotationPrepared
	r.History = append(r.History, RotationPrepared)
	return nil
}

// Validate verifies fresh-session reconstruction and live fence preconditions.
func (r *RotationStateMachine) Validate(check HandoffReconstructionCheck, pre RotationPreconditions) error {
	if r.State != RotationPrepared || r.Handoff == nil {
		return fmt.Errorf("%w: cannot Validate from state %s", ErrInvalidTransition, r.State)
	}
	if err := pre.checkFenced(*r.Handoff); err != nil {
		return err
	}
	if err := r.Handoff.VerifyReconstruction(check); err != nil {
		return err
	}
	r.State = RotationValidated
	r.History = append(r.History, RotationValidated)
	return nil
}

// AtomicBind binds the validated fresh session to the next eligible assignment.
// If the assignment was already claimed/reassigned, the candidate abandons cleanly.
func (r *RotationStateMachine) AtomicBind(taskID string, taskGen uint64, pre RotationPreconditions) error {
	if r.State != RotationValidated || r.Handoff == nil {
		return fmt.Errorf("%w: cannot AtomicBind from state %s", ErrInvalidTransition, r.State)
	}
	if pre.AlreadyReassigned {
		_ = r.Abandon(ReasonStaleRevision)
		return fmt.Errorf("%w: assignment already reassigned; rotation abandoned", ErrPolicyDenied)
	}
	if err := pre.checkFenced(*r.Handoff); err != nil {
		return err
	}
	if err := ValidateOpaqueToken("rotation.bound_task_id", taskID, true); err != nil {
		return err
	}
	if taskGen == 0 {
		return fmt.Errorf("%w: bound task_gen must be >= 1", ErrInvalidRecord)
	}
	if strings.TrimSpace(r.FreshSessionID) == "" {
		return fmt.Errorf("%w: missing fresh_session_id", ErrInvalidTransition)
	}
	r.BoundTaskID = taskID
	r.BoundTaskGen = taskGen
	r.State = RotationBound
	r.History = append(r.History, RotationBound)
	return nil
}

// Release releases the old session per retention policy after AtomicBind succeeds.
func (r *RotationStateMachine) Release() error {
	if r.State != RotationBound {
		return fmt.Errorf("%w: cannot Release from state %s", ErrInvalidTransition, r.State)
	}
	r.State = RotationReleased
	r.History = append(r.History, RotationReleased)
	return nil
}

// Abandon cancels a pending rotation cleanly from any non-released state.
func (r *RotationStateMachine) Abandon(reason ReasonCode) error {
	if r.State == RotationReleased || r.State == RotationAbandoned {
		return fmt.Errorf("%w: cannot Abandon from terminal state %s", ErrInvalidTransition, r.State)
	}
	if !reason.Valid() {
		reason = ReasonNoChange
	}
	r.AbandonReason = reason
	r.State = RotationAbandoned
	r.History = append(r.History, RotationAbandoned)
	return nil
}

// Clone returns a deep copy of r.
func (r *RotationStateMachine) Clone() *RotationStateMachine {
	if r == nil {
		return nil
	}
	out := *r
	if r.Handoff != nil {
		c := r.Handoff.Clone()
		out.Handoff = &c
	}
	out.History = slices.Clone(r.History)
	return &out
}
