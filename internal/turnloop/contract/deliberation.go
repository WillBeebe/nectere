package contract

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract/internal/decw5"
)

// DeliberationPolicySourceSHA256 returns the exact SHA-256 digest of
// deliberation.fari compiled into deliberation_gen.go. Existing v1
// PolicySourceSHA256() and VocabularyDigest() remain untouched.
func DeliberationPolicySourceSHA256() string {
	return (DeliberationPolicyEligibilityRejectionValidResult{}).SourceSHA256()
}

// EligibilityRejectionReason classifies why a worker-task pair or task could
// not be claimed during authoritative eligibility probing or dispatch.
type EligibilityRejectionReason string

const (
	EligibilityRejectRaceWonElsewhere   EligibilityRejectionReason = "race_won_elsewhere"
	EligibilityRejectNoIdleWorker       EligibilityRejectionReason = "no_idle_worker"
	EligibilityRejectRoleMismatch       EligibilityRejectionReason = "role_mismatch"
	EligibilityRejectPrefixMismatch     EligibilityRejectionReason = "prefix_mismatch"
	EligibilityRejectAgentMismatch      EligibilityRejectionReason = "agent_mismatch"
	EligibilityRejectPathConflict       EligibilityRejectionReason = "path_conflict"
	EligibilityRejectQuotaBlocked       EligibilityRejectionReason = "quota_blocked"
	EligibilityRejectPinProtected       EligibilityRejectionReason = "pin_protected"
	EligibilityRejectDependencyUnmet    EligibilityRejectionReason = "dependency_unmet"
	EligibilityRejectCapabilityMismatch EligibilityRejectionReason = "capability_mismatch"
	EligibilityRejectUnknown            EligibilityRejectionReason = "unknown"
)

// AllEligibilityRejectionReasons returns the closed canonical list of typed
// eligibility rejection reasons.
func AllEligibilityRejectionReasons() []EligibilityRejectionReason {
	return []EligibilityRejectionReason{
		EligibilityRejectRaceWonElsewhere,
		EligibilityRejectNoIdleWorker,
		EligibilityRejectRoleMismatch,
		EligibilityRejectPrefixMismatch,
		EligibilityRejectAgentMismatch,
		EligibilityRejectPathConflict,
		EligibilityRejectQuotaBlocked,
		EligibilityRejectPinProtected,
		EligibilityRejectDependencyUnmet,
		EligibilityRejectCapabilityMismatch,
		EligibilityRejectUnknown,
	}
}

// Valid reports whether r is in the Fari-compiled eligibility rejection vocabulary.
func (r EligibilityRejectionReason) Valid() bool {
	res, err := DeliberationPolicyEligibilityRejectionValid(DeliberationPolicyEligibilityRejectionValidInput{
		Reason: exactASCII(string(r)),
	})
	return err == nil && res.Ruling == "grant" && res.Value
}

// PairRejection records why one candidate (TaskName, MemberName) pairing or
// task-level claim attempt (with empty MemberName, e.g. no_idle_worker or
// race_won_elsewhere) was rejected.
type PairRejection struct {
	TaskName   string                     `json:"task_name"`
	MemberName string                     `json:"member_name,omitempty"`
	Reason     EligibilityRejectionReason `json:"reason"`
	Detail     string                     `json:"detail,omitempty"`
}

// Validate checks required fields, closed rejection reason, and public safety.
func (p PairRejection) Validate() error {
	if res, err := decw5.TryValidatePairRejection(strings.TrimSpace(p.TaskName) != "", p.Reason.Valid()); err == nil {
		if !res.Ok {
			if res.Msg == "invalid_reason" {
				return fmt.Errorf("%w: pair_rejection has invalid reason %q", ErrInvalidDecision, p.Reason)
			}
			return contractErr(res.ErrCode, res.Msg)
		}
	} else {
		if strings.TrimSpace(p.TaskName) == "" {
			return fmt.Errorf("%w: pair_rejection requires task_name", ErrInvalidDecision)
		}
		if !p.Reason.Valid() {
			return fmt.Errorf("%w: pair_rejection has invalid reason %q", ErrInvalidDecision, p.Reason)
		}
	}
	if p.Detail != "" {
		if err := ValidatePublicText("pair_rejection.detail", p.Detail); err != nil {
			return err
		}
	}
	return nil
}

// CandidateEligibility summarizes an authoritative read-only eligibility probe
// for one ready task generation before waking or assigning idle workers.
// A successful probe never substitutes for the authoritative claim check.
type CandidateEligibility struct {
	TaskName         string          `json:"task_name"`
	TaskGen          uint64          `json:"task_gen"`
	EligibleWorkers  []string        `json:"eligible_workers,omitempty"`
	RejectedPairs    []PairRejection `json:"rejected_pairs,omitempty"`
	RaceWonElsewhere bool            `json:"race_won_elsewhere,omitempty"`
}

// HasEligibleWorker reports whether at least one compatible idle worker can
// currently claim this task and the task race was not already won elsewhere.
func (c CandidateEligibility) HasEligibleWorker() bool {
	if ok, err := decw5.TryCandidateHasEligibleWorker(c.RaceWonElsewhere, int64(len(c.EligibleWorkers))); err == nil {
		return ok
	}
	return !c.RaceWonElsewhere && len(c.EligibleWorkers) > 0
}

// Clone returns a deep copy of c.
func (c CandidateEligibility) Clone() CandidateEligibility {
	out := c
	if c.EligibleWorkers != nil {
		out.EligibleWorkers = slices.Clone(c.EligibleWorkers)
	}
	if c.RejectedPairs != nil {
		out.RejectedPairs = slices.Clone(c.RejectedPairs)
	}
	return out
}

// Validate checks task identity, race consistency, and every rejected pair.
func (c CandidateEligibility) Validate() error {
	validatedWorkers := false
	if len(c.EligibleWorkers) <= 128 {
		nonblank := make([]bool, len(c.EligibleWorkers))
		for i, w := range c.EligibleWorkers {
			nonblank[i] = strings.TrimSpace(w) != ""
		}
		if res, err := decw5.TryValidateCandidateEligibility(strings.TrimSpace(c.TaskName) != "", c.RaceWonElsewhere, nonblank); err == nil {
			if !res.Ok {
				switch res.Msg {
				case "race_and_workers":
					return fmt.Errorf("%w: candidate_eligibility for %q cannot report both race_won_elsewhere and eligible_workers", ErrInvalidDecision, c.TaskName)
				case "empty_worker":
					return fmt.Errorf("%w: candidate_eligibility.%s.eligible_workers[%d] cannot be empty", ErrInvalidDecision, c.TaskName, res.BadIndex)
				default:
					return contractErr(res.ErrCode, res.Msg)
				}
			}
			validatedWorkers = true
		}
	}
	if !validatedWorkers {
		if strings.TrimSpace(c.TaskName) == "" {
			return fmt.Errorf("%w: candidate_eligibility requires task_name", ErrInvalidDecision)
		}
		if c.RaceWonElsewhere && len(c.EligibleWorkers) > 0 {
			return fmt.Errorf("%w: candidate_eligibility for %q cannot report both race_won_elsewhere and eligible_workers", ErrInvalidDecision, c.TaskName)
		}
		for i, w := range c.EligibleWorkers {
			if strings.TrimSpace(w) == "" {
				return fmt.Errorf("%w: candidate_eligibility.%s.eligible_workers[%d] cannot be empty", ErrInvalidDecision, c.TaskName, i)
			}
		}
	}
	for i, pr := range c.RejectedPairs {
		if err := pr.Validate(); err != nil {
			return fmt.Errorf("candidate_eligibility.%s.rejected_pairs[%d]: %w", c.TaskName, i, err)
		}
	}
	return nil
}

// EligibilityProber performs a strictly read-only authoritative eligibility
// check against live swarm state (leases, roles, prefixes, agents, paths,
// pins, quota, and dependencies) without mutating leases or waking members.
type EligibilityProber interface {
	ProbeEligibility(ctx context.Context, snap DecisionSnapshot, taskNames []string) ([]CandidateEligibility, error)
}

// DeliberationPassTrace records one bounded pass within adaptive deliberation
// (pass 1 = Propose, pass 2 = Challenge, or bounded offline candidate search).
type DeliberationPassTrace struct {
	PassIndex      int    `json:"pass_index"`
	QuestionKind   string `json:"question_kind"`
	NewEvidenceRef string `json:"new_evidence_ref,omitempty"`
	CandidateHash  string `json:"candidate_hash,omitempty"`
	StopReason     string `json:"stop_reason,omitempty"`
	ChangedAction  bool   `json:"changed_action,omitempty"`
	LatencyNs      int64  `json:"latency_ns,omitempty"`
}

// Validate checks pass bounds, opaque tokens, and non-negative latency.
func (t DeliberationPassTrace) Validate() error {
	if res, err := decw5.TryValidateDelibPassTrace(int64(t.PassIndex), strings.TrimSpace(t.QuestionKind) != "", 0); err == nil {
		if !res.Ok {
			if res.Msg == "bad_pass_index" {
				return fmt.Errorf("%w: deliberation pass_index must be >= 1, got %d", ErrInvalidDecision, t.PassIndex)
			}
			return fmt.Errorf("%w: deliberation pass %d requires question_kind", ErrInvalidDecision, t.PassIndex)
		}
	} else {
		if t.PassIndex < 1 {
			return fmt.Errorf("%w: deliberation pass_index must be >= 1, got %d", ErrInvalidDecision, t.PassIndex)
		}
		if strings.TrimSpace(t.QuestionKind) == "" {
			return fmt.Errorf("%w: deliberation pass %d requires question_kind", ErrInvalidDecision, t.PassIndex)
		}
	}
	if err := validateOpaqueToken("deliberation_pass.question_kind", t.QuestionKind); err != nil {
		return err
	}
	if t.NewEvidenceRef != "" {
		if err := validateOpaqueToken("deliberation_pass.new_evidence_ref", t.NewEvidenceRef); err != nil {
			return err
		}
	}
	if t.CandidateHash != "" {
		if err := validateOpaqueToken("deliberation_pass.candidate_hash", t.CandidateHash); err != nil {
			return err
		}
	}
	if t.StopReason != "" {
		if err := validateOpaqueToken("deliberation_pass.stop_reason", t.StopReason); err != nil {
			return err
		}
	}
	if res, err := decw5.TryValidateDelibPassTrace(1, true, t.LatencyNs); err == nil {
		if !res.Ok {
			return fmt.Errorf("%w: deliberation pass %d latency_ns cannot be negative (%d)", ErrInvalidDecision, t.PassIndex, t.LatencyNs)
		}
		return nil
	}
	if t.LatencyNs < 0 {
		return fmt.Errorf("%w: deliberation pass %d latency_ns cannot be negative (%d)", ErrInvalidDecision, t.PassIndex, t.LatencyNs)
	}
	return nil
}

// DeliberationSummary records the bounded Propose -> Challenge -> Single Commit
// trace attached optionally to a DecisionBatch.
type DeliberationSummary struct {
	Depth            int                     `json:"depth"`
	TriggeredBy      string                  `json:"triggered_by,omitempty"`
	StoppedBecause   string                  `json:"stopped_because,omitempty"`
	RevertedToRule   bool                    `json:"reverted_to_rule,omitempty"`
	ChallengeChanged bool                    `json:"challenge_changed,omitempty"`
	Passes           []DeliberationPassTrace `json:"passes,omitempty"`
}

// Clone returns a deep copy of s, or nil if s is nil.
func (s *DeliberationSummary) Clone() *DeliberationSummary {
	if s == nil {
		return nil
	}
	cp := *s
	if s.Passes != nil {
		cp.Passes = slices.Clone(s.Passes)
	}
	return &cp
}

// Validate checks depth consistency, strictly increasing pass indices, and
// public-safety constraints on operator-visible summary text.
func (s DeliberationSummary) Validate() error {
	if res, err := decw5.TryValidateDelibSummaryHeader(int64(s.Depth), int64(len(s.Passes)), s.ChallengeChanged); err == nil {
		if !res.Ok {
			switch res.Msg {
			case "neg_depth":
				return fmt.Errorf("%w: deliberation depth cannot be negative (%d)", ErrInvalidDecision, s.Depth)
			case "depth_lt_passes":
				return fmt.Errorf("%w: deliberation depth (%d) cannot be less than pass trace count (%d)", ErrInvalidDecision, s.Depth, len(s.Passes))
			case "challenge_lt_2":
				return fmt.Errorf("%w: challenge_changed requires deliberation depth >= 2 (got %d)", ErrInvalidDecision, s.Depth)
			}
		}
	} else {
		if s.Depth < 0 {
			return fmt.Errorf("%w: deliberation depth cannot be negative (%d)", ErrInvalidDecision, s.Depth)
		}
		if len(s.Passes) > 0 && s.Depth < len(s.Passes) {
			return fmt.Errorf("%w: deliberation depth (%d) cannot be less than pass trace count (%d)", ErrInvalidDecision, s.Depth, len(s.Passes))
		}
		if s.ChallengeChanged && s.Depth < 2 {
			return fmt.Errorf("%w: challenge_changed requires deliberation depth >= 2 (got %d)", ErrInvalidDecision, s.Depth)
		}
	}
	if s.TriggeredBy != "" {
		if err := ValidatePublicText("deliberation.triggered_by", s.TriggeredBy); err != nil {
			return err
		}
	}
	if s.StoppedBecause != "" {
		if err := ValidatePublicText("deliberation.stopped_because", s.StoppedBecause); err != nil {
			return err
		}
	}
	prevPass := 0
	for i, p := range s.Passes {
		if err := p.Validate(); err != nil {
			return fmt.Errorf("deliberation.passes[%d]: %w", i, err)
		}
		if res, err := decw5.TryValidateDelibPassStep(int64(p.PassIndex), int64(prevPass), int64(s.Depth)); err == nil {
			if !res.Ok {
				if res.Msg == "non_increasing_pass" {
					return fmt.Errorf("%w: deliberation pass_index must strictly increase (got %d after %d)", ErrInvalidDecision, p.PassIndex, prevPass)
				}
				return fmt.Errorf("%w: deliberation pass_index (%d) exceeds depth (%d)", ErrInvalidDecision, p.PassIndex, s.Depth)
			}
		} else {
			if p.PassIndex <= prevPass {
				return fmt.Errorf("%w: deliberation pass_index must strictly increase (got %d after %d)", ErrInvalidDecision, p.PassIndex, prevPass)
			}
			if p.PassIndex > s.Depth {
				return fmt.Errorf("%w: deliberation pass_index (%d) exceeds depth (%d)", ErrInvalidDecision, p.PassIndex, s.Depth)
			}
		}
		prevPass = p.PassIndex
	}
	return nil
}

// BlockerOverlay carries an explicit local progress blocker alongside a
// DimensionDisposition (including when Status remains DispositionUnknown due to
// scoped coverage gaps), preserving both safety abstention and actionable
// blocker diagnostics.
type BlockerOverlay struct {
	Blocker            BlockerKind `json:"blocker"`
	Reason             ReasonCode  `json:"reason"`
	MissingFactRef     string      `json:"missing_fact_ref,omitempty"`
	ScopedCoverageGap  bool        `json:"scoped_coverage_gap,omitempty"`
	EventCoverageKnown bool        `json:"event_coverage_known,omitempty"`
}

// Clone returns a copy of b, or nil if b is nil.
func (b *BlockerOverlay) Clone() *BlockerOverlay {
	if b == nil {
		return nil
	}
	cp := *b
	return &cp
}

// Validate checks that b names a real non-none blocker, valid reason code, and
// privacy-safe opaque missing_fact_ref when present.
func (b BlockerOverlay) Validate() error {
	blk := string(b.Blocker)
	if len(blk) <= 64 && utf8.ValidString(blk) {
		if res, err := decw5.TryValidateBlockerOverlayCore(blk, b.Blocker.Valid(), b.Reason.Valid()); err == nil {
			if !res.Ok {
				if res.Msg == "invalid_blocker" {
					return fmt.Errorf("%w: blocker_overlay requires a non-none valid blocker kind, got %q", ErrInvalidDecision, b.Blocker)
				}
				return fmt.Errorf("%w: blocker_overlay has invalid reason %q", ErrInvalidDecision, b.Reason)
			}
			blk = ""
		}
	}
	if blk != "" || len(string(b.Blocker)) > 64 || !utf8.ValidString(string(b.Blocker)) {
		if !b.Blocker.Valid() || b.Blocker == BlockerNone {
			return fmt.Errorf("%w: blocker_overlay requires a non-none valid blocker kind, got %q", ErrInvalidDecision, b.Blocker)
		}
		if !b.Reason.Valid() {
			return fmt.Errorf("%w: blocker_overlay has invalid reason %q", ErrInvalidDecision, b.Reason)
		}
	}
	if b.MissingFactRef != "" {
		if err := validateOpaqueToken("blocker_overlay.missing_fact_ref", b.MissingFactRef); err != nil {
			return err
		}
	}
	return nil
}

// ClaimCountPtr returns a pointer to n for ActionResult.ActualClaimedCount so
// explicit zero claims marshal distinctly from omitted/unknown claim counts.
func ClaimCountPtr(n int) *int {
	v := n
	return &v
}

// IsZeroClaimNoOp reports whether r explicitly represents a zero-claim no-op
// (either via ZeroClaimNoOp or an explicit ActualClaimedCount of 0).
func (r ActionResult) IsZeroClaimNoOp() bool {
	hasClaimed := r.ActualClaimedCount != nil
	var claimed int64
	if hasClaimed {
		claimed = int64(*r.ActualClaimedCount)
	}
	if ok, err := decw5.TryIsZeroClaimNoOp(hasClaimed, claimed, r.ZeroClaimNoOp); err == nil {
		return ok
	}
	return r.ZeroClaimNoOp || (r.ActualClaimedCount != nil && *r.ActualClaimedCount == 0)
}

// DeliberationTriggerAction is the Fari-compiled ruling value of
// deliberation_trigger.
type DeliberationTriggerAction string

const (
	DeliberationTriggerSinglePass              DeliberationTriggerAction = "single_pass"
	DeliberationTriggerSkipDisabled            DeliberationTriggerAction = "skip_disabled"
	DeliberationTriggerSkipFallback            DeliberationTriggerAction = "skip_fallback"
	DeliberationTriggerSkipEmptyRelease        DeliberationTriggerAction = "skip_empty_release"
	DeliberationTriggerSkipNoProbe             DeliberationTriggerAction = "skip_no_probe"
	DeliberationTriggerChallengePriorZeroClaim DeliberationTriggerAction = "challenge_prior_zero_claim"
	DeliberationTriggerChallengeEligibility    DeliberationTriggerAction = "challenge_eligibility"
	DeliberationTriggerChallengeBlocker        DeliberationTriggerAction = "challenge_blocker"
	DeliberationTriggerChallengeAlternatives   DeliberationTriggerAction = "challenge_alternatives"
)

// ShouldChallenge reports whether a authorizes spending a targeted Challenge
// pass (pass 2) instead of committing after pass 1.
func (a DeliberationTriggerAction) ShouldChallenge() bool {
	s := string(a)
	if len(s) <= 64 && utf8.ValidString(s) {
		if ok, err := decw5.TryDelibTriggerShouldChallenge(s); err == nil {
			return ok
		}
	}
	switch a {
	case DeliberationTriggerChallengePriorZeroClaim,
		DeliberationTriggerChallengeEligibility,
		DeliberationTriggerChallengeBlocker,
		DeliberationTriggerChallengeAlternatives:
		return true
	default:
		return false
	}
}

// DeliberationTriggerDecision captures the typed output of
// EvaluateDeliberationTrigger.
type DeliberationTriggerDecision struct {
	Action       DeliberationTriggerAction `json:"action"`
	Reason       string                    `json:"reason"`
	PolicySHA256 string                    `json:"policy_sha256"`
}

// EvaluateDeliberationTrigger evaluates the Fari 2 deliberation_trigger policy.
func EvaluateDeliberationTrigger(in DeliberationPolicyDeliberationTriggerInput) (DeliberationTriggerDecision, error) {
	res, err := DeliberationPolicyDeliberationTrigger(in)
	if err != nil {
		return DeliberationTriggerDecision{}, fmt.Errorf("%w: deliberation_trigger: %v", ErrInvalidDecision, err)
	}
	if res.Ruling != "grant" {
		return DeliberationTriggerDecision{}, fmt.Errorf("%w: deliberation_trigger denied (%s)", ErrInvalidDecision, res.Reason)
	}
	return DeliberationTriggerDecision{
		Action:       DeliberationTriggerAction(res.Value),
		Reason:       res.Reason,
		PolicySHA256: res.SourceSHA256(),
	}, nil
}

// DeliberationStopAction is the Fari-compiled ruling value of deliberation_stop.
type DeliberationStopAction string

const (
	DeliberationContinue              DeliberationStopAction = "continue"
	DeliberationStopDeadline          DeliberationStopAction = "stop_deadline"
	DeliberationStopBudget            DeliberationStopAction = "stop_budget"
	DeliberationStopMaxDepth          DeliberationStopAction = "stop_max_depth"
	DeliberationStopRaceWonElsewhere  DeliberationStopAction = "stop_race_won_elsewhere"
	DeliberationStopRepeatedCandidate DeliberationStopAction = "stop_repeated_candidate"
	DeliberationStopNoAlternative     DeliberationStopAction = "stop_no_alternative"
	DeliberationStopUnchangedEvidence DeliberationStopAction = "stop_unchanged_evidence"
)

// ShouldStop reports whether deliberation must stop before starting another pass.
func (a DeliberationStopAction) ShouldStop() bool {
	s := string(a)
	if len(s) <= 64 && utf8.ValidString(s) {
		if ok, err := decw5.TryDelibStopShouldStop(s); err == nil {
			return ok
		}
	}
	return a != DeliberationContinue
}

// DeliberationStopDecision captures the typed output of EvaluateDeliberationStop.
type DeliberationStopDecision struct {
	Action       DeliberationStopAction `json:"action"`
	Reason       string                 `json:"reason"`
	PolicySHA256 string                 `json:"policy_sha256"`
}

// EvaluateDeliberationStop evaluates the Fari 2 deliberation_stop policy.
func EvaluateDeliberationStop(in DeliberationPolicyDeliberationStopInput) (DeliberationStopDecision, error) {
	res, err := DeliberationPolicyDeliberationStop(in)
	if err != nil {
		return DeliberationStopDecision{}, fmt.Errorf("%w: deliberation_stop: %v", ErrInvalidDecision, err)
	}
	if res.Ruling != "grant" {
		return DeliberationStopDecision{}, fmt.Errorf("%w: deliberation_stop denied (%s)", ErrInvalidDecision, res.Reason)
	}
	return DeliberationStopDecision{
		Action:       DeliberationStopAction(res.Value),
		Reason:       res.Reason,
		PolicySHA256: res.SourceSHA256(),
	}, nil
}

// ScopedProgressOutcome is the Fari-compiled ruling value of
// scoped_progress_status.
type ScopedProgressOutcome string

const (
	ScopedProgressKeep               ScopedProgressOutcome = "keep"
	ScopedProgressBlocked            ScopedProgressOutcome = "blocked"
	ScopedProgressUnknown            ScopedProgressOutcome = "unknown"
	ScopedProgressUnknownWithBlocker ScopedProgressOutcome = "unknown_with_blocker"
)

// DispositionStatus maps the Fari scoped progress outcome to the closed v1
// DispositionStatus vocabulary. Both unknown and unknown_with_blocker map to
// DispositionUnknown so speculative graph mutations and settlement stay blocked.
func (o ScopedProgressOutcome) DispositionStatus() DispositionStatus {
	s := string(o)
	if len(s) <= 64 && utf8.ValidString(s) {
		if st, err := decw5.TryScopedProgressDispositionStatus(s); err == nil {
			return DispositionStatus(st)
		}
	}
	switch o {
	case ScopedProgressKeep:
		return DispositionKeep
	case ScopedProgressBlocked:
		return DispositionBlocked
	case ScopedProgressUnknown, ScopedProgressUnknownWithBlocker:
		return DispositionUnknown
	default:
		return DispositionUnknown
	}
}

// PreserveBlockerOverlay reports whether callers should attach a BlockerOverlay
// alongside DispositionUnknown so local blocker diagnostics are never discarded.
func (o ScopedProgressOutcome) PreserveBlockerOverlay() bool {
	s := string(o)
	if len(s) <= 64 && utf8.ValidString(s) {
		if ok, err := decw5.TryScopedProgressPreserveOverlay(s); err == nil {
			return ok
		}
	}
	return o == ScopedProgressUnknownWithBlocker
}

// ScopedProgressDecision captures the typed output of
// EvaluateScopedProgressStatus.
type ScopedProgressDecision struct {
	Outcome      ScopedProgressOutcome `json:"outcome"`
	Status       DispositionStatus     `json:"status"`
	Reason       string                `json:"reason"`
	PolicySHA256 string                `json:"policy_sha256"`
}

// EvaluateScopedProgressStatus evaluates the Fari 2 scoped_progress_status policy.
func EvaluateScopedProgressStatus(in DeliberationPolicyScopedProgressStatusInput) (ScopedProgressDecision, error) {
	res, err := DeliberationPolicyScopedProgressStatus(in)
	if err != nil {
		return ScopedProgressDecision{}, fmt.Errorf("%w: scoped_progress_status: %v", ErrInvalidDecision, err)
	}
	if res.Ruling != "grant" {
		return ScopedProgressDecision{}, fmt.Errorf("%w: scoped_progress_status denied (%s)", ErrInvalidDecision, res.Reason)
	}
	outcome := ScopedProgressOutcome(res.Value)
	return ScopedProgressDecision{
		Outcome:      outcome,
		Status:       outcome.DispositionStatus(),
		Reason:       res.Reason,
		PolicySHA256: res.SourceSHA256(),
	}, nil
}

// ScopedCoverageAssessment separates event-scoped driver hook coverage from
// unrelated host coverage gaps.
type ScopedCoverageAssessment struct {
	IsNonTurnTrigger   bool       `json:"is_non_turn_trigger,omitempty"`
	EventCoverageKnown bool       `json:"event_coverage_known,omitempty"`
	ScopedCoverageGap  bool       `json:"scoped_coverage_gap,omitempty"`
	GlobalCoverageGap  bool       `json:"global_coverage_gap,omitempty"`
	GapReason          ReasonCode `json:"gap_reason,omitempty"`
}

// AssessScopedCoverage determines whether coverage gaps apply to the triggering
// event's runtime, member role, and phase rather than an unrelated driver.
func AssessScopedCoverage(phase TurnPhase, ev *TurnEvent, coverage []DriverCoverageStatus) ScopedCoverageAssessment {
	if out, ok := assessScopedCoverageDecW5(phase, ev, coverage); ok {
		return out
	}
	isNonTurn := phase.IsNonTurnTrigger()
	if ev != nil && ev.Phase.IsNonTurnTrigger() {
		isNonTurn = true
	}

	out := ScopedCoverageAssessment{
		IsNonTurnTrigger: isNonTurn,
	}

	var globalReason ReasonCode
	for _, dc := range coverage {
		if dc.CoverageGap {
			out.GlobalCoverageGap = true
			if globalReason == "" && dc.GapReason.Valid() {
				globalReason = dc.GapReason
			}
		}
	}

	if ev != nil && ev.MissingHook {
		out.ScopedCoverageGap = true
		if ev.CoverageGapReason.Valid() {
			out.GapReason = ev.CoverageGapReason
		} else {
			out.GapReason = ReasonCoverageGap
		}
	}

	if !isNonTurn && ev != nil {
		var matched *DriverCoverageStatus
		for i := range coverage {
			dc := &coverage[i]
			if dc.Runtime != ev.Runtime {
				continue
			}
			if dc.MemberRole == ev.MemberRole {
				matched = dc
				break
			}
			if dc.MemberRole == "" && matched == nil {
				matched = dc
			}
		}
		if matched != nil {
			out.EventCoverageKnown = true
			phaseGap := !driverSupportsPhase(*matched, effectiveEventPhase(phase, ev))
			if matched.CoverageGap || phaseGap {
				out.ScopedCoverageGap = true
				if out.GapReason == "" {
					if matched.GapReason.Valid() {
						out.GapReason = matched.GapReason
					} else {
						out.GapReason = ReasonCoverageGap
					}
				}
			}
		}
	}

	if out.GapReason == "" && (out.ScopedCoverageGap || (!out.IsNonTurnTrigger && !out.EventCoverageKnown && out.GlobalCoverageGap)) {
		if globalReason.Valid() {
			out.GapReason = globalReason
		} else {
			out.GapReason = ReasonMissingEvidence
		}
	}

	return out
}

func effectiveEventPhase(phase TurnPhase, ev *TurnEvent) TurnPhase {
	if ev != nil && ev.Phase.Valid() {
		return ev.Phase
	}
	return phase
}

func driverSupportsPhase(dc DriverCoverageStatus, phase TurnPhase) bool {
	switch phase {
	case PhasePreTurn:
		return dc.SupportsPreTurn
	case PhasePostTurn, PhaseCheckpoint:
		return dc.SupportsPostTurn
	case PhaseFailed, PhaseInterrupted:
		return dc.SupportsFailure
	case PhaseCancellation:
		return dc.SupportsCancel
	default:
		return true
	}
}

func fitUTF8Bound(s string, maxBytes int) bool {
	return len(s) <= maxBytes && utf8.ValidString(s)
}

func assessScopedCoverageDecW5(phase TurnPhase, ev *TurnEvent, coverage []DriverCoverageStatus) (ScopedCoverageAssessment, bool) {
	if len(coverage) > 128 || !fitUTF8Bound(string(phase), 32) {
		return ScopedCoverageAssessment{}, false
	}
	in := decw5.ScopedCoverageIn{
		Phase:          string(phase),
		PhaseIsNonTurn: phase.IsNonTurnTrigger(),
		Coverage:       make([]decw5.DriverCoverageIn, len(coverage)),
	}
	if ev != nil {
		if !fitUTF8Bound(string(ev.Phase), 32) || !fitUTF8Bound(string(ev.Runtime), 32) ||
			!fitUTF8Bound(string(ev.MemberRole), 32) || !fitUTF8Bound(string(ev.CoverageGapReason), 64) {
			return ScopedCoverageAssessment{}, false
		}
		in.HasEv = true
		in.EvPhase = string(ev.Phase)
		in.EvPhaseValid = ev.Phase.Valid()
		in.EvPhaseIsNonTurn = ev.Phase.IsNonTurnTrigger()
		in.EvRuntime = string(ev.Runtime)
		in.EvMemberRole = string(ev.MemberRole)
		in.EvMissingHook = ev.MissingHook
		in.EvGapReason = string(ev.CoverageGapReason)
		in.EvGapReasonValid = ev.CoverageGapReason.Valid()
	}
	for i, dc := range coverage {
		if !fitUTF8Bound(string(dc.Runtime), 32) || !fitUTF8Bound(string(dc.MemberRole), 32) || !fitUTF8Bound(string(dc.GapReason), 64) {
			return ScopedCoverageAssessment{}, false
		}
		in.Coverage[i] = decw5.DriverCoverageIn{
			Runtime:          string(dc.Runtime),
			MemberRole:       string(dc.MemberRole),
			SupportsPreTurn:  dc.SupportsPreTurn,
			SupportsPostTurn: dc.SupportsPostTurn,
			SupportsFailure:  dc.SupportsFailure,
			SupportsCancel:   dc.SupportsCancel,
			CoverageGap:      dc.CoverageGap,
			GapReason:        string(dc.GapReason),
			GapReasonValid:   dc.GapReason.Valid(),
		}
	}
	out, err := decw5.TryAssessScopedCoverage(in)
	if err != nil {
		return ScopedCoverageAssessment{}, false
	}
	return ScopedCoverageAssessment{
		IsNonTurnTrigger:   out.IsNonTurnTrigger,
		EventCoverageKnown: out.EventCoverageKnown,
		ScopedCoverageGap:  out.ScopedCoverageGap,
		GlobalCoverageGap:  out.GlobalCoverageGap,
		GapReason:          ReasonCode(out.GapReason),
	}, true
}
