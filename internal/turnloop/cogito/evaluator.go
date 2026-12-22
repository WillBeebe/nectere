package cogito

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// Compile-time check that Evaluator satisfies contract.CogitoEvaluator.
var _ contract.CogitoEvaluator = (*Evaluator)(nil)

const (
	defaultCPUHeadroomPct      = 125 // 25% safety headroom over observed peak CPU
	defaultMemoryHeadroomPct   = 125 // 25% safety headroom over observed peak RAM
	defaultRetryStallThreshold = 2   // >=2 retries with zero verified progress => strategy blocker
	defaultErrorStallThreshold = 3   // >=3 recent errors with zero verified progress => strategy blocker
)

// SplitCandidateProvider optionally supplies bounded local split hints derived
// from the caller's owned task paths. Evaluator filters all hints through
// FilterSafeSplitCandidates (enforcing contract.SplitCandidateHint.IsParallelSafe).
type SplitCandidateProvider func(ctx context.Context, input contract.CogitoInput) []contract.SplitCandidateHint

// EvaluatorConfig configures the zero-LLM local Cogito evaluator.
type EvaluatorConfig struct {
	// Profiles maps operator-reviewed profile IDs to fixed resource profiles
	// used when assessing SmallerProfileFeasible.
	Profiles map[string]contract.ResourceProfile

	// CPUHeadroomPct is the percentage multiplier applied to observed peak CPU
	// before a smaller profile is considered safe (defaults to 125 = +25%).
	CPUHeadroomPct int

	// MemoryHeadroomPct is the percentage multiplier applied to observed peak
	// memory before a smaller profile is considered safe (defaults to 125).
	// Memory is never shrunk when ObservedResourceUsage.PeakMemoryMiB == 0.
	MemoryHeadroomPct int

	// RetryStallThreshold sets how many retries without verified progress
	// trigger a strategy blocker (defaults to 2).
	RetryStallThreshold int

	// ErrorStallThreshold sets how many consecutive/recent errors without
	// verified progress trigger a strategy blocker (defaults to 3).
	ErrorStallThreshold int

	// SplitCandidates optionally supplies candidate parallel splits for local
	// filtering through IsParallelSafe().
	SplitCandidates SplitCandidateProvider
}

// Evaluator performs deterministic, zero-extra-LLM-call local evaluation at
// each logical turn boundary (Revision 5 §1.3).
type Evaluator struct {
	profiles            map[string]contract.ResourceProfile
	cpuHeadroomPct      int
	memoryHeadroomPct   int
	retryStallThreshold int
	errorStallThreshold int
	splitProvider       SplitCandidateProvider
}

// NewEvaluator creates a local CogitoEvaluator with safe defaults.
func NewEvaluator(cfg EvaluatorConfig) *Evaluator {
	cpuPct := cfg.CPUHeadroomPct
	if cpuPct < 100 {
		cpuPct = defaultCPUHeadroomPct
	}
	memPct := cfg.MemoryHeadroomPct
	if memPct < 100 {
		memPct = defaultMemoryHeadroomPct
	}
	retryThresh := cfg.RetryStallThreshold
	if retryThresh <= 0 {
		retryThresh = defaultRetryStallThreshold
	}
	errThresh := cfg.ErrorStallThreshold
	if errThresh <= 0 {
		errThresh = defaultErrorStallThreshold
	}

	profiles := make(map[string]contract.ResourceProfile, len(cfg.Profiles))
	for id, p := range cfg.Profiles {
		if p.Validate() == nil {
			key := id
			if key == "" {
				key = p.ProfileID
			}
			profiles[key] = contract.ResourceProfile{
				ProfileID:          p.ProfileID,
				ProfileRevision:    p.ProfileRevision,
				WorkClass:          p.WorkClass,
				Vector:             p.Vector.Clone(),
				MaxRuntime:         p.MaxRuntime,
				ZeroPriced:         p.ZeroPriced,
				HeavyComputeHint:   p.HeavyComputeHint,
				FallbackProfileIDs: slices.Clone(p.FallbackProfileIDs),
			}
		}
	}

	return &Evaluator{
		profiles:            profiles,
		cpuHeadroomPct:      cpuPct,
		memoryHeadroomPct:   memPct,
		retryStallThreshold: retryThresh,
		errorStallThreshold: errThresh,
		splitProvider:       cfg.SplitCandidates,
	}
}

// EvaluateLocal evaluates one logical turn event locally with zero LLM calls.
func (e *Evaluator) EvaluateLocal(ctx context.Context, input contract.CogitoInput) (contract.CogitoObservation, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return contract.CogitoObservation{}, err
		}
	}
	if err := ValidateTurnEventPrivacy(input.Event); err != nil {
		return contract.CogitoObservation{}, err
	}
	if err := input.ActiveVector.Validate(); err != nil {
		return contract.CogitoObservation{}, err
	}
	if input.ObservedPeakUsage != nil {
		if err := input.ObservedPeakUsage.Validate(); err != nil {
			return contract.CogitoObservation{}, err
		}
	}
	if input.LastCheckpointRef != "" {
		if err := ValidateOpaqueToken("last_checkpoint_ref", input.LastCheckpointRef, true); err != nil {
			return contract.CogitoObservation{}, err
		}
	}
	if input.OwnedPathsCount < 0 || input.RecentErrorCount < 0 {
		return contract.CogitoObservation{}, fmt.Errorf("%w: owned_paths_count and recent_error_count must be non-negative", contract.ErrInvalidEvent)
	}

	refs := dedupeAndSortEvidenceRefs(input.Event.EvidenceRefs)
	progress := input.Event.Progress

	// Strict progress discipline: heartbeats, messages, and retries never count
	// as verified progress or state change since checkpoint.
	changed := computeChangedSinceCheckpoint(input.Event.Phase, progress, refs, input.LastCheckpointRef)

	unknownOutcome := hasSignalRef(refs, "unknown_result") || hasSignalRef(refs, "outcome_unknown")
	checkpointIntact := hasSignalRef(refs, "checkpoint_intact")
	blocker, blockerReason := e.classifyBlocker(input, refs, changed, unknownOutcome, checkpointIntact)

	smallerFeasible, suggestedProfile := e.findSmallerProfile(input)

	var splitHints []contract.SplitCandidateHint
	if e.splitProvider != nil {
		splitHints = FilterSafeSplitCandidates(e.splitProvider(ctx, input))
	}

	safeHandoff, safeYield := classifyHandoffAndYield(input.Event.Phase, changed, blocker, unknownOutcome, checkpointIntact)

	missingFact := identifyMissingFact(input, progress, refs, blocker, blockerReason, unknownOutcome)

	obs := contract.CogitoObservation{
		ChangedSinceCheckpoint: changed,
		Progress:               progress,
		Blocker:                blocker,
		BlockerReason:          blockerReason,
		SmallerProfileFeasible: smallerFeasible,
		SuggestedProfileID:     suggestedProfile,
		SplitCandidates:        splitHints,
		SafeHandoffPoint:       safeHandoff,
		SafeYieldPoint:         safeYield,
		MissingFactRef:         missingFact,
		EvidenceRefs:           refs,
	}

	if err := ValidateObservationPrivacy(obs); err != nil {
		return contract.CogitoObservation{}, err
	}
	return obs, nil
}

// FilterSafeSplitCandidates retains only split hints that satisfy
// contract.SplitCandidateHint.IsParallelSafe() and privacy-safe opaque IDs,
// deduplicated and deterministically ordered by CandidateID.
func FilterSafeSplitCandidates(candidates []contract.SplitCandidateHint) []contract.SplitCandidateHint {
	if len(candidates) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(candidates))
	out := make([]contract.SplitCandidateHint, 0, len(candidates))
	for _, c := range candidates {
		if !c.IsParallelSafe() {
			continue
		}
		if ValidateOpaqueToken("candidate_id", c.CandidateID, true) != nil {
			continue
		}
		if c.ScopeDigest != "" && ValidateOpaqueToken("scope_digest", c.ScopeDigest, true) != nil {
			continue
		}
		if _, dup := seen[c.CandidateID]; dup {
			continue
		}
		seen[c.CandidateID] = struct{}{}
		out = append(out, c)
	}
	if len(out) == 0 {
		return nil
	}
	slices.SortFunc(out, func(a, b contract.SplitCandidateHint) int {
		return strings.Compare(a.CandidateID, b.CandidateID)
	})
	return out
}

// ExtractCheckpointRef returns the newest state-advancing checkpoint/artifact
// reference identifier carried by refs, or "" if none is present.
func ExtractCheckpointRef(refs []contract.EvidenceRef) string {
	for _, ref := range refs {
		if isCheckpointEvidenceKind(ref.Kind) {
			return ref.RefID
		}
	}
	return ""
}

func isCheckpointEvidenceKind(kind string) bool {
	switch strings.ToLower(kind) {
	case "checkpoint", "artifact", "receipt", "test_pass", "verification", "diff", "commit":
		return true
	default:
		return false
	}
}

func computeChangedSinceCheckpoint(phase contract.TurnPhase, progress contract.ProgressDelta, refs []contract.EvidenceRef, lastCheckpointRef string) bool {
	if progress.HasVerifiedProgress() {
		return true
	}
	if phase == contract.PhaseStartup || phase == contract.PhasePreTurn || phase.IsNonTurnTrigger() {
		return false
	}
	for _, ref := range refs {
		if !isCheckpointEvidenceKind(ref.Kind) {
			continue
		}
		if ref.RefID != "" && ref.RefID != lastCheckpointRef && (ref.Digest == "" || ref.Digest != lastCheckpointRef) {
			return true
		}
	}
	return false
}

func (e *Evaluator) classifyBlocker(input contract.CogitoInput, refs []contract.EvidenceRef, changed, unknownOutcome, checkpointIntact bool) (contract.BlockerKind, contract.ReasonCode) {
	if unknownOutcome {
		return contract.BlockerEvidence, contract.ReasonUnknownResult
	}
	if kind, reason, ok := blockerFromSignalRefs(refs); ok {
		return kind, reason
	}

	ev := input.Event
	switch ev.Phase {
	case contract.PhaseFailed:
		if input.RecentErrorCount >= e.errorStallThreshold || ev.Progress.Retries >= e.retryStallThreshold {
			return contract.BlockerStrategy, contract.ReasonFallbackDeterministic
		}
		return contract.BlockerEvidence, contract.ReasonMissingEvidence

	case contract.PhaseInterrupted:
		if changed || checkpointIntact {
			return contract.BlockerNone, contract.ReasonNoChange
		}
		return contract.BlockerCompute, contract.ReasonWaitingCleanup

	case contract.PhasePostTurn, contract.PhaseCheckpoint:
		if changed {
			return contract.BlockerNone, contract.ReasonOK
		}
		if ev.Progress.Retries >= e.retryStallThreshold || input.RecentErrorCount >= e.errorStallThreshold {
			return contract.BlockerStrategy, contract.ReasonFallbackDeterministic
		}
		if ev.Progress.Heartbeats > 0 || ev.Progress.Messages > 0 {
			// Chatter/heartbeat-only activity with zero verified progress.
			return contract.BlockerEvidence, contract.ReasonNoChange
		}
		if ev.MissingHook {
			return contract.BlockerEvidence, coverageReasonOrDefault(ev.CoverageGapReason)
		}
		return contract.BlockerNone, contract.ReasonNoChange

	default:
		// startup, pre_turn, and non-turn triggers.
		if ev.MissingHook {
			return contract.BlockerEvidence, coverageReasonOrDefault(ev.CoverageGapReason)
		}
		return contract.BlockerNone, contract.ReasonNoChange
	}
}

func blockerFromSignalRefs(refs []contract.EvidenceRef) (contract.BlockerKind, contract.ReasonCode, bool) {
	for _, ref := range refs {
		k := strings.ToLower(ref.Kind)
		if k != "signal" && k != "blocker" {
			continue
		}
		switch strings.ToLower(ref.RefID) {
		case "quota_exhausted", "rate_limit":
			return contract.BlockerQuota, contract.ReasonQuotaExhausted, true
		case "budget_exhausted":
			return contract.BlockerQuota, contract.ReasonBudgetExhausted, true
		case "permission_denied", "approval_required", "authority_exceeded":
			return contract.BlockerPermission, contract.ReasonAuthorityExceeded, true
		case "workspace_conflict":
			return contract.BlockerWorkspaceConflict, contract.ReasonWorkspaceConflict, true
		case "waiting_dependency":
			return contract.BlockerDependency, contract.ReasonWaitingDependency, true
		case "waiting_input", "user_input_required":
			return contract.BlockerInput, contract.ReasonWaitingInput, true
		case "waiting_cpu":
			return contract.BlockerCompute, contract.ReasonWaitingCPU, true
		case "waiting_memory", "oom":
			return contract.BlockerCompute, contract.ReasonWaitingMemory, true
		case "waiting_accelerator":
			return contract.BlockerCompute, contract.ReasonWaitingAccelerator, true
		case "waiting_capacity":
			return contract.BlockerCompute, contract.ReasonWaitingCapacity, true
		case "deadline_unreachable":
			return contract.BlockerCompute, contract.ReasonDeadlineUnreachable, true
		case "pool_cordoned":
			return contract.BlockerCompute, contract.ReasonPoolCordoned, true
		case "owner_unavailable":
			return contract.BlockerCompute, contract.ReasonOwnerUnavailable, true
		case "coverage_gap":
			return contract.BlockerEvidence, contract.ReasonCoverageGap, true
		case "strategy_stall", "retry_loop":
			return contract.BlockerStrategy, contract.ReasonFallbackDeterministic, true
		}
	}
	return contract.BlockerNone, "", false
}

func hasSignalRef(refs []contract.EvidenceRef, target string) bool {
	for _, ref := range refs {
		k := strings.ToLower(ref.Kind)
		if (k == "signal" || k == "blocker") && strings.ToLower(ref.RefID) == target {
			return true
		}
	}
	return false
}

func (e *Evaluator) findSmallerProfile(input contract.CogitoInput) (bool, string) {
	if input.ObservedPeakUsage == nil || !input.ObservedPeakUsage.Known {
		return false, ""
	}
	if len(input.AvailableProfiles) == 0 || len(e.profiles) == 0 {
		return false, ""
	}
	active := input.ActiveVector
	if active.CPUMilli <= 0 || active.MemoryMiB <= 0 {
		return false, ""
	}

	reqCPU := applyHeadroom(input.ObservedPeakUsage.PeakCPUMilli, e.cpuHeadroomPct)
	reqMem := applyHeadroom(input.ObservedPeakUsage.PeakMemoryMiB, e.memoryHeadroomPct)
	memObserved := input.ObservedPeakUsage.PeakMemoryMiB > 0

	var best *contract.ResourceProfile
	for _, id := range input.AvailableProfiles {
		if id == "" || id == input.ActiveProfileID {
			continue
		}
		cand, ok := e.profiles[id]
		if !ok {
			continue
		}
		if !isStrictlySmallerVector(cand.Vector, active) {
			continue
		}
		if cand.Vector.CPUMilli < reqCPU {
			continue
		}
		if memObserved {
			if cand.Vector.MemoryMiB < reqMem {
				continue
			}
		} else {
			// Never shrink memory blindly without a non-zero memory observation.
			if cand.Vector.MemoryMiB < active.MemoryMiB {
				continue
			}
		}
		if best == nil || compareProfileSmaller(cand, *best) < 0 {
			copyCand := cand
			best = &copyCand
		}
	}
	if best == nil {
		return false, ""
	}
	return true, best.ProfileID
}

func applyHeadroom(observed int64, pct int) int64 {
	if observed <= 0 {
		return 0
	}
	// Ceil(observed * pct / 100) without floating-point drift.
	return (observed*int64(pct) + 99) / 100
}

func totalAcceleratorCount(v contract.ResourceVector) int64 {
	var total int64
	for _, a := range v.Accelerators {
		total += a.Count
	}
	return total
}

func isStrictlySmallerVector(cand, active contract.ResourceVector) bool {
	fits, _ := cand.FitsIn(active)
	if !fits {
		return false
	}
	if cand.CPUMilli < active.CPUMilli || cand.MemoryMiB < active.MemoryMiB {
		return true
	}
	if totalAcceleratorCount(cand) < totalAcceleratorCount(active) {
		return true
	}
	return false
}

func compareProfileSmaller(a, b contract.ResourceProfile) int {
	if a.Vector.CPUMilli != b.Vector.CPUMilli {
		if a.Vector.CPUMilli < b.Vector.CPUMilli {
			return -1
		}
		return 1
	}
	if a.Vector.MemoryMiB != b.Vector.MemoryMiB {
		if a.Vector.MemoryMiB < b.Vector.MemoryMiB {
			return -1
		}
		return 1
	}
	if accA, accB := totalAcceleratorCount(a.Vector), totalAcceleratorCount(b.Vector); accA != accB {
		if accA < accB {
			return -1
		}
		return 1
	}
	return strings.Compare(a.ProfileID, b.ProfileID)
}

func classifyHandoffAndYield(phase contract.TurnPhase, changed bool, blocker contract.BlockerKind, unknownOutcome, checkpointIntact bool) (safeHandoff, safeYield bool) {
	if unknownOutcome {
		return false, false
	}
	conflict := blocker == contract.BlockerWorkspaceConflict
	switch phase {
	case contract.PhaseStartup:
		return !conflict, !conflict
	case contract.PhasePreTurn:
		return false, !conflict
	case contract.PhaseCheckpoint:
		return changed && !conflict, changed && !conflict
	case contract.PhasePostTurn:
		return !conflict, !conflict
	case contract.PhaseFailed:
		return false, !conflict
	case contract.PhaseInterrupted:
		if (changed || checkpointIntact) && !conflict {
			return true, true
		}
		return false, false
	default:
		// Non-turn triggers are capacity/lifecycle signals, not active turn handoff points.
		return false, false
	}
}

func identifyMissingFact(input contract.CogitoInput, progress contract.ProgressDelta, refs []contract.EvidenceRef, blocker contract.BlockerKind, blockerReason contract.ReasonCode, unknownOutcome bool) string {
	if unknownOutcome {
		return "exec_outcome_unknown"
	}
	if progress.HasVerifiedProgress() && len(refs) == 0 {
		return "missing_progress_evidence"
	}
	if input.Event.MissingHook {
		return "missing_runtime_hook"
	}
	if blocker == contract.BlockerEvidence && blockerReason == contract.ReasonMissingEvidence {
		return "failure_evidence_ref"
	}
	if !input.Event.Phase.IsNonTurnTrigger() &&
		(input.ObservedPeakUsage == nil || !input.ObservedPeakUsage.Known) &&
		len(input.AvailableProfiles) > 0 && input.ActiveProfileID != "" {
		return "observed_peak_usage"
	}
	return ""
}

func coverageReasonOrDefault(r contract.ReasonCode) contract.ReasonCode {
	if r != "" && r.Valid() {
		return r
	}
	return contract.ReasonCoverageGap
}

func dedupeAndSortEvidenceRefs(in []contract.EvidenceRef) []contract.EvidenceRef {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]contract.EvidenceRef, 0, len(in))
	for _, ref := range in {
		key := ref.Kind + "\x00" + ref.RefID + "\x00" + ref.Digest
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, ref)
	}
	slices.SortFunc(out, func(a, b contract.EvidenceRef) int {
		if cmp := strings.Compare(a.Kind, b.Kind); cmp != 0 {
			return cmp
		}
		if cmp := strings.Compare(a.RefID, b.RefID); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.Digest, b.Digest)
	})
	return out
}
