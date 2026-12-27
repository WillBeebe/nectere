package shadow

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/mater/kernel"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// WholeTurnComparatorExclusions enumerates every non-semantic timing or telemetry
// field ignored by CompareWholeTurnBatches, matching N00 ExplicitComparatorExclusions.
var WholeTurnComparatorExclusions = []string{
	"decision_batch.evaluation_latency_ns",
	"decision_batch.deliberation.passes[].latency_ns",
}

// WholeTurnFieldDiff identifies the exact first semantic mismatch between an
// expected oracle DecisionBatch and a candidate whole-turn shadow DecisionBatch.
type WholeTurnFieldDiff struct {
	FieldPath string `json:"field_path"`
	Expected  string `json:"expected"`
	Actual    string `json:"actual"`
	Category  string `json:"category"`
}

func (d *WholeTurnFieldDiff) Error() string {
	if d == nil {
		return "<nil>"
	}
	return fmt.Sprintf("%s [%s]: expected %s, got %s", d.FieldPath, d.Category, d.Expected, d.Actual)
}

func wtFirstDiff(path, category string, want, got any) *WholeTurnFieldDiff {
	return &WholeTurnFieldDiff{
		FieldPath: path,
		Expected:  fmt.Sprintf("%v", want),
		Actual:    fmt.Sprintf("%v", got),
		Category:  category,
	}
}

// CompareWholeTurnResult verifies that got produced a value decision with zero
// requested effect slots and compares its DecisionBatch against want.
func CompareWholeTurnResult(want contract.DecisionBatch, got WholeTurnResult) (*WholeTurnFieldDiff, error) {
	if len(got.Slots) != 0 {
		return wtFirstDiff("whole_turn.slots.len", "effect_slot", 0, len(got.Slots)), nil
	}
	if got.Decision == nil {
		if got.DecisionRecord != nil && got.DecisionRecord.Outcome != kernel.OutcomeValue {
			return wtFirstDiff("whole_turn.outcome", "outcome", string(kernel.OutcomeValue), fmt.Sprintf("%s:%s", got.DecisionRecord.Outcome, got.DecisionRecord.Reason)), nil
		}
		return wtFirstDiff("whole_turn.decision", "outcome", "present", "nil"), nil
	}
	if got.DecisionRecord != nil && got.DecisionRecord.Outcome != kernel.OutcomeValue {
		return wtFirstDiff("whole_turn.outcome", "outcome", string(kernel.OutcomeValue), fmt.Sprintf("%s:%s", got.DecisionRecord.Outcome, got.DecisionRecord.Reason)), nil
	}
	return CompareWholeTurnBatches(want, got.Decision.Batch)
}

// CompareWholeTurnBatches validates both batches, checks contract.AllDimensions()
// order and SortActionsForExecution canonical ordering, compares every semantic
// field, excludes only WholeTurnComparatorExclusions, and performs a normalized
// canonical JSON catch-all comparison.
func CompareWholeTurnBatches(want, got contract.DecisionBatch) (*WholeTurnFieldDiff, error) {
	if err := want.Validate(); err != nil {
		return nil, fmt.Errorf("shadow compare: validate expected batch: %w", err)
	}
	if err := got.Validate(); err != nil {
		return nil, fmt.Errorf("shadow compare: validate actual batch: %w", err)
	}
	wantSorted, err := contract.SortActionsForExecution(want.Actions)
	if err != nil {
		return nil, fmt.Errorf("shadow compare: sort expected actions: %w", err)
	}
	gotSorted, err := contract.SortActionsForExecution(got.Actions)
	if err != nil {
		return nil, fmt.Errorf("shadow compare: sort actual actions: %w", err)
	}

	if want.SchemaVersion != got.SchemaVersion {
		return wtFirstDiff("decision_batch.schema_version", "version", want.SchemaVersion, got.SchemaVersion), nil
	}
	if want.VocabularyVersion != got.VocabularyVersion {
		return wtFirstDiff("decision_batch.vocabulary_version", "version", want.VocabularyVersion, got.VocabularyVersion), nil
	}
	if want.VocabularyDigest != got.VocabularyDigest {
		return wtFirstDiff("decision_batch.vocabulary_digest", "version", want.VocabularyDigest, got.VocabularyDigest), nil
	}
	if want.DecisionID != got.DecisionID {
		return wtFirstDiff("decision_batch.decision_id", "identity", want.DecisionID, got.DecisionID), nil
	}
	if want.SnapshotID != got.SnapshotID {
		return wtFirstDiff("decision_batch.snapshot_id", "identity", want.SnapshotID, got.SnapshotID), nil
	}
	if want.SnapshotDigest != got.SnapshotDigest {
		return wtFirstDiff("decision_batch.snapshot_digest", "identity", want.SnapshotDigest, got.SnapshotDigest), nil
	}
	if want.TriggerEventID != got.TriggerEventID {
		return wtFirstDiff("decision_batch.trigger_event_id", "identity", want.TriggerEventID, got.TriggerEventID), nil
	}
	if want.SwarmID != got.SwarmID {
		return wtFirstDiff("decision_batch.swarm_id", "identity", want.SwarmID, got.SwarmID), nil
	}
	if want.PolicyVersion != got.PolicyVersion {
		return wtFirstDiff("decision_batch.policy_version", "policy", want.PolicyVersion, got.PolicyVersion), nil
	}
	if want.Fallback != got.Fallback {
		return wtFirstDiff("decision_batch.fallback", "fallback", want.Fallback, got.Fallback), nil
	}
	if want.FallbackReason != got.FallbackReason {
		return wtFirstDiff("decision_batch.fallback_reason", "reason", want.FallbackReason, got.FallbackReason), nil
	}
	if want.TargetActive != got.TargetActive {
		return wtFirstDiff("decision_batch.target_active", "arbitration", want.TargetActive, got.TargetActive), nil
	}
	if want.ExpectedWorkforceRev != got.ExpectedWorkforceRev {
		return wtFirstDiff("decision_batch.expected_workforce_rev", "revision", want.ExpectedWorkforceRev, got.ExpectedWorkforceRev), nil
	}
	if want.ExpectedDemandRev != got.ExpectedDemandRev {
		return wtFirstDiff("decision_batch.expected_demand_rev", "revision", want.ExpectedDemandRev, got.ExpectedDemandRev), nil
	}
	if want.ExpectedPlanHead != got.ExpectedPlanHead {
		return wtFirstDiff("decision_batch.expected_plan_head", "revision", want.ExpectedPlanHead, got.ExpectedPlanHead), nil
	}
	if want.NoChangeReason != got.NoChangeReason {
		return wtFirstDiff("decision_batch.no_change_reason", "reason", want.NoChangeReason, got.NoChangeReason), nil
	}
	if want.NoChangeExplanation != got.NoChangeExplanation {
		return wtFirstDiff("decision_batch.no_change_explanation", "no_change", want.NoChangeExplanation, got.NoChangeExplanation), nil
	}
	if want.UnusedSlotsExplanation != got.UnusedSlotsExplanation {
		return wtFirstDiff("decision_batch.unused_slots_explanation", "explanation", want.UnusedSlotsExplanation, got.UnusedSlotsExplanation), nil
	}
	if !want.EvaluatedAt.Equal(got.EvaluatedAt) {
		return wtFirstDiff("decision_batch.evaluated_at", "clock", want.EvaluatedAt.UTC().Format(time.RFC3339Nano), got.EvaluatedAt.UTC().Format(time.RFC3339Nano)), nil
	}

	if diff := wtCompareEightDispositions(want.Dispositions, got.Dispositions); diff != nil {
		return diff, nil
	}
	if diff := wtCompareDeliberation(want.Deliberation, got.Deliberation); diff != nil {
		return diff, nil
	}
	if diff := wtCompareActionSlices("decision_batch.actions", want.Actions, got.Actions); diff != nil {
		return diff, nil
	}
	if diff := wtCompareActionSlices("decision_batch.sorted_actions_want", wantSorted, want.Actions); diff != nil {
		return diff, nil
	}
	if diff := wtCompareActionSlices("decision_batch.sorted_actions_got", gotSorted, got.Actions); diff != nil {
		return diff, nil
	}
	if diff := wtCompareActionSlices("decision_batch.sorted_actions", wantSorted, gotSorted); diff != nil {
		return diff, nil
	}

	wNorm := normalizeBatchForCanonicalCompare(want)
	gNorm := normalizeBatchForCanonicalCompare(got)
	wRaw, err := encodeCanonical(wNorm)
	if err != nil {
		return nil, fmt.Errorf("shadow compare: encode normalized want: %w", err)
	}
	gRaw, err := encodeCanonical(gNorm)
	if err != nil {
		return nil, fmt.Errorf("shadow compare: encode normalized got: %w", err)
	}
	if !bytes.Equal(wRaw, gRaw) {
		return wtFirstDiff("decision_batch.canonical_json", "canonical", string(wRaw), string(gRaw)), nil
	}
	return nil, nil
}

func normalizeBatchForCanonicalCompare(b contract.DecisionBatch) contract.DecisionBatch {
	cp := collective.CloneDecisionBatch(b)
	cp.EvaluationLatency = 0
	cp.EvaluatedAt = cp.EvaluatedAt.UTC()
	if cp.Deliberation != nil {
		for i := range cp.Deliberation.Passes {
			cp.Deliberation.Passes[i].LatencyNs = 0
		}
	}
	if len(cp.Actions) == 0 {
		cp.Actions = nil
	}
	return cp
}

func wtCompareEightDispositions(want, got contract.EightDispositions) *WholeTurnFieldDiff {
	dims := contract.AllDimensions()
	ws := want.Slice()
	gs := got.Slice()
	for i, dim := range dims {
		w, g := ws[i], gs[i]
		prefix := fmt.Sprintf("decision_batch.dispositions.%s", dim)
		if w.Dimension != dim {
			return wtFirstDiff(prefix+".dimension_order_want", "disposition", dim, w.Dimension)
		}
		if g.Dimension != dim {
			return wtFirstDiff(prefix+".dimension_order_got", "disposition", dim, g.Dimension)
		}
		if w.Status != g.Status {
			return wtFirstDiff(prefix+".status", "disposition", w.Status, g.Status)
		}
		if w.Reason != g.Reason {
			return wtFirstDiff(prefix+".reason", "reason", w.Reason, g.Reason)
		}
		if w.LimitingDimension != g.LimitingDimension {
			return wtFirstDiff(prefix+".limiting_dimension", "disposition", w.LimitingDimension, g.LimitingDimension)
		}
		if w.ReusedFromSnapshotID != g.ReusedFromSnapshotID {
			return wtFirstDiff(prefix+".reused_from_snapshot_id", "cache_reuse", w.ReusedFromSnapshotID, g.ReusedFromSnapshotID)
		}
		if w.Summary != g.Summary {
			return wtFirstDiff(prefix+".summary", "disposition", w.Summary, g.Summary)
		}
		if diff := wtCompareEvidenceRefs(prefix+".evidence_refs", w.EvidenceRefs, g.EvidenceRefs); diff != nil {
			return diff
		}
		if diff := wtCompareBlockerOverlay(prefix+".blocker_overlay", w.BlockerOverlay, g.BlockerOverlay); diff != nil {
			return diff
		}
	}
	return nil
}

func wtCompareEvidenceRefs(prefix string, want, got []contract.EvidenceRef) *WholeTurnFieldDiff {
	if len(want) != len(got) {
		return wtFirstDiff(prefix+".len", "evidence", len(want), len(got))
	}
	for i := range want {
		p := fmt.Sprintf("%s[%d]", prefix, i)
		if want[i].Kind != got[i].Kind {
			return wtFirstDiff(p+".kind", "evidence", want[i].Kind, got[i].Kind)
		}
		if want[i].RefID != got[i].RefID {
			return wtFirstDiff(p+".ref_id", "witness", want[i].RefID, got[i].RefID)
		}
		if want[i].Digest != got[i].Digest {
			return wtFirstDiff(p+".digest", "evidence", want[i].Digest, got[i].Digest)
		}
	}
	return nil
}

func wtCompareBlockerOverlay(prefix string, want, got *contract.BlockerOverlay) *WholeTurnFieldDiff {
	if (want == nil) != (got == nil) {
		return wtFirstDiff(prefix, "blocker", want != nil, got != nil)
	}
	if want == nil {
		return nil
	}
	if want.Blocker != got.Blocker {
		return wtFirstDiff(prefix+".blocker", "blocker", want.Blocker, got.Blocker)
	}
	if want.Reason != got.Reason {
		return wtFirstDiff(prefix+".reason", "reason", want.Reason, got.Reason)
	}
	if want.MissingFactRef != got.MissingFactRef {
		return wtFirstDiff(prefix+".missing_fact_ref", "blocker", want.MissingFactRef, got.MissingFactRef)
	}
	if want.ScopedCoverageGap != got.ScopedCoverageGap {
		return wtFirstDiff(prefix+".scoped_coverage_gap", "coverage", want.ScopedCoverageGap, got.ScopedCoverageGap)
	}
	if want.EventCoverageKnown != got.EventCoverageKnown {
		return wtFirstDiff(prefix+".event_coverage_known", "coverage", want.EventCoverageKnown, got.EventCoverageKnown)
	}
	return nil
}

func wtCompareDeliberation(want, got *contract.DeliberationSummary) *WholeTurnFieldDiff {
	if (want == nil) != (got == nil) {
		return wtFirstDiff("decision_batch.deliberation", "deliberation", want != nil, got != nil)
	}
	if want == nil {
		return nil
	}
	if want.Depth != got.Depth {
		return wtFirstDiff("decision_batch.deliberation.depth", "deliberation", want.Depth, got.Depth)
	}
	if want.TriggeredBy != got.TriggeredBy {
		return wtFirstDiff("decision_batch.deliberation.triggered_by", "deliberation", want.TriggeredBy, got.TriggeredBy)
	}
	if want.StoppedBecause != got.StoppedBecause {
		return wtFirstDiff("decision_batch.deliberation.stopped_because", "deliberation", want.StoppedBecause, got.StoppedBecause)
	}
	if want.RevertedToRule != got.RevertedToRule {
		return wtFirstDiff("decision_batch.deliberation.reverted_to_rule", "deliberation", want.RevertedToRule, got.RevertedToRule)
	}
	if want.ChallengeChanged != got.ChallengeChanged {
		return wtFirstDiff("decision_batch.deliberation.challenge_changed", "deliberation", want.ChallengeChanged, got.ChallengeChanged)
	}
	if len(want.Passes) != len(got.Passes) {
		return wtFirstDiff("decision_batch.deliberation.passes.len", "deliberation", len(want.Passes), len(got.Passes))
	}
	for i := range want.Passes {
		wp, gp := want.Passes[i], got.Passes[i]
		p := fmt.Sprintf("decision_batch.deliberation.passes[%d]", i)
		if wp.PassIndex != gp.PassIndex {
			return wtFirstDiff(p+".pass_index", "deliberation", wp.PassIndex, gp.PassIndex)
		}
		if wp.QuestionKind != gp.QuestionKind {
			return wtFirstDiff(p+".question_kind", "deliberation", wp.QuestionKind, gp.QuestionKind)
		}
		if wp.NewEvidenceRef != gp.NewEvidenceRef {
			return wtFirstDiff(p+".new_evidence_ref", "deliberation", wp.NewEvidenceRef, gp.NewEvidenceRef)
		}
		if wp.CandidateHash != gp.CandidateHash {
			return wtFirstDiff(p+".candidate_hash", "deliberation", wp.CandidateHash, gp.CandidateHash)
		}
		if wp.StopReason != gp.StopReason {
			return wtFirstDiff(p+".stop_reason", "reason", wp.StopReason, gp.StopReason)
		}
		if wp.ChangedAction != gp.ChangedAction {
			return wtFirstDiff(p+".changed_action", "deliberation", wp.ChangedAction, gp.ChangedAction)
		}
	}
	return nil
}

func wtCompareActionSlices(prefix string, want, got []contract.Action) *WholeTurnFieldDiff {
	if len(want) != len(got) {
		return wtFirstDiff(prefix+".len", "action", len(want), len(got))
	}
	for i := range want {
		if diff := wtCompareAction(fmt.Sprintf("%s[%d]", prefix, i), want[i], got[i]); diff != nil {
			return diff
		}
	}
	return nil
}

func wtCompareAction(prefix string, w, g contract.Action) *WholeTurnFieldDiff {
	if w.ActionID != g.ActionID {
		return wtFirstDiff(prefix+".action_id", "identity", w.ActionID, g.ActionID)
	}
	if w.Kind != g.Kind {
		return wtFirstDiff(prefix+".kind", "action", w.Kind, g.Kind)
	}
	if w.Dimension != g.Dimension {
		return wtFirstDiff(prefix+".dimension", "action", w.Dimension, g.Dimension)
	}
	if w.AuthorityMode != g.AuthorityMode {
		return wtFirstDiff(prefix+".authority_mode", "authority", w.AuthorityMode, g.AuthorityMode)
	}
	if w.Reason != g.Reason {
		return wtFirstDiff(prefix+".reason", "reason", w.Reason, g.Reason)
	}
	if w.Subject != g.Subject {
		return wtCompareSubject(prefix+".subject", w.Subject, g.Subject)
	}
	if w.Preconditions != g.Preconditions {
		return wtComparePreconditions(prefix+".preconditions", w.Preconditions, g.Preconditions)
	}
	if !slices.Equal(w.DependsOnActions, g.DependsOnActions) {
		return wtFirstDiff(prefix+".depends_on_actions", "deps", strings.Join(w.DependsOnActions, ","), strings.Join(g.DependsOnActions, ","))
	}
	if diff := wtCompareEvidenceRefs(prefix+".evidence_refs", w.EvidenceRefs, g.EvidenceRefs); diff != nil {
		return diff
	}
	return wtCompareActionParams(prefix+".params", w.Params, g.Params)
}

func wtCompareSubject(prefix string, w, g contract.ActionSubject) *WholeTurnFieldDiff {
	if w.GroupID != g.GroupID {
		return wtFirstDiff(prefix+".group_id", "subject", w.GroupID, g.GroupID)
	}
	if w.SwarmID != g.SwarmID {
		return wtFirstDiff(prefix+".swarm_id", "subject", w.SwarmID, g.SwarmID)
	}
	if w.TaskName != g.TaskName {
		return wtFirstDiff(prefix+".task_name", "subject", w.TaskName, g.TaskName)
	}
	if w.MemberName != g.MemberName {
		return wtFirstDiff(prefix+".member_name", "witness", w.MemberName, g.MemberName)
	}
	if w.ReviewID != g.ReviewID {
		return wtFirstDiff(prefix+".review_id", "witness", w.ReviewID, g.ReviewID)
	}
	if w.ProfileID != g.ProfileID {
		return wtFirstDiff(prefix+".profile_id", "subject", w.ProfileID, g.ProfileID)
	}
	return wtFirstDiff(prefix, "subject", w, g)
}

func wtComparePreconditions(prefix string, w, g contract.ActionPreconditions) *WholeTurnFieldDiff {
	if w.ExpectedPlanHead != g.ExpectedPlanHead {
		return wtFirstDiff(prefix+".expected_plan_head", "preconditions", w.ExpectedPlanHead, g.ExpectedPlanHead)
	}
	if w.ExpectedTaskGen != g.ExpectedTaskGen {
		return wtFirstDiff(prefix+".expected_task_gen", "preconditions", w.ExpectedTaskGen, g.ExpectedTaskGen)
	}
	if w.ExpectedDemandRev != g.ExpectedDemandRev {
		return wtFirstDiff(prefix+".expected_demand_rev", "preconditions", w.ExpectedDemandRev, g.ExpectedDemandRev)
	}
	if w.ExpectedWorkforceRev != g.ExpectedWorkforceRev {
		return wtFirstDiff(prefix+".expected_workforce_rev", "preconditions", w.ExpectedWorkforceRev, g.ExpectedWorkforceRev)
	}
	if w.ExpectedPoolRev != g.ExpectedPoolRev {
		return wtFirstDiff(prefix+".expected_pool_rev", "preconditions", w.ExpectedPoolRev, g.ExpectedPoolRev)
	}
	if w.RequiresLeaseStopped != g.RequiresLeaseStopped {
		return wtFirstDiff(prefix+".requires_lease_stopped", "preconditions", w.RequiresLeaseStopped, g.RequiresLeaseStopped)
	}
	return wtFirstDiff(prefix, "preconditions", w, g)
}

func wtCompareActionParams(prefix string, w, g contract.ActionParams) *WholeTurnFieldDiff {
	if w.TargetSlots != g.TargetSlots {
		return wtFirstDiff(prefix+".target_slots", "params", w.TargetSlots, g.TargetSlots)
	}
	if w.DeltaSlots != g.DeltaSlots {
		return wtFirstDiff(prefix+".delta_slots", "params", w.DeltaSlots, g.DeltaSlots)
	}
	if w.ReuseIdleCount != g.ReuseIdleCount {
		return wtFirstDiff(prefix+".reuse_idle_count", "params", w.ReuseIdleCount, g.ReuseIdleCount)
	}
	if w.SpawnBatchCount != g.SpawnBatchCount {
		return wtFirstDiff(prefix+".spawn_batch_count", "params", w.SpawnBatchCount, g.SpawnBatchCount)
	}
	if !slices.Equal(w.AssignTaskNames, g.AssignTaskNames) {
		return wtFirstDiff(prefix+".assign_task_names", "params", strings.Join(w.AssignTaskNames, ","), strings.Join(g.AssignTaskNames, ","))
	}
	if !slices.Equal(w.ReviewTaskNames, g.ReviewTaskNames) {
		return wtFirstDiff(prefix+".review_task_names", "witness", strings.Join(w.ReviewTaskNames, ","), strings.Join(g.ReviewTaskNames, ","))
	}
	if w.ProfileID != g.ProfileID {
		return wtFirstDiff(prefix+".profile_id", "params", w.ProfileID, g.ProfileID)
	}
	if w.TargetModel != g.TargetModel {
		return wtFirstDiff(prefix+".target_model", "params", w.TargetModel, g.TargetModel)
	}
	if w.HelperName != g.HelperName {
		return wtFirstDiff(prefix+".helper_name", "params", w.HelperName, g.HelperName)
	}
	if w.ProposalGateID != g.ProposalGateID {
		return wtFirstDiff(prefix+".proposal_gate_id", "params", w.ProposalGateID, g.ProposalGateID)
	}
	if diff := wtCompareJSONPtr(prefix+".split", "params", w.Split, g.Split); diff != nil {
		return diff
	}
	if diff := wtCompareJSONPtr(prefix+".merge", "params", w.Merge, g.Merge); diff != nil {
		return diff
	}
	if (w.Speculation == nil) != (g.Speculation == nil) {
		return wtFirstDiff(prefix+".speculation", "params", w.Speculation != nil, g.Speculation != nil)
	}
	if w.Speculation != nil && *w.Speculation != *g.Speculation {
		return wtFirstDiff(prefix+".speculation", "params", *w.Speculation, *g.Speculation)
	}
	return nil
}

func wtCompareJSONPtr[T any](prefix, category string, w, g *T) *WholeTurnFieldDiff {
	if (w == nil) != (g == nil) {
		return wtFirstDiff(prefix, category, w != nil, g != nil)
	}
	if w == nil {
		return nil
	}
	wRaw, _ := json.Marshal(w)
	gRaw, _ := json.Marshal(g)
	if !bytes.Equal(wRaw, gRaw) {
		return wtFirstDiff(prefix, category, string(wRaw), string(gRaw))
	}
	return nil
}

// MapGraphErrorToReason converts a GraphMutationValidator error into the exact
// canonical ReasonCode used by collective graph evaluation so callers can freeze
// validation outcomes strictly outside the pure Mater shadow package.
func MapGraphErrorToReason(err error) contract.ReasonCode {
	switch {
	case err == nil:
		return contract.ReasonOK
	case errors.Is(err, contract.ErrStalePlanHead):
		return contract.ReasonStalePlanHead
	case errors.Is(err, contract.ErrStaleTaskGeneration):
		return contract.ReasonStaleLeaseGeneration
	case errors.Is(err, contract.ErrActiveLeaseRewrite):
		return contract.ReasonStaleLeaseGeneration
	case errors.Is(err, contract.ErrAuthorityDenied):
		return contract.ReasonAuthorityExceeded
	case errors.Is(err, contract.ErrIncompatibleActions):
		return contract.ReasonWorkspaceConflict
	case errors.Is(err, contract.ErrActionDependencyCycle):
		return contract.ReasonWaitingDependency
	default:
		return contract.ReasonNoChange
	}
}
