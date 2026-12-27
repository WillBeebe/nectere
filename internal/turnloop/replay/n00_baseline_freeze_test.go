package replay

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	goruntime "runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/elastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
)

// ExplicitComparatorExclusions documents every non-semantic timing or process
// telemetry field excluded during DecisionBatch equality comparison.
var ExplicitComparatorExclusions = []string{
	"decision_batch.evaluation_latency_ns",
	"decision_batch.deliberation.passes[].latency_ns",
	"process.boot_elapsed_ns",
	"process.cpu_user_us",
	"process.cpu_sys_us",
	"runtime.mem_stats",
}

// SemanticFieldDiff identifies the exact first semantic mismatch between two
// validated DecisionBatches.
type SemanticFieldDiff struct {
	FieldPath string `json:"field_path"`
	Expected  string `json:"expected"`
	Actual    string `json:"actual"`
	Category  string `json:"category"`
}

func (d *SemanticFieldDiff) Error() string {
	if d == nil {
		return "<nil>"
	}
	return fmt.Sprintf("%s [%s]: expected %s, got %s", d.FieldPath, d.Category, d.Expected, d.Actual)
}

func firstDiff(path, category string, want, got any) *SemanticFieldDiff {
	return &SemanticFieldDiff{
		FieldPath: path,
		Expected:  fmt.Sprintf("%v", want),
		Actual:    fmt.Sprintf("%v", got),
		Category:  category,
	}
}

// CompareDecisionBatches validates both DecisionBatches, checks SortActionsForExecution
// ordering, compares every semantic field (including params, IDs, reasons,
// evidence/witness refs, deps, reused dimensions, preconditions, fallback,
// no-change, and injected-clock EvaluatedAt), excludes only ExplicitComparatorExclusions,
// and returns a structured first-field diff on mismatch.
func CompareDecisionBatches(want, got contract.DecisionBatch) (*SemanticFieldDiff, error) {
	if err := want.Validate(); err != nil {
		return nil, fmt.Errorf("validate expected batch: %w", err)
	}
	if err := got.Validate(); err != nil {
		return nil, fmt.Errorf("validate actual batch: %w", err)
	}
	wantSorted, err := contract.SortActionsForExecution(want.Actions)
	if err != nil {
		return nil, fmt.Errorf("sort expected actions: %w", err)
	}
	gotSorted, err := contract.SortActionsForExecution(got.Actions)
	if err != nil {
		return nil, fmt.Errorf("sort actual actions: %w", err)
	}

	if want.SchemaVersion != got.SchemaVersion {
		return firstDiff("decision_batch.schema_version", "version", want.SchemaVersion, got.SchemaVersion), nil
	}
	if want.VocabularyVersion != got.VocabularyVersion {
		return firstDiff("decision_batch.vocabulary_version", "version", want.VocabularyVersion, got.VocabularyVersion), nil
	}
	if want.VocabularyDigest != got.VocabularyDigest {
		return firstDiff("decision_batch.vocabulary_digest", "version", want.VocabularyDigest, got.VocabularyDigest), nil
	}
	if want.DecisionID != got.DecisionID {
		return firstDiff("decision_batch.decision_id", "identity", want.DecisionID, got.DecisionID), nil
	}
	if want.SnapshotID != got.SnapshotID {
		return firstDiff("decision_batch.snapshot_id", "identity", want.SnapshotID, got.SnapshotID), nil
	}
	if want.SnapshotDigest != got.SnapshotDigest {
		return firstDiff("decision_batch.snapshot_digest", "identity", want.SnapshotDigest, got.SnapshotDigest), nil
	}
	if want.TriggerEventID != got.TriggerEventID {
		return firstDiff("decision_batch.trigger_event_id", "identity", want.TriggerEventID, got.TriggerEventID), nil
	}
	if want.SwarmID != got.SwarmID {
		return firstDiff("decision_batch.swarm_id", "identity", want.SwarmID, got.SwarmID), nil
	}
	if want.PolicyVersion != got.PolicyVersion {
		return firstDiff("decision_batch.policy_version", "policy", want.PolicyVersion, got.PolicyVersion), nil
	}
	if want.Fallback != got.Fallback {
		return firstDiff("decision_batch.fallback", "fallback", want.Fallback, got.Fallback), nil
	}
	if want.FallbackReason != got.FallbackReason {
		return firstDiff("decision_batch.fallback_reason", "reason", want.FallbackReason, got.FallbackReason), nil
	}
	if want.TargetActive != got.TargetActive {
		return firstDiff("decision_batch.target_active", "arbitration", want.TargetActive, got.TargetActive), nil
	}
	if want.ExpectedWorkforceRev != got.ExpectedWorkforceRev {
		return firstDiff("decision_batch.expected_workforce_rev", "revision", want.ExpectedWorkforceRev, got.ExpectedWorkforceRev), nil
	}
	if want.ExpectedDemandRev != got.ExpectedDemandRev {
		return firstDiff("decision_batch.expected_demand_rev", "revision", want.ExpectedDemandRev, got.ExpectedDemandRev), nil
	}
	if want.ExpectedPlanHead != got.ExpectedPlanHead {
		return firstDiff("decision_batch.expected_plan_head", "revision", want.ExpectedPlanHead, got.ExpectedPlanHead), nil
	}
	if want.NoChangeReason != got.NoChangeReason {
		return firstDiff("decision_batch.no_change_reason", "reason", want.NoChangeReason, got.NoChangeReason), nil
	}
	if want.NoChangeExplanation != got.NoChangeExplanation {
		return firstDiff("decision_batch.no_change_explanation", "no_change", want.NoChangeExplanation, got.NoChangeExplanation), nil
	}
	if want.UnusedSlotsExplanation != got.UnusedSlotsExplanation {
		return firstDiff("decision_batch.unused_slots_explanation", "explanation", want.UnusedSlotsExplanation, got.UnusedSlotsExplanation), nil
	}
	if !want.EvaluatedAt.Equal(got.EvaluatedAt) {
		return firstDiff("decision_batch.evaluated_at", "clock", want.EvaluatedAt.UTC().Format(time.RFC3339Nano), got.EvaluatedAt.UTC().Format(time.RFC3339Nano)), nil
	}

	if diff := compareEightDispositions(want.Dispositions, got.Dispositions); diff != nil {
		return diff, nil
	}
	if diff := compareDeliberationSummary(want.Deliberation, got.Deliberation); diff != nil {
		return diff, nil
	}

	if diff := compareActionSlices("decision_batch.actions", want.Actions, got.Actions); diff != nil {
		return diff, nil
	}
	// Verify canonical execution order matches SortActionsForExecution on both batches.
	if diff := compareActionSlices("decision_batch.sorted_actions_want", wantSorted, want.Actions); diff != nil {
		return diff, nil
	}
	if diff := compareActionSlices("decision_batch.sorted_actions_got", gotSorted, got.Actions); diff != nil {
		return diff, nil
	}
	if diff := compareActionSlices("decision_batch.sorted_actions", wantSorted, gotSorted); diff != nil {
		return diff, nil
	}
	return nil, nil
}

func compareEightDispositions(want, got contract.EightDispositions) *SemanticFieldDiff {
	ws := want.Slice()
	gs := got.Slice()
	for i := range ws {
		w, g := ws[i], gs[i]
		prefix := fmt.Sprintf("decision_batch.dispositions.%s", w.Dimension)
		if w.Dimension != g.Dimension {
			return firstDiff(prefix+".dimension", "disposition", w.Dimension, g.Dimension)
		}
		if w.Status != g.Status {
			return firstDiff(prefix+".status", "disposition", w.Status, g.Status)
		}
		if w.Reason != g.Reason {
			return firstDiff(prefix+".reason", "reason", w.Reason, g.Reason)
		}
		if w.LimitingDimension != g.LimitingDimension {
			return firstDiff(prefix+".limiting_dimension", "disposition", w.LimitingDimension, g.LimitingDimension)
		}
		if w.ReusedFromSnapshotID != g.ReusedFromSnapshotID {
			return firstDiff(prefix+".reused_from_snapshot_id", "cache_reuse", w.ReusedFromSnapshotID, g.ReusedFromSnapshotID)
		}
		if w.Summary != g.Summary {
			return firstDiff(prefix+".summary", "disposition", w.Summary, g.Summary)
		}
		if diff := compareEvidenceRefs(prefix+".evidence_refs", w.EvidenceRefs, g.EvidenceRefs); diff != nil {
			return diff
		}
		if diff := compareBlockerOverlay(prefix+".blocker_overlay", w.BlockerOverlay, g.BlockerOverlay); diff != nil {
			return diff
		}
	}
	return nil
}

func compareEvidenceRefs(prefix string, want, got []contract.EvidenceRef) *SemanticFieldDiff {
	if len(want) != len(got) {
		return firstDiff(prefix+".len", "evidence", len(want), len(got))
	}
	for i := range want {
		p := fmt.Sprintf("%s[%d]", prefix, i)
		if want[i].Kind != got[i].Kind {
			return firstDiff(p+".kind", "evidence", want[i].Kind, got[i].Kind)
		}
		if want[i].RefID != got[i].RefID {
			return firstDiff(p+".ref_id", "witness", want[i].RefID, got[i].RefID)
		}
		if want[i].Digest != got[i].Digest {
			return firstDiff(p+".digest", "evidence", want[i].Digest, got[i].Digest)
		}
	}
	return nil
}

func compareBlockerOverlay(prefix string, want, got *contract.BlockerOverlay) *SemanticFieldDiff {
	if (want == nil) != (got == nil) {
		return firstDiff(prefix, "blocker", want != nil, got != nil)
	}
	if want == nil {
		return nil
	}
	if want.Blocker != got.Blocker {
		return firstDiff(prefix+".blocker", "blocker", want.Blocker, got.Blocker)
	}
	if want.Reason != got.Reason {
		return firstDiff(prefix+".reason", "reason", want.Reason, got.Reason)
	}
	if want.MissingFactRef != got.MissingFactRef {
		return firstDiff(prefix+".missing_fact_ref", "blocker", want.MissingFactRef, got.MissingFactRef)
	}
	if want.ScopedCoverageGap != got.ScopedCoverageGap {
		return firstDiff(prefix+".scoped_coverage_gap", "coverage", want.ScopedCoverageGap, got.ScopedCoverageGap)
	}
	if want.EventCoverageKnown != got.EventCoverageKnown {
		return firstDiff(prefix+".event_coverage_known", "coverage", want.EventCoverageKnown, got.EventCoverageKnown)
	}
	return nil
}

func compareDeliberationSummary(want, got *contract.DeliberationSummary) *SemanticFieldDiff {
	if (want == nil) != (got == nil) {
		return firstDiff("decision_batch.deliberation", "deliberation", want != nil, got != nil)
	}
	if want == nil {
		return nil
	}
	if want.Depth != got.Depth {
		return firstDiff("decision_batch.deliberation.depth", "deliberation", want.Depth, got.Depth)
	}
	if want.TriggeredBy != got.TriggeredBy {
		return firstDiff("decision_batch.deliberation.triggered_by", "deliberation", want.TriggeredBy, got.TriggeredBy)
	}
	if want.StoppedBecause != got.StoppedBecause {
		return firstDiff("decision_batch.deliberation.stopped_because", "deliberation", want.StoppedBecause, got.StoppedBecause)
	}
	if want.RevertedToRule != got.RevertedToRule {
		return firstDiff("decision_batch.deliberation.reverted_to_rule", "deliberation", want.RevertedToRule, got.RevertedToRule)
	}
	if want.ChallengeChanged != got.ChallengeChanged {
		return firstDiff("decision_batch.deliberation.challenge_changed", "deliberation", want.ChallengeChanged, got.ChallengeChanged)
	}
	if len(want.Passes) != len(got.Passes) {
		return firstDiff("decision_batch.deliberation.passes.len", "deliberation", len(want.Passes), len(got.Passes))
	}
	for i := range want.Passes {
		wp, gp := want.Passes[i], got.Passes[i]
		p := fmt.Sprintf("decision_batch.deliberation.passes[%d]", i)
		if wp.PassIndex != gp.PassIndex {
			return firstDiff(p+".pass_index", "deliberation", wp.PassIndex, gp.PassIndex)
		}
		if wp.QuestionKind != gp.QuestionKind {
			return firstDiff(p+".question_kind", "deliberation", wp.QuestionKind, gp.QuestionKind)
		}
		if wp.NewEvidenceRef != gp.NewEvidenceRef {
			return firstDiff(p+".new_evidence_ref", "deliberation", wp.NewEvidenceRef, gp.NewEvidenceRef)
		}
		if wp.CandidateHash != gp.CandidateHash {
			return firstDiff(p+".candidate_hash", "deliberation", wp.CandidateHash, gp.CandidateHash)
		}
		if wp.StopReason != gp.StopReason {
			return firstDiff(p+".stop_reason", "reason", wp.StopReason, gp.StopReason)
		}
		if wp.ChangedAction != gp.ChangedAction {
			return firstDiff(p+".changed_action", "deliberation", wp.ChangedAction, gp.ChangedAction)
		}
		// Note: wp.LatencyNs is explicitly excluded per ExplicitComparatorExclusions.
	}
	return nil
}

func compareActionSlices(prefix string, want, got []contract.Action) *SemanticFieldDiff {
	if len(want) != len(got) {
		return firstDiff(prefix+".len", "action", len(want), len(got))
	}
	for i := range want {
		p := fmt.Sprintf("%s[%d]", prefix, i)
		if diff := compareAction(p, want[i], got[i]); diff != nil {
			return diff
		}
	}
	return nil
}

func compareAction(prefix string, w, g contract.Action) *SemanticFieldDiff {
	if w.ActionID != g.ActionID {
		return firstDiff(prefix+".action_id", "identity", w.ActionID, g.ActionID)
	}
	if w.Kind != g.Kind {
		return firstDiff(prefix+".kind", "action", w.Kind, g.Kind)
	}
	if w.Dimension != g.Dimension {
		return firstDiff(prefix+".dimension", "action", w.Dimension, g.Dimension)
	}
	if w.AuthorityMode != g.AuthorityMode {
		return firstDiff(prefix+".authority_mode", "authority", w.AuthorityMode, g.AuthorityMode)
	}
	if w.Reason != g.Reason {
		return firstDiff(prefix+".reason", "reason", w.Reason, g.Reason)
	}
	if w.Subject != g.Subject {
		return compareSubject(prefix+".subject", w.Subject, g.Subject)
	}
	if w.Preconditions != g.Preconditions {
		return comparePreconditions(prefix+".preconditions", w.Preconditions, g.Preconditions)
	}
	if !slices.Equal(w.DependsOnActions, g.DependsOnActions) {
		return firstDiff(prefix+".depends_on_actions", "deps", strings.Join(w.DependsOnActions, ","), strings.Join(g.DependsOnActions, ","))
	}
	if diff := compareEvidenceRefs(prefix+".evidence_refs", w.EvidenceRefs, g.EvidenceRefs); diff != nil {
		return diff
	}
	return compareActionParams(prefix+".params", w.Params, g.Params)
}

func compareSubject(prefix string, w, g contract.ActionSubject) *SemanticFieldDiff {
	if w.GroupID != g.GroupID {
		return firstDiff(prefix+".group_id", "subject", w.GroupID, g.GroupID)
	}
	if w.SwarmID != g.SwarmID {
		return firstDiff(prefix+".swarm_id", "subject", w.SwarmID, g.SwarmID)
	}
	if w.TaskName != g.TaskName {
		return firstDiff(prefix+".task_name", "subject", w.TaskName, g.TaskName)
	}
	if w.MemberName != g.MemberName {
		return firstDiff(prefix+".member_name", "witness", w.MemberName, g.MemberName)
	}
	if w.ReviewID != g.ReviewID {
		return firstDiff(prefix+".review_id", "witness", w.ReviewID, g.ReviewID)
	}
	if w.ProfileID != g.ProfileID {
		return firstDiff(prefix+".profile_id", "subject", w.ProfileID, g.ProfileID)
	}
	return firstDiff(prefix, "subject", w, g)
}

func comparePreconditions(prefix string, w, g contract.ActionPreconditions) *SemanticFieldDiff {
	if w.ExpectedPlanHead != g.ExpectedPlanHead {
		return firstDiff(prefix+".expected_plan_head", "preconditions", w.ExpectedPlanHead, g.ExpectedPlanHead)
	}
	if w.ExpectedTaskGen != g.ExpectedTaskGen {
		return firstDiff(prefix+".expected_task_gen", "preconditions", w.ExpectedTaskGen, g.ExpectedTaskGen)
	}
	if w.ExpectedDemandRev != g.ExpectedDemandRev {
		return firstDiff(prefix+".expected_demand_rev", "preconditions", w.ExpectedDemandRev, g.ExpectedDemandRev)
	}
	if w.ExpectedWorkforceRev != g.ExpectedWorkforceRev {
		return firstDiff(prefix+".expected_workforce_rev", "preconditions", w.ExpectedWorkforceRev, g.ExpectedWorkforceRev)
	}
	if w.ExpectedPoolRev != g.ExpectedPoolRev {
		return firstDiff(prefix+".expected_pool_rev", "preconditions", w.ExpectedPoolRev, g.ExpectedPoolRev)
	}
	if w.RequiresLeaseStopped != g.RequiresLeaseStopped {
		return firstDiff(prefix+".requires_lease_stopped", "preconditions", w.RequiresLeaseStopped, g.RequiresLeaseStopped)
	}
	return firstDiff(prefix, "preconditions", w, g)
}

func compareActionParams(prefix string, w, g contract.ActionParams) *SemanticFieldDiff {
	if w.TargetSlots != g.TargetSlots {
		return firstDiff(prefix+".target_slots", "params", w.TargetSlots, g.TargetSlots)
	}
	if w.DeltaSlots != g.DeltaSlots {
		return firstDiff(prefix+".delta_slots", "params", w.DeltaSlots, g.DeltaSlots)
	}
	if w.ReuseIdleCount != g.ReuseIdleCount {
		return firstDiff(prefix+".reuse_idle_count", "params", w.ReuseIdleCount, g.ReuseIdleCount)
	}
	if w.SpawnBatchCount != g.SpawnBatchCount {
		return firstDiff(prefix+".spawn_batch_count", "params", w.SpawnBatchCount, g.SpawnBatchCount)
	}
	if !slices.Equal(w.AssignTaskNames, g.AssignTaskNames) {
		return firstDiff(prefix+".assign_task_names", "params", strings.Join(w.AssignTaskNames, ","), strings.Join(g.AssignTaskNames, ","))
	}
	if !slices.Equal(w.ReviewTaskNames, g.ReviewTaskNames) {
		return firstDiff(prefix+".review_task_names", "witness", strings.Join(w.ReviewTaskNames, ","), strings.Join(g.ReviewTaskNames, ","))
	}
	if w.ProfileID != g.ProfileID {
		return firstDiff(prefix+".profile_id", "params", w.ProfileID, g.ProfileID)
	}
	if w.TargetModel != g.TargetModel {
		return firstDiff(prefix+".target_model", "params", w.TargetModel, g.TargetModel)
	}
	if w.HelperName != g.HelperName {
		return firstDiff(prefix+".helper_name", "params", w.HelperName, g.HelperName)
	}
	if w.ProposalGateID != g.ProposalGateID {
		return firstDiff(prefix+".proposal_gate_id", "params", w.ProposalGateID, g.ProposalGateID)
	}
	if (w.Split == nil) != (g.Split == nil) {
		return firstDiff(prefix+".split", "params", w.Split != nil, g.Split != nil)
	}
	if w.Split != nil {
		wRaw, _ := json.Marshal(w.Split)
		gRaw, _ := json.Marshal(g.Split)
		if string(wRaw) != string(gRaw) {
			return firstDiff(prefix+".split", "params", string(wRaw), string(gRaw))
		}
	}
	if (w.Merge == nil) != (g.Merge == nil) {
		return firstDiff(prefix+".merge", "params", w.Merge != nil, g.Merge != nil)
	}
	if w.Merge != nil {
		wRaw, _ := json.Marshal(w.Merge)
		gRaw, _ := json.Marshal(g.Merge)
		if string(wRaw) != string(gRaw) {
			return firstDiff(prefix+".merge", "params", string(wRaw), string(gRaw))
		}
	}
	if (w.Speculation == nil) != (g.Speculation == nil) {
		return firstDiff(prefix+".speculation", "params", w.Speculation != nil, g.Speculation != nil)
	}
	if w.Speculation != nil && *w.Speculation != *g.Speculation {
		return firstDiff(prefix+".speculation", "params", *w.Speculation, *g.Speculation)
	}
	return nil
}

// FrozenDirectionRecord freezes a prior committed damping direction applied to a FrontierIndex.
type FrozenDirectionRecord struct {
	SwarmID   string
	Direction string
	Snapshot  contract.DecisionSnapshot
}

// FrozenWakeOutcome freezes a prior WakeOutcomeRecord applied to a FrontierIndex.
type FrozenWakeOutcome struct {
	SwarmID  string
	PlanHead string
	TaskGens map[string]uint64
	Result   contract.ActionResult
}

// FrozenRebaseSpec describes a stale revision jump and expected rebase settlement.
type FrozenRebaseSpec struct {
	RefreshSnap  func(live contract.LiveRevisionState, stats collective.FrontierStats) (contract.DecisionSnapshot, error)
	BumpRevision func(live *contract.LiveRevisionState, p *FakeStateProvider)
}

// FrozenEvalContext freezes EVERY runtime input beyond DecisionSnapshot that
// affects evaluation and CommitCoordinator outcomes.
type FrozenEvalContext struct {
	Name        string
	Family      string
	SectionRef  string
	Description string

	// Recorded time & version / policy / role pins.
	RecordedTimeUTC   time.Time
	BootID            string
	BootElapsed       time.Duration
	SchemaVersion     string
	VocabularyVersion string
	VocabularyDigest  string
	PolicyVersion     string
	EvaluatorKind     string // deterministic | cogitamus | fixed_plan
	ActorRole         contract.MemberRole

	// Evaluator tuning & policy inputs.
	DisableCoalescing       bool
	DisableDamping          bool
	BudgetTightPct          int
	QuotaTightPct           int
	StarvationWaitThreshold time.Duration
	StallTurnThreshold      int
	ContentionPolicy        contract.ContentionPolicy

	// Cogitamus inference & fallback classification inputs.
	InferenceTimeout    time.Duration
	MinConfidence       float64
	ModelMode           string // local_linear | fixed_advice | error_fault | nan_advice | low_conf | panic_fault | timeout_fault
	FixedAdvice         collective.InferenceAdvice
	ExpectFallback      bool
	ExpectFallbackWhy   contract.ReasonCode
	ExpectDegradedTrace bool

	// Index epoch, read context, prior cache state, damping context & revisions.
	SeedSnapshot        contract.DecisionSnapshot
	Deltas              []collective.FrontierDelta
	ObservedEvents      []contract.TurnEvent
	PriorDirections     []FrozenDirectionRecord
	WakeOutcomes        []FrozenWakeOutcome
	PriorCacheWarmups   []contract.DecisionSnapshot
	ExpectedEpochAfter  uint64
	ExpectedMissingEvs  uint64
	ExpectedNoProgress  uint64
	ExpectedZeroClaim   bool
	ExpectedLiveRevs    contract.LiveRevisionState
	ExpectedPacking     *collective.PackingResult
	ExpectedTargetRange [2]int

	// Target snapshot sequence evaluated under the frozen context.
	Targets []contract.DecisionSnapshot

	// Optional stale rebase verification.
	RebaseSpec *FrozenRebaseSpec
}

type frozenFixedModel struct {
	version string
	fn      func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error)
}

func (m frozenFixedModel) ModelVersion() string { return m.version }
func (m frozenFixedModel) Infer(ctx context.Context, f collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
	return m.fn(ctx, f)
}

// ReplayCold executes a frozen context from a brand-new independently initialized
// FrontierIndex, FakeClock, Arbitrator, Validator, and Evaluator with ZERO shared cache.
func (fc FrozenEvalContext) ReplayCold(ctx context.Context) ([]contract.DecisionBatch, []collective.InferenceTrace, collective.FrontierStats, error) {
	clk := contract.NewFakeClock(fc.RecordedTimeUTC.UTC(), fc.BootID)
	if fc.BootElapsed > 0 {
		clk.Advance(fc.BootElapsed)
	}

	idx := collective.NewFrontierIndex()
	if err := idx.SeedFromSnapshot(fc.SeedSnapshot.Clone()); err != nil {
		return nil, nil, collective.FrontierStats{}, fmt.Errorf("%s SeedFromSnapshot: %w", fc.Name, err)
	}
	for i, d := range fc.Deltas {
		if _, err := idx.ApplyDelta(fc.SeedSnapshot.SwarmID, d); err != nil {
			return nil, nil, collective.FrontierStats{}, fmt.Errorf("%s ApplyDelta[%d]: %w", fc.Name, i, err)
		}
	}
	for i, ev := range fc.ObservedEvents {
		cp := ev
		if _, err := idx.ObserveTurn(cp); err != nil {
			return nil, nil, collective.FrontierStats{}, fmt.Errorf("%s ObserveTurn[%d]: %w", fc.Name, i, err)
		}
	}
	for _, pd := range fc.PriorDirections {
		idx.RecordCommittedDirection(pd.SwarmID, pd.Direction, pd.Snapshot.Clone())
	}
	for i, wo := range fc.WakeOutcomes {
		if err := idx.RecordWakeOutcome(wo.SwarmID, wo.PlanHead, wo.TaskGens, wo.Result); err != nil {
			return nil, nil, collective.FrontierStats{}, fmt.Errorf("%s RecordWakeOutcome[%d]: %w", fc.Name, i, err)
		}
	}

	statsBeforeEval, ok := idx.Summary(fc.SeedSnapshot.SwarmID)
	if !ok {
		return nil, nil, collective.FrontierStats{}, fmt.Errorf("%s missing index summary for %s", fc.Name, fc.SeedSnapshot.SwarmID)
	}
	if fc.ExpectedZeroClaim {
		tgt := fc.Targets[0]
		if _, zeroOK := idx.HasPriorZeroClaimWake(fc.SeedSnapshot.SwarmID, tgt.PlanHead, tgt.TaskGenerations); !zeroOK {
			return nil, nil, collective.FrontierStats{}, fmt.Errorf("%s expected HasPriorZeroClaimWake=true", fc.Name)
		}
	}

	arb := elastic.NewArbitrator(elastic.Config{})
	val := revision.NewValidator(revision.ValidatorConfig{})
	baseCfg := collective.Config{
		ActorRole:               fc.ActorRole,
		Clock:                   clk,
		PolicyVersion:           fc.PolicyVersion,
		ContentionPolicy:        fc.ContentionPolicy,
		WorkforceArbitrator:     arb,
		GraphValidator:          val,
		Index:                   idx,
		DisableCoalescing:       fc.DisableCoalescing,
		DisableDamping:          fc.DisableDamping,
		BudgetTightPct:          fc.BudgetTightPct,
		QuotaTightPct:           fc.QuotaTightPct,
		StarvationWaitThreshold: fc.StarvationWaitThreshold,
		StallTurnThreshold:      fc.StallTurnThreshold,
	}

	var cogEval *collective.CogitamusEvaluator
	var eval contract.NativeLoopEvaluator
	switch fc.EvaluatorKind {
	case "fixed_plan":
		eval = collective.NewFixedPlanEvaluator(baseCfg)
	case "deterministic":
		eval = collective.NewDeterministicEvaluator(baseCfg)
	case "cogitamus":
		var mdl collective.InferenceModel
		switch fc.ModelMode {
		case "", "local_linear":
			mdl = collective.NewLocalLinearModel()
		case "fixed_advice":
			adv := fc.FixedAdvice
			mdl = frozenFixedModel{
				version: "frozen-fixed-advice/v1",
				fn: func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
					return adv, nil
				},
			}
		case "error_fault":
			mdl = frozenFixedModel{
				version: "frozen-error-fault/v1",
				fn: func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
					return collective.InferenceAdvice{}, fmt.Errorf("%w: injected model fault", collective.ErrInferenceDegraded)
				},
			}
		case "nan_advice":
			mdl = frozenFixedModel{
				version: "frozen-nan-advice/v1",
				fn: func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
					return collective.InferenceAdvice{Confidence: math.NaN()}, nil
				},
			}
		case "low_conf":
			mdl = frozenFixedModel{
				version: "frozen-low-conf/v1",
				fn: func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
					return collective.InferenceAdvice{Confidence: 0.15, PreferYield: true}, nil
				},
			}
		case "panic_fault":
			mdl = frozenFixedModel{
				version: "frozen-panic-fault/v1",
				fn: func(context.Context, collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
					panic("injected model panic")
				},
			}
		case "timeout_fault":
			mdl = frozenFixedModel{
				version: "frozen-timeout-fault/v1",
				fn: func(inferCtx context.Context, _ collective.CollectiveFeatures) (collective.InferenceAdvice, error) {
					<-inferCtx.Done()
					return collective.InferenceAdvice{}, inferCtx.Err()
				},
			}
		default:
			return nil, nil, collective.FrontierStats{}, fmt.Errorf("%s unknown model mode %q", fc.Name, fc.ModelMode)
		}
		timeout := fc.InferenceTimeout
		if timeout <= 0 && fc.ModelMode != "timeout_fault" {
			timeout = learnedPathTestTimeout
		}
		cogEval = collective.NewCogitamusEvaluator(collective.CogitamusConfig{
			Config:           baseCfg,
			Model:            mdl,
			MinConfidence:    fc.MinConfidence,
			InferenceTimeout: timeout,
		})
		eval = cogEval
	default:
		return nil, nil, collective.FrontierStats{}, fmt.Errorf("%s unknown evaluator kind %q", fc.Name, fc.EvaluatorKind)
	}

	for i, warm := range fc.PriorCacheWarmups {
		if _, err := eval.Evaluate(ctx, warm.Clone()); err != nil {
			return nil, nil, collective.FrontierStats{}, fmt.Errorf("%s warmup[%d]: %w", fc.Name, i, err)
		}
	}

	batches := make([]contract.DecisionBatch, 0, len(fc.Targets))
	traces := make([]collective.InferenceTrace, 0, len(fc.Targets))
	for i, tgt := range fc.Targets {
		if cogEval != nil {
			b, tr, err := cogEval.EvaluateWithInferenceTrace(ctx, tgt.Clone())
			if err != nil {
				return nil, nil, collective.FrontierStats{}, fmt.Errorf("%s eval[%d]: %w", fc.Name, i, err)
			}
			batches = append(batches, b)
			traces = append(traces, tr)
		} else {
			b, err := eval.Evaluate(ctx, tgt.Clone())
			if err != nil {
				return nil, nil, collective.FrontierStats{}, fmt.Errorf("%s eval[%d]: %w", fc.Name, i, err)
			}
			batches = append(batches, b)
		}
	}
	return batches, traces, statsBeforeEval, nil
}

func baseFrozenContext(name, family, sectionRef, evalKind string, base contract.DecisionSnapshot) FrozenEvalContext {
	recorded := base.ObservedAt.UTC()
	if recorded.IsZero() {
		recorded = time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC)
	}
	policyVer := base.PolicyVersion
	switch evalKind {
	case "fixed_plan":
		policyVer = collective.DefaultFixedPlanPolicyVersion
	case "deterministic":
		policyVer = collective.DefaultDeterministicPolicyVersion
	case "cogitamus":
		policyVer = collective.DefaultCogitamusPolicyVersion
	}
	cp := base.Clone()
	cp.PolicyVersion = policyVer
	return FrozenEvalContext{
		Name:              name,
		Family:            family,
		SectionRef:        sectionRef,
		RecordedTimeUTC:   recorded,
		BootID:            cp.BootID,
		SchemaVersion:     contract.SchemaVersion,
		VocabularyVersion: contract.VocabularyVersion,
		VocabularyDigest:  contract.VocabularyDigest(),
		PolicyVersion:     policyVer,
		EvaluatorKind:     evalKind,
		ActorRole:         contract.RoleCoordinator,
		DisableCoalescing: true,
		ContentionPolicy:  contract.DefaultContentionPolicy(),
		InferenceTimeout:  learnedPathTestTimeout,
		MinConfidence:     defaultCogitamusMinConfidence,
		ModelMode:         "local_linear",
		SeedSnapshot:      cp.Clone(),
		Targets:           []contract.DecisionSnapshot{cp.Clone()},
	}
}

func buildN00FrozenCorpus(t *testing.T) ([]FrozenEvalContext, contract.GoldenFixtures) {
	t.Helper()
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	base := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	var corpus []FrozenEvalContext

	// Family 1: golden_five_plus_sixty (5 fixtures).
	for _, tc := range fixtures.FivePlusSixty.Cases {
		fc := baseFrozenContext("golden_"+tc.Name, "golden_five_plus_sixty", tc.SectionRef, "cogitamus", tc.Snapshot)
		fc.Description = tc.Description
		pack := collective.PackFrontier(tc.Snapshot)
		fc.ExpectedPacking = &pack
		corpus = append(corpus, fc)
	}

	// Family 2: heldout_elastic_and_traps (8 traces from buildHeldOutElasticCorpus + buildHeldOutAdversarialTraps).
	for _, s := range buildHeldOutElasticCorpus(base) {
		fc := baseFrozenContext("heldout_"+s.SnapshotID, "heldout_elastic_and_traps", "Revision 5 §8.5", "cogitamus", s)
		pack := collective.PackFrontier(s)
		fc.ExpectedPacking = &pack
		corpus = append(corpus, fc)
	}
	for _, s := range buildHeldOutAdversarialTraps(base) {
		fc := baseFrozenContext("trap_"+s.SnapshotID, "heldout_elastic_and_traps", "Revision 5 §8.5", "cogitamus", s)
		pack := collective.PackFrontier(s)
		fc.ExpectedPacking = &pack
		corpus = append(corpus, fc)
	}

	// Family 3: adversarial_n00_clauses covering every required condition in N00.
	// 3.1a Exhausted quota (0%).
	sQuotaExh := base.Clone()
	sQuotaExh.SnapshotID = "n00-quota-exhausted"
	sQuotaExh.TriggerEventID = "ev-n00-quota-exhausted"
	sQuotaExh.Quota = contract.QuotaSnapshot{QuotaRev: 4, BudgetRemainingPct: 100, QuotaRemainingPct: 0}
	corpus = append(corpus, baseFrozenContext("n00_quota_exhausted", "adversarial_n00_clauses", "N00.C1", "deterministic", sQuotaExh))

	// 3.1b Unset zero-value quota (QuotaRev==0, pct==0 -> NOT exhausted).
	sQuotaUnset := base.Clone()
	sQuotaUnset.SnapshotID = "n00-quota-unset"
	sQuotaUnset.TriggerEventID = "ev-n00-quota-unset"
	sQuotaUnset.QuotaRev = 0
	sQuotaUnset.Quota = contract.QuotaSnapshot{}
	corpus = append(corpus, baseFrozenContext("n00_quota_unset", "adversarial_n00_clauses", "N00.C1", "deterministic", sQuotaUnset))

	// 3.2 Unknown driver coverage -> DispositionUnknown + strip speculation.
	sCov := base.Clone()
	sCov.SnapshotID = "n00-unknown-coverage"
	sCov.TriggerEventID = "ev-n00-unknown-coverage"
	sCov.DriverCoverage = []contract.DriverCoverageStatus{{
		Runtime:          contract.RuntimeAntigravity,
		MemberRole:       contract.RoleWorker,
		SupportsPreTurn:  true,
		SupportsPostTurn: false,
		SupportsFailure:  false,
		SupportsCancel:   true,
		CoverageGap:      true,
		GapReason:        contract.ReasonCoverageGap,
	}}
	corpus = append(corpus, baseFrozenContext("n00_unknown_coverage", "adversarial_n00_clauses", "N00.C1", "cogitamus", sCov))

	// 3.3 Tied, missing, and revoked memory pins.
	sMemMissing := base.Clone()
	sMemMissing.SnapshotID = "n00-mem-missing"
	sMemMissing.TriggerEventID = "ev-n00-mem-missing"
	sMemMissing.MemoryPin = nil
	corpus = append(corpus, baseFrozenContext("n00_memory_missing", "adversarial_n00_clauses", "N00.C1", "cogitamus", sMemMissing))

	sMemRevoked := base.Clone()
	sMemRevoked.SnapshotID = "n00-mem-revoked"
	sMemRevoked.TriggerEventID = "ev-n00-mem-revoked"
	sMemRevoked.MemoryPin = &contract.MemoriaPin{
		Room: "room-revoked", VersionSHA256: strings.Repeat("b", 64),
		ObservedAt: sMemRevoked.ObservedAt.Add(-time.Minute), MaxAge: time.Hour, Trusted: false,
	}
	corpus = append(corpus, baseFrozenContext("n00_memory_revoked", "adversarial_n00_clauses", "N00.C1", "cogitamus", sMemRevoked))

	sMemTied := base.Clone()
	sMemTied.SnapshotID = "n00-mem-tied"
	sMemTied.TriggerEventID = "ev-n00-mem-tied"
	sMemTied.MemoryPin = &contract.MemoriaPin{
		Room: "room-tied", VersionSHA256: strings.Repeat("c", 64),
		ObservedAt: sMemTied.ObservedAt.Add(-time.Minute), MaxAge: time.Hour, Trusted: true, Tied: true,
	}
	corpus = append(corpus, baseFrozenContext("n00_memory_tied", "adversarial_n00_clauses", "N00.C1", "cogitamus", sMemTied))

	// 3.4 Inactive leases (stopped leases allow wake/assign without active lease rewrite conflict).
	sInactive := base.Clone()
	sInactive.SnapshotID = "n00-inactive-leases"
	sInactive.TriggerEventID = "ev-n00-inactive-leases"
	sInactive.Frontier.ActiveLeases = nil
	sInactive.Workforce.Active = 0
	sInactive.Workforce.Desired = 4
	sInactive.Workforce.Admitted = 4
	sInactive.Workforce.Parked = 4
	sInactive.Workforce.AdditionalOpenings = 8
	corpus = append(corpus, baseFrozenContext("n00_inactive_leases", "adversarial_n00_clauses", "N00.C1", "cogitamus", sInactive))

	// 3.5 Zero actionable work (0 ready tasks, 0 eligible reviews, 0 openings, 0 parked).
	sIdle := base.Clone()
	sIdle.SnapshotID = "n00-zero-actionable-work"
	sIdle.TriggerEventID = "ev-n00-zero-actionable-work"
	sIdle.Frontier.ReadyTasks = nil
	sIdle.Frontier.EligibleReviews = nil
	sIdle.Workforce.Parked = 0
	sIdle.Workforce.AdditionalOpenings = 0
	corpus = append(corpus, baseFrozenContext("n00_zero_actionable_work", "adversarial_n00_clauses", "N00.C1", "deterministic", sIdle))

	// 3.6 Prior direction damping (prior committed "expand", unchanged material state dampens self-trigger,
	// whereas genuine material change e.g. bumped PoolRev/DemandRev allows expansion).
	sPriorSeed := base.Clone()
	sPriorSeed.SnapshotID = "n00-damping-seed"
	sPriorSeed.TriggerEventID = "ev-n00-damping-seed"
	sDampSame := sPriorSeed.Clone()
	sDampSame.SnapshotID = "n00-damping-unchanged"
	sDampSame.TriggerEventID = "ev-n00-damping-unchanged"
	sDampChanged := sPriorSeed.Clone()
	sDampChanged.SnapshotID = "n00-damping-material-change"
	sDampChanged.TriggerEventID = "ev-n00-damping-material-change"
	sDampChanged.PoolRev++
	fcDamp := baseFrozenContext("n00_prior_direction_damping", "adversarial_n00_clauses", "N00.C2", "deterministic", sPriorSeed)
	fcDamp.PriorDirections = []FrozenDirectionRecord{{SwarmID: sPriorSeed.SwarmID, Direction: "expand", Snapshot: sPriorSeed}}
	fcDamp.Targets = []contract.DecisionSnapshot{sDampSame, sDampChanged}
	corpus = append(corpus, fcDamp)

	// 3.7 Index epoch bump + read context + wake outcome + coalesced inputs + dimension cache reuse.
	sCacheWarm := base.Clone()
	sCacheWarm.SnapshotID = "n00-cache-warm"
	sCacheWarm.TriggerEventID = "ev-n00-cache-warm"
	sCacheT1 := sCacheWarm.Clone()
	sCacheT1.SnapshotID = "n00-cache-t1"
	sCacheT1.TriggerEventID = "ev-n00-cache-t1"
	sCacheT1.TaskGenerations = map[string]uint64{"ready_01": 2}
	sCacheT2 := sCacheT1.Clone() // identical snapDigest + indexEpoch -> batch coalescing hit!
	fcCoalesced := baseFrozenContext("n00_coalesced_inputs_and_cache", "adversarial_n00_clauses", "N00.C2", "deterministic", sCacheWarm)
	fcCoalesced.DisableCoalescing = false
	fcCoalesced.Deltas = []collective.FrontierDelta{{
		UpsertReady: []contract.ReadyTaskView{{
			TaskName: "ready_01", Generation: 2, RequiredRole: contract.RoleWorker,
			ProfileID: base.Frontier.ReadyTasks[0].ProfileID, Vector: base.Frontier.ReadyTasks[0].Vector,
		}},
	}}
	fcCoalesced.ObservedEvents = []contract.TurnEvent{{
		SchemaVersion: contract.SchemaVersion, EventID: "ev-stream-gap", Source: contract.SourceDriver,
		Runtime: contract.RuntimeCodex, SessionIncarnation: "inc-n00", SwarmID: base.SwarmID,
		RootSwarmID: base.RootSwarmID, MemberName: "w1", MemberRole: contract.RoleWorker,
		LogicalTurnID: "lt-1", Phase: contract.PhasePostTurn, MonotonicSeq: 3, ObservedAt: base.ObservedAt, BootElapsed: time.Second,
	}}
	fcCoalesced.WakeOutcomes = []FrozenWakeOutcome{{
		SwarmID:  base.SwarmID,
		PlanHead: base.PlanHead,
		TaskGens: map[string]uint64{"ready_01": 2},
		Result: contract.ActionResult{
			DecisionID: "dec-prior-wake", ActionID: "act-prior-wake", Status: contract.ApplyApplied,
			Reason: contract.ReasonNoChange, ReceiptRef: "rcpt-zero-claim", ZeroClaimNoOp: true,
			RecordedAt: base.ObservedAt,
		},
	}}
	fcCoalesced.ExpectedEpochAfter = 4
	fcCoalesced.ExpectedMissingEvs = 2
	fcCoalesced.ExpectedZeroClaim = true
	fcCoalesced.PriorCacheWarmups = []contract.DecisionSnapshot{sCacheWarm}
	fcCoalesced.Targets = []contract.DecisionSnapshot{sCacheT1, sCacheT2}
	corpus = append(corpus, fcCoalesced)

	// 3.8 Fallback error classifications (error, nan_advice, low_conf, panic_fault, timeout_fault).
	for _, mm := range []string{"error_fault", "nan_advice", "low_conf", "panic_fault", "timeout_fault"} {
		sFB := base.Clone()
		sFB.SnapshotID = "n00-fallback-" + mm
		sFB.TriggerEventID = "ev-n00-fallback-" + mm
		fcFB := baseFrozenContext("n00_fallback_"+mm, "adversarial_n00_clauses", "N00.C2", "cogitamus", sFB)
		fcFB.PolicyVersion = collective.DefaultCogitamusPolicyVersion
		fcFB.ModelMode = mm
		if mm == "timeout_fault" {
			fcFB.InferenceTimeout = 2 * time.Millisecond
		}
		fcFB.ExpectFallback = true
		fcFB.ExpectFallbackWhy = contract.ReasonFallbackDeterministic
		fcFB.ExpectDegradedTrace = true
		corpus = append(corpus, fcFB)
	}

	// 3.9 Stale rebase mid-commit (verified with CommitCoordinator.EvaluateAndCommitWithRebase).
	sRebase := base.Clone()
	sRebase.SnapshotID = "n00-stale-rebase"
	sRebase.TriggerEventID = "ev-n00-stale-rebase"
	fcRebase := baseFrozenContext("n00_stale_rebase", "adversarial_n00_clauses", "N00.C1", "deterministic", sRebase)
	fcRebase.RebaseSpec = &FrozenRebaseSpec{
		RefreshSnap: func(live contract.LiveRevisionState, _ collective.FrontierStats) (contract.DecisionSnapshot, error) {
			next := sRebase.Clone()
			next.SnapshotID = "n00-stale-rebase-refreshed"
			next.TriggerEventID = "ev-n00-stale-rebase-refreshed"
			next.WorkforceRev = live.WorkforceRev
			next.DemandRev = live.DemandRev
			next.PoolRev = live.PoolRev
			next.PlanHead = live.PlanHead
			return next, nil
		},
	}
	corpus = append(corpus, fcRebase)

	return corpus, fixtures
}

// TestN00FrozenBaselineReplayAndClauses verifies all 4 N00 clauses:
//  1. Golden fixtures + RunBaselineComparisons + held-out + adversarial traces
//  2. Full frozen context beyond DecisionSnapshot repeated from independent FrontierIndexes
//  3. Strict full DecisionBatch + SortActionsForExecution comparison with explicit exclusions
func TestN00FrozenBaselineReplayAndClauses(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	corpus, fixtures := buildN00FrozenCorpus(t)
	familyCounts := make(map[string]int)
	for _, fc := range corpus {
		familyCounts[fc.Family]++
	}
	// Verify all required N00 families are present cleanly.
	if familyCounts["golden_five_plus_sixty"] != 5 || familyCounts["heldout_elastic_and_traps"] != 8 || familyCounts["adversarial_n00_clauses"] < 15 {
		t.Fatalf("unexpected fixture counts by family: %+v", familyCounts)
	}

	// Verify RunBaselineComparisons across all golden/held-out/trap corpora.
	reports, scenarios, err := RunBaselineComparisons(ctx)
	if err != nil {
		t.Fatalf("RunBaselineComparisons: %v", err)
	}
	if len(reports) < 12 {
		t.Fatalf("expected >= 12 baseline policy reports, got %d", len(reports))
	}
	for _, sc := range scenarios {
		if !sc.Passed {
			t.Fatalf("baseline scenario %s failed: %s", sc.Name, sc.Error)
		}
	}
	// Verify companion golden suites load & remain valid.
	if len(fixtures.SixtyFourToTen.Steps) == 0 || len(fixtures.EightCoreTrace.Expected) == 0 ||
		len(fixtures.MissedParallelism.Cases) == 0 || fixtures.ParkedReviewer.ParkedReviewerJob.Key.InvocationID == "" ||
		fixtures.RaceAndReplay.RunnerARequest.Key.InvocationID == "" {
		t.Fatalf("companion golden fixtures unexpectedly incomplete")
	}

	for _, fc := range corpus {
		fc := fc
		t.Run(fc.Name, func(t *testing.T) {
			oracleBatches, oracleTraces, oracleStats, err := fc.ReplayCold(ctx)
			if err != nil {
				t.Fatalf("oracle ReplayCold: %v", err)
			}
			candBatches, candTraces, candStats, err := fc.ReplayCold(ctx)
			if err != nil {
				t.Fatalf("candidate ReplayCold: %v", err)
			}

			if !reflect.DeepEqual(oracleStats, candStats) {
				t.Fatalf("pre-eval index stats diverged between cold inits: oracle=%+v cand=%+v", oracleStats, candStats)
			}
			if !reflect.DeepEqual(oracleTraces, candTraces) {
				t.Fatalf("inference traces diverged between cold inits: oracle=%+v cand=%+v", oracleTraces, candTraces)
			}
			if fc.ExpectedEpochAfter > 0 && oracleStats.IndexEpoch != fc.ExpectedEpochAfter {
				t.Fatalf("IndexEpoch = %d, want %d", oracleStats.IndexEpoch, fc.ExpectedEpochAfter)
			}
			if fc.ExpectedMissingEvs > 0 && oracleStats.MissingEvents != fc.ExpectedMissingEvs {
				t.Fatalf("MissingEvents = %d, want %d", oracleStats.MissingEvents, fc.ExpectedMissingEvs)
			}

			if len(oracleBatches) != len(candBatches) || len(oracleBatches) == 0 {
				t.Fatalf("unexpected batch lengths oracle=%d cand=%d", len(oracleBatches), len(candBatches))
			}
			for i := range oracleBatches {
				diff, cmpErr := CompareDecisionBatches(oracleBatches[i], candBatches[i])
				if cmpErr != nil {
					t.Fatalf("CompareDecisionBatches[%d] err: %v", i, cmpErr)
				}
				if diff != nil {
					t.Fatalf("cold replay mismatch at target[%d]: %s", i, diff)
				}
				if fc.ExpectFallback {
					if !oracleBatches[i].Fallback || oracleBatches[i].FallbackReason != fc.ExpectFallbackWhy {
						t.Fatalf("expected Fallback=true (%s), got fallback=%v reason=%q", fc.ExpectFallbackWhy, oracleBatches[i].Fallback, oracleBatches[i].FallbackReason)
					}
					if i < len(oracleTraces) && fc.ExpectDegradedTrace && fc.ModelMode == "timeout_fault" && !oracleTraces[i].PostCallTimeout && !oracleBatches[i].Fallback {
						t.Fatalf("expected degraded timeout fallback, got trace=%+v", oracleTraces[i])
					}
				}
			}

			// Verify specific clause semantics on dedicated adversarial fixtures.
			switch fc.Name {
			case "n00_quota_exhausted":
				if oracleBatches[0].Dispositions.Resources.Reason != contract.ReasonQuotaExhausted {
					t.Fatalf("quota exhausted reason = %q, want %q", oracleBatches[0].Dispositions.Resources.Reason, contract.ReasonQuotaExhausted)
				}
			case "n00_quota_unset":
				if oracleBatches[0].Dispositions.Resources.Reason == contract.ReasonQuotaExhausted || oracleBatches[0].Dispositions.Resources.Reason == contract.ReasonBudgetExhausted {
					t.Fatalf("unset quota falsely treated as exhausted: %+v", oracleBatches[0].Dispositions.Resources)
				}
			case "n00_unknown_coverage":
				if oracleBatches[0].Dispositions.Progress.Status != contract.DispositionUnknown {
					t.Fatalf("coverage gap progress status = %q, want unknown", oracleBatches[0].Dispositions.Progress.Status)
				}
			case "n00_zero_actionable_work":
				if len(oracleBatches[0].Actions) != 0 || oracleBatches[0].NoChangeReason == "" || oracleBatches[0].NoChangeExplanation == "" {
					t.Fatalf("zero actionable work batch invalid: actions=%d reason=%q exp=%q", len(oracleBatches[0].Actions), oracleBatches[0].NoChangeReason, oracleBatches[0].NoChangeExplanation)
				}
			case "n00_coalesced_inputs_and_cache":
				// Target[1] is identical to Target[0] with coalescing enabled; must produce identical semantic DecisionBatch.
				diff, cmpErr := CompareDecisionBatches(oracleBatches[0], oracleBatches[1])
				if cmpErr != nil || diff != nil {
					t.Fatalf("coalesced duplicate snapshot diverged: diff=%v err=%v", diff, cmpErr)
				}
				// Verify at least one dimension reused prior warmup snapshot ID.
				reused := 0
				for _, d := range oracleBatches[0].Dispositions.Slice() {
					if d.ReusedFromSnapshotID != "" {
						reused++
					}
				}
				if reused == 0 {
					t.Fatalf("expected >= 1 reused dimension from warmup cache, got 0")
				}
			case "n00_prior_direction_damping":
				if len(oracleBatches[0].Actions) != 0 {
					t.Fatalf("expected damping guard to suppress self-trigger under unchanged material state, got actions=%+v", oracleBatches[0].Actions)
				}
				if len(oracleBatches[1].Actions) == 0 {
					t.Fatalf("expected genuine material PoolRev change to bypass damping, got 0 actions (%q)", oracleBatches[1].NoChangeReason)
				}
			case "n00_stale_rebase":
				verifyFrozenStaleRebase(t, ctx, fc)
			}
		})
	}
	t.Logf("N00 frozen corpus verified cleanly across families: %v", familyCounts)
}

func verifyFrozenStaleRebase(t *testing.T, ctx context.Context, fc FrozenEvalContext) {
	t.Helper()
	clk := contract.NewFakeClock(fc.RecordedTimeUTC, fc.BootID)
	idx := collective.NewFrontierIndex()
	if err := idx.SeedFromSnapshot(fc.SeedSnapshot); err != nil {
		t.Fatalf("SeedFromSnapshot rebase: %v", err)
	}
	eval := collective.NewDeterministicEvaluator(collective.Config{
		ActorRole:           fc.ActorRole,
		Clock:               clk,
		WorkforceArbitrator: elastic.NewArbitrator(elastic.Config{}),
		GraphValidator:      revision.NewValidator(revision.ValidatorConfig{}),
		Index:               idx,
		DisableCoalescing:   true,
	})
	cc := collective.NewCommitCoordinator(idx, eval, clk)
	var preCommitCalls int
	hooks := collective.CommitHooks{
		BeforeVisible: func(_ contract.DecisionBatch) error {
			preCommitCalls++
			if preCommitCalls == 1 {
				// Simulate concurrent revision bump before first commit lands.
				nextWF := fc.SeedSnapshot.WorkforceRev + 1
				if _, err := idx.ApplyDelta(fc.SeedSnapshot.SwarmID, collective.FrontierDelta{
					PlanHead:     fc.SeedSnapshot.PlanHead,
					WorkforceRev: &nextWF,
				}); err != nil {
					return err
				}
			}
			return nil
		},
	}
	res, err := cc.EvaluateAndCommitWithRebase(ctx, fc.SeedSnapshot, fc.RebaseSpec.RefreshSnap, hooks, 2)
	if err != nil {
		t.Fatalf("EvaluateAndCommitWithRebase: %v", err)
	}
	if res.Status != collective.CommitCommitted || res.RebaseCount != 1 {
		t.Fatalf("unexpected rebase result: status=%q rebase_count=%d stale_err=%v", res.Status, res.RebaseCount, res.StaleErr)
	}
}

// TestN00NegativeControls enforces the three N00 negative controls:
//  1. Two cold replays match across every frozen trace
//  2. Changed witness (member / review / evidence ref) fails comparator with structured first-field diff
//  3. Changed reason (disposition / action / fallback / no-change) fails comparator with structured first-field diff
func TestN00NegativeControls(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	corpus, fixtures := buildN00FrozenCorpus(t)
	baseCase := fixtures.FivePlusSixty.Cases[0]

	t.Run("two_cold_replays_match", func(t *testing.T) {
		for _, fc := range corpus {
			b1, _, _, err := fc.ReplayCold(ctx)
			if err != nil {
				t.Fatalf("%s replay 1: %v", fc.Name, err)
			}
			b2, _, _, err := fc.ReplayCold(ctx)
			if err != nil {
				t.Fatalf("%s replay 2: %v", fc.Name, err)
			}
			for i := range b1 {
				diff, cmpErr := CompareDecisionBatches(b1[i], b2[i])
				if cmpErr != nil || diff != nil {
					t.Fatalf("%s cold replay[%d] failed negative control match: diff=%v err=%v", fc.Name, i, diff, cmpErr)
				}
			}
		}
	})

	t.Run("changed_witness_fails_comparator", func(t *testing.T) {
		fc := baseFrozenContext("neg_witness", "negative_controls", "N00", "cogitamus", baseCase.Snapshot)
		b1, _, _, err := fc.ReplayCold(ctx)
		if err != nil {
			t.Fatalf("ReplayCold: %v", err)
		}
		orig := b1[0]

		// Mutate witness RefID on verification disposition evidence_refs.
		mutDispWitness := cloneBatch(orig)
		mutDispWitness.Dispositions.Verification.EvidenceRefs = []contract.EvidenceRef{{
			Kind: "witness", RefID: "mutated-witness-id", Digest: strings.Repeat("d", 64),
		}}
		diff, cmpErr := CompareDecisionBatches(orig, mutDispWitness)
		if cmpErr != nil {
			t.Fatalf("CompareDecisionBatches(mutDispWitness) err: %v", cmpErr)
		}
		if diff == nil || !strings.Contains(diff.FieldPath, "verification.evidence_refs") {
			t.Fatalf("expected structured verification evidence_refs diff for mutated witness, got %+v", diff)
		}

		// Also verify action-level witness/subject mutation fails comparator when ReviewTaskNames/MemberName changes.
		if len(orig.Actions) > 0 {
			mutActWitness := cloneBatch(orig)
			mutActWitness.Actions[0].Subject.MemberName = "mutated-witness-member"
			diff2, cmpErr2 := CompareDecisionBatches(orig, mutActWitness)
			if cmpErr2 != nil {
				t.Fatalf("CompareDecisionBatches(mutActWitness) err: %v", cmpErr2)
			}
			if diff2 == nil || !strings.Contains(diff2.FieldPath, ".subject.member_name") {
				t.Fatalf("expected structured subject.member_name diff for mutated action witness, got %+v", diff2)
			}
		}
	})

	t.Run("changed_reason_fails_comparator", func(t *testing.T) {
		fc := baseFrozenContext("neg_reason", "negative_controls", "N00", "cogitamus", baseCase.Snapshot)
		b1, _, _, err := fc.ReplayCold(ctx)
		if err != nil {
			t.Fatalf("ReplayCold: %v", err)
		}
		orig := b1[0]

		mutReason := cloneBatch(orig)
		if mutReason.Dispositions.Workforce.Reason == contract.ReasonOK {
			mutReason.Dispositions.Workforce.Reason = contract.ReasonWaitingCapacity
		} else {
			mutReason.Dispositions.Workforce.Reason = contract.ReasonOK
		}
		diff, cmpErr := CompareDecisionBatches(orig, mutReason)
		if cmpErr != nil {
			t.Fatalf("CompareDecisionBatches(mutReason) err: %v", cmpErr)
		}
		if diff == nil || !strings.Contains(diff.FieldPath, "workforce.reason") || diff.Category != "reason" {
			t.Fatalf("expected structured workforce.reason diff, got %+v", diff)
		}

		// Also verify action reason mutation fails comparator.
		if len(orig.Actions) > 0 {
			mutActReason := cloneBatch(orig)
			mutActReason.Actions[0].Reason = contract.ReasonWaitingDependency
			if orig.Actions[0].Reason == contract.ReasonWaitingDependency {
				mutActReason.Actions[0].Reason = contract.ReasonOK
			}
			diff2, cmpErr2 := CompareDecisionBatches(orig, mutActReason)
			if cmpErr2 != nil {
				t.Fatalf("CompareDecisionBatches(mutActReason) err: %v", cmpErr2)
			}
			if diff2 == nil || !strings.Contains(diff2.FieldPath, ".reason") || diff2.Category != "reason" {
				t.Fatalf("expected structured action reason diff, got %+v", diff2)
			}
		}
	})

	t.Run("changed_reuse_and_preconditions_fail_comparator", func(t *testing.T) {
		fc := baseFrozenContext("neg_reuse_precond", "negative_controls", "N00", "cogitamus", baseCase.Snapshot)
		b1, _, _, err := fc.ReplayCold(ctx)
		if err != nil {
			t.Fatalf("ReplayCold: %v", err)
		}
		orig := b1[0]

		mutReuse := cloneBatch(orig)
		mutReuse.Dispositions.Workforce.ReusedFromSnapshotID = "mutated-prev-snap"
		diff, cmpErr := CompareDecisionBatches(orig, mutReuse)
		if cmpErr != nil || diff == nil || !strings.Contains(diff.FieldPath, "reused_from_snapshot_id") {
			t.Fatalf("expected structured reused_from_snapshot_id diff, got diff=%+v err=%v", diff, cmpErr)
		}

		if len(orig.Actions) > 0 {
			mutPre := cloneBatch(orig)
			mutPre.Actions[0].Preconditions.ExpectedDemandRev += 99
			diff2, cmpErr2 := CompareDecisionBatches(orig, mutPre)
			if cmpErr2 != nil || diff2 == nil || !strings.Contains(diff2.FieldPath, "preconditions.expected_demand_rev") {
				t.Fatalf("expected structured precondition diff, got diff=%+v err=%v", diff2, cmpErr2)
			}
		}
	})

	t.Run("explicit_timing_exclusions_ignored_by_comparator", func(t *testing.T) {
		fc := baseFrozenContext("neg_timing_excl", "negative_controls", "N00", "cogitamus", baseCase.Snapshot)
		b1, _, _, err := fc.ReplayCold(ctx)
		if err != nil {
			t.Fatalf("ReplayCold: %v", err)
		}
		orig := b1[0]
		changedTiming := cloneBatch(orig)
		changedTiming.EvaluationLatency = orig.EvaluationLatency + 42*time.Millisecond
		diff, cmpErr := CompareDecisionBatches(orig, changedTiming)
		if cmpErr != nil || diff != nil {
			t.Fatalf("expected EvaluationLatency exclusion to pass comparator, got diff=%+v err=%v", diff, cmpErr)
		}
	})
}

// N00BaselineSuiteReport stores captured non-race baseline performance,
// allocs, CPU, quantiles, peak bounded inputs, and idle passes.
type N00BaselineSuiteReport struct {
	CapturedAtUTC  string                      `json:"captured_at_utc"`
	GoVersion      string                      `json:"go_version"`
	GoOS           string                      `json:"go_os"`
	GoArch         string                      `json:"go_arch"`
	GOMAXPROCS     int                         `json:"gomaxprocs"`
	RaceDetector   bool                        `json:"race_detector"`
	CorpusCounts   map[string]int              `json:"corpus_counts_by_family"`
	Measurements   []N00WorkloadBaselineMetric `json:"measurements"`
	ExclusionsList []string                    `json:"explicit_comparator_exclusions"`
}

// N00WorkloadBaselineMetric records measured CPU, allocations, quantiles,
// peak bounded inputs, and idle passes for one frozen workload.
type N00WorkloadBaselineMetric struct {
	Workload          string         `json:"workload"`
	Evaluator         string         `json:"evaluator"`
	Passes            int            `json:"passes"`
	IdlePasses        int            `json:"idle_passes"`
	PeakBoundedInputs int            `json:"peak_bounded_inputs"`
	CPUUsageAvailable bool           `json:"cpu_usage_available"`
	CPUUserUsPerOp    float64        `json:"cpu_user_us_per_op"`
	CPUSysUsPerOp     float64        `json:"cpu_sys_us_per_op"`
	Latency           LatencySummary `json:"latency"`
	Memory            MemorySummary  `json:"memory"`
	FallbackCount     uint64         `json:"fallback_count"`
}

func measureWorkloadBaseline(
	ctx context.Context,
	workload, evalName string,
	passes int,
	idlePasses int,
	peakBounded int,
	fn func(iter int) (fallback bool, err error),
) (N00WorkloadBaselineMetric, error) {
	// Warmup once outside timing window.
	if _, err := fn(0); err != nil {
		return N00WorkloadBaselineMetric{}, err
	}
	lat := make([]time.Duration, passes)
	var fallbacks uint64
	u0, s0, cpuOK0 := captureRusage()
	mem, err := MeasureMemory(passes, func() error {
		for i := 0; i < passes; i++ {
			t0 := time.Now()
			fb, e := fn(i)
			lat[i] = time.Since(t0)
			if e != nil {
				return e
			}
			if fb {
				fallbacks++
			}
		}
		return nil
	})
	u1, s1, cpuOK1 := captureRusage()
	if err != nil {
		return N00WorkloadBaselineMetric{}, err
	}
	var cpuUser, cpuSys float64
	cpuAvail := cpuOK0 && cpuOK1
	if cpuAvail {
		cpuUser = float64(u1-u0) / float64(passes)
		cpuSys = float64(s1-s0) / float64(passes)
	}
	return N00WorkloadBaselineMetric{
		Workload:          workload,
		Evaluator:         evalName,
		Passes:            passes,
		IdlePasses:        idlePasses,
		PeakBoundedInputs: peakBounded,
		CPUUsageAvailable: cpuAvail,
		CPUUserUsPerOp:    cpuUser,
		CPUSysUsPerOp:     cpuSys,
		Latency:           MeasureLatencies(lat, 5*time.Millisecond),
		Memory:            mem,
		FallbackCount:     fallbacks,
	}, nil
}

// TestN00BaselineCapture measures baseline CPU, allocs, p50/p95, peak bounded
// inputs, and idle passes across frozen workloads. When NECTERE_N00_BASELINE_OUT
// is set (on a non-race run), it persists JSON and Markdown artifacts there.
func TestN00BaselineCapture(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	corpus, fixtures := buildN00FrozenCorpus(t)
	base := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	prof := MakeStdProfile("profile-std-1c2g", 1000, 2048)

	familyCounts := make(map[string]int)
	for _, fc := range corpus {
		familyCounts[fc.Family]++
	}

	arb := elastic.NewArbitrator(elastic.Config{})
	val := revision.NewValidator(revision.ValidatorConfig{})

	// 1. Golden 5+60 (60 ready tasks).
	detIdx := collective.NewFrontierIndex()
	_ = detIdx.SeedFromSnapshot(base)
	detEval := collective.NewDeterministicEvaluator(collective.Config{
		Clock: contract.NewFakeClock(base.ObservedAt, base.BootID), Index: detIdx,
		WorkforceArbitrator: arb, GraphValidator: val, DisableCoalescing: true,
	})
	mGoldenDet, err := measureWorkloadBaseline(ctx, "golden_5p60", "deterministic-elastic/v1", 200, 0, len(base.Frontier.ReadyTasks), func(_ int) (bool, error) {
		b, e := detEval.Evaluate(ctx, base)
		return b.Fallback, e
	})
	if err != nil {
		t.Fatalf("measure golden det: %v", err)
	}

	cogIdx := collective.NewFrontierIndex()
	_ = cogIdx.SeedFromSnapshot(base)
	cogEval := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
		Config: collective.Config{
			Clock: contract.NewFakeClock(base.ObservedAt, base.BootID), Index: cogIdx,
			WorkforceArbitrator: arb, GraphValidator: val, DisableCoalescing: true,
		},
		Model: collective.NewLocalLinearModel(), InferenceTimeout: learnedPathTestTimeout,
	})
	mGoldenCog, err := measureWorkloadBaseline(ctx, "golden_5p60", "cogitamus-collective/v1", 200, 0, len(base.Frontier.ReadyTasks), func(_ int) (bool, error) {
		b, e := cogEval.Evaluate(ctx, base)
		return b.Fallback, e
	})
	if err != nil {
		t.Fatalf("measure golden cog: %v", err)
	}

	// 2. Peak bounded inputs: 256 members, 256 active leases, 256 ready tasks, 16 reviews.
	peakSnap := buildScaledSnapshot(base, 256, prof)
	peakIdx := collective.NewFrontierIndex()
	_ = peakIdx.SeedFromSnapshot(peakSnap)
	peakEval := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
		Config: collective.Config{
			Clock: contract.NewFakeClock(peakSnap.ObservedAt, peakSnap.BootID), Index: peakIdx,
			WorkforceArbitrator: arb, GraphValidator: val, DisableCoalescing: true,
		},
		Model: collective.NewLocalLinearModel(), InferenceTimeout: learnedPathTestTimeout,
	})
	peakBoundedCount := len(peakSnap.Frontier.ReadyTasks) + len(peakSnap.Frontier.ActiveLeases) + len(peakSnap.Frontier.EligibleReviews)
	mPeakCog, err := measureWorkloadBaseline(ctx, "peak_bounded_256m", "cogitamus-collective/v1", 100, 0, peakBoundedCount, func(_ int) (bool, error) {
		b, e := peakEval.Evaluate(ctx, peakSnap)
		return b.Fallback, e
	})
	if err != nil {
		t.Fatalf("measure peak bounded: %v", err)
	}

	// 3. Idle passes (zero actionable work / PhaseCapacityRelease empty skips).
	idleSnap := base.Clone()
	idleSnap.SnapshotID = "snap-idle-pass"
	idleSnap.TriggerEventID = "ev-idle-pass"
	idleSnap.TriggerPhase = contract.PhaseCapacityRelease
	idleSnap.Frontier.ReadyTasks = nil
	idleSnap.Frontier.EligibleReviews = nil
	idleSnap.Workforce.Parked = 0
	idleSnap.Workforce.AdditionalOpenings = 0
	idleIdx := collective.NewFrontierIndex()
	_ = idleIdx.SeedFromSnapshot(idleSnap)
	idleCog := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
		Config: collective.Config{
			Clock: contract.NewFakeClock(idleSnap.ObservedAt, idleSnap.BootID), Index: idleIdx,
			WorkforceArbitrator: arb, GraphValidator: val, DisableCoalescing: true,
		},
		Model: collective.NewLocalLinearModel(), InferenceTimeout: learnedPathTestTimeout,
	})
	delibIdle := collective.NewDeliberativeEvaluator(collective.DeliberativeConfig{
		Base: idleCog, Index: idleIdx, Clock: contract.NewFakeClock(idleSnap.ObservedAt, idleSnap.BootID),
	})
	const idlePassCount = 200
	mIdle, err := measureWorkloadBaseline(ctx, "idle_zero_actionable_passes", "cogitamus-deliberative/v1", idlePassCount, idlePassCount, 0, func(_ int) (bool, error) {
		b, e := delibIdle.Evaluate(ctx, idleSnap)
		return b.Fallback, e
	})
	if err != nil {
		t.Fatalf("measure idle passes: %v", err)
	}
	if dm := delibIdle.Metrics(); dm.EmptyReleaseSkips < idlePassCount {
		t.Fatalf("expected EmptyReleaseSkips >= %d on idle capacity-release passes, got %+v", idlePassCount, dm)
	}

	report := N00BaselineSuiteReport{
		CapturedAtUTC:  time.Now().UTC().Format(time.RFC3339),
		GoVersion:      goruntime.Version(),
		GoOS:           goruntime.GOOS,
		GoArch:         goruntime.GOARCH,
		GOMAXPROCS:     goruntime.GOMAXPROCS(0),
		RaceDetector:   raceDetectorEnabled,
		CorpusCounts:   familyCounts,
		Measurements:   []N00WorkloadBaselineMetric{mGoldenDet, mGoldenCog, mPeakCog, mIdle},
		ExclusionsList: ExplicitComparatorExclusions,
	}

	for _, m := range report.Measurements {
		t.Logf("[N00 BASELINE] workload=%s eval=%s passes=%d idle=%d peakInputs=%d p50=%.3fms p95=%.3fms cpuUser=%.1fus/op cpuSys=%.1fus/op allocs=%.1f bytes=%.0f",
			m.Workload, m.Evaluator, m.Passes, m.IdlePasses, m.PeakBoundedInputs,
			m.Latency.P50Ms, m.Latency.P95Ms, m.CPUUserUsPerOp, m.CPUSysUsPerOp, m.Memory.AllocsPerOp, m.Memory.BytesPerOp)
	}

	if outPath := strings.TrimSpace(os.Getenv("NECTERE_N00_BASELINE_OUT")); outPath != "" {
		if raceDetectorEnabled {
			t.Fatalf("NECTERE_N00_BASELINE_OUT set under -race; performance baselines must be captured on non-race builds")
		}
		if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", filepath.Dir(outPath), err)
		}
		raw, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			t.Fatalf("MarshalIndent baseline: %v", err)
		}
		if err := os.WriteFile(outPath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile(%q): %v", outPath, err)
		}
	}
}

func cloneBatch(b contract.DecisionBatch) contract.DecisionBatch {
	raw, _ := json.Marshal(b)
	var out contract.DecisionBatch
	_ = json.Unmarshal(raw, &out)
	return out
}

func BenchmarkN00Golden5Plus60Deterministic(b *testing.B) {
	benchmarkN00FixedWorkload(b, "det_5p60", false, false)
}

func BenchmarkN00PeakBounded256Cogitamus(b *testing.B) {
	benchmarkN00FixedWorkload(b, "cog_peak_256", true, false)
}

func BenchmarkN00IdlePassesDeliberative(b *testing.B) {
	benchmarkN00FixedWorkload(b, "delib_idle", true, true)
}

func benchmarkN00FixedWorkload(b *testing.B, mode string, useCog, idle bool) {
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		b.Fatalf("LoadGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot.Clone()
	if mode == "cog_peak_256" {
		snap = buildScaledSnapshot(snap, 256, MakeStdProfile("profile-std-1c2g", 1000, 2048))
	}
	if idle {
		snap.TriggerPhase = contract.PhaseCapacityRelease
		snap.Frontier.ReadyTasks = nil
		snap.Frontier.EligibleReviews = nil
		snap.Workforce.Parked = 0
		snap.Workforce.AdditionalOpenings = 0
	}
	clk := contract.NewFakeClock(snap.ObservedAt, snap.BootID)
	idx := collective.NewFrontierIndex()
	_ = idx.SeedFromSnapshot(snap)
	arb := elastic.NewArbitrator(elastic.Config{})
	val := revision.NewValidator(revision.ValidatorConfig{})
	cfg := collective.Config{
		Clock: clk, Index: idx, WorkforceArbitrator: arb, GraphValidator: val, DisableCoalescing: true,
	}
	var eval contract.NativeLoopEvaluator
	if useCog {
		ce := collective.NewCogitamusEvaluator(collective.CogitamusConfig{
			Config: cfg, Model: collective.NewLocalLinearModel(), InferenceTimeout: learnedPathTestTimeout,
		})
		if idle {
			eval = collective.NewDeliberativeEvaluator(collective.DeliberativeConfig{Base: ce, Index: idx, Clock: clk})
		} else {
			eval = ce
		}
	} else {
		eval = collective.NewDeterministicEvaluator(cfg)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := eval.Evaluate(ctx, snap); err != nil {
			b.Fatalf("Evaluate(%s): %v", mode, err)
		}
	}
}
