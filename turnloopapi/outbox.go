// Package turnloopapi exposes a minimal, public facade over Nectere's real
// TurnLoop SQLite WAL outbox store and Watch & Repair Port HTTP host so
// companion Catena hosts such as Ada can integrate directly without cloning
// internal schemas or duplicating Nectere state machines.
//
// Like internal/turnloop/runtime, this package does not import modernc.org/sqlite
// directly so CLI binaries remain free of SQLite drivers; callers opening an
// OutboxStore must register a SQLite database/sql driver (for example via
// blank-importing modernc.org/sqlite).
package turnloopapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
)

// DecisionStatus mirrors Nectere's native TurnLoop decision lifecycle statuses.
type DecisionStatus string

const (
	DecisionCommitted          DecisionStatus = DecisionStatus(runtime.DecisionCommitted)
	DecisionSettled            DecisionStatus = DecisionStatus(runtime.DecisionSettled)
	DecisionPartialFailure     DecisionStatus = DecisionStatus(runtime.DecisionPartialFailure)
	DecisionStalePendingRebase DecisionStatus = DecisionStatus(runtime.DecisionStalePendingRebase)
	DecisionStaleRebased       DecisionStatus = DecisionStatus(runtime.DecisionStaleRebased)
	DecisionStaleExhausted     DecisionStatus = DecisionStatus(runtime.DecisionStaleExhausted)
)

// OutboxStatus mirrors Nectere's native TurnLoop action_outbox statuses.
type OutboxStatus string

const (
	OutboxPending    OutboxStatus = OutboxStatus(runtime.OutboxPending)
	OutboxDispatched OutboxStatus = OutboxStatus(runtime.OutboxDispatched)
	OutboxApplied    OutboxStatus = OutboxStatus(runtime.OutboxApplied)
	OutboxRejected   OutboxStatus = OutboxStatus(runtime.OutboxRejected)
	OutboxStale      OutboxStatus = OutboxStatus(runtime.OutboxStale)
	OutboxUnknown    OutboxStatus = OutboxStatus(runtime.OutboxUnknown)
)

// IsTerminal reports whether s is a terminal outbox status (OutboxApplied,
// OutboxRejected, OutboxStale, or OutboxUnknown). Consumers treat OutboxUnknown
// as terminal for DecisionSettled snapshot consistency, while still allowing
// strictly forward resolution via RecordActionOutcome to Applied, Rejected, or
// Stale (and holding ownership fences until resolved).
func (s OutboxStatus) IsTerminal() bool {
	return runtime.OutboxActionStatus(s).IsTerminal()
}

// ApplyStatus mirrors Nectere's Fari-validated ActionApplyStatus vocabulary.
type ApplyStatus string

const (
	ApplyApplied  ApplyStatus = ApplyStatus(contract.ApplyApplied)
	ApplyPending  ApplyStatus = ApplyStatus(contract.ApplyPending)
	ApplyRejected ApplyStatus = ApplyStatus(contract.ApplyRejected)
	ApplyStale    ApplyStatus = ApplyStatus(contract.ApplyStale)
	ApplyUnknown  ApplyStatus = ApplyStatus(contract.ApplyUnknown)
)

// TurnObservation carries one TurnLoop observation persisted in turn_observations.
type TurnObservation struct {
	Source             string
	EventID            string
	SwarmID            string
	RootSwarmID        string
	Runtime            string
	SessionIncarnation string
	MemberName         string
	MemberRole         string
	LogicalTurnID      string
	Phase              string
	MonotonicSeq       uint64
	TaskName           string
	TaskGeneration     uint64
	ObservedAt         time.Time
	RecordedAt         time.Time
}

// VerificationActionSpec describes one Fari-validated verification action
// committed atomically as a DecisionSnapshot, DecisionBatch, and action_outbox row.
type VerificationActionSpec struct {
	DecisionID     string
	ActionID       string
	SwarmID        string
	RootSwarmID    string
	TaskName       string
	ReviewID       string
	PlanHead       string
	PolicyVersion  string
	TriggerEventID string
	SubjectDigest  string
	TaskGeneration uint64
	Now            time.Time
}

// DecisionRecord summarizes one persisted TurnLoop decision row.
type DecisionRecord struct {
	DecisionID     string
	SwarmID        string
	TriggerSource  string
	TriggerEventID string
	SnapshotID     string
	SnapshotDigest string
	PolicyVersion  string
	Status         DecisionStatus
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// OutboxAction summarizes one persisted TurnLoop action_outbox row.
type OutboxAction struct {
	DecisionID string
	ActionID   string
	SwarmID    string
	SeqOrder   int
	Kind       string
	TaskName   string
	ReviewID   string
	Status     OutboxStatus
	Attempts   int
	Reason     string
	ReceiptRef string
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// ActionOutcome records the Fari-validated outcome of one outbox action.
type ActionOutcome struct {
	DecisionID string
	ActionID   string
	Status     ApplyStatus
	Reason     string
	ReceiptRef string
	RecordedAt time.Time
}

// OutboxStore wraps Nectere's real SQLite WAL runtime.OutboxStore.
type OutboxStore struct {
	inner *runtime.OutboxStore
}

// OpenOutboxStore opens or initializes Nectere's real TurnLoop SQLite WAL outbox
// database at dbPath.
func OpenOutboxStore(ctx context.Context, dbPath string) (*OutboxStore, error) {
	inner, err := runtime.OpenOutboxStore(ctx, dbPath)
	if err != nil {
		return nil, err
	}
	return &OutboxStore{inner: inner}, nil
}

// Close closes the underlying TurnLoop SQLite database cleanly.
func (s *OutboxStore) Close() error {
	if s == nil || s.inner == nil {
		return nil
	}
	return s.inner.Close()
}

// Path returns the resolved filesystem path of the SQLite WAL database.
func (s *OutboxStore) Path() string {
	if s == nil || s.inner == nil {
		return ""
	}
	return s.inner.Path()
}

// CommitTurnObservation validates obs against Nectere's Fari TurnEvent contract
// and persists it idempotently into turn_observations.
func (s *OutboxStore) CommitTurnObservation(ctx context.Context, obs TurnObservation) error {
	if s == nil || s.inner == nil {
		return errors.New("turnloopapi: outbox store is nil")
	}
	now := obs.ObservedAt.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	recorded := obs.RecordedAt.UTC()
	if recorded.IsZero() {
		recorded = now
	}
	src := contract.EventSource(strings.TrimSpace(obs.Source))
	if src == "" {
		src = contract.SourceDriver
	}
	rt := contract.RuntimeKind(strings.TrimSpace(obs.Runtime))
	if rt == "" {
		rt = contract.RuntimeLeaseWorker
	}
	phase := contract.TurnPhase(strings.TrimSpace(obs.Phase))
	if phase == "" {
		phase = contract.PhasePostTurn
	}
	role := contract.MemberRole(strings.TrimSpace(obs.MemberRole))
	if role == "" && strings.TrimSpace(obs.MemberName) != "" {
		role = contract.RoleWorker
	}
	rootSwarm := strings.TrimSpace(obs.RootSwarmID)
	if rootSwarm == "" {
		rootSwarm = strings.TrimSpace(obs.SwarmID)
	}
	turnID := strings.TrimSpace(obs.LogicalTurnID)
	if turnID == "" {
		turnID = "turn-" + strings.TrimSpace(obs.EventID)
	}
	seq := obs.MonotonicSeq
	if seq == 0 {
		seq = 1
	}

	ev := contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		EventID:            strings.TrimSpace(obs.EventID),
		Source:             src,
		Runtime:            rt,
		SessionIncarnation: strings.TrimSpace(obs.SessionIncarnation),
		SwarmID:            strings.TrimSpace(obs.SwarmID),
		RootSwarmID:        rootSwarm,
		MemberName:         strings.TrimSpace(obs.MemberName),
		MemberRole:         role,
		LogicalTurnID:      turnID,
		Phase:              phase,
		MonotonicSeq:       seq,
		TaskName:           strings.TrimSpace(obs.TaskName),
		TaskGeneration:     obs.TaskGeneration,
		ObservedAt:         now,
		BootElapsed:        time.Millisecond,
	}
	if err := ev.Validate(); err != nil {
		return fmt.Errorf("turnloopapi: invalid turn observation: %w", err)
	}
	rec := cogito.CommittedObservation{
		Event: ev,
		Sequence: contract.SequenceObserveResult{
			ExpectedSeq: seq,
			ObservedSeq: seq,
		},
		RecordedAtUTC:       recorded,
		RecordedBootElapsed: time.Millisecond,
	}
	return s.inner.CommitTurnObservation(ctx, rec)
}

// LoadTurnObservations returns committed turn observations in commit order,
// optionally filtered by swarmID.
func (s *OutboxStore) LoadTurnObservations(ctx context.Context, swarmID string) ([]TurnObservation, error) {
	if s == nil || s.inner == nil {
		return nil, errors.New("turnloopapi: outbox store is nil")
	}
	all, err := s.inner.LoadAllTurnObservations(ctx)
	if err != nil {
		return nil, err
	}
	filter := strings.TrimSpace(swarmID)
	out := make([]TurnObservation, 0, len(all))
	for _, rec := range all {
		if filter != "" && rec.Event.SwarmID != filter {
			continue
		}
		out = append(out, TurnObservation{
			Source:             string(rec.Event.Source),
			EventID:            rec.Event.EventID,
			SwarmID:            rec.Event.SwarmID,
			RootSwarmID:        rec.Event.RootSwarmID,
			Runtime:            string(rec.Event.Runtime),
			SessionIncarnation: rec.Event.SessionIncarnation,
			MemberName:         rec.Event.MemberName,
			MemberRole:         string(rec.Event.MemberRole),
			LogicalTurnID:      rec.Event.LogicalTurnID,
			Phase:              string(rec.Event.Phase),
			MonotonicSeq:       rec.Event.MonotonicSeq,
			TaskName:           rec.Event.TaskName,
			TaskGeneration:     rec.Event.TaskGeneration,
			ObservedAt:         rec.Event.ObservedAt,
			RecordedAt:         rec.RecordedAtUTC,
		})
	}
	return out, nil
}

// CommitVerificationAction validates and atomically commits a real Nectere
// DecisionSnapshot, DecisionBatch, and single ActionStartVerification row into
// runtime.OutboxStore.
func (s *OutboxStore) CommitVerificationAction(ctx context.Context, spec VerificationActionSpec) (DecisionRecord, bool, error) {
	if s == nil || s.inner == nil {
		return DecisionRecord{}, false, errors.New("turnloopapi: outbox store is nil")
	}
	decID := strings.TrimSpace(spec.DecisionID)
	actID := strings.TrimSpace(spec.ActionID)
	swarmID := strings.TrimSpace(spec.SwarmID)
	if decID == "" || actID == "" || swarmID == "" {
		return DecisionRecord{}, false, errors.New("turnloopapi: decision_id, action_id, and swarm_id are required")
	}
	rootSwarm := strings.TrimSpace(spec.RootSwarmID)
	if rootSwarm == "" {
		rootSwarm = swarmID
	}
	taskName := strings.TrimSpace(spec.TaskName)
	if taskName == "" {
		taskName = "verification-task"
	}
	reviewID := strings.TrimSpace(spec.ReviewID)
	if reviewID == "" {
		reviewID = "slot-1"
	}
	planHead := strings.TrimSpace(spec.PlanHead)
	if planHead == "" {
		planHead = "head-" + actID
	}
	policyVer := strings.TrimSpace(spec.PolicyVersion)
	if policyVer == "" {
		policyVer = contract.VocabularyVersion
	}
	triggerID := strings.TrimSpace(spec.TriggerEventID)
	if triggerID == "" {
		triggerID = "trig-" + decID
	}
	taskGen := spec.TaskGeneration
	if taskGen == 0 {
		taskGen = 1
	}
	now := spec.Now.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}

	vocabDigest := contract.VocabularyDigest()
	snap := contract.DecisionSnapshot{
		SchemaVersion:     contract.SchemaVersion,
		VocabularyVersion: contract.VocabularyVersion,
		VocabularyDigest:  vocabDigest,
		SnapshotID:        "snap-" + decID,
		TriggerEventID:    triggerID,
		TriggerPhase:      contract.PhasePostTurn,
		ObservedAt:        now,
		BootID:            "boot-turnloopapi",
		BootElapsed:       time.Millisecond,
		SwarmID:           swarmID,
		RootSwarmID:       rootSwarm,
		PlanHead:          planHead,
		TaskGenerations:   map[string]uint64{taskName: taskGen},
		WorkforceRev:      1,
		DemandRev:         1,
		PolicyVersion:     policyVer,
		PoolRev:           1,
		CapabilityRev:     1,
		QuotaRev:          1,
		Workforce: contract.WorkforceCounts{
			Desired:        1,
			Admitted:       1,
			Active:         1,
			MaxMemberSlots: 4,
		},
		Frontier: contract.FrontierSummary{
			EligibleReviews: []contract.EligibleReviewView{
				{
					ReviewID:        reviewID,
					TaskName:        taskName,
					Generation:      taskGen,
					AuthorMember:    "w1",
					RequiredWitness: 1,
				},
			},
		},
		Pool: contract.PoolCapacitySnapshot{
			PoolID:          "local-pool",
			PoolIncarnation: "inc-1",
			OwnerEpoch:      1,
			Envelope:        contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
			Used:            contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024},
			Free:            contract.ResourceVector{CPUMilli: 3000, MemoryMiB: 3072},
		},
		Quota: contract.QuotaSnapshot{
			QuotaRev:           1,
			BudgetRemainingPct: 100,
			QuotaRemainingPct:  100,
		},
		TrustedSource: true,
	}
	snapDigest, err := snap.CanonicalDigest()
	if err != nil {
		return DecisionRecord{}, false, fmt.Errorf("turnloopapi: snapshot validation failed: %w", err)
	}

	var evRefs []contract.EvidenceRef
	if dig := strings.TrimSpace(spec.SubjectDigest); dig != "" {
		evRefs = append(evRefs, contract.EvidenceRef{
			Kind:   "review_subject",
			RefID:  reviewID,
			Digest: normalizeHex64(dig),
		})
	}
	action := contract.Action{
		ActionID:      actID,
		Kind:          contract.ActionStartVerification,
		Dimension:     contract.DimVerification,
		Subject:       contract.ActionSubject{SwarmID: swarmID, TaskName: taskName, ReviewID: reviewID},
		AuthorityMode: contract.AuthorityAutoApply,
		Preconditions: contract.ActionPreconditions{
			ExpectedPlanHead:     planHead,
			ExpectedTaskGen:      taskGen,
			ExpectedDemandRev:    1,
			ExpectedWorkforceRev: 1,
		},
		Reason:       contract.ReasonOK,
		EvidenceRefs: evRefs,
		Params:       contract.ActionParams{ReviewTaskNames: []string{taskName}},
	}
	if err := action.Validate(); err != nil {
		return DecisionRecord{}, false, fmt.Errorf("turnloopapi: action validation failed: %w", err)
	}

	keep := func(dim contract.Dimension) contract.DimensionDisposition {
		return contract.DimensionDisposition{
			Dimension: dim,
			Status:    contract.DispositionKeep,
			Reason:    contract.ReasonNoChange,
		}
	}
	batch := contract.DecisionBatch{
		SchemaVersion:        contract.SchemaVersion,
		VocabularyVersion:    contract.VocabularyVersion,
		VocabularyDigest:     vocabDigest,
		DecisionID:           decID,
		SnapshotID:           snap.SnapshotID,
		SnapshotDigest:       snapDigest,
		TriggerEventID:       triggerID,
		SwarmID:              swarmID,
		PolicyVersion:        policyVer,
		TargetActive:         1,
		ExpectedWorkforceRev: 1,
		ExpectedDemandRev:    1,
		ExpectedPlanHead:     planHead,
		Actions:              []contract.Action{action},
		Dispositions: contract.EightDispositions{
			Workforce: keep(contract.DimWorkforce),
			Graph:     keep(contract.DimGraph),
			Progress:  keep(contract.DimProgress),
			Resources: keep(contract.DimResources),
			Models:    keep(contract.DimModels),
			Verification: contract.DimensionDisposition{
				Dimension:    contract.DimVerification,
				Status:       contract.DispositionAct,
				Reason:       contract.ReasonOK,
				EvidenceRefs: evRefs,
			},
			Cooperation: keep(contract.DimCooperation),
			Completion:  keep(contract.DimCompletion),
		},
		EvaluatedAt:       now,
		EvaluationLatency: time.Millisecond,
	}
	if err := batch.Validate(); err != nil {
		return DecisionRecord{}, false, fmt.Errorf("turnloopapi: decision batch validation failed: %w", err)
	}

	committed, created, err := s.inner.CommitDecisionAndOutbox(
		ctx,
		contract.SourceDriver,
		triggerID,
		snap,
		batch,
		[]contract.Action{action},
		0,
		"",
		now,
	)
	if err != nil {
		return DecisionRecord{}, false, err
	}
	return mapDecisionRecord(committed), created, nil
}

// MarkActionDispatched durably transitions (decisionID, actionID) to
// OutboxDispatched and increments its attempt count before external dispatch.
func (s *OutboxStore) MarkActionDispatched(ctx context.Context, decisionID, actionID string, now time.Time) (int, error) {
	if s == nil || s.inner == nil {
		return 0, errors.New("turnloopapi: outbox store is nil")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return s.inner.MarkActionDispatched(ctx, decisionID, actionID, now.UTC())
}

// RecordActionOutcome validates and records a real contract.ActionResult for
// (decisionID, actionID) and transitions the decision to DecisionSettled once
// all its outbox actions are terminal.
//
// Settled terminal outcomes (OutboxApplied, OutboxRejected, OutboxStale) permit
// only exact idempotent replay and reject conflicting status, receipt, reason,
// or backward regressions to ApplyPending/ApplyUnknown. OutboxUnknown is
// terminal for DecisionSettled, yet permits strictly forward healing to
// ApplyApplied, ApplyRejected, or ApplyStale (with updated receipt/reason),
// rejecting ApplyPending and conflicting writes once settled.
func (s *OutboxStore) RecordActionOutcome(ctx context.Context, outcome ActionOutcome) error {
	if s == nil || s.inner == nil {
		return errors.New("turnloopapi: outbox store is nil")
	}
	now := outcome.RecordedAt.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	reason := contract.ReasonCode(strings.TrimSpace(outcome.Reason))
	if reason == "" || !reason.Valid() {
		switch outcome.Status {
		case ApplyApplied, ApplyPending:
			reason = contract.ReasonOK
		case ApplyRejected, ApplyStale:
			reason = contract.ReasonRequestConflict
		default:
			reason = contract.ReasonUnknownResult
		}
	}
	res := contract.ActionResult{
		DecisionID: strings.TrimSpace(outcome.DecisionID),
		ActionID:   strings.TrimSpace(outcome.ActionID),
		Status:     contract.ActionApplyStatus(outcome.Status),
		Reason:     reason,
		ReceiptRef: strings.TrimSpace(outcome.ReceiptRef),
		RecordedAt: now,
	}
	if err := s.inner.RecordActionOutcome(ctx, res, now); err != nil {
		return err
	}
	rows, err := s.inner.LoadOutboxActions(ctx, res.DecisionID)
	if err != nil {
		return err
	}
	if len(rows) > 0 {
		allTerminal := true
		for _, r := range rows {
			if !r.Status.IsTerminal() {
				allTerminal = false
				break
			}
		}
		if allTerminal {
			if err := s.inner.UpdateDecisionStatus(ctx, res.DecisionID, runtime.DecisionSettled, now); err != nil {
				return err
			}
		}
	}
	return nil
}

// LookupAction returns the exact outbox row identified by Nectere's composite
// primary key (decisionID, actionID).
func (s *OutboxStore) LookupAction(ctx context.Context, decisionID, actionID string) (OutboxAction, bool, error) {
	if s == nil || s.inner == nil {
		return OutboxAction{}, false, errors.New("turnloopapi: outbox store is nil")
	}
	rows, err := s.inner.LoadOutboxActions(ctx, strings.TrimSpace(decisionID))
	if err != nil {
		return OutboxAction{}, false, err
	}
	wantAction := strings.TrimSpace(actionID)
	for _, row := range rows {
		if row.ActionID == wantAction {
			return mapOutboxAction(row), true, nil
		}
	}
	return OutboxAction{}, false, nil
}

// LoadDecisions returns persisted TurnLoop decisions in commit order, optionally
// filtered by swarmID.
func (s *OutboxStore) LoadDecisions(ctx context.Context, swarmID string) ([]DecisionRecord, error) {
	if s == nil || s.inner == nil {
		return nil, errors.New("turnloopapi: outbox store is nil")
	}
	all, err := s.inner.LoadAllDecisions(ctx)
	if err != nil {
		return nil, err
	}
	filter := strings.TrimSpace(swarmID)
	out := make([]DecisionRecord, 0, len(all))
	for _, rec := range all {
		if filter != "" && rec.SwarmID != filter {
			continue
		}
		out = append(out, mapDecisionRecord(rec))
	}
	return out, nil
}

// LoadOutboxActions returns persisted outbox actions in deterministic
// (decision_id, seq_order) order, optionally filtered by swarmID.
func (s *OutboxStore) LoadOutboxActions(ctx context.Context, swarmID string) ([]OutboxAction, error) {
	if s == nil || s.inner == nil {
		return nil, errors.New("turnloopapi: outbox store is nil")
	}
	grouped, err := s.inner.LoadAllOutboxActions(ctx)
	if err != nil {
		return nil, err
	}
	decIDs := make([]string, 0, len(grouped))
	for id := range grouped {
		decIDs = append(decIDs, id)
	}
	slices.Sort(decIDs)

	filter := strings.TrimSpace(swarmID)
	var out []OutboxAction
	for _, decID := range decIDs {
		for _, row := range grouped[decID] {
			if filter != "" && row.SwarmID != filter {
				continue
			}
			out = append(out, mapOutboxAction(row))
		}
	}
	return out, nil
}

// ClassifyRecovery delegates directly to Nectere TurnLoop's Mater recovery
// classifier.
func ClassifyRecovery(lookup effect.Lookup, replay effect.Replay) effect.Disposition {
	return runtime.ClassifyTurnLoopRecovery(lookup, replay)
}

func normalizeHex64(raw string) string {
	s := strings.TrimPrefix(strings.TrimSpace(raw), "sha256:")
	if len(s) == 64 {
		allHex := true
		for i := 0; i < 64; i++ {
			c := s[i]
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
				allHex = false
				break
			}
		}
		if allHex {
			return s
		}
	}
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func mapDecisionRecord(rec runtime.CommittedDecision) DecisionRecord {
	return DecisionRecord{
		DecisionID:     rec.DecisionID,
		SwarmID:        rec.SwarmID,
		TriggerSource:  string(rec.TriggerSource),
		TriggerEventID: rec.TriggerEventID,
		SnapshotID:     rec.SnapshotID,
		SnapshotDigest: rec.SnapshotDigest,
		PolicyVersion:  rec.PolicyVersion,
		Status:         DecisionStatus(rec.Status),
		CreatedAt:      rec.CreatedAtUTC,
		UpdatedAt:      rec.UpdatedAtUTC,
	}
}

func mapOutboxAction(row runtime.OutboxActionRecord) OutboxAction {
	return OutboxAction{
		DecisionID: row.DecisionID,
		ActionID:   row.ActionID,
		SwarmID:    row.SwarmID,
		SeqOrder:   row.SeqOrder,
		Kind:       string(row.Action.Kind),
		TaskName:   row.Action.Subject.TaskName,
		ReviewID:   row.Action.Subject.ReviewID,
		Status:     OutboxStatus(row.Status),
		Attempts:   row.Attempts,
		Reason:     string(row.Reason),
		ReceiptRef: row.ReceiptRef,
		CreatedAt:  row.CreatedAtUTC,
		UpdatedAt:  row.UpdatedAtUTC,
	}
}
