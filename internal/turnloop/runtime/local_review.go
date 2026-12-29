package runtime

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

var (
	// ErrCandidateDutyBlocked indicates candidate-owned post-assignment evaluation
	// produced unsupported output or violated single-local-review invariants; the
	// duty is durably blocked for reconciliation and never falls back to legacy.
	ErrCandidateDutyBlocked = errors.New("turnloop candidate local review duty blocked for reconciliation")

	// ErrDutyLockedByPendingOp indicates an open, sending, held, or blocked
	// local-review operation already owns (swarm, task, generation), refusing a
	// second sender or legacy overlap until settled.
	ErrDutyLockedByPendingOp = errors.New("turnloop local review duty locked by pending operation")

	// ErrReceiptConflict indicates a late/reconciled receipt is incomplete,
	// malformed, or contradicted a previously recorded binding, durable receiver
	// proof, or settled receipt for the same mater_op_id.
	ErrReceiptConflict = errors.New("turnloop local review receipt conflict")

	// ErrReceiptUnverified indicates a late/reconciled receipt could not be
	// verified against an independent receiver-owned durable confirmation
	// (either no verifier is configured or the receiver has no terminal proof yet).
	ErrReceiptUnverified = errors.New("turnloop local review receipt unverified by receiver")
)

const (
	localReviewBindingAdmitted = "admitted"
	localReviewBindingSending  = "sending"
	localReviewBindingHeld     = "held"
	localReviewBindingApplied  = "applied"
	localReviewBindingRejected = "rejected"
	localReviewBindingStale    = "stale"
	localReviewBindingBlocked  = "blocked"
)

const localReviewSchemaSQL = `
CREATE TABLE IF NOT EXISTS turnloop_local_review_cutover (
	id                   INTEGER PRIMARY KEY CHECK (id = 1),
	cutover_decision_seq INTEGER NOT NULL,
	created_at_ns        INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS turnloop_local_review_bindings (
	decision_id           TEXT NOT NULL,
	action_id             TEXT NOT NULL,
	mater_op_id           TEXT NOT NULL UNIQUE,
	swarm_id              TEXT NOT NULL,
	duty_key              TEXT NOT NULL,
	task_name             TEXT NOT NULL DEFAULT '',
	task_generation       INTEGER NOT NULL DEFAULT 0,
	task_report_hash      TEXT NOT NULL DEFAULT '',
	author_member         TEXT NOT NULL DEFAULT '',
	witness_name          TEXT NOT NULL DEFAULT '',
	witness_conv_id       TEXT NOT NULL DEFAULT '',
	witness_enrollment_ns INTEGER NOT NULL DEFAULT 0,
	policy_version        TEXT NOT NULL DEFAULT '',
	actor_role            TEXT NOT NULL DEFAULT '',
	scope_digest          TEXT NOT NULL DEFAULT '',
	state                 TEXT NOT NULL CHECK (state IN ('admitted', 'sending', 'held', 'applied', 'rejected', 'stale', 'blocked')),
	blocked_reason        TEXT NOT NULL DEFAULT '',
	receipt_ref           TEXT NOT NULL DEFAULT '',
	receipt_digest        TEXT NOT NULL DEFAULT '',
	attempt_count         INTEGER NOT NULL DEFAULT 0,
	created_at_ns         INTEGER NOT NULL,
	updated_at_ns         INTEGER NOT NULL,
	PRIMARY KEY (decision_id, action_id)
);

CREATE INDEX IF NOT EXISTS idx_local_review_duty
	ON turnloop_local_review_bindings(swarm_id, duty_key, state);

CREATE INDEX IF NOT EXISTS idx_local_review_task
	ON turnloop_local_review_bindings(swarm_id, task_name, task_generation, state);

CREATE TABLE IF NOT EXISTS turnloop_local_review_receipts (
	mater_op_id       TEXT PRIMARY KEY,
	decision_id       TEXT NOT NULL,
	action_id         TEXT NOT NULL,
	swarm_id          TEXT NOT NULL,
	task_name         TEXT NOT NULL DEFAULT '',
	task_generation   INTEGER NOT NULL DEFAULT 0,
	witness_name          TEXT NOT NULL DEFAULT '',
	witness_conv_id       TEXT NOT NULL DEFAULT '',
	witness_enrollment_ns INTEGER NOT NULL DEFAULT 0,
	client_message_id     TEXT NOT NULL DEFAULT '',
	status                TEXT NOT NULL,
	reason                TEXT NOT NULL,
	receipt_ref           TEXT NOT NULL DEFAULT '',
	receipt_digest        TEXT NOT NULL,
	recorded_at_ns        INTEGER NOT NULL
);
`

// ResolvedLocalReviewTarget captures the authoritative single-task,
// single-independent-witness resolution computed at plan/claim/mutation time.
type ResolvedLocalReviewTarget struct {
	SwarmID             string   `json:"swarm_id"`
	TaskName            string   `json:"task_name"`
	TaskGeneration      uint64   `json:"task_generation"`
	TaskReportHash      string   `json:"task_report_hash,omitempty"`
	AuthorMember        string   `json:"author_member,omitempty"`
	WitnessName         string   `json:"witness_name"`
	WitnessConvID       string   `json:"witness_conv_id"`
	WitnessEnrollmentNs int64    `json:"witness_enrollment_ns,omitempty"`
	RequiredWitnesses   []string `json:"required_witnesses,omitempty"`
	Independent         bool     `json:"independent"`
	PendingReviewCount  int      `json:"pending_review_count"`
	Reason              string   `json:"reason,omitempty"`
}

// LocalReviewTargetResolver resolves authoritative local review targets from
// live host state without widening or touching legacy turnloop_actions state.
type LocalReviewTargetResolver interface {
	ResolveLocalReviewTarget(ctx context.Context, swarmID string, action contract.Action) (ResolvedLocalReviewTarget, error)
}

// LocalReviewReceiptVerifier verifies a supplied terminal receipt against an
// independent receiver-owned durable confirmation before settlement.
// Implementations must return (true, nil) only when the receiver's durable
// terminal proof exists and matches the full immutable identity,
// client_message_id, status, reason, receipt_ref, and receipt_digest of rc and
// binding; (false, nil) when no terminal receiver proof exists yet;
// (false, ErrReceiptConflict) on disagreement/tampering; or (false, err) when
// receiver lookup is unavailable.
type LocalReviewReceiptVerifier interface {
	VerifyLocalReviewReceipt(ctx context.Context, binding LocalReviewBinding, rc LocalReviewReceipt) (bool, error)
}

// LocalReviewConfig configures opt-in N04 candidate local verification.
// Nil or Enabled=false preserves legacy execution on all scopes.
type LocalReviewConfig struct {
	Enabled              bool
	AllowedSwarmIDs      []string
	AllowNewLocal        bool
	AdmitZeroReviewTurns bool
	DurableDedup         bool
	AdmitScope           func(ctx context.Context, swarmID string, ev contract.TurnEvent, snap contract.DecisionSnapshot) (bool, string, error)
	TargetResolver       LocalReviewTargetResolver
	ReceiptVerifier      LocalReviewReceiptVerifier
	AuthorizeGate        func(ctx context.Context, swarmID string, action contract.Action, snap contract.DecisionSnapshot) error
}

// LocalReviewBinding records the immutable resolved single-review duty bound
// to one committed candidate action.
type LocalReviewBinding struct {
	DecisionID          string    `json:"decision_id"`
	ActionID            string    `json:"action_id"`
	MaterOpID           string    `json:"mater_op_id"`
	SwarmID             string    `json:"swarm_id"`
	DutyKey             string    `json:"duty_key"`
	TaskName            string    `json:"task_name"`
	TaskGeneration      uint64    `json:"task_generation"`
	TaskReportHash      string    `json:"task_report_hash,omitempty"`
	AuthorMember        string    `json:"author_member,omitempty"`
	WitnessName         string    `json:"witness_name"`
	WitnessConvID       string    `json:"witness_conv_id"`
	WitnessEnrollmentNs int64     `json:"witness_enrollment_ns,omitempty"`
	PolicyVersion       string    `json:"policy_version,omitempty"`
	ActorRole           string    `json:"actor_role,omitempty"`
	ScopeDigest         string    `json:"scope_digest,omitempty"`
	State               string    `json:"state"`
	BlockedReason       string    `json:"blocked_reason,omitempty"`
	ReceiptRef          string    `json:"receipt_ref,omitempty"`
	ReceiptDigest       string    `json:"receipt_digest,omitempty"`
	AttemptCount        int       `json:"attempt_count"`
	CreatedAtUTC        time.Time `json:"created_at_utc"`
	UpdatedAtUTC        time.Time `json:"updated_at_utc"`
}

// LocalReviewReceipt records a receiver-side verified outcome for one
// mater_op_id and bound local review duty.
type LocalReviewReceipt struct {
	MaterOpID           string                     `json:"mater_op_id"`
	DecisionID          string                     `json:"decision_id"`
	ActionID            string                     `json:"action_id"`
	SwarmID             string                     `json:"swarm_id"`
	TaskName            string                     `json:"task_name"`
	TaskGeneration      uint64                     `json:"task_generation"`
	WitnessName         string                     `json:"witness_name"`
	WitnessConvID       string                     `json:"witness_conv_id"`
	WitnessEnrollmentNs int64                      `json:"witness_enrollment_ns,omitempty"`
	ClientMessageID     string                     `json:"client_message_id,omitempty"`
	Status              contract.ActionApplyStatus `json:"status"`
	Reason              contract.ReasonCode        `json:"reason"`
	ReceiptRef          string                     `json:"receipt_ref,omitempty"`
	ReceiptDigest       string                     `json:"receipt_digest"`
	RecordedAtUTC       time.Time                  `json:"recorded_at_utc"`
}

func cloneLocalReviewConfig(src *LocalReviewConfig) *LocalReviewConfig {
	if src == nil {
		return nil
	}
	cp := *src
	cp.AllowedSwarmIDs = slices.Clone(src.AllowedSwarmIDs)
	return &cp
}

func (s *Service) localReviewEnabled() bool {
	return s != nil && s.ownership.LocalReview != nil && s.ownership.LocalReview.Enabled
}

// isN04LocalReviewMode returns true when the service is configured with an
// explicit N04 LocalReview overlay (either active opt-in or RollbackDrainOnly)
// while keeping OwnerPathLegacy as the base owner, excluding pure N03
// OwnerPathCandidate services that do not write local-review bindings.
func (s *Service) isN04LocalReviewMode() bool {
	return s != nil && s.ownership.LocalReview != nil && s.ownership.OwnerPath == OwnerPathLegacy
}

func isCandidateDecisionStatus(st DecisionStatus) bool {
	return st == DecisionCandidateCommitted || st == DecisionCandidateStalePendingRebase
}

func actionVerificationTaskNames(act contract.Action) []string {
	var out []string
	if subj := strings.TrimSpace(act.Subject.TaskName); subj != "" {
		out = append(out, subj)
	}
	for _, tn := range act.Params.ReviewTaskNames {
		if clean := strings.TrimSpace(tn); clean != "" && !slices.Contains(out, clean) {
			out = append(out, clean)
		}
	}
	return out
}

func (s *Service) localReviewAllowsSwarm(swarmID string) bool {
	lr := s.ownership.LocalReview
	if lr == nil || !lr.Enabled {
		return false
	}
	if len(lr.AllowedSwarmIDs) > 0 {
		return slices.Contains(lr.AllowedSwarmIDs, swarmID)
	}
	return lr.AllowNewLocal && lr.AdmitScope != nil
}

func resolveActionSingleTaskName(act contract.Action) (string, error) {
	subj := strings.TrimSpace(act.Subject.TaskName)
	var list []string
	for _, tn := range act.Params.ReviewTaskNames {
		if clean := strings.TrimSpace(tn); clean != "" {
			list = append(list, clean)
		}
	}
	if len(list) > 1 {
		return "", fmt.Errorf("candidate local review forbids multi-task verification (%d tasks)", len(list))
	}
	if len(list) == 1 && subj != "" && list[0] != subj {
		return "", fmt.Errorf("candidate local review subject task %q disagrees with review_task_names %q", subj, list[0])
	}
	if len(list) == 1 {
		return list[0], nil
	}
	if subj != "" {
		return subj, nil
	}
	return "", errors.New("candidate local review requires exactly one resolved task")
}

func isLocalReviewIntakeSupported(ev contract.TurnEvent, snap contract.DecisionSnapshot, zeroTurnsOK bool) bool {
	if len(snap.Frontier.ReadyTasks) > 0 || len(snap.Frontier.SplitCandidates) > 0 || snap.Frontier.PendingLaunches > 0 {
		return false
	}
	if len(snap.Frontier.EligibleReviews) > 1 {
		return false
	}
	if len(snap.Frontier.EligibleReviews) == 1 {
		rv := snap.Frontier.EligibleReviews[0]
		if rv.RequiredWitness != 1 || rv.ActiveWitness != 0 {
			return false
		}
		return true
	}
	if zeroTurnsOK {
		return true
	}
	return false
}

// resolveLocalReviewIntakeLocked checks existing assignment first (preserving
// N03 immutability), and on new triggers in opted-in local review scopes
// decides BEFORE intake whether the trigger enters OwnerPathCandidate or stays
// on OwnerPathLegacy cleanly. It returns any pre-read live state so
// evaluateCommitAndDispatchLocked avoids redundant StateProvider reads.
func (s *Service) resolveLocalReviewIntakeLocked(ctx context.Context, ev contract.TurnEvent) (ExecutionAssignment, *LiveSwarmState, error) {
	if existing, found, err := s.outbox.LookupExecutionAssignment(ctx, ev.SwarmID, ev.Source, ev.EventID); err != nil {
		return ExecutionAssignment{}, nil, err
	} else if found {
		reqDigest, dErr := ComputeTriggerRequestDigest(ev)
		if dErr != nil {
			return ExecutionAssignment{}, nil, dErr
		}
		if existing.RequestDigest != reqDigest {
			committedRec, obsFound, oErr := s.outbox.LookupTurnObservation(ctx, ev.Source, ev.EventID)
			if oErr != nil {
				return ExecutionAssignment{}, nil, oErr
			}
			matched := false
			if obsFound && committedRec.Event.SwarmID == ev.SwarmID && ev.Cogito != nil && committedRec.Event.Cogito != nil {
				base := committedRec.Event
				base.Cogito = nil
				baseDigest, bErr := ComputeTriggerRequestDigest(base)
				if bErr != nil {
					return ExecutionAssignment{}, nil, bErr
				}
				committedDigest, cErr := ComputeTriggerRequestDigest(committedRec.Event)
				if cErr != nil {
					return ExecutionAssignment{}, nil, cErr
				}
				matched = baseDigest == existing.RequestDigest && committedDigest == reqDigest
			}
			if !matched {
				return ExecutionAssignment{}, nil, fmt.Errorf("%w: duplicate trigger %s/%s changed request digest", ErrAssignmentConflict, ev.Source, ev.EventID)
			}
		}
		return existing, nil, nil
	}

	if !s.localReviewEnabled() || s.ownership.CandidateDrainOnly {
		assign, err := s.resolveTriggerAssignmentLocked(ctx, ev, "")
		return assign, nil, err
	}

	// Default new trigger path to legacy unless all opt-in single-review
	// pre-intake admission criteria pass cleanly.
	ownerPath := OwnerPathLegacy
	var preRead *LiveSwarmState

	if s.localReviewAllowsSwarm(ev.SwarmID) {
		eligible, _, err := s.outbox.isSwarmEligibleForNewLocalReview(ctx, ev.SwarmID)
		if err != nil {
			return ExecutionAssignment{}, nil, err
		}
		if eligible {
			liveState, err := s.state.ReadSwarmState(ctx, ev.SwarmID)
			if err != nil {
				return ExecutionAssignment{}, nil, err
			}
			preRead = &liveState
			previewSnap, err := s.buildSnapshotLocked(ev, ev.EventID, 0, liveState)
			if err != nil {
				return ExecutionAssignment{}, nil, err
			}
			admit := true
			if s.ownership.LocalReview.AdmitScope != nil {
				ok, _, aErr := s.ownership.LocalReview.AdmitScope(ctx, ev.SwarmID, ev, previewSnap)
				if aErr != nil {
					return ExecutionAssignment{}, nil, aErr
				}
				admit = ok
			}
			if admit && isLocalReviewIntakeSupported(ev, previewSnap, s.ownership.LocalReview.AdmitZeroReviewTurns) {
				ownerPath = OwnerPathCandidate
			}
		}
	}

	reqDigest, err := ComputeTriggerRequestDigest(ev)
	if err != nil {
		return ExecutionAssignment{}, nil, err
	}
	req := ExecutionAssignment{
		SwarmID:        ev.SwarmID,
		TriggerSource:  ev.Source,
		TriggerEventID: ev.EventID,
		RequestDigest:  reqDigest,
		GraphPin:       s.ownership.GraphPin,
		ProfilePin:     s.ownership.ProfilePin,
		OwnerPath:      ownerPath,
		OwnerEpoch:     s.ownership.OwnerEpoch,
		CreatedAtUTC:   s.nowUTC(ev.ObservedAt),
	}
	assigned, _, err := s.outbox.EnsureExecutionAssignment(ctx, req)
	return assigned, preRead, err
}

func (s *Service) validateCandidateLocalReviewBatchLocked(
	ctx context.Context,
	decID string,
	swarmID string,
	snap contract.DecisionSnapshot,
	ordered []contract.Action,
	nowUTC time.Time,
) (*LocalReviewBinding, error) {
	if len(ordered) == 0 {
		return nil, nil
	}
	if len(ordered) > 1 {
		return nil, fmt.Errorf("candidate local review permits at most 1 verification action, got %d", len(ordered))
	}
	act := ordered[0]
	if act.Kind != contract.ActionStartVerification {
		return nil, fmt.Errorf("candidate local review rejects non-verification action kind %q", act.Kind)
	}
	if act.Dimension != contract.DimVerification {
		return nil, fmt.Errorf("candidate local review rejects non-verification dimension %q", act.Dimension)
	}
	lr := s.ownership.LocalReview
	if act.Params.DeltaSlots > 0 || act.Params.TargetSlots > 0 {
		return nil, fmt.Errorf("candidate local review forbids resizing slots (delta=%d target=%d)",
			act.Params.DeltaSlots, act.Params.TargetSlots)
	}
	if act.Params.SpawnBatchCount < 0 || act.Params.SpawnBatchCount > 1 ||
		act.Params.ReuseIdleCount < 0 || act.Params.ReuseIdleCount > 1 ||
		act.Params.SpawnBatchCount+act.Params.ReuseIdleCount > 1 {
		return nil, fmt.Errorf("candidate local review permits at most 1 verification slot (spawn=%d reuse=%d)",
			act.Params.SpawnBatchCount, act.Params.ReuseIdleCount)
	}
	if act.Params.SpawnBatchCount > 0 && (lr == nil || lr.TargetResolver == nil) {
		return nil, fmt.Errorf("candidate local review forbids spawning without resolved enrolled witness (spawn=%d)",
			act.Params.SpawnBatchCount)
	}
	if len(act.Params.AssignTaskNames) > 0 || act.Params.Split != nil || act.Params.Merge != nil || act.Params.Speculation != nil {
		return nil, errors.New("candidate local review forbids assign/split/merge/speculation effects")
	}
	taskName, err := resolveActionSingleTaskName(act)
	if err != nil {
		return nil, err
	}

	var matchedReview *contract.EligibleReviewView
	for i := range snap.Frontier.EligibleReviews {
		rv := &snap.Frontier.EligibleReviews[i]
		if rv.TaskName == taskName {
			matchedReview = rv
			break
		}
	}
	if len(snap.Frontier.EligibleReviews) > 0 {
		if matchedReview == nil {
			return nil, fmt.Errorf("candidate local review target %q absent from eligible review frontier", taskName)
		}
		if matchedReview.RequiredWitness != 1 || matchedReview.ActiveWitness != 0 {
			return nil, fmt.Errorf("candidate local review target %q must have 1 required and 0 active witnesses (got %d/%d)",
				taskName, matchedReview.RequiredWitness, matchedReview.ActiveWitness)
		}
	}

	if lr != nil && lr.TargetResolver != nil {
		resolved, err := lr.TargetResolver.ResolveLocalReviewTarget(ctx, swarmID, act)
		if err != nil {
			return nil, err
		}
		if resolved.TaskName != taskName {
			return nil, fmt.Errorf("resolved task %q does not match planned task %q", resolved.TaskName, taskName)
		}
		if len(resolved.RequiredWitnesses) != 1 || strings.TrimSpace(resolved.WitnessName) == "" || resolved.RequiredWitnesses[0] != resolved.WitnessName {
			return nil, fmt.Errorf("resolved task %q must have single assigned witness (got %v / %q)", taskName, resolved.RequiredWitnesses, resolved.WitnessName)
		}
		if !resolved.Independent {
			return nil, fmt.Errorf("resolved witness %q is not independent for %q (%s)", resolved.WitnessName, taskName, resolved.Reason)
		}
		if strings.TrimSpace(resolved.WitnessConvID) == "" {
			return nil, fmt.Errorf("resolved witness %q has empty conversation id", resolved.WitnessName)
		}
		if resolved.WitnessEnrollmentNs <= 0 {
			return nil, fmt.Errorf("resolved witness %q has invalid enrollment timestamp", resolved.WitnessName)
		}
		taskGen := resolved.TaskGeneration
		if taskGen == 0 {
			taskGen = snap.TaskGenerations[taskName]
		}
		if conf, hasConf, cErr := s.outbox.HasOpenLocalReviewDuty(ctx, swarmID, taskName, taskGen, decID, act.ActionID); cErr != nil {
			return nil, cErr
		} else if hasConf {
			return nil, fmt.Errorf("%w: open candidate duty %s (%s) already owns %s/%s gen=%d",
				ErrDutyLockedByPendingOp, conf.MaterOpID, conf.State, swarmID, taskName, taskGen)
		}
		return &LocalReviewBinding{
			DecisionID:          decID,
			ActionID:            act.ActionID,
			MaterOpID:           DeriveMaterOperationID(swarmID, decID, act.ActionID),
			SwarmID:             swarmID,
			DutyKey:             deriveLocalReviewDutyKey(swarmID, taskName, taskGen, resolved.WitnessName),
			TaskName:            taskName,
			TaskGeneration:      taskGen,
			TaskReportHash:      resolved.TaskReportHash,
			AuthorMember:        resolved.AuthorMember,
			WitnessName:         resolved.WitnessName,
			WitnessConvID:       resolved.WitnessConvID,
			WitnessEnrollmentNs: resolved.WitnessEnrollmentNs,
			PolicyVersion:       snap.PolicyVersion,
			ActorRole:           string(s.actorRole),
			ScopeDigest:         computeLocalReviewScopeDigest(swarmID, taskName, taskGen, resolved.WitnessName, resolved.WitnessConvID),
			State:               localReviewBindingAdmitted,
			CreatedAtUTC:        nowUTC,
			UpdatedAtUTC:        nowUTC,
		}, nil
	}

	taskGen := snap.TaskGenerations[taskName]
	author := ""
	if matchedReview != nil {
		author = matchedReview.AuthorMember
		if taskGen == 0 {
			taskGen = matchedReview.Generation
		}
	}
	witness := strings.TrimSpace(act.Subject.MemberName)
	if conf, hasConf, cErr := s.outbox.HasOpenLocalReviewDuty(ctx, swarmID, taskName, taskGen, decID, act.ActionID); cErr != nil {
		return nil, cErr
	} else if hasConf {
		return nil, fmt.Errorf("%w: open candidate duty %s (%s) already owns %s/%s gen=%d",
			ErrDutyLockedByPendingOp, conf.MaterOpID, conf.State, swarmID, taskName, taskGen)
	}
	return &LocalReviewBinding{
		DecisionID:     decID,
		ActionID:       act.ActionID,
		MaterOpID:      DeriveMaterOperationID(swarmID, decID, act.ActionID),
		SwarmID:        swarmID,
		DutyKey:        deriveLocalReviewDutyKey(swarmID, taskName, taskGen, witness),
		TaskName:       taskName,
		TaskGeneration: taskGen,
		AuthorMember:   author,
		WitnessName:    witness,
		PolicyVersion:  snap.PolicyVersion,
		ActorRole:      string(s.actorRole),
		ScopeDigest:    computeLocalReviewScopeDigest(swarmID, taskName, taskGen, witness, ""),
		State:          localReviewBindingAdmitted,
		CreatedAtUTC:   nowUTC,
		UpdatedAtUTC:   nowUTC,
	}, nil
}

func (s *Service) commitBlockedCandidateDecisionLocked(
	ctx context.Context,
	ev contract.TurnEvent,
	dbTriggerID string,
	snap contract.DecisionSnapshot,
	batch contract.DecisionBatch,
	ordered []contract.Action,
	rebaseCount int,
	rebasedFromID string,
	assign *ExecutionAssignment,
	nowUTC time.Time,
	blockErr error,
) (TurnCycleResult, error) {
	if assign != nil {
		cp := *assign
		cp.TriggerEventID = dbTriggerID
		if rebaseCount > 0 {
			cp.LogicalParentEventID = baseTriggerEventID(ev.EventID)
		}
		cp.OwnerPath = OwnerPathCandidate
		cp.CreatedAtUTC = nowUTC
		assign = &cp
	}
	blockedBindings := make([]LocalReviewBinding, 0, max(1, len(ordered)))
	for _, act := range ordered {
		tn, _ := resolveActionSingleTaskName(act)
		gen := snap.TaskGenerations[tn]
		blockedBindings = append(blockedBindings, LocalReviewBinding{
			DecisionID:     batch.DecisionID,
			ActionID:       act.ActionID,
			MaterOpID:      DeriveMaterOperationID(snap.SwarmID, batch.DecisionID, act.ActionID),
			SwarmID:        snap.SwarmID,
			DutyKey:        deriveLocalReviewDutyKey(snap.SwarmID, tn, gen, strings.TrimSpace(act.Subject.MemberName)),
			TaskName:       tn,
			TaskGeneration: gen,
			WitnessName:    strings.TrimSpace(act.Subject.MemberName),
			PolicyVersion:  snap.PolicyVersion,
			ActorRole:      string(s.actorRole),
			ScopeDigest:    computeLocalReviewScopeDigest(snap.SwarmID, tn, gen, act.Subject.MemberName, "blocked:"+act.ActionID),
			State:          localReviewBindingBlocked,
			BlockedReason:  blockErr.Error(),
			CreatedAtUTC:   nowUTC,
			UpdatedAtUTC:   nowUTC,
		})
	}
	if len(ordered) == 0 {
		// Defensive anchor when unexpected batch had 0 actions.
		blockedBindings = append(blockedBindings, LocalReviewBinding{
			DecisionID:    batch.DecisionID,
			ActionID:      "blocked-batch",
			MaterOpID:     DeriveMaterOperationID(snap.SwarmID, batch.DecisionID, "blocked-batch"),
			SwarmID:       snap.SwarmID,
			DutyKey:       deriveLocalReviewDutyKey(snap.SwarmID, batch.DecisionID, 0, ""),
			ScopeDigest:   computeLocalReviewScopeDigest(snap.SwarmID, batch.DecisionID, 0, "", "blocked"),
			State:         localReviewBindingBlocked,
			BlockedReason: blockErr.Error(),
			CreatedAtUTC:  nowUTC,
			UpdatedAtUTC:  nowUTC,
		})
	}
	committed, _, err := s.outbox.commitDecisionAndOutboxWithBindings(
		ctx, ev.Source, dbTriggerID, snap, batch, ordered, rebaseCount, rebasedFromID, assign, blockedBindings, nowUTC,
	)
	if err != nil {
		return TurnCycleResult{}, err
	}
	_ = s.evidence.RecordDecision(ctx, committed.Snapshot, committed.Batch)
	blockedResults := make([]contract.ActionResult, 0, len(ordered))
	for _, act := range ordered {
		blockedResults = append(blockedResults, contract.ActionResult{
			DecisionID: committed.DecisionID,
			ActionID:   act.ActionID,
			Status:     contract.ApplyRejected,
			Reason:     contract.ReasonAuthorityExceeded,
			ReceiptRef: "blocked:" + sanitizeReasonRef(blockErr.Error()),
			RecordedAt: nowUTC,
		})
	}
	return TurnCycleResult{
		SwarmID:        committed.SwarmID,
		TriggerEventID: baseTriggerEventID(committed.TriggerEventID),
		TriggerPhase:   committed.Snapshot.TriggerPhase,
		NonTurnTrigger: ev.Phase.IsNonTurnTrigger(),
		RebaseCount:    committed.RebaseCount,
		DecisionStatus: committed.Status,
		Snapshot:       committed.Snapshot,
		Batch:          committed.Batch,
		ActionResults:  blockedResults,
		PartialFailure: true,
		RebasedFromID:  rebasedFromID,
	}, fmt.Errorf("%w: %v", ErrCandidateDutyBlocked, blockErr)
}

// verifyLocalReviewBindingLiveLocked re-checks the admitted single-task and
// single-witness binding against live state BEFORE ClaimActionForDispatch.
func (s *Service) verifyLocalReviewBindingLiveLocked(
	ctx context.Context,
	dec CommittedDecision,
	action contract.Action,
	live contract.LiveRevisionState,
	preSend bool,
) (LocalReviewBinding, bool, *contract.ActionResult, error) {
	b, hasB, err := s.outbox.LoadLocalReviewBinding(ctx, dec.DecisionID, action.ActionID)
	if err != nil {
		return LocalReviewBinding{}, false, nil, err
	}
	if !hasB {
		if s.isN04LocalReviewMode() && isCandidateDecisionStatus(dec.Status) {
			return LocalReviewBinding{}, false, nil, fmt.Errorf("%w: candidate action %s/%s missing durable local review binding",
				ErrMalformedCandidateState, dec.DecisionID, action.ActionID)
		}
		// Check rollback / overlapping-duty lock even on non-bound StartVerification,
		// covering single-task, multi-task, and empty-list wildcard actions.
		if action.Kind == contract.ActionStartVerification {
			tasks := actionVerificationTaskNames(action)
			if len(tasks) == 0 {
				open, lErr := s.outbox.ListOpenLocalReviewDuties(ctx, dec.SwarmID, dec.DecisionID, action.ActionID)
				if lErr != nil {
					return LocalReviewBinding{}, false, nil, lErr
				}
				if len(open) > 0 {
					conf := open[0]
					res := contract.ActionResult{
						DecisionID: dec.DecisionID,
						ActionID:   action.ActionID,
						Status:     contract.ApplyRejected,
						Reason:     contract.ReasonRequestConflict,
						ReceiptRef: "duty-locked:" + conf.MaterOpID,
						RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
					}
					return LocalReviewBinding{}, false, &res, fmt.Errorf("%w: open candidate duty %s (%s) blocks wildcard verification", ErrDutyLockedByPendingOp, conf.MaterOpID, conf.State)
				}
			} else {
				for _, tn := range tasks {
					gen := live.TaskGenerations[tn]
					if gen == 0 {
						gen = dec.Snapshot.TaskGenerations[tn]
					}
					conf, hasConf, cErr := s.outbox.HasOpenLocalReviewDuty(ctx, dec.SwarmID, tn, gen, dec.DecisionID, action.ActionID)
					if cErr != nil {
						return LocalReviewBinding{}, false, nil, cErr
					}
					if hasConf {
						res := contract.ActionResult{
							DecisionID: dec.DecisionID,
							ActionID:   action.ActionID,
							Status:     contract.ApplyRejected,
							Reason:     contract.ReasonRequestConflict,
							ReceiptRef: "duty-locked:" + conf.MaterOpID,
							RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
						}
						return LocalReviewBinding{}, false, &res, fmt.Errorf("%w: open candidate duty %s (%s) locks %s", ErrDutyLockedByPendingOp, conf.MaterOpID, conf.State, tn)
					}
				}
			}
		}
		return LocalReviewBinding{}, false, nil, nil
	}

	if b.State == localReviewBindingBlocked {
		res := contract.ActionResult{
			DecisionID: dec.DecisionID,
			ActionID:   action.ActionID,
			Status:     contract.ApplyRejected,
			Reason:     contract.ReasonAuthorityExceeded,
			ReceiptRef: "blocked:" + sanitizeReasonRef(b.BlockedReason),
			RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
		}
		return b, true, &res, fmt.Errorf("%w: %s", ErrCandidateDutyBlocked, b.BlockedReason)
	}
	if preSend && b.State == localReviewBindingHeld {
		res := contract.ActionResult{
			DecisionID: dec.DecisionID,
			ActionID:   action.ActionID,
			Status:     contract.ApplyUnknown,
			Reason:     contract.ReasonQuarantined,
			ReceiptRef: "held:" + sanitizeReasonRef(b.BlockedReason),
			RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
		}
		return b, true, &res, fmt.Errorf("%w: pre-send duty %s held: %s", ErrReceiptConflict, b.MaterOpID, b.BlockedReason)
	}

	// Refuse overlapping open duties on the same (swarm, task, gen).
	if conf, hasConf, cErr := s.outbox.HasOpenLocalReviewDuty(ctx, b.SwarmID, b.TaskName, b.TaskGeneration, b.DecisionID, b.ActionID); cErr != nil {
		return b, true, nil, cErr
	} else if hasConf {
		res := contract.ActionResult{
			DecisionID: dec.DecisionID,
			ActionID:   action.ActionID,
			Status:     contract.ApplyRejected,
			Reason:     contract.ReasonRequestConflict,
			ReceiptRef: "duty-locked:" + conf.MaterOpID,
			RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
		}
		return b, true, &res, fmt.Errorf("%w: open duty %s", ErrDutyLockedByPendingOp, conf.MaterOpID)
	}

	if b.TaskName != "" && b.TaskGeneration > 0 {
		if curGen, ok := live.TaskGenerations[b.TaskName]; ok && curGen != b.TaskGeneration {
			res := contract.ActionResult{
				DecisionID: dec.DecisionID,
				ActionID:   action.ActionID,
				Status:     contract.ApplyStale,
				Reason:     contract.ReasonStaleLeaseGeneration,
				ReceiptRef: fmt.Sprintf("stale-gen:%d!=%d", curGen, b.TaskGeneration),
				RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
			}
			return b, true, &res, nil
		}
		if live.ActiveLeases[b.TaskName] {
			res := contract.ActionResult{
				DecisionID: dec.DecisionID,
				ActionID:   action.ActionID,
				Status:     contract.ApplyStale,
				Reason:     contract.ReasonStaleAuthority,
				ReceiptRef: "active-lease-running:" + b.TaskName,
				RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
			}
			return b, true, &res, nil
		}
	}

	if lr := s.ownership.LocalReview; lr != nil && lr.TargetResolver != nil {
		resolved, err := lr.TargetResolver.ResolveLocalReviewTarget(ctx, dec.SwarmID, action)
		if err != nil {
			res := contract.ActionResult{
				DecisionID: dec.DecisionID,
				ActionID:   action.ActionID,
				Status:     contract.ApplyRejected,
				Reason:     contract.ReasonAuthorityExceeded,
				ReceiptRef: "resolve-failed:" + sanitizeReasonRef(err.Error()),
				RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
			}
			return b, true, &res, nil
		}
		if resolved.TaskName != b.TaskName || (b.TaskGeneration > 0 && resolved.TaskGeneration != b.TaskGeneration) {
			res := contract.ActionResult{
				DecisionID: dec.DecisionID,
				ActionID:   action.ActionID,
				Status:     contract.ApplyStale,
				Reason:     contract.ReasonStaleLeaseGeneration,
				ReceiptRef: "resolved-task-changed",
				RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
			}
			return b, true, &res, nil
		}
		if len(resolved.RequiredWitnesses) != 1 || resolved.RequiredWitnesses[0] != b.WitnessName || resolved.WitnessName != b.WitnessName ||
			(b.WitnessConvID != "" && resolved.WitnessConvID != b.WitnessConvID) ||
			(b.WitnessEnrollmentNs > 0 && resolved.WitnessEnrollmentNs != 0 && resolved.WitnessEnrollmentNs != b.WitnessEnrollmentNs) ||
			!resolved.Independent {
			res := contract.ActionResult{
				DecisionID: dec.DecisionID,
				ActionID:   action.ActionID,
				Status:     contract.ApplyRejected,
				Reason:     contract.ReasonAuthorityExceeded,
				ReceiptRef: "binding-mismatch-or-expanded",
				RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
			}
			return b, true, &res, nil
		}
	}

	return b, true, nil, nil
}

func (s *Service) reconcileLocalReviewLookupLocked(
	ctx context.Context,
	dec CommittedDecision,
	row OutboxActionRecord,
	binding LocalReviewBinding,
	lookedUp contract.ActionResult,
	found bool,
	lookupErr error,
) (contract.ActionResult, bool, error) {
	nowUTC := s.nowUTC(dec.Snapshot.ObservedAt)

	if binding.State == localReviewBindingBlocked {
		res := contract.ActionResult{
			DecisionID: dec.DecisionID,
			ActionID:   row.ActionID,
			Status:     contract.ApplyRejected,
			Reason:     contract.ReasonAuthorityExceeded,
			ReceiptRef: "blocked:" + sanitizeReasonRef(binding.BlockedReason),
			RecordedAt: nowUTC,
		}
		return res, true, fmt.Errorf("%w: %s", ErrCandidateDutyBlocked, binding.BlockedReason)
	}

	durableDedup := s.ownership.LocalReview != nil && s.ownership.LocalReview.DurableDedup
	gateCurrent := !s.ownership.CandidateDrainOnly
	if gateCurrent {
		liveRevs, revErr := s.state.ReadLiveRevisions(ctx, dec.SwarmID)
		if revErr != nil {
			gateCurrent = false
		} else if authErr := s.authorizeActionLocked(ctx, dec.SwarmID, dec.Snapshot, row.Action, liveRevs); authErr != nil {
			gateCurrent = false
		} else if preErr := contract.CheckActionPreconditions(row.Action, liveRevs); preErr != nil {
			gateCurrent = false
		} else if _, _, blkRes, _ := s.verifyLocalReviewBindingLiveLocked(ctx, dec, row.Action, liveRevs, false); blkRes != nil {
			gateCurrent = false
		}
	}

	lookup := MapLookupToMaterEffect(lookedUp, found, lookupErr)
	effectiveReplay := effect.Replay{
		GateCurrent:          gateCurrent,
		DurableDeduplication: durableDedup,
	}
	if lookup == effect.Uncertain {
		// An unconfirmed/unavailable lookup never proves receiver absence and
		// cannot mint a lease-bound ReceiverAbsenceProof for dispatch reclaim.
		effectiveReplay.DurableDeduplication = false
	}

	disp := effect.Recover(lookup, effectiveReplay)
	if disp == effect.RetrySame && (!durableDedup || lookup != effect.ProvenAbsent) {
		disp = effect.Hold
	}

	switch disp {
	case effect.RetrySame:
		return contract.ActionResult{}, false, nil

	case effect.RecordApplied, effect.RecordRejected:
		norm := normalizeActionResult(dec.DecisionID, row.ActionID, lookedUp, nowUTC)
		rc := LocalReviewReceipt{
			MaterOpID:           binding.MaterOpID,
			DecisionID:          dec.DecisionID,
			ActionID:            row.ActionID,
			SwarmID:             dec.SwarmID,
			TaskName:            binding.TaskName,
			TaskGeneration:      binding.TaskGeneration,
			WitnessName:         binding.WitnessName,
			WitnessConvID:       binding.WitnessConvID,
			WitnessEnrollmentNs: binding.WitnessEnrollmentNs,
			ClientMessageID:     ExpectedLocalReviewClientMessageID(binding.MaterOpID),
			Status:              norm.Status,
			Reason:              norm.Reason,
			ReceiptRef:          norm.ReceiptRef,
			RecordedAtUTC:       norm.RecordedAt,
		}
		rc.ReceiptDigest = ComputeLocalReviewReceiptDigest(rc)
		if s.ownership.LocalReview == nil || s.ownership.LocalReview.ReceiptVerifier == nil {
			holdRes := contract.ActionResult{
				DecisionID: dec.DecisionID,
				ActionID:   row.ActionID,
				Status:     contract.ApplyUnknown,
				Reason:     contract.ReasonOwnerUnavailable,
				ReceiptRef: "held:receipt-verifier-unconfigured",
				RecordedAt: nowUTC,
			}
			if pErr := s.persistAndRecordActionResultLocked(ctx, dec, row.Action, holdRes); pErr != nil {
				return contract.ActionResult{}, false, pErr
			}
			return holdRes, true, nil
		}
		verified, vErr := s.ownership.LocalReview.ReceiptVerifier.VerifyLocalReviewReceipt(ctx, binding, rc)
		if vErr != nil {
			if errors.Is(vErr, ErrReceiptConflict) {
				_ = s.outbox.holdUnresolvedLocalReview(ctx, binding.MaterOpID, vErr.Error(), nowUTC, false)
				holdRes := contract.ActionResult{
					DecisionID: dec.DecisionID,
					ActionID:   row.ActionID,
					Status:     contract.ApplyUnknown,
					Reason:     contract.ReasonQuarantined,
					ReceiptRef: "quarantined:" + sanitizeReasonRef(vErr.Error()),
					RecordedAt: nowUTC,
				}
				return holdRes, true, vErr
			}
			holdRes := contract.ActionResult{
				DecisionID: dec.DecisionID,
				ActionID:   row.ActionID,
				Status:     contract.ApplyUnknown,
				Reason:     contract.ReasonOwnerUnavailable,
				ReceiptRef: "held:lookup-unavailable",
				RecordedAt: nowUTC,
			}
			if pErr := s.persistAndRecordActionResultLocked(ctx, dec, row.Action, holdRes); pErr != nil {
				return contract.ActionResult{}, false, pErr
			}
			return holdRes, true, nil
		}
		if !verified {
			holdRes := contract.ActionResult{
				DecisionID: dec.DecisionID,
				ActionID:   row.ActionID,
				Status:     contract.ApplyUnknown,
				Reason:     contract.ReasonUnknownResult,
				ReceiptRef: "held:awaiting-receiver-proof",
				RecordedAt: nowUTC,
			}
			if pErr := s.persistAndRecordActionResultLocked(ctx, dec, row.Action, holdRes); pErr != nil {
				return contract.ActionResult{}, false, pErr
			}
			return holdRes, true, nil
		}
		settled, sErr := s.outbox.settleVerifiedLocalReviewReceipt(ctx, rc)
		if sErr != nil {
			if errors.Is(sErr, ErrReceiptConflict) {
				holdRes := contract.ActionResult{
					DecisionID: dec.DecisionID,
					ActionID:   row.ActionID,
					Status:     contract.ApplyUnknown,
					Reason:     contract.ReasonQuarantined,
					ReceiptRef: "quarantined:" + sanitizeReasonRef(sErr.Error()),
					RecordedAt: nowUTC,
				}
				return holdRes, true, sErr
			}
			return contract.ActionResult{}, false, sErr
		}
		if settled {
			_ = s.index.ReconcileActionResult(dec.SwarmID, norm)
			s.recordWakeOutcomeInIndex(dec, row.Action, norm)
			_ = s.evidence.RecordActionResult(ctx, norm)
		}
		return norm, true, nil

	case effect.Observe:
		norm := normalizeActionResult(dec.DecisionID, row.ActionID, lookedUp, nowUTC)
		norm.Status = contract.ApplyPending
		if pErr := s.persistAndRecordActionResultLocked(ctx, dec, row.Action, norm); pErr != nil {
			return contract.ActionResult{}, false, pErr
		}
		return norm, true, nil

	default: // effect.Hold: remain OPEN in OutboxCandidateSending + MappingHeld (never OutboxUnknown).
		holdReason := contract.ReasonUnknownResult
		receiptRef := "held:uncertain-lookup"
		if lookupErr != nil {
			holdReason = contract.ReasonOwnerUnavailable
			receiptRef = "held:lookup-unavailable"
		} else if lookup == effect.ProvenAbsent && !gateCurrent {
			holdReason = contract.ReasonSponsorRevoked
			receiptRef = "held:absent-gate-closed"
		} else if lookup == effect.ProvenAbsent && !durableDedup {
			receiptRef = "held:no-durable-dedup"
		}
		holdRes := contract.ActionResult{
			DecisionID: dec.DecisionID,
			ActionID:   row.ActionID,
			Status:     contract.ApplyUnknown,
			Reason:     holdReason,
			ReceiptRef: receiptRef,
			RecordedAt: nowUTC,
		}
		if pErr := s.persistAndRecordActionResultLocked(ctx, dec, row.Action, holdRes); pErr != nil {
			return contract.ActionResult{}, false, pErr
		}
		return holdRes, true, nil
	}
}

// SettleVerifiedLocalReviewReceipt settles an open or held local-review
// operation from an out-of-band or late verified receiver receipt under the
// target swarm's writer lock, even if a new authorization gate would now fail.
// It always requires exact full immutable identity, canonical client_message_id,
// matching precomputed receipt_digest, and confirmation from
// LocalReviewConfig.ReceiptVerifier. Conflicting repeats preserve already
// verified terminal accounting untouched and hold unresolved records.
func (s *Service) SettleVerifiedLocalReviewReceipt(ctx context.Context, rc LocalReviewReceipt) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.checkOpen(); err != nil {
		return err
	}
	if strings.TrimSpace(rc.MaterOpID) == "" || rc.MaterOpID != strings.TrimSpace(rc.MaterOpID) {
		return fmt.Errorf("%w: mater_op_id is required", ErrReceiptConflict)
	}
	initial, found, err := s.outbox.loadLocalReviewBindingByMaterOp(ctx, rc.MaterOpID)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: unknown mater_op_id %s", ErrReceiptConflict, rc.MaterOpID)
	}
	unlock := s.lockSwarm(initial.SwarmID)
	defer unlock()
	if err := s.checkOpen(); err != nil {
		return err
	}
	nowUTC := s.nowUTC(rc.RecordedAtUTC)
	if rc.RecordedAtUTC.IsZero() {
		rc.RecordedAtUTC = nowUTC
	}
	b, found, err := s.outbox.loadLocalReviewBindingByMaterOp(ctx, rc.MaterOpID)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("%w: unknown mater_op_id %s", ErrReceiptConflict, rc.MaterOpID)
	}
	if b.State == localReviewBindingBlocked {
		return fmt.Errorf("%w: cannot settle blocked local review duty %s", ErrCandidateDutyBlocked, b.MaterOpID)
	}
	if err := validateLocalReviewReceiptShape(rc); err != nil {
		if hErr := s.outbox.holdUnresolvedLocalReview(ctx, b.MaterOpID, err.Error(), nowUTC, true); hErr != nil {
			return hErr
		}
		return err
	}
	if err := validateLocalReviewBindingIdentity(b); err != nil {
		return err
	}
	if err := validateReceiptMatchesBinding(rc, b); err != nil {
		if hErr := s.outbox.holdUnresolvedLocalReview(ctx, b.MaterOpID, err.Error(), nowUTC, true); hErr != nil {
			return hErr
		}
		return err
	}
	if s.ownership.LocalReview == nil || s.ownership.LocalReview.ReceiptVerifier == nil {
		if hErr := s.outbox.holdUnresolvedLocalReview(ctx, b.MaterOpID, "local review receipt verifier not configured", nowUTC, false); hErr != nil {
			return hErr
		}
		return fmt.Errorf("%w: local review receipt verifier is not configured", ErrReceiptUnverified)
	}
	verified, vErr := s.ownership.LocalReview.ReceiptVerifier.VerifyLocalReviewReceipt(ctx, b, rc)
	if vErr != nil {
		if errors.Is(vErr, ErrReceiptConflict) {
			if hErr := s.outbox.holdUnresolvedLocalReview(ctx, b.MaterOpID, vErr.Error(), nowUTC, true); hErr != nil {
				return hErr
			}
			return vErr
		}
		if hErr := s.outbox.holdUnresolvedLocalReview(ctx, b.MaterOpID, "receiver lookup unavailable", nowUTC, false); hErr != nil {
			return hErr
		}
		return vErr
	}
	if !verified {
		if hErr := s.outbox.holdUnresolvedLocalReview(ctx, b.MaterOpID, "awaiting durable receiver confirmation", nowUTC, false); hErr != nil {
			return hErr
		}
		return fmt.Errorf("%w: receiver has no durable terminal confirmation for %s", ErrReceiptUnverified, b.MaterOpID)
	}
	settled, err := s.outbox.settleVerifiedLocalReviewReceipt(ctx, rc)
	if err != nil {
		return err
	}
	if settled {
		res := contract.ActionResult{
			DecisionID: b.DecisionID,
			ActionID:   b.ActionID,
			Status:     rc.Status,
			Reason:     rc.Reason,
			ReceiptRef: rc.ReceiptRef,
			RecordedAt: rc.RecordedAtUTC,
		}
		_ = s.index.ReconcileActionResult(b.SwarmID, res)
		_ = s.evidence.RecordActionResult(ctx, res)
	}
	return nil
}

// ReconcileLocalReviews drains and reconciles all open candidate local-review
// duties (including held operations waiting on late verified receipts) across
// every swarm without admitting new candidate work.
func (s *Service) ReconcileLocalReviews(ctx context.Context) (RecoverySummary, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.checkOpen(); err != nil {
		return RecoverySummary{}, err
	}
	incomplete, err := s.outbox.LoadIncompleteDecisionsForOwner(ctx, "", OwnerPathCandidate)
	if err != nil {
		return RecoverySummary{}, err
	}
	seen := make(map[string]struct{}, len(incomplete))
	var total RecoverySummary
	for _, dec := range incomplete {
		if _, ok := seen[dec.SwarmID]; ok {
			continue
		}
		seen[dec.SwarmID] = struct{}{}
		unlock := s.lockSwarm(dec.SwarmID)
		sub, rErr := s.reconcileSwarmForOwnerLocked(ctx, dec.SwarmID, OwnerPathCandidate)
		unlock()
		total.DecisionsReconciled += sub.DecisionsReconciled
		total.ActionsReconciledByID += sub.ActionsReconciledByID
		total.ActionsDispatched += sub.ActionsDispatched
		total.ActionsMarkedStale += sub.ActionsMarkedStale
		total.ActionsMarkedUnknown += sub.ActionsMarkedUnknown
		total.ActionsHeld += sub.ActionsHeld
		total.ActionsFailed += sub.ActionsFailed
		total.RebasedDecisions += sub.RebasedDecisions
		total.SwarmsRecovered = append(total.SwarmsRecovered, sub.SwarmsRecovered...)
		if rErr != nil {
			return total, rErr
		}
	}
	return total, nil
}

func mergeRecoverySummary(dst *RecoverySummary, src RecoverySummary) {
	if dst == nil {
		return
	}
	dst.TurnObservationsLoaded += src.TurnObservationsLoaded
	dst.DecisionsRehydrated += src.DecisionsRehydrated
	dst.DecisionsReconciled += src.DecisionsReconciled
	dst.ActionsReconciledByID += src.ActionsReconciledByID
	dst.ActionsDispatched += src.ActionsDispatched
	dst.ActionsMarkedStale += src.ActionsMarkedStale
	dst.ActionsMarkedUnknown += src.ActionsMarkedUnknown
	dst.ActionsHeld += src.ActionsHeld
	dst.ActionsFailed += src.ActionsFailed
	dst.RebasedDecisions += src.RebasedDecisions
	for _, s := range src.SwarmsRecovered {
		if !slices.Contains(dst.SwarmsRecovered, s) {
			dst.SwarmsRecovered = append(dst.SwarmsRecovered, s)
		}
	}
}

func isCandidateRowStatus(st OutboxActionStatus) bool {
	return st == OutboxCandidatePending || st == OutboxCandidateSending
}

func (s *Service) decisionAllBlockedForLocalReview(ctx context.Context, decisionID string, rows []OutboxActionRecord) bool {
	if len(rows) == 0 {
		return false
	}
	for _, r := range rows {
		if r.Status.IsTerminal() {
			return false
		}
		b, hasB, err := s.outbox.LoadLocalReviewBinding(ctx, decisionID, r.ActionID)
		if err != nil || !hasB {
			return false
		}
		if b.State != localReviewBindingBlocked && !(b.State == localReviewBindingHeld && r.Status == OutboxCandidatePending && r.Attempts == 0) {
			return false
		}
	}
	return true
}
