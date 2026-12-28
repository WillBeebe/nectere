package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/effect"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// MapLookupToMaterEffect translates a TurnLoop Actuator.LookupActionResult
// triple into Mater's verified effect.Lookup taxonomy. Unknown or unverified
// states always fail closed to effect.Uncertain.
func MapLookupToMaterEffect(lookedUp contract.ActionResult, found bool, lookupErr error) effect.Lookup {
	if lookupErr != nil {
		return effect.Uncertain
	}
	if !found {
		return effect.ProvenAbsent
	}
	switch lookedUp.Status {
	case contract.ApplyApplied:
		return effect.Applied
	case contract.ApplyRejected, contract.ApplyStale:
		return effect.Rejected
	case contract.ApplyPending:
		return effect.Pending
	case contract.ApplyUnknown:
		return effect.Uncertain
	default:
		return effect.Uncertain
	}
}

// ClassifyTurnLoopRecovery is TurnLoop's pure Mater recovery classifier suitable
// for contracttest.Recovery verification (all 20 R01-R20 combinations).
func ClassifyTurnLoopRecovery(lookup effect.Lookup, replay effect.Replay) effect.Disposition {
	return effect.Recover(lookup, replay)
}

// HostDispositionForLookup computes TurnLoop's native host recovery disposition
// for one Actuator.LookupActionResult observation under replay policy.
func HostDispositionForLookup(lookedUp contract.ActionResult, found bool, lookupErr error, replay effect.Replay) effect.Disposition {
	if lookupErr != nil {
		if replay.GateCurrent && replay.DurableDeduplication {
			return effect.RetrySame
		}
		return effect.Hold
	}
	if !found {
		if replay.GateCurrent {
			return effect.RetrySame
		}
		return effect.Hold
	}
	switch lookedUp.Status {
	case contract.ApplyApplied:
		return effect.RecordApplied
	case contract.ApplyRejected, contract.ApplyStale:
		return effect.RecordRejected
	case contract.ApplyPending:
		return effect.Observe
	case contract.ApplyUnknown:
		if replay.GateCurrent && replay.DurableDeduplication {
			return effect.RetrySame
		}
		return effect.Hold
	default:
		return effect.Hold
	}
}

// CompareTurnLoopLookupParity shadow-compares TurnLoop's native lookup
// disposition against Mater's pure effect.Recover classification.
func CompareTurnLoopLookupParity(lookedUp contract.ActionResult, found bool, lookupErr error, replay effect.Replay, reason string) effect.Comparison {
	hostDisp := HostDispositionForLookup(lookedUp, found, lookupErr, replay)
	materDisp := ClassifyTurnLoopRecovery(MapLookupToMaterEffect(lookedUp, found, lookupErr), replay)
	return effect.Compare(hostDisp, materDisp, reason)
}

// ShadowParityReport summarizes shadow comparisons between TurnLoop and Mater.
type ShadowParityReport struct {
	Total         int
	Matches       int
	Disagreements int
	Comparisons   []effect.Comparison
}

// ShadowParityVerifier records concurrency-safe shadow comparisons using
// mater/effect.Compare without mutating authoritative execution state.
type ShadowParityVerifier struct {
	mu            sync.Mutex
	total         int
	matches       int
	disagreements int
	comparisons   []effect.Comparison
}

// NewShadowParityVerifier returns an empty concurrency-safe parity verifier.
func NewShadowParityVerifier() *ShadowParityVerifier {
	return &ShadowParityVerifier{}
}

// VerifyLookup compares TurnLoop's lookup disposition with effect.Recover and
// records the resulting effect.Comparison.
func (v *ShadowParityVerifier) VerifyLookup(lookedUp contract.ActionResult, found bool, lookupErr error, replay effect.Replay, reason string) effect.Comparison {
	cmp := CompareTurnLoopLookupParity(lookedUp, found, lookupErr, replay, reason)
	v.record(cmp)
	return cmp
}

// VerifyDisposition compares an explicit host disposition against
// effect.Recover(lookup, replay) and records the resulting effect.Comparison.
func (v *ShadowParityVerifier) VerifyDisposition(host effect.Disposition, lookup effect.Lookup, replay effect.Replay, reason string) effect.Comparison {
	cmp := effect.CompareRecovery(host, lookup, replay, reason)
	v.record(cmp)
	return cmp
}

func (v *ShadowParityVerifier) record(cmp effect.Comparison) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.total++
	if cmp.Match {
		v.matches++
	} else {
		v.disagreements++
	}
	v.comparisons = append(v.comparisons, cmp)
}

// Report returns an immutable snapshot of all recorded parity comparisons.
func (v *ShadowParityVerifier) Report() ShadowParityReport {
	v.mu.Lock()
	defer v.mu.Unlock()
	return ShadowParityReport{
		Total:         v.total,
		Matches:       v.matches,
		Disagreements: v.disagreements,
		Comparisons:   slices.Clone(v.comparisons),
	}
}

// reconcileLookupWithMaterLocked routes TurnLoop's ambiguous OutboxDispatched
// recovery decision through mater/effect.Recover. Parity checks stay off the
// execution path: only Mater authorizes a retry after a proven absence.
func (s *Service) reconcileLookupWithMaterLocked(
	ctx context.Context,
	dec CommittedDecision,
	row OutboxActionRecord,
	lookedUp contract.ActionResult,
	found bool,
	lookupErr error,
) (contract.ActionResult, bool, error) {
	if b, hasB, bErr := s.outbox.LoadLocalReviewBinding(ctx, dec.DecisionID, row.ActionID); bErr != nil {
		return contract.ActionResult{}, false, bErr
	} else if hasB {
		return s.reconcileLocalReviewLookupLocked(ctx, dec, row, b, lookedUp, found, lookupErr)
	} else if s.isN04LocalReviewMode() && isCandidateDecisionStatus(dec.Status) {
		return contract.ActionResult{}, false, fmt.Errorf("%w: candidate action %s/%s missing durable local review binding during recovery",
			ErrMalformedCandidateState, dec.DecisionID, row.ActionID)
	}
	// TurnLoop's Actuator contract authoritatively confirms non-execution when
	// found==false && err==nil (and dispatchAndSettleDecisionLocked immediately
	// re-checks live revisions, authority, and preconditions before retry),
	// whereas lookup errors never assume durable receiver-side deduplication.
	replay := effect.Replay{
		GateCurrent:          true,
		DurableDeduplication: false,
	}
	lookup := MapLookupToMaterEffect(lookedUp, found, lookupErr)
	switch effect.Recover(lookup, replay) {
	case effect.RetrySame:
		// Authoritatively proven absent: fall through to live revision,
		// authority, and precondition verification before re-dispatching.
		return contract.ActionResult{}, false, nil

	case effect.RecordApplied, effect.RecordRejected, effect.Observe:
		norm := normalizeActionResult(dec.DecisionID, row.ActionID, lookedUp, s.nowUTC(dec.Snapshot.ObservedAt))
		if pErr := s.persistAndRecordActionResultLocked(ctx, dec, row.Action, norm); pErr != nil {
			return contract.ActionResult{}, false, pErr
		}
		return norm, true, nil

	default: // effect.Hold and any unexpected value fail closed to ApplyUnknown.
		unknownRes := contract.ActionResult{
			DecisionID: dec.DecisionID,
			ActionID:   row.ActionID,
			Status:     contract.ApplyUnknown,
			Reason:     contract.ReasonUnknownResult,
			RecordedAt: s.nowUTC(dec.Snapshot.ObservedAt),
		}
		if found && lookupErr == nil {
			norm := normalizeActionResult(dec.DecisionID, row.ActionID, lookedUp, s.nowUTC(dec.Snapshot.ObservedAt))
			norm.Status = contract.ApplyUnknown
			if !norm.Reason.Valid() {
				norm.Reason = contract.ReasonUnknownResult
			}
			unknownRes = norm
		}
		if pErr := s.persistAndRecordActionResultLocked(ctx, dec, row.Action, unknownRes); pErr != nil {
			return contract.ActionResult{}, false, pErr
		}
		return unknownRes, true, nil
	}
}

// TurnLoopRecoveryItem is an immutable summary of one incomplete SQLite
// decision read during a Mater Next pass.
type TurnLoopRecoveryItem struct {
	DecisionID     string         `json:"decision_id"`
	SwarmID        string         `json:"swarm_id"`
	Status         DecisionStatus `json:"status"`
	PendingRows    int            `json:"pending_rows"`
	DispatchedRows int            `json:"dispatched_rows"`
}

// TurnLoopRecoverySnapshot is the bounded immutable input handed to the pure
// Mater reducer on each reconciliation pass.
type TurnLoopRecoverySnapshot struct {
	TargetSwarm string                 `json:"target_swarm"`
	Items       []TurnLoopRecoveryItem `json:"items"`
	Truncated   bool                   `json:"truncated"`
}

// TurnLoopRecoveryPlan is the pure deterministic reducer output naming the
// ordered swarms to reconcile in Commit.
type TurnLoopRecoveryPlan struct {
	Swarms      []string `json:"swarms"`
	DecisionIDs []string `json:"decision_ids"`
	Truncated   bool     `json:"truncated"`
}

// DecideTurnLoopRecovery is a pure, deterministic Mater reducer mapping a
// bounded snapshot of incomplete TurnLoop decisions to an ordered recovery plan.
func DecideTurnLoopRecovery(snap TurnLoopRecoverySnapshot) (TurnLoopRecoveryPlan, error) {
	if len(snap.Items) == 0 {
		return TurnLoopRecoveryPlan{}, errors.New("turnloop/mater: empty recovery snapshot")
	}
	seenSwarms := make(map[string]struct{}, len(snap.Items))
	plan := TurnLoopRecoveryPlan{
		Swarms:      make([]string, 0, len(snap.Items)),
		DecisionIDs: make([]string, 0, len(snap.Items)),
		Truncated:   snap.Truncated,
	}
	for _, item := range snap.Items {
		if strings.TrimSpace(item.DecisionID) == "" || strings.TrimSpace(item.SwarmID) == "" {
			return TurnLoopRecoveryPlan{}, errors.New("turnloop/mater: incomplete decision identity in snapshot")
		}
		plan.DecisionIDs = append(plan.DecisionIDs, item.DecisionID)
		if _, dup := seenSwarms[item.SwarmID]; !dup {
			seenSwarms[item.SwarmID] = struct{}{}
			plan.Swarms = append(plan.Swarms, item.SwarmID)
		}
	}
	return plan, nil
}

// MaterAdapterStats reports bounded lifecycle and reconciliation counters from
// MaterRecoveryAdapter.
type MaterAdapterStats struct {
	OwnerEpoch          uint64
	Revision            uint64
	PassesStarted       int // Includes empty reads and failed attempts.
	PassesCommitted     int
	DecisionsReconciled int
	ActionsReconciledID int
	ActionsDispatched   int
	ActionsMarkedStale  int
	ActionsMarkedUnk    int
	RebasedDecisions    int
	Releases            int
}

// MaterRecoveryAdapter embeds a Mater Obligation Ada to drive bounded,
// restartable SQLite outbox recovery over a TurnLoop Service.
type MaterRecoveryAdapter struct {
	mater.Ada
	host *materRecoveryHost
}

type materRecoveryHost struct {
	svc         *Service
	targetSwarm string // empty reconciles all swarms
	parity      *ShadowParityVerifier

	mu          sync.Mutex
	active      bool
	owner       mater.Owner
	revision    uint64
	step        uint64
	lastSummary RecoverySummary
	stats       MaterAdapterStats
}

// NewMaterRecoveryAdapter constructs a Mater Obligation lifecycle adapter
// driving TurnLoop outbox reconciliation for swarmID (or all swarms if empty).
func NewMaterRecoveryAdapter(
	svc *Service,
	tenant string,
	swarmID string,
	limits mater.Limits,
	opts mater.Options,
) (*MaterRecoveryAdapter, error) {
	if svc == nil {
		return nil, fmt.Errorf("%w: service is required", ErrInvalidConfig)
	}
	subject := strings.TrimSpace(swarmID)
	if subject == "" {
		subject = "all-swarms"
	}
	scope := mater.Scope{
		Tenant:      tenant,
		Application: "turnloop-recovery",
		Subject:     subject,
		Kind:        mater.Obligation,
	}
	host := &materRecoveryHost{
		svc:         svc,
		targetSwarm: strings.TrimSpace(swarmID),
		parity:      NewShadowParityVerifier(),
	}
	ada, err := mater.NewWithOptions(scope, host, DecideTurnLoopRecovery, limits, opts)
	if err != nil {
		return nil, err
	}
	return &MaterRecoveryAdapter{Ada: ada, host: host}, nil
}

// LastSummary returns the most recent RecoverySummary observed by Commit.
func (a *MaterRecoveryAdapter) LastSummary() RecoverySummary {
	a.host.mu.Lock()
	defer a.host.mu.Unlock()
	out := a.host.lastSummary
	out.SwarmsRecovered = slices.Clone(out.SwarmsRecovered)
	return out
}

// Stats returns a point-in-time snapshot of adapter lifecycle counters.
func (a *MaterRecoveryAdapter) Stats() MaterAdapterStats {
	a.host.mu.Lock()
	defer a.host.mu.Unlock()
	return a.host.stats
}

// Parity returns the ShadowParityVerifier bound to this adapter.
func (a *MaterRecoveryAdapter) Parity() *ShadowParityVerifier {
	return a.host.parity
}

func (h *materRecoveryHost) Recover(ctx context.Context, scope mater.Scope) (uint64, error) {
	if scope.Kind != mater.Obligation {
		return 0, errors.New("turnloop/mater: obligation scope required")
	}
	if err := h.svc.checkOpen(); err != nil {
		return 0, err
	}
	// Verify durable SQLite store readability before taking ownership.
	if _, err := h.svc.Outbox().LoadIncompleteDecisions(ctx, h.targetSwarm); err != nil {
		return 0, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.active {
		return 0, errors.New("turnloop/mater: owner already active")
	}
	h.active = true
	h.owner = mater.Owner{Scope: scope, Epoch: h.owner.Epoch + 1}
	h.stats.OwnerEpoch = h.owner.Epoch
	return h.owner.Epoch, nil
}

func (h *materRecoveryHost) Next(ctx context.Context, owner mater.Owner, limits mater.Limits) (mater.Snapshot[TurnLoopRecoverySnapshot], bool, error) {
	var zero mater.Snapshot[TurnLoopRecoverySnapshot]
	h.mu.Lock()
	if !h.active || h.owner != owner {
		h.mu.Unlock()
		return zero, false, errors.New("turnloop/mater: stale owner")
	}
	h.stats.PassesStarted++
	rev := h.revision
	step := h.step + 1
	h.mu.Unlock()

	incomplete, err := h.svc.Outbox().LoadIncompleteDecisions(ctx, h.targetSwarm)
	if err != nil {
		return zero, false, err
	}
	if len(incomplete) == 0 {
		return zero, false, nil
	}

	truncated := false
	if len(incomplete) > limits.MaxItems {
		incomplete = incomplete[:limits.MaxItems]
		truncated = true
	}

	items := make([]TurnLoopRecoveryItem, 0, len(incomplete))
	versionFields := make([]string, 0, len(incomplete)*2)
	for _, dec := range incomplete {
		rows, err := h.svc.Outbox().LoadOutboxActions(ctx, dec.DecisionID)
		if err != nil {
			return zero, false, err
		}
		var pendingCount, dispatchedCount int
		for _, r := range rows {
			switch r.Status {
			case OutboxPending:
				pendingCount++
			case OutboxDispatched:
				dispatchedCount++
			}
		}
		items = append(items, TurnLoopRecoveryItem{
			DecisionID:     dec.DecisionID,
			SwarmID:        dec.SwarmID,
			Status:         dec.Status,
			PendingRows:    pendingCount,
			DispatchedRows: dispatchedCount,
		})
		versionFields = append(versionFields, dec.DecisionID, fmt.Sprintf("%s:%d:%d", dec.Status, pendingCount, dispatchedCount))
	}

	input := TurnLoopRecoverySnapshot{
		TargetSwarm: h.targetSwarm,
		Items:       items,
		Truncated:   truncated,
	}
	encoded, err := json.Marshal(input)
	if err != nil {
		return zero, false, err
	}
	// Bound serialized size to limits.MaxBytes by trimming trailing items when possible.
	for len(encoded) > limits.MaxBytes && len(input.Items) > 1 {
		input.Items = input.Items[:len(input.Items)-1]
		input.Truncated = true
		versionFields = versionFields[:len(input.Items)*2]
		encoded, err = json.Marshal(input)
		if err != nil {
			return zero, false, err
		}
	}

	guard := mater.Guard{
		Owner:    owner,
		Revision: rev,
		Trigger:  input.Items[0].DecisionID,
		Version:  mater.TupleDigest("turnloop.recovery/v1", versionFields...),
		Step:     step,
	}
	return mater.Snapshot[TurnLoopRecoverySnapshot]{
		Guard: guard,
		Items: len(input.Items),
		Bytes: len(encoded),
		Input: input,
	}, true, nil
}

func (h *materRecoveryHost) Commit(ctx context.Context, g mater.Guard, plan TurnLoopRecoveryPlan) (mater.Result, error) {
	if err := ctx.Err(); err != nil {
		return mater.Result{}, err
	}
	h.mu.Lock()
	if !h.active {
		h.mu.Unlock()
		return mater.Result{Status: mater.Stale}, nil
	}
	expectedFence := mater.Fence{OwnerEpoch: h.owner.Epoch, Revision: h.revision}
	actualFence := mater.FenceFromGuard(g, 0)
	if err := mater.ValidateFence(expectedFence, actualFence); err != nil {
		h.mu.Unlock()
		return mater.Result{Status: mater.Stale}, nil
	}
	h.mu.Unlock()

	var total RecoverySummary
	for _, swarmID := range plan.Swarms {
		sub, err := h.svc.ReconcileOutbox(ctx, swarmID)
		total.DecisionsReconciled += sub.DecisionsReconciled
		total.ActionsReconciledByID += sub.ActionsReconciledByID
		total.ActionsDispatched += sub.ActionsDispatched
		total.ActionsMarkedStale += sub.ActionsMarkedStale
		total.ActionsMarkedUnknown += sub.ActionsMarkedUnknown
		total.ActionsFailed += sub.ActionsFailed
		total.RebasedDecisions += sub.RebasedDecisions
		total.SwarmsRecovered = append(total.SwarmsRecovered, sub.SwarmsRecovered...)
		if err != nil {
			return mater.Result{}, err
		}
	}

	remaining, err := h.svc.Outbox().LoadIncompleteDecisions(ctx, h.targetSwarm)
	if err != nil {
		return mater.Result{}, err
	}
	// Request an immediate follow-up pass only when bounded slicing left unread
	// items or when this pass made progress and more work remains; avoid tight
	// spinning on in-flight ApplyPending rows awaiting external completion.
	madeProgress := total.ActionsReconciledByID > 0 ||
		total.ActionsDispatched > 0 ||
		total.ActionsMarkedStale > 0 ||
		total.ActionsMarkedUnknown > 0 ||
		total.ActionsFailed > 0 ||
		total.RebasedDecisions > 0
	more := len(remaining) > 0 && (plan.Truncated || madeProgress)

	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.active || h.owner != g.Owner || h.revision != g.Revision {
		return mater.Result{Status: mater.Stale}, nil
	}
	h.revision++
	h.step = g.Step
	h.lastSummary = total
	h.stats.Revision = h.revision
	h.stats.PassesCommitted++
	h.stats.DecisionsReconciled += total.DecisionsReconciled
	h.stats.ActionsReconciledID += total.ActionsReconciledByID
	h.stats.ActionsDispatched += total.ActionsDispatched
	h.stats.ActionsMarkedStale += total.ActionsMarkedStale
	h.stats.ActionsMarkedUnk += total.ActionsMarkedUnknown
	h.stats.RebasedDecisions += total.RebasedDecisions
	return mater.Result{Status: mater.Applied, More: more}, nil
}

func (h *materRecoveryHost) Release(ctx context.Context, owner mater.Owner) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.active || h.owner != owner {
		return errors.New("turnloop/mater: owner mismatch on release")
	}
	h.active = false
	h.stats.Releases++
	return nil
}
