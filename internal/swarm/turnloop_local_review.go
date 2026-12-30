package swarm

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	turnloopruntime "github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
)

// LocalReviewFaultHooks injects deterministic pre/post-mutation and lookup
// faults on the opt-in N04 local-review boundary for crash and concurrency tests.
type LocalReviewFaultHooks struct {
	BeforeMutationLock               func(ctx context.Context, swarmID, taskName, witnessName string)
	BeforeReceiverDelivery           func(ctx context.Context, target turnloopruntime.ResolvedLocalReviewTarget) error
	AfterReceiverDeliveryBeforeReply func(ctx context.Context, target turnloopruntime.ResolvedLocalReviewTarget) error
	OnLookup                         func(ctx context.Context, swarmID, decisionID, actionID string) error
}

// LocalReviewReceiver queries receiver-owned durable execution confirmations.
// The sending adapter never writes confirmations into this interface.
type LocalReviewReceiver interface {
	LookupByMaterOp(ctx context.Context, materOpID string) (LocalReviewReceiverProof, bool, error)
}

// LocalReviewConfig enables opt-in N04 single-independent-local-review execution
// on TurnLoopController. Nil or Enabled=false preserves legacy execution on all
// scopes with zero candidate writers.
type LocalReviewConfig struct {
	Enabled                     bool
	RollbackDrainOnly           bool
	ReceiverDBPath              string
	Receiver                    LocalReviewReceiver
	AllowedSwarmIDs             []string
	AllowNewLocal               bool
	AdmitZeroReviewTurns        bool
	DisableDurableDedup         bool
	RequireExplicitAbsenceProof bool // retained for compatibility; explicit absence proof is always required
	AdmitScope                  func(ctx context.Context, swarmID string, ev contract.TurnEvent, snap contract.DecisionSnapshot) (bool, string, error)
	AuthorizeGate               func(ctx context.Context, swarmID string, action contract.Action, snap contract.DecisionSnapshot) error
	Faults                      *LocalReviewFaultHooks
}

type localReviewAdapter struct {
	mgr            *Manager
	ctrl           *TurnLoopController
	cfg            LocalReviewConfig
	receiver       LocalReviewReceiver
	receiverCloser func() error
	fences         *localReviewAbsenceFenceStore
}

func newLocalReviewAdapter(ctx context.Context, mgr *Manager, ctrl *TurnLoopController, cfg LocalReviewConfig) (*localReviewAdapter, error) {
	var (
		recv   LocalReviewReceiver
		closer func() error
	)
	if cfg.Receiver != nil {
		recv = cfg.Receiver
	} else {
		reader, err := newLocalReviewReceiverReader(cfg.ReceiverDBPath)
		if err != nil {
			return nil, err
		}
		recv = reader
		closer = reader.Close
	}
	fenceDir := ""
	if ctrl != nil && strings.TrimSpace(ctrl.cfg.DBPath) != "" {
		fenceDir = filepath.Dir(ctrl.cfg.DBPath)
	} else if strings.TrimSpace(cfg.ReceiverDBPath) != "" {
		fenceDir = filepath.Dir(cfg.ReceiverDBPath)
	}
	fences, err := openLocalReviewAbsenceFenceStore(ctx, filepath.Join(fenceDir, "local_review_fences.sqlite"))
	if err != nil {
		if closer != nil {
			_ = closer()
		}
		return nil, err
	}
	cp := cfg
	cp.AllowedSwarmIDs = slices.Clone(cfg.AllowedSwarmIDs)
	return &localReviewAdapter{
		mgr:            mgr,
		ctrl:           ctrl,
		cfg:            cp,
		receiver:       recv,
		receiverCloser: closer,
		fences:         fences,
	}, nil
}

func (a *localReviewAdapter) Close() error {
	if a == nil {
		return nil
	}
	var errs []error
	if a.receiverCloser != nil {
		if err := a.receiverCloser(); err != nil {
			errs = append(errs, err)
		}
	}
	if a.fences != nil {
		if err := a.fences.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (a *localReviewAdapter) ownershipConfig(normCfg TurnLoopConfig) *turnloopruntime.OwnershipConfig {
	return &turnloopruntime.OwnershipConfig{
		OwnerPath:          turnloopruntime.OwnerPathLegacy,
		OwnerEpoch:         1,
		ClaimantID:         normCfg.SessionIncarnation,
		GraphPin:           normCfg.PolicyVersion,
		CandidateDrainOnly: a.cfg.RollbackDrainOnly && !a.cfg.Enabled,
		LocalReview: &turnloopruntime.LocalReviewConfig{
			Enabled:              a.cfg.Enabled,
			AllowedSwarmIDs:      slices.Clone(a.cfg.AllowedSwarmIDs),
			AllowNewLocal:        a.cfg.AllowNewLocal,
			AdmitZeroReviewTurns: a.cfg.AdmitZeroReviewTurns,
			DurableDedup:         !a.cfg.DisableDurableDedup,
			AdmitScope:           a.admitScope,
			TargetResolver:       a,
			ReceiptVerifier:      a,
			AuthorizeGate:        a.cfg.AuthorizeGate,
		},
	}
}

func (a *localReviewAdapter) allowsSwarm(swarmID string) bool {
	if !a.cfg.Enabled {
		return false
	}
	if len(a.cfg.AllowedSwarmIDs) > 0 {
		return slices.Contains(a.cfg.AllowedSwarmIDs, swarmID)
	}
	return a.cfg.AllowNewLocal
}

func (a *localReviewAdapter) hasLocalReviewBinding(ctx context.Context, decisionID, actionID string) (turnloopruntime.LocalReviewBinding, bool, error) {
	if a == nil || a.ctrl == nil || a.ctrl.svc == nil || strings.TrimSpace(decisionID) == "" || strings.TrimSpace(actionID) == "" {
		return turnloopruntime.LocalReviewBinding{}, false, nil
	}
	return a.ctrl.svc.Outbox().LoadLocalReviewBinding(ctx, decisionID, actionID)
}

func (a *localReviewAdapter) isOpenCandidateDecision(ctx context.Context, decisionID string) (bool, error) {
	if a == nil || a.ctrl == nil || a.ctrl.svc == nil || strings.TrimSpace(decisionID) == "" {
		return false, nil
	}
	dec, found, err := a.ctrl.svc.Outbox().LoadDecision(ctx, decisionID)
	if err != nil || !found {
		return false, err
	}
	return dec.Status == turnloopruntime.DecisionCandidateCommitted ||
		dec.Status == turnloopruntime.DecisionCandidateStalePendingRebase, nil
}

func (a *localReviewAdapter) ReadSwarmState(ctx context.Context, swarmID string) (turnloopruntime.LiveSwarmState, error) {
	return a.ctrl.ReadSwarmState(ctx, swarmID)
}

func (a *localReviewAdapter) ReadLiveRevisions(ctx context.Context, swarmID string) (contract.LiveRevisionState, error) {
	return a.ctrl.ReadLiveRevisions(ctx, swarmID)
}

func (a *localReviewAdapter) ListSwarmsForPool(ctx context.Context, poolID string) ([]turnloopruntime.SwarmTarget, error) {
	return a.ctrl.ListSwarmsForPool(ctx, poolID)
}

func (a *localReviewAdapter) ProbeEligibility(ctx context.Context, snap contract.DecisionSnapshot, taskNames []string) ([]contract.CandidateEligibility, error) {
	return a.ctrl.ProbeEligibility(ctx, snap, taskNames)
}

func (a *localReviewAdapter) admitScope(ctx context.Context, swarmID string, ev contract.TurnEvent, snap contract.DecisionSnapshot) (bool, string, error) {
	if !a.allowsSwarm(swarmID) {
		return false, "swarm not enabled for local review", nil
	}
	ls, err := a.mgr.getLive(swarmID)
	if err != nil {
		return false, "swarm not active", nil
	}
	if err := a.mgr.lockHydrated(ls); err != nil {
		return false, "swarm hydration failed", err
	}
	active := ls.aggregate.Status() == SwarmStatusActive
	hasComlink := false
	for _, mem := range ls.aggregate.Members() {
		if mem != nil && mem.State != MemberStateKilled && (mem.Transport == TransportComlink || strings.TrimSpace(mem.ComlinkPeer) != "") {
			hasComlink = true
			break
		}
	}
	lin := ls.aggregate.Lineage()
	isChild := lin != nil && lin.Depth > 0 && len(a.cfg.AllowedSwarmIDs) == 0
	ls.mu.Unlock()
	if !active || hasComlink || isChild {
		return false, "swarm must be active standalone local scope", nil
	}
	if a.cfg.AdmitScope != nil {
		return a.cfg.AdmitScope(ctx, swarmID, ev, snap)
	}
	return true, "", nil
}

// ResolveLocalReviewTarget resolves the single target task and single
// independent local witness from live Manager state without widening.
func (a *localReviewAdapter) ResolveLocalReviewTarget(_ context.Context, swarmID string, action contract.Action) (turnloopruntime.ResolvedLocalReviewTarget, error) {
	if action.Kind != contract.ActionStartVerification {
		return turnloopruntime.ResolvedLocalReviewTarget{}, fmt.Errorf("%w: unsupported action kind %q", contract.ErrAuthorityDenied, action.Kind)
	}
	taskName, err := singleTaskNameFromAction(action)
	if err != nil {
		return turnloopruntime.ResolvedLocalReviewTarget{}, fmt.Errorf("%w: %v", contract.ErrAuthorityDenied, err)
	}
	ls, err := a.mgr.getLive(swarmID)
	if err != nil {
		return turnloopruntime.ResolvedLocalReviewTarget{}, err
	}
	if err := a.mgr.lockHydrated(ls); err != nil {
		return turnloopruntime.ResolvedLocalReviewTarget{}, err
	}
	defer ls.mu.Unlock()

	if ls.aggregate.Status() != SwarmStatusActive {
		return turnloopruntime.ResolvedLocalReviewTarget{}, turnloopruntime.ErrSwarmInactive
	}
	tk := ls.aggregate.Task(taskName)
	if tk == nil {
		return turnloopruntime.ResolvedLocalReviewTarget{}, fmt.Errorf("%w: task %q not found", contract.ErrAuthorityDenied, taskName)
	}
	out := turnloopruntime.ResolvedLocalReviewTarget{
		SwarmID:           swarmID,
		TaskName:          tk.Name,
		TaskGeneration:    tk.Generation,
		TaskReportHash:    tk.ReportHash,
		AuthorMember:      tk.Assignee,
		RequiredWitnesses: slices.Clone(tk.RequiredWitnesses),
	}
	if len(tk.RequiredWitnesses) != 1 {
		out.Reason = fmt.Sprintf("task %q has %d required witnesses (want 1)", tk.Name, len(tk.RequiredWitnesses))
		return out, nil
	}
	wn := tk.RequiredWitnesses[0]
	wm := ls.aggregate.Member(wn)
	am := ls.aggregate.Member(tk.Assignee)
	out.WitnessName = wn
	if wm == nil || wm.State == MemberStateKilled {
		out.Reason = fmt.Sprintf("witness @%s unavailable", wn)
		return out, nil
	}
	out.WitnessConvID = wm.ConversationID
	out.WitnessEnrollmentNs = wm.CreatedAt.UnixNano()
	if !isTurnLoopManagedLocalVerifier(wm) {
		out.Reason = fmt.Sprintf("witness @%s must be local RoleVerifier", wn)
		return out, nil
	}
	if tk.Assignee == wn {
		out.Reason = fmt.Sprintf("witness @%s cannot review own task %q", wn, tk.Name)
		return out, nil
	}
	if !ls.isCrossTreeWitnessDisjointLocked(wn, wm.PublicID, wm.ConversationID, am) {
		out.Reason = fmt.Sprintf("witness @%s failed cross-tree/fork independence check", wn)
		return out, nil
	}
	if slices.ContainsFunc(tk.Reviews, func(r ReviewRecord) bool {
		return r.Witness == wn
	}) {
		out.PendingReviewCount = 0
	} else {
		out.PendingReviewCount = 1
	}
	out.Independent = true
	return out, nil
}

func (a *localReviewAdapter) AuthorizeAction(
	ctx context.Context,
	swarmID string,
	actorRole contract.MemberRole,
	snap contract.DecisionSnapshot,
	action contract.Action,
	live contract.LiveRevisionState,
) error {
	if a.ctrl != nil && a.ctrl.svc != nil && action.Kind == contract.ActionStartVerification {
		if err := a.checkOpenDutyOverlap(ctx, swarmID, snap, action, live); err != nil {
			return err
		}
	}

	if action.Kind != contract.ActionStartVerification || !a.allowsSwarm(swarmID) {
		if a.ctrl != nil {
			return a.ctrl.AuthorizeAction(ctx, swarmID, actorRole, snap, action, live)
		}
		return nil
	}

	if !isValidSingleLocalVerifyParams(action.Params) {
		return fmt.Errorf("%w: local review forbids multi-slot, resize, or assign parameters", contract.ErrAuthorityDenied)
	}
	if a.ctrl != nil {
		if err := a.ctrl.AuthorizeAction(ctx, swarmID, actorRole, snap, action, live); err != nil {
			return err
		}
	}
	if a.cfg.AuthorizeGate != nil {
		if err := a.cfg.AuthorizeGate(ctx, swarmID, action, snap); err != nil {
			return err
		}
	}
	if err := a.checkLiveBudgetAndSwarmAuth(swarmID); err != nil {
		return err
	}
	resolved, err := a.ResolveLocalReviewTarget(ctx, swarmID, action)
	if err != nil {
		return err
	}
	if len(resolved.RequiredWitnesses) != 1 || !resolved.Independent {
		return fmt.Errorf("%w: %s", contract.ErrAuthorityDenied, resolved.Reason)
	}
	return nil
}

func isValidSingleLocalVerifyParams(p contract.ActionParams) bool {
	return p.DeltaSlots == 0 && p.TargetSlots == 0 &&
		p.SpawnBatchCount >= 0 && p.SpawnBatchCount <= 1 &&
		p.ReuseIdleCount >= 0 && p.ReuseIdleCount <= 1 &&
		p.SpawnBatchCount+p.ReuseIdleCount <= 1 &&
		len(p.AssignTaskNames) == 0 && p.Split == nil && p.Merge == nil && p.Speculation == nil
}

func (a *localReviewAdapter) ExecuteAction(
	ctx context.Context,
	swarmID string,
	decisionID string,
	action contract.Action,
) (contract.ActionResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	binding, hasBinding, bErr := a.hasLocalReviewBinding(ctx, decisionID, action.ActionID)
	if bErr != nil {
		return contract.ActionResult{}, bErr
	}
	if !hasBinding {
		isCand, cErr := a.isOpenCandidateDecision(ctx, decisionID)
		if cErr != nil {
			return contract.ActionResult{}, cErr
		}
		if isCand || (action.Kind == contract.ActionStartVerification && a.allowsSwarm(swarmID)) {
			return contract.ActionResult{}, fmt.Errorf("%w: candidate action %s/%s missing admitted binding",
				turnloopruntime.ErrMalformedCandidateState, decisionID, action.ActionID)
		}
		return a.ctrl.ExecuteAction(ctx, swarmID, decisionID, action)
	}

	nowUTC := a.nowUTC()
	if err := ctx.Err(); err != nil {
		return contract.ActionResult{}, err
	}
	if binding.State == "blocked" {
		return contract.ActionResult{
			DecisionID: decisionID,
			ActionID:   action.ActionID,
			Status:     contract.ApplyRejected,
			Reason:     contract.ReasonAuthorityExceeded,
			ReceiptRef: "blocked:" + binding.BlockedReason,
			RecordedAt: nowUTC,
		}, nil
	}
	if action.Kind != contract.ActionStartVerification || !isValidSingleLocalVerifyParams(action.Params) {
		return contract.ActionResult{
			DecisionID: decisionID,
			ActionID:   action.ActionID,
			Status:     contract.ApplyRejected,
			Reason:     contract.ReasonAuthorityExceeded,
			ReceiptRef: "invalid-candidate-verification-action",
			RecordedAt: nowUTC,
		}, nil
	}

	materOpID := binding.MaterOpID
	clientMsgID := expectedLocalReviewClientMessageID(materOpID)

	// Receiver-side idempotency before acquiring swarm mutation lock, enforcing
	// the full immutable binding identity (including enrollment, decision/action,
	// and client_message_id).
	if proof, found, lErr := a.lookupReceiverProof(ctx, swarmID, decisionID, action.ActionID, materOpID); lErr != nil {
		return contract.ActionResult{}, lErr
	} else if found {
		return a.verifiedResultFromProof(decisionID, action.ActionID, proof, binding, nowUTC), nil
	}

	if a.cfg.Faults != nil && a.cfg.Faults.BeforeMutationLock != nil {
		a.cfg.Faults.BeforeMutationLock(ctx, swarmID, binding.TaskName, binding.WitnessName)
	}

	ls, err := a.mgr.getLive(swarmID)
	if err != nil {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: action.ActionID,
			Status: contract.ApplyStale, Reason: contract.ReasonStalePlanHead, RecordedAt: nowUTC,
		}, nil
	}

	var (
		obs       swarmruntime.WakeObservation
		msgParams lsclient.SendMessageParams
		target    turnloopruntime.ResolvedLocalReviewTarget
	)

	a.mgr.refreshChildEligibilitySnapshot(ls)
	if err := a.mgr.lockHydrated(ls); err != nil {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: action.ActionID,
			Status: contract.ApplyStale, Reason: contract.ReasonStalePlanHead, RecordedAt: nowUTC,
		}, nil
	}
	if vetoRes, vetoed := a.validateLiveLocalReviewLocked(ls, swarmID, decisionID, action.ActionID, binding, nowUTC); vetoed {
		ls.mu.Unlock()
		return vetoRes, nil
	}
	tk := ls.aggregate.Task(binding.TaskName)
	wm := ls.aggregate.Member(binding.WitnessName)
	if slices.ContainsFunc(tk.Reviews, func(r ReviewRecord) bool {
		return r.Witness == binding.WitnessName
	}) {
		ls.mu.Unlock()
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: action.ActionID,
			Status: contract.ApplyApplied, Reason: contract.ReasonNoChange,
			ReceiptRef: "verify:none-pending", RecordedAt: nowUTC,
		}, nil
	}

	// Preserve zero-wake outcome if witness is already busy or zero capacity allowed.
	if wm.State == MemberStateWorking || !a.hasWakeCapacityLocked() {
		ls.mu.Unlock()
		return contract.ActionResult{
			DecisionID:         decisionID,
			ActionID:           action.ActionID,
			Status:             contract.ApplyApplied,
			Reason:             contract.ReasonNoChange,
			ReceiptRef:         "verify:woken=0,spawned=0",
			ActualClaimedCount: contract.ClaimCountPtr(0),
			ZeroClaimNoOp:      true,
			RecordedAt:         nowUTC,
		}, nil
	}

	target = resolvedTargetFromLocked(swarmID, tk, wm)
	ls.mu.Unlock()

	if err := ctx.Err(); err != nil {
		a.recordPreSendAbsence(binding, clientMsgID, "absent:client-canceled-before-send", nowUTC)
		return contract.ActionResult{}, err
	}

	if a.cfg.Faults != nil && a.cfg.Faults.BeforeReceiverDelivery != nil {
		if fErr := a.cfg.Faults.BeforeReceiverDelivery(ctx, target); fErr != nil {
			a.recordPreSendAbsence(binding, clientMsgID, "absent:pre-delivery-fault", nowUTC)
			return contract.ActionResult{}, fErr
		}
	}

	if a.cfg.AuthorizeGate != nil {
		if gErr := a.cfg.AuthorizeGate(ctx, swarmID, action, contract.DecisionSnapshot{SwarmID: swarmID}); gErr != nil {
			a.recordPreSendAbsence(binding, clientMsgID, "absent:gate-revoked-before-send", nowUTC)
			return contract.ActionResult{
				DecisionID: decisionID,
				ActionID:   action.ActionID,
				Status:     contract.ApplyRejected,
				Reason:     contract.ReasonSponsorRevoked,
				ReceiptRef: "gate-revoked-before-send",
				RecordedAt: nowUTC,
			}, nil
		}
	}

	// Final mutation-boundary re-check under lock immediately before emitting
	// the board wake entry and delivering off-lock, so any concurrent or
	// hook-driven expansion/veto/cancellation leaves 0 board mutations and 0 wakes.
	var vetoRes contract.ActionResult
	var vetoed bool
	obs, msgParams, vetoRes, vetoed, err = a.prepareWakeDelivery(ctx, swarmID, decisionID, action.ActionID, materOpID, clientMsgID, binding, nowUTC)
	if err != nil {
		a.recordPreSendAbsence(binding, clientMsgID, "absent:client-canceled-before-send", nowUTC)
		return contract.ActionResult{}, err
	}
	if vetoed {
		a.recordPreSendAbsence(binding, clientMsgID, "absent:pre-send-"+vetoRes.ReceiptRef, nowUTC)
		return vetoRes, nil
	}

	// Consume/fence any prior absent_proven record BEFORE invoking transport so
	// an old absence fence can never authorize replay after an uncertain send.
	attempt, hasAttempt, aErr := a.currentOutboxAttempt(context.Background(), decisionID, action.ActionID)
	if aErr != nil {
		return contract.ActionResult{}, aErr
	}
	if !hasAttempt || attempt <= 0 {
		return contract.ActionResult{}, fmt.Errorf("%w: missing claimed outbox attempt for %s/%s",
			turnloopruntime.ErrMalformedCandidateState, decisionID, action.ActionID)
	}
	if fErr := a.fences.ConsumeBeforeSend(context.Background(), binding, clientMsgID, attempt, nowUTC); fErr != nil {
		return contract.ActionResult{}, fErr
	}

	// Re-check review eligibility immediately before direct host transport send.
	if vetoRes, vetoed := a.checkDirectSendEligibility(ls, decisionID, action.ActionID, binding, msgParams.PlanModel, nowUTC); vetoed {
		return vetoRes, nil
	}

	// Execute host wake transport off-lock directly (bypassing journalHostWake
	// so Manager.resumeHostWakes cannot auto-replay past N04 holds/rollbacks).
	// The sending adapter NEVER synthesizes "applied" from a nil RPC error.
	var deliverErr error
	if a.mgr.hostRuntime != nil {
		deliverErr = a.mgr.hostRuntime.SendUserCascadeMessage(ctx, msgParams)
	} else if a.mgr.ls != nil {
		deliverErr = a.mgr.ls.SendUserCascadeMessage(ctx, msgParams)
	} else {
		deliverErr = errors.New("no host wake transport configured")
	}
	if deliverErr != nil {
		// Delivery error is uncertain; dispatch will query LookupActionResult
		// for actual receiver-owned durable confirmation or hold.
		return contract.ActionResult{}, deliverErr
	}

	if a.cfg.Faults != nil && a.cfg.Faults.AfterReceiverDeliveryBeforeReply != nil {
		if fErr := a.cfg.Faults.AfterReceiverDeliveryBeforeReply(ctx, target); fErr != nil {
			return contract.ActionResult{}, fErr
		}
	}

	// Require actual receiver-owned durable confirmation before reporting applied.
	proof, found, lErr := a.lookupReceiverProof(context.Background(), swarmID, decisionID, action.ActionID, materOpID)
	if lErr != nil {
		return contract.ActionResult{
			DecisionID: decisionID,
			ActionID:   action.ActionID,
			Status:     contract.ApplyUnknown,
			Reason:     contract.ReasonOwnerUnavailable,
			ReceiptRef: "held:receiver-lookup-unavailable",
			RecordedAt: nowUTC,
		}, nil
	}
	if !found {
		return contract.ActionResult{
			DecisionID: decisionID,
			ActionID:   action.ActionID,
			Status:     contract.ApplyUnknown,
			Reason:     contract.ReasonUnknownResult,
			ReceiptRef: "held:awaiting-receiver-proof",
			RecordedAt: nowUTC,
		}, nil
	}
	res := a.verifiedResultFromProof(decisionID, action.ActionID, proof, binding, nowUTC)
	if res.Status == contract.ApplyApplied {
		a.mgr.onWakeObservation(obs)
		if a.ctrl != nil {
			res.ResultingWorkforceRev = a.ctrl.bumpWorkforceRev(swarmID)
		}
	}
	return res, nil
}

func (a *localReviewAdapter) LookupActionResult(
	ctx context.Context,
	swarmID string,
	decisionID string,
	actionID string,
) (contract.ActionResult, bool, error) {
	binding, hasBinding, bErr := a.hasLocalReviewBinding(ctx, decisionID, actionID)
	if bErr != nil {
		return contract.ActionResult{}, false, bErr
	}
	if !hasBinding {
		isCand, cErr := a.isOpenCandidateDecision(ctx, decisionID)
		if cErr != nil {
			return contract.ActionResult{}, false, cErr
		}
		if isCand {
			return contract.ActionResult{}, false, fmt.Errorf("%w: candidate action %s/%s missing admitted binding during lookup",
				turnloopruntime.ErrMalformedCandidateState, decisionID, actionID)
		}
		return a.ctrl.LookupActionResult(ctx, swarmID, decisionID, actionID)
	}

	if ctx != nil && ctx.Err() != nil {
		return contract.ActionResult{}, false, ctx.Err()
	}

	materOpID := binding.MaterOpID
	proof, found, err := a.lookupReceiverProof(ctx, swarmID, decisionID, actionID, materOpID)
	if err != nil {
		return contract.ActionResult{}, false, err
	}
	if found {
		return a.verifiedResultFromProof(decisionID, actionID, proof, binding, a.nowUTC()), true, nil
	}

	// Only an unconsumed absent_proven fence matching both the full immutable
	// binding identity and the current claimed outbox attempt proves absence.
	fence, hasFence, fErr := a.fences.Lookup(ctx, materOpID)
	if fErr != nil {
		return contract.ActionResult{}, false, fErr
	}
	if hasFence && fence.Status == "absent_proven" {
		if !validateFenceAgainstBinding(fence, binding) {
			return quarantinedReceiverResult(decisionID, actionID, a.nowUTC()), true, nil
		}
		attempt, hasAttempt, aErr := a.currentOutboxAttempt(ctx, decisionID, actionID)
		if aErr != nil {
			return contract.ActionResult{}, false, aErr
		}
		if hasAttempt && attempt > 0 && fence.AttemptCount == attempt {
			return contract.ActionResult{}, false, nil
		}
	}

	// Default uncertain when receiver cannot prove execution or absence (H04).
	// Sender-side operationJournal acceptance alone never settles applied.
	return contract.ActionResult{
		DecisionID: decisionID,
		ActionID:   actionID,
		Status:     contract.ApplyUnknown,
		Reason:     contract.ReasonUnknownResult,
		ReceiptRef: "held:no-receiver-proof",
		RecordedAt: a.nowUTC(),
	}, true, nil
}

func quarantinedReceiverResult(decisionID, actionID string, nowUTC time.Time) contract.ActionResult {
	return contract.ActionResult{
		DecisionID: decisionID,
		ActionID:   actionID,
		Status:     contract.ApplyUnknown,
		Reason:     contract.ReasonQuarantined,
		ReceiptRef: "quarantined:receiver-binding-mismatch",
		RecordedAt: nowUTC,
	}
}

func (a *localReviewAdapter) lookupReceiverProof(ctx context.Context, swarmID, decisionID, actionID, materOpID string) (LocalReviewReceiverProof, bool, error) {
	if a.cfg.Faults != nil && a.cfg.Faults.OnLookup != nil {
		if lErr := a.cfg.Faults.OnLookup(ctx, swarmID, decisionID, actionID); lErr != nil {
			return LocalReviewReceiverProof{}, false, lErr
		}
	}
	return a.receiver.LookupByMaterOp(ctx, materOpID)
}

// VerifyLocalReviewReceipt implements turnloopruntime.LocalReviewReceiptVerifier
// by reading the independent receiver-owned durable confirmation store (opened
// query-only) and checking exact equality across the full immutable identity,
// client_message_id, terminal status, mapped reason, receipt_ref, and digest.
// It does not re-check live authorization gates so legitimate late confirmation
// after revocation still settles once.
func (a *localReviewAdapter) VerifyLocalReviewReceipt(
	ctx context.Context,
	binding turnloopruntime.LocalReviewBinding,
	rc turnloopruntime.LocalReviewReceipt,
) (bool, error) {
	if a == nil || a.receiver == nil {
		return false, fmt.Errorf("%w: local review receiver reader unavailable", turnloopruntime.ErrReceiptUnverified)
	}
	if ctx != nil && ctx.Err() != nil {
		return false, ctx.Err()
	}
	if rc.Status == contract.ApplyStale {
		return false, fmt.Errorf("%w: receiver cannot verify stale terminal receipt for %s", turnloopruntime.ErrReceiptConflict, binding.MaterOpID)
	}
	proof, found, err := a.lookupReceiverProof(ctx, binding.SwarmID, binding.DecisionID, binding.ActionID, binding.MaterOpID)
	if err != nil {
		return false, err
	}
	if !found {
		return false, nil
	}
	if err := validateProofAgainstBinding(proof, binding); err != nil {
		return false, err
	}
	if proof.Status == "pending" {
		return false, nil
	}
	if proof.Status != "applied" && proof.Status != "rejected" {
		return false, fmt.Errorf("%w: invalid receiver proof status %q for %s", turnloopruntime.ErrReceiptConflict, proof.Status, binding.MaterOpID)
	}
	expected := a.resultFromReceiverProof(binding.DecisionID, binding.ActionID, proof)
	if rc.MaterOpID != proof.MaterOpID ||
		rc.DecisionID != proof.DecisionID ||
		rc.ActionID != proof.ActionID ||
		rc.SwarmID != proof.SwarmID ||
		rc.TaskName != proof.TaskName ||
		rc.TaskGeneration != proof.TaskGeneration ||
		rc.WitnessName != proof.WitnessName ||
		rc.WitnessConvID != proof.WitnessConvID ||
		rc.WitnessEnrollmentNs != proof.WitnessEnrollmentNs ||
		rc.ClientMessageID != proof.ClientMessageID ||
		rc.Status != expected.Status ||
		rc.Reason != expected.Reason ||
		rc.ReceiptRef != proof.ReceiptRef ||
		rc.ReceiptDigest != proof.ReceiptDigest {
		return false, fmt.Errorf("%w: supplied receipt disagrees with durable receiver proof for %s", turnloopruntime.ErrReceiptConflict, binding.MaterOpID)
	}
	return true, nil
}

func (a *localReviewAdapter) verifiedResultFromProof(
	decisionID, actionID string,
	proof LocalReviewReceiverProof,
	binding turnloopruntime.LocalReviewBinding,
	nowUTC time.Time,
) contract.ActionResult {
	if err := validateProofAgainstBinding(proof, binding); err != nil {
		return quarantinedReceiverResult(decisionID, actionID, nowUTC)
	}
	if proof.Status != "applied" && proof.Status != "rejected" && proof.Status != "pending" {
		return quarantinedReceiverResult(decisionID, actionID, nowUTC)
	}
	return a.resultFromReceiverProof(decisionID, actionID, proof)
}

func (a *localReviewAdapter) currentOutboxAttempt(ctx context.Context, decisionID, actionID string) (int, bool, error) {
	if a == nil || a.ctrl == nil || a.ctrl.svc == nil {
		return 0, false, nil
	}
	rows, err := a.ctrl.svc.Outbox().LoadOutboxActions(ctx, decisionID)
	if err != nil {
		return 0, false, err
	}
	for _, r := range rows {
		if r.ActionID == actionID {
			return r.Attempts, true, nil
		}
	}
	return 0, false, nil
}

func (a *localReviewAdapter) resultFromReceiverProof(decisionID, actionID string, proof LocalReviewReceiverProof) contract.ActionResult {
	st := contract.ApplyUnknown
	reason := contract.ReasonUnknownResult
	switch proof.Status {
	case "applied":
		st = contract.ApplyApplied
		reason = contract.ReasonOK
	case "rejected":
		st = contract.ApplyRejected
		reason = contract.ReasonAuthorityExceeded
	case "pending":
		st = contract.ApplyPending
		reason = contract.ReasonOK
	}
	res := contract.ActionResult{
		DecisionID: decisionID,
		ActionID:   actionID,
		Status:     st,
		Reason:     reason,
		ReceiptRef: proof.ReceiptRef,
		RecordedAt: proof.RecordedAt,
	}
	if proof.Status == "applied" && proof.ReceiptRef == "verify:woken=1,spawned=0" {
		res.ActualClaimedCount = contract.ClaimCountPtr(1)
	}
	return res
}

func resolvedTargetFromLocked(swarmID string, tk *TaskRecord, wm *MemberRecord) turnloopruntime.ResolvedLocalReviewTarget {
	return turnloopruntime.ResolvedLocalReviewTarget{
		SwarmID:             swarmID,
		TaskName:            tk.Name,
		TaskGeneration:      tk.Generation,
		TaskReportHash:      tk.ReportHash,
		AuthorMember:        tk.Assignee,
		WitnessName:         wm.Name,
		WitnessConvID:       wm.ConversationID,
		WitnessEnrollmentNs: wm.CreatedAt.UnixNano(),
		RequiredWitnesses:   []string{wm.Name},
		Independent:         true,
		PendingReviewCount:  1,
	}
}

func (a *localReviewAdapter) recordPreSendAbsence(
	binding turnloopruntime.LocalReviewBinding,
	clientMsgID, ref string,
	nowUTC time.Time,
) {
	attempt, ok, err := a.currentOutboxAttempt(context.Background(), binding.DecisionID, binding.ActionID)
	if err != nil || !ok || attempt <= 0 {
		return
	}
	_ = a.fences.RecordAbsent(context.Background(), binding, clientMsgID, ref, attempt, nowUTC)
}

func (a *localReviewAdapter) checkOpenDutyOverlap(
	ctx context.Context,
	swarmID string,
	snap contract.DecisionSnapshot,
	action contract.Action,
	live contract.LiveRevisionState,
) error {
	open, err := a.ctrl.svc.Outbox().ListOpenLocalReviewDuties(ctx, swarmID, "", "")
	if err != nil {
		return err
	}
	if len(open) == 0 {
		return nil
	}
	tasks := verificationTaskNamesFromAction(action)
	covered := slices.Clone(tasks)
	if a.ctrl != nil {
		for _, tn := range a.ctrl.collectPendingReviewTasks(swarmID, tasks) {
			if tn != "" && !slices.Contains(covered, tn) {
				covered = append(covered, tn)
			}
		}
	}
	coveredWitnesses := make(map[string]bool)
	if ls, lErr := a.mgr.getLive(swarmID); lErr == nil {
		if hErr := a.mgr.lockHydrated(ls); hErr == nil {
			for _, tn := range covered {
				if tk := ls.aggregate.Task(tn); tk != nil {
					for _, wn := range tk.RequiredWitnesses {
						if wn != "" {
							coveredWitnesses[wn] = true
						}
					}
				}
			}
			ls.mu.Unlock()
		}
	}
	for _, duty := range open {
		if len(tasks) == 1 && duty.TaskName != "" && tasks[0] == duty.TaskName && action.ActionID == duty.ActionID {
			continue
		}
		if len(tasks) == 0 {
			return fmt.Errorf("%w: wildcard verification in %s blocked by open operation %s",
				turnloopruntime.ErrDutyLockedByPendingOp, swarmID, duty.MaterOpID)
		}
		if duty.TaskName != "" && slices.Contains(covered, duty.TaskName) {
			gen := live.TaskGenerations[duty.TaskName]
			if gen == 0 {
				gen = snap.TaskGenerations[duty.TaskName]
			}
			if gen == 0 || duty.TaskGeneration == 0 || duty.TaskGeneration == gen {
				return fmt.Errorf("%w: duty %s/%s gen=%d locked by open operation %s",
					turnloopruntime.ErrDutyLockedByPendingOp, swarmID, duty.TaskName, duty.TaskGeneration, duty.MaterOpID)
			}
		}
		if duty.WitnessName != "" && coveredWitnesses[duty.WitnessName] {
			return fmt.Errorf("%w: witness @%s in %s locked by open operation %s",
				turnloopruntime.ErrDutyLockedByPendingOp, duty.WitnessName, swarmID, duty.MaterOpID)
		}
	}
	return nil
}

func (a *localReviewAdapter) prepareWakeDelivery(
	ctx context.Context,
	swarmID, decisionID, actionID, materOpID, clientMsgID string,
	binding turnloopruntime.LocalReviewBinding,
	nowUTC time.Time,
) (swarmruntime.WakeObservation, lsclient.SendMessageParams, contract.ActionResult, bool, error) {
	ls, err := a.mgr.getLive(swarmID)
	if err != nil {
		return swarmruntime.WakeObservation{}, lsclient.SendMessageParams{}, contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyStale, Reason: contract.ReasonStalePlanHead,
			ReceiptRef: "swarm-unavailable-before-send", RecordedAt: nowUTC,
		}, true, nil
	}
	a.mgr.refreshChildEligibilitySnapshot(ls)
	if err := a.mgr.lockHydrated(ls); err != nil {
		return swarmruntime.WakeObservation{}, lsclient.SendMessageParams{}, contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyStale, Reason: contract.ReasonStalePlanHead,
			ReceiptRef: "swarm-unavailable-before-send", RecordedAt: nowUTC,
		}, true, nil
	}
	defer ls.mu.Unlock()
	if vetoRes, vetoed := a.validateLiveLocalReviewLocked(ls, swarmID, decisionID, actionID, binding, nowUTC); vetoed {
		return swarmruntime.WakeObservation{}, lsclient.SendMessageParams{}, vetoRes, true, nil
	}
	tk := ls.aggregate.Task(binding.TaskName)
	if slices.ContainsFunc(tk.Reviews, func(r ReviewRecord) bool {
		return r.Witness == binding.WitnessName
	}) {
		return swarmruntime.WakeObservation{}, lsclient.SendMessageParams{}, contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyApplied, Reason: contract.ReasonNoChange,
			ReceiptRef: "verify:none-pending", RecordedAt: nowUTC,
		}, true, nil
	}
	wm := ls.aggregate.Member(binding.WitnessName)
	if wm.State == MemberStateWorking || !a.hasWakeCapacityLocked() {
		return swarmruntime.WakeObservation{}, lsclient.SendMessageParams{}, contract.ActionResult{
			DecisionID:         decisionID,
			ActionID:           actionID,
			Status:             contract.ApplyApplied,
			Reason:             contract.ReasonNoChange,
			ReceiptRef:         "verify:woken=0,spawned=0",
			ActualClaimedCount: contract.ClaimCountPtr(0),
			ZeroClaimNoOp:      true,
			RecordedAt:         nowUTC,
		}, true, nil
	}
	if cErr := ctx.Err(); cErr != nil {
		return swarmruntime.WakeObservation{}, lsclient.SendMessageParams{}, contract.ActionResult{}, false, cErr
	}
	revDec := ls.reviewEligibilityLocked(wm, tk)
	if !revDec.Allowed {
		return swarmruntime.WakeObservation{}, lsclient.SendMessageParams{}, contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyRejected, Reason: contract.ReasonAuthorityExceeded,
			ReceiptRef: "eligibility:" + nonEmpty(revDec.Code, "denied"), RecordedAt: nowUTC,
		}, true, nil
	}
	entry := a.mgr.emitBoardLocked(
		ls,
		BoardKindChat,
		"review_wake",
		RoleCoordinator,
		tk.Name,
		"",
		"witness:"+tk.Name,
		"",
		"",
		"",
		fmt.Sprintf("Verify reported task %q (gen %d) as independent witness @%s [op=%s]", tk.Name, tk.Generation, wm.Name, materOpID),
		map[string]string{
			"silent":      "true",
			"task_name":   tk.Name,
			"witness":     wm.Name,
			"mater_op_id": materOpID,
		},
		wm.Name,
	)
	a.mgr.markDirtyLocked(ls)
	obs := swarmruntime.WakeObservation{
		Enrollment:     wm.CreatedAt,
		Kind:           swarmruntime.WakeDelivered,
		SwarmID:        swarmID,
		MemberName:     wm.Name,
		ConversationID: wm.ConversationID,
		ModelEnum:      wm.ModelEnum,
		Seq:            entry.Seq,
		Reason:         fmt.Sprintf("review:%s:gen=%d", tk.Name, tk.Generation),
		DeliveryKey:    materOpID,
	}
	msgParams := lsclient.SendMessageParams{
		CascadeID:       wm.ConversationID,
		Prompt:          fmt.Sprintf("Verify reported task %q (generation %d, report_hash=%s, op=%s) in swarm %s as independent witness @%s.", tk.Name, tk.Generation, tk.ReportHash, materOpID, swarmID, wm.Name) + revDec.Advice.Prompt(),
		PlanModel:       wm.ModelEnum,
		ClientMessageID: clientMsgID,
	}
	return obs, msgParams, contract.ActionResult{}, false, nil
}

func (a *localReviewAdapter) validateLiveLocalReviewLocked(
	ls *liveSwarm,
	swarmID, decisionID, actionID string,
	binding turnloopruntime.LocalReviewBinding,
	nowUTC time.Time,
) (contract.ActionResult, bool) {
	if ls.aggregate.Status() != SwarmStatusActive {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyStale, Reason: contract.ReasonStalePlanHead, RecordedAt: nowUTC,
		}, true
	}
	if ls.treeTracker != nil {
		if exceeded, reason := ls.treeTracker.IsBudgetExceeded(swarmID, a.mgr.usageTracker); exceeded {
			return contract.ActionResult{
				DecisionID: decisionID, ActionID: actionID,
				Status: contract.ApplyRejected, Reason: contract.ReasonBudgetExhausted,
				ReceiptRef: "budget:" + reason, RecordedAt: nowUTC,
			}, true
		}
	}
	tk := ls.aggregate.Task(binding.TaskName)
	if tk == nil {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyStale, Reason: contract.ReasonStalePlanHead, RecordedAt: nowUTC,
		}, true
	}
	if binding.TaskGeneration > 0 && tk.Generation != binding.TaskGeneration {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyStale, Reason: contract.ReasonStaleLeaseGeneration,
			ReceiptRef: fmt.Sprintf("stale-gen:%d!=%d", tk.Generation, binding.TaskGeneration), RecordedAt: nowUTC,
		}, true
	}
	if binding.TaskReportHash != "" && tk.ReportHash != binding.TaskReportHash {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyStale, Reason: contract.ReasonStalePlanHead, RecordedAt: nowUTC,
		}, true
	}
	if tk.Status == TaskStatusActive {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyStale, Reason: contract.ReasonStaleAuthority,
			ReceiptRef: "active-lease-running", RecordedAt: nowUTC,
		}, true
	}
	if tk.Status != TaskStatusReported && tk.Status != TaskStatusReviewed {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyApplied, Reason: contract.ReasonNoChange,
			ReceiptRef: "verify:none-pending", RecordedAt: nowUTC,
		}, true
	}
	if len(tk.RequiredWitnesses) != 1 || tk.RequiredWitnesses[0] != binding.WitnessName {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyRejected, Reason: contract.ReasonAuthorityExceeded,
			ReceiptRef: fmt.Sprintf("witness-set-changed:%v!=%s", tk.RequiredWitnesses, binding.WitnessName), RecordedAt: nowUTC,
		}, true
	}
	wm := ls.aggregate.Member(binding.WitnessName)
	am := ls.aggregate.Member(tk.Assignee)
	if wm == nil || wm.State == MemberStateKilled || !isTurnLoopManagedLocalVerifier(wm) {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyRejected, Reason: contract.ReasonAuthorityExceeded,
			ReceiptRef: "witness-ineligible", RecordedAt: nowUTC,
		}, true
	}
	if (binding.WitnessConvID != "" && wm.ConversationID != binding.WitnessConvID) ||
		(binding.WitnessEnrollmentNs > 0 && wm.CreatedAt.UnixNano() != binding.WitnessEnrollmentNs) {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyStale, Reason: contract.ReasonStaleWorkforceRev,
			ReceiptRef: "witness-enrollment-changed", RecordedAt: nowUTC,
		}, true
	}
	if err := reviewpolicy.ValidateAssignment(tk, binding.WitnessName); err != nil {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyRejected, Reason: contract.ReasonAuthorityExceeded,
			ReceiptRef: "assignment-invalid", RecordedAt: nowUTC,
		}, true
	}
	facts := reviewpolicy.IdentityFacts{
		Role:              wm.Role,
		RestrictedRole:    wm.Role == RolePlanner || IsAttenuatedSubRole(wm.Role),
		CrossTreeDisjoint: ls.isCrossTreeWitnessDisjointLocked(binding.WitnessName, wm.PublicID, wm.ConversationID, am),
	}
	if err := reviewpolicy.ValidateIdentity(tk.Name, binding.WitnessName, facts); err != nil {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyRejected, Reason: contract.ReasonAuthorityExceeded,
			ReceiptRef: "independence-violated", RecordedAt: nowUTC,
		}, true
	}
	if dec := ls.reviewEligibilityLocked(wm, tk); !dec.Allowed {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyRejected, Reason: contract.ReasonAuthorityExceeded,
			ReceiptRef: "eligibility:" + nonEmpty(dec.Code, "denied"), RecordedAt: nowUTC,
		}, true
	}
	return contract.ActionResult{}, false
}

func (a *localReviewAdapter) checkDirectSendEligibility(
	ls *liveSwarm,
	decisionID, actionID string,
	binding turnloopruntime.LocalReviewBinding,
	planModel string,
	nowUTC time.Time,
) (contract.ActionResult, bool) {
	if ls == nil {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyRejected, Reason: contract.ReasonAuthorityExceeded,
			ReceiptRef: "eligibility:swarm-unavailable", RecordedAt: nowUTC,
		}, true
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	tk := ls.aggregate.Task(binding.TaskName)
	wm := ls.aggregate.Member(binding.WitnessName)
	if tk == nil || wm == nil || wm.State == MemberStateKilled {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyRejected, Reason: contract.ReasonAuthorityExceeded,
			ReceiptRef: "eligibility:member-or-task-unavailable", RecordedAt: nowUTC,
		}, true
	}
	if dec := ls.reviewEligibilityLocked(wm, tk); !dec.Allowed {
		return contract.ActionResult{
			DecisionID: decisionID, ActionID: actionID,
			Status: contract.ApplyRejected, Reason: contract.ReasonAuthorityExceeded,
			ReceiptRef: "eligibility:" + nonEmpty(dec.Code, "denied"), RecordedAt: nowUTC,
		}, true
	}
	if pm := strings.TrimSpace(planModel); pm != "" && !strings.EqualFold(pm, strings.TrimSpace(wm.ModelEnum)) {
		if dec := ls.reviewEligibilityLocked(memberWithModelOverride(wm, pm, "", "", ""), tk); !dec.Allowed {
			return contract.ActionResult{
				DecisionID: decisionID, ActionID: actionID,
				Status: contract.ApplyRejected, Reason: contract.ReasonAuthorityExceeded,
				ReceiptRef: "eligibility:" + nonEmpty(dec.Code, "denied"), RecordedAt: nowUTC,
			}, true
		}
	}
	return contract.ActionResult{}, false
}

func (a *localReviewAdapter) checkLiveBudgetAndSwarmAuth(swarmID string) error {
	ls, err := a.mgr.getLive(swarmID)
	if err != nil {
		return err
	}
	if err := a.mgr.lockHydrated(ls); err != nil {
		return err
	}
	defer ls.mu.Unlock()
	if ls.aggregate.Status() != SwarmStatusActive {
		return turnloopruntime.ErrSwarmInactive
	}
	if ls.treeTracker != nil {
		if exceeded, reason := ls.treeTracker.IsBudgetExceeded(swarmID, a.mgr.usageTracker); exceeded {
			return fmt.Errorf("%w: %s", contract.ErrAuthorityDenied, reason)
		}
	}
	return nil
}

func (a *localReviewAdapter) hasWakeCapacityLocked() bool {
	if a.ctrl == nil {
		return true
	}
	a.ctrl.mu.Lock()
	over := a.ctrl.poolOverride
	a.ctrl.mu.Unlock()
	if over != nil && (over.Cordoned || over.Pressure.PauseStarts ||
		(over.Envelope.CPUMilli > 0 && over.Free.CPUMilli <= 0) ||
		(over.Envelope.MemoryMiB > 0 && over.Free.MemoryMiB <= 0)) {
		return false
	}
	return true
}

func (a *localReviewAdapter) nowUTC() time.Time {
	if a != nil && a.ctrl != nil && a.ctrl.clk != nil {
		return a.ctrl.clk.NowUTC()
	}
	if a != nil && a.mgr != nil {
		return a.mgr.nowForLineage().UTC()
	}
	return time.Now().UTC()
}

func verificationTaskNamesFromAction(action contract.Action) []string {
	var out []string
	if subj := strings.TrimSpace(action.Subject.TaskName); subj != "" {
		out = append(out, subj)
	}
	for _, tn := range action.Params.ReviewTaskNames {
		if c := strings.TrimSpace(tn); c != "" && !slices.Contains(out, c) {
			out = append(out, c)
		}
	}
	return out
}

func singleTaskNameFromAction(action contract.Action) (string, error) {
	subj := strings.TrimSpace(action.Subject.TaskName)
	var list []string
	for _, tn := range action.Params.ReviewTaskNames {
		if c := strings.TrimSpace(tn); c != "" {
			list = append(list, c)
		}
	}
	if len(list) > 1 {
		return "", fmt.Errorf("multi-task verification (%d tasks) not allowed", len(list))
	}
	if len(list) == 1 && subj != "" && list[0] != subj {
		return "", fmt.Errorf("subject task %q does not match review_task_names %q", subj, list[0])
	}
	if len(list) == 1 {
		return list[0], nil
	}
	if subj != "" {
		return subj, nil
	}
	return "", errors.New("verification action missing resolved target task")
}

// LocalReviewActuator returns the TurnLoop actuator boundary honoring opt-in
// N04 local-review invariants when enabled (falling back to c otherwise).
func (c *TurnLoopController) LocalReviewActuator() turnloopruntime.Actuator {
	if c != nil && c.localReview != nil {
		return c.localReview
	}
	return c
}

// LocalReviewAuthorizer returns the TurnLoop authorizer boundary honoring
// opt-in N04 local-review invariants when enabled (falling back to c otherwise).
func (c *TurnLoopController) LocalReviewAuthorizer() turnloopruntime.ActionAuthorizer {
	if c != nil && c.localReview != nil {
		return c.localReview
	}
	return c
}

// SettleVerifiedLocalReviewReceipt forwards a late verified receiver receipt
// into runtime.Service, which enforces exact full immutable identity, canonical
// client_message_id, matching precomputed receipt_digest, and confirmation
// against the receiver-owned durable store even if new authorization checks
// would fail.
func (c *TurnLoopController) SettleVerifiedLocalReviewReceipt(ctx context.Context, rc turnloopruntime.LocalReviewReceipt) error {
	if c == nil || c.svc == nil || c.localReview == nil {
		return ErrTurnLoopDisabled
	}
	return c.svc.SettleVerifiedLocalReviewReceipt(ctx, rc)
}

// ReconcileLocalReviews drains and reconciles held/pending candidate local
// reviews across all swarms on c.
func (c *TurnLoopController) ReconcileLocalReviews(ctx context.Context) (turnloopruntime.RecoverySummary, error) {
	if c == nil || c.svc == nil {
		return turnloopruntime.RecoverySummary{}, ErrTurnLoopDisabled
	}
	return c.svc.ReconcileLocalReviews(ctx)
}
