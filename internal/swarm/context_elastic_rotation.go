package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nexum/v3/nex"
)

// PrepareRotationRequest captures all inputs required to stage phase 1
// (Prepare -> Validate -> AtomicBind -> Release/Abandon) of a worker rotation.
type PrepareRotationRequest struct {
	SwarmID                  string
	TaskName                 string
	MemberName               string
	Role                     string
	OldConvID                string
	FreshConvID              string
	TaskGen                  uint64
	PlanHead                 string
	AuthorityEpoch           uint64
	Arm                      contextelastic.ArmID
	PolicyRevision           string
	ConstraintSummaries      []string
	ActiveScopeRefs          []contextelastic.ScopeHandle
	AcceptedOutputRefs       []string
	OpenProblems             []string
	DependencyVersions       map[string]uint64
	NextAction               string
	VerificationRequirements []string
	Preconditions            contextelastic.RotationPreconditions
	Now                      time.Time
	CleanupFresh             func(ctx context.Context, freshConvID string)
}

// RotationAttempt tracks an active or completed two-phase rotation attempt.
type RotationAttempt struct {
	AttemptID       string
	MemberKey       string
	SwarmID         string
	TaskName        string
	MemberName      string
	OldConvID       string
	FreshConvID     string
	ActiveConvID    string
	Handoff         contextelastic.SessionHandoff
	Machine         *contextelastic.RotationStateMachine
	GateTicket      *ContextActionTicket
	OrphanCleaned   bool
	DuplicateCheck  uint64
	cleanupFresh    func(ctx context.Context, freshConvID string)
	releasedOrAbort bool
}

// WorkerRotationController coordinates two-phase worker rotation backed by
// contextelastic.RotationStateMachine and ContextActionGate, guaranteeing zero
// orphaned fresh sessions and zero dual-bound workers.
type WorkerRotationController struct {
	mu           sync.Mutex
	gate         *ContextActionGate
	seq          uint64
	attempts     map[string]*RotationAttempt
	activeByKey  map[string]*RotationAttempt
	activeSession map[string]string
	orphanLog    []string
}

// NewWorkerRotationController creates a rotation controller bound to gate.
func NewWorkerRotationController(gate *ContextActionGate) *WorkerRotationController {
	return &WorkerRotationController{
		gate:          gate,
		attempts:      make(map[string]*RotationAttempt),
		activeByKey:   make(map[string]*RotationAttempt),
		activeSession: make(map[string]string),
	}
}

func rotationMemberKey(swarmID, memberName string) string {
	return fmt.Sprintf("%s:%s", swarmID, normalizeMemberName(memberName))
}

func sanitizeRotationOpaqueToken(prefix, raw string) string {
	return contextelastic.OpaqueToken(prefix, raw, false)
}

// Prepare stages phase 1 of worker rotation at a fenced clean boundary.
// If any check fails, the gate ticket is released and CleanupFresh is called
// so no orphaned fresh session remains.
func (c *WorkerRotationController) Prepare(req PrepareRotationRequest) (*RotationAttempt, error) {
	if strings.TrimSpace(req.FreshConvID) == "" || strings.TrimSpace(req.OldConvID) == "" {
		return nil, fmt.Errorf("%w: old and fresh session IDs are required", contextelastic.ErrInvalidRecord)
	}
	if req.FreshConvID == req.OldConvID {
		return nil, fmt.Errorf("%w: fresh_conv_id must differ from old_conv_id", contextelastic.ErrPolicyDenied)
	}
	if req.Now.IsZero() {
		req.Now = time.Now().UTC()
	}

	mKey := rotationMemberKey(req.SwarmID, req.MemberName)
	c.mu.Lock()
	if cur := c.activeByKey[mKey]; cur != nil && !cur.releasedOrAbort {
		c.mu.Unlock()
		if req.CleanupFresh != nil {
			req.CleanupFresh(context.Background(), req.FreshConvID)
		}
		return nil, fmt.Errorf("%w: concurrent rotation already in progress for %s", contextelastic.ErrInvalidTransition, mKey)
	}
	c.seq++
	seq := c.seq
	c.mu.Unlock()

	ticket, reason, err := c.gate.TryAcquire(ActionOwnerRotation, contextelastic.ActionRotate, fmt.Sprintf("rot_%d", seq), ContextActionPreconditions{
		SwarmID:             req.SwarmID,
		TaskName:            req.TaskName,
		MemberName:          req.MemberName,
		ConvID:              req.OldConvID,
		Role:                req.Role,
		Arm:                 req.Arm,
		Generation:          max(uint64(1), req.TaskGen),
		PolicyRevision:      req.PolicyRevision,
		ReportingWork:       req.Preconditions.PendingReport,
		Reported:            req.Preconditions.PendingReport,
		PendingReviewOrVote: req.Preconditions.PendingReviewOrVote,
		Streaming:           req.Preconditions.Streaming,
	})
	if err != nil || ticket == nil {
		if req.CleanupFresh != nil {
			req.CleanupFresh(context.Background(), req.FreshConvID)
		}
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: gate refused rotation (%s)", contextelastic.ErrPolicyDenied, reason)
	}

	scopeToken := sanitizeRotationOpaqueToken("scope", req.SwarmID)
	oldSessToken := sanitizeRotationOpaqueToken("sess", req.OldConvID)
	freshSessToken := sanitizeRotationOpaqueToken("sess", req.FreshConvID)
	taskToken := sanitizeRotationOpaqueToken("task", req.TaskName)
	planHead := req.PlanHead
	if planHead == "" {
		planHead = sanitizeRotationOpaqueToken("plan", "head")
	} else {
		planHead = sanitizeRotationOpaqueToken("plan", planHead)
	}
	epoch := max(uint64(1), req.AuthorityEpoch)

	pre := req.Preconditions
	pre.CurrentPlanHead = planHead
	pre.CurrentEpoch = epoch

	constraints := req.ConstraintSummaries
	if len(constraints) == 0 {
		constraints = []string{"preserve_owned_paths_and_verified_artifacts"}
	}
	verReqs := req.VerificationRequirements
	if len(verReqs) == 0 {
		verReqs = []string{"independent_witness_review_on_report"}
	}
	nextAction := strings.TrimSpace(req.NextAction)
	if nextAction == "" {
		nextAction = "claim_and_execute_next_ready_task"
	}

	refs := make([]contextelastic.ScopeHandle, len(req.ActiveScopeRefs))
	copy(refs, req.ActiveScopeRefs)
	for i := range refs {
		refs[i].ScopeID = scopeToken
	}

	handoff := contextelastic.SessionHandoff{
		SchemaVersion:            contextelastic.SchemaVersion,
		HandoffID:                fmt.Sprintf("hoff_%d", seq),
		ScopeID:                  scopeToken,
		FromSessionIncarnation:   oldSessToken,
		TaskID:                   taskToken,
		TaskGeneration:           max(uint64(1), req.TaskGen),
		PlanHead:                 planHead,
		AuthorityEpoch:           epoch,
		ConstraintSummaries:      constraints,
		ActiveScopeRefs:          refs,
		AcceptedOutputRefs:       req.AcceptedOutputRefs,
		OpenProblems:             req.OpenProblems,
		DependencyVersions:       req.DependencyVersions,
		NextAction:               nextAction,
		VerificationRequirements: verReqs,
		CreatedAt:                req.Now,
	}
	if err := handoff.Seal(); err != nil {
		c.gate.Release(ticket)
		if req.CleanupFresh != nil {
			req.CleanupFresh(context.Background(), req.FreshConvID)
		}
		return nil, err
	}

	sm := contextelastic.NewRotationStateMachine()
	if err := sm.Prepare(handoff, freshSessToken, pre); err != nil {
		c.gate.Release(ticket)
		if req.CleanupFresh != nil {
			req.CleanupFresh(context.Background(), req.FreshConvID)
		}
		return nil, err
	}

	attempt := &RotationAttempt{
		AttemptID:    fmt.Sprintf("rot_attempt_%d", seq),
		MemberKey:    mKey,
		SwarmID:      req.SwarmID,
		TaskName:     req.TaskName,
		MemberName:   normalizeMemberName(req.MemberName),
		OldConvID:    req.OldConvID,
		FreshConvID:  req.FreshConvID,
		ActiveConvID: req.OldConvID,
		Handoff:      handoff,
		Machine:      sm,
		GateTicket:   ticket,
		cleanupFresh: req.CleanupFresh,
	}

	c.mu.Lock()
	c.attempts[attempt.AttemptID] = attempt
	c.activeByKey[mKey] = attempt
	c.activeSession[mKey] = req.OldConvID
	c.mu.Unlock()
	return attempt, nil
}

// Validate advances attempt from RotationPrepared to RotationValidated after
// verifying reconstruction and confirming the gate commit fence still holds.
func (c *WorkerRotationController) Validate(
	ctx context.Context,
	attemptID string,
	check contextelastic.HandoffReconstructionCheck,
	pre contextelastic.RotationPreconditions,
	liveGen uint64,
	reported bool,
) error {
	c.mu.Lock()
	att := c.attempts[attemptID]
	if att == nil || att.releasedOrAbort {
		c.mu.Unlock()
		return fmt.Errorf("%w: rotation attempt %q not active", contextelastic.ErrInvalidTransition, attemptID)
	}
	if check.Digest == "" {
		check.Digest = att.Handoff.Digest
	}
	if check.TaskID == "" {
		check.TaskID = att.Handoff.TaskID
	}
	if check.TaskGeneration == 0 {
		check.TaskGeneration = att.Handoff.TaskGeneration
	}
	check.PlanHead = att.Handoff.PlanHead
	check.AuthorityEpoch = att.Handoff.AuthorityEpoch
	if len(check.VerificationReqs) == 0 {
		check.VerificationReqs = att.Handoff.VerificationRequirements
	}
	if len(check.AcceptedOutputRefs) == 0 && len(att.Handoff.AcceptedOutputRefs) > 0 {
		check.AcceptedOutputRefs = att.Handoff.AcceptedOutputRefs
	}
	pre.CurrentPlanHead = att.Handoff.PlanHead
	pre.CurrentEpoch = att.Handoff.AuthorityEpoch
	okFence, reason := c.gate.VerifyCommitFence(att.GateTicket, liveGen, reported || pre.PendingReport, pre.PendingReviewOrVote, pre.Streaming)
	if !okFence {
		c.abandonLocked(ctx, att, reason)
		c.mu.Unlock()
		return fmt.Errorf("%w: validate fenced (%s)", contextelastic.ErrPolicyDenied, reason)
	}
	if err := att.Machine.Validate(check, pre); err != nil {
		c.abandonLocked(ctx, att, contextelastic.ReasonAuthorityDenied)
		c.mu.Unlock()
		return err
	}
	c.mu.Unlock()
	return nil
}

// AtomicBind atomically rebinds the member from OldConvID to FreshConvID for
// nextTaskID/nextTaskGen, or cleanly abandons with zero orphaned fresh session.
func (c *WorkerRotationController) AtomicBind(
	ctx context.Context,
	attemptID string,
	nextTaskID string,
	nextTaskGen uint64,
	pre contextelastic.RotationPreconditions,
	liveGen uint64,
	reported bool,
) error {
	c.mu.Lock()
	att := c.attempts[attemptID]
	if att == nil || att.releasedOrAbort {
		c.mu.Unlock()
		return fmt.Errorf("%w: rotation attempt %q not active", contextelastic.ErrInvalidTransition, attemptID)
	}
	if pre.CurrentPlanHead == "" {
		pre.CurrentPlanHead = att.Handoff.PlanHead
	} else {
		pre.CurrentPlanHead = sanitizeRotationOpaqueToken("plan", pre.CurrentPlanHead)
	}
	if pre.CurrentEpoch == 0 {
		pre.CurrentEpoch = att.Handoff.AuthorityEpoch
	}
	okFence, reason := c.gate.VerifyCommitFence(att.GateTicket, liveGen, reported || pre.PendingReport, pre.PendingReviewOrVote, pre.Streaming)
	if !okFence {
		c.abandonLocked(ctx, att, reason)
		c.mu.Unlock()
		return fmt.Errorf("%w: atomic bind fenced (%s)", contextelastic.ErrPolicyDenied, reason)
	}
	boundTask := sanitizeRotationOpaqueToken("task", nextTaskID)
	if err := att.Machine.AtomicBind(boundTask, nextTaskGen, pre); err != nil {
		c.abandonLocked(ctx, att, contextelastic.ReasonStaleRevision)
		c.mu.Unlock()
		return err
	}
	att.ActiveConvID = att.FreshConvID
	c.activeSession[att.MemberKey] = att.FreshConvID
	c.mu.Unlock()
	return nil
}

// Release completes the rotation cleanly, committing the EffectReceipt and
// releasing the single-owner gate lock while keeping only FreshConvID bound.
func (c *WorkerRotationController) Release(ctx context.Context, attemptID string) error {
	c.mu.Lock()
	att := c.attempts[attemptID]
	if att == nil || att.releasedOrAbort {
		c.mu.Unlock()
		return fmt.Errorf("%w: rotation attempt %q not active", contextelastic.ErrInvalidTransition, attemptID)
	}
	if err := att.Machine.Release(); err != nil {
		c.abandonLocked(ctx, att, contextelastic.ReasonAuthorityDenied)
		c.mu.Unlock()
		return err
	}
	att.releasedOrAbort = true
	if c.activeByKey[att.MemberKey] == att {
		delete(c.activeByKey, att.MemberKey)
	}
	c.activeSession[att.MemberKey] = att.FreshConvID
	ticket := att.GateTicket
	c.mu.Unlock()

	c.gate.CommitAndRelease(ticket, &contextelastic.EffectReceipt{
		SchemaVersion:      contextelastic.SchemaVersion,
		ReceiptID:          fmt.Sprintf("rcpt_%s", attemptID),
		DecisionID:         nonEmpty(ticket.DecisionID, attemptID),
		ScopeID:            nonEmpty(att.SwarmID, "scope_default"),
		Action:             contextelastic.ActionRotate,
		State:              contextelastic.EffectConfirmed,
		Reason:             contextelastic.ReasonOK,
		Mode:               contextelastic.ModeActive,
		Arm:                orDefaultArm(ticket.Arm),
		HostSurface:        contextelastic.HostAntigravity,
		Metering:           contextelastic.MeteringToken,
		Source:             "swarm_rotation_controller",
		ObservationHorizon: "immediate",
		RecordedAt:         time.Now().UTC(),
	})
	return nil
}

// Abandon cancels an in-flight rotation attempt and guarantees cleanup of the
// unused fresh session so no orphaned worker remains.
func (c *WorkerRotationController) Abandon(ctx context.Context, attemptID string, reason contextelastic.ReasonCode) error {
	c.mu.Lock()
	att := c.attempts[attemptID]
	if att == nil || att.releasedOrAbort {
		c.mu.Unlock()
		return nil
	}
	c.abandonLocked(ctx, att, reason)
	c.mu.Unlock()
	return nil
}

func (c *WorkerRotationController) abandonLocked(ctx context.Context, att *RotationAttempt, reason contextelastic.ReasonCode) {
	if att == nil || att.releasedOrAbort {
		return
	}
	_ = att.Machine.Abandon(reason)
	att.releasedOrAbort = true
	att.ActiveConvID = att.OldConvID
	if c.activeByKey[att.MemberKey] == att {
		delete(c.activeByKey, att.MemberKey)
	}
	c.activeSession[att.MemberKey] = att.OldConvID
	if !att.OrphanCleaned {
		att.OrphanCleaned = true
		c.orphanLog = append(c.orphanLog, att.FreshConvID)
		if att.cleanupFresh != nil {
			if ctx == nil {
				ctx = context.Background()
			}
			att.cleanupFresh(ctx, att.FreshConvID)
		}
	}
	if att.GateTicket != nil {
		c.gate.CommitAndRelease(att.GateTicket, &contextelastic.EffectReceipt{
			SchemaVersion:      contextelastic.SchemaVersion,
			ReceiptID:          fmt.Sprintf("rcpt_abort_%s", att.AttemptID),
			DecisionID:         nonEmpty(att.GateTicket.DecisionID, att.AttemptID),
			ScopeID:            nonEmpty(att.SwarmID, "scope_default"),
			Action:             contextelastic.ActionRotate,
			State:              contextelastic.EffectStale,
			Reason:             reason,
			Mode:               contextelastic.ModeActive,
			Arm:                orDefaultArm(att.GateTicket.Arm),
			HostSurface:        contextelastic.HostAntigravity,
			Metering:           contextelastic.MeteringToken,
			Source:             "swarm_rotation_controller",
			ObservationHorizon: "immediate",
			RecordedAt:         time.Now().UTC(),
		})
	}
}

// ActiveSessionForMember returns the single currently bound conversation ID for
// (swarmID, memberName).
func (c *WorkerRotationController) ActiveSessionForMember(swarmID, memberName string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.activeSession[rotationMemberKey(swarmID, memberName)]
}

// ActiveAttempts returns the count of non-terminal active rotation attempts.
func (c *WorkerRotationController) ActiveAttempts() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.activeByKey)
}

// CheckRotationPreconditionsFromSwarm inspects a live swarm aggregate (caller must
// hold ls.mu.RLock/Lock or call with snapshot) to populate RotationPreconditions,
// failing closed if the member has pending reviews, open Accord ballots, or other leases.
func CheckRotationPreconditionsFromSwarmLocked(ls *liveSwarm, mem *MemberRecord, rec *TaskRecord, atIdle, streaming, atomicBind, reversible bool) contextelastic.RotationPreconditions {
	var pendingReport bool
	var pendingReviewOrVote bool
	var otherLeases bool
	if ls != nil && ls.aggregate.Hydrated() && mem != nil {
		normMem := normalizeMemberName(mem.Name)
		for _, tn := range ls.aggregate.TaskOrder() {
			t := ls.aggregate.Task(tn)
			if t == nil {
				continue
			}
			if t.Assignee == normMem && t.Status == TaskStatusActive {
				if rec == nil || t.Name != rec.Name {
					otherLeases = true
				}
			}
			if t.Assignee == normMem && t.Status == TaskStatusReported {
				pendingReport = true
			}
			if (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) && slices.Contains(t.RequiredWitnesses, normMem) && !hasMemberReviewedTask(t, normMem) {
				pendingReviewOrVote = true
			}
		}
		for _, gid := range ls.aggregate.Accords().Order() {
			ac := ls.aggregate.Accords().Record(gid)
			if ac != nil && ac.Phase == nex.AccordPhaseOpen && slices.Contains(ac.Voters, normMem) &&
				!slices.ContainsFunc(ac.Ballots, func(b AccordBallotRecord) bool { return b.Voter == normMem }) {
				pendingReviewOrVote = true
			}
		}
	}
	return contextelastic.RotationPreconditions{
		AtIdleBoundary:      atIdle,
		Streaming:           streaming,
		PendingReport:       pendingReport,
		PendingReviewOrVote: pendingReviewOrVote,
		OtherActiveLeases:   otherLeases,
		SupportedAtomicBind: atomicBind,
		ReversibleRoute:     reversible,
	}
}
