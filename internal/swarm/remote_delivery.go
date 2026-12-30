package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
)

const (
	boardActionRemoteDispatchFailed      = "remote_dispatch_failed"
	boardActionRemoteDispatchInterrupted = "remote_dispatch_interrupted"
	boardActionRestartRecovery           = "restart_recovery"
	boardAuthorSystem                    = "system"
)

func isActionableSystemHazardAction(action string) bool {
	result, err := RecoveryActionableHazard(RecoveryActionableHazardInput{Action: faritext.Exact(action)})
	return err == nil && result.Actionable
}

type remoteChildGrantEnvelope struct {
	Grant          *DelegationGrant          `json:"grant"`
	ProtectedScope modelguide.ProtectedScope `json:"protected_scope"`
	PolicySHA      string                    `json:"policy_sha256"`
}

// prepareRemoteChildDelegation verifies parent eligibility, protected scope, and
// active PolicySHA before forwarding a signed DelegationGrant to a remote peer.
// Wrapping under "grant" stays compatible with comlinkbridge's parseChildDispatchPayload
// without mutating the signed DelegationGrant bytes.
func (m *Manager) prepareRemoteChildDelegation(peer, parentSwarmID, parentTaskName string, grant DelegationGrant) (remoteChildGrantEnvelope, error) {
	if m == nil {
		return remoteChildGrantEnvelope{}, errors.New("swarm manager unavailable")
	}
	policySHA := modelguide.EligibilityPolicySHA()
	if policySHA == "" || modelguide.Err() != nil || modelguide.Active() == nil {
		return remoteChildGrantEnvelope{}, fmt.Errorf("remote child delegation blocked: %s (policy unavailable)", modelguide.OutcomeHoldUnresolvedFacts)
	}
	grantCopy := grant
	if malformed, expired, _ := checkGrantExpiry(&grantCopy, m.nowForLineage().UTC()); malformed || expired {
		return remoteChildGrantEnvelope{}, fmt.Errorf("remote child delegation blocked: delegation grant expiry invalid or expired")
	}
	parent, err := m.getLiveRaw(parentSwarmID)
	if err != nil {
		return remoteChildGrantEnvelope{}, err
	}
	m.refreshChildEligibilitySnapshot(parent)
	if err := m.rlockHydrated(parent); err != nil {
		return remoteChildGrantEnvelope{}, err
	}
	defer parent.mu.RUnlock()

	var parentTask *TaskRecord
	if tn := sanitizeName(parentTaskName); tn != "" {
		parentTask = parent.aggregate.Task(tn)
	}
	opt := parent.eligibilityOptionsForTaskLocked(nil, parentTask)
	parentScope := inheritedProtectedScope(opt.Lineage, opt.ParentScope)
	if parentTask != nil {
		parentScope = unionScopeWithoutReadOnly(parentScope, classifyTaskRecordScope(parentTask, false))
	}
	if len(grant.PathEnvelope) > 0 || strings.TrimSpace(parentTaskName) != "" {
		parentScope = unionScopeWithoutReadOnly(parentScope, inheritedProtectedScope(&SwarmLineage{
			DelegationGrant: &grantCopy,
			ParentTaskName:  parentTaskName,
		}, defaultClassifiedScope()))
	}
	if !parentScope.Classified || parentScope.MLUnknown {
		return remoteChildGrantEnvelope{}, checkEligibility(unresolvedEligibilityDecision(parentScope, "parent scope unclassified or ml_unknown"), "delegation")
	}
	peer = strings.TrimSpace(peer)
	if isProtectedScope(parentScope) && peer == "" {
		return remoteChildGrantEnvelope{}, fmt.Errorf("remote child delegation blocked: %s (remote peer required for protected scope)", modelguide.OutcomeHoldUnattested)
	}
	if parentTask != nil && parentTask.Assignee != "" {
		if am := parent.aggregate.Member(parentTask.Assignee); am != nil && am.State != MemberStateKilled {
			dec := parent.eligibilityForTaskLocked(am, parentTask)
			if !dec.Allowed || dec.PolicySHA != policySHA {
				if !dec.Allowed {
					return remoteChildGrantEnvelope{}, checkEligibility(dec, RoleWorker)
				}
				return remoteChildGrantEnvelope{}, errors.New("remote child delegation blocked: eligibility policy_sha256 mismatch")
			}
		}
	}
	if coord := parent.aggregate.Member(RoleCoordinator); coord != nil && coord.State != MemberStateKilled && isProtectedScope(parentScope) {
		if strings.TrimSpace(coord.ModelEnum) != "" || strings.TrimSpace(coord.ModelLabel) != "" || isAnthropicMember(coord) {
			dec := parent.eligibilityForTaskLocked(coord, parentTask)
			if !dec.Allowed || dec.PolicySHA != policySHA {
				if !dec.Allowed {
					return remoteChildGrantEnvelope{}, checkEligibility(dec, RoleCoordinator)
				}
				return remoteChildGrantEnvelope{}, errors.New("remote child delegation blocked: eligibility policy_sha256 mismatch")
			}
		}
	}
	delOpt := opt
	delOpt.ParentScope = parentScope
	delOpt.Provenance = &modelguide.ProvenanceFacts{
		Source: "swarm", Origin: "comlink_child_delegation",
		Classified: parentScope.Classified, IdentityVerified: true,
		BoundaryAvailable: true, Remote: true, PeerVerified: peer != "",
	}
	delOpt.Policy = &modelguide.PolicyFacts{
		PolicySHA: policySHA, ExpectedPolicySHA: policySHA, ConstraintsOK: true,
	}
	if dec := evaluateEligibilityDecision(modelGuideWork(RolePlanner, "", true, parentTaskName), nil, nil, delOpt, "default"); !dec.Allowed {
		return remoteChildGrantEnvelope{}, checkEligibility(dec, "delegation")
	}
	return remoteChildGrantEnvelope{
		Grant:          &grantCopy,
		ProtectedScope: cloneProtectedScope(parentScope),
		PolicySHA:      policySHA,
	}, nil
}

// Snapshots passed to the transport belong to this delivery. Every retry is
// fenced by the live task generation, member enrollment, model, and PolicySHA.
func (m *Manager) dispatchRemote(ls *liveSwarm, task *TaskRecord, mem *MemberRecord, review bool, send func(context.Context) error) {
	m.dispatchRemoteWithPolicySHA(ls, task, mem, review, modelguide.EligibilityPolicySHA(), send)
}

func (m *Manager) dispatchRemoteWithPolicySHA(ls *liveSwarm, task *TaskRecord, mem *MemberRecord, review bool, expectedPolicySHA string, send func(context.Context) error) {
	if m == nil || ls == nil || task == nil || mem == nil || send == nil {
		return
	}
	expectedModelSHA := claimModelSHA256(mem)
	expectedModelEnum, expectedModelLabel, expectedModelRequested := mem.ModelEnum, mem.ModelLabel, mem.ModelRequested
	m.deliveries.Go(func(ctx context.Context) {
		validLocked := func() bool {
			if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
				return false
			}
			curPolicySHA := modelguide.EligibilityPolicySHA()
			if expectedPolicySHA == "" || curPolicySHA == "" || curPolicySHA != expectedPolicySHA || modelguide.Err() != nil || modelguide.Active() == nil {
				return false
			}
			enrolled := ls.aggregate.Member(mem.Name)
			cur := ls.aggregate.Task(task.Name)
			if cur == nil || cur.Generation != task.Generation || enrolled == nil ||
				!lifecycle.ObserveEnrollment(mem).Matches(enrolled) || enrolled.State == MemberStateKilled {
				return false
			}
			if enrolled.Transport != TransportExec {
				if claimModelSHA256(enrolled) != expectedModelSHA ||
					enrolled.ModelEnum != expectedModelEnum ||
					enrolled.ModelLabel != expectedModelLabel ||
					enrolled.ModelRequested != expectedModelRequested {
					return false
				}
			}
			if review {
				if cur.Status != TaskStatusReported || cur.ReportHash != task.ReportHash ||
					!slices.Contains(cur.RequiredWitnesses, mem.Name) ||
					slices.ContainsFunc(cur.Reviews, func(r ReviewRecord) bool { return r.Witness == mem.Name }) {
					return false
				}
				dec := ls.reviewEligibilityLocked(enrolled, cur)
				return dec.Allowed && dec.PolicySHA == curPolicySHA
			}
			if cur.Status != TaskStatusActive || cur.Assignee != mem.Name {
				return false
			}
			if !cur.ModelGuide.Allowed && (cur.ModelGuide.Model != "" || cur.ModelGuide.Reason != "" || cur.ModelGuide.Digest != "") {
				return false
			}
			if enrolled.Transport != TransportExec && cur.ClaimModelSHA256 != "" && cur.ClaimModelSHA256 != claimModelSHA256(enrolled) {
				return false
			}
			dec := ls.eligibilityForTaskLocked(enrolled, cur)
			return dec.Allowed && dec.PolicySHA == curPolicySHA
		}
		valid := func() bool {
			m.refreshChildEligibilitySnapshot(ls)
			ls.mu.RLock()
			defer ls.mu.RUnlock()
			return validLocked()
		}
		attempts, err := swarmruntime.RetryRemoteWithPolicy(ctx, valid, send, isNonRetryableRemoteDispatchErr)
		if err == nil {
			return
		}
		if ctx.Err() != nil {
			guidance := "Remote dispatch was interrupted before sending during shutdown. Inspect the destination and swarm status before reassigning."
			if attempts > 0 {
				guidance = fmt.Sprintf("Remote dispatch was interrupted during shutdown after %d attempt(s). Delivery outcome is unknown; retain the lease and reconcile with the peer before reassigning.", attempts)
			}
			text := fmt.Sprintf("@coordinator %s Task %q, generation %d, member @%s.", guidance, task.Name, task.Generation, mem.Name)
			reason := fmt.Sprintf("remote dispatch interrupted for task %q (gen %d, @%s)", task.Name, task.Generation, mem.Name)
			actionPrompt := fmt.Sprintf("- [REMOTE DISPATCH INTERRUPTED] %s Check `nex_swarm_status(swarm_id=%q)` and peer state before reassigning.", guidance, ls.swarmID)
			m.recordRemoteDispatchHazard(ls, task, mem, review, validLocked, boardActionRemoteDispatchInterrupted, "interrupted", attempts, text, reason, actionPrompt, true, true)
			return
		}
		if attempts <= 0 {
			attempts = 1
		}
		outcome := "failed"
		guidance := fmt.Sprintf("Remote dispatch failed after %d attempt(s). Inspect the destination before reassigning.", attempts)
		if swarmruntime.OutcomeUnknown(err) {
			outcome = "outcome_unknown"
			guidance = fmt.Sprintf("Delivery outcome unknown after %d attempt(s). Retain the lease and reconcile the original operation with the peer.", attempts)
		}
		text := fmt.Sprintf("@coordinator %s Task %q, generation %d, member @%s: %v", guidance, task.Name, task.Generation, mem.Name, err)
		reason := fmt.Sprintf("remote dispatch %s for task %q (gen %d, @%s)", outcome, task.Name, task.Generation, mem.Name)
		actionPrompt := fmt.Sprintf("- [REMOTE DISPATCH %s] Task %q (gen=%d, member=@%s): %s Error: %v. Inspect board hazards and resolve or reassign explicitly.",
			outcome, task.Name, task.Generation, mem.Name, guidance, err)
		m.recordRemoteDispatchHazard(ls, task, mem, review, validLocked, boardActionRemoteDispatchFailed, outcome, attempts, text, reason, actionPrompt, false, false)
	})
}

func (m *Manager) recordRemoteDispatchHazard(
	ls *liveSwarm,
	task *TaskRecord,
	mem *MemberRecord,
	review bool,
	validLocked func() bool,
	action string,
	outcome string,
	attempts int,
	text string,
	reason string,
	actionPrompt string,
	skipSchedule bool,
	flushNow bool,
) {
	var (
		wake     *wakeRequest
		boardSeq uint64
	)
	ls.mu.Lock()
	if !validLocked() {
		ls.mu.Unlock()
		return
	}
	entry, err := m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   action,
		Author:   boardAuthorSystem,
		Mentions: []string{RoleCoordinator},
		TaskName: task.Name,
		Channel:  DefaultChannelHazards,
		Intent:   BoardIntentRequestReply,
		Text:     text,
		Meta: map[string]string{
			"task_name":  task.Name,
			"generation": strconv.FormatUint(task.Generation, 10),
			"member":     mem.Name,
			"review":     strconv.FormatBool(review),
			"attempts":   strconv.Itoa(attempts),
			"outcome":    outcome,
		},
	})
	if err != nil {
		ls.mu.Unlock()
		return
	}
	boardSeq = entry.Seq
	now := m.nowForLineage().UTC()
	ls.aggregate.Touch(now)
	ls.dirtySet.MarkMeta()
	closing := m.closing.Load()
	if coord := ls.aggregate.Member(RoleCoordinator); coord != nil && coord.State != MemberStateKilled && coord.ConversationID != "" {
		ls.aggregate.ApplyWakeDeferred(lifecycle.WakeDeferredCommand{
			Member: lifecycle.MemberIdentity{Name: RoleCoordinator, ConversationID: coord.ConversationID},
			Seq:    entry.Seq,
		})
		ls.dirtySet.MarkMember(RoleCoordinator)
		if !skipSchedule && !closing {
			wake = &wakeRequest{
				swarmID:      ls.swarmID,
				memberName:   RoleCoordinator,
				convID:       coord.ConversationID,
				modelEnum:    coord.ModelEnum,
				seq:          entry.Seq,
				reason:       reason,
				actionPrompt: actionPrompt,
				urgent:       true,
				commitment:   true,
			}
		}
	}
	m.markDirtyLocked(ls)
	if flushNow || closing {
		_ = ls.flushDirtyLocked()
	}
	ls.mu.Unlock()

	if wake != nil {
		m.scheduleEligibleWake(*wake)
	}
	if !closing {
		m.notifyChange(ls.swarmID, boardSeq)
	}
}
