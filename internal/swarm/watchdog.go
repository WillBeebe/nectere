package swarm

import (
	"context"
	"fmt"
	"github.com/WillBeebe/nectere/internal/lsclient"
	swarmruntime "github.com/WillBeebe/nectere/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/internal/swarm/runtime/host"
	"strings"
	"time"
)

const (
	// defaultWatchdogSupervisorModel uses dynamic Flash Lite (with quota spillover to flash-next)
	// for fast, ultra-low-cost ask_question interception.
	defaultWatchdogSupervisorModel        = "flash-lite"
	defaultWitnessStallTimeout            = 45 * time.Second
	defaultWitnessEscalateTimeout         = 90 * time.Second
	defaultRemoteWitnessEscalateTimeout   = 10 * time.Minute // remote Comlink verifiers lack local LS trajectories and may queue behind 20+ concurrent reviews; never kill healthy online hub verifiers at 135s
	defaultActiveStallTimeout             = 35 * time.Second
	defaultWaitingActiveLeaseStallTimeout = 2 * time.Minute
	defaultRemoteActiveTimeout            = 40 * time.Minute // > inbound_runner.go's 35m defaultInboundTaskTimeout so healthy offloaded builds never cancel early
	defaultRemoteDialingGracePeriod       = 47 * time.Second // tolerate transient E2EE Comlink circuit redials without falsely cancelling active remote workers
	defaultWatchdogPeriodicTick           = 10 * time.Second
	defaultReadyStarvationTimeout         = 90 * time.Second
	defaultReadyStarvationCooldown        = 5 * time.Minute
	defaultGhostWorkingTimeout            = 120 * time.Second
	defaultSwarmQuiescenceTimeout         = 2 * time.Minute
)

func watchdogActiveTaskKey(swarmID, taskName string, gen uint64, assignee string) string {
	return fmt.Sprintf("%s:%s:%d:%s", swarmID, taskName, gen, assignee)
}

type watchedMember struct {
	swarmID                 string
	swarmGoal               string
	memberName              string
	convID                  string
	permissionPolicy        string
	activeTaskName          string
	swarmPolicyMode         string
	workspaceURIs           []string
	annealStepThreshold     uint32
	taperMinSteps           int
	taperCheckIntervalSteps int
	stepAnnealCandidate     bool
	taperEligible           bool
}
type pendingWakeMember struct {
	swarmID        string
	memberName     string
	convID         string
	modelEnum      string
	pendingWakeSeq uint64
	lastReadSeq    uint64
}
type stalledWitnessInfo struct {
	name      string
	convID    string
	modelEnum string
	killed    bool
}
type stalledReviewTask struct {
	swarmID             string
	taskName            string
	generation          uint64
	assignee            string
	digest              string
	summary             string
	criteria            string
	boardSeq            uint64
	reportedAt          time.Time
	coordConvID         string
	coordModel          string
	unreviewedWitnesses []stalledWitnessInfo
}
type stalledActiveTask struct {
	swarmID            string
	taskName           string
	generation         uint64
	assignee           string
	assigneeConvID     string
	assigneeModel      string
	assigneeLabel      string
	assigneeKilled     bool
	purpose            string
	criteria           string
	boardSeq           uint64
	coordConvID        string
	coordModel         string
	waitingExplicit    bool
	emptyChildSwarmIDs []string
}
type starvedReadyTask struct {
	swarmID     string
	taskName    string
	purpose     string
	reason      string
	boardSeq    uint64
	coordConvID string
	coordModel  string
}
type ghostWorkingMember struct {
	swarmID    string
	memberName string
	convID     string
	idleFor    time.Duration
}
type quiescentLeaseHolder struct {
	memberName string
	convID     string
	modelEnum  string
	taskNames  []string
}
type quiescentSwarm struct {
	swarmID      string
	leaseKey     string
	boardSeq     uint64
	activeTasks  []string
	idleFor      time.Duration
	coordConvID  string
	coordModel   string
	leaseHolders []quiescentLeaseHolder
}
type swarmWatchdog struct{ *swarmruntime.Watchdog }

func newSwarmWatchdog(mgr *Manager, ls lsclient.API, poll time.Duration) *swarmWatchdog {
	if mgr != nil && mgr.waker != nil {
		mgr.waker.SetCancelRemoteCallback(mgr.cancelRemoteTask)
	}
	bridge := watchdogBridge{mgr: mgr}
	var h host.Supervision
	if ls != nil {
		h = host.New(ls)
	}
	return &swarmWatchdog{swarmruntime.NewWatchdog(bridge, bridge, h, poll,
		func(ctx context.Context) (lsclient.ResolvedModel, error) {
			resolved, _, _, err := ResolveLiteWithCascade(ctx, ls, defaultWatchdogSupervisorModel)
			return resolved, err
		},
		func(label, enum string) bool { return InferModelCostRank(label, enum, "") == 1 }, ReadOnlyAnnealStepThreshold)}
}
func (w *swarmWatchdog) tick() bool { return w.Tick() }
func (w *swarmWatchdog) answerWorkerQuestions(ctx context.Context, target watchedMember, ws lsclient.WaitingStep) []lsclient.AskQuestionEntry {
	return w.AnswerWorkerQuestions(ctx, target.runtimeValue(), ws)
}

// watchdogBridge is temporary aggregate integration until P19. It does not own
// timers, tracking maps, or host sessions; runtime sees only detached values.
type watchdogBridge struct{ mgr *Manager }

func (b watchdogBridge) Observe(ctx context.Context, req swarmruntime.WatchRequest) swarmruntime.WatchSnapshot {
	m := b.mgr
	if m != nil && m.dynamicModel != nil && m.dynamicModel.hasPendingSwitches() {
		m.dynamicModel.maybeFlushPendingSwitches(m.watchdog)
	}
	out := swarmruntime.WatchSnapshot{Now: m.nowForLineage(), HasActive: m.hasAnyActiveSwarmForWatchdog(), HasActiveChildren: m.hasActiveChildSwarmsForWatchdog(), RemoteTargets: make(map[string]swarmruntime.RemoteObservation)}
	members, pending, reviews, active, keys := m.collectWatchdogSnapshotWithWaitingTimeout(req.WitnessStall, req.ActiveStall, req.WaitingActiveStall)
	out.ActiveLeaseKeys = keys
	starvedReady, ghostWorkers, quiescentSwarms := m.collectLivenessRecoverySnapshot(req.GhostWorking, req.SwarmQuiescence)
	for _, v := range starvedReady {
		out.StarvedReady = append(out.StarvedReady, v.runtimeValue())
	}
	for _, v := range ghostWorkers {
		out.GhostWorkers = append(out.GhostWorkers, v.runtimeValue())
	}
	for _, v := range quiescentSwarms {
		out.QuiescentSwarms = append(out.QuiescentSwarms, v.runtimeValue())
	}
	for _, v := range members {
		out.Members = append(out.Members, v.runtimeValue())
	}
	for _, v := range pending {
		out.PendingWakes = append(out.PendingWakes, v.runtimeValue())
	}
	hasRemote := false
	capture := func(swarm, member, task, conv string) {
		c, p, e, h, remote := b.lookupStalledComlinkTarget(swarm, member, task, conv, out.Now)
		out.RemoteTargets[swarmruntime.RemoteObservationKey(swarm, member, task)] = swarmruntime.RemoteObservation{Conversation: c, Peer: p, Elapsed: e, HasElapsed: h, Comlink: remote}
	}
	for _, v := range reviews {
		out.StalledReviews = append(out.StalledReviews, v.runtimeValue())
		for _, w := range v.unreviewedWitnesses {
			capture(v.swarmID, w.name, v.taskName, w.convID)
			if !w.killed && isComlinkConvID(w.convID) {
				hasRemote = true
			}
		}
	}
	for _, v := range active {
		out.StalledActive = append(out.StalledActive, v.runtimeValue())
		if (m.dynamicModel != nil && m.dynamicModel.isTaperInFlight(v.swarmID, v.taskName, v.generation, v.assignee)) ||
			(m.contextCompact != nil && m.contextCompact.isCompactInFlight(v.swarmID, v.taskName, v.generation, v.assignee)) {
			if out.TaperInFlightKeys == nil {
				out.TaperInFlightKeys = make(map[string]bool)
			}
			out.TaperInFlightKeys[watchdogActiveTaskKey(v.swarmID, v.taskName, v.generation, v.assignee)] = true
		}
		capture(v.swarmID, v.assignee, v.taskName, v.assigneeConvID)
		if !v.assigneeKilled && isComlinkConvID(v.assigneeConvID) {
			hasRemote = true
		}
	}
	if hasRemote {
		pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		snap, err := m.ListFederationPeers(pctx, FederationPeerQuery{IncludeOffline: true})
		if err == nil {
			for _, p := range snap.Peers {
				out.Peers = append(out.Peers, swarmruntime.PeerObservation{
					PeerNumber:      p.PeerNumber,
					State:           p.State,
					Online:          p.Online,
					FreeSlots:       p.FreeSlots,
					MaxLocalWorkers: p.MaxLocalWorkers,
				})
			}
		}
	}
	return out
}
func (b watchdogBridge) Apply(ctx context.Context, c swarmruntime.WatchCommand) swarmruntime.WatchResult {
	m := b.mgr
	switch c.Kind {
	case swarmruntime.TouchSubtree:
		m.touchSubtreeActivity(c.SwarmID, c.Now)
	case swarmruntime.TouchMember:
		m.touchMemberActivityAtomic(c.SwarmID, c.Member, c.Conversation, c.Now)
	case swarmruntime.MarkAnneal:
		m.markMemberStepAnnealEligible(c.SwarmID, c.Member, c.Conversation, c.StepCount)
	case swarmruntime.RecordAttention:
		m.recordAttentionForConversation(c.SwarmID, c.Member, c.Conversation, c.Attention)
	case swarmruntime.RecordResolution:
		m.recordWorkerResolution(c.SwarmID, c.Member, c.Conversation, c.PermissionResolved, c.QuestionResolved, c.Attention)
	case swarmruntime.ReconcileWake:
		m.reconcilePendingWake(pendingWakeFromRuntime(c.PendingWake))
	case swarmruntime.EscalateWitness:
		m.escalateStalledWitness(reviewTaskFromRuntime(c.ReviewTask), c.Member, c.Reason)
	case swarmruntime.RewakeWitness:
		m.rewakeStalledWitness(reviewTaskFromRuntime(c.ReviewTask), witnessFromRuntime(c.Witness))
	case swarmruntime.EscalateActive:
		m.escalateStalledActiveTask(activeTaskFromRuntime(c.ActiveTask), c.Reason)
	case swarmruntime.RecoverActive:
		m.recoverStalledActiveTask(activeTaskFromRuntime(c.ActiveTask))
	case swarmruntime.ModelRateLimited:
		m.recordModel429(c.ModelEnum, c.ModelLabel)
		m.onTurnLoopRateLimit(c.ModelEnum, c.ModelLabel)
	case swarmruntime.SupervisorStarted:
		m.setSupervisorConv(c.SwarmID, c.Conversation)
	case swarmruntime.CancelRemote:
		_ = m.cancelRemoteTask(ctx, c.RemoteCancel)
	case swarmruntime.EnforceChildTTLs:
		return swarmruntime.WatchResult{RemoteCancels: b.prunedChildRemoteTasks(m.CheckChildSwarmTTLs(ctx, c.Now))}
	case swarmruntime.PeriodicMaintenance:
		m.pollTreeBudgets(ctx)
		m.storeRegistry.Rebalance()
		m.triggerDeferredDispatches(ctx)
		m.checkStrandedSwarms(ctx, c.Now)
		m.reapWorkspaceBus(c.Now)
		m.onTurnLoopWatchdogPeriodic(ctx)
	case swarmruntime.TriggerWatchdogTaper:
		if m != nil && (m.dynamicModel != nil || m.contextCompact != nil) {
			wm := watchedMemberFromRuntime(c.Watched)
			taperScheduled := m.dynamicModel != nil && m.dynamicModel.maybeTriggerWatchdogTaper(m.watchdog, wm, c.Trajectory)
			if !taperScheduled && m.contextCompact != nil {
				m.contextCompact.maybeTriggerWatchdogCompact(m.watchdog, wm, c.Trajectory)
			}
		}
	case swarmruntime.JevPermissionEval:
		if m != nil {
			m.jevOnPermissionEval(watchedMemberFromRuntime(c.Watched), c.WaitingStep, c.PermissionDecision, c.StepKey, c.EscalatedStrict, c.HandledOK)
		}
	case swarmruntime.JevAskQuestion:
		if m != nil {
			m.jevOnAskQuestion(watchedMemberFromRuntime(c.Watched), c.WaitingStep, c.Answers, c.AnswerSource)
		}
	case swarmruntime.EscalateStarvedReady:
		if m != nil {
			m.escalateStarvedReadyTask(starvedReadyFromRuntime(c.StarvedReady), c.Elapsed)
		}
	case swarmruntime.RecoverGhostWorking:
		if m != nil {
			return swarmruntime.WatchResult{Recovered: m.recoverGhostWorkingMember(ghostWorkingFromRuntime(c.GhostWorker), c.LSStatus, c.GhostTimeout)}
		}
	case swarmruntime.EscalateQuiescentSwarm:
		if m != nil {
			m.escalateQuiescentSwarm(quiescentSwarmFromRuntime(c.QuiescentSwarm))
		}
	}
	return swarmruntime.WatchResult{}
}
func (m *Manager) hasAnyActiveSwarmForWatchdog() bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			m.mu.RUnlock()
			return true
		}
	}
	m.mu.RUnlock()
	return false
}

func (m *Manager) hasActiveChildSwarmsForWatchdog() bool {
	if m == nil {
		return false
	}
	var active []*liveSwarm
	m.mu.RLock()
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			active = append(active, ls)
		}
	}
	m.mu.RUnlock()
	for _, ls := range active {
		ls.mu.RLock()
		isChild := ls.depth > 0 && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive
		ls.mu.RUnlock()
		if isChild {
			return true
		}
	}
	return false
}

func (w watchdogBridge) lookupStalledComlinkTarget(swarmID, memberName, taskName, fallbackConvID string, now time.Time) (convID, peer string, elapsed time.Duration, hasElapsed, isComlink bool) {
	convID = strings.TrimSpace(fallbackConvID)
	isComlink = isComlinkConvID(convID)
	if w.mgr == nil || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(memberName) == "" {
		return convID, "", 0, false, isComlink
	}
	ls, err := w.mgr.getLiveShallow(swarmID)
	if err != nil || ls == nil {
		return convID, "", 0, false, isComlink
	}
	ls.mu.RLock()
	if ls.aggregate.Hydrated() {
		var lastAct time.Time
		if mem := ls.aggregate.Member(memberName); mem != nil {
			if convID == "" {
				convID = strings.TrimSpace(mem.ConversationID)
			}
			peer = strings.TrimSpace(mem.ComlinkPeer)
			isComlink = isComlinkConvID(convID) || mem.Transport == TransportComlink
			lastAct = mem.LastActiveAt
			if atomAct := w.mgr.getMemberAtomicLastActiveAt(swarmID, memberName, convID); atomAct.After(lastAct) {
				lastAct = atomAct
			}
		}
		if taskName != "" {
			if t := ls.aggregate.Task(taskName); t != nil && t.UpdatedAt.After(lastAct) {
				lastAct = t.UpdatedAt
			}
		}
		if !lastAct.IsZero() && !now.IsZero() {
			elapsed = now.Sub(lastAct)
			hasElapsed = true
		}
	}
	ls.mu.RUnlock()
	return convID, peer, elapsed, hasElapsed, isComlink
}

func (w watchdogBridge) prunedChildRemoteTasks(prunedIDs []string) []RemoteTaskCancelRequest {
	if w.mgr == nil {
		return nil
	}
	var reqs []RemoteTaskCancelRequest
	for _, sid := range prunedIDs {
		ls, err := w.mgr.getLiveShallow(sid)
		if err != nil || ls == nil {
			continue
		}
		ls.mu.RLock()
		if ls.aggregate.Hydrated() {
			reason := strings.TrimSpace(ls.aggregate.PruneReason())
			if reason == "" {
				reason = "ttl_expired"
			}
			fullReason := "child_swarm_" + reason
			for _, t := range ls.aggregate.Tasks() {
				if t == nil {
					continue
				}
				prunedIncomplete := t.Status == TaskStatusIncomplete && strings.HasPrefix(t.ResolutionReason, "pruned: ")
				activeAtPrune := t.Status == TaskStatusActive || (prunedIncomplete && t.ReportedAt == nil)
				reportedAtPrune := t.Status == TaskStatusReported || t.Status == TaskStatusReviewed || (prunedIncomplete && t.ReportedAt != nil)
				if activeAtPrune {
					if am := ls.aggregate.Member(t.Assignee); am != nil && isComlinkConvID(am.ConversationID) {
						reqs = append(reqs, RemoteTaskCancelRequest{
							SwarmID:    sid,
							Peer:       strings.TrimSpace(am.ComlinkPeer),
							MemberName: am.Name,
							TaskName:   t.Name,
							Generation: t.Generation,
							ConvID:     am.ConversationID,
							Reason:     fullReason,
						})
					}
				}
				if reportedAtPrune {
					for _, wn := range t.RequiredWitnesses {
						alreadyReviewed := false
						for _, rv := range t.Reviews {
							if rv.Witness == wn {
								alreadyReviewed = true
								break
							}
						}
						if alreadyReviewed {
							continue
						}
						if wm := ls.aggregate.Member(wn); wm != nil && isComlinkConvID(wm.ConversationID) {
							reqs = append(reqs, RemoteTaskCancelRequest{
								SwarmID:    sid,
								Peer:       strings.TrimSpace(wm.ComlinkPeer),
								MemberName: wm.Name,
								TaskName:   t.Name,
								Generation: t.Generation,
								ConvID:     wm.ConversationID,
								Reason:     fullReason,
							})
						}
					}
				}
			}
		}
		ls.mu.RUnlock()
	}
	return reqs
}

func (v watchedMember) runtimeValue() swarmruntime.WatchedMember {
	return swarmruntime.WatchedMember{
		SwarmID:                 v.swarmID,
		SwarmGoal:               v.swarmGoal,
		MemberName:              v.memberName,
		ConvID:                  v.convID,
		PermissionPolicy:        v.permissionPolicy,
		ActiveTaskName:          v.activeTaskName,
		SwarmPolicyMode:         v.swarmPolicyMode,
		WorkspaceURIs:           append([]string(nil), v.workspaceURIs...),
		AnnealStepThreshold:     v.annealStepThreshold,
		TaperMinSteps:           v.taperMinSteps,
		TaperCheckIntervalSteps: v.taperCheckIntervalSteps,
		StepAnnealCandidate:     v.stepAnnealCandidate,
		TaperEligible:           v.taperEligible,
	}
}

func watchedMemberFromRuntime(v swarmruntime.WatchedMember) watchedMember {
	return watchedMember{
		swarmID:                 v.SwarmID,
		swarmGoal:               v.SwarmGoal,
		memberName:              v.MemberName,
		convID:                  v.ConvID,
		permissionPolicy:        v.PermissionPolicy,
		activeTaskName:          v.ActiveTaskName,
		swarmPolicyMode:         v.SwarmPolicyMode,
		workspaceURIs:           append([]string(nil), v.WorkspaceURIs...),
		annealStepThreshold:     v.AnnealStepThreshold,
		taperMinSteps:           v.TaperMinSteps,
		taperCheckIntervalSteps: v.TaperCheckIntervalSteps,
		stepAnnealCandidate:     v.StepAnnealCandidate,
		taperEligible:           v.TaperEligible,
	}
}

func (v pendingWakeMember) runtimeValue() swarmruntime.PendingWakeMember {
	return swarmruntime.PendingWakeMember{SwarmID: v.swarmID, MemberName: v.memberName, ConvID: v.convID, ModelEnum: v.modelEnum, PendingWakeSeq: v.pendingWakeSeq, LastReadSeq: v.lastReadSeq}
}
func pendingWakeFromRuntime(v swarmruntime.PendingWakeMember) pendingWakeMember {
	return pendingWakeMember{swarmID: v.SwarmID, memberName: v.MemberName, convID: v.ConvID, modelEnum: v.ModelEnum, pendingWakeSeq: v.PendingWakeSeq, lastReadSeq: v.LastReadSeq}
}

func (v stalledWitnessInfo) runtimeValue() swarmruntime.StalledWitnessInfo {
	return swarmruntime.StalledWitnessInfo{Name: v.name, ConvID: v.convID, ModelEnum: v.modelEnum, Killed: v.killed}
}
func witnessFromRuntime(v swarmruntime.StalledWitnessInfo) stalledWitnessInfo {
	return stalledWitnessInfo{name: v.Name, convID: v.ConvID, modelEnum: v.ModelEnum, killed: v.Killed}
}

func (v stalledReviewTask) runtimeValue() swarmruntime.StalledReviewTask {
	return swarmruntime.StalledReviewTask{SwarmID: v.swarmID, TaskName: v.taskName, Generation: v.generation, Assignee: v.assignee, Digest: v.digest, Summary: v.summary, Criteria: v.criteria, BoardSeq: v.boardSeq, ReportedAt: v.reportedAt, CoordConvID: v.coordConvID, CoordModel: v.coordModel, UnreviewedWitnesses: runtimeWitnesses(v.unreviewedWitnesses)}
}
func reviewTaskFromRuntime(v swarmruntime.StalledReviewTask) stalledReviewTask {
	return stalledReviewTask{swarmID: v.SwarmID, taskName: v.TaskName, generation: v.Generation, assignee: v.Assignee, digest: v.Digest, summary: v.Summary, criteria: v.Criteria, boardSeq: v.BoardSeq, reportedAt: v.ReportedAt, coordConvID: v.CoordConvID, coordModel: v.CoordModel, unreviewedWitnesses: facadeWitnesses(v.UnreviewedWitnesses)}
}

func (v stalledActiveTask) runtimeValue() swarmruntime.StalledActiveTask {
	return swarmruntime.StalledActiveTask{SwarmID: v.swarmID, TaskName: v.taskName, Generation: v.generation, Assignee: v.assignee, AssigneeConvID: v.assigneeConvID, AssigneeModel: v.assigneeModel, AssigneeLabel: v.assigneeLabel, AssigneeKilled: v.assigneeKilled, Purpose: v.purpose, Criteria: v.criteria, BoardSeq: v.boardSeq, CoordConvID: v.coordConvID, CoordModel: v.coordModel, WaitingExplicit: v.waitingExplicit, EmptyChildSwarmIDs: append([]string(nil), v.emptyChildSwarmIDs...)}
}
func activeTaskFromRuntime(v swarmruntime.StalledActiveTask) stalledActiveTask {
	return stalledActiveTask{swarmID: v.SwarmID, taskName: v.TaskName, generation: v.Generation, assignee: v.Assignee, assigneeConvID: v.AssigneeConvID, assigneeModel: v.AssigneeModel, assigneeLabel: v.AssigneeLabel, assigneeKilled: v.AssigneeKilled, purpose: v.Purpose, criteria: v.Criteria, boardSeq: v.BoardSeq, coordConvID: v.CoordConvID, coordModel: v.CoordModel, waitingExplicit: v.WaitingExplicit, emptyChildSwarmIDs: append([]string(nil), v.EmptyChildSwarmIDs...)}
}

func (v starvedReadyTask) runtimeValue() swarmruntime.StarvedReadyTask {
	return swarmruntime.StarvedReadyTask{SwarmID: v.swarmID, TaskName: v.taskName, Purpose: v.purpose, Reason: v.reason, BoardSeq: v.boardSeq, CoordConvID: v.coordConvID, CoordModel: v.coordModel}
}
func starvedReadyFromRuntime(v swarmruntime.StarvedReadyTask) starvedReadyTask {
	return starvedReadyTask{swarmID: v.SwarmID, taskName: v.TaskName, purpose: v.Purpose, reason: v.Reason, boardSeq: v.BoardSeq, coordConvID: v.CoordConvID, coordModel: v.CoordModel}
}

func (v ghostWorkingMember) runtimeValue() swarmruntime.GhostWorkingMember {
	return swarmruntime.GhostWorkingMember{SwarmID: v.swarmID, MemberName: v.memberName, ConvID: v.convID, IdleFor: v.idleFor}
}
func ghostWorkingFromRuntime(v swarmruntime.GhostWorkingMember) ghostWorkingMember {
	return ghostWorkingMember{swarmID: v.SwarmID, memberName: v.MemberName, convID: v.ConvID, idleFor: v.IdleFor}
}

func (v quiescentSwarm) runtimeValue() swarmruntime.QuiescentSwarm {
	holders := make([]swarmruntime.QuiescentLeaseHolder, len(v.leaseHolders))
	for i, h := range v.leaseHolders {
		holders[i] = swarmruntime.QuiescentLeaseHolder{
			MemberName: h.memberName,
			ConvID:     h.convID,
			ModelEnum:  h.modelEnum,
			TaskNames:  append([]string(nil), h.taskNames...),
		}
	}
	return swarmruntime.QuiescentSwarm{
		SwarmID:      v.swarmID,
		LeaseKey:     v.leaseKey,
		BoardSeq:     v.boardSeq,
		ActiveTasks:  append([]string(nil), v.activeTasks...),
		IdleFor:      v.idleFor,
		CoordConvID:  v.coordConvID,
		CoordModel:   v.coordModel,
		LeaseHolders: holders,
	}
}
func quiescentSwarmFromRuntime(v swarmruntime.QuiescentSwarm) quiescentSwarm {
	holders := make([]quiescentLeaseHolder, len(v.LeaseHolders))
	for i, h := range v.LeaseHolders {
		holders[i] = quiescentLeaseHolder{
			memberName: h.MemberName,
			convID:     h.ConvID,
			modelEnum:  h.ModelEnum,
			taskNames:  append([]string(nil), h.TaskNames...),
		}
	}
	return quiescentSwarm{
		swarmID:      v.SwarmID,
		leaseKey:     v.LeaseKey,
		boardSeq:     v.BoardSeq,
		activeTasks:  append([]string(nil), v.ActiveTasks...),
		idleFor:      v.IdleFor,
		coordConvID:  v.CoordConvID,
		coordModel:   v.CoordModel,
		leaseHolders: holders,
	}
}

func runtimeWitnesses(v []stalledWitnessInfo) []swarmruntime.StalledWitnessInfo {
	out := make([]swarmruntime.StalledWitnessInfo, len(v))
	for i := range v {
		out[i] = v[i].runtimeValue()
	}
	return out
}
func facadeWitnesses(v []swarmruntime.StalledWitnessInfo) []stalledWitnessInfo {
	out := make([]stalledWitnessInfo, len(v))
	for i := range v {
		out[i] = witnessFromRuntime(v[i])
	}
	return out
}
