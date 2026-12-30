package swarm

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/swarm/runtime/host"
)

type swarmPromptSupervisor struct {
	*swarmruntime.HostPromptSupervisor
	mgr             *Manager
	ls              lsclient.API
	coordMu         sync.Mutex
	coordConvs      map[string]string
	creationLocks   map[string]*sync.Mutex
	swarmLocks      map[string]*sync.Mutex
	coordModel      string
	coordModelLabel string
}

func newSwarmPromptSupervisor(m *Manager, ls lsclient.API, h *host.Adapter, poll time.Duration) *swarmPromptSupervisor {
	s := &swarmPromptSupervisor{
		mgr:           m,
		ls:            ls,
		coordConvs:    make(map[string]string),
		creationLocks: make(map[string]*sync.Mutex),
		swarmLocks:    make(map[string]*sync.Mutex),
	}
	bridge := promptBridge{mgr: m}
	var sup host.Supervision
	if h != nil {
		sup = h
	}
	s.HostPromptSupervisor = swarmruntime.NewHostPromptSupervisor(
		bridge,
		bridge,
		sup,
		poll,
		s.answerWorkerQuestions,
		ReadOnlyAnnealStepThreshold,
	)
	return s
}

func (s *swarmPromptSupervisor) tick() bool {
	return s != nil && s.HostPromptSupervisor != nil && s.Tick()
}

type promptBridge struct{ mgr *Manager }

func (b promptBridge) Observe(context.Context) swarmruntime.PromptSnapshot {
	m := b.mgr
	if m == nil {
		return swarmruntime.PromptSnapshot{}
	}
	return swarmruntime.PromptSnapshot{
		Now:       m.nowForLineage(),
		HasActive: m.hasAnyActiveSwarmForSupervisor(),
		Members:   runtimeSupervisedMembers(m.collectSupervisedMembers()),
	}
}

func (b promptBridge) Apply(ctx context.Context, c swarmruntime.PromptCommand) {
	m := b.mgr
	if m == nil {
		return
	}
	switch c.Kind {
	case swarmruntime.PromptFlushSwitches:
		if m.dynamicModel != nil && m.promptSupervisor != nil {
			m.dynamicModel.maybeFlushPendingSwitches(m.promptSupervisor)
		}
		m.sweepExpiredMaxWait(ctx)
	case swarmruntime.PromptTouchSubtree:
		m.touchSubtreeActivity(c.SwarmID, c.Now)
	case swarmruntime.PromptTouchMember:
		m.touchMemberActivityAtomic(c.SwarmID, c.Member, c.Conversation, c.Now)
	case swarmruntime.PromptMarkAnneal:
		m.markMemberStepAnnealEligible(c.SwarmID, c.Member, c.Conversation, c.StepCount)
	case swarmruntime.PromptTriggerStepTaper:
		target := supervisedMemberFromRuntime(c.Supervised)
		var switched bool
		if m.dynamicModel != nil && m.promptSupervisor != nil {
			switched = m.dynamicModel.maybeTriggerStepTaper(m.promptSupervisor, target, c.Trajectory)
		}
		if !switched && (m.dynamicModel == nil || !m.dynamicModel.hasPendingSwitches()) && m.contextCompact != nil && m.promptSupervisor != nil {
			m.contextCompact.maybeTriggerStepCompact(m.promptSupervisor, target, c.Trajectory)
		}
	case swarmruntime.PromptRecordAttention:
		m.recordAttentionForConversation(c.SwarmID, c.Member, c.Conversation, c.Attention)
	case swarmruntime.PromptRecordResolution:
		m.recordWorkerResolution(c.SwarmID, c.Member, c.Conversation, c.PermissionResolved, c.QuestionResolved, c.Attention)
	case swarmruntime.PromptJevPermissionEval:
		m.jevOnPermissionEval(supervisedMemberFromRuntime(c.Supervised), c.WaitingStep, c.PermissionDecision, c.StepKey, c.EscalatedStrict, c.HandledOK)
	case swarmruntime.PromptJevAskQuestion:
		m.jevOnAskQuestion(supervisedMemberFromRuntime(c.Supervised), c.WaitingStep, c.Answers, c.AnswerSource)
	}
}

type supervisedMember struct {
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

func (v supervisedMember) runtimeValue() swarmruntime.SupervisedMember {
	return swarmruntime.SupervisedMember{
		SwarmID:                 v.swarmID,
		SwarmGoal:               v.swarmGoal,
		MemberName:              v.memberName,
		ConvID:                  v.convID,
		PermissionPolicy:        v.permissionPolicy,
		ActiveTaskName:          v.activeTaskName,
		SwarmPolicyMode:         v.swarmPolicyMode,
		WorkspaceURIs:           v.workspaceURIs,
		AnnealStepThreshold:     v.annealStepThreshold,
		TaperMinSteps:           v.taperMinSteps,
		TaperCheckIntervalSteps: v.taperCheckIntervalSteps,
		StepAnnealCandidate:     v.stepAnnealCandidate,
		TaperEligible:           v.taperEligible,
	}
}

func supervisedMemberFromRuntime(v swarmruntime.SupervisedMember) supervisedMember {
	return supervisedMember{
		swarmID:                 v.SwarmID,
		swarmGoal:               v.SwarmGoal,
		memberName:              v.MemberName,
		convID:                  v.ConvID,
		permissionPolicy:        v.PermissionPolicy,
		activeTaskName:          v.ActiveTaskName,
		swarmPolicyMode:         v.SwarmPolicyMode,
		workspaceURIs:           v.WorkspaceURIs,
		annealStepThreshold:     v.AnnealStepThreshold,
		taperMinSteps:           v.TaperMinSteps,
		taperCheckIntervalSteps: v.TaperCheckIntervalSteps,
		stepAnnealCandidate:     v.StepAnnealCandidate,
		taperEligible:           v.TaperEligible,
	}
}

func runtimeSupervisedMembers(in []supervisedMember) []swarmruntime.SupervisedMember {
	out := make([]swarmruntime.SupervisedMember, len(in))
	for i, m := range in {
		out[i] = m.runtimeValue()
	}
	return out
}

func activeTaskKey(swarmID, taskName string, gen uint64, assignee string) string {
	return fmt.Sprintf("%s:%s:%d:%s", swarmID, taskName, gen, assignee)
}

func (m *Manager) hasAnyActiveSwarmForSupervisor() bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			return true
		}
	}
	return false
}

func (m *Manager) collectSupervisedMembers() []supervisedMember {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	liveList := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			liveList = append(liveList, ls)
		}
	}
	m.mu.RUnlock()

	var out []supervisedMember
	for _, ls := range liveList {
		if m.rlockHydrated(ls) != nil {
			continue
		}
		if ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
			ls.mu.RUnlock()
			continue
		}
		swarmID := ls.aggregate.SwarmID()
		goal := ls.aggregate.GoalPurpose()
		swarmPolicy := ls.aggregate.PermissionPolicy()
		wsURIs := ls.aggregate.WorkspaceURIs()

		var taperPol DynamicModelPolicy
		if m.dynamicModel != nil {
			taperPol = m.dynamicModel.effectivePolicyLocked(ls)
		} else {
			taperPol = normalizeControllerPolicy(DynamicModelPolicyFromEnv())
		}

		activeTaskByMember := make(map[string]string)
		for _, t := range ls.aggregate.Tasks() {
			if t == nil || t.Status != TaskStatusActive || t.Assignee == "" || ls.hasActiveChildSwarmLocked(t) {
				continue
			}
			if _, exists := activeTaskByMember[t.Assignee]; !exists {
				activeTaskByMember[t.Assignee] = t.Name
			}
		}

		for _, mem := range ls.aggregate.Members() {
			if mem == nil || mem.State == MemberStateKilled || mem.Name == RoleCoordinator ||
				mem.Transport == TransportExec || mem.ConversationID == "" ||
				activeconv.IsExecConvID(mem.ConversationID) {
				continue
			}
			stepCand, annealThresh := m.memberStepAnnealingPolicyLocked(ls, mem)
			stepCand = stepCand && !mem.StepAnnealEligible
			if stepCand && mem.AnnealBlockedGen > 0 {
				if activeGen := ls.activeMemberTaskGenLocked(mem.Name, ""); activeGen > 0 && activeGen <= mem.AnnealBlockedGen {
					stepCand = false
				}
			}
			if !stepCand {
				annealThresh = 0
			}
			var wmActiveTask, wmPolMode string
			var wmMinSteps, wmIntervalSteps int
			var wmTaperEligible bool
			if !mem.WaitingExplicit && !isMemberProtectedFromTaper(mem, taperPol) {
				comlinkOK := !isComlinkMember(mem) ||
					(taperPol.ParentMidTaskComlinkEnabled && m.dynamicModel != nil &&
						m.dynamicModel.hasFreshRemoteProgressLocked(ls, swarmID, mem.Name))
				if comlinkOK {
					if at := activeTaskByMember[mem.Name]; at != "" {
						wmTaperEligible = true
						wmActiveTask = at
						wmPolMode = taperPol.Mode
						wmMinSteps = taperPol.MinStepsBeforeTaper
						wmIntervalSteps = taperPol.CheckIntervalSteps
					}
				}
			}
			if wmActiveTask == "" {
				wmActiveTask = activeTaskByMember[mem.Name]
			}

			out = append(out, supervisedMember{
				swarmID:                 swarmID,
				swarmGoal:               goal,
				memberName:              mem.Name,
				convID:                  mem.ConversationID,
				permissionPolicy:        normalizePolicy(nonEmpty(mem.PermissionPolicy, swarmPolicy)),
				activeTaskName:          wmActiveTask,
				swarmPolicyMode:         wmPolMode,
				workspaceURIs:           slices.Clone(wsURIs),
				annealStepThreshold:     annealThresh,
				taperMinSteps:           wmMinSteps,
				taperCheckIntervalSteps: wmIntervalSteps,
				stepAnnealCandidate:     stepCand,
				taperEligible:           wmTaperEligible,
			})
		}
		ls.mu.RUnlock()
	}
	return out
}
