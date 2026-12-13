package swarm

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/coordinator"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	jevEventQueueCap    = 1024
	jevAdvisoryMaxConc  = 4
	jevAdvisoryAuthor   = "jev-advisor"
	jevAdvisoryAction   = "jev_advisory"
	jevAdvisoryDedupCap = 2048
)

// SetJevRunner attaches (or clears when r == nil) the Beyond Decisions shadow
// experimentation runner for this Manager. Safe to call before or after swarm
// initialization; passing nil leaves hot paths zero-allocation.
func (m *Manager) SetJevRunner(r *decisions.ShadowRunner) {
	if m == nil {
		return
	}
	m.jevLifecycleMu.Lock()
	defer m.jevLifecycleMu.Unlock()

	if m.closing.Load() {
		m.jevRunner.Store(nil)
		if old := m.jevState.Swap(nil); old != nil {
			old.stop()
		}
		return
	}

	if old := m.jevState.Swap(nil); old != nil {
		old.stop()
	}
	m.jevRunner.Store(r)
	if r != nil {
		m.jevState.Store(newJevHookState(m, r))
	}
}

// JevRunner returns the currently attached Jev ShadowRunner, or nil if disabled.
func (m *Manager) JevRunner() *decisions.ShadowRunner {
	if m == nil {
		return nil
	}
	return m.jevRunner.Load()
}

func (m *Manager) stopJevHooks() {
	if m == nil {
		return
	}
	m.jevLifecycleMu.Lock()
	defer m.jevLifecycleMu.Unlock()

	m.jevRunner.Store(nil)
	if old := m.jevState.Swap(nil); old != nil {
		old.stop()
	}
}

// flushJevHooks waits for all previously queued Jev hook/correlation events to
// reach the injected decisions.ShadowRunner (never closes the transport queue).
func (m *Manager) flushJevHooks(ctx context.Context) error {
	if m == nil {
		return nil
	}
	st := m.jevState.Load()
	if st == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ack := make(chan struct{})
	ev := jevAsyncEvent{
		kind:    jevEvBarrier,
		barrier: ack,
	}
	select {
	case st.events <- ev:
	case <-st.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-ack:
		return nil
	case <-st.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type jevEventKind uint8

const (
	jevEvBarrier jevEventKind = iota + 1
	jevEvInitSwarm
	jevEvCreateTasks
	jevEvReportWork
	jevEvWitnessReview
	jevEvBlackboardPut
	jevEvAskQuestion
	jevEvPermEval
	jevEvAttentionResolved
	jevEvTaskFinalized
	jevEvTaskBypassed
	jevEvBoardLifecycle
)

type jevTaskKey struct {
	swarmID  string
	taskName string
}

type jevPlanLintEntry struct {
	decisionID string
	swarmID    string
	mutated    bool
	finalized  bool
}

type jevBatchPlanEntry struct {
	decisionID string
	swarmID    string
	pending    map[string]bool
	failed     bool
	mutated    bool
	finalized  bool
}

type jevCostRouterEntry struct {
	decisionID    string
	baselineTier  string
	escalatedTier string
	initialRank   int
	escalatedRank int
	finalized     bool
}

type jevDAGReflexEntry struct {
	decisionID    string
	baselineLabel string
	domain        string
	author        string
	escalated     bool
	finalized     bool
}

type jevDissentEntry struct {
	decisionID string
	baseline   string
	generation uint64
	escalated  bool
	finalized  bool
}

type jevWakeEntry struct {
	id         string
	decisionID string
	kind       string
	domain     string
	author     string
	baseline   string
	finalized  bool
}

type jevPermEntry struct {
	decisionID string
	baseline   string
	finalized  bool
}

type jevBranchEntry struct {
	decisionID    string
	swarmID       string
	taskName      string
	childSwarmID  string
	parentSwarmID string
	specGroup     string
	baseline      string
	winner        bool
	finalized     bool
}

type jevChildMeta struct {
	parentSwarmID string
	parentTask    string
	hypothesis    string
	depth         int
	done          bool
}

type jevHookState struct {
	// Pointer-containing fields first.
	mgr            *Manager
	runner         *decisions.ShadowRunner
	advisoryCtx    context.Context
	advisoryCancel context.CancelFunc
	advisorySem    chan struct{}
	events         chan jevAsyncEvent
	stopCh         chan struct{}
	doneCh         chan struct{}
	swarmPlans     map[string][]*jevPlanLintEntry
	batchPlans     map[string][]*jevBatchPlanEntry
	costRouters    map[jevTaskKey]*jevCostRouterEntry
	dagReflexes    map[jevTaskKey][]*jevDAGReflexEntry
	bbHazards      map[string][]*jevDAGReflexEntry
	dissentTriages map[jevTaskKey]*jevDissentEntry
	wakeRouters    map[string][]*jevWakeEntry
	pendingPerms   map[string]*jevPermEntry
	branchByTask   map[jevTaskKey]*jevBranchEntry
	branchByChild  map[string]*jevBranchEntry
	childInfo      map[string]*jevChildMeta
	parentWinners  map[string]string
	specWinners    map[string]string
	memberTasks    map[string]string
	taskAssignees  map[jevTaskKey]string
	seenFinalize   map[string]struct{}
	advisorySent   map[string]bool

	// Pointer-free scalar / synchronization tail.
	advisoryMu sync.Mutex
	advisoryWG sync.WaitGroup
	seq        atomic.Uint64
	stopOnce   sync.Once
}

func newJevHookState(mgr *Manager, runner *decisions.ShadowRunner) *jevHookState {
	advCtx, advCancel := context.WithCancel(context.Background())
	st := &jevHookState{
		mgr:            mgr,
		runner:         runner,
		advisoryCtx:    advCtx,
		advisoryCancel: advCancel,
		advisorySem:    make(chan struct{}, jevAdvisoryMaxConc),
		events:         make(chan jevAsyncEvent, jevEventQueueCap),
		stopCh:         make(chan struct{}),
		doneCh:         make(chan struct{}),
		swarmPlans:     make(map[string][]*jevPlanLintEntry),
		batchPlans:     make(map[string][]*jevBatchPlanEntry),
		costRouters:    make(map[jevTaskKey]*jevCostRouterEntry),
		dagReflexes:    make(map[jevTaskKey][]*jevDAGReflexEntry),
		bbHazards:      make(map[string][]*jevDAGReflexEntry),
		dissentTriages: make(map[jevTaskKey]*jevDissentEntry),
		wakeRouters:    make(map[string][]*jevWakeEntry),
		pendingPerms:   make(map[string]*jevPermEntry),
		branchByTask:   make(map[jevTaskKey]*jevBranchEntry),
		branchByChild:  make(map[string]*jevBranchEntry),
		childInfo:      make(map[string]*jevChildMeta),
		parentWinners:  make(map[string]string),
		specWinners:    make(map[string]string),
		memberTasks:    make(map[string]string),
		taskAssignees:  make(map[jevTaskKey]string),
		seenFinalize:   make(map[string]struct{}),
		advisorySent:   make(map[string]bool),
	}
	go st.run()
	return st
}

func (st *jevHookState) stop() {
	if st == nil {
		return
	}
	st.stopOnce.Do(func() {
		close(st.stopCh)
		if st.advisoryCancel != nil {
			st.advisoryCancel()
		}
	})
	<-st.doneCh
	st.advisoryWG.Wait()
}

// flushJevAdvisories waits for any in-flight live advisory evaluations (used in tests).
func (m *Manager) flushJevAdvisories(ctx context.Context) error {
	if m == nil {
		return nil
	}
	st := m.jevState.Load()
	if st == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		st.advisoryWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// submitWithAdvisory evaluates spec asynchronously via EvaluateWithFallback when the hook is
// active and backed by a fast transport (or FallbackDecider), invoking onResult off-lock on a
// successful unblocked response. Otherwise it degrades cleanly to fire-and-forget shadow mode.
func (st *jevHookState) submitWithAdvisory(
	spec decisions.PromptSpec,
	meta decisions.ShadowMeta,
	onResult func(res decisions.SyncDecisionResult, source string),
) {
	if st == nil || st.runner == nil {
		return
	}
	if onResult == nil || st.mgr == nil || !st.runner.IsHookActive(spec.Hook) ||
		(!st.runner.IsFastTransport() && !st.runner.HasFallbackDecider()) {
		st.runner.SubmitPrompt(spec, meta)
		return
	}
	if st.advisoryCtx.Err() != nil {
		return
	}
	select {
	case st.advisorySem <- struct{}{}:
	default:
		st.runner.SubmitPrompt(spec, meta)
		return
	}
	st.advisoryWG.Add(1)
	go func() {
		defer st.advisoryWG.Done()
		defer func() { <-st.advisorySem }()
		if st.advisoryCtx.Err() != nil {
			return
		}
		evalCtx, cancel := context.WithTimeout(st.advisoryCtx, decisions.DefaultAdvisoryTimeout)
		defer cancel()
		res, source, err := st.runner.EvaluateWithFallback(evalCtx, spec, meta)
		if err != nil || res.Blocked || st.advisoryCtx.Err() != nil {
			return
		}
		onResult(res, source)
	}()
}

func (st *jevHookState) handleDAGReflexAdvisory(swarmID, taskName string, gen uint64, res decisions.SyncDecisionResult, source string) {
	action := strings.ToLower(strings.TrimSpace(res.Observation.PredictedLabel))
	conf := res.Observation.Confidence
	if conf < st.runner.DAGReflexMinConf() {
		return
	}
	var guidance string
	switch action {
	case "rewire":
		guidance = "check prerequisites/dependencies or use `nex_task_mutate` / renegotiate instead of retrying as-is"
	case "prune_branch":
		guidance = "consider skipping or cancelling via `nex_task_mutate` if redundant or superseded"
	case "split_task":
		guidance = "consider splitting via `nex_task_mutate` (`action=\"split\"`) into smaller subtasks"
	case "add_followup":
		guidance = "consider appending a focused downstream task via `nex_task_create`"
	case "sprout_subswarm":
		guidance = "consider delegating a dedicated child swarm for this sub-problem"
	default:
		return
	}
	target := nonEmpty(taskName, "swarm")
	text := fmt.Sprintf("@%s Advisory `dag_reflex` suggests `%s` (conf=%.2f, via %s) for `%s` (gen %d): %s.",
		RoleCoordinator, action, conf, source, target, max(1, gen), guidance)
	st.emitJevAdvisory(swarmID, taskName, decisions.HookDAGReflex, action, source, res.DecisionID, text, conf, gen, action == "add_followup", false)
}

func (st *jevHookState) handleDissentAdvisory(swarmID, taskName string, gen uint64, res decisions.SyncDecisionResult, source string) {
	action := strings.ToLower(strings.TrimSpace(res.Observation.PredictedLabel))
	if action != "reject_or_abort" {
		return
	}
	conf := res.Observation.Confidence
	if conf < st.runner.DissentRejectMinConf() {
		return
	}
	text := fmt.Sprintf("@%s Advisory `dissent_triage` flagged `reject_or_abort` (conf=%.2f, via %s) on `%s` (gen %d): blocking dissent looks unlikely to clear via blind AutoRework — consider inspecting, escalating to an extra witness, or renegotiating the task.",
		RoleCoordinator, conf, source, nonEmpty(taskName, "swarm"), max(1, gen))
	st.emitJevAdvisory(swarmID, taskName, decisions.HookDissentTriage, action, source, res.DecisionID, text, conf, gen, false, true)
}

func (st *jevHookState) emitJevAdvisory(
	swarmID, taskName, hook, action, source, decisionID, text string,
	conf float64,
	gen uint64,
	allowAccepted bool,
	urgent bool,
) {
	if st == nil || st.mgr == nil || swarmID == "" {
		return
	}
	dedupKey := fmt.Sprintf("%s|%s|%s|%s|g%d", swarmID, taskName, hook, action, gen)
	st.advisoryMu.Lock()
	if st.advisorySent[dedupKey] {
		st.advisoryMu.Unlock()
		return
	}
	if len(st.advisorySent) >= jevAdvisoryDedupCap {
		clear(st.advisorySent)
	}
	st.advisorySent[dedupKey] = true
	st.advisoryMu.Unlock()

	m := st.mgr
	m.mu.RLock()
	ls := m.swarms[swarmID]
	m.mu.RUnlock()
	if ls == nil {
		return
	}

	now := time.Now().UTC()
	var wake wakeRequest
	hasWake := false

	ls.mu.Lock()
	if ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive {
		taskOK := true
		if taskName != "" {
			if rec := ls.aggregate.Task(taskName); rec != nil {
				switch rec.Status {
				case TaskStatusAccepted:
					taskOK = allowAccepted
				case TaskStatusSkipped, TaskStatusCancelled, TaskStatusSuperseded, TaskStatusBypassed:
					taskOK = false
				}
			}
		}
		if taskOK {
			entry, err := m.appendBoardLocked(ls, BoardEntry{
				Kind:     BoardKindSystem,
				Action:   jevAdvisoryAction,
				Author:   jevAdvisoryAuthor,
				Mentions: []string{RoleCoordinator},
				TaskName: taskName,
				Channel:  DefaultChannelHazards,
				Intent:   BoardIntentFYI,
				Text:     text,
				Meta: map[string]string{
					"advisory":    "true",
					"hook":        hook,
					"action":      action,
					"confidence":  fmt.Sprintf("%.3f", conf),
					"source":      source,
					"decision_id": decisionID,
					"generation":  fmt.Sprintf("%d", gen),
				},
			})
			if err == nil {
				m.scheduleDirtyFlushLocked(ls)
				if coord := ls.aggregate.Member(RoleCoordinator); coord != nil &&
					coord.State != MemberStateKilled &&
					coord.ConversationID != "" &&
					m.allowPeerWakeLocked(ls, jevAdvisoryAuthor, RoleCoordinator, now) {
					wake = wakeRequest{
						swarmID:    swarmID,
						memberName: RoleCoordinator,
						convID:     coord.ConversationID,
						modelEnum:  coord.ModelEnum,
						seq:        entry.Seq,
						reason:     truncateText(text, 140),
						urgentPeer: urgent,
					}
					hasWake = true
				}
			}
		}
	}
	ls.mu.Unlock()

	if hasWake && m.waker != nil {
		m.waker.ScheduleEvent(wake)
	}
}

func (st *jevHookState) nextID(hook, swarmID, item string) string {
	n := st.seq.Add(1)
	if swarmID == "" {
		swarmID = "swarm"
	}
	if item == "" {
		return fmt.Sprintf("jev-%s-%s-%d", hook, swarmID, n)
	}
	return fmt.Sprintf("jev-%s-%s-%s-%d", hook, swarmID, decisions.SanitizeOptionID(item), n)
}

func (st *jevHookState) enqueue(ev jevAsyncEvent) {
	if st == nil {
		return
	}
	select {
	case st.events <- ev:
	default:
	}
}

func (st *jevHookState) run() {
	defer close(st.doneCh)
	for {
		select {
		case ev := <-st.events:
			st.dispatch(ev)
		case <-st.stopCh:
			for {
				select {
				case ev := <-st.events:
					st.dispatch(ev)
				default:
					return
				}
			}
		}
	}
}

func (st *jevHookState) dispatch(ev jevAsyncEvent) {
	switch ev.kind {
	case jevEvBarrier:
		if ev.barrier != nil {
			close(ev.barrier)
		}
	case jevEvInitSwarm:
		if ev.initSwarm != nil {
			st.handleInitSwarm(ev.initSwarm)
		}
	case jevEvCreateTasks:
		if ev.createTasks != nil {
			st.handleCreateTasks(ev.createTasks)
		}
	case jevEvReportWork:
		if ev.report != nil {
			st.handleReportWork(ev.report)
		}
	case jevEvWitnessReview:
		for i := range ev.witnesses {
			st.handleWitnessReview(&ev.witnesses[i])
		}
	case jevEvBlackboardPut:
		if ev.blackboard != nil {
			st.handleBlackboardPut(ev.blackboard)
		}
	case jevEvAskQuestion:
		if ev.askQ != nil {
			st.handleAskQuestion(ev.askQ)
		}
	case jevEvPermEval:
		if ev.perm != nil {
			st.handlePermEval(ev.perm)
		}
	case jevEvAttentionResolved:
		if ev.attnResolved != nil {
			st.handleAttentionResolved(ev.attnResolved)
		}
	case jevEvTaskFinalized:
		if ev.taskFinal != nil {
			st.handleTaskFinalized(ev.taskFinal)
		}
	case jevEvTaskBypassed:
		if ev.bypass != nil {
			st.handleTasksBypassed(ev.bypass)
		}
	case jevEvBoardLifecycle:
		if ev.board != nil {
			st.handleBoardLifecycle(ev.board)
		}
	}
}

type jevAsyncEvent struct {
	barrier      chan struct{}
	initSwarm    *jevInitSwarmPayload
	createTasks  *jevCreateTasksPayload
	report       *jevReportSignal
	witnesses    []jevWitnessSignal
	blackboard   *BlackboardEntry
	askQ         *jevAskQuestionPayload
	perm         *jevPermEvalPayload
	attnResolved *jevAttentionResolvedPayload
	taskFinal    *jevTaskFinalizedPayload
	bypass       *jevTasksBypassedPayload
	board        *jevBoardLifecyclePayload
	kind         jevEventKind
}

type jevInitSwarmPayload struct {
	swarmID          string
	title            string
	goalPurpose      string
	permissionPolicy string
	annealingMode    string
	parentSwarmID    string
	parentTaskName   string
	depth            int
	nodeCount        int
	gateCount        int
	autoSettle       bool
	autoDepthDecay   bool
}

type jevTaskCreateItem struct {
	name              string
	purpose           string
	acceptance        string
	requiredAgent     string
	explicitCostTier  string
	suggestedCostTier string
	routedDecisionID  string
	routedTier        string
	routedBaseline    string
	routedSource      string
	ownedPaths        []string
	depCount          int
	gateDepCount      int
	witnessCount      int
	heavyCompute      bool
	readOnly          bool
}

// jevRoutedCostTier captures a synchronous active cost_router result produced
// before CreateTasksBatch acquires ls.mu so handleCreateTasks correlates outcomes
// without submitting a duplicate Beyond request.
// Pointer-containing fields precede the scalar tail.
type jevRoutedCostTier struct {
	decisionID   string
	tier         string
	baselineTier string
	source       string // "decisions" | "fallback:<name>"
	routed       bool
}

type jevBatchContext struct {
	swarmID          string
	title            string
	goalPurpose      string
	permissionPolicy string
	annealingMode    string
	caller           string
	depth            int
	maxCostTierRank  int
	totalTasksBefore int
	totalTasksAfter  int
	gateCount        int
	autoSettle       bool
	autoDepthDecay   bool
	midFlight        bool
}

type jevCreateTasksPayload struct {
	ctx   jevBatchContext
	tasks []jevTaskCreateItem
}

type jevReportSignal struct {
	swarmID               string
	taskName              string
	taskPurpose           string
	siblingSummary        string
	caller                string
	memberModel           string
	workOutcome           nex.WorkOutcome
	summary               string
	contentExcerpt        string
	delegatedChildSwarmID string
	childSwarmIDs         []string
	parentSwarmID         string
	parentTaskName        string
	swarmGoal             string
	speculativeGroup      string
	speculativeAttemptID  string
	createdAt             time.Time
	generation            uint64
	tokensSpent           uint64
	budgetLimitTokens     uint64
	downstreamCount       int
	streamingChunks       int
	depth                 int
	activeNodes           int
	tasksDone             int
	tasksTotal            int
	autoSettle            bool
	autoEscalate          bool
	speculativeWinner     bool
}

type jevWitnessSignal struct {
	swarmID             string
	taskName            string
	witness             string
	worker              string
	dissentPolicy       string
	reviewSeverity      string
	assessment          string
	challengeAssessment string
	reportSummary       string
	reportOutcome       nex.WorkOutcome
	generation          uint64
	maxAutoRework       int
	effectiveDissent    bool
	isBlockPolicy       bool
	anyBlockingDissent  bool
	allReviewed         bool
	fastRejectReady     bool
	autoSettle          bool
	autoEscalate        bool
	isSpecDefect        bool
}

type jevAskQuestionPayload struct {
	swarmID            string
	pipelineName       string
	pipelineGoal       string
	memberName         string
	taskName           string
	taskGoal           string
	acceptanceCriteria string
	conversationID     string
	source             string
	questions          []lsclient.AskQuestionEntry
}

type jevPermEvalPayload struct {
	swarmID        string
	memberName     string
	conversationID string
	stepKey        string
	policy         string
	toolName       string
	command        string
	actionSummary  string
	specSummary    string
	decision       coordinator.PermissionDecision
	pendingManual  bool
	handledOK      bool
}

type jevAttentionResolvedPayload struct {
	swarmID     string
	eventID     string
	kind        string
	taskName    string
	allow       bool
	hasGuidance bool
}

type jevTaskFinalizedPayload struct {
	swarmID         string
	taskName        string
	caller          string
	assignee        string
	assigneeModel   string
	costTier        string
	outcome         string
	disposition     string
	reason          string
	generation      uint64
	autoReclaim     bool
	autoSettled     bool
	reworkExhausted bool
}

type jevTasksBypassedPayload struct {
	swarmID string
	byTask  string
	tasks   []string
}

type jevBoardLifecyclePayload struct {
	swarmID        string
	action         string
	taskName       string
	author         string
	mentions       []string
	text           string
	meta           map[string]string
	activeTaskHint string
	toModelTier    string
	toModelRank    int
	keepPartial    bool
	childTaskNames []string
}

func jevBoolPtr(v bool) *bool { return &v }

// ---------------------------------------------------------------------------
// Manager / liveSwarm Hook Entry Points (called outside ls.mu/w.mu, or lock-free enqueue)
// ---------------------------------------------------------------------------

func (m *Manager) jevOnInitSwarm(snap *SwarmSnapshot) {
	if m == nil || snap == nil {
		return
	}
	st := m.jevState.Load()
	if st == nil {
		return
	}
	var parentSwarmID, parentTaskName string
	var depth int
	if snap.Lineage != nil {
		parentSwarmID = snap.Lineage.ParentSwarmID
		parentTaskName = snap.Lineage.ParentTaskName
		depth = snap.Lineage.Depth
	}
	st.enqueue(jevAsyncEvent{
		kind: jevEvInitSwarm,
		initSwarm: &jevInitSwarmPayload{
			swarmID:          snap.SwarmID,
			title:            snap.Title,
			goalPurpose:      snap.GoalPurpose,
			permissionPolicy: snap.PermissionPolicy,
			annealingMode:    snap.AnnealingMode,
			parentSwarmID:    parentSwarmID,
			parentTaskName:   parentTaskName,
			depth:            depth,
			nodeCount:        len(snap.Tasks),
			gateCount:        len(snap.Accords),
			autoSettle:       snap.AutoSettle,
			autoDepthDecay:   snap.AutoDepthDecay,
		},
	})
}

// snapshotJevBatchContextLocked captures CreateTasksBatch plan & annealing metadata under ls.mu.
func (m *Manager) snapshotJevBatchContextLocked(ls *liveSwarm, caller string, addedCount int) *jevBatchContext {
	if ls == nil || m == nil || m.jevState.Load() == nil || !ls.aggregate.Hydrated() {
		return nil
	}
	taskOrder := ls.aggregate.TaskOrder()
	totalAfter := len(taskOrder)
	totalBefore := totalAfter - addedCount
	if totalBefore < 0 {
		totalBefore = 0
	}
	midFlight := false
	for i := 0; i < totalBefore && i < len(taskOrder); i++ {
		if t := ls.aggregate.Task(taskOrder[i]); t != nil {
			if t.Status != TaskStatusUnclaimed && t.Status != TaskStatusWaitingDeps && t.Status != TaskStatusWaitingGate {
				midFlight = true
				break
			}
			if t.ClaimedAt != nil || t.Generation > 1 {
				midFlight = true
				break
			}
		}
	}
	return &jevBatchContext{
		swarmID:          ls.aggregate.SwarmID(),
		title:            ls.aggregate.Title(),
		goalPurpose:      ls.aggregate.GoalPurpose(),
		permissionPolicy: ls.aggregate.PermissionPolicy(),
		annealingMode:    ls.aggregate.AnnealingMode(),
		caller:           caller,
		depth:            ls.depth,
		maxCostTierRank:  ls.maxCostTierRankLocked(),
		totalTasksBefore: totalBefore,
		totalTasksAfter:  totalAfter,
		gateCount:        len(ls.aggregate.Accords().Order()),
		autoSettle:       ls.aggregate.AutoSettle(),
		autoDepthDecay:   ls.aggregate.AutoDepthDecay(),
		midFlight:        midFlight,
	}
}

// CanJevRouteCostTier reports whether active synchronous cost_router evaluation is
// ready to classify untagged tasks for swarmID without stalling on a slow transport
// or colliding with an active/ab dynamic tapering start-router.
func (m *Manager) CanJevRouteCostTier(swarmID string) bool {
	if m == nil {
		return false
	}
	runner := m.jevRunner.Load()
	if runner == nil || !runner.IsHookActive(decisions.HookCostRouter) {
		return false
	}
	if !runner.IsFastTransport() && !runner.HasFallbackDecider() {
		return false
	}
	m.mu.RLock()
	ls := m.swarms[swarmID]
	m.mu.RUnlock()
	if ls == nil {
		return false
	}
	ls.mu.Lock()
	pol := m.dynamicModel.effectivePolicyLocked(ls)
	skip := !ls.aggregate.Hydrated() || (isTaperActuatingMode(pol.Mode) && pol.StartRoutingEnabled)
	ls.mu.Unlock()
	return !skip
}

// jevRouteCostTiers synchronously evaluates cost_router via the fast Decisions API
// (or optional FallbackDecider) for tasks whose CostTier is unset or "auto".
// It runs strictly outside ls.mu, skips actuation when DynamicModelPolicy is actively
// running start routing (to avoid double-calling Beyond or skewing A/B taper arms),
// skips blocking calls on slow transports (e.g. stubby CLI) when no fallback decider
// is attached, and fails open cleanly to SuggestAutoTaskCostTier.
func (m *Manager) jevRouteCostTiers(ctx context.Context, ls *liveSwarm, reqs []CreateTaskRequest) ([]CreateTaskRequest, []jevRoutedCostTier) {
	if m == nil || ls == nil || len(reqs) == 0 {
		return reqs, nil
	}
	runner := m.jevRunner.Load()
	if runner == nil || !runner.IsHookActive(decisions.HookCostRouter) {
		return reqs, nil
	}
	if !runner.IsFastTransport() && !runner.HasFallbackDecider() {
		return reqs, nil
	}
	var untagged []int
	for i := range reqs {
		if NormalizeCostTier(reqs[i].CostTier) == "" && strings.TrimSpace(reqs[i].Purpose) != "" {
			untagged = append(untagged, i)
		}
	}
	if len(untagged) == 0 {
		return reqs, nil
	}

	ls.mu.Lock()
	if !ls.aggregate.Hydrated() {
		ls.mu.Unlock()
		return reqs, nil
	}
	pol := m.dynamicModel.effectivePolicyLocked(ls)
	skipForTaper := isTaperActuatingMode(pol.Mode) && pol.StartRoutingEnabled
	swarmID := ls.aggregate.SwarmID()
	depth := ls.depth
	annealingMode := ls.aggregate.AnnealingMode()
	autoDepthDecay := ls.aggregate.AutoDepthDecay()
	maxRank := ls.maxCostTierRankLocked()
	ls.mu.Unlock()

	if skipForTaper {
		return reqs, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	outReqs := slices.Clone(reqs)
	routed := make([]jevRoutedCostTier, len(reqs))
	timeout := runner.CostRouterTimeout()
	sem := make(chan struct{}, min(4, len(untagged)))
	var wg sync.WaitGroup

	for _, idx := range untagged {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			req := outReqs[i]
			name := sanitizeName(req.Name)
			if name == "" {
				name = req.Name
			}
			heavy := false
			if req.HeavyCompute != nil {
				heavy = *req.HeavyCompute
			} else {
				heavy = InferHeavyCompute(name, req.Purpose, req.CapabilityTags)
			}
			suggested := SuggestAutoTaskCostTier(name, req.Purpose, req.ReadOnly)
			item := jevTaskCreateItem{
				name:              name,
				suggestedCostTier: suggested,
				heavyCompute:      heavy,
				readOnly:          req.ReadOnly,
			}
			baseTier, clamped := resolveJevBaselineCostTier(item, maxRank)
			ctxSummary := fmt.Sprintf(
				"swarm=%s depth=%d annealing=%s auto_depth_decay=%t max_cost_tier_rank=%d clamped=%t explicit_tier=none suggested_tier=%s heavy_compute=%t witnesses=%d",
				swarmID, depth, nonEmpty(annealingMode, "off"), autoDepthDecay,
				maxRank, clamped, nonEmpty(suggested, "none"), heavy, len(req.Witnesses),
			)
			spec := decisions.BuildCostRouterPrompt(decisions.CostRouterInput{
				TaskName:           name,
				Purpose:            req.Purpose,
				AcceptanceCriteria: req.AcceptanceCriteria,
				Agent:              req.RequiredAgent,
				CurrentTier:        baseTier,
				ContextSummary:     ctxSummary,
				OwnedPaths:         req.OwnedPaths,
				ReadOnly:           req.ReadOnly,
			})
			evalCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			res, source, evalErr := runner.EvaluateWithFallback(evalCtx, spec, decisions.ShadowMeta{
				SwarmID:       swarmID,
				TaskName:      name,
				RunID:         swarmID,
				NodeID:        name,
				BaselineLabel: baseTier,
			})
			if evalErr != nil || res.Blocked {
				// Fail open: preserve existing keyword default when unclassified.
				if suggested != "" {
					outReqs[i].CostTier = suggested
				}
				return
			}
			pred := NormalizeCostTier(res.Observation.PredictedLabel)
			switch pred {
			case CostTierTrivial, CostTierStandard, CostTierComplex, CostTierCritical:
			default:
				if suggested != "" {
					outReqs[i].CostTier = suggested
				}
				return
			}
			if maxRank > 0 && CostTierRank(pred) > maxRank {
				pred = CostTierFromRank(maxRank)
			}
			outReqs[i].CostTier = pred
			routed[i] = jevRoutedCostTier{
				decisionID:   res.DecisionID,
				tier:         pred,
				baselineTier: baseTier,
				source:       source,
				routed:       true,
			}
		}(idx)
	}
	wg.Wait()
	return outReqs, routed
}

func (m *Manager) jevOnCreateTasksBatch(bctx *jevBatchContext, tasks []*TaskRecord) {
	m.jevOnCreateTasksBatchRouted(bctx, tasks, nil)
}

func (m *Manager) jevOnCreateTasksBatchRouted(bctx *jevBatchContext, tasks []*TaskRecord, routed []jevRoutedCostTier) {
	if m == nil || bctx == nil || len(tasks) == 0 {
		return
	}
	st := m.jevState.Load()
	if st == nil {
		return
	}
	items := make([]jevTaskCreateItem, 0, len(tasks))
	for i, rec := range tasks {
		if rec == nil {
			continue
		}
		item := jevTaskCreateItem{
			name:              rec.Name,
			purpose:           rec.Purpose,
			acceptance:        rec.AcceptanceCriteria,
			requiredAgent:     rec.RequiredAgent,
			explicitCostTier:  NormalizeCostTier(rec.CostTier),
			suggestedCostTier: SuggestAutoTaskCostTier(rec.Name, rec.Purpose, rec.ReadOnly),
			ownedPaths:        slices.Clone(rec.OwnedPaths),
			depCount:          len(rec.PendingDeps),
			gateDepCount:      len(rec.GateDeps),
			witnessCount:      len(rec.RequiredWitnesses),
			heavyCompute:      rec.HeavyCompute,
			readOnly:          rec.ReadOnly,
		}
		if i < len(routed) && routed[i].routed {
			item.routedDecisionID = routed[i].decisionID
			item.routedTier = routed[i].tier
			item.routedBaseline = routed[i].baselineTier
			item.routedSource = routed[i].source
		}
		items = append(items, item)
	}
	if len(items) == 0 {
		return
	}
	st.enqueue(jevAsyncEvent{
		kind: jevEvCreateTasks,
		createTasks: &jevCreateTasksPayload{
			ctx:   *bctx,
			tasks: items,
		},
	})
}

// snapshotJevReportSignalLocked captures ReportWork context right before ls.mu.Unlock().
func (m *Manager) snapshotJevReportSignalLocked(ls *liveSwarm, rec *TaskRecord, caller string, workOutcome nex.WorkOutcome, rawContent string) *jevReportSignal {
	if ls == nil || m == nil || m.jevState.Load() == nil || !ls.aggregate.Hydrated() || rec == nil {
		return nil
	}
	memberModel := ""
	if mem := ls.aggregate.Member(caller); mem != nil {
		memberModel = nonEmpty(mem.ModelLabel, mem.ModelEnum)
	}
	taskOrder := ls.aggregate.TaskOrder()
	tasks := ls.aggregate.Tasks()
	downstreamCount := 0
	for _, tn := range taskOrder {
		if ot := tasks[tn]; ot != nil && ot.Name != rec.Name {
			for _, d := range ot.PendingDeps {
				if d.TaskName == rec.Name {
					downstreamCount++
					break
				}
			}
		}
	}
	tasksDone := 0
	activeNodes := 0
	tasksTotal := len(taskOrder)
	var siblingNames []string
	for _, tn := range taskOrder {
		ot := tasks[tn]
		if ot == nil {
			continue
		}
		if ot.Status == TaskStatusAccepted || ot.Status == TaskStatusReported || ot.Status == TaskStatusReviewed {
			tasksDone++
		} else if ot.Status == TaskStatusActive {
			activeNodes++
		}
		if ot.Name != rec.Name && len(siblingNames) < 12 {
			siblingNames = append(siblingNames, fmt.Sprintf("%s(%s)", ot.Name, ot.Status))
		}
	}
	var parentSwarmID, parentTaskName string
	if lin := ls.aggregate.Lineage(); lin != nil {
		parentSwarmID = lin.ParentSwarmID
		parentTaskName = lin.ParentTaskName
	}
	var tokensSpent, budgetLimit uint64
	if bud := ls.aggregate.Budget(); bud != nil {
		tokensSpent = bud.UsedTokens
		budgetLimit = bud.MaxTokens
	}
	return &jevReportSignal{
		swarmID:               ls.aggregate.SwarmID(),
		taskName:              rec.Name,
		taskPurpose:           truncateText(rec.Purpose, 600),
		siblingSummary:        strings.Join(siblingNames, ", "),
		caller:                caller,
		memberModel:           memberModel,
		workOutcome:           workOutcome,
		summary:               rec.ReportSummary,
		contentExcerpt:        truncateText(rawContent, 1000),
		delegatedChildSwarmID: rec.DelegatedChildSwarmID,
		childSwarmIDs:         slices.Clone(rec.ChildSwarmIDs),
		parentSwarmID:         parentSwarmID,
		parentTaskName:        parentTaskName,
		swarmGoal:             ls.aggregate.GoalPurpose(),
		speculativeGroup:      rec.SpeculativeGroup,
		speculativeAttemptID:  rec.SpeculativeAttemptID,
		createdAt:             ls.aggregate.CreatedAt(),
		generation:            rec.Generation,
		tokensSpent:           tokensSpent,
		budgetLimitTokens:     budgetLimit,
		downstreamCount:       downstreamCount,
		streamingChunks:       rec.StreamingChunks,
		depth:                 ls.depth,
		activeNodes:           activeNodes,
		tasksDone:             tasksDone,
		tasksTotal:            tasksTotal,
		autoSettle:            ls.aggregate.AutoSettle(),
		autoEscalate:          ls.aggregate.AutoEscalate(),
		speculativeWinner:     rec.SpeculativeWinner,
	}
}

func (m *Manager) jevOnReportWork(sig *jevReportSignal) {
	if m == nil || sig == nil {
		return
	}
	st := m.jevState.Load()
	if st == nil {
		return
	}
	st.enqueue(jevAsyncEvent{
		kind:   jevEvReportWork,
		report: sig,
	})
}

// jevEnqueueWitnessSignalLocked snapshots dissent_triage / AutoSettle-accept inside
// witnessReviewLocked BEFORE AutoRework/resolveTaskLocked/rework_exhausted executes
// and enqueues lock-free to the async Jev worker so FIFO order precedes resolution.
func (m *Manager) jevEnqueueWitnessSignalLocked(
	ls *liveSwarm,
	rec *TaskRecord,
	caller string,
	req WitnessReviewRequest,
	revRec ReviewRecord,
	effectiveDissent, isBlockPolicy, anyBlockingDissent, allReviewed, fastRejectReady bool,
) {
	if ls == nil || m == nil || !ls.aggregate.Hydrated() || rec == nil {
		return
	}
	st := m.jevState.Load()
	if st == nil {
		return
	}
	wantDissent := effectiveDissent && isBlockPolicy
	wantAutoAccept := ls.aggregate.AutoSettle() && (allReviewed || fastRejectReady) && !anyBlockingDissent && rec.ReportOutcome != nex.WorkSpecDefect
	if !wantDissent && !wantAutoAccept {
		return
	}
	maxRework := ls.aggregate.MaxAutoRework()
	if maxRework <= 0 {
		maxRework = 2
	}
	sig := jevWitnessSignal{
		swarmID:             ls.aggregate.SwarmID(),
		taskName:            rec.Name,
		witness:             caller,
		worker:              rec.Assignee,
		dissentPolicy:       rec.DissentPolicy,
		reviewSeverity:      string(revRec.ReviewSeverity),
		assessment:          req.Assessment,
		challengeAssessment: req.ChallengeAssessment,
		reportSummary:       rec.ReportSummary,
		reportOutcome:       rec.ReportOutcome,
		generation:          rec.Generation,
		maxAutoRework:       maxRework,
		effectiveDissent:    effectiveDissent,
		isBlockPolicy:       isBlockPolicy,
		anyBlockingDissent:  anyBlockingDissent,
		allReviewed:         allReviewed,
		fastRejectReady:     fastRejectReady,
		autoSettle:          ls.aggregate.AutoSettle(),
		autoEscalate:        ls.aggregate.AutoEscalate(),
		isSpecDefect:        rec.ReportOutcome == nex.WorkSpecDefect,
	}
	st.enqueue(jevAsyncEvent{
		kind:      jevEvWitnessReview,
		witnesses: []jevWitnessSignal{sig},
	})
}

func (m *Manager) jevOnBlackboardPut(entry BlackboardEntry) {
	if m == nil {
		return
	}
	if entry.Kind != BlackboardKindHazard && entry.Kind != BlackboardKindContract && entry.Kind != BlackboardKindInterfaceReservation {
		return
	}
	st := m.jevState.Load()
	if st == nil {
		return
	}
	cp := entry
	cp.Files = slices.Clone(entry.Files)
	st.enqueue(jevAsyncEvent{
		kind:       jevEvBlackboardPut,
		blackboard: &cp,
	})
}

func (m *Manager) jevOnAskQuestion(target watchedMember, ws lsclient.WaitingStep, answers []lsclient.AskQuestionEntry, source string) {
	if m == nil || len(answers) == 0 {
		return
	}
	st := m.jevState.Load()
	if st == nil {
		return
	}
	qs := make([]lsclient.AskQuestionEntry, len(answers))
	for i, a := range answers {
		qs[i] = lsclient.AskQuestionEntry{
			Question:          a.Question,
			Options:           slices.Clone(a.Options),
			IsMultiSelect:     a.IsMultiSelect,
			SelectedOptionIDs: slices.Clone(a.SelectedOptionIDs),
			WriteInResponse:   a.WriteInResponse,
			Skipped:           a.Skipped,
		}
	}
	st.enqueue(jevAsyncEvent{
		kind: jevEvAskQuestion,
		askQ: &jevAskQuestionPayload{
			swarmID:        target.swarmID,
			pipelineName:   target.swarmID,
			pipelineGoal:   target.swarmGoal,
			memberName:     target.memberName,
			conversationID: ws.ConversationID,
			source:         source,
			questions:      qs,
		},
	})
}

func (m *Manager) jevOnPermissionEval(target watchedMember, ws lsclient.WaitingStep, dec coordinator.PermissionDecision, stepKey string, pendingManual, handledOK bool) {
	if m == nil {
		return
	}
	if target.permissionPolicy != schema.PermissionPolicyStrict && target.permissionPolicy != schema.PermissionPolicyBoundedResearch {
		return
	}
	st := m.jevState.Load()
	if st == nil {
		return
	}
	toolName, cmd, summary, rawSpec := extractPermSpecDetails(ws.PermissionSpec)
	st.enqueue(jevAsyncEvent{
		kind: jevEvPermEval,
		perm: &jevPermEvalPayload{
			swarmID:        target.swarmID,
			memberName:     target.memberName,
			conversationID: ws.ConversationID,
			stepKey:        stepKey,
			policy:         target.permissionPolicy,
			toolName:       toolName,
			command:        cmd,
			actionSummary:  summary,
			specSummary:    rawSpec,
			decision:       dec,
			pendingManual:  pendingManual,
			handledOK:      handledOK,
		},
	})
}

func (m *Manager) jevOnAttentionResolved(swarmID, eventID, kind, taskName string, allow, hasGuidance bool) {
	if m == nil || swarmID == "" || eventID == "" {
		return
	}
	st := m.jevState.Load()
	if st == nil {
		return
	}
	st.enqueue(jevAsyncEvent{
		kind: jevEvAttentionResolved,
		attnResolved: &jevAttentionResolvedPayload{
			swarmID:     swarmID,
			eventID:     eventID,
			kind:        kind,
			taskName:    taskName,
			allow:       allow,
			hasGuidance: hasGuidance,
		},
	})
}

// jevEnqueueTaskFinalizedLocked enqueues task finalization correlation inside ls.mu
// using ONLY an atomic load + non-blocking buffered channel send (zero lock acquisition).
func (m *Manager) jevEnqueueTaskFinalizedLocked(ls *liveSwarm, rec *TaskRecord, caller, outcome, disposition string, autoReclaim, autoSettled, reworkExhausted bool) {
	if ls == nil || m == nil || !ls.aggregate.Hydrated() || rec == nil {
		return
	}
	st := m.jevState.Load()
	if st == nil {
		return
	}
	var assigneeModel string
	if rec.Assignee != "" {
		if am := ls.aggregate.Member(rec.Assignee); am != nil {
			assigneeModel = nonEmpty(am.ModelLabel, nonEmpty(am.ModelEnum, am.CostTier))
		}
	}
	st.enqueue(jevAsyncEvent{
		kind: jevEvTaskFinalized,
		taskFinal: &jevTaskFinalizedPayload{
			swarmID:         ls.aggregate.SwarmID(),
			taskName:        rec.Name,
			caller:          caller,
			assignee:        rec.Assignee,
			assigneeModel:   assigneeModel,
			costTier:        rec.CostTier,
			outcome:         outcome,
			disposition:     disposition,
			reason:          rec.ResolutionReason,
			generation:      rec.Generation,
			autoReclaim:     autoReclaim,
			autoSettled:     autoSettled,
			reworkExhausted: reworkExhausted,
		},
	})
}

// jevEnqueueBypassedLocked enqueues newly bypassed task names inside ls.mu without taking extra locks.
func (m *Manager) jevEnqueueBypassedLocked(ls *liveSwarm, byTask string, bypassed []string) {
	if ls == nil || m == nil || !ls.aggregate.Hydrated() || len(bypassed) == 0 {
		return
	}
	st := m.jevState.Load()
	if st == nil {
		return
	}
	st.enqueue(jevAsyncEvent{
		kind: jevEvTaskBypassed,
		bypass: &jevTasksBypassedPayload{
			swarmID: ls.aggregate.SwarmID(),
			byTask:  byTask,
			tasks:   slices.Clone(bypassed),
		},
	})
}

// jevEnqueueBoardLifecycleLocked captures lifecycle/mutation/escalation/prune board events
// lock-free inside appendBoardLocked.
func (m *Manager) jevEnqueueBoardLifecycleLocked(ls *liveSwarm, e BoardEntry) {
	if ls == nil || m == nil || !ls.aggregate.Hydrated() {
		return
	}
	switch e.Action {
	case "task_claimed", "model_escalated", "task_skipped", "task_superseded", "task_cancelled",
		"task_split", "task_rewired", "task_updated", "auto_paused",
		"swarm_pruned", "child_swarm_pruned", "swarm_completed", "swarm_cancelled", "spec_defect_routed":
	default:
		return
	}
	st := m.jevState.Load()
	if st == nil {
		return
	}
	var metaCopy map[string]string
	if len(e.Meta) > 0 {
		metaCopy = make(map[string]string, len(e.Meta))
		for k, v := range e.Meta {
			metaCopy[k] = v
		}
	}
	payload := &jevBoardLifecyclePayload{
		swarmID:  ls.aggregate.SwarmID(),
		action:   e.Action,
		taskName: e.TaskName,
		author:   e.Author,
		mentions: slices.Clone(e.Mentions),
		text:     e.Text,
		meta:     metaCopy,
	}
	if e.Action == "model_escalated" && len(e.Mentions) > 0 {
		memName := e.Mentions[0]
		for _, tn := range ls.aggregate.TaskOrder() {
			t := ls.aggregate.Task(tn)
			if t == nil {
				continue
			}
			if t.Assignee == memName && (t.Status == TaskStatusActive || t.Status == TaskStatusRejected || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) {
				payload.activeTaskHint = t.Name
				break
			}
			if t.PendingReclaim != nil && t.PendingReclaim.Assignee == memName {
				payload.activeTaskHint = t.Name
				break
			}
		}
		if e.Meta != nil {
			toRank := InferModelCostRank(e.Meta["to_model"], e.Meta["to_enum"], e.Meta["to_alias"])
			if toRank > 0 {
				payload.toModelRank = toRank
				payload.toModelTier = CostTierFromRank(toRank)
			}
		}
	}
	if e.Action == "swarm_pruned" {
		if e.Meta != nil {
			payload.keepPartial = e.Meta["keep_partial"] == "true"
		}
		payload.childTaskNames = ls.aggregate.TaskOrder()
	}
	if e.Action == "task_skipped" || e.Action == "task_superseded" || e.Action == "task_cancelled" {
		for _, tn := range ls.aggregate.TaskOrder() {
			if t := ls.aggregate.Task(tn); t != nil && t.Status == TaskStatusBypassed {
				if t.BypassedByTask == e.TaskName || (e.Meta != nil && strings.Contains(e.Meta["bypassed"], t.Name)) {
					payload.childTaskNames = append(payload.childTaskNames, t.Name)
				}
			}
		}
	}
	st.enqueue(jevAsyncEvent{
		kind:  jevEvBoardLifecycle,
		board: payload,
	})
}

// ---------------------------------------------------------------------------
// Single-Goroutine FIFO Handlers (all map accesses are race-free & off-lock)
// ---------------------------------------------------------------------------

func (st *jevHookState) handleInitSwarm(p *jevInitSwarmPayload) {
	if p.depth > 0 && p.parentSwarmID != "" {
		st.childInfo[p.swarmID] = &jevChildMeta{
			parentSwarmID: p.parentSwarmID,
			parentTask:    p.parentTaskName,
			hypothesis:    p.goalPurpose,
			depth:         p.depth,
		}
		if p.parentTaskName != "" {
			st.correlateOpenDAGReflexTask(
				jevTaskKey{swarmID: p.parentSwarmID, taskName: p.parentTaskName},
				"sprout_subswarm",
				true,
				"spawned child swarm "+p.swarmID,
			)
		}
	}
	if st.runner == nil {
		return
	}
	decID := st.nextID(decisions.HookPlanLint, p.swarmID, "init")
	spec := decisions.BuildPlanLintPrompt(decisions.PlanLintInput{
		PipelineName:       nonEmpty(p.title, p.swarmID),
		Description:        p.goalPurpose,
		PermissionPolicy:   p.permissionPolicy,
		Summary:            fmt.Sprintf("init_swarm id=%s depth=%d parent=%s auto_settle=%t annealing=%s auto_depth_decay=%t", p.swarmID, p.depth, p.parentSwarmID, p.autoSettle, p.annealingMode, p.autoDepthDecay),
		CoordinatorEnabled: true,
		NodeCount:          p.nodeCount,
		GateCount:          p.gateCount,
	})
	baseSound := strings.TrimSpace(p.goalPurpose) != ""
	baseLbl := "true"
	if !baseSound {
		baseLbl = "false"
	}
	st.runner.SubmitPrompt(spec, decisions.ShadowMeta{
		DecisionID:    decID,
		SwarmID:       p.swarmID,
		RunID:         p.swarmID,
		BaselineLabel: baseLbl,
		BaselineBool:  jevBoolPtr(baseSound),
	})
	st.swarmPlans[p.swarmID] = append(st.swarmPlans[p.swarmID], &jevPlanLintEntry{
		decisionID: decID,
		swarmID:    p.swarmID,
	})
}

func (st *jevHookState) handleCreateTasks(p *jevCreateTasksPayload) {
	if st.runner == nil {
		return
	}
	bctx := p.ctx

	// If tasks are being added mid-flight to an already-active swarm, correlate earlier open plan_lint
	// and dag_reflex entries (organic follow-up task appended after prior work reports/hazards).
	if bctx.midFlight {
		note := fmt.Sprintf("mid_flight_task_creation(+%d tasks)", len(p.tasks))
		st.markSwarmPlanMutated(bctx.swarmID, note)
		st.correlateOpenDAGReflexSwarm(bctx.swarmID, "add_followup", true, note)
	}

	// 1. plan_lint for the newly declared task batch.
	var summaryLines []string
	pendingSet := make(map[string]bool, len(p.tasks))
	var warnNotes []string
	if bctx.midFlight {
		warnNotes = append(warnNotes, "mid_flight_task_creation")
	}
	if bctx.permissionPolicy == schema.PermissionPolicyYOLO {
		warnNotes = append(warnNotes, "permission_policy=yolo")
	}
	for _, t := range p.tasks {
		pendingSet[t.name] = true
		if len(t.ownedPaths) > 0 && t.witnessCount == 0 {
			warnNotes = append(warnNotes, fmt.Sprintf("task %s mutates %d paths with default witnesses", t.name, len(t.ownedPaths)))
		}
		summaryLines = append(summaryLines, fmt.Sprintf("- %s (agent=%s ro=%t tier=%s deps=%d): %s",
			t.name, t.requiredAgent, t.readOnly, nonEmpty(t.explicitCostTier, nonEmpty(t.suggestedCostTier, "auto")), t.depCount, truncateText(t.purpose, 140)))
	}
	lintID := st.nextID(decisions.HookPlanLint, bctx.swarmID, "tasks")
	lintSpec := decisions.BuildPlanLintPrompt(decisions.PlanLintInput{
		PipelineName:       nonEmpty(bctx.title, bctx.swarmID),
		Description:        bctx.goalPurpose,
		PermissionPolicy:   bctx.permissionPolicy,
		Warnings:           strings.Join(warnNotes, "; "),
		Summary:            strings.Join(summaryLines, "\n"),
		CoordinatorEnabled: true,
		NodeCount:          bctx.totalTasksAfter,
		GateCount:          bctx.gateCount,
	})
	firstTask := p.tasks[0].name
	st.runner.SubmitPrompt(lintSpec, decisions.ShadowMeta{
		DecisionID:    lintID,
		SwarmID:       bctx.swarmID,
		TaskName:      firstTask,
		RunID:         bctx.swarmID,
		BaselineLabel: "true",
		BaselineBool:  jevBoolPtr(true),
	})
	st.batchPlans[bctx.swarmID] = append(st.batchPlans[bctx.swarmID], &jevBatchPlanEntry{
		decisionID: lintID,
		swarmID:    bctx.swarmID,
		pending:    pendingSet,
	})

	// 2. cost_router for each created task, factoring SuggestAutoTaskCostTier & annealing boundaries.
	// Tasks already routed synchronously by jevRouteCostTiers register directly for delayed outcome
	// correlation without firing a duplicate Beyond request.
	for _, t := range p.tasks {
		if t.routedDecisionID != "" {
			st.costRouters[jevTaskKey{swarmID: bctx.swarmID, taskName: t.name}] = &jevCostRouterEntry{
				decisionID:   t.routedDecisionID,
				baselineTier: t.routedBaseline,
				initialRank:  CostTierRank(nonEmpty(t.routedTier, t.routedBaseline)),
			}
			continue
		}
		tier, clamped := resolveJevBaselineCostTier(t, bctx.maxCostTierRank)
		costID := st.nextID(decisions.HookCostRouter, bctx.swarmID, t.name)
		ctxSummary := fmt.Sprintf(
			"swarm=%s depth=%d annealing=%s auto_depth_decay=%t max_cost_tier_rank=%d clamped=%t explicit_tier=%s suggested_tier=%s heavy_compute=%t witnesses=%d",
			bctx.swarmID, bctx.depth, nonEmpty(bctx.annealingMode, "off"), bctx.autoDepthDecay,
			bctx.maxCostTierRank, clamped, nonEmpty(t.explicitCostTier, "none"), nonEmpty(t.suggestedCostTier, "none"),
			t.heavyCompute, t.witnessCount,
		)
		costSpec := decisions.BuildCostRouterPrompt(decisions.CostRouterInput{
			TaskName:           t.name,
			Purpose:            t.purpose,
			AcceptanceCriteria: t.acceptance,
			Agent:              t.requiredAgent,
			CurrentTier:        tier,
			ContextSummary:     ctxSummary,
			OwnedPaths:         t.ownedPaths,
			ReadOnly:           t.readOnly,
		})
		st.runner.SubmitPrompt(costSpec, decisions.ShadowMeta{
			DecisionID:    costID,
			SwarmID:       bctx.swarmID,
			TaskName:      t.name,
			RunID:         bctx.swarmID,
			NodeID:        t.name,
			BaselineLabel: tier,
		})
		st.costRouters[jevTaskKey{swarmID: bctx.swarmID, taskName: t.name}] = &jevCostRouterEntry{
			decisionID:   costID,
			baselineTier: tier,
			initialRank:  CostTierRank(tier),
		}
	}
}

func resolveJevBaselineCostTier(t jevTaskCreateItem, maxRank int) (tier string, clamped bool) {
	switch {
	case t.explicitCostTier != "":
		tier = t.explicitCostTier
	case t.suggestedCostTier != "":
		tier = t.suggestedCostTier
	case t.heavyCompute:
		tier = CostTierComplex
	default:
		tier = CostTierStandard
	}
	if maxRank > 0 {
		if r := CostTierRank(tier); r > maxRank {
			tier = CostTierFromRank(maxRank)
			clamped = true
		}
	}
	switch NormalizeCostTier(tier) {
	case CostTierTrivial, CostTierStandard, CostTierComplex, CostTierCritical:
		return NormalizeCostTier(tier), clamped
	default:
		return CostTierStandard, clamped
	}
}

func (st *jevHookState) handleReportWork(sig *jevReportSignal) {
	if sig.caller != "" {
		st.memberTasks[sig.swarmID+"|"+sig.caller] = sig.taskName
		st.taskAssignees[jevTaskKey{swarmID: sig.swarmID, taskName: sig.taskName}] = sig.caller
	}
	if sig.speculativeGroup != "" && sig.speculativeWinner {
		st.specWinners[sig.swarmID+"|"+sig.speculativeGroup] = sig.taskName
	}
	if st.runner == nil {
		return
	}

	tk := jevTaskKey{swarmID: sig.swarmID, taskName: sig.taskName}

	// 1. dag_reflex (shadow-only): evaluate whether organic DAG topology surgery is warranted
	// on every work report (completed reports can uncover follow-ups, wide scope, or pruning).
	{
		trigger := "work_reported"
		baseline := "none"
		switch sig.workOutcome {
		case nex.WorkAttempted:
			trigger = "work_attempted"
		case nex.WorkFailedSafely:
			trigger = "work_failed_safely"
		case nex.WorkSpecDefect:
			trigger = "spec_defect_reported"
			baseline = "rewire"
		}
		var budgetRemPct float64
		if sig.budgetLimitTokens > 0 && sig.tokensSpent < sig.budgetLimitTokens {
			budgetRemPct = 100.0 * float64(sig.budgetLimitTokens-sig.tokensSpent) / float64(sig.budgetLimitTokens)
		}
		detail := fmt.Sprintf("work_outcome=%s: %s", sig.workOutcome, nonEmpty(sig.summary, sig.contentExcerpt))
		reflexID := st.nextID(decisions.HookDAGReflex, sig.swarmID, sig.taskName)
		reflexSpec := decisions.BuildDAGReflexPrompt(decisions.DAGReflexInput{
			RunID:              sig.swarmID,
			TriggerEvent:       trigger,
			SwarmGoal:          sig.swarmGoal,
			NodeID:             sig.taskName,
			NodeName:           sig.taskName,
			Agent:              sig.caller,
			Model:              sig.memberModel,
			OnFailure:          fmt.Sprintf("auto_settle=%t", sig.autoSettle),
			TaskSummary:        sig.taskPurpose,
			SiblingSummary:     sig.siblingSummary,
			ErrorMessage:       detail,
			PartialOutput:      sig.contentExcerpt,
			BudgetRemainingPct: budgetRemPct,
			Attempt:            int(max(1, sig.generation)),
			MaxRetries:         2,
			DownstreamCount:    sig.downstreamCount,
			ActiveNodes:        sig.activeNodes,
			TotalNodes:         sig.tasksTotal,
			DAGDepth:           sig.depth,
		})
		swarmID, taskName, gen := sig.swarmID, sig.taskName, sig.generation
		st.submitWithAdvisory(reflexSpec, decisions.ShadowMeta{
			DecisionID:    reflexID,
			SwarmID:       swarmID,
			TaskName:      taskName,
			RunID:         swarmID,
			NodeID:        taskName,
			BaselineLabel: baseline,
		}, func(res decisions.SyncDecisionResult, source string) {
			st.handleDAGReflexAdvisory(swarmID, taskName, gen, res, source)
		})
		st.dagReflexes[tk] = append(st.dagReflexes[tk], &jevDAGReflexEntry{
			decisionID:    reflexID,
			baselineLabel: baseline,
			author:        sig.caller,
		})
	}

	// 2. branch_prune for SpeculativeGroup, StreamingChunks, child swarm mid-flight, or delegated children.
	isChildSwarm := sig.depth > 0 && sig.parentSwarmID != ""
	hasSpecOrStream := sig.speculativeGroup != "" || sig.streamingChunks > 0
	hasChildDelegation := sig.delegatedChildSwarmID != "" || len(sig.childSwarmIDs) > 0
	if isChildSwarm || hasSpecOrStream || hasChildDelegation {
		siblingWinner := false
		parentID := sig.parentSwarmID
		childID := sig.swarmID
		hyp := nonEmpty(sig.swarmGoal, sig.taskName)
		if !isChildSwarm {
			parentID = sig.swarmID
			if sig.delegatedChildSwarmID != "" {
				childID = sig.delegatedChildSwarmID
			} else if len(sig.childSwarmIDs) > 0 {
				childID = sig.childSwarmIDs[0]
			} else {
				childID = sig.taskName
			}
		} else {
			if w := st.parentWinners[parentID]; w != "" && w != childID {
				siblingWinner = true
			}
			if info := st.childInfo[childID]; info != nil && info.hypothesis != "" {
				hyp = info.hypothesis
			}
		}
		if sig.speculativeGroup != "" {
			if w := st.specWinners[sig.swarmID+"|"+sig.speculativeGroup]; w != "" && w != sig.taskName {
				siblingWinner = true
			}
		}

		baseline := "keep"
		switch {
		case sig.speculativeWinner:
			baseline = "keep"
		case siblingWinner:
			baseline = "prune_lost"
		case sig.workOutcome == nex.WorkFailedSafely || sig.workOutcome == nex.WorkSpecDefect:
			baseline = "prune_stalled"
		}

		var elapsedSec int64
		if !sig.createdAt.IsZero() {
			elapsedSec = int64(time.Since(sig.createdAt).Seconds())
			if elapsedSec < 0 {
				elapsedSec = 0
			}
		}
		summary := fmt.Sprintf("task=%s gen=%d outcome=%s stream_chunks=%d spec_group=%s spec_attempt=%s: %s",
			sig.taskName, sig.generation, sig.workOutcome, sig.streamingChunks, sig.speculativeGroup, sig.speculativeAttemptID, sig.summary)

		pruneID := st.nextID(decisions.HookBranchPrune, sig.swarmID, sig.taskName)
		pruneSpec := decisions.BuildBranchPrunePrompt(decisions.BranchPruneInput{
			ParentSwarmID:      parentID,
			ChildSwarmID:       childID,
			Hypothesis:         hyp,
			LatestSummary:      summary,
			Depth:              sig.depth,
			ElapsedSeconds:     elapsedSec,
			TokensSpent:        int64(sig.tokensSpent),
			TasksDone:          sig.tasksDone,
			TasksTotal:         sig.tasksTotal,
			SiblingWinnerFound: siblingWinner,
		})
		st.runner.SubmitPrompt(pruneSpec, decisions.ShadowMeta{
			DecisionID:    pruneID,
			SwarmID:       sig.swarmID,
			TaskName:      sig.taskName,
			RunID:         sig.swarmID,
			NodeID:        childID,
			BaselineLabel: baseline,
		})
		entry := &jevBranchEntry{
			decisionID:    pruneID,
			swarmID:       sig.swarmID,
			taskName:      sig.taskName,
			childSwarmID:  childID,
			parentSwarmID: parentID,
			specGroup:     sig.speculativeGroup,
			baseline:      baseline,
			winner:        sig.speculativeWinner,
		}
		st.branchByTask[tk] = entry
		if isChildSwarm || sig.delegatedChildSwarmID != "" {
			st.branchByChild[childID] = entry
		}
	}
}

func (st *jevHookState) handleWitnessReview(sig *jevWitnessSignal) {
	if st.runner == nil {
		return
	}
	tk := jevTaskKey{swarmID: sig.swarmID, taskName: sig.taskName}

	// 1. dissent_triage on blocking dissent BEFORE AutoRework/escalate.
	if sig.effectiveDissent && sig.isBlockPolicy {
		baseline := "rework"
		switch {
		case sig.isSpecDefect:
			baseline = "reject_or_abort"
		case sig.autoSettle:
			if int(sig.generation) <= sig.maxAutoRework {
				baseline = "rework"
			} else {
				baseline = "escalate_witness"
			}
		default:
			if !sig.allReviewed {
				baseline = "escalate_witness"
			}
		}
		disID := st.nextID(decisions.HookDissentTriage, sig.swarmID, sig.taskName)
		spec := decisions.BuildDissentTriagePrompt(decisions.DissentTriageInput{
			SwarmID:             sig.swarmID,
			TaskName:            sig.taskName,
			DissentPolicy:       sig.dissentPolicy,
			Witness:             sig.witness,
			Worker:              sig.worker,
			ReviewSeverity:      sig.reviewSeverity,
			Assessment:          sig.assessment,
			ChallengeAssessment: sig.challengeAssessment,
			ReportSummary:       sig.reportSummary,
			Generation:          sig.generation,
		})
		swarmID, taskName, gen := sig.swarmID, sig.taskName, sig.generation
		st.submitWithAdvisory(spec, decisions.ShadowMeta{
			DecisionID:    disID,
			SwarmID:       swarmID,
			TaskName:      taskName,
			RunID:         swarmID,
			NodeID:        taskName,
			BaselineLabel: baseline,
		}, func(res decisions.SyncDecisionResult, source string) {
			st.handleDissentAdvisory(swarmID, taskName, gen, res, source)
		})
		st.dissentTriages[tk] = &jevDissentEntry{
			decisionID: disID,
			baseline:   baseline,
			generation: sig.generation,
		}
		return
	}

	// 2. AutoSettle accept correlates prior dag_reflex predictions as "none" (no topology edit needed).
	if sig.autoSettle && (sig.allReviewed || sig.fastRejectReady) && !sig.anyBlockingDissent && !sig.isSpecDefect {
		for _, rx := range st.dagReflexes[tk] {
			if rx.finalized {
				continue
			}
			rx.finalized = true
			st.runner.RecordOutcomeAsync(decisions.Outcome{
				DecisionID:     rx.decisionID,
				Hook:           decisions.HookDAGReflex,
				BaselineLabel:  rx.baselineLabel,
				ActualLabel:    "none",
				OutcomeSuccess: jevBoolPtr(true),
				Notes:          fmt.Sprintf("auto_settle_accept gen=%d witness=%s", sig.generation, sig.witness),
			})
		}
	}
}

func (st *jevHookState) handleBlackboardPut(e *BlackboardEntry) {
	if st.runner == nil || e == nil {
		return
	}
	low := strings.ToLower(e.Title + " " + e.Body)

	// 1. wake_router for hazard / contract / interface_reservation.
	wakeBaseline := "normal"
	switch e.Kind {
	case BlackboardKindHazard:
		wakeBaseline = "urgent"
	case BlackboardKindContract:
		if containsAny(low, "urgent", "breaking", "blocker", "critical") {
			wakeBaseline = "urgent"
		}
	case BlackboardKindInterfaceReservation:
		wakeBaseline = "normal"
	}
	siblingBurst := len(st.wakeRouters[e.SwarmID])
	wakeID := st.nextID(decisions.HookWakeRouter, e.SwarmID, e.Kind)
	wakeSpec := decisions.BuildWakeRouterPrompt(decisions.WakeRouterInput{
		SwarmID:       e.SwarmID,
		MemberName:    e.Author,
		Reason:        fmt.Sprintf("blackboard %s (domain=%s): %s", e.Kind, e.Domain, e.Title),
		ActionPrompt:  e.Body,
		Context:       fmt.Sprintf("id=%s domain=%s status=%s files=%s ref=%s", e.ID, e.Domain, e.Status, strings.Join(e.Files, ","), e.EvidenceRef),
		PendingSeq:    e.Seq,
		SiblingCount:  siblingBurst,
		HasCommitment: true,
	})
	st.runner.SubmitPrompt(wakeSpec, decisions.ShadowMeta{
		DecisionID:    wakeID,
		SwarmID:       e.SwarmID,
		RunID:         e.SwarmID,
		NodeID:        e.ID,
		BaselineLabel: wakeBaseline,
	})
	st.wakeRouters[e.SwarmID] = append(st.wakeRouters[e.SwarmID], &jevWakeEntry{
		id:         e.ID,
		decisionID: wakeID,
		kind:       e.Kind,
		domain:     e.Domain,
		author:     e.Author,
		baseline:   wakeBaseline,
	})

	// 2. dag_reflex (shadow-only) for blackboard hazard / contract topology edits.
	if e.Kind == BlackboardKindHazard || e.Kind == BlackboardKindContract {
		if e.Kind == BlackboardKindContract {
			for _, hx := range st.bbHazards[e.SwarmID] {
				if hx.finalized {
					continue
				}
				if hx.domain == "" || e.Domain == "" || hx.domain == e.Domain || hx.author == e.Author {
					hx.finalized = true
					st.runner.RecordOutcomeAsync(decisions.Outcome{
						DecisionID:     hx.decisionID,
						Hook:           decisions.HookDAGReflex,
						BaselineLabel:  hx.baselineLabel,
						ActualLabel:    "none",
						OutcomeSuccess: jevBoolPtr(true),
						Notes:          fmt.Sprintf("resolved by blackboard contract %s without surgery", e.ID),
					})
				}
			}
		}

		reflexBase := "none"
		if e.Kind == BlackboardKindHazard && containsAny(low, "spec_defect", "missing prerequisite", "contract mismatch", "wrong dependency") {
			reflexBase = "rewire"
		}
		linkedTask := st.memberTasks[e.SwarmID+"|"+e.Author]
		reflexID := st.nextID(decisions.HookDAGReflex, e.SwarmID, e.ID)
		reflexSpec := decisions.BuildDAGReflexPrompt(decisions.DAGReflexInput{
			RunID:         e.SwarmID,
			TriggerEvent:  "blackboard_" + e.Kind,
			NodeID:        e.ID,
			NodeName:      nonEmpty(linkedTask, nonEmpty(e.Domain, e.Title)),
			Agent:         e.Author,
			OnFailure:     "blackboard_" + e.Kind,
			ErrorMessage:  fmt.Sprintf("[%s] %s: %s", e.Kind, e.Title, e.Body),
			PartialOutput: e.EvidenceRef,
			Attempt:       1,
		})
		swarmID, taskName := e.SwarmID, linkedTask
		st.submitWithAdvisory(reflexSpec, decisions.ShadowMeta{
			DecisionID:    reflexID,
			SwarmID:       swarmID,
			TaskName:      taskName,
			RunID:         swarmID,
			NodeID:        e.ID,
			BaselineLabel: reflexBase,
		}, func(res decisions.SyncDecisionResult, source string) {
			st.handleDAGReflexAdvisory(swarmID, taskName, 1, res, source)
		})
		entry := &jevDAGReflexEntry{
			decisionID:    reflexID,
			baselineLabel: reflexBase,
			domain:        e.Domain,
			author:        e.Author,
		}
		if e.Kind == BlackboardKindHazard {
			st.bbHazards[e.SwarmID] = append(st.bbHazards[e.SwarmID], entry)
		}
		if linkedTask != "" {
			tk := jevTaskKey{swarmID: e.SwarmID, taskName: linkedTask}
			st.dagReflexes[tk] = append(st.dagReflexes[tk], entry)
		}
	}
}

func (st *jevHookState) handleAskQuestion(p *jevAskQuestionPayload) {
	if st.runner == nil {
		return
	}
	for idx, q := range p.questions {
		opts := make([]decisions.AskQuestionOption, 0, len(q.Options))
		rawCriteria := make(map[string]string, len(q.Options))
		rawOrder := make([]string, 0, len(q.Options))
		for _, o := range q.Options {
			opts = append(opts, decisions.AskQuestionOption{
				ID:    o.ID,
				Label: o.Text,
			})
			id := strings.TrimSpace(o.ID)
			if id == "" {
				id = strings.TrimSpace(o.Text)
			}
			if id != "" {
				if _, ok := rawCriteria[id]; !ok {
					rawCriteria[id] = nonEmpty(strings.TrimSpace(o.Text), id)
					rawOrder = append(rawOrder, id)
				}
			}
		}

		taskName := nonEmpty(p.taskName, st.memberTasks[p.swarmID+"|"+p.memberName])
		baseline := resolveAskQuestionBaseline(q, rawCriteria, rawOrder, p.source)
		itemTag := fmt.Sprintf("%s-q%d", p.memberName, idx)
		decID := st.nextID(decisions.HookAskQuestion, p.swarmID, itemTag)
		spec := decisions.BuildAskQuestionPrompt(decisions.AskQuestionInput{
			PipelineName:       p.pipelineName,
			PipelineGoal:       p.pipelineGoal,
			NodeID:             nonEmpty(taskName, p.memberName),
			NodeName:           nonEmpty(taskName, p.memberName),
			NodeGoal:           nonEmpty(p.taskGoal, p.pipelineGoal),
			AcceptanceCriteria: p.acceptanceCriteria,
			QuestionPrompt:     q.Question,
			Options:            opts,
		})
		st.runner.SubmitPrompt(spec, decisions.ShadowMeta{
			DecisionID:    decID,
			SwarmID:       p.swarmID,
			TaskName:      taskName,
			RunID:         p.conversationID,
			NodeID:        p.memberName,
			BaselineLabel: baseline,
		})
		// Immediate live ground-truth correlation from watchdog resolution.
		st.runner.RecordOutcomeAsync(decisions.Outcome{
			DecisionID:     decID,
			Hook:           decisions.HookAskQuestion,
			BaselineLabel:  baseline,
			ActualLabel:    baseline,
			OutcomeSuccess: jevBoolPtr(p.source != "deterministic_fallback"),
			Notes:          fmt.Sprintf("live source=%s member=%s", p.source, p.memberName),
		})
	}
}

func resolveAskQuestionBaseline(q lsclient.AskQuestionEntry, rawCriteria map[string]string, rawOrder []string, source string) string {
	if len(rawCriteria) >= 2 {
		_, _, rev := decisions.SanitizeChoiceCriteria(rawCriteria, rawOrder)
		origToSan := make(map[string]string, len(rev))
		for san, orig := range rev {
			origToSan[orig] = san
		}
		for _, sel := range q.SelectedOptionIDs {
			sel = strings.TrimSpace(sel)
			if san, ok := origToSan[sel]; ok {
				return san
			}
			if sel != "" {
				return decisions.SanitizeOptionID(sel)
			}
		}
		if strings.TrimSpace(q.WriteInResponse) != "" {
			return "none_of_the_above"
		}
		return decisions.SanitizeOptionID(rawOrder[0])
	}
	low := strings.ToLower(strings.TrimSpace(q.WriteInResponse))
	switch {
	case containsAny(low, "escalate_human", "ask human", "requires human", "manual approval"):
		return "escalate_human"
	case source == "supervisor_coord_retry" || containsAny(low, "conservative", "safe", "reversible"):
		return "use_conservative_safe"
	case containsAny(low, "clarif", "acceptance criteria", "constraint"):
		return "clarify_with_goal_context"
	default:
		return "proceed_default"
	}
}

func (st *jevHookState) handlePermEval(p *jevPermEvalPayload) {
	if st.runner == nil {
		return
	}
	baseline := permDecisionLabel(p.decision)
	decID := st.nextID(decisions.HookPermTriage, p.swarmID, p.memberName)
	spec := decisions.BuildPermTriagePrompt(decisions.PermTriageInput{
		Policy:                p.policy,
		NodeID:                p.memberName,
		ConversationID:        p.conversationID,
		ToolName:              p.toolName,
		Command:               p.command,
		ActionSummary:         p.actionSummary,
		PermissionSpecSummary: p.specSummary,
	})
	st.runner.SubmitPrompt(spec, decisions.ShadowMeta{
		DecisionID:    decID,
		SwarmID:       p.swarmID,
		TaskName:      st.memberTasks[p.swarmID+"|"+p.memberName],
		RunID:         p.conversationID,
		NodeID:        p.memberName,
		BaselineLabel: baseline,
	})
	if p.pendingManual {
		st.pendingPerms[p.swarmID+"|"+p.stepKey] = &jevPermEntry{
			decisionID: decID,
			baseline:   baseline,
		}
		return
	}
	st.runner.RecordOutcomeAsync(decisions.Outcome{
		DecisionID:     decID,
		Hook:           decisions.HookPermTriage,
		BaselineLabel:  baseline,
		ActualLabel:    baseline,
		OutcomeSuccess: jevBoolPtr(p.handledOK),
		Notes:          fmt.Sprintf("policy=%s reason=%s", p.policy, truncateText(p.decision.Reason, 160)),
	})
}

func permDecisionLabel(dec coordinator.PermissionDecision) string {
	if !dec.Allow {
		return "deny"
	}
	if strings.Contains(strings.ToUpper(dec.Scope), "CONVERSATION") {
		return "allow_conversation"
	}
	return "allow_once"
}

func (st *jevHookState) handleAttentionResolved(p *jevAttentionResolvedPayload) {
	if st.runner == nil {
		return
	}
	key := p.swarmID + "|" + p.eventID
	if perm, ok := st.pendingPerms[key]; ok && !perm.finalized {
		perm.finalized = true
		actual := "deny"
		if p.allow {
			actual = "allow_conversation"
		}
		st.runner.RecordOutcomeAsync(decisions.Outcome{
			DecisionID:     perm.decisionID,
			Hook:           decisions.HookPermTriage,
			BaselineLabel:  perm.baseline,
			ActualLabel:    actual,
			OutcomeSuccess: jevBoolPtr(true),
			Notes:          fmt.Sprintf("manual_attention allow=%t", p.allow),
		})
	}
	if p.kind == "rework_exhausted" && p.taskName != "" {
		if dt := st.dissentTriages[jevTaskKey{swarmID: p.swarmID, taskName: p.taskName}]; dt != nil && !dt.finalized {
			dt.escalated = true
			st.runner.RecordOutcomeAsync(decisions.Outcome{
				DecisionID:     dt.decisionID,
				Hook:           decisions.HookDissentTriage,
				BaselineLabel:  dt.baseline,
				ActualLabel:    "escalate_witness",
				OutcomeSuccess: jevBoolPtr(p.hasGuidance),
				Notes:          "rework_exhausted attention resolved",
			})
		}
	}
}

func (st *jevHookState) handleTaskFinalized(p *jevTaskFinalizedPayload) {
	dedupKey := fmt.Sprintf("%s|%s|%d|%s|%t", p.swarmID, p.taskName, p.generation, p.outcome, p.autoReclaim)
	if _, exists := st.seenFinalize[dedupKey]; exists {
		return
	}
	if len(st.seenFinalize) >= 4096 {
		clear(st.seenFinalize)
	}
	st.seenFinalize[dedupKey] = struct{}{}

	if p.assignee != "" {
		st.memberTasks[p.swarmID+"|"+p.assignee] = p.taskName
		st.taskAssignees[jevTaskKey{swarmID: p.swarmID, taskName: p.taskName}] = p.assignee
	}
	if st.runner == nil {
		return
	}

	tk := jevTaskKey{swarmID: p.swarmID, taskName: p.taskName}

	// Intermediate AutoReclaim reject continues same-scope rework -> do not prematurely close cost_router/dissent_triage.
	if p.outcome == "reject" && p.autoReclaim {
		if dt := st.dissentTriages[tk]; dt != nil && !dt.finalized {
			st.runner.RecordOutcomeAsync(decisions.Outcome{
				DecisionID:     dt.decisionID,
				Hook:           decisions.HookDissentTriage,
				BaselineLabel:  dt.baseline,
				ActualLabel:    "rework",
				OutcomeSuccess: jevBoolPtr(false),
				Notes:          fmt.Sprintf("rework_initiated gen=%d->%d", p.generation, p.generation+1),
			})
		}
		return
	}

	// 1. cost_router correlation.
	if cr := st.costRouters[tk]; cr != nil && !cr.finalized {
		cr.finalized = true
		var actualTier string
		var success bool
		switch p.outcome {
		case "accept":
			success = true
			if cr.escalatedRank > cr.initialRank && cr.escalatedTier != "" {
				actualTier = cr.escalatedTier
				success = false // initial baseline tier required vertical escalation
			} else if r := InferModelCostRank(p.assigneeModel, "", p.costTier); r > 0 {
				actualTier = CostTierFromRank(r)
				if actualTier == "" {
					actualTier = cr.baselineTier
				}
			} else {
				actualTier = cr.baselineTier
			}
		case "reject", "incomplete":
			success = false
			if cr.escalatedTier != "" {
				actualTier = cr.escalatedTier
			} else {
				nextRank := cr.initialRank + 1
				if nextRank > 4 {
					nextRank = 4
				}
				if nextRank < 1 {
					nextRank = 2
				}
				actualTier = CostTierFromRank(nextRank)
			}
		default:
			// skip / cancel / supersede / bypass: record outcome_success=false without distorting tier classification.
			success = false
			actualTier = ""
		}
		st.runner.RecordOutcomeAsync(decisions.Outcome{
			DecisionID:     cr.decisionID,
			Hook:           decisions.HookCostRouter,
			BaselineLabel:  cr.baselineTier,
			ActualLabel:    actualTier,
			OutcomeSuccess: jevBoolPtr(success),
			Notes:          fmt.Sprintf("finalized outcome=%s disposition=%s", p.outcome, p.disposition),
		})
	}

	// 2. dag_reflex organic topology-edit correlation.
	for _, rx := range st.dagReflexes[tk] {
		if rx.finalized {
			continue
		}
		rx.finalized = true
		actual := "none"
		var success bool
		switch p.outcome {
		case "accept":
			actual = "none"
			success = true
		case "skip", "cancel", "bypass":
			actual = "prune_branch"
			success = true
		case "supersede":
			actual = "rewire"
			if strings.Contains(strings.ToLower(p.reason), "split") {
				actual = "split_task"
			}
			success = true
		default:
			actual = "rewire"
			success = false
		}
		st.runner.RecordOutcomeAsync(decisions.Outcome{
			DecisionID:     rx.decisionID,
			Hook:           decisions.HookDAGReflex,
			BaselineLabel:  rx.baselineLabel,
			ActualLabel:    actual,
			OutcomeSuccess: jevBoolPtr(success),
			Notes:          fmt.Sprintf("task_finalized=%s", p.outcome),
		})
	}

	// 3. dissent_triage correlation.
	if dt := st.dissentTriages[tk]; dt != nil && !dt.finalized {
		dt.finalized = true
		var actual string
		var success bool
		switch p.outcome {
		case "accept":
			success = true
			switch {
			case p.generation == dt.generation && !dt.escalated:
				actual = "override_accept"
			case dt.escalated:
				actual = "escalate_witness"
			default:
				actual = "rework"
			}
		case "incomplete":
			actual = "escalate_witness"
			success = false
		default:
			actual = "reject_or_abort"
			success = false
		}
		st.runner.RecordOutcomeAsync(decisions.Outcome{
			DecisionID:     dt.decisionID,
			Hook:           decisions.HookDissentTriage,
			BaselineLabel:  dt.baseline,
			ActualLabel:    actual,
			OutcomeSuccess: jevBoolPtr(success),
			Notes:          fmt.Sprintf("finalized outcome=%s gen=%d dissent_gen=%d", p.outcome, p.generation, dt.generation),
		})
	}

	// 4. branch_prune correlation.
	if bp := st.branchByTask[tk]; bp != nil && !bp.finalized {
		bp.finalized = true
		var actual string
		var success bool
		switch p.outcome {
		case "accept":
			actual = "keep"
			success = true
			if bp.specGroup != "" {
				st.specWinners[p.swarmID+"|"+bp.specGroup] = p.taskName
			}
		case "supersede", "bypass":
			actual = "prune_lost"
			success = true
		case "skip":
			actual = "escalate"
			success = true
		default:
			actual = "prune_stalled"
			success = false
		}
		st.runner.RecordOutcomeAsync(decisions.Outcome{
			DecisionID:     bp.decisionID,
			Hook:           decisions.HookBranchPrune,
			BaselineLabel:  bp.baseline,
			ActualLabel:    actual,
			OutcomeSuccess: jevBoolPtr(success),
			Notes:          fmt.Sprintf("branch task finalized=%s", p.outcome),
		})
	}

	// 5. wake_router correlation when task progresses cleanly.
	if p.outcome == "accept" {
		for _, wk := range st.wakeRouters[p.swarmID] {
			if wk.finalized {
				continue
			}
			if wk.author == p.assignee || wk.author == p.caller {
				wk.finalized = true
				st.runner.RecordOutcomeAsync(decisions.Outcome{
					DecisionID:     wk.decisionID,
					Hook:           decisions.HookWakeRouter,
					BaselineLabel:  wk.baseline,
					ActualLabel:    wk.baseline,
					OutcomeSuccess: jevBoolPtr(true),
					Notes:          fmt.Sprintf("task %s accepted", p.taskName),
				})
			}
		}
	}

	// 6. plan_lint batch progress correlation.
	st.updateBatchPlanOnTaskFinalize(p.swarmID, p.taskName, p.outcome)
}

func (st *jevHookState) handleTasksBypassed(p *jevTasksBypassedPayload) {
	for _, tn := range p.tasks {
		st.handleTaskFinalized(&jevTaskFinalizedPayload{
			swarmID:  p.swarmID,
			taskName: tn,
			outcome:  "bypass",
			reason:   "auto_bypassed downstream of " + p.byTask,
		})
	}
}

func (st *jevHookState) updateBatchPlanOnTaskFinalize(swarmID, taskName, outcome string) {
	if st.runner == nil {
		return
	}
	isFailure := outcome != "accept"
	for _, bp := range st.batchPlans[swarmID] {
		if bp.finalized || !bp.pending[taskName] {
			continue
		}
		delete(bp.pending, taskName)
		if isFailure {
			bp.failed = true
		}
		if len(bp.pending) == 0 || bp.failed {
			bp.finalized = true
			ok := !bp.failed && !bp.mutated
			lbl := "true"
			if !ok {
				lbl = "false"
			}
			st.runner.RecordOutcomeAsync(decisions.Outcome{
				DecisionID:     bp.decisionID,
				Hook:           decisions.HookPlanLint,
				BaselineLabel:  "true",
				BaselineBool:   jevBoolPtr(true),
				ActualLabel:    lbl,
				ActualBool:     jevBoolPtr(ok),
				OutcomeSuccess: jevBoolPtr(ok),
				Notes:          fmt.Sprintf("batch task=%s outcome=%s mutated=%t", taskName, outcome, bp.mutated),
			})
		}
	}
}

func (st *jevHookState) correlateOpenDAGReflexTask(tk jevTaskKey, actual string, success bool, note string) {
	if st.runner == nil {
		return
	}
	for _, rx := range st.dagReflexes[tk] {
		if rx.finalized {
			continue
		}
		rx.finalized = true
		st.runner.RecordOutcomeAsync(decisions.Outcome{
			DecisionID:     rx.decisionID,
			Hook:           decisions.HookDAGReflex,
			BaselineLabel:  rx.baselineLabel,
			ActualLabel:    actual,
			OutcomeSuccess: jevBoolPtr(success),
			Notes:          note,
		})
	}
}

func (st *jevHookState) correlateOpenDAGReflexSwarm(swarmID, actual string, success bool, note string) {
	if st.runner == nil {
		return
	}
	for tk, rxList := range st.dagReflexes {
		if tk.swarmID != swarmID {
			continue
		}
		for _, rx := range rxList {
			if rx.finalized {
				continue
			}
			rx.finalized = true
			st.runner.RecordOutcomeAsync(decisions.Outcome{
				DecisionID:     rx.decisionID,
				Hook:           decisions.HookDAGReflex,
				BaselineLabel:  rx.baselineLabel,
				ActualLabel:    actual,
				OutcomeSuccess: jevBoolPtr(success),
				Notes:          note,
			})
		}
	}
}

func (st *jevHookState) markSwarmPlanMutated(swarmID, note string) {
	if st.runner == nil {
		return
	}
	for _, pl := range st.swarmPlans[swarmID] {
		if pl.finalized {
			continue
		}
		pl.mutated = true
		pl.finalized = true
		st.runner.RecordOutcomeAsync(decisions.Outcome{
			DecisionID:     pl.decisionID,
			Hook:           decisions.HookPlanLint,
			BaselineLabel:  "true",
			BaselineBool:   jevBoolPtr(true),
			ActualLabel:    "false",
			ActualBool:     jevBoolPtr(false),
			OutcomeSuccess: jevBoolPtr(false),
			Notes:          note,
		})
	}
	for _, bp := range st.batchPlans[swarmID] {
		if bp.finalized {
			continue
		}
		bp.mutated = true
		bp.finalized = true
		st.runner.RecordOutcomeAsync(decisions.Outcome{
			DecisionID:     bp.decisionID,
			Hook:           decisions.HookPlanLint,
			BaselineLabel:  "true",
			BaselineBool:   jevBoolPtr(true),
			ActualLabel:    "false",
			ActualBool:     jevBoolPtr(false),
			OutcomeSuccess: jevBoolPtr(false),
			Notes:          note,
		})
	}
}

func (st *jevHookState) handleBoardLifecycle(p *jevBoardLifecyclePayload) {
	switch p.action {
	case "task_claimed":
		if p.taskName != "" && p.author != "" {
			st.memberTasks[p.swarmID+"|"+p.author] = p.taskName
			st.taskAssignees[jevTaskKey{swarmID: p.swarmID, taskName: p.taskName}] = p.author
		}
		if st.runner != nil {
			for _, wk := range st.wakeRouters[p.swarmID] {
				if wk.finalized {
					continue
				}
				wk.finalized = true
				actual := wk.baseline
				if wk.baseline == "defer_silent" {
					actual = "normal"
				}
				st.runner.RecordOutcomeAsync(decisions.Outcome{
					DecisionID:     wk.decisionID,
					Hook:           decisions.HookWakeRouter,
					BaselineLabel:  wk.baseline,
					ActualLabel:    actual,
					OutcomeSuccess: jevBoolPtr(true),
					Notes:          "follow-up claim by " + p.author,
				})
			}
		}

	case "model_escalated":
		if st.runner == nil {
			return
		}
		var taskNames []string
		if p.activeTaskHint != "" {
			taskNames = append(taskNames, p.activeTaskHint)
		} else if p.taskName != "" {
			taskNames = append(taskNames, p.taskName)
		} else if len(p.mentions) > 0 {
			if tn := st.memberTasks[p.swarmID+"|"+p.mentions[0]]; tn != "" {
				taskNames = append(taskNames, tn)
			}
		}
		escTier := p.toModelTier
		escRank := p.toModelRank
		if escTier == "" && escRank > 0 {
			escTier = CostTierFromRank(escRank)
		}
		for _, tn := range taskNames {
			tk := jevTaskKey{swarmID: p.swarmID, taskName: tn}
			if cr := st.costRouters[tk]; cr != nil && !cr.finalized {
				if escRank > cr.escalatedRank {
					cr.escalatedRank = escRank
					cr.escalatedTier = escTier
				}
				st.runner.RecordOutcomeAsync(decisions.Outcome{
					DecisionID:     cr.decisionID,
					Hook:           decisions.HookCostRouter,
					BaselineLabel:  cr.baselineTier,
					ActualLabel:    nonEmpty(escTier, CostTierCritical),
					OutcomeSuccess: jevBoolPtr(false),
					Notes:          "model_escalated: " + truncateText(p.text, 120),
				})
			}
			for _, rx := range st.dagReflexes[tk] {
				if !rx.finalized {
					rx.escalated = true
				}
			}
			if dt := st.dissentTriages[tk]; dt != nil && !dt.finalized {
				dt.escalated = true
				st.runner.RecordOutcomeAsync(decisions.Outcome{
					DecisionID:     dt.decisionID,
					Hook:           decisions.HookDissentTriage,
					BaselineLabel:  dt.baseline,
					ActualLabel:    "escalate_witness",
					OutcomeSuccess: jevBoolPtr(false),
					Notes:          "model_escalated during rework",
				})
			}
		}

	case "task_skipped", "task_superseded", "task_cancelled":
		outc := "skip"
		if p.action == "task_superseded" {
			outc = "supersede"
		} else if p.action == "task_cancelled" {
			outc = "cancel"
		}
		if p.taskName != "" {
			st.handleTaskFinalized(&jevTaskFinalizedPayload{
				swarmID:  p.swarmID,
				taskName: p.taskName,
				caller:   p.author,
				outcome:  outc,
				reason:   p.text,
			})
		}
		if len(p.childTaskNames) > 0 {
			st.handleTasksBypassed(&jevTasksBypassedPayload{
				swarmID: p.swarmID,
				byTask:  p.taskName,
				tasks:   p.childTaskNames,
			})
		}

	case "task_split", "task_rewired", "task_updated", "spec_defect_routed":
		st.markSwarmPlanMutated(p.swarmID, fmt.Sprintf("mid_flight_%s(%s)", p.action, p.taskName))
		if p.taskName != "" {
			actual := "rewire"
			if p.action == "task_split" {
				actual = "split_task"
			}
			st.correlateOpenDAGReflexTask(jevTaskKey{swarmID: p.swarmID, taskName: p.taskName}, actual, true, p.action)
		}
		if p.action == "task_split" && p.taskName != "" {
			st.handleTaskFinalized(&jevTaskFinalizedPayload{
				swarmID:  p.swarmID,
				taskName: p.taskName,
				caller:   p.author,
				outcome:  "supersede",
				reason:   "split into subtasks",
			})
		}

	case "auto_paused":
		st.markSwarmPlanMutated(p.swarmID, "auto_paused: "+truncateText(p.text, 120))
		st.correlateOpenDAGReflexSwarm(p.swarmID, "rewire", false, "swarm auto_paused")

	case "swarm_pruned", "child_swarm_pruned":
		childID := p.swarmID
		if p.action == "child_swarm_pruned" && p.meta != nil && p.meta["child_swarm_id"] != "" {
			childID = p.meta["child_swarm_id"]
		}
		disp := classifyPruneDisposition(p.meta, p.text, p.keepPartial)
		if info := st.childInfo[childID]; info != nil {
			info.done = true
		}
		if st.runner != nil {
			if bp := st.branchByChild[childID]; bp != nil && !bp.finalized {
				bp.finalized = true
				st.runner.RecordOutcomeAsync(decisions.Outcome{
					DecisionID:     bp.decisionID,
					Hook:           decisions.HookBranchPrune,
					BaselineLabel:  bp.baseline,
					ActualLabel:    disp,
					OutcomeSuccess: jevBoolPtr(disp == "escalate" || disp == "prune_lost"),
					Notes:          fmt.Sprintf("%s disposition=%s", p.action, disp),
				})
			}
			for tk, bp := range st.branchByTask {
				if bp.finalized {
					continue
				}
				if tk.swarmID == childID || bp.childSwarmID == childID {
					bp.finalized = true
					st.runner.RecordOutcomeAsync(decisions.Outcome{
						DecisionID:     bp.decisionID,
						Hook:           decisions.HookBranchPrune,
						BaselineLabel:  bp.baseline,
						ActualLabel:    disp,
						OutcomeSuccess: jevBoolPtr(disp == "escalate" || disp == "prune_lost"),
						Notes:          fmt.Sprintf("%s disposition=%s", p.action, disp),
					})
				}
			}
		}
		for _, pl := range st.swarmPlans[childID] {
			if pl.finalized {
				continue
			}
			pl.finalized = true
			if st.runner != nil {
				st.runner.RecordOutcomeAsync(decisions.Outcome{
					DecisionID:     pl.decisionID,
					Hook:           decisions.HookPlanLint,
					BaselineLabel:  "true",
					BaselineBool:   jevBoolPtr(true),
					ActualLabel:    "false",
					ActualBool:     jevBoolPtr(false),
					OutcomeSuccess: jevBoolPtr(false),
					Notes:          "swarm pruned: " + truncateText(p.text, 120),
				})
			}
		}

	case "swarm_completed", "swarm_cancelled":
		ok := p.action == "swarm_completed"
		if info := st.childInfo[p.swarmID]; info != nil && !info.done {
			info.done = true
			if ok && st.parentWinners[info.parentSwarmID] == "" {
				st.parentWinners[info.parentSwarmID] = p.swarmID
			}
		}
		if st.runner == nil {
			return
		}
		actualPlanLbl := "true"
		if !ok {
			actualPlanLbl = "false"
		}
		for _, pl := range st.swarmPlans[p.swarmID] {
			if pl.finalized {
				continue
			}
			pl.finalized = true
			finalOK := ok && !pl.mutated
			finalLbl := "true"
			if !finalOK {
				finalLbl = "false"
			}
			st.runner.RecordOutcomeAsync(decisions.Outcome{
				DecisionID:     pl.decisionID,
				Hook:           decisions.HookPlanLint,
				BaselineLabel:  "true",
				BaselineBool:   jevBoolPtr(true),
				ActualLabel:    finalLbl,
				ActualBool:     jevBoolPtr(finalOK),
				OutcomeSuccess: jevBoolPtr(finalOK),
				Notes:          fmt.Sprintf("%s mutated=%t", p.action, pl.mutated),
			})
		}
		for _, bp := range st.batchPlans[p.swarmID] {
			if bp.finalized {
				continue
			}
			bp.finalized = true
			finalOK := ok && !bp.failed && !bp.mutated
			finalLbl := actualPlanLbl
			if !finalOK {
				finalLbl = "false"
			}
			st.runner.RecordOutcomeAsync(decisions.Outcome{
				DecisionID:     bp.decisionID,
				Hook:           decisions.HookPlanLint,
				BaselineLabel:  "true",
				BaselineBool:   jevBoolPtr(true),
				ActualLabel:    finalLbl,
				ActualBool:     jevBoolPtr(finalOK),
				OutcomeSuccess: jevBoolPtr(finalOK),
				Notes:          p.action,
			})
		}
		disp := "keep"
		if !ok {
			disp = "prune_stalled"
		}
		if br := st.branchByChild[p.swarmID]; br != nil && !br.finalized {
			br.finalized = true
			st.runner.RecordOutcomeAsync(decisions.Outcome{
				DecisionID:     br.decisionID,
				Hook:           decisions.HookBranchPrune,
				BaselineLabel:  br.baseline,
				ActualLabel:    disp,
				OutcomeSuccess: jevBoolPtr(ok),
				Notes:          p.action,
			})
		}
		for tk, br := range st.branchByTask {
			if tk.swarmID == p.swarmID && !br.finalized {
				br.finalized = true
				st.runner.RecordOutcomeAsync(decisions.Outcome{
					DecisionID:     br.decisionID,
					Hook:           decisions.HookBranchPrune,
					BaselineLabel:  br.baseline,
					ActualLabel:    disp,
					OutcomeSuccess: jevBoolPtr(ok),
					Notes:          p.action,
				})
			}
		}
		for _, wk := range st.wakeRouters[p.swarmID] {
			if wk.finalized {
				continue
			}
			wk.finalized = true
			st.runner.RecordOutcomeAsync(decisions.Outcome{
				DecisionID:     wk.decisionID,
				Hook:           decisions.HookWakeRouter,
				BaselineLabel:  wk.baseline,
				ActualLabel:    wk.baseline,
				OutcomeSuccess: jevBoolPtr(ok),
				Notes:          p.action,
			})
		}
	}
}

func classifyPruneDisposition(meta map[string]string, text string, keepPartial bool) string {
	var parts []string
	if keepPartial {
		return "escalate"
	}
	if meta != nil {
		if d := strings.ToLower(strings.TrimSpace(meta["disposition"])); d != "" {
			switch d {
			case "keep", "prune_lost", "prune_stalled", "escalate":
				return d
			case "keep_partial", "partial":
				return "escalate"
			}
			parts = append(parts, d)
		}
		if r := strings.ToLower(strings.TrimSpace(meta["reason"])); r != "" {
			parts = append(parts, r)
		}
	}
	parts = append(parts, strings.ToLower(text))
	joined := strings.Join(parts, " ")
	switch {
	case containsAny(joined, "keep_partial", "escalate", "partial"):
		return "escalate"
	case containsAny(joined, "lost", "loser", "winner", "supersed", "competing", "parent_swarm_completed"):
		return "prune_lost"
	default:
		return "prune_stalled"
	}
}

func extractPermSpecDetails(spec map[string]any) (toolName, command, summary, rawJSON string) {
	if len(spec) == 0 {
		return "", "", "", ""
	}
	b, _ := json.Marshal(spec)
	rawJSON = string(b)

	findStr := func(keys ...string) string {
		for _, k := range keys {
			if v, ok := spec[k]; ok {
				if s, isStr := v.(string); isStr && strings.TrimSpace(s) != "" {
					return strings.TrimSpace(s)
				}
			}
		}
		return ""
	}
	toolName = findStr("tool", "tool_name", "toolName", "kind", "type")
	command = findStr("command", "cmd", "command_line", "commandLine", "runCommand")
	summary = findStr("summary", "action", "description", "path", "file", "target", "url")
	if command == "" {
		// Inspect common nested permission spec shapes without panicking.
		for _, nestedKey := range []string{"runCommand", "run_command", "writeToFile", "write_to_file", "commandSpec"} {
			if sub, ok := spec[nestedKey].(map[string]any); ok {
				if toolName == "" {
					toolName = nestedKey
				}
				if c, ok := sub["commandLine"].(string); ok && strings.TrimSpace(c) != "" {
					command = strings.TrimSpace(c)
				} else if c, ok := sub["command"].(string); ok && strings.TrimSpace(c) != "" {
					command = strings.TrimSpace(c)
				}
				if summary == "" {
					if p, ok := sub["targetFile"].(string); ok && strings.TrimSpace(p) != "" {
						summary = strings.TrimSpace(p)
					} else if p, ok := sub["path"].(string); ok && strings.TrimSpace(p) != "" {
						summary = strings.TrimSpace(p)
					}
				}
			}
		}
	}
	return toolName, command, summary, rawJSON
}
