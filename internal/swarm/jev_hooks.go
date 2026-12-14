package swarm

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/coordinator"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/lsclient"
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
	m.stopIsolatedDecisionsStateLocked()
}

// flushJevHooks waits for all previously queued Jev hook/correlation events to
// reach the injected decisions.ShadowRunner (never closes the transport queue).
func (m *Manager) flushJevHooks(ctx context.Context) error {
	if m == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := flushJevHookState(ctx, m.jevState.Load()); err != nil {
		return err
	}
	_, isoJev := m.snapshotIsolatedDecisions()
	return flushJevHookState(ctx, isoJev)
}

func flushJevHookState(ctx context.Context, st *jevHookState) error {
	if st == nil {
		return nil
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
	source     string
	mutated    bool
	finalized  bool
}

type jevBatchPlanEntry struct {
	decisionID string
	swarmID    string
	source     string
	pending    map[string]bool
	failed     bool
	mutated    bool
	finalized  bool
}

type jevCostRouterEntry struct {
	decisionID    string
	baselineTier  string
	escalatedTier string
	source        string
	initialRank   int
	escalatedRank int
	finalized     bool
}

type jevDAGReflexEntry struct {
	decisionID    string
	baselineLabel string
	domain        string
	author        string
	source        string
	escalated     bool
	finalized     bool
}

type jevDissentEntry struct {
	decisionID string
	baseline   string
	source     string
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
	source     string
	finalized  bool
}

type jevPermEntry struct {
	decisionID string
	baseline   string
	source     string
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
	source        string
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
	isolated   bool
}

func newJevHookState(mgr *Manager, runner *decisions.ShadowRunner) *jevHookState {
	return newJevHookStateWithIsolation(mgr, runner, false)
}

func newJevHookStateWithIsolation(mgr *Manager, runner *decisions.ShadowRunner, isolated bool) *jevHookState {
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
		isolated:       isolated,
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
	if ctx == nil {
		ctx = context.Background()
	}
	if err := flushJevHookAdvisories(ctx, m.jevState.Load()); err != nil {
		return err
	}
	_, isoJev := m.snapshotIsolatedDecisions()
	return flushJevHookAdvisories(ctx, isoJev)
}

func flushJevHookAdvisories(ctx context.Context, st *jevHookState) error {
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

func (st *jevHookState) submitShadowPrompt(trafficSrc string, spec decisions.PromptSpec, meta decisions.ShadowMeta) bool {
	if st == nil || st.runner == nil {
		return false
	}
	return st.mgr.submitDecisionShadow(st.runner, trafficSrc, spec, meta)
}

func (st *jevHookState) recordOutcome(trafficSrc string, out decisions.Outcome) bool {
	if st == nil || st.runner == nil {
		return false
	}
	src := normalizeDecisionTrafficSource(trafficSrc)
	out = annotateOutcomeTrafficSource(out, src)
	ok := st.runner.RecordOutcomeAsync(out)
	if ok && st.mgr != nil {
		st.mgr.recordDecisionOutcome(src, out)
	}
	return ok
}

// submitWithAdvisory evaluates spec asynchronously via EvaluateWithFallback when the hook is
// active and backed by a fast transport (or FallbackDecider), invoking onResult off-lock on a
// successful unblocked response. Otherwise it degrades cleanly to fire-and-forget shadow mode.
func (st *jevHookState) submitWithAdvisory(
	trafficSrc string,
	spec decisions.PromptSpec,
	meta decisions.ShadowMeta,
	onResult func(res decisions.SyncDecisionResult, source string),
) {
	if st == nil || st.runner == nil {
		return
	}
	if st.isolated || suppressNonLiveAdvisory(trafficSrc) ||
		onResult == nil || st.mgr == nil || !st.runner.IsHookActive(spec.Hook) ||
		(!st.runner.IsFastTransport() && !st.runner.HasFallbackDecider()) {
		st.submitShadowPrompt(trafficSrc, spec, meta)
		return
	}
	if st.advisoryCtx.Err() != nil {
		return
	}
	select {
	case st.advisorySem <- struct{}{}:
	default:
		st.submitShadowPrompt(trafficSrc, spec, meta)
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
		st.mgr.recordDecisionSubmitted(trafficSrc, spec.Hook, false)
		st.mgr.recordDecisionEvaluationCalls(trafficSrc, spec.Hook, 1)
		res, source, err := st.runner.EvaluateWithFallback(evalCtx, spec, meta)
		if err != nil || res.Blocked || st.advisoryCtx.Err() != nil {
			return
		}
		onResult(res, source)
	}()
}

func (st *jevHookState) handleDAGReflexAdvisory(swarmID, taskName, trafficSrc string, gen uint64, res decisions.SyncDecisionResult, source string) {
	action := strings.ToLower(strings.TrimSpace(res.Observation.PredictedLabel))
	conf := res.Observation.Confidence
	if conf < st.runner.DAGReflexMinConf() {
		if st.mgr != nil {
			st.mgr.recordDecisionNoticeSuppressed(trafficSrc, decisions.HookDAGReflex, dissentAdvisorySuppressLowConf, false)
		}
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
		if st.mgr != nil {
			st.mgr.recordDecisionNoticeSuppressed(trafficSrc, decisions.HookDAGReflex, dissentAdvisorySuppressNonActionable, false)
		}
		return
	}
	target := nonEmpty(taskName, "swarm")
	text := fmt.Sprintf("@%s Advisory `dag_reflex` suggests `%s` (conf=%.2f, via %s) for `%s` (gen %d): %s.",
		RoleCoordinator, action, conf, source, target, max(1, gen), guidance)
	if st.emitJevAdvisory(swarmID, taskName, decisions.HookDAGReflex, action, source, trafficSrc, res.DecisionID, text, conf, gen, action == "add_followup", false) {
		if st.mgr != nil {
			st.mgr.recordDecisionApplied(trafficSrc, decisions.HookDAGReflex, true)
		}
	}
}

func (st *jevHookState) handleDissentAdvisory(swarmID, taskName, trafficSrc string, gen uint64, res decisions.SyncDecisionResult, source string) {
	action := strings.TrimSpace(res.Observation.PredictedLabel)
	conf := res.Observation.Confidence
	if action == "" {
		if c, cf, ok := res.ChoiceAnswer("triage_action"); ok {
			action, conf = c, cf
		}
	}
	var trialCfg DissentTriageTrialConfig
	if st.mgr != nil {
		trialCfg = st.mgr.DissentTriageTrialConfig()
	}
	normAction, advDec := classifyDissentAdvisoryAction(action, conf, st.runner.DissentRejectMinConf(), trialCfg)
	if advDec != dissentAdvisoryAllow {
		if st.mgr != nil {
			st.mgr.recordDecisionNoticeSuppressed(trafficSrc, decisions.HookDissentTriage, advDec, false)
		}
		return
	}
	var text string
	urgent := normAction == "reject_or_abort"
	if normAction == "reject_or_abort" {
		text = fmt.Sprintf("@%s Advisory `dissent_triage` flagged `reject_or_abort` (conf=%.2f, via %s) on `%s` (gen %d): blocking dissent looks unlikely to clear via blind AutoRework — consider inspecting, escalating to an extra witness, or renegotiating the task.",
			RoleCoordinator, conf, source, nonEmpty(taskName, "swarm"), max(1, gen))
	} else {
		text = fmt.Sprintf("@%s Advisory `dissent_triage` flagged `%s` (conf=%.2f, via %s) on `%s` (gen %d).",
			RoleCoordinator, normAction, conf, source, nonEmpty(taskName, "swarm"), max(1, gen))
	}
	if st.emitJevAdvisory(swarmID, taskName, decisions.HookDissentTriage, normAction, source, trafficSrc, res.DecisionID, text, conf, gen, false, urgent) {
		if st.mgr != nil {
			st.mgr.recordDecisionApplied(trafficSrc, decisions.HookDissentTriage, true)
		}
	}
}

func (st *jevHookState) emitJevAdvisory(
	swarmID, taskName, hook, action, source, trafficSrc, decisionID, text string,
	conf float64,
	gen uint64,
	allowAccepted bool,
	urgent bool,
) bool {
	if st == nil || st.mgr == nil || swarmID == "" {
		return false
	}
	dedupKey := fmt.Sprintf("%s|%s|%s|%s|g%d", swarmID, taskName, hook, action, gen)
	st.advisoryMu.Lock()
	if st.advisorySent[dedupKey] {
		st.advisoryMu.Unlock()
		return false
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
		return false
	}

	now := time.Now().UTC()
	var wake wakeRequest
	hasWake := false
	posted := false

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
					"advisory":       "true",
					"hook":           hook,
					"action":         action,
					"confidence":     fmt.Sprintf("%.3f", conf),
					"source":         source,
					"traffic_source": normalizeDecisionTrafficSource(trafficSrc),
					"decision_id":    decisionID,
					"generation":     fmt.Sprintf("%d", gen),
				},
			})
			if err == nil {
				posted = true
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
	return posted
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
	src := normalizeDecisionTrafficSource(ev.trafficSource)
	switch ev.kind {
	case jevEvBarrier:
		if ev.barrier != nil {
			close(ev.barrier)
		}
	case jevEvInitSwarm:
		if ev.initSwarm != nil {
			st.handleInitSwarm(ev.initSwarm, src)
		}
	case jevEvCreateTasks:
		if ev.createTasks != nil {
			st.handleCreateTasks(ev.createTasks, src)
		}
	case jevEvReportWork:
		if ev.report != nil {
			st.handleReportWork(ev.report, src)
		}
	case jevEvWitnessReview:
		for i := range ev.witnesses {
			st.handleWitnessReview(&ev.witnesses[i], src)
		}
	case jevEvBlackboardPut:
		if ev.blackboard != nil {
			st.handleBlackboardPut(ev.blackboard, src)
		}
	case jevEvAskQuestion:
		if ev.askQ != nil {
			st.handleAskQuestion(ev.askQ, src)
		}
	case jevEvPermEval:
		if ev.perm != nil {
			st.handlePermEval(ev.perm, src)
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
	barrier       chan struct{}
	initSwarm     *jevInitSwarmPayload
	createTasks   *jevCreateTasksPayload
	report        *jevReportSignal
	witnesses     []jevWitnessSignal
	blackboard    *BlackboardEntry
	askQ          *jevAskQuestionPayload
	perm          *jevPermEvalPayload
	attnResolved  *jevAttentionResolvedPayload
	taskFinal     *jevTaskFinalizedPayload
	bypass        *jevTasksBypassedPayload
	board         *jevBoardLifecyclePayload
	trafficSource string
	kind          jevEventKind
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
	ownedPaths        []string
	depCount          int
	gateDepCount      int
	witnessCount      int
	heavyCompute      bool
	readOnly          bool
}

type jevBatchContext struct {
	swarmID          string
	title            string
	goalPurpose      string
	permissionPolicy string
	annealingMode    string
	caller           string
	trafficSource    string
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
	trafficSource         string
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
