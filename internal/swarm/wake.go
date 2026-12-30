package swarm

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/swarm/runtime/host"
)

const (
	defaultWakeDebounce       = 200 * time.Millisecond
	urgentWakeDebounce        = 10 * time.Millisecond
	maxCoalesceDeadline       = 150 * time.Millisecond
	urgentMaxCoalesceDeadline = 25 * time.Millisecond
	fanInWakeDebounce         = 800 * time.Millisecond
	wakeTrajCacheTTL          = 50 * time.Millisecond
	maxWakeStepProbes         = 4096
	wakeStepProbeTTL          = 15 * time.Minute
)

// Closed-vocabulary WakeMetrics dispatch outcomes, retry reasons, and deferral reasons.
const (
	wakeOutcomeDelivered         = "ok"
	wakeOutcomeDeferredRetry     = "deferred_retry"
	wakeOutcomeDeferredExhausted = "deferred_exhausted"
	wakeOutcomeSkippedRunning    = "skipped_running"
	wakeOutcomeSkippedKilled     = "skipped_killed"
	wakeOutcomeRateLimited       = "rate_limited"
	wakeOutcomeSendError         = "error"
	wakeOutcomeCanceledStale     = "canceled_stale"

	wakeReasonRunning   = "running"
	wakeReasonRateLimit = "rate_limit"
	wakeReasonSendError = "send_error"
)

type wakeRequest struct {
	swarmID      string
	memberName   string
	convID       string
	modelEnum    string
	seq          uint64
	reason       string
	actionPrompt string
	urgent       bool
	urgentPeer   bool
	fanIn        bool
	commitment   bool
	freshStatus  bool
	debounce     time.Duration
	cancelRemote bool
	review       bool
	taskName     string
	generation   uint64
	dissenter    string
	peer         string
	deliveryKey  string
}
type wakeRouter struct {
	*swarmruntime.WakeRouter
	extMu          sync.RWMutex
	onExternalWake func(wakeRequest) bool
	scheduleGuard  func(wakeRequest) error
	extSet         atomic.Bool
	guardSet       atomic.Bool
}

func newWakeRouter(ls lsclient.API, debounce time.Duration, onWake func(string, string, uint64, string)) *wakeRouter {
	var h host.WakeHost
	if ls != nil {
		h = host.New(ls)
	}
	return &wakeRouter{WakeRouter: swarmruntime.NewWakeRouter(h, debounce, onWake, MaxLocalActiveFromEnv(), nil)}
}

func (w *wakeRouter) SetExternalWakeCallback(fn func(wakeRequest) bool) {
	if w == nil {
		return
	}
	w.extMu.Lock()
	w.onExternalWake = fn
	w.extMu.Unlock()
	w.extSet.Store(fn != nil)
}

func (w *wakeRouter) SetScheduleGuard(fn func(wakeRequest) error) {
	if w == nil {
		return
	}
	w.extMu.Lock()
	w.scheduleGuard = fn
	w.extMu.Unlock()
	w.guardSet.Store(fn != nil)
}

func (w *wakeRouter) EnsureExternalWakeCallback(fn func(wakeRequest) bool) {
	if w == nil || fn == nil || w.extSet.Load() {
		return
	}
	w.extMu.Lock()
	if w.onExternalWake == nil {
		w.onExternalWake = fn
		w.extSet.Store(true)
	}
	w.extMu.Unlock()
}
func (r wakeRequest) runtimeRequest() swarmruntime.WakeRequest {
	return swarmruntime.WakeRequest{
		SwarmID:      r.swarmID,
		MemberName:   r.memberName,
		ConvID:       r.convID,
		ModelEnum:    r.modelEnum,
		Seq:          r.seq,
		Reason:       r.reason,
		ActionPrompt: r.actionPrompt,
		Urgent:       r.urgent,
		UrgentPeer:   r.urgentPeer,
		FanIn:        r.fanIn,
		Commitment:   r.commitment,
		FreshStatus:  r.freshStatus,
		Debounce:     r.debounce,
		CancelRemote: r.cancelRemote,
		Review:       isInferredReviewWake(r),
		TaskName:     r.taskName,
		Generation:   r.generation,
		Dissenter:    r.dissenter,
		Peer:         r.peer,
		DeliveryKey:  r.deliveryKey,
	}
}

// Schedule converts a wake reason into a wakeRequest and delegates to ScheduleEvent.
// Callers MUST NOT hold any liveSwarm.mu (read or write lock) or Manager.mu.
func (w *wakeRouter) Schedule(swarmID, memberName, convID, modelEnum string, seq uint64, reason string) {
	if w == nil {
		return
	}
	w.ScheduleEvent(wakeRequest{
		swarmID:    swarmID,
		memberName: memberName,
		convID:     convID,
		modelEnum:  modelEnum,
		seq:        seq,
		reason:     reason,
		commitment: swarmruntime.IsCommitmentWakeReason(reason),
	})
}

// ScheduleEvent routes r through onExternalWake when installed, falling back to
// the embedded runtime WakeRouter queue. Callers MUST NOT hold any liveSwarm.mu
// (read or write lock) or Manager.mu, because onExternalWake (e.g.
// Manager.dispatchExternalWakeRequest) may acquire both synchronously.
func (w *wakeRouter) ScheduleEvent(r wakeRequest) {
	if w == nil {
		return
	}
	if w.guardSet.Load() {
		w.extMu.RLock()
		guard := w.scheduleGuard
		w.extMu.RUnlock()
		if guard != nil {
			if err := guard(r); err != nil {
				log.Printf("[nectere/wake] schedule_blocked swarm=%s member=%s seq=%d err=%v", r.swarmID, r.memberName, r.seq, err)
				return
			}
		}
	}
	if w.extSet.Load() {
		w.extMu.RLock()
		fn := w.onExternalWake
		w.extMu.RUnlock()
		if fn != nil && fn(r) {
			return
		}
	}
	w.WakeRouter.ScheduleEvent(r.runtimeRequest())
}
func (w *wakeRouter) cachedSummaries(ctx context.Context, fresh bool) (map[string]lsclient.TrajectorySummary, error) {
	return w.CachedSummaries(ctx, fresh)
}
func (w *wakeRouter) resolveDebounceLocked(r wakeRequest) time.Duration {
	return w.DebounceFor(r.runtimeRequest())
}
func extractMentions(s string) []string { return swarmruntime.ExtractMentions(s) }
func isComlinkConvID(s string) bool     { return swarmruntime.IsComlinkConvID(s) }
func isRemoteCancelNotification(r wakeRequest) bool {
	return swarmruntime.IsRemoteCancelNotification(r.runtimeRequest())
}
func buildRemoteCancelRequestFromWake(r wakeRequest) RemoteTaskCancelRequest {
	return swarmruntime.BuildRemoteCancelRequestFromWake(r.runtimeRequest())
}

func isWakeGuardBlocked(res QuotaTurnGuardResult) bool {
	if res.Switched {
		return false
	}
	return res.Action == QuotaGuardActionStrictPin ||
		res.Action == QuotaGuardActionEscalate ||
		res.BlockedByStrictPin ||
		res.ShouldEscalate ||
		res.Exhausted
}

func candidateMemberWithModel(mem *MemberRecord, enum, label, requested string) MemberRecord {
	cand := *mem
	cand.ModelEnum = enum
	cand.ModelLabel = label
	cand.ModelRequested = requested
	fam := inferModelFamily(label, enum, requested)
	cand.ModelFamily = fam
	cand.ProviderFamily = fam
	return cand
}

func isInferredReviewWake(r wakeRequest) bool {
	if r.review {
		return true
	}
	if strings.HasPrefix(strings.TrimSpace(r.deliveryKey), "report-") {
		return true
	}
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(r.reason)), "review requested")
}

func wakeTaskIdentitiesForRequest(r wakeRequest, review bool) []swarmruntime.WakeTaskIdentity {
	tn := strings.TrimSpace(r.taskName)
	isRev := review || isInferredReviewWake(r)
	if tn == "" && !isRev {
		return nil
	}
	return []swarmruntime.WakeTaskIdentity{{TaskName: tn, Generation: r.generation, Review: isRev}}
}

func memberIsTaskWitness(mem *MemberRecord, task *TaskRecord) bool {
	if mem == nil || task == nil {
		return false
	}
	norm := normalizeMemberName(mem.Name)
	if norm == "" {
		return false
	}
	return slices.ContainsFunc(task.RequiredWitnesses, func(w string) bool {
		return normalizeMemberName(w) == norm
	})
}

func memberEligibilityLocked(ls *liveSwarm, mem *MemberRecord, task *TaskRecord) modelguide.EligibilityDecision {
	if mem == nil {
		return unresolvedEligibilityDecision(modelguide.ProtectedScope{}, "missing member")
	}
	isReview := mem.Role == RoleVerifier || memberIsTaskWitness(mem, task)
	if ls == nil {
		if isReview {
			return reviewEligibility(mem, task)
		}
		return eligibilityForTask(mem, task)
	}
	if isReview {
		return ls.reviewEligibilityLocked(mem, task)
	}
	return ls.eligibilityForTaskLocked(mem, task)
}

// checkMemberRequiredWitnessesEligibilityLocked checks review eligibility for
// every active, reported, or reviewed task on which cand is a required witness,
// regardless of cand's nominal role (e.g. a RoleWorker serving as witness).
func checkMemberRequiredWitnessesEligibilityLocked(ls *liveSwarm, cand *MemberRecord, expectedPolicySHA string) (int, error) {
	if ls == nil || cand == nil {
		return 0, nil
	}
	policySHA := strings.TrimSpace(expectedPolicySHA)
	if policySHA == "" {
		policySHA = modelguide.EligibilityPolicySHA()
	}
	if policySHA == "" || modelguide.Err() != nil || modelguide.Active() == nil {
		return 0, fmt.Errorf("wake blocked: %s (policy unavailable)", modelguide.OutcomeHoldUnresolvedFacts)
	}
	checked := 0
	for _, t := range ls.aggregate.Tasks() {
		if t == nil || (t.Status != TaskStatusActive && t.Status != TaskStatusReported && t.Status != TaskStatusReviewed) {
			continue
		}
		if !memberIsTaskWitness(cand, t) {
			continue
		}
		checked++
		dec := ls.reviewEligibilityLocked(cand, t)
		if !dec.Allowed {
			return checked, checkEligibility(dec, RoleVerifier)
		}
		if dec.PolicySHA != policySHA {
			return checked, errors.New("wake blocked: eligibility policy_sha256 mismatch")
		}
	}
	return checked, nil
}

type wakeEligibilityOptions struct {
	enrollment            time.Time
	swarmID               string
	memberName            string
	convID                string
	destCascadeID         string
	modelEnum             string
	obsModelEnum          string
	expectedPolicySHA     string
	deliveryKey           string
	tasks                 []swarmruntime.WakeTaskIdentity
	tasksOverflow         bool
	requireConvMatch      bool
	requirePlanModelMatch bool
	requireAssignment     bool
}

func (m *Manager) isMemoryTrialCodexEffortOverrideLocked(ls *liveSwarm, mem *MemberRecord, effectiveModel, curEnum string, opts wakeEligibilityOptions) bool {
	if m == nil || ls == nil || mem == nil || m.memory == nil || !m.memory.trial || ls.memoryArm == "" {
		return false
	}
	if m.modelHost().Name != harness.HostCodex || mem.Role != RoleWorker || mem.ExplicitModelPin || isMemberProtectedFromStartTaper(mem) {
		return false
	}
	baseCur := stripCodexEffortSuffix(strings.TrimSpace(curEnum))
	baseEff := stripCodexEffortSuffix(strings.TrimSpace(effectiveModel))
	if baseCur == "" || !strings.EqualFold(baseCur, baseEff) {
		return false
	}
	normMember := normalizeMemberName(mem.Name)
	for _, ti := range opts.tasks {
		if ti.Review {
			continue
		}
		tn := nonEmpty(sanitizeName(ti.TaskName), strings.TrimSpace(ti.TaskName))
		if tn == "" {
			continue
		}
		if t := ls.aggregate.Task(tn); t != nil && t.Generation == 0 && normalizeMemberName(t.Assignee) == normMember {
			return true
		}
	}
	for _, a := range ls.aggregate.ActiveAssignments(mem.Name) {
		if t := ls.aggregate.Task(a.Name); t != nil && t.Generation == 0 {
			return true
		}
	}
	return false
}

func isVerifiedLocalCancelStopWakeLocked(ls *liveSwarm, normMember string, mem *MemberRecord, t *TaskRecord, ti swarmruntime.WakeTaskIdentity, opts wakeEligibilityOptions) bool {
	if ls == nil || mem == nil || t == nil || ti.Review {
		return false
	}
	if mem.Transport == TransportComlink || isComlinkConvID(mem.ConversationID) {
		return false
	}
	if t.Status != TaskStatusCancelled || ti.Generation != t.Generation {
		return false
	}
	if t.LifecycleReceipt == nil || t.LifecycleReceipt.ToStatus != TaskStatusCancelled || t.LifecycleReceipt.Signature == "" {
		return false
	}
	wantKey := fmt.Sprintf("stop-cancel-%s-g%d", t.Name, t.Generation)
	if strings.TrimSpace(opts.deliveryKey) != wantKey {
		return false
	}
	if normalizeMemberName(t.Assignee) == normMember {
		return true
	}
	receiptSig := t.LifecycleReceipt.Signature
	for i := len(ls.boardCache) - 1; i >= 0; i-- {
		e := ls.boardCache[i]
		if e.Action == "task_cancelled" && e.TaskName == t.Name && e.ReceiptHash == receiptSig &&
			normalizeMemberName(e.Meta["prior_assignee"]) == normMember {
			return true
		}
	}
	return false
}

func (m *Manager) checkWakeEligibilityLocked(ls *liveSwarm, opts wakeEligibilityOptions) error {
	if ls == nil || !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		return errors.New("wake blocked: swarm is not active")
	}
	if sid := strings.TrimSpace(opts.swarmID); sid != "" && ls.aggregate.SwarmID() != "" && sid != ls.aggregate.SwarmID() {
		return fmt.Errorf("wake blocked: swarm_id %q does not match %q", sid, ls.aggregate.SwarmID())
	}
	policySHA := modelguide.EligibilityPolicySHA()
	if policySHA == "" || modelguide.Err() != nil || modelguide.Active() == nil {
		return fmt.Errorf("wake blocked: %s (policy unavailable)", modelguide.OutcomeHoldUnresolvedFacts)
	}
	if exp := strings.TrimSpace(opts.expectedPolicySHA); exp != "" && exp != policySHA {
		return fmt.Errorf("wake blocked: eligibility policy_sha256 mismatch (got %q, want %q)", policySHA, exp)
	}
	normMember := normalizeMemberName(opts.memberName)
	mem := ls.aggregate.Member(normMember)
	if mem == nil || mem.State == MemberStateKilled {
		return fmt.Errorf("wake blocked: member @%s is not active", normMember)
	}
	if ls.aggregate.EnrollmentReserved(normMember) {
		return fmt.Errorf("wake blocked: member @%s enrollment is reserved", normMember)
	}
	if !opts.enrollment.IsZero() && !mem.CreatedAt.IsZero() && !opts.enrollment.Equal(mem.CreatedAt) {
		return fmt.Errorf("wake blocked: member @%s enrollment changed", normMember)
	}
	obsConv := strings.TrimSpace(opts.convID)
	destConv := strings.TrimSpace(opts.destCascadeID)
	liveConv := strings.TrimSpace(mem.ConversationID)
	if opts.requireConvMatch {
		if obsConv == "" || destConv == "" {
			return fmt.Errorf("wake blocked: missing observation or destination conversation for @%s", normMember)
		}
		if obsConv != destConv {
			return fmt.Errorf("wake blocked: destination cascade_id %q does not match observation conversation %q", destConv, obsConv)
		}
		if liveConv == "" || liveConv != destConv {
			return fmt.Errorf("wake blocked: member @%s enrollment conversation changed", normMember)
		}
	} else {
		if obsConv != "" && destConv != "" && obsConv != destConv {
			return fmt.Errorf("wake blocked: destination cascade_id %q does not match observation conversation %q", destConv, obsConv)
		}
		if checkConv := nonEmpty(destConv, obsConv); checkConv != "" && (liveConv == "" || liveConv != checkConv) {
			return fmt.Errorf("wake blocked: member @%s enrollment conversation changed", normMember)
		}
	}
	obsModel := strings.TrimSpace(opts.obsModelEnum)
	planModel := strings.TrimSpace(opts.modelEnum)
	if obsModel != "" && planModel != "" && !strings.EqualFold(obsModel, planModel) {
		return fmt.Errorf("wake blocked: destination plan_model %q does not match observation model %q", planModel, obsModel)
	}
	cands := []*MemberRecord{mem}
	if effectiveModel := nonEmpty(planModel, obsModel); effectiveModel != "" {
		curEnum := strings.TrimSpace(mem.ModelEnum)
		hasLiveModelIdentity := curEnum != "" ||
			strings.TrimSpace(mem.ModelLabel) != "" ||
			strings.TrimSpace(mem.ModelRequested) != "" ||
			strings.TrimSpace(mem.ModelFamily) != "" ||
			strings.TrimSpace(mem.ProviderFamily) != ""
		if opts.requirePlanModelMatch && hasLiveModelIdentity && !strings.EqualFold(effectiveModel, curEnum) &&
			!m.isMemoryTrialCodexEffortOverrideLocked(ls, mem, effectiveModel, curEnum, opts) {
			return fmt.Errorf("wake blocked: stale plan_model %q does not match member @%s model %q", effectiveModel, normMember, curEnum)
		}
		if !strings.EqualFold(effectiveModel, curEnum) {
			cand := candidateMemberWithModel(mem, effectiveModel, "", "")
			cands = append(cands, &cand)
		}
	}
	if opts.tasksOverflow {
		return fmt.Errorf("wake blocked: coalesced task identities exceeded cap for @%s", normMember)
	}
	checkDec := func(dec modelguide.EligibilityDecision, role string) error {
		if !dec.Allowed {
			return checkEligibility(dec, role)
		}
		if dec.PolicySHA != policySHA {
			return errors.New("wake blocked: eligibility policy_sha256 mismatch")
		}
		return nil
	}
	checkAll := func(eval func(*MemberRecord) modelguide.EligibilityDecision, role string) error {
		for _, c := range cands {
			if err := checkDec(eval(c), role); err != nil {
				return err
			}
		}
		return nil
	}
	isCoordinator := mem.Role == RoleCoordinator
	isExecHelper := mem.Transport == TransportExec || strings.HasPrefix(liveConv, "exec:")
	checked := false
	hasReviewIntent := false
	for _, ti := range opts.tasks {
		if ti.Review {
			hasReviewIntent = true
		}
		tn := nonEmpty(sanitizeName(ti.TaskName), strings.TrimSpace(ti.TaskName))
		if tn == "" {
			continue
		}
		t := ls.aggregate.Task(tn)
		if t == nil {
			return fmt.Errorf("wake blocked: task %q not found", tn)
		}
		if opts.requireAssignment && ti.Generation != 0 && t.Generation != ti.Generation {
			return fmt.Errorf("wake blocked: task %q generation %d is stale (live %d)", tn, ti.Generation, t.Generation)
		}
		isAssignee := normalizeMemberName(t.Assignee) == normMember
		isWitness := memberIsTaskWitness(mem, t)
		checked = true
		if ti.Review {
			if opts.requireAssignment && !isWitness && !isCoordinator {
				return fmt.Errorf("wake blocked: member @%s is not a required witness for task %q", normMember, tn)
			}
			if opts.requireAssignment && isWitness && t.Status != TaskStatusReported && t.Status != TaskStatusReviewed {
				return fmt.Errorf("wake blocked: review wake for task %q is stale (status=%s)", tn, t.Status)
			}
			if isWitness || !isCoordinator {
				if err := checkAll(func(c *MemberRecord) modelguide.EligibilityDecision { return ls.reviewEligibilityLocked(c, t) }, RoleVerifier); err != nil {
					return err
				}
			} else {
				if err := checkAll(func(c *MemberRecord) modelguide.EligibilityDecision { return ls.eligibilityForTaskLocked(c, t) }, RoleCoordinator); err != nil {
					return err
				}
			}
			continue
		}
		if isWitness {
			if opts.requireAssignment && t.Status != TaskStatusActive && t.Status != TaskStatusReported && t.Status != TaskStatusReviewed {
				return fmt.Errorf("wake blocked: witness wake for task %q is stale (status=%s)", tn, t.Status)
			}
			if err := checkAll(func(c *MemberRecord) modelguide.EligibilityDecision { return ls.reviewEligibilityLocked(c, t) }, RoleVerifier); err != nil {
				return err
			}
		}
		if isAssignee {
			if opts.requireAssignment && t.Status != TaskStatusActive && t.Status != TaskStatusReported &&
				!isVerifiedLocalCancelStopWakeLocked(ls, normMember, mem, t, ti, opts) {
				return fmt.Errorf("wake blocked: assignment wake for task %q is stale (status=%s)", tn, t.Status)
			}
			if err := checkAll(func(c *MemberRecord) modelguide.EligibilityDecision { return ls.eligibilityForTaskLocked(c, t) }, RoleWorker); err != nil {
				return err
			}
		}
		if !isWitness && !isAssignee {
			switch {
			case isVerifiedLocalCancelStopWakeLocked(ls, normMember, mem, t, ti, opts):
				if err := checkAll(func(c *MemberRecord) modelguide.EligibilityDecision { return ls.eligibilityForTaskLocked(c, t) }, RoleWorker); err != nil {
					return err
				}
			case isCoordinator:
				if err := checkAll(func(c *MemberRecord) modelguide.EligibilityDecision { return ls.eligibilityForTaskLocked(c, t) }, RoleCoordinator); err != nil {
					return err
				}
			case isExecHelper:
				if err := checkAll(func(c *MemberRecord) modelguide.EligibilityDecision { return memberEligibilityLocked(ls, c, t) }, mem.Role); err != nil {
					return err
				}
			case opts.requireAssignment:
				return fmt.Errorf("wake blocked: member @%s is not assigned to or witnessing task %q", normMember, tn)
			default:
				if err := checkAll(func(c *MemberRecord) modelguide.EligibilityDecision { return memberEligibilityLocked(ls, c, t) }, mem.Role); err != nil {
					return err
				}
			}
		}
	}
	for _, a := range ls.aggregate.ActiveAssignments(mem.Name) {
		checked = true
		t := ls.aggregate.Task(a.Name)
		if t == nil {
			t = &TaskRecord{Name: a.Name, Purpose: a.Purpose, CostTier: a.CostTier, ReadOnly: a.ReadOnly, RequiredAgent: a.RequiredAgent}
		}
		if err := checkAll(func(c *MemberRecord) modelguide.EligibilityDecision { return ls.eligibilityForTaskLocked(c, t) }, RoleWorker); err != nil {
			return err
		}
	}
	for _, c := range cands {
		witChecked, err := checkMemberRequiredWitnessesEligibilityLocked(ls, c, policySHA)
		if err != nil {
			return err
		}
		if witChecked > 0 {
			checked = true
		}
	}
	if !checked {
		if hasReviewIntent || mem.Role == RoleVerifier {
			return checkAll(func(c *MemberRecord) modelguide.EligibilityDecision { return ls.reviewEligibilityLocked(c, nil) }, RoleVerifier)
		}
		return checkAll(func(c *MemberRecord) modelguide.EligibilityDecision { return ls.eligibilityForTaskLocked(c, nil) }, mem.Role)
	}
	return nil
}

func (m *Manager) checkMemberWakeEligibilityLocked(ls *liveSwarm, memberName, convID, taskName, modelEnum, expectedPolicySHA string, review, requirePlanModelMatch bool) error {
	var tasks []swarmruntime.WakeTaskIdentity
	if tn := strings.TrimSpace(taskName); tn != "" || review {
		tasks = []swarmruntime.WakeTaskIdentity{{TaskName: tn, Review: review}}
	}
	cid := strings.TrimSpace(convID)
	return m.checkWakeEligibilityLocked(ls, wakeEligibilityOptions{
		memberName:            memberName,
		convID:                cid,
		destCascadeID:         cid,
		modelEnum:             modelEnum,
		expectedPolicySHA:     expectedPolicySHA,
		tasks:                 tasks,
		requireConvMatch:      cid != "",
		requirePlanModelMatch: requirePlanModelMatch,
		requireAssignment:     true,
	})
}

func (m *Manager) checkWakeObservationEligibilityLocked(ls *liveSwarm, o swarmruntime.WakeObservation, params lsclient.SendMessageParams, expectedPolicySHA string) error {
	return m.checkWakeEligibilityLocked(ls, wakeEligibilityOptions{
		enrollment:            o.Enrollment,
		swarmID:               o.SwarmID,
		memberName:            o.MemberName,
		convID:                o.ConversationID,
		destCascadeID:         params.CascadeID,
		modelEnum:             params.PlanModel,
		obsModelEnum:          o.ModelEnum,
		expectedPolicySHA:     expectedPolicySHA,
		deliveryKey:           o.DeliveryKey,
		tasks:                 o.TaskIdentities(),
		tasksOverflow:         o.TasksOverflow,
		requireConvMatch:      true,
		requirePlanModelMatch: strings.TrimSpace(params.PlanModel) != "" || strings.TrimSpace(o.ModelEnum) != "",
		requireAssignment:     true,
	})
}

func (m *Manager) checkWakeTargetEligibility(opts wakeEligibilityOptions) error {
	if m == nil || m.closing.Load() {
		return errors.New("wake blocked: swarm manager unavailable")
	}
	opts.swarmID = strings.TrimSpace(opts.swarmID)
	opts.memberName = normalizeMemberName(opts.memberName)
	if opts.swarmID == "" || opts.memberName == "" {
		return errors.New("wake blocked: missing swarm_id or member_name")
	}
	ls, err := m.getLiveShallow(opts.swarmID)
	if err != nil {
		return err
	}
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	return m.checkWakeEligibilityLocked(ls, opts)
}

func lookupExternalWakeMemberLocked(ls *liveSwarm, memberName, convID string) *MemberRecord {
	if mn := normalizeMemberName(memberName); mn != "" {
		if mem := ls.aggregate.Member(mn); mem != nil {
			return mem
		}
	}
	for _, cand := range ls.aggregate.Members() {
		if cand != nil && strings.TrimSpace(cand.ConversationID) == convID {
			return cand
		}
	}
	return nil
}

func validateNonSyntheticRemoteCancelLocked(ls *liveSwarm, swarmID string, r wakeRequest, convID string) (RemoteTaskCancelRequest, string, bool) {
	mem := lookupExternalWakeMemberLocked(ls, r.memberName, convID)
	if mem == nil {
		return RemoteTaskCancelRequest{}, "member not found", false
	}
	if mn := normalizeMemberName(r.memberName); mn != "" && normalizeMemberName(mem.Name) != mn {
		return RemoteTaskCancelRequest{}, "member name mismatch", false
	}
	if mem.Transport != TransportComlink || isComlinkConvID(mem.ConversationID) {
		return RemoteTaskCancelRequest{}, "non-synthetic comlink member required", false
	}
	if mem.State == MemberStateKilled {
		return RemoteTaskCancelRequest{}, "member is killed", false
	}
	livePeer := strings.TrimSpace(mem.ComlinkPeer)
	if livePeer == "" {
		return RemoteTaskCancelRequest{}, "empty live peer", false
	}
	if reqPeer := strings.TrimSpace(r.peer); reqPeer != "" && reqPeer != livePeer {
		return RemoteTaskCancelRequest{}, fmt.Sprintf("peer mismatch (%q != %q)", reqPeer, livePeer), false
	}
	liveConv := strings.TrimSpace(mem.ConversationID)
	if liveConv != "" && convID != liveConv {
		return RemoteTaskCancelRequest{}, "conversation mismatch", false
	}
	cancelReq := buildRemoteCancelRequestFromWake(r)
	cancelReq.SwarmID = nonEmpty(ls.aggregate.SwarmID(), swarmID)
	cancelReq.MemberName = nonEmpty(mem.Name, normalizeMemberName(r.memberName))
	cancelReq.ConvID = nonEmpty(liveConv, convID)
	cancelReq.Peer = livePeer
	return cancelReq, "", true
}

// validateCancelOnlyRemoteWake reports whether r is guaranteed to run strictly on
// a cancel-only remote path (synthetic comlink: convID or verified live
// non-synthetic TransportComlink member with matching non-empty peer and convID).
// Callers MUST NOT hold liveSwarm.mu or Manager.mu.
func (m *Manager) validateCancelOnlyRemoteWake(r wakeRequest) (string, bool) {
	if !r.cancelRemote {
		return "not a remote cancel request", false
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(r.swarmID)), "workspace:") {
		return "workspace solo sessions do not support remote cancel", false
	}
	cid := strings.TrimSpace(r.convID)
	if cid == "" {
		return "missing conversation id", false
	}
	if isComlinkConvID(cid) {
		return "", true
	}
	if m == nil || m.closing.Load() {
		return "swarm manager unavailable", false
	}
	swarmID := strings.TrimSpace(r.swarmID)
	if swarmID == "" {
		return "missing swarm id", false
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || ls == nil {
		return "swarm unavailable", false
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.aggregate.Hydrated() {
		return "swarm not hydrated", false
	}
	_, reason, ok := validateNonSyntheticRemoteCancelLocked(ls, swarmID, r, cid)
	return reason, ok
}

func (m *Manager) isVerifiedSoloWorkspaceWake(
	swarmID, memberName, convID, modelEnum, reason, deliveryKey string,
	review, cancelRemote bool,
	taskName string,
	generation uint64,
	tasks []swarmruntime.WakeTaskIdentity,
	tasksOverflow bool,
) bool {
	if m == nil || m.closing.Load() || m.wsBus == nil {
		return false
	}
	if !strings.HasPrefix(swarmID, "workspace:") {
		return false
	}
	wsKey := strings.TrimPrefix(swarmID, "workspace:")
	if wsKey == "" || strings.TrimSpace(wsKey) != wsKey {
		return false
	}
	if !strings.HasPrefix(memberName, "conv:") || strings.TrimSpace(memberName) != memberName {
		return false
	}
	cleanConv := strings.TrimSpace(convID)
	if cleanConv == "" || cleanConv != convID || activeconv.IsSyntheticConvID(cleanConv) {
		return false
	}
	if review || cancelRemote || strings.TrimSpace(modelEnum) != "" || strings.TrimSpace(deliveryKey) != "" ||
		strings.TrimSpace(taskName) != "" || generation != 0 || len(tasks) > 0 || tasksOverflow {
		return false
	}
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(reason)), "review requested") {
		return false
	}
	return m.wsBus.HasActiveSoloSession(wsKey, cleanConv, memberName, m.nowForLineage().UTC())
}

func (m *Manager) checkWakeEligibility(r wakeRequest) error {
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(r.swarmID)), "workspace:") {
		if m.isVerifiedSoloWorkspaceWake(
			r.swarmID, r.memberName, r.convID, r.modelEnum, r.reason, r.deliveryKey,
			isInferredReviewWake(r), r.cancelRemote, r.taskName, r.generation,
			wakeTaskIdentitiesForRequest(r, false), false,
		) {
			return nil
		}
		return fmt.Errorf("wake blocked: unverified solo workspace wake for %q / %q", r.swarmID, r.memberName)
	}
	if r.cancelRemote {
		if reason, ok := m.validateCancelOnlyRemoteWake(r); !ok {
			return fmt.Errorf("wake blocked: cancel_remote denied (%s)", reason)
		}
		return nil
	}
	cid := strings.TrimSpace(r.convID)
	return m.checkWakeTargetEligibility(wakeEligibilityOptions{
		swarmID:               r.swarmID,
		memberName:            r.memberName,
		convID:                cid,
		destCascadeID:         cid,
		modelEnum:             r.modelEnum,
		deliveryKey:           r.deliveryKey,
		tasks:                 wakeTaskIdentitiesForRequest(r, false),
		requireConvMatch:      cid != "",
		requirePlanModelMatch: strings.TrimSpace(r.modelEnum) != "",
		requireAssignment:     true,
	})
}

func (m *Manager) checkReviewWakeEligibility(r wakeRequest) error {
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(r.swarmID)), "workspace:") {
		return fmt.Errorf("wake blocked: unverified solo workspace wake for %q / %q", r.swarmID, r.memberName)
	}
	if r.cancelRemote {
		if reason, ok := m.validateCancelOnlyRemoteWake(r); !ok {
			return fmt.Errorf("wake blocked: cancel_remote denied (%s)", reason)
		}
		return nil
	}
	cid := strings.TrimSpace(r.convID)
	return m.checkWakeTargetEligibility(wakeEligibilityOptions{
		swarmID:               r.swarmID,
		memberName:            r.memberName,
		convID:                cid,
		destCascadeID:         cid,
		modelEnum:             r.modelEnum,
		tasks:                 wakeTaskIdentitiesForRequest(r, true),
		requireConvMatch:      cid != "",
		requirePlanModelMatch: strings.TrimSpace(r.modelEnum) != "",
		requireAssignment:     true,
	})
}

// CheckWakeSendEligibility validates a wake immediately before transport delivery
// (suitable for runtime.WakeRouter.SetPreSendGuard). Callers MUST NOT hold ls.mu.
func (m *Manager) CheckWakeSendEligibility(_ context.Context, o swarmruntime.WakeObservation, params lsclient.SendMessageParams) error {
	if m == nil || m.closing.Load() {
		return errors.New("wake blocked: swarm manager unavailable")
	}
	swarmID := strings.TrimSpace(o.SwarmID)
	if strings.HasPrefix(strings.ToLower(swarmID), "workspace:") {
		if params.CascadeID != "" && params.CascadeID == o.ConversationID &&
			strings.TrimSpace(params.PlanModel) == "" &&
			m.isVerifiedSoloWorkspaceWake(
				o.SwarmID, o.MemberName, o.ConversationID, o.ModelEnum, o.Reason, o.DeliveryKey,
				o.Review, false, o.TaskName, o.Generation, o.TaskIdentities(), o.TasksOverflow,
			) {
			return nil
		}
		return fmt.Errorf("wake blocked: unverified solo workspace wake for %q / %q", o.SwarmID, o.MemberName)
	}
	memberName := normalizeMemberName(o.MemberName)
	if swarmID == "" || memberName == "" {
		return errors.New("wake blocked: missing swarm_id or member_name")
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return err
	}
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	return m.checkWakeObservationEligibilityLocked(ls, o, params, "")
}

func (m *Manager) scheduleEligibleWake(wk wakeRequest) {
	if m == nil || m.waker == nil {
		return
	}
	if err := m.checkWakeEligibility(wk); err != nil {
		log.Printf("[nectere/wake] schedule_blocked swarm=%s member=%s seq=%d err=%v", wk.swarmID, wk.memberName, wk.seq, err)
		return
	}
	m.waker.ScheduleEvent(wk)
}

func (m *Manager) prepareGuardedWake(ctx context.Context, wk wakeRequest, trigger string, review bool) (wakeRequest, bool) {
	if m == nil {
		return wk, false
	}
	if wk.cancelRemote {
		if reason, ok := m.validateCancelOnlyRemoteWake(wk); !ok {
			log.Printf("[nectere/wake] schedule_blocked swarm=%s member=%s seq=%d err=cancel_remote denied (%s)", wk.swarmID, wk.memberName, wk.seq, reason)
			return wk, false
		}
		return wk, true
	}
	if review || isInferredReviewWake(wk) {
		wk.review = true
		review = true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if wk.swarmID != "" && wk.memberName != "" {
		var res QuotaTurnGuardResult
		if !review && normalizeMemberName(wk.memberName) == RoleCoordinator {
			res = m.GuardCoordinatorWake(ctx, wk.swarmID, wk.taskName)
		} else {
			res = m.GuardMemberTurn(ctx, wk.swarmID, wk.memberName, wk.taskName, WithGuardTrigger(trigger))
		}
		if res.Switched && res.ToEnum != "" {
			wk.modelEnum = res.ToEnum
		}
		if isWakeGuardBlocked(res) {
			log.Printf("[nectere/wake] guard_blocked swarm=%s member=%s action=%s reason=%s", wk.swarmID, wk.memberName, res.Action, res.Reason)
			return wk, false
		}
	}
	var err error
	if review {
		err = m.checkReviewWakeEligibility(wk)
	} else {
		err = m.checkWakeEligibility(wk)
	}
	if err != nil {
		log.Printf("[nectere/wake] schedule_blocked swarm=%s member=%s seq=%d err=%v", wk.swarmID, wk.memberName, wk.seq, err)
		return wk, false
	}
	return wk, true
}
