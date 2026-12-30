package swarm

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/codexmodel"
	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
)

// midTaskSwitchCommitInput carries all validated parameters needed to execute
// and record an immediate or deferred mid-task model switch.
// Pointer-containing fields precede the scalar tail.
type midTaskSwitchCommitInput struct {
	swarmID            string
	canonTask          string
	normMem            string
	convID             string
	comlinkPeer        string
	action             string
	cat                string
	cpGroup            string
	tgtGroup           string
	arm                string
	decisionID         string
	curEnum            string
	curLabel           string
	curRequested       string
	policySHA          string
	target             TaperRungDecision
	breakEven          routing.CacheBreakEvenResult
	modelsSnap         []lsclient.ModelInfo
	ss                 *lsclient.SessionState
	pol                DynamicModelPolicy
	snapGen            uint64
	conf               float64
	ctxTokens          int64
	switchesInGen      int
	modelCalls         int
	stepCount          uint32
	isRemote           bool
	isEscalation       bool
	crossTier          bool
	verifierOnly       bool
	cacheColdBefore    bool
	deferredForPlanner bool
	isSingleJump       bool
}

func hasMemberReviewedTask(rec *TaskRecord, memberName string) bool {
	if rec == nil || memberName == "" {
		return false
	}
	return slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool {
		return normalizeMemberName(r.Witness) == memberName
	})
}

func isCascadeIdleStatus(status string) bool {
	up := strings.ToUpper(strings.TrimSpace(status))
	return up != "" && strings.Contains(up, "IDLE")
}

func (c *dynamicModelController) hasPendingSwitches() bool {
	return c != nil && c.pendingSwitchCount.Load() > 0
}

func (c *dynamicModelController) hasPendingSwitch(scKey string) bool {
	if c == nil || scKey == "" || c.pendingSwitchCount.Load() == 0 {
		return false
	}
	c.mu.Lock()
	_, ok := c.pendingSwitches[scKey]
	c.mu.Unlock()
	return ok
}

func (c *dynamicModelController) queuePendingSwitch(scKey string, p *pendingTaperSwitch) {
	if c == nil || scKey == "" || p == nil {
		return
	}
	c.mu.Lock()
	if c.pendingSwitches == nil {
		c.pendingSwitches = make(map[string]*pendingTaperSwitch)
	}
	c.pendingSwitches[scKey] = p
	c.pendingSwitchCount.Store(int32(len(c.pendingSwitches)))
	c.mu.Unlock()
}

func (c *dynamicModelController) deletePendingSwitchLocked(scKey string) *pendingTaperSwitch {
	if c == nil || len(c.pendingSwitches) == 0 {
		return nil
	}
	p, ok := c.pendingSwitches[scKey]
	if ok {
		delete(c.pendingSwitches, scKey)
		c.pendingSwitchCount.Store(int32(len(c.pendingSwitches)))
	}
	return p
}

func (c *dynamicModelController) clearPendingSwitchForTaskLocked(swarmID, taskName string) {
	if c == nil || len(c.pendingSwitches) == 0 || swarmID == "" || taskName == "" {
		return
	}
	normTask := sanitizeName(taskName)
	changed := false
	for k, p := range c.pendingSwitches {
		if p != nil && p.SwarmID == swarmID && (p.TaskName == taskName || sanitizeName(p.TaskName) == normTask) {
			delete(c.pendingSwitches, k)
			changed = true
		}
	}
	if changed {
		c.pendingSwitchCount.Store(int32(len(c.pendingSwitches)))
	}
}

func (c *dynamicModelController) waitForPendingFlush(ctx context.Context, scKey string) error {
	if c == nil || scKey == "" {
		return nil
	}
	for {
		c.mu.Lock()
		done := c.pendingFlushDone[scKey]
		c.mu.Unlock()
		if done == nil {
			return nil
		}
		if ctx == nil {
			<-done
			continue
		}
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (c *dynamicModelController) maybeFlushPendingSwitches(w *swarmPromptSupervisor) {
	if !c.hasPendingSwitches() || c.closed.Load() {
		return
	}
	now := c.nowUTC()
	var keys []string
	c.mu.Lock()
	for k, p := range c.pendingSwitches {
		if p == nil || (!p.ExpiresAt.IsZero() && now.After(p.ExpiresAt)) {
			delete(c.pendingSwitches, k)
			continue
		}
		if _, busy := c.evalInFlight[k]; busy {
			continue
		}
		keys = append(keys, k)
	}
	c.pendingSwitchCount.Store(int32(len(c.pendingSwitches)))
	c.mu.Unlock()

	for _, k := range keys {
		c.maybeFlushPendingSwitch(w, k)
	}
}

func (c *dynamicModelController) maybeFlushPendingForConv(convID string) {
	if !c.hasPendingSwitches() || c.closed.Load() {
		return
	}
	cid := strings.TrimSpace(convID)
	if cid == "" {
		return
	}
	var keys []string
	c.mu.Lock()
	for k, p := range c.pendingSwitches {
		if p != nil && p.ConvID == cid {
			keys = append(keys, k)
		}
	}
	c.mu.Unlock()
	for _, k := range keys {
		c.maybeFlushPendingSwitch(nil, k)
	}
}

func (c *dynamicModelController) maybeFlushPendingSwitch(w *swarmPromptSupervisor, scKey string) {
	if c == nil || scKey == "" || c.closed.Load() || !c.hasPendingSwitch(scKey) {
		return
	}
	c.mu.Lock()
	if c.pendingSwitches[scKey] == nil {
		c.mu.Unlock()
		return
	}
	if _, busy := c.evalInFlight[scKey]; busy {
		c.mu.Unlock()
		return
	}
	if c.evalInFlight == nil {
		c.evalInFlight = make(map[string]struct{})
	}
	if c.pendingFlushDone == nil {
		c.pendingFlushDone = make(map[string]chan struct{})
	}
	done := make(chan struct{})
	c.evalInFlight[scKey] = struct{}{}
	c.pendingFlushDone[scKey] = done
	c.mu.Unlock()

	c.wg.Add(1)
	run := func(baseCtx context.Context) {
		defer c.wg.Done()
		defer func() {
			c.mu.Lock()
			delete(c.evalInFlight, scKey)
			delete(c.pendingFlushDone, scKey)
			close(done)
			c.mu.Unlock()
		}()
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		fCtx, cancel := context.WithTimeout(baseCtx, 10*time.Second)
		defer cancel()
		_ = c.tryFlushPendingSwitchLockedOwner(fCtx, scKey, nil, false)
	}
	if w != nil && w.HostPromptSupervisor != nil {
		w.Go(run)
	} else {
		go run(context.Background())
	}
}

func (c *dynamicModelController) flushAllPendingSwitchesSync(ctx context.Context) int {
	if !c.hasPendingSwitches() || c.closed.Load() {
		return 0
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	keys := make([]string, 0, len(c.pendingSwitches))
	for k := range c.pendingSwitches {
		keys = append(keys, k)
	}
	c.mu.Unlock()
	applied := 0
	for _, k := range keys {
		if err := c.waitForPendingFlush(ctx, k); err != nil {
			break
		}
		c.mu.Lock()
		if c.pendingSwitches[k] == nil {
			c.mu.Unlock()
			continue
		}
		if _, busy := c.evalInFlight[k]; busy {
			c.mu.Unlock()
			continue
		}
		if c.evalInFlight == nil {
			c.evalInFlight = make(map[string]struct{})
		}
		c.evalInFlight[k] = struct{}{}
		c.mu.Unlock()
		ok := c.tryFlushPendingSwitchLockedOwner(ctx, k, nil, false)
		c.mu.Lock()
		delete(c.evalInFlight, k)
		c.mu.Unlock()
		if ok {
			applied++
		}
	}
	return applied
}

// tryFlushPendingSwitchLockedOwner attempts a single non-blocking safe-boundary
// check and commit for scKey's pending switch. Caller must hold evalInFlight[scKey].
func (c *dynamicModelController) tryFlushPendingSwitchLockedOwner(ctx context.Context, scKey string, prefetchedSS *lsclient.SessionState, holdsSessionEval bool) bool {
	if c == nil || c.mgr == nil || c.closed.Load() {
		return false
	}
	now := c.nowUTC()
	c.mu.Lock()
	p := c.pendingSwitches[scKey]
	if p == nil {
		c.mu.Unlock()
		return false
	}
	if !p.ExpiresAt.IsZero() && now.After(p.ExpiresAt) {
		c.deletePendingSwitchLocked(scKey)
		c.mu.Unlock()
		return false
	}
	cp := *p
	c.mu.Unlock()

	if !holdsSessionEval && cp.ConvID != "" {
		if _, busy := c.mgr.sessionEvaluations.LoadOrStore(cp.ConvID, struct{}{}); busy {
			return false // keep pending until competing session evaluation finishes
		}
		defer c.mgr.sessionEvaluations.Delete(cp.ConvID)
	}

	ls, err := c.mgr.getLiveShallow(cp.SwarmID)
	if err != nil || ls == nil {
		c.mu.Lock()
		c.deletePendingSwitchLocked(scKey)
		c.mu.Unlock()
		return false
	}

	var (
		pol           DynamicModelPolicy
		modelsSnap    []lsclient.ModelInfo
		stillEligible bool
	)
	c.mgr.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	if ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive && !ls.aggregate.Paused() {
		pol = c.effectivePolicyLocked(ls)
		mem := ls.aggregate.Member(cp.MemberName)
		rec := ls.aggregate.Task(cp.TaskName)
		if isTaperActuatingMode(pol.Mode) && mem != nil && mem.ConversationID == cp.ConvID && mem.State != MemberStateKilled && !mem.WaitingExplicit &&
			!isMemberProtectedFromTaper(mem, pol) && strings.EqualFold(mem.ModelEnum, cp.FromEnum) && !strings.EqualFold(mem.ModelEnum, cp.Target.Enum) {
			if cp.VerifierOnly {
				stillEligible = (cp.TaskName == "" && rec == nil) || (rec != nil && (rec.Status == TaskStatusReported || rec.Status == TaskStatusReviewed) && rec.Generation == cp.Generation && !hasMemberReviewedTask(rec, cp.MemberName))
			} else {
				stillEligible = rec != nil && rec.Status == TaskStatusActive && rec.Generation == cp.Generation && rec.Assignee == cp.MemberName
			}
		}
		if stillEligible {
			if cp.PolicySHA != "" && strings.TrimSpace(cp.PolicySHA) != strings.TrimSpace(modelguide.EligibilityPolicySHA()) {
				stillEligible = false
			} else if _, elErr := ls.checkMemberExecutionEligibilityLocked(mem, cp.TaskName, cp.VerifierOnly, cp.Target.Enum, cp.Target.Label, cp.Target.Alias); elErr != nil {
				stillEligible = false
			}
		}
		if stillEligible && c.mgr.bucketCtrl != nil {
			if raw := c.mgr.bucketCtrl.ModelsSnapshot(); len(raw) > 0 {
				modelsSnap = ls.filterModelsForMemberLocked(raw, mem, cp.TaskName, cp.VerifierOnly)
			}
		}
	}
	ls.mu.RUnlock()

	if !stillEligible {
		c.mu.Lock()
		if cur := c.pendingSwitches[scKey]; cur != nil && cur.TaskName == cp.TaskName && cur.Generation == cp.Generation {
			c.deletePendingSwitchLocked(scKey)
		}
		c.mu.Unlock()
		return false
	}

	ss := prefetchedSS
	if ss == nil {
		if cp.IsRemote {
			rSnap, ok := c.latestFreshRemoteProgressForTaskUnlocked(cp.SwarmID, cp.MemberName, cp.TaskName, cp.Generation)
			if !ok {
				return false // wait until fresh progress arrives or TTL expires
			}
			if rSnap.Killed {
				c.mu.Lock()
				c.deletePendingSwitchLocked(scKey)
				c.mu.Unlock()
				return false
			}
			ss = remoteProgressToSessionState(rSnap, cp.ConvID)
		} else {
			curSS, ssErr := c.fetchSessionState(ctx, cp.ConvID)
			if ssErr != nil || curSS == nil {
				return false
			}
			ss = curSS
		}
	}

	reporting, unsafeStep := sessionStateUnsafeToInterrupt(ss)
	if reporting {
		c.mu.Lock()
		c.deletePendingSwitchLocked(scKey)
		c.mu.Unlock()
		return false
	}
	if unsafeStep {
		return false // keep pending until safe boundary or TTL
	}

	if cp.VerifierOnly {
		if !c.isVerifierStillEligible(ls, cp.TaskName, cp.Generation, cp.MemberName, cp.ConvID) {
			c.mu.Lock()
			c.deletePendingSwitchLocked(scKey)
			c.mu.Unlock()
			return false
		}
	} else if !activeWorkerSession(ls, cp.TaskName, cp.MemberName, cp.ConvID, cp.Generation) {
		c.mu.Lock()
		c.deletePendingSwitchLocked(scKey)
		c.mu.Unlock()
		return false
	}

	switchesInGen := 0
	c.mu.Lock()
	if cp.VerifierOnly {
		switchesInGen = c.verifierSwitches[verifierSwitchKey(cp.SwarmID, cp.TaskName, cp.MemberName, cp.Generation)]
	} else if st := c.trials[taperTaskKey{swarmID: cp.SwarmID, taskName: cp.TaskName}]; st != nil && st.Generation == cp.Generation {
		switchesInGen = st.SwitchesThisGen
	}
	c.mu.Unlock()
	if switchesInGen >= pol.MaxSwitchesPerGen {
		c.mu.Lock()
		c.deletePendingSwitchLocked(scKey)
		c.mu.Unlock()
		return false
	}

	// Consume pending before actuating; if remote returns unsafe_step_timeout, re-queue below.
	c.mu.Lock()
	c.deletePendingSwitchLocked(scKey)
	c.mu.Unlock()

	stepCount := cp.StepCount
	if uint32(max(0, ss.StepCount)) > stepCount {
		stepCount = uint32(max(0, ss.StepCount))
	}
	sw, _, _, requeue := c.commitMidTaskSwitch(ctx, ls, midTaskSwitchCommitInput{
		swarmID:            cp.SwarmID,
		canonTask:          cp.TaskName,
		normMem:            cp.MemberName,
		convID:             cp.ConvID,
		comlinkPeer:        cp.ComlinkPeer,
		action:             cp.Action,
		cat:                cp.Category,
		cpGroup:            cp.CheckpointGroup,
		tgtGroup:           cp.TargetGroup,
		arm:                cp.Arm,
		decisionID:         cp.DecisionID,
		curEnum:            cp.FromEnum,
		curLabel:           cp.FromLabel,
		curRequested:       cp.FromRequested,
		policySHA:          cp.PolicySHA,
		target:             cp.Target,
		breakEven:          cp.BreakEven,
		modelsSnap:         modelsSnap,
		ss:                 ss,
		pol:                pol,
		snapGen:            cp.Generation,
		conf:               cp.Confidence,
		ctxTokens:          cp.ContextTokens,
		switchesInGen:      switchesInGen,
		modelCalls:         cp.ModelCalls,
		stepCount:          stepCount,
		isRemote:           cp.IsRemote,
		isEscalation:       cp.IsEscalation,
		crossTier:          cp.CrossTier,
		verifierOnly:       cp.VerifierOnly,
		cacheColdBefore:    cp.CacheColdBefore,
		deferredForPlanner: cp.DeferredForPlanner,
		isSingleJump:       cp.IsSingleJump,
	})
	if !sw && requeue && !c.nowUTC().After(cp.ExpiresAt) {
		c.queuePendingSwitch(scKey, &cp)
	}
	return sw
}

func verifierSwitchKey(swarmID, taskName, memberName string, gen uint64) string {
	return fmt.Sprintf("%s:%s:%s:g%d", swarmID, taskName, memberName, gen)
}

func (c *dynamicModelController) isVerifierStillEligible(ls *liveSwarm, taskName string, gen uint64, memberName, convID string) bool {
	if ls == nil {
		return false
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		return false
	}
	mem := ls.aggregate.Member(memberName)
	if mem == nil || mem.State == MemberStateKilled || mem.WaitingExplicit || (convID != "" && mem.ConversationID != convID) {
		return false
	}
	if taskName == "" {
		return true
	}
	rec := ls.aggregate.Task(taskName)
	return rec != nil && (rec.Status == TaskStatusReported || rec.Status == TaskStatusReviewed) &&
		rec.Generation == gen && !hasMemberReviewedTask(rec, memberName)
}

func (c *dynamicModelController) verifyMidTaskSwitchEligibilityLocked(
	ls *liveSwarm,
	in midTaskSwitchCommitInput,
) (curMem *MemberRecord, curTask *TaskRecord, tgtFam, guidePrompt string, ok bool) {
	if c == nil || ls == nil || !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		return nil, nil, "", "", false
	}
	if in.policySHA != "" && strings.TrimSpace(in.policySHA) != strings.TrimSpace(modelguide.EligibilityPolicySHA()) {
		return nil, nil, "", "", false
	}
	curPol := c.effectivePolicyLocked(ls)
	curTask = ls.aggregate.Task(in.canonTask)
	curMem = ls.aggregate.Member(in.normMem)
	memOK := curMem != nil && curMem.ConversationID == in.convID && curMem.State != MemberStateKilled && !curMem.WaitingExplicit && !isMemberProtectedFromTaper(curMem, curPol)
	var taskOK bool
	if in.verifierOnly {
		taskOK = in.action == routing.ActionEscalate && ((in.canonTask == "" && curTask == nil) || (curTask != nil && (curTask.Status == TaskStatusReported || curTask.Status == TaskStatusReviewed) && curTask.Generation == in.snapGen && !hasMemberReviewedTask(curTask, in.normMem)))
	} else {
		taskOK = curTask != nil && curTask.Status == TaskStatusActive && curTask.Generation == in.snapGen && curTask.Assignee == in.normMem
	}
	if !memOK || !taskOK {
		return nil, nil, "", "", false
	}
	curFam := strings.ToLower(strings.TrimSpace(inferModelFamily(curMem.ModelLabel, curMem.ModelEnum, curMem.ModelRequested)))
	tgtFam = strings.ToLower(strings.TrimSpace(nonEmpty(in.target.Family, inferModelFamily(in.target.Label, in.target.Enum, in.target.Alias))))
	if in.verifierOnly && (curFam == "" || tgtFam != curFam) {
		return nil, nil, "", "", false
	}
	genForCommit := in.snapGen
	if curTask != nil {
		genForCommit = curTask.Generation
	}
	var floorRec *TaskRecord
	if !in.verifierOnly {
		floorRec = curTask
	}
	// Evaluate fari/model-eligibility/v1 for BOTH local and remote switches.
	// For verifiers (including floorRec==nil), reviewEligibilityLocked is used
	// across actual review tasks rather than falling back to readOnly=false.
	dec, elErr := ls.checkMemberExecutionEligibilityLocked(curMem, in.canonTask, in.verifierOnly, in.target.Enum, in.target.Label, in.target.Alias)
	if elErr != nil || !dec.Allowed {
		return nil, nil, "", "", false
	}
	if !in.isRemote {
		guidePrompt = dec.Advice.Prompt()
	}
	if !routing.CanCommitMidTaskAction(in.action, genForCommit, curMem.AnnealBlockedGen, curMem.ExplicitModelPin, curMem.AllowSpillover) ||
		!c.targetPassesCommitGuardsLocked(ls, floorRec, curMem, in.target) {
		return nil, nil, "", "", false
	}
	return curMem, curTask, tgtFam, guidePrompt, true
}

// verifyRemoteAppliedTargetLocked binds a peer's Applied=true mid-task taper
// acknowledgement to the requested target model and effort (and fails closed
// when a protected switch omits concrete ActualModelEnum evidence) so the
// parent never commits a target when the peer actually applied a different
// model/effort. Caller MUST hold ls.mu (R or W).
func verifyRemoteAppliedTargetLocked(ls *liveSwarm, curMem *MemberRecord, in midTaskSwitchCommitInput, res RemoteMidTaskTaperResult) (reason string, mismatched bool) {
	tgtEnum := strings.TrimSpace(in.target.Enum)
	tgtLabel := strings.TrimSpace(in.target.Label)
	tgtAlias := strings.TrimSpace(in.target.Alias)
	if tgtEnum == "" {
		return "remote_target_model_missing", false
	}
	actEnum := strings.TrimSpace(res.ActualModelEnum)
	actLabel := strings.TrimSpace(res.ActualModelLabel)
	actEffortField := strings.ToLower(strings.TrimSpace(res.ActualEffort))
	if actEffortField == "med" {
		actEffortField = "medium"
	}
	tgtEnumBase, tgtEnumEff := codexmodel.SplitEffort(tgtEnum)
	if tgtEnumEff == "" {
		_, tgtEnumEff = codexmodel.SplitEffort(tgtAlias)
	}
	_, tgtLabelEff := codexmodel.SplitEffort(tgtLabel)

	protected := ls.isRemoteProgressProtectedLocked(curMem, in.canonTask, tgtEnum, tgtLabel, tgtAlias) ||
		ls.isRemoteProgressProtectedLocked(curMem, in.canonTask)

	if actEnum == "" {
		if protected {
			return "remote_actual_model_missing", false
		}
		if actLabel != "" {
			_, actLabelEff := codexmodel.SplitEffort(actLabel)
			wantEff := nonEmpty(tgtEnumEff, tgtLabelEff)
			if actEffortField != "" && actLabelEff != "" && !strings.EqualFold(actEffortField, actLabelEff) {
				return "remote_actual_effort_mismatch", true
			}
			effGot := nonEmpty(actLabelEff, actEffortField)
			if !strings.EqualFold(effGot, wantEff) {
				return "remote_actual_effort_mismatch", true
			}
			if !strings.EqualFold(actLabel, tgtLabel) && !strings.EqualFold(actLabel, tgtEnum) && (tgtAlias == "" || !strings.EqualFold(actLabel, tgtAlias)) {
				return "remote_actual_model_mismatch", true
			}
		} else if actEffortField != "" && !strings.EqualFold(actEffortField, nonEmpty(tgtEnumEff, tgtLabelEff)) {
			return "remote_actual_effort_mismatch", true
		}
		return "", false
	}

	actEnumBase, actEnumEff := codexmodel.SplitEffort(actEnum)
	if !strings.EqualFold(actEnumBase, tgtEnumBase) {
		return "remote_actual_model_mismatch", true
	}
	if actEnumEff != "" && actEffortField != "" && !strings.EqualFold(actEnumEff, actEffortField) {
		return "remote_actual_effort_mismatch", true
	}
	gotEff := nonEmpty(actEnumEff, actEffortField)
	if !strings.EqualFold(gotEff, tgtEnumEff) {
		// Allow explicit ActualEffort/effort-only suffix when matching target label effort (if enum omitted effort).
		if !(tgtEnumEff == "" && tgtLabelEff != "" && strings.EqualFold(gotEff, tgtLabelEff)) {
			return "remote_actual_effort_mismatch", true
		}
	}
	if actLabel != "" {
		_, actLabelEff := codexmodel.SplitEffort(actLabel)
		if (tgtLabelEff != "" || actLabelEff != "") && !strings.EqualFold(actLabelEff, nonEmpty(tgtLabelEff, tgtEnumEff)) {
			return "remote_actual_effort_mismatch", true
		}
		if tgtLabel != "" && !strings.EqualFold(actLabel, tgtLabel) && !strings.EqualFold(actLabel, tgtEnum) && (tgtAlias == "" || !strings.EqualFold(actLabel, tgtAlias)) {
			return "remote_actual_label_mismatch", true
		}
	}
	if _, actErr := ls.checkMemberExecutionEligibilityLocked(curMem, in.canonTask, in.verifierOnly, actEnum, nonEmpty(actLabel, tgtLabel), nonEmpty(tgtAlias, actEnum)); actErr != nil {
		return "remote_actual_ineligible", false
	}
	return "", false
}

func (c *dynamicModelController) commitMidTaskSwitch(
	ctx context.Context,
	ls *liveSwarm,
	in midTaskSwitchCommitInput,
) (switched bool, action string, err error, shouldRequeue bool) {
	var (
		remoteRes        RemoteMidTaskTaperResult
		interruptStart   time.Time
		key              = taperTaskKey{swarmID: in.swarmID, taskName: in.canonTask}
		flightKey        = activeTaskKey(in.swarmID, in.canonTask, in.snapGen, in.normMem)
		remoteCompactNow bool
		remoteCkptModel  string
		canceledCalls    int
	)
	stillEligible := func() bool {
		if in.verifierOnly {
			return c.isVerifierStillEligible(ls, in.canonTask, in.snapGen, in.normMem, in.convID)
		}
		return activeWorkerSession(ls, in.canonTask, in.normMem, in.convID, in.snapGen)
	}
	ss := in.ss
	compactPol := c.mgr.ContextCompactPolicy()
	el := c.mgr.ContextElastic()
	gateAction := contextelastic.ActionChangeModel
	if strings.EqualFold(strings.TrimSpace(in.action), routing.ActionEscalate) {
		gateAction = contextelastic.ActionEscalate
	}
	var (
		taperTicket  *ContextActionTicket
		taperSuccess bool
		taperRPCErr  error
	)
	if el != nil && el.gate != nil {
		gateRole := ""
		if in.verifierOnly {
			gateRole = RoleVerifier
		}
		var gateOK bool
		taperTicket, gateOK = el.acquireCompactExecutionGate(
			ActionOwnerTaper,
			gateAction,
			false,
			!in.verifierOnly,
			in.swarmID,
			in.convID,
			in.normMem,
			in.canonTask,
			gateRole,
			in.snapGen,
			"",
			in.decisionID,
			compactPol,
			ls,
		)
		if !gateOK {
			return false, "", nil, false
		}
		defer func() {
			el.releaseCompactExecutionGate(taperTicket, in.swarmID, in.decisionID, gateAction, compactPol, taperSuccess, taperRPCErr, c.nowUTC())
		}()
	}

	c.mgr.refreshChildEligibilitySnapshot(ls)
	preCheckOK := func() bool {
		ls.mu.RLock()
		defer ls.mu.RUnlock()
		_, _, _, _, ok := c.verifyMidTaskSwitchEligibilityLocked(ls, in)
		return ok
	}
	modelAllowedForMember := func(enum, label, alias string) bool {
		ls.mu.RLock()
		defer ls.mu.RUnlock()
		if !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
			return false
		}
		mem := ls.aggregate.Member(in.normMem)
		if mem == nil || mem.State == MemberStateKilled || mem.ConversationID != in.convID {
			return false
		}
		_, err := ls.checkMemberExecutionEligibilityLocked(mem, in.canonTask, in.verifierOnly, enum, label, alias)
		return err == nil
	}

	if in.isRemote {
		remoteFn := c.remoteMidTaskTaperFunc()
		if remoteFn == nil {
			return false, "", nil, false
		}
		remoteCompactNow, remoteCkptModel = c.resolveMidTaskSwitchCompact(
			ctx, key, in.snapGen, in.cat, in.cpGroup, in.tgtGroup, in.curLabel, in.curEnum, in.curRequested, in.target, ss.Usage, in.modelsSnap,
		)
		if remoteCompactNow && el != nil && el.gate != nil {
			armAllowed := true
			if EffectiveContextElasticMode(compactPol).CanMutate() || compactPol.ElasticArm != "" {
				effArm := EffectiveContextElasticArm(compactPol, in.swarmID, in.canonTask)
				armAllowed, _ = CheckArmAllows(effArm, contextelastic.ActionCompact, true)
			}
			if !armAllowed ||
				!el.gate.ReserveTicketCheckpoint(taperTicket, in.swarmID, in.canonTask, in.snapGen, fmt.Sprintf("sw_s%d", in.switchesInGen+1)) {
				remoteCompactNow, remoteCkptModel = false, ""
			}
		}
		if remoteCompactNow && strings.TrimSpace(remoteCkptModel) != "" && !modelAllowedForMember(remoteCkptModel, "", remoteCkptModel) {
			if el != nil && el.gate != nil {
				el.gate.ReleaseTicketCheckpoint(taperTicket)
			}
			remoteCompactNow, remoteCkptModel = false, ""
		}
		if !stillEligible() || !preCheckOK() {
			return false, "", nil, false
		}
		c.setTaperInFlight(flightKey)
		defer c.clearTaperInFlight(flightKey)

		interruptStart = time.Now()
		remoteTimeout := defaultRemoteTaperRPCTimeout
		if c.actionRPCTimeout > remoteTimeout {
			remoteTimeout = c.actionRPCTimeout
		}
		rCtx, rCancel := context.WithTimeout(ctx, remoteTimeout)
		var remoteErr error
		remoteRes, remoteErr = remoteFn(rCtx, RemoteMidTaskTaperRequest{
			SwarmID:          in.swarmID,
			Peer:             in.comlinkPeer,
			MemberName:       in.normMem,
			TaskName:         in.canonTask,
			ConvID:           in.convID,
			Action:           in.action,
			FromModelEnum:    in.curEnum,
			FromModelLabel:   in.curLabel,
			TargetModelEnum:  in.target.Enum,
			TargetModelAlias: in.target.Alias,
			TargetModelLabel: in.target.Label,
			CheckpointModel:  remoteCkptModel,
			Category:         in.cat,
			CheckpointGroup:  in.cpGroup,
			DecisionID:       in.decisionID,
			Reason:           in.target.Note,
			ClientMessageID:  fmt.Sprintf("nectere-taper-%s-%s-g%d-s%d-%s", in.swarmID, sanitizeName(in.canonTask), in.snapGen, in.switchesInGen+1, sanitizeName(in.target.Enum)),
			Generation:       in.snapGen,
			Confidence:       in.conf,
			SafeStepGate:     in.pol.SafeStepGate,
			Compact:          remoteCompactNow,
		})
		rCancel()
		if remoteErr != nil {
			taperRPCErr = remoteErr
			return false, "", remoteErr, false
		}
		if !remoteRes.Applied {
			return false, "", nil, strings.EqualFold(strings.TrimSpace(remoteRes.Reason), "unsafe_step_timeout")
		}
		if remoteRes.CompactSkipped {
			if el != nil && el.gate != nil {
				el.gate.ReleaseTicketCheckpoint(taperTicket)
			}
			remoteCompactNow, remoteCkptModel = false, ""
		}
	} else {
		if !preCheckOK() {
			return false, "", nil, false
		}
		// Set taperInFlight BEFORE CancelCascadeInvocation so watchdog 35s IDLE stall
		// recovery NEVER falsely fires while interrupting -> waiting IDLE -> continuing.
		c.setTaperInFlight(flightKey)
		defer c.clearTaperInFlight(flightKey)

		interruptStart = time.Now()
		if !isCascadeIdleStatus(ss.Status) {
			cCtx, cCancel := context.WithTimeout(ctx, c.actionRPCTimeout)
			cancelErr := c.mgr.ls.CancelCascadeInvocation(cCtx, in.convID, false)
			cCancel()
			if cancelErr != nil {
				return false, "", cancelErr, false
			}
			canceledCalls = 1

			waitLimit := c.waitIdleTimeout
			if waitLimit <= 0 || waitLimit > defaultTaperWaitIdleTimeout {
				waitLimit = defaultTaperWaitIdleTimeout
			}
			wCtx, wCancel := context.WithTimeout(ctx, waitLimit)
			timedOut, waitErr := c.mgr.ls.WaitForConversationFullyIdle(wCtx, in.convID, true)
			wCancel()
			if waitErr != nil || timedOut {
				if !c.confirmConversationIdle(ctx, in.convID) {
					return false, "", waitErr, false
				}
			}
		}
	}

	localCompactNow := false
	localCkptModel := ""
	canCompactLocal := !in.isRemote && lsclient.SupportsContextCompact(c.mgr.ls, in.convID)
	if canCompactLocal {
		localCompactNow, localCkptModel = c.resolveMidTaskSwitchCompact(
			ctx, key, in.snapGen, in.cat, in.cpGroup, in.tgtGroup, in.curLabel, in.curEnum, in.curRequested, in.target, ss.Usage, in.modelsSnap,
		)
	}

	// TOCTOU report-race guard: re-verify eligibility under ls.mu.Lock() before
	// committing MemberRecord, board entry, and continuation prompt.
	commitNow := c.nowUTC()
	var (
		prevLabel        string
		prevRawLabel     string
		prevEnum         string
		prevRequested    string
		newTaperSwitches int
		committed        bool
		commitCompactNow bool
		guidePrompt      string
		actualFailReason string
		actualMismatched bool
	)
	c.mgr.refreshChildEligibilitySnapshot(ls)
	ls.mu.Lock()
	if curMem, curTask, tgtFam, gp, ok := c.verifyMidTaskSwitchEligibilityLocked(ls, in); ok {
		guidePrompt = gp
		actualOK := true
		if in.isRemote {
			if reason, mismatched := verifyRemoteAppliedTargetLocked(ls, curMem, in, remoteRes); reason != "" {
				actualOK = false
				actualFailReason = reason
				actualMismatched = mismatched
				holdMeta := map[string]string{
					"remote":        "true",
					"reason":        reason,
					"target_enum":   in.target.Enum,
					"target_label":  in.target.Label,
					"actual_enum":   strings.TrimSpace(remoteRes.ActualModelEnum),
					"actual_label":  strings.TrimSpace(remoteRes.ActualModelLabel),
					"actual_effort": strings.TrimSpace(remoteRes.ActualEffort),
					"decision_id":   in.decisionID,
				}
				if in.comlinkPeer != "" {
					holdMeta["peer"] = in.comlinkPeer
				}
				if mismatched {
					holdMeta["mismatched"] = "true"
				}
				_, _ = c.mgr.appendBoardLocked(ls, BoardEntry{
					Kind:     BoardKindSystem,
					Action:   "model_taper_reconcile_hold",
					Author:   RoleCoordinator,
					Mentions: []string{in.normMem},
					TaskName: in.canonTask,
					Channel:  "task:" + in.canonTask,
					Text: fmt.Sprintf("Held remote mid-task switch for @%s on %q (gen %d) pending reconciliation (%s): requested %s, peer reported enum=%q label=%q effort=%q.",
						in.normMem, in.canonTask, in.snapGen, reason, in.target.Enum, strings.TrimSpace(remoteRes.ActualModelEnum), strings.TrimSpace(remoteRes.ActualModelLabel), strings.TrimSpace(remoteRes.ActualEffort)),
					Meta: holdMeta,
				})
				c.mgr.scheduleDirtyFlushLocked(ls)
			}
		}
		if actualOK {
			prevLabel = nonEmpty(curMem.ModelLabel, nonEmpty(curMem.ModelRequested, nonEmpty(curMem.ModelEnum, "default")))
			prevRawLabel = curMem.ModelLabel
			prevEnum = curMem.ModelEnum
			prevRequested = curMem.ModelRequested
			prevModelRef := nonEmpty(curMem.ModelRequested, nonEmpty(prevEnum, prevLabel))
			kind := lifecycle.ModelTaperMid
			boardAction := "model_tapered"
			verb := "Tapered"
			var blockGen uint64
			if in.action == routing.ActionEscalate {
				kind = lifecycle.ModelTaperEscalate
				boardAction = "model_escalated_mid_task"
				verb = "Escalated"
				if !in.verifierOnly && curTask != nil {
					blockGen = curTask.Generation
				}
			}
			prevEnumRaw, prevLabelRaw, prevReqRaw := curMem.ModelEnum, curMem.ModelLabel, curMem.ModelRequested
			ch := lifecycle.AutomaticModelChange{
				Expected:        lifecycle.ObserveMemberModel(curMem),
				Kind:            kind,
				Requested:       in.target.Alias,
				Enum:            in.target.Enum,
				Label:           in.target.Label,
				Family:          tgtFam,
				CostTier:        CostTierFromRank(in.target.CostRank),
				BucketID:        in.target.BucketID,
				UpdateBucket:    true,
				PreviousModel:   prevModelRef,
				BlockGeneration: blockGen,
				Now:             commitNow,
			}
			var (
				nextMem  *MemberRecord
				adaptErr = prepareAutomaticModelChangeGuardLocked(ls, curMem, curTask, &ch)
			)
			if adaptErr == nil {
				nextMem, adaptErr = ls.aggregate.AdaptMemberModel(ch)
			}
			if adaptErr == nil && nextMem != nil {
				curMem = nextMem
				if c.mgr != nil {
					c.mgr.OnExperimentModelSwitchLocked(ls, curTask, curMem, prevEnumRaw, prevLabelRaw, prevReqRaw, commitNow)
				}
				newTaperSwitches = curMem.TaperSwitches
				ls.aggregate.Touch(commitNow)
				ls.dirtySet.MarkMember(in.normMem)
				ls.dirtySet.MarkMeta()

				meta := map[string]string{
					"action":           in.action,
					"category":         in.cat,
					"checkpoint_group": in.cpGroup,
					"arm":              in.arm,
					"from_model":       prevLabel,
					"from_enum":        prevEnum,
					"to_model":         in.target.Label,
					"to_enum":          in.target.Enum,
					"to_alias":         in.target.Alias,
					"decision_id":      in.decisionID,
					"confidence":       fmt.Sprintf("%.3f", in.conf),
					"taper_switches":   strconv.Itoa(newTaperSwitches),
				}
				if in.isRemote {
					meta["remote"] = "true"
					if in.comlinkPeer != "" {
						meta["peer"] = in.comlinkPeer
					}
				}
				if in.crossTier {
					meta["cross_tier"] = "true"
				}
				if in.verifierOnly {
					meta["verifier_only"] = "true"
				}
				if in.isSingleJump {
					meta["single_jump"] = "true"
				}
				if in.deferredForPlanner {
					meta["deferred_for_planner"] = "true"
				}
				if in.cacheColdBefore {
					meta["cache_cold_before"] = "true"
				}
				if in.target.BucketID != "" {
					meta["bucket_id"] = in.target.BucketID
				}
				if curMem.AnnealBlockedGen > 0 {
					meta["anneal_blocked_gen"] = strconv.FormatUint(curMem.AnnealBlockedGen, 10)
				}
				boardCompact := localCompactNow
				boardCkpt := localCkptModel
				if in.isRemote {
					boardCompact = remoteCompactNow
					boardCkpt = remoteCkptModel
				}
				if boardCompact {
					meta["compact"] = "true"
				}
				if boardCkpt != "" {
					meta["checkpoint_model"] = boardCkpt
				}
				_, _ = c.mgr.appendBoardLocked(ls, BoardEntry{
					Kind:     BoardKindSystem,
					Action:   boardAction,
					Author:   RoleCoordinator,
					Mentions: []string{in.normMem},
					TaskName: in.canonTask,
					Channel:  "task:" + in.canonTask,
					Text: fmt.Sprintf("%s @%s mid-task on %q (gen %d) from %s -> %s (%s, conf=%.2f): %s",
						verb, in.normMem, in.canonTask, in.snapGen, prevLabel, in.target.Label, in.target.Enum, in.conf, in.target.Note),
					Meta: meta,
				})
				c.mgr.scheduleDirtyFlushLocked(ls)

				if in.action == routing.ActionEscalate && !in.verifierOnly && curTask != nil {
					c.applyDDPDeltaLocked(ls, curTask, +1, "mid_task_escalate", fmt.Sprintf("escalate:%s:%s:g%d", in.swarmID, in.canonTask, in.snapGen))
				}
				committed = true
			}
		}
	}
	ls.mu.Unlock()

	if !committed {
		if in.isRemote && remoteCompactNow && el != nil && el.gate != nil {
			el.gate.ReleaseTicketCheckpoint(taperTicket)
		}
		if in.isRemote && actualFailReason != "" {
			c.mu.Lock()
			if rp := c.remoteProgress[remoteMemberKey{swarmID: in.swarmID, memberName: in.normMem}]; rp != nil {
				rp.snap.EligibilityStale = true
				rp.snap.IneligibleReason = nonEmpty(rp.snap.IneligibleReason, actualFailReason)
				if actualMismatched {
					rp.snap.MixedChain = true
				}
				if remoteRes.Usage != nil {
					merged := clampMonotonicTokenUsage(*remoteRes.Usage, rp.usage)
					rp.usage = merged
					rp.hasUsage = hasAnyTokenUsage(merged)
					rp.usageUpdatedAt = commitNow
					uCopy := merged
					rp.snap.Usage = &uCopy
				}
				rp.version++
			}
			c.mu.Unlock()
			taperRPCErr = fmt.Errorf("remote taper reconciliation required: %s", actualFailReason)
		}
		return false, "", nil, false
	}

	modelCalls := in.modelCalls
	preSwitchCtx := in.ctxTokens
	if !in.isRemote {
		preSwitchUsage, hasPreSwitchUsage := c.snapshotMonotonicUsageOffLock(ctx, in.convID, ss)
		if !in.verifierOnly {
			c.mu.Lock()
			if st := c.trials[key]; st != nil {
				if hasPreSwitchUsage {
					delta := accountUsageDeltaLocked(st, preSwitchUsage, prevEnum, prevRawLabel, prevRequested, st.IsRemote)
					c.observeSwitchCacheLocked(st, preSwitchUsage, delta)
					if preCtx := sessionContextTokens(&preSwitchUsage); preCtx > 0 {
						preSwitchCtx = preCtx
					}
				}
				st.CurrentEnum = in.target.Enum
				st.CurrentLabel = in.target.Label
				st.CurrentRequested = in.target.Alias
				st.FinalModel = in.target.Enum
				modelCalls = max(st.TaskUsage.ModelCalls, st.TotalModelCalls)
			}
			c.mu.Unlock()
		}

		var latestUsage *lsclient.TokenUsage
		if hasPreSwitchUsage {
			latestUsage = &preSwitchUsage
		} else {
			latestUsage = ss.Usage
		}
		compactNow, ckptModel := localCompactNow, localCkptModel
		if canCompactLocal && sessionContextTokens(latestUsage) != sessionContextTokens(ss.Usage) {
			compactNow, ckptModel = c.resolveMidTaskSwitchCompact(
				ctx, key, in.snapGen, in.cat, in.cpGroup, in.tgtGroup, prevRawLabel, prevEnum, prevRequested, in.target, latestUsage, in.modelsSnap,
			)
		}
		if compactNow && el != nil && el.gate != nil {
			armAllowed := true
			if EffectiveContextElasticMode(compactPol).CanMutate() || compactPol.ElasticArm != "" {
				effArm := EffectiveContextElasticArm(compactPol, in.swarmID, in.canonTask)
				armAllowed, _ = CheckArmAllows(effArm, contextelastic.ActionCompact, true)
			}
			if !armAllowed ||
				!el.gate.ReserveTicketCheckpoint(taperTicket, in.swarmID, in.canonTask, in.snapGen, fmt.Sprintf("sw_s%d", in.switchesInGen+1)) {
				compactNow, ckptModel = false, ""
			}
		}

		// The usage and checkpoint lookups above can outlive the lease.
		c.mgr.refreshChildEligibilitySnapshot(ls)
		if !stillEligible() || !modelAllowedForMember(in.target.Enum, in.target.Label, in.target.Alias) {
			return false, "", nil, false
		}
		if compactNow && strings.TrimSpace(ckptModel) != "" && !modelAllowedForMember(ckptModel, "", ckptModel) {
			if el != nil && el.gate != nil {
				el.gate.ReleaseTicketCheckpoint(taperTicket)
			}
			compactNow, ckptModel = false, ""
		}

		msgID := fmt.Sprintf("nectere-taper-%s-%s-g%d-s%d-%s", in.swarmID, sanitizeName(in.canonTask), in.snapGen, newTaperSwitches, sanitizeName(in.target.Enum))
		var contPrompt string
		if in.verifierOnly {
			contPrompt = fmt.Sprintf(
				"[Dynamic Model Transition: %s -> %s (%s)]\nContinue reviewing task %q (gen %d) from the exact step where you left off without redoing finished work.\nSubmit your witness review via `nex_witness_review`.",
				prevLabel, in.target.Label, in.target.Enum, in.canonTask, in.snapGen,
			)
		} else {
			contPrompt = fmt.Sprintf(
				"[Dynamic Model Transition: %s -> %s (%s)]\nContinue executing your leased task %q (gen %d) from the exact step where you left off without redoing finished work.\nSubmit your completed deliverable via `nex_work_report(swarm_id=%q, task_name=%q, content=\"...\", summary=\"...\", park=true)`.",
				prevLabel, in.target.Label, in.target.Enum, in.canonTask, in.snapGen, in.swarmID, in.canonTask,
			)
		}
		contPrompt += guidePrompt
		sCtx, sCancel := context.WithTimeout(ctx, c.actionRPCTimeout)
		sendErr := c.mgr.ls.SendUserCascadeMessage(sCtx, lsclient.SendMessageParams{
			CascadeID:       in.convID,
			Prompt:          contPrompt,
			PlanModel:       in.target.Enum,
			CheckpointModel: ckptModel,
			Compact:         compactNow,
			ClientMessageID: msgID,
		})
		sCancel()
		if sendErr == nil {
			taperSuccess = true
		} else {
			taperRPCErr = sendErr
		}
		if sendErr == nil && compactNow {
			commitCompactNow = true
			if c.mgr.contextCompact != nil && !in.verifierOnly {
				c.mgr.contextCompact.recordPiggybackCompact(in.swarmID, in.canonTask, in.snapGen, sessionContextTokens(latestUsage))
			}
		}
		if sendErr != nil && !lsclient.IsRateLimitErr(sendErr) && (compactNow || ckptModel != "") &&
			ctx.Err() == nil && c.mgr.contextCompact != nil && c.mgr.contextCompact.safeIdle(ctx, in.convID) &&
			stillEligible() && modelAllowedForMember(in.target.Enum, in.target.Label, in.target.Alias) {
			// The switch is already committed. A rejected checkpoint must
			// not leave an idle worker stranded on the new model.
			fCtx, cancel := context.WithTimeout(ctx, c.actionRPCTimeout)
			sendErr = c.mgr.ls.SendUserCascadeMessage(fCtx, lsclient.SendMessageParams{
				CascadeID: in.convID, Prompt: contPrompt, PlanModel: in.target.Enum, ClientMessageID: msgID + "-fallback",
			})
			cancel()
			if sendErr == nil {
				taperSuccess = true
				taperRPCErr = nil
			} else {
				taperRPCErr = sendErr
			}
		}
		if sendErr != nil && lsclient.IsRateLimitErr(sendErr) {
			c.mgr.handleMemberRateLimit(in.swarmID, in.normMem, in.target.Enum)
		}
	} else {
		taperSuccess = true
		commitCompactNow = remoteCompactNow
		if remoteCompactNow && c.mgr.contextCompact != nil && !in.verifierOnly {
			c.mgr.contextCompact.recordPiggybackCompact(in.swarmID, in.canonTask, in.snapGen, sessionContextTokens(ss.Usage))
		}
	}

	postNow := c.nowUTC()
	c.mgr.touchMemberActivityAtomic(in.swarmID, in.normMem, in.convID, postNow)
	c.mgr.touchSubtreeActivity(in.swarmID, postNow)
	overheadMs := time.Since(interruptStart).Milliseconds()
	if in.isRemote && remoteRes.InterruptOverheadMs > 0 {
		overheadMs = remoteRes.InterruptOverheadMs
	}
	stepCount := in.stepCount
	if in.isRemote && remoteRes.StepCount > stepCount {
		stepCount = remoteRes.StepCount
	}

	c.mu.Lock()
	if in.isRemote {
		if rp := c.remoteProgress[remoteMemberKey{swarmID: in.swarmID, memberName: in.normMem}]; rp != nil {
			rp.snap.CurrentModelEnum = in.target.Enum
			if remoteRes.Usage != nil {
				merged := clampMonotonicTokenUsage(*remoteRes.Usage, rp.usage)
				rp.usage = merged
				rp.hasUsage = hasAnyTokenUsage(merged)
				rp.usageUpdatedAt = postNow
				uCopy := merged
				rp.snap.Usage = &uCopy
			}
			rp.version++
		}
	}
	if in.verifierOnly {
		if c.verifierSwitches == nil {
			c.verifierSwitches = make(map[string]int)
		}
		c.verifierSwitches[verifierSwitchKey(in.swarmID, in.canonTask, in.normMem, in.snapGen)]++
	} else if st := c.trials[key]; st != nil {
		if in.isRemote && remoteRes.Usage != nil {
			delta := accountUsageDeltaLocked(st, *remoteRes.Usage, in.curEnum, in.curLabel, in.curRequested, true)
			c.observeSwitchCacheLocked(st, *remoteRes.Usage, delta)
			if preCtx := sessionContextTokens(remoteRes.Usage); preCtx > 0 {
				preSwitchCtx = preCtx
			}
			modelCalls = max(st.TaskUsage.ModelCalls, st.TotalModelCalls)
		}
		if in.isRemote {
			st.CurrentEnum = in.target.Enum
			st.CurrentLabel = in.target.Label
			st.CurrentRequested = in.target.Alias
			st.FinalModel = in.target.Enum
		}
		st.LastSwitchAt = postNow
		st.InterruptOverheadMs += overheadMs
		st.SwitchesThisGen++
		if in.action == routing.ActionEscalate {
			st.EscalationCount++
		}
		for i := range st.TaperDecisionIDs {
			if st.TaperDecisionIDs[i].DecisionID == in.decisionID {
				st.TaperDecisionIDs[i].Actuated = true
			}
		}
		fromModel := nonEmpty(prevEnum, prevLabel)
		st.Switches = append(st.Switches, decisions.TaperSwitchEvent{
			At:                  postNow,
			Action:              in.action,
			FromModel:           fromModel,
			ToModel:             in.target.Enum,
			Reason:              in.target.Note,
			DecisionID:          in.decisionID,
			Confidence:          in.conf,
			EstimatedBustUSD:    in.breakEven.CacheBustUSD,
			EstimatedSavingsUSD: in.breakEven.ExpectedSavingsUSD,
			InterruptOverheadMs: overheadMs,
			ContextTokens:       preSwitchCtx,
			CacheBustTokens:     in.breakEven.CacheBustTokens,
			ModelCalls:          modelCalls,
			CanceledCalls:       canceledCalls,
			StepCount:           stepCount,
			CacheColdBefore:     in.cacheColdBefore || commitCompactNow,
			DeferredForPlanner:  in.deferredForPlanner,
			IsSingleJump:        in.isSingleJump,
		})
		if !(in.cacheColdBefore || commitCompactNow) && preSwitchCtx > 0 && fromModel != "" && in.target.Enum != "" && !strings.EqualFold(fromModel, in.target.Enum) {
			st.HasPendingCacheObservation = true
			st.LastSwitchIndex = len(st.Switches) - 1
			st.LastSwitchAccountedCalls = st.LastAccountedUsage.ModelCalls
			st.LastSwitchPreContextTokens = preSwitchCtx
		} else {
			st.HasPendingCacheObservation = false
		}
	}
	c.mu.Unlock()

	return true, in.action, nil, false
}
