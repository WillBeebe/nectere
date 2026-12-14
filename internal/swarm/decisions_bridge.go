package swarm

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/internal/decisions"
)

const (
	// DecisionAdvisoryAction is the BoardEntry.Action tag emitted for async decision advisories.
	DecisionAdvisoryAction = "decision_advisory"
	// DecisionAdvisoryAuthor is the BoardEntry.Author recorded for async decision advisories.
	DecisionAdvisoryAuthor = "decisions"

	maxConcurrentDecisionAdvisories = 16
)

// RemoteDecisionEvaluator delegates a bounded PromptSpec evaluation to a remote
// Comlink peer advertising the "decisions_api" capability (or an explicit peer).
type RemoteDecisionEvaluator interface {
	EvaluateRemoteDecision(ctx context.Context, peer string, spec decisions.PromptSpec, meta decisions.ShadowMeta) (decisions.SyncDecisionResult, string, error)
}

// CostTierDecision captures the synchronous fail-open result of EvaluateCostTier.
// When Applied is false, CostTier preserves NormalizeCostTier(in.CurrentTier).
type CostTierDecision struct {
	Result          decisions.SyncDecisionResult `json:"result,omitempty"`
	CostTier        string                       `json:"cost_tier,omitempty"`
	Source          string                       `json:"source"`
	Peer            string                       `json:"peer,omitempty"`
	DecisionID      string                       `json:"decision_id,omitempty"`
	UsedModel       string                       `json:"used_model,omitempty"`
	Error           string                       `json:"error,omitempty"`
	Confidence      float64                      `json:"confidence,omitempty"`
	LatencyMs       int64                        `json:"latency_ms,omitempty"`
	Complexity      int                          `json:"complexity,omitempty"`
	NeedsEscalation bool                         `json:"needs_escalation,omitempty"`
	HasEscalation   bool                         `json:"has_escalation,omitempty"`
	HasComplexity   bool                         `json:"has_complexity,omitempty"`
	Applied         bool                         `json:"applied"`
}

// DecisionEvalRequest specifies an explicit Beyond Decisions evaluation backing nex_decision_eval.
// Callers may provide a pre-built Spec or supply typed Questions with plain-text Input.
type DecisionEvalRequest struct {
	Spec       *decisions.PromptSpec         `json:"spec,omitempty"`
	Questions  map[string]decisions.Question `json:"questions,omitempty"`
	Meta       decisions.ShadowMeta          `json:"meta,omitempty"`
	Hook       string                        `json:"hook,omitempty"`
	PrimaryQID string                        `json:"primary_question_id,omitempty"`
	Input      string                        `json:"input,omitempty"`
	Model      string                        `json:"model,omitempty"`
	SwarmID    string                        `json:"swarm_id,omitempty"`
	TaskName   string                        `json:"task_name,omitempty"`
	Peer       string                        `json:"peer,omitempty"`
	Timeout    time.Duration                 `json:"timeout,omitempty"`
	TimeoutMs  int64                         `json:"timeout_ms,omitempty"`
	LocalOnly  bool                          `json:"local_only,omitempty"`
}

// DecisionEvalResult returns the fail-open outcome of Manager.EvaluateDecision.
type DecisionEvalResult struct {
	Result         decisions.SyncDecisionResult `json:"result,omitempty"`
	Source         string                       `json:"source"`
	Peer           string                       `json:"peer,omitempty"`
	Hook           string                       `json:"hook,omitempty"`
	PrimaryQID     string                       `json:"primary_question_id,omitempty"`
	PredictedLabel string                       `json:"predicted_label,omitempty"`
	DecisionID     string                       `json:"decision_id,omitempty"`
	UsedModel      string                       `json:"used_model,omitempty"`
	Error          string                       `json:"error,omitempty"`
	Confidence     float64                      `json:"confidence,omitempty"`
	LatencyMs      int64                        `json:"latency_ms,omitempty"`
	OK             bool                         `json:"ok"`
	Blocked        bool                         `json:"blocked,omitempty"`
}

type managerDecisionsState struct {
	mu          sync.RWMutex
	runner      *decisions.ShadowRunner
	remote      RemoteDecisionEvaluator
	advisorySem chan struct{}
}

var (
	managerDecisionsMu sync.RWMutex
	managerDecisions   = make(map[weak.Pointer[Manager]]*managerDecisionsState)
)

func cleanupManagerDecisions(wp weak.Pointer[Manager]) {
	managerDecisionsMu.Lock()
	delete(managerDecisions, wp)
	managerDecisionsMu.Unlock()
}

func (m *Manager) getOrCreateDecisionsState() *managerDecisionsState {
	wp := weak.Make(m)
	managerDecisionsMu.RLock()
	st := managerDecisions[wp]
	managerDecisionsMu.RUnlock()
	if st != nil {
		return st
	}
	managerDecisionsMu.Lock()
	st = managerDecisions[wp]
	existed := st != nil
	if !existed {
		st = &managerDecisionsState{
			advisorySem: make(chan struct{}, maxConcurrentDecisionAdvisories),
		}
		managerDecisions[wp] = st
	}
	managerDecisionsMu.Unlock()
	if !existed {
		runtime.AddCleanup(m, cleanupManagerDecisions, wp)
	}
	return st
}

func (m *Manager) snapshotDecisions() (*decisions.ShadowRunner, RemoteDecisionEvaluator, chan struct{}) {
	if m == nil {
		return nil, nil, nil
	}
	defer runtime.KeepAlive(m)
	wp := weak.Make(m)
	managerDecisionsMu.RLock()
	st := managerDecisions[wp]
	managerDecisionsMu.RUnlock()
	if st == nil {
		return nil, nil, nil
	}
	st.mu.RLock()
	runner := st.runner
	remote := st.remote
	sem := st.advisorySem
	st.mu.RUnlock()
	return runner, remote, sem
}

// SetDecisionsRunner attaches (or clears when r == nil) the local ShadowRunner on m.
func (m *Manager) SetDecisionsRunner(r *decisions.ShadowRunner) {
	if m == nil {
		return
	}
	defer runtime.KeepAlive(m)
	if r == nil {
		wp := weak.Make(m)
		managerDecisionsMu.RLock()
		st := managerDecisions[wp]
		managerDecisionsMu.RUnlock()
		if st == nil {
			return
		}
		st.mu.Lock()
		st.runner = nil
		st.mu.Unlock()
		return
	}
	st := m.getOrCreateDecisionsState()
	st.mu.Lock()
	st.runner = r
	st.mu.Unlock()
}

// DecisionsRunner returns the local ShadowRunner currently attached to m, or nil.
func (m *Manager) DecisionsRunner() *decisions.ShadowRunner {
	runner, _, _ := m.snapshotDecisions()
	return runner
}

// SetRemoteDecisionEvaluator attaches (or clears when eval == nil) the cross-host
// decisions_api fallback evaluator on m.
func (m *Manager) SetRemoteDecisionEvaluator(eval RemoteDecisionEvaluator) {
	if m == nil {
		return
	}
	defer runtime.KeepAlive(m)
	if eval == nil {
		wp := weak.Make(m)
		managerDecisionsMu.RLock()
		st := managerDecisions[wp]
		managerDecisionsMu.RUnlock()
		if st == nil {
			return
		}
		st.mu.Lock()
		st.remote = nil
		st.mu.Unlock()
		return
	}
	st := m.getOrCreateDecisionsState()
	st.mu.Lock()
	st.remote = eval
	st.mu.Unlock()
}

// RemoteDecisionEvaluator returns the remote decisions_api evaluator attached to m, or nil.
func (m *Manager) RemoteDecisionEvaluator() RemoteDecisionEvaluator {
	_, remote, _ := m.snapshotDecisions()
	return remote
}

// EvaluateCostTier runs a bounded synchronous HookCostRouter classification (default
// CostRouterTimeout 1500ms), preferring the local fast ShadowRunner and falling back
// to a remote decisions_api peer on error or unavailability. Always fails open and
// preserves NormalizeCostTier(in.CurrentTier) when Applied is false.
func (m *Manager) EvaluateCostTier(ctx context.Context, swarmID string, in decisions.CostRouterInput) CostTierDecision {
	baseline := NormalizeCostTier(in.CurrentTier)
	runner, remote, _ := m.snapshotDecisions()
	if runner == nil && remote == nil {
		return CostTierDecision{
			CostTier: baseline,
			Source:   "fail_open",
			Error:    decisions.ErrDecisionsUnavailable.Error(),
		}
	}

	spec := decisions.BuildCostRouterPrompt(in)
	meta := decisions.ShadowMeta{
		SwarmID:       strings.TrimSpace(swarmID),
		TaskName:      strings.TrimSpace(in.TaskName),
		BaselineLabel: baseline,
	}
	if runner != nil && !runner.IsHookActive(decisions.HookCostRouter) {
		runner.SubmitPrompt(spec, meta)
		return CostTierDecision{
			CostTier: baseline,
			Source:   "shadow_only",
		}
	}

	timeout := decisions.DefaultCostRouterTimeout
	if runner != nil {
		timeout = runner.CostRouterTimeout()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	res, source, usedPeer, err := m.evalLocalThenRemote(callCtx, "", false, true, spec, meta)
	if err != nil || source == "fail_open" || source == "shadow_only" {
		return CostTierDecision{
			Result:     res,
			CostTier:   baseline,
			Source:     source,
			Peer:       usedPeer,
			DecisionID: res.DecisionID,
			UsedModel:  res.UsedModel,
			Error:      errString(err),
			LatencyMs:  res.LatencyMs,
		}
	}

	rawTier, conf, ok := res.ChoiceAnswer("cost_tier")
	tier := NormalizeCostTier(rawTier)
	if !ok || !isCanonicalCostTier(tier) {
		return CostTierDecision{
			Result:     res,
			CostTier:   baseline,
			Source:     "fail_open",
			Peer:       usedPeer,
			DecisionID: res.DecisionID,
			UsedModel:  res.UsedModel,
			Error:      fmt.Sprintf("decisions: invalid cost_tier choice %q", rawTier),
			LatencyMs:  res.LatencyMs,
		}
	}

	needsEsc, _, _, hasEsc := res.NoulAnswer("needs_escalation")
	_, complexity, _, hasComplexity := res.ScoreAnswer("complexity")
	return CostTierDecision{
		Result:          res,
		CostTier:        tier,
		Source:          source,
		Peer:            usedPeer,
		DecisionID:      res.DecisionID,
		UsedModel:       res.UsedModel,
		Confidence:      conf,
		LatencyMs:       res.LatencyMs,
		Complexity:      complexity,
		NeedsEscalation: needsEsc,
		HasEscalation:   hasEsc,
		HasComplexity:   hasComplexity,
		Applied:         true,
	}
}

// TriggerDAGReflexAsync dispatches a bounded async HookDAGReflex evaluation for swarmID.
// When the predicted action is actionable (non-empty and not "none"), meets
// DAGReflexMinConf, and does not explicitly answer should_mutate=false, it posts
// a structured [decision:dag_reflex] advisory mentioning and scheduling a wake
// for @coordinator. Returns true if the async evaluation launched.
func (m *Manager) TriggerDAGReflexAsync(swarmID string, in decisions.DAGReflexInput) bool {
	sid := strings.TrimSpace(swarmID)
	if m == nil || sid == "" || m.closing.Load() {
		return false
	}
	runner, remote, sem := m.snapshotDecisions()
	if runner == nil && remote == nil {
		return false
	}

	spec := decisions.BuildDAGReflexPrompt(in)
	taskName := strings.TrimSpace(in.NodeID)
	meta := decisions.ShadowMeta{
		SwarmID:  sid,
		TaskName: taskName,
		RunID:    strings.TrimSpace(in.RunID),
		NodeID:   taskName,
	}
	if runner != nil && !runner.IsHookActive(decisions.HookDAGReflex) {
		runner.SubmitPrompt(spec, meta)
		return false
	}
	if !tryAcquireSem(sem) {
		return false
	}
	minConf := decisions.DefaultDAGReflexMinConf
	if runner != nil {
		minConf = runner.DAGReflexMinConf()
	}

	started := m.launchAsync(func() {
		defer releaseSem(sem)
		ctx, cancel := m.newAdvisoryContext(decisions.DefaultAdvisoryTimeout)
		defer cancel()

		res, source, usedPeer, err := m.evalLocalThenRemote(ctx, "", false, false, spec, meta)
		if err != nil || res.Blocked || source == "fail_open" || source == "shadow_only" {
			return
		}
		action, conf, ok := res.ChoiceAnswer("action")
		action = strings.TrimSpace(action)
		if !ok || action == "" || strings.EqualFold(action, "none") || conf < minConf {
			return
		}
		shouldMutate, mutateProb, _, hasMutate := res.NoulAnswer("should_mutate")
		if hasMutate && !shouldMutate {
			return
		}

		metaMap := map[string]string{
			"hook":       decisions.HookDAGReflex,
			"action":     action,
			"confidence": strconv.FormatFloat(conf, 'f', 3, 64),
			"source":     source,
		}
		var b strings.Builder
		fmt.Fprintf(&b, "@%s [decision:%s] action=%s conf=%.2f", RoleCoordinator, decisions.HookDAGReflex, action, conf)
		if taskName != "" {
			fmt.Fprintf(&b, " task=%s", sanitizeName(taskName))
		}
		if nodeName := strings.TrimSpace(in.NodeName); nodeName != "" && nodeName != taskName {
			fmt.Fprintf(&b, " node=%s", decisions.RedactAndCompact(nodeName, 96))
		}
		if trig := strings.TrimSpace(in.TriggerEvent); trig != "" {
			trigClean := decisions.RedactAndCompact(trig, 64)
			metaMap["trigger"] = trigClean
			fmt.Fprintf(&b, " trigger=%s", trigClean)
		}
		if hasMutate {
			metaMap["should_mutate"] = strconv.FormatBool(shouldMutate)
			fmt.Fprintf(&b, " should_mutate=%t(p=%.2f)", shouldMutate, mutateProb)
		}
		if _, urgency, _, hasUrgency := res.ScoreAnswer("edit_urgency"); hasUrgency {
			metaMap["edit_urgency"] = strconv.Itoa(urgency)
			fmt.Fprintf(&b, " urgency=%d/3", urgency)
		}
		appendDecisionSourceMeta(&b, metaMap, source, usedPeer, res)

		m.postDecisionAdvisory(sid, taskName, decisions.HookDAGReflex, action, b.String(), metaMap, false)
	})
	if !started {
		releaseSem(sem)
		return false
	}
	return true
}

// TriggerDissentTriageAsync dispatches a bounded async HookDissentTriage evaluation for swarmID.
// When the predicted triage_action meets DissentRejectMinConf, it posts a structured
// [decision:dissent_triage] advisory mentioning and scheduling a wake for @coordinator
// (marked urgent for reject_or_abort). Returns true if the async evaluation launched.
func (m *Manager) TriggerDissentTriageAsync(swarmID string, in decisions.DissentTriageInput) bool {
	sid := strings.TrimSpace(swarmID)
	if m == nil || sid == "" || m.closing.Load() {
		return false
	}
	runner, remote, sem := m.snapshotDecisions()
	if runner == nil && remote == nil {
		return false
	}

	if strings.TrimSpace(in.SwarmID) == "" {
		in.SwarmID = sid
	}
	spec := decisions.BuildDissentTriagePrompt(in)
	taskName := strings.TrimSpace(in.TaskName)
	meta := decisions.ShadowMeta{
		SwarmID:       sid,
		TaskName:      taskName,
		BaselineLabel: strings.TrimSpace(in.DissentPolicy),
	}
	if runner != nil && !runner.IsHookActive(decisions.HookDissentTriage) {
		runner.SubmitPrompt(spec, meta)
		return false
	}
	if !tryAcquireSem(sem) {
		return false
	}
	minConf := decisions.DefaultDissentRejectMinConf
	if runner != nil {
		minConf = runner.DissentRejectMinConf()
	}

	started := m.launchAsync(func() {
		defer releaseSem(sem)
		ctx, cancel := m.newAdvisoryContext(decisions.DefaultAdvisoryTimeout)
		defer cancel()

		res, source, usedPeer, err := m.evalLocalThenRemote(ctx, "", false, false, spec, meta)
		if err != nil || res.Blocked || source == "fail_open" || source == "shadow_only" {
			return
		}
		action, conf, ok := res.ChoiceAnswer("triage_action")
		action = strings.TrimSpace(action)
		if !ok || action == "" || conf < minConf {
			return
		}

		metaMap := map[string]string{
			"hook":       decisions.HookDissentTriage,
			"action":     action,
			"confidence": strconv.FormatFloat(conf, 'f', 3, 64),
			"source":     source,
		}
		var b strings.Builder
		fmt.Fprintf(&b, "@%s [decision:%s] action=%s conf=%.2f", RoleCoordinator, decisions.HookDissentTriage, action, conf)
		if taskName != "" {
			fmt.Fprintf(&b, " task=%s", sanitizeName(taskName))
		}
		if in.Generation > 0 {
			genStr := strconv.FormatUint(in.Generation, 10)
			metaMap["generation"] = genStr
			fmt.Fprintf(&b, " gen=%s", genStr)
		}
		if witness := strings.TrimSpace(in.Witness); witness != "" {
			wClean := normalizeMemberName(witness)
			metaMap["witness"] = wClean
			fmt.Fprintf(&b, " witness=%s", wClean)
		}
		if blocking, blockProb, _, hasBlocking := res.NoulAnswer("is_blocking_defect"); hasBlocking {
			metaMap["is_blocking_defect"] = strconv.FormatBool(blocking)
			fmt.Fprintf(&b, " blocking=%t(p=%.2f)", blocking, blockProb)
		}
		if _, severity, _, hasSeverity := res.ScoreAnswer("severity"); hasSeverity {
			metaMap["severity"] = strconv.Itoa(severity)
			fmt.Fprintf(&b, " severity=%d/3", severity)
		}
		appendDecisionSourceMeta(&b, metaMap, source, usedPeer, res)

		urgent := strings.EqualFold(action, "reject_or_abort")
		m.postDecisionAdvisory(sid, taskName, decisions.HookDissentTriage, action, b.String(), metaMap, urgent)
	})
	if !started {
		releaseSem(sem)
		return false
	}
	return true
}

// EvaluateDecision executes an explicit bounded Beyond Decisions request backing
// nex_decision_eval. Requests run local-first with remote decisions_api peer fallback
// (or directly against req.Peer when explicitly set). Input validation errors return
// a non-nil error; transport unavailability, blocks, and timeouts fail open with
// OK=false, Source="fail_open", and err=nil.
func (m *Manager) EvaluateDecision(ctx context.Context, req DecisionEvalRequest) (DecisionEvalResult, error) {
	spec, err := buildDecisionEvalSpec(req)
	if err != nil {
		return DecisionEvalResult{
			Source: "fail_open",
			Hook:   strings.TrimSpace(req.Hook),
			Error:  err.Error(),
		}, err
	}
	if m == nil {
		return DecisionEvalResult{
			Source:     "fail_open",
			Hook:       spec.Hook,
			PrimaryQID: spec.PrimaryQuestionID,
			Error:      decisions.ErrDecisionsUnavailable.Error(),
		}, nil
	}

	meta := req.Meta
	if strings.TrimSpace(meta.SwarmID) == "" {
		meta.SwarmID = strings.TrimSpace(req.SwarmID)
	}
	if strings.TrimSpace(meta.TaskName) == "" {
		meta.TaskName = strings.TrimSpace(req.TaskName)
	}

	timeout := req.Timeout
	if timeout <= 0 && req.TimeoutMs > 0 {
		timeout = time.Duration(req.TimeoutMs) * time.Millisecond
	}
	if timeout <= 0 {
		timeout = decisions.DefaultCallTimeout
	}
	if ctx == nil {
		ctx = context.Background()
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	res, source, usedPeer, evalErr := m.evalLocalThenRemote(callCtx, strings.TrimSpace(req.Peer), req.LocalOnly, false, spec, meta)
	out := DecisionEvalResult{
		Result:     res,
		Source:     source,
		Peer:       usedPeer,
		Hook:       spec.Hook,
		PrimaryQID: spec.PrimaryQuestionID,
		DecisionID: res.DecisionID,
		UsedModel:  res.UsedModel,
		LatencyMs:  res.LatencyMs,
		Blocked:    res.Blocked,
	}
	if evalErr != nil || res.Blocked || source == "fail_open" {
		out.Source = "fail_open"
		out.Error = errString(evalErr)
		return out, nil
	}

	label, conf := extractPrimaryPrediction(spec.PrimaryQuestionID, res)
	out.PredictedLabel = label
	out.Confidence = conf
	out.OK = true
	return out, nil
}

func (m *Manager) evalLocalThenRemote(
	ctx context.Context,
	peer string,
	localOnly bool,
	requireFastLocal bool,
	spec decisions.PromptSpec,
	meta decisions.ShadowMeta,
) (decisions.SyncDecisionResult, string, string, error) {
	runner, remote, _ := m.snapshotDecisions()
	if peer != "" {
		if localOnly {
			return decisions.SyncDecisionResult{}, "fail_open", "", errors.New("decisions: local_only conflicts with explicit peer")
		}
		if remote == nil {
			return decisions.SyncDecisionResult{}, "fail_open", "", decisions.ErrDecisionsUnavailable
		}
		remRes, usedPeer, remErr := remote.EvaluateRemoteDecision(ctx, peer, spec, meta)
		if usedPeer == "" {
			usedPeer = peer
		}
		if remErr != nil {
			return remRes, "fail_open", usedPeer, remErr
		}
		if remRes.Blocked {
			return remRes, "fail_open", usedPeer, fmt.Errorf("decisions: prompt blocked (%s)", remRes.Observation.BlockReason)
		}
		return remRes, "remote:" + usedPeer, usedPeer, nil
	}

	var (
		localRes   decisions.SyncDecisionResult
		localErr   error
		triedLocal bool
	)
	if runner != nil && (!requireFastLocal || runner.IsFastTransport()) {
		triedLocal = true
		var localSrc string
		localRes, localSrc, localErr = runner.EvaluateWithFallback(ctx, spec, meta)
		if localErr == nil && !localRes.Blocked {
			return localRes, localSrc, "", nil
		}
		if localErr == nil && localRes.Blocked {
			localErr = fmt.Errorf("decisions: prompt blocked (%s)", localRes.Observation.BlockReason)
		}
	}

	if !localOnly && remote != nil && ctx.Err() == nil {
		remRes, usedPeer, remErr := remote.EvaluateRemoteDecision(ctx, "", spec, meta)
		if remErr == nil && !remRes.Blocked {
			src := "remote"
			if usedPeer != "" {
				src = "remote:" + usedPeer
			}
			return remRes, src, usedPeer, nil
		}
		if remErr == nil && remRes.Blocked {
			remErr = fmt.Errorf("decisions: prompt blocked (%s)", remRes.Observation.BlockReason)
		}
		if localErr != nil {
			return localRes, "fail_open", usedPeer, fmt.Errorf("local: %v; remote: %w", localErr, remErr)
		}
		return remRes, "fail_open", usedPeer, remErr
	}

	if triedLocal {
		return localRes, "fail_open", "", localErr
	}
	if runner != nil && requireFastLocal && !runner.IsFastTransport() {
		runner.SubmitPrompt(spec, meta)
		return decisions.SyncDecisionResult{}, "shadow_only", "", decisions.ErrDecisionsUnavailable
	}
	return decisions.SyncDecisionResult{}, "fail_open", "", decisions.ErrDecisionsUnavailable
}

func (m *Manager) newAdvisoryContext(timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = decisions.DefaultAdvisoryTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	if m != nil && m.flushStop != nil {
		stopCh := m.flushStop
		go func() {
			select {
			case <-stopCh:
				cancel()
			case <-ctx.Done():
			}
		}()
	}
	return ctx, cancel
}

func (m *Manager) postDecisionAdvisory(swarmID, taskName, hook, action, text string, meta map[string]string, urgent bool) {
	if m == nil || m.closing.Load() {
		return
	}
	ls, err := m.getLive(swarmID)
	if err != nil || ls == nil {
		return
	}
	ls.mu.Lock()
	if ls.aggregate.Status() != SwarmStatusActive {
		ls.mu.Unlock()
		return
	}
	now := m.nowForLineage().UTC()
	entry, err := m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   DecisionAdvisoryAction,
		Author:   DecisionAdvisoryAuthor,
		Mentions: []string{RoleCoordinator},
		TaskName: sanitizeName(taskName),
		Intent:   BoardIntentFYI,
		Text:     text,
		Meta:     meta,
	})
	if err != nil {
		ls.mu.Unlock()
		return
	}
	var wakeCoord *wakeRequest
	if coord := ls.aggregate.Member(RoleCoordinator); coord != nil && coord.State != MemberStateKilled && coord.ConversationID != "" {
		wakeCoord = &wakeRequest{
			swarmID:      ls.swarmID,
			memberName:   RoleCoordinator,
			convID:       coord.ConversationID,
			modelEnum:    coord.ModelEnum,
			seq:          entry.Seq,
			reason:       fmt.Sprintf("[decision:%s] %s on %s", hook, action, sanitizeName(taskName)),
			actionPrompt: text,
			urgent:       urgent,
		}
	}
	ls.aggregate.Touch(now)
	ls.dirtySet.MarkMeta()
	m.scheduleDirtyFlushLocked(ls)
	boardSeq := ls.aggregate.BoardSeq()
	sid := ls.swarmID
	ls.mu.Unlock()

	m.scheduleActiveConvsSync()
	if wakeCoord != nil && m.waker != nil {
		m.waker.ScheduleEvent(*wakeCoord)
	}
	m.notifyChange(sid, boardSeq)
}

func buildDecisionEvalSpec(req DecisionEvalRequest) (decisions.PromptSpec, error) {
	if req.Spec != nil {
		spec := *req.Spec
		if len(spec.Request.Questions) == 0 {
			return decisions.PromptSpec{}, errors.New("decisions: spec must include at least one question")
		}
		if len(spec.Request.Questions) > decisions.MaxQuestions {
			return decisions.PromptSpec{}, fmt.Errorf("decisions: question count %d exceeds max %d", len(spec.Request.Questions), decisions.MaxQuestions)
		}
		if len(spec.Request.Input) == 0 {
			return decisions.PromptSpec{}, errors.New("decisions: spec must include input content")
		}
		if strings.TrimSpace(spec.Hook) == "" {
			spec.Hook = "custom"
		}
		if strings.TrimSpace(spec.Request.Model) == "" {
			spec.Request.Model = decisions.DefaultModel
		}
		if strings.TrimSpace(spec.PrimaryQuestionID) == "" {
			keys := slices.Sorted(maps.Keys(spec.Request.Questions))
			spec.PrimaryQuestionID = keys[0]
		}
		return spec, nil
	}

	if len(req.Questions) == 0 {
		return decisions.PromptSpec{}, errors.New("decisions: questions or spec is required")
	}
	if len(req.Questions) > decisions.MaxQuestions {
		return decisions.PromptSpec{}, fmt.Errorf("decisions: question count %d exceeds max %d", len(req.Questions), decisions.MaxQuestions)
	}
	compactInput := decisions.RedactAndCompact(req.Input, decisions.DefaultCompactInputBytes)
	if compactInput == "" {
		return decisions.PromptSpec{}, errors.New("decisions: input text is required")
	}

	questions := make(map[string]decisions.Question, len(req.Questions))
	order := make([]string, 0, len(req.Questions))
	for _, rawKey := range slices.Sorted(maps.Keys(req.Questions)) {
		qid := decisions.SanitizeQuestionID(rawKey)
		if _, exists := questions[qid]; !exists {
			order = append(order, qid)
		}
		questions[qid] = req.Questions[rawKey]
	}

	primaryQID := strings.TrimSpace(req.PrimaryQID)
	if primaryQID != "" {
		primaryQID = decisions.SanitizeQuestionID(primaryQID)
	}
	if _, exists := questions[primaryQID]; !exists {
		primaryQID = order[0]
	}

	hook := strings.TrimSpace(req.Hook)
	if hook == "" {
		hook = "custom"
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = decisions.DefaultModel
	}

	return decisions.PromptSpec{
		Hook:              hook,
		PrimaryQuestionID: primaryQID,
		Request: decisions.CreateDecisionRequest{
			Model:         model,
			Input:         []decisions.Content{decisions.NewTextContent(compactInput)},
			Questions:     questions,
			QuestionOrder: order,
		},
	}, nil
}

func extractPrimaryPrediction(primaryQID string, res decisions.SyncDecisionResult) (string, float64) {
	if res.Observation.PredictedLabel != "" {
		return res.Observation.PredictedLabel, res.Observation.Confidence
	}
	if choice, conf, ok := res.ChoiceAnswer(primaryQID); ok {
		return choice, conf
	}
	if val, _, conf, ok := res.NoulAnswer(primaryQID); ok {
		return strconv.FormatBool(val), conf
	}
	if _, level, conf, ok := res.ScoreAnswer(primaryQID); ok {
		return strconv.Itoa(level), conf
	}
	return "", 0
}

func appendDecisionSourceMeta(b *strings.Builder, meta map[string]string, source, peer string, res decisions.SyncDecisionResult) {
	fmt.Fprintf(b, " source=%s", source)
	if peer != "" {
		meta["peer"] = peer
		fmt.Fprintf(b, " peer=%.16s", peer)
	}
	if res.UsedModel != "" {
		meta["model"] = res.UsedModel
		fmt.Fprintf(b, " model=%s", res.UsedModel)
	}
	if res.DecisionID != "" {
		meta["decision_id"] = res.DecisionID
		fmt.Fprintf(b, " decision_id=%s", res.DecisionID)
	}
}

func isCanonicalCostTier(tier string) bool {
	switch tier {
	case CostTierTrivial, CostTierStandard, CostTierComplex, CostTierCritical:
		return true
	default:
		return false
	}
}

func tryAcquireSem(sem chan struct{}) bool {
	if sem == nil {
		return true
	}
	select {
	case sem <- struct{}{}:
		return true
	default:
		return false
	}
}

func releaseSem(sem chan struct{}) {
	if sem == nil {
		return
	}
	select {
	case <-sem:
	default:
	}
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
