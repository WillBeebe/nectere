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

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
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
	runner               *decisions.ShadowRunner
	isolatedRunner       *decisions.ShadowRunner
	isolatedJev          *jevHookState
	remote               RemoteDecisionEvaluator
	advisorySem          chan struct{}
	swarmSourceOverrides map[string]string
	swarmDetectedSources map[string]string
	telemetry            *decisionsTelemetryStore

	mu           sync.RWMutex
	advisoryWG   sync.WaitGroup
	dissentTrial DissentTriageTrialConfig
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
	defer runtime.KeepAlive(m)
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
			advisorySem:          make(chan struct{}, maxConcurrentDecisionAdvisories),
			swarmSourceOverrides: make(map[string]string),
			swarmDetectedSources: make(map[string]string),
			telemetry:            newDecisionsTelemetryStore(),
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

// EvaluateCostTier runs a bounded HookCostRouter classification. Resident
// inference never falls through to the legacy transport or a remote peer.
// When Applied is false the original normalized tier is preserved.
func (m *Manager) EvaluateCostTier(ctx context.Context, swarmID string, in decisions.CostRouterInput) CostTierDecision {
	return m.evaluateCostTier(ctx, swarmID, in, nil)
}

func (m *Manager) evaluateCostTier(ctx context.Context, swarmID string, in decisions.CostRouterInput, task *taskCostEvaluation) CostTierDecision {
	baseline := NormalizeCostTier(in.CurrentTier)
	unavailable := CostTierDecision{CostTier: baseline, Source: "fail_open", Error: decisions.ErrDecisionsUnavailable.Error()}
	if m == nil {
		return unavailable
	}
	sid := strings.TrimSpace(swarmID)
	taskName := strings.TrimSpace(in.TaskName)
	trafficSrc := m.resolveDecisionTrafficSource(DecisionTrafficContext{SwarmID: sid, TaskName: taskName})
	isolated := isNonLiveDecisionSource(trafficSrc)
	mode := decisions.CogitamusCostMode()
	if task != nil {
		mode = task.localMode
	}
	var runner *decisions.ShadowRunner
	var remote RemoteDecisionEvaluator
	var hooks *jevHookState
	if isolated {
		runner, hooks = m.snapshotIsolatedDecisions()
	} else {
		runner, remote, _ = m.snapshotDecisions()
		hooks = m.jevState.Load()
		if mode != "" && runner == nil && hooks != nil {
			runner = hooks.runner
		}
	}

	// A shared hook can submit a richer shadow prompt after validation.
	// Keep standalone callers and independent observers on their own queues.
	shared := task != nil && hooks != nil && hooks.runner == runner
	shadowOnly, slow := false, false
	if runner != nil {
		shadowOnly = !runner.IsHookActive(decisions.HookCostRouter)
		if !shadowOnly && !isolated {
			open, _, _ := runner.CostRouterAccuracyGate(ctx)
			shadowOnly = !open
		}
		slow = mode == "" && !shadowOnly && !runner.IsFastTransport() && !(isolated && runner.HasFallbackDecider())
	}
	shadowOnly = shadowOnly || (slow && remote == nil)
	if mode == "" && shared && shadowOnly {
		return CostTierDecision{CostTier: baseline, Source: "shadow_only"}
	}
	m.recordDecisionEligible(trafficSrc, decisions.HookCostRouter, 1)
	if isolated {
		m.recordDecisionIsolated(trafficSrc, decisions.HookCostRouter, 1)
		if runner == nil {
			if task != nil {
				task.source = trafficSrc // the skipped attempt already counted toward isolation
			}
			return CostTierDecision{CostTier: baseline, Source: "isolated:" + trafficSrc, Error: fmt.Sprintf("decisions: isolated %s traffic", trafficSrc)}
		}
	}
	if mode == "" && runner == nil && remote == nil {
		return unavailable
	}

	meta := decisions.ShadowMeta{SwarmID: sid, TaskName: taskName, BaselineLabel: baseline}
	if shared {
		meta.RunID, meta.NodeID = sid, taskName
	}
	if mode == "" && shadowOnly {
		spec := decisions.BuildCostRouterPrompt(in)
		m.submitDecisionShadow(runner, trafficSrc, spec, meta)
		dec := CostTierDecision{CostTier: baseline, Source: "shadow_only"}
		if slow {
			dec.Error = decisions.ErrDecisionsUnavailable.Error()
		}
		return dec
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

	if mode != "" {
		const hook = decisions.HookCostRouter
		m.recordDecisionEvaluationCalls(trafficSrc, hook, 1)
		res, err := decisions.EvaluateCogitamusCost(callCtx, runner, in, meta)
		// Weak evidence can be observed but cannot raise a tier.
		shadowOnly = shadowOnly || mode == "shadow" || res.Observation.Confidence < cogitamus.CostMinConfidence
		m.recordDecisionSubmitted(trafficSrc, hook, shadowOnly)
		if err != nil {
			unavailable.Error = err.Error()
			return unavailable
		}
		if task != nil {
			task.baseline = baseline
			if shared {
				task.runner, task.source, task.decisionID = runner, trafficSrc, res.DecisionID
			}
		}
		if shadowOnly {
			return CostTierDecision{CostTier: baseline, Source: "shadow_only", Result: res,
				DecisionID: res.DecisionID, UsedModel: res.UsedModel, LatencyMs: res.LatencyMs,
				Confidence: res.Observation.Confidence}
		}
		return m.buildAppliedCostTierDecision(trafficSrc, baseline, res, "cogitamus", "")
	}

	spec := decisions.BuildCostRouterPrompt(in)
	var res decisions.SyncDecisionResult
	var source, usedPeer string
	var err error
	m.recordDecisionSubmitted(trafficSrc, decisions.HookCostRouter, false)
	if isolated {
		m.recordDecisionEvaluationCalls(trafficSrc, spec.Hook, 1)
		res, source, err = runner.EvaluateWithFallback(callCtx, spec, meta)
		if err == nil && res.Blocked {
			err = fmt.Errorf("decisions: prompt blocked (%s)", res.Observation.BlockReason)
		}
	} else {
		if slow {
			runner = nil // use the remote evaluator without blocking on a slow local transport
		}
		res, source, usedPeer, err = m.evalWithRunners(callCtx, "", false, runner, remote, spec, meta)
	}
	if err != nil || res.Blocked || source == "fail_open" {
		return CostTierDecision{
			Result:     res,
			CostTier:   baseline,
			Source:     "fail_open",
			Peer:       usedPeer,
			DecisionID: res.DecisionID,
			UsedModel:  res.UsedModel,
			Error:      errString(err),
			LatencyMs:  res.LatencyMs,
		}
	}
	if shared && (source == "decisions" || strings.HasPrefix(source, "fallback:")) {
		task.runner = runner
		task.source = trafficSrc
		task.decisionID = res.DecisionID
		task.baseline = baseline
	}
	return m.buildAppliedCostTierDecision(trafficSrc, baseline, res, source, usedPeer)
}

func (m *Manager) buildAppliedCostTierDecision(
	trafficSrc, baseline string,
	res decisions.SyncDecisionResult,
	source, usedPeer string,
) CostTierDecision {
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

	m.recordDecisionApplied(trafficSrc, decisions.HookCostRouter, false)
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
	taskName := strings.TrimSpace(in.NodeID)
	trafficSrc := m.resolveDecisionTrafficSource(DecisionTrafficContext{
		SwarmID:     sid,
		RunID:       strings.TrimSpace(in.RunID),
		GoalPurpose: strings.TrimSpace(in.SwarmGoal),
		TaskName:    taskName,
		TaskCount:   in.TotalNodes,
	})
	m.recordDecisionEligible(trafficSrc, decisions.HookDAGReflex, 1)

	spec := decisions.BuildDAGReflexPrompt(in)
	meta := decisions.ShadowMeta{
		SwarmID:  sid,
		TaskName: taskName,
		RunID:    strings.TrimSpace(in.RunID),
		NodeID:   taskName,
	}

	if isNonLiveDecisionSource(trafficSrc) {
		m.recordDecisionIsolated(trafficSrc, decisions.HookDAGReflex, 1)
		if isoRunner, _ := m.snapshotIsolatedDecisions(); isoRunner != nil {
			m.submitDecisionShadow(isoRunner, trafficSrc, spec, meta)
		}
		return false
	}

	runner, remote, sem := m.snapshotDecisions()
	if runner == nil && remote == nil {
		return false
	}

	if runner != nil && !runner.IsHookActive(decisions.HookDAGReflex) {
		m.submitDecisionShadow(runner, trafficSrc, spec, meta)
		return false
	}
	if !tryAcquireSem(sem) {
		return false
	}
	minConf := resolveDAGReflexMinConf(runner)
	st := m.getOrCreateDecisionsState()
	st.advisoryWG.Add(1)

	started := m.launchAsync(func() {
		defer st.advisoryWG.Done()
		defer releaseSem(sem)
		ctx, cancel := m.newAdvisoryContext(decisions.DefaultAdvisoryTimeout)
		defer cancel()

		m.recordDecisionSubmitted(trafficSrc, decisions.HookDAGReflex, false)
		res, source, usedPeer, err := m.evalLocalThenRemote(ctx, "", false, spec, meta)
		if err != nil || res.Blocked || source == "fail_open" || source == "shadow_only" {
			return
		}
		action, conf, ok := res.ChoiceAnswer("action")
		action = strings.TrimSpace(action)
		if !ok || action == "" || strings.EqualFold(action, "none") || conf < minConf {
			m.recordDecisionNoticeSuppressed(trafficSrc, decisions.HookDAGReflex, dissentAdvisorySuppressNonActionable, false)
			return
		}
		shouldMutate, mutateProb, _, hasMutate := res.NoulAnswer("should_mutate")
		if hasMutate && !shouldMutate {
			return
		}

		metaMap := map[string]string{
			"hook":           decisions.HookDAGReflex,
			"action":         action,
			"confidence":     strconv.FormatFloat(conf, 'f', 3, 64),
			"source":         source,
			"traffic_source": trafficSrc,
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

		if m.postDecisionAdvisory(sid, taskName, decisions.HookDAGReflex, action, b.String(), metaMap, false) {
			m.recordDecisionApplied(trafficSrc, decisions.HookDAGReflex, true)
		}
	})
	if !started {
		st.advisoryWG.Done()
		releaseSem(sem)
		return false
	}
	return true
}

// TriggerDissentTriageAsync dispatches a bounded async HookDissentTriage evaluation for swarmID.
// When active and the predicted triage_action passes dissent advisory gating (suppressing
// routine "rework" consistently with jev_hooks and requiring DissentRejectMinConf), it posts
// a structured [decision:dissent_triage] advisory mentioning and scheduling a wake for
// @coordinator (marked urgent for reject_or_abort). Returns true if an active advisory
// evaluation launched.
func (m *Manager) TriggerDissentTriageAsync(swarmID string, in decisions.DissentTriageInput) bool {
	sid := strings.TrimSpace(swarmID)
	if m == nil || sid == "" || m.closing.Load() {
		return false
	}
	if strings.TrimSpace(in.SwarmID) == "" {
		in.SwarmID = sid
	}
	taskName := strings.TrimSpace(in.TaskName)
	trafficSrc := m.resolveDecisionTrafficSource(DecisionTrafficContext{
		SwarmID:  sid,
		TaskName: taskName,
	})
	m.recordDecisionEligible(trafficSrc, decisions.HookDissentTriage, 1)

	spec := decisions.BuildDissentTriagePrompt(in)
	meta := decisions.ShadowMeta{
		SwarmID:       sid,
		TaskName:      taskName,
		BaselineLabel: strings.TrimSpace(in.DissentPolicy),
	}

	if isNonLiveDecisionSource(trafficSrc) {
		m.recordDecisionIsolated(trafficSrc, decisions.HookDissentTriage, 1)
		if isoRunner, _ := m.snapshotIsolatedDecisions(); isoRunner != nil {
			m.submitDecisionShadow(isoRunner, trafficSrc, spec, meta)
		}
		return false
	}

	runner, remote, sem := m.snapshotDecisions()
	mode, shadowFromTrial := m.resolveDissentTriageMode(runner, remote)
	switch mode {
	case dissentModeDisabled:
		return false
	case dissentModeShadowOnly:
		if runner != nil {
			m.submitDecisionShadow(runner, trafficSrc, spec, meta)
			m.recordDecisionNoticeSuppressed(trafficSrc, decisions.HookDissentTriage, dissentAdvisorySuppressNonActionable, shadowFromTrial)
			return false
		}
		// Remote-only shadow-only mode: evaluate remotely for shadow telemetry without
		// posting any coordinator board notice.
		if !tryAcquireSem(sem) {
			return false
		}
		st := m.getOrCreateDecisionsState()
		st.advisoryWG.Add(1)
		started := m.launchAsync(func() {
			defer st.advisoryWG.Done()
			defer releaseSem(sem)
			ctx, cancel := m.newAdvisoryContext(decisions.DefaultAdvisoryTimeout)
			defer cancel()

			m.recordDecisionSubmitted(trafficSrc, decisions.HookDissentTriage, true)
			_, _, _, _ = m.evalLocalThenRemote(ctx, "", false, spec, meta)
			m.recordDecisionNoticeSuppressed(trafficSrc, decisions.HookDissentTriage, dissentAdvisorySuppressNonActionable, shadowFromTrial)
		})
		if !started {
			st.advisoryWG.Done()
			releaseSem(sem)
		}
		return false
	}

	if !tryAcquireSem(sem) {
		return false
	}
	minConf := resolveDissentRejectMinConf(runner)
	trialCfg := m.DissentTriageTrialConfig()
	st := m.getOrCreateDecisionsState()
	st.advisoryWG.Add(1)

	started := m.launchAsync(func() {
		defer st.advisoryWG.Done()
		defer releaseSem(sem)
		ctx, cancel := m.newAdvisoryContext(decisions.DefaultAdvisoryTimeout)
		defer cancel()

		m.recordDecisionSubmitted(trafficSrc, decisions.HookDissentTriage, false)
		res, source, usedPeer, err := m.evalLocalThenRemote(ctx, "", false, spec, meta)
		if err != nil || res.Blocked || source == "fail_open" || source == "shadow_only" {
			return
		}
		action, conf, ok := res.ChoiceAnswer("triage_action")
		if !ok {
			m.recordDecisionNoticeSuppressed(trafficSrc, decisions.HookDissentTriage, dissentAdvisorySuppressNonActionable, false)
			return
		}
		normAction, advDec := classifyDissentAdvisoryAction(action, conf, minConf, trialCfg)
		if advDec != dissentAdvisoryAllow {
			m.recordDecisionNoticeSuppressed(trafficSrc, decisions.HookDissentTriage, advDec, false)
			return
		}

		metaMap := map[string]string{
			"hook":           decisions.HookDissentTriage,
			"action":         normAction,
			"confidence":     strconv.FormatFloat(conf, 'f', 3, 64),
			"source":         source,
			"traffic_source": trafficSrc,
		}
		var b strings.Builder
		fmt.Fprintf(&b, "@%s [decision:%s] action=%s conf=%.2f", RoleCoordinator, decisions.HookDissentTriage, normAction, conf)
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

		urgent := normAction == "reject_or_abort"
		if m.postDecisionAdvisory(sid, taskName, decisions.HookDissentTriage, normAction, b.String(), metaMap, urgent) {
			m.recordDecisionApplied(trafficSrc, decisions.HookDissentTriage, true)
		}
	})
	if !started {
		st.advisoryWG.Done()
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
	trafficSrc := m.resolveDecisionTrafficSource(DecisionTrafficContext{
		SwarmID:    meta.SwarmID,
		RunID:      meta.RunID,
		DecisionID: meta.DecisionID,
		TaskName:   meta.TaskName,
	})
	m.recordDecisionEligible(trafficSrc, spec.Hook, 1)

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

	peer := strings.TrimSpace(req.Peer)
	if isNonLiveDecisionSource(trafficSrc) {
		m.recordDecisionIsolated(trafficSrc, spec.Hook, 1)
		isoRunner := m.IsolatedDecisionsRunner()
		if isoRunner == nil || peer != "" {
			return DecisionEvalResult{
				Source:     "isolated:" + trafficSrc,
				Hook:       spec.Hook,
				PrimaryQID: spec.PrimaryQuestionID,
				Error:      fmt.Sprintf("decisions: isolated %s traffic", trafficSrc),
			}, nil
		}
		m.recordDecisionSubmitted(trafficSrc, spec.Hook, false)
		m.recordDecisionEvaluationCalls(trafficSrc, spec.Hook, 1)
		res, source, evalErr := isoRunner.EvaluateWithFallback(callCtx, spec, meta)
		out := DecisionEvalResult{
			Result:     res,
			Source:     source,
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
			if out.Error == "" && res.Blocked {
				out.Error = fmt.Sprintf("decisions: prompt blocked (%s)", res.Observation.BlockReason)
			}
			return out, nil
		}
		label, conf := extractPrimaryPrediction(spec.PrimaryQuestionID, res)
		out.PredictedLabel = label
		out.Confidence = conf
		out.OK = true
		m.recordDecisionApplied(trafficSrc, spec.Hook, false)
		return out, nil
	}

	runner, remote, _ := m.snapshotDecisions()
	willAttempt := (peer != "" && !req.LocalOnly && remote != nil) ||
		(peer == "" && (runner != nil || (!req.LocalOnly && remote != nil)))
	res, source, usedPeer, evalErr := m.evalLocalThenRemote(callCtx, peer, req.LocalOnly, spec, meta)
	if willAttempt {
		m.recordDecisionSubmitted(trafficSrc, spec.Hook, false)
	}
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
	m.recordDecisionApplied(trafficSrc, spec.Hook, false)
	return out, nil
}

func (m *Manager) evalLocalThenRemote(
	ctx context.Context,
	peer string,
	localOnly bool,
	spec decisions.PromptSpec,
	meta decisions.ShadowMeta,
) (decisions.SyncDecisionResult, string, string, error) {
	runner, remote, _ := m.snapshotDecisions()
	return m.evalWithRunners(ctx, peer, localOnly, runner, remote, spec, meta)
}

// Keep the runner snapshot stable when correlating a local observation.
func (m *Manager) evalWithRunners(
	ctx context.Context,
	peer string,
	localOnly bool,
	runner *decisions.ShadowRunner,
	remote RemoteDecisionEvaluator,
	spec decisions.PromptSpec,
	meta decisions.ShadowMeta,
) (decisions.SyncDecisionResult, string, string, error) {
	if peer != "" {
		if localOnly {
			return decisions.SyncDecisionResult{}, "fail_open", "", errors.New("decisions: local_only conflicts with explicit peer")
		}
		if remote == nil {
			return decisions.SyncDecisionResult{}, "fail_open", "", decisions.ErrDecisionsUnavailable
		}
		m.recordDecisionEvaluationCalls(DecisionTrafficSourceLive, spec.Hook, 1)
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

	var localRes decisions.SyncDecisionResult
	var localErr error
	if runner != nil {
		var localSrc string
		m.recordDecisionEvaluationCalls(DecisionTrafficSourceLive, spec.Hook, 1)
		localRes, localSrc, localErr = runner.EvaluateWithFallback(ctx, spec, meta)
		if localErr == nil && !localRes.Blocked {
			return localRes, localSrc, "", nil
		}
		if localErr == nil && localRes.Blocked {
			localErr = fmt.Errorf("decisions: prompt blocked (%s)", localRes.Observation.BlockReason)
		}
	}

	if !localOnly && remote != nil && ctx.Err() == nil {
		m.recordDecisionEvaluationCalls(DecisionTrafficSourceLive, spec.Hook, 1)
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

	if runner != nil {
		return localRes, "fail_open", "", localErr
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

func (m *Manager) postDecisionAdvisory(swarmID, taskName, hook, action, text string, meta map[string]string, urgent bool) bool {
	if m == nil || m.closing.Load() {
		return false
	}
	ls, err := m.getLive(swarmID)
	if err != nil || ls == nil {
		return false
	}
	ls.mu.Lock()
	if ls.aggregate.Status() != SwarmStatusActive {
		ls.mu.Unlock()
		return false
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
		return false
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
	return true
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
	res, err := DecideCanonicalCostTier(DecideCanonicalCostTierInput{
		Tier: faritext.Exact(tier),
	})
	return err == nil && res.Verdict == "yes"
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
