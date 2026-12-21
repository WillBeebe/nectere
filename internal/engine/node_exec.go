package engine

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/coordinator"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (m *Manager) tryResolveGates(runID string, plan *schema.ValidatedPlan, ledger *nexumledger.RunLedger) bool {
	resolvedAny := false
	for _, g := range plan.Pipeline.Gates {
		if m.tryResolveGate(runID, g, ledger) {
			resolvedAny = true
		}
	}
	return resolvedAny
}

func (m *Manager) tryResolveGate(runID string, g schema.GateSpec, ledger *nexumledger.RunLedger) bool {
	m.mu.Lock()
	st := m.runs[runID]
	gs := st.Gates[g.ID]
	if gs == nil || gs.Status != "pending" {
		m.mu.Unlock()
		return false
	}
	allDone := true
	anyFailed := false
	voterOutputs := make(map[string]string, len(g.Voters))
	for _, vID := range g.Voters {
		vn := st.Nodes[vID]
		if vn == nil || vn.Status == NodeStatusPending || vn.Status == NodeStatusRunning {
			allDone = false
			break
		}
		if vn.Status != NodeStatusCompleted {
			anyFailed = true
		}
		voterOutputs[vID] = vn.Output
	}
	m.mu.Unlock()

	if !allDone {
		return false
	}
	if anyFailed {
		m.mu.Lock()
		gs.Status = "failed"
		gs.Error = "one or more voter nodes did not complete"
		m.persistLocked(st)
		m.mu.Unlock()
		return true
	}

	votes := make([]nexumledger.AccordVote, 0, len(g.Voters))
	for _, vID := range g.Voters {
		opt, vetoOpt, err := extractAccordVote(voterOutputs[vID], g.Options)
		if err != nil {
			m.mu.Lock()
			gs.Status = "failed"
			gs.Error = fmt.Sprintf("voter %s: %v", vID, err)
			m.persistLocked(st)
			m.mu.Unlock()
			return true
		}
		votes = append(votes, nexumledger.AccordVote{
			VoterNodeID: vID,
			OptionID:    opt,
			VetoOption:  vetoOpt,
			Rationale:   fmt.Sprintf("voter %s output vote=%s", vID, opt),
		})
	}

	res, err := ledger.ResolveAccordGate(g, votes)
	m.mu.Lock()
	if err != nil {
		gs.Status = "failed"
		gs.Error = err.Error()
	} else {
		gs.Status = "resolved"
		gs.Phase = string(res.Phase)
		gs.WinningOption = res.WinningOptionID
		gs.AccordID = res.AccordID
		gs.OutcomeHash = res.OutcomeHash
		gs.Votes = votes
		gs.Resolution = res
		st.NexumPlanHead = ledger.PlanHead()
	}
	m.persistLocked(st)
	m.mu.Unlock()
	return true
}

func (m *Manager) runSingleNode(
	ctx context.Context,
	runID string,
	plan *schema.ValidatedPlan,
	node schema.NodeSpec,
	inputs map[string]string,
	wsURIs []string,
	ledger *nexumledger.RunLedger,
	sup *coordinator.Supervisor,
) error {
	// Gather cryptographically pinned upstream TaskHandoffV3s + render templates.
	m.mu.Lock()
	st := m.runs[runID]
	tmplCtx := m.buildTemplateContextLocked(st, inputs)
	ns := st.Nodes[node.ID]
	modelEnum := ns.ModelEnum
	modelLabel := ns.ModelLabel

	var pinnedDeps []nexumledger.PinnedDep
	var upstreamInputs []nex.NamedArtifact
	for _, dep := range node.DependsOn {
		up := st.Nodes[dep.Node]
		if node.LeaseWorker != "" && (up == nil || up.Finalized == nil) {
			err := fmt.Errorf("worker dependency %q has no finalized handoff", dep.Node)
			ns.Status, ns.Error = NodeStatusFailed, err.Error()
			now := time.Now().UTC()
			ns.FinishedAt = &now
			m.persistLocked(st)
			m.mu.Unlock()
			return err
		}
		if up != nil && up.Finalized != nil {
			verifiedArt, err := nexumledger.VerifyUpstreamInput(*up.Finalized, dep.Node, up.Output)
			if err != nil {
				ns.Status = NodeStatusFailed
				ns.Error = fmt.Sprintf("upstream Nexum handoff verification failed for %q: %v", dep.Node, err)
				now := time.Now().UTC()
				ns.FinishedAt = &now
				m.persistLocked(st)
				m.mu.Unlock()
				return err
			}
			upstreamInputs = append(upstreamInputs, verifiedArt)
			pinnedDeps = append(pinnedDeps, nexumledger.PinnedDep{
				Input:      dep.Node,
				TaskID:     up.Finalized.TaskID,
				ProtocolID: up.Finalized.ProtocolID,
				Head:       up.Finalized.Head,
				Slot:       up.Finalized.Slot,
				Digest:     up.Finalized.Digest,
				Outcome:    up.Finalized.Outcome,
			})
		}
	}
	var nexGateDeps []nex.TaskGateDependency
	for _, gd := range node.GateDependencies {
		nexGateDeps = append(nexGateDeps, nex.TaskGateDependency{
			GateID:        gd.Gate,
			RequiredPhase: nex.AccordPhase(gd.RequiredPhase),
			OptionID:      gd.Option,
		})
	}
	var sessionFromConvID string
	var sessionFromStep int32
	if node.SessionFrom != "" {
		if up := st.Nodes[node.SessionFrom]; up != nil {
			sessionFromConvID = up.ConversationID
			sessionFromStep = up.EndStepIndex
		}
	}
	m.mu.Unlock()

	renderedPrompt := schema.RenderTemplate(node.Prompt, tmplCtx)
	renderedGoal := schema.RenderTemplate(nonEmpty(node.Goal, node.Name), tmplCtx)
	renderedAcceptance := schema.RenderTemplate(nonEmpty(node.AcceptanceCriteria, "Satisfy prompt thoroughly"), tmplCtx)

	if node.LeaseWorker != "" {
		return m.runLeaseWorkerNode(ctx, runID, node, wsURIs, ledger, renderedGoal,
			schema.RenderTemplate(nonEmpty(node.AcceptanceCriteria, "Worker exits successfully within its grant"), tmplCtx),
			pinnedDeps, nexGateDeps, upstreamInputs)
	}

	isNexumSwarm := node.SwarmMode == schema.SwarmModeNexum
	if isNexumSwarm {
		renderedPrompt = nexumSwarmDirective(plan.Pipeline.Name, node, renderedGoal) + "\n\n" + renderedPrompt
	}

	maxAttempts := node.MaxRetries + 1
	if maxAttempts < 1 {
		maxAttempts = 1
	}

	var lastErr error
	for attemptIdx := 0; attemptIdx < maxAttempts; attemptIdx++ {
		if ctx.Err() != nil {
			lastErr = ctx.Err()
			break
		}
		if attemptIdx > 0 && (strings.TrimSpace(node.Model) != "" || strings.TrimSpace(modelEnum) != "") {
			prevEnum := modelEnum
			prevLabel := modelLabel
			reqModel := nonEmpty(node.Model, prevEnum)
			nextRes, note, resErr := m.resolveModelWithCascadeQuota(ctx, reqModel, m.roleForNode(node), m.quotaClassForNode(node), attemptIdx, prevEnum, prevLabel)
			if resErr != nil {
				if errors.Is(resErr, swarm.ErrStrictCrossFamilyExhausted) {
					lastErr = resErr
					break
				}
			} else if nextRes.Enum != "" && (nextRes.Enum != prevEnum || nextRes.Label != prevLabel) {
				modelEnum = nextRes.Enum
				modelLabel = nextRes.Label
				escNote := note
				if escNote == "" {
					escNote = fmt.Sprintf("retry attempt %d switched model %s -> %s", attemptIdx+1, nonEmpty(prevLabel, prevEnum), nonEmpty(modelLabel, modelEnum))
				}
				m.mu.Lock()
				ns := st.Nodes[node.ID]
				ns.ModelEnum = modelEnum
				ns.ModelLabel = modelLabel
				ns.ModelWarning = joinModelNotes(ns.ModelWarning, joinModelNotes(nextRes.Warning, escNote))
				prevConvID := ns.ConversationID
				st.UpdatedAt = time.Now().UTC()
				m.persistLocked(st)
				m.mu.Unlock()
				m.recordCoordinatorEvent(runID, coordinator.Event{
					NodeID:         node.ID,
					ConversationID: prevConvID,
					Kind:           "model_escalated",
					Summary:        escNote,
					Detail:         fmt.Sprintf("%s (%s) -> %s (%s)", prevLabel, prevEnum, modelLabel, modelEnum),
				})
			}
		}
		attempt, err := ledger.RegisterAndClaimTask(node.ID, renderedGoal, renderedAcceptance, pinnedDeps, nexGateDeps, uint64(attemptIdx))
		if err != nil {
			lastErr = err
			continue
		}
		releaseAttemptForRetry := func(reasonErr error) {
			if attemptIdx+1 < maxAttempts && reasonErr != nil {
				_, _ = ledger.CompleteAttempt(attempt, nex.TaskRejected, "", reasonErr.Error(), upstreamInputs)
			}
		}

		// Acquire or reuse conversation based on SessionMode.
		var convID string
		switch node.SessionMode {
		case schema.SessionModeContinue:
			if sessionFromConvID == "" {
				lastErr = fmt.Errorf("continue_session from %q has no conversation ID", node.SessionFrom)
				releaseAttemptForRetry(lastErr)
				continue
			}
			convID = sessionFromConvID
		case schema.SessionModeFork:
			if sessionFromConvID == "" {
				lastErr = fmt.Errorf("fork_session from %q has no conversation ID", node.SessionFrom)
				releaseAttemptForRetry(lastErr)
				continue
			}
			convID, err = m.ls.StartCascade(ctx, lsclient.StartCascadeParams{
				AgentName:      node.Agent,
				RequestedModel: modelEnum,
				WorkspaceURIs:  wsURIs,
				Tags:           []string{"nectere", "dag-run:" + runID, "dag-node:" + node.ID},
				ForkFromID:     sessionFromConvID,
				ForkStepIndex:  sessionFromStep,
				Title:          fmt.Sprintf("[Nectere Fork] %s / %s", plan.Pipeline.Name, node.Name),
			})
			if err != nil {
				m.recordRateLimitErr(err, modelEnum, modelLabel)
				lastErr = err
				releaseAttemptForRetry(lastErr)
				continue
			}
		default: // new_session
			convID, err = m.ls.StartCascade(ctx, lsclient.StartCascadeParams{
				AgentName:      node.Agent,
				RequestedModel: modelEnum,
				WorkspaceURIs:  wsURIs,
				Tags:           []string{"nectere", "dag-run:" + runID, "dag-node:" + node.ID},
				Title:          fmt.Sprintf("[Nectere] %s / %s", plan.Pipeline.Name, node.Name),
			})
			if err != nil {
				m.recordRateLimitErr(err, modelEnum, modelLabel)
				lastErr = err
				releaseAttemptForRetry(lastErr)
				continue
			}
		}

		m.mu.Lock()
		ns := st.Nodes[node.ID]
		ns.ConversationID = convID
		ns.Attempts = attemptIdx + 1
		ns.NexumTaskID = attempt.Task.ID()
		ns.NexumProtocolID = attempt.Lease.ProtocolID
		st.NexumPlanHead = ledger.PlanHead()
		st.UpdatedAt = time.Now().UTC()
		m.persistLocked(st)
		m.mu.Unlock()

		var waitSwarm func(context.Context, string) (string, error)
		if isNexumSwarm {
			waitSwarm = func(wctx context.Context, cid string) (string, error) {
				return m.waitForNexumSwarmSettled(wctx, runID, node.ID, cid)
			}
		}

		var execRes coordinator.NodeExecResult
		if isNexumSwarm && plan.Pipeline.Coordinator.IsEnabled() && !node.SkipGoalGate {
			// Run turn 1 with SkipGoalGate=true so Zero-HITL watchInteractions +
			// waitForNexumSwarmSettled execute without cold-booting dag-coordinator.
			// After settlement, deterministically verify all Nexum task/Accord proofs;
			// only invoke the LLM Goal-Gate judge on fallback!
			turn1Node := node
			turn1Node.SkipGoalGate = true
			execRes, err = sup.RunNodeToGoal(ctx, coordinator.NodeExecRequest{
				RunID:            runID,
				PipelineName:     plan.Pipeline.Name,
				Node:             turn1Node,
				NodeConvID:       convID,
				Prompt:           renderedPrompt,
				ModelEnum:        modelEnum,
				Goal:             renderedGoal,
				Acceptance:       renderedAcceptance,
				IsInitialSwarm:   false,
				WaitSwarmSettled: waitSwarm,
			})
			if err != nil {
				m.recordRateLimitErr(err, modelEnum, modelLabel)
			} else {
				fastOK, fastAssessment, fallbackReason := m.verifyNexumSwarmGoalGate(execRes.NexumSwarmID, node, execRes.Output)
				if fastOK {
					execRes.Outcome = nex.TaskAccepted
					execRes.Assessment = fastAssessment
					m.replaceProvisionalGoalGateEvent(runID, node.ID, coordinator.Event{
						Timestamp:      time.Now().UTC(),
						NodeID:         node.ID,
						ConversationID: convID,
						Kind:           "goal_gate_accept",
						Summary:        "Nexum cryptographic Goal-Gate fast-path ACCEPTED (bypassed LLM judge)",
						Detail:         fastAssessment,
					})
				} else {
					m.dropProvisionalGoalGateEvent(runID, node.ID)
					execRes, err = m.runNexumFallbackGoalGate(
						ctx, runID, plan, node, convID, modelEnum, wsURIs,
						renderedGoal, renderedAcceptance, fallbackReason, execRes, sup, waitSwarm,
					)
				}
			}
		} else {
			execRes, err = sup.RunNodeToGoal(ctx, coordinator.NodeExecRequest{
				RunID:            runID,
				PipelineName:     plan.Pipeline.Name,
				Node:             node,
				NodeConvID:       convID,
				Prompt:           renderedPrompt,
				ModelEnum:        modelEnum,
				Goal:             renderedGoal,
				Acceptance:       renderedAcceptance,
				IsInitialSwarm:   node.Swarm && !isNexumSwarm,
				WaitSwarmSettled: waitSwarm,
			})
			if err != nil {
				m.recordRateLimitErr(err, modelEnum, modelLabel)
			}
		}
		if err != nil {
			lastErr = err
			releaseAttemptForRetry(lastErr)
			continue
		}

		fin, err := ledger.CompleteAttempt(attempt, execRes.Outcome, execRes.Output, execRes.Assessment, upstreamInputs)
		if err != nil {
			lastErr = err
			continue
		}

		now := time.Now().UTC()
		m.mu.Lock()
		ns = st.Nodes[node.ID]
		ns.Status = NodeStatusCompleted
		ns.Outcome = string(fin.Outcome)
		ns.Output = execRes.Output
		ns.Assessment = execRes.Assessment
		ns.EndStepIndex = execRes.EndStepIndex
		ns.Turns = execRes.Turns
		ns.QuestionsAnswered = execRes.QuestionsAnswered
		ns.PermissionsSolved = execRes.PermissionsSolved
		if execRes.NexumSwarmID != "" {
			ns.NexumSwarmID = execRes.NexumSwarmID
		}
		ns.NexumHead = fin.Head
		ns.HandoffDigest = fin.Digest
		ns.Finalized = fin
		ns.FinishedAt = &now
		if ccid := sup.CoordinatorConversationID(); ccid != "" {
			st.CoordinatorConvID = ccid
		}
		st.UpdatedAt = now
		m.persistLocked(st)
		m.mu.Unlock()
		return nil
	}

	now := time.Now().UTC()
	m.mu.Lock()
	ns = st.Nodes[node.ID]
	if ctx.Err() != nil {
		ns.Status = NodeStatusCancelled
	} else {
		ns.Status = NodeStatusFailed
	}
	if lastErr != nil {
		ns.Error = lastErr.Error()
	}
	ns.FinishedAt = &now
	st.UpdatedAt = now
	m.persistLocked(st)
	m.mu.Unlock()
	return lastErr
}

func (m *Manager) rehydrateCompletedIntoLedger(ctx context.Context, runID string, plan *schema.ValidatedPlan, ledger *nexumledger.RunLedger) error {
	m.mu.Lock()
	st := m.runs[runID]
	completedNodes := make([]schema.NodeSpec, 0)
	for _, id := range plan.TopoOrder {
		if st.Nodes[id].Status == NodeStatusCompleted {
			completedNodes = append(completedNodes, plan.NodesByID[id])
		}
	}
	m.mu.Unlock()

	for _, node := range completedNodes {
		m.mu.Lock()
		ns := st.Nodes[node.ID]
		out := ns.Output
		original, grant := ns.WorkerReceipt, ns.WorkerGrantDigest
		observations := ns.Conspectus
		if original == nil {
			original = ns.Finalized
		}
		outcome := nex.TaskOutcome(ns.Outcome)
		if outcome == "" {
			outcome = nex.TaskAccepted
		}
		var pinned []nexumledger.PinnedDep
		var upstreamArts []nex.NamedArtifact
		for _, dep := range node.DependsOn {
			up := st.Nodes[dep.Node]
			if up != nil && up.Finalized != nil {
				if art, err := nexumledger.VerifyUpstreamInput(*up.Finalized, dep.Node, up.Output); err == nil {
					upstreamArts = append(upstreamArts, art)
					pinned = append(pinned, nexumledger.PinnedDep{
						Input:      dep.Node,
						TaskID:     up.Finalized.TaskID,
						ProtocolID: up.Finalized.ProtocolID,
						Head:       up.Finalized.Head,
						Slot:       up.Finalized.Slot,
						Digest:     up.Finalized.Digest,
						Outcome:    up.Finalized.Outcome,
					})
				}
			}
		}
		m.mu.Unlock()

		var fin *nexumledger.FinalizedNode
		var err error
		purpose, acceptance := nonEmpty(node.Goal, node.Name), nonEmpty(node.AcceptanceCriteria, "resumed checkpoint")
		if node.LeaseWorker != "" {
			spec, workspace, err := m.resolveWorker(node.LeaseWorker, st.WorkspaceURIs)
			if err != nil {
				return err
			}
			if spec.Digest(workspace) != grant {
				return fmt.Errorf("worker grant for checkpoint %q differs from its configured profile", node.ID)
			}
			if original == nil || original.NodeID != node.ID || original.Outcome != outcome || grant == "" {
				return fmt.Errorf("missing or inconsistent lease worker receipt for %q", node.ID)
			}
			if err := nexumledger.VerifyWorkerHandoff(*original, grant, out); err != nil {
				return fmt.Errorf("invalid worker receipt for %q: %w", node.ID, err)
			}
			if err := m.verifyObservedWorker(ctx, spec, original, observations); err != nil {
				return fmt.Errorf("invalid worker observation for %q: %w", node.ID, err)
			}
			// The historical handoff includes its original input and gate pins.
			// A fresh namespace imports that receipt; retrying an upstream node
			// in this run must never replace the inputs it actually consumed.
			receiptHash := sha256.Sum256(original.HandoffJSON)
			purpose = fmt.Sprintf("Import verified worker handoff %x for node %s", receiptHash, node.ID)
			attempt, err := ledger.RegisterAndClaimWorkerTask(node.ID, purpose, "Verify signed source receipt and artifact digest", nil, nil, 0, grant, 30*time.Second)
			if err != nil {
				return err
			}
			fin, err = ledger.CompleteWorkerAttempt(ctx, attempt, grant, outcome, out, purpose, nil)
			if err != nil {
				return err
			}
		} else {
			var attempt *nexumledger.ActiveAttempt
			var gateDeps []nex.TaskGateDependency
			for _, gd := range node.GateDependencies {
				m.tryResolveGate(runID, plan.GatesByID[gd.Gate], ledger)
				gateDeps = append(gateDeps, nex.TaskGateDependency{GateID: gd.Gate, RequiredPhase: nex.AccordPhase(gd.RequiredPhase), OptionID: gd.Option})
			}
			attempt, err = ledger.RegisterAndClaimTask(node.ID, purpose, acceptance, pinned, gateDeps, 0)
			if err != nil {
				continue
			}
			fin, err = ledger.CompleteAttempt(attempt, outcome, out, "rehydrated from checkpoint", upstreamArts)
			if err != nil {
				continue
			}
		}
		m.mu.Lock()
		if node.LeaseWorker != "" {
			ns.WorkerReceipt = original
		}
		ns.Finalized = fin
		ns.NexumTaskID = fin.TaskID
		ns.NexumProtocolID = fin.ProtocolID
		ns.NexumHead = fin.Head
		ns.HandoffDigest = fin.Digest
		m.checkpoint(st, m.forceLLMGoalGate)
		m.mu.Unlock()
	}
	return nil
}

func (m *Manager) buildTemplateContextLocked(st *RunState, inputs map[string]string) schema.NodeTemplateContext {
	ws := ""
	if len(st.WorkspaceURIs) > 0 {
		ws = st.WorkspaceURIs[0]
	}
	nodeCtx := make(map[string]schema.NodeOutputContext, len(st.Nodes))
	for id, n := range st.Nodes {
		nodeCtx[id] = schema.NodeOutputContext{
			Output:         n.Output,
			ConversationID: n.ConversationID,
			HandoffDigest:  n.HandoffDigest,
			Outcome:        n.Outcome,
		}
	}
	return schema.NodeTemplateContext{
		RunID:     st.RunID,
		Workspace: ws,
		Inputs:    inputs,
		Nodes:     nodeCtx,
	}
}

var (
	accordVotePresentRe = regexp.MustCompile(`(?i)^[ \t]*(?:\*\*)?ACCORD_VOTE(?:\*\*)?[ \t]*:`)
	accordVoteRe        = regexp.MustCompile(`(?i)^[ \t]*(?:\*\*)?ACCORD_VOTE(?:\*\*)?[ \t]*:[ \t]*([a-zA-Z0-9_-]+)[ \t]*$`)
	accordVetoPresentRe = regexp.MustCompile(`(?i)^[ \t]*(?:\*\*)?ACCORD_VETO(?:\*\*)?[ \t]*:`)
	accordVetoRe        = regexp.MustCompile(`(?i)^[ \t]*(?:\*\*)?ACCORD_VETO(?:\*\*)?[ \t]*:[ \t]*([a-zA-Z0-9_-]+)[ \t]*$`)
)

func parseAccordFieldLine(line, label string, presentRe, valueRe *regexp.Regexp, options []string, cur string) (string, error) {
	if !presentRe.MatchString(line) {
		return cur, nil
	}
	m := valueRe.FindStringSubmatch(line)
	if len(m) < 2 {
		return "", fmt.Errorf("malformed %s (allowed options: %v)", label, options)
	}
	cand := strings.TrimSpace(m[1])
	matched := ""
	for _, opt := range options {
		if strings.EqualFold(opt, cand) {
			matched = opt
			break
		}
	}
	if matched == "" {
		return "", fmt.Errorf("invalid %s %q (allowed options: %v)", label, m[1], options)
	}
	if cur != "" && cur != matched {
		return "", fmt.Errorf("conflicting %s %q and %q (allowed options: %v)", label, cur, matched, options)
	}
	return matched, nil
}

func extractAccordVote(output string, options []string) (vote string, veto string, err error) {
	for _, rawLine := range strings.Split(output, "\n") {
		line := strings.TrimRight(rawLine, "\r")
		if vote, err = parseAccordFieldLine(line, "ACCORD_VOTE", accordVotePresentRe, accordVoteRe, options, vote); err != nil {
			return "", "", err
		}
		if veto, err = parseAccordFieldLine(line, "ACCORD_VETO", accordVetoPresentRe, accordVetoRe, options, veto); err != nil {
			return "", "", err
		}
	}
	if vote == "" {
		// Fall back to VERDICT: PASS / NEEDS_REVISION when ACCORD_VOTE is omitted.
		up := strings.ToUpper(output)
		hasNeedsRevision := strings.Contains(up, "VERDICT: NEEDS_REVISION")
		hasPass := strings.Contains(up, "VERDICT: PASS")
		if hasNeedsRevision && hasPass {
			return "", "", fmt.Errorf("ambiguous VERDICT fallback (allowed options: %v)", options)
		}
		for _, opt := range options {
			lo := strings.ToLower(opt)
			if hasNeedsRevision && (strings.Contains(lo, "revis") || strings.Contains(lo, "reject")) {
				vote = opt
				break
			}
			if hasPass && (strings.Contains(lo, "approv") || strings.Contains(lo, "pass")) {
				vote = opt
				break
			}
		}
	}
	if vote == "" {
		return "", "", fmt.Errorf("missing ACCORD_VOTE (allowed options: %v)", options)
	}
	return vote, veto, nil
}
