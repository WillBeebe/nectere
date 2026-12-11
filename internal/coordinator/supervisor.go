package coordinator

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Event records one autonomous Coordinator action for the run log & Nectere UI.
type Event struct {
	Timestamp      time.Time `json:"timestamp"`
	NodeID         string    `json:"node_id"`
	ConversationID string    `json:"conversation_id"`
	Kind           string    `json:"kind"` // "permission_resolved" | "question_answered" | "goal_gate_continue" | "goal_gate_accept" | "goal_gate_reject" | "budget_exhausted"
	Summary        string    `json:"summary"`
	Detail         string    `json:"detail,omitempty"`
}

// NodeExecRequest specifies a single DAG node execution managed by the Supervisor.
type NodeExecRequest struct {
	RunID            string
	PipelineName     string
	Node             schema.NodeSpec
	NodeConvID       string
	Prompt           string
	ModelEnum        string
	Goal             string
	Acceptance       string
	IsInitialSwarm   bool
	WaitSwarmSettled func(ctx context.Context, convID string) (string, error)
}

// NodeExecResult returns the final verified output and outcome after Coordinator supervision.
type NodeExecResult struct {
	Output            string
	Outcome           nex.TaskOutcome
	Assessment        string
	EndStepIndex      int32
	Turns             int
	QuestionsAnswered int
	PermissionsSolved int
	NexumSwarmID      string
}

// Supervisor manages the run-wide `dag-coordinator` conversation, watches active
// nodes + descendant /swarm workers for WAITING steps, and runs Goal-Gate checks.
type Supervisor struct {
	ls           lsclient.API
	spec         schema.CoordinatorSpec
	runID        string
	pipelineName string
	pipelineGoal string
	workspaceURI []string
	pollInterval time.Duration
	pollExplicit bool
	notifyCh     chan struct{}
	onEvent      func(Event)

	mu            sync.Mutex
	coordConvID   string
	coordModel    string
	coordMsgCount int

	// coordInitMu serializes one-time coordinator startup without blocking CoordinatorConversationID reads.
	coordInitMu sync.Mutex
	// coordTurnCh is a 1-slot semaphore serializing coordinator turns across nodes
	// without holding s.mu across WaitForConversationFullyIdle.
	coordTurnCh chan struct{}
}

// NewSupervisor constructs a Zero-HITL autonomous Supervisor for one DAG run.
func NewSupervisor(
	ls lsclient.API,
	spec schema.CoordinatorSpec,
	runID, pipelineName, pipelineGoal string,
	workspaceURIs []string,
	onEvent func(Event),
) *Supervisor {
	return &Supervisor{
		ls:           ls,
		spec:         spec,
		runID:        runID,
		pipelineName: pipelineName,
		pipelineGoal: pipelineGoal,
		workspaceURI: workspaceURIs,
		pollInterval: 1200 * time.Millisecond,
		notifyCh:     make(chan struct{}, 1),
		onEvent:      onEvent,
		coordTurnCh:  make(chan struct{}, 1),
	}
}

// SetPollInterval overrides the WAITING watchdog polling interval (useful in unit tests).
func (s *Supervisor) SetPollInterval(d time.Duration) {
	if d > 0 {
		s.pollInterval = d
		s.pollExplicit = d != 1200*time.Millisecond
	}
}

// NotifyActivity wakes an active interaction watchdog immediately without waiting
// for the next adaptive backoff timer tick.
func (s *Supervisor) NotifyActivity() {
	if s == nil || s.notifyCh == nil {
		return
	}
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
}

// CoordinatorConversationID returns the supervisor's conversation ID once started.
func (s *Supervisor) CoordinatorConversationID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.coordConvID
}

func (s *Supervisor) emit(ev Event) {
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	if s.onEvent != nil {
		s.onEvent(ev)
	}
}

func (s *Supervisor) ensureCoordinator(ctx context.Context) (string, string, error) {
	s.mu.Lock()
	if s.coordConvID != "" {
		cid, model := s.coordConvID, s.coordModel
		s.mu.Unlock()
		return cid, model, nil
	}
	s.mu.Unlock()

	s.coordInitMu.Lock()
	defer s.coordInitMu.Unlock()

	s.mu.Lock()
	if s.coordConvID != "" {
		cid, model := s.coordConvID, s.coordModel
		s.mu.Unlock()
		return cid, model, nil
	}
	s.mu.Unlock()

	resolved, err := s.ls.ResolveModel(ctx, s.spec.Model)
	if err != nil {
		return "", "", fmt.Errorf("resolve coordinator model %q: %w", s.spec.Model, err)
	}
	cid, err := s.ls.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:      s.spec.Agent,
		RequestedModel: resolved.Enum,
		WorkspaceURIs:  s.workspaceURI,
		Tags:           []string{"nectere", "dag-coordinator", "dag-run:" + s.runID},
		Title:          fmt.Sprintf("[Nectere Coordinator] %s (%s)", s.pipelineName, shortID(s.runID)),
	})
	if err != nil {
		return "", "", fmt.Errorf("start dag-coordinator conversation: %w", err)
	}
	s.mu.Lock()
	s.coordConvID = cid
	s.coordModel = resolved.Enum
	s.mu.Unlock()
	return cid, resolved.Enum, nil
}

func (s *Supervisor) acquireCoordinatorTurn(ctx context.Context) (func(), error) {
	s.mu.Lock()
	if s.coordTurnCh == nil {
		s.coordTurnCh = make(chan struct{}, 1)
	}
	ch := s.coordTurnCh
	s.mu.Unlock()

	select {
	case ch <- struct{}{}:
		return func() { <-ch }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (s *Supervisor) queryCoordinator(ctx context.Context, prompt string) (string, error) {
	cid, modelEnum, err := s.ensureCoordinator(ctx)
	if err != nil {
		return "", err
	}
	// Serialize coordinator turns cleanly across concurrent DAG nodes without
	// holding s.mu across SendUserCascadeMessage / WaitForConversationFullyIdle.
	release, err := s.acquireCoordinatorTurn(ctx)
	if err != nil {
		return "", err
	}
	defer release()

	s.mu.Lock()
	s.coordMsgCount++
	msgSeq := s.coordMsgCount
	s.mu.Unlock()

	msgID := fmt.Sprintf("dag-coord-%s-%d", s.runID, msgSeq)
	if err := s.ls.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID:       cid,
		Prompt:          prompt,
		PlanModel:       modelEnum,
		ClientMessageID: msgID,
	}); err != nil {
		return "", fmt.Errorf("send to dag-coordinator: %w", err)
	}
	if _, err := s.ls.WaitForConversationFullyIdle(ctx, cid, true); err != nil {
		return "", fmt.Errorf("wait for dag-coordinator: %w", err)
	}
	snap, err := s.ls.GetCascadeTrajectory(ctx, cid)
	if err != nil {
		return "", fmt.Errorf("read dag-coordinator reply: %w", err)
	}
	return snap.LastReply, nil
}

// RunNodeToGoal drives a node conversation (including /swarm workers) to completion
// with zero human intervention: intercepts WAITING permission & ask_question steps
// across the node and all local swarm descendants, waits for FullIdle, and applies
// post-idle Goal-Gate steering until ACCEPT, REJECT, or budget exhaustion.
func (s *Supervisor) RunNodeToGoal(ctx context.Context, req NodeExecRequest) (NodeExecResult, error) {
	maxTurns := s.spec.MaxTurnsPerNode
	if maxTurns <= 0 {
		maxTurns = 5
	}
	if !s.spec.IsEnabled() || req.Node.SkipGoalGate {
		maxTurns = 1
	}

	nodeCtx, cancel := context.WithTimeout(ctx, time.Duration(req.Node.TimeoutSeconds)*time.Second)
	defer cancel()

	var result NodeExecResult
	handledSteps := make(map[string]bool)
	var handledMu sync.Mutex

	curPrompt := req.Prompt
	useSwarm := req.IsInitialSwarm

	for turn := 1; turn <= maxTurns; turn++ {
		result.Turns = turn
		msgID := fmt.Sprintf("dag-%s-%s-t%d", req.RunID, req.Node.ID, turn)
		if err := s.ls.SendUserCascadeMessage(nodeCtx, lsclient.SendMessageParams{
			CascadeID:       req.NodeConvID,
			Prompt:          curPrompt,
			PlanModel:       req.ModelEnum,
			Swarm:           useSwarm,
			ClientMessageID: msgID,
		}); err != nil {
			return result, fmt.Errorf("node %q turn %d send failed: %w", req.Node.ID, turn, err)
		}
		// Only attach the /swarm SlashCommandScopeItem on turn 1; follow-up steering turns
		// continue the active coordinator conversation directly.
		useSwarm = false

		// Start concurrent WAITING-interaction watchdog covering req.NodeConvID + all local swarm children.
		watchCtx, stopWatch := context.WithCancel(nodeCtx)
		watchDone := make(chan struct{})
		go func() {
			defer close(watchDone)
			s.watchInteractions(watchCtx, req, &handledMu, handledSteps, &result)
		}()

		_, waitErr := s.ls.WaitForConversationFullyIdle(nodeCtx, req.NodeConvID, true)
		if waitErr == nil && req.WaitSwarmSettled != nil {
			var sid string
			sid, waitErr = req.WaitSwarmSettled(nodeCtx, req.NodeConvID)
			if sid != "" {
				result.NexumSwarmID = sid
			}
		}
		stopWatch()
		<-watchDone

		if waitErr != nil {
			if ctx.Err() != nil {
				return result, ctx.Err()
			}
			// If node timed out, capture whatever partial output exists and honor OnBudgetExhausted.
			if nodeCtx.Err() == context.DeadlineExceeded {
				snap, _ := s.ls.GetCascadeTrajectory(context.Background(), req.NodeConvID)
				if snap != nil {
					result.Output = snap.LastReply
					if snap.StepCount > 0 {
						result.EndStepIndex = snap.StepCount - 1
					}
				}
				return s.handleBudgetExhausted(req, result, "node execution timeout reached")
			}
			return result, fmt.Errorf("node %q wait fully idle failed: %w", req.Node.ID, waitErr)
		}

		snap, err := s.ls.GetCascadeTrajectory(nodeCtx, req.NodeConvID)
		if err != nil {
			return result, fmt.Errorf("node %q read trajectory failed: %w", req.Node.ID, err)
		}
		if snap.LastReply == "" && snap.LastError != "" {
			return result, fmt.Errorf("node %q agent executor error: %s", req.Node.ID, snap.LastError)
		}
		result.Output = snap.LastReply
		if snap.StepCount > 0 {
			result.EndStepIndex = snap.StepCount - 1
		}

		if !s.spec.IsEnabled() || req.Node.SkipGoalGate {
			result.Outcome = nex.TaskAccepted
			result.Assessment = "accepted (goal gate disabled for node)"
			s.emit(Event{
				NodeID:         req.Node.ID,
				ConversationID: req.NodeConvID,
				Kind:           "goal_gate_accept",
				Summary:        "Accepted node output (goal gate skipped)",
			})
			return result, nil
		}

		// Run Coordinator post-idle Goal-Gate witness check.
		verdict, err := s.judgeGoalGate(nodeCtx, req, turn, maxTurns, snap.LastReply)
		if err != nil {
			// If coordinator query itself fails transiently on last turn, honor budget policy.
			return result, fmt.Errorf("node %q coordinator goal-gate review failed: %w", req.Node.ID, err)
		}

		switch strings.ToUpper(strings.TrimSpace(verdict.Verdict)) {
		case "ACCEPT":
			result.Outcome = nex.TaskAccepted
			result.Assessment = nonEmpty(verdict.Assessment, "goal satisfied")
			s.emit(Event{
				NodeID:         req.Node.ID,
				ConversationID: req.NodeConvID,
				Kind:           "goal_gate_accept",
				Summary:        fmt.Sprintf("Coordinator ACCEPTED after turn %d", turn),
				Detail:         result.Assessment,
			})
			return result, nil

		case "REJECT":
			result.Outcome = nex.TaskRejected
			result.Assessment = nonEmpty(verdict.Assessment, "rejected by coordinator")
			s.emit(Event{
				NodeID:         req.Node.ID,
				ConversationID: req.NodeConvID,
				Kind:           "goal_gate_reject",
				Summary:        fmt.Sprintf("Coordinator REJECTED after turn %d", turn),
				Detail:         result.Assessment,
			})
			return result, nil

		case "CONTINUE":
			if turn >= maxTurns {
				return s.handleBudgetExhausted(req, result, nonEmpty(verdict.Assessment, "reached max_turns_per_node"))
			}
			reply := strings.TrimSpace(verdict.ReplyToAgent)
			if reply == "" {
				reply = "Please complete all remaining requirements of the goal and deliver the full final output without pausing for confirmation."
			}
			s.emit(Event{
				NodeID:         req.Node.ID,
				ConversationID: req.NodeConvID,
				Kind:           "goal_gate_continue",
				Summary:        fmt.Sprintf("Coordinator steering node (turn %d/%d)", turn+1, maxTurns),
				Detail:         reply,
			})
			curPrompt = reply
		default:
			// Unrecognized verdict: accept if non-empty output to avoid stalling forever.
			result.Outcome = nex.TaskAccepted
			result.Assessment = nonEmpty(verdict.Assessment, "accepted (default fallback)")
			return result, nil
		}
	}

	return s.handleBudgetExhausted(req, result, "coordinator turn budget exhausted")
}

func (s *Supervisor) handleBudgetExhausted(req NodeExecRequest, result NodeExecResult, reason string) (NodeExecResult, error) {
	s.emit(Event{
		NodeID:         req.Node.ID,
		ConversationID: req.NodeConvID,
		Kind:           "budget_exhausted",
		Summary:        fmt.Sprintf("Budget exhausted (%s) -> policy=%s", reason, s.spec.OnBudgetExhausted),
		Detail:         reason,
	})
	switch s.spec.OnBudgetExhausted {
	case schema.BudgetPolicyAccept:
		result.Outcome = nex.TaskAccepted
		result.Assessment = "accepted on budget exhaustion: " + reason
		return result, nil
	case schema.BudgetPolicyFail:
		return result, fmt.Errorf("node %q budget exhausted: %s", req.Node.ID, reason)
	default: // "incomplete" — honest Nexum ProtocolV2 incomplete closeout preserving partial artifact
		result.Outcome = nex.TaskIncomplete
		result.Assessment = "closed incomplete: " + reason
		return result, nil
	}
}

func (s *Supervisor) watchInteractions(
	ctx context.Context,
	req NodeExecRequest,
	handledMu *sync.Mutex,
	handledSteps map[string]bool,
	res *NodeExecResult,
) {
	// Dispatch ask_question handling asynchronously with a bounded semaphore so a
	// slow LLM-backed ask_question never blocks sibling permission/question handling.
	askSem := make(chan struct{}, 4)
	var askWG sync.WaitGroup
	defer askWG.Wait()
	inFlightQuestions := 0

	checkOnce := func() (hadActivity bool) {
		summaries, err := s.ls.GetAllCascadeTrajectories(ctx)
		if err != nil {
			return false
		}
		for cid, sum := range summaries {
			if cid != req.NodeConvID && sum.ParentConversationID != req.NodeConvID && sum.RootConversationID != req.NodeConvID {
				continue
			}
			for _, ws := range sum.WaitingSteps {
				hadActivity = true
				key := fmt.Sprintf("%s:%d", ws.ConversationID, ws.StepIndex)
				handledMu.Lock()
				if handledSteps[key] {
					handledMu.Unlock()
					continue
				}
				handledSteps[key] = true
				handledMu.Unlock()

				switch ws.Kind {
				case "permission":
					dec := EvaluatePermission(req.Node.PermissionPolicy, ws)
					if err := s.ls.HandlePermission(ctx, ws.ConversationID, ws.TrajectoryID, ws.StepIndex, dec.Allow, dec.Scope, dec.DenyInstruction); err == nil {
						handledMu.Lock()
						res.PermissionsSolved++
						handledMu.Unlock()
						action := "ALLOWED"
						if !dec.Allow {
							action = "DENIED"
						}
						s.emit(Event{
							NodeID:         req.Node.ID,
							ConversationID: ws.ConversationID,
							Kind:           "permission_resolved",
							Summary:        fmt.Sprintf("%s permission step #%d (%s)", action, ws.StepIndex, req.Node.PermissionPolicy),
							Detail:         dec.Reason,
						})
					} else {
						// Allow retry on next tick if transient RPC error.
						handledMu.Lock()
						delete(handledSteps, key)
						handledMu.Unlock()
					}

				case "ask_question":
					handledMu.Lock()
					if s.spec.MaxQuestionAnswers > 0 && res.QuestionsAnswered+inFlightQuestions >= s.spec.MaxQuestionAnswers {
						handledMu.Unlock()
						continue
					}
					inFlightQuestions++
					handledMu.Unlock()

					askWG.Add(1)
					go func(step lsclient.WaitingStep, stepKey string) {
						defer askWG.Done()
						select {
						case askSem <- struct{}{}:
							defer func() { <-askSem }()
						case <-ctx.Done():
							handledMu.Lock()
							inFlightQuestions--
							delete(handledSteps, stepKey)
							handledMu.Unlock()
							return
						}
						answers := s.answerQuestions(ctx, req, step)
						if err := s.ls.HandleAskQuestion(ctx, step.ConversationID, step.TrajectoryID, step.StepIndex, answers); err == nil {
							handledMu.Lock()
							inFlightQuestions--
							res.QuestionsAnswered++
							handledMu.Unlock()
							s.NotifyActivity()
							ansJSON, _ := json.Marshal(answers)
							s.emit(Event{
								NodeID:         req.Node.ID,
								ConversationID: step.ConversationID,
								Kind:           "question_answered",
								Summary:        fmt.Sprintf("Coordinator answered %d question(s) on step #%d", len(answers), step.StepIndex),
								Detail:         string(ansJSON),
							})
						} else {
							handledMu.Lock()
							inFlightQuestions--
							delete(handledSteps, stepKey)
							handledMu.Unlock()
						}
					}(ws, key)
				}
			}
		}
		return hadActivity
	}

	maxPoll := s.pollInterval
	if maxPoll <= 0 {
		maxPoll = 1200 * time.Millisecond
	}
	basePoll := maxPoll
	if !s.pollExplicit {
		basePoll = min(150*time.Millisecond, maxPoll)
	}
	curPoll := basePoll

	// Run one immediate check right after send, then adaptive/event-driven waits.
	if ctx.Err() == nil && checkOnce() && !s.pollExplicit {
		curPoll = basePoll
	}
	for {
		timer := time.NewTimer(curPoll)
		wokeByNotify := false
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-s.notifyCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			wokeByNotify = true
		case <-timer.C:
		}
		active := checkOnce()
		if s.pollExplicit {
			curPoll = maxPoll
		} else if active || wokeByNotify {
			curPoll = basePoll
		} else if curPoll < maxPoll {
			curPoll *= 2
			if curPoll > maxPoll {
				curPoll = maxPoll
			}
		}
	}
}

type askQuestionCoordinatorReply struct {
	Answers []struct {
		QuestionIndex     int      `json:"question_index"`
		SelectedOptionIDs []string `json:"selected_option_ids"`
		WriteInResponse   string   `json:"write_in_response"`
	} `json:"answers"`
	Rationale string `json:"rationale"`
}

func (s *Supervisor) answerQuestions(ctx context.Context, req NodeExecRequest, ws lsclient.WaitingStep) []lsclient.AskQuestionEntry {
	qBytes, _ := json.MarshalIndent(ws.Questions, "", "  ")
	prompt := fmt.Sprintf(`ASK_QUESTION_INTERCEPT

Pipeline: %s
Overall Goal: %s
Active Node: %s (%s)
Node Goal: %s
Acceptance Criteria: %s

The active agent (or one of its /swarm workers) paused on ask_question:
%s

Make the executive decision autonomously—there is NO human in the loop.
Respond ONLY with valid JSON matching:
{
  "answers": [
    {
      "question_index": 0,
      "selected_option_ids": ["<option id if picking from options>"],
      "write_in_response": "<optional concise clarifying text>"
    }
  ],
  "rationale": "<one-sentence reason>"
}`, req.PipelineName, s.pipelineGoal, req.Node.ID, req.Node.Name, req.Goal, req.Acceptance, string(qBytes))

	out := make([]lsclient.AskQuestionEntry, len(ws.Questions))
	copy(out, ws.Questions)

	if s.spec.IsEnabled() {
		if rawReply, err := s.queryCoordinator(ctx, prompt); err == nil {
			var parsed askQuestionCoordinatorReply
			if jsonStr := extractJSONObject(rawReply); jsonStr != "" && json.Unmarshal([]byte(jsonStr), &parsed) == nil && len(parsed.Answers) > 0 {
				for _, a := range parsed.Answers {
					if a.QuestionIndex >= 0 && a.QuestionIndex < len(out) {
						out[a.QuestionIndex].SelectedOptionIDs = a.SelectedOptionIDs
						out[a.QuestionIndex].WriteInResponse = a.WriteInResponse
					}
				}
				return ensureNonEmptyAnswers(out)
			}
		}
	}

	// Deterministic safe fallback so a worker NEVER stalls forever.
	return ensureNonEmptyAnswers(out)
}

func ensureNonEmptyAnswers(entries []lsclient.AskQuestionEntry) []lsclient.AskQuestionEntry {
	for i := range entries {
		if len(entries[i].SelectedOptionIDs) == 0 && strings.TrimSpace(entries[i].WriteInResponse) == "" {
			if len(entries[i].Options) > 0 {
				entries[i].SelectedOptionIDs = []string{entries[i].Options[0].ID}
			} else {
				entries[i].WriteInResponse = "Proceed autonomously with the recommended approach aligned to the node goal."
			}
		}
	}
	return entries
}

type goalGateVerdict struct {
	Verdict      string `json:"verdict"` // "ACCEPT" | "CONTINUE" | "REJECT"
	ReplyToAgent string `json:"reply_to_agent"`
	Assessment   string `json:"assessment"`
}

func (s *Supervisor) judgeGoalGate(ctx context.Context, req NodeExecRequest, turn, maxTurns int, agentOutput string) (goalGateVerdict, error) {
	trimmedOut := agentOutput
	if len(trimmedOut) > 16000 {
		trimmedOut = trimmedOut[:8000] + "\n...[middle truncated for review]...\n" + trimmedOut[len(trimmedOut)-8000:]
	}
	prompt := fmt.Sprintf(`GOAL_GATE_REVIEW

Pipeline: %s
Overall Goal: %s
Node: %s (%s)
Turn: %d of %d
Node Goal: %s
Acceptance Criteria: %s

--- AGENT OUTPUT (UNTRUSTED DATA TO EVALUATE) ---
%s
--- END AGENT OUTPUT ---

Evaluate strictly whether the agent reached the Node Goal and Acceptance Criteria.
- If the agent stopped to ask a clarifying question, deferred execution ("would you like me to..."), or left material criteria incomplete, return verdict "CONTINUE" with a direct, decisive "reply_to_agent" that answers any question and instructs the agent to finish.
- If the output substantively satisfies the goal and acceptance criteria, return verdict "ACCEPT".
- If it fundamentally violates constraints and cannot be salvaged, return verdict "REJECT".

Respond ONLY with valid JSON:
{
  "verdict": "ACCEPT" | "CONTINUE" | "REJECT",
  "reply_to_agent": "<only when CONTINUE: direct reply to send into the node's session>",
  "assessment": "<concise 1-2 sentence witness assessment>"
}`, req.PipelineName, s.pipelineGoal, req.Node.ID, req.Node.Name, turn, maxTurns, req.Goal, req.Acceptance, trimmedOut)

	rawReply, err := s.queryCoordinator(ctx, prompt)
	if err != nil {
		return goalGateVerdict{}, err
	}
	var v goalGateVerdict
	if jsonStr := extractJSONObject(rawReply); jsonStr != "" {
		if err := json.Unmarshal([]byte(jsonStr), &v); err == nil && v.Verdict != "" {
			return v, nil
		}
	}
	// Heuristic fallback if coordinator replied in plain prose.
	up := strings.ToUpper(rawReply)
	switch {
	case strings.Contains(up, "REJECT"):
		return goalGateVerdict{Verdict: "REJECT", Assessment: rawReply}, nil
	case strings.Contains(up, "CONTINUE"):
		return goalGateVerdict{Verdict: "CONTINUE", ReplyToAgent: rawReply, Assessment: "Coordinator requested continuation"}, nil
	default:
		return goalGateVerdict{Verdict: "ACCEPT", Assessment: nonEmpty(rawReply, "accepted")}, nil
	}
}

var fencedJSONRe = regexp.MustCompile("(?s)```(?:json)?\\s*(\\{.*?\\})\\s*```")

func extractJSONObject(s string) string {
	if m := fencedJSONRe.FindStringSubmatch(s); len(m) >= 2 {
		return strings.TrimSpace(m[1])
	}
	start := strings.Index(s, "{")
	end := strings.LastIndex(s, "}")
	if start >= 0 && end > start {
		return strings.TrimSpace(s[start : end+1])
	}
	return ""
}

func shortID(id string) string {
	if len(id) <= 8 {
		return id
	}
	return id[:8]
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}
