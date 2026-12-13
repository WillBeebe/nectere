package coordinator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/decisions"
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
	jevRunner    *decisions.ShadowRunner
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
	jevSeq      atomic.Uint64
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

// SetJevRunner attaches an optional fail-open Jev shadow evaluation runner.
func (s *Supervisor) SetJevRunner(r *decisions.ShadowRunner) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.jevRunner = r
	s.mu.Unlock()
}

// JevRunner returns the currently attached Jev shadow evaluation runner, if any.
func (s *Supervisor) JevRunner() *decisions.ShadowRunner {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	r := s.jevRunner
	s.mu.Unlock()
	return r
}

func (s *Supervisor) nextJevDecisionID(hook, nodeID string, tag int) string {
	seq := s.jevSeq.Add(1)
	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	return fmt.Sprintf("jev-%s-%s-%s-%d-%d-%s-%d",
		decisions.SanitizeQuestionID(hook),
		shortID(nonEmpty(s.runID, "run")),
		decisions.SanitizeQuestionID(nodeID),
		tag,
		time.Now().UTC().UnixNano(),
		hex.EncodeToString(rnd[:]),
		seq,
	)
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
			return result, fmt.Errorf("node %q received unsupported coordinator verdict %q", req.Node.ID, verdict.Verdict)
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
					normPolicy := strings.ToLower(strings.TrimSpace(req.Node.PermissionPolicy))
					isShadowPermPolicy := normPolicy == schema.PermissionPolicyStrict || normPolicy == schema.PermissionPolicyBoundedResearch
					var jev *decisions.ShadowRunner
					var decID string
					var submitted bool
					if isShadowPermPolicy {
						if jev = s.JevRunner(); jev != nil {
							decID = s.nextJevDecisionID(decisions.HookPermTriage, req.Node.ID, int(ws.StepIndex))
							spec := decisions.BuildPermTriagePrompt(buildPermTriageInput(normPolicy, req.Node.ID, ws))
							submitted = jev.SubmitPrompt(spec, decisions.ShadowMeta{
								DecisionID: decID,
								RunID:      nonEmpty(req.RunID, s.runID),
								NodeID:     req.Node.ID,
							})
						}
					}
					liveStart := time.Now()
					dec := EvaluatePermission(req.Node.PermissionPolicy, ws)
					err := s.ls.HandlePermission(ctx, ws.ConversationID, ws.TrajectoryID, ws.StepIndex, dec.Allow, dec.Scope, dec.DenyInstruction)
					if submitted && jev != nil {
						liveLatencyMs := time.Since(liveStart).Milliseconds()
						liveOK := err == nil
						liveLabel := permDecisionToJevLabel(dec)
						notes := fmt.Sprintf("live_latency_ms=%d policy=%s scope=%s step=%d conv=%s", liveLatencyMs, normPolicy, dec.Scope, ws.StepIndex, ws.ConversationID)
						if err != nil {
							notes += " err=" + decisions.RedactAndCompact(err.Error(), 160)
						}
						out := decisions.Outcome{
							DecisionID:     decID,
							Hook:           decisions.HookPermTriage,
							BaselineLabel:  liveLabel,
							OutcomeSuccess: &liveOK,
							Notes:          notes,
						}
						if err == nil {
							out.ActualLabel = liveLabel
						}
						jev.RecordOutcomeAsync(out)
					}
					if err == nil {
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

	jev := s.JevRunner()
	type askShadow struct {
		decisionID string
		submitted  bool
	}
	var shadows []askShadow
	if jev != nil && len(ws.Questions) > 0 {
		shadows = make([]askShadow, len(ws.Questions))
		for i, q := range ws.Questions {
			opts := make([]decisions.AskQuestionOption, 0, len(q.Options))
			for _, o := range q.Options {
				opts = append(opts, decisions.AskQuestionOption{
					ID:    o.ID,
					Label: o.Text,
				})
			}
			spec := decisions.BuildAskQuestionPrompt(decisions.AskQuestionInput{
				PipelineName:       nonEmpty(req.PipelineName, s.pipelineName),
				PipelineGoal:       s.pipelineGoal,
				NodeID:             req.Node.ID,
				NodeName:           req.Node.Name,
				NodeGoal:           req.Goal,
				AcceptanceCriteria: req.Acceptance,
				QuestionPrompt:     q.Question,
				Options:            opts,
			})
			decID := s.nextJevDecisionID(decisions.HookAskQuestion, req.Node.ID, int(ws.StepIndex)*100+i)
			submitted := jev.SubmitPrompt(spec, decisions.ShadowMeta{
				DecisionID: decID,
				RunID:      nonEmpty(req.RunID, s.runID),
				NodeID:     req.Node.ID,
			})
			shadows[i] = askShadow{decisionID: decID, submitted: submitted}
		}
	}

	liveStart := time.Now()
	out := make([]lsclient.AskQuestionEntry, len(ws.Questions))
	copy(out, ws.Questions)

	source := "fallback_disabled"
	usedCoord := false
	var coordErr error
	if s.spec.IsEnabled() {
		rawReply, err := s.queryCoordinator(ctx, prompt)
		if err != nil {
			coordErr = err
			source = "fallback_error"
		} else {
			var parsed askQuestionCoordinatorReply
			if jsonStr := extractJSONObject(rawReply); jsonStr != "" && json.Unmarshal([]byte(jsonStr), &parsed) == nil && len(parsed.Answers) > 0 {
				for _, a := range parsed.Answers {
					if a.QuestionIndex >= 0 && a.QuestionIndex < len(out) {
						out[a.QuestionIndex].SelectedOptionIDs = a.SelectedOptionIDs
						out[a.QuestionIndex].WriteInResponse = a.WriteInResponse
					}
				}
				source = "coordinator"
				usedCoord = true
			} else {
				source = "fallback_unparsed"
			}
		}
	}

	// Deterministic safe fallback so a worker NEVER stalls forever.
	out = ensureNonEmptyAnswers(out)

	if jev != nil && len(shadows) > 0 {
		liveLatencyMs := time.Since(liveStart).Milliseconds()
		liveOK := coordErr == nil
		for i, sh := range shadows {
			if !sh.submitted {
				continue
			}
			liveLabel := resolveAskOutcomeLabel(out[i], ws.Questions[i], usedCoord)
			notes := fmt.Sprintf("live_latency_ms=%d source=%s step=%d conv=%s", liveLatencyMs, source, ws.StepIndex, ws.ConversationID)
			if coordErr != nil {
				notes += " err=" + decisions.RedactAndCompact(coordErr.Error(), 160)
			}
			jev.RecordOutcomeAsync(decisions.Outcome{
				DecisionID:     sh.decisionID,
				Hook:           decisions.HookAskQuestion,
				BaselineLabel:  liveLabel,
				ActualLabel:    liveLabel,
				OutcomeSuccess: &liveOK,
				Notes:          notes,
			})
		}
	}
	return out
}

func resolveAskOutcomeLabel(answered, orig lsclient.AskQuestionEntry, usedCoord bool) string {
	if len(orig.Options) >= 2 && len(answered.SelectedOptionIDs) > 0 {
		if sel := strings.TrimSpace(answered.SelectedOptionIDs[0]); sel != "" {
			return sel
		}
	}
	if usedCoord && strings.TrimSpace(answered.WriteInResponse) != "" {
		return "clarify_with_goal_context"
	}
	return "proceed_default"
}

func buildPermTriageInput(policy, nodeID string, ws lsclient.WaitingStep) decisions.PermTriageInput {
	cmd := extractSpecString(ws.PermissionSpec, 0, "command", "commandLine", "command_line", "cmd")
	tool := extractSpecString(ws.PermissionSpec, 0, "tool", "tool_name", "toolName", "mcp_tool", "mcpTool", "action", "operation", "permission_type", "permissionType", "kind", "type")
	actionSummary := extractSpecString(ws.PermissionSpec, 0, "description", "summary", "reason", "title", "message", "path", "filePath", "file_path")
	if actionSummary == "" {
		actionSummary = strings.TrimSpace(ws.StepType)
	}
	var specSummary string
	if len(ws.PermissionSpec) > 0 {
		if raw, err := json.Marshal(ws.PermissionSpec); err == nil {
			specSummary = string(raw)
		}
	} else if len(ws.RawStep) > 0 {
		if raw, err := json.Marshal(ws.RawStep); err == nil {
			specSummary = string(raw)
		}
	}
	return decisions.PermTriageInput{
		Policy:                policy,
		NodeID:                nodeID,
		ConversationID:        ws.ConversationID,
		ToolName:              tool,
		Command:               cmd,
		ActionSummary:         actionSummary,
		PermissionSpecSummary: specSummary,
	}
}

func permDecisionToJevLabel(dec PermissionDecision) string {
	if !dec.Allow {
		return "deny"
	}
	if strings.EqualFold(strings.TrimSpace(dec.Scope), "PERMISSION_SCOPE_CONVERSATION") {
		return "allow_conversation"
	}
	return "allow_once"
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

type goalGateVerdict = GoalGateVerdict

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

	jev := s.JevRunner()
	var decID string
	var submitted bool
	if jev != nil {
		decID = s.nextJevDecisionID(decisions.HookGoalGate, req.Node.ID, turn)
		spec := decisions.BuildGoalGatePrompt(decisions.GoalGateInput{
			PipelineName:       nonEmpty(req.PipelineName, s.pipelineName),
			PipelineGoal:       s.pipelineGoal,
			NodeID:             req.Node.ID,
			NodeName:           req.Node.Name,
			NodeGoal:           req.Goal,
			AcceptanceCriteria: req.Acceptance,
			AgentOutput:        trimmedOut,
			Turn:               turn,
			MaxTurns:           maxTurns,
		})
		submitted = jev.SubmitPrompt(spec, decisions.ShadowMeta{
			DecisionID: decID,
			RunID:      nonEmpty(req.RunID, s.runID),
			NodeID:     req.Node.ID,
		})
	}

	liveStart := time.Now()
	verdict, err := s.evaluateGoalGateCoordinator(ctx, prompt)
	if submitted && jev != nil {
		liveLatencyMs := time.Since(liveStart).Milliseconds()
		liveOK := err == nil
		normVerdict := ""
		if err == nil {
			normVerdict = normalizeGoalGateVerdictLabel(verdict.Verdict)
		}
		notes := fmt.Sprintf("live_latency_ms=%d turn=%d/%d", liveLatencyMs, turn, maxTurns)
		if err != nil {
			notes += " err=" + decisions.RedactAndCompact(err.Error(), 160)
		}
		jev.RecordOutcomeAsync(decisions.Outcome{
			DecisionID:     decID,
			Hook:           decisions.HookGoalGate,
			BaselineLabel:  normVerdict,
			ActualLabel:    normVerdict,
			OutcomeSuccess: &liveOK,
			Notes:          notes,
		})
	}
	return verdict, err
}

func (s *Supervisor) evaluateGoalGateCoordinator(ctx context.Context, prompt string) (goalGateVerdict, error) {
	rawReply, err := s.queryCoordinator(ctx, prompt)
	if err != nil {
		return goalGateVerdict{}, err
	}
	return ParseGoalGateVerdict(rawReply)
}

func normalizeGoalGateVerdictLabel(raw string) string {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "ACCEPT":
		return "ACCEPT"
	case "CONTINUE":
		return "CONTINUE"
	case "REJECT":
		return "REJECT"
	default:
		return "ACCEPT"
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
