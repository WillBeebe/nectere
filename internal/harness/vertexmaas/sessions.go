package vertexmaas

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"gopkg.in/yaml.v3"
)

// StartCascade creates a new Vertex MaaS conversation session (optionally
// forking message history from params.ForkFromID) after fail-closed ZDR check.
func (d *Driver) StartCascade(ctx context.Context, params lsclient.StartCascadeParams) (string, error) {
	if err := d.liveReady(); err != nil {
		return "", err
	}
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return "", err
	}

	explicitModel := strings.TrimSpace(params.RequestedModel)
	reqModel := explicitModel
	if reqModel == "" {
		reqModel = d.effectiveDefaultModel()
	}
	if explicitModel != "" {
		if err := ValidateModelForConfig(reqModel, d.cfg); err != nil {
			return "", err
		}
	}

	workDir := firstWorkspaceDir(params.WorkspaceURIs, d.cfg.WorkspaceDir)
	instructions := d.resolveAgentInstructions(params.AgentName)
	readOnly := d.isAgentReadOnly(params.AgentName, params.Tags)
	swarmID, memberName := parseSwarmMemberTags(params.Tags)

	var randBuf [6]byte
	_, _ = rand.Read(randBuf[:])
	cid := fmt.Sprintf("vmaas-%d-%s", d.seq.Add(1), hex.EncodeToString(randBuf[:]))

	d.mu.Lock()
	if d.closed.Load() {
		d.mu.Unlock()
		return "", ErrClosed
	}

	var forkedMessages []chatMessage
	var parentID, rootID string
	var parentSession *sessionState
	var forkLimit int
	if forkID := strings.TrimSpace(params.ForkFromID); forkID != "" {
		if parent, ok := d.sessions[forkID]; ok {
			parentSession = parent
			parentID = forkID
			rootID = firstNonEmpty(parent.rootID, forkID)
			if explicitModel == "" && parent.model != "" {
				reqModel = parent.model
			}
			if instructions == "" && parent.instructions != "" {
				instructions = parent.instructions
			}
			limit := len(parent.messages)
			if params.ForkStepIndex > 0 && int(params.ForkStepIndex) < limit {
				limit = int(params.ForkStepIndex)
			}
			if limit > 0 {
				forkedMessages = slices.Clone(parent.messages[:limit])
				forkLimit = len(forkedMessages)
			}
		}
	}
	if err := ValidateModelForConfig(reqModel, d.cfg); err != nil {
		d.mu.Unlock()
		return "", err
	}

	st := d.getOrCreateSessionLocked(cid)
	st.title = strings.TrimSpace(params.Title)
	st.agentName = strings.TrimSpace(params.AgentName)
	st.model = reqModel
	st.workDir = workDir
	st.readOnly = readOnly
	st.instructions = instructions
	st.fariScope = harness.FariTaskScope(params.Tags)
	st.remoteOnly = harness.RemoteOnly(params.Tags)
	st.swarmID = swarmID
	st.memberName = memberName
	st.parentID = parentID
	st.rootID = rootID
	if len(forkedMessages) > 0 {
		st.messages = forkedMessages
		st.instructionsSent = st.messages[0].Role == "system"
	}
	if d.ceConfig.Mode.OrDefault() != contextelastic.ModeOff {
		st.ce = d.newSessionContextStateLocked(st, params.Tags)
		if parentSession != nil && forkLimit > 0 {
			d.inheritForkContextStateLocked(parentSession, st, forkLimit)
		}
	}
	st.updatedAt = time.Now().UTC().Format(time.RFC3339)

	d.notifyStateChangedLocked()
	d.mu.Unlock()

	d.emitTurnEvent(harness.DriverTurnEvent{
		Host:           harness.HostVertexMaaS,
		ConversationID: cid,
		SwarmID:        swarmID,
		MemberName:     memberName,
		Kind:           harness.TurnEventSessionStart,
	})
	return cid, nil
}

// SendUserCascadeMessage validates the target model against ZDR policy fail-closed,
// records the user turn, and starts the asynchronous OpenAI-compat + /mcp execauth
// tool-execution loop.
func (d *Driver) SendUserCascadeMessage(ctx context.Context, params lsclient.SendMessageParams) error {
	if err := d.liveReady(); err != nil {
		return err
	}
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	convID := strings.TrimSpace(params.CascadeID)
	if convID == "" {
		return errors.New("vertexmaas: cascadeId is required")
	}

	promptText := params.Prompt
	if trimmed := strings.TrimSpace(promptText); params.Swarm && !strings.HasPrefix(trimmed, "/swarm") {
		promptText = "/swarm " + trimmed
	}

	// Cancel and wait for any in-flight turn on the same conversation so message
	// history mutations remain strictly serialized and race-free.
	d.mu.Lock()
	st := d.getOrCreateSessionLocked(convID)
	fariScope, remoteOnly := st.fariScope, st.remoteOnly
	prevCancel := st.activeCancel
	prevDone := st.turnDone
	model := firstNonEmpty(strings.TrimSpace(params.PlanModel), st.model, d.effectiveDefaultModel())
	d.mu.Unlock()

	if err := ValidateModelForConfig(model, d.cfg); err != nil {
		return err
	}

	if prevCancel != nil {
		prevCancel()
	}
	if prevDone != nil {
		select {
		case <-prevDone:
		case <-d.closedCh:
			return ErrClosed
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	var execToken string
	if fariScope != "" {
		var err error
		execToken, err = d.cfg.FariTaskToken(fariScope)
		if err != nil {
			return err
		}
	} else if !remoteOnly {
		execToken = d.resolveExecToken(convID)
	}
	nowStr := time.Now().UTC().Format(time.RFC3339)

	d.mu.Lock()
	if d.closed.Load() {
		d.mu.Unlock()
		return ErrClosed
	}
	st = d.getOrCreateSessionLocked(convID)
	st.turnGen++
	turnGen := st.turnGen
	turnID := fmt.Sprintf("turn-%d", turnGen)
	turnCtx, turnCancel := context.WithCancel(context.Background())
	turnDone := make(chan struct{})

	st.running = true
	st.killed = false
	st.status = "CASCADE_RUN_STATUS_RUNNING"
	st.lastError = ""
	st.activeTurnID = turnID
	st.activeCancel = turnCancel
	st.turnDone = turnDone
	tracker := harness.NewTurnStreamTracker(turnID)
	st.turnTracker = tracker
	st.model = model
	st.updatedAt = nowStr

	if !st.instructionsSent && strings.TrimSpace(st.instructions) != "" {
		st.messages = append(st.messages, chatMessage{
			Role:    "system",
			Content: strings.TrimSpace(st.instructions),
		})
		st.instructionsSent = true
	}

	userID := firstNonEmpty(params.ClientMessageID, fmt.Sprintf("user-%d", len(st.items)+1))
	st.upsertItem(harness.TranscriptItem{
		ID:        userID,
		Role:      "user",
		Kind:      "userMessage",
		Text:      promptText,
		Status:    "completed",
		Timestamp: nowStr,
	})
	st.messages = append(st.messages, chatMessage{
		Role:    "user",
		Content: promptText,
	})
	if d.ceConfig.Mode.OrDefault() != contextelastic.ModeOff {
		d.recordUserTurnLocked(st, turnGen)
	}

	snapshotMsgs := slices.Clone(st.messages)
	swarmID := st.swarmID
	memberName := st.memberName
	d.notifyStateChangedLocked()
	d.wg.Add(1)
	d.mu.Unlock()

	mcpURL := strings.TrimSpace(d.cfg.MCPURL)
	if remoteOnly {
		mcpURL = ""
	}
	d.emitTurnEvent(harness.DriverTurnEvent{
		Host:           harness.HostVertexMaaS,
		ConversationID: convID,
		SwarmID:        swarmID,
		MemberName:     memberName,
		TurnID:         turnID,
		Kind:           harness.TurnEventTurnStart,
	})
	go d.runTurnLoop(turnCtx, turnCancel, turnDone, tracker, convID, turnGen, turnID, model, snapshotMsgs, mcpURL, execToken, swarmID, memberName)
	return nil
}

func (d *Driver) runTurnLoop(
	turnCtx context.Context,
	turnCancel context.CancelFunc,
	turnDone chan struct{},
	tracker *harness.TurnStreamTracker,
	convID string,
	turnGen uint64,
	turnID string,
	model string,
	messages []chatMessage,
	mcpURL string,
	execToken string,
	swarmID string,
	memberName string,
) {
	defer d.wg.Done()
	defer close(turnDone)
	defer turnCancel()

	finishErr := func(err error) {
		canceled := errors.Is(err, context.Canceled) || turnCtx.Err() != nil || d.closed.Load()
		if err != nil && !canceled {
			d.mu.Lock()
			if st := d.sessions[convID]; st != nil && st.turnGen == turnGen {
				if st.lastError == "" {
					st.lastError = err.Error()
				}
				st.running = false
				st.status = "CASCADE_RUN_STATUS_IDLE"
				st.activeCancel = nil
				st.updatedAt = time.Now().UTC().Format(time.RFC3339)
				d.notifyStateChangedLocked()
			}
			d.mu.Unlock()
			if tracker != nil && tracker.MarkTerminal() {
				evKind, errClass, sig := classifyVertexError(err, "turn_error")
				d.emitTurnEvent(harness.DriverTurnEvent{
					Host:           harness.HostVertexMaaS,
					ConversationID: convID,
					SwarmID:        swarmID,
					MemberName:     memberName,
					TurnID:         turnID,
					Kind:           evKind,
					IsError:        true,
					ErrorClass:     errClass,
					Signal:         sig,
				})
			}
			return
		}
		d.mu.Lock()
		if st := d.sessions[convID]; st != nil && st.turnGen == turnGen {
			st.running = false
			st.status = "CASCADE_RUN_STATUS_IDLE"
			st.activeCancel = nil
			st.updatedAt = time.Now().UTC().Format(time.RFC3339)
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
		if tracker != nil && tracker.MarkTerminal() {
			evKind := harness.TurnEventResult
			if canceled {
				evKind = harness.TurnEventCanceled
			}
			d.emitTurnEvent(harness.DriverTurnEvent{
				Host:           harness.HostVertexMaaS,
				ConversationID: convID,
				SwarmID:        swarmID,
				MemberName:     memberName,
				TurnID:         turnID,
				Kind:           evKind,
			})
		}
	}

	var mcpSess *mcpHTTPSession
	var tools []chatTool
	if mcpURL != "" {
		sess, listedTools, err := d.openMCPSession(turnCtx, mcpURL, execToken, swarmID, memberName)
		if err != nil {
			if !boolOption(d.cfg.Options, "allow_mcp_fallback") {
				finishErr(fmt.Errorf("vertexmaas: connect MCP %q: %w", mcpURL, err))
				return
			}
		} else {
			mcpSess = sess
			tools = listedTools
			defer mcpSess.close()
		}
	}

	maxRounds := d.maxToolRounds()
	for round := 0; round < maxRounds; round++ {
		if err := turnCtx.Err(); err != nil {
			finishErr(err)
			return
		}
		if err := ValidateModelForConfig(model, d.cfg); err != nil {
			finishErr(err)
			return
		}

		resp, _, err := d.callChatCompletionsElastic(turnCtx, convID, turnGen, round, model, messages, tools)
		if err != nil {
			finishErr(err)
			return
		}
		if resp.Usage != nil {
			u := lsclient.TokenUsage{
				InputTokens:  resp.Usage.PromptTokens,
				OutputTokens: resp.Usage.CompletionTokens,
				ModelCalls:   1,
			}
			if resp.Usage.PromptTokensDetails != nil {
				u.CacheReadTokens = resp.Usage.PromptTokensDetails.CachedTokens
			}
			if resp.Usage.CompletionTokensDetails != nil {
				u.ThinkingTokens = resp.Usage.CompletionTokensDetails.ReasoningTokens
			}
			d.mu.Lock()
			if st := d.sessions[convID]; st != nil && st.turnGen == turnGen {
				st.usage.Add(u)
			}
			d.mu.Unlock()
		}

		if len(resp.Choices) == 0 {
			finishErr(errors.New("vertexmaas: chat completion returned no choices"))
			return
		}

		asstMsg := resp.Choices[0].Message
		if asstMsg.Role == "" {
			asstMsg.Role = "assistant"
		}
		asstText := extractMessageText(asstMsg.Content)
		messages = append(messages, asstMsg)

		nowStr := time.Now().UTC().Format(time.RFC3339)
		d.mu.Lock()
		st := d.sessions[convID]
		if st == nil || st.turnGen != turnGen || st.killed {
			d.mu.Unlock()
			finishErr(context.Canceled)
			return
		}
		st.messages = append(st.messages, asstMsg)
		asstIdx := len(st.messages) - 1
		if d.ceConfig.Mode.OrDefault() != contextelastic.ModeOff {
			d.recordAssistantMessageElasticLocked(st, turnGen, round, asstIdx, asstMsg)
		}
		if asstMsg.ReasoningContent != "" {
			st.upsertItem(harness.TranscriptItem{
				ID:        fmt.Sprintf("think-%d-%d", turnGen, round),
				Role:      "assistant",
				Kind:      "thinking",
				Text:      asstMsg.ReasoningContent,
				Status:    "completed",
				Timestamp: nowStr,
			})
		}
		if asstText != "" {
			st.upsertItem(harness.TranscriptItem{
				ID:        fmt.Sprintf("asst-%d-%d", turnGen, round),
				Role:      "assistant",
				Kind:      "assistant",
				Text:      asstText,
				Status:    "completed",
				Timestamp: nowStr,
			})
			st.lastReply = asstText
		}
		st.updatedAt = nowStr
		d.notifyStateChangedLocked()
		d.mu.Unlock()

		if len(asstMsg.ToolCalls) == 0 {
			finishErr(nil)
			return
		}
		if mcpSess == nil {
			finishErr(errors.New("vertexmaas: model requested tool_calls but MCP session is unavailable"))
			return
		}

		for idx, tc := range asstMsg.ToolCalls {
			toolOut, isErr := d.invokeMCPTool(turnCtx, mcpSess, tc)
			toolStatus := "completed"
			if isErr {
				toolStatus = "error"
			}
			callID := firstNonEmpty(tc.ID, fmt.Sprintf("call-%d-%d-%d", turnGen, round, idx))
			toolMsg := chatMessage{
				Role:       "tool",
				ToolCallID: callID,
				Name:       tc.Function.Name,
				Content:    toolOut,
			}
			messages = append(messages, toolMsg)

			toolNow := time.Now().UTC().Format(time.RFC3339)
			d.mu.Lock()
			st := d.sessions[convID]
			if st == nil || st.turnGen != turnGen || st.killed {
				d.mu.Unlock()
				finishErr(context.Canceled)
				return
			}
			st.messages = append(st.messages, toolMsg)
			toolMsgIdx := len(st.messages) - 1
			st.upsertItem(harness.TranscriptItem{
				ID:        callID,
				Role:      "tool",
				Kind:      "tool_call",
				ToolName:  tc.Function.Name,
				Text:      toolOut,
				Status:    toolStatus,
				Timestamp: toolNow,
			})
			st.updatedAt = toolNow
			d.notifyStateChangedLocked()
			d.mu.Unlock()

			if isErr {
				d.emitTurnEvent(harness.DriverTurnEvent{
					Host:           harness.HostVertexMaaS,
					ConversationID: convID,
					SwarmID:        swarmID,
					MemberName:     memberName,
					TurnID:         turnID,
					CallOrItemID:   callID,
					Kind:           harness.TurnEventToolResult,
					IsError:        true,
					ErrorClass:     "tool_error",
				})
			}

			if d.contextElasticConfig().Mode.OrDefault() != contextelastic.ModeOff {
				if admErr := d.admitMCPToolOutput(convID, turnGen, round, idx, tc, callID, toolMsgIdx, toolOut, isErr); admErr != nil {
					finishErr(admErr)
					return
				}
			}
		}
		if d.contextElasticConfig().Mode.OrDefault() != contextelastic.ModeOff {
			d.mu.Lock()
			if st := d.sessions[convID]; st != nil && st.turnGen == turnGen && !st.killed && d.ceConfig.Mode.OrDefault() != contextelastic.ModeOff {
				d.finalizeToolGroupLocked(st)
				d.notifyStateChangedLocked()
			}
			d.mu.Unlock()
		}
	}

	finishErr(fmt.Errorf("vertexmaas: exceeded max tool loop rounds (%d) in turn %s", maxRounds, turnID))
}

func (d *Driver) maxToolRounds() int {
	if d.cfg.Options != nil {
		switch v := d.cfg.Options["max_tool_rounds"].(type) {
		case int:
			if v > 0 {
				return v
			}
		case int64:
			if v > 0 {
				return int(v)
			}
		}
	}
	if raw := envVal(d.cfg, "NECTERE_VERTEX_MAAS_MAX_TOOL_ROUNDS"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return n
		}
	}
	return defaultMaxToolRounds
}

// WaitForConversationFullyIdle blocks event-driven until cascadeID becomes idle
// (or errors when returnOnError=true).
func (d *Driver) WaitForConversationFullyIdle(ctx context.Context, cascadeID string, returnOnError bool) (bool, error) {
	if err := d.liveReady(); err != nil {
		return false, err
	}
	ctx = normalizeCtx(ctx)
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return false, errors.New("vertexmaas: cascadeId is required")
	}

	for {
		d.mu.Lock()
		if d.closed.Load() {
			d.mu.Unlock()
			return false, ErrClosed
		}
		st := d.sessions[convID]
		ch := d.stateCh
		idle := st == nil || !st.running || (returnOnError && st.lastError != "")
		d.mu.Unlock()

		if idle {
			return false, nil
		}

		select {
		case <-ch:
		case <-d.closedCh:
			return false, ErrClosed
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

// GetAllCascadeTrajectories returns tracked Vertex MaaS session summaries.
func (d *Driver) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	if err := d.liveReady(); err != nil {
		return nil, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make(map[string]lsclient.TrajectorySummary, len(d.sessions))
	for cid, st := range d.sessions {
		out[cid] = st.toSummary()
	}
	return out, nil
}

// GetAllCascadeTrajectoriesFresh implements lsclient.FreshTrajectoriesProvider.
func (d *Driver) GetAllCascadeTrajectoriesFresh(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return d.GetAllCascadeTrajectories(ctx)
}

// GetCascadeTrajectory returns the normalized trajectory snapshot for cascadeID.
func (d *Driver) GetCascadeTrajectory(ctx context.Context, cascadeID string) (*lsclient.TrajectorySnapshot, error) {
	if err := d.liveReady(); err != nil {
		return nil, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return nil, errors.New("vertexmaas: cascadeId is required")
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	st, ok := d.sessions[convID]
	if !ok {
		return nil, fmt.Errorf("vertexmaas: session %q not found", convID)
	}
	return &lsclient.TrajectorySnapshot{
		CascadeID:    st.id,
		TrajectoryID: st.activeTurnID,
		Status:       st.status,
		LastReply:    st.lastReply,
		LastError:    st.lastError,
		StepCount:    int32(max(st.stepCount, uint32(len(st.items)))),
	}, nil
}

// HandleAskQuestion returns an error when no interactive question step is pending.
func (d *Driver) HandleAskQuestion(_ context.Context, cascadeID, _ string, stepIndex uint32, _ []lsclient.AskQuestionEntry) error {
	if err := d.liveReady(); err != nil {
		return err
	}
	return fmt.Errorf("vertexmaas: pending user-input request step %d not found for %q", stepIndex, strings.TrimSpace(cascadeID))
}

// HandlePermission returns an error when no interactive permission step is pending.
func (d *Driver) HandlePermission(_ context.Context, cascadeID, _ string, stepIndex uint32, _ bool, _, _ string) error {
	if err := d.liveReady(); err != nil {
		return err
	}
	return fmt.Errorf("vertexmaas: pending permission request step %d not found for %q", stepIndex, strings.TrimSpace(cascadeID))
}

// CancelCascadeInvocation cancels any running turn for cascadeID.
func (d *Driver) CancelCascadeInvocation(ctx context.Context, cascadeID string, killBackgroundTasks bool) error {
	if err := d.liveReady(); err != nil {
		return err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return errors.New("vertexmaas: cascadeId is required")
	}

	d.mu.Lock()
	st := d.getOrCreateSessionLocked(convID)
	cancel := st.activeCancel
	tracker := st.turnTracker
	turnID := st.activeTurnID
	swarmID := st.swarmID
	memberName := st.memberName
	wasRunning := st.running
	st.running = false
	st.killed = killBackgroundTasks
	st.status = "CASCADE_RUN_STATUS_IDLE"
	st.activeCancel = nil
	st.updatedAt = time.Now().UTC().Format(time.RFC3339)
	d.notifyStateChangedLocked()
	d.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if (wasRunning || cancel != nil) && tracker != nil && tracker.MarkTerminal() {
		d.emitTurnEvent(harness.DriverTurnEvent{
			Host:           harness.HostVertexMaaS,
			ConversationID: convID,
			SwarmID:        swarmID,
			MemberName:     memberName,
			TurnID:         turnID,
			Kind:           harness.TurnEventCanceled,
		})
	}
	return nil
}

// GetCascadeTokenUsage returns aggregated token counters for cascadeID.
func (d *Driver) GetCascadeTokenUsage(_ context.Context, cascadeID string) (*lsclient.TokenUsage, error) {
	if err := d.liveReady(); err != nil {
		return nil, err
	}
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return &lsclient.TokenUsage{}, nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if st, ok := d.sessions[convID]; ok {
		cp := st.usage
		return &cp, nil
	}
	return &lsclient.TokenUsage{}, nil
}

// GetTranscript implements harness.TranscriptProvider.
func (d *Driver) GetTranscript(ctx context.Context, conversationID string) (*harness.Transcript, error) {
	return d.getTranscript(ctx, conversationID, 0)
}

// GetTranscriptTail implements harness.TailTranscriptProvider.
func (d *Driver) GetTranscriptTail(ctx context.Context, conversationID string, limit int) (*harness.Transcript, error) {
	return d.getTranscript(ctx, conversationID, limit)
}

func (d *Driver) getTranscript(ctx context.Context, conversationID string, limit int) (*harness.Transcript, error) {
	if d == nil {
		return nil, ErrOffline
	}
	if d.closed.Load() {
		return nil, ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	convID := strings.TrimSpace(conversationID)
	if convID == "" {
		return nil, errors.New("vertexmaas: conversation_id is required")
	}
	if convID == "." || convID == ".." || strings.ContainsAny(convID, "/\\\x00") {
		return nil, fmt.Errorf("vertexmaas: invalid conversation_id %q", conversationID)
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	st, ok := d.sessions[convID]
	if !ok {
		return nil, fmt.Errorf("vertexmaas: transcript for %q: %w", convID, os.ErrNotExist)
	}
	items := slices.Clone(st.items)
	if limit > 0 && len(items) > limit {
		items = slices.Clone(items[len(items)-limit:])
	}
	if items == nil {
		items = []harness.TranscriptItem{}
	}
	return &harness.Transcript{
		ConversationID: convID,
		Driver:         harness.HostVertexMaaS,
		Title:          st.title,
		Status:         firstNonEmpty(st.status, "recorded"),
		UpdatedAt:      st.updatedAt,
		Items:          items,
	}, nil
}

// --- Session Helpers & Agent Prompt/Permission Resolution ---

func (d *Driver) getOrCreateSessionLocked(sessionID string) *sessionState {
	if d.sessions == nil {
		d.sessions = make(map[string]*sessionState)
	}
	st, ok := d.sessions[sessionID]
	if !ok {
		st = &sessionState{
			id:        sessionID,
			status:    "CASCADE_RUN_STATUS_IDLE",
			itemIndex: make(map[string]int),
		}
		d.sessions[sessionID] = st
	}
	return st
}

func (d *Driver) notifyStateChangedLocked() {
	if d.stateCh != nil {
		close(d.stateCh)
	}
	d.stateCh = make(chan struct{})
}

func (st *sessionState) upsertItem(item harness.TranscriptItem) {
	if item.ID == "" {
		item.ID = "item-" + strconv.Itoa(len(st.items)+1)
	}
	if idx, ok := st.itemIndex[item.ID]; ok && idx >= 0 && idx < len(st.items) {
		prev := st.items[idx]
		if item.Role == "" {
			item.Role = prev.Role
		}
		if item.Kind == "" {
			item.Kind = prev.Kind
		}
		if item.Text == "" {
			item.Text = prev.Text
		}
		if item.ToolName == "" {
			item.ToolName = prev.ToolName
		}
		if item.Status == "" {
			item.Status = prev.Status
		}
		if item.Timestamp == "" {
			item.Timestamp = prev.Timestamp
		}
		st.items[idx] = item
		return
	}
	st.itemIndex[item.ID] = len(st.items)
	st.items = append(st.items, item)
	st.stepCount = max(st.stepCount, uint32(len(st.items)))
}

func (st *sessionState) toSummary() lsclient.TrajectorySummary {
	return lsclient.TrajectorySummary{
		CascadeID:            st.id,
		TrajectoryID:         st.activeTurnID,
		Status:               st.status,
		ParentConversationID: st.parentID,
		RootConversationID:   firstNonEmpty(st.rootID, st.parentID),
		StepCount:            max(st.stepCount, uint32(len(st.items))),
		NotFullyIdle:         st.running,
		Killed:               st.killed,
	}
}

func (d *Driver) resolveAgentInstructions(agentName string) string {
	name := strings.TrimSpace(agentName)
	if name == "" || name == "default" {
		return ""
	}
	if d.cfg.AgentPromptResolver != nil {
		if s := strings.TrimSpace(d.cfg.AgentPromptResolver(name)); s != "" {
			return s
		}
	}
	if name == "." || name == ".." || strings.ContainsAny(name, "/\\\x00") {
		return ""
	}
	var mdCandidates []string
	if ad := strings.TrimSpace(d.cfg.AgentsDir); ad != "" {
		mdCandidates = append(mdCandidates,
			filepath.Join(ad, name+".md"),
			filepath.Join(ad, name, "agent.md"),
		)
	}
	if pr := strings.TrimSpace(d.cfg.PluginRoot); pr != "" {
		mdCandidates = append(mdCandidates,
			filepath.Join(pr, "agents", name+".md"),
			filepath.Join(pr, "agents", name, "agent.md"),
			filepath.Join(pr, "agents_portable", name, "agent.md"),
		)
	}
	for _, p := range mdCandidates {
		if body := readMarkdownBody(p); body != "" {
			return body
		}
	}
	if pr := strings.TrimSpace(d.cfg.PluginRoot); pr != "" {
		if inst := readYAMLAgentPrompt(filepath.Join(pr, "agents", name, "config.yaml")); inst != "" {
			return inst
		}
	}
	return ""
}

func (d *Driver) isAgentReadOnly(agentName string, tags []string) bool {
	switch strings.ToLower(strings.TrimSpace(d.cfg.ApprovalPolicy)) {
	case "strict", "plan", "read-only", "readonly":
		return true
	}
	for _, tag := range tags {
		low := strings.ToLower(strings.TrimSpace(tag))
		if low == "read_only" || low == "readonly" || low == "role:verifier" {
			return true
		}
	}
	low := strings.ToLower(strings.TrimSpace(agentName))
	for _, kw := range []string{"verifier", "witness", "auditor", "mediator", "councilor", "guardian", "scout", "readonly", "read-only"} {
		if strings.Contains(low, kw) {
			return true
		}
	}
	return false
}

func readMarkdownBody(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	norm := strings.ReplaceAll(strings.TrimPrefix(string(raw), "\xef\xbb\xbf"), "\r\n", "\n")
	if !strings.HasPrefix(norm, "---\n") {
		return strings.TrimSpace(norm)
	}
	rest := norm[len("---\n"):]
	if endIdx := strings.Index(rest, "\n---\n"); endIdx >= 0 {
		return strings.TrimSpace(rest[endIdx+len("\n---\n"):])
	}
	return ""
}

func readYAMLAgentPrompt(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	var cfg struct {
		SystemPrompt string `yaml:"systemPrompt"`
		AgentConfig  struct {
			MixinConfig struct {
				PromptSections []struct {
					Custom *struct {
						Title   string `yaml:"title"`
						Content string `yaml:"content"`
					} `yaml:"custom"`
				} `yaml:"prompt_sections"`
			} `yaml:"mixin_config"`
		} `yaml:"agent_config"`
	}
	if yaml.Unmarshal(raw, &cfg) != nil {
		return ""
	}
	if sp := strings.TrimSpace(cfg.SystemPrompt); sp != "" {
		return sp
	}
	var parts []string
	for _, ps := range cfg.AgentConfig.MixinConfig.PromptSections {
		if ps.Custom == nil || strings.TrimSpace(ps.Custom.Content) == "" {
			continue
		}
		body := strings.TrimSpace(ps.Custom.Content)
		if t := strings.TrimSpace(ps.Custom.Title); t != "" {
			parts = append(parts, "## "+t+"\n\n"+body)
		} else {
			parts = append(parts, body)
		}
	}
	return strings.TrimSpace(strings.Join(parts, "\n\n"))
}

func parseSwarmMemberTags(tags []string) (swarmID, memberName string) {
	for _, raw := range tags {
		t := strings.TrimSpace(raw)
		if id, ok := strings.CutPrefix(t, "nexum-swarm:"); ok {
			if id = strings.TrimSpace(id); id != "" {
				swarmID = id
			}
		} else if mem, ok := strings.CutPrefix(t, "member:"); ok {
			if mem = strings.TrimSpace(mem); mem != "" {
				memberName = mem
			}
		}
	}
	return swarmID, memberName
}

func firstWorkspaceDir(uris []string, fallback string) string {
	for _, u := range uris {
		s := strings.TrimSpace(u)
		if s == "" {
			continue
		}
		s = strings.TrimPrefix(s, "file://")
		if s != "" {
			return s
		}
	}
	return strings.TrimSpace(fallback)
}

func normalizeCtx(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}
