package opencode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type pendingPermission struct {
	rawID       json.RawMessage
	waitingStep lsclient.WaitingStep
}

type sessionState struct {
	fariScope           string
	remoteOnly          bool
	swarmID             string
	memberName          string
	workerBearer        bool
	id                  string
	remoteSessionID     string
	forkSourceSessionID string
	forkPending         bool

	title            string
	agentName        string
	model            string
	workDir          string
	readOnly         bool
	instructions     string
	instructionsSent bool
	workerConfigDir  string

	parentID     string
	rootID       string
	status       string
	loaded       bool
	running      bool
	turnBusy     bool
	turnCanceled bool
	killed       bool
	activeTurnID string
	lastReply    string
	lastError    string
	updatedAt    string

	stepCount    uint32
	nextWaitStep uint32
	items        []harness.TranscriptItem
	itemIndex    map[string]int

	usage          lsclient.TokenUsage
	seenTurns      map[string]struct{}
	completedTurns map[string]bool
	pendingPerms   map[uint32]*pendingPermission

	activeCancel  context.CancelFunc
	activeStream  TurnStream
	activeTracker *harness.TurnStreamTracker
	turnGen       uint64
	killGen       uint64
}

func isDeferredCLISessionID(id string) bool {
	// Only a prefix participates, so a long suffix never invalidates the ID.
	prefix := faritext.Substring(id[:min(len(id), 2048)])
	res, err := OpenCodeDeferredSession(OpenCodeDeferredSessionInput{SessionId: prefix})
	return err == nil && res.Deferred
}

func (d *Driver) resolveSessionLocked(id string) *sessionState {
	if d.sessions == nil {
		return nil
	}
	if st, ok := d.sessions[id]; ok {
		return st
	}
	if canonical, ok := d.sessionAliases[id]; ok {
		return d.sessions[canonical]
	}
	return nil
}

func (d *Driver) getOrCreateSessionLocked(sessionID string) *sessionState {
	if d.sessions == nil {
		d.sessions = make(map[string]*sessionState)
	}
	if d.sessionAliases == nil {
		d.sessionAliases = make(map[string]string)
	}
	if st := d.resolveSessionLocked(sessionID); st != nil {
		return st
	}
	st := &sessionState{
		id:             sessionID,
		status:         "CASCADE_RUN_STATUS_IDLE",
		nextWaitStep:   1,
		itemIndex:      make(map[string]int),
		seenTurns:      make(map[string]struct{}),
		completedTurns: make(map[string]bool),
		pendingPerms:   make(map[uint32]*pendingPermission),
	}
	if !isDeferredCLISessionID(sessionID) {
		st.remoteSessionID = sessionID
	}
	d.sessions[sessionID] = st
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

func (st *sessionState) appendItemDelta(itemID, role, kind, delta string) {
	if delta == "" {
		return
	}
	if itemID == "" {
		itemID = "stream-" + firstNonEmpty(st.activeTurnID, "current")
	}
	if idx, ok := st.itemIndex[itemID]; ok && idx >= 0 && idx < len(st.items) {
		st.items[idx].Text += delta
		if st.items[idx].Role == "assistant" && kind != "thinking" {
			st.lastReply = st.items[idx].Text
		}
		return
	}
	item := harness.TranscriptItem{
		ID:        itemID,
		Role:      firstNonEmpty(role, "assistant"),
		Kind:      firstNonEmpty(kind, "assistant"),
		Text:      delta,
		Status:    "inProgress",
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}
	st.upsertItem(item)
	if item.Role == "assistant" && kind != "thinking" {
		st.lastReply = item.Text
	}
}

func (st *sessionState) waitingStepsSlice() []lsclient.WaitingStep {
	if len(st.pendingPerms) == 0 {
		return nil
	}
	keys := make([]uint32, 0, len(st.pendingPerms))
	for k := range st.pendingPerms {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]lsclient.WaitingStep, 0, len(keys))
	for _, k := range keys {
		out = append(out, st.pendingPerms[k].waitingStep)
	}
	return out
}

func (st *sessionState) toSummary() lsclient.TrajectorySummary {
	ws := st.waitingStepsSlice()
	return lsclient.TrajectorySummary{
		CascadeID:            st.id,
		TrajectoryID:         st.activeTurnID,
		Status:               st.status,
		ParentConversationID: st.parentID,
		RootConversationID:   firstNonEmpty(st.rootID, st.parentID),
		StepCount:            max(st.stepCount, uint32(len(st.items))),
		NotFullyIdle:         st.running || len(ws) > 0,
		Killed:               st.killed,
		WaitingSteps:         ws,
	}
}

// ACP binds its MCP servers during session/new or session/fork, before
// the real session ID is available for conversation-based resolution.
func (d *Driver) launchMCP(tags []string) (string, string, error) {
	if scope := harness.FariTaskScope(tags); scope != "" {
		token, err := d.cfg.FariTaskToken(scope)
		return d.cfg.MCPURL, token, err
	}
	if harness.RemoteOnly(tags) {
		return "", "", nil
	}
	return d.cfg.MCPURL, "", nil
}

// StartCascade creates a new OpenCode session (or delegates to ForkCascade when
// params.ForkFromID is set).
func (d *Driver) StartCascade(ctx context.Context, params lsclient.StartCascadeParams) (string, error) {
	if strings.TrimSpace(params.ForkFromID) != "" {
		return d.ForkCascade(ctx, params)
	}
	tr, err := d.liveTransport()
	if err != nil {
		return "", err
	}
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return "", err
	}

	workDir := firstWorkspaceDir(params.WorkspaceURIs, d.cfg.WorkspaceDir)
	model := strings.TrimSpace(params.RequestedModel)
	instructions := d.resolveAgentInstructions(params.AgentName)
	readOnly := d.isAgentReadOnly(params.AgentName, params.Tags) || isStrictPolicy(d.cfg.ApprovalPolicy)

	mcpURL, token, err := d.launchMCP(params.Tags)
	if err != nil {
		return "", err
	}
	sid, err := tr.CreateSession(ctx, CreateSessionRequest{
		WorkDir:            workDir,
		Model:              model,
		SystemInstructions: instructions,
		MCPURL:             mcpURL,
		ExecToken:          token,
	})
	if err != nil {
		d.handleRateLimit("session/new", err)
		return "", err
	}
	sid = strings.TrimSpace(sid)
	if sid == "" {
		return "", errors.New("opencode: CreateSession returned empty session id")
	}

	swarmID, memberName := harness.ParseSwarmMemberTags(params.Tags)

	d.mu.Lock()
	if d.closed.Load() {
		d.mu.Unlock()
		_ = tr.CancelSession(context.Background(), sid)
		return "", ErrClosed
	}
	st := d.getOrCreateSessionLocked(sid)
	st.loaded = true
	st.fariScope = harness.FariTaskScope(params.Tags)
	st.remoteOnly = harness.RemoteOnly(params.Tags)
	st.swarmID = firstNonEmpty(swarmID, st.swarmID)
	st.memberName = firstNonEmpty(memberName, st.memberName)
	st.agentName = firstNonEmpty(params.AgentName, st.agentName)
	st.model = firstNonEmpty(model, st.model)
	st.workDir = firstNonEmpty(workDir, st.workDir)
	st.readOnly = readOnly
	st.instructions = firstNonEmpty(instructions, st.instructions)
	st.title = firstNonEmpty(params.Title, st.title)
	st.updatedAt = time.Now().UTC().Format(time.RFC3339)
	d.notifyStateChangedLocked()
	d.mu.Unlock()
	return sid, nil
}

// ForkCascade forks an existing OpenCode session (`opencode run --session <id> --fork`
// in CLI mode or ACP `session/fork` with `session/new` fallback) while preserving
// read-only enforcement across parent inheritance, tags, agent manifests, and policy.
func (d *Driver) ForkCascade(ctx context.Context, params lsclient.StartCascadeParams) (string, error) {
	tr, err := d.liveTransport()
	if err != nil {
		return "", err
	}
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return "", err
	}
	forkID := strings.TrimSpace(params.ForkFromID)
	if forkID == "" {
		return "", errors.New("opencode: forkFromId is required")
	}

	readOnly := d.isAgentReadOnly(params.AgentName, params.Tags)
	instructions := d.resolveAgentInstructions(params.AgentName)

	var parentCanonicalID, parentRootID, parentWorkDir, parentModel, parentRemoteID string
	var parentReadOnly bool

	d.mu.Lock()
	if parent := d.resolveSessionLocked(forkID); parent != nil {
		parentCanonicalID = parent.id
		parentRootID = firstNonEmpty(parent.rootID, parent.id)
		parentWorkDir = parent.workDir
		parentModel = parent.model
		parentRemoteID = parent.remoteSessionID
		parentReadOnly = parent.readOnly
	}
	d.mu.Unlock()

	if parentCanonicalID == "" {
		parentCanonicalID = forkID
		parentRootID = forkID
	}
	if parentRemoteID == "" && !isDeferredCLISessionID(forkID) {
		parentRemoteID = forkID
	}

	readOnly = readOnly || parentReadOnly || isStrictPolicy(d.cfg.ApprovalPolicy)
	workDir := firstWorkspaceDir(params.WorkspaceURIs, firstNonEmpty(parentWorkDir, d.cfg.WorkspaceDir))
	model := firstNonEmpty(strings.TrimSpace(params.RequestedModel), parentModel)

	mcpURL, token, err := d.launchMCP(params.Tags)
	if err != nil {
		return "", err
	}
	sid, err := tr.ForkSession(ctx, ForkSessionRequest{
		CreateSessionRequest: CreateSessionRequest{
			WorkDir:            workDir,
			Model:              model,
			SystemInstructions: instructions,
			MCPURL:             mcpURL,
			ExecToken:          token,
		},
		ForkFromID:    parentRemoteID,
		ForkStepIndex: params.ForkStepIndex,
	})
	if err != nil {
		d.handleRateLimit("session/fork", err)
		return "", err
	}
	sid = strings.TrimSpace(sid)
	if sid == "" {
		return "", errors.New("opencode: ForkSession returned empty session id")
	}

	swarmID, memberName := harness.ParseSwarmMemberTags(params.Tags)

	d.mu.Lock()
	if d.closed.Load() {
		d.mu.Unlock()
		_ = tr.CancelSession(context.Background(), sid)
		return "", ErrClosed
	}
	st := d.getOrCreateSessionLocked(sid)
	st.loaded = true
	st.fariScope = harness.FariTaskScope(params.Tags)
	st.remoteOnly = harness.RemoteOnly(params.Tags)
	st.swarmID = firstNonEmpty(swarmID, st.swarmID)
	st.memberName = firstNonEmpty(memberName, st.memberName)
	st.agentName = firstNonEmpty(params.AgentName, st.agentName)
	st.model = firstNonEmpty(model, st.model)
	st.workDir = firstNonEmpty(workDir, st.workDir)
	st.readOnly = readOnly
	st.instructions = firstNonEmpty(instructions, st.instructions)
	st.title = firstNonEmpty(params.Title, st.title)
	st.parentID = parentCanonicalID
	st.rootID = parentRootID
	if isDeferredCLISessionID(sid) {
		st.remoteSessionID = ""
		if parentRemoteID != "" {
			st.forkSourceSessionID = parentRemoteID
			st.forkPending = true
		}
	} else {
		st.remoteSessionID = sid
		st.forkPending = false
	}
	st.updatedAt = time.Now().UTC().Format(time.RFC3339)
	d.notifyStateChangedLocked()
	d.mu.Unlock()
	return sid, nil
}

// SendUserCascadeMessage serializes turns per session, stages the 0700 per-worker
// opencode.json, resolves the member exec token in memory, prepends turn-1
// <agent_instructions>, and starts an asynchronous OpenCode turn.
func (d *Driver) SendUserCascadeMessage(ctx context.Context, params lsclient.SendMessageParams) error {
	tr, err := d.liveTransport()
	if err != nil {
		return err
	}
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	convID := strings.TrimSpace(params.CascadeID)
	if convID == "" {
		return errors.New("opencode: cascadeId is required")
	}

	promptText := params.Prompt
	if trimmed := strings.TrimSpace(promptText); params.Swarm && !strings.HasPrefix(trimmed, "/swarm") {
		promptText = "/swarm " + trimmed
	}

	var (
		canonicalID     string
		fariScope       string
		remoteOnly      bool
		readOnly        bool
		waitKillGen     uint64
		haveWaitKillGen bool
	)
	// Per-session turn serialization: wait cleanly until any active turn
	// (including its terminal event emission) finishes before claiming the slot.
	for {
		d.mu.Lock()
		if d.closed.Load() {
			d.mu.Unlock()
			return ErrClosed
		}
		st := d.getOrCreateSessionLocked(convID)
		if !haveWaitKillGen {
			waitKillGen = st.killGen
			haveWaitKillGen = true
		} else if st.killGen != waitKillGen {
			d.mu.Unlock()
			return context.Canceled
		}

		if !st.turnBusy {
			st.turnBusy = true
			st.turnCanceled = false
			st.killed = false
			canonicalID = st.id
			fariScope = st.fariScope
			remoteOnly = st.remoteOnly
			readOnly = st.readOnly || isStrictPolicy(d.cfg.ApprovalPolicy)
			d.mu.Unlock()
			break
		}

		ch := d.stateCh
		d.mu.Unlock()

		select {
		case <-ch:
		case <-d.closedCh:
			return ErrClosed
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	releaseBusyOnPrepErr := func() {
		d.mu.Lock()
		if cur := d.sessions[canonicalID]; cur != nil {
			cur.turnBusy = false
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
	}

	mcpURL := d.cfg.MCPURL
	var extraEnv map[string]string
	var execToken string
	if fariScope != "" {
		execToken, err = d.cfg.FariTaskToken(fariScope)
		if err != nil {
			releaseBusyOnPrepErr()
			return err
		}
	} else if remoteOnly {
		mcpURL = ""
		extraEnv = map[string]string{"NECTERE_MCP_URL": "", "NECTERE_EXEC_TOKEN": ""}
	} else if d.cfg.ExecTokenResolver != nil {
		execToken = strings.TrimSpace(d.cfg.ExecTokenResolver(canonicalID))
	}
	workerBearer := execToken != ""
	workerConfigDir, scopeErr := d.prepareWorkerConfigDir(canonicalID, mcpURL, readOnly)
	if scopeErr != nil {
		releaseBusyOnPrepErr()
		return scopeErr
	}

	nowStr := time.Now().UTC().Format(time.RFC3339)
	startCtx, startCancel := context.WithCancel(ctx)

	d.mu.Lock()
	if d.closed.Load() {
		if cur := d.sessions[canonicalID]; cur != nil {
			cur.turnBusy = false
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
		startCancel()
		cleanupWorkerConfigDir(workerConfigDir)
		return ErrClosed
	}
	cur := d.sessions[canonicalID]
	if cur == nil || cur.killed || cur.turnCanceled {
		if cur != nil {
			cur.turnBusy = false
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
		startCancel()
		cleanupWorkerConfigDir(workerConfigDir)
		return context.Canceled
	}

	swarmID := cur.swarmID
	memberName := cur.memberName
	prevStatus := cur.status
	prevTurnID := cur.activeTurnID
	prevModel := cur.model

	model := firstNonEmpty(strings.TrimSpace(params.PlanModel), cur.model)
	workDir := firstNonEmpty(cur.workDir, d.cfg.WorkspaceDir)
	readOnly = cur.readOnly || isStrictPolicy(d.cfg.ApprovalPolicy)

	effectivePrompt := promptText
	markInstructionsSent := false
	if !cur.instructionsSent && strings.TrimSpace(cur.instructions) != "" {
		effectivePrompt = "<agent_instructions>\n" + strings.TrimSpace(cur.instructions) + "\n</agent_instructions>\n\n" + promptText
		markInstructionsSent = true
	}

	var (
		targetSessionID string
		useFork         bool
	)
	if cur.forkPending && cur.forkSourceSessionID != "" {
		targetSessionID = cur.forkSourceSessionID
		useFork = true
	} else {
		targetSessionID = cur.remoteSessionID
		useFork = false
	}

	cur.turnGen++
	turnGen := cur.turnGen
	turnID := fmt.Sprintf("turn-%d", turnGen)
	tracker := harness.NewTurnStreamTracker(turnID)

	cur.loaded = true
	cur.running = true
	cur.status = "CASCADE_RUN_STATUS_RUNNING"
	cur.lastError = ""
	cur.activeTurnID = turnID
	cur.activeCancel = startCancel
	cur.activeStream = nil
	cur.activeTracker = tracker
	cur.workerBearer = workerBearer
	cur.workerConfigDir = workerConfigDir
	if d.workerDirs == nil {
		d.workerDirs = make(map[string]struct{})
	}
	d.workerDirs[workerConfigDir] = struct{}{}
	if model != "" {
		cur.model = model
	}
	cur.updatedAt = nowStr

	userID := firstNonEmpty(params.ClientMessageID, fmt.Sprintf("user-%d", len(cur.items)+1))
	cur.upsertItem(harness.TranscriptItem{
		ID:        userID,
		Role:      "user",
		Kind:      "userMessage",
		Text:      promptText,
		Status:    "completed",
		Timestamp: nowStr,
	})
	d.wg.Add(1)
	d.notifyStateChangedLocked()
	d.mu.Unlock()

	handedOff := false
	defer func() {
		startCancel()
		if !handedOff {
			d.wg.Done()
		}
	}()

	// Emit pre_turn off-lock strictly BEFORE StartTurn dispatches to the
	// transport so pre_turn happens-before any ACP session/request_permission,
	// streamed frame, StartTurn error, or CancelCascadeInvocation terminal event.
	d.emitTurnEvent(d.newOpenCodeTurnEvent(canonicalID, swarmID, memberName, turnID, harness.TurnEventTurnStart, workerBearer))

	stream, err := tr.StartTurn(startCtx, TurnRequest{
		SessionID:      targetSessionID,
		Fork:           useFork,
		Prompt:         effectivePrompt,
		Model:          model,
		WorkDir:        workDir,
		ReadOnly:       readOnly,
		ApprovalPolicy: d.cfg.ApprovalPolicy,
		MCPURL:         mcpURL,
		ExtraEnv:       extraEnv,
		ExecToken:      execToken,
		ConfigDir:      workerConfigDir,
	})
	if err != nil {
		isRL := d.handleRateLimit("turn/start", err)
		wasCanceled := errors.Is(err, context.Canceled) || d.closed.Load()
		d.mu.Lock()
		if cur := d.sessions[canonicalID]; cur == nil || cur.turnGen != turnGen || cur.killed || cur.turnCanceled {
			wasCanceled = true
		}
		d.mu.Unlock()
		if tracker.MarkTerminal() {
			if wasCanceled {
				d.emitTurnEvent(d.newOpenCodeTurnEvent(canonicalID, swarmID, memberName, turnID, harness.TurnEventCanceled, workerBearer))
			} else {
				errClass, sig := classifyOpenCodeError(err.Error(), isRL, "turn_start_error")
				ev := d.newOpenCodeTurnEvent(canonicalID, swarmID, memberName, turnID, harness.TurnEventError, workerBearer)
				ev.IsError = true
				ev.ErrorClass = errClass
				ev.Signal = sig
				d.emitTurnEvent(ev)
			}
		}
		d.mu.Lock()
		if cur := d.sessions[canonicalID]; cur != nil && cur.turnGen == turnGen {
			cur.running = false
			cur.turnBusy = false
			cur.status = firstNonEmpty(prevStatus, "CASCADE_RUN_STATUS_IDLE")
			if cur.status == "CASCADE_RUN_STATUS_RUNNING" {
				cur.status = "CASCADE_RUN_STATUS_IDLE"
			}
			cur.activeTurnID = prevTurnID
			cur.activeCancel = nil
			cur.activeStream = nil
			cur.activeTracker = nil
			cur.model = prevModel
			if !wasCanceled {
				cur.lastError = err.Error()
			}
			if idx, ok := cur.itemIndex[userID]; ok && idx == len(cur.items)-1 {
				cur.items = cur.items[:idx]
				delete(cur.itemIndex, userID)
			}
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
		return err
	}

	turnCtx, turnCancel := context.WithCancel(context.Background())

	d.mu.Lock()
	closedNow := d.closed.Load()
	cur = d.sessions[canonicalID]
	if closedNow || cur == nil || !cur.running || cur.killed || cur.turnCanceled || cur.turnGen != turnGen {
		d.mu.Unlock()
		turnCancel()
		_ = stream.Close()
		if tracker.MarkTerminal() {
			d.emitTurnEvent(d.newOpenCodeTurnEvent(canonicalID, swarmID, memberName, turnID, harness.TurnEventCanceled, workerBearer))
		}
		d.mu.Lock()
		if cur := d.sessions[canonicalID]; cur != nil && cur.turnGen == turnGen {
			cur.running = false
			cur.turnBusy = false
			cur.status = "CASCADE_RUN_STATUS_IDLE"
			cur.activeCancel = nil
			cur.activeStream = nil
			cur.activeTracker = nil
			cur.pendingPerms = make(map[uint32]*pendingPermission)
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
		if closedNow {
			return ErrClosed
		}
		return nil
	}
	if markInstructionsSent {
		cur.instructionsSent = true
	}
	cur.activeCancel = turnCancel
	cur.activeStream = stream
	cur.activeTracker = tracker
	handedOff = true
	d.mu.Unlock()

	go d.pumpTurnStream(canonicalID, swarmID, memberName, turnGen, turnID, workerBearer, tracker, turnCtx, turnCancel, stream)
	return nil
}

func (d *Driver) pumpTurnStream(
	convID string,
	swarmID string,
	memberName string,
	turnGen uint64,
	turnID string,
	workerBearer bool,
	tracker *harness.TurnStreamTracker,
	turnCtx context.Context,
	turnCancel context.CancelFunc,
	stream TurnStream,
) {
	defer d.wg.Done()
	defer turnCancel()
	defer func() { _ = stream.Close() }()

	var (
		currentAssistantID string
		lastAssistantText  string
		streamedBuf        strings.Builder
		gotAssistantInTurn bool
		sawResultUsage     bool
		sawSystemStartup   bool
		sawCleanStepStop   bool
		rateLimitHandled   bool
		seenUsageIDs       = make(map[string]struct{})
	)

	for {
		ev, err := stream.Next(turnCtx)
		if err != nil {
			// Invoke handleRateLimit BEFORE locking d.mu and notifying idle waiters so
			// WaitForConversationFullyIdle callers always observe updated callbacks and
			// invalidated model caches immediately upon wakeup.
			var isRL bool
			if !rateLimitHandled && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, context.Canceled) {
				if lsclient.IsRateLimitErr(err) || isRateLimitText(err.Error()) {
					isRL = true
					d.handleRateLimit("turn", err)
				}
			}

			var wasCanceled bool
			d.mu.Lock()
			if st := d.sessions[convID]; st != nil && st.turnGen == turnGen {
				wasCanceled = st.killed || st.turnCanceled || d.closed.Load() || errors.Is(err, context.Canceled)
			} else {
				wasCanceled = true
			}
			d.mu.Unlock()

			// Emit terminal turn boundary off-lock BEFORE setting st.running=false
			// and waking WaitForConversationFullyIdle.
			baseEv := d.newOpenCodeTurnEvent(convID, swarmID, memberName, turnID, "", workerBearer)
			switch {
			case wasCanceled:
				if eofEv, ok := tracker.EOFEvent(baseEv, false, true); ok {
					d.emitTurnEvent(eofEv)
				}
			case errors.Is(err, io.EOF):
				// OpenCode CLI (`opencode run --format json`) completes turns
				// via `step_finish{reason:"stop"}` followed by clean EOF rather
				// than a separate "result" frame. Distinguish clean completion
				// (UnexpectedEOF=false -> PhasePostTurn) from abrupt mid-turn
				// EOF (UnexpectedEOF=true -> PhaseInterrupted).
				if eofEv, ok := tracker.EOFEvent(baseEv, !sawCleanStepStop, false); ok {
					if eofEv.UnexpectedEOF {
						eofEv.ErrorClass = "unexpected_eof"
					}
					d.emitTurnEvent(eofEv)
				}
			case errors.Is(err, io.ErrUnexpectedEOF):
				if eofEv, ok := tracker.EOFEvent(baseEv, true, false); ok {
					eofEv.ErrorClass = "transport_eof"
					d.emitTurnEvent(eofEv)
				}
			default:
				if tracker.MarkTerminal() {
					errClass, sig := classifyOpenCodeError(err.Error(), isRL || rateLimitHandled || lsclient.IsRateLimitErr(err), "stream_error")
					baseEv.Kind = harness.TurnEventError
					baseEv.IsError = true
					baseEv.ErrorClass = errClass
					baseEv.Signal = sig
					d.emitTurnEvent(baseEv)
				}
			}

			// Ensure Turn 1's stream (and subprocess group) is fully closed
			// BEFORE releasing turnBusy so a queued Turn 2 cannot overlap
			// StartTurn while Turn 1's stream is still closing.
			_ = stream.Close()

			d.mu.Lock()
			if st := d.sessions[convID]; st != nil && st.turnGen == turnGen {
				if !errors.Is(err, io.EOF) && !errors.Is(err, context.Canceled) && !st.killed && !st.turnCanceled && st.lastError == "" {
					st.lastError = err.Error()
				}
				st.running = false
				st.turnBusy = false
				st.status = "CASCADE_RUN_STATUS_IDLE"
				st.activeCancel = nil
				st.activeStream = nil
				st.activeTracker = nil
				st.pendingPerms = make(map[uint32]*pendingPermission)
				st.completedTurns[turnID] = true
				st.updatedAt = time.Now().UTC().Format(time.RFC3339)
				d.notifyStateChangedLocked()
			}
			d.mu.Unlock()
			return
		}

		// Handle stream-level rate-limit error events before setting st.lastError and
		// notifying waiters (important when returnOnError=true).
		var evIsRateLimit bool
		if ev.Type == "error" || (ev.Type == "result" && ev.IsError) || (ev.Type == "system" && ev.IsError) {
			errMsg := firstNonEmpty(ev.ErrorMessage, ev.Text)
			if errMsg != "" && isRateLimitText(errMsg) {
				evIsRateLimit = true
				if d.handleRateLimit("stream", &RateLimitError{
					Method:  "stream",
					Code:    http.StatusTooManyRequests,
					Message: errMsg,
				}) {
					rateLimitHandled = true
				}
			}
		}

		nowStr := firstNonEmpty(ev.Timestamp, time.Now().UTC().Format(time.RFC3339))
		var emitEv *harness.DriverTurnEvent

		d.mu.Lock()
		st := d.sessions[convID]
		if st == nil || st.turnGen != turnGen || st.turnCanceled || st.killed || d.closed.Load() {
			d.mu.Unlock()
			baseEv := d.newOpenCodeTurnEvent(convID, swarmID, memberName, turnID, "", workerBearer)
			if eofEv, ok := tracker.EOFEvent(baseEv, false, true); ok {
				d.emitTurnEvent(eofEv)
			}
			_ = stream.Close()
			d.mu.Lock()
			if cur := d.sessions[convID]; cur != nil && cur.turnGen == turnGen {
				cur.running = false
				cur.turnBusy = false
				cur.status = "CASCADE_RUN_STATUS_IDLE"
				cur.activeCancel = nil
				cur.activeStream = nil
				cur.activeTracker = nil
				cur.pendingPerms = make(map[uint32]*pendingPermission)
				cur.updatedAt = time.Now().UTC().Format(time.RFC3339)
				d.notifyStateChangedLocked()
			}
			d.mu.Unlock()
			return
		}
		st.updatedAt = nowStr

		if sid := strings.TrimSpace(ev.SessionID); sid != "" {
			if st.remoteSessionID == "" || st.forkPending || strings.HasPrefix(sid, "ses_") {
				st.remoteSessionID = sid
				st.forkPending = false
				if d.sessionAliases == nil {
					d.sessionAliases = make(map[string]string)
				}
				d.sessionAliases[sid] = st.id
			}
		}

		switch ev.Type {
		case "system":
			sawCleanStepStop = false
			if ev.Model != "" && st.model == "" {
				st.model = ev.Model
			}
			if ev.IsError {
				errMsg := firstNonEmpty(ev.ErrorMessage, ev.Text, "opencode system error")
				st.lastError = errMsg
				if tracker.MarkTerminal() {
					errClass, sig := classifyOpenCodeError(errMsg, evIsRateLimit, "system_error")
					out := d.newOpenCodeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventSystem, workerBearer)
					out.CallOrItemID = "system_error"
					out.IsError = true
					out.ErrorClass = errClass
					out.Signal = sig
					emitEv = &out
				}
			} else if !sawSystemStartup {
				sawSystemStartup = true
				out := d.newOpenCodeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventSystem, workerBearer)
				out.CallOrItemID = "init"
				emitEv = &out
			}
			d.notifyStateChangedLocked()

		case "thinking":
			sawCleanStepStop = false
			if ev.Text != "" {
				thinkID := firstNonEmpty(ev.ItemID, fmt.Sprintf("think-%d", turnGen))
				if ev.IsDelta {
					st.appendItemDelta(thinkID, "assistant", "thinking", ev.Text)
				} else {
					st.upsertItem(harness.TranscriptItem{
						ID:        thinkID,
						Role:      "assistant",
						Kind:      "thinking",
						Text:      ev.Text,
						Status:    "completed",
						Timestamp: nowStr,
					})
				}
				d.notifyStateChangedLocked()
			}

		case "assistant":
			sawCleanStepStop = false
			if ev.IsDelta {
				if currentAssistantID == "" {
					currentAssistantID = firstNonEmpty(ev.ItemID, fmt.Sprintf("asst-%d-%d", turnGen, len(st.items)+1))
				}
				streamedBuf.WriteString(ev.Text)
				lastAssistantText = streamedBuf.String()
				st.appendItemDelta(currentAssistantID, "assistant", "assistant", ev.Text)
				gotAssistantInTurn = true
			} else {
				trimmedEv := strings.TrimSpace(ev.Text)
				if currentAssistantID != "" && streamedBuf.Len() > 0 {
					trimmedBuf := strings.TrimSpace(streamedBuf.String())
					if idx, ok := st.itemIndex[currentAssistantID]; ok && idx >= 0 && idx < len(st.items) {
						if trimmedEv == trimmedBuf || trimmedEv == "" {
							st.items[idx].Status = "completed"
							lastAssistantText = st.items[idx].Text
						} else if strings.HasPrefix(ev.Text, streamedBuf.String()) {
							st.items[idx].Text = ev.Text
							st.items[idx].Status = "completed"
							st.lastReply = ev.Text
							lastAssistantText = ev.Text
						} else {
							st.items[idx].Status = "completed"
							newID := firstNonEmpty(ev.ItemID, fmt.Sprintf("asst-%d-%d", turnGen, len(st.items)+1))
							st.upsertItem(harness.TranscriptItem{
								ID:        newID,
								Role:      "assistant",
								Kind:      "assistant",
								Text:      ev.Text,
								Status:    firstNonEmpty(ev.Status, "completed"),
								Timestamp: nowStr,
							})
							if ev.Text != "" {
								st.lastReply = ev.Text
								lastAssistantText = ev.Text
							}
						}
					}
					currentAssistantID = ""
					streamedBuf.Reset()
				} else if trimmedEv != "" && lastAssistantText != "" && trimmedEv == strings.TrimSpace(lastAssistantText) {
					// Duplicate consolidated assistant message in the same turn segment.
				} else {
					itemID := firstNonEmpty(ev.ItemID, fmt.Sprintf("asst-%d-%d", turnGen, len(st.items)+1))
					st.upsertItem(harness.TranscriptItem{
						ID:        itemID,
						Role:      "assistant",
						Kind:      "assistant",
						Text:      ev.Text,
						Status:    firstNonEmpty(ev.Status, "completed"),
						Timestamp: nowStr,
					})
					if ev.Text != "" {
						st.lastReply = ev.Text
						lastAssistantText = ev.Text
					}
				}
				gotAssistantInTurn = true
			}
			d.notifyStateChangedLocked()

		case "tool_call", "tool_result":
			sawCleanStepStop = false
			if currentAssistantID != "" {
				if idx, ok := st.itemIndex[currentAssistantID]; ok && idx >= 0 && idx < len(st.items) {
					st.items[idx].Status = "completed"
				}
				currentAssistantID = ""
				streamedBuf.Reset()
			}
			lastAssistantText = ""
			callID := firstNonEmpty(ev.CallID, ev.ItemID, fmt.Sprintf("tool-%d-%d", turnGen, len(st.items)+1))
			status := firstNonEmpty(ev.Status, ev.Subtype)
			st.upsertItem(harness.TranscriptItem{
				ID:        callID,
				Role:      "tool",
				Kind:      ev.Type,
				ToolName:  ev.ToolName,
				Text:      ev.Text,
				Status:    status,
				Timestamp: nowStr,
			})
			if ev.IsError || isToolErrorStatus(status) {
				errClass, sig := classifyOpenCodeError(firstNonEmpty(ev.ErrorMessage, status), false, "tool_error")
				kind := harness.TurnEventToolCall
				if ev.Type == "tool_result" {
					kind = harness.TurnEventToolResult
				}
				out := d.newOpenCodeTurnEvent(convID, swarmID, memberName, turnID, kind, workerBearer)
				out.CallOrItemID = callID
				out.IsError = true
				out.ErrorClass = errClass
				out.Signal = sig
				emitEv = &out
			}
			d.notifyStateChangedLocked()

		case "step_finish":
			if ev.Usage != nil {
				addUsage := true
				if ev.ItemID != "" {
					if _, dup := seenUsageIDs[ev.ItemID]; dup {
						addUsage = false
					} else {
						seenUsageIDs[ev.ItemID] = struct{}{}
					}
				}
				if addUsage {
					u := *ev.Usage
					if u.ModelCalls == 0 {
						u.ModelCalls = 1
					}
					st.usage.Add(u)
				}
			}
			if currentAssistantID != "" {
				if idx, ok := st.itemIndex[currentAssistantID]; ok && idx >= 0 && idx < len(st.items) {
					st.items[idx].Status = "completed"
				}
				currentAssistantID = ""
				streamedBuf.Reset()
			}
			switch strings.ToLower(strings.TrimSpace(ev.Subtype)) {
			case "stop", "end_turn", "end-turn", "completed", "complete", "done", "finished":
				sawCleanStepStop = true
			case "tool-calls", "tool_calls", "continue":
				sawCleanStepStop = false
			}
			d.notifyStateChangedLocked()

		case "result":
			if ev.Usage != nil {
				addUsage := false
				if ev.ItemID != "" {
					if _, dup := seenUsageIDs[ev.ItemID]; !dup {
						seenUsageIDs[ev.ItemID] = struct{}{}
						addUsage = true
					}
				} else if !sawResultUsage {
					sawResultUsage = true
					addUsage = true
				}
				if addUsage {
					u := *ev.Usage
					if u.ModelCalls == 0 {
						u.ModelCalls = 1
					}
					st.usage.Add(u)
				}
			}
			if currentAssistantID != "" {
				if idx, ok := st.itemIndex[currentAssistantID]; ok && idx >= 0 && idx < len(st.items) {
					st.items[idx].Status = "completed"
				}
			}
			if ev.IsError {
				errMsg := firstNonEmpty(ev.ErrorMessage, ev.Text, "opencode turn failed")
				st.lastError = errMsg
				if tracker.MarkTerminal() {
					errClass, sig := classifyOpenCodeError(errMsg, evIsRateLimit, "turn_failed")
					out := d.newOpenCodeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventResult, workerBearer)
					out.IsError = true
					out.ErrorClass = errClass
					out.Signal = sig
					emitEv = &out
				}
			} else {
				if ev.Text != "" {
					if !gotAssistantInTurn {
						st.upsertItem(harness.TranscriptItem{
							ID:        fmt.Sprintf("asst-%d-result", turnGen),
							Role:      "assistant",
							Kind:      "assistant",
							Text:      ev.Text,
							Status:    "completed",
							Timestamp: nowStr,
						})
						st.lastReply = ev.Text
					} else if st.lastReply == "" {
						st.lastReply = ev.Text
					}
				}
				if tracker.MarkTerminal() {
					out := d.newOpenCodeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventResult, workerBearer)
					emitEv = &out
				}
			}
			d.notifyStateChangedLocked()

		case "canceled":
			if tracker.MarkTerminal() {
				out := d.newOpenCodeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventCanceled, workerBearer)
				emitEv = &out
			}
			d.notifyStateChangedLocked()

		case "error":
			errMsg := firstNonEmpty(ev.ErrorMessage, ev.Text, "opencode error")
			st.lastError = errMsg
			if tracker.MarkTerminal() {
				errClass, sig := classifyOpenCodeError(errMsg, evIsRateLimit, "opencode_error")
				out := d.newOpenCodeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventError, workerBearer)
				out.IsError = true
				out.ErrorClass = errClass
				out.Signal = sig
				emitEv = &out
			}
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()

		if emitEv != nil {
			d.emitTurnEvent(*emitEv)
		}
	}
}

func isToolErrorStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "error", "failed", "declined", "denied":
		return true
	default:
		return false
	}
}

// WaitForConversationFullyIdle blocks event-driven on stateCh until cascadeID
// becomes idle (or errors when returnOnError=true).
func (d *Driver) WaitForConversationFullyIdle(ctx context.Context, cascadeID string, returnOnError bool) (bool, error) {
	if _, err := d.liveTransport(); err != nil {
		return false, err
	}
	ctx = normalizeCtx(ctx)
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return false, errors.New("opencode: cascadeId is required")
	}

	for {
		d.mu.Lock()
		if d.closed.Load() {
			d.mu.Unlock()
			return false, ErrClosed
		}
		st := d.resolveSessionLocked(convID)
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

// GetAllCascadeTrajectories returns tracked session summaries.
func (d *Driver) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	if _, err := d.liveTransport(); err != nil {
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

// GetCascadeTrajectory returns a normalized snapshot for cascadeID.
func (d *Driver) GetCascadeTrajectory(ctx context.Context, cascadeID string) (*lsclient.TrajectorySnapshot, error) {
	if _, err := d.liveTransport(); err != nil {
		return nil, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return nil, errors.New("opencode: cascadeId is required")
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	st := d.resolveSessionLocked(convID)
	if st == nil {
		return nil, fmt.Errorf("opencode: session %q not found", convID)
	}
	return &lsclient.TrajectorySnapshot{
		CascadeID:    st.id,
		TrajectoryID: st.activeTurnID,
		Status:       st.status,
		LastReply:    st.lastReply,
		LastError:    st.lastError,
		StepCount:    int32(max(st.stepCount, uint32(len(st.items)))),
		WaitingSteps: st.waitingStepsSlice(),
	}, nil
}

// HandleAskQuestion returns an error when no interactive question step is pending.
func (d *Driver) HandleAskQuestion(_ context.Context, cascadeID, _ string, stepIndex uint32, _ []lsclient.AskQuestionEntry) error {
	if _, err := d.liveTransport(); err != nil {
		return err
	}
	return fmt.Errorf("opencode: pending user-input request step %d not found for %q", stepIndex, strings.TrimSpace(cascadeID))
}

// HandlePermission answers a pending ACP server-initiated permission request.
func (d *Driver) HandlePermission(ctx context.Context, cascadeID, _ string, stepIndex uint32, allow bool, scope string, _ string) error {
	tr, err := d.liveTransport()
	if err != nil {
		return err
	}
	ctx = normalizeCtx(ctx)
	convID := strings.TrimSpace(cascadeID)

	d.mu.Lock()
	st := d.resolveSessionLocked(convID)
	var canonicalID string
	var req *pendingPermission
	if st != nil {
		canonicalID = st.id
		req = st.pendingPerms[stepIndex]
		if req != nil {
			delete(st.pendingPerms, stepIndex)
			d.notifyStateChangedLocked()
		}
	}
	d.mu.Unlock()

	if req == nil {
		return fmt.Errorf("opencode: pending permission request step %d not found for %q", stepIndex, convID)
	}

	acpTr, ok := tr.(*ACPTransport)
	if !ok {
		return fmt.Errorf("opencode: permission response unsupported on non-ACP transport")
	}
	outcome := buildACPPermissionOutcome(req.waitingStep.PermissionSpec, allow, scope)
	if err := acpTr.Respond(ctx, req.rawID, map[string]any{"outcome": outcome}, nil); err != nil {
		d.mu.Lock()
		if cur := d.sessions[canonicalID]; cur != nil {
			cur.pendingPerms[stepIndex] = req
		}
		d.mu.Unlock()
		return err
	}
	return nil
}

func (d *Driver) handleACPServerRequest(rawID json.RawMessage, method string, params json.RawMessage) {
	acpTr, ok := d.tr.(*ACPTransport)
	if !ok {
		return
	}
	if method != "session/request_permission" {
		_ = acpTr.Respond(context.Background(), rawID, nil, &acpWireError{
			Code:    -32601,
			Message: fmt.Sprintf("opencode driver: unsupported server request %q", method),
		})
		return
	}
	var m map[string]any
	_ = json.Unmarshal(params, &m)
	if m == nil {
		m = map[string]any{}
	}
	sid := firstNonEmpty(strVal(m["sessionId"]), strVal(m["session_id"]), strVal(m["sessionID"]))
	if sid == "" {
		_ = acpTr.Respond(context.Background(), rawID, map[string]any{"outcome": map[string]any{"outcome": "cancelled"}}, nil)
		return
	}

	d.mu.Lock()
	if d.closed.Load() {
		d.mu.Unlock()
		return
	}
	st := d.resolveSessionLocked(sid)
	if st == nil || !st.running || st.turnCanceled || st.killed {
		d.mu.Unlock()
		_ = acpTr.Respond(context.Background(), rawID, map[string]any{"outcome": map[string]any{"outcome": "cancelled"}}, nil)
		return
	}
	stepIdx := st.nextWaitStep
	st.nextWaitStep++
	ws := lsclient.WaitingStep{
		ConversationID: st.id,
		TrajectoryID:   st.activeTurnID,
		StepIndex:      stepIdx,
		StepType:       "CORTEX_STEP_TYPE_RUN_COMMAND",
		Kind:           "permission",
		PermissionSpec: m,
		RawStep:        m,
	}
	st.pendingPerms[stepIdx] = &pendingPermission{
		rawID:       rawID,
		waitingStep: ws,
	}
	canonicalID, evSwarmID, evMemberName, evTurnID, evBearer := st.id, st.swarmID, st.memberName, ws.TrajectoryID, st.workerBearer
	d.notifyStateChangedLocked()
	d.mu.Unlock()

	// Emit off-lock synchronously on readLoop so the permission boundary is
	// visible before HandlePermission responses can advance session/prompt to
	// TurnEventResult, while pendingPerms is already queryable by observers.
	callID := firstNonEmpty(strVal(m["toolCallId"]), strVal(m["callId"]), strVal(m["callID"]), fmt.Sprintf("step-%d", stepIdx))
	if tc := jMap(m["toolCall"]); tc != nil && callID == fmt.Sprintf("step-%d", stepIdx) {
		callID = firstNonEmpty(strVal(tc["toolCallId"]), strVal(tc["id"]), callID)
	}
	ev := d.newOpenCodeTurnEvent(canonicalID, evSwarmID, evMemberName, evTurnID, harness.TurnEventRequestPermission, evBearer)
	ev.CallOrItemID = callID
	ev.Signal = "approval_required"
	d.emitTurnEvent(ev)
}

// CancelCascadeInvocation cancels the active turn (terminating the subprocess
// group via SIGTERM -> 2s -> SIGKILL or ACP session/cancel) and cleans up staged
// worker files when killed.
func (d *Driver) CancelCascadeInvocation(ctx context.Context, cascadeID string, killBackgroundTasks bool) error {
	tr, err := d.liveTransport()
	if err != nil {
		return err
	}
	ctx = normalizeCtx(ctx)
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return errors.New("opencode: cascadeId is required")
	}

	d.mu.Lock()
	st := d.resolveSessionLocked(convID)
	if st == nil {
		st = d.getOrCreateSessionLocked(convID)
	}
	targetSessionID := firstNonEmpty(st.remoteSessionID, st.id)
	cancel := st.activeCancel
	stream := st.activeStream
	workerDir := ""
	if killBackgroundTasks {
		workerDir = st.workerConfigDir
		st.workerConfigDir = ""
		delete(d.workerDirs, workerDir)
		st.killGen++
	}
	st.turnCanceled = true
	st.killed = killBackgroundTasks
	st.activeCancel = nil
	st.activeStream = nil
	st.pendingPerms = make(map[uint32]*pendingPermission)
	if !st.turnBusy {
		st.running = false
		st.status = "CASCADE_RUN_STATUS_IDLE"
		st.activeTracker = nil
	}
	st.updatedAt = time.Now().UTC().Format(time.RFC3339)
	d.notifyStateChangedLocked()
	d.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if stream != nil {
		_ = stream.Close()
	}
	_ = tr.CancelSession(ctx, targetSessionID)
	if workerDir != "" {
		cleanupWorkerConfigDir(workerDir)
	}
	return nil
}

// GetCascadeTokenUsage returns aggregated token counters for cascadeID.
func (d *Driver) GetCascadeTokenUsage(_ context.Context, cascadeID string) (*lsclient.TokenUsage, error) {
	if d == nil {
		return nil, ErrOffline
	}
	if d.closed.Load() {
		return nil, ErrClosed
	}
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return &lsclient.TokenUsage{}, nil
	}

	d.mu.Lock()
	st := d.resolveSessionLocked(convID)
	if st != nil && (st.usage.ModelCalls > 0 || st.usage.InputTokens > 0 || st.usage.OutputTokens > 0) {
		cp := st.usage
		d.mu.Unlock()
		return &cp, nil
	}
	d.mu.Unlock()

	if d.tr == nil {
		return nil, ErrOffline
	}
	return &lsclient.TokenUsage{}, nil
}
