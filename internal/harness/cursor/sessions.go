package cursor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type pendingPermission struct {
	rawID       json.RawMessage
	waitingStep lsclient.WaitingStep
}

type sessionState struct {
	id               string
	title            string
	agentName        string
	model            string
	workDir          string
	readOnly         bool
	remoteOnly       bool
	fariScope        string
	swarmID          string
	memberName       string
	instructions     string
	instructionsSent bool
	forkContext      string
	forkContextSent  bool
	workerConfigDir  string
	transcriptPath   string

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

func (d *Driver) getOrCreateSessionLocked(sessionID string) *sessionState {
	if d.sessions == nil {
		d.sessions = make(map[string]*sessionState)
	}
	st, ok := d.sessions[sessionID]
	if !ok {
		st = &sessionState{
			id:             sessionID,
			status:         "CASCADE_RUN_STATUS_IDLE",
			nextWaitStep:   1,
			itemIndex:      make(map[string]int),
			seenTurns:      make(map[string]struct{}),
			completedTurns: make(map[string]bool),
			pendingPerms:   make(map[uint32]*pendingPermission),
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

// StartCascade creates a new Cursor session via `agent create-chat` (or ACP `session/new`),
// delegating to ForkCascade whenever params.ForkFromID is non-empty.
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
	readOnly := d.isAgentReadOnly(params.AgentName, params.Tags)
	remoteOnly := harness.RemoteOnly(params.Tags)

	sid, err := tr.CreateSession(ctx, CreateSessionRequest{
		WorkDir:            workDir,
		Model:              model,
		SystemInstructions: instructions,
		MCPURL:             d.cfg.MCPURL,
	})
	if err != nil {
		d.handleRateLimit("create-chat", err)
		return "", err
	}
	sid = strings.TrimSpace(sid)
	if sid == "" {
		return "", errors.New("cursor: CreateSession returned empty session id")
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
	st.agentName = firstNonEmpty(params.AgentName, st.agentName)
	st.model = firstNonEmpty(model, st.model)
	st.workDir = firstNonEmpty(workDir, st.workDir)
	st.readOnly = readOnly
	st.remoteOnly = remoteOnly
	st.fariScope = harness.FariTaskScope(params.Tags)
	st.swarmID = firstNonEmpty(swarmID, st.swarmID)
	st.memberName = firstNonEmpty(memberName, st.memberName)
	st.instructions = firstNonEmpty(instructions, st.instructions)
	st.title = firstNonEmpty(params.Title, st.title)
	st.updatedAt = time.Now().UTC().Format(time.RFC3339)
	d.notifyStateChangedLocked()
	d.mu.Unlock()
	return sid, nil
}

const (
	maxForkContextItems = 24
	maxForkContextBytes = 16 << 10
)

// ForkCascade forks an existing Cursor session into an isolated child session.
// On ACP transports supporting `session/fork`, server-side history is forked
// natively; on headless CLI or older ACP servers (-32601), a fresh isolated
// session is created and bounded parent transcript context is carried into the
// child's first turn without mutating the parent session.
func (d *Driver) ForkCascade(ctx context.Context, params lsclient.StartCascadeParams) (string, error) {
	tr, err := d.liveTransport()
	if err != nil {
		return "", err
	}
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return "", err
	}
	parentID := strings.TrimSpace(params.ForkFromID)
	if parentID == "" {
		return "", errors.New("cursor: ForkFromID is required")
	}

	var (
		parentModel        string
		parentWorkDir      string
		parentAgentName    string
		parentInstructions string
		parentRootID       string
		parentFariScope    string
		parentReadOnly     bool
		parentRemoteOnly   bool
		parentItems        []harness.TranscriptItem
	)
	d.mu.Lock()
	if parent, ok := d.sessions[parentID]; ok && parent != nil {
		parentModel = parent.model
		parentWorkDir = parent.workDir
		parentAgentName = parent.agentName
		parentInstructions = parent.instructions
		parentRootID = parent.rootID
		parentFariScope = parent.fariScope
		parentReadOnly = parent.readOnly
		parentRemoteOnly = parent.remoteOnly
		limit := len(parent.items)
		if params.ForkStepIndex > 0 && int(params.ForkStepIndex) < limit {
			limit = int(params.ForkStepIndex)
		}
		if limit > 0 {
			parentItems = slices.Clone(parent.items[:limit])
		}
	}
	d.mu.Unlock()

	workDir := firstWorkspaceDir(params.WorkspaceURIs, firstNonEmpty(parentWorkDir, d.cfg.WorkspaceDir))
	model := firstNonEmpty(strings.TrimSpace(params.RequestedModel), parentModel)
	agentName := firstNonEmpty(strings.TrimSpace(params.AgentName), parentAgentName)
	instructions := firstNonEmpty(d.resolveAgentInstructions(params.AgentName), parentInstructions)
	// Security monotonicity: a fork can tighten to read-only, never relax a read-only parent.
	readOnly := d.isAgentReadOnly(params.AgentName, params.Tags) || parentReadOnly || isStrictPolicy(d.cfg.ApprovalPolicy)
	remoteOnly := harness.RemoteOnly(params.Tags) || parentRemoteOnly
	fariScope := firstNonEmpty(harness.FariTaskScope(params.Tags), parentFariScope)

	createReq := CreateSessionRequest{
		WorkDir:            workDir,
		Model:              model,
		SystemInstructions: instructions,
		MCPURL:             d.cfg.MCPURL,
	}

	var (
		sid        string
		nativeFork bool
	)
	if ft, ok := tr.(ForkTransport); ok {
		sid, nativeFork, err = ft.ForkSession(ctx, ForkSessionRequest{
			CreateSessionRequest: createReq,
			ForkFromID:           parentID,
			ForkStepIndex:        params.ForkStepIndex,
		})
	} else {
		sid, err = tr.CreateSession(ctx, createReq)
	}
	if err != nil {
		d.handleRateLimit("session/fork", err)
		return "", err
	}
	sid = strings.TrimSpace(sid)
	if sid == "" {
		return "", errors.New("cursor: ForkSession returned empty session id")
	}
	if err := ctx.Err(); err != nil {
		_ = tr.CancelSession(context.Background(), sid)
		return "", err
	}

	forkContext := ""
	if !nativeFork {
		forkContext = formatForkedContextPreamble(parentID, parentItems)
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
	st.agentName = firstNonEmpty(agentName, st.agentName)
	st.model = firstNonEmpty(model, st.model)
	st.workDir = firstNonEmpty(workDir, st.workDir)
	st.readOnly = readOnly
	st.remoteOnly = remoteOnly
	st.fariScope = fariScope
	st.swarmID = firstNonEmpty(swarmID, st.swarmID)
	st.memberName = firstNonEmpty(memberName, st.memberName)
	st.instructions = firstNonEmpty(instructions, st.instructions)
	st.forkContext = forkContext
	st.forkContextSent = forkContext == ""
	st.title = firstNonEmpty(params.Title, st.title)
	st.parentID = parentID
	st.rootID = firstNonEmpty(parentRootID, parentID)
	st.updatedAt = time.Now().UTC().Format(time.RFC3339)
	d.notifyStateChangedLocked()
	d.mu.Unlock()
	return sid, nil
}

func formatForkedContextPreamble(parentID string, items []harness.TranscriptItem) string {
	if len(items) == 0 {
		return ""
	}
	start := 0
	if len(items) > maxForkContextItems {
		start = len(items) - maxForkContextItems
	}
	var b strings.Builder
	fmt.Fprintf(&b, "<forked_context parent_session=%q>\n", parentID)
	written := 0
	for _, item := range items[start:] {
		txt := strings.TrimSpace(item.Text)
		if txt == "" {
			continue
		}
		role := firstNonEmpty(item.Role, item.Kind, "event")
		line := fmt.Sprintf("[%s] %s\n", role, txt)
		if b.Len()+len(line)+len("</forked_context>") > maxForkContextBytes {
			break
		}
		b.WriteString(line)
		written++
	}
	if written == 0 {
		return ""
	}
	b.WriteString("</forked_context>")
	return b.String()
}

// SendUserCascadeMessage stages the 0700 per-worker CURSOR_CONFIG_DIR/mcp.json,
// resolves the member exec token in memory, and starts an asynchronous Cursor turn.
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
		return errors.New("cursor: cascadeId is required")
	}

	promptText := params.Prompt
	if trimmed := strings.TrimSpace(promptText); params.Swarm && !strings.HasPrefix(trimmed, "/swarm") {
		promptText = "/swarm " + trimmed
	}

	// Per-session turn serialization: wait until any active turn (including its
	// terminal event emission) finishes before claiming the next turn slot.
	var (
		waitKillGen     uint64
		haveWaitKillGen bool
	)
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
		if cur := d.sessions[convID]; cur != nil {
			cur.turnBusy = false
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
	}

	execToken, err := d.resolveExecToken(convID)
	if err != nil {
		releaseBusyOnPrepErr()
		return err
	}
	workerConfigDir, scopeErr := d.prepareWorkerConfigDir(convID, execToken)
	if scopeErr != nil {
		releaseBusyOnPrepErr()
		return scopeErr
	}

	nowStr := time.Now().UTC().Format(time.RFC3339)
	startCtx, startCancel := context.WithCancel(ctx)

	d.mu.Lock()
	if d.closed.Load() {
		if cur := d.sessions[convID]; cur != nil {
			cur.turnBusy = false
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
		startCancel()
		cleanupWorkerConfigDir(workerConfigDir)
		return ErrClosed
	}
	st := d.getOrCreateSessionLocked(convID)
	if st.turnCanceled || st.killed {
		st.turnBusy = false
		d.notifyStateChangedLocked()
		d.mu.Unlock()
		startCancel()
		cleanupWorkerConfigDir(workerConfigDir)
		return context.Canceled
	}
	prevStatus := st.status
	prevTurnID := st.activeTurnID
	prevModel := st.model

	model := firstNonEmpty(strings.TrimSpace(params.PlanModel), st.model)
	workDir := firstNonEmpty(st.workDir, d.cfg.WorkspaceDir)
	readOnly := st.readOnly || isStrictPolicy(d.cfg.ApprovalPolicy)

	effectivePrompt := promptText
	markInstructionsSent := false
	markForkContextSent := false
	var prefixParts []string
	if !st.instructionsSent && strings.TrimSpace(st.instructions) != "" {
		prefixParts = append(prefixParts, "<agent_instructions>\n"+strings.TrimSpace(st.instructions)+"\n</agent_instructions>")
		markInstructionsSent = true
	}
	if !st.forkContextSent && strings.TrimSpace(st.forkContext) != "" {
		prefixParts = append(prefixParts, strings.TrimSpace(st.forkContext))
		markForkContextSent = true
	}
	if len(prefixParts) > 0 {
		effectivePrompt = strings.Join(prefixParts, "\n\n") + "\n\n" + promptText
	}

	st.turnGen++
	turnGen := st.turnGen
	turnID := fmt.Sprintf("turn-%d", turnGen)
	tracker := harness.NewTurnStreamTracker(turnID)
	swarmID := st.swarmID
	memberName := st.memberName

	st.loaded = true
	st.running = true
	st.status = "CASCADE_RUN_STATUS_RUNNING"
	st.lastError = ""
	st.activeTurnID = turnID
	st.activeCancel = startCancel
	st.activeStream = nil
	st.activeTracker = tracker
	st.workerConfigDir = workerConfigDir
	if model != "" {
		st.model = model
	}
	st.updatedAt = nowStr

	userID := firstNonEmpty(params.ClientMessageID, fmt.Sprintf("user-%d", len(st.items)+1))
	st.upsertItem(harness.TranscriptItem{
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
	d.emitTurnEvent(d.newCursorTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventTurnStart))

	stream, err := tr.StartTurn(startCtx, TurnRequest{
		SessionID:      convID,
		Prompt:         effectivePrompt,
		Model:          model,
		WorkDir:        workDir,
		ReadOnly:       readOnly,
		ApprovalPolicy: d.cfg.ApprovalPolicy,
		MCPURL:         d.cfg.MCPURL,
		ExecToken:      execToken,
		ConfigDir:      workerConfigDir,
	})
	if err != nil {
		isRL := d.handleRateLimit("turn/start", err)
		wasCanceled := errors.Is(err, context.Canceled) || d.closed.Load()
		d.mu.Lock()
		if cur := d.sessions[convID]; cur == nil || cur.turnGen != turnGen || cur.killed || cur.turnCanceled {
			wasCanceled = true
		}
		d.mu.Unlock()
		if tracker.MarkTerminal() {
			if wasCanceled {
				d.emitTurnEvent(d.newCursorTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventCanceled))
			} else {
				errClass, sig := classifyCursorError(err.Error(), isRL, "turn_start_error")
				ev := d.newCursorTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventError)
				ev.IsError = true
				ev.ErrorClass = errClass
				ev.Signal = sig
				d.emitTurnEvent(ev)
			}
		}
		d.mu.Lock()
		if cur := d.sessions[convID]; cur != nil && cur.turnGen == turnGen {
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
	cur := d.sessions[convID]
	if closedNow || cur == nil || cur.killed || cur.turnCanceled || cur.turnGen != turnGen {
		d.mu.Unlock()
		turnCancel()
		_ = stream.Close()
		if tracker.MarkTerminal() {
			d.emitTurnEvent(d.newCursorTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventCanceled))
		}
		d.mu.Lock()
		if cur := d.sessions[convID]; cur != nil && cur.turnGen == turnGen {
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
	if markForkContextSent {
		cur.forkContextSent = true
	}
	cur.activeCancel = turnCancel
	cur.activeStream = stream
	cur.activeTracker = tracker
	handedOff = true
	d.mu.Unlock()

	go d.pumpTurnStream(convID, swarmID, memberName, turnGen, turnID, tracker, turnCtx, turnCancel, stream)
	return nil
}

func (d *Driver) pumpTurnStream(
	convID string,
	swarmID string,
	memberName string,
	turnGen uint64,
	turnID string,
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
	)

	for {
		ev, err := stream.Next(turnCtx)
		if err != nil {
			var rateErr error
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, context.Canceled) {
				if lsclient.IsRateLimitErr(err) || isRateLimitText(err.Error()) {
					rateErr = err
				}
			}
			if rateErr != nil {
				d.handleRateLimit("turn", rateErr)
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
			// and notifying idle waiters.
			baseEv := d.newCursorTurnEvent(convID, swarmID, memberName, turnID, "")
			switch {
			case wasCanceled:
				if eofEv, ok := tracker.EOFEvent(baseEv, false, true); ok {
					d.emitTurnEvent(eofEv)
				}
			case errors.Is(err, io.EOF):
				if eofEv, ok := tracker.EOFEvent(baseEv, true, false); ok {
					eofEv.ErrorClass = "unexpected_eof"
					d.emitTurnEvent(eofEv)
				}
			case errors.Is(err, io.ErrUnexpectedEOF):
				if eofEv, ok := tracker.EOFEvent(baseEv, true, false); ok {
					eofEv.ErrorClass = "transport_eof"
					d.emitTurnEvent(eofEv)
				}
			default:
				if tracker.MarkTerminal() {
					errClass, sig := classifyCursorError(err.Error(), rateErr != nil || lsclient.IsRateLimitErr(err), "stream_error")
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

		nowStr := firstNonEmpty(ev.Timestamp, time.Now().UTC().Format(time.RFC3339))
		var rateLimitMsg string
		var emitEv *harness.DriverTurnEvent

		d.mu.Lock()
		st := d.sessions[convID]
		if st == nil || st.turnGen != turnGen || st.turnCanceled || st.killed || d.closed.Load() {
			d.mu.Unlock()
			baseEv := d.newCursorTurnEvent(convID, swarmID, memberName, turnID, "")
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

		switch ev.Type {
		case "system":
			if ev.TranscriptPath != "" {
				st.transcriptPath = ev.TranscriptPath
			}
			if ev.Model != "" && st.model == "" {
				st.model = ev.Model
			}
			if ev.IsError {
				errMsg := firstNonEmpty(ev.ErrorMessage, ev.Text, "cursor system error")
				st.lastError = errMsg
				if isRateLimitText(errMsg) {
					rateLimitMsg = errMsg
				}
				if tracker.MarkTerminal() {
					errClass, sig := classifyCursorError(errMsg, rateLimitMsg != "", "system_error")
					out := d.newCursorTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventSystem)
					out.CallOrItemID = "system_error"
					out.IsError = true
					out.ErrorClass = errClass
					out.Signal = sig
					emitEv = &out
				}
			} else if !sawSystemStartup {
				sawSystemStartup = true
				out := d.newCursorTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventSystem)
				out.CallOrItemID = "init"
				emitEv = &out
			}
			d.notifyStateChangedLocked()

		case "thinking":
			if ev.Text != "" {
				thinkID := fmt.Sprintf("think-%d", turnGen)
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

		case "tool_call":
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
				Kind:      "tool_call",
				ToolName:  ev.ToolName,
				Text:      ev.Text,
				Status:    status,
				Timestamp: nowStr,
			})
			if ev.IsError || isToolErrorStatus(status) {
				errClass, sig := classifyCursorError(firstNonEmpty(ev.ErrorMessage, status), false, "tool_error")
				out := d.newCursorTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventToolCall)
				out.CallOrItemID = callID
				out.IsError = true
				out.ErrorClass = errClass
				out.Signal = sig
				emitEv = &out
			}
			d.notifyStateChangedLocked()

		case "tool_result":
			callID := firstNonEmpty(ev.CallID, ev.ItemID, fmt.Sprintf("toolres-%d-%d", turnGen, len(st.items)+1))
			status := firstNonEmpty(ev.Status, ev.Subtype, "completed")
			if ev.IsError && status == "completed" {
				status = "error"
			}
			st.upsertItem(harness.TranscriptItem{
				ID:        callID,
				Role:      "tool",
				Kind:      "tool_result",
				ToolName:  ev.ToolName,
				Text:      ev.Text,
				Status:    status,
				Timestamp: nowStr,
			})
			if ev.IsError || isToolErrorStatus(status) {
				errClass, sig := classifyCursorError(firstNonEmpty(ev.ErrorMessage, status), false, "tool_error")
				out := d.newCursorTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventToolResult)
				out.CallOrItemID = callID
				out.IsError = true
				out.ErrorClass = errClass
				out.Signal = sig
				emitEv = &out
			}
			d.notifyStateChangedLocked()

		case "result":
			if ev.Usage != nil && !sawResultUsage {
				sawResultUsage = true
				u := *ev.Usage
				if u.ModelCalls == 0 {
					u.ModelCalls = 1
				}
				st.usage.Add(u)
			}
			if currentAssistantID != "" {
				if idx, ok := st.itemIndex[currentAssistantID]; ok && idx >= 0 && idx < len(st.items) {
					st.items[idx].Status = "completed"
				}
			}
			if ev.IsError {
				errMsg := firstNonEmpty(ev.ErrorMessage, ev.Text, "cursor turn failed")
				st.lastError = errMsg
				if isRateLimitText(errMsg) {
					rateLimitMsg = errMsg
				}
				if tracker.MarkTerminal() {
					errClass, sig := classifyCursorError(errMsg, rateLimitMsg != "", "turn_failed")
					out := d.newCursorTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventResult)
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
					out := d.newCursorTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventResult)
					emitEv = &out
				}
			}
			d.notifyStateChangedLocked()

		case "canceled":
			if tracker.MarkTerminal() {
				out := d.newCursorTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventCanceled)
				emitEv = &out
			}
			d.notifyStateChangedLocked()

		case "error":
			errMsg := firstNonEmpty(ev.ErrorMessage, ev.Text, "cursor error")
			st.lastError = errMsg
			if isRateLimitText(errMsg) {
				rateLimitMsg = errMsg
			}
			if tracker.MarkTerminal() {
				errClass, sig := classifyCursorError(errMsg, rateLimitMsg != "", "cursor_error")
				out := d.newCursorTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventError)
				out.IsError = true
				out.ErrorClass = errClass
				out.Signal = sig
				emitEv = &out
			}
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()

		if rateLimitMsg != "" {
			d.handleRateLimit("stream", &RateLimitError{
				Method:  "stream",
				Code:    429,
				Message: rateLimitMsg,
			})
		}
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
		return false, errors.New("cursor: cascadeId is required")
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
		return nil, errors.New("cursor: cascadeId is required")
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	st, ok := d.sessions[convID]
	if !ok {
		return nil, fmt.Errorf("cursor: session %q not found", convID)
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
	return fmt.Errorf("cursor: pending user-input request step %d not found for %q", stepIndex, strings.TrimSpace(cascadeID))
}

// HandlePermission answers a pending ACP server-initiated permission request.
func (d *Driver) HandlePermission(ctx context.Context, cascadeID, _ string, stepIndex uint32, allow bool, _ string, _ string) error {
	tr, err := d.liveTransport()
	if err != nil {
		return err
	}
	ctx = normalizeCtx(ctx)
	convID := strings.TrimSpace(cascadeID)

	d.mu.Lock()
	st := d.sessions[convID]
	var req *pendingPermission
	if st != nil {
		req = st.pendingPerms[stepIndex]
		if req != nil {
			delete(st.pendingPerms, stepIndex)
			d.notifyStateChangedLocked()
		}
	}
	d.mu.Unlock()

	if req == nil {
		return fmt.Errorf("cursor: pending permission request step %d not found for %q", stepIndex, convID)
	}

	acpTr, ok := tr.(*ACPTransport)
	if !ok {
		return fmt.Errorf("cursor: permission response unsupported on non-ACP transport")
	}
	outcome := map[string]any{"outcome": "cancelled"}
	if allow {
		outcome = map[string]any{"outcome": "selected", "optionId": "allow_once"}
	}
	if err := acpTr.Respond(ctx, req.rawID, map[string]any{"outcome": outcome}, nil); err != nil {
		d.mu.Lock()
		if cur := d.sessions[convID]; cur != nil {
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
			Message: fmt.Sprintf("cursor driver: unsupported server request %q", method),
		})
		return
	}
	var m map[string]any
	_ = json.Unmarshal(params, &m)
	if m == nil {
		m = map[string]any{}
	}
	sid := firstNonEmpty(strVal(m["sessionId"]), strVal(m["session_id"]))
	if sid == "" {
		_ = acpTr.Respond(context.Background(), rawID, map[string]any{"outcome": map[string]any{"outcome": "cancelled"}}, nil)
		return
	}

	d.mu.Lock()
	if d.closed.Load() {
		d.mu.Unlock()
		return
	}
	st := d.sessions[sid]
	if st == nil || !st.running || st.turnCanceled || st.killed {
		d.mu.Unlock()
		_ = acpTr.Respond(context.Background(), rawID, map[string]any{"outcome": map[string]any{"outcome": "cancelled"}}, nil)
		return
	}
	stepIdx := st.nextWaitStep
	st.nextWaitStep++
	ws := lsclient.WaitingStep{
		ConversationID: sid,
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
	evSwarmID, evMemberName, evTurnID := st.swarmID, st.memberName, ws.TrajectoryID
	d.notifyStateChangedLocked()
	d.mu.Unlock()

	// Emit off-lock synchronously on readLoop so the permission boundary is
	// visible before HandlePermission responses can advance session/prompt to
	// TurnEventResult, while pendingPerms is already queryable by observers.
	callID := firstNonEmpty(strVal(m["toolCallId"]), strVal(m["callId"]), fmt.Sprintf("step-%d", stepIdx))
	if tc := jMap(m["toolCall"]); tc != nil && callID == fmt.Sprintf("step-%d", stepIdx) {
		callID = firstNonEmpty(strVal(tc["toolCallId"]), strVal(tc["id"]), callID)
	}
	ev := d.newCursorTurnEvent(sid, evSwarmID, evMemberName, evTurnID, harness.TurnEventRequestPermission)
	ev.CallOrItemID = callID
	ev.Signal = "approval_required"
	d.emitTurnEvent(ev)
}

// CancelCascadeInvocation cancels the active turn (terminating the subprocess
// group via SIGTERM -> 2s -> SIGKILL) and cleans up staged worker files when killed.
func (d *Driver) CancelCascadeInvocation(ctx context.Context, cascadeID string, killBackgroundTasks bool) error {
	tr, err := d.liveTransport()
	if err != nil {
		return err
	}
	ctx = normalizeCtx(ctx)
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return errors.New("cursor: cascadeId is required")
	}

	d.mu.Lock()
	st := d.getOrCreateSessionLocked(convID)
	cancel := st.activeCancel
	stream := st.activeStream
	workerDir := ""
	if killBackgroundTasks {
		workerDir = st.workerConfigDir
		st.workerConfigDir = ""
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
	_ = tr.CancelSession(ctx, convID)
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
	st, ok := d.sessions[convID]
	if ok && (st.usage.ModelCalls > 0 || st.usage.InputTokens > 0 || st.usage.OutputTokens > 0) {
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

// resolveExecToken queries Config.ExecTokenResolver without holding d.mu so
// local and Comlink-spawned child coordinators bind late-minted or rotated
// bearer tokens cleanly, while unattached remote-only sessions resolve empty.
func (d *Driver) resolveExecToken(convID string) (string, error) {
	if d == nil || convID == "" {
		return "", nil
	}
	d.mu.Lock()
	st := d.sessions[convID]
	var scope string
	if st != nil {
		scope = st.fariScope
	}
	remoteOnly := st != nil && st.remoteOnly
	d.mu.Unlock()
	if scope != "" {
		return d.cfg.FariTaskToken(scope)
	}
	if remoteOnly || d.cfg.ExecTokenResolver == nil {
		return "", nil
	}
	tok := strings.TrimSpace(d.cfg.ExecTokenResolver(convID))
	if strings.ContainsAny(tok, "\r\n\x00") {
		return "", nil
	}
	return tok, nil
}
