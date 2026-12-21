package claude

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type sessionState struct {
	id               string
	cliSessionID     string
	title            string
	agentName        string
	model            string
	workDir          string
	readOnly         bool
	remoteOnly       bool
	scopedMember     bool
	fariScope        string
	swarmID          string
	memberName       string
	workerBearer     bool
	instructions     string
	instructionsSent bool
	workerConfigDir  string
	transcriptPath   string

	parentID     string
	rootID       string
	forkFromID   string
	forkPending  bool
	started      bool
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

	stepCount      uint32
	items          []harness.TranscriptItem
	itemIndex      map[string]int
	usage          lsclient.TokenUsage
	completedTurns map[string]bool

	activeCancel  context.CancelFunc
	activeStream  TurnStream
	activeTracker *harness.TurnStreamTracker
	turnGen       uint64
}

type streamedMsgState struct {
	itemID           string
	buf              strings.Builder
	consolidatedText string
}

func newUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

func (d *Driver) getOrCreateSessionLocked(sessionID string) *sessionState {
	if d.sessions == nil {
		d.sessions = make(map[string]*sessionState)
	}
	st, ok := d.sessions[sessionID]
	if !ok {
		st = &sessionState{
			id:             sessionID,
			cliSessionID:   sessionID,
			status:         "CASCADE_RUN_STATUS_IDLE",
			itemIndex:      make(map[string]int),
			completedTurns: make(map[string]bool),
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

// StartCascade creates a new local UUIDv4 Claude session, or forks an existing
// session via ForkCascade when params.ForkFromID is set.
func (d *Driver) StartCascade(ctx context.Context, params lsclient.StartCascadeParams) (string, error) {
	if forkID := strings.TrimSpace(params.ForkFromID); forkID != "" {
		return d.ForkCascade(ctx, forkID, params)
	}
	if _, err := d.liveTransport(); err != nil {
		return "", err
	}
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return "", err
	}

	sid, err := newUUIDv4()
	if err != nil {
		return "", fmt.Errorf("claude: generate session uuid: %w", err)
	}

	workDir := firstWorkspaceDir(params.WorkspaceURIs, d.cfg.WorkspaceDir)
	model := strings.TrimSpace(params.RequestedModel)
	instructions := d.resolveAgentInstructions(params.AgentName)
	readOnly := d.isAgentReadOnly(params.AgentName, params.Tags)
	swarmID, memberName := harness.ParseSwarmMemberTags(params.Tags)

	d.mu.Lock()
	st := d.getOrCreateSessionLocked(sid)
	st.cliSessionID = sid
	st.loaded = true
	st.agentName = firstNonEmpty(params.AgentName, st.agentName)
	st.model = firstNonEmpty(model, st.model)
	st.workDir = firstNonEmpty(workDir, st.workDir)
	st.readOnly = readOnly
	st.remoteOnly = harness.RemoteOnly(params.Tags)
	st.scopedMember = hasScopedMemberTag(params.Tags)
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

// ForkCascade creates a new child UUIDv4 Claude session configured to fork from
// parentID on its first turn (`--resume <parent> --fork-session --session-id <child>`).
func (d *Driver) ForkCascade(ctx context.Context, parentID string, params lsclient.StartCascadeParams) (string, error) {
	if _, err := d.liveTransport(); err != nil {
		return "", err
	}
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return "", err
	}

	parent := firstNonEmpty(strings.TrimSpace(parentID), strings.TrimSpace(params.ForkFromID))
	if parent == "" {
		return "", errors.New("claude: parent session id is required for fork")
	}

	childID, err := newUUIDv4()
	if err != nil {
		return "", fmt.Errorf("claude: generate fork session uuid: %w", err)
	}

	reqWorkDir := firstWorkspaceDir(params.WorkspaceURIs, "")
	reqModel := strings.TrimSpace(params.RequestedModel)
	instructions := d.resolveAgentInstructions(params.AgentName)
	readOnly := d.isAgentReadOnly(params.AgentName, params.Tags)
	swarmID, memberName := harness.ParseSwarmMemberTags(params.Tags)

	d.mu.Lock()
	parentCLIID := parent
	rootID := parent
	inheritedWorkDir := ""
	inheritedModel := ""
	inheritedScopedMember := false
	if pSt, ok := d.sessions[parent]; ok && pSt != nil {
		parentCLIID = firstNonEmpty(pSt.cliSessionID, parent)
		rootID = firstNonEmpty(pSt.rootID, parent)
		inheritedWorkDir = pSt.workDir
		inheritedModel = pSt.model
		inheritedScopedMember = pSt.scopedMember
	}
	workDir := firstNonEmpty(reqWorkDir, inheritedWorkDir, d.cfg.WorkspaceDir)
	model := firstNonEmpty(reqModel, inheritedModel)

	st := d.getOrCreateSessionLocked(childID)
	st.cliSessionID = childID
	st.loaded = true
	st.parentID = parent
	st.rootID = rootID
	st.forkFromID = parentCLIID
	st.forkPending = true
	st.started = false
	st.agentName = firstNonEmpty(params.AgentName, st.agentName)
	st.model = firstNonEmpty(model, st.model)
	st.workDir = firstNonEmpty(workDir, st.workDir)
	st.readOnly = readOnly
	st.remoteOnly = harness.RemoteOnly(params.Tags)
	st.scopedMember = inheritedScopedMember || hasScopedMemberTag(params.Tags)
	st.fariScope = harness.FariTaskScope(params.Tags)
	st.swarmID = firstNonEmpty(swarmID, st.swarmID)
	st.memberName = firstNonEmpty(memberName, st.memberName)
	st.instructions = firstNonEmpty(instructions, st.instructions)
	st.title = firstNonEmpty(params.Title, st.title)
	st.updatedAt = time.Now().UTC().Format(time.RFC3339)
	d.notifyStateChangedLocked()
	d.mu.Unlock()

	return childID, nil
}

// SendUserCascadeMessage serializes turns per session, stages the 0700
// <DataDir>/claude-workers/<slug>/ dir with 0600 mcp.json and settings.json,
// resolves the member exec token in memory, and starts a Claude turn.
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
		return errors.New("claude: cascadeId is required")
	}

	promptText := params.Prompt
	if trimmed := strings.TrimSpace(promptText); params.Swarm && !strings.HasPrefix(trimmed, "/swarm") {
		promptText = "/swarm " + trimmed
	}

	var remoteOnly bool
	var scopedMember bool
	var sessionReadOnly bool
	var fariScope string
	// Per-session turn serialization: wait until any active turn on convID finishes.
	for {
		d.mu.Lock()
		if d.closed.Load() {
			d.mu.Unlock()
			return ErrClosed
		}
		st := d.getOrCreateSessionLocked(convID)
		if !st.turnBusy {
			st.turnBusy = true
			remoteOnly = st.remoteOnly
			scopedMember = st.scopedMember
			sessionReadOnly = st.readOnly
			fariScope = st.fariScope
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

	releaseBusyOnErr := func() {
		d.mu.Lock()
		if cur := d.sessions[convID]; cur != nil {
			cur.turnBusy = false
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
	}

	var execToken string
	var extraEnv map[string]string
	mcpURL := d.cfg.MCPURL
	if fariScope != "" {
		execToken, err = d.cfg.FariTaskToken(fariScope)
		if err != nil {
			releaseBusyOnErr()
			return err
		}
	} else if remoteOnly {
		// The peer submits the reply itself. There is no RPC bridge for
		// this turn. Keep strict MCP isolation with an empty server list.
		mcpURL = ""
		extraEnv = map[string]string{"NECTERE_MCP_URL": ""}
	} else if d.cfg.ExecTokenResolver != nil {
		execToken = strings.TrimSpace(d.cfg.ExecTokenResolver(convID))
	}
	// A conversation that is not (yet) a swarm member, such as one started
	// from the dashboard, has no exec token. Authenticate it as the
	// conversation itself so it can reach /mcp, for example to call
	// nex_swarm_init. Never fall back to the sidecar token for scoped swarm
	// members (e.g. after exec-token revocation) or read-only sessions.
	convAuth := false
	if execToken == "" && fariScope == "" && !remoteOnly && !scopedMember && !sessionReadOnly && !isStrictPolicy(d.cfg.ApprovalPolicy) && strings.TrimSpace(mcpURL) != "" {
		if env := d.convAuthEnv(convID); env != nil {
			extraEnv = env
			convAuth = true
		}
	}
	workerConfigDir, scopeErr := d.prepareWorkerConfigDir(convID, execToken, mcpURL, convAuth)
	if scopeErr != nil {
		releaseBusyOnErr()
		return scopeErr
	}

	nowStr := time.Now().UTC().Format(time.RFC3339)

	d.mu.Lock()
	if d.closed.Load() {
		if cur := d.sessions[convID]; cur != nil {
			cur.turnBusy = false
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
		return ErrClosed
	}
	st := d.getOrCreateSessionLocked(convID)
	prevRunning, prevStatus := st.running, st.status
	prevTurnID := st.activeTurnID

	if st.forkPending && st.parentID != "" {
		if p := d.sessions[st.parentID]; p != nil {
			st.forkFromID = firstNonEmpty(p.cliSessionID, st.forkFromID)
		}
	}

	rawModel := firstNonEmpty(strings.TrimSpace(params.PlanModel), st.model)
	reqModel, reqEffort := ParseModelAndEffort(rawModel)
	workDir := firstNonEmpty(st.workDir, d.cfg.WorkspaceDir)
	readOnly := st.readOnly || isStrictPolicy(d.cfg.ApprovalPolicy)

	effectiveSessionID := firstNonEmpty(st.cliSessionID, convID)
	var forkFromID string
	var isResume bool
	switch {
	case st.forkPending && st.forkFromID != "":
		forkFromID = st.forkFromID
	case st.started:
		isResume = true
	}

	systemPrompt := ""
	markInstructionsSent := false
	if !isResume && !st.instructionsSent && strings.TrimSpace(st.instructions) != "" {
		systemPrompt = strings.TrimSpace(st.instructions)
		markInstructionsSent = true
	}

	st.turnGen++
	turnGen := st.turnGen
	turnID := fmt.Sprintf("turn-%d", turnGen)
	tracker := harness.NewTurnStreamTracker(turnID)
	workerBearer := execToken != ""
	swarmID := st.swarmID
	memberName := st.memberName

	st.loaded = true
	st.running = true
	st.killed = false
	st.turnCanceled = false
	st.status = "CASCADE_RUN_STATUS_RUNNING"
	st.lastError = ""
	st.activeTurnID = turnID
	st.activeCancel = nil
	st.activeStream = nil
	st.activeTracker = nil
	st.workerBearer = workerBearer
	st.workerConfigDir = workerConfigDir
	if rawModel != "" {
		st.model = rawModel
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
	d.notifyStateChangedLocked()
	d.mu.Unlock()

	stream, err := tr.StartTurn(ctx, TurnRequest{
		SessionID:      effectiveSessionID,
		ForkFromID:     forkFromID,
		Resume:         isResume,
		Prompt:         promptText,
		SystemPrompt:   systemPrompt,
		Model:          reqModel,
		Effort:         reqEffort,
		WorkDir:        workDir,
		ReadOnly:       readOnly,
		ApprovalPolicy: d.cfg.ApprovalPolicy,
		MCPURL:         mcpURL,
		ExtraEnv:       extraEnv,
		ExecToken:      execToken,
		ConfigDir:      workerConfigDir,
		MCPConfigPath:  filepath.Join(workerConfigDir, "mcp.json"),
		SettingsPath:   filepath.Join(workerConfigDir, "settings.json"),
	})
	if err != nil {
		// Invoke rate-limit callback and cache invalidation BEFORE updating
		// session state / waking idle waiters.
		isRL := d.handleRateLimit("turn/start", err)
		wasCanceled := errors.Is(err, context.Canceled) || d.closed.Load()
		d.mu.Lock()
		if cur := d.sessions[convID]; cur != nil && cur.turnGen == turnGen {
			if cur.turnCanceled || cur.killed {
				wasCanceled = true
			}
			cur.running = prevRunning
			cur.turnBusy = false
			cur.status = prevStatus
			cur.activeTurnID = prevTurnID
			cur.activeTracker = nil
			cur.lastError = err.Error()
			if idx, ok := cur.itemIndex[userID]; ok && idx == len(cur.items)-1 {
				cur.items = cur.items[:idx]
				delete(cur.itemIndex, userID)
			}
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
		if tracker.MarkTerminal() {
			if wasCanceled {
				d.emitTurnEvent(d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventCanceled, workerBearer))
			} else if isRL {
				ev := d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventRateLimit, workerBearer)
				ev.IsError = true
				ev.Signal = "quota_exhausted"
				ev.ErrorClass = "rate_limit"
				d.emitTurnEvent(ev)
			} else {
				errClass, sig := classifyClaudeError(err.Error(), false, "turn_start_error")
				ev := d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventError, workerBearer)
				ev.IsError = true
				ev.ErrorClass = errClass
				ev.Signal = sig
				d.emitTurnEvent(ev)
			}
		}
		return err
	}

	turnCtx, turnCancel := context.WithCancel(context.Background())

	d.mu.Lock()
	if d.closed.Load() {
		if cur := d.sessions[convID]; cur != nil && cur.turnGen == turnGen {
			cur.running = false
			cur.turnBusy = false
			cur.status = "CASCADE_RUN_STATUS_IDLE"
			cur.activeTracker = nil
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
		turnCancel()
		_ = stream.Close()
		if tracker.MarkTerminal() {
			d.emitTurnEvent(d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventCanceled, workerBearer))
		}
		return ErrClosed
	}
	cur := d.sessions[convID]
	if cur == nil || cur.killed || cur.turnCanceled || cur.turnGen != turnGen {
		if cur != nil && cur.turnGen == turnGen {
			cur.running = false
			cur.turnBusy = false
			cur.status = "CASCADE_RUN_STATUS_IDLE"
			cur.activeTracker = nil
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
		turnCancel()
		_ = stream.Close()
		if tracker.MarkTerminal() {
			d.emitTurnEvent(d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventCanceled, workerBearer))
		}
		return nil
	}
	d.mu.Unlock()

	// Emit pre_turn off-lock BEFORE publishing activeTracker/activeCancel or
	// launching pumpTurnStream so pre_turn strictly happens-before any
	// streamed frame, CancelCascadeInvocation, or Driver.Close terminal event.
	d.emitTurnEvent(d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventTurnStart, workerBearer))

	d.mu.Lock()
	if d.closed.Load() {
		if cur := d.sessions[convID]; cur != nil && cur.turnGen == turnGen {
			cur.running = false
			cur.turnBusy = false
			cur.status = "CASCADE_RUN_STATUS_IDLE"
			cur.activeTracker = nil
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
		turnCancel()
		_ = stream.Close()
		if tracker.MarkTerminal() {
			d.emitTurnEvent(d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventCanceled, workerBearer))
		}
		return ErrClosed
	}
	cur = d.sessions[convID]
	if cur == nil || cur.killed || cur.turnCanceled || cur.turnGen != turnGen {
		if cur != nil && cur.turnGen == turnGen {
			cur.running = false
			cur.turnBusy = false
			cur.status = "CASCADE_RUN_STATUS_IDLE"
			cur.activeTracker = nil
			d.notifyStateChangedLocked()
		}
		d.mu.Unlock()
		turnCancel()
		_ = stream.Close()
		if tracker.MarkTerminal() {
			d.emitTurnEvent(d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventCanceled, workerBearer))
		}
		return nil
	}
	if markInstructionsSent {
		cur.instructionsSent = true
	}
	cur.activeCancel = turnCancel
	cur.activeStream = stream
	cur.activeTracker = tracker
	d.wg.Add(1)
	d.mu.Unlock()

	go d.pumpTurnStream(convID, swarmID, memberName, turnGen, turnID, workerBearer, tracker, promptText, turnCtx, turnCancel, stream)
	return nil
}

func rateLimitErrorFromEvent(ev TurnEvent) error {
	if ev.IsRateLimit || ev.Type == "rate_limit" {
		return &RateLimitError{
			Method:  "stream",
			Code:    http.StatusTooManyRequests,
			Message: firstNonEmpty(ev.ErrorMessage, ev.Text, "rate limit exceeded (429)"),
		}
	}
	if ev.Type == "error" || (ev.Type == "result" && ev.IsError) {
		msg := firstNonEmpty(ev.ErrorMessage, ev.Text)
		if isRateLimitText(msg) {
			return &RateLimitError{
				Method:  "stream",
				Code:    http.StatusTooManyRequests,
				Message: msg,
			}
		}
	}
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
	turnPrompt string,
	turnCtx context.Context,
	turnCancel context.CancelFunc,
	stream TurnStream,
) {
	defer d.wg.Done()
	defer turnCancel()
	defer func() { _ = stream.Close() }()

	streamedByMsgID := make(map[string]*streamedMsgState)
	thinkingByMsgID := make(map[string]*streamedMsgState)
	var (
		activeAnonStream   *streamedMsgState
		activeAnonThink    *streamedMsgState
		lastSegmentText    string
		gotAssistantInTurn bool
		sawResultUsage     bool
		sawInitOK          bool
		sawRateLimitInTurn bool
	)

	finalizeOpenStreams := func(st *sessionState) {
		if activeAnonStream != nil {
			if idx, ok := st.itemIndex[activeAnonStream.itemID]; ok && idx >= 0 && idx < len(st.items) {
				st.items[idx].Status = "completed"
			}
			activeAnonStream = nil
		}
		if activeAnonThink != nil {
			if idx, ok := st.itemIndex[activeAnonThink.itemID]; ok && idx >= 0 && idx < len(st.items) {
				st.items[idx].Status = "completed"
			}
			activeAnonThink = nil
		}
		for _, sm := range streamedByMsgID {
			if idx, ok := st.itemIndex[sm.itemID]; ok && idx >= 0 && idx < len(st.items) {
				st.items[idx].Status = "completed"
			}
		}
		for _, sm := range thinkingByMsgID {
			if idx, ok := st.itemIndex[sm.itemID]; ok && idx >= 0 && idx < len(st.items) {
				st.items[idx].Status = "completed"
			}
		}
	}

	for {
		ev, err := stream.Next(turnCtx)
		if err != nil {
			// Invoke rate-limit callback and InvalidateModelsCache BEFORE locking
			// d.mu to set st.lastError and call notifyStateChangedLocked().
			if !sawRateLimitInTurn && !errors.Is(err, io.EOF) && !errors.Is(err, context.Canceled) && !d.closed.Load() {
				if lsclient.IsRateLimitErr(err) || isRateLimitText(err.Error()) {
					sawRateLimitInTurn = true
					d.handleRateLimit("turn", wrapRateLimitIfNeeded("turn", "", err))
				}
			}

			var wasCanceled bool
			d.mu.Lock()
			if st := d.sessions[convID]; st != nil && st.turnGen == turnGen {
				wasCanceled = st.killed || st.turnCanceled || d.closed.Load() || errors.Is(err, context.Canceled)
			} else {
				wasCanceled = d.closed.Load() || errors.Is(err, context.Canceled)
			}
			d.mu.Unlock()

			// Emit terminal turn boundary off-lock BEFORE marking st.running=false
			// and notifying idle waiters so WaitForConversationFullyIdle always
			// observes the terminal TurnEvent already delivered.
			baseEv := d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, "", workerBearer)
			switch {
			case wasCanceled:
				if eofEv, ok := tracker.EOFEvent(baseEv, false, true); ok {
					d.emitTurnEvent(eofEv)
				}
			case errors.Is(err, io.EOF):
				// Trailing io.EOF after result/error/rate_limit/failed_mcp_server
				// is suppressed by tracker.EOFEvent; EOF without a prior terminal
				// frame signals an unexpected mid-turn termination.
				if eofEv, ok := tracker.EOFEvent(baseEv, true, false); ok {
					d.emitTurnEvent(eofEv)
				}
			default:
				if tracker.MarkTerminal() {
					errClass, sig := classifyClaudeError(err.Error(), sawRateLimitInTurn || lsclient.IsRateLimitErr(err), "stream_error")
					if errClass == "rate_limit" {
						baseEv.Kind = harness.TurnEventRateLimit
					} else {
						baseEv.Kind = harness.TurnEventError
					}
					baseEv.IsError = true
					baseEv.ErrorClass = errClass
					baseEv.Signal = sig
					d.emitTurnEvent(baseEv)
				}
			}

			d.mu.Lock()
			if st := d.sessions[convID]; st != nil && st.turnGen == turnGen {
				if !errors.Is(err, io.EOF) && !errors.Is(err, context.Canceled) && !st.killed && !st.turnCanceled && st.lastError == "" {
					st.lastError = err.Error()
				}
				if (errors.Is(err, io.EOF) && st.lastError == "") || sawInitOK || gotAssistantInTurn {
					st.started = true
					st.forkPending = false
				}
				finalizeOpenStreams(st)
				st.running = false
				st.turnBusy = false
				st.status = "CASCADE_RUN_STATUS_IDLE"
				st.activeCancel = nil
				st.activeStream = nil
				st.activeTracker = nil
				st.completedTurns[turnID] = true
				st.updatedAt = time.Now().UTC().Format(time.RFC3339)
				d.notifyStateChangedLocked()
			}
			d.mu.Unlock()
			return
		}

		// Check and dispatch rate-limit callbacks BEFORE acquiring d.mu, setting
		// st.lastError, or calling notifyStateChangedLocked().
		if rlErr := rateLimitErrorFromEvent(ev); rlErr != nil && !d.closed.Load() {
			if !sawRateLimitInTurn {
				sawRateLimitInTurn = true
				d.handleRateLimit("stream", rlErr)
			}
		}

		nowStr := firstNonEmpty(ev.Timestamp, time.Now().UTC().Format(time.RFC3339))

		d.mu.Lock()
		st := d.sessions[convID]
		if st == nil || st.turnGen != turnGen {
			d.mu.Unlock()
			return
		}
		st.updatedAt = nowStr

		var emitEv *harness.DriverTurnEvent
		switch ev.Type {
		case "system":
			if ev.TranscriptPath != "" {
				st.transcriptPath = ev.TranscriptPath
			}
			if ev.Model != "" && st.model == "" {
				st.model = ev.Model
			}
			if ev.FailedMCPServer != "" {
				errMsg := firstNonEmpty(ev.ErrorMessage, fmt.Sprintf("claude: %s mcp_server failed (status=%s)", ev.FailedMCPServer, ev.Status))
				sanitizedServer := sanitizeClaudeMCPServerName(ev.FailedMCPServer)
				d.mu.Unlock()
				if tracker.MarkTerminal() {
					out := d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventSystem, workerBearer)
					out.Subtype = "failed_mcp_server"
					out.CallOrItemID = "failed_mcp_server:" + sanitizedServer
					out.FailedMCPServer = sanitizedServer
					out.IsError = true
					out.ErrorClass = "mcp_server_failed"
					out.Signal = "owner_unavailable"
					d.emitTurnEvent(out)
				}
				d.mu.Lock()
				if cur := d.sessions[convID]; cur != nil && cur.turnGen == turnGen {
					cur.lastError = errMsg
					cur.running = false
					cur.turnBusy = false
					cur.status = "CASCADE_RUN_STATUS_IDLE"
					cur.activeCancel = nil
					cur.activeStream = nil
					cur.activeTracker = nil
					cur.completedTurns[turnID] = true
					cur.upsertItem(harness.TranscriptItem{
						ID:        fmt.Sprintf("err-%d-mcp", turnGen),
						Role:      "system",
						Kind:      "error",
						Text:      errMsg,
						Status:    "error",
						Timestamp: nowStr,
					})
					d.notifyStateChangedLocked()
				}
				d.mu.Unlock()
				turnCancel()
				_ = stream.Close()
				return
			}
			if ev.IsError || ev.Subtype == "failed_mcp_server" {
				errMsg := firstNonEmpty(ev.ErrorMessage, ev.Text, "claude system error")
				st.lastError = errMsg
				errClass, sig := classifyClaudeError(firstNonEmpty(ev.ErrorMessage, ev.Text), ev.IsRateLimit, "system_error")
				if !d.closed.Load() && !st.turnCanceled && !st.killed && tracker.MarkTerminal() {
					out := d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventSystem, workerBearer)
					out.Subtype = firstNonEmpty(ev.Subtype, "error")
					out.CallOrItemID = "system_error:" + out.Subtype
					out.IsError = true
					out.ErrorClass = errClass
					out.Signal = sig
					emitEv = &out
				}
			} else if ev.Subtype == "" || ev.Subtype == "init" {
				sawInitOK = true
				st.started = true
				st.forkPending = false
				if ev.SessionID != "" {
					st.cliSessionID = ev.SessionID
				}
				if !d.closed.Load() && !st.turnCanceled && !st.killed && !tracker.SawTerminal() {
					out := d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventSystem, workerBearer)
					out.Subtype = "init"
					out.CallOrItemID = "init"
					emitEv = &out
				}
			}
			d.notifyStateChangedLocked()

		case "thinking":
			if ev.Text != "" {
				handleStreamableBlock(
					st,
					turnGen,
					"think",
					"assistant",
					"thinking",
					ev,
					nowStr,
					thinkingByMsgID,
					&activeAnonThink,
					nil,
				)
				d.notifyStateChangedLocked()
			}

		case "assistant":
			if handleAssistantEvent(
				st,
				turnGen,
				ev,
				nowStr,
				streamedByMsgID,
				&activeAnonStream,
				&lastSegmentText,
			) {
				gotAssistantInTurn = true
			}
			d.notifyStateChangedLocked()

		case "tool_call":
			if activeAnonStream != nil {
				if idx, ok := st.itemIndex[activeAnonStream.itemID]; ok && idx >= 0 && idx < len(st.items) {
					st.items[idx].Status = "completed"
				}
				activeAnonStream = nil
			}
			if ev.ItemID != "" {
				if sm := streamedByMsgID[ev.ItemID]; sm != nil {
					if idx, ok := st.itemIndex[sm.itemID]; ok && idx >= 0 && idx < len(st.items) {
						st.items[idx].Status = "completed"
					}
				}
			}
			// Do NOT delete streamedByMsgID[ev.ItemID]: consolidated assistant message
			// arrives AFTER stream_event/content_block_start(tool_use) and must match
			// the pre-tool streamed item rather than duplicating it.
			lastSegmentText = ""

			callID := firstNonEmpty(ev.CallID, ev.ItemID, fmt.Sprintf("tool-%d-%d", turnGen, len(st.items)+1))
			st.upsertItem(harness.TranscriptItem{
				ID:        callID,
				Role:      "tool",
				Kind:      "tool_call",
				ToolName:  ev.ToolName,
				Text:      ev.Text,
				Status:    firstNonEmpty(ev.Status, ev.Subtype, "inProgress"),
				Timestamp: nowStr,
			})
			d.notifyStateChangedLocked()

		case "tool_result":
			status := firstNonEmpty(ev.Status, "completed")
			if ev.IsError && status == "completed" {
				status = "error"
			}
			if ev.CallID != "" {
				if idx, ok := st.itemIndex[ev.CallID]; ok && idx >= 0 && idx < len(st.items) {
					st.items[idx].Status = status
					if ev.Text != "" {
						if st.items[idx].Text == "" {
							st.items[idx].Text = ev.Text
						} else if !strings.Contains(st.items[idx].Text, ev.Text) {
							st.items[idx].Text = st.items[idx].Text + "\n" + ev.Text
						}
					}
				} else {
					st.upsertItem(harness.TranscriptItem{
						ID:        ev.CallID,
						Role:      "tool",
						Kind:      "tool_result",
						Text:      ev.Text,
						Status:    status,
						Timestamp: nowStr,
					})
				}
			} else if ev.Text != "" {
				st.upsertItem(harness.TranscriptItem{
					ID:        fmt.Sprintf("toolres-%d-%d", turnGen, len(st.items)+1),
					Role:      "tool",
					Kind:      "tool_result",
					Text:      ev.Text,
					Status:    status,
					Timestamp: nowStr,
				})
			}
			if !d.closed.Load() && !st.turnCanceled && !st.killed && !tracker.SawTerminal() &&
				(ev.IsError || strings.EqualFold(status, "error") || strings.EqualFold(status, "failed")) {
				errClass, sig := classifyClaudeError(firstNonEmpty(ev.ErrorMessage, ev.Text), ev.IsRateLimit, "tool_error")
				out := d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventToolResult, workerBearer)
				out.CallOrItemID = firstNonEmpty(ev.CallID, ev.ItemID, fmt.Sprintf("toolres-%d-%d", turnGen, len(st.items)))
				out.IsError = true
				out.ErrorClass = errClass
				out.Signal = sig
				emitEv = &out
			}
			d.notifyStateChangedLocked()

		case "user":
			if trimmed := strings.TrimSpace(ev.Text); trimmed != "" && trimmed != strings.TrimSpace(turnPrompt) {
				uid := firstNonEmpty(ev.ItemID, fmt.Sprintf("user-%d-%d", turnGen, len(st.items)+1))
				st.upsertItem(harness.TranscriptItem{
					ID:        uid,
					Role:      "user",
					Kind:      "userMessage",
					Text:      ev.Text,
					Status:    "completed",
					Timestamp: nowStr,
				})
				d.notifyStateChangedLocked()
			}

		case "rate_limit":
			errMsg := firstNonEmpty(ev.ErrorMessage, ev.Text, "claude rate limit exceeded (429)")
			st.lastError = errMsg
			if tracker.MarkTerminal() {
				out := d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventRateLimit, workerBearer)
				out.IsError = true
				out.Signal = "quota_exhausted"
				out.ErrorClass = "rate_limit"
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
			finalizeOpenStreams(st)
			if ev.IsError {
				errMsg := firstNonEmpty(ev.ErrorMessage, ev.Text, "claude turn failed")
				st.lastError = errMsg
				if tracker.MarkTerminal() {
					errClass, sig := classifyClaudeError(errMsg, ev.IsRateLimit, "turn_failed")
					out := d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventResult, workerBearer)
					out.IsError = true
					out.ErrorClass = errClass
					out.Signal = sig
					emitEv = &out
				}
			} else {
				st.started = true
				st.forkPending = false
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
					out := d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventResult, workerBearer)
					emitEv = &out
				}
			}
			d.notifyStateChangedLocked()

		case "error":
			errMsg := firstNonEmpty(ev.ErrorMessage, ev.Text, "claude error")
			st.lastError = errMsg
			if tracker.MarkTerminal() {
				errClass, sig := classifyClaudeError(errMsg, ev.IsRateLimit, "claude_error")
				kind := harness.TurnEventError
				if errClass == "rate_limit" {
					kind = harness.TurnEventRateLimit
				}
				out := d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, kind, workerBearer)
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

func handleAssistantEvent(
	st *sessionState,
	turnGen uint64,
	ev TurnEvent,
	nowStr string,
	streamedByMsgID map[string]*streamedMsgState,
	activeAnon **streamedMsgState,
	lastSegmentText *string,
) bool {
	return handleStreamableBlock(
		st,
		turnGen,
		"asst",
		"assistant",
		"assistant",
		ev,
		nowStr,
		streamedByMsgID,
		activeAnon,
		lastSegmentText,
	)
}

func handleStreamableBlock(
	st *sessionState,
	turnGen uint64,
	idPrefix string,
	role string,
	kind string,
	ev TurnEvent,
	nowStr string,
	byMsgID map[string]*streamedMsgState,
	activeAnon **streamedMsgState,
	lastSegmentText *string,
) bool {
	isAssistant := kind != "thinking"

	if ev.IsDelta {
		if ev.Text == "" {
			return false
		}
		var sm *streamedMsgState
		if ev.ItemID != "" {
			sm = byMsgID[ev.ItemID]
			if sm == nil {
				itemID := ev.ItemID
				if !isAssistant {
					itemID = ev.ItemID + ":think"
				}
				if _, exists := st.itemIndex[itemID]; exists {
					itemID = fmt.Sprintf("%s-%d-%d", idPrefix, turnGen, len(st.items)+1)
				}
				sm = &streamedMsgState{itemID: itemID}
				byMsgID[ev.ItemID] = sm
			}
		} else {
			if *activeAnon == nil {
				*activeAnon = &streamedMsgState{
					itemID: fmt.Sprintf("%s-%d-%d", idPrefix, turnGen, len(st.items)+1),
				}
			}
			sm = *activeAnon
		}
		sm.buf.WriteString(ev.Text)
		if lastSegmentText != nil {
			*lastSegmentText = sm.buf.String()
		}
		st.appendItemDelta(sm.itemID, role, kind, ev.Text)
		return true
	}

	trimmedEv := strings.TrimSpace(ev.Text)

	// 1. Keyed consolidated event matching an earlier streamed message_start/delta.
	if ev.ItemID != "" {
		if sm := byMsgID[ev.ItemID]; sm != nil {
			if idx, ok := st.itemIndex[sm.itemID]; ok && idx >= 0 && idx < len(st.items) {
				trimmedBuf := strings.TrimSpace(sm.buf.String())
				if trimmedEv == trimmedBuf || trimmedEv == "" ||
					(sm.consolidatedText != "" && trimmedEv == strings.TrimSpace(sm.consolidatedText)) {
					st.items[idx].Status = firstNonEmpty(ev.Status, "completed")
					if isAssistant && lastSegmentText != nil {
						*lastSegmentText = st.items[idx].Text
					}
				} else if strings.HasPrefix(ev.Text, sm.buf.String()) {
					st.items[idx].Text = ev.Text
					st.items[idx].Status = firstNonEmpty(ev.Status, "completed")
					if isAssistant {
						st.lastReply = ev.Text
						if lastSegmentText != nil {
							*lastSegmentText = ev.Text
						}
					}
					sm.buf.Reset()
					sm.buf.WriteString(ev.Text)
				} else {
					st.items[idx].Status = "completed"
					newID := fmt.Sprintf("%s-%d-%d", idPrefix, turnGen, len(st.items)+1)
					st.upsertItem(harness.TranscriptItem{
						ID:        newID,
						Role:      role,
						Kind:      kind,
						Text:      ev.Text,
						Status:    firstNonEmpty(ev.Status, "completed"),
						Timestamp: nowStr,
					})
					if isAssistant && ev.Text != "" {
						st.lastReply = ev.Text
						if lastSegmentText != nil {
							*lastSegmentText = ev.Text
						}
					}
					sm.consolidatedText = ev.Text
				}
				return true
			}
		}
	}

	// 2. Unkeyed consolidated event matching an active anonymous delta buffer.
	if ev.ItemID == "" && *activeAnon != nil && (*activeAnon).buf.Len() > 0 {
		sm := *activeAnon
		if idx, ok := st.itemIndex[sm.itemID]; ok && idx >= 0 && idx < len(st.items) {
			trimmedBuf := strings.TrimSpace(sm.buf.String())
			if trimmedEv == trimmedBuf || trimmedEv == "" {
				st.items[idx].Status = firstNonEmpty(ev.Status, "completed")
				if isAssistant && lastSegmentText != nil {
					*lastSegmentText = st.items[idx].Text
				}
			} else if strings.HasPrefix(ev.Text, sm.buf.String()) {
				st.items[idx].Text = ev.Text
				st.items[idx].Status = firstNonEmpty(ev.Status, "completed")
				if isAssistant {
					st.lastReply = ev.Text
					if lastSegmentText != nil {
						*lastSegmentText = ev.Text
					}
				}
			} else {
				st.items[idx].Status = "completed"
				newID := fmt.Sprintf("%s-%d-%d", idPrefix, turnGen, len(st.items)+1)
				st.upsertItem(harness.TranscriptItem{
					ID:        newID,
					Role:      role,
					Kind:      kind,
					Text:      ev.Text,
					Status:    firstNonEmpty(ev.Status, "completed"),
					Timestamp: nowStr,
				})
				if isAssistant && ev.Text != "" {
					st.lastReply = ev.Text
					if lastSegmentText != nil {
						*lastSegmentText = ev.Text
					}
				}
			}
		}
		*activeAnon = nil
		return true
	}

	if trimmedEv == "" {
		return false
	}
	if lastSegmentText != nil && *lastSegmentText != "" && trimmedEv == strings.TrimSpace(*lastSegmentText) {
		return true
	}

	itemID := firstNonEmpty(ev.ItemID, fmt.Sprintf("%s-%d-%d", idPrefix, turnGen, len(st.items)+1))
	if !isAssistant && ev.ItemID != "" {
		itemID = ev.ItemID + ":think"
	}
	if idx, exists := st.itemIndex[itemID]; exists && idx >= 0 && idx < len(st.items) {
		if strings.TrimSpace(st.items[idx].Text) == trimmedEv {
			st.items[idx].Status = firstNonEmpty(ev.Status, "completed")
			return true
		}
		itemID = fmt.Sprintf("%s-%d-%d", idPrefix, turnGen, len(st.items)+1)
	}
	st.upsertItem(harness.TranscriptItem{
		ID:        itemID,
		Role:      role,
		Kind:      kind,
		Text:      ev.Text,
		Status:    firstNonEmpty(ev.Status, "completed"),
		Timestamp: nowStr,
	})
	if isAssistant {
		st.lastReply = ev.Text
		if lastSegmentText != nil {
			*lastSegmentText = ev.Text
		}
	}
	return true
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
		return false, errors.New("claude: cascadeId is required")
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
		return nil, errors.New("claude: cascadeId is required")
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	st, ok := d.sessions[convID]
	if !ok {
		return nil, fmt.Errorf("claude: session %q not found", convID)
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
	if _, err := d.liveTransport(); err != nil {
		return err
	}
	return fmt.Errorf("claude: pending user-input request step %d not found for %q", stepIndex, strings.TrimSpace(cascadeID))
}

// HandlePermission returns an error when no interactive permission step is pending.
func (d *Driver) HandlePermission(_ context.Context, cascadeID, _ string, stepIndex uint32, _ bool, _, _ string) error {
	if _, err := d.liveTransport(); err != nil {
		return err
	}
	return fmt.Errorf("claude: pending permission request step %d not found for %q", stepIndex, strings.TrimSpace(cascadeID))
}

// CancelCascadeInvocation cancels the active turn (terminating the subprocess
// group via SIGTERM -> 2s -> SIGKILL) and cleans up staged worker files when
// killBackgroundTasks is true.
func (d *Driver) CancelCascadeInvocation(ctx context.Context, cascadeID string, killBackgroundTasks bool) error {
	tr, err := d.liveTransport()
	if err != nil {
		return err
	}
	ctx = normalizeCtx(ctx)
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return errors.New("claude: cascadeId is required")
	}

	d.mu.Lock()
	st := d.getOrCreateSessionLocked(convID)
	cancel := st.activeCancel
	stream := st.activeStream
	tracker := st.activeTracker
	turnID := st.activeTurnID
	swarmID := st.swarmID
	memberName := st.memberName
	workerBearer := st.workerBearer
	workerDir := ""
	if killBackgroundTasks {
		workerDir = st.workerConfigDir
		st.workerConfigDir = ""
	}
	st.running = false
	st.turnCanceled = true
	st.killed = killBackgroundTasks
	st.status = "CASCADE_RUN_STATUS_IDLE"
	st.activeCancel = nil
	st.activeStream = nil
	st.activeTracker = nil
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
	// When pumpTurnStream is live (cancel != nil || stream != nil), let
	// pumpTurnStream emit TurnEventCanceled as the single serial writer after
	// any in-flight non-terminal frame finishes, guaranteeing strict
	// pre_turn -> non-terminal -> single terminal ordering.
	if cancel == nil && stream == nil && tracker != nil && tracker.MarkTerminal() {
		d.emitTurnEvent(d.newClaudeTurnEvent(convID, swarmID, memberName, turnID, harness.TurnEventCanceled, workerBearer))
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
	if ok && (st.usage.ModelCalls > 0 || st.usage.InputTokens > 0 || st.usage.OutputTokens > 0 ||
		st.usage.CacheReadTokens > 0 || st.usage.CacheWriteTokens > 0) {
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
