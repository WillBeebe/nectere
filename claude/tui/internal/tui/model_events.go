package tui

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/claude/tui/internal/claudebidi"
	tea "github.com/charmbracelet/bubbletea"
)

func (m *Model) handleTurnEvent(ev claudebidi.TurnEvent) []tea.Cmd {
	var cmds []tea.Cmd
	switch ev.Type {
	case "system":
		if ev.Model != "" && (m.cfg.Model == "" || m.cfg.Model == "default") {
			m.cfg.Model = ev.Model
		}
		if ev.PermissionMode != "" && m.cfg.PermissionMode == "default" {
			m.cfg.PermissionMode = ev.PermissionMode
		}
		if len(ev.MCPServers) > 0 {
			m.mcpServers = ev.MCPServers
		}
		if ev.IsError && ev.ErrorMessage != "" {
			m.appendChatItem(ChatItem{
				ID:        fmt.Sprintf("sys-err-%d", len(m.chatItems)+1),
				Kind:      ChatError,
				Title:     "System Error",
				Text:      ev.ErrorMessage,
				Timestamp: m.now(),
			})
			m.setToast(ev.ErrorMessage, true)
		}
		m.refreshChatViewport(true)

	case "thinking":
		id := "think-" + firstNonEmptyStr(ev.ItemID, "current")
		if idx, ok := m.chatIndexByID[id]; ok {
			if ev.IsDelta {
				m.chatItems[idx].Text += ev.Text
			} else if ev.Text != "" {
				m.chatItems[idx].Text = ev.Text
				m.chatItems[idx].Streaming = false
			}
		} else if ev.Text != "" {
			m.appendChatItem(ChatItem{
				ID:        id,
				Kind:      ChatThinking,
				Title:     "Thinking",
				Text:      ev.Text,
				Collapsed: true,
				Streaming: ev.IsDelta,
				Timestamp: m.now(),
			})
		}
		m.refreshChatViewport(true)

	case "assistant":
		id := "asst-" + firstNonEmptyStr(ev.ItemID, "current")
		if idx, ok := m.chatIndexByID[id]; ok {
			if ev.IsDelta {
				m.chatItems[idx].Text += ev.Text
			} else {
				if ev.Text != "" {
					m.chatItems[idx].Text = ev.Text
				}
				m.chatItems[idx].Streaming = false
				m.chatItems[idx].Status = "completed"
			}
		} else if ev.Text != "" {
			m.appendChatItem(ChatItem{
				ID:        id,
				Kind:      ChatAssistant,
				Title:     "Claude",
				Text:      ev.Text,
				Streaming: ev.IsDelta,
				Status:    ev.Status,
				Timestamp: m.now(),
			})
		}
		m.refreshChatViewport(true)

	case "tool_call":
		callID := firstNonEmptyStr(ev.CallID, ev.ItemID, fmt.Sprintf("tool-%d", len(m.chatItems)+1))
		existing, hasExisting := m.toolCallsByID[callID]
		mergedInput := existing.Input
		if len(ev.ToolInput) > 0 {
			mergedInput = maps.Clone(ev.ToolInput)
		}
		toolName := firstNonEmptyStr(ev.ToolName, existing.Name, "tool")
		if hasExisting || toolName != "" {
			m.toolCallsByID[callID] = trackedToolCall{Name: toolName, Input: mergedInput}
		}
		id := "tool-" + callID
		if idx, ok := m.chatIndexByID[id]; ok {
			if toolName != "" {
				m.chatItems[idx].ToolName = toolName
			}
			if len(mergedInput) > 0 {
				m.chatItems[idx].ToolInput = mergedInput
			}
			if ev.Text != "" {
				m.chatItems[idx].Text = ev.Text
			}
			if ev.Status != "" {
				m.chatItems[idx].Status = ev.Status
			}
		} else {
			m.appendChatItem(ChatItem{
				ID:        id,
				Kind:      ChatTool,
				ToolName:  toolName,
				CallID:    callID,
				ToolInput: mergedInput,
				Text:      ev.Text,
				Status:    firstNonEmptyStr(ev.Status, "inProgress"),
				Collapsed: true,
				Timestamp: m.now(),
			})
		}
		m.refreshChatViewport(true)

	case "tool_result":
		callID := firstNonEmptyStr(ev.CallID, ev.ItemID)
		id := "tool-" + callID
		status := firstNonEmptyStr(ev.Status, "completed")
		if ev.IsError {
			status = "error"
		}
		if callID != "" {
			if idx, ok := m.chatIndexByID[id]; ok {
				m.chatItems[idx].Status = status
				if ev.Text != "" {
					m.chatItems[idx].ToolOutput = ev.Text
				}
			} else {
				m.appendChatItem(ChatItem{
					ID:         id,
					Kind:       ChatTool,
					ToolName:   firstNonEmptyStr(ev.ToolName, "tool"),
					CallID:     callID,
					ToolOutput: ev.Text,
					Status:     status,
					Collapsed:  true,
					Timestamp:  m.now(),
				})
			}
			if !ev.IsError && m.daemon != nil {
				toolName := ev.ToolName
				if tc, ok := m.toolCallsByID[callID]; ok {
					if toolName == "" {
						toolName = tc.Name
					}
					if m.cfg.ConvID != "" && isPostToolUseForwardable(tc.Name) {
						m.stepIdx++
						cmds = append(cmds, m.forwardPostToolUseCmd(callID, tc.Name, tc.Input, ev.Text, m.stepIdx))
					}
				}
				if m.pinnedSwarmID == "" && isSwarmInitTool(toolName) {
					cmds = append(cmds, m.loadInitialSwarmCmd())
				}
			}
		}
		m.refreshChatViewport(true)

	case "control_request":
		if ev.Subtype == "can_use_tool" {
			if m.sessionAllowedTools[ev.ToolName] && m.bidi != nil {
				cmds = append(cmds, m.respondControlCmd(ev.RequestID, claudebidi.ControlDecision{
					Behavior:           "allow",
					UpdatedPermissions: ev.PermissionSuggestions,
					ToolUseID:          ev.CallID,
				}))
			} else {
				m.controlQueue = append(m.controlQueue, ev)
				if m.activeModal == ModalNone {
					m.activeModal = ModalCanUseTool
					m.modalBtnIdx = 0
					m.composer.Blur()
					if alertCmd := m.controlAlertCmd(ev); alertCmd != nil {
						cmds = append(cmds, alertCmd)
					}
				}
			}
		}

	case "rate_limit", "error":
		msg := firstNonEmptyStr(ev.ErrorMessage, ev.Text, "Claude error")
		m.appendChatItem(ChatItem{
			ID:        fmt.Sprintf("err-%d", len(m.chatItems)+1),
			Kind:      ChatError,
			Title:     ev.Type,
			Text:      msg,
			Timestamp: m.now(),
		})
		m.setToast(msg, true)
		m.refreshChatViewport(true)

	case "result":
		m.turnBusy = false
		for i := range m.chatItems {
			if m.chatItems[i].Streaming {
				m.chatItems[i].Streaming = false
				if m.chatItems[i].Status == "" || m.chatItems[i].Status == "inProgress" {
					m.chatItems[i].Status = "completed"
				}
			}
		}
		if ev.TotalCostUSD > m.totalCostUSD {
			m.totalCostUSD = ev.TotalCostUSD
		}
		if ev.Usage != nil {
			m.lastUsage = ev.Usage
		}
		if ev.IsError {
			msg := firstNonEmptyStr(ev.ErrorMessage, ev.Text, "Turn failed")
			m.appendChatItem(ChatItem{
				ID:        fmt.Sprintf("res-err-%d", len(m.chatItems)+1),
				Kind:      ChatError,
				Title:     "Turn Error",
				Text:      msg,
				Timestamp: m.now(),
			})
			m.setToast(msg, true)
		} else if ev.Text != "" && !m.hasRecentAssistantText(ev.Text) {
			m.appendChatItem(ChatItem{
				ID:        fmt.Sprintf("res-asst-%d", len(m.chatItems)+1),
				Kind:      ChatAssistant,
				Title:     "Claude",
				Text:      ev.Text,
				Status:    "completed",
				Timestamp: m.now(),
			})
		}
		m.refreshChatViewport(true)

		// Refresh conversation swarm mapping after turn completes (e.g. nex_swarm_init).
		if m.daemon != nil {
			cmds = append(cmds, m.loadInitialSwarmCmd())
		}
		// Auto-flush next queued user prompt (priority) or wake when idle.
		if nextCmd := m.drainNextQueuedCmd(); nextCmd != nil {
			cmds = append(cmds, nextCmd)
		}
	}
	return cmds
}

func (m *Model) hasRecentAssistantText(txt string) bool {
	trimmed := strings.TrimSpace(txt)
	if trimmed == "" {
		return true
	}
	for i := len(m.chatItems) - 1; i >= 0 && i >= len(m.chatItems)-4; i-- {
		if m.chatItems[i].Kind == ChatAssistant && strings.TrimSpace(m.chatItems[i].Text) == trimmed {
			return true
		}
	}
	return false
}

func (m *Model) handleSSEEvent(ev SSEEvent) []tea.Cmd {
	if m.daemon == nil {
		return nil
	}
	switch ev.Event {
	case "swarm":
		var payload struct {
			SwarmID string `json:"swarm_id"`
		}
		_ = json.Unmarshal(ev.Data, &payload)
		if payload.SwarmID == "_workspace" || strings.HasPrefix(payload.SwarmID, "workspace:") {
			return []tea.Cmd{m.loadMeshCmd()}
		}
		if payload.SwarmID != "" && payload.SwarmID == m.activeSwarmID {
			return []tea.Cmd{m.loadSwarmCmd(m.activeSwarmID), m.loadBoardCmd(m.activeSwarmID)}
		}
		if m.pinnedSwarmID == "" && (m.activeSwarmID == "" || !m.isActiveSwarmOwned() || payload.SwarmID == "") {
			return []tea.Cmd{m.loadInitialSwarmCmd()}
		}
		if payload.SwarmID == "" && m.activeSwarmID != "" {
			return []tea.Cmd{m.loadSwarmCmd(m.activeSwarmID), m.loadBoardCmd(m.activeSwarmID)}
		}
	case "blackboard":
		var payload struct {
			SwarmID string `json:"swarm_id"`
		}
		_ = json.Unmarshal(ev.Data, &payload)
		if m.activeSwarmID != "" && (payload.SwarmID == "" || payload.SwarmID == m.activeSwarmID) {
			return []tea.Cmd{m.loadBoardCmd(m.activeSwarmID)}
		}
	}
	return nil
}

func (m *Model) handleWake(msg WakeMsg) []tea.Cmd {
	w := msg.Wake
	convID := firstNonEmptyStr(msg.ConvID, w.ConversationID, m.cfg.ConvID)
	ackID := firstNonEmptyStr(msg.AckID, w.EffectiveID())
	if w.ConversationID == "" {
		w.ConversationID = convID
	}
	if w.EffectiveID() == "" && ackID != "" {
		w.ID = ackID
	}

	key := w.DedupKey()
	if key != "" {
		if _, dup := m.seenWakeKeys[key]; dup {
			return nil
		}
		m.seenWakeKeys[key] = struct{}{}
		m.seenWakeOrder = append(m.seenWakeOrder, key)
		for len(m.seenWakeOrder) > maxSeenWakeEntries {
			evict := m.seenWakeOrder[0]
			m.seenWakeOrder = m.seenWakeOrder[1:]
			delete(m.seenWakeKeys, evict)
		}
	}

	m.wakeHistory = append([]WakeEvent{w}, m.wakeHistory...)
	if len(m.wakeHistory) > maxWakeHistoryEntries {
		m.wakeHistory = m.wakeHistory[:maxWakeHistoryEntries]
	}

	if m.cfg.NoWake {
		m.setToast("[wake] "+trimRunes(w.EffectivePrompt(), 60)+" (toast-only)", false)
		if cmd := m.ackWakeCmd(convID, ackID); cmd != nil {
			return []tea.Cmd{cmd}
		}
		return nil
	}

	if !m.turnBusy && m.activeModal == ModalNone && m.bidi != nil {
		return []tea.Cmd{m.injectWakeCmd(w)}
	}
	m.wakeQueue = append(m.wakeQueue, w)
	m.setToast(fmt.Sprintf("[wake] queued (%d pending)", len(m.wakeQueue)), false)
	return nil
}

func (m *Model) ackWakeCmd(convID, ackID string) tea.Cmd {
	d := m.daemon
	cid := strings.TrimSpace(convID)
	aid := strings.TrimSpace(ackID)
	if d == nil || cid == "" || aid == "" {
		return nil
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = d.AckWake(ctx, cid, aid)
		return nil
	}
}

func (m *Model) injectWakeCmd(w WakeEvent) tea.Cmd {
	prompt := w.EffectivePrompt()
	if prompt == "" {
		return nil
	}
	banner := formatWakeBanner(w)
	m.appendChatItem(ChatItem{
		ID:        fmt.Sprintf("wake-%d", len(m.chatItems)+1),
		Kind:      ChatWake,
		Title:     "wake",
		Text:      banner,
		Timestamp: m.now(),
	})
	m.refreshChatViewport(true)
	convID := firstNonEmptyStr(w.ConversationID, m.cfg.ConvID)
	ackID := w.EffectiveID()
	return m.sendPromptInternal(prompt, true, convID, ackID)
}

func formatWakeBanner(w WakeEvent) string {
	var parts []string
	if w.SwarmID != "" {
		parts = append(parts, w.SwarmID)
	}
	if w.MemberName != "" {
		parts = append(parts, "@"+w.MemberName)
	}
	if w.Seq > 0 {
		parts = append(parts, fmt.Sprintf("#%d", w.Seq))
	}
	prefix := "[wake]"
	if len(parts) > 0 {
		prefix += " " + strings.Join(parts, " · ")
	}
	body := firstNonEmptyStr(w.Reason, w.EffectivePrompt())
	if body == "" {
		return prefix
	}
	return prefix + " — " + body
}

func (m *Model) submitUserPrompt(raw string) tea.Cmd {
	if m.bidi == nil {
		m.setToast("Claude session unavailable", true)
		return nil
	}
	if m.turnBusy {
		m.promptQueue = append(m.promptQueue, raw)
		m.setToast(fmt.Sprintf("Prompt queued (%d pending)", len(m.promptQueue)), false)
		return nil
	}
	return m.sendPromptCmd(raw, false)
}

func (m *Model) drainNextQueuedCmd() tea.Cmd {
	if m.turnBusy || m.activeModal != ModalNone || m.bidi == nil {
		return nil
	}
	if len(m.promptQueue) > 0 {
		next := m.promptQueue[0]
		m.promptQueue = m.promptQueue[1:]
		return m.sendPromptCmd(next, false)
	}
	if !m.cfg.NoWake && len(m.wakeQueue) > 0 {
		next := m.wakeQueue[0]
		m.wakeQueue = m.wakeQueue[1:]
		return m.injectWakeCmd(next)
	}
	return nil
}

func (m *Model) sendPromptCmd(text string, isWake bool) tea.Cmd {
	return m.sendPromptInternal(text, isWake, "", "")
}

func (m *Model) sendPromptInternal(text string, isWake bool, ackConvID, ackID string) tea.Cmd {
	wasBusy := m.turnBusy
	m.turnBusy = true
	if !isWake {
		m.appendChatItem(ChatItem{
			ID:        fmt.Sprintf("user-%d", len(m.chatItems)+1),
			Kind:      ChatUser,
			Title:     "You",
			Text:      text,
			Status:    "completed",
			Timestamp: m.now(),
		})
		m.refreshChatViewport(true)
	}
	bidi := m.bidi
	daemon := m.daemon
	sendCmd := func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := bidi.SendUserMessage(ctx, text); err != nil {
			return BidiDoneMsg{Err: err}
		}
		if isWake && daemon != nil && ackConvID != "" && ackID != "" {
			ackCtx, ackCancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = daemon.AckWake(ackCtx, ackConvID, ackID)
			ackCancel()
		}
		return nil
	}
	if !wasBusy {
		return tea.Batch(sendCmd, m.spinner.Tick)
	}
	return sendCmd
}

func (m *Model) allowCurrentControl(sessionAllow bool) tea.Cmd {
	if len(m.controlQueue) == 0 {
		return m.advanceModalQueue()
	}
	ev := m.controlQueue[0]
	m.controlQueue = m.controlQueue[1:]
	if sessionAllow && ev.ToolName != "" {
		m.sessionAllowedTools[ev.ToolName] = true
	}
	dec := claudebidi.ControlDecision{
		Behavior:  "allow",
		ToolUseID: ev.CallID,
	}
	if sessionAllow && len(ev.PermissionSuggestions) > 0 {
		dec.UpdatedPermissions = ev.PermissionSuggestions
	}
	nextCmd := m.advanceModalQueue()
	respCmd := m.respondControlCmd(ev.RequestID, dec)
	if nextCmd != nil {
		return tea.Batch(respCmd, nextCmd)
	}
	return respCmd
}

func (m *Model) denyCurrentControl(reason string) tea.Cmd {
	if len(m.controlQueue) == 0 {
		return m.advanceModalQueue()
	}
	ev := m.controlQueue[0]
	m.controlQueue = m.controlQueue[1:]
	dec := claudebidi.ControlDecision{
		Behavior:  "deny",
		Message:   reason,
		ToolUseID: ev.CallID,
	}
	nextCmd := m.advanceModalQueue()
	respCmd := m.respondControlCmd(ev.RequestID, dec)
	if nextCmd != nil {
		return tea.Batch(respCmd, nextCmd)
	}
	return respCmd
}

func (m *Model) advanceModalQueue() tea.Cmd {
	if len(m.controlQueue) > 0 {
		m.activeModal = ModalCanUseTool
		m.modalBtnIdx = 0
		return m.controlAlertCmd(m.controlQueue[0])
	}
	if m.pendingAttention != nil {
		m.activeModal = ModalAttention
		return m.attentionAlertCmd(*m.pendingAttention)
	}
	m.activeModal = ModalNone
	if m.focus == PaneChat {
		m.composer.Focus()
	}
	return m.drainNextQueuedCmd()
}

func (m *Model) maybePromptPendingAttention() tea.Cmd {
	if m.activeModal != ModalNone || m.swarmDetail == nil || m.swarmDetail.Swarm == nil {
		return nil
	}
	for _, ev := range m.swarmDetail.Swarm.Attention {
		if ev.Pending && ev.DecisionState == "" && !m.handledAttnIDs[ev.presentationKey()] {
			m.openAttentionModal(ev)
			return m.attentionAlertCmd(ev)
		}
	}
	return nil
}

func (m *Model) emitDialogAlertCmd(key, title, body string) tea.Cmd {
	key = strings.TrimSpace(key)
	if key == "" {
		return nil
	}
	if _, already := m.alertedDialogKeys[key]; already {
		return nil
	}
	m.alertedDialogKeys[key] = struct{}{}
	m.alertedDialogOrder = append(m.alertedDialogOrder, key)
	for len(m.alertedDialogOrder) > maxAlertedDialogKeys {
		evict := m.alertedDialogOrder[0]
		m.alertedDialogOrder = m.alertedDialogOrder[1:]
		delete(m.alertedDialogKeys, evict)
	}
	mode := m.cfg.NotifyMode
	if mode == "" {
		mode = NotifyBell
	}
	w := m.cfg.NotifyWriter
	if mode == NotifyOff || w == nil {
		return nil
	}
	seq := FormatTerminalAlert(mode, title, body, m.cfg.Getenv)
	if seq == "" {
		return nil
	}
	return func() tea.Msg {
		m.notifyMu.Lock()
		defer m.notifyMu.Unlock()
		_, _ = w.Write([]byte(seq))
		return nil
	}
}

func (m *Model) controlAlertCmd(ev claudebidi.TurnEvent) tea.Cmd {
	key := "control:" + firstNonEmptyStr(ev.RequestID, ev.CallID, ev.ToolName)
	title := "Nectere: Tool Permission"
	if strings.EqualFold(strings.TrimSpace(ev.ToolName), "AskUserQuestion") {
		title = "Nectere: Question"
	}
	body := firstNonEmptyStr(ev.ToolName, "action")
	if reason := strings.TrimSpace(ev.DecisionReason); reason != "" {
		body += " — " + reason
	} else if bp := strings.TrimSpace(ev.BlockedPath); bp != "" {
		body += " (" + bp + ")"
	}
	return m.emitDialogAlertCmd(key, title, body)
}

func (m *Model) attentionAlertCmd(ev AttentionEvent) tea.Cmd {
	key := "attn:" + ev.presentationKey()
	title := "Nectere: Swarm Attention"
	if len(ev.Questions) > 0 {
		title = "Nectere: Swarm Question"
	}
	var parts []string
	if ev.MemberName != "" {
		parts = append(parts, "@"+ev.MemberName)
	}
	if ev.Kind != "" {
		parts = append(parts, ev.Kind)
	}
	if ev.Summary != "" {
		parts = append(parts, ev.Summary)
	}
	return m.emitDialogAlertCmd(key, title, strings.Join(parts, " · "))
}

func (ev AttentionEvent) presentationKey() string {
	return ev.ID + "." + ev.Revision
}

func (m *Model) openAttentionModal(ev AttentionEvent) {
	cp := ev
	m.pendingAttention = &cp
	m.attnQIdx = 0
	m.attnAnswers = make([]AttentionQuestionAnswer, len(ev.Questions))
	for i := range ev.Questions {
		m.attnAnswers[i] = AttentionQuestionAnswer{QuestionIndex: i}
	}
	m.attnInput.Reset()
	if len(ev.Questions) == 0 {
		m.attnInput.Blur()
	}
	m.activeModal = ModalAttention
	m.composer.Blur()
}

func isPostToolUseForwardable(toolName string) bool {
	switch strings.TrimSpace(toolName) {
	case "Write", "Edit", "MultiEdit", "NotebookEdit", "Bash":
		return true
	default:
		return false
	}
}

// Background tea.Cmd helpers.
func (m *Model) waitNextBidiEventCmd() tea.Cmd {
	bidi := m.bidi
	return func() tea.Msg {
		ev, ok := <-bidi.Events()
		if !ok {
			<-bidi.Done()
			return BidiDoneMsg{Err: bidi.Err()}
		}
		return TurnEventMsg{Event: ev}
	}
}

func (m *Model) startStreamsOnce() {
	if m.daemon == nil {
		return
	}
	m.streamOnce.Do(func() {
		d := m.daemon
		ctx := m.streamCtx
		ch := m.streamMsgCh
		send := func(msg tea.Msg) {
			select {
			case ch <- msg:
			case <-ctx.Done():
			}
		}
		go d.RunEventStream(ctx, func(ev SSEEvent) {
			send(SSEEventMsg{Event: ev})
		}, func(st string) {
			send(SSEStatusMsg{Status: st})
		})
		if convID := strings.TrimSpace(m.cfg.ConvID); convID != "" {
			go d.RunWakeStream(ctx, convID, func(wk WakeEvent) {
				send(WakeMsg{
					Wake:   wk,
					ConvID: firstNonEmptyStr(wk.ConversationID, convID),
					AckID:  wk.EffectiveID(),
				})
			}, func(st string) {
				send(WakeStatusMsg{Status: st})
			})
		}
	})
}

func (m *Model) waitNextStreamMsgCmd() tea.Cmd {
	ctx := m.streamCtx
	ch := m.streamMsgCh
	return func() tea.Msg {
		select {
		case msg := <-ch:
			return msg
		case <-ctx.Done():
			return nil
		}
	}
}

func (m *Model) respondControlCmd(requestID string, decision claudebidi.ControlDecision) tea.Cmd {
	bidi := m.bidi
	return func() tea.Msg {
		if bidi == nil {
			return nil
		}
		if err := bidi.RespondControl(requestID, decision); err != nil {
			return ControlAckMsg{Action: "control", Err: err}
		}
		return nil
	}
}

func (m *Model) interruptCmd() tea.Cmd {
	bidi := m.bidi
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		err := bidi.Interrupt(ctx)
		return ControlAckMsg{Action: "interrupt", Err: err}
	}
}

func (m *Model) setModelCmd(model string) tea.Cmd {
	bidi := m.bidi
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := bidi.SetModel(ctx, model)
		return ControlAckMsg{Action: "model", Value: model, Err: err}
	}
}

func (m *Model) setModeCmd(mode string) tea.Cmd {
	bidi := m.bidi
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := bidi.SetPermissionMode(ctx, mode)
		return ControlAckMsg{Action: "mode", Value: mode, Err: err}
	}
}

func (m *Model) loadDriverCmd() tea.Cmd {
	d := m.daemon
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		drv, err := d.GetDriver(ctx)
		return DriverLoadedMsg{Driver: drv, Err: err}
	}
}

func isSwarmInitTool(toolName string) bool {
	name := strings.TrimSpace(toolName)
	return name == "nex_swarm_init" || strings.HasSuffix(name, "__nex_swarm_init")
}

func isConversationSwarm(sw *SwarmSnapshot, convID string) bool {
	cid := strings.TrimSpace(convID)
	if sw == nil || cid == "" {
		return false
	}
	if strings.TrimSpace(sw.CoordinatorConvID) == cid {
		return true
	}
	for _, mem := range sw.Members {
		if mem != nil && strings.TrimSpace(mem.ConversationID) == cid {
			return true
		}
	}
	return false
}

func (m *Model) isActiveSwarmOwned() bool {
	cid := strings.TrimSpace(m.cfg.ConvID)
	if cid == "" {
		return true
	}
	if m.swarmDetail != nil && m.swarmDetail.Swarm != nil && (m.activeSwarmID == "" || m.swarmDetail.Swarm.SwarmID == m.activeSwarmID) {
		return isConversationSwarm(m.swarmDetail.Swarm, cid)
	}
	if m.activeSwarmID != "" {
		for _, sw := range m.swarms {
			if sw.SwarmID == m.activeSwarmID {
				coord := strings.TrimSpace(sw.CoordinatorConvID)
				if coord == "" {
					return true
				}
				return coord == cid
			}
		}
	}
	return true
}

// selectPreferredSwarm picks the best swarm for convID:
//  1. Active swarm coordinated by convID (newest UpdatedAt first)
//  2. Any swarm coordinated by convID (newest UpdatedAt first)
//  3. Fallback: active swarm (newest UpdatedAt first)
//  4. Fallback: first swarm in list
func selectPreferredSwarm(swarms []SwarmSummary, convID string) (swarmID string, owned bool) {
	if len(swarms) == 0 {
		return "", false
	}
	cid := strings.TrimSpace(convID)
	pickNewest := func(match func(SwarmSummary) bool) (string, bool) {
		var best SwarmSummary
		found := false
		for _, sw := range swarms {
			if !match(sw) {
				continue
			}
			if !found || sw.UpdatedAt.After(best.UpdatedAt) {
				best = sw
				found = true
			}
		}
		return best.SwarmID, found
	}
	if cid != "" {
		if id, ok := pickNewest(func(sw SwarmSummary) bool {
			return strings.TrimSpace(sw.CoordinatorConvID) == cid && sw.Status == "active"
		}); ok {
			return id, true
		}
		if id, ok := pickNewest(func(sw SwarmSummary) bool {
			return strings.TrimSpace(sw.CoordinatorConvID) == cid
		}); ok {
			return id, true
		}
	}
	if id, ok := pickNewest(func(sw SwarmSummary) bool { return sw.Status == "active" }); ok {
		return id, false
	}
	return swarms[0].SwarmID, false
}

func (m *Model) resetSwarmSelectionState() {
	m.swarmDetail = nil
	m.board = nil
	m.blackboard = nil
	m.proofReport = nil
	m.swarmCursor = 0
	m.memberCursor = 0
	if m.activeModal != ModalAttention {
		m.pendingAttention = nil
	}
}

func (m *Model) loadInitialSwarmCmd() tea.Cmd {
	d := m.daemon
	pinnedSwarm := strings.TrimSpace(m.pinnedSwarmID)
	convID := strings.TrimSpace(m.cfg.ConvID)
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if pinnedSwarm != "" {
			det, err := d.GetSwarm(ctx, pinnedSwarm)
			if err == nil && det != nil && det.Swarm != nil {
				return SwarmLoadedMsg{Detail: det, Switch: true}
			}
		}
		if convID != "" {
			det, err := d.GetSwarmByConversation(ctx, convID)
			if err == nil && det != nil && det.Swarm != nil {
				return SwarmLoadedMsg{Detail: det, Switch: true}
			}
		}
		swarms, err := d.ListSwarms(ctx)
		return SwarmListLoadedMsg{Swarms: swarms, Err: err}
	}
}

func (m *Model) loadSwarmCmd(swarmID string) tea.Cmd {
	d := m.daemon
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		det, err := d.GetSwarm(ctx, swarmID)
		return SwarmLoadedMsg{Detail: det, Err: err}
	}
}

func (m *Model) loadBoardCmd(swarmID string) tea.Cmd {
	d := m.daemon
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		board, err := d.GetBoard(ctx, swarmID, BoardQuery{Limit: 100, Tail: true})
		if err != nil {
			return BoardLoadedMsg{SwarmID: swarmID, Err: err}
		}
		bb, _ := d.GetBlackboard(ctx, swarmID)
		return BoardLoadedMsg{SwarmID: swarmID, Board: board, Entries: bb}
	}
}

func (m *Model) loadMeshCmd() tea.Cmd {
	d := m.daemon
	wsKey := m.cfg.WorkDir
	swarmID := m.activeSwarmID
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		peers, pErr := d.GetFederationPeers(ctx, true)
		graph, gErr := d.GetWorkspaceGraph(ctx, wsKey, swarmID)
		if pErr != nil && gErr != nil {
			return MeshLoadedMsg{Err: pErr}
		}
		return MeshLoadedMsg{Peers: peers, Graph: graph}
	}
}

func (m *Model) verifySwarmCmd(swarmID string) tea.Cmd {
	d := m.daemon
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		rep, err := d.VerifySwarm(ctx, swarmID, false, true)
		return ProofsLoadedMsg{SwarmID: swarmID, Report: rep, Err: err}
	}
}

func (m *Model) loadTranscriptCmd(convID string) tea.Cmd {
	d := m.daemon
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		tr, err := d.GetTranscript(ctx, convID, 50)
		return TranscriptLoadedMsg{ConvID: convID, Transcript: tr, Err: err}
	}
}

func (m *Model) forwardPostToolUseCmd(callID, toolName string, input map[string]any, resultText string, step int) tea.Cmd {
	d := m.daemon
	convID := m.cfg.ConvID
	var wsPaths []string
	if strings.TrimSpace(m.cfg.WorkDir) != "" {
		wsPaths = []string{m.cfg.WorkDir}
	}
	argsCopy := maps.Clone(input)
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		resp, err := d.PostToolUse(ctx, PostToolUseRequest{
			ConversationID: convID,
			WorkspacePaths: wsPaths,
			StepIdx:        step,
			Result:         resultText,
			ToolCall: &HookToolCall{
				ID:   callID,
				Name: toolName,
				Args: argsCopy,
			},
		})
		if err != nil || resp == nil {
			return PostToolUseResultMsg{Err: err}
		}
		return PostToolUseResultMsg{Advisory: resp.OverwriteResult}
	}
}

func (m *Model) resolveAttentionCmd(eventID string, allow bool, answer string, answers []AttentionQuestionAnswer) tea.Cmd {
	d := m.daemon
	sid := m.activeSwarmID
	ansCopy := slices.Clone(answers)
	var revision string
	if ev := m.pendingAttention; ev != nil && ev.ID == eventID {
		revision = ev.Revision
	}
	requestID := rand.Text()
	return func() tea.Msg {
		if d == nil || sid == "" {
			return AttentionResolvedMsg{EventID: eventID, Err: fmt.Errorf("no active swarm")}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if revision == "" {
			return AttentionResolvedMsg{EventID: eventID, Err: fmt.Errorf("open the current dashboard to answer this request")}
		}
		req := ResolveAttentionRequest{
			ExpectedRevision: revision,
			RequestID:        requestID,
			Allow:            allow,
			Answer:           strings.TrimSpace(answer),
		}
		if len(ansCopy) > 0 {
			req.Answers = ansCopy
		}
		res, err := d.ResolveAttention(ctx, sid, eventID, req)
		if err != nil {
			return AttentionResolvedMsg{EventID: eventID, Revision: revision, Err: err}
		}
		return AttentionResolvedMsg{EventID: eventID, Revision: revision, Allow: allow, Swarm: res.Swarm, Outcome: res.Outcome, EffectiveStats: res.EffectiveStats}
	}
}

func (m *Model) sortedTaskNames() []string {
	if m.swarmDetail == nil || m.swarmDetail.Swarm == nil {
		return nil
	}
	sw := m.swarmDetail.Swarm
	if len(sw.TaskOrder) > 0 {
		out := make([]string, 0, len(sw.TaskOrder))
		seen := make(map[string]bool, len(sw.TaskOrder))
		for _, name := range sw.TaskOrder {
			if sw.Tasks[name] != nil && !seen[name] {
				out = append(out, name)
				seen[name] = true
			}
		}
		var rest []string
		for name := range sw.Tasks {
			if !seen[name] {
				rest = append(rest, name)
			}
		}
		slices.Sort(rest)
		return append(out, rest...)
	}
	names := make([]string, 0, len(sw.Tasks))
	for name := range sw.Tasks {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func (m *Model) sortedSwarmMembers() []*MemberRecord {
	if m.swarmDetail == nil || m.swarmDetail.Swarm == nil {
		return nil
	}
	names := make([]string, 0, len(m.swarmDetail.Swarm.Members))
	for name := range m.swarmDetail.Swarm.Members {
		names = append(names, name)
	}
	slices.Sort(names)
	out := make([]*MemberRecord, 0, len(names))
	for _, name := range names {
		if mem := m.swarmDetail.Swarm.Members[name]; mem != nil {
			out = append(out, mem)
		}
	}
	return out
}

func (m *Model) swarmCursorItems() []swarmCursorItem {
	var out []swarmCursorItem
	for _, name := range m.sortedTaskNames() {
		out = append(out, swarmCursorItem{Kind: "task", Name: name})
	}
	for _, mem := range m.sortedSwarmMembers() {
		out = append(out, swarmCursorItem{Kind: "member", Name: mem.Name})
	}
	return out
}

func (m *Model) selectedTaskName() string {
	items := m.swarmCursorItems()
	if len(items) == 0 {
		return ""
	}
	idx := min(max(m.swarmCursor, 0), len(items)-1)
	if items[idx].Kind == "task" {
		return items[idx].Name
	}
	tasks := m.sortedTaskNames()
	if len(tasks) > 0 {
		return tasks[0]
	}
	return ""
}

func (m *Model) selectedMemberName() string {
	items := m.swarmCursorItems()
	if len(items) == 0 {
		return ""
	}
	idx := min(max(m.swarmCursor, 0), len(items)-1)
	if items[idx].Kind == "member" {
		return items[idx].Name
	}
	if m.swarmDetail != nil && m.swarmDetail.Swarm != nil {
		if t := m.swarmDetail.Swarm.Tasks[items[idx].Name]; t != nil && t.Assignee != "" {
			return t.Assignee
		}
	}
	members := m.sortedSwarmMembers()
	for _, mem := range members {
		if mem.Role != "coordinator" && mem.State != "killed" {
			return mem.Name
		}
	}
	if len(members) > 0 {
		return members[0].Name
	}
	return ""
}

func (m *Model) swarmHoldCmd() tea.Cmd {
	d, sid, task := m.daemon, m.activeSwarmID, m.selectedTaskName()
	if d == nil || sid == "" || task == "" {
		m.setToast("Select a task to hold", true)
		return nil
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		res, err := d.HoldTask(ctx, sid, task, "held via nectere-tui")
		if err != nil {
			return ActionResultMsg{Err: err}
		}
		return ActionResultMsg{Toast: "Held task " + task, SwarmDetail: surgeryToDetail(res)}
	}
}

func (m *Model) swarmResumeCmd() tea.Cmd {
	d, sid, task := m.daemon, m.activeSwarmID, m.selectedTaskName()
	if d == nil || sid == "" || task == "" {
		m.setToast("Select a task to resume", true)
		return nil
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		res, err := d.ResumeTask(ctx, sid, task, "resumed via nectere-tui")
		if err != nil {
			return ActionResultMsg{Err: err}
		}
		return ActionResultMsg{Toast: "Resumed task " + task, SwarmDetail: surgeryToDetail(res)}
	}
}

func (m *Model) swarmSkipCmd() tea.Cmd {
	d, sid, task := m.daemon, m.activeSwarmID, m.selectedTaskName()
	if d == nil || sid == "" || task == "" {
		m.setToast("Select a task to skip", true)
		return nil
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		res, err := d.SkipTask(ctx, sid, task, "skipped via nectere-tui", false, nil)
		if err != nil {
			return ActionResultMsg{Err: err}
		}
		return ActionResultMsg{Toast: "Skipped task " + task, SwarmDetail: surgeryToDetail(res)}
	}
}

func (m *Model) swarmCancelCmd() tea.Cmd {
	d, sid, task := m.daemon, m.activeSwarmID, m.selectedTaskName()
	if d == nil || sid == "" || task == "" {
		m.setToast("Select a task to cancel", true)
		return nil
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		res, err := d.CancelTask(ctx, sid, task, "cancelled via nectere-tui", false)
		if err != nil {
			return ActionResultMsg{Err: err}
		}
		return ActionResultMsg{Toast: "Cancelled task " + task, SwarmDetail: surgeryToDetail(res)}
	}
}

func (m *Model) swarmKillMemberCmd() tea.Cmd {
	d, sid, member := m.daemon, m.activeSwarmID, m.selectedMemberName()
	if d == nil || sid == "" || member == "" {
		m.setToast("Select a member to kill", true)
		return nil
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := d.KillMember(ctx, sid, member, true); err != nil {
			return ActionResultMsg{Err: err}
		}
		return ActionResultMsg{Toast: "Killed member @" + member}
	}
}

func (m *Model) swarmFinishCmd() tea.Cmd {
	d, sid := m.daemon, m.activeSwarmID
	if d == nil || sid == "" {
		m.setToast("No active swarm to finish", true)
		return nil
	}
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		detail, err := d.finishSwarmDetail(ctx, sid, "completed", true, false)
		if err != nil {
			return ActionResultMsg{Err: err}
		}
		return ActionResultMsg{Toast: "Finished swarm " + sid, SwarmDetail: detail}
	}
}

func surgeryToDetail(res *TaskSurgeryResponse) *SwarmDetailResponse {
	if res == nil || res.Swarm == nil {
		return nil
	}
	return &SwarmDetailResponse{
		Outcome:        res.Outcome,
		Swarm:          res.Swarm,
		ReadyTasks:     res.ReadyTasks,
		EffectiveStats: res.EffectiveStats,
		OrphanHints:    res.OrphanHints,
	}
}

// A refresh from the previous selection or an older board revision must
// never replace a decision the operator is already looking at.
func (m *Model) acceptSwarmUpdate(s *SwarmSnapshot) bool {
	return m.acceptSwarmUpdateWithSwitch(s, false)
}

func (m *Model) acceptSwarmUpdateWithSwitch(s *SwarmSnapshot, allowSwitch bool) bool {
	if s == nil {
		return false
	}
	if m.activeSwarmID != "" && s.SwarmID != m.activeSwarmID && !allowSwitch {
		return false
	}
	return m.swarmDetail == nil || m.swarmDetail.Swarm == nil ||
		m.swarmDetail.Swarm.SwarmID != s.SwarmID || s.BoardSeq >= m.swarmDetail.Swarm.BoardSeq
}
