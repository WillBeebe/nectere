package tui

import (
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/claude/tui/internal/claudebidi"
	tea "github.com/charmbracelet/bubbletea"
)

func (m *Model) handleKeyMsg(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	if msg.Type == tea.KeyCtrlC {
		return m.handleCtrlC()
	}

	// Route modal keys first.
	if m.activeModal != ModalNone {
		return m.handleModalKey(msg)
	}

	// Global pane toggle (Ctrl+B) and quick inspector shortcuts.
	switch msg.Type {
	case tea.KeyCtrlB:
		if m.focus == PaneChat {
			m.focus = PaneInspector
			m.composer.Blur()
		} else {
			m.focus = PaneChat
			m.composer.Focus()
		}
		return m, nil
	case tea.KeyCtrlO:
		m.toggleLatestToolBlock()
		m.refreshChatViewport(false)
		return m, nil
	case tea.KeyCtrlE:
		m.toggleAllToolBlocks()
		m.refreshChatViewport(false)
		return m, nil
	case tea.KeyPgUp:
		if m.focus == PaneChat {
			m.chatVP.PageUp()
		} else {
			m.inspectorVP.PageUp()
		}
		return m, nil
	case tea.KeyPgDown:
		if m.focus == PaneChat {
			m.chatVP.PageDown()
		} else {
			m.inspectorVP.PageDown()
		}
		return m, nil
	}

	if m.focus == PaneInspector {
		return m.handleInspectorKey(msg)
	}

	return m.handleChatComposerKey(msg)
}

func (m *Model) handleCtrlC() (tea.Model, tea.Cmd) {
	now := m.now()
	if m.activeModal == ModalStopGuard {
		return m, m.performCleanExit()
	}

	isDouble := !m.lastCtrlCAt.IsZero() && now.Sub(m.lastCtrlCAt) <= doubleCtrlCWindow
	m.lastCtrlCAt = now

	if isDouble {
		return m, m.initiateQuit()
	}

	if m.activeModal == ModalCanUseTool {
		return m, m.denyCurrentControl("Interrupted by user")
	}
	if m.activeModal == ModalAttention {
		m.pendingAttention = nil
		m.attnInput.Blur()
		m.setToast("Attention deferred (still pending — press 'a' in Swarm tab)", false)
		return m, m.advanceModalQueue()
	}

	if m.turnBusy && m.bidi != nil {
		if len(m.promptQueue) > 0 {
			dropped := len(m.promptQueue)
			m.promptQueue = nil
			m.setToast(fmt.Sprintf("Interrupt sent & cleared %d queued prompt(s) — press Ctrl+C again to exit", dropped), false)
		} else {
			m.setToast("Interrupt sent — press Ctrl+C again to exit", false)
		}
		return m, m.interruptCmd()
	}

	if strings.TrimSpace(m.composer.Value()) != "" {
		m.composer.Reset()
		m.historyIdx = -1
		m.setToast("Cleared input — press Ctrl+C again to exit", false)
		return m, nil
	}

	m.setToast("Press Ctrl+C again to exit", false)
	return m, nil
}

func (m *Model) handleModalKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch m.activeModal {
	case ModalCanUseTool:
		if len(m.controlQueue) == 0 {
			return m, m.advanceModalQueue()
		}
		switch msg.String() {
		case "y", "a":
			return m, m.allowCurrentControl(false)
		case "s":
			return m, m.allowCurrentControl(true)
		case "n", "d", "esc":
			return m, m.denyCurrentControl("Denied by user")
		case "left", "shift+tab":
			m.modalBtnIdx = (m.modalBtnIdx + 2) % 3
			return m, nil
		case "right", "tab":
			m.modalBtnIdx = (m.modalBtnIdx + 1) % 3
			return m, nil
		case "enter":
			switch m.modalBtnIdx {
			case 0:
				return m, m.allowCurrentControl(false)
			case 1:
				return m, m.allowCurrentControl(true)
			default:
				return m, m.denyCurrentControl("Denied by user")
			}
		}

	case ModalStopGuard:
		switch msg.String() {
		case "y", "q":
			return m, m.performCleanExit()
		case "n", "esc":
			return m, m.advanceModalQueue()
		case "left", "right", "tab":
			m.modalBtnIdx = (m.modalBtnIdx + 1) % 2
			return m, nil
		case "enter":
			if m.modalBtnIdx == 1 {
				return m, m.performCleanExit()
			}
			return m, m.advanceModalQueue()
		}

	case ModalAttention:
		ev := m.pendingAttention
		if ev == nil {
			m.attnInput.Blur()
			return m, m.advanceModalQueue()
		}
		if msg.Type == tea.KeyEsc {
			m.pendingAttention = nil
			m.attnInput.Blur()
			m.setToast("Attention deferred (still pending — press 'a' in Swarm tab)", false)
			return m, m.advanceModalQueue()
		}
		if len(ev.Questions) == 0 {
			switch msg.String() {
			case "y":
				if !m.attnInput.Focused() || m.attnInput.Value() == "" {
					return m, m.resolveAttentionCmd(ev.ID, true, m.attnInput.Value(), nil)
				}
			case "n":
				if !m.attnInput.Focused() || m.attnInput.Value() == "" {
					return m, m.resolveAttentionCmd(ev.ID, false, m.attnInput.Value(), nil)
				}
			case "ctrl+y":
				return m, m.resolveAttentionCmd(ev.ID, true, m.attnInput.Value(), nil)
			case "ctrl+n":
				return m, m.resolveAttentionCmd(ev.ID, false, m.attnInput.Value(), nil)
			case "tab":
				if m.attnInput.Focused() {
					m.attnInput.Blur()
				} else {
					m.attnInput.Focus()
				}
				return m, nil
			case "enter":
				return m, m.resolveAttentionCmd(ev.ID, true, m.attnInput.Value(), nil)
			}
			var cmd tea.Cmd
			m.attnInput, cmd = m.attnInput.Update(msg)
			return m, cmd
		}

		// Structured questions mode.
		if m.attnQIdx < len(ev.Questions) {
			q := ev.Questions[m.attnQIdx]
			if !m.attnInput.Focused() && len(msg.Runes) == 1 {
				r := msg.Runes[0]
				if r >= '1' && r <= '9' {
					optIdx := int(r - '1')
					if optIdx < len(q.Options) {
						optID := q.Options[optIdx].ID
						ans := &m.attnAnswers[m.attnQIdx]
						if q.IsMultiSelect {
							if slices.Contains(ans.SelectedOptionIDs, optID) {
								ans.SelectedOptionIDs = slices.DeleteFunc(ans.SelectedOptionIDs, func(s string) bool { return s == optID })
							} else {
								ans.SelectedOptionIDs = append(ans.SelectedOptionIDs, optID)
							}
						} else {
							ans.SelectedOptionIDs = []string{optID}
						}
						return m, nil
					}
				}
			}
			switch msg.String() {
			case "tab":
				if m.attnInput.Focused() {
					m.attnInput.Blur()
				} else {
					m.attnInput.Focus()
				}
				return m, nil
			case "enter":
				if m.attnInput.Focused() {
					m.attnAnswers[m.attnQIdx].WriteInResponse = strings.TrimSpace(m.attnInput.Value())
					m.attnInput.Reset()
					m.attnInput.Blur()
				}
				if m.attnQIdx+1 < len(ev.Questions) {
					m.attnQIdx++
					return m, nil
				}
				return m, m.resolveAttentionCmd(ev.ID, true, "", m.attnAnswers)
			}
			if m.attnInput.Focused() {
				var cmd tea.Cmd
				m.attnInput, cmd = m.attnInput.Update(msg)
				return m, cmd
			}
		}
	}
	return m, nil
}

func (m *Model) handleInspectorKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "1":
		m.inspectorTab = TabSwarm
		m.refreshInspectorViewport()
		return m, nil
	case "2":
		m.inspectorTab = TabBoard
		m.refreshInspectorViewport()
		if m.daemon != nil && m.activeSwarmID != "" {
			return m, m.loadBoardCmd(m.activeSwarmID)
		}
		return m, nil
	case "3":
		m.inspectorTab = TabMesh
		m.refreshInspectorViewport()
		if m.daemon != nil {
			return m, m.loadMeshCmd()
		}
		return m, nil
	case "4":
		m.inspectorTab = TabProofs
		m.refreshInspectorViewport()
		return m, nil
	case "[", "left":
		m.inspectorTab = InspectorTab((int(m.inspectorTab) + 3) % 4)
		m.refreshInspectorViewport()
		return m, nil
	case "]", "right":
		m.inspectorTab = InspectorTab((int(m.inspectorTab) + 1) % 4)
		m.refreshInspectorViewport()
		return m, nil
	case "esc":
		m.focus = PaneChat
		m.composer.Focus()
		return m, nil
	}

	switch m.inspectorTab {
	case TabSwarm:
		items := m.swarmCursorItems()
		switch msg.String() {
		case "up", "ctrl+p":
			if m.swarmCursor > 0 {
				m.swarmCursor--
			}
			m.refreshInspectorViewport()
			return m, nil
		case "down", "ctrl+n":
			if m.swarmCursor+1 < len(items) {
				m.swarmCursor++
			}
			m.refreshInspectorViewport()
			return m, nil
		case "h":
			return m, m.swarmHoldCmd()
		case "r":
			return m, m.swarmResumeCmd()
		case "s":
			return m, m.swarmSkipCmd()
		case "x":
			return m, m.swarmCancelCmd()
		case "k":
			return m, m.swarmKillMemberCmd()
		case "f":
			return m, m.swarmFinishCmd()
		case "a":
			if m.swarmDetail != nil && m.swarmDetail.Swarm != nil {
				for i := range m.swarmDetail.Swarm.Attention {
					ev := m.swarmDetail.Swarm.Attention[i]
					if ev.Pending {
						m.openAttentionModal(ev)
						return m, nil
					}
				}
			}
			m.setToast("No pending attention events", false)
			return m, nil
		}

	case TabBoard:
		switch msg.String() {
		case "up":
			m.inspectorVP.ScrollUp(1)
			return m, nil
		case "down":
			m.inspectorVP.ScrollDown(1)
			return m, nil
		case "r":
			if m.daemon != nil && m.activeSwarmID != "" {
				return m, m.loadBoardCmd(m.activeSwarmID)
			}
		}

	case TabMesh:
		switch msg.String() {
		case "up":
			m.inspectorVP.ScrollUp(1)
			return m, nil
		case "down":
			m.inspectorVP.ScrollDown(1)
			return m, nil
		case "r":
			if m.daemon != nil {
				return m, m.loadMeshCmd()
			}
		}

	case TabProofs:
		members := m.sortedSwarmMembers()
		switch msg.String() {
		case "v":
			if m.daemon != nil && m.activeSwarmID != "" {
				m.setToast("Verifying Nexum proofs…", false)
				return m, m.verifySwarmCmd(m.activeSwarmID)
			}
			m.setToast("No active swarm to verify", true)
			return m, nil
		case "up", "ctrl+p":
			if m.memberCursor > 0 {
				m.memberCursor--
			}
			m.refreshInspectorViewport()
			return m, nil
		case "down", "ctrl+n":
			if m.memberCursor+1 < len(members) {
				m.memberCursor++
			}
			m.refreshInspectorViewport()
			return m, nil
		case "enter", "t":
			if m.daemon != nil && m.memberCursor >= 0 && m.memberCursor < len(members) {
				cid := members[m.memberCursor].ConversationID
				if cid != "" {
					return m, m.loadTranscriptCmd(cid)
				}
			}
			return m, nil
		}
	}
	return m, nil
}

func (m *Model) handleChatComposerKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.Type {
	case tea.KeyCtrlJ:
		m.composer.InsertRune('\n')
		return m, nil
	case tea.KeyUp:
		if m.composer.Line() == 0 && len(m.inputHistory) > 0 {
			if m.historyIdx == -1 {
				m.historyDraft = m.composer.Value()
				m.historyIdx = len(m.inputHistory) - 1
			} else if m.historyIdx > 0 {
				m.historyIdx--
			}
			m.composer.SetValue(m.inputHistory[m.historyIdx])
			m.composer.CursorEnd()
			return m, nil
		}
	case tea.KeyDown:
		if m.historyIdx != -1 && m.composer.Line() >= m.composer.LineCount()-1 {
			if m.historyIdx < len(m.inputHistory)-1 {
				m.historyIdx++
				m.composer.SetValue(m.inputHistory[m.historyIdx])
			} else {
				m.historyIdx = -1
				m.composer.SetValue(m.historyDraft)
				m.historyDraft = ""
			}
			m.composer.CursorEnd()
			return m, nil
		}
	case tea.KeyEnter:
		if msg.Alt {
			m.composer.InsertRune('\n')
			return m, nil
		}
		raw := strings.TrimSpace(m.composer.Value())
		if raw == "" {
			return m, nil
		}
		m.composer.Reset()
		m.historyIdx = -1
		m.historyDraft = ""
		m.recordInputHistory(raw)

		if strings.HasPrefix(raw, "/") {
			return m.handleSlashCommand(raw)
		}
		return m, m.submitUserPrompt(raw)
	}

	var cmd tea.Cmd
	m.composer, cmd = m.composer.Update(msg)
	return m, cmd
}

func (m *Model) recordInputHistory(s string) {
	if n := len(m.inputHistory); n > 0 && m.inputHistory[n-1] == s {
		return
	}
	m.inputHistory = append(m.inputHistory, s)
	if len(m.inputHistory) > 200 {
		m.inputHistory = slices.Clone(m.inputHistory[len(m.inputHistory)-200:])
	}
}

func (m *Model) handleSlashCommand(raw string) (tea.Model, tea.Cmd) {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) == 0 {
		return m, nil
	}
	cmdName := strings.ToLower(fields[0])
	arg := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(raw), fields[0]))

	switch cmdName {
	case "/swarm":
		m.inspectorTab = TabSwarm
		m.focus = PaneInspector
		m.composer.Blur()
		if arg != "" {
			if strings.EqualFold(arg, "auto") || strings.EqualFold(arg, "own") {
				m.pinnedSwarmID = ""
				m.resetSwarmSelectionState()
				m.activeSwarmID = ""
				if m.daemon != nil {
					m.daemon.SetDashboardURL("")
					return m, m.loadInitialSwarmCmd()
				}
				m.refreshInspectorViewport()
				return m, nil
			}
			if m.activeSwarmID != arg {
				m.resetSwarmSelectionState()
			}
			m.pinnedSwarmID = arg
			m.activeSwarmID = arg
			if m.daemon != nil {
				m.daemon.SetDashboardURL(arg)
				return m, tea.Batch(m.loadSwarmCmd(arg), m.loadBoardCmd(arg))
			}
		} else if m.daemon != nil {
			if m.pinnedSwarmID != "" {
				return m, tea.Batch(m.loadSwarmCmd(m.pinnedSwarmID), m.loadBoardCmd(m.pinnedSwarmID))
			}
			return m, m.loadInitialSwarmCmd()
		}
		m.refreshInspectorViewport()
		return m, nil

	case "/model":
		if arg == "" {
			m.appendSystemNote(fmt.Sprintf("Current model: %s (aliases: haiku, sonnet, opus, sonnet[1m], opus[1m])", m.cfg.Model))
			return m, nil
		}
		if m.bidi == nil {
			m.setToast("Claude session unavailable", true)
			return m, nil
		}
		return m, m.setModelCmd(arg)

	case "/effort":
		eff := firstNonEmptyStr(m.cfg.Effort, "default")
		if arg == "" {
			m.appendSystemNote("Startup effort: " + eff + " (Claude CLI --effort applies at startup only; restart with --effort <low|medium|high|xhigh|max> to change)")
			return m, nil
		}
		norm := strings.ToLower(arg)
		if norm == "med" {
			norm = "medium"
		}
		switch norm {
		case "low", "medium", "high", "xhigh", "max":
			msg := fmt.Sprintf("Claude CLI --effort applies at startup only (current startup effort: %s; restart with --effort %s)", eff, norm)
			m.setToast(msg, false)
			m.appendSystemNote(msg)
		default:
			m.setToast("Invalid effort (startup-only --effort accepts low|medium|high|xhigh|max)", true)
		}
		return m, nil

	case "/mode":
		if arg == "" {
			m.appendSystemNote(fmt.Sprintf("Current permission mode: %s (valid: default, acceptEdits, plan, auto, dontAsk, bypassPermissions)", m.cfg.PermissionMode))
			return m, nil
		}
		norm := claudebidi.NormalizePermissionMode(arg)
		if err := claudebidi.ValidatePermissionForUID(norm, m.cfg.GetEUID()); err != nil {
			m.setToast(err.Error(), true)
			return m, nil
		}
		if m.bidi == nil {
			m.cfg.PermissionMode = norm
			m.setToast("Permission mode set to "+norm, false)
			return m, nil
		}
		return m, m.setModeCmd(norm)

	case "/interrupt":
		if m.bidi == nil {
			m.setToast("Claude session unavailable", true)
			return m, nil
		}
		return m, m.interruptCmd()

	case "/board":
		m.inspectorTab = TabBoard
		m.focus = PaneInspector
		m.composer.Blur()
		m.refreshInspectorViewport()
		if m.daemon != nil && m.activeSwarmID != "" {
			return m, m.loadBoardCmd(m.activeSwarmID)
		}
		return m, nil

	case "/mesh":
		m.inspectorTab = TabMesh
		m.focus = PaneInspector
		m.composer.Blur()
		m.refreshInspectorViewport()
		if m.daemon != nil {
			return m, m.loadMeshCmd()
		}
		return m, nil

	case "/proofs":
		m.inspectorTab = TabProofs
		m.focus = PaneInspector
		m.composer.Blur()
		m.refreshInspectorViewport()
		if m.daemon != nil && m.activeSwarmID != "" && m.proofReport == nil {
			return m, m.verifySwarmCmd(m.activeSwarmID)
		}
		return m, nil

	case "/wakes":
		switch strings.ToLower(arg) {
		case "on":
			m.cfg.NoWake = false
			m.setToast("Auto-wake enabled", false)
		case "off":
			m.cfg.NoWake = true
			m.setToast("Auto-wake disabled (toast-only)", false)
		case "flush":
			if !m.turnBusy && len(m.wakeQueue) > 0 && m.bidi != nil {
				next := m.wakeQueue[0]
				m.wakeQueue = m.wakeQueue[1:]
				return m, m.injectWakeCmd(next)
			}
		default:
			var b strings.Builder
			fmt.Fprintf(&b, "Wake stream: %s | auto-wake: %v | queued: %d | seen: %d",
				firstNonEmptyStr(m.wakeStreamStat, "unknown"), !m.cfg.NoWake, len(m.wakeQueue), len(m.seenWakeKeys))
			for i, wk := range m.wakeHistory {
				if i >= 5 {
					break
				}
				fmt.Fprintf(&b, "\n  - [%s] %s", firstNonEmptyStr(wk.SwarmID, "session"), trimRunes(wk.EffectivePrompt(), 80))
			}
			m.appendSystemNote(b.String())
		}
		return m, nil

	case "/notify":
		if arg == "" {
			mode := m.cfg.NotifyMode
			if mode == "" {
				mode = NotifyBell
			}
			m.appendSystemNote(fmt.Sprintf("Dialog alert mode: %s (valid: off, bell, desktop; env %s or --notify)", mode, EnvNotify))
			return m, nil
		}
		mode, err := ParseNotifyMode(arg)
		if err != nil {
			m.setToast(err.Error(), true)
			return m, nil
		}
		m.cfg.NotifyMode = mode
		m.setToast("Dialog alerts set to "+string(mode), false)
		return m, nil

	case "/url":
		if m.daemon == nil || m.daemon.DashboardURL() == "" {
			m.appendSystemNote("Dashboard URL unavailable (daemon offline)")
		} else {
			u := m.daemon.DashboardURL()
			hdr := "Dashboard URL:"
			if m.activeSwarmID != "" && !m.isActiveSwarmOwned() && m.pinnedSwarmID == "" {
				hdr = "Dashboard URL (fallback — not owned by this session):"
			}
			m.appendSystemNote(hdr + "\n" + u)
			m.setToast("Dashboard URL: "+u, false)
		}
		return m, nil

	case "/clear":
		m.chatItems = nil
		clear(m.chatIndexByID)
		m.refreshChatViewport(false)
		m.setToast("Chat cleared", false)
		return m, nil

	case "/quit", "/exit":
		return m, m.initiateQuit()

	case "/help":
		m.appendSystemNote("Commands: /swarm [id|auto], /model <m>, /effort (startup-only), /mode <mode>, /notify [off|bell|desktop], /interrupt, /board, /mesh, /proofs, /wakes [on|off|flush], /url, /clear, /quit (other /commands forward to Claude)\nKeys: Ctrl+B toggle Chat/Inspector | Ctrl+O toggle tool block | Ctrl+E toggle all | 1-4 tabs | Swarm: h hold, r resume, s skip, x cancel, k kill, f finish, a attention | Proofs: v verify, Enter transcript\nSelection: Hold Shift while dragging to select/copy text (or launch with --no-mouse)")
		return m, nil

	default:
		if m.bidi == nil {
			m.setToast("Unknown command: "+cmdName+" (Claude session unavailable)", true)
			return m, nil
		}
		return m, m.submitUserPrompt(raw)
	}
}
