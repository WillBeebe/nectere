package tui

import (
	"context"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/claude/tui/internal/claudebidi"
	"github.com/charmbracelet/bubbles/spinner"
	"github.com/charmbracelet/bubbles/textarea"
	"github.com/charmbracelet/bubbles/textinput"
	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
)

const (
	SplitWidthThreshold   = 110
	doubleCtrlCWindow     = 1500 * time.Millisecond
	maxSeenWakeEntries    = 2048
	maxWakeHistoryEntries = 100
)

// BidiClient abstracts *claudebidi.BidiSession for live execution and mock testing.
type BidiClient interface {
	SendUserMessage(ctx context.Context, text string) error
	RespondControl(requestID string, decision claudebidi.ControlDecision) error
	Interrupt(ctx context.Context) error
	SetModel(ctx context.Context, model string) error
	SetPermissionMode(ctx context.Context, mode string) error
	Events() <-chan claudebidi.TurnEvent
	Done() <-chan struct{}
	Err() error
	StderrTail() string
	Close() error
}

// Config configures the Bubble Tea Model.
type Config struct {
	SessionID      string
	ConvID         string
	SwarmID        string
	Model          string
	Effort         string
	PermissionMode string
	WorkDir        string
	NoWake         bool
	NotifyMode     NotifyMode
	NotifyWriter   io.Writer
	Version        string
	InitialPrompt  string
	GetEUID        func() int
	Getenv         func(string) string
	Now            func() time.Time
}

// PaneFocus identifies which primary pane holds focus (or is visible in narrow mode).
type PaneFocus int

const (
	PaneChat PaneFocus = iota
	PaneInspector
)

// InspectorTab identifies the 4 right-pane tabs.
type InspectorTab int

const (
	TabSwarm InspectorTab = iota
	TabBoard
	TabMesh
	TabProofs
)

func (t InspectorTab) Label() string {
	switch t {
	case TabSwarm:
		return "Swarm"
	case TabBoard:
		return "Board"
	case TabMesh:
		return "Mesh"
	case TabProofs:
		return "Proofs"
	default:
		return "Swarm"
	}
}

// ModalKind identifies the active modal overlay.
type ModalKind int

const (
	ModalNone ModalKind = iota
	ModalCanUseTool
	ModalAttention
	ModalStopGuard
)

// ChatItemKind identifies items rendered in the chat transcript pane.
type ChatItemKind int

const (
	ChatUser ChatItemKind = iota
	ChatAssistant
	ChatThinking
	ChatTool
	ChatWake
	ChatSystem
	ChatError
)

// ChatItem represents one entry in the chat stream.
type ChatItem struct {
	ID         string
	Kind       ChatItemKind
	Title      string
	Text       string
	ToolName   string
	CallID     string
	ToolInput  map[string]any
	ToolOutput string
	Status     string
	Collapsed  bool
	Streaming  bool
	Timestamp  time.Time
}

type trackedToolCall struct {
	Name  string
	Input map[string]any
}

// Tea messages emitted by background commands and streams.
type (
	TurnEventMsg  struct{ Event claudebidi.TurnEvent }
	BidiDoneMsg   struct{ Err error }
	SSEEventMsg   struct{ Event SSEEvent }
	SSEStatusMsg  struct{ Status string }
	WakeMsg struct {
		Wake   WakeEvent
		ConvID string
		AckID  string
	}
	WakeStatusMsg struct{ Status string }

	SwarmListLoadedMsg struct {
		Swarms []SwarmSummary
		Err    error
	}
	SwarmLoadedMsg struct {
		Detail *SwarmDetailResponse
		Switch bool
		Err    error
	}
	BoardLoadedMsg struct {
		SwarmID string
		Board   *BoardWindowResult
		Entries []BlackboardEntry
		Err     error
	}
	MeshLoadedMsg struct {
		Peers *FederationPeersSnapshot
		Graph *WorkspaceGraphResponse
		Err   error
	}
	ProofsLoadedMsg struct {
		SwarmID string
		Report  *SwarmProofReport
		Err     error
	}
	TranscriptLoadedMsg struct {
		ConvID     string
		Transcript *TranscriptPayload
		Err        error
	}
	DriverLoadedMsg struct {
		Driver *DriverMeta
		Err    error
	}
	ActionResultMsg struct {
		Toast       string
		SwarmDetail *SwarmDetailResponse
		Err         error
	}
	PostToolUseResultMsg struct {
		Advisory string
		Err      error
	}
	AttentionResolvedMsg struct {
		Outcome        *SwarmOutcome
		EffectiveStats *EffectiveTaskStats
		Revision       string
		EventID        string
		Allow          bool
		Swarm          *SwarmSnapshot
		Err            error
	}
	StopGuardResultMsg struct {
		Decision string
		Reason   string
		Err      error
	}
	ControlAckMsg struct {
		Action string
		Value  string
		Err    error
	}
)

type swarmCursorItem struct {
	Kind string // "task" or "member"
	Name string
}

// Model is the Bubble Tea tea.Model for Nectere Claude Code TUI.
type Model struct {
	cfg    Config
	bidi   BidiClient
	daemon *DaemonClient
	styles uiStyles

	width  int
	height int

	focus        PaneFocus
	inspectorTab InspectorTab

	chatVP      viewport.Model
	inspectorVP viewport.Model
	composer    textarea.Model
	spinner     spinner.Model
	attnInput   textinput.Model

	chatItems     []ChatItem
	chatIndexByID map[string]int
	toolCallsByID map[string]trackedToolCall
	inputHistory  []string
	historyIdx    int
	historyDraft  string
	turnBusy      bool
	stepIdx       int
	totalCostUSD  float64
	lastUsage     *claudebidi.TokenUsage
	mcpServers    []claudebidi.MCPServerStatus

	// Prompt & wake FIFO queues + deduplication.
	promptQueue     []string
	wakeQueue       []WakeEvent
	wakeHistory     []WakeEvent
	seenWakeKeys    map[string]struct{}
	seenWakeOrder   []string
	wakeStreamStat  string
	eventStreamStat string

	// Modals, alerts & permission memory.
	activeModal         ModalKind
	controlQueue        []claudebidi.TurnEvent
	modalBtnIdx         int
	sessionAllowedTools map[string]bool
	pendingAttention    *AttentionEvent
	attnQIdx            int
	attnAnswers         []AttentionQuestionAnswer
	handledAttnIDs      map[string]bool
	alertedDialogKeys   map[string]struct{}
	alertedDialogOrder  []string
	notifyMu            sync.Mutex
	stopGuardReason     string

	// Daemon / Swarm / Inspector state.
	driver         *DriverMeta
	swarms         []SwarmSummary
	pinnedSwarmID  string
	activeSwarmID  string
	swarmDetail    *SwarmDetailResponse
	board          *BoardWindowResult
	blackboard     []BlackboardEntry
	meshPeers      *FederationPeersSnapshot
	wsGraph        *WorkspaceGraphResponse
	proofReport    *SwarmProofReport
	transcripts    map[string]*TranscriptPayload
	selectedConvID string

	swarmCursor      int
	memberCursor     int
	toast            string
	toastIsErr       bool
	lastCtrlCAt      time.Time
	quitting         bool
	forceQuitting    bool
	checkingStop     bool
	streamCtx        context.Context
	streamCancel     context.CancelFunc
	streamMsgCh      chan tea.Msg
	streamOnce       sync.Once
	bidiEventsClosed bool
	bidiErr          error
}

// NewModel creates a ready-to-run Bubble Tea Model.
func NewModel(cfg Config, bidi BidiClient, daemon *DaemonClient) *Model {
	if cfg.GetEUID == nil {
		cfg.GetEUID = os.Geteuid
	}
	if cfg.Getenv == nil {
		cfg.Getenv = os.Getenv
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.NotifyMode == "" {
		cfg.NotifyMode = NotifyBell
	}
	if cfg.Model == "" {
		cfg.Model = "default"
	}
	if cfg.PermissionMode == "" {
		cfg.PermissionMode = "default"
	}

	ta := textarea.New()
	ta.Placeholder = "Message Claude or type /help (/swarm, /board, /mesh, /proofs, /quit)…"
	ta.ShowLineNumbers = false
	ta.SetHeight(3)
	ta.Focus()

	sp := spinner.New()
	sp.Spinner = spinner.Dot

	ai := textinput.New()
	ai.Placeholder = "Optional answer / note…"
	ai.CharLimit = 512

	streamCtx, streamCancel := context.WithCancel(context.Background())

	m := &Model{
		cfg:                 cfg,
		bidi:                bidi,
		daemon:              daemon,
		styles:              defaultStyles(),
		width:               120,
		height:              36,
		focus:               PaneChat,
		inspectorTab:        TabSwarm,
		chatVP:              viewport.New(68, 24),
		inspectorVP:         viewport.New(46, 26),
		composer:            ta,
		spinner:             sp,
		attnInput:           ai,
		chatIndexByID:       make(map[string]int),
		toolCallsByID:       make(map[string]trackedToolCall),
		historyIdx:          -1,
		seenWakeKeys:        make(map[string]struct{}),
		sessionAllowedTools: make(map[string]bool),
		handledAttnIDs:      make(map[string]bool),
		alertedDialogKeys:   make(map[string]struct{}),
		transcripts:         make(map[string]*TranscriptPayload),
		pinnedSwarmID:       strings.TrimSpace(cfg.SwarmID),
		activeSwarmID:       strings.TrimSpace(cfg.SwarmID),
		streamCtx:           streamCtx,
		streamCancel:        streamCancel,
		streamMsgCh:         make(chan tea.Msg, 128),
	}

	if daemon != nil {
		m.eventStreamStat = "connecting"
		if cfg.ConvID != "" {
			m.wakeStreamStat = "connecting"
		}
	} else {
		m.eventStreamStat = "offline"
		m.wakeStreamStat = "offline"
	}
	m.layoutSizes()
	return m
}

// Init kicks off bidi event reading, SSE loops, initial daemon state load, and spinner.
func (m *Model) Init() tea.Cmd {
	var cmds []tea.Cmd
	cmds = append(cmds, textarea.Blink)

	if m.bidi != nil {
		cmds = append(cmds, m.waitNextBidiEventCmd())
	}
	if m.daemon != nil {
		m.startStreamsOnce()
		cmds = append(cmds,
			m.waitNextStreamMsgCmd(),
			m.loadDriverCmd(),
			m.loadInitialSwarmCmd(),
			m.loadMeshCmd(),
		)
	}
	if strings.TrimSpace(m.cfg.InitialPrompt) != "" && m.bidi != nil {
		prompt := strings.TrimSpace(m.cfg.InitialPrompt)
		m.cfg.InitialPrompt = ""
		cmds = append(cmds, m.sendPromptCmd(prompt, false))
	}
	return tea.Batch(cmds...)
}

func (m *Model) now() time.Time {
	if m.cfg.Now != nil {
		return m.cfg.Now()
	}
	return time.Now()
}

func (m *Model) isSplitLayout() bool {
	return m.width >= SplitWidthThreshold
}

func (m *Model) layoutSizes() {
	w := max(m.width, 40)
	h := max(m.height, 16)
	headerH := 2
	footerH := 2
	bodyH := max(h-headerH-footerH, 8)
	composerH := 4
	chatVPH := max(bodyH-composerH-4, 3)

	if m.isSplitLayout() {
		leftW := (w * 60) / 100
		rightW := w - leftW
		m.chatVP.Width = max(leftW-4, 20)
		m.chatVP.Height = chatVPH
		m.composer.SetWidth(max(leftW-4, 20))
		m.composer.SetHeight(composerH)
		m.inspectorVP.Width = max(rightW-4, 20)
		m.inspectorVP.Height = max(bodyH-4, 4)
	} else {
		m.chatVP.Width = max(w-4, 20)
		m.chatVP.Height = chatVPH
		m.composer.SetWidth(max(w-4, 20))
		m.composer.SetHeight(composerH)
		m.inspectorVP.Width = max(w-4, 20)
		m.inspectorVP.Height = max(bodyH-4, 4)
	}
}

// Update handles Bubble Tea messages.
func (m *Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	var cmds []tea.Cmd

	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width = msg.Width
		m.height = msg.Height
		m.layoutSizes()
		m.refreshChatViewport(false)
		m.refreshInspectorViewport()
		return m, nil

	case spinner.TickMsg:
		if !m.turnBusy {
			return m, nil
		}
		var cmd tea.Cmd
		m.spinner, cmd = m.spinner.Update(msg)
		return m, cmd

	case TurnEventMsg:
		cmds = append(cmds, m.handleTurnEvent(msg.Event)...)
		if !m.bidiEventsClosed {
			cmds = append(cmds, m.waitNextBidiEventCmd())
		}
		return m, tea.Batch(cmds...)

	case BidiDoneMsg:
		m.bidiEventsClosed = true
		m.turnBusy = false
		m.promptQueue = nil
		m.bidiErr = msg.Err
		if msg.Err != nil && !m.quitting {
			m.appendChatItem(ChatItem{
				ID:        fmt.Sprintf("err-exit-%d", len(m.chatItems)+1),
				Kind:      ChatError,
				Title:     "Claude exited",
				Text:      msg.Err.Error(),
				Timestamp: m.now(),
			})
			m.setToast("Claude exited: "+trimRunes(msg.Err.Error(), 60), true)
		}
		m.refreshChatViewport(true)
		return m, nil

	case SSEStatusMsg:
		m.eventStreamStat = msg.Status
		return m, m.waitNextStreamMsgCmd()

	case WakeStatusMsg:
		m.wakeStreamStat = msg.Status
		return m, m.waitNextStreamMsgCmd()

	case SSEEventMsg:
		cmds = append(cmds, m.handleSSEEvent(msg.Event)...)
		cmds = append(cmds, m.waitNextStreamMsgCmd())
		return m, tea.Batch(cmds...)

	case WakeMsg:
		cmds = append(cmds, m.handleWake(msg)...)
		cmds = append(cmds, m.waitNextStreamMsgCmd())
		return m, tea.Batch(cmds...)

	case DriverLoadedMsg:
		if msg.Err == nil && msg.Driver != nil {
			m.driver = msg.Driver
		}
		return m, nil

	case SwarmListLoadedMsg:
		if msg.Err != nil {
			return m, nil
		}
		m.swarms = msg.Swarms
		if m.pinnedSwarmID == "" && len(msg.Swarms) > 0 {
			chosenID, owned := selectPreferredSwarm(msg.Swarms, m.cfg.ConvID)
			shouldSwitch := false
			switch {
			case m.activeSwarmID == "":
				shouldSwitch = chosenID != ""
			case owned && chosenID != m.activeSwarmID:
				// Current conversation's own swarm always supersedes a stale fallback.
				shouldSwitch = true
			case !owned && !m.isActiveSwarmOwned():
				// If our previous fallback disappeared, pick the preferred fallback.
				stillPresent := false
				for _, sw := range msg.Swarms {
					if sw.SwarmID == m.activeSwarmID {
						stillPresent = true
						break
					}
				}
				if !stillPresent && chosenID != "" {
					shouldSwitch = true
				}
			}
			if shouldSwitch {
				if chosenID != m.activeSwarmID {
					m.resetSwarmSelectionState()
				}
				m.activeSwarmID = chosenID
				if m.daemon != nil && m.activeSwarmID != "" {
					m.daemon.SetDashboardURL(m.activeSwarmID)
				}
			}
		}
		if m.activeSwarmID != "" && m.daemon != nil {
			return m, tea.Batch(
				m.loadSwarmCmd(m.activeSwarmID),
				m.loadBoardCmd(m.activeSwarmID),
			)
		}
		m.refreshInspectorViewport()
		return m, nil

	case SwarmLoadedMsg:
		if msg.Err != nil {
			return m, nil
		}
		if msg.Detail != nil && msg.Detail.Swarm != nil {
			sw := msg.Detail.Swarm
			allowSwitch := msg.Switch && (m.pinnedSwarmID == "" || sw.SwarmID == m.pinnedSwarmID)
			if !allowSwitch && m.pinnedSwarmID == "" && !m.isActiveSwarmOwned() && isConversationSwarm(sw, m.cfg.ConvID) {
				allowSwitch = true
			}
			if !m.acceptSwarmUpdateWithSwitch(sw, allowSwitch) {
				return m, nil
			}
			switched := m.activeSwarmID != "" && m.activeSwarmID != sw.SwarmID
			if switched {
				m.resetSwarmSelectionState()
			}
			m.swarmDetail = msg.Detail
			m.activeSwarmID = sw.SwarmID
			if m.daemon != nil {
				m.daemon.SetDashboardURL(m.activeSwarmID)
			}
			var loadedCmds []tea.Cmd
			if attnCmd := m.maybePromptPendingAttention(); attnCmd != nil {
				loadedCmds = append(loadedCmds, attnCmd)
			}
			if switched && m.daemon != nil {
				loadedCmds = append(loadedCmds, m.loadBoardCmd(m.activeSwarmID))
			}
			m.refreshInspectorViewport()
			if len(loadedCmds) > 0 {
				return m, tea.Batch(loadedCmds...)
			}
		}
		return m, nil

	case BoardLoadedMsg:
		if msg.Err == nil && msg.SwarmID == m.activeSwarmID {
			m.board = msg.Board
			m.blackboard = msg.Entries
			m.refreshInspectorViewport()
		}
		return m, nil

	case MeshLoadedMsg:
		if msg.Err == nil {
			m.meshPeers = msg.Peers
			m.wsGraph = msg.Graph
			m.refreshInspectorViewport()
		}
		return m, nil

	case ProofsLoadedMsg:
		if msg.Err != nil {
			m.setToast("Verify failed: "+msg.Err.Error(), true)
		} else if msg.SwarmID == m.activeSwarmID {
			m.proofReport = msg.Report
			if msg.Report != nil {
				m.setToast(fmt.Sprintf("Proofs verified=%v (%d checked)", msg.Report.AllVerified, msg.Report.TotalChecked), !msg.Report.AllVerified)
			}
		}
		m.refreshInspectorViewport()
		return m, nil

	case TranscriptLoadedMsg:
		if msg.Err != nil {
			m.setToast("Transcript failed: "+msg.Err.Error(), true)
		} else if msg.Transcript != nil {
			m.transcripts[msg.ConvID] = msg.Transcript
			m.selectedConvID = msg.ConvID
		}
		m.refreshInspectorViewport()
		return m, nil

	case ActionResultMsg:
		if msg.Err != nil {
			m.setToast(msg.Err.Error(), true)
			return m, nil
		}
		if msg.Toast != "" {
			m.setToast(msg.Toast, false)
		}
		if msg.SwarmDetail != nil && m.acceptSwarmUpdate(msg.SwarmDetail.Swarm) {
			m.swarmDetail = msg.SwarmDetail
		}
		m.refreshInspectorViewport()
		if m.daemon != nil && m.activeSwarmID != "" {
			return m, tea.Batch(m.loadSwarmCmd(m.activeSwarmID), m.loadBoardCmd(m.activeSwarmID))
		}
		return m, nil

	case PostToolUseResultMsg:
		if msg.Err == nil && strings.TrimSpace(msg.Advisory) != "" {
			m.appendChatItem(ChatItem{
				ID:        fmt.Sprintf("adv-%d", len(m.chatItems)+1),
				Kind:      ChatSystem,
				Title:     "Workspace Advisory",
				Text:      strings.TrimSpace(msg.Advisory),
				Timestamp: m.now(),
			})
			m.refreshChatViewport(true)
		}
		return m, nil

	case AttentionResolvedMsg:
		if msg.Err != nil {
			m.setToast("Attention error: "+msg.Err.Error(), true)
			if m.pendingAttention != nil && m.pendingAttention.ID == msg.EventID && (msg.Revision == "" || m.pendingAttention.Revision == msg.Revision) {
				m.pendingAttention = nil
				var errCmds []tea.Cmd
				if m.activeModal == ModalAttention {
					m.activeModal = ModalNone
					m.attnInput.Blur()
					if nextCmd := m.advanceModalQueue(); nextCmd != nil {
						errCmds = append(errCmds, nextCmd)
					}
				}
				if m.daemon != nil && m.activeSwarmID != "" {
					errCmds = append(errCmds, m.loadSwarmCmd(m.activeSwarmID))
				}
				return m, tea.Batch(errCmds...)
			}
			return m, nil
		}
		if current := m.pendingAttention; current != nil && (current.ID != msg.EventID || current.Revision != msg.Revision) {
			return m, nil
		}
		m.handledAttnIDs[AttentionEvent{ID: msg.EventID, Revision: msg.Revision}.presentationKey()] = true
		if m.swarmDetail != nil && m.acceptSwarmUpdate(msg.Swarm) {
			m.swarmDetail.Swarm = msg.Swarm
			m.swarmDetail.Outcome = msg.Outcome
			m.swarmDetail.EffectiveStats = msg.EffectiveStats
		}
		m.pendingAttention = nil
		var nextCmd tea.Cmd
		if m.activeModal == ModalAttention {
			m.activeModal = ModalNone
			m.attnInput.Blur()
			nextCmd = m.advanceModalQueue()
		}
		verb := "denied"
		if msg.Allow {
			verb = "approved"
		}
		m.setToast("Attention "+verb, false)
		m.refreshInspectorViewport()
		return m, nextCmd

	case StopGuardResultMsg:
		m.checkingStop = false
		if msg.Err == nil && (msg.Decision == "continue" || msg.Decision == "block") {
			m.stopGuardReason = firstNonEmptyStr(msg.Reason, "Active Nectere swarm task leases or unvoted Accords remain open.")
			m.activeModal = ModalStopGuard
			m.modalBtnIdx = 0 // 0 = Stay, 1 = Force Quit
			m.composer.Blur()
			return m, nil
		}
		return m, m.performCleanExit()

	case ControlAckMsg:
		if msg.Err != nil {
			m.setToast(msg.Action+" failed: "+msg.Err.Error(), true)
			return m, nil
		}
		switch msg.Action {
		case "model":
			m.cfg.Model = msg.Value
			m.setToast("Model switched to "+msg.Value, false)
		case "mode":
			m.cfg.PermissionMode = msg.Value
			m.setToast("Permission mode switched to "+msg.Value, false)
		case "interrupt":
			m.setToast("Interrupt requested", false)
		}
		return m, nil

	case tea.MouseMsg:
		if m.activeModal != ModalNone {
			return m, nil
		}
		if m.isSplitLayout() {
			if msg.X < (m.width*60)/100 {
				var cmd tea.Cmd
				m.chatVP, cmd = m.chatVP.Update(msg)
				return m, cmd
			}
			var cmd tea.Cmd
			m.inspectorVP, cmd = m.inspectorVP.Update(msg)
			return m, cmd
		}
		if m.focus == PaneChat {
			var cmd tea.Cmd
			m.chatVP, cmd = m.chatVP.Update(msg)
			return m, cmd
		}
		var cmd tea.Cmd
		m.inspectorVP, cmd = m.inspectorVP.Update(msg)
		return m, cmd

	case tea.KeyMsg:
		return m.handleKeyMsg(msg)
	}

	if m.focus == PaneChat && m.activeModal == ModalNone {
		var cmd tea.Cmd
		m.composer, cmd = m.composer.Update(msg)
		cmds = append(cmds, cmd)
	}
	return m, tea.Batch(cmds...)
}

func (m *Model) initiateQuit() tea.Cmd {
	if m.daemon != nil && m.cfg.ConvID != "" && !m.checkingStop {
		m.checkingStop = true
		d := m.daemon
		cid := m.cfg.ConvID
		return func() tea.Msg {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			res, err := d.CheckStopGuard(ctx, cid)
			if err != nil || res == nil {
				return StopGuardResultMsg{Err: err}
			}
			return StopGuardResultMsg{Decision: res.Decision, Reason: res.Reason}
		}
	}
	return m.performCleanExit()
}

func (m *Model) performCleanExit() tea.Cmd {
	m.quitting = true
	m.forceQuitting = true
	if m.streamCancel != nil {
		m.streamCancel()
	}
	if m.bidi != nil {
		_ = m.bidi.Close()
	}
	return tea.Quit
}

func (m *Model) appendChatItem(item ChatItem) {
	if item.ID != "" {
		if idx, exists := m.chatIndexByID[item.ID]; exists {
			m.chatItems[idx] = item
			return
		}
		m.chatIndexByID[item.ID] = len(m.chatItems)
	}
	m.chatItems = append(m.chatItems, item)
}

func (m *Model) appendSystemNote(text string) {
	m.appendChatItem(ChatItem{
		ID:        fmt.Sprintf("sys-%d", len(m.chatItems)+1),
		Kind:      ChatSystem,
		Title:     "Info",
		Text:      text,
		Timestamp: m.now(),
	})
	m.refreshChatViewport(true)
}

func (m *Model) setToast(msg string, isErr bool) {
	m.toast = msg
	m.toastIsErr = isErr
}

func (m *Model) toggleLatestToolBlock() {
	for i := len(m.chatItems) - 1; i >= 0; i-- {
		if m.chatItems[i].Kind == ChatTool || m.chatItems[i].Kind == ChatThinking {
			m.chatItems[i].Collapsed = !m.chatItems[i].Collapsed
			return
		}
	}
}

func (m *Model) toggleAllToolBlocks() {
	anyCollapsed := false
	for _, it := range m.chatItems {
		if (it.Kind == ChatTool || it.Kind == ChatThinking) && it.Collapsed {
			anyCollapsed = true
			break
		}
	}
	nextCollapsed := !anyCollapsed
	for i := range m.chatItems {
		if m.chatItems[i].Kind == ChatTool || m.chatItems[i].Kind == ChatThinking {
			m.chatItems[i].Collapsed = nextCollapsed
		}
	}
}

func trimRunes(s string, maxR int) string {
	s = strings.Join(strings.Fields(s), " ")
	r := []rune(s)
	if maxR <= 0 || len(r) <= maxR {
		return s
	}
	if maxR <= 3 {
		return string(r[:maxR])
	}
	return string(r[:maxR-3]) + "…"
}

// Suppress unused import warning when strconv is needed in views or tests.
var _ = strconv.Itoa
