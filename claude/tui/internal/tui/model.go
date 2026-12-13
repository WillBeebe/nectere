package tui

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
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
	Version        string
	InitialPrompt  string
	GetEUID        func() int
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
	TurnEventMsg struct{ Event claudebidi.TurnEvent }
	BidiDoneMsg  struct{ Err error }
	SSEEventMsg  struct{ Event SSEEvent }
	SSEStatusMsg struct{ Status string }
	WakeMsg      struct{ Wake WakeEvent }
	WakeStatusMsg struct{ Status string }

	SwarmListLoadedMsg struct {
		Swarms []SwarmSummary
		Err    error
	}
	SwarmLoadedMsg struct {
		Detail *SwarmDetailResponse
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
		EventID string
		Allow   bool
		Swarm   *SwarmSnapshot
		Err     error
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

	chatItems      []ChatItem
	chatIndexByID  map[string]int
	toolCallsByID  map[string]trackedToolCall
	inputHistory   []string
	historyIdx     int
	historyDraft   string
	turnBusy       bool
	stepIdx        int
	totalCostUSD   float64
	lastUsage      *claudebidi.TokenUsage
	mcpServers     []claudebidi.MCPServerStatus

	// Wake FIFO queue + deduplication.
	wakeQueue       []WakeEvent
	wakeHistory     []WakeEvent
	seenWakeKeys    map[string]struct{}
	seenWakeOrder   []string
	wakeStreamStat  string
	eventStreamStat string

	// Modals & permission memory.
	activeModal         ModalKind
	controlQueue        []claudebidi.TurnEvent
	modalBtnIdx         int
	sessionAllowedTools map[string]bool
	pendingAttention    *AttentionEvent
	attnQIdx            int
	attnAnswers         []AttentionQuestionAnswer
	handledAttnIDs      map[string]bool
	stopGuardReason     string

	// Daemon / Swarm / Inspector state.
	driver         *DriverMeta
	swarms         []SwarmSummary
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
	if cfg.Now == nil {
		cfg.Now = time.Now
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
		transcripts:         make(map[string]*TranscriptPayload),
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
	cmds = append(cmds, textarea.Blink, m.spinner.Tick)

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
		var cmd tea.Cmd
		m.spinner, cmd = m.spinner.Update(msg)
		if m.turnBusy {
			return m, cmd
		}
		return m, nil

	case TurnEventMsg:
		cmds = append(cmds, m.handleTurnEvent(msg.Event)...)
		if !m.bidiEventsClosed {
			cmds = append(cmds, m.waitNextBidiEventCmd())
		}
		return m, tea.Batch(cmds...)

	case BidiDoneMsg:
		m.bidiEventsClosed = true
		m.turnBusy = false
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
		cmds = append(cmds, m.handleWake(msg.Wake)...)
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
		if m.activeSwarmID == "" && len(msg.Swarms) > 0 {
			for _, sw := range msg.Swarms {
				if sw.Status == "active" {
					m.activeSwarmID = sw.SwarmID
					break
				}
			}
			if m.activeSwarmID == "" {
				m.activeSwarmID = msg.Swarms[0].SwarmID
			}
			if m.daemon != nil && m.activeSwarmID != "" {
				m.daemon.SetDashboardURL(m.activeSwarmID)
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
			m.swarmDetail = msg.Detail
			m.activeSwarmID = msg.Detail.Swarm.SwarmID
			if m.daemon != nil {
				m.daemon.SetDashboardURL(m.activeSwarmID)
			}
			m.maybePromptPendingAttention()
			m.refreshInspectorViewport()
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
		if msg.SwarmDetail != nil && msg.SwarmDetail.Swarm != nil {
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
		} else {
			m.handledAttnIDs[msg.EventID] = true
			if msg.Swarm != nil && m.swarmDetail != nil {
				m.swarmDetail.Swarm = msg.Swarm
			}
			m.pendingAttention = nil
			if m.activeModal == ModalAttention {
				m.activeModal = ModalNone
				m.attnInput.Blur()
				m.advanceModalQueue()
			}
			verb := "denied"
			if msg.Allow {
				verb = "approved"
			}
			m.setToast("Attention "+verb, false)
			m.refreshInspectorViewport()
		}
		return m, nil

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
		m.activeModal = ModalNone
		m.attnInput.Blur()
		return m, nil
	}

	if m.turnBusy && m.bidi != nil {
		m.setToast("Interrupt sent — press Ctrl+C again to exit", false)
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
			m.activeModal = ModalNone
			return m, nil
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
			m.activeModal = ModalNone
			if m.focus == PaneChat {
				m.composer.Focus()
			}
			return m, nil
		case "left", "right", "tab":
			m.modalBtnIdx = (m.modalBtnIdx + 1) % 2
			return m, nil
		case "enter":
			if m.modalBtnIdx == 1 {
				return m, m.performCleanExit()
			}
			m.activeModal = ModalNone
			if m.focus == PaneChat {
				m.composer.Focus()
			}
			return m, nil
		}

	case ModalAttention:
		ev := m.pendingAttention
		if ev == nil {
			m.activeModal = ModalNone
			return m, nil
		}
		if msg.Type == tea.KeyEsc {
			m.handledAttnIDs[ev.ID] = true
			m.activeModal = ModalNone
			m.pendingAttention = nil
			m.attnInput.Blur()
			if m.focus == PaneChat {
				m.composer.Focus()
			}
			return m, nil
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
		if m.bidi == nil {
			m.setToast("Claude session unavailable", true)
			return m, nil
		}
		return m, m.sendPromptCmd(raw, false)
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
			m.activeSwarmID = arg
			if m.daemon != nil {
				m.daemon.SetDashboardURL(arg)
				return m, tea.Batch(m.loadSwarmCmd(arg), m.loadBoardCmd(arg))
			}
		} else if m.daemon != nil {
			if m.activeSwarmID != "" {
				return m, tea.Batch(m.loadSwarmCmd(m.activeSwarmID), m.loadBoardCmd(m.activeSwarmID))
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
		if arg == "" {
			eff := firstNonEmptyStr(m.cfg.Effort, "default")
			m.appendSystemNote("Current effort: " + eff + " (valid: low, medium, high, xhigh, max)")
			return m, nil
		}
		norm := strings.ToLower(arg)
		if norm == "med" {
			norm = "medium"
		}
		switch norm {
		case "low", "medium", "high", "xhigh", "max":
			m.cfg.Effort = norm
			m.setToast("Effort set to "+norm, false)
			m.appendSystemNote("Reasoning effort set to " + norm)
		default:
			m.setToast("Invalid effort (want low|medium|high|xhigh|max)", true)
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

	case "/url":
		if m.daemon == nil || m.daemon.DashboardURL() == "" {
			m.appendSystemNote("Dashboard URL unavailable (daemon offline)")
		} else {
			u := m.daemon.DashboardURL()
			m.appendSystemNote("Dashboard URL: " + u)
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
		m.appendSystemNote("Commands: /swarm [id], /model <m>, /effort <lvl>, /mode <mode>, /interrupt, /board, /mesh, /proofs, /wakes [on|off|flush], /url, /clear, /quit\nKeys: Ctrl+B toggle Chat/Inspector | Ctrl+O toggle tool block | 1-4 tabs | Swarm: h hold, r resume, s skip, x cancel, k kill, f finish, a attention | Proofs: v verify, Enter transcript")
		return m, nil

	default:
		m.setToast("Unknown command: "+cmdName+" (try /help)", true)
		return m, nil
	}
}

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
			if !ev.IsError && m.daemon != nil && m.cfg.ConvID != "" {
				if tc, ok := m.toolCallsByID[callID]; ok && isPostToolUseForwardable(tc.Name) {
					m.stepIdx++
					cmds = append(cmds, m.forwardPostToolUseCmd(callID, tc.Name, tc.Input, ev.Text, m.stepIdx))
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
		if ev.TotalCostUSD > 0 {
			m.totalCostUSD += ev.TotalCostUSD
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
		// Auto-flush next wake from FIFO queue when idle.
		if !m.cfg.NoWake && len(m.wakeQueue) > 0 && m.activeModal == ModalNone && m.bidi != nil {
			next := m.wakeQueue[0]
			m.wakeQueue = m.wakeQueue[1:]
			cmds = append(cmds, m.injectWakeCmd(next))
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
		if payload.SwarmID == "" || m.activeSwarmID == "" || payload.SwarmID == m.activeSwarmID {
			if m.activeSwarmID == "" && payload.SwarmID != "" {
				m.activeSwarmID = payload.SwarmID
			}
			if m.activeSwarmID != "" {
				return []tea.Cmd{m.loadSwarmCmd(m.activeSwarmID), m.loadBoardCmd(m.activeSwarmID)}
			}
			return []tea.Cmd{m.loadInitialSwarmCmd()}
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

func (m *Model) handleWake(w WakeEvent) []tea.Cmd {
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
		return nil
	}

	if !m.turnBusy && m.activeModal == ModalNone && m.bidi != nil {
		return []tea.Cmd{m.injectWakeCmd(w)}
	}
	m.wakeQueue = append(m.wakeQueue, w)
	m.setToast(fmt.Sprintf("[wake] queued (%d pending)", len(m.wakeQueue)), false)
	return nil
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
	return m.sendPromptCmd(prompt, true)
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

func (m *Model) sendPromptCmd(text string, isWake bool) tea.Cmd {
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
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := bidi.SendUserMessage(ctx, text); err != nil {
			return BidiDoneMsg{Err: err}
		}
		return nil
	}
}

func (m *Model) allowCurrentControl(sessionAllow bool) tea.Cmd {
	if len(m.controlQueue) == 0 {
		m.activeModal = ModalNone
		return nil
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
	m.advanceModalQueue()
	return m.respondControlCmd(ev.RequestID, dec)
}

func (m *Model) denyCurrentControl(reason string) tea.Cmd {
	if len(m.controlQueue) == 0 {
		m.activeModal = ModalNone
		return nil
	}
	ev := m.controlQueue[0]
	m.controlQueue = m.controlQueue[1:]
	dec := claudebidi.ControlDecision{
		Behavior:  "deny",
		Message:   reason,
		ToolUseID: ev.CallID,
	}
	m.advanceModalQueue()
	return m.respondControlCmd(ev.RequestID, dec)
}

func (m *Model) advanceModalQueue() {
	if len(m.controlQueue) > 0 {
		m.activeModal = ModalCanUseTool
		m.modalBtnIdx = 0
		return
	}
	if m.pendingAttention != nil {
		m.activeModal = ModalAttention
		return
	}
	m.activeModal = ModalNone
	if m.focus == PaneChat {
		m.composer.Focus()
	}
}

func (m *Model) maybePromptPendingAttention() {
	if m.activeModal != ModalNone || m.swarmDetail == nil || m.swarmDetail.Swarm == nil {
		return
	}
	for _, ev := range m.swarmDetail.Swarm.Attention {
		if ev.Pending && !m.handledAttnIDs[ev.ID] {
			m.openAttentionModal(ev)
			return
		}
	}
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
				send(WakeMsg{Wake: wk})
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

func (m *Model) loadInitialSwarmCmd() tea.Cmd {
	d := m.daemon
	explicitSwarm := strings.TrimSpace(m.activeSwarmID)
	convID := strings.TrimSpace(m.cfg.ConvID)
	return func() tea.Msg {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if explicitSwarm != "" {
			det, err := d.GetSwarm(ctx, explicitSwarm)
			if err == nil && det != nil && det.Swarm != nil {
				return SwarmLoadedMsg{Detail: det}
			}
		}
		if convID != "" {
			det, err := d.GetSwarmByConversation(ctx, convID)
			if err == nil && det != nil && det.Swarm != nil {
				return SwarmLoadedMsg{Detail: det}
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
	return func() tea.Msg {
		if d == nil || sid == "" {
			return AttentionResolvedMsg{EventID: eventID, Err: fmt.Errorf("no active swarm")}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		req := ResolveAttentionRequest{
			Allow:  allow,
			Answer: strings.TrimSpace(answer),
		}
		if len(ansCopy) > 0 {
			req.Answers = ansCopy
		}
		res, err := d.ResolveAttention(ctx, sid, eventID, req)
		if err != nil {
			return AttentionResolvedMsg{EventID: eventID, Err: err}
		}
		return AttentionResolvedMsg{EventID: eventID, Allow: allow, Swarm: res.Swarm}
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
		sw, err := d.FinishSwarm(ctx, sid, "completed", true, false)
		if err != nil {
			return ActionResultMsg{Err: err}
		}
		return ActionResultMsg{Toast: "Finished swarm " + sid, SwarmDetail: &SwarmDetailResponse{Swarm: sw}}
	}
}

func surgeryToDetail(res *TaskSurgeryResponse) *SwarmDetailResponse {
	if res == nil || res.Swarm == nil {
		return nil
	}
	return &SwarmDetailResponse{
		Swarm:          res.Swarm,
		ReadyTasks:     res.ReadyTasks,
		EffectiveStats: res.EffectiveStats,
		OrphanHints:    res.OrphanHints,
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

