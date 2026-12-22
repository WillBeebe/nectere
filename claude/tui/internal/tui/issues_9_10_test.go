package tui

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/claude/tui/internal/claudebidi"
	tea "github.com/charmbracelet/bubbletea"
)

func TestSelectPreferredSwarmOwnWinsOverOlderActive(t *testing.T) {
	t0 := time.Date(2026, 12, 22, 1, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Minute)
	t2 := t0.Add(20 * time.Minute)

	swarms := []SwarmSummary{
		{SwarmID: "sw-stale-active", Status: "active", CoordinatorConvID: "conv-dead", UpdatedAt: t2},
		{SwarmID: "sw-own-old", Status: "completed", CoordinatorConvID: "conv-me", UpdatedAt: t0},
		{SwarmID: "sw-own-active", Status: "active", CoordinatorConvID: "conv-me", UpdatedAt: t1},
	}

	gotID, owned := selectPreferredSwarm(swarms, "conv-me")
	if gotID != "sw-own-active" || !owned {
		t.Fatalf("selectPreferredSwarm(conv-me) = (%q, %v), want (sw-own-active, true)", gotID, owned)
	}

	// If own conversation only has a completed swarm, it still wins over an unrelated active swarm.
	swarmsNoOwnActive := []SwarmSummary{
		{SwarmID: "sw-stale-active", Status: "active", CoordinatorConvID: "conv-dead", UpdatedAt: t2},
		{SwarmID: "sw-own-done", Status: "completed", CoordinatorConvID: "conv-me", UpdatedAt: t1},
	}
	gotID, owned = selectPreferredSwarm(swarmsNoOwnActive, "conv-me")
	if gotID != "sw-own-done" || !owned {
		t.Fatalf("selectPreferredSwarm(completed own) = (%q, %v), want (sw-own-done, true)", gotID, owned)
	}

	// When current conversation owns none, fall back to active swarm marked not owned.
	gotID, owned = selectPreferredSwarm(swarms, "conv-fresh")
	if gotID != "sw-stale-active" || owned {
		t.Fatalf("selectPreferredSwarm(conv-fresh) = (%q, %v), want (sw-stale-active, false)", gotID, owned)
	}
}

func TestFreshTUISwitchesFromStaleFallbackToOwnSwarmAndUpdatesURL(t *testing.T) {
	t0 := time.Date(2026, 12, 22, 1, 0, 0, 0, time.UTC)
	t1 := t0.Add(5 * time.Minute)

	staleSnap := &SwarmSnapshot{
		SwarmID:           "sw-stale-dead",
		Title:             "Old Dead Swarm",
		Status:            "active",
		CoordinatorConvID: "conv-dead-prev",
		BoardSeq:          3,
		UpdatedAt:         t0,
		Members: map[string]*MemberRecord{
			"coordinator": {Name: "coordinator", Role: "coordinator", ConversationID: "conv-dead-prev", State: "working"},
		},
		Tasks: map[string]*TaskRecord{},
	}
	ownSnap := &SwarmSnapshot{
		SwarmID:           "sw-own-fresh",
		Title:             "My New Swarm",
		Status:            "active",
		CoordinatorConvID: "conv-fresh-tui",
		BoardSeq:          1,
		UpdatedAt:         t1,
		Members: map[string]*MemberRecord{
			"coordinator": {Name: "coordinator", Role: "coordinator", ConversationID: "conv-fresh-tui", State: "working"},
		},
		Tasks: map[string]*TaskRecord{},
	}

	var ownCreated atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/health":
			_ = json.NewEncoder(w).Encode(HealthResponse{Status: "ok"})
		case "/api/conversations/conv-fresh-tui/swarm":
			if !ownCreated.Load() {
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "no swarm for conversation"})
				return
			}
			_ = json.NewEncoder(w).Encode(SwarmDetailResponse{Swarm: ownSnap})
		case "/api/swarms":
			list := []SwarmSummary{
				{SwarmID: staleSnap.SwarmID, Title: staleSnap.Title, Status: "active", CoordinatorConvID: staleSnap.CoordinatorConvID, UpdatedAt: t0},
			}
			if ownCreated.Load() {
				list = append(list, SwarmSummary{
					SwarmID: ownSnap.SwarmID, Title: ownSnap.Title, Status: "active", CoordinatorConvID: ownSnap.CoordinatorConvID, UpdatedAt: t1,
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"swarms": list})
		case "/api/swarms/" + staleSnap.SwarmID:
			_ = json.NewEncoder(w).Encode(SwarmDetailResponse{Swarm: staleSnap})
		case "/api/swarms/" + ownSnap.SwarmID:
			_ = json.NewEncoder(w).Encode(SwarmDetailResponse{Swarm: ownSnap})
		case "/api/swarms/" + staleSnap.SwarmID + "/board", "/api/swarms/" + ownSnap.SwarmID + "/board":
			_ = json.NewEncoder(w).Encode(BoardWindowResult{})
		case "/api/swarms/" + staleSnap.SwarmID + "/blackboard", "/api/swarms/" + ownSnap.SwarmID + "/blackboard":
			_ = json.NewEncoder(w).Encode(map[string]any{"entries": []BlackboardEntry{}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	rtDir := t.TempDir()
	rtPath := filepath.Join(rtDir, "runtime.json")
	parsedURL, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse srv.URL: %v", err)
	}
	port, err := strconv.Atoi(parsedURL.Port())
	if err != nil {
		t.Fatalf("parse srv port: %v", err)
	}
	rawRT, _ := json.Marshal(RuntimeInfo{Port: port, Token: "tok-issue9", PID: os.Getpid()})
	if err := os.WriteFile(rtPath, rawRT, 0o600); err != nil {
		t.Fatal(err)
	}
	dc, err := ConnectDaemon(t.Context(), DaemonConfig{RuntimeFile: rtPath, NoDaemon: true})
	if err != nil {
		t.Fatalf("ConnectDaemon: %v", err)
	}

	m := NewModel(Config{SessionID: "conv-fresh-tui", ConvID: "conv-fresh-tui"}, newMockBidiClient(), dc)
	h := newTestHarness(t, m)
	h.send(tea.WindowSizeMsg{Width: 130, Height: 36})

	// Step 1: Initial load before this TUI creates a swarm falls back to sw-stale-dead and labels it not owned.
	h.runCmd(h.model.loadInitialSwarmCmd())
	h.waitUntil("fallback stale swarm loaded", func(mm *Model) bool {
		return mm.activeSwarmID == "sw-stale-dead" && mm.swarmDetail != nil && mm.swarmDetail.Swarm != nil && mm.swarmDetail.Swarm.SwarmID == "sw-stale-dead"
	})
	if h.model.isActiveSwarmOwned() {
		t.Fatalf("expected fallback swarm sw-stale-dead to be marked not owned")
	}
	viewBefore := h.model.View()
	if !strings.Contains(viewBefore, "not owned") {
		t.Fatalf("expected fallback swarm UI to label 'not owned', got:\n%s", viewBefore)
	}
	if !strings.Contains(dc.DashboardURL(), "swarm=sw-stale-dead") {
		t.Fatalf("expected fallback DashboardURL to reference sw-stale-dead, got %q", dc.DashboardURL())
	}

	// Step 2: Current conversation initializes its own swarm (nex_swarm_init tool_result fires).
	ownCreated.Store(true)
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type:     "tool_call",
		CallID:   "call-init-1",
		ToolName: "mcp__nectere__nex_swarm_init",
	}})
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type:     "tool_result",
		CallID:   "call-init-1",
		ToolName: "mcp__nectere__nex_swarm_init",
		Status:   "completed",
		Text:     `{"swarm_id":"sw-own-fresh"}`,
	}})
	h.waitUntil("own swarm loaded after nex_swarm_init", func(mm *Model) bool {
		return mm.activeSwarmID == "sw-own-fresh" && mm.swarmDetail != nil && mm.swarmDetail.Swarm != nil && mm.swarmDetail.Swarm.SwarmID == "sw-own-fresh"
	})
	if !h.model.isActiveSwarmOwned() {
		t.Fatalf("expected sw-own-fresh to be recognized as owned")
	}
	if !strings.Contains(dc.DashboardURL(), "swarm=sw-own-fresh") {
		t.Fatalf("expected DashboardURL to update to swarm=sw-own-fresh, got %q", dc.DashboardURL())
	}

	// Verify /url outputs the new own swarm URL and the swarm pane shows My New Swarm without 'not owned'.
	h.typeAndEnter("/url")
	if !strings.Contains(h.model.toast, "swarm=sw-own-fresh") {
		t.Fatalf("expected /url toast to contain swarm=sw-own-fresh, got %q", h.model.toast)
	}
	viewAfter := h.model.View()
	if !strings.Contains(viewAfter, "My New Swarm") {
		t.Fatalf("expected swarm pane to show My New Swarm, got:\n%s", viewAfter)
	}
	if strings.Contains(viewAfter, "not owned") {
		t.Fatalf("did not expect 'not owned' label once own swarm is active, got:\n%s", viewAfter)
	}

	// Verify SSE swarm event for the stale swarm does NOT pull us back off our own swarm.
	h.send(SSEEventMsg{Event: SSEEvent{Event: "swarm", Data: json.RawMessage(`{"swarm_id":"sw-stale-dead"}`)}})
	h.drainQuiet(80 * time.Millisecond)
	if h.model.activeSwarmID != "sw-own-fresh" {
		t.Fatalf("unrelated SSE swarm event hijacked activeSwarmID to %q", h.model.activeSwarmID)
	}
}

func TestExplicitSwarmPinAndSwarmAutoUnpin(t *testing.T) {
	m := NewModel(Config{SessionID: "conv-me", ConvID: "conv-me", SwarmID: "sw-pinned"}, newMockBidiClient(), nil)
	h := newTestHarness(t, m)

	// SwarmListLoadedMsg containing an own swarm must NOT override an explicit --swarm pin.
	h.send(SwarmListLoadedMsg{Swarms: []SwarmSummary{
		{SwarmID: "sw-own", Status: "active", CoordinatorConvID: "conv-me"},
		{SwarmID: "sw-pinned", Status: "active", CoordinatorConvID: "conv-other"},
	}})
	if h.model.activeSwarmID != "sw-pinned" {
		t.Fatalf("expected explicit pin sw-pinned preserved, got %q", h.model.activeSwarmID)
	}

	// `/swarm auto` clears pin so subsequent list selection prefers own swarm.
	h.typeAndEnter("/swarm auto")
	if h.model.pinnedSwarmID != "" {
		t.Fatalf("expected /swarm auto to clear pinnedSwarmID, got %q", h.model.pinnedSwarmID)
	}
	h.send(SwarmListLoadedMsg{Swarms: []SwarmSummary{
		{SwarmID: "sw-pinned", Status: "active", CoordinatorConvID: "conv-other"},
		{SwarmID: "sw-own", Status: "active", CoordinatorConvID: "conv-me"},
	}})
	if h.model.activeSwarmID != "sw-own" {
		t.Fatalf("expected /swarm auto + list to select own swarm sw-own, got %q", h.model.activeSwarmID)
	}
}

func TestNotifyModeParsingAndFormatting(t *testing.T) {
	// Precedence: flag > env > default ("bell").
	emptyEnv := func(string) string { return "" }
	if mode, err := ResolveNotifyMode("", emptyEnv); err != nil || mode != NotifyBell {
		t.Fatalf("default mode = (%q, %v), want (bell, nil)", mode, err)
	}
	envDesktop := func(k string) string {
		if k == EnvNotify {
			return "desktop"
		}
		return ""
	}
	if mode, err := ResolveNotifyMode("", envDesktop); err != nil || mode != NotifyDesktop {
		t.Fatalf("env mode = (%q, %v), want (desktop, nil)", mode, err)
	}
	if mode, err := ResolveNotifyMode("off", envDesktop); err != nil || mode != NotifyOff {
		t.Fatalf("flag override = (%q, %v), want (off, nil)", mode, err)
	}
	if _, err := ResolveNotifyMode("loudspeaker", emptyEnv); err == nil {
		t.Fatalf("expected invalid notify mode error")
	}

	// Off emits nothing; bell emits BEL (\a).
	if got := FormatTerminalAlert(NotifyOff, "T", "B", emptyEnv); got != "" {
		t.Fatalf("off alert = %q, want empty", got)
	}
	if got := FormatTerminalAlert(NotifyBell, "T", "B", emptyEnv); got != "\a" {
		t.Fatalf("bell alert = %q, want BEL", got)
	}

	// Desktop defaults to BEL + OSC 9 with ST terminator, stripping control bytes & semicolons.
	untrustedBody := "Bash\x07\x1b]52;c;ZWF2aWw=\x1b\\;rm -rf\n\u009binjected"
	gotOSC9 := FormatTerminalAlert(NotifyDesktop, "Nectere\x1b[31m", untrustedBody, func(k string) string {
		if k == "WT_SESSION" {
			return "win-term-1"
		}
		return ""
	})
	if !strings.HasPrefix(gotOSC9, "\a\x1b]9;") || !strings.HasSuffix(gotOSC9, "\x1b\\") {
		t.Fatalf("unexpected OSC 9 framing: %q", gotOSC9)
	}
	inner9 := strings.TrimSuffix(strings.TrimPrefix(gotOSC9, "\a\x1b]9;"), "\x1b\\")
	if strings.ContainsAny(inner9, "\x07\x1b\r\n;") || strings.ContainsRune(inner9, '\u009b') {
		t.Fatalf("OSC 9 payload contains unsanitized control/separator bytes: %q", inner9)
	}

	// VTE / foot / rxvt selects OSC 777.
	gotOSC777 := FormatTerminalAlert(NotifyDesktop, "Nectere;Title", "Needs;input", func(k string) string {
		if k == "VTE_VERSION" {
			return "7600"
		}
		return ""
	})
	if !strings.HasPrefix(gotOSC777, "\a\x1b]777;notify;") || !strings.HasSuffix(gotOSC777, "\x1b\\") {
		t.Fatalf("unexpected OSC 777 framing: %q", gotOSC777)
	}
	// After "\a\x1b]777;notify;" there must be exactly one ";" separating sanitized title and body.
	inner777 := strings.TrimSuffix(strings.TrimPrefix(gotOSC777, "\a\x1b]777;notify;"), "\x1b\\")
	if strings.Count(inner777, ";") != 1 {
		t.Fatalf("expected exactly one separator ';' in OSC 777 payload, got %q", inner777)
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

func (s *syncBuffer) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.buf.Reset()
}

func TestDialogAlertsCanUseToolAskUserQuestionAndAttentionNoRepeat(t *testing.T) {
	var out syncBuffer
	m := NewModel(Config{
		SessionID:    "sess-alert",
		ConvID:       "conv-alert",
		SwarmID:      "sw-alpha",
		NotifyMode:   NotifyBell,
		NotifyWriter: &out,
		Getenv:       func(string) string { return "" },
	}, newMockBidiClient(), nil)
	h := newTestHarness(t, m)

	// 1. Permission request opens ModalCanUseTool and rings BEL once.
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type:      "control_request",
		Subtype:   "can_use_tool",
		RequestID: "req-bash-1",
		ToolName:  "Bash",
	}})
	h.waitUntil("first BEL emitted", func(*Model) bool { return out.String() != "" })
	if got := out.String(); got != "\a" {
		t.Fatalf("expected single BEL on first permission prompt, got %q", got)
	}

	// 2. While req-bash-1 is active, a second queued AskUserQuestion does NOT double-alert yet.
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type:      "control_request",
		Subtype:   "can_use_tool",
		RequestID: "req-ask-2",
		ToolName:  "AskUserQuestion",
	}})
	h.drainQuiet(40 * time.Millisecond)
	if got := out.String(); got != "\a" {
		t.Fatalf("expected queued dialog not to alert before becoming active, got %q", got)
	}

	// Switch to desktop mode to test OSC 9 on req-ask-2 when it becomes active.
	h.model.cfg.NotifyMode = NotifyDesktop
	out.Reset()

	// Allowing req-bash-1 advances to req-ask-2 and emits OSC 9 desktop alert for AskUserQuestion.
	h.sendKey("y")
	h.waitUntil("desktop alert emitted for AskUserQuestion", func(*Model) bool { return out.String() != "" })
	gotAsk := out.String()
	if !strings.HasPrefix(gotAsk, "\a\x1b]9;") || !strings.Contains(gotAsk, "Question") || !strings.Contains(gotAsk, "AskUserQuestion") {
		t.Fatalf("expected desktop OSC 9 alert when AskUserQuestion modal opens, got %q", gotAsk)
	}

	// Allow req-ask-2 for session -> back to ModalNone; subsequent session-allowed tool must NOT alert.
	out.Reset()
	h.sendKey("s")
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type:      "control_request",
		Subtype:   "can_use_tool",
		RequestID: "req-ask-3",
		ToolName:  "AskUserQuestion",
	}})
	h.drainQuiet(40 * time.Millisecond)
	if got := out.String(); got != "" {
		t.Fatalf("expected session-allowed tool not to alert, got %q", got)
	}

	// 3. Swarm attention event alerts once, and repeated SwarmLoadedMsg refreshes do NOT repeat the alert.
	out.Reset()
	h.model.cfg.NotifyMode = NotifyBell
	det := sampleSwarmDetail()
	det.Swarm.Attention = []AttentionEvent{{
		ID:         "attn-1",
		Revision:   "rev-1",
		Kind:       "approval",
		MemberName: "worker-1",
		Summary:    "Approve deploy?",
		Pending:    true,
	}}
	h.send(SwarmLoadedMsg{Detail: &det})
	h.waitUntil("BEL emitted for attention modal", func(*Model) bool { return out.String() != "" })
	if got := out.String(); got != "\a" {
		t.Fatalf("expected single BEL on pending attention modal, got %q", got)
	}
	// Dismiss with Esc, then receive another refresh of the same attention revision -> must NOT repeat alert.
	out.Reset()
	h.sendKey("esc")
	if h.model.activeModal != ModalNone {
		t.Fatalf("expected Esc to close ModalAttention, got %v", h.model.activeModal)
	}
	det2 := det
	swCopy := *det.Swarm
	swCopy.BoardSeq++
	det2.Swarm = &swCopy
	h.send(SwarmLoadedMsg{Detail: &det2})
	h.drainQuiet(40 * time.Millisecond)
	if got := out.String(); got != "" {
		t.Fatalf("expected same pending attention dialog not to repeat alert, got %q", got)
	}
	// Close re-opened attention modal before typing slash command into composer.
	if h.model.activeModal == ModalAttention {
		h.sendKey("esc")
	}

	// 4. /notify off suppresses subsequent alerts.
	h.typeAndEnter("/notify off")
	if h.model.cfg.NotifyMode != NotifyOff {
		t.Fatalf("expected /notify off to set NotifyOff, got %q", h.model.cfg.NotifyMode)
	}
	out.Reset()
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type:      "control_request",
		Subtype:   "can_use_tool",
		RequestID: "req-silent-4",
		ToolName:  "Write",
	}})
	h.drainQuiet(40 * time.Millisecond)
	if got := out.String(); got != "" {
		t.Fatalf("expected /notify off to suppress alerts, got %q", got)
	}
}
