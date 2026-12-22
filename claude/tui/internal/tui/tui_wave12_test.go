package tui

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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
	"github.com/charmbracelet/bubbles/spinner"
	tea "github.com/charmbracelet/bubbletea"
)

func TestUnknownSlashCommandsForwardToClaudeAndHelpHint(t *testing.T) {
	bidi := newMockBidiClient()
	m := NewModel(Config{SessionID: "s1", ConvID: "conv-slash-fwd"}, bidi, nil)
	h := newTestHarness(t, m)

	// /nectere and other Claude CLI / plugin slash commands forward to Claude.
	h.typeAndEnter("/nectere build a test suite")
	h.waitUntil("/nectere forwarded to bidi", func(_ *Model) bool {
		calls := bidi.snapshotCalls()
		return len(calls) == 1 && calls[0].Kind == "user" && calls[0].Text == "/nectere build a test suite"
	})
	if h.model.toastIsErr || strings.Contains(h.model.toast, "Unknown command") {
		t.Fatalf("unexpected error toast for /nectere: %q", h.model.toast)
	}

	// While turnBusy, another unknown slash command queues FIFO rather than failing.
	h.typeAndEnter("/compact focus on tests")
	if len(h.model.promptQueue) != 1 || h.model.promptQueue[0] != "/compact focus on tests" {
		t.Fatalf("expected /compact queued while busy, got queue=%v", h.model.promptQueue)
	}
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{Type: "result"}})
	h.waitUntil("/compact drained on result", func(_ *Model) bool {
		calls := bidi.snapshotCalls()
		return len(calls) == 2 && calls[1].Text == "/compact focus on tests"
	})
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{Type: "result"}})

	// /help mentions Shift-drag and --no-mouse.
	h.typeAndEnter("/help")
	var foundHelp bool
	for _, it := range h.model.chatItems {
		if it.Kind == ChatSystem && strings.Contains(it.Text, "Shift") && strings.Contains(it.Text, "--no-mouse") {
			foundHelp = true
			break
		}
	}
	if !foundHelp {
		t.Fatalf("expected /help to include Shift-drag and --no-mouse guidance")
	}

	// Offline bidi returns clear error toast without panicking.
	mOffline := NewModel(Config{SessionID: "s2"}, nil, nil)
	hOff := newTestHarness(t, mOffline)
	hOff.typeAndEnter("/nectere status")
	if !hOff.model.toastIsErr {
		t.Fatalf("expected error toast when bidi is nil, got %q", hOff.model.toast)
	}
}

func TestSpinnerTickRestartsWhenEnteringTurnBusy(t *testing.T) {
	bidi := newMockBidiClient()
	m := NewModel(Config{SessionID: "s1", ConvID: "conv-spin"}, bidi, nil)

	// Simulate an idle tick arriving while not busy: returns nil, stopping idle ticks.
	idleTick := m.spinner.Tick()
	_, cmd := m.Update(idleTick)
	if cmd != nil {
		t.Fatalf("expected nil cmd on spinner tick while idle")
	}

	// Enter turnBusy=true on Turn 1: sendPromptCmd must restart m.spinner.Tick.
	m.composer.SetValue("first turn")
	_, enterCmd := m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	if !m.turnBusy {
		t.Fatalf("expected turnBusy=true")
	}
	if enterCmd == nil {
		t.Fatalf("expected non-nil cmd batch including spinner.Tick")
	}

	// Extract and execute the spinner.TickMsg from the returned batch.
	batchMsg, ok := enterCmd().(tea.BatchMsg)
	if !ok {
		t.Fatalf("expected tea.BatchMsg when entering turnBusy=true, got %T", enterCmd())
	}
	var tickMsg spinner.TickMsg
	var sawTick bool
	for _, sub := range batchMsg {
		if sub == nil {
			continue
		}
		if tm, ok := sub().(spinner.TickMsg); ok {
			tickMsg = tm
			sawTick = true
		}
	}
	if !sawTick {
		t.Fatalf("expected spinner.TickMsg in enter-busy batch")
	}

	beforeView := m.spinner.View()
	_, nextTickCmd := m.Update(tickMsg)
	if nextTickCmd == nil {
		t.Fatalf("expected spinner tick loop to schedule next tick while turnBusy=true")
	}
	if m.spinner.View() == beforeView {
		t.Fatalf("expected spinner frame to advance on TickMsg")
	}

	// Finish Turn 1, drop idle tick, then start Turn 2 and verify loop restarts again.
	m.Update(TurnEventMsg{Event: claudebidi.TurnEvent{Type: "result"}})
	if m.turnBusy {
		t.Fatalf("expected turnBusy=false after result")
	}
	_, idleCmd2 := m.Update(m.spinner.Tick())
	if idleCmd2 != nil {
		t.Fatalf("expected nil cmd when idle between turns")
	}

	m.composer.SetValue("second turn")
	_, enterCmd2 := m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	batchMsg2, ok := enterCmd2().(tea.BatchMsg)
	if !ok {
		t.Fatalf("expected tea.BatchMsg on Turn 2 start")
	}
	sawTick = false
	for _, sub := range batchMsg2 {
		if sub == nil {
			continue
		}
		if tm, ok := sub().(spinner.TickMsg); ok {
			sawTick = true
			_, nextCmd2 := m.Update(tm)
			if nextCmd2 == nil {
				t.Fatalf("expected Turn 2 spinner tick loop to stay alive")
			}
		}
	}
	if !sawTick {
		t.Fatalf("expected spinner.TickMsg restarted on Turn 2")
	}
}

func TestEffortCommandHonestStartupOnly(t *testing.T) {
	m := NewModel(Config{SessionID: "s1", Effort: "medium"}, newMockBidiClient(), nil)
	h := newTestHarness(t, m)

	h.typeAndEnter("/effort")
	var sawCurrent bool
	for _, it := range h.model.chatItems {
		if it.Kind == ChatSystem && strings.Contains(it.Text, "medium") && strings.Contains(it.Text, "startup") {
			sawCurrent = true
		}
	}
	if !sawCurrent {
		t.Fatalf("expected /effort with no args to display startup effort 'medium'")
	}

	h.typeAndEnter("/effort max")
	if h.model.cfg.Effort != "medium" {
		t.Fatalf("expected /effort max NOT to mutate startup effort, got %q", h.model.cfg.Effort)
	}
	if !strings.Contains(h.model.toast, "--effort max") || !strings.Contains(h.model.toast, "startup") {
		t.Fatalf("expected honest startup-only toast, got %q", h.model.toast)
	}

	h.typeAndEnter("/effort invalid-lvl")
	if !h.model.toastIsErr || h.model.cfg.Effort != "medium" {
		t.Fatalf("expected error toast for invalid effort without mutating cfg.Effort")
	}
}

func TestDeferredWakeAckAfterSendUserMessageAndNoWake(t *testing.T) {
	var mu sync.Mutex
	var acked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/ack") {
			parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
			if len(parts) >= 5 {
				mu.Lock()
				acked = append(acked, parts[4])
				mu.Unlock()
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	dc, err := NewDaemonClientWithURL(srv.URL, "tok", "hmac", DaemonConfig{})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Queued wake while busy must NOT be ACKed until result drains and SendUserMessage succeeds.
	bidi := newMockBidiClient()
	m := NewModel(Config{SessionID: "s1", ConvID: "conv-ack"}, bidi, dc)
	h := newTestHarness(t, m)

	h.typeAndEnter("busy prompt")
	h.waitUntil("initial prompt sent", func(_ *Model) bool { return len(bidi.snapshotCalls()) == 1 })

	h.send(WakeMsg{
		Wake:   WakeEvent{ID: "wk-queued", ClientMessageID: "cm-q", Prompt: "deliver later"},
		ConvID: "conv-ack",
		AckID:  "wk-queued",
	})
	h.drainQuiet(40 * time.Millisecond)

	mu.Lock()
	earlyCount := len(acked)
	mu.Unlock()
	if earlyCount != 0 {
		t.Fatalf("queued wake must remain un-ACKed while busy, got acks=%v", acked)
	}

	// Turn finishes -> wake delivered -> ACKed.
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{Type: "result"}})
	h.waitUntil("wk-queued delivered and ACKed", func(_ *Model) bool {
		mu.Lock()
		defer mu.Unlock()
		return len(acked) == 1 && acked[0] == "wk-queued"
	})

	// 2. Failed SendUserMessage must NOT ACK the wake.
	bidi2 := newMockBidiClient()
	bidi2.setSendErr(errors.New("broken pipe"))
	m2 := NewModel(Config{SessionID: "s2", ConvID: "conv-ack"}, bidi2, dc)
	h2 := newTestHarness(t, m2)

	h2.send(WakeMsg{
		Wake:   WakeEvent{ID: "wk-fail", ClientMessageID: "cm-f", Prompt: "will fail"},
		ConvID: "conv-ack",
		AckID:  "wk-fail",
	})
	h2.waitUntil("bidi error recorded on failed wake", func(mm *Model) bool {
		return mm.bidiErr != nil
	})
	h2.drainQuiet(40 * time.Millisecond)

	mu.Lock()
	for _, id := range acked {
		if id == "wk-fail" {
			mu.Unlock()
			t.Fatalf("failed wake must NOT be ACKed, got acks=%v", acked)
		}
	}
	mu.Unlock()

	// 3. NoWake toast-only mode ACKs after toast delivery.
	m3 := NewModel(Config{SessionID: "s3", ConvID: "conv-ack", NoWake: true}, newMockBidiClient(), dc)
	h3 := newTestHarness(t, m3)
	h3.send(WakeMsg{
		Wake:   WakeEvent{ID: "wk-nowake", ClientMessageID: "cm-nw", Prompt: "toast only"},
		ConvID: "conv-ack",
		AckID:  "wk-nowake",
	})
	h3.waitUntil("wk-nowake ACKed on toast", func(_ *Model) bool {
		mu.Lock()
		defer mu.Unlock()
		for _, id := range acked {
			if id == "wk-nowake" {
				return true
			}
		}
		return false
	})
}

func TestPromptQueueFIFOAndPriorityAheadOfWakeQueue(t *testing.T) {
	bidi := newMockBidiClient()
	m := NewModel(Config{SessionID: "s1", ConvID: "conv-pq"}, bidi, nil)
	h := newTestHarness(t, m)

	h.typeAndEnter("prompt-1")
	h.waitUntil("prompt-1 sent", func(_ *Model) bool { return len(bidi.snapshotCalls()) == 1 })
	if !h.model.turnBusy {
		t.Fatalf("expected turnBusy=true after prompt-1")
	}

	// While busy, arrive wake first, then two user prompts.
	h.send(WakeMsg{Wake: WakeEvent{ID: "w1", ClientMessageID: "cw1", Prompt: "wake-1"}})
	h.typeAndEnter("prompt-2")
	h.typeAndEnter("prompt-3")

	if len(h.model.promptQueue) != 2 || len(h.model.wakeQueue) != 1 {
		t.Fatalf("expected 2 queued prompts and 1 queued wake, got prompts=%d wakes=%d", len(h.model.promptQueue), len(h.model.wakeQueue))
	}
	if len(bidi.snapshotCalls()) != 1 {
		t.Fatalf("expected no concurrent sends while turnBusy, got %d", len(bidi.snapshotCalls()))
	}

	// Result 1 -> drains prompt-2 ahead of wake-1.
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{Type: "result"}})
	h.waitUntil("prompt-2 drained first", func(_ *Model) bool {
		calls := bidi.snapshotCalls()
		return len(calls) == 2 && calls[1].Text == "prompt-2"
	})
	if !h.model.turnBusy {
		t.Fatalf("expected turnBusy=true during prompt-2")
	}

	// Result 2 -> drains prompt-3 ahead of wake-1.
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{Type: "result"}})
	h.waitUntil("prompt-3 drained second", func(_ *Model) bool {
		calls := bidi.snapshotCalls()
		return len(calls) == 3 && calls[2].Text == "prompt-3"
	})

	// Result 3 -> drains wake-1 after promptQueue is empty.
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{Type: "result"}})
	h.waitUntil("wake-1 drained third", func(_ *Model) bool {
		calls := bidi.snapshotCalls()
		return len(calls) == 4 && calls[3].Text == "wake-1"
	})

	// Result 4 -> idle.
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{Type: "result"}})
	if h.model.turnBusy {
		t.Fatalf("expected turnBusy=false once all queues drained")
	}

	// Ctrl+C while busy with queued prompt interrupts and clears queued prompts.
	h.typeAndEnter("prompt-4")
	h.waitUntil("prompt-4 sent", func(_ *Model) bool { return len(bidi.snapshotCalls()) == 5 })
	h.typeAndEnter("prompt-5-aborted")
	if len(h.model.promptQueue) != 1 {
		t.Fatalf("expected prompt-5 queued")
	}
	h.sendKey("ctrl+c")
	h.waitUntil("interrupt sent", func(_ *Model) bool {
		for _, c := range bidi.snapshotCalls() {
			if c.Kind == "interrupt" {
				return true
			}
		}
		return false
	})
	if len(h.model.promptQueue) != 0 {
		t.Fatalf("expected Ctrl+C interrupt to clear queued prompts, got %v", h.model.promptQueue)
	}
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{Type: "result"}})
	h.drainQuiet(30 * time.Millisecond)
	for _, c := range bidi.snapshotCalls() {
		if c.Text == "prompt-5-aborted" {
			t.Fatalf("aborted queued prompt should not have been sent after Ctrl+C")
		}
	}
}

func TestModalAttentionEscCtrlCErrorFocusAndWakeDrain(t *testing.T) {
	// 1. Esc defers without permanently hiding in handledAttnIDs, restores composer focus, and drains wakeQueue.
	bidi1 := newMockBidiClient()
	m1 := NewModel(Config{SessionID: "s1", ConvID: "conv-m1", SwarmID: "sw-alpha"}, bidi1, nil)
	h1 := newTestHarness(t, m1)

	ev1 := AttentionEvent{ID: "att-1", Revision: "rev-1", Kind: "approval", Summary: "Approve?", Pending: true}
	h1.model.openAttentionModal(ev1)
	if h1.model.composer.Focused() {
		t.Fatalf("expected composer blurred while ModalAttention is open")
	}
	h1.send(WakeMsg{Wake: WakeEvent{ID: "wk-esc", ClientMessageID: "cm-esc", Prompt: "wake after esc"}})
	if len(h1.model.wakeQueue) != 1 {
		t.Fatalf("expected wake queued while ModalAttention open")
	}

	h1.sendKey("esc")
	if h1.model.activeModal != ModalNone {
		t.Fatalf("expected ModalNone after Esc, got %v", h1.model.activeModal)
	}
	if h1.model.handledAttnIDs[ev1.presentationKey()] {
		t.Fatalf("Esc must NOT permanently hide attention in handledAttnIDs")
	}
	if !strings.Contains(strings.ToLower(h1.model.toast), "deferred") {
		t.Fatalf("expected deferred toast on Esc, got %q", h1.model.toast)
	}
	if !h1.model.composer.Focused() {
		t.Fatalf("expected composer focus restored after Esc")
	}
	h1.waitUntil("wake drained after Esc closed ModalAttention", func(_ *Model) bool {
		calls := bidi1.snapshotCalls()
		return len(calls) == 1 && calls[0].Text == "wake after esc"
	})

	// 2. Ctrl+C on ModalAttention advances to queued ModalCanUseTool, and closing that restores focus & drains wakeQueue.
	bidi2 := newMockBidiClient()
	m2 := NewModel(Config{SessionID: "s2", ConvID: "conv-m2", SwarmID: "sw-alpha"}, bidi2, nil)
	h2 := newTestHarness(t, m2)

	ev2 := AttentionEvent{ID: "att-2", Revision: "rev-2", Kind: "approval", Summary: "Check?", Pending: true}
	h2.model.openAttentionModal(ev2)
	h2.send(TurnEventMsg{Event: claudebidi.TurnEvent{
		Type: "control_request", Subtype: "can_use_tool", RequestID: "req-q", ToolName: "Read", CallID: "c-q",
	}})
	h2.send(WakeMsg{Wake: WakeEvent{ID: "wk-ctrlc", ClientMessageID: "cm-cc", Prompt: "wake after ctrlc"}})

	h2.sendKey("ctrl+c")
	if h2.model.pendingAttention != nil {
		t.Fatalf("expected pendingAttention cleared on Ctrl+C")
	}
	if h2.model.activeModal != ModalCanUseTool {
		t.Fatalf("expected advanceModalQueue to open queued ModalCanUseTool, got %v", h2.model.activeModal)
	}
	h2.sendKey("n") // deny control request -> ModalNone -> focus composer + drain wakeQueue
	if h2.model.activeModal != ModalNone || !h2.model.composer.Focused() {
		t.Fatalf("expected ModalNone and focused composer after control modal closed")
	}
	h2.waitUntil("wake drained after modal queue emptied", func(_ *Model) bool {
		for _, c := range bidi2.snapshotCalls() {
			if c.Kind == "user" && c.Text == "wake after ctrlc" {
				return true
			}
		}
		return false
	})

	// 3. AttentionResolvedMsg error dismissal restores focus, calls advanceModalQueue, and drains wakeQueue.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	dc, err := NewDaemonClientWithURL(srv.URL, "tok", "hmac", DaemonConfig{})
	if err != nil {
		t.Fatal(err)
	}

	bidi3 := newMockBidiClient()
	m3 := NewModel(Config{SessionID: "s3", ConvID: "conv-m3", SwarmID: "sw-alpha"}, bidi3, dc)
	h3 := newTestHarness(t, m3)

	ev3 := AttentionEvent{ID: "att-3", Revision: "rev-3", Kind: "approval", Summary: "Stale?", Pending: true}
	h3.model.openAttentionModal(ev3)
	h3.send(WakeMsg{Wake: WakeEvent{ID: "wk-err", ClientMessageID: "cm-err", Prompt: "wake after attn error"}})

	h3.send(AttentionResolvedMsg{EventID: "att-3", Revision: "rev-3", Err: errors.New("stale revision")})
	if h3.model.activeModal != ModalNone || !h3.model.composer.Focused() {
		t.Fatalf("expected ModalNone and composer focused after AttentionResolved error, modal=%v focused=%v",
			h3.model.activeModal, h3.model.composer.Focused())
	}
	h3.waitUntil("wake drained after AttentionResolved error", func(_ *Model) bool {
		calls := bidi3.snapshotCalls()
		return len(calls) == 1 && calls[0].Text == "wake after attn error"
	})
}

func TestDaemonRediscoveryOn401AndDialErrorAndRLock(t *testing.T) {
	dir := t.TempDir()
	rtPath := filepath.Join(dir, "runtime.json")

	// Server 1 supports token rotation from tok-v1 -> tok-v2.
	var activeTok atomic.Value
	activeTok.Store("tok-v1")
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		want := activeTok.Load().(string)
		if r.Header.Get("X-Sidecar-Token") != want {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","active_swarms":1}`))
	}))
	u1, _ := url.Parse(srv1.URL)
	p1, _ := strconv.Atoi(u1.Port())

	writeRT := func(port int, tok string) {
		raw, _ := json.Marshal(RuntimeInfo{
			Port:      port,
			Token:     tok,
			Host:      "claude",
			PID:       os.Getpid(),
			StartedAt: time.Now().UTC(),
		})
		if err := os.WriteFile(rtPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeRT(p1, "tok-v1")

	dc, err := ConnectDaemon(context.Background(), DaemonConfig{
		Host:        "claude",
		NoDaemon:    true,
		RuntimeFile: rtPath,
		SwarmID:     "sw-1",
	})
	if err != nil {
		t.Fatalf("ConnectDaemon failed: %v", err)
	}

	// Verify concurrent DashboardURL() / SetDashboardURL() is race-free under -race.
	var rwg sync.WaitGroup
	rwg.Add(2)
	go func() {
		defer rwg.Done()
		for i := 0; i < 50; i++ {
			dc.SetDashboardURL(fmt.Sprintf("sw-%d", i))
		}
	}()
	go func() {
		defer rwg.Done()
		for i := 0; i < 50; i++ {
			_ = dc.DashboardURL()
			_ = dc.Token()
			_ = dc.BaseURL()
		}
	}()
	rwg.Wait()
	dc.SetDashboardURL("sw-1")

	// 1. Rotate token on srv1 and update runtime.json -> 401 triggers rediscovery and retry succeeds.
	activeTok.Store("tok-v2")
	writeRT(p1, "tok-v2")

	h, err := dc.Health(context.Background())
	if err != nil || h.Status != "ok" {
		t.Fatalf("expected Health to recover from 401 via rediscovery, err=%v h=%+v", err, h)
	}
	if dc.Token() != "tok-v2" || !strings.Contains(dc.DashboardURL(), "tok-v2") || !strings.Contains(dc.DashboardURL(), "swarm=sw-1") {
		t.Fatalf("expected updated token & dashboardURL, tok=%q url=%q", dc.Token(), dc.DashboardURL())
	}

	// 2. Shut down srv1 (dial failure) and start srv2 on a new port -> dial error triggers rediscovery.
	srv1.Close()
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != "tok-v3" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok","active_swarms":2}`))
	}))
	defer srv2.Close()
	u2, _ := url.Parse(srv2.URL)
	p2, _ := strconv.Atoi(u2.Port())
	writeRT(p2, "tok-v3")

	h2, err := dc.Health(context.Background())
	if err != nil || h2.ActiveSwarms != 2 {
		t.Fatalf("expected Health to recover from dial failure via rediscovery, err=%v h=%+v", err, h2)
	}
	if dc.Port() != p2 || dc.Token() != "tok-v3" {
		t.Fatalf("expected client updated to srv2 port=%d tok=tok-v3, got port=%d tok=%q", p2, dc.Port(), dc.Token())
	}

	// 3. SSE stream recovers automatically from 401 via rediscovery.
	sseDir := t.TempDir()
	sseRT := filepath.Join(sseDir, "runtime.json")
	sseSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Sidecar-Token") != "sse-tok-new" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "id: 9\nevent: swarm\ndata: {\"swarm_id\":\"sw-rec\"}\n\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		<-r.Context().Done()
	}))
	defer sseSrv.Close()
	su, _ := url.Parse(sseSrv.URL)
	sp, _ := strconv.Atoi(su.Port())
	rawSSE, _ := json.Marshal(RuntimeInfo{Port: sp, Token: "sse-tok-new", Host: "claude", PID: os.Getpid(), StartedAt: time.Now().UTC()})
	if err := os.WriteFile(sseRT, rawSSE, 0o600); err != nil {
		t.Fatal(err)
	}
	sseClient, err := NewDaemonClientWithURL(sseSrv.URL, "sse-tok-stale", "hmac", DaemonConfig{
		Host:             "claude",
		NoDaemon:         true,
		RuntimeFile:      sseRT,
		EventBaseBackoff: 5 * time.Millisecond,
		EventMaxBackoff:  20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	sseCtx, sseCancel := context.WithTimeout(context.Background(), 2*time.Second)
	var sseWG sync.WaitGroup
	gotEvCh := make(chan SSEEvent, 1)
	sseWG.Add(1)
	go func() {
		defer sseWG.Done()
		sseClient.RunEventStream(sseCtx, func(ev SSEEvent) {
			select {
			case gotEvCh <- ev:
			default:
			}
		}, nil)
	}()
	select {
	case ev := <-gotEvCh:
		if ev.Event != "swarm" || !strings.Contains(string(ev.Data), "sw-rec") {
			sseCancel()
			sseWG.Wait()
			t.Fatalf("unexpected recovered SSE event: %+v", ev)
		}
	case <-sseCtx.Done():
		sseCancel()
		sseWG.Wait()
		t.Fatalf("timed out waiting for RunEventStream 401 rediscovery")
	}
	sseCancel()
	sseWG.Wait()
}

func TestDiscoverRuntimeDirectLivenessRules(t *testing.T) {
	// Pure liveness rules: EPERM=alive (simulated via checkPID returning true),
	// and PID<=2 is ONLY treated as alive when PIDNamespaced==true.
	alwaysAlive := func(int) bool { return true }
	alwaysDead := func(int) bool { return false }

	if isRuntimeAlive(RuntimeInfo{PID: 1, PIDNamespaced: false}, alwaysAlive) {
		t.Fatalf("PID 1 with PIDNamespaced=false must NOT be treated as alive")
	}
	if isRuntimeAlive(RuntimeInfo{PID: 2, PIDNamespaced: false}, alwaysAlive) {
		t.Fatalf("PID 2 with PIDNamespaced=false must NOT be treated as alive")
	}
	if !isRuntimeAlive(RuntimeInfo{PID: 1, PIDNamespaced: true}, alwaysDead) {
		t.Fatalf("PID 1 with PIDNamespaced=true must be treated as alive")
	}
	if !isRuntimeAlive(RuntimeInfo{PID: 2, PIDNamespaced: true}, alwaysDead) {
		t.Fatalf("PID 2 with PIDNamespaced=true must be treated as alive")
	}
	if isRuntimeAlive(RuntimeInfo{PID: 0, PIDNamespaced: true}, alwaysAlive) {
		t.Fatalf("PID 0 must not be treated as alive")
	}
	if !isRuntimeAlive(RuntimeInfo{PID: 42424, PIDNamespaced: false}, alwaysAlive) {
		t.Fatalf("PID > 2 with checkPID=true (nil or EPERM) must be treated as alive")
	}
	if isRuntimeAlive(RuntimeInfo{PID: 42424, PIDNamespaced: false}, alwaysDead) {
		t.Fatalf("PID > 2 with checkPID=false (ESRCH) must be treated as dead")
	}

	// End-to-end discoverRuntimeDirect: live current PID beats newer stale PID=1 (PIDNamespaced=false).
	dirA := t.TempDir()
	dirB := t.TempDir()
	older := time.Now().UTC().Add(-10 * time.Minute)
	newer := time.Now().UTC()

	rawLive, _ := json.Marshal(RuntimeInfo{Port: 41111, Token: "live-tok", PID: os.Getpid(), StartedAt: older})
	rawStalePID1, _ := json.Marshal(RuntimeInfo{Port: 42222, Token: "stale-pid1", PID: 1, PIDNamespaced: false, StartedAt: newer})
	if err := os.WriteFile(filepath.Join(dirA, "runtime.json"), rawLive, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dirB, "runtime.json"), rawStalePID1, 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("NECTERE_RUNTIME_FILE", filepath.Join(dirB, "runtime.json"))
	t.Setenv("NECTERE_DATA_DIR", dirA)
	t.Setenv("ANTIGRAVITY_DAG_RUNTIME_FILE", "")
	t.Setenv("CLAUDE_PLUGIN_DATA", "")
	t.Setenv("PLUGIN_DATA", "")
	t.Setenv("CLAUDE_CONFIG_DIR", "")

	rt, _, err := discoverRuntimeDirect("claude", "", "")
	if err != nil {
		t.Fatalf("discoverRuntimeDirect failed: %v", err)
	}
	if rt.Token != "live-tok" {
		t.Fatalf("expected live current PID runtime to beat PID=1 (PIDNamespaced=false), got %+v", rt)
	}
}

func TestCumulativeTotalCostUSDNoDoubleCount(t *testing.T) {
	m := NewModel(Config{SessionID: "s1"}, newMockBidiClient(), nil)
	h := newTestHarness(t, m)

	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{Type: "result", TotalCostUSD: 0.0123}})
	if math.Abs(h.model.totalCostUSD-0.0123) > 1e-9 {
		t.Fatalf("after turn 1 expected 0.0123, got %v", h.model.totalCostUSD)
	}

	// Claude CLI emits cumulative session total on turn 2; must NOT add 0.0123 + 0.0250.
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{Type: "result", TotalCostUSD: 0.0250}})
	if math.Abs(h.model.totalCostUSD-0.0250) > 1e-9 {
		t.Fatalf("after turn 2 expected cumulative 0.0250 (no double-counting), got %v", h.model.totalCostUSD)
	}

	// Same cumulative total on turn 3 (zero incremental cost) stays 0.0250.
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{Type: "result", TotalCostUSD: 0.0250}})
	if math.Abs(h.model.totalCostUSD-0.0250) > 1e-9 {
		t.Fatalf("after turn 3 expected 0.0250, got %v", h.model.totalCostUSD)
	}

	// Omitted/zero TotalCostUSD on error result preserves previous high-water total.
	h.send(TurnEventMsg{Event: claudebidi.TurnEvent{Type: "result", IsError: true, TotalCostUSD: 0}})
	if math.Abs(h.model.totalCostUSD-0.0250) > 1e-9 {
		t.Fatalf("after error result expected preserved 0.0250, got %v", h.model.totalCostUSD)
	}
}
