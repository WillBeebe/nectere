package cursor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

type cursorAdapterBridge struct {
	mu       sync.Mutex
	raw      []harness.DriverTurnEvent
	adapted  []contract.TurnEvent
	adapters map[string]*cogito.CursorAdapter
	obs      *cogito.Observer
	drv      *Driver
	reenter  bool
	reenterN atomic.Int64
	errs     []error
	notifyCh chan struct{}
}

func newCursorAdapterBridge(t *testing.T, reenter bool) *cursorAdapterBridge {
	t.Helper()
	return &cursorAdapterBridge{
		adapters: make(map[string]*cogito.CursorAdapter),
		obs:      cogito.NewObserver(cogito.ObserverConfig{}),
		reenter:  reenter,
		notifyCh: make(chan struct{}, 64),
	}
}

func cursorDriverNativeEventID(swarmID, memberName, convID, turnID, kind, callOrItemID string) string {
	swarmID = strings.TrimSpace(swarmID)
	memberName = strings.TrimSpace(memberName)
	convID = strings.TrimSpace(convID)
	turnID = strings.TrimSpace(turnID)
	kind = strings.ToLower(strings.TrimSpace(kind))
	callOrItemID = strings.TrimSpace(callOrItemID)
	if swarmID == "" || memberName == "" || kind == "" {
		return ""
	}
	if turnID == "" && callOrItemID == "" && kind != "system" && kind != "session_start" {
		return ""
	}
	base := fmt.Sprintf("driver:cursor:%s:%s:%s:%s:%s", swarmID, memberName, convID, turnID, kind)
	if callOrItemID != "" {
		return base + ":" + callOrItemID
	}
	return base
}

func toCursorRawEvent(ev harness.DriverTurnEvent) cogito.CursorRawEvent {
	swarmID := firstNonEmpty(ev.SwarmID, "swm-default")
	member := firstNonEmpty(ev.MemberName, "worker-default")
	return cogito.CursorRawEvent{
		RawMetadata: cogito.RawMetadata{
			NativeEventID:   cursorDriverNativeEventID(swarmID, member, ev.ConversationID, ev.TurnID, ev.Kind, ev.CallOrItemID),
			LogicalTurnID:   ev.TurnID,
			ObservedAtUTC:   ev.ObservedAtUTC,
			Signal:          ev.Signal,
			RawErrorMessage: ev.ErrorClass,
		},
		Type:               ev.Kind,
		IsDelta:            ev.IsDelta,
		IsError:            ev.IsError,
		UnexpectedEOF:      ev.UnexpectedEOF,
		VerifiedCheckpoint: ev.VerifiedCheckpoint,
	}
}

func (b *cursorAdapterBridge) sink(ev harness.DriverTurnEvent) {
	if b.reenter && b.drv != nil && !b.drv.closed.Load() {
		_, _ = b.drv.GetAllCascadeTrajectories(context.Background())
		if ev.ConversationID != "" {
			_, _ = b.drv.GetCascadeTrajectory(context.Background(), ev.ConversationID)
		}
		b.reenterN.Add(1)
	}

	b.mu.Lock()
	b.raw = append(b.raw, ev)
	swarmID := firstNonEmpty(ev.SwarmID, "swm-default")
	member := firstNonEmpty(ev.MemberName, "worker-default")
	key := swarmID + "|" + member + "|" + ev.ConversationID
	ad, ok := b.adapters[key]
	if !ok {
		ad = cogito.NewCursorAdapter(cogito.StreamIdentity{
			Runtime:            contract.RuntimeCursor,
			Source:             contract.SourceDriver,
			Mode:               cogito.ModeDriver,
			SessionIncarnation: ev.ConversationID,
			SwarmID:            swarmID,
			RootSwarmID:        swarmID,
			MemberName:         member,
			MemberRole:         contract.RoleWorker,
		}, nil)
		b.adapters[key] = ad
	}
	res, err := ad.AdaptAndObserve(context.Background(), b.obs, toCursorRawEvent(ev))
	if err != nil {
		b.errs = append(b.errs, err)
	} else if res.Emitted {
		if perr := cogito.ValidateTurnEventPrivacy(res.Event); perr != nil {
			b.errs = append(b.errs, perr)
		}
		b.adapted = append(b.adapted, res.Event)
	}
	b.mu.Unlock()

	select {
	case b.notifyCh <- struct{}{}:
	default:
	}
}

func (b *cursorAdapterBridge) waitForCount(t *testing.T, want int, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		b.mu.Lock()
		n := len(b.raw)
		b.mu.Unlock()
		if n >= want {
			return
		}
		select {
		case <-b.notifyCh:
		case <-timer.C:
			b.mu.Lock()
			got := append([]harness.DriverTurnEvent(nil), b.raw...)
			b.mu.Unlock()
			t.Fatalf("timed out waiting for %d cursor events, got %d (%+v)", want, len(got), got)
		}
	}
}

func (b *cursorAdapterBridge) snapshot() ([]harness.DriverTurnEvent, []contract.TurnEvent, []error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]harness.DriverTurnEvent(nil), b.raw...),
		append([]contract.TurnEvent(nil), b.adapted...),
		append([]error(nil), b.errs...)
}

// fakeCursorACPConn implements ACPConn entirely in memory (no subprocesses).
type fakeCursorACPConn struct {
	inCh         chan []byte
	outCh        chan []byte
	closedCh     chan struct{}
	once         sync.Once
	mu           sync.Mutex
	serverRespCh   chan map[string]any
	customSetCalls bool
	handler        func(id json.RawMessage, method string, params map[string]any)
}

func newFakeCursorACPConn() *fakeCursorACPConn {
	f := &fakeCursorACPConn{
		inCh:         make(chan []byte, 64),
		outCh:        make(chan []byte, 64),
		closedCh:     make(chan struct{}),
		serverRespCh: make(chan map[string]any, 16),
	}
	go f.loop()
	return f
}

func (f *fakeCursorACPConn) Send(ctx context.Context, payload []byte) error {
	cp := append([]byte(nil), payload...)
	select {
	case <-f.closedCh:
		return io.EOF
	case f.inCh <- cp:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *fakeCursorACPConn) Receive(ctx context.Context) ([]byte, error) {
	select {
	case msg := <-f.outCh:
		return msg, nil
	case <-f.closedCh:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (f *fakeCursorACPConn) Close() error {
	f.once.Do(func() { close(f.closedCh) })
	return nil
}

func (f *fakeCursorACPConn) push(v any) {
	b, _ := json.Marshal(v)
	select {
	case f.outCh <- b:
	case <-f.closedCh:
	}
}

func (f *fakeCursorACPConn) respondResult(id json.RawMessage, result any) {
	f.push(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
}

func (f *fakeCursorACPConn) respondError(id json.RawMessage, code int, msg string) {
	f.push(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": code, "message": msg}})
}

func (f *fakeCursorACPConn) notify(method string, params any) {
	f.push(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
}

func (f *fakeCursorACPConn) serverReq(id any, method string, params any) {
	f.push(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
}

func (f *fakeCursorACPConn) loop() {
	for {
		select {
		case <-f.closedCh:
			return
		case raw := <-f.inCh:
			var msg map[string]any
			if json.Unmarshal(raw, &msg) != nil {
				continue
			}
			method, _ := msg["method"].(string)
			if method == "" && msg["id"] != nil {
				select {
				case f.serverRespCh <- msg:
				case <-f.closedCh:
				}
				continue
			}
			var idRaw json.RawMessage
			if msg["id"] != nil {
				idRaw, _ = json.Marshal(msg["id"])
			}
			params, _ := msg["params"].(map[string]any)
			if method == "initialize" {
				f.respondResult(idRaw, map[string]any{"protocolVersion": 1})
				continue
			}
			if !f.customSetCalls && (method == "session/set_model" || method == "session/set_mode") {
				f.respondResult(idRaw, map[string]any{})
				continue
			}
			f.mu.Lock()
			h := f.handler
			f.mu.Unlock()
			if h != nil {
				h(idRaw, method, params)
			} else if len(idRaw) > 0 {
				f.respondError(idRaw, -32601, "method not found")
			}
		}
	}
}

func TestCursorTurnObserver_CLILifecycleParserAndNoiseSuppression(t *testing.T) {
	ctx := context.Background()
	bridge := newCursorAdapterBridge(t, true)

	// Feed real Cursor CLI stream-json NDJSON lines through parseCursorStreamLine.
	rawLines := []string{
		`{"type":"system","subtype":"init","session_id":"cur-sess-1","model":"composer-1"}`,
		`{"type":"thinking","subtype":"delta","text":"internal reasoning"}`,
		`{"type":"assistant","delta":"partial text"}`,
		`{"type":"assistant","subtype":"completed","text":"partial text"}`,
		`{"type":"tool_call","subtype":"started","call_id":"tc-ok","tool_call":{"shellToolCall":{"args":{"command":"go version"}}}}`,
		`{"type":"tool_call","subtype":"completed","call_id":"tc-fail","tool_call":{"shellToolCall":{"args":{"command":"cat /home/user/secret"},"result":{"error":"permission denied reading /home/user/secret"}}}}`,
		`{"type":"tool_result","call_id":"tr-ok","status":"completed","output":"ok"}`,
		`{"type":"tool_result","call_id":"tr-fail","is_error":true,"status":"error","error":"workspace lease conflict"}`,
		`{"type":"result","is_error":false,"result":"done"}`,
	}
	parsed := make([]TurnEvent, 0, len(rawLines))
	for _, line := range rawLines {
		ev, ok := parseCursorStreamLine([]byte(line))
		if !ok {
			t.Fatalf("parseCursorStreamLine failed for %s", line)
		}
		parsed = append(parsed, ev)
	}

	tr := &mockTransport{
		turnHandler: func(req TurnRequest) (TurnStream, error) {
			return newMockTurnStream(parsed...), nil
		},
	}

	hd, err := Open(ctx, harness.Config{
		DataDir:      t.TempDir(),
		TurnObserver: bridge.sink,
		Options:      map[string]any{"transport": tr},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	drv := hd.(*Driver)
	bridge.drv = drv
	defer func() { _ = drv.Close() }()

	cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-cur-cli", "member:cur-w1"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "run"}); err != nil {
		t.Fatalf("SendUserCascadeMessage: %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle: %v", err)
	}

	raw, adapted, errs := bridge.snapshot()
	if len(errs) != 0 {
		t.Fatalf("adapter/observer errors: %v", errs)
	}
	if bridge.reenterN.Load() == 0 {
		t.Fatalf("expected off-lock re-entry calls inside sink")
	}

	// Expected exact sequence: turn_start, system, failed tool_call, failed tool_result, result (trailing io.EOF suppressed!).
	wantKinds := []string{
		harness.TurnEventTurnStart,
		harness.TurnEventSystem,
		harness.TurnEventToolCall,
		harness.TurnEventToolResult,
		harness.TurnEventResult,
	}
	if len(raw) != len(wantKinds) {
		t.Fatalf("raw = %d (%+v), want %v", len(raw), raw, wantKinds)
	}
	for i, wk := range wantKinds {
		if raw[i].Kind != wk || raw[i].Host != harness.HostCursor || raw[i].SwarmID != "swm-cur-cli" || raw[i].MemberName != "cur-w1" || raw[i].TurnID != "turn-1" {
			t.Fatalf("raw[%d] = %+v, want kind=%q", i, raw[i], wk)
		}
	}
	if !raw[2].IsError || raw[2].CallOrItemID != "tc-fail" || raw[2].Signal != "permission_denied" {
		t.Fatalf("failed tool_call = %+v", raw[2])
	}
	if !raw[3].IsError || raw[3].CallOrItemID != "tr-fail" || raw[3].Signal != "workspace_conflict" {
		t.Fatalf("failed tool_result = %+v", raw[3])
	}

	wantPhases := []contract.TurnPhase{
		contract.PhasePreTurn,
		contract.PhaseStartup,
		contract.PhaseFailed,
		contract.PhaseFailed,
		contract.PhasePostTurn,
	}
	if len(adapted) != len(wantPhases) {
		t.Fatalf("adapted = %d, want %d", len(adapted), len(wantPhases))
	}
	for i, wp := range wantPhases {
		if adapted[i].Phase != wp {
			t.Fatalf("adapted[%d].Phase = %q, want %q", i, adapted[i].Phase, wp)
		}
	}

	// ForkCascade must use child member tag (never inherit parent memberName).
	forkID, err := drv.ForkCascade(ctx, lsclient.StartCascadeParams{
		ForkFromID: cid,
		Tags:       []string{"nexum-swarm:swm-cur-cli", "member:cur-w2"},
	})
	if err != nil {
		t.Fatalf("ForkCascade: %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: forkID, Prompt: "forked"}); err != nil {
		t.Fatalf("SendUserCascadeMessage(fork): %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, forkID, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(fork): %v", err)
	}
	rawAfter, _, _ := bridge.snapshot()
	foundChild := false
	for _, ev := range rawAfter {
		if ev.ConversationID == forkID {
			foundChild = true
			if ev.MemberName != "cur-w2" {
				t.Fatalf("fork child got memberName %q, want cur-w2", ev.MemberName)
			}
		}
	}
	if !foundChild {
		t.Fatalf("expected events for forked session %q", forkID)
	}
}

func TestCursorTurnObserver_ACPPathPermissionsCancelStopReasonAndEOF(t *testing.T) {
	ctx := context.Background()

	t.Run("acp_permission_failed_tool_cancel_stopReason_and_429", func(t *testing.T) {
		conn := newFakeCursorACPConn()
		defer func() { _ = conn.Close() }()

		var promptSeq atomic.Int32
		var permPromptIDMu sync.Mutex
		var permPromptID json.RawMessage

		conn.handler = func(id json.RawMessage, method string, params map[string]any) {
			switch method {
			case "session/new":
				conn.respondResult(id, map[string]any{"sessionId": "acp-cur-1"})
			case "session/prompt":
				sid := strVal(params["sessionId"])
				switch promptSeq.Add(1) {
				case 1:
					// Stream noise + failed tool_call_update + server permission request; finish on permission answer.
					conn.notify("session/update", map[string]any{
						"sessionId": sid,
						"update":    map[string]any{"sessionUpdate": "agent_thought_chunk", "text": "thinking"},
					})
					conn.notify("session/update", map[string]any{
						"sessionId": sid,
						"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "text": "hello"},
					})
					conn.notify("session/update", map[string]any{
						"sessionId": sid,
						"update":    map[string]any{"sessionUpdate": "tool_call", "toolCallId": "acp-tc-ok", "status": "completed"},
					})
					conn.notify("session/update", map[string]any{
						"sessionId": sid,
						"update":    map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "acp-tc-fail", "status": "failed", "error": "permission denied"},
					})
					permPromptIDMu.Lock()
					permPromptID = append(json.RawMessage(nil), id...)
					permPromptIDMu.Unlock()
					conn.serverReq("perm-1", "session/request_permission", map[string]any{
						"sessionId": sid,
						"toolCall":  map[string]any{"toolCallId": "perm-tc-1", "title": "run test"},
					})
				case 2:
					// ACP stopReason: cancelled -> emits canceled (PhaseInterrupted), not result!
					conn.respondResult(id, map[string]any{"stopReason": "cancelled"})
				case 3:
					// ACP 429 rate-limit RPC error -> emits error (rate_limit / quota_exhausted).
					conn.respondError(id, -32029, "rate limit exceeded")
				}
			}
		}

		bridge := newCursorAdapterBridge(t, true)
		acpTr := NewACPTransport(conn, ACPConfig{ShutdownGrace: 100 * time.Millisecond})
		drv := New(acpTr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
		bridge.drv = drv
		defer func() { _ = drv.Close() }()

		if err := acpTr.Initialize(ctx); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
			Tags: []string{"nexum-swarm:swm-cur-acp", "member:cur-acp"},
		})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}

		// Turn 1: failed tool + permission wait + normal end_turn completion.
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "turn 1"}); err != nil {
			t.Fatalf("SendUserCascadeMessage(1): %v", err)
		}
		// Wait for [turn_start, failed tool_call, session/request_permission].
		bridge.waitForCount(t, 3, 3*time.Second)

		if err := drv.HandlePermission(ctx, cid, "", 1, true, "once", ""); err != nil {
			t.Fatalf("HandlePermission: %v", err)
		}
		<-conn.serverRespCh
		permPromptIDMu.Lock()
		pid := permPromptID
		permPromptIDMu.Unlock()
		conn.respondResult(pid, map[string]any{"stopReason": "end_turn"})

		if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
			t.Fatalf("WaitForConversationFullyIdle(1): %v", err)
		}

		// Turn 2: ACP stopReason=cancelled.
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "turn 2"}); err != nil {
			t.Fatalf("SendUserCascadeMessage(2): %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
			t.Fatalf("WaitForConversationFullyIdle(2): %v", err)
		}

		// Turn 3: ACP 429 error.
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "turn 3"}); err != nil {
			t.Fatalf("SendUserCascadeMessage(3): %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
			t.Fatalf("WaitForConversationFullyIdle(3): %v", err)
		}

		raw, adapted, errs := bridge.snapshot()
		if len(errs) != 0 {
			t.Fatalf("adapter/observer errors: %v", errs)
		}
		// Turn 1: turn_start, tool_call(err), session/request_permission, result
		// Turn 2: turn_start, canceled
		// Turn 3: turn_start, error(rate_limit)
		if len(raw) != 8 || len(adapted) != 8 {
			t.Fatalf("ACP events = raw:%d adapted:%d (%+v)", len(raw), len(adapted), raw)
		}
		if raw[0].Kind != harness.TurnEventTurnStart || raw[3].Kind != harness.TurnEventResult {
			t.Fatalf("turn 1 boundary mismatch: %+v", raw[:4])
		}
		var sawPerm, sawToolErr bool
		for _, ev := range raw[1:3] {
			if ev.Kind == harness.TurnEventRequestPermission && ev.Signal == "approval_required" {
				sawPerm = true
			}
			if ev.Kind == harness.TurnEventToolCall && ev.IsError && ev.CallOrItemID == "acp-tc-fail" {
				sawToolErr = true
			}
		}
		if !sawPerm || !sawToolErr {
			t.Fatalf("turn 1 missing permission or failed tool_call: %+v", raw[1:3])
		}
		if raw[5].Kind != harness.TurnEventCanceled || adapted[5].Phase != contract.PhaseInterrupted {
			t.Fatalf("turn 2 stopReason=cancelled = %+v / %+v", raw[5], adapted[5])
		}
		if raw[7].Kind != harness.TurnEventError || raw[7].Signal != "quota_exhausted" || adapted[7].Phase != contract.PhaseFailed {
			t.Fatalf("turn 3 429 = %+v / %+v", raw[7], adapted[7])
		}
	})

	t.Run("acp_unexpected_transport_eof_vs_clean_close", func(t *testing.T) {
		// Unexpected transport EOF without Driver.Close().
		conn1 := newFakeCursorACPConn()
		conn1.handler = func(id json.RawMessage, method string, params map[string]any) {
			if method == "session/new" {
				conn1.respondResult(id, map[string]any{"sessionId": "acp-eof-1"})
			}
			// Leave session/prompt unanswered until conn1 closes abruptly.
		}
		b1 := newCursorAdapterBridge(t, false)
		acp1 := NewACPTransport(conn1, ACPConfig{ShutdownGrace: 100 * time.Millisecond})
		d1 := New(acp1, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(b1.sink))
		defer func() { _ = d1.Close() }()
		if err := acp1.Initialize(ctx); err != nil {
			t.Fatalf("Initialize(1): %v", err)
		}
		cid1, err := d1.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-eof", "member:w-eof"}})
		if err != nil {
			t.Fatalf("StartCascade(1): %v", err)
		}
		if err := d1.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid1, Prompt: "crash"}); err != nil {
			t.Fatalf("SendUserCascadeMessage(1): %v", err)
		}
		_ = conn1.Close()
		if _, err := d1.WaitForConversationFullyIdle(ctx, cid1, false); err != nil {
			t.Fatalf("WaitForConversationFullyIdle(1): %v", err)
		}
		raw1, adapted1, errs1 := b1.snapshot()
		if len(errs1) != 0 || len(raw1) != 2 || raw1[1].Kind != harness.TurnEventEOF || !raw1[1].UnexpectedEOF || raw1[1].ErrorClass != "transport_eof" || adapted1[1].Phase != contract.PhaseInterrupted {
			t.Fatalf("unexpected ACP EOF = raw:%+v adapted:%+v errs:%v", raw1, adapted1, errs1)
		}

		// Clean Driver.Close() emits canceled (UnexpectedEOF=false).
		conn2 := newFakeCursorACPConn()
		defer func() { _ = conn2.Close() }()
		conn2.handler = func(id json.RawMessage, method string, params map[string]any) {
			if method == "session/new" {
				conn2.respondResult(id, map[string]any{"sessionId": "acp-close-1"})
			}
		}
		b2 := newCursorAdapterBridge(t, false)
		acp2 := NewACPTransport(conn2, ACPConfig{ShutdownGrace: 100 * time.Millisecond})
		d2 := New(acp2, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(b2.sink))
		if err := acp2.Initialize(ctx); err != nil {
			t.Fatalf("Initialize(2): %v", err)
		}
		cid2, err := d2.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-close", "member:w-close"}})
		if err != nil {
			t.Fatalf("StartCascade(2): %v", err)
		}
		if err := d2.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid2, Prompt: "closing"}); err != nil {
			t.Fatalf("SendUserCascadeMessage(2): %v", err)
		}
		if err := d2.Close(); err != nil {
			t.Fatalf("Close(2): %v", err)
		}
		raw2, adapted2, errs2 := b2.snapshot()
		if len(errs2) != 0 || len(raw2) != 2 || raw2[1].Kind != harness.TurnEventCanceled || raw2[1].UnexpectedEOF || adapted2[1].Phase != contract.PhaseInterrupted {
			t.Fatalf("clean ACP Close = raw:%+v adapted:%+v errs:%v", raw2, adapted2, errs2)
		}
	})
}

func TestCursorTurnObserver_ErrorsCancelRaceConcurrentDedupePrivacyAndCoverage(t *testing.T) {
	ctx := context.Background()

	// 1. Cancel race on active stream -> strict turn_start -> single canceled; idle cancel -> no-op.
	t.Run("cancel_race_and_idle_noop", func(t *testing.T) {
		bridge := newCursorAdapterBridge(t, true)
		started := make(chan struct{})
		tr := &mockTransport{
			turnHandler: func(req TurnRequest) (TurnStream, error) {
				ms := &mockTurnStream{ch: make(chan TurnEvent, 4), errCh: make(chan error, 1)}
				ms.ch <- TurnEvent{Type: "system", SessionID: req.SessionID}
				close(started)
				return ms, nil
			},
		}
		drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
		bridge.drv = drv

		cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-c", "member:w-c"}})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		// Idle cancel must emit nothing.
		if err := drv.CancelCascadeInvocation(ctx, cid, false); err != nil {
			t.Fatalf("CancelCascadeInvocation(idle): %v", err)
		}
		if rawIdle, _, _ := bridge.snapshot(); len(rawIdle) != 0 {
			t.Fatalf("idle cancel emitted unexpected events: %+v", rawIdle)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "work"}); err != nil {
			t.Fatalf("SendUserCascadeMessage: %v", err)
		}
		<-started
		if err := drv.CancelCascadeInvocation(ctx, cid, false); err != nil {
			t.Fatalf("CancelCascadeInvocation(active): %v", err)
		}
		if err := drv.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		raw, adapted, errs := bridge.snapshot()
		if len(errs) != 0 || len(raw) < 2 || raw[0].Kind != harness.TurnEventTurnStart || raw[len(raw)-1].Kind != harness.TurnEventCanceled || adapted[len(adapted)-1].Phase != contract.PhaseInterrupted {
			t.Fatalf("cancel race mismatch: raw=%+v adapted=%+v errs=%v", raw, adapted, errs)
		}
	})

	// 2. Concurrent multi-worker + duplicate dedupe + privacy + unsupported boundaries.
	t.Run("concurrent_dedupe_privacy_and_boundaries", func(t *testing.T) {
		sentinels := []string{
			"PRIVATE_CURSOR_PROMPT_99",
			"SECRET_CURSOR_THOUGHT_42",
			"SECRET_CURSOR_STDOUT_77",
			"/home/user/private/cursor_key.pem",
			"Bearer tok_cursor_secret_456",
		}
		var mu sync.Mutex
		var captured []harness.DriverTurnEvent

		var errAttempt atomic.Int32
		tr := &mockTransport{
			turnHandler: func(req TurnRequest) (TurnStream, error) {
				if strings.Contains(req.Prompt, "PRIVACY_PROBE") {
					if errAttempt.Add(1) == 1 {
						return nil, errors.New("start failed at " + sentinels[3] + " " + sentinels[4])
					}
					return newMockTurnStream(
						TurnEvent{Type: "system", SessionID: req.SessionID},
						TurnEvent{Type: "thinking", Text: sentinels[1]},
						TurnEvent{Type: "tool_result", CallID: "ok-1", Status: "completed", Text: sentinels[2]},
						TurnEvent{Type: "tool_result", CallID: "err-1", IsError: true, Text: sentinels[2], ErrorMessage: "failed " + sentinels[3] + " " + sentinels[4]},
						TurnEvent{Type: "result", IsError: true, ErrorMessage: "fatal " + sentinels[4]},
					), nil
				}
				return newMockTurnStream(
					TurnEvent{Type: "system", SessionID: req.SessionID},
					TurnEvent{Type: "assistant", Text: "delta", IsDelta: true},
					TurnEvent{Type: "result", Text: "ok"},
				), nil
			},
		}
		drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(func(ev harness.DriverTurnEvent) {
			mu.Lock()
			captured = append(captured, ev)
			mu.Unlock()
		}))
		defer func() { _ = drv.Close() }()

		// Unsupported HandleAskQuestion must error without fabricating events.
		if err := drv.HandleAskQuestion(ctx, "cur-none", "", 1, nil); err == nil {
			t.Fatalf("expected HandleAskQuestion error on Cursor driver")
		}

		// Privacy probe: StartTurn error + streamed errors.
		privCID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-priv", "member:w-priv"}})
		if err != nil {
			t.Fatalf("StartCascade(priv): %v", err)
		}
		_ = drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: privCID, Prompt: "PRIVACY_PROBE " + sentinels[0]})
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: privCID, Prompt: "PRIVACY_PROBE " + sentinels[0]}); err != nil {
			t.Fatalf("SendUserCascadeMessage(priv2): %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, privCID, false); err != nil {
			t.Fatalf("WaitForConversationFullyIdle(priv2): %v", err)
		}

		// 6 concurrent workers across 2 swarms.
		type spec struct{ swarm, member string }
		workers := []spec{
			{"swm-cur-A", "w1"}, {"swm-cur-A", "w2"}, {"swm-cur-A", "w3"},
			{"swm-cur-B", "w1"}, {"swm-cur-B", "w2"}, {"swm-cur-B", "w3"},
		}
		var wg sync.WaitGroup
		for _, w := range workers {
			wg.Add(1)
			go func(sp spec) {
				defer wg.Done()
				cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
					Tags: []string{"nexum-swarm:" + sp.swarm, "member:" + sp.member},
				})
				if err != nil {
					t.Errorf("StartCascade(%v): %v", sp, err)
					return
				}
				for turn := 0; turn < 2; turn++ {
					if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "go"}); err != nil {
						t.Errorf("Send(%v,%d): %v", sp, turn, err)
						return
					}
					if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
						t.Errorf("Wait(%v,%d): %v", sp, turn, err)
						return
					}
				}
			}(w)
		}
		wg.Wait()

		mu.Lock()
		events := append([]harness.DriverTurnEvent(nil), captured...)
		mu.Unlock()
		// 6 privacy events (turn_start + start err + 4 streamed) + 36 concurrent worker events = 42 unique.
		if len(events) != 42 {
			t.Fatalf("events = %d, want 42", len(events))
		}

		obs := cogito.NewObserver(cogito.ObserverConfig{})
		adapters := make(map[string]*cogito.CursorAdapter)
		normalized := make([]contract.TurnEvent, 0, len(events))
		for _, ev := range events {
			if ev.VerifiedCheckpoint {
				t.Fatalf("unexpected fabricated VerifiedCheckpoint: %+v", ev)
			}
			key := ev.SwarmID + "|" + ev.MemberName + "|" + ev.ConversationID
			ad, ok := adapters[key]
			if !ok {
				ad = cogito.NewCursorAdapter(cogito.StreamIdentity{
					Runtime:            contract.RuntimeCursor,
					Source:             contract.SourceDriver,
					Mode:               cogito.ModeDriver,
					SessionIncarnation: ev.ConversationID,
					SwarmID:            ev.SwarmID,
					RootSwarmID:        ev.SwarmID,
					MemberName:         ev.MemberName,
					MemberRole:         contract.RoleWorker,
				}, nil)
				adapters[key] = ad
			}
			res, err := ad.Normalize(toCursorRawEvent(ev))
			if err != nil || !res.Emitted {
				t.Fatalf("Normalize(%+v): res=%+v err=%v", ev, res, err)
			}
			if err := cogito.ValidateTurnEventPrivacy(res.Event); err != nil {
				t.Fatalf("ValidateTurnEventPrivacy: %v", err)
			}
			if res.Event.Phase == contract.PhaseCheckpoint {
				t.Fatalf("unexpected fabricated PhaseCheckpoint: %+v", res.Event)
			}
			normalized = append(normalized, res.Event)
		}

		rawJSON, _ := json.Marshal(events)
		normJSON, _ := json.Marshal(normalized)
		for _, s := range sentinels {
			if strings.Contains(string(rawJSON), s) || strings.Contains(string(normJSON), s) {
				t.Fatalf("sensitive sentinel %q leaked", s)
			}
		}

		const replayWorkers = 4
		var replayWG sync.WaitGroup
		for r := 0; r < replayWorkers; r++ {
			replayWG.Add(1)
			go func() {
				defer replayWG.Done()
				for _, te := range normalized {
					if err := obs.ObserveTurn(ctx, te); err != nil {
						t.Errorf("ObserveTurn: %v", err)
					}
				}
			}()
		}
		replayWG.Wait()

		stats := obs.Stats()
		if stats.CommittedEvents != 42 || stats.DuplicatesSuppressed != uint64(42*(replayWorkers-1)) || stats.ExtraLLMCalls != 0 {
			t.Fatalf("observer stats = %+v", stats)
		}

		workerDriver := cogito.HonestCoverageStatus(contract.RuntimeCursor, contract.RoleWorker, cogito.ModeDriver)
		if workerDriver.CoverageGap || !workerDriver.SupportsPreTurn || !workerDriver.SupportsPostTurn || !workerDriver.SupportsFailure || !workerDriver.SupportsCancel {
			t.Fatalf("Cursor ModeDriver coverage = %+v", workerDriver)
		}
		interactiveCoord := cogito.HonestCoverageStatus(contract.RuntimeCursor, contract.RoleCoordinator, cogito.ModeHookInteractive)
		if !interactiveCoord.CoverageGap {
			t.Fatalf("Cursor ModeHookInteractive must stay CoverageGap=true: %+v", interactiveCoord)
		}
	})
}

func TestCursorTurnObserver_ReworkRaceAndACPHardening(t *testing.T) {
	ctx := context.Background()

	t.Run("acp_close_concurrent_with_updates_and_start_no_panic", func(t *testing.T) {
		for iter := 0; iter < 15; iter++ {
			conn := newFakeCursorACPConn()
			promptSeen := make(chan struct{})
			var seenOnce sync.Once
			conn.handler = func(id json.RawMessage, method string, params map[string]any) {
				switch method {
				case "session/new":
					conn.respondResult(id, map[string]any{"sessionId": "acp-hammer"})
				case "session/prompt":
					sid := strVal(params["sessionId"])
					seenOnce.Do(func() { close(promptSeen) })
					go func() {
						for j := 0; j < 20; j++ {
							conn.notify("session/update", map[string]any{
								"sessionId": sid,
								"update":    map[string]any{"sessionUpdate": "agent_message_chunk", "text": "chunk"},
							})
						}
						conn.respondResult(id, map[string]any{"stopReason": "end_turn"})
					}()
				}
			}
			bridge := newCursorAdapterBridge(t, false)
			acpTr := NewACPTransport(conn, ACPConfig{ShutdownGrace: 50 * time.Millisecond})
			drv := New(acpTr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
			if err := acpTr.Initialize(ctx); err != nil {
				t.Fatalf("Initialize(%d): %v", iter, err)
			}
			cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-cur-h", "member:w1"}})
			if err != nil {
				t.Fatalf("StartCascade(%d): %v", iter, err)
			}
			sendErrCh := make(chan error, 1)
			go func() {
				sendErrCh <- drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "hammer"})
			}()
			if iter%2 == 0 {
				select {
				case <-promptSeen:
				case <-time.After(time.Second):
				}
			}
			if err := drv.Close(); err != nil {
				t.Fatalf("Close(%d): %v", iter, err)
			}
			rawAtClose, _, _ := bridge.snapshot()
			<-sendErrCh
			_ = conn.Close()
			rawAfter, _, errs := bridge.snapshot()
			if len(errs) != 0 {
				t.Fatalf("iter %d adapter errs: %v", iter, errs)
			}
			if len(rawAfter) != len(rawAtClose) {
				t.Fatalf("iter %d emitted events after Close returned: atClose=%d after=%d", iter, len(rawAtClose), len(rawAfter))
			}
		}
	})

	t.Run("acp_set_model_rate_limit_and_set_mode_cancel_propagate", func(t *testing.T) {
		conn := newFakeCursorACPConn()
		conn.customSetCalls = true
		defer func() { _ = conn.Close() }()

		var promptCalls atomic.Int32
		// The fake can reach set_mode before the test starts waiting.
		modeBlocked := make(chan struct{}, 1)
		conn.handler = func(id json.RawMessage, method string, params map[string]any) {
			switch method {
			case "session/new":
				conn.respondResult(id, map[string]any{"sessionId": "acp-set-err"})
			case "session/set_model":
				conn.respondError(id, -32029, "429 rate limit exceeded on set_model")
			case "session/set_mode":
				select {
				case modeBlocked <- struct{}{}:
				default:
				}
				// Hold unanswered until ctx cancels.
			case "session/prompt":
				promptCalls.Add(1)
				conn.respondResult(id, map[string]any{"stopReason": "end_turn"})
			}
		}
		bridge := newCursorAdapterBridge(t, false)
		acpTr := NewACPTransport(conn, ACPConfig{ShutdownGrace: 100 * time.Millisecond})
		drv := New(acpTr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
		defer func() { _ = drv.Close() }()
		if err := acpTr.Initialize(ctx); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-cur-sm", "member:w1"}})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}

		// 1. session/set_model 429 must fail immediately without launching session/prompt.
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
			CascadeID: cid,
			PlanModel: "gpt-5.4",
			Prompt:    "rl model",
		}); !lsclient.IsRateLimitErr(err) {
			t.Fatalf("expected RateLimitError from set_model, got %v", err)
		}
		snap, err := drv.GetCascadeTrajectory(ctx, cid)
		if err != nil || snap.LastError == "" {
			t.Fatalf("expected recorded LastError after StartTurn 429, got snap=%+v err=%v", snap, err)
		}

		// 2. session/set_mode context cancellation must abort without launching session/prompt.
		cctx, cancel := context.WithCancel(ctx)
		defer cancel()
		errCh := make(chan error, 1)
		go func() {
			errCh <- drv.SendUserCascadeMessage(cctx, lsclient.SendMessageParams{
				CascadeID: cid,
				Prompt:    "cancel mode",
			})
		}()
		select {
		case <-modeBlocked:
		case err := <-errCh:
			t.Fatalf("turn returned before set_mode: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for set_mode")
		}
		cancel()
		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected context.Canceled from set_mode, got %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("set_mode did not return after cancellation")
		}
		if promptCalls.Load() != 0 {
			t.Fatalf("session/prompt must not run after set_model/set_mode failure, got %d calls", promptCalls.Load())
		}

		raw, adapted, errs := bridge.snapshot()
		if len(errs) != 0 || len(raw) != 4 {
			t.Fatalf("raw=%+v errs=%v", raw, errs)
		}
		if raw[0].Kind != harness.TurnEventTurnStart || raw[1].Kind != harness.TurnEventError || raw[1].Signal != "quota_exhausted" || adapted[1].Phase != contract.PhaseFailed {
			t.Fatalf("set_model 429 events = %+v / %+v", raw[:2], adapted[:2])
		}
		if raw[2].Kind != harness.TurnEventTurnStart || raw[3].Kind != harness.TurnEventCanceled || adapted[3].Phase != contract.PhaseInterrupted {
			t.Fatalf("set_mode cancel events = %+v / %+v", raw[2:4], adapted[2:4])
		}
	})

	t.Run("close_during_unlocked_prep_emits_zero_post_close_events", func(t *testing.T) {
		inResolver := make(chan struct{})
		releaseResolver := make(chan struct{})
		bridge := newCursorAdapterBridge(t, false)
		tr := &mockTransport{
			turnHandler: func(req TurnRequest) (TurnStream, error) {
				return newMockTurnStream(TurnEvent{Type: "result", Text: "should not run"}), nil
			},
		}
		drv := New(tr, WithConfig(harness.Config{
			DataDir: t.TempDir(),
			ExecTokenResolver: func(convID string) string {
				close(inResolver)
				<-releaseResolver
				return "tok-1"
			},
		}), WithTurnObserver(bridge.sink))

		cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-cur-prep", "member:w1"}})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		sendErr := make(chan error, 1)
		go func() {
			sendErr <- drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "prep"})
		}()
		<-inResolver
		if err := drv.Close(); err != nil {
			close(releaseResolver)
			t.Fatalf("Close: %v", err)
		}
		close(releaseResolver)
		if err := <-sendErr; !errors.Is(err, ErrClosed) {
			t.Fatalf("expected ErrClosed after Close during prep, got %v", err)
		}
		raw, _, errs := bridge.snapshot()
		if len(errs) != 0 || len(raw) != 0 {
			t.Fatalf("expected zero events after Close during prep, got raw=%+v errs=%v", raw, errs)
		}
	})

	t.Run("overlapping_send_with_start_failure_never_wedges_running", func(t *testing.T) {
		turn1Started := make(chan struct{})
		releaseTurn1 := make(chan struct{})
		var seq atomic.Int32
		bridge := newCursorAdapterBridge(t, false)
		tr := &mockTransport{
			turnHandler: func(req TurnRequest) (TurnStream, error) {
				if seq.Add(1) == 1 {
					ms := &mockTurnStream{ch: make(chan TurnEvent, 4)}
					close(turn1Started)
					go func() {
						<-releaseTurn1
						ms.ch <- TurnEvent{Type: "result", Text: "turn-1-ok"}
						close(ms.ch)
					}()
					return ms, nil
				}
				return nil, errors.New("start turn 2 failed")
			},
		}
		drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
		defer func() { _ = drv.Close() }()

		cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-cur-ov", "member:w1"}})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "turn 1"}); err != nil {
			t.Fatalf("Send(1): %v", err)
		}
		<-turn1Started

		turn2Err := make(chan error, 1)
		go func() {
			turn2Err <- drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "turn 2"})
		}()
		time.Sleep(20 * time.Millisecond)
		close(releaseTurn1)

		if err := <-turn2Err; err == nil {
			t.Fatalf("expected Turn 2 StartTurn failure")
		}
		// Must NOT wedge st.running == true; WaitForConversationFullyIdle must return promptly.
		waitCtx, waitCancel := context.WithTimeout(ctx, 2*time.Second)
		defer waitCancel()
		if _, err := drv.WaitForConversationFullyIdle(waitCtx, cid, false); err != nil {
			t.Fatalf("WaitForConversationFullyIdle wedged after overlapping StartTurn failure: %v", err)
		}
		snap, err := drv.GetCascadeTrajectory(ctx, cid)
		if err != nil || snap.Status != "CASCADE_RUN_STATUS_IDLE" || !strings.Contains(snap.LastError, "start turn 2 failed") {
			t.Fatalf("unexpected post-failure snapshot: %+v err=%v", snap, err)
		}
		raw, _, errs := bridge.snapshot()
		if len(errs) != 0 || len(raw) != 4 {
			t.Fatalf("expected [turn_start(1), result(1), turn_start(2), error(2)], got raw=%+v errs=%v", raw, errs)
		}
		if raw[0].TurnID != "turn-1" || raw[1].TurnID != "turn-1" || raw[1].Kind != harness.TurnEventResult ||
			raw[2].TurnID != "turn-2" || raw[3].TurnID != "turn-2" || raw[3].Kind != harness.TurnEventError {
			t.Fatalf("unexpected turn ordering: %+v", raw)
		}
	})

	t.Run("acp_permission_ignored_when_idle_or_canceled", func(t *testing.T) {
		conn := newFakeCursorACPConn()
		defer func() { _ = conn.Close() }()
		conn.handler = func(id json.RawMessage, method string, params map[string]any) {
			if method == "session/new" {
				conn.respondResult(id, map[string]any{"sessionId": "acp-idle-perm"})
			}
		}
		bridge := newCursorAdapterBridge(t, false)
		acpTr := NewACPTransport(conn, ACPConfig{ShutdownGrace: 100 * time.Millisecond})
		drv := New(acpTr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
		defer func() { _ = drv.Close() }()
		if err := acpTr.Initialize(ctx); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-cur-ip", "member:w1"}})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		// Session is idle -> server permission request must be rejected with cancelled and emit zero events.
		conn.serverReq("perm-idle", "session/request_permission", map[string]any{
			"sessionId": cid,
			"toolCall":  map[string]any{"toolCallId": "tc-idle"},
		})
		select {
		case resp := <-conn.serverRespCh:
			res, _ := resp["result"].(map[string]any)
			out, _ := res["outcome"].(map[string]any)
			if out["outcome"] != "cancelled" {
				t.Fatalf("expected cancelled response for idle permission, got %+v", resp)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for cancelled permission response")
		}
		if raw, _, _ := bridge.snapshot(); len(raw) != 0 {
			t.Fatalf("idle permission must not emit TurnEventRequestPermission: %+v", raw)
		}
	})

	t.Run("cancel_active_turn_strictly_orders_and_closes_before_queued_turn2", func(t *testing.T) {
		turn1Live := make(chan struct{})
		var activeInTransport atomic.Int32
		var maxConcurrent atomic.Int32
		var seq atomic.Int32

		bridge := newCursorAdapterBridge(t, false)
		tr := &mockTransport{
			turnHandler: func(req TurnRequest) (TurnStream, error) {
				cur := activeInTransport.Add(1)
				for {
					prev := maxConcurrent.Load()
					if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
						break
					}
				}
				if seq.Add(1) == 1 {
					ms := &mockTurnStream{ch: make(chan TurnEvent, 4)}
					ms.ch <- TurnEvent{Type: "system", SessionID: req.SessionID}
					close(turn1Live)
					return &trackedCursorTurnStream{
						TurnStream: ms,
						onClose:    func() { activeInTransport.Add(-1) },
					}, nil
				}
				return &trackedCursorTurnStream{
					TurnStream: newMockTurnStream(
						TurnEvent{Type: "system", SessionID: req.SessionID},
						TurnEvent{Type: "result", Text: "turn-2-ok"},
					),
					onClose: func() { activeInTransport.Add(-1) },
				}, nil
			},
		}
		drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
		defer func() { _ = drv.Close() }()

		cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-cur-ord", "member:cur-ord"}})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "turn 1"}); err != nil {
			t.Fatalf("Send(1): %v", err)
		}
		<-turn1Live

		turn2Done := make(chan error, 1)
		go func() {
			turn2Done <- drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "turn 2"})
		}()
		time.Sleep(20 * time.Millisecond)

		if err := drv.CancelCascadeInvocation(ctx, cid, false); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		if err := <-turn2Done; err != nil {
			t.Fatalf("Send(2): %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
			t.Fatalf("Wait(2): %v", err)
		}
		if maxConcurrent.Load() != 1 || activeInTransport.Load() != 0 {
			t.Fatalf("concurrent StartTurn overlap or unclosed stream: max=%d active=%d", maxConcurrent.Load(), activeInTransport.Load())
		}

		raw, _, errs := bridge.snapshot()
		if len(errs) != 0 {
			t.Fatalf("adapter errs: %v", errs)
		}
		turn1CancelIdx, turn2StartIdx := -1, -1
		for i, ev := range raw {
			if ev.TurnID == "turn-1" && ev.Kind == harness.TurnEventCanceled {
				turn1CancelIdx = i
			}
			if ev.TurnID == "turn-2" && ev.Kind == harness.TurnEventTurnStart {
				turn2StartIdx = i
			}
		}
		if turn1CancelIdx < 0 || turn2StartIdx < 0 || turn1CancelIdx >= turn2StartIdx {
			t.Fatalf("out-of-order cancel vs queued turn-2: turn1Cancel=%d turn2Start=%d raw=%+v", turn1CancelIdx, turn2StartIdx, raw)
		}
	})
}

type trackedCursorTurnStream struct {
	TurnStream
	closeOnce sync.Once
	onClose   func()
}

func (s *trackedCursorTurnStream) Close() error {
	var err error
	s.closeOnce.Do(func() {
		err = s.TurnStream.Close()
		if s.onClose != nil {
			s.onClose()
		}
	})
	return err
}
