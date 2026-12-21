package opencode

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

type ocAdapterBridge struct {
	mu       sync.Mutex
	raw      []harness.DriverTurnEvent
	adapted  []contract.TurnEvent
	adapters map[string]*cogito.OpenCodeAdapter
	obs      *cogito.Observer
	drv      *Driver
	reenter  bool
	reenterN atomic.Int64
	errs     []error
	notifyCh chan struct{}
}

func newOCAdapterBridge(t *testing.T, reenter bool) *ocAdapterBridge {
	t.Helper()
	return &ocAdapterBridge{
		adapters: make(map[string]*cogito.OpenCodeAdapter),
		obs:      cogito.NewObserver(cogito.ObserverConfig{}),
		reenter:  reenter,
		notifyCh: make(chan struct{}, 64),
	}
}

func ocDriverNativeEventID(swarmID, memberName, convID, turnID, kind, callOrItemID string) string {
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
	base := fmt.Sprintf("driver:opencode:%s:%s:%s:%s:%s", swarmID, memberName, convID, turnID, kind)
	if callOrItemID != "" {
		return base + ":" + callOrItemID
	}
	return base
}

func toOCRawEvent(ev harness.DriverTurnEvent) cogito.OpenCodeRawEvent {
	swarmID := firstNonEmpty(ev.SwarmID, "swm-default")
	member := firstNonEmpty(ev.MemberName, "worker-default")
	return cogito.OpenCodeRawEvent{
		RawMetadata: cogito.RawMetadata{
			NativeEventID:   ocDriverNativeEventID(swarmID, member, ev.ConversationID, ev.TurnID, ev.Kind, ev.CallOrItemID),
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
		WorkerBearer:       ev.WorkerBearer,
	}
}

func (b *ocAdapterBridge) sink(ev harness.DriverTurnEvent) {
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
		ad = cogito.NewOpenCodeAdapter(cogito.StreamIdentity{
			Runtime:            contract.RuntimeOpenCode,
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
	res, err := ad.AdaptAndObserve(context.Background(), b.obs, toOCRawEvent(ev))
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

func (b *ocAdapterBridge) waitForCount(t *testing.T, want int, timeout time.Duration) {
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
			t.Fatalf("timed out waiting for %d opencode events, got %d (%+v)", want, len(got), got)
		}
	}
}

func (b *ocAdapterBridge) snapshot() ([]harness.DriverTurnEvent, []contract.TurnEvent, []error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]harness.DriverTurnEvent(nil), b.raw...),
		append([]contract.TurnEvent(nil), b.adapted...),
		append([]error(nil), b.errs...)
}

// fakeOCACPConn implements ACPConn entirely in memory (no subprocesses).
type fakeOCACPConn struct {
	inCh         chan []byte
	outCh        chan []byte
	closedCh     chan struct{}
	once         sync.Once
	mu           sync.Mutex
	serverRespCh   chan map[string]any
	customSetCalls bool
	handler        func(id json.RawMessage, method string, params map[string]any)
}

func newFakeOCACPConn() *fakeOCACPConn {
	f := &fakeOCACPConn{
		inCh:         make(chan []byte, 64),
		outCh:        make(chan []byte, 64),
		closedCh:     make(chan struct{}),
		serverRespCh: make(chan map[string]any, 16),
	}
	go f.loop()
	return f
}

func (f *fakeOCACPConn) Send(ctx context.Context, payload []byte) error {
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

func (f *fakeOCACPConn) Receive(ctx context.Context) ([]byte, error) {
	select {
	case msg := <-f.outCh:
		return msg, nil
	case <-f.closedCh:
		return nil, io.EOF
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (f *fakeOCACPConn) Close() error {
	f.once.Do(func() { close(f.closedCh) })
	return nil
}

func (f *fakeOCACPConn) push(v any) {
	b, _ := json.Marshal(v)
	select {
	case f.outCh <- b:
	case <-f.closedCh:
	}
}

func (f *fakeOCACPConn) respondResult(id json.RawMessage, result any) {
	f.push(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
}

func (f *fakeOCACPConn) respondError(id json.RawMessage, code int, msg string) {
	f.push(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": code, "message": msg}})
}

func (f *fakeOCACPConn) notify(method string, params any) {
	f.push(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
}

func (f *fakeOCACPConn) serverReq(id any, method string, params any) {
	f.push(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
}

func (f *fakeOCACPConn) loop() {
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

func TestOpenCodeTurnObserver_CLIStepFinishEOFAndWorkerBearer(t *testing.T) {
	ctx := context.Background()
	bridge := newOCAdapterBridge(t, true)

	// Real `opencode run --format json` NDJSON stream: multi-step tool loop ending
	// in `step_finish{reason:"stop"}` + clean io.EOF (no separate "result" line!).
	cleanLines := []string{
		`{"type":"step_start","sessionID":"ses_real_1","part":{"id":"prt_s1","type":"step-start"}}`,
		`{"type":"reasoning","sessionID":"ses_real_1","part":{"id":"prt_r1","text":"private thoughts"}}`,
		`{"type":"tool_use","sessionID":"ses_real_1","part":{"id":"prt_t1","callID":"call_ok","tool":"bash","state":{"status":"completed","output":"ok"}}}`,
		`{"type":"tool_use","sessionID":"ses_real_1","part":{"id":"prt_t2","callID":"call_fail","tool":"bash","state":{"status":"error","error":"permission denied on /home/user/secret"}}}`,
		`{"type":"step_finish","sessionID":"ses_real_1","part":{"id":"prt_f1","reason":"tool-calls","tokens":{"input":40,"output":10}}}`,
		`{"type":"step_start","sessionID":"ses_real_1","part":{"id":"prt_s2","type":"step-start"}}`,
		`{"type":"text","sessionID":"ses_real_1","part":{"id":"prt_txt","text":"finished cleanly"}}`,
		`{"type":"step_finish","sessionID":"ses_real_1","part":{"id":"prt_f2","reason":"stop","tokens":{"input":20,"output":15}}}`,
	}
	cleanEvents := make([]TurnEvent, 0, len(cleanLines))
	for _, line := range cleanLines {
		ev, ok := parseOpenCodeStreamLine([]byte(line))
		if !ok {
			t.Fatalf("parseOpenCodeStreamLine failed for %s", line)
		}
		cleanEvents = append(cleanEvents, ev)
	}

	var turnNum atomic.Int32
	tr := &mockTransport{
		turnHandler: func(req TurnRequest) (TurnStream, error) {
			if turnNum.Add(1) == 1 {
				return newMockTurnStream(cleanEvents...), nil
			}
			// Turn 2: abrupt mid-turn EOF without step_finish{reason:"stop"} or result!
			return newMockTurnStream(
				TurnEvent{Type: "system", SessionID: "ses_real_1"},
				TurnEvent{Type: "assistant", SessionID: "ses_real_1", Text: "partial", IsDelta: true},
			), nil
		},
	}

	hd, err := Open(ctx, harness.Config{
		DataDir:           t.TempDir(),
		MCPURL:            "http://127.0.0.1:0/mcp",
		ExecTokenResolver: func(string) string { return "oc-worker-bearer-tok" },
		TurnObserver:      bridge.sink,
		Options:           map[string]any{"transport": tr},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	drv := hd.(*Driver)
	bridge.drv = drv
	defer func() { _ = drv.Close() }()

	cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-oc-cli", "member:oc-w1"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}
	// Turn 1: clean step_finish(stop) -> io.EOF => PhasePostTurn.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "run cli"}); err != nil {
		t.Fatalf("SendUserCascadeMessage(1): %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(1): %v", err)
	}
	// Turn 2: abrupt mid-turn EOF => UnexpectedEOF=true => PhaseInterrupted.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "crash mid-turn"}); err != nil {
		t.Fatalf("SendUserCascadeMessage(2): %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(2): %v", err)
	}

	raw, adapted, errs := bridge.snapshot()
	if len(errs) != 0 {
		t.Fatalf("adapter/observer errors: %v", errs)
	}
	if bridge.reenterN.Load() == 0 {
		t.Fatalf("expected off-lock re-entry calls inside sink")
	}

	// Turn 1: turn_start, system(init, deduped across 2 step_starts), failed tool_call, eof(UnexpectedEOF=false)
	// Turn 2: turn_start, system(init), eof(UnexpectedEOF=true)
	wantKinds := []string{
		harness.TurnEventTurnStart,
		harness.TurnEventSystem,
		harness.TurnEventToolCall,
		harness.TurnEventEOF,
		harness.TurnEventTurnStart,
		harness.TurnEventSystem,
		harness.TurnEventEOF,
	}
	if len(raw) != len(wantKinds) {
		t.Fatalf("raw = %d (%+v), want %v", len(raw), raw, wantKinds)
	}
	for i, wk := range wantKinds {
		ev := raw[i]
		if ev.Kind != wk || ev.Host != hostOpenCode || ev.ConversationID != cid || ev.SwarmID != "swm-oc-cli" || ev.MemberName != "oc-w1" || !ev.WorkerBearer {
			t.Fatalf("raw[%d] = %+v, want kind=%q canonicalID=%q WorkerBearer=true", i, ev, wk, cid)
		}
	}
	if raw[2].CallOrItemID != "call_fail" || !raw[2].IsError || raw[2].Signal != "permission_denied" {
		t.Fatalf("failed tool_call = %+v", raw[2])
	}
	if raw[3].UnexpectedEOF {
		t.Fatalf("turn 1 clean step_finish(stop) EOF must have UnexpectedEOF=false: %+v", raw[3])
	}
	if !raw[6].UnexpectedEOF || raw[6].ErrorClass != "unexpected_eof" {
		t.Fatalf("turn 2 abrupt EOF must have UnexpectedEOF=true: %+v", raw[6])
	}

	wantPhases := []contract.TurnPhase{
		contract.PhasePreTurn,
		contract.PhaseStartup,
		contract.PhaseFailed,
		contract.PhasePostTurn,
		contract.PhasePreTurn,
		contract.PhaseStartup,
		contract.PhaseInterrupted,
	}
	for i, wp := range wantPhases {
		if adapted[i].Phase != wp || adapted[i].MissingHook {
			t.Fatalf("adapted[%d] = (phase=%q missingHook=%v), want (%q, false)", i, adapted[i].Phase, adapted[i].MissingHook, wp)
		}
	}

	// Bearer-bypass hook mode honestly reports MissingHook=true + CoverageGap.
	bypassAdapter := cogito.NewOpenCodeAdapter(cogito.StreamIdentity{
		Runtime:            contract.RuntimeOpenCode,
		Source:             contract.SourceHook,
		Mode:               cogito.ModeSpawnedWorkerBearerBypass,
		SessionIncarnation: cid,
		SwarmID:            "swm-oc-cli",
		RootSwarmID:        "swm-oc-cli",
		MemberName:         "oc-w1",
		MemberRole:         contract.RoleWorker,
	}, nil)
	bypassRes, err := bypassAdapter.Normalize(toOCRawEvent(raw[0]))
	if err != nil || !bypassRes.Emitted || !bypassRes.Event.MissingHook || bypassRes.Event.CoverageGapReason != contract.ReasonCoverageGap {
		t.Fatalf("bearer-bypass result = (%+v, %v), want MissingHook=true", bypassRes, err)
	}

	// ForkCascade must use child's own member tag.
	forkID, err := drv.ForkCascade(ctx, lsclient.StartCascadeParams{
		ForkFromID: cid,
		Tags:       []string{"nexum-swarm:swm-oc-cli", "member:oc-w2"},
	})
	if err != nil {
		t.Fatalf("ForkCascade: %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: forkID, Prompt: "fork"}); err != nil {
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
			if ev.MemberName != "oc-w2" {
				t.Fatalf("fork child memberName = %q, want oc-w2", ev.MemberName)
			}
		}
	}
	if !foundChild {
		t.Fatalf("expected events for forked session %q", forkID)
	}
}

func TestOpenCodeTurnObserver_ACPPathPermissionsCancelStopReasonAndEOF(t *testing.T) {
	ctx := context.Background()

	t.Run("acp_permission_failed_tool_cancel_stopReason_and_429", func(t *testing.T) {
		conn := newFakeOCACPConn()
		defer func() { _ = conn.Close() }()

		var promptSeq atomic.Int32
		var permPromptIDMu sync.Mutex
		var permPromptID json.RawMessage

		conn.handler = func(id json.RawMessage, method string, params map[string]any) {
			switch method {
			case "session/new":
				conn.respondResult(id, map[string]any{"sessionId": "acp-oc-1"})
			case "session/prompt":
				sid := strVal(params["sessionId"])
				switch promptSeq.Add(1) {
				case 1:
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
						"update":    map[string]any{"sessionUpdate": "tool_call", "toolCallId": "oc-tc-ok", "status": "completed"},
					})
					conn.notify("session/update", map[string]any{
						"sessionId": sid,
						"update":    map[string]any{"sessionUpdate": "tool_call_update", "toolCallId": "oc-tc-fail", "status": "failed", "error": "oom signal 9"},
					})
					permPromptIDMu.Lock()
					permPromptID = append(json.RawMessage(nil), id...)
					permPromptIDMu.Unlock()
					conn.serverReq("oc-perm-1", "session/request_permission", map[string]any{
						"sessionId": sid,
						"toolCall":  map[string]any{"toolCallId": "oc-perm-tc-1", "title": "run test"},
					})
				case 2:
					conn.respondResult(id, map[string]any{"stopReason": "cancelled"})
				case 3:
					conn.respondError(id, -32029, "too many requests")
				}
			}
		}

		bridge := newOCAdapterBridge(t, true)
		acpTr := NewACPTransport(conn, ACPConfig{ShutdownGrace: 100 * time.Millisecond})
		drv := New(acpTr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
		bridge.drv = drv
		defer func() { _ = drv.Close() }()

		if err := acpTr.Initialize(ctx); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
			Tags: []string{"nexum-swarm:swm-oc-acp", "member:oc-acp"},
		})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}

		// Turn 1: failed tool + permission wait + end_turn result.
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "t1"}); err != nil {
			t.Fatalf("Send(1): %v", err)
		}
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
			t.Fatalf("Wait(1): %v", err)
		}

		// Turn 2: ACP stopReason=cancelled.
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "t2"}); err != nil {
			t.Fatalf("Send(2): %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
			t.Fatalf("Wait(2): %v", err)
		}

		// Turn 3: ACP 429 error.
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "t3"}); err != nil {
			t.Fatalf("Send(3): %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
			t.Fatalf("Wait(3): %v", err)
		}

		raw, adapted, errs := bridge.snapshot()
		if len(errs) != 0 || len(raw) != 8 || len(adapted) != 8 {
			t.Fatalf("ACP events = raw:%d adapted:%d errs:%v (%+v)", len(raw), len(adapted), errs, raw)
		}
		if raw[0].Kind != harness.TurnEventTurnStart || raw[3].Kind != harness.TurnEventResult {
			t.Fatalf("turn 1 boundary mismatch: %+v", raw[:4])
		}
		var sawPerm, sawToolErr bool
		for _, ev := range raw[1:3] {
			if ev.Kind == harness.TurnEventRequestPermission && ev.Signal == "approval_required" {
				sawPerm = true
			}
			if ev.Kind == harness.TurnEventToolCall && ev.IsError && ev.CallOrItemID == "oc-tc-fail" && ev.Signal == "oom" {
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
		conn1 := newFakeOCACPConn()
		conn1.handler = func(id json.RawMessage, method string, params map[string]any) {
			if method == "session/new" {
				conn1.respondResult(id, map[string]any{"sessionId": "acp-oc-eof"})
			}
		}
		b1 := newOCAdapterBridge(t, false)
		acp1 := NewACPTransport(conn1, ACPConfig{ShutdownGrace: 100 * time.Millisecond})
		d1 := New(acp1, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(b1.sink))
		defer func() { _ = d1.Close() }()
		if err := acp1.Initialize(ctx); err != nil {
			t.Fatalf("Initialize(1): %v", err)
		}
		cid1, err := d1.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-eof", "member:oc-eof"}})
		if err != nil {
			t.Fatalf("StartCascade(1): %v", err)
		}
		if err := d1.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid1, Prompt: "crash"}); err != nil {
			t.Fatalf("Send(1): %v", err)
		}
		_ = conn1.Close()
		if _, err := d1.WaitForConversationFullyIdle(ctx, cid1, false); err != nil {
			t.Fatalf("Wait(1): %v", err)
		}
		raw1, adapted1, errs1 := b1.snapshot()
		if len(errs1) != 0 || len(raw1) != 2 || raw1[1].Kind != harness.TurnEventEOF || !raw1[1].UnexpectedEOF || raw1[1].ErrorClass != "transport_eof" || adapted1[1].Phase != contract.PhaseInterrupted {
			t.Fatalf("unexpected ACP EOF = raw:%+v adapted:%+v errs:%v", raw1, adapted1, errs1)
		}

		conn2 := newFakeOCACPConn()
		defer func() { _ = conn2.Close() }()
		conn2.handler = func(id json.RawMessage, method string, params map[string]any) {
			if method == "session/new" {
				conn2.respondResult(id, map[string]any{"sessionId": "acp-oc-close"})
			}
		}
		b2 := newOCAdapterBridge(t, false)
		acp2 := NewACPTransport(conn2, ACPConfig{ShutdownGrace: 100 * time.Millisecond})
		d2 := New(acp2, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(b2.sink))
		if err := acp2.Initialize(ctx); err != nil {
			t.Fatalf("Initialize(2): %v", err)
		}
		cid2, err := d2.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-close", "member:oc-close"}})
		if err != nil {
			t.Fatalf("StartCascade(2): %v", err)
		}
		if err := d2.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid2, Prompt: "close"}); err != nil {
			t.Fatalf("Send(2): %v", err)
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

func TestOpenCodeTurnObserver_ErrorsCancelRaceConcurrentDedupePrivacyAndCoverage(t *testing.T) {
	ctx := context.Background()

	t.Run("cancel_race_and_idle_noop", func(t *testing.T) {
		bridge := newOCAdapterBridge(t, true)
		started := make(chan struct{})
		tr := &mockTransport{
			turnHandler: func(req TurnRequest) (TurnStream, error) {
				ms := &mockTurnStream{
					ch:       make(chan TurnEvent, 4),
					cancelCh: make(chan struct{}),
				}
				ms.ch <- TurnEvent{Type: "system", SessionID: "ses_cancel"}
				close(started)
				return ms, nil
			},
		}
		drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
		bridge.drv = drv

		cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-oc-c", "member:oc-c"}})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		// Idle cancel must emit nothing.
		if err := drv.CancelCascadeInvocation(ctx, cid, false); err != nil {
			t.Fatalf("Cancel(idle): %v", err)
		}
		if rawIdle, _, _ := bridge.snapshot(); len(rawIdle) != 0 {
			t.Fatalf("idle cancel emitted unexpected events: %+v", rawIdle)
		}

		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "work"}); err != nil {
			t.Fatalf("Send: %v", err)
		}
		<-started
		if err := drv.CancelCascadeInvocation(ctx, cid, false); err != nil {
			t.Fatalf("Cancel(active): %v", err)
		}
		if err := drv.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		raw, adapted, errs := bridge.snapshot()
		if len(errs) != 0 || len(raw) < 2 || raw[0].Kind != harness.TurnEventTurnStart || raw[len(raw)-1].Kind != harness.TurnEventCanceled || adapted[len(adapted)-1].Phase != contract.PhaseInterrupted {
			t.Fatalf("cancel race mismatch: raw=%+v adapted=%+v errs=%v", raw, adapted, errs)
		}
	})

	t.Run("concurrent_dedupe_privacy_and_boundaries", func(t *testing.T) {
		sentinels := []string{
			"PRIVATE_OC_PROMPT_99",
			"SECRET_OC_THOUGHT_42",
			"SECRET_OC_STDOUT_77",
			"/home/user/private/oc_secret.pem",
			"Bearer tok_oc_secret_789",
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
						TurnEvent{Type: "system", SessionID: "ses_priv"},
						TurnEvent{Type: "thinking", Text: sentinels[1]},
						TurnEvent{Type: "tool_call", CallID: "ok-1", Status: "completed", Text: sentinels[2]},
						TurnEvent{Type: "tool_call", CallID: "err-1", IsError: true, Text: sentinels[2], ErrorMessage: "failed " + sentinels[3] + " " + sentinels[4]},
						TurnEvent{Type: "result", IsError: true, ErrorMessage: "fatal " + sentinels[4]},
					), nil
				}
				return newMockTurnStream(
					TurnEvent{Type: "system", SessionID: "ses_w"},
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

		if err := drv.HandleAskQuestion(ctx, "oc-none", "", 1, nil); err == nil {
			t.Fatalf("expected HandleAskQuestion error on OpenCode driver")
		}

		privCID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-priv", "member:oc-priv"}})
		if err != nil {
			t.Fatalf("StartCascade(priv): %v", err)
		}
		_ = drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: privCID, Prompt: "PRIVACY_PROBE " + sentinels[0]})
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: privCID, Prompt: "PRIVACY_PROBE " + sentinels[0]}); err != nil {
			t.Fatalf("Send(priv2): %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, privCID, false); err != nil {
			t.Fatalf("Wait(priv2): %v", err)
		}

		type spec struct{ swarm, member string }
		workers := []spec{
			{"swm-oc-A", "w1"}, {"swm-oc-A", "w2"}, {"swm-oc-A", "w3"},
			{"swm-oc-B", "w1"}, {"swm-oc-B", "w2"}, {"swm-oc-B", "w3"},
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
		adapters := make(map[string]*cogito.OpenCodeAdapter)
		normalized := make([]contract.TurnEvent, 0, len(events))
		for _, ev := range events {
			if ev.VerifiedCheckpoint {
				t.Fatalf("unexpected fabricated VerifiedCheckpoint: %+v", ev)
			}
			key := ev.SwarmID + "|" + ev.MemberName + "|" + ev.ConversationID
			ad, ok := adapters[key]
			if !ok {
				ad = cogito.NewOpenCodeAdapter(cogito.StreamIdentity{
					Runtime:            contract.RuntimeOpenCode,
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
			res, err := ad.Normalize(toOCRawEvent(ev))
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

		workerDriver := cogito.HonestCoverageStatus(contract.RuntimeOpenCode, contract.RoleWorker, cogito.ModeDriver)
		if workerDriver.CoverageGap || !workerDriver.SupportsPreTurn || !workerDriver.SupportsPostTurn || !workerDriver.SupportsFailure || !workerDriver.SupportsCancel {
			t.Fatalf("OpenCode ModeDriver coverage = %+v", workerDriver)
		}
		bearerBypass := cogito.HonestCoverageStatus(contract.RuntimeOpenCode, contract.RoleWorker, cogito.ModeSpawnedWorkerBearerBypass)
		if !bearerBypass.CoverageGap {
			t.Fatalf("OpenCode ModeSpawnedWorkerBearerBypass must report CoverageGap=true: %+v", bearerBypass)
		}
		interactiveCoord := cogito.HonestCoverageStatus(contract.RuntimeOpenCode, contract.RoleCoordinator, cogito.ModeHookInteractive)
		if interactiveCoord.CoverageGap || !interactiveCoord.SupportsPreTurn || !interactiveCoord.SupportsPostTurn || !interactiveCoord.SupportsFailure || !interactiveCoord.SupportsCancel {
			t.Fatalf("OpenCode ModeHookInteractive coordinator must report full 4/4 coverage (opencode/plugins/nectere.ts + cmd/nectere-hook/opencode.go): %+v", interactiveCoord)
		}
	})
}

func TestOpenCodeTurnObserver_ReworkCancelOrderingAndStepStop(t *testing.T) {
	ctx := context.Background()

	t.Run("cancel_active_turn_strictly_orders_before_queued_turn2", func(t *testing.T) {
		turn1Live := make(chan struct{})
		var activeInTransport atomic.Int32
		var maxConcurrent atomic.Int32
		var seq atomic.Int32

		bridge := newOCAdapterBridge(t, false)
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
					ms := &mockTurnStream{
						ch:       make(chan TurnEvent, 4),
						cancelCh: make(chan struct{}),
					}
					ms.ch <- TurnEvent{Type: "system", SessionID: "ses_ord_1"}
					close(turn1Live)
					return &trackedOCTurnStream{
						TurnStream: ms,
						onClose:    func() { activeInTransport.Add(-1) },
					}, nil
				}
				return &trackedOCTurnStream{
					TurnStream: newMockTurnStream(
						TurnEvent{Type: "system", SessionID: "ses_ord_1"},
						TurnEvent{Type: "result", Text: "turn-2-ok"},
					),
					onClose: func() { activeInTransport.Add(-1) },
				}, nil
			},
		}
		drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
		defer func() { _ = drv.Close() }()

		cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-oc-ord", "member:oc-ord"}})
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

	t.Run("cancel_during_start_turn_unblocks_and_orders_before_turn2", func(t *testing.T) {
		inStartTurn := make(chan struct{})
		var seq atomic.Int32
		bridge := newOCAdapterBridge(t, false)
		tr := &ctxOCTransport{
			mockTransport: &mockTransport{},
			startFn: func(startCtx context.Context, req TurnRequest) (TurnStream, error) {
				if seq.Add(1) == 1 {
					close(inStartTurn)
					<-startCtx.Done()
					return nil, startCtx.Err()
				}
				return newMockTurnStream(TurnEvent{Type: "result", Text: "turn-2-ok"}), nil
			},
		}
		drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
		defer func() { _ = drv.Close() }()

		cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-oc-st", "member:oc-st"}})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		t1Err := make(chan error, 1)
		go func() {
			t1Err <- drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "blocked start"})
		}()
		<-inStartTurn
		t2Err := make(chan error, 1)
		go func() {
			t2Err <- drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "queued turn 2"})
		}()
		time.Sleep(15 * time.Millisecond)

		if err := drv.CancelCascadeInvocation(ctx, cid, false); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		if err := <-t1Err; !errors.Is(err, context.Canceled) {
			t.Fatalf("expected Turn 1 context.Canceled, got %v", err)
		}
		if err := <-t2Err; err != nil {
			t.Fatalf("Send(2): %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
			t.Fatalf("Wait(2): %v", err)
		}
		raw, _, errs := bridge.snapshot()
		if len(errs) != 0 || len(raw) != 4 {
			t.Fatalf("expected [turn_start(1), canceled(1), turn_start(2), result(2)], got raw=%+v errs=%v", raw, errs)
		}
		if raw[0].TurnID != "turn-1" || raw[1].TurnID != "turn-1" || raw[1].Kind != harness.TurnEventCanceled ||
			raw[2].TurnID != "turn-2" || raw[2].Kind != harness.TurnEventTurnStart || raw[3].TurnID != "turn-2" || raw[3].Kind != harness.TurnEventResult {
			t.Fatalf("unexpected sequence: %+v", raw)
		}
	})

	t.Run("cancel_and_close_during_prep_no_orphan_event_or_leaked_user_msg", func(t *testing.T) {
		for _, closeDriver := range []bool{false, true} {
			inResolver := make(chan struct{})
			releaseResolver := make(chan struct{})
			bridge := newOCAdapterBridge(t, false)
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
					return "tok-prep"
				},
			}), WithTurnObserver(bridge.sink))

			cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-oc-prep", "member:oc-p"}})
			if err != nil {
				t.Fatalf("StartCascade: %v", err)
			}
			sendErr := make(chan error, 1)
			go func() {
				sendErr <- drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "should-not-leak"})
			}()
			<-inResolver
			if closeDriver {
				_ = drv.Close()
			} else {
				if err := drv.CancelCascadeInvocation(ctx, cid, false); err != nil {
					close(releaseResolver)
					t.Fatalf("Cancel: %v", err)
				}
			}
			close(releaseResolver)
			err = <-sendErr
			if closeDriver && !errors.Is(err, ErrClosed) {
				t.Fatalf("expected ErrClosed, got %v", err)
			}
			if !closeDriver && !errors.Is(err, context.Canceled) {
				t.Fatalf("expected context.Canceled, got %v", err)
			}
			if !closeDriver {
				trOut, gErr := drv.GetTranscript(ctx, cid)
				if gErr != nil || len(trOut.Items) != 0 {
					t.Fatalf("pre-pre_turn cancel leaked transcript items: %+v err=%v", trOut, gErr)
				}
				_ = drv.Close()
			}
			raw, _, errs := bridge.snapshot()
			if len(errs) != 0 || len(raw) != 0 {
				t.Fatalf("closeDriver=%v leaked pre-pre_turn events: raw=%+v errs=%v", closeDriver, raw, errs)
			}
		}
	})

	t.Run("stale_sawCleanStepStop_resets_on_next_step_start_and_activity", func(t *testing.T) {
		lines := []string{
			`{"type":"step_start","sessionID":"ses_stale_1"}`,
			`{"type":"text","sessionID":"ses_stale_1","part":{"text":"step 1 reply"}}`,
			`{"type":"step_finish","sessionID":"ses_stale_1","part":{"reason":"stop"}}`,
			// Second step begins and crashes before emitting step_finish: must be UnexpectedEOF=true!
			`{"type":"step_start","sessionID":"ses_stale_1"}`,
			`{"type":"text","sessionID":"ses_stale_1","part":{"text":"step 2 truncated"}}`,
		}
		var parsed []TurnEvent
		for _, line := range lines {
			ev, ok := parseOpenCodeStreamLine([]byte(line))
			if ok {
				parsed = append(parsed, ev)
			}
		}
		bridge := newOCAdapterBridge(t, false)
		tr := &mockTransport{
			turnHandler: func(req TurnRequest) (TurnStream, error) {
				return newMockTurnStream(parsed...), nil
			},
		}
		drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
		defer func() { _ = drv.Close() }()

		cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-oc-stale", "member:oc-stale"}})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "multi-step crash"}); err != nil {
			t.Fatalf("Send: %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
			t.Fatalf("Wait: %v", err)
		}
		raw, adapted, errs := bridge.snapshot()
		if len(errs) != 0 || len(raw) != 3 {
			t.Fatalf("raw=%+v errs=%v", raw, errs)
		}
		if raw[2].Kind != harness.TurnEventEOF || !raw[2].UnexpectedEOF || adapted[2].Phase != contract.PhaseInterrupted {
			t.Fatalf("stale sawCleanStepStop misclassified abrupt step-2 EOF: raw=%+v adapted=%+v", raw[2], adapted[2])
		}
	})

	t.Run("start_turn_failure_records_last_error_and_idle_acp_permission_ignored", func(t *testing.T) {
		conn := newFakeOCACPConn()
		conn.customSetCalls = true
		defer func() { _ = conn.Close() }()
		conn.handler = func(id json.RawMessage, method string, params map[string]any) {
			switch method {
			case "session/new":
				conn.respondResult(id, map[string]any{"sessionId": "acp-oc-guard"})
			case "session/set_model":
				conn.respondError(id, -32029, "429 set_model rate limit")
			}
		}
		bridge := newOCAdapterBridge(t, false)
		acpTr := NewACPTransport(conn, ACPConfig{ShutdownGrace: 100 * time.Millisecond})
		drv := New(acpTr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
		defer func() { _ = drv.Close() }()
		if err := acpTr.Initialize(ctx); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-oc-g", "member:oc-g"}})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}

		// Idle ACP permission must be cancelled with zero emitted events.
		conn.serverReq("oc-idle-perm", "session/request_permission", map[string]any{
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
			t.Fatalf("idle permission emitted unexpected event: %+v", raw)
		}

		// StartTurn failure must record LastError.
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
			CascadeID: cid,
			PlanModel: "openai/gpt-5.4",
			Prompt:    "rl",
		}); !lsclient.IsRateLimitErr(err) {
			t.Fatalf("expected RateLimitError, got %v", err)
		}
		snap, err := drv.GetCascadeTrajectory(ctx, cid)
		if err != nil || snap.LastError == "" || snap.Status != "CASCADE_RUN_STATUS_IDLE" {
			t.Fatalf("expected recorded LastError and IDLE status, got %+v err=%v", snap, err)
		}
	})
}

type ctxOCTransport struct {
	*mockTransport
	startFn func(ctx context.Context, req TurnRequest) (TurnStream, error)
}

func (c *ctxOCTransport) StartTurn(ctx context.Context, req TurnRequest) (TurnStream, error) {
	return c.startFn(ctx, req)
}

type trackedOCTurnStream struct {
	TurnStream
	closeOnce sync.Once
	onClose   func()
}

func (s *trackedOCTurnStream) Close() error {
	var err error
	s.closeOnce.Do(func() {
		err = s.TurnStream.Close()
		if s.onClose != nil {
			s.onClose()
		}
	})
	return err
}
