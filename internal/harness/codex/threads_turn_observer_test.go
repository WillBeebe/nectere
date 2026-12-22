package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// codexAdapterBridge mirrors internal/swarm/turnloop_events.go conversion from
// harness.DriverTurnEvent -> cogito.CodexRawEvent -> cogito.CodexAdapter ->
// cogito.Observer, proving real end-to-end adapter and privacy conformance.
type codexAdapterBridge struct {
	mu       sync.Mutex
	raw      []harness.DriverTurnEvent
	adapted  []contract.TurnEvent
	adapters map[string]*cogito.CodexAdapter
	obs      *cogito.Observer
	drv      *Driver
	reenter  bool
	reenterN atomic.Int64
	errs     []error
	notifyCh chan struct{}
}

func newCodexAdapterBridge(t *testing.T, reenter bool) *codexAdapterBridge {
	t.Helper()
	return &codexAdapterBridge{
		adapters: make(map[string]*cogito.CodexAdapter),
		obs:      cogito.NewObserver(cogito.ObserverConfig{}),
		reenter:  reenter,
		notifyCh: make(chan struct{}, 64),
	}
}

func codexDriverNativeEventID(swarmID, memberName, convID, turnID, kind, callOrItemID string) string {
	swarmID = strings.TrimSpace(swarmID)
	memberName = strings.TrimSpace(memberName)
	convID = strings.TrimSpace(convID)
	turnID = strings.TrimSpace(turnID)
	kind = strings.ToLower(strings.TrimSpace(kind))
	callOrItemID = strings.TrimSpace(callOrItemID)
	if swarmID == "" || memberName == "" || kind == "" {
		return ""
	}
	if turnID == "" && callOrItemID == "" && kind != "thread/started" && kind != "session/started" && kind != "session_start" {
		return ""
	}
	base := fmt.Sprintf("driver:codex:%s:%s:%s:%s:%s", swarmID, memberName, convID, turnID, kind)
	if callOrItemID != "" {
		return base + ":" + callOrItemID
	}
	return base
}

func toCodexRawEvent(ev harness.DriverTurnEvent) cogito.CodexRawEvent {
	swarmID := firstNonEmpty(ev.SwarmID, "swm-default")
	member := firstNonEmpty(ev.MemberName, "worker-default")
	return cogito.CodexRawEvent{
		RawMetadata: cogito.RawMetadata{
			NativeEventID:   codexDriverNativeEventID(swarmID, member, ev.ConversationID, ev.TurnID, ev.Kind, ev.CallOrItemID),
			LogicalTurnID:   ev.TurnID,
			ObservedAtUTC:   ev.ObservedAtUTC,
			Signal:          ev.Signal,
			RawErrorMessage: ev.ErrorClass,
		},
		Method:             ev.Kind,
		TurnStatus:         ev.TurnStatus,
		IsError:            ev.IsError,
		UnexpectedEOF:      ev.UnexpectedEOF,
		VerifiedCheckpoint: ev.VerifiedCheckpoint,
	}
}

func (b *codexAdapterBridge) sink(ev harness.DriverTurnEvent) {
	// Prove off-lock callback safety by re-entering read-only driver state.
	if b.reenter && b.drv != nil && !b.drv.closed.Load() {
		_, _ = b.drv.GetAllCascadeTrajectories(context.Background())
		b.reenterN.Add(1)
	}

	b.mu.Lock()
	b.raw = append(b.raw, ev)
	swarmID := firstNonEmpty(ev.SwarmID, "swm-default")
	member := firstNonEmpty(ev.MemberName, "worker-default")
	key := swarmID + "|" + member + "|" + ev.ConversationID
	ad, ok := b.adapters[key]
	if !ok {
		ad = cogito.NewCodexAdapter(cogito.StreamIdentity{
			Runtime:            contract.RuntimeCodex,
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
	res, err := ad.AdaptAndObserve(context.Background(), b.obs, toCodexRawEvent(ev))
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

func (b *codexAdapterBridge) waitForCount(t *testing.T, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		b.mu.Lock()
		n := len(b.raw)
		b.mu.Unlock()
		if n >= want {
			return
		}
		select {
		case <-b.notifyCh:
		case <-deadline.C:
			b.mu.Lock()
			got := append([]harness.DriverTurnEvent(nil), b.raw...)
			b.mu.Unlock()
			t.Fatalf("timed out waiting for %d events, got %d (%+v)", want, len(got), got)
		}
	}
}

func (b *codexAdapterBridge) snapshot() ([]harness.DriverTurnEvent, []contract.TurnEvent, []error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	raw := append([]harness.DriverTurnEvent(nil), b.raw...)
	adapted := append([]contract.TurnEvent(nil), b.adapted...)
	errs := append([]error(nil), b.errs...)
	return raw, adapted, errs
}

func setCodexMockHandler(srv *mockAppServer, fn func(id json.RawMessage, method string, params map[string]any) bool) {
	srv.handler = func(id json.RawMessage, method string, params map[string]any) {
		if method == "initialize" {
			srv.respondResult(id, map[string]any{"userAgent": "codex-mock/1.0"})
			return
		}
		if fn != nil && fn(id, method, params) {
			return
		}
		if len(id) > 0 {
			srv.respondError(id, -32601, "method not found: "+method)
		}
	}
}

func TestCodexTurnObserver_SpawnedWorkerLifecycleDedupeAndNoiseSuppression(t *testing.T) {
	ctx := context.Background()
	srv := newMockAppServer(t)
	defer func() { _ = srv.Close() }()

	var turnCounter atomic.Int32
	setCodexMockHandler(srv, func(id json.RawMessage, method string, params map[string]any) bool {
		switch method {
		case "thread/start":
			srv.respondResult(id, map[string]any{
				"thread": map[string]any{"id": "thr-worker-1", "name": "worker-1"},
			})
			// Trailing thread/started notification must dedupe against StartCascade.
			srv.notify("thread/started", map[string]any{
				"thread": map[string]any{"id": "thr-worker-1", "name": "worker-1"},
			})
			return true
		case "thread/fork":
			srv.respondResult(id, map[string]any{
				"thread": map[string]any{"id": "thr-worker-2", "name": "worker-2"},
			})
			return true
		case "turn/start":
			tid := strVal(params["threadId"])
			n := turnCounter.Add(1)
			turnID := fmt.Sprintf("turn-%d", n)
			if n == 1 {
				// Order 1: turn/start RPC returns BEFORE turn/started notification.
				srv.respondResult(id, map[string]any{"turn": map[string]any{"id": turnID}})
				srv.notify("turn/started", map[string]any{"threadId": tid, "turn": map[string]any{"id": turnID}})
			} else {
				// Order 2: turn/started notification arrives BEFORE turn/start RPC returns.
				srv.notify("turn/started", map[string]any{"threadId": tid, "turn": map[string]any{"id": turnID}})
				srv.respondResult(id, map[string]any{"turn": map[string]any{"id": turnID}})
			}
			// Non-boundary chatter & noise (all must be suppressed).
			srv.notify("item/started", map[string]any{
				"threadId": tid, "turnId": turnID,
				"item": map[string]any{"id": "cmd-ok", "type": "commandExecution", "command": "go version"},
			})
			srv.notify("item/agentMessage/delta", map[string]any{"threadId": tid, "itemId": "msg-1", "delta": "thinking..."})
			srv.notify("item/plan/delta", map[string]any{"threadId": tid, "itemId": "plan-1", "delta": "step 1"})
			srv.notify("item/commandExecution/outputDelta", map[string]any{"threadId": tid, "itemId": "cmd-ok", "delta": "go1.24"})
			srv.notify("thread/tokenUsage/updated", map[string]any{
				"threadId": tid, "turnId": turnID,
				"tokenUsage": map[string]any{"total": map[string]any{"inputTokens": 100, "outputTokens": 40}},
			})
			// Non-error item/completed must NOT emit or fabricate VerifiedCheckpoint.
			srv.notify("item/completed", map[string]any{
				"threadId": tid, "turnId": turnID,
				"item": map[string]any{"id": "cmd-ok", "type": "commandExecution", "status": "completed", "exitCode": 0},
			})
			// Failed item/completed MUST emit PhaseFailed.
			if n == 1 {
				srv.notify("item/completed", map[string]any{
					"threadId": tid, "turnId": turnID,
					"item": map[string]any{
						"id": "cmd-fail-1", "type": "commandExecution",
						"status": "completed", "exitCode": 2,
						"aggregatedOutput": "permission denied on /home/user/secret",
					},
				})
			}
			srv.notify("turn/completed", map[string]any{
				"threadId": tid,
				"turn":     map[string]any{"id": turnID, "status": "completed"},
			})
			return true
		default:
			return false
		}
	})

	bridge := newCodexAdapterBridge(t, true)
	drv := New(srv, WithTurnObserver(bridge.sink))
	bridge.drv = drv
	defer func() { _ = drv.Close() }()

	if err := drv.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-codex-1", "member:codex-w1"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}
	// Turn 1 (RPC before notification) + Turn 2 (notification before RPC).
	for i := 0; i < 2; i++ {
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "work"}); err != nil {
			t.Fatalf("SendUserCascadeMessage(%d): %v", i, err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, convID, false); err != nil {
			t.Fatalf("WaitForConversationFullyIdle(%d): %v", i, err)
		}
	}

	raw, adapted, errs := bridge.snapshot()
	if len(errs) != 0 {
		t.Fatalf("adapter/observer errors: %v", errs)
	}
	if bridge.reenterN.Load() == 0 {
		t.Fatalf("expected off-lock re-entry calls inside sink")
	}

	// Expected exact sequence:
	// [0] thread/started
	// [1] turn/started (turn-1)
	// [2] item/completed (cmd-fail-1, IsError=true)
	// [3] turn/completed (turn-1, completed)
	// [4] turn/started (turn-2)
	// [5] turn/completed (turn-2, completed)
	wantKinds := []string{
		harness.TurnEventThreadStarted,
		harness.TurnEventTurnStarted,
		harness.TurnEventItemCompleted,
		harness.TurnEventTurnCompleted,
		harness.TurnEventTurnStarted,
		harness.TurnEventTurnCompleted,
	}
	if len(raw) != len(wantKinds) {
		t.Fatalf("raw events = %d (%+v), want %d (%v)", len(raw), raw, len(wantKinds), wantKinds)
	}
	for i, wk := range wantKinds {
		if raw[i].Kind != wk {
			t.Fatalf("raw[%d].Kind = %q, want %q", i, raw[i].Kind, wk)
		}
		if raw[i].Host != harness.HostCodex || raw[i].ConversationID != convID || raw[i].SwarmID != "swm-codex-1" || raw[i].MemberName != "codex-w1" {
			t.Fatalf("raw[%d] attribution = %+v", i, raw[i])
		}
	}
	if !raw[2].IsError || raw[2].CallOrItemID != "cmd-fail-1" || raw[2].ErrorClass != "item_error" {
		t.Fatalf("failed item/completed = %+v", raw[2])
	}

	wantPhases := []contract.TurnPhase{
		contract.PhaseStartup,
		contract.PhasePreTurn,
		contract.PhaseFailed,
		contract.PhasePostTurn,
		contract.PhasePreTurn,
		contract.PhasePostTurn,
	}
	if len(adapted) != len(wantPhases) {
		t.Fatalf("adapted = %d, want %d", len(adapted), len(wantPhases))
	}
	for i, wp := range wantPhases {
		if adapted[i].Phase != wp {
			t.Fatalf("adapted[%d].Phase = %q, want %q", i, adapted[i].Phase, wp)
		}
		if adapted[i].MissingHook {
			t.Fatalf("adapted[%d].MissingHook = true under ModeDriver", i)
		}
	}

	// Forked child thread must use its own member tag.
	forkID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		ForkFromID: convID,
		Tags:       []string{"nexum-swarm:swm-codex-1", "member:codex-w2"},
	})
	if err != nil {
		t.Fatalf("StartCascade(fork): %v", err)
	}
	rawAfter, _, _ := bridge.snapshot()
	last := rawAfter[len(rawAfter)-1]
	if last.ConversationID != forkID || last.Kind != harness.TurnEventThreadStarted || last.MemberName != "codex-w2" {
		t.Fatalf("forked startup event = %+v", last)
	}
}

func TestCodexTurnObserver_ErrorsRetriesStatusAndTransportEOF(t *testing.T) {
	ctx := context.Background()

	t.Run("rpc_errors_retry_willRetry_and_status", func(t *testing.T) {
		srv := newMockAppServer(t)
		defer func() { _ = srv.Close() }()

		var turnAttempt atomic.Int32
		setCodexMockHandler(srv, func(id json.RawMessage, method string, params map[string]any) bool {
			switch method {
			case "thread/start":
				srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-err"}})
				return true
			case "turn/start":
				n := turnAttempt.Add(1)
				switch n {
				case 1:
					srv.respondError(id, -32000, "internal error at /home/user/secret/state.db")
				case 2:
					srv.respondError(id, 429, "rate limit exceeded (429)")
				case 3:
					// Transient error with willRetry=true must NOT mark terminal or emit PhaseFailed.
					srv.respondResult(id, map[string]any{"turn": map[string]any{"id": "turn-retry-ok"}})
					srv.notify("error", map[string]any{
						"threadId": "thr-err", "turnId": "turn-retry-ok",
						"willRetry": true,
						"error":     map[string]any{"message": "transient overload retrying"},
					})
					srv.notify("turn/completed", map[string]any{
						"threadId": "thr-err",
						"turn":     map[string]any{"id": "turn-retry-ok", "status": "completed"},
					})
				case 4:
					// Terminal error with willRetry=false suppresses any trailing turn/completed.
					srv.respondResult(id, map[string]any{"turn": map[string]any{"id": "turn-fatal"}})
					srv.notify("error", map[string]any{
						"threadId": "thr-err", "turnId": "turn-fatal",
						"willRetry": false,
						"error":     map[string]any{"message": "process killed by OOM signal 9"},
					})
					srv.notify("turn/completed", map[string]any{
						"threadId": "thr-err",
						"turn":     map[string]any{"id": "turn-fatal", "status": "failed"},
					})
				case 5:
					// turn/completed with failed status.
					srv.respondResult(id, map[string]any{"turn": map[string]any{"id": "turn-failed"}})
					srv.notify("turn/completed", map[string]any{
						"threadId": "thr-err",
						"turn": map[string]any{
							"id":     "turn-failed",
							"status": "failed",
							"error":  map[string]any{"message": "workspace lease conflict"},
						},
					})
				case 6:
					// turn/completed with interrupted status.
					srv.respondResult(id, map[string]any{"turn": map[string]any{"id": "turn-int"}})
					srv.notify("turn/completed", map[string]any{
						"threadId": "thr-err",
						"turn":     map[string]any{"id": "turn-int", "status": "interrupted"},
					})
				}
				return true
			default:
				return false
			}
		})

		bridge := newCodexAdapterBridge(t, false)
		drv := New(srv, WithTurnObserver(bridge.sink))
		defer func() { _ = drv.Close() }()
		if err := drv.Initialize(ctx); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
			Tags: []string{"nexum-swarm:swm-err", "member:codex-err"},
		})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}

		// Attempts 1 & 2 fail on turn/start RPC.
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "1"}); err == nil {
			t.Fatalf("attempt 1 expected error")
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "2"}); err == nil {
			t.Fatalf("attempt 2 expected 429 error")
		}
		// Attempts 3-6 complete via notifications.
		for i := 3; i <= 6; i++ {
			if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "try"}); err != nil {
				t.Fatalf("attempt %d SendUserCascadeMessage: %v", i, err)
			}
			if _, err := drv.WaitForConversationFullyIdle(ctx, convID, false); err != nil {
				t.Fatalf("attempt %d WaitForConversationFullyIdle: %v", i, err)
			}
		}

		// thread/status/changed: active/idle suppressed; systemError emits PhaseFailed.
		srv.notify("thread/status/changed", map[string]any{"threadId": convID, "status": map[string]any{"type": "active"}})
		srv.notify("thread/status/changed", map[string]any{"threadId": convID, "status": map[string]any{"type": "idle"}})
		srv.notify("thread/status/changed", map[string]any{"threadId": convID, "status": map[string]any{"type": "systemError"}})
		// Expected total: 1 startup + 2 start-errors + 4*(turn/started + terminal) + 1 systemError = 12.
		bridge.waitForCount(t, 12, 3*time.Second)

		raw, adapted, errs := bridge.snapshot()
		if len(errs) != 0 {
			t.Fatalf("adapter/observer errors: %v", errs)
		}
		if len(raw) != 12 {
			t.Fatalf("raw count = %d, want 12 (%+v)", len(raw), raw)
		}
		if raw[1].Kind != harness.TurnEventError || raw[1].TurnID != "turn-start-1" || raw[1].ErrorClass != "turn_start_error" {
			t.Fatalf("raw[1] = %+v", raw[1])
		}
		if raw[2].Kind != harness.TurnEventError || raw[2].TurnID != "turn-start-2" || raw[2].Signal != "quota_exhausted" || raw[2].ErrorClass != "rate_limit" {
			t.Fatalf("raw[2] = %+v", raw[2])
		}
		// Attempt 3: willRetry=true was suppressed; turn-retry-ok completed cleanly!
		if raw[3].Kind != harness.TurnEventTurnStarted || raw[4].Kind != harness.TurnEventTurnCompleted || raw[4].TurnStatus != "completed" {
			t.Fatalf("attempt 3 events = %+v, %+v", raw[3], raw[4])
		}
		// Attempt 4: willRetry=false emitted error (oom), suppressed trailing turn/completed.
		if raw[5].Kind != harness.TurnEventTurnStarted || raw[6].Kind != harness.TurnEventError || raw[6].ErrorClass != "oom" || raw[6].Signal != "oom" {
			t.Fatalf("attempt 4 events = %+v, %+v", raw[5], raw[6])
		}
		// Attempt 5: failed turn/completed.
		if raw[7].Kind != harness.TurnEventTurnStarted || raw[8].Kind != harness.TurnEventTurnCompleted || raw[8].TurnStatus != "failed" || raw[8].Signal != "workspace_conflict" {
			t.Fatalf("attempt 5 events = %+v, %+v", raw[7], raw[8])
		}
		// Attempt 6: interrupted turn/completed.
		if raw[9].Kind != harness.TurnEventTurnStarted || raw[10].Kind != harness.TurnEventTurnCompleted || raw[10].TurnStatus != "interrupted" {
			t.Fatalf("attempt 6 events = %+v, %+v", raw[9], raw[10])
		}
		// thread/status/changed systemError.
		if raw[11].Kind != harness.TurnEventThreadStatus || !raw[11].IsError || raw[11].ErrorClass != "thread_system_error" {
			t.Fatalf("raw[11] = %+v", raw[11])
		}

		if len(adapted) != 12 || adapted[4].Phase != contract.PhasePostTurn || adapted[6].Phase != contract.PhaseFailed || adapted[10].Phase != contract.PhaseInterrupted || adapted[11].Phase != contract.PhaseFailed {
			t.Fatalf("adapted phases mismatch: len=%d", len(adapted))
		}
	})

	t.Run("unexpected_transport_eof_emits_unexpected_eof", func(t *testing.T) {
		srv := newMockAppServer(t)
		setCodexMockHandler(srv, func(id json.RawMessage, method string, params map[string]any) bool {
			switch method {
			case "thread/start":
				srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-eof"}})
				return true
			case "turn/start":
				srv.respondResult(id, map[string]any{"turn": map[string]any{"id": "turn-eof-1"}})
				return true
			default:
				return false
			}
		})
		bridge := newCodexAdapterBridge(t, false)
		drv := New(srv, WithTurnObserver(bridge.sink))
		defer func() { _ = drv.Close() }()

		if err := drv.Initialize(ctx); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
			Tags: []string{"nexum-swarm:swm-eof", "member:codex-eof"},
		})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "crash mid-turn"}); err != nil {
			t.Fatalf("SendUserCascadeMessage: %v", err)
		}
		// Kill transport abruptly without closing Driver -> unexpected EOF!
		_ = srv.Close()
		bridge.waitForCount(t, 3, 3*time.Second)

		raw, adapted, errs := bridge.snapshot()
		if len(errs) != 0 {
			t.Fatalf("errors: %v", errs)
		}
		if len(raw) != 3 || raw[2].Kind != harness.TurnEventEOF || !raw[2].UnexpectedEOF || raw[2].ErrorClass != "transport_eof" {
			t.Fatalf("unexpected EOF events = %+v", raw)
		}
		if adapted[2].Phase != contract.PhaseInterrupted {
			t.Fatalf("unexpected EOF phase = %q, want interrupted", adapted[2].Phase)
		}
		// Calling Close() afterwards must NOT emit a second terminal event.
		_ = drv.Close()
		rawAfter, _, _ := bridge.snapshot()
		if len(rawAfter) != 3 {
			t.Fatalf("Close after EOF double-emitted: %+v", rawAfter)
		}
	})

	t.Run("clean_driver_close_emits_canceled", func(t *testing.T) {
		srv := newMockAppServer(t)
		defer func() { _ = srv.Close() }()
		setCodexMockHandler(srv, func(id json.RawMessage, method string, params map[string]any) bool {
			switch method {
			case "thread/start":
				srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-close"}})
				return true
			case "turn/start":
				srv.respondResult(id, map[string]any{"turn": map[string]any{"id": "turn-close-1"}})
				return true
			default:
				return false
			}
		})
		bridge := newCodexAdapterBridge(t, false)
		drv := New(srv, WithTurnObserver(bridge.sink))
		if err := drv.Initialize(ctx); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
			Tags: []string{"nexum-swarm:swm-close", "member:codex-close"},
		})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "closing"}); err != nil {
			t.Fatalf("SendUserCascadeMessage: %v", err)
		}
		if err := drv.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		raw, adapted, errs := bridge.snapshot()
		if len(errs) != 0 {
			t.Fatalf("errors: %v", errs)
		}
		if len(raw) != 3 || raw[2].Kind != harness.TurnEventCanceled || raw[2].UnexpectedEOF {
			t.Fatalf("clean Close events = %+v, want [thread/started, turn/started, canceled]", raw)
		}
		if adapted[2].Phase != contract.PhaseInterrupted {
			t.Fatalf("clean Close phase = %q, want interrupted", adapted[2].Phase)
		}
	})
}

func TestCodexTurnObserver_ServerApprovalAndUserInputWaits(t *testing.T) {
	ctx := context.Background()
	srv := newMockAppServer(t)
	defer func() { _ = srv.Close() }()

	setCodexMockHandler(srv, func(id json.RawMessage, method string, params map[string]any) bool {
		switch method {
		case "thread/start":
			srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-wait"}})
			return true
		case "turn/start":
			srv.respondResult(id, map[string]any{"turn": map[string]any{"id": "turn-wait-1"}})
			return true
		default:
			return false
		}
	})

	bridge := newCodexAdapterBridge(t, true)
	drv := New(srv, WithTurnObserver(bridge.sink))
	bridge.drv = drv
	defer func() { _ = drv.Close() }()

	if err := drv.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-wait", "member:codex-wait"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "run with approval"}); err != nil {
		t.Fatalf("SendUserCascadeMessage: %v", err)
	}

	// Server requests command approval.
	srv.sendServerRequest(101, "item/commandExecution/requestApproval", map[string]any{
		"threadId": convID,
		"turnId":   "turn-wait-1",
		"itemId":   "appr-1",
		"command":  "go test ./...",
	})
	bridge.waitForCount(t, 3, 3*time.Second)

	if err := drv.HandlePermission(ctx, convID, "", 1, true, "once", ""); err != nil {
		t.Fatalf("HandlePermission: %v", err)
	}
	<-srv.serverRespCh

	// Server requests user input.
	srv.sendServerRequest(102, "item/tool/requestUserInput", map[string]any{
		"threadId": convID,
		"turnId":   "turn-wait-1",
		"itemId":   "ask-1",
		"questions": []any{
			map[string]any{"id": "q1", "question": "Proceed?"},
		},
	})
	bridge.waitForCount(t, 4, 3*time.Second)

	if err := drv.HandleAskQuestion(ctx, convID, "", 2, []lsclient.AskQuestionEntry{{WriteInResponse: "yes"}}); err != nil {
		t.Fatalf("HandleAskQuestion: %v", err)
	}
	<-srv.serverRespCh

	// Turn then completes cleanly — waits must NOT have marked turn terminal!
	srv.notify("turn/completed", map[string]any{
		"threadId": convID,
		"turn":     map[string]any{"id": "turn-wait-1", "status": "completed"},
	})
	if _, err := drv.WaitForConversationFullyIdle(ctx, convID, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle: %v", err)
	}

	raw, adapted, errs := bridge.snapshot()
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	wantKinds := []string{
		harness.TurnEventThreadStarted,
		harness.TurnEventTurnStarted,
		harness.TurnEventRequestApproval,
		harness.TurnEventRequestUserInput,
		harness.TurnEventTurnCompleted,
	}
	if len(raw) != len(wantKinds) {
		t.Fatalf("raw = %+v, want %v", raw, wantKinds)
	}
	for i, wk := range wantKinds {
		if raw[i].Kind != wk {
			t.Fatalf("raw[%d].Kind = %q, want %q", i, raw[i].Kind, wk)
		}
	}
	if raw[2].Signal != "approval_required" || raw[2].CallOrItemID != "appr-1" {
		t.Fatalf("approval event = %+v", raw[2])
	}
	if raw[3].Signal != "user_input_required" || raw[3].CallOrItemID != "ask-1" {
		t.Fatalf("user-input event = %+v", raw[3])
	}

	wantPhases := []contract.TurnPhase{
		contract.PhaseStartup,
		contract.PhasePreTurn,
		contract.PhaseInterrupted,
		contract.PhaseInterrupted,
		contract.PhasePostTurn,
	}
	for i, wp := range wantPhases {
		if adapted[i].Phase != wp {
			t.Fatalf("adapted[%d].Phase = %q, want %q", i, adapted[i].Phase, wp)
		}
	}
}

func TestCodexTurnObserver_CancelRaceAndIdleNoOp(t *testing.T) {
	ctx := context.Background()
	srv := newMockAppServer(t)
	defer func() { _ = srv.Close() }()

	setCodexMockHandler(srv, func(id json.RawMessage, method string, params map[string]any) bool {
		switch method {
		case "thread/start":
			srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-cancel"}})
			return true
		case "turn/start":
			srv.respondResult(id, map[string]any{"turn": map[string]any{"id": "turn-c1"}})
			return true
		case "turn/interrupt":
			srv.respondResult(id, map[string]any{})
			return true
		default:
			return false
		}
	})

	bridge := newCodexAdapterBridge(t, true)
	drv := New(srv, WithTurnObserver(bridge.sink))
	bridge.drv = drv
	defer func() { _ = drv.Close() }()

	if err := drv.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-cancel", "member:codex-c"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}

	// Cancel on an idle thread must NOT fabricate a canceled event.
	if err := drv.CancelCascadeInvocation(ctx, convID, false); err != nil {
		t.Fatalf("CancelCascadeInvocation(idle): %v", err)
	}
	rawIdle, _, _ := bridge.snapshot()
	if len(rawIdle) != 1 || rawIdle[0].Kind != harness.TurnEventThreadStarted {
		t.Fatalf("idle cancel emitted unexpected events: %+v", rawIdle)
	}

	// Start active turn, cancel it, then receive server's trailing turn/completed(interrupted).
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "cancel me"}); err != nil {
		t.Fatalf("SendUserCascadeMessage: %v", err)
	}
	if err := drv.CancelCascadeInvocation(ctx, convID, false); err != nil {
		t.Fatalf("CancelCascadeInvocation(active): %v", err)
	}
	srv.notify("turn/completed", map[string]any{
		"threadId": convID,
		"turn":     map[string]any{"id": "turn-c1", "status": "interrupted"},
	})
	// Deliver a benign notification to flush readLoop before asserting.
	srv.notify("thread/status/changed", map[string]any{"threadId": convID, "status": map[string]any{"type": "idle"}})
	time.Sleep(50 * time.Millisecond)

	raw, adapted, errs := bridge.snapshot()
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	if len(raw) != 3 || raw[1].Kind != harness.TurnEventTurnStarted || raw[2].Kind != harness.TurnEventCanceled {
		t.Fatalf("cancel race raw events = %+v, want exactly [thread/started, turn/started, canceled]", raw)
	}
	if len(adapted) != 3 || adapted[2].Phase != contract.PhaseInterrupted {
		t.Fatalf("cancel race adapted = %+v", adapted)
	}
}

func TestCodexTurnObserver_ConcurrentWorkersAndDuplicateDedupe(t *testing.T) {
	ctx := context.Background()
	srv := newMockAppServer(t)
	defer func() { _ = srv.Close() }()

	var threadSeq, turnSeq atomic.Int32
	setCodexMockHandler(srv, func(id json.RawMessage, method string, params map[string]any) bool {
		switch method {
		case "thread/start":
			tid := fmt.Sprintf("thr-conc-%d", threadSeq.Add(1))
			srv.respondResult(id, map[string]any{"thread": map[string]any{"id": tid}})
			return true
		case "turn/start":
			tid := strVal(params["threadId"])
			turnID := fmt.Sprintf("turn-%d", turnSeq.Add(1))
			srv.respondResult(id, map[string]any{"turn": map[string]any{"id": turnID}})
			srv.notify("turn/started", map[string]any{"threadId": tid, "turn": map[string]any{"id": turnID}})
			srv.notify("item/agentMessage/delta", map[string]any{"threadId": tid, "itemId": "m", "delta": "hi"})
			srv.notify("turn/completed", map[string]any{"threadId": tid, "turn": map[string]any{"id": turnID, "status": "completed"}})
			return true
		default:
			return false
		}
	})

	var mu sync.Mutex
	var captured []harness.DriverTurnEvent
	drv := New(srv, WithTurnObserver(func(ev harness.DriverTurnEvent) {
		mu.Lock()
		captured = append(captured, ev)
		mu.Unlock()
	}))
	defer func() { _ = drv.Close() }()
	if err := drv.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}

	type workerSpec struct {
		swarm  string
		member string
	}
	workers := []workerSpec{
		{swarm: "swm-X", member: "cx-1"},
		{swarm: "swm-X", member: "cx-2"},
		{swarm: "swm-X", member: "cx-3"},
		{swarm: "swm-Y", member: "cx-1"},
		{swarm: "swm-Y", member: "cx-2"},
		{swarm: "swm-Y", member: "cx-3"},
	}

	convToSpec := make(map[string]workerSpec)
	var mapMu sync.Mutex
	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Add(1)
		go func(spec workerSpec) {
			defer wg.Done()
			cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
				Tags: []string{"nexum-swarm:" + spec.swarm, "member:" + spec.member},
			})
			if err != nil {
				t.Errorf("StartCascade(%v): %v", spec, err)
				return
			}
			mapMu.Lock()
			convToSpec[cid] = spec
			mapMu.Unlock()
			for turn := 0; turn < 2; turn++ {
				if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "go"}); err != nil {
					t.Errorf("SendUserCascadeMessage(%v,%d): %v", spec, turn, err)
					return
				}
				if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
					t.Errorf("WaitForConversationFullyIdle(%v,%d): %v", spec, turn, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	// 6 workers * (1 thread/started + 2*(turn/started + turn/completed)) = 30 unique events.
	mu.Lock()
	events := append([]harness.DriverTurnEvent(nil), captured...)
	mu.Unlock()
	if len(events) != 30 {
		t.Fatalf("captured events = %d, want 30", len(events))
	}
	for _, ev := range events {
		spec, ok := convToSpec[ev.ConversationID]
		if !ok {
			t.Fatalf("unknown ConversationID %q", ev.ConversationID)
		}
		if ev.SwarmID != spec.swarm || ev.MemberName != spec.member {
			t.Fatalf("scope mismatch for %q: got (%q,%q), want (%q,%q)", ev.ConversationID, ev.SwarmID, ev.MemberName, spec.swarm, spec.member)
		}
	}

	obs := cogito.NewObserver(cogito.ObserverConfig{})
	adapters := make(map[string]*cogito.CodexAdapter)
	normalized := make([]contract.TurnEvent, 0, len(events))
	for _, ev := range events {
		key := ev.SwarmID + "|" + ev.MemberName + "|" + ev.ConversationID
		ad, ok := adapters[key]
		if !ok {
			ad = cogito.NewCodexAdapter(cogito.StreamIdentity{
				Runtime:            contract.RuntimeCodex,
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
		res, err := ad.Normalize(toCodexRawEvent(ev))
		if err != nil || !res.Emitted {
			t.Fatalf("Normalize(%+v): res=%+v err=%v", ev, res, err)
		}
		normalized = append(normalized, res.Event)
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
	if stats.CommittedEvents != 30 {
		t.Fatalf("CommittedEvents = %d, want 30", stats.CommittedEvents)
	}
	if stats.DuplicatesSuppressed != uint64(30*(replayWorkers-1)) {
		t.Fatalf("DuplicatesSuppressed = %d, want %d", stats.DuplicatesSuppressed, 30*(replayWorkers-1))
	}
	if stats.ExtraLLMCalls != 0 {
		t.Fatalf("ExtraLLMCalls = %d, want 0", stats.ExtraLLMCalls)
	}
}

func TestCodexTurnObserver_StrictPrivacyAndHonestCoverage(t *testing.T) {
	ctx := context.Background()
	srv := newMockAppServer(t)
	defer func() { _ = srv.Close() }()

	sentinels := []string{
		"PRIVATE_CODEX_PROMPT_99",
		"SECRET_DELTA_TEXT_55",
		"SECRET_CMD_STDOUT_77",
		"/home/user/private/creds.json",
		"Bearer sk_secret_codex_123",
	}

	setCodexMockHandler(srv, func(id json.RawMessage, method string, params map[string]any) bool {
		switch method {
		case "thread/start":
			srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-priv"}})
			return true
		case "turn/start":
			srv.respondResult(id, map[string]any{"turn": map[string]any{"id": "turn-priv-1"}})
			srv.notify("item/agentMessage/delta", map[string]any{"threadId": "thr-priv", "itemId": "m1", "delta": sentinels[1]})
			srv.notify("item/completed", map[string]any{
				"threadId": "thr-priv", "turnId": "turn-priv-1",
				"item": map[string]any{
					"id": "ok-item", "type": "commandExecution", "status": "completed", "exitCode": 0,
					"command": "cat " + sentinels[3], "aggregatedOutput": sentinels[2],
				},
			})
			srv.notify("item/completed", map[string]any{
				"threadId": "thr-priv", "turnId": "turn-priv-1",
				"item": map[string]any{
					"id": "fail-item", "type": "mcpToolCall", "status": "failed",
					"error": map[string]any{"message": "failed reading " + sentinels[3] + " using " + sentinels[4]},
				},
			})
			srv.notify("turn/completed", map[string]any{
				"threadId": "thr-priv",
				"turn": map[string]any{
					"id":     "turn-priv-1",
					"status": "failed",
					"error":  map[string]any{"message": "fatal error " + sentinels[4] + " at " + sentinels[3]},
				},
			})
			return true
		default:
			return false
		}
	})

	bridge := newCodexAdapterBridge(t, false)
	drv := New(srv, WithTurnObserver(bridge.sink))
	defer func() { _ = drv.Close() }()
	if err := drv.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-priv", "member:cx-priv"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: sentinels[0]}); err != nil {
		t.Fatalf("SendUserCascadeMessage: %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, convID, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle: %v", err)
	}

	raw, adapted, errs := bridge.snapshot()
	if len(errs) != 0 {
		t.Fatalf("privacy/adapter errors: %v", errs)
	}
	if len(raw) != 4 || len(adapted) != 4 {
		t.Fatalf("expected 4 events (thread/started, turn/started, fail-item, turn/completed), got raw=%d adapted=%d", len(raw), len(adapted))
	}

	rawBytes, _ := json.Marshal(raw)
	adaptedBytes, _ := json.Marshal(adapted)
	rawJSON := string(rawBytes)
	adaptedJSON := string(adaptedBytes)
	for _, s := range sentinels {
		if strings.Contains(rawJSON, s) {
			t.Fatalf("sensitive sentinel %q leaked into DriverTurnEvent: %s", s, rawJSON)
		}
		if strings.Contains(adaptedJSON, s) {
			t.Fatalf("sensitive sentinel %q leaked into contract.TurnEvent: %s", s, adaptedJSON)
		}
	}
	for _, ev := range raw {
		if ev.VerifiedCheckpoint {
			t.Fatalf("non-error item/completed must never fabricate VerifiedCheckpoint: %+v", ev)
		}
	}
	for _, ev := range adapted {
		if ev.Phase == contract.PhaseCheckpoint {
			t.Fatalf("unexpected fabricated checkpoint phase: %+v", ev)
		}
	}

	// Verify truthful Revision 5 coverage matrix boundaries.
	workerDriver := cogito.HonestCoverageStatus(contract.RuntimeCodex, contract.RoleWorker, cogito.ModeDriver)
	if workerDriver.CoverageGap || !workerDriver.SupportsPreTurn || !workerDriver.SupportsPostTurn || !workerDriver.SupportsFailure || !workerDriver.SupportsCancel {
		t.Fatalf("Codex ModeDriver coverage = %+v, want full driver coverage", workerDriver)
	}
	interactiveCoord := cogito.HonestCoverageStatus(contract.RuntimeCodex, contract.RoleCoordinator, cogito.ModeHookInteractive)
	if !interactiveCoord.CoverageGap {
		t.Fatalf("Codex ModeHookInteractive coordinator must report CoverageGap=true: %+v", interactiveCoord)
	}
}

func TestCodexTurnObserver_OpenForwardsConfigTurnObserver(t *testing.T) {
	ctx := context.Background()
	srv := newMockAppServer(t)
	defer func() { _ = srv.Close() }()
	setCodexMockHandler(srv, func(id json.RawMessage, method string, params map[string]any) bool {
		switch method {
		case "thread/start":
			srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-open"}})
			return true
		case "turn/start":
			srv.respondResult(id, map[string]any{"turn": map[string]any{"id": "turn-open-1"}})
			srv.notify("turn/completed", map[string]any{"threadId": "thr-open", "turn": map[string]any{"id": "turn-open-1", "status": "completed"}})
			return true
		default:
			return false
		}
	})

	bridge := newCodexAdapterBridge(t, false)
	hd, err := Open(ctx, harness.Config{
		TurnObserver: bridge.sink,
		Options:      map[string]any{"transport": srv},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = hd.Close() }()

	cid, err := hd.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-open", "member:cx-open"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}
	if err := hd.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "hi"}); err != nil {
		t.Fatalf("SendUserCascadeMessage: %v", err)
	}
	if _, err := hd.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle: %v", err)
	}
	raw, adapted, errs := bridge.snapshot()
	if len(errs) != 0 || len(raw) != 3 || len(adapted) != 3 {
		t.Fatalf("Open TurnObserver forwarding: raw=%d adapted=%d errs=%v", len(raw), len(adapted), errs)
	}
}

func TestCodexTurnObserver_Turn2StartupCancelCloseAndEOF(t *testing.T) {
	ctx := context.Background()

	t.Run("repro_a_turn2_startup_cancel_and_recovery", func(t *testing.T) {
		srv := newMockAppServer(t)
		defer func() { _ = srv.Close() }()

		inTurn2Start := make(chan struct{})
		releaseTurn2Start := make(chan struct{})
		var turnSeq atomic.Int32
		var interruptParamsMu sync.Mutex
		var interruptTurnIDs []string

		setCodexMockHandler(srv, func(id json.RawMessage, method string, params map[string]any) bool {
			switch method {
			case "thread/start":
				srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-repro-a"}})
				return true
			case "turn/start":
				n := turnSeq.Add(1)
				switch n {
				case 1:
					srv.respondResult(id, map[string]any{"turn": map[string]any{"id": "turn-1"}})
					srv.notify("turn/completed", map[string]any{
						"threadId": "thr-repro-a",
						"turn":     map[string]any{"id": "turn-1", "status": "completed"},
					})
				case 2:
					go func(reqID json.RawMessage) {
						close(inTurn2Start)
						<-releaseTurn2Start
						srv.respondResult(reqID, map[string]any{"turn": map[string]any{"id": "turn-2"}})
						// Late notifications for the canceled Turn 2 must all be suppressed.
						srv.notify("turn/started", map[string]any{
							"threadId": "thr-repro-a",
							"turn":     map[string]any{"id": "turn-2"},
						})
						srv.notify("item/completed", map[string]any{
							"threadId": "thr-repro-a", "turnId": "turn-2",
							"item": map[string]any{"id": "late-fail", "type": "commandExecution", "status": "failed", "exitCode": 1},
						})
						srv.notify("turn/completed", map[string]any{
							"threadId": "thr-repro-a",
							"turn":     map[string]any{"id": "turn-2", "status": "completed"},
						})
					}(id)
				case 3:
					srv.respondResult(id, map[string]any{"turn": map[string]any{"id": "turn-3"}})
					srv.notify("turn/completed", map[string]any{
						"threadId": "thr-repro-a",
						"turn":     map[string]any{"id": "turn-3", "status": "completed"},
					})
				}
				return true
			case "turn/interrupt":
				interruptParamsMu.Lock()
				interruptTurnIDs = append(interruptTurnIDs, strVal(params["turnId"]))
				interruptParamsMu.Unlock()
				srv.respondResult(id, map[string]any{})
				return true
			default:
				return false
			}
		})

		bridge := newCodexAdapterBridge(t, true)
		drv := New(srv, WithTurnObserver(bridge.sink))
		bridge.drv = drv
		defer func() { _ = drv.Close() }()
		if err := drv.Initialize(ctx); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
			Tags: []string{"nexum-swarm:swm-ra", "member:cx-ra"},
		})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}

		// Turn 1 completes normally.
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "turn 1"}); err != nil {
			t.Fatalf("SendUserCascadeMessage(1): %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, convID, false); err != nil {
			t.Fatalf("WaitForConversationFullyIdle(1): %v", err)
		}

		// Turn 2 blocks inside turn/start RPC; cancel arrives before server returns turn-2.
		send2Done := make(chan error, 1)
		go func() {
			send2Done <- drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "turn 2"})
		}()
		<-inTurn2Start
		if err := drv.CancelCascadeInvocation(ctx, convID, false); err != nil {
			t.Fatalf("CancelCascadeInvocation: %v", err)
		}
		interruptParamsMu.Lock()
		gotInterruptIDs := append([]string(nil), interruptTurnIDs...)
		interruptParamsMu.Unlock()
		if len(gotInterruptIDs) != 1 || gotInterruptIDs[0] != "" {
			t.Fatalf("turn/interrupt carried stale turnId %v, want empty string", gotInterruptIDs)
		}

		// Release Turn 2 RPC response + late notifications.
		close(releaseTurn2Start)
		if err := <-send2Done; err != nil {
			t.Fatalf("SendUserCascadeMessage(2) err = %v, want nil on pre-start cancel", err)
		}
		// Flush readLoop with a benign notification.
		srv.notify("thread/status/changed", map[string]any{"threadId": convID, "status": map[string]any{"type": "idle"}})
		time.Sleep(50 * time.Millisecond)

		rawMid, _, errsMid := bridge.snapshot()
		if len(errsMid) != 0 {
			t.Fatalf("mid errors: %v", errsMid)
		}
		// Expected before Turn 3: thread/started, turn/started(turn-1), turn/completed(turn-1), canceled(turn-start-2).
		if len(rawMid) != 4 || rawMid[3].Kind != harness.TurnEventCanceled || rawMid[3].TurnID != "turn-start-2" {
			t.Fatalf("Turn 2 startup cancel events = %+v, want [thread/started, turn/started(1), turn/completed(1), canceled(turn-start-2)]", rawMid)
		}
		for _, ev := range rawMid {
			if ev.TurnID == "turn-2" {
				t.Fatalf("orphaned post-cancel event emitted for turn-2: %+v", ev)
			}
		}

		// Recovery check: Turn 3 executes cleanly on the same thread.
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "turn 3"}); err != nil {
			t.Fatalf("SendUserCascadeMessage(3): %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, convID, false); err != nil {
			t.Fatalf("WaitForConversationFullyIdle(3): %v", err)
		}
		raw, adapted, errs := bridge.snapshot()
		if len(errs) != 0 {
			t.Fatalf("recovery errors: %v", errs)
		}
		if len(raw) != 6 || raw[4].Kind != harness.TurnEventTurnStarted || raw[4].TurnID != "turn-3" ||
			raw[5].Kind != harness.TurnEventTurnCompleted || raw[5].TurnID != "turn-3" ||
			adapted[5].Phase != contract.PhasePostTurn {
			t.Fatalf("Turn 3 recovery mismatch: raw=%+v adapted=%+v", raw, adapted)
		}
	})

	t.Run("repro_b_turn2_startup_close_and_no_post_close_emit", func(t *testing.T) {
		srv := newMockAppServer(t)
		defer func() { _ = srv.Close() }()

		inTurn2Start := make(chan struct{})
		var turnSeq atomic.Int32
		setCodexMockHandler(srv, func(id json.RawMessage, method string, params map[string]any) bool {
			switch method {
			case "thread/start":
				srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-repro-b"}})
				return true
			case "turn/start":
				if turnSeq.Add(1) == 1 {
					srv.respondResult(id, map[string]any{"turn": map[string]any{"id": "turn-1"}})
					srv.notify("turn/completed", map[string]any{
						"threadId": "thr-repro-b",
						"turn":     map[string]any{"id": "turn-1", "status": "completed"},
					})
					return true
				}
				// Hold Turn 2 turn/start in flight until Close().
				close(inTurn2Start)
				return true
			default:
				return false
			}
		})

		var afterClose atomic.Bool
		var postCloseCount atomic.Int32
		bridge := newCodexAdapterBridge(t, false)
		drv := New(srv, WithTurnObserver(func(ev harness.DriverTurnEvent) {
			if afterClose.Load() {
				postCloseCount.Add(1)
			}
			bridge.sink(ev)
		}))
		if err := drv.Initialize(ctx); err != nil {
			t.Fatalf("Initialize: %v", err)
		}
		convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
			Tags: []string{"nexum-swarm:swm-rb", "member:cx-rb"},
		})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "turn 1"}); err != nil {
			t.Fatalf("SendUserCascadeMessage(1): %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, convID, false); err != nil {
			t.Fatalf("WaitForConversationFullyIdle(1): %v", err)
		}

		send2Err := make(chan error, 1)
		go func() {
			send2Err <- drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "turn 2"})
		}()
		<-inTurn2Start
		if err := drv.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		afterClose.Store(true)
		if err := <-send2Err; !errors.Is(err, ErrClosed) {
			t.Fatalf("SendUserCascadeMessage(2) err = %v, want ErrClosed", err)
		}
		time.Sleep(30 * time.Millisecond)
		if n := postCloseCount.Load(); n != 0 {
			t.Fatalf("observed %d events after Close() returned", n)
		}
		raw, adapted, errs := bridge.snapshot()
		if len(errs) != 0 {
			t.Fatalf("errors: %v", errs)
		}
		if len(raw) != 4 || raw[3].Kind != harness.TurnEventCanceled || raw[3].TurnID != "turn-start-2" || adapted[3].Phase != contract.PhaseInterrupted {
			t.Fatalf("Turn 2 Close events = %+v, want [thread/started, turn/started(1), turn/completed(1), canceled(turn-start-2)]", raw)
		}
	})

	t.Run("repro_b_turn1_start_racing_close_and_readloop_barrier", func(t *testing.T) {
		for iter := 0; iter < 8; iter++ {
			srv := newMockAppServer(t)
			setCodexMockHandler(srv, func(id json.RawMessage, method string, params map[string]any) bool {
				switch method {
				case "thread/start":
					srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-race"}})
					return true
				case "turn/start":
					srv.respondResult(id, map[string]any{"turn": map[string]any{"id": "turn-race-1"}})
					// Queue trailing error notifications right alongside Close().
					srv.notify("item/completed", map[string]any{
						"threadId": "thr-race", "turnId": "turn-race-1",
						"item": map[string]any{"id": "item-race", "type": "commandExecution", "status": "failed", "exitCode": 1},
					})
					srv.notify("thread/status/changed", map[string]any{
						"threadId": "thr-race",
						"status":   map[string]any{"type": "systemError"},
					})
					return true
				default:
					return false
				}
			})

			var afterClose atomic.Bool
			var postCloseCount atomic.Int32
			bridge := newCodexAdapterBridge(t, false)
			drv := New(srv, WithTurnObserver(func(ev harness.DriverTurnEvent) {
				if afterClose.Load() {
					postCloseCount.Add(1)
				}
				bridge.sink(ev)
			}))
			if err := drv.Initialize(ctx); err != nil {
				t.Fatalf("iter %d Initialize: %v", iter, err)
			}
			convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
				Tags: []string{"nexum-swarm:swm-race", "member:cx-race"},
			})
			if err != nil {
				t.Fatalf("iter %d StartCascade: %v", iter, err)
			}

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "race"})
			}()
			if err := drv.Close(); err != nil {
				t.Fatalf("iter %d Close: %v", iter, err)
			}
			afterClose.Store(true)
			wg.Wait()
			_ = srv.Close()

			if n := postCloseCount.Load(); n != 0 {
				t.Fatalf("iter %d: observed %d events after Close() returned", iter, n)
			}
			raw, _, errs := bridge.snapshot()
			if len(errs) != 0 {
				t.Fatalf("iter %d errors: %v", iter, errs)
			}
			// Once a terminal event (canceled/thread_status) is emitted, no turn/started may follow.
			sawTerminal := false
			for _, ev := range raw {
				if sawTerminal && ev.Kind == harness.TurnEventTurnStarted {
					t.Fatalf("iter %d: TurnEventTurnStarted emitted after terminal event: %+v", iter, raw)
				}
				if ev.Kind == harness.TurnEventCanceled || ev.Kind == harness.TurnEventEOF {
					sawTerminal = true
				}
			}
		}
	})

	t.Run("repro_c_unexpected_eof_during_turn1_and_turn2_start", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			priorTurns   int
			wantTurnID   string
			wantRawCount int
		}{
			{name: "turn1_start_eof", priorTurns: 0, wantTurnID: "turn-start-1", wantRawCount: 2},
			{name: "turn2_start_eof", priorTurns: 1, wantTurnID: "turn-start-2", wantRawCount: 4},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := newMockAppServer(t)
				inBlockedStart := make(chan struct{})
				var turnSeq atomic.Int32
				setCodexMockHandler(srv, func(id json.RawMessage, method string, params map[string]any) bool {
					switch method {
					case "thread/start":
						srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-repro-c"}})
						return true
					case "turn/start":
						n := int(turnSeq.Add(1))
						if n <= tc.priorTurns {
							tid := fmt.Sprintf("turn-%d", n)
							srv.respondResult(id, map[string]any{"turn": map[string]any{"id": tid}})
							srv.notify("turn/completed", map[string]any{
								"threadId": "thr-repro-c",
								"turn":     map[string]any{"id": tid, "status": "completed"},
							})
							return true
						}
						close(inBlockedStart)
						return true
					default:
						return false
					}
				})

				bridge := newCodexAdapterBridge(t, false)
				drv := New(srv, WithTurnObserver(bridge.sink))
				defer func() { _ = drv.Close() }()
				if err := drv.Initialize(ctx); err != nil {
					t.Fatalf("Initialize: %v", err)
				}
				convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
					Tags: []string{"nexum-swarm:swm-rc", "member:cx-rc"},
				})
				if err != nil {
					t.Fatalf("StartCascade: %v", err)
				}
				for i := 0; i < tc.priorTurns; i++ {
					if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "prior"}); err != nil {
						t.Fatalf("prior turn %d: %v", i, err)
					}
					if _, err := drv.WaitForConversationFullyIdle(ctx, convID, false); err != nil {
						t.Fatalf("prior wait %d: %v", i, err)
					}
				}

				sendDone := make(chan error, 1)
				go func() {
					sendDone <- drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "crash during start"})
				}()
				<-inBlockedStart
				// Abrupt transport close without Driver.Close() -> unexpected EOF.
				_ = srv.Close()
				if err := <-sendDone; !errors.Is(err, ErrClosed) {
					t.Fatalf("SendUserCascadeMessage err = %v, want ErrClosed", err)
				}
				bridge.waitForCount(t, tc.wantRawCount, 3*time.Second)
				// Allow any racing drain to settle and verify at-most-once terminal event.
				time.Sleep(40 * time.Millisecond)
				_ = drv.Close()

				raw, adapted, errs := bridge.snapshot()
				if len(errs) != 0 {
					t.Fatalf("errors: %v", errs)
				}
				if len(raw) != tc.wantRawCount {
					t.Fatalf("raw count = %d (%+v), want exactly %d", len(raw), raw, tc.wantRawCount)
				}
				last := raw[len(raw)-1]
				if last.Kind != harness.TurnEventEOF || !last.UnexpectedEOF || last.ErrorClass != "transport_eof" || last.TurnID != tc.wantTurnID {
					t.Fatalf("last event = %+v, want TurnEventEOF{UnexpectedEOF:true, ErrorClass:transport_eof, TurnID:%q}", last, tc.wantTurnID)
				}
				if adapted[len(adapted)-1].Phase != contract.PhaseInterrupted {
					t.Fatalf("last phase = %q, want interrupted", adapted[len(adapted)-1].Phase)
				}
			})
		}
	})
}

func TestCodexTurnObserver_NonCompletedAndUnknownTurnStatuses(t *testing.T) {
	ctx := context.Background()
	srv := newMockAppServer(t)
	defer func() { _ = srv.Close() }()

	cases := []struct {
		rawStatus      string
		wantCanon      string
		wantErrorClass string
		wantPhase      contract.TurnPhase
		wantUnsupported bool
		wantLastError  bool
	}{
		{rawStatus: "aborted", wantCanon: "interrupted", wantPhase: contract.PhaseInterrupted},
		{rawStatus: "timed_out", wantCanon: "failed", wantErrorClass: "timeout", wantPhase: contract.PhaseFailed, wantLastError: true},
		{rawStatus: "incomplete", wantCanon: "failed", wantErrorClass: "turn_incomplete", wantPhase: contract.PhaseFailed, wantLastError: true},
		{rawStatus: "rejected", wantCanon: "failed", wantErrorClass: "permission_denied", wantPhase: contract.PhaseFailed, wantLastError: true},
		{rawStatus: "mystery_status", wantCanon: "mystery_status", wantErrorClass: "unknown_turn_status", wantUnsupported: true, wantLastError: true},
		{rawStatus: "bad /home/user/secret status", wantCanon: "unknown", wantErrorClass: "unknown_turn_status", wantUnsupported: true, wantLastError: true},
	}

	var turnIdx atomic.Int32
	setCodexMockHandler(srv, func(id json.RawMessage, method string, params map[string]any) bool {
		switch method {
		case "thread/start":
			srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-status"}})
			return true
		case "turn/start":
			idx := int(turnIdx.Add(1)) - 1
			tid := fmt.Sprintf("turn-st-%d", idx+1)
			srv.respondResult(id, map[string]any{"turn": map[string]any{"id": tid}})
			srv.notify("turn/completed", map[string]any{
				"threadId": "thr-status",
				"turn":     map[string]any{"id": tid, "status": cases[idx].rawStatus},
			})
			return true
		case "thread/read":
			srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-status"}})
			return true
		default:
			return false
		}
	})

	var mu sync.Mutex
	var captured []harness.DriverTurnEvent
	drv := New(srv, WithTurnObserver(func(ev harness.DriverTurnEvent) {
		mu.Lock()
		captured = append(captured, ev)
		mu.Unlock()
	}))
	defer func() { _ = drv.Close() }()
	if err := drv.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-status", "member:cx-status"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}

	ad := cogito.NewCodexAdapter(cogito.StreamIdentity{
		Runtime:            contract.RuntimeCodex,
		Source:             contract.SourceDriver,
		Mode:               cogito.ModeDriver,
		SessionIncarnation: convID,
		SwarmID:            "swm-status",
		RootSwarmID:        "swm-status",
		MemberName:         "cx-status",
		MemberRole:         contract.RoleWorker,
	}, nil)

	for i, tc := range cases {
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "check status"}); err != nil {
			t.Fatalf("case %d (%q) SendUserCascadeMessage: %v", i, tc.rawStatus, err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, convID, false); err != nil {
			t.Fatalf("case %d (%q) WaitForConversationFullyIdle: %v", i, tc.rawStatus, err)
		}
		snap, err := drv.GetCascadeTrajectory(ctx, convID)
		if err != nil {
			t.Fatalf("case %d (%q) GetCascadeTrajectory: %v", i, tc.rawStatus, err)
		}
		if tc.wantLastError && snap.LastError == "" {
			t.Fatalf("case %d (%q): expected non-empty LastError on non-completed status", i, tc.rawStatus)
		}

		mu.Lock()
		var compEv *harness.DriverTurnEvent
		wantTID := fmt.Sprintf("turn-st-%d", i+1)
		for j := range captured {
			if captured[j].Kind == harness.TurnEventTurnCompleted && captured[j].TurnID == wantTID {
				evCopy := captured[j]
				compEv = &evCopy
			}
		}
		mu.Unlock()
		if compEv == nil {
			t.Fatalf("case %d (%q): missing turn/completed event", i, tc.rawStatus)
		}
		if compEv.TurnStatus != tc.wantCanon {
			t.Fatalf("case %d (%q): TurnStatus = %q, want %q", i, tc.rawStatus, compEv.TurnStatus, tc.wantCanon)
		}
		if strings.Contains(compEv.TurnStatus, "/home/user/secret") {
			t.Fatalf("case %d: sensitive path leaked into TurnStatus: %q", i, compEv.TurnStatus)
		}
		if tc.wantErrorClass != "" && compEv.ErrorClass != tc.wantErrorClass {
			t.Fatalf("case %d (%q): ErrorClass = %q, want %q", i, tc.rawStatus, compEv.ErrorClass, tc.wantErrorClass)
		}

		res, nerr := ad.Normalize(toCodexRawEvent(*compEv))
		if tc.wantUnsupported {
			if !errors.Is(nerr, cogito.ErrUnsupportedRawEvent) {
				t.Fatalf("case %d (%q): Normalize err = %v (res=%+v), want ErrUnsupportedRawEvent (must not report PhasePostTurn)", i, tc.rawStatus, nerr, res)
			}
		} else {
			if nerr != nil || !res.Emitted || res.Event.Phase != tc.wantPhase {
				t.Fatalf("case %d (%q): Normalize = (%+v, %v), want phase %q", i, tc.rawStatus, res, nerr, tc.wantPhase)
			}
		}
	}
}

func TestCodexTurnObserver_PostTerminalGuardsAndThreadStatusLastError(t *testing.T) {
	ctx := context.Background()
	srv := newMockAppServer(t)
	defer func() { _ = srv.Close() }()

	var turnSeq atomic.Int32
	setCodexMockHandler(srv, func(id json.RawMessage, method string, params map[string]any) bool {
		switch method {
		case "thread/start":
			srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-guard"}})
			return true
		case "turn/start":
			n := turnSeq.Add(1)
			srv.respondResult(id, map[string]any{"turn": map[string]any{"id": fmt.Sprintf("turn-g-%d", n)}})
			return true
		case "turn/interrupt":
			srv.respondResult(id, map[string]any{})
			return true
		case "thread/read":
			srv.respondResult(id, map[string]any{"thread": map[string]any{"id": "thr-guard"}})
			return true
		default:
			return false
		}
	})

	bridge := newCodexAdapterBridge(t, false)
	drv := New(srv, WithTurnObserver(bridge.sink))
	defer func() { _ = drv.Close() }()
	if err := drv.Initialize(ctx); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-guard", "member:cx-guard"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}

	// 1. Live turn canceled: late item/completed error, late thread/status/changed
	// systemError, and late requestApproval MUST NOT emit after TurnEventCanceled.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "cancel me"}); err != nil {
		t.Fatalf("SendUserCascadeMessage(1): %v", err)
	}
	if err := drv.CancelCascadeInvocation(ctx, convID, false); err != nil {
		t.Fatalf("CancelCascadeInvocation: %v", err)
	}
	srv.notify("item/completed", map[string]any{
		"threadId": convID, "turnId": "turn-g-1",
		"item": map[string]any{"id": "late-err-1", "type": "commandExecution", "status": "failed", "exitCode": 1},
	})
	srv.notify("thread/status/changed", map[string]any{
		"threadId": convID,
		"status":   map[string]any{"type": "systemError"},
	})
	srv.sendServerRequest(777, "item/commandExecution/requestApproval", map[string]any{
		"threadId": convID, "turnId": "turn-g-1", "itemId": "late-appr", "command": "true",
	})
	srv.notify("thread/status/changed", map[string]any{"threadId": convID, "status": map[string]any{"type": "idle"}})
	time.Sleep(50 * time.Millisecond)

	rawAfterCancel, _, errs := bridge.snapshot()
	if len(errs) != 0 {
		t.Fatalf("errors after cancel: %v", errs)
	}
	if len(rawAfterCancel) != 3 || rawAfterCancel[2].Kind != harness.TurnEventCanceled {
		t.Fatalf("post-cancel events leaked: %+v, want [thread/started, turn/started, canceled]", rawAfterCancel)
	}

	// 2. Start Turn 2; late duplicate turn/completed for Turn 1 must NOT disturb
	// Turn 2; live thread/status/changed systemError terminates Turn 2 AND sets LastError.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "turn 2"}); err != nil {
		t.Fatalf("SendUserCascadeMessage(2): %v", err)
	}
	srv.notify("turn/completed", map[string]any{
		"threadId": convID,
		"turn":     map[string]any{"id": "turn-g-1", "status": "completed"},
	})
	srv.notify("thread/status/changed", map[string]any{
		"threadId": convID,
		"status":   map[string]any{"type": "systemError"},
	})
	if _, err := drv.WaitForConversationFullyIdle(ctx, convID, true); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(returnOnError=true): %v", err)
	}
	snap, err := drv.GetCascadeTrajectory(ctx, convID)
	if err != nil {
		t.Fatalf("GetCascadeTrajectory: %v", err)
	}
	if snap.LastError == "" {
		t.Fatalf("expected non-empty LastError after thread/status/changed systemError, got %+v", snap)
	}
	rawFinal, adaptedFinal, errsFinal := bridge.snapshot()
	if len(errsFinal) != 0 {
		t.Fatalf("final errors: %v", errsFinal)
	}
	// Expected: 3 from Turn 1 + turn/started(turn-g-2) + thread/status/changed(systemError) = 5.
	if len(rawFinal) != 5 || rawFinal[3].Kind != harness.TurnEventTurnStarted || rawFinal[3].TurnID != "turn-g-2" ||
		rawFinal[4].Kind != harness.TurnEventThreadStatus || !rawFinal[4].IsError || adaptedFinal[4].Phase != contract.PhaseFailed {
		t.Fatalf("Turn 2 systemError mismatch: raw=%+v adapted=%+v", rawFinal, adaptedFinal)
	}
}
