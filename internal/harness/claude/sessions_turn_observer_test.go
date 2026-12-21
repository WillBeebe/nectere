package claude

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// claudeAdapterBridge mirrors internal/swarm/turnloop_events.go conversion from
// harness.DriverTurnEvent -> cogito.ClaudeRawEvent -> cogito.ClaudeAdapter ->
// cogito.Observer, proving real end-to-end adapter and privacy conformance.
type claudeAdapterBridge struct {
	mu       sync.Mutex
	raw      []harness.DriverTurnEvent
	adapted  []contract.TurnEvent
	adapters map[string]*cogito.ClaudeAdapter
	obs      *cogito.Observer
	drv      *Driver
	reenter  bool
	reenterN atomic.Int64
	errs     []error
}

func newClaudeAdapterBridge(t *testing.T, reenter bool) *claudeAdapterBridge {
	t.Helper()
	return &claudeAdapterBridge{
		adapters: make(map[string]*cogito.ClaudeAdapter),
		obs:      cogito.NewObserver(cogito.ObserverConfig{}),
		reenter:  reenter,
	}
}

func claudeDriverNativeEventID(swarmID, memberName, convID, turnID, kind, callOrItemID string) string {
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
	base := fmt.Sprintf("driver:claude:%s:%s:%s:%s:%s", swarmID, memberName, convID, turnID, kind)
	if callOrItemID != "" {
		return base + ":" + callOrItemID
	}
	return base
}

func toClaudeRawEvent(ev harness.DriverTurnEvent) cogito.ClaudeRawEvent {
	swarmID := firstNonEmpty(ev.SwarmID, "swm-default")
	member := firstNonEmpty(ev.MemberName, "worker-default")
	return cogito.ClaudeRawEvent{
		RawMetadata: cogito.RawMetadata{
			NativeEventID:   claudeDriverNativeEventID(swarmID, member, ev.ConversationID, ev.TurnID, ev.Kind, ev.CallOrItemID),
			LogicalTurnID:   ev.TurnID,
			ObservedAtUTC:   ev.ObservedAtUTC,
			Signal:          ev.Signal,
			RawErrorMessage: ev.ErrorClass,
		},
		Type:            ev.Kind,
		Subtype:         ev.Subtype,
		FailedMCPServer: ev.FailedMCPServer,
		IsDelta:         ev.IsDelta,
		IsError:         ev.IsError,
		UnexpectedEOF:   ev.UnexpectedEOF,
		VerifiedCheckpoint: ev.VerifiedCheckpoint,
		DisableAllHooks: ev.DisableAllHooks,
		WorkerBearer:    ev.WorkerBearer,
	}
}

func (b *claudeAdapterBridge) sink(ev harness.DriverTurnEvent) {
	// Prove off-lock callback safety by re-entering read-only driver state.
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
		ad = cogito.NewClaudeAdapter(cogito.StreamIdentity{
			Runtime:            contract.RuntimeClaude,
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
	res, err := ad.AdaptAndObserve(context.Background(), b.obs, toClaudeRawEvent(ev))
	if err != nil {
		b.errs = append(b.errs, err)
	} else if res.Emitted {
		if perr := cogito.ValidateTurnEventPrivacy(res.Event); perr != nil {
			b.errs = append(b.errs, perr)
		}
		b.adapted = append(b.adapted, res.Event)
	}
	b.mu.Unlock()
}

func (b *claudeAdapterBridge) snapshot() ([]harness.DriverTurnEvent, []contract.TurnEvent, []error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	raw := append([]harness.DriverTurnEvent(nil), b.raw...)
	adapted := append([]contract.TurnEvent(nil), b.adapted...)
	errs := append([]error(nil), b.errs...)
	return raw, adapted, errs
}

func TestClaudeTurnObserver_SpawnedWorkerLifecycleAndNoiseSuppression(t *testing.T) {
	ctx := context.Background()
	bridge := newClaudeAdapterBridge(t, true)
	tr := &mockTransport{
		turnHandler: func(req TurnRequest) (TurnStream, error) {
			return newMockTurnStream(
				TurnEvent{Type: "system", Subtype: "init", SessionID: req.SessionID, Model: "claude-sonnet-4-6"},
				TurnEvent{Type: "thinking", Text: "delta-1", IsDelta: true},
				TurnEvent{Type: "thinking", Text: "full thinking text"},
				TurnEvent{Type: "assistant", Text: "hello ", IsDelta: true},
				TurnEvent{Type: "assistant", Text: "hello world"},
				TurnEvent{Type: "tool_call", CallID: "call-1", ToolName: "read_file", Text: "readme.md"},
				TurnEvent{Type: "tool_result", CallID: "call-1", Status: "completed", Text: "file content ok"},
				TurnEvent{Type: "tool_call", CallID: "call-2", ToolName: "run_command", Text: "go test"},
				TurnEvent{Type: "tool_result", CallID: "call-2", IsError: true, Status: "error", ErrorMessage: "permission denied reading /home/user/protected"},
				TurnEvent{Type: "assistant", Text: "recovered and done"},
				TurnEvent{Type: "result", Text: "recovered and done", IsError: false},
			), nil
		},
	}

	drv := New(tr,
		WithConfig(harness.Config{
			DataDir:           t.TempDir(),
			MCPURL:            "http://127.0.0.1:0/mcp",
			ExecTokenResolver: func(string) string { return "worker-bearer-tok" },
		}),
		WithTurnObserver(bridge.sink),
	)
	bridge.drv = drv
	defer func() { _ = drv.Close() }()

	convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		RequestedModel: "claude-sonnet-4-6",
		Tags:           []string{"nexum-swarm:swm-claude-1", "member:worker-alpha", "role:worker"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: convID,
		Prompt:    "run worker task",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage: %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, convID, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle: %v", err)
	}

	raw, adapted, errs := bridge.snapshot()
	if len(errs) != 0 {
		t.Fatalf("unexpected adapter/observer errors: %v", errs)
	}
	if bridge.reenterN.Load() == 0 {
		t.Fatalf("expected off-lock re-entry calls inside sink")
	}

	wantKinds := []string{
		harness.TurnEventTurnStart,
		harness.TurnEventSystem,
		harness.TurnEventToolResult,
		harness.TurnEventResult,
	}
	if len(raw) != len(wantKinds) {
		t.Fatalf("emitted raw events = %d (%+v), want %d (%v)", len(raw), raw, len(wantKinds), wantKinds)
	}
	for i, want := range wantKinds {
		ev := raw[i]
		if ev.Kind != want {
			t.Fatalf("raw[%d].Kind = %q, want %q", i, ev.Kind, want)
		}
		if ev.Host != harness.HostClaude || ev.ConversationID != convID {
			t.Fatalf("raw[%d] host/conv = (%q,%q)", i, ev.Host, ev.ConversationID)
		}
		if ev.SwarmID != "swm-claude-1" || ev.MemberName != "worker-alpha" || ev.TurnID != "turn-1" {
			t.Fatalf("raw[%d] scope = (%q,%q,%q)", i, ev.SwarmID, ev.MemberName, ev.TurnID)
		}
		if !ev.DisableAllHooks || !ev.WorkerBearer {
			t.Fatalf("raw[%d] DisableAllHooks=%v WorkerBearer=%v, want both true", i, ev.DisableAllHooks, ev.WorkerBearer)
		}
		if ev.ObservedAtUTC.IsZero() {
			t.Fatalf("raw[%d] missing ObservedAtUTC", i)
		}
	}
	if raw[1].Subtype != "init" || raw[1].CallOrItemID != "init" {
		t.Fatalf("system init event = %+v", raw[1])
	}
	if !raw[2].IsError || raw[2].CallOrItemID != "call-2" || raw[2].ErrorClass != "permission_denied" || raw[2].Signal != "permission_denied" {
		t.Fatalf("failed tool_result event = %+v", raw[2])
	}
	if raw[3].IsError {
		t.Fatalf("result event should not be error: %+v", raw[3])
	}

	wantPhases := []contract.TurnPhase{
		contract.PhasePreTurn,
		contract.PhaseStartup,
		contract.PhaseFailed,
		contract.PhasePostTurn,
	}
	if len(adapted) != len(wantPhases) {
		t.Fatalf("adapted events = %d, want %d", len(adapted), len(wantPhases))
	}
	for i, want := range wantPhases {
		if adapted[i].Phase != want {
			t.Fatalf("adapted[%d].Phase = %q, want %q", i, adapted[i].Phase, want)
		}
		if adapted[i].MissingHook {
			t.Fatalf("adapted[%d].MissingHook = true under ModeDriver", i)
		}
	}
	stats := bridge.obs.Stats()
	if stats.CommittedEvents != 4 || stats.DuplicatesSuppressed != 0 || stats.ExtraLLMCalls != 0 {
		t.Fatalf("observer stats = %+v", stats)
	}

	// Verify hook-layer bearer-bypass mode honestly reports MissingHook=true.
	bypassAdapter := cogito.NewClaudeAdapter(cogito.StreamIdentity{
		Runtime:            contract.RuntimeClaude,
		Source:             contract.SourceHook,
		Mode:               cogito.ModeSpawnedWorkerBearerBypass,
		SessionIncarnation: convID,
		SwarmID:            "swm-claude-1",
		RootSwarmID:        "swm-claude-1",
		MemberName:         "worker-alpha",
		MemberRole:         contract.RoleWorker,
	}, nil)
	bypassRes, err := bypassAdapter.Normalize(toClaudeRawEvent(raw[0]))
	if err != nil || !bypassRes.Emitted || !bypassRes.Event.MissingHook || bypassRes.Event.CoverageGapReason != contract.ReasonCoverageGap {
		t.Fatalf("bearer-bypass adapter result = (%+v, %v), want MissingHook=true + CoverageGap", bypassRes, err)
	}

	// ForkCascade must NOT inherit parent memberName.
	childID, err := drv.ForkCascade(ctx, convID, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-claude-1", "member:worker-beta"},
	})
	if err != nil {
		t.Fatalf("ForkCascade: %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: childID,
		Prompt:    "forked worker turn",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage(fork): %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, childID, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(fork): %v", err)
	}
	rawAfter, _, errsAfter := bridge.snapshot()
	if len(errsAfter) != 0 {
		t.Fatalf("fork errors: %v", errsAfter)
	}
	foundChild := false
	for _, ev := range rawAfter {
		if ev.ConversationID == childID {
			foundChild = true
			if ev.MemberName != "worker-beta" {
				t.Fatalf("forked child inherited wrong memberName %q", ev.MemberName)
			}
		}
	}
	if !foundChild {
		t.Fatalf("expected turn events for forked child %q", childID)
	}
}

func TestClaudeTurnObserver_ErrorsRetriesAndUnexpectedEOF(t *testing.T) {
	ctx := context.Background()
	bridge := newClaudeAdapterBridge(t, false)

	var attempt atomic.Int32
	tr := &mockTransport{
		turnHandler: func(req TurnRequest) (TurnStream, error) {
			switch attempt.Add(1) {
			case 1:
				return nil, errors.New("spawn binary failed at /home/user/secret/bin")
			case 2:
				return nil, &RateLimitError{Method: "turn/start", Code: 429, Message: "429 too many requests"}
			case 3:
				return nil, context.Canceled
			case 4:
				// system(init) followed by system(failed_mcp_server) MUST produce distinct EventIDs.
				return newMockTurnStream(
					TurnEvent{Type: "system", Subtype: "init", SessionID: req.SessionID},
					TurnEvent{Type: "system", Subtype: "failed_mcp_server", FailedMCPServer: "nectere", Status: "failed"},
				), nil
			case 5:
				return newMockTurnStream(
					TurnEvent{Type: "system", Subtype: "init", SessionID: req.SessionID},
					TurnEvent{Type: "rate_limit", IsRateLimit: true, ErrorMessage: "quota exceeded 429"},
				), nil
			case 6:
				return newMockTurnStream(
					TurnEvent{Type: "error", ErrorMessage: "worker OOM killed with signal 9"},
				), nil
			case 7:
				return newMockTurnStream(
					TurnEvent{Type: "result", IsError: true, ErrorMessage: "workspace lease conflict"},
				), nil
			case 8:
				// Unexpected io.EOF with no prior terminal frame.
				return newMockTurnStream(
					TurnEvent{Type: "system", Subtype: "init", SessionID: req.SessionID},
					TurnEvent{Type: "assistant", Text: "partial output before crash", IsDelta: true},
				), nil
			case 9:
				// Non-EOF stream error.
				ms := &mockTurnStream{
					ch:    make(chan TurnEvent, 1),
					errCh: make(chan error, 1),
				}
				ms.ch <- TurnEvent{Type: "system", Subtype: "init", SessionID: req.SessionID}
				close(ms.ch)
				ms.errCh <- errors.New("stream timed out waiting for output")
				return ms, nil
			default:
				// Successful retry turn on same session.
				return newMockTurnStream(
					TurnEvent{Type: "system", Subtype: "init", SessionID: req.SessionID},
					TurnEvent{Type: "result", Text: "retry succeeded", IsError: false},
				), nil
			}
		},
	}

	drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
	defer func() { _ = drv.Close() }()

	convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-err", "member:worker-retry"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}

	// Attempts 1-3 fail synchronously inside StartTurn.
	for i := 1; i <= 3; i++ {
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "try"}); err == nil {
			t.Fatalf("attempt %d: expected StartTurn error", i)
		}
	}
	// Attempts 4-10 stream asynchronously.
	for i := 4; i <= 10; i++ {
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "try"}); err != nil {
			t.Fatalf("attempt %d SendUserCascadeMessage: %v", i, err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, convID, false); err != nil {
			t.Fatalf("attempt %d WaitForConversationFullyIdle: %v", i, err)
		}
	}

	raw, adapted, errs := bridge.snapshot()
	if len(errs) != 0 {
		t.Fatalf("adapter/observer errors: %v", errs)
	}

	// Check per-turn terminal events across all 10 attempts.
	byTurn := make(map[string][]harness.DriverTurnEvent)
	for _, ev := range raw {
		byTurn[ev.TurnID] = append(byTurn[ev.TurnID], ev)
	}
	checkTurn := func(turnID string, wantKinds ...string) []harness.DriverTurnEvent {
		t.Helper()
		evs := byTurn[turnID]
		if len(evs) != len(wantKinds) {
			t.Fatalf("%s events = %+v, want kinds %v", turnID, evs, wantKinds)
		}
		for i, k := range wantKinds {
			if evs[i].Kind != k {
				t.Fatalf("%s[%d].Kind = %q, want %q", turnID, i, evs[i].Kind, k)
			}
		}
		return evs
	}

	t1 := checkTurn("turn-1", harness.TurnEventError)
	if t1[0].ErrorClass != "turn_start_error" {
		t.Fatalf("turn-1 ErrorClass = %q", t1[0].ErrorClass)
	}
	t2 := checkTurn("turn-2", harness.TurnEventRateLimit)
	if t2[0].Signal != "quota_exhausted" || t2[0].ErrorClass != "rate_limit" {
		t.Fatalf("turn-2 = %+v", t2[0])
	}
	checkTurn("turn-3", harness.TurnEventCanceled)

	t4 := checkTurn("turn-4", harness.TurnEventTurnStart, harness.TurnEventSystem, harness.TurnEventSystem)
	if t4[1].Subtype != "init" || t4[2].Subtype != "failed_mcp_server" || t4[2].FailedMCPServer != "nectere" || t4[2].Signal != "owner_unavailable" {
		t.Fatalf("turn-4 = %+v", t4)
	}
	checkTurn("turn-5", harness.TurnEventTurnStart, harness.TurnEventSystem, harness.TurnEventRateLimit)
	t6 := checkTurn("turn-6", harness.TurnEventTurnStart, harness.TurnEventError)
	if t6[1].ErrorClass != "oom" || t6[1].Signal != "oom" {
		t.Fatalf("turn-6 = %+v", t6[1])
	}
	t7 := checkTurn("turn-7", harness.TurnEventTurnStart, harness.TurnEventResult)
	if !t7[1].IsError || t7[1].ErrorClass != "workspace_conflict" || t7[1].Signal != "workspace_conflict" {
		t.Fatalf("turn-7 = %+v", t7[1])
	}
	t8 := checkTurn("turn-8", harness.TurnEventTurnStart, harness.TurnEventSystem, harness.TurnEventEOF)
	if !t8[2].UnexpectedEOF {
		t.Fatalf("turn-8 expected UnexpectedEOF=true: %+v", t8[2])
	}
	t9 := checkTurn("turn-9", harness.TurnEventTurnStart, harness.TurnEventSystem, harness.TurnEventError)
	if t9[2].ErrorClass != "timeout" {
		t.Fatalf("turn-9 ErrorClass = %q", t9[2].ErrorClass)
	}
	t10 := checkTurn("turn-10", harness.TurnEventTurnStart, harness.TurnEventSystem, harness.TurnEventResult)
	if t10[2].IsError {
		t.Fatalf("turn-10 retry should succeed: %+v", t10[2])
	}

	// Verify cogito.Observer committed every emitted event in order with exact
	// phases — including BOTH startup and failed_mcp_server on turn-4 (proving
	// distinct CallOrItemID prevented NativeEventID collision), turn-8 unexpected
	// EOF -> PhaseInterrupted, and turn-10 retry -> PhasePostTurn.
	if len(adapted) != len(raw) {
		t.Fatalf("adapted=%d != raw=%d (possible unintended NativeEventID collision)", len(adapted), len(raw))
	}
	wantPhases := []contract.TurnPhase{
		contract.PhaseFailed,      // turn-1 StartTurn error
		contract.PhaseFailed,      // turn-2 StartTurn 429 rate_limit
		contract.PhaseInterrupted, // turn-3 StartTurn context.Canceled
		contract.PhasePreTurn,     // turn-4 turn_start
		contract.PhaseStartup,     // turn-4 system/init
		contract.PhaseFailed,      // turn-4 system/failed_mcp_server
		contract.PhasePreTurn,     // turn-5 turn_start
		contract.PhaseStartup,     // turn-5 system/init
		contract.PhaseFailed,      // turn-5 rate_limit
		contract.PhasePreTurn,     // turn-6 turn_start
		contract.PhaseFailed,      // turn-6 error (oom)
		contract.PhasePreTurn,     // turn-7 turn_start
		contract.PhaseFailed,      // turn-7 result{IsError:true}
		contract.PhasePreTurn,     // turn-8 turn_start
		contract.PhaseStartup,     // turn-8 system/init
		contract.PhaseInterrupted, // turn-8 unexpected io.EOF
		contract.PhasePreTurn,     // turn-9 turn_start
		contract.PhaseStartup,     // turn-9 system/init
		contract.PhaseFailed,      // turn-9 non-EOF stream error (timeout)
		contract.PhasePreTurn,     // turn-10 retry turn_start
		contract.PhaseStartup,     // turn-10 retry system/init
		contract.PhasePostTurn,    // turn-10 retry result ok
	}
	if len(adapted) != len(wantPhases) {
		t.Fatalf("adapted count = %d, want %d", len(adapted), len(wantPhases))
	}
	for i, wp := range wantPhases {
		if adapted[i].Phase != wp {
			t.Fatalf("adapted[%d] (raw=%+v) phase = %q, want %q", i, raw[i], adapted[i].Phase, wp)
		}
	}
	stats := bridge.obs.Stats()
	if stats.CommittedEvents != uint64(len(raw)) || stats.DuplicatesSuppressed != 0 || stats.ExtraLLMCalls != 0 {
		t.Fatalf("observer stats = %+v, want committed=%d dup=0", stats, len(raw))
	}
}

func TestClaudeTurnObserver_CancelAndCloseAtMostOnceAndOrdering(t *testing.T) {
	ctx := context.Background()

	t.Run("cancel_active_stream", func(t *testing.T) {
		bridge := newClaudeAdapterBridge(t, true)
		streamStarted := make(chan struct{})
		tr := &mockTransport{
			turnHandler: func(req TurnRequest) (TurnStream, error) {
				ms := &mockTurnStream{
					ch:    make(chan TurnEvent, 4),
					errCh: make(chan error, 1),
				}
				ms.ch <- TurnEvent{Type: "system", Subtype: "init", SessionID: req.SessionID}
				close(streamStarted)
				// Leave ms.ch open so stream.Next blocks until canceled.
				return ms, nil
			},
		}
		drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
		bridge.drv = drv
		defer func() { _ = drv.Close() }()

		convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
			Tags: []string{"nexum-swarm:swm-cancel", "member:w-cancel"},
		})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "long work"}); err != nil {
			t.Fatalf("SendUserCascadeMessage: %v", err)
		}
		<-streamStarted
		if err := drv.CancelCascadeInvocation(ctx, convID, false); err != nil {
			t.Fatalf("CancelCascadeInvocation: %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, convID, false); err != nil {
			t.Fatalf("WaitForConversationFullyIdle: %v", err)
		}
		// Close driver to ensure pumpTurnStream goroutine has exited cleanly.
		if err := drv.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		raw, adapted, errs := bridge.snapshot()
		if len(errs) != 0 {
			t.Fatalf("errors: %v", errs)
		}
		if len(raw) < 2 || raw[0].Kind != harness.TurnEventTurnStart {
			t.Fatalf("expected turn_start first, got %+v", raw)
		}
		terminalCount := 0
		for _, ev := range raw {
			if ev.Kind == harness.TurnEventCanceled || ev.Kind == harness.TurnEventEOF || ev.Kind == harness.TurnEventResult {
				terminalCount++
				if ev.Kind != harness.TurnEventCanceled {
					t.Fatalf("unexpected terminal kind %q (want canceled)", ev.Kind)
				}
			}
		}
		if terminalCount != 1 {
			t.Fatalf("terminal event count = %d, want exactly 1 (%+v)", terminalCount, raw)
		}
		if adapted[len(adapted)-1].Phase != contract.PhaseInterrupted {
			t.Fatalf("final phase = %q, want interrupted", adapted[len(adapted)-1].Phase)
		}
	})

	t.Run("cancel_during_start_turn", func(t *testing.T) {
		bridge := newClaudeAdapterBridge(t, false)
		inStart := make(chan struct{})
		releaseStart := make(chan struct{})
		tr := &mockTransport{
			turnHandler: func(req TurnRequest) (TurnStream, error) {
				close(inStart)
				<-releaseStart
				return newMockTurnStream(TurnEvent{Type: "result", Text: "late"}), nil
			},
		}
		drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
		defer func() { _ = drv.Close() }()

		convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
			Tags: []string{"nexum-swarm:swm-cancel-pre", "member:w-pre"},
		})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		sendDone := make(chan error, 1)
		go func() {
			sendDone <- drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "work"})
		}()
		<-inStart
		if err := drv.CancelCascadeInvocation(ctx, convID, false); err != nil {
			t.Fatalf("CancelCascadeInvocation: %v", err)
		}
		close(releaseStart)
		if err := <-sendDone; err != nil {
			t.Fatalf("SendUserCascadeMessage returned err=%v, want nil on canceled pre-stream", err)
		}

		raw, adapted, errs := bridge.snapshot()
		if len(errs) != 0 {
			t.Fatalf("errors: %v", errs)
		}
		if len(raw) != 1 || raw[0].Kind != harness.TurnEventCanceled {
			t.Fatalf("raw events = %+v, want single canceled event", raw)
		}
		if len(adapted) != 1 || adapted[0].Phase != contract.PhaseInterrupted {
			t.Fatalf("adapted = %+v, want single PhaseInterrupted", adapted)
		}
	})

	t.Run("driver_close_interrupts_active_turn", func(t *testing.T) {
		bridge := newClaudeAdapterBridge(t, false)
		tr := &mockTransport{
			turnHandler: func(req TurnRequest) (TurnStream, error) {
				return &mockTurnStream{
					ch:    make(chan TurnEvent, 2),
					errCh: make(chan error, 1),
				}, nil
			},
		}
		drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
		convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
			Tags: []string{"nexum-swarm:swm-close", "member:w-close"},
		})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "work"}); err != nil {
			t.Fatalf("SendUserCascadeMessage: %v", err)
		}
		if err := drv.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		raw, adapted, errs := bridge.snapshot()
		if len(errs) != 0 {
			t.Fatalf("errors: %v", errs)
		}
		if len(raw) != 2 || raw[0].Kind != harness.TurnEventTurnStart || raw[1].Kind != harness.TurnEventCanceled {
			t.Fatalf("close raw events = %+v, want [turn_start, canceled]", raw)
		}
		if len(adapted) != 2 || adapted[0].Phase != contract.PhasePreTurn || adapted[1].Phase != contract.PhaseInterrupted {
			t.Fatalf("close adapted = %+v", adapted)
		}
	})
}

func TestClaudeTurnObserver_ConcurrentWorkersAndDuplicateDedupe(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var captured []harness.DriverTurnEvent

	tr := &mockTransport{
		turnHandler: func(req TurnRequest) (TurnStream, error) {
			return newMockTurnStream(
				TurnEvent{Type: "system", Subtype: "init", SessionID: req.SessionID},
				TurnEvent{Type: "assistant", Text: "delta", IsDelta: true},
				TurnEvent{Type: "result", Text: "ok", IsError: false},
			), nil
		},
	}
	drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(func(ev harness.DriverTurnEvent) {
		mu.Lock()
		captured = append(captured, ev)
		mu.Unlock()
	}))
	defer func() { _ = drv.Close() }()

	type workerSpec struct {
		swarm  string
		member string
	}
	workers := []workerSpec{
		{swarm: "swm-A", member: "w-1"},
		{swarm: "swm-A", member: "w-2"},
		{swarm: "swm-A", member: "w-3"},
		{swarm: "swm-B", member: "w-1"},
		{swarm: "swm-B", member: "w-2"},
		{swarm: "swm-B", member: "w-3"},
	}

	var wg sync.WaitGroup
	convToSpec := make(map[string]workerSpec)
	var mapMu sync.Mutex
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

	// 6 workers * 2 turns * 3 events (turn_start, system/init, result) = 36 unique events.
	mu.Lock()
	events := append([]harness.DriverTurnEvent(nil), captured...)
	mu.Unlock()
	if len(events) != 36 {
		t.Fatalf("captured events = %d, want 36", len(events))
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

	// Replay every emitted event concurrently from 4 goroutines into one Observer.
	obs := cogito.NewObserver(cogito.ObserverConfig{})
	normalized := make([]contract.TurnEvent, 0, len(events))
	adapters := make(map[string]*cogito.ClaudeAdapter)
	for _, ev := range events {
		key := ev.SwarmID + "|" + ev.MemberName + "|" + ev.ConversationID
		ad, ok := adapters[key]
		if !ok {
			ad = cogito.NewClaudeAdapter(cogito.StreamIdentity{
				Runtime:            contract.RuntimeClaude,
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
		res, err := ad.Normalize(toClaudeRawEvent(ev))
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
	if stats.CommittedEvents != 36 {
		t.Fatalf("CommittedEvents = %d, want 36", stats.CommittedEvents)
	}
	if stats.DuplicatesSuppressed != uint64(36*(replayWorkers-1)) {
		t.Fatalf("DuplicatesSuppressed = %d, want %d", stats.DuplicatesSuppressed, 36*(replayWorkers-1))
	}
	if stats.ExtraLLMCalls != 0 {
		t.Fatalf("ExtraLLMCalls = %d, want 0", stats.ExtraLLMCalls)
	}
}

func TestClaudeTurnObserver_StrictPrivacyNoSensitiveData(t *testing.T) {
	ctx := context.Background()
	bridge := newClaudeAdapterBridge(t, false)

	sentinels := []string{
		"PRIVATE_PROMPT_SENTINEL_99",
		"SECRET_THINKING_42",
		"PRIVATE_ASSISTANT_TEXT_88",
		"SECRET_TOOL_STDOUT_77",
		"/home/user/private/id_rsa",
		"Bearer tok_secret_abc123",
		"evil/path/mcp",
	}

	var attempt atomic.Int32
	tr := &mockTransport{
		turnHandler: func(req TurnRequest) (TurnStream, error) {
			if attempt.Add(1) == 1 {
				return newMockTurnStream(
					TurnEvent{Type: "system", Subtype: "init", SessionID: req.SessionID},
					TurnEvent{Type: "thinking", Text: sentinels[1]},
					TurnEvent{Type: "assistant", Text: sentinels[2]},
					TurnEvent{Type: "tool_result", CallID: "c1", IsError: true, Text: sentinels[3], ErrorMessage: "failed reading " + sentinels[4] + " with " + sentinels[5]},
					TurnEvent{Type: "result", IsError: true, Text: sentinels[2], ErrorMessage: "raw error containing " + sentinels[4]},
				), nil
			}
			return newMockTurnStream(
				TurnEvent{Type: "system", Subtype: "failed_mcp_server", FailedMCPServer: sentinels[6], ErrorMessage: sentinels[5]},
			), nil
		},
	}

	drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
	defer func() { _ = drv.Close() }()

	convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-priv", "member:w-priv"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}
	for range 2 {
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
			CascadeID: convID,
			Prompt:    sentinels[0],
		}); err != nil {
			t.Fatalf("SendUserCascadeMessage: %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, convID, false); err != nil {
			t.Fatalf("WaitForConversationFullyIdle: %v", err)
		}
	}

	raw, adapted, errs := bridge.snapshot()
	if len(errs) != 0 {
		t.Fatalf("privacy/adapter errors: %v", errs)
	}
	if len(raw) == 0 || len(adapted) == 0 {
		t.Fatalf("expected emitted events, got raw=%d adapted=%d", len(raw), len(adapted))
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

	sawScrubbedMCP := false
	for _, ev := range raw {
		if ev.Subtype == "failed_mcp_server" {
			sawScrubbedMCP = true
			if ev.FailedMCPServer != "mcp_server" {
				t.Fatalf("FailedMCPServer = %q, want scrubbed \"mcp_server\"", ev.FailedMCPServer)
			}
		}
	}
	if !sawScrubbedMCP {
		t.Fatalf("expected failed_mcp_server event")
	}
}

func TestClaudeTurnObserver_HonestUnsupportedBoundaries(t *testing.T) {
	ctx := context.Background()
	bridge := newClaudeAdapterBridge(t, false)
	tr := &mockTransport{
		turnHandler: func(req TurnRequest) (TurnStream, error) {
			return newMockTurnStream(
				TurnEvent{Type: "tool_result", CallID: "c-ok", Status: "completed", Text: "ok"},
				TurnEvent{Type: "result", Text: "done", IsError: false},
			), nil
		},
	}
	drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
	defer func() { _ = drv.Close() }()

	convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-bounds", "member:w-bounds"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}

	// Headless Claude driver does not support interactive permission or ask-question prompts.
	if err := drv.HandlePermission(ctx, convID, "", 1, true, "", ""); err == nil {
		t.Fatalf("expected HandlePermission error on headless Claude driver")
	}
	if err := drv.HandleAskQuestion(ctx, convID, "", 1, nil); err == nil {
		t.Fatalf("expected HandleAskQuestion error on headless Claude driver")
	}
	rawBefore, _, _ := bridge.snapshot()
	if len(rawBefore) != 0 {
		t.Fatalf("unsupported interactive calls must not fabricate events: %+v", rawBefore)
	}

	// Non-error tool_result must NOT fabricate VerifiedCheckpoint.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: convID, Prompt: "ok"}); err != nil {
		t.Fatalf("SendUserCascadeMessage: %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, convID, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle: %v", err)
	}
	raw, adapted, errs := bridge.snapshot()
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	for _, ev := range raw {
		if ev.VerifiedCheckpoint || ev.Kind == harness.TurnEventToolResult {
			t.Fatalf("non-error tool_result must not emit or fabricate VerifiedCheckpoint: %+v", ev)
		}
	}
	for _, ev := range adapted {
		if ev.Phase == contract.PhaseCheckpoint {
			t.Fatalf("unexpected fabricated checkpoint phase: %+v", ev)
		}
	}

	// Verify truthful Revision 5 coverage matrix boundaries.
	workerDriver := cogito.HonestCoverageStatus(contract.RuntimeClaude, contract.RoleWorker, cogito.ModeDriver)
	if workerDriver.CoverageGap || !workerDriver.SupportsPreTurn || !workerDriver.SupportsPostTurn || !workerDriver.SupportsFailure || !workerDriver.SupportsCancel {
		t.Fatalf("Claude ModeDriver coverage = %+v, want full driver coverage", workerDriver)
	}
	bearerBypass := cogito.HonestCoverageStatus(contract.RuntimeClaude, contract.RoleWorker, cogito.ModeSpawnedWorkerBearerBypass)
	if !bearerBypass.CoverageGap {
		t.Fatalf("Claude ModeSpawnedWorkerBearerBypass must report CoverageGap=true: %+v", bearerBypass)
	}
	interactiveCoord := cogito.HonestCoverageStatus(contract.RuntimeClaude, contract.RoleCoordinator, cogito.ModeHookInteractive)
	if !interactiveCoord.CoverageGap {
		t.Fatalf("Claude ModeHookInteractive coordinator must report CoverageGap=true: %+v", interactiveCoord)
	}
}

func TestClaudeTurnObserver_OpenForwardsConfigTurnObserver(t *testing.T) {
	ctx := context.Background()
	bridge := newClaudeAdapterBridge(t, false)
	tr := &mockTransport{
		turnHandler: func(req TurnRequest) (TurnStream, error) {
			return newMockTurnStream(
				TurnEvent{Type: "system", Subtype: "init", SessionID: req.SessionID},
				TurnEvent{Type: "result", Text: "ok"},
			), nil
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
	defer func() { _ = hd.Close() }()

	cid, err := hd.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-open", "member:w-open"},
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

func TestClaudeTurnObserver_SystemInitErrorSetsLastError(t *testing.T) {
	ctx := context.Background()
	bridge := newClaudeAdapterBridge(t, false)
	tr := &mockTransport{
		turnHandler: func(req TurnRequest) (TurnStream, error) {
			return newMockTurnStream(
				TurnEvent{
					Type:         "system",
					Subtype:      "init",
					SessionID:    req.SessionID,
					IsError:      true,
					ErrorMessage: "claude init failed",
				},
			), nil
		},
	}

	drv := New(tr, WithConfig(harness.Config{DataDir: t.TempDir()}), WithTurnObserver(bridge.sink))
	defer func() { _ = drv.Close() }()

	convID, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-syserr", "member:w-syserr"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: convID,
		Prompt:    "init error check",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage: %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, convID, true); err != nil {
		t.Fatalf("WaitForConversationFullyIdle: %v", err)
	}
	// Wait until pumpTurnStream clears st.running too so trailing EOF suppression is exercised.
	if _, err := drv.WaitForConversationFullyIdle(ctx, convID, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(false): %v", err)
	}

	snap, err := drv.GetCascadeTrajectory(ctx, convID)
	if err != nil {
		t.Fatalf("GetCascadeTrajectory: %v", err)
	}
	if snap.LastError != "claude init failed" {
		t.Fatalf("LastError = %q, want %q", snap.LastError, "claude init failed")
	}

	raw, adapted, errs := bridge.snapshot()
	if len(errs) != 0 {
		t.Fatalf("adapter/observer errors: %v", errs)
	}
	if len(raw) != 2 || raw[0].Kind != harness.TurnEventTurnStart ||
		raw[1].Kind != harness.TurnEventSystem || !raw[1].IsError || raw[1].Subtype != "init" || raw[1].ErrorClass != "system_error" {
		t.Fatalf("raw events = %+v, want [turn_start, system{init, IsError:true}]", raw)
	}
	if len(adapted) != 2 || adapted[0].Phase != contract.PhasePreTurn || adapted[1].Phase != contract.PhaseFailed {
		t.Fatalf("adapted = %+v, want [pre_turn, failed]", adapted)
	}
}
