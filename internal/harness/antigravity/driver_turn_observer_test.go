package antigravity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

type agAdapterBridge struct {
	mu       sync.Mutex
	raw      []harness.DriverTurnEvent
	adapted  []contract.TurnEvent
	adapters map[string]*cogito.AntigravityAdapter
	obs      *cogito.Observer
	drv      *Driver
	reenter  bool
	reenterN atomic.Int64
	errs     []error
}

func newAGAdapterBridge(t *testing.T, reenter bool) *agAdapterBridge {
	t.Helper()
	return &agAdapterBridge{
		adapters: make(map[string]*cogito.AntigravityAdapter),
		obs:      cogito.NewObserver(cogito.ObserverConfig{}),
		reenter:  reenter,
	}
}

func agDriverNativeEventID(swarmID, memberName, convID, turnID, kind, callOrItemID string) string {
	swarmID = strings.TrimSpace(swarmID)
	memberName = strings.TrimSpace(memberName)
	convID = strings.TrimSpace(convID)
	turnID = strings.TrimSpace(turnID)
	kind = strings.ToLower(strings.TrimSpace(kind))
	callOrItemID = strings.TrimSpace(callOrItemID)
	if swarmID == "" || memberName == "" || kind == "" {
		return ""
	}
	if turnID == "" && callOrItemID == "" && kind != "session_start" {
		return ""
	}
	base := fmt.Sprintf("driver:antigravity:%s:%s:%s:%s:%s", swarmID, memberName, convID, turnID, kind)
	if callOrItemID != "" {
		return base + ":" + callOrItemID
	}
	return base
}

func toAGRawEvent(ev harness.DriverTurnEvent) cogito.AntigravityRawEvent {
	swarmID := firstNonEmpty(ev.SwarmID, "swm-default")
	member := firstNonEmpty(ev.MemberName, "worker-default")
	return cogito.AntigravityRawEvent{
		RawMetadata: cogito.RawMetadata{
			NativeEventID:   agDriverNativeEventID(swarmID, member, ev.ConversationID, ev.TurnID, ev.Kind, ev.CallOrItemID),
			LogicalTurnID:   ev.TurnID,
			ObservedAtUTC:   ev.ObservedAtUTC,
			Signal:          ev.Signal,
			RawErrorMessage: ev.ErrorClass,
		},
		Kind:               ev.Kind,
		VerifiedCheckpoint: ev.VerifiedCheckpoint,
	}
}

func (b *agAdapterBridge) sink(ev harness.DriverTurnEvent) {
	if b.reenter && b.drv != nil {
		_ = b.drv.DriverMeta()
		_ = b.drv.SupportsContextCompact(ev.ConversationID)
		b.reenterN.Add(1)
	}

	b.mu.Lock()
	b.raw = append(b.raw, ev)
	swarmID := firstNonEmpty(ev.SwarmID, "swm-default")
	member := firstNonEmpty(ev.MemberName, "worker-default")
	key := swarmID + "|" + member + "|" + ev.ConversationID
	ad, ok := b.adapters[key]
	if !ok {
		ad = cogito.NewAntigravityAdapter(cogito.StreamIdentity{
			Runtime:            contract.RuntimeAntigravity,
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
	res, err := ad.AdaptAndObserve(context.Background(), b.obs, toAGRawEvent(ev))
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

func (b *agAdapterBridge) snapshot() ([]harness.DriverTurnEvent, []contract.TurnEvent, []error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]harness.DriverTurnEvent(nil), b.raw...),
		append([]contract.TurnEvent(nil), b.adapted...),
		append([]error(nil), b.errs...)
}

func TestAntigravityTurnObserver_LifecycleAndNoDuplicatePostTurn(t *testing.T) {
	ctx := context.Background()
	var waitCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/exa.language_server_pb.LanguageServerService/StartCascade":
			_, _ = w.Write([]byte(`{"cascadeId":"ag-conv-1"}`))
		case "/exa.language_server_pb.LanguageServerService/SendUserCascadeMessage":
			_, _ = w.Write([]byte(`{}`))
		case "/exa.language_server_pb.LanguageServerService/WaitForConversationFullyIdle":
			if waitCalls.Add(1) == 1 {
				// First wait returns timedOut=true -> must NOT emit trajectory_idle yet.
				_, _ = w.Write([]byte(`{"timedOut":true}`))
				return
			}
			_, _ = w.Write([]byte(`{"timedOut":false}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()

	bridge := newAGAdapterBridge(t, true)
	hd, err := Open(ctx, harness.Config{
		Endpoint:     srv.URL,
		AuthToken:    "csrf-test",
		TurnObserver: bridge.sink,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	drv := hd.(*Driver)
	bridge.drv = drv
	defer func() { _ = drv.Close() }()

	cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-ag-1", "member:ag-w1"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "run task"}); err != nil {
		t.Fatalf("SendUserCascadeMessage: %v", err)
	}
	// First wait times out (still running).
	if timedOut, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil || !timedOut {
		t.Fatalf("first WaitForConversationFullyIdle = (%v, %v), want (true, nil)", timedOut, err)
	}
	// Second wait completes idle -> emits trajectory_idle once.
	if timedOut, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil || timedOut {
		t.Fatalf("second WaitForConversationFullyIdle = (%v, %v), want (false, nil)", timedOut, err)
	}
	// Third repeated wait on idle conversation -> must NOT duplicate trajectory_idle!
	if timedOut, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil || timedOut {
		t.Fatalf("third WaitForConversationFullyIdle = (%v, %v), want (false, nil)", timedOut, err)
	}

	raw, adapted, errs := bridge.snapshot()
	if len(errs) != 0 {
		t.Fatalf("adapter/observer errors: %v", errs)
	}
	if bridge.reenterN.Load() == 0 {
		t.Fatalf("expected off-lock re-entry calls inside sink")
	}

	wantKinds := []string{
		harness.TurnEventSessionStart,
		harness.TurnEventSendMessage,
		harness.TurnEventTrajectoryIdle,
	}
	if len(raw) != len(wantKinds) {
		t.Fatalf("raw events = %d (%+v), want %v", len(raw), raw, wantKinds)
	}
	for i, wk := range wantKinds {
		if raw[i].Kind != wk || raw[i].Host != harness.HostAntigravity || raw[i].ConversationID != cid || raw[i].SwarmID != "swm-ag-1" || raw[i].MemberName != "ag-w1" {
			t.Fatalf("raw[%d] = %+v, want kind=%q", i, raw[i], wk)
		}
	}
	wantPhases := []contract.TurnPhase{
		contract.PhaseStartup,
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
	}
	stats := bridge.obs.Stats()
	if stats.CommittedEvents != 3 || stats.DuplicatesSuppressed != 0 || stats.ExtraLLMCalls != 0 {
		t.Fatalf("observer stats = %+v", stats)
	}
}

func TestAntigravityTurnObserver_ErrorsCancelCloseAndDeadlineBoundaries(t *testing.T) {
	ctx := context.Background()
	var sendMode atomic.Int32
	var waitErr atomic.Bool
	sendStartedCh := make(chan struct{}, 2)
	sendReleaseCh := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/exa.language_server_pb.LanguageServerService/StartCascade":
			_, _ = w.Write([]byte(`{"cascadeId":"ag-err-1"}`))
		case "/exa.language_server_pb.LanguageServerService/SendUserCascadeMessage":
			switch sendMode.Load() {
			case 1:
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"error":"429 rate limit exceeded"}`))
			case 2:
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"error":"internal server failure at /home/user/secret"}`))
			case 3:
				select {
				case sendStartedCh <- struct{}{}:
				default:
				}
				select {
				case <-sendReleaseCh:
				case <-r.Context().Done():
					return
				}
				_, _ = w.Write([]byte(`{}`))
			default:
				_, _ = w.Write([]byte(`{}`))
			}
		case "/exa.language_server_pb.LanguageServerService/WaitForConversationFullyIdle":
			if waitErr.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"error":"trajectory crashed OOM"}`))
				return
			}
			_, _ = w.Write([]byte(`{"timedOut":false}`))
		case "/exa.language_server_pb.LanguageServerService/CancelCascadeInvocation":
			_, _ = w.Write([]byte(`{}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()

	bridge := newAGAdapterBridge(t, false)
	drv := New(lsclient.New(srv.URL, "csrf-test"), WithTurnObserver(bridge.sink))

	cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		Tags: []string{"nexum-swarm:swm-ag-err", "member:ag-err"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}

	// 1. SendUserCascadeMessage 429 rate-limit.
	sendMode.Store(1)
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "rl"}); err == nil {
		t.Fatalf("expected 429 error")
	}

	// 2. SendUserCascadeMessage 500 error.
	sendMode.Store(2)
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "fail"}); err == nil {
		t.Fatalf("expected 500 error")
	}

	// 3a. Pre-canceled context returns context.Canceled without emitting pre_turn.
	sendMode.Store(0)
	preCtx, preCancel := context.WithCancel(ctx)
	preCancel()
	if err := drv.SendUserCascadeMessage(preCtx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "pre-canceled"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on pre-canceled ctx, got %v", err)
	}

	// 3b. Context canceled while SendUserCascadeMessage RPC is in-flight -> [pre_turn, trajectory_cancelled].
	sendMode.Store(3)
	cctx, cancel := context.WithCancel(ctx)
	sendErrCh := make(chan error, 1)
	go func() {
		sendErrCh <- drv.SendUserCascadeMessage(cctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "cancel-inflight"})
	}()
	<-sendStartedCh
	cancel()
	if err := <-sendErrCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on in-flight cancel, got %v", err)
	}
	close(sendReleaseCh)
	sendMode.Store(0)

	// 4. Active turn + CancelCascadeInvocation -> emits canceled; trailing WaitForConversationFullyIdle emits nothing.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "cancel-active"}); err != nil {
		t.Fatalf("SendUserCascadeMessage: %v", err)
	}
	if err := drv.CancelCascadeInvocation(ctx, cid, false); err != nil {
		t.Fatalf("CancelCascadeInvocation: %v", err)
	}
	// Cancel again on idle session -> zero duplicate canceled!
	if err := drv.CancelCascadeInvocation(ctx, cid, false); err != nil {
		t.Fatalf("CancelCascadeInvocation(idle): %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(after cancel): %v", err)
	}

	// 5. WaitForConversationFullyIdle returns server error -> emits trajectory_error (oom).
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "wait-fail"}); err != nil {
		t.Fatalf("SendUserCascadeMessage: %v", err)
	}
	waitErr.Store(true)
	if _, err := drv.WaitForConversationFullyIdle(ctx, cid, true); err == nil {
		t.Fatalf("expected wait error")
	}
	waitErr.Store(false)

	// 6. Active turn interrupted by Driver.Close() -> emits trajectory_cancelled once.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "close-active"}); err != nil {
		t.Fatalf("SendUserCascadeMessage: %v", err)
	}
	if err := drv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := drv.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	raw, adapted, errs := bridge.snapshot()
	if len(errs) != 0 {
		t.Fatalf("adapter/observer errors: %v", errs)
	}
	wantKinds := []string{
		harness.TurnEventSessionStart,     // startup
		harness.TurnEventSendMessage,      // turn-1 start
		harness.TurnEventTrajectoryError,  // turn-1 429
		harness.TurnEventSendMessage,      // turn-2 start
		harness.TurnEventTrajectoryError,  // turn-2 500
		harness.TurnEventSendMessage,      // turn-3 start
		harness.TurnEventTrajectoryCancel, // turn-3 ctx canceled in-flight
		harness.TurnEventSendMessage,      // turn-4 start
		harness.TurnEventTrajectoryCancel, // turn-4 cancel (idle cancel + wait suppressed)
		harness.TurnEventSendMessage,      // turn-5 start
		harness.TurnEventTrajectoryError,  // turn-5 wait OOM error
		harness.TurnEventSendMessage,      // turn-6 start
		harness.TurnEventTrajectoryCancel, // turn-6 Close()
	}
	if len(raw) != len(wantKinds) {
		t.Fatalf("raw = %d (%+v), want %d (%v)", len(raw), raw, len(wantKinds), wantKinds)
	}
	for i, wk := range wantKinds {
		if raw[i].Kind != wk {
			t.Fatalf("raw[%d].Kind = %q, want %q", i, raw[i].Kind, wk)
		}
	}
	if raw[2].Signal != "quota_exhausted" || raw[2].ErrorClass != "rate_limit" {
		t.Fatalf("429 event = %+v", raw[2])
	}
	if raw[10].Signal != "oom" || raw[10].ErrorClass != "oom" {
		t.Fatalf("OOM event = %+v", raw[10])
	}
	if len(adapted) != len(wantKinds) || adapted[len(adapted)-1].Phase != contract.PhaseInterrupted {
		t.Fatalf("adapted mismatch: len=%d", len(adapted))
	}
}

func TestAntigravityTurnObserver_ConcurrentWorkersDedupePrivacyAndHonestGap(t *testing.T) {
	ctx := context.Background()
	sentinels := []string{
		"PRIVATE_AG_PROMPT_99",
		"/home/user/private/ag_secret.key",
		"Bearer tok_ag_secret_123",
	}

	var convSeq atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/exa.language_server_pb.LanguageServerService/StartCascade":
			id := fmt.Sprintf("ag-conc-%d", convSeq.Add(1))
			_ = json.NewEncoder(w).Encode(map[string]string{"cascadeId": id})
		case "/exa.language_server_pb.LanguageServerService/SendUserCascadeMessage":
			_, _ = w.Write([]byte(`{}`))
		case "/exa.language_server_pb.LanguageServerService/WaitForConversationFullyIdle":
			_, _ = w.Write([]byte(`{"timedOut":false}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()

	var mu sync.Mutex
	var captured []harness.DriverTurnEvent
	drv := New(lsclient.New(srv.URL, "csrf-test"), WithTurnObserver(func(ev harness.DriverTurnEvent) {
		mu.Lock()
		captured = append(captured, ev)
		mu.Unlock()
	}))
	defer func() { _ = drv.Close() }()

	type spec struct{ swarm, member string }
	workers := []spec{
		{"swm-ag-A", "w1"}, {"swm-ag-A", "w2"}, {"swm-ag-A", "w3"},
		{"swm-ag-B", "w1"}, {"swm-ag-B", "w2"}, {"swm-ag-B", "w3"},
	}

	convToSpec := make(map[string]spec)
	var mapMu sync.Mutex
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
			mapMu.Lock()
			convToSpec[cid] = sp
			mapMu.Unlock()
			for turn := 0; turn < 2; turn++ {
				if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
					CascadeID: cid,
					Prompt:    sentinels[0] + " " + sentinels[1] + " " + sentinels[2],
				}); err != nil {
					t.Errorf("SendUserCascadeMessage(%v,%d): %v", sp, turn, err)
					return
				}
				if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
					t.Errorf("WaitForConversationFullyIdle(%v,%d): %v", sp, turn, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	// 6 workers * (1 session_start + 2*(send_cascade_message + trajectory_idle)) = 30 unique events.
	mu.Lock()
	events := append([]harness.DriverTurnEvent(nil), captured...)
	mu.Unlock()
	if len(events) != 30 {
		t.Fatalf("captured events = %d, want 30", len(events))
	}

	obs := cogito.NewObserver(cogito.ObserverConfig{})
	adapters := make(map[string]*cogito.AntigravityAdapter)
	normalized := make([]contract.TurnEvent, 0, len(events))
	for _, ev := range events {
		sp, ok := convToSpec[ev.ConversationID]
		if !ok || ev.SwarmID != sp.swarm || ev.MemberName != sp.member {
			t.Fatalf("scope mismatch: %+v vs %+v", ev, sp)
		}
		key := ev.SwarmID + "|" + ev.MemberName + "|" + ev.ConversationID
		ad, ok := adapters[key]
		if !ok {
			ad = cogito.NewAntigravityAdapter(cogito.StreamIdentity{
				Runtime:            contract.RuntimeAntigravity,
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
		res, err := ad.Normalize(toAGRawEvent(ev))
		if err != nil || !res.Emitted {
			t.Fatalf("Normalize(%+v): res=%+v err=%v", ev, res, err)
		}
		if err := cogito.ValidateTurnEventPrivacy(res.Event); err != nil {
			t.Fatalf("ValidateTurnEventPrivacy: %v", err)
		}
		if res.Event.Phase == contract.PhaseCheckpoint {
			t.Fatalf("Antigravity must never fabricate PhaseCheckpoint: %+v", res.Event)
		}
		normalized = append(normalized, res.Event)
	}

	rawJSON, _ := json.Marshal(events)
	normJSON, _ := json.Marshal(normalized)
	for _, s := range sentinels {
		if strings.Contains(string(rawJSON), s) || strings.Contains(string(normJSON), s) {
			t.Fatalf("sentinel %q leaked into emitted events", s)
		}
	}

	// Concurrent 4x duplicate delivery dedupe.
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
	if stats.CommittedEvents != 30 || stats.DuplicatesSuppressed != uint64(30*(replayWorkers-1)) || stats.ExtraLLMCalls != 0 {
		t.Fatalf("observer stats = %+v", stats)
	}

	// Honest Revision 5 coverage gap: Antigravity driver lacks native mid-turn
	// tool failure streaming, so SupportsFailure MUST stay false and CoverageGap true.
	workerDriver := cogito.HonestCoverageStatus(contract.RuntimeAntigravity, contract.RoleWorker, cogito.ModeDriver)
	if !workerDriver.CoverageGap || workerDriver.SupportsFailure || !workerDriver.SupportsPreTurn || !workerDriver.SupportsPostTurn || !workerDriver.SupportsCancel || workerDriver.GapReason != contract.ReasonCoverageGap {
		t.Fatalf("Antigravity ModeDriver coverage must preserve honest mid-turn failure gap: %+v", workerDriver)
	}
	interactiveCoord := cogito.HonestCoverageStatus(contract.RuntimeAntigravity, contract.RoleCoordinator, cogito.ModeHookInteractive)
	if !interactiveCoord.CoverageGap {
		t.Fatalf("Antigravity ModeHookInteractive must report CoverageGap=true: %+v", interactiveCoord)
	}
}

func TestAntigravityTurnObserver_ReworkRaceInvariants(t *testing.T) {
	ctx := context.Background()

	t.Run("close_during_inflight_send_no_post_close_emission", func(t *testing.T) {
		for _, failRPC := range []bool{false, true} {
			entered := make(chan struct{})
			release := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/exa.language_server_pb.LanguageServerService/StartCascade":
					_, _ = w.Write([]byte(`{"cascadeId":"ag-race-close"}`))
				case "/exa.language_server_pb.LanguageServerService/SendUserCascadeMessage":
					close(entered)
					<-release
					if failRPC {
						w.WriteHeader(http.StatusInternalServerError)
						_, _ = w.Write([]byte(`{"error":"rpc boom"}`))
						return
					}
					_, _ = w.Write([]byte(`{}`))
				default:
					_, _ = w.Write([]byte(`{}`))
				}
			}))

			bridge := newAGAdapterBridge(t, false)
			drv := New(lsclient.New(srv.URL, "csrf-test"), WithTurnObserver(bridge.sink))
			cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-ag-rc", "member:w1"}})
			if err != nil {
				srv.Close()
				t.Fatalf("StartCascade: %v", err)
			}

			sendDone := make(chan error, 1)
			go func() {
				sendDone <- drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "inflight"})
			}()
			<-entered

			if err := drv.Close(); err != nil {
				close(release)
				srv.Close()
				t.Fatalf("Close: %v", err)
			}
			rawAtClose, _, _ := bridge.snapshot()
			close(release)
			<-sendDone
			srv.Close()

			rawAfter, adaptedAfter, errs := bridge.snapshot()
			if len(errs) != 0 {
				t.Fatalf("failRPC=%v adapter errs: %v", failRPC, errs)
			}
			// Must emit [session_start, send_cascade_message, trajectory_cancelled] BEFORE Close returns
			// and ZERO events after Close returns.
			if len(rawAtClose) != 3 || len(rawAfter) != 3 {
				t.Fatalf("failRPC=%v post-close leak or stranded turn: atClose=%+v after=%+v", failRPC, rawAtClose, rawAfter)
			}
			if rawAfter[1].Kind != harness.TurnEventSendMessage || rawAfter[2].Kind != harness.TurnEventTrajectoryCancel || adaptedAfter[2].Phase != contract.PhaseInterrupted {
				t.Fatalf("failRPC=%v unexpected sequence: raw=%+v adapted=%+v", failRPC, rawAfter, adaptedAfter)
			}
		}
	})

	t.Run("cancel_and_wait_during_inflight_send_no_inversion", func(t *testing.T) {
		for _, mode := range []string{"cancel", "wait"} {
			entered := make(chan struct{})
			release := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/exa.language_server_pb.LanguageServerService/StartCascade":
					_, _ = w.Write([]byte(`{"cascadeId":"ag-race-inv"}`))
				case "/exa.language_server_pb.LanguageServerService/SendUserCascadeMessage":
					close(entered)
					<-release
					_, _ = w.Write([]byte(`{}`))
				case "/exa.language_server_pb.LanguageServerService/WaitForConversationFullyIdle":
					_, _ = w.Write([]byte(`{"timedOut":false}`))
				default:
					_, _ = w.Write([]byte(`{}`))
				}
			}))

			bridge := newAGAdapterBridge(t, false)
			drv := New(lsclient.New(srv.URL, "csrf-test"), WithTurnObserver(bridge.sink))
			cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-ag-inv", "member:w1"}})
			if err != nil {
				srv.Close()
				t.Fatalf("StartCascade: %v", err)
			}

			sendDone := make(chan error, 1)
			go func() {
				sendDone <- drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "inflight"})
			}()
			<-entered

			if mode == "cancel" {
				if err := drv.CancelCascadeInvocation(ctx, cid, false); err != nil {
					close(release)
					srv.Close()
					t.Fatalf("Cancel: %v", err)
				}
			} else {
				if timedOut, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil || timedOut {
					close(release)
					srv.Close()
					t.Fatalf("Wait: timedOut=%v err=%v", timedOut, err)
				}
			}
			close(release)
			if err := <-sendDone; err != nil {
				srv.Close()
				t.Fatalf("Send: %v", err)
			}
			_ = drv.Close()
			srv.Close()

			raw, _, errs := bridge.snapshot()
			if len(errs) != 0 || len(raw) != 3 {
				t.Fatalf("mode=%s events=%+v errs=%v", mode, raw, errs)
			}
			wantTerm := harness.TurnEventTrajectoryCancel
			if mode == "wait" {
				wantTerm = harness.TurnEventTrajectoryIdle
			}
			if raw[1].Kind != harness.TurnEventSendMessage || raw[2].Kind != wantTerm || raw[1].TurnID != raw[2].TurnID {
				t.Fatalf("mode=%s inverted or mismatched turn IDs: %+v", mode, raw)
			}
		}
	})

	t.Run("overlapping_send_on_active_cascade_closes_prior_turn", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/exa.language_server_pb.LanguageServerService/StartCascade":
				_, _ = w.Write([]byte(`{"cascadeId":"ag-overlap"}`))
			case "/exa.language_server_pb.LanguageServerService/WaitForConversationFullyIdle":
				_, _ = w.Write([]byte(`{"timedOut":false}`))
			default:
				_, _ = w.Write([]byte(`{}`))
			}
		}))
		defer srv.Close()

		bridge := newAGAdapterBridge(t, false)
		drv := New(lsclient.New(srv.URL, "csrf-test"), WithTurnObserver(bridge.sink))
		defer func() { _ = drv.Close() }()

		cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{Tags: []string{"nexum-swarm:swm-ag-ov", "member:w1"}})
		if err != nil {
			t.Fatalf("StartCascade: %v", err)
		}
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "turn 1"}); err != nil {
			t.Fatalf("Send(1): %v", err)
		}
		// Overlapping Turn 2 before Turn 1 finishes must close Turn 1 cleanly.
		if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{CascadeID: cid, Prompt: "turn 2"}); err != nil {
			t.Fatalf("Send(2): %v", err)
		}
		if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
			t.Fatalf("Wait: %v", err)
		}

		raw, _, errs := bridge.snapshot()
		if len(errs) != 0 {
			t.Fatalf("adapter errs: %v", errs)
		}
		want := []struct {
			kind   string
			turnID string
		}{
			{harness.TurnEventSessionStart, ""},
			{harness.TurnEventSendMessage, "turn-1"},
			{harness.TurnEventTrajectoryCancel, "turn-1"},
			{harness.TurnEventSendMessage, "turn-2"},
			{harness.TurnEventTrajectoryIdle, "turn-2"},
		}
		if len(raw) != len(want) {
			t.Fatalf("raw len=%d (%+v), want %d", len(raw), raw, len(want))
		}
		for i, w := range want {
			if raw[i].Kind != w.kind || raw[i].TurnID != w.turnID {
				t.Fatalf("raw[%d] = (%s,%s), want (%s,%s)", i, raw[i].Kind, raw[i].TurnID, w.kind, w.turnID)
			}
		}
	})
}
