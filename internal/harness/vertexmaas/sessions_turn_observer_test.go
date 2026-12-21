package vertexmaas_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/harness/vertexmaas"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

type staticTestTokenSource string

func (s staticTestTokenSource) Token(context.Context) (string, error) { return string(s), nil }

func newVertexTurnTestDriver(t *testing.T, handler http.HandlerFunc, obs harness.TurnEventSink) (*vertexmaas.Driver, func()) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Setenv(vertexmaas.EnvVertexMaaSEndpoint, srv.URL)
	t.Setenv(vertexmaas.EnvVertexMaaSModel, "openai/gpt-oss-120b-maas")
	cfg := harness.Config{
		Host:         harness.HostVertexMaaS,
		TurnObserver: obs,
	}
	drv := vertexmaas.New(
		staticTestTokenSource("fake-adc-token"),
		vertexmaas.WithConfig(cfg),
		vertexmaas.WithEndpoint(srv.URL),
		vertexmaas.WithHTTPClient(srv.Client()),
	)
	return drv, func() {
		_ = drv.Close()
		srv.Close()
	}
}

func TestVertexMaaSDriver_TurnObserverLifecycleAndPrivacy(t *testing.T) {
	ctx := context.Background()

	var (
		mu     sync.Mutex
		events []harness.DriverTurnEvent
	)
	record := func(ev harness.DriverTurnEvent) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}
	snapshotEvents := func() []harness.DriverTurnEvent {
		mu.Lock()
		defer mu.Unlock()
		out := make([]harness.DriverTurnEvent, len(events))
		copy(out, events)
		return out
	}

	var mode atomic.Int32 // 0=ok, 1=429, 2=500, 3=slow-block
	blockCh := make(chan struct{})
	startedSlow := make(chan struct{}, 1)

	drv, cleanup := newVertexTurnTestDriver(t, func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 1:
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"rate limit exceeded for secret-canary-alice@example.com /private/key"}}`))
		case 2:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":{"message":"internal boom secret-canary-bob@example.com /etc/shadow"}}`))
		case 3:
			select {
			case startedSlow <- struct{}{}:
			default:
			}
			select {
			case <-blockCh:
			case <-r.Context().Done():
			}
		default:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{"message": map[string]any{"role": "assistant", "content": "secret-reply-never-in-turn-event"}},
				},
			})
		}
	}, record)
	defer cleanup()

	cid, err := drv.StartCascade(ctx, lsclient.StartCascadeParams{
		RequestedModel: "openai/gpt-oss-120b-maas",
		Tags:           []string{"nexum-swarm:swm-vmaas-1", "member:worker-v1"},
	})
	if err != nil {
		t.Fatalf("StartCascade: %v", err)
	}

	// 1. Clean turn: session_start -> turn_start -> result.
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: cid,
		Prompt:    "secret-prompt-alice@example.com",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage(ok): %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(ok): %v", err)
	}

	// 2. HTTP 429 rate-limit turn -> turn_start -> rate_limit (privacy-scrubbed).
	mode.Store(1)
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: cid,
		Prompt:    "second turn",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage(429): %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(429): %v", err)
	}

	// 3. HTTP 500 error turn -> turn_start -> error (privacy-scrubbed).
	mode.Store(2)
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: cid,
		Prompt:    "third turn",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage(500): %v", err)
	}
	if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(500): %v", err)
	}

	// 4. Cancel mid-flight turn -> single TurnEventCanceled (never double-emitted).
	mode.Store(3)
	if err := drv.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID: cid,
		Prompt:    "fourth slow turn",
	}); err != nil {
		t.Fatalf("SendUserCascadeMessage(slow): %v", err)
	}
	select {
	case <-startedSlow:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for slow request to start")
	}
	if err := drv.CancelCascadeInvocation(ctx, cid, true); err != nil {
		t.Fatalf("CancelCascadeInvocation: %v", err)
	}
	close(blockCh)
	if _, err := drv.WaitForConversationFullyIdle(ctx, cid, false); err != nil {
		t.Fatalf("WaitForConversationFullyIdle(cancel): %v", err)
	}

	got := snapshotEvents()
	wantKinds := []string{
		harness.TurnEventSessionStart,
		harness.TurnEventTurnStart,
		harness.TurnEventResult,
		harness.TurnEventTurnStart,
		harness.TurnEventRateLimit,
		harness.TurnEventTurnStart,
		harness.TurnEventError,
		harness.TurnEventTurnStart,
		harness.TurnEventCanceled,
	}
	if len(got) != len(wantKinds) {
		t.Fatalf("event count=%d, want %d: %+v", len(got), len(wantKinds), got)
	}
	for i, wk := range wantKinds {
		if got[i].Kind != wk {
			t.Fatalf("event[%d].Kind=%q, want %q (all=%+v)", i, got[i].Kind, wk, got)
		}
		if got[i].Host != harness.HostVertexMaaS || got[i].SwarmID != "swm-vmaas-1" || got[i].MemberName != "worker-v1" {
			t.Fatalf("event[%d] identity mismatch: %+v", i, got[i])
		}
	}
	if got[4].Signal != "quota_exhausted" || !got[4].IsError || got[4].ErrorClass != "rate_limit" {
		t.Fatalf("expected rate_limit classification, got %+v", got[4])
	}

	// Privacy guard: zero canary prompt/reply/error text may appear in emitted events.
	rawJSON, _ := json.Marshal(got)
	for _, secret := range []string{"secret-prompt", "secret-reply", "secret-canary", "alice@example.com", "bob@example.com", "/etc/shadow", "/private/key"} {
		if strings.Contains(string(rawJSON), secret) {
			t.Fatalf("privacy leak: found %q in DriverTurnEvents: %s", secret, string(rawJSON))
		}
	}

	// End-to-end Manager ingestion: feed every captured event into swarm.Manager.ObserveHarnessTurnEventSync.
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer mgr.Close()
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC), "boot-vmaas-ingest")
	if _, err := mgr.EnableTurnLoop(ctx, swarm.TurnLoopConfig{
		DBPath:           filepath.Join(dir, "tl-vmaas.sqlite"),
		Clock:            clk,
		HostRuntime:      contract.RuntimeVertexMaaS,
		DriverHooksWired: true,
		DisableAutoHooks: true,
	}); err != nil {
		t.Fatalf("EnableTurnLoop(vertexmaas): %v", err)
	}
	swSnap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "VertexMaaS TurnObserver Swarm",
		GoalPurpose:       "Verify live VertexMaaS TurnObserver ingestion",
		CoordinatorConvID: "conv-vmaas-coord",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	for _, ev := range got {
		ev.SwarmID = swSnap.SwarmID
		ev.MemberName = "coordinator"
		ev.ConversationID = "conv-vmaas-coord"
		outcomes, iErr := mgr.ObserveHarnessTurnEventSync(ctx, ev)
		if iErr != nil || len(outcomes) != 1 || outcomes[0].Err != nil || !outcomes[0].Normalized.Emitted {
			t.Fatalf("ObserveHarnessTurnEventSync(%s): outcomes=%+v err=%v", ev.Kind, outcomes, iErr)
		}
	}
	if err := mgr.TurnLoopEvidence().AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews: %v", err)
	}
}
