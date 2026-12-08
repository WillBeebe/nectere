package server

import (
	"bytes"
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
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
)

type convMetaMockLS struct {
	stubLS
	mu        sync.Mutex
	getTraj   func(ctx context.Context, cascadeID string) (*lsclient.TrajectorySnapshot, error)
	getAll    func(ctx context.Context) (map[string]lsclient.TrajectorySummary, error)
	trajCalls int32
	allCalls  int32
}

func (m *convMetaMockLS) GetCascadeTrajectory(ctx context.Context, cascadeID string) (*lsclient.TrajectorySnapshot, error) {
	atomic.AddInt32(&m.trajCalls, 1)
	if m.getTraj != nil {
		return m.getTraj(ctx, cascadeID)
	}
	return &lsclient.TrajectorySnapshot{
		CascadeID:    cascadeID,
		TrajectoryID: "traj-" + cascadeID,
		Status:       "CASCADE_RUN_STATUS_IDLE",
		StepCount:    3,
	}, nil
}

func (m *convMetaMockLS) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	atomic.AddInt32(&m.allCalls, 1)
	if m.getAll != nil {
		return m.getAll(ctx)
	}
	return nil, nil
}

func postConvMetadata(t *testing.T, handler http.Handler, token, convID string) (int, map[string]any) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"conversationId": convID})
	req := httptest.NewRequest(http.MethodPost, "/_sidecar/get-conversation-metadata", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Sidecar-Token", token)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func TestConvMeta_ResponseTooLargeSentinel(t *testing.T) {
	const limit = 32 << 20
	var calls atomic.Int32
	var sendTooLarge atomic.Bool

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		prefix := `{"status":"CASCADE_RUN_STATUS_IDLE","trajectory":{"trajectoryId":"`
		suffix := `","steps":[]}}`
		if sendTooLarge.Load() {
			// Total length = limit + 1 bytes -> must trigger ErrResponseTooLarge without retry.
			padLen := (limit + 1) - len(prefix) - len(suffix)
			_, _ = w.Write([]byte(prefix))
			_, _ = w.Write(bytes.Repeat([]byte("a"), padLen))
			_, _ = w.Write([]byte(suffix))
			return
		}
		// Exact limit bytes -> must succeed without ErrResponseTooLarge.
		padLen := limit - len(prefix) - len(suffix)
		_, _ = w.Write([]byte(prefix))
		_, _ = w.Write(bytes.Repeat([]byte("b"), padLen))
		_, _ = w.Write([]byte(suffix))
	}))
	defer ts.Close()

	cl := lsclient.New(ts.URL, "csrf")

	snap, err := cl.GetCascadeTrajectory(context.Background(), "conv-exact")
	if err != nil {
		t.Fatalf("expected exact 32 MiB response to succeed, got err=%v", err)
	}
	if len(snap.TrajectoryID) == 0 {
		t.Fatalf("expected non-empty trajectoryId")
	}

	calls.Store(0)
	sendTooLarge.Store(true)
	_, err = cl.GetCascadeTrajectory(context.Background(), "conv-too-large")
	if !errors.Is(err, lsclient.ErrResponseTooLarge) {
		t.Fatalf("expected ErrResponseTooLarge, got %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected ErrResponseTooLarge not to retry (1 call), got %d calls", got)
	}
}

func TestConvMeta_SingleflightCoalescing(t *testing.T) {
	gate := make(chan struct{})
	var started atomic.Int32
	mock := &convMetaMockLS{
		getTraj: func(ctx context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
			started.Add(1)
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return &lsclient.TrajectorySnapshot{
				CascadeID:    cid,
				TrajectoryID: "traj-sf",
				Status:       "CASCADE_RUN_STATUS_RUNNING",
				StepCount:    7,
			}, nil
		},
	}

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      "tok",
		LS:         mock,
	})
	h := srv.Handler()

	const n = 16
	var wg sync.WaitGroup
	wg.Add(n)
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			code, out := postConvMetadata(t, h, "tok", "conv-sf")
			if code != http.StatusOK || out["conversationId"] != "conv-sf" {
				errs <- fmt.Errorf("unexpected response code=%d out=%+v", code, out)
			}
		}()
	}

	// Wait until the single leader RPC has entered getTraj, then release it.
	deadline := time.Now().Add(2 * time.Second)
	for started.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	// Give remaining goroutines a brief moment to join the inflight flight.
	time.Sleep(25 * time.Millisecond)
	close(gate)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if got := atomic.LoadInt32(&mock.trajCalls); got != 1 {
		t.Fatalf("expected singleflight to coalesce 16 requests into 1 LS RPC, got %d", got)
	}
}

func TestConvMeta_ActiveTerminalAndNegativeTTLs(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	var mu sync.Mutex
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}

	cache := newConvMetaCache()
	cache.now = clock

	var calls int
	// 1. Active conv: 5s TTL.
	_, err := cache.getOrFetch(context.Background(), "active-1", func() bool { return false }, func(context.Context) (convMetaResult, error) {
		calls++
		return convMetaResult{Snapshot: &lsclient.TrajectorySnapshot{CascadeID: "active-1", StepCount: int32(calls)}}, nil
	})
	if err != nil || calls != 1 {
		t.Fatalf("initial fetch failed: calls=%d err=%v", calls, err)
	}
	advance(4 * time.Second)
	res, err := cache.getOrFetch(context.Background(), "active-1", func() bool { return false }, func(context.Context) (convMetaResult, error) {
		calls++
		return convMetaResult{Snapshot: &lsclient.TrajectorySnapshot{CascadeID: "active-1", StepCount: int32(calls)}}, nil
	})
	if err != nil || calls != 1 || res.Snapshot.StepCount != 1 {
		t.Fatalf("expected active cache hit at +4s, got calls=%d res=%+v err=%v", calls, res, err)
	}
	advance(1 * time.Second) // +5s total -> expired
	res, err = cache.getOrFetch(context.Background(), "active-1", func() bool { return false }, func(context.Context) (convMetaResult, error) {
		calls++
		return convMetaResult{Snapshot: &lsclient.TrajectorySnapshot{CascadeID: "active-1", StepCount: int32(calls)}}, nil
	})
	if err != nil || calls != 2 || res.Snapshot.StepCount != 2 {
		t.Fatalf("expected active cache refresh at +5s, got calls=%d res=%+v err=%v", calls, res, err)
	}

	// 2. Terminal conv: 10m TTL.
	termCalls := 0
	_, err = cache.getOrFetch(context.Background(), "term-1", func() bool { return true }, func(context.Context) (convMetaResult, error) {
		termCalls++
		return convMetaResult{Snapshot: &lsclient.TrajectorySnapshot{CascadeID: "term-1"}}, nil
	})
	if err != nil || termCalls != 1 {
		t.Fatalf("terminal initial fetch failed: calls=%d err=%v", termCalls, err)
	}
	advance(9*time.Minute + 59*time.Second)
	_, err = cache.getOrFetch(context.Background(), "term-1", func() bool { return true }, func(context.Context) (convMetaResult, error) {
		termCalls++
		return convMetaResult{Snapshot: &lsclient.TrajectorySnapshot{CascadeID: "term-1"}}, nil
	})
	if err != nil || termCalls != 1 {
		t.Fatalf("expected terminal cache hit at 9m59s, got calls=%d err=%v", termCalls, err)
	}
	advance(2 * time.Second) // >10m
	_, err = cache.getOrFetch(context.Background(), "term-1", func() bool { return true }, func(context.Context) (convMetaResult, error) {
		termCalls++
		return convMetaResult{Snapshot: &lsclient.TrajectorySnapshot{CascadeID: "term-1"}}, nil
	})
	if err != nil || termCalls != 2 {
		t.Fatalf("expected terminal cache refresh after 10m, got calls=%d err=%v", termCalls, err)
	}

	// 3. Negative cooldown: 30s TTL.
	negCalls := 0
	boom := errors.New("ls down")
	_, err = cache.getOrFetch(context.Background(), "neg-1", func() bool { return false }, func(context.Context) (convMetaResult, error) {
		negCalls++
		return convMetaResult{}, boom
	})
	if !errors.Is(err, boom) || negCalls != 1 {
		t.Fatalf("expected boom on initial negative fetch, got calls=%d err=%v", negCalls, err)
	}
	advance(29 * time.Second)
	_, err = cache.getOrFetch(context.Background(), "neg-1", func() bool { return false }, func(context.Context) (convMetaResult, error) {
		negCalls++
		return convMetaResult{Snapshot: &lsclient.TrajectorySnapshot{CascadeID: "neg-1"}}, nil
	})
	if !errors.Is(err, boom) || negCalls != 1 {
		t.Fatalf("expected negative cooldown hit at +29s, got calls=%d err=%v", negCalls, err)
	}
	advance(2 * time.Second) // +31s -> expired
	res, err = cache.getOrFetch(context.Background(), "neg-1", func() bool { return false }, func(context.Context) (convMetaResult, error) {
		negCalls++
		return convMetaResult{Snapshot: &lsclient.TrajectorySnapshot{CascadeID: "neg-1", StepCount: 9}}, nil
	})
	if err != nil || negCalls != 2 || res.Snapshot.StepCount != 9 {
		t.Fatalf("expected recovery after 30s negative cooldown, got calls=%d res=%+v err=%v", negCalls, res, err)
	}
}

func TestConvMeta_TerminalSwarmConvDetection(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(stubLS{}, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	ctx := context.Background()
	snap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Terminal TTL Swarm",
		GoalPurpose:       "test terminal ttl",
		CoordinatorConvID: "coord-term",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    dir,
		Token:      "tok",
		LS:         &convMetaMockLS{},
		Swarms:     mgr,
	})
	if srv.isTerminalSwarmConv("coord-term") {
		t.Fatalf("active swarm conv should not be terminal")
	}
	if _, err := mgr.FinishSwarm(snap.SwarmID, "coord-term", swarm.SwarmStatusCompleted); err != nil {
		t.Fatalf("FinishSwarm: %v", err)
	}
	if !srv.isTerminalSwarmConv("coord-term") {
		t.Fatalf("completed swarm conv should be detected as terminal")
	}
	if srv.isTerminalSwarmConv("unrelated-conv") {
		t.Fatalf("unrelated conv should not be detected as terminal")
	}
}

func TestConvMeta_BoundedCapacity(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	cache := newConvMetaCache()
	cache.now = func() time.Time {
		now = now.Add(time.Millisecond)
		return now
	}

	for i := 0; i < maxConvMetaCacheEntries+200; i++ {
		cid := fmt.Sprintf("conv-%04d", i)
		_, err := cache.getOrFetch(context.Background(), cid, nil, func(context.Context) (convMetaResult, error) {
			return convMetaResult{Snapshot: &lsclient.TrajectorySnapshot{CascadeID: cid}}, nil
		})
		if err != nil {
			t.Fatalf("getOrFetch(%s): %v", cid, err)
		}
	}

	cache.mu.Lock()
	n := len(cache.entries)
	_, hasOldest := cache.entries["conv-0000"]
	_, hasNewest := cache.entries[fmt.Sprintf("conv-%04d", maxConvMetaCacheEntries+199)]
	cache.mu.Unlock()

	if n > maxConvMetaCacheEntries {
		t.Fatalf("expected cache bounded to <= %d entries, got %d", maxConvMetaCacheEntries, n)
	}
	if n != maxConvMetaCacheEntries {
		t.Fatalf("expected cache size %d, got %d", maxConvMetaCacheEntries, n)
	}
	if hasOldest {
		t.Fatalf("expected oldest entry conv-0000 to be evicted")
	}
	if !hasNewest {
		t.Fatalf("expected newest entry to remain cached")
	}
}

func TestConvMeta_ErrResponseTooLargeSummaryFallback(t *testing.T) {
	mock := &convMetaMockLS{
		getTraj: func(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
			return nil, fmt.Errorf("read %s response: %w", cid, lsclient.ErrResponseTooLarge)
		},
		getAll: func(_ context.Context) (map[string]lsclient.TrajectorySummary, error) {
			return map[string]lsclient.TrajectorySummary{
				"conv-huge": {
					CascadeID:    "conv-huge",
					TrajectoryID: "traj-huge-1",
					Status:       "CASCADE_RUN_STATUS_IDLE",
					StepCount:    42,
					WaitingSteps: []lsclient.WaitingStep{
						{ConversationID: "conv-huge", TrajectoryID: "traj-huge-1", StepIndex: 41, Kind: "ask_question"},
					},
				},
			}, nil
		},
	}

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      "tok",
		LS:         mock,
	})
	h := srv.Handler()

	// 1. First call falls back to GetAllCascadeTrajectories summary and returns 200 OK.
	code, out := postConvMetadata(t, h, "tok", "conv-huge")
	if code != http.StatusOK {
		t.Fatalf("expected 200 OK on fallback, got %d (%+v)", code, out)
	}
	if out["conversationId"] != "conv-huge" {
		t.Fatalf("expected conversationId=conv-huge, got %v", out["conversationId"])
	}
	if out["summaryOnly"] != true || out["truncated"] != true {
		t.Fatalf("expected summaryOnly=true and truncated=true, got %+v", out)
	}
	traj, ok := out["trajectory"].(map[string]any)
	if !ok {
		t.Fatalf("expected trajectory object, got %T (%+v)", out["trajectory"], out["trajectory"])
	}
	if traj["TrajectoryID"] != "traj-huge-1" || traj["Status"] != "CASCADE_RUN_STATUS_IDLE" || traj["StepCount"] != float64(42) {
		t.Fatalf("unexpected trajectory summary payload: %+v", traj)
	}
	if atomic.LoadInt32(&mock.trajCalls) != 1 || atomic.LoadInt32(&mock.allCalls) != 1 {
		t.Fatalf("expected 1 trajCall and 1 allCall, got %d / %d", mock.trajCalls, mock.allCalls)
	}

	// 2. Second call hits cache with zero additional LS RPCs and preserves summaryOnly/truncated.
	code2, out2 := postConvMetadata(t, h, "tok", "conv-huge")
	if code2 != http.StatusOK || out2["summaryOnly"] != true || out2["truncated"] != true {
		t.Fatalf("expected cached fallback response, got %d %+v", code2, out2)
	}
	if atomic.LoadInt32(&mock.trajCalls) != 1 || atomic.LoadInt32(&mock.allCalls) != 1 {
		t.Fatalf("expected cache hit with no extra LS calls, got %d / %d", mock.trajCalls, mock.allCalls)
	}

	// 3. Missing summary returns 502 and hits 30s negative cooldown.
	code3, out3 := postConvMetadata(t, h, "tok", "conv-missing")
	if code3 != http.StatusBadGateway || !strings.Contains(fmt.Sprint(out3["error"]), "could not load") {
		t.Fatalf("expected 502 for missing summary, got %d %+v", code3, out3)
	}
	beforeCalls := atomic.LoadInt32(&mock.trajCalls)
	code4, _ := postConvMetadata(t, h, "tok", "conv-missing")
	if code4 != http.StatusBadGateway {
		t.Fatalf("expected cached 502 for conv-missing, got %d", code4)
	}
	if atomic.LoadInt32(&mock.trajCalls) != beforeCalls {
		t.Fatalf("expected negative cooldown to suppress repeat LS calls")
	}
}
