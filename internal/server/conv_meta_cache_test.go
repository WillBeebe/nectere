package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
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

func TestConvMeta_SummaryOnlyFastPath(t *testing.T) {
	// 1. Verify ?summary_only=true / ?summaryOnly=true query parsing.
	for _, tc := range []struct {
		url  string
		want bool
	}{
		{"/_sidecar/get-conversation-metadata?summary_only=true", true},
		{"/_sidecar/get-conversation-metadata?summary_only=1", true},
		{"/_sidecar/get-conversation-metadata?summary_only=YES", true},
		{"/_sidecar/get-conversation-metadata?summaryOnly=true", true},
		{"/_sidecar/get-conversation-metadata?summary_only=false", false},
		{"/_sidecar/get-conversation-metadata", false},
	} {
		req := httptest.NewRequest(http.MethodPost, tc.url, nil)
		if got := isSummaryOnlyRequest(req); got != tc.want {
			t.Fatalf("isSummaryOnlyRequest(%q) = %v, want %v", tc.url, got, tc.want)
		}
	}

	// 2. Summary-only fast path must hit GetAllCascadeTrajectories directly and NEVER call GetCascadeTrajectory.
	mock := &convMetaMockLS{
		getTraj: func(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
			if cid == "conv-summary" {
				return nil, errors.New("GetCascadeTrajectory must not be called for summaryOnly")
			}
			return &lsclient.TrajectorySnapshot{
				CascadeID:    cid,
				TrajectoryID: "traj-" + cid,
				Status:       "CASCADE_RUN_STATUS_IDLE",
				StepCount:    12,
				LastReply:    "heavy reply payload",
				LastError:    "heavy error payload",
			}, nil
		},
		getAll: func(_ context.Context) (map[string]lsclient.TrajectorySummary, error) {
			return map[string]lsclient.TrajectorySummary{
				"conv-summary": {
					CascadeID:    "conv-summary",
					TrajectoryID: "traj-summary",
					Status:       "CASCADE_RUN_STATUS_RUNNING",
					StepCount:    19,
					WaitingSteps: []lsclient.WaitingStep{
						{ConversationID: "conv-summary", TrajectoryID: "traj-summary", StepIndex: 18, Kind: "permission"},
					},
				},
			}, nil
		},
	}

	dir := t.TempDir()
	mgr, err := swarm.NewManager(mock, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	if _, err := mgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             "Summary Fallback Swarm",
		GoalPurpose:       "verify swarm summary fallback",
		CoordinatorConvID: "conv-swarm-only",
	}); err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    dir,
		Token:      "tok",
		LS:         mock,
		Swarms:     mgr,
	})

	res, err := srv.getConvMetadata(context.Background(), "conv-summary", true)
	if err != nil {
		t.Fatalf("getConvMetadata(summaryOnly=true): %v", err)
	}
	if !res.SummaryOnly || res.Truncated {
		t.Fatalf("expected SummaryOnly=true Truncated=false, got %+v", res)
	}
	if res.Snapshot == nil || res.Snapshot.TrajectoryID != "traj-summary" || res.Snapshot.StepCount != 19 || len(res.Snapshot.WaitingSteps) != 1 {
		t.Fatalf("unexpected summary snapshot: %+v", res.Snapshot)
	}
	if atomic.LoadInt32(&mock.trajCalls) != 0 || atomic.LoadInt32(&mock.allCalls) != 1 {
		t.Fatalf("expected 0 trajCalls and 1 allCall, got traj=%d all=%d", mock.trajCalls, mock.allCalls)
	}

	// Second call hits summary cache with zero extra RPCs.
	res2, err := srv.getConvMetadata(context.Background(), "conv-summary", true)
	if err != nil || !res2.SummaryOnly || res2.Snapshot.StepCount != 19 {
		t.Fatalf("cached summary mismatch: res=%+v err=%v", res2, err)
	}
	if atomic.LoadInt32(&mock.trajCalls) != 0 || atomic.LoadInt32(&mock.allCalls) != 1 {
		t.Fatalf("expected cache hit with 0 extra RPCs, got traj=%d all=%d", mock.trajCalls, mock.allCalls)
	}

	// 3. When a full entry is already cached, summaryOnly=true projects lightweight metadata with 0 extra RPCs.
	fullRes, err := srv.getConvMetadata(context.Background(), "conv-full", false)
	if err != nil || fullRes.SummaryOnly || fullRes.Snapshot.LastReply != "heavy reply payload" {
		t.Fatalf("full fetch mismatch: res=%+v err=%v", fullRes, err)
	}
	allBefore := atomic.LoadInt32(&mock.allCalls)
	projRes, err := srv.getConvMetadata(context.Background(), "conv-full", true)
	if err != nil {
		t.Fatalf("projected summary fetch failed: %v", err)
	}
	if !projRes.SummaryOnly || projRes.Snapshot.LastReply != "" || projRes.Snapshot.LastError != "" || projRes.Snapshot.StepCount != 12 {
		t.Fatalf("expected lightweight projected summary without heavy fields, got %+v", projRes.Snapshot)
	}
	if atomic.LoadInt32(&mock.allCalls) != allBefore {
		t.Fatalf("expected full-cache projection to issue 0 extra GetAllCascadeTrajectories RPCs")
	}

	// 4. Swarm-known conversation missing from LS trajectory summaries falls back to swarm status.
	swRes, err := srv.getConvMetadata(context.Background(), "conv-swarm-only", true)
	if err != nil || !swRes.SummaryOnly || swRes.Snapshot == nil || swRes.Snapshot.CascadeID != "conv-swarm-only" {
		t.Fatalf("expected swarm fallback summary, got res=%+v err=%v", swRes, err)
	}

	// 5. Concurrent summary-only callers coalesce via singleflight with 0 GetCascadeTrajectory calls.
	sfGate := make(chan struct{})
	var sfStarted atomic.Int32
	sfMock := &convMetaMockLS{
		getTraj: func(_ context.Context, _ string) (*lsclient.TrajectorySnapshot, error) {
			return nil, errors.New("GetCascadeTrajectory must not be called in summary-only singleflight")
		},
		getAll: func(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
			sfStarted.Add(1)
			select {
			case <-sfGate:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return map[string]lsclient.TrajectorySummary{
				"conv-sf-summary": {
					CascadeID:    "conv-sf-summary",
					TrajectoryID: "traj-sf-summary",
					Status:       "CASCADE_RUN_STATUS_RUNNING",
					StepCount:    33,
				},
			}, nil
		},
	}
	sfSrv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      "tok",
		LS:         sfMock,
	})
	const n = 16
	var wg sync.WaitGroup
	wg.Add(n)
	sfErrs := make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			r, err := sfSrv.getConvMetadata(context.Background(), "conv-sf-summary", true)
			if err != nil || !r.SummaryOnly || r.Snapshot == nil || r.Snapshot.StepCount != 33 {
				sfErrs <- fmt.Errorf("unexpected summary singleflight result: res=%+v err=%v", r, err)
			}
		}()
	}
	deadline := time.Now().Add(2 * time.Second)
	for sfStarted.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	close(sfGate)
	wg.Wait()
	close(sfErrs)
	for err := range sfErrs {
		t.Fatal(err)
	}
	if atomic.LoadInt32(&sfMock.trajCalls) != 0 || atomic.LoadInt32(&sfMock.allCalls) != 1 {
		t.Fatalf("expected 0 trajCalls and 1 coalesced allCall, got traj=%d all=%d", sfMock.trajCalls, sfMock.allCalls)
	}

	// 6. Verify HTTP handler POST /_sidecar/get-conversation-metadata?summary_only=true routes to summaryOnly fast path.
	httpReq := httptest.NewRequest(http.MethodPost, "/_sidecar/get-conversation-metadata?summary_only=true", bytes.NewReader([]byte(`{"conversationId":"conv-summary"}`)))
	httpReq.Header.Set("Authorization", "Bearer tok")
	httpRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(httpRec, httpReq)
	if httpRec.Code != http.StatusOK || !bytes.Contains(httpRec.Body.Bytes(), []byte(`"summaryOnly":true`)) {
		t.Fatalf("expected 200 OK with summaryOnly=true from HTTP handler, got %d body=%s", httpRec.Code, httpRec.Body.String())
	}
}

func TestConvMeta_DecodeErrorRecovery(t *testing.T) {
	if got := clampStepCount(uint32(math.MaxInt32) + 50); got != math.MaxInt32 {
		t.Fatalf("clampStepCount overflow = %d, want %d", got, math.MaxInt32)
	}

	// End-to-end test through real lsclient.Client returning malformed JSON on GetCascadeTrajectory
	// and valid summaries on GetAllCascadeTrajectories.
	var trajHits atomic.Int32
	var allHits atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "GetCascadeTrajectory"):
			trajHits.Add(1)
			// Corrupt/truncated JSON triggers decode error in lsclient.
			_, _ = w.Write([]byte(`{"status":"CASCADE_RUN_STATUS_IDLE","trajectory":{"steps":[`))
		case strings.HasSuffix(r.URL.Path, "GetAllCascadeTrajectories"):
			allHits.Add(1)
			_, _ = w.Write([]byte(`{"trajectorySummaries":{"conv-bad-json":{"trajectoryId":"traj-recovered","status":"CASCADE_RUN_STATUS_IDLE","stepCount":77}}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	cl := lsclient.New(ts.URL, "csrf")
	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      "tok",
		LS:         cl,
	})
	h := srv.Handler()

	code, out := postConvMetadata(t, h, "tok", "conv-bad-json")
	if code != http.StatusOK {
		t.Fatalf("expected 200 OK via decode error recovery, got %d (%+v)", code, out)
	}
	if out["summaryOnly"] != true || out["truncated"] != true {
		t.Fatalf("expected summaryOnly=true and truncated=true on decode recovery, got %+v", out)
	}
	traj, ok := out["trajectory"].(map[string]any)
	if !ok || traj["TrajectoryID"] != "traj-recovered" || traj["StepCount"] != float64(77) {
		t.Fatalf("unexpected recovered trajectory payload: %+v", out)
	}

	// Second call must hit cache without re-triggering GetCascadeTrajectory decode error.
	trajBefore := trajHits.Load()
	allBefore := allHits.Load()
	code2, out2 := postConvMetadata(t, h, "tok", "conv-bad-json")
	if code2 != http.StatusOK || out2["summaryOnly"] != true {
		t.Fatalf("expected cached decode-recovered result, got %d %+v", code2, out2)
	}
	if trajHits.Load() != trajBefore || allHits.Load() != allBefore {
		t.Fatalf("expected cache hit with zero extra LS RPCs")
	}

	// Verify additional decode error variants & nil snapshot recovery, while non-decode transport errors fail closed.
	for _, tc := range []struct {
		name        string
		trajErr     error
		trajSnap    *lsclient.TrajectorySnapshot
		wantRecover bool
	}{
		{
			name:        "unexpected_eof",
			trajErr:     fmt.Errorf("decode GetCascadeTrajectory response: %w", io.ErrUnexpectedEOF),
			wantRecover: true,
		},
		{
			name:        "unmarshal_type_error",
			trajErr:     &json.UnmarshalTypeError{Value: "string", Type: nil, Offset: 12},
			wantRecover: true,
		},
		{
			name:        "nil_snapshot_no_err",
			trajErr:     nil,
			trajSnap:    nil,
			wantRecover: true,
		},
		{
			name:        "connection_refused_not_masked",
			trajErr:     errors.New("dial tcp 127.0.0.1:9: connect: connection refused"),
			wantRecover: false,
		},
		{
			name:        "context_canceled_not_masked",
			trajErr:     context.Canceled,
			wantRecover: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := &convMetaMockLS{
				getTraj: func(_ context.Context, _ string) (*lsclient.TrajectorySnapshot, error) {
					return tc.trajSnap, tc.trajErr
				},
				getAll: func(_ context.Context) (map[string]lsclient.TrajectorySummary, error) {
					return map[string]lsclient.TrajectorySummary{
						"conv-case": {
							CascadeID:    "conv-case",
							TrajectoryID: "traj-case",
							Status:       "CASCADE_RUN_STATUS_IDLE",
							StepCount:    11,
						},
					}, nil
				},
			}
			s := New(Config{
				PluginRoot: t.TempDir(),
				DataDir:    t.TempDir(),
				Token:      "tok",
				LS:         mock,
			})
			res, err := s.getConvMetadata(context.Background(), "conv-case", false)
			if tc.wantRecover {
				if err != nil || !res.SummaryOnly || res.Snapshot == nil || res.Snapshot.TrajectoryID != "traj-case" {
					t.Fatalf("expected summary recovery, got res=%+v err=%v", res, err)
				}
			} else {
				if err == nil {
					t.Fatalf("expected non-recoverable error to propagate, got res=%+v", res)
				}
			}
		})
	}
}
