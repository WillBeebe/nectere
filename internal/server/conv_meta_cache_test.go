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

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func newConvMetaMockHarness(t *testing.T, withSwarms bool, getTraj func(context.Context, string) (*lsclient.TrajectorySnapshot, error), getAll func(context.Context) (map[string]lsclient.TrajectorySummary, error)) (*serverTestHarness, *convMetaMockLS) {
	t.Helper()
	mock := &convMetaMockLS{getTraj: getTraj, getAll: getAll}
	return newServerTestHarness(t, withSwarms, func(c *Config) { c.Token = "tok"; c.LS = mock }), mock
}

func waitSFGate(ctx context.Context, started *atomic.Int32, gate chan struct{}) error {
	started.Add(1)
	select {
	case <-gate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func runSingleflightGate(t *testing.T, started *atomic.Int32, gate chan struct{}, fn func() error) {
	t.Helper()
	const n = 16
	var wg sync.WaitGroup
	wg.Add(n)
	errs := make(chan error, n)
	for range n {
		go func() {
			defer wg.Done()
			if err := fn(); err != nil {
				errs <- err
			}
		}()
	}
	for deadline := time.Now().Add(2 * time.Second); started.Load() == 0 && time.Now().Before(deadline); {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(25 * time.Millisecond)
	close(gate)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestConvMeta_ResponseTooLargeSentinel(t *testing.T) {
	const limit = 32 << 20
	var calls atomic.Int32
	var sendTooLarge atomic.Bool
	ts := mustLiveServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		prefix, suffix := `{"status":"CASCADE_RUN_STATUS_IDLE","trajectory":{"trajectoryId":"`, `","steps":[]}}`
		size, fill := limit, byte('b')
		if sendTooLarge.Load() {
			size, fill = limit+1, 'a'
		}
		_, _ = w.Write([]byte(prefix))
		_, _ = w.Write(bytes.Repeat([]byte{fill}, size-len(prefix)-len(suffix)))
		_, _ = w.Write([]byte(suffix))
	}))
	cl := lsclient.New(ts.URL, "csrf")
	if snap, err := cl.GetCascadeTrajectory(context.Background(), "conv-exact"); err != nil || len(snap.TrajectoryID) == 0 {
		t.Fatalf("expected exact 32 MiB response to succeed, snap=%+v err=%v", snap, err)
	}
	calls.Store(0)
	sendTooLarge.Store(true)
	if _, err := cl.GetCascadeTrajectory(context.Background(), "conv-too-large"); !errors.Is(err, lsclient.ErrResponseTooLarge) || calls.Load() != 1 {
		t.Fatalf("expected single non-retried ErrResponseTooLarge, err=%v calls=%d", err, calls.Load())
	}
}

func TestConvMeta_SingleflightCoalescing(t *testing.T) {
	gate := make(chan struct{})
	var started atomic.Int32
	h, mock := newConvMetaMockHarness(t, false, func(ctx context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
		if err := waitSFGate(ctx, &started, gate); err != nil {
			return nil, err
		}
		return &lsclient.TrajectorySnapshot{CascadeID: cid, TrajectoryID: "traj-sf", Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 7}, nil
	}, nil)
	runSingleflightGate(t, &started, gate, func() error {
		if code, out := postConvMetadata(t, h.Handler, "tok", "conv-sf"); code != http.StatusOK || out["conversationId"] != "conv-sf" {
			return fmt.Errorf("unexpected response code=%d out=%+v", code, out)
		}
		return nil
	})
	if got := atomic.LoadInt32(&mock.trajCalls); got != 1 {
		t.Fatalf("expected 1 coalesced LS RPC, got %d", got)
	}
}

func TestConvMeta_ActiveTerminalAndNegativeTTLs(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	var mu sync.Mutex
	advance := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }
	cache := newConvMetaCache()
	cache.now = func() time.Time { mu.Lock(); defer mu.Unlock(); return now }

	boom := errors.New("ls down")
	for _, tc := range []struct {
		id         string
		term       bool
		hitAdvance time.Duration
		expAdvance time.Duration
		failFirst  bool
	}{
		{"active-1", false, 4 * time.Second, time.Second, false},
		{"term-1", true, 9*time.Minute + 59*time.Second, 2 * time.Second, false},
		{"neg-1", false, 29 * time.Second, 2 * time.Second, true},
	} {
		calls := 0
		isTerm := func() bool { return tc.term }
		fetch := func(context.Context) (convMetaResult, error) {
			calls++
			if tc.failFirst && calls == 1 {
				return convMetaResult{}, boom
			}
			return convMetaResult{Snapshot: &lsclient.TrajectorySnapshot{CascadeID: tc.id, StepCount: int32(calls)}}, nil
		}
		res, err := cache.getOrFetch(context.Background(), tc.id, isTerm, fetch)
		if (tc.failFirst && !errors.Is(err, boom)) || (!tc.failFirst && err != nil) || calls != 1 {
			t.Fatalf("%s init calls=%d res=%+v err=%v", tc.id, calls, res, err)
		}
		advance(tc.hitAdvance)
		res, err = cache.getOrFetch(context.Background(), tc.id, isTerm, fetch)
		if (tc.failFirst && !errors.Is(err, boom)) || (!tc.failFirst && (err != nil || res.Snapshot.StepCount != 1)) || calls != 1 {
			t.Fatalf("%s cache hit mismatch calls=%d res=%+v err=%v", tc.id, calls, res, err)
		}
		advance(tc.expAdvance)
		if res, err := cache.getOrFetch(context.Background(), tc.id, isTerm, fetch); err != nil || calls != 2 || res.Snapshot.StepCount != 2 {
			t.Fatalf("%s refresh mismatch calls=%d res=%+v err=%v", tc.id, calls, res, err)
		}
	}
}

func TestConvMeta_TerminalSwarmConvDetection(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) { c.LS = &convMetaMockLS{} })
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Terminal TTL Swarm", GoalPurpose: "test terminal ttl", CoordinatorConvID: "coord-term"})
	if h.Srv.isTerminalSwarmConv("coord-term") {
		t.Fatalf("active swarm conv should not be terminal")
	}
	tryV(h.Swarms.FinishSwarm(snap.SwarmID, "coord-term", swarm.SwarmStatusCompleted))(t, "FinishSwarm")
	if !h.Srv.isTerminalSwarmConv("coord-term") || h.Srv.isTerminalSwarmConv("unrelated-conv") {
		t.Fatalf("terminal detection mismatch")
	}
}

func TestConvMeta_BoundedCapacity(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	cache := newConvMetaCache()
	cache.now = func() time.Time { now = now.Add(time.Millisecond); return now }
	for i := range maxConvMetaCacheEntries + 200 {
		cid := fmt.Sprintf("conv-%04d", i)
		tryV(cache.getOrFetch(context.Background(), cid, nil, func(context.Context) (convMetaResult, error) {
			return convMetaResult{Snapshot: &lsclient.TrajectorySnapshot{CascadeID: cid}}, nil
		}))(t, "getOrFetch("+cid+")")
	}
	cache.mu.Lock()
	n, hasOldest, hasNewest := len(cache.entries), cache.entries["conv-0000"] != nil, cache.entries[fmt.Sprintf("conv-%04d", maxConvMetaCacheEntries+199)] != nil
	cache.mu.Unlock()
	if n != maxConvMetaCacheEntries || hasOldest || !hasNewest {
		t.Fatalf("bounded capacity failed: n=%d cap=%d oldest=%v newest=%v", n, maxConvMetaCacheEntries, hasOldest, hasNewest)
	}
}

func TestConvMeta_ErrResponseTooLargeSummaryFallback(t *testing.T) {
	h, mock := newConvMetaMockHarness(t, false, func(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
		return nil, fmt.Errorf("read %s response: %w", cid, lsclient.ErrResponseTooLarge)
	}, func(context.Context) (map[string]lsclient.TrajectorySummary, error) {
		return map[string]lsclient.TrajectorySummary{
			"conv-huge": {CascadeID: "conv-huge", TrajectoryID: "traj-huge-1", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 42,
				WaitingSteps: []lsclient.WaitingStep{{ConversationID: "conv-huge", TrajectoryID: "traj-huge-1", StepIndex: 41, Kind: "ask_question"}}},
		}, nil
	})

	checkPostRecovery := func(cid, wantTraj, wantStatus string, wantStep float64, wantTrunc2 bool, callsUnchanged func() bool) {
		t.Helper()
		code, out := postConvMetadata(t, h.Handler, "tok", cid)
		traj, _ := out["trajectory"].(map[string]any)
		if code != http.StatusOK || out["conversationId"] != cid || out["summaryOnly"] != true || out["truncated"] != true ||
			traj == nil || traj["TrajectoryID"] != wantTraj || (wantStatus != "" && traj["Status"] != wantStatus) || traj["StepCount"] != wantStep {
			t.Fatalf("unexpected recovery %s: code=%d out=%+v", cid, code, out)
		}
		if code2, out2 := postConvMetadata(t, h.Handler, "tok", cid); code2 != http.StatusOK || out2["summaryOnly"] != true ||
			(wantTrunc2 && out2["truncated"] != true) || !callsUnchanged() {
			t.Fatalf("expected cache hit for %s: code=%d out=%+v", cid, code2, out2)
		}
	}
	checkPostRecovery("conv-huge", "traj-huge-1", "CASCADE_RUN_STATUS_IDLE", 42, true, func() bool {
		return atomic.LoadInt32(&mock.trajCalls) == 1 && atomic.LoadInt32(&mock.allCalls) == 1
	})
	if code3, out3 := postConvMetadata(t, h.Handler, "tok", "conv-missing"); code3 != http.StatusBadGateway || !strings.Contains(fmt.Sprint(out3["error"]), "could not load") {
		t.Fatalf("expected 502 missing summary: %d %+v", code3, out3)
	}
	before := atomic.LoadInt32(&mock.trajCalls)
	if code4, _ := postConvMetadata(t, h.Handler, "tok", "conv-missing"); code4 != http.StatusBadGateway || atomic.LoadInt32(&mock.trajCalls) != before {
		t.Fatalf("expected negative cooldown hit: code4=%d calls=%d/%d", code4, mock.trajCalls, before)
	}
}

func TestConvMeta_SummaryOnlyFastPath(t *testing.T) {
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
		if got := isSummaryOnlyRequest(httptest.NewRequest(http.MethodPost, tc.url, nil)); got != tc.want {
			t.Fatalf("isSummaryOnlyRequest(%q) = %v, want %v", tc.url, got, tc.want)
		}
	}

	h, mock := newConvMetaMockHarness(t, true, func(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
		if cid == "conv-summary" {
			return nil, errors.New("GetCascadeTrajectory must not be called for summaryOnly")
		}
		return &lsclient.TrajectorySnapshot{CascadeID: cid, TrajectoryID: "traj-" + cid, Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 12, LastReply: "heavy reply", LastError: "heavy err"}, nil
	}, func(context.Context) (map[string]lsclient.TrajectorySummary, error) {
		return map[string]lsclient.TrajectorySummary{
			"conv-summary": {CascadeID: "conv-summary", TrajectoryID: "traj-summary", Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 19,
				WaitingSteps: []lsclient.WaitingStep{{ConversationID: "conv-summary", TrajectoryID: "traj-summary", StepIndex: 18, Kind: "permission"}}},
		}, nil
	})
	mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Summary Fallback Swarm", GoalPurpose: "verify swarm summary fallback", CoordinatorConvID: "conv-swarm-only"})

	checkSummary := func(label, cid string, summaryOnly bool, wantStep int32, wantTraj, wantAll int32) convMetaResult {
		t.Helper()
		res, err := h.Srv.getConvMetadata(context.Background(), cid, summaryOnly)
		if err != nil || res.SummaryOnly != summaryOnly || res.Truncated || res.Snapshot == nil || res.Snapshot.StepCount != wantStep ||
			atomic.LoadInt32(&mock.trajCalls) != wantTraj || atomic.LoadInt32(&mock.allCalls) != wantAll {
			t.Fatalf("%s mismatch: res=%+v err=%v calls=(%d,%d)", label, res, err, mock.trajCalls, mock.allCalls)
		}
		return res
	}
	res := checkSummary("fast-path", "conv-summary", true, 19, 0, 1)
	if res.Snapshot.TrajectoryID != "traj-summary" || len(res.Snapshot.WaitingSteps) != 1 {
		t.Fatalf("summaryOnly snapshot mismatch: %+v", res.Snapshot)
	}
	checkSummary("cached-summary", "conv-summary", true, 19, 0, 1)
	if fullRes := checkSummary("full-fetch", "conv-full", false, 12, 1, 1); fullRes.Snapshot.LastReply != "heavy reply" {
		t.Fatalf("full fetch LastReply=%q", fullRes.Snapshot.LastReply)
	}
	if projRes := checkSummary("projected-summary", "conv-full", true, 12, 1, 1); projRes.Snapshot.LastReply != "" || projRes.Snapshot.LastError != "" {
		t.Fatalf("projected summary leaked heavy fields: %+v", projRes.Snapshot)
	}
	if swRes := checkSummary("swarm-fallback", "conv-swarm-only", true, 0, 1, 2); swRes.Snapshot.CascadeID != "conv-swarm-only" {
		t.Fatalf("swarm fallback CascadeID mismatch: %+v", swRes.Snapshot)
	}

	sfGate := make(chan struct{})
	var sfStarted atomic.Int32
	sfH, sfMock := newConvMetaMockHarness(t, false, func(context.Context, string) (*lsclient.TrajectorySnapshot, error) {
		return nil, errors.New("GetCascadeTrajectory must not be called in summary-only singleflight")
	}, func(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
		if err := waitSFGate(ctx, &sfStarted, sfGate); err != nil {
			return nil, err
		}
		return map[string]lsclient.TrajectorySummary{"conv-sf-summary": {CascadeID: "conv-sf-summary", TrajectoryID: "traj-sf-summary", Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 33}}, nil
	})
	runSingleflightGate(t, &sfStarted, sfGate, func() error {
		if r, err := sfH.Srv.getConvMetadata(context.Background(), "conv-sf-summary", true); err != nil || !r.SummaryOnly || r.Snapshot == nil || r.Snapshot.StepCount != 33 {
			return fmt.Errorf("unexpected summary singleflight result: res=%+v err=%v", r, err)
		}
		return nil
	})
	if atomic.LoadInt32(&sfMock.trajCalls) != 0 || atomic.LoadInt32(&sfMock.allCalls) != 1 {
		t.Fatalf("expected 0 trajCalls and 1 coalesced allCall, got traj=%d all=%d", sfMock.trajCalls, sfMock.allCalls)
	}

	if rec := h.doRec(http.MethodPost, "/_sidecar/get-conversation-metadata?summary_only=true", `{"conversationId":"conv-summary"}`); rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte(`"summaryOnly":true`)) {
		t.Fatalf("expected 200 OK with summaryOnly=true, got %d body=%s", rec.Code, rec.Body.String())
	}
}

func TestConvMeta_DecodeErrorRecovery(t *testing.T) {
	if got := clampStepCount(uint32(math.MaxInt32) + 50); got != math.MaxInt32 {
		t.Fatalf("clampStepCount overflow = %d, want %d", got, math.MaxInt32)
	}
	var trajHits, allHits atomic.Int32
	ts := mustLiveServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "GetCascadeTrajectory"):
			trajHits.Add(1)
			_, _ = w.Write([]byte(`{"status":"CASCADE_RUN_STATUS_IDLE","trajectory":{"steps":[`))
		case strings.HasSuffix(r.URL.Path, "GetAllCascadeTrajectories"):
			allHits.Add(1)
			_, _ = w.Write([]byte(`{"trajectorySummaries":{"conv-bad-json":{"trajectoryId":"traj-recovered","status":"CASCADE_RUN_STATUS_IDLE","stepCount":77}}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	h := newServerTestHarness(t, false, func(c *Config) { c.Token = "tok"; c.LS = lsclient.New(ts.URL, "csrf") })

	code, out := postConvMetadata(t, h.Handler, "tok", "conv-bad-json")
	traj, _ := out["trajectory"].(map[string]any)
	if code != http.StatusOK || out["summaryOnly"] != true || out["truncated"] != true || traj == nil || traj["TrajectoryID"] != "traj-recovered" || traj["StepCount"] != float64(77) {
		t.Fatalf("decode error recovery failed: code=%d out=%+v", code, out)
	}
	trajBefore, allBefore := trajHits.Load(), allHits.Load()
	if code2, out2 := postConvMetadata(t, h.Handler, "tok", "conv-bad-json"); code2 != http.StatusOK || out2["summaryOnly"] != true || trajHits.Load() != trajBefore || allHits.Load() != allBefore {
		t.Fatalf("expected cache hit without extra LS RPCs: code=%d out=%+v", code2, out2)
	}

	for _, tc := range []struct {
		name        string
		trajErr     error
		trajSnap    *lsclient.TrajectorySnapshot
		wantRecover bool
	}{
		{"unexpected_eof", fmt.Errorf("decode GetCascadeTrajectory response: %w", io.ErrUnexpectedEOF), nil, true},
		{"unmarshal_type_error", &json.UnmarshalTypeError{Value: "string", Offset: 12}, nil, true},
		{"nil_snapshot_no_err", nil, nil, true},
		{"connection_refused_not_masked", errors.New("dial tcp 127.0.0.1:9: connect: connection refused"), nil, false},
		{"context_canceled_not_masked", context.Canceled, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srvH, _ := newConvMetaMockHarness(t, false,
				func(context.Context, string) (*lsclient.TrajectorySnapshot, error) { return tc.trajSnap, tc.trajErr },
				func(context.Context) (map[string]lsclient.TrajectorySummary, error) {
					return map[string]lsclient.TrajectorySummary{"conv-case": {CascadeID: "conv-case", TrajectoryID: "traj-case", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 11}}, nil
				},
			)
			res, err := srvH.Srv.getConvMetadata(context.Background(), "conv-case", false)
			if tc.wantRecover {
				if err != nil || !res.SummaryOnly || res.Snapshot == nil || res.Snapshot.TrajectoryID != "traj-case" {
					t.Fatalf("expected summary recovery, got res=%+v err=%v", res, err)
				}
			} else if err == nil {
				t.Fatalf("expected non-recoverable error to propagate, got res=%+v", res)
			}
		})
	}
}
