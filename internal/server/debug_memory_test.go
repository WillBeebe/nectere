package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestHandleDebugMemory_AuthAndRuntimeMetrics(t *testing.T) {
	h := newServerTestHarness(t, false)
	// Unauthenticated request must fail closed.
	req := httptest.NewRequest(http.MethodGet, "/api/debug/memory", nil)
	rec := httptest.NewRecorder()
	h.Srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without auth, got %d", rec.Code)
	}

	var snap RuntimeMemorySnapshot
	if code := h.recJSON(t, http.MethodGet, "/api/debug/memory", nil, &snap); code != http.StatusOK {
		t.Fatalf("GET /api/debug/memory status=%d", code)
	}
	if snap.NumGoroutine <= 0 || snap.HeapObjectsBytes == 0 || snap.CollectedAt.IsZero() {
		t.Fatalf("unexpected RuntimeMemorySnapshot: %+v", snap)
	}
	if snap.Caches.ConvMetaMaxBytes != maxConvMetaCacheBytes {
		t.Fatalf("ConvMetaMaxBytes=%d, want %d", snap.Caches.ConvMetaMaxBytes, maxConvMetaCacheBytes)
	}
	if snap.Caches.StaticAssetsBytes <= 0 {
		t.Fatalf("StaticAssetsBytes=%d, want > 0", snap.Caches.StaticAssetsBytes)
	}
}

func TestHandleDebugMemory_ExpandedCacheMetrics(t *testing.T) {
	h := newServerTestHarness(t, true)
	srv := h.Srv

	// Populate each server cache and confirm /api/debug/memory reports exact counts/bytes.
	srv.graphsMu.Lock()
	srv.graphsCache = map[graphsCacheKey]graphsCacheEntry{
		{swarmsDir: "/tmp/a", topN: 10}: {expiresAt: time.Now().Add(time.Minute)},
	}
	srv.graphsMu.Unlock()

	srv.pipelinesMu.Lock()
	srv.pipelinesCache = []PipelineSummary{{ID: "p1"}, {ID: "p2"}}
	srv.pipelinesMu.Unlock()

	srv.agentsMu.Lock()
	srv.agentsCache = []swarm.AgentDescriptor{{Name: "a1"}, {Name: "a2"}, {Name: "a3"}}
	srv.agentsMu.Unlock()

	srv.hookNoticeCache().markOnce(hookNoticeKey{convID: "c1", entityID: "e1", kind: hookNoticeSwarmPill})

	srv.dashboardMu.Lock()
	srv.dashboardLinks = map[string]dashboardLaunch{"tk1": {swarmID: "sw1", expires: time.Now().Add(time.Minute)}}
	srv.dashboardMu.Unlock()

	sub, _, ok := srv.interactiveWakes.subscribe("conv-wake-1", 0, false)
	if !ok {
		t.Fatal("interactiveWakes.subscribe failed")
	}
	defer srv.interactiveWakes.unregister("conv-wake-1", sub.id)

	if _, err := srv.mcpSessions().create("owner-1"); err != nil {
		t.Fatalf("mcpSessions.create: %v", err)
	}

	rawSnap := []byte(`{"swarm":{"swarm_id":"sw-snap-metric"}}`)
	srv.snapshotCache.put(
		swarmSnapshotCacheKey{swarmID: "sw-snap-metric", view: swarmViewUI, boardSeq: 1},
		&cachedSwarmPayload{raw: rawSnap, etag: computeETag(rawSnap)},
	)

	var snap RuntimeMemorySnapshot
	if code := h.recJSON(t, http.MethodGet, "/api/debug/memory", nil, &snap); code != http.StatusOK {
		t.Fatalf("GET /api/debug/memory status=%d", code)
	}
	c := snap.Caches
	if c.StaticAssetsBytes <= 0 ||
		c.GraphsCacheEntries != 1 ||
		c.PipelinesCacheEntries != 2 ||
		c.AgentsCacheEntries != 3 ||
		c.HookUICacheEntries != 1 ||
		c.DashboardLinksCount != 1 ||
		c.InteractiveWakesCount != 1 ||
		c.MCPSessionsCount != 1 ||
		c.SnapshotCacheEntries != 1 ||
		c.SnapshotCacheBytes < int64(len(rawSnap)) {
		t.Fatalf("unexpected expanded ServerCacheMetrics: %+v", c)
	}
}

func TestHandleDebugMemory_ConcurrentWithGetConvMetadata(t *testing.T) {
	// Verify lazy allocation is preserved: scraping /api/debug/memory on a fresh
	// Server must not eagerly allocate convMeta.
	fresh := newServerTestHarness(t, false, func(c *Config) { c.LS = &convMetaMockLS{} })
	var initialSnap RuntimeMemorySnapshot
	if code := fresh.recJSON(t, http.MethodGet, "/api/debug/memory", nil, &initialSnap); code != http.StatusOK {
		t.Fatalf("GET /api/debug/memory (cold) status=%d", code)
	}
	if fresh.Srv.convMeta.Load() != nil {
		t.Fatal("GET /api/debug/memory eagerly allocated convMeta; expected lazy nil")
	}
	if initialSnap.Caches.ConvMetaEntries != 0 || initialSnap.Caches.ConvMetaMaxBytes != maxConvMetaCacheBytes {
		t.Fatalf("unexpected cold convMeta metrics: %+v", initialSnap.Caches)
	}

	// Stress the lazy first-initialization window across fresh Servers under -race:
	// concurrent GET /api/debug/memory scrapes alongside getConvMetadata() calls.
	const (
		rounds         = 16
		scrapeWorkers  = 4
		fetchWorkers   = 4
		itersPerWorker = 4
	)
	for round := 0; round < rounds; round++ {
		srv := New(Config{
			Token: "race-tok",
			LS:    &convMetaMockLS{},
		})
		handler := srv.Handler()

		start := make(chan struct{})
		errCh := make(chan error, (scrapeWorkers+fetchWorkers)*itersPerWorker)
		var wg sync.WaitGroup

		for w := 0; w < scrapeWorkers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for i := 0; i < itersPerWorker; i++ {
					req := httptest.NewRequest(http.MethodGet, "/api/debug/memory", nil)
					req.Header.Set("Authorization", "Bearer race-tok")
					rec := httptest.NewRecorder()
					handler.ServeHTTP(rec, req)
					if rec.Code != http.StatusOK {
						errCh <- fmt.Errorf("GET /api/debug/memory status=%d", rec.Code)
						return
					}
					var snap RuntimeMemorySnapshot
					if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
						errCh <- fmt.Errorf("decode RuntimeMemorySnapshot: %w", err)
						return
					}
					if snap.Caches.ConvMetaMaxBytes != maxConvMetaCacheBytes {
						errCh <- fmt.Errorf("ConvMetaMaxBytes=%d want %d", snap.Caches.ConvMetaMaxBytes, maxConvMetaCacheBytes)
						return
					}
				}
			}()
		}

		for w := 0; w < fetchWorkers; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				<-start
				for i := 0; i < itersPerWorker; i++ {
					cid := fmt.Sprintf("conv-race-%d-%d-%d", round, workerID, i)
					res, err := srv.getConvMetadata(context.Background(), cid, false)
					if err != nil {
						errCh <- fmt.Errorf("getConvMetadata(%s): %w", cid, err)
						return
					}
					if res.Snapshot == nil || res.Snapshot.CascadeID != cid {
						errCh <- fmt.Errorf("unexpected snapshot for %s: %+v", cid, res.Snapshot)
						return
					}
				}
			}(w)
		}

		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			if cm := srv.convMeta.Load(); cm != nil {
				cm.waitBGForTests()
			}
			srv.Close()
			t.Fatalf("round %d: %v", round, err)
		}

		cm := srv.convMeta.Load()
		if cm == nil {
			srv.Close()
			t.Fatalf("round %d: expected convMeta to be initialized after getConvMetadata", round)
		}
		cm.waitBGForTests()

		req := httptest.NewRequest(http.MethodGet, "/api/debug/memory", nil)
		req.Header.Set("Authorization", "Bearer race-tok")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			srv.Close()
			t.Fatalf("round %d post-fetch GET /api/debug/memory status=%d", round, rec.Code)
		}
		var postSnap RuntimeMemorySnapshot
		if err := json.Unmarshal(rec.Body.Bytes(), &postSnap); err != nil {
			srv.Close()
			t.Fatalf("round %d post-fetch decode: %v", round, err)
		}
		if postSnap.Caches.ConvMetaEntries != fetchWorkers*itersPerWorker || postSnap.Caches.ConvMetaBytes <= 0 {
			srv.Close()
			t.Fatalf("round %d unexpected post-fetch convMeta metrics: %+v", round, postSnap.Caches)
		}
		srv.Close()
	}
}

func TestHandleDebugMemory_OptionalPprofGating(t *testing.T) {
	t.Setenv("NECTERE_ENABLE_PPROF", "1")
	h := newServerTestHarness(t, false)

	// Unauthenticated pprof request must fail closed.
	req := httptest.NewRequest(http.MethodGet, "/debug/pprof/goroutine", nil)
	rec := httptest.NewRecorder()
	h.Srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated /debug/pprof/goroutine, got %d", rec.Code)
	}

	// Authenticated pprof request succeeds.
	req2 := httptest.NewRequest(http.MethodGet, "/debug/pprof/goroutine", nil)
	req2.Header.Set("Authorization", "Bearer "+h.Token)
	rec2 := httptest.NewRecorder()
	h.Srv.Handler().ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || rec2.Body.Len() == 0 {
		t.Fatalf("authenticated /debug/pprof/goroutine status=%d len=%d", rec2.Code, rec2.Body.Len())
	}
}

type mockAuthorityStateHook struct {
	mu      sync.Mutex
	removed []string
	count   int
}

func (m *mockAuthorityStateHook) removeSwarm(swarmID string) {
	m.mu.Lock()
	m.removed = append(m.removed, swarmID)
	if m.count > 0 {
		m.count--
	}
	m.mu.Unlock()
}

func (m *mockAuthorityStateHook) clusterCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.count
}

func TestHandleDebugMemory_AuthorityHookNilSafeAndWired(t *testing.T) {
	h := newServerTestHarness(t, true)
	sw := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Authority Hook Test", GoalPurpose: "verify nil-safe authorityState hook", CoordinatorConvID: "coord-auth-hook"})

	// Default nil authorityState must be nil-safe on debug memory scrapes.
	var snap RuntimeMemorySnapshot
	if code := h.recJSON(t, http.MethodGet, "/api/debug/memory", nil, &snap); code != http.StatusOK {
		t.Fatalf("GET /api/debug/memory status=%d", code)
	}
	if snap.Caches.AuthorityClusters != 0 {
		t.Fatalf("AuthorityClusters = %d, want 0", snap.Caches.AuthorityClusters)
	}

	hook := &mockAuthorityStateHook{count: 2}
	h.Srv.authorityState = hook
	if code := h.recJSON(t, http.MethodGet, "/api/debug/memory", nil, &snap); code != http.StatusOK {
		t.Fatalf("GET /api/debug/memory (wired) status=%d", code)
	}
	if snap.Caches.AuthorityClusters != 2 {
		t.Fatalf("AuthorityClusters = %d, want 2", snap.Caches.AuthorityClusters)
	}

	var finishResp map[string]any
	if code := h.recJSON(t, http.MethodPost, "/api/swarms/"+sw.SwarmID+"/finish", map[string]any{"status": swarm.SwarmStatusCompleted, "force": true}, &finishResp); code != http.StatusOK {
		t.Fatalf("POST /api/swarms/{id}/finish status=%d resp=%v", code, finishResp)
	}
	hook.mu.Lock()
	gotRemoved := append([]string(nil), hook.removed...)
	hook.mu.Unlock()
	if len(gotRemoved) != 1 || gotRemoved[0] != sw.SwarmID {
		t.Fatalf("authorityState.removeSwarm calls = %v, want [%s]", gotRemoved, sw.SwarmID)
	}
}

func TestConvMetaCache_ByteBudgetAndRawStepStrip(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	cache := newConvMetaCache()
	cache.maxBytes = 2048
	cache.now = func() time.Time { now = now.Add(time.Millisecond); return now }

	for i := 0; i < 6; i++ {
		cid := fmt.Sprintf("conv-bytes-%d", i)
		res, err := cache.getOrFetch(context.Background(), cid, nil, func(context.Context) (convMetaResult, error) {
			return convMetaResult{
				Snapshot: &lsclient.TrajectorySnapshot{
					CascadeID: cid,
					LastReply: strings.Repeat("x", 400),
					WaitingSteps: []lsclient.WaitingStep{{
						ConversationID: cid,
						Kind:           "ask_question",
						RawStep:        map[string]any{"huge": strings.Repeat("y", 4096)},
					}},
				},
			}, nil
		})
		if err != nil {
			t.Fatalf("getOrFetch(%s): %v", cid, err)
		}
		if len(res.Snapshot.WaitingSteps) != 1 || res.Snapshot.WaitingSteps[0].RawStep != nil {
			t.Fatalf("expected WaitingStep.RawStep stripped, got %+v", res.Snapshot.WaitingSteps)
		}
	}
	cache.mu.Lock()
	totalBytes, entries := cache.totalBytes, len(cache.entries)
	cache.mu.Unlock()
	if totalBytes > cache.maxBytes || entries == 0 || entries >= 6 {
		t.Fatalf("byte budget eviction failed: totalBytes=%d maxBytes=%d entries=%d", totalBytes, cache.maxBytes, entries)
	}
}

func TestEventHub_BlackboardPendingOverflowBounded(t *testing.T) {
	hub := newEventHub()
	defer hub.Close()
	sub, ok := hub.subscribe()
	if !ok {
		t.Fatal("subscribe failed")
	}
	defer hub.unsubscribe(sub)

	for i := 0; i < maxSSEPendingPerSub+100; i++ {
		hub.PublishBlackboard("swm-bb-cap", i+1, map[string]any{"seq": i + 1})
	}
	hub.mu.Lock()
	pendingLen := len(sub.pending)
	bbSeq := sub.bbSeqPending
	bbSummary := sub.bbSummaryPending
	hub.mu.Unlock()
	if bbSeq != maxSSEPendingPerSub || bbSummary != 1 || pendingLen != maxSSEPendingPerSub+1 {
		t.Fatalf("unexpected blackboard bounds: pending=%d bbSeq=%d bbSummary=%d", pendingLen, bbSeq, bbSummary)
	}
	drained := hub.drain(sub)
	if len(drained) != maxSSEPendingPerSub+1 {
		t.Fatalf("drained=%d want %d", len(drained), maxSSEPendingPerSub+1)
	}
	// Summary key (seq=0) must sort after seq>0 entries.
	if !strings.Contains(drained[len(drained)-1].Frame, fmt.Sprintf(`"blackboard_count":%d`, maxSSEPendingPerSub+100)) {
		t.Fatalf("expected latest coalesced overflow summary last, got %q", drained[len(drained)-1].Frame)
	}
}

func TestAllocBudget_EventHubPublishZeroAlloc(t *testing.T) {
	hub := newEventHub()
	defer hub.Close()
	allocs := testing.AllocsPerRun(200, func() {
		hub.PublishSwarm("swm-budget", 42)
	})
	if allocs != 0 {
		t.Fatalf("EventHub.PublishSwarm (0 subs) allocs/op = %.2f, want 0", allocs)
	}
}

func FuzzAppendJSONStringParity(f *testing.F) {
	seeds := []string{
		"", "simple", `quote"and\slash`, "<script>&amp;>",
		"line1\nline2\r\t\x00\x1f", "unicode:\u2028\u2029\ufffd🚀",
		string([]byte{0xff, 0xfe, 'a', 0x80}),
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		got := appendJSONString(nil, s)
		want, err := json.Marshal(s)
		if err != nil {
			t.Fatalf("json.Marshal(%q): %v", s, err)
		}
		if !json.Valid(got) {
			t.Fatalf("appendJSONString(%q) produced invalid JSON: %s", s, got)
		}
		if utf8.ValidString(s) && string(got) != string(want) {
			t.Fatalf("appendJSONString mismatch for valid UTF-8 %q:\n got=%s\nwant=%s", s, got, want)
		}
		var decGot, decWant string
		if err := json.Unmarshal(got, &decGot); err != nil {
			t.Fatalf("json.Unmarshal(got=%s): %v", got, err)
		}
		if err := json.Unmarshal(want, &decWant); err != nil {
			t.Fatalf("json.Unmarshal(want=%s): %v", want, err)
		}
		if decGot != decWant {
			t.Fatalf("decoded mismatch for %q: got=%q want=%q", s, decGot, decWant)
		}
	})
}

func FuzzAppendSSEFrame(f *testing.F) {
	f.Add("swarm", "swm-123", uint64(42), "work_reported", "")
	f.Add("run", "run-\"quoted\"\n", uint64(0), "", "completed\t<>")
	f.Add("swarm", "swm-<>&", uint64(999), "action-\x00\u2028", "")
	f.Add("run", "run-unicode-🚀", uint64(1), "", "failed\u2029\\")
	f.Fuzz(func(t *testing.T, event, target string, seq uint64, action, data string) {
		if event != "swarm" && event != "run" {
			event = "swarm"
		}
		ev := sseEvent{
			Event: event, Target: target, BoardSeq: seq, Action: action, Data: data,
		}
		frame := appendSSEFrame(nil, ev)
		if len(frame) < 8 {
			t.Fatalf("unexpected short SSE frame: %q", frame)
		}
		// Extract JSON payload line ("data: {...}\n\n") and confirm valid JSON.
		const prefix = "data: "
		idx := 0
		for i := 0; i+len(prefix) < len(frame); i++ {
			if string(frame[i:i+len(prefix)]) == prefix {
				idx = i + len(prefix)
				break
			}
		}
		if idx == 0 {
			t.Fatalf("missing data: line in SSE frame: %q", frame)
		}
		end := idx
		for end < len(frame) && frame[end] != '\n' {
			end++
		}
		if !json.Valid(frame[idx:end]) {
			t.Fatalf("invalid JSON in SSE frame: %q", frame[idx:end])
		}
	})
}
