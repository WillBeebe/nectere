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

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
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
