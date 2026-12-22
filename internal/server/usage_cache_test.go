package server

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	_ "modernc.org/sqlite" // test-only SQLite driver registration for default SQLite WAL tests
)

func setMockUsage(m *stepCacheMockLS, cid string, u lsclient.TokenUsage, step ...uint32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.usage[cid] = u
	if len(step) > 0 {
		tr := m.trajs[cid]
		tr.StepCount = step[0]
		m.trajs[cid] = tr
	}
}

func TestUsageStepCountCache_IdleHitStepMissRunningBypassAndExpiry(t *testing.T) {
	mock := &stepCacheMockLS{
		trajs: map[string]lsclient.TrajectorySummary{
			"conv-idle":           {CascadeID: "conv-idle", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 5},
			"conv-running":        {CascadeID: "conv-running", Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 5},
			"conv-not-fully-idle": {CascadeID: "conv-not-fully-idle", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 5, NotFullyIdle: true},
		},
		usage: map[string]lsclient.TokenUsage{
			"conv-idle":           {InputTokens: 1000, OutputTokens: 200, ModelCalls: 1},
			"conv-running":        {InputTokens: 500, OutputTokens: 100, ModelCalls: 1},
			"conv-not-fully-idle": {InputTokens: 300, OutputTokens: 50, ModelCalls: 1},
		},
	}
	h := newServerTestHarness(t, false, func(c *Config) { c.LS = mock })
	seeds := map[string]string{"conv-idle": "@idle", "conv-running": "@running", "conv-not-fully-idle": "@subbusy"}
	checkUsage := func(label string, s map[string]string, wantIn, wantOut int64, idleCalls, runCalls, subCalls int) {
		t.Helper()
		rep := h.Srv.aggregateConversationUsage(context.Background(), s)
		if rep.Total.InputTokens != wantIn || rep.Total.OutputTokens != wantOut ||
			mock.callsFor("conv-idle") != idleCalls || mock.callsFor("conv-running") != runCalls || mock.callsFor("conv-not-fully-idle") != subCalls {
			t.Fatalf("%s: total=%+v want=(%d,%d) calls=(%d,%d,%d) want=(%d,%d,%d)",
				label, rep.Total, wantIn, wantOut, mock.callsFor("conv-idle"), mock.callsFor("conv-running"), mock.callsFor("conv-not-fully-idle"), idleCalls, runCalls, subCalls)
		}
	}

	checkUsage("poll1", seeds, 1800, 350, 1, 1, 1)
	setMockUsage(mock, "conv-running", lsclient.TokenUsage{InputTokens: 900, OutputTokens: 250, ModelCalls: 2})
	setMockUsage(mock, "conv-not-fully-idle", lsclient.TokenUsage{InputTokens: 400, OutputTokens: 70, ModelCalls: 2})
	checkUsage("poll2", seeds, 2300, 520, 1, 2, 2)

	setMockUsage(mock, "conv-idle", lsclient.TokenUsage{InputTokens: 2500, OutputTokens: 600, ModelCalls: 2}, 7)
	checkUsage("step5->7", map[string]string{"conv-idle": "@idle"}, 2500, 600, 2, 2, 2)

	h.Srv.usageTracker().ExpireConvForTests("conv-idle")
	setMockUsage(mock, "conv-idle", lsclient.TokenUsage{InputTokens: 2600, OutputTokens: 610, ModelCalls: 3})
	checkUsage("expired", map[string]string{"conv-idle": "@idle"}, 2600, 610, 3, 2, 2)
}

func TestUsageStepCountCache_EvictsOldestAtCap(t *testing.T) {
	h := newServerTestHarness(t, false, func(c *Config) { c.LS = nil })
	insertCount := maxUsageCacheEntries + 128
	for i := range insertCount {
		h.Srv.putConvUsageByStep(fmt.Sprintf("conv-%04d", i), uint32(i+1), lsclient.TokenUsage{InputTokens: int64(i + 1)})
	}
	minSize := maxUsageCacheEntries * 3 / 4
	if size := h.Srv.usageTracker().CacheLen(); size > maxUsageCacheEntries || size < minSize {
		t.Fatalf("expected cache size in [%d, %d], got %d", minSize, maxUsageCacheEntries, size)
	}
}

func TestUsageScale_MonotonicHighWaterAnd12PassTransitive(t *testing.T) {
	prev := "seed-root"
	trajs := map[string]lsclient.TrajectorySummary{prev: {CascadeID: prev, Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 1}}
	usage := map[string]lsclient.TokenUsage{prev: {InputTokens: 100, OutputTokens: 20, ModelCalls: 1}}
	for hop := 1; hop <= 11; hop++ {
		cid := fmt.Sprintf("hop-%02d", hop)
		trajs[cid] = lsclient.TrajectorySummary{CascadeID: cid, ParentConversationID: prev, Status: "CASCADE_RUN_STATUS_IDLE", StepCount: uint32(hop)}
		usage[cid] = lsclient.TokenUsage{InputTokens: 100, OutputTokens: 10, ModelCalls: 1}
		prev = cid
	}
	mock := &stepCacheMockLS{trajs: trajs, usage: usage}
	h := newServerTestHarness(t, false, func(c *Config) { c.LS = mock })
	if rep1 := h.Srv.aggregateConversationUsage(context.Background(), map[string]string{"seed-root": "@root"}); rep1.Conversations != 12 || rep1.Total.InputTokens != 1200 {
		t.Fatalf("expected 12 convs / 1200 InputTokens, got %+v", rep1)
	}
	setMockUsage(mock, "seed-root", lsclient.TokenUsage{InputTokens: 40, OutputTokens: 5})
	if rep2 := h.Srv.aggregateConversationUsage(context.Background(), map[string]string{"seed-root": "@root"}); rep2.Total.InputTokens != 1200 || rep2.Total.OutputTokens != 130 {
		t.Fatalf("expected monotonic high-water (1200/130), got %+v", rep2.Total)
	}
}

func TestUsageTracker_SingleflightAndSwarmManagerSharing(t *testing.T) {
	mock := &stepCacheMockLS{
		delay: 40 * time.Millisecond,
		trajs: map[string]lsclient.TrajectorySummary{"conv-sf": {CascadeID: "conv-sf", Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 3}},
		usage: map[string]lsclient.TokenUsage{"conv-sf": {InputTokens: 777, OutputTokens: 111, ModelCalls: 2}},
	}
	h := newServerTestHarness(t, true, func(c *Config) { c.LS = mock })
	if h.Srv.usageTracker() != h.Swarms.UsageTracker() {
		t.Fatal("expected Server to delegate to shared swarm.Manager.UsageTracker()")
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if rep := h.Srv.usageTracker().AggregateCached(context.Background(), mock, "swarm:sf-key", false, map[string]string{"conv-sf": "@sf"}); rep.Total.InputTokens != 777 {
				t.Errorf("unexpected singleflight total: %+v", rep.Total)
			}
		}()
	}
	wg.Wait()
	if calls := mock.callsFor("conv-sf"); calls != 1 {
		t.Fatalf("expected singleflight 1 RPC, got %d", calls)
	}
	if hw := h.Swarms.UsageTracker().HighWater("conv-sf"); hw.InputTokens != 777 {
		t.Fatalf("expected HighWater=777, got %+v", hw)
	}
}
