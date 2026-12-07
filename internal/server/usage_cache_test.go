package server

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
	_ "modernc.org/sqlite" // test-only SQLite driver registration for default SQLite WAL tests
)

type stepCacheMockLS struct {
	stubLS
	mu       sync.Mutex
	trajs    map[string]lsclient.TrajectorySummary
	usage    map[string]lsclient.TokenUsage
	rpcCalls map[string]int
	delay    time.Duration
}

func (m *stepCacheMockLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]lsclient.TrajectorySummary, len(m.trajs))
	for k, v := range m.trajs {
		out[k] = v
	}
	return out, nil
}

func (m *stepCacheMockLS) GetCascadeTokenUsage(_ context.Context, cid string) (*lsclient.TokenUsage, error) {
	m.mu.Lock()
	d := m.delay
	m.mu.Unlock()
	if d > 0 {
		time.Sleep(d)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rpcCalls == nil {
		m.rpcCalls = make(map[string]int)
	}
	m.rpcCalls[cid]++
	u := m.usage[cid]
	return &u, nil
}

func (m *stepCacheMockLS) callsFor(cid string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.rpcCalls[cid]
}

func TestUsageStepCountCache_IdleHitStepMissRunningBypassAndExpiry(t *testing.T) {
	mock := &stepCacheMockLS{
		trajs: map[string]lsclient.TrajectorySummary{
			"conv-idle": {
				CascadeID:    "conv-idle",
				Status:       "CASCADE_RUN_STATUS_IDLE",
				StepCount:    5,
				NotFullyIdle: false,
			},
			"conv-running": {
				CascadeID:    "conv-running",
				Status:       "CASCADE_RUN_STATUS_RUNNING",
				StepCount:    5,
				NotFullyIdle: false,
			},
			"conv-not-fully-idle": {
				CascadeID:    "conv-not-fully-idle",
				Status:       "CASCADE_RUN_STATUS_IDLE",
				StepCount:    5,
				NotFullyIdle: true,
			},
		},
		usage: map[string]lsclient.TokenUsage{
			"conv-idle":           {InputTokens: 1000, OutputTokens: 200, ModelCalls: 1},
			"conv-running":        {InputTokens: 500, OutputTokens: 100, ModelCalls: 1},
			"conv-not-fully-idle": {InputTokens: 300, OutputTokens: 50, ModelCalls: 1},
		},
	}

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      "tok",
		LS:         mock,
	})
	seeds := map[string]string{
		"conv-idle":           "@idle",
		"conv-running":        "@running",
		"conv-not-fully-idle": "@subbusy",
	}

	// 1. First poll fetches all three conversations.
	rep1 := srv.aggregateConversationUsage(context.Background(), seeds)
	if rep1.Total.InputTokens != 1800 || rep1.Total.OutputTokens != 350 {
		t.Fatalf("unexpected initial total: %+v", rep1.Total)
	}
	if mock.callsFor("conv-idle") != 1 || mock.callsFor("conv-running") != 1 || mock.callsFor("conv-not-fully-idle") != 1 {
		t.Fatalf("expected 1 call each on initial poll: %+v", mock.rpcCalls)
	}

	// 2. Second poll at identical StepCount:
	//    - conv-idle MUST hit per-conv StepCount cache (stays at 1 RPC)
	//    - conv-running and conv-not-fully-idle MUST bypass cache and refetch (2 RPCs each).
	mock.mu.Lock()
	mock.usage["conv-running"] = lsclient.TokenUsage{InputTokens: 900, OutputTokens: 250, ModelCalls: 2}
	mock.usage["conv-not-fully-idle"] = lsclient.TokenUsage{InputTokens: 400, OutputTokens: 70, ModelCalls: 2}
	mock.mu.Unlock()

	rep2 := srv.aggregateConversationUsage(context.Background(), seeds)
	if mock.callsFor("conv-idle") != 1 {
		t.Fatalf("expected idle conv at unchanged StepCount=5 to hit cache, calls=%d", mock.callsFor("conv-idle"))
	}
	if mock.callsFor("conv-running") != 2 {
		t.Fatalf("expected RUNNING conv to bypass cache, calls=%d", mock.callsFor("conv-running"))
	}
	if mock.callsFor("conv-not-fully-idle") != 2 {
		t.Fatalf("expected NotFullyIdle conv to bypass cache, calls=%d", mock.callsFor("conv-not-fully-idle"))
	}
	if rep2.Total.InputTokens != 2300 || rep2.Total.OutputTokens != 520 {
		t.Fatalf("expected fresh running totals + cached idle totals (2300/520), got %+v", rep2.Total)
	}

	// 3. StepCount changes on conv-idle (5 -> 7): MUST miss cache and refetch.
	mock.mu.Lock()
	tr := mock.trajs["conv-idle"]
	tr.StepCount = 7
	mock.trajs["conv-idle"] = tr
	mock.usage["conv-idle"] = lsclient.TokenUsage{InputTokens: 2500, OutputTokens: 600, ModelCalls: 2}
	mock.mu.Unlock()

	rep3 := srv.aggregateConversationUsage(context.Background(), map[string]string{"conv-idle": "@idle"})
	if mock.callsFor("conv-idle") != 2 || rep3.Total.InputTokens != 2500 {
		t.Fatalf("expected StepCount change 5->7 to refetch, calls=%d total=%+v", mock.callsFor("conv-idle"), rep3.Total)
	}

	// 4. Expire conv-idle's cache entry manually: MUST honor expires and refetch even at constant StepCount=7.
	srv.usageTracker().ExpireConvForTests("conv-idle")

	mock.mu.Lock()
	mock.usage["conv-idle"] = lsclient.TokenUsage{InputTokens: 2600, OutputTokens: 610, ModelCalls: 3}
	mock.mu.Unlock()

	rep4 := srv.aggregateConversationUsage(context.Background(), map[string]string{"conv-idle": "@idle"})
	if mock.callsFor("conv-idle") != 3 || rep4.Total.InputTokens != 2600 {
		t.Fatalf("expected expired conv cache entry to refetch, calls=%d total=%+v", mock.callsFor("conv-idle"), rep4.Total)
	}
}

func TestUsageStepCountCache_EvictsOldestAtCap(t *testing.T) {
	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      "tok",
	})
	for i := 0; i < 8300; i++ {
		srv.putConvUsageByStep(fmt.Sprintf("conv-%04d", i), uint32(i+1), lsclient.TokenUsage{InputTokens: int64(i + 1)})
	}
	size := srv.usageTracker().CacheLen()
	if size > maxUsageCacheEntries || size < 8000 {
		t.Fatalf("expected UsageTracker cache size bounded to <= %d (and >= 8000), got %d", maxUsageCacheEntries, size)
	}
}

func TestUsageScale_MonotonicHighWaterAnd12PassTransitive(t *testing.T) {
	trajs := make(map[string]lsclient.TrajectorySummary)
	usage := make(map[string]lsclient.TokenUsage)
	// Build an 11-hop nested subagent chain (requires >4 transitive passes, covered by 12 passes).
	prev := "seed-root"
	usage[prev] = lsclient.TokenUsage{InputTokens: 100, OutputTokens: 20, ModelCalls: 1}
	trajs[prev] = lsclient.TrajectorySummary{CascadeID: prev, Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 1}
	for hop := 1; hop <= 11; hop++ {
		cid := fmt.Sprintf("hop-%02d", hop)
		trajs[cid] = lsclient.TrajectorySummary{
			CascadeID:            cid,
			ParentConversationID: prev,
			Status:               "CASCADE_RUN_STATUS_IDLE",
			StepCount:            uint32(hop),
		}
		usage[cid] = lsclient.TokenUsage{InputTokens: 100, OutputTokens: 10, ModelCalls: 1}
		prev = cid
	}
	mock := &stepCacheMockLS{trajs: trajs, usage: usage}
	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    t.TempDir(),
		Token:      "tok",
		LS:         mock,
	})

	rep1 := srv.aggregateConversationUsage(context.Background(), map[string]string{"seed-root": "@root"})
	if rep1.Conversations != 12 {
		t.Fatalf("expected all 12 conversations discovered across 11 nested hops, got %d", rep1.Conversations)
	}
	if rep1.Total.InputTokens != 1200 {
		t.Fatalf("expected total InputTokens=1200, got %d", rep1.Total.InputTokens)
	}

	// Simulate transient dip on RUNNING seed-root (e.g. partial LS response returning 40 < 100).
	mock.mu.Lock()
	mock.usage["seed-root"] = lsclient.TokenUsage{InputTokens: 40, OutputTokens: 5, ModelCalls: 0}
	mock.mu.Unlock()

	rep2 := srv.aggregateConversationUsage(context.Background(), map[string]string{"seed-root": "@root"})
	if rep2.Total.InputTokens != 1200 || rep2.Total.OutputTokens != 130 {
		t.Fatalf("expected monotonic high-water mark to preserve seed-root 100/20 (total 1200/130), got %+v", rep2.Total)
	}
}

func TestUsageTracker_SingleflightAndSwarmManagerSharing(t *testing.T) {
	mock := &stepCacheMockLS{
		delay: 40 * time.Millisecond,
		trajs: map[string]lsclient.TrajectorySummary{
			"conv-sf": {CascadeID: "conv-sf", Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 3},
		},
		usage: map[string]lsclient.TokenUsage{
			"conv-sf": {InputTokens: 777, OutputTokens: 111, ModelCalls: 2},
		},
	}
	dir := t.TempDir()
	swMgr, err := swarm.NewManager(mock, dir, dir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer swMgr.Close()

	srv := New(Config{
		PluginRoot: dir,
		DataDir:    dir,
		Token:      "tok",
		LS:         mock,
		Swarms:     swMgr,
	})
	if srv.usageTracker() != swMgr.UsageTracker() {
		t.Fatal("expected Server to delegate to shared swarm.Manager.UsageTracker()")
	}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rep := srv.usageTracker().AggregateCached(context.Background(), mock, "swarm:sf-key", false, map[string]string{"conv-sf": "@sf"})
			if rep.Total.InputTokens != 777 {
				t.Errorf("unexpected singleflight total: %+v", rep.Total)
			}
		}()
	}
	wg.Wait()
	if calls := mock.callsFor("conv-sf"); calls != 1 {
		t.Fatalf("expected singleflight to collapse 8 concurrent polls into 1 RPC, got %d", calls)
	}
	if hw := swMgr.UsageTracker().HighWater("conv-sf"); hw.InputTokens != 777 {
		t.Fatalf("expected shared UsageTracker HighWater=777, got %+v", hw)
	}
}
