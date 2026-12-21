package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

type usageTopoFakeLS struct {
	lsclient.API
	mu           sync.Mutex
	trajs        map[string]lsclient.TrajectorySummary
	trajsErr     error
	usage        map[string]lsclient.TokenUsage
	usageErr     map[string]error
	allTrajCalls atomic.Int32
	tokenCalls   atomic.Int32
	blockCh      map[string]chan struct{}
	delay        map[string]time.Duration
}

func (f *usageTopoFakeLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	f.allTrajCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.trajsErr != nil {
		return nil, f.trajsErr
	}
	return maps.Clone(f.trajs), nil
}

func (f *usageTopoFakeLS) GetCascadeTokenUsage(ctx context.Context, cid string) (*lsclient.TokenUsage, error) {
	if ch := f.blockCh[cid]; ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if d := f.delay[cid]; d > 0 {
		tm := time.NewTimer(d)
		defer tm.Stop()
		select {
		case <-tm.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	f.tokenCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if err, ok := f.usageErr[cid]; ok {
		return nil, err
	}
	u := f.usage[cid]
	return &u, nil
}

func idleTraj(id, parent, root string) lsclient.TrajectorySummary {
	return lsclient.TrajectorySummary{CascadeID: id, ParentConversationID: parent, RootConversationID: root, Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 1}
}

func makeTrajs(specs ...[3]string) map[string]lsclient.TrajectorySummary {
	out := make(map[string]lsclient.TrajectorySummary, len(specs))
	for _, s := range specs {
		out[s[0]] = idleTraj(s[0], s[1], s[2])
	}
	return out
}

func flatUsageMap(tok int64, ids ...string) map[string]lsclient.TokenUsage {
	out := make(map[string]lsclient.TokenUsage, len(ids))
	for _, id := range ids {
		out[id] = lsclient.TokenUsage{InputTokens: tok, OutputTokens: tok / 10, ModelCalls: 1}
	}
	return out
}

func assertTopology(t *testing.T, rep UsageReport, want [5]int) {
	t.Helper()
	got := [5]int{rep.DirectSeedCount, rep.TransitiveSubagentCount, rep.EffectiveMaxDepth, rep.EffectiveMaxWidth, rep.EffectiveMaxBranching}
	if got != want {
		t.Fatalf("topology=%v, want %v", got, want)
	}
}

func TestUsageTopology_TreeAndZeroExtraRPCs(t *testing.T) {
	ls := &usageTopoFakeLS{
		trajs: makeTrajs(
			[3]string{"seed-coord"}, [3]string{"seed-worker"}, [3]string{"sub-a", "seed-coord", "seed-coord"},
			[3]string{"sub-b", "seed-coord", "seed-coord"}, [3]string{"sub-c", "seed-worker", "seed-worker"},
			[3]string{"leaf-1", "sub-a", "seed-coord"}, [3]string{"leaf-2", "sub-a", "seed-coord"},
			[3]string{"leaf-3", "sub-a", "seed-coord"}, [3]string{"deep-1", "leaf-1", "seed-coord"},
		),
		usage: flatUsageMap(100, "seed-coord", "seed-worker", "sub-a", "sub-b", "sub-c", "leaf-1", "leaf-2", "leaf-3", "deep-1"),
	}
	rep := NewUsageTracker().Aggregate(context.Background(), ls, map[string]string{"seed-coord": "@coordinator", "seed-worker": "@worker-1"})
	if rep.Conversations != 9 || ls.allTrajCalls.Load() != 1 || ls.tokenCalls.Load() != 9 {
		t.Fatalf("convs=%d trajCalls=%d tokenCalls=%d", rep.Conversations, ls.allTrajCalls.Load(), ls.tokenCalls.Load())
	}
	assertTopology(t, rep, [5]int{2, 7, 3, 3, 3})
}

func TestUsageTopology_RootOnlyFallback(t *testing.T) {
	ls := &usageTopoFakeLS{
		trajs: makeTrajs([3]string{"seed-1"}, [3]string{"sub-root-only", "", "seed-1"}, [3]string{"sub-unknown-par", "external-conv", "seed-1"}, [3]string{"sub-nested-via-ro", "sub-root-only", "seed-1"}),
		usage: flatUsageMap(50, "seed-1", "sub-root-only", "sub-unknown-par", "sub-nested-via-ro"),
	}
	assertTopology(t, NewUsageTracker().Aggregate(context.Background(), ls, map[string]string{"seed-1": "@coordinator"}), [5]int{1, 3, 2, 2, 2})
}

func TestUsageTopology_ParentCyclesTerminateCleanly(t *testing.T) {
	ls := &usageTopoFakeLS{
		trajs: makeTrajs([3]string{"seed-1"}, [3]string{"cyc-a", "cyc-b", "seed-1"}, [3]string{"cyc-b", "cyc-a", "seed-1"}, [3]string{"self-c", "self-c", "seed-1"}),
		usage: flatUsageMap(10, "seed-1", "cyc-a", "cyc-b", "self-c"),
	}
	assertTopology(t, NewUsageTracker().Aggregate(context.Background(), ls, map[string]string{"seed-1": "@coordinator"}), [5]int{1, 3, 2, 2, 2})
	if ls.allTrajCalls.Load() != 1 {
		t.Errorf("allTrajCalls = %d, want 1", ls.allTrajCalls.Load())
	}
	seedSet := map[string]struct{}{"seed-1": {}}
	checkTopo := func(lbl string, graph map[string]string, trajs map[string]lsclient.TrajectorySummary, want [5]int) {
		ds, ts, md, mw, mb := computeUsageTopology(seedSet, graph, trajs)
		if got := [5]int{ds, ts, md, mw, mb}; got != want {
			t.Fatalf("%s = %v, want %v", lbl, got, want)
		}
	}
	checkTopo("pure cycle", map[string]string{"seed-1": "@c", "orphan-a": "@c", "orphan-b": "@c"}, makeTrajs([3]string{"orphan-a", "orphan-b"}, [3]string{"orphan-b", "orphan-a"}), [5]int{1, 2, 0, 1, 0})
	asym := makeTrajs([3]string{"asym-a", "asym-b"}, [3]string{"asym-b", "asym-a", "seed-1"})
	for range 50 {
		checkTopo("asym cycle", map[string]string{"seed-1": "@c", "asym-a": "@c", "asym-b": "@c"}, asym, [5]int{1, 2, 2, 1, 1})
	}
}

func TestUsageTopology_NoAllTrajsAndOmitEmptyJSON(t *testing.T) {
	ls := &usageTopoFakeLS{trajsErr: errors.New("ls unavailable"), usage: flatUsageMap(10, "seed-1", "seed-2")}
	ut := NewUsageTracker()
	rep := ut.Aggregate(context.Background(), ls, map[string]string{"seed-1": "@w1", "seed-2": "@w2"})
	assertTopology(t, rep, [5]int{2, 0, 0, 2, 0})
	raw, err := json.Marshal(rep)
	var m map[string]any
	if err != nil || json.Unmarshal(raw, &m) != nil {
		t.Fatalf("json roundtrip err=%v", err)
	}
	for _, k := range []string{"transitive_subagent_count", "effective_max_depth", "effective_max_branching"} {
		if _, exists := m[k]; exists {
			t.Errorf("expected %q omitted, got %v", k, m[k])
		}
	}
	assertTopology(t, ut.Aggregate(context.Background(), ls, nil), [5]int{0, 0, 0, 0, 0})
}

func TestUsageTopology_PartialTokenFailurePreservesTopology(t *testing.T) {
	ls := &usageTopoFakeLS{
		trajs:    makeTrajs([3]string{"seed-1"}, [3]string{"sub-1", "seed-1", "seed-1"}, [3]string{"sub-2", "seed-1", "seed-1"}),
		usage:    flatUsageMap(10, "seed-1", "sub-1"),
		usageErr: map[string]error{"sub-2": errors.New("rpc timeout")},
	}
	rep := NewUsageTracker().Aggregate(context.Background(), ls, map[string]string{"seed-1": "@c"})
	if !rep.Partial || rep.Conversations != 2 {
		t.Fatalf("Partial=%v convs=%d", rep.Partial, rep.Conversations)
	}
	assertTopology(t, rep, [5]int{1, 2, 1, 2, 2})
}

func TestUsage_AggregateCachedSWRAndPermanentTerminalLRU(t *testing.T) {
	var clockMu sync.Mutex
	now := time.Unix(1_700_000_000, 0)
	advance := func(d time.Duration) { clockMu.Lock(); now = now.Add(d); clockMu.Unlock() }
	gate := make(chan struct{})
	ls := &usageTopoFakeLS{
		trajs: map[string]lsclient.TrajectorySummary{"seed-a": {CascadeID: "seed-a", Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 1}},
		usage: map[string]lsclient.TokenUsage{"seed-a": {InputTokens: 100, OutputTokens: 10, ModelCalls: 1}},
	}
	ut := NewUsageTracker()
	ut.nowFn = func() time.Time { clockMu.Lock(); defer clockMu.Unlock(); return now }
	seeds := map[string]string{"seed-a": "@coord"}

	if rep := ut.AggregateCached(context.Background(), ls, "swarm:swm-active:active", false, seeds); rep.Total.InputTokens != 100 || ls.tokenCalls.Load() != 1 {
		t.Fatalf("cold=%+v calls=%d", rep, ls.tokenCalls.Load())
	}
	ls.mu.Lock()
	ls.usage["seed-a"] = lsclient.TokenUsage{InputTokens: 250, OutputTokens: 30, ModelCalls: 2}
	ls.mu.Unlock()
	ls.blockCh = map[string]chan struct{}{"seed-a": gate}
	advance(20 * time.Second)

	t0 := time.Now()
	if rep := ut.AggregateCached(context.Background(), ls, "swarm:swm-active:active", false, seeds); time.Since(t0) > 250*time.Millisecond || rep.Total.InputTokens != 100 {
		t.Fatalf("SWR stale=%+v elapsed=%v", rep.Total, time.Since(t0))
	}
	_ = ut.AggregateCached(context.Background(), ls, "swarm:swm-active:active", false, seeds)
	close(gate)
	ut.WaitBGForTests()
	if rep := ut.AggregateCached(context.Background(), ls, "swarm:swm-active:active", false, seeds); rep.Total.InputTokens != 250 || ls.tokenCalls.Load() != 2 {
		t.Fatalf("refreshed=%+v calls=%d", rep.Total, ls.tokenCalls.Load())
	}
	ls.blockCh = nil
	if rep := ut.AggregateCached(context.Background(), ls, "swarm:swm-term:completed", true, seeds); rep.Total.InputTokens != 250 {
		t.Fatalf("terminal=%+v", rep)
	}
	callsBefore := ls.tokenCalls.Load()
	advance(24 * time.Hour)
	if rep := ut.AggregateCached(context.Background(), ls, "swarm:swm-term:completed", true, seeds); rep.Total.InputTokens != 250 || ls.tokenCalls.Load() != callsBefore {
		t.Fatalf("terminal 24h hit=%+v calls %d->%d", rep.Total, callsBefore, ls.tokenCalls.Load())
	}
}

func TestUsage_PerConvTimeoutHighWaterFallback(t *testing.T) {
	ls := &usageTopoFakeLS{
		trajs: map[string]lsclient.TrajectorySummary{"c-fast": {CascadeID: "c-fast", Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 1}, "c-slow": {CascadeID: "c-slow", Status: "CASCADE_RUN_STATUS_RUNNING", StepCount: 1}},
		usage: map[string]lsclient.TokenUsage{"c-fast": {InputTokens: 100, OutputTokens: 10, ModelCalls: 1}, "c-slow": {InputTokens: 200, OutputTokens: 20, ModelCalls: 1}},
	}
	ut := NewUsageTracker()
	ut.perConvTimeout = 30 * time.Millisecond
	seeds := map[string]string{"c-fast": "@fast", "c-slow": "@slow"}

	if rep := ut.Aggregate(context.Background(), ls, seeds); rep.Partial || rep.Conversations != 2 || rep.Total.InputTokens != 300 {
		t.Fatalf("initial=%+v", rep)
	}
	ls.mu.Lock()
	ls.usage["c-fast"] = lsclient.TokenUsage{InputTokens: 150, OutputTokens: 15, ModelCalls: 2}
	ls.mu.Unlock()
	ls.delay = map[string]time.Duration{"c-slow": 500 * time.Millisecond}
	start := time.Now()
	if rep := ut.Aggregate(context.Background(), ls, seeds); time.Since(start) > 250*time.Millisecond || !rep.Partial || rep.Conversations != 2 || rep.Total.InputTokens != 350 || rep.Total.OutputTokens != 35 {
		t.Fatalf("timeout fallback=%+v elapsed=%v", rep, time.Since(start))
	}
}

func TestUsage_O1ParentChildIndexPriorityAnd12Hops(t *testing.T) {
	trajs, usage := make(map[string]lsclient.TrajectorySummary, 520), make(map[string]lsclient.TokenUsage, 520)
	for i := range 500 {
		cid := fmt.Sprintf("unrelated-%03d", i)
		trajs[cid] = idleTraj(cid, "", "")
	}
	for _, c := range []struct {
		id, p, r string
		tok      int64
	}{{"seed-coord", "", "", 100}, {"seed-w1", "seed-coord", "seed-coord", 200}, {"w1-child", "seed-w1", "seed-coord", 300}} {
		trajs[c.id] = idleTraj(c.id, c.p, c.r)
		usage[c.id] = lsclient.TokenUsage{InputTokens: c.tok, ModelCalls: 1}
	}
	for hop, prev := 1, "w1-child"; hop <= 11; hop++ {
		cid := fmt.Sprintf("hop-%02d", hop)
		trajs[cid] = idleTraj(cid, prev, "seed-coord")
		usage[cid] = lsclient.TokenUsage{InputTokens: 10, ModelCalls: 1}
		prev = cid
	}
	rep := NewUsageTracker().Aggregate(context.Background(), &usageTopoFakeLS{trajs: trajs, usage: usage}, map[string]string{"seed-coord": "@coordinator", "seed-w1": "@worker-1"})
	if rep.Conversations != 14 {
		t.Fatalf("Conversations=%d, want 14", rep.Conversations)
	}
	for _, row := range rep.Breakdown {
		if row.Label == "@worker-1" && row.InputTokens == 610 {
			return
		}
	}
	t.Fatalf("@worker-1 tokens != 610 (breakdown=%+v)", rep.Breakdown)
}
