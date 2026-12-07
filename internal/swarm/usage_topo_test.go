package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/internal/lsclient"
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
}

func (f *usageTopoFakeLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	f.allTrajCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.trajsErr != nil {
		return nil, f.trajsErr
	}
	out := make(map[string]lsclient.TrajectorySummary, len(f.trajs))
	for k, v := range f.trajs {
		out[k] = v
	}
	return out, nil
}

func (f *usageTopoFakeLS) GetCascadeTokenUsage(_ context.Context, cascadeID string) (*lsclient.TokenUsage, error) {
	f.tokenCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if err, ok := f.usageErr[cascadeID]; ok {
		return nil, err
	}
	u := f.usage[cascadeID]
	return &u, nil
}

func TestUsageTopology_TreeAndZeroExtraRPCs(t *testing.T) {
	ls := &usageTopoFakeLS{
		trajs: map[string]lsclient.TrajectorySummary{
			"seed-coord":  {CascadeID: "seed-coord", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 3},
			"seed-worker": {CascadeID: "seed-worker", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 2},
			"sub-a":       {CascadeID: "sub-a", ParentConversationID: "seed-coord", RootConversationID: "seed-coord", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 4},
			"sub-b":       {CascadeID: "sub-b", ParentConversationID: "seed-coord", RootConversationID: "seed-coord", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 2},
			"sub-c":       {CascadeID: "sub-c", ParentConversationID: "seed-worker", RootConversationID: "seed-worker", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 2},
			"leaf-1":      {CascadeID: "leaf-1", ParentConversationID: "sub-a", RootConversationID: "seed-coord", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 1},
			"leaf-2":      {CascadeID: "leaf-2", ParentConversationID: "sub-a", RootConversationID: "seed-coord", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 1},
			"leaf-3":      {CascadeID: "leaf-3", ParentConversationID: "sub-a", RootConversationID: "seed-coord", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 1},
			"deep-1":      {CascadeID: "deep-1", ParentConversationID: "leaf-1", RootConversationID: "seed-coord", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 1},
		},
		usage: map[string]lsclient.TokenUsage{
			"seed-coord":  {InputTokens: 100, OutputTokens: 10, ModelCalls: 1},
			"seed-worker": {InputTokens: 100, OutputTokens: 10, ModelCalls: 1},
			"sub-a":       {InputTokens: 100, OutputTokens: 10, ModelCalls: 1},
			"sub-b":       {InputTokens: 100, OutputTokens: 10, ModelCalls: 1},
			"sub-c":       {InputTokens: 100, OutputTokens: 10, ModelCalls: 1},
			"leaf-1":      {InputTokens: 100, OutputTokens: 10, ModelCalls: 1},
			"leaf-2":      {InputTokens: 100, OutputTokens: 10, ModelCalls: 1},
			"leaf-3":      {InputTokens: 100, OutputTokens: 10, ModelCalls: 1},
			"deep-1":      {InputTokens: 100, OutputTokens: 10, ModelCalls: 1},
		},
	}

	ut := NewUsageTracker()
	rep := ut.Aggregate(context.Background(), ls, map[string]string{
		"seed-coord":  "@coordinator",
		"seed-worker": "@worker-1",
	})

	if rep.Conversations != 9 {
		t.Fatalf("Conversations = %d, want 9", rep.Conversations)
	}
	if rep.DirectSeedCount != 2 {
		t.Errorf("DirectSeedCount = %d, want 2", rep.DirectSeedCount)
	}
	if rep.TransitiveSubagentCount != 7 {
		t.Errorf("TransitiveSubagentCount = %d, want 7", rep.TransitiveSubagentCount)
	}
	if rep.EffectiveMaxDepth != 3 {
		t.Errorf("EffectiveMaxDepth = %d, want 3", rep.EffectiveMaxDepth)
	}
	if rep.EffectiveMaxWidth != 3 {
		t.Errorf("EffectiveMaxWidth = %d, want 3", rep.EffectiveMaxWidth)
	}
	if rep.EffectiveMaxBranching != 3 {
		t.Errorf("EffectiveMaxBranching = %d, want 3", rep.EffectiveMaxBranching)
	}
	if got := ls.allTrajCalls.Load(); got != 1 {
		t.Errorf("GetAllCascadeTrajectories calls = %d, want 1", got)
	}
	if got := ls.tokenCalls.Load(); got != 9 {
		t.Errorf("GetCascadeTokenUsage calls = %d, want 9", got)
	}
}

func TestUsageTopology_RootOnlyFallback(t *testing.T) {
	ls := &usageTopoFakeLS{
		trajs: map[string]lsclient.TrajectorySummary{
			"seed-1":            {CascadeID: "seed-1", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 2},
			"sub-root-only":     {CascadeID: "sub-root-only", ParentConversationID: "", RootConversationID: "seed-1", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 1},
			"sub-unknown-par":   {CascadeID: "sub-unknown-par", ParentConversationID: "external-conv", RootConversationID: "seed-1", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 1},
			"sub-nested-via-ro": {CascadeID: "sub-nested-via-ro", ParentConversationID: "sub-root-only", RootConversationID: "seed-1", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 1},
		},
		usage: map[string]lsclient.TokenUsage{
			"seed-1":            {InputTokens: 50, ModelCalls: 1},
			"sub-root-only":     {InputTokens: 50, ModelCalls: 1},
			"sub-unknown-par":   {InputTokens: 50, ModelCalls: 1},
			"sub-nested-via-ro": {InputTokens: 50, ModelCalls: 1},
		},
	}

	ut := NewUsageTracker()
	rep := ut.Aggregate(context.Background(), ls, map[string]string{"seed-1": "@coordinator"})

	if rep.DirectSeedCount != 1 {
		t.Errorf("DirectSeedCount = %d, want 1", rep.DirectSeedCount)
	}
	if rep.TransitiveSubagentCount != 3 {
		t.Errorf("TransitiveSubagentCount = %d, want 3", rep.TransitiveSubagentCount)
	}
	if rep.EffectiveMaxDepth != 2 {
		t.Errorf("EffectiveMaxDepth = %d, want 2", rep.EffectiveMaxDepth)
	}
	if rep.EffectiveMaxWidth != 2 {
		t.Errorf("EffectiveMaxWidth = %d, want 2", rep.EffectiveMaxWidth)
	}
	if rep.EffectiveMaxBranching != 2 {
		t.Errorf("EffectiveMaxBranching = %d, want 2", rep.EffectiveMaxBranching)
	}
}

func TestUsageTopology_ParentCyclesTerminateCleanly(t *testing.T) {
	ls := &usageTopoFakeLS{
		trajs: map[string]lsclient.TrajectorySummary{
			"seed-1": {CascadeID: "seed-1", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 1},
			"cyc-a":  {CascadeID: "cyc-a", ParentConversationID: "cyc-b", RootConversationID: "seed-1", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 1},
			"cyc-b":  {CascadeID: "cyc-b", ParentConversationID: "cyc-a", RootConversationID: "seed-1", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 1},
			"self-c": {CascadeID: "self-c", ParentConversationID: "self-c", RootConversationID: "seed-1", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 1},
		},
		usage: map[string]lsclient.TokenUsage{
			"seed-1": {InputTokens: 10, ModelCalls: 1},
			"cyc-a":  {InputTokens: 10, ModelCalls: 1},
			"cyc-b":  {InputTokens: 10, ModelCalls: 1},
			"self-c": {InputTokens: 10, ModelCalls: 1},
		},
	}

	ut := NewUsageTracker()
	rep := ut.Aggregate(context.Background(), ls, map[string]string{"seed-1": "@coordinator"})

	if rep.DirectSeedCount != 1 {
		t.Errorf("DirectSeedCount = %d, want 1", rep.DirectSeedCount)
	}
	if rep.TransitiveSubagentCount != 3 {
		t.Errorf("TransitiveSubagentCount = %d, want 3", rep.TransitiveSubagentCount)
	}
	if rep.EffectiveMaxDepth != 2 {
		t.Errorf("EffectiveMaxDepth = %d, want 2", rep.EffectiveMaxDepth)
	}
	if rep.EffectiveMaxWidth != 2 {
		t.Errorf("EffectiveMaxWidth = %d, want 2", rep.EffectiveMaxWidth)
	}
	if got := ls.allTrajCalls.Load(); got != 1 {
		t.Errorf("GetAllCascadeTrajectories calls = %d, want 1", got)
	}

	// Direct unit check for an unresolvable pure cycle with no root fallback.
	seedSet := map[string]struct{}{"seed-1": {}}
	convToLabel := map[string]string{"seed-1": "@c", "orphan-a": "@c", "orphan-b": "@c"}
	trajs := map[string]lsclient.TrajectorySummary{
		"orphan-a": {CascadeID: "orphan-a", ParentConversationID: "orphan-b"},
		"orphan-b": {CascadeID: "orphan-b", ParentConversationID: "orphan-a"},
	}
	ds, ts, md, mw, mb := computeUsageTopology(seedSet, convToLabel, trajs)
	if ds != 1 || ts != 2 || md != 0 || mw != 1 || mb != 0 {
		t.Errorf("pure cycle topology = (%d,%d,%d,%d,%d), want (1,2,0,1,0)", ds, ts, md, mw, mb)
	}

	// Regression check for asymmetric cycle (A->B with no root, B->A with RootConversationID=seed-1):
	// must deterministically resolve B (depth 1) and A (depth 2) regardless of map iteration order.
	asymConvToLabel := map[string]string{"seed-1": "@c", "asym-a": "@c", "asym-b": "@c"}
	asymTrajs := map[string]lsclient.TrajectorySummary{
		"asym-a": {CascadeID: "asym-a", ParentConversationID: "asym-b"},
		"asym-b": {CascadeID: "asym-b", ParentConversationID: "asym-a", RootConversationID: "seed-1"},
	}
	for i := 0; i < 50; i++ {
		ds, ts, md, mw, mb = computeUsageTopology(seedSet, asymConvToLabel, asymTrajs)
		if ds != 1 || ts != 2 || md != 2 || mw != 1 || mb != 1 {
			t.Fatalf("iter %d: asymmetric cycle topology = (%d,%d,%d,%d,%d), want (1,2,2,1,1)", i, ds, ts, md, mw, mb)
		}
	}
}

func TestUsageTopology_NoAllTrajsAndOmitEmptyJSON(t *testing.T) {
	ls := &usageTopoFakeLS{
		trajsErr: errors.New("ls unavailable"),
		usage: map[string]lsclient.TokenUsage{
			"seed-1": {InputTokens: 10, ModelCalls: 1},
			"seed-2": {InputTokens: 20, ModelCalls: 1},
		},
	}

	ut := NewUsageTracker()
	rep := ut.Aggregate(context.Background(), ls, map[string]string{
		"seed-1": "@w1",
		"seed-2": "@w2",
	})

	if rep.DirectSeedCount != 2 {
		t.Errorf("DirectSeedCount = %d, want 2", rep.DirectSeedCount)
	}
	if rep.TransitiveSubagentCount != 0 || rep.EffectiveMaxDepth != 0 || rep.EffectiveMaxBranching != 0 {
		t.Errorf("unexpected non-zero subagent metrics: %+v", rep)
	}
	if rep.EffectiveMaxWidth != 2 {
		t.Errorf("EffectiveMaxWidth = %d, want 2", rep.EffectiveMaxWidth)
	}

	raw, err := json.Marshal(rep)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	for _, omitted := range []string{"transitive_subagent_count", "effective_max_depth", "effective_max_branching"} {
		if _, exists := m[omitted]; exists {
			t.Errorf("expected %q to be omitted when zero, got %v", omitted, m[omitted])
		}
	}

	emptyRep := ut.Aggregate(context.Background(), ls, nil)
	if emptyRep.DirectSeedCount != 0 || emptyRep.EffectiveMaxWidth != 0 {
		t.Errorf("expected zero topology for empty seeds, got %+v", emptyRep)
	}
}

func TestUsageTopology_PartialTokenFailurePreservesTopology(t *testing.T) {
	ls := &usageTopoFakeLS{
		trajs: map[string]lsclient.TrajectorySummary{
			"seed-1": {CascadeID: "seed-1", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 1},
			"sub-1":  {CascadeID: "sub-1", ParentConversationID: "seed-1", RootConversationID: "seed-1", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 1},
			"sub-2":  {CascadeID: "sub-2", ParentConversationID: "seed-1", RootConversationID: "seed-1", Status: "CASCADE_RUN_STATUS_IDLE", StepCount: 1},
		},
		usage: map[string]lsclient.TokenUsage{
			"seed-1": {InputTokens: 10, ModelCalls: 1},
			"sub-1":  {InputTokens: 10, ModelCalls: 1},
		},
		usageErr: map[string]error{
			"sub-2": errors.New("rpc timeout"),
		},
	}

	ut := NewUsageTracker()
	rep := ut.Aggregate(context.Background(), ls, map[string]string{"seed-1": "@c"})

	if !rep.Partial {
		t.Errorf("expected Partial=true when a token RPC fails")
	}
	if rep.Conversations != 2 {
		t.Errorf("Conversations = %d, want 2", rep.Conversations)
	}
	if rep.DirectSeedCount != 1 || rep.TransitiveSubagentCount != 2 || rep.EffectiveMaxDepth != 1 || rep.EffectiveMaxWidth != 2 || rep.EffectiveMaxBranching != 2 {
		t.Errorf("unexpected topology: %+v", rep)
	}
}
