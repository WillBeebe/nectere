package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/schema"
)

func writeColdRunFixture(t *testing.T, dir, runID, status string, createdAt time.Time, outPayload string) {
	t.Helper()
	nodeStatus := NodeStatusCompleted
	if status == RunStatusRunning {
		nodeStatus = NodeStatusRunning
	} else if status == RunStatusFailed {
		nodeStatus = NodeStatusFailed
	}
	plan, err := schema.ParseAndValidate([]byte(`
version: 1
name: cold-fixture
description: Cold persistence fixture
inputs:
  topic:
    required: false
    default: "mem"
nodes:
  - id: step1
    name: Step 1
    agent: nexum-worker
    skip_goal_gate: true
    prompt: "Run {{inputs.topic}}"
`), "")
	engReq(t, err == nil, "ParseAndValidate fixture: %v", err)
	st := &RunState{
		RunID:               runID,
		PipelineName:        plan.Pipeline.Name,
		PipelineDescription: plan.Pipeline.Description,
		Status:              status,
		CreatedAt:           createdAt,
		UpdatedAt:           createdAt,
		Inputs:              map[string]string{"topic": "mem-" + runID},
		Layers:              plan.Layers,
		Pipeline:            plan.Pipeline,
		Nodes: map[string]*NodeRunState{
			"step1": {
				ID:          "step1",
				Name:        "Step 1",
				Agent:       "nexum-worker",
				SessionMode: schema.SessionModeNew,
				Status:      nodeStatus,
				Outcome:     schema.OutcomeAccepted,
				Output:      outPayload,
			},
		},
	}
	raw, err := json.MarshalIndent(st, "", "  ")
	engReq(t, err == nil, "marshal fixture %s: %v", runID, err)
	err = os.WriteFile(filepath.Join(dir, "runs", runID+".json"), raw, 0o600)
	engReq(t, err == nil, "write fixture %s: %v", runID, err)
}

func TestManager_ColdRunsLazyLoadAndBoundedLRU(t *testing.T) {
	dir := t.TempDir()
	engReq(t, os.MkdirAll(filepath.Join(dir, "runs"), 0o700) == nil, "mkdir runs")
	base := time.Date(2026, 12, 12, 1, 0, 0, 0, time.UTC)

	const totalCompleted = 24
	ids := make([]string, 0, totalCompleted+1)
	for i := 0; i < totalCompleted; i++ {
		id := fmt.Sprintf("dag-cold-%02d", i)
		ids = append(ids, id)
		writeColdRunFixture(t, dir, id, RunStatusCompleted, base.Add(time.Duration(i)*time.Minute), "payload-"+id)
	}
	crashedID := "dag-crashed-99"
	ids = append(ids, crashedID)
	writeColdRunFixture(t, dir, crashedID, RunStatusRunning, base.Add(99*time.Minute), "")

	mgr, err := NewManager(newMockLS(), dir)
	engReq(t, err == nil, "NewManager: %v", err)

	// Boot must NOT retain full RunStates in hot m.runs or pre-fill coldCache.
	mgr.mu.Lock()
	hotCount := len(mgr.runs)
	indexCount := len(mgr.runIndex)
	cacheCount := mgr.coldCache.len()
	mgr.mu.Unlock()
	engReq(t, hotCount == 0, "expected 0 hot runs at boot, got %d", hotCount)
	engReq(t, cacheCount == 0, "expected 0 cached cold runs at boot, got %d", cacheCount)
	engReq(t, indexCount == len(ids), "expected %d indexed runs, got %d", len(ids), indexCount)

	// ListRuns returns all runs sorted newest-first without faulting cold payloads into coldCache.
	listed := mgr.ListRuns()
	engReq(t, len(listed) == len(ids), "ListRuns len=%d want %d", len(listed), len(ids))
	engReq(t, listed[0].RunID == crashedID && listed[0].Status == RunStatusFailed, "crashed run not normalized: %+v", listed[0])
	engReq(t, listed[len(listed)-1].RunID == "dag-cold-00", "expected oldest last, got %s", listed[len(listed)-1].RunID)
	rawListJSON, err := json.Marshal(listed[0])
	engReq(t, err == nil && !strings.Contains(string(rawListJSON), `"nodes":null`), "cold ListRuns serialized nodes:null: %s", rawListJSON)
	mgr.mu.Lock()
	engReq(t, mgr.coldCache.len() == 0, "ListRuns populated coldCache=%d", mgr.coldCache.len())
	mgr.mu.Unlock()

	// Lazy-load 20 cold runs via GetRun -> coldCache stays bounded at defaultColdRunCacheCap (16).
	for i := 0; i < 20; i++ {
		got, ok := mgr.GetRun(ids[i])
		engReq(t, ok && got != nil, "GetRun(%s) missing", ids[i])
		engReq(t, got.Nodes["step1"] != nil && got.Nodes["step1"].Output == "payload-"+ids[i], "GetRun(%s) missing full node payload", ids[i])
	}
	mgr.mu.Lock()
	engReq(t, mgr.coldCache.len() == defaultColdRunCacheCap, "coldCache.len=%d want %d", mgr.coldCache.len(), defaultColdRunCacheCap)
	// Cache currently holds ids[4..19]; promote ids[4] (current tail/LRU) to MRU via GetRun.
	_, existsTail := mgr.coldCache.nodes[ids[4]]
	_, existsOld := mgr.coldCache.nodes[ids[3]]
	mgr.mu.Unlock()
	engReq(t, existsTail && !existsOld, "unexpected initial LRU window: tail=%v old=%v", existsTail, existsOld)

	_, ok := mgr.GetRun(ids[4])
	engReq(t, ok, "promote ids[4]")
	// Load a new cold run (ids[20]); ids[5] (new LRU) should be evicted while ids[4] survives.
	_, ok = mgr.GetRun(ids[20])
	engReq(t, ok, "load ids[20]")

	mgr.mu.Lock()
	_, survivedPromoted := mgr.coldCache.nodes[ids[4]]
	_, evictedLRU := mgr.coldCache.nodes[ids[5]]
	_, cachedNew := mgr.coldCache.nodes[ids[20]]
	finalCacheLen := mgr.coldCache.len()
	mgr.mu.Unlock()
	engReq(t, finalCacheLen == defaultColdRunCacheCap, "final coldCache.len=%d", finalCacheLen)
	engReq(t, survivedPromoted && !evictedLRU && cachedNew, "LRU eviction mismatch: promoted=%v evicted=%v new=%v", survivedPromoted, evictedLRU, cachedNew)

	// CancelRun on cold terminal run is a safe no-op; unknown run returns error.
	engReq(t, mgr.CancelRun(ids[0]) == nil, "CancelRun cold run failed")
	engReq(t, mgr.CancelRun("dag-does-not-exist") != nil, "CancelRun missing should error")
}

func TestManager_ColdRunResumeAndRetire(t *testing.T) {
	dir := t.TempDir()
	engReq(t, os.MkdirAll(filepath.Join(dir, "runs"), 0o700) == nil, "mkdir runs")
	runID := "dag-cold-resume-1"
	writeColdRunFixture(t, dir, runID, RunStatusFailed, time.Now().UTC().Add(-time.Hour), "")

	mgr, err := NewManager(newMockLS(), dir)
	engReq(t, err == nil, "NewManager: %v", err)
	mgr.SetPollInterval(10 * time.Millisecond)

	mgr.mu.Lock()
	engReq(t, len(mgr.runs) == 0 && mgr.coldCache.len() == 0, "expected cold state at boot")
	mgr.mu.Unlock()

	resumed, err := mgr.ResumeRun(context.Background(), runID)
	engReq(t, err == nil && resumed.Status == RunStatusRunning, "ResumeRun: %+v err=%v", resumed, err)
	mgr.WaitAll()

	final, ok := mgr.GetRun(runID)
	engReq(t, ok && final.Status == RunStatusCompleted, "final=%+v ok=%v", final, ok)
	engReq(t, final.Nodes["step1"] != nil && final.Nodes["step1"].Status == NodeStatusCompleted && final.Nodes["step1"].Output != "", "node=%+v", final.Nodes["step1"])

	mgr.mu.Lock()
	hotAfter := len(mgr.runs)
	_, cachedAfter := mgr.coldCache.nodes[runID]
	mgr.mu.Unlock()
	engReq(t, hotAfter == 0 && cachedAfter, "expected terminal run retired from runs (%d) into coldCache (%v)", hotAfter, cachedAfter)
}

func TestManager_ConcurrentFinishAndPersistNoWaitGroupPanic(t *testing.T) {
	mgr, _ := newTestEngineMgr(t, newMockLS(), false)
	plan, err := schema.ParseAndValidate([]byte(`
version: 1
name: concurrent-finish-persist
coordinator:
  enabled: false
nodes:
  - id: n1
    agent: nexum-worker
    skip_goal_gate: true
    prompt: "Run fast concurrent stage"
`), "")
	engReq(t, err == nil, "ParseAndValidate: %v", err)

	const concurrentRuns = 8
	runIDs := make([]string, concurrentRuns)
	var startWG sync.WaitGroup
	stopFlush := make(chan struct{})
	var flushWG sync.WaitGroup
	flushWG.Add(1)
	go func() {
		defer flushWG.Done()
		for {
			select {
			case <-stopFlush:
				return
			default:
				mgr.FlushPersist()
				_ = mgr.ListRuns()
			}
		}
	}()

	for i := 0; i < concurrentRuns; i++ {
		idx := i
		startWG.Add(1)
		go func() {
			defer startWG.Done()
			st, sErr := mgr.StartRun(context.Background(), plan, nil, nil)
			if sErr != nil {
				t.Errorf("StartRun(%d): %v", idx, sErr)
				return
			}
			runIDs[idx] = st.RunID
			_, _ = mgr.GetRun(st.RunID)
		}()
	}
	startWG.Wait()
	mgr.WaitAll()
	close(stopFlush)
	flushWG.Wait()

	for i, id := range runIDs {
		engReq(t, id != "", "missing runID[%d]", i)
		final, ok := mgr.GetRun(id)
		engReq(t, ok && final.Status == RunStatusCompleted, "run %s final=%+v ok=%v", id, final, ok)
	}
	mgr.mu.Lock()
	hotAfter := len(mgr.runs)
	cacheAfter := mgr.coldCache.len()
	mgr.mu.Unlock()
	engReq(t, hotAfter == 0 && cacheAfter == concurrentRuns, "expected 0 hot runs (%d) and %d cached (%d)", hotAfter, concurrentRuns, cacheAfter)
}

func TestStructLayouts_EngineAndLedgerPtrData(t *testing.T) {
	typeContainsPtr := func(t reflect.Type) bool {
		var walk func(reflect.Type) bool
		walk = func(rt reflect.Type) bool {
			switch rt.Kind() {
			case reflect.Ptr, reflect.UnsafePointer, reflect.Map, reflect.Slice, reflect.String, reflect.Func, reflect.Interface, reflect.Chan:
				return true
			case reflect.Array:
				return rt.Len() > 0 && walk(rt.Elem())
			case reflect.Struct:
				for i := 0; i < rt.NumField(); i++ {
					if walk(rt.Field(i).Type) {
						return true
					}
				}
				return false
			default:
				return false
			}
		}
		return walk(t)
	}

	var calcPtrBytes func(reflect.Type) uintptr
	calcPtrBytes = func(rt reflect.Type) uintptr {
		switch rt.Kind() {
		case reflect.Ptr, reflect.UnsafePointer, reflect.Map, reflect.Slice, reflect.String, reflect.Func, reflect.Chan:
			return unsafe.Sizeof(uintptr(0))
		case reflect.Interface:
			return 2 * unsafe.Sizeof(uintptr(0))
		case reflect.Array:
			if rt.Len() == 0 {
				return 0
			}
			elemPtr := calcPtrBytes(rt.Elem())
			if elemPtr == 0 {
				return 0
			}
			return uintptr(rt.Len()-1)*rt.Elem().Size() + elemPtr
		case reflect.Struct:
			var maxEnd uintptr
			for i := 0; i < rt.NumField(); i++ {
				f := rt.Field(i)
				if fp := calcPtrBytes(f.Type); fp > 0 {
					if end := f.Offset + fp; end > maxEnd {
						maxEnd = end
					}
				}
			}
			return maxEnd
		default:
			return 0
		}
	}

	assertScalarsLast := func(name string, v any) {
		rt := reflect.TypeOf(v)
		sawScalar := false
		for i := 0; i < rt.NumField(); i++ {
			f := rt.Field(i)
			hasPtr := typeContainsPtr(f.Type)
			if !hasPtr {
				sawScalar = true
			} else if sawScalar {
				t.Fatalf("%s has pointer-containing field %s (%s) after pure-scalar field", name, f.Name, f.Type)
			}
		}
		t.Logf("%-28s size=%4d ptrbytes=%4d", name, rt.Size(), calcPtrBytes(rt))
	}

	assertScalarsLast("engine.Manager", Manager{})
	assertScalarsLast("engine.RunState", RunState{})
	assertScalarsLast("engine.NodeRunState", NodeRunState{})
	assertScalarsLast("engine.GateRunState", GateRunState{})
	// Log nexumledger struct layout telemetry (ledger pointer-first reorder is ported separately).
	for _, item := range []struct {
		name string
		val  any
	}{
		{"nexumledger.RunLedger", nexumledger.RunLedger{}},
		{"nexumledger.ActiveAttempt", nexumledger.ActiveAttempt{}},
		{"nexumledger.FinalizedNode", nexumledger.FinalizedNode{}},
	} {
		rt := reflect.TypeOf(item.val)
		t.Logf("%-28s size=%4d ptrbytes=%4d", item.name, rt.Size(), calcPtrBytes(rt))
	}
}
