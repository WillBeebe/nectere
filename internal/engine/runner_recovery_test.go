package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/coordinator"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

type fallbackReviewLS struct {
	*mockLS
	review string
}

func (ls *fallbackReviewLS) GetCascadeTrajectory(ctx context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	ls.mu.Lock()
	isCoordinator := ls.convAgents[cid] == "dag-coordinator"
	ls.mu.Unlock()
	if isCoordinator {
		return &lsclient.TrajectorySnapshot{CascadeID: cid, LastReply: ls.review}, nil
	}
	return ls.mockLS.GetCascadeTrajectory(ctx, cid)
}

func TestRunner_FallbackMalformedReviewCannotAcceptProvisionalWork(t *testing.T) {
	for _, reply := range []string{"", "Looks good", `{"verdict":"APPROVE"}`, `{"verdict":`} {
		t.Run(reply, func(t *testing.T) {
			ls := &fallbackReviewLS{mockLS: newMockLS(), review: reply}
			m, err := NewManager(ls, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer m.WaitAll()
			plan, err := schema.ParseAndValidate([]byte("name: fallback\ncoordinator:\n  on_budget_exhausted: accept\nnodes:\n  - {id: task, agent: nexum-worker, prompt: work}\n"), "")
			if err != nil {
				t.Fatal(err)
			}
			res, err := m.runNexumFallbackGoalGate(t.Context(), "run", plan, plan.Pipeline.Nodes[0], "worker", "", nil,
				"goal", "criteria", "incomplete proof", coordinator.NodeExecResult{Outcome: nex.TaskAccepted}, nil, nil)
			if err == nil || res.Outcome == nex.TaskAccepted {
				t.Fatalf("malformed review accepted provisional result: %+v, %v", res, err)
			}
		})
	}
}

type cancellationBarrierLS struct {
	*mockLS
	waitEntered   chan struct{}
	cancelEntered chan struct{}
	cancelRelease chan struct{}
	waits         atomic.Int32
}

func (ls *cancellationBarrierLS) WaitForConversationFullyIdle(ctx context.Context, _ string, _ bool) (bool, error) {
	if ls.waits.Add(1) == 1 {
		close(ls.waitEntered)
		<-ctx.Done()
		return false, ctx.Err()
	}
	return false, nil
}
func (ls *cancellationBarrierLS) CancelCascadeInvocation(ctx context.Context, _ string, _ bool) error {
	close(ls.cancelEntered)
	select {
	case <-ls.cancelRelease:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func awaitRunSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for run lifecycle signal")
	}
}

const recoveryPipeline = "name: recovery\ncoordinator:\n  enabled: false\nnodes:\n  - {id: task, agent: nexum-worker, prompt: work, skip_goal_gate: true}\n"

func TestRunner_ResumeWaitsForHostCancellationCleanup(t *testing.T) {
	ls := &cancellationBarrierLS{mockLS: newMockLS(), waitEntered: make(chan struct{}), cancelEntered: make(chan struct{}), cancelRelease: make(chan struct{})}
	m, err := NewManager(ls, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(ls.cancelRelease) }) }
	defer func() { release(); m.WaitAll() }()
	plan, err := schema.ParseAndValidate([]byte(recoveryPipeline), "")
	if err != nil {
		t.Fatal(err)
	}
	st, err := m.StartRun(t.Context(), plan, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	awaitRunSignal(t, ls.waitEntered)
	cancelDone := make(chan struct{})
	go func() { defer close(cancelDone); _ = m.CancelRun(st.RunID) }()
	awaitRunSignal(t, ls.cancelEntered)
	m.WaitAll()
	finished, _ := m.GetRun(st.RunID)
	if finished.Status != RunStatusCancelled {
		t.Fatalf("run did not finish cancellation: %s", finished.Status)
	}
	if _, err := m.ResumeRun(t.Context(), st.RunID); err == nil || !strings.Contains(err.Error(), "cleanup") {
		t.Fatalf("resume overlapped old host cancellation: %v", err)
	}
	release()
	awaitRunSignal(t, cancelDone)
	if _, err := m.ResumeRun(t.Context(), st.RunID); err != nil {
		t.Fatalf("resume after cleanup: %v", err)
	}
	m.WaitAll()
	finished, _ = m.GetRun(st.RunID)
	if finished.Status != RunStatusCompleted {
		t.Fatalf("resumed run failed: %s %s", finished.Status, finished.Error)
	}
}

func TestRunner_ResumeWaitsForTerminalPersistence(t *testing.T) {
	m, err := NewManager(newMockLS(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	var enteredOnce, releaseOnce sync.Once
	// Delay this writer so terminal state is visible while finishRun is still
	// draining its execution's queued snapshot. Release starts the real writer.
	held := make(chan struct{})
	m.persistActive, m.persistDone = true, held
	unblock := func() { releaseOnce.Do(func() { go m.runPersistWorker(held) }) }
	defer func() { unblock(); m.WaitAll() }()
	m.SetChangeListener(func(_, status string) {
		if status == RunStatusCompleted {
			enteredOnce.Do(func() { close(entered) })
		}
	})
	plan, err := schema.ParseAndValidate([]byte(recoveryPipeline), "")
	if err != nil {
		t.Fatal(err)
	}
	st, err := m.StartRun(t.Context(), plan, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	awaitRunSignal(t, entered)
	if err := m.CancelRun(st.RunID); err != nil {
		t.Fatal(err)
	}
	finished, _ := m.GetRun(st.RunID)
	if finished.Status != RunStatusCompleted {
		t.Fatalf("late cancellation changed completed run: %s", finished.Status)
	}
	if _, err := m.ResumeRun(t.Context(), st.RunID); err == nil {
		t.Fatal("resume overlapped terminal persistence and callbacks")
	}
	unblock()
	m.WaitAll()
	if _, err := m.ResumeRun(t.Context(), st.RunID); err != nil {
		t.Fatalf("resume after persistence: %v", err)
	}
	m.WaitAll()
}

func TestRunner_FlushPersistConcurrentWriterRestarts(t *testing.T) {
	m, err := NewManager(nil, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer m.WaitAll()
	const workers, snapshots = 6, 40
	var writers sync.WaitGroup
	seen := make(map[chan struct{}]bool)
	for worker := 0; worker < workers; worker++ {
		writers.Add(1)
		go func(worker int) {
			defer writers.Done()
			st := &RunState{RunID: fmt.Sprintf("run-%d", worker)}
			for version := 0; version < snapshots; version++ {
				status := fmt.Sprintf("completed-%d", version)
				m.mu.Lock()
				st.Status = status
				m.persistLocked(st)
				seen[m.persistDone] = true
				m.mu.Unlock()
				m.FlushPersist()
				raw, err := os.ReadFile(filepath.Join(m.dataDir, "runs", st.RunID+".json"))
				if err != nil {
					t.Errorf("flushed snapshot missing: %v", err)
					return
				}
				var disk RunState
				if err := json.Unmarshal(raw, &disk); err != nil || disk.Status != status {
					t.Errorf("FlushPersist returned before intended snapshot: got %q want %q err=%v", disk.Status, status, err)
					return
				}
			}
		}(worker)
	}
	writers.Wait()
	if len(seen) < 2 {
		t.Fatal("fixture did not exercise persistence writer restarts")
	}
}
