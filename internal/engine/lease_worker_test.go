package engine

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/schema"
)

func workerFixture(t *testing.T) (*Manager, []string) {
	t.Helper()
	workspace, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spec := leaseworker.Spec{Workspace: workspace, Command: []string{"/bin/echo", "verified"}, CPUPercent: 100, MemoryBytes: 1 << 26, TimeoutSeconds: 15}
	raw, err := json.Marshal(map[string]leaseworker.Spec{"probe": spec})
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "profiles.json")
	if err := os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(leaseworker.ProfilesEnv, file)
	m, err := NewManager(nil, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m.SetPollInterval(5 * time.Millisecond)
	return m, []string{(&url.URL{Scheme: "file", Path: workspace}).String()}
}

func TestLeaseWorkerDAGRetriesAndVerifiedResume(t *testing.T) {
	m, ws := workerFixture(t)
	plan, err := schema.ParseAndValidate([]byte(`name: workers
gates:
  - id: decision
    voters: [build]
    options: [approve, reject]
nodes:
  - id: build
    lease_worker: probe
    max_retries: 1
  - id: check
    lease_worker: probe
    depends_on: [build]
    gate_dependencies: [{gate: decision, option: approve}]
`), "")
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	m.runWorker = func(_ context.Context, _ leaseworker.Spec, _ string, _ time.Time) (string, error) {
		calls++
		if calls == 1 {
			return "untrusted partial", errors.New("worker failed")
		}
		return "ACCORD_VOTE: approve", nil
	}
	st, err := m.StartRun(context.Background(), plan, nil, ws)
	if err != nil {
		t.Fatal(err)
	}
	m.WaitAll()
	st, _ = m.GetRun(st.RunID)
	build := st.Nodes["build"]
	if st.Status != RunStatusCompleted || calls != 3 || build.Attempts != 2 || build.Output != "ACCORD_VOTE: approve" || build.ConversationID != "" || build.Outcome != schema.OutcomeAccepted || build.Finalized == nil {
		t.Fatalf("calls=%d status=%s run error=%s worker error=%s outcome=%s output=%q", calls, st.Status, st.Error, build.Error, build.Outcome, build.Output)
	}
	if err := nexumledger.VerifyWorkerHandoff(*build.Finalized, build.WorkerGrantDigest, build.Output); err != nil {
		t.Fatal(err)
	}
	reloaded, err := NewManager(nil, m.dataDir)
	if err != nil {
		t.Fatal(err)
	}
	reloaded.runWorker = func(context.Context, leaseworker.Spec, string, time.Time) (string, error) {
		return "", errors.New("completed checkpoint executed again")
	}
	if _, err := reloaded.ResumeRun(context.Background(), st.RunID); err != nil {
		t.Fatal(err)
	}
	reloaded.WaitAll()
	restored, _ := reloaded.GetRun(st.RunID)
	if restored.Status != RunStatusCompleted || restored.Nodes["build"].WorkerReceipt == nil || restored.Nodes["build"].WorkerReceipt.Head != build.Finalized.Head {
		t.Fatalf("resume status=%s err=%s", restored.Status, restored.Error)
	}
	reloaded.mu.Lock()
	if stCur, ok := reloaded.runs[st.RunID]; ok {
		stCur.Nodes["build"].Output = "tampered"
	} else if stCur, ok := reloaded.coldCache.get(st.RunID); ok {
		stCur.Nodes["build"].Output = "tampered"
	} else {
		reloaded.mu.Unlock()
		t.Fatalf("expected run %s in runs or coldCache", st.RunID)
	}
	reloaded.mu.Unlock()
	if _, err := reloaded.ResumeRun(context.Background(), st.RunID); err != nil {
		t.Fatal(err)
	}
	reloaded.WaitAll()
	restored, _ = reloaded.GetRun(st.RunID)
	if restored.Status != RunStatusFailed || !strings.Contains(restored.Error, "invalid worker receipt") {
		t.Fatalf("tampered resume status=%s err=%s", restored.Status, restored.Error)
	}
}

func TestLeaseWorkerLeaseLossStopsRunningProcess(t *testing.T) {
	m, _ := workerFixture(t)
	m.runWorker = func(ctx context.Context, _ leaseworker.Spec, _ string, _ time.Time) (string, error) {
		<-ctx.Done()
		return "discard", ctx.Err()
	}
	revoked := errors.New("generation changed")
	checks := 0
	output, err := m.executeLeaseWorker(context.Background(), leaseworker.Spec{}, "", time.Now().Add(time.Second), func() error {
		checks++
		if checks > 1 {
			return revoked
		}
		return nil
	})
	if output != "" || !errors.Is(err, revoked) || checks < 2 {
		t.Fatalf("output=%q err=%v checks=%d", output, err, checks)
	}
}

func TestLeaseWorkerDiscardsUnpublishableOutput(t *testing.T) {
	for _, reason := range []string{"cancel", "binary"} {
		t.Run(reason, func(t *testing.T) {
			m, ws := workerFixture(t)
			plan, err := schema.ParseAndValidate([]byte(`name: workers
nodes:
  - {id: test, lease_worker: probe, on_failure: continue}
  - id: on_rejection
    lease_worker: probe
    depends_on: [{node: test, outcome: rejected}]
`), "")
			if err != nil {
				t.Fatal(err)
			}
			entered := make(chan struct{})
			calls := 0
			m.runWorker = func(ctx context.Context, _ leaseworker.Spec, _ string, _ time.Time) (string, error) {
				calls++
				if calls > 1 {
					return "handled rejection", nil
				}
				close(entered)
				if reason == "cancel" {
					<-ctx.Done()
					return "discard", nil
				}
				return string([]byte{0xff}), nil
			}
			st, err := m.StartRun(t.Context(), plan, nil, ws)
			if err != nil {
				t.Fatal(err)
			}
			wantStatus := RunStatusFailed
			if reason == "cancel" {
				select {
				case <-entered:
				case <-time.After(10 * time.Second):
					t.Fatal("worker never started")
				}
				if err := m.CancelRun(st.RunID); err != nil {
					t.Fatal(err)
				}
				wantStatus = RunStatusCancelled
			}
			m.WaitAll()
			st, _ = m.GetRun(st.RunID)
			node := st.Nodes["test"]
			if st.Status != wantStatus || node.Outcome != schema.OutcomeRejected || node.Output != "" || node.Finalized == nil {
				t.Fatalf("status=%s error=%q outcome=%s output=%q", st.Status, st.Error, node.Outcome, node.Output)
			}
			if reason == "binary" && st.Nodes["on_rejection"].Output != "handled rejection" {
				t.Fatalf("rejection handler status=%s error=%s", st.Nodes["on_rejection"].Status, st.Nodes["on_rejection"].Error)
			}
			if reason == "binary" {
				prior := st.Nodes["on_rejection"].Finalized
				if _, err := m.ResumeRun(t.Context(), st.RunID); err != nil {
					t.Fatal(err)
				}
				m.WaitAll()
				st, _ = m.GetRun(st.RunID)
				imported := st.Nodes["on_rejection"].WorkerReceipt
				if st.Status != RunStatusCompleted || calls != 3 || imported == nil || imported.Head != prior.Head {
					t.Fatalf("resume calls=%d status=%s error=%s", calls, st.Status, st.Error)
				}
			}
		})
	}
}

func TestLeaseWorkerWorkspaceExcludesAuthority(t *testing.T) {
	m, ws := workerFixture(t)
	spec, _, err := leaseworker.Resolve("probe", ws)
	if err != nil {
		t.Fatal(err)
	}
	m.dataDir = filepath.Join(spec.Workspace, "nectere-state")
	if err := os.Mkdir(m.dataDir, 0700); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m.resolveWorker("probe", ws); err == nil {
		t.Fatal("allowed access to Nectere's data directory")
	}
	t.Setenv("PLUGIN_DATA", m.dataDir)
	m.dataDir = t.TempDir()
	if _, _, err := m.resolveWorker("probe", ws); err == nil {
		t.Fatal("allowed access to a separately configured plugin data directory")
	}
}
