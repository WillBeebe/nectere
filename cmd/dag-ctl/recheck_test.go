package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/engine"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/recheck"
	"github.com/WillBeebe/nectere/internal/server"
	"github.com/WillBeebe/vestigium"
)

// Only the model is simulated. The HTTP API, run manager, Nexum ledger and
// Vestigium graph are real. No user runtime or credentials are needed.
type offlineRecheckModel struct {
	lsclient.API
	calls atomic.Int32
}

func (*offlineRecheckModel) GetModels(context.Context) ([]lsclient.ModelInfo, error) { return nil, nil }
func (*offlineRecheckModel) ResolveModel(context.Context, string) (lsclient.ResolvedModel, error) {
	return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO", Label: "Gemini Pro"}, nil
}
func (m *offlineRecheckModel) StartCascade(_ context.Context, params lsclient.StartCascadeParams) (string, error) {
	return fmt.Sprintf("%s-%d", params.AgentName, m.calls.Add(1)), nil
}
func (*offlineRecheckModel) SendUserCascadeMessage(context.Context, lsclient.SendMessageParams) error {
	return nil
}
func (*offlineRecheckModel) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return false, nil
}
func (*offlineRecheckModel) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return map[string]lsclient.TrajectorySummary{}, nil
}
func (*offlineRecheckModel) GetCascadeTrajectory(_ context.Context, id string) (*lsclient.TrajectorySnapshot, error) {
	reply := "checked " + id
	if strings.HasPrefix(id, "dag-coordinator-") {
		reply = `{"verdict":"ACCEPT","assessment":"Verified"}`
	}
	return &lsclient.TrajectorySnapshot{CascadeID: id, StepCount: 4, LastReply: reply}, nil
}

func recheckFile(t *testing.T, path, content string) string {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func recheckGraph(t *testing.T, now time.Time) (string, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "claims.json")
	g := vestigium.New()
	for _, node := range []struct {
		id   string
		deps []string
	}{
		{"source", nil}, {"build", []string{"source"}}, {"release", []string{"build"}}, {"independent", nil},
	} {
		_, err := g.Add(vestigium.ClaimInput{ID: node.id, Author: "test", Dependencies: node.deps, Confidence: 1, Expiry: now.Add(time.Hour), EvidenceSHA256: vestigium.DigestString(node.id)}, now.Add(-time.Hour))
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := vestigium.Save(path, g); err != nil {
		t.Fatal(err)
	}
	config := recheckFile(t, filepath.Join(dir, "bindings.json"), `{"bindings":{
 "build":{"pipeline_path":"check.yaml","inputs":{"task":"build"},"node":"verify","ttl":"4h"},
 "release":{"pipeline_path":"check.yaml","inputs":{"task":"release"},"node":"verify","ttl":"8h"},
 "independent":{"pipeline_path":"check.yaml","inputs":{"task":"independent"},"node":"verify","ttl":"12h"}
 }}`)
	recheckFile(t, filepath.Join(dir, "check.yaml"), `name: verify-claim
inputs:
  task:
    required: true
nodes:
  - id: verify
    agent: verifier
    model: Gemini Pro
    prompt: "Verify {{inputs.task}}"
`)
	return path, config
}

func reviseSource(t *testing.T, path string, now time.Time) {
	t.Helper()
	if err := vestigium.Update(path, func(g *vestigium.Graph) error {
		digest := vestigium.DigestString("new source")
		_, err := g.Revise(vestigium.ClaimRevision{ID: "source", EvidenceSHA256: &digest}, now)
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func startRecheckSidecar(t *testing.T) *engine.Manager {
	t.Helper()
	dir := t.TempDir()
	model := new(offlineRecheckModel)
	mgr, err := engine.NewManager(model, dir)
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetPollInterval(5 * time.Millisecond)
	t.Cleanup(mgr.WaitAll)
	const token = "offline-recheck-token"
	svc := server.New(server.Config{Manager: mgr, LS: model, Token: token, DataDir: dir, PluginRoot: dir})
	ts := httptest.NewServer(svc.Handler())
	t.Cleanup(ts.Close)
	rt := mcp.RuntimeInfo{Port: ts.Listener.Addr().(*net.TCPAddr).Port, Token: token, PID: os.Getpid()}
	raw, err := json.Marshal(rt)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("NECTERE_RUNTIME_FILE", recheckFile(t, filepath.Join(dir, "runtime.json"), string(raw)))
	return mgr
}

func TestRecheckThroughSidecar(t *testing.T) {
	now := time.Now().UTC()
	path, config := recheckGraph(t, now)
	reviseSource(t, path, now)
	mgr := startRecheckSidecar(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	run := func(flags ...string) []recheck.Item {
		t.Helper()
		var out bytes.Buffer
		args := append([]string{"--graph", path, "--bindings", config}, flags...)
		if err := runRecheck(ctx, args, &out, executePipeline, time.Now); err != nil {
			t.Fatalf("%v, report %s", err, out.String())
		}
		var report struct {
			Schema string
			Status string
			Result recheck.Report
		}
		if err := json.Unmarshal(out.Bytes(), &report); err != nil || report.Schema != "agent-report/v1" || report.Status != "ok" || strings.Contains(out.String(), "offline-recheck-token") {
			t.Fatalf("invalid report %v: %s", err, out.String())
		}
		return report.Result.Items
	}
	if items := run("--plan"); len(items) != 2 || len(mgr.ListRuns()) != 0 {
		t.Fatalf("plan: %+v", items)
	}
	items := run()
	if len(items) != 2 || items[0].ClaimID != "build" || items[1].ClaimID != "release" {
		t.Fatalf("work: %+v", items)
	}
	g, err := vestigium.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		claim, _ := g.Get(item.ClaimID)
		st, ok := mgr.GetRun(item.RunID)
		if !ok || item.TaskID == "" || item.ResultHash == "" || st.Inputs["task"] != item.ClaimID || st.Nodes["verify"].Finalized == nil || claim.Revision != 2 || claim.EvidenceSHA256 != vestigium.DigestString(st.Nodes["verify"].Output) {
			t.Fatalf("missing or misbound receipt for %+v", item)
		}
	}
	if c, _ := g.Get("independent"); c.Revision != 1 || len(run()) != 0 || len(mgr.ListRuns()) != 2 {
		t.Fatal("unaffected or fresh work was dispatched")
	}
}

func TestRecheckWatch(t *testing.T) {
	now := time.Now().UTC()
	path, config := recheckGraph(t, now)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var dispatched []string
	execute := func(_ context.Context, id string, _ recheck.Binding) (recheck.Receipt, error) {
		dispatched = append(dispatched, id)
		return recheck.Receipt{RunID: "run-" + id, Digest: vestigium.DigestString(id)}, nil
	}
	passes := 0
	clock := func() time.Time {
		passes++
		if passes == 2 {
			reviseSource(t, path, now)
		}
		if passes == 30 {
			cancel()
		}
		return now
	}
	var reports bytes.Buffer
	err := runRecheck(ctx, []string{"--graph", path, "--bindings", config, "--watch", "--interval", "1ms"}, &reports, execute, clock)
	if !errors.Is(err, context.Canceled) || !slices.Equal(dispatched, []string{"build", "release"}) {
		t.Fatalf("dispatches %q, %v, %s", dispatched, err, reports.String())
	}
}

func TestRecheckRejectsBadConfigAndConcurrentRunner(t *testing.T) {
	now := time.Now().UTC()
	path, config := recheckGraph(t, now)
	reviseSource(t, path, now)
	execute := func(context.Context, string, recheck.Binding) (recheck.Receipt, error) {
		t.Fatal("unexpected pipeline")
		return recheck.Receipt{}, nil
	}
	run := func() error {
		return runRecheck(t.Context(), []string{"--graph", path, "--bindings", config}, io.Discard, execute, time.Now)
	}
	f, err := lockRecheck(path)
	if err != nil {
		t.Fatal(err)
	}
	if run() == nil {
		t.Error("accepted second runner")
	}
	f.Close()
	for _, bad := range []string{
		`{"bindings":{"build":{"pipeline_id":"a","node":"verify","ttl":"1h"},"build":{"pipeline_id":"b","node":"verify","ttl":"1h"}}}`,
		`{"bindings":{"build":{"pipeline_id":"a","PIPELINE_ID":"b","node":"verify","ttl":"1h"}}}`,
		`{"bindings":{"build":{"pipeline_id":"a","node":"verify ","ttl":"1h"}}}`,
		`{"bindings":{"build":{"pipeline_id":"a","node":"verify","ttl":"0s"}}}`,
		`{"bindings":{"build":{"pipeline_id":"a","node":"verify","ttl":"1h","cmd":"ignored"}}}`,
		`{"bindings":{"build":{"pipeline_id":"a","pipeline_path":"b","node":"verify","ttl":"1h"}}}`,
		`{"bindings":{"nonexistent":{"pipeline_id":"a","node":"verify","ttl":"1h"}}}`,
		`{"bindings":{"build":{"pipeline_id":"a","node":"verify","ttl":"1h"}}} {}`,
	} {
		recheckFile(t, config, bad)
		if run() == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}
