package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/recheck"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/vestigium"
)

const token = "offline-recheck-integration-token"

// Only the model is simulated; the HTTP API, run manager, Nexum ledger,
// command-line process, and Vestigium graph are real.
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

func TestRecheckThroughSidecar(t *testing.T) {
	root := repoRoot(t)
	work := t.TempDir()
	cli := filepath.Join(work, "dag-ctl")
	// A cold non-race CLI build cannot reuse the race detector's object cache.
	// Bound it separately so compilation cannot exhaust the sidecar deadline.
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	build := exec.CommandContext(buildCtx, "go", "build", "-o", cli, "./cmd/dag-ctl")
	build.Dir = root
	out, err := build.CombinedOutput()
	cancelBuild()
	if err != nil {
		t.Fatalf("build dag-ctl: %v\n%s", err, out)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	now := time.Now().UTC()
	graphPath, config := makeRecheckGraph(t, work, now)
	reviseSource(t, graphPath, now)
	runtimePath := filepath.Join(work, "runtime.json")
	dataDir := filepath.Join(work, "sidecar-data")
	if err := os.MkdirAll(dataDir, 0700); err != nil {
		t.Fatal(err)
	}
	mgr := startOfflineSidecar(t, runtimePath, dataDir)
	t.Setenv("NECTERE_RUNTIME_FILE", runtimePath)

	plan := parseReport(t, runCLI(t, ctx, cli, "recheck", "--graph", graphPath, "--bindings", config, "--plan"))
	if len(plan.Items) != 2 || plan.Items[0].ClaimID != "build" || plan.Items[1].ClaimID != "release" {
		t.Fatalf("plan report: %+v", plan.Items)
	}
	if got := mgr.ListRuns(); len(got) != 0 {
		t.Fatalf("plan dispatched runs: %d", len(got))
	}

	runOut := runCLI(t, ctx, cli, "recheck", "--graph", graphPath, "--bindings", config)
	if strings.Contains(string(runOut), token) {
		t.Fatal("CLI report leaked the sidecar token")
	}
	items := parseReport(t, runOut).Items
	if len(items) != 2 || items[0].ClaimID != "build" || items[1].ClaimID != "release" || items[0].Status != "refreshed" || items[1].Status != "refreshed" {
		t.Fatalf("work report: %+v", items)
	}
	runs := mgr.ListRuns()
	if len(runs) != 2 {
		t.Fatalf("sidecar runs = %d, want 2", len(runs))
	}
	g, err := vestigium.Load(graphPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range items {
		st, ok := mgr.GetRun(item.RunID)
		claim, claimOK := g.Get(item.ClaimID)
		if !ok || !claimOK || item.TaskID == "" || item.ResultHash == "" || st.Inputs["task"] != item.ClaimID || st.Nodes["verify"] == nil || st.Nodes["verify"].Finalized == nil || claim.Revision != 2 || claim.EvidenceSHA256 != vestigium.DigestString(st.Nodes["verify"].Output) {
			t.Fatalf("missing or misbound receipt for %+v (run=%+v claim=%+v)", item, st, claim)
		}
	}
	if c, _ := g.Get("independent"); c.Revision != 1 {
		t.Fatalf("unaffected claim revised: %+v", c)
	}
	if second := parseReport(t, runCLI(t, ctx, cli, "recheck", "--graph", graphPath, "--bindings", config)); len(second.Items) != 0 || len(mgr.ListRuns()) != 2 {
		t.Fatal("fresh work was dispatched")
	}
}

func startOfflineSidecar(t *testing.T, runtimePath, dataDir string) *engine.Manager {
	t.Helper()
	model := new(offlineRecheckModel)
	mgr, err := engine.NewManager(model, dataDir)
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetPollInterval(5 * time.Millisecond)
	t.Cleanup(mgr.WaitAll)
	svc := server.New(server.Config{Manager: mgr, LS: model, Token: token, DataDir: dataDir, PluginRoot: dataDir})
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ts := &httptest.Server{Listener: listener, Config: &http.Server{Handler: svc.Handler()}}
	ts.Start()
	t.Cleanup(ts.Close)
	rt := mcp.RuntimeInfo{Port: ts.Listener.Addr().(*net.TCPAddr).Port, Token: token, PID: os.Getpid()}
	raw, err := json.Marshal(rt)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(runtimePath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return mgr
}

func runCLI(t *testing.T, ctx context.Context, cli string, args ...string) []byte {
	t.Helper()
	cmd := exec.CommandContext(ctx, cli, args...)
	cmd.Env = os.Environ()
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("dag-ctl %v: %v\n%s", args, err, out)
	}
	return out
}

func parseReport(t *testing.T, raw []byte) recheck.Report {
	t.Helper()
	var report struct {
		Schema string         `json:"schema"`
		Status string         `json:"status"`
		Result recheck.Report `json:"result"`
	}
	if err := json.Unmarshal(raw, &report); err != nil || report.Schema != "agent-report/v1" || report.Status != "ok" || strings.Contains(string(raw), token) {
		t.Fatalf("invalid agent report (%v): %s", err, raw)
	}
	return report.Result
}

func makeRecheckGraph(t *testing.T, dir string, now time.Time) (string, string) {
	t.Helper()
	path := filepath.Join(dir, "claims.json")
	g := vestigium.New()
	for _, node := range []struct {
		id   string
		deps []string
	}{{"source", nil}, {"build", []string{"source"}}, {"release", []string{"build"}}, {"independent", nil}} {
		_, err := g.Add(vestigium.ClaimInput{ID: node.id, Author: "test", Dependencies: node.deps, Confidence: 1, Expiry: now.Add(time.Hour), EvidenceSHA256: vestigium.DigestString(node.id)}, now.Add(-time.Hour))
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := vestigium.Save(path, g); err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(dir, "bindings.json")
	writeFixture(t, config, `{"bindings":{
 "build":{"pipeline_path":"check.yaml","inputs":{"task":"build"},"node":"verify","ttl":"4h"},
 "release":{"pipeline_path":"check.yaml","inputs":{"task":"release"},"node":"verify","ttl":"8h"},
 "independent":{"pipeline_path":"check.yaml","inputs":{"task":"independent"},"node":"verify","ttl":"12h"}
 }}`)
	writeFixture(t, filepath.Join(dir, "check.yaml"), `name: verify-claim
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

func writeFixture(t *testing.T, path, text string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
}

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(wd, "_")
	root, err := filepath.Abs(filepath.Join(filepath.Dir(file), "../../.."))
	if err != nil {
		t.Fatal(err)
	}
	return root
}
