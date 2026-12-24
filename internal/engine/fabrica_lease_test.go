package engine

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

func openEngineCommonsPool(t *testing.T, stateDir string, withGPU bool) (*commons.Service, contract.Clock) {
	t.Helper()
	clk, err := supervisor.NewExplicitBootClock("boot-engine-test", time.Now().UTC().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	vec := contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096}
	var devMap map[string][]int64
	if withGPU {
		vec.Accelerators = []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576}}
		devMap = map[string][]int64{"nvidia-l4": {0}}
	}
	svc, err := commons.Open(context.Background(), commons.Config{
		DBPath:               filepath.Join(stateDir, "commons.sqlite"),
		PoolID:               "pool-engine-test",
		PoolIncarnation:      "inc-engine-1",
		OperatorCaps:         vec,
		ParentLimits:         vec,
		AcceleratorDeviceMap: devMap,
		EnforcementMode:      contract.EnforcementTestDouble,
		HostOS:               runtime.GOOS,
		Clock:                clk,
		TotalBudget:          1000,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return svc, clk
}

func fabricaWorkerFixture(t *testing.T, withGPU bool) (*Manager, *commons.Service, []string, string) {
	t.Helper()
	workspace, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spec := leaseworker.Spec{
		Workspace:      workspace,
		Command:        []string{"/bin/echo", "ok"},
		CPUPercent:     200,
		MemoryBytes:    1 << 30,
		TimeoutSeconds: 30,
	}
	if withGPU {
		spec.Accelerators = []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}}
	}
	raw, err := json.Marshal(map[string]leaseworker.Spec{"gpu": spec})
	if err != nil {
		t.Fatal(err)
	}
	profilesFile := filepath.Join(t.TempDir(), "profiles.json")
	if err := os.WriteFile(profilesFile, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(leaseworker.ProfilesEnv, profilesFile)

	stateDir := t.TempDir()
	svc, clk := openEngineCommonsPool(t, stateDir, withGPU)
	m, err := NewManager(nil, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m.SetPollInterval(5 * time.Millisecond)
	m.SetPoolOwner(svc)
	m.SetPoolClock(clk)
	m.SetPoolStateDirs(stateDir)
	return m, svc, []string{(&url.URL{Scheme: "file", Path: workspace}).String()}, stateDir
}

func TestLeaseWorkerFabricaContentionAndRelease(t *testing.T) {
	m, svc, ws, _ := fabricaWorkerFixture(t, true)
	plan, err := schema.ParseAndValidate([]byte(`name: gpu-race
nodes:
  - {id: first, lease_worker: gpu}
  - {id: second, lease_worker: gpu}
`), "")
	if err != nil {
		t.Fatal(err)
	}

	entered := make(chan leaseworker.RuntimeGrant, 2)
	releaseFirst := make(chan struct{})
	m.runWorkerWithGrant = func(_ context.Context, _ leaseworker.Spec, _ string, _ time.Time, grant leaseworker.RuntimeGrant) (string, error) {
		entered <- grant
		<-releaseFirst
		return "done", nil
	}

	st, err := m.StartRun(t.Context(), plan, nil, ws)
	if err != nil {
		t.Fatal(err)
	}
	grant := <-entered
	if grant.Unit == "" || !slices.Equal(grant.VisibleDevices, []int64{0}) {
		t.Fatalf("unexpected runtime grant: %+v", grant)
	}
	// Give the contending sibling node time to attempt admission and fail cleanly.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		cur, _ := m.GetRun(st.RunID)
		if cur.Nodes["first"].Status == NodeStatusFailed || cur.Nodes["second"].Status == NodeStatusFailed {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(releaseFirst)
	m.WaitAll()

	cur, _ := m.GetRun(st.RunID)
	var completed, failed *NodeRunState
	for _, id := range []string{"first", "second"} {
		ns := cur.Nodes[id]
		if ns.Status == NodeStatusCompleted {
			completed = ns
		} else if ns.Status == NodeStatusFailed {
			failed = ns
		}
	}
	if completed == nil || failed == nil {
		t.Fatalf("expected one completed and one failed node, got first=%+v second=%+v", cur.Nodes["first"], cur.Nodes["second"])
	}
	if completed.FabricaReservationID == "" || completed.FabricaTranscriptDigest == "" {
		t.Fatalf("missing fabrica receipt metadata on completed node: %+v", completed)
	}
	if !strings.Contains(failed.Error, "fabrica reserve") {
		t.Fatalf("expected fabrica reserve denial on contender, got %q", failed.Error)
	}
	snap, err := svc.FabricaSnapshot(t.Context())
	if err != nil || snap.ActiveReservations != 0 || snap.FreeAccelerators != 1 {
		t.Fatalf("expected capacity restored after run, got %+v err=%v", snap, err)
	}
	poolSt, err := svc.Status(t.Context())
	if err != nil || poolSt.HeldCount != 0 || poolSt.RunningCount != 0 || poolSt.QueuedCount != 0 {
		t.Fatalf("expected clean PoolOwner status after release, got %+v err=%v", poolSt, err)
	}
}

func TestLeaseWorkerFabricaRejectsOverlappingStateDir(t *testing.T) {
	m, _, ws, _ := fabricaWorkerFixture(t, false)
	spec, _, err := leaseworker.Resolve("gpu", ws)
	if err != nil {
		t.Fatal(err)
	}
	nestedStateDir := filepath.Join(spec.Workspace, "turnloop")
	nestedSvc, nestedClk := openEngineCommonsPool(t, nestedStateDir, false)
	m.SetPoolOwner(nestedSvc)
	m.SetPoolClock(nestedClk)
	m.SetPoolStateDirs(nestedStateDir)
	if _, _, err := m.resolveWorker("gpu", ws); err == nil {
		t.Fatal("allowed worker workspace containing pool state directory")
	}
}
