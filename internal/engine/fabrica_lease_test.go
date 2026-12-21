package engine

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/fabricaadmit"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/schema"
)

func fabricaWorkerFixture(t *testing.T, withGPU bool) (*Manager, *fabricaadmit.Admitter, []string, string) {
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
	machine := fabrica.Machine{
		ID:        "host-1",
		CPUMilli:  4000,
		MemoryMiB: 4096,
		Cost:      fabrica.CostModel{BasePerSec: 1},
	}
	if withGPU {
		spec.Accelerators = []leaseworker.AcceleratorSpec{{Model: "nvidia-l4", Count: 1}}
		machine.Accelerators = []fabrica.Accelerator{{Model: "nvidia-l4", Count: 1, VRAMMiB: 24576}}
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
	statePath := filepath.Join(stateDir, "state.json")
	inv := fabrica.Inventory{TotalBudget: 1000, Machines: []fabrica.Machine{machine}}
	admitter, err := fabricaadmit.Open(statePath, inv)
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewManager(nil, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m.SetPollInterval(5 * time.Millisecond)
	m.SetFabricaAdmitter(admitter)
	return m, admitter, []string{(&url.URL{Scheme: "file", Path: workspace}).String()}, stateDir
}

func TestLeaseWorkerFabricaContentionAndRelease(t *testing.T) {
	m, admitter, ws, _ := fabricaWorkerFixture(t, true)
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
	snap, err := admitter.Snapshot()
	if err != nil || snap.ActiveReservations != 0 || snap.FreeAccelerators != 1 {
		t.Fatalf("expected capacity restored after run, got %+v err=%v", snap, err)
	}
}

func TestLeaseWorkerFabricaRejectsOverlappingStateDir(t *testing.T) {
	m, _, ws, _ := fabricaWorkerFixture(t, false)
	spec, _, err := leaseworker.Resolve("gpu", ws)
	if err != nil {
		t.Fatal(err)
	}
	nestedState := filepath.Join(spec.Workspace, "fabrica", "state.json")
	badAdmitter, err := fabricaadmit.Open(nestedState, fabrica.Inventory{Machines: []fabrica.Machine{{ID: "h", CPUMilli: 1000}}})
	if err != nil {
		t.Fatal(err)
	}
	m.SetFabricaAdmitter(badAdmitter)
	if _, _, err := m.resolveWorker("gpu", ws); err == nil {
		t.Fatal("allowed worker workspace containing fabrica state directory")
	}
}
