//go:build linux || darwin

package engine

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
	"github.com/WillBeebe/nexum/v3/nex"
)

// By default tests run the in-process speculum/conspectus observer with real
// Ed25519 signatures. observerDouble is retained for testing the deprecated
// NECTERE_CONSPECTUS_BIN subprocess fallback and phase failure injection.
const observerDouble = `#!/bin/sh
set -eu
case "$1" in
observe)
  IFS= read -r binding
  printf '%s\n' "$binding" >"$5"
  printf '{"event":"activate","signer":"%064d","head":"%064d","sequence":1}\n' 1 2
  IFS= read -r request
  case "$request" in
    '{"event":"complete"}') event=complete ;;
    '{"event":"failed"}') event=failed ;;
    '{"event":"cancelled"}') event=cancelled ;;
    *) exit 1 ;;
  esac
  printf '{"event":"%s","signer":"%064d","head":"%064d","sequence":2}\n' "$event" 1 3 >>"$5"
  /usr/bin/tail -1 "$5"
  ;;
verify)
  /usr/bin/tail -1 "$3"
  ;;
*) exit 1 ;;
esac
`

func conspectusFixture(t *testing.T) (*Manager, []string, leaseworker.Spec) {
	t.Helper()
	m, ws := workerFixture(t)
	spec, root, err := leaseworker.Resolve("probe", ws)
	if err != nil {
		t.Fatal(err)
	}
	spec.WorkspaceScopes = &[]leaseworker.WorkspaceScope{{Kind: "file", Path: filepath.Join(root, "result"), Access: "read_write"}}
	raw, err := json.Marshal(map[string]leaseworker.Spec{"probe": spec})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv(leaseworker.ProfilesEnv), raw, 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"result", "ungranted-file"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte("before-marker"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	private, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(private, 0700); err != nil {
		t.Fatal(err)
	}
	bin, key := os.Getenv("NECTERE_TEST_CONSPECTUS_BIN"), filepath.Join(private, "key")
	t.Setenv(conspectusBinEnv, "")
	if bin == "" {
		if err := os.Unsetenv(conspectusBinEnv); err != nil {
			t.Fatal(err)
		}
		_, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(key, priv.Seed(), 0600); err != nil {
			t.Fatal(err)
		}
	} else {
		if err := exec.CommandContext(t.Context(), bin, "keygen", "--key", key).Run(); err != nil {
			t.Fatal(err)
		}
		t.Setenv(conspectusBinEnv, bin)
	}
	t.Setenv(conspectusKeyEnv, key)
	return m, ws, spec
}

func startObservedRun(t *testing.T, m *Manager, ws []string) string {
	t.Helper()
	plan, err := schema.ParseAndValidate([]byte("name: observed\nnodes:\n  - {id: edit, lease_worker: probe, max_retries: 1}\n"), "")
	if err != nil {
		t.Fatal(err)
	}
	st, err := m.StartRun(t.Context(), plan, nil, ws)
	if err != nil {
		t.Fatal(err)
	}
	return st.RunID
}

func observerPoolOwner(t *testing.T, available bool, clk contract.Clock) *commons.Service {
	t.Helper()
	cpu := int64(2000)
	if !available {
		cpu = 100
	}
	dir := t.TempDir()
	svc, err := commons.Open(context.Background(), commons.Config{
		DBPath:          filepath.Join(dir, "commons.sqlite"),
		PoolID:          "pool-conspectus",
		PoolIncarnation: "inc-conspectus-1",
		OperatorCaps:    contract.ResourceVector{CPUMilli: cpu, MemoryMiB: 2048},
		ParentLimits:    contract.ResourceVector{CPUMilli: cpu, MemoryMiB: 2048},
		EnforcementMode: contract.EnforcementTestDouble,
		Clock:           clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return svc
}

func TestConspectusRejectedRetryClearsPriorReservation(t *testing.T) {
	m, ws, _ := conspectusFixture(t)
	clk, err := supervisor.NewExplicitBootClock("boot-conspectus-1", time.Now().UTC().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	m.SetPoolClock(clk)
	m.SetPoolOwner(observerPoolOwner(t, true, clk))
	unavailable := observerPoolOwner(t, false, clk)
	calls := 0
	m.runWorker = func(_ context.Context, _ leaseworker.Spec, _ string, _ time.Time) (string, error) {
		calls++
		// The next admission fails closed on insufficient pool capacity.
		m.SetPoolOwner(unavailable)
		return "", errors.New("retry this worker")
	}
	id := startObservedRun(t, m, ws)
	m.WaitAll()
	st, _ := m.GetRun(id)
	ns := st.Nodes["edit"]
	if calls != 1 || ns.Attempts != 2 || !strings.Contains(ns.Error, "fabrica reserve") || len(ns.Conspectus) != 1 {
		t.Fatalf("calls=%d attempts=%d error=%q observations=%d", calls, ns.Attempts, ns.Error, len(ns.Conspectus))
	}
	if ns.FabricaReservationID != "" || ns.FabricaTranscriptDigest != "" || ns.NexumProtocolID == ns.Conspectus[0].Protocol {
		t.Fatal("new claim retained the rejected worker's reservation or protocol")
	}
}

func TestConspectusLeaseWorkerRetryAndResume(t *testing.T) {
	m, ws, spec := conspectusFixture(t)
	clk, err := supervisor.NewExplicitBootClock("boot-conspectus-2", time.Now().UTC().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	m.SetPoolClock(clk)
	m.SetPoolOwner(observerPoolOwner(t, true, clk))
	calls := 0
	m.runWorker = func(_ context.Context, _ leaseworker.Spec, root string, _ time.Time) (string, error) {
		calls++
		if calls == 1 {
			return "discard", errors.New("rejected first attempt")
		}
		return "accepted", os.WriteFile(filepath.Join(root, "result"), []byte("after-marker"), 0600)
	}
	id := startObservedRun(t, m, ws)
	m.WaitAll()
	st, _ := m.GetRun(id)
	ns := st.Nodes["edit"]
	if st.Status != RunStatusCompleted || calls != 2 || len(ns.Conspectus) != 2 || ns.Conspectus[0].Event != "failed" || ns.Conspectus[1].Event != "complete" || ns.Conspectus[0].Session == ns.Conspectus[1].Session || ns.Output != "accepted" {
		t.Fatalf("status %s calls %d records %+v error %q", st.Status, calls, ns.Conspectus, ns.Error)
	}
	last := ns.Conspectus[1]
	if ns.Assessment != last.assessment() || ns.NexumProtocolID != last.Protocol {
		t.Fatal("missing handoff pins")
	}
	if err := nexumledger.VerifyWorkerHandoff(*ns.Finalized, ns.WorkerGrantDigest, ns.Output); err != nil {
		t.Fatal(err)
	}
	mutated := last
	mutated.Head = strings.Repeat("0", 64)
	for _, records := range [][]ConspectusRecord{nil, {mutated}, {ns.Conspectus[0]}} {
		if err := m.verifyObservedWorker(t.Context(), spec, ns.Finalized, records); err == nil {
			t.Fatal("substituted pins accepted")
		}
	}
	// Verify Terminal.ReasonHash tampering and retired V2 handoff JSON both fail closed.
	var decodedV3 nex.TaskHandoffV3
	if err := json.Unmarshal(ns.Finalized.HandoffJSON, &decodedV3); err != nil {
		t.Fatal(err)
	}
	decodedV3.Terminal.ReasonHash = nex.Hash("tampered-reason")
	tamperedReasonJSON, err := json.Marshal(decodedV3)
	if err != nil {
		t.Fatal(err)
	}
	tamperedNode := *ns.Finalized
	tamperedNode.HandoffJSON = tamperedReasonJSON
	if err := m.verifyObservedWorker(t.Context(), spec, &tamperedNode, []ConspectusRecord{last}); err == nil {
		t.Fatal("tampered Terminal.ReasonHash accepted")
	}
	v2Node := *ns.Finalized
	v2Node.HandoffJSON = []byte(`{"Task":{},"Protocol":{},"Result":{}}`)
	if err := m.verifyObservedWorker(t.Context(), spec, &v2Node, []ConspectusRecord{last}); err == nil {
		t.Fatal("retired V2 handoff JSON accepted")
	}
	log := filepath.Join(m.dataDir, "conspectus", last.Session+".jsonl")
	raw, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	var first struct {
		Record struct {
			Binding observationRequest `json:"binding"`
		} `json:"record"`
	}
	line, _, _ := strings.Cut(string(raw), "\n")
	if err := json.Unmarshal([]byte(line), &first); err != nil {
		t.Fatal(err)
	}
	b := first.Record.Binding
	lease := ns.Finalized.Result.Lease
	if b.Agent != lease.WorkerID || b.Generation != lease.Generation || b.Protocol != lease.ProtocolID || b.Task != lease.TaskID ||
		b.Grant != spec.Digest(spec.Workspace) || b.Session != last.Session || b.Run != id || b.Node != "edit" ||
		len(b.Scopes) != 1 || b.Scopes[0].Path != "result" || b.Reservation == "" || b.Reservation != ns.FabricaReservationID || b.Fence == 0 {
		t.Fatalf("unexpected grant binding %+v", b)
	}
	for _, private := range []string{"before-marker", "after-marker", "ungranted-file", spec.Workspace, os.Getenv(conspectusKeyEnv)} {
		if strings.Contains(string(raw), private) {
			t.Fatal("private content in observation")
		}
	}
	reloaded, err := NewManager(nil, m.dataDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reloaded.ResumeRun(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	reloaded.WaitAll()
	resumed, _ := reloaded.GetRun(id)
	if resumed.Status != RunStatusCompleted || resumed.Nodes["edit"].WorkerReceipt == nil {
		t.Fatalf("resume failed %s", resumed.Error)
	}
	if err := os.WriteFile(log, []byte("truncated\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := reloaded.ResumeRun(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	reloaded.WaitAll()
	broken, _ := reloaded.GetRun(id)
	if broken.Status != RunStatusFailed || !strings.Contains(broken.Error, "Conspectus") {
		t.Fatalf("tampered resume %s %s", broken.Status, broken.Error)
	}
}

func TestConspectusCancelClosesEvidence(t *testing.T) {
	m, ws, _ := conspectusFixture(t)
	entered := make(chan struct{})
	m.runWorker = func(ctx context.Context, _ leaseworker.Spec, _ string, _ time.Time) (string, error) {
		close(entered)
		<-ctx.Done()
		return "discard", ctx.Err()
	}
	id := startObservedRun(t, m, ws)
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("worker never started")
	}
	if err := m.CancelRun(id); err != nil {
		t.Fatal(err)
	}
	m.WaitAll()
	st, _ := m.GetRun(id)
	ns := st.Nodes["edit"]
	if st.Status != RunStatusCancelled || ns.Outcome != schema.OutcomeRejected || ns.Output != "" || len(ns.Conspectus) != 1 || ns.Conspectus[0].Event != "cancelled" || !strings.HasPrefix(ns.Assessment, ns.Conspectus[0].assessment()) {
		t.Fatalf("cancel status %s observations %+v err %s", st.Status, ns.Conspectus, ns.Error)
	}
}

func TestConspectusFailClosed(t *testing.T) {
	for _, phase := range []string{"activate", "finish", "verify"} {
		t.Run(phase, func(t *testing.T) {
			m, ws, _ := conspectusFixture(t)
			bin := filepath.Join(t.TempDir(), "bad-observer")
			script := observerDouble
			switch phase {
			case "activate":
				script = "#!/bin/sh\nexit 1\n"
			case "finish":
				script = strings.Replace(script, "IFS= read -r request", "IFS= read -r request; exit 1", 1)
			case "verify":
				script = strings.Replace(script, "verify)", "verify) exit 1;", 1)
			}
			if err := os.WriteFile(bin, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			t.Setenv(conspectusBinEnv, bin)
			calls := 0
			m.runWorker = func(context.Context, leaseworker.Spec, string, time.Time) (string, error) {
				calls++
				return "discard", nil
			}
			id := startObservedRun(t, m, ws)
			m.WaitAll()
			st, _ := m.GetRun(id)
			ns := st.Nodes["edit"]
			if st.Status != RunStatusFailed || ns.Output != "" || ns.Outcome != schema.OutcomeRejected || ns.Attempts != 1 || (phase == "activate") != (calls == 0) || !strings.Contains(ns.Error, "Conspectus") {
				t.Fatalf("%s: status %s worker calls %d outcome %s error %s", phase, st.Status, calls, ns.Outcome, ns.Error)
			}
		})
	}
}

func TestConspectusDeprecatedBinFallback(t *testing.T) {
	m, ws, spec := conspectusFixture(t)
	bin := filepath.Join(t.TempDir(), "test-observer")
	if err := os.WriteFile(bin, []byte(observerDouble), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv(conspectusBinEnv, bin)
	cfg, err := m.observerConfig(spec)
	if err != nil || cfg == nil || cfg.bin == "" {
		t.Fatalf("expected deprecated external bin config, got cfg=%+v err=%v", cfg, err)
	}
	m.runWorker = func(_ context.Context, _ leaseworker.Spec, root string, _ time.Time) (string, error) {
		return "accepted-via-bin", os.WriteFile(filepath.Join(root, "result"), []byte("after-marker"), 0600)
	}
	id := startObservedRun(t, m, ws)
	m.WaitAll()
	st, _ := m.GetRun(id)
	ns := st.Nodes["edit"]
	if st.Status != RunStatusCompleted || len(ns.Conspectus) != 1 || ns.Conspectus[0].Event != "complete" || ns.Output != "accepted-via-bin" {
		t.Fatalf("deprecated bin fallback failed: status=%s records=%+v err=%q", st.Status, ns.Conspectus, ns.Error)
	}
}

func TestConspectusInProcessFailClosed(t *testing.T) {
	m, ws, _ := conspectusFixture(t)
	// Replace key with invalid length (not 32-byte Ed25519 seed); must fail before running worker.
	if err := os.WriteFile(os.Getenv(conspectusKeyEnv), []byte("short-key"), 0600); err != nil {
		t.Fatal(err)
	}
	calls := 0
	m.runWorker = func(context.Context, leaseworker.Spec, string, time.Time) (string, error) {
		calls++
		return "discard", nil
	}
	id := startObservedRun(t, m, ws)
	m.WaitAll()
	st, _ := m.GetRun(id)
	ns := st.Nodes["edit"]
	if st.Status != RunStatusFailed || calls != 0 || ns.Output != "" || ns.Outcome != schema.OutcomeRejected || !strings.Contains(ns.Error, "Conspectus") {
		t.Fatalf("in-process bad key should fail closed: status=%s calls=%d outcome=%s err=%q", st.Status, calls, ns.Outcome, ns.Error)
	}
}

func TestConspectusConfigAndOverlap(t *testing.T) {
	m, _, spec := conspectusFixture(t)
	if cfg, err := m.observerConfig(spec); err != nil || cfg == nil || cfg.bin != "" {
		t.Fatalf("expected in-process config by default, got cfg=%+v err=%v", cfg, err)
	}
	if _, err := m.observerConfig(leaseworker.Spec{Workspace: spec.Workspace}); err == nil {
		t.Fatal("accepted legacy workspace")
	}
	t.Setenv(conspectusKeyEnv, filepath.Join(spec.Workspace, "result"))
	if _, err := m.observerConfig(spec); err == nil {
		t.Fatal("accepted key inside workspace")
	}
	t.Setenv(conspectusBinEnv, "relative")
	if _, err := m.observerConfig(spec); err == nil {
		t.Fatal("accepted non-absolute executable")
	}
	release, err := m.holdObservedWorkspace("/project/src")
	if err != nil {
		t.Fatal(err)
	}
	for _, root := range []string{"/project/src", "/project", "/project/src/test"} {
		if _, err := m.holdObservedWorkspace(root); err == nil {
			t.Fatalf("concurrent root %s", root)
		}
	}
	release()
	unlock, err := m.holdObservedWorkspace("/project")
	if err != nil {
		t.Fatal(err)
	}
	unlock()
}
