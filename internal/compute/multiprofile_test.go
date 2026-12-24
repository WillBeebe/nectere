package compute

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
	"golang.org/x/sys/unix"
)

type mpTestEnv struct {
	dbPath     string
	pub        ed25519.PublicKey
	priv       ed25519.PrivateKey
	builder    *nex.Identity
	providerKP pactum.Keypair
	ownerKP    pactum.Keypair
	pins       map[string]string
	clock      *recoveryClock
	machine    fabrica.Machine
}

func newMPTestEnv(t *testing.T, machine fabrica.Machine) *mpTestEnv {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	builder, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("nex.NewIdentity: %v", err)
	}
	var provSeed, ownerSeed [ed25519.SeedSize]byte
	provSeed[0] = 0x51
	ownerSeed[0] = 0x52
	providerKP, err := pactum.KeypairFromSeed("provider-mp", provSeed)
	if err != nil {
		t.Fatalf("provider KeypairFromSeed: %v", err)
	}
	ownerKP, err := pactum.KeypairFromSeed("owner-mp", ownerSeed)
	if err != nil {
		t.Fatalf("owner KeypairFromSeed: %v", err)
	}
	if machine.ID == "" {
		machine.ID = "provider-mp"
	}
	if machine.Labels == nil {
		machine.Labels = map[string]string{"isolation": Cooperative, "arch": "amd64"}
	}
	return &mpTestEnv{
		dbPath:     filepath.Join(t.TempDir(), "compute-mp.db"),
		pub:        pub,
		priv:       priv,
		builder:    &builder,
		providerKP: providerKP,
		ownerKP:    ownerKP,
		pins: map[string]string{
			providerKP.PartyID: providerKP.PublicKey,
			ownerKP.PartyID:    ownerKP.PublicKey,
		},
		clock:   newRecoveryClock(time.Now().UTC().Truncate(time.Second)),
		machine: machine,
	}
}

func (e *mpTestEnv) openLedger(t *testing.T) *Ledger {
	t.Helper()
	l, err := OpenLedger(LedgerConfig{
		Path:    e.dbPath,
		Machine: e.machine,
		Key:     e.priv,
		Now:     e.clock.Now,
	})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	return l
}

func (e *mpTestEnv) requestForProfile(t *testing.T, prof Profile, reqID, taskLabel string, gen uint64, durSec int64) Request {
	t.Helper()
	taskSum := sha256.Sum256([]byte(taskLabel))
	accels := make([]fabrica.AcceleratorRequirement, len(prof.Spec.Accelerators))
	for i, a := range prof.Spec.Accelerators {
		accels[i] = fabrica.AcceleratorRequirement{
			Model:      a.Model,
			Count:      a.Count,
			MinVRAMMiB: a.MinVRAMMiB,
		}
	}
	j := Job{
		Request: fabrica.ReserveRequest{
			RequestID:       reqID,
			Owner:           e.ownerKP.PartyID,
			AllowedMachines: []string{e.machine.ID},
			CPUMilli:        int64(prof.Spec.CPUPercent) * 10,
			MemoryMiB:       prof.Spec.MemoryBytes >> 20,
			Accelerators:    accels,
			DurationSeconds: durSec,
			MaxBudget:       prof.MaxCharge,
		},
		TaskID:        hex.EncodeToString(taskSum[:]),
		Generation:    gen,
		Provider:      e.machine.ID,
		Profile:       prof.Name,
		Isolation:     prof.Isolation,
		ProfileDigest: prof.Spec.Digest(prof.Spec.Workspace),
		Outputs:       slices.Clone(prof.Outputs),
		MaxCharge:     prof.MaxCharge,
		Deadline:      e.clock.Now().Add(2 * time.Minute),
	}
	aOwner, err := Approve(j, e.ownerKP)
	if err != nil {
		t.Fatalf("Approve(owner): %v", err)
	}
	aProv, err := Approve(j, e.providerKP)
	if err != nil {
		t.Fatalf("Approve(provider): %v", err)
	}
	agr, err := Bind(j, []pactum.Approval{aOwner, aProv}, e.pins)
	if err != nil {
		t.Fatalf("Bind(%s): %v", reqID, err)
	}
	return Request{
		Job:        j,
		Agreement:  agr,
		ProtocolID: "compute/multiprofile/v1",
	}
}

func makeTestProfile(t *testing.T, name string, cpuPercent int, memMiB int64, outputs []string, accels []leaseworker.AcceleratorSpec) Profile {
	t.Helper()
	ws := t.TempDir()
	spec := leaseworker.Spec{
		Workspace:      ws,
		Command:        []string{"/bin/true"},
		WriteDirs:      []string{"out", "work/sub"},
		MemoryBytes:    memMiB << 20,
		CPUPercent:     cpuPercent,
		TimeoutSeconds: 120,
		Accelerators:   accels,
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("spec.Validate(%s): %v", name, err)
	}
	return Profile{
		Name:      name,
		Isolation: Cooperative,
		Outputs:   outputs,
		Spec:      spec,
		MaxCharge: 500,
	}
}

type slotMockRunner struct {
	spec      leaseworker.Spec
	pub       ed25519.PublicKey
	startedCh chan string
	releaseCh chan struct{}
	stopErr   error
	onStop    func(string)

	mu      sync.Mutex
	stopped []string
}

func (r *slotMockRunner) Run(ctx context.Context, d Decision) ([]byte, error) {
	// Verify validateDecisionContext accepts template workspace context while running in job workspace.
	if _, err := validateDecisionContext(ctx, d, r.spec, r.specIsolation(), time.Now().UTC()); err != nil {
		return nil, err
	}
	if err := VerifyDecision(d, r.pub); err != nil {
		return nil, err
	}
	// Write expected outputs inside the per-job workspace.
	for _, outRel := range d.Request.Job.Outputs {
		target := filepath.Join(r.spec.Workspace, filepath.FromSlash(outRel))
		if err := os.MkdirAll(filepath.Dir(target), 0700); err != nil {
			return nil, err
		}
		content := fmt.Sprintf("req=%s unit=%s ws=%s\n", d.Request.Job.Request.RequestID, d.Unit, r.spec.Workspace)
		if err := os.WriteFile(target, []byte(content), 0600); err != nil {
			return nil, err
		}
	}
	if r.startedCh != nil {
		r.startedCh <- d.Request.Job.Request.RequestID
	}
	if r.releaseCh != nil {
		select {
		case <-r.releaseCh:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return []byte("ok"), nil
}

func (r *slotMockRunner) Stop(_ context.Context, unit string) error {
	r.mu.Lock()
	r.stopped = append(r.stopped, unit)
	r.mu.Unlock()
	if r.onStop != nil {
		r.onStop(unit)
	}
	return r.stopErr
}

func (r *slotMockRunner) specIsolation() string {
	return Cooperative
}

func TestProfileQuoteJSONOmitempty(t *testing.T) {
	ts := time.Date(2026, 12, 15, 3, 0, 0, 0, time.UTC)
	legacy := Quote{
		Provider:   "node-a",
		FreeCPU:    1000,
		FreeMemory: 1024,
		Expires:    ts,
		Isolation:  Cooperative,
	}
	raw, err := json.Marshal(legacy)
	if err != nil {
		t.Fatalf("Marshal legacy Quote: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("Unmarshal map: %v", err)
	}
	for _, field := range []string{"profiles", "free_slots", "total_slots"} {
		if _, exists := m[field]; exists {
			t.Fatalf("legacy Quote JSON unexpectedly contains %q: %s", field, raw)
		}
	}

	full := Quote{
		Provider:   "node-a",
		FreeCPU:    1500,
		FreeMemory: 3072,
		Expires:    ts,
		Isolation:  Isolated,
		FreeSlots:  2,
		TotalSlots: 4,
		Profiles: []ProfileQuote{
			{
				Name:           "cpu-small",
				Isolation:      Isolated,
				CPUMilli:       500,
				MemoryMiB:      512,
				TimeoutSeconds: 60,
				MaxCharge:      250,
				Outputs:        []string{"out/result.json"},
			},
		},
	}
	fullRaw, err := json.Marshal(full)
	if err != nil {
		t.Fatalf("Marshal full Quote: %v", err)
	}
	var roundTrip Quote
	if err := json.Unmarshal(fullRaw, &roundTrip); err != nil {
		t.Fatalf("Unmarshal full Quote: %v", err)
	}
	if roundTrip.FreeSlots != 2 || roundTrip.TotalSlots != 4 || len(roundTrip.Profiles) != 1 {
		t.Fatalf("round-trip mismatch: %+v", roundTrip)
	}
	if roundTrip.Profiles[0].Name != "cpu-small" || roundTrip.Profiles[0].CPUMilli != 500 || roundTrip.Profiles[0].MemoryMiB != 512 || !slices.Equal(roundTrip.Profiles[0].Outputs, []string{"out/result.json"}) {
		t.Fatalf("ProfileQuote round-trip mismatch: %+v", roundTrip.Profiles[0])
	}
}

func TestAcceleratorMatchingPermitsAndValidateDecision(t *testing.T) {
	prof := makeTestProfile(t, "accel-dual", 50, 512, []string{"out/res.txt"}, []leaseworker.AcceleratorSpec{
		{Model: "gpu-a", Count: 1, MinVRAMMiB: 16000},
		{Model: "gpu-b", Count: 2, MinVRAMMiB: 8000},
	})
	baseJob := Job{
		Request: fabrica.ReserveRequest{
			RequestID:       "req-accel",
			Owner:           "owner-1",
			CPUMilli:        500,
			MemoryMiB:       512,
			DurationSeconds: 30,
			Accelerators: []fabrica.AcceleratorRequirement{
				{Model: "gpu-b", Count: 2, MinVRAMMiB: 8000},
				{Model: "gpu-a", Count: 1, MinVRAMMiB: 16000},
			},
		},
		Profile:       prof.Name,
		ProfileDigest: prof.Spec.Digest(prof.Spec.Workspace),
		Isolation:     prof.Isolation,
		Outputs:       slices.Clone(prof.Outputs),
		MaxCharge:     prof.MaxCharge,
		Deadline:      time.Now().UTC().Add(time.Minute),
	}
	if err := prof.Permits(baseJob); err != nil {
		t.Fatalf("Permits rejected order-independent accelerator match: %v", err)
	}
	d := Decision{
		State:   Running,
		Fence:   1,
		Unit:    "nectere-lease-0123456789abcdef0123456789abcdef.service",
		Expires: time.Now().UTC().Add(time.Minute),
		Request: Request{Job: baseJob},
	}
	if _, err := validateDecisionContext(context.Background(), d, prof.Spec, Cooperative, time.Now().UTC()); err != nil {
		t.Fatalf("validateDecisionContext rejected matching accelerators: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*Job)
	}{
		{
			name: "missing accelerator",
			mutate: func(j *Job) {
				j.Request.Accelerators = j.Request.Accelerators[:1]
			},
		},
		{
			name: "wrong model",
			mutate: func(j *Job) {
				j.Request.Accelerators[0].Model = "gpu-wrong"
			},
		},
		{
			name: "wrong count",
			mutate: func(j *Job) {
				j.Request.Accelerators[0].Count = 3
			},
		},
		{
			name: "zero count",
			mutate: func(j *Job) {
				j.Request.Accelerators[0].Count = 0
			},
		},
		{
			name: "negative count",
			mutate: func(j *Job) {
				j.Request.Accelerators[0].Count = -1
			},
		},
		{
			name: "wrong vram",
			mutate: func(j *Job) {
				j.Request.Accelerators[0].MinVRAMMiB = 99999
			},
		},
		{
			name: "negative vram",
			mutate: func(j *Job) {
				j.Request.Accelerators[0].MinVRAMMiB = -5
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			j := baseJob
			j.Request.Accelerators = slices.Clone(baseJob.Request.Accelerators)
			tc.mutate(&j)
			if err := prof.Permits(j); err == nil {
				t.Fatalf("Permits unexpectedly accepted %s", tc.name)
			}
			badD := d
			badD.Request.Job = j
			if _, err := validateDecisionContext(context.Background(), badD, prof.Spec, Cooperative, time.Now().UTC()); err == nil {
				t.Fatalf("validateDecisionContext unexpectedly accepted %s", tc.name)
			}
		})
	}

	// Empty spec accelerators must still reject non-empty request accelerators.
	noAccelProf := makeTestProfile(t, "cpu-only", 50, 512, []string{"out/res.txt"}, nil)
	badCPUJob := Job{
		Request: fabrica.ReserveRequest{
			CPUMilli:        500,
			MemoryMiB:       512,
			DurationSeconds: 10,
			Accelerators:    []fabrica.AcceleratorRequirement{{Model: "gpu-a", Count: 1}},
		},
		Profile:       noAccelProf.Name,
		ProfileDigest: noAccelProf.Spec.Digest(noAccelProf.Spec.Workspace),
		Isolation:     noAccelProf.Isolation,
		Outputs:       slices.Clone(noAccelProf.Outputs),
		MaxCharge:     noAccelProf.MaxCharge,
	}
	if err := noAccelProf.Permits(badCPUJob); err == nil {
		t.Fatal("cpu-only profile accepted request with accelerators")
	}
}

func TestMultiProfileAuthorityValidationAndResolve(t *testing.T) {
	ctx := context.Background()
	env := newMPTestEnv(t, fabrica.Machine{
		CPUMilli:  2000,
		MemoryMiB: 4096,
		Cost:      fabrica.CostModel{BasePerSec: 1},
	})
	ledger := env.openLedger(t)
	t.Cleanup(func() { _ = ledger.Close() })

	p1 := makeTestProfile(t, "fast", 50, 512, []string{"out/a.txt"}, nil)
	p2 := makeTestProfile(t, "batch", 100, 1024, []string{"out/b.txt"}, nil)
	noopFactory := func(s leaseworker.Spec) (Runner, error) {
		return &slotMockRunner{spec: s, pub: env.pub}, nil
	}

	// Invalid configs
	badConfigs := []struct {
		name string
		opts AuthorityOptions
	}{
		{
			name: "no profiles",
			opts: AuthorityOptions{RunnerFactory: noopFactory},
		},
		{
			name: "nil runner factory",
			opts: AuthorityOptions{Profiles: []Profile{p1}},
		},
		{
			name: "negative max concurrent",
			opts: AuthorityOptions{Profiles: []Profile{p1}, MaxConcurrent: -1, RunnerFactory: noopFactory},
		},
		{
			name: "max concurrent > 1 without workspace root",
			opts: AuthorityOptions{Profiles: []Profile{p1}, MaxConcurrent: 2, RunnerFactory: noopFactory},
		},
		{
			name: "duplicate profile names",
			opts: AuthorityOptions{Profiles: []Profile{p1, p1}, RunnerFactory: noopFactory},
		},
		{
			name: "overlapping workspace root",
			opts: AuthorityOptions{
				Profiles:      []Profile{p1},
				WorkspaceRoot: filepath.Join(p1.Spec.Workspace, "subroot"),
				RunnerFactory: noopFactory,
			},
		},
	}
	for _, tc := range badConfigs {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewMultiProfileAuthority(ctx, ledger, env.pub, tc.opts, env.builder, env.clock.Now); err == nil {
				t.Fatalf("NewMultiProfileAuthority(%s) unexpectedly succeeded", tc.name)
			}
		})
	}

	// MaxConcurrent <= 1 without WorkspaceRoot remains allowed.
	singleAuth, err := NewMultiProfileAuthority(ctx, ledger, env.pub, AuthorityOptions{
		Profiles:      []Profile{p1},
		MaxConcurrent: 1,
		RunnerFactory: noopFactory,
	}, env.builder, env.clock.Now)
	if err != nil {
		t.Fatalf("NewMultiProfileAuthority(MaxConcurrent=1, empty WorkspaceRoot): %v", err)
	}
	if err := singleAuth.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown(singleAuth): %v", err)
	}

	wsRoot := filepath.Join(t.TempDir(), "jobs")
	auth, err := NewMultiProfileAuthority(ctx, ledger, env.pub, AuthorityOptions{
		Profiles:      []Profile{p1, p2},
		MaxConcurrent: 2,
		WorkspaceRoot: wsRoot,
		RunnerFactory: noopFactory,
	}, env.builder, env.clock.Now)
	if err != nil {
		t.Fatalf("NewMultiProfileAuthority: %v", err)
	}
	defer func() { _ = auth.Shutdown(ctx) }()

	// Verify defensive copy in Profiles()
	profs := auth.Profiles()
	if len(profs) != 2 || profs[0].Name != "fast" || profs[1].Name != "batch" {
		t.Fatalf("Profiles() = %+v", profs)
	}
	profs[0].Outputs[0] = "tampered"
	if got, _ := auth.ResolveProfile("fast", ""); got.Outputs[0] == "tampered" {
		t.Fatal("Profiles() did not defensively copy profile slices")
	}

	// ResolveProfile exact digest vs mismatch vs unknown
	wantDigest := p2.Spec.Digest(p2.Spec.Workspace)
	if got, err := auth.ResolveProfile("batch", wantDigest); err != nil || got.Name != "batch" {
		t.Fatalf("ResolveProfile(batch, valid) = %v, %v", got, err)
	}
	if _, err := auth.ResolveProfile("batch", "deadbeef"); err == nil {
		t.Fatal("ResolveProfile accepted mismatched digest")
	}
	if _, err := auth.ResolveProfile("missing", ""); err == nil {
		t.Fatal("ResolveProfile accepted unknown profile")
	}

	q, err := auth.Quote(ctx)
	if err != nil {
		t.Fatalf("Authority.Quote: %v", err)
	}
	if q.TotalSlots != 2 || q.FreeSlots != 2 || q.FreeCPU != 2000 || q.FreeMemory != 4096 || len(q.Profiles) != 2 {
		t.Fatalf("unexpected initial Quote: %+v", q)
	}
}

func TestMultiSlotConcurrentExecutionAndWorkspaceIsolation(t *testing.T) {
	ctx := context.Background()
	env := newMPTestEnv(t, fabrica.Machine{
		CPUMilli:  2000,
		MemoryMiB: 2048,
		Cost:      fabrica.CostModel{BasePerSec: 1},
	})
	ledger := env.openLedger(t)
	t.Cleanup(func() { _ = ledger.Close() })

	pA := makeTestProfile(t, "slot-a", 50, 512, []string{"out/a.txt"}, nil)
	pB := makeTestProfile(t, "slot-b", 100, 1024, []string{"out/b.txt"}, nil)
	// Seed fixture files inside each template workspace.
	if err := os.WriteFile(filepath.Join(pA.Spec.Workspace, "seed-a.txt"), []byte("seed-alpha"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(pB.Spec.Workspace, "nested"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pB.Spec.Workspace, "nested", "seed-b.txt"), []byte("seed-beta"), 0600); err != nil {
		t.Fatal(err)
	}

	parent, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	wsRoot := filepath.Join(parent, "workspaces")
	startedCh := make(chan string, 4)
	releaseCh := make(chan struct{})

	var mu sync.Mutex
	seenSpecs := make([]leaseworker.Spec, 0, 2)
	evidenceDirs := make(map[string]string)
	settledDecisions := make(map[string]Decision)
	onSettleQuotes := make([]Quote, 0, 2)

	var auth *Authority
	auth, err = NewMultiProfileAuthority(ctx, ledger, env.pub, AuthorityOptions{
		Profiles:      []Profile{pA, pB},
		MaxConcurrent: 2,
		WorkspaceRoot: wsRoot,
		RunnerFactory: func(s leaseworker.Spec) (Runner, error) {
			mu.Lock()
			seenSpecs = append(seenSpecs, s)
			mu.Unlock()
			return &slotMockRunner{
				spec:      s,
				pub:       env.pub,
				startedCh: startedCh,
				releaseCh: releaseCh,
			}, nil
		},
		EvidenceBuilder: func(j Job, workspace string, builder *nex.Identity) ([]byte, error) {
			mu.Lock()
			evidenceDirs[j.Request.RequestID] = workspace
			mu.Unlock()
			return BuildEvidence(j, workspace, builder)
		},
		OnSettle: func(cbCtx context.Context, d Decision) {
			// Verify OnSettle runs outside a.mu by querying Quote inside callback.
			q, qErr := auth.Quote(cbCtx)
			if qErr != nil {
				t.Errorf("Quote inside OnSettle failed: %v", qErr)
			}
			mu.Lock()
			settledDecisions[d.Request.Job.Request.RequestID] = d
			onSettleQuotes = append(onSettleQuotes, q)
			mu.Unlock()
		},
	}, env.builder, env.clock.Now)
	if err != nil {
		t.Fatalf("NewMultiProfileAuthority: %v", err)
	}
	defer func() { _ = auth.Shutdown(ctx) }()

	req1 := env.requestForProfile(t, pA, "req-slot-1", "task-1", 1, 20)
	req2 := env.requestForProfile(t, pB, "req-slot-2", "task-2", 1, 20)
	req3 := env.requestForProfile(t, pA, "req-slot-3", "task-3", 1, 20)

	dec1, err := ledger.Reserve(ctx, req1)
	if err != nil || dec1.State != Granted {
		t.Fatalf("Reserve(1) = %+v, %v", dec1, err)
	}
	dec2, err := ledger.Reserve(ctx, req2)
	if err != nil || dec2.State != Granted {
		t.Fatalf("Reserve(2) = %+v, %v", dec2, err)
	}
	// Reserve 3 succeeds at Fabrica level (500+1000+500=2000m, 512+1024+512=2048MiB),
	// so we can verify Authority.Start enforces MaxConcurrent=2.
	dec3, err := ledger.Reserve(ctx, req3)
	if err != nil || dec3.State != Granted {
		t.Fatalf("Reserve(3) = %+v, %v", dec3, err)
	}

	if _, err := auth.Start(ctx, dec1.Request.Job.Request.RequestID, dec1.Fence); err != nil {
		t.Fatalf("Start(1): %v", err)
	}
	if _, err := auth.Start(ctx, dec2.Request.Job.Request.RequestID, dec2.Fence); err != nil {
		t.Fatalf("Start(2): %v", err)
	}

	// Wait for BOTH runners to reach the concurrency barrier simultaneously.
	started := make([]string, 0, 2)
	for len(started) < 2 {
		select {
		case id := <-startedCh:
			started = append(started, id)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for 2 concurrent runners; started=%v", started)
		}
	}

	// 3rd Start must fail cleanly when MaxConcurrent=2 is saturated.
	if _, err := auth.Start(ctx, dec3.Request.Job.Request.RequestID, dec3.Fence); err == nil {
		t.Fatal("Start(3) unexpectedly succeeded past MaxConcurrent=2")
	}

	// Release req3 reservation before testing active Quote, or verify Quote with 3 active ledger holds (0 FreeSlots).
	qBusy, err := auth.Quote(ctx)
	if err != nil {
		t.Fatalf("Quote(busy): %v", err)
	}
	if qBusy.TotalSlots != 2 || qBusy.FreeSlots != 0 {
		t.Fatalf("unexpected Quote while busy: %+v", qBusy)
	}

	// Verify per-job workspaces are private 0700 subdirs under wsRoot with seeded files & WriteDirs.
	mu.Lock()
	specsCopy := slices.Clone(seenSpecs)
	mu.Unlock()
	if len(specsCopy) != 2 || specsCopy[0].Workspace == specsCopy[1].Workspace {
		t.Fatalf("expected 2 distinct job workspaces, got %+v", specsCopy)
	}
	for _, s := range specsCopy {
		if filepath.Dir(s.Workspace) != wsRoot {
			t.Fatalf("job workspace %q not inside WorkspaceRoot %q", s.Workspace, wsRoot)
		}
		info, err := os.Stat(s.Workspace)
		if err != nil {
			t.Fatalf("stat job workspace %q: %v", s.Workspace, err)
		}
		if info.Mode().Perm() != 0700 {
			t.Fatalf("job workspace %q mode = %o, want 0700", s.Workspace, info.Mode().Perm())
		}
		for _, wd := range s.WriteDirs {
			if st, err := os.Stat(filepath.Join(s.Workspace, wd)); err != nil || !st.IsDir() {
				t.Fatalf("missing write_dir %q in %q: %v", wd, s.Workspace, err)
			}
		}
	}
	// Check seeded files copied properly.
	ws1 := filepath.Join(wsRoot, dec1.Unit)
	ws2 := filepath.Join(wsRoot, dec2.Unit)
	if data, err := os.ReadFile(filepath.Join(ws1, "seed-a.txt")); err != nil || string(data) != "seed-alpha" {
		t.Fatalf("seeded file missing in ws1: %q, %v", data, err)
	}
	if data, err := os.ReadFile(filepath.Join(ws2, "nested", "seed-b.txt")); err != nil || string(data) != "seed-beta" {
		t.Fatalf("seeded nested file missing in ws2: %q, %v", data, err)
	}

	// Release running workers and wait for both jobs to settle cleanly.
	close(releaseCh)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		doneCount := len(settledDecisions)
		mu.Unlock()
		if doneCount == 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	mu.Lock()
	if len(settledDecisions) != 2 {
		mu.Unlock()
		t.Fatalf("expected 2 settled decisions, got %d", len(settledDecisions))
	}
	if len(onSettleQuotes) != 2 {
		mu.Unlock()
		t.Fatalf("expected 2 OnSettle quotes, got %d", len(onSettleQuotes))
	}
	for id, gotWS := range evidenceDirs {
		if gotWS == pA.Spec.Workspace || gotWS == pB.Spec.Workspace {
			mu.Unlock()
			t.Fatalf("EvidenceBuilder for %s received template workspace %q instead of per-job dir", id, gotWS)
		}
		if _, err := os.Stat(gotWS); !errors.Is(err, os.ErrNotExist) {
			mu.Unlock()
			t.Fatalf("job workspace %q still exists after Finish+OnSettle: %v", gotWS, err)
		}
		dec := settledDecisions[id]
		if dec.State != Released || len(dec.Result) == 0 || dec.Reason != "" {
			mu.Unlock()
			t.Fatalf("unexpected settled decision for %s: %+v", id, dec)
		}
	}
	mu.Unlock()

	// Release unused req3 too.
	if _, err := auth.Release(ctx, dec3.Request.Job.Request.RequestID); err != nil {
		t.Fatalf("Release(3): %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(settledDecisions) != 3 {
		t.Fatalf("expected 3rd settled decision after Release, got %d", len(settledDecisions))
	}
}

func TestSeedJobWorkspaceRejectsEscapingSymlinks(t *testing.T) {
	ctx := context.Background()
	env := newMPTestEnv(t, fabrica.Machine{
		CPUMilli:  1000,
		MemoryMiB: 1024,
		Cost:      fabrica.CostModel{BasePerSec: 1},
	})
	ledger := env.openLedger(t)
	t.Cleanup(func() { _ = ledger.Close() })

	prof := makeTestProfile(t, "symlink-test", 50, 512, []string{"out/a.txt"}, nil)
	outside := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outside, []byte("top-secret"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(prof.Spec.Workspace, "escape-link")); err != nil {
		t.Fatal(err)
	}

	wsRoot := filepath.Join(t.TempDir(), "jobs")
	auth, err := NewMultiProfileAuthority(ctx, ledger, env.pub, AuthorityOptions{
		Profiles:      []Profile{prof},
		MaxConcurrent: 2,
		WorkspaceRoot: wsRoot,
		RunnerFactory: func(s leaseworker.Spec) (Runner, error) {
			return &slotMockRunner{spec: s, pub: env.pub}, nil
		},
	}, env.builder, env.clock.Now)
	if err != nil {
		t.Fatalf("NewMultiProfileAuthority: %v", err)
	}
	defer func() { _ = auth.Shutdown(ctx) }()

	req := env.requestForProfile(t, prof, "req-symlink", "task-sym", 1, 10)
	dec, err := ledger.Reserve(ctx, req)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if _, err := auth.Start(ctx, dec.Request.Job.Request.RequestID, dec.Fence); err == nil {
		t.Fatal("Start succeeded despite escaping symlink in profile workspace")
	}
	// Verify no orphaned workspace dir left behind in wsRoot.
	entries, err := os.ReadDir(wsRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected clean WorkspaceRoot after rejected seed, found %v", entries)
	}
}

func TestMultiSlotLedgerCapacityAndCrashReconcileCleanup(t *testing.T) {
	ctx := context.Background()
	env := newMPTestEnv(t, fabrica.Machine{
		CPUMilli:  2000,
		MemoryMiB: 2048,
		Accelerators: []fabrica.Accelerator{
			{Model: "gpu-x1", Count: 2, VRAMMiB: 24000},
		},
		Cost: fabrica.CostModel{BasePerSec: 1},
	})
	ledger := env.openLedger(t)
	t.Cleanup(func() { _ = ledger.Close() })

	prof := makeTestProfile(t, "gpu-slot", 50, 512, []string{"out/a.txt"}, []leaseworker.AcceleratorSpec{
		{Model: "gpu-x1", Count: 1, MinVRAMMiB: 24000},
	})
	wsRoot := filepath.Join(t.TempDir(), "jobs")
	auth, err := NewMultiProfileAuthority(ctx, ledger, env.pub, AuthorityOptions{
		Profiles:      []Profile{prof},
		MaxConcurrent: 2,
		WorkspaceRoot: wsRoot,
		RunnerFactory: func(s leaseworker.Spec) (Runner, error) {
			return &slotMockRunner{spec: s, pub: env.pub}, nil
		},
	}, env.builder, env.clock.Now)
	if err != nil {
		t.Fatalf("NewMultiProfileAuthority: %v", err)
	}

	req1 := env.requestForProfile(t, prof, "req-gpu-1", "task-g1", 1, 30)
	req2 := env.requestForProfile(t, prof, "req-gpu-2", "task-g2", 1, 30)
	req3 := env.requestForProfile(t, prof, "req-gpu-3", "task-g3", 1, 30)

	d1, err := ledger.Reserve(ctx, req1)
	if err != nil || d1.State != Granted {
		t.Fatalf("Reserve(gpu-1): %+v, %v", d1, err)
	}
	q1, err := auth.Quote(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if q1.FreeCPU != 1500 || q1.FreeMemory != 1536 || q1.FreeSlots != 1 {
		t.Fatalf("Quote after 1st hold = %+v, want FreeCPU=1500 FreeMemory=1536 FreeSlots=1", q1)
	}

	d2, err := ledger.Reserve(ctx, req2)
	if err != nil || d2.State != Granted {
		t.Fatalf("Reserve(gpu-2): %+v, %v", d2, err)
	}
	q2, err := auth.Quote(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if q2.FreeCPU != 1000 || q2.FreeMemory != 1024 || q2.FreeSlots != 0 {
		t.Fatalf("Quote after 2nd hold = %+v, want FreeCPU=1000 FreeMemory=1024 FreeSlots=0", q2)
	}

	// 3rd GPU request must be denied by Fabrica accelerator capacity even though CPU/Memory remain.
	d3, err := ledger.Reserve(ctx, req3)
	if err != nil || d3.State != Denied {
		t.Fatalf("Reserve(gpu-3) = %+v, %v, want State=Denied", d3, err)
	}

	// Simulate hard crash (no Shutdown called on auth) with Running unit and existing workspace dir on disk.
	runningDec, err := ledger.Begin(ctx, d1.Request.Job.Request.RequestID, d1.Fence)
	if err != nil {
		t.Fatalf("Begin(gpu-1): %v", err)
	}
	if err := seedJobWorkspace(prof.Spec, filepath.Join(wsRoot, runningDec.Unit)); err != nil {
		t.Fatalf("seed crashed workspace: %v", err)
	}

	// New Authority after restart must Stop interrupted unit, call OnSettle, and clean its workspace dir.
	var mu sync.Mutex
	var stoppedUnits []string
	var settled []Decision
	auth2, err := NewMultiProfileAuthority(ctx, ledger, env.pub, AuthorityOptions{
		Profiles:      []Profile{prof},
		MaxConcurrent: 2,
		WorkspaceRoot: wsRoot,
		RunnerFactory: func(s leaseworker.Spec) (Runner, error) {
			return &slotMockRunner{
				spec: s,
				pub:  env.pub,
				onStop: func(unit string) {
					mu.Lock()
					stoppedUnits = append(stoppedUnits, unit)
					mu.Unlock()
				},
			}, nil
		},
		OnSettle: func(_ context.Context, dec Decision) {
			mu.Lock()
			settled = append(settled, dec)
			mu.Unlock()
		},
	}, env.builder, env.clock.Now)
	if err != nil {
		t.Fatalf("NewMultiProfileAuthority restart: %v", err)
	}

	// Quote after recovery reflects freed gpu-1 slot (d2 still Granted).
	qAfter, err := auth2.Quote(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if qAfter.FreeCPU != 1500 || qAfter.FreeMemory != 1536 || qAfter.FreeSlots != 1 {
		t.Fatalf("Quote after restart reconcile = %+v", qAfter)
	}
	if err := auth2.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown auth2: %v", err)
	}

	// Verify crashed workspace was cleaned up, Stop was called, and settled once as interrupted.
	if _, err := os.Stat(filepath.Join(wsRoot, runningDec.Unit)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("crashed job workspace still exists after restart reconcile: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(stoppedUnits, []string{runningDec.Unit}) {
		t.Fatalf("Stop units = %v, want [%s]", stoppedUnits, runningDec.Unit)
	}
	if len(settled) != 1 || settled[0].Reason != "interrupted" || settled[0].State != Released {
		t.Fatalf("unexpected restart settled records: %+v", settled)
	}
}

type hookStore struct {
	Store
	onBegin func(ctx context.Context, id string, fence int64, dec Decision, err error)
}

func (s *hookStore) Begin(ctx context.Context, id string, fence int64) (Decision, error) {
	dec, err := s.Store.Begin(ctx, id, fence)
	if s.onBegin != nil {
		s.onBegin(ctx, id, fence, dec, err)
	}
	return dec, err
}

func TestStartVsReleaseInFlightSerialized(t *testing.T) {
	t.Run("after_begin_before_register", func(t *testing.T) {
		ctx := context.Background()
		env := newMPTestEnv(t, fabrica.Machine{
			CPUMilli:  1000,
			MemoryMiB: 1024,
			Cost:      fabrica.CostModel{BasePerSec: 1},
		})
		ledger := env.openLedger(t)
		t.Cleanup(func() { _ = ledger.Close() })

		prof := makeTestProfile(t, "race-begin", 50, 512, []string{"out/a.txt"}, nil)
		if err := os.WriteFile(filepath.Join(prof.Spec.Workspace, "seed.txt"), []byte("ok"), 0600); err != nil {
			t.Fatal(err)
		}
		wsRoot := filepath.Join(t.TempDir(), "jobs")

		beginDone := make(chan struct{})
		allowReturn := make(chan struct{})
		store := &hookStore{
			Store: ledger,
			onBegin: func(_ context.Context, _ string, _ int64, _ Decision, _ error) {
				close(beginDone)
				<-allowReturn
			},
		}

		var stopCalls atomic.Int32
		settledCh := make(chan Decision, 2)
		auth, err := NewMultiProfileAuthority(ctx, store, env.pub, AuthorityOptions{
			Profiles:      []Profile{prof},
			MaxConcurrent: 1,
			WorkspaceRoot: wsRoot,
			RunnerFactory: func(s leaseworker.Spec) (Runner, error) {
				return &slotMockRunner{
					spec:      s,
					pub:       env.pub,
					releaseCh: make(chan struct{}),
					onStop: func(string) {
						stopCalls.Add(1)
					},
				}, nil
			},
			OnSettle: func(_ context.Context, d Decision) {
				settledCh <- d
			},
		}, env.builder, env.clock.Now)
		if err != nil {
			t.Fatalf("NewMultiProfileAuthority: %v", err)
		}
		defer func() { _ = auth.Shutdown(ctx) }()

		dec, err := ledger.Reserve(ctx, env.requestForProfile(t, prof, "req-race-1", "task-r1", 1, 30))
		if err != nil || dec.State != Granted {
			t.Fatalf("Reserve: %+v, %v", dec, err)
		}
		jobWS := filepath.Join(wsRoot, dec.Unit)

		startRes := make(chan error, 1)
		go func() {
			_, sErr := auth.Start(ctx, dec.Request.Job.Request.RequestID, dec.Fence)
			startRes <- sErr
		}()
		<-beginDone

		// Release with an already-canceled context must abort cleanly while Start is in flight.
		cancelCtx, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := auth.Release(cancelCtx, dec.Request.Job.Request.RequestID); !errors.Is(err, context.Canceled) {
			t.Fatalf("Release(canceled) = %v, want context.Canceled", err)
		}

		// Live Release must wait while Start is in the post-Begin pre-register window.
		type relOut struct {
			dec Decision
			err error
		}
		relRes := make(chan relOut, 1)
		go func() {
			rDec, rErr := auth.Release(ctx, dec.Request.Job.Request.RequestID)
			relRes <- relOut{rDec, rErr}
		}()

		select {
		case got := <-relRes:
			t.Fatalf("Release returned early while Start was in flight: %+v", got)
		case <-time.After(100 * time.Millisecond):
		}
		if stopCalls.Load() != 0 {
			t.Fatalf("Stop called %d times while Start was in flight, want 0", stopCalls.Load())
		}
		if _, err := os.Stat(jobWS); err != nil {
			t.Fatalf("job workspace removed while Start was in flight: %v", err)
		}

		close(allowReturn)
		if sErr := <-startRes; sErr != nil {
			t.Fatalf("Start failed: %v", sErr)
		}
		gotRel := <-relRes
		if gotRel.err != nil {
			t.Fatalf("Release failed: %v", gotRel.err)
		}

		select {
		case sDec := <-settledCh:
			if sDec.State != Released {
				t.Fatalf("settled state = %q, want Released", sDec.State)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for settlement after in-flight Release")
		}
		if _, err := os.Stat(jobWS); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("job workspace still exists after settle: %v", err)
		}
	})

	t.Run("during_runner_factory_failure", func(t *testing.T) {
		ctx := context.Background()
		env := newMPTestEnv(t, fabrica.Machine{
			CPUMilli:  1000,
			MemoryMiB: 1024,
			Cost:      fabrica.CostModel{BasePerSec: 1},
		})
		ledger := env.openLedger(t)
		t.Cleanup(func() { _ = ledger.Close() })

		prof := makeTestProfile(t, "race-factory", 50, 512, []string{"out/a.txt"}, nil)
		if err := os.WriteFile(filepath.Join(prof.Spec.Workspace, "seed.txt"), []byte("keep"), 0600); err != nil {
			t.Fatal(err)
		}
		wsRoot := filepath.Join(t.TempDir(), "jobs")

		inFactory := make(chan struct{})
		releaseFactory := make(chan struct{})
		var factoryCalls atomic.Int32
		auth, err := NewMultiProfileAuthority(ctx, ledger, env.pub, AuthorityOptions{
			Profiles:      []Profile{prof},
			MaxConcurrent: 1,
			WorkspaceRoot: wsRoot,
			RunnerFactory: func(leaseworker.Spec) (Runner, error) {
				factoryCalls.Add(1)
				close(inFactory)
				<-releaseFactory
				return nil, errors.New("probe failed")
			},
		}, env.builder, env.clock.Now)
		if err != nil {
			t.Fatalf("NewMultiProfileAuthority: %v", err)
		}
		defer func() { _ = auth.Shutdown(ctx) }()

		dec, err := ledger.Reserve(ctx, env.requestForProfile(t, prof, "req-race-2", "task-r2", 1, 30))
		if err != nil || dec.State != Granted {
			t.Fatalf("Reserve: %+v, %v", dec, err)
		}
		jobWS := filepath.Join(wsRoot, dec.Unit)

		startErrCh := make(chan error, 1)
		go func() {
			_, sErr := auth.Start(ctx, dec.Request.Job.Request.RequestID, dec.Fence)
			startErrCh <- sErr
		}()
		<-inFactory

		relDone := make(chan Decision, 1)
		go func() {
			rDec, rErr := auth.Release(ctx, dec.Request.Job.Request.RequestID)
			if rErr != nil {
				t.Errorf("Release failed: %v", rErr)
			}
			relDone <- rDec
		}()

		select {
		case got := <-relDone:
			t.Fatalf("Release raced ahead of RunnerFactory: %+v", got)
		case <-time.After(100 * time.Millisecond):
		}
		if data, err := os.ReadFile(filepath.Join(jobWS, "seed.txt")); err != nil || string(data) != "keep" {
			t.Fatalf("seeded file removed or corrupted while Start was in flight: %q, %v", data, err)
		}

		close(releaseFactory)
		if sErr := <-startErrCh; sErr == nil {
			t.Fatal("Start unexpectedly succeeded when RunnerFactory failed")
		}
		rDec := <-relDone
		if rDec.State != Released {
			t.Fatalf("Release state = %q, want Released", rDec.State)
		}
		if factoryCalls.Load() != 1 {
			t.Fatalf("RunnerFactory calls = %d, want 1 (Release of Granted must not call factory)", factoryCalls.Load())
		}
		if _, err := os.Stat(jobWS); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("job workspace still exists after failed Start + Release: %v", err)
		}
	})
}

func TestMaxConcurrentHeldWhenStopFails(t *testing.T) {
	ctx := context.Background()
	env := newMPTestEnv(t, fabrica.Machine{
		CPUMilli:  2000,
		MemoryMiB: 2048,
		Cost:      fabrica.CostModel{BasePerSec: 1},
	})
	ledger := env.openLedger(t)
	t.Cleanup(func() { _ = ledger.Close() })

	prof := makeTestProfile(t, "stop-fail", 50, 512, []string{"out/a.txt"}, nil)
	wsRoot := filepath.Join(t.TempDir(), "jobs")

	var failStop atomic.Bool
	failStop.Store(true)
	stopTried := make(chan string, 4)
	settledCh := make(chan Decision, 4)

	auth, err := NewMultiProfileAuthority(ctx, ledger, env.pub, AuthorityOptions{
		Profiles:      []Profile{prof},
		MaxConcurrent: 1,
		WorkspaceRoot: wsRoot,
		RunnerFactory: func(s leaseworker.Spec) (Runner, error) {
			return &dynamicStopRunner{
				spec:      s,
				pub:       env.pub,
				failStop:  &failStop,
				stopTried: stopTried,
			}, nil
		},
		OnSettle: func(_ context.Context, d Decision) {
			settledCh <- d
		},
	}, env.builder, env.clock.Now)
	if err != nil {
		t.Fatalf("NewMultiProfileAuthority: %v", err)
	}
	defer func() {
		failStop.Store(false)
		_ = auth.Shutdown(ctx)
	}()

	d1, err := ledger.Reserve(ctx, env.requestForProfile(t, prof, "req-sf-1", "task-sf1", 1, 30))
	if err != nil || d1.State != Granted {
		t.Fatalf("Reserve(1): %+v, %v", d1, err)
	}
	d2, err := ledger.Reserve(ctx, env.requestForProfile(t, prof, "req-sf-2", "task-sf2", 1, 30))
	if err != nil || d2.State != Granted {
		t.Fatalf("Reserve(2): %+v, %v", d2, err)
	}

	if _, err := auth.Start(ctx, d1.Request.Job.Request.RequestID, d1.Fence); err != nil {
		t.Fatalf("Start(1): %v", err)
	}

	// Wait until worker 1 has exited Run and failed Stop in settleLocked.
	select {
	case <-stopTried:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Stop attempt on req-sf-1")
	}
	// Give the worker goroutine a moment to unlock a.mu after settleLocked returns error.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		auth.mu.Lock()
		_, stillWorker := auth.workers[d1.Request.Job.Request.RequestID]
		_, stillJob := auth.jobs[d1.Request.Job.Request.RequestID]
		auth.mu.Unlock()
		if !stillWorker && stillJob {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Neither req-sf-1 nor req-sf-2 may start while req-sf-1's exit is unconfirmed.
	if _, err := auth.Start(ctx, d1.Request.Job.Request.RequestID, d1.Fence); err == nil {
		t.Fatal("Start(1) unexpectedly succeeded while req-sf-1 was unsettled")
	}
	if _, err := auth.Start(ctx, d2.Request.Job.Request.RequestID, d2.Fence); err == nil {
		t.Fatal("Start(2) bypassed MaxConcurrent=1 while req-sf-1 Stop was failing")
	}
	if _, err := os.Stat(filepath.Join(wsRoot, d1.Unit)); err != nil {
		t.Fatalf("req-sf-1 workspace removed before Finish succeeded: %v", err)
	}

	// Once Stop succeeds, Reconcile commits Finish, cleans workspace, and frees the slot.
	failStop.Store(false)
	if err := auth.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	select {
	case sDec := <-settledCh:
		if sDec.Request.Job.Request.RequestID != d1.Request.Job.Request.RequestID || sDec.State != Released {
			t.Fatalf("unexpected settled decision: %+v", sDec)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for req-sf-1 settlement")
	}
	if _, err := os.Stat(filepath.Join(wsRoot, d1.Unit)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("req-sf-1 workspace still exists after Reconcile: %v", err)
	}

	// Slot is now free; req-sf-2 runs and settles normally.
	if _, err := auth.Start(ctx, d2.Request.Job.Request.RequestID, d2.Fence); err != nil {
		t.Fatalf("Start(2) failed after slot freed: %v", err)
	}
	select {
	case sDec := <-settledCh:
		if sDec.Request.Job.Request.RequestID != d2.Request.Job.Request.RequestID || sDec.State != Released || sDec.Reason != "" {
			t.Fatalf("unexpected req-sf-2 settlement: %+v", sDec)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for req-sf-2 settlement")
	}
}

type dynamicStopRunner struct {
	spec      leaseworker.Spec
	pub       ed25519.PublicKey
	failStop  *atomic.Bool
	stopTried chan string
}

func (r *dynamicStopRunner) Run(ctx context.Context, d Decision) ([]byte, error) {
	mr := &slotMockRunner{spec: r.spec, pub: r.pub}
	return mr.Run(ctx, d)
}

func (r *dynamicStopRunner) Stop(_ context.Context, unit string) error {
	select {
	case r.stopTried <- unit:
	default:
	}
	if r.failStop.Load() {
		return errors.New("transient stop failure")
	}
	return nil
}

func TestSettleGrantedDoesNotInvokeRunnerFactory(t *testing.T) {
	ctx := context.Background()
	env := newMPTestEnv(t, fabrica.Machine{
		CPUMilli:  2000,
		MemoryMiB: 2048,
		Cost:      fabrica.CostModel{BasePerSec: 1},
	})
	ledger := env.openLedger(t)
	t.Cleanup(func() { _ = ledger.Close() })

	prof := makeTestProfile(t, "granted-only", 50, 512, []string{"out/a.txt"}, nil)
	var factoryCalls atomic.Int32
	settledCh := make(chan Decision, 4)

	auth, err := NewMultiProfileAuthority(ctx, ledger, env.pub, AuthorityOptions{
		Profiles:      []Profile{prof},
		MaxConcurrent: 1,
		RunnerFactory: func(s leaseworker.Spec) (Runner, error) {
			factoryCalls.Add(1)
			return nil, errors.New("RunnerFactory must not be called for Granted leases")
		},
		OnSettle: func(_ context.Context, d Decision) {
			settledCh <- d
		},
	}, env.builder, env.clock.Now)
	if err != nil {
		t.Fatalf("NewMultiProfileAuthority: %v", err)
	}
	defer func() { _ = auth.Shutdown(ctx) }()

	d1, err := ledger.Reserve(ctx, env.requestForProfile(t, prof, "req-gr-1", "task-gr1", 1, 30))
	if err != nil || d1.State != Granted {
		t.Fatalf("Reserve(1): %+v, %v", d1, err)
	}
	d2, err := ledger.Reserve(ctx, env.requestForProfile(t, prof, "req-gr-2", "task-gr2", 1, 30))
	if err != nil || d2.State != Granted {
		t.Fatalf("Reserve(2): %+v, %v", d2, err)
	}

	rel1, err := auth.Release(ctx, d1.Request.Job.Request.RequestID)
	if err != nil || rel1.State != Released {
		t.Fatalf("Release(1) = %+v, %v", rel1, err)
	}
	if factoryCalls.Load() != 0 {
		t.Fatalf("RunnerFactory called %d times on Granted Release, want 0", factoryCalls.Load())
	}

	// Expire d2 and settle via Reconcile without invoking RunnerFactory.
	env.clock.Advance(10 * time.Minute)
	if err := auth.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile(expired Granted): %v", err)
	}
	if factoryCalls.Load() != 0 {
		t.Fatalf("RunnerFactory called %d times on expired Granted Reconcile, want 0", factoryCalls.Load())
	}
	if len(settledCh) != 2 {
		t.Fatalf("expected 2 OnSettle notifications, got %d", len(settledCh))
	}
}

func TestCopyRegularFileNoFollowRejectsFIFOWithoutBlocking(t *testing.T) {
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	fifoPath := filepath.Join(srcDir, "pipe")
	if err := unix.Mkfifo(fifoPath, 0600); err != nil {
		t.Fatalf("Mkfifo: %v", err)
	}

	srcFD, err := unix.Open(srcDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open srcDir: %v", err)
	}
	defer unix.Close(srcFD)
	dstFD, err := unix.Open(dstDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open dstDir: %v", err)
	}
	defer unix.Close(dstFD)

	done := make(chan error, 1)
	go func() {
		done <- copyRegularFileNoFollow(srcFD, dstFD, "pipe", "pipe", 0600, nil)
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("copyRegularFileNoFollow unexpectedly succeeded on FIFO")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("copyRegularFileNoFollow blocked on FIFO (missing O_NONBLOCK)")
	}
}
