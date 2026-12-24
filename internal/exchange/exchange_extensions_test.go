package exchange

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/chargeledger"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
	"github.com/WillBeebe/nexum/v3/session"
	"github.com/WillBeebe/nexum/v3/pactum"
)

func evalTempDir(t *testing.T) string {
	t.Helper()
	d, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(d, 0o700); err != nil {
		t.Fatal(err)
	}
	return d
}

func makeExtProfile(t *testing.T, root, name string, cpuPct int, memMiB, maxCharge int64, outputs []string, accels []leaseworker.AcceleratorSpec) compute.Profile {
	t.Helper()
	ws := filepath.Join(root, "ws-"+name)
	makePrivateDir(t, filepath.Join(ws, "out"))
	return compute.Profile{
		Name:      name,
		Isolation: compute.Cooperative,
		Outputs:   outputs,
		MaxCharge: maxCharge,
		Spec: leaseworker.Spec{
			Workspace:      ws,
			Command:        []string{"/bin/sh", "-ec", "SECRET_ENV=hidden true"},
			WriteDirs:      []string{"out"},
			CPUPercent:     cpuPct,
			MemoryBytes:    memMiB << 20,
			TimeoutSeconds: 30,
			Accelerators:   accels,
		},
	}
}

type fakeExchangeRunner struct {
	spec      leaseworker.Spec
	pub       ed25519.PublicKey
	startedCh chan string
	releaseCh chan struct{}
	writeFn   func(ws string, j compute.Job) error
	runErr    error
}

func (r *fakeExchangeRunner) Run(ctx context.Context, d compute.Decision) ([]byte, error) {
	if r.pub != nil {
		if err := compute.VerifyDecision(d, r.pub); err != nil {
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
	if r.runErr != nil {
		return nil, r.runErr
	}
	if r.writeFn != nil {
		if err := r.writeFn(r.spec.Workspace, d.Request.Job); err != nil {
			return nil, err
		}
	} else {
		for _, rel := range d.Request.Job.Outputs {
			target := filepath.Join(r.spec.Workspace, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
				return nil, err
			}
			if err := os.WriteFile(target, []byte("ok:"+d.Request.Job.Profile+":"+d.Request.Job.Request.RequestID+"\n"), 0o600); err != nil {
				return nil, err
			}
		}
	}
	return []byte("done"), nil
}

func (r *fakeExchangeRunner) Stop(context.Context, string) error {
	return nil
}

func setupPairedInMemory(t *testing.T, now time.Time, aCfg Config, aKeys secrets, aFactory func(leaseworker.Spec) (compute.Runner, error), bCfg Config, bKeys secrets, bFactory func(leaseworker.Spec) (compute.Runner, error)) (*endpoint, *endpoint, string) {
	t.Helper()
	ctx := t.Context()
	openEP := func(c Config, k secrets, f func(leaseworker.Spec) (compute.Runner, error)) *endpoint {
		cCopy := c
		if cCopy.Machine.Labels == nil {
			cCopy.Machine.Labels = map[string]string{}
		}
		if profs := cCopy.AllProfiles(); len(profs) > 0 {
			cCopy.Machine.Labels["isolation"] = profs[0].Isolation
		}
		l, err := compute.OpenLedger(compute.LedgerConfig{
			Path:    filepath.Join(cCopy.Dir, "provider.sqlite"),
			Machine: cCopy.Machine,
			Key:     k.Grant,
			Now:     func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("OpenLedger(%s): %v", cCopy.Machine.ID, err)
		}
		t.Cleanup(func() { _ = l.Close() })
		ep, err := newConfiguredEndpoint(ctx, nil, cCopy, k, l, nil, f)
		if err != nil {
			t.Fatalf("newConfiguredEndpoint(%s): %v", cCopy.Machine.ID, err)
		}
		t.Cleanup(func() {
			stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = ep.authority.Shutdown(stop)
		})
		ep.clock = func() time.Time { return now }
		ep.agreementOpenFn = func(_ context.Context, _ comlinkbridge.Carrier, args map[string]any) ([]byte, error) {
			raw, _ := json.Marshal(args)
			sum := sha256.Sum256(raw)
			return json.Marshal(map[string]any{
				"agreement": map[string]string{"AgreementID": hex.EncodeToString(sum[:])},
			})
		}
		ep.verifyProtocolFn = func(context.Context, comlinkbridge.Carrier, string, compute.Request) error {
			return nil
		}
		return ep
	}

	epA := openEP(aCfg, aKeys, aFactory)
	epB := openEP(bCfg, bKeys, bFactory)

	callID := "call-" + aCfg.Machine.ID + "-" + bCfg.Machine.ID
	aPeerNum := bCfg.AllPeers()[0].Peer
	bPeerNum := aCfg.AllPeers()[0].Peer
	for _, ep := range []*endpoint{epA, epB} {
		ep.circuitForFn = func(string) (comlinkbridge.Carrier, string, error) {
			return nil, callID, nil
		}
	}
	epA.rpcFn = func(ctx context.Context, peer string, payload []byte) ([]byte, error) {
		if peer == bPeerNum {
			return epB.handle(ctx, aPeerNum, callID, payload)
		}
		return nil, errUnavailable
	}
	epB.rpcFn = func(ctx context.Context, peer string, payload []byte) ([]byte, error) {
		if peer == aPeerNum {
			return epA.handle(ctx, bPeerNum, callID, payload)
		}
		return nil, errUnavailable
	}
	epA.quoteForFn = func(peer string) (compute.Quote, bool) {
		if peer == bPeerNum {
			q := epB.quoteFor(aPeerNum)()
			return q, q.Provider != ""
		}
		return compute.Quote{}, false
	}
	epB.quoteForFn = func(peer string) (compute.Quote, bool) {
		if peer == aPeerNum {
			q := epA.quoteFor(bPeerNum)()
			return q, q.Provider != ""
		}
		return compute.Quote{}, false
	}

	if err := epA.probePeer(ctx, aCfg.AllPeers()[0]); err != nil {
		t.Fatalf("probe A->B: %v", err)
	}
	if err := epB.probePeer(ctx, bCfg.AllPeers()[0]); err != nil {
		t.Fatalf("probe B->A: %v", err)
	}
	return epA, epB, callID
}

func startLocalSocket(t *testing.T, ep *endpoint) {
	t.Helper()
	sock := filepath.Join(ep.config.Dir, "compute.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(ep.local)}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = ln.Close()
		_ = os.Remove(sock)
	})
}

func TestMultiProfileConfigValidationAndResolve(t *testing.T) {
	root := evalTempDir(t)
	stateDir := filepath.Join(root, "state")
	wsRoot := filepath.Join(root, "jobs")
	artDir := filepath.Join(stateDir, "artifacts")
	makePrivateDir(t, stateDir)
	makePrivateDir(t, wsRoot)
	makePrivateDir(t, artDir)

	_, peerA := makeTestPeer(t, "peer-a", "a", "1")
	pFast := makeExtProfile(t, root, "fast", 50, 512, 10, []string{"out/a.txt"}, nil)
	pGPU := makeExtProfile(t, root, "gpu", 100, 1024, 50, []string{"out/b.txt"}, []leaseworker.AcceleratorSpec{
		{Model: "accel-x", Count: 1, MinVRAMMiB: 16000},
	})

	base := Config{
		Dir:           stateDir,
		Credential:    filepath.Join(stateDir, "compute.cred"),
		WorkspaceRoot: wsRoot,
		ArtifactDir:   artDir,
		MaxConcurrent: 2,
		Machine: fabrica.Machine{
			ID:           "node-1",
			CPUMilli:     2000,
			MemoryMiB:    2048,
			Accelerators: []fabrica.Accelerator{{Model: "accel-x", Count: 2, VRAMMiB: 24000}},
		},
		Profiles:           []compute.Profile{pFast, pGPU},
		DefaultReciprocity: &compute.ReciprocityPolicy{LocalCreditLimit: 100, PeerCreditLimit: 100, Resource: "compute"},
		Peers:              []PeerConfig{peerA},
		Enabled:            true,
	}
	if err := base.validate(); err != nil {
		t.Fatalf("valid multi-profile config failed: %v", err)
	}

	// AllProfiles defensive copy & ResolveProfile.
	all := base.AllProfiles()
	if len(all) != 2 || all[0].Name != "fast" || all[1].Name != "gpu" {
		t.Fatalf("AllProfiles = %+v", all)
	}
	all[0].Outputs[0] = "tampered"
	if got, _ := base.ResolveProfile("fast"); got.Outputs[0] == "tampered" {
		t.Fatal("AllProfiles did not clone slice fields")
	}
	if _, err := base.ResolveProfile(""); err == nil || !strings.Contains(err.Error(), "fast, gpu") {
		t.Fatalf("expected ambiguity error, got %v", err)
	}
	if _, err := base.ResolveProfile("missing"); err == nil {
		t.Fatal("expected error for unknown profile")
	}

	// NewJobForPeerProfile uses profile resources and accelerators, not full machine.
	job, err := NewJobForPeerProfile(base, "peer-a", "gpu")
	if err != nil {
		t.Fatalf("NewJobForPeerProfile(gpu): %v", err)
	}
	if job.Profile != "gpu" || job.Request.CPUMilli != 1000 || job.Request.MemoryMiB != 1024 || len(job.Request.Accelerators) != 1 || job.Request.Accelerators[0].Model != "accel-x" {
		t.Fatalf("unexpected gpu job: %+v", job)
	}

	// Disabled config with 0 peers is valid (for InitConfig); enabled with 0 peers fails.
	disabledEmpty := base
	disabledEmpty.Peers = nil
	disabledEmpty.Enabled = false
	if err := disabledEmpty.validate(); err != nil {
		t.Fatalf("disabled config without peers should validate: %v", err)
	}
	enabledEmpty := disabledEmpty
	enabledEmpty.Enabled = true
	if err := enabledEmpty.validate(); err == nil {
		t.Fatal("enabled config without peers must fail")
	}

	// Non-private workspace_root rejected.
	pubRoot := filepath.Join(root, "public-jobs")
	if err := os.MkdirAll(pubRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.Chmod(pubRoot, 0o755)

	badCases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"both_profile_and_profiles", func(c *Config) { c.Profile = pFast }},
		{"no_profiles", func(c *Config) { c.Profiles = nil }},
		{"duplicate_profile_names", func(c *Config) { c.Profiles = []compute.Profile{pFast, pFast} }},
		{"mixed_profile_isolation", func(c *Config) {
			iso := pGPU
			iso.Isolation = compute.Isolated
			c.Profiles = []compute.Profile{pFast, iso}
		}},
		{"max_concurrent_without_ws_root", func(c *Config) { c.WorkspaceRoot = "" }},
		{"negative_max_concurrent", func(c *Config) { c.MaxConcurrent = -1 }},
		{"negative_max_artifact_bytes", func(c *Config) { c.MaxArtifactBytes = -1 }},
		{"ws_root_overlaps_dir", func(c *Config) {
			sub := filepath.Join(stateDir, "nested-ws")
			makePrivateDir(t, sub)
			c.WorkspaceRoot = sub
		}},
		{"ws_root_public_perms", func(c *Config) { c.WorkspaceRoot = pubRoot }},
		{"artifact_dir_equals_dir", func(c *Config) { c.ArtifactDir = stateDir }},
		{"artifact_dir_overlaps_ws_root", func(c *Config) {
			sub := filepath.Join(wsRoot, "art")
			makePrivateDir(t, sub)
			c.ArtifactDir = sub
		}},
		{"profile_exceeds_cpu", func(c *Config) {
			big := pFast
			big.Spec.CPUPercent = 500
			c.Profiles = []compute.Profile{big}
		}},
		{"profile_exceeds_mem", func(c *Config) {
			big := pFast
			big.Spec.MemoryBytes = 4096 << 20
			c.Profiles = []compute.Profile{big}
		}},
		{"profile_exceeds_accel", func(c *Config) {
			big := pGPU
			big.Spec.Accelerators = []leaseworker.AcceleratorSpec{{Model: "accel-x", Count: 4}}
			c.Profiles = []compute.Profile{big}
		}},
		{"zero_reciprocity_supply", func(c *Config) {
			c.DefaultReciprocity = &compute.ReciprocityPolicy{LocalCreditLimit: 0, PeerCreditLimit: 0}
		}},
		{"peer_zero_reciprocity_supply", func(c *Config) {
			pc := peerA
			pc.Reciprocity = &compute.ReciprocityPolicy{}
			c.Peers = []PeerConfig{pc}
		}},
		{"legacy_single_profile_exact_mismatch", func(c *Config) {
			c.Profiles = nil
			c.WorkspaceRoot = ""
			c.MaxConcurrent = 0
			c.Profile = pFast
			c.Machine.Accelerators = nil
		}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			bad := base
			bad.Profiles = slices.Clone(base.Profiles)
			bad.Peers = slices.Clone(base.Peers)
			tc.mutate(&bad)
			if err := bad.validate(); err == nil {
				t.Fatalf("expected %s to fail validation", tc.name)
			}
		})
	}
}

func TestMultiProfileMultiSlotConcurrentExchange(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)
	root := evalTempDir(t)

	kReq, reqPeer := makeTestPeer(t, "req-node", "a", "1")
	kProv, provPeer := makeTestPeer(t, "prov-node", "b", "2")

	reqDir := filepath.Join(root, "req-state")
	provDir := filepath.Join(root, "prov-state")
	provWSRoot := filepath.Join(root, "prov-jobs")
	makePrivateDir(t, reqDir)
	makePrivateDir(t, provDir)
	makePrivateDir(t, provWSRoot)

	pReq := makeExtProfile(t, root, "local-only", 100, 1024, 0, []string{"out/x.txt"}, nil)
	pFast := makeExtProfile(t, root, "fast", 50, 512, 0, []string{"out/fast.txt"}, nil)
	pHeavy := makeExtProfile(t, root, "heavy", 100, 1024, 0, []string{"out/heavy.txt"}, nil)

	reqCfg := Config{
		Dir:     reqDir,
		Machine: fabrica.Machine{ID: "req-node", CPUMilli: 1000, MemoryMiB: 1024},
		Profile: pReq,
		Peers:   []PeerConfig{provPeer},
		Enabled: true,
	}
	provCfg := Config{
		Dir:           provDir,
		WorkspaceRoot: provWSRoot,
		MaxConcurrent: 2,
		Machine:       fabrica.Machine{ID: "prov-node", CPUMilli: 2000, MemoryMiB: 2048},
		Profiles:      []compute.Profile{pFast, pHeavy},
		Peers:         []PeerConfig{reqPeer},
		Enabled:       true,
	}

	startedCh := make(chan string, 4)
	releaseCh := make(chan struct{})
	var mu sync.Mutex
	seenWS := make(map[string]bool)

	provFactory := func(s leaseworker.Spec) (compute.Runner, error) {
		mu.Lock()
		seenWS[s.Workspace] = true
		mu.Unlock()
		return &fakeExchangeRunner{
			spec:      s,
			pub:       provPeer.Pins.Grant,
			startedCh: startedCh,
			releaseCh: releaseCh,
		}, nil
	}
	reqFactory := func(s leaseworker.Spec) (compute.Runner, error) {
		return &fakeExchangeRunner{spec: s, pub: reqPeer.Pins.Grant}, nil
	}

	reqEP, provEP, callID := setupPairedInMemory(t, now, reqCfg, kReq, reqFactory, provCfg, kProv, provFactory)

	// Remote caller must NOT be able to invoke local-only ops ("balances", "profiles").
	for _, localOp := range []string{"balances", "profiles"} {
		wire, _ := json.Marshal(message{Command: Command{Op: localOp}})
		raw, err := provEP.handle(ctx, reqPeer.Peer, callID, wire)
		if err == nil {
			var r Response
			if decErr := decode(raw, &r); decErr != nil || r.Error == "" {
				t.Fatalf("remote %q unexpectedly succeeded: %s", localOp, raw)
			}
		}
	}

	// Local profiles query returns both local and remote advertised profiles.
	profResp, err := reqEP.request(ctx, Command{Op: "profiles"})
	if err != nil {
		t.Fatalf("local profiles: %v", err)
	}
	if len(profResp.Profiles["req-node"]) != 1 || len(profResp.Profiles["prov-node"]) != 2 {
		t.Fatalf("unexpected profiles response: %+v", profResp.Profiles)
	}

	// Filtered availability.
	availHeavy, err := reqEP.request(ctx, Command{Op: "availability", Profile: "heavy"})
	if err != nil || !availHeavy.Available || availHeavy.Quote.TotalSlots != 2 || availHeavy.Quote.FreeSlots != 2 {
		t.Fatalf("availability(heavy) = %+v, %v", availHeavy, err)
	}
	availMissing, err := reqEP.request(ctx, Command{Op: "availability", Profile: "nonexistent"})
	if err != nil || availMissing.Available {
		t.Fatalf("availability(nonexistent) = %+v, %v", availMissing, err)
	}

	// Offer without profile fails when multiple profiles exist.
	if _, err := reqEP.request(ctx, Command{Op: "offer"}); err == nil {
		t.Fatal("expected offer without profile to fail on multi-profile provider")
	}

	// Offer fast, heavy, and a second fast.
	offer1, err := reqEP.request(ctx, Command{Op: "offer", Profile: "fast"})
	if err != nil || offer1.Offer == nil || offer1.Offer.Profile != "fast" {
		t.Fatalf("offer(fast) = %+v, %v", offer1, err)
	}
	offer2, err := reqEP.request(ctx, Command{Op: "offer", Profile: "heavy"})
	if err != nil || offer2.Offer == nil || offer2.Offer.Profile != "heavy" {
		t.Fatalf("offer(heavy) = %+v, %v", offer2, err)
	}
	offer3, err := reqEP.request(ctx, Command{Op: "offer", Profile: "fast"})
	if err != nil || offer3.Offer == nil {
		t.Fatalf("offer(fast #2) = %+v, %v", offer3, err)
	}

	// Reserve all 3 (500+1000+500=2000m, 512+1024+512=2048MiB).
	res1, err := reqEP.request(ctx, Command{Op: "reserve", Job: offer1.Offer})
	if err != nil || res1.Decision.State != compute.Granted {
		t.Fatalf("reserve(1) = %+v, %v", res1, err)
	}
	res2, err := reqEP.request(ctx, Command{Op: "reserve", Job: offer2.Offer})
	if err != nil || res2.Decision.State != compute.Granted {
		t.Fatalf("reserve(2) = %+v, %v", res2, err)
	}
	res3, err := reqEP.request(ctx, Command{Op: "reserve", Job: offer3.Offer})
	if err != nil || res3.Decision.State != compute.Granted {
		t.Fatalf("reserve(3) = %+v, %v", res3, err)
	}

	// Start 1 and 2 concurrently.
	if _, err := reqEP.request(ctx, Command{Op: "start", ID: offer1.Offer.Request.RequestID, Fence: res1.Decision.Fence}); err != nil {
		t.Fatalf("start(1): %v", err)
	}
	if _, err := reqEP.request(ctx, Command{Op: "start", ID: offer2.Offer.Request.RequestID, Fence: res2.Decision.Fence}); err != nil {
		t.Fatalf("start(2): %v", err)
	}
	for range 2 {
		select {
		case <-startedCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for 2 concurrent multi-slot jobs")
		}
	}

	// 3rd Start exceeds MaxConcurrent=2 and fails cleanly.
	if _, err := reqEP.request(ctx, Command{Op: "start", ID: offer3.Offer.Request.RequestID, Fence: res3.Decision.Fence}); err == nil {
		t.Fatal("start(3) unexpectedly exceeded MaxConcurrent=2")
	}

	mu.Lock()
	wsCount := len(seenWS)
	mu.Unlock()
	if wsCount != 2 {
		t.Fatalf("expected 2 isolated job workspaces, got %d", wsCount)
	}

	close(releaseCh)
	for _, id := range []string{offer1.Offer.Request.RequestID, offer2.Offer.Request.RequestID} {
		deadline := time.Now().Add(5 * time.Second)
		for {
			st, err := reqEP.request(ctx, Command{Op: "status", ID: id})
			if err != nil {
				t.Fatalf("status(%s): %v", id, err)
			}
			if st.Decision.State == compute.Released {
				if st.Decision.Reason != "" {
					t.Fatalf("job %s failed: %s", id, st.Decision.Reason)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for job %s to settle", id)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if _, err := reqEP.request(ctx, Command{Op: "release", ID: offer3.Offer.Request.RequestID}); err != nil {
		t.Fatalf("release(3): %v", err)
	}
	if entries, err := os.ReadDir(provWSRoot); err != nil || len(entries) != 0 {
		t.Fatalf("expected WorkspaceRoot cleaned up, got %v, %v", entries, err)
	}
}

func TestDetachedChunkedPortusFetchAndAuth(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)
	// The default macOS test path plus req-state/compute.sock exceeds sun_path.
	t.Setenv("TMPDIR", "/tmp")
	root := evalTempDir(t)

	kReq, reqPeer := makeTestPeer(t, "req-a", "a", "1")
	_, reqBPeer := makeTestPeer(t, "req-b", "c", "3")
	kProv, provPeer := makeTestPeer(t, "prov-art", "b", "2")

	reqDir := filepath.Join(root, "req-state")
	provDir := filepath.Join(root, "prov-state")
	provWSRoot := filepath.Join(root, "prov-jobs")
	artDir := filepath.Join(provDir, "artifacts")
	for _, d := range []string{reqDir, provDir, provWSRoot, artDir} {
		makePrivateDir(t, d)
	}

	// Seed an unreferenced secret artifact directly in ArtifactDir to ensure fetch_chunk never reads arbitrary files.
	secretData := []byte("unreferenced-secret-artifact")
	secretSum := sha256.Sum256(secretData)
	secretSHA := hex.EncodeToString(secretSum[:])
	if err := os.WriteFile(filepath.Join(artDir, secretSHA), secretData, 0o600); err != nil {
		t.Fatal(err)
	}

	pReq := makeExtProfile(t, root, "local", 100, 1024, 0, []string{"out/x.txt"}, nil)
	pBig := makeExtProfile(t, root, "big", 100, 1024, 0, []string{"out/nested/large.bin"}, nil)
	pSmall := makeExtProfile(t, root, "small", 100, 1024, 0, []string{"out/small.txt"}, nil)

	reqCfg := Config{
		Dir:     reqDir,
		Machine: fabrica.Machine{ID: "req-a", CPUMilli: 1000, MemoryMiB: 1024},
		Profile: pReq,
		Peers:   []PeerConfig{provPeer},
		Enabled: true,
	}
	provCfg := Config{
		Dir:           provDir,
		WorkspaceRoot: provWSRoot,
		ArtifactDir:   artDir,
		MaxConcurrent: 1,
		Machine:       fabrica.Machine{ID: "prov-art", CPUMilli: 1000, MemoryMiB: 1024},
		Profiles:      []compute.Profile{pBig, pSmall},
		Peers:         []PeerConfig{reqPeer, reqBPeer},
		Enabled:       true,
	}

	// Deterministic 60 KiB payload (spans 3 x 24 KiB chunks, > 12 KiB inline limit).
	largePayload := make([]byte, 60*1024+137)
	for i := range largePayload {
		largePayload[i] = byte((i*31 + 7) & 0xff)
	}

	provFactory := func(s leaseworker.Spec) (compute.Runner, error) {
		return &fakeExchangeRunner{
			spec: s,
			pub:  provPeer.Pins.Grant,
			writeFn: func(ws string, j compute.Job) error {
				target := filepath.Join(ws, filepath.FromSlash(j.Outputs[0]))
				if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
					return err
				}
				if j.Profile == "big" {
					return os.WriteFile(target, largePayload, 0o600)
				}
				return os.WriteFile(target, []byte("tiny"), 0o600)
			},
		}, nil
	}
	reqFactory := func(s leaseworker.Spec) (compute.Runner, error) {
		return &fakeExchangeRunner{spec: s, pub: reqPeer.Pins.Grant}, nil
	}

	reqEP, provEP, callID := setupPairedInMemory(t, now, reqCfg, kReq, reqFactory, provCfg, kProv, provFactory)
	startLocalSocket(t, reqEP)

	// Mark req-b paired on provider so we can test cross-owner rejection on fetch_chunk.
	provEP.mu.Lock()
	provEP.setIncomingLocked(reqBPeer.Peer, callID)
	provEP.setOutgoingLocked(reqBPeer.Peer, callID, time.Now())
	provEP.mu.Unlock()

	runJob := func(profile string) string {
		off, err := reqEP.request(ctx, Command{Op: "offer", Profile: profile})
		if err != nil {
			t.Fatalf("offer(%s): %v", profile, err)
		}
		res, err := reqEP.request(ctx, Command{Op: "reserve", Job: off.Offer})
		if err != nil || res.Decision.State != compute.Granted {
			t.Fatalf("reserve(%s): %+v, %v", profile, res, err)
		}
		if _, err := reqEP.request(ctx, Command{Op: "start", ID: off.Offer.Request.RequestID, Fence: res.Decision.Fence}); err != nil {
			t.Fatalf("start(%s): %v", profile, err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			st, err := reqEP.request(ctx, Command{Op: "status", ID: off.Offer.Request.RequestID})
			if err != nil {
				t.Fatalf("status(%s): %v", profile, err)
			}
			if st.Decision.State == compute.Released {
				if st.Decision.Reason != "" {
					t.Fatalf("job %s failed: %s", profile, st.Decision.Reason)
				}
				return off.Offer.Request.RequestID
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", profile)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	bigID := runJob("big")
	smallID := runJob("small")

	// Extract verified SHA256 for bigID.
	stBig, err := Call(ctx, reqDir, Command{Op: "status", ID: bigID})
	if err != nil {
		t.Fatal(err)
	}
	refs, err := compute.ParseDetachedFiles(stBig.Decision.Request.Job, stBig.Decision.Result, provPeer.Pins.Builder)
	if err != nil || len(refs) != 1 {
		t.Fatalf("ParseDetachedFiles = %+v, %v", refs, err)
	}

	// Unauthorized fetch_chunk checks:
	// 1) Wrong owner (req-b requesting req-a's valid SHA256).
	if _, err := provEP.provideFetchChunk(ctx, reqBPeer, message{Command: Command{Op: "fetch_chunk", ID: bigID, SHA256: refs[0].SHA256, Offset: 0, Length: 64}}); err == nil || !strings.Contains(err.Error(), "does not belong") {
		t.Fatalf("wrong owner fetch_chunk = %v", err)
	}
	// 2) Unreferenced SHA256 on disk in ArtifactDir.
	if _, err := Call(ctx, reqDir, Command{Op: "fetch_chunk", ID: bigID, SHA256: secretSHA, Offset: 0, Length: 64}); err == nil || !strings.Contains(err.Error(), "not referenced") {
		t.Fatalf("unreferenced SHA256 fetch_chunk = %v", err)
	}
	// 3) Chunk length exceeding DefaultArtifactChunkBytes.
	if _, err := Call(ctx, reqDir, Command{Op: "fetch_chunk", ID: bigID, SHA256: refs[0].SHA256, Offset: 0, Length: compute.DefaultArtifactChunkBytes + 1}); err == nil {
		t.Fatal("oversized fetch_chunk unexpectedly succeeded")
	}
	// 4) Uppercase / traversal SHA256.
	if _, err := Call(ctx, reqDir, Command{Op: "fetch_chunk", ID: bigID, SHA256: strings.ToUpper(refs[0].SHA256), Offset: 0, Length: 16}); err == nil {
		t.Fatal("uppercase SHA256 unexpectedly succeeded")
	}

	// Inline-only job returns empty slice without error.
	inlineDest := filepath.Join(root, "out-inline")
	writtenInline, err := FetchJobArtifacts(ctx, reqCfg, "", smallID, inlineDest)
	if err != nil || len(writtenInline) != 0 {
		t.Fatalf("FetchJobArtifacts(inline) = %v, %v", writtenInline, err)
	}

	// End-to-end FetchJobArtifacts over compute.sock with Portus verification.
	destDir := filepath.Join(root, "out-big")
	written, err := FetchJobArtifacts(ctx, reqCfg, "", bigID, destDir)
	if err != nil || len(written) != 1 {
		t.Fatalf("FetchJobArtifacts(big) = %v, %v", written, err)
	}
	gotBytes, err := os.ReadFile(written[0])
	if err != nil || !bytes.Equal(gotBytes, largePayload) {
		t.Fatalf("fetched artifact mismatch: len=%d want=%d err=%v", len(gotBytes), len(largePayload), err)
	}

	// Resumable fetch after transient chunk failure.
	resumeDest := filepath.Join(root, "out-resume")
	var chunkCalls atomic.Int32
	flakyCall := func(cCtx context.Context, dir string, cmd Command) (Response, error) {
		if cmd.Op == "fetch_chunk" && chunkCalls.Add(1) == 2 {
			return Response{}, errors.New("simulated transient drop")
		}
		return Call(cCtx, dir, cmd)
	}
	if _, err := fetchJobArtifactsWithCall(ctx, reqCfg, "", bigID, resumeDest, portus.Options{}, flakyCall); err == nil {
		t.Fatal("expected first flaky FetchJobArtifacts attempt to fail")
	}
	resumed, err := fetchJobArtifactsWithCall(ctx, reqCfg, "", bigID, resumeDest, portus.Options{}, Call)
	if err != nil || len(resumed) != 1 {
		t.Fatalf("resumed FetchJobArtifacts = %v, %v", resumed, err)
	}
	resumedBytes, err := os.ReadFile(resumed[0])
	if err != nil || !bytes.Equal(resumedBytes, largePayload) {
		t.Fatalf("resumed artifact mismatch: len=%d err=%v", len(resumedBytes), err)
	}

	// Symlink destination directory must be rejected.
	realTarget := filepath.Join(root, "real-dest")
	makePrivateDir(t, realTarget)
	linkDest := filepath.Join(root, "link-dest")
	if err := os.Symlink(realTarget, linkDest); err != nil {
		t.Fatal(err)
	}
	if _, err := FetchJobArtifacts(ctx, reqCfg, "", bigID, linkDest); err == nil {
		t.Fatal("FetchJobArtifacts accepted symlink destDir")
	}
}

func TestReciprocityReserveCommitReleaseExceeded(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)
	root := evalTempDir(t)

	kReq, reqPeer := makeTestPeer(t, "req-r", "a", "1")
	kProv, provPeer := makeTestPeer(t, "prov-r", "b", "2")

	reqDir := filepath.Join(root, "req-state")
	provDir := filepath.Join(root, "prov-state")
	provWSRoot := filepath.Join(root, "prov-jobs")
	for _, d := range []string{reqDir, provDir, provWSRoot} {
		makePrivateDir(t, d)
	}

	pReq := makeExtProfile(t, root, "local", 100, 1024, 60, []string{"out/a.txt"}, nil)
	pProv := makeExtProfile(t, root, "paid-slot", 50, 512, 60, []string{"out/a.txt"}, nil)
	pProv.Spec.TimeoutSeconds = 10 // Cost with BasePerSec=1 is 10, while MaxCharge=60.

	pol := &compute.ReciprocityPolicy{LocalCreditLimit: 100, PeerCreditLimit: 100, Resource: "compute"}
	reqCfg := Config{
		Dir:                reqDir,
		Machine:            fabrica.Machine{ID: "req-r", CPUMilli: 1000, MemoryMiB: 1024},
		Profile:            pReq,
		DefaultReciprocity: pol,
		Peers:              []PeerConfig{provPeer},
		Enabled:            true,
	}
	provCfg := Config{
		Dir:                provDir,
		WorkspaceRoot:      provWSRoot,
		MaxConcurrent:      2,
		Machine:            fabrica.Machine{ID: "prov-r", CPUMilli: 1000, MemoryMiB: 1024, Cost: fabrica.CostModel{BasePerSec: 1}},
		Profiles:           []compute.Profile{pProv},
		DefaultReciprocity: pol,
		Peers:              []PeerConfig{reqPeer},
		Enabled:            true,
	}

	factory := func(pub ed25519.PublicKey) func(leaseworker.Spec) (compute.Runner, error) {
		return func(s leaseworker.Spec) (compute.Runner, error) {
			return &fakeExchangeRunner{spec: s, pub: pub}, nil
		}
	}
	reqEP, provEP, _ := setupPairedInMemory(t, now, reqCfg, kReq, factory(reqPeer.Pins.Grant), provCfg, kProv, factory(provPeer.Pins.Grant))

	getBal := func(ep *endpoint, peer string) compute.ReciprocityBalance {
		t.Helper()
		resp, err := ep.request(ctx, Command{Op: "balances", Peer: peer})
		if err != nil || len(resp.Balances) != 1 {
			t.Fatalf("balances(%s, %s) = %+v, %v", ep.config.Machine.ID, peer, resp, err)
		}
		return resp.Balances[0]
	}

	// Initial balance: 100/100.
	b0 := getBal(provEP, "req-r")
	if b0.LocalAvailable != 100 || b0.PeerAvailable != 100 || b0.Reserved != 0 {
		t.Fatalf("initial balance = %+v", b0)
	}

	// Job 1 reserves 60 credits.
	off1, err := reqEP.request(ctx, Command{Op: "offer"})
	if err != nil {
		t.Fatal(err)
	}
	res1, err := reqEP.request(ctx, Command{Op: "reserve", Job: off1.Offer})
	if err != nil || res1.Decision.State != compute.Granted || res1.Receipt == nil {
		t.Fatalf("reserve(1) = %+v, %v", res1, err)
	}
	b1 := getBal(provEP, "req-r")
	if b1.PeerAvailable != 40 || b1.Reserved != 60 {
		t.Fatalf("after reserve(1): %+v", b1)
	}

	// Replay reserve(1) is idempotent and does not double-reserve.
	if _, err := reqEP.request(ctx, Command{Op: "reserve", Job: off1.Offer}); err != nil {
		t.Fatalf("replay reserve(1): %v", err)
	}
	if bReplay := getBal(provEP, "req-r"); bReplay.PeerAvailable != 40 || bReplay.Reserved != 60 {
		t.Fatalf("after replay reserve(1): %+v", bReplay)
	}

	// Job 2 needs 60 > 40 remaining -> ErrCreditExceeded (and no Fabrica hold).
	off2, err := reqEP.request(ctx, Command{Op: "offer"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reqEP.request(ctx, Command{Op: "reserve", Job: off2.Offer}); err == nil || !strings.Contains(err.Error(), compute.ErrCreditExceeded.Error()) {
		t.Fatalf("expected ErrCreditExceeded, got %v", err)
	}
	if active, err := provEP.ledger.Active(ctx); err != nil || len(active) != 1 {
		t.Fatalf("expected 1 active hold after credit rejection, got %d, %v", len(active), err)
	}

	// Complete Job 1: OnSettle commits cost=10 and reclaims 50 -> 110 local / 90 peer.
	if _, err := reqEP.request(ctx, Command{Op: "start", ID: off1.Offer.Request.RequestID, Fence: res1.Decision.Fence}); err != nil {
		t.Fatalf("start(1): %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, err := reqEP.request(ctx, Command{Op: "status", ID: off1.Offer.Request.RequestID})
		if err != nil {
			t.Fatal(err)
		}
		if st.Decision.State == compute.Released {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for job 1")
		}
		time.Sleep(15 * time.Millisecond)
	}
	// Verify OnSettle settled provider balance and RecordRemoteSettlement updated requester balance.
	bProvAfter := getBal(provEP, "req-r")
	if bProvAfter.LocalAvailable != 110 || bProvAfter.PeerAvailable != 90 || bProvAfter.Reserved != 0 {
		t.Fatalf("provider balance after commit = %+v", bProvAfter)
	}
	bReqAfter := getBal(reqEP, "prov-r")
	if bReqAfter.LocalAvailable != 90 || bReqAfter.PeerAvailable != 110 {
		t.Fatalf("requester balance after RecordRemoteSettlement = %+v", bReqAfter)
	}
	// Polling status again is idempotent on requester ledger.
	if _, err := reqEP.request(ctx, Command{Op: "status", ID: off1.Offer.Request.RequestID}); err != nil {
		t.Fatal(err)
	}
	if bReqReplay := getBal(reqEP, "prov-r"); bReqReplay.LocalAvailable != 90 {
		t.Fatalf("requester balance changed on status replay: %+v", bReqReplay)
	}

	// Job 3 reserved then released before start -> full 60 reclaimed back to 90.
	off3, err := reqEP.request(ctx, Command{Op: "offer"})
	if err != nil {
		t.Fatal(err)
	}
	if res3, err := reqEP.request(ctx, Command{Op: "reserve", Job: off3.Offer}); err != nil || res3.Decision.State != compute.Granted {
		t.Fatalf("reserve(3) = %+v, %v", res3, err)
	}
	if _, err := reqEP.request(ctx, Command{Op: "release", ID: off3.Offer.Request.RequestID}); err != nil {
		t.Fatalf("release(3): %v", err)
	}
	if bRel := getBal(provEP, "req-r"); bRel.PeerAvailable != 90 || bRel.Reserved != 0 {
		t.Fatalf("provider balance after release = %+v", bRel)
	}

	// Job denied by Fabrica capacity (0 free CPU) must immediately release its reciprocity escrow.
	capDir := filepath.Join(root, "cap-prov")
	capWSRoot := filepath.Join(root, "cap-jobs")
	makePrivateDir(t, capDir)
	makePrivateDir(t, capWSRoot)
	pCap := makeExtProfile(t, root, "cap-slot", 100, 1024, 25, []string{"out/a.txt"}, nil)
	pCap.Spec.TimeoutSeconds = 5 // Cost=5 <= MaxCharge=25.
	capPol := &compute.ReciprocityPolicy{LocalCreditLimit: 100, PeerCreditLimit: 100, Resource: "compute"}
	kCapReq, capReqPeer := makeTestPeer(t, "cap-req", "e", "5")
	kCapProv, capProvPeer := makeTestPeer(t, "cap-prov", "f", "6")
	capReqDir := filepath.Join(root, "cap-req")
	makePrivateDir(t, capReqDir)
	capReqCfg := Config{
		Dir: capReqDir, Machine: fabrica.Machine{ID: "cap-req", CPUMilli: 1000, MemoryMiB: 1024},
		Profile: makeExtProfile(t, root, "cap-local", 100, 1024, 25, []string{"out/a.txt"}, nil),
		Peers:   []PeerConfig{capProvPeer}, Enabled: true,
	}
	capProvCfg := Config{
		Dir: capDir, WorkspaceRoot: capWSRoot, MaxConcurrent: 2,
		Machine:            fabrica.Machine{ID: "cap-prov", CPUMilli: 1000, MemoryMiB: 1024, Cost: fabrica.CostModel{BasePerSec: 1}},
		Profiles:           []compute.Profile{pCap},
		DefaultReciprocity: capPol,
		Peers:              []PeerConfig{capReqPeer},
		Enabled:            true,
	}
	capReqEP, capProvEP, _ := setupPairedInMemory(t, now, capReqCfg, kCapReq, factory(capReqPeer.Pins.Grant), capProvCfg, kCapProv, factory(capProvPeer.Pins.Grant))
	co1, err := capReqEP.request(ctx, Command{Op: "offer"})
	if err != nil {
		t.Fatal(err)
	}
	co2, err := capReqEP.request(ctx, Command{Op: "offer"})
	if err != nil {
		t.Fatal(err)
	}
	if cr1, err := capReqEP.request(ctx, Command{Op: "reserve", Job: co1.Offer}); err != nil || cr1.Decision.State != compute.Granted {
		t.Fatalf("cap reserve(1) = %+v, %v", cr1, err)
	}
	if cr2, err := capReqEP.request(ctx, Command{Op: "reserve", Job: co2.Offer}); err != nil || cr2.Decision.State != compute.Denied {
		t.Fatalf("cap reserve(2) = %+v, %v, want Denied", cr2, err)
	}
	if bCap := getBal(capProvEP, "cap-req"); bCap.PeerAvailable != 75 || bCap.Reserved != 25 {
		t.Fatalf("reciprocity escrow leaked on Fabrica denial: %+v", bCap)
	}
}

func TestAutoPeerSelection(t *testing.T) {
	ctx := t.Context()
	root := evalTempDir(t)
	now := time.Now().UTC().Truncate(time.Second)

	kHub, _ := makeTestPeer(t, "hub", "0", "0")
	_, pA := makeTestPeer(t, "peer-a", "a", "1")
	_, pB := makeTestPeer(t, "peer-b", "b", "2")
	kC, pC := makeTestPeer(t, "peer-c", "c", "3")
	kD, pD := makeTestPeer(t, "peer-d", "d", "4")

	pC.Reciprocity = &compute.ReciprocityPolicy{LocalCreditLimit: 0, PeerCreditLimit: 100} // credit exhausted!
	pD.Reciprocity = &compute.ReciprocityPolicy{LocalCreditLimit: 200, PeerCreditLimit: 100}

	hubDir := filepath.Join(root, "hub")
	makePrivateDir(t, hubDir)
	hubProf := makeExtProfile(t, root, "local", 100, 1024, 0, []string{"out/a.txt"}, nil)
	hubCfg := Config{
		Dir:     hubDir,
		Machine: fabrica.Machine{ID: "hub", CPUMilli: 1000, MemoryMiB: 1024, Labels: map[string]string{"isolation": compute.Cooperative}},
		Profile: hubProf,
		Peers:   []PeerConfig{pA, pB, pC, pD},
		Enabled: true,
	}
	l, err := compute.OpenLedger(compute.LedgerConfig{Path: filepath.Join(hubDir, "provider.sqlite"), Machine: hubCfg.Machine, Key: kHub.Grant})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	hub, err := newConfiguredEndpoint(ctx, nil, hubCfg, kHub, l, &fakeExchangeRunner{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hub.authority.Shutdown(ctx) }()
	hub.clock = func() time.Time { return now }

	quotes := map[string]compute.Quote{
		pB.Peer: {
			Provider: "peer-b", FreeCPU: 4000, FreeMemory: 8192, TotalSlots: 4, FreeSlots: 4,
			Expires:  now.Add(time.Minute),
			Profiles: []compute.ProfileQuote{{Name: "cpu-only", CPUMilli: 500, MemoryMiB: 512}},
		},
		pC.Peer: {
			Provider: "peer-c", FreeCPU: 4000, FreeMemory: 8192, TotalSlots: 4, FreeSlots: 4,
			Expires:  now.Add(time.Minute),
			Profiles: []compute.ProfileQuote{{Name: "gpu", CPUMilli: 1000, MemoryMiB: 1024, MaxCharge: 50}},
		},
		pD.Peer: {
			Provider: "peer-d", FreeCPU: 2000, FreeMemory: 4096, TotalSlots: 2, FreeSlots: 2,
			Expires:  now.Add(time.Minute),
			Profiles: []compute.ProfileQuote{{Name: "gpu", CPUMilli: 1000, MemoryMiB: 1024, MaxCharge: 50}},
		},
	}
	hub.circuitForFn = func(peer string) (comlinkbridge.Carrier, string, error) {
		if peer == pA.Peer {
			return nil, "", errUnavailable
		}
		return nil, "call-" + peer[:4], nil
	}
	hub.quoteForFn = func(peer string) (compute.Quote, bool) {
		q, ok := quotes[peer]
		return q, ok
	}
	hub.mu.Lock()
	for _, pc := range []PeerConfig{pB, pC, pD} {
		cid := "call-" + pc.Peer[:4]
		hub.setIncomingLocked(pc.Peer, cid)
		hub.setOutgoingLocked(pc.Peer, cid, time.Now())
	}
	hub.mu.Unlock()

	// Wire offer handler for peer-c and peer-d.
	keyByPeer := map[string]secrets{pC.Peer: kC, pD.Peer: kD}
	partyByPeer := map[string]string{pC.Peer: "peer-c", pD.Peer: "peer-d"}
	hub.rpcFn = func(_ context.Context, peer string, payload []byte) ([]byte, error) {
		var m message
		if err := decode(payload, &m); err != nil {
			return nil, err
		}
		k := keyByPeer[peer]
		j := compute.Job{
			Request: fabrica.ReserveRequest{
				RequestID: strings.Repeat("9", 32), Owner: "hub", AllowedMachines: []string{partyByPeer[peer]},
				CPUMilli: 1000, MemoryMiB: 1024, DurationSeconds: 30, MaxBudget: 50,
			},
			TaskID: nex.Hash("compute/auto"), Generation: 1, Provider: partyByPeer[peer],
			Profile: m.Profile, Isolation: compute.Cooperative, ProfileDigest: strings.Repeat("1", 64),
			Outputs: []string{"out/a.txt"}, MaxCharge: 50, Deadline: now.Add(time.Minute),
		}
		proof, _ := offerProofPayload("call-"+peer[:4], m.ID, j)
		return json.Marshal(Response{Offer: &j, Proof: ed25519.Sign(k.Grant, proof)})
	}

	// peer-a offline, peer-b lacks "gpu", peer-c credit-exhausted -> picks peer-d!
	avail, err := hub.request(ctx, Command{Op: "availability", Peer: "auto", Profile: "gpu"})
	if err != nil || !avail.Available || avail.SelectedPeer != "peer-d" {
		t.Fatalf("auto availability(gpu) = %+v, %v", avail, err)
	}
	off, err := hub.request(ctx, Command{Op: "offer", Peer: "auto", Profile: "gpu"})
	if err != nil || off.SelectedPeer != "peer-d" || off.Offer.Provider != "peer-d" {
		t.Fatalf("auto offer(gpu) = %+v, %v", off, err)
	}

	// When peer-d has 0 free slots, no peer matches -> clear error.
	qD := quotes[pD.Peer]
	qD.FreeSlots = 0
	quotes[pD.Peer] = qD
	if _, err := hub.request(ctx, Command{Op: "availability", Peer: "auto", Profile: "gpu"}); err == nil || !strings.Contains(err.Error(), "no eligible compute peer matched") {
		t.Fatalf("expected clear no-match error, got %v", err)
	}

	// Deterministic lexicographic tie-break when two non-exhausted peers have identical scores.
	hub.config.Peers[2].Reciprocity = nil // ignore reciprocity for peer-c
	hub.config.Peers[3].Reciprocity = nil // ignore reciprocity for peer-d
	quotes[pC.Peer] = compute.Quote{
		Provider: "peer-c", FreeCPU: 2000, FreeMemory: 4096, TotalSlots: 2, FreeSlots: 2,
		Expires:  now.Add(time.Minute),
		Profiles: []compute.ProfileQuote{{Name: "gpu", CPUMilli: 1000, MemoryMiB: 1024}},
	}
	quotes[pD.Peer] = compute.Quote{
		Provider: "peer-d", FreeCPU: 2000, FreeMemory: 4096, TotalSlots: 2, FreeSlots: 2,
		Expires:  now.Add(time.Minute),
		Profiles: []compute.ProfileQuote{{Name: "gpu", CPUMilli: 1000, MemoryMiB: 1024}},
	}
	tie, err := hub.request(ctx, Command{Op: "availability", Peer: "auto", Profile: "gpu"})
	if err != nil || tie.SelectedPeer != "peer-c" {
		t.Fatalf("expected deterministic tie-break peer-c, got %+v, %v", tie, err)
	}

	// Auto not supported for status.
	if _, err := hub.request(ctx, Command{Op: "status", Peer: "auto", ID: "x"}); err == nil {
		t.Fatal("expected auto peer rejection on status")
	}
}

func TestOnboardingHelpers(t *testing.T) {
	root := evalTempDir(t)
	baseDir := filepath.Join(root, "node-init")
	artDir := filepath.Join(baseDir, "artifacts")

	credStore := make(map[string]Pins)
	fakeKeygen := func(partyID, cred string) (Pins, error) {
		k, err := newKeys(partyID)
		if err != nil {
			return Pins{}, err
		}
		pub, err := k.public()
		if err != nil {
			return Pins{}, err
		}
		if runtime.GOOS == "linux" && filepath.IsAbs(cred) {
			raw, _ := json.Marshal(k)
			if err := os.WriteFile(cred, raw, 0o600); err != nil {
				return Pins{}, err
			}
		}
		credStore[cred] = pub
		return pub, nil
	}
	fakePubPins := func(cred string) (Pins, error) {
		p, ok := credStore[cred]
		if !ok {
			return Pins{}, errors.New("missing")
		}
		return p, nil
	}

	res, err := initConfigWithKeygen(InitOptions{
		BaseDir:       baseDir,
		MachineID:     "alpha",
		CPUMilli:      2000,
		MemoryMiB:     2048,
		MaxConcurrent: 2,
		ProfileName:   "build",
		Command:       []string{"/bin/sh", "-ec", "SECRET_TOKEN=xyz echo hi > out/res.txt"},
		Outputs:       []string{"out/res.txt"},
		ArtifactDir:   artDir,
	}, fakeKeygen, fakePubPins)
	if err != nil {
		t.Fatalf("InitConfig: %v", err)
	}
	if res.Config.Enabled {
		t.Fatal("InitConfig must set enabled:false")
	}
	if len(res.DaemonID) != 64 || !res.Pins.valid() || res.Config.MaxConcurrent != 2 || res.Config.WorkspaceRoot == "" {
		t.Fatalf("unexpected InitResult: %+v", res)
	}
	for _, d := range []string{baseDir, res.Config.Dir, res.Config.WorkspaceRoot, artDir} {
		st, err := os.Stat(d)
		if err != nil || !st.IsDir() || st.Mode().Perm() != 0o700 {
			t.Fatalf("dir %q mode=%v err=%v, want 0700", d, st.Mode().Perm(), err)
		}
	}
	for _, f := range []string{res.ConfigPath, res.DaemonKeyPath} {
		st, err := os.Lstat(f)
		if err != nil || !st.Mode().IsRegular() || st.Mode().Perm() != 0o600 {
			t.Fatalf("file %q mode=%v err=%v, want 0600", f, st.Mode().Perm(), err)
		}
	}
	// Load succeeds right after InitConfig (even with 0 peers because enabled:false).
	loaded, err := Load(res.ConfigPath)
	if err != nil || loaded.Machine.ID != "alpha" || loaded.Enabled || len(loaded.AllPeers()) != 0 {
		t.Fatalf("Load after InitConfig = %+v, %v", loaded, err)
	}

	// Re-running without Force fails; with Force preserves credential and daemon ID.
	if _, err := initConfigWithKeygen(InitOptions{BaseDir: baseDir, MachineID: "alpha"}, fakeKeygen, fakePubPins); err == nil {
		t.Fatal("InitConfig without Force overwrote existing config")
	}
	res2, err := initConfigWithKeygen(InitOptions{BaseDir: baseDir, MachineID: "alpha", Force: true}, fakeKeygen, fakePubPins)
	if err != nil || res2.DaemonID != res.DaemonID || !bytes.Equal(res2.Pins.Grant, res.Pins.Grant) {
		t.Fatalf("InitConfig(Force) changed identity: %+v vs %+v, err=%v", res2, res, err)
	}

	// BuildPeerCard is strictly public-only.
	selfNum := strings.Repeat("a", 128)
	card, err := BuildPeerCard(res.Config, selfNum, res.DaemonID, res.Pins)
	if err != nil {
		t.Fatalf("BuildPeerCard: %v", err)
	}
	if card.Schema != PeerCardSchema || card.PartyID != "alpha" || len(card.Profiles) != 1 || card.Profiles[0].Name != "build" {
		t.Fatalf("unexpected PeerCard: %+v", card)
	}
	cardJSON, _ := json.Marshal(card)
	for _, leak := range []string{"SECRET_TOKEN", res.Config.Dir, res.Config.Credential, res.Config.Profiles[0].Spec.Workspace} {
		if strings.Contains(string(cardJSON), leak) {
			t.Fatalf("PeerCard leaked private string %q: %s", leak, cardJSON)
		}
	}

	// Reject self card, invalid schema, and symlink target.
	if _, err := AddPeerToConfig(res.ConfigPath, card, nil); err == nil {
		t.Fatal("AddPeerToConfig accepted self card")
	}
	_, peerB := makeTestPeer(t, "beta", "b", "2")
	cardB := PeerCard{Schema: PeerCardSchema, PartyID: "beta", Peer: peerB.Peer, DaemonID: peerB.DaemonID, Pins: peerB.Pins}
	badSchema := cardB
	badSchema.Schema = "wrong/v1"
	if _, err := AddPeerToConfig(res.ConfigPath, badSchema, nil); err == nil {
		t.Fatal("AddPeerToConfig accepted wrong schema")
	}
	linkCfg := filepath.Join(root, "link-provider.json")
	if err := os.Symlink(res.ConfigPath, linkCfg); err != nil {
		t.Fatal(err)
	}
	if _, err := AddPeerToConfig(linkCfg, cardB, nil); err == nil {
		t.Fatal("AddPeerToConfig followed symlink configPath")
	}

	// Add beta to initialized config.
	updated, err := AddPeerToConfig(res.ConfigPath, cardB, &compute.ReciprocityPolicy{LocalCreditLimit: 50, PeerCreditLimit: 50})
	if err != nil || len(updated.Peers) != 1 || updated.Peers[0].Pins.Party.PartyID != "beta" || updated.Enabled {
		t.Fatalf("AddPeerToConfig(beta) = %+v, %v", updated, err)
	}
	if st, err := os.Lstat(res.ConfigPath); err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("config permissions changed after AddPeerToConfig: %v, %v", st, err)
	}
	// Duplicate rejected.
	if _, err := AddPeerToConfig(res.ConfigPath, cardB, nil); err == nil {
		t.Fatal("AddPeerToConfig accepted duplicate peer")
	}

	// Legacy single-peer migration to peers[].
	legacyDir := filepath.Join(root, "legacy-state")
	makePrivateDir(t, legacyDir)
	legacyProf := makeExtProfile(t, root, "legacy", 100, 1024, 0, []string{"out/a.txt"}, nil)
	_, peerG := makeTestPeer(t, "gamma", "c", "3")
	legacyCfg := Config{
		Dir:        legacyDir,
		Credential: filepath.Join(legacyDir, "cred"),
		Machine:    fabrica.Machine{ID: "legacy-host", CPUMilli: 1000, MemoryMiB: 1024},
		Profile:    legacyProf,
		Peer:       peerB.Peer,
		DaemonID:   peerB.DaemonID,
		Pins:       peerB.Pins,
		Enabled:    true,
	}
	legacyPath := filepath.Join(root, "legacy.json")
	rawLegacy, _ := marshalConfigJSON(legacyCfg)
	if err := os.WriteFile(legacyPath, rawLegacy, 0o600); err != nil {
		t.Fatal(err)
	}
	cardG := PeerCard{Schema: PeerCardSchema, PartyID: "gamma", Peer: peerG.Peer, DaemonID: peerG.DaemonID, Pins: peerG.Pins}
	migrated, err := AddPeerToConfig(legacyPath, cardG, nil)
	if err != nil {
		t.Fatalf("AddPeerToConfig(legacy migrate): %v", err)
	}
	if migrated.Peer != "" || migrated.DaemonID != "" || len(migrated.Peers) != 2 || !migrated.Enabled {
		t.Fatalf("legacy migration failed: %+v", migrated)
	}
	if _, err := Load(legacyPath); err != nil {
		t.Fatalf("Load(migrated legacy.json): %v", err)
	}
}

func TestBoundRemoteSettlementReceiptValidation(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Second)
	root := evalTempDir(t)

	kReq, reqPeer := makeTestPeer(t, "req-sec", "a", "1")
	kProv, provPeer := makeTestPeer(t, "prov-sec", "b", "2")
	kRogue, _ := makeTestPeer(t, "rogue", "f", "9")

	reqDir := filepath.Join(root, "req-state")
	provDir := filepath.Join(root, "prov-state")
	provWSRoot := filepath.Join(root, "prov-jobs")
	for _, d := range []string{reqDir, provDir, provWSRoot} {
		makePrivateDir(t, d)
	}
	pReq := makeExtProfile(t, root, "local", 100, 1024, 60, []string{"out/a.txt"}, nil)
	pProv := makeExtProfile(t, root, "paid", 100, 1024, 60, []string{"out/a.txt"}, nil)
	pProv.Spec.TimeoutSeconds = 10 // Cost=10 <= MaxCharge=60.
	pol := &compute.ReciprocityPolicy{LocalCreditLimit: 100, PeerCreditLimit: 100, Resource: "compute"}

	reqCfg := Config{
		Dir: reqDir, Machine: fabrica.Machine{ID: "req-sec", CPUMilli: 1000, MemoryMiB: 1024},
		Profile: pReq, DefaultReciprocity: pol, Peers: []PeerConfig{provPeer}, Enabled: true,
	}
	provCfg := Config{
		Dir: provDir, WorkspaceRoot: provWSRoot, MaxConcurrent: 1,
		Machine:            fabrica.Machine{ID: "prov-sec", CPUMilli: 1000, MemoryMiB: 1024, Cost: fabrica.CostModel{BasePerSec: 1}},
		Profiles:           []compute.Profile{pProv},
		DefaultReciprocity: pol,
		Peers:              []PeerConfig{reqPeer},
		Enabled:            true,
	}
	factory := func(pub ed25519.PublicKey) func(leaseworker.Spec) (compute.Runner, error) {
		return func(s leaseworker.Spec) (compute.Runner, error) {
			return &fakeExchangeRunner{spec: s, pub: pub}, nil
		}
	}
	reqEP, provEP, _ := setupPairedInMemory(t, now, reqCfg, kReq, factory(reqPeer.Pins.Grant), provCfg, kProv, factory(provPeer.Pins.Grant))

	off, err := reqEP.request(ctx, Command{Op: "offer"})
	if err != nil {
		t.Fatal(err)
	}
	res, err := reqEP.request(ctx, Command{Op: "reserve", Job: off.Offer})
	if err != nil || res.Decision.State != compute.Granted {
		t.Fatalf("reserve: %+v, %v", res, err)
	}
	reqID := off.Offer.Request.RequestID
	if _, err := reqEP.request(ctx, Command{Op: "start", ID: reqID, Fence: res.Decision.Fence}); err != nil {
		t.Fatalf("start: %v", err)
	}

	// Poll provider ledger directly so checkDecision has NOT settled on reqEP yet.
	var released compute.Decision
	deadline := time.Now().Add(5 * time.Second)
	for {
		d, err := provEP.ledger.Status(ctx, reqID)
		if err != nil {
			t.Fatal(err)
		}
		if d.State == compute.Released {
			released = d
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for provider release")
		}
		time.Sleep(15 * time.Millisecond)
	}
	validReceipt, ok := provEP.settleReciprocity(ctx, released)
	if !ok || len(validReceipt.Receipts) == 0 {
		t.Fatal("expected valid provider settlement receipt")
	}

	netID := validReceipt.Receipts[0].Receipt.NetworkID
	resID := validReceipt.Receipts[0].Receipt.ResourceID
	signSR := func(key ed25519.PrivateKey, r chargeledger.ScopeReceipt) chargeledger.SignedScopeReceipt {
		sr, err := chargeledger.SignScopeReceipt(r, key)
		if err != nil {
			t.Fatal(err)
		}
		return sr
	}

	msg := message{Command: Command{Op: "status", ID: reqID}}
	badReceipts := []struct {
		name string
		rcpt compute.BilateralReceipt
	}{
		{
			name: "pattern_b_direct_transfer",
			rcpt: compute.BilateralReceipt{Receipts: []chargeledger.SignedScopeReceipt{
				signSR(kProv.Grant, chargeledger.ScopeReceipt{Seq: 1, NetworkID: netID, ResourceID: resID, Action: chargeledger.ScopeTransfer, FromScope: "req-sec", ToScope: "prov-sec", Amount: 10}),
			}},
		},
		{
			name: "wrong_escrow_request_id",
			rcpt: compute.BilateralReceipt{Receipts: []chargeledger.SignedScopeReceipt{
				signSR(kProv.Grant, chargeledger.ScopeReceipt{Seq: 1, NetworkID: netID, ResourceID: resID, Action: chargeledger.ScopeTransfer, FromScope: "escrow:other-job", ToScope: "prov-sec", Amount: 10}),
			}},
		},
		{
			name: "overcharge_amount",
			rcpt: compute.BilateralReceipt{Receipts: []chargeledger.SignedScopeReceipt{
				signSR(kProv.Grant, chargeledger.ScopeReceipt{Seq: 1, NetworkID: netID, ResourceID: resID, Action: chargeledger.ScopeTransfer, FromScope: "escrow:" + reqID, ToScope: "prov-sec", Amount: 25}),
			}},
		},
		{
			name: "consumed_plus_reclaimed_exceeds_max_charge",
			rcpt: compute.BilateralReceipt{Receipts: []chargeledger.SignedScopeReceipt{
				signSR(kProv.Grant, chargeledger.ScopeReceipt{Seq: 1, NetworkID: netID, ResourceID: resID, Action: chargeledger.ScopeTransfer, FromScope: "escrow:" + reqID, ToScope: "prov-sec", Amount: 10}),
				signSR(kProv.Grant, chargeledger.ScopeReceipt{Seq: 2, NetworkID: netID, ResourceID: resID, Action: chargeledger.ScopeReclaim, FromScope: "escrow:" + reqID, ToScope: "req-sec", Amount: 55}),
			}},
		},
		{
			name: "unexpected_countersignature",
			rcpt: compute.BilateralReceipt{
				Receipts:         slices.Clone(validReceipt.Receipts),
				CounterSigner:    "forged",
				CounterSignature: bytes.Repeat([]byte{0x01}, ed25519.SignatureSize),
			},
		},
		{
			name: "rogue_signer",
			rcpt: compute.BilateralReceipt{Receipts: []chargeledger.SignedScopeReceipt{
				signSR(kRogue.Grant, validReceipt.Receipts[0].Receipt),
			}},
		},
	}
	for _, tc := range badReceipts {
		t.Run(tc.name, func(t *testing.T) {
			rc := tc.rcpt
			if _, err := reqEP.checkDecision(ctx, provPeer, msg, Response{Decision: &released, Receipt: &rc}); err == nil {
				t.Fatalf("checkDecision unexpectedly accepted %s", tc.name)
			}
		})
	}

	// Balance must remain untouched at 100 after all rejected receipts.
	bal, err := reqEP.reciprocity.Balance(ctx, "prov-sec")
	if err != nil || bal.LocalAvailable != 100 {
		t.Fatalf("balance mutated after rejected receipts: %+v, %v", bal, err)
	}

	// Tampered reserve receipt on Granted decision rejected.
	badReserve := compute.BilateralReceipt{Receipts: []chargeledger.SignedScopeReceipt{
		signSR(kProv.Grant, chargeledger.ScopeReceipt{Seq: 1, NetworkID: netID, ResourceID: resID, Action: chargeledger.ScopeTransfer, FromScope: "req-sec", ToScope: "escrow:wrong", Amount: 60}),
	}}
	if _, err := reqEP.checkDecision(ctx, provPeer, message{Command: Command{Op: "reserve", ID: reqID}}, Response{Decision: res.Decision, Receipt: &badReserve}); err == nil {
		t.Fatal("checkDecision accepted wrong-escrow reserve receipt")
	}

	// Valid receipt settles once (100 -> 90); exact replay is idempotent (stays 90).
	rc1 := validReceipt
	if _, err := reqEP.checkDecision(ctx, provPeer, msg, Response{Decision: &released, Receipt: &rc1}); err != nil {
		t.Fatalf("checkDecision(valid): %v", err)
	}
	rc1Replay := validReceipt
	if _, err := reqEP.checkDecision(ctx, provPeer, msg, Response{Decision: &released, Receipt: &rc1Replay}); err != nil {
		t.Fatalf("checkDecision(valid replay): %v", err)
	}
	bal, _ = reqEP.reciprocity.Balance(ctx, "prov-sec")
	if bal.LocalAvailable != 90 {
		t.Fatalf("balance after valid settlement + replay = %d, want 90", bal.LocalAvailable)
	}

	// Second differently-sequenced receipt for the same (peer, request_id) must be rejected.
	r2Raw := validReceipt.Receipts[0].Receipt
	r2Raw.Seq += 100
	rc2 := compute.BilateralReceipt{Receipts: []chargeledger.SignedScopeReceipt{signSR(kProv.Grant, r2Raw)}}
	if _, err := reqEP.checkDecision(ctx, provPeer, msg, Response{Decision: &released, Receipt: &rc2}); !errors.Is(err, compute.ErrCreditConflict) {
		t.Fatalf("expected ErrCreditConflict for different-Seq replay, got %v", err)
	}

	// Guard persists across restart against the same SQLite DB.
	reqEP2, err := newConfiguredEndpoint(ctx, nil, reqCfg, kReq, reqEP.ledger, nil, factory(reqPeer.Pins.Grant))
	if err != nil {
		t.Fatalf("restart reqEP2: %v", err)
	}
	defer func() { _ = reqEP2.authority.Shutdown(ctx) }()
	if _, err := reqEP2.checkDecision(ctx, provPeer, msg, Response{Decision: &released, Receipt: &rc2}); !errors.Is(err, compute.ErrCreditConflict) {
		t.Fatalf("expected ErrCreditConflict after restart, got %v", err)
	}
	rc1After := validReceipt
	if _, err := reqEP2.checkDecision(ctx, provPeer, msg, Response{Decision: &released, Receipt: &rc1After}); err != nil {
		t.Fatalf("expected idempotent valid replay after restart, got %v", err)
	}
	bal, _ = reqEP2.reciprocity.Balance(ctx, "prov-sec")
	if bal.LocalAvailable != 90 {
		t.Fatalf("balance after restart replay = %d, want 90", bal.LocalAvailable)
	}

	// Without reciprocity configured, unverified receipt is stripped rather than returned.
	noRecipEP := &endpoint{config: Config{Machine: reqCfg.Machine}, keys: kReq}
	rcStrip := badReceipts[0].rcpt
	gotNoRecip, err := noRecipEP.checkDecision(ctx, provPeer, msg, Response{Decision: &released, Receipt: &rcStrip})
	if err != nil || gotNoRecip.Receipt != nil {
		t.Fatalf("expected nil stripped receipt without reciprocity, got %+v, %v", gotNoRecip.Receipt, err)
	}
}

func TestConcurrentReserveAndCanceledRollback(t *testing.T) {
	makeSignedReq := func(t *testing.T, j compute.Job, kReq, kProv secrets, reqPeer, provPeer PeerConfig) compute.Request {
		t.Helper()
		a1, err := compute.Approve(j, kReq.Party)
		if err != nil {
			t.Fatal(err)
		}
		a2, err := compute.Approve(j, kProv.Party)
		if err != nil {
			t.Fatal(err)
		}
		pins := map[string]string{
			reqPeer.Pins.Party.PartyID:  reqPeer.Pins.Party.PublicKey,
			provPeer.Pins.Party.PartyID: provPeer.Pins.Party.PublicKey,
		}
		agr, err := compute.Bind(j, []pactum.Approval{a1, a2}, pins)
		if err != nil {
			t.Fatal(err)
		}
		return compute.Request{Job: j, Agreement: agr, ProtocolID: strings.Repeat("7", 64)}
	}

	newPair := func(t *testing.T) (*endpoint, secrets, secrets, PeerConfig, PeerConfig) {
		t.Helper()
		root := evalTempDir(t)
		now := time.Now().UTC().Truncate(time.Second)
		kReq, reqPeer := makeTestPeer(t, "req-cr", "a", "1")
		kProv, provPeer := makeTestPeer(t, "prov-cr", "b", "2")
		reqDir := filepath.Join(root, "req")
		provDir := filepath.Join(root, "prov")
		provWSRoot := filepath.Join(root, "jobs")
		for _, d := range []string{reqDir, provDir, provWSRoot} {
			makePrivateDir(t, d)
		}
		pProv := makeExtProfile(t, root, "paid", 100, 1024, 60, []string{"out/a.txt"}, nil)
		pProv.Spec.TimeoutSeconds = 10
		pol := &compute.ReciprocityPolicy{LocalCreditLimit: 100, PeerCreditLimit: 100, Resource: "compute"}
		reqCfg := Config{
			Dir: reqDir, Machine: fabrica.Machine{ID: "req-cr", CPUMilli: 1000, MemoryMiB: 1024},
			Profile: makeExtProfile(t, root, "local", 100, 1024, 60, []string{"out/a.txt"}, nil),
			Peers:   []PeerConfig{provPeer}, Enabled: true,
		}
		provCfg := Config{
			Dir: provDir, WorkspaceRoot: provWSRoot, MaxConcurrent: 1,
			Machine:            fabrica.Machine{ID: "prov-cr", CPUMilli: 1000, MemoryMiB: 1024, Cost: fabrica.CostModel{BasePerSec: 1}},
			Profiles:           []compute.Profile{pProv},
			DefaultReciprocity: pol,
			Peers:              []PeerConfig{reqPeer},
			Enabled:            true,
		}
		factory := func(pub ed25519.PublicKey) func(leaseworker.Spec) (compute.Runner, error) {
			return func(s leaseworker.Spec) (compute.Runner, error) { return &fakeExchangeRunner{spec: s, pub: pub}, nil }
		}
		_, provEP, _ := setupPairedInMemory(t, now, reqCfg, kReq, factory(reqPeer.Pins.Grant), provCfg, kProv, factory(provPeer.Pins.Grant))
		return provEP, kReq, kProv, reqPeer, provPeer
	}

	t.Run("concurrent_second_canceled_preserves_live_escrow", func(t *testing.T) {
		provEP, kReq, kProv, reqPeer, provPeer := newPair(t)
		job, err := NewJobForPeer(provEP.config, "req-cr")
		if err != nil {
			t.Fatal(err)
		}
		req := makeSignedReq(t, job, kReq, kProv, reqPeer, provPeer)

		inReserve := make(chan struct{})
		releaseReserve := make(chan struct{})
		var once sync.Once
		provEP.beforeLedgerReserveFn = func(string) {
			once.Do(func() {
				close(inReserve)
				<-releaseReserve
			})
		}

		res1Ch := make(chan error, 1)
		go func() {
			r, rErr := provEP.provideReserve(t.Context(), reqPeer, job, req)
			if rErr == nil && r.Decision.State != compute.Granted {
				rErr = errors.New("expected Granted")
			}
			res1Ch <- rErr
		}()
		<-inReserve

		ctx2, cancel2 := context.WithCancel(t.Context())
		res2Ch := make(chan error, 1)
		go func() {
			_, rErr := provEP.provideReserve(ctx2, reqPeer, job, req)
			res2Ch <- rErr
		}()
		time.Sleep(50 * time.Millisecond)
		cancel2()

		close(releaseReserve)
		if err := <-res1Ch; err != nil {
			t.Fatalf("call 1 failed: %v", err)
		}
		if err := <-res2Ch; !errors.Is(err, context.Canceled) {
			t.Fatalf("call 2 = %v, want context.Canceled", err)
		}
		bal, err := provEP.reciprocity.Balance(t.Context(), "req-cr")
		if err != nil || bal.PeerAvailable != 40 || bal.Reserved != 60 {
			t.Fatalf("call 1 live escrow was released or corrupted: %+v, %v", bal, err)
		}
	})

	t.Run("canceled_caller_ctx_rolls_back_via_background_ctx", func(t *testing.T) {
		provEP, kReq, kProv, reqPeer, provPeer := newPair(t)
		job, err := NewJobForPeer(provEP.config, "req-cr")
		if err != nil {
			t.Fatal(err)
		}
		req := makeSignedReq(t, job, kReq, kProv, reqPeer, provPeer)

		ctx1, cancel1 := context.WithCancel(t.Context())
		provEP.beforeLedgerReserveFn = func(string) {
			cancel1()
		}
		if _, err := provEP.provideReserve(ctx1, reqPeer, job, req); !errors.Is(err, context.Canceled) {
			t.Fatalf("provideReserve = %v, want context.Canceled", err)
		}
		if _, err := provEP.ledger.Status(t.Context(), job.Request.RequestID); !errors.Is(err, compute.ErrNotFound) {
			t.Fatalf("expected ErrNotFound in ledger after cancel, got %v", err)
		}
		bal, err := provEP.reciprocity.Balance(t.Context(), "req-cr")
		if err != nil || bal.PeerAvailable != 100 || bal.Reserved != 0 {
			t.Fatalf("escrow leaked after canceled reserve: %+v, %v", bal, err)
		}
	})
}

func TestCanonicalizeDarwinAlias(t *testing.T) {
	cases := []struct {
		goos, in, want string
	}{
		{"darwin", "/tmp", "/private/tmp"},
		{"darwin", "/tmp/work/out", "/private/tmp/work/out"},
		{"darwin", "/var", "/private/var"},
		{"darwin", "/var/folders/ab/cd", "/private/var/folders/ab/cd"},
		{"darwin", "/private/tmp/x", "/private/tmp/x"},
		{"darwin", "/opt/work/tmp", "/opt/work/tmp"},
		{"darwin", "/tmp2/x", "/tmp2/x"},
		{"darwin", "/var2/x", "/var2/x"},
		{"linux", "/tmp/work/out", "/tmp/work/out"},
		{"linux", "/var/folders/x", "/var/folders/x"},
	}
	for _, tc := range cases {
		if got := canonicalizeDarwinAliasForOS(tc.goos, tc.in); got != tc.want {
			t.Errorf("canonicalizeDarwinAliasForOS(%q, %q) = %q, want %q", tc.goos, tc.in, got, tc.want)
		}
	}
}

func TestVerifyProtocolWithPeer_PreFinalizationViewAndTamper(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	selfID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	selfPub, err := selfID.Public()
	if err != nil {
		t.Fatal(err)
	}
	peerID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	peerPub, err := peerID.Public()
	if err != nil {
		t.Fatal(err)
	}

	selfNum := "mother00selfview" + strings.Repeat("0", 128-len("mother00selfview"))
	peerNum := "mother00peerview" + strings.Repeat("0", 128-len("mother00peerview"))

	ownerKeys, err := newKeys("owner-1")
	if err != nil {
		t.Fatal(err)
	}
	provKeys, err := newKeys("prov-1")
	if err != nil {
		t.Fatal(err)
	}
	job := compute.Job{
		Request: fabrica.ReserveRequest{
			RequestID:       "req-view-1",
			Owner:           "owner-1",
			CPUMilli:        1000,
			DurationSeconds: 10,
			AllowedMachines: []string{"prov-1"},
		},
		TaskID:        nex.Hash("req-view-1"),
		Generation:    1,
		Provider:      "prov-1",
		Profile:       "std",
		Isolation:     compute.Isolated,
		ProfileDigest: nex.Hash("prof-1"),
		Deadline:      time.Now().UTC().Truncate(time.Second).Add(time.Minute),
		Outputs:       []string{"out/result"},
	}
	appA, err := compute.Approve(job, ownerKeys.Party)
	if err != nil {
		t.Fatal(err)
	}
	appB, err := compute.Approve(job, provKeys.Party)
	if err != nil {
		t.Fatal(err)
	}
	agreement, err := compute.Bind(job, []pactum.Approval{appA, appB}, map[string]string{
		"owner-1": ownerKeys.Party.PublicKey,
		"prov-1":  provKeys.Party.PublicKey,
	})
	if err != nil {
		t.Fatal(err)
	}
	r := compute.Request{Job: job, Agreement: agreement}
	pt := compute.ProtocolTerms(r)
	terms := pt.Terms
	spec, err := session.TwoPartyWithTerms(peerPub, selfPub, pt.Purpose, pt.Nonce, &terms)
	if err != nil {
		t.Fatal(err)
	}
	specDigest, err := spec.Digest()
	if err != nil {
		t.Fatal(err)
	}
	r.ProtocolID = spec.ProtocolID

	var viewMu sync.Mutex
	viewResp := map[string]any{
		"view": map[string]any{
			"protocol_id": spec.ProtocolID,
			"spec_digest": specDigest,
		},
		"self_id": selfPub.ID(),
		"peer_id": peerPub.ID(),
	}
	setViewResp := func(m map[string]any) {
		viewMu.Lock()
		viewResp = m
		viewMu.Unlock()
	}

	serverConn, clientConn := net.Pipe()
	defer serverConn.Close()
	defer clientConn.Close()
	go func() {
		sc := bufio.NewScanner(serverConn)
		for sc.Scan() {
			var req struct {
				ID     *int64 `json:"id"`
				Method string `json:"method"`
				Params struct {
					Name      string         `json:"name"`
					Arguments map[string]any `json:"arguments"`
				} `json:"params"`
			}
			if err := json.Unmarshal(sc.Bytes(), &req); err != nil || req.ID == nil {
				continue
			}
			var content map[string]any
			switch req.Method {
			case "initialize":
				resp, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"id":      *req.ID,
					"result": map[string]any{
						"capabilities": map[string]any{
							"experimental": map[string]any{
								comlinkbridge.EventCapability: map[string]any{"version": comlinkbridge.EventVersion},
							},
						},
					},
				})
				_, _ = serverConn.Write(append(resp, '\n'))
				continue
			case "tools/call":
				switch req.Params.Name {
				case "register":
					content = map[string]any{"number": selfNum, "max_calls": 4}
				case "whois":
					num, _ := req.Params.Arguments["number"].(string)
					owner := peerPub
					if num == selfNum {
						owner = selfPub
					}
					content = map[string]any{
						"online": true,
						"credential": map[string]any{
							"number": num,
							"owner":  owner,
						},
					}
				case "agreement_view":
					viewMu.Lock()
					content = viewResp
					viewMu.Unlock()
				}
			}
			resp, _ := json.Marshal(map[string]any{
				"jsonrpc": "2.0",
				"id":      *req.ID,
				"result":  map[string]any{"structuredContent": content},
			})
			_, _ = serverConn.Write(append(resp, '\n'))
		}
	}()

	cli, err := comlinkbridge.ConnectPipes(ctx, clientConn, clientConn, comlinkbridge.ClientOptions{})
	if err != nil {
		t.Fatalf("ConnectPipes: %v", err)
	}
	defer cli.Close()
	if _, _, err := cli.Register(ctx, 4); err != nil {
		t.Fatalf("Register: %v", err)
	}

	if err := verifyProtocolWithPeer(ctx, cli, peerNum, "call-1", r); err != nil {
		t.Fatalf("verifyProtocolWithPeer(valid pre-finalization view): %v", err)
	}

	// Tampered spec_digest must fail closed.
	setViewResp(map[string]any{
		"view": map[string]any{
			"protocol_id": spec.ProtocolID,
			"spec_digest": nex.Hash("tampered"),
		},
		"self_id": selfPub.ID(),
		"peer_id": peerPub.ID(),
	})
	if err := verifyProtocolWithPeer(ctx, cli, peerNum, "call-1", r); err == nil {
		t.Fatal("expected error for tampered view.spec_digest")
	}

	// Spoofed peer_id must fail closed.
	setViewResp(map[string]any{
		"view": map[string]any{
			"protocol_id": spec.ProtocolID,
			"spec_digest": specDigest,
		},
		"self_id": selfPub.ID(),
		"peer_id": nex.Hash("wrong-peer"),
	})
	if err := verifyProtocolWithPeer(ctx, cli, peerNum, "call-1", r); err == nil {
		t.Fatal("expected error for mismatched view peer_id")
	}

	// Empty view without spec must fail closed.
	setViewResp(map[string]any{
		"self_id": selfPub.ID(),
		"peer_id": peerPub.ID(),
	})
	if err := verifyProtocolWithPeer(ctx, cli, peerNum, "call-1", r); err == nil {
		t.Fatal("expected error when both spec and view are missing")
	}
}
