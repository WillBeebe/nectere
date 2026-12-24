package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
)

func evalTestTempDir(t *testing.T) string {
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

func testOnboardingOpts(t *testing.T) runOptions {
	t.Helper()
	store := make(map[string]exchange.Pins)
	initFn := func(opts exchange.InitOptions) (exchange.InitResult, error) {
		if opts.BaseDir == "" || opts.MachineID == "" {
			return exchange.InitResult{}, errors.New("base_dir and machine_id required")
		}
		cfgPath := opts.ConfigPath
		if cfgPath == "" {
			cfgPath = filepath.Join(opts.BaseDir, "provider.json")
		}
		if _, err := os.Lstat(cfgPath); err == nil && !opts.Force {
			return exchange.InitResult{}, errors.New("config already exists without --force")
		}
		stateDir := filepath.Join(opts.BaseDir, "state")
		wsDir := filepath.Join(opts.BaseDir, "workspace")
		dataDir := opts.DataDir
		if dataDir == "" {
			dataDir = filepath.Join(opts.BaseDir, "data")
		}
		dirs := []string{opts.BaseDir, stateDir, wsDir, filepath.Join(wsDir, "out"), dataDir}
		maxConc := opts.MaxConcurrent
		if maxConc <= 0 {
			maxConc = 1
		}
		wsRoot := opts.WorkspaceRoot
		if maxConc > 1 && wsRoot == "" {
			wsRoot = filepath.Join(opts.BaseDir, "workspaces")
		}
		if wsRoot != "" {
			dirs = append(dirs, wsRoot)
		}
		if opts.ArtifactDir != "" {
			dirs = append(dirs, opts.ArtifactDir)
		}
		for _, d := range dirs {
			if err := os.MkdirAll(d, 0o700); err != nil {
				return exchange.InitResult{}, err
			}
			if err := os.Chmod(d, 0o700); err != nil {
				return exchange.InitResult{}, err
			}
		}
		daemonKeyPath := filepath.Join(dataDir, "comlink_daemon.key")
		daemonID, err := exchange.EnsureDaemonID(daemonKeyPath)
		if err != nil {
			return exchange.InitResult{}, err
		}
		cred := opts.Credential
		if cred == "" {
			cred = filepath.Join(stateDir, "compute.cred")
		}
		if _, ok := store[cred]; !ok {
			store[cred] = makeCLIPeerPins(t, opts.MachineID)
			if err := os.WriteFile(cred, []byte("test-cred"), 0o600); err != nil {
				return exchange.InitResult{}, err
			}
		}
		cpuMilli := opts.CPUMilli
		if cpuMilli == 0 {
			cpuMilli = 1000
		}
		memMiB := opts.MemoryMiB
		if memMiB == 0 {
			memMiB = 1024
		}
		profName := opts.ProfileName
		if profName == "" {
			profName = "default"
		}
		cmd := opts.Command
		if len(cmd) == 0 {
			cmd = []string{"/bin/true"}
		}
		outs := opts.Outputs
		if len(outs) == 0 {
			outs = []string{"out/result.txt"}
		}
		prof := compute.Profile{
			Name:      profName,
			Isolation: compute.Cooperative,
			Outputs:   outs,
			Spec: leaseworker.Spec{
				Workspace:      wsDir,
				Command:        cmd,
				WriteDirs:      []string{"out"},
				MemoryBytes:    (memMiB / int64(maxConc)) << 20,
				CPUPercent:     int((cpuMilli / int64(maxConc)) / 10),
				TimeoutSeconds: 300,
			},
		}
		cfg := exchange.Config{
			Dir:           stateDir,
			Credential:    cred,
			Machine:       fabrica.Machine{ID: opts.MachineID, CPUMilli: cpuMilli, MemoryMiB: memMiB},
			WorkspaceRoot: wsRoot,
			ArtifactDir:   opts.ArtifactDir,
			MaxConcurrent: maxConc,
			Profiles:      []compute.Profile{prof},
			Enabled:       false,
		}
		raw, err := json.MarshalIndent(cfg, "", "  ")
		if err != nil {
			return exchange.InitResult{}, err
		}
		if err := os.WriteFile(cfgPath, append(raw, '\n'), 0o600); err != nil {
			return exchange.InitResult{}, err
		}
		return exchange.InitResult{
			ConfigPath:    cfgPath,
			DaemonKeyPath: daemonKeyPath,
			Config:        cfg,
			Pins:          store[cred],
			DaemonID:      daemonID,
		}, nil
	}
	pinsFn := func(cred string) (exchange.Pins, error) {
		p, ok := store[cred]
		if !ok {
			return exchange.Pins{}, errors.New("missing credential pins")
		}
		return p, nil
	}
	return runOptions{InitConfig: initFn, PublicPins: pinsFn}
}

func TestCLIInitExportCardAndPairWorkflow(t *testing.T) {
	root := evalTestTempDir(t)
	baseA := filepath.Join(root, "node-a")
	dataA := filepath.Join(root, "data-a")
	artA := filepath.Join(baseA, "artifacts")

	// Set an unrelated NECTERE_COMPUTE_CONFIG to ensure init --base-dir does not overwrite it.
	t.Setenv(exchange.ConfigEnv, filepath.Join(root, "unrelated", "provider.json"))

	opts := testOnboardingOpts(t)

	var out, errBuf bytes.Buffer
	err := runCLI(t.Context(), []string{
		"init",
		"--base-dir", baseA,
		"--machine-id", "alpha",
		"--cpu-milli", "2000",
		"--memory-mib", "2048",
		"--max-concurrent", "2",
		"--data-dir", dataA,
		"--profile-name", "build",
		"--command", `["/bin/sh","-ec","SECRET_BUILD_ENV=1 echo ok > out/a.txt"]`,
		"--outputs", "out/a.txt,out/b.txt",
		"--artifact-dir", artA,
	}, strings.NewReader(""), &out, &errBuf, opts)
	if err != nil {
		t.Fatalf("init failed: %v (stderr=%s)", err, errBuf.String())
	}

	var initRes exchange.InitResult
	if err := json.Unmarshal(out.Bytes(), &initRes); err != nil {
		t.Fatalf("decode init JSON: %v", err)
	}
	wantCfgPath := filepath.Join(baseA, "provider.json")
	if initRes.ConfigPath != wantCfgPath || initRes.Config.Enabled || initRes.Config.Machine.ID != "alpha" {
		t.Fatalf("unexpected InitResult: %+v", initRes)
	}
	if initRes.Config.MaxConcurrent != 2 || len(initRes.Config.Profiles) != 1 || initRes.Config.Profiles[0].Name != "build" {
		t.Fatalf("unexpected profile/slots config: %+v", initRes.Config)
	}
	if _, err := os.Lstat(filepath.Join(root, "unrelated", "provider.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("init --base-dir unexpectedly used NECTERE_COMPUTE_CONFIG")
	}
	loaded, err := exchange.Load(wantCfgPath)
	if err != nil || loaded.Enabled || len(loaded.AllPeers()) != 0 {
		t.Fatalf("Load initialized config failed: %+v, %v", loaded, err)
	}

	// Re-running init without --force must fail; with --force succeeds and preserves daemon ID.
	out.Reset()
	if err := runCLI(t.Context(), []string{"init", "--base-dir", baseA, "--machine-id", "alpha"}, strings.NewReader(""), &out, &errBuf, opts); err == nil {
		t.Fatal("expected init without --force to fail")
	}
	out.Reset()
	if err := runCLI(t.Context(), []string{"init", "--base-dir", baseA, "--machine-id", "alpha", "--data-dir", dataA, "--force"}, strings.NewReader(""), &out, &errBuf, opts); err != nil {
		t.Fatalf("init --force failed: %v", err)
	}
	var forceRes exchange.InitResult
	_ = json.Unmarshal(out.Bytes(), &forceRes)
	if forceRes.DaemonID != initRes.DaemonID {
		t.Fatalf("daemon ID changed across --force: %s vs %s", forceRes.DaemonID, initRes.DaemonID)
	}

	// Restore the rich multi-profile/artifact config for export-card.
	out.Reset()
	if err := runCLI(t.Context(), []string{
		"init",
		"--base-dir", baseA,
		"--machine-id", "alpha",
		"--cpu-milli", "2000",
		"--memory-mib", "2048",
		"--max-concurrent", "2",
		"--data-dir", dataA,
		"--profile-name", "build",
		"--command", "/bin/sh", "--command", "-ec", "--command", "SECRET_BUILD_ENV=1 echo ok > out/a.txt",
		"--outputs", `["out/a.txt","out/b.txt"]`,
		"--artifact-dir", artA,
		"--force",
	}, strings.NewReader(""), &out, &errBuf, opts); err != nil {
		t.Fatalf("init --force restore failed: %v", err)
	}

	// Write a realistic handset.json containing both public number and secret signing key.
	numA := "m0ther00" + strings.Repeat("a", 120)
	handsetSecretMarker := "PRIVATE_HANDSET_SIGNING_MATERIAL_DO_NOT_LEAK"
	handsetPath := filepath.Join(root, "handset.json")
	handsetJSON := map[string]any{
		"identity": map[string]any{
			"signing": handsetSecretMarker,
		},
		"credential": map[string]any{
			"number": numA,
		},
	}
	rawHS, _ := json.Marshal(handsetJSON)
	if err := os.WriteFile(handsetPath, rawHS, 0o600); err != nil {
		t.Fatal(err)
	}

	// Loose permissions or symlink on handset-file must fail.
	badHS := filepath.Join(root, "bad-handset.json")
	if err := os.WriteFile(badHS, rawHS, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := runCLI(t.Context(), []string{"-config", wantCfgPath, "export-card", "--handset-file", badHS, "--data-dir", dataA}, strings.NewReader(""), &out, &errBuf, opts); err == nil {
		t.Fatal("expected 0644 handset-file to be rejected")
	}
	symHS := filepath.Join(root, "sym-handset.json")
	if err := os.Symlink(handsetPath, symHS); err != nil {
		t.Fatal(err)
	}
	if err := runCLI(t.Context(), []string{"-config", wantCfgPath, "export-card", "--handset-file", symHS, "--data-dir", dataA}, strings.NewReader(""), &out, &errBuf, opts); err == nil {
		t.Fatal("expected symlink handset-file to be rejected")
	}

	// export-card with --handset-file emits public-only PeerCard JSON without secrets.
	out.Reset()
	if err := runCLI(t.Context(), []string{"-config", wantCfgPath, "export-card", "--handset-file", handsetPath, "--data-dir", dataA}, strings.NewReader(""), &out, &errBuf, opts); err != nil {
		t.Fatalf("export-card --handset-file failed: %v", err)
	}
	cardJSON := out.String()
	for _, secret := range []string{handsetSecretMarker, "SECRET_BUILD_ENV", baseA, dataA} {
		if strings.Contains(cardJSON, secret) {
			t.Fatalf("export-card leaked private string %q: %s", secret, cardJSON)
		}
	}
	var cardA exchange.PeerCard
	if err := json.Unmarshal(out.Bytes(), &cardA); err != nil {
		t.Fatalf("decode PeerCard: %v", err)
	}
	if cardA.Schema != exchange.PeerCardSchema || cardA.PartyID != "alpha" || cardA.Peer != numA || cardA.DaemonID != initRes.DaemonID || len(cardA.Profiles) != 1 {
		t.Fatalf("unexpected exported PeerCard: %+v", cardA)
	}

	// export-card with --handset-number also works and rejects specifying both flags.
	numB := "m0ther00" + strings.Repeat("b", 120)
	if err := runCLI(t.Context(), []string{"-config", wantCfgPath, "export-card", "--handset-number", numA, "--handset-file", handsetPath}, strings.NewReader(""), &out, &errBuf, opts); err == nil {
		t.Fatal("expected error when both --handset-number and --handset-file passed")
	}
	out.Reset()
	if err := runCLI(t.Context(), []string{"-config", wantCfgPath, "export-card", "--handset-number", numA, "--data-dir", dataA}, strings.NewReader(""), &out, &errBuf, opts); err != nil {
		t.Fatalf("export-card --handset-number failed: %v", err)
	}

	// Initialize node B and export card B, then pair B into node A (from file) and A into B (from stdin '-').
	baseB := filepath.Join(root, "node-b")
	out.Reset()
	if err := runCLI(t.Context(), []string{"init", "--base-dir", baseB, "--machine-id", "beta"}, strings.NewReader(""), &out, &errBuf, opts); err != nil {
		t.Fatalf("init beta failed: %v", err)
	}
	cfgBPath := filepath.Join(baseB, "provider.json")
	out.Reset()
	if err := runCLI(t.Context(), []string{"-config", cfgBPath, "export-card", "--handset-number", numB}, strings.NewReader(""), &out, &errBuf, opts); err != nil {
		t.Fatalf("export-card beta failed: %v", err)
	}
	cardBFile := filepath.Join(root, "beta.card.json")
	if err := os.WriteFile(cardBFile, out.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	out.Reset()
	if err := runCLI(t.Context(), []string{"-config", wantCfgPath, "pair", "--local-credit-limit", "100", "--peer-credit-limit", "100", cardBFile}, strings.NewReader(""), &out, &errBuf, opts); err != nil {
		t.Fatalf("pair file failed: %v", err)
	}
	var pairRes struct {
		Paired                    bool   `json:"paired"`
		PartyID                   string `json:"party_id"`
		Peer                      string `json:"peer"`
		PeersCount                int    `json:"peers_count"`
		SuggestedComlinkAllowlist string `json:"suggested_comlink_allowlist"`
		SuggestedComlinkPolicy    struct {
			AllowedEntry string `json:"allowed_entry"`
		} `json:"suggested_comlink_policy"`
	}
	if err := json.Unmarshal(out.Bytes(), &pairRes); err != nil {
		t.Fatalf("decode pair result: %v", err)
	}
	if !pairRes.Paired || pairRes.PartyID != "beta" || pairRes.Peer != numB || pairRes.PeersCount != 1 || pairRes.SuggestedComlinkAllowlist != numB || pairRes.SuggestedComlinkPolicy.AllowedEntry != numB {
		t.Fatalf("unexpected pair output: %+v", pairRes)
	}
	reloadedA, err := exchange.Load(wantCfgPath)
	if err != nil || len(reloadedA.Peers) != 1 || reloadedA.Peers[0].Pins.Party.PartyID != "beta" || reloadedA.Peers[0].Reciprocity == nil {
		t.Fatalf("reloaded config after pair = %+v, %v", reloadedA, err)
	}

	// Pair A into B via stdin '-'.
	cardABytes, _ := json.Marshal(cardA)
	out.Reset()
	if err := runCLI(t.Context(), []string{"-config", cfgBPath, "pair", "-"}, bytes.NewReader(cardABytes), &out, &errBuf, opts); err != nil {
		t.Fatalf("pair stdin failed: %v", err)
	}
	reloadedB, err := exchange.Load(cfgBPath)
	if err != nil || len(reloadedB.Peers) != 1 || reloadedB.Peers[0].Pins.Party.PartyID != "alpha" {
		t.Fatalf("reloaded beta config after stdin pair = %+v, %v", reloadedB, err)
	}

	// Duplicate or self pair must fail cleanly.
	if err := runCLI(t.Context(), []string{"-config", wantCfgPath, "pair", cardBFile}, strings.NewReader(""), &out, &errBuf, opts); err == nil {
		t.Fatal("expected duplicate pair to fail")
	}
	if err := runCLI(t.Context(), []string{"-config", wantCfgPath, "pair", "-"}, bytes.NewReader(cardABytes), &out, &errBuf, opts); err == nil {
		t.Fatal("expected self pair to fail")
	}
}

func TestCLIProfileAutoPeerBalancesProfilesAndResumePinning(t *testing.T) {
	f := newTestFixture(t)

	// Configure requester with two peers (peer-a = existing f.provider, peer-b = second peer).
	provBParty, err := pactum.GenerateKeypair("provider-b")
	if err != nil {
		t.Fatal(err)
	}
	provBGrantPub, provBGrantPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	provBBuilder, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	provBBuilderPub, err := provBBuilder.Public()
	if err != nil {
		t.Fatal(err)
	}
	peerB := exchange.PeerConfig{
		Peer:     strings.Repeat("d", 128),
		DaemonID: strings.Repeat("2", 64),
		Pins: exchange.Pins{
			Party:   provBParty.PublicDoc(),
			Grant:   provBGrantPub,
			Builder: provBBuilderPub,
		},
	}

	// Build a multi-profile config for provider-b + requester.
	wsFast := filepath.Join(f.root, "ws-fast")
	wsGPU := filepath.Join(f.root, "ws-gpu")
	wsRoot := filepath.Join(f.root, "jobs-root")
	for _, d := range []string{filepath.Join(wsFast, "out"), filepath.Join(wsGPU, "out"), wsRoot} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(wsGPU, "out", "gpu.txt"), []byte("gpu-result\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	profFast := compute.Profile{
		Name:      "fast",
		Isolation: compute.Cooperative,
		Outputs:   []string{"out/fast.txt"},
		Spec: leaseworker.Spec{
			Workspace: wsFast, Command: []string{"/bin/true"}, WriteDirs: []string{"out"},
			CPUPercent: 50, MemoryBytes: 512 << 20, TimeoutSeconds: 60,
		},
	}
	profGPU := compute.Profile{
		Name:      "gpu",
		Isolation: compute.Cooperative,
		Outputs:   []string{"out/gpu.txt"},
		Spec: leaseworker.Spec{
			Workspace: wsGPU, Command: []string{"/bin/true"}, WriteDirs: []string{"out"},
			CPUPercent: 100, MemoryBytes: 1024 << 20, TimeoutSeconds: 60,
		},
	}

	reqMultiCfg := exchange.Config{
		Dir:           f.requester.Dir,
		Credential:    f.requester.Credential,
		WorkspaceRoot: wsRoot,
		MaxConcurrent: 2,
		Machine:       f.requester.Machine,
		Profiles:      []compute.Profile{profFast, profGPU},
		Peers:         []exchange.PeerConfig{f.requester.AllPeers()[0], peerB},
		Enabled:       true,
	}
	reqMultiPath := filepath.Join(f.root, "req-multi.json")
	rawMulti, _ := json.Marshal(reqMultiCfg)
	if err := os.WriteFile(reqMultiPath, rawMulti, 0o600); err != nil {
		t.Fatal(err)
	}

	// 1) job -profile gpu -peer provider-b produces a valid job for gpu on provider-b.
	var out, errBuf bytes.Buffer
	if err := runCLI(t.Context(), []string{"-config", reqMultiPath, "-peer", "provider-b", "-profile", "gpu", "job"}, strings.NewReader(""), &out, &errBuf, f.opts(nil)); err != nil {
		t.Fatalf("job -profile gpu failed: %v", err)
	}
	var gpuJob compute.Job
	if err := json.Unmarshal(out.Bytes(), &gpuJob); err != nil {
		t.Fatalf("decode job: %v", err)
	}
	if gpuJob.Profile != "gpu" || gpuJob.Request.Owner != "provider-b" || gpuJob.Provider != f.requester.Machine.ID {
		t.Fatalf("unexpected job -profile gpu output: %+v", gpuJob)
	}

	// 2) balances and profiles subcommands.
	out.Reset()
	if err := runCLI(t.Context(), []string{"-config", reqMultiPath, "balances"}, strings.NewReader(""), &out, &errBuf, f.opts(func(_ context.Context, _ string, cmd exchange.Command) (exchange.Response, error) {
		if cmd.Op != "balances" || cmd.Peer != "" {
			t.Fatalf("unexpected balances command: %+v", cmd)
		}
		return exchange.Response{
			Balances: []compute.ReciprocityBalance{
				{PeerParty: "provider-b", Resource: "compute", LocalAvailable: 80, PeerAvailable: 120},
			},
		}, nil
	})); err != nil {
		t.Fatalf("balances failed: %v", err)
	}
	if !strings.Contains(out.String(), `"peer_party":"provider-b"`) || !strings.Contains(out.String(), `"local_available":80`) {
		t.Fatalf("unexpected balances output: %s", out.String())
	}

	out.Reset()
	if err := runCLI(t.Context(), []string{"-config", reqMultiPath, "-profile", "gpu", "profiles"}, strings.NewReader(""), &out, &errBuf, f.opts(func(_ context.Context, _ string, cmd exchange.Command) (exchange.Response, error) {
		if cmd.Op != "profiles" || cmd.Profile != "gpu" {
			t.Fatalf("unexpected profiles command: %+v", cmd)
		}
		return exchange.Response{
			Available: true,
			Profiles: map[string][]compute.ProfileQuote{
				"requester":  {{Name: "gpu", CPUMilli: 1000, MemoryMiB: 1024}},
				"provider-b": {{Name: "gpu", CPUMilli: 1000, MemoryMiB: 1024}},
			},
		}, nil
	})); err != nil {
		t.Fatalf("profiles failed: %v", err)
	}
	if !strings.Contains(out.String(), `"provider-b"`) || !strings.Contains(out.String(), `"name":"gpu"`) {
		t.Fatalf("unexpected profiles output: %s", out.String())
	}

	// 3) availability -peer auto -profile gpu.
	out.Reset()
	if err := runCLI(t.Context(), []string{"-config", reqMultiPath, "-peer", "auto", "-profile", "gpu", "availability"}, strings.NewReader(""), &out, &errBuf, f.opts(func(_ context.Context, _ string, cmd exchange.Command) (exchange.Response, error) {
		if cmd.Op != "availability" || cmd.Peer != "auto" || cmd.Profile != "gpu" {
			t.Fatalf("unexpected availability command: %+v", cmd)
		}
		return exchange.Response{
			Available:    true,
			SelectedPeer: "provider-b",
			Quote:        &compute.Quote{Provider: "provider-b", FreeCPU: 1000, FreeMemory: 1024},
		}, nil
	})); err != nil {
		t.Fatalf("availability -peer auto -profile gpu failed: %v", err)
	}
	if !strings.Contains(out.String(), `"selected_peer":"provider-b"`) {
		t.Fatalf("expected selected_peer provider-b in %s", out.String())
	}

	// 4) offer -peer auto -profile gpu validates SelectedPeer matches Provider.
	provBJob := compute.Job{
		Request: fabrica.ReserveRequest{
			RequestID:       strings.Repeat("e", 32),
			Owner:           "requester",
			AllowedMachines: []string{"provider-b"},
			CPUMilli:        1000,
			MemoryMiB:       1024,
			DurationSeconds: 60,
		},
		TaskID:        nex.Hash("compute/auto-gpu"),
		Generation:    1,
		Provider:      "provider-b",
		Profile:       "gpu",
		Isolation:     compute.Cooperative,
		ProfileDigest: profGPU.Spec.Digest(wsGPU),
		Outputs:       []string{"out/gpu.txt"},
		Deadline:      f.now().Add(time.Minute),
	}
	out.Reset()
	if err := runCLI(t.Context(), []string{"-config", reqMultiPath, "-peer", "auto", "-profile", "gpu", "offer"}, strings.NewReader(""), &out, &errBuf, f.opts(func(_ context.Context, _ string, cmd exchange.Command) (exchange.Response, error) {
		if cmd.Op != "offer" || cmd.Peer != "auto" || cmd.Profile != "gpu" {
			t.Fatalf("unexpected offer command: %+v", cmd)
		}
		j := provBJob
		return exchange.Response{Offer: &j, SelectedPeer: "provider-b"}, nil
	})); err != nil {
		t.Fatalf("offer -peer auto -profile gpu failed: %v", err)
	}

	// 5) run -peer auto -profile gpu persists resolved Provider ("provider-b") in checkpoint
	// and pins resume to "provider-b" even if -peer auto is passed again on resume.
	ledgerB, err := compute.OpenLedger(compute.LedgerConfig{
		Path:    filepath.Join(f.root, "prov-b.sqlite"),
		Machine: fabrica.Machine{ID: "provider-b", CPUMilli: 1000, MemoryMiB: 1024},
		Key:     provBGrantPriv,
		Now:     f.now,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer ledgerB.Close()
	if err := ledgerB.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}

	bindB := func(j compute.Job) compute.Request {
		aReq, err := compute.Approve(j, f.reqParty)
		if err != nil {
			t.Fatal(err)
		}
		aProv, err := compute.Approve(j, provBParty)
		if err != nil {
			t.Fatal(err)
		}
		pins := map[string]string{
			f.reqParty.PartyID: f.reqParty.PublicKey,
			provBParty.PartyID: provBParty.PublicKey,
		}
		ag, err := compute.Bind(j, []pactum.Approval{aReq, aProv}, pins)
		if err != nil {
			t.Fatal(err)
		}
		return compute.Request{Job: j, Agreement: ag, ProtocolID: nex.Hash("proto/" + j.Request.RequestID)}
	}

	checkpoint := filepath.Join(f.root, "auto-run.checkpoint.json")
	var offerCount int
	var seenPeers []string
	failReserve := true
	callAuto := func(ctx context.Context, _ string, cmd exchange.Command) (exchange.Response, error) {
		seenPeers = append(seenPeers, cmd.Op+":"+cmd.Peer)
		switch cmd.Op {
		case "offer":
			offerCount++
			if cmd.Peer != "auto" || cmd.Profile != "gpu" {
				t.Fatalf("expected offer(auto, gpu), got %+v", cmd)
			}
			j := provBJob
			return exchange.Response{Offer: &j, SelectedPeer: "provider-b"}, nil
		case "reserve":
			if cmd.Peer != "provider-b" {
				t.Fatalf("expected reserve pinned to provider-b, got %q", cmd.Peer)
			}
			if failReserve {
				failReserve = false
				return exchange.Response{}, errors.New("transient disconnect")
			}
			d, err := ledgerB.Reserve(ctx, bindB(*cmd.Job))
			return exchange.Response{Decision: &d}, err
		case "start":
			if cmd.Peer != "provider-b" {
				t.Fatalf("expected start pinned to provider-b, got %q", cmd.Peer)
			}
			d, err := ledgerB.Begin(ctx, cmd.ID, cmd.Fence)
			return exchange.Response{Decision: &d}, err
		case "status":
			if cmd.Peer != "provider-b" {
				t.Fatalf("expected status pinned to provider-b, got %q", cmd.Peer)
			}
			ev, err := compute.BuildEvidence(provBJob, wsGPU, &provBBuilder)
			if err != nil {
				t.Fatal(err)
			}
			d, err := ledgerB.Finish(ctx, cmd.ID, 1, ev, "")
			return exchange.Response{Decision: &d}, err
		default:
			t.Fatalf("unexpected op %q", cmd.Op)
			return exchange.Response{}, nil
		}
	}

	out.Reset()
	if err := runCLI(t.Context(), []string{"-config", reqMultiPath, "-peer", "auto", "-profile", "gpu", "run", checkpoint}, strings.NewReader(""), &out, &errBuf, f.opts(callAuto)); err == nil {
		t.Fatal("expected transient reserve failure on first attempt")
	}
	rawCP, err := os.ReadFile(checkpoint)
	if err != nil {
		t.Fatalf("read checkpoint: %v", err)
	}
	var savedJob compute.Job
	if err := json.Unmarshal(rawCP, &savedJob); err != nil || savedJob.Provider != "provider-b" || savedJob.Profile != "gpu" {
		t.Fatalf("checkpoint did not persist resolved provider/profile: %s, err=%v", rawCP, err)
	}

	// Conflicting explicit peer or profile on resume must fail without RPCs.
	noRPC := func(context.Context, string, exchange.Command) (exchange.Response, error) {
		t.Fatal("unexpected RPC")
		return exchange.Response{}, nil
	}
	if err := runCLI(t.Context(), []string{"-config", reqMultiPath, "-peer", "provider", "run", checkpoint}, strings.NewReader(""), &out, &errBuf, f.opts(noRPC)); err == nil {
		t.Fatal("expected conflicting peer on resume to fail")
	}
	if err := runCLI(t.Context(), []string{"-config", reqMultiPath, "-profile", "fast", "run", checkpoint}, strings.NewReader(""), &out, &errBuf, f.opts(noRPC)); err == nil {
		t.Fatal("expected conflicting profile on resume to fail")
	}

	// Resume with -peer auto must NOT call offer again and must pin to provider-b!
	out.Reset()
	if err := runCLI(t.Context(), []string{"-config", reqMultiPath, "run", "-peer", "auto", checkpoint}, strings.NewReader(""), &out, &errBuf, f.opts(callAuto)); err != nil {
		t.Fatalf("resume with -peer auto failed: %v", err)
	}
	assertAgentReport(t, out.Bytes(), provBJob)
	if offerCount != 1 {
		t.Fatalf("expected exactly 1 offer across auto-run + resume, got %d (%v)", offerCount, seenPeers)
	}
}

func TestCLIFetchAndRunOutDirDetachedPortus(t *testing.T) {
	f := newTestFixture(t)
	artDir := filepath.Join(f.root, "prov-artifacts")
	if err := os.MkdirAll(artDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(artDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// Write a > 30 KiB detached payload (exceeds 12 KiB inline limit and spans 2 x 24 KiB chunks).
	largeData := make([]byte, 32*1024+77)
	for i := range largeData {
		largeData[i] = byte((i*17 + 5) & 0xff)
	}
	outFile := filepath.Join(f.provider.Profile.Spec.Workspace, "out", "big.bin")
	if err := os.WriteFile(outFile, largeData, 0o600); err != nil {
		t.Fatal(err)
	}

	job := f.makeJob(func(j *compute.Job) {
		j.Outputs = []string{"out/big.bin"}
	})
	detachedManifest, err := compute.BuildEvidenceManifest(job, f.provider.Profile.Spec.Workspace, &f.builderID, artDir, 0)
	if err != nil {
		t.Fatalf("BuildEvidenceManifest: %v", err)
	}

	// Persist a completed detached decision in the provider ledger.
	if _, err := f.ledger.Reserve(t.Context(), f.bindRequest(job)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.ledger.Begin(t.Context(), job.Request.RequestID, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := f.ledger.Finish(t.Context(), job.Request.RequestID, 1, detachedManifest, ""); err != nil {
		t.Fatal(err)
	}

	// Serve status and fetch_chunk over the real requester compute.sock so FetchJobArtifacts runs end-to-end.
	sockPath := filepath.Join(f.requester.Dir, "compute.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var cmd exchange.Command
		if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		var resp exchange.Response
		switch cmd.Op {
		case "status":
			d, err := f.ledger.Status(r.Context(), cmd.ID)
			if err != nil {
				resp.Error = err.Error()
			} else {
				resp.Decision = &d
			}
		case "fetch_chunk":
			data, eof, total, err := compute.ReadArtifactChunk(artDir, cmd.SHA256, cmd.Offset, cmd.Length)
			if err != nil {
				resp.Error = err.Error()
			} else {
				resp = exchange.Response{Data: data, EOF: eof, TotalSize: total}
			}
		default:
			resp.Error = "unexpected socket op " + cmd.Op
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		_ = ln.Close()
		_ = os.Remove(sockPath)
	})

	// fetch without -out-dir must fail.
	var out, errBuf bytes.Buffer
	if err := runCLI(t.Context(), []string{"-config", f.configPath, "fetch", job.Request.RequestID}, strings.NewReader(""), &out, &errBuf, defaultRunOptions()); err == nil {
		t.Fatal("expected fetch without -out-dir to fail")
	}

	// 1) fetch <request_id> -out-dir <dir> downloads and verifies largeData via Portus.
	fetchDir := filepath.Join(f.root, "fetch-out")
	out.Reset()
	if err := runCLI(t.Context(), []string{"-config", f.configPath, "fetch", "-out-dir", fetchDir, job.Request.RequestID}, strings.NewReader(""), &out, &errBuf, defaultRunOptions()); err != nil {
		t.Fatalf("fetch failed: %v (stderr=%s)", err, errBuf.String())
	}
	gotBytes, err := os.ReadFile(filepath.Join(fetchDir, "out", "big.bin"))
	if err != nil {
		t.Fatalf("read fetched artifact: %v", err)
	}
	if !bytes.Equal(gotBytes, largeData) {
		t.Fatalf("fetched artifact bytes mismatch (got %d, want %d)", len(gotBytes), len(largeData))
	}

	// 2) run -out-dir <dir> on a checkpoint whose job releases detached evidence downloads via Portus.
	runDir := filepath.Join(f.root, "run-out")
	checkpoint := filepath.Join(f.root, "detached-run.json")
	rawJob, _ := json.Marshal(job)
	if err := os.WriteFile(checkpoint, rawJob, 0o600); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	// Wrap real Call for status and reserve (reserve returns existing Released decision).
	runOpts := f.opts(func(ctx context.Context, dir string, cmd exchange.Command) (exchange.Response, error) {
		if cmd.Op == "reserve" {
			d, err := f.ledger.Status(ctx, cmd.Job.Request.RequestID)
			return exchange.Response{Decision: &d}, err
		}
		return exchange.Call(ctx, dir, cmd)
	})
	if err := runCLI(t.Context(), []string{"-config", f.configPath, "-out-dir", runDir, "run", checkpoint}, strings.NewReader(""), &out, &errBuf, runOpts); err != nil {
		t.Fatalf("run -out-dir failed: %v", err)
	}
	assertAgentReport(t, out.Bytes(), job)
	runGot, err := os.ReadFile(filepath.Join(runDir, "out", "big.bin"))
	if err != nil || !bytes.Equal(runGot, largeData) {
		t.Fatalf("run -out-dir downloaded file mismatch: err=%v len=%d", err, len(runGot))
	}
	if !strings.Contains(out.String(), `"downloaded_files"`) {
		t.Fatalf("expected downloaded_files in detached report: %s", out.String())
	}
}
