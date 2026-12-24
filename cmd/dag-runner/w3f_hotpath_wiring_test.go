package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	evcontract "github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker/speculumattest"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	turnloopbootstrap "github.com/WillBeebe/nectere/v2/internal/turnloop/bootstrap"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/commons"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
	"github.com/WillBeebe/vestigium"
)

func TestW3F_SingleBrokerKeyParityAndSpeculumAttestation(t *testing.T) {
	dataDir := t.TempDir()
	wsDir := t.TempDir()

	privKey, err := loadDagRunnerBrokerKey(dataDir)
	if err != nil {
		t.Fatalf("loadDagRunnerBrokerKey: %v", err)
	}
	if len(privKey) != ed25519.PrivateKeySize {
		t.Fatalf("unexpected Ed25519 key length %d", len(privKey))
	}

	sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer sm.Close()

	// Fallback initBuildBrokerWithKey must reuse the preloaded signing key,
	// configure ProvenanceIdentity, and attach speculumattest.AttestReceipt.
	b1, err := initBuildBrokerWithKey(dataDir, privKey, nil, sm)
	if err != nil {
		t.Fatalf("initBuildBrokerWithKey: %v", err)
	}
	defer b1.Close()

	b2, err := initBuildBroker(dataDir, nil, sm)
	if err != nil {
		t.Fatalf("initBuildBroker: %v", err)
	}
	defer b2.Close()

	opCtx := buildbroker.WithVerifiedCaller(context.Background(), buildbroker.VerifiedCaller{
		Principal:  "local-operator",
		IsOperator: true,
	})
	res1, err := b1.Run(opCtx, buildbroker.RunRequest{
		WorkspaceDir:  wsDir,
		BaseCommitSHA: strings.Repeat("a", 40),
		Argv:          []string{"go", "version"},
		RunClass:      buildbroker.RunClassPurePinned,
		Scope:         "w3f-key-parity",
		Principal:     "local-operator",
	})
	if err != nil {
		t.Fatalf("b1.Run: %v", err)
	}
	res2, err := b2.Run(opCtx, buildbroker.RunRequest{
		WorkspaceDir:  wsDir,
		BaseCommitSHA: strings.Repeat("a", 40),
		Argv:          []string{"go", "version"},
		RunClass:      buildbroker.RunClassPurePinned,
		Scope:         "w3f-key-parity",
		Principal:     "local-operator",
		BypassCache:   true,
	})
	if err != nil {
		t.Fatalf("b2.Run: %v", err)
	}
	if res1.Attestation == nil || res2.Attestation == nil {
		t.Fatalf("expected Tier-1 AttestationRef on both brokers: r1=%+v r2=%+v", res1.Attestation, res2.Attestation)
	}
	if res1.Attestation.Verdict == "" || res1.Attestation.Verdict != res2.Attestation.Verdict {
		t.Fatalf("unexpected/mismatched attestation verdicts: %+v vs %+v", res1.Attestation, res2.Attestation)
	}
	_, expectedPub, err := speculumattest.DeriveNexIdentity(privKey)
	if err != nil {
		t.Fatalf("DeriveNexIdentity: %v", err)
	}
	if res1.Attestation.SignerID != expectedPub.ID() || res2.Attestation.SignerID != expectedPub.ID() {
		t.Fatalf("broker signer key parity mismatch: r1=%q r2=%q want=%q",
			res1.Attestation.SignerID, res2.Attestation.SignerID, expectedPub.ID())
	}
	if string(res1.Attestation.PublicKeyJSON) != string(res2.Attestation.PublicKeyJSON) {
		t.Fatalf("attestation public key JSON parity mismatch: %s vs %s",
			res1.Attestation.PublicKeyJSON, res2.Attestation.PublicKeyJSON)
	}
}

func TestW3F_EventumProvenanceReconcilerWakeAndStop(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 21, 0, 0, 0, time.UTC)
	clk := &fixedProvClock{now: t0}
	fix := setupProvenanceSwarmFixture(t, t0)

	upTask := fix.settleTask(t, "up_task", "up-v1", "", "")
	downTask := fix.settleTask(t, "down_task", "down-v1", "", "")
	target, ok := fix.mgr.ProvenanceGraphTarget(fix.swarmID)
	if !ok {
		t.Fatalf("ProvenanceGraphTarget missing for %s", fix.swarmID)
	}
	upClaimID, downClaimID := seedProvenanceGraphClaims(t, target.GraphPath, t0, upTask, downTask, vestigium.DigestString("cap-w3f"), "byte")

	clk.Advance(time.Minute)
	revUp := vestigium.DigestString("up-v2")
	if err := vestigium.Update(target.GraphPath, func(g *vestigium.Graph) error {
		_, err := g.Revise(vestigium.ClaimRevision{ID: upClaimID, EvidenceSHA256: &revUp}, clk.Now())
		return err
	}); err != nil {
		t.Fatalf("vestigium.Update: %v", err)
	}

	recheckSHA := vestigium.DigestString("recheck-w3f-v2")
	fix.settleTask(t, "rework_task", "rework-v2", downClaimID, recheckSHA)

	rescanned := make(chan string, 8)
	rec, err := startEventumProvenanceReconciler(eventumProvenanceConfig{
		DataDir:       fix.dir,
		Clock:         clk,
		SwarmMgr:      fix.mgr,
		SweepInterval: time.Hour,
		OnRescan: func(swarmID string, _ evcontract.ApplyOutcome) {
			rescanned <- swarmID
		},
	})
	if err != nil {
		t.Fatalf("startEventumProvenanceReconciler: %v", err)
	}

	// Trigger live wake via Manager.NotifyProvenanceEvent (wired by startEventumProvenanceReconciler).
	clk.Advance(time.Second)
	fix.mgr.NotifyProvenanceEvent(fix.swarmID)

	deadline := time.After(5 * time.Second)
	for {
		select {
		case got := <-rescanned:
			if got == fix.swarmID {
				rec.Stop()
				fix.mgr.SetOnProvenanceEvent(nil)
				return
			}
		case <-deadline:
			rec.Stop()
			fix.mgr.SetOnProvenanceEvent(nil)
			t.Fatalf("timed out waiting for eventumProvenanceReconciler wake on %s", fix.swarmID)
		}
	}
}

func TestW3F_UnifiedCommonsComputeStoreAndPoolOwnerZeroOvercommit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("unix PGID backend test")
	}
	ctx := context.Background()
	clk, err := supervisor.NewExplicitBootClock("boot-w3f-unified", time.Now().UTC().Add(-time.Hour))
	if err != nil {
		t.Fatalf("NewExplicitBootClock: %v", err)
	}
	dataDir := t.TempDir()
	wsDir := t.TempDir()

	sm, err := swarm.NewManager(nil, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer sm.Close()

	cfg := turnloopbootstrap.Config{
		Enabled:                 true,
		DataDir:                 dataDir,
		PoolID:                  "pool-w3f-unified",
		PoolIncarnation:         "inc-w3f-1",
		RunnerID:                "runner-w3f-1",
		OperatorPrincipal:       "local:w3f-test",
		OperatorCaps:            contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2048},
		ParentLimits:            contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 2048},
		EnforcementMode:         contract.EnforcementProcessGroupBounded,
		HostOS:                  runtime.GOOS,
		AllowPGIDFallback:       true,
		PermittedWorkspaceRoots: []string{wsDir},
		Clock:                   clk,
	}
	stack, _, err := startDagRunnerTurnLoop(ctx, sm, dataDir, cfg, nil)
	if err != nil {
		t.Fatalf("startDagRunnerTurnLoop: %v", err)
	}
	defer closeDagRunnerTurnLoop(stack, 5*time.Second)

	owner := stack.Coordinator().Owner()
	if owner == nil {
		t.Fatalf("expected non-nil commons.Service owner")
	}

	mgr, err := engine.NewManager(nil, dataDir)
	if err != nil {
		t.Fatalf("engine.NewManager: %v", err)
	}
	mgr.SetPoolOwner(owner)
	mgr.SetPoolClock(clk)
	mgr.SetPoolStateDirs(filepath.Join(dataDir, "turnloop"))
	if mgr.PoolOwner() != owner {
		t.Fatalf("mgr.PoolOwner did not retain commons.Service")
	}

	var _ comlinkbridge.FabricaComputeOwner = owner

	_, grantPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	cs, err := owner.ComputeStore(commons.ComputeStoreConfig{
		Key:       grantPriv,
		Isolation: compute.Cooperative,
		Now:       clk.NowUTC,
	})
	if err != nil {
		t.Fatalf("owner.ComputeStore: %v", err)
	}
	defer func() { _ = cs.Close() }()
	if err := cs.Ready(ctx); err != nil {
		t.Fatalf("cs.Ready: %v", err)
	}

	q, err := cs.Quote(ctx)
	if err != nil {
		t.Fatalf("cs.Quote: %v", err)
	}
	if q.Provider != cfg.PoolID || q.FreeCPU != 2000 || q.FreeMemory != 2048 {
		t.Fatalf("unexpected initial quote: %+v", q)
	}

	// Fill full pool capacity via ComputeStore Reserve.
	deadline := clk.NowUTC().Add(5 * time.Minute)
	job1 := compute.Job{
		Provider:   cfg.PoolID,
		TaskID:     "t-full",
		Generation: 1,
		Isolation:  compute.Cooperative,
		Deadline:   deadline,
		MaxCharge:  1_000_000,
		Request: fabrica.ReserveRequest{
			RequestID:       "req-w3f-1",
			Owner:           "peer-alpha",
			CPUMilli:        2000,
			MemoryMiB:       2048,
			DurationSeconds: 30,
		},
	}
	dec1, err := cs.Reserve(ctx, compute.Request{Job: job1})
	if err != nil || dec1.State != compute.Granted {
		t.Fatalf("expected job1 Granted, got state=%q err=%v reason=%q", dec1.State, err, dec1.Reason)
	}

	// Concurrent second reservation must be denied rather than overcommitting.
	job2 := job1
	job2.TaskID = "t-overcommit"
	job2.Request = fabrica.ReserveRequest{
		RequestID:       "req-w3f-2",
		Owner:           "peer-alpha",
		CPUMilli:        1000,
		MemoryMiB:       1024,
		DurationSeconds: 30,
	}
	dec2, err := cs.Reserve(ctx, compute.Request{Job: job2})
	if err != nil {
		t.Fatalf("cs.Reserve(job2) unexpected error: %v", err)
	}
	if dec2.State != compute.Denied {
		t.Fatalf("expected job2 Denied under full pool capacity, got state=%q", dec2.State)
	}

	// Begin & Finish job1 -> pool capacity returns and job3 is granted.
	if _, err := cs.Begin(ctx, job1.Request.RequestID, dec1.Fence); err != nil {
		t.Fatalf("cs.Begin: %v", err)
	}
	if _, err := cs.Finish(ctx, job1.Request.RequestID, dec1.Fence, json.RawMessage(`{"ok":true}`), "done"); err != nil {
		t.Fatalf("cs.Finish: %v", err)
	}

	job3 := job2
	job3.Request.RequestID = "req-w3f-3"
	dec3, err := cs.Reserve(ctx, compute.Request{Job: job3})
	if err != nil || dec3.State != compute.Granted {
		t.Fatalf("expected job3 Granted after job1 Finish, got state=%q err=%v reason=%q", dec3.State, err, dec3.Reason)
	}
}
