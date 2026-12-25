package exchange

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
)

type onboardingTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func newOnboardingTestClock(t time.Time) *onboardingTestClock {
	return &onboardingTestClock{now: t.UTC()}
}

func (c *onboardingTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *onboardingTestClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

type onboardingStubRunner struct {
	mu       sync.Mutex
	ws       string
	runFn    func(ctx context.Context, d compute.Decision) ([]byte, error)
	stopped  []string
	runCount atomic.Int32
}

func (r *onboardingStubRunner) Run(ctx context.Context, d compute.Decision) ([]byte, error) {
	r.runCount.Add(1)
	if r.runFn != nil {
		return r.runFn(ctx, d)
	}
	for _, out := range d.Request.Job.Outputs {
		target := filepath.Join(r.ws, out)
		if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
			return nil, err
		}
		if err := os.WriteFile(target, []byte("verified-output:"+d.Request.Job.Request.RequestID+"\n"), 0o600); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func (r *onboardingStubRunner) Stop(_ context.Context, unit string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopped = append(r.stopped, unit)
	return nil
}

func (r *onboardingStubRunner) StoppedUnits() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.stopped))
	copy(out, r.stopped)
	return out
}

func makeOnboardingCard(t *testing.T, partyID, peerChar, daemonChar string, profiles []compute.ProfileQuote) (PeerCard, secrets) {
	t.Helper()
	k, err := newKeys(partyID)
	if err != nil {
		t.Fatal(err)
	}
	pins, err := k.public()
	if err != nil {
		t.Fatal(err)
	}
	card := PeerCard{
		Schema:   PeerCardSchema,
		PartyID:  partyID,
		Peer:     strings.Repeat(peerChar, 128),
		DaemonID: strings.Repeat(daemonChar, 64),
		Pins:     pins,
		Profiles: profiles,
	}
	if err := card.Validate(); err != nil {
		t.Fatalf("card.Validate(%s): %v", partyID, err)
	}
	return card, k
}

func TestPeerCardVerifyPreviewAndExplicitApproval(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	host := makeBundleTestInitConfig(t, root, "host-local")
	if host.Config.Enabled {
		t.Fatal("initialized provider config must default to enabled=false")
	}

	peerCard, _ := makeOnboardingCard(t, "peer-alpha", "a", "1", []compute.ProfileQuote{{
		Name:           "repro-build",
		Isolation:      compute.Cooperative,
		CPUMilli:       1000,
		MemoryMiB:      1024,
		TimeoutSeconds: 120,
		MaxCharge:      250,
		Outputs:        []string{"out/result.txt"},
	}})
	rawCard, err := json.MarshalIndent(peerCard, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	cardDigest := PeerCardBytesDigest(rawCard)

	// 1. VerifyPeerCardBytes enforces digest, size, peer, and ParsePeerCard strictness.
	verifiedCard, fp, err := VerifyPeerCardBytes(rawCard, cardDigest, int64(len(rawCard)), peerCard.Peer, "operator-alpha")
	if err != nil {
		t.Fatalf("VerifyPeerCardBytes: %v", err)
	}
	if verifiedCard.PartyID != peerCard.PartyID || !strings.HasPrefix(fp, "sha256:") {
		t.Fatalf("unexpected verified card=%+v fp=%q", verifiedCard, fp)
	}
	if _, _, err := VerifyPeerCardBytes(rawCard, "sha256:"+strings.Repeat("0", 64), int64(len(rawCard)), peerCard.Peer, ""); !errors.Is(err, ErrPeerCardDigestMismatch) {
		t.Fatalf("expected ErrPeerCardDigestMismatch, got %v", err)
	}
	if _, _, err := VerifyPeerCardBytes(rawCard, cardDigest, int64(len(rawCard))+1, peerCard.Peer, ""); !errors.Is(err, ErrPeerCardSizeMismatch) {
		t.Fatalf("expected ErrPeerCardSizeMismatch, got %v", err)
	}
	if _, _, err := VerifyPeerCardBytes(rawCard, cardDigest, int64(len(rawCard)), strings.Repeat("z", 128), ""); !errors.Is(err, ErrPeerCardPeerMismatch) {
		t.Fatalf("expected ErrPeerCardPeerMismatch, got %v", err)
	}

	// Private key field inside peer card JSON must be rejected even with matching digest.
	secretJSON := []byte(`{"schema":"nectere-compute/peer-card/v1","private_key":"leaked"}`)
	if _, _, err := VerifyPeerCardBytes(secretJSON, PeerCardBytesDigest(secretJSON), int64(len(secretJSON)), "", ""); err == nil || !strings.Contains(err.Error(), "private") {
		t.Fatalf("expected private key rejection, got %v", err)
	}

	// 2. Write a strict Comlink policy (incoming=false, allow_unknown=false) and preview.
	polPath := filepath.Join(root, "comlink_policy.json")
	polOutPath := filepath.Join(root, "comlink_policy_out.json")
	blockedPeer := strings.Repeat("f", 128)
	initialPol := ComlinkPolicy{
		Incoming:     false,
		AllowUnknown: false,
		Allowed:      []string{},
		Blocked:      []string{blockedPeer},
	}
	polBytes, _ := json.MarshalIndent(initialPol, "", "  ")
	if err := os.WriteFile(polPath, polBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	recip := &compute.ReciprocityPolicy{LocalCreditLimit: 500, PeerCreditLimit: 500, Resource: "compute"}
	preview, err := PreviewPeerCardPairing(host.Config, &initialPol, verifiedCard, recip, "operator-alpha")
	if err != nil {
		t.Fatalf("PreviewPeerCardPairing: %v", err)
	}
	if !preview.CanApprove || preview.Identity.Action != "add" || preview.CardFingerprint != fp {
		t.Fatalf("unexpected preview: %+v", preview)
	}
	if preview.Permissions.ProviderEnabledBefore || preview.Permissions.ProviderEnabledAfter {
		t.Fatalf("preview must preserve enabled=false: %+v", preview.Permissions)
	}
	if preview.Permissions.AllowUnknownBefore || preview.Permissions.AllowUnknownAfter || preview.Permissions.IncomingAfter {
		t.Fatalf("preview must not loosen allowlist/incoming: %+v", preview.Permissions)
	}
	if !preview.Reciprocity.Changed || len(preview.Profiles.ProposedPeerProfiles) != 1 {
		t.Fatalf("expected reciprocity & profile diff in preview: %+v", preview)
	}
	// Verify preview mutated nothing on disk.
	beforeCfg, err := Load(host.ConfigPath)
	if err != nil || len(beforeCfg.AllPeers()) != 0 {
		t.Fatalf("preview must be read-only; peers=%d err=%v", len(beforeCfg.AllPeers()), err)
	}

	// 3. Approval gates: non-human, unapproved, wrong fingerprint, missing method must fail.
	if _, err := ApprovePeerCardPairing(verifiedCard, PeerCardPairingApproval{
		ActorIsHuman: false, Approved: true, VerifiedFingerprint: fp, VerifiedMethod: "voice", ExpectedConfigPath: host.ConfigPath,
	}); !errors.Is(err, ErrHumanApprovalRequired) {
		t.Fatalf("expected ErrHumanApprovalRequired for non-human, got %v", err)
	}
	if _, err := ApprovePeerCardPairing(verifiedCard, PeerCardPairingApproval{
		ActorIsHuman: true, Approved: false, VerifiedFingerprint: fp, VerifiedMethod: "voice", ExpectedConfigPath: host.ConfigPath,
	}); !errors.Is(err, ErrHumanApprovalRequired) {
		t.Fatalf("expected ErrHumanApprovalRequired when Approved=false, got %v", err)
	}
	if _, err := ApprovePeerCardPairing(verifiedCard, PeerCardPairingApproval{
		ActorIsHuman: true, Approved: true, VerifiedFingerprint: "sha256:" + strings.Repeat("9", 64), VerifiedMethod: "voice", ExpectedConfigPath: host.ConfigPath,
	}); !errors.Is(err, ErrFingerprintMismatch) {
		t.Fatalf("expected ErrFingerprintMismatch, got %v", err)
	}

	// Blocked peer in Comlink policy must be rejected cleanly.
	blockedCard, _ := makeOnboardingCard(t, "peer-blocked", "f", "9", nil)
	blockedFP, _ := PeerCardFingerprint(blockedCard)
	if _, err := ApprovePeerCardPairing(blockedCard, PeerCardPairingApproval{
		ActorIsHuman: true, Approved: true, VerifiedFingerprint: blockedFP, VerifiedMethod: "in-person",
		ExpectedConfigPath: host.ConfigPath, ComlinkPolicyInPath: polPath, ComlinkPolicyOutPath: polOutPath, UpdateComlinkAllowlist: true,
	}); !errors.Is(err, ErrPeerBlockedByPolicy) {
		t.Fatalf("expected ErrPeerBlockedByPolicy, got %v", err)
	}

	// 4. Valid explicit human approval commits peer, NEVER enables provider, NEVER loosens allow_unknown.
	res, err := ApprovePeerCardPairing(verifiedCard, PeerCardPairingApproval{
		ActorIsHuman:           true,
		Approved:               true,
		VerifiedFingerprint:    fp,
		VerifiedMethod:         "out-of-band-voice",
		ExpectedConfigPath:     host.ConfigPath,
		Reciprocity:            recip,
		ExpectedOperator:       "operator-alpha",
		UpdateComlinkAllowlist: true,
		ComlinkPolicyInPath:    polPath,
		ComlinkPolicyOutPath:   polOutPath,
	})
	if err != nil {
		t.Fatalf("ApprovePeerCardPairing: %v", err)
	}
	if res.AlreadyPaired || res.Config.Enabled || len(res.Config.AllPeers()) != 1 {
		t.Fatalf("unexpected pairing result: enabled=%v peers=%d already=%v", res.Config.Enabled, len(res.Config.AllPeers()), res.AlreadyPaired)
	}
	if res.ComlinkPolicy == nil || res.ComlinkPolicy.AllowUnknown || res.ComlinkPolicy.Incoming || len(res.ComlinkPolicy.Allowed) != 1 || res.ComlinkPolicy.Allowed[0] != verifiedCard.Peer {
		t.Fatalf("unexpected merged comlink policy: %+v", res.ComlinkPolicy)
	}

	// 5. Idempotent re-approval succeeds as AlreadyPaired without duplicating.
	res2, err := ApprovePeerCardPairing(verifiedCard, PeerCardPairingApproval{
		ActorIsHuman: true, Approved: true, VerifiedFingerprint: fp, VerifiedMethod: "out-of-band-voice",
		ExpectedConfigPath: host.ConfigPath, Reciprocity: recip,
	})
	if err != nil || !res2.AlreadyPaired || len(res2.Config.AllPeers()) != 1 {
		t.Fatalf("expected idempotent AlreadyPaired, got already=%v peers=%d err=%v", res2.AlreadyPaired, len(res2.Config.AllPeers()), err)
	}

	// 6. Conflicting compute identity (same party_id, different keys) MUST be rejected, never silently overwritten.
	conflictCard, _ := makeOnboardingCard(t, "peer-alpha", "c", "3", nil)
	conflictFP, _ := PeerCardFingerprint(conflictCard)
	if _, err := ApprovePeerCardPairing(conflictCard, PeerCardPairingApproval{
		ActorIsHuman: true, Approved: true, VerifiedFingerprint: conflictFP, VerifiedMethod: "voice",
		ExpectedConfigPath: host.ConfigPath,
	}); !errors.Is(err, ErrPairingConflict) {
		t.Fatalf("expected ErrPairingConflict on key swap for existing party_id, got %v", err)
	}
}

func TestComputeProposalChainCompetingPactumAndZeroHoldSimulation(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	aliceParty, err := pactum.GenerateKeypair("alice-req")
	if err != nil {
		t.Fatal(err)
	}
	bobParty, err := pactum.GenerateKeypair("bob-prov")
	if err != nil {
		t.Fatal(err)
	}

	attachmentDigest := PeerCardBytesDigest([]byte("attached-dataset-manifest"))
	rev1 := ComputeProposal{
		Schema:               ComputeProposalSchema,
		NegotiationID:        "neg-repro-1",
		Revision:             1,
		Proposer:             "alice-req",
		Owner:                "alice-req",
		Provider:             "bob-prov",
		Profile:              "repro-build",
		JobSpecDigest:        PeerCardBytesDigest([]byte(`{"recipe":"v1"}`)),
		AttachmentFileDigest: attachmentDigest,
		CPUMilli:             1000,
		MemoryMiB:            1024,
		MaxDurationSeconds:   120,
		MaxCharge:            300,
		Currency:             "USD",
		WorkspaceScope:       "workspace/repro",
		PermittedOutputs:     []string{"out/result.txt"},
		ValidFrom:            now,
		ValidUntil:           now.Add(2 * time.Hour),
		Deadline:             now.Add(90 * time.Minute),
	}

	env1, err := SignComputeProposal(rev1, aliceParty)
	if err != nil {
		t.Fatalf("SignComputeProposal rev1: %v", err)
	}
	if env1.ProposalDigest == attachmentDigest {
		t.Fatal("proposal digest must be distinct from attachment file byte digest")
	}
	if err := VerifyComputeProposal(env1, aliceParty.PublicDoc()); err != nil {
		t.Fatalf("VerifyComputeProposal rev1: %v", err)
	}
	if err := VerifyComputeProposal(env1, bobParty.PublicDoc()); err == nil {
		t.Fatal("expected VerifyComputeProposal to fail under wrong trusted key")
	}

	// Counterproposal rev 2 chained to rev 1.
	rev2 := rev1
	rev2.Revision = 2
	rev2.PreviousProposalDigest = env1.ProposalDigest
	rev2.Proposer = "bob-prov"
	rev2.MaxCharge = 240
	rev2.MaxDurationSeconds = 90
	if err := ValidateProposalTransition(&rev1, rev2, rev1.EffectiveDeadline()); err != nil {
		t.Fatalf("ValidateProposalTransition rev1->rev2: %v", err)
	}

	// Extending locked deadline must fail.
	rev2Extend := rev2
	rev2Extend.Deadline = rev1.EffectiveDeadline().Add(10 * time.Minute)
	rev2Extend.ValidUntil = rev1.EffectiveDeadline().Add(10 * time.Minute)
	if err := ValidateProposalTransition(&rev1, rev2Extend, rev1.EffectiveDeadline()); !errors.Is(err, ErrProposalChainBroken) {
		t.Fatalf("expected ErrProposalChainBroken on deadline extension, got %v", err)
	}

	// Competing rev 2 branching from same rev 1 must be detected and require review.
	rev2Competing := rev2
	rev2Competing.MaxCharge = 260
	conflict, digests, err := DetectCompetingProposalRevision([]ComputeProposal{rev1, rev2}, rev2Competing)
	if !conflict || !errors.Is(err, ErrCompetingProposalRevision) || len(digests) != 1 {
		t.Fatalf("expected competing revision conflict, got conflict=%v digests=%v err=%v", conflict, digests, err)
	}

	// Pactum policy checks: feasible vs infeasible limits.
	okPactum, err := EvaluateComputeProposalPactum(rev2, ComputePolicyLimits{
		PartyID:            "alice-req",
		AllowedProfiles:    []string{"repro-build"},
		MaxCPUMilli:        1000,
		MaxMemoryMiB:       1024,
		MaxDurationSeconds: 120,
		MaxCharge:          300,
	})
	if err != nil || !okPactum.Feasible || okPactum.Proposal == nil {
		t.Fatalf("expected feasible Pactum check, got %+v err=%v", okPactum, err)
	}
	badPactum, err := EvaluateComputeProposalPactum(rev2, ComputePolicyLimits{
		PartyID:            "alice-req",
		AllowedProfiles:    []string{"other-profile"},
		MaxCPUMilli:        500,
		MaxMemoryMiB:       512,
		MaxDurationSeconds: 30,
		MaxCharge:          100,
	})
	if err != nil || badPactum.Feasible || len(badPactum.Conflicts) < 4 {
		t.Fatalf("expected infeasible Pactum check with conflicts, got %+v err=%v", badPactum, err)
	}

	// Zero-hold Fabrica simulation via Scheduler.Plan.
	machine := fabrica.Machine{
		ID:        "bob-prov",
		CPUMilli:  1000,
		MemoryMiB: 1024,
		Cost:      fabrica.CostModel{BasePerSec: 1, CPUCorePerSec: 1},
	}
	sched, err := fabrica.NewScheduler(fabrica.Inventory{Machines: []fabrica.Machine{machine}}, fabrica.WithClock(fabrica.NewManualClock(now)))
	if err != nil {
		t.Fatal(err)
	}
	sim, err := SimulateComputeProposalOnScheduler(sched, rev2)
	if err != nil {
		t.Fatalf("SimulateComputeProposalOnScheduler: %v", err)
	}
	if !sim.FitsNow || sim.HoldsCapacity || sim.EstimatedCost != 180 {
		t.Fatalf("unexpected simulation result: %+v", sim)
	}
	snap := sched.Snapshot()
	if snap.ActiveReservations != 0 || snap.UsedCPUMilli != 0 || snap.UsedMemoryMiB != 0 || snap.TotalSpent != 0 {
		t.Fatalf("simulation must hold ZERO Fabrica capacity: %+v", snap)
	}
}

type providerFixture struct {
	root        string
	provDir     string
	provWS      string
	ledgerPath  string
	clock       *onboardingTestClock
	provCfg     Config
	provKeys    secrets
	provDaemon  *nex.Identity
	peerAKeys   secrets
	peerADaemon *nex.Identity
	peerBKeys   secrets
	peerBDaemon *nex.Identity
	ledger      *compute.Ledger
	reciprocity *compute.ReciprocityLedger
	authority   *compute.Authority
	runner      *onboardingStubRunner
	provider    *LiveComputeProvider
}

func newProviderFixture(t *testing.T, start time.Time, runnerFn func(context.Context, compute.Decision) ([]byte, error)) *providerFixture {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "nx-posta-comp-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	provDir := filepath.Join(root, "prov")
	provWS := filepath.Join(root, "prov-ws")
	makePrivateDir(t, provDir)
	makePrivateDir(t, filepath.Join(provWS, "out"))

	provKeys, err := newKeys("prov-node")
	if err != nil {
		t.Fatal(err)
	}
	peerAKeys, err := newKeys("req-alice")
	if err != nil {
		t.Fatal(err)
	}
	peerBKeys, err := newKeys("req-carol")
	if err != nil {
		t.Fatal(err)
	}
	provDaemon, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	peerADaemon, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	peerBDaemon, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	peerAPins, _ := peerAKeys.public()
	peerBPins, _ := peerBKeys.public()
	peerADPub, _ := peerADaemon.Public()
	peerBDPub, _ := peerBDaemon.Public()

	recipPol := &compute.ReciprocityPolicy{LocalCreditLimit: 1000, PeerCreditLimit: 500, Resource: "compute"}
	spec := leaseworker.Spec{
		Workspace:      provWS,
		Command:        []string{"/bin/true"},
		WriteDirs:      []string{"out"},
		CPUPercent:     100,
		MemoryBytes:    1 << 30,
		TimeoutSeconds: 60,
	}
	provCfg := Config{
		Dir: provDir,
		Machine: fabrica.Machine{
			ID:        "prov-node",
			CPUMilli:  1000,
			MemoryMiB: 1024,
			Labels:    map[string]string{"isolation": compute.Cooperative},
			Cost:      fabrica.CostModel{BasePerSec: 1, CPUCorePerSec: 1},
		},
		Profile: compute.Profile{
			Name:      "repro-build",
			Isolation: compute.Cooperative,
			Outputs:   []string{"out/result.txt"},
			MaxCharge: 300,
			Spec:      spec,
		},
		DefaultReciprocity: recipPol,
		Peers: []PeerConfig{
			{Peer: strings.Repeat("a", 128), DaemonID: peerADPub.ID(), Pins: peerAPins, Reciprocity: recipPol},
			{Peer: strings.Repeat("c", 128), DaemonID: peerBDPub.ID(), Pins: peerBPins, Reciprocity: recipPol},
		},
		Enabled: true,
	}
	if err := provCfg.validate(); err != nil {
		t.Fatalf("provCfg.validate: %v", err)
	}

	clk := newOnboardingTestClock(start)
	f := &providerFixture{
		root:        root,
		provDir:     provDir,
		provWS:      provWS,
		ledgerPath:  filepath.Join(provDir, "provider.sqlite"),
		clock:       clk,
		provCfg:     provCfg,
		provKeys:    provKeys,
		provDaemon:  &provDaemon,
		peerAKeys:   peerAKeys,
		peerADaemon: &peerADaemon,
		peerBKeys:   peerBKeys,
		peerBDaemon: &peerBDaemon,
	}
	f.open(t, runnerFn)
	return f
}

func (f *providerFixture) open(t *testing.T, runnerFn func(context.Context, compute.Decision) ([]byte, error)) {
	t.Helper()
	ledger, err := compute.OpenLedger(compute.LedgerConfig{
		Path:    f.ledgerPath,
		Machine: f.provCfg.Machine,
		Key:     f.provKeys.Grant,
		Now:     f.clock.Now,
	})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	recip, err := compute.NewReciprocityLedger(ledger.DB(), f.provCfg.Machine.ID)
	if err != nil {
		_ = ledger.Close()
		t.Fatalf("NewReciprocityLedger: %v", err)
	}
	for _, pc := range f.provCfg.AllPeers() {
		if err := recip.ConfigurePeer(t.Context(), pc.Pins.Party.PartyID, *f.provCfg.reciprocityFor(pc)); err != nil {
			_ = ledger.Close()
			t.Fatalf("ConfigurePeer: %v", err)
		}
	}
	runner := &onboardingStubRunner{ws: f.provWS, runFn: runnerFn}
	provPins, _ := f.provKeys.public()

	var lp *LiveComputeProvider
	auth, err := compute.NewMultiProfileAuthority(t.Context(), ledger, provPins.Grant, compute.AuthorityOptions{
		Profiles:      f.provCfg.AllProfiles(),
		MaxConcurrent: 1,
		RunnerFactory: func(leaseworker.Spec) (compute.Runner, error) { return runner, nil },
		OnSettle: func(cbCtx context.Context, d compute.Decision) {
			if lp != nil {
				_, _ = lp.settleReciprocityOnce(cbCtx, d)
			}
		},
	}, &f.provKeys.Builder, f.clock.Now)
	if err != nil {
		_ = ledger.Close()
		t.Fatalf("NewMultiProfileAuthority: %v", err)
	}
	lp, err = NewLiveComputeProvider(f.provCfg, f.provKeys.Party, f.provKeys.Grant, ledger, auth, recip, f.clock.Now)
	if err != nil {
		_ = auth.Shutdown(t.Context())
		_ = ledger.Close()
		t.Fatalf("NewLiveComputeProvider: %v", err)
	}
	f.ledger = ledger
	f.reciprocity = recip
	f.authority = auth
	f.runner = runner
	f.provider = lp
	t.Cleanup(func() {
		if f.authority == auth {
			_ = auth.Shutdown(context.Background())
		}
		if f.ledger == ledger {
			_ = ledger.Close()
		}
	})
}

func (f *providerFixture) matchingProposal(owner, negID string) ComputeProposal {
	now := f.clock.Now()
	return ComputeProposal{
		Schema:             ComputeProposalSchema,
		NegotiationID:      negID,
		Revision:           1,
		Proposer:           owner,
		Owner:              owner,
		Provider:           f.provCfg.Machine.ID,
		Profile:            f.provCfg.Profile.Name,
		ProfileDigest:      f.provCfg.Profile.Spec.Digest(f.provCfg.Profile.Spec.Workspace),
		CPUMilli:           1000,
		MemoryMiB:          1024,
		MaxDurationSeconds: 60,
		MaxCharge:          300,
		WorkspaceScope:     "repro-scope",
		PermittedOutputs:   []string{"out/result.txt"},
		ValidFrom:          now.Add(-5 * time.Minute),
		ValidUntil:         now.Add(1 * time.Hour),
		Deadline:           now.Add(1 * time.Hour),
	}
}

func (f *providerFixture) prepareReserveInput(t *testing.T, ownerKeys secrets, ownerDaemon *nex.Identity, callID string, prop ComputeProposal) LiveReserveInput {
	t.Helper()
	nonce, err := NewOfferNonce()
	if err != nil {
		t.Fatal(err)
	}
	offer, err := f.provider.IssueFreshOffer(callID, nonce, ownerKeys.Party.PartyID, prop.Profile)
	if err != nil {
		t.Fatalf("IssueFreshOffer: %v", err)
	}
	provApp, _, err := f.provider.ApproveOffer(t.Context(), offer.Job)
	if err != nil {
		t.Fatalf("ApproveOffer: %v", err)
	}
	ownerPub, _ := ownerDaemon.Public()
	provPub, _ := f.provDaemon.Public()
	pins := map[string]string{
		ownerKeys.Party.PartyID:  ownerKeys.Party.PublicKey,
		f.provKeys.Party.PartyID: f.provKeys.Party.PublicKey,
	}
	req, spec, err := BuildLiveComputeRequest(offer.Job, ownerKeys.Party, provApp, pins, ownerPub, provPub)
	if err != nil {
		t.Fatalf("BuildLiveComputeRequest: %v", err)
	}
	return LiveReserveInput{
		CallID:           callID,
		Nonce:            nonce,
		Offer:            offer,
		ReviewedProposal: prop,
		Request:          req,
		ProtocolSpec:     spec,
		OwnerDaemonID:    ownerPub.ID(),
		ProviderDaemonID: provPub.ID(),
		RequesterConsent: true,
		ProviderConsent:  true,
	}
}

func TestLiveOfferBindingTermChangeReReviewAndZeroAllocBeforeConsent(t *testing.T) {
	start := time.Date(2026, 12, 25, 13, 0, 0, 0, time.UTC)
	f := newProviderFixture(t, start, nil)
	prop := f.matchingProposal("req-alice", "neg-live-1")

	// Simulation must report FitsNow with ZERO held capacity.
	sim, err := f.provider.SimulateProposal(t.Context(), prop)
	if err != nil || !sim.FitsNow || sim.HoldsCapacity || sim.EstimatedCost != 120 {
		t.Fatalf("unexpected simulation: %+v err=%v", sim, err)
	}
	if active, _ := f.provider.Active(t.Context()); len(active) != 0 {
		t.Fatalf("simulation must not allocate holds, got %d", len(active))
	}

	in := f.prepareReserveInput(t, f.peerAKeys, f.peerADaemon, "call-live-1", prop)

	// 1. Missing consent must fail with ZERO allocation and ZERO reciprocity escrow.
	noReqConsent := in
	noReqConsent.RequesterConsent = false
	if _, err := f.provider.ReserveWithLease(t.Context(), noReqConsent); !errors.Is(err, ErrReservationConsentRequired) {
		t.Fatalf("expected ErrReservationConsentRequired, got %v", err)
	}
	noProvConsent := in
	noProvConsent.ProviderConsent = false
	if _, err := f.provider.ReserveWithLease(t.Context(), noProvConsent); !errors.Is(err, ErrReservationConsentRequired) {
		t.Fatalf("expected ErrReservationConsentRequired, got %v", err)
	}

	// 2. Call/nonce/signature/expiry mismatches must fail verification with ZERO allocation.
	wrongCall := in
	wrongCall.CallID = "call-other"
	if _, err := f.provider.ReserveWithLease(t.Context(), wrongCall); !errors.Is(err, ErrOfferVerificationFailed) {
		t.Fatalf("expected ErrOfferVerificationFailed on wrong call, got %v", err)
	}
	wrongNonce := in
	wrongNonce.Nonce = strings.Repeat("0", 32)
	if _, err := f.provider.ReserveWithLease(t.Context(), wrongNonce); !errors.Is(err, ErrOfferVerificationFailed) {
		t.Fatalf("expected ErrOfferVerificationFailed on wrong nonce, got %v", err)
	}
	badSig := in
	badSig.Offer.Proof = make([]byte, ed25519.SignatureSize)
	if _, err := f.provider.ReserveWithLease(t.Context(), badSig); !errors.Is(err, ErrOfferVerificationFailed) {
		t.Fatalf("expected ErrOfferVerificationFailed on forged signature, got %v", err)
	}

	// 3. Any term drift from the last mutually reviewed proposal forces re-review.
	driftedProp := prop
	driftedProp.MaxCharge = 250 // Offer has MaxCharge=300
	driftedIn := in
	driftedIn.ReviewedProposal = driftedProp
	res, err := f.provider.ReserveWithLease(t.Context(), driftedIn)
	if !errors.Is(err, ErrOfferTermsChanged) || !res.Comparison.RequiresReReview || len(res.Comparison.Mismatches) == 0 {
		t.Fatalf("expected ErrOfferTermsChanged requiring re-review, got res=%+v err=%v", res, err)
	}

	// Confirm ZERO allocations and ZERO credit debits occurred across all rejected attempts.
	if active, _ := f.provider.Active(t.Context()); len(active) != 0 {
		t.Fatalf("rejected attempts must leave zero active holds, got %d", len(active))
	}
	if q, err := f.provider.Quote(t.Context()); err != nil || q.FreeCPU != 1000 || q.FreeMemory != 1024 {
		t.Fatalf("expected 100%% free capacity before consent, got %+v err=%v", q, err)
	}
	if bal, err := f.provider.ReciprocityBalance(t.Context(), "req-alice"); err != nil || bal.PeerAvailable != 500 || bal.Reserved != 0 {
		t.Fatalf("expected untouched reciprocity balance before consent, got %+v err=%v", bal, err)
	}
}

func TestCompetingRequestsSingleSlotAndNoDoubleChargeOnReplay(t *testing.T) {
	start := time.Date(2026, 12, 25, 14, 0, 0, 0, time.UTC)
	f := newProviderFixture(t, start, nil)

	inA := f.prepareReserveInput(t, f.peerAKeys, f.peerADaemon, "call-race-a", f.matchingProposal("req-alice", "neg-a"))
	inB := f.prepareReserveInput(t, f.peerBKeys, f.peerBDaemon, "call-race-b", f.matchingProposal("req-carol", "neg-b"))

	// Race two competing requests for the single slot concurrently.
	barrier := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]LiveReserveResult, 2)
	errs := make([]error, 2)
	inputs := []LiveReserveInput{inA, inB}
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-barrier
			results[idx], errs[idx] = f.provider.ReserveWithLease(t.Context(), inputs[idx])
		}(i)
	}
	close(barrier)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("competing reserve[%d] returned unexpected error: %v", i, err)
		}
	}
	grantedIdx, deniedIdx := -1, -1
	for i, r := range results {
		switch r.Decision.State {
		case compute.Granted:
			if grantedIdx >= 0 {
				t.Fatalf("TWO competing requests were granted for ONE slot: %+v", results)
			}
			grantedIdx = i
		case compute.Denied:
			deniedIdx = i
		default:
			t.Fatalf("unexpected state[%d]: %q", i, r.Decision.State)
		}
	}
	if grantedIdx < 0 || deniedIdx < 0 {
		t.Fatalf("expected exactly one Granted and one Denied, got states [%s, %s]", results[0].Decision.State, results[1].Decision.State)
	}

	// Active holds == 1; denied requester's reciprocity credit was rolled back.
	if active, _ := f.provider.Active(t.Context()); len(active) != 1 {
		t.Fatalf("expected 1 active grant, got %d", len(active))
	}
	deniedParty := inputs[deniedIdx].Request.Job.Request.Owner
	if bal, err := f.provider.ReciprocityBalance(t.Context(), deniedParty); err != nil || bal.PeerAvailable != 500 || bal.Reserved != 0 {
		t.Fatalf("denied peer %q reciprocity not rolled back: %+v err=%v", deniedParty, bal, err)
	}

	// Simulation while slot is occupied must accurately report FitsNow=false with zero new hold.
	simBusy, err := f.provider.SimulateProposal(t.Context(), inputs[deniedIdx].ReviewedProposal)
	if err != nil || simBusy.FitsNow || simBusy.HoldsCapacity || simBusy.ActiveHoldsObserved != 1 {
		t.Fatalf("expected busy simulation FitsNow=false, got %+v err=%v", simBusy, err)
	}

	// Replay the winning reservation -> idempotent, exact same fence, no extra charge/escrow.
	winnerIn := inputs[grantedIdx]
	winDec := results[grantedIdx].Decision
	winnerParty := winnerIn.Request.Job.Request.Owner
	replayRes, err := f.provider.ReserveWithLease(t.Context(), winnerIn)
	if err != nil || !replayRes.IdempotentReplay || replayRes.Decision.Fence != winDec.Fence || replayRes.Decision.State != compute.Granted {
		t.Fatalf("unexpected reserve replay: %+v err=%v", replayRes, err)
	}

	// Start and run the winning job to completion.
	if _, err := f.provider.StartGranted(t.Context(), winDec.Request.Job.Request.RequestID, winDec.Fence); err != nil {
		t.Fatalf("StartGranted: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	var finalDec compute.Decision
	for {
		st, err := f.provider.Status(t.Context(), winDec.Request.Job.Request.RequestID)
		if err != nil {
			t.Fatalf("Status: %v", err)
		}
		if st.State == compute.Released {
			finalDec = st
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("job did not complete in time; state=%q", st.State)
		}
		time.Sleep(15 * time.Millisecond)
	}
	if finalDec.Reason != "" {
		t.Fatalf("expected clean completion, got reason=%q", finalDec.Reason)
	}

	// Verify normal compute evidence handling.
	provPins, _ := f.provKeys.public()
	evVer, err := VerifyComputeResultEvidence(winDec.Request.Job, finalDec, provPins.Builder)
	if err != nil || !strings.HasPrefix(evVer.EvidenceDigest, "sha256:") || len(evVer.LegatusReport) == 0 {
		t.Fatalf("VerifyComputeResultEvidence failed: %+v err=%v", evVer, err)
	}

	// Replay ReserveWithLease, ReleaseSlotOnce, and Finish multiple times -> ZERO double charge!
	for range 3 {
		if _, _, err := f.provider.ReleaseSlotOnce(t.Context(), winDec.Request.Job.Request.RequestID); err != nil {
			t.Fatalf("ReleaseSlotOnce replay failed: %v", err)
		}
		if rr, err := f.provider.ReserveWithLease(t.Context(), winnerIn); err != nil || rr.Decision.State != compute.Released || rr.Decision.Fence != winDec.Fence {
			t.Fatalf("post-release reserve replay failed: %+v err=%v", rr, err)
		}
	}

	// Assert exact single charge in SQLite charges table and single debit in reciprocity ledger.
	var chargeCount int
	var chargeSum int64
	if err := f.ledger.DB().QueryRowContext(t.Context(),
		`SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM charges WHERE request_id = ?`,
		winDec.Request.Job.Request.RequestID,
	).Scan(&chargeCount, &chargeSum); err != nil {
		t.Fatalf("query charges: %v", err)
	}
	if chargeCount != 1 || chargeSum != finalDec.Cost || finalDec.Cost <= 0 {
		t.Fatalf("expected exactly 1 charge of %d, got count=%d sum=%d", finalDec.Cost, chargeCount, chargeSum)
	}
	balAfter, err := f.provider.ReciprocityBalance(t.Context(), winnerParty)
	if err != nil {
		t.Fatalf("ReciprocityBalance: %v", err)
	}
	wantAvail := uint64(500) - uint64(finalDec.Cost)
	if balAfter.PeerAvailable != wantAvail || balAfter.Reserved != 0 {
		t.Fatalf("expected single debit (avail=%d, reserved=0), got %+v", wantAvail, balAfter)
	}

	// Capacity restored to 100%.
	if q, err := f.provider.Quote(t.Context()); err != nil || q.FreeCPU != 1000 || q.FreeMemory != 1024 {
		t.Fatalf("expected full capacity restored after completion, got %+v err=%v", q, err)
	}
}

func TestInterruptedJobCrashRecoveryAndExpirySingleRelease(t *testing.T) {
	start := time.Date(2026, 12, 25, 15, 0, 0, 0, time.UTC)
	started := make(chan struct{})
	blockRunner := make(chan struct{})
	f := newProviderFixture(t, start, func(ctx context.Context, _ compute.Decision) ([]byte, error) {
		close(started)
		select {
		case <-blockRunner:
		case <-ctx.Done():
		}
		return nil, errors.New("simulated crash")
	})

	// 1. Reserve and start a job; transition to Running is durable in SQLite.
	in := f.prepareReserveInput(t, f.peerAKeys, f.peerADaemon, "call-crash-1", f.matchingProposal("req-alice", "neg-crash"))
	res, err := f.provider.ReserveWithLease(t.Context(), in)
	if err != nil || res.Decision.State != compute.Granted {
		t.Fatalf("ReserveWithLease: %+v err=%v", res, err)
	}
	reqID := res.Decision.Request.Job.Request.RequestID
	if _, err := f.provider.StartGranted(t.Context(), reqID, res.Decision.Fence); err != nil {
		t.Fatalf("StartGranted: %v", err)
	}
	<-started

	// Simulate abrupt crash: close the underlying ledger while the Running row is persisted,
	// without allowing normal completion, then unblock the abandoned goroutine.
	_ = f.ledger.Close()
	close(blockRunner)

	// Reopen ledger + authority + provider on the SAME SQLite file (simulating daemon restart).
	f.open(t, nil)
	if err := f.provider.ReconcileInterrupted(t.Context()); err != nil {
		t.Fatalf("ReconcileInterrupted: %v", err)
	}
	if len(f.runner.StoppedUnits()) == 0 {
		t.Fatal("expected recovery to confirm worker exit via Stop before releasing slot")
	}

	st, err := f.provider.Status(t.Context(), reqID)
	if err != nil || st.State != compute.Released || st.Reason != "interrupted" {
		t.Fatalf("expected Released(interrupted) after restart recovery, got %+v err=%v", st, err)
	}
	// Capacity and reciprocity balance must be 100% restored.
	if q, err := f.provider.Quote(t.Context()); err != nil || q.FreeCPU != 1000 || q.FreeMemory != 1024 {
		t.Fatalf("expected 100%% free capacity after interrupted recovery, got %+v err=%v", q, err)
	}
	if bal, err := f.provider.ReciprocityBalance(t.Context(), "req-alice"); err != nil || bal.PeerAvailable != 500 || bal.Reserved != 0 {
		t.Fatalf("expected full reciprocity credit restored after interruption, got %+v err=%v", bal, err)
	}

	// 2. Expiry path: reserve a new slot, advance clock past expiry, reconcile -> single release restores capacity.
	in2 := f.prepareReserveInput(t, f.peerBKeys, f.peerBDaemon, "call-exp-2", f.matchingProposal("req-carol", "neg-exp"))
	res2, err := f.provider.ReserveWithLease(t.Context(), in2)
	if err != nil || res2.Decision.State != compute.Granted {
		t.Fatalf("second ReserveWithLease after recovery failed: %+v err=%v", res2, err)
	}
	reqID2 := res2.Decision.Request.Job.Request.RequestID
	if q, _ := f.provider.Quote(t.Context()); q.FreeCPU != 0 {
		t.Fatalf("expected slot occupied while Granted, got %+v", q)
	}

	f.clock.Advance(2 * time.Minute)
	if err := f.provider.ReconcileInterrupted(t.Context()); err != nil {
		t.Fatalf("ReconcileInterrupted after expiry: %v", err)
	}
	st2, err := f.provider.Status(t.Context(), reqID2)
	if err != nil || st2.State != compute.Released || st2.Reason != "expired" {
		t.Fatalf("expected Released(expired), got %+v err=%v", st2, err)
	}
	// Repeated ReleaseSlotOnce after expiry is idempotent.
	if stReplay, _, err := f.provider.ReleaseSlotOnce(t.Context(), reqID2); err != nil || stReplay.State != compute.Released || stReplay.Reason != "expired" {
		t.Fatalf("ReleaseSlotOnce replay after expiry failed: %+v err=%v", stReplay, err)
	}
	if q, err := f.provider.Quote(t.Context()); err != nil || q.FreeCPU != 1000 || q.FreeMemory != 1024 {
		t.Fatalf("expected 100%% capacity restored after expiry release, got %+v err=%v", q, err)
	}
	if bal, err := f.provider.ReciprocityBalance(t.Context(), "req-carol"); err != nil || bal.PeerAvailable != 500 || bal.Reserved != 0 {
		t.Fatalf("expected full reciprocity credit restored after expiry, got %+v err=%v", bal, err)
	}
}
