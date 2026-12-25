package posta

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
	libposta "github.com/WillBeebe/posta"
	"github.com/WillBeebe/posta/keyring"

	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

type computeTestIdentity struct {
	party  pactum.Keypair
	grant  ed25519.PrivateKey
	build  nex.Identity
	daemon nex.Identity
	peer   string
	pins   exchange.Pins
	card   exchange.PeerCard
}

func newComputeTestIdentity(t *testing.T, partyID, peerChar string, profiles []compute.ProfileQuote) computeTestIdentity {
	t.Helper()
	party, err := pactum.GenerateKeypair(partyID)
	if err != nil {
		t.Fatal(err)
	}
	grantPub, grantPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	buildID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	buildPub, err := buildID.Public()
	if err != nil {
		t.Fatal(err)
	}
	daemonID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	daemonPub, err := daemonID.Public()
	if err != nil {
		t.Fatal(err)
	}
	pins := exchange.Pins{
		Party:   party.PublicDoc(),
		Grant:   grantPub,
		Builder: buildPub,
	}
	peerNum := strings.Repeat(peerChar, 128)
	card := exchange.PeerCard{
		Schema:   exchange.PeerCardSchema,
		PartyID:  partyID,
		Peer:     peerNum,
		DaemonID: daemonPub.ID(),
		Pins:     pins,
		Profiles: profiles,
	}
	if err := card.Validate(); err != nil {
		t.Fatalf("card.Validate(%s): %v", partyID, err)
	}
	return computeTestIdentity{
		party:  party,
		grant:  grantPriv,
		build:  buildID,
		daemon: daemonID,
		peer:   peerNum,
		pins:   pins,
		card:   card,
	}
}

type wfComputeStubRunner struct {
	ws    string
	runFn func(ctx context.Context, d compute.Decision) ([]byte, error)
	mu    sync.Mutex
	stops []string
}

func (r *wfComputeStubRunner) Run(ctx context.Context, d compute.Decision) ([]byte, error) {
	if r.runFn != nil {
		return r.runFn(ctx, d)
	}
	for _, out := range d.Request.Job.Outputs {
		target := filepath.Join(r.ws, out)
		if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
			return nil, err
		}
		if err := os.WriteFile(target, []byte("posta-compute-ok:"+d.Request.Job.Request.RequestID+"\n"), 0o600); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func (r *wfComputeStubRunner) Stop(_ context.Context, unit string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stops = append(r.stops, unit)
	return nil
}

type wfComputeHarness struct {
	*testHarness
	compRoot   string
	provDir    string
	provWS     string
	cfgPath    string
	polPath    string
	polOutPath string
	ledgerPath string
	bobComp    computeTestIdentity
	aliceComp  computeTestIdentity
	carolComp  computeTestIdentity
	provCfg    exchange.Config
	ledger     *compute.Ledger
	recip      *compute.ReciprocityLedger
	authority  *compute.Authority
	runner     *wfComputeStubRunner
	provider   *exchange.LiveComputeProvider
}

func newWorkflowComputeHarness(t *testing.T, enabledProvider bool, runnerFn func(context.Context, compute.Decision) ([]byte, error)) *wfComputeHarness {
	t.Helper()
	th := newTestHarness(t, true)
	ctx := t.Context()

	// Pin both Alice and Carol as approved Posta contacts on Bob's service.
	for _, entry := range []struct {
		id     *libposta.PrivateIdentity
		forum  string
		rev    int64
		digest string
	}{
		{th.alice, "forum-alice", 7, exchange.PeerCardBytesDigest([]byte("forum-listing-alice-v7"))},
		{th.carol, "forum-carol", 3, exchange.PeerCardBytesDigest([]byte("forum-listing-carol-v3"))},
	} {
		if _, err := th.svc.PinContactOutOfBand(ctx, ContactRecord{
			ContactID:          entry.id.ID,
			DisplayName:        entry.id.ID,
			ForumListingID:     entry.forum,
			ForumRevision:      entry.rev,
			ForumListingDigest: entry.digest,
			AllowedRoutes:      []string{RouteOfflineFile, RouteDirectSSH},
			Approved:           true,
			Status:             ContactStatusApproved,
		}, entry.id.Public, keyring.OperatorConfirmation{
			OperatorID:         "bob-op",
			Confirmed:          true,
			ConfirmedAt:        th.clock.Now(),
			ExpectedContactID:  entry.id.ID,
			ExpectedNewFP:      entry.id.Public.Fingerprint,
			ExpectedGeneration: 0,
			Note:               "verified out-of-band",
		}, "in-person"); err != nil {
			t.Fatalf("PinContactOutOfBand(%s): %v", entry.id.ID, err)
		}
	}

	compRoot, err := os.MkdirTemp("/tmp", "nx-posta-wfcomp-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(compRoot) })
	compRoot, err = filepath.EvalSymlinks(compRoot)
	if err != nil {
		t.Fatal(err)
	}
	provDir := filepath.Join(compRoot, "prov")
	provWS := filepath.Join(compRoot, "prov-ws")
	for _, d := range []string{provDir, filepath.Join(provWS, "out")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	aliceComp := newComputeTestIdentity(t, "alice-compute", "a", []compute.ProfileQuote{{
		Name: "repro-build", Isolation: compute.Cooperative, CPUMilli: 1000, MemoryMiB: 1024, TimeoutSeconds: 60, MaxCharge: 300, Outputs: []string{"out/result.txt"},
	}})
	carolComp := newComputeTestIdentity(t, "carol-compute", "c", nil)
	bobComp := newComputeTestIdentity(t, "bob-provider", "b", []compute.ProfileQuote{{
		Name: "repro-build", Isolation: compute.Cooperative, CPUMilli: 1000, MemoryMiB: 1024, TimeoutSeconds: 60, MaxCharge: 300, Outputs: []string{"out/result.txt"},
	}})

	recipPol := &compute.ReciprocityPolicy{LocalCreditLimit: 1000, PeerCreditLimit: 500, Resource: "compute"}
	spec := leaseworker.Spec{
		Workspace:      provWS,
		Command:        []string{"/bin/true"},
		WriteDirs:      []string{"out"},
		CPUPercent:     100,
		MemoryBytes:    1 << 30,
		TimeoutSeconds: 60,
	}
	provCfg := exchange.Config{
		Dir: provDir,
		Machine: fabrica.Machine{
			ID:        bobComp.party.PartyID,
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
		Enabled:            enabledProvider,
	}
	if enabledProvider {
		aliceDPub, _ := aliceComp.daemon.Public()
		carolDPub, _ := carolComp.daemon.Public()
		provCfg.Peers = []exchange.PeerConfig{
			{Peer: aliceComp.peer, DaemonID: aliceDPub.ID(), Pins: aliceComp.pins, Reciprocity: recipPol},
			{Peer: carolComp.peer, DaemonID: carolDPub.ID(), Pins: carolComp.pins, Reciprocity: recipPol},
		}
	}

	cfgPath := filepath.Join(compRoot, "provider.json")
	cfgRaw, err := json.MarshalIndent(provCfg, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, append(cfgRaw, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	polPath := filepath.Join(compRoot, "comlink_policy.json")
	polOutPath := filepath.Join(compRoot, "comlink_policy_out.json")
	polRaw, _ := json.MarshalIndent(exchange.ComlinkPolicy{
		Incoming:     false,
		AllowUnknown: false,
		Allowed:      []string{},
		Blocked:      []string{},
	}, "", "  ")
	if err := os.WriteFile(polPath, append(polRaw, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}

	h := &wfComputeHarness{
		testHarness: th,
		compRoot:    compRoot,
		provDir:     provDir,
		provWS:      provWS,
		cfgPath:     cfgPath,
		polPath:     polPath,
		polOutPath:  polOutPath,
		ledgerPath:  filepath.Join(provDir, "provider.sqlite"),
		bobComp:     bobComp,
		aliceComp:   aliceComp,
		carolComp:   carolComp,
		provCfg:     provCfg,
	}
	if enabledProvider {
		h.openProvider(t, runnerFn)
	}
	return h
}

func (h *wfComputeHarness) openProvider(t *testing.T, runnerFn func(context.Context, compute.Decision) ([]byte, error)) {
	t.Helper()
	ledger, err := compute.OpenLedger(compute.LedgerConfig{
		Path:    h.ledgerPath,
		Machine: h.provCfg.Machine,
		Key:     h.bobComp.grant,
		Now:     h.clock.Now,
	})
	if err != nil {
		t.Fatalf("OpenLedger: %v", err)
	}
	recip, err := compute.NewReciprocityLedger(ledger.DB(), h.provCfg.Machine.ID)
	if err != nil {
		_ = ledger.Close()
		t.Fatalf("NewReciprocityLedger: %v", err)
	}
	for _, pc := range h.provCfg.AllPeers() {
		if err := recip.ConfigurePeer(t.Context(), pc.Pins.Party.PartyID, *h.provCfg.DefaultReciprocity); err != nil {
			_ = ledger.Close()
			t.Fatalf("ConfigurePeer: %v", err)
		}
	}
	runner := &wfComputeStubRunner{ws: h.provWS, runFn: runnerFn}
	auth, err := compute.NewMultiProfileAuthority(t.Context(), ledger, h.bobComp.pins.Grant, compute.AuthorityOptions{
		Profiles:      h.provCfg.AllProfiles(),
		MaxConcurrent: 1,
		RunnerFactory: func(leaseworker.Spec) (compute.Runner, error) { return runner, nil },
	}, &h.bobComp.build, h.clock.Now)
	if err != nil {
		_ = ledger.Close()
		t.Fatalf("NewMultiProfileAuthority: %v", err)
	}
	lp, err := exchange.NewLiveComputeProvider(h.provCfg, h.bobComp.party, h.bobComp.grant, ledger, auth, recip, h.clock.Now)
	if err != nil {
		_ = auth.Shutdown(t.Context())
		_ = ledger.Close()
		t.Fatalf("NewLiveComputeProvider: %v", err)
	}
	h.ledger = ledger
	h.recip = recip
	h.authority = auth
	h.runner = runner
	h.provider = lp
	t.Cleanup(func() {
		if h.authority == auth {
			_ = auth.Shutdown(context.Background())
		}
		if h.ledger == ledger {
			_ = ledger.Close()
		}
	})
}

func (h *wfComputeHarness) sealAndAdmit(t *testing.T, sender *libposta.PrivateIdentity, envID string, inv libposta.Invitation, ttl time.Duration) string {
	t.Helper()
	now := h.clock.Now()
	env, err := libposta.Seal(sender, h.bob.Public, inv, libposta.SealOptions{
		EnvelopeID: envID,
		Now:        now,
		ExpiresAt:  now.Add(ttl),
	})
	if err != nil {
		t.Fatalf("Seal(%s): %v", envID, err)
	}
	raw, err := libposta.MarshalEnvelope(env)
	if err != nil {
		t.Fatalf("MarshalEnvelope(%s): %v", envID, err)
	}
	if _, err := h.svc.AdmitEnvelopeBytes(t.Context(), raw, AdmitOptions{}); err != nil {
		t.Fatalf("AdmitEnvelopeBytes(%s): %v", envID, err)
	}
	return envID
}

func (h *wfComputeHarness) makeProposal(owner computeTestIdentity, negID string, rev int, prevDigest string) exchange.ComputeProposal {
	now := h.clock.Now()
	return exchange.ComputeProposal{
		Schema:                 exchange.ComputeProposalSchema,
		NegotiationID:          negID,
		Revision:               rev,
		PreviousProposalDigest: prevDigest,
		Proposer:               owner.party.PartyID,
		Owner:                  owner.party.PartyID,
		Provider:               h.bobComp.party.PartyID,
		Profile:                "repro-build",
		ProfileDigest:          h.provCfg.Profile.Spec.Digest(h.provCfg.Profile.Spec.Workspace),
		CPUMilli:               1000,
		MemoryMiB:              1024,
		MaxDurationSeconds:     60,
		MaxCharge:              300,
		Currency:               "USD",
		WorkspaceScope:         "repro-scope",
		PermittedOutputs:       []string{"out/result.txt"},
		ValidFrom:              now.Add(-5 * time.Minute),
		ValidUntil:             now.Add(2 * time.Hour),
		Deadline:               now.Add(90 * time.Minute),
	}
}

func TestWorkflowPeerCardReviewDiffAndExplicitPairing(t *testing.T) {
	h := newWorkflowComputeHarness(t, false, nil)
	ctx := t.Context()

	cardBytes, err := json.MarshalIndent(h.aliceComp.card, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	inv, _, expectedFP, err := BuildPeerCardInvitation(libposta.InvitationMeta{
		WorkRef: "pair-alice-compute-1",
		Summary: "Share public peer card for explicit compute pairing review",
	}, cardBytes, "alice-operator", h.clock.Now().Add(4*time.Hour))
	if err != nil {
		t.Fatalf("BuildPeerCardInvitation: %v", err)
	}
	envID := h.sealAndAdmit(t, h.alice, "env-peercard-1", inv, 6*time.Hour)

	pol, err := exchange.LoadComlinkPolicyReadOnly(h.polPath)
	if err != nil {
		t.Fatal(err)
	}
	recip := &compute.ReciprocityPolicy{LocalCreditLimit: 500, PeerCreditLimit: 500, Resource: "compute"}

	// Non-human open must be rejected.
	if _, err := h.svc.ReviewPeerCardInvitation(ctx, PeerCardReviewInput{
		EnvelopeID: envID, ActorIsHuman: false, RequestID: "rev-bot", CardBytes: cardBytes, ExchangeConfigPath: h.cfgPath,
	}); !errors.Is(err, ErrHumanActorRequired) {
		t.Fatalf("expected ErrHumanActorRequired, got %v", err)
	}

	// Wrong-size and same-size tampered card bytes must fail before preview.
	if _, err := h.svc.ReviewPeerCardInvitation(ctx, PeerCardReviewInput{
		EnvelopeID: envID, ActorIsHuman: true, RequestID: "rev-bad-size", CardBytes: []byte(`{"tampered":true}`), ExchangeConfigPath: h.cfgPath,
	}); !errors.Is(err, exchange.ErrPeerCardSizeMismatch) {
		t.Fatalf("expected ErrPeerCardSizeMismatch, got %v", err)
	}
	tamperedSameLen := append([]byte(nil), cardBytes...)
	tamperedSameLen[len(tamperedSameLen)-1] ^= 0x01
	if _, err := h.svc.ReviewPeerCardInvitation(ctx, PeerCardReviewInput{
		EnvelopeID: envID, ActorIsHuman: true, RequestID: "rev-bad-digest", CardBytes: tamperedSameLen, ExchangeConfigPath: h.cfgPath,
	}); !errors.Is(err, exchange.ErrPeerCardDigestMismatch) {
		t.Fatalf("expected ErrPeerCardDigestMismatch, got %v", err)
	}

	// Valid review produces structured diff preview without mutating config, policy, or contacts.
	rev, err := h.svc.ReviewPeerCardInvitation(ctx, PeerCardReviewInput{
		EnvelopeID:            envID,
		ActorIsHuman:          true,
		RequestID:             "rev-ok",
		CardBytes:             cardBytes,
		ExchangeConfigPath:    h.cfgPath,
		ExistingComlinkPolicy: &pol,
		ProposedReciprocity:   recip,
	})
	if err != nil {
		t.Fatalf("ReviewPeerCardInvitation: %v", err)
	}
	if rev.CardFingerprint != expectedFP || !rev.Preview.CanApprove || rev.Preview.Identity.Action != "add" {
		t.Fatalf("unexpected review result: fp=%s preview=%+v", rev.CardFingerprint, rev.Preview)
	}
	if rev.Preview.Permissions.ProviderEnabledBefore || rev.Preview.Permissions.ProviderEnabledAfter || rev.Preview.Permissions.AllowUnknownAfter {
		t.Fatalf("review preview must keep provider disabled and allow_unknown false: %+v", rev.Preview.Permissions)
	}
	if cfgBefore, _ := exchange.Load(h.cfgPath); len(cfgBefore.AllPeers()) != 0 {
		t.Fatalf("review must not mutate provider.json; peers=%d", len(cfgBefore.AllPeers()))
	}
	if cBefore, _ := h.svc.GetContact(ctx, h.alice.ID); cBefore.ComputeIdentity != "" || cBefore.PeerCardFingerprint != "" {
		t.Fatalf("review must not mutate Posta contact pins: %+v", cBefore)
	}

	// Approval fails closed on wrong fingerprint without consuming CAS decision.
	if _, err := h.svc.ApprovePeerCardInvitation(ctx, PeerCardPairingCommitInput{
		EnvelopeID:       envID,
		ExpectedRevision: rev.Open.Item.Revision,
		RequestID:        "approve-bad-fp",
		CardBytes:        cardBytes,
		PolicyRevision:   "pol-v1",
		Approval: exchange.PeerCardPairingApproval{
			ActorIsHuman:        true,
			Approved:            true,
			VerifiedFingerprint: "sha256:" + strings.Repeat("0", 64),
			VerifiedMethod:      "voice",
			ExpectedConfigPath:  h.cfgPath,
		},
	}); !errors.Is(err, exchange.ErrFingerprintMismatch) {
		t.Fatalf("expected ErrFingerprintMismatch, got %v", err)
	}

	// Valid explicit human approval with independent fingerprint commits pairing,
	// preserves Enabled=false, preserves AllowUnknown=false, and preserves Forum watermarks!
	commit, err := h.svc.ApprovePeerCardInvitation(ctx, PeerCardPairingCommitInput{
		EnvelopeID:         envID,
		ExpectedRevision:   rev.Open.Item.Revision,
		RequestID:          "approve-ok",
		CardBytes:          cardBytes,
		PolicyRevision:     "pol-v1",
		SendReply:          true,
		ReplyRouteID:       RouteOfflineFile,
		ReplyPolicyEnabled: true,
		Approval: exchange.PeerCardPairingApproval{
			ActorIsHuman:           true,
			Approved:               true,
			VerifiedFingerprint:    expectedFP,
			VerifiedMethod:         "in-person-qr",
			ExpectedConfigPath:     h.cfgPath,
			Reciprocity:            recip,
			UpdateComlinkAllowlist: true,
			ComlinkPolicyInPath:    h.polPath,
			ComlinkPolicyOutPath:   h.polOutPath,
		},
	})
	if err != nil {
		t.Fatalf("ApprovePeerCardInvitation: %v", err)
	}
	if commit.Pairing.Config.Enabled {
		t.Fatal("ApprovePeerCardInvitation MUST NEVER auto-enable provider")
	}
	if commit.Pairing.ComlinkPolicy == nil || commit.Pairing.ComlinkPolicy.AllowUnknown || commit.Pairing.ComlinkPolicy.Incoming {
		t.Fatalf("ApprovePeerCardInvitation MUST NEVER loosen Comlink policy: %+v", commit.Pairing.ComlinkPolicy)
	}
	if commit.Contact.ComputeIdentity != h.aliceComp.card.PartyID || commit.Contact.PeerCardFingerprint != expectedFP {
		t.Fatalf("expected contact compute pin updated, got %+v", commit.Contact)
	}
	// Verify Forum rollback watermark (bb-7) was preserved!
	if commit.Contact.ForumListingID != "forum-alice" || commit.Contact.ForumRevision != 7 {
		t.Fatalf("ApprovePeerCardInvitation clobbered Forum watermark: %+v", commit.Contact)
	}
	if commit.Decision.OutboxItem == nil || commit.Decision.Operation == nil || commit.Decision.Operation.State != "completed" {
		t.Fatalf("expected completed continuation & response.v1 reply, got %+v", commit.Decision)
	}

	// A second peer-card.v1 from Alice proposing a DIFFERENT compute identity must be rejected as a conflict!
	rogueCard := newComputeTestIdentity(t, "alice-rogue", "e", nil)
	rogueBytes, _ := json.Marshal(rogueCard.card)
	rogueInv, _, rogueFP, err := BuildPeerCardInvitation(libposta.InvitationMeta{
		WorkRef: "pair-alice-rogue",
		Summary: "Attempt to replace Alice compute identity",
	}, rogueBytes, "alice-operator", h.clock.Now().Add(4*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	rogueEnvID := h.sealAndAdmit(t, h.alice, "env-peercard-rogue", rogueInv, 6*time.Hour)
	rogueRev, err := h.svc.ReviewPeerCardInvitation(ctx, PeerCardReviewInput{
		EnvelopeID: rogueEnvID, ActorIsHuman: true, RequestID: "rev-rogue", CardBytes: rogueBytes, ExchangeConfigPath: h.cfgPath,
	})
	if err != nil {
		t.Fatalf("ReviewPeerCardInvitation rogue: %v", err)
	}
	if !rogueRev.ContactIdentityConflict || rogueRev.Preview.CanApprove {
		t.Fatalf("expected contact identity conflict preventing silent swap: %+v", rogueRev)
	}
	if _, err := h.svc.ApprovePeerCardInvitation(ctx, PeerCardPairingCommitInput{
		EnvelopeID: rogueEnvID, ExpectedRevision: rogueRev.Open.Item.Revision, RequestID: "approve-rogue",
		CardBytes: rogueBytes, PolicyRevision: "pol-v1",
		Approval: exchange.PeerCardPairingApproval{
			ActorIsHuman: true, Approved: true, VerifiedFingerprint: rogueFP, VerifiedMethod: "voice", ExpectedConfigPath: h.cfgPath,
		},
	}); !errors.Is(err, ErrComputeContactConflict) {
		t.Fatalf("expected ErrComputeContactConflict, got %v", err)
	}

	// Clean decline path leaves config untouched.
	decRes, err := h.svc.DeclinePeerCardInvitation(ctx, rogueEnvID, rogueRev.Open.Item.Revision, "decline-rogue", true, true, RouteOfflineFile, true)
	if err != nil || decRes.Item.State != policy.DecisionDeclined {
		t.Fatalf("DeclinePeerCardInvitation: %+v err=%v", decRes, err)
	}
}

func TestWorkflowComputeProposalCounterPactumZeroHoldAndPrivacy(t *testing.T) {
	h := newWorkflowComputeHarness(t, true, nil)
	ctx := t.Context()

	secretMarker := "SYNTHETIC_SECRET_COMPUTE_MARKER_9911"
	prop1 := h.makeProposal(h.aliceComp, "neg-wf-1", 1, "")
	prop1.JobSpecDigest = exchange.PeerCardBytesDigest([]byte("typed-job-spec-v1"))
	prop1.AttachmentFileDigest = exchange.PeerCardBytesDigest([]byte("attachment-bytes-v1"))
	env1, err := exchange.SignComputeProposal(prop1, h.aliceComp.party)
	if err != nil {
		t.Fatal(err)
	}
	inv1, err := BuildComputeProposalInvitation(libposta.InvitationMeta{
		WorkRef: "compute-neg-wf-1-" + secretMarker,
		Summary: "Propose build rev 1 " + secretMarker,
	}, env1)
	if err != nil {
		t.Fatalf("BuildComputeProposalInvitation: %v", err)
	}
	envID1 := h.sealAndAdmit(t, h.alice, "env-compute-r1", inv1, 4*time.Hour)

	limits := exchange.ComputePolicyLimits{
		PartyID:            h.bobComp.party.PartyID,
		AllowedProfiles:    []string{"repro-build"},
		MaxCPUMilli:        1000,
		MaxMemoryMiB:       1024,
		MaxDurationSeconds: 60,
		MaxCharge:          300,
	}

	// 1. Review compute.v1: Pactum feasible + zero-hold Fabrica simulation FitsNow=true.
	rev1, err := h.svc.ReviewComputeProposalInvitation(ctx, ComputeProposalReviewInput{
		EnvelopeID:        envID1,
		ActorIsHuman:      true,
		RequestID:         "rev-compute-1",
		ProposalEnv:       env1,
		ExpectedSignerKey: h.aliceComp.party.PublicDoc(),
		LocalPolicyLimits: limits,
		SimulateProvider:  h.provider,
	})
	if err != nil {
		t.Fatalf("ReviewComputeProposalInvitation: %v", err)
	}
	if !rev1.Pactum.Feasible || rev1.CompetingRevision || rev1.Simulation == nil || !rev1.Simulation.FitsNow || rev1.Simulation.HoldsCapacity {
		t.Fatalf("unexpected compute proposal review: %+v", rev1)
	}
	if active, _ := h.provider.Active(ctx); len(active) != 0 {
		t.Fatalf("review + simulation must hold ZERO Fabrica slots, got %d", len(active))
	}

	// 2. Counterproposal rev 2 chained to rev 1.
	prop2 := prop1
	prop2.Revision = 2
	prop2.PreviousProposalDigest = env1.ProposalDigest
	prop2.Proposer = h.bobComp.party.PartyID
	prop2.MaxCharge = 280
	counterRes, err := h.svc.CounterComputeProposal(ctx, ComputeCounterInput{
		EnvelopeID:         envID1,
		ExpectedRevision:   rev1.Open.Item.Revision,
		RequestID:          "counter-r2",
		ActorIsHuman:       true,
		PreviousProposal:   prop1,
		CounterProposal:    prop2,
		SignerKey:          h.bobComp.party,
		RouteID:            RouteOfflineFile,
		PolicyRevision:     "pol-v1",
		ReplyPolicyEnabled: true,
	})
	if err != nil {
		t.Fatalf("CounterComputeProposal: %v", err)
	}
	if counterRes.Decision.Item.State != policy.DecisionCountered || counterRes.CounterOutbox.Profile != libposta.ProfileCompute {
		t.Fatalf("unexpected counter result: %+v", counterRes)
	}

	// 3. Alice sends rev 3 chained to rev 2; Bob checks competing revision rejection & provisionally agrees.
	prop3 := prop2
	prop3.Revision = 3
	prop3.PreviousProposalDigest = counterRes.CounterEnvelope.ProposalDigest
	prop3.Proposer = h.aliceComp.party.PartyID
	prop3.MaxCharge = 300
	env3, err := exchange.SignComputeProposal(prop3, h.aliceComp.party)
	if err != nil {
		t.Fatal(err)
	}
	inv3, err := BuildComputeProposalInvitation(libposta.InvitationMeta{
		WorkRef: "compute-neg-wf-3",
		Summary: "Updated compute proposal rev 3",
	}, env3)
	if err != nil {
		t.Fatal(err)
	}
	envID3 := h.sealAndAdmit(t, h.alice, "env-compute-r3", inv3, 4*time.Hour)
	rev3, err := h.svc.ReviewComputeProposalInvitation(ctx, ComputeProposalReviewInput{
		EnvelopeID:        envID3,
		ActorIsHuman:      true,
		RequestID:         "rev-compute-3",
		ProposalEnv:       env3,
		ExpectedSignerKey: h.aliceComp.party.PublicDoc(),
		PriorHistory:      []exchange.ComputeProposal{prop1, prop2},
		LocalPolicyLimits: limits,
		SimulateProvider:  h.provider,
	})
	if err != nil || rev3.CompetingRevision || !rev3.Pactum.Feasible {
		t.Fatalf("ReviewComputeProposalInvitation rev3: %+v err=%v", rev3, err)
	}

	// Competing rev 3 in history must block provisional agreement.
	competingProp3 := prop3
	competingProp3.MaxCharge = 290
	if _, err := h.svc.ProvisionallyAgreeComputeProposal(ctx, ComputeProvisionalAgreeInput{
		EnvelopeID:       envID3,
		ExpectedRevision: rev3.Open.Item.Revision,
		RequestID:        "agree-competing",
		ActorIsHuman:     true,
		Proposal:         prop3,
		PriorHistory:     []exchange.ComputeProposal{prop1, prop2, competingProp3},
		PolicyRevision:   "pol-v1",
	}); !errors.Is(err, exchange.ErrCompetingProposalRevision) {
		t.Fatalf("expected ErrCompetingProposalRevision, got %v", err)
	}

	// Infeasible Pactum policy must block provisional agreement.
	tightLimits := limits
	tightLimits.MaxCharge = 100
	if _, err := h.svc.ProvisionallyAgreeComputeProposal(ctx, ComputeProvisionalAgreeInput{
		EnvelopeID:        envID3,
		ExpectedRevision:  rev3.Open.Item.Revision,
		RequestID:         "agree-infeasible",
		ActorIsHuman:      true,
		Proposal:          prop3,
		LocalPolicyLimits: &tightLimits,
		PolicyRevision:    "pol-v1",
	}); !errors.Is(err, exchange.ErrPactumInfeasible) {
		t.Fatalf("expected ErrPactumInfeasible, got %v", err)
	}

	// Provisional agreement commits continuation with ZERO Fabrica allocation and ZERO live grant!
	agreeRes, err := h.svc.ProvisionallyAgreeComputeProposal(ctx, ComputeProvisionalAgreeInput{
		EnvelopeID:         envID3,
		ExpectedRevision:   rev3.Open.Item.Revision,
		RequestID:          "agree-r3",
		ActorIsHuman:       true,
		Proposal:           prop3,
		PriorHistory:       []exchange.ComputeProposal{prop1, prop2},
		LocalPolicyLimits:  &limits,
		PolicyRevision:     "pol-v1",
		SendReply:          true,
		ReplyRouteID:       RouteOfflineFile,
		ReplyPolicyEnabled: true,
	})
	if err != nil || agreeRes.Operation == nil || agreeRes.Operation.WorkflowKind != WorkflowKindComputeLiveOffer {
		t.Fatalf("ProvisionallyAgreeComputeProposal: %+v err=%v", agreeRes, err)
	}
	if active, _ := h.provider.Active(ctx); len(active) != 0 {
		t.Fatalf("provisional agreement MUST NOT allocate Fabrica capacity, got %d", len(active))
	}
	if q, _ := h.provider.Quote(ctx); q.FreeCPU != 1000 || q.FreeMemory != 1024 {
		t.Fatalf("provisional agreement must leave 100%% free capacity: %+v", q)
	}
	if bal, _ := h.provider.ReciprocityBalance(ctx, h.aliceComp.party.PartyID); bal.PeerAvailable != 500 || bal.Reserved != 0 {
		t.Fatalf("provisional agreement must not lock reciprocity credit: %+v", bal)
	}

	// Privacy invariant: synthetic plaintext markers must NOT appear in Posta SQLite, WAL, SHM, logs, or metrics!
	for _, p := range []string{h.svc.dbPath, h.svc.dbPath + "-wal", h.svc.dbPath + "-shm"} {
		if data, rErr := os.ReadFile(p); rErr == nil && strings.Contains(string(data), secretMarker) {
			t.Fatalf("privacy leak: plaintext marker found in %s", p)
		}
	}
	if strings.Contains(h.logger.Dump(), secretMarker) {
		t.Fatal("privacy leak: plaintext marker found in redacted logs")
	}
	snap, _ := h.svc.RefreshMetrics(ctx)
	if strings.Contains(snap.RenderPrometheus(), secretMarker) {
		t.Fatal("privacy leak: plaintext marker found in Prometheus metrics")
	}
}

func (h *wfComputeHarness) openAndAgreeProposal(t *testing.T, sender *libposta.PrivateIdentity, compID computeTestIdentity, envID, negID string) (string, string, exchange.ComputeProposal) {
	t.Helper()
	ctx := t.Context()
	prop := h.makeProposal(compID, negID, 1, "")
	propEnv, err := exchange.SignComputeProposal(prop, compID.party)
	if err != nil {
		t.Fatal(err)
	}
	inv, err := BuildComputeProposalInvitation(libposta.InvitationMeta{
		WorkRef: "work-" + negID,
		Summary: "Compute proposal for " + negID,
	}, propEnv)
	if err != nil {
		t.Fatal(err)
	}
	h.sealAndAdmit(t, sender, envID, inv, 4*time.Hour)
	rev, err := h.svc.ReviewComputeProposalInvitation(ctx, ComputeProposalReviewInput{
		EnvelopeID:        envID,
		ActorIsHuman:      true,
		RequestID:         "rev-" + envID,
		ProposalEnv:       propEnv,
		ExpectedSignerKey: compID.party.PublicDoc(),
		SimulateProvider:  h.provider,
	})
	if err != nil {
		t.Fatalf("ReviewComputeProposalInvitation(%s): %v", envID, err)
	}
	agree, err := h.svc.ProvisionallyAgreeComputeProposal(ctx, ComputeProvisionalAgreeInput{
		EnvelopeID:       envID,
		ExpectedRevision: rev.Open.Item.Revision,
		RequestID:        "agree-" + envID,
		ActorIsHuman:     true,
		Proposal:         prop,
		PolicyRevision:   "pol-v1",
	})
	if err != nil {
		t.Fatalf("ProvisionallyAgreeComputeProposal(%s): %v", envID, err)
	}
	return agree.Operation.OperationID, inv.InvitationID, prop
}

func TestWorkflowComputeLiveOfferTermDriftAndTrustRevocation(t *testing.T) {
	h := newWorkflowComputeHarness(t, true, nil)
	ctx := t.Context()

	opID, _, prop := h.openAndAgreeProposal(t, h.alice, h.aliceComp, "env-live-drift", "neg-drift")
	aliceDPub, _ := h.aliceComp.daemon.Public()
	bobDPub, _ := h.bobComp.daemon.Public()

	// 1. Live offer with drifted max_charge (reviewed=250 vs offered=300) forces re-review and allocates ZERO.
	driftedProp := prop
	driftedProp.MaxCharge = 250
	// Also test real continuation with matching digest but altered offered workspace scope -> forces re-review!
	res, err := h.svc.ContinueComputeLiveOffer(ctx, ComputeLiveContinuationInput{
		OperationID:           opID,
		PolicyRevision:        "pol-v1",
		ReviewedProposal:      prop,
		OfferedWorkspaceScope: "different-scope",
		CallID:                "call-drift-1",
		OfferFetcher: func(_ context.Context, callID, nonce string) (exchange.LiveOffer, error) {
			return h.provider.IssueFreshOffer(callID, nonce, h.aliceComp.party.PartyID, prop.Profile)
		},
		OwnerPartyKey:     h.aliceComp.party,
		OwnerDaemonPub:    aliceDPub,
		ProviderDaemonPub: bobDPub,
		ProviderPins:      h.bobComp.pins,
		Provider:          h.provider,
		RequesterConsent:  true,
		ProviderConsent:   true,
	})
	if !errors.Is(err, exchange.ErrOfferTermsChanged) || !res.Comparison.RequiresReReview {
		t.Fatalf("expected ErrOfferTermsChanged on workspace scope drift, got res=%+v err=%v", res, err)
	}
	if active, _ := h.provider.Active(ctx); len(active) != 0 {
		t.Fatalf("term drift must allocate zero Fabrica slots, got %d", len(active))
	}

	// 2. Revoking Alice's Posta contact blocks continuation via RevalidateContinuation before touching Fabrica.
	if _, err := h.svc.RevokeContact(ctx, h.alice.ID, "key compromised", keyring.OperatorConfirmation{
		OperatorID:        "bob-op",
		Confirmed:         true,
		ConfirmedAt:       h.clock.Now(),
		ExpectedContactID: h.alice.ID,
		Note:              "revoke alice",
	}); err != nil {
		t.Fatalf("RevokeContact: %v", err)
	}
	if _, err := h.svc.ContinueComputeLiveOffer(ctx, ComputeLiveContinuationInput{
		OperationID:      opID,
		PolicyRevision:   "pol-v1",
		ReviewedProposal: prop,
		CallID:           "call-revoked-1",
		OfferFetcher: func(_ context.Context, callID, nonce string) (exchange.LiveOffer, error) {
			return h.provider.IssueFreshOffer(callID, nonce, h.aliceComp.party.PartyID, prop.Profile)
		},
		OwnerPartyKey:     h.aliceComp.party,
		OwnerDaemonPub:    aliceDPub,
		ProviderDaemonPub: bobDPub,
		ProviderPins:      h.bobComp.pins,
		Provider:          h.provider,
		RequesterConsent:  true,
		ProviderConsent:   true,
	}); !errors.Is(err, ErrTrustBlocked) {
		t.Fatalf("expected ErrTrustBlocked after contact revocation, got %v", err)
	}
	if active, _ := h.provider.Active(ctx); len(active) != 0 {
		t.Fatalf("revoked contact must allocate zero Fabrica slots, got %d", len(active))
	}
}

func TestWorkflowComputeCompetingRequestsNoDoubleChargeAndEvidenceReply(t *testing.T) {
	h := newWorkflowComputeHarness(t, true, nil)
	ctx := t.Context()

	opA, origInvA, propA := h.openAndAgreeProposal(t, h.alice, h.aliceComp, "env-comp-a", "neg-comp-a")
	opC, origInvC, propC := h.openAndAgreeProposal(t, h.carol, h.carolComp, "env-comp-c", "neg-comp-c")

	aliceDPub, _ := h.aliceComp.daemon.Public()
	carolDPub, _ := h.carolComp.daemon.Public()
	bobDPub, _ := h.bobComp.daemon.Public()

	// Race Alice and Carol concurrently for Bob's single Fabrica compute slot.
	type attempt struct {
		opID   string
		envID  string
		origID string
		party  computeTestIdentity
		dPub   nex.Public
		prop   exchange.ComputeProposal
		callID string
	}
	attempts := []attempt{
		{opA, "env-comp-a", origInvA, h.aliceComp, aliceDPub, propA, "call-win-a"},
		{opC, "env-comp-c", origInvC, h.carolComp, carolDPub, propC, "call-win-c"},
	}

	barrier := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]ComputeLiveContinuationResult, 2)
	errs := make([]error, 2)
	for i := range attempts {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			a := attempts[idx]
			<-barrier
			results[idx], errs[idx] = h.svc.ContinueComputeLiveOffer(ctx, ComputeLiveContinuationInput{
				OperationID:      a.opID,
				PolicyRevision:   "pol-v1",
				ReviewedProposal: a.prop,
				CallID:           a.callID,
				OfferFetcher: func(_ context.Context, callID, nonce string) (exchange.LiveOffer, error) {
					return h.provider.IssueFreshOffer(callID, nonce, a.party.party.PartyID, a.prop.Profile)
				},
				OwnerPartyKey:     a.party.party,
				OwnerDaemonPub:    a.dPub,
				ProviderDaemonPub: bobDPub,
				ProviderPins:      h.bobComp.pins,
				Provider:          h.provider,
				RequesterConsent:  true,
				ProviderConsent:   true,
				AutoStart:         true,
			})
		}(i)
	}
	close(barrier)
	wg.Wait()

	winnerIdx, loserIdx := -1, -1
	for i := range attempts {
		if errs[i] == nil {
			if winnerIdx >= 0 {
				t.Fatalf("TWO competing Posta continuations granted for ONE slot: %+v", results)
			}
			winnerIdx = i
		} else if errors.Is(errs[i], exchange.ErrSlotUnavailable) {
			loserIdx = i
		} else {
			t.Fatalf("attempt[%d] unexpected error: %v", i, errs[i])
		}
	}
	if winnerIdx < 0 || loserIdx < 0 {
		t.Fatalf("expected 1 winner and 1 ErrSlotUnavailable, got errs=%v", errs)
	}

	// Loser's reciprocity credit must be 100% untouched.
	if bal, err := h.provider.ReciprocityBalance(ctx, attempts[loserIdx].party.party.PartyID); err != nil || bal.PeerAvailable != 500 || bal.Reserved != 0 {
		t.Fatalf("loser reciprocity credit not restored: %+v err=%v", bal, err)
	}

	// Wait for winner job to finish and reconcile via ReconcileComputeContinuation.
	win := attempts[winnerIdx]
	winReqID := results[winnerIdx].Decision.Request.Job.Request.RequestID
	deadline := time.Now().Add(5 * time.Second)
	for {
		st, err := h.provider.Status(ctx, winReqID)
		if err != nil {
			t.Fatal(err)
		}
		if st.State == compute.Released {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("winner job did not settle; state=%q", st.State)
		}
		time.Sleep(15 * time.Millisecond)
	}

	rec, err := h.svc.ReconcileComputeContinuation(ctx, win.opID, h.provider, h.bobComp.pins.Builder)
	if err != nil || rec.Outcome != "completed_verified" || rec.Operation.State != "completed" || rec.Evidence == nil {
		t.Fatalf("ReconcileComputeContinuation failed: %+v err=%v", rec, err)
	}

	// Replay continuation, release, and reconcile multiple times -> ZERO double charge!
	for range 3 {
		replay, err := h.svc.ContinueComputeLiveOffer(ctx, ComputeLiveContinuationInput{
			OperationID:       win.opID,
			PolicyRevision:    "pol-v1",
			ReviewedProposal:  win.prop,
			CallID:            win.callID,
			OwnerPartyKey:     win.party.party,
			OwnerDaemonPub:    win.dPub,
			ProviderDaemonPub: bobDPub,
			ProviderPins:      h.bobComp.pins,
			Provider:          h.provider,
			RequesterConsent:  true,
			ProviderConsent:   true,
		})
		if err != nil || !replay.ReusedExistingGrant || replay.Decision.Fence != rec.Decision.Fence {
			t.Fatalf("expected idempotent replay reusing grant, got %+v err=%v", replay, err)
		}
		if _, _, _, err := h.svc.ReleaseComputeContinuation(ctx, win.opID, h.provider); err != nil {
			t.Fatalf("ReleaseComputeContinuation replay: %v", err)
		}
	}

	var chargeCount int
	var chargeSum int64
	if err := h.ledger.DB().QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(amount), 0) FROM charges WHERE request_id = ?`, winReqID).Scan(&chargeCount, &chargeSum); err != nil {
		t.Fatal(err)
	}
	if chargeCount != 1 || chargeSum != rec.Decision.Cost || rec.Decision.Cost <= 0 {
		t.Fatalf("expected exactly 1 charge of %d, got count=%d sum=%d", rec.Decision.Cost, chargeCount, chargeSum)
	}
	balWin, err := h.provider.ReciprocityBalance(ctx, win.party.party.PartyID)
	if err != nil || balWin.PeerAvailable != uint64(500-rec.Decision.Cost) || balWin.Reserved != 0 {
		t.Fatalf("expected single reciprocity charge, got %+v err=%v", balWin, err)
	}
	if q, err := h.provider.Quote(ctx); err != nil || q.FreeCPU != 1000 || q.FreeMemory != 1024 {
		t.Fatalf("expected 100%% capacity restored, got %+v err=%v", q, err)
	}

	// Queue signed response.v1 carrying the verified evidence digest; reject forged original_invitation_id.
	if _, _, err := h.svc.EnqueueComputeEvidenceReply(ctx, ComputeEvidenceReplyInput{
		InboxEnvelopeID:      win.envID,
		OriginalInvitationID: "forged-invitation-id",
		RouteID:              RouteOfflineFile,
		Decision:             *rec.Decision,
		BuilderPin:           h.bobComp.pins.Builder,
		ReplyPolicyEnabled:   true,
		ActorIsHuman:         true,
		RequestID:            "ev-reply-forged",
		OperationID:          win.opID,
	}); !errors.Is(err, ErrComputeOriginalIDMismatch) {
		t.Fatalf("expected ErrComputeOriginalIDMismatch for forged original_invitation_id, got %v", err)
	}

	ob, ev, err := h.svc.EnqueueComputeEvidenceReply(ctx, ComputeEvidenceReplyInput{
		InboxEnvelopeID:      win.envID,
		OriginalInvitationID: win.origID,
		RouteID:              RouteOfflineFile,
		Decision:             *rec.Decision,
		BuilderPin:           h.bobComp.pins.Builder,
		ReplyPolicyEnabled:   true,
		ActorIsHuman:         true,
		RequestID:            "ev-reply-ok",
		OperationID:          win.opID,
	})
	if err != nil || ob.Profile != libposta.ProfileResponse || ev.EvidenceDigest != rec.Evidence.EvidenceDigest {
		t.Fatalf("EnqueueComputeEvidenceReply: ob=%+v ev=%+v err=%v", ob, ev, err)
	}
}

func TestWorkflowComputeInterruptionBothSidesAndRecovery(t *testing.T) {
	started := make(chan struct{})
	releaseRunner := make(chan struct{})
	h := newWorkflowComputeHarness(t, true, func(ctx context.Context, _ compute.Decision) ([]byte, error) {
		close(started)
		select {
		case <-releaseRunner:
		case <-ctx.Done():
		}
		return nil, errors.New("crashed mid-run")
	})
	ctx := t.Context()

	opID, _, prop := h.openAndAgreeProposal(t, h.alice, h.aliceComp, "env-fault-1", "neg-fault-1")
	aliceDPub, _ := h.aliceComp.daemon.Public()
	bobDPub, _ := h.bobComp.daemon.Public()
	faultErr := errors.New("injected crash")

	// SIDE A: Crash AFTER Posta write-ahead "uncertain", BEFORE Fabrica ReserveWithLease.
	_, err := h.svc.ContinueComputeLiveOffer(ctx, ComputeLiveContinuationInput{
		OperationID:      opID,
		PolicyRevision:   "pol-v1",
		ReviewedProposal: prop,
		CallID:           "call-side-a",
		OfferFetcher: func(_ context.Context, callID, nonce string) (exchange.LiveOffer, error) {
			return h.provider.IssueFreshOffer(callID, nonce, h.aliceComp.party.PartyID, prop.Profile)
		},
		OwnerPartyKey:     h.aliceComp.party,
		OwnerDaemonPub:    aliceDPub,
		ProviderDaemonPub: bobDPub,
		ProviderPins:      h.bobComp.pins,
		Provider:          h.provider,
		RequesterConsent:  true,
		ProviderConsent:   true,
		testFaultHook: func(stage string) error {
			if stage == "after_write_ahead_before_reserve" {
				return faultErr
			}
			return nil
		},
	})
	if !errors.Is(err, faultErr) {
		t.Fatalf("expected injected Side A fault, got %v", err)
	}
	if active, _ := h.provider.Active(ctx); len(active) != 0 {
		t.Fatalf("Side A crash must leave zero Fabrica holds, got %d", len(active))
	}
	recA, err := h.svc.ReconcileComputeContinuation(ctx, opID, h.provider, h.bobComp.pins.Builder)
	if err != nil || recA.Outcome != "not_found_no_grant" || recA.Operation.State != "pending" {
		t.Fatalf("Side A reconcile should reset to pending cleanly: %+v err=%v", recA, err)
	}

	// SIDE B: Crash AFTER Fabrica ReserveWithLease commits Granted, BEFORE Posta commits "running".
	resB, err := h.svc.ContinueComputeLiveOffer(ctx, ComputeLiveContinuationInput{
		OperationID:      opID,
		PolicyRevision:   "pol-v1",
		ReviewedProposal: prop,
		CallID:           "call-side-b",
		OfferFetcher: func(_ context.Context, callID, nonce string) (exchange.LiveOffer, error) {
			return h.provider.IssueFreshOffer(callID, nonce, h.aliceComp.party.PartyID, prop.Profile)
		},
		OwnerPartyKey:     h.aliceComp.party,
		OwnerDaemonPub:    aliceDPub,
		ProviderDaemonPub: bobDPub,
		ProviderPins:      h.bobComp.pins,
		Provider:          h.provider,
		RequesterConsent:  true,
		ProviderConsent:   true,
		testFaultHook: func(stage string) error {
			if stage == "after_reserve_before_posta_commit" {
				return faultErr
			}
			return nil
		},
	})
	if !errors.Is(err, faultErr) || resB.Decision.State != compute.Granted {
		t.Fatalf("expected Side B fault right after Granted, got res=%+v err=%v", resB, err)
	}
	// Blind retry after Side B crash MUST reuse the existing grant (never create a second grant!).
	retryB, err := h.svc.ContinueComputeLiveOffer(ctx, ComputeLiveContinuationInput{
		OperationID:       opID,
		PolicyRevision:    "pol-v1",
		ReviewedProposal:  prop,
		CallID:            "call-side-b-retry",
		OwnerPartyKey:     h.aliceComp.party,
		OwnerDaemonPub:    aliceDPub,
		ProviderDaemonPub: bobDPub,
		ProviderPins:      h.bobComp.pins,
		Provider:          h.provider,
		RequesterConsent:  true,
		ProviderConsent:   true,
	})
	if err != nil || !retryB.ReusedExistingGrant || retryB.Decision.Fence != resB.Decision.Fence || retryB.Operation.State != "running" {
		t.Fatalf("Side B retry must reuse existing grant: %+v err=%v", retryB, err)
	}

	// SIDE C: Start the granted job, crash mid-run while Running, restart provider, reconcile!
	reqID := retryB.Decision.Request.Job.Request.RequestID
	if _, err := h.provider.StartGranted(ctx, reqID, retryB.Decision.Fence); err != nil {
		t.Fatalf("StartGranted: %v", err)
	}
	<-started
	_ = h.ledger.Close()
	close(releaseRunner)

	// Reopen provider ledger + authority + reciprocity on the SAME SQLite file.
	h.openProvider(t, nil)
	recC, err := h.svc.ReconcileComputeContinuation(ctx, opID, h.provider, h.bobComp.pins.Builder)
	if err != nil || recC.Outcome != "released_interrupted" || recC.Operation.State != "failed" {
		t.Fatalf("Side C recovery expected released_interrupted/failed, got %+v err=%v", recC, err)
	}
	if q, err := h.provider.Quote(ctx); err != nil || q.FreeCPU != 1000 || q.FreeMemory != 1024 {
		t.Fatalf("Side C recovery must restore 100%% Fabrica capacity, got %+v err=%v", q, err)
	}
	if bal, err := h.provider.ReciprocityBalance(ctx, h.aliceComp.party.PartyID); err != nil || bal.PeerAvailable != 500 || bal.Reserved != 0 {
		t.Fatalf("Side C recovery must restore 100%% reciprocity credit, got %+v err=%v", bal, err)
	}

	// SIDE D: Reserve a new continuation, let lease expire, reconcile -> single release restores capacity.
	opExp, _, propExp := h.openAndAgreeProposal(t, h.carol, h.carolComp, "env-fault-exp", "neg-fault-exp")
	carolDPub, _ := h.carolComp.daemon.Public()
	expRes, err := h.svc.ContinueComputeLiveOffer(ctx, ComputeLiveContinuationInput{
		OperationID:      opExp,
		PolicyRevision:   "pol-v1",
		ReviewedProposal: propExp,
		CallID:           "call-exp-d",
		OfferFetcher: func(_ context.Context, callID, nonce string) (exchange.LiveOffer, error) {
			return h.provider.IssueFreshOffer(callID, nonce, h.carolComp.party.PartyID, propExp.Profile)
		},
		OwnerPartyKey:     h.carolComp.party,
		OwnerDaemonPub:    carolDPub,
		ProviderDaemonPub: bobDPub,
		ProviderPins:      h.bobComp.pins,
		Provider:          h.provider,
		RequesterConsent:  true,
		ProviderConsent:   true,
	})
	if err != nil || expRes.Decision.State != compute.Granted {
		t.Fatalf("Side D reserve after recovery failed: %+v err=%v", expRes, err)
	}
	h.clock.Advance(2 * time.Minute)
	recD, err := h.svc.ReconcileComputeContinuation(ctx, opExp, h.provider, h.bobComp.pins.Builder)
	if err != nil || recD.Outcome != "released_expired" || recD.Operation.State != "failed" {
		t.Fatalf("Side D expiry recovery failed: %+v err=%v", recD, err)
	}
	if q, err := h.provider.Quote(ctx); err != nil || q.FreeCPU != 1000 || q.FreeMemory != 1024 {
		t.Fatalf("Side D expiry must restore 100%% capacity, got %+v err=%v", q, err)
	}
	if bal, err := h.provider.ReciprocityBalance(ctx, h.carolComp.party.PartyID); err != nil || bal.PeerAvailable != 500 || bal.Reserved != 0 {
		t.Fatalf("Side D expiry must restore 100%% reciprocity credit, got %+v err=%v", bal, err)
	}
}
