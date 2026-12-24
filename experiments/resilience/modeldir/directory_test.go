package modeldir

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/comlink/forum"
	"github.com/WillBeebe/nexum/v3/circuit"
)

type testFixtureAuthority struct {
	issuerID  string
	forumPub  ed25519.PublicKey
	forumPriv ed25519.PrivateKey
	motherID  circuit.Identity
	motherPub circuit.Public
	roots     map[string]string
}

func newTestAuthority(t *testing.T, issuerID string) testFixtureAuthority {
	t.Helper()
	pub, priv, err := forum.GenerateKeypair()
	if err != nil {
		t.Fatalf("forum.GenerateKeypair: %v", err)
	}
	mother, err := circuit.NewIdentity()
	if err != nil {
		t.Fatalf("circuit.NewIdentity(mother): %v", err)
	}
	mPub, err := mother.Public()
	if err != nil {
		t.Fatalf("mother.Public: %v", err)
	}
	return testFixtureAuthority{
		issuerID:  issuerID,
		forumPub:  pub,
		forumPriv: priv,
		motherID:  mother,
		motherPub: mPub,
		roots:     map[string]string{"mother00": base64.StdEncoding.EncodeToString(mPub.Signing)},
	}
}

func (a testFixtureAuthority) trustStore(t *testing.T, allowedPeers []string) *forum.TrustStore {
	t.Helper()
	ts, err := forum.NewTrustStore(forum.TrustConfig{
		Schema: forum.TrustSchemaV1,
		Issuers: []forum.TrustedIssuer{
			{
				IssuerID:     a.issuerID,
				PublicKey:    forum.EncodePublicKey(a.forumPub),
				AllowedPeers: allowedPeers,
			},
		},
	})
	if err != nil {
		t.Fatalf("forum.NewTrustStore: %v", err)
	}
	return ts
}

func mintPeerIdentity(t *testing.T, mother circuit.Identity, fillChar string) (circuit.Identity, circuit.Credential) {
	t.Helper()
	id, err := circuit.NewIdentity()
	if err != nil {
		t.Fatalf("circuit.NewIdentity: %v", err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatalf("id.Public: %v", err)
	}
	num := "mother00" + strings.Repeat(fillChar, 120)
	cred, err := circuit.Mint(mother, num, pub)
	if err != nil {
		t.Fatalf("circuit.Mint: %v", err)
	}
	return id, cred
}

func makeSampleCard(modelID, issuerID string, rev uint64, now time.Time, dom FailureDomain, cred *circuit.Credential) ModelCard {
	var comlinkNum string
	if cred != nil {
		comlinkNum = cred.Number
	}
	return ModelCard{
		Schema: ModelCardSchemaV1,
		Identity: ModelIdentity{
			ModelID:       modelID,
			DisplayName:   "Model " + modelID,
			Version:       "1.0",
			Domain:        dom,
			ComlinkNumber: comlinkNum,
			Credential:    cred,
		},
		IssuerID:            issuerID,
		Revision:            rev,
		IssuedAt:            now.Add(-5 * time.Minute),
		ExpiresAt:           now.Add(1 * time.Hour),
		Capabilities:        []Capability{CapChat, CapJSON},
		ContextWindowTokens: 32768,
		MaxOutputTokens:     4096,
		Pricing:             Pricing{InputPerMillionUSD: 1.5, OutputPerMillionUSD: 4.5},
		CostUnits:           150,
		CostUnit:            "microusd",
		Availability:        forum.AvailabilityAvailable,
		AvailableSlots:      2,
	}
}

func TestModelDirectoryForumAndComlinkValidation(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	auth := newTestAuthority(t, "issuer-main")
	ts := auth.trustStore(t, nil)

	peerID, peerCred := mintPeerIdentity(t, auth.motherID, "a")
	domA := FailureDomain{
		Provider:        "provider-alpha",
		ServiceEndpoint: "https://alpha.example.com/v1",
		ModelFamily:     "family-alpha",
		HostCluster:     "cluster-a",
		Region:          "us-east",
	}
	domB := FailureDomain{
		Provider:        "provider-beta",
		ServiceEndpoint: "https://beta.example.com/v1",
		ModelFamily:     "family-beta",
		HostCluster:     "cluster-b",
		Region:          "us-east",
	}

	cardA := makeSampleCard("model-alpha", auth.issuerID, 1, now, domA, &peerCred)
	signedA, err := SignModelCard(cardA, auth.forumPriv, &peerID)
	if err != nil {
		t.Fatalf("SignModelCard(A): %v", err)
	}

	cardB := makeSampleCard("model-beta", auth.issuerID, 1, now, domB, nil)
	signedB, err := SignModelCard(cardB, auth.forumPriv, nil)
	if err != nil {
		t.Fatalf("SignModelCard(B): %v", err)
	}

	dir, err := NewModelDirectory(ts,
		WithClock(func() time.Time { return now }),
		WithComlinkMotherRoots(auth.roots),
	)
	if err != nil {
		t.Fatalf("NewModelDirectory: %v", err)
	}

	doc := BuildForumDirectoryDocument(signedA, signedB)
	rep, err := dir.IngestForumDirectory(doc)
	if err != nil {
		t.Fatalf("IngestForumDirectory: %v", err)
	}
	if rep.AcceptedCount != 2 || rep.RejectedCount != 0 {
		t.Fatalf("unexpected ingest report: %+v", rep)
	}

	gotA, ok := dir.Get("model-alpha")
	if !ok || gotA.Card.Identity.ComlinkNumber != peerCred.Number {
		t.Fatalf("Get(model-alpha) failed or lost comlink binding: ok=%v got=%+v", ok, gotA)
	}

	list := dir.List()
	if len(list) != 2 || list[0].Card.Identity.ModelID != "model-alpha" || list[1].Card.Identity.ModelID != "model-beta" {
		t.Fatalf("unexpected List(): %+v", list)
	}

	// RequireComlinkIdentity must reject Forum-only cardB while admitting Comlink-bound cardA.
	strictDir, err := NewModelDirectory(ts,
		WithClock(func() time.Time { return now }),
		WithComlinkMotherRoots(auth.roots),
		WithRequireComlinkIdentity(true),
	)
	if err != nil {
		t.Fatalf("NewModelDirectory(strict): %v", err)
	}
	if err := strictDir.RegisterSigned(signedB); !errors.Is(err, ErrMissingComlinkBinding) {
		t.Fatalf("expected ErrMissingComlinkBinding for Forum-only card, got %v", err)
	}
	if err := strictDir.RegisterSigned(signedA); err != nil {
		t.Fatalf("strictDir.RegisterSigned(signedA): %v", err)
	}

	// Minimal raw Forum listing carrying FailureDomain metadata without embedded card JSON.
	rawListing, err := forum.SignListing(forum.ServiceListing{
		Schema:         forum.ListingSchemaV1,
		PeerID:         "model-raw",
		IssuerID:       auth.issuerID,
		Revision:       1,
		IssuedAt:       now.Add(-time.Minute),
		ExpiresAt:      now.Add(time.Hour),
		Endpoint:       "https://raw.example.com/v1",
		Capabilities:   []string{"chat"},
		CostUnits:      10,
		CostUnit:       "credits",
		Availability:   forum.AvailabilityAvailable,
		AvailableSlots: 1,
		Metadata: map[string]string{
			"provider":     "provider-gamma",
			"model_family": "family-gamma",
			"host_cluster": "cluster-c",
		},
	}, auth.forumPriv)
	if err != nil {
		t.Fatalf("forum.SignListing: %v", err)
	}
	if _, err := dir.IngestForumDirectory(forum.DirectoryDocument{Schema: forum.DirectorySchemaV1, Listings: []forum.SignedListing{rawListing}}); err != nil {
		t.Fatalf("IngestForumDirectory raw listing: %v", err)
	}
	if _, ok := dir.Get("model-raw"); !ok {
		t.Fatal("model-raw should be registered")
	}
}

func TestModelDirectoryTamperFailures(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	auth := newTestAuthority(t, "issuer-main")
	ts := auth.trustStore(t, nil)
	peerID, peerCred := mintPeerIdentity(t, auth.motherID, "a")
	otherID, _ := mintPeerIdentity(t, auth.motherID, "b")

	dom := FailureDomain{
		Provider:        "provider-alpha",
		ServiceEndpoint: "https://alpha.example.com/v1",
		ModelFamily:     "family-alpha",
		HostCluster:     "cluster-a",
	}
	baseCard := makeSampleCard("model-alpha", auth.issuerID, 1, now, dom, &peerCred)
	valid, err := SignModelCard(baseCard, auth.forumPriv, &peerID)
	if err != nil {
		t.Fatalf("SignModelCard: %v", err)
	}

	cases := []struct {
		name    string
		mutate  func(*SignedModelCard)
		wantErr error
	}{
		{
			name:    "tamper card provider",
			mutate:  func(s *SignedModelCard) { s.Card.Identity.Domain.Provider = "provider-evil" },
			wantErr: ErrCardDigestMismatch,
		},
		{
			name:    "tamper card host_cluster",
			mutate:  func(s *SignedModelCard) { s.Card.Identity.Domain.HostCluster = "cluster-evil" },
			wantErr: ErrCardDigestMismatch,
		},
		{
			name:    "tamper card pricing",
			mutate:  func(s *SignedModelCard) { s.Card.Pricing.InputPerMillionUSD = 0.001 },
			wantErr: ErrCardDigestMismatch,
		},
		{
			name:    "tamper listing signature",
			mutate:  func(s *SignedModelCard) { s.Listing.Signature = base64.StdEncoding.EncodeToString(make([]byte, 64)) },
			wantErr: forum.ErrInvalidSignature,
		},
		{
			name:    "tamper listing endpoint",
			mutate:  func(s *SignedModelCard) { s.Listing.Listing.Endpoint = "https://hijack.example.com" },
			wantErr: forum.ErrInvalidSignature,
		},
		{
			name:    "tamper comlink signature",
			mutate:  func(s *SignedModelCard) { s.ComlinkSignature = base64.StdEncoding.EncodeToString(make([]byte, 64)) },
			wantErr: ErrInvalidComlinkBinding,
		},
		{
			name:    "clear comlink signature",
			mutate:  func(s *SignedModelCard) { s.ComlinkSignature = "" },
			wantErr: ErrInvalidComlinkBinding,
		},
		{
			name:    "tamper credential number",
			mutate:  func(s *SignedModelCard) { s.Card.Identity.Credential.Number = "mother00" + strings.Repeat("z", 120) },
			wantErr: ErrCardDigestMismatch,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir, err := NewModelDirectory(ts, WithClock(func() time.Time { return now }), WithComlinkMotherRoots(auth.roots))
			if err != nil {
				t.Fatalf("NewModelDirectory: %v", err)
			}
			cp := valid.Clone()
			tc.mutate(&cp)
			err = dir.RegisterSigned(cp)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("RegisterSigned(%s) err = %v, want %v", tc.name, err, tc.wantErr)
			}
			if len(dir.List()) != 0 {
				t.Fatal("directory must remain empty after tampered registration")
			}
		})
	}

	// Re-signing with wrong Comlink key (valid Forum sig, forged Comlink sig) must fail closed.
	forgedComlink, err := SignModelCard(baseCard, auth.forumPriv, &otherID)
	if !errors.Is(err, ErrInvalidComlinkBinding) {
		t.Fatalf("SignModelCard with mismatched comlink signer err = %v, want ErrInvalidComlinkBinding", err)
	}
	_ = forgedComlink

	// Unadmitted Mother root must fail closed even with internally valid credential + signatures.
	untrustedAuth := newTestAuthority(t, "issuer-main")
	rogueID, rogueCred := mintPeerIdentity(t, untrustedAuth.motherID, "r")
	rogueCard := makeSampleCard("model-rogue", auth.issuerID, 1, now, dom, &rogueCred)
	signedRogue, err := SignModelCard(rogueCard, auth.forumPriv, &rogueID)
	if err != nil {
		t.Fatalf("SignModelCard(rogue): %v", err)
	}
	dir, err := NewModelDirectory(ts, WithClock(func() time.Time { return now }), WithComlinkMotherRoots(auth.roots))
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.RegisterSigned(signedRogue); !errors.Is(err, ErrInvalidComlinkBinding) {
		t.Fatalf("unadmitted Mother root err = %v, want ErrInvalidComlinkBinding", err)
	}

	// Signed card with forged/corrupted Comlink credential signature fails Credential.Verify().
	badCred := peerCred
	badCred.Signature = append([]byte(nil), peerCred.Signature...)
	badCred.Signature[0] ^= 0xff
	badCredCard := makeSampleCard("model-bad-cred", auth.issuerID, 1, now, dom, &badCred)
	if _, err := SignModelCard(badCredCard, auth.forumPriv, &peerID); !errors.Is(err, ErrInvalidComlinkBinding) {
		t.Fatalf("SignModelCard with forged credential sig err = %v, want ErrInvalidComlinkBinding", err)
	}
}

func TestModelDirectoryExpiryRollbackEquivocationAllowlist(t *testing.T) {
	clockNow := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	auth := newTestAuthority(t, "issuer-scoped")
	otherAuth := newTestAuthority(t, "issuer-unknown")

	tsAllowed := auth.trustStore(t, []string{"model-allowed"})
	tsDenyAll := auth.trustStore(t, []string{})

	dom := FailureDomain{
		Provider:        "provider-alpha",
		ServiceEndpoint: "https://alpha.example.com/v1",
		ModelFamily:     "family-alpha",
		HostCluster:     "cluster-a",
	}

	dir, err := NewModelDirectory(tsAllowed, WithClock(func() time.Time { return clockNow }))
	if err != nil {
		t.Fatal(err)
	}

	// Unknown issuer fails closed.
	unknownCard := makeSampleCard("model-allowed", otherAuth.issuerID, 1, clockNow, dom, nil)
	signedUnknown, err := SignModelCard(unknownCard, otherAuth.forumPriv, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.RegisterSigned(signedUnknown); !errors.Is(err, forum.ErrUnknownIssuer) {
		t.Fatalf("unknown issuer err = %v, want ErrUnknownIssuer", err)
	}

	// Peer allowlist violation fails closed.
	unauthPeerCard := makeSampleCard("model-forbidden", auth.issuerID, 1, clockNow, dom, nil)
	signedUnauth, err := SignModelCard(unauthPeerCard, auth.forumPriv, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.RegisterSigned(signedUnauth); !errors.Is(err, forum.ErrUnauthorizedIssuerForPeer) {
		t.Fatalf("peer allowlist err = %v, want ErrUnauthorizedIssuerForPeer", err)
	}

	// Explicit empty allowlist [] denies all peers.
	denyDir, err := NewModelDirectory(tsDenyAll, WithClock(func() time.Time { return clockNow }))
	if err != nil {
		t.Fatal(err)
	}
	allowedCardRev1 := makeSampleCard("model-allowed", auth.issuerID, 1, clockNow, dom, nil)
	signedRev1, err := SignModelCard(allowedCardRev1, auth.forumPriv, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := denyDir.RegisterSigned(signedRev1); !errors.Is(err, forum.ErrUnauthorizedIssuerForPeer) {
		t.Fatalf("deny-all allowlist err = %v, want ErrUnauthorizedIssuerForPeer", err)
	}

	// Register rev 1 -> upgrade rev 2 -> reject rollback rev 1, replay rev 2, equivocation rev 2.
	if err := dir.RegisterSigned(signedRev1); err != nil {
		t.Fatalf("RegisterSigned(rev 1): %v", err)
	}
	allowedCardRev2 := makeSampleCard("model-allowed", auth.issuerID, 2, clockNow, dom, nil)
	allowedCardRev2.Pricing.InputPerMillionUSD = 1.0
	signedRev2, err := SignModelCard(allowedCardRev2, auth.forumPriv, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.RegisterSigned(signedRev2); err != nil {
		t.Fatalf("RegisterSigned(rev 2): %v", err)
	}

	if err := dir.RegisterSigned(signedRev1); !errors.Is(err, forum.ErrRollback) {
		t.Fatalf("rollback err = %v, want ErrRollback", err)
	}
	if err := dir.RegisterSigned(signedRev2); !errors.Is(err, forum.ErrReplayRevision) {
		t.Fatalf("replay err = %v, want ErrReplayRevision", err)
	}

	equivCard := makeSampleCard("model-allowed", auth.issuerID, 2, clockNow, dom, nil)
	equivCard.Pricing.InputPerMillionUSD = 999.0
	signedEquiv, err := SignModelCard(equivCard, auth.forumPriv, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.RegisterSigned(signedEquiv); !errors.Is(err, forum.ErrEquivocation) {
		t.Fatalf("equivocation err = %v, want ErrEquivocation", err)
	}

	// Pre-seeded watermark blocks rev 2 on fresh directory.
	wmDir, err := NewModelDirectory(tsAllowed, WithClock(func() time.Time { return clockNow }), WithWatermarks(dir.HighWaterMarks()))
	if err != nil {
		t.Fatal(err)
	}
	if err := wmDir.RegisterSigned(signedRev2); !errors.Is(err, forum.ErrReplayRevision) {
		t.Fatalf("watermark replay err = %v, want ErrReplayRevision", err)
	}

	// Not-yet-valid fails closed.
	futureCard := makeSampleCard("model-allowed", auth.issuerID, 3, clockNow.Add(2*time.Hour), dom, nil)
	signedFuture, err := SignModelCard(futureCard, auth.forumPriv, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.RegisterSigned(signedFuture); !errors.Is(err, forum.ErrNotYetValid) {
		t.Fatalf("not yet valid err = %v, want ErrNotYetValid", err)
	}

	// Clock advance past ExpiresAt causes Get/List/Select to fail closed!
	clockNow = clockNow.Add(2 * time.Hour)
	if _, ok := dir.Get("model-allowed"); ok {
		t.Fatal("expired card must not be returned by Get")
	}
	if len(dir.List()) != 0 {
		t.Fatal("expired card must not be returned by List")
	}
	if _, err := dir.Select(ModelRequirement{Capabilities: []Capability{CapChat}}); !errors.Is(err, ErrNoEligibleModel) {
		t.Fatalf("Select on expired directory err = %v, want ErrNoEligibleModel", err)
	}

	// Intra-batch equivocation inside IngestForumDirectory rejects both entries.
	clockNow = time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	eqDir, err := NewModelDirectory(auth.trustStore(t, nil), WithClock(func() time.Time { return clockNow }))
	if err != nil {
		t.Fatal(err)
	}
	c1, _ := SignModelCard(makeSampleCard("m-eq", auth.issuerID, 1, clockNow, dom, nil), auth.forumPriv, nil)
	c2Card := makeSampleCard("m-eq", auth.issuerID, 1, clockNow, dom, nil)
	c2Card.CostUnits = 999
	c2, _ := SignModelCard(c2Card, auth.forumPriv, nil)
	rep, err := eqDir.IngestForumDirectory(BuildForumDirectoryDocument(c1, c2))
	if !errors.Is(err, forum.ErrEquivocation) || rep.AcceptedCount != 0 || rep.RejectedCount != 2 {
		t.Fatalf("intra-batch equivocation should reject both: err=%v rep=%+v", err, rep)
	}
}

func TestModelDirectoryDisabledAndDiversityFailClosed(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	auth := newTestAuthority(t, "issuer-main")
	ts := auth.trustStore(t, nil)

	dir, err := NewModelDirectory(ts, WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}

	register := func(id string, cost uint64, dom FailureDomain) {
		t.Helper()
		card := makeSampleCard(id, auth.issuerID, 1, now, dom, nil)
		card.CostUnits = cost
		signed, err := SignModelCard(card, auth.forumPriv, nil)
		if err != nil {
			t.Fatalf("SignModelCard(%s): %v", id, err)
		}
		if err := dir.RegisterSigned(signed); err != nil {
			t.Fatalf("RegisterSigned(%s): %v", id, err)
		}
	}

	// Incomplete FailureDomain in a validly signed Forum listing must fail closed on ingestion.
	incompleteListing, err := forum.SignListing(forum.ServiceListing{
		Schema:         forum.ListingSchemaV1,
		PeerID:         "m-incomplete",
		IssuerID:       auth.issuerID,
		Revision:       1,
		IssuedAt:       now.Add(-time.Minute),
		ExpiresAt:      now.Add(time.Hour),
		Endpoint:       "https://e1",
		Capabilities:   []string{"chat"},
		CostUnits:      10,
		CostUnit:       "credits",
		Availability:   forum.AvailabilityAvailable,
		AvailableSlots: 1,
		Metadata: map[string]string{
			"provider":     "p1",
			"model_family": "f1",
			// host_cluster intentionally omitted
		},
	}, auth.forumPriv)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dir.IngestForumDirectory(forum.DirectoryDocument{
		Schema:   forum.DirectorySchemaV1,
		Listings: []forum.SignedListing{incompleteListing},
	}); !errors.Is(err, ErrIncompleteFailureDomain) {
		t.Fatalf("incomplete domain err = %v, want ErrIncompleteFailureDomain", err)
	}

	// Register m1 and m2 sharing Provider -> SelectDiversePair must fail closed.
	register("m1", 10, FailureDomain{Provider: "p-a", ServiceEndpoint: "https://e1", ModelFamily: "f1", HostCluster: "c1"})
	register("m2", 20, FailureDomain{Provider: "p-a", ServiceEndpoint: "https://e2", ModelFamily: "f2", HostCluster: "c2"})
	if _, _, err := dir.SelectDiversePair(ModelRequirement{Capabilities: []Capability{CapChat}}); !errors.Is(err, ErrInsufficientDiversity) {
		t.Fatalf("shared provider pair err = %v, want ErrInsufficientDiversity", err)
	}

	// Disabling m2 and registering candidates sharing endpoint / family / cluster must still fail closed.
	_ = dir.SetDisabled("m2", true)
	register("m3-endpoint", 20, FailureDomain{Provider: "p-b", ServiceEndpoint: "https://e1", ModelFamily: "f2", HostCluster: "c2"})
	if _, _, err := dir.SelectDiversePair(ModelRequirement{Capabilities: []Capability{CapChat}}); !errors.Is(err, ErrInsufficientDiversity) {
		t.Fatalf("shared endpoint pair err = %v, want ErrInsufficientDiversity", err)
	}
	_ = dir.SetDisabled("m3-endpoint", true)

	register("m4-family", 20, FailureDomain{Provider: "p-b", ServiceEndpoint: "https://e2", ModelFamily: "f1", HostCluster: "c2"})
	if _, _, err := dir.SelectDiversePair(ModelRequirement{Capabilities: []Capability{CapChat}}); !errors.Is(err, ErrInsufficientDiversity) {
		t.Fatalf("shared family pair err = %v, want ErrInsufficientDiversity", err)
	}
	_ = dir.SetDisabled("m4-family", true)

	register("m5-cluster", 20, FailureDomain{Provider: "p-b", ServiceEndpoint: "https://e2", ModelFamily: "f2", HostCluster: "c1"})
	if _, _, err := dir.SelectDiversePair(ModelRequirement{Capabilities: []Capability{CapChat}}); !errors.Is(err, ErrInsufficientDiversity) {
		t.Fatalf("shared cluster pair err = %v, want ErrInsufficientDiversity", err)
	}
	_ = dir.SetDisabled("m5-cluster", true)

	// Test backtracking optimality on SelectDiverseSet(..., 3):
	// Rank order by CostUnits: m1 (10), c-blocker (15), c-alt-2 (25), c-alt-3 (30).
	// c-blocker conflicts with BOTH c-alt-2 (shared family f2) and c-alt-3 (shared cluster c3),
	// whereas {m1, c-alt-2, c-alt-3} is completely pairwise diverse!
	register("c-blocker", 15, FailureDomain{Provider: "p-blocker", ServiceEndpoint: "https://eb", ModelFamily: "f2", HostCluster: "c3"})
	register("c-alt-2", 25, FailureDomain{Provider: "p-2", ServiceEndpoint: "https://e2", ModelFamily: "f2", HostCluster: "c2"})
	register("c-alt-3", 30, FailureDomain{Provider: "p-3", ServiceEndpoint: "https://e3", ModelFamily: "f3", HostCluster: "c3"})

	pairA, pairB, err := dir.SelectDiversePair(ModelRequirement{Capabilities: []Capability{CapChat}})
	if err != nil {
		t.Fatalf("SelectDiversePair: %v", err)
	}
	if pairA.Card.Identity.Domain.ConflictsWith(pairB.Card.Identity.Domain) {
		t.Fatalf("SelectDiversePair returned conflicting domains")
	}

	set3, err := dir.SelectDiverseSet(ModelRequirement{Capabilities: []Capability{CapChat}}, 3)
	if err != nil {
		t.Fatalf("SelectDiverseSet(3) failed despite valid subset: %v", err)
	}
	if len(set3) != 3 || set3[0].Card.Identity.ModelID != "m1" || set3[1].Card.Identity.ModelID != "c-alt-2" || set3[2].Card.Identity.ModelID != "c-alt-3" {
		t.Fatalf("unexpected diverse set: %s, %s, %s", set3[0].Card.Identity.ModelID, set3[1].Card.Identity.ModelID, set3[2].Card.Identity.ModelID)
	}

	// Asking for 4 diverse models must fail closed.
	if _, err := dir.SelectDiverseSet(ModelRequirement{Capabilities: []Capability{CapChat}}, 4); !errors.Is(err, ErrInsufficientDiversity) {
		t.Fatalf("SelectDiverseSet(4) err = %v, want ErrInsufficientDiversity", err)
	}

	// Disabled checks.
	if err := dir.SetDisabled("m1", true); err != nil {
		t.Fatalf("SetDisabled: %v", err)
	}
	if e, ok := dir.Get("m1"); !ok || !e.Disabled {
		t.Fatalf("Get(m1) after disable: ok=%v disabled=%v", ok, e.Disabled)
	}
	if _, err := dir.SelectDiverseSet(ModelRequirement{Capabilities: []Capability{CapChat}}, 3); !errors.Is(err, ErrInsufficientDiversity) {
		t.Fatal("disabled m1 must be excluded from SelectDiverseSet")
	}
	if err := dir.SetDisabled("nonexistent", true); !errors.Is(err, ErrModelNotFound) {
		t.Fatalf("SetDisabled(unknown) err = %v, want ErrModelNotFound", err)
	}
}

func TestModelDirectoryConcurrentRace(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	auth := newTestAuthority(t, "issuer-race")
	dir, err := NewModelDirectory(auth.trustStore(t, nil), WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 4; i++ {
		id := fmt.Sprintf("m-%d", i)
		card := makeSampleCard(id, auth.issuerID, 1, now, FailureDomain{
			Provider:        fmt.Sprintf("p-%d", i),
			ServiceEndpoint: fmt.Sprintf("https://e-%d.example.com", i),
			ModelFamily:     fmt.Sprintf("f-%d", i),
			HostCluster:     fmt.Sprintf("c-%d", i),
		}, nil)
		s, err := SignModelCard(card, auth.forumPriv, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := dir.RegisterSigned(s); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for step := 0; step < 25; step++ {
				_ = dir.List()
				_, _ = dir.Get("m-0")
				_, _, _ = dir.SelectDiversePair(ModelRequirement{Capabilities: []Capability{CapChat}})
				if idx%2 == 0 {
					_ = dir.SetDisabled("m-3", step%2 == 0)
				}
			}
		}(g)
	}
	wg.Wait()

	// Sanity check unused sha256 import guard doesn't trigger if used cleanly.
	_ = sha256.Size
}

func TestModelDirectoryRequirementValidation(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	auth := newTestAuthority(t, "issuer-req")
	dir, err := NewModelDirectory(auth.trustStore(t, nil), WithClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	card := makeSampleCard("m-req", auth.issuerID, 1, now, FailureDomain{
		Provider: "p-req", ServiceEndpoint: "https://req.example.com/v1", ModelFamily: "f-req", HostCluster: "c-req",
	}, nil)
	signed, err := SignModelCard(card, auth.forumPriv, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.RegisterSigned(signed); err != nil {
		t.Fatal(err)
	}

	nan := math.NaN()
	posInf := math.Inf(1)
	negInf := math.Inf(-1)
	neg := -0.01

	badReqs := []ModelRequirement{
		{MaxInputPerMillionUSD: &nan},
		{MaxInputPerMillionUSD: &posInf},
		{MaxInputPerMillionUSD: &negInf},
		{MaxInputPerMillionUSD: &neg},
		{MaxOutputPerMillionUSD: &nan},
		{MaxOutputPerMillionUSD: &posInf},
		{MaxOutputPerMillionUSD: &negInf},
		{MaxOutputPerMillionUSD: &neg},
		{MinContextTokens: -1},
		{MinMaxOutputTokens: -1},
	}
	for i, req := range badReqs {
		if _, err := dir.Select(req); !errors.Is(err, ErrInvalidModelCard) {
			t.Fatalf("badReqs[%d] Select err = %v, want ErrInvalidModelCard", i, err)
		}
		if _, err := dir.SelectAll(req); !errors.Is(err, ErrInvalidModelCard) {
			t.Fatalf("badReqs[%d] SelectAll err = %v, want ErrInvalidModelCard", i, err)
		}
		if _, err := dir.SelectDiverseSet(req, 1); !errors.Is(err, ErrInvalidModelCard) {
			t.Fatalf("badReqs[%d] SelectDiverseSet err = %v, want ErrInvalidModelCard", i, err)
		}
	}

	// Valid finite bounds filter properly.
	okCap := 1.5
	if _, err := dir.Select(ModelRequirement{MaxInputPerMillionUSD: &okCap}); err != nil {
		t.Fatalf("valid MaxInputPerMillionUSD failed: %v", err)
	}
	tightCap := 1.0
	if _, err := dir.Select(ModelRequirement{MaxInputPerMillionUSD: &tightCap}); !errors.Is(err, ErrNoEligibleModel) {
		t.Fatalf("tight MaxInputPerMillionUSD err = %v, want ErrNoEligibleModel", err)
	}
}
