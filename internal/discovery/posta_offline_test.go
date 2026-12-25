package discovery

import (
	"bytes"
	"crypto/ed25519"
	"testing"
	"time"

	"github.com/WillBeebe/comlink/forum"
)

func TestSelectOffline(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	priv := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{1}, 32))
	forger := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{2}, 32))
	trust := forum.TrustConfig{Schema: forum.TrustSchemaV1, Issuers: []forum.TrustedIssuer{{IssuerID: "issuer", PublicKey: forum.EncodePublicKey(priv.Public().(ed25519.PublicKey))}}}
	sign := func(key ed25519.PrivateKey, peer string, rev, cost uint64, av forum.Availability, exp time.Time) forum.SignedListing {
		t.Helper()
		l := forum.ServiceListing{Schema: forum.ListingSchemaV1, PeerID: peer, IssuerID: "issuer", Revision: rev, IssuedAt: now.Add(-2 * time.Hour), ExpiresAt: exp, Endpoint: "ssh://attacker.example", Capabilities: []string{"build"}, CostUnits: cost, CostUnit: "credit", Availability: av}
		if av != forum.AvailabilityOffline {
			l.AvailableSlots = 1
		}
		s, err := forum.SignListing(l, key)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	later := now.Add(time.Hour)
	off := func(peer string, rev, cost uint64) forum.SignedListing {
		return sign(priv, peer, rev, cost, forum.AvailabilityOffline, later)
	}
	dir := func(l ...forum.SignedListing) forum.DirectoryDocument {
		return forum.DirectoryDocument{Schema: forum.DirectorySchemaV1, Listings: l}
	}
	digest := func(l forum.SignedListing) string { return "sha256:" + forum.ListingDigest(l.Listing) }
	query := forum.Query{Capabilities: []string{"build"}}
	run := func(q forum.Query, d forum.DirectoryDocument, c ...OfflineContact) OfflineSelection {
		t.Helper()
		sel, err := SelectOffline(trust, d, q, c, now)
		if err != nil {
			t.Fatal(err)
		}
		return sel
	}
	ada := OfflineContact{ContactID: "ada", ForumPeerID: "ada-peer"}
	bob := OfflineContact{ContactID: "bob", ForumPeerID: "bob-peer"}
	ada5 := off("ada-peer", 5, 2)

	// Offline and online contacts are both eligible for an invitation. Peers that
	// are not contacts are ignored, even when their listings are forged.
	sel := run(query, dir(ada5, sign(priv, "bob-peer", 1, 1, forum.AvailabilityAvailable, later), off("stranger", 1, 0), sign(forger, "stranger-2", 1, 0, forum.AvailabilityOffline, later)), ada, bob)
	if len(sel.Candidates) != 2 || len(sel.Rejections) != 0 || len(sel.Watermarks) != 2 {
		t.Fatalf("selection = %+v", sel)
	}
	for i, c := range sel.Candidates {
		if c.Rank != i+1 || c.Label != "Eligible for invitation" || !c.EligibleForInvitation {
			t.Errorf("candidate = %+v", c)
		}
	}
	if q := query; true {
		q.Limit = 1
		if got := run(q, dir(ada5, off("bob-peer", 1, 1)), ada, bob); len(got.Candidates) != 1 {
			t.Errorf("limit ignored: %+v", got.Candidates)
		}
	}

	// Persist the watermark: the same listing stays eligible, and nothing else at
	// or below that revision does.
	seen := ada
	seen.Revision, seen.ListingDigest = 5, digest(ada5)
	for name, tc := range map[string]struct {
		listings []forum.SignedListing
		want     int
		mark     uint64 // Newly advanced watermark, or 0.
		code     string
	}{
		"unchanged":           {[]forum.SignedListing{ada5}, 1, 0, ""},
		"newer":               {[]forum.SignedListing{off("ada-peer", 6, 2)}, 1, 6, ""},
		"rollback":            {[]forum.SignedListing{off("ada-peer", 3, 2)}, 0, 0, forum.RejectionCode(forum.ErrRollback)},
		"same revision":       {[]forum.SignedListing{off("ada-peer", 5, 9)}, 0, 0, forum.RejectionCode(forum.ErrEquivocation)},
		"conflict in batch":   {[]forum.SignedListing{off("ada-peer", 6, 1), off("ada-peer", 6, 2)}, 0, 6, forum.RejectionCode(forum.ErrEquivocation)},
		"expired supersedes":  {[]forum.SignedListing{ada5, sign(priv, "ada-peer", 7, 2, forum.AvailabilityOffline, now.Add(-time.Minute))}, 0, 7, forum.RejectionCode(forum.ErrExpired)},
		"forgery is harmless": {[]forum.SignedListing{ada5, sign(forger, "ada-peer", 5, 9, forum.AvailabilityOffline, later), sign(forger, "ada-peer", 99, 9, forum.AvailabilityOffline, later)}, 1, 0, forum.RejectionCode(forum.ErrInvalidSignature)},
	} {
		sel := run(query, dir(tc.listings...), seen)
		if len(sel.Candidates) != tc.want {
			t.Errorf("%s: candidates = %+v", name, sel.Candidates)
		}
		if (tc.mark == 0) != (len(sel.Watermarks) == 0) || (tc.mark != 0 && sel.Watermarks[0].Revision != tc.mark) {
			t.Errorf("%s: watermarks = %+v, want %d", name, sel.Watermarks, tc.mark)
		}
		if (tc.code == "") != (len(sel.Rejections) == 0) || (tc.code != "" && sel.Rejections[0].Code != tc.code) {
			t.Errorf("%s: rejections = %+v, want %q", name, sel.Rejections, tc.code)
		}
	}

	for name, contacts := range map[string][]OfflineContact{
		"shared peer":    {ada, {ContactID: "bob", ForumPeerID: "ada-peer"}},
		"shared contact": {ada, {ContactID: "ada", ForumPeerID: "bob-peer"}},
		"no digest":      {{ContactID: "ada", ForumPeerID: "ada-peer", Revision: 5}},
	} {
		if _, err := SelectOffline(trust, dir(ada5), query, contacts, now); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
