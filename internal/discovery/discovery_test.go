package discovery

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/comlink/forum"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

func TestDiscover(t *testing.T) {
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "0")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "0")
	t.Setenv("NECTERE_USAGE_DIR", "")
	before := telemetry.Default().Snapshot().Usage
	checkUsage := func(wantOK, wantError uint64) {
		t.Helper()
		after := telemetry.Default().Snapshot().Usage
		ok := after["forum_ok"] - before["forum_ok"]
		failed := after["forum_error"] - before["forum_error"]
		if ok != wantOK || failed != wantError {
			t.Fatalf("Forum usage delta = (%d, %d), want (%d, %d)", ok, failed, wantOK, wantError)
		}
	}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	seed := sha256.Sum256([]byte("test issuer"))
	priv := ed25519.NewKeyFromSeed(seed[:])
	trust := forum.TrustConfig{Schema: forum.TrustSchemaV1, Issuers: []forum.TrustedIssuer{{IssuerID: "issuer", PublicKey: forum.EncodePublicKey(priv.Public().(ed25519.PublicKey))}}}
	listing := func(peer string, rev uint64, availability forum.Availability, expiry time.Time, cost uint64) forum.SignedListing {
		t.Helper()
		slots := uint32(1)
		if availability == forum.AvailabilityOffline {
			slots = 0
		}
		l := forum.ServiceListing{Schema: forum.ListingSchemaV1, PeerID: peer, IssuerID: "issuer", Revision: rev, IssuedAt: now.Add(-time.Hour), ExpiresAt: expiry, Capabilities: []string{"build"}, CostUnits: cost, CostUnit: "credit", Availability: availability, AvailableSlots: slots}
		s, err := forum.SignListing(l, priv)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	input := Input{Trust: trust, Directory: forum.DirectoryDocument{Schema: forum.DirectorySchemaV1, Listings: []forum.SignedListing{
		listing("cheap", 1, forum.AvailabilityAvailable, now.Add(time.Hour), 1),
		listing("allowed", 1, forum.AvailabilityAvailable, now.Add(time.Hour), 2),
		listing("withdrawn", 2, forum.AvailabilityOffline, now.Add(time.Hour), 1),
		listing("withdrawn", 1, forum.AvailabilityAvailable, now.Add(time.Hour), 1),
		listing("expired", 2, forum.AvailabilityAvailable, now.Add(-time.Minute), 1),
		listing("expired", 1, forum.AvailabilityAvailable, now.Add(time.Hour), 1),
		listing("unavailable", 1, forum.AvailabilityAvailable, now.Add(time.Hour), 1),
	}}, Query: forum.Query{Capabilities: []string{"build"}, Limit: 1}, AllowedPeers: []string{"allowed", "withdrawn", "expired", "unavailable"}, Availability: map[string]bool{"allowed": true, "withdrawn": true, "expired": true, "unavailable": false, "cheap": true}}
	call := func(in Input) ([]byte, error) {
		t.Helper()
		b, err := json.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		return Discover(b, now)
	}
	data, err := call(input)
	if err != nil {
		t.Fatal(err)
	}
	var report struct {
		Schema, Project, Status string
		Result                  result
	}
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatal(err)
	}
	if report.Schema != forum.ReportSchemaV1 || report.Project != "forum" || report.Status != forum.StatusAttention {
		t.Fatalf("report %s", data)
	}
	s := report.Result.Search
	if len(s.Candidates) != 1 || s.Candidates[0].PeerID != "allowed" || s.Candidates[0].Rank != 1 || s.AuthorizationGranted || !s.AdvisoryOnly {
		t.Fatalf("search %s", data)
	}
	again, err := call(input)
	if err != nil || string(again) != string(data) {
		t.Fatalf("nondeterministic: %v", err)
	}
	checkUsage(2, 0)
	// The lowest-cost peer has no live mapping. It must not consume the only slot.
	live := input
	live.AllowedPeers = []string{"cheap", "allowed"}
	number := strings.Repeat("a", 128)
	live.PeerNumbers = map[string]string{"allowed": number}
	payload, err := json.Marshal(live)
	if err != nil {
		t.Fatal(err)
	}
	got, err := LiveCandidates(payload, map[string]bool{number: true}, now)
	if err != nil || len(got) != 1 || got[0] != number {
		t.Fatalf("live intersection before limit: %v (%v)", got, err)
	}
	checkUsage(3, 0)
	input.AllowedPeers = nil
	data, err = call(input)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Result.Search.Candidates) != 0 {
		t.Fatal("missing allowlist allowed candidates")
	}
	input.AllowedPeers = []string{"allowed"}
	input.Availability = nil
	data, err = call(input)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Result.Search.Candidates) != 0 {
		t.Fatal("missing availability allowed candidates")
	}
	input.Availability = map[string]bool{"allowed": true}
	input.Watermarks = &forum.WatermarksDocument{Schema: forum.WatermarksSchemaV1, Revisions: map[string]uint64{"allowed": 1}}
	data, err = call(input)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Result.Search.Candidates) != 0 {
		t.Fatal("watermark replay accepted")
	}
	checkUsage(6, 0)
	input.Watermarks = nil
	input.Directory.Listings[0].Signature = strings.Repeat("A", 88)
	if _, err := call(input); err == nil {
		t.Fatal("invalid signature accepted")
	}
	checkUsage(6, 1)
	live.Directory = input.Directory
	payload, err = json.Marshal(live)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LiveCandidates(payload, map[string]bool{number: true}, now); err == nil {
		t.Fatal("invalid signature accepted in live search")
	}
	checkUsage(6, 2)
	input.Directory.Listings[0] = listing("cheap", 1, forum.AvailabilityAvailable, now.Add(time.Hour), 1)
	other := sha256.Sum256([]byte("replaced issuer"))
	replacement := ed25519.NewKeyFromSeed(other[:])
	input.Trust.Issuers[0].PublicKey = forum.EncodePublicKey(replacement.Public().(ed25519.PublicKey))
	if _, err := call(input); err == nil {
		t.Fatal("replaced key accepted")
	}
	if _, err := Discover([]byte(`{"unknown":1}`), now); err == nil {
		t.Fatal("unknown input accepted")
	}
	if _, err := Discover([]byte(`{} {}`), now); err == nil {
		t.Fatal("trailing input accepted")
	}
	checkUsage(6, 5)
}
