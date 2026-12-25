package discovery

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/WillBeebe/comlink/forum"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

// LabelEligibleForInvitation is the only label the offline selector assigns.
// It says a Posta invitation may be written, never that the peer can take work.
const LabelEligibleForInvitation = "Eligible for invitation"

// OfflineContact is a locally approved contact bound to a Forum peer ID.
// Revision and ListingDigest are the watermark persisted by an earlier run;
// both are empty for a contact that has not been matched yet.
type OfflineContact struct {
	ContactID     string `json:"contact_id"`
	ForumPeerID   string `json:"forum_peer_id"`
	Revision      uint64 `json:"revision,omitempty"`
	ListingDigest string `json:"listing_digest,omitempty"`
}

// OfflineCandidate is an advisory match. It omits the listing's endpoint because
// delivery routes come only from the contact book.
type OfflineCandidate struct {
	Rank                   int                `json:"rank"`
	ContactID              string             `json:"contact_id"`
	ForumPeerID            string             `json:"forum_peer_id"`
	Label                  string             `json:"label"`
	EligibleForInvitation  bool               `json:"eligible_for_invitation"`
	AdvertisedAvailability forum.Availability `json:"advertised_availability"`
	Capabilities           []string           `json:"capabilities"`
	CostUnits              uint64             `json:"cost_units"`
	CostUnit               string             `json:"cost_unit"`
	Revision               uint64             `json:"revision"`
	ListingDigest          string             `json:"listing_digest"`
	ListingExpiresAt       time.Time          `json:"listing_expires_at"`
}

// OfflineWatermark must be persisted by the caller before acting on a selection.
type OfflineWatermark struct {
	ContactID     string
	ForumPeerID   string
	Revision      uint64
	ListingDigest string
	ExpiresAt     time.Time
}

// OfflineRejection explains why a listing for an approved contact was not used.
type OfflineRejection struct {
	ContactID string `json:"contact_id"`
	Revision  uint64 `json:"revision"`
	Code      string `json:"code"`
}

// OfflineSelection is the result of SelectOffline.
type OfflineSelection struct {
	Candidates []OfflineCandidate
	Watermarks []OfflineWatermark // Only contacts whose watermark advanced.
	Rejections []OfflineRejection
}

// SelectOffline matches approved contacts against signed, unexpired Forum
// listings without requiring anyone to be online. It is separate from
// LiveCandidates, whose availability requirements are unchanged.
//
// A persisted revision alone is not enough: Forum treats a listing at exactly
// the watermark as a replay, so an unchanged listing would disappear on the
// second run. The digest lets an unchanged listing stay eligible while a
// different listing at the same revision is refused.
func SelectOffline(trust forum.TrustConfig, directory forum.DirectoryDocument, query forum.Query, contacts []OfflineContact, now time.Time) (_ OfflineSelection, err error) {
	defer func() {
		if err != nil {
			telemetry.RecordUsage("forum_error", 1)
			return
		}
		telemetry.RecordUsage("forum_ok", 1)
	}()
	var out OfflineSelection
	if now.IsZero() {
		return out, errors.New("discovery: missing clock")
	}
	if directory.Schema != forum.DirectorySchemaV1 {
		return out, fmt.Errorf("discovery: invalid directory schema %q", directory.Schema)
	}
	if query.Limit < 0 {
		return out, errors.New("discovery: invalid limit")
	}
	store, err := forum.NewTrustStore(trust)
	if err != nil {
		return out, err
	}

	byPeer := make(map[string]OfflineContact, len(contacts))
	seen := make(map[string]bool, len(contacts))
	floors := make(map[string]uint64)
	for _, c := range contacts {
		if c.ContactID == "" || c.ForumPeerID == "" || (c.Revision > 0) != (c.ListingDigest != "") {
			return out, errors.New("discovery: incomplete offline contact")
		}
		if _, dup := byPeer[c.ForumPeerID]; dup || seen[c.ContactID] {
			return out, errors.New("discovery: ambiguous contact to Forum peer mapping")
		}
		byPeer[c.ForumPeerID], seen[c.ContactID] = c, true
		if c.Revision > 1 {
			floors[c.ForumPeerID] = c.Revision - 1
		}
	}
	dir, err := forum.NewDirectory(store, forum.WithWatermarks(floors))
	if err != nil {
		return out, err
	}

	// Ignore peers that are not contacts, so an unrelated bad listing cannot
	// block the selection. Oldest-first lets a newer listing supersede.
	var listings []forum.SignedListing
	for _, l := range directory.Listings {
		if _, ok := byPeer[l.Listing.PeerID]; ok {
			listings = append(listings, l)
		}
	}
	sort.SliceStable(listings, func(i, j int) bool {
		a, b := listings[i].Listing, listings[j].Listing
		if a.PeerID != b.PeerID {
			return a.PeerID < b.PeerID
		}
		return a.Revision < b.Revision
	})

	marks := make(map[string]OfflineWatermark)
	conflicted := make(map[string]bool)
	for _, l := range listings {
		c := byPeer[l.Listing.PeerID]
		digest := "sha256:" + forum.ListingDigest(l.Listing)
		upErr := dir.Upsert(l, now)
		if upErr == nil && l.Listing.Revision == c.Revision && digest != c.ListingDigest {
			upErr = forum.ErrEquivocation
		}
		// Upsert checks the signature first, so a forged listing can only add a
		// rejection. It can never mark a real peer as conflicted.
		if errors.Is(upErr, forum.ErrEquivocation) {
			conflicted[c.ForumPeerID] = true
		}
		if upErr != nil {
			out.Rejections = append(out.Rejections, OfflineRejection{ContactID: c.ContactID, Revision: l.Listing.Revision, Code: forum.RejectionCode(upErr)})
		}
		// An expired listing still advances the watermark.
		if (upErr == nil || errors.Is(upErr, forum.ErrExpired)) && l.Listing.Revision > c.Revision {
			marks[c.ForumPeerID] = OfflineWatermark{
				ContactID: c.ContactID, ForumPeerID: c.ForumPeerID,
				Revision: l.Listing.Revision, ListingDigest: digest, ExpiresAt: l.Listing.ExpiresAt.UTC(),
			}
		}
	}
	for _, m := range marks {
		out.Watermarks = append(out.Watermarks, m)
	}
	sort.Slice(out.Watermarks, func(i, j int) bool { return out.Watermarks[i].ContactID < out.Watermarks[j].ContactID })

	limit := query.Limit
	query.Limit, query.MinSlots, query.MinAvailability = 0, 0, forum.AvailabilityOffline
	found, err := dir.Search(query, now)
	if err != nil {
		return OfflineSelection{}, err
	}
	for _, m := range found.Candidates {
		if conflicted[m.PeerID] {
			continue
		}
		if limit > 0 && len(out.Candidates) == limit {
			break
		}
		out.Candidates = append(out.Candidates, OfflineCandidate{
			Rank: len(out.Candidates) + 1, ContactID: byPeer[m.PeerID].ContactID, ForumPeerID: m.PeerID,
			Label: LabelEligibleForInvitation, EligibleForInvitation: true,
			AdvertisedAvailability: m.Availability, Capabilities: m.Capabilities,
			CostUnits: m.CostUnits, CostUnit: m.CostUnit,
			Revision: m.Revision, ListingDigest: "sha256:" + m.Digest, ListingExpiresAt: m.ExpiresAt.UTC(),
		})
	}
	return out, nil
}
