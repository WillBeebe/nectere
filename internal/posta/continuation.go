package posta

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/comlink/forum"
	"github.com/WillBeebe/posta/keyring"

	"github.com/WillBeebe/nectere/v2/internal/discovery"
	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

var (
	// ErrPeerUnavailable means the peer is not live now. The accepted request is
	// unchanged and can be continued later, until it expires.
	ErrPeerUnavailable = errors.New("posta continuation: peer is not available now")
	// ErrConsentRequired means there is no current Comlink consent for the call.
	ErrConsentRequired = errors.New("posta continuation: current Comlink consent required")
)

const liveCallWindow = time.Minute

// OfflineInvitee is an approved contact who can be sent an invitation while offline.
type OfflineInvitee struct {
	discovery.OfflineCandidate
	AllowedRoutes     []string `json:"allowed_routes"`
	NeedsTrustRefresh bool     `json:"needs_trust_refresh"` // Sending is blocked until refreshed.
}

// SelectOfflineInvitees matches signed Forum listings against approved contacts.
// It advances the persisted revision watermarks before returning, contacts no
// one, and creates no contacts.
func (s *Service) SelectOfflineInvitees(ctx context.Context, trust forum.TrustConfig, directory forum.DirectoryDocument, query forum.Query) ([]OfflineInvitee, []discovery.OfflineRejection, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, nil, err
	}
	if !s.enabled {
		return nil, nil, ErrServiceDisabled
	}
	if s.keyring == nil {
		return nil, nil, ErrReviewOnlyMode
	}
	records, err := s.ListContacts(ctx)
	if err != nil {
		return nil, nil, err
	}
	now := s.now()
	byID := make(map[string]OfflineInvitee)
	var contacts []discovery.OfflineContact
	for _, r := range records {
		if !r.Approved || r.Status != ContactStatusApproved || r.ForumListingID == "" || len(r.AllowedRoutes) == 0 {
			continue
		}
		status, err := s.keyring.InspectContact(r.ContactID, keyring.CheckOptions{Now: now, MaxTrustAge: time.Duration(s.pilot.MaxTrustAgeSec) * time.Second})
		if errors.Is(err, keyring.ErrPinNotFound) || (err == nil && (status.RequiresRePin || !status.HasActive)) {
			continue // Without a usable Posta key there is nothing to seal to.
		}
		if err != nil {
			return nil, nil, mapKeyringError(err)
		}
		byID[r.ContactID] = OfflineInvitee{AllowedRoutes: r.AllowedRoutes, NeedsTrustRefresh: status.NeedsTrustRefresh}
		contacts = append(contacts, discovery.OfflineContact{
			ContactID: r.ContactID, ForumPeerID: r.ForumListingID,
			Revision: uint64(r.ForumRevision), ListingDigest: r.ForumListingDigest,
		})
	}
	sel, err := discovery.SelectOffline(trust, directory, query, contacts, now)
	if err != nil {
		return nil, nil, err
	}
	for _, m := range sel.Watermarks {
		if err := s.UpdateForumWatermark(ctx, m.ContactID, m.ForumPeerID, int64(m.Revision), m.ListingDigest, m.ExpiresAt); err != nil {
			return nil, nil, err
		}
	}
	out := make([]OfflineInvitee, 0, len(sel.Candidates))
	for _, c := range sel.Candidates {
		inv := byID[c.ContactID]
		inv.OfflineCandidate = c
		out = append(out, inv)
	}
	return out, sel.Rejections, nil
}

// LiveCallRequest asks to continue an accepted invitation as a live call. Live
// and Consent must report current state from Comlink; nothing is taken from the
// invitation or remembered from when it was accepted.
type LiveCallRequest struct {
	OperationID      string
	PolicyRevision   string // Must match the accepted continuation.
	InputDigestsHash string // Must match the accepted continuation.
	ActorIsHuman     bool
	// ForumInput is the operator's discovery input. Required when the contact is
	// bound to a Forum listing.
	ForumInput []byte
	Live       func(ctx context.Context) (map[string]bool, error)
	Consent    func(ctx context.Context, comlinkNumber, operationID string) (bool, error)
}

// LiveCallTicket lets the operator's normal Comlink call path place one call. It
// carries no invitation text, and it is not a lease or a grant.
type LiveCallTicket struct {
	OperationID   string    `json:"operation_id"`
	ContactID     string    `json:"contact_id"`
	ComlinkNumber string    `json:"comlink_number"`
	ExpiresAt     time.Time `json:"expires_at"`
}

// BeginLiveCall re-checks the contact, key trust, live availability and consent,
// then claims the continuation and returns a ticket. It never dials. The claim
// (pending to running) means two callers cannot both get a ticket. The caller
// reports the outcome with UpdateContinuationState; after a crash the operation
// stays running and must be reconciled, not retried. A failed check leaves the
// request pending.
func (s *Service) BeginLiveCall(ctx context.Context, req LiveCallRequest) (LiveCallTicket, error) {
	if !req.ActorIsHuman {
		return LiveCallTicket{}, ErrHumanActorRequired
	}
	if req.OperationID == "" || req.PolicyRevision == "" || req.InputDigestsHash == "" || req.Live == nil || req.Consent == nil {
		return LiveCallTicket{}, fmt.Errorf("%w: operation, policy revision, input digests, live and consent checks are required", ErrInvalidConfig)
	}
	op, contact, err := s.checkLiveCall(ctx, req)
	if err != nil {
		return LiveCallTicket{}, err
	}
	number := contact.ComlinkPeerID
	live, err := req.Live(ctx)
	if err != nil {
		return LiveCallTicket{}, fmt.Errorf("%w: %w", ErrPeerUnavailable, err)
	}
	if !live[number] {
		return LiveCallTicket{}, ErrPeerUnavailable
	}
	if contact.ForumListingID != "" {
		if err := s.checkForumLive(contact, req.ForumInput, live); err != nil {
			return LiveCallTicket{}, err
		}
	}
	ok, err := req.Consent(ctx, number, op.OperationID)
	if err != nil {
		return LiveCallTicket{}, fmt.Errorf("%w: %w", ErrConsentRequired, err)
	}
	if !ok {
		return LiveCallTicket{}, ErrConsentRequired
	}
	// Asking for consent can take time. Check local state again, and make sure
	// the number that was consented to is still the approved one.
	if op, contact, err = s.checkLiveCall(ctx, req); err != nil {
		return LiveCallTicket{}, err
	}
	if contact.ComlinkPeerID != number {
		return LiveCallTicket{}, fmt.Errorf("%w: contact changed during the consent check", ErrConflict)
	}
	if op, err = s.UpdateContinuationState(ctx, op.OperationID, "pending", "running", ""); err != nil {
		return LiveCallTicket{}, err
	}
	expires := s.now().Add(liveCallWindow)
	if op.ExpiresAt.Before(expires) {
		expires = op.ExpiresAt
	}
	return LiveCallTicket{OperationID: op.OperationID, ContactID: contact.ContactID, ComlinkNumber: number, ExpiresAt: expires}, nil
}

func (s *Service) checkLiveCall(ctx context.Context, req LiveCallRequest) (ContinuationOperation, ContactRecord, error) {
	op, err := s.RevalidateContinuation(ctx, req.OperationID, req.PolicyRevision, req.InputDigestsHash)
	if err != nil {
		return op, ContactRecord{}, err
	}
	if op.State != "pending" {
		return op, ContactRecord{}, fmt.Errorf("%w: continuation is already %s", ErrConflict, op.State)
	}
	item, err := s.GetInboxItem(ctx, op.InboxEnvelopeID)
	if err != nil {
		return op, ContactRecord{}, err
	}
	if item.State != policy.DecisionAcceptedLive {
		return op, ContactRecord{}, fmt.Errorf("%w: invitation was not accepted for a live call", ErrPolicyDenied)
	}
	contact, err := s.GetContact(ctx, item.SenderID)
	if err != nil {
		return op, contact, err
	}
	if !contact.Approved || contact.Status != ContactStatusApproved {
		return op, contact, fmt.Errorf("%w: contact is not approved", ErrTrustBlocked)
	}
	if !isComlinkNumber(contact.ComlinkPeerID) {
		return op, contact, fmt.Errorf("%w: contact has no full Comlink number", ErrOperatorAction)
	}
	return op, contact, nil
}

func isComlinkNumber(n string) bool {
	return len(n) == 128 && strings.Trim(n, "0123456789abcdefghijklmnopqrstuvwxyz") == ""
}

// checkForumLive applies the unchanged LiveCandidates selector to one contact.
// The caller's allowlist, availability and number mapping still decide.
func (s *Service) checkForumLive(contact ContactRecord, forumInput []byte, live map[string]bool) error {
	if len(forumInput) == 0 {
		return fmt.Errorf("%w: Forum input is required for this contact", ErrOperatorAction)
	}
	var in discovery.Input
	if err := decodeStrictJSON(forumInput, &in); err != nil {
		return fmt.Errorf("%w: Forum input: %v", ErrInvalidConfig, err)
	}
	peer := contact.ForumListingID
	if in.PeerNumbers[peer] != contact.ComlinkPeerID {
		return fmt.Errorf("%w: Forum mapping and contact disagree on the Comlink number", ErrConflict)
	}
	var own []forum.SignedListing
	for _, l := range in.Directory.Listings {
		if l.Listing.PeerID != peer {
			continue
		}
		if int64(l.Listing.Revision) == contact.ForumRevision && "sha256:"+forum.ListingDigest(l.Listing) != contact.ForumListingDigest {
			return fmt.Errorf("%w: Forum listing differs from the one recorded at this revision", ErrConflict)
		}
		own = append(own, l)
	}
	in.Directory.Listings, in.Query.Limit, in.Watermarks = own, 0, nil
	if contact.ForumRevision > 1 {
		in.Watermarks = &forum.WatermarksDocument{
			Schema: forum.WatermarksSchemaV1, Revisions: map[string]uint64{peer: uint64(contact.ForumRevision) - 1},
		}
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return err
	}
	numbers, err := discovery.LiveCandidates(raw, live, s.now())
	if err != nil {
		return err
	}
	if !containsString(numbers, contact.ComlinkPeerID) {
		return ErrPeerUnavailable
	}
	return nil
}
