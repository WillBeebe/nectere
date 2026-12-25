package posta

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	libposta "github.com/WillBeebe/posta"
	"github.com/WillBeebe/posta/keyring"

	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

// Supported local delivery route kinds for operator-approved contacts.
const (
	RouteDirectSSH   = "direct_ssh"
	RouteDropHost    = "drop_host"
	RoutePortus      = "portus"
	RouteOfflineFile = "offline_file"
)

// Contact trust lifecycle states tracked in the local contact book.
const (
	ContactStatusApproved   = "approved"
	ContactStatusDisabled   = "disabled"
	ContactStatusRevoked    = "revoked"
	ContactStatusNeedsRepin = "needs_repin"
)

var allowedRouteKinds = map[string]struct{}{
	RouteDirectSSH:   {},
	RouteDropHost:    {},
	RoutePortus:      {},
	RouteOfflineFile: {},
}

// ContactRecord links a stable local contact identifier to independently
// verified Posta keyring pins, optional Forum listing watermarks, allowed
// local delivery routes, Comlink identity, Nexum principal, and compute peer
// card pins. DisplayName is purely descriptive and is never identity evidence.
type ContactRecord struct {
	ContactID           string    `json:"contact_id"`
	DisplayName         string    `json:"display_name,omitempty"`
	PostaFingerprint    string    `json:"posta_fingerprint,omitempty"`
	ActiveKeyGen        uint64    `json:"active_key_gen"`
	ForumListingID      string    `json:"forum_listing_id,omitempty"`
	ForumRevision       int64     `json:"forum_revision,omitempty"`
	ForumListingDigest  string    `json:"forum_listing_digest,omitempty"`
	ForumExpiresAt      time.Time `json:"forum_expires_at,omitempty"`
	AllowedRoutes       []string  `json:"allowed_routes,omitempty"`
	SSHHostAlias        string    `json:"ssh_host_alias,omitempty"`
	DropHostAlias       string    `json:"drop_host_alias,omitempty"`
	ReplyMailboxAlias   string    `json:"reply_mailbox_alias,omitempty"`
	ComlinkIdentity     string    `json:"comlink_identity,omitempty"`
	ComlinkPeerID       string    `json:"comlink_peer_id,omitempty"`
	NexumPrincipal      string    `json:"nexum_principal,omitempty"`
	PeerCardDigest      string    `json:"peer_card_digest,omitempty"`
	PeerCardFingerprint string    `json:"peer_card_fingerprint,omitempty"`
	ComputeIdentity     string    `json:"compute_identity,omitempty"`
	Approved            bool      `json:"approved"`
	Status              string    `json:"status"`
	CreatedAt           time.Time `json:"created_at"`
	UpdatedAt           time.Time `json:"updated_at"`
}

// ResolvedRoute maps an invitation's opaque ReplyMailbox alias strictly through
// the operator's local contact book without ever treating the alias as a host,
// command, or filesystem path.
type ResolvedRoute struct {
	ContactID         string `json:"contact_id"`
	RouteID           string `json:"route_id"`
	SSHHostAlias      string `json:"ssh_host_alias,omitempty"`
	DropHostAlias     string `json:"drop_host_alias,omitempty"`
	ReplyMailboxAlias string `json:"reply_mailbox_alias,omitempty"`
}

// ContactTrustSummary merges the local contact book with live managed keyring
// trust, freshness, and rollback-checkpoint state.
type ContactTrustSummary struct {
	Contact           ContactRecord         `json:"contact"`
	KeyringStatus     keyring.ContactStatus `json:"keyring_status"`
	NeedsTrustRefresh bool                  `json:"needs_trust_refresh"`
	RequiresRePin     bool                  `json:"requires_repin"`
	StatusLabel       string                `json:"status_label"`
}

// RevocationEffect reports the atomic local side effects applied when a contact
// or key generation is revoked (invalidated pending decisions, stopped outbox
// items, and expired local review copies).
type RevocationEffect struct {
	ContactID           string                     `json:"contact_id"`
	Records             []keyring.RevocationRecord `json:"records"`
	InvalidatedInbox    int64                      `json:"invalidated_inbox"`
	ExpiredReviewCopies int64                      `json:"expired_review_copies"`
	BlockedOutbox       int64                      `json:"blocked_outbox"`
}

func validateContactRecord(rec *ContactRecord) error {
	if err := validateSafeID(rec.ContactID); err != nil {
		return fmt.Errorf("%w: contact_id: %v", ErrInvalidConfig, err)
	}
	if strings.ContainsAny(rec.DisplayName, "\r\n\x00") || len(rec.DisplayName) > 128 {
		return fmt.Errorf("%w: invalid display_name", ErrInvalidConfig)
	}
	for _, field := range []struct {
		name string
		val  string
	}{
		{"ssh_host_alias", rec.SSHHostAlias},
		{"drop_host_alias", rec.DropHostAlias},
		{"reply_mailbox_alias", rec.ReplyMailboxAlias},
		{"forum_listing_id", rec.ForumListingID},
		{"comlink_identity", rec.ComlinkIdentity},
		{"comlink_peer_id", rec.ComlinkPeerID},
		{"nexum_principal", rec.NexumPrincipal},
		{"compute_identity", rec.ComputeIdentity},
	} {
		if field.val == "" {
			continue
		}
		if strings.ContainsAny(field.val, " \t\r\n\x00;|&$`<>(){}[]'\"\\") || strings.Contains(field.val, "..") || strings.HasPrefix(field.val, "-") {
			return fmt.Errorf("%w: %s contains disallowed characters", ErrInvalidConfig, field.name)
		}
		if len(field.val) > 128 {
			return fmt.Errorf("%w: %s exceeds 128 bytes", ErrInvalidConfig, field.name)
		}
	}
	for _, digest := range []struct {
		name string
		val  string
	}{
		{"posta_fingerprint", rec.PostaFingerprint},
		{"forum_listing_digest", rec.ForumListingDigest},
		{"peer_card_digest", rec.PeerCardDigest},
		{"peer_card_fingerprint", rec.PeerCardFingerprint},
	} {
		if digest.val == "" {
			continue
		}
		if err := validateCanonicalSHA256(digest.val); err != nil {
			return fmt.Errorf("%w: %s: %v", ErrInvalidConfig, digest.name, err)
		}
	}
	if rec.ForumRevision < 0 {
		return fmt.Errorf("%w: forum_revision cannot be negative", ErrInvalidConfig)
	}
	seen := make(map[string]struct{}, len(rec.AllowedRoutes))
	cleanRoutes := make([]string, 0, len(rec.AllowedRoutes))
	for _, rt := range rec.AllowedRoutes {
		if _, ok := allowedRouteKinds[rt]; !ok {
			return fmt.Errorf("%w: unsupported route %q", ErrInvalidConfig, rt)
		}
		if _, dup := seen[rt]; !dup {
			seen[rt] = struct{}{}
			cleanRoutes = append(cleanRoutes, rt)
		}
	}
	slices.Sort(cleanRoutes)
	rec.AllowedRoutes = cleanRoutes

	if rec.Status == "" {
		if rec.Approved {
			rec.Status = ContactStatusApproved
		} else {
			rec.Status = ContactStatusDisabled
		}
	}
	switch rec.Status {
	case ContactStatusApproved, ContactStatusDisabled, ContactStatusRevoked, ContactStatusNeedsRepin:
	default:
		return fmt.Errorf("%w: unsupported contact status %q", ErrInvalidConfig, rec.Status)
	}
	return nil
}

func validateCanonicalSHA256(v string) error {
	if !strings.HasPrefix(v, "sha256:") {
		return errors.New("must have sha256: prefix")
	}
	hexPart := strings.TrimPrefix(v, "sha256:")
	if len(hexPart) != 64 {
		return errors.New("sha256 hex digest must be 64 characters")
	}
	for i := 0; i < len(hexPart); i++ {
		c := hexPart[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return errors.New("sha256 hex digest must be lowercase hex")
		}
	}
	return nil
}

// keepForumWatermarkSQL is true when an edit names no Forum listing, or names the
// current listing at a revision that is not newer. The stored watermark is then
// kept, so an ordinary edit cannot make an old listing acceptable again.
const keepForumWatermarkSQL = `(excluded.forum_listing_id = '' OR
	(excluded.forum_listing_id = contacts.forum_listing_id AND excluded.forum_revision <= contacts.forum_revision))`

// UpsertContact creates or updates an operator-controlled contact record in the
// local contact book. Incoming invitations never call this method.
// The Forum watermark only moves forward; see keepForumWatermarkSQL.
func (s *Service) UpsertContact(ctx context.Context, rec ContactRecord) (ContactRecord, error) {
	if err := s.ensureOpen(); err != nil {
		return ContactRecord{}, err
	}
	if err := validateContactRecord(&rec); err != nil {
		return ContactRecord{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	nowSec := now.Unix()
	routesJSON, err := json.Marshal(rec.AllowedRoutes)
	if err != nil {
		return ContactRecord{}, err
	}

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return ContactRecord{}, err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO contacts (
			contact_id, display_name, posta_fingerprint, active_key_gen,
			forum_listing_id, forum_revision, forum_listing_digest, forum_expires_at_sec,
			allowed_routes_json, ssh_host_alias, drop_host_alias, reply_mailbox_alias,
			comlink_identity, comlink_peer_id, nexum_principal,
			peer_card_digest, peer_card_fingerprint, compute_identity,
			approved, status, created_at_sec, updated_at_sec
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(contact_id) DO UPDATE SET
			display_name = excluded.display_name,
			posta_fingerprint = CASE WHEN excluded.posta_fingerprint != '' THEN excluded.posta_fingerprint ELSE contacts.posta_fingerprint END,
			active_key_gen = CASE WHEN excluded.posta_fingerprint != '' THEN excluded.active_key_gen ELSE contacts.active_key_gen END,
			forum_listing_id = CASE WHEN `+keepForumWatermarkSQL+` THEN contacts.forum_listing_id ELSE excluded.forum_listing_id END,
			forum_revision = CASE WHEN `+keepForumWatermarkSQL+` THEN contacts.forum_revision ELSE excluded.forum_revision END,
			forum_listing_digest = CASE WHEN `+keepForumWatermarkSQL+` THEN contacts.forum_listing_digest ELSE excluded.forum_listing_digest END,
			forum_expires_at_sec = CASE WHEN `+keepForumWatermarkSQL+` THEN contacts.forum_expires_at_sec ELSE excluded.forum_expires_at_sec END,
			allowed_routes_json = excluded.allowed_routes_json,
			ssh_host_alias = excluded.ssh_host_alias,
			drop_host_alias = excluded.drop_host_alias,
			reply_mailbox_alias = excluded.reply_mailbox_alias,
			comlink_identity = excluded.comlink_identity,
			comlink_peer_id = excluded.comlink_peer_id,
			nexum_principal = excluded.nexum_principal,
			peer_card_digest = excluded.peer_card_digest,
			peer_card_fingerprint = excluded.peer_card_fingerprint,
			compute_identity = excluded.compute_identity,
			approved = excluded.approved,
			status = excluded.status,
			updated_at_sec = excluded.updated_at_sec
	`,
		rec.ContactID, rec.DisplayName, rec.PostaFingerprint, int64(rec.ActiveKeyGen),
		rec.ForumListingID, rec.ForumRevision, rec.ForumListingDigest, unixOrZero(rec.ForumExpiresAt),
		string(routesJSON), rec.SSHHostAlias, rec.DropHostAlias, rec.ReplyMailboxAlias,
		rec.ComlinkIdentity, rec.ComlinkPeerID, rec.NexumPrincipal,
		rec.PeerCardDigest, rec.PeerCardFingerprint, rec.ComputeIdentity,
		boolToInt(rec.Approved), rec.Status, nowSec, nowSec,
	); err != nil {
		return ContactRecord{}, fmt.Errorf("posta contacts: upsert: %w", err)
	}

	meta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return ContactRecord{}, err
	}
	saved, err := getContactTx(ctx, tx, rec.ContactID)
	if err != nil {
		return ContactRecord{}, err
	}
	if err := tx.Commit(); err != nil {
		return ContactRecord{}, err
	}
	s.syncCheckpointBestEffort(meta, nowSec)
	return saved, nil
}

// GetContact returns the operator contact record for contactID.
func (s *Service) GetContact(ctx context.Context, contactID string) (ContactRecord, error) {
	if err := s.ensureOpen(); err != nil {
		return ContactRecord{}, err
	}
	if err := validateSafeID(contactID); err != nil {
		return ContactRecord{}, fmt.Errorf("%w: contact_id: %v", ErrInvalidConfig, err)
	}
	return getContactDB(ctx, s.db, contactID)
}

// ListContacts returns all local contact records sorted by ContactID.
func (s *Service) ListContacts(ctx context.Context) ([]ContactRecord, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT contact_id, display_name, posta_fingerprint, active_key_gen,
		       forum_listing_id, forum_revision, forum_listing_digest, forum_expires_at_sec,
		       allowed_routes_json, ssh_host_alias, drop_host_alias, reply_mailbox_alias,
		       comlink_identity, comlink_peer_id, nexum_principal,
		       peer_card_digest, peer_card_fingerprint, compute_identity,
		       approved, status, created_at_sec, updated_at_sec
		FROM contacts ORDER BY contact_id ASC
	`)
	if err != nil {
		return nil, fmt.Errorf("posta contacts: list: %w", err)
	}
	defer rows.Close()

	var out []ContactRecord
	for rows.Next() {
		rec, err := scanContact(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	return out, rows.Err()
}

// PinContactOutOfBand pins a contact's generation-0 Posta identity in the
// managed keyring with explicit operator confirmation and records the contact
// binding in SQLite.
func (s *Service) PinContactOutOfBand(ctx context.Context, rec ContactRecord, pub libposta.PublicIdentity, conf keyring.OperatorConfirmation, outOfBandMethod string) (ContactRecord, error) {
	if err := s.ensureOpen(); err != nil {
		return ContactRecord{}, err
	}
	if s.keyring == nil {
		return ContactRecord{}, fmt.Errorf("%w: managed keyring unavailable", ErrReviewOnlyMode)
	}
	if rec.ContactID == "" {
		rec.ContactID = pub.ID
	}
	if rec.ContactID != pub.ID {
		return ContactRecord{}, fmt.Errorf("%w: contact_id %q does not match public identity %q", ErrInvalidConfig, rec.ContactID, pub.ID)
	}
	genRec, err := s.keyring.PinOutOfBand(pub, conf, outOfBandMethod)
	if err != nil {
		return ContactRecord{}, err
	}
	rec.PostaFingerprint = genRec.Public.Fingerprint
	rec.ActiveKeyGen = genRec.Generation
	if rec.Status == "" {
		if rec.Approved {
			rec.Status = ContactStatusApproved
		} else {
			rec.Status = ContactStatusDisabled
		}
	}
	return s.UpsertContact(ctx, rec)
}

// MigrateLegacyPins performs a dry-run fingerprint report or one-time gen-0
// import from an immutable legacy posta.PinStore into the managed keyring and
// contact book without modifying legacy pin files.
func (s *Service) MigrateLegacyPins(ctx context.Context, legacyPins *libposta.PinStore, opts keyring.MigrateOptions) (keyring.MigrationReport, error) {
	if err := s.ensureOpen(); err != nil {
		return keyring.MigrationReport{}, err
	}
	if s.keyring == nil {
		return keyring.MigrationReport{}, fmt.Errorf("%w: managed keyring unavailable", ErrReviewOnlyMode)
	}
	if opts.Now.IsZero() {
		opts.Now = s.now()
	}
	report, err := s.keyring.MigrateFromPinStore(legacyPins, opts)
	if err != nil || opts.DryRun {
		return report, err
	}
	for _, entry := range report.Entries {
		if entry.Action != "imported_gen0" {
			continue
		}
		if _, uErr := s.UpsertContact(ctx, ContactRecord{
			ContactID:        entry.ContactID,
			PostaFingerprint: entry.Fingerprint,
			ActiveKeyGen:     entry.Generation,
			Approved:         true,
			Status:           ContactStatusApproved,
		}); uErr != nil {
			return report, uErr
		}
	}
	return report, nil
}

// RotateContactKey validates a dual-signed RotationStatement through the Fari
// rotation policy and managed keyring, atomically advancing the contact's
// active generation without silently redirecting already-queued outbox mail.
func (s *Service) RotateContactKey(ctx context.Context, stmt *keyring.RotationStatement, conf keyring.OperatorConfirmation) (keyring.GenerationRecord, error) {
	if err := s.ensureOpen(); err != nil {
		return keyring.GenerationRecord{}, err
	}
	if s.keyring == nil {
		return keyring.GenerationRecord{}, fmt.Errorf("%w: managed keyring unavailable", ErrReviewOnlyMode)
	}
	if stmt == nil {
		return keyring.GenerationRecord{}, fmt.Errorf("%w: nil rotation statement", ErrInvalidConfig)
	}

	status, err := s.keyring.InspectContact(stmt.ContactID, keyring.CheckOptions{Now: s.now()})
	if err != nil {
		return keyring.GenerationRecord{}, err
	}
	cp, err := s.keyring.Checkpoint()
	if err != nil {
		return keyring.GenerationRecord{}, err
	}
	var currentGen int64
	if len(status.Generations) > 0 {
		currentGen = int64(status.Generations[len(status.Generations)-1].Generation)
	}
	var cpGen int64
	if ccp, ok := cp.Contacts[stmt.ContactID]; ok {
		cpGen = int64(ccp.HighestGeneration)
	}

	var oldPub libposta.PublicIdentity
	if len(status.Generations) > 0 {
		oldPub = status.Generations[len(status.Generations)-1].Public
	}
	stmtErr := keyring.VerifyRotationStatement(stmt, oldPub)
	keyMatValid := stmt.NewPublic.Validate() == nil

	rotOut, fErr := policy.TryEvalRotationTransition(policy.RotationTransitionIn{
		CurrentGen:              currentGen,
		NextGen:                 int64(stmt.NewGeneration),
		RollbackCheckpointGen:   cpGen,
		FingerprintsDistinct:    stmt.OldFingerprint != stmt.NewFingerprint,
		ProofOldValid:           stmtErr == nil,
		ProofNewValid:           stmtErr == nil,
		SigningMaterialValid:    keyMatValid,
		EncryptionMaterialValid: keyMatValid,
		OperatorConfirmed:       conf.Confirmed,
		ActivationSec:           unixOrZero(stmt.ActivatedAt),
		RetirementSec:           unixOrZero(stmt.RetiresAt),
		GraceUntilSec:           unixOrZero(stmt.RetiresAt),
	})
	if fErr != nil {
		return keyring.GenerationRecord{}, fmt.Errorf("posta contacts: rotation policy eval: %w", fErr)
	}
	if !rotOut.Allowed {
		s.metrics.incDenied(rotOut.Reason)
		if stmtErr != nil {
			return keyring.GenerationRecord{}, fmt.Errorf("%w (%s): %w", ErrPolicyDenied, rotOut.Reason, stmtErr)
		}
		return keyring.GenerationRecord{}, fmt.Errorf("%w: %s", ErrPolicyDenied, rotOut.Reason)
	}

	genRec, err := s.keyring.ApplyRotation(stmt, conf)
	if err != nil {
		return keyring.GenerationRecord{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	nowSec := s.now().Unix()
	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return genRec, err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		UPDATE contacts
		SET posta_fingerprint = ?, active_key_gen = ?, updated_at_sec = ?
		WHERE contact_id = ?
	`, genRec.Public.Fingerprint, int64(genRec.Generation), nowSec, stmt.ContactID); err != nil {
		return genRec, err
	}
	meta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return genRec, err
	}
	if err := tx.Commit(); err != nil {
		return genRec, err
	}
	s.syncCheckpointBestEffort(meta, nowSec)
	s.logRedacted("contact_key_rotated", "ok", nil)
	return genRec, nil
}

// RevokeContactGeneration revokes a contact key generation in the managed
// keyring and atomically blocks outbound sends, invalidates pending inbox
// decisions bound to compromised generations, and expires local review copies.
func (s *Service) RevokeContactGeneration(ctx context.Context, req keyring.RevocationRequest) (RevocationEffect, error) {
	if err := s.ensureOpen(); err != nil {
		return RevocationEffect{}, err
	}
	if s.keyring == nil {
		return RevocationEffect{}, fmt.Errorf("%w: managed keyring unavailable", ErrReviewOnlyMode)
	}
	if req.RevokedAt.IsZero() {
		req.RevokedAt = s.now()
	}
	revRec, err := s.keyring.RevokeGeneration(req)
	if err != nil {
		return RevocationEffect{}, err
	}
	return s.applyRevocationSideEffects(ctx, req.ContactID, []keyring.RevocationRecord{revRec})
}

// RevokeContact revokes all generations of a contact and atomically blocks
// sends, invalidates pending inbox decisions, and expires local review copies.
func (s *Service) RevokeContact(ctx context.Context, contactID, reason string, conf keyring.OperatorConfirmation) (RevocationEffect, error) {
	if err := s.ensureOpen(); err != nil {
		return RevocationEffect{}, err
	}
	if s.keyring == nil {
		return RevocationEffect{}, fmt.Errorf("%w: managed keyring unavailable", ErrReviewOnlyMode)
	}
	recs, err := s.keyring.RevokeContact(contactID, reason, conf)
	if err != nil {
		return RevocationEffect{}, err
	}
	return s.applyRevocationSideEffects(ctx, contactID, recs)
}

func (s *Service) applyRevocationSideEffects(ctx context.Context, contactID string, recs []keyring.RevocationRecord) (RevocationEffect, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	nowSec := now.Unix()
	effect := RevocationEffect{
		ContactID: contactID,
		Records:   recs,
	}

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return effect, err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		UPDATE contacts
		SET approved = 0, status = ?, updated_at_sec = ?
		WHERE contact_id = ?
	`, ContactStatusNeedsRepin, nowSec, contactID); err != nil {
		return effect, err
	}

	invInbox, expCopies, blkOutbox, err := s.invalidateContactStateTx(ctx, tx, contactID, nowSec)
	if err != nil {
		return effect, err
	}
	effect.InvalidatedInbox = invInbox
	effect.ExpiredReviewCopies = expCopies
	effect.BlockedOutbox = blkOutbox

	meta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return effect, err
	}
	if err := tx.Commit(); err != nil {
		return effect, err
	}

	s.syncCheckpointBestEffort(meta, nowSec)
	if invInbox > 0 {
		s.metrics.incTrustBlocked(invInbox)
	}
	if blkOutbox > 0 {
		s.metrics.incOutboxKeyBlocked(blkOutbox)
	}
	s.logRedacted("contact_revoked", "key_revoked", nil)
	return effect, nil
}

func (s *Service) invalidateContactStateTx(ctx context.Context, tx *sql.Tx, contactID string, nowSec int64) (invInbox, expCopies, blkOutbox int64, err error) {
	// 1. Invalidate pending inbox items from this contact (or addressed to a revoked local recipient key).
	rows, err := tx.QueryContext(ctx, `
		SELECT envelope_id, envelope_digest, state, revision, expires_at_sec, effective_expires_at_sec
		FROM inbox_items
		WHERE (sender_id = ? OR recipient_id = ?)
		  AND state IN (?, ?, ?)
	`, contactID, contactID, policy.DecisionReceived, policy.DecisionOpenedReview, policy.DecisionDeferred)
	if err != nil {
		return 0, 0, 0, err
	}
	type pendingRow struct {
		envID, digest, state string
		rev, expSec, effExp  int64
	}
	var toInvalidate []pendingRow
	for rows.Next() {
		var r pendingRow
		if err := rows.Scan(&r.envID, &r.digest, &r.state, &r.rev, &r.expSec, &r.effExp); err != nil {
			_ = rows.Close()
			return 0, 0, 0, err
		}
		toInvalidate = append(toInvalidate, r)
	}
	_ = rows.Close()

	for _, item := range toInvalidate {
		decOut, fErr := policy.TryEvalDecisionTransition(policy.DecisionTransitionIn{
			CurrentState:          item.state,
			TargetState:           policy.DecisionInvalidated,
			ExpectedRevision:      item.rev,
			CurrentRevision:       item.rev,
			ActorIsHuman:          false,
			ServiceEnabled:        true,
			KeyRevokedOrUntrusted: true,
			NowSec:                nowSec,
			ExpiresAtSec:          item.effExp,
		})
		if fErr != nil || !decOut.Allowed {
			continue
		}
		res, err := tx.ExecContext(ctx, `
			UPDATE inbox_items
			SET state = ?, revision = ?, decided_at_sec = ?
			WHERE envelope_id = ? AND revision = ?
		`, decOut.NextState, decOut.NextRevision, nowSec, item.envID, item.rev)
		if err != nil {
			return invInbox, expCopies, blkOutbox, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			invInbox += n
			s.metrics.incDecision(policy.DecisionInvalidated)
			if decOut.ExpireLocalReviewCopy {
				dres, dErr := tx.ExecContext(ctx, `DELETE FROM local_review_copies WHERE envelope_id = ?`, item.envID)
				if dErr != nil {
					return invInbox, expCopies, blkOutbox, dErr
				}
				if dn, _ := dres.RowsAffected(); dn > 0 {
					expCopies += dn
				}
			}
			retainUntil := s.tombstoneRetainUntil(nowSec, item.expSec)
			if _, tErr := tx.ExecContext(ctx, `
				INSERT INTO tombstones (envelope_id, envelope_digest, terminal_state, closed_at_sec, expires_at_sec, retain_until_sec)
				VALUES (?, ?, ?, ?, ?, ?)
				ON CONFLICT(envelope_id) DO UPDATE SET terminal_state = excluded.terminal_state, closed_at_sec = excluded.closed_at_sec
			`, item.envID, item.digest, policy.DecisionInvalidated, nowSec, item.expSec, retainUntil); tErr != nil {
				return invInbox, expCopies, blkOutbox, tErr
			}
		}
	}

	// 2. Block all non-terminal outbox items for this contact.
	orows, err := tx.QueryContext(ctx, `
		SELECT outbox_id, state, revision, expires_at_sec
		FROM outbox_items
		WHERE contact_id = ?
		  AND state IN (?, ?, ?, ?)
	`, contactID, policy.OutboxQueued, policy.OutboxTransferring, policy.OutboxStagedDrop, policy.OutboxDeliveryUncertain)
	if err != nil {
		return invInbox, expCopies, blkOutbox, err
	}
	type obRow struct {
		id, state   string
		rev, expSec int64
	}
	var toBlock []obRow
	for orows.Next() {
		var r obRow
		if err := orows.Scan(&r.id, &r.state, &r.rev, &r.expSec); err != nil {
			_ = orows.Close()
			return invInbox, expCopies, blkOutbox, err
		}
		toBlock = append(toBlock, r)
	}
	_ = orows.Close()

	for _, ob := range toBlock {
		obOut, fErr := policy.TryEvalOutboxTransition(policy.OutboxTransitionIn{
			CurrentState:     ob.state,
			TargetState:      policy.OutboxFailedKeyBlocked,
			ExpectedRevision: ob.rev,
			CurrentRevision:  ob.rev,
			KeyBlocked:       true,
			NowSec:           nowSec,
			ExpiresAtSec:     ob.expSec,
		})
		if fErr != nil || !obOut.Allowed {
			continue
		}
		res, err := tx.ExecContext(ctx, `
			UPDATE outbox_items
			SET state = ?, revision = ?, updated_at_sec = ?, last_error_code = 'key_revoked'
			WHERE outbox_id = ? AND revision = ?
		`, obOut.NextState, obOut.NextRevision, nowSec, ob.id, ob.rev)
		if err != nil {
			return invInbox, expCopies, blkOutbox, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			blkOutbox += n
		}
	}

	return invInbox, expCopies, blkOutbox, nil
}

// RepinContactOutOfBand restores trust for a compromised contact using an
// out-of-band verified new identity generation and explicit operator confirmation.
func (s *Service) RepinContactOutOfBand(ctx context.Context, req keyring.RepinRequest) (keyring.GenerationRecord, error) {
	if err := s.ensureOpen(); err != nil {
		return keyring.GenerationRecord{}, err
	}
	if s.keyring == nil {
		return keyring.GenerationRecord{}, fmt.Errorf("%w: managed keyring unavailable", ErrReviewOnlyMode)
	}
	if req.RepinnedAt.IsZero() {
		req.RepinnedAt = s.now()
	}
	genRec, err := s.keyring.RepinOutOfBand(req)
	if err != nil {
		return keyring.GenerationRecord{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	nowSec := s.now().Unix()
	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return genRec, err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		UPDATE contacts
		SET posta_fingerprint = ?, active_key_gen = ?, approved = 1, status = ?, updated_at_sec = ?
		WHERE contact_id = ?
	`, genRec.Public.Fingerprint, int64(genRec.Generation), ContactStatusApproved, nowSec, req.NewPublic.ID); err != nil {
		return genRec, err
	}
	meta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return genRec, err
	}
	if err := tx.Commit(); err != nil {
		return genRec, err
	}
	s.syncCheckpointBestEffort(meta, nowSec)
	s.logRedacted("contact_repinned", "ok", nil)
	return genRec, nil
}

// RefreshContactTrust records an explicit trust freshness refresh in the
// managed keyring and clears stale trust flags on pending inbox items.
func (s *Service) RefreshContactTrust(ctx context.Context, contactID string, refresh keyring.TrustRefresh) (keyring.FreshnessStatus, error) {
	if err := s.ensureOpen(); err != nil {
		return keyring.FreshnessStatus{}, err
	}
	if s.keyring == nil {
		return keyring.FreshnessStatus{}, fmt.Errorf("%w: managed keyring unavailable", ErrReviewOnlyMode)
	}
	if refresh.RefreshedAt.IsZero() {
		refresh.RefreshedAt = s.now()
	}
	fs, err := s.keyring.RefreshTrust(contactID, refresh)
	if err != nil {
		return fs, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	nowSec := s.now().Unix()
	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return fs, err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
		UPDATE inbox_items
		SET needs_trust_refresh = 0
		WHERE sender_id = ? AND state IN (?, ?, ?)
	`, contactID, policy.DecisionReceived, policy.DecisionOpenedReview, policy.DecisionDeferred); err != nil {
		return fs, err
	}
	meta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return fs, err
	}
	if err := tx.Commit(); err != nil {
		return fs, err
	}
	s.syncCheckpointBestEffort(meta, nowSec)
	return fs, nil
}

// InspectContactTrust returns a combined contact book and managed keyring trust
// summary, surfacing "Needs trust refresh" or revocation without failing solely
// due to staleness.
func (s *Service) InspectContactTrust(ctx context.Context, contactID string) (ContactTrustSummary, error) {
	if err := s.ensureOpen(); err != nil {
		return ContactTrustSummary{}, err
	}
	rec, err := s.GetContact(ctx, contactID)
	if err != nil {
		return ContactTrustSummary{}, err
	}
	out := ContactTrustSummary{Contact: rec}
	if s.keyring == nil {
		out.NeedsTrustRefresh = true
		out.StatusLabel = "Needs trust refresh"
		return out, nil
	}
	ks, err := s.keyring.InspectContact(contactID, keyring.CheckOptions{
		Now:         s.now(),
		MaxTrustAge: time.Duration(s.pilot.MaxTrustAgeSec) * time.Second,
	})
	if err != nil {
		return out, err
	}
	out.KeyringStatus = ks
	out.NeedsTrustRefresh = ks.NeedsTrustRefresh
	out.RequiresRePin = ks.RequiresRePin
	out.StatusLabel = ks.StatusLabel
	if out.NeedsTrustRefresh && !out.RequiresRePin {
		out.StatusLabel = "Needs trust refresh"
	}
	return out, nil
}

// UpdateForumWatermark records a monotonically increasing verified Forum
// listing revision watermark for an operator-approved contact.
func (s *Service) UpdateForumWatermark(ctx context.Context, contactID, listingID string, revision int64, listingDigest string, expiresAt time.Time) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	if err := validateSafeID(contactID); err != nil {
		return fmt.Errorf("%w: contact_id: %v", ErrInvalidConfig, err)
	}
	if listingID == "" || revision < 1 {
		return fmt.Errorf("%w: listing_id and positive forum revision required", ErrInvalidConfig)
	}
	if err := validateCanonicalSHA256(listingDigest); err != nil {
		return fmt.Errorf("%w: listing_digest: %v", ErrInvalidConfig, err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	nowSec := s.now().Unix()

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	rec, err := getContactTx(ctx, tx, contactID)
	if err != nil {
		return err
	}
	if revision < rec.ForumRevision {
		return fmt.Errorf("%w: forum revision %d regresses below watermark %d", ErrConflict, revision, rec.ForumRevision)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE contacts
		SET forum_listing_id = ?, forum_revision = ?, forum_listing_digest = ?, forum_expires_at_sec = ?, updated_at_sec = ?
		WHERE contact_id = ?
	`, listingID, revision, listingDigest, unixOrZero(expiresAt), nowSec, contactID); err != nil {
		return err
	}
	meta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.syncCheckpointBestEffort(meta, nowSec)
	return nil
}

// ResolveReplyRoute maps an invitation's ReplyMailbox alias strictly against
// the operator's local contact book. Arbitrary destinations are always rejected.
func (s *Service) ResolveReplyRoute(ctx context.Context, contactID, replyAlias string) (ResolvedRoute, error) {
	if err := s.ensureOpen(); err != nil {
		return ResolvedRoute{}, err
	}
	rec, err := s.GetContact(ctx, contactID)
	if err != nil {
		return ResolvedRoute{}, err
	}
	if !rec.Approved || rec.Status != ContactStatusApproved {
		return ResolvedRoute{}, fmt.Errorf("%w: contact not approved for reply", ErrPolicyDenied)
	}
	if replyAlias != "" && rec.ReplyMailboxAlias != "" && replyAlias != rec.ReplyMailboxAlias {
		return ResolvedRoute{}, fmt.Errorf("%w: reply_mailbox alias does not match locally mapped alias", ErrPolicyDenied)
	}
	if len(rec.AllowedRoutes) == 0 {
		return ResolvedRoute{}, fmt.Errorf("%w: contact has no locally configured delivery route", ErrPolicyDenied)
	}
	routeID := rec.AllowedRoutes[0]
	for _, pref := range []string{RouteDirectSSH, RouteDropHost, RoutePortus, RouteOfflineFile} {
		if slices.Contains(rec.AllowedRoutes, pref) {
			routeID = pref
			break
		}
	}
	return ResolvedRoute{
		ContactID:         rec.ContactID,
		RouteID:           routeID,
		SSHHostAlias:      rec.SSHHostAlias,
		DropHostAlias:     rec.DropHostAlias,
		ReplyMailboxAlias: rec.ReplyMailboxAlias,
	}, nil
}

type contactScanner interface {
	Scan(dest ...any) error
}

func scanContact(row contactScanner) (ContactRecord, error) {
	var rec ContactRecord
	var activeGen int64
	var forumExpSec, createdSec, updatedSec int64
	var routesJSON string
	var approved int
	if err := row.Scan(
		&rec.ContactID, &rec.DisplayName, &rec.PostaFingerprint, &activeGen,
		&rec.ForumListingID, &rec.ForumRevision, &rec.ForumListingDigest, &forumExpSec,
		&routesJSON, &rec.SSHHostAlias, &rec.DropHostAlias, &rec.ReplyMailboxAlias,
		&rec.ComlinkIdentity, &rec.ComlinkPeerID, &rec.NexumPrincipal,
		&rec.PeerCardDigest, &rec.PeerCardFingerprint, &rec.ComputeIdentity,
		&approved, &rec.Status, &createdSec, &updatedSec,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ContactRecord{}, ErrNotFound
		}
		return ContactRecord{}, err
	}
	if activeGen > 0 {
		rec.ActiveKeyGen = uint64(activeGen)
	}
	rec.Approved = approved != 0
	rec.ForumExpiresAt = timeFromUnixOrZero(forumExpSec)
	rec.CreatedAt = timeFromUnixOrZero(createdSec)
	rec.UpdatedAt = timeFromUnixOrZero(updatedSec)
	if routesJSON != "" {
		_ = json.Unmarshal([]byte(routesJSON), &rec.AllowedRoutes)
	}
	return rec, nil
}

func getContactDB(ctx context.Context, db *sql.DB, contactID string) (ContactRecord, error) {
	row := db.QueryRowContext(ctx, `
		SELECT contact_id, display_name, posta_fingerprint, active_key_gen,
		       forum_listing_id, forum_revision, forum_listing_digest, forum_expires_at_sec,
		       allowed_routes_json, ssh_host_alias, drop_host_alias, reply_mailbox_alias,
		       comlink_identity, comlink_peer_id, nexum_principal,
		       peer_card_digest, peer_card_fingerprint, compute_identity,
		       approved, status, created_at_sec, updated_at_sec
		FROM contacts WHERE contact_id = ?
	`, contactID)
	return scanContact(row)
}

func getContactTx(ctx context.Context, tx *sql.Tx, contactID string) (ContactRecord, error) {
	row := tx.QueryRowContext(ctx, `
		SELECT contact_id, display_name, posta_fingerprint, active_key_gen,
		       forum_listing_id, forum_revision, forum_listing_digest, forum_expires_at_sec,
		       allowed_routes_json, ssh_host_alias, drop_host_alias, reply_mailbox_alias,
		       comlink_identity, comlink_peer_id, nexum_principal,
		       peer_card_digest, peer_card_fingerprint, compute_identity,
		       approved, status, created_at_sec, updated_at_sec
		FROM contacts WHERE contact_id = ?
	`, contactID)
	return scanContact(row)
}

func unixOrZero(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().Unix()
}

func timeFromUnixOrZero(sec int64) time.Time {
	if sec <= 0 {
		return time.Time{}
	}
	return time.Unix(sec, 0).UTC()
}

// KeyProvider supplies the local operator's private keys when unlocked.
type KeyProvider interface {
	ActivePrivateIdentity() (*libposta.PrivateIdentity, error)
	RecipientPrivateIdentity(recipientID, fingerprint string) (*libposta.PrivateIdentity, error)
	IsLocked() bool
}

// StaticKeyProvider is an in-memory, race-safe KeyProvider supporting active
// keys, retired recipient grace keys, and explicit lock/unlock toggles.
type StaticKeyProvider struct {
	mu      sync.RWMutex
	locked  bool
	active  *libposta.PrivateIdentity
	byKeyFP map[string]*libposta.PrivateIdentity
}

// NewStaticKeyProvider constructs a StaticKeyProvider with active and optional
// retired local recipient private identities.
func NewStaticKeyProvider(active *libposta.PrivateIdentity, retired ...*libposta.PrivateIdentity) *StaticKeyProvider {
	p := &StaticKeyProvider{
		active:  active,
		byKeyFP: make(map[string]*libposta.PrivateIdentity),
	}
	if active != nil {
		p.byKeyFP[active.Public.Fingerprint] = active
	}
	for _, r := range retired {
		if r != nil {
			p.byKeyFP[r.Public.Fingerprint] = r
		}
	}
	return p
}

// SetLocked locks or unlocks local private key access.
func (p *StaticKeyProvider) SetLocked(locked bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.locked = locked
}

// RotateActive replaces the active signing key while retaining previous keys
// locally for bounded recipient grace decryption.
func (p *StaticKeyProvider) RotateActive(next *libposta.PrivateIdentity) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.active != nil {
		p.byKeyFP[p.active.Public.Fingerprint] = p.active
	}
	p.active = next
	if next != nil {
		p.byKeyFP[next.Public.Fingerprint] = next
	}
}

// IsLocked reports whether local private keys are locked.
func (p *StaticKeyProvider) IsLocked() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.locked || p.active == nil
}

// ActivePrivateIdentity returns the active private identity or ErrKeyLocked.
func (p *StaticKeyProvider) ActivePrivateIdentity() (*libposta.PrivateIdentity, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.locked || p.active == nil {
		return nil, ErrKeyLocked
	}
	return p.active, nil
}

// RecipientPrivateIdentity returns the private identity matching recipientID
// and fingerprint, or ErrKeyLocked / ErrNotFound.
func (p *StaticKeyProvider) RecipientPrivateIdentity(recipientID, fingerprint string) (*libposta.PrivateIdentity, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.locked {
		return nil, ErrKeyLocked
	}
	if cand, ok := p.byKeyFP[fingerprint]; ok && cand != nil && cand.ID == recipientID {
		return cand, nil
	}
	if p.active != nil && p.active.ID == recipientID &&
		subtle.ConstantTimeCompare([]byte(p.active.Public.Fingerprint), []byte(fingerprint)) == 1 {
		return p.active, nil
	}
	return nil, ErrNotFound
}

func (s *Service) resolveReplyRouteTx(ctx context.Context, tx *sql.Tx, contactID, replyAlias string) (ResolvedRoute, error) {
	rec, err := getContactTx(ctx, tx, contactID)
	if err != nil {
		return ResolvedRoute{}, err
	}
	if !rec.Approved || rec.Status != ContactStatusApproved {
		return ResolvedRoute{}, fmt.Errorf("%w: contact not approved for reply", ErrPolicyDenied)
	}
	if replyAlias != "" && rec.ReplyMailboxAlias != "" && replyAlias != rec.ReplyMailboxAlias {
		return ResolvedRoute{}, fmt.Errorf("%w: reply_mailbox alias mismatch", ErrPolicyDenied)
	}
	if len(rec.AllowedRoutes) == 0 {
		return ResolvedRoute{}, fmt.Errorf("%w: no locally configured route for reply", ErrPolicyDenied)
	}
	return ResolvedRoute{
		ContactID:         rec.ContactID,
		RouteID:           rec.AllowedRoutes[0],
		SSHHostAlias:      rec.SSHHostAlias,
		DropHostAlias:     rec.DropHostAlias,
		ReplyMailboxAlias: rec.ReplyMailboxAlias,
	}, nil
}
