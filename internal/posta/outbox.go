package posta

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	libposta "github.com/WillBeebe/posta"
	"github.com/WillBeebe/posta/keyring"

	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

// EnqueueRequest specifies a structured Posta invitation to seal once,
// serialize once, and durably queue for outbound delivery.
type EnqueueRequest struct {
	ContactID           string
	RouteID             string
	Invitation          libposta.Invitation
	TTL                 time.Duration
	ExpiresAt           time.Time
	AdditionalDeadlines []time.Time
	IsReceiptOrRefusal  bool

	// Optional reply-eligibility metadata when sending a response.v1 reply.
	ParentEnvelopeID   string
	ParentExpiresAt    time.Time
	OriginalProfile    string
	ReplyPolicyEnabled bool
	OperatorApproved   bool
	IsAutoTriggered    bool

	// Optional idempotency and continuation correlation IDs.
	RequestID   string
	OperationID string
}

// OutboxItem represents a durably queued sealed outbound envelope.
// It contains zero plaintext summary, work_ref, or constraint payload fields.
type OutboxItem struct {
	OutboxID             string    `json:"outbox_id"`
	EnvelopeID           string    `json:"envelope_id"`
	EnvelopeDigest       string    `json:"envelope_digest"`
	FileSHA256           string    `json:"file_sha256"`
	ByteLength           int64     `json:"byte_length"`
	SpoolRelPath         string    `json:"spool_rel_path"`
	ContactID            string    `json:"contact_id"`
	RouteID              string    `json:"route_id"`
	SenderKeyGen         uint64    `json:"sender_key_gen"`
	RecipientKeyGen      uint64    `json:"recipient_key_gen"`
	RecipientFingerprint string    `json:"recipient_fingerprint"`
	Profile              string    `json:"profile"`
	IsReceiptOrRefusal   bool      `json:"is_receipt_or_refusal"`
	State                string    `json:"state"`
	Revision             int64     `json:"revision"`
	AttemptCount         int64     `json:"attempt_count"`
	NextRetryAt          time.Time `json:"next_retry_at"`
	CreatedAt            time.Time `json:"created_at"`
	ExpiresAt            time.Time `json:"expires_at"`
	UpdatedAt            time.Time `json:"updated_at"`
	LastErrorCode        string    `json:"last_error_code,omitempty"`
	ReceiptStage         string    `json:"receipt_stage,omitempty"`
	OperationID          string    `json:"operation_id,omitempty"`
	ParentEnvelopeID     string    `json:"parent_envelope_id,omitempty"`
}

// ListOutboxFilter narrows outbox queries.
type ListOutboxFilter struct {
	ContactID       string
	States          []string
	IncludeTerminal bool
	Limit           int
}

// EnqueueOutbox validates sender/recipient trust, profile, expiry, and quotas,
// seals and serializes the invitation ONCE, writes the exact bytes atomically
// to the private outbox spool, and commits the durable outbox row.
func (s *Service) EnqueueOutbox(ctx context.Context, req EnqueueRequest) (OutboxItem, error) {
	if err := s.ensureOpen(); err != nil {
		return OutboxItem{}, err
	}
	if !s.enabled {
		s.metrics.incDenied("feature_disabled")
		return OutboxItem{}, ErrServiceDisabled
	}
	if err := validateSafeID(req.ContactID); err != nil {
		return OutboxItem{}, fmt.Errorf("%w: contact_id: %v", ErrInvalidConfig, err)
	}
	if err := validateBoundedRequestID(req.RequestID); err != nil {
		return OutboxItem{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	nowSec := now.Unix()

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return OutboxItem{}, err
	}
	defer func() { _ = tx.Rollback() }()

	// Idempotent request replay check before sealing a duplicate envelope.
	if req.RequestID != "" {
		existing, eErr := getOutboxByRequestIDTx(ctx, tx, req.RequestID)
		if eErr == nil {
			if err := tx.Commit(); err != nil {
				return OutboxItem{}, err
			}
			return existing, nil
		}
		if !errors.Is(eErr, ErrNotFound) {
			return OutboxItem{}, eErr
		}
	}

	clockRollback, meta, err := checkAndRecordClockTx(ctx, tx, nowSec)
	if err != nil {
		return OutboxItem{}, err
	}
	if clockRollback {
		_ = tx.Commit()
		s.metrics.incDenied("clock_rollback")
		return OutboxItem{}, ErrClockRollback
	}
	if meta.ReviewOnlyMode || s.keyringRollbackErr != nil {
		s.metrics.incDenied("review_only_mode")
		return OutboxItem{}, ErrReviewOnlyMode
	}

	prepared, err := s.prepareSealedOutboxTx(ctx, tx, req, now)
	if err != nil {
		return OutboxItem{}, err
	}

	if err := s.writeOutboxSpoolAndInsertTx(ctx, tx, prepared, nowSec); err != nil {
		return OutboxItem{}, err
	}

	updatedMeta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return OutboxItem{}, err
	}
	if err := tx.Commit(); err != nil {
		return OutboxItem{}, fmt.Errorf("posta outbox: commit: %w", err)
	}

	if err := s.triggerCrash("outbox_after_db_before_checkpoint"); err != nil {
		return OutboxItem{}, err
	}
	s.syncCheckpointBestEffort(updatedMeta, nowSec)

	s.metrics.incOutboxEnqueued()
	s.logRedacted("outbox_enqueued", "ok", map[string]string{
		"state":   policy.OutboxQueued,
		"profile": prepared.item.Profile,
	})
	return prepared.item, nil
}

type preparedOutbox struct {
	item        OutboxItem
	sealedBytes []byte
	spoolTarget string
	requestID   string
}

func (s *Service) prepareSealedOutboxTx(ctx context.Context, tx *sql.Tx, req EnqueueRequest, now time.Time) (*preparedOutbox, error) {
	nowSec := now.Unix()

	if s.isKeyLocked() {
		s.metrics.incDenied("key_locked")
		return nil, ErrKeyLocked
	}
	senderPriv, err := s.getActivePrivateKey()
	if err != nil {
		if errors.Is(err, ErrKeyLocked) {
			s.metrics.incDenied("key_locked")
		}
		return nil, err
	}

	contact, err := getContactTx(ctx, tx, req.ContactID)
	if err != nil {
		return nil, err
	}
	if !contact.Approved || contact.Status != ContactStatusApproved {
		s.metrics.incDenied("contact_not_approved")
		return nil, fmt.Errorf("%w: contact not approved for outbound delivery", ErrTrustBlocked)
	}

	routeID := req.RouteID
	if routeID == "" {
		if len(contact.AllowedRoutes) > 0 {
			routeID = contact.AllowedRoutes[0]
		} else {
			routeID = RouteOfflineFile
		}
	}
	if len(contact.AllowedRoutes) > 0 && !containsString(contact.AllowedRoutes, routeID) {
		s.metrics.incDenied("route_not_allowed")
		return nil, fmt.Errorf("%w: route %q not enabled for contact", ErrPolicyDenied, routeID)
	}
	if _, ok := allowedRouteKinds[routeID]; !ok {
		return nil, fmt.Errorf("%w: unsupported route %q", ErrInvalidConfig, routeID)
	}

	// Active recipient key ONLY via managed keyring + Fari send key-trust rule.
	if s.keyring == nil {
		s.metrics.incDenied("keyring_rollback_detected")
		return nil, ErrReviewOnlyMode
	}
	recipSel, kErr := s.keyring.ActiveKey(req.ContactID, keyring.CheckOptions{
		Now:         now,
		MaxTrustAge: time.Duration(s.pilot.MaxTrustAgeSec) * time.Second,
		Operation:   keyring.OpSend,
	})
	if kErr != nil {
		reason := classifyKeyringError(kErr)
		s.metrics.incDenied(reason)
		return nil, mapKeyringError(kErr)
	}
	// Cross-check send key trust via Fari policy.
	if status, sErr := s.keyring.InspectContact(req.ContactID, keyring.CheckOptions{
		Now:         now,
		MaxTrustAge: time.Duration(s.pilot.MaxTrustAgeSec) * time.Second,
	}); sErr == nil {
		cp, _ := s.keyring.Checkpoint()
		var cpGen int64
		if ccp, ok := cp.Contacts[req.ContactID]; ok {
			cpGen = int64(ccp.HighestGeneration)
		}
		for idx, g := range status.Generations {
			if g.Generation == recipSel.Generation {
				ktOut, fErr := policy.TryEvalKeyTrust(s.buildKeyTrustInput(policy.KeyOpSend, "recipient", status, idx, cpGen, false, true, now))
				if fErr != nil {
					return nil, fErr
				}
				if !ktOut.Allowed {
					s.metrics.incDenied(ktOut.Reason)
					return nil, mapAdmissionDenyError(ktOut.Reason)
				}
				break
			}
		}
	}

	// Validate local sender key generation if tracked in keyring.
	var senderKeyGen uint64
	if s.localIdentityID != "" {
		if selfSel, selfErr := s.keyring.ActiveKey(s.localIdentityID, keyring.CheckOptions{
			Now:         now,
			MaxTrustAge: time.Duration(s.pilot.MaxTrustAgeSec) * time.Second,
			Operation:   keyring.OpSend,
		}); selfErr == nil {
			senderKeyGen = selfSel.Generation
		} else if !errors.Is(selfErr, keyring.ErrPinNotFound) {
			reason := classifyKeyringError(selfErr)
			s.metrics.incDenied(reason)
			return nil, mapKeyringError(selfErr)
		}
	}

	inv := req.Invitation
	if inv.Schema == "" {
		inv.Schema = libposta.InvitationSchema
	}
	if inv.InvitationID == "" {
		inv.InvitationID, err = libposta.NewInvitationID()
		if err != nil {
			return nil, err
		}
	}
	if err := inv.Validate(); err != nil {
		s.metrics.incDenied("invalid_schema")
		return nil, err
	}

	// Validate profile via Posta contract & Fari profile route policy.
	profileName := ""
	if inv.Constraints != nil {
		profileName = inv.Constraints["profile"]
	}
	canonicalProfile := "legacy"
	if profileName != "" {
		decoded, pErr := libposta.DecodeProfile(inv)
		if pErr != nil {
			s.metrics.incDenied("unknown_profile_or_version")
			return nil, pErr
		}
		routeOut, rErr := evaluateProfileRoute(inv, decoded, false, req.IsAutoTriggered)
		if rErr != nil {
			return nil, rErr
		}
		if !routeOut.Routable {
			s.metrics.incDenied(routeOut.Reason)
			return nil, fmt.Errorf("%w: %s", ErrPolicyDenied, routeOut.Reason)
		}
		canonicalProfile = decoded.Profile

		if decoded.Profile == libposta.ProfileResponse {
			if decoded.Response != nil && decoded.Response.Decision == "decline" {
				req.IsReceiptOrRefusal = true
			}
			// Enforce reply eligibility and never extending parent expiry.
			if !req.ParentExpiresAt.IsZero() {
				reqExp := req.ExpiresAt
				if reqExp.IsZero() && req.TTL > 0 {
					reqExp = now.Add(req.TTL)
				}
				repOut, repErr := policy.TryEvalReplyEligibility(policy.ReplyEligibilityIn{
					OriginalProfile:         req.OriginalProfile,
					AddressedRecipientId:    s.localIdentityID,
					ResponderId:             senderPriv.ID,
					ReplyRouteMappedLocally: true,
					ReplyPolicyEnabled:      req.ReplyPolicyEnabled,
					OperatorApproved:        req.OperatorApproved,
					SenderKeyActive:         true,
					NowSec:                  nowSec,
					ParentExpiresAtSec:      req.ParentExpiresAt.UTC().Unix(),
					ReplyExpiresAtSec:       unixOrZero(reqExp),
					IsAutoTriggered:         req.IsAutoTriggered,
				})
				if repErr != nil {
					return nil, repErr
				}
				if !repOut.Eligible {
					s.metrics.incDenied(repOut.Reason)
					return nil, fmt.Errorf("%w: %s", ErrPolicyDenied, repOut.Reason)
				}
			}
		}
	}

	// Enforce pilot TTL defaults (24h default, 7d max) and compute effective expiry.
	defaultTTL := time.Duration(s.pilot.DefaultTtlSec) * time.Second
	if defaultTTL <= 0 {
		defaultTTL = policy.DefaultTTL
	}
	maxTTL := time.Duration(s.pilot.MaxTtlSec) * time.Second
	if maxTTL <= 0 {
		maxTTL = policy.MaxTTL
	}

	expiresAt := req.ExpiresAt.UTC()
	if expiresAt.IsZero() {
		ttl := req.TTL
		if ttl <= 0 {
			ttl = defaultTTL
		}
		expiresAt = now.Add(ttl)
	}
	if !expiresAt.After(now) {
		s.metrics.incDenied("invalid_ttl")
		return nil, fmt.Errorf("%w: expiry must be in the future", libposta.ErrExpired)
	}
	if expiresAt.Sub(now) > maxTTL {
		s.metrics.incDenied("ttl_exceeds_max")
		return nil, fmt.Errorf("%w: TTL exceeds maximum %s", ErrPolicyDenied, maxTTL)
	}
	if !req.ParentExpiresAt.IsZero() && expiresAt.After(req.ParentExpiresAt.UTC()) {
		s.metrics.incDenied("reply_extends_expiry")
		return nil, fmt.Errorf("%w: reply expiry cannot exceed parent expiry", ErrPolicyDenied)
	}

	effExp, expErr := libposta.EffectiveExpiry(expiresAt, inv, req.AdditionalDeadlines...)
	if expErr != nil {
		return nil, expErr
	}
	if !req.ParentExpiresAt.IsZero() && req.ParentExpiresAt.UTC().Before(effExp) {
		effExp = req.ParentExpiresAt.UTC()
	}
	fariExp, fErr := policy.TryEvalEffectiveExpiry(
		expiresAt.Unix(),
		effExp.Unix(),
		0,
		0,
		unixOrZero(req.ParentExpiresAt),
	)
	if fErr != nil {
		return nil, fErr
	}
	if !fariExp.Valid {
		s.metrics.incDenied("invalid_ttl")
		return nil, fmt.Errorf("%w: %s", ErrPolicyDenied, fariExp.Reason)
	}
	finalExp := time.Unix(fariExp.EffectiveExpiresAtSec, 0).UTC()
	if !finalExp.After(now) {
		s.metrics.incDenied("expired")
		return nil, libposta.ErrExpired
	}

	// Enforce outbox per-contact and global quotas (with reserved headroom for receipts/refusals).
	var contactQueued, globalQueued int64
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM outbox_items
		WHERE contact_id = ? AND state IN (?, ?, ?, ?)
	`, req.ContactID, policy.OutboxQueued, policy.OutboxTransferring, policy.OutboxStagedDrop, policy.OutboxDeliveryUncertain).Scan(&contactQueued); err != nil {
		return nil, err
	}
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM outbox_items
		WHERE state IN (?, ?, ?, ?)
	`, policy.OutboxQueued, policy.OutboxTransferring, policy.OutboxStagedDrop, policy.OutboxDeliveryUncertain).Scan(&globalQueued); err != nil {
		return nil, err
	}

	qOut, qErr := policy.TryEvalQuota(policy.QuotaIn{
		IsReceiptOrRefusal: req.IsReceiptOrRefusal,
		ContactQueued:      contactQueued,
		ContactCap:         s.pilot.ContactCap,
		ContactReserved:    s.pilot.ContactReserved,
		GlobalQueued:       globalQueued,
		GlobalCap:          s.pilot.GlobalCap,
		GlobalReserved:     s.pilot.GlobalReserved,
	})
	if qErr != nil {
		return nil, qErr
	}
	if !qOut.Allowed {
		s.metrics.incDenied(qOut.Reason)
		return nil, fmt.Errorf("%w: %s", ErrQuotaExceeded, qOut.Reason)
	}

	// Seal ONCE and serialize ONCE.
	env, err := libposta.Seal(senderPriv, recipSel.Public, inv, libposta.SealOptions{
		Now:       now,
		ExpiresAt: finalExp,
	})
	if err != nil {
		return nil, err
	}
	sealedBytes, err := libposta.MarshalEnvelope(env)
	if err != nil {
		return nil, err
	}
	if int64(len(sealedBytes)) > s.pilot.MaxEnvelopeBytes {
		s.metrics.incDenied("envelope_too_large")
		return nil, fmt.Errorf("%w: sealed envelope (%d bytes) exceeds %d byte cap", libposta.ErrInvalidEnvelope, len(sealedBytes), s.pilot.MaxEnvelopeBytes)
	}
	envDigest, err := env.Digest()
	if err != nil {
		return nil, err
	}
	fileSHA := libposta.BytesSHA256(sealedBytes)

	outboxID, err := randomHexID("obx-", 12)
	if err != nil {
		return nil, err
	}
	spoolRel := filepath.Join(outboxDirName, outboxID+envelopeFileSuffix)
	spoolTarget := filepath.Join(s.spoolDir, spoolRel)

	item := OutboxItem{
		OutboxID:             outboxID,
		EnvelopeID:           env.EnvelopeID,
		EnvelopeDigest:       envDigest,
		FileSHA256:           fileSHA,
		ByteLength:           int64(len(sealedBytes)),
		SpoolRelPath:         spoolRel,
		ContactID:            req.ContactID,
		RouteID:              routeID,
		SenderKeyGen:         senderKeyGen,
		RecipientKeyGen:      recipSel.Generation,
		RecipientFingerprint: recipSel.Fingerprint,
		Profile:              canonicalProfile,
		IsReceiptOrRefusal:   req.IsReceiptOrRefusal,
		State:                policy.OutboxQueued,
		Revision:             0,
		AttemptCount:         0,
		NextRetryAt:          now,
		CreatedAt:            now,
		ExpiresAt:            finalExp,
		UpdatedAt:            now,
		OperationID:          req.OperationID,
		ParentEnvelopeID:     req.ParentEnvelopeID,
	}
	return &preparedOutbox{
		item:        item,
		sealedBytes: sealedBytes,
		spoolTarget: spoolTarget,
		requestID:   req.RequestID,
	}, nil
}

func (s *Service) writeOutboxSpoolAndInsertTx(ctx context.Context, tx *sql.Tx, p *preparedOutbox, nowSec int64) error {
	// Durably write exact sealed bytes to outbox spool BEFORE DB commit.
	if err := writeFileAtomic(p.spoolTarget, p.sealedBytes, 0o600, false); err != nil {
		return fmt.Errorf("posta outbox: write sealed spool file: %w", err)
	}
	if err := s.triggerCrash("outbox_after_spool_before_db"); err != nil {
		return err
	}
	return insertOutboxRowTx(ctx, tx, p, nowSec)
}

func insertOutboxRowTx(ctx context.Context, tx *sql.Tx, p *preparedOutbox, nowSec int64) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO outbox_items (
			outbox_id, envelope_id, envelope_digest, file_sha256, byte_length,
			spool_rel_path, contact_id, route_id, sender_key_gen, recipient_key_gen,
			recipient_fingerprint, profile, is_receipt_or_refusal,
			state, revision, attempt_count, next_retry_sec,
			created_at_sec, expires_at_sec, updated_at_sec,
			request_id, operation_id, parent_envelope_id
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, ?, ?, ?, ?, ?, ?)
	`,
		p.item.OutboxID, p.item.EnvelopeID, p.item.EnvelopeDigest, p.item.FileSHA256, p.item.ByteLength,
		p.item.SpoolRelPath, p.item.ContactID, p.item.RouteID, int64(p.item.SenderKeyGen), int64(p.item.RecipientKeyGen),
		p.item.RecipientFingerprint, p.item.Profile, boolToInt(p.item.IsReceiptOrRefusal),
		p.item.State, p.item.NextRetryAt.Unix(),
		p.item.CreatedAt.Unix(), p.item.ExpiresAt.Unix(), nowSec,
		p.requestID, p.item.OperationID, p.item.ParentEnvelopeID,
	)
	if err != nil {
		return fmt.Errorf("posta outbox: insert row: %w", err)
	}
	return nil
}

// GetOutboxItem returns durable metadata for outboxID.
func (s *Service) GetOutboxItem(ctx context.Context, outboxID string) (OutboxItem, error) {
	if err := s.ensureOpen(); err != nil {
		return OutboxItem{}, err
	}
	return getOutboxByIDDB(ctx, s.db, outboxID)
}

// ListOutbox returns outbox items matching filter ordered by creation time.
func (s *Service) ListOutbox(ctx context.Context, filter ListOutboxFilter) ([]OutboxItem, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	query := `
		SELECT outbox_id, envelope_id, envelope_digest, file_sha256, byte_length,
		       spool_rel_path, contact_id, route_id, sender_key_gen, recipient_key_gen,
		       recipient_fingerprint, profile, is_receipt_or_refusal,
		       state, revision, attempt_count, next_retry_sec,
		       created_at_sec, expires_at_sec, updated_at_sec,
		       last_error_code, receipt_stage, operation_id, parent_envelope_id
		FROM outbox_items WHERE 1=1
	`
	var args []any
	if filter.ContactID != "" {
		query += " AND contact_id = ?"
		args = append(args, filter.ContactID)
	}
	if len(filter.States) > 0 {
		placeholders := strings.Repeat("?,", len(filter.States))
		placeholders = placeholders[:len(placeholders)-1]
		query += " AND state IN (" + placeholders + ")"
		for _, st := range filter.States {
			args = append(args, st)
		}
	} else if !filter.IncludeTerminal {
		query += " AND state IN (?, ?, ?, ?)"
		args = append(args, policy.OutboxQueued, policy.OutboxTransferring, policy.OutboxStagedDrop, policy.OutboxDeliveryUncertain)
	}
	query += " ORDER BY created_at_sec ASC, outbox_id ASC"
	if filter.Limit > 0 {
		query += " LIMIT ?"
		args = append(args, filter.Limit)
	}

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []OutboxItem
	for rows.Next() {
		item, err := scanOutboxItem(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// ListDueOutbox returns queued outbox items whose next_retry_sec <= now and
// expires_at_sec > now, fairly interleaved across contacts up to limit.
func (s *Service) ListDueOutbox(ctx context.Context, limit int) ([]OutboxItem, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	if !s.enabled {
		return nil, ErrServiceDisabled
	}
	if limit <= 0 {
		limit = int(s.pilot.ScanBatchLimit)
		if limit <= 0 {
			limit = int(policy.DefaultScanBatchLimit)
		}
	}
	nowSec := s.now().Unix()
	rows, err := s.db.QueryContext(ctx, `
		SELECT outbox_id, envelope_id, envelope_digest, file_sha256, byte_length,
		       spool_rel_path, contact_id, route_id, sender_key_gen, recipient_key_gen,
		       recipient_fingerprint, profile, is_receipt_or_refusal,
		       state, revision, attempt_count, next_retry_sec,
		       created_at_sec, expires_at_sec, updated_at_sec,
		       last_error_code, receipt_stage, operation_id, parent_envelope_id
		FROM outbox_items
		WHERE state = ? AND next_retry_sec <= ? AND expires_at_sec > ?
		ORDER BY next_retry_sec ASC, created_at_sec ASC, outbox_id ASC
	`, policy.OutboxQueued, nowSec, nowSec)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	byContact := make(map[string][]OutboxItem)
	var contactOrder []string
	for rows.Next() {
		item, err := scanOutboxItem(rows)
		if err != nil {
			return nil, err
		}
		if _, exists := byContact[item.ContactID]; !exists {
			contactOrder = append(contactOrder, item.ContactID)
		}
		byContact[item.ContactID] = append(byContact[item.ContactID], item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Fair per-contact round-robin selection so one busy peer never starves others.
	out := make([]OutboxItem, 0, limit)
	for len(out) < limit {
		progressed := false
		for _, cid := range contactOrder {
			list := byContact[cid]
			if len(list) == 0 {
				continue
			}
			out = append(out, list[0])
			byContact[cid] = list[1:]
			progressed = true
			if len(out) >= limit {
				break
			}
		}
		if !progressed {
			break
		}
	}
	return out, nil
}

// ReadOutboxSealedBytes reads the immutable serialized sealed envelope bytes
// for outboxID and verifies its exact FileSHA256 before returning.
func (s *Service) ReadOutboxSealedBytes(ctx context.Context, outboxID string) ([]byte, OutboxItem, error) {
	item, err := s.GetOutboxItem(ctx, outboxID)
	if err != nil {
		return nil, OutboxItem{}, err
	}
	raw, err := s.readVerifiedOutboxBytes(item)
	if err != nil {
		return nil, item, err
	}
	return raw, item, nil
}

func (s *Service) readVerifiedOutboxBytes(item OutboxItem) ([]byte, error) {
	fullPath := filepath.Join(s.spoolDir, item.SpoolRelPath)
	raw, err := readBoundedRegularFile(fullPath, s.pilot.MaxEnvelopeBytes)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptSpoolFile, err)
	}
	if int64(len(raw)) != item.ByteLength {
		return nil, fmt.Errorf("%w: outbox byte length mismatch", ErrCorruptSpoolFile)
	}
	if subtle.ConstantTimeCompare([]byte(libposta.BytesSHA256(raw)), []byte(item.FileSHA256)) != 1 {
		return nil, fmt.Errorf("%w: outbox file_sha256 mismatch", ErrCorruptSpoolFile)
	}
	return raw, nil
}

// CreateTransferDescriptor signs a posta.TransferDescriptor binding the exact
// serialized outbox bytes, FileSHA256, size, and canonical EnvelopeDigest.
func (s *Service) CreateTransferDescriptor(ctx context.Context, outboxID string, expiresAt time.Time) (*libposta.TransferDescriptor, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	if !s.enabled {
		return nil, ErrServiceDisabled
	}
	senderPriv, err := s.getActivePrivateKey()
	if err != nil {
		return nil, err
	}
	raw, item, err := s.ReadOutboxSealedBytes(ctx, outboxID)
	if err != nil {
		return nil, err
	}
	env, err := libposta.UnmarshalEnvelopeBounded(raw, int(s.pilot.MaxEnvelopeBytes))
	if err != nil {
		return nil, err
	}
	if !expiresAt.IsZero() && expiresAt.After(item.ExpiresAt) {
		expiresAt = item.ExpiresAt
	}
	return libposta.NewTransferDescriptor(senderPriv, env, raw, libposta.TransferDescriptorOptions{
		Now:       s.now(),
		ExpiresAt: expiresAt,
	})
}

// BeginOutboxTransfer transitions a queued outbox item to transferring via CAS
// and returns the exact sealed bytes to transmit (identical across retries).
func (s *Service) BeginOutboxTransfer(ctx context.Context, outboxID string, expectedRev int64) (OutboxItem, []byte, error) {
	if err := s.ensureOpen(); err != nil {
		return OutboxItem{}, nil, err
	}
	if !s.enabled {
		return OutboxItem{}, nil, ErrServiceDisabled
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	nowSec := now.Unix()

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return OutboxItem{}, nil, err
	}
	defer func() { _ = tx.Rollback() }()

	clockRollback, meta, err := checkAndRecordClockTx(ctx, tx, nowSec)
	if err != nil {
		return OutboxItem{}, nil, err
	}
	if clockRollback {
		_ = tx.Commit()
		return OutboxItem{}, nil, ErrClockRollback
	}
	if meta.ReviewOnlyMode || s.keyringRollbackErr != nil {
		return OutboxItem{}, nil, ErrReviewOnlyMode
	}

	item, err := getOutboxByIDTx(ctx, tx, outboxID)
	if err != nil {
		return OutboxItem{}, nil, err
	}
	keyBlocked := s.isOutboxKeyBlocked(item, now)

	obOut, fErr := policy.TryEvalOutboxTransition(policy.OutboxTransitionIn{
		CurrentState:     item.State,
		TargetState:      policy.OutboxTransferring,
		ExpectedRevision: expectedRev,
		CurrentRevision:  item.Revision,
		KeyBlocked:       keyBlocked,
		NowSec:           nowSec,
		ExpiresAtSec:     item.ExpiresAt.Unix(),
	})
	if fErr != nil {
		return OutboxItem{}, nil, fErr
	}
	if !obOut.Allowed {
		return OutboxItem{}, nil, mapOutboxDenyError(obOut.Reason)
	}

	raw, err := s.readVerifiedOutboxBytes(item)
	if err != nil {
		return OutboxItem{}, nil, err
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE outbox_items
		SET state = ?, revision = ?, updated_at_sec = ?
		WHERE outbox_id = ? AND revision = ?
	`, obOut.NextState, obOut.NextRevision, nowSec, outboxID, item.Revision); err != nil {
		return OutboxItem{}, nil, err
	}

	item.State = obOut.NextState
	item.Revision = obOut.NextRevision
	item.UpdatedAt = now

	updatedMeta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return OutboxItem{}, nil, err
	}
	if err := tx.Commit(); err != nil {
		return OutboxItem{}, nil, err
	}
	s.syncCheckpointBestEffort(updatedMeta, nowSec)

	if err := s.triggerCrash("outbox_after_transferring_before_send"); err != nil {
		return OutboxItem{}, nil, err
	}
	return item, raw, nil
}

// RecordOutboxStaged records that an outbox item was staged at an approved drop
// host, distinctly from final deposit at the recipient.
func (s *Service) RecordOutboxStaged(ctx context.Context, outboxID string, expectedRev int64, receipt *libposta.DepositReceipt, dropSignerPub *libposta.PublicIdentity) (OutboxItem, error) {
	return s.completeOutboxDelivery(ctx, outboxID, expectedRev, policy.OutboxStagedDrop, receipt, dropSignerPub)
}

// RecordOutboxDeposited verifies the recipient's signed DepositReceipt (when
// supplied) against the pinned contact key and envelope digest and marks the
// outbox item as deposited.
func (s *Service) RecordOutboxDeposited(ctx context.Context, outboxID string, expectedRev int64, receipt *libposta.DepositReceipt) (OutboxItem, error) {
	return s.completeOutboxDelivery(ctx, outboxID, expectedRev, policy.OutboxDeposited, receipt, nil)
}

func (s *Service) completeOutboxDelivery(ctx context.Context, outboxID string, expectedRev int64, targetState string, receipt *libposta.DepositReceipt, dropSignerPub *libposta.PublicIdentity) (OutboxItem, error) {
	if err := s.ensureOpen(); err != nil {
		return OutboxItem{}, err
	}
	if !s.enabled {
		return OutboxItem{}, ErrServiceDisabled
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	nowSec := now.Unix()

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return OutboxItem{}, err
	}
	defer func() { _ = tx.Rollback() }()

	item, err := getOutboxByIDTx(ctx, tx, outboxID)
	if err != nil {
		return OutboxItem{}, err
	}

	var receiptJSON, receiptStage string
	if receipt != nil {
		if err := s.verifyOutboxReceipt(item, receipt, targetState, dropSignerPub, now); err != nil {
			return OutboxItem{}, err
		}
		b, mErr := libposta.MarshalDepositReceipt(receipt)
		if mErr != nil {
			return OutboxItem{}, mErr
		}
		receiptJSON = string(b)
		receiptStage = receipt.Stage
	}

	obOut, fErr := policy.TryEvalOutboxTransition(policy.OutboxTransitionIn{
		CurrentState:     item.State,
		TargetState:      targetState,
		ExpectedRevision: expectedRev,
		CurrentRevision:  item.Revision,
		KeyBlocked:       s.isOutboxKeyBlocked(item, now),
		NowSec:           nowSec,
		ExpiresAtSec:     item.ExpiresAt.Unix(),
	})
	if fErr != nil {
		return OutboxItem{}, fErr
	}
	if !obOut.Allowed {
		return OutboxItem{}, mapOutboxDenyError(obOut.Reason)
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE outbox_items
		SET state = ?, revision = ?, updated_at_sec = ?, last_error_code = '',
		    receipt_stage = ?, receipt_json = ?
		WHERE outbox_id = ? AND revision = ?
	`, obOut.NextState, obOut.NextRevision, nowSec, receiptStage, receiptJSON, outboxID, item.Revision); err != nil {
		return OutboxItem{}, err
	}

	item.State = obOut.NextState
	item.Revision = obOut.NextRevision
	item.UpdatedAt = now
	item.LastErrorCode = ""
	item.ReceiptStage = receiptStage

	meta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return OutboxItem{}, err
	}
	if err := tx.Commit(); err != nil {
		return OutboxItem{}, err
	}
	s.syncCheckpointBestEffort(meta, nowSec)

	if targetState == policy.OutboxDeposited {
		s.metrics.incOutboxDeposited()
	} else {
		s.metrics.incOutboxStaged()
	}
	s.logRedacted("outbox_delivered", "ok", map[string]string{"state": targetState, "stage": receiptStage})
	return item, nil
}

func (s *Service) verifyOutboxReceipt(item OutboxItem, receipt *libposta.DepositReceipt, targetState string, dropSignerPub *libposta.PublicIdentity, now time.Time) error {
	wantStage := libposta.DepositStageDepositedRecipient
	if targetState == policy.OutboxStagedDrop {
		wantStage = libposta.DepositStageStagedDropHost
	}
	if receipt.Stage != wantStage {
		return fmt.Errorf("%w: receipt stage %q does not match %q", libposta.ErrInvalidReceipt, receipt.Stage, wantStage)
	}
	if receipt.EnvelopeID != item.EnvelopeID ||
		subtle.ConstantTimeCompare([]byte(receipt.EnvelopeDigest), []byte(item.EnvelopeDigest)) != 1 {
		return fmt.Errorf("%w: receipt does not match outbox envelope", libposta.ErrInvalidReceipt)
	}

	expectedSender := s.localIdentityPub
	if priv, err := s.getActivePrivateKey(); err == nil && priv != nil {
		expectedSender = priv.Public
	}

	var expectedRecipient libposta.PublicIdentity
	foundRecip := false
	if s.keyring != nil {
		if status, err := s.keyring.InspectContact(item.ContactID, keyring.CheckOptions{Now: now}); err == nil {
			for _, g := range status.Generations {
				if subtle.ConstantTimeCompare([]byte(g.Public.Fingerprint), []byte(item.RecipientFingerprint)) == 1 {
					expectedRecipient = g.Public
					foundRecip = true
					break
				}
			}
		}
	}
	if !foundRecip {
		return fmt.Errorf("%w: pinned recipient key not found for receipt verification", ErrTrustBlocked)
	}

	signerPub := expectedRecipient
	if targetState == policy.OutboxStagedDrop {
		if dropSignerPub == nil {
			return fmt.Errorf("%w: drop-host public identity required to verify staged receipt", libposta.ErrInvalidReceipt)
		}
		signerPub = *dropSignerPub
	}

	skew := time.Duration(s.pilot.MaxClockSkewSec) * time.Second
	if skew <= 0 {
		skew = policy.DefaultClockSkew
	}
	return libposta.VerifyDepositReceipt(receipt, signerPub, expectedSender, expectedRecipient, libposta.OpenOptions{
		Now:          now,
		MaxClockSkew: skew,
	})
}

// RecordOutboxUncertain marks a transferring/staged outbox item as
// delivery_uncertain after a lost acknowledgment so it is reconciled rather
// than blindly retried.
func (s *Service) RecordOutboxUncertain(ctx context.Context, outboxID string, expectedRev int64, errCode string) (OutboxItem, error) {
	if err := s.ensureOpen(); err != nil {
		return OutboxItem{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	nowSec := now.Unix()

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return OutboxItem{}, err
	}
	defer func() { _ = tx.Rollback() }()

	item, err := getOutboxByIDTx(ctx, tx, outboxID)
	if err != nil {
		return OutboxItem{}, err
	}

	obOut, fErr := policy.TryEvalOutboxTransition(policy.OutboxTransitionIn{
		CurrentState:     item.State,
		TargetState:      policy.OutboxDeliveryUncertain,
		ExpectedRevision: expectedRev,
		CurrentRevision:  item.Revision,
		KeyBlocked:       s.isOutboxKeyBlocked(item, now),
		NowSec:           nowSec,
		ExpiresAtSec:     item.ExpiresAt.Unix(),
	})
	if fErr != nil {
		return OutboxItem{}, fErr
	}
	if !obOut.Allowed {
		return OutboxItem{}, mapOutboxDenyError(obOut.Reason)
	}

	safeCode := sanitizeMetricReason(errCode)
	if _, err := tx.ExecContext(ctx, `
		UPDATE outbox_items
		SET state = ?, revision = ?, updated_at_sec = ?, last_error_code = ?
		WHERE outbox_id = ? AND revision = ?
	`, obOut.NextState, obOut.NextRevision, nowSec, safeCode, outboxID, item.Revision); err != nil {
		return OutboxItem{}, err
	}

	item.State = obOut.NextState
	item.Revision = obOut.NextRevision
	item.UpdatedAt = now
	item.LastErrorCode = safeCode

	meta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return OutboxItem{}, err
	}
	if err := tx.Commit(); err != nil {
		return OutboxItem{}, err
	}
	s.syncCheckpointBestEffort(meta, nowSec)
	s.metrics.incOutboxUncertain()
	return item, nil
}

// RecordOutboxAttemptFailed evaluates Fari retry backoff (1m..1h with jitter,
// stopping at expiry) and transitions a transferring item back to queued,
// expired, or failed_key_blocked.
func (s *Service) RecordOutboxAttemptFailed(ctx context.Context, outboxID string, expectedRev int64, jitterBps int64, errCode string) (OutboxItem, policy.RetryBackoffOut, error) {
	if err := s.ensureOpen(); err != nil {
		return OutboxItem{}, policy.RetryBackoffOut{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	nowSec := now.Unix()

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return OutboxItem{}, policy.RetryBackoffOut{}, err
	}
	defer func() { _ = tx.Rollback() }()

	clockRollback, _, err := checkAndRecordClockTx(ctx, tx, nowSec)
	if err != nil {
		return OutboxItem{}, policy.RetryBackoffOut{}, err
	}
	item, err := getOutboxByIDTx(ctx, tx, outboxID)
	if err != nil {
		return OutboxItem{}, policy.RetryBackoffOut{}, err
	}
	keyBlocked := s.isOutboxKeyBlocked(item, now)

	nextAttempt := item.AttemptCount + 1
	boOut, bErr := policy.TryEvalRetryBackoff(policy.RetryBackoffIn{
		Attempt:                nextAttempt,
		NowSec:                 nowSec,
		ExpiresAtSec:           item.ExpiresAt.Unix(),
		MinBackoffSec:          s.pilot.MinRetryBackoffSec,
		MaxBackoffSec:          s.pilot.MaxRetryBackoffSec,
		JitterBps:              jitterBps,
		DeliveryUncertain:      item.State == policy.OutboxDeliveryUncertain,
		KeyRevokedOrNeedsRepin: keyBlocked,
		ClockRollbackDetected:  clockRollback,
		RouteDisabled:          false,
	})
	if bErr != nil {
		return OutboxItem{}, policy.RetryBackoffOut{}, bErr
	}

	targetState := policy.OutboxQueued
	nextRetrySec := boOut.NextRetrySec
	switch boOut.Action {
	case "retry":
		targetState = policy.OutboxQueued
	case "expire":
		targetState = policy.OutboxExpired
		nextRetrySec = item.ExpiresAt.Unix()
	case "stop":
		if keyBlocked {
			targetState = policy.OutboxFailedKeyBlocked
		} else {
			targetState = policy.OutboxCancelled
		}
	case "reconcile":
		targetState = policy.OutboxDeliveryUncertain
	case "pause":
		targetState = policy.OutboxQueued
		nextRetrySec = nowSec + s.pilot.MinRetryBackoffSec
	}

	// If next retry would pass expiry before now >= expires_at, Fari backoff says
	// "expire" while OutboxTransition requires now >= expires_at for expired; in
	// that case keep queued with next_retry_sec = expires_at so watcher expires it
	// cleanly at deadline without issuing another attempt.
	if targetState == policy.OutboxExpired && nowSec < item.ExpiresAt.Unix() {
		targetState = policy.OutboxQueued
		nextRetrySec = item.ExpiresAt.Unix()
	}

	obOut, fErr := policy.TryEvalOutboxTransition(policy.OutboxTransitionIn{
		CurrentState:     item.State,
		TargetState:      targetState,
		ExpectedRevision: expectedRev,
		CurrentRevision:  item.Revision,
		KeyBlocked:       keyBlocked,
		NowSec:           nowSec,
		ExpiresAtSec:     item.ExpiresAt.Unix(),
	})
	if fErr != nil {
		return OutboxItem{}, boOut, fErr
	}
	if !obOut.Allowed {
		return OutboxItem{}, boOut, mapOutboxDenyError(obOut.Reason)
	}

	safeCode := sanitizeMetricReason(errCode)
	if _, err := tx.ExecContext(ctx, `
		UPDATE outbox_items
		SET state = ?, revision = ?, attempt_count = ?, next_retry_sec = ?,
		    updated_at_sec = ?, last_error_code = ?
		WHERE outbox_id = ? AND revision = ?
	`, obOut.NextState, obOut.NextRevision, nextAttempt, nextRetrySec, nowSec, safeCode, outboxID, item.Revision); err != nil {
		return OutboxItem{}, boOut, err
	}

	item.State = obOut.NextState
	item.Revision = obOut.NextRevision
	item.AttemptCount = nextAttempt
	item.NextRetryAt = time.Unix(nextRetrySec, 0).UTC()
	item.UpdatedAt = now
	item.LastErrorCode = safeCode

	meta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return OutboxItem{}, boOut, err
	}
	if err := tx.Commit(); err != nil {
		return OutboxItem{}, boOut, err
	}
	s.syncCheckpointBestEffort(meta, nowSec)

	switch obOut.NextState {
	case policy.OutboxQueued:
		s.metrics.incOutboxRetry()
	case policy.OutboxExpired:
		s.metrics.incOutboxExpired()
	case policy.OutboxFailedKeyBlocked:
		s.metrics.incOutboxKeyBlocked(1)
	}
	return item, boOut, nil
}

// ReconcileUncertainOutbox resolves a delivery_uncertain outbox item using a
// verified receipt (deposited or staged_drop) or explicit absence confirmation
// to re-queue with the exact same sealed bytes.
func (s *Service) ReconcileUncertainOutbox(ctx context.Context, outboxID string, expectedRev int64, receipt *libposta.DepositReceipt, dropSignerPub *libposta.PublicIdentity, confirmedAbsent bool) (OutboxItem, error) {
	if receipt != nil {
		if receipt.Stage == libposta.DepositStageStagedDropHost {
			return s.RecordOutboxStaged(ctx, outboxID, expectedRev, receipt, dropSignerPub)
		}
		return s.RecordOutboxDeposited(ctx, outboxID, expectedRev, receipt)
	}
	if !confirmedAbsent {
		return OutboxItem{}, fmt.Errorf("%w: receipt or absence confirmation required to reconcile uncertain delivery", ErrPolicyDenied)
	}

	if err := s.ensureOpen(); err != nil {
		return OutboxItem{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	nowSec := now.Unix()

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return OutboxItem{}, err
	}
	defer func() { _ = tx.Rollback() }()

	item, err := getOutboxByIDTx(ctx, tx, outboxID)
	if err != nil {
		return OutboxItem{}, err
	}
	obOut, fErr := policy.TryEvalOutboxTransition(policy.OutboxTransitionIn{
		CurrentState:     item.State,
		TargetState:      policy.OutboxQueued,
		ExpectedRevision: expectedRev,
		CurrentRevision:  item.Revision,
		KeyBlocked:       s.isOutboxKeyBlocked(item, now),
		NowSec:           nowSec,
		ExpiresAtSec:     item.ExpiresAt.Unix(),
	})
	if fErr != nil {
		return OutboxItem{}, fErr
	}
	if !obOut.Allowed {
		return OutboxItem{}, mapOutboxDenyError(obOut.Reason)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE outbox_items
		SET state = ?, revision = ?, next_retry_sec = ?, updated_at_sec = ?, last_error_code = ''
		WHERE outbox_id = ? AND revision = ?
	`, obOut.NextState, obOut.NextRevision, nowSec, nowSec, outboxID, item.Revision); err != nil {
		return OutboxItem{}, err
	}
	item.State = obOut.NextState
	item.Revision = obOut.NextRevision
	item.NextRetryAt = now
	item.UpdatedAt = now
	item.LastErrorCode = ""

	meta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return OutboxItem{}, err
	}
	if err := tx.Commit(); err != nil {
		return OutboxItem{}, err
	}
	s.syncCheckpointBestEffort(meta, nowSec)
	return item, nil
}

// CancelOutbox cancels a non-terminal outbox item via CAS.
func (s *Service) CancelOutbox(ctx context.Context, outboxID string, expectedRev int64) (OutboxItem, error) {
	if err := s.ensureOpen(); err != nil {
		return OutboxItem{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	nowSec := now.Unix()

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return OutboxItem{}, err
	}
	defer func() { _ = tx.Rollback() }()

	item, err := getOutboxByIDTx(ctx, tx, outboxID)
	if err != nil {
		return OutboxItem{}, err
	}
	obOut, fErr := policy.TryEvalOutboxTransition(policy.OutboxTransitionIn{
		CurrentState:     item.State,
		TargetState:      policy.OutboxCancelled,
		ExpectedRevision: expectedRev,
		CurrentRevision:  item.Revision,
		KeyBlocked:       false,
		NowSec:           nowSec,
		ExpiresAtSec:     item.ExpiresAt.Unix(),
	})
	if fErr != nil {
		return OutboxItem{}, fErr
	}
	if !obOut.Allowed {
		return OutboxItem{}, mapOutboxDenyError(obOut.Reason)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE outbox_items
		SET state = ?, revision = ?, updated_at_sec = ?
		WHERE outbox_id = ? AND revision = ?
	`, obOut.NextState, obOut.NextRevision, nowSec, outboxID, item.Revision); err != nil {
		return OutboxItem{}, err
	}
	item.State = obOut.NextState
	item.Revision = obOut.NextRevision
	item.UpdatedAt = now

	meta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return OutboxItem{}, err
	}
	if err := tx.Commit(); err != nil {
		return OutboxItem{}, err
	}
	s.syncCheckpointBestEffort(meta, nowSec)
	return item, nil
}

func (s *Service) isOutboxKeyBlocked(item OutboxItem, now time.Time) bool {
	if s.keyring == nil {
		return true
	}
	status, err := s.keyring.InspectContact(item.ContactID, keyring.CheckOptions{
		Now:         now,
		MaxTrustAge: time.Duration(s.pilot.MaxTrustAgeSec) * time.Second,
	})
	if err != nil {
		return true
	}
	if status.RequiresRePin {
		return true
	}
	for _, g := range status.Generations {
		if g.Generation == item.RecipientKeyGen {
			return g.Status == keyring.StatusRevoked
		}
	}
	return true
}

func mapOutboxDenyError(reason string) error {
	switch reason {
	case "cas_revision_mismatch":
		return ErrCASMismatch
	case "terminal_state_locked":
		return ErrTerminalState
	case "illegal_state_transition":
		return ErrIllegalTransition
	case "expired":
		return libposta.ErrExpired
	case "key_blocked":
		return ErrTrustBlocked
	default:
		return fmt.Errorf("%w: %s", ErrPolicyDenied, reason)
	}
}

func containsString(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

func classifyKeyringError(err error) string {
	switch {
	case errors.Is(err, keyring.ErrRollbackDetected):
		return "keyring_rollback_detected"
	case errors.Is(err, keyring.ErrClockRollback):
		return "clock_rollback"
	case errors.Is(err, keyring.ErrNeedsTrustRefresh):
		return "needs_trust_refresh"
	case errors.Is(err, keyring.ErrRePinRequired):
		return "needs_out_of_band_repin"
	case errors.Is(err, keyring.ErrKeyRevoked):
		return "key_revoked"
	case errors.Is(err, keyring.ErrPinNotFound):
		return "sender_not_pinned"
	case errors.Is(err, keyring.ErrKeyNotYetActive):
		return "key_not_yet_active"
	default:
		return "other"
	}
}

func mapKeyringError(err error) error {
	switch {
	case errors.Is(err, keyring.ErrClockRollback):
		return fmt.Errorf("%w: %w", ErrClockRollback, err)
	case errors.Is(err, keyring.ErrNeedsTrustRefresh):
		return fmt.Errorf("%w: %w", ErrNeedsTrustRefresh, err)
	case errors.Is(err, keyring.ErrKeyRevoked), errors.Is(err, keyring.ErrRePinRequired),
		errors.Is(err, keyring.ErrRollbackDetected), errors.Is(err, keyring.ErrPinNotFound),
		errors.Is(err, keyring.ErrNoActiveKey), errors.Is(err, keyring.ErrKeyRetired),
		errors.Is(err, keyring.ErrReissueRequired):
		return fmt.Errorf("%w: %w", ErrTrustBlocked, err)
	default:
		return err
	}
}

type outboxScanner interface {
	Scan(dest ...any) error
}

func scanOutboxItem(row outboxScanner) (OutboxItem, error) {
	var item OutboxItem
	var sGen, rGen int64
	var isRR int
	var nextRetrySec, createdSec, expiresSec, updatedSec int64
	if err := row.Scan(
		&item.OutboxID, &item.EnvelopeID, &item.EnvelopeDigest, &item.FileSHA256, &item.ByteLength,
		&item.SpoolRelPath, &item.ContactID, &item.RouteID, &sGen, &rGen,
		&item.RecipientFingerprint, &item.Profile, &isRR,
		&item.State, &item.Revision, &item.AttemptCount, &nextRetrySec,
		&createdSec, &expiresSec, &updatedSec,
		&item.LastErrorCode, &item.ReceiptStage, &item.OperationID, &item.ParentEnvelopeID,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return OutboxItem{}, ErrNotFound
		}
		return OutboxItem{}, err
	}
	if sGen > 0 {
		item.SenderKeyGen = uint64(sGen)
	}
	if rGen > 0 {
		item.RecipientKeyGen = uint64(rGen)
	}
	item.IsReceiptOrRefusal = isRR != 0
	item.NextRetryAt = timeFromUnixOrZero(nextRetrySec)
	item.CreatedAt = timeFromUnixOrZero(createdSec)
	item.ExpiresAt = timeFromUnixOrZero(expiresSec)
	item.UpdatedAt = timeFromUnixOrZero(updatedSec)
	return item, nil
}

func getOutboxByIDDB(ctx context.Context, db *sql.DB, outboxID string) (OutboxItem, error) {
	row := db.QueryRowContext(ctx, `
		SELECT outbox_id, envelope_id, envelope_digest, file_sha256, byte_length,
		       spool_rel_path, contact_id, route_id, sender_key_gen, recipient_key_gen,
		       recipient_fingerprint, profile, is_receipt_or_refusal,
		       state, revision, attempt_count, next_retry_sec,
		       created_at_sec, expires_at_sec, updated_at_sec,
		       last_error_code, receipt_stage, operation_id, parent_envelope_id
		FROM outbox_items WHERE outbox_id = ?
	`, outboxID)
	return scanOutboxItem(row)
}

func getOutboxByIDTx(ctx context.Context, tx *sql.Tx, outboxID string) (OutboxItem, error) {
	row := tx.QueryRowContext(ctx, `
		SELECT outbox_id, envelope_id, envelope_digest, file_sha256, byte_length,
		       spool_rel_path, contact_id, route_id, sender_key_gen, recipient_key_gen,
		       recipient_fingerprint, profile, is_receipt_or_refusal,
		       state, revision, attempt_count, next_retry_sec,
		       created_at_sec, expires_at_sec, updated_at_sec,
		       last_error_code, receipt_stage, operation_id, parent_envelope_id
		FROM outbox_items WHERE outbox_id = ?
	`, outboxID)
	return scanOutboxItem(row)
}

func getOutboxByRequestIDTx(ctx context.Context, tx *sql.Tx, requestID string) (OutboxItem, error) {
	row := tx.QueryRowContext(ctx, `
		SELECT outbox_id, envelope_id, envelope_digest, file_sha256, byte_length,
		       spool_rel_path, contact_id, route_id, sender_key_gen, recipient_key_gen,
		       recipient_fingerprint, profile, is_receipt_or_refusal,
		       state, revision, attempt_count, next_retry_sec,
		       created_at_sec, expires_at_sec, updated_at_sec,
		       last_error_code, receipt_stage, operation_id, parent_envelope_id
		FROM outbox_items WHERE request_id = ?
	`, requestID)
	return scanOutboxItem(row)
}

func (s *Service) cleanupOrphanOutboxFiles(ctx context.Context) int {
	dir := filepath.Join(s.spoolDir, outboxDirName)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	cleaned := 0
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || strings.HasPrefix(name, ".") || !strings.HasSuffix(name, envelopeFileSuffix) {
			continue
		}
		outboxID := strings.TrimSuffix(name, envelopeFileSuffix)
		var cnt int
		if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_items WHERE outbox_id = ?`, outboxID).Scan(&cnt); err != nil {
			continue
		}
		if cnt == 0 {
			if os.Remove(filepath.Join(dir, name)) == nil {
				cleaned++
			}
		}
	}
	return cleaned
}
