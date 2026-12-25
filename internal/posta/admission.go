package posta

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	libposta "github.com/WillBeebe/posta"
	"github.com/WillBeebe/posta/keyring"

	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

// AdmitOptions controls how raw sealed envelope bytes enter the managed spool.
type AdmitOptions struct {
	// Source identifies the local ingress channel (for example "direct_ssh",
	// "portus", "drop_host", "offline_import", "watcher"). Never trusted for auth.
	Source string

	// AllowReservedHeadroom allows using reserved receipt/refusal quota headroom
	// ONLY when verified by local policy (e.g. a peer with an active pending
	// outbound invitation awaiting a refusal/reply).
	AllowReservedHeadroom bool

	// ExistingSpoolPath is set by the spool watcher when admitting a file that
	// already resides inside <spool>/incoming/ so it is adopted in place without
	// rewriting.
	ExistingSpoolPath string
}

// AdmitResult reports the deterministic admission outcome and any persisted
// recipient-signed DepositReceipt.
type AdmitResult struct {
	Admitted             bool                     `json:"admitted"`
	IdempotentDuplicate  bool                     `json:"idempotent_duplicate"`
	Outcome              string                   `json:"outcome"`
	Reason               string                   `json:"reason"`
	EnvelopeID           string                   `json:"envelope_id,omitempty"`
	EnvelopeDigest       string                   `json:"envelope_digest,omitempty"`
	FileSHA256           string                   `json:"file_sha256,omitempty"`
	UsedReservedHeadroom bool                     `json:"used_reserved_headroom"`
	NeedsTrustRefresh    bool                     `json:"needs_trust_refresh"`
	TransportOnly        bool                     `json:"transport_only"`
	Receipt              *libposta.DepositReceipt `json:"receipt,omitempty"`
	SpoolPath            string                   `json:"spool_path,omitempty"`
}

// AdmitEnvelope marshals env once and admits it through AdmitEnvelopeBytes.
func (s *Service) AdmitEnvelope(ctx context.Context, env *libposta.Envelope, opts AdmitOptions) (AdmitResult, error) {
	if env == nil {
		s.metrics.incDenied("invalid_schema")
		return AdmitResult{Outcome: "deny", Reason: "invalid_schema"}, fmt.Errorf("%w: nil envelope", libposta.ErrInvalidEnvelope)
	}
	raw, err := libposta.MarshalEnvelope(env)
	if err != nil {
		s.metrics.incDenied("invalid_schema")
		return AdmitResult{Outcome: "deny", Reason: "invalid_schema"}, err
	}
	return s.AdmitEnvelopeBytes(ctx, raw, opts)
}

// AdmitEnvelopeBytes bounds raw bytes BEFORE JSON decoding, verifies schema,
// intended local recipient, pinned sender Ed25519 signature via posta.Verify,
// key lifecycle/trust, time window, clock rollback, idempotency/conflicts, and
// per-contact/global quotas via Fari policy before atomic no-overwrite spool
// publication and SQLite commit.
//
// Invalid mail NEVER consumes a replay slot or mutates existing records.
func (s *Service) AdmitEnvelopeBytes(ctx context.Context, raw []byte, opts AdmitOptions) (AdmitResult, error) {
	if err := s.ensureOpen(); err != nil {
		return AdmitResult{}, err
	}
	if !s.enabled {
		s.metrics.incDenied("feature_disabled")
		return AdmitResult{Outcome: "deny", Reason: "feature_disabled"}, ErrServiceDisabled
	}

	now := s.now()
	nowSec := now.Unix()
	rawLen := int64(len(raw))
	maxBytes := s.pilot.MaxEnvelopeBytes
	if maxBytes <= 0 {
		maxBytes = policy.MaxEnvelopeBytes
	}

	// Bound bytes BEFORE JSON parsing.
	if rawLen == 0 {
		s.metrics.incDenied("invalid_size")
		return AdmitResult{Outcome: "deny", Reason: "invalid_size"}, fmt.Errorf("%w: empty envelope bytes", libposta.ErrInvalidEnvelope)
	}
	if rawLen > maxBytes {
		s.metrics.incDenied("envelope_too_large")
		return AdmitResult{Outcome: "deny", Reason: "envelope_too_large"}, fmt.Errorf("%w: %d bytes exceeds %d limit", libposta.ErrInvalidEnvelope, rawLen, maxBytes)
	}

	fileSHA256 := libposta.BytesSHA256(raw)

	env, err := libposta.UnmarshalEnvelopeBounded(raw, int(maxBytes))
	if err != nil {
		s.metrics.incDenied("invalid_schema")
		return AdmitResult{Outcome: "deny", Reason: "invalid_schema", FileSHA256: fileSHA256}, err
	}
	envDigest, err := env.Digest()
	if err != nil {
		s.metrics.incDenied("invalid_schema")
		return AdmitResult{Outcome: "deny", Reason: "invalid_schema", EnvelopeID: env.EnvelopeID, FileSHA256: fileSHA256}, err
	}

	createdAt, err := time.Parse(time.RFC3339Nano, env.CreatedAt)
	if err != nil {
		s.metrics.incDenied("invalid_timestamp")
		return AdmitResult{Outcome: "deny", Reason: "invalid_timestamp", EnvelopeID: env.EnvelopeID, EnvelopeDigest: envDigest, FileSHA256: fileSHA256}, err
	}
	expiresAt, err := time.Parse(time.RFC3339Nano, env.ExpiresAt)
	if err != nil {
		s.metrics.incDenied("invalid_timestamp")
		return AdmitResult{Outcome: "deny", Reason: "invalid_timestamp", EnvelopeID: env.EnvelopeID, EnvelopeDigest: envDigest, FileSHA256: fileSHA256}, err
	}
	createdAt = createdAt.UTC()
	expiresAt = expiresAt.UTC()

	// Resolve recipient public key and trust input (supports single local pub or managed rotated recipient keys).
	recipientPub, recipientGen, checkRecipientKey, recipientTrust, recipientMatch := s.resolveAdmissionRecipient(env, now)

	// Resolve sender public key and trust input from managed keyring.
	senderPub, senderGen, senderPinned, senderTrust, senderVerifiedBefore, keyringErr := s.resolveAdmissionSender(env, envDigest, now)
	if keyringErr != nil {
		if errors.Is(keyringErr, keyring.ErrRollbackDetected) {
			s.metrics.incDenied("keyring_rollback_detected")
			return AdmitResult{
				Outcome: "deny", Reason: "keyring_rollback_detected",
				EnvelopeID: env.EnvelopeID, EnvelopeDigest: envDigest, FileSHA256: fileSHA256,
			}, fmt.Errorf("%w: %w", ErrTrustBlocked, keyringErr)
		}
		if errors.Is(keyringErr, keyring.ErrClockRollback) {
			s.metrics.incDenied("clock_rollback")
			return AdmitResult{
				Outcome: "deny", Reason: "clock_rollback",
				EnvelopeID: env.EnvelopeID, EnvelopeDigest: envDigest, FileSHA256: fileSHA256,
			}, fmt.Errorf("%w: %w", ErrClockRollback, keyringErr)
		}
	}

	// Verify signature, recipient, and sender pinning via stateless posta.Verify
	// WITHOUT decrypting plaintext or mutating replay state.
	schemaValid := true
	signatureValid := false
	skew := time.Duration(s.pilot.MaxClockSkewSec) * time.Second
	if skew <= 0 {
		skew = policy.DefaultClockSkew
	}
	if senderPinned && recipientMatch {
		vErr := libposta.Verify(env, recipientPub, senderPub, libposta.OpenOptions{
			Now:          now,
			MaxClockSkew: skew,
		})
		switch {
		case vErr == nil:
			signatureValid = true
		case errors.Is(vErr, libposta.ErrExpired), errors.Is(vErr, libposta.ErrNotYetValid):
			// posta.Verify checks sender binding, Ed25519 signature, and recipient binding
			// BEFORE timestamps, so the signature and bindings succeeded; let policy classify TTL/expiry.
			signatureValid = true
		case errors.Is(vErr, libposta.ErrInvalidSignature):
			signatureValid = false
		case errors.Is(vErr, libposta.ErrWrongRecipient):
			recipientMatch = false
		case errors.Is(vErr, libposta.ErrSenderMismatch):
			senderPinned = false
		default:
			schemaValid = false
		}
	}

	// Serialize admission against SQLite so concurrent deposits of the same ID
	// produce one row + idempotent duplicate receipt and never race quotas.
	s.mu.Lock()
	defer s.mu.Unlock()

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return AdmitResult{}, err
	}
	defer func() { _ = tx.Rollback() }()

	clockRollback, _, err := checkAndRecordClockTx(ctx, tx, nowSec)
	if err != nil {
		return AdmitResult{}, err
	}

	// Verify operator contact approval (an unapproved contact cannot admit mail).
	if senderPinned {
		contact, cErr := getContactTx(ctx, tx, env.SenderID)
		if errors.Is(cErr, ErrNotFound) {
			senderPinned = false
		} else if cErr != nil {
			return AdmitResult{}, cErr
		} else if !contact.Approved || contact.Status != ContactStatusApproved {
			if contact.Status == ContactStatusRevoked || contact.Status == ContactStatusNeedsRepin {
				senderTrust.KeyRevoked = true
				senderTrust.KeyState = policy.KeyStateRevoked
				senderTrust.NeedsRepin = contact.Status == ContactStatusNeedsRepin
			} else {
				senderPinned = false
			}
		}
	}

	// Check existing inbox item by envelope_id for idempotency vs conflict.
	var sameIDExists bool
	var sameDigestMatches bool
	var existingReceiptJSON string
	var existingSpoolRel string
	var existingDigest string
	var existingNeedsRefresh int
	row := tx.QueryRowContext(ctx, `
		SELECT envelope_digest, receipt_json, spool_rel_path, needs_trust_refresh
		FROM inbox_items WHERE envelope_id = ?
	`, env.EnvelopeID)
	switch scanErr := row.Scan(&existingDigest, &existingReceiptJSON, &existingSpoolRel, &existingNeedsRefresh); {
	case scanErr == nil:
		sameIDExists = true
		sameDigestMatches = subtle.ConstantTimeCompare([]byte(existingDigest), []byte(envDigest)) == 1
	case errors.Is(scanErr, sql.ErrNoRows):
		sameIDExists = false
	default:
		return AdmitResult{}, scanErr
	}

	// Check replay_claims, tombstones, and duplicate digest under a different envelope_id.
	alreadyReplayed := false
	if !sameIDExists {
		var cnt int
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM (
				SELECT 1 FROM replay_claims WHERE envelope_id = ? OR envelope_digest = ?
				UNION ALL
				SELECT 1 FROM tombstones WHERE envelope_id = ? OR envelope_digest = ?
				UNION ALL
				SELECT 1 FROM inbox_items WHERE envelope_digest = ?
			)
		`, env.EnvelopeID, envDigest, env.EnvelopeID, envDigest, envDigest).Scan(&cnt); err != nil {
			return AdmitResult{}, err
		}
		alreadyReplayed = cnt > 0
	}

	// Count active per-contact and global queued inbox items for quota check.
	var contactQueued, globalQueued int64
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM inbox_items
		WHERE sender_id = ? AND state IN (?, ?, ?)
	`, env.SenderID, policy.DecisionReceived, policy.DecisionOpenedReview, policy.DecisionDeferred).Scan(&contactQueued); err != nil {
		return AdmitResult{}, err
	}
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM inbox_items
		WHERE state IN (?, ?, ?)
	`, policy.DecisionReceived, policy.DecisionOpenedReview, policy.DecisionDeferred).Scan(&globalQueued); err != nil {
		return AdmitResult{}, err
	}

	// Reserved receipt/refusal headroom on admission is allowed only if explicitly
	// requested AND the sender actually has an active/recent outbound invitation
	// from us (preventing untrusted flooding into reserved slots).
	isReceiptOrRefusal := false
	if opts.AllowReservedHeadroom && senderPinned {
		var outboxCnt int
		_ = tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM outbox_items
			WHERE contact_id = ? AND state IN (?, ?, ?, ?)
		`, env.SenderID, policy.OutboxQueued, policy.OutboxTransferring, policy.OutboxStagedDrop, policy.OutboxDeposited).Scan(&outboxCnt)
		if outboxCnt > 0 {
			isReceiptOrRefusal = true
		}
	}

	admIn := policy.AdmissionIn{
		ServiceEnabled:        s.enabled,
		EnvelopeBytes:         rawLen,
		MaxEnvelopeBytes:      maxBytes,
		InvitationBytes:       0, // Payload remains encrypted on admission; checked on Open.
		SchemaValid:           schemaValid,
		RecipientMatch:        recipientMatch,
		SenderPinned:          senderPinned,
		SignatureValid:        signatureValid,
		SameIdExists:          sameIDExists,
		SameDigestMatches:     sameDigestMatches,
		AlreadyReplayed:       alreadyReplayed,
		CreatedAtSec:          createdAt.Unix(),
		ExpiresAtSec:          expiresAt.Unix(),
		NowSec:                nowSec,
		MaxTtlSec:             s.pilot.MaxTtlSec,
		MaxClockSkewSec:       s.pilot.MaxClockSkewSec,
		ClockRollbackDetected: clockRollback,
		SenderTrust:           senderTrust,
		CheckRecipientKey:     checkRecipientKey,
		RecipientTrust:        recipientTrust,
		Quota: policy.QuotaIn{
			IsReceiptOrRefusal: isReceiptOrRefusal,
			ContactQueued:      contactQueued,
			ContactCap:         s.pilot.ContactCap,
			ContactReserved:    s.pilot.ContactReserved,
			GlobalQueued:       globalQueued,
			GlobalCap:          s.pilot.GlobalCap,
			GlobalReserved:     s.pilot.GlobalReserved,
		},
	}

	admOut, fErr := policy.TryEvalAdmission(admIn)
	if fErr != nil {
		return AdmitResult{}, fmt.Errorf("posta admission: policy eval: %w", fErr)
	}

	if admOut.Outcome == "existing_receipt" {
		if err := tx.Commit(); err != nil {
			return AdmitResult{}, err
		}
		var receipt *libposta.DepositReceipt
		transportOnly := true
		if existingReceiptJSON != "" {
			r, uErr := libposta.UnmarshalDepositReceipt([]byte(existingReceiptJSON))
			if uErr == nil {
				receipt = r
				transportOnly = false
			}
		}
		s.metrics.incDuplicate()
		s.logRedacted("envelope_duplicate", admOut.Reason, map[string]string{"outcome": admOut.Outcome})
		return AdmitResult{
			Admitted:            true,
			IdempotentDuplicate: true,
			Outcome:             admOut.Outcome,
			Reason:              admOut.Reason,
			EnvelopeID:          env.EnvelopeID,
			EnvelopeDigest:      envDigest,
			FileSHA256:          fileSHA256,
			NeedsTrustRefresh:   existingNeedsRefresh != 0 || admOut.NeedsTrustRefresh,
			TransportOnly:       transportOnly,
			Receipt:             receipt,
			SpoolPath:           filepath.Join(s.spoolDir, existingSpoolRel),
		}, nil
	}

	if !admOut.Admitted {
		// Commit clock-rollback marker if detected so pruning pauses immediately,
		// otherwise rollback cleanly without leaving any trace or replay slot.
		if clockRollback {
			_ = tx.Commit()
		}
		s.metrics.incDenied(admOut.Reason)
		s.logRedacted("envelope_denied", admOut.Reason, map[string]string{"outcome": admOut.Outcome})
		return AdmitResult{
			Admitted:          false,
			Outcome:           admOut.Outcome,
			Reason:            admOut.Reason,
			EnvelopeID:        env.EnvelopeID,
			EnvelopeDigest:    envDigest,
			FileSHA256:        fileSHA256,
			NeedsTrustRefresh: admOut.NeedsTrustRefresh,
		}, mapAdmissionDenyError(admOut.Reason)
	}

	// Publish sealed bytes atomically without overwriting existing spool files.
	spoolRel := filepath.Join(incomingDirName, env.EnvelopeID+envelopeFileSuffix)
	spoolTarget := filepath.Join(s.spoolDir, spoolRel)
	if err := s.publishIncomingSpoolFile(spoolTarget, raw, fileSHA256, envDigest, opts.ExistingSpoolPath); err != nil {
		s.metrics.incDenied("id_digest_conflict")
		return AdmitResult{
			Admitted:       false,
			Outcome:        "deny",
			Reason:         "id_digest_conflict",
			EnvelopeID:     env.EnvelopeID,
			EnvelopeDigest: envDigest,
			FileSHA256:     fileSHA256,
		}, err
	}

	if err := s.triggerCrash("admit_after_spool_before_db"); err != nil {
		return AdmitResult{}, err
	}

	// Sign recipient DepositReceipt when the matching local private key is unlocked.
	// If the local key is locked/absent, record transport admission only.
	var receipt *libposta.DepositReceipt
	var receiptJSON string
	transportOnly := true
	if recipPriv, kErr := s.getRecipientPrivateKey(env.RecipientID, env.RecipientFingerprint); kErr == nil && recipPriv != nil {
		if r, rErr := libposta.NewDepositReceipt(recipPriv, env, libposta.DepositStageDepositedRecipient, now); rErr == nil {
			if rBytes, mErr := libposta.MarshalDepositReceipt(r); mErr == nil && len(rBytes) <= maxReceiptJSONBytes {
				receipt = r
				receiptJSON = string(rBytes)
				transportOnly = false
			}
		}
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO inbox_items (
			envelope_id, envelope_digest, file_sha256, byte_length,
			sender_id, sender_fingerprint, sender_key_gen,
			recipient_id, recipient_fingerprint, recipient_key_gen,
			spool_rel_path, state, revision,
			used_reserved_headroom, needs_trust_refresh,
			created_at_sec, expires_at_sec, effective_expires_at_sec, admitted_at_sec,
			receipt_json
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?)
	`,
		env.EnvelopeID, envDigest, fileSHA256, rawLen,
		env.SenderID, env.SenderFingerprint, int64(senderGen),
		env.RecipientID, env.RecipientFingerprint, int64(recipientGen),
		spoolRel, policy.DecisionReceived,
		boolToInt(admOut.UsedReservedHeadroom), boolToInt(admOut.NeedsTrustRefresh),
		createdAt.Unix(), expiresAt.Unix(), expiresAt.Unix(), nowSec,
		receiptJSON,
	); err != nil {
		return AdmitResult{}, fmt.Errorf("posta admission: insert inbox_item: %w", err)
	}

	meta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return AdmitResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return AdmitResult{}, fmt.Errorf("posta admission: commit: %w", err)
	}

	if err := s.triggerCrash("admit_after_db_before_checkpoint"); err != nil {
		return AdmitResult{}, err
	}
	s.syncCheckpointBestEffort(meta, nowSec)

	// Record local pre-cutoff verification in managed keyring so subsequent
	// routine sender key rotation does not invalidate already-admitted mail.
	if s.keyring != nil && !admOut.NeedsTrustRefresh && !senderVerifiedBefore {
		_ = s.keyring.RecordPreCutoffVerification(env.SenderID, env.SenderFingerprint, envDigest, now)
	}

	s.metrics.incAdmitted(admOut.UsedReservedHeadroom)
	if admOut.NeedsTrustRefresh {
		s.metrics.incTrustRefreshNeeded()
	}
	s.logRedacted("envelope_admitted", admOut.Reason, map[string]string{"outcome": admOut.Outcome})

	if err := s.triggerCrash("admit_after_commit_before_return"); err != nil {
		return AdmitResult{}, err
	}

	return AdmitResult{
		Admitted:             true,
		IdempotentDuplicate:  false,
		Outcome:              admOut.Outcome,
		Reason:               admOut.Reason,
		EnvelopeID:           env.EnvelopeID,
		EnvelopeDigest:       envDigest,
		FileSHA256:           fileSHA256,
		UsedReservedHeadroom: admOut.UsedReservedHeadroom,
		NeedsTrustRefresh:    admOut.NeedsTrustRefresh,
		TransportOnly:        transportOnly,
		Receipt:              receipt,
		SpoolPath:            spoolTarget,
	}, nil
}

func (s *Service) publishIncomingSpoolFile(target string, raw []byte, wantFileSHA, wantEnvDigest, existingSpoolPath string) error {
	if existingSpoolPath != "" {
		cleanExisting := filepath.Clean(existingSpoolPath)
		cleanTarget := filepath.Clean(target)
		if cleanExisting == cleanTarget {
			return nil
		}
	}
	err := writeFileAtomic(target, raw, 0o600, false)
	if err == nil {
		return nil
	}
	if !errors.Is(err, libposta.ErrAlreadyExists) {
		return err
	}
	// File already exists on disk (e.g. crash between spool write and DB commit).
	// Adopt ONLY if the existing regular file has the exact same SHA-256 and
	// envelope digest; otherwise fail closed without overwriting.
	existingBytes, rErr := readBoundedRegularFile(target, s.pilot.MaxEnvelopeBytes)
	if rErr != nil {
		return fmt.Errorf("%w: existing spool file unreadable: %v", ErrConflict, rErr)
	}
	if subtle.ConstantTimeCompare([]byte(libposta.BytesSHA256(existingBytes)), []byte(wantFileSHA)) == 1 {
		return nil
	}
	existingEnv, uErr := libposta.UnmarshalEnvelopeBounded(existingBytes, int(s.pilot.MaxEnvelopeBytes))
	if uErr == nil {
		if existingDigest, dErr := existingEnv.Digest(); dErr == nil &&
			subtle.ConstantTimeCompare([]byte(existingDigest), []byte(wantEnvDigest)) == 1 {
			return nil
		}
	}
	return fmt.Errorf("%w: spool file for envelope already exists with conflicting content", ErrConflict)
}

func (s *Service) resolveAdmissionRecipient(env *libposta.Envelope, now time.Time) (
	pub libposta.PublicIdentity, gen uint64, checkKey bool, kt policy.KeyTrustIn, match bool,
) {
	if s.localIdentityID != "" && env.RecipientID != s.localIdentityID {
		return libposta.PublicIdentity{}, 0, false, policy.KeyTrustIn{}, false
	}

	// Prefer managed keyring lookup when the local recipient identity is tracked
	// in the keyring (enables local recipient key rotation + bounded grace).
	if s.keyring != nil && s.localIdentityID != "" {
		if status, err := s.keyring.InspectContact(s.localIdentityID, keyring.CheckOptions{
			Now:         now,
			MaxTrustAge: time.Duration(s.pilot.MaxTrustAgeSec) * time.Second,
		}); err == nil {
			cp, cpErr := s.keyring.Checkpoint()
			var cpGen int64
			if cpErr == nil {
				if ccp, ok := cp.Contacts[s.localIdentityID]; ok {
					cpGen = int64(ccp.HighestGeneration)
				}
			}
			for idx, g := range status.Generations {
				if subtle.ConstantTimeCompare([]byte(g.Public.Fingerprint), []byte(env.RecipientFingerprint)) == 1 {
					kt = s.buildKeyTrustInput(policy.KeyOpDeposit, "recipient", status, idx, cpGen, false, false, now)
					return g.Public, g.Generation, true, kt, true
				}
			}
			// Local identity is in keyring, but fingerprint does not match any known generation.
			return libposta.PublicIdentity{}, 0, true, policy.KeyTrustIn{
				Operation:             policy.KeyOpDeposit,
				Role:                  "recipient",
				KeyKnown:              false,
				KeyState:              policy.KeyStateUnknown,
				ActiveGen:             int64(status.ActiveGeneration),
				RollbackCheckpointGen: cpGen,
				NowSec:                now.Unix(),
				MaxTrustAgeSec:        s.pilot.MaxTrustAgeSec,
			}, false
		}
	}

	if s.localIdentityPub.ID != "" &&
		env.RecipientID == s.localIdentityPub.ID &&
		subtle.ConstantTimeCompare([]byte(env.RecipientFingerprint), []byte(s.localIdentityPub.Fingerprint)) == 1 {
		return s.localIdentityPub, 0, false, policy.KeyTrustIn{}, true
	}
	return libposta.PublicIdentity{}, 0, false, policy.KeyTrustIn{}, false
}

func (s *Service) resolveAdmissionSender(env *libposta.Envelope, envDigest string, now time.Time) (
	pub libposta.PublicIdentity, gen uint64, pinned bool, kt policy.KeyTrustIn, preCutoff bool, fatalErr error,
) {
	kt = policy.KeyTrustIn{
		Operation:      policy.KeyOpDeposit,
		Role:           "sender",
		KeyKnown:       false,
		KeyState:       policy.KeyStateUnknown,
		NowSec:         now.Unix(),
		MaxTrustAgeSec: s.pilot.MaxTrustAgeSec,
	}
	if s.keyring == nil {
		return libposta.PublicIdentity{}, 0, false, kt, false, s.keyringRollbackErr
	}

	status, err := s.keyring.InspectContact(env.SenderID, keyring.CheckOptions{
		Now:         now,
		MaxTrustAge: time.Duration(s.pilot.MaxTrustAgeSec) * time.Second,
	})
	if err != nil {
		if errors.Is(err, keyring.ErrPinNotFound) {
			return libposta.PublicIdentity{}, 0, false, kt, false, nil
		}
		return libposta.PublicIdentity{}, 0, false, kt, false, err
	}

	cp, cpErr := s.keyring.Checkpoint()
	if cpErr != nil {
		return libposta.PublicIdentity{}, 0, false, kt, false, cpErr
	}
	var cpGen int64
	if ccp, ok := cp.Contacts[env.SenderID]; ok {
		cpGen = int64(ccp.HighestGeneration)
	}

	for idx, g := range status.Generations {
		if subtle.ConstantTimeCompare([]byte(g.Public.Fingerprint), []byte(env.SenderFingerprint)) == 1 {
			// Check whether a pre-cutoff verification receipt already exists locally.
			dec, _ := s.keyring.AuthorizeSenderKey(env.SenderID, env.SenderFingerprint, keyring.SenderCheckOptions{
				Now:            now,
				EnvelopeDigest: envDigest,
				MaxTrustAge:    time.Duration(s.pilot.MaxTrustAgeSec) * time.Second,
				Operation:      keyring.OpReceipt,
			})
			verifiedBefore := dec.PreCutoffVerified || !dec.VerifiedAt.IsZero()
			kt = s.buildKeyTrustInput(policy.KeyOpDeposit, "sender", status, idx, cpGen, verifiedBefore, false, now)
			return g.Public, g.Generation, true, kt, verifiedBefore, nil
		}
	}

	kt.ActiveGen = int64(status.ActiveGeneration)
	kt.RollbackCheckpointGen = cpGen
	return libposta.PublicIdentity{}, 0, false, kt, false, nil
}

func (s *Service) buildKeyTrustInput(
	op, role string,
	status keyring.ContactStatus,
	genIdx int,
	cpGen int64,
	verifiedBeforeCutoff bool,
	requireFresh bool,
	now time.Time,
) policy.KeyTrustIn {
	g := status.Generations[genIdx]
	nowSec := now.Unix()
	keyState := string(g.Status)
	var retiredAtSec, graceUntilSec int64

	switch g.Status {
	case keyring.StatusRevoked:
		keyState = policy.KeyStateRevoked
	case keyring.StatusPending:
		keyState = policy.KeyStatePending
	case keyring.StatusActive:
		keyState = policy.KeyStateActive
	case keyring.StatusRetired:
		retiredAt := retiredTimeForGen(status.Generations, genIdx)
		retiredAtSec = unixOrZero(retiredAt)
		if role == "recipient" && s.recipientGraceWindow > 0 && !retiredAt.IsZero() {
			keyState = policy.KeyStateGrace
			graceUntilSec = retiredAt.Add(s.recipientGraceWindow).UTC().Unix()
		} else {
			keyState = policy.KeyStateRetired
		}
	default:
		keyState = policy.KeyStateUnknown
	}

	rotationConfirmed := g.Generation == 0 || (g.OperatorConfirmation != nil && g.OperatorConfirmation.Confirmed)

	return policy.KeyTrustIn{
		Operation:             op,
		Role:                  role,
		KeyGen:                int64(g.Generation),
		ActiveGen:             int64(status.ActiveGeneration),
		RollbackCheckpointGen: cpGen,
		KeyKnown:              true,
		KeyRevoked:            g.Status == keyring.StatusRevoked || status.RequiresRePin,
		KeyLocked:             s.isKeyLocked(),
		KeyState:              keyState,
		RotationConfirmed:     rotationConfirmed,
		VerifiedBeforeCutoff:  verifiedBeforeCutoff,
		NowSec:                nowSec,
		ActivatedAtSec:        unixOrZero(g.ActivatedAt),
		RetiredAtSec:          retiredAtSec,
		GraceUntilSec:         graceUntilSec,
		LastTrustRefreshSec:   unixOrZero(status.LastTrustRefreshAt),
		MaxTrustAgeSec:        s.pilot.MaxTrustAgeSec,
		RequireFreshTrust:     requireFresh,
		NeedsRepin:            status.RequiresRePin,
	}
}

func retiredTimeForGen(gens []keyring.GenerationRecord, idx int) time.Time {
	g := gens[idx]
	if g.SupersededAt != nil && !g.SupersededAt.IsZero() {
		return g.SupersededAt.UTC()
	}
	if !g.RetiresAt.IsZero() {
		return g.RetiresAt.UTC()
	}
	if idx+1 < len(gens) && !gens[idx+1].ActivatedAt.IsZero() {
		return gens[idx+1].ActivatedAt.UTC()
	}
	return time.Time{}
}

func mapAdmissionDenyError(reason string) error {
	switch reason {
	case "feature_disabled":
		return ErrServiceDisabled
	case "clock_rollback":
		return ErrClockRollback
	case "id_digest_conflict":
		return fmt.Errorf("%w: %s", ErrConflict, reason)
	case "replay_suppressed":
		return fmt.Errorf("%w: %s", libposta.ErrReplay, reason)
	case "expired":
		return fmt.Errorf("%w: %s", libposta.ErrExpired, reason)
	case "not_yet_valid":
		return fmt.Errorf("%w: %s", libposta.ErrNotYetValid, reason)
	case "invalid_signature":
		return fmt.Errorf("%w: %s", libposta.ErrInvalidSignature, reason)
	case "wrong_recipient":
		return fmt.Errorf("%w: %s", libposta.ErrWrongRecipient, reason)
	case "sender_not_pinned":
		return fmt.Errorf("%w: %s", libposta.ErrPinNotFound, reason)
	case "global_quota_full", "global_quota_reserved", "contact_quota_full", "contact_quota_reserved":
		return fmt.Errorf("%w: %s", ErrQuotaExceeded, reason)
	case "needs_trust_refresh":
		return fmt.Errorf("%w: %s", ErrNeedsTrustRefresh, reason)
	case "key_revoked", "needs_out_of_band_repin", "keyring_rollback_detected",
		"unknown_key_generation", "recipient_grace_expired", "recipient_key_retired",
		"sender_key_retired", "sender_key_retired_late_arrival", "key_not_yet_active":
		return fmt.Errorf("%w: %s", ErrTrustBlocked, reason)
	default:
		if strings.HasPrefix(reason, "envelope_") || strings.HasPrefix(reason, "invalid_") {
			return fmt.Errorf("%w: %s", libposta.ErrInvalidEnvelope, reason)
		}
		return fmt.Errorf("%w: %s", ErrPolicyDenied, reason)
	}
}

func (s *Service) evaluateTrustForOpen(item InboxItem, now time.Time) (libposta.PublicIdentity, bool, bool, string) {
	return s.evaluateTrustForOp(item, policy.KeyOpOpen, keyring.OpOpen, now)
}

func (s *Service) evaluateTrustForContinue(item InboxItem, now time.Time) (libposta.PublicIdentity, bool, bool, string) {
	return s.evaluateTrustForOp(item, policy.KeyOpContinue, keyring.OpContinue, now)
}

func (s *Service) evaluateTrustForOp(item InboxItem, fariOp string, krOp keyring.Operation, now time.Time) (libposta.PublicIdentity, bool, bool, string) {
	if s.keyring == nil {
		return libposta.PublicIdentity{}, true, false, "keyring_rollback_detected"
	}
	status, err := s.keyring.InspectContact(item.SenderID, keyring.CheckOptions{
		Now:         now,
		MaxTrustAge: time.Duration(s.pilot.MaxTrustAgeSec) * time.Second,
	})
	if err != nil {
		return libposta.PublicIdentity{}, true, false, classifyKeyringError(err)
	}
	cp, cpErr := s.keyring.Checkpoint()
	if cpErr != nil {
		return libposta.PublicIdentity{}, true, false, classifyKeyringError(cpErr)
	}
	var cpGen int64
	if ccp, ok := cp.Contacts[item.SenderID]; ok {
		cpGen = int64(ccp.HighestGeneration)
	}

	var senderPub libposta.PublicIdentity
	genIdx := -1
	for idx, g := range status.Generations {
		if subtle.ConstantTimeCompare([]byte(g.Public.Fingerprint), []byte(item.SenderFingerprint)) == 1 {
			senderPub = g.Public
			genIdx = idx
			break
		}
	}
	if genIdx < 0 {
		return libposta.PublicIdentity{}, true, false, "unknown_key_generation"
	}

	// Check local pre-cutoff verification receipt for retired sender keys.
	senderDec, _ := s.keyring.AuthorizeSenderKey(item.SenderID, item.SenderFingerprint, keyring.SenderCheckOptions{
		Now:            now,
		EnvelopeDigest: item.EnvelopeDigest,
		MaxTrustAge:    time.Duration(s.pilot.MaxTrustAgeSec) * time.Second,
		Operation:      krOp,
	})
	verifiedBefore := senderDec.PreCutoffVerified || !senderDec.VerifiedAt.IsZero()
	ktIn := s.buildKeyTrustInput(fariOp, "sender", status, genIdx, cpGen, verifiedBefore, true, now)
	ktOut, fErr := policy.TryEvalKeyTrust(ktIn)
	if fErr != nil {
		return senderPub, true, false, "other"
	}
	if !ktOut.Allowed {
		if ktOut.NeedsTrustRefresh && ktOut.Reason == "needs_trust_refresh" {
			return senderPub, false, true, ktOut.Reason
		}
		return senderPub, true, ktOut.NeedsTrustRefresh, ktOut.Reason
	}

	// Also re-check local recipient key if tracked in keyring.
	if s.localIdentityID != "" {
		if rStatus, rErr := s.keyring.InspectContact(s.localIdentityID, keyring.CheckOptions{
			Now:         now,
			MaxTrustAge: time.Duration(s.pilot.MaxTrustAgeSec) * time.Second,
		}); rErr == nil {
			var rCPGen int64
			if ccp, ok := cp.Contacts[s.localIdentityID]; ok {
				rCPGen = int64(ccp.HighestGeneration)
			}
			rIdx := -1
			for idx, g := range rStatus.Generations {
				if subtle.ConstantTimeCompare([]byte(g.Public.Fingerprint), []byte(item.RecipientFingerprint)) == 1 {
					rIdx = idx
					break
				}
			}
			if rIdx < 0 {
				return senderPub, true, false, "unknown_key_generation"
			}
			rKT := s.buildKeyTrustInput(fariOp, "recipient", rStatus, rIdx, rCPGen, item.LogicalOpenCount > 0, true, now)
			rOut, rfErr := policy.TryEvalKeyTrust(rKT)
			if rfErr != nil {
				return senderPub, true, false, "other"
			}
			if !rOut.Allowed {
				if rOut.NeedsTrustRefresh && rOut.Reason == "needs_trust_refresh" {
					return senderPub, false, true, rOut.Reason
				}
				return senderPub, true, rOut.NeedsTrustRefresh, rOut.Reason
			}
		}
	}

	return senderPub, false, false, "ok"
}

func evaluateProfileRoute(inv libposta.Invitation, decoded *libposta.DecodedProfile, competingRevisions, autoRespond bool) (policy.ProfileRouteOut, error) {
	prof := ""
	if inv.Constraints != nil {
		prof = inv.Constraints["profile"]
	}
	in := policy.ProfileRouteIn{
		Profile:              prof,
		Action:               inv.Action,
		HasWorkRef:           strings.TrimSpace(inv.WorkRef) != "",
		HasRequiredBindings:  decoded != nil,
		HasArtifactDigests:   len(inv.ArtifactDigests) > 0,
		CompetingRevisions:   competingRevisions,
		AutoRespondRequested: autoRespond,
	}
	if decoded != nil {
		switch decoded.Profile {
		case libposta.ProfilePeerCard:
			in.SeparateProposalDigest = decoded.PeerCard != nil && decoded.PeerCard.CardDigest != ""
		case libposta.ProfileCompute:
			if decoded.Compute != nil {
				in.SeparateProposalDigest = decoded.Compute.ProposalDigest != ""
				in.Revision = int64(decoded.Compute.Revision)
				in.PredecessorBound = decoded.Compute.Revision == 1 || decoded.Compute.PreviousProposalDigest != ""
			}
		case libposta.ProfileRecheck:
			if decoded.Recheck != nil {
				in.Revision = int64(decoded.Recheck.Revision)
			}
		case libposta.ProfileResponse:
			if decoded.Response != nil {
				in.Revision = int64(decoded.Response.Revision)
			}
		}
	}
	return policy.TryEvalProfileRoute(in)
}

func computeLogicalRequestKey(senderID, profileTag string, inv libposta.Invitation, decoded *libposta.DecodedProfile) string {
	parts := []string{senderID, profileTag, inv.Action, inv.WorkRef}
	if len(inv.ArtifactDigests) > 0 {
		keys := make([]string, 0, len(inv.ArtifactDigests))
		for k := range inv.ArtifactDigests {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			parts = append(parts, k+"="+inv.ArtifactDigests[k])
		}
	}
	if decoded != nil {
		switch decoded.Profile {
		case libposta.ProfileCompute:
			if decoded.Compute != nil {
				parts = append(parts, fmt.Sprintf("rev=%d", decoded.Compute.Revision), decoded.Compute.ProposalDigest)
			}
		case libposta.ProfileRecheck:
			if decoded.Recheck != nil {
				parts = append(parts, decoded.Recheck.ClaimID, fmt.Sprintf("rev=%d", decoded.Recheck.Revision), decoded.Recheck.DependencySnapshotDigest)
			}
		case libposta.ProfileStudy:
			if decoded.Study != nil {
				parts = append(parts, decoded.Study.StudyID, fmt.Sprintf("round=%d", decoded.Study.Round))
			}
		}
	}
	return sha256Domain("nectere/posta/logical-req/v1", parts...)
}

func resolvePilotConfig(override policy.PilotConfig) (policy.PilotConfig, error) {
	def, err := policy.TryDefaultPilotConfig()
	if err != nil {
		return policy.PilotConfig{}, fmt.Errorf("posta service: load pilot defaults: %w", err)
	}
	if override.MaxEnvelopeBytes > 0 {
		def.MaxEnvelopeBytes = override.MaxEnvelopeBytes
	}
	if override.MaxInvitationBytes > 0 {
		def.MaxInvitationBytes = override.MaxInvitationBytes
	}
	if override.DefaultTtlSec > 0 {
		def.DefaultTtlSec = override.DefaultTtlSec
	}
	if override.MaxTtlSec > 0 {
		def.MaxTtlSec = override.MaxTtlSec
	}
	if override.MaxClockSkewSec > 0 {
		def.MaxClockSkewSec = override.MaxClockSkewSec
	}
	if override.ContactCap > 0 {
		def.ContactCap = override.ContactCap
	}
	if override.ContactReserved > 0 {
		def.ContactReserved = override.ContactReserved
	}
	if override.GlobalCap > 0 {
		def.GlobalCap = override.GlobalCap
	}
	if override.GlobalReserved > 0 {
		def.GlobalReserved = override.GlobalReserved
	}
	if override.ScanBatchLimit > 0 {
		def.ScanBatchLimit = override.ScanBatchLimit
	}
	if override.ReconcileIntervalSec > 0 {
		def.ReconcileIntervalSec = override.ReconcileIntervalSec
	}
	if override.MinRetryBackoffSec > 0 {
		def.MinRetryBackoffSec = override.MinRetryBackoffSec
	}
	if override.MaxRetryBackoffSec > 0 {
		def.MaxRetryBackoffSec = override.MaxRetryBackoffSec
	}
	if override.MaxTrustAgeSec > 0 {
		def.MaxTrustAgeSec = override.MaxTrustAgeSec
	}
	return def, nil
}

func deterministicOperationID(envDigest, workflowKind, inputDigestsHash, policyRev string) string {
	d := sha256Domain("nectere/posta/op-id/v1", envDigest, workflowKind, inputDigestsHash, policyRev)
	return "op-" + strings.TrimPrefix(d, "sha256:")[:32]
}

func defaultResponseDecisionForState(state string) string {
	switch state {
	case policy.DecisionDeclined:
		return "decline"
	case policy.DecisionDeferred:
		return "defer"
	case policy.DecisionCountered:
		return "counter"
	case policy.DecisionAcceptedOffline, policy.DecisionAcceptedLive:
		return "accept"
	default:
		return "blocked"
	}
}

func isCommitDecisionTarget(state string) bool {
	return state == policy.DecisionAcceptedOffline || state == policy.DecisionAcceptedLive || state == policy.DecisionCountered
}

func isTerminalDecisionState(state string) bool {
	return state == policy.DecisionDeclined ||
		state == policy.DecisionAcceptedOffline ||
		state == policy.DecisionAcceptedLive ||
		state == policy.DecisionCountered ||
		state == policy.DecisionExpired ||
		state == policy.DecisionInvalidated
}

func mapDecisionDenyError(reason string) error {
	switch reason {
	case "feature_disabled":
		return ErrServiceDisabled
	case "human_actor_required":
		return ErrHumanActorRequired
	case "cas_revision_mismatch":
		return ErrCASMismatch
	case "terminal_state_locked":
		return ErrTerminalState
	case "illegal_state_transition":
		return ErrIllegalTransition
	case "review_only_mode":
		return ErrReviewOnlyMode
	case "key_locked":
		return ErrKeyLocked
	case "needs_trust_refresh":
		return ErrNeedsTrustRefresh
	case "key_revoked_or_untrusted":
		return ErrTrustBlocked
	case "duplicate_logical_request":
		return ErrDuplicateLogicalReq
	case "request_id_conflict":
		return fmt.Errorf("%w: %s", ErrConflict, reason)
	case "expired":
		return libposta.ErrExpired
	default:
		return fmt.Errorf("%w: %s", ErrPolicyDenied, reason)
	}
}
