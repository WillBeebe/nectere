package posta

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"

	libposta "github.com/WillBeebe/posta"
	"github.com/WillBeebe/posta/keyring"

	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

// Config configures the opt-in managed local Posta service.
// Enabled defaults to false so upgrades never enable Posta silently.
type Config struct {
	// Enabled must be explicitly set true by the operator. Default is false.
	Enabled bool

	// SpoolDir is the dedicated private (0700) spool directory for this operator.
	// Must NOT be a legacy posta.Mailbox directory.
	SpoolDir string

	// DBPath overrides the SQLite WAL file path (default: <SpoolDir>/posta.sqlite).
	DBPath string

	// KeyringDir overrides the managed keyring dir (default: <SpoolDir>/keyring).
	KeyringDir string

	// CheckpointPath is the external rollback-detection checkpoint for the managed
	// keyring. MUST reside outside SpoolDir and KeyringDir.
	CheckpointPath string

	// ServiceCheckpointPath is the external rollback checkpoint for SQLite/spool
	// state (default: <CheckpointPath>.service.json). MUST reside outside SpoolDir.
	ServiceCheckpointPath string

	// LocalIdentityID and LocalIdentityPub identify the local recipient.
	LocalIdentityID  string
	LocalIdentityPub libposta.PublicIdentity

	// Keys supplies local private keys when unlocked (may be nil for locked/transport-only mode).
	Keys KeyProvider

	// Clock optionally overrides UTC wall clock for deterministic tests.
	Clock func() time.Time

	// Pilot optionally overrides Fari pilot defaults (zero fields fall back to pilot defaults).
	Pilot policy.PilotConfig

	// RecipientGraceWindow enables explicit bounded decryption grace for retired
	// local recipient keys (0 disables grace).
	RecipientGraceWindow time.Duration

	// ReviewCopyTTL bounds lifetime of the short-lived sealed local review copy
	// (default 15m, always capped at the invitation's effective expiry).
	ReviewCopyTTL time.Duration

	// TombstoneRetentionWindow overrides retention duration for replay claims and
	// tombstones (default: MaxTTL + MaxRetryBackoff + 2*MaxClockSkew).
	TombstoneRetentionWindow time.Duration

	// ReviewOnlyMode forces startup into backup-restore review-only mode.
	ReviewOnlyMode bool

	// Logger receives strictly redacted event notifications.
	Logger RedactedLogger
}

// ServiceStatus summarizes current operational posture without leaking plaintext.
type ServiceStatus struct {
	Enabled             bool            `json:"enabled"`
	KeyLocked           bool            `json:"key_locked"`
	ReviewOnlyMode      bool            `json:"review_only_mode"`
	ReviewOnlyReason    string          `json:"review_only_reason,omitempty"`
	ClockRollbackPaused bool            `json:"clock_rollback_paused"`
	LocalIdentityID     string          `json:"local_identity_id,omitempty"`
	SpoolID             string          `json:"spool_id"`
	StateSeq            int64           `json:"state_seq"`
	HighWaterTime       time.Time       `json:"high_water_time"`
	LastReconcileAt     time.Time       `json:"last_reconcile_at,omitempty"`
	Metrics             MetricsSnapshot `json:"metrics"`
}

// InboxItem holds non-plaintext metadata for an admitted sealed invitation.
type InboxItem struct {
	EnvelopeID           string    `json:"envelope_id"`
	EnvelopeDigest       string    `json:"envelope_digest"`
	FileSHA256           string    `json:"file_sha256"`
	ByteLength           int64     `json:"byte_length"`
	SenderID             string    `json:"sender_id"`
	SenderFingerprint    string    `json:"sender_fingerprint"`
	SenderKeyGen         uint64    `json:"sender_key_gen"`
	RecipientID          string    `json:"recipient_id"`
	RecipientFingerprint string    `json:"recipient_fingerprint"`
	RecipientKeyGen      uint64    `json:"recipient_key_gen"`
	State                string    `json:"state"`
	Revision             int64     `json:"revision"`
	Profile              string    `json:"profile,omitempty"`
	RouteTarget          string    `json:"route_target,omitempty"`
	ManualReadableOnly   bool      `json:"manual_readable_only"`
	LogicalOpenCount     int64     `json:"logical_open_count"`
	LastRequestID        string    `json:"last_request_id,omitempty"`
	OperationID          string    `json:"operation_id,omitempty"`
	ReplyIntentID        string    `json:"reply_intent_id,omitempty"`
	UsedReservedHeadroom bool      `json:"used_reserved_headroom"`
	NeedsTrustRefresh    bool      `json:"needs_trust_refresh"`
	CreatedAt            time.Time `json:"created_at"`
	ExpiresAt            time.Time `json:"expires_at"`
	EffectiveExpiresAt   time.Time `json:"effective_expires_at"`
	AdmittedAt           time.Time `json:"admitted_at"`
	OpenedAt             time.Time `json:"opened_at,omitempty"`
	DecidedAt            time.Time `json:"decided_at,omitempty"`
	HasActiveReviewCopy  bool      `json:"has_active_review_copy"`
	ReviewCopyExpiresAt  time.Time `json:"review_copy_expires_at,omitempty"`
}

// ListInboxFilter filters inbox queries without decrypting any envelopes.
type ListInboxFilter struct {
	SenderID        string
	States          []string
	IncludeTerminal bool
	Limit           int
}

// OpenRequest requests human-only transactional consuming open (or subsequent
// authorized viewing from the sealed local review copy).
type OpenRequest struct {
	EnvelopeID       string
	ActorIsHuman     bool
	ExpectedRevision *int64
	RequestID        string
	ReviewTTL        time.Duration
}

// OpenResult returns the in-memory decrypted invitation alongside routing and
// consumption metadata. Plaintext is never persisted to SQLite, WAL, or logs.
type OpenResult struct {
	Item                InboxItem                  `json:"item"`
	Opened              *libposta.OpenedInvitation `json:"opened"`
	DecodedProfile      *libposta.DecodedProfile   `json:"decoded_profile,omitempty"`
	Route               policy.ProfileRouteOut     `json:"route"`
	ConsumedOriginal    bool                       `json:"consumed_original"`
	FromReviewCopy      bool                       `json:"from_review_copy"`
	ReviewCopyExpiresAt time.Time                  `json:"review_copy_expires_at"`
}

// OperationBinding binds an approved continuation to verified inputs, local
// policy revision, and a stable idempotent operation ID.
type OperationBinding struct {
	OperationID        string `json:"operation_id"`
	WorkflowKind       string `json:"workflow_kind"`
	InputDigestsHash   string `json:"input_digests_hash"`
	PolicyRevision     string `json:"policy_revision"`
	ContinuationTarget string `json:"continuation_target,omitempty"`
}

// ContinuationOperation is the durable idempotency and reconciliation record
// for an accepted continuation workflow.
type ContinuationOperation struct {
	OperationID        string    `json:"operation_id"`
	InboxEnvelopeID    string    `json:"inbox_envelope_id"`
	LogicalRequestKey  string    `json:"logical_request_key"`
	WorkflowKind       string    `json:"workflow_kind"`
	InputDigestsHash   string    `json:"input_digests_hash"`
	PolicyRevision     string    `json:"policy_revision"`
	ContinuationTarget string    `json:"continuation_target,omitempty"`
	State              string    `json:"state"`
	ExternalLedgerRef  string    `json:"external_ledger_ref,omitempty"`
	CreatedAt          time.Time `json:"created_at"`
	UpdatedAt          time.Time `json:"updated_at"`
	ExpiresAt          time.Time `json:"expires_at"`
}

// ReplyIntentInput describes an optional outgoing signed reply to persist and
// optionally seal/queue atomically in the same transaction as the CAS decision.
type ReplyIntentInput struct {
	RouteID                string
	Decision               string
	EvidenceDigest         string
	ProposalDigest         string
	PreviousProposalDigest string
	Summary                string // Used ONLY to seal an encrypted response.v1 outbox envelope; never persisted in SQLite.
	WorkRef                string // Used ONLY inside encrypted response.v1 outbox envelope; never persisted in SQLite.
	ReplyExpiresAt         time.Time
	ReplyPolicyEnabled     bool
	EnqueueImmediately     bool
}

// ReplyIntent is the non-plaintext durable record of an outgoing reply intent.
type ReplyIntent struct {
	IntentID               string    `json:"intent_id"`
	InboxEnvelopeID        string    `json:"inbox_envelope_id"`
	TargetContactID        string    `json:"target_contact_id"`
	RouteID                string    `json:"route_id"`
	Decision               string    `json:"decision"`
	Revision               int64     `json:"revision"`
	OriginalEnvelopeDigest string    `json:"original_envelope_digest"`
	EvidenceDigest         string    `json:"evidence_digest,omitempty"`
	ProposalDigest         string    `json:"proposal_digest,omitempty"`
	ExpiresAt              time.Time `json:"expires_at"`
	OutboxID               string    `json:"outbox_id,omitempty"`
	State                  string    `json:"state"`
	CreatedAt              time.Time `json:"created_at"`
}

// DecisionRequest performs a compare-and-swap operator decision on an inbox item.
type DecisionRequest struct {
	EnvelopeID       string
	TargetState      string
	ExpectedRevision int64
	RequestID        string
	ActorIsHuman     bool
	OperationBinding *OperationBinding
	ReplyIntent      *ReplyIntentInput
}

// DecisionResult reports the committed CAS decision and atomic side effects.
type DecisionResult struct {
	Item             InboxItem              `json:"item"`
	IdempotentReplay bool                   `json:"idempotent_replay"`
	Operation        *ContinuationOperation `json:"operation,omitempty"`
	ReplyIntent      *ReplyIntent           `json:"reply_intent,omitempty"`
	OutboxItem       *OutboxItem            `json:"outbox_item,omitempty"`
	Reason           string                 `json:"reason"`
}

// Service owns Nectere's local managed Posta spool, SQLite WAL state, contact
// book, managed keyring, outbox, admission gate, and reconciler.
type Service struct {
	mu                       sync.Mutex
	closed                   bool
	enabled                  bool
	spoolDir                 string
	dbPath                   string
	keyringDir               string
	checkpointPath           string
	serviceCheckpointPath    string
	localIdentityID          string
	localIdentityPub         libposta.PublicIdentity
	keys                     KeyProvider
	clock                    func() time.Time
	pilot                    policy.PilotConfig
	recipientGraceWindow     time.Duration
	reviewCopyTTL            time.Duration
	tombstoneRetentionWindow time.Duration
	logger                   RedactedLogger
	db                       *sql.DB
	keyring                  *keyring.Store
	keyringRollbackErr       error
	metrics                  *metricsRegistry
	crashHook                func(point string) error // test-only seam
}

// OpenService initializes or opens the managed Posta service.
// It refuses to share a legacy posta.Mailbox directory, enforces 0700 spool
// permissions, opens SQLite in WAL mode, verifies external rollback checkpoints,
// and enters review-only mode automatically if a restored older backup is detected.
func OpenService(cfg Config) (*Service, error) {
	if strings.TrimSpace(cfg.SpoolDir) == "" {
		return nil, fmt.Errorf("%w: SpoolDir is required", ErrInvalidConfig)
	}
	if strings.TrimSpace(cfg.CheckpointPath) == "" {
		return nil, fmt.Errorf("%w: external CheckpointPath is required", ErrInvalidConfig)
	}

	absSpool, err := filepath.Abs(cfg.SpoolDir)
	if err != nil {
		return nil, fmt.Errorf("%w: resolve SpoolDir: %v", ErrInvalidConfig, err)
	}
	dbPath := cfg.DBPath
	if strings.TrimSpace(dbPath) == "" {
		dbPath = filepath.Join(absSpool, defaultDBFileName)
	}
	keyringDir := cfg.KeyringDir
	if strings.TrimSpace(keyringDir) == "" {
		keyringDir = filepath.Join(absSpool, keyringDirName)
	}
	svcCPPath := cfg.ServiceCheckpointPath
	if strings.TrimSpace(svcCPPath) == "" {
		svcCPPath = cfg.CheckpointPath + ".service.json"
	}

	if err := verifyPathOutside(absSpool, cfg.CheckpointPath); err != nil {
		return nil, err
	}
	if err := verifyPathOutside(keyringDir, cfg.CheckpointPath); err != nil {
		return nil, err
	}
	if err := verifyPathOutside(absSpool, svcCPPath); err != nil {
		return nil, err
	}
	if err := verifyPathOutside(keyringDir, svcCPPath); err != nil {
		return nil, err
	}

	pilot, err := resolvePilotConfig(cfg.Pilot)
	if err != nil {
		return nil, err
	}

	clockFn := cfg.Clock
	if clockFn == nil {
		clockFn = func() time.Time { return time.Now().UTC() }
	}
	now := clockFn().UTC()

	spoolID, err := initManagedSpool(absSpool, now)
	if err != nil {
		return nil, err
	}

	// Open managed keyring. If rollback is detected from a backup restore, keep
	// opening in forced review-only mode so the operator can inspect and reconcile.
	krOpts := keyring.Options{
		Clock:              clockFn,
		DefaultMaxTrustAge: time.Duration(pilot.MaxTrustAgeSec) * time.Second,
	}
	kr, krErr := keyring.Open(keyringDir, cfg.CheckpointPath, krOpts)
	var keyringRollbackErr error
	if krErr != nil {
		if errors.Is(krErr, keyring.ErrRollbackDetected) {
			keyringRollbackErr = krErr
		} else {
			return nil, krErr
		}
	}

	db, err := openSQLiteWAL(dbPath)
	if err != nil {
		return nil, err
	}

	reviewTTL := cfg.ReviewCopyTTL
	if reviewTTL <= 0 {
		reviewTTL = defaultReviewCopyTTL
	}
	tombstoneWin := cfg.TombstoneRetentionWindow
	if tombstoneWin <= 0 {
		tombstoneWin = time.Duration(pilot.MaxTtlSec+pilot.MaxRetryBackoffSec+2*pilot.MaxClockSkewSec) * time.Second
	}

	localID := cfg.LocalIdentityID
	localPub := cfg.LocalIdentityPub
	if localID == "" && localPub.ID != "" {
		localID = localPub.ID
	}
	if localPub.ID == "" && cfg.Keys != nil {
		if priv, pErr := cfg.Keys.ActivePrivateIdentity(); pErr == nil && priv != nil {
			localPub = priv.Public
			if localID == "" {
				localID = priv.ID
			}
		}
	}

	svc := &Service{
		enabled:                  cfg.Enabled,
		spoolDir:                 absSpool,
		dbPath:                   dbPath,
		keyringDir:               keyringDir,
		checkpointPath:           cfg.CheckpointPath,
		serviceCheckpointPath:    svcCPPath,
		localIdentityID:          localID,
		localIdentityPub:         localPub,
		keys:                     cfg.Keys,
		clock:                    clockFn,
		pilot:                    pilot,
		recipientGraceWindow:     cfg.RecipientGraceWindow,
		reviewCopyTTL:            reviewTTL,
		tombstoneRetentionWindow: tombstoneWin,
		logger:                   cfg.Logger,
		db:                       db,
		keyring:                  kr,
		keyringRollbackErr:       keyringRollbackErr,
		metrics:                  newMetricsRegistry(cfg.Enabled),
	}

	if err := svc.initAndReconcileMeta(context.Background(), spoolID, cfg.ReviewOnlyMode, now); err != nil {
		_ = db.Close()
		return nil, err
	}
	_, _ = svc.RefreshMetrics(context.Background())
	return svc, nil
}

// Close closes the underlying SQLite connection cleanly.
func (s *Service) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

// Enabled reports whether the opt-in Posta service is enabled.
func (s *Service) Enabled() bool { return s.enabled }

// Keyring returns the underlying managed Posta keyring store (nil if keyring
// rollback forced review-only mode).
func (s *Service) Keyring() *keyring.Store { return s.keyring }

// SpoolDir returns the cleaned absolute path to the private managed spool.
func (s *Service) SpoolDir() string { return s.spoolDir }

// PilotConfig returns the active effective pilot limits.
func (s *Service) PilotConfig() policy.PilotConfig { return s.pilot }

// Status returns current service posture, rollback/review-only flags, and metrics.
func (s *Service) Status(ctx context.Context) (ServiceStatus, error) {
	if err := s.ensureOpen(); err != nil {
		return ServiceStatus{}, err
	}
	meta, err := readServiceMetaDB(ctx, s.db)
	if err != nil {
		return ServiceStatus{}, err
	}
	snap, err := s.RefreshMetrics(ctx)
	if err != nil {
		return ServiceStatus{}, err
	}
	reason := meta.ReviewOnlyReason
	if s.keyringRollbackErr != nil && reason == "" {
		reason = "keyring_rollback_detected"
	}
	return ServiceStatus{
		Enabled:             s.enabled,
		KeyLocked:           s.isKeyLocked(),
		ReviewOnlyMode:      meta.ReviewOnlyMode || s.keyringRollbackErr != nil,
		ReviewOnlyReason:    reason,
		ClockRollbackPaused: meta.ClockRollbackPaused,
		LocalIdentityID:     s.localIdentityID,
		SpoolID:             meta.SpoolID,
		StateSeq:            meta.StateSeq,
		HighWaterTime:       timeFromUnixOrZero(meta.HighWaterSec),
		LastReconcileAt:     timeFromUnixOrZero(meta.LastReconcileSec),
		Metrics:             snap,
	}, nil
}

// OpenInvitation executes the single-transaction consuming open via stateless
// posta.Open (committing unique ID+digest replay claims, inbox revision, and a
// short-lived recipient-sealed Posta review copy in ONE SQLite transaction) or
// serves subsequent authorized views strictly from the sealed local review copy
// without ever re-importing the original envelope or writing plaintext to disk.
func (s *Service) OpenInvitation(ctx context.Context, req OpenRequest) (OpenResult, error) {
	if err := s.ensureOpen(); err != nil {
		return OpenResult{}, err
	}
	if !s.enabled {
		s.metrics.incDenied("feature_disabled")
		return OpenResult{}, ErrServiceDisabled
	}
	if err := validateSafeID(req.EnvelopeID); err != nil {
		return OpenResult{}, fmt.Errorf("%w: envelope_id: %v", ErrInvalidConfig, err)
	}
	if err := validateBoundedRequestID(req.RequestID); err != nil {
		return OpenResult{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if !req.ActorIsHuman {
		s.metrics.incDenied("human_actor_required")
		return OpenResult{}, ErrHumanActorRequired
	}
	if s.isKeyLocked() {
		s.metrics.incDenied("key_locked")
		return OpenResult{}, ErrKeyLocked
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	nowSec := now.Unix()
	skew := time.Duration(s.pilot.MaxClockSkewSec) * time.Second
	if skew <= 0 {
		skew = policy.DefaultClockSkew
	}

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return OpenResult{}, err
	}
	defer func() { _ = tx.Rollback() }()

	clockRollback, meta, err := checkAndRecordClockTx(ctx, tx, nowSec)
	if err != nil {
		return OpenResult{}, err
	}
	if clockRollback {
		_ = tx.Commit()
		s.metrics.incDenied("clock_rollback")
		return OpenResult{}, ErrClockRollback
	}

	item, spoolRel, err := getInboxItemWithPathTx(ctx, tx, req.EnvelopeID, nowSec)
	if err != nil {
		return OpenResult{}, err
	}

	// Re-verify sender and recipient trust & freshness on open.
	senderPub, keyRevokedOrUntrusted, needsTrustRefresh, trustReason := s.evaluateTrustForOpen(item, now)
	if keyRevokedOrUntrusted {
		s.metrics.incDenied(trustReason)
		return OpenResult{}, fmt.Errorf("%w: %s", ErrTrustBlocked, trustReason)
	}
	if needsTrustRefresh {
		s.metrics.incDenied("needs_trust_refresh")
		return OpenResult{}, ErrNeedsTrustRefresh
	}

	// Case 1: Already logically consumed -> read ONLY from sealed local review copy!
	if item.LogicalOpenCount > 0 {
		if item.State == policy.DecisionOpenedReview {
			if nowSec >= item.EffectiveExpiresAt.Unix() {
				s.metrics.incDenied("expired")
				return OpenResult{}, libposta.ErrExpired
			}
			res, rErr := s.openFromReviewCopyTx(ctx, tx, item, now, skew)
			if rErr != nil {
				if errors.Is(rErr, ErrReviewCopyExpired) {
					_ = tx.Commit()
				}
				return OpenResult{}, rErr
			}
			if err := tx.Commit(); err != nil {
				return OpenResult{}, err
			}
			s.metrics.incOpened(true)
			return res, nil
		}

		if item.State == policy.DecisionDeferred {
			expRev := item.Revision
			if req.ExpectedRevision != nil {
				expRev = *req.ExpectedRevision
			}
			decOut, fErr := policy.TryEvalDecisionTransition(policy.DecisionTransitionIn{
				CurrentState:          item.State,
				TargetState:           policy.DecisionOpenedReview,
				ExpectedRevision:      expRev,
				CurrentRevision:       item.Revision,
				RequestId:             req.RequestID,
				LastRequestId:         item.LastRequestID,
				ActorIsHuman:          req.ActorIsHuman,
				ServiceEnabled:        s.enabled,
				ReviewOnlyMode:        meta.ReviewOnlyMode || s.keyringRollbackErr != nil,
				KeyRevokedOrUntrusted: keyRevokedOrUntrusted,
				NeedsTrustRefresh:     needsTrustRefresh,
				KeyLocked:             s.isKeyLocked(),
				NowSec:                nowSec,
				ExpiresAtSec:          item.EffectiveExpiresAt.Unix(),
			})
			if fErr != nil {
				return OpenResult{}, fErr
			}
			if !decOut.Allowed {
				s.metrics.incDenied(decOut.Reason)
				return OpenResult{}, mapDecisionDenyError(decOut.Reason)
			}

			res, rErr := s.openFromReviewCopyTx(ctx, tx, item, now, skew)
			if rErr != nil {
				if errors.Is(rErr, ErrReviewCopyExpired) {
					_ = tx.Commit()
				}
				return OpenResult{}, rErr
			}
			upd, err := tx.ExecContext(ctx, `
				UPDATE inbox_items
				SET state = ?, revision = ?, last_request_id = ?
				WHERE envelope_id = ? AND revision = ?
			`, decOut.NextState, decOut.NextRevision, req.RequestID, item.EnvelopeID, item.Revision)
			if err != nil {
				return OpenResult{}, err
			}
			if n, err := upd.RowsAffected(); err != nil {
				return OpenResult{}, err
			} else if n != 1 {
				return OpenResult{}, ErrCASMismatch
			}
			// Reopened items return to the short review window.
			reviewExp := s.reviewCopyExpiry(req.ReviewTTL, now, item.EffectiveExpiresAt)
			if err := setReviewCopyExpiryTx(ctx, tx, item.EnvelopeID, reviewExp, nowSec); err != nil {
				return OpenResult{}, err
			}
			updatedMeta, err := advanceMetaTx(ctx, tx, nowSec)
			if err != nil {
				return OpenResult{}, err
			}
			if err := tx.Commit(); err != nil {
				return OpenResult{}, err
			}
			s.syncCheckpointBestEffort(updatedMeta, nowSec)
			res.Item.State = decOut.NextState
			res.Item.Revision = decOut.NextRevision
			res.Item.LastRequestID = req.RequestID
			res.Item.ReviewCopyExpiresAt = reviewExp
			res.ReviewCopyExpiresAt = reviewExp
			s.metrics.incDecision(policy.DecisionOpenedReview)
			return res, nil
		}

		// Terminal state.
		s.metrics.incDenied("terminal_state_locked")
		return OpenResult{}, ErrTerminalState
	}

	// Case 2: First logical consumption (received or deferred-before-open).
	expRev := item.Revision
	if req.ExpectedRevision != nil {
		expRev = *req.ExpectedRevision
	}
	decOut, fErr := policy.TryEvalDecisionTransition(policy.DecisionTransitionIn{
		CurrentState:          item.State,
		TargetState:           policy.DecisionOpenedReview,
		ExpectedRevision:      expRev,
		CurrentRevision:       item.Revision,
		RequestId:             req.RequestID,
		LastRequestId:         item.LastRequestID,
		ActorIsHuman:          req.ActorIsHuman,
		ServiceEnabled:        s.enabled,
		ReviewOnlyMode:        meta.ReviewOnlyMode || s.keyringRollbackErr != nil,
		KeyRevokedOrUntrusted: keyRevokedOrUntrusted,
		NeedsTrustRefresh:     needsTrustRefresh,
		KeyLocked:             s.isKeyLocked(),
		NowSec:                nowSec,
		ExpiresAtSec:          item.EffectiveExpiresAt.Unix(),
	})
	if fErr != nil {
		return OpenResult{}, fErr
	}
	if !decOut.Allowed {
		s.metrics.incDenied(decOut.Reason)
		return OpenResult{}, mapDecisionDenyError(decOut.Reason)
	}

	// Defense-in-depth check: ensure neither ID nor digest is already in replay_claims.
	var existingReplay int
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM replay_claims WHERE envelope_id = ? OR envelope_digest = ?
	`, item.EnvelopeID, item.EnvelopeDigest).Scan(&existingReplay); err != nil {
		return OpenResult{}, err
	}
	if existingReplay > 0 {
		s.metrics.incDenied("replay_suppressed")
		return OpenResult{}, libposta.ErrReplay
	}

	// Read and verify the sealed original spool file without mutating replay state.
	raw, err := readBoundedRegularFile(filepath.Join(s.spoolDir, spoolRel), s.pilot.MaxEnvelopeBytes)
	if err != nil {
		return OpenResult{}, fmt.Errorf("%w: %v", ErrCorruptSpoolFile, err)
	}
	if subtle.ConstantTimeCompare([]byte(libposta.BytesSHA256(raw)), []byte(item.FileSHA256)) != 1 {
		return OpenResult{}, fmt.Errorf("%w: incoming file_sha256 mismatch", ErrCorruptSpoolFile)
	}
	env, err := libposta.UnmarshalEnvelopeBounded(raw, int(s.pilot.MaxEnvelopeBytes))
	if err != nil {
		s.metrics.incDenied("invalid_schema")
		return OpenResult{}, err
	}
	envDigest, err := env.Digest()
	if err != nil || subtle.ConstantTimeCompare([]byte(envDigest), []byte(item.EnvelopeDigest)) != 1 {
		return OpenResult{}, fmt.Errorf("%w: incoming envelope_digest mismatch", ErrCorruptSpoolFile)
	}

	recipPriv, err := s.getRecipientPrivateKey(item.RecipientID, item.RecipientFingerprint)
	if err != nil {
		if errors.Is(err, ErrKeyLocked) {
			s.metrics.incDenied("key_locked")
		}
		return OpenResult{}, err
	}

	// Stateless Posta Open: if decryption, signature, invitation schema, or
	// no-transcript rules fail, we rollback and consume ZERO replay slots.
	opened, err := libposta.Open(env, recipPriv, senderPub, libposta.OpenOptions{
		Now:          now,
		MaxClockSkew: skew,
	})
	if err != nil {
		s.metrics.incDenied("decryption_failed")
		return OpenResult{}, err
	}

	// Validate allowlisted workflow profile (legacy unprofiled remains manually readable).
	var decoded *libposta.DecodedProfile
	profileTag := "legacy"
	if opened.Invitation.Constraints != nil && opened.Invitation.Constraints["profile"] != "" {
		decoded, err = libposta.DecodeProfile(opened.Invitation)
		if err != nil {
			s.metrics.incDenied("unknown_profile_or_version")
			return OpenResult{}, err
		}
		profileTag = decoded.Profile
	}
	routeOut, err := evaluateProfileRoute(opened.Invitation, decoded, false, false)
	if err != nil {
		return OpenResult{}, err
	}
	if !routeOut.Routable && !routeOut.ManualReadableOnly {
		s.metrics.incDenied(routeOut.Reason)
		return OpenResult{}, fmt.Errorf("%w: %s", ErrPolicyDenied, routeOut.Reason)
	}

	// Compute tightest effective expiry across envelope and profile deadlines.
	effExp, err := libposta.EffectiveExpiry(opened.ExpiresAt, opened.Invitation)
	if err != nil {
		s.metrics.incDenied("invalid_ttl")
		return OpenResult{}, err
	}
	fariExp, err := policy.TryEvalEffectiveExpiry(opened.ExpiresAt.Unix(), effExp.Unix(), 0, 0, 0)
	if err != nil {
		return OpenResult{}, err
	}
	if !fariExp.Valid {
		s.metrics.incDenied("invalid_ttl")
		return OpenResult{}, fmt.Errorf("%w: %s", ErrPolicyDenied, fariExp.Reason)
	}
	finalEffExp := time.Unix(fariExp.EffectiveExpiresAtSec, 0).UTC()
	if !now.Before(finalEffExp) {
		s.metrics.incDenied("expired")
		return OpenResult{}, libposta.ErrExpired
	}

	// Seal short-lived local review copy using existing Posta APIs so ZERO
	// plaintext ever touches SQLite, WAL, SHM, logs, or metrics.
	sealPriv := recipPriv
	if activePriv, aErr := s.getActivePrivateKey(); aErr == nil && activePriv != nil {
		sealPriv = activePriv
	}
	reviewExp := s.reviewCopyExpiry(req.ReviewTTL, now, finalEffExp)
	if !reviewExp.After(now) {
		s.metrics.incDenied("expired")
		return OpenResult{}, libposta.ErrExpired
	}

	reviewEnvID, err := randomHexID("rev-", 12)
	if err != nil {
		return OpenResult{}, err
	}
	reviewEnv, err := libposta.Seal(sealPriv, sealPriv.Public, opened.Invitation, libposta.SealOptions{
		EnvelopeID: reviewEnvID,
		Now:        now,
		// Sealed for the full effective lifetime; the row's expires_at_sec enforces the
		// short review window, so deferring can extend it without re-sealing.
		ExpiresAt: finalEffExp,
	})
	if err != nil {
		return OpenResult{}, fmt.Errorf("posta open: seal local review copy: %w", err)
	}
	reviewBytes, err := libposta.MarshalEnvelope(reviewEnv)
	if err != nil {
		return OpenResult{}, fmt.Errorf("posta open: marshal local review copy: %w", err)
	}
	reviewSHA := libposta.BytesSHA256(reviewBytes)

	// Domain-separated hashes only — zero plaintext stored in SQLite.
	invIDDigest := sha256Domain("nectere/posta/inv-id/v1", opened.Invitation.InvitationID)
	logicalReqKey := computeLogicalRequestKey(item.SenderID, profileTag, opened.Invitation, decoded)
	retainUntil := s.tombstoneRetainUntil(nowSec, opened.ExpiresAt.Unix())

	if err := s.triggerCrash("open_before_tx_commit"); err != nil {
		return OpenResult{}, err
	}

	// SINGLE ATOMIC TRANSACTION: replay claims + sealed review copy + inbox revision.
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO replay_claims (envelope_id, envelope_digest, claimed_at_sec, expires_at_sec, retain_until_sec)
		VALUES (?, ?, ?, ?, ?)
	`, item.EnvelopeID, item.EnvelopeDigest, nowSec, opened.ExpiresAt.Unix(), retainUntil); err != nil {
		return OpenResult{}, fmt.Errorf("%w: replay claim conflict: %v", libposta.ErrReplay, err)
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO local_review_copies (
			envelope_id, review_envelope_id, recipient_fingerprint,
			sealed_envelope_json, sealed_sha256, created_at_sec, expires_at_sec
		) VALUES (?, ?, ?, ?, ?, ?, ?)
	`, item.EnvelopeID, reviewEnvID, sealPriv.Public.Fingerprint, string(reviewBytes), reviewSHA, nowSec, reviewExp.Unix()); err != nil {
		return OpenResult{}, fmt.Errorf("posta open: store local review copy: %w", err)
	}

	res, err := tx.ExecContext(ctx, `
		UPDATE inbox_items
		SET state = ?, revision = ?, profile = ?, route_target = ?,
		    manual_readable_only = ?, logical_open_count = 1,
		    logical_request_key = ?, invitation_id_digest = ?, last_request_id = ?,
		    effective_expires_at_sec = ?, opened_at_sec = ?, needs_trust_refresh = 0
		WHERE envelope_id = ? AND revision = ? AND logical_open_count = 0
	`,
		decOut.NextState, decOut.NextRevision, profileTag, routeOut.RouteTarget,
		boolToInt(routeOut.ManualReadableOnly),
		logicalReqKey, invIDDigest, req.RequestID,
		finalEffExp.Unix(), nowSec,
		item.EnvelopeID, item.Revision,
	)
	if err != nil {
		return OpenResult{}, fmt.Errorf("posta open: update inbox_item: %w", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return OpenResult{}, ErrCASMismatch
	}

	updatedMeta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return OpenResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return OpenResult{}, fmt.Errorf("posta open: commit: %w", err)
	}

	if err := s.triggerCrash("open_after_tx_commit_before_checkpoint"); err != nil {
		return OpenResult{}, err
	}
	s.syncCheckpointBestEffort(updatedMeta, nowSec)

	item.State = decOut.NextState
	item.Revision = decOut.NextRevision
	item.Profile = profileTag
	item.RouteTarget = routeOut.RouteTarget
	item.ManualReadableOnly = routeOut.ManualReadableOnly
	item.LogicalOpenCount = 1
	item.LastRequestID = req.RequestID
	item.EffectiveExpiresAt = finalEffExp
	item.OpenedAt = now
	item.NeedsTrustRefresh = false
	item.HasActiveReviewCopy = true
	item.ReviewCopyExpiresAt = reviewExp

	s.metrics.incOpened(false)
	s.metrics.incDecision(policy.DecisionOpenedReview)
	s.logRedacted("invitation_opened", "ok", map[string]string{
		"profile":      profileTag,
		"route_target": routeOut.RouteTarget,
	})

	return OpenResult{
		Item:                item,
		Opened:              opened,
		DecodedProfile:      decoded,
		Route:               routeOut,
		ConsumedOriginal:    true,
		FromReviewCopy:      false,
		ReviewCopyExpiresAt: reviewExp,
	}, nil
}

func (s *Service) openFromReviewCopyTx(ctx context.Context, tx *sql.Tx, item InboxItem, now time.Time, skew time.Duration) (OpenResult, error) {
	var recipFP, sealedJSON, sealedSHA string
	var expSec int64
	err := tx.QueryRowContext(ctx, `
		SELECT recipient_fingerprint, sealed_envelope_json, sealed_sha256, expires_at_sec
		FROM local_review_copies WHERE envelope_id = ?
	`, item.EnvelopeID).Scan(&recipFP, &sealedJSON, &sealedSHA, &expSec)
	if errors.Is(err, sql.ErrNoRows) {
		s.metrics.incDenied("review_copy_expired")
		return OpenResult{}, ErrReviewCopyExpired
	}
	if err != nil {
		return OpenResult{}, err
	}
	if now.Unix() >= expSec {
		_, _ = tx.ExecContext(ctx, `DELETE FROM local_review_copies WHERE envelope_id = ?`, item.EnvelopeID)
		s.metrics.incDenied("review_copy_expired")
		return OpenResult{}, ErrReviewCopyExpired
	}

	raw := []byte(sealedJSON)
	if subtle.ConstantTimeCompare([]byte(libposta.BytesSHA256(raw)), []byte(sealedSHA)) != 1 {
		return OpenResult{}, fmt.Errorf("%w: local review copy checksum mismatch", ErrCorruptSpoolFile)
	}
	reviewEnv, err := libposta.UnmarshalEnvelopeBounded(raw, int(s.pilot.MaxEnvelopeBytes))
	if err != nil {
		return OpenResult{}, err
	}
	sealPriv, err := s.getRecipientPrivateKey(reviewEnv.RecipientID, recipFP)
	if err != nil {
		if errors.Is(err, ErrKeyLocked) {
			s.metrics.incDenied("key_locked")
		}
		return OpenResult{}, err
	}

	openedCopy, err := libposta.Open(reviewEnv, sealPriv, sealPriv.Public, libposta.OpenOptions{
		Now:          now,
		MaxClockSkew: skew,
	})
	if err != nil {
		if errors.Is(err, libposta.ErrExpired) {
			_, _ = tx.ExecContext(ctx, `DELETE FROM local_review_copies WHERE envelope_id = ?`, item.EnvelopeID)
			s.metrics.incDenied("review_copy_expired")
			return OpenResult{}, ErrReviewCopyExpired
		}
		return OpenResult{}, err
	}

	// Restore original envelope metadata onto OpenedInvitation while preserving
	// the decrypted Invitation from the sealed local review copy.
	opened := &libposta.OpenedInvitation{
		EnvelopeID:     item.EnvelopeID,
		EnvelopeDigest: item.EnvelopeDigest,
		SenderID:       item.SenderID,
		RecipientID:    item.RecipientID,
		CreatedAt:      item.CreatedAt,
		ExpiresAt:      item.ExpiresAt,
		Invitation:     openedCopy.Invitation,
	}

	var decoded *libposta.DecodedProfile
	if opened.Invitation.Constraints != nil && opened.Invitation.Constraints["profile"] != "" {
		decoded, err = libposta.DecodeProfile(opened.Invitation)
		if err != nil {
			return OpenResult{}, err
		}
	}
	routeOut, err := evaluateProfileRoute(opened.Invitation, decoded, false, false)
	if err != nil {
		return OpenResult{}, err
	}

	reviewExp := time.Unix(expSec, 0).UTC()
	item.HasActiveReviewCopy = true
	item.ReviewCopyExpiresAt = reviewExp

	return OpenResult{
		Item:                item,
		Opened:              opened,
		DecodedProfile:      decoded,
		Route:               routeOut,
		ConsumedOriginal:    false,
		FromReviewCopy:      true,
		ReviewCopyExpiresAt: reviewExp,
	}, nil
}

// DecideInvitation commits a compare-and-swap operator decision alongside any
// continuation operation binding, outgoing reply intent (and optional sealed
// outbox reply), tombstone, and local review copy expiry in ONE SQLite tx.
func (s *Service) DecideInvitation(ctx context.Context, req DecisionRequest) (DecisionResult, error) {
	if err := s.ensureOpen(); err != nil {
		return DecisionResult{}, err
	}
	if !s.enabled {
		s.metrics.incDenied("feature_disabled")
		return DecisionResult{}, ErrServiceDisabled
	}
	if err := validateSafeID(req.EnvelopeID); err != nil {
		return DecisionResult{}, fmt.Errorf("%w: envelope_id: %v", ErrInvalidConfig, err)
	}
	if err := validateBoundedRequestID(req.RequestID); err != nil {
		return DecisionResult{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	nowSec := now.Unix()

	tx, err := beginImmediateTx(ctx, s.db)
	if err != nil {
		return DecisionResult{}, err
	}
	defer func() { _ = tx.Rollback() }()

	clockRollback, meta, err := checkAndRecordClockTx(ctx, tx, nowSec)
	if err != nil {
		return DecisionResult{}, err
	}
	if clockRollback {
		_ = tx.Commit()
		s.metrics.incDenied("clock_rollback")
		return DecisionResult{}, ErrClockRollback
	}

	item, _, err := getInboxItemWithPathTx(ctx, tx, req.EnvelopeID, nowSec)
	if err != nil {
		return DecisionResult{}, err
	}
	var logicalReqKey string
	if err := tx.QueryRowContext(ctx, `SELECT logical_request_key FROM inbox_items WHERE envelope_id = ?`, req.EnvelopeID).Scan(&logicalReqKey); err != nil {
		return DecisionResult{}, err
	}

	// Re-check trust/freshness for decision transitions.
	_, keyRevokedOrUntrusted, needsTrustRefresh, _ := s.evaluateTrustForOpen(item, now)

	// Detect duplicate logical request across distinct re-sealed envelopes.
	duplicateLogical := false
	if logicalReqKey != "" && isCommitDecisionTarget(req.TargetState) {
		var dupCnt int
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM continuation_operations
			WHERE logical_request_key = ? AND inbox_envelope_id != ? AND state != 'cancelled'
		`, logicalReqKey, req.EnvelopeID).Scan(&dupCnt); err != nil {
			return DecisionResult{}, err
		}
		duplicateLogical = dupCnt > 0
	}

	hasOpBinding := req.OperationBinding != nil &&
		strings.TrimSpace(req.OperationBinding.WorkflowKind) != "" &&
		strings.TrimSpace(req.OperationBinding.InputDigestsHash) != "" &&
		strings.TrimSpace(req.OperationBinding.PolicyRevision) != ""

	decOut, fErr := policy.TryEvalDecisionTransition(policy.DecisionTransitionIn{
		CurrentState:            item.State,
		TargetState:             req.TargetState,
		ExpectedRevision:        req.ExpectedRevision,
		CurrentRevision:         item.Revision,
		RequestId:               req.RequestID,
		LastRequestId:           item.LastRequestID,
		ActorIsHuman:            req.ActorIsHuman,
		ServiceEnabled:          s.enabled,
		ReviewOnlyMode:          meta.ReviewOnlyMode || s.keyringRollbackErr != nil,
		KeyRevokedOrUntrusted:   keyRevokedOrUntrusted,
		NeedsTrustRefresh:       needsTrustRefresh,
		KeyLocked:               s.isKeyLocked(),
		NowSec:                  nowSec,
		ExpiresAtSec:            item.EffectiveExpiresAt.Unix(),
		DuplicateLogicalRequest: duplicateLogical,
		HasOperationBinding:     hasOpBinding,
		HasReplyIntent:          req.ReplyIntent != nil,
	})
	if fErr != nil {
		return DecisionResult{}, fErr
	}

	if decOut.IdempotentReplay {
		out := DecisionResult{
			Item:             item,
			IdempotentReplay: true,
			Reason:           decOut.Reason,
		}
		if item.OperationID != "" {
			if op, oErr := getContinuationTx(ctx, tx, item.OperationID); oErr == nil {
				out.Operation = &op
			}
		}
		if item.ReplyIntentID != "" {
			if ri, rErr := getReplyIntentTx(ctx, tx, item.ReplyIntentID); rErr == nil {
				out.ReplyIntent = &ri
				if ri.OutboxID != "" {
					if ob, obErr := getOutboxByIDTx(ctx, tx, ri.OutboxID); obErr == nil {
						out.OutboxItem = &ob
					}
				}
			}
		}
		if err := tx.Commit(); err != nil {
			return DecisionResult{}, err
		}
		s.metrics.incContinuationReplay()
		return out, nil
	}

	if !decOut.Allowed {
		s.metrics.incDenied(decOut.Reason)
		return DecisionResult{Item: item, Reason: decOut.Reason}, mapDecisionDenyError(decOut.Reason)
	}

	// Block automatic/structured continuation of non-routable / unknown profiles.
	if isCommitDecisionTarget(decOut.NextState) && (item.RouteTarget == "reject" || item.RouteTarget == "") {
		s.metrics.incDenied("unknown_profile_or_version")
		return DecisionResult{Item: item, Reason: "unknown_profile_or_version"}, fmt.Errorf("%w: non-routable profile cannot continue", ErrPolicyDenied)
	}

	// Prepare continuation operation binding for commit targets.
	var opRecord *ContinuationOperation
	var opID string
	if isCommitDecisionTarget(decOut.NextState) && req.OperationBinding != nil {
		opID = strings.TrimSpace(req.OperationBinding.OperationID)
		if opID == "" {
			opID = deterministicOperationID(item.EnvelopeDigest, req.OperationBinding.WorkflowKind, req.OperationBinding.InputDigestsHash, req.OperationBinding.PolicyRevision)
		}
		opRecord = &ContinuationOperation{
			OperationID:        opID,
			InboxEnvelopeID:    item.EnvelopeID,
			LogicalRequestKey:  logicalReqKey,
			WorkflowKind:       req.OperationBinding.WorkflowKind,
			InputDigestsHash:   req.OperationBinding.InputDigestsHash,
			PolicyRevision:     req.OperationBinding.PolicyRevision,
			ContinuationTarget: req.OperationBinding.ContinuationTarget,
			State:              "pending",
			CreatedAt:          now,
			UpdatedAt:          now,
			ExpiresAt:          item.EffectiveExpiresAt,
		}
	}

	// Prepare optional reply intent (and optional sealed outbox reply) in the SAME tx.
	var replyRec *ReplyIntent
	var replyID string
	var preparedReplyOutbox *preparedOutbox
	if decOut.PersistReplyIntent && req.ReplyIntent != nil {
		ri := req.ReplyIntent
		routeID := ri.RouteID
		if routeID == "" {
			resolved, rErr := s.resolveReplyRouteTx(ctx, tx, item.SenderID, "")
			if rErr != nil {
				return DecisionResult{}, rErr
			}
			routeID = resolved.RouteID
		}
		replyExp := ri.ReplyExpiresAt.UTC()
		if replyExp.IsZero() {
			replyExp = item.EffectiveExpiresAt
		}
		if replyExp.After(item.EffectiveExpiresAt) {
			s.metrics.incDenied("reply_extends_expiry")
			return DecisionResult{}, fmt.Errorf("%w: reply cannot extend parent expiry", ErrPolicyDenied)
		}
		replyDecision := ri.Decision
		if replyDecision == "" {
			replyDecision = defaultResponseDecisionForState(decOut.NextState)
		}

		replyID, err = randomHexID("rep-", 12)
		if err != nil {
			return DecisionResult{}, err
		}

		intentState := "pending_seal"
		outboxID := ""
		if ri.EnqueueImmediately {
			// response.v1 must bind the original invitation_id, which only the sealed review
			// copy holds. Refuse rather than queue a reply the peer would reject.
			if item.LogicalOpenCount == 0 {
				return DecisionResult{}, ErrReplyNeedsOpen
			}
			openedRes, oErr := s.openFromReviewCopyTx(ctx, tx, item, now, time.Duration(s.pilot.MaxClockSkewSec)*time.Second)
			if oErr != nil {
				return DecisionResult{}, oErr
			}
			origInvID := openedRes.Opened.Invitation.InvitationID
			workRef := ri.WorkRef
			if workRef == "" {
				workRef = "reply-" + item.EnvelopeID
			}
			summary := ri.Summary
			if summary == "" {
				summary = "Posta invitation decision: " + replyDecision
			}
			respProfile := libposta.ResponseProfile{
				OriginalEnvelopeDigest: item.EnvelopeDigest,
				OriginalInvitationID:   origInvID,
				Revision:               int(decOut.NextRevision),
				Decision:               replyDecision,
				PreviousProposalDigest: ri.PreviousProposalDigest,
				EvidenceDigest:         ri.EvidenceDigest,
				ProposalDigest:         ri.ProposalDigest,
				Expiry:                 replyExp,
			}
			if item.Profile != "" && item.Profile != "legacy" && item.Profile != libposta.ProfileResponse {
				respProfile.OriginalProfile = item.Profile
			}
			respInv, toErr := respProfile.ToInvitation(libposta.InvitationMeta{
				WorkRef: workRef,
				Summary: summary,
			})
			if toErr != nil {
				return DecisionResult{}, toErr
			}
			enqReq := EnqueueRequest{
				ContactID:          item.SenderID,
				RouteID:            routeID,
				Invitation:         respInv,
				ExpiresAt:          replyExp,
				IsReceiptOrRefusal: decOut.NextState == policy.DecisionDeclined,
				ParentEnvelopeID:   item.EnvelopeID,
				ParentExpiresAt:    item.EffectiveExpiresAt,
				OriginalProfile:    item.Profile,
				ReplyPolicyEnabled: ri.ReplyPolicyEnabled,
				OperatorApproved:   req.ActorIsHuman,
				IsAutoTriggered:    false,
				RequestID:          "reply:" + replyID,
				OperationID:        opID,
			}
			preparedReplyOutbox, err = s.prepareSealedOutboxTx(ctx, tx, enqReq, now)
			if err != nil {
				return DecisionResult{}, err
			}
			intentState = "queued"
			outboxID = preparedReplyOutbox.item.OutboxID
		}

		replyRec = &ReplyIntent{
			IntentID:               replyID,
			InboxEnvelopeID:        item.EnvelopeID,
			TargetContactID:        item.SenderID,
			RouteID:                routeID,
			Decision:               replyDecision,
			Revision:               decOut.NextRevision,
			OriginalEnvelopeDigest: item.EnvelopeDigest,
			EvidenceDigest:         ri.EvidenceDigest,
			ProposalDigest:         ri.ProposalDigest,
			ExpiresAt:              replyExp,
			OutboxID:               outboxID,
			State:                  intentState,
			CreatedAt:              now,
		}
	}

	if preparedReplyOutbox != nil {
		if err := writeFileAtomic(preparedReplyOutbox.spoolTarget, preparedReplyOutbox.sealedBytes, 0o600, false); err != nil {
			return DecisionResult{}, fmt.Errorf("posta decide: write reply spool file: %w", err)
		}
		if err := s.triggerCrash("decide_after_reply_spool_before_db"); err != nil {
			return DecisionResult{}, err
		}
	}

	// Atomic CAS decision + continuation + reply intent + outbox + review copy expiry + tombstone.
	decidedAt := item.DecidedAt.Unix()
	if isTerminalDecisionState(decOut.NextState) {
		decidedAt = nowSec
	}
	res, err := tx.ExecContext(ctx, `
		UPDATE inbox_items
		SET state = ?, revision = ?, last_request_id = ?,
		    operation_id = CASE WHEN ? != '' THEN ? ELSE operation_id END,
		    reply_intent_id = CASE WHEN ? != '' THEN ? ELSE reply_intent_id END,
		    decided_at_sec = ?
		WHERE envelope_id = ? AND revision = ?
	`, decOut.NextState, decOut.NextRevision, req.RequestID, opID, opID, replyID, replyID, decidedAt, item.EnvelopeID, item.Revision)
	if err != nil {
		return DecisionResult{}, err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return DecisionResult{}, ErrCASMismatch
	}

	if opRecord != nil {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO continuation_operations (
				operation_id, inbox_envelope_id, logical_request_key,
				workflow_kind, input_digests_hash, policy_revision,
				continuation_target, state, external_ledger_ref,
				created_at_sec, updated_at_sec, expires_at_sec
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?)
		`,
			opRecord.OperationID, opRecord.InboxEnvelopeID, opRecord.LogicalRequestKey,
			opRecord.WorkflowKind, opRecord.InputDigestsHash, opRecord.PolicyRevision,
			opRecord.ContinuationTarget, opRecord.State,
			nowSec, nowSec, opRecord.ExpiresAt.Unix(),
		); err != nil {
			return DecisionResult{}, fmt.Errorf("%w: continuation insert: %v", ErrConflict, err)
		}
	}

	if replyRec != nil {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO reply_intents (
				intent_id, inbox_envelope_id, target_contact_id, route_id,
				decision, revision, original_envelope_digest,
				evidence_digest, proposal_digest, expires_at_sec,
				outbox_id, state, created_at_sec
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`,
			replyRec.IntentID, replyRec.InboxEnvelopeID, replyRec.TargetContactID, replyRec.RouteID,
			replyRec.Decision, replyRec.Revision, replyRec.OriginalEnvelopeDigest,
			replyRec.EvidenceDigest, replyRec.ProposalDigest, replyRec.ExpiresAt.Unix(),
			replyRec.OutboxID, replyRec.State, nowSec,
		); err != nil {
			return DecisionResult{}, fmt.Errorf("posta decide: insert reply_intent: %w", err)
		}
	}

	if preparedReplyOutbox != nil {
		if err := insertOutboxRowTx(ctx, tx, preparedReplyOutbox, nowSec); err != nil {
			return DecisionResult{}, err
		}
	}

	if decOut.ExpireLocalReviewCopy {
		if _, err := tx.ExecContext(ctx, `DELETE FROM local_review_copies WHERE envelope_id = ?`, item.EnvelopeID); err != nil {
			return DecisionResult{}, err
		}
	}

	// A deferred item can only be accepted after reopening, so keep its sealed copy
	// until effective expiry. If the copy is already gone, refuse: deferring would
	// leave an item that can never be reopened. Never-opened items have no copy.
	if decOut.NextState == policy.DecisionDeferred && item.LogicalOpenCount > 0 {
		if err := setReviewCopyExpiryTx(ctx, tx, item.EnvelopeID, item.EffectiveExpiresAt, nowSec); err != nil {
			if errors.Is(err, ErrReviewCopyExpired) {
				s.metrics.incDenied("review_copy_expired")
			}
			return DecisionResult{}, err
		}
		item.ReviewCopyExpiresAt = item.EffectiveExpiresAt
	}

	if isTerminalDecisionState(decOut.NextState) {
		retainUntil := s.tombstoneRetainUntil(nowSec, item.ExpiresAt.Unix())
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO tombstones (envelope_id, envelope_digest, terminal_state, closed_at_sec, expires_at_sec, retain_until_sec)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT(envelope_id) DO UPDATE SET terminal_state = excluded.terminal_state, closed_at_sec = excluded.closed_at_sec
		`, item.EnvelopeID, item.EnvelopeDigest, decOut.NextState, nowSec, item.ExpiresAt.Unix(), retainUntil); err != nil {
			return DecisionResult{}, err
		}
	}

	updatedMeta, err := advanceMetaTx(ctx, tx, nowSec)
	if err != nil {
		return DecisionResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return DecisionResult{}, fmt.Errorf("posta decide: commit: %w", err)
	}

	if err := s.triggerCrash("decide_after_db_before_checkpoint"); err != nil {
		return DecisionResult{}, err
	}
	s.syncCheckpointBestEffort(updatedMeta, nowSec)

	item.State = decOut.NextState
	item.Revision = decOut.NextRevision
	item.LastRequestID = req.RequestID
	if opID != "" {
		item.OperationID = opID
	}
	if replyID != "" {
		item.ReplyIntentID = replyID
	}
	if decidedAt > 0 {
		item.DecidedAt = time.Unix(decidedAt, 0).UTC()
	}
	if decOut.ExpireLocalReviewCopy {
		item.HasActiveReviewCopy = false
		item.ReviewCopyExpiresAt = time.Time{}
	}

	s.metrics.incDecision(decOut.NextState)
	if opRecord != nil {
		s.metrics.incContinuationRecorded()
	}
	if preparedReplyOutbox != nil {
		s.metrics.incOutboxEnqueued()
	}
	s.logRedacted("decision_committed", "ok", map[string]string{"state": decOut.NextState})

	var outboxPtr *OutboxItem
	if preparedReplyOutbox != nil {
		ob := preparedReplyOutbox.item
		outboxPtr = &ob
	}
	return DecisionResult{
		Item:             item,
		IdempotentReplay: false,
		Operation:        opRecord,
		ReplyIntent:      replyRec,
		OutboxItem:       outboxPtr,
		Reason:           decOut.Reason,
	}, nil
}

// RevalidateContinuation re-checks service state, review-only mode, key trust
// and freshness, expiry, policy revision, and input digest binding before an
// approved continuation executes.
func (s *Service) RevalidateContinuation(ctx context.Context, operationID, expectedPolicyRev, expectedInputDigestsHash string) (ContinuationOperation, error) {
	if err := s.ensureOpen(); err != nil {
		return ContinuationOperation{}, err
	}
	if !s.enabled {
		return ContinuationOperation{}, ErrServiceDisabled
	}
	meta, err := readServiceMetaDB(ctx, s.db)
	if err != nil {
		return ContinuationOperation{}, err
	}
	if meta.ReviewOnlyMode || s.keyringRollbackErr != nil {
		return ContinuationOperation{}, ErrReviewOnlyMode
	}
	now := s.now()
	if now.Unix() < meta.HighWaterSec {
		return ContinuationOperation{}, ErrClockRollback
	}

	op, err := getContinuationDB(ctx, s.db, operationID)
	if err != nil {
		return ContinuationOperation{}, err
	}
	if now.Unix() >= op.ExpiresAt.Unix() {
		return op, libposta.ErrExpired
	}
	if expectedPolicyRev != "" && op.PolicyRevision != expectedPolicyRev {
		return op, fmt.Errorf("%w: policy revision mismatch", ErrConflict)
	}
	if expectedInputDigestsHash != "" && subtle.ConstantTimeCompare([]byte(op.InputDigestsHash), []byte(expectedInputDigestsHash)) != 1 {
		return op, fmt.Errorf("%w: input digests hash mismatch", ErrConflict)
	}

	item, err := getInboxItemDB(ctx, s.db, op.InboxEnvelopeID, now.Unix())
	if err != nil {
		return op, err
	}
	_, keyRevokedOrUntrusted, needsTrustRefresh, reason := s.evaluateTrustForContinue(item, now)
	if keyRevokedOrUntrusted {
		return op, fmt.Errorf("%w: %s", ErrTrustBlocked, reason)
	}
	if needsTrustRefresh {
		return op, ErrNeedsTrustRefresh
	}
	return op, nil
}

func (s *Service) now() time.Time { return s.clock().UTC() }

func (s *Service) ensureOpen() error {
	if s == nil || s.db == nil {
		return ErrServiceClosed
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return ErrServiceClosed
	}
	return nil
}

func (s *Service) isKeyLocked() bool {
	if s.keys == nil {
		return true
	}
	return s.keys.IsLocked()
}

func (s *Service) getActivePrivateKey() (*libposta.PrivateIdentity, error) {
	if s.keys == nil {
		return nil, ErrKeyLocked
	}
	return s.keys.ActivePrivateIdentity()
}

func (s *Service) getRecipientPrivateKey(recipientID, fingerprint string) (*libposta.PrivateIdentity, error) {
	if s.keys == nil {
		return nil, ErrKeyLocked
	}
	return s.keys.RecipientPrivateIdentity(recipientID, fingerprint)
}

func (s *Service) tombstoneRetainUntil(nowSec, expiresAtSec int64) int64 {
	base := nowSec
	if expiresAtSec > base {
		base = expiresAtSec
	}
	return base + int64(s.tombstoneRetentionWindow/time.Second)
}

func (s *Service) syncCheckpointBestEffort(meta serviceMetaRow, nowSec int64) {
	if meta.ReviewOnlyMode || s.keyringRollbackErr != nil {
		return
	}
	_ = writeServiceCheckpoint(s.serviceCheckpointPath, serviceCheckpoint{
		SpoolID:      meta.SpoolID,
		StateSeq:     meta.StateSeq,
		HighWaterSec: meta.HighWaterSec,
		UpdatedAtSec: nowSec,
	})
}

func (s *Service) triggerCrash(point string) error {
	if s.crashHook != nil {
		return s.crashHook(point)
	}
	return nil
}
