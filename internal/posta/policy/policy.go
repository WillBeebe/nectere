// Package policy exposes Fari 5 compiled decision rules and pilot defaults
// for Nectere's managed Posta invitation service.
package policy

import "time"

// Pilot default limits matching posta_implementation_plan.md and posta_policy.fari.
const (
	MaxEnvelopeBytes       int64 = 65536
	MaxInvitationBytes     int64 = 16384
	DefaultTTL                   = 24 * time.Hour
	MaxTTL                       = 7 * 24 * time.Hour
	DefaultClockSkew             = 5 * time.Minute
	DefaultContactQuota    int64 = 100
	DefaultContactReserved int64 = 10
	DefaultGlobalQuota     int64 = 1000
	DefaultGlobalReserved  int64 = 100
	DefaultScanBatchLimit  int64 = 50
	ReconcileInterval            = 30 * time.Second
	MinRetryBackoff              = time.Minute
	MaxRetryBackoff              = time.Hour
	DefaultMaxTrustAge           = 24 * time.Hour
)

// Allowlisted Constraints.profile values for structured Posta workflows.
const (
	ProfileContact   = "contact.v1"
	ProfileReproduce = "reproduce.v1"
	ProfileStudy     = "study.v1"
	ProfileRecheck   = "recheck.v1"
	ProfilePeerCard  = "peer-card.v1"
	ProfileCompute   = "compute.v1"
	ProfileResponse  = "response.v1"
)

// Managed inbox decision states for compare-and-swap transitions.
const (
	DecisionReceived        = "received"
	DecisionOpenedReview    = "opened_review"
	DecisionDeferred        = "deferred"
	DecisionDeclined        = "declined"
	DecisionAcceptedOffline = "accepted_offline"
	DecisionAcceptedLive    = "accepted_live"
	DecisionCountered       = "countered"
	DecisionExpired         = "expired"
	DecisionInvalidated     = "invalidated"
)

// Outbox delivery states distinguishing staging from recipient deposit.
const (
	OutboxQueued            = "queued"
	OutboxTransferring      = "transferring"
	OutboxStagedDrop        = "staged_drop"
	OutboxDeliveryUncertain = "delivery_uncertain"
	OutboxDeposited         = "deposited"
	OutboxExpired           = "expired"
	OutboxCancelled         = "cancelled"
	OutboxFailedKeyBlocked  = "failed_key_blocked"
)

// Key lifecycle states in the managed keyring.
const (
	KeyStateActive  = "active"
	KeyStateGrace   = "grace"
	KeyStateRetired = "retired"
	KeyStateRevoked = "revoked"
	KeyStatePending = "pending"
	KeyStateUnknown = "unknown"
)

// Key operations checked by TryEvalKeyTrust.
const (
	KeyOpSend      = "send"
	KeyOpDeposit   = "deposit"
	KeyOpOpen      = "open"
	KeyOpContinue  = "continue"
	KeyOpReconcile = "reconcile"
)
