package modeldir

import "errors"

// Sentinel errors returned across the 4 layers of modeldir.
// All verification, policy, diversity, and adapter failures fail closed.
var (
	// Layer 1 errors
	ErrInvalidCapability       = errors.New("modeldir: invalid capability")
	ErrIncompleteFailureDomain = errors.New("modeldir: incomplete failure domain")
	ErrDiversityConflict       = errors.New("modeldir: failure domain diversity conflict")
	ErrInvalidInvocation       = errors.New("modeldir: invalid invocation")
	ErrInvalidReply            = errors.New("modeldir: invalid attested reply")
	ErrDigestMismatch          = errors.New("modeldir: SHA-256 digest mismatch")

	// Layer 2 errors
	ErrInvalidModelCard         = errors.New("modeldir: invalid model card")
	ErrCardDigestMismatch       = errors.New("modeldir: model card digest mismatch")
	ErrInvalidComlinkBinding    = errors.New("modeldir: invalid comlink peer binding")
	ErrMissingComlinkBinding    = errors.New("modeldir: missing required comlink peer binding")
	ErrModelNotFound            = errors.New("modeldir: model not found")
	ErrModelDisabled            = errors.New("modeldir: model disabled")
	ErrNoEligibleModel          = errors.New("modeldir: no eligible model matches requirement")
	ErrInsufficientDiversity    = errors.New("modeldir: insufficient failure domain diversity")
	ErrInvalidDirectoryDocument = errors.New("modeldir: invalid forum directory document")

	// Layer 3 errors
	ErrInvalidAuditPolicy   = errors.New("modeldir: invalid audit policy")
	ErrCallBudgetExceeded   = errors.New("modeldir: max calls budget exceeded")
	ErrTokenBudgetExceeded  = errors.New("modeldir: token budget exceeded")
	ErrCostBudgetExceeded   = errors.New("modeldir: USD cost budget exceeded")
	ErrCapabilityMissing    = errors.New("modeldir: required capability not supported")
	ErrSchemaValidation     = errors.New("modeldir: response failed JSON/schema validation")
	ErrLedgerTampered       = errors.New("modeldir: attestation ledger integrity check failed")

	// Layer 4 errors
	ErrReplayMiss          = errors.New("modeldir: replay archive miss")
	ErrReplayMismatch      = errors.New("modeldir: replay archive mismatch")
	ErrNoMatchingRule      = errors.New("modeldir: deterministic adapter has no matching rule")
	ErrResponseTooLarge    = errors.New("modeldir: response exceeds byte limit")
	ErrRequestTooLarge     = errors.New("modeldir: request exceeds byte limit")
	ErrUpstreamHTTP        = errors.New("modeldir: upstream HTTP error")
	ErrInvalidRemotePeer   = errors.New("modeldir: remote comlink peer verification failed")
	ErrNonLoopbackEndpoint = errors.New("modeldir: comlink loopback transport rejected non-loopback endpoint")
)
