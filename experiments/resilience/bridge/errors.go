package bridge

import "errors"

var (
	// ErrDenied indicates an invalid grant, nil receiver, unauthorized principal,
	// invalid query, or policy denial.
	ErrDenied = errors.New("bridge: invalid Memoria grant, reader, or query")

	// ErrCallBudget indicates the shared Memoria call budget is exhausted.
	ErrCallBudget = errors.New("bridge: Memoria call budget exhausted")

	// ErrTokenBudget indicates the shared Memoria token budget is exhausted.
	ErrTokenBudget = errors.New("bridge: Memoria token budget exhausted")

	// ErrRunEnded indicates the MemoriaRun has already finished or closed.
	ErrRunEnded = errors.New("bridge: Memoria run has ended")

	// ErrScopeMismatch indicates a scope or room violation.
	ErrScopeMismatch = errors.New("bridge: scope or room outside grant")

	// ErrModelPinMismatch indicates a missing or mismatched ModelID or CardDigest.
	ErrModelPinMismatch = errors.New("bridge: model_id or card_digest pin mismatch")

	// ErrArchiveInvalid indicates a malformed, unsigned, or tampered Archive.
	ErrArchiveInvalid = errors.New("bridge: invalid or tampered replay archive")

	// ErrArchiveMiss indicates no matching entry exists in the replay Archive.
	ErrArchiveMiss = errors.New("bridge: replay archive miss")

	// ErrNotFinished indicates the peer did not return an explicit signed OpFinished ack.
	ErrNotFinished = errors.New("bridge: missing explicit signed OpFinished acknowledgement")

	// ErrUnauthorizedForward indicates an unauthorized principal, parent, or grant forwarding attempt.
	ErrUnauthorizedForward = errors.New("bridge: unauthorized forwarding")
)
