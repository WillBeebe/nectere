package workers

import "errors"

// Sentinel errors returned by package workers. Every validation, transport,
// fencing, budget, reap, and ledger verification failure fails closed.
var (
	// ErrInvalidConfig indicates an invalid drill, clock, budget, or binding configuration.
	ErrInvalidConfig = errors.New("workers: invalid drill configuration")

	// ErrUnsafeSpawn indicates a missing or non-GO_WANT_* env guard or invalid helper filter.
	ErrUnsafeSpawn = errors.New("workers: unsafe subprocess spawn configuration")

	// ErrWorkerCrash indicates an ephemeral child worker terminated via signal or non-zero exit.
	ErrWorkerCrash = errors.New("workers: ephemeral worker crashed")

	// ErrAttemptTimeout indicates an ephemeral worker silently hung past its attempt deadline.
	ErrAttemptTimeout = errors.New("workers: worker attempt timed out")

	// ErrPartialReply indicates a truncated wire frame, malformed envelope, or incomplete multipart reply.
	ErrPartialReply = errors.New("workers: truncated or partial worker reply rejected")

	// ErrGenerationFenced indicates a slow survivor or stale generation/attempt was fenced.
	ErrGenerationFenced = errors.New("workers: worker generation or attempt fenced")

	// ErrBudgetExceeded indicates attempt, latency, token, or byte bounds were exceeded.
	ErrBudgetExceeded = errors.New("workers: attempt or drill budget exceeded")

	// ErrWireProtocol indicates an invalid bootstrap handshake or malformed wire frame header.
	ErrWireProtocol = errors.New("workers: invalid wire bootstrap or frame header")

	// ErrLedgerTampered indicates the SHA-256 attempt ledger hash chain failed verification.
	ErrLedgerTampered = errors.New("workers: attempt ledger integrity verification failed")

	// ErrUnreapedProcess indicates an active or unreaped child process remained at cleanup or verification.
	ErrUnreapedProcess = errors.New("workers: unreaped child process detected")
)
