package continuity

import "errors"

var (
	// ErrInvalidConfig indicates an invalid cluster, tier, or fact configuration.
	ErrInvalidConfig = errors.New("continuity: invalid configuration")

	// ErrStaleOwner indicates a retired or superseded worker, coordinator, or
	// replica attempted a late write, reply, sync, or read.
	ErrStaleOwner = errors.New("continuity: stale or retired owner rejected")

	// ErrWritesSuspended indicates writes are suspended during a controlled
	// coordinator or replica handoff window.
	ErrWritesSuspended = errors.New("continuity: writes suspended during handoff")

	// ErrDrainTimeout indicates in-flight operations failed to drain within the
	// configured bounded drain duration.
	ErrDrainTimeout = errors.New("continuity: bounded drain timed out")

	// ErrSplitBrain indicates a linearizability or single-owner epoch violation.
	ErrSplitBrain = errors.New("continuity: split-brain ownership or write violation")

	// ErrLedgerTampered indicates the generation ledger failed hash-chain,
	// signature, monotonic, lifecycle, or population verification.
	ErrLedgerTampered = errors.New("continuity: generation ledger tampered or invalid")

	// ErrInvalidTransition indicates an illegal lifecycle state transition
	// (such as attempting to resurrect a retired instance).
	ErrInvalidTransition = errors.New("continuity: invalid instance lifecycle transition")

	// ErrIncompleteReplacement indicates original generation instances remain
	// active or draining in one or more tiers.
	ErrIncompleteReplacement = errors.New("continuity: generational replacement incomplete")

	// ErrRollbackInvalid indicates an invalid rollback target sequence or invariant failure.
	ErrRollbackInvalid = errors.New("continuity: invalid rollback target or state")

	// ErrFactNotFound indicates the target fact ID has not been committed.
	ErrFactNotFound = errors.New("continuity: fact not found")

	// ErrFactWithdrawn indicates the fact was permanently withdrawn/retracted.
	ErrFactWithdrawn = errors.New("continuity: fact permanently withdrawn")

	// ErrNoActiveFacts indicates no active non-withdrawn facts exist to build a memread grant.
	ErrNoActiveFacts = errors.New("continuity: no active non-withdrawn facts")

	// ErrNoActiveReplica indicates no active replica is available.
	ErrNoActiveReplica = errors.New("continuity: no active replica available")

	// ErrReplicaOutOfSync indicates a replica digest or sequence does not match committed state.
	ErrReplicaOutOfSync = errors.New("continuity: replica state out of sync")

	// ErrClusterClosed indicates the continuity cluster has been closed.
	ErrClusterClosed = errors.New("continuity: cluster closed")
)
