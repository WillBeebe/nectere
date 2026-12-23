// Package continuity implements Pkg 11 Full Generational Continuity over
// experiments/resilience/{fari,modeldir,bridge} and cogitamus/memread.
//
// It runs strictly in-process (or in isolated ephemeral subprocesses owned by
// tests) and never touches live daemons or production routing.
//
// Capabilities:
//   - 100% rolling generational replacement across all four tiers (workers,
//     Nectere coordinators, Memoria coordinators, and replicas) until the
//     original generation-1 population reaches zero in every tier.
//   - Tamper-evident, hash-chained, Nexum-signed generation ledger recording
//     active/draining/retired instances per generation and tier.
//   - Controlled write suspension during coordinator/replica handoff with
//     bounded drain and linearizable zero-split-brain enforcement.
//   - Stale-owner rejection for retired coordinators, workers, and replicas
//     attempting late writes, replies, or reads, backed by fari.GenerationFence.
//   - Rollback execution under a new generation without resurrecting retired
//     ownership or previously withdrawn/retracted facts.
//   - Cold-reader proofs (both live bridge/fari sessions and offline signed
//     bridge.Archive replay) verifying retention of committed non-withdrawn
//     facts while withdrawn/retracted facts remain permanently withdrawn.
//   - Exact unavailability accounting metrics driven by injected deterministic
//     clocks.
package continuity
