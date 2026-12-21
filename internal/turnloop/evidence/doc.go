// Package evidence implements Revision 5 Package H (Evidence, Memoria, and
// Operator Experience) for Catena's native reasoning loop and local Fabrica
// Commons resource economy.
//
// It implements contract.EvidenceSink behind a bounded, concurrency-safe Store
// with zero imports of internal runtime wiring packages (server, swarm,
// buildbroker, sqlite), so Package I can wire it cleanly without import cycles.
//
// Core invariants:
//   - Privacy-safe operator projections: every DecisionCard and TurnDetail is
//     sanitized and validated with contract.DecisionCard.ValidatePublicSafe so
//     raw host paths, swarm/session IDs, emails, prompts, transcripts, and
//     sibling swarm task text never appear in shared operator views or metric
//     labels.
//   - Event-indexed missed parallelism: constructs a jointly feasible subset of
//     additional assignments across shared pool free capacity without double-
//     counting free CPU, memory, or accelerators; excludes pending launches;
//     separates latent unapproved splits and unknown gaps; labels bounded
//     heterogeneous packing estimates as lower bounds.
//   - Strict Memoria advisory separation: reads pinned snapshots only by
//     explicit 64-hex SHA-256 digest (never mutable <room>/current), abstains
//     fail-closed on missing, stale, untrusted, tampered, or tied pins, rejects
//     forecasts and held-out evaluation traces from observed outcome streams,
//     and publishes verified aggregates atomically behind a CAS visibility
//     boundary with explicit crash-lock recovery.
package evidence
