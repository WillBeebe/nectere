// Package runtime implements Revision 5 Package I (i_loop): the shared
// per-turn native reasoning loop service composing the accepted Package C
// (cogito), Package D (collective + revision), Package E (elastic), and
// Package H (evidence) modules.
//
// Architectural boundaries and invariants:
//   - Composition, not duplication: every logical turn is normalized and
//     evaluated locally by cogito.Observer + cogito.Evaluator (zero extra LLM
//     calls), evaluated across all eight Revision 5 dimensions by
//     collective.CogitamusEvaluator wired to elastic.Arbitrator and
//     revision.Validator, and projected into evidence.Store.
//   - One serialized writer per swarm: concurrent turns, event-driven
//     opportunities, and recovery passes for the same swarm serialize behind a
//     per-swarm writer lock while distinct swarms progress concurrently.
//   - Atomic visibility boundary (SQLite WAL outbox): each decision batch and
//     its deterministically ordered action outbox rows become durable together
//     in one SQLite WAL transaction BEFORE any actuator call executes.
//     Interruption before that commit leaves zero decision/outbox/evidence
//     state; interruption after that commit (or after ambiguous dispatch)
//     recovers idempotently by trigger event and action ID, reconciling via
//     Actuator.LookupActionResult and live revision preconditions before
//     dispatching so ambiguous spawns are never blindly retried.
//   - Event-driven opportunities between turns: non-turn triggers (capacity
//     release, demand change, deadline aging, pressure change, cancellation)
//     and PoolOwner.Watch events reconsider parked/waiting swarms without
//     minting model turns or polling loops.
package runtime
