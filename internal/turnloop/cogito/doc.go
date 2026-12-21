// Package cogito implements Revision 5 Package C: native individual Cogito
// local observation, privacy-safe non-recursive TurnObserver ingestion, honest
// runtime/role coverage reporting, and normalized turn adapters for Catena's
// five model runtimes (antigravity, claude, codex, cursor, opencode) plus
// non-model executable workers (exec).
//
// # Zero Extra Billable LLM Calls
//
// Evaluator.EvaluateLocal performs purely deterministic local inspection over
// contract.CogitoInput and optional operator-configured resource profiles. It
// never invokes any LLM, remote RPC, or blocking I/O.
//
// # Visibility-Boundary Invariant
//
// Observer.ObserveTurn defines a single atomic visibility point where an event
// transitions from tentative to visible:
//
//   - Pre-visibility (before commit): context checks, re-entrancy guards,
//     non-recursive echo filtering, strict contract + privacy validation,
//     read-only duplicate check, and pure local Cogito evaluation run without
//     mutating Observer state, TurnSequenceTracker state, checkpoints, or
//     downstream sinks. If interrupted or cancelled before visibility, recovery
//     by retrying the same TurnEvent executes cleanly and commits exactly once.
//   - Visibility commit point: under a single atomic lock + optional CommitStore
//     barrier, (Source, EventID) deduplication, monotonic sequence / gap
//     accounting, checkpoint advancement, and committed record storage become
//     visible together.
//   - Post-visibility (after commit): downstream EventSink and OnGap listeners
//     are notified outside the commit barrier with re-entrancy protection. If
//     interrupted or cancelled after visibility (or after crash recovery via
//     Observer.Recover), retrying the same (Source, EventID) deduplicates
//     idempotently and leaves one consistent committed result.
//
// # Non-Recursion & Privacy
//
// Streamed token deltas, heartbeats, pings, telemetry frames, execution
// receipts, and decision echoes never mint logical turns or advance monotonic
// sequence numbers. Raw prompts, transcripts, host filesystem paths, emails,
// and control characters are scrubbed/digested at the adapter edge and rejected
// fail-closed by privacy validation.
//
// # Honest Coverage Reporting
//
// CoverageRegistry never fabricates full turn coverage. Interactive hook-only
// sessions (subject to needsPreInvocationHook skip-gating or missing
// PreModelRequest / PostToolUseFailure), spawned workers with disabled CLI
// hooks (claude -p disableAllHooks / opencode NECTERE_WORKER_BEARER=1), and
// runtimes without wired mid-turn failure seams explicitly report
// CoverageGap=true with ReasonCoverageGap.
//
// # Leaf Dependency Discipline
//
// This package imports only the Go standard library and
// github.com/WillBeebe/nectere/v2/internal/turnloop/contract so Package I can wire
// it into internal/harness, cmd/nectere-hook, internal/server, internal/swarm,
// and internal/execruntime without import cycles.
package cogito
