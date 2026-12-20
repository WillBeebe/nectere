// Package contextelastic defines the pure-stdlib leaf domain contract, frozen
// schema records, reversible L0-L4 memory hierarchy types, per-host capability
// matrix, Fari 2 policy guards, and strict privacy/redaction validators for
// Nectere Context Elasticity.
//
// # Design Rule & Two Time-Critical Paths
//
// The transcript records what happened, subject to existing retention rules.
// The working set determines what the model sees next. Preserve the former;
// continuously select the latter at every observable boundary without extra
// provider calls to decide what to do.
//
//   - Pre-inclusion admission: before first inclusion in a model request, a
//     producing adapter may deterministically render an allowed smaller view of
//     a typed result using an immutable policy snapshot and an already
//     available authorized handle. Never block on external RPCs, LLMs, or
//     remote stores, and never overwrite the original user-visible result.
//   - Post-turn / lifecycle evaluation: after a committed logical turn or
//     lifecycle boundary, update block inventory, score future working-set
//     changes, and emit one decision for the next safe boundary. Revalidate
//     exact revisions at request assembly before any projection applies.
//
// # Baseline Inventory (Revision 0ff542c2)
//
// Baseline anchored at nectere main 0ff542c2de10a7ad5188a9607a19ef4bb23b832c,
// accounting for concurrent local native turnloop and resident inference seams:
//
//   - internal/swarm/compact_policy.go, internal/swarm/compact_controller.go:
//     standalone compaction defaults to shadow (min 12 steps, spacing 8,
//     64k token-metered / 160k call-metered, 48k rotate boundary, watchdog
//     step sampling).
//   - internal/swarm/compact_history.go, internal/swarm/compact_controller.go:
//     local upper-tail remaining-calls predictor vs synchronous decision
//     runner; Context Elasticity must evaluate with no external decision RPC.
//   - internal/swarm/compact_policy.go, internal/decisions/compact_store.go:
//     keep/defer/compact/rotate labels and aggregate trial rows without
//     block-level traces; only compact_now passes the standalone filter.
//   - internal/swarm/model_taper_midtask.go, internal/swarm/model_taper_cache_kv.go:
//     separate model-switch piggyback compaction checks and KV-cache
//     break-even pricing; legacy behavior stays isolated as a production
//     reference without mixing factorial arms.
//   - internal/cogitamus/taper_v2.go, arbiter.go, peer.go, and
//     internal/decisions/cogitamus.go: quantized resident .f32 inference behind
//     signed Fari uint16 channels; Context Elasticity adds dedicated versions,
//     slots, validators, and metrics rather than overloading taper_v2 labels.
//   - internal/turnloop/contract/{events,version,decision,snapshot,policy.fari}.go,
//     internal/turnloop/cogito/doc.go, internal/turnloop/runtime/doc.go:
//     v1 freezes eight dimensions and closed actions; Context Elasticity
//     shadows via companion records before any explicitly negotiated v2
//     contract extension.
//   - internal/swarm/session_context.go, internal/harness/vertexmaas/sessions.go,
//     internal/lsclient/client.go: Nectere-owned delta injections, direct
//     request message assembly (including tool-call rounds and token/cache/
//     thinking usage accounting), and explicit SupportsContextCompact gating.
//
// # Leaf & Safety Invariants
//
//   - Pure-stdlib leaf: zero imports of internal/swarm, internal/harness,
//     internal/lsclient, internal/decisions, sqlite, unsafe, or cgo.
//   - Default mode is ModeOff ("off"); live actuation requires explicit opt-in,
//     per-session capability support, and matching live revision preconditions.
//   - Privacy: opaque scoped handles only (never content digests as access
//     grants); raw content, tool arguments, host paths, emails, secrets, and
//     control characters are rejected fail-closed in features, receipts, and
//     public summaries.
package contextelastic
