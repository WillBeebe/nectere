// Package modeldir implements a pure 4-layer, provider-agnostic ModelDirectory
// for resilient multi-model orchestration without external provider SDKs.
//
// Architecture:
//   - Layer 1 (types.go): Capability, FailureDomain, ModelRequirement, Invocation,
//     AttestedReply, ModelInvoker, and canonical SHA-256 digest helpers.
//   - Layer 2 (card.go, directory.go): ModelIdentity, ModelCard, SignedModelCard
//     backed by signed Forum listings (forum.TrustStore + monotonic revisions)
//     and optional Comlink circuit.Credential + Ed25519 identity binding, plus
//     fail-closed ModelDirectory selection and FailureDomain diversity.
//   - Layer 3 (auditor.go): AuditedInvoker enforcing deadlines, call limits,
//     token/USD budgets, capability checks, and a hash-chained SHA-256 ledger.
//   - Layer 4 (adapter_*.go): Four thin ModelInvoker adapters (ReplayAdapter,
//     DeterministicAdapter, OpenAICompatAdapter, ComlinkRemoteAdapter).
package modeldir
