// Package bridge implements the opt-in Nectere Host and separate Memoria Peer
// process adapter for resilient multi-agent recall over experiments/resilience/fari
// ("nectere/resilience/ctrl/v1") and experiments/resilience/modeldir.
//
// It extends the internal/coordinator/memoria.go (Host, OpenMemoria, MemoriaRun,
// MemoriaGrant, MemoriaReader) and cogitamus/memread/link patterns without
// modifying production coordinator, daemon, default planner, or
// nectere/memoria/recall/v1.
//
// Three execution modes provide identical recall semantics and receipts:
//   - Mode 1 (In-process): fari.NewVirtualPair + Host & MemoriaPeer.
//   - Mode 2 (2-local-processes): separate OS child process over stdin/stdout
//     bootstrap pipes using fari.Dial / fari.Answer local Comlink handset.
//   - Mode 3 (Disconnected-replay): offline replay via modeldir.ReplayAdapter
//     and a Nexum-signed Archive with zero live Memoria peer.
package bridge
