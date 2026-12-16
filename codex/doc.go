// Package codex replicates one immutable, application-defined record per
// writer in a fixed session. It keeps all records and certificates in RAM.
//
// Construct a [Ring] from the authorized hosts and their independent failure
// domains. Distribute a fresh session ID that commits to the ring digest,
// writer roster and application rules. All IDs are lowercase SHA-256 digests
// in hexadecimal. Use [NewNode] on each host with the same writer IDs and
// a verifier that checks application semantics and signed authorship.
//
// Route [Node.Replicate] and [Node.Gather] through a [Call] to [Node.Handle]
// over an authenticated transport. Any enrolled host can submit or fetch
// records. The verifier establishes who can write each record. A storage
// [Certificate] proves two owners signed for the same bytes. Replicate also
// waits for two owners to confirm receipt of the complete certificate.
//
// Quorum intersection assumes honest storage hosts retaining their state.
// Never rejoin a live session with a fresh, empty node under an old host key.
// Losing volatile state can require starting a new session. The application
// controls admission, recovery, acceptance and publication.
//
// The v1 hash and signature domains retain their original Scriptum names.
// Renaming them would change placement and invalidate existing proofs.
// The wire format treats record bodies as opaque bytes.
package codex
