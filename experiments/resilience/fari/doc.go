// Package fari implements the opt-in versioned Fari control conversation
// protocol ("nectere/resilience/ctrl/v1") for resilient multi-agent coordination.
//
// Domain Separation:
//   - Streams are pinned with fari/wire/stream.NewV1 using nex.Hash(Protocol)
//     so frames cannot cross-verify with nectere/memoria/recall/v1 or fari/stream/v0.
//
// Fail-Closed Control Binding & Budgets:
//   - Every control session and turn enforces ControlBinding (Protocol, Principal,
//     PeerPrincipal, SessionID, monotonic Generation >= 1, monotonic Seq, Parent,
//     UTC Expiry) and Limits (MaxCalls, MaxFrames, MaxBytes, MaxTokens, AllowedScopes).
//   - Optional ControlGrant credentials bind an issuer-signed capability to the
//     presenter's Nexum public signing key to reject unauthorized forwarding.
//
// Framing, Opcodes & Transports:
//   - All nine control opcodes (OpBind, OpQuery, OpReply, OpAck, OpRetract,
//     OpFinish, OpFinished, OpHeartbeat, OpRollback) encode into canonical uint16
//     token slices with explicit signed multipart continuation and signed Ack
//     verification distinguishing transport disconnect from explicit application ack.
//   - Supports both Comlink local handset endpoints (Dial/Answer over pipes,
//     matching cogitamus/memread/link) and virtual/harness StreamEndpoint for
//     deterministic fault-injection drills.
package fari
