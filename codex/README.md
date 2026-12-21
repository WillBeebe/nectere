# Codex for Go

`github.com/WillBeebe/nectere/v2/codex` is the public in-memory ring database. The Go package has no dependency on Scriptum, the swarm manager or MCP. It also shares this directory with the [OpenAI Codex plugin](../docs/CODEX_DRIVER.md), whose release bundles are assembled separately.

## Local memory

Use `NewMemory` for a single-process database. Bind the application, a fresh nonce, the ring digest, the writer IDs and any other authorization rules into the session ID. Supply a verifier that checks the exact bytes and signed authorship of a record for this session. The [runnable example](example_test.go) shows a complete write and verified read.

```sh
go doc ./codex
go test -race ./codex
```

Records are opaque to Codex. Each writer owns one slot per session. The body limit is 16 KiB including any application-level signatures. A write of the same bytes is idempotent. Another value for an occupied slot fails. A failed local write rolls back its pending reservations. `Close` drops the in-process stores.

## Independent nodes

1. Agree on an authorized host list with stable public keys and failure domains. `New` builds a deterministic 4,096-partition ring over 3–100 hosts. `Ring.Owners` chooses three distinct domains for each session and writer. Pin the ring digest and writer roster before traffic starts.
2. Create a `NewNode` for each host using its own identity, the shared ring and session, up to 4,096 writer IDs and a concurrency-safe application verifier. Keep signing keys local. See [Scriptum’s binding](../internal/scriptum/ring_node.go) for a client.
3. On a binary v2 Comlink handset, register `NewRPC(phone, node.Handle)`. After a call is answered, run `Bind(callID, peerPublic)` on both ends using independently trusted peer keys. Wait for both endpoints before the first call. The RPC transport is excluded from `google3` builds.
4. Call `node.Replicate(ctx, records, rpc.Call)`. For each record, two owners must sign the same body digest. Two owners must then confirm that the certificate was installed. A lost reply may leave partial state. Retry with the same bytes.
5. Call `node.Gather(ctx, rpc.Call)` for the full verified roster. A missing or invalid copy triggers fallback to another owner. Bound individual attempts so callers have time to try alternates. A missing writer prevents a complete result. `Ring.Verify` independently checks the storage certificate. Application-specific validation still establishes authorship and meaning.

The [load harness](../benchmarks/scriptum_ring/node.go) demonstrates real Comlink calls. Storage is volatile. Hold membership fixed for the session and never rejoin an empty store under an old identity after a restart. Existing v1 placement hashes, signing domains and Comlink prefixes retain their original bytes so earlier Scriptum proofs remain verifiable.

For MCP use, see the [swarm memory guide](../docs/codex.md).
