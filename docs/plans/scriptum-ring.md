# Codex and Scriptum for 1,000 Fari writers

**Design and implementation status.** The [Go trial](../../benchmarks/scriptum_ring/README.md) implements one closed round across independent local processes. It uses real Comlink calls, signed storage receipts, a barrier across all writers and a single verified checkout replacement. The [capacity model](../../benchmarks/scriptum_ring/model.py) remains an offline estimate. The [Codex database](../codex.md) handles placement, replication and reads. [Scriptum](../scriptum.md#edit-with-codex) handles edits, replay and publication. The MCP backend uses three logical Codex owners in a single daemon. Multi-host throughput, continuous rounds, consensus and handoff remain future work.

## Decision

Place **signed writer streams** on a Riak-style ring. Keep a single reviewed revision per checkout path. For an edit to `fari/stream.go`, the writer's identity distributes the write across the ring, the byte range determines which proposals conflict and the checkout lease determines who may publish. These are three separate decisions.

Start with 20 hosts, 50 writers per host, three storage copies per stream and five control voters drawn from those hosts. Use Comlink for transfer, Nexum for verifiable authorship and review, and pairwise Fari for negotiation. Keep live source and intermediate edits in RAM. Only the checkout owner can land the reviewed change.

### Operating envelope

- Admit 1,000 simultaneous signing agents across 10–100 authorized machines. Exercise 2,000 synthetic writers for headroom. Host agent slots, verifier capacity and model quotas are separate admission checks.
- Exercise the Fari repository and the extreme case where all 1,000 proposals target one file in the same instant. The Fari checkout at `bd4c0da` has 242 tracked files, including 129 Python, 28 Go and 28 `.fari` files. A file-only partition key concentrates that extreme case on three machines regardless of fleet size.
- Size for **1,000 proposals/s** over ten minutes, including ten seconds at **5,000/s** in place of the normal rate. Model 4 KiB per encoded, signed proposal. These are load-test targets. Count proposals separately from incorporated edits. A thousand edits to the same gap require a decision.
- Limit the first implementation to existing regular UTF-8 files up to 2 MiB and one splice per proposal. Start with one file per draft. A project session can group drafts under one pinned repository tree and one review manifest. Materializing several files by rename gives atomicity per file only. For an indivisible project result publish a reviewed Git tree via a checked ref update and handle working-copy refresh separately.
- The [1,001-member saturation run](load-1001-findings-2026-12-15.md) exercised 801 workers and 200 parked verifiers. It demonstrated member scheduling. This workload needs concurrent signed writes, conflict handling and full replay.

## Where the bytes go

```text
  1,000 writers      Local keys, private overlays, one sequence per writer
       │
  10–100 gateways    Verify identity, coalesce by destination, limit queued bytes
       │
       ├── Comlink ── 4,096 virtual partitions ── 3 distinct hosts per stream
       │                         │
       │                 signed prefix receipts
       │                         ▼
       ├── Merger per draft ── ordered proposal manifest + candidate root
       │                         │
       │                 3 of 5 control voters
       │                         ▼
       └── Fari pairs ── conflict decisions ── frozen revision
                                               │
                              independent replay and witness
                                               │
                                 one fenced checkout writer
```

The data model borrows [Riak's partition ring and preference lists](https://docs.riak.com/riak/kv/latest/learn/concepts/clusters/index.html) and [background hash comparison](https://docs.riak.com/riak/kv/latest/learn/concepts/active-anti-entropy/index.html). Implement the domain-specific store inside Nectere. No external database service is required. The small ordered control log is a separate component.

### Keys and placement

Use domain-separated, length-prefixed canonical fields. Hash immutable object bodies with SHA-256. Only hash the routing fields in the third column for placement. Keep secondary indexes rebuildable.

| Record | Logical key and payload | Placement |
| --- | --- | --- |
| Session | Tenant, repository identity, base tree, relative path, base digest, fresh nonce, task and generation, authorized writers, reviewers, publisher, ring epoch, limits, protocol versions | Signed control entry, cached on admitted hosts |
| Base, snapshot or evidence block | Tenant, session, digest → exact bytes and length | Content hash, three owners, verified host cache |
| Writer journal | Session, writer, sequence → signed checkpoint, previous hash, observed root, exact splice, reason, dependencies and optional Fari citation | Hash of tenant, session and writer |
| Head | Session, writer → highest contiguous sequence, checkpoint hash, segment root, receipt set | Same owners as journal |
| Round | Session, round → previous root, sorted input ranges, dispositions, conflict roots, span root, text hash and revision | Manifest blocks on ring, certified root in control log |
| Publish | Checkout, path, task generation, accepted revision → fence, base, postimage, artifact digests, receipt | Control log and destination journal |

1. Filter hosts by project authorization, data residency, trusted handset identity and capacity. Commit a signed, ordered roster and failure domains for epoch `e`. Use distinct physical hosts and three independent domains. Reject an unsatisfiable placement. Gossip can advertise availability but cannot enroll a node.
2. Use the first 12 hash bits for one of 4,096 fixed partitions. Assign each partition's primary to the highest hash of its index and stable eligible host ID, breaking ties by ID. Walk clockwise to the next two distinct eligible primary owners in other domains. Publish the map digest with the epoch. The [fixture](../../benchmarks/scriptum_ring/model.py) uses decimal IDs and assumes one domain per node.
3. Place the entire author stream together for contiguous verification. Rotate immutable segments every 256 events or 1 MiB, whichever comes first. Split large objects into verified blocks. Bound a single author's rate so a noisy writer cannot overwhelm one preference list. Never route by mutable offset, current revision or agent display name.
4. Pin placement for the draft. On planned change, freeze affected streams, copy and verify all blocks and fences, then obtain receipts from the new owners. Commit the new epoch only after old and new quorums confirm the same cut. Fence the old epoch before resuming. Keep old copies through the recovery window. If a safe handoff cannot finish, stall those streams. Prefer new placement for new drafts.

## Write and read protocol

**Open.** The checkout host validates the path and current lease, pins the exact base, and signs an invitation binding worker keys to permitted operations and session. Remote contributors receive proposal rights only. Fetch the base once per authorized host if its cache misses. A private overlay shares the host's immutable pieces. A remote agent needs no writable checkout.

**Append.** The writer signs a Nexum decision and checkpoint with the working revision and expected old bytes. Each pinned replica independently verifies the invitation, sequence, predecessor hash, signature, referenced dependencies, sizes and session epoch. Return a signed receipt for the exact contiguous prefix. An identical retry returns the same logical result. Request gaps explicitly. Quarantine competing payloads for the same writer and sequence and stop that stream pending investigation. No timestamp breaks ties.

**Acknowledge.** Send to all three owners. Collect two distinct pinned receipts for the same prefix hash and epoch. Store the complete two-signature certificate with the prefix on two owners before returning `replicated`. Batch certificates per gateway. This extra exchange lets one surviving owner prove what was acknowledged. A local-only proposal stays `pending`, including during isolation. Spare hosts can hold hints only with explicit permission and never count as owners. RAM receipts can survive one host loss under the stated fault model. They do not confer lasting durability, review or permission to publish.

**Read and repair.** Use a cached certified root plus the caller's pending overlay for interactive reads. For an authoritative prefix query two live owners in the same epoch, verify chains and take the longest compatible prefix. A two-owner read can discover an unconfirmed write. Require the two signed receipts before selecting it. Repair a stale copy from verified blocks. Exchange per-partition Merkle roots periodically and on reconnect, descend mismatching branches, and request only missing ranges. A restarted replica is empty and ineligible until it has recovered its inventory and fences. If all copies are gone, mark evidence unavailable, block sealing and start a new generation from a trusted base.

**Observe.** Track each ID from `pending` to `replicated` to a certified disposition such as `included`, `disputed`, `needs_rebase` or `rejected` with reason. Review and publication are separate session states. Return the proposal ID, observed root, current certified root, receipt count and disposition through a versioned `nex_workspace` interface. Expose paginated changes and selected spans. Avoid returning a full diff or decision graph on every edit.

## One heavily edited file

The current [cluster](../../internal/scriptum/cluster.go) serializes sync behind a mutex, reconstructs the entire history and pairs one writer with each replica. Extending that loop to 1,000 active writers would yield 999,000 directed batch transfers in a round. The [merge](../../internal/scriptum/merge.go) could compare 499,500 disjoint pairs and withhold the whole round on one collision. Keep v1 replay unchanged. Use a separate v2 plan, domain and verifier.

### Make progress in bounded rounds

1. Start a cut every 250 ms or at 2,048 proposals or 8 MiB of signed input, whichever comes first. Group gateway announcements by owner, coalesce identical prefix receipts and schedule fairly by writer. Freeze an explicit manifest of contiguous advances from the last cut. A writer with no new input adds no wait. Missing predecessors stay pending. Verify changed streams incrementally via Nexum `StreamingReportVerifier.VerifyNext`.
2. Each splice cites a certified text revision, byte range, exact UTF-8 preimage and consumed decision IDs. Map old ranges forward through a bounded window of certified piece changes. Reuse immutable piece IDs with byte offsets, checking both gap anchors. A changed anchor, private dependency on an uncommitted predecessor or history outside the window requires an explicit rebase and new signed proposal. Keep the original intent in evidence. A writer can compose multiple keystrokes locally before signing.
3. For proposals on the same preimage, encode a nonempty half-open range `[a,b)` as the closed interval `[2a+1,2b−1]` and an insertion at gap `g` as `[2g,2g]`. Sort by start, end and decision ID. Sweep with the greatest right endpoint so far. Each connected group of overlapping intervals is one dispute. Insertions at an endpoint stay outside a replacement, while two inserts at the same gap conflict. Equal text alone never removes a distinct author's decision.
4. Incorporate clean singletons in coordinate order in one pass over a persistent piece tree. Retain the preimage for disputed components and pin their boundaries. Later writes intersecting a pending component join its review queue. The leased integrator signs a resolution or explicit rejection covering the complete sorted member set and current preimage. Reject stale resolutions if membership or anchors changed. A file size overflow must produce an explicit disposition under a deterministic policy, such as holding all growing edits for a smaller resubmission.
5. Hash the prior revision, cut, signer heads, exact sorted proposal and disposition manifests, conflict set, text digest and provenance root. Independently reconstruct on validators before certifying the next root. No two cuts can advance the same parent. Retry a failed cut by its digest. Late proposals remain visible for a later cut.

For `E` candidate splices the conflict sweep takes `O(E log E)` including sorting, or `O(E log H)` for merging `H` already sorted host runs. This excludes signature verification, stale-coordinate translation and constructing the output. One ordered merger per hot file is a deliberate bottleneck. Parallelize verification, maintain incremental hashes and checkpoint text and provenance every 32 cuts. Measure sustained cut latency before increasing load. A snapshot accelerates restart and never replaces the evidence needed for offline replay.

### Consensus, closure and recovery

Use a five-member [Raft group](https://raft.github.io/raft.pdf) across independent hosts, with three votes for an ordered control entry under a crash-fault model. Persist term, vote and log metadata before acknowledging. Log only membership, generation, cuts, immutable manifest references, receipt commitments and publication fences. The artifact store retains final evidence at submission. The checkout stays at its base throughout drafting. If even control metadata must be volatile, abandon the session after loss of authority state and refuse automatic recovery.

- **Roles.** A leader batches cuts. At least three voters independently validate the transition before it can be proposed. Only a committed Raft entry can advance the root. At application, reject stale configurations, parents and generations. Require three attestations to the applied configuration, term, index, session, parent and candidate digest after durable commit. The same rule protects publication fences. An abandoned leader's validation signatures cannot authorize a transition. Each voter keeps its own key. Reuse Nexum quorum proofs and [authority checkpoints](../../internal/swarm/commitment/v3/authority.go). The current local signer-map API needs a networked voting implementation. Change voters through overlapping old and new majorities.
- **Close.** Finish conflict decisions first. Freeze admission under a new control index. For each stream, have two of its three owners each atomically stop new appends and certificate writes and report their contiguous heads and certificates. This intersects every successful two-owner write in the same incarnation. Reconcile the union and collect missing entries. Retain uncertified tails as pending until re-certified or explicitly withdrawn by the author. Require a final disposition for every entry. If new conflicts or rebases surface, resume under a higher fence and repeat. Never discard an acknowledged tail.
- **Sign.** In strict mode each enrolled writer confirms its final head, including an explicit empty stream, and signs the common final root locally. A contributor also sends its signed Nexum stream seal. Batch these receipts by host. This final barrier preserves v1's contributor guarantees without a 1,000-way barrier on each edit. A missing signer blocks close. Recovery requires reconnecting or explicitly aborting and reopening a new generation with reviewed, re-signed carryover. Show unsent local work as pending.
- **Review.** A separate witness streams the exact base and all evidence blocks, verifies authorizations, signatures and each cut, then regenerates the diff and provenance. Run the affected Fari tests against the candidate in isolation, including Go and Rust trace parity for changed language semantics. Require the ordinary accepted Nexum handoff, matching task generation, artifact digests and independent reviewer. A conflict-free text merge can still be incorrect.
- **Publish.** Commit one intent keyed by checkout, path, generation and accepted root. Bind the expected base and postimage digests and a monotonically increasing fence. A single destination service holds the exclusive checkout write lease and durably enforces the latest fence and intent. Serialize admission of newer fences with the actual rename. Recheck acceptance, generation and base, then use [same-directory replacement](../../internal/scriptum/file.go) and record a durable receipt. If the result is uncertain, reconcile the intent and file under that lease. An exact postimage must never be written twice. A matching base permits retry only when the journal and exclusive ownership establish that no write landed. Otherwise stop for inspection. Reuse the [effect outbox](../../internal/swarm/effect_outbox_delivery.go) recovery pattern. Disable publisher failover until the old publisher is fenced at the destination. External editors must respect the lease.

A majority of voters can survive two voter failures. With three volatile data copies, two failed storage hosts can still block particular streams, even with a healthy control majority. Losing the only two acknowledged copies before the third catches up can lose data. Keep the session blocked on unprovable history. If acknowledged edits must survive simultaneous restarts, offer a separately selected encrypted durable journal and require durable receipts.

### Reducing the wait for 1,000 writers

Even if each writer independently has a 99.9% chance of responding within a deadline, the chance of all 1,000 responding within it is only about 37%. This is an illustrative calculation. A host outage correlates many writers.

Design a second v2 review policy for short-lived workers. Pin the policy in the signed invitation before the first append. Under this policy, a writer can finish early by signing an irrevocable terminal certificate over the session, generation, final sequence, exact prefix hash, allowed integration policy and designated integrator. Include an explicit empty commitment for a writer that made no proposals. Two owners must fence subsequent appends and store the certificate and complete prefix before the worker leaves. A missing terminal still blocks close.

The writer attests to its submitted work only. The integrator and witness sign the final revision. Replay must account for every proposal through each terminal, retain all dispositions and reject unauthorized changes. A final reviewer can tell exactly who saw the combined result. Require explicit policy support in the verifier before enabling this variant. A timeout can never switch a strict session to it.

## Comlink and Fari

Use a dedicated per-host Codex process and memory budget. Keep network work off the live swarm mutex. Reuse [peer discovery](../../internal/comlinkbridge/peer_directory.go), [binary handler registration](../../internal/comlinkbridge/data_channel_v2.go) and [accepted-call checks](../../codex/comlink.go). Require negotiated binary v2 and the in-process handset carrier. The [subprocess carrier](../../internal/comlinkbridge/client.go) cannot send binary data. Never enable generic forwarding of privileged workspace, Codex or Fari MCP requests.

- Use one direct, authenticated connection per active host pair. At 100 hosts the maximum is 4,950 pairs and 99 calls per dedicated identity, within the pinned handset ceiling of 128 when configured. Reserve headroom and measure full connection setup and idle costs. No per-agent call mesh. Only the three assigned owners receive a proposal for storage.
- Negotiate a versioned Scriptum prefix. Bind each message to session, epoch, generation, sender, type and idempotency key. Coalesce up to 25 ms or 48 KiB. Bound encoded proposals to 16 KiB initially. Chunk large manifests with verified lengths and digests. Use byte credits, per-writer quotas and a separate queue for control, receipts and repair. At pressure, return retry timing before accepting new work. Keep unacknowledged edits at the sender.
- Pin a separate conversation ID to each pair, draft, decision and fresh nonce. Multiplex via an outer routing envelope with that ID bound into the signed Fari scope. Verify the inner [Fari stream](../../fari/stream.go), serialize turns per pair and start a fresh stream after uncertain delivery. Preserve the public v0 grammar. Only signed citations enter Scriptum. Pairwise tokens and salt stay off the ring and outside reviewer evidence. A conversation grants no approval.
- Replace the single [swarm-local conversation map](../../internal/swarm/fari.go) capped at 128 threads and 4,096 frames with per-host, byte-bounded inboxes. Admit up to four active threads per writer, 64 retained frames per endpoint per thread, with per-host byte ceilings and explicit backpressure. Pin unresolved citations. Route disputes to representatives and the lease holder with a bounded inbox. A 1,000-way conflict creates one review item with paged proposals, avoiding 499,500 private conversations.

## Evidence and memory limits

Keep the current [registry limits](../../internal/scriptum/registry.go) for v1. It accepts 64 writers in shared mode, 1,024 edits, 4 MiB of encoded history and [8 MiB of proof](../../internal/scriptum/replay.go). Simply increasing those constants would accumulate too much history in every worker.

- Give each writer a bounded Nexum decision ledger per logical segment of 256 proposals. The first signed record in a new segment commits to the previous segment's terminal head and sequence. Keep the signed checkpoint sequence contiguous across segments. Enforce a per-writer limit below the pinned Nexum stream cap of 65,536 checkpoints. The default fixture uses 640 per writer.
- The pinned Nexum decision graph allows 4,096 authors, 65,536 nodes, 262,144 edges and 256 additional parents per decision. Use separate bounded ledgers and a sorted, chunked dependency manifest for cross-ledger references. Include its root and count in the signed content. Independently verify membership, completeness, earlier cut ordering and links to consumed spans during replay. This supports a 1,000-way resolution without a node with 999 parents.
- Retain the ordinary `patch` artifact. Define a versioned `scriptum` root manifest that fits the [artifact size limit](../../internal/swarm/outcome_patch.go). Bind block ordering, byte lengths, digests, authorized signers, cut certificates and the exact postimage. Stream the referenced evidence into the authorized artifact store at submission. Pin the full transitive closure before review and until the retention policy permits release. Refuse submission if any block is absent, substituted or outside the negotiated budget. Keep the trusted base available for offline verification.
- Share one verified file projection per subscribing host. Send compact cut summaries and relevant text deltas, fetch detailed proof on demand and resnapshot lagging readers. A per-writer broadcast of the raw stream at 1,000/s would approach 3.8 GiB/s. Keep pending bodies out of global status, logs and model prompts.
- Account separately for journals, indexes, snapshots, overlays, Fari frames, repairs and verification scratch. Reserve room for close and recovery. Start throttling at 75% of the configured per-host memory budget and stop admitting new proposals at 90%. Never evict acknowledged evidence to admit work. End or explicitly renew a bounded session. Release blocks only after certified discard or verified handoff and retention checks. Tombstone expired epochs to reject delayed traffic.

## Sizing and reproducibility

Run from the Nectere root with the Python standard library.

```sh
python3 benchmarks/scriptum_ring/model.py
python3 benchmarks/scriptum_ring/model.py --writers 2000
python3 -B -m unittest discover -s benchmarks/scriptum_ring -v
```

The default generates **640,000** logical proposal records by arithmetic, using 1,000 distinct routing keys. It computes placements and conflict groups, without generating the payload bytes. At 4 KiB each the unique journal occupies 2,500 MiB and three copies occupy 7,500 MiB. No compression is assumed.

| Hosts | Writers per host | Most streams on one host | Largest raw journal on one host | Normal remote payload, fleet MiB/s | Streams blocked by worst pair of failed hosts |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 100 | 324 | 810 MiB | 10.45 | 92 |
| 20 | 50 | 170 | 425 MiB | 11.04 | 37 |
| 50 | 20 | 83 | 207.5 MiB | 11.45 | 13 |
| 100 | 10 | 50 | 125 MiB | 11.60 | 7 |

These are results for one deterministic assignment, assuming uniform writer rates, round-robin ingress and independent failure domains. The last column counts streams with fewer than two reachable owners. One failed host always leaves two assigned owners. It may take repair before both have the latest prefix. Losing a host also interrupts its local writers.

Remote payload counts direct deliveries to nonlocal storage owners only. The burst multiplies that column by five. Add receipts, encryption, control replication, validator reads, subscriptions, Fari and repair traffic when sizing links. Three validators each fetching the entire new proposal stream once would add up to 11.72 MiB/s of normal proposal traffic before retries. The raw journal column excludes runtime overhead. A 2,000-writer run on 20 hosts places at most 847.5 MiB of raw journal on one host in this fixture.

Start the 20-host trial with a separate 2 GiB store budget per node and additional measured space for validator and gateway work. Size by the busiest projected node, including catch-up headroom. Recalculate before admission for actual rosters and payload distributions. [Default limits](../../internal/swarm/model/types.go) allow 2,048 tree members and 64 eligible local active conversations per daemon. Ten hosts require at least 100 such slots per host plus review headroom if all writers run as local conversations. Validate CPU, model capacity and the [local admission setting](../../internal/swarm/resources/host.go) first. At 100 hosts connection pressure deserves particular attention.

## Rollout and release gates

1. **Offline oracle.** Extend the placement and conflict fixture into Go conformance vectors. Compare incremental verification with a clean replay for shuffled, duplicated and missing ranges. Preserve v1 golden artifacts. Test Unicode boundaries, adjacent changes, insertion gaps, transitively connected overlaps, stale bases and a forked writer. With 100 of 1,000 inserts at one gap and 900 disjoint edits, require exactly one 100-member dispute and 900 clean edits. With all 1,000 at one gap, require zero automatic winners.
2. **Independent processes.** First prove a three-host data round trip with independent keys, then add the five-voter control group on a minimum five-host fixture. Kill a replica after its receipt, drop the certificate acknowledgment, lose the leader after validation, partition voters 3/2, roll the ring epoch and interrupt handoff. Require deterministic recovery or an explicit blocked state. Reject stale fences and incomplete evidence.
3. **Fari pilot.** Start 1,000 synthetic writers on 20 hosts. Repeat at 10, 50 and 100. Exercise both symbol-scoped repository edits and synchronized one-file bursts, with uniform and skewed workloads. Include private simultaneous Fari turns and an offline owner. Run ten minutes, then a longer sequence of bounded sessions to expose leaks. Repeat the synthetic 2,000-writer case after the baseline passes. Run live model workers separately from the database load generator.
4. **Performance targets to validate.** On a healthy test network with peer RTT at most 20 ms, target p95 two-owner certification under 250 ms, p99 under 1 s, p95 visibility of clean edits under 1 s and burst backlog drained within 30 s. Measure successful signed admissions, incorporated edits, outstanding disputes, network bytes, per-host peak RSS, control log growth, validator CPU, seal time and full independent replay time. Report blocked publication separately. Targets remain unverified until measured.
5. **Publication drill.** Change the base externally, withdraw a writer, dissent as witness, substitute one block and crash the writer either side of rename. Every invalid case must stop visibly. A successful run must produce identical evidence roots on independent replay, every submitted ID accounted for, a single accepted patch and exactly one checkout replacement. No publication with unresolved disputes, no silent loss, no duplicate write and no Fari plaintext on storage replicas.

The first [single-round trial](../../benchmarks/scriptum_ring/README.md) exercises independent keys, direct Comlink delivery, two-owner receipts and verified publication. Multi-host admission through MCP still needs membership, repair and destination fencing tests.
