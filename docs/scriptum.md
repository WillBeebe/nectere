# Scriptum

Two workers can edit different parts of the same line while the checkout stays at its original contents. One task holds the file lease. The coordinator invites other workers to propose changes to that task in memory. The leased worker submits one unified diff and its signed history for normal Nexum review.

Scriptum is the edit protocol. [Codex](codex.md) is the in-memory ring database that can store its signed edits. All three MCP editing modes use one daemon. The [Codex and Scriptum trial](../benchmarks/scriptum_ring/README.md) uses the public Codex package to run 1,000 synthetic writers in 20 independent processes over Comlink.

## Enable a checkout

Set `NECTERE_SCRIPTUM_ROOT` to the absolute path of a trusted checkout in the **dag-runner environment** before starting the daemon. Include the same directory in the swarm's `workspace_uris`. The daemon uses the configured root even if a later tool call supplies a different directory. Leave the variable unset to disable Scriptum.

Use local workers with a shared workspace. Create an integration task with an independent witness, the file in `owned_paths`, and exactly `["patch","scriptum"]` as its outputs. Have the integrating worker claim it. Tell the workers to make all changes with Scriptum. Normal editors, builds and tests see the old file until publication.

## Edit one line together

Suppose `policy.go` starts with the following bytes, including LF line endings.

```go
package policy

import "time"

const delay = 5 * time.Second
```

The coordinator creates the task with `nex_task_create`. In these examples `S` stands for the actual swarm ID. The workers are named `budget` and `units`. The verifier is named `review`.

```json
{"swarm_id":"S","name":"delay","purpose":"Use a 250 ms retry interval","owned_paths":["policy.go"],"outputs":["patch","scriptum"],"witnesses":["review"]}
```

After `budget` claims `delay`, the coordinator calls `nex_workspace` to open it.

```json
{"action":"scriptum_open","swarm_id":"S","task_name":"delay","path":"policy.go","contributors":["units"]}
```

Both workers can call `nex_workspace` with `action="scriptum_read"`, `swarm_id="S"` and `task_name="delay"`. Use the returned `revision` in place of `R0`. Offsets count UTF-8 bytes from zero. The `budget` worker sends the first call and `units` sends the second. Either can arrive first.

```json
{"action":"scriptum_edit","swarm_id":"S","task_name":"delay","revision":"R0","offset":45,"before":"5","after":"250","reason":"Allow four intervals per second"}
```

```json
{"action":"scriptum_edit","swarm_id":"S","task_name":"delay","revision":"R0","offset":54,"before":"Second","after":"Millisecond","reason":"Represent subsecond intervals"}
```

Scriptum translates offsets through intervening disjoint changes and checks the exact old text. Empty `before` inserts and empty `after` deletes. If ranges overlap or two inserts target the same gap, read again and decide how to edit the new revision. A conflict leaves the draft unchanged.

## Edit with Codex

Choose this mode when each writer will contribute one independent edit to the same original file. After the task claim above, the coordinator opens the draft with the following `nex_workspace` call. Leave `replicated` unset. This draft has its own Codex session, separate from general `nex_codex` memory.

```json
{"action":"scriptum_open","swarm_id":"S","task_name":"delay","path":"policy.go","contributors":["units"],"backend":"codex"}
```

1. Both workers use the opening revision for the two `scriptum_edit` calls above. The daemon signs each edit with that worker’s local key and replicates it to three in-process owners. An identical retry is safe. A second, different edit from the same worker fails.
2. A worker can optionally cite a [Fari conversation](fari.md#talk-about-a-proposal) scoped to this task. Leave `decision` unset when sending the message. Pass the verified frame ID as `fari_id` on the edit. The proof contains the signed commitment and keeps the conversation text private.
3. Once every writer has contributed, the coordinator or a writer calls `scriptum_sync`. Until then, reads show the original file.

```json
{"action":"scriptum_sync","swarm_id":"S","task_name":"delay"}
```

Sync verifies the certificates and signatures and shows `const delay = 250 * time.Millisecond` in the preview. If changes overlap, Scriptum withholds each conflicting group and previews independent edits. Any conflict blocks reporting. Discuss the changes, then have the coordinator call `scriptum_discard` and open a fresh round. The three-replica mode below supports in-place resolution and multiple rounds.

For a clean round, the lease holder reports the synced revision. The daemon uses the pinned writer keys to confirm that revision. An independent witness must still review the submitted proof. Follow [review and publication](#review-and-publish) to write the file once.

## Three independent replicas

Set `replicated` when opening to give the leased worker and exactly two other local workers their own in-memory views. All three start with the same path, base digest, task generation, signer roster and fresh nonce. Only the leased worker can report a result. The coordinator and witness see that worker's view.

For the example above, invite a third worker named `naming` and open this way instead. Each line is a separate `nex_workspace` call. The coordinator opens, then `budget`, `units` and `naming` each edit the original revision `R0`.

```json
{"action":"scriptum_open","swarm_id":"S","task_name":"delay","path":"policy.go","contributors":["units","naming"],"replicated":true}
{"action":"scriptum_edit","swarm_id":"S","task_name":"delay","revision":"R0","offset":45,"before":"5","after":"250","reason":"Allow four intervals per second"}
{"action":"scriptum_edit","swarm_id":"S","task_name":"delay","revision":"R0","offset":54,"before":"Second","after":"Millisecond","reason":"Represent subsecond intervals"}
{"action":"scriptum_edit","swarm_id":"S","task_name":"delay","revision":"R0","offset":37,"before":"delay","after":"retryDelay","reason":"Distinguish the retry interval"}
```

A writer can make further edits against its local revision. Other replicas keep their own text until a writer or coordinator calls the following action.

```json
{"action":"scriptum_sync","swarm_id":"S","task_name":"delay"}
```

All three now read `const retryDelay = 250 * time.Millisecond`. Use the new common revision for the next edit or report. A sync with no new proposals returns the same revision.

### What sync verifies

Three private, bidirectional Comlink circuits run **inside one daemon**. Each writer sends only its new signed checkpoints to the other two. Each recipient verifies the streams and replays each branch against the exact text its author saw. Scriptum translates disjoint edits in the pinned roster order. The new revision commits to the previous round, cumulative counts and each changed branch tip. A failed transfer leaves all three original drafts available for retry.

Sync requires all three replicas to converge. Reporting also requires all edits to have synced. There is no automatic failover or persistence of an unreported draft. The in-memory MCP path does not enroll remote workers or transmit source over the general packet mesh.

### Resolve a conflict

Intersecting changes or two inserts in the same gap withhold the **entire round**. The returned text stays at the last common revision's contents. `draft.conflicts` lists all withheld decision IDs in branch order, and `draft.pending[id]` gives each original proposal. A disjoint edit in that round must also be considered in the resolution. The conflict revision commits to the withheld proposals, so use that revision even though the text did not change.

The writers can [discuss a decision in Fari](fari.md#talk-about-a-proposal). Suppose two workers changed `250` in the synced example to different numbers. After sync, the lease holder chooses `200` and cites a verified frame `F` from a conversation about one of the competing decisions. The citation is optional.

```json
{"action":"scriptum_resolve","swarm_id":"S","task_name":"delay","revision":"CONFLICT_REVISION","offset":50,"before":"250","after":"200","reason":"Use the agreed five-attempt interval","fari_id":"F"}
{"action":"scriptum_sync","swarm_id":"S","task_name":"delay"}
```

One resolution splice must express the complete outcome of that round. Use a larger range if needed. To reject the whole round and retain the common text, use offset zero and empty strings for both `before` and `after`, with a reason. The original proposals remain in the evidence. A normal edit or report cannot bypass a pending conflict. After sync, read the result and follow the review and publication steps below.

## Review and publish

1. The integrator reads the current revision and checks `draft.text` and `draft.patch`. A span covers the half-open byte range `[start, end)`. Look up its `decision` in `draft.decisions` to see the signed reason, any replaced decisions in `parents`, and that author's `previous` decision. Imported bytes have no attributed signer.
2. The integrator calls `nex_workspace` with `action="scriptum_report"`, the swarm ID, task name and **latest revision**. This freezes that exact revision and reports both artifacts. The normal task artifact store now contains the diff and evidence, including intermediate edits and reasons. Treat them as source code.
3. The witness calls `scriptum_read` again. A sealed report is replayed from the submitted artifacts. Inspect the result before using `nex_witness_review`. Resolve the task normally with `nex_task_resolve` or automatic settlement.
4. After acceptance, the coordinator calls `nex_workspace` with `action="scriptum_apply"`, the swarm ID, task name and the same reviewed revision. Scriptum verifies the accepted handoff, worker, generation, approval and both artifact digests. It replays the edits, reacquires a write lease, checks the current file against the base, and replaces the file once by a same-directory rename. Git's index and HEAD stay unchanged.

Acceptance releases the original lease and can unlock downstream tasks. Schedule work that reads the checkout after apply succeeds. Another lease blocks publication until it is released. If the file has changed, preserve those edits and start from the new base. The coordinator can call `scriptum_discard` with the swarm ID and task name to drop a draft, including after rejection or reassignment. Discard does not settle the task.

## Boundaries

- One live draft per swarm, one existing UTF-8 regular file up to 2 MiB. Symlinks and Git metadata paths are refused.
- A shared draft allows 64 writers including the integrator, 1,024 edits and 4 MiB of encoded checkpoint payloads. A Codex round allows up to 4,096 writers subject to swarm limits, 16 KiB per signed proposal and 8 MiB for the combined proof.
- Each worker has a signed Nexum stream. Every edit binds its observed revision, the preceding local revision and a signed decision. The final revision commits to the task, generation, file, roster, original bytes and exact history. Equal final text can have different histories.
- Drafts disappear on restart or swarm shutdown. Apply before finishing the swarm. For offline verification, retain the original bytes and a trusted revision. Call `scriptum.Replay(base, revision, evidence)` with the exact `scriptum` artifact. Replay alone grants no write permission.
- Other editors must honor the lease during the final check and rename. A crash during publication can leave a `.scriptum-*.tmp` file that blocks a retry. Verify the checkout and that no publication is running before recovering it.

Run the local tests from the repository root.

```sh
go test -race ./codex ./internal/scriptum/... ./fari
go test -race -run '^Test(Scriptum|Codex)' ./internal/mcp
```
