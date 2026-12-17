# Fari

Use `nex_fari` for a signed conversation between two local swarm members (see [fari.fyi](https://fari.fyi) for the protocol overview). A worker can ask exactly which proposal another worker meant, get a clarification, and cite the answer in a [Scriptum](scriptum.md) edit. Fari works in ordinary swarms too. It needs no language model, training set, external service or separate installation.

For Go callers, the [public Fari package](../fari/README.md) implements the Fari v0 (`fari/stream/v0`) and v1 (`fari/stream/v1`) frame grammar, decision verification and a binding for accepted Comlink handset calls. `nex_fari` uses `fari/stream/v1` by default; `fari/stream/v0` remains supported for Go callers (`fari.New`) and legacy citations.

## Ask for clarification

Each call below uses `nex_fari`. Substitute the current swarm ID for `S`. The sender and recipient must be different active members. Each caller speaks under their own verified member identity. The examples use the names `budget` and `units`.

First, `units` sends a statement to `budget`.

```json
{"swarm_id":"S","action":"send","peer":"budget","kind":"say","text":"Use a quarter-second retry interval."}
```

The result includes the verified frame in `frames[0]`. Its `id` identifies this exact signed turn. The thread's `root` commits to its history. On receipt, `budget` can discover the thread and read it.

```json
{"swarm_id":"S","action":"inbox"}
{"swarm_id":"S","action":"read","peer":"units","after_seq":0,"limit":16}
```

A read returns up to `limit` frames and at most 4 MiB of encoded response data. When `next_after_seq` is present, pass it as `after_seq` on the next read. Stop when the cursor is absent. Each page describes one snapshot of the published conversation.

With the original frame ID in place of `F1`, `budget` asks a question.

```json
{"swarm_id":"S","action":"send","peer":"units","kind":"which","reply_to":"F1","text":"Do you mean 250 ms per attempt or for all attempts?"}
```

After reading the question, `units` substitutes its ID for `F2`.

```json
{"swarm_id":"S","action":"send","peer":"budget","kind":"clarify","reply_to":"F2","text":"250 ms per attempt."}
```

Use `after_seq` to page from the last frame you received. The limit defaults to 256 and can be at most 1,024. A completed message can wake the recipient through the usual peer rate limiter. The wake carries no message text. Check the inbox even if a notification did not arrive.

## Talk about a proposal

When the participants are both writers on an open Scriptum task, supply the same `task_name` and optional `decision` on every send and read. Each combination opens a separate conversation tied to the current draft. For a contested round, use an ID from `draft.conflicts`. Both replicas must already know the decision.

```json
{"swarm_id":"S","action":"send","peer":"budget","task_name":"delay","decision":"D","kind":"say","text":"Keep the subsecond unit and use 250."}
```

For a [Codex-backed Scriptum round](scriptum.md#edit-with-codex), send the message with the task name and leave `decision` unset. Each writer works against the same opening revision.

A participant can cite a complete frame using `fari_id` on `scriptum_edit` or `scriptum_resolve`. Resolving requires a conversation about a currently withheld proposal when a citation is supplied. The edit still needs a reason and an exact splice. A message never approves, merges or publishes code.

The citation shares a signed commitment with reviewers, including the signer, dependency links, scope and call identifier. The private tokens and salt stay in the conversation. Replay checks the writer pins, draft, proposal, ledger and signature. Understanding the message requires a separate disclosure from the participants.

## Tokens and lifetime

- Supply `text` or `tokens`. Text uses one token per UTF-8 byte in the range `0xfd00` through `0xfdff`. A sequence of those tokens decodes to text when the bytes form valid UTF-8. Other vocabularies remain arrays of unsigned 16-bit integers.
- Under the default `fari/stream/v1` protocol (`nex_fari` and `fari.NewV1`), a frame carries up to 4,096 tokens (4,096 UTF-8 bytes when supplying `text`), with a 32 KiB canonical envelope limit per frame. For longer messages use `part`, successive `part` frames referencing the last part and a final `end`. The assembled multipart stream limit is 65,536 tokens (65,536 UTF-8 bytes). Legacy `fari/stream/v0` (`fari.New`) remains supported at the original 256 tokens per frame (2 KiB canonical envelope) and 4,096 tokens per multipart stream (and is cryptographically domain-separated from v1). Use `cancel` to abandon a stream. The [protocol guide](../fari/README.md#conversation-rules) covers `echo`, `refer` and `teach` too.
- The normal daemon runs two independent endpoints on a private, encrypted Comlink circuit in RAM. Independent conversations run concurrently on a bounded `fari.Pool` (8 workers) off the swarm lock, while turns within one conversation stay strictly FIFO in their own keyed lane. The daemon and participating hosts handle plaintext. Other members cannot read the conversation through this tool. No board post is created. Host transcripts can still contain tool arguments or replies.
- Each swarm holds up to 2,048 threads and 65,536 frames in memory. Draft conversations close on apply or discard. Others end with the swarm. Shutdown loses live history. Queue rejection and cancellation before work starts preserve published history. Publication and wakeups follow turn order. An uncertain delivery after signing closes the affected pair’s call. A new conversation gets a fresh ledger.
- The public API supports caller-owned Comlink connections. The MCP path serves members on one daemon and excludes generic remote forwarding. The `google3` build has the stream API only, without the in-process handset transport.

## Inspect a model pin

A member’s dashboard details can show the [enrollment policy](../internal/swarm/member_pin_policy.fari) that selected its pin. The saved decision holds the source SHA-256, seven Boolean facts, the matched rule, ruling and reason. It omits prompts, raw model names and quota text. Older members and members that bypassed the policy may have no record.

The dashboard requests `GET /api/swarms/{id}/members/{name}/pin-replay` on demand. [Replay](../internal/swarm/member_pin_policy.go) reruns the saved facts against the compiled rule without changing the swarm. A `match` confirms consistency with that rule. `different_source` reports a policy revision, `changed` reports a result mismatch, and `unavailable` indicates a missing record. Replay cannot authenticate the saved facts.

## Hear a storage decision

[state_dirty_projection.fari](../internal/swarm/state_dirty_projection.fari)
chooses which records to copy when a swarm saves changes. Its three input
notes say whether the store implements selective writes, opts in to them,
and needs a complete replacement. Each yes raises that note by one octave.
The program compares the request with the eligible pattern and returns
`rows` or `full` at `/snapshot`.

With `faric` on PATH (built from `wire/cmd/faric` in [`WillBeebe/fari`](https://github.com/WillBeebe/fari); experimental and not yet independently audited), play the two branches from the repository root.

```sh
out=$(mktemp -d)
program=internal/swarm/state_dirty_projection.fari
faric check -wav "$out/source.wav" "$program"
faric check -o "$out/recovered.fari" "$out/source.wav"
cmp "$program" "$out/recovered.fari"
faric run "$program" -plan -input '<08><10><05>' -wav "$out/rows.wav"
faric run "$program" -plan -input '<08><10><12>' -wav "$out/full.wav"
```

The first recording spells the code without executing it. Run recordings also carry execution events and sustained notes. Keep them private. The [sound guide](https://github.com/WillBeebe/fari/blob/main/docs/fari3.md) covers the 64-symbol Fari 3 source alphabet and the separate spelling of all 65,536 wire token values.

On each save, [the persistence code](../internal/swarm/projection_persistence.go)
passes those notes to [`DirtySnapshotChoice`](../internal/swarm/state_dirty_projection_gen.go).
The compiled function evaluates the comparison in the caller's process.
Only a successful `rows` response selects individual records. Any other
response or error falls back to a full snapshot. Saving stays silent.

### Declaring a Fari port

A package declares each compiled Fari port in `fari.gen.json` or
`<name>.fari.gen.json`, using named manifests so multiple ports in one package
do not collide. Each manifest sets an optional `package` name and a `programs`
list whose entries give `source` (the `.fari` file), `func` (the exported Go
function, defaulting to `Run`), optional `route`, and `output` (the committed
`*_gen.go` file carrying its `Source SHA256` header). For example,
[projectiongen/fari.gen.json](../internal/swarm/projectiongen/fari.gen.json)
declares `state_dirty_projection.fari`, function `DirtySnapshotChoice`,
route `/snapshot`, and committed output `state_dirty_projection_gen.go`:

```sh
faric go -package swarm -func DirtySnapshotChoice -route /snapshot \
  internal/swarm/state_dirty_projection.fari
```

The shared runner in [internal/faribuild](../internal/faribuild/library.go)
discovers every `fari.gen.json` and `<name>.fari.gen.json` manifest under the
repository (runnable via `go run ./internal/faribuild/cmd/farigen`, or
`go generate -run projectiongen ./internal/swarm` for the snapshot policy alone). Keep each committed `*_gen.go` file alongside
its source so plain `go build` works without `faric`. When `faric` is absent
from `PATH` (and `FARIC` is unset), `make generate-fari` runs
[schedgen](../internal/mcp/schedgen/main.go) for the MCP schema overlay and
verifies the `Source SHA256` header in every declared `*_gen.go` file, failing
if any source digest is stale or missing.

### Compiler and runtime synchronization

The [Fari wire module](https://github.com/WillBeebe/fari/tree/main/wire) owns the compiler and runtime. Place the checkout beside Nectere or pass `FARI_WIRE=/path/to/fari/wire` to either target. Both build a temporary compiler from that tree, bypassing any installed `faric`.

```sh
make sync-fari
make check-fari
```

The first command updates the [runtime snapshot](../internal/faricore/NOTICE) and all manifest outputs. The second byte-checks both without rewriting them. The snapshot includes the shared scheduler and public Comlink handset adapter. Each generated file records a source digest. Review and commit the generated changes with their policy or runtime changes. Ordinary Nectere builds use those checked-in files. `make generate-fari` also maintains the separate MCP schema overlay.

Use a named `decision` for each independent rule in a shared file. The manifest’s `func` becomes a prefix and each decision receives its own typed inputs and result. Omit `route` for these programs. Use a direct `route` for a single scalar predicate. For substring policies preserve overlaps across `limits.V1.InputTextBytes` (65,536 bytes) with [faritext](../internal/faritext). Source literals remain limited to 2,048 bytes.
