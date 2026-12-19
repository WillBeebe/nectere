# Measuring applied refinements with Memoria

This offline experiment asks how often an added task's claim holds up under an independent check. Nectere supplies candidates. A trusted local evaluator supplies observed outcomes. [Memoria](https://github.com/WillBeebe/memoria/blob/main/docs/usage.md) stores counts and makes forecasts. Nothing here alters the running planner or automatically publishes a decision.

Run from the Nectere root with Node 22+ and a trusted Memoria checkout. The tests use temporary rooms and the shipped Fari runtime, tested at [b302137](https://github.com/WillBeebe/memoria/tree/b3021378093329b34db1ef104453227678daa9f6).

```sh
export MEMORIA=../memoria
tools=experiments/latent-coordination/cogito/memory/refinements
node --test "$tools"/*.test.cjs
MEMORIA="$(cd "$MEMORIA" && pwd)" NECTERE_TEST_REFINEMENT_MEMORY=1 go test ./internal/swarm -run '^TestCogitamus(PassSequence|MemoryPin)$' -count=1
```

The [field-recorder timing sample](field-recorder.csv) contains nine test launches with a real model and a simulated worker. Its outcomes describe proposal handling. It contains no measured truth labels and cannot be published to the bridge. See the [trial notes](../../../../../docs/cogitamus-planning.md#field-recorder-trial).

## Capture what changed

Choose a private directory outside Git, set `PRIVATE` to its path and protect it with owner-only permissions. After refinement ends, before further changes to the plan, save these two local responses in order.

1. Save `GET /api/swarms/{id}/board?format=full&author=cogitamus&kind=system&since=0` as `board.json`.
2. Save `GET /api/swarms/{id}?view=full` for the same swarm as `status.json`.

Alternatively save the `structuredContent` from `nex_board_read` with `{"format":"full","actions":["plan_refinement"],"since_seq":0,"unread_only":false}`, then `nex_swarm_status` without `status_digest`. Keep these original responses private. They can include task descriptions.

```sh
umask 077
node "$tools/candidates.cjs" "$PRIVATE/status.json" "$PRIVATE/board.json" > "$PRIVATE/candidates.jsonl"
```

The export checks consistency and emits one candidate per applied pass. It neither verifies signatures nor determines truth. Each candidate has exactly seven fields. Its `kind` is `applied_refinement_v1`, `pass` is an integer from 1 to 5 and `input_count` is an integer from 1 to 8. Each of `goal_id`, `task_id`, `base_head` and `plan_head` is the lowercase SHA-256 hex digest of the original UTF-8 string, even if the string already looks like hex.

## Decide what counts as evidence

Before seeing results, define one testable claim per added task, the independent evaluator and the check that can confirm or refute it. Verify the signed plan, handoff, result and artifact bytes against trusted identities. Bind the measurement to the task, generation, exact checked artifact and expected test or independent observation. A successful append, worker report, approving vote or forecast alone establishes no truth label.

Keep the original evidence local. Append a JSON object per adjudicated task to a private, ordered `measured.jsonl`. Each row has exactly these fields.

| Field | Required value |
| --- | --- |
| `kind` | `"measured_refinement_v1"` |
| `candidate` | The entire exported candidate object |
| `result_hash` | Lowercase hex SHA-256 of the verified task result, the Nexum result hash |
| `evidence_hash` | Lowercase hex SHA-256 of the independent per-task measurement record, including the result binding |
| `independent` | Boolean `true`, asserted by the trusted adjudicator |
| `outcome` | String `"true"`, `"false"` or `"inconclusive"` |

Use `"inconclusive"` only when the check ran and produced ambiguous evidence. Leave missing or unverified measurements out. Never include prompts, journal text, unused alternatives, synthetic tests or evaluation feedback in a live population. The bridge checks shape, uniqueness and digest syntax. It cannot authenticate the evaluator or verify the underlying evidence. A caller who invents evidence can corrupt a room.

## Replay and forecast

```sh
node "$tools/bridge.cjs" check < "$PRIVATE/measured.jsonl"
room=refinements-v1-study
node "$tools/bridge.cjs" publish "$PRIVATE/bank" "$room" < "$PRIVATE/measured.jsonl"
# Set VERSION to the returned non-null version before the next observation.
node "$tools/bridge.cjs" forecast "$PRIVATE/bank" "$room" "$VERSION" 1 2
```

The default operation is read-only `check`. Only explicit `publish` writes. Give each population, test definition and planner version its own `refinements-v1-<population>` room with one publisher. Replay the full private file in the same order on every update. Exact duplicates count once. Conflicting task or goal/pass labels, reused result or measurement digests, and changes to the published prefix fail closed.

Memoria accepts batches of twelve distinct measurements. `published` counts new batches. `pending` counts the unpublished tail. **The original input file is the only durable copy of that tail.** Keep it and append future measurements to it. With fewer than twelve observations there is no initial version. Only aggregate counts and batch fingerprints enter Memoria. Protect the directory and version pins. A digest checks integrity given a trusted pin.

Forecast arguments after the pinned digest are the pass and input count. Each uses buckets 1, 2 and 3 or more. Outcomes A, B and C mean true, false and inconclusive. The reader reports exact counts, smoothed probabilities and a null prediction on ties or empty contexts. Log the version before observing a new result. Compare against a held-out baseline before changing behavior. These conditional frequencies cannot show whether an extra pass caused a better plan.

## Read a frozen forecast in Nectere

The optional background reader in [Nectere](../../../../../internal/swarm/refinement_memory.go) uses a pinned version for the entire review. Only configure this on a daemon dedicated to the same population. Set the following in the daemon environment after verification and publication.

```sh
export NECTERE_REFINEMENT_MEMORY_DIR="$PRIVATE/bank"
export NECTERE_REFINEMENT_MEMORY_ROOM="$room"
export NECTERE_REFINEMENT_MEMORY_VERSION="$VERSION"
```

The version and forecast are visible to readers of the swarm board. An applied pass receives a `memoria_forecast` of `true`, `false`, `inconclusive`, `abstain` or `unavailable`. These are forecasts, even when expressed as true or false. They never become measurements automatically. The exporter leaves them out of candidate data. Unset all three variables to disable the reader.
