# Shared run history

Comlink peers can list run summaries and request graph details. A registry can also forward runs from other origins. Each permission applies at the host serving the data. Use a nonempty explicit peer list to keep the summary audience independent of workspace and operator peers.

## Configure exports

| Runner environment | Meaning |
| --- | --- |
| `NECTERE_COMLINK_HISTORY_ENABLED=false` | Disable shared history |
| `NECTERE_COMLINK_HISTORY_PEERS` | Explicit comma-separated summary peers, optionally pinned with `number=public_key` |
| `NECTERE_COMLINK_HISTORY_REGISTRY` | A separately authorized registry peer, optionally pinned |
| `NECTERE_COMLINK_HISTORY_DETAIL_PEERS` | Subset allowed to request graph snapshots |
| `NECTERE_COMLINK_HISTORY_RELAY_PEERS` | On a registry, both the origin and recipient must appear for forwarding |

The last two settings accept bare Comlink peer numbers. Leaving one unset preserves the previous permission. Setting it to the empty string denies that operation for everyone. These settings cannot authorize a new history peer. The registry pin is checked first. If the summary peer list is absent or empty, eligible workspace and operator peers can still qualify.

For example, provide the real peer numbers and their pins in the operator environment. To grant one peer graph access and a second peer summary access only, with forwarding disabled, use

```sh
export NECTERE_COMLINK_HISTORY_PEERS="${reader}=${reader_key},${observer}=${observer_key}"
export NECTERE_COMLINK_HISTORY_DETAIL_PEERS="${reader}"
export NECTERE_COMLINK_HISTORY_RELAY_PEERS=''
dag-ctl hygiene doctor --history --json
```

Preview in the runner's environment before restarting it. The preview describes local policy. It cannot confirm remote configuration, peer identity at connection time, or online status. Changing permissions limits subsequent exports. Existing copies, including older cached snapshots, remain with the recipients. A registry must enforce its own forwarding policy.

## What leaves the host

The summary carries run identity, title, lineage, timestamps, state, counts and task buckets. Graph snapshots include names, model labels, task dependencies, phases and review milestones. Keep sensitive information out of titles and names. The local exporter omits conversation IDs, workspace paths, instructions, free-form reports, board posts, ballots and [flight recorder](fari.md#flight-recorder) diagnostics. Registries can still hold signed records from older software. Review those stores before enabling relays.

## Refresh behavior

Page one builds a stable, authorized view of up to 2,000 recent runs. Continuation pages reuse it for up to 30 seconds. The receiver retries changed or expired views and advances the saved digest only after a verified, complete window commits. A concurrent insertion appears on the next refresh. The dashboard warns when a peer window is limited. A smaller local cache requests only the records it can hold.

For equal timestamps and board sequences, a verified pull from the origin takes priority. Otherwise the first pull source owns the tie. Removing a detail hint can stop future fetches while preserving a previously verified local copy.
