# Inspect a swarm's quota

Ask for a snapshot from the conversation that owns or has joined the swarm.

```
nex_swarm_status(swarm_id="…", include_quota=true)
```

The extra `quota` object is opt-in. A normal status poll does no additional quota work. For a swarm hosted through Comlink, pass its **remote swarm ID** so the request reaches its owning harness. A member running on another peer is listed as unresolved when its own quota cannot be measured locally. For the full catalog before choosing a swarm, use `nex_worker_manage(action="models")`.

## Compare two readings

Run the CLI against the sidecar that owns the swarm. Set `NECTERE_RUNTIME_FILE` to that sidecar's runtime file if you use multiple harnesses. The command can also read older sidecars through their existing status, models and usage interfaces.

```sh
dag-ctl swarm quota "$SWARM_ID" --json > before.json
# Run your work, then sample again.
dag-ctl swarm quota "$SWARM_ID" --since before.json
dag-ctl swarm quota "$SWARM_ID" --since before.json --json > after.json
```

Use a separate output file for each sample. The snapshots contain worker names and usage metadata. Keep them private. The CLI queries metadata only and never starts a worker.

## Interpreting the JSON

- **Pools** group models by provider bucket or by the scheduler's inference. Check `inferred` before assuming a shared balance. Even distinct inferred groups can draw on one subscription. Match workers using `pools[].models[].members`. These are the recorded assignments at observation time and can change during a run.
- **Remaining allowance** is `remaining_pct` on a 0–100 scale. Zero means exhausted. Null means unavailable or inconsistent. `reset_at` is omitted when unknown. The harness can cache its catalog. Antigravity can reuse a reading for up to one minute. `observed_at` is the time of the query.
- **Drawdown** is the decrease in percentage points, so 84% to 81% gives `drawdown_pp: 3`. The comparison requires the same swarm and harness. It matches provider bucket IDs or unambiguous overlap of inferred model IDs. Missing data, different windows, resets, increases and ambiguous matches leave the field absent and give a `comparison` reason. Other activity and replenishment can change the balance between samples. You cannot infer the price of a particular worker from this number.
- **Usage** in `local_usage` gives cumulative local conversation counters and a breakdown by label when the harness provides them. Check `partial`, the timestamp and the conversation count. The counters may include earlier conversation history, model changes and subagents. Cache and thinking counters can overlap other totals. `observed_tree_tokens` is a separate best-effort input/output count from swarm status that can include descendants. Avoid summing the two.
- **Budget** in `tree_budget` records Nectere's configured limits and accounting. It is independent of a provider's remaining percentage. [Fabrica](https://github.com/WillBeebe/fabrica) reserves local compute, and [Pactum](https://github.com/WillBeebe/pactum) negotiates budget terms.

For an optimizer, record shared quota and conversation usage as separate signals. Skip missing readings, keep an increase distinct from a measured zero drawdown, and sample on the same host across the same reset window.
