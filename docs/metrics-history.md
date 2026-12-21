# Local metrics history

Use this to compare daemon activity across restarts. Collection is **off by default**. Set `NECTERE_MEMORIA_METRICS=local` in the **runner's** environment and restart the runner normally. A telemetry opt-out (`NECTERE_TELEMETRY_DISABLED` or `ANTIGRAVITY_TELEMETRY_DISABLED`) takes precedence. Setting a variable only in a shell running `dag-ctl` does not configure an existing daemon.

With the daemon running, allow at least one 30-second interval and run:

```sh
dag-ctl memoria metrics --since 24h --json
```

The read targets the local daemon, not the database. It does not start a runner. Query durations are positive and at most 720 hours. Whole days like `--since 7d` are also accepted. The existing live telemetry endpoint still shows process-local totals: **do not add those totals to history**. History does not include separate CLI processes or the optional usage journal.

## Interpret the result

* `daemon_all` covers this daemon's activity, including any exercises. The initial sample establishes a baseline; subsequent samples contribute deltas. Gauges such as the number of in-flight readers are the last observed values, not sums. `mcp_error_rate` is a fraction and is null without calls. Counts can straddle a sample boundary because the live instruments update independently.
* `p95_buckets` gives ranges, not precise timings. Duration buckets have upper limits of 1, 5, 25, 100 and 500 milliseconds, then 2, 10 and 60 seconds, then overflow. The `comlink_bytes` limits are 256 bytes, 1, 4, 16, 64 and 256 KiB, 1 and 16 MiB, then overflow. Each observation goes in **one** bucket. Empty histograms have no percentile.
* `live_completed_roots` is a separate population. `tasks` and `accepted` count only tasks owned by eligible completed roots, not children or individual attempts. The four `elapsed` entries count accepted tasks taking under 60 s, 60–299 s, at least 300 s, or unknown, from first claim to last report. `rework` counts accepted tasks with 0, 1, 2 or more, or unknown recorded code reworks. These are **not** success rates across all attempted swarms.
* Check `covered_ms`, `gaps`, `incomplete_boots` and `health` before comparing periods. `health.readable=false` means the result contains diagnostic information only; `health.stopped=true` means the writer has stopped. `health.checkpoints_stopped=true` means only process sampling stopped: committed history and independent root capture remain available. `health.earliest_ms` is the earliest retained observation end time across all windows. Fix unsafe directory permissions or investigate a damaged store before restarting. Missing coverage is not zero activity. An unclean stop can lose the last interval, normally up to 30 seconds and longer during an outage. A retry may span multiple intervals. A normal stop attempts a bounded final checkpoint.

## Storage and recovery

The runner uses a private SQLite ledger in `memoria/metrics` under its data directory. Keep it on a local filesystem. The database, WAL and local deduplication key are private to this installation. Do not copy a live database separately from its WAL. History has no peer export. The format contains fixed metric names and numeric aggregates; task names, paths, prompts, arbitrary labels, tool names and raw swarm IDs are not ledger fields.

Checkpoints and baselines commit together. Retried observations do not increment counts twice. Eligible completed roots are recovered from retained local swarm state on startup and periodically; the completion notification is just a hint. Root recovery requires the local SQLite swarm backend. A deleted source or a missing eligibility marker cannot be reconstructed. Old unmarked runs are not imported. The default retention target is 48 hours at sample resolution and 30 days for hourly summaries and root outcomes. Intervals and compacted hours are included by their last sample, so `start_ms` can precede the requested window. Expired data is excluded from reads and swept in bounded batches. The disk budget is 256 MiB. A storage failure must not prevent swarm execution.

To stop collecting, unset the opt-in and restart. This does not erase committed history. To reset history, stop the runner, confirm the data directory and remove **only its `memoria/metrics` subdirectory** as one unit. Do not remove the sibling prediction rooms. This feature does not train models, update prediction pins, route tasks, or change `NECTERE_COGITAMUS_MEMORIA`.
