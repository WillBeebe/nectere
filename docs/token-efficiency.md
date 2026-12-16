# Reducing token use in Nectere

Nectere controls how much coordination data it sends and when it asks for a checkpoint. The harness retains ownership of conversation history, tool results and summarization. Jev can recommend a checkpoint from task metadata, cache counters and recent activity. It never selects messages to delete.

## Fewer repeated requests

- When task creation and the Jev observer share a runner, an untagged task reuses its local cost decision for outcome tracking. A shadow-only evaluation runs once after creation. Explicit tiers, independent runners and remote fallback keep their separate routing rules. The existing tier floor and upward-only overrides still apply.
- Mid-task tapering skips the decision call when no model change or graph split advisory is possible. The watchdog runs taper first and considers a separate compaction when the model stays put. Disabling taper leaves standalone compaction available.
- For a polling coordinator, request `nex_swarm_status(swarm_id=…, status_digest="start")`. Retain the full status and pass back its digest with `after_seq=swarm.board_seq` and `wait_seconds=20`. On `unchanged=true`, reuse the previous coordination view. Omit the digest for a full refresh, including after a context reset. A digest saves model input. The server still builds and hashes the view. Hosts that can park should keep using `nex_wait`.

## Live Antigravity checkpoints

The Antigravity driver sends the native `/compact` command with the worker's continuation. A model change can include this command in the same turn. Unsupported local drivers and plain interactive wake streams skip compaction. A Comlink worker checks support on its own host, so update the receiving peer too. The separate `agy conversations compact` command operates on saved idle conversations and is outside this workflow.

By default, standalone compaction runs in **shadow**. An active model taper can still request a checkpoint on a model change. To observe without either kind of checkpoint, set both controls explicitly. The following commands change the selected daemon's persisted policy.

```sh
dag-ctl jev policy show --json
dag-ctl jev policy set --compact-mode shadow --compact-on-model-switch=false
```

For a controlled trial on a daemon with Jev and a capable host, use a fresh experiment ID. This example enables standalone treatment on 10% of tasks and keeps switch checkpoints out of the comparison.

```sh
dag-ctl jev policy set --compact-mode ab --compact-treatment-pct 10 \
  --compact-experiment-id warm-context-01 --compact-adaptive=true \
  --compact-on-model-switch=false
```

Use `--compact-mode off` to stop both kinds of compaction. Use `--compact-adaptive=false` to disable only the local predictor. Its environment default is `NECTERE_COMPACT_ADAPTIVE=true`. An absent decision runner leaves the conversation alone.

## How the local predictor works

The predictor keeps up to 32 completed task lengths per model rank, cost tier, metering class, read-only flag and local or remote placement. Each length is the difference in model call counts between claim and report. It admits live first-generation acceptances without dissent, rework or a Nectere checkpoint. A/B runs contribute controls only. It excludes stale mid-task samples and ignores replay and stress traffic. It retains no text and resets on restart, experiment change or disable.

For a worker seven calls into its task, consider comparable tasks that lasted more than seven calls. With at least 12 examples, estimate the 90th percentile of the remaining calls. Use this estimate only mid-task, with at least 50% last-call cache hits, a warm cache, no recent errors and context below twice the applicable threshold. Sparse history or a worker that outlasts its peers falls back to Jev.

If even that estimate fails to recover the summary's token cost, the treatment keeps the context and skips the Jev call. Token-metered workers also check estimated dollar savings. A positive forecast alone can never trigger compaction. The normal decision, confidence, lease, safe-step, cooldown and generation checks still apply. Shadow and control workers retain their Jev evaluations.

The estimate assumes a 4,000-token summary and a retained prefix of 20%, with a 16,000-token floor. The first reduced turn writes the new prefix. Later turns read it. Prices approximate the worker rank and can differ from actual billing, especially with checkpoint model offload.

## Check results

Inspect `GET /api/telemetry/jev/compaction?experiment_id=warm-context-01` on the owning daemon. Compare `total_predicted_keeps`, `total_skipped_decision_calls`, `total_switch_compacts`, `cost_valid_count`, cache reads and first-generation acceptance. Reported counterfactual savings are estimates. Use [quota and usage snapshots](SWARM_QUOTAS.md) and matched tasks to measure actual changes. Check rework and acceptance before increasing treatment.

For a repeatable offline check, run the mocked routing and checkpoint tests and save the synthetic 100-task poll responses.

```sh
go test ./internal/swarm -run 'SharedCostRouterCorrelatesOnce|CompactHistory|CompactEconomics|CompactFailedSwitch'
out=$(mktemp -d)
go test ./internal/mcp -run '^TestSwarmStatusDigestPoll$' -count=1 -v -artifacts -outputdir "$out"
```

In the mixed fixture, two untagged tasks and one explicit task required three router calls, down from five. A sample unchanged poll fell from about 2,786 to 24 Markdown tokens using o200k_base. Counting the request arguments as well gave roughly a 53-fold reduction for that poll. Identifiers vary. Neither fixture measures end-to-end build throughput.
