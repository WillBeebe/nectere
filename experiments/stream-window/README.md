# Stream window toy simulation

This is a deterministic discrete-event resource model, **not a model benchmark or a claim about intelligence, cognition, or output quality**. Every throughput, size, and capacity is an illustrative assumption. It uses only the Python standard library and makes no network requests.

From the repository root:

```sh
python3 -B experiments/stream-window/sim.py
python3 -B experiments/stream-window/sim.py --gaps 0,50,100 --counts 5,21 --output experiments/stream-window/report.json
python3 -B -m unittest discover -s experiments/stream-window -v
```

The default produces JSON on stdout; `--output` writes it to a file. The cross-product sweep uses milliseconds and background request counts, with all assumptions recorded per run. Options include `--slots`, `--correction-ms` and `--kv-budget-bytes`; further parameters are in the `Config` dataclass. Rejects invalid capacities, times, and counts. Reports stop as soon as the corrected request emits its first token, so counts are observations up to that point, not full-run totals.

## Model

- **Single:** one background request. **Staggered:** launch 21 requests 50 ms apart by default. **Parallel:** launch the same count at time zero. **Relay:** each request schedules the next after its first token plus the gap; this represents a serially growing branch, not a full tree or a real model's dependency graph. A background request emits up to 128 tokens. At capacity, a new background launch cancels the oldest active background request; by default the 21st launch replaces request 0. The relay may not reach 21 before measurement stops.
- The correction is a separate arrival at 1050 ms by default. It is admitted immediately in an extra foreground position, independent of the background launch schedule; it does not cancel background work. All jobs still share resources. Its first decoded token is deemed eligible because it includes the correction; the measured latency is elapsed time from correction arrival to that token. Background tokens strictly after correction arrival and before that token are counted as stale, regardless of whether an application would display them. Times within 1e-12 seconds of correction arrival are treated as simultaneous and excluded.
- Cold prefill computes the 128-token common prefix; a corrected request also prefills a 32-token suffix. One fully computed common prefix can remain in the shared KV cache if `prefix_tokens * kv_bytes_per_token` fits the budget (2 MiB by default). Once any cold prefill finishes, subsequent compatible launches reuse it and only process their suffix; jobs already prefilling do not switch mid-flight. The correction is assumed to preserve the prefix exactly. Zero budget forces cold starts. This intentionally omits private KV, eviction policies, partial-prefix caching and actual allocation overhead.
- A prefill or decode token has fixed compute and bandwidth costs and a per-request speed cap. At each arrival or completion, each active job gets an equal, non-redistributed share of each resource; its token rate is the minimum of its speed cap, compute share divided by compute cost, and bandwidth share divided by bandwidth cost. Rates change at every event. Idle resource shares are not redistributed, so this is a conservative toy scheduler, not a realistic batching model. No scheduling overhead or network latency is modeled.
- Simultaneous arrivals are handled in insertion order before completions, and completion ties by request ID (the corrected request has ID -1). Hence a background token simultaneous with the first eligible token is excluded. Eviction may discard an unfinished prefill or partially generated request.

The JSON exposes warm/cold prefill counts, cache fit, background launches, peak active background jobs, evicted request IDs, stale tokens, and the correction latency and absolute first-token time. These are sensitive to every assumption; compare scenarios within this toy model rather than treating the numbers as predictions.

## Test whether the prefix is ready in time

Compare the default run against `python3 -B experiments/stream-window/sim.py --prewarm`. Prewarming assumes prefix computation finished before the measurement window. A prefix larger than the configured budget still misses. Check `correction_prefix_hit` separately from `cache_fits`.

At 50 ms spacing in this toy configuration, all 21 background requests start before a common prefix finishes. The correction also misses, even with enough memory. Starting with the same prefix already resident reduces simulated correction latency from 5,780 ms to 1,376 ms. The 21st launch evicts request 0 in both runs. Raising the gap to 100 ms also allows reuse, but changes how many background requests are active when steering arrives.

For a hardware trial, record the exact shared token prefix, private suffixes, cache residency at arrival, queue time, time to the first corrected token, and how many obsolete tokens actually reached the user. Include prewarm time in end-to-end startup cost. Check whether the result follows the correction separately.
