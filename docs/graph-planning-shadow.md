# Graph planning shadow evaluation

This protocol specifies a shadow experiment; it does not claim results. Record the commit, fixture and goal, host, browser/version, viewport, network conditions, sample count, and whether instrumentation is enabled. Keep the same fixture and environment across comparisons. Shadow advice must not change the authoritative plan or execution; record the eventual outcome separately from the prediction.

## First graph paint

For each trial start a monotonic browser clock at the user action that submits the goal and initiates planning. End at the first frame in which a visible provisional graph for that same request has actually been presented, with at least one meaningful node; a loading indicator or DOM insertion alone is not a graph paint. Capture the browser trace or paint instrumentation and correlate by request ID. If only a render callback or animation-frame timestamp is available, label it a paint proxy, not a directly observed presentation. Never subtract timestamps from different clock domains without a measured synchronization procedure.

Record authoritative handoff separately: when the matching authoritative task graph is received and when it is visibly rendered, including errors, timeout, or mismatch. The provisional graph is a preview, not an assignment or execution authority. Verify that authoritative data replaces or reconciles the preview without retaining misleading nodes or selection; record both timestamps and the outcome. Do not count a missing graph or an unobserved paint as a success.

Run cold trials in a fresh browser profile with empty browser caches and no existing page, then warm trials using the same profile and a previously loaded page and assets. State whether the server and OS caches are warm; do not call a browser-cold trial a cold machine. Alternate conditions where practical, repeat enough trials to report sample size, individual durations, median and p95. Report the fraction of all started trials with observed first graph paint strictly below 1,000 ms; include failures and timeouts in the denominator. Report proxies separately and do not infer this fraction from an average or server-only timing.

## Resident readers and capacity

Use the same inputs, reader count, concurrency, warmup, and operation mix for each run; record duration, throughput, latency distribution, failures and peak concurrent in-flight calls. Measure process memory at idle after initialization and at steady load, with the measurement method, sampling interval, baseline and peak. Repeat at increasing concurrency and report measured values rather than treating an extrapolation as a benchmark result. The Cogitamus runtime stats distinguish inference and signed round-trip durations; preserve that distinction, and identify any histogram-derived percentile as approximate.

For a one-GiB budget, use 1 GiB = 1,073,741,824 bytes; 1 GB = 1,000,000,000 bytes. With fixed resident overhead **F** bytes, shared model storage **M** bytes, and measured incremental working set **W** bytes per simultaneously active reader, the simple capacity estimate is `max(0, floor((1,073,741,824 - F - M) / W))` for W > 0. Count shared weights once; count per-reader model copies in W if they exist. The embedded listener and graph readout byte counts describe payload storage, not total process memory or in-flight working set. Estimate W from the measured memory slope across concurrency levels, document uncertainty and headroom, and label the result inferred; allocator effects, nonlinearity and other workloads can reduce actual capacity. If W cannot be measured reliably, report capacity as unknown.

## December 18 local shadow run

A 10-task fork/join swarm on Codex finished with ten accepted handoffs and a verified goal plan. Three resident graph readers shared the seed-109 listener. At 248 signed worker checkpoints, the taper listener proposed keep 194 times, escalate 40 times and lower thinking effort 14 times. The host continued at its original model and effort throughout. Repeated polls account for part of the total. The run had 103 distinct combinations of task, generation, counters, graph signal and action. A generation-two preview with no recent command errors triggered escalation. A first-generation documentation task with one edit and four commands triggered a proposed taper.

Upstream rework was visible in 22 observations across the preview check, timing check, paint contract and synthesis. The signed goal and first task batch were 35.16 seconds apart in this run, including coordinator setup and member enrollment. A goal-derived preview can occupy that interval.

Training used the final observed checkpoint before each task’s first signed report. Seven training tasks reduced to four progress/pressure cells. The three reserved tasks yielded Brier scores of 0.505 for the candidate and 0.420 for the smoothed training acceptance rate. Lower is better. The three exploration readouts each gained eleven offline branch visits compressed into four update cells. These candidates remain offline. A rejected report includes workflow and implementation rework, and all outcome labels come from work continuing under the native policy.

The dashboard now draws a local sketch from up to four clauses of the goal. The coordinator’s first published tasks replace it. On the M4, ten real launches reached that provisional graph in 232 ms median and 632 ms maximum, including the local command and navigation to the newly created swarm. One fresh Chrome profile and nine warm navigations used a running daemon. A real declaration replaced the preview in 828 ms in the handoff trial. Three confirmation launches on the deployed shadow daemon also finished below one second. These are double-animation-frame proxies on a visible graph. They exclude model time before swarm initialization and cold daemon startup.

The authenticated daemon exposes these measurements at the following routes.

| Route | Measurements |
| --- | --- |
| `GET /api/telemetry`, `graph_launch_to_ack` | Root launches, first visible acknowledgment, provisional and authoritative acknowledgments, count below one second. Server monotonic time includes initialization, waiting for a viewer and the acknowledgment request. A restored swarm contributes no launch sample. |
| `GET /api/telemetry/graph-paint` | Per-page-activation counts, last and total browser milliseconds, grouped by navigation/selection and provisional/authoritative graph. |
| `GET /api/telemetry`, `cogitamus` | Inference and signed request/reply durations per operation, errors, in-flight and peak calls, vote rounds and split votes, native-keep comparisons, and embedded weight bytes. |

A follow-up three-task swarm on the deployed daemon verified all three handoffs. Its two measured taper exchanges averaged 30 µs of inference and 813 µs end to end, including first-use initialization. These were short tasks and no exploration round was sampled in that follow-up.

### Shared-reader measurements

The 9,836-byte float32 listener contains a 4,448-byte encoder. Each separately trained readout adds 100 bytes. Ten-batch runs used independent Fari identities, replicas of the three learned readouts, and a limit of four concurrent signed requests. Average batch times for 1, 2, 3, 4, 12 and 100 readers were 0.441, 0.408, 0.386, 0.379, 1.115 and 8.544 ms respectively. The small differences at widths one through four are within a short single-host measurement.

One hundred thousand idle readers with their own identities and readout arrays added 52,031,512 bytes of post-GC heap above the warmed baseline. Extending the measured 520 bytes per idle reader gives about 1.92 million per decimal GB or 2.06 million per GiB of additional heap. At 100 simultaneously open Fari exchanges, requests held 1,461,320 additional heap bytes and 1,081,344 additional stack-span bytes at the synchronized point between request and reply. Executable pages, other daemon work, peak allocation and GC headroom all matter for deployment. The idle estimate describes storage. The live working-set measurement is a single point in the exchange.

[Browser samples](../experiments/latent-coordination/cogito/lessons/graph_paint_sample.json) · [Signed batch samples](../experiments/latent-coordination/cogito/lessons/reader_scale.json) · [Residency samples](../experiments/latent-coordination/cogito/lessons/reader_residency.json) · [Training memory and candidate weights](../experiments/latent-coordination/cogito/lessons/shadow_round2.json)

Reproduce the fit from the retained cells from the repository root.

```sh
experiments/latent-coordination/cogito/local.sh lessons/train_shadow_round.py --verify lessons/shadow_round2.json
```
