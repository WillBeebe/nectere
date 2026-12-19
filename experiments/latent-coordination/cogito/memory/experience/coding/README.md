# What changed over 100 Go repair swarms?

All 50 tasks passed independent review and regression tests under both routing policies. The assisted arm finished sooner on 29 pairs. Its mean wall time was 2.5% shorter. The paired difference was 1.36 s shorter per swarm with an exploratory 95% bootstrap interval from 3.82 s shorter to 0.58 s longer. This sample is consistent with no speed gain.

[Design and deviations](PROTOCOL.md) · [All observations](results.json) · [Reproduction](RUN.md) · [Go cases](cases.json)

## Five consecutive batches

Each row covers ten distinct repairs, each attempted in two new swarms. Times are means in seconds from root creation to settlement. Rework counts show ordinary first and assisted second. The last column compares rolling and frozen forecasts for the very same outcomes in both arms. A larger positive value is a bigger drop in mean multiclass Brier error.

| Batch | Prior observations | Ordinary | Assisted | Assisted time | Reworks | Forecast error reduction |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 288 to 300 | 38.15 | 38.93 | 2.1% longer | 0 / 0 | 5.4% |
| 2 | 300 to 312 | 43.93 | 41.06 | 6.5% shorter | 3 / 2 | 8.3% |
| 3 | 324 to 336 | 45.58 | 45.22 | 0.8% shorter | 0 / 0 | 30.1% |
| 4 | 348 to 360 | 60.66 | 56.26 | 7.3% shorter | 1 / 0 | 23.0% |
| 5 | 360 to 372 | 82.21 | 82.26 | 0.1% longer | 1 / 1 | 13.7% |

The later batches were slower in absolute time. Each batch involves different code, and the workers shared a machine and model service. Timing also includes queueing, compiler runs, verifier latency and setup. The within-pair comparison is more informative than comparing the first batch directly to the last.

## Where the time went

| Metric | Ordinary | Assisted |
| --- | ---: | ---: |
| Accepted | 50/50 | 50/50 |
| First attempt accepted | 45/50 | 47/50 |
| Rework cycles | 5 | 3 |
| Failed compilation or regression checks | 2 | 0 |
| Mean first claim to first submission | 16.60 s | 16.30 s |
| Mean first claim to final submission | 21.42 s | 19.48 s |
| Median full swarm | 46.28 s | 46.10 s |
| Mean full swarm | 54.10 s | 52.75 s |

All 100 roots finished within 147 seconds and passed local handoff verification. The one-hour cap cannot change these observed times. The built-in report waits one hour for both roots in each pair before including that pair in its capped comparison. In the first wave, delayed claim and review handling inflated setup and settlement time. Some asynchronous coordinator notifications failed, so the bridge polled for authoritative state throughout. Dropping the first ten swarms gives 3.1% shorter mean assisted time. Dropping the entire first batch gives 3.3% shorter.

We counted actual rejections followed by a second generation. The dedicated code-rework counter stayed at zero because these were read-only patch proposals. The trial’s generation-based count agrees with eight explicit rejections and 108 graded submissions. There were no recorded infrastructure retries on the tasks. The compiler timeout occurred in the separate judge. Three cases needed a second attempt in both arms and two needed one only in the ordinary arm. Those two cases account for the entire difference. Time to first submission fell 1.8% on average. Time to final submission, including any intervening review and rework, fell 9.1%.

## What Memoria learned

The original probability of a submission within one minute was 70.8%. The last ten roots saw 78.7%. The target includes intervening review and rework. 96 of 100 observed durations landed in that bin. The Brier score fell from 0.1726 with the first snapshot frozen to 0.1454 with rolling updates, a 15.8% reduction. The baseline rescores observed outcomes. It does not rerun the code with a frozen router.

The published bank grew from 288 to 384 observations. It started with two pending observations. Six were pending at the end. Both arms learned from accepted outcomes. Only assisted starts could act on the forecast. The fast-bin probability stayed above the 65% threshold throughout the run. The router requested lower effort for 49 of 50 assisted starts and none of the controls. Provider execution at the requested effort is unconfirmed. With no threshold crossing, this run cannot identify how much of the time difference came from continued learning. Memoria updated duration counts. The patches did not train model weights.

## Decision

Retain the independent verifier and executable tests. Keep the current routing default. Several passing submissions still received a blocking review, including an implementation that misclassified a disk URI containing a longer parameter name ending in `mode=memory`. Separate controls caught an undefined Go helper and a failure to normalize case. These tests concern isolated repairs with injected regressions. Repository-wide integration and performance on open-ended development remain unmeasured.

For a follow-up, compare a frozen assisted router with the updating router on matched tasks spanning the decision threshold, in addition to ordinary routing. Interleave task difficulty across batches and keep concurrency fixed. That design can distinguish the effect of a different initial effort setting from the effect of accumulated experience.
