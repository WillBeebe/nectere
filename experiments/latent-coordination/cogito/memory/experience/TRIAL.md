# Does assisted routing change actual work?

The [graph reader comparison](readers/README.md) measures 100 repair swarms with verified prerequisites and reader guidance before the repair claim. Use its [isolated setup](readers/RUN.md) to keep other routing policies disabled.

The [adaptive coding study](adaptive/README.md) compares a combined policy with forecast-only controls. Follow its [run guide](adaptive/RUN.md) to keep the two risk bands, ten-root waves and old grade history distinct.

The [100-swarm Go repair study](coding/README.md) measures independent patch proposals with regression tests, witness reviews and rework. Its population is separate from the setup pilot below.

The [harder repair study](rework/README.md) freezes a rework predictor trained on those 100 outcomes. Its separate `rework-trial` mode can increase effort before a submission. Use a fresh directory for each study. The activation below describes the original duration policy.

The replay measured duration forecasts. This prospective comparison measures work after assignment. Use one publisher and one trial population per private data directory. Keep setup or simulated data separate from live traffic. The assignment, task-start and terminal paths use only Go, Fari and local storage.

## Activation

Use the following environment for a local daemon built from this checkout. Start routing needs to be active in both groups. The task-level percentage stays at 100 so a second lottery cannot suppress half of the interventions.

```sh
export NECTERE_COGITAMUS_MEMORIA=trial
export NECTERE_TAPER_MODE=active
export NECTERE_TAPER_START_ROUTING_ENABLED=1
export NECTERE_TAPER_TREATMENT_PCT=100
```

For a separate, new data directory, optionally import one matching local population once, before starting the daemon. The [seed command](seed/main.go) reads eligible closed databases and writes aggregate counters, hashed duplicate keys and incomplete batches. No prompt text or report text is copied.

```sh
CGO_ENABLED=0 go run ./experiments/latent-coordination/cogito/memory/experience/seed "$SOURCE_DIR/swarms" "$TRIAL_DIR"
```

Point the coordinator and the Nectere client at the same trial data directory and runtime file. Verify the directory in daemon status and confirm that the assignment count increases after initialization. Keep concurrent sessions on distinct coordinator identities. A workspace supplied to the CLI may differ from a worker's initial directory. Specify the workspace URI on the swarm. For rollback, restart the trial daemon with `NECTERE_COGITAMUS_MEMORIA=forecast` and restore the previous start-routing settings. Finish in-flight trials first where possible. A root without a terminal observation remains open.

## Allocation and intervention

- At registration of a new live local root with a pinned bank, enabled resident start routing and 100% base treatment, use Nectere's salted 50% bucket on the generated root identifier for the first root of a pair. The next eligible root gets the opposite arm. Assignment is atomic for the single local manager. Lookup by hashed root ID survives a restart. Preexisting roots cannot enter mid-run. Local descendants inherit the root assignment and memory pin.
- Both arms learn from accepted historical outcomes in the same room. Forecast-only roots receive ordinary routing. In assisted roots, at least 24 matching observations and a predicted probability of 65% or higher for five minutes or longer allow a one-step increase in difficulty. The original one-sided condition never fired on the initial local history. Before collecting comparative outcomes we added a trial-only rule for read-only first attempts with a neutral or low prior and at least 65% probability of finishing in under a minute. These can move down one step. A duration forecast is an imperfect proxy for difficulty.
- The resident router retains its policy guards. Codex has a separate local start path. For a coordinator-initiated wake, the same model may receive one adjacent supported reasoning effort for that turn only. This path preserves prompt guides and respects explicit pins, catalog availability, task cost floors and protected roles. Self-claims, rework, journaled claims, remote claims and suppressed wakes bypass this change. A report at a different effort is excluded from training the stable guide. The claim event counts an effort request separately from a model switch. A request does not prove that the provider applied it.
- Local data stays under `memoria/task-elapsed-v1`. The append-in-order enrollment list is rewritten atomically and assumes one manager per directory. Keep populations with different intervention rules separate. The two arms share an evolving memory, so one arm can affect what future roots in both arms learn.

## Read the results

```sh
dag-ctl exp memoria-trial --data-dir "$TRIAL_DIR"
```

The command is read-only. `Overall` covers every assigned root. `Blocks` keeps consecutive groups of ten pairs fixed as enrollment grows. The last block can be incomplete. Track `MeanPriorSamples` to distinguish time passing from growth of the bank. Blocks can differ in workload. A trend is descriptive.

- The primary paired time measure is seconds from root creation to completed status, capped at one hour. A cancelled root or one still unfinished after an hour costs the full hour. Both roots must have had a full hour to enter this comparison. `CompletedMeanSeconds` is an earlier, success-only diagnostic subject to selection bias. Open and other terminal counts are separate.
- The rework comparison uses the same mature pairs where both roots have ended. It sums rework across terminal local members, counting each task's recorded code rework or, if absent, positive extra generations after subtracting infrastructure retries. This fallback can include manual retries. Also inspect direct code counts, first-pass acceptance, claimed tasks, and incomplete roots. An empty cancellation can show zero rework. Reject apparent savings accompanied by degraded completion or acceptance.
- `ReductionPct` is positive when assisted work uses fewer seconds or fewer reworks. A zero control mean yields null. `PairedSE` uses variation in within-pair differences and requires at least two mature pairs. It omits dependence across time and shared memory. Monitor assignments, actual evaluations, requested effort changes and switches before attributing a change to routing. A low-exposure or small pilot cannot establish a performance gain. There is no automatic promotion.

## Local pilot

[Anonymized observations](trial-pilot.json) cover all six enrolled roots in launch order. Each review had one worker, one independent verifier and a coordinator. Two cancelled setup attempts outside the trial population are excluded. All six trial assignments were recorded, including a cancellation. A failed review is never counted as a quick success.

| Pair | Arm | Observations at start | Seconds to first claim | Claim to report | Start to terminal | Outcome |
| ---: | --- | ---: | ---: | ---: | ---: | --- |
| 1 | forecast | 276 | 74.68 | 29.16 | 144.94 | accepted |
| 1 | assist | 276 | 20.95 | 28.39 | 99.72 | accepted |
| 2 | forecast | 276 | 21.04 | 29.74 | 111.53 | accepted |
| 2 | assist | 288 | 23.70 | 19.01 | 56.26 | cancelled |
| 3 | forecast | 288 | 53.22 | 11.83 | 114.16 | accepted |
| 3 | assist | 288 | 55.01 | 11.55 | 105.09 | accepted |

Times are in seconds. The two middle intervals come from the task database. The last uses the trial ledger and includes setup, review and settlement. The primary one-hour comparison stays pending until both assignments reach the observation horizon.

- Pair 1 was a setup check. Its control needed a coordinator restart before the first claim. The first-turn effort hook was added before the second review. The two questions were different.
- Pair 2 used two different reviews. The assisted worker could not access the source files through its inspection tool. Its cancellation receives the full hour in the primary comparison. We cannot tell whether routing contributed.
- Pair 3 gave both arms identical numbered excerpts of the replay and its chronology test. Both used the same task, criteria and memory version. Both passed on the first generation. Assisted elapsed time was 9.07 seconds shorter (7.9%). The worker finished 0.28 seconds sooner (2.4%). Time from report to termination fell from 49.11 to 38.53 seconds, accounting for more than the entire net difference.
- Each of the first four reviews had a rejected report because a secondary slot was undeclared. We declared both `output` and `metrics_json` for the last pair. Neither matched review repeated that error. Both coordinators retried a worker launch after requesting an invalid permission. These submission and setup retries are separate from formal task rework.

The control arm completed three of three reviews and the assisted arm completed two of three. Neither arm logged formal rework. With zero control reworks, a relative reduction is undefined. The assisted arm requested lower effort on all three claims and recorded no model switch. The bank went from 276 to 288 published observations when three accepted tasks filled the outstanding batch alongside nine earlier events. A single matched pair gives no reliable estimate of speed or improvement with experience.

To repeat the matched review, ask whether replay can learn from simultaneous starts or an outcome tied with a start. Give each worker and verifier the same numbered extracts from [the replay](replay/main.go#L117-L127) and [its test](replay/main_test.go#L22-L42). Require two references and an independent verdict. Use a trivial read-only task with the two output slots above. Set `read_only` on the task. Omit it from the member permission grants.

For the next comparison, hold the runner version and task contract fixed, check access to inputs before assignment, and include work where correction is possible. Compare like workloads across complete ten-pair blocks and report failures alongside speed. Keep this setup pilot separate from that population.
