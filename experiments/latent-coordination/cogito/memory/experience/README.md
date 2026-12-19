# Does Cogitamus learn from earlier swarms?

The [prospective paired trial](TRIAL.md) tracks elapsed time and rework on new root swarms separately from this prediction study.

**Forecast error was 6.6% lower with continued learning than with frozen memory.** This replay covers 431 accepted tasks across 66 completed root swarms from three separate local populations. The comparison with frozen memory uses the same 292 later tasks from 46 roots. It measures how well Cogitamus predicts time to report. We have no evidence yet that enabling these forecasts speeds up the work.

[Protocol](PROTOCOL.md) · [Aggregate scores](results.json) · [Go replay](replay/main.go) · [Go trainer](replay/neural.go) · [Runtime integration](../../../../../internal/swarm/memoria_live.go)

## How much changed?

After the first third of each population's swarm starts we froze a copy of the learned model. A second reader continued learning from completed roots. Both scored the very same later tasks. The Brier score sums squared errors across the three probabilities for each task, then averages over tasks. Lower is better.

| Later tasks | Accuracy | Brier score |
|---|---:|---:|
| Frozen Memoria | 45.55% | 0.5750 |
| Rolling frequencies without context | 45.21% | 0.5735 |
| **Rolling Memoria with context** | **46.92%** | **0.5369** |
| Exploratory Go neural network | 47.60% | 0.5351 |

The continuing reader made four more correct predictions than the frozen reader. The paired Brier difference was −0.0380, with an approximate 95% interval of −0.0785 to +0.0025 using root-clustered standard errors. The accuracy gain was 1.37 percentage points, with an approximate interval of −2.27 to +5.01. Both intervals include zero. Repeated work across roots could further increase uncertainty.

| Period by root start | Roots | Tasks | Frozen Brier | Rolling Brier |
|---|---:|---:|---:|---:|
| First third | 20 | 139 | — | 0.6395 |
| Middle third | 23 | 105 | 0.5047 | 0.4470 |
| Last third | 23 | 187 | 0.6144 | 0.5874 |

The last group was harder to predict. The advantage relative to the frozen copy narrowed. Comparing the same tasks to a frozen reader avoids treating a change in workload as learning. Roots contribute unequal task counts. The replay uses historical final task metadata for write scope and declared dependency counts. A change to those fields after claim could introduce hindsight. New first-claim board entries preserve prospective predictions.

## The learning loop

- A local root pins the current publication when it registers. Children use the root pin. Existing pins survive a restart, including a cold start. Each daemon data directory owns a separate room. A new manager with no learning ledger attempts to seed the room from eligible completed local SQLite histories after restoring existing readers.
- On the first claim Cogitamus uses write scope (read-only, no owned paths, owned paths) and dependency count (zero, one, two or more). It predicts elapsed time from first claim to final report, including intervening rework. [Fari](../../../../../internal/cogitamus/experience/time.fari) defines the three bins of under one minute, one to under five minutes and at least five minutes.
- Once a completed root has persisted successfully, only accepted tasks with consistent timestamps contribute observations. Children never publish separately. Identified replay, stress and benchmark traffic is excluded. Forecasts, model votes, incomplete tasks and cancelled roots never become observations.
- The [Go publisher](../../../../../internal/cogitamus/memoria/publish.go) implements the [Memoria Fari 4 counter rules](../../../../../internal/cogitamus/memoria/shared.fari). Only complete groups of 12 enter a snapshot. Leftover observations wait in a private ledger. The [reader](../../../../../internal/cogitamus/experience/model.go) shrinks each context estimate toward its room's overall frequencies with the weight of 12 observations. Overall frequencies use one prior count per class. No prompts, reports, worker names or paths enter the bank.
- The neural comparison was added after the first replay. A pure-Go network with 83 parameters fits the nine histograms by full-batch gradient descent. It uses six input indicators, eight tanh units, three output classes and 200 steps with a fixed seed. Its two extra correct predictions do not establish an advantage. The runtime keeps the count model.

## Run locally

From the repository root, give each separate local population its own directory of swarms. The command reads completed SQLite roots with no outstanding journal or WAL data, uses a disposable room for each population and writes aggregate JSON to standard output. A root can teach another only if its last update preceded the next root's creation. The reader, publisher, trainer and scorer run in Go with CGO disabled. The duration bins compile from Fari and the Go publisher matches the Fari 4 snapshot fixtures byte for byte.

```sh
CGO_ENABLED=0 go run ./experiments/latent-coordination/cogito/memory/experience/replay -before 2026-12-19T03:51:09Z "$DATA_DIR/swarms"
CGO_ENABLED=0 go test ./internal/cogitamus/... ./experiments/latent-coordination/cogito/memory/experience/replay
CGO_ENABLED=0 go test ./internal/swarm -run 'Test(Memoria|ReadMemoriaHistory)'
```

The cutoff excludes roots last updated at or after the given time, before computing the thirds. We added it after the first run and reproduced the original aggregate scores byte for byte across the three source directories. Omit it to include newer work. With one more root and three more accepted tasks, the split changed and the estimated error reduction was 6.0%. This overlapping sample is a sensitivity check. The cutoff cannot restore a deleted or edited record.

The checked-in results contain aggregate measurements only. To measure effects on actual work, compare forecast-only with assisted routing on randomly assigned whole roots. Track time to acceptance, incomplete work, rework, model cost and first-pass acceptance together.
