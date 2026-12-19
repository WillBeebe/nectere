# Paired repair analysis

From the adaptive study directory, use the verified file produced by the [coding scorer](../../coding/score/main.go).

```sh
go run ./analyze -adaptive -cases cases.json -results results.json > report.json
go test ./analyze/...
```

The [Go API](paired/input.go) consumes only the observations and the ordered list of case IDs. The CLI accepts standard input for results. Omit `-adaptive` to replay earlier trials without adaptive receipts. Pair numbers define launch order. It requires exactly 50 distinct tasks with one forecast and one assisted assignment each, matching timing priors, nonzero signature counts and consistent attempt counts. Verify the original signed records upstream. The JSON analyzer cannot authenticate an edited score file.

## Read the report

- `Overall` includes all assignments. Each element of `Batches` covers ten consecutive pairs. Every pair counts even if the policy made no changes.
- `Completed` counts accepted repairs. `FirstPass` counts acceptances in generation one. `AcceptedZeroRework` also counts accepted repairs with only infrastructure retries.
- `Reworks` counts formal retries including those on unsuccessful tasks. `Reworked` counts affected assignments. `ReworkReductionPct` is 100 times the saved count divided by the forecast count, or null when that denominator is zero.
- `CappedWall` charges 3,600 seconds for noncompletion and caps successes at the same horizon. `MatchedWall` and `MatchedWorker` describe just the tasks accepted in both arms. The worker interval runs from the first claim to the final submission and can include intervening reviews. A comparison without mutually accepted tasks has null matched metrics.
- Differences subtract forecast from assist. `MedianDifference` is the median of paired differences. `ReductionPct` reports the percent decrease in mean time. `SpeedupFactor` divides the forecast mean by the assisted mean. Values above one indicate a faster assisted arm. This is a ratio of per-swarm times. Concurrent fleet throughput requires measuring the entire launch window.
- `ByMode` groups both arms by the shared forecast. `ChecksRequested` records additional review requests. On adaptive trials `Raised` and `Lowered` report effort changes requested at the first claim. The worker provider's internal compute is unobserved. `Flagged` refers to the frozen rework model, independent of whether the combined policy requested a check.

## Uncertainty and scope

The paired 95% intervals resample within-task differences 10,000 times using the earlier scorer's deterministic seed. Timing units are seconds. Rework intervals measure rounds per assignment. With fewer than two observations the interval is null. The overall wave sensitivity intervals resample ten contiguous groups of five pairs. Use those only when those groups match launch waves. Neither interval accounts fully for shared learning or changing service latency.

`ReworkCountSwapP` gives the two-sided probability of an equally extreme absolute difference in total rework if the labels could be swapped independently within each pair. Shared history and treatment spillover may weaken this assumption. Small event counts can make bootstrap intervals overconfident. Consider completed tasks and the individual discordant pairs when interpreting any reduction. Changes across batches or modes alone cannot isolate a learning effect or the contribution of adaptive forgetting.
