# Matched rework analysis

From the parent directory, run

```sh
go run ./analyze -predictions predictions.json -results results.json
```

Omit `-results` to read standard input. Use the observations from [the coding scorer](../../coding/score/main.go) and a frozen array of 50 predictions with `id`, `risk` (0–1) and `flag` (boolean). The command prints JSON.

- `Overall` includes both members of every observed pair, including cancellations. `Flagged` uses the predetermined flag regardless of whether routing actually changed. `Batches` repeats the comparison for each fixed group of ten pairs. `Observed` counts input rows and `Unpaired` counts rows excluded from pairing.
- `FirstPassRate` and `ReworksPerAssigned` divide first-pass completions and formal rework counts by assignments in each arm. The elapsed-time cap is one hour, with the full hour charged for noncompletion. Differences subtract forecast from assist. Positive `ReworkReductionPct` means fewer reworks with assistance.
- `TargetReached` requires positive control reworks, at most half as many assisted reworks, and at least as many assisted completions. It remains null for an empty group or unfinished cohort. Use the overall result for the primary decision.
- `McNemarP` is the two-sided exact paired test for **any** formal rework. `ReworkDifference95` resamples whole pairs to estimate the interval for the mean difference in **counts** per assignment.
- `CountSwapP` is an exploratory two-sided test on the total difference in **counts**, added after seeing the first four batches. It sums the probability of an equally large absolute difference if each pair's assignments could be exchanged independently under the null.
- `Controls` scores predictions only against observed forecast-arm outcomes, including any unmatched controls. A positive label means at least one formal rework. `FrozenBrier` uses a constant 8% risk. AUC gives ties half credit. `AUC95` resamples within observed outcome classes.

Both intervals use 10,000 deterministic percentile bootstrap draws. Rework intervals require at least two pairs, and AUC intervals require at least two cases in each class. Zero denominators yield null. The intervals ignore dependence across pairs from concurrent execution or shared learning.
