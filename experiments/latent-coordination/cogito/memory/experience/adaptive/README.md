# Adaptive forgetting in 100 coding swarms

**The combined policy did not establish a speed or rework gain.** The assisted arm took 0.66 seconds longer on average across the 49 repairs both arms completed. It needed one additional rework round across all 50 assignments. Keep this policy opt-in.

[Protocol](PROTOCOL.md) · [Verified observations](results.json) · [Analysis](report.json) · [Decision replay](replay.json) · [Supplemental checks](supplement.json) · [Reproduction](RUN.md)

## Paired outcomes

Fifty distinct Go functions from 44 source files each received two seeded edits. Two local Nectere swarms independently attempted each task in separate read-only workspaces, one per arm. Each had a worker, a separate witness and a regression judge. The archived scorer checked all 100 signed handoffs and goal plans, totaling 200 checks. No cloud GPU was required. The active [trial mode](../../../../../../internal/swarm/memoria_adaptive.go) limited changes to the assisted worker's first claim.

| Measure | Forecast only | Assisted |
|---|---:|---:|
| Assigned | 50 | 50 |
| Accepted | 49 | 49 |
| Accepted on first submission | 42 | 41 |
| Repairs needing another attempt | 8 | 9 |
| Additional rounds across all assignments | 12 | 13 |
| Submissions failing original regression tests | 5 | 7 |
| Mean wall time on matched completions | 40.62 s | 41.28 s |
| Median wall time on matched completions | 31.14 s | 33.17 s |
| Mean worker interval on matched completions | 21.29 s | 22.22 s |
| Mean time charging an hour for each noncompletion | 111.81 s | 112.46 s |
| Accepted and passing the additional tests | 48 | 48 |

Assistance was faster in 16 of 49 completed pairs. The paired 95% bootstrap interval for the mean assisted-minus-control wall time spans −3.91 to +4.74 seconds. The 1.64% longer time and 8.33% more rework are descriptive. An exact within-pair count swap gave a two-sided p-value of 1. The shared scheduling and learning history limit independence. The [analysis guide](analyze/README.md) explains wave sensitivity, denominators and the worker interval.

| Pairs | Accepted in each arm | Control mean | Assisted mean | Control rework | Assisted rework |
|---|---:|---:|---:|---:|---:|
| 1–10 | 10 | 30.67 s | 32.93 s | 0 | 0 |
| 11–20 | 10 | 29.22 s | 33.56 s | 0 | 1 |
| 21–30 | 10 | 44.81 s | 45.07 s | 3 | 4 |
| 31–40 | 10 | 33.71 s | 36.35 s | 1 | 1 |
| 41–50 | 9 | 67.37 s | 60.42 s | 8 | 7 |

Times use mutual completions. Rework includes unsuccessful assignments. The last batch supplied 15 of 25 rework rounds. Tasks differed by batch, so this sequence cannot establish a learning trend.

## What adapted

The [three-state filter](../../../../../../cogitamus/forgetting/README.md) was trained on changing synthetic teachers. It reads up to 16 previous grades per risk band. Duration forecasts, the frozen 8% guard and the [Fari pacing rule](../../../../../../internal/cogitamus/rework/pace.fari) combine with those estimates. The control sees the same forecast internally. Only assistance changes the assignment prompt and effort request. Both arms retain the same independent witness and final checks.

Replaying the signed-claim metadata from the saved observations reproduced all 100 decisions using only earlier closed waves and the [starting history](seed.json). Compared with freezing that history, the changing grades shifted 45 of 50 forecasts and **three actions**. On pairs 46, 48 and 49 the assisted worker received an additional correctness check instead of a reduction in effort. A four-check alternative differed from the learned filter on three actions. Replaying alternative decisions cannot infer how the workers would have performed under those decisions.

| First-turn action | Pairs | Mean control time | Mean assisted time | Rework, control → assisted |
|---|---:|---:|---:|---:|
| Guard, request higher effort | 30 | 41.83 s | 43.47 s | 7 → 7 |
| Request lower effort | 17 | 40.10 s | 39.00 s | 3 → 4 |
| Extra check at unchanged effort | 3 | 26.90 s | 27.86 s | 2 → 2 |

The last row has two mutual completions. These subgroups were selected by the policy and are exploratory. The provider's actual compute is unknown. The intervention bundled prompt changes, timing, effort routing and adaptive forgetting. To isolate forgetting, compare a frozen history against a rolling history while holding the other interventions fixed. Sample enough tasks near a decision boundary and include stable as well as changing populations.

## What the original score missed

- The same pair, `c49`, failed on both sides. The hidden test demanded uppercase hexadecimal digits for DEL while the brief left letter case unspecified. Both workers parked with open assignments. They received the same neutral reminder at 06:48:11 UTC, without code hints. The assisted third submission failed. The control returned a specification objection instead of a third code artifact. A signed blocking dissent followed. The runner expected an output slot, so the coordinator closed that final control as unsuccessful under the same three-attempt cap. There were 124 code submissions and one objection. The private daemon also logged coordinator notification errors for the runner's session identifier. Status polling continued. No outcome was replaced.
- Raw terminal times for `c49` were 178.34 s assisted and 225.77 s control, including the manual close delay. Scoring both failures at 3,600 s preserves them without rewarding early cancellation. Removing the pair leaves 49 matched completions with 11 assisted versus 10 control rework rounds. The timing conclusion stays the same.
- A separate agent wrote [supplemental probes](probes/README.md) after the study began without seeing worker patches or outcomes. After timing closed, the judge reran all 124 code submissions with those probes appended. One additional accepted case in each arm, `c21`, failed the same heading normalization check. The example has leading whitespace before a heading. The reference trims before recognition. The brief could be clearer about that convention. These checks did not change grades or active memory.
- Use the within-run comparison. The [new fixtures](fixtures/README.md) average 596 characters of broken code versus 926 in the previous rework study. This is a local, seeded repair test. It does not measure unattended repository edits or long-term production gains.
