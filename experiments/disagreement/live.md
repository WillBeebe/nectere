# Does broader review catch additional defects?

2027-01-02 · Nectere 900fde40 · Cogitamus v0.5.0

Keep the optimizer in shadow mode. No additional independently verified defect was demonstrated. The experiment replayed archived plans after deployment. No worker received the alternative advice.

## Real Nectere plans

Read local swarm snapshots in read-only mode. Sort tasks by name, retain recorded dependencies, and withhold code rework counts until scoring. Compare the signed focus with the maximum distinct dependency coverage at the same three-slot budget. Keep the baseline on ties and skip shorter lists. The snapshots represent saved state and may differ from the original dispatch revision.

| Cohort | Plans | Tasks | Tasks with rework | Three slots | Improved |
|---|---:|---:|---:|---:|---:|
| Cogitamus planner | 13 | 38 | 1 | 0 | 0 |
| Other planners, hypothetical review only | 52 | 188 | 16 | 2 | 0 |

All 13 Cogitamus plans returned one task. An exploratory one-slot check selecting the most distinct inputs and keeping the signed task on ties also changed zero selections. Rework is an imperfect outcome measure. With zero changed selections there is no estimate of the effect on verified defects.

## Archived repair cases with seeded defects

Verify the historical advice and exposure records for the [paired trial](../latent-coordination/cogito/memory/experience/readers/localization/README.md). Rebuild each graph from broken code and the brief, then score both selections against withheld edit locations. Count distinct starting lines per case.

| Candidate sites | Cases | Baseline lines | Shadow lines | Cases with a match, both policies |
|---|---:|---:|---:|---:|
| 6 | 25 | 18/50 | 18/50 | 15 |
| 12 | 25 | 22/49 | 23/49 | 18 |

Only case 32 changed. Coverage rose from 16 to 17 distinct inputs. The extra match was in an already matched case. Both original runs passed independent verification on the first attempt with zero reworks. Line proximity alone cannot establish detection or repair.

## Reproduce

From the Nectere module root, run `sh experiments/disagreement/replay.sh` for the archived repair cases. To include private snapshots, set `PLAN_DIRS` to a path list of swarm storage roots. Counts can change as stores evolve. The log order is stores, Cogitamus, other planners. Missing counters mean zero.

The regression witness `go test ./internal/swarm -run '^TestReviewShadowPreservesCoordinatorFocus$'` checks that a strictly better coverage score leaves coordinator advice unchanged.

For a follow-up, collect wider plans with multiple distinct dependency sets. Where recommendations differ, randomize paired isolated reviews with a blinded independent verifier and negative controls. Count additional verified defects, regressions, false positives and cost per verified repair.
