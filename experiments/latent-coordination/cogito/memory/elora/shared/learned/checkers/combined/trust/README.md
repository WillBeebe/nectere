# When should the small checkers model take advice?

[Next experiment on independent players teaching each other through FARI](peers/README.md)

[Original design](PROTOCOL.md) · [Reproduction instructions](METHODS.md) · [Test scores](results/scores.json) · [Learned contexts](memory/lessons.json) · [Follow-up](follow/PROTOCOL.md)

**The pruned trust policy won 4,579 of 10,000 games on Elora.** That cleared the earlier 44.4% reference. The original one-move check won 4,296 games on the same seeds. The paired difference was +2.83 percentage points (95% interval +1.98 to +3.68). It was positive in nine of ten batches. The stricter lesson filter also threw away useful advice, and the strongest initial results came from examining the board without language-model advice.

## The first 10,000 matched games

Each condition played the same 10,000 seeds against the original 449-parameter FP16 policy. Assistance alternated sides. All rates include repetition and quiet stops in the denominator. Timings are medians per 1,000 concurrent games on a single RTX 3090.

| How the assisted side chooses | Wins | Losses | Stops | Win rate | Time |
|---|---:|---:|---:|---:|---:|
| Small model alone | 3,782 | 3,736 | 2,482 | 37.82% | 266 ms |
| Follow all available 8B advice | 3,188 | 4,401 | 2,411 | 31.88% | 257 ms |
| One-move capture check | 4,296 | 3,223 | 2,481 | 42.96% | 275 ms |
| Small model with learned trust | 4,392 | 3,098 | 2,510 | 43.92% | 289 ms |
| One-move check with pruned trust | **4,579** | 2,946 | 2,475 | **45.79%** | 296 ms |
| Same, before pruning | 4,730 | 2,805 | 2,465 | 47.30% | 288 ms |
| Same learning procedure, no 8B restriction | 5,446 | 2,034 | 2,520 | 54.46% | 287 ms |
| Higher projected material exchange | 5,562 | 2,024 | 2,414 | 55.62% | 282 ms |

The primary policy took 7,339 of 46,510 recommendations that disagreed with the capture check (15.78%). Of the paired games, 1,094 became wins and 811 ceased to be wins. The policy won 43.42% moving first and 48.16% moving second. Its overall Wilson 95% interval was 44.82% to 46.77%. The earlier 44.4% came from a different set of games and has its own sampling uncertainty.

## What the system learned

We reused 414 decisions from the [previous 8B run](../README.md). The adviser had been asked which move looked safer. The new policy learned which disagreements were worth acting on from the final results of games. It made no new 8B calls and did not change the original network weights.

Elora played 64,000 randomized training games and 32,000 independent pruning games, together yielding 1,491,819 eligible choices. Each game contributed at most one example per context. The trust table compared two legal choices using immediate risk, prospective captures and recaptures, and positional differences. Thirty contexts initially favored taking the advice. The first filter [kept 11](memory/active.ftm). It required the effect to repeat on the pruning data with minimum support. The compact FARI snapshot contains 46 rules across three policies, occupying 797 bytes. The earlier advice and draft are preserved separately for audit.

**One useful lesson was to look past immediate safety.** In context 1163, both moves had the same immediate exposure and similar rank, but the advised move projected a material advantage of at least 0.55 piece equivalents. Following that advice improved win rates by 4.05 points in training and 5.14 points during pruning. Removing just this rule later cost 59 wins on 4,000 matched validation games.

The board-only learned policy could consider either legal candidate even if the 8B preferred the fallback. It learned 18 active rules with the same search features. Its 54.46% shows why it matters to separate the value of an adviser's recommendation from the value of looking farther ahead. The exchange specialist explicitly simulates the opponent's legal replies and the assisted side's best immediate material response. It benefited from a model of this particular opponent.

## Pruning by the cost of removing a lesson

The first filter lost 1.51 points relative to the draft on the initial panel. For the [follow-up](follow/PROTOCOL.md), we played 4,000 separate validation games with all 30 draft rules. We then replayed those games 30 times, each time leaving out one rule. We retained a rule only if the policy won more games with it. This also kept 11 rules, but only six overlapped with the first filter. Individual effects can be noisy and need not add up.

The resulting [322-byte FARI table](follow/selection/paired.ftm) is the recommended compact version for deciding when the 8B can override the one-move check. It contains the trust rules alone. The original adviser records, small model and rules engine are still required. The [deletion counts](follow/selection/ablations.json) describe the validation games. We reopened the table in a new process and evaluated it on [10,000 new games per policy](follow/results/scores.json).

| Follow-up policy | Wins | Losses | Stops | Win rate | Time per 1,000 |
|---|---:|---:|---:|---:|---:|
| One-move check | 4,396 | 3,221 | 2,383 | 43.96% | 274 ms |
| Original learning and pruning | 4,584 | 2,928 | 2,488 | 45.84% | 287 ms |
| All 30 draft rules | 4,695 | 2,803 | 2,502 | 46.95% | 285 ms |
| 11 rules chosen by deletion | 4,662 | 2,928 | 2,410 | **46.62%** | 287 ms |
| Learned board choices without 8B | 5,518 | 2,096 | 2,386 | 55.18% | 281 ms |
| Material exchange alone | 5,530 | 2,007 | 2,463 | 55.30% | 280 ms |
| Exchange plus 8B trust for close calls | 5,547 | 2,062 | 2,391 | 55.47% | 284 ms |
| Exchange plus board-only learning for close calls | 5,574 | 2,064 | 2,362 | 55.74% | 279 ms |

The 11 rules selected by deletion accepted 4,499 of 47,083 disagreements (9.56%). They gained 266 wins over the one-move control (paired 95% interval +1.97 to +3.35 points), with a positive difference in every batch. Their win rate was 0.33 points below the draft (interval −1.32 to +0.66). The result is consistent with a small cost or benefit from pruning.

For close calls, the exchange specialist deferred if the projected material gap was below 0.12. Using 8B trust there added 0.17 points versus exchange alone (interval −0.92 to +1.26). Using board-only learning added 0.44 points (interval −0.63 to +1.51). These comparisons do not establish a winner among the three. For this opponent the simplest strong choice is the material check. A useful next challenge for an adviser would be positions where a short material forecast misses a longer plan.

## Verification

All 160,000 held-out records across both panels replayed legally on Elora and locally, totaling 21,211,779 individual turns. The follow-up first stopped on an assertion when a single one-move control game reached the 500-ply cap. We preserved that limit, scored the cap as a stop, reran the same seeds and checked that every previously completed batch reproduced byte for byte. That one game is included in the table. There were no cap stops in the original panel.

This was standalone experimental code in the Nectere repository. The production scheduler and services are unchanged. All computation ran on Elora with local verification on the Mac. RunPod expenditure was $0.
