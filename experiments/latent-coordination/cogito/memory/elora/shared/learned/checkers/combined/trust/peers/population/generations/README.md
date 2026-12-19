# Ten generations of 1,000 checkers learners

**Generation 10 missed the 80% target on the original benchmark.** It won 6,867 of 12,000 games (57.225%, 95% interval 56.338–58.108%). The widest search reached 99.683%, but search by itself won exactly as many games. The strongest evidence about learning came from changing only the lessons available to the final players.

[Follow-up with 192 games per learner and win-based retention](matchwins/README.md)

[Protocol](PROTOCOL.md) · [Methods and reproduction](METHODS.md) · [Lineage audit](lineage/history.json) · [Previous experiment](../README.md)

## What went wrong with pruning

We kept the same 1,000 generation 10 neural heads, opponent, colors and randomness and swapped their FARI library. This was an exploratory follow-up to the fixed panels. Each column contains 12,000 games per condition, including the original generation 10 results reused for comparison.

| FARI library | [Original opponent](replacement/fixed/results/scores.json) | [Previous champion](replacement/champion/results/scores.json) |
|---|---:|---:|
| 576 rules selected in generation 10 | 57.225% | 31.092% |
| All 2,576 candidates before the final cut | 60.625% | 34.008% |
| Original 1,470 specialist rules | **61.600%** | **34.533%** |

Keeping the full candidate set restored **408 wins** on the original benchmark (+3.400 percentage points, paired 95% interval +2.325 to +4.475). Restoring the founding library recovered **525 wins** (+4.375 points, +3.318 to +5.432). Both changes helped against the champion too. The full candidate set combines the 576 rules that survived generation 9 with 2,000 new nominations. It cannot recover rules discarded before that round.

The filter ranked individual decisions by a combination of material gain and game outcome. The game results show that selection by this score hurt the collective policy. The swap also changed the number of teachers, so it cannot separate selection errors from reduced diversity. Only 11 of the 1,470 original rules survived all ten cuts. A useful next experiment would keep the old library as the default and accept a proposed replacement only after it wins more complete games across multiple opponents. Include a random subset of the same size to measure the cost of the memory limit.

## How much did the ten generations help?

Each policy played the same 12 seeds of 1,000 games against each opponent. The [original two-choice rule](arena.go) lets the learner choose between the proposed move and one alternative on eligible turns. Stops count as zero wins.

| Policy | [Original opponent](tests/fixed/results/scores.json) | [Last training rung](tests/champion/results/scores.json) |
|---|---:|---:|
| Previous taught population | 61.592% | 34.625% |
| Generation 1 with selected lessons | 59.775% | 33.108% |
| Generation 10 with selected lessons | **57.225%** | **31.092%** |
| Same generation 10 heads, messages removed at test | 58.183% | 31.167% |
| New control trained on generation 10's schedule without inheritance | 57.858% | 31.200% |

Generation 10 lost 306 wins relative to generation 1 on the fixed benchmark (−2.550 points, paired 95% interval −3.525 to −1.575). Against the last rung the difference was −2.017 points (−2.968 to −1.066). The gap between generation 10 and the newly trained control was inconclusive on both opponents. Removing advice only at test time leaves the earlier effect of training with advice intact.

## What crossed 80%

The extra search considered **all legal moves** after the common opening and looked ahead three turns with additional forced captures. A learner could break a close decision between two ordinary moves. Search alone used the same evaluator and move generator. We selected the depth after a separate generation 1 pilot.

| Policy | [Original opponent](tests/wide_fixed/results/scores.json) | [Last training rung](tests/wide_champion/results/scores.json) | [Opponent with the same search depth](tests/equal/results/scores.json) |
|---|---:|---:|---:|
| Search alone | 99.683% | 99.000% | 34.958% |
| Search with generation 1 | 99.692% | 99.250% | 35.217% |
| Search with generation 10 | **99.683%** | **99.258%** | **33.792%** |
| Search with generation 10, messages removed | 99.758% | 99.258% | 36.117% |

With equal search, generation 10 recorded **4,055 wins, 4,058 losses and 3,887 stops**. That is nearly even play. Its 33.792% win rate reflects the large number of stops. Removing FARI advice helped by 2.325 points (paired interval +1.332 to +3.318). Against the previous champion the 0.258-point lead over search alone was small, and the interval across seed batches included zero.

## What changed over time

The [calibration column](calibration/results/scores.json) is each opponent's win rate over 6,000 games against the original proposer. The two diagnostic columns measure each generation on 2,000 games apiece. The ladder opponent gains more control over its moves every round until it uses the full previous champion policy. Individual diagnostic games differ between generations. The matched final panels above provide the direct comparison.

| Generation | Opponent calibration | Fixed diagnostic | Ladder diagnostic | Inherited rules kept | New rules kept |
|---:|---:|---:|---:|---:|---:|
| 1 | 36.28% | 59.40% | 59.40% | 381 | 195 |
| 2 | 39.65% | 61.80% | 57.50% | 272 | 304 |
| 3 | 42.12% | 60.70% | 54.30% | 275 | 301 |
| 4 | 45.37% | 59.80% | 51.45% | 278 | 298 |
| 5 | 47.72% | 59.10% | 46.95% | 261 | 315 |
| 6 | 49.08% | 58.70% | 44.70% | 276 | 300 |
| 7 | 52.45% | 57.15% | 39.20% | 258 | 318 |
| 8 | 55.10% | 58.10% | 36.65% | 256 | 320 |
| 9 | 57.55% | 56.75% | 33.80% | 257 | 319 |
| 10 | 59.92% | 58.45% | 30.90% | 262 | 314 |

Elora trained 10,000 distinct 272-parameter heads plus 1,000 controls. The lineage generated 3,543,063 randomized training decisions across 160,000 self-play games and 80,000 ladder games. Each new learner had 24 games of experience, versus 192 in the previous experiment. Each generation inherited selected rules while its neural heads started fresh. This tested a single lineage with a fixed memory budget. It leaves open how a population with longer training or a different selection criterion would perform.

Every saved test and follow-up game replayed legally on the Mac, totaling **312,000 games and 36,265,974 half-moves** after counting the reused reference games once. Elora and Mac scores matched. The calibration and pilot added 72,000 verified games. Training and generation diagnostics have aggregate records. Elora's RTX 3090 and CPU handled the run with **$0 in rented compute**.
