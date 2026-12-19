# What 1,000 checkers players learned from each other

**The population won 61.58% in the first test and 61.52% in confirmation.** All 1,000 learners played both colors against the same frozen checkers opponent on Elora. The clearest effect was getting other players' advice. Choosing the right teacher for the situation gave a smaller additional gain.

[Next experiment with ten generations and a stronger opponent ladder](generations/README.md)

[Fixed protocol](PROTOCOL.md) · [Training and reproduction](METHODS.md) · [Specialty audit](ranking/summary.json) · [Initial scores](results/scores.json) · [Confirmation scores](confirmation/results/scores.json) · [Reassignment control](reassigned/results/scores.json)

## Confirmation

Each policy played 50,000 games using the same seeds and color assignments. Each learner received 25 games as first player and 25 as second. A stop counts as zero wins. The taught group finished with **30,761 wins, 7,576 losses and 11,663 stops**. Its 95% Wilson interval was **61.10–61.95%**. Separate sensitivity intervals by learner (61.09–61.96%) and by seed (61.08–61.96%) also cleared 60%. Results by color were 59.72% moving first and 63.33% moving second.

| Policy | Wins | Win rate | Specialist advantage in percentage points, paired 95% interval |
|---|---:|---:|---:|
| Specialist FARI lessons | 30,761 | **61.522%** | — |
| Same teachers reassigned to other situations¹ | 30,526 | 61.052% | +0.470 [0.018, 0.922] |
| 24 live neural peers | 30,515 | 61.030% | +0.492 [0.048, 0.936] |
| Random teachers with FARI lessons | 30,498 | 60.996% | +0.526 [0.088, 0.964] |
| Forced-capture forecast alone | 30,145 | 60.290% | +1.232 [0.726, 1.738] |
| Same learners without lessons | 29,865 | 59.730% | +1.792 [1.289, 2.295] |
| [Previous two-player winner](../README.md) | 28,970 | 57.940% | +3.582 [3.057, 4.107] |

¹ The random group used 812 distinct teachers. In an exploratory follow-up, we preserved all 1,000 teachers, each teacher's number of lessons and each situation's teacher count. We reassigned 1,318 of the 1,470 roles and generated fresh lessons for those situations. The same specialist games are used in both comparisons. This single reshuffle suggests a modest advantage for matching specialties. The interval barely excludes zero, and the comparisons are unadjusted for multiple testing.

Receiving specialist lessons changed **93,755 of 855,714** eligible decisions (10.96%) and yielded **896 more wins** than playing alone. In their 50-game samples, 549 recipients won more games after teaching, 362 won fewer and 89 tied. The average gain does not establish that every player improved. Several controls also crossed 60%. The comparison with unaided learners best isolates the effect of receiving advice because both sides of that comparison have the new capture forecast and identical private weights.

## What counted as a specialty

Each learner controlled both sides of its own 192 games, producing a total of 4,142,873 randomized training decisions. Each had a separate 272-parameter neural head. They shared one frozen 449-parameter FP16 move proposer and the same board features. We froze all 1,000 distinct heads before ranking them.

We chose 24 groups and let similarities between decisions define them. In one group, the alternative move landed on a side edge and the fallback stayed off the edge. **29 of the 34** nominated teachers in this group passed the same two tests on an unused set of games. They outscored their peers in this situation and their advantage exceeded their own overall edge. Across all groups, **920 of 1,470 assignments (62.6%)** passed again, versus **750 (51.0%)** for random assignments. At least one specialty held up for 735 learners. This diagnostic uses a blend of material change and outcome. The game table above measures actual wins.

The [FARI lessons](lessons/teachers.ftm) contain 1,470 local rules derived from the teachers' predictions. The [routing dictionary](lessons/routing.ftm) selects the situation. Together they occupy **420,847 bytes** for the population, excluding shared code, features and neural checkpoints. Each recipient sums its own preference with the relevant peer rules, excluding its own messages. All weights stayed frozen. The rules are numerical preferences, and the interpreter is common to all players.

## Replication and scope

The [first panel](results/scores.json) had 20,000 games per policy. Specialist lessons won 61.58% (95% interval 60.90–62.25%), unaided players 59.37%, random lessons 60.25%, the tactical rule 60.35%, a live ensemble 59.68% and the previous winner 57.73%. Randomly permuting each lesson's input fields scored 35.99%. Scrambled advice can actively hurt play.

The median time to play 1,000 concurrent confirmation games was 315 ms with specialist lessons and 316 ms unaided. These are full batch times on Elora's RTX 3090 and host CPU, excluding setup, training, lesson compilation and trace writes. The GPU scored move proposals. The CPU generated moves, fitted the small heads and applied the lessons. No rented compute was used.

All **490,000 evaluation games** replayed legally on the Mac, covering **64,001,065 half-moves**. They include repeated seeds across policies. The first and confirmation panels used different games with the same trained population and one opponent distribution. This establishes a result for this checkers benchmark. Generalization to new opponents and independently retrained populations remains open.
