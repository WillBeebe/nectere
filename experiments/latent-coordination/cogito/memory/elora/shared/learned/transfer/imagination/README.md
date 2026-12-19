# Which branch deserves a deeper search?

**Keep the previous tactical search as the game baseline.** A Memoria reader learned different preferences for the two games. It could not reliably beat either fixed extension strategy on new games. We retained the shared reader, test cases and game histories. The learned action table stays out of the runtime.

[Protocol](PROTOCOL.md) · [Frozen choices](evidence/decisions.json) · [Paired results](evidence/results.json) · [Search baseline](../strategy.hpp) · [Previous direct matches](../autonomy/README.md)

## One decision changed in each game

We played from seeded six-turn openings and intervened at one of the first 18 non-forced decisions of a randomly assigned side. Both players otherwise used the same two-ply continuation. The two top moves were ranked using all replies. The candidate policy decided to keep the leader, investigate the leader or investigate the runner-up. Each investigation could spend up to 4,096 additional visits following three regular plies including the candidate and up to two tactical plies. An interrupted extension kept the original move. One chess extension reached that limit in evaluation.

The table gives game points per 100 completed trials and mean visits at the intervention. A draw or safety stop earns half a point. Of 12,000 attempted games in each domain, 10,868 chess and 11,701 checkers games reached their chosen decision. Each seed was replayed across all arms. Intervals use 2.65 paired standard errors. A positive margin against all three capped alternatives in each game was required for promotion.

| Choice at that decision | Chess points | Chess visits | Checkers points | Checkers visits |
|---|---:|---:|---:|---:|
| Keep shallow leader | 50.07 | 1,034 | 49.79 | 34 |
| Deepen leader | 50.15 | 1,565 | 49.74 | 69 |
| Deepen runner-up | 50.28 | 1,579 | 49.97 | 64 |
| Equal random mix, expectation | 50.21 | 1,572 | 49.85 | 66 |
| **Memoria choice** | **50.22** | **1,580** | **49.88** | **67** |
| Previous full tactical search, uncapped | 53.29 | 4,157 | 50.66 | 117 |

Against deepening the runner-up, the learned choice scored −0.06 points in chess [−0.36, +0.24] and −0.09 in checkers [−0.56, +0.38]. The full search examined every root choice with alpha-beta cutoffs and used a different budget. Its costs are standalone. The capped alternatives include the common two-ply probe. These scores measure the effect of changing one decision per game. The earlier direct matches used the stronger policy throughout each game.

## What the memory learned

The reader investigated the runner-up in 9,977 of 10,868 chess positions. In checkers it investigated the leader in 8,920 of 11,701. The two inputs were stage and which of the leading candidates was tactical. Stage cutoffs match the prior experiment. Captures and promotions count in chess along with checks. Captures, crowning or allowing a capture count in checkers. A tactical runner takes precedence when both qualify.

Comparing a deeper score to a shallow one can favor whichever move gets the last turn. The chess runner-up extension changed the chosen move 8,827 times. A diagnostic added after observing this behavior played the shallow runner unconditionally when the policy requested a runner extension. That scored 49.59 in both games. A better follow-up would compare both finalists at the same horizon before allocating the next search step. Late positions were scarce, with zero chess and 16 checkers examples in evaluation.

## How Cogitamus and Memoria worked together

[Training](publish.cjs) used the [Memoria publisher](https://github.com/WillBeebe/memoria/tree/b3021378093329b34db1ef104453227678daa9f6) with the generated Fari runtime. Each domain has three action rooms. A, B and C represent loss, draw or stop, and win. Matched contribution IDs cover the same seed, seat and context groups in all three rooms. Of 20,000 training attempts per game, 18,078 chess and 19,477 checkers decisions were reached. Complete batches of 12 retained 18,072 and 19,476 respectively. Evaluation games never entered a room.

We published half the batches, pinned that snapshot, then appended the rest. Both [versions](evidence/pins.json) remain readable. The [Go reader](reader/main.go) checks every context against [Fari](evidence/fari.json), including empty cells, for 108 checks across 12 snapshots. It checks the contributor registry and evidence sizes before comparing point totals. The unique best action wins with at least 96 observed trials in the cell. Otherwise it stays shallow. This is a count-based policy. The experiment did not update neural weights. The checked-in rooms are read-only snapshots without private writer registries.

## Replay

Run `CGO_ENABLED=0 go run ./reader -verify evidence` from this directory with Go 1.26. It rebuilds both versions of each room from the compressed training logs in a private temporary directory. It verifies each version against its original digest and every context against the saved Fari forecasts. The [Fari 4 rule](replay/policy.fari) decides which branch to extend. Only after matching the frozen decisions does the [Go scorer](replay/score.go) read the two evaluation logs. The complete JSON report must match the saved values, including the paired intervals, controls and promotion decision.

For just the frozen decisions, run `go run ./reader evidence`. Add `-refit` before `evidence` to include the training replay. The checked-in Go policy enables offline use. Check its source with `(cd replay && faric go -package replay policy.fari | cmp - policy_gen.go)`.

To regenerate the game logs, set `INCLUDE_DIR` to the directory with the [pinned chess header](../README.md#reproduce) and run `sh rerun.sh` with C++20 and Go. This also compares the four simulator logs byte for byte. The original publisher remains as a record of how the independent Fari forecasts were made.

The compressed rows contain seed, seat, stage, tactical signal, results for shallow, leader extension, runner extension and full search, both incremental costs, both cap flags, shallow cost, standalone full cost and unconditional runner result. [Chess](chess.cpp) checks terminal states at the shallow horizon. [Checkers](checkers.cpp) retains the older shallow static horizon. Both new extensions check terminal states. The full reference keeps its original static leaf behavior.
