# Can Cogitamus keep its wins and save more draws?

**All 38 original wins survived. The learned defender raised draws from seven to 11, short of the 20 from the player without a lifetime cap.** Simple pacing reached 13 on the same openings. Across three panels the learned defender kept all 111 prior wins, recorded 40 draws versus 27 under the old cap, and visited 8.2% fewer search nodes. The comparison against simple pacing is still uncertain.

[Experiment plan](PROTOCOL.md) · [Whole-game follow-up](FOLLOWUP.md) · [Scoring and transitions](comparison.json) · [Verification](audit.json) · [FARI defense model](guard/teachers.ftm)

## The same games, in both colors

Each panel contains 128 openings and 256 games per player. Every cell gives wins / draws / losses. The last column reports actual node visits across the three panels. The uncapped reference keeps the per-turn and bank limits but has no lifetime cap.

| Player | Original | Second | New | Total nodes |
|---|---:|---:|---:|---:|
| Previous hard cap | 38 / 7 / 211 | 31 / 10 / 215 | 42 / 10 / 204 | 969.2 M |
| Simple pacing | 38 / 13 / 205 | 31 / 13 / 212 | 42 / 9 / 205 | 895.7 M |
| Learned defender | 38 / 11 / 207 | 31 / 16 / 209 | 42 / 13 / 201 | 889.7 M |
| Whole-game forecast | 38 / 9 / 209 | 31 / 12 / 213 | 42 / 11 / 203 | 841.7 M |
| Uncapped reference | 38 / 20 / 198 | 31 / 17 / 208 | 42 / 28 / 186 | 1,486.5 M |

The first two panels were already known from the [prior experiment](../README.md). We used the next 128 unseen openings to test generalization without changing the policy. The whole-game forecast was added after observing early results on the prior openings. It retained 110 of the 111 original wins across all panels, replacing one win with a different one. The learned defender and simple pacing each retained all 111.

## Which draws came back?

On the original panel, 17 of the uncapped player's 20 draws had become losses under the prior cap. Four other games had become draws. The learned defender recovered **five of those 17 specific games**. Across all its games on this panel, it turned eight prior losses into draws and lost four prior draws, gaining four draws overall. All eight rescues reached the fifty-move threshold.

Across the three panels, 21 previous losses became draws and eight previous draws became losses. That net increase of 13 includes five recoveries from the 47 uncapped draws previously lost. The remaining gains came from different games. The 40 draws were 24 fifty-move outcomes and 16 repetitions. The 512-ply safety limit did not decide any game.

In opening 565 as White, the two players first diverged at move 46. The previous schedule spent 55,616 nodes on Rc2. The defender spent 1,781 on Rc7+. The earlier game ended in a loss after 80 of our decisions. The defender drew after 177 and used 1,631,857 total nodes, the most of any of its games. This illustrates how savings can extend a defense. Many later choices also differed.

The paired draw-rate change against the old cap was +1.69 percentage points across all panels, with a 95% interval of +0.31 to +3.07. On the new panel alone it was +1.17 [−1.15, +3.49]. The combined gain over simple pacing was +0.65 [−0.69, +1.99]. Intervals average both colors per opening before calculating a Student t margin. They describe variation across openings in a single exploratory run. They do not account for trying multiple policies. The clearest result is that reserving search work for later helped. The contribution of the second network remains less certain.

## How the defender spends

All capped players have **1,682,997 search nodes per game**. A turn adds at most 32,768 and the bank holds at most 196,608. We reserve 256 nodes for each possible future turn. Credits never cross games. All visited nodes count, including the partial iteration if time runs out. The new schedules keep unissued principal available instead of discarding grants that exceed the bank ceiling. That accounting change is shared by the two pacing policies. Node counts exclude model inference and opponent work.

The [scheduler](matches_defense.py) leaves the first 42 decisions under the previous learned iteration policy. Most wins in the previous trial ended before then. Afterward, both new schedules pace the remaining balance over an estimated horizon. Simple pacing uses the same formula for all positions. The defender scales the target using an 885-parameter network's estimates of gain, harm and expected game points. When an attack looks likely to win, it can keep the larger allowance until decision 55. The original 629-parameter model still forecasts the cost and benefit of each additional pass. The target only governs starting another pass. The ledger supplies the hard stop.

### What the model saw

A [first sample](samples.jsonl) of 5,382 late positions from earlier games had only 13 with a depth-three move rated between 0.10 and 0.90 expected points inclusive. To increase the number of close decisions we [added](balanced.py) earlier self-play positions and constructed legal endgames with roughly balanced material. The constructed positions need not arise from normal play. We trained on 14,768 positions and calibrated on 2,867. No board placement was shared between these splits. The test openings began after all training openings.

The [defense model](guard.py) estimates the local benefit of going from a three-ply move to the best complete pass within 32,768 visits. We scored both continuations with Stockfish 19 at a target of 8,192 nodes each. A local rescue means moving from below 0.25 expected points to at least 0.40. The top quarter by predicted net gain contained 25 of 30 local rescues on calibration. Those rescues measure changes in estimated points. We measured actual outcomes in the game trials. The [training report](guard.json) separates constructed, historical and self-play examples.

For the [follow-up](endgame.py), a [628-parameter network](survival.py) learned from 512 new teacher games on older openings. It estimated the chances of winning and drawing and the remaining number of decisions. It trained on 416 games and was tested for calibration on 96. On calibration positions its remaining-length prediction missed by about 23 turns on average. It conserved the most compute, but saved fewer draws. See the [whole-game training metrics](survival.json).

## Verification and replay

All games used the previous chess evaluator and selective graph search. Stockfish 19 played with one thread, a 16 MiB hash and a 1,024-node target per move. These results depend on that limited opponent. Surviving for fifty moves against it does not imply an objectively drawn position.

We verified 333,625 half-moves in 2,816 new evaluation games and 63,261 in the 512 teacher games. Separately, we replayed 1,024 historical comparison games. The [audit](verify_defense.py) checked 430,405 decisions to start or skip an iteration and reproduced 1,255 sampled late turns including model forecasts, moves and charges. The two controls on the new panel ran live. Paired score reports include the exact recovered opening IDs and colors.

| Evidence | Games | Scores | Traces |
|---|---|---|---|
| First two panels | [PGN](games.pgn) | [Results](scores.json) | [JSONL](games.jsonl) |
| Unseen openings and live controls | [PGN](holdout.pgn) | [Results](holdout_scores.json) | [JSONL](holdout.jsonl) |
| Whole-game forecast | [PGN](endgame.pgn) | [All comparisons](comparison.json) | [JSONL](endgame.jsonl) |

Run `shasum -a 256 -c evidence.sha256` here to check recorded files. Use the [parent setup](../rerun.sh) for the pinned chess header, Stockfish 19, chess 1.11.2 and NumPy 2.3.5. Set absolute paths for INCLUDE_DIR, STOCKFISH, CHESS_PYTHON, TRAIN_PYTHON and optionally WIRE. Keep Python assertions enabled. Run `sh rerun.sh --verify` to rebuild the models from recorded examples and check outputs in a temporary tree. Run `sh rerun.sh` to regenerate the examples and play the games. Timing and fitted weights may vary across machines. This run used the Mac CPU with no paid compute.
