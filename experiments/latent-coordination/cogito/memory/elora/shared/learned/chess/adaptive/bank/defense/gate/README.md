# When should Cogitamus wake the defender?

**The learned switch kept all 38 original wins and scored 11 draws in 256 games.** It held seven of the 20 specific games drawn by the uncapped player. Three ended before the first possible switch. Of the 17 that became losses under the earlier hard limit, it recovered four. Four other openings supplied the rest of its draws.

Simple pacing still scored the most draws on the original panel. On fresh openings the switch gave up one win to a draw. I would keep simple pacing as the low-cost default and retain the defender for further experiments. The switch reduced the cost of consulting the model, with no convincing improvement in playing strength over either fixed schedule.

[All 20 games with annotated decisions](draws.pgn) · [Per-game comparison](draws.csv) · [Frozen protocol](PROTOCOL.md) · [Paired results](scores.json)

## What changed in play

The first 42 decisions after the six opening plies use the same search for every player. From decision 43 onward, the [switch](routes.py) chooses once per eligible turn, at the end of the three-ply probe. Simple pacing spreads the remaining budget over an estimated number of turns. The [defender](../matches_defense.py) can raise **or lower** that target. The existing iteration model still decides whether another pass looks worthwhile. A sleeping defender receives no calls. Live players search only the chosen continuation.

Each capped player gets at most **1,682,997 node visits per game**, including work on interrupted passes. It earns up to 32,768 per own move, can hold up to 196,608 and reserves 256 per possible future move. The learned switch peaked at 1,647,684. This is a limit on board search. Model calls and offline training are measured separately.

### Wins and draws by panel

Every cell gives wins / draws. Each panel contains 128 six-ply openings played once per color, or 256 games per player. The original panel was the target. The next two had also been seen in earlier experiments. Only the final panel was new at test time.

| Policy | Original | Second | Third | New | All 1,024 games | Original draws held out of 20 |
|---|---:|---:|---:|---:|---:|---:|
| Previous hard taper | 38 / 7 | 31 / 10 | 42 / 10 | 35 / 9 | 146 / 36 | 3 |
| Simple pacing | 38 / 13 | 31 / 13 | 42 / 9 | 35 / 10 | 146 / 45 | 7 |
| Consult defender every eligible turn | 38 / 11 | 31 / 16 | 42 / 13 | 35 / 12 | 146 / 52 | 8 |
| Random switch | 38 / 11 | 31 / 14 | 42 / 8 | 35 / 16 | 146 / 49 | 4 |
| **Learned switch** | **38 / 11** | **31 / 14** | **42 / 14** | **34 / 10** | **145 / 49** | **7** |
| Reference without a lifetime cap | 38 / 20 | 31 / 17 | 42 / 28 | 35 / 22 | 146 / 87 | 20 |

The switch turned eight earlier hard-taper losses into draws and four draws into losses on the original panel. Across all panels, [11 games](identity.json) became draws where both fixed schedules lost. Five went the other way. The switch also drew one game both schedules won.

With a draw worth half a point, the pooled switch advantage over pacing was +0.10 percentage points (paired 95% interval −0.41 to +0.61). Against always consulting the defender it was −0.24 (−0.86 to +0.38). On fresh openings it trailed the random switch by 1.56 points (−2.88 to −0.25). These are descriptive comparisons across several policies, using the mean of both colors per opening and one training seed. The original panels influenced development.

The opponent was Stockfish 19 with one thread, 16 MiB hash and a 1,024-node target per move. The referee recognizes threefold repetition and the fifty-move rule. No scored game hit the 512-ply stop. These results apply to this opponent and synthetic opening distribution. A draw here does not establish perfect defense.

## What a single call changed

After scoring, we [replayed three cases](interventions.json) from their openings. Each replay reversed exactly one wake decision, then let the frozen switch choose normally. We checked that the preceding moves, node charges and model decisions matched the scored game. Turn numbers count the player's decisions after the opening. Each intervention had the original hard cap.

| Opening and color | Observed result | Result after flipping one call at a time |
|---|---|---|
| 464, White | Draw where both fixed schedules lost | 75 draws and 9 losses. Five losses came from an extra call, four from skipping a call. |
| 505, Black | Loss where both fixed schedules drew | Only turn 43 rescued a draw in 38 attempts. Calling the defender changed e7d7 to a5c5 and cut visits from 5,578 to 2,036. |
| 951, White | Draw where both fixed schedules won | Six of 27 flips restored the win. Skipping the call on turn 44 used 1,947 visits in place of 51,420. Calling on turn 51 instead of pacing also worked in its own replay. |

A second [diagnostic](sensitivity.json) tried 16 seeded random schedules on each of the 20 reference draws. With hindsight, selecting one of the two fixed schedules per game could hold nine. At least one random schedule held 15 of the 20, including seven that both fixed schedules lost. Across the 320 games there were 78 draws and no wins. The count of 15 combines different schedules chosen after seeing outcomes. A single policy still has to decide when to switch during play. All diagnostic games are excluded from training and scoring.

An initial repeated-opening pilot reused opponent state between some games and was discarded. Every replacement replay used a fresh UCI game identifier. All 320 matched the scored moves up to the first possible switch. The scored matches already had unique game identifiers.

## Training and cost

We collected [512 training trajectories](states.jsonl) using a seeded 50% switch and sampled up to 32 decisions per game. Of 5,263 examples, 3,131 had identical moves and charges, so either choice left the same state. For 2,132 other positions we [played out both continuations](rollouts.py) from matched budgets and board histories with a fresh opponent context and simple pacing thereafter. Only **112** changed the final result. Consulting the defender helped 58 times and hurt 54 times. This is sparse supervision for learning when to intervene.

The [149-parameter network](learner.py) takes 18 measurements available before calling the defender. Six hidden units predict gain, harm, saved visits, extra visits and move disagreement. The score combines predicted game-point gain with up to 0.02 points for saving 20,000 visits on that decision, with a symmetric penalty for extra visits. Move disagreement helps during training only. The [2,971-byte FARI packet](gate/teachers.ftm) contains the weights and normalization values.

We fit 4,332 examples on openings 193–400. On openings 401–448 we [calibrated](training.json) the threshold to select the highest-scoring quarter, 233 of 931. Those 233 calls produced three better and three worse results with zero net points in the paired continuations. We froze the packet and threshold before scoring openings 449–960. Random switching uses that same calibration probability.

Across all scored turns the switch called the defender **4,719 times in 17,986 opportunities** (26.2%). The target decreased 3,598 times, increased 417 times and stayed the same 704 times. The switch spent 1,184,925,393 search visits overall, about 0.65% more than always consulting the defender. The [CPU timing test](inference.json) used 931 precomputed calibration inputs and reports the median of six pass means. The switch alone cost 21.0 µs per input, the switch with selective calls 40.8 µs and the defender alone 84.3 µs. An [independent rerun](verification_timing.json) measured 12.8, 24.7 and 46.8 µs respectively. Both runs roughly halved model inference time. These timings exclude feature extraction, the common pass model, search, opponent and I/O.

A useful follow-up would train on pairs of short sequences with the switch active after each intervention. In particular, it could learn when to keep a winning attack funded and when a cheaper move preserves a draw. Test that policy on fresh openings before drawing conclusions from the three diagnostic examples.

## Reproduction

The Mac CPU ran the experiment without paid compute. The [scorer](score_gate.py) used 3,072 earlier comparisons and replayed 359,291 half-moves in 3,072 newly scored games. The [route audit](audit.json) checked all switch ledgers and pass decisions and reproduced one full eligible turn in each game that had one. The [training audit](label_audit.json) checked 56,622 trajectory half-moves and 261,474 continuation half-moves.

| Material | Records | Results |
|---|---|---|
| Three earlier panels with two new players | [Games](games.pgn) · [Traces](games.jsonl) | [Scores](primary_scores.json) |
| Fresh openings with all six players | [Games](holdout.pgn) · [Traces](holdout.jsonl) | [Full comparison](scores.json) |
| Offline supervision | [Paired labels](labels.jsonl) | [Training](training.json) |
| Additional draw replays | [Traces](replays.jsonl) | [Sensitivity](sensitivity.json) · [Single changes](interventions.json) |

Run `shasum -a 256 -c evidence.sha256` here to check the recorded files. Follow the [chess setup](../../../../README.md#reproduce) for the pinned chess header, Stockfish 19 and FARI wire adapter. Set INCLUDE_DIR, STOCKFISH, CHESS_PYTHON and TRAIN_PYTHON to absolute paths, with chess 1.11.2 and NumPy 2.3.5 in the respective Python environments. WIRE can point to an existing adapter. Keep Python assertions enabled.

The verification run reproduced the FARI weights, scores, annotated chess games and all 149 single-turn interventions. Run `sh rerun.sh --verify` to rebuild in a temporary directory, refit the model, recheck the saved games, replay the single-call changes and compare outputs. Run `sh rerun.sh` to regenerate the training data and play the new games. Both modes reuse the historical comparison records. Timing varies and numerical differences across machines may affect byte comparisons.
