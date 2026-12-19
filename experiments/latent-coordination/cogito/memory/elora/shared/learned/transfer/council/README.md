# Four specialists exchange advice

**Trust-weighted advice helped the chess specialist and hurt the checkers specialist.** Simple majority voting chose planning in every situation. Always choosing planning directly achieved the same results as voting. These tests give no reason to use a committee when the only objective is the highest score against this opponent.

[Protocol](PROTOCOL.md) · [Specialist messages and weights](messages.json) · [Scores and paired comparisons](results.json) · [Earlier shared-bank test](../README.md)

## The exchange

Each specialist learned from 10,000 games of its own domain. Each has its own pair of [Memoria readers](experts.cjs). Chess, English checkers, hidden fleets and four in a row share the nine situations defined in the [transfer experiment](../README.md#what-the-games-shared). For each situation they exchange a numeric forecast of how many more game points the planning heuristic earned than the immediate choice, the direction of that preference and the number of observations for each action.

The home player has legal moves and controls the final choice. Each peer can advise it on which heuristic to use. All nine answers are cached before play. This is a single exchange of predictions. The specialists do not discuss individual board positions, propose moves from another game or update weights during testing.

For example, in the late stage after the home player scored and the opponent did not, the chess and checkers forecasters estimated a planning advantage of 0.060 and 0.128 points. The fleet and four-in-a-row specialists estimated 0.009 and 0.309. All four preferred planning. The size of their estimates differed enough to change how often the home player planned.

## New games

Five thousand new seeds per target were played from both seats for each of eight policies. That gives 10,000 games per cell and 160,000 total. Entries show game points earned per 100 games, with a draw worth half a point. All games used the same lightweight players and 50/50 reference opponent as the [transfer test](../README.md), with new seeds. Both candidate moves are computed at every decision. No timing advantage is implied.

| Reader | Chess | Checkers |
|---|---:|---:|
| Home specialist with 10,000 games | 74.015 | 83.880 |
| Average of four recommendations | 73.290 | 77.560 |
| **Trust-weighted advice** | **75.615** | **81.975** |
| Trust with planning rate adjusted | 75.300 | 83.375 |
| Advice for the wrong situation, rate adjusted | 74.445 | 83.490 |
| Home specialist with 40,000 games | 74.115 | 84.335 |
| Majority vote | 90.200 | 87.060 |
| Always plan | 90.200 | 87.060 |

The primary comparisons group both seats by seed and use a margin of 2.52 standard errors across seeds for four contrasts.

| Difference in points per 100 games | Chess | Checkers |
|---|---:|---:|
| Trust minus 40,000-game specialist | +1.50 [+0.80, +2.20] | −2.36 [−2.98, −1.74] |
| Adjusted trust minus wrong situation | +0.86 [+0.07, +1.64] | −0.12 [−0.72, +0.49] |

The [trust rule](council.py) reserves half the weight for the home specialist. It estimates reliability from 30,000 separate historical games of the target, using disagreement with the local calibration forecast, uncertainty in both estimates and the smaller action count. It splits the other half among the three peers. This experiment uses more total data than the home-only control. The control has the same number of target-game observations available at the game level, including calibration games.

The second comparison shifts each peer's replies by four contexts and fits the same weights anew. Both variants adjust the decision threshold to the home specialist's frequency on the historical mix. Actual planning rates varied slightly as play unfolded. They were 76.54% and 76.23% in chess and 85.30% and 84.57% in checkers. The chess result suggests some value from advice matched to the current situation. Checkers showed no clear gain from that match. The players could not decide to ignore all peers, even when the home specialist was better calibrated. That is a useful restriction to relax next.

## Reproduction

Use the [parent dependencies](../README.md#reproduce) and run `sh run.sh` from this directory. It reads the original training logs, rebuilds the separate FARI memories and compares the messages, scores and [chess](chess.txt.gz) and [checkers](checkers.txt.gz) game records. The main study and this one use distinct test seeds. Counts and grid order appear in [messages.json](messages.json).
