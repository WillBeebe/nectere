# Why did the seven-turn pause help?

**The earlier gain did not replicate. Both generated explanations remain unresolved.** Across 512 new [openings](openings.json) played in both colors, the pause saved 78% of defender calls and 0.18% of search visits. The original switch scored 4.5 more game points. Each draw earned half a point.

| Policy | Wins | Draws | Losses | Points | Defender calls |
|---|---:|---:|---:|---:|---:|
| Original switch | 120 | 69 | 835 | 154.5 | 6,292 |
| Pause for seven eligible decisions after each call | 119 | 62 | 843 | 150 | 1,389 |
| Randomly accept 25.4% of requests, mean over three seeds | 119 | 62 | 843 | 150 | 1,446 |

Half the openings used the original generator. The other half varied White's first moves. The pause trailed the switch in both groups. Its pooled score difference was −0.44 percentage points (approximate 95% interval −1.14 to +0.26). Against random acceptance the difference was zero (−0.41 to +0.41). These paired intervals group both colors and all seeds by opening. The data leave room for modest effects in either direction.

## What the program predicted

The [discovery program](discover.py) read the [previous study's](../README.md) FARI record and examined 1,280 historical pairs. In 391 pairs the pause blocked a repeat request. Only 37 of those pairs had different outcomes. Using 24 features available at the first blocked request, it searched 11,120 conditions built from one or two threshold comparisons. Humans supplied the feature vocabulary and [test rules](PROTOCOL.md). The program chose the conditions, directions and interventions, then [froze them](plan.json) before fresh play. Chess weights stayed fixed.

Both hypotheses predicted a larger benefit from blocking the call inside the selected group than outside it. Of the 1,024 new games, 334 reached a blocked request.

| Condition at the first blocked request | New cases | Full pause helped / hurt | Blocking this call alone helped / hurt |
|---|---:|---:|---:|
| At most 12 pieces and a difference of at most 10 centipawns between probe and final evaluation on the previous defender turn | 54 | 5 / 8 | 0 / 1 |
| At most 179,057 visits available this turn and a three-ply evaluation within 104 centipawns of equality | 74 | 3 / 6 | 0 / 1 |

The isolated test allowed the first blocked call without resetting the pause. **The same game accounted for both adverse outcomes.** With Black on [opening 1680](pairs.csv), allowing that call rescued a draw. All eight uncertainty intervals for the two conditions crossed zero after grouping by opening and applying the planned 2.8 standard-error margin. The [results](results.json) also cover the opposite rules and skipping one call under the original switch. The [FARI record](memory/teachers.ftm) stores the [inconclusive verdicts](lesson.json).

## Replay

The [audit](audit.json) checked 7,168 records covering 851,228 half-moves. We played 3,100 branches, including 1,024 unchanged controls, and reused 4,068 identical traces. Each branch paid for its entire shared prefix under the 1,682,997-visit cap. Stockfish 19 used one thread and a 1,024-node target per move.

From the [gate directory](../../README.md#reproduction), use the original environment with `WIRE` exported and `python` pointing to `CHESS_PYTHON`. Keep assertions enabled.

```sh
python -B research/discovery/cycle.py --workers 6
```

Add `--play` only in a clean study directory without saved outputs, with `PLAYER`, `PASSES` and `STOCKFISH` exported and the historical inputs available.
