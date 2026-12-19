# Can a small model learn when to search deeper?

**Even spending won 33 games. The learned schedule won 31.** The estimated difference was −0.78 percentage points, with a paired 95% interval from −4.42 to +2.86. This trial leaves room for an advantage in either direction. The neural scheduler made most decisions faster and occasional decisions much slower. It saved little time on average.

[Pre-match plan](PROTOCOL.md) · [Scores and paired comparisons](scores.json) · [1,024 primary games in PGN](games.pgn) · [512 additional games in PGN](controls.pgn) · [Frozen FARI weights](router/teachers.ftm) · [Verification](audit.json)

## Whole games

Each policy played the same 128 fresh [six-ply openings](openings.json) as both colors against Stockfish 19. Stockfish had one thread, 16 MiB of hash and a target of 1,024 nodes per move. Wins count checkmates. Points give half credit to draws. No game reached the 512-ply safety limit.

| Policy | Wins | Draws | Losses | Win rate | Points | Mean nodes per turn | Mean depth in plies |
|---|---:|---:|---:|---:|---:|---:|---:|
| Even | 33 | 22 | 201 | 12.89% | 17.19% | 30,663 | 6.02 |
| Learned | 31 | 13 | 212 | 12.11% | 14.65% | 30,169 | 5.29 |
| Evaluation changes | 29 | 9 | 218 | 11.33% | 13.09% | 30,365 | 5.12 |
| Random | 27 | 10 | 219 | 10.55% | 12.50% | 30,525 | 5.26 |

The first 64 openings yielded 20 learned and 20 even wins. The second 64 yielded 11 and 13. Compared with even spending, learned timing turned ten non-wins into wins and gave up twelve wins. The paired points difference was −2.54 percentage points [−6.21, +1.14]. Against random timing, learned timing gained 1.56 percentage points in wins [−1.33, +4.45]. Each interval uses the variation in paired differences across 128 openings, averaging both colors. We trained once. The other comparisons are exploratory.

**Additional fixed-budget controls** use a different amount of computation. Always stopping at 8,192 nodes yielded 27 wins, 16 draws and 213 losses. Always allowing 106,496 yielded 35 wins, 25 draws and 196 losses. The increase of 3.13 percentage points in wins [0.07, 6.18] cost 99,789 versus 7,724 actual nodes per decision, about 12.9 times as much. The even schedule came within two wins of the most expensive player. [Control scores](control_scores.json) and [paired comparisons](contrasts.json) include uncertainty. The opponent is deliberately limited. These numbers do not establish a rating or performance against unrestricted Stockfish.

## Where the work went

All four main policies received 131,072 nodes per complete block of four of our decisions. Even spending allowed 32,768 each time. The other three allowed 8,192 on three decisions and 106,496 on one. Random timing chose a slot in advance. The two ranking policies used calibration percentiles with thresholds that declined over the block. They saw only the current position and the search so far. An unfinished final block, forced moves, mates, depth limits and different game lengths affect realized cost. Learned and even used 438.3 million and 430.8 million nodes across their respective games.

| Policy | Median decision | Mean decision | 95th percentile |
|---|---:|---:|---:|
| Even | 8.51 ms | 8.34 ms | 10.87 ms |
| Learned | 2.77 ms | 7.97 ms | 28.65 ms |
| Evaluation changes | 2.74 ms | 8.05 ms | 28.80 ms |
| Random | 2.69 ms | 8.03 ms | 28.69 ms |

These are elapsed times on an arm64 Mac with six concurrent match workers, including the C++ search, local process communication and Python scheduling. They exclude Stockfish's turn. The 1,024 main games took about 104 seconds. The median speedup also appears with random scheduling, which makes the pattern a consequence of many cheap turns. Average latency and the slowest decisions tell a different story.

Of 3,537 larger allowances, the learned policy assigned 1,843 (52.1%) to slot four, where it had to use the remaining budget. Only 1,839 changed the probe's move. The larger searches completed 7.38 plies on average, reaching ten or more on 368 turns. Across all 14,527 learned decisions, 384 reached ten plies. About 34.6% of nodes went into a final iteration that did not finish before the cap. An alternative worth testing is to reserve a steady minimum and carry unused work forward, with a prediction of whether the next full iteration will finish.

## What the network learned

The [training set](train.jsonl) contains 5,116 positions from 160 earlier self-play games and 1,024 calibration positions from 32 more. For each, we searched to both budgets. If the moves differed, we evaluated the two resulting boards separately with Stockfish at 8,192 nodes. The label was the change in the mover's estimated expected points using the python-chess WDL conversion. Matching moves received zero. This label estimates local benefit. Actual wins came only from playing the games.

The [547-parameter network](learn.py) uses 30 [probe features](probe.py), 16 hidden units and three outputs for gain, loss and probability of improvement. The scheduler ranks by predicted gain minus predicted loss. The [FARI adapter](../wire/main.go) stores the normalization data and weights as indexed float32 bit patterns in a 9,298-byte timeline. Workers use the model decoded from that packet. The network controls spending. The original chess evaluation still chooses every move.

The highest-ranked quarter of calibration positions averaged +0.0215 estimated points from deeper search, compared with +0.00554 across all positions. The highest tenth averaged just +0.0045. The ranking was uneven, and these are local estimates on previous self-play positions. [Training and calibration statistics](training.json) include all thresholds.

## What happened on the same boards?

In a separate diagnostic, we sampled one complete four-turn block from each of the 256 even-budget games. Every schedule considered the same 1,024 boards, so early choices could not change later positions. We compared all three search limits and asked Stockfish to score the resulting positions. These estimates can saturate at zero or one. An unchanged estimate need not mean two moves are equally good.

| Referee nodes | Blocks with a better deep option | Learned selections better / worse / unchanged | Mean gain over always stopping early, learned | Mean gain, even | Mean gain, random |
|---|---:|---:|---:|---:|---:|
| 8,192 | 28 of 256 | 14 / 11 / 231 | +0.00219 | +0.00273 | +0.00079 |
| 65,536 | 27 of 256 | 15 / 10 / 231 | +0.00245 | +0.00300 | +0.00076 |

The units are estimated game points per board on a zero-to-one scale. Random averages all four possible bonus slots. Under the longer review, the model picked a beneficial slot in 15 of the 27 blocks with such an opportunity. It also made ten choices worse. The simple evaluation rule had the same counts, with a slightly larger mean gain of +0.00340. The intervals for learned versus random and learned versus even both include zero. Giving the referee more time did little to change that conclusion.

Two examples illustrate why predicting a change of move is insufficient. On opening 570 at White's twelfth turn, the deep choice c7 replaced exd5, raising the longer referee estimate from 0.401 to 0.953. On opening 522 at Black's eighth turn, b6 replaced Qb6, dropping it from 0.9995 to 0.1545. These examples come from re-evaluating the even player's boards.

[First review](diagnostic.json) · [Boards and alternatives](alternatives.jsonl) · [Longer review](sensitivity.json) · [Rescored alternatives](rescored.jsonl)

## Implementation and checks

- [Search](budget.cpp) pauses inside the [original graph traversal](../graph/search.cpp) at 8,192 visited nodes. It can continue with the same stack and transposition table. All legal root moves enter a completed pass. Internal branches use alpha-beta bounds, null-move pruning and reductions of late quiet moves. Search stops at the node allowance, mate, forced move or 14 completed plies, with up to two tactical plies beyond the nominal depth. The last completed pass supplies the move. A single legal move consumes no search nodes.
- [Scheduling](matches.py) sees no future moves. The training and calibration openings use IDs 0–159 and 160–191. The new test uses 449–576. Opening positions do not overlap. Our synthetic opening distribution can yield uneven material. A game ends at a natural outcome, third occurrence, fifty-move threshold or 512 plies. The in-tree evaluator has no repetition history from before its root.
- [Replay](score_matches.py) checked moves, outcomes, budgets, early stops and PGN round trips across 181,506 half-moves. [Independent checks](audit.py) reproduced all 1,024 calibration scores and 932 scheduling decisions, including prefixes to the sampled blocks. The unmodified engine agreed on move, score and complete-iteration node count for all 124 sampled positive-depth decisions. Four forced moves required zero search.
- [Primary](games.jsonl) and [control](controls.jsonl) traces store one row per game. Each decision lists final move, nodes, completed depth, allowance, elapsed microseconds, probe move, probe depth, probe score, scheduling score, nodes in the incomplete iteration and final score. The opponent uses a separate engine with different node accounting.

## Reproduce

Run `shasum -a 256 -c evidence.sha256` here to check the recorded files. For engine replay use the dependencies in the [parent setup](../rerun.sh). Set INCLUDE_DIR to the directory containing the pinned chess.hpp, STOCKFISH to the Stockfish 19 binary and CHESS_PYTHON to a Python with chess 1.11.2. Use absolute paths. WIRE can point to the built adapter or the script will build it from the sibling FARI checkout. Run `sh rerun.sh --verify` for a scratch rebuild of both score reports, PGNs, the sampled engine audit and both same-board reviews.

For a fresh experiment set TRAIN_PYTHON to a Python with NumPy and run `sh rerun.sh`. We used Python 3.15.2 for games and Python 3.13.11 with NumPy 2.3.5 for fitting. The script preserves the recorded experiment and creates new files under a temporary directory. Worker count defaults to six. Keep assertions enabled. Model fixtures, timing and floating-point outputs may vary across builds.
