# How much does deeper chess search help?

**Selective ten-ply search won 25 of 128 games. Three-ply search won 10 on the same openings.** Every game used Stockfish 19 as the opponent with a target of 1,024 nodes per move. Our engine used the original hand-written evaluation. It had no FARI advice, neural policy or opening book after the supplied first six half-moves. One ply is one side's move.

[Interactive replay of 384 games](replay.html) · [Completed games in PGN](continued.pgn) · [Final scores](continued_scores.json) · [Original results and search counts](scores.json)

## Paired games from openings

| Search policy | Wins | Losses | Draws | Win rate |
|---|---:|---:|---:|---:|
| 2 plies | 7 | 120 | 1 | 5.47% |
| 3 plies | 10 | 118 | 0 | 7.81% |
| 10 plies, selective | 25 | 81 | 22 | **19.53%** |

The advantage over three plies was **11.72 percentage points** (paired 95% interval +5.94 to +17.50). Sixteen games changed from non-wins to wins and one changed the other way. The first batch had 5 wins versus 1, the repeat 6 versus 2, and the additional holdout 14 versus 7. These are disjoint groups of 16, 16 and 32 openings, each played with alternating colors. They cover opening IDs 193–256 from the earlier trial. The first group used Mac search workers and the repeats used Elora workers. Stockfish ran on the Mac throughout.

The original 180-ply cap stopped 58 of the deep games. We [continued all capped games](finish.py) at each depth, first replaying the opponent's earlier searches and checking every reply. Of those 58, 42 ended in losses and 16 were drawn. All six capped three-ply games and both capped two-ply games ended in losses. The longest game took 440 plies. None reached the new 512-ply safety limit. All 42,984 plies in the completed comparison replayed legally. The win rates stayed the same. Draws include our experimental stops at the third repetition or fifty-move threshold.

All root moves enter the ten-ply search. Its faster mode uses late move reductions, re-search of promising reduced moves, and null-move pruning inside the tree. Some branches are shallower. This is a comparison of complete search policies. The results cannot isolate depth alone or establish performance against unrestricted Stockfish. Intervals use the paired change in win indicators averaged across colors for each opening, with Student t margins. Multiple exploratory comparisons were made.

## How much work did the graph cache save?

We separately disabled the selective shortcuts and searched every legal move with alpha-beta bounds to ten plies on the first six openings. **Caching reduced node visits by 72.06%**. The chosen move and score matched with the table on and off in every case. Different move ordering contributes to the saving. The faster selective mode chose a different move on four of the six boards.

| Opening | Legal moves | No table | With table | Chosen move | Selective move |
|---|---:|---:|---:|---|---|
| 193 | 32 | 511,768,397 | 151,384,174 | d2d4 | b1c3 |
| 194 | 21 | 224,481,185 | 59,074,314 | g1f3 | a2a4 |
| 195 | 20 | 119,788,709 | 33,768,433 | d2d4 | g1f3 |
| 196 | 1 | 24,180,418 | 8,693,949 | e1f2 | e1f2 |
| 197 | 20 | 226,952,425 | 60,101,860 | g2g3 | b1c3 |
| 198 | 24 | 225,535,443 | 59,341,920 | g1f3 | g1f3 |
| **Total** | | **1,332,706,577** | **372,364,650** | | |

[Search source](search.cpp) · [Raw measurements](graphs.jsonl) · [Low-depth parity checks](parity.json) · [Separate full-width endgame games](../deeper/README.md) · [20-ply analysis](../endgames/README.md)

Iterative deepening orders moves using the prior pass, cached move, captures, killer moves and history scores. Principal variation searches use a narrow score window and re-search as needed. The transposition table stores scores and bounds under 64-bit position keys and checks depth, ply and fifty-move clock before returning a score. It resets logically for each decision. It reuses positions within a decision, distinct from the separate durable FARI experiment. Both modes extend tactical lines up to two plies beyond the nominal horizon. The played game referee checks repetition. Neither engine scores hypothetical repeated positions in the search tree.

The cache comparison counts visits, including cache returns and earlier iterative deepening passes. The full-width engine with this ordering and table differed in traversal cost from the [earlier full-width implementation](../deeper/README.md). The two versions agreed on the first two tested moves and scores. At two through four plies, all 654 comparison positions and depths agreed with the reference engine on score and move with and without our table. Across the first 180 plies of the selective games, 8,158 player decisions used 7.12 billion node visits. Median engine time was 109 ms per move and the 95th percentile was 686 ms, excluding process communication. Timings mix machines under different loads.

## Reproduce

Use the [parent chess environment](../rerun.sh), including its pinned chess.hpp, original PLAYER and Stockfish binaries. Run from the chess folder with Python chess 1.11.2. The graph reports can be rebuilt from the saved records with the final three Python commands. To run new matches, work in a fresh copy without the existing graph JSONL files. The scripts resume existing games and the benchmark requires a fresh output path.

```sh
set -eu
export ENGINE="$(mktemp -d)/graph"
c++ -I"$INCLUDE_DIR" -O3 -std=c++20 -DNDEBUG graph/search.cpp -o "$ENGINE"
python3 -B graph/check.py
python3 -B graph/benchmark.py
python3 -B graph/play.py --threads 4
python3 -B graph/play.py --threads 8 --first 209 --count 16 --out graph/repeat.jsonl
python3 -B graph/play.py --threads 10 --first 225 --count 32 --out graph/holdout.jsonl
python3 -B graph/finish.py 6
python3 -B graph/review.py
python3 -B graph/verify_finish.py
python3 -B graph/view.py
```

The engine accepts a line containing mode, depth, table flag and FEN. The outputs in graphs.jsonl store move, then score, nodes, table hits, table returns, move-loop cutoffs, reduced probes, restored probes, null-move cutoffs and elapsed microseconds, followed by legal root moves. Game traces store the root count in the last field. Engine time and match duration vary by machine.
