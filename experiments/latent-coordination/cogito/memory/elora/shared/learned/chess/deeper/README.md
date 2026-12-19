# Full-width chess at ten plies

We searched every legal root move to ten plies (five turns per side), with up to two additional half-moves for captures, promotions and check evasions. The tests reuse the [shallow engine's evaluation](../engine.cpp). We used no FARI tie-breaking, opening book, endgame tablebase or neural move scorer in our player. Stockfish was the independent opponent.

## Decisions from crowded boards

| Position | Legal moves | Chosen move | Search score | Nodes | First elapsed time |
|---|---:|---|---:|---:|---:|
| [Opening 193](benchmark-193.json) | 32 | d2d4 | −3 | 226,425,116 | 27.73 s |
| [Opening 194](benchmark-194.json) | 21 | g1f3 | −378 | 97,079,732 | 11.90 s |
| [Move 12 in opening 193](benchmark-0.json) | 32 | f2f3 | −28 | 229,665,122 | 26.44 s |

The two starting positions are the first two six-half-move openings from the earlier [held-out panel](../panel.json). The middlegame comes from the first 22 plies played by the two-ply challenger as White against Stockfish 19 at 1,024 nodes. Search scores are internal centipawn estimates from the mover's perspective. These are individual decisions, separate from the games below.

[The first opening measurement](bench.json) and [the first middlegame measurement](middlegame.json) ran before adding counters. The repeated measurements include the counters. Opening 193 repeated exactly in 54.75 s under concurrent load and recorded 14,500,866 table returns and 42,216,925 move-loop beta cutoffs. The different wall times reflect shared CPU resources. Node counts include repeated searches, transposition-table returns and all iterative-deepening passes at a given target depth.

## Endgame panel

[Starting positions](positions.json) · [Games and per-move evidence](d10.jsonl) · [Replayable PGNs](d10.pgn) · [Totals](d10-scores.json)

**The player delivered 7 checkmates, lost 9 games and drew or stopped 16.** That is a 21.875% win rate over all games, or 46.875% with a half-point for each draw or stop. All seven wins came as White, the side to move in these starting positions. Among the 16 non-decisive games, 12 repeated a position three times, two met the fifty-move threshold and two ended with insufficient material. No game hit the 180-ply cap.

The 832 ten-ply decisions visited **4,450,592,511 nodes**, including 1,439,729,737 transposition-table returns. We recorded 611,241,967 move-loop beta cutoffs. The median decision took 141 ms and visited 953,922 nodes. The average was 5.35 million nodes per decision because a few searches were substantially larger. The 726 seconds in the scores file sum decision times across four concurrent workers. Replay verified all 1,665 half-moves.

Each of 16 positions was played with our search on both colors. The opponent was Stockfish 19 at a target of 1,024 nodes per move, one thread and a 16 MiB hash table. Each position starts with the saved FEN including turn and fifty-move counter. Repetition history starts from that position. A third occurrence, fifty moves, insufficient material or 180 additional plies stops the match. Only checkmates count as wins.

The [sampling script](sparse.py) takes the first qualifying board for each of the first 16 distinct opening IDs found in the [original traces](../eval.json). Eligibility requires White to move from ply 52 onward, five through seven pieces including at least one pawn, no queens, no check, at least two legal choices, at most eight quiet half-moves, material for both sides and a material difference no greater than a pawn. The material filter uses pawn 1, minor piece 3 and rook 5. Similar material does not guarantee similar winning chances. These positions represent a specific set of endings. The results have no direct interpretation as a rating or win rate from the starting position.

## Search and validation

[The C++ search](engine.cpp) uses iterative deepening, move ordering, alpha-beta bounds, null-window probes followed by re-search when needed, and a per-decision transposition table. Bounds can eliminate provably irrelevant subtrees. No legal move is discarded on a heuristic estimate of its strength. There are no late move reductions or null moves. The table uses a 64-bit board key and checks the remaining depth, root distance and fifty-move counter before reusing a score. Previous best moves may still influence ordering. Equal scores pick the lexically earliest UCI move. The referee applies repetition to the played game. The evaluator does not score hypothetical repetitions during search.

Against the original full-window [engine](../engine.cpp), [654 root tests](parity.json) at depths two through four matched both the principal move and its exact score. The test compares all root moves with the legal referee. [Verification](verify.py) regenerates the starting positions, checks color coverage and replays the games with python-chess. For each of our decisions it checks the depth, chosen legal move and legal move count.

## Reproduction

Use the Mac environment and pinned dependencies from [the parent experiment](../rerun.sh). Set PLAYER to the original engine executable and STOCKFISH to the official Stockfish 19 executable. From this folder, put the pinned chess.hpp include directory in INCLUDE_DIR. Commands below write reports into this folder. The game runner resumes from completed lines of d10.jsonl. For a fresh panel use a separate copy of the source tree with an empty d10.jsonl.

```sh
export DEEPER="$(mktemp -d)/deepstats"
clang++ -std=c++20 -O3 -DNDEBUG -I"$INCLUDE_DIR" engine.cpp -o "$DEEPER"
python3 -B parity.py
python3 -B benchmark.py 193
python3 -B benchmark.py 194
python3 -B benchmark.py 0
python3 -B sparse.py --depth 10 --workers 4
python3 -B verify.py
```
