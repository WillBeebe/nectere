# Exact 10- and 20-ply chess endgames

All six three-piece positions reached the requested depths on one Mac arm64 CPU thread set to background quality of service. One ply is a turn by one player. A 20-ply line gives each side ten moves unless the game ends earlier.

The extra depth revealed two forced mates. In evaluation game 846, White's best defense still allows Black to mate in 16 plies. In game 1674, White can promote and force mate in 15 plies. The 10-ply search could see the material advantages in both games. The first move selected at the two depths was the same in all six positions, including ties.

## Recorded searches

Game indices are zero-based in [the original evaluation](../eval.json). Start ply is the number of half-moves replayed to obtain the input. A positive score favors the side to move. Numeric scores use the [existing engine's](../engine.cpp) units. Mate distances below are plies from the supplied position.

| Game | Start ply | Ending | At 10 plies | Calls | Time | At 20 plies | Calls | Time |
|---:|---:|---|---:|---:|---:|---:|---:|---:|
| 432 | 61 | Rook | −534 | 163,619 | 69.8 ms | −548 | 3,700,089 | 2.237 s |
| 738 | 80 | Rook | Mate in 5 | 209,407 | 85.0 ms | Mate in 5 | 3,814,537 | 1.701 s |
| 846 | 64 | Rook | −548 | 247,463 | 92.5 ms | Mated in 16 | 3,976,811 | 1.615 s |
| 18 | 65 | Pawn | +326 | 15,177 | 5.8 ms | +934 | 1,005,012 | 0.417 s |
| 540 | 60 | Pawn | +232 | 33,972 | 14.6 ms | +286 | 1,364,773 | 0.532 s |
| 1674 | 70 | Pawn | +949 | 31,213 | 8.5 ms | Mate in 15 | 5,018,730 | 1.861 s |

| All six positions | 10-ply calls | 10-ply time | 20-ply calls | 20-ply time |
|---|---:|---:|---:|---:|
| Ordered alpha-beta with transpositions | 700,851 | 0.276 s | 18,879,952 | 8.363 s |
| All legal edges with transpositions | 7,805,860 | 1.529 s | 130,945,836 | 24.734 s |

Calls include the root, leaf calls and transposition hits. The 20-ply alpha-beta pass visited 3,690,843 distinct position-and-depth states across the six fresh tables. Timings cover search only in one run, excluding process startup, output and replay. The [saved results](trial.json) contain all FENs, per-move scores and principal lines. Games 432, 18 and 540 each have a full 20-ply principal line.

## Verification and scope

The [C++ runner](endgames.cpp) uses Disservin's chess.hpp, the parent piece-square evaluator and exact integer keys for both kings, the optional third piece and square, side to move and ply. Each root action receives a full search window. Internal alpha-beta bounds and matching transpositions are the only cutoffs before the depth limit or a terminal state. There are no extension plies, move caps or time limits. A second pass disables alpha-beta and visits every legal edge of each unique nonterminal position at each depth. It uses the same move generator, leaf evaluation and key representation. All **112** action scores agree between the two passes. The original engine also agrees on all root scores at five plies without transpositions. Python chess validates the start positions, legal root choices, principal lines and mate distances.

This is fixed-depth minimax on selected low-material positions. Non-mate scores remain estimates of the position at the horizon. No model training, FARI lessons or tablebases were used. These measurements do not establish that a 20-ply full-board search is affordable. As in the parent evaluator, search omits repetition claims. Each root has two kings and one pawn or rook, no castling rights, no possible en passant capture and a half-move clock low enough to exclude the 50-move threshold through ply 20.

## Reproduce

Use the pinned header and chess 1.11.2 virtual environment from [the chess experiment](../rerun.sh). Run `sh run.sh /absolute/path/to/dependencies` from this directory with the path containing `chess.hpp` and `venv`. The [verification harness](run.py) loads the original eval.json and writes a new trial.json under a scratch directory. The recorded results stay unchanged.
