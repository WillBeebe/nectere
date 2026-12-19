# Chess stress tests on the Mac and Elora

[When to ask for help and when to search deeper](../transfer/autonomy/README.md) compares learned consultation, faster two-ply decisions and selective tactical search in both chess and checkers.

[Generating and testing explanations](adaptive/bank/defense/gate/research/discovery/README.md) challenges the earlier seven-turn pause result. [Cross-game transfer](../transfer/README.md) and [peer advice](../transfer/council/README.md) use smaller players to test how much other games can teach a specialist.

[Testing opposite ideas about defensive timing](adaptive/bank/defense/gate/research/README.md) lets a controller choose the next experiment, challenge its choice on 256 new openings and store a verdict in FARI.

[Choosing when to wake the defender](adaptive/bank/defense/gate/README.md) tests a learned switch against simple pacing, regular defender calls and random switching. It tracks each of the original 20 draws and measures how often changing one decision changes a game.

[Defending a position under a hard budget](adaptive/bank/defense/README.md) compares learned and fixed ways to save search time for long games, with matched wins and draws across 384 openings.

[Banking unused search nodes](adaptive/bank/README.md) tests whether predicting the cost and benefit of one more iteration can beat the 35-win benchmark. The new experiment includes a separate panel of fresh openings and a hard total spending limit.

[Can a small FARI model learn when to search deeper?](adaptive/README.md) covers the 1,536-game scheduling experiment, including four policies with matching four-turn budgets.

[Depth-ten games and graph benchmarks](graph/README.md) · [Replay the depth comparison](graph/replay.html) · [Twenty-ply endgames](endgames/README.md) · [Replay the FARI comparison](replay.html)

**Lookahead carried over to chess. The durable advice changed many moves, with no clear gain in wins.** A small search engine with FARI advice won 481 of 512 against a greedy player. Facing Stockfish 19 with a target of 1,024 nodes per move, it won 45 of 512. The same engine without advice won 44.

[Ten-ply exact search](deeper/README.md) · [Main scores](scores.json) · [All 4,608 main games in PGN](games.pgn) · [Depth comparison](deep_scores.json) · [512 deeper games in PGN](deep.pgn) · [FARI file](memory/teachers.ftm)

## What played

This is a new chess-specific experiment adapting the lookahead and persistent lesson ideas. Both policies play through the same [C++ evaluator](engine.cpp), using material, piece placement, king safety, advancement and endgame activity. No checkers weights or neural chess model are used. Stockfish runs as a separate opponent.

- Greedy evaluates all immediate legal moves.
- Search considers every legal move and one opponent reply. At the horizon it can follow captures, promotions or check evasions for up to two additional half-moves.
- Search with FARI adds a learned preference only among moves within 24 centipawns of the leading search score. The [receiver](league.py) reads a frozen, indexed FARI timeline once and uses the decoded rules in memory. Preferences never override a legal-move restriction.

| Opponent | Greedy wins | Search wins | Search with FARI wins | FARI gain, percentage points and 95% interval |
|---|---:|---:|---:|---:|
| Greedy | 149 (29.10%) | 479 (93.55%) | 481 (93.95%) | +0.39 [−1.99, +2.77] |
| Stockfish 19, 64 nodes | 8 (1.56%) | 72 (14.06%) | 72 (14.06%) | 0.00 [−2.11, +2.11] |
| Stockfish 19, 1,024 nodes | 0 | 44 (8.59%) | 45 (8.79%) | +0.20 [−1.19, +1.59] |

The teaching policy changed 3,222 of 30,343 eligible decisions across the three opponents. In the 1,024-node matches, seven previous non-wins became wins and six wins disappeared. Search plus FARI finished with 45 wins, 456 losses and 11 draws or stops. All 45 wins were checkmates. The Stockfish budgets are small per-move UCI node targets. The engines count different kinds of nodes. These results do not estimate strength against unrestricted Stockfish or a chess rating.

## The cost of one more ply

For a separate [depth test](depth.py), we ran search without FARI over the same 256 opening positions with colors reversed against Stockfish 19 at a target of 1,024 nodes. The two-ply rerun reproduced all 512 recorded games exactly. The additional full ply retained the same two half-moves of optional tactical extension.

| Full plies | Wins | Losses | Draws or stops | Win rate | Evaluator nodes per decision | Full panel, seconds |
|---|---:|---:|---:|---:|---:|---:|
| 2 | 44 | 449 | 19 | 8.59% | 1,787 | 8.62 |
| 3 | 47 | 427 | 38 | 9.18% | 32,215 | 30.99 |

The third ply required about **18 times as many search nodes per decision**. Twelve prior non-wins became wins and nine wins disappeared. The net change was +0.59 percentage points (paired 95% interval −1.18 to +2.35). Sixteen additional games reached the safety limit. Wall time includes the opponent, four concurrent workers and process startup. It excludes generating the PGNs.

## How the memory was learned

In [192 training games](train.json), both players chose uniformly from moves within 30 centipawns of the best two-ply score. Each eligible choice received the final game result from the mover's perspective, with wins worth +1, losses −1 and all other outcomes zero. For that position the learner subtracted the same reward spread evenly over the eligible moves, producing a preference relative to the choices available.

The move signature uses game phase, moving piece, capture, check, central destination, castling and whether the destination was attacked before the move. For a signature selected at least eight times, the learner multiplied its cumulative relative reward by 50, divided by the selection count plus 18, rounded and clipped to ±12 centipawns. Zero bonuses were omitted. The [wire adapter](wire/main.go) stored the remaining 93 preferences with a positive offset of 13. The packet occupied 1,265 bytes, excluding the interpreter and engine. Training finished before testing, and no test moves updated the packet.

## Evidence and limits

[Training openings](openings.json) and [test openings](panel.json) were generated from the standard initial position. The first two half-moves came from small sets of common moves. The following four were sampled among moves within 55 centipawns of the leading greedy move. Every starting board was distinct. Training used indices 0–191. A Stockfish protocol smoke test used index 192, excluded from evaluation. Each evaluation policy used indices 193–448, with both colors at every position. This opening distribution is synthetic and includes uneven positions.

Every win rate uses all 512 games, including stalemates, insufficient material, experimental stops for threefold repetition or fifty moves, and the 180-half-move safety limit. The score tables show paired differences by opening. For each opening we averaged the two color differences and used a 1.97 standard-error margin across those 256 paired values. These intervals describe variation across sampled openings for one fixed training run.

On the Mac, the independent [python-chess](https://pypi.org/project/chess/1.11.2/) referee compared the complete legal root move set with [Disservin's C++ library](https://github.com/Disservin/chess-library/tree/e6ef6b7a54a38534864f4cdafe8354162cd3e23e) on every in-house decision. The C++ move generator counted 197,281 leaves from the starting position at depth four. Replay checked legal moves, end conditions and outcomes for 370,476 evaluation half-moves and 26,276 training half-moves. The [Stockfish 19](https://github.com/official-stockfish/Stockfish/releases/tag/sf_19) subprocess received one thread, a 16 MiB hash table and a new-game command per game.

## Reproduce

Run `shasum -a 256 -c data.sha256` and `shasum -a 256 -c deep.sha256` in this directory to check the saved records. Run `sh rerun.sh` for a fresh Mac experiment in a temporary directory. It uses Python 3.15, Clang, Go, a cached Go module set and the sibling FARI checkout used for [checkers](../checkers/combined/trust/peers/METHODS.md). Set `FARI_WIRE` to its absolute wire directory if needed. The script fetches the pinned chess libraries and official macOS Stockfish binary, checks the C++ header and engine archive digests and rebuilds both panels. Timings will vary. Keep assertions enabled for [scoring](score.py) and [decision replay](verify.py).

## Replay the FARI experiment

The [offline viewer](replay.html) compares 4,608 saved chess games. It opens on an illustrative win and includes examples in both directions. For 1,271 pairs the viewer independently reproduced the first changed move using the frozen packet. To rebuild it in the parent trial environment run `python3 -B viewer.py` with PLAYER and WIRE defined.
