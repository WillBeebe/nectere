# When should the player ask for help or search deeper?

**The strongest player in the direct matches searched three plies and continued through forcing moves for up to two more.** It scored 67.43% against fixed four-ply chess and 53.05% against fixed four-ply checkers while examining fewer positions. The learned consultation rule improved both specialists over always taking peer advice. Neither specialist matched the strongest search policies.

[Protocol](PROTOCOL.md) · [Paired results](evidence/results.json) · [Extended matches](evidence/duel.json) · [Timing](evidence/timing.json) · [Prior council](../council/README.md)

## When the specialists ask

Each specialist can act alone or ask the [four specialists](../council/messages.json) for a trust-weighted recommendation. The new gate decides before looking up that recommendation or drawing the action coin. It only faces a choice if the immediate move and the two-ply move differ. Both proposals are already available. Consulting is an in-process lookup of a cached numeric recommendation. In [4,500 synthetic cases](test_gate.cpp), flipping the advice between opposite extremes changed the decision exactly when the gate chose to ask.

Each of the four specialists had 10,000 training games in its own domain. The previous council calibrated trust on 30,000 more historical games of the target domain. The gate also learned from new games. The home-only comparison therefore uses less training data.

Against an opponent that always looks one reply ahead, chess asked **136,897 times in 148,768 disagreements** (92.0%). Checkers asked **53,141 times in 185,890** (28.6%). Against the earlier coin-flip opponent, the rates were 73.6% and 34.6%. The learned rule sees position features and decision counts. It has no access to the opponent’s identity.

Two examples from the fitted trees explain the difference.

* Chess decided alone with 12 or fewer pieces on the board. It asked in every middle-game disagreement with 13 to 24 pieces.
* Checkers usually asked early when neither side had just captured or crowned. After the twelfth disagreement it ignored advice in the late game, and in the middle game if the opponent had just scored.

These rules were learned from this particular game distribution. Their thresholds should be rechecked if the opponent, adviser or evaluation function changes.

### Game points per 100 games

Each cell represents 5,000 new seeds played in both seats. A win earns one point, a draw or experimental stop earns half. The first two columns face the two-ply planner. The last two face the previous opponent that flips a coin when its candidate moves differ.

| Decision policy | Chess vs planner | Checkers vs planner | Chess vs coin | Checkers vs coin |
|---|---:|---:|---:|---:|
| Home specialist, 10,000 games | 19.16 | 34.11 | 73.58 | 82.85 |
| Home specialist, 40,000 games | 19.48 | 35.38 | 74.25 | 83.53 |
| Always consult | 21.28 | 31.99 | 75.31 | 80.66 |
| Randomly consult | 20.83 | 33.37 | 74.91 | 82.17 |
| **Learn when to consult** | **21.66** | **34.46** | **76.14** | **82.89** |

Against the planner, selective consultation gained +0.38 points per 100 games in chess and +2.48 in checkers over taking every recommendation. Against the original home specialist, the gains were +2.51 and +0.36. The larger checkers specialist still scored better on its own. The main contribution in checkers was avoiding bad advice.

## Better lookahead

One ply is one player's turn. A mandatory multi-jump in checkers is a single turn. Two plies consider the move and the opponent's best legal reply. The new policies use the same static evaluation as the prior CPU experiment. Alpha-beta pruning skips branches that cannot improve the current decision.

| Policy vs two-ply planner | Chess score | Chess visits per game | Checkers score | Checkers visits per game |
|---|---:|---:|---:|---:|
| Two plies | 50.00 | 11,638 | 50.00 | 1,231 |
| Reorder the same two plies | 50.00 | 5,374 | 50.00 | 1,031 |
| Reuse a refuting reply | 50.00 | 6,644 | — | — |
| Random extensions | 66.86 | 18,601 | 62.52 | 2,254 |
| Learned extensions | 67.48 | 18,398 | 63.61 | 1,824 |
| Two plies plus forcing lines | 94.90 | 16,693 | 72.89 | 1,565 |
| Three plies | 96.93 | 67,540 | 83.26 | 5,032 |

The learned extension rule ran the ordinary two-ply search first. It then accepted that move or spent more on a third ply or a tactical continuation. It extended 30.7% of chess decisions and 27.3% in checkers. Both gains over random extensions had intervals spanning zero. The random controls used the calibrated probabilities, so realized rates and total visits differed. The fixed forcing rule was more effective than either controller on this opponent.

### Direct matches among the stronger players

Each matchup used 1,000 additional seeds in both seats. Entries show the first player's score percentage. These are exploratory comparisons. Scores against a common opponent do not determine results head-to-head.

| Player | Opponent | Chess | Checkers |
|---|---|---:|---:|
| Two plies plus forcing | Three plies | 70.73 | 57.83 |
| Four plies | Three plies | 79.05 | 74.73 |
| Three plies plus forcing | Three plies | 85.08 | 78.55 |
| Four plies | Two plies plus forcing | 64.78 | 67.80 |
| Three plies plus forcing | Two plies plus forcing | 81.38 | 72.40 |
| **Three plies plus forcing** | **Four plies** | **66.40** | **53.05** |

The chess extension searches captures and promotions. In check, it considers all evasions. At an ordinary tactical position it can keep the static score. The checkers extension continues mandatory captures. Both allow at most two extra plies. At the terminal depth the engine uses a static horizon. This can miss a consequence one turn later.

**Longer replay.** The last chess pairing reached the 240-ply stop in 271 games. [Repeating the match](duel.cpp) with a 512-ply limit preserved every earlier completed result. It left 118 unfinished. The selective player won 1,174, drew 231 and lost 477. Its 67.43% score falls to 64.48% if all unfinished games count as losses. Checkers had 433 wins, 1,256 draws, 311 losses and no safety stops. These games included ordinary threefold and quiet-move draws.

| Same games, both sides counted | Selective visits | Four-ply visits | Fewer visits |
|---|---:|---:|---:|
| Chess, longer replay | 176,558 | 550,504 | 67.9% |
| Checkers | 6,750 | 14,910 | 54.7% |

### Speed without changing the choice

The [fast chess search](chess_fast.hpp) tries the best immediate move first. When another candidate allows the same legal reply, that reply can sometimes prove the move cannot win the comparison. This saved 42.9% of examined moves against the planner. The [equivalence tests](test_equivalence.cpp) matched the original choices on 21,968 chess and 21,278 checkers positions. Reordering alone saved more node visits in chess, but took longer in the CPU test.

The [timing run](time.cpp) measured CPU time for **both players** in a single process on one thread against the two-ply planner. Times are medians of five interleaved batches of 128 games, after warm-up. The original chess matchup took 0.2063 ms per game and the fast version took 0.1715 ms, about 17% less. The [second run](evidence/timing-replay.json) reproduced the reduction at 0.2188 and 0.1817 ms. Reordering by itself took 0.221 ms in chess and 0.089 ms in checkers, compared with 0.083 ms for standard checkers. These are local results for a small native engine. They exclude training and model loading. Tactical move generation and legality checks can be expensive even when the number of scored replies falls.

## How the players learned

The [arena](arena.cpp) selected a decision number before each training game. At a disagreement, it compared playing the immediate move with playing the two-ply move, keeping the continuation policy fixed. The difference in final score multiplied by the change in planning probability gives the expected effect of consulting there. Separately, it compared three search choices at a shared non-forced decision under an otherwise two-ply policy. It measured full-game score changes and the additional work on that turn. If the selected decision never occurred, the game produced no label.

Each domain used 8,000 training seeds and 2,000 calibration seeds, both colors. The [five regression trees](fit.py) estimate the value of advice, the value of each search extension and the visits each extension would require. Positive predicted value triggers a consultation. For search the player subtracts a visit cost chosen on calibration examples to target about one extension per four decisions. A further 1,500 seeds per domain supplied only the frequencies for random controls. The code stores the policies in FARI and reads them back before the scored games. The [chess](evidence/chess.json) and [checkers](evidence/checkers.json) files include features, thresholds and sample counts.

This test used the lightweight CPU engines, separate from the Stockfish experiment. There was no fixed game-wide visit ceiling. Search charges include evaluated moves, probes and repeated passes. Move ordering, move generation and bookkeeping cost time but are excluded from visits. The score intervals in [results](evidence/results.json) average the two seats within each seed and use 2.8 standard errors. They describe one run of training. They do not account for retraining variation. Repeated opening positions are possible under different seeds.

## Reproduction

Use the [parent chess header](../README.md#reproduce) with INCLUDE_DIR set to its absolute directory. Set WIRE to the existing [FARI adapter](../../chess/wire/main.go) or use the default build with the sibling FARI checkout. Run `shasum -a 256 -c evidence.sha256` here to verify the files. Run `sh rerun.sh` to train, replay and compare game logs and frozen policies in a temporary directory. A separate rebuild matched all 488,000 evaluation game records, trained policies and scores byte for byte. CPU timings vary.

The [evidence directory](evidence/) stores compressed text. Domain 0 means chess and 1 means checkers. Evaluation suffixes 0 and 1 identify the coin and planner opponents. The stronger opponents have suffixes 2, 3 and 4 for tactical two-ply, fixed three-ply and tactical three-ply. Each row contains seed, seat, opponent, policy, result, plies, stop, visits, logged decisions, disagreements, calls, plans, third-ply extensions and tactical extensions. Fixed searches can bypass the decision logger. [Scoring](score.py) and [extended replay verification](verify_duel.py) define the other fields.
