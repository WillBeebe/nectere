# Should Cogitamus start another search pass?

**Yes on the original win-count challenge, with a trade-off in draws.** The scheduler won 38 of 256 games on the original openings under a hard spending limit. It used 325.8 million search nodes, 24.4% fewer than the 33-win player's 430.8 million. The much more expensive player won 35. On a second set of openings, the same scheduler won 31, ahead of even spending at 29 and behind deep search at 37.

[Original test plan](PROTOCOL.md) · [Additional hard limit](STRICT.md) · [Paired results for both panels](strict_scores.json) · [Weights in FARI](router/teachers.ftm) · [Training results](training.json) · [Replay audit](audit.json)

## Results

Each cell in the two results columns lists **wins / draws / losses** across 256 games. The last two columns use all 512 games per player. Points count wins plus half the draws.

| Policy | Original openings | Fresh openings | Total node visits | Points out of 512 |
|---|---:|---:|---:|---:|
| Even spending | 33 / 22 / 201 | 29 / 24 / 203 | 898.0 M | 85 |
| Learned, same per-turn credit | **38 / 20 / 198** | 31 / 17 / 208 | 977.6 M | 87.5 |
| Learned, hard total limit | **38 / 7 / 211** | 31 / 10 / 215 | **651.5 M** | 77.5 |
| Always deep | 35 / 25 / 196 | **37 / 28 / 191** | 3,532.3 M | 98.5 |

Both learned variants won the same 69 games. The hard limit used 27.4% fewer nodes than even spending across both panels. It also turned 26 of the unrestricted bank's draws into losses and six losses into draws, a net loss of ten points. The grant first shrank on the player's 43rd decision. By then 65 of the 69 wins had already ended under the hard limit. This makes late-game defense a promising target for the next experiment.

On the original panel, the hard-limited player beat the deep player by 1.17 percentage points in wins, with a paired 95% interval of −2.38 to +4.72. Across both panels the win difference was +1.37 points [−0.85, +3.59] versus even spending and −0.59 [−2.94, +1.77] versus deep search. Neither establishes a win-rate advantage. Counting draws, the hard-limited player scored 4.10 percentage points below deep search [−6.79, −1.41]. The clearest improvement is how much of the search work produces a completed pass.

## Spending and completed search

Every turn earns 32,768 nodes, matching the even player. Unspent credit survives within the game, with at most 196,608 available on any turn. The scheduler can never borrow future credit. Every visited node counts, including incomplete iterations and transposition hits. Longer games earn more credits. On the original openings, the learned player took 16,128 decisions versus 14,051 for even spending. That raised its total to 496.8 million, 15.3% above the original baseline despite the same per-turn grant.

We therefore added a separate **hard limit** after the first comparison. Each of the 256 games received at most 1,682,997 nodes, an equal share of the original 430,847,247 visits rounded down. We decreased grants as each game's unissued balance ran low. No game could use another game's savings or its opponent's historical game length. Both panels used the same ceiling and frozen model.

| Original panel | Wins | Draws | Nodes per decision | Nodes in unfinished passes | Mean completed plies |
|---|---:|---:|---:|---:|---:|
| Even spending | 33 | 22 | 30,663 | 34.99% | 6.02 |
| Carry unused credit, always continue | 33 | 22 | 31,231 | 35.14% | 6.04 |
| Carry credit, predict cost only | 33 | 16 | 30,924 | 8.59% | 6.33 |
| Carry credit, predict cost and benefit | 38 | 20 | 30,803 | **5.75%** | 6.35 |
| Same model with a hard limit | 38 | 7 | 23,787 | 6.41% | 5.35 |

Across both panels with standard per-turn credit, **109,877 of 111,160 passes started by the model finished** (98.85%). Unfinished work took 5.68% of visits versus 35.09% for even spending. The hard limit left that percentage at 6.53%. A completed pass can still pick a bad move.

On [fresh openings](fresh_scores.json) median decision time was 8.00 ms for learned scheduling versus 8.29 ms for even spending. The 95th percentiles were 17.17 and 11.40 ms. These measurements include local scheduling and engine communication on the arm64 Mac. Other jobs shared its CPU. Node visits measure search work only and exclude neural inference, Stockfish and training. This experiment did not measure energy use.

## Did the skipped passes matter?

We sampled one voluntary stop per game from the learned player without the hard limit. We replayed the position at the exact available balance and forced one more pass. We compared the two moves with Stockfish at 8,192 nodes when they differed.

| Sample | Skipped passes | Could not finish | Would change move | Better estimate | Worse estimate |
|---|---:|---:|---:|---:|---:|
| [Original](shadow.json) | 256 | 129 | 31 | 2 | 2 |
| [Fresh](fresh_shadow.json) | 256 | 152 | 30 | 3 | 0 |

The other outcomes include identical moves and changes with the same estimated value. Stockfish's expected points can saturate in lopsided positions. This is a local diagnostic on one sampled stop per game. It does not determine what the final game result would have been.

## Training and search

The [engine](passes.cpp) pauses after each fully searched root iteration from depth three onward. It keeps the original [selective alpha-beta traversal](../../graph/search.cpp), transpositions, move ordering, reductions and evaluation. Each full pass considers every legal root move. Internal branches vary in depth. The limit is 14 completed plies plus the previous tactical extension of up to two plies. A forced move costs zero visits. The last fully completed pass always supplies the move.

From [6,140 earlier self-play positions](../train.jsonl), we collected [34,781 pass boundaries](samples.jsonl). The split uses 160 openings for fitting and 32 for calibration. Training has 29,044 boundaries, including 4,667 where the next pass hit the limit. Those observations supply a lower bound on cost and no benefit label. For completed passes, the gain label is the change in expected points for the mover using Stockfish 19 at 8,192 nodes after each different move. Unchanged choices have zero gain.

The [network](model.py) has 34 inputs, 16 hidden units, four outputs and a learned cost dispersion, for 629 fitted parameters. Inputs include the work in recent passes, move and evaluation changes, position features and search statistics. It learns incremental cost, expected gain and loss, and probability of improvement. It stores normalization and float32 weights in a 10,606-byte FARI packet. The [admission rule](policy.py) uses fixed margins selected before play. The model forecasts cost and value, and the deterministic rule decides how much risk to take. The chess evaluation itself stayed fixed.

## Evidence and reproduction

The original 128 openings (IDs 449–576) were played with both colors. We reused and rechecked the two historical baselines. The fresh 128 openings (577–704) came from the next segment of the same seeded generator. We played all fresh controls again. Training and test starting boards were disjoint. No test outcome changed the model. The opponent was single-threaded Stockfish 19 with a 16 MiB hash and a target of 1,024 nodes per move. These games do not measure performance against unrestricted Stockfish. Third repetitions and fifty-move thresholds count as draws. No game reached the 512-ply safety cap.

The [scorer](score.py) and [hard-limit checks](strict_check.py) replayed 258,284 half-moves from 2,048 new games and 66,807 from 512 historical games. They checked moves, PGN round trips, outcomes, per-turn ledgers and 302,761 scheduling decisions against logged predictions. The [engine audit](audit.py) also reproduced 64 historical decisions and 288 new turns with 673 model predictions. Intervals use paired differences averaged over both colors per opening. They reflect opening variation for one fitted model. The hard-limit analysis is exploratory.

| Games | Standard allowances | Hard limit |
|---|---|---|
| Original | [PGN](games.pgn) · [Traces](games.jsonl) · [Scores](scores.json) | [PGN](strict.pgn) · [Traces](strict.jsonl) |
| Fresh | [PGN](fresh.pgn) · [Traces](fresh.jsonl) · [Scores](fresh_scores.json) | [PGN](fresh_strict.pgn) · [Traces](fresh_strict.jsonl) |

Run `shasum -a 256 -c evidence.sha256` in this directory to check saved files. For a scratch rebuild use the [parent dependencies](../rerun.sh). Set absolute paths for INCLUDE_DIR, STOCKFISH, CHESS_PYTHON and TRAIN_PYTHON, plus WIRE if already built. The recorded run used Python 3.15.2 with chess 1.11.2 and Python 3.13.11 with NumPy 2.3.5 for fitting. Run `sh rerun.sh --verify` to refit from saved labels, replay the games, repeat the sampled checks and compare saved outputs. Run `sh rerun.sh` to generate new samples and play all games again. Both use temporary directories. Keep Python assertions enabled. Timing and floating-point outputs may differ across environments.
