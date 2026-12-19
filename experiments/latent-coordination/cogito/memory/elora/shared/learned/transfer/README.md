# Can one Memoria bank teach four games?

The [follow-up on separate specialists](council/README.md) compares simple voting, trust-weighted advice and advice from deliberately mismatched situations.

**The mixed bank underperformed both specialists.** Learning from other games helped a cold reader against a random choice between heuristics, but adding those other games to a trained specialist cost 1.46 game points per 100 in chess and 6.52 in checkers. A follow-up showed that much of the cold reader's apparent progress came from selecting the planning heuristic more often.

[Protocol](PROTOCOL.md) · [Primary results](evidence/results.json) · [Additional controls](evidence/probe.json) · [Memoria counts and versions](evidence/banks.json)

## Playing again after learning

Each entry is the percentage of available game points, with draws worth half. Each target used 5,000 previously unused seeds with the reader playing each seat. The opponent chose between the heuristics by a fair coin at every disagreement. With no memory both sides follow identical coin streams across the seat swap, giving exactly 50%. The evaluation is specific to this opponent.

| Reader | Chess | Checkers |
|---|---:|---:|
| No memory | 50.000 | 50.000 |
| Other three games only, 30,000 games | 71.850 | 72.000 |
| Target game only, 10,000 games | 73.925 | 83.025 |
| Shared across four games, 40,000 games | 72.465 | 76.505 |
| Target game only, 40,000 games | 73.885 | 83.900 |

The pooled chess player had 6,668 wins, 1,157 draws and 2,175 losses. The pooled checkers player had 6,897 wins, 1,507 draws and 1,596 losses. Here are the paired score differences in percentage points. The intervals use 2.52 standard errors across opening seeds, averaging seats first, with a conservative adjustment for the four primary comparisons.

| Shared bank minus comparison | Chess | Checkers |
|---|---:|---:|
| Own 10,000 | −1.46 [−2.27, −0.65] | −6.52 [−7.41, −5.63] |
| Own 40,000 | −1.42 [−2.16, −0.69] | −7.40 [−8.33, −6.46] |

## Did it learn when to plan?

After seeing those results we ran seven readers per target on a further 5,000 new seeds in both seats. Each constant reader used a fixed probability calibrated to the corresponding reader's observed planning frequency in the first evaluation. This is an exploratory test and actual frequencies vary.

| Reader | Chess | Checkers |
|---|---:|---:|
| Other three games | 72.075 | 72.490 |
| Constant frequency for other three | 72.655 | 71.180 |
| Shared bank | 73.000 | 76.590 |
| Constant frequency for shared bank | 72.890 | 75.190 |
| Own 10,000 | 73.875 | 83.030 |
| Constant frequency for own 10,000 | 73.655 | 82.860 |
| Always choose planning | 90.460 | 86.900 |

Other-game experience beat the constant choice rate in checkers by 1.31 points per 100 games (interval +0.57 to +2.05). In chess the difference was −0.58 (−1.51 to +0.35). The checkers result suggests limited transfer of timing. Always planning won on score in both games. These players compute both candidate actions to determine whether they differ, so these results establish no savings from choosing the immediate move.

## What the games shared

Each adapter supplies two legal candidates. The reader sees nine contexts from early, middle or late stage crossed with who last scored. An opponent score takes precedence when both players recently scored. A coin chooses a candidate in training. Each side records its first disagreement in a given context per game, labeled by its eventual loss, draw or win. A game may supply several correlated observations. This estimates outcomes after randomized choices under a particular continuation policy. The numbers cannot establish that a single decision caused the outcome.

| Adapter | Immediate and planning choices | Score event | Games | Bank observations |
|---|---|---|---:|---:|
| [Chess](chess_game.hpp) | One ply and a static two-ply reply | Capture or promotion | 10,000 | 123,372 |
| [English checkers](checkers.hpp) | One turn and a complete opponent reply | Capture or crown | 10,000 | 97,812 |
| [Hidden fleets](fleet.hpp) | Adjacent hits and weighted ship placements | Hit | 10,000 | 144,480 |
| [Four in a row](four.hpp) | One drop and a possible reply | New open three | 10,000 | 47,076 |

The shared bank contains 412,740 observations. Of the 40,000 training games, 90 chess games and 783 four-in-a-row games had no disagreement to teach. Memoria requires complete batches of twelve, so 26 observations were left over across the four sources. The same exclusions apply to each comparison. The extra 60,000 games supplied only the same-game controls. The study used 100,000 training games, 100,000 primary evaluation games and 140,000 additional control games.

The [publisher](bank.cjs) uses the sibling Memoria project's FARI writer, publisher and reader. The shared corpus has two frozen rooms, one per action. Both target players read the same two versions. The source tags stay in the training records. The shared player receives no game identifier. Expected points use Memoria's smoothed probabilities. The chance of choosing planning is the logistic function of the expected-point difference divided by 0.05. The stage definitions and meaning of a scoring event vary across games. Pooling by observation gives the games different influence even though the game counts match.

These are shallow CPU players for a transfer test, separate from the deep chess experiment. The fleet simulation uses alternating single shots on hidden 10×10 boards with ship lengths 5, 4, 3, 3 and 2. Readers see hits and misses and receive no sunk-ship announcements. The approximate planner counts possible segments independently. Seeds are disjoint across training, primary evaluation and follow-up. Legal opening positions can recur, especially in games with few openings. Intervals describe seed variation for one frozen training run.

## Reproduce

Run `shasum -a 256 -c evidence.sha256` in this folder. Set INCLUDE_DIR to the folder containing the [pinned chess header](../chess/README.md#reproduce). Set MEMORIA to the sibling Memoria checkout if it is elsewhere. This run used revision `9a3d868b3d81ec053f766eafeaf490b6806ddc4c`, Node 26, Python 3.15 and C++20. Run `sh rerun.sh` to regenerate and compare all evidence in a fresh temporary directory. The second run used five workers and reproduced the first run byte for byte.

[Training and evaluation logs](evidence/) use domain IDs 0 through 3 in the adapter order above. A training row stores seed, first-player result, game length, cap flag and 18 action codes. Zero means no disagreement, one means immediate and two means plan. The codes cover nine contexts per side. Test rows store the seed followed by result, length, cap flag, decisions and planned choices for each reader and seat. [Scoring](score.py) and [follow-up scoring](probe.py) give the column orders. The [read-only snapshots](evidence/snapshots/) can be opened by version using Memoria's reader.
