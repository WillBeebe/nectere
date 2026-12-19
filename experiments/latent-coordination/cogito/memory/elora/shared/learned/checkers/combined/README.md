# Playing checkers with a small neural policy, Qwen3-8B and shared FARI memory

[Next experiment on learning when to trust an adviser](trust/README.md)

[Protocol and follow-ups](PROTOCOL.md) · [Single consultation scores](scores.json) · [Repeated consultation scores](roll/scores.json) · [Reproduction](METHODS.md)

**Sharing answers cut a batch of 1,000 games from 17.28 seconds to 793 milliseconds with identical moves.** The more important playing result came from checking the larger model’s advice against the current board. Acting on remembered advice throughout a game hurt performance. A one-ply safeguard reversed that loss. Checking the board directly without the advice won the most games.

We ran all stages on Elora’s single RTX 3090. Rented compute cost $0. This is a standalone experiment in this repository, with a Go scheduler that batches game turns and parks games awaiting answers. The production swarm scheduler and services were unchanged.

## What was connected

1. The [449-parameter CUDA policy](../README.md) proposes a move for each active game. Both players use the same policy. The CPU enforces the rules. One player, first in half the games, may consult a second policy on eligible turns.
2. The [previous 1,000 FP32 games](../games32.json.gz) supplied 44,115 ordinary man steps with observed replies. In 7,956 replies the opponent captured at least one piece. A shared FARI timeline stores counts for 22 local patterns. The four features are edge, adjacent friends, adjacent enemies and an enemy beside the origin. Smoothed historical capture rates represent any capture across the board. They do not describe the full board.
3. The scheduler offers the sampled move and a random alternative with a different pattern. Both are legal quiet man moves without promotion. The order is randomized. The [1,000-stream runner](../../wide/README.md) evaluates one short prompt per request. Qwen3-8B Q8_0 chooses between digits 1 and 2. It sees two compact feature descriptions and, in the assisted condition, both historical rates. The control hides the rates. The selected move changes the live game.
4. A second FARI timeline stores the selected digit by ordered pattern pair. The feature schema, rate table, prompt and model are fixed for this experiment. A change to any of those requires a new cache. Multiple boards can yield the same prompt. An answer transfers by exact prompt equivalence, with no weight updates. FARI provides indexed storage. All language inference uses text. The older 82M-token package archive was unrelated to checkers and was excluded.

## One intervention per game

All 1,000 games in each condition reached an eligible turn. Their boards, options and random streams matched up to that turn. On the initial FP16 cohort the 8B allowed immediate captures on 136 boards versus 161 for the small policy. Replaying those seeds in FP32 gave 134 versus 159. FP32 changes the small policy only. These cohorts share seeds and are not independent replications.

The initial FP16 consultations produced 177 ordered pairs. We retained 176 with consistent answers. The following results use a separate 1,000-game FP16 cohort. Each timing is one warm run, including scheduling, legal moves, consultation, transfer and completing the games. Model load, historical preparation, validation and trace output are excluded.

| Decision policy | 8B sequences | Captures on next reply | Assisted wins | Batch time |
|---|---:|---:|---:|---:|
| Small policy | 0 | 165 | 368 | 244 ms |
| 8B with rates hidden | 1,000 | 392 | 346 | 16,014 ms |
| 8B with rates | 1,000 | 148 | 363 | 17,282 ms |
| FARI answers, ask 8B on unique misses | 46 | 148 | 363 | 793 ms |
| FARI answers, keep small move on misses | 0 | 150 | 363 | 233 ms |
| Lower historical rate | 0 | 149 | 364 | 237 ms |
| Avoid exposing the landing piece | 0 | 148 | 370 | 245 ms |
| Check all legal replies | 0 | 113 | 371 | 241 ms |

The [hybrid batch](fresh16/hybrid.json) got 934 stored answers. The remaining 66 boards shared 46 questions. All 1,000 trajectories matched [asking every time](fresh16/full.json), including 255 changes to the sampled move. Dividing the full 8B batch time by the shared batch time gives a 21.8× speedup. The small policy alone finished sooner.

The 8B selected the lower number in 966 of 968 unequal-rate cases. Its 17 fewer captures than the small policy came from 37 prevented and 20 newly permitted. Its win rate changed by −0.5 percentage points, with an approximate paired 95% interval of −2.51 to +1.51. A simple numeric comparison achieved nearly the same result. The one-ply rule checks exactly the event measured by this tactical endpoint. Historical risk cannot see every legal reply. Different seeds still share openings. In the fresh batch 317 checkpoint boards also appeared in the prior.

### Prompt failure

The [pilot](pilot/pilot.json.gz) chose option 1 on every board of the first panel. We retained that result and [the original prompt](pilot/run.py). Before testing new seeds, we added explicit risk labels and a short answer prefix. The new wording passed 15 of 16 mirrored synthetic comparisons. The [recorded preflight](model.json) also includes copy controls. The highest observed input length for the fresh full panel was 50 tokens. Hidden rates still produced a strong position bias. This is a constrained choice experiment.

## Advice throughout a game

We let the assigned side consult on every eligible turn. In a learning batch of 1,000 games, **17,421 consultations needed 238 new 8B evaluations** in 46 groups. The shared timeline grew from 176 to 414 entries. The games finished in 3.73 s. Replaying those seeds against the final answers alone took 261 ms and produced byte-identical compressed game records. That replay is a consistency test.

With the table frozen, the next 3,000 games showed the risk of frequent overrides. The assisted side won 935 games (31.17%), versus 1,126 (37.53%) for the small policy. The numerical risk rule also dropped to 31.87%. The local rule that only switched to prevent a confirmed capture won 45.03%. Repeatedly replacing the small policy’s moves on the basis of coarse risk changed the strategy. Lower immediate risk at one checkpoint was a poor proxy for winning.

### Test of a safeguard on 3,000 further games

The safeguard checks a proposed override against the actual board. It accepts the change only if the sampled move allows an immediate enemy capture and the alternative prevents one. The rules-only control considers switching even when memory recommends keeping the original move.

| Policy | Wins | Losses | Stops | Wins / all games | Median per 1,000 |
|---|---:|---:|---:|---:|---:|
| Small policy | 1,194 | 1,079 | 727 | 39.80% | 278 ms |
| Frozen 8B answers | 935 | 1,362 | 703 | 31.17% | 267 ms |
| Frozen answers with safeguard | 1,290 | 980 | 730 | 43.00% | 299 ms |
| Rules check alone over the two candidates | 1,333 | 954 | 713 | 44.43% | 321 ms |

The safeguard accepted 2,009 changes across 53,664 consultations. Compared with the small policy, 320 games gained a win and 224 lost one, for +3.20 percentage points (approximate paired 95% interval +1.68 to +4.72). The rules-only control gained another 1.43 points over the safeguard. All four arms here used zero live 8B calls. These results support sharing answers for speed. They give no evidence that the language model is necessary for this local tactical choice.

The main studies contain 49,000 legally replayed game records and 6,394,385 plies across matched conditions. Stops are repetition or quiet limits, counted separately from wins and losses. Timings come from a single host with varying game lengths. The intervals use the standard error of within-seed binary win differences across games. They describe these simulations without adjustment for exploratory comparisons.
