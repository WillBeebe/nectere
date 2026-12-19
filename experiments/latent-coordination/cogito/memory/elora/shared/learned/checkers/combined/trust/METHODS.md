# How to reproduce the trust experiment

[Study design](PROTOCOL.md) · [Follow-up design](follow/PROTOCOL.md) · [Parent game](../../README.md) · [Adviser and history](../README.md)

## Inspect the records without a GPU

The standard library Python programs require Python 3.11 or newer with assertions enabled. The [build script](build.sh) uses Go 1.27 and the FARI wire module from the adjacent FARI checkout at revision `1672dd4a662840b4daa95827c2815047994bfcfb`. Set `FARI_WIRE` if that checkout is elsewhere. Dependencies must already be cached. Run from this directory in the Nectere repository.

```sh
set -e
python3 -B lessons.py
python3 -B score.py
(cd follow && python3 -B score_follow.py)
runner=$(sh build.sh)
"$runner" verify
(cd follow && "$runner" verify)
```

The scoring scripts regenerate derived JSON. They do not change game records. [lessons.py](lessons.py) checks the training and pruning counts, computes both tables independently and decodes their contexts. [score.py](score.py) counts winners from trace files and checks counts against the batch summaries. [score_follow.py](follow/score_follow.py) checks which individual deletions cost wins, then scores the fresh test. Each Go verification reopens the FARI policy, rebuilds legal turns on the CPU and replays the complete traces to termination. The FARI store expects private regular files. After checking out a new copy, ensure the FARI files in your private copy have mode 0600.

## Rerun on the RTX 3090

From this source folder build with `GOOS=linux GOARCH=amd64 sh build.sh`. Copy the resulting executable to a new private directory on Elora as `trust`. The build copies the original model, move generation and simulation routines into a temporary folder and renames the other entry points. It compiles the primary and follow-up code together. Provide the original compiled [CUDA scorer](../../policy.cu) as `policy`, [checkpoint](../../weights.f32) as `weights.f32`, and the unmodified [414 adviser records](../roll/answers.ftm) in `prior/answers.ftm`. The 8B model was run in the preceding study. These tests use its actual stored decisions. They do not load it again.

```sh
set -e
umask 077
export CUDA_VISIBLE_DEVICES=0 GOMAXPROCS=12
./trust fit
./trust test
./trust verify
mkdir follow
cd follow
for f in policy weights.f32 prior memory trust
do
    ln -s "../$f" "$f"
done
./trust ablate
./trust follow
./trust verify
```

The same three input files have SHA-256 digests below.

```text
a724679ecc2f2524ec9957f93474152a0160891f60639ced592da1056d79fb52  prior/answers.ftm
e87429706ec7f78fce47cb705ca38ba94a9a1284bf4f5416a202ed390e34859b  weights.f32
706678f684da38ef8ca1ac76f6f7a3d15edf2da1012ad7bd7694dd9d71e40eb2  policy
```

Use a different fresh directory for `./trust reproduce`. It runs the tiny model, direct capture check and unfiltered 8B advice on prior seed 96101. The resulting records matched the earlier baseline, exact and frozen files byte for byte on Elora. Benchmark times exclude GPU initialization, FARI loading, logging, offline learning and trace verification. Timings include the game loop, generation of features, CUDA scoring, scheduling and in-memory table reads. Threads share immutable maps after reopening the FARI files. The study uses a single host and the existing Go game scheduler.

## How a lesson is encoded

`contextKey` in [trust.go](trust.go) describes a candidate relative to a fallback, using four digits.

| Digit | Meaning |
|---|---|
| Thousands | 1 for 8B versus one-ply, 2 for 8B versus tiny, 3 for a board-only alternative versus one-ply |
| Hundreds | 0 for introducing a capture risk, 1 for unchanged exposure, 2 for avoiding one |
| Tens | Signed projected exchange difference from −3 to +3, offset by 3. Magnitudes have thresholds 0.015, 0.12 and 0.55 |
| Units | Signed positional change offset by 3. Magnitudes 3, 2 and 1 describe approaching promotion, preserving the home row and greater advancement, in descending priority. Zero means similar ranks |

The material estimate enumerates each legal opponent reply and the best immediate material response. A man counts as 1 and a king as 1.6. A promotion adds 0.6. A terminal position uses a magnitude of 4. The opponent distribution weights replies by the exponential of ten times the parent training heuristic. It reads no future moves. A learned entry stores the original estimated gain in millionths, rounded with a minimum of 1. Presence authorizes substitution. A missing key keeps the fallback. The active tables are compact snapshots. The draft, input history and supporting counts are separate so a decision can be audited.

## Reading the scores

One batch is 1,000 games. Even game IDs receive assistance as the first player and odd IDs as the second. The opponent is always the original FP16 policy. An eligible pair is the sampled non-crowning man step and a random other legal step with a different local pattern, after the previous opening offset. A consultation orders the two alternatives exactly as in the parent study. All other turns use the sampled move. The timing arms may traverse different positions and play different numbers of plies.

Win rates include stopped games in the denominator. Points also report half credit for a stop. The interval on a single proportion uses Wilson's method. Paired intervals use within-game win-indicator differences. A sensitivity interval instead uses the ten batch-level differences with a Student t multiplier. The 44.4% reference is a historical point estimate. Matched games provide the direct comparison. The exploratory arms, deletion diagnostics and follow-up are not corrected for multiple comparisons. Randomized training policies differ from the final ones, so a training gain is not a guaranteed improvement for a specific future game.
